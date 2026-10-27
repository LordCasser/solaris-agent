import { createAgentServer, defineInteractiveChannel, defineWorkflowChannel } from '../src/index.js';
import type { ConversationConfig, ModelEvent, ModelPayload, ProviderProtocol, SessionUsage, ServerOptions } from '../src/index.js';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';

let source='';for await(const chunk of process.stdin)source+=chunk;
const {kind}=JSON.parse(source) as {kind:'workflow'|'interactive'};
const role:ConversationConfig={model:'model/parent',instructions:'PARENT',sampling:{maxOutputTokens:256},end:{type:'object',properties:{text:{type:'string'}},required:['text'],additionalProperties:false}};
const common={name:'delegation',version:'1',delegation:{targets:{worker:{...role,model:'model/worker',instructions:'WORKER'}},maxGeneration:1,maxChildren:2},limits:{timeoutMs:20_000,maxModelCalls:20,maxToolCalls:30}};
let investigationRef:string|undefined;
const channel=kind==='interactive'?defineInteractiveChannel({...common,conversation:role}):defineWorkflowChannel<string,string,{}>({...common,readOutput:text=>text,execute:{roles:{parent:role},initial:()=>({}),async advance(_c,ctx){const result=await ctx.investigate('parent','parent',ctx.input);investigationRef=result.ref;if(result.status==='completed')await ctx.finish('done');}}});
const invoke=(name:string,args:unknown,id=name):ModelEvent=>({type:'result',text:'',stop:'tools',toolCalls:[{id,name,arguments:JSON.stringify(args)}]});
const receipts=(p:ModelPayload):any[]=>p.messages.filter(m=>m.role==='tool').map(m=>JSON.parse(m.content));
let modelCalls=0,childModelCalls=0,askCalls=0,createVisibleAtLimit=false,release!:()=>void;
const barrier=new Promise<void>(resolve=>release=resolve),statuses=new Map<string,string>(),ids=new Set<string>();let askAnswer='';
const wireModels=new Set<string>();
const protocol:ProviderProtocol={async *stream({payload:p}){
  modelCalls++;wireModels.add(p.model);yield {type:'usage',usage:{input:7,output:3,cacheRead:2},finalFields:['input','output','cacheRead']};
  if(!p.tools?.length){askCalls++;yield {type:'result',text:'child summary',stop:'stop'};return;}
  if(p.messages[0].content.includes('WORKER')){childModelCalls++;createVisibleAtLimit ||= p.tools.some(tool=>tool.name==='conversation_create');if(childModelCalls===2)release();await barrier;yield invoke('end',{text:'child'});return;}
  const results=receipts(p);
  for(const result of results){if(result.conversationId)ids.add(result.conversationId);for(const item of result.items??[])statuses.set(item.conversationId,item.status);if(result.answer)askAnswer=result.answer;}
  if(!ids.size){yield {type:'result',text:'',stop:'tools',toolCalls:['a','b'].map(key=>({id:key,name:'conversation_create',arguments:JSON.stringify({key,target:'worker',material:key})}))};return;}
  const pending=[...ids].filter(id=>statuses.get(id)!=='completed');
  if(pending.length){yield invoke('conversation_observe',{conversationIds:pending,wait:true});return;}
  if(!askAnswer){yield invoke('conversation_message',{mode:'ask',conversationId:[...ids][0],content:'summarize the child result'});return;}
  yield kind==='interactive'?{type:'result',text:'done',stop:'stop'}:invoke('end',{text:'done'});
}};
const dataDir=await mkdtemp(join(tmpdir(),'solaris-delegation-contract-'));
const options:ServerOptions={dataDir,channels:[channel],providers:[{id:'model',type:'chat-completions',baseUrl:'https://invalid.example/v1',auth:{scheme:'bearer',credentialRef:'test'},models:['parent','worker'].map(id=>({id,wireModelId:'same-wire',contextTokens:32768,maxOutputTokens:1024}))}],implementationHash:'a'.repeat(64),authorize:()=>true,resolveCredential:()=> 'test',protocol,maxConcurrentRequests:3,maxConcurrentTools:1};
const core=await createAgentServer(options);let cold:Awaited<ReturnType<typeof createAgentServer>>|undefined;
try {
  const session=await core.createSession({channel:'delegation',sessionId:randomUUID(),principal:{namespace:'test',id:'parent',scope:'test'}});
  const result=await(await session.submit({branchId:'main',requestId:'root',content:'coordinate'})).wait();
  const file=join(dataDir,'delegation','sessions',session.sessionId,'main.jsonl'),before=await readFile(file);
  const sessionUsage=await session.usage(),inputUsage=await session.usage({requestId:'root'});
  const metrics=(usage:SessionUsage)=>JSON.stringify({totals:usage.totals,byModel:usage.byModel,byPurpose:usage.byPurpose});
  const investigationMatchesInput=kind==='workflow'?metrics(await session.usage({requestId:'root',investigationRef:investigationRef!}))===metrics(inputUsage):null;
  await core.close();
  cold=await createAgentServer({...options,channels:[],providers:[],resolveCredential:()=>{throw new Error('read resolved credential');},protocol:{async *stream(){throw new Error('read resumed model');}}});
  const reopened=await cold.openSession({channel:'delegation',sessionId:session.sessionId,principal:{namespace:'test',id:'parent',scope:'test'}});
  const coldUsage=await reopened.usage(),coldStable=JSON.stringify(coldUsage)===JSON.stringify(sessionUsage),readOnly=before.equals(await readFile(file));
  const askUsage=sessionUsage.byPurpose.find(row=>row.purpose==='ask')!.usage;
  const usage={attemptsMatchCalls:sessionUsage.totals.attempts===modelCalls,totalMatchesCalls:sessionUsage.totals.tokens.total===modelCalls*10,inputMatchesSession:metrics(inputUsage)===metrics(sessionUsage),models:sessionUsage.byModel.map(row=>row.model),workerAttempts:sessionUsage.byModel.find(row=>row.model==='model/worker')!.usage.attempts,askAttempts:askUsage.attempts,askTokens:askUsage.tokens.total,cacheHitRate:sessionUsage.totals.cache.hitRate,cacheAttemptCoverage:sessionUsage.totals.cache.attemptCoverage,cacheInputCoverage:sessionUsage.totals.cache.inputCoverage,investigationMatchesInput,coldStable,readOnly,wireModels:[...wireModels].sort()};
  process.stdout.write(JSON.stringify({usage,status:result.status,children:ids.size,childModelCalls,askCalls,observeStatuses:[...statuses.values()].sort(),askAnswer,createVisibleAtLimit,parallel:childModelCalls===2}));
} finally {await core.close();await cold?.close();await rm(dataDir,{recursive:true,force:true});}
