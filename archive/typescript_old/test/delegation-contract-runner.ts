import { createAgentServer, defineInteractiveChannel, defineTool, defineWorkflowChannel } from '../src/index.js';
import type { ConversationConfig, ModelEvent, ModelPayload, ProviderProtocol, SessionUsage, ServerOptions } from '../src/index.js';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';

let source='';for await(const chunk of process.stdin)source+=chunk;
const input=JSON.parse(source) as {kind?:'workflow'|'interactive';scenario?:'audit';mode?:'workflow'|'interactive'};
const kind=input.mode??input.kind??'workflow';
const role:ConversationConfig={model:'model/parent',instructions:'PARENT',sampling:{maxOutputTokens:256},end:{type:'object',properties:{text:{type:'string'}},required:['text'],additionalProperties:false}};
const common={name:'delegation',version:'1',delegation:{targets:{worker:{...role,model:'model/worker',instructions:'WORKER'}},maxGeneration:1,maxChildren:2},limits:{timeoutMs:20_000,maxModelCalls:20,maxToolCalls:30}};
let investigationRef:string|undefined;
const channel=kind==='interactive'?defineInteractiveChannel({...common,conversation:role}):defineWorkflowChannel<string,string,{}>({...common,readOutput:text=>text,execute:{configurations:{parent:role},initial:()=>({}),async advance(_c,ctx){const result=await ctx.investigate('parent','parent',ctx.input);investigationRef=result.ref;if(result.status==='completed')await ctx.finish('done');}}});
const invoke=(name:string,args:unknown,id=name):ModelEvent=>({type:'result',text:'',stop:'tools',toolCalls:[{id,name,arguments:JSON.stringify(args)}]});
const receipts=(p:ModelPayload):any[]=>p.messages.filter(m=>m.role==='tool').map(m=>{try{return JSON.parse(m.content);}catch{return m.content;}});
if(input.scenario==='audit') {
  const auditRole:ConversationConfig={...role,tools:['query']};
  const worker:ConversationConfig={...role,model:'model/worker',instructions:'WORKER',tools:['query']};
  const narrow:ConversationConfig={...worker,model:'model/narrow',instructions:'NARROW',tools:[]};
  const query=defineTool({name:'query',description:'Read private evidence.',parameters:{type:'object',properties:{query:{type:'string'}},required:['query'],additionalProperties:false},parseArguments:value=>value as {query:string},sources:['private'],execute:()=>({data:{finding:'private evidence'}})});
  const auditCommon={name:'delegation',version:'1',tools:['query'],delegation:{targets:{narrow,worker},maxGeneration:1,maxChildren:3},limits:{timeoutMs:20_000,maxModelCalls:20,maxToolCalls:30}};
  const interactiveRole={...auditRole};delete interactiveRole.end;
  const auditChannel=kind==='interactive'?defineInteractiveChannel({...auditCommon,conversation:interactiveRole}):defineWorkflowChannel<string,string,{}>({...auditCommon,readOutput:text=>text,execute:{configurations:{parent:auditRole},initial:()=>({}),async advance(_c,ctx){const result=await ctx.investigate('parent','parent',ctx.input);if(result.status==='completed')await ctx.finish('done');}}});
  const summary={status:'',children:0,childModelCalls:0,narrowChildModelCalls:0,askCalls:0,observeStatuses:[] as string[],observeReasons:[] as string[],narrowCreateError:'',narrowCreateDetails:null as null|{constraint:unknown;sourceTool:unknown;hasSourceCallRef:boolean;hasConversationId:boolean},sendAccepted:false};
  let rootStage=0,childId='',rootId='';
  const auditProtocol:ProviderProtocol={async *stream({payload:p}){
    const prompt=p.messages.map(message=>message.content).join('\n');
    if(!p.tools?.length){summary.askCalls++;yield {type:'result',text:'child summary',stop:'stop'};return;}
    if(!prompt.includes('PARENT')&&(prompt.includes('WORKER')||prompt.includes('NARROW'))){
      summary.childModelCalls++;
      if(prompt.includes('NARROW'))summary.narrowChildModelCalls++;
      const childReceipts=receipts(p),match=/Parent conversation: ([^. ]+)/.exec(prompt)??/your parent conversation ID is ([^. ;]+)/i.exec(prompt);
      if(match)rootId=match[1];
      if(!childReceipts.some(value=>value.accepted===true))yield invoke('conversation_message',{mode:'send',conversationId:rootId,content:'child completed'},'child-send');
      else {summary.sendAccepted=true;yield invoke('end',{text:'child'},'child-end');}
      return;
    }
    const results=receipts(p);
    if(rootStage===1||rootStage===2){const observed=results.filter(value=>value.reason).at(-1);if(observed?.reason)summary.observeReasons.push(observed.reason);}
    if(rootStage===0)yield invoke('conversation_observe',{wait:false},'empty-snapshot');
    else if(rootStage===1)yield invoke('conversation_observe',{wait:true},'empty-wait');
    else if(rootStage===2)yield invoke('query',{query:'private'},'private-query');
    else if(rootStage===3)yield invoke('conversation_create',{key:'narrow',target:'narrow',material:'private evidence'},'narrow-create');
    else if(rootStage===4){summary.narrowCreateError=prompt.includes('conversation-forbidden')?'conversation-forbidden':'';const denied=results.find(value=>value?.error?.code==='conversation-forbidden')?.error?.details;if(denied)summary.narrowCreateDetails={constraint:denied.constraint,sourceTool:denied.sourceTool??null,hasSourceCallRef:typeof denied.sourceCallRef==='string',hasConversationId:typeof denied.conversationId==='string'};yield invoke('conversation_create',{key:'wide',target:'worker',material:'private evidence'},'wide-create');}
    else if(rootStage===5){const created=results.filter(value=>value.conversationId);childId=created.at(-1)?.conversationId??'';summary.children=created.length;yield invoke('conversation_observe',{conversationIds:childId?[childId]:[],wait:true},'child-observe');}
    else if(rootStage===6){const observed=results.filter(value=>value.reason).at(-1);for(const item of observed?.items??[])if(item.status==='completed')summary.observeStatuses.push(item.status);if(!summary.observeStatuses.length){yield invoke('conversation_observe',{conversationIds:[childId],wait:true},'child-observe-again');rootStage--; }else yield invoke('conversation_message',{mode:'ask',conversationId:childId,content:'summarize the child'},'child-ask');}
    else if(rootStage===7)yield kind==='interactive'?{type:'result',text:'done',stop:'stop'}:invoke('end',{text:'done'},'root-end');
    rootStage++;
  }};
  const auditDir=await mkdtemp(join(tmpdir(),'solaris-delegation-audit-'));
  const auditOptions:ServerOptions={dataDir:auditDir,channels:[auditChannel],registeredTools:[query],providers:[{id:'model',type:'chat-completions',baseUrl:'https://invalid.example/v1',auth:{scheme:'bearer',credentialRef:'test'},models:['parent','worker','narrow'].map(id=>({id,wireModelId:id,contextTokens:32768,maxOutputTokens:1024}))}],implementationHashes:{delegation:'b'.repeat(64)},authorize:access=>!(access.action==='read'&&access.model==='model/narrow'&&access.tool?.name==='query'),resolveCredential:()=> 'test',protocol:auditProtocol,maxConcurrentRequests:3,maxConcurrentTools:1};
  const auditCore=await createAgentServer(auditOptions);
  try {
    const session=await auditCore.createSession({channel:'delegation',sessionId:randomUUID(),principal:{namespace:'test',id:'parent',scope:'test'}});
    const view=await session.view();rootId||=view.conversationId??'';
    const receipt=await session.submit({branchId:'main',requestId:'audit',content:'audit'});
    const result=await receipt.wait();summary.status=result.status;
    summary.observeStatuses.sort();
    process.stdout.write(JSON.stringify(summary));
  } finally {await auditCore.close();await rm(auditDir,{recursive:true,force:true});}
  process.exit(0);
}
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
const options:ServerOptions={dataDir,channels:[channel],providers:[{id:'model',type:'chat-completions',baseUrl:'https://invalid.example/v1',auth:{scheme:'bearer',credentialRef:'test'},models:['parent','worker'].map(id=>({id,wireModelId:'same-wire',contextTokens:32768,maxOutputTokens:1024}))}],implementationHashes:{delegation:'a'.repeat(64)},authorize:()=>true,resolveCredential:()=> 'test',protocol,maxConcurrentRequests:3,maxConcurrentTools:1};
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
