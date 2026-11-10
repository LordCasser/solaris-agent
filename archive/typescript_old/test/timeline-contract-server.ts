import { createHash, randomUUID } from 'node:crypto';
import { createAgentServer, defineInteractiveChannel, defineWorkflowChannel, defineTool } from '../src/index.js';
import { createHttpServer } from '../examples/http-server.js';
import type { Json, Provider } from '../src/index.js';

const model='fixture/contract-model',maxOutputTokens=Number(process.env.SOLARIS_MAX_OUTPUT_TOKENS??128),sampling={maxOutputTokens};
const provider:Provider={id:'fixture',type:'chat-completions',baseUrl:process.env.SOLARIS_ENDPOINT!,auth:{scheme:'bearer',credentialRef:'fixture'},models:[{id:'contract-model',contextTokens:Number(process.env.SOLARIS_CONTEXT_TOKENS??8192),maxOutputTokens}]};
const owner={namespace:'fixture',id:'owner',scope:'team'};
const lookup=defineTool({name:'lookup',description:'Look up controlled evidence.',parameters:{type:'object',properties:{query:{type:'string'}},required:['query'],additionalProperties:false},sources:[],parseArguments:value=>value as {query:string},execute:()=>({data:{evidence:'saved'}})});
const large=defineTool({name:'large',description:'Measure a supplied blob.',parameters:{type:'object',properties:{blob:{type:'string'},slot:{type:'string'}},required:['blob'],additionalProperties:false},sources:[],parseArguments:value=>value as {blob:string;slot?:string},execute:args=>({data:{bytes:Buffer.byteLength(args.blob,'utf8'),sha256:createHash('sha256').update(args.blob,'utf8').digest('hex'),slot:args.slot??''}})});
const chat=defineInteractiveChannel({name:'chat',version:'1',instructions:'Contract chat.',conversation:{model,sampling,instructions:'',context:{keepRecentTokens:256}},limits:{timeoutMs:60_000,maxQueuedInputs:4,headroomTokens:128,maxModelCalls:40}});
type Input={value:string;token:string};type Checkpoint={stage:number;initial:string;investigationRef?:string};
const flow=defineWorkflowChannel<Input,Json,Checkpoint>({name:'flow',version:'1',tools:['lookup'],limits:{timeoutMs:60_000,headroomTokens:128},parseInput:value=>{if(typeof value!=='string')throw new Error('invalid-input');return {value,token:randomUUID()};},readOutput:text=>JSON.parse(text),execute:{
  configurations:{worker:{model,sampling,instructions:'Contract investigation.',tools:['lookup'],end:{type:'object',properties:{answer:{type:'string'}},required:['answer'],additionalProperties:false}},finish:{model,sampling,instructions:'Contract finish.'}},
  initial:()=>({stage:0,initial:randomUUID()}),progress:c=>({stage:c.stage}),
  async advance(checkpoint,ctx){
    if(checkpoint.stage===0){const child=await ctx.investigate('probe','worker',ctx.input.value);if(child.status==='working')return;await ctx.toolFacts({investigationRef:child.ref});await ctx.save({stage:1,initial:checkpoint.initial,investigationRef:child.ref});return;}
    const facts=await ctx.toolFacts({investigationRef:checkpoint.investigationRef!});
    const result=await ctx.request('finish','finish',`phase-final|${checkpoint.initial}|${ctx.input.token}`);if(result.status==='working')return;
    await ctx.finish(JSON.stringify({text:result.text,initial:checkpoint.initial,token:ctx.input.token,names:facts.items.map(fact=>fact.name)}));
  },
}});
const wait=defineInteractiveChannel({name:'wait',version:'1',instructions:'Contract wait.',conversation:{model,sampling,instructions:'WAIT_MAIN',tools:[]},delegation:{targets:{worker:{model,sampling,instructions:'WAIT_WORKER',tools:[],end:{type:'object',properties:{answer:{type:'string'}},required:['answer'],additionalProperties:false}}},maxGeneration:2,maxChildren:4},limits:{timeoutMs:60_000,headroomTokens:128,maxModelCalls:40,maxToolCalls:60}});
const tools=defineInteractiveChannel({name:'tools',version:'1',instructions:'Contract large tools.',tools:['large'],conversation:{model,sampling,instructions:'Contract large tools.',tools:['large'],context:{keepRecentTokens:256}},limits:{timeoutMs:60_000,headroomTokens:128,maxModelCalls:40,maxToolCalls:60}});
const core=await createAgentServer({dataDir:process.env.SOLARIS_DATA_DIR!,channels:[chat,flow,wait,tools],providers:[provider],registeredTools:[lookup,large],maxConcurrentRequests:4,implementationHashes:{
  chat:process.env.SOLARIS_CHAT_IMPLEMENTATION_HASH??'a'.repeat(64),flow:process.env.SOLARIS_FLOW_IMPLEMENTATION_HASH??'a'.repeat(64),
  wait:'a'.repeat(64),tools:'a'.repeat(64),
},authorize:()=>true,resolveCredential:()=> 'local-model-key-not-a-real-secret'});
if(process.env.SOLARIS_RECOVER!=='0')await core.recover();
const http=createHttpServer(core,request=>request.headers.authorization==='Bearer local-contract-token-not-a-real-secret'?owner:undefined);
http.listen(Number(process.env.PORT), '127.0.0.1');
process.once('SIGTERM',()=>{http.close();void core.close().then(()=>process.exit(0));});
