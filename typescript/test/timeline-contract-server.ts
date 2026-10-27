import { randomUUID } from 'node:crypto';
import { createAgentServer, createHttpServer, defineInteractiveChannel, defineWorkflowChannel, defineTool } from '../src/index.js';
import type { Json, Endpoint } from '../src/index.js';

const model={endpoint:'fixture',modelId:'contract-model'},sampling={maxOutputTokens:128};
const endpoint:Endpoint={id:'fixture',type:'chat-completions',baseUrl:process.env.SOLARIS_ENDPOINT!,auth:{scheme:'bearer',credentialRef:'fixture'},models:[{id:'contract-model',contextTokens:Number(process.env.SOLARIS_CONTEXT_TOKENS??8192),maxOutputTokens:128}]};
const owner={namespace:'fixture',id:'owner',scope:'team'};
const lookup=defineTool({name:'lookup',description:'Look up controlled evidence.',parameters:{type:'object',properties:{query:{type:'string'}},required:['query'],additionalProperties:false},sources:[],parseArguments:value=>value as {query:string},execute:()=>({data:{evidence:'saved'}})});
const chat=defineInteractiveChannel({name:'chat',version:'1',instructions:'Contract chat.',conversation:{model,sampling,instructions:'',context:{keepRecentTokens:256}},limits:{timeoutMs:60_000,maxQueuedInputs:4,headroomTokens:128,maxModelCalls:40}});
type Input={value:string;token:string};type Checkpoint={stage:number;initial:string;investigationRef?:string};
const flow=defineWorkflowChannel<Input,Json,Checkpoint>({name:'flow',version:'1',tools:['lookup'],limits:{timeoutMs:60_000,headroomTokens:128},parseInput:value=>{if(typeof value!=='string')throw new Error('invalid-input');return {value,token:randomUUID()};},readOutput:text=>JSON.parse(text),execute:{
  roles:{worker:{model,sampling,instructions:'Contract investigation.',tools:['lookup'],end:{type:'object',properties:{answer:{type:'string'}},required:['answer'],additionalProperties:false}},finish:{model,sampling,instructions:'Contract finish.'}},
  initial:()=>({stage:0,initial:randomUUID()}),progress:c=>({stage:c.stage}),
  async advance(checkpoint,ctx){
    if(checkpoint.stage===0){const child=await ctx.investigate('probe','worker',ctx.input.value);if(child.status==='working')return;await ctx.toolFacts({investigationRef:child.ref});await ctx.save({stage:1,initial:checkpoint.initial,investigationRef:child.ref});return;}
    const facts=await ctx.toolFacts({investigationRef:checkpoint.investigationRef!});
    const result=await ctx.request('finish','finish',`phase-final|${checkpoint.initial}|${ctx.input.token}`);if(result.status==='working')return;
    await ctx.finish(JSON.stringify({text:result.text,initial:checkpoint.initial,token:ctx.input.token,names:facts.items.map(fact=>fact.name)}));
  },
}});
const core=await createAgentServer({dataDir:process.env.SOLARIS_DATA_DIR!,channels:[chat,flow],endpoints:[endpoint],tools:[lookup],implementationHash:'a'.repeat(64),authorize:()=>true,resolveCredential:()=> 'local-model-key-not-a-real-secret'});
await core.recover();
const http=createHttpServer(core,request=>request.headers.authorization==='Bearer local-contract-token-not-a-real-secret'?owner:undefined);
http.listen(Number(process.env.PORT), '127.0.0.1');
process.once('SIGTERM',()=>{http.close();void core.close().then(()=>process.exit(0));});
