import {mkdtemp,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {randomUUID} from 'node:crypto';
const {createAgentServer,defineWorkflowChannel,defineTool}=await import(new URL('../../../typescript/dist/src/index.js',import.meta.url));
const dir=await mkdtemp(join(tmpdir(),'audit-workflow-fact-'));
let ref;
const role={model:'model/text',instructions:'Worker',sampling:{maxOutputTokens:64},tools:['query'],end:{type:'object',properties:{answer:{type:'string'}},required:['answer'],additionalProperties:false}};
const query=defineTool({name:'query',description:'Query',parameters:{type:'object',properties:{},additionalProperties:false},parseArguments:v=>v,execute:()=>({data:{ok:true}})});
const channel=defineWorkflowChannel({name:'flow',version:'1',tools:['query'],readOutput:text=>text,execute:{configurations:{worker:role},initial:()=>null,async advance(_,ctx){const value=await ctx.investigate('probe','worker','case');if(value.status==='working')return;ref=value.ref;await ctx.finish('done');}}});
const core=await createAgentServer({dataDir:dir,channels:[channel],registeredTools:[query],providers:[{id:'model',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'key'},models:[{id:'text',contextTokens:8192,maxOutputTokens:256}]}],implementationHashes:{flow:'a'.repeat(64)},authorize:()=>true,resolveCredential:()=> 'test',protocol:{async *stream(r){yield{type:'result',text:'',stop:'tools',toolCalls:[r.payload.messages.some(m=>m.role==='tool')?{id:'end',name:'end',arguments:'{"answer":"done"}'}:{id:'query',name:'query',arguments:'{}'}]};}}});
try{const session=await core.createSession({channel:'flow',sessionId:randomUUID(),principal:{namespace:'audit',id:'owner',scope:'test'}});console.log(await(await session.submit({requestId:'r',content:'case',branchId:(await session.view()).branch.branchId})).wait());console.log(JSON.stringify(await session.toolFacts({requestId:'r',investigationRef:ref})));}finally{await core.close();await rm(dir,{recursive:true,force:true});}
