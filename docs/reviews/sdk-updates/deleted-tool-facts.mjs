import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
const { createAgentServer, defineInteractiveChannel, defineTool }=await import(new URL('../../../typescript/dist/src/index.js',import.meta.url));
const owner={namespace:'test',id:'alice',scope:'team'};
const provider={id:'model',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'test'},models:[{id:'text',contextTokens:16384,maxOutputTokens:1024}]};
const role={model:'model/text',instructions:'Investigate only supplied case.',sampling:{maxOutputTokens:256},end:{type:'object',properties:{text:{type:'string'}},required:['text'],additionalProperties:false},tools:['query']};
const query=defineTool({name:'query',description:'Read case evidence.',parameters:{type:'object',properties:{caseId:{type:'string'}},required:['caseId'],additionalProperties:false},sources:['cases'],parseArguments:v=>v,execute:()=>({data:{finding:'observed'}})});
const channel=defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],conversation:{...role,instructions:'PARENT'},limits:{timeoutMs:10000}});
const protocol={async *stream(r){if(!r.payload.messages.some(m=>m.role==='tool'))yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'q',name:'query',arguments:'{"caseId":"42"}'}]};else yield {type:'result',text:'parent answer',stop:'stop'};}};
const dataDir=await mkdtemp(join(tmpdir(),'solaris-delete-facts-'));
const server=await createAgentServer({dataDir,implementationHashes:{investigation:'a'.repeat(64)},channels:[channel],providers:[provider],registeredTools:[query],authorize:()=>true,resolveCredential:()=> 'secret',protocol});
try {const sessionId=randomUUID(),session=await server.createSession({channel:'investigation',sessionId,principal:owner});const root=(await session.view()).conversationId;const receipt=await session.submit({branchId:'main',requestId:'r',content:'root'});console.log('status',(await receipt.wait()).status);const before=await session.toolFacts({requestId:'r',conversationId:root});console.log('before facts',before.items.length,before.items[0]?.name);await server.deleteSession({channel:'investigation',sessionId,principal:owner});
for (const method of ['toolFacts','readToolValue']) {try {const result=method==='toolFacts'?await session.toolFacts({requestId:'r',conversationId:root}):await session.readToolValue({requestId:'r',conversationId:root,callRef:before.items[0].callRef,field:'evidence',offset:0,maxBytes:1000});console.log('after delete',method,result);}catch(e){console.log('after delete',method,'ERROR',e.code,e.status,e.message);}}
} finally {await server.close();await rm(dataDir,{recursive:true,force:true});}
