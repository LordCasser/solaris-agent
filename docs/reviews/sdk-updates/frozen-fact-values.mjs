import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
const { createAgentServer, defineInteractiveChannel, defineTool }=await import(new URL('../../../typescript/dist/src/index.js',import.meta.url));
const owner={namespace:'test',id:'alice',scope:'team'};
const provider={id:'model',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'test'},models:[{id:'text',contextTokens:16384,maxOutputTokens:1024}]};
const role={model:'model/text',instructions:'Investigate only supplied case.',sampling:{maxOutputTokens:256},end:{type:'object',properties:{text:{type:'string'}},required:['text'],additionalProperties:false},tools:['query']};
const query=defineTool({name:'query',description:'Read case evidence.',parameters:{type:'object',properties:{caseId:{type:'string'},filters:{type:'object',properties:{tags:{type:'array',items:{type:'string'}}},required:['tags'],additionalProperties:false}},required:['caseId','filters'],additionalProperties:false},sources:['cases'],parseArguments:v=>v,execute:()=>({data:{finding:{tags:['observed']}}})});
const channel=defineInteractiveChannel({name:'investigation',version:'1',tools:['query'],conversation:{...role,instructions:'PARENT'},limits:{timeoutMs:10000}});
const protocol={async *stream(r){if(!r.payload.messages.some(m=>m.role==='tool'))yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'q',name:'query',arguments:'{"caseId":"42","filters":{"tags":["x"]}}'}]};else yield {type:'result',text:'parent answer',stop:'stop'};}};
const dataDir=await mkdtemp(join(tmpdir(),'solaris-mutate-facts-'));
const options={dataDir,implementationHashes:{investigation:'a'.repeat(64)},channels:[channel],providers:[provider],registeredTools:[query],authorize:()=>true,resolveCredential:()=> 'secret',protocol};
let server=await createAgentServer(options);
try {const sessionId=randomUUID(),session=await server.createSession({channel:'investigation',sessionId,principal:owner});const conversationId=(await session.view()).conversationId;const receipt=await session.submit({branchId:'main',requestId:'r',content:'root'});console.log('status',(await receipt.wait()).status);const first=await session.toolFacts({requestId:'r',conversationId});const fact=first.items[0];
for(const [name,wrapper] of [['arguments',fact.arguments],['evidence',fact.evidence]]) {const nested=name==='arguments'?wrapper.value.filters.tags:wrapper.value.finding.tags;console.log(name,'value frozen?',Object.isFrozen(wrapper.value),'nested frozen?',Object.isFrozen(nested));try {console.log('mutate nested array',Reflect.set(nested,0,'tampered'));}catch(e){console.log('mutate nested threw',e.name);} }
console.log('reassign response wrapper',Reflect.set(fact.arguments,'value',{caseId:'tampered',filters:{tags:['tampered']}}));
const hot=await session.toolFacts({requestId:'r',conversationId});console.log('hot values',JSON.stringify(hot.items[0].arguments),JSON.stringify(hot.items[0].evidence));
await server.close();server=await createAgentServer(options);const coldSession=await server.openSession({channel:'investigation',sessionId,principal:owner});const cold=await coldSession.toolFacts({requestId:'r',conversationId});console.log('cold values',JSON.stringify(cold.items[0].arguments),JSON.stringify(cold.items[0].evidence));
} finally {await server.close();await rm(dataDir,{recursive:true,force:true});}
