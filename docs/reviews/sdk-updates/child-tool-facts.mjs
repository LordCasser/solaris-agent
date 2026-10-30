import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
const { createAgentServer, defineInteractiveChannel, defineTool }=await import(new URL('../../../typescript/dist/src/index.js',import.meta.url));
const owner={namespace:'test',id:'alice',scope:'team'};
const provider={id:'model',type:'chat-completions',baseUrl:'https://example.invalid/v1',auth:{scheme:'bearer',credentialRef:'test'},models:[{id:'text',contextTokens:16384,maxOutputTokens:1024}]};
const role={model:'model/text',instructions:'Investigate only supplied case.',sampling:{maxOutputTokens:256},end:{type:'object',properties:{text:{type:'string'}},required:['text'],additionalProperties:false}};
const query=defineTool({name:'query',description:'Read case evidence.',parameters:{type:'object',properties:{caseId:{type:'string'}},required:['caseId'],additionalProperties:false},sources:['cases'],parseArguments:v=>v,execute:()=>({data:{finding:'observed'}})});
const channel=defineInteractiveChannel({name:'investigation',version:'1',tools:[],conversation:{...role,instructions:'PARENT'},delegation:{targets:{worker:{...role,instructions:'WORKER',tools:['query']}},maxGeneration:1,maxChildren:2},limits:{timeoutMs:10000,maxModelCalls:20,maxToolCalls:30,toolTimeoutMs:5000}});
const protocol={async *stream(r){const p=r.payload; if(p.messages[0]?.content.includes('WORKER')){if(!p.messages.some(m=>m.role==='tool'))yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'q',name:'query',arguments:'{"caseId":"42"}'}]};else yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'end',name:'end',arguments:'{"text":"child answer"}'}]};return;} if(!p.messages.some(m=>m.role==='tool'))yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'create',name:'conversation_create',arguments:JSON.stringify({key:'worker-1',target:'worker',material:'child task'})}]}; else yield {type:'result',text:'parent answer',stop:'stop'};}};
const dataDir=await mkdtemp(join(tmpdir(),'solaris-child-facts-'));
const server=await createAgentServer({dataDir,implementationHashes:{investigation:'a'.repeat(64)},channels:[channel],providers:[provider],registeredTools:[query],authorize:()=>true,resolveCredential:()=> 'secret',protocol});
try {const session=await server.createSession({channel:'investigation',sessionId:randomUUID(),principal:owner});const receipt=await session.submit({branchId:'main',requestId:'r',content:'root'});console.log('status',(await receipt.wait()).status);const activity=await session.activity();const child=activity.conversations.find(c=>c.parentConversationId);console.log('child',child);try {console.log('facts',await session.toolFacts({requestId:'r',conversationId:child.conversationId}));} catch(e) {console.log('error',e.code,e.status,e.message);}}
finally {await server.close();await rm(dataDir,{recursive:true,force:true});}
