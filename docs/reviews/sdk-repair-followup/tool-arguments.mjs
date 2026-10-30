import {createServer} from 'node:http';
import {mkdtemp,rm,readFile} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {randomUUID} from 'node:crypto';
const {createAgentServer,defineInteractiveChannel,defineTool}=await import(new URL('../../../typescript/dist/src/index.js',import.meta.url));
const bytes=Number(process.argv[2]??490000),args=JSON.stringify({blob:'x'.repeat(bytes)});
let modelCalls=0,toolCalls=0,wireBytes=0;
const http=createServer((req,res)=>{req.resume();modelCalls++;const delta=modelCalls===1?{tool_calls:[{index:0,id:'big-call',type:'function',function:{name:'big',arguments:args}}]}:{content:'done'};const frames=[{choices:[{index:0,delta,finish_reason:null}]},{choices:[{index:0,delta:{},finish_reason:modelCalls===1?'tool_calls':'stop'}]}];const wire=frames.map(frame=>'data: '+JSON.stringify(frame)+'\n\n').join('')+'data: [DONE]\n\n';wireBytes=Math.max(wireBytes,Buffer.byteLength(wire));res.writeHead(200,{'content-type':'text/event-stream'});res.end(wire);});
await new Promise(resolve=>http.listen(0,'127.0.0.1',resolve));
const dir=await mkdtemp(join(tmpdir(),'solaris-followup-args-'));
const owner={namespace:'audit',id:'owner',scope:'test'},id=randomUUID();
const core=await createAgentServer({dataDir:dir,implementationHashes:{chat:'a'.repeat(64)},registeredTools:[defineTool({name:'big',description:'Accept a blob',parameters:{type:'object',properties:{blob:{type:'string'}},required:['blob'],additionalProperties:false},sources:[],parseArguments:v=>v,execute:()=>{toolCalls++;return {data:'ok'};}})],channels:[defineInteractiveChannel({name:'chat',version:'1',tools:['big'],conversation:{model:'model/test',instructions:'Call big then answer',sampling:{maxOutputTokens:200000}}})],providers:[{id:'model',type:'chat-completions',baseUrl:`http://127.0.0.1:${http.address().port}/v1`,auth:{scheme:'bearer',credentialRef:'fixture'},models:[{id:'test',contextTokens:1000000,maxOutputTokens:200000}]}],authorize:()=>true,resolveCredential:()=> 'fixture'});
try{const session=await core.createSession({channel:'chat',sessionId:id,principal:owner});const sub=await session.submit({branchId:'main',requestId:'r',content:'q'.repeat(48000)});const result=await sub.wait();const activity=await session.activity();console.log(JSON.stringify({argBytes:bytes,inputBytes:48000,wireBytes,modelCalls,toolCalls,result,requests:activity.requests}));}
finally{await core.close();http.closeAllConnections();await new Promise(resolve=>http.close(resolve));await rm(dir,{recursive:true,force:true});}
