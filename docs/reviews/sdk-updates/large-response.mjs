import {createServer} from 'node:http';
import {mkdtemp,rm} from 'node:fs/promises';
import {tmpdir} from 'node:os';
import {join} from 'node:path';
import {randomUUID} from 'node:crypto';
const {createAgentServer,defineInteractiveChannel}=await import(new URL('../../../typescript/dist/src/index.js',import.meta.url));
const size=Number(process.argv[2]??300000),text='x'.repeat(size),dir=await mkdtemp(join(tmpdir(),'audit-wire-size-'));
const data=[{choices:[{index:0,delta:{content:text},finish_reason:null}]},{choices:[{index:0,delta:{},finish_reason:'stop'}]}].map(frame=>'data: '+JSON.stringify(frame)+'\n\n').join('')+'data: [DONE]\n\n';
let requests=0;
const provider=createServer((req,res)=>{req.resume();requests++;res.writeHead(200,{'Content-Type':'text/event-stream'});res.end(data);});
await new Promise(resolve=>provider.listen(0,'127.0.0.1',resolve));
const owner={namespace:'audit',id:'owner',scope:'test'};
const core=await createAgentServer({dataDir:dir,channels:[defineInteractiveChannel({name:'chat',version:'1',conversation:{model:'model/test',instructions:'answer',sampling:{maxOutputTokens:100000}}})],providers:[{id:'model',type:'chat-completions',baseUrl:`http://127.0.0.1:${provider.address().port}/v1`,auth:{scheme:'bearer',credentialRef:'fixture'},models:[{id:'test',contextTokens:1000000,maxOutputTokens:100000}]}],implementationHashes:{chat:'a'.repeat(64)},authorize:()=>true,resolveCredential:()=> 'not-a-real-secret'});
try{
 const s=await core.createSession({channel:'chat',sessionId:randomUUID(),principal:owner});
 const sub=await s.submit({requestId:'r',content:'question',branchId:(await s.view()).branch.branchId});
 const out=await sub.wait();
 const requestsView=(await s.activity()).requests;
 const accepted=await s.response(requestsView[0].requestRef);
 console.log(JSON.stringify({wireBytes:Buffer.byteLength(data),textBytes:size,requests,outcome:out.status==='completed'?{status:out.status,outputLength:out.output.length}:out,acceptedResponseLength:accepted.text.length}));
}finally{await core.close();provider.closeAllConnections();await new Promise(resolve=>provider.close(resolve));await rm(dir,{recursive:true,force:true});}
