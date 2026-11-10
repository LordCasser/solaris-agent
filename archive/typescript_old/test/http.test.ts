import test from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { get } from 'node:http';
import { randomUUID } from 'node:crypto';
import { mkdtemp,rm,readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createAgentServer,defineGenerationChannel,ServiceError } from '../src/index.js';
import { createHttpServer } from '../examples/http-server.js';
import type { ProviderProtocol } from '../src/types.js';

async function host(t:test.TestContext,protocol:ProviderProtocol={async *stream(){yield {type:'result',text:'answer',stop:'stop'};}},authenticate?:Parameters<typeof createHttpServer>[1],readOutput:(text:string)=>{text:string}=text=>({text})) {
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-http-'));
  let readable=true,tokenValid=true;
  const core=await createAgentServer({dataDir,implementationHashes:{text:'a'.repeat(64)},channels:[defineGenerationChannel({name:'text',version:'1',knowledge:[{source:'materials',text:'private material'}],generate:{model:'test/x',instructions:'Answer',sampling:{maxOutputTokens:50}},readOutput})],providers:[{id:'test',type:'chat-completions',baseUrl:'https://example.invalid',auth:{scheme:'bearer',credentialRef:'key'},models:[{id:'x',contextTokens:4096,maxOutputTokens:100}]}],authorize:a=>a.action!=='read'||!a.sources.includes('materials')||readable,resolveCredential:()=> 'secret',protocol});
  const server=createHttpServer(core,authenticate??(req=>tokenValid && ['Bearer a','Bearer b'].includes(req.headers.authorization??'')?{namespace:'test',id:req.headers.authorization!.slice(7),scope:'team'}:undefined));
  server.listen(0,'127.0.0.1');await once(server,'listening');
  const address=server.address();assert.ok(address&&typeof address==='object');const base=`http://127.0.0.1:${address.port}`;
  t.after(async()=>{server.close();server.closeAllConnections();await core.close();await rm(dataDir,{recursive:true,force:true});});
  async function request(path:string,method='GET',body?:unknown,token='a') {return fetch(base+path,{method,headers:{authorization:`Bearer ${token}`,'content-type':'application/json'},...(body===undefined?{}:{body:JSON.stringify(body)})});}
  return {base,request,core,dataDir,denyRead:()=>{readable=false;},restoreRead:()=>{readable=true;},expireToken:()=>{tokenValid=false;}};
}

test('REST statuses, Location, original ID, methods, and input restrictions',async t=>{
  const {request}=await host(t);const path=`/channels/text/sessions/${randomUUID()}`;
  let response=await request(path,'PUT',{});assert.equal(response.status,201);assert.equal(response.headers.get('location'),path);assert.equal(response.headers.get('cache-control'),'no-store');
  response=await request(path,'PUT',{});assert.equal(response.status,200);
  response=await request(path,'GET',undefined,'b');assert.equal(response.status,403);
  response=await request(path,'PATCH');assert.equal(response.status,405);assert.equal(response.headers.get('allow'),'GET, PUT, DELETE');
  response=await request(`${path}/inputs`,'POST',{requestId:'q',content:'hello',mode:'followUp'});assert.equal(response.status,400);
  response=await request(`${path}/inputs`,'POST',{requestId:'q',content:'hello'});assert.equal(response.status,202);assert.equal((await response.json()).status,'accepted');assert.equal(response.headers.get('location'),`${path}/inputs/q`);
  response=await request(`${path}/inputs`,'POST',{requestId:'q',content:{different:true}});assert.equal(response.status,200);
  response=await request(`${path}/inputs`,'POST',{requestId:'new',content:'hello'});assert.equal(response.status,409);
  response=await request(`${path}/inputs/missing`);assert.equal(response.status,404);
  response=await request('/channels/text/sessions?limit=1');assert.equal(response.status,200);assert.equal((await response.json()).items.length,1);
  response=await request('/channels/text/sessions?limit=0');assert.equal(response.status,400);
  response=await request(`${path}/messages`);assert.equal(response.status,404);
});

test('session HTTP metadata is immutable across create retries and DELETE returns an empty 204',async t=>{
  const {request}=await host(t),sessionId=randomUUID(),path=`/channels/text/sessions/${sessionId}`;
  let response=await request(path,'PUT',{metadata:{businessId:'duplicate',nested:{unicode:'雪',values:[null,1]}}});assert.equal(response.status,201);
  assert.deepEqual((await response.json() as any).metadata,{businessId:'duplicate',nested:{unicode:'雪',values:[null,1]}});
  response=await request(path,'PUT',{metadata:{businessId:'replacement'}});assert.equal(response.status,200);
  assert.deepEqual((await response.json() as any).metadata,{businessId:'duplicate',nested:{unicode:'雪',values:[null,1]}});
  response=await request(`/channels/text/sessions/${randomUUID()}`,'PUT',{metadata:[]});assert.equal(response.status,400);
  assert.deepEqual((await response.json() as any).error,{code:'invalid-metadata',message:'invalid-metadata'});
  response=await request(path,'DELETE');assert.equal(response.status,204);assert.equal(await response.text(),'');
  response=await request(path);assert.equal(response.status,404);assert.deepEqual((await response.json() as any).error,{code:'session-not-found',message:'session-not-found'});
  response=await request(`/channels/text/sessions/${sessionId}`,'DELETE');assert.equal(response.status,404);
  assert.equal((await request('/channels/text/sessions')).status,200);
});

test('completed model response is readable by requestRef and incomplete response stays 404',async t=>{
  const gate=(()=>{let resolve!:()=>void;return {promise:new Promise<void>(r=>resolve=r),resolve:()=>resolve()};})();
  let entered!:()=>void;const started=new Promise<void>(resolve=>entered=resolve);
  const {request}=await host(t,{async *stream(){entered();await gate.promise;yield {type:'delta',kind:'reasoning',text:'private reasoning'};yield {type:'delta',text:'visible answer'};yield {type:'result',text:'visible answer',stop:'stop'};}});
  const path=`/channels/text/sessions/${randomUUID()}`;await request(path,'PUT',{});
  const accepted=await request(`${path}/inputs`,'POST',{requestId:'reasoning',content:'prompt'});assert.equal(accepted.status,202);
  await started;const activity=await request(`${path}/activity`);const requestRef=(await activity.json() as any).requests[0].requestRef;
  const running=await request(`${path}/responses/${requestRef}`);assert.equal(running.status,404);
  gate.resolve();
  for(let i=0;i<100;i++){const state=await request(`${path}/inputs/reasoning`).then(value=>value.json()) as any;if(state.status==='completed')break;await new Promise(resolve=>setTimeout(resolve,5));}
  const response=await request(`${path}/responses/${requestRef}`);assert.equal(response.status,200);
  assert.deepEqual(await response.json(),{sessionId:path.split('/').at(-1),requestRef,commitSeq:(await request(`${path}/activity`).then(value=>value.json()) as any).commitSeq,model:'test/x',text:'visible answer',stop:'stop',blocks:[{type:'reasoning',text:'private reasoning'},{type:'text',text:'visible answer'}]});
  const missing=await request(`${path}/responses/missing`);assert.equal(missing.status,404);assert.deepEqual((await missing.json() as any).error,{code:'response-not-found',message:'response-not-found'});
});

test('response reads recheck current material authorization after a completed result',async t=>{
  const {request,denyRead}=await host(t,{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}});
  const path=`/channels/text/sessions/${randomUUID()}`;await request(path,'PUT',{});
  await request(`${path}/inputs`,'POST',{requestId:'read-check',content:'prompt'});
  for(let i=0;i<100;i++){const state=await request(`${path}/inputs/read-check`).then(value=>value.json()) as any;if(state.status==='completed')break;await new Promise(resolve=>setTimeout(resolve,5));}
  const activity=await request(`${path}/activity`).then(value=>value.json()) as any,ref=activity.requests[0].requestRef;
  denyRead();const response=await request(`${path}/responses/${ref}`);assert.equal(response.status,403);
});

test('context HTTP query is unique, read-authorized, and available once the request is frozen',async t=>{
  const {request,denyRead}=await host(t,{async *stream(){yield {type:'usage',usage:{input:777,output:8},finalFields:['input','output']};yield {type:'result',text:'answer',stop:'stop',usage:{input:777,output:8},finalFields:['input','output']};}});
  const path=`/channels/text/sessions/${randomUUID()}`;await request(path,'PUT',{});await request(`${path}/inputs`,'POST',{requestId:'context',content:'prompt'});
  let state:any;for(let i=0;i<100;i++){state=await request(`${path}/inputs/context`).then(value=>value.json());if(state.status==='completed')break;await new Promise(resolve=>setTimeout(resolve,5));}
  const ref=((await request(`${path}/activity`).then(value=>value.json()) as any).requests[0]).requestRef;
  const response=await request(`${path}/context?requestRef=${encodeURIComponent(ref)}`);assert.equal(response.status,200);
  const value=await response.json() as any;
  assert.deepEqual(Object.keys(value).sort(),['sessionId','requestRef','commitSeq','model','contextTokens','estimatedInputTokens','reservedOutputTokens','headroomTokens','remainingInputTokens'].sort());
  assert.equal(value.model,'test/x');assert.equal(value.contextTokens,4096);assert.equal(value.reservedOutputTokens,50);assert.equal(value.headroomTokens,1024);assert.notEqual(value.estimatedInputTokens,777);
  assert.equal((await request(`${path}/context`)).status,400);
  assert.equal((await request(`${path}/context?requestRef=${ref}&requestRef=${ref}`)).status,400);
  assert.equal((await request(`${path}/context?requestRef=`)).status,400);
  const missing=await request(`${path}/context?requestRef=missing`);assert.equal(missing.status,404);assert.deepEqual((await missing.json() as any).error,{code:'request-not-found',message:'request-not-found'});
  denyRead();assert.equal((await request(`${path}/context?requestRef=${ref}`)).status,403);
});

test('combined streamed text and reasoning respect the shared content byte limit',async t=>{
  const {request}=await host(t,{async *stream(){yield {type:'delta',kind:'reasoning',text:'r'.repeat(600_000)};yield {type:'delta',kind:'text',text:'t'.repeat(500_000)};yield {type:'result',text:'t'.repeat(500_000),stop:'stop'};}});
  const path=`/channels/text/sessions/${randomUUID()}`;await request(path,'PUT',{});
  const accepted=await request(`${path}/inputs`,'POST',{requestId:'oversized',content:'prompt'});assert.equal(accepted.status,202);
  let state:any;for(let i=0;i<100;i++){state=await request(`${path}/inputs/oversized`).then(value=>value.json());if(['failed','completed'].includes(state.status))break;await new Promise(resolve=>setTimeout(resolve,5));}
  assert.equal(state.status,'failed');assert.equal(state.error.code,'output-too-large');
  const activity=await request(`${path}/activity`).then(value=>value.json()) as any;assert.equal((await request(`${path}/responses/${activity.requests[0].requestRef}`)).status,404);
});

test('HTTP service errors preserve optional details without inventing them',async t=>{
  const details={constraint:'target',conversationId:'conversation-1',target:'worker'};
  const denied=await host(t,undefined,()=>{throw new ServiceError('conversation-forbidden',403,details);});
  const response=await denied.request('/channels/text/sessions');assert.equal(response.status,403);
  assert.deepEqual(await response.json(),{error:{code:'conversation-forbidden',message:'conversation-forbidden',details}});
  const ordinary=await host(t,undefined,()=>{throw new ServiceError('not-found',404);});
  const missing=await ordinary.request('/channels/text/sessions');assert.equal(missing.status,404);
  assert.deepEqual(await missing.json(),{error:{code:'not-found',message:'not-found'}});
});

test('SSE reconnect starts with snapshot then original final result, never model deltas',async t=>{
  let calls=0;const {request}=await host(t,{async *stream(){calls++;yield {type:'result',text:'whole',stop:'stop'};}});
  const path=`/channels/text/sessions/${randomUUID()}`;await request(path,'PUT',{});await request(`${path}/inputs`,'POST',{requestId:'q',content:'x'});
  const first=await request(`${path}/inputs/q/events`);assert.equal(first.status,200);const text=await first.text();assert.ok(text.startsWith('event: snapshot\n'));assert.ok(text.includes('event: result\n'));assert.ok(!text.includes('event: delta'));
  const again=await request(`${path}/inputs/q/events`);assert.ok((await again.text()).includes('whole'));assert.equal(calls,1);
});

test('structured accepted failure is identical in HTTP history and SSE result',async t=>{
  const details={constraint:'material-read',conversationId:'c-1'};
  const {request}=await host(t,{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}},undefined,()=>{throw new ServiceError('conversation-forbidden',403,details);});
  const path=`/channels/text/sessions/${randomUUID()}`;await request(path,'PUT',{});
  const accepted=await request(`${path}/inputs`,'POST',{requestId:'structured',content:'x'});assert.equal(accepted.status,202);
  const events=await request(`${path}/inputs/structured/events`),body=await events.text();
  const result=body.split('event: result\ndata: ').at(-1)!.split('\n')[0];
  assert.deepEqual(JSON.parse(result).input.error,{code:'conversation-forbidden',message:'conversation-forbidden',details});
  const history=await request(`${path}/inputs/structured`);assert.deepEqual((await history.json()).error,{code:'conversation-forbidden',message:'conversation-forbidden',details});
});

test('SSE disconnected by browser does not cancel execution; wait can reconnect',async t=>{
  let release!:()=>void;const gate=new Promise<void>(resolve=>release=resolve);
  const {request,base}=await host(t,{async *stream(){await gate;yield {type:'result',text:'kept',stop:'stop'};}});
  const path=`/channels/text/sessions/${randomUUID()}`;await request(path,'PUT',{});await request(`${path}/inputs`,'POST',{requestId:'q',content:'x'});
  const controller=new AbortController();const response=await fetch(base+`${path}/inputs/q/events`,{headers:{authorization:'Bearer a'},signal:controller.signal});
  const reader=response.body!.getReader();await reader.read();controller.abort();await reader.cancel().catch(()=>{});release();
  const later=await request(`${path}/inputs/q/events`);const text=await later.text();assert.ok(text.includes('"status":"completed"'));assert.ok(!text.includes('"status":"cancelled"'));
});

test('expired credentials close SSE without delivering the completed body',async t=>{
  let release!:()=>void;const gate=new Promise<void>(resolve=>release=resolve);
  const {request,expireToken,core}=await host(t,{async *stream(){await gate;yield {type:'result',text:'sensitive',stop:'stop'};}});
  const id=randomUUID(),path=`/channels/text/sessions/${id}`;await request(path,'PUT',{});await request(`${path}/inputs`,'POST',{requestId:'q',content:'x'});
  const response=await request(`${path}/inputs/q/events`);const reader=response.body!.getReader();await reader.read();expireToken();release();
  let rest='';try{while(true){const chunk=await reader.read();if(chunk.done)break;rest+=new TextDecoder().decode(chunk.value);}}catch{}
  assert.ok(!rest.includes('sensitive'));
  const session=await core.openSession({channel:'text',sessionId:id,principal:{namespace:'test',id:'a',scope:'team'}});
  assert.equal((await session.submission('q').wait()).status,'completed');
});

test('SSE does not deliver buffered body after material read permission is revoked during HTTP authentication',async t=>{
  let authStarted!:()=>void,releaseAuth!:()=>void;
  const authWaiting=new Promise<void>(resolve=>authStarted=resolve);
  const authGate=new Promise<void>(resolve=>releaseAuth=resolve);
  let eventAuthentications=0;
  const authenticate:Parameters<typeof createHttpServer>[1]=async req=>{
    if(req.url?.endsWith('/events')&&++eventAuthentications===2) { authStarted(); await authGate; }
    return {namespace:'test',id:'a',scope:'team'};
  };
  const marker='private-answer-marker';
  const {request,base,denyRead,restoreRead,core}=await host(t,{async *stream(){yield {type:'result',text:marker+'x'.repeat(256*1024),stop:'stop'};}},authenticate);
  const id=randomUUID(),path=`/channels/text/sessions/${id}`;
  await request(path,'PUT',{});await request(`${path}/inputs`,'POST',{requestId:'q',content:'x'});
  const principal={namespace:'test',id:'a',scope:'team'};
  const session=await core.openSession({channel:'text',sessionId:id,principal});
  assert.equal((await session.submission('q').wait()).status,'completed');

  const pending=new Promise<{status:number|undefined;text:string}>(resolve=>{
    let status:number|undefined,delivered='',finished=false;
    const finish=()=>{if(!finished){finished=true;resolve({status,text:delivered});}};
    const req=get(`${base}${path}/inputs/q/events`,{headers:{authorization:'Bearer a'}},res=>{
      status=res.statusCode;res.setEncoding('utf8');res.on('data',chunk=>delivered+=chunk);
      res.on('end',finish);res.on('aborted',finish);res.on('close',finish);
    });
    req.on('error',finish);
  });
  await authWaiting;
  denyRead();releaseAuth();
  const response=await pending;
  restoreRead();
  assert.equal((await session.submission('q').wait()).status,'completed');
  assert.equal(response.status,403);
  assert.equal(response.text.includes(marker),false);
});

test('idle SSE sends only a transient heartbeat and disconnect does not cancel work',async t=>{
  t.mock.timers.enable({apis:['setInterval']});
  let release!:()=>void;const gate=new Promise<void>(resolve=>release=resolve);
  const {request,base}=await host(t,{async *stream(){await gate;yield {type:'result',text:'done',stop:'stop'};}});
  const path=`/channels/text/sessions/${randomUUID()}`;
  await request(path,'PUT',{});await request(`${path}/inputs`,'POST',{requestId:'q',content:'x'});
  const controller=new AbortController();
  const response=await fetch(base+`${path}/inputs/q/events`,{headers:{authorization:'Bearer a'},signal:controller.signal});
  const reader=response.body!.getReader();await reader.read();
  t.mock.timers.tick(15_000);
  let chunk='';while(!chunk.includes(': keep-alive\n\n')){const next=await reader.read();assert.equal(next.done,false);chunk+=new TextDecoder().decode(next.value);}
  controller.abort();await reader.cancel().catch(()=>{});release();
  const later=await request(`${path}/inputs/q/events`);
  assert.ok((await later.text()).includes('"status":"completed"'));
});

test('read denial rejects new observation before SSE headers but cancellation still works',async t=>{
  const {request,denyRead,restoreRead}=await host(t,{async *stream(_request,signal){await new Promise((_,reject)=>signal.addEventListener('abort',()=>reject(signal.reason),{once:true}));}});
  const path=`/channels/text/sessions/${randomUUID()}`;await request(path,'PUT',{});await request(`${path}/inputs`,'POST',{requestId:'q',content:'x'});denyRead();
  const denied=await request(`${path}/inputs/q/events`);assert.equal(denied.status,403);assert.match(denied.headers.get('content-type')!,/application\/json/);
  const cancel=await request(`${path}/cancellations`,'POST',{});assert.equal(cancel.status,200);assert.equal((await cancel.json()).status,'cancelled');
  restoreRead();assert.equal((await(await request(`${path}/inputs/q`)).json()).status,'cancelled');
});

for(const denial of ['expired credential','revoked material read'] as const) {
  test(`idle SSE rechecks ${denial} on heartbeat without changing the journal`,{timeout:3000},async t=>{
    t.mock.timers.enable({apis:['setInterval']});
    let release!:()=>void,started!:()=>void;
    const gate=new Promise<void>(resolve=>release=resolve),running=new Promise<void>(resolve=>started=resolve);
    const {request,core,dataDir,expireToken,denyRead,restoreRead}=await host(t,{async *stream(){started();await gate;yield {type:'result',text:'saved',stop:'stop'};}});
    t.after(()=>release());
    const id=randomUUID(),path=`/channels/text/sessions/${id}`;
    await request(path,'PUT',{});await request(`${path}/inputs`,'POST',{requestId:'q',content:'x'});await running;
    const response=await request(`${path}/inputs/q/events`),reader=response.body!.getReader();
    await reader.read();
    const file=join(dataDir,'text','sessions',id,'main.jsonl'),before=await readFile(file,'utf8');
    if(denial==='expired credential')expireToken();else denyRead();
    t.mock.timers.tick(15_000);
    const next=await reader.read().catch(()=>({done:true}));
    assert.equal(next.done,true);
    assert.equal(await readFile(file,'utf8'),before);
    restoreRead();release();
    const session=await core.openSession({channel:'text',sessionId:id,principal:{namespace:'test',id:'a',scope:'team'}});
    assert.equal((await session.submission('q').wait()).status,'completed');
  });
}

test('pending heartbeat authentication serializes result delivery and rechecks material access', {timeout:3000},async t=>{
  t.mock.timers.enable({apis:['setInterval']});
  let releaseModel!:()=>void,releaseAuth!:()=>void,authStarted!:()=>void;
  const modelGate=new Promise<void>(resolve=>releaseModel=resolve);
  const authGate=new Promise<void>(resolve=>releaseAuth=resolve),checking=new Promise<void>(resolve=>authStarted=resolve);
  let authCalls=0,activeAuth=0,maxAuth=0;
  const {request,core,denyRead,restoreRead}=await host(t,{async *stream(){await modelGate;yield {type:'result',text:'private result',stop:'stop'};}},async req=>{
    if(req.url?.endsWith('/events')) {
      activeAuth++;maxAuth=Math.max(maxAuth,activeAuth);
      try {if(++authCalls===3){authStarted();await authGate;}}
      finally {activeAuth--;}
    }
    return {namespace:'test',id:'a',scope:'team'};
  });
  t.after(()=>{releaseAuth();releaseModel();});
  const id=randomUUID(),path=`/channels/text/sessions/${id}`;
  await request(path,'PUT',{});await request(`${path}/inputs`,'POST',{requestId:'q',content:'x'});
  const response=await request(`${path}/inputs/q/events`),reader=response.body!.getReader();await reader.read();
  t.mock.timers.tick(15_000);await checking;releaseModel();
  const session=await core.openSession({channel:'text',sessionId:id,principal:{namespace:'test',id:'a',scope:'team'}});
  assert.equal((await session.submission('q').wait()).status,'completed');
  t.mock.timers.tick(15_000);
  assert.equal(authCalls,3);assert.equal(maxAuth,1);
  denyRead();releaseAuth();
  let rest='';try {while(true){const chunk=await reader.read();if(chunk.done)break;rest+=new TextDecoder().decode(chunk.value);}}catch{}
  assert.equal(rest.includes('private result'),false);
  restoreRead();
  const reconnect=await request(`${path}/inputs/q/events`);
  assert.ok((await reconnect.text()).includes('private result'));
});
