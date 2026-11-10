import test from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createAgentServer, defineInteractiveChannel } from '../src/index.js';
import { createHttpServer } from '../examples/http-server.js';
import type { ProviderProtocol, Principal } from '../src/types.js';

const principal:Principal={namespace:'test',id:'alice',scope:'team'};
const provider={id:'test',type:'chat-completions' as const,baseUrl:'https://model.invalid/v1',auth:{scheme:'bearer' as const,credentialRef:'key'},models:[{id:'text',contextTokens:8192,maxOutputTokens:1024}]};

function interactive() {
  return defineInteractiveChannel({
    name:'chat',version:'1',
    conversation:{model:'test/text',instructions:'Answer briefly.',sampling:{maxOutputTokens:128}},
    limits:{timeoutMs:20_000,maxModelCalls:4},
  });
}

async function host(t:test.TestContext,protocol:ProviderProtocol,canRead:()=>boolean=()=>true) {
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-interactive-http-'));
  const core=await createAgentServer({
    dataDir,implementationHashes:{chat:'b'.repeat(64)},channels:[interactive()],providers:[provider],
    authorize:access=>access.action!=='read'||canRead(),resolveCredential:()=> 'test-secret',protocol,
  });
  const server=createHttpServer(core,request=>request.headers.authorization==='Bearer alice'?principal:undefined);
  server.listen(0,'127.0.0.1');await once(server,'listening');
  const address=server.address();assert.ok(address&&typeof address==='object');
  const base=`http://127.0.0.1:${address.port}`;
  t.after(async()=>{server.closeAllConnections();if(server.listening)await new Promise<void>(resolve=>server.close(()=>resolve()));await core.close();await rm(dataDir,{recursive:true,force:true});});
  const request=(path:string,method='GET',body?:unknown)=>fetch(base+path,{
    method,headers:{authorization:'Bearer alice','content-type':'application/json'},
    ...(body===undefined?{}:{body:JSON.stringify(body)}),
  });
  return {core,request};
}

type SseEvent={type:string;data:any};
function parseEvents(text:string):SseEvent[] {
  return text.split('\n\n').flatMap(block=>{
    const type=block.match(/^event: (.+)$/m)?.[1];
    const data=block.match(/^data: (.+)$/m)?.[1];
    return type&&data?[{type,data:JSON.parse(data)}]:[];
  });
}
async function readUntil(reader:ReadableStreamDefaultReader<Uint8Array>,predicate:(text:string)=>boolean) {
  const decoder=new TextDecoder();let text='';
  while(!predicate(text)) {
    const next=await reader.read();assert.equal(next.done,false,'SSE ended before the expected event');
    text+=decoder.decode(next.value,{stream:true});
  }
  return text;
}

test('interactive inputs and messages expose fixed-boundary pagination; unsupported modes fail',async t=>{
  const {request}=await host(t,{async *stream(){yield {type:'result',text:'answer',stop:'stop'};}});
  const path='/channels/chat/sessions/123e4567-e89b-42d3-a456-426614174000';
  assert.equal((await request(path,'PUT',{})).status,201);
  let response=await request(`${path}/inputs`,'POST',{branchId:'main',requestId:'q1',content:'first',mode:'steer'});
  assert.equal(response.status,400);
  response=await request(`${path}/inputs`,'POST',{branchId:'main',requestId:'q1',content:'first',mode:'followUp'});
  assert.equal(response.status,202);
  response=await request(`${path}/inputs`,'POST',{branchId:'main',requestId:'q2',content:'second'});
  assert.equal(response.status,202);
  const q2Events=await request(`${path}/inputs/q2/events`);
  const q2Text=await q2Events.text();
  assert.ok(parseEvents(q2Text).some(event=>event.type==='result'&&event.data.input.status==='completed'));

  const inputPage=await(await request(`${path}/inputs?limit=1`)).json() as {items:any[];cursor?:string};
  assert.equal(inputPage.items.length,1);assert.ok(inputPage.cursor);
  const nextInputs=await(await request(`${path}/inputs?limit=1&cursor=${encodeURIComponent(inputPage.cursor!)}`)).json() as {items:any[]};
  assert.equal(nextInputs.items.length,1);assert.notEqual(nextInputs.items[0].requestId,inputPage.items[0].requestId);

  const first=await(await request(`${path}/messages?limit=1`)).json() as {items:any[];untilCommit:number;cursor?:string};
  assert.equal(first.items.length,1);assert.ok(first.cursor);assert.ok(Number.isSafeInteger(first.untilCommit));
  const second=await(await request(`${path}/messages?limit=1&untilCommit=${first.untilCommit}&cursor=${encodeURIComponent(first.cursor!)}`)).json() as {items:any[];untilCommit:number};
  assert.equal(second.untilCommit,first.untilCommit);assert.equal(second.items.length,1);
});

test('turn cancellation is scoped to its target and an old-target retry leaves later work intact',async t=>{
  let calls=0;
  let started!:()=>void;
  const firstStarted=new Promise<void>(resolve=>started=resolve);
  const protocol:ProviderProtocol={async *stream(_request,signal){
    calls++;
    if(calls===1){started();await new Promise<void>((_resolve,reject)=>signal.addEventListener('abort',()=>reject(signal.reason),{once:true}));}
    yield {type:'result',text:'answer '+calls,stop:'stop'};
  }};
  const {request}=await host(t,protocol);
  const path='/channels/chat/sessions/123e4567-e89b-42d3-a456-426614174001';
  await request(path,'PUT',{});
  const first=await(await request(`${path}/inputs`,'POST',{branchId:'main',requestId:'q1',content:'first'})).json() as {turnId:string};
  await firstStarted;
  await request(`${path}/inputs`,'POST',{branchId:'main',requestId:'q2',content:'queued'});
  let response=await request(`${path}/cancellations`,'POST',{branchId:'main',turnId:first.turnId});
  assert.equal(response.status,200);
  assert.equal((await(await request(`${path}/inputs/q1`)).json() as {status:string}).status,'cancelled');
  assert.equal((await(await request(`${path}/inputs/q2`)).json() as {status:string}).status,'discarded');

  await request(`${path}/inputs`,'POST',{branchId:'main',requestId:'q3',content:'later'});
  const laterEvents=await request(`${path}/inputs/q3/events`);
  const laterText=await laterEvents.text();
  assert.ok(parseEvents(laterText).some(event=>event.type==='result'&&event.data.input.status==='completed'));
  const oldRetry=await request(`${path}/cancellations`,'POST',{branchId:'main',turnId:first.turnId});
  assert.equal(oldRetry.status,200);
  assert.equal((await(await request(`${path}/inputs/q3`)).json() as {status:string}).status,'completed');
  assert.equal(calls,2);
});

test('interactive SSE carries structured snapshots and deltas; message reads recheck permission',async t=>{
  let releaseDelta!:()=>void,releaseResult!:()=>void;
  const deltaGate=new Promise<void>(resolve=>releaseDelta=resolve);
  const resultGate=new Promise<void>(resolve=>releaseResult=resolve);
  let readable=true;
  const protocol:ProviderProtocol={async *stream(){await deltaGate;yield {type:'delta',text:'partial answer'};await resultGate;yield {type:'result',text:'final answer',stop:'stop'};}};
  const {request}=await host(t,protocol,()=>readable);
  t.after(()=>{releaseDelta();releaseResult();});
  const path='/channels/chat/sessions/123e4567-e89b-42d3-a456-426614174002';
  await request(path,'PUT',{});await request(`${path}/inputs`,'POST',{branchId:'main',requestId:'q1',content:'question'});
  const response=await request(`${path}/inputs/q1/events`);assert.equal(response.status,200);
  const reader=response.body!.getReader();
  const snapshotText=await readUntil(reader,text=>parseEvents(text).some(event=>event.type==='snapshot'));
  const snapshot=parseEvents(snapshotText).find(event=>event.type==='snapshot')!;
  assert.equal(snapshot.data.type,'snapshot');assert.ok(snapshot.data.input.delivery);assert.ok(Object.hasOwn(snapshot.data,'partial'));
  releaseDelta();
  let deltaText=snapshotText;
  if(!parseEvents(deltaText).some(event=>event.type==='delta'))deltaText+=await readUntil(reader,text=>parseEvents(text).some(event=>event.type==='delta'));
  const delta=parseEvents(deltaText).find(event=>event.type==='delta')!;
  assert.equal(delta.data.type,'delta');assert.equal(delta.data.input.requestId,'q1');assert.equal(delta.data.delta.text,'partial answer');
  readable=false;
  assert.equal((await request(`${path}/messages`)).status,403);
  readable=true;releaseResult();await reader.cancel().catch(()=>{});
});
