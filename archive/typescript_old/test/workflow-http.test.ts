import test from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createHttpServer } from '../examples/http-server.js';
import { deferred, owner, protocol, setup, workflow } from './workflow-fixture.js';

type SseEvent={type:string;data:any};

function events(text:string):SseEvent[] {
  return text.split('\n\n').flatMap(block=>{
    const type=block.match(/^event: (.+)$/m)?.[1];
    const data=block.match(/^data: (.+)$/m)?.[1];
    return type&&data?[{type,data:JSON.parse(data)}]:[];
  });
}

async function readUntil(reader:ReadableStreamDefaultReader<Uint8Array>,predicate:(text:string)=>boolean) {
  const decoder=new TextDecoder();let text='';
  while(!predicate(text)) {
    const next=await reader.read();
    assert.equal(next.done,false,'SSE stream ended before the expected event');
    text+=decoder.decode(next.value,{stream:true});
  }
  return text;
}

test('workflow HTTP SSE reconnect preserves adopted progress until final result',async t=>{
  const reportStarted=deferred(),reportGate=deferred();
  const pausedWorkflow=workflow({report:async()=>{reportStarted.resolve();await reportGate.promise;}});
  const {core,create}=await setup(t,{channels:[pausedWorkflow],protocol});
  const server=createHttpServer(core,()=>owner);
  server.listen(0,'127.0.0.1');
  await once(server,'listening');
  t.after(async()=>{
    reportGate.resolve();
    server.closeAllConnections();
    if(server.listening)await new Promise<void>(resolve=>server.close(()=>resolve()));
  });

  const address=server.address();
  assert.ok(address&&typeof address!=='string');
  const base=`http://127.0.0.1:${address.port}`;
  const request=(path:string,method='GET',body?:unknown)=>fetch(base+path,{
    method,
    headers:{authorization:'Bearer local-test','content-type':'application/json'},
    ...(body===undefined?{}:{body:JSON.stringify(body)}),
  });

  const session=await create();
  const path=`/channels/investigation/sessions/${session.sessionId}`;
  assert.equal((await request(path,'PUT',{})).status,200);
  const inputs=`${path}/inputs`;
  assert.equal((await request(inputs,'POST',{branchId:'main',requestId:'case-1',content:'private case details'})).status,202);
  await reportStarted.promise;

  const conflicting=await request(inputs,'POST',{branchId:'main',requestId:'different-case',content:'another case'});
  assert.equal(conflicting.status,409);

  const eventsPath=`${inputs}/case-1/events`;
  const firstController=new AbortController();
  const first=await fetch(base+eventsPath,{headers:{authorization:'Bearer local-test'},signal:firstController.signal});
  assert.equal(first.status,200);
  const firstReader=first.body!.getReader();
  const firstText=await readUntil(firstReader,text=>events(text).some(event=>event.type==='snapshot'));
  const firstSnapshot=events(firstText).find(event=>event.type==='snapshot')!.data.input;
  assert.deepEqual(firstSnapshot.progress.details,{total:2,completed:1,conclusion:'evidence-based conclusion'});
  assert.equal(firstText.includes('"finding"'),false);
  assert.equal(firstText.includes('"observed"'),false);

  await firstReader.cancel().catch(()=>{});
  firstController.abort();

  const secondController=new AbortController();
  const second=await fetch(base+eventsPath,{headers:{authorization:'Bearer local-test'},signal:secondController.signal});
  assert.equal(second.status,200);
  const secondReader=second.body!.getReader();
  const secondText=await readUntil(secondReader,text=>events(text).some(event=>event.type==='snapshot'));
  const secondSnapshot=events(secondText).find(event=>event.type==='snapshot')!.data.input;
  assert.deepEqual(secondSnapshot.progress.details,firstSnapshot.progress.details);
  assert.equal(secondText.includes('"finding"'),false);
  assert.equal(secondText.includes('"observed"'),false);

  reportGate.resolve();
  const finalText=await readUntil(secondReader,text=>events(text).some(event=>event.type==='result'));
  const result=events(finalText).find(event=>event.type==='result')!.data.input;
  assert.equal(result.status,'completed');
  assert.deepEqual(result.output,{report:'validated report'});
  assert.equal(finalText.includes('"finding"'),false);
});
