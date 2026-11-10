import test from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { randomUUID } from 'node:crypto';
import type { IncomingMessage } from 'node:http';
import { defineLoopChannel, defineTool } from '../src/index.js';
import { createHttpServer } from '../examples/http-server.js';
import type { ProviderProtocol, Principal, ToolConfig } from '../src/index.js';
import { provider, owner, protocol as defaultProtocol, role, setup } from './workflow-fixture.js';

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

function loop(onInitial:()=>void=()=>{},onAdvance:(scheduledAt:number)=>void=()=>{},intervalMs=30*24*60*60*1000) {
  return defineLoopChannel<string,{answer:string},{ready:boolean}>({
    name:'investigation',version:'1',intervalMs,tools:[],
    limits:{timeoutMs:20_000,maxTransitions:4},
    readOutput:text=>({answer:text}),
    execute:{
      configurations:{},
      initial:()=>{onInitial();return {ready:true};},
      progress:checkpoint=>({ready:checkpoint.ready}),
      async advance(_checkpoint,ctx){onAdvance(ctx.scheduledAt);await ctx.finish('loop result');},
    },
  });
}

async function host(t:test.TestContext,channel=loop(()=>{},()=>{})) {
  const {core}=await setup(t,{channels:[channel],protocol:defaultProtocol});
  const authenticate=(request:IncomingMessage):Principal|undefined=>{
    const token=request.headers.authorization;
    if(token==='Bearer alice')return owner;
    if(token==='Bearer bob')return {namespace:'test',id:'bob',scope:'team'};
    return undefined;
  };
  const server=createHttpServer(core,authenticate);
  server.listen(0,'127.0.0.1');
  await once(server,'listening');
  t.after(async()=>{
    server.closeAllConnections();
    if(server.listening)await new Promise<void>(resolve=>server.close(()=>resolve()));
  });
  const address=server.address();
  assert.ok(address&&typeof address!=='string');
  const base=`http://127.0.0.1:${address.port}`;
  const request=(path:string,method='GET',body?:unknown,token='alice')=>fetch(base+path,{
    method,
    headers:{authorization:`Bearer ${token}`,'content-type':'application/json'},
    ...(body===undefined?{}:{body:JSON.stringify(body)}),
  });
  return {core,request};
}

test('loop HTTP accepts one external input and exposes its single-round result',async t=>{
  let initialCalls=0,advanceCalls=0,scheduledAt=0;
  const {request}=await host(t,loop(()=>initialCalls++,at=>{advanceCalls++;scheduledAt=at;}));
  const path=`/channels/investigation/sessions/${randomUUID()}`;
  assert.equal((await request(path,'PUT',{})).status,201);
  assert.equal(initialCalls,0);
  assert.equal(advanceCalls,0);
  const idle=await (await request(path)).json();
  assert.equal(idle.loop.status,'idle');

  const inputs=`${path}/inputs`;
  const started=await request(inputs,'POST',{requestId:'start-1',content:'fixed scope'});
  assert.equal(started.status,202);
  const first=await started.json();
  assert.equal(first.requestId,'start-1');
  assert.equal(first.source,'external');
  assert.ok(Number.isSafeInteger(first.scheduledAt));
  assert.equal(initialCalls,1);

  const repeated=await request(inputs,'POST',{requestId:'start-1',content:'ignored retry body'});
  assert.equal(repeated.status,200);
  const repeatedInput=await repeated.json();
  assert.equal(repeatedInput.requestId,'start-1');
  assert.equal(repeatedInput.scheduledAt,first.scheduledAt);

  const secondId=await request(inputs,'POST',{requestId:'another-start',content:'another scope'});
  assert.equal(secondId.status,409);
  const reserved=await request(inputs,'POST',{requestId:'loop-forged',content:'forged schedule'});
  assert.equal(reserved.status,400);

  const inputResponse=await request(`${inputs}/start-1`);
  assert.equal(inputResponse.status,200);
  const input=await inputResponse.json();
  assert.equal(input.status,'completed');
  assert.equal(input.source,'external');
  assert.equal(input.scheduledAt,first.scheduledAt);
  assert.deepEqual(input.output,{answer:'loop result'});

  const stream=await request(`${inputs}/start-1/events`);
  assert.equal(stream.status,200);
  const received=events(await stream.text());
  assert.ok(received.some(event=>event.type==='snapshot'&&event.data.input.source==='external'));
  const result=received.find(event=>event.type==='result');
  assert.ok(result);
  assert.deepEqual(result.data.input.output,{answer:'loop result'});
  assert.equal(advanceCalls,1);
  assert.equal(scheduledAt,first.scheduledAt);
});

test('empty loop cancellation is durable and remains private to its owner',async t=>{
  const {request}=await host(t);
  const sessionId=randomUUID();
  const path=`/channels/investigation/sessions/${sessionId}`;
  assert.equal((await request(path,'PUT',{})).status,201);
  const cancelled=await request(`${path}/cancellations`,'POST',{});
  assert.equal(cancelled.status,200);
  assert.deepEqual(await cancelled.json(),{sessionId,status:'stopped',cancelRequested:true});

  const stopped=await request(path);
  assert.equal(stopped.status,200);
  const view=await stopped.json();
  assert.equal(view.loop.status,'stopped');
  assert.equal(view.cancelRequested,true);
  assert.equal(Object.hasOwn(view,'output'),false);

  const otherIdentity=await request(path,'GET',undefined,'bob');
  assert.equal(otherIdentity.status,403);
});

test('historical loop SSE rechecks the historical round evidence after a later round',{timeout:5000},async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout']});
  let oldReadable=true;
  let secondRoundStarted!:()=>void,oldResultAuthStarted!:()=>void,releaseOldResultAuth!:()=>void;
  const secondRoundRequest=new Promise<void>(resolve=>secondRoundStarted=resolve);
  const oldResultAuthEntered=new Promise<void>(resolve=>oldResultAuthStarted=resolve);
  const oldResultAuth=new Promise<void>(resolve=>releaseOldResultAuth=resolve);
  let modelRound=0,currentTool='';
  const roundProtocol:ProviderProtocol={async *stream(request){
    if(request.payload.messages.some(message=>message.role==='tool')) {
      yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'end',name:'end',arguments:JSON.stringify({text:`${currentTool} result`})}]};
      return;
    }
    modelRound++;
    currentTool=modelRound===1?'old-query':'new-query';
    if(modelRound===2)secondRoundStarted();
    yield {type:'result',text:'',stop:'tools',toolCalls:[{id:`call-${modelRound}`,name:currentTool,arguments:'{}'}]};
  }};
  const tool=(name:string,source:string):ToolConfig<Record<string,never>,{finding:string}>=>({
    name,description:'Read round evidence.',
    parameters:{type:'object',properties:{},required:[],additionalProperties:false},
    sources:[source],parseArguments:value=>value as Record<string,never>,execute:()=>({data:{finding:source}}),
  });
  const tools=[
    defineTool(tool('old-query','old-round-material')),
    defineTool(tool('new-query','new-round-material')),
  ];
  const toolNames=['old-query','new-query'];
  const channel=defineLoopChannel<string,{answer:string},{ready:boolean}>({
    name:'investigation',version:'1',intervalMs:1_000,tools:toolNames,
    limits:{timeoutMs:60_000,maxTransitions:4},
    readOutput:text=>({answer:text}),
    execute:{
      configurations:{investigator:{...role,tools:toolNames}},
      initial:()=>({ready:true}),
      progress:()=>({ready:true}),
      async advance(_checkpoint,ctx){
        const result=await ctx.investigate('evidence','investigator',ctx.input);
        if(result.status==='completed')await ctx.finish('value' in result.candidate?(result.candidate.value as {text:string}).text:'');
      },
    },
  });
  const {core}=await setup(t,{
    channels:[channel],registeredTools:tools,protocol:roundProtocol,
    authorize:access=>access.action!=='read'||!access.sources.includes('old-round-material')||oldReadable,
  });
  let eventAuthCalls=0;
  const server=createHttpServer(core,request=>{
    if(request.url?.endsWith('/events')&&++eventAuthCalls===3) {
      oldResultAuthStarted();
      return oldResultAuth.then(()=>owner);
    }
    return request.headers.authorization==='Bearer alice'?owner:undefined;
  });
  server.listen(0,'127.0.0.1');
  await once(server,'listening');
  t.after(async()=>{
    releaseOldResultAuth();
    server.closeAllConnections();
    if(server.listening)await new Promise<void>(resolve=>server.close(()=>resolve()));
  });
  const address=server.address();
  assert.ok(address&&typeof address!=='string');
  const base=`http://127.0.0.1:${address.port}`;
  const request=(path:string,method='GET',body?:unknown)=>fetch(base+path,{
    method,headers:{authorization:'Bearer alice','content-type':'application/json'},
    ...(body===undefined?{}:{body:JSON.stringify(body)}),
  });

  const path=`/channels/investigation/sessions/${randomUUID()}`;
  assert.equal((await request(path,'PUT',{})).status,201);
  assert.equal((await request(`${path}/inputs`,'POST',{requestId:'first',content:'same fixed scope'})).status,202);
  const firstSession=await core.openSession({channel:'investigation',sessionId:path.split('/').at(-1)!,principal:owner});
  assert.equal((await firstSession.submission('first').wait()).status,'completed');

  const stored=(await core.sessions.get(`investigation/${firstSession.sessionId}`))!;
  while(stored.job)await new Promise<void>(resolve=>setImmediate(resolve));
  t.mock.timers.tick(1_000);
  await secondRoundRequest;
  const inputList=await(await request(`${path}/inputs`)).json() as {items:Array<{requestId:string;source?:string}>};
  const later=inputList.items.find(input=>input.source==='schedule');
  assert.ok(later);
  assert.equal((await firstSession.submission(later.requestId).wait()).status,'completed');
  assert.equal((await request(`${path}/inputs/${encodeURIComponent(later.requestId)}`)).status,200);

  const oldEvents=await request(`${path}/inputs/first/events`);
  assert.equal(oldEvents.status,200);
  const reader=oldEvents.body!.getReader();
  const snapshot=await readUntil(reader,text=>events(text).some(event=>event.type==='snapshot'));
  assert.ok(events(snapshot).some(event=>event.type==='snapshot'&&event.data.input.requestId==='first'));
  await oldResultAuthEntered;

  oldReadable=false;
  assert.equal((await request(`${path}/inputs/${encodeURIComponent(later.requestId)}`)).status,200);
  releaseOldResultAuth();
  let remainder='';
  try {
    while(true) {
      const next=await reader.read();
      if(next.done)break;
      remainder+=new TextDecoder().decode(next.value);
    }
  } catch {}
  assert.equal(events(remainder).some(event=>event.type==='result'),false);
});
