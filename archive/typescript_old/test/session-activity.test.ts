import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { setImmediate } from 'node:timers/promises';
import { defineGenerationChannel, defineInteractiveChannel, defineLoopChannel, defineTool } from '../src/index.js';
import type { InteractiveConfig, ModelPayload, ModelRequest, SessionActivityEvent } from '../src/index.js';
import { validateSessionRecordsFull } from '../src/core/records/validation.js';
import { setup, owner, role, query, deferred, until } from './workflow-fixture.js';

const chat=(options:Partial<InteractiveConfig>={})=>defineInteractiveChannel({name:'investigation',version:'1',conversation:role,limits:{timeoutMs:10_000},...options});
async function spinUntil(check:()=>boolean|Promise<boolean>){for(let i=0;i<2000;i++){if(await check())return;await setImmediate();}throw new Error('Condition timed out');}

test('session activity is a read-only projection and watch emits snapshots and committed changes',async t=>{
  const start=deferred(),release=deferred();
  const f=await setup(t,{channels:[chat()],protocol:{async *stream(){start.resolve();await release.promise;yield {type:'result',text:'answer',stop:'stop'};}}});
  const s=await f.create();
  const initial=await s.activity();
  assert.deepEqual(Object.keys(initial).sort(),['commitSeq','conversations','requests','sessionId']);
  assert.equal(initial.conversations.length,1);assert.equal(initial.conversations[0].status,'idle');
  assert.equal('role' in initial.conversations[0],false);
  await assert.rejects(s.activity({conversationId:'missing'}),/conversation-not-found/);
  const controller=new AbortController(),events:SessionActivityEvent[]=[];
  const observation=(async()=>{for await(const event of s.watch({signal:controller.signal}))events.push(event);})();
  await until(()=>events.some(event=>event.type==='snapshot'));
  assert.equal(events[0].type,'snapshot');
  const receipt=await s.submit({branchId:'main',requestId:'held',content:'question'});await start.promise;
  await until(()=>events.some(event=>event.type==='activity'&&event.requests.some(request=>request.status==='running')));
  const working=await s.activity();
  assert.equal(working.conversations[0].status,'working');assert.equal(working.conversations[0].modelCalls,1);
  assert.equal(working.requests.find(request=>request.status==='running')?.conversationId,initial.conversations[0].conversationId);
  assert.ok(working.conversations[0].lastEventAt!>=(await f.records(s.sessionId)).get('input:held').acceptedAt);
  const scoped=await s.activity({conversationId:initial.conversations[0].conversationId});
  assert.equal(scoped.conversations.length,1);assert.ok(scoped.requests.every(request=>request.conversationId===initial.conversations[0].conversationId));
  release.resolve();assert.equal((await receipt.wait()).status,'completed');
  await until(()=>events.some(event=>event.type==='activity'&&event.conversations[0]?.status==='completed'));
  controller.abort();await observation.catch(error=>assert.equal(error.name,'AbortError'));
  assert.equal((await s.findInput('held'))?.status,'completed');
});

test('direct generation request reports running only while its own request is sampled',async t=>{
  const started=deferred(),release=deferred();
  const channel=defineGenerationChannel<string,string>({name:'text',version:'1',generate:{model:role.model,instructions:'Generate.',sampling:role.sampling},readOutput:text=>text});
  const f=await setup(t,{channels:[channel],protocol:{async *stream(){started.resolve();await release.promise;yield {type:'result',text:'answer',stop:'stop'};}}});
  const session=await f.core.createSession({channel:'text',sessionId:randomUUID(),principal:owner});
  const receipt=await session.submit({requestId:'direct',content:'generate'});await started.promise;
  const active=await session.activity();assert.equal(active.conversations.length,0);assert.equal(active.requests.length,1);
  assert.equal(active.requests[0].conversationId,null);assert.equal(active.requests[0].status,'running');
  release.resolve();assert.equal((await receipt.wait()).status,'completed');
  assert.equal((await session.activity()).requests[0].status,'completed');
});

test('loop activity follows the active or latest completed input instead of accumulating prior rounds',async t=>{
  const anchor=1_800_000_000_000,interval=1000;t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});
  const entered=deferred(),release=deferred();let calls=0;
  const channel=defineLoopChannel<string,string,null>({name:'investigation',version:'1',intervalMs:interval,limits:{timeoutMs:20_000},readOutput:text=>text,
    execute:{configurations:{analyst:role},initial:()=>null,async advance(_,ctx){const answer=await ctx.request('report','analyst',ctx.input);if(answer.status==='completed')await ctx.finish(answer.text);}}});
  const f=await setup(t,{channels:[channel],protocol:{async *stream(){if(++calls===2){entered.resolve();await release.promise;}yield {type:'result',text:`answer-${calls}`,stop:'stop'};}}});
  const session=await f.create();assert.equal((await(await session.submit({requestId:'start',content:'first'})).wait()).status,'completed');
  await setImmediate();const first=await session.activity();assert.equal(first.requests.length,1);assert.equal(first.requests[0].status,'completed');
  t.mock.timers.tick(interval);await spinUntil(()=>calls===2);await entered.promise;
  const running=await session.activity();assert.equal(running.requests.length,1);assert.notEqual(running.requests[0].requestRef,first.requests[0].requestRef);assert.equal(running.requests[0].status,'running');
  release.resolve();await spinUntil(async()=>(await session.view()).latestInput?.status==='completed');
  const latest=await session.activity();assert.equal(latest.requests.length,1);assert.equal(latest.requests[0].status,'completed');
  assert.equal(latest.requests.some(request=>request.requestRef===first.requests[0].requestRef),false);await session.cancel();
});

test('tool activity exposes stable identity and a digest, while interactive facts use conversation scope',async t=>{
  const toolsStart=deferred(),release=deferred();let calls=0;const payloads:ModelPayload[]=[];let readable=true;
  const raw=' { "caseId" : "42" } ';
  const tool=defineTool({...query(),execute:async()=>{toolsStart.resolve();await release.promise;return {data:{private:'result'}};}});
  const f=await setup(t,{channels:[chat({tools:['query'],conversation:{...role,tools:['query']}})],registeredTools:[tool],authorize:access=>access.action!=='read'||!access.tool||readable,protocol:{async *stream(request:ModelRequest){payloads.push(request.payload);if(++calls===1)yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'call-1',name:'query',arguments:raw}]};else yield {type:'result',text:'done',stop:'stop'};}}});
  const s=await f.create(),controller=new AbortController(),events:SessionActivityEvent[]=[];
  const observation=(async()=>{for await(const event of s.watch({signal:controller.signal}))events.push(event);})();
  const receipt=await s.submit({branchId:'main',requestId:'question',content:'look it up'});await toolsStart.promise;
  await until(()=>events.some(event=>event.type==='tool'&&event.status==='running'));
  release.resolve();assert.equal((await receipt.wait()).status,'completed');
  await until(()=>events.some(event=>event.type==='tool'&&event.status==='completed'));
  const toolEvents=events.filter((event):event is Extract<SessionActivityEvent,{type:'tool'}>=>event.type==='tool');
  const completed=toolEvents.at(-1)!;
  assert.equal(completed.argsDigest,createHash('sha256').update(raw,'utf8').digest('hex'));
  assert.equal(completed.conversationId,(await s.view()).conversationId);
  assert.ok(completed.turnId);assert.ok(completed.sessionId);assert.ok(Number.isSafeInteger(completed.commitSeq));assert.ok(Number.isSafeInteger(completed.startedAt));
  for(const key of ['arguments','evidence','result','rawArguments'])assert.equal(key in completed,false);
  const records=await f.records(s.sessionId),callKey=[...records.keys()].find(key=>key.startsWith('call:'))!,call=records.get(callKey) as any;
  assert.throws(()=>validateSessionRecordsFull(new Map([...records,[callKey,{...call,startedAt:call.startedAt+1}]]),records),/corrupt-session/);
  assert.throws(()=>validateSessionRecordsFull(new Map([...records,[callKey,{...call,startedAt:'unknown'}]]),records),/corrupt-session/);
  const page=await s.toolFacts({requestId:'question',conversationId:completed.conversationId});
  assert.equal(page.items[0].conversationId,completed.conversationId);assert.equal('investigationRef' in page.items[0],false);
  assert.equal((await s.readToolValue({requestId:'question',conversationId:completed.conversationId,callRef:page.items[0].callRef,field:'arguments',offset:0,maxBytes:128})).text,'{"caseId":"42"}');
  readable=false;await assert.rejects(s.readToolValue({requestId:'question',conversationId:completed.conversationId,callRef:page.items[0].callRef,field:'evidence',offset:0,maxBytes:128}),/forbidden/);
  assert.equal(payloads.length,2);
  controller.abort();await observation.catch(error=>assert.equal(error.name,'AbortError'));
});

test('tool error facts never appear as successful activity completions',async t=>{
  let calls=0;const tool=defineTool({...query(),execute:()=>({isError:true,data:{reason:'denied'}})});
  const f=await setup(t,{channels:[chat({tools:['query'],conversation:{...role,tools:['query']}})],registeredTools:[tool],protocol:{async *stream(){
    if(++calls===1)yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'query',name:'query',arguments:'{"caseId":"42"}'}]};
    else yield {type:'result',text:'handled',stop:'stop'};
  }}});
  const session=await f.create(),events:SessionActivityEvent[]=[],controller=new AbortController();
  const observation=(async()=>{for await(const event of session.watch({signal:controller.signal}))events.push(event);})();
  await(await session.submit({branchId:'main',requestId:'error-tool',content:'query'})).wait();
  await until(()=>events.some(event=>event.type==='tool'&&event.status==='failed'));
  assert.equal(events.some(event=>event.type==='tool'&&event.status==='completed'),false);
  controller.abort();await observation.catch(error=>assert.equal(error.name,'AbortError'));
});

test('cold activity reports a SIGKILLed tool invocation as unknown, not running',async t=>{
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-activity-crash-')),sessionId=randomUUID();
  const child=spawn(process.execPath,[fileURLToPath(new URL('./fixtures/activity-tool-crash-child.js',import.meta.url)),dataDir,sessionId],{stdio:['ignore','pipe','pipe']});
  let stderr='';child.stderr.on('data',chunk=>{stderr+=String(chunk);});
  t.after(async()=>{if(child.exitCode===null&&child.signalCode===null)child.kill('SIGKILL');await rm(dataDir,{recursive:true,force:true});});
  const ready=new Promise<void>((resolve,reject)=>{child.stdout.on('data',chunk=>{if(String(chunk).includes('ready'))resolve();});child.once('exit',code=>reject(new Error(`Tool fixture exited ${code}: ${stderr}`)));});
  await Promise.race([ready,new Promise<never>((_,reject)=>{const timer=setTimeout(()=>reject(new Error('Tool fixture did not reach its execution checkpoint')),5000);timer.unref();})]);
  const exited=once(child,'exit');child.kill('SIGKILL');await exited;
  const f=await setup(t,{dataDir,channels:[chat({tools:['query'],conversation:{...role,tools:['query']}})],registeredTools:[defineTool(query())]});
  const session=await f.core.openSession({channel:'investigation',sessionId,principal:owner});
  const events:SessionActivityEvent[]=[],controller=new AbortController();
  const observation=(async()=>{for await(const event of session.watch({signal:controller.signal}))events.push(event);})();
  await until(()=>events.some(event=>event.type==='tool'));
  const tool=events.find((event):event is Extract<SessionActivityEvent,{type:'tool'}>=>event.type==='tool')!;
  assert.equal(tool.status,'unknown');assert.ok(Number.isSafeInteger(tool.startedAt));assert.equal(tool.endedAt,null);
  controller.abort();await observation.catch(error=>assert.equal(error.name,'AbortError'));
});

test('workflow activity preserves real parent-child conversation identity',async t=>{
  const worker={...role,instructions:'WORKER'};
  const channel=chat({conversation:{...role,instructions:'PARENT'},delegation:{targets:{worker},maxGeneration:1,maxChildren:2}} as Partial<InteractiveConfig>);
  const f=await setup(t,{channels:[channel],protocol:{async *stream(request:ModelRequest){const payload=request.payload;
    if(payload.messages[0]?.content.includes('WORKER')){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'end-child',name:'end',arguments:JSON.stringify({text:'child answer'})}]};return;}
    if(!payload.messages.some(message=>message.role==='tool')){yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'create-child',name:'conversation_create',arguments:JSON.stringify({key:'worker-1',target:'worker',material:'child task'})}]};return;}
    yield {type:'result',text:'parent answer',stop:'stop'};
  }}});
  const session=await f.create();
  assert.equal((await session.submit({branchId:'main',requestId:'workflow',content:'inspect'})).created,true);
  assert.equal((await session.submission('workflow').wait()).status,'completed');
  const activity=await session.activity(),child=activity.conversations.find(conversation=>conversation.parentConversationId!==null);
  assert.ok(child);assert.ok(activity.conversations.some(conversation=>conversation.conversationId===child.parentConversationId));
  assert.equal(child.status,'completed');
});

test('session watch keeps interleaved child text and reasoning deltas under each request identity',async t=>{
  const aStarted=deferred(),bStarted=deferred();
  const channel=chat({conversation:{...role,instructions:'PARENT'},delegation:{targets:{alpha:{...role,instructions:'WORKER ALPHA'},beta:{...role,instructions:'WORKER BETA'}},maxGeneration:1,maxChildren:2}} as Partial<InteractiveConfig>);
  const f=await setup(t,{channels:[channel],protocol:{async *stream(request:ModelRequest){const payload=request.payload;
    if(payload.messages[0]?.content.includes('WORKER ALPHA')){yield {type:'delta',kind:'reasoning',text:'alpha reasoning'};aStarted.resolve();await bStarted.promise;yield {type:'delta',kind:'text',text:'alpha body'};yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'alpha-end',name:'end',arguments:'{"text":"alpha"}'}]};return;}
    if(payload.messages[0]?.content.includes('WORKER BETA')){await aStarted.promise;yield {type:'delta',kind:'reasoning',text:'beta reasoning'};bStarted.resolve();yield {type:'delta',kind:'text',text:'beta body'};yield {type:'result',text:'',stop:'tools',toolCalls:[{id:'beta-end',name:'end',arguments:'{"text":"beta"}'}]};return;}
    if(!payload.messages.some(message=>message.role==='tool')){yield {type:'result',text:'',stop:'tools',toolCalls:['alpha','beta'].map(target=>({id:`create-${target}`,name:'conversation_create',arguments:JSON.stringify({key:target,target,material:target})}))};return;}
    yield {type:'result',text:'parent answer',stop:'stop'};
  }}});
  const session=await f.create(),controller=new AbortController(),events:SessionActivityEvent[]=[];
  const watching=(async()=>{for await(const event of session.watch({signal:controller.signal}))events.push(event);})();
  await until(()=>events.some(event=>event.type==='snapshot'));
  assert.equal((await session.submit({branchId:'main',requestId:'parallel-reason',content:'inspect'})).created,true);
  assert.equal((await session.submission('parallel-reason').wait()).status,'completed');
  const deltas=events.filter((event):event is Extract<SessionActivityEvent,{type:'delta'}>=>event.type==='delta');
  assert.deepEqual(deltas.filter(item=>item.delta.kind==='reasoning').map(item=>item.delta.text),['alpha reasoning','beta reasoning']);
  assert.deepEqual(deltas.filter(item=>item.delta.kind==='text').map(item=>item.delta.text),['beta body','alpha body']);
  assert.equal(new Set(deltas.map(item=>item.delta.requestRef)).size,2);
  assert.equal(new Set(deltas.map(item=>item.conversationId)).size,2);
  assert.ok(deltas.every(item=>item.turnId&&item.delta.attempt===1));
  controller.abort();await watching.catch(()=>{});
});

test('session watch delivers model deltas without a full activity projection per token',async t=>{
  const f=await setup(t,{channels:[chat()],protocol:{async *stream(){
    yield {type:'delta',kind:'reasoning',text:'plan'};yield {type:'delta',kind:'text',text:'answer '};yield {type:'delta',kind:'text',text:'continued'};
    yield {type:'result',text:'answer continued',stop:'stop'};
  }}});
  const session=await f.create(),controller=new AbortController(),events:SessionActivityEvent[]=[];
  const watching=(async()=>{for await(const event of session.watch({signal:controller.signal}))events.push(event);})();
  await until(()=>events.some(event=>event.type==='snapshot'));
  await(await session.submit({branchId:'main',requestId:'delta-only',content:'question'})).wait();
  const deltas=events.map((event,index)=>({event,index})).filter((item):item is {event:Extract<SessionActivityEvent,{type:'delta'}>;index:number}=>item.event.type==='delta');
  assert.equal(deltas.length,3);assert.deepEqual(deltas.map(item=>item.event.delta.kind),['reasoning','text','text']);
  const between=events.slice(deltas[0].index+1,deltas.at(-1)!.index);
  assert.equal(between.some(event=>event.type==='activity'||event.type==='snapshot'),false);
  assert.deepEqual(deltas.map(item=>item.event.delta.blockIndex),[0,1,1]);
  controller.abort();await watching.catch(()=>{});
});

test('activity snapshot partials carry the original conversation and turn identity',async t=>{
  const started=deferred(),release=deferred();
  const f=await setup(t,{channels:[chat()],protocol:{async *stream(){yield {type:'delta',kind:'reasoning',text:'preview'};started.resolve();await release.promise;yield {type:'result',text:'answer',stop:'stop'};}}});
  const session=await f.create();const submission=await session.submit({branchId:'main',requestId:'partial-snapshot',content:'question'});await started.promise;
  const activity=await session.activity();assert.equal(activity.partials?.length,1);
  const partial=activity.partials![0];assert.deepEqual(Object.keys(partial).sort(),['attempt','blocks','conversationId','requestRef','turnId']);
  assert.equal(partial.requestRef,activity.requests[0].requestRef);assert.equal(partial.attempt,1);assert.equal(partial.conversationId,activity.conversations[0].conversationId);assert.equal(partial.turnId,activity.conversations[0].turnId);
  assert.deepEqual(partial.blocks,[{type:'reasoning',text:'preview'}]);release.resolve();await submission.wait();
});

test('activity reconnect streams more than 64 saved tools and later commits do not replay unchanged calls',async t=>{
  const count=70,batchSize=40;let samples=0;
  const f=await setup(t,{channels:[chat({tools:['query'],conversation:{...role,tools:['query']},limits:{timeoutMs:10_000,maxModelCalls:8,maxToolCalls:100}})],registeredTools:[defineTool(query())],protocol:{async *stream(){
    samples++;
    if(samples===1||samples===3){const offset=samples===1?0:batchSize,size=samples===1?batchSize:count-batchSize;yield {type:'result',text:'',stop:'tools',toolCalls:Array.from({length:size},(_,index)=>({id:`query-${offset+index}`,name:'query',arguments:JSON.stringify({caseId:String(offset+index)})}))};return;}
    yield {type:'result',text:'done',stop:'stop'};
  }}});
  const session=await f.create();await(await session.submit({branchId:'main',requestId:'bulk-1',content:'run tools'})).wait();await(await session.submit({branchId:'main',requestId:'bulk-2',content:'run tools'})).wait();
  const controller=new AbortController(),watch=session.watch({signal:controller.signal});
  const first=await watch.next();assert.equal(first.done,false);assert.equal(first.value.type,'snapshot');
  const saved:Extract<SessionActivityEvent,{type:'tool'}>[]=[];
  while(saved.length<count){const next=await watch.next();assert.equal(next.done,false);if(next.value.type==='tool')saved.push(next.value);}
  assert.equal(saved.length,count);assert.ok(saved.every(event=>event.status==='completed'));
  await(await session.submit({branchId:'main',requestId:'next',content:'no tools'})).wait();
  const turnId=(await session.findInput('next'))?.turnId;assert.ok(turnId);
  const changed:SessionActivityEvent[]=[];
  for(let index=0;index<64&&!changed.some(event=>event.type==='activity'&&event.conversations[0]?.turnId===turnId&&event.conversations[0]?.status==='completed');index++){
    const next=await watch.next();assert.equal(next.done,false);changed.push(next.value);
  }
  assert.ok(changed.some(event=>event.type==='activity'&&event.conversations[0]?.turnId===turnId&&event.conversations[0]?.status==='completed'));
  assert.equal(changed.some(event=>event.type==='tool'),false);
  await watch.return(undefined);
});
