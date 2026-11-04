import test from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {join} from 'node:path';
import {setImmediate} from 'node:timers/promises';
import {defineLoopChannel, defineTool, ModelError} from '../src/index.js';
import type {LoopConfig, Json} from '../src/index.js';
import {loopTime} from '../src/core/execution/loop.js';
import {setup, owner, role, deferred, query} from './workflow-fixture.js';

const anchor=1_800_000_000_000,interval=1_000;
function loop(extra:Partial<LoopConfig<string,string,null>>={}) {
  return defineLoopChannel<string,string,null>({name:'investigation',version:'1',intervalMs:interval,limits:{timeoutMs:100_000},readOutput:t=>t,
    execute:{initial:()=>null,async advance(_,ctx){await ctx.finish(String(ctx.scheduledAt));}},...extra});
}
async function until(check:()=>boolean|Promise<boolean>) {
  const end=performance.now()+3000;
  while(!await check()){if(performance.now()>end)throw new Error('Condition timed out');await setImmediate();}
}
const inputs=(records:Map<string,any>)=>[...records].filter(([k])=>/^l:[^:]+:input$/.test(k)).map(([,v])=>v);

test('fixed cadence isolates inputs, keys, model contexts and usage; repeated resume does not skip a tick',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});
  const contexts:Json[]=[];
  const f=await setup(t,{channels:[loop({execute:{configurations:{analyst:role},initial:()=>null,async advance(_,ctx){
    const answer=await ctx.request('report','analyst',`${ctx.input} at ${ctx.scheduledAt}`);
    if(answer.status==='completed')await ctx.finish(answer.text);
  }}})],protocol:{async *stream(r){contexts.push(r.payload as unknown as Json);yield {type:'result',stop:'stop',text:'answer',usage:{input:5,output:2}};}}});
  const session=await f.create();assert.equal((await session.view()).loop?.status,'idle');
  const first=await session.submit({requestId:'start',content:'fixed'});assert.equal((await first.wait()).status,'completed');
  await until(async()=> !(await f.core.sessions.get(`investigation/${session.sessionId}`))!.job);
  await session.resume();await session.resume();assert.equal((await session.view()).loop?.nextAt,anchor+interval);
  t.mock.timers.tick(interval);
  await until(async()=> (await session.listInputs()).items.length===2&&(await session.view()).latestInput?.status==='completed');
  const list=(await session.listInputs()).items;
  assert.equal(list[1].scheduledAt,anchor+interval);assert.equal(list[1].source,'schedule');assert.equal(list[0].source,'external');
  assert.notEqual(list[0].requestId,list[1].requestId);assert.ok(list[1].commitSeq>first.input!.commitSeq);
  for(const c of contexts as any[]){assert.equal(c.messages.length,2);assert.ok(!c.messages.some((m:any)=>m.role==='assistant'));}
  const records=await f.records(session.sessionId),saved=inputs(records);
  assert.equal(saved.length,2);assert.notEqual(saved[0].submissionId,saved[1].submissionId);
  assert.equal([...records.keys()].filter(k=>k.endsWith('request:w:report')).length,2);
  assert.equal([...records.keys()].filter(k=>k.includes(':attempt:')).length,2);
  assert.equal((await session.submit({requestId:list[1].requestId,content:'ignored'})).created,false);
  await session.cancel();
});

test('loop-prefixed large model response survives cold replay without exceeding a journal row',async t=>{
  const text='\\\n汉'.repeat(120_000);
  const configured=loop({intervalMs:100_000,execute:{configurations:{analyst:role},initial:()=>null,async advance(_,ctx){const result=await ctx.request('large','analyst','large response');if(result.status==='completed')await ctx.finish('saved');}}});
  const f=await setup(t,{channels:[configured],protocol:{async *stream(){yield {type:'result',text:'visible',blocks:[{type:'reasoning',text},{type:'text',text:'visible'}],stop:'stop'};}}});
  const s=await f.create(),accepted=await s.submit({requestId:'large',content:'task'});
  assert.equal((await accepted.wait()).status,'completed');
  const ref=(await s.activity()).requests[0].requestRef;
  assert.equal((await s.response(ref)).text,'visible');
  const rows=(await readFile(join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl'),'utf8')).trim().split('\n');
  assert.ok(rows.every(line=>Buffer.byteLength(line+'\n')<=1024*1024));
  await f.core.close();const core=await f.open({channels:[configured]});await core.recover();
  const reopened=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.equal((await reopened.response(ref)).text,'visible');
  await core.close();
});

test('long work never overlaps, skips busy ticks and continues on the original grid',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});
  const gate=deferred();let calls=0;
  const f=await setup(t,{channels:[loop({execute:{initial:()=>null,async advance(_,ctx){calls++;if(calls===1)await gate.promise;await ctx.finish('done');}}})]});
  const s=await f.create();const first=await s.submit({requestId:'start',content:'fixed'});await until(()=>calls===1);
  t.mock.timers.tick(2_500);await setImmediate();assert.equal(calls,1);assert.equal((await s.listInputs()).items.length,1);
  gate.resolve();await first.wait();assert.equal((await s.view()).loop?.nextAt,anchor+3_000);
  await until(async()=> (await f.core.sessions.get(`investigation/${s.sessionId}`))!.job===undefined);
  t.mock.timers.tick(499);await setImmediate();assert.equal(calls,1);
  t.mock.timers.tick(1);await until(()=>calls===2);await s.cancel();assert.equal((await s.listInputs()).items.length,2);
});

test('authorization waiting recomputes the due slot; backward time does not start early',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});
  let gated=false,entered=false;const gate=deferred();
  const f=await setup(t,{channels:[loop()],authorize:async a=>{if(gated&&a.action==='execute'){entered=true;await gate.promise;}return true;}});
  const s=await f.create();await (await s.submit({requestId:'start',content:'fixed'})).wait();
  await until(async()=>!(await f.core.sessions.get(`investigation/${s.sessionId}`))!.job);
  gated=true;t.mock.timers.tick(1_000);await until(()=>entered);t.mock.timers.tick(2_500);gated=false;gate.resolve();
  await until(async()=> (await s.listInputs()).items.length===2&&(await s.view()).latestInput?.status==='completed');
  assert.equal((await s.view()).latestInput?.scheduledAt,anchor+3_000);assert.equal((await s.view()).loop?.nextAt,anchor+4_000);
  assert.equal(loopTime(anchor,interval,anchor-1_000,anchor+4_000,false),anchor+4_000);
  await s.cancel();
});

test('cancel wins against a trigger waiting for authorization and cannot be undone by resume',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});
  const gate=deferred();let gated=false,entered=false;
  const f=await setup(t,{channels:[loop()],authorize:async a=>{if(gated&&a.action==='execute'){entered=true;await gate.promise;}return true;}});
  const s=await f.create();await (await s.submit({requestId:'start',content:'fixed'})).wait();
  await until(async()=>!(await f.core.sessions.get(`investigation/${s.sessionId}`))!.job);
  gated=true;t.mock.timers.tick(interval);await until(()=>entered);
  assert.equal((await s.cancel()).status,'stopped');gate.resolve();gated=false;
  await s.resume();t.mock.timers.tick(10_000);await setImmediate();
  assert.equal((await s.view()).loop?.status,'stopped');assert.equal((await s.listInputs()).items.length,1);
});

test('cancel after admission stops the active child and rejects late completion',async t=>{
  let entered=false;const gate=deferred();
  const f=await setup(t,{channels:[loop({intervalMs:100_000,execute:{configurations:{analyst:role},initial:()=>null,async advance(_,ctx){
    const result=await ctx.investigate('child','analyst','fixed');if(result.status==='completed')await ctx.finish('value' in result.candidate?(result.candidate.value as {text:string}).text:'');
  }}})],protocol:{async *stream(){entered=true;await gate.promise;yield {type:'result',stop:'stop',text:'late'};}}});
  const s=await f.create();const receipt=await s.submit({requestId:'start',content:'fixed'});await until(()=>entered);
  assert.equal((await s.cancel()).status,'stopped');gate.resolve();await setImmediate();
  assert.equal((await receipt.wait()).status,'cancelled');
  const records=await f.records(s.sessionId),child=[...records].find(([k])=>k.endsWith(':conversation:child'))![1];
  assert.equal(child.turn.terminal.status,'cancelled');assert.equal(records.get('loop').active,undefined);
  await s.resume();assert.equal((await s.view()).loop?.status,'stopped');
});

test('ordinary failed rounds continue but authorization blocks future dispatch until explicit resume',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});
  let allowed:boolean|'unknown'=true,requests=0;
  const f=await setup(t,{channels:[loop({execute:{configurations:{analyst:role},initial:()=>null,async advance(_,ctx){const r=await ctx.request('r','analyst','fixed');if(r.status==='completed')await ctx.finish(r.text);}}})],
    authorize:a=>a.action==='execute'?allowed:true,protocol:{async *stream(){requests++;if(requests===1)throw new ModelError('bad-model');yield {type:'result',stop:'stop',text:'ok'};}}});
  const s=await f.create();assert.equal((await (await s.submit({requestId:'start',content:'fixed'})).wait()).status,'failed');
  await until(async()=>!(await f.core.sessions.get(`investigation/${s.sessionId}`))!.job);
  t.mock.timers.tick(interval);await until(async()=> (await s.view()).latestInput?.source==='schedule'&&(await s.view()).latestInput?.status==='completed');
  await until(async()=>!(await f.core.sessions.get(`investigation/${s.sessionId}`))!.job);
  allowed='unknown';t.mock.timers.tick(interval);await until(async()=> (await s.view()).loop?.status==='blocked');
  allowed=true;t.mock.timers.tick(2_000);await s.view();assert.equal(requests,2);
  await s.resume();assert.equal((await s.view()).loop?.nextAt,anchor+5_000);
  t.mock.timers.tick(interval);await until(()=>requests===3);await s.cancel();
});

test('revocation and an active deadline preserve the schedule block; ended inputs never revive',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});
  let allow:boolean|'unknown'=true,started=false;
  const gate=deferred();
  const f=await setup(t,{channels:[loop({limits:{timeoutMs:500,requestTimeoutMs:400},execute:{configurations:{analyst:role},initial:()=>null,async advance(_,ctx){const r=await ctx.request('r','analyst','fixed');if(r.status==='completed')await ctx.finish(r.text);}}})],
    authorize:a=>a.action==='execute'?allow:true,protocol:{async *stream(){started=true;await gate.promise;yield {type:'result',stop:'stop',text:'ok'};}}});
  const s=await f.create();const first=await s.submit({requestId:'start',content:'fixed'});await until(()=>started);
  allow='unknown';gate.resolve();await until(async()=> (await s.view()).loop?.status==='blocked');
  t.mock.timers.tick(600);assert.equal((await first.wait()).status,'cancelled');
  allow=true;t.mock.timers.tick(2_000);assert.equal((await s.listInputs()).items.length,1);assert.equal((await s.view()).loop?.status,'blocked');
  await s.resume();assert.equal((await s.view()).loop?.nextAt,anchor+3_000);assert.equal((await first.wait()).status,'cancelled');await s.cancel();
});

test('later initialization errors block without partial input; first failure does not start a schedule',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});let fail=true;
  const f=await setup(t,{channels:[loop({execute:{initial:()=>{if(fail)throw Error('bad');return null;},async advance(_,ctx){await ctx.finish('ok');}}})]});
  const s=await f.create();await assert.rejects(s.submit({requestId:'start',content:'fixed'}),/invalid-input/);
  assert.equal((await s.view()).loop?.status,'idle');fail=false;await (await s.submit({requestId:'start',content:'fixed'})).wait();
  await until(async()=>!(await f.core.sessions.get(`investigation/${s.sessionId}`))!.job);
  fail=true;t.mock.timers.tick(interval);await until(async()=> (await s.view()).loop?.status==='blocked');
  assert.equal((await s.view()).loop?.reason,'loop-initialization-failed');assert.equal((await s.listInputs()).items.length,1);
  fail=false;await s.resume();t.mock.timers.tick(interval);await until(async()=> (await s.listInputs()).items.length===2);await s.cancel();
});

test('current and historical rounds authorize their own retained evidence',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});let denied='';
  const f=await setup(t,{channels:[loop({tools:['query'],execute:{configurations:{analyst:{...role,tools:['query']}},initial:()=>null,async advance(_,ctx){
    const r=await ctx.investigate('child','analyst',String(ctx.scheduledAt));if(r.status==='completed')await ctx.finish(('value' in r.candidate?(r.candidate.value as {text:string}).text:''));
  }}})],registeredTools:[defineTool(query())],authorize:a=>!(a.action==='read'&&a.tool?.arguments&& (a.tool.arguments as {caseId:string}).caseId===denied),protocol:{async *stream(r){
    if(r.payload.messages.some(m=>m.role==='tool')){yield {type:'result',stop:'tools',text:'',toolCalls:[{id:'end',name:'end',arguments:'{"text":"done"}'}]};return;}
    const material=r.payload.messages.at(-1)!.content;
    yield {type:'result',stop:'tools',text:'',toolCalls:[{id:'x',name:'query',arguments:JSON.stringify({caseId:material})}]};
  }}});
  const s=await f.create();await (await s.submit({requestId:'start',content:'fixed'})).wait();
  await until(async()=>!(await f.core.sessions.get(`investigation/${s.sessionId}`))!.job);
  denied=String(anchor);t.mock.timers.tick(interval);
  await until(async()=> (await s.view()).latestInput?.source==='schedule'&&(await s.view()).latestInput?.status==='completed');
  await assert.rejects(s.findInput('start'),/forbidden/);assert.equal((await s.listInputs()).items.length,1);
  assert.equal((await s.view()).latestInput?.scheduledAt,anchor+interval);await s.cancel();
});

test('intervals validate without dependencies and arithmetic fails instead of wrapping',()=>{
  for(const intervalMs of [0,-1,NaN,1.5,Infinity])assert.throws(()=>loop({intervalMs}));
  assert.throws(()=>loopTime(anchor,Number.MAX_SAFE_INTEGER,anchor,anchor,false),/loop-time-overflow/);
});

test('clock rollback waits for the already committed nextAt',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});
  const f=await setup(t,{channels:[loop()]});const s=await f.create();await (await s.submit({requestId:'start',content:'fixed'})).wait();
  await until(async()=>!(await f.core.sessions.get(`investigation/${s.sessionId}`))!.job);
  t.mock.timers.setTime(anchor-2000);t.mock.timers.tick(interval);await setImmediate();
  assert.equal((await s.listInputs()).items.length,1);assert.equal((await s.view()).loop?.nextAt,anchor+interval);
  t.mock.timers.tick(2000);await until(async()=> (await s.listInputs()).items.length===2);
  assert.equal((await s.view()).latestInput?.scheduledAt,anchor+interval);await s.cancel();
});

test('a success batch already writing wins the current result; cancellation still stops future rounds',async t=>{
  const f=await setup(t,{channels:[loop({intervalMs:60_000})]});const s=await f.create();
  const stored=await f.core.sessions.get(`investigation/${s.sessionId}`),handle=(stored!.journal as any).handle,write=handle.write.bind(handle);
  const gate=deferred();let writing=false;
  handle.write=async(buffer:Buffer,...args:any[])=>{if(buffer.toString().includes('"terminal":{"status":"completed"')){writing=true;await gate.promise;}return write(buffer,...args);};
  const receipt=await s.submit({requestId:'start',content:'fixed'});await until(()=>writing);
  const cancelling=s.cancel();gate.resolve();assert.equal((await cancelling).status,'stopped');
  assert.equal((await receipt.wait()).status,'completed');assert.equal((await s.view()).loop?.status,'stopped');
  await assert.rejects(s.submit({requestId:'new',content:'fixed'}),/loop-stopped/);
});

test('scheduled admission already writing is cancelled in the same journal before any later round',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});
  const f=await setup(t,{channels:[loop()]});const s=await f.create();await (await s.submit({requestId:'start',content:'fixed'})).wait();
  const stored=(await f.core.sessions.get(`investigation/${s.sessionId}`))!;await until(()=>!stored.job);
  const handle=(stored.journal as any).handle,write=handle.write.bind(handle),gate=deferred();let writing=false;
  handle.write=async(buffer:Buffer,...args:any[])=>{if(!writing&&buffer.toString().includes('"source":"schedule"')){writing=true;await gate.promise;}return write(buffer,...args);};
  t.mock.timers.tick(interval);await until(()=>writing);const cancelling=s.cancel();gate.resolve();await cancelling;
  const saved=await f.records(s.sessionId),rounds=inputs(saved);assert.equal(rounds.length,2);
  assert.equal(rounds[1].terminal.status,'cancelled');assert.equal(saved.get('loop').active,undefined);
  t.mock.timers.tick(5000);await setImmediate();assert.equal((await s.listInputs()).items.length,2);assert.equal((await s.view()).loop?.status,'stopped');
});

test('confirmed revocation ends the round and only explicit resume permits a future round',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});
  const gate=deferred();let allow=true,started=false;
  const f=await setup(t,{channels:[loop({execute:{configurations:{analyst:role},initial:()=>null,async advance(_,ctx){const r=await ctx.request('r','analyst','fixed');if(r.status==='completed')await ctx.finish(r.text);}}})],
    authorize:a=>a.action!=='execute'||allow,protocol:{async *stream(){started=true;await gate.promise;yield {type:'result',stop:'stop',text:'ok'};}}});
  const s=await f.create(),first=await s.submit({requestId:'start',content:'fixed'});await until(()=>started);allow=false;gate.resolve();
  assert.deepEqual(await first.wait(),{status:'failed',code:'authorization-revoked'});assert.equal((await s.view()).loop?.status,'blocked');
  allow=true;t.mock.timers.tick(3500);assert.equal((await s.listInputs()).items.length,1);await s.resume();
  assert.equal((await s.view()).loop?.nextAt,anchor+4000);t.mock.timers.tick(500);
  await until(async()=> (await s.view()).latestInput?.source==='schedule'&&(await s.view()).latestInput?.status==='completed');
  assert.equal((await first.wait()).status,'failed');await s.cancel();
});

test('usage includes every loop round while requestId binds reused investigation references',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});
  let samples=0;
  const f=await setup(t,{channels:[loop({execute:{configurations:{analyst:role},initial:()=>null,async advance(_,ctx){
    const answer=await ctx.investigate('scan','analyst','fixed');if(answer.status==='completed')await ctx.finish('done');
  }}})],protocol:{async *stream(){samples++;yield {type:'result',stop:'tools',text:'',toolCalls:[{id:`end-${samples}`,name:'end',arguments:'{"text":"answer"}'}],usage:{input:samples===1?100:900,output:10,...(samples===1?{cacheRead:90}:{})},finalFields:samples===1?['input','output','cacheRead']:['input','output']};}}});
  const session=await f.create();await(await session.submit({requestId:'start',content:'fixed'})).wait();
  await until(async()=>!(await f.core.sessions.get(`investigation/${session.sessionId}`))!.job);
  t.mock.timers.tick(interval);await until(async()=>(await session.listInputs()).items.length===2&&(await session.view()).latestInput?.status==='completed');
  const list=(await session.listInputs()).items,all=await session.usage();
  assert.equal(all.totals.attempts,2);assert.equal(all.totals.tokens.total,1020);assert.equal(all.totals.cache.hitRate,.9);assert.equal(all.totals.cache.inputCoverage,.1);
  for(const [index,input] of list.entries()) {
    const scoped=await session.usage({requestId:input.requestId,investigationRef:'conversation:scan'});
    assert.equal(scoped.totals.attempts,1);assert.equal(scoped.totals.tokens.input.observed,index?900:100);
    assert.deepEqual(scoped.totals,(await session.usage({requestId:input.requestId})).totals);
  }
  await session.cancel();
});
