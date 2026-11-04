import test from 'node:test';
import assert from 'node:assert/strict';
import {spawn} from 'node:child_process';
import {once} from 'node:events';
import {mkdtemp,readFile,appendFile,writeFile,rm} from 'node:fs/promises';
import {join} from 'node:path';
import {tmpdir} from 'node:os';
import {randomUUID} from 'node:crypto';
import {fileURLToPath} from 'node:url';
import {setImmediate} from 'node:timers/promises';
import {defineLoopChannel,defineTool} from '../src/index.js';
import {loopInputs,loopRecords} from '../src/core/execution/loop.js';
import {setup,workflow,query,owner,readRecords,deferred} from './workflow-fixture.js';

function loop(intervalMs=60_000){const {kind:_,...config}=workflow();return defineLoopChannel({...config,intervalMs});}
async function until(check:()=>boolean|Promise<boolean>){const end=performance.now()+3000;while(!await check()){if(performance.now()>end)throw Error('Condition timed out');await setImmediate();}}
const round=(records:Map<string,any>)=>loopRecords(records,loopInputs<any>(records)[0]?.submissionId) as Map<string,any>;

for(const point of ['admission-before','admission-after','evidence','terminal-before','terminal-after'])test(`loop SIGKILL at ${point} preserves atomic scheduling and evidence`,async t=>{
  const dataDir=await mkdtemp(join(tmpdir(),'solaris-loop-crash-')),sessionId=randomUUID();
  const child=spawn(process.execPath,[fileURLToPath(new URL('./fixtures/loop-crash-child.js',import.meta.url)),dataDir,sessionId,point],{stdio:['ignore','pipe','pipe']});
  let errors='';child.stderr.on('data',c=>errors+=String(c));
  t.after(async()=>{if(child.exitCode===null&&child.signalCode===null)child.kill('SIGKILL');await rm(dataDir,{recursive:true,force:true});});
  const ready=new Promise<void>((resolve,reject)=>{child.stdout.on('data',c=>{if(String(c).includes('ready'))resolve();});child.once('exit',c=>reject(Error(`Premature exit ${c}: ${errors}`)));});
  await Promise.race([ready,new Promise<never>((_,reject)=>{const timer=setTimeout(()=>reject(Error('Child did not reach checkpoint')),5000);timer.unref();})]);
  const exited=once(child,'exit');child.kill('SIGKILL');await exited;
  const before=await readRecords(dataDir,sessionId),old=round(before);
  if(point==='admission-before')assert.equal(before.get('loop').first,undefined);
  else assert.equal(!!before.get('loop').active,point!=='terminal-after');
  const f=await setup(t,{dataDir,channels:[loop()],registeredTools:[defineTool({...query(),
    execute:async()=>{await appendFile(join(dataDir,'external-actions'),'executed\n');return {data:'evidence'};},toModel:r=>JSON.stringify(r),
  })]});
  const session=await f.core.openSession({channel:'investigation',sessionId,principal:owner});
  // A read cannot recover or start a round.
  assert.equal((await session.listInputs()).items.length,point==='admission-before'?0:1);
  await session.resume();
  if(point==='admission-before')await session.submit({requestId:'start',content:'case 42'});
  assert.equal((await session.submission('start').wait()).status,'completed');
  const after=await f.records(sessionId),current=round(after);
  assert.equal(loopInputs(after).length,1);assert.equal(after.get('loop').active,undefined);
  assert.ok(after.get('loop').nextAt>after.get('loop').anchorAt);
  assert.equal((await readFile(join(dataDir,'external-actions'),'utf8')).trim().split('\n').length,1);
  if(old.has('input')){assert.equal(current.get('input').submissionId,old.get('input').submissionId);assert.equal(current.get('input').deadlineAt,old.get('input').deadlineAt);}
  for(const [id,value] of old)if(id.startsWith('call:')){
    assert.equal(current.get(id).deadlineAt,value.deadlineAt);assert.equal(current.get(id).attempts,value.attempts);
    assert.equal(current.get(id).outcome,'completed');
  }
  assert.equal([...current.keys()].filter(k=>k.startsWith('conversation:')).length,1);
  await session.cancel();
});

test('idle restart skips offline slots and partial tail; queries do not resume the schedule',async t=>{
  const anchor=1_800_000_000_000;t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});
  const f=await setup(t,{channels:[loop(1000)]});const s=await f.create();
  await (await s.submit({requestId:'start',content:'case 42'})).wait();await f.core.close();
  await appendFile(join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl'),'{"seq":');
  t.mock.timers.tick(3500);
  const core=await f.open(),restored=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.equal((await restored.view()).loop?.status,'blocked');assert.equal((await restored.listInputs()).items.length,1);
  await restored.resume();assert.equal((await restored.view()).loop?.nextAt,anchor+4000);
  t.mock.timers.tick(500);await until(async()=> (await restored.listInputs()).items.length===2&&(await restored.view()).latestInput?.status==='completed');
  const page=await restored.listInputs({limit:1});assert.equal(page.items.length,1);assert.equal(page.cursor,'start');
  const next=await restored.listInputs({limit:1,cursor:page.cursor});assert.equal(next.items.length,1);assert.equal(next.items[0].scheduledAt,anchor+4000);
  assert.ok(next.items[0].commitSeq>=page.items[0].commitSeq);await restored.cancel();
});

test('expired active round is closed on restart without a model call or a fresh budget',async t=>{
  const anchor=1_800_000_000_000;t.mock.timers.enable({apis:['Date','setTimeout'],now:anchor});
  const gate=deferred();let entered=false;
  const f=await setup(t,{channels:[loop(60_000)],protocol:{async *stream(){entered=true;await gate.promise;yield {type:'result',stop:'stop',text:'late'};}}});
  const s=await f.create();await s.submit({requestId:'start',content:'case 42'});await until(()=>entered);
  const original=round(await f.records(s.sessionId));await f.core.close();gate.resolve();t.mock.timers.tick(30_000);
  let calls=0;const core=await f.open({protocol:{async *stream(){calls++;yield {type:'result',stop:'stop',text:'unexpected'};}}});
  const restored=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});await restored.resume();
  assert.equal((await restored.findInput('start'))?.error?.code,'deadline');assert.equal(calls,0);
  const current=round(await f.records(s.sessionId));assert.equal(current.get('input').deadlineAt,original.get('input').deadlineAt);
  assert.ok([...current].filter(([id])=>id.startsWith('conversation:')).every(([,c])=>c.turn.terminal));
  assert.equal((await restored.view()).loop?.nextAt,anchor+60_000);await restored.cancel();
});

test('missing implementation can be cancelled; late recovery authorization never revives cancellation',async t=>{
  const f=await setup(t,{channels:[loop()]});const s=await f.create();await (await s.submit({requestId:'start',content:'case 42'})).wait();await f.core.close();
  const wrong=await f.open({implementationHashes:{investigation:'b'.repeat(64)}}),blocked=await wrong.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  await blocked.resume();assert.equal((await blocked.view()).loop?.reason,'implementation-unavailable');await wrong.close();
  const gate=deferred();let entered=false;
  const core=await f.open({authorize:async a=>{if(a.action==='execute'){entered=true;await gate.promise;}return true;}});
  const restored=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  const resuming=restored.resume();await until(()=>entered);await restored.cancel();gate.resolve();await resuming;
  assert.equal((await restored.view()).loop?.status,'stopped');await restored.resume();assert.equal((await restored.listInputs()).items.length,1);
});

test('closing while a trigger waits invalidates its callback without cancelling the loop',async t=>{
  t.mock.timers.enable({apis:['Date','setTimeout'],now:1_800_000_000_000});
  const gate=deferred();let gated=false,entered=false;
  const f=await setup(t,{channels:[loop(1000)],authorize:async a=>{if(gated&&a.action==='execute'){entered=true;await gate.promise;}return true;}});
  const s=await f.create();await (await s.submit({requestId:'start',content:'case 42'})).wait();
  await until(async()=>!(await f.core.sessions.get(`investigation/${s.sessionId}`))!.job);
  gated=true;t.mock.timers.tick(1000);await until(()=>entered);const closing=s.close();gate.resolve();await closing;
  assert.equal((await s.listInputs()).items.length,1);assert.equal((await s.view()).cancelRequested,false);
  gated=false;await s.resume();assert.equal((await s.view()).loop?.nextAt,1_800_000_002_000);
  t.mock.timers.tick(1000);await until(async()=> (await s.listInputs()).items.length===2);await s.cancel();
});

test('unknown admission write outcome stops the writer; reopening finds exactly one original round',async t=>{
  const f=await setup(t,{channels:[loop()]});const s=await f.create();
  const stored=await f.core.sessions.get(`investigation/${s.sessionId}`),handle=(stored!.journal as any).handle,write=handle.write.bind(handle);
  let once=true;handle.write=async(...args:any[])=>{const result=await write(...args);if(once){once=false;throw Error('acknowledgement lost');}return result;};
  await assert.rejects(s.submit({requestId:'start',content:'case 42'}),/storage-failed/);
  await assert.rejects(s.view(),/storage-failed/);await f.core.close();
  const core=await f.open(),restored=await core.openSession({channel:'investigation',sessionId:s.sessionId,principal:owner});
  assert.equal((await restored.findInput('start'))?.status,'blocked');await core.recover();
  assert.equal((await restored.submission('start').wait()).status,'completed');assert.equal((await restored.listInputs()).items.length,1);
  assert.equal((await restored.submit({requestId:'start',content:'different'})).created,false);await restored.cancel();
});

test('a complete corrupt schedule is rejected without repairing or dispatching it',async t=>{
  const f=await setup(t,{channels:[loop()]});const s=await f.create();await (await s.submit({requestId:'start',content:'case 42'})).wait();await f.core.close();
  const path=join(f.dataDir,'investigation','sessions',s.sessionId,'main.jsonl');
  const rows=(await readFile(path,'utf8')).trim().split('\n').map(line=>JSON.parse(line));
  rows.at(-1).changes.find((c:any)=>c.id==='loop').value.nextAt++;
  const corrupt=rows.map(row=>JSON.stringify(row)).join('\n')+'\n';await writeFile(path,corrupt);
  const core=await f.open();await assert.rejects(core.recover(),/corrupt-session/);assert.equal(await readFile(path,'utf8'),corrupt);
});
