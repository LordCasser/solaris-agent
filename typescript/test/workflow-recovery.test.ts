import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, appendFile, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { defineTool } from '../src/index.js';
import { setup, owner, query, readRecords, values } from './workflow-fixture.js';

for(const point of ['call','evidence','adoption','stage'] as const)for(const replay of (point==='call'?['never','safe']:['never']) as ('never'|'safe')[]) {
  test(`SIGKILL at ${point}: ${replay} recovery preserves calls, ownership and deadlines`,async t=>{
    const dataDir=await mkdtemp(join(tmpdir(),'solaris-workflow-crash-')),sessionId=randomUUID();
    const child=spawn(process.execPath,[fileURLToPath(new URL('./fixtures/workflow-crash-child.js',import.meta.url)),dataDir,sessionId,point,replay],{stdio:['ignore','pipe','pipe']});
    let errors='';child.stderr.on('data',chunk=>{errors+=String(chunk);});
    t.after(async()=>{if(child.exitCode===null&&child.signalCode===null)child.kill('SIGKILL');await rm(dataDir,{recursive:true,force:true});});
    const ready=new Promise<void>((resolve,reject)=>{
      child.stdout.on('data',chunk=>{if(String(chunk).includes('ready'))resolve();});
      child.once('exit',code=>reject(new Error(`Premature exit ${code}: ${errors}`)));
    });
    await Promise.race([ready,new Promise<never>((_,reject)=>{const timer=setTimeout(()=>reject(new Error('Child did not reach checkpoint')),5000);timer.unref();})]);
    const exited=once(child,'exit');child.kill('SIGKILL');await exited;
    const before=await readRecords(dataDir,sessionId);const oldCall=values(before,'call:')[0],oldChild=values(before,'conversation:')[0];
    const f=await setup(t,{dataDir,registeredTools:[defineTool({...query(),replay,
      execute:async()=>{await appendFile(join(dataDir,'external-actions'),'executed\n');return {data:'evidence'};},toModel:r=>JSON.stringify(r),
    })]});
    const session=await f.core.openSession({channel:'investigation',sessionId,principal:owner});
    await session.resume();assert.equal((await session.submission('q').wait()).status,'completed');
    const after=await f.records(sessionId),call=values(after,'call:')[0],childAfter=values(after,'conversation:')[0];
    assert.equal((await readFile(join(dataDir,'external-actions'),'utf8')).trim().split('\n').length,point==='call'&&replay==='safe'?2:1);
    assert.equal(call.callRef,oldCall.callRef);assert.equal(call.deadlineAt,oldCall.deadlineAt);assert.equal(childAfter.turn.id,oldChild.turn.id);
    assert.equal(childAfter.turn.deadlineAt,oldChild.turn.deadlineAt);assert.equal(after.get('input').deadlineAt,before.get('input').deadlineAt);
    assert.equal(values(after,'conversation:').length,1);
    if(point==='call'&&replay==='never'){assert.equal(call.outcome,'failed');assert.match(call.message,/external-outcome-unknown/);}
    if(point==='call'&&replay==='safe'){assert.equal(call.attempts,2);assert.equal(childAfter.turn.toolCalls,3);}
    if(point==='evidence')assert.equal(call.outcome,'completed');
    if(point==='stage')assert.deepEqual(after.get('workflow').checkpoint,before.get('workflow').checkpoint);
  });
}
