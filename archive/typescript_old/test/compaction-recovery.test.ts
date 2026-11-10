import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { ProviderProtocol } from '../src/types.js';
import { compactSetup, isSummary, longAnswer, seed, summaryText } from './compaction-fixture.js';
import { owner, deferred, until, values } from './workflow-fixture.js';

for (const lateOutcome of ['success', 'error'] as const) {
  test(`cancelled blocking compaction ignores a late ${lateOutcome} and leaves queued input discarded`, async t => {
    const started = deferred(), release = deferred();
    let summaries = 0;
    const protocol: ProviderProtocol = { async *stream(request) {
      if (isSummary(request.payload)) {
        summaries++;
        if (summaries === 1) {
          started.resolve();
          await release.promise;
          if (lateOutcome === 'error') throw new Error('late summary failure');
        }
        yield { type: 'result', text: summaryText, stop: 'stop' };
      } else {
        const last = request.payload.messages.filter(message => message.role === 'user').at(-1)?.content;
        yield { type: 'result', text: last === 'fresh turn' ? 'fresh answer' : longAnswer, stop: 'stop' };
      }
    }};
    const f = await compactSetup(t, { protocol });
    const session = await f.create();
    await seed(session, 4);
    const active = await session.submit({branchId:'main', requestId: 'q4', content: 'question 4; keep this exact constraint' });
    await started.promise;
    const queued = await session.submit({branchId:'main', requestId: 'q5', content: 'queued question' });
    const sourceRef = (values(await f.records(session.sessionId), 'request:') as any[])
      .find(request => request.owner?.material === 'question 4; keep this exact constraint')?.requestRef;
    assert.ok(sourceRef);

    await session.cancel({branchId:'main'});
    assert.equal((await queued.wait()).status, 'discarded');
    release.resolve();
    assert.equal((await active.wait()).status, 'cancelled');

    let records = await f.records(session.sessionId);
    assert.equal((records.get(`request:${sourceRef}`) as any).replacedBy, undefined);
    assert.equal((records.get(`compaction:${sourceRef}`) as any).replacement, undefined);
    assert.equal((records.get('input:q5') as any).delivery, 'discarded');

    const fresh = await session.submit({branchId:'main', requestId: 'q6', content: 'fresh turn' });
    assert.deepEqual(await fresh.wait(), { status: 'completed', output: 'fresh answer' });
    records = await f.records(session.sessionId);
    assert.equal((records.get(`request:${sourceRef}`) as any).replacedBy, undefined);
    assert.equal((records.get(`compaction:${sourceRef}`) as any).replacement, undefined);
    assert.equal((records.get('input:q6') as any).terminal.output, 'fresh answer');
  });
}

test('restart retries the same in-flight summary with its original request, source and deadline', async t => {
  const started = deferred(), release = deferred();
  let summaryCalls = 0;
  const payloads: unknown[] = [];
  const protocol: ProviderProtocol = { async *stream(request) {
    if (isSummary(request.payload)) {
      summaryCalls++;
      payloads.push(request.payload);
      if (summaryCalls === 1) { started.resolve(); await release.promise; }
      yield { type: 'result', text: summaryText, stop: 'stop' };
    } else yield { type: 'result', text: longAnswer, stop: 'stop' };
  }};
  const f = await compactSetup(t, { protocol });
  const session = await f.create();
  await seed(session, 4);
  await session.submit({branchId:'main', requestId: 'q4', content: 'question 4; keep this exact constraint' });
  await started.promise;
  const before = await f.records(session.sessionId);
  const compaction = values(before, 'compaction:')[0];
  const source = before.get(`request:${compaction.source}`) as any;
  const summary = before.get(`request:${compaction.summary}`) as any;
  const deadlineAt = source.owner.deadlineAt;

  await f.core.close();
  release.resolve();
  const recoveredCore = await f.open();
  const recovered = await recoveredCore.openSession({ channel: 'investigation', sessionId: session.sessionId, principal: owner });
  await recovered.resume();
  assert.deepEqual(await recovered.submission('q4').wait(), { status: 'completed', output: longAnswer });

  const after = await f.records(session.sessionId);
  const attempts = values(after, 'attempt:').filter((attempt: any) => attempt.requestRef === summary.requestRef);
  assert.equal(summaryCalls, 2);
  assert.equal(attempts.length, 2);
  assert.equal(values(after, 'compaction:').length, 1);
  assert.equal((after.get(`request:${compaction.source}`) as any).owner.deadlineAt, deadlineAt);
  assert.deepEqual(payloads[1], payloads[0]);
  assert.ok((after.get(`compaction:${compaction.source}`) as any).replacement);
  assert.ok((after.get(`request:${compaction.source}`) as any).replacedBy);
});

test('restart after candidate persistence adopts it without another summary call', async t => {
  let summaryCalls = 0, crashed = false;
  const protocol: ProviderProtocol = { async *stream(request) {
    if (isSummary(request.payload)) summaryCalls++;
    yield { type: 'result', text: isSummary(request.payload) ? summaryText : longAnswer, stop: 'stop' };
  }};
  const f = await compactSetup(t, { protocol });
  const session = await f.create();
  await seed(session, 4);
  const stored = await f.core.sessions.get(`investigation/${session.sessionId}`) as any;
  const commit = stored.commit.bind(stored);
  stored.commit = async (...args: any[]) => {
    const seq = await commit(...args);
    if (!crashed) {
      const candidate = values(stored.records, 'compaction:').find((range: any) => !range.replacement);
      const summary = candidate && stored.records.get(`request:${candidate.summary}`) as any;
      if (summary?.result) {
        crashed = true;
        stored.ready = false;
        stored.epoch++;
        stored.controller?.abort();
      }
    }
    return seq;
  };
  await session.submit({branchId:'main', requestId: 'q4', content: 'question 4; keep this exact constraint' });
  await until(() => crashed);
  const before = await f.records(session.sessionId);
  const range = values(before, 'compaction:')[0];
  const candidate = before.get(`request:${range.summary}`) as any;
  assert.ok(candidate.result);
  assert.equal(range.replacement, undefined);

  await f.core.close();
  const recoveredCore = await f.open();
  const recovered = await recoveredCore.openSession({ channel: 'investigation', sessionId: session.sessionId, principal: owner });
  await recovered.resume();
  assert.deepEqual(await recovered.submission('q4').wait(), { status: 'completed', output: longAnswer });

  const after = await f.records(session.sessionId);
  assert.equal(summaryCalls, 1);
  assert.equal(values(after, 'compaction:').length, 1);
  assert.ok((after.get(`compaction:${range.source}`) as any).replacement);
  assert.equal((after.get(`request:${range.summary}`) as any).result.text, candidate.result.text);
  assert.equal(values(after, 'attempt:').filter((attempt: any) => attempt.requestRef === range.summary).length, 1);
});

test('a partial adoption batch changes neither the prefix nor the request and recovers the saved candidate once',async t=>{
  let summaries=0;
  const f=await compactSetup(t,{protocol:{async *stream(r){if(isSummary(r.payload))summaries++;yield {type:'result',text:isSummary(r.payload)?summaryText:longAnswer,stop:'stop'};}}});
  const session=await f.create();await seed(session);
  const stored=(session as any).stored,journal=stored.journal,commit=journal.commit.bind(journal),handle=journal.handle,write=handle.write.bind(handle);
  let injected=false,writes=0;
  journal.commit=(make:any)=>commit((records:any)=>{
    const changes=make(records);
    if(!injected&&changes.some((change:any)=>change.id.startsWith('compaction:')&&change.value.replacement)) {
      injected=true;
      Object.defineProperty(handle,'write',{configurable:true,value:async(buffer:Buffer,offset:number,length:number,position:null)=>{
        if(writes++)throw new Error('interrupted adoption');
        return write(buffer,offset,Math.min(64,length),position);
      }});
    }
    return changes;
  });
  await session.submit({branchId:'main',requestId:'q4',content:'next'});await until(()=>journal.faulted);
  const range=values(journal.records,'compaction:')[0];
  assert.equal(range.replacement,undefined);assert.equal(journal.records.get('conversation:main').compaction,undefined);
  assert.equal(journal.records.get(`request:${range.source}`).replacedBy,undefined);
  assert.ok(journal.records.get(`request:${range.summary}`).result);
  await f.core.close();
  const bytes=await readFile(join(f.dataDir,'investigation','sessions',session.sessionId,'main.jsonl'));assert.notEqual(bytes.at(-1),0x0a);
  const core=await f.open();await core.recover();
  const restored=await core.openSession({channel:'investigation',sessionId:session.sessionId,principal:owner});
  assert.equal((await restored.submission('q4').wait()).status,'completed');assert.equal(summaries,1);
  const after=await f.records(session.sessionId),adopted=after.get(`compaction:${range.source}`) as any;
  assert.ok(adopted.replacement);assert.equal(after.get(`request:${range.source}`).replacedBy,adopted.replacement);
  assert.equal(after.get('conversation:main').compaction,range.source);
});
