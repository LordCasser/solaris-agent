/** Real direct requests retain their own frozen response in the original cache batch. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { WorkflowChannelInput } from '../src/definitions/workflowChannel.js';
import type { ContentBlock, ModelResult, ProviderProtocol } from '../src/llm/types.js';
import { checkedRecord, initialRecord, withRequest } from '../src/records/checkpoint.js';
import type { WorkflowRecord } from '../src/records/checkpoint.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { MAX_RECORD_BYTES } from '../src/storage/journal.js';
import type { Change } from '../src/storage/journal.js';
import { clock, useClock } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Row = { seq: number; changes: Change[] };
const mixed: ContentBlock[] = [{ type: 'reasoning', text: '想🙂' }, { type: 'text', text: '' },
  { type: 'text', text: '雪"\\\n' }, { type: 'reasoning', text: '' }, { type: 'text', text: 'e\u0301終' }];
function result(blocks = mixed): ModelResult {
  return { text: blocks.filter(block => block.type === 'text').map(block => block.text).join(''), blocks, stop: 'stop' };
}
function object(value: unknown): Record<string, unknown> {
  assert.ok(value !== null && typeof value === 'object' && !Array.isArray(value)); return value as Record<string, unknown>;
}
function checkpoint(session: Session): WorkflowRecord { return checkedRecord(session.journal.snapshot().get('workflow')); }
function rows(session: Session): Row[] { return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row); }
function frozen(session: Session) { return { seq: session.journal.seq, snapshot: session.journal.snapshot(), bytes: readFileSync(session.journal.path) }; }
function error(code: string, status = 503) { return (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status; }
function fork(session: Session, pointId: string) {
  return session.rewind({ operationId: randomUUID(), pointId, expectedHead: session.safePoints().branch! }).branch;
}
function workspace(t: TestContext, advance: WorkflowChannelInput['advance'], protocol: ProviderProtocol, options: {
  loop?: boolean; initial?: WorkflowChannelInput['initial']; authorize?: Authorize;
} = {}) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-cache-producer-')); const sessionId = randomUUID();
  const declaration: WorkflowChannelInput = { name: 'flow', version: '1', initial: options.initial ?? (() => ({})), advance,
    execute: { configurations: { sample: { model: 'prov/text', instructions: 'Answer.' } } } };
  const channel = options.loop ? defineLoopChannel({ ...declaration, intervalMs: 3_600_000 }) : defineWorkflowChannel(declaration);
  const servers: ReturnType<typeof createAgentServer>[] = [];
  const open = (next = protocol) => {
    const server = createAgentServer({ dataDir, channels: [channel], providers: [{ ...PROVIDER,
      models: [{ ...PROVIDER.models[0], contextTokens: 2_000_000, maxOutputTokens: 100_000 }] }], protocol: next,
      authorize: options.authorize ?? (() => true), resolveCredential: () => 'secret' }) as AgentServer;
    servers.push(server); return { server, session: server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL }) };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { ...open(), open };
}
async function complete(session: Session, id = 'A') {
  const outcome = await (await session.submit(id, 'body')).wait();
  assert.deepEqual(outcome, { status: 'completed', output: 'done' }); await session.whenIdle();
}
function assertCache(session: Session, key: string, expected: ModelResult, inputRef = 'A') {
  const cache = checkpoint(session).requests[key]; assert.ok(cache);
  assert.equal(typeof cache.responseRef, 'string'); const ref = cache.responseRef!;
  assert.deepEqual(cache, { status: 'completed', text: expected.text, responseRef: ref });
  assert.equal(checkpoint(session).inputRef, inputRef);
  const requestVersions = session.journal.versions(`request:${ref}`); assert.equal(requestVersions.length, 2);
  const request = object(requestVersions[1].value);
  assert.deepEqual(request.owner, { submissionId: inputRef });
  assert.equal(request.purpose, 'answer'); assert.equal(request.origin, session.channel.kind === 'loop' ? 'loop-round' : 'investigation');
  assert.deepEqual(request.result, { ...expected, blocks: expected.blocks ?? (expected.text === '' ? [] : [{ type: 'text', text: expected.text }]) });
  const attempt = session.journal.versions(`attempt:${ref}:1`).at(-1)!;
  assert.partialDeepStrictEqual(attempt.value, { status: 'succeeded', responseRef: ref, text: expected.text });
  const cacheVersion = session.journal.versions('workflow').find(version => {
    const cached = checkedRecord(version.value).requests[key]; return cached !== undefined && object(cached).responseRef === ref;
  })!;
  assert.equal(cacheVersion.commitSeq, requestVersions[1].commitSeq); assert.equal(cacheVersion.commitSeq, attempt.commitSeq);
  const physical = rows(session).find(row => row.seq === cacheVersion.commitSeq)!;
  const physicalCache = object(object(physical.changes.find(change => change.id === 'workflow')!.value).requests)[key];
  assert.deepEqual(physicalCache, { status: 'completed', responseRef: ref });
  const activity = session.activity().requests.find(request => request.requestRef === ref); assert.ok(activity);
  assert.deepEqual(session.response(activity.requestRef).blocks, expected.blocks ?? (expected.text === '' ? [] : [{ type: 'text', text: expected.text }]));
  return ref;
}

test('workflow and loop return plain strings while caches and public responses retain the actual frozen ref and ordered blocks', async t => {
  const variants: [string, ModelResult][] = [['plain', { text: 'plain', stop: 'stop' }], ['mixed', result()],
    ['empty reasoning', result([{ type: 'reasoning', text: '' }, { type: 'text', text: '' }])], ['empty', { text: '', stop: 'stop' }]];
  for (const loop of [false, true]) for (const [name, expected] of variants) await t.test(`${loop ? 'loop' : 'workflow'} ${name}`, async child => {
    let calls = 0; let session: Session;
    const h = workspace(child, async (_p, ctx) => {
      assert.equal(await ctx.request('q', 'sample'), expected.text);
      const before = frozen(session); assert.equal(await ctx.request('q', 'sample', 'ignored'), expected.text);
      assert.deepEqual(frozen(session), before); ctx.finish('done');
    }, { async *stream() { calls++; yield { type: 'result', ...expected }; } }, { loop });
    session = h.session; await complete(session); assertCache(session, 'q', expected);
    const before = frozen(session); await h.server.close(); let coldCalls = 0;
    const cold = h.open({ async *stream() { coldCalls++; throw new Error('unexpected cold sample'); } });
    assert.deepEqual(frozen(cold.session), before); assertCache(cold.session, 'q', expected);
    const coldBefore = frozen(cold.session); await complete(cold.session); assert.deepEqual(frozen(cold.session), coldBefore);
    assert.equal(calls, 1); assert.equal(coldCalls, 0);
  });
});

test('a protocol-supplied responseRef cannot replace the actual directly dispatched frozen identity', async t => {
  const expected = result();
  const h = workspace(t, async (_p, ctx) => { await ctx.request('q', 'sample'); ctx.finish('done'); },
    { async *stream() { yield { type: 'result', ...expected, responseRef: 'forged-protocol-ref' } as ModelResult & { type: 'result'; responseRef: string }; } });
  await complete(h.session); const ref = assertCache(h.session, 'q', expected);
  assert.notEqual(ref, 'forged-protocol-ref'); assert.equal(h.session.journal.records.has('request:forged-protocol-ref'), false);
});

test('300KB Unicode survives repeated checkpoints, cold continuation cache hits and original-model read decisions in one canonical artifact', async t => {
  const expected = result([{ type: 'reasoning', text: 'why🙂' }, { type: 'text', text: '雪🙂"\\\n'.repeat(32_000) },
    { type: 'reasoning', text: '' }, { type: 'text', text: 'e\u0301終' }]);
  assert.ok(Buffer.byteLength(expected.text) >= 300_000);
  let calls = 0; let reading = false; let decision: boolean | null = true; const reads: Access[] = [];
  let session: Session;
  const h = workspace(t, async (p, ctx) => {
    const before = frozen(session); assert.equal(await ctx.request('q', 'sample'), expected.text);
    if (p.requests.q !== undefined) assert.deepEqual(frozen(session), before, 'actual continuation hit does not append');
    if (p.saved['1'] === undefined) ctx.save({ phase: 1 });
    else if (p.saved['2'] === undefined) ctx.save({ phase: 2 });
    else ctx.finish('done');
  }, { async *stream() { calls++; yield { type: 'result', ...expected }; } }, { authorize: access => {
    if (reading) { reads.push(structuredClone(access)); if (access.model) return decision; } return true;
  } });
  session = h.session; await complete(session); const ref = assertCache(session, 'q', expected);
  const source = structuredClone(checkpoint(session).requests.q); const firstPoint = session.safePoints().items.find(point => point.kind === 'workflow-checkpoint')!;
  const path = session.journal.path; const artifactDir = path.replace(/\.jsonl$/, '.artifacts');
  assert.equal(readdirSync(artifactDir).length, 1);
  const artifact = JSON.parse(readFileSync(join(artifactDir, readdirSync(artifactDir)[0]), 'utf8'));
  assert.deepEqual(artifact, { blocks: expected.blocks });
  await h.server.close(); let coldCalls = 0;
  const cold = h.open({ async *stream() { coldCalls++; throw new Error('unexpected cold sample'); } }); session = cold.session;
  const beforeRead = frozen(session); reading = true;
  for (const next of [true, false, null] as const) {
    decision = next; reads.length = 0;
    if (next === true) assert.deepEqual(session.response(ref).blocks, expected.blocks);
    else assert.throws(() => session.response(ref), error(next === false ? 'forbidden' : 'authorization-unavailable', next === false ? 403 : 503));
    assert.ok(reads.some(access => access.model === 'prov/text'));
    assert.ok(reads.every(access => access.tool === undefined && (access.sources?.length ?? 0) === 0));
    assert.deepEqual(frozen(session), beforeRead);
  }
  reading = false; decision = true;
  const branch = fork(session, firstPoint.pointId);
  assert.deepEqual(await (await session.continueWorkflow('B', { branchId: branch.branchId })).wait(), { status: 'completed', output: 'done' });
  await session.whenIdle(); assert.equal(checkpoint(session).inputRef, 'B'); assert.deepEqual(checkpoint(session).requests.q, source);
  assert.equal(calls, 1); assert.equal(coldCalls, 0); assert.equal(readdirSync(artifactDir).length, 1);
  for (const row of rows(session)) {
    assert.ok(Buffer.byteLength(JSON.stringify(row) + '\n') <= MAX_RECORD_BYTES);
    const record = row.changes.find(change => change.id === 'workflow');
    if (record) for (const cache of Object.values(object(object(record.value).requests))) assert.equal(Object.hasOwn(object(cache), 'text'), false);
  }
  const logical = frozen(session); await cold.server.close(); const again = h.open(); session = again.session;
  assert.deepEqual(frozen(session), logical); assert.deepEqual(session.response(ref).blocks, expected.blocks); assert.equal(calls, 1);
});

test('exact old heads exclude A4 and later B entries while nested C preserves complete same-key entries and B owns its fresh ref', async t => {
  let mode = 'A'; let calls = 0;
  const h = workspace(t, async (p, ctx) => {
    assert.equal(await ctx.request('q', 'sample'), 'sample-1');
    if (p.saved['1'] === undefined) ctx.save('A3');
    else if (mode === 'A') { await ctx.request('A4', 'sample'); ctx.finish('done'); }
    else if (p.saved['2'] === undefined) {
      assert.equal(p.requests.A4, undefined); await ctx.request('own', 'sample'); ctx.save('B checkpoint');
    } else if (mode === 'B') { await ctx.request('B-later', 'sample'); ctx.finish('done'); }
    else { assert.equal(p.requests.A4, undefined); assert.equal(p.requests['B-later'], undefined); assert.equal(await ctx.request('own', 'sample'), 'sample-3'); ctx.finish('done'); }
  }, { async *stream() { calls++; yield { type: 'result', text: `sample-${calls}`, stop: 'stop' }; } });
  await complete(h.session); const a = structuredClone(checkpoint(h.session).requests.q);
  const a3 = h.session.safePoints().items.find(point => point.kind === 'workflow-checkpoint')!;
  const bBranch = fork(h.session, a3.pointId); mode = 'B';
  assert.equal((await (await h.session.continueWorkflow('B', { branchId: bBranch.branchId })).wait()).status, 'completed'); await h.session.whenIdle();
  const b = checkpoint(h.session); assert.deepEqual(b.requests.q, a); assert.equal(b.inputRef, 'B');
  const own = b.requests.own; assert.notEqual(own.responseRef, a.responseRef);
  assert.deepEqual(object(h.session.journal.records.get(`request:${own.responseRef}`)).owner, { submissionId: 'B' });
  const bPoint = h.session.safePoints().items.filter(point => point.kind === 'workflow-checkpoint').at(-1)!;
  const cBranch = fork(h.session, bPoint.pointId); mode = 'C';
  assert.equal((await (await h.session.continueWorkflow('C', { branchId: cBranch.branchId })).wait()).status, 'completed'); await h.session.whenIdle();
  const c = checkpoint(h.session); assert.equal(c.inputRef, 'C'); assert.deepEqual(c.requests, { q: a, own }); assert.equal(calls, 4);
  const before = frozen(h.session); await h.server.close(); const cold = h.open(); assert.deepEqual(frozen(cold.session), before);
  assert.equal(cold.session.response(a.responseRef!).text, 'sample-1'); assert.equal(cold.session.response(own.responseRef!).text, 'sample-3');
});

test('business completion rejection keeps the adopted protocol response without a cache or checkpoint ref', async t => {
  for (const [name, outcome, code] of [
    ['length', { ...result(), stop: 'length' }, 'truncated-output'],
    ['tools', { ...result(), stop: 'tools' }, 'unexpected-tool-call'],
    ['stop with tools', { ...result(), toolCalls: [{ id: 'tool', name: 'work', arguments: '{}' }] }, 'unexpected-tool-call'],
  ] satisfies [string, ModelResult, string][]) await t.test(name, async child => {
    const h = workspace(child, async (_p, ctx) => { await ctx.request('q', 'sample'); }, { async *stream() { yield { type: 'result', ...outcome }; } });
    assert.deepEqual(await (await h.session.submit('A', 'body')).wait(), { status: 'failed', code });
    assert.deepEqual(checkpoint(h.session).requests, {}); assert.equal(Object.hasOwn(checkpoint(h.session), 'inputRef'), false);
    const ref = h.session.activity().requests[0].requestRef;
    assert.equal(object(h.session.journal.records.get(`attempt:${ref}:1`)).status, 'succeeded');
    assert.deepEqual(h.session.response(ref).blocks, outcome.blocks);
  });
});

test('late cancel, close and revoked invocation leave no adopted response or ghost cache and append nothing after release', async t => {
  for (const mode of ['cancel', 'close', 'invocation'] as const) await t.test(mode, async child => {
    const entered = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>();
    const phaseTwo = Promise.withResolvers<void>(); const finish = Promise.withResolvers<void>();
    child.after(() => { release.resolve(); finish.resolve(); }); let sample: Promise<string>;
    const h = workspace(child, async (p, ctx) => {
      if (p.saved['1'] === undefined) {
        sample = ctx.request('q', 'sample'); void sample.catch(() => undefined); await entered.promise;
        if (mode === 'invocation') ctx.save('next'); else await sample;
      } else { phaseTwo.resolve(); await finish.promise; ctx.finish('done'); }
    }, { async *stream() { entered.resolve(); await release.promise; yield { type: 'result', ...result() }; } });
    const submission = await h.session.submit('A', 'body'); await entered.promise;
    if (mode === 'cancel') await h.session.cancel(); else if (mode === 'close') await h.server.close(); else await phaseTwo.promise;
    const before = frozen(h.session); release.resolve(); await Promise.allSettled([sample!]); await new Promise<void>(resolve => setImmediate(resolve));
    assert.deepEqual(frozen(h.session), before); assert.deepEqual(checkpoint(h.session).requests, {});
    assert.equal(Object.hasOwn(checkpoint(h.session), 'inputRef'), false);
    for (const [id, value] of h.session.journal.records) {
      if (id.startsWith('request:')) assert.equal(object(value).result, undefined);
      if (id.startsWith('attempt:')) assert.equal(object(value).responseRef, undefined);
    }
    if (mode === 'invocation') { finish.resolve(); assert.deepEqual(await submission.wait(), { status: 'completed', output: 'done' }); }
  });
});

test('actual body persistence and physical Journal cap failures do not publish a successful batch or ghost checkpoint', async t => {
  for (const mode of ['body', 'cap'] as const) await t.test(mode, async child => {
    let session: Session; let calls = 0; let rejected = 0;
    const h = workspace(child, async (_p, ctx) => { await ctx.request('q', 'sample', mode === 'cap' ? 'm'.repeat(500_000) : undefined); ctx.finish('unreachable'); },
      { async *stream() {
        calls++;
        if (mode === 'body') writeFileSync(session.journal.path.replace(/\.jsonl$/, '.artifacts'), 'blocked directory');
        yield { type: 'result', ...result([{ type: 'text', text: '雪🙂'.repeat(50_000) }]) };
      } }, { initial: () => mode === 'cap' ? 's'.repeat(600_000) : null });
    session = h.session; const append = session.journal.append.bind(session.journal);
    child.mock.method(session.journal, 'append', (changes: readonly Change[]) => {
      const success = changes.some(change => change.id === 'workflow' && object(object(change.value).requests).q !== undefined);
      if (!success) return append(changes);
      const before = frozen(session);
      try { return append(changes); } catch (cause) { rejected++; assert.deepEqual(frozen(session), before); throw cause; }
    });
    assert.deepEqual(await (await session.submit('A', 'body')).wait(), { status: 'failed', code: mode === 'body' ? 'storage-failed' : 'record-too-large' });
    assert.equal(rejected, 1); assert.equal(calls, 1); assert.deepEqual(checkpoint(session).requests, {});
    assert.equal(Object.hasOwn(checkpoint(session), 'inputRef'), false);
    for (const [id, value] of session.journal.records) {
      if (id.startsWith('request:')) assert.equal(object(value).result, undefined);
      if (id.startsWith('attempt:')) { assert.notEqual(object(value).status, 'succeeded'); assert.equal(object(value).responseRef, undefined); }
    }
  });
});

test('success clock reentry and overlapping keys merge latest checkpoints; helpers preserve legacy shape and reject explicit bad refs', async t => {
  await t.test('success timestamp saves before the latest cache merge', async child => {
    const original = clock(); let context: WorkflowContext; let hook: (() => void) | undefined;
    const previous = useClock({ ...original, now: () => { const action = hook; hook = undefined; action?.(); return original.now(); } });
    child.after(() => useClock(previous));
    const h = workspace(child, async (p, ctx) => { context = ctx; if (p.saved['1'] === undefined) await ctx.request('q', 'sample'); else ctx.finish('done'); },
      { async *stream() { hook = () => context.save({ from: 'success clock' }); yield { type: 'result', ...result() }; } });
    await complete(h.session); assertCache(h.session, 'q', result());
    assert.deepEqual(checkpoint(h.session).saved, { 1: { from: 'success clock' } }); assert.equal(checkpoint(h.session).revision, 2);
  });
  await t.test('reverse completion keeps both actual refs', async child => {
    const first = Promise.withResolvers<void>(); const second = Promise.withResolvers<void>(); let calls = 0;
    child.after(() => { first.resolve(); second.resolve(); });
    const h = workspace(child, async (_p, ctx) => {
      const a = ctx.request('a', 'sample'); const b = ctx.request('b', 'sample');
      second.resolve(); assert.equal(await b, 'sample-2'); first.resolve(); assert.equal(await a, 'sample-1'); ctx.finish('done');
    }, { async *stream() { const call = ++calls; await (call === 1 ? first.promise : second.promise); yield { type: 'result', text: `sample-${call}`, stop: 'stop' }; } });
    await complete(h.session); const a = assertCache(h.session, 'a', { text: 'sample-1', stop: 'stop' });
    const b = assertCache(h.session, 'b', { text: 'sample-2', stop: 'stop' }); assert.notEqual(a, b); assert.equal(checkpoint(h.session).revision, 2);
  });
  await t.test('pure cache representation preserves old callers and validates known explicit refs', () => {
    const base = initialRecord(null); const before = structuredClone(base);
    assert.deepEqual(withRequest(base, 'q', 'text').requests.q, { status: 'completed', text: 'text' });
    const cache = withRequest as (record: WorkflowRecord, key: string, text: string, responseRef?: unknown) => WorkflowRecord;
    assert.deepEqual(cache(base, 'q', 'text', 'actual').requests.q, { status: 'completed', text: 'text', responseRef: 'actual' });
    for (const responseRef of ['', null, 1, false, {}, []]) assert.throws(() => cache(base, 'q', 'text', responseRef), error('corrupt-session'));
    for (const responseRef of [undefined, '', null, 1, false, {}, []]) {
      assert.throws(() => checkedRecord({ ...base, requests: { q: { status: 'completed', text: 'text', responseRef } } }), error('corrupt-session'));
    }
    assert.deepEqual(base, before);
  });
});
