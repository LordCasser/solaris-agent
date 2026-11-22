/** Current checkpoint ownership follows the admitted input, never the cache origin. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { WorkflowChannelInput } from '../src/definitions/workflowChannel.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import { bindInput, callbackView, checkedRecord, initialRecord } from '../src/records/checkpoint.js';
import type { WorkflowRecord } from '../src/records/checkpoint.js';
import type { Authorize, Session } from '../src/session/session.js';
import { captureHistory } from '../src/session/history.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Row = { seq: number; changes: { id: string; value: Record<string, unknown> }[] };
const error = (code: string, status = 400) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;
const corrupt = error('corrupt-session', 503);
const turn = () => new Promise<void>(resolve => setImmediate(resolve));
function rows(session: Session): Row[] {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row);
}
function checkpoint(session: Session) { return checkedRecord(session.journal.records.get('workflow')); }
function legacyCache(data: Row[], inputRef?: string): void {
  const requestText = new Map<string, string>();
  for (const row of data) for (const change of row.changes) {
    if (!change.id.startsWith('request:') || typeof change.value !== 'object' || change.value === null) continue;
    const request = change.value as { result?: { blocks?: { type: string; text: string }[] } };
    const blocks = request.result?.blocks;
    if (blocks !== undefined) requestText.set(change.id.slice('request:'.length), blocks.filter(block => block.type === 'text').map(block => block.text).join(''));
  }
  for (const row of data) for (const change of row.changes) {
    if (change.id !== 'workflow' || typeof change.value !== 'object' || change.value === null) continue;
    const workflow = change.value as { inputRef?: string; requests?: Record<string, { responseRef?: string; text?: string }> };
    if (inputRef === undefined) delete workflow.inputRef; else workflow.inputRef = inputRef;
    for (const entry of Object.values(workflow.requests ?? {})) {
      if (entry.responseRef === undefined) continue;
      const text = requestText.get(entry.responseRef);
      assert.notEqual(text, undefined, `canonical response ${entry.responseRef} is present`);
      entry.text = text;
      delete entry.responseRef;
    }
  }
}
function snapshot(session: Session) {
  return { bytes: readFileSync(session.journal.path), seq: session.journal.seq, records: structuredClone([...session.journal.records]), inputs: structuredClone([...session.inputs]), submissions: [...session.submissions] };
}
function fork(session: Session, pointId: string) {
  const page = session.safePoints();
  return session.rewind({ operationId: randomUUID(), pointId, expectedHead: page.branch! }).branch;
}
function workspace(t: TestContext, advance: WorkflowChannelInput['advance'], options: {
  kind?: 'loop'; progress?: WorkflowChannelInput['progress']; initial?: WorkflowChannelInput['initial']; protocol?: ProviderProtocol; authorize?: Authorize;
  contextTokens?: number;
} = {}) {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-checkpoint-owner-'));
  const declaration: WorkflowChannelInput = { name: 'flow', version: '1', initial: options.initial ?? (content => ({ content })), advance,
    ...(options.progress === undefined ? {} : { progress: options.progress }),
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Answer.' } } } };
  const channel = options.kind === 'loop' ? defineLoopChannel({ ...declaration, intervalMs: 1000 }) : defineWorkflowChannel(declaration);
  const protocol = options.protocol ?? new ScriptedProtocol([{ text: 'first' }, { text: 'later' }, { text: 'branch' }]);
  const contextTokens = options.contextTokens;
  const provider = contextTokens === undefined ? PROVIDER : { ...PROVIDER, models: [{ ...PROVIDER.models[0], contextTokens }] };
  const servers: ReturnType<typeof createAgentServer>[] = [];
  const sessionId = randomUUID();
  const open = () => {
    const server = createAgentServer({ dataDir, channels: [channel], providers: [provider], protocol, authorize: options.authorize ?? (() => true), resolveCredential: () => 'secret' }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL }) };
  };
  t.after(async () => { for (const server of servers) await server.close(); rmSync(dataDir, { recursive: true, force: true }); });
  return { ...open(), async reopen(transform?: (rows: Row[]) => void, beforeOpen?: (bytes: Buffer) => void) {
    await servers.at(-1)!.close();
    if (transform !== undefined) {
      const path = join(dataDir, 'flow', `${sessionId}.jsonl`);
      const data = readFileSync(path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as Row);
      transform(data);
      writeFileSync(path, data.map(row => JSON.stringify(row)).join('\n') + '\n');
    }
    const path = join(dataDir, 'flow', `${sessionId}.jsonl`);
    beforeOpen?.(readFileSync(path));
    const server = createAgentServer({ dataDir, channels: [channel], providers: [provider], protocol, authorize: options.authorize ?? (() => true), resolveCredential: () => 'secret' }) as AgentServer;
    servers.push(server);
    try {
      return { server, session: server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL }) };
    } catch (cause) {
      servers.splice(servers.indexOf(server), 1);
      await server.close();
      throw cause;
    }
  } };
}
async function complete(session: Session, id = 'A', content = 'body') {
  const submission = await session.submit(id, content);
  assert.equal((await submission.wait()).status, 'completed');
  await session.whenIdle();
  return submission;
}
class ManualClock implements Clock {
  time = Date.parse('2026-01-01T00:00:00.000Z');
  timers: { at: number; callback: () => void; cancelled: boolean }[] = [];
  callback?: () => void;
  now() { const callback = this.callback; this.callback = undefined; callback?.(); return new Date(this.time).toISOString(); }
  callLater(ms: number, callback: () => void): Timer {
    const timer = { at: this.time + ms, callback, cancelled: false }; this.timers.push(timer);
    return { cancel: () => { timer.cancelled = true; } };
  }
  fire() {
    this.time += 1000;
    const due = this.timers.filter(timer => !timer.cancelled && timer.at <= this.time);
    assert.equal(due.length, 1); due[0]!.cancelled = true; due[0]!.callback();
  }
}
function clock(t: TestContext) { const fake = new ManualClock(); const previous = useClock(fake); t.after(() => useClock(previous)); return fake; }

test('pure binding preserves the entire detached record and distinguishes normal from continuation', () => {
  const record = { ...initialRecord({ nested: [1] }, 2, { source: 'schedule', scheduledAt: 'fixed' }),
    saved: { 1: { nested: [2] } }, requests: { q: { status: 'completed' as const, text: 'original', metadata: { kept: [3] } } },
    investigations: { q: { conversationKey: 'old', status: 'completed' as const, candidate: { value: [4] } } },
    revision: 7, scope: randomUUID(), progress: { private: [5] }, metadata: { extra: [6] } };
  const before = structuredClone(record);
  const bound = bindInput(record, 'A');
  assert.deepEqual(bound, { ...record, inputRef: 'A' });
  assert.deepEqual(bindInput(bound, 'A', undefined), bound);
  const continued = bindInput(bound, 'B', 'A');
  assert.deepEqual(continued, { ...bound, inputRef: 'B' });
  assert.deepEqual(bindInput(record, 'B', 'A'), record, 'legacy continuation does not stamp');
  (continued.state as { nested: number[] }).nested.push(9);
  (continued.saved['1'] as { nested: number[] }).nested.push(9);
  continued.requests.q.text = 'mutated';
  (continued.progress as { private: number[] }).private.push(9);
  assert.deepEqual(record, before);
  assert.deepEqual(bound, { ...before, inputRef: 'A' });
  const { progress: _progress, ...publicCopy } = bound;
  assert.deepEqual(callbackView(bound), publicCopy);
  assert.throws(() => bindInput(bound, 'B'), corrupt);
  assert.throws(() => bindInput(bound, 'C', 'wrong-source'), corrupt);
});

test('known bad own inputRef values are corruption; missing is valid', () => {
  const legacy = initialRecord(null);
  assert.equal(checkedRecord(legacy), legacy);
  for (const inputRef of [undefined, null, '', 0, 1, false, true, [], {}, ['A']]) {
    const value = { ...legacy, inputRef };
    assert.throws(() => checkedRecord(value), corrupt);
    assert.throws(() => bindInput(value as WorkflowRecord, 'A'), corrupt);
  }
  for (const id of ['', null, 1, false] as unknown as string[]) {
    assert.throws(() => bindInput(legacy, id), corrupt);
    assert.throws(() => bindInput(legacy, 'B', id), corrupt);
  }
});

test('real direct cache binds once in its success batch, save/finish preserve it and cold reads do not append', async t => {
  let projections = 0;
  const protocol = new ScriptedProtocol([{ text: 'first' }]);
  let session: Session;
  const h = workspace(t, async (progress, ctx) => {
    if (progress.saved['1'] === undefined) {
      assert.equal(await ctx.request('q', 'ask'), 'first');
      const before = snapshot(session);
      assert.equal(await ctx.request('q', 'ask', 'ignored'), 'first');
      assert.deepEqual(snapshot(session), before);
      ctx.save({ kept: true });
    } else ctx.finish('done');
  }, { progress: () => { projections++; return { kept: true }; }, protocol });
  session = h.session;
  await complete(session);
  const versions = session.journal.versions('workflow');
  assert.equal(Object.hasOwn(versions[0]!.value as object, 'inputRef'), false);
  assert.deepEqual(versions.map(row => (row.value as WorkflowRecord).revision), [0, 1, 2]);
  assert.deepEqual(versions.slice(1).map(row => (row.value as WorkflowRecord).inputRef), ['A', 'A']);
  const adopted = rows(session).filter(row => row.changes.some(change => change.id.startsWith('attempt:') && change.value.status === 'succeeded'));
  assert.equal(adopted.length, 1);
  assert.equal(adopted[0]!.changes.filter(change => change.id === 'workflow' && change.value.inputRef === 'A').length, 1);
  assert.ok(adopted[0]!.changes.some(change => change.id.startsWith('request:') && change.value.result !== undefined));
  assert.equal(projections, 2);
  const warm = snapshot(session);
  const cold = (await h.reopen()).session;
  assert.equal(checkpoint(cold).inputRef, 'A');
  const before = snapshot(cold);
  assert.equal((await (await cold.submit('A', 'ignored')).wait()).status, 'completed');
  cold.findInput('A'); cold.listInputs();
  assert.deepEqual(snapshot(cold), before);
  assert.deepEqual(before.bytes, warm.bytes);
  assert.equal(protocol.calls, 1); assert.equal(projections, 2);
});

test('loop initial and second scheduled round start empty and stamp their own canonical ids', async t => {
  const fake = clock(t);
  const seen: unknown[] = [];
  const h = workspace(t, async (progress, ctx) => {
    seen.push(structuredClone(progress));
    assert.deepEqual(progress.requests, {}); assert.deepEqual(progress.investigations, {});
    assert.equal('inputRef' in progress, false);
    await ctx.request('q', 'ask'); ctx.finish(progress.round);
  }, { kind: 'loop' });
  await complete(h.session, 'external');
  fake.fire(); await h.session.whenIdle();
  const ids = [...h.session.inputs.keys()]; assert.equal(ids.length, 2);
  const versions = h.session.journal.versions('workflow').map(row => checkedRecord(row.value));
  assert.deepEqual(versions.map(value => [value.round, value.revision, value.inputRef]), [[1, 0, undefined], [1, 1, ids[0]], [2, 0, undefined], [2, 1, ids[1]]]);
  assert.equal(seen.length, 2);
});

test('rewind selects A3 rather than A4; B then C rebind selected owners without changing inherited entries', async t => {
  let mode: 'A' | 'B' | 'C' = 'A';
  const protocol = new ScriptedProtocol([{ text: 'first' }, { text: 'A4 only' }, { text: 'B own' }]);
  const h = workspace(t, async (progress, ctx) => {
    assert.equal(await ctx.request('q', 'ask'), 'first');
    if (progress.saved['1'] === undefined) ctx.save('A3');
    else if (mode === 'A') { await ctx.request('later', 'ask'); ctx.finish('A4'); }
    else if (progress.saved['2'] === undefined) {
      assert.equal(progress.requests.later, undefined, 'later A4 cache cannot leak across old head');
      assert.equal(await ctx.request('later', 'ask'), 'B own'); ctx.save('B checkpoint');
    } else { assert.equal(await ctx.request('later', 'ask'), 'B own'); ctx.finish(mode); }
  }, { protocol });
  await complete(h.session);
  const point = h.session.safePoints().items.find(item => item.kind === 'workflow-checkpoint')!;
  const branch = fork(h.session, point.pointId);
  const source = structuredClone(checkedRecord(captureHistory(h.session, { branchId: branch.branchId, head: branch.head }).records.get('workflow')));
  assert.equal(source.inputRef, 'A'); assert.equal(source.requests.later, undefined);
  mode = 'B';
  assert.equal((await (await h.session.continueWorkflow('B', { branchId: branch.branchId })).wait()).status, 'completed');
  await h.session.whenIdle();
  const admission = rows(h.session).find(row => row.changes.some(change => change.id === 'input:B' && change.value.status === 'accepted'))!;
  const staged = checkedRecord(h.session.journal.snapshot({ untilSeq: admission.seq }).get('workflow'));
  const plain = { ...staged };
  delete plain.scope;
  assert.deepEqual(plain, { ...source, inputRef: 'B' });
  const physical = admission.changes.find(change => change.id === 'workflow')!.value;
  const physicalRequests = physical.requests as Record<string, unknown>;
  assert.deepEqual(physicalRequests.q, { status: 'completed', responseRef: staged.requests.q!.responseRef });
  assert.equal(Object.hasOwn(physicalRequests.q as object, 'text'), false);
  assert.deepEqual(checkedRecord(captureHistory(h.session, { branchId: branch.branchId, head: branch.head }).records.get('workflow')), source);
  const bPoint = h.session.safePoints().items.at(-1)!;
  const next = fork(h.session, bPoint.pointId);
  const b = structuredClone(checkedRecord(captureHistory(h.session, { branchId: next.branchId, head: next.head }).records.get('workflow')));
  mode = 'C';
  assert.equal((await (await h.session.continueWorkflow('C', { branchId: next.branchId })).wait()).status, 'completed');
  await h.session.whenIdle();
  assert.equal(h.session.inputs.get('C')!.continuation!.requestId, 'B');
  const c = checkpoint(h.session);
  assert.equal(c.inputRef, 'C'); assert.deepEqual(c.requests, b.requests); assert.equal(c.revision, b.revision);
  assert.equal(protocol.calls, 3);
});

test('cold legacy cache and explicit continuation keep inputRef absent without new sampling', async t => {
  let continuing = false;
  const protocol = new ScriptedProtocol([{ text: 'first' }]);
  const h = workspace(t, async (progress, ctx) => {
    assert.equal(await ctx.request('q', 'ask'), 'first');
    if (progress.saved['1'] === undefined) ctx.save('checkpoint'); else ctx.finish(continuing ? 'B' : 'A');
  }, { protocol });
  await complete(h.session);
  const cold = (await h.reopen(data => legacyCache(data))).session;
  assert.equal(Object.hasOwn(checkpoint(cold), 'inputRef'), false);
  const point = cold.safePoints().items.find(item => item.kind === 'workflow-checkpoint')!;
  const branch = fork(cold, point.pointId); continuing = true;
  const before = cold.journal.versions('workflow').length;
  assert.equal((await (await cold.continueWorkflow('B', { branchId: branch.branchId })).wait()).status, 'completed');
  await cold.whenIdle();
  assert.equal(cold.journal.versions('workflow').length, before + 1, 'only original continuation staging appends a checkpoint');
  assert.equal(Object.hasOwn(checkpoint(cold), 'inputRef'), false);
  assert.equal(protocol.calls, 1);
});

test('continuation refusal, reentry and real Journal rejection never publish a ghost owner', async t => {
  for (const decision of [false, null, undefined]) await t.test(`current read ${String(decision)}`, async t => {
    let armed = false;
    const h = workspace(t, async (p, ctx) => { await ctx.request('q', 'ask'); if (p.saved['1'] === undefined) ctx.save('ready'); else ctx.finish('done'); },
      { authorize: access => armed && access.action === 'read' ? decision : true });
    await complete(h.session);
    const branch = fork(h.session, h.session.safePoints().items.find(item => item.kind === 'workflow-checkpoint')!.pointId);
    const before = snapshot(h.session); armed = true;
    await assert.rejects(h.session.continueWorkflow('B', { branchId: branch.branchId }), error(decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
    assert.deepEqual(snapshot(h.session), before);
  });
  await t.test('read reentry claims the branch', async t => {
    let reenter: (() => void) | undefined;
    const h = workspace(t, async (p, ctx) => { await ctx.request('q', 'ask'); if (p.saved['1'] === undefined) ctx.save('ready'); else ctx.finish('done'); },
      { authorize: access => { if (access.action === 'read') { const action = reenter; reenter = undefined; action?.(); } return true; } });
    await complete(h.session);
    const branch = fork(h.session, h.session.safePoints().items.find(item => item.kind === 'workflow-checkpoint')!.pointId);
    let winner: ReturnType<Session['continueWorkflow']> | undefined;
    reenter = () => { winner = h.session.continueWorkflow('winner', { branchId: branch.branchId }); };
    await assert.rejects(h.session.continueWorkflow('loser', { branchId: branch.branchId }), error('input-limit', 409));
    assert.equal((await (await winner!).wait()).status, 'completed'); await h.session.whenIdle();
    assert.equal(checkpoint(h.session).inputRef, 'winner');
    assert.equal(h.session.submissions.has('loser'), false);
    assert.ok(rows(h.session).every(row => row.changes.every(change => change.id !== 'input:loser' && change.value.inputRef !== 'loser')));
  });
  await t.test('explicit response owner mismatch fails cold open', async t => {
    const h = workspace(t, async (p, ctx) => { await ctx.request('q', 'ask'); if (p.saved['1'] === undefined) ctx.save('ready'); else ctx.finish('done'); });
    await complete(h.session);
    const path = h.session.journal.path;
    let coldBytes: Buffer | undefined;
    await assert.rejects(h.reopen(data => { for (const row of data) for (const change of row.changes) if (change.id === 'workflow' && change.value.inputRef !== undefined) change.value.inputRef = 'unrelated'; }, bytes => { coldBytes = bytes; }), corrupt);
    assert.ok(coldBytes);
    assert.deepEqual(readFileSync(path), coldBytes);
  });
  await t.test('legacy cache with wrong owner opens but continuation is rejected without writes', async t => {
    const h = workspace(t, async (p, ctx) => { await ctx.request('q', 'ask'); if (p.saved['1'] === undefined) ctx.save('ready'); else ctx.finish('done'); });
    await complete(h.session);
    const cold = (await h.reopen(data => legacyCache(data, 'unrelated'))).session;
    const branch = fork(cold, cold.safePoints().items.find(item => item.kind === 'workflow-checkpoint')!.pointId);
    const before = snapshot(cold);
    await assert.rejects(cold.continueWorkflow('B', { branchId: branch.branchId }), corrupt);
    assert.deepEqual(snapshot(cold), before);
  });
  await t.test('oversized non-body direct success batch', async t => {
    const h = workspace(t, async (_p, ctx) => { await ctx.request('q', 'ask', 'm'.repeat(500_000)); ctx.finish('unreachable'); },
      { initial: () => 's'.repeat(600_000), protocol: new ScriptedProtocol([{ text: 'x'.repeat(600_000) }]), contextTokens: 200_000 });
    const result = await (await h.session.submit('A', 'body')).wait();
    assert.deepEqual(result, { status: 'failed', code: 'record-too-large' });
    assert.equal(Object.hasOwn(checkpoint(h.session), 'inputRef'), false);
    assert.deepEqual(checkpoint(h.session).requests, {});
    assert.ok(rows(h.session).every(row => row.changes.every(change => change.id !== 'workflow' || change.value.inputRef === undefined)));
  });
  await t.test('oversized continuation batch', async t => {
    const h = workspace(t, async (p, ctx) => { await ctx.request('q', 'ask'); if (p.saved['1'] === undefined) ctx.save('s'.repeat(540_000)); else ctx.finish('done'); }, { initial: () => null });
    await complete(h.session, 'A', 'c'.repeat(540_000));
    const branch = fork(h.session, h.session.safePoints().items.find(item => item.kind === 'workflow-checkpoint')!.pointId);
    const before = snapshot(h.session);
    for (let i = 0; i < 2; i++) {
      await assert.rejects(h.session.continueWorkflow('B', { branchId: branch.branchId }), error('record-too-large', 413));
      assert.deepEqual(snapshot(h.session), before);
    }
    assert.equal(checkpoint(h.session).inputRef, 'A');
  });
});

test('late cancel, close and closed invocation cannot stamp owner or cache or append an extra batch', async t => {
  for (const mode of ['cancel', 'close', 'invocation'] as const) await t.test(mode, async t => {
    const entered = Promise.withResolvers<void>(); const release = Promise.withResolvers<void>();
    const phaseTwo = Promise.withResolvers<void>(); const finish = Promise.withResolvers<void>();
    t.after(() => { release.resolve(); finish.resolve(); });
    let sample: Promise<string>;
    const h = workspace(t, async (p, ctx) => {
      if (p.saved['1'] === undefined) {
        sample = ctx.request('q', 'ask'); void sample.catch(() => undefined); await entered.promise;
        if (mode === 'invocation') ctx.save('next'); else await sample;
      } else { phaseTwo.resolve(); await finish.promise; ctx.finish('done'); }
    }, { protocol: { async *stream() { entered.resolve(); await release.promise; yield { type: 'result', text: 'late', stop: 'stop' }; } } });
    const submission = await h.session.submit('A', 'body'); await entered.promise;
    if (mode === 'cancel') await h.session.cancel();
    else if (mode === 'close') await h.server.close();
    else await phaseTwo.promise;
    const before = snapshot(h.session); release.resolve();
    await Promise.allSettled([sample!]); await turn();
    assert.deepEqual(snapshot(h.session), before);
    assert.equal(Object.hasOwn(checkpoint(h.session), 'inputRef'), false);
    assert.deepEqual(checkpoint(h.session).requests, {});
    if (mode === 'invocation') { finish.resolve(); assert.equal((await submission.wait()).status, 'completed'); }
  });
});

test('success timestamp reentry merges the latest saved checkpoint and business failures never stamp', async t => {
  await t.test('timestamp saves in original invocation', async t => {
    const fake = clock(t); let context: WorkflowContext; let projections = 0;
    const h = workspace(t, async (p, ctx) => {
      context = ctx;
      if (p.saved['1'] === undefined) { await ctx.request('q', 'ask'); }
      else ctx.finish('done');
    }, { progress: () => { projections++; return false; }, protocol: { async *stream() {
      fake.callback = () => context.save({ from: 'success clock' });
      yield { type: 'result', text: 'first', stop: 'stop' };
    } } });
    await complete(h.session);
    assert.deepEqual(checkpoint(h.session).saved, { 1: { from: 'success clock' } });
    assert.equal(checkpoint(h.session).inputRef, 'A'); assert.equal(checkpoint(h.session).revision, 2);
    assert.equal(projections, 2);
  });
  for (const stop of ['length', 'tools'] as const) await t.test(stop, async t => {
    const h = workspace(t, async (_p, ctx) => { await ctx.request('q', 'ask'); }, { protocol: { async *stream() { yield { type: 'result', text: 'invalid', stop }; } } });
    assert.deepEqual(await (await h.session.submit('A', 'body')).wait(), { status: 'failed', code: stop === 'length' ? 'truncated-output' : 'unexpected-tool-call' });
    assert.equal(Object.hasOwn(checkpoint(h.session), 'inputRef'), false); assert.deepEqual(checkpoint(h.session).requests, {});
    assert.ok(rows(h.session).some(row => row.changes.some(change => change.id.startsWith('attempt:') && change.value.status === 'succeeded')));
  });
});
