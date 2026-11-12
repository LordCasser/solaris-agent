/** Explicit ctx.save projects its prospective checkpoint at the original qualified append. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { WorkflowChannelInput, WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { ProviderProtocol } from '../src/llm/types.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { PendingProtocol, PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { WorkflowInvocation } from '../src/core/execution/workflow/context.js';

type Kind = 'workflow' | 'loop';
const execute = { configurations: {
  ask: { model: 'prov/text', instructions: 'Ask.' },
  probe: { model: 'prov/text', instructions: 'Probe.', end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] } },
} };
const code = (expected: string, status?: number) => (value: unknown) => value instanceof ServiceError && value.code === expected && (status === undefined || value.status === status);
class ManualClock implements Clock {
  time = Date.parse('2026-01-01T00:00:00.000Z');
  hook: (() => void) | undefined;
  timers: { at: number; callback: () => void; cancelled: boolean }[] = [];
  now() { const hook = this.hook; this.hook = undefined; hook?.(); return new Date(this.time).toISOString(); }
  callLater(ms: number, callback: () => void): Timer {
    const timer = { at: this.time + ms, callback, cancelled: false }; this.timers.push(timer);
    return { cancel: () => { timer.cancelled = true; } };
  }
  next() {
    this.time += 1000;
    const due = this.timers.filter(item => !item.cancelled && item.at <= this.time);
    assert.equal(due.length, 1); due[0]!.cancelled = true; due[0]!.callback();
  }
}
function workspace(t: TestContext, kind: Kind, extra: Partial<WorkflowChannelInput>, protocol: ProviderProtocol = new ScriptedProtocol([]), authorize: Authorize = () => true) {
  const fake = new ManualClock(); const previous = useClock(fake);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-progress-save-')); const sessionId = randomUUID();
  const input: WorkflowChannelInput = { name: 'flow', version: '1', execute, initial: content => ({ content }), advance: () => undefined, ...extra };
  const channel = kind === 'workflow' ? defineWorkflowChannel(input) : defineLoopChannel({ ...input, intervalMs: 1000, limits: { timeoutMs: 10000 } });
  const servers: ReturnType<typeof createAgentServer>[] = [];
  const open = () => {
    const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], protocol, authorize, resolveCredential: () => 'secret' }) as AgentServer; servers.push(server);
    return { server, session: server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL }) };
  };
  t.after(async () => { for (const server of servers) await server.close(); useClock(previous); rmSync(dataDir, { recursive: true, force: true }); });
  return { ...open(), open, fake };
}
function checkpoint(session: Session) { assert.ok(session.workflow); return session.workflow.record(); }
function snapshot(session: Session) {
  return { bytes: readFileSync(session.journal.path), seq: session.journal.seq, checkpoint: structuredClone(checkpoint(session)),
    records: structuredClone([...session.journal.records]), inputs: structuredClone([...session.inputs]), schedule: structuredClone(session.loop?.record) };
}
async function bounded<T>(promise: Promise<T>): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try { return await Promise.race([promise, new Promise<never>((_, reject) => { timer = setTimeout(() => reject(new Error('save test exceeded 3 seconds')), 3000); })]); }
  finally { clearTimeout(timer); }
}
async function complete(session: Session) { const submission = await session.submit('r1', 'body'); assert.equal((await bounded(submission.wait())).status, 'completed'); await bounded(session.whenIdle()); }

for (const kind of ['workflow', 'loop'] as const) {
  test(`${kind} each save projects prospective saved plus cached requests and candidates in its checkpoint batch`, async t => {
    let session: Session; let checked = 0; let executes = 0;
    const seen: WorkflowProgress[] = []; const outputs: { saved: Record<string, unknown> }[] = [];
    const protocol = new ScriptedProtocol([{ text: 'cached' }, { toolCalls: [{ id: 'end', name: 'end', arguments: '{"answer":"candidate"}' }] }]);
    const h = workspace(t, kind, {
      progress: value => {
        assert.equal('progress' in value, false); seen.push(structuredClone(value));
        const output = { saved: structuredClone(value.saved) }; outputs.push(output);
        (value.state as { content: string }).content = 'mutated'; value.saved.host = true;
        return output;
      },
      advance: async (value, ctx) => {
        assert.equal('progress' in value, false); assert.deepEqual(value.state, { content: 'body' });
        if (value.saved['1'] === undefined) {
          await ctx.request('direct', 'ask', 'go'); await ctx.investigate('scan', 'probe', 'go');
          assert.equal(seen.length, 1, 'request and candidate transitions do not project');
        }
        const phase = Object.keys(value.saved).length + 1;
        const before = executes; ctx.save({ phase }); assert.equal(executes - before, 1, 'save retains one execute authorization');
        assert.deepEqual(checkpoint(session).progress, { saved: checkpoint(session).saved });
        outputs.at(-1)!.saved.host = 'later mutation'; assert.equal('host' in (checkpoint(session).progress as { saved: object }).saved, false);
        checked++; if (phase === 2) ctx.finish('done');
      },
    }, protocol, access => { if (access.action === 'execute') executes++; return true; });
    session = h.session; await complete(session);
    assert.equal(checked, 2); assert.deepEqual(seen.map(value => Object.keys(value.saved).length), [0, 1, 2]);
    for (const value of seen.slice(1)) {
      assert.equal((value.requests.direct as { text: string }).text, 'cached');
      assert.deepEqual((value.investigations.scan as { candidate: unknown }).candidate, { answer: 'candidate' });
    }
    const saves = session.journal.versions('workflow').filter(row => Object.keys((row.value as { saved: object }).saved).length > 0);
    assert.equal(saves.length, 2);
    const rows = readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as { seq: number; changes: { id: string; value: Record<string, unknown> }[] });
    for (const saved of saves) {
      const row = rows.find(row => row.seq === saved.commitSeq)!;
      const record = row.changes.find(change => change.id === 'workflow')!.value;
      assert.deepEqual(record.progress, { saved: record.saved });
      if (kind === 'workflow') assert.ok(row.changes.some(change => change.id.startsWith('point:') && change.value.kind === 'workflow-checkpoint'));
    }
    assert.deepEqual(session.findInput('r1')!.progress.details, { saved: { 1: { phase: 1 }, 2: { phase: 2 } } });
    assert.deepEqual(session.listInputs().items[0]!.progress, session.findInput('r1')!.progress);
    assert.equal(seen.length, 3, 'finish and reads retain last details');
  });

  for (const details of [null, false, 0]) {
    test(`${kind} saved ${String(details)} replaces initial details by key presence`, async t => {
      let calls = 0; let checked = false;
      const h = workspace(t, kind, { progress: value => { calls++; return value.saved['1'] === undefined ? 'initial' : details; },
        advance: async (_value, ctx) => { await Promise.resolve(); ctx.save('saved'); checked = true; ctx.finish('done'); } });
      await complete(h.session); assert.equal(checked, true); assert.equal(calls, 2);
      assert.equal(Object.hasOwn(checkpoint(h.session), 'progress'), true);
      assert.equal(h.session.findInput('r1')!.progress.details, details);
    });
  }

  for (const boundary of ['callback', 'result getter', 'final clock'] as const) {
    if (boundary === 'final clock' && kind !== 'loop') continue;
    test(`${kind} nested save at ${boundary} wins and stale outer neither retries nor adopts`, async t => {
      let session: Session; let context: WorkflowContext; let committed: ReturnType<typeof snapshot>; let checked = false;
      const seen: unknown[] = [];
      const inner = () => { context.save('inner'); committed = snapshot(session); };
      const h = workspace(t, kind, { progress: value => {
        seen.push(structuredClone(value.saved));
        if (value.saved['1'] === 'outer') {
          if (boundary === 'callback') inner();
          if (boundary === 'result getter') return { get details() { inner(); return 'outer'; } };
          if (boundary === 'final clock') h.fake.hook = inner;
        }
        return value.saved;
      }, advance: async (_value, ctx) => {
        await Promise.resolve(); context = ctx;
        assert.throws(() => ctx.save('outer'), code('invalid-workflow-call'));
        assert.deepEqual(snapshot(session), committed!); assert.equal((ctx as WorkflowInvocation).changed, true, 'only inner save marks changed');
        assert.deepEqual(checkpoint(session).saved, { 1: 'inner' });
        assert.deepEqual(checkpoint(session).progress, { 1: 'inner' });
        checked = true; ctx.finish('done');
      } });
      session = h.session; await complete(session); assert.equal(checked, true);
      assert.deepEqual(seen, [{}, { 1: 'outer' }, { 1: 'inner' }]); assert.equal(session.journal.versions('workflow').length, 2);
    });
  }

  test(`${kind} invalid progress and real 1MiB rejection leave no half revision and retry same saved position`, async t => {
    let session: Session; let checked = false; let mode = 'initial'; let calls = 0;
    const declared = new ServiceError('host-declared', 409);
    const h = workspace(t, kind, { progress: value => {
      calls++; if (Object.keys(value.saved).length === 0) return 'initial';
      if (mode === 'undefined') return undefined;
      if (mode === 'nan') return { nested: [NaN] };
      if (mode === 'promise') return Promise.reject(new Error('must consume'));
      if (mode === 'thenable') return { then() { assert.fail('must not invoke then'); } };
      if (mode === 'exception') throw new Error('host');
      if (mode === 'service') throw declared;
      if (mode === 'large') return 'x'.repeat(1024 * 1024);
      return false;
    }, advance: async (_value, ctx) => {
      await Promise.resolve();
      const before = snapshot(session);
      for (const next of ['undefined', 'nan', 'promise', 'thenable', 'exception', 'service', 'large']) {
        mode = next;
        assert.throws(() => ctx.save('discarded'), next === 'service' ? value => value === declared : code(next === 'large' ? 'record-too-large' : 'invalid-progress', next === 'large' ? 413 : 400));
        assert.deepEqual(snapshot(session), before); assert.equal((ctx as WorkflowInvocation).changed, false);
      }
      mode = 'small'; ctx.save('kept');
      assert.deepEqual(checkpoint(session).saved, { 1: 'kept' }); assert.equal(checkpoint(session).progress, false);
      checked = true; ctx.finish('done');
    } });
    session = h.session; await complete(session); assert.equal(checked, true); assert.equal(calls, 9);
    assert.equal(session.journal.versions('workflow').length, 2);
    await new Promise(resolve => setImmediate(resolve));
  });
}

test('pending direct request and attempt batches do not invalidate a save basis', async t => {
  const protocol = new PendingProtocol(); t.after(() => protocol.release());
  let context: WorkflowContext; let pending: Promise<string>; let session: Session; let checked = false;
  const h = workspace(t, 'workflow', { progress: value => {
    if (value.saved['1'] !== undefined) pending = context.request('direct', 'ask', 'go');
    return value.saved;
  }, advance: async (_value, ctx) => {
    await Promise.resolve(); context = ctx;
    const before = session.journal.seq; ctx.save('saved');
    assert.ok(session.journal.seq > before + 1, 'real request and pending attempt have separate batches');
    assert.equal((ctx as WorkflowInvocation).changed, true); assert.deepEqual(checkpoint(session).saved, { 1: 'saved' });
    assert.deepEqual(checkpoint(session).progress, { 1: 'saved' });
    protocol.release(); await pending!; checked = true; ctx.finish('done');
  } }, protocol);
  session = h.session; await complete(session); assert.equal(checked, true);
});

for (const boundary of ['callback', 'final clock'] as const) {
for (const action of ['finish', 'cancel', 'close', 'investigation', 'deadline'] as const) {
  test(`progress ${boundary} ${action} prevents the stale outer save without changed or adoption`, async t => {
    const protocol = new PendingProtocol(); t.after(() => protocol.release());
    const investigationProtocol: ProviderProtocol = { async *stream(request, signal) {
      for await (const _event of protocol.stream(request, signal)) yield { type: 'result', text: '', stop: 'tools', toolCalls: [{ id: 'end', name: 'end', arguments: '{"answer":"done"}' }] };
    } };
    let session: Session; let context: WorkflowContext; let committed: ReturnType<typeof snapshot>; let pending: Promise<unknown> | undefined; let checked = false;
    const h = workspace(t, boundary === 'final clock' || action === 'deadline' ? 'loop' : 'workflow', { progress: value => {
      if (value.saved['1'] !== undefined) {
        const act = () => {
          if (action === 'finish') context.finish('inner completion');
          if (action === 'cancel') pending = session.cancel();
          if (action === 'close') pending = h.server.close();
          if (action === 'investigation') pending = context.investigate('late', 'probe', 'go');
          if (action === 'deadline') h.fake.time += 20000;
          committed = snapshot(session);
        };
        if (boundary === 'final clock') h.fake.hook = act;
        else act();
      }
      return 'initial';
    }, advance: async (_value, ctx) => {
      await Promise.resolve(); context = ctx;
      assert.throws(() => ctx.save('outer'), code(action === 'deadline' ? 'deadline' : 'invalid-workflow-call'));
      assert.deepEqual(snapshot(session), committed!); assert.equal((ctx as WorkflowInvocation).changed, action === 'finish');
      assert.deepEqual(checkpoint(session).saved, {}); assert.equal(checkpoint(session).progress, 'initial'); checked = true;
      if (action === 'investigation') { protocol.release(); await pending!.catch(() => undefined); ctx.finish('done'); }
    } }, investigationProtocol);
    session = h.session;
    const submission = await session.submit('r1', 'body'); await bounded(submission.join()); await pending;
    assert.equal(checked, true); assert.deepEqual(checkpoint(session).saved, {});
    if (action === 'finish') assert.deepEqual(await submission.wait(), { status: 'completed', output: 'inner completion' });
    if (action === 'cancel') assert.equal((await submission.wait()).status, 'cancelled');
  });
}
}

test('first save qualification clock merges a committed sibling before choosing the projection basis', async t => {
  let session: Session; let checked = false; const seen: unknown[] = [];
  const h = workspace(t, 'loop', { progress: value => { seen.push(structuredClone(value.saved)); return value.saved; },
    advance: async (_value, ctx) => {
      await Promise.resolve();
      // clone runs after initial admissible, immediately before the first final
      // qualifier. Its clock commits inner; outer must then use that new basis.
      ctx.save({ toJSON() { h.fake.hook = () => ctx.save('inner'); return 'outer'; } });
      assert.deepEqual(checkpoint(session).saved, { 1: 'inner', 2: 'outer' });
      assert.deepEqual(checkpoint(session).progress, { 1: 'inner', 2: 'outer' });
      checked = true; ctx.finish('done');
    } });
  session = h.session; await complete(session); assert.equal(checked, true);
  assert.deepEqual(seen, [{}, { 1: 'inner' }, { 1: 'inner', 2: 'outer' }]);
});

test('loop old find/list retain each round saved details', async t => {
  const seen: unknown[] = [];
  const h = workspace(t, 'loop', { progress: value => { seen.push([value.round, Object.keys(value.saved).length]); return { round: value.round, count: Object.keys(value.saved).length }; },
    advance: (_value, ctx) => { ctx.save('saved'); ctx.finish('done'); } });
  await complete(h.session); const first = h.session.listInputs();
  h.fake.next(); await bounded(h.session.whenIdle());
  assert.deepEqual(seen, [[1, 0], [1, 1], [2, 0], [2, 1]]);
  assert.deepEqual(h.session.findInput('r1')!.progress.details, { round: 1, count: 1 });
  assert.deepEqual(h.session.listInputs().items.map(value => value.progress.details), [{ round: 1, count: 1 }, { round: 2, count: 1 }]);
  assert.deepEqual(first.items[0]!.progress.details, { round: 1, count: 1 });
});

test('continuation and cold recovery inherit saved details and only a new legal save reprojects', async t => {
  let calls = 0; let stage: 'original' | 'park' | 'resume' = 'original';
  const entered = Promise.withResolvers<void>(); const held = Promise.withResolvers<void>(); t.after(() => held.resolve());
  let oldContext: WorkflowContext; const scopes: unknown[] = [];
  const h = workspace(t, 'workflow', { progress: value => { calls++; scopes.push((value as unknown as { scope?: string }).scope); return { count: Object.keys(value.saved).length }; },
    advance: async (value, ctx) => {
      assert.equal('progress' in value, false);
      if (stage === 'park') { oldContext = ctx; entered.resolve(); await held.promise; return; }
      if (stage === 'original') { ctx.save('first'); ctx.finish('done'); }
      else { ctx.save('resumed'); ctx.finish('recovered'); }
    } });
  await complete(h.session); assert.equal(calls, 2);
  const page = h.session.safePoints(); const point = page.items.find(item => item.kind === 'workflow-checkpoint')!;
  const branch = h.session.rewind({ operationId: 'fork', pointId: point.pointId, expectedHead: page.branch! }).branch;
  stage = 'park'; await h.session.continueWorkflow('continued', { branchId: branch.branchId }); await entered.promise;
  assert.deepEqual(h.session.findInput('continued')!.progress.details, { count: 1 }); assert.equal(calls, 2);
  await h.server.close(); const cold = h.open(); const before = snapshot(cold.session);
  assert.deepEqual(cold.session.listInputs().items.at(-1)!.progress.details, { count: 1 });
  assert.deepEqual(cold.session.findInput('continued')!.progress.details, { count: 1 });
  assert.deepEqual(snapshot(cold.session), before); assert.equal(calls, 2);
  stage = 'resume'; assert.equal(cold.session.recover(), true); await bounded(cold.session.whenIdle());
  assert.equal(calls, 3); assert.equal(scopes.at(-1), checkpoint(cold.session).scope);
  assert.deepEqual(cold.session.findInput('continued')!.progress.details, { count: 2 });
  assert.deepEqual(cold.session.findInput('r1')!.progress.details, { count: 1 });
  assert.throws(() => oldContext.save('late'), code('invalid-workflow-call'));
});
