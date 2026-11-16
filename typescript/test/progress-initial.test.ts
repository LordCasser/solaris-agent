/** Initial business projections use the original public admission and checkpoint batch. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { createAgentServer, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowChannelInput, WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { Authorize, Session } from '../src/session/session.js';
import type { Submission } from '../src/session/submission.js';
import type { Clock, Timer } from '../src/util/time.js';
import { useClock } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';
import type { AgentServer } from '../src/server/agentServer.js';

type Kind = 'workflow' | 'loop';
const execute = { configurations: {
  ask: { model: 'prov/text', instructions: 'Ask.' },
  probe: { model: 'prov/text', instructions: 'Probe.', end: { type: 'object', properties: { answer: { type: 'string' } }, required: ['answer'] } },
} };
const error = (code: string, status = 400) => (value: unknown) => value instanceof ServiceError && value.code === code && value.status === status;

class ManualClock implements Clock {
  time = Date.parse('2026-01-01T00:00:00.000Z');
  timers: { at: number; callback: () => void; cancelled: boolean }[] = [];
  now() { return new Date(this.time).toISOString(); }
  callLater(ms: number, callback: () => void): Timer {
    const timer = { at: this.time + ms, callback, cancelled: false };
    this.timers.push(timer);
    return { cancel: () => { timer.cancelled = true; } };
  }
  next() {
    this.time += 1000;
    const due = this.timers.filter(timer => !timer.cancelled && timer.at <= this.time);
    assert.equal(due.length, 1);
    due[0]!.cancelled = true;
    return due[0]!.callback;
  }
}

function workspace(t: TestContext, kind: Kind, extra: Partial<WorkflowChannelInput> = {}, authorize: Authorize = () => true,
  protocol = new ScriptedProtocol([])) {
  const fake = new ManualClock();
  const previous = useClock(fake);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-progress-initial-'));
  const input: WorkflowChannelInput = { name: 'flow', version: '1', execute, initial: content => ({ content }), advance: (p, ctx) => ctx.finish(p.state), ...extra };
  const channel = kind === 'workflow' ? defineWorkflowChannel(input) : defineLoopChannel({ ...input, intervalMs: 1000 });
  const sessionId = randomUUID();
  const servers: ReturnType<typeof createAgentServer>[] = [];
  const open = () => {
    const server = createAgentServer({ dataDir, channels: [channel], providers: [PROVIDER], protocol, authorize, resolveCredential: () => 'secret' }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL }) };
  };
  t.after(async () => {
    for (const server of servers) await server.close();
    useClock(previous);
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { ...open(), open, fake };
}

function snapshot(session: Session) {
  // 片 4 hydrate：先翻转恢复窗口（一次公开读），再取与 dense 一致的逻辑记录。
  session.journal.snapshot();
  return { bytes: readFileSync(session.journal.path), seq: session.journal.seq,
    records: structuredClone([...session.journal.records]), inputs: structuredClone([...session.inputs]),
    submissions: [...session.submissions], schedule: structuredClone(session.loop?.record) };
}
function checkpoint(session: Session) { return session.journal.records.get('workflow') as Record<string, unknown>; }
function rows(session: Session) {
  return readFileSync(session.journal.path, 'utf8').trimEnd().split('\n').map(line => JSON.parse(line) as { seq: number; changes: { id: string; value: Record<string, unknown> }[] });
}
async function complete(session: Session, id = 'r1', content = 'body') {
  const submission = await session.submit(id, content);
  assert.equal((await submission.wait()).status, 'completed');
  await session.whenIdle();
  return submission;
}

for (const kind of ['workflow', 'loop'] as const) {
  for (const details of [null, false, 0, { nested: ['kept'] }]) {
    test(`${kind} initial projection ${JSON.stringify(details)} is detached and in the input batch`, async t => {
      let calls = 0;
      let projectionInput: WorkflowProgress | undefined;
      let advanceInput: WorkflowProgress | undefined;
      const returned = structuredClone(details);
      const h = workspace(t, kind, {
        progress: value => {
          calls++;
          projectionInput = structuredClone(value);
          assert.equal('progress' in value, false);
          (value.state as { content: string }).content = 'host mutation';
          value.saved.host = true;
          return returned;
        },
        advance: (value, ctx) => {
          advanceInput = structuredClone(value);
          assert.equal('progress' in value, false);
          ctx.finish(value.state);
        },
      });
      const submission = await complete(h.session);
      assert.deepEqual(projectionInput, advanceInput);
      assert.deepEqual(await submission.wait(), { status: 'completed', output: { content: 'body' } });
      const admission = rows(h.session).find(row => row.changes.some(change => change.id === 'input:r1'))!;
      const stored = admission.changes.find(change => change.id === 'workflow')!.value;
      assert.deepEqual(stored.progress, details);
      assert.equal('progress' in stored, true);
      assert.deepEqual(stored.saved, {});
      if (kind === 'loop') assert.ok(admission.changes.some(change => change.id === 'loop'));
      assert.equal(h.session.journal.versions('input:r1')[0]!.commitSeq, h.session.journal.versions('workflow')[0]!.commitSeq);
      if (typeof returned === 'object' && returned !== null) returned.nested.push('changed later');
      assert.deepEqual(h.session.findInput('r1')!.progress.details, details);
      assert.deepEqual(h.session.listInputs().items[0]!.progress.details, details);
      assert.equal(calls, 1);
    });
  }

  test(`${kind} without a declaration retains the checkpoint shape`, async t => {
    const { session } = workspace(t, kind);
    await complete(session);
    assert.equal('progress' in checkpoint(session), false);
    assert.equal('details' in session.findInput('r1')!.progress, false);
  });

  const invalid: [string, () => unknown][] = [
    ['undefined', () => undefined], ['function', () => () => undefined], ['symbol', () => Symbol('no')],
    ['bigint', () => 1n], ['NaN', () => NaN], ['Infinity', () => ({ nested: [Infinity] })],
    ['nested undefined', () => ({ invalid: undefined })], ['array hole', () => new Array(1)],
    ['date', () => new Date()], ['map', () => new Map()],
    ['cycle', () => { const value: unknown[] = []; value.push(value); return value; }],
    ['exception', () => { throw new Error('host failure'); }],
    ['promise', () => Promise.resolve('no')], ['rejected promise', () => Promise.reject(new Error('no'))],
    ['thenable', () => ({ then: () => { throw new Error('then must never run'); } })],
  ];
  for (const [label, progress] of invalid) {
    test(`${kind} invalid projection ${label} rejects with zero adoption`, async t => {
      let advances = 0;
      const { session } = workspace(t, kind, { progress, advance: () => { advances++; } });
      const before = snapshot(session);
      await assert.rejects(session.submit('r1', 'body'), error('invalid-progress'));
      assert.deepEqual(snapshot(session), before);
      assert.equal(advances, 0);
      await new Promise(resolve => setImmediate(resolve)); // also catches unhandled native rejection
    });
  }

  test(`${kind} preserves declared ServiceError and retries a real oversized journal rejection`, async t => {
    const declared = new ServiceError('host-declared', 409);
    let mode: 'error' | 'large' | 'small' = 'error';
    const { session } = workspace(t, kind, { progress: () => {
      if (mode === 'error') throw declared;
      return mode === 'large' ? 'x'.repeat(1024 * 1024) : 'small';
    } });
    const before = snapshot(session);
    await assert.rejects(session.submit('r1', 'body'), value => value === declared);
    assert.deepEqual(snapshot(session), before);
    mode = 'large';
    await assert.rejects(session.submit('r1', 'body'), error('record-too-large', 413));
    assert.deepEqual(snapshot(session), before);
    mode = 'small';
    await complete(session);
    assert.equal(session.findInput('r1')!.progress.details, 'small');
  });

  for (const decision of [true, false, null, undefined]) {
    test(`${kind} same-id progress reentry returns the inner submission under current read ${String(decision)}`, async t => {
      let session: Session;
      let inner: Promise<Submission>;
      let committed: ReturnType<typeof snapshot>;
      let reads = 0;
      const h = workspace(t, kind, { progress: value => {
        if ((value.state as { content: string }).content === 'outer') {
          inner = session.submit('same', 'fixed');
          committed = snapshot(session);
        }
        return value.state;
      } }, access => { if (access.action !== 'read') return true; reads++; return decision; });
      session = h.session;
      const outer = session.submit('same', 'outer');
      if (decision === true) assert.equal(await outer, await inner!);
      else await assert.rejects(outer, error(decision === false ? 'forbidden' : 'authorization-unavailable', decision === false ? 403 : 503));
      assert.equal(reads, 1);
      assert.deepEqual(snapshot(session), committed!);
      assert.equal(session.submissions.get('same'), await inner!);
      assert.deepEqual(await (await inner!).wait(), { status: 'completed', output: { content: 'fixed' } });
      assert.deepEqual(checkpoint(session).progress, { content: 'fixed' });
    });
  }

  test(`${kind} different-id progress reentry keeps only the inner admission`, async t => {
    let session: Session;
    let committed: ReturnType<typeof snapshot>;
    let inner: Promise<Submission>;
    let advances = 0;
    const h = workspace(t, kind, { progress: value => {
      if ((value.state as { content: string }).content === 'outer') {
        inner = session.submit('inner', 'fixed');
        committed = snapshot(session);
      }
      return value.state;
    }, advance: (value, ctx) => { advances++; ctx.finish(value.state); } });
    session = h.session;
    await assert.rejects(session.submit('outer', 'outer'), error('input-limit', 409));
    assert.deepEqual(snapshot(session), committed!);
    assert.deepEqual([...session.inputs.keys()], ['inner']);
    assert.equal((await (await inner!).wait()).status, 'completed');
    assert.equal(advances, 1);
  });
}

test('plain JSON containers preserve shared values and thenables are never invoked', async t => {
  let thens = 0;
  let mode: 'thenable' | 'json' = 'thenable';
  const shared = { value: [null, false, 0, '界'] };
  const returned = Object.assign(Object.create(null) as Record<string, unknown>, { a: shared, b: shared });
  const { session } = workspace(t, 'workflow', { progress: () => mode === 'json' ? returned : { then: () => { thens++; } } });
  const before = snapshot(session);
  await assert.rejects(session.submit('r1', 'body'), error('invalid-progress'));
  assert.equal(thens, 0);
  assert.deepEqual(snapshot(session), before);
  mode = 'json';
  await complete(session);
  shared.value.push('later');
  assert.deepEqual(session.findInput('r1')!.progress.details, { a: { value: [null, false, 0, '界'] }, b: { value: [null, false, 0, '界'] } });
});

test('loop reprojects every fresh round while old find/list retain their original details', async t => {
  const seen: WorkflowProgress[] = [];
  const h = workspace(t, 'loop', { progress: value => { seen.push(structuredClone(value)); return value.round === 1 ? null : false; },
    advance: (value, ctx) => { if (value.saved['1'] === undefined) ctx.save(value.round); else ctx.finish(value.round); } });
  await complete(h.session);
  const first = h.session.findInput('r1')!;
  h.fake.next()();
  await h.session.whenIdle();
  const nextId = [...h.session.inputs.keys()].find(id => id !== 'r1')!;
  assert.equal(h.session.findInput(nextId)!.progress.details, false);
  assert.equal(h.session.findInput('r1')!.progress.details, null);
  assert.deepEqual(h.session.listInputs().items.map(item => item.progress.details), [null, false]);
  assert.deepEqual(seen.map(value => [value.round, value.saved, value.requests, value.investigations, value.revision]), [[1, {}, {}, {}, 0], [1, { 1: 1 }, {}, {}, 1], [2, {}, {}, {}, 0], [2, { 1: 2 }, {}, {}, 1]]);
  assert.equal(first.progress.details, null);
  await h.server.close();
  const cold = h.open();
  assert.equal(cold.session.findInput('r1')!.progress.details, null);
  assert.equal(cold.session.findInput(nextId)!.progress.details, false);
  assert.equal(seen.length, 4, 'cold replay and reads never reproject');
});

test('request cache, investigation candidate and finish retain details; only initial and save project', async t => {
  let calls = 0;
  const protocol = new ScriptedProtocol([{ text: 'direct' }, { toolCalls: [{ id: 'end', name: 'end', arguments: '{"answer":"done"}' }] }]);
  const h = workspace(t, 'workflow', { progress: value => { calls++; return { phase: value.saved['1'] === undefined ? 'initial' : 'saved' }; },
    advance: async (value, ctx) => {
      if (value.saved['1'] === undefined) {
        assert.equal(await ctx.request('direct', 'ask', 'go'), 'direct');
        assert.equal(await ctx.request('direct', 'ask', 'ignored'), 'direct');
        assert.deepEqual(await ctx.investigate('probe', 'probe', 'go'), { answer: 'done' });
        assert.deepEqual(await ctx.investigate('probe', 'probe', 'ignored'), { answer: 'done' });
        ctx.save('saved');
      } else ctx.finish('done');
    } }, undefined, protocol);
  await complete(h.session);
  assert.equal(calls, 2, 'only initial and explicit save evaluate progress');
  assert.ok(h.session.journal.versions('workflow').length >= 4);
  for (const row of h.session.journal.versions('workflow')) {
    const record = row.value as Record<string, unknown>;
    assert.deepEqual(record.progress, { phase: (record.saved as Record<string, unknown>)['1'] === undefined ? 'initial' : 'saved' });
  }
  const page = h.session.safePoints();
  const point = page.items.find(item => item.kind === 'workflow-checkpoint')!;
  const branch = h.session.rewind({ operationId: 'fork', pointId: point.pointId, expectedHead: page.branch! }).branch;
  const continued = await h.session.continueWorkflow('continued', { branchId: branch.branchId });
  assert.equal((await continued.wait()).status, 'completed');
  await h.session.whenIdle();
  assert.equal(calls, 2);
  assert.deepEqual(h.session.findInput('continued')!.progress.details, { phase: 'saved' });
});

test('cold recovery retains details and callback copies retain continuation scope without private progress', async t => {
  let calls = 0;
  let resume = false;
  const entered = Promise.withResolvers<void>();
  const held = Promise.withResolvers<void>();
  t.after(() => held.resolve());
  const seen: WorkflowProgress[] = [];
  const h = workspace(t, 'workflow', { progress: () => { calls++; return false; }, advance: async (value, ctx) => {
    assert.equal('progress' in value, false);
    seen.push(structuredClone(value));
    if (value.saved['1'] === undefined) ctx.save('checkpoint');
    else if (!resume) { entered.resolve(); await held.promise; }
    else ctx.finish('recovered');
  } });
  await h.session.submit('r1', 'body');
  await entered.promise;
  await h.server.close();
  const cold = h.open();
  assert.equal(cold.session.findInput('r1')!.progress.details, false);
  const before = snapshot(cold.session);
  cold.session.listInputs();
  assert.deepEqual(snapshot(cold.session), before);
  assert.equal(calls, 2);
  resume = true;
  assert.equal(cold.session.recover(), true);
  await cold.session.whenIdle();
  assert.equal(cold.session.findInput('r1')!.status, 'completed');
  const page = cold.session.safePoints();
  const point = page.items.find(item => item.kind === 'workflow-checkpoint')!;
  const branch = cold.session.rewind({ operationId: 'fork', pointId: point.pointId, expectedHead: page.branch! }).branch;
  const continued = await cold.session.continueWorkflow('continued', { branchId: branch.branchId });
  assert.equal((await continued.wait()).status, 'completed');
  const scope = checkpoint(cold.session).scope;
  assert.equal(typeof scope, 'string');
  assert.equal((seen.at(-1) as unknown as { scope: string }).scope, scope);
  assert.deepEqual(cold.session.findInput('continued')!.progress.details, false);
  assert.equal(calls, 2);
});

test('progress nested completion and rewind reject outer against its captured branch with zero outer write', async t => {
  let session: Session;
  let committed: ReturnType<typeof snapshot>;
  let inner: Promise<Submission>;
  const h = workspace(t, 'workflow', { progress: value => {
    if ((value.state as { content: string }).content === 'outer') {
      inner = session.submit('inner', 'fixed');
      committed = snapshot(session);
    }
    return value.state;
  }, advance: (value, ctx) => {
    ctx.finish(value.state);
    // The nested binding finishes synchronously before its work is attached;
    // its real start point is now idle and can be rewound in the host callback.
    const page = session.safePoints();
    session.rewind({ operationId: 'fork', pointId: page.items[0]!.pointId, expectedHead: page.branch! });
  } });
  session = h.session;
  await assert.rejects(session.submit('outer', 'outer'), error('stale-branch', 409));
  assert.deepEqual(snapshot(session), committed!);
  assert.equal(session.inputs.has('outer'), false);
  assert.deepEqual(checkpoint(session).progress, { content: 'fixed' });
  assert.equal((await (await inner!).wait()).status, 'completed');
});

for (const mode of ['cancel', 'nested', 'nested-finished', 'close', 'throw'] as const) {
  test(`loop scheduled progress ${mode} cannot overwrite a callback's newer schedule`, async t => {
    let session: Session;
    let armed = false;
    let callback: () => void;
    let committed: ReturnType<typeof snapshot>;
    let pending: Promise<unknown> | undefined;
    let advances = 0;
    const held = Promise.withResolvers<void>();
    t.after(() => held.resolve());
    const h = workspace(t, 'loop', { progress: value => {
      if (value.round === 2 && armed) {
        armed = false;
        if (mode === 'cancel') pending = session.cancel(undefined, { scope: 'session' });
        if (mode === 'nested' || mode === 'nested-finished') callback();
        if (mode === 'close') pending = h.server.close();
        committed = snapshot(session);
        if (mode === 'throw') throw new Error('stage failed');
      }
      return { round: value.round };
    }, advance: async (value, ctx) => {
      advances++;
      if (mode === 'nested' && value.round === 2) await held.promise;
      ctx.finish(value.round);
    } });
    session = h.session;
    await complete(session);
    callback = h.fake.next(); armed = true;
    callback();
    if (mode === 'throw') {
      assert.equal(session.loop!.record!.blocked, 'invalid-progress');
      assert.equal(session.inputs.size, 1);
    } else {
      assert.deepEqual(snapshot(session), committed!);
      assert.equal(session.loop!.record!.blocked, undefined, 'outer catch cannot block the newer schedule');
      const nested = mode === 'nested' || mode === 'nested-finished';
      assert.equal(session.inputs.size, nested ? 2 : 1);
      assert.equal(advances, nested ? 2 : 1);
    }
    if (mode === 'cancel') assert.equal(typeof session.loop!.record!.stoppedAt, 'string');
    if (mode === 'nested') {
      assert.ok(session.loop!.record!.active);
      held.resolve(); await session.whenIdle();
    }
    await pending;
  });
}
