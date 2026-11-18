/** Workflow deadline declaration: admission, recovery, continuation, and configuration.

    The clock is injected. Every case enters through `createAgentServer` and
    `submit` / `continueWorkflow` / `recover`, never a hand-built input record. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { ConfigurationDeclaration } from '../src/definitions/configuration.js';
import type { WorkflowChannel, WorkflowChannelInput, WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

const START = '2026-01-01T10:00:00.000Z';
const PAST = '2026-01-01T10:00:02.000Z';

class FakeTimer implements Timer {
  cancelled = false;

  constructor(readonly at: string, readonly callback: () => void) {}

  cancel(): void {
    this.cancelled = true;
  }
}

/** One instant the test moves, plus timers it fires by hand. */
class FakeClock implements Clock {
  readonly armed: FakeTimer[] = [];
  private current = Date.parse(START);

  now(): string {
    return new Date(this.current).toISOString();
  }

  callLater(milliseconds: number, callback: () => void): Timer {
    const timer = new FakeTimer(new Date(this.current + Math.max(0, milliseconds)).toISOString(), callback);
    this.armed.push(timer);
    return timer;
  }

  at(instant: string): void {
    this.current = Date.parse(instant);
  }
}

type Advance = (progress: WorkflowProgress, context: WorkflowContext) => void | Promise<void>;

function install(t: TestContext): FakeClock {
  const clock = new FakeClock();
  const previous = useClock(clock);
  t.after(() => useClock(previous));
  return clock;
}

function flow(advance: Advance, extra: Partial<WorkflowChannelInput> = {}): WorkflowChannel {
  return defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: () => ({ n: 1 }),
    advance,
    ...extra,
  });
}

function open(t: TestContext, channel: WorkflowChannel, protocol: FakeProtocol): { server: AgentServer; session: Session; dataDir: string; close(): Promise<void> } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-workflow-deadline-'));
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  let closed = false;
  const close = async (): Promise<void> => {
    if (closed) return;
    closed = true;
    await server.close();
  };
  // Registered first so it runs after later `t.after` hooks have closed servers.
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  t.after(close);
  return { server, session, dataDir, close };
}

function reopen(t: TestContext, dataDir: string, sessionId: string, channel: WorkflowChannel, protocol: FakeProtocol): Session {
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol,
  }) as AgentServer;
  t.after(() => server.close());
  return server.createSession({ channel: 'flow', sessionId, principal: PRINCIPAL });
}

function admitted(session: Session, requestId = 'r1'): { acceptedAt: string; deadlineAt?: string; status: string; code?: string } {
  const record = session.inputs.get(requestId);
  assert.ok(record !== undefined);
  return record;
}

function isCode(error: unknown, code: string): boolean {
  assert.ok(error instanceof ServiceError);
  assert.equal(error.code, code);
  return true;
}

test('a declared timeout is stored at admission and a later phase does not run', async t => {
  const clock = install(t);
  const protocol = new FakeProtocol({ text: 'late' });
  let phases = 0;
  let seen = '';
  const { session } = open(t, flow(async (progress, ctx) => {
    phases += 1;
    if (progress.saved['1'] === undefined) {
      seen = admitted(session).deadlineAt ?? '';
      ctx.save({ phase: 1 });
      clock.at(PAST);
      return;
    }
    await ctx.request('k', 'ask', 'material');
    ctx.finish({ ok: true });
  }, { limits: { timeoutMs: 1_000 } }), protocol);
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'failed', code: 'deadline' });
  const record = admitted(session);
  assert.equal(record.acceptedAt, START);
  assert.equal(record.deadlineAt, '2026-01-01T10:00:01.000Z');
  assert.equal(seen, record.deadlineAt);
  assert.equal(phases, 1);
  assert.equal(protocol.calls, 0);
  assert.deepEqual((session.journal.records.get('workflow') as { saved: unknown }).saved, { '1': { phase: 1 } });
  assert.equal((session.journal.records.get('input:r1') as { deadlineAt: string }).deadlineAt, record.deadlineAt);
});

test('an undeclared workflow stores no deadline and ignores a clock jump', async t => {
  const clock = install(t);
  const protocol = new FakeProtocol();
  const { session } = open(t, flow((_progress, ctx) => {
    clock.at(PAST);
    ctx.finish({ ok: true });
  }), protocol);
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { ok: true } });
  const record = admitted(session);
  assert.equal(Object.hasOwn(record, 'deadlineAt'), false);
  assert.equal(Object.hasOwn(session.journal.records.get('input:r1') as object, 'deadlineAt'), false);
  assert.equal(protocol.calls, 0);
  for (const bad of [0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1, true]) {
    assert.throws(() => flow(() => undefined, { limits: { timeoutMs: bad as number } }), error => isCode(error, 'invalid-limits'));
  }
});

test('an interrupted input recovered after its deadline fails with no dispatch', async t => {
  const clock = install(t);
  const release = Promise.withResolvers<void>();
  const entered = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  let phases = 0;
  const channel = flow(async (progress, ctx) => {
    phases += 1;
    if (progress.saved['1'] === undefined) {
      ctx.save({ phase: 1 });
      entered.resolve();
      await release.promise;
    }
    ctx.finish({ resumed: true });
  }, { limits: { timeoutMs: 1_000 } });
  const protocol = new FakeProtocol({ text: 'late' });
  const { session, dataDir, close } = open(t, channel, protocol);
  const submission = await session.submit('r1', '{}');
  await entered.promise;
  const deadline = admitted(session).deadlineAt;
  await close();
  assert.equal(admitted(session).status, 'accepted');
  clock.at(PAST);
  const cold = new FakeProtocol({ text: 'late' });
  const restored = reopen(t, dataDir, session.sessionId, channel, cold);
  assert.equal(restored.recover(), true);
  assert.deepEqual(await (await restored.submit('r1', '{}')).wait(), { status: 'failed', code: 'deadline' });
  assert.equal(admitted(restored).deadlineAt, deadline);
  assert.equal(phases, 1);
  assert.equal(cold.calls, 0);
  assert.equal(protocol.calls, 0);
  assert.equal(submission.requestId, 'r1');
});

test('a blocked workflow expires as deadline and a live block keeps its deadline', async t => {
  const clock = install(t);
  let passes = 0;
  const channel = flow((progress, ctx) => {
    if (progress.saved['1'] === undefined) {
      ctx.save({ phase: 1 });
      throw new ServiceError('authorization-unavailable');
    }
    passes += 1;
    ctx.finish({ ok: true });
  }, { limits: { timeoutMs: 1_000 } });
  const expiredProtocol = new FakeProtocol();
  const { session } = open(t, channel, expiredProtocol);
  const expired = await session.submit('r1', '{}');
  assert.deepEqual(await expired.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  const deadline = admitted(session).deadlineAt;
  clock.at(PAST);
  assert.equal(session.recover(), false);
  assert.deepEqual(await expired.wait(), { status: 'failed', code: 'deadline' });
  assert.equal(admitted(session).deadlineAt, deadline);
  assert.equal(passes, 0);
  assert.equal(expiredProtocol.calls, 0);

  clock.at(START);
  passes = 0;
  const liveProtocol = new FakeProtocol();
  const live = open(t, channel, liveProtocol);
  const blocked = await live.session.submit('r1', '{}');
  assert.deepEqual(await blocked.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  const kept = admitted(live.session).deadlineAt;
  assert.equal(live.session.recover(), true);
  assert.deepEqual(await blocked.wait(), { status: 'completed', output: { ok: true } });
  assert.equal(admitted(live.session).deadlineAt, kept);
  assert.equal(passes, 1);
  assert.equal(liveProtocol.calls, 0);
});

test('a continuation after an expired parent opens its own deadline', async t => {
  const clock = install(t);
  const protocol = new FakeProtocol();
  const { session } = open(t, flow((progress, ctx) => {
    if (progress.saved['1'] === undefined) ctx.save({ phase: 1 });
    else ctx.finish({ done: true });
  }, { limits: { timeoutMs: 1_000 } }), protocol);
  const parent = await session.submit('A', 'original');
  assert.equal((await parent.wait()).status, 'completed');
  await session.whenIdle();
  const parentDeadline = admitted(session, 'A').deadlineAt;
  assert.equal(parentDeadline, '2026-01-01T10:00:01.000Z');
  const point = session.safePoints().items.find(item => item.kind === 'workflow-checkpoint');
  assert.ok(point !== undefined);
  const page = session.safePoints();
  assert.ok(page.branch !== null);
  const branch = session.rewind({ operationId: randomUUID(), pointId: point.pointId, expectedHead: page.branch }).branch;
  clock.at('2026-01-01T10:00:05.000Z');
  const continued = await session.continueWorkflow('B', { branchId: branch.branchId });
  assert.deepEqual(await continued.wait(), { status: 'completed', output: { done: true } });
  const child = admitted(session, 'B');
  assert.equal(child.acceptedAt, '2026-01-01T10:00:05.000Z');
  assert.equal(child.deadlineAt, '2026-01-01T10:00:06.000Z');
  assert.notEqual(child.deadlineAt, parentDeadline);
  const source = admitted(session, 'A');
  assert.equal(source.status, 'completed');
  assert.equal(source.deadlineAt, parentDeadline);
  assert.equal(protocol.calls, 0);
});

test('configuration may only tighten a declared workflow timeout', async t => {
  install(t);
  const surface: ConfigurationDeclaration = { limits: { timeoutMs: { min: 1_000, max: 30_000 } } };
  assert.throws(
    () => flow(() => undefined, { configuration: { limits: { timeoutMs: { min: 1, max: 1_000 } } } }),
    error => isCode(error, 'invalid-configuration'),
  );
  assert.throws(
    () => flow(() => undefined, { limits: { timeoutMs: 30_000 }, configuration: { limits: { timeoutMs: { min: 1_000, max: 2_000 } } } }),
    error => isCode(error, 'invalid-configuration'),
  );
  const protocol = new FakeProtocol();
  const { session } = open(t, flow((_progress, ctx) => {
    ctx.finish({ ok: true });
  }, { limits: { timeoutMs: 30_000 }, configuration: surface }), protocol);
  const branchId = session.configuration().branchId;
  assert.equal(typeof branchId, 'string');
  assert.throws(
    () => session.configure({ limits: { timeoutMs: 30_001 } }, { branchId }),
    error => isCode(error, 'invalid-configuration'),
  );
  const view = session.configure({ limits: { timeoutMs: 1_500 } }, { branchId });
  assert.equal(view.values.limits?.timeoutMs, 1_500);
  assert.deepEqual(await (await session.submit('r1', '{}')).wait(), { status: 'completed', output: { ok: true } });
  const record = admitted(session);
  assert.equal(record.acceptedAt, START);
  assert.equal(record.deadlineAt, '2026-01-01T10:00:01.500Z');
  assert.equal(protocol.calls, 0);

  const bare = open(t, flow((_progress, ctx) => ctx.finish({ ok: true }), { limits: { timeoutMs: 30_000 } }), new FakeProtocol());
  const bareBranch = bare.session.configuration().branchId;
  assert.throws(
    () => bare.session.configure({ limits: { timeoutMs: 1_500 } }, { branchId: bareBranch }),
    error => isCode(error, 'invalid-configuration'),
  );
});

test('a saved stop still wins when the deadline has also passed', async t => {
  const clock = install(t);
  const release = Promise.withResolvers<void>();
  const entered = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  let phases = 0;
  const channel = flow(async (progress, ctx) => {
    phases += 1;
    if (progress.saved['1'] === undefined) {
      ctx.save({ phase: 1 });
      entered.resolve();
      await release.promise;
    }
    ctx.finish({ resumed: true });
  }, { limits: { timeoutMs: 1_000 } });
  const { session, dataDir, close } = open(t, channel, new FakeProtocol({ text: 'late' }));
  await session.submit('r1', '{}');
  await entered.promise;
  const deadline = admitted(session).deadlineAt;
  const path = session.journal.path;
  await close();
  const lines = readFileSync(path, 'utf8').trimEnd().split('\n');
  const last = JSON.parse(lines[lines.length - 1]) as { seq: number };
  const stop = { version: 1, seq: last.seq + 1, changes: [{ id: 'stop', value: { status: 'cancelled', requestId: 'r1', requestedAt: START } }] };
  writeFileSync(path, `${lines.join('\n')}\n${JSON.stringify(stop)}\n`);
  clock.at(PAST);
  const cold = new FakeProtocol({ text: 'late' });
  const restored = reopen(t, dataDir, session.sessionId, channel, cold);
  assert.equal(restored.recover(), true);
  assert.deepEqual(await (await restored.submit('r1', '{}')).wait(), { status: 'cancelled' });
  const record = admitted(restored);
  assert.equal(record.status, 'cancelled');
  assert.equal(record.deadlineAt, deadline);
  assert.equal(Object.hasOwn(record, 'code'), false);
  assert.equal(phases, 1);
  assert.equal(cold.calls, 0);
});

test('an old workflow volume without a deadline stays unbounded after a cold open', async t => {
  const clock = install(t);
  const release = Promise.withResolvers<void>();
  const entered = Promise.withResolvers<void>();
  t.after(() => release.resolve());
  let resumed = 0;
  const hot = flow(async (progress, ctx) => {
    if (progress.saved['1'] === undefined) {
      ctx.save({ phase: 1 });
      entered.resolve();
      await release.promise;
    }
    resumed += 1;
    ctx.finish({ resumed: true });
  });
  const { session, dataDir, close } = open(t, hot, new FakeProtocol());
  await session.submit('r1', '{}');
  await entered.promise;
  assert.equal(Object.hasOwn(admitted(session), 'deadlineAt'), false);
  await close();
  clock.at('2026-01-02T10:00:00.000Z');
  const cold = new FakeProtocol({ text: 'late' });
  const restored = reopen(t, dataDir, session.sessionId, hot, cold);
  assert.equal(Object.hasOwn(admitted(restored), 'deadlineAt'), false);
  assert.equal(restored.recover(), true);
  assert.deepEqual(await (await restored.submit('r1', '{}')).wait(), { status: 'completed', output: { resumed: true } });
  assert.equal(Object.hasOwn(admitted(restored), 'deadlineAt'), false);
  assert.equal(resumed, 1);
  assert.equal(cold.calls, 0);
});
