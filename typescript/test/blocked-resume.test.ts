/** D5: an explicit recover resumes a blocked checkpoint instead of failing it. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineLoopChannel, defineWorkflowChannel, ServiceError } from '../src/index.js';
import type { WorkflowContext } from '../src/index.js';
import type { WorkflowProgress } from '../src/definitions/workflowChannel.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Access, Authorize, Session } from '../src/session/session.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { FakeProtocol, PendingProtocol, PRINCIPAL, PROVIDER, makeInteractiveServer, makeServer } from './fakes.js';

const START = '2026-01-01T10:00:00.000Z';

/** Allow the first execute check, block the second, then follow `allow`. */
class ExecuteGate {
  allow: boolean | null = null;
  calls = 0;

  decide(access: Access): boolean | null {
    if (access.action !== 'execute') return true;
    this.calls += 1;
    if (this.calls === 1) return true;
    if (this.calls === 2) return null;
    return this.allow;
  }
}

/** One mutable execute decision. `null` cannot be confirmed. */
class Switch {
  execute: boolean | null = null;

  decide(access: Access): boolean | null {
    if (access.action === 'execute') return this.execute;
    return true;
  }
}

class FakeTimer implements Timer {
  cancelled = false;

  constructor(readonly at: string, readonly callback: () => void) {}

  cancel(): void {
    this.cancelled = true;
  }
}

/** Settable instant plus timers the test fires by hand. */
class FakeClock implements Clock {
  readonly armed: FakeTimer[] = [];
  private current = Date.parse(START);

  now(): string {
    return new Date(this.current).toISOString();
  }

  callLater(milliseconds: number, callback: () => void): Timer {
    const timer = new FakeTimer(new Date(this.current + milliseconds).toISOString(), callback);
    this.armed.push(timer);
    return timer;
  }

  at(instant: string): void {
    this.current = Date.parse(instant);
  }

  fireDue(): number {
    const due = this.armed.filter(timer => !timer.cancelled && Date.parse(timer.at) <= this.current);
    for (const timer of due) this.armed.splice(this.armed.indexOf(timer), 1);
    for (const timer of due) timer.callback();
    return due.length;
  }
}

type JournalLine = { changes: { id: string }[] };

function cleanup(t: TestContext): { dataDir: string; servers: AgentServer[] } {
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-blocked-'));
  const servers: AgentServer[] = [];
  t.after(async () => {
    for (const server of servers) await server.close();
    rmSync(dataDir, { recursive: true, force: true });
  });
  return { dataDir, servers };
}

function requestRef(session: Session): string {
  const refs = [...session.journal.records.keys()].filter(key => key.startsWith('request:')).map(key => key.slice('request:'.length));
  assert.equal(refs.length, 1);
  return refs[0]!;
}

function loopView(session: Session): { active: string | null; blocked?: string; nextAt?: string } {
  const loop = session.view().loop;
  assert.ok(typeof loop === 'object' && loop !== null);
  return loop as { active: string | null; blocked?: string; nextAt?: string };
}

function writes(session: Session, identifier: string): number {
  const text = readFileSync(session.journal.path, 'utf8');
  let count = 0;
  for (const line of text.split('\n')) {
    if (line === '') continue;
    for (const change of (JSON.parse(line) as JournalLine).changes) {
      if (change.id === identifier) count += 1;
    }
  }
  return count;
}

test('generation blocked resumes the same request and increments the attempt', async t => {
  const { dataDir, servers } = cleanup(t);
  const protocol = new FakeProtocol({ text: 'answer' });
  const gate = new ExecuteGate();
  const server = makeServer(dataDir, protocol, { authorize: access => gate.decide(access), limits: { timeoutMs: 60000 } });
  servers.push(server);
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(protocol.calls, 0);
  const ref = requestRef(session);
  const deadline = (session.journal.records.get('input:r1') as { deadlineAt: string }).deadlineAt;
  gate.allow = true;
  assert.equal(session.recover(), true);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'answer' });
  assert.equal(protocol.calls, 1);
  assert.equal(requestRef(session), ref);
  assert.equal([...session.journal.records.keys()].some(key => key.startsWith('conversation:')), false);
  const failed = session.journal.records.get(`attempt:${ref}:1`) as { status: string };
  const succeeded = session.journal.records.get(`attempt:${ref}:2`) as { status: string; number: number };
  assert.equal(failed.status, 'failed');
  assert.equal(succeeded.status, 'succeeded');
  assert.equal(succeeded.number, 2);
  assert.equal((session.journal.records.get('input:r1') as { deadlineAt: string }).deadlineAt, deadline);
});

test('interactive blocked resumes the original turn without pumping the queue', async t => {
  const { dataDir, servers } = cleanup(t);
  const protocol = new PendingProtocol({ text: 'answer' });
  const gate = new Switch();
  const server = makeInteractiveServer(dataDir, protocol, { authorize: access => gate.decide(access) });
  servers.push(server);
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL });
  const first = await session.submit('r1', 'question-1');
  assert.deepEqual(await first.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  const second = await session.submit('r2', 'question-2');
  const turnId = (session.journal.records.get('input:r1') as { turnId: string }).turnId;
  gate.execute = true;
  assert.equal(session.recover(), true);
  await protocol.started.promise;
  assert.equal(protocol.calls, 1);
  assert.equal((session.journal.records.get('input:r1') as { turnId: string }).turnId, turnId);
  assert.equal((session.journal.records.get(`turn:${turnId}`) as { status: string }).status, 'running');
  const queued = session.journal.records.get('input:r2') as { status: string; turnId?: string };
  assert.equal(queued.status, 'queued');
  assert.equal(queued.turnId, undefined);
  protocol.release();
  assert.deepEqual(await first.wait(), { status: 'completed', output: 'answer' });
  assert.deepEqual(await second.wait(), { status: 'completed', output: 'answer' });
  assert.equal(protocol.calls, 2);
});

test('workflow blocked resumes the original checkpoint', async t => {
  const { dataDir, servers } = cleanup(t);
  const seen: { saved?: Record<string, unknown> } = {};
  const channel = defineWorkflowChannel({
    name: 'flow',
    version: '1',
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'x' } } },
    initial: () => ({ n: 1 }),
    advance: (progress: WorkflowProgress, ctx: WorkflowContext) => {
      seen.saved = { ...progress.saved };
      if (!Object.hasOwn(progress.saved, '1')) {
        ctx.save({ phase: 1 });
        throw new ServiceError('authorization-unavailable');
      }
      ctx.finish({ ok: true });
    },
  });
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new FakeProtocol(),
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'flow', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'go');
  assert.deepEqual(await submission.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.deepEqual((session.journal.records.get('workflow') as { saved: unknown }).saved, { '1': { phase: 1 } });
  const revisions = writes(session, 'workflow');
  assert.equal(session.recover(), true);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { ok: true } });
  assert.deepEqual(seen.saved, { '1': { phase: 1 } });
  assert.deepEqual((session.journal.records.get('workflow') as { saved: Record<string, unknown> }).saved['1'], { phase: 1 });
  assert.equal(writes(session, 'workflow'), revisions);
  assert.deepEqual([...session.inputs.keys()], ['r1']);
});

test('loop blocked resumes the active round or stays blocked', async t => {
  const clock = new FakeClock();
  const previous = useClock(clock);
  t.after(() => useClock(previous));
  const { dataDir, servers } = cleanup(t);
  let phase = 0;
  const channel = defineLoopChannel({
    name: 'tick',
    version: '1',
    intervalMs: 3600000,
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'x' } } },
    initial: content => ({ question: content }),
    advance: (progress: WorkflowProgress, ctx: WorkflowContext) => {
      phase += 1;
      if (phase === 1) {
        ctx.save({ phase: 1 });
        throw new ServiceError('authorization-unavailable');
      }
      ctx.finish({ ok: true });
    },
  });
  const server = createAgentServer({
    dataDir,
    channels: [channel],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new FakeProtocol(),
  }) as AgentServer;
  servers.push(server);
  const session = server.createSession({ channel: 'tick', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'daily');
  assert.deepEqual(await submission.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  assert.equal(loopView(session).active, 'r1');
  assert.equal(loopView(session).blocked, 'authorization-unavailable');
  assert.equal(session.recover(), true);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { ok: true } });
  assert.equal(loopView(session).blocked, undefined);
  assert.equal(loopView(session).active, null);
  assert.deepEqual([...session.inputs.keys()], ['r1']);

  const scheduleClock = new FakeClock();
  useClock(scheduleClock);
  let parses = 0;
  const held = defineLoopChannel({
    name: 'tick',
    version: '1',
    intervalMs: 3600000,
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'x' } } },
    initial: content => {
      parses += 1;
      if (parses > 1) throw new Error('cannot parse');
      return { question: content };
    },
    advance: (_progress: WorkflowProgress, ctx: WorkflowContext) => {
      ctx.finish({ ok: true });
    },
  });
  await server.close();
  const scheduleDir = join(dataDir, 'schedule');
  const scheduleServer = createAgentServer({
    dataDir: scheduleDir,
    channels: [held],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new FakeProtocol(),
  }) as AgentServer;
  servers.push(scheduleServer);
  const schedule = scheduleServer.createSession({ channel: 'tick', sessionId: randomUUID(), principal: PRINCIPAL });
  const first = await schedule.submit('r1', 'daily');
  assert.equal((await first.wait()).status, 'completed');
  scheduleClock.at(loopView(schedule).nextAt!);
  assert.equal(scheduleClock.fireDue(), 1);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(loopView(schedule).blocked, 'invalid-input');
  const before = readFileSync(schedule.journal.path);
  assert.equal(schedule.recover(), false);
  assert.deepEqual(readFileSync(schedule.journal.path), before);
  assert.equal(loopView(schedule).blocked, 'invalid-input');
  assert.deepEqual([...schedule.inputs.keys()], ['r1']);
});

test('a refused recover keeps the checkpoint blocked without writes', async t => {
  const { dataDir, servers } = cleanup(t);
  const protocol = new FakeProtocol({ text: 'answer' });
  const gate = new ExecuteGate();
  const server = makeServer(dataDir, protocol, { authorize: access => gate.decide(access), limits: { timeoutMs: 60000 } });
  servers.push(server);
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  const ref = requestRef(session);
  const deadline = (session.journal.records.get('input:r1') as { deadlineAt: string }).deadlineAt;
  const beforeUsage = session.usage({ requestId: 'r1' });
  const before = readFileSync(session.journal.path);
  assert.throws(() => session.recover(), (error: unknown) => error instanceof ServiceError && error.code === 'authorization-unavailable');
  assert.deepEqual(readFileSync(session.journal.path), before);
  const record = session.journal.records.get('input:r1') as { status: string; code: string; deadlineAt: string };
  assert.deepEqual([record.status, record.code, record.deadlineAt], ['blocked', 'authorization-unavailable', deadline]);
  assert.deepEqual(session.usage({ requestId: 'r1' }), beforeUsage);
  assert.equal((session.journal.records.get(`attempt:${ref}:1`) as { status: string }).status, 'failed');
  assert.equal(session.journal.records.has(`attempt:${ref}:2`), false);
  assert.equal(protocol.calls, 0);
  assert.equal((await submission.wait()).status, 'blocked');
});

test('an expired blocked checkpoint settles as deadline before the execute gate', async t => {
  const clock = new FakeClock();
  const previous = useClock(clock);
  t.after(() => useClock(previous));
  const { dataDir, servers } = cleanup(t);
  const protocol = new FakeProtocol({ text: 'answer' });
  const gate = new ExecuteGate();
  const server = makeServer(dataDir, protocol, { authorize: access => gate.decide(access), limits: { timeoutMs: 1000 } });
  servers.push(server);
  const session = server.createSession({ channel: 'gen', sessionId: randomUUID(), principal: PRINCIPAL });
  const submission = await session.submit('r1', 'hello');
  assert.deepEqual(await submission.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  const deadline = (session.journal.records.get('input:r1') as { deadlineAt: string }).deadlineAt;
  clock.at('2026-01-01T10:00:02.000Z');
  assert.throws(() => session.recover(), (error: unknown) => error instanceof ServiceError && error.code === 'authorization-unavailable');
  const record = session.journal.records.get('input:r1') as { status: string; code: string; deadlineAt: string };
  assert.deepEqual([record.status, record.code, record.deadlineAt], ['failed', 'deadline', deadline]);
  assert.equal(protocol.calls, 0);
  assert.equal(session.view().status, 'failed');
  assert.equal((await submission.wait()).status, 'failed');
});

test('a cold reopen resumes the same generation request', async t => {
  const { dataDir, servers } = cleanup(t);
  const firstProtocol = new FakeProtocol({ text: 'answer' });
  const gate = new ExecuteGate();
  const authorize: Authorize = access => gate.decide(access);
  let server = makeServer(dataDir, firstProtocol, { authorize });
  servers.push(server);
  const sessionId = randomUUID();
  const session = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  const blocked = await session.submit('r1', 'hello');
  assert.deepEqual(await blocked.wait(), { status: 'blocked', code: 'authorization-unavailable' });
  const ref = requestRef(session);
  await server.close();
  gate.allow = true;
  const protocol = new FakeProtocol({ text: 'answer' });
  server = makeServer(dataDir, protocol, { authorize });
  servers.push(server);
  const restored = server.createSession({ channel: 'gen', sessionId, principal: PRINCIPAL });
  assert.equal(restored.view().status, 'blocked');
  const submission = await restored.submit('r1', 'hello');
  assert.equal((await submission.wait()).status, 'blocked');
  assert.equal(restored.recover(), true);
  assert.deepEqual(await submission.wait(), { status: 'completed', output: 'answer' });
  assert.equal(protocol.calls, 1);
  assert.equal(firstProtocol.calls, 0);
  assert.equal(requestRef(restored), ref);
  assert.equal((restored.journal.records.get(`attempt:${ref}:2`) as { status: string }).status, 'succeeded');
  assert.equal([...restored.journal.records.keys()].some(key => key.startsWith('conversation:')), false);
});
