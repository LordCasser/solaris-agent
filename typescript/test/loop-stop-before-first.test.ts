/** Loop session stop before the first round is admitted (D6).

    Mirrors `python/tests/test_loop_stop_before_first.py`. A session-scoped
    cancel before any external submit persists only the stop; it does not
    invent a round, and a later submit cannot arm the schedule. */
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { randomUUID } from 'node:crypto';

import { createAgentServer, defineLoopChannel, ServiceError } from '../src/index.js';
import type { WorkflowInitial } from '../src/definitions/workflowChannel.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { PRINCIPAL, PROVIDER, ScriptedProtocol } from './fakes.js';

const START = '2026-01-01T10:00:00.000Z';
const HOUR_MS = 3_600_000;

type JournalChange = { id: string; value: Record<string, unknown> };

class FakeTimer implements Timer {
  cancelled = false;

  constructor(readonly at: string, readonly callback: () => void) {}

  cancel(): void {
    this.cancelled = true;
  }
}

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

  alive(): string[] {
    return this.armed.filter(timer => !timer.cancelled).map(timer => timer.at);
  }

  fireDue(): number {
    const due = this.armed.filter(timer => !timer.cancelled && Date.parse(timer.at) <= this.current);
    for (const timer of due) this.armed.splice(this.armed.indexOf(timer), 1);
    for (const timer of due) timer.callback();
    return due.length;
  }
}

type Harness = {
  server: AgentServer;
  session: Session;
  dataDir: string;
  clock: FakeClock;
  initialCalls: { count: number };
  reopen(): { server: AgentServer; session: Session };
};

function isStopped(error: unknown): boolean {
  return error instanceof ServiceError && error.code === 'loop-stopped' && error.status === 409;
}

function isNothing(error: unknown): boolean {
  return error instanceof ServiceError && error.code === 'nothing-to-cancel' && error.status === 409;
}

function start(t: TestContext, initial?: WorkflowInitial): Harness {
  const clock = new FakeClock();
  const previous = useClock(clock);
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-loop-stop-'));
  const servers: AgentServer[] = [];
  const initialCalls = { count: 0 };
  const channel = defineLoopChannel({
    name: 'tick',
    version: '1',
    intervalMs: HOUR_MS,
    execute: { configurations: { ask: { model: 'prov/text', instructions: 'Ask.' } } },
    initial: initial ?? (content => {
      initialCalls.count += 1;
      return { question: content };
    }),
    advance: (_state, ctx) => {
      ctx.finish({ done: true });
    },
  });
  t.after(async () => {
    for (const server of servers) await server.close();
    useClock(previous);
    rmSync(dataDir, { recursive: true, force: true });
  });
  const open = (sessionId: string): { server: AgentServer; session: Session } => {
    const server = createAgentServer({
      dataDir,
      channels: [channel],
      providers: [PROVIDER],
      authorize: () => true,
      resolveCredential: () => 'secret',
      protocol: new ScriptedProtocol([]),
    }) as AgentServer;
    servers.push(server);
    return { server, session: server.createSession({ channel: 'tick', sessionId, principal: PRINCIPAL }) };
  };
  const sessionId = randomUUID();
  const opened = open(sessionId);
  return {
    ...opened,
    dataDir,
    clock,
    initialCalls,
    reopen: () => open(sessionId),
  };
}

function journalChanges(dataDir: string, session: Session): JournalChange[] {
  const text = readFileSync(join(dataDir, 'tick', `${session.sessionId}.jsonl`), 'utf8');
  return text.split('\n').filter(line => line.length > 0).flatMap(line => {
    const parsed = JSON.parse(line) as { changes: JournalChange[] };
    return parsed.changes;
  });
}

function journalBytes(dataDir: string, session: Session): Buffer {
  return readFileSync(join(dataDir, 'tick', `${session.sessionId}.jsonl`));
}

function loopRecords(dataDir: string, session: Session): Record<string, unknown>[] {
  return journalChanges(dataDir, session).filter(change => change.id === 'loop').map(change => change.value);
}

test('session stop before the first admission persists', async t => {
  const harness = start(t);
  const { session } = harness;
  const receipt = await session.cancel(undefined, { scope: 'session' });
  assert.deepEqual(receipt, { sessionId: session.sessionId, status: 'stopped', cancelRequested: true });
  const loops = loopRecords(harness.dataDir, session);
  assert.equal(loops.length, 1);
  assert.equal(loops[0].rounds, 0);
  const stoppedAt = loops[0].stoppedAt;
  assert.equal(typeof stoppedAt, 'string');
  if (typeof stoppedAt !== 'string' || stoppedAt.length === 0) assert.fail('stoppedAt');
  assert.equal('anchorAt' in loops[0], false);
  assert.equal('first' in loops[0], false);
  const changes = journalChanges(harness.dataDir, session);
  assert.equal(changes.some(change => change.id.startsWith('input:')), false);
  assert.equal(changes.some(change => change.id === 'workflow'), false);
  assert.deepEqual(session.view().loop, {
    status: 'stopped',
    active: null,
    rounds: 0,
    stoppedAt: loops[0].stoppedAt,
  });
  assert.deepEqual(harness.clock.alive(), []);
  assert.equal(session.inputs.size, 0);
  const before = journalBytes(harness.dataDir, session);
  assert.deepEqual(await session.cancel(undefined, { scope: 'session' }), receipt);
  assert.deepEqual(journalBytes(harness.dataDir, session), before);
});

test('submit after the stop is loop-stopped and admits nothing', async t => {
  const harness = start(t);
  const { session } = harness;
  await session.cancel(undefined, { scope: 'session' });
  const before = journalBytes(harness.dataDir, session);
  await assert.rejects(session.submit('r1', 'daily'), isStopped);
  assert.equal(harness.initialCalls.count, 0);
  assert.equal(session.inputs.size, 0);
  assert.equal(session.submissions.size, 0);
  assert.equal(session.loop?.record?.rounds, 0);
  assert.deepEqual(harness.clock.alive(), []);
  assert.deepEqual(journalBytes(harness.dataDir, session), before);
});

test('recover after the stop does not revive the schedule', async t => {
  const harness = start(t);
  await harness.session.cancel(undefined, { scope: 'session' });
  const stoppedAt = harness.session.loop?.record?.stoppedAt;
  await harness.server.close();
  const restored = harness.reopen();
  const before = journalBytes(harness.dataDir, restored.session);
  assert.equal(restored.session.recover(), false);
  assert.equal(restored.session.inputs.size, 0);
  assert.deepEqual(restored.session.loop?.record, { stoppedAt, rounds: 0 });
  assert.deepEqual(harness.clock.alive(), []);
  assert.deepEqual(journalBytes(harness.dataDir, restored.session), before);
  harness.clock.at('2026-01-01T12:00:00.000Z');
  assert.equal(restored.session.recover(), false);
  assert.equal(harness.clock.fireDue(), 0);
  assert.deepEqual(harness.clock.alive(), []);
  assert.equal(restored.session.inputs.size, 0);
  await assert.rejects(restored.session.submit('r1', 'daily'), isStopped);
  assert.deepEqual(journalBytes(harness.dataDir, restored.session), before);
});

test('current-turn without a round writes nothing', async t => {
  const harness = start(t);
  const before = journalBytes(harness.dataDir, harness.session);
  await assert.rejects(harness.session.cancel(undefined, { scope: 'current-turn' }), isNothing);
  assert.deepEqual(journalBytes(harness.dataDir, harness.session), before);
  assert.equal(harness.session.loop?.record, null);
  assert.equal(harness.session.inputs.size, 0);
  assert.deepEqual(harness.clock.alive(), []);
});

test('a stop during the first initial does not create a round', async t => {
  const holder: { session?: Session; stop?: Promise<unknown> } = {};
  const harness = start(t, content => {
    harness.initialCalls.count += 1;
    const session = holder.session;
    if (session === undefined) throw new Error('session missing');
    holder.stop = session.cancel(undefined, { scope: 'session' });
    return { question: content };
  });
  holder.session = harness.session;
  await assert.rejects(harness.session.submit('r1', 'daily'), isStopped);
  assert.deepEqual(await holder.stop, {
    sessionId: harness.session.sessionId,
    status: 'stopped',
    cancelRequested: true,
  });
  assert.equal(harness.initialCalls.count, 1);
  assert.equal(harness.session.inputs.size, 0);
  assert.equal(harness.session.submissions.size, 0);
  assert.equal(harness.session.loop?.record?.rounds, 0);
  assert.equal(harness.session.loop?.record !== null && harness.session.loop?.record !== undefined && !('anchorAt' in harness.session.loop.record), true);
  assert.deepEqual(harness.clock.alive(), []);
  assert.equal(journalChanges(harness.dataDir, harness.session).some(change => change.id.startsWith('input:')), false);
});

test('cancel after a round keeps the round receipt', async t => {
  const harness = start(t);
  const submission = await harness.session.submit('r1', 'daily');
  assert.deepEqual(await submission.wait(), { status: 'completed', output: { done: true } });
  assert.deepEqual(await harness.session.cancel(undefined, { scope: 'session' }), {
    status: 'completed',
    output: { done: true },
  });
  const loop = harness.session.view().loop as Record<string, unknown>;
  assert.equal(loop.rounds, 1);
  assert.equal(loop.anchorAt, START);
  assert.equal(loop.status, 'stopped');
  assert.equal(typeof loop.stoppedAt, 'string');
  assert.deepEqual(harness.clock.alive(), []);
});
