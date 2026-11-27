/** Project 2 session resources: service table, physical ownership, and close confirmation.

    The driver gate and the maintenance guards are exercised on the session
    directly. A persisted `running` call would already count as open work, so
    the ordinary cases store a terminal call that is still in `activeToolCalls`. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, test } from 'node:test';
import type { TestContext } from 'node:test';

import { BACKGROUND_STOP_CONFIRM_MS } from '../src/core/tool/background.js';
import { createAgentServer, defineInteractiveChannel, ServiceError } from '../src/index.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
import { backgroundResourcesActive, openWork } from '../src/session/timeline.js';
import { hasOpenWork } from '../src/records/timeline.js';
import type { Clock, Timer } from '../src/util/time.js';
import { useClock } from '../src/util/time.js';
import { FakeProtocol, PRINCIPAL, PROVIDER } from './fakes.js';

class ManualClock implements Clock {
  time = Date.parse('2026-01-01T00:00:00.000Z');
  private timers: { at: number; callback: () => void; cancelled: boolean }[] = [];

  now(): string {
    return new Date(this.time).toISOString();
  }

  callLater(milliseconds: number, callback: () => void): Timer {
    const timer = { at: this.time + milliseconds, callback, cancelled: false };
    this.timers.push(timer);
    return { cancel: () => { timer.cancelled = true; } };
  }

  advance(milliseconds: number): void {
    this.time += milliseconds;
    for (const timer of this.timers.filter(item => !item.cancelled && item.at <= this.time)) {
      timer.cancelled = true;
      timer.callback();
    }
  }
}

function dataDir(t: TestContext): string {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-scheduling-session-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return directory;
}

function open(t: TestContext, declared?: { background?: { maxTasks?: number }; scheduling?: boolean }): { server: AgentServer; session: Session } {
  const channel = defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Chat.',
    ...(declared?.background === undefined ? {} : { background: declared.background }),
    ...(declared?.scheduling === true ? { toolScheduling: {} } : {}),
  });
  const server = createAgentServer({
    dataDir: dataDir(t),
    channels: [channel],
    providers: [PROVIDER],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new FakeProtocol(),
  }) as AgentServer;
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL }) as Session;
  return { server, session };
}

function claim(session: Session, callRef: string, batchRef: string, turnId: string, conversationKey: string, status: string, schedule = true): void {
  session.journal.append([
    {
      id: `request:${batchRef}`,
      value: { purpose: 'answer', owner: { submissionId: 'sub-1', turnId, conversationKey } },
    },
    {
      id: `call:${callRef}`,
      value: {
        callRef, name: 'alpha', rawArguments: '{}', prepared: {}, status, turnId, requestId: 'sub-1',
        ...(schedule ? { schedule: { batchRef, callId: 'call_1' } } : {}),
      },
    },
  ]);
}

function code(name: string, status?: number): (error: unknown) => boolean {
  return error => error instanceof ServiceError && error.code === name && (status === undefined || error.status === status);
}

async function stillPending(promise: Promise<unknown>): Promise<void> {
  let settled = false;
  void promise.then(() => { settled = true; }, () => { settled = true; });
  await Promise.resolve();
  await Promise.resolve();
  assert.equal(settled, false);
}

describe('project 2 session resources', { concurrency: false }, () => {
  test('tool scheduling alone opens the service table at the default quota', (t) => {
    const scheduling = open(t, { scheduling: true });
    const both = open(t, { background: { maxTasks: 3 }, scheduling: true });
    const background = open(t, { background: {} });
    const closed = open(t);
    try {
      assert.equal(scheduling.session.background?.maxTasks(), 8);
      assert.equal(both.session.background?.maxTasks(), 3);
      assert.equal(background.session.background?.maxTasks(), 8);
      assert.equal(closed.session.background, null);
    } finally {
      void scheduling.server.close();
      void both.server.close();
      void background.server.close();
      void closed.server.close();
    }
  });

  test('ordinary physical work blocks maintenance and the next turn, then wakes on exit', async (t) => {
    const clock = new ManualClock();
    const previous = useClock(clock);
    t.after(() => useClock(previous));
    const { server, session } = open(t, { scheduling: true });
    const callRef = randomUUID();
    const batchRef = randomUUID();
    claim(session, callRef, batchRef, 'turn-old', 'conversation', 'succeeded');
    const release = session.trackTool(callRef);
    try {
      assert.equal(hasOpenWork(openWork(session)), false);
      await session.whenIdle();
      assert.equal(backgroundResourcesActive(session), true);
      const branch = session.view().branch;
      const hash = session.view().implementation?.availableHash;
      assert.ok(branch);
      assert.equal(typeof hash, 'string');
      assert.throws(() => session.rebind({ expectedHead: branch, implementationHash: hash! }), code('session-busy', 409));
      assert.throws(() => server.deleteSession({ channel: 'chat', sessionId: session.sessionId }), code('session-busy', 409));
      const otherConversation = session.waitForPriorScheduledTools('child:other', 'turn-new', new AbortController().signal);
      await otherConversation;
      const pending = session.waitForPriorScheduledTools('conversation', 'turn-old', new AbortController().signal);
      await stillPending(pending);
      clock.advance(BACKGROUND_STOP_CONFIRM_MS - 1);
      await stillPending(pending);
      release();
      await pending;
      assert.equal(backgroundResourcesActive(session), false);
    } finally {
      release();
      await server.close();
    }
  });

  test('a ready service does not block the turn cycle, and an unconfirmed stop does not report early', async (t) => {
    const clock = new ManualClock();
    const previous = useClock(clock);
    t.after(() => useClock(previous));
    const { server, session } = open(t, { scheduling: true });
    const callRef = randomUUID();
    const batchRef = randomUUID();
    claim(session, callRef, batchRef, 'turn-old', 'conversation', 'backgrounded');
    const release = session.trackTool(callRef);
    const branch = session.view().branch;
    assert.ok(branch);
    const started = session.background?.start({
      taskId: callRef,
      branchId: branch.branchId,
      conversationKey: 'conversation',
      turnId: 'turn-old',
      requestId: 'sub-1',
      toolName: 'alpha',
      allowDetach: true,
    }, {
      foregroundTimeoutMs: 60_000,
      maxLifetimeMs: 3_600_000,
    }, new AbortController().signal, () => new Promise(() => undefined));
    assert.ok(started);
    try {
      assert.equal(hasOpenWork(openWork(session)), false);
      await session.whenIdle();
      await session.waitForPriorScheduledTools('conversation', 'turn-new', new AbortController().signal);
      assert.equal(backgroundResourcesActive(session), true);
      const hash = session.view().implementation?.availableHash;
      assert.equal(typeof hash, 'string');
      assert.throws(() => session.rebind({ expectedHead: branch, implementationHash: hash! }), code('session-busy', 409));
      const controller = new AbortController();
      controller.abort();
      await assert.rejects(
        session.waitForPriorScheduledTools('conversation', 'turn-new', controller.signal),
        code('cancelled'),
      );
      const expiredAt = new Date(clock.time - 1).toISOString();
      await assert.rejects(
        session.waitForPriorScheduledTools('conversation', 'turn-new', new AbortController().signal, expiredAt),
        code('deadline'),
      );
    } finally {
      release();
      const closing = server.close();
      await stillPending(closing);
      clock.advance(BACKGROUND_STOP_CONFIRM_MS - 1);
      await stillPending(closing);
      clock.advance(1);
      await assert.rejects(closing, code('stop-unconfirmed', 503));
    }
  });

  test('the turn gate ends at the deadline or the shared grace, whichever is sooner', async (t) => {
    const clock = new ManualClock();
    const previous = useClock(clock);
    t.after(() => useClock(previous));
    const { server, session } = open(t, { scheduling: true });
    const callRef = randomUUID();
    claim(session, callRef, randomUUID(), 'turn-old', 'conversation', 'failed');
    const release = session.trackTool(callRef);
    try {
      const deadlineAt = new Date(clock.time + 1_000).toISOString();
      const pending = session.waitForPriorScheduledTools('conversation', 'turn-new', new AbortController().signal, deadlineAt);
      await stillPending(pending);
      clock.advance(1_000);
      await assert.rejects(pending, code('deadline'));
      const unconfirmed = session.waitForPriorScheduledTools('conversation', 'turn-new', new AbortController().signal);
      await stillPending(unconfirmed);
      clock.advance(BACKGROUND_STOP_CONFIRM_MS - 1);
      await stillPending(unconfirmed);
      clock.advance(1);
      await assert.rejects(unconfirmed, code('stop-unconfirmed', 503));
      const stopped = new AbortController();
      const cancelling = session.waitForPriorScheduledTools('conversation', 'turn-new', stopped.signal);
      await stillPending(cancelling);
      stopped.abort();
      await assert.rejects(cancelling, code('cancelled'));
    } finally {
      release();
      const closing = server.close();
      release();
      await closing;
      assert.equal(session.journal.closed, true);
    }
  });

  test('a handed-off service with no table entry is not an ordinary tracked job', async (t) => {
    const { server, session } = open(t, { scheduling: true });
    const callRef = randomUUID();
    claim(session, callRef, randomUUID(), 'turn-old', 'conversation', 'backgrounded');
    const release = session.trackTool(callRef);
    try {
      assert.equal(backgroundResourcesActive(session), false);
      await session.whenIdle();
      await session.waitForPriorScheduledTools('conversation', 'turn-new', new AbortController().signal);
      const branch = session.view().branch;
      const hash = session.view().implementation?.availableHash;
      assert.ok(branch);
      assert.equal(typeof hash, 'string');
      session.rebind({ expectedHead: branch, implementationHash: hash! });
      server.deleteSession({ channel: 'chat', sessionId: session.sessionId });
    } finally {
      release();
      await server.close();
    }
  });

  test('close shares the grace with ordinary scheduled work and does not report success first', async (t) => {
    const clock = new ManualClock();
    const previous = useClock(clock);
    t.after(() => useClock(previous));
    const stuck = open(t, { scheduling: true });
    const leaving = open(t, { scheduling: true });
    const stuckRef = randomUUID();
    const leavingRef = randomUUID();
    claim(stuck.session, stuckRef, randomUUID(), 'turn-old', 'conversation', 'succeeded');
    claim(leaving.session, leavingRef, randomUUID(), 'turn-old', 'conversation', 'succeeded');
    stuck.session.trackTool(stuckRef);
    const release = leaving.session.trackTool(leavingRef);
    try {
      const stuckClose = stuck.server.close();
      const leavingClose = leaving.server.close();
      await stillPending(stuckClose);
      await stillPending(leavingClose);
      clock.advance(BACKGROUND_STOP_CONFIRM_MS - 1);
      await stillPending(stuckClose);
      await stillPending(leavingClose);
      release();
      await leavingClose;
      assert.equal(leaving.session.journal.closed, true);
      clock.advance(1);
      await assert.rejects(stuckClose, code('stop-unconfirmed', 503));
      assert.equal(stuck.session.journal.closed, true);
    } finally {
      release();
    }
  });

  test('missing schedule or owner does not invent a conversation, and non-project-2 close does not wait', async (t) => {
    const clock = new ManualClock();
    const previous = useClock(clock);
    t.after(() => useClock(previous));
    const scheduled = open(t, { scheduling: true });
    const plain = open(t);
    const orphanRef = randomUUID();
    const bareRef = randomUUID();
    scheduled.session.journal.append([{
      id: `call:${orphanRef}`,
      value: {
        callRef: orphanRef, name: 'alpha', rawArguments: '{}', prepared: {}, status: 'succeeded',
        turnId: 'turn-old', requestId: 'sub-1', schedule: { batchRef: randomUUID(), callId: 'call_1' },
      },
    }]);
    claim(scheduled.session, bareRef, randomUUID(), 'turn-old', 'conversation', 'succeeded', false);
    const orphan = scheduled.session.trackTool(orphanRef);
    const bare = scheduled.session.trackTool(bareRef);
    const plainRelease = plain.session.trackTool(randomUUID());
    try {
      assert.equal(backgroundResourcesActive(scheduled.session), true);
      await scheduled.session.waitForPriorScheduledTools('conversation', 'turn-new', new AbortController().signal);
      assert.equal(hasOpenWork(openWork(scheduled.session)), false);
      const branch = scheduled.session.view().branch;
      const hash = scheduled.session.view().implementation?.availableHash;
      assert.ok(branch);
      assert.equal(typeof hash, 'string');
      assert.throws(() => scheduled.session.rebind({ expectedHead: branch, implementationHash: hash! }), code('session-busy', 409));
      orphan();
      assert.equal(backgroundResourcesActive(scheduled.session), false);
      await scheduled.session.waitForPriorScheduledTools('conversation', 'turn-new', new AbortController().signal);
      scheduled.session.closing = true;
      await assert.rejects(
        scheduled.session.waitForPriorScheduledTools('conversation', 'turn-new', new AbortController().signal),
        code('session-closed', 503),
      );
      const aborted = new AbortController();
      aborted.abort();
      await plain.session.waitForPriorScheduledTools('conversation', 'turn-new', aborted.signal);
      const plainClosing = plain.server.close();
      await plainClosing;
      assert.equal(plain.session.journal.closed, true);
      assert.equal(plain.session.activeToolCalls.size, 1);
    } finally {
      orphan();
      bare();
      plainRelease();
      clock.advance(BACKGROUND_STOP_CONFIRM_MS);
      await scheduled.server.close();
    }
  });
});
