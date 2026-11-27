/** Session background table: one owner, close confirmation, and maintenance busy.

    Host list and cancel stay on the current branch's main conversation and do
    not require the session to be idle. A resident task does not hold whenIdle.
    Rewind, delete and rebind still see it. Tier 3 batch delivery is not this
    file: these cases drive the Session and host entries directly. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import type { FrozenRequest } from '../src/core/model/request.js';
import type { InteractiveChannel } from '../src/definitions/interactiveChannel.js';
import type { AgentServer } from '../src/server/agentServer.js';
import type { Session } from '../src/session/session.js';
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

function interactive(session: Session): InteractiveChannel {
  const channel = session.channel;
  if (channel.kind !== 'interactive') throw new Error('expected an interactive session');
  return channel;
}

function frozenAnswer(notes?: FrozenRequest['backgroundNotes']): FrozenRequest {
  return {
    model: 'prov/text',
    wireModel: 'text',
    maxOutputTokens: 16,
    origin: 'interactive-turn',
    purpose: 'answer',
    owner: { submissionId: 'req-1' },
    messages: [],
    frozenAt: '2026-01-01T00:00:00.000Z',
    ...(notes === undefined ? {} : { backgroundNotes: notes }),
  };
}

function dataDir(t: TestContext): string {
  const directory = mkdtempSync(join(tmpdir(), 'solaris-background-session-'));
  t.after(() => rmSync(directory, { recursive: true, force: true }));
  return directory;
}

function open(t: TestContext, background?: { maxTasks?: number } | null, lifetime?: number): { server: AgentServer; session: Session; toolLifetime?: number } {
  const tool = lifetime === undefined ? undefined : defineTool({
    name: 'alpha',
    description: 'Alpha.',
    parameters: { type: 'object', additionalProperties: false },
    execute: () => null,
    background: { maxLifetimeMs: lifetime },
  });
  const channel = defineInteractiveChannel({
    name: 'chat',
    version: '1',
    model: 'prov/text',
    instructions: 'Chat.',
    ...(tool === undefined ? {} : { tools: ['alpha'] }),
    ...(background === null || background === undefined ? {} : { background }),
  });
  const server = createAgentServer({
    dataDir: dataDir(t),
    channels: [channel],
    providers: [PROVIDER],
    ...(tool === undefined ? {} : { registeredTools: [tool] }),
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new FakeProtocol(),
  }) as AgentServer;
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL }) as Session;
  return { server, session, ...(tool?.background?.maxLifetimeMs === undefined ? {} : { toolLifetime: tool.background.maxLifetimeMs }) };
}

test('an interactive session owns the declared table, and a closed channel has none', (t) => {
  const enabled = open(t, {});
  const limited = open(t, { maxTasks: 4 });
  const closed = open(t, null);
  try {
    assert.equal(enabled.session.background?.maxTasks(), 8);
    assert.equal(interactive(limited.session).background?.maxTasks, 4);
    assert.equal(limited.session.background?.maxTasks(), 4);
    assert.equal(closed.session.background, null);
    assert.throws(() => closed.session.listBackgroundTasks(), (error: unknown) => error instanceof ServiceError && error.code === 'unsupported-capability');
    interactive(limited.session).background!.maxTasks = 1;
    assert.equal(limited.session.background?.maxTasks(), 4);
  } finally {
    void enabled.server.close();
    void limited.server.close();
    void closed.server.close();
  }
});

test('assembly copies the channel and tool background declarations', (t) => {
  const tool = defineTool({
    name: 'alpha',
    description: 'Alpha.',
    parameters: { type: 'object', additionalProperties: false },
    execute: () => null,
    background: { maxLifetimeMs: 30_000 },
  });
  const channel = defineInteractiveChannel({
    name: 'chat', version: '1', model: 'prov/text', instructions: 'Chat.', tools: ['alpha'], background: { maxTasks: 4 },
  });
  const server = createAgentServer({
    dataDir: dataDir(t),
    channels: [channel],
    providers: [PROVIDER],
    registeredTools: [tool],
    authorize: () => true,
    resolveCredential: () => 'secret',
    protocol: new FakeProtocol(),
  }) as AgentServer;
  channel.background!.maxTasks = 9;
  tool.background!.maxLifetimeMs = 60_000;
  const session = server.createSession({ channel: 'chat', sessionId: randomUUID(), principal: PRINCIPAL }) as Session;
  try {
    assert.equal(interactive(session).background?.maxTasks, 4);
    assert.equal(session.tools.get('alpha')?.background?.maxLifetimeMs, 30_000);
  } finally {
    void server.close();
  }
});

test('whenIdle ignores resident work, while rebind and delete do not', async (t) => {
  const clock = new ManualClock();
  const previous = useClock(clock);
  t.after(() => useClock(previous));
  const { server, session } = open(t, { maxTasks: 2 });
  const branch = session.view().branch;
  assert.ok(branch);
  const taskId = randomUUID();
  const started = session.background?.start({
    taskId,
    branchId: branch.branchId,
    conversationKey: 'conversation',
    turnId: 'turn-1',
    requestId: 'req-1',
    toolName: 'alpha',
    allowDetach: false,
  }, {
    foregroundTimeoutMs: 1_000,
    maxLifetimeMs: 3_600_000,
  }, new AbortController().signal, () => new Promise(() => undefined));
  assert.ok(started);
  await session.whenIdle();
  const hash = session.view().implementation?.availableHash;
  assert.equal(typeof hash, 'string');
  assert.throws(() => session.rebind({ expectedHead: branch, implementationHash: hash! }), (error: unknown) => error instanceof ServiceError && error.code === 'session-busy' && error.status === 409);
  assert.throws(() => server.deleteSession({ channel: 'chat', sessionId: session.sessionId }), (error: unknown) => error instanceof ServiceError && error.code === 'session-busy' && error.status === 409);
  clock.advance(1_000);
  assert.equal(started.publish(), true);
  assert.throws(() => session.listBackgroundTasks(), (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session');
  assert.throws(() => session.cancelBackgroundTask(taskId), (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session');
  assert.equal(session.background?.hasActive(), true);
  const closing = server.close();
  clock.advance(5_000);
  await assert.rejects(closing, (error: unknown) => error instanceof ServiceError && error.code === 'stop-unconfirmed' && error.status === 503);
});

test('close confirms a task that leaves on the stop signal', async (t) => {
  const { server, session } = open(t, {});
  const branch = session.view().branch;
  assert.ok(branch);
  const started = session.background?.start({
    taskId: randomUUID(),
    branchId: branch.branchId,
    conversationKey: 'conversation',
    turnId: 'turn-1',
    requestId: 'req-1',
    toolName: 'alpha',
    allowDetach: false,
  }, {
    foregroundTimeoutMs: 60_000,
    maxLifetimeMs: 3_600_000,
  }, new AbortController().signal, context => new Promise(resolve => {
    if (context.signal.aborted) { resolve(null); return; }
    context.signal.addEventListener('abort', () => resolve(null), { once: true });
  }));
  assert.ok(started);
  await server.close();
  assert.equal(session.journal.closed, true);
});

test('an answer with no background notes keeps the existing source check', (t) => {
  const { server, session } = open(t, {});
  try {
    session.authorizeAnswerSources(frozenAnswer());
    assert.throws(() => session.authorizeAnswerSources(frozenAnswer([
      { taskId: 'missing', status: 'running', retention: 'turn' },
    ])), (error: unknown) => error instanceof ServiceError && error.code === 'corrupt-session' && error.status === 503);
    assert.deepEqual(session.listBackgroundTasks(), []);
    assert.throws(() => session.cancelBackgroundTask('missing'), (error: unknown) => error instanceof ServiceError && error.code === 'background-task-not-found' && error.status === 404);
  } finally {
    void server.close();
  }
});
