/** A declared service: `ready` is the start, the exit is the end, and a stop wins over both.

    These cases drive `BackgroundTasks.start` with a manual clock through every
    ordering of ready, exit, stop, lifetime, abandon, detach and publish, and
    pin the declaration gate: the start is admitted only where the scheduler
    experiment is declared too. A real process leaving on cancel, lifetime and
    session close through the public SDK is covered by the resource tests. */
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import type { TestContext } from 'node:test';

import { createAgentServer, defineInteractiveChannel, defineTool, ServiceError } from '../src/index.js';
import { BackgroundTasks, BACKGROUND_STOP_CONFIRM_MS } from '../src/core/tool/background.js';
import type { BackgroundExecutionContext, BackgroundOrigin, BackgroundPolicy } from '../src/core/tool/background.js';
import { declaredToolBackground, definitionFingerprint } from '../src/core/tool/discovery.js';
import type { ToolBackground, ToolContext } from '../src/definitions/tool.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';
import { PROVIDER } from './fakes.js';

const EPOCH = Date.parse('2026-01-01T00:00:00.000Z');

class ManualClock implements Clock {
  time = EPOCH;
  private readonly timers: { at: number; callback: () => void; cancelled: boolean }[] = [];

  now(): string {
    return new Date(this.time).toISOString();
  }

  callLater(milliseconds: number, callback: () => void): Timer {
    const timer = { at: this.time + Math.max(0, milliseconds), callback, cancelled: false };
    this.timers.push(timer);
    return { cancel: () => { timer.cancelled = true; } };
  }

  async advance(milliseconds: number): Promise<void> {
    const target = this.time + milliseconds;
    for (let guard = 0; guard < 10_000; guard += 1) {
      const due = this.timers.filter(item => !item.cancelled && item.at <= target).sort((left, right) => left.at - right.at)[0];
      if (due === undefined) break;
      this.time = due.at;
      due.cancelled = true;
      due.callback();
      await flush();
    }
    if (this.time < target) this.time = target;
  }
}

function install(t: TestContext): ManualClock {
  const clock = new ManualClock();
  const previous = useClock(clock);
  t.after(() => useClock(previous));
  return clock;
}

async function flush(): Promise<void> {
  for (let index = 0; index < 6; index += 1) await Promise.resolve();
}

function origin(over: Partial<BackgroundOrigin> = {}): BackgroundOrigin {
  return {
    taskId: randomUUID(),
    branchId: 'branch-1',
    conversationKey: 'conv-1',
    turnId: 'turn-1',
    requestId: 'req-1',
    toolName: 'serve',
    allowDetach: true,
    ...over,
  };
}

/** A service start window of 1 s and a life of 60 s, both off the manual clock. */
function servicePolicy(over: Partial<BackgroundPolicy> = {}): BackgroundPolicy {
  return { foregroundTimeoutMs: 1_000, maxLifetimeMs: 60_000, kind: 'service', ...over };
}

type Service = {
  /** Resolves with the execution context the host work received. */
  started: Promise<BackgroundExecutionContext>;
  handle: NonNullable<ReturnType<BackgroundTasks['start']>>;
  /** Ends the host promise with a value; the manager sees it as the real exit. */
  release: (value: unknown) => void;
  /** Ends the host promise with a failure. */
  reject: (error: unknown) => void;
  /** How many times the host work was entered. */
  calls: () => number;
  id: string;
};

/** Start one controllable service through the manager. The host promise is held by a gate. */
function startService(tasks: BackgroundTasks, over: Partial<BackgroundPolicy> = {}, originOver: Partial<BackgroundOrigin> = {}): Service {
  const id = originOver.taskId ?? randomUUID();
  const started = Promise.withResolvers<BackgroundExecutionContext>();
  const gate = Promise.withResolvers<unknown>();
  let calls = 0;
  const handle = tasks.start(origin({ taskId: id, ...originOver }), servicePolicy(over), new AbortController().signal, context => {
    calls += 1;
    started.resolve(context);
    return gate.promise;
  });
  assert.ok(handle);
  return { id, handle, started: started.promise, release: gate.resolve, reject: gate.reject, calls: () => calls };
}

test('a declared service freezes its kind, enters identity data and exposes ready on the context type', () => {
  const declared = defineTool({
    name: 'serve',
    description: 'Serve.',
    parameters: { type: 'object' },
    execute: () => null,
    background: { kind: 'service', allowDetach: true },
  });
  assert.deepEqual(declared.background, { kind: 'service', allowDetach: true });
  assert.deepEqual(declaredToolBackground(declared.background), { allowDetach: true, kind: 'service' });
  const ordinary = defineTool({ name: 'serve', description: 'Serve.', parameters: { type: 'object' }, execute: () => null, background: { allowDetach: true } });
  assert.notEqual(definitionFingerprint(ordinary), definitionFingerprint(declared));
  for (const kind of ['task', 'Service', true, 1, null, {}]) {
    assert.throws(
      () => defineTool({ name: 'serve', description: 'Serve.', parameters: { type: 'object' }, execute: () => null, background: { kind } as unknown as ToolBackground }),
      (error: unknown) => error instanceof ServiceError && error.code === 'invalid-tool',
      `expected invalid-tool for kind ${JSON.stringify(kind)}`,
    );
  }
  const context: ToolContext = {
    callRef: 'call-1', name: 'serve', requestId: 'req-1', turnId: 'turn-1', configurationKey: null, generation: 0, parentConversationId: null,
  };
  assert.equal(context.ready, undefined);
});

test('ready is the start result: it frees the foreground, keeps the slot, and only publish makes it controllable', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(2);
  const service = startService(tasks);
  const context = await service.started;
  assert.equal(typeof context.ready, 'function');
  assert.equal(tasks.get(service.id), undefined, 'an unready service is not listed');
  // The start window passing does not stop a slow start.
  await clock.advance(5_000);
  assert.equal(context.signal.aborted, false);
  let settled = false;
  void service.handle.foreground.then(() => { settled = true; });
  await flush();
  assert.equal(settled, false, 'the foreground waits for ready');
  assert.equal(service.handle.publish(), false, 'publish before ready is refused');
  context.ready!({ url: 'http://127.0.0.1:1/' });
  assert.deepEqual(await service.handle.foreground, { kind: 'ready', value: { url: 'http://127.0.0.1:1/' } });
  assert.equal(tasks.get(service.id), undefined, 'ready alone does not publish');
  assert.equal(service.handle.publish(), true);
  assert.equal(tasks.get(service.id)?.status, 'running');
  assert.equal(tasks.hasActive(), true, 'a ready service still holds its slot');
  // The second ready changes nothing.
  context.ready!({ url: 'http://127.0.0.1:2/' });
  context.reportProgress('listening');
  assert.equal(tasks.get(service.id)?.progress, 'listening');
  // The real exit ends the task with its state, not a second result.
  service.release({ code: 0 });
  assert.deepEqual(await service.handle.exited, { value: { code: 0 } });
  const view = tasks.get(service.id);
  assert.deepEqual(
    { status: view?.status, result: view?.result },
    { status: 'completed', result: undefined },
  );
  assert.equal(tasks.hasActive(), false);
});

for (const mode of ['return', 'throw'] as const) {
  test(`a service can publish its actual terminal state after a synchronous ${mode} following ready`, async t => {
    install(t);
    const tasks = new BackgroundTasks(1);
    const service = origin();
    const failure = new ServiceError('service-exited', 500);
    const handle = tasks.start(service, servicePolicy(), new AbortController().signal, context => {
      context.ready!('up');
      if (mode === 'throw') throw failure;
      return 'gone';
    });
    assert.ok(handle);
    assert.deepEqual(await handle.foreground, { kind: 'ready', value: 'up' });
    assert.deepEqual(await handle.exited, mode === 'throw' ? { failure } : { value: 'gone' });
    assert.equal(tasks.hasActive(), false);
    assert.equal(tasks.get(service.taskId), undefined);
    assert.equal(handle.publish(), true);
    const view = tasks.get(service.taskId);
    assert.equal(view?.status, mode === 'throw' ? 'failed' : 'completed');
    assert.equal(view?.errorCode, mode === 'throw' ? failure.code : undefined);
    assert.equal(view?.result, undefined);
  });
}

test('ready supplies a snapshot taken before the host mutates its value and exits', async t => {
  install(t);
  const tasks = new BackgroundTasks(1);
  const value = { endpoint: { port: 1234 } };
  const handle = tasks.start(origin(), servicePolicy(), new AbortController().signal, context => {
    context.ready!(value);
    value.endpoint.port = 4321;
    return null;
  });
  assert.ok(handle);
  await handle.exited;
  assert.deepEqual(await handle.foreground, { kind: 'ready', value: { endpoint: { port: 1234 } } });
  handle.abandon();
  assert.equal(handle.publish(), false);
  const reusable = tasks.start(origin(), servicePolicy(), new AbortController().signal, () => null);
  assert.ok(reusable);
  await reusable.exited;
});

test('a pending ready handoff keeps its slot and can publish when the terminal cache is full', async t => {
  install(t);
  const tasks = new BackgroundTasks(2);
  const pending = startService(tasks);
  (await pending.started).ready!('up');
  for (let index = 0; index < 2; index += 1) {
    const handle = tasks.start(origin(), servicePolicy(), new AbortController().signal, context => {
      context.ready!('other');
      return null;
    });
    assert.ok(handle);
    await handle.exited;
    assert.equal(handle.publish(), true);
  }
  assert.equal(tasks.list().length, 2);

  pending.release(null);
  await pending.handle.exited;
  const other = startService(tasks);
  assert.equal(tasks.start(origin(), servicePolicy(), new AbortController().signal, () => null), null);
  assert.equal(pending.handle.publish(), true);
  assert.equal(tasks.get(pending.id)?.status, 'completed');
  assert.equal(tasks.list().length, 2);
  const reusable = tasks.start(origin(), servicePolicy(), new AbortController().signal, () => null);
  assert.ok(reusable);
  await reusable.exited;
  other.release(null);
  await other.handle.exited;
});

test('an exited service awaiting publication is reclaimed at its original lifetime', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const handle = tasks.start(origin(), servicePolicy({ maxLifetimeMs: 3_000 }), new AbortController().signal, context => {
    context.ready!('up');
    return null;
  });
  assert.ok(handle);
  await handle.exited;
  assert.equal(tasks.start(origin(), servicePolicy(), new AbortController().signal, () => null), null);
  await clock.advance(3_000);
  assert.equal(handle.publish(), false);
  const reusable = tasks.start(origin(), servicePolicy(), new AbortController().signal, () => null);
  assert.ok(reusable);
  await reusable.exited;
});

test('an owner stop during readiness capture wins over the reported value', async t => {
  install(t);
  const tasks = new BackgroundTasks(1);
  const owner = new AbortController();
  const handle = tasks.start(origin(), servicePolicy(), owner.signal, context => {
    context.ready!({
      toJSON() {
        owner.abort();
        return 'up';
      },
    });
    assert.equal(context.signal.aborted, true);
    return 'gone';
  });
  assert.ok(handle);
  assert.deepEqual(await handle.foreground, { kind: 'stopped', reason: 'cancelled' });
  assert.deepEqual(await handle.exited, { value: 'gone' });
  assert.equal(handle.publish(), false);
  assert.deepEqual(tasks.list(), []);
});

test('an owner stop between service exit and publication refuses the handoff', async t => {
  install(t);
  const tasks = new BackgroundTasks(1);
  const owner = new AbortController();
  const handle = tasks.start(origin(), servicePolicy(), owner.signal, context => {
    context.ready!('up');
    return 'gone';
  });
  assert.ok(handle);
  assert.deepEqual(await handle.foreground, { kind: 'ready', value: 'up' });
  await handle.exited;
  owner.abort();
  assert.equal(handle.publish(), false);
  handle.abandon();
  assert.deepEqual(tasks.list(), []);
});

test('an exit before ready is a failed start; the slot returns and nothing is published', async t => {
  install(t);
  const tasks = new BackgroundTasks(1);
  const service = startService(tasks);
  const context = await service.started;
  service.release({ pid: 1234 });
  assert.deepEqual(await service.handle.foreground, { kind: 'finished', outcome: { value: { pid: 1234 } } });
  assert.deepEqual(await service.handle.exited, { value: { pid: 1234 } });
  assert.equal(service.handle.publish(), false);
  assert.equal(tasks.get(service.id), undefined);
  assert.equal(tasks.hasActive(), false);
  assert.equal(context.signal.aborted, false);
  // A late ready after the exit is ignored: the table stays empty and nothing is published.
  context.ready!({ url: 'late' });
  await flush();
  assert.equal(tasks.get(service.id), undefined);
  assert.equal(service.handle.publish(), false);
});

test('a thrown start surfaces as the exit failure and never publishes', async t => {
  install(t);
  const tasks = new BackgroundTasks(1);
  const service = startService(tasks);
  await service.started;
  service.reject(new ServiceError('port-taken', 500));
  const foreground = await service.handle.foreground;
  assert.equal(foreground.kind, 'finished');
  if (foreground.kind !== 'finished' || 'failure' in foreground.outcome === false) assert.fail('expected a start failure');
  assert.equal((foreground.outcome as { failure: unknown }).failure instanceof ServiceError, true);
  assert.equal(((foreground.outcome as { failure: ServiceError }).failure).code, 'port-taken');
  const exited = await service.handle.exited;
  assert.ok('failure' in exited);
  assert.equal(service.handle.publish(), false);
  assert.equal(tasks.hasActive(), false);
});

test('a stop decided before the start cancels the task without entering the host, and settles both promises', async () => {
  const tasks = new BackgroundTasks(1);
  const controller = new AbortController();
  controller.abort();
  let calls = 0;
  const handle = tasks.start(origin(), servicePolicy(), controller.signal, () => {
    calls += 1;
    return 'never';
  });
  assert.ok(handle);
  assert.equal(calls, 0);
  assert.deepEqual(await handle.foreground, { kind: 'stopped', reason: 'cancelled' });
  const exited = await handle.exited;
  assert.ok('failure' in exited && exited.failure instanceof ServiceError && exited.failure.code === 'cancelled');
  assert.equal(handle.publish(), false);
  assert.equal(tasks.hasActive(), false);
});

test('a lifetime or an owner deadline that passes first aborts the process and drops a late ready', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const expiring = startService(tasks, { maxLifetimeMs: 10_000 });
  const first = await expiring.started;
  await clock.advance(10_000);
  assert.equal(first.signal.aborted, true);
  assert.equal(first.signal.reason, 'timed_out');
  assert.deepEqual(await expiring.handle.foreground, { kind: 'stopped', reason: 'timed_out' });
  first.ready!({ url: 'late' });
  expiring.release({ code: 1 });
  // An unpublished service that stopped is dropped once it really exits: the slot returns and nothing is left to control.
  assert.deepEqual(await expiring.handle.exited, { value: { code: 1 } });
  assert.equal(expiring.handle.publish(), false);
  assert.equal(tasks.get(expiring.id), undefined);
  assert.equal(tasks.hasActive(), false);

  const owner = new AbortController();
  const deadline = tasks.start(origin({ taskId: randomUUID() }), servicePolicy({ ownerDeadlineAt: new Date(EPOCH + 20_000).toISOString() }), owner.signal, () => new Promise(() => undefined));
  assert.ok(deadline);
  await clock.advance(20_000);
  assert.deepEqual(await deadline.foreground, { kind: 'stopped', reason: 'timed_out' });
});

test('cancel after publish stops a ready service; the slot stays until the real exit', async t => {
  install(t);
  const tasks = new BackgroundTasks(1);
  const service = startService(tasks);
  const context = await service.started;
  context.ready!('up');
  await service.handle.foreground;
  assert.equal(service.handle.publish(), true);
  tasks.cancel(service.id);
  assert.equal(tasks.get(service.id)?.status, 'stopping');
  assert.equal(tasks.hasActive(), true, 'a stopping service still holds its slot');
  assert.equal(context.signal.aborted, true);
  service.release('gone');
  assert.deepEqual(await service.handle.exited, { value: 'gone' });
  assert.equal(tasks.get(service.id)?.status, 'cancelled');
  assert.equal(tasks.hasActive(), false);
});

test('a ready value that cannot be staged is a failed start and stops the process', async t => {
  install(t);
  const tasks = new BackgroundTasks(1);
  const service = startService(tasks);
  const context = await service.started;
  const cyclic: Record<string, unknown> = {};
  cyclic.self = cyclic;
  const publications: boolean[] = [];
  context.ready!({
    toJSON() {
      publications.push(service.handle.publish());
      return cyclic;
    },
  });
  assert.deepEqual(publications, [false]);
  const foreground = await service.handle.foreground;
  assert.equal(foreground.kind, 'finished');
  if (foreground.kind !== 'finished') assert.fail('expected a failed start');
  assert.equal('failure' in foreground.outcome, true);
  assert.equal(((foreground.outcome as { failure: ServiceError }).failure).code, 'invalid-tool-result');
  assert.equal(context.signal.aborted, true);
  assert.equal(service.handle.publish(), false);
  service.release('stopped');
  await service.handle.exited;
  assert.equal(tasks.hasActive(), false);
});

test('an unpublished ready service can still be abandoned, and its exit returns the slot', async t => {
  install(t);
  const tasks = new BackgroundTasks(1);
  const service = startService(tasks);
  const context = await service.started;
  context.ready!('up');
  await service.handle.foreground;
  service.handle.abandon();
  assert.equal(context.signal.aborted, true);
  assert.equal(service.handle.publish(), false);
  service.release('stopped');
  await service.handle.exited;
  assert.equal(tasks.get(service.id), undefined);
  assert.equal(tasks.hasActive(), false);
});

test('detach keeps the original expiry and the service outlives its turn', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const service = startService(tasks);
  const context = await service.started;
  context.ready!('up');
  await service.handle.foreground;
  assert.equal(service.handle.publish(), true);
  const expiresAt = tasks.get(service.id)?.expiresAt;
  tasks.detach(service.id);
  assert.equal(tasks.get(service.id)?.retention, 'session');
  assert.equal(tasks.get(service.id)?.expiresAt, expiresAt);
  tasks.stopTurn('conv-1', 'turn-1');
  assert.equal(context.signal.aborted, false, 'a detached service is not its turn\'s to stop');
  await clock.advance(60_000);
  assert.equal(context.signal.aborted, true);
  assert.equal(context.signal.reason, 'timed_out');
  service.release('gone');
  await service.handle.exited;
  assert.equal(tasks.get(service.id)?.status, 'timed_out');
});

test('close aborts a ready service and reports an exit that ignores the stop as unconfirmed', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const stubborn = startService(tasks);
  const context = await stubborn.started;
  context.ready!('up');
  await stubborn.handle.foreground;
  assert.equal(stubborn.handle.publish(), true);
  // This process ignores the signal: the slot stays and close reports it.
  const closing = tasks.close();
  let closed = false;
  void closing.then(() => { closed = true; });
  await clock.advance(BACKGROUND_STOP_CONFIRM_MS + 1);
  assert.equal(await closing, false);
  assert.equal(closed, true);
  assert.equal(tasks.get(stubborn.id)?.stopUnconfirmed, true);
  assert.equal(tasks.hasActive(), true);
});

test('an ordinary background task keeps its handoff and staged result, and reports its exit outcome', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(2);
  const entered = Promise.withResolvers<BackgroundExecutionContext>();
  const gate = Promise.withResolvers<string>();
  const id = randomUUID();
  const handle = tasks.start(origin({ taskId: id }), { foregroundTimeoutMs: 1_000, maxLifetimeMs: 60_000 }, new AbortController().signal, context => {
    entered.resolve(context);
    return gate.promise;
  });
  assert.ok(handle);
  const context = await entered.promise;
  assert.equal(context.ready, undefined, 'ready is a service field only');
  await clock.advance(1_000);
  assert.deepEqual(await handle.foreground, { kind: 'handoff' });
  assert.equal(handle.publish(), true);
  assert.equal(tasks.get(id)?.status, 'running');
  gate.resolve('done');
  assert.deepEqual(await handle.exited, { value: 'done' });
  assert.deepEqual(tasks.get(id)?.result, { state: 'available', value: 'done' });
  assert.equal(tasks.get(id)?.status, 'completed');
});

/** A policy whose unconfirmed-stop notice counts; the work never settles, so the abort is ignored. */
function unconfirmedPolicy(over: Partial<BackgroundPolicy> = {}): { policy: BackgroundPolicy; notices: () => number } {
  let notices = 0;
  return { policy: { foregroundTimeoutMs: 60_000, maxLifetimeMs: 3_600_000, onStopUnconfirmed: () => { notices += 1; }, ...over }, notices: () => notices };
}

test('an unpublished task that ignores its stop tells the policy hook once, after the confirmation window', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const id = randomUUID();
  const entered = Promise.withResolvers<BackgroundExecutionContext>();
  const { policy, notices } = unconfirmedPolicy();
  const handle = tasks.start(origin({ taskId: id }), policy, new AbortController().signal, context => {
    entered.resolve(context);
    return new Promise(() => undefined);
  });
  assert.ok(handle);
  const context = await entered.promise;
  // The batch drops an unpublished task it can no longer commit.
  handle.abandon();
  assert.equal(context.signal.aborted, true);
  await clock.advance(BACKGROUND_STOP_CONFIRM_MS - 1);
  assert.equal(notices(), 0, 'the window has not passed');
  await clock.advance(1);
  assert.equal(notices(), 1);
  assert.equal(tasks.get(id), undefined, 'still unpublished, so no view carries the flag');
  assert.equal(tasks.hasActive(), true, 'the slot stays until the real exit');
  // Neither a repeated stop nor a later window notifies again.
  tasks.cancel(id);
  await clock.advance(BACKGROUND_STOP_CONFIRM_MS * 2);
  assert.equal(notices(), 1);
});

test('a starting service that ignores its stop reaches the same notice through the owner abort', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const owner = new AbortController();
  const entered = Promise.withResolvers<BackgroundExecutionContext>();
  const { policy, notices } = unconfirmedPolicy({ foregroundTimeoutMs: 1_000, maxLifetimeMs: 60_000, kind: 'service' });
  const handle = tasks.start(origin(), policy, owner.signal, context => {
    entered.resolve(context);
    return new Promise(() => undefined);
  });
  assert.ok(handle);
  const context = await entered.promise;
  owner.abort();
  assert.equal(context.signal.aborted, true);
  assert.deepEqual(await handle.foreground, { kind: 'stopped', reason: 'cancelled' });
  await clock.advance(BACKGROUND_STOP_CONFIRM_MS);
  assert.equal(notices(), 1);
  assert.equal(handle.publish(), false);
  assert.equal(tasks.hasActive(), true, 'the starting service keeps its slot until the real exit');
});

test('a task that leaves on the stop signal never notifies, and the slot returns with its exit', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const { policy, notices } = unconfirmedPolicy();
  const id = randomUUID();
  const handle = tasks.start(origin({ taskId: id }), policy, new AbortController().signal, context => new Promise(resolve => {
    context.signal.addEventListener('abort', () => resolve('left'), { once: true });
  }));
  assert.ok(handle);
  tasks.cancel(id);
  assert.deepEqual(await handle.exited, { value: 'left' });
  await clock.advance(BACKGROUND_STOP_CONFIRM_MS * 2);
  assert.equal(notices(), 0);
  assert.equal(tasks.hasActive(), false);
});

test('a published task carries the unconfirmed stop on its view and does not call the hook', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  let notices = 0;
  const service = startService(tasks, { onStopUnconfirmed: () => { notices += 1; } });
  const context = await service.started;
  context.ready!('up');
  await service.handle.foreground;
  assert.equal(service.handle.publish(), true);
  tasks.cancel(service.id);
  await clock.advance(BACKGROUND_STOP_CONFIRM_MS);
  assert.equal(tasks.get(service.id)?.stopUnconfirmed, true);
  assert.equal(notices, 0, 'a published task is observable without the hook');
});

test('close keeps its own result and still notifies an unpublished task that ignored the stop', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const { policy, notices } = unconfirmedPolicy();
  assert.ok(tasks.start(origin(), policy, new AbortController().signal, () => new Promise(() => undefined)));
  const closing = tasks.close();
  await clock.advance(BACKGROUND_STOP_CONFIRM_MS + 1);
  assert.equal(await closing, false);
  assert.equal(notices(), 1);
  assert.equal(tasks.hasActive(), true, 'an unconfirmed exit keeps its slot');
});

test('a hook that throws cannot break the close resolution', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  assert.ok(tasks.start(origin(), { foregroundTimeoutMs: 60_000, maxLifetimeMs: 3_600_000, onStopUnconfirmed: () => { throw new Error('report failed'); } }, new AbortController().signal, () => new Promise(() => undefined)));
  const closing = tasks.close();
  await clock.advance(BACKGROUND_STOP_CONFIRM_MS + 1);
  assert.equal(await closing, false);
});

test('a service tool is refused on a channel that enables only the background table', t => {
  // The start is an experiment of its own: the scheduler declaration is what
  // admits it, so a project-1-only channel keeps the tool out at assembly.
  const dataDir = mkdtempSync(join(tmpdir(), 'solaris-bg-service-closed-'));
  t.after(() => rmSync(dataDir, { recursive: true, force: true }));
  const tool = defineTool({ name: 'serve', description: 'Serve.', parameters: { type: 'object' }, execute: () => null, background: { kind: 'service' } });
  assert.throws(
    () => createAgentServer({
      dataDir,
      channels: [defineInteractiveChannel({ name: 'chat', version: '1', model: 'prov/text', instructions: 'Use the tools.', tools: ['serve'], background: {} })],
      providers: [PROVIDER],
      registeredTools: [tool],
      authorize: () => true,
      resolveCredential: () => 'secret',
      protocol: { async *stream() { yield { type: 'result' as const, text: '', stop: 'stop' as const }; } },
    }),
    (error: unknown) => error instanceof ServiceError && error.code === 'invalid-channel'
      && (error.details as { reason?: string } | undefined)?.reason === 'service-requires-tool-scheduling',
  );
});
