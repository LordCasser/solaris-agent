/** Direct lifecycle of the in-memory background task manager. */
import assert from 'node:assert/strict';
import test from 'node:test';
import type { TestContext } from 'node:test';
import { ServiceError } from '../src/errors/serviceError.js';
import {
  BACKGROUND_STOP_CONFIRM_MS,
  BackgroundTasks,
} from '../src/runtime/scheduler/background.js';
import type {
  BackgroundForeground,
  BackgroundOrigin,
  BackgroundPolicy,
  BackgroundStarted,
} from '../src/runtime/scheduler/background.js';
import { useClock } from '../src/util/time.js';
import type { Clock, Timer } from '../src/util/time.js';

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

  /** Move absolute time without running armed wake-ups. */
  elapse(milliseconds: number): void {
    this.time += milliseconds;
  }

  async advance(milliseconds: number): Promise<void> {
    const target = this.time + milliseconds;
    for (let guard = 0; guard < 10000; guard += 1) {
      const due = this.timers
        .filter(item => !item.cancelled && item.at <= target)
        .sort((left, right) => left.at - right.at)[0];
      if (due === undefined) break;
      this.time = due.at;
      due.cancelled = true;
      due.callback();
      await Promise.resolve();
      await Promise.resolve();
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

function origin(over: Partial<BackgroundOrigin> = {}): BackgroundOrigin {
  return {
    taskId: 'task-1',
    branchId: 'branch-1',
    conversationKey: 'conv-1',
    turnId: 'turn-1',
    requestId: 'req-1',
    toolName: 'shell',
    allowDetach: true,
    ...over,
  };
}

function policy(over: Partial<BackgroundPolicy> = {}): BackgroundPolicy {
  return { foregroundTimeoutMs: 1_000, maxLifetimeMs: 60_000, ...over };
}

function deferred<T>(): { promise: Promise<T>; resolve: (value: T) => void; reject: (error: unknown) => void } {
  let resolve: (value: T) => void = () => undefined;
  let reject: (error: unknown) => void = () => undefined;
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

async function flush(): Promise<void> {
  await Promise.resolve();
  await Promise.resolve();
}

function at(milliseconds: number): string {
  return new Date(EPOCH + milliseconds).toISOString();
}

test('a full manager admits nothing and does not call work', async t => {
  install(t);
  const tasks = new BackgroundTasks(1);
  const first = deferred<string>();
  let calls = 0;
  const started = tasks.start(origin(), policy(), new AbortController().signal, () => {
    calls += 1;
    return first.promise;
  });
  assert.ok(started);
  assert.equal(calls, 1);
  assert.equal(tasks.maxTasks(), 1);
  let secondCalls = 0;
  assert.equal(tasks.start(origin({ taskId: 'task-2' }), policy(), new AbortController().signal, () => {
    secondCalls += 1;
    return 'no';
  }), null);
  assert.equal(secondCalls, 0);
  first.resolve('ok');
  const foreground = await started.foreground;
  assert.deepEqual(foreground, { kind: 'finished', outcome: { value: 'ok' } });
  assert.equal(tasks.hasActive(), false);
  const resumed = tasks.start(origin({ taskId: 'task-3' }), policy(), new AbortController().signal, () => 'next');
  assert.ok(resumed);
  assert.deepEqual(await resumed.foreground, { kind: 'finished', outcome: { value: 'next' } });
});

test('a stop already decided does not execute work and settles the foreground', async t => {
  install(t);
  const tasks = new BackgroundTasks(1);
  const aborted = new AbortController();
  aborted.abort();
  let calls = 0;
  const started = tasks.start(origin(), policy(), aborted.signal, () => {
    calls += 1;
    return 'ran';
  });
  assert.ok(started);
  assert.equal(calls, 0);
  assert.deepEqual(await started.foreground, { kind: 'stopped', reason: 'cancelled' });
  assert.equal(started.publish(), false);
  assert.equal(tasks.hasActive(), false);
  assert.equal(tasks.list().length, 0);
  const due = tasks.start(
    origin({ taskId: 'task-2' }),
    policy({ ownerDeadlineAt: at(0), maxLifetimeMs: 60_000 }),
    new AbortController().signal,
    () => { calls += 1; return 'ran'; },
  );
  assert.ok(due);
  assert.equal(calls, 0);
  assert.deepEqual(await due.foreground, { kind: 'stopped', reason: 'timed_out' });
  assert.equal(tasks.hasActive(), false);
  assert.ok(tasks.start(origin({ taskId: 'task-3' }), policy(), new AbortController().signal, () => 'free'));
});

test('a deadline that has passed without its timer still rejects a late success', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const gate = deferred<{ n: number }>();
  let copies = 0;
  const value = { n: 1, toJSON(): { n: number } { copies += 1; return { n: this.n }; } };
  const started = tasks.start(
    origin(),
    policy({ ownerDeadlineAt: at(1_000), foregroundTimeoutMs: 30_000, maxLifetimeMs: 60_000 }),
    new AbortController().signal,
    () => gate.promise,
  );
  assert.ok(started);
  clock.elapse(1_000);
  gate.resolve(value);
  const foreground = await Promise.race([
    started.foreground,
    new Promise<BackgroundForeground>((_, reject) => {
      setTimeout(() => reject(new Error('foreground hung after an unscheduled deadline')), 1_000);
    }),
  ]);
  assert.deepEqual(foreground, { kind: 'stopped', reason: 'timed_out' });
  assert.equal(copies, 0);
  assert.equal(started.publish(), false);
  assert.equal(tasks.list().length, 0);
  assert.equal(tasks.hasActive(), false);
});

test('ordinary foreground success keeps the host value and does not snapshot it', async t => {
  install(t);
  const tasks = new BackgroundTasks(1);
  let copies = 0;
  const value = { n: 1, toJSON(): { n: number } { copies += 1; return { n: this.n }; } };
  const started = tasks.start(origin(), policy(), new AbortController().signal, () => value);
  assert.ok(started);
  const foreground = await started.foreground;
  assert.equal(copies, 0);
  assert.deepEqual(foreground, { kind: 'finished', outcome: { value } });
  if (foreground.kind !== 'finished' || !('value' in foreground.outcome)) assert.fail('expected the original value');
  assert.equal(foreground.outcome.value, value);
  const huge = 'a'.repeat((1024 * 1024) - 2);
  const large = tasks.start(origin({ taskId: 'task-2' }), policy(), new AbortController().signal, () => huge);
  assert.ok(large);
  assert.deepEqual(await large.foreground, { kind: 'finished', outcome: { value: huge } });
  assert.equal(tasks.list().length, 0);
});

test('handoff publishes the cached terminal and only then snapshots JSON', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const gate = deferred<{ n: number }>();
  let copies = 0;
  const value = { n: 1, toJSON(): { n: number } { copies += 1; return { n: this.n }; } };
  let seen = '';
  const started = tasks.start(origin(), policy(), new AbortController().signal, context => {
    seen = context.expiresAt;
    return gate.promise;
  });
  assert.ok(started);
  assert.equal(seen, at(60_000));
  await clock.advance(1_000);
  assert.deepEqual(await started.foreground, { kind: 'handoff' });
  assert.equal(copies, 0);
  assert.equal(tasks.list().length, 0);
  gate.resolve(value);
  await flush();
  assert.equal(copies, 1);
  value.n = 9;
  assert.equal(started.publish(), true);
  assert.equal(started.publish(), true);
  const view = tasks.get('task-1');
  assert.equal(view?.status, 'completed');
  assert.equal(view?.notified, false);
  assert.deepEqual(view?.result, { state: 'available', value: { n: 1 } });
  assert.notEqual(view?.result && view.result.state === 'available' ? view.result.value : undefined, value);
  assert.equal(tasks.hasActive(), false);
  assert.equal(tasks.start(origin({ taskId: 'task-2' }), policy(), new AbortController().signal, () => 'full'), null);
  tasks.consume('task-1');
  assert.deepEqual(tasks.get('task-1')?.result, { state: 'consumed' });
  const resumed = tasks.start(origin({ taskId: 'task-2' }), policy(), new AbortController().signal, () => 'free');
  assert.ok(resumed);
});

test('a handoff result over 1 MiB is a failed code and keeps no value', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const gate = deferred<string>();
  const started = tasks.start(origin(), policy(), new AbortController().signal, () => gate.promise);
  assert.ok(started);
  await clock.advance(1_000);
  await started.foreground;
  gate.resolve(`${'a'.repeat((1024 * 1024) - 2)}b`);
  await flush();
  assert.equal(started.publish(), true);
  const view = tasks.get('task-1');
  assert.equal(view?.status, 'failed');
  assert.equal(view?.errorCode, 'invalid-tool-result');
  assert.equal(view?.result, undefined);
  assert.equal(JSON.stringify(view).includes('aaaa'), false);
  assert.ok(tasks.start(origin({ taskId: 'task-2' }), policy(), new AbortController().signal, () => 'free'));
});

test('publish is refused once stop has won, and a cached handoff terminal still publishes', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(2);
  const owner = new AbortController();
  const stopped = deferred<string>();
  const started = tasks.start(origin(), policy(), owner.signal, () => stopped.promise);
  assert.ok(started);
  await clock.advance(1_000);
  await started.foreground;
  owner.abort();
  assert.equal(started.publish(), false);
  stopped.resolve('late');
  await flush();
  assert.equal(tasks.get('task-1'), undefined);
  const cached = deferred<string>();
  const other = tasks.start(origin({ taskId: 'task-2' }), policy(), new AbortController().signal, () => cached.promise);
  assert.ok(other);
  await clock.advance(1_000);
  await other.foreground;
  cached.resolve('kept');
  await flush();
  assert.equal(other.publish(), true);
  assert.deepEqual(tasks.get('task-2')?.result, { state: 'available', value: 'kept' });
});

test('failures stay on the foreground object and the view keeps only a bounded code', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const raw = new Error('boom secret');
  const thrown = tasks.start(origin(), policy(), new AbortController().signal, () => { throw raw; });
  assert.ok(thrown);
  assert.deepEqual(await thrown.foreground, { kind: 'finished', outcome: { failure: raw } });
  const gate = deferred<string>();
  const started = tasks.start(origin({ taskId: 'task-2' }), policy(), new AbortController().signal, () => gate.promise);
  assert.ok(started);
  await clock.advance(1_000);
  await started.foreground;
  gate.reject(new ServiceError('forbidden', 403, { secret: 'hidden' }));
  await flush();
  assert.equal(started.publish(), true);
  const view = tasks.get('task-2');
  assert.equal(view?.status, 'failed');
  assert.equal(view?.errorCode, 'forbidden');
  assert.equal(JSON.stringify(view).includes('hidden'), false);
  assert.equal(JSON.stringify(view).includes('secret'), false);
  const verbose = deferred<string>();
  const third = tasks.start(origin({ taskId: 'task-3' }), policy(), new AbortController().signal, () => verbose.promise);
  assert.ok(third);
  await clock.advance(1_000);
  await third.foreground;
  verbose.reject(new ServiceError('x'.repeat(200)));
  await flush();
  assert.equal(third.publish(), true);
  assert.equal(tasks.get('task-3')?.errorCode, 'tool-error');
});

test('progress is bounded and visible only after publish', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const gate = deferred<string>();
  const seen: string[] = [];
  tasks.subscribe(taskId => seen.push(taskId));
  const started = tasks.start(origin(), policy(), new AbortController().signal, context => {
    context.reportProgress('a'.repeat(1024));
    context.reportProgress('a'.repeat(1025));
    context.reportProgress('准备');
    return gate.promise;
  });
  assert.ok(started);
  assert.deepEqual(seen, []);
  await clock.advance(1_000);
  await started.foreground;
  assert.equal(started.publish(), true);
  assert.equal(tasks.get('task-1')?.progress, '准备');
  assert.deepEqual(seen, ['task-1']);
});

test('detach drops the owner and its deadline without moving expiresAt', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const owner = new AbortController();
  const gate = deferred<string>();
  const expires = at(60_000);
  const started = tasks.start(
    origin(),
    policy({ ownerDeadlineAt: at(5_000) }),
    owner.signal,
    () => gate.promise,
  );
  assert.ok(started);
  await clock.advance(1_000);
  await started.foreground;
  assert.equal(started.publish(), true);
  tasks.detach('task-1');
  tasks.detach('task-1');
  assert.equal(tasks.get('task-1')?.retention, 'session');
  assert.equal(tasks.get('task-1')?.expiresAt, expires);
  owner.abort();
  clock.elapse(5_000);
  gate.resolve('still');
  await flush();
  assert.equal(tasks.get('task-1')?.status, 'completed');
  tasks.detach('missing');
  tasks.detach('task-1');
  assert.equal(tasks.get('task-1')?.retention, 'session');
});

test('tightenDeadline only pulls the same request earlier', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(2);
  const gate = deferred<string>();
  const other = deferred<string>();
  const started = tasks.start(origin(), policy({ ownerDeadlineAt: at(30_000) }), new AbortController().signal, () => gate.promise);
  const detached = tasks.start(
    origin({ taskId: 'task-2', requestId: 'req-2' }),
    policy({ ownerDeadlineAt: at(30_000) }),
    new AbortController().signal,
    () => other.promise,
  );
  assert.ok(started);
  assert.ok(detached);
  await clock.advance(1_000);
  await started.foreground;
  await detached.foreground;
  assert.equal(started.publish(), true);
  assert.equal(detached.publish(), true);
  tasks.detach('task-2');
  tasks.tightenDeadline('req-1', 'not-a-deadline');
  tasks.tightenDeadline('req-1', at(40_000));
  tasks.tightenDeadline('req-2', at(2_000));
  tasks.tightenDeadline('req-1', at(2_000));
  await clock.advance(1_000);
  assert.equal(tasks.get('task-1')?.status, 'stopping');
  assert.equal(tasks.get('task-2')?.status, 'running');
  gate.resolve('late');
  await flush();
  assert.equal(tasks.get('task-1')?.status, 'timed_out');
  assert.equal(tasks.get('task-1')?.result, undefined);
});

test('cancel holds the slot until exit and reports an unconfirmed stop', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const gate = deferred<string>();
  const started = tasks.start(origin(), policy(), new AbortController().signal, context => {
    context.signal.addEventListener('abort', () => undefined);
    return gate.promise;
  });
  assert.ok(started);
  await clock.advance(1_000);
  await started.foreground;
  assert.equal(started.publish(), true);
  tasks.cancel('task-1');
  tasks.cancel('task-1');
  assert.equal(tasks.get('task-1')?.status, 'stopping');
  assert.equal(tasks.hasActive(), true);
  assert.equal(tasks.start(origin({ taskId: 'task-2' }), policy(), new AbortController().signal, () => 'no'), null);
  await clock.advance(BACKGROUND_STOP_CONFIRM_MS);
  assert.equal(tasks.get('task-1')?.status, 'stopping');
  assert.equal(tasks.get('task-1')?.stopUnconfirmed, true);
  gate.resolve('late');
  await flush();
  assert.equal(tasks.get('task-1')?.status, 'cancelled');
  assert.equal(tasks.get('task-1')?.result, undefined);
  assert.equal(tasks.get('task-1')?.stopUnconfirmed, undefined);
  assert.equal(tasks.hasActive(), false);
  assert.ok(tasks.start(origin({ taskId: 'task-2' }), policy(), new AbortController().signal, () => 'free'));
});

test('close returns true only after every running task has actually exited', async t => {
  install(t);
  const tasks = new BackgroundTasks(1);
  const started = tasks.start(origin(), policy(), new AbortController().signal, ({ signal }) => new Promise(resolve => {
    if (signal.aborted) resolve('gone');
    else signal.addEventListener('abort', () => resolve('gone'), { once: true });
  }));
  assert.ok(started);
  assert.equal(await tasks.close(), true);
  assert.equal(tasks.hasActive(), false);
  assert.equal(tasks.list().length, 0);
  assert.equal(tasks.start(origin({ taskId: 'task-2' }), policy(), new AbortController().signal, () => 'closed'), null);
});

test('close confirms responsive work and flags the rest on one grace', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(2);
  const responsive = tasks.start(origin(), policy(), new AbortController().signal, ({ signal }) => new Promise(resolve => {
    if (signal.aborted) resolve('gone');
    else signal.addEventListener('abort', () => resolve('gone'), { once: true });
  }));
  const stuckGate = deferred<string>();
  const stuck = tasks.start(origin({ taskId: 'task-2' }), policy(), new AbortController().signal, () => stuckGate.promise);
  assert.ok(responsive);
  assert.ok(stuck);
  await clock.advance(1_000);
  await responsive.foreground;
  await stuck.foreground;
  assert.equal(responsive.publish(), true);
  assert.equal(stuck.publish(), true);
  const closed = tasks.close(1_000);
  await clock.advance(1_000);
  assert.equal(await closed, false);
  assert.equal(tasks.get('task-1'), undefined);
  assert.equal(tasks.get('task-2')?.status, 'stopping');
  assert.equal(tasks.get('task-2')?.stopUnconfirmed, true);
  assert.equal(tasks.hasActive(), true);
  assert.equal(tasks.start(origin({ taskId: 'task-3' }), policy(), new AbortController().signal, () => 'closed'), null);
  stuckGate.resolve('late');
  await flush();
  assert.equal(tasks.hasActive(), false);
  assert.equal(await tasks.close(), true);
});

test('stopTurn stops and drops that turn, including a detached sibling left running', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(2);
  const turn = deferred<string>();
  const session = deferred<string>();
  const owned = tasks.start(origin(), policy(), new AbortController().signal, () => turn.promise);
  const detached = tasks.start(origin({ taskId: 'task-2' }), policy(), new AbortController().signal, () => session.promise);
  assert.ok(owned);
  assert.ok(detached);
  await clock.advance(1_000);
  await owned.foreground;
  await detached.foreground;
  assert.equal(owned.publish(), true);
  assert.equal(detached.publish(), true);
  tasks.detach('task-2');
  tasks.stopTurn('conv-1', 'turn-1');
  turn.resolve('ignored');
  await flush();
  assert.equal(tasks.get('task-1'), undefined);
  assert.equal(tasks.get('task-2')?.status, 'running');
  assert.equal(tasks.get('task-2')?.retention, 'session');
});

test('pure terminal metadata is capped and available results keep the quota', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(2);
  const gates = [deferred<string>(), deferred<string>(), deferred<string>()];
  const started: BackgroundStarted[] = [];
  for (let index = 0; index < 3; index += 1) {
    const handle = tasks.start(
      origin({ taskId: `fail-${index}` }),
      policy(),
      new AbortController().signal,
      () => gates[index]?.promise,
    );
    assert.ok(handle);
    started.push(handle);
    await clock.advance(1_000);
    await handle.foreground;
    gates[index]?.reject(new Error(`secret-${index}`));
    await flush();
    assert.equal(handle.publish(), true);
  }
  tasks.markNotified('fail-0');
  assert.equal(tasks.get('fail-0'), undefined);
  assert.equal(tasks.get('fail-1')?.errorCode, 'tool-error');
  assert.equal(tasks.get('fail-2')?.errorCode, 'tool-error');
  assert.equal(JSON.stringify(tasks.list()).includes('secret'), false);
  const values = [deferred<string>(), deferred<string>()];
  const held: BackgroundStarted[] = [];
  for (const [index, gate] of values.entries()) {
    const handle = tasks.start(
      origin({ taskId: `value-${index}` }),
      policy(),
      new AbortController().signal,
      () => gate.promise,
    );
    assert.ok(handle);
    held.push(handle);
    await clock.advance(1_000);
    await handle.foreground;
  }
  values[0]?.resolve('one');
  values[1]?.resolve('two');
  await flush();
  assert.equal(held[0]?.publish(), true);
  assert.equal(held[1]?.publish(), true);
  assert.equal(tasks.start(origin({ taskId: 'value-2' }), policy(), new AbortController().signal, () => 'no'), null);
  tasks.consume('value-0');
  tasks.markNotified('fail-1');
  const extra = deferred<string>();
  const third = tasks.start(origin({ taskId: 'fail-3' }), policy(), new AbortController().signal, () => extra.promise);
  assert.ok(third);
  await clock.advance(1_000);
  await third.foreground;
  extra.reject(new Error('secret-3'));
  await flush();
  assert.equal(third.publish(), true);
  assert.equal(tasks.get('value-0'), undefined);
  assert.equal(tasks.get('fail-1'), undefined);
  assert.deepEqual(tasks.get('value-1')?.result, { state: 'available', value: 'two' });
  assert.equal(tasks.get('fail-3')?.status, 'failed');
});

test('markNotified sticks to the current terminal and is not consume', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const gate = deferred<string>();
  const started = tasks.start(origin(), policy(), new AbortController().signal, () => gate.promise);
  assert.ok(started);
  tasks.markNotified('task-1');
  await clock.advance(1_000);
  await started.foreground;
  assert.equal(started.publish(), true);
  tasks.markNotified('task-1');
  gate.resolve('done');
  await flush();
  tasks.markNotified('task-1');
  assert.equal(tasks.get('task-1')?.notified, true);
  tasks.consume('task-1');
  assert.equal(tasks.get('task-1')?.notified, true);
  assert.deepEqual(tasks.get('task-1')?.result, { state: 'consumed' });
  tasks.markNotified('missing');
});

test('list returns metadata while get returns an independent result and the formatter', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  let calls = 0;
  const toModel = (value: unknown): string => {
    calls += 1;
    return String(value);
  };
  const gate = deferred<{ body: string }>();
  const started = tasks.start(origin(), policy({ toModel }), new AbortController().signal, () => gate.promise);
  assert.ok(started);
  await clock.advance(1_000);
  await started.foreground;
  gate.resolve({ body: 'staged body' });
  await flush();
  assert.equal(started.publish(), true);
  const [listed] = tasks.list();
  assert.ok(listed);
  assert.equal(listed.status, 'completed');
  assert.equal(listed.origin.toolName, 'shell');
  assert.equal('result' in listed, false);
  assert.equal('toModel' in listed, false);
  const view = tasks.get('task-1');
  assert.equal(view?.toModel, toModel);
  assert.equal(Object.keys(view ?? {}).includes('toModel'), false);
  assert.deepEqual(view?.result, { state: 'available', value: { body: 'staged body' } });
  assert.ok(view?.result?.state === 'available');
  (view.result.value as { body: string }).body = 'mutated';
  assert.deepEqual(tasks.get('task-1')?.result, { state: 'available', value: { body: 'staged body' } });
  assert.equal(calls, 0);
});

test('waiters see changes, and a throwing waiter does not block settle', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const seen: string[] = [];
  const unsubscribe = tasks.subscribe(() => { throw new Error('observer'); });
  tasks.subscribe(taskId => seen.push(taskId));
  const gate = deferred<string>();
  const started = tasks.start(origin(), policy(), new AbortController().signal, () => gate.promise);
  assert.ok(started);
  await clock.advance(1_000);
  await started.foreground;
  assert.equal(started.publish(), true);
  assert.deepEqual(seen, ['task-1']);
  unsubscribe();
  const after: string[] = [];
  const stop = tasks.subscribe(taskId => after.push(taskId));
  gate.resolve('done');
  await flush();
  assert.deepEqual(seen, ['task-1', 'task-1']);
  assert.deepEqual(after, ['task-1']);
  stop();
  tasks.consume('task-1');
  assert.deepEqual(after, ['task-1']);
  assert.equal(tasks.get('task-1')?.status, 'completed');
});

test('abandon drops an unpublished handoff and a later foreground timer does not rewrite success', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(1);
  const abandoned = deferred<string>();
  const started = tasks.start(origin(), policy(), new AbortController().signal, () => abandoned.promise);
  assert.ok(started);
  await clock.advance(1_000);
  await started.foreground;
  started.abandon();
  assert.equal(started.publish(), false);
  abandoned.resolve('nope');
  await flush();
  assert.equal(tasks.list().length, 0);
  assert.equal(tasks.hasActive(), false);
  const early = tasks.start(origin({ taskId: 'task-2' }), policy({ foregroundTimeoutMs: 50 }), new AbortController().signal, () => 'now');
  assert.ok(early);
  assert.deepEqual(await early.foreground, { kind: 'finished', outcome: { value: 'now' } });
  await clock.advance(50);
  assert.equal(tasks.list().length, 0);
});

test('duplicate ids and a disallowed detach do nothing', async t => {
  const clock = install(t);
  const tasks = new BackgroundTasks(2);
  const gate = deferred<string>();
  let calls = 0;
  const started = tasks.start(origin({ allowDetach: false }), policy(), new AbortController().signal, () => gate.promise);
  assert.ok(started);
  assert.equal(tasks.start(origin(), policy(), new AbortController().signal, () => {
    calls += 1;
    return 'dup';
  }), null);
  assert.equal(calls, 0);
  await clock.advance(1_000);
  await started.foreground;
  assert.equal(started.publish(), true);
  tasks.detach('task-1');
  assert.equal(tasks.get('task-1')?.retention, 'turn');
});
