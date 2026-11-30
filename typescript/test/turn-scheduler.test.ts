import assert from 'node:assert/strict';
import test from 'node:test';

import { TurnScheduler } from '../src/runtime/scheduler/turnScheduler.js';
import type { ScheduledCall, ScheduledCallSnapshot, TurnSchedulerError } from '../src/runtime/scheduler/turnScheduler.js';

type Start = [callRef: string, queueId: number | undefined];

function hold(starts: Start[], callRef: string, mode: ScheduledCall['mode'] = 'parallel', queueId?: number) {
  const done = Promise.withResolvers<void>();
  let signal: AbortSignal | undefined;
  const call: ScheduledCall = {
    callRef, mode, queueId,
    start: (assignedQueue, executionSignal) => {
      starts.push([callRef, assignedQueue]);
      signal = executionSignal;
      return done.promise;
    },
  };
  return {
    call,
    done,
    get signal(): AbortSignal {
      assert.ok(signal, `${callRef} must have started`);
      return signal;
    },
  };
}

async function finish(held: ReturnType<typeof hold>): Promise<void> {
  held.done.resolve();
  await held.done.promise;
}

test('N=8 assigns the oldest unbound calls as individual queues free up', async () => {
  const scheduler = new TurnScheduler(8);
  const starts: Start[] = [];
  const occupied = Array.from({ length: 8 }, (_, index) => hold(starts, `busy-${index + 1}`, 'parallel', index + 1));
  const first = hold(starts, 'first');
  const second = hold(starts, 'second');
  scheduler.admit(occupied.map(item => item.call));
  scheduler.admit([first.call, second.call]);

  assert.deepEqual(starts, occupied.map(({ call }) => [call.callRef, call.queueId]));
  assert.deepEqual(scheduler.snapshot().slice(-2), [
    { callRef: 'first', state: 'queued' },
    { callRef: 'second', state: 'queued' },
  ]);

  await finish(occupied[5]);
  assert.deepEqual(starts.slice(8), [['first', 6]]);
  assert.equal(scheduler.snapshot().filter(call => call.state === 'running').length, 8);
  await finish(occupied[1]);
  assert.deepEqual(starts.slice(8), [['first', 6], ['second', 2]]);
  assert.equal(scheduler.snapshot().filter(call => call.state === 'running').length, 8);

  await Promise.all([...occupied, first, second].map(finish));
  assert.deepEqual(scheduler.snapshot(), []);
});

test('dispatch registers the whole batch and prefers completely empty queues while preserving explicit FIFO', async () => {
  const scheduler = new TurnScheduler(3);
  const starts: Start[] = [];
  const first = hold(starts, 'first');
  const explicit = hold(starts, 'explicit', 'parallel', 1);
  const check = hold(starts, 'check', 'parallel', 1);
  const independent = hold(starts, 'independent');
  const follow = hold(starts, 'follow', 'parallel', 1);
  let atFirstStart: ScheduledCallSnapshot[] | undefined;
  const start = first.call.start;
  first.call.start = (queueId, signal) => {
    atFirstStart = scheduler.snapshot();
    scheduler.admit([follow.call]);
    return start(queueId, signal);
  };
  scheduler.admit([first.call, explicit.call, check.call, independent.call]);

  assert.deepEqual(atFirstStart, [
    { callRef: 'first', queueId: 2, state: 'running' },
    { callRef: 'explicit', queueId: 1, state: 'queued' },
    { callRef: 'check', queueId: 1, state: 'queued' },
    { callRef: 'independent', state: 'queued' },
  ]);
  assert.deepEqual(starts, [['first', 2], ['explicit', 1], ['independent', 3]]);
  await finish(explicit);
  assert.deepEqual(starts.slice(3), [['check', 1]]);
  await finish(check);
  assert.deepEqual(starts.slice(3), [['check', 1], ['follow', 1]]);
  await Promise.all([first, independent, follow].map(finish));
  assert.deepEqual(scheduler.snapshot(), []);
});

test('N=1 makes progress past a later explicit reservation and holds force until its matching release', async () => {
  const scheduler = new TurnScheduler(1);
  const starts: Start[] = [];
  const busy = hold(starts, 'busy');
  const before = hold(starts, 'before');
  const force = hold(starts, 'force', 'force');
  const tail = hold(starts, 'tail', 'parallel', 1);
  scheduler.admit([busy.call]);
  scheduler.admit([before.call, force.call, tail.call]);
  assert.equal(scheduler.release('force'), false);

  await finish(busy);
  assert.deepEqual(starts, [['busy', 1], ['before', 1]]);
  await finish(before);
  assert.deepEqual(starts.slice(2), [['force', 1]]);
  assert.equal(scheduler.release('force'), false);
  await finish(force);
  assert.deepEqual(scheduler.snapshot(), [
    { callRef: 'force', queueId: 1, state: 'awaiting-send' },
    { callRef: 'tail', queueId: 1, state: 'queued' },
  ]);

  assert.equal(scheduler.release('tail'), false);
  assert.equal(scheduler.cancel('force'), false);
  assert.equal(scheduler.release('force'), true);
  assert.equal(scheduler.release('force'), false);
  assert.deepEqual(starts.slice(3), [['tail', 1]]);
  await finish(tail);
});

test('serial drains earlier calls and holds later ordinary work and controls until completion', async () => {
  const scheduler = new TurnScheduler(2);
  const starts: Start[] = [];
  const first = hold(starts, 'first');
  const second = hold(starts, 'second');
  const serial = hold(starts, 'serial', 'serial', 2);
  const control = hold(starts, 'control', 'control');
  const tail = hold(starts, 'tail', 'parallel', 1);
  scheduler.admit([first.call, second.call, serial.call, control.call, tail.call]);
  assert.deepEqual(starts, [['first', 1], ['second', 2]]);
  await finish(second);
  assert.equal(starts.length, 2);
  await finish(first);
  assert.deepEqual(starts.slice(2), [['serial', 2]]);
  await finish(serial);
  assert.deepEqual(starts.slice(3), [['control', undefined]]);
  await finish(control);
  assert.deepEqual(starts.slice(4), [['tail', 1]]);
  await finish(tail);
});

test('a control wait runs with a full pool, lets its older queued target enter and holds its own tail', async () => {
  const scheduler = new TurnScheduler(1);
  const starts: Start[] = [];
  const preceding = hold(starts, 'preceding', 'parallel', 1);
  const target = hold(starts, 'target', 'parallel', 1);
  const wait = hold(starts, 'wait', 'control');
  const tail = hold(starts, 'tail');
  scheduler.admit([preceding.call, target.call, wait.call, tail.call]);
  assert.deepEqual(starts, [['preceding', 1], ['wait', undefined]]);
  assert.deepEqual(scheduler.snapshot(), [
    { callRef: 'preceding', queueId: 1, state: 'running' },
    { callRef: 'target', queueId: 1, state: 'queued' },
    { callRef: 'wait', state: 'running' },
    { callRef: 'tail', state: 'queued' },
  ]);

  await finish(preceding);
  assert.deepEqual(starts.slice(2), [['target', 1]]);
  await finish(target);
  assert.equal(starts.length, 3);
  await finish(wait);
  assert.deepEqual(starts.slice(3), [['tail', 1]]);
  await finish(tail);
});

test('a queued control honors its explicit queue and waits for an older force send', async () => {
  const scheduler = new TurnScheduler(2);
  const starts: Start[] = [];
  const force = hold(starts, 'force', 'force');
  const target = hold(starts, 'target', 'parallel', 1);
  const other = hold(starts, 'other', 'parallel', 2);
  const wait = hold(starts, 'wait', 'control', 1);
  const tail = hold(starts, 'tail', 'parallel', 1);
  scheduler.admit([force.call, target.call, other.call, wait.call, tail.call]);
  await finish(force);
  assert.deepEqual(starts, [['force', 1]]);

  assert.equal(scheduler.release('force'), true);
  assert.deepEqual(starts.slice(1), [['target', 1], ['other', 2]]);
  await finish(target);
  assert.deepEqual(starts.slice(3), [['wait', 1]]);
  assert.deepEqual(scheduler.snapshot().map(item => item.state), ['running', 'running', 'queued']);
  await finish(wait);
  assert.deepEqual(starts.slice(4), [['tail', 1]]);
  await Promise.all([other, tail].map(finish));
});

test('queued cancellation finishes its callback before starting new work and running cancellation retains the slot', async () => {
  const scheduler = new TurnScheduler(2);
  const starts: Start[] = [];
  const busy = hold(starts, 'busy', 'parallel', 1);
  const cancelled = hold(starts, 'cancelled', 'control', 1);
  const tail = hold(starts, 'tail', 'parallel', 2);
  const reentrant = hold(starts, 'reentrant', 'parallel', 1);
  let cancelledCount = 0;
  let startsDuringCancel: Start[] | undefined;
  cancelled.call.cancelQueued = () => {
    cancelledCount++;
    scheduler.admit([reentrant.call]);
    startsDuringCancel = [...starts];
  };
  scheduler.admit([busy.call, cancelled.call, tail.call]);

  assert.equal(scheduler.cancel('cancelled'), true);
  assert.equal(scheduler.cancel('cancelled'), false);
  assert.equal(cancelledCount, 1);
  assert.deepEqual(startsDuringCancel, [['busy', 1]]);
  assert.deepEqual(starts, [['busy', 1], ['tail', 2]]);
  assert.equal(scheduler.cancel('busy'), true);
  assert.equal(scheduler.cancel('busy'), false);
  assert.equal(busy.signal.aborted, true);
  assert.equal(scheduler.snapshot().find(item => item.callRef === 'busy')?.state, 'running');
  assert.equal(starts.length, 2);

  await finish(busy);
  assert.deepEqual(starts.slice(2), [['reentrant', 1]]);
  await Promise.all([tail, reentrant].map(finish));
});

test('stop aborts running ordinary and control work, cancels queued calls once and holds until work settles', async () => {
  const scheduler = new TurnScheduler(1);
  const starts: Start[] = [];
  const busy = hold(starts, 'busy');
  const wait = hold(starts, 'wait', 'control');
  const tail = hold(starts, 'tail');
  let queuedCancels = 0;
  tail.call.cancelQueued = () => { queuedCancels++; };
  scheduler.admit([busy.call, wait.call, tail.call]);

  scheduler.stop();
  scheduler.stop();
  assert.equal(busy.signal.aborted, true);
  assert.equal(wait.signal.aborted, true);
  assert.equal(queuedCancels, 1);
  assert.deepEqual(scheduler.snapshot(), [
    { callRef: 'busy', queueId: 1, state: 'running' },
    { callRef: 'wait', state: 'running' },
  ]);
  assert.throws(() => scheduler.admit([hold(starts, 'late').call]), /scheduler is stopped/i);
  await Promise.all([busy, wait].map(finish));
  assert.deepEqual(starts, [['busy', 1], ['wait', undefined]]);
  assert.deepEqual(scheduler.snapshot(), []);
});

test('a stop inside start takes precedence over a ready sibling', async () => {
  const scheduler = new TurnScheduler(2);
  const starts: Start[] = [];
  const first = hold(starts, 'first');
  const tail = hold(starts, 'tail');
  let cancelled = false;
  tail.call.cancelQueued = () => { cancelled = true; };
  const start = first.call.start;
  first.call.start = (queueId, signal) => {
    const result = start(queueId, signal);
    scheduler.stop();
    return result;
  };
  scheduler.admit([first.call, tail.call]);
  assert.equal(first.signal.aborted, true);
  assert.equal(cancelled, true);
  await finish(first);
  assert.deepEqual(starts, [['first', 1]]);
  assert.deepEqual(scheduler.snapshot(), []);
});

test('stop invalidates force release both during execution and while awaiting transport', async () => {
  for (const alreadyAwaitingSend of [false, true]) {
    const scheduler = new TurnScheduler(1);
    const starts: Start[] = [];
    const force = hold(starts, 'force', 'force');
    const tail = hold(starts, 'tail');
    scheduler.admit([force.call, tail.call]);
    if (alreadyAwaitingSend) {
      await finish(force);
      assert.equal(scheduler.snapshot()[0]?.state, 'awaiting-send');
    }
    scheduler.stop();
    assert.equal(scheduler.release('force'), false);
    if (!alreadyAwaitingSend) await finish(force);
    assert.deepEqual(starts, [['force', 1]]);
    assert.deepEqual(scheduler.snapshot(), []);
  }
});

test('synchronous start and cancellation callback failures reach the same error channel after closing', () => {
  const scheduler = new TurnScheduler(2);
  const starts: Start[] = [];
  const startError = new Error('dispatch commit failed');
  const cancelError = new Error('cancel commit failed');
  const broken = hold(starts, 'broken');
  const tail = hold(starts, 'tail');
  let signal: AbortSignal | undefined;
  const errors: TurnSchedulerError[] = [];
  const errorSnapshots: ScheduledCallSnapshot[][] = [];
  broken.call.start = (_queueId, startedSignal) => {
    signal = startedSignal;
    throw startError;
  };
  tail.call.cancelQueued = () => { throw cancelError; };
  scheduler.subscribeErrors(() => { throw new Error('error listener failed'); });
  const unsubscribe = scheduler.subscribeErrors(event => {
    errors.push(event);
    errorSnapshots.push(scheduler.snapshot());
  });

  scheduler.admit([broken.call, tail.call]);
  assert.equal(signal?.aborted, true);
  assert.deepEqual(starts, []);
  assert.deepEqual(errors, [
    { phase: 'start', callRef: 'broken', error: startError },
    { phase: 'cancelQueued', callRef: 'tail', error: cancelError },
  ]);
  assert.deepEqual(errorSnapshots, [[], []]);
  unsubscribe();
});

test('a rejected start closes dispatch and aborts other live work without losing the error', async () => {
  const scheduler = new TurnScheduler(2);
  const starts: Start[] = [];
  const first = hold(starts, 'first');
  const other = hold(starts, 'other');
  const tail = hold(starts, 'tail');
  const errors: TurnSchedulerError[] = [];
  const failure = new Error('start rejected');
  scheduler.subscribeErrors(event => errors.push(event));
  scheduler.admit([first.call, other.call, tail.call]);

  first.done.reject(failure);
  await assert.rejects(first.done.promise, failure);
  assert.deepEqual(starts, [['first', 1], ['other', 2]]);
  assert.deepEqual(errors, [{ phase: 'start', callRef: 'first', error: failure }]);
  assert.deepEqual(scheduler.snapshot(), [{ callRef: 'other', queueId: 2, state: 'running' }]);
  assert.equal(other.signal.aborted, true);
  await finish(other);
  assert.deepEqual(scheduler.snapshot(), []);
});

test('a queued cancellation callback failure cannot dispatch any work it just unblocked', async () => {
  const scheduler = new TurnScheduler(2);
  const starts: Start[] = [];
  const first = hold(starts, 'first', 'parallel', 1);
  const wait = hold(starts, 'wait', 'control', 1);
  const tail = hold(starts, 'tail', 'parallel', 2);
  const failure = new Error('cancel rejected');
  const errors: TurnSchedulerError[] = [];
  wait.call.cancelQueued = () => { throw failure; };
  scheduler.subscribeErrors(event => errors.push(event));
  scheduler.admit([first.call, wait.call, tail.call]);

  assert.equal(scheduler.cancel('wait'), true);
  assert.equal(first.signal.aborted, true);
  assert.deepEqual(starts, [['first', 1]]);
  assert.deepEqual(errors, [{ phase: 'cancelQueued', callRef: 'wait', error: failure }]);
  await finish(first);
});

test('subscribers can reenter, unsubscribe and fail without disturbing other observers or dispatch', async () => {
  const scheduler = new TurnScheduler(2);
  const starts: Start[] = [];
  const first = hold(starts, 'first');
  const second = hold(starts, 'second');
  const errors: TurnSchedulerError[] = [];
  const observed: ScheduledCallSnapshot[][] = [];
  const failure = new Error('state observer failed');
  let calls = 0;
  const stopErrors = scheduler.subscribeErrors(event => errors.push(event));
  const stopFailingObserver = scheduler.subscribe(() => {
    calls++;
    stopFailingObserver();
    scheduler.admit([second.call]);
    throw failure;
  });
  const unsubscribe = scheduler.subscribe(() => observed.push(scheduler.snapshot()));
  scheduler.admit([first.call]);

  assert.equal(calls, 1);
  assert.deepEqual(starts, [['first', 1], ['second', 2]]);
  assert.deepEqual(errors, [{ phase: 'subscribe', error: failure }]);
  assert.deepEqual(observed.at(-1), [
    { callRef: 'first', queueId: 1, state: 'running' },
    { callRef: 'second', queueId: 2, state: 'running' },
  ]);
  unsubscribe();
  stopErrors();
  const count = observed.length;
  await Promise.all([first, second].map(finish));
  assert.equal(observed.length, count);
});

test('invalid or duplicate registrations leave no partially admitted calls and no second entry', async () => {
  const scheduler = new TurnScheduler(1);
  const starts: Start[] = [];
  const first = hold(starts, 'first');
  const invalid = hold(starts, 'invalid', 'parallel', 2);
  assert.throws(() => scheduler.admit([first.call, invalid.call]), RangeError);
  assert.throws(() => scheduler.admit([first.call, first.call]), /already admitted/);
  assert.deepEqual(scheduler.snapshot(), []);
  assert.deepEqual(starts, []);

  scheduler.admit([first.call]);
  await finish(first);
  assert.throws(() => scheduler.admit([first.call]), /already admitted/);
  assert.deepEqual(starts, [['first', 1]]);
});
