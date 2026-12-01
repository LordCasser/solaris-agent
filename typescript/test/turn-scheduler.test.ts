import assert from 'node:assert/strict';
import test from 'node:test';

import { TurnScheduler } from '../src/runtime/scheduler/turnScheduler.js';
import type { ScheduledCall, ScheduledCallSnapshot, TurnSchedulerError } from '../src/runtime/scheduler/turnScheduler.js';

function hold(starts: string[], callRef: string, mode: ScheduledCall['mode'] = 'parallel') {
  const done = Promise.withResolvers<void>();
  let signal: AbortSignal | undefined;
  const call: ScheduledCall = {
    callRef,
    mode,
    start: executionSignal => {
      starts.push(callRef);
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

test('N=8 assigns the oldest queued calls as pool slots free up', async () => {
  const scheduler = new TurnScheduler(8);
  const starts: string[] = [];
  const occupied = Array.from({ length: 8 }, (_, index) => hold(starts, `busy-${index + 1}`));
  const first = hold(starts, 'first');
  const second = hold(starts, 'second');
  scheduler.admit(occupied.map(item => item.call));
  scheduler.admit([first.call, second.call]);

  assert.deepEqual(starts, occupied.map(({ call }) => call.callRef));
  assert.deepEqual(scheduler.snapshot().slice(-2), [
    { callRef: 'first', state: 'queued' },
    { callRef: 'second', state: 'queued' },
  ]);

  await finish(occupied[5]!);
  assert.deepEqual(starts.slice(8), ['first']);
  assert.equal(scheduler.snapshot().filter(call => call.state === 'running').length, 8);
  await finish(occupied[1]!);
  assert.deepEqual(starts.slice(8), ['first', 'second']);
  assert.equal(scheduler.snapshot().filter(call => call.state === 'running').length, 8);

  await Promise.all([...occupied, first, second].map(finish));
  assert.deepEqual(scheduler.snapshot(), []);
});

test('dispatch registers the whole batch before starting the first call and honors FIFO across reentrant admissions', async () => {
  const scheduler = new TurnScheduler(2);
  const starts: string[] = [];
  const first = hold(starts, 'first');
  const second = hold(starts, 'second');
  const third = hold(starts, 'third');
  const follow = hold(starts, 'follow');
  let atFirstStart: ScheduledCallSnapshot[] | undefined;
  const start = first.call.start;
  first.call.start = signal => {
    atFirstStart = scheduler.snapshot();
    scheduler.admit([follow.call]);
    return start(signal);
  };
  scheduler.admit([first.call, second.call, third.call]);

  assert.deepEqual(atFirstStart, [
    { callRef: 'first', state: 'running' },
    { callRef: 'second', state: 'queued' },
    { callRef: 'third', state: 'queued' },
  ]);
  assert.deepEqual(starts, ['first', 'second']);
  await finish(second);
  assert.deepEqual(starts.slice(2), ['third']);
  await finish(third);
  assert.deepEqual(starts.slice(2), ['third', 'follow']);
  await Promise.all([first, follow].map(finish));
  assert.deepEqual(scheduler.snapshot(), []);
});

test('serial drains earlier calls and holds later ordinary work and controls until completion', async () => {
  const scheduler = new TurnScheduler(2);
  const starts: string[] = [];
  const first = hold(starts, 'first');
  const second = hold(starts, 'second');
  const serial = hold(starts, 'serial', 'serial');
  const control = hold(starts, 'control', 'control');
  const tail = hold(starts, 'tail');
  scheduler.admit([first.call, second.call, serial.call, control.call, tail.call]);
  assert.deepEqual(starts, ['first', 'second']);
  await finish(second);
  assert.equal(starts.length, 2);
  await finish(first);
  assert.deepEqual(starts.slice(2), ['serial']);
  await finish(serial);
  assert.deepEqual(starts.slice(3), ['control']);
  await finish(control);
  assert.deepEqual(starts.slice(4), ['tail']);
  await finish(tail);
});

test('a control wait runs with a full pool, lets its older queued target enter and holds its own tail', async () => {
  const scheduler = new TurnScheduler(1);
  const starts: string[] = [];
  const preceding = hold(starts, 'preceding');
  const target = hold(starts, 'target');
  const wait = hold(starts, 'wait', 'control');
  const tail = hold(starts, 'tail');
  scheduler.admit([preceding.call, target.call, wait.call, tail.call]);
  assert.deepEqual(starts, ['preceding', 'wait']);
  assert.deepEqual(scheduler.snapshot(), [
    { callRef: 'preceding', state: 'running' },
    { callRef: 'target', state: 'queued' },
    { callRef: 'wait', state: 'running' },
    { callRef: 'tail', state: 'queued' },
  ]);

  await finish(preceding);
  assert.deepEqual(starts.slice(2), ['target']);
  await finish(target);
  assert.equal(starts.length, 3);
  await finish(wait);
  assert.deepEqual(starts.slice(3), ['tail']);
  await finish(tail);
});

test('suspendForApproval releases its pool slot immediately and resumeApproved re-acquires a slot', async () => {
  const scheduler = new TurnScheduler(1);
  const starts: string[] = [];
  const approvalDone = Promise.withResolvers<void>();
  const resumedDone = Promise.withResolvers<void>();
  const first: ScheduledCall = {
    callRef: 'needs-approval',
    mode: 'parallel',
    start: () => {
      starts.push('needs-approval:gate');
      return approvalDone.promise;
    },
  };
  const sibling = hold(starts, 'sibling');
  scheduler.admit([first, sibling.call]);
  assert.deepEqual(starts, ['needs-approval:gate']);

  assert.equal(scheduler.suspendForApproval('needs-approval'), true);
  assert.deepEqual(starts, ['needs-approval:gate', 'sibling']);
  assert.deepEqual(scheduler.snapshot(), [
    { callRef: 'needs-approval', state: 'awaiting-approval' },
    { callRef: 'sibling', state: 'running' },
  ]);

  assert.equal(
    scheduler.resumeApproved('needs-approval', () => {
      starts.push('needs-approval:exec');
      return resumedDone.promise;
    }),
    true,
  );
  assert.deepEqual(starts, ['needs-approval:gate', 'sibling']);

  await finish(sibling);
  assert.deepEqual(starts, ['needs-approval:gate', 'sibling', 'needs-approval:exec']);

  resumedDone.resolve();
  await resumedDone.promise;
  approvalDone.resolve();
  await approvalDone.promise;
  assert.deepEqual(scheduler.snapshot(), []);
});

test('queued cancellation finishes its callback before starting new work and running cancellation retains the slot', async () => {
  const scheduler = new TurnScheduler(1);
  const starts: string[] = [];
  const busy = hold(starts, 'busy');
  const cancelled = hold(starts, 'cancelled', 'serial');
  const tail = hold(starts, 'tail');
  const reentrant = hold(starts, 'reentrant');
  let cancelledCount = 0;
  let startsDuringCancel: string[] | undefined;
  cancelled.call.cancelQueued = () => {
    cancelledCount++;
    scheduler.admit([reentrant.call]);
    startsDuringCancel = [...starts];
  };
  scheduler.admit([busy.call, cancelled.call, tail.call]);

  assert.equal(scheduler.cancel('cancelled'), true);
  assert.equal(scheduler.cancel('cancelled'), false);
  assert.equal(cancelledCount, 1);
  assert.deepEqual(startsDuringCancel, ['busy']);
  assert.deepEqual(starts, ['busy']);
  assert.equal(scheduler.cancel('busy'), true);
  assert.equal(scheduler.cancel('busy'), false);
  assert.equal(busy.signal.aborted, true);
  assert.equal(scheduler.snapshot().find(item => item.callRef === 'busy')?.state, 'running');
  assert.equal(starts.length, 1);

  await finish(busy);
  assert.deepEqual(starts.slice(1), ['tail']);
  await finish(tail);
  assert.deepEqual(starts.slice(1), ['tail', 'reentrant']);
  await finish(reentrant);
  assert.deepEqual(scheduler.snapshot(), []);
});

test('stop aborts running ordinary and control work, cancels queued calls once and holds until work settles', async () => {
  const scheduler = new TurnScheduler(1);
  const starts: string[] = [];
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
    { callRef: 'busy', state: 'running' },
    { callRef: 'wait', state: 'running' },
  ]);
  assert.throws(() => scheduler.admit([hold(starts, 'late').call]), /scheduler is stopped/i);
  await Promise.all([busy, wait].map(finish));
  assert.deepEqual(starts, ['busy', 'wait']);
  assert.deepEqual(scheduler.snapshot(), []);
});

test('a stop inside start takes precedence over a ready sibling', async () => {
  const scheduler = new TurnScheduler(2);
  const starts: string[] = [];
  const first = hold(starts, 'first');
  const tail = hold(starts, 'tail');
  let cancelled = false;
  tail.call.cancelQueued = () => { cancelled = true; };
  const start = first.call.start;
  first.call.start = signal => {
    const result = start(signal);
    scheduler.stop();
    return result;
  };
  scheduler.admit([first.call, tail.call]);
  assert.equal(first.signal.aborted, true);
  assert.equal(cancelled, true);
  await finish(first);
  assert.deepEqual(starts, ['first']);
  assert.deepEqual(scheduler.snapshot(), []);
});

test('synchronous start and cancellation callback failures reach the same error channel after closing', () => {
  const scheduler = new TurnScheduler(2);
  const starts: string[] = [];
  const startError = new Error('dispatch commit failed');
  const cancelError = new Error('cancel commit failed');
  const broken = hold(starts, 'broken');
  const tail = hold(starts, 'tail');
  let signal: AbortSignal | undefined;
  const errors: TurnSchedulerError[] = [];
  const errorSnapshots: ScheduledCallSnapshot[][] = [];
  broken.call.start = startedSignal => {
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
  const starts: string[] = [];
  const first = hold(starts, 'first');
  const other = hold(starts, 'other');
  const tail = hold(starts, 'tail');
  const errors: TurnSchedulerError[] = [];
  const failure = new Error('start rejected');
  scheduler.subscribeErrors(event => errors.push(event));
  scheduler.admit([first.call, other.call, tail.call]);

  first.done.reject(failure);
  await assert.rejects(first.done.promise, failure);
  assert.deepEqual(starts, ['first', 'other']);
  assert.deepEqual(errors, [{ phase: 'start', callRef: 'first', error: failure }]);
  assert.deepEqual(scheduler.snapshot(), [{ callRef: 'other', state: 'running' }]);
  assert.equal(other.signal.aborted, true);
  await finish(other);
  assert.deepEqual(scheduler.snapshot(), []);
});

test('a queued cancellation callback failure cannot dispatch any work it just unblocked', async () => {
  const scheduler = new TurnScheduler(2);
  const starts: string[] = [];
  const first = hold(starts, 'first');
  const barrier = hold(starts, 'barrier', 'serial');
  const tail = hold(starts, 'tail');
  const failure = new Error('cancel rejected');
  const errors: TurnSchedulerError[] = [];
  barrier.call.cancelQueued = () => { throw failure; };
  scheduler.subscribeErrors(event => errors.push(event));
  scheduler.admit([first.call, barrier.call, tail.call]);

  assert.equal(scheduler.cancel('barrier'), true);
  assert.equal(first.signal.aborted, true);
  assert.deepEqual(starts, ['first']);
  assert.deepEqual(errors, [{ phase: 'cancelQueued', callRef: 'barrier', error: failure }]);
  await finish(first);
});

test('subscribers can reenter, unsubscribe and fail without disturbing other observers or dispatch', async () => {
  const scheduler = new TurnScheduler(2);
  const starts: string[] = [];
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
  assert.deepEqual(starts, ['first', 'second']);
  assert.deepEqual(errors, [{ phase: 'subscribe', error: failure }]);
  assert.deepEqual(observed.at(-1), [
    { callRef: 'first', state: 'running' },
    { callRef: 'second', state: 'running' },
  ]);
  unsubscribe();
  stopErrors();
  const count = observed.length;
  await Promise.all([first, second].map(finish));
  assert.equal(observed.length, count);
});

test('duplicate registrations leave no partially admitted calls and no second entry', async () => {
  const scheduler = new TurnScheduler(1);
  const starts: string[] = [];
  const first = hold(starts, 'first');
  assert.throws(() => scheduler.admit([first.call, first.call]), /already admitted/);
  assert.deepEqual(scheduler.snapshot(), []);
  assert.deepEqual(starts, []);

  scheduler.admit([first.call]);
  await finish(first);
  assert.throws(() => scheduler.admit([first.call]), /already admitted/);
  assert.deepEqual(starts, ['first']);
});
