/** background_task wait: event-driven bounded suspension, re-validation, timeout, stop and provenance. */
import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import test from 'node:test';

import { BackgroundTasks } from '../src/core/tool/background.js';
import type { BackgroundExecutionContext } from '../src/core/tool/background.js';
import { runBackgroundWait } from '../src/core/tool/backgroundControl.js';
import type { BackgroundControlPort, BackgroundTaskStore, BackgroundTaskView, WaitArguments } from '../src/core/tool/backgroundControl.js';
import { ServiceError } from '../src/errors/serviceError.js';
import { isoAt, useClock } from '../src/util/time.js';

const START = Date.parse('2099-01-01T00:00:00.000Z');
const settled = (): Promise<void> => new Promise(resolve => setImmediate(resolve));

/** The installed clock with manually fired timers; a cancelled timer never fires. */
function clock() {
  let nowMs = START;
  const timers: { at: number; callback: () => void; state: 'armed' | 'fired' | 'cancelled' }[] = [];
  const previous = useClock({
    now: () => isoAt(nowMs),
    callLater: (milliseconds, callback) => {
      const timer: (typeof timers)[number] = { at: nowMs + Math.max(0, milliseconds), callback, state: 'armed' };
      timers.push(timer);
      return { cancel: () => { timer.state = 'cancelled'; } };
    },
  });
  return {
    advance(milliseconds: number): void { nowMs += milliseconds; },
    fire(): void {
      for (const timer of timers) {
        if (timer.state === 'armed' && timer.at <= nowMs) {
          timer.state = 'fired';
          timer.callback();
        }
      }
    },
    /** Fire every armed timer now, whatever the clock says: a coarse or early timer. */
    fireEarly(): void {
      for (const timer of timers) {
        if (timer.state === 'armed') {
          timer.state = 'fired';
          timer.callback();
        }
      }
    },
    armed: (): number => timers.filter(timer => timer.state === 'armed').length,
    /** When the one armed timer is due, in epoch ms; undefined when none is armed. */
    dueAt: (): number | undefined => timers.find(timer => timer.state === 'armed')?.at,
    restore: (): void => { useClock(previous); },
  };
}

type Fake = {
  readonly tasks: BackgroundTaskStore & { cancel(taskId: string): void };
  readonly views: Map<string, BackgroundTaskView>;
  readonly listeners: Set<(taskId: string) => void>;
  readonly log: string[];
  emit(): void;
};

/** The manager slice a wait depends on, with a cancel spy the wait must never reach. */
function store(): Fake {
  const views = new Map<string, BackgroundTaskView>();
  const listeners = new Set<(taskId: string) => void>();
  const log: string[] = [];
  return {
    views,
    listeners,
    log,
    tasks: {
      subscribe: listener => { listeners.add(listener); return () => { listeners.delete(listener); }; },
      markNotified: taskId => { log.push(`notified:${taskId}`); },
      consume: taskId => { log.push(`consume:${taskId}`); },
      cancel: taskId => { log.push(`cancel:${taskId}`); },
    },
    emit: () => { for (const listener of [...listeners]) listener('a'); },
  };
}

function view(taskId: string, status: BackgroundTaskView['status'], extra: Partial<BackgroundTaskView> = {}): BackgroundTaskView {
  return {
    origin: { taskId, branchId: 'branch', conversationKey: 'conversation', turnId: 'turn', requestId: 'req', toolName: 'dev', allowDetach: true },
    expiresAt: isoAt(START + 30 * 60_000),
    retention: 'turn',
    status,
    notified: false,
    ...extra,
  };
}

type Harness = {
  readonly fake: Fake;
  readonly port: BackgroundControlPort;
  readonly control: AbortController;
  /** The current view lookup `resolveTargets` consults; a test may replace it. */
  readonly resolver: { current: (taskId: string) => BackgroundTaskView | undefined };
  readonly calls: { resolved: string[]; authorized: string[] };
  readonly boundaries: { registered: number; released: number; pending: boolean };
};

/** The operation entry's slice of the port: every resolution re-reads the
    views and re-asks both gates, in the fixed target order. The turn
    deadline is read live, as a steer tightening it would change it. */
function harness(fake: Fake, options: {
  taskIds: readonly string[];
  deadline?: { at?: string };
  refuse?: (target: BackgroundTaskView) => boolean;
  undecided?: boolean;
  boundary?: boolean;
}): Harness {
  const control = new AbortController();
  const calls = { resolved: [] as string[], authorized: [] as string[] };
  const boundaries = { registered: 0, released: 0, pending: false };
  const resolver = { current: (taskId: string): BackgroundTaskView | undefined => fake.views.get(taskId) };
  const port: BackgroundControlPort = {
    tasks: fake.tasks,
    signal: control.signal,
    get deadlineAt(): string | undefined { return options.deadline?.at; },
    resolveTargets: () => options.taskIds.map(taskId => {
      if (control.signal.aborted) throw new ServiceError('cancelled');
      calls.resolved.push(taskId);
      if (options.undecided === true) throw new ServiceError('authorization-unavailable', 503);
      const found = resolver.current(taskId);
      if (found === undefined) throw new ServiceError('background-task-not-found', 404);
      calls.authorized.push(`read:${taskId}`);
      if (options.refuse?.(found) === true) throw new ServiceError('forbidden', 403);
      return { taskId, target: { view: found, sources: ['tool:dev'], originRef: taskId } };
    }),
    ...(options.boundary === undefined ? {} : {
      onBoundary: () => { boundaries.registered += 1; return () => { boundaries.released += 1; }; },
      hasBoundary: () => boundaries.pending,
    }),
  };
  return { fake, port, control, resolver, calls, boundaries };
}

const single = (fake: Fake, options: Omit<Parameters<typeof harness>[1], 'taskIds'> = {}): Harness => harness(fake, { taskIds: ['a'], ...options });

const wait = (taskIds: readonly string[], extra: Partial<WaitArguments> = {}): WaitArguments =>
  ({ action: 'wait', taskIds, mode: 'all', until: 'terminal', timeoutMs: 30_000, ...extra });

function code(error: unknown, expected: string): boolean {
  return error instanceof ServiceError && error.code === expected;
}

test('a terminal single target returns at once: the result is claimed, and consume waits for the receipt commit', async () => {
  const fake = store();
  fake.views.set('a', view('a', 'completed', { result: { state: 'available', value: { url: 'http://127.0.0.1:3000' } } }));
  const h = single(fake);
  const outcome = await runBackgroundWait(wait(['a']), h.port);
  assert.deepEqual(outcome.value, {
    reason: 'terminal',
    items: [{ taskId: 'a', status: 'completed' }],
    result: { state: 'available', value: { url: 'http://127.0.0.1:3000' } },
  });
  assert.deepEqual(outcome.originRefs, ['a']);
  assert.deepEqual(outcome.sources, ['tool:dev']);
  assert.equal(outcome.format, undefined);
  assert.deepEqual(h.calls.resolved, ['a']);
  assert.deepEqual(h.calls.authorized, ['read:a']);
  assert.equal(fake.listeners.size, 0);
  assert.deepEqual(fake.log, []);
  outcome.commit?.();
  assert.deepEqual(fake.log, ['notified:a', 'consume:a']);
});

test('a running target suspends on events only: no wake, no re-read; a terminal event re-validates and delivers', async () => {
  const time = clock();
  const fake = store();
  fake.views.set('a', view('a', 'running'));
  const h = single(fake);
  try {
    const pending = runBackgroundWait(wait(['a']), h.port);
    await settled();
    assert.equal(fake.listeners.size, 1);
    assert.equal(time.armed(), 1);
    assert.equal(getEventListeners(h.control.signal, 'abort').length, 1);
    assert.deepEqual(h.calls.resolved, ['a']);

    time.advance(10_000);
    await settled();
    assert.deepEqual(h.calls.resolved, ['a'], 'the clock alone does not make the wait look again');

    fake.emit();
    await settled();
    assert.deepEqual(h.calls.resolved, ['a', 'a'], 'a wake re-resolves every target');
    assert.deepEqual(h.calls.authorized, ['read:a', 'read:a'], 'and re-asks the producer read');
    assert.equal(fake.listeners.size, 1, 'the wait re-arms one subscription');
    assert.equal(time.armed(), 1);

    fake.views.set('a', view('a', 'completed', { result: { state: 'available', value: 'done' } }));
    fake.emit();
    const outcome = await pending;
    assert.equal((outcome.value as { reason: string }).reason, 'terminal');
    assert.deepEqual(h.calls.resolved, ['a', 'a', 'a']);
    assert.equal(fake.listeners.size, 0);
    assert.equal(time.armed(), 0, 'the timer is cancelled on exit');
    assert.equal(getEventListeners(h.control.signal, 'abort').length, 0, 'the abort listener is removed');
    assert.deepEqual(fake.log, []);
  } finally {
    time.restore();
  }
});

test('the wait\'s own timeout is a normal receipt: nothing is consumed, cancelled or marked', async () => {
  const time = clock();
  const fake = store();
  fake.views.set('a', view('a', 'running'));
  const h = single(fake);
  try {
    const pending = runBackgroundWait(wait(['a'], { timeoutMs: 5_000 }), h.port);
    await settled();
    time.advance(5_000);
    time.fire();
    const outcome = await pending;
    assert.deepEqual(outcome.value, { reason: 'timeout', items: [{ taskId: 'a', status: 'running' }] });
    assert.equal(outcome.commit, undefined);
    assert.equal(fake.listeners.size, 0);
    assert.equal(time.armed(), 0);
    assert.deepEqual(fake.log, []);
  } finally {
    time.restore();
  }
});

test('a timer that fires before the clock reached the deadline re-arms instead of timing out', async () => {
  const time = clock();
  const fake = store();
  fake.views.set('a', view('a', 'running'));
  const h = single(fake);
  try {
    const pending = runBackgroundWait(wait(['a'], { timeoutMs: 5_000 }), h.port);
    await settled();
    time.advance(1_000);
    time.fireEarly();
    await settled();
    assert.deepEqual(h.calls.resolved, ['a', 'a'], 'the early timer is one more look');
    assert.equal(time.armed(), 1, 'the remaining window is re-armed');
    fake.views.set('a', view('a', 'failed', { errorCode: 'tool-error' }));
    fake.emit();
    const outcome = await pending;
    assert.equal((outcome.value as { reason: string }).reason, 'terminal');
    assert.deepEqual((outcome.value as { items: unknown }).items, [{ taskId: 'a', status: 'failed', errorCode: 'tool-error' }]);
    assert.equal((outcome.value as { result?: unknown }).result, undefined, 'a failure carries its status and code, not a result');
    outcome.commit?.();
    assert.deepEqual(fake.log, ['notified:a']);
  } finally {
    time.restore();
  }
});

test('the stop signal rejects cancelled and releases every registration', async () => {
  const time = clock();
  const fake = store();
  fake.views.set('a', view('a', 'running'));
  const h = single(fake);
  try {
    const pending = runBackgroundWait(wait(['a']), h.port);
    await settled();
    h.control.abort();
    await assert.rejects(pending, error => code(error, 'cancelled'));
    assert.equal(fake.listeners.size, 0);
    assert.equal(time.armed(), 0);
    assert.deepEqual(fake.log, []);
  } finally {
    time.restore();
  }
});

test('a reached turn deadline is the deadline adjudication, before and during the wait', async () => {
  const time = clock();
  const fake = store();
  fake.views.set('a', view('a', 'running'));
  const past = single(fake, { deadline: { at: isoAt(START - 1) } });
  await assert.rejects(runBackgroundWait(wait(['a']), past.port), error => code(error, 'deadline'));
  assert.equal(fake.listeners.size, 0);

  const during = single(fake, { deadline: { at: isoAt(START + 2_000) } });
  try {
    const pending = runBackgroundWait(wait(['a'], { timeoutMs: 30_000 }), during.port);
    await settled();
    assert.equal(time.dueAt(), START + 2_000, 'the turn deadline, not the wait window, arms the timer');
    time.advance(2_000);
    time.fire();
    await assert.rejects(pending, error => code(error, 'deadline'));
    assert.equal(fake.listeners.size, 0);
    assert.equal(time.armed(), 0);
    assert.deepEqual(fake.log, []);
  } finally {
    time.restore();
  }
});

test('a deadline a boundary tightens after the first arming is read again at the next wake', async () => {
  const time = clock();
  const fake = store();
  fake.views.set('a', view('a', 'running'));
  const deadline = { at: isoAt(START + 20_000) };
  const h = single(fake, { deadline, boundary: true });
  try {
    const pending = runBackgroundWait(wait(['a'], { timeoutMs: 30_000 }), h.port);
    await settled();
    assert.equal(time.dueAt(), START + 20_000);
    deadline.at = isoAt(START + 1_000);
    [...fake.listeners][0]('a');
    await settled();
    assert.equal(time.dueAt(), START + 1_000, 'the re-armed timer follows the tightened deadline');
    assert.deepEqual(h.calls.resolved, ['a', 'a']);
    time.advance(1_000);
    time.fire();
    await assert.rejects(pending, error => code(error, 'deadline'));
    assert.equal(fake.listeners.size, 0);
  } finally {
    time.restore();
  }
});

test('an unconfirmed stop reaches a receipt only as status stopping with code stop-unconfirmed', async () => {
  const time = clock();
  const fake = store();
  fake.views.set('a', view('a', 'stopping', { stopUnconfirmed: true }));
  const h = single(fake);
  try {
    const pending = runBackgroundWait(wait(['a'], { timeoutMs: 1_000 }), h.port);
    await settled();
    time.advance(1_000);
    time.fire();
    const outcome = await pending;
    assert.deepEqual(outcome.value, { reason: 'timeout', items: [{ taskId: 'a', status: 'stopping', code: 'stop-unconfirmed' }] });
    assert.equal(outcome.commit, undefined);
    assert.deepEqual(fake.log, []);
  } finally {
    time.restore();
  }
});

test('a revoked producer read or an undecided decision after a wake fails the wait and consumes nothing', async () => {
  const time = clock();
  const fake = store();
  fake.views.set('a', view('a', 'running'));
  let revoked = false;
  const h = single(fake, { refuse: () => revoked });
  try {
    const pending = runBackgroundWait(wait(['a']), h.port);
    await settled();
    revoked = true;
    fake.views.set('a', view('a', 'completed', { result: { state: 'available', value: 'done' } }));
    fake.emit();
    await assert.rejects(pending, error => code(error, 'forbidden'));
    assert.equal(fake.listeners.size, 0);
    assert.deepEqual(fake.log, []);
  } finally {
    time.restore();
  }

  const timeAgain = clock();
  const other = store();
  other.views.set('a', view('a', 'running'));
  const undecided = single(other, { undecided: true });
  try {
    await assert.rejects(runBackgroundWait(wait(['a']), undecided.port), error => code(error, 'authorization-unavailable'));
    assert.equal(other.listeners.size, 0);
  } finally {
    timeAgain.restore();
  }
});

test('a target the batch can no longer vouch for propagates its typed code instead of a stale delivery', async () => {
  const time = clock();
  const fake = store();
  fake.views.set('a', view('a', 'running'));
  const h = single(fake);
  try {
    const pending = runBackgroundWait(wait(['a']), h.port);
    await settled();
    h.resolver.current = () => { throw new ServiceError('result-unknown', 503); };
    fake.emit();
    await assert.rejects(pending, error => code(error, 'result-unknown'));
    assert.equal(fake.listeners.size, 0);
    assert.deepEqual(fake.log, []);
  } finally {
    time.restore();
  }
});

test('any mode returns on the first terminal target with statuses only, marking just that one notified', async () => {
  const fake = store();
  fake.views.set('a', view('a', 'running', { progress: 'booting' }));
  fake.views.set('b', view('b', 'failed'));
  const h = harness(fake, { taskIds: ['a', 'b'] });
  const outcome = await runBackgroundWait(wait(['a', 'b'], { mode: 'any' }), h.port);
  assert.deepEqual(outcome.value, {
    reason: 'terminal',
    items: [{ taskId: 'a', status: 'running', progress: 'booting' }, { taskId: 'b', status: 'failed' }],
  });
  assert.deepEqual(outcome.originRefs, ['a', 'b']);
  outcome.commit?.();
  assert.deepEqual(fake.log, ['notified:b']);
});

test('until progress releases on a progress report and falls back to a terminal release', async () => {
  const time = clock();
  const fake = store();
  fake.views.set('a', view('a', 'running'));
  const h = single(fake);
  try {
    const pending = runBackgroundWait(wait(['a'], { until: 'progress' }), h.port);
    await settled();
    fake.views.set('a', view('a', 'running', { progress: 'listening on 3000' }));
    fake.emit();
    const outcome = await pending;
    assert.deepEqual(outcome.value, { reason: 'progress', items: [{ taskId: 'a', status: 'running', progress: 'listening on 3000' }] });
    assert.equal(outcome.commit, undefined);
    assert.equal(fake.listeners.size, 0);

    fake.views.set('a', view('a', 'cancelled'));
    const fallback = await runBackgroundWait(wait(['a'], { until: 'progress' }), h.port);
    assert.equal((fallback.value as { reason: string }).reason, 'terminal');
  } finally {
    time.restore();
  }
});

test('a requested stop is not terminal, with or without exit confirmation: the wait goes on until the work settles', async () => {
  const time = clock();
  const fake = store();
  fake.views.set('a', view('a', 'stopping'));
  const h = single(fake);
  try {
    const pending = runBackgroundWait(wait(['a'], { timeoutMs: 1_000 }), h.port);
    await settled();
    fake.views.set('a', view('a', 'stopping', { stopUnconfirmed: true }));
    fake.emit();
    await settled();
    assert.deepEqual(h.calls.resolved, ['a', 'a'], 'the unconfirmed stop was looked at, not released on');
    fake.views.set('a', view('a', 'cancelled'));
    fake.emit();
    const outcome = await pending;
    assert.deepEqual(outcome.value, { reason: 'terminal', items: [{ taskId: 'a', status: 'cancelled' }] });
    assert.deepEqual(fake.log, []);
    outcome.commit?.();
    assert.deepEqual(fake.log, ['notified:a']);
  } finally {
    time.restore();
  }
});

test('a boundary wake without a deliverable message keeps waiting; a pending message releases with reason message', async () => {
  const time = clock();
  const fake = store();
  fake.views.set('a', view('a', 'running'));
  const h = single(fake, { boundary: true });
  try {
    const pending = runBackgroundWait(wait(['a']), h.port);
    await settled();
    assert.equal(h.boundaries.registered, 1);
    [...fake.listeners][0]('a');
    await settled();
    assert.equal(h.boundaries.registered, 2, 'a broad wake re-arms');
    assert.equal(h.boundaries.released, 1);
    h.boundaries.pending = true;
    fake.emit();
    const outcome = await pending;
    assert.deepEqual(outcome.value, { reason: 'message', items: [{ taskId: 'a', status: 'running' }] });
    assert.equal(outcome.commit, undefined);
    assert.equal(h.boundaries.released, 2);
    assert.equal(fake.listeners.size, 0);
    assert.equal(time.armed(), 0);
  } finally {
    time.restore();
  }
});

test('a consumed result is reported as taken; only the terminal status is marked', async () => {
  const fake = store();
  fake.views.set('a', view('a', 'completed', { result: { state: 'consumed' } }));
  const taken = await runBackgroundWait(wait(['a']), single(fake).port);
  assert.deepEqual(taken.value, { reason: 'terminal', items: [{ taskId: 'a', status: 'completed' }], result: { state: 'consumed' } });
  assert.equal(taken.format, undefined);
  taken.commit?.();
  assert.deepEqual(fake.log, ['notified:a']);
});

test('the formatter keeps the envelope and swaps the raw result for the original tool\'s text', async () => {
  const fake = store();
  fake.views.set('a', view('a', 'completed', {
    result: { state: 'available', value: { port: 3000, token: 'secret' } },
    toModel: evidence => `dev server on port ${(evidence as { port: number }).port}`,
  }));
  const outcome = await runBackgroundWait(wait(['a']), single(fake).port);
  assert.notEqual(outcome.format, undefined);
  const text = outcome.format!(JSON.parse(JSON.stringify(outcome.value)));
  assert.deepEqual(JSON.parse(text), {
    reason: 'terminal',
    items: [{ taskId: 'a', status: 'completed' }],
    result: { state: 'available', value: 'dev server on port 3000' },
  });

  fake.views.set('a', view('a', 'completed', { result: { state: 'available', value: 1 }, toModel: () => 42 as unknown as string }));
  const broken = await runBackgroundWait(wait(['a']), single(fake).port);
  assert.throws(() => broken.format!(JSON.parse(JSON.stringify(broken.value))), /toModel must return text/);
});

/** A published task on the real manager, handed off after its foreground window. */
function liveTask(tasks: BackgroundTasks, owner: AbortController, work: (context: BackgroundExecutionContext) => unknown, policy: { toModel?: (value: unknown) => string } = {}): () => void {
  const started = tasks.start(
    { taskId: 'a', branchId: 'branch', conversationKey: 'conversation', turnId: 'turn', requestId: 'req', toolName: 'dev', allowDetach: true },
    { foregroundTimeoutMs: 1_000, maxLifetimeMs: 60_000, ...policy },
    owner.signal,
    work,
  );
  if (started === null) throw new Error('the manager refused the task');
  return () => { assert.equal(started.publish(), true); };
}

function livePort(tasks: BackgroundTasks, owner: AbortController): BackgroundControlPort {
  return {
    tasks,
    signal: owner.signal,
    resolveTargets: () => [{ taskId: 'a', target: { view: tasks.get('a') as BackgroundTaskView, sources: [], originRef: 'a' } }],
  };
}

test('the real manager wakes the wait on completion; the claim consumes and marks only after commit', async () => {
  const time = clock();
  const tasks = new BackgroundTasks(8);
  const owner = new AbortController();
  let finish: (value: unknown) => void = () => { throw new Error('work never started'); };
  const publish = liveTask(tasks, owner, () => new Promise(resolve => { finish = resolve; }), {
    toModel: evidence => `served ${(evidence as { port: number }).port}`,
  });
  try {
    time.advance(1_000);
    time.fire();
    await settled();
    publish();
    assert.equal(tasks.get('a')?.status, 'running');

    const pending = runBackgroundWait(wait(['a']), livePort(tasks, owner));
    await settled();
    assert.equal(tasks.get('a')?.status, 'running', 'the wait alone does not settle the work');

    finish({ port: 3000 });
    const outcome = await pending;
    assert.deepEqual(outcome.value, {
      reason: 'terminal',
      items: [{ taskId: 'a', status: 'completed' }],
      result: { state: 'available', value: { port: 3000 } },
    });
    assert.deepEqual(JSON.parse(outcome.format!(JSON.parse(JSON.stringify(outcome.value)))), {
      reason: 'terminal',
      items: [{ taskId: 'a', status: 'completed' }],
      result: { state: 'available', value: 'served 3000' },
    });
    assert.equal(tasks.get('a')?.result?.state, 'available', 'nothing is consumed before the receipt');
    assert.equal(tasks.get('a')?.notified, false);
    outcome.commit?.();
    assert.equal(tasks.get('a')?.result?.state, 'consumed');
    assert.equal(tasks.get('a')?.notified, true);
  } finally {
    time.restore();
  }
});

test('the real manager\'s progress report releases an until-progress wait without consuming', async () => {
  const time = clock();
  const tasks = new BackgroundTasks(8);
  const owner = new AbortController();
  let context: BackgroundExecutionContext | undefined;
  const publish = liveTask(tasks, owner, given => { context = given; return new Promise(() => {}); });
  try {
    time.advance(1_000);
    time.fire();
    await settled();
    publish();
    const pending = runBackgroundWait(wait(['a'], { until: 'progress' }), livePort(tasks, owner));
    await settled();
    context?.reportProgress('listening on 3000');
    const outcome = await pending;
    assert.deepEqual(outcome.value, { reason: 'progress', items: [{ taskId: 'a', status: 'running', progress: 'listening on 3000' }] });
    assert.equal(outcome.commit, undefined);
    assert.equal(tasks.get('a')?.status, 'running');
    owner.abort();
    await tasks.close(0);
  } finally {
    time.restore();
  }
});
