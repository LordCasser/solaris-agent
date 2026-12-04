/** In-memory background work for one Session.

    Owns capacity, clocks, exit confirmation, and the staged snapshot only.
    It does not pair receipts, touch the journal, or format model text.
    `toModel` is kept for the batch that already owns the tool invocation;
    this module never calls it. Task lifetime (`expiresAt`) and the owning
    turn's deadline are separate wake-ups on the shared clock — not the
    batch's short group timer. The first of expiry, that owner deadline, or
    an owner abort to be applied wins; a result observed after that is
    dropped. */
import { ServiceError } from '../../errors/serviceError.js';
import { callLater, deadlineAfter, epochMs, expired, millisecondsUntil } from '../../util/time.js';
import type { Timer } from '../../util/time.js';
import { jsonCopy, serialize } from '../tools/evidence.js';

/** UTF-8 bytes of one staged progress summary. */
const MAX_PROGRESS_BYTES = 1024;

/** UTF-8 bytes of one staged JSON result. */
const MAX_RESULT_BYTES = 1024 * 1024;

/** UTF-8 bytes of one stored failure code. Longer or unpersistable codes collapse. */
const MAX_ERROR_CODE_BYTES = 128;

/** How long a requested stop may stay unconfirmed before waiters are woken. */
export const BACKGROUND_STOP_CONFIRM_MS = 5000;

/** Who created the work. `taskId` is the original call ref. */
export type BackgroundOrigin = {
  taskId: string;
  branchId: string;
  conversationKey: string;
  turnId: string;
  requestId: string;
  toolName: string;
  allowDetach: boolean;
};

/** Foreground window, lifetime, and the optional owning turn deadline.

    `toModel` is the host formatter. It is stored and handed back only on
    `get`, never run here and never copied onto `origin`.

    `kind: 'service'` is a long-lived process. Its foreground wait ends on the
    host's one `ready(value)`, on an exit before that (a failed start), or on
    a real stop. `foregroundTimeoutMs` does not stop a service: the batch may
    acknowledge it as running at that point, while the start stays bounded by
    `maxLifetimeMs`, the owner deadline and the stop signal only.

    `onStopUnconfirmed` is the batch's notice for work it never published:
    called once when a requested stop is still unconfirmed after the shared
    grace. A published task carries the flag on its view instead. The slot
    stays taken until the real exit, and `close()` still reports as before. */
export type BackgroundPolicy = {
  foregroundTimeoutMs: number;
  maxLifetimeMs: number;
  ownerDeadlineAt?: string;
  toModel?: (value: unknown) => string;
  kind?: 'service';
  onStopUnconfirmed?: () => void;
};

/** What the host work actually sees. `expiresAt` is fixed before the call.

    `ready` is present for a service only. It is the one start result; the
    call stays pending until the real process exits. */
export type BackgroundExecutionContext = {
  signal: AbortSignal;
  expiresAt: string;
  reportProgress: (summary: string) => void;
  ready?: (value: unknown) => void;
};

/** The foreground wait. It resolves; work failures are an `outcome`, not a rejection.

    `ready` carries an independent snapshot of the accepted start result.
    The service becomes visible through the task table after `publish`. */
export type BackgroundForeground =
  | { kind: 'finished'; outcome: { value: unknown } | { failure: unknown } }
  | { kind: 'handoff' }
  | { kind: 'stopped'; reason: 'cancelled' | 'timed_out' }
  | { kind: 'ready'; value: unknown };

/** How the host work actually ended. Never rejects. */
export type BackgroundExit = { value: unknown } | { failure: unknown };

/** Handle for the one caller that started the work. `publish` is the committed handoff.

    `exited` settles when the host promise really ended, with its outcome. A
    service's exit is the process end, not its start result. A start that was
    refused before `work` ran settles with a `cancelled` failure. */
export type BackgroundStarted = {
  foreground: Promise<BackgroundForeground>;
  publish: () => boolean;
  abandon: () => void;
  exited: Promise<BackgroundExit>;
};

/** Observable lifecycle. `stopping` still holds a slot until the work settles. */
export type BackgroundStatus = 'running' | 'stopping' | 'completed' | 'failed' | 'cancelled' | 'timed_out';

/** `turn` follows the creating turn. `session` is an explicit detach and keeps `expiresAt`. */
export type BackgroundRetention = 'turn' | 'session';

/** Staged success. Failures are `errorCode` on the view, not a result body. */
export type BackgroundResult =
  | { state: 'available'; value: unknown }
  | { state: 'consumed' };

/** Published snapshot. `toModel` is non-enumerable and present only on `get`. */
export type BackgroundTaskView = {
  origin: BackgroundOrigin;
  expiresAt: string;
  retention: BackgroundRetention;
  status: BackgroundStatus;
  notified: boolean;
  progress?: string;
  result?: BackgroundResult;
  errorCode?: string;
  stopUnconfirmed?: true;
  toModel?: (value: unknown) => string;
};

/** Wakes after a published task's visible state changes. The id is the lookup key. */
export type BackgroundListener = (taskId: string) => void;

type StopReason = 'cancelled' | 'timed_out';

type Outcome = { value: unknown } | { thrown: unknown };

type LiveTask = {
  origin: BackgroundOrigin;
  expiresAt: string;
  retention: BackgroundRetention;
  status: BackgroundStatus;
  notified: boolean;
  progress?: string;
  result?: BackgroundResult;
  errorCode?: string;
  stopUnconfirmed: boolean;
  toModel?: (value: unknown) => string;
  /** The policy's notice for an unpublished task whose stop stayed unconfirmed. */
  onStopUnconfirmed?: () => void;
  controller: AbortController;
  ownerSignal: AbortSignal;
  onOwnerAbort?: () => void;
  ownerBound: boolean;
  detached: boolean;
  ownerDeadlineAt?: string;
  settled: boolean;
  stop?: StopReason;
  handoff: boolean;
  /** A declared service: ready ends the start, the exit is not a tool result. */
  service: boolean;
  /** A one-shot report becomes publishable after its snapshot has been accepted. */
  readiness?: 'reported' | 'accepted';
  foregroundDone: boolean;
  published: boolean;
  abandoned: boolean;
  dropWhenSettled: boolean;
  released: boolean;
  exitResolved: boolean;
  exit?: BackgroundExit;
  lifetimeTimer?: Timer;
  foregroundTimer?: Timer;
  ownerTimer?: Timer;
  confirmTimer?: Timer;
  foreground: Promise<BackgroundForeground>;
  resolveForeground: (value: BackgroundForeground) => void;
  resolveExited: (value: BackgroundExit) => void;
  exited: Promise<BackgroundExit>;
};

function finiteDelay(value: number): number {
  return Number.isFinite(value) && value > 0 ? value : 0;
}

function storedValue(value: unknown): { value: unknown } | undefined {
  try {
    const copied = jsonCopy(value);
    if (Buffer.byteLength(serialize(copied), 'utf8') > MAX_RESULT_BYTES) return undefined;
    return { value: copied };
  } catch {
    return undefined;
  }
}

/** A code the view can carry. The Error message and details stay off this object. */
function errorCodeOf(error: unknown): string {
  if (!(error instanceof ServiceError)) return 'tool-error';
  const code = error.code;
  if (typeof code !== 'string' || code.length === 0 || Buffer.byteLength(code, 'utf8') > MAX_ERROR_CODE_BYTES) {
    return 'tool-error';
  }
  try {
    serialize(code);
  } catch {
    return 'tool-error';
  }
  return code;
}

function absoluteDeadline(value: string | undefined): string | undefined {
  if (value === undefined) return undefined;
  try {
    epochMs(value);
  } catch {
    return undefined;
  }
  return value;
}

function isTerminal(status: BackgroundStatus): boolean {
  return status === 'completed' || status === 'failed' || status === 'cancelled' || status === 'timed_out';
}

function hasStagedResult(task: LiveTask): boolean {
  return task.result?.state === 'available' || (task.readiness === 'accepted' && !task.published);
}

/**
 * One Session's background work: bounded start, one handoff, and confirmed stop.
 *
 * `list` shows published tasks. Quota covers unsettled work, staged results
 * and accepted service starts awaiting publication. Terminal metadata has a
 * separate cap of `maxTasks()`, dropping consumed and already-notified entries
 * first. A stop decided before `work` never calls it.
 */
export class BackgroundTasks {
  private readonly limit: number;
  private readonly tasks = new Map<string, LiveTask>();
  private readonly listeners = new Set<BackgroundListener>();
  private closed = false;

  constructor(maxTasks: number) {
    this.limit = Number.isSafeInteger(maxTasks) && maxTasks > 0 ? maxTasks : 0;
  }

  /** Configured cap. Not the live occupancy — `start` returning null is the full signal. */
  maxTasks(): number {
    return this.limit;
  }

  /** Reserve a slot and fix `expiresAt`. Null, or a stop already decided, does not call `work`.

    A returned handle whose work was refused still resolves `foreground` and
    `exited`: the host was never entered. */
  start(
    origin: BackgroundOrigin,
    policy: BackgroundPolicy,
    ownerSignal: AbortSignal,
    work: (context: BackgroundExecutionContext) => unknown | Promise<unknown>,
  ): BackgroundStarted | null {
    if (this.closed || this.occupied() >= this.limit || this.tasks.has(origin.taskId)) return null;
    const task = this.create(origin, policy, ownerSignal);
    this.tasks.set(task.origin.taskId, task);
    this.armLifetime(task);
    // A service has no foreground handoff: its start ends on ready, an early
    // exit, or a stop. The window is the batch's acknowledgement point only.
    if (!task.service) this.armForeground(task, finiteDelay(policy.foregroundTimeoutMs));
    this.bindOwner(task);
    this.armOwnerDeadline(task);
    if (task.stop === undefined && (expired(task.expiresAt) || this.ownerDeadlineDue(task))) {
      this.adjudicate(task, 'timed_out');
    }
    if (task.stop !== undefined) {
      this.settleUnstarted(task);
      return this.handle(task);
    }
    const context: BackgroundExecutionContext = {
      signal: task.controller.signal,
      expiresAt: task.expiresAt,
      reportProgress: summary => this.report(task, summary),
    };
    if (task.service) context.ready = value => this.ready(task, value);
    try {
      const returned = work(context);
      Promise.resolve(returned).then(
        value => this.finish(task, { value }),
        (error: unknown) => this.finish(task, { thrown: error }),
      );
    } catch (error) {
      this.finish(task, { thrown: error });
    }
    return this.handle(task);
  }

  private handle(task: LiveTask): BackgroundStarted {
    return {
      foreground: task.foreground,
      publish: () => this.publish(task),
      abandon: () => this.abandon(task),
      exited: task.exited,
    };
  }

  /** Metadata snapshots of published tasks, in start order. */
  list(): BackgroundTaskView[] {
    const views: BackgroundTaskView[] = [];
    for (const task of this.tasks.values()) {
      if (task.published) views.push(this.viewOf(task, false));
    }
    return views;
  }

  /** One published task. `toModel`, when saved, is a non-enumerable own property. */
  get(taskId: string): BackgroundTaskView | undefined {
    const task = this.tasks.get(taskId);
    if (task === undefined || !task.published) return undefined;
    return this.viewOf(task, true);
  }

  /** Subscribe to later visible changes. Termination with no listener is a normal settle. */
  subscribe(listener: BackgroundListener): () => void {
    this.listeners.add(listener);
    return () => { this.listeners.delete(listener); };
  }

  /** Drop a staged value after its claim commit. Idempotent, and not `markNotified`. */
  consume(taskId: string): void {
    const task = this.tasks.get(taskId);
    if (task === undefined || !task.published || task.result?.state !== 'available') return;
    task.result = { state: 'consumed' };
    this.trimMetadata();
    if (!task.released) this.emit(task);
  }

  /** Session retention for a published running detachable task. Repeating it changes nothing. */
  detach(taskId: string): void {
    const task = this.tasks.get(taskId);
    if (task === undefined || !task.published || !task.origin.allowDetach || task.status !== 'running') return;
    if (task.retention === 'session') return;
    task.retention = 'session';
    task.detached = true;
    this.unbindOwner(task);
    this.clearOwnerDeadline(task);
    this.emit(task);
  }

  /** Ask a live task to stop. The slot stays until `work` settles; already terminal is a no-op. */
  cancel(taskId: string): void {
    const task = this.tasks.get(taskId);
    if (task === undefined || task.settled || task.stop !== undefined) return;
    this.adjudicate(task, 'cancelled');
  }

  /** Stop and drop everything this turn still owns. Detached work is left on its own lifetime. */
  stopTurn(conversationKey: string, turnId: string): void {
    for (const task of [...this.tasks.values()]) {
      if (task.retention !== 'turn') continue;
      if (task.origin.conversationKey !== conversationKey || task.origin.turnId !== turnId) continue;
      if (task.settled) {
        this.recycle(task);
        continue;
      }
      task.dropWhenSettled = true;
      this.adjudicate(task, 'cancelled');
    }
  }

  /** Stop and drop EVERY task owned by `conversationKey` across both `turn` and detached `session` retentions. */
  stopConversation(conversationKey: string): void {
    for (const task of [...this.tasks.values()]) {
      if (task.origin.conversationKey !== conversationKey) continue;
      task.confirmTimer?.cancel();
      task.confirmTimer = undefined;
      task.foregroundTimer?.cancel();
      task.foregroundTimer = undefined;
      task.lifetimeTimer?.cancel();
      task.lifetimeTimer = undefined;
      task.ownerTimer?.cancel();
      task.ownerTimer = undefined;
      this.unbindOwner(task);
      if (task.settled) {
        this.recycle(task);
        continue;
      }
      task.dropWhenSettled = true;
      this.adjudicate(task, 'cancelled');
    }
  }

  /** Pull an earlier owner deadline forward. A later instant, a bad instant, or a detached task is ignored. */
  tightenDeadline(requestId: string, deadlineAt: string): void {
    const next = absoluteDeadline(deadlineAt);
    if (next === undefined) return;
    const at = epochMs(next);
    for (const task of [...this.tasks.values()]) {
      if (task.origin.requestId !== requestId || task.detached || task.settled || task.stop !== undefined) continue;
      if (task.ownerDeadlineAt !== undefined && at >= epochMs(task.ownerDeadlineAt)) continue;
      task.ownerDeadlineAt = next;
      this.armOwnerDeadline(task);
    }
  }

  /** Remember that the model was shown this terminal. Running and `stopping` stay unmarked. */
  markNotified(taskId: string): void {
    const task = this.tasks.get(taskId);
    if (task === undefined || !task.settled || !isTerminal(task.status)) return;
    task.notified = true;
  }

  /** True while any admitted work has not settled, including a stop that is still unconfirmed. */
  hasActive(): boolean {
    for (const task of this.tasks.values()) {
      if (!task.settled) return true;
    }
    return false;
  }

  /** True while any live or published-unconsumed background task is visible to `conversationKey`. */
  hasActiveForConversation(conversationKey: string): boolean {
    for (const task of this.tasks.values()) {
      const visible = task.origin.conversationKey === conversationKey || task.retention === 'session';
      if (!visible) continue;
      if (!task.settled) return true;
      if (task.published && (task.result?.state === 'available' || !task.notified)) return true;
    }
    return false;
  }

  /** Refuse new work, then wait one shared grace for every unsettled task to settle. */
  close(graceMs = BACKGROUND_STOP_CONFIRM_MS): Promise<boolean> {
    if (!this.closed) {
      this.closed = true;
      for (const task of [...this.tasks.values()]) {
        task.confirmTimer?.cancel();
        task.confirmTimer = undefined;
        task.foregroundTimer?.cancel();
        task.foregroundTimer = undefined;
        task.lifetimeTimer?.cancel();
        task.lifetimeTimer = undefined;
        task.ownerTimer?.cancel();
        task.ownerTimer = undefined;
        if (task.settled) this.recycle(task);
        else {
          task.dropWhenSettled = true;
          this.adjudicate(task, 'cancelled');
        }
      }
    }
    const pending = [...this.tasks.values()].filter(task => !task.settled);
    if (pending.length === 0) return Promise.resolve(true);
    const limit = finiteDelay(graceMs);
    if (limit === 0) {
      this.markUnconfirmed(pending);
      return Promise.resolve(false);
    }
    return new Promise(resolve => {
      let done = false;
      const finish = (confirmed: boolean): void => {
        if (done) return;
        done = true;
        timer.cancel();
        if (!confirmed) this.markUnconfirmed([...this.tasks.values()].filter(task => !task.settled));
        resolve(confirmed);
      };
      const timer = callLater(limit, () => finish(false));
      for (const task of pending) {
        void task.exited.then(() => {
          if ([...this.tasks.values()].every(item => item.settled)) finish(true);
        });
      }
    });
  }

  private create(origin: BackgroundOrigin, policy: BackgroundPolicy, ownerSignal: AbortSignal): LiveTask {
    let resolveForeground: (value: BackgroundForeground) => void = () => undefined;
    const foreground = new Promise<BackgroundForeground>(resolve => { resolveForeground = resolve; });
    const exited = Promise.withResolvers<BackgroundExit>();
    const task: LiveTask = {
      origin: { ...origin },
      expiresAt: deadlineAfter(finiteDelay(policy.maxLifetimeMs)),
      retention: 'turn',
      status: 'running',
      notified: false,
      stopUnconfirmed: false,
      controller: new AbortController(),
      ownerSignal,
      ownerBound: false,
      detached: false,
      settled: false,
      handoff: false,
      service: policy.kind === 'service',
      foregroundDone: false,
      published: false,
      abandoned: false,
      dropWhenSettled: false,
      released: false,
      exitResolved: false,
      foreground,
      resolveForeground,
      resolveExited: exited.resolve,
      exited: exited.promise,
    };
    if (typeof policy.toModel === 'function') task.toModel = policy.toModel;
    if (typeof policy.onStopUnconfirmed === 'function') task.onStopUnconfirmed = policy.onStopUnconfirmed;
    task.ownerDeadlineAt = absoluteDeadline(policy.ownerDeadlineAt);
    return task;
  }

  private occupied(): number {
    let count = 0;
    for (const task of this.tasks.values()) {
      if (!task.settled || hasStagedResult(task)) count += 1;
    }
    return count;
  }

  private bindOwner(task: LiveTask): void {
    task.ownerBound = true;
    if (task.ownerSignal.aborted) {
      this.adjudicate(task, 'cancelled');
      return;
    }
    const onOwnerAbort = (): void => {
      if (task.ownerBound) this.adjudicate(task, 'cancelled');
    };
    task.onOwnerAbort = onOwnerAbort;
    task.ownerSignal.addEventListener('abort', onOwnerAbort, { once: true });
  }

  private unbindOwner(task: LiveTask): void {
    if (task.onOwnerAbort !== undefined) {
      task.ownerSignal.removeEventListener('abort', task.onOwnerAbort);
      task.onOwnerAbort = undefined;
    }
    task.ownerBound = false;
  }

  private armLifetime(task: LiveTask): void {
    task.lifetimeTimer = callLater(Math.max(0, millisecondsUntil(task.expiresAt)), () => this.onLifetime(task));
  }

  private armForeground(task: LiveTask, delay: number): void {
    task.foregroundTimer = callLater(delay, () => this.onForeground(task));
  }

  private armOwnerDeadline(task: LiveTask): void {
    task.ownerTimer?.cancel();
    task.ownerTimer = undefined;
    if (task.detached || task.settled || task.stop !== undefined || task.ownerDeadlineAt === undefined) return;
    const delay = millisecondsUntil(task.ownerDeadlineAt);
    if (delay <= 0) {
      this.adjudicate(task, 'timed_out');
      return;
    }
    task.ownerTimer = callLater(delay, () => {
      if (task.detached || task.ownerDeadlineAt === undefined) return;
      this.adjudicate(task, 'timed_out');
    });
  }

  private clearOwnerDeadline(task: LiveTask): void {
    task.ownerTimer?.cancel();
    task.ownerTimer = undefined;
    task.ownerDeadlineAt = undefined;
  }

  private armConfirm(task: LiveTask): void {
    task.confirmTimer?.cancel();
    task.confirmTimer = callLater(BACKGROUND_STOP_CONFIRM_MS, () => this.unconfirmed(task));
  }

  private onLifetime(task: LiveTask): void {
    if (task.released) return;
    if (!task.settled) {
      if (task.stop === undefined) this.adjudicate(task, 'timed_out');
      return;
    }
    this.recycle(task);
  }

  private onForeground(task: LiveTask): void {
    if (task.released || task.foregroundDone || task.settled || task.stop !== undefined || task.service) return;
    if (expired(task.expiresAt) || this.ownerDeadlineDue(task)) {
      this.adjudicate(task, 'timed_out');
      return;
    }
    if (task.ownerBound && task.ownerSignal.aborted) {
      this.adjudicate(task, 'cancelled');
      return;
    }
    task.handoff = true;
    task.foregroundDone = true;
    task.resolveForeground({ kind: 'handoff' });
  }

  private ownerDeadlineDue(task: LiveTask): boolean {
    return task.ownerBound && !task.detached && task.ownerDeadlineAt !== undefined && expired(task.ownerDeadlineAt);
  }

  /** Stop wins over a result that has not been adopted yet. Close uses one grace instead of this timer. */
  private adjudicate(task: LiveTask, reason: StopReason): void {
    if (task.released || task.settled || task.stop !== undefined) return;
    task.stop = reason;
    task.status = 'stopping';
    task.foregroundTimer?.cancel();
    task.foregroundTimer = undefined;
    if (!task.foregroundDone) {
      task.foregroundDone = true;
      task.resolveForeground({ kind: 'stopped', reason });
    }
    if (!task.controller.signal.aborted) task.controller.abort(reason);
    if (task.settled || task.released) return;
    if (!this.closed) this.armConfirm(task);
    if (task.published) this.emit(task);
  }

  /** Read the owner and the absolute deadlines before either listener is dropped. */
  private observedStop(task: LiveTask): StopReason | undefined {
    if (task.stop !== undefined) return task.stop;
    if (task.ownerBound && !task.detached && task.ownerSignal.aborted) return 'cancelled';
    if (expired(task.expiresAt)) return 'timed_out';
    if (task.ownerBound && !task.detached && task.ownerDeadlineAt !== undefined && expired(task.ownerDeadlineAt)) {
      return 'timed_out';
    }
    return undefined;
  }

  /** A stop that won before `work` has no process to wait for. */
  private settleUnstarted(task: LiveTask): void {
    if (task.settled || task.released) return;
    const reason = task.stop ?? 'cancelled';
    task.settled = true;
    task.stop = reason;
    task.status = reason === 'timed_out' ? 'timed_out' : 'cancelled';
    task.stopUnconfirmed = false;
    task.exit = { failure: new ServiceError(reason) };
    task.confirmTimer?.cancel();
    task.confirmTimer = undefined;
    if (!task.foregroundDone) {
      task.foregroundDone = true;
      task.resolveForeground({ kind: 'stopped', reason });
    }
    this.afterTerminal(task);
  }

  private finish(task: LiveTask, outcome: Outcome): void {
    if (task.settled || task.released) return;
    const decided = this.observedStop(task);
    task.settled = true;
    task.exit = 'thrown' in outcome ? { failure: outcome.thrown } : { value: outcome.value };
    task.confirmTimer?.cancel();
    task.confirmTimer = undefined;
    task.foregroundTimer?.cancel();
    task.foregroundTimer = undefined;
    task.ownerTimer?.cancel();
    task.ownerTimer = undefined;
    this.unbindOwner(task);
    if (task.stop === undefined && decided !== undefined) task.stop = decided;
    if (task.stop !== undefined) {
      task.status = task.stop === 'timed_out' ? 'timed_out' : 'cancelled';
      task.stopUnconfirmed = false;
      if (!task.foregroundDone) {
        task.foregroundDone = true;
        task.resolveForeground({ kind: 'stopped', reason: task.stop });
      }
      this.afterTerminal(task);
      return;
    }
    if (task.readiness === 'accepted') {
      // The ready snapshot belongs to the startup receipt. The process exit
      // supplies the terminal state, even if publication is still pending.
      if ('thrown' in outcome) {
        task.status = 'failed';
        task.errorCode = errorCodeOf(outcome.thrown);
      } else task.status = 'completed';
      this.afterTerminal(task);
      return;
    }
    if ('thrown' in outcome) {
      if (task.handoff) {
        task.status = 'failed';
        task.errorCode = errorCodeOf(outcome.thrown);
      }
      this.resolveFinished(task, { failure: outcome.thrown });
      this.afterTerminal(task);
      return;
    }
    // The ordinary receipt still owns toJSON and the 1 MiB evidence check.
    if (!task.handoff) {
      this.resolveFinished(task, { value: outcome.value });
      this.afterTerminal(task);
      return;
    }
    const stored = storedValue(outcome.value);
    if (stored === undefined) {
      task.status = 'failed';
      task.errorCode = 'invalid-tool-result';
    } else {
      task.status = 'completed';
      task.result = { state: 'available', value: stored.value };
    }
    this.resolveFinished(task, { value: outcome.value });
    this.afterTerminal(task);
  }

  /** The host's one start result.

    A stop, an owner abort or a passed deadline that is already observable
    wins: it is adjudicated and the ready is dropped. A value that cannot be
    staged is a failed start, and the process is stopped. Everything after the
    first accepted ready, after a settle or after `abandon` is ignored. */
  private ready(task: LiveTask, value: unknown): void {
    if (task.foregroundDone || task.readiness !== undefined) return;
    task.readiness = 'reported';
    const before = this.observedStop(task);
    if (before !== undefined) this.adjudicate(task, before);
    if (task.foregroundDone) return;

    const stored = storedValue(value);
    // Host serialization can synchronously stop the task or consume its remaining time.
    const after = this.observedStop(task);
    if (after !== undefined) this.adjudicate(task, after);
    if (task.foregroundDone) return;
    if (stored === undefined) {
      this.resolveFinished(task, { failure: new ServiceError('invalid-tool-result') });
      this.adjudicate(task, 'cancelled');
      return;
    }
    task.readiness = 'accepted';
    task.foregroundDone = true;
    task.resolveForeground({ kind: 'ready', value: stored.value });
  }

  private resolveFinished(task: LiveTask, outcome: { value: unknown } | { failure: unknown }): void {
    if (task.foregroundDone) return;
    task.foregroundDone = true;
    task.resolveForeground({ kind: 'finished', outcome });
  }

  /** Keep a pending handoff through exit. A turn drop notifies the terminal, then forgets it. */
  private afterTerminal(task: LiveTask): void {
    const notify = task.published && !task.released;
    if (notify) this.emit(task);
    const pendingHandoff = task.stop === undefined && (task.handoff || task.readiness === 'accepted');
    const retain = !task.abandoned && !task.dropWhenSettled && (task.published || pendingHandoff);
    if (!retain) this.release(task);
    else this.trimMetadata();
    this.resolveExit(task);
  }

  /** Cap metadata. A staged result keeps its slot until handoff or consumption. */
  private trimMetadata(justPublished?: LiveTask): void {
    const tombs = [...this.tasks.values()].filter(task => task.settled && !hasStagedResult(task));
    if (tombs.length <= this.limit) return;
    const age = new Map(tombs.map((task, index) => [task, index]));
    const rank = (task: LiveTask): number => {
      if (task === justPublished) return 3;
      if (task.result?.state === 'consumed') return 0;
      if (task.notified) return 1;
      return 2;
    };
    tombs.sort((left, right) => rank(left) - rank(right) || (age.get(left)! - age.get(right)!));
    let extra = tombs.length - this.limit;
    for (const task of tombs) {
      if (extra <= 0) break;
      this.recycle(task);
      extra -= 1;
    }
  }

  /** The committed handoff. An ordinary task hands off at its window; a
      service only once its start was accepted, so an unpublished service
      stays uncontrolled and can still be dropped by `abandon`. */
  private publish(task: LiveTask): boolean {
    if (task.published) return true;
    if (task.service) {
      if (task.readiness !== 'accepted') return false;
      // A service that already exited has unbound its owner and owner timer.
      if (expired(task.expiresAt) || expired(task.ownerDeadlineAt) || task.ownerSignal.aborted) return false;
    } else if (!task.handoff) return false;
    if (task.released || task.abandoned || task.stop !== undefined) return false;
    task.published = true;
    if (task.service && task.settled) this.trimMetadata(task);
    this.emit(task);
    return true;
  }

  private abandon(task: LiveTask): void {
    if (task.released || task.published || task.abandoned) return;
    task.abandoned = true;
    task.dropWhenSettled = true;
    if (!task.settled && task.stop === undefined) this.adjudicate(task, 'cancelled');
    else if (task.settled) this.release(task);
  }

  private report(task: LiveTask, summary: string): void {
    if (task.released || task.settled || task.stop !== undefined || task.abandoned) return;
    if (typeof summary !== 'string' || Buffer.byteLength(summary, 'utf8') > MAX_PROGRESS_BYTES) return;
    try {
      serialize(summary);
    } catch {
      return;
    }
    if (task.progress === summary) return;
    task.progress = summary;
    if (task.published) this.emit(task);
  }

  private markUnconfirmed(tasks: readonly LiveTask[]): void {
    for (const task of tasks) this.unconfirmed(task);
  }

  /** The stop outlived its confirmation window, from the task's own timer or
      the close grace. A published task shows that on its view. An unpublished
      one is invisible to the batch waiting on its real exit, so the policy's
      hook is that waiter's only notice. Once per task. */
  private unconfirmed(task: LiveTask): void {
    if (task.released || task.settled || task.stopUnconfirmed) return;
    task.stopUnconfirmed = true;
    if (task.published) {
      this.emit(task);
      return;
    }
    try {
      task.onStopUnconfirmed?.();
    } catch {
      // The batch's own report is not this settle or close path's to break.
    }
  }

  private recycle(task: LiveTask): void {
    if (task.released) return;
    const taskId = task.origin.taskId;
    const notify = task.published;
    this.release(task);
    if (notify) this.emitId(taskId);
  }

  private release(task: LiveTask): void {
    if (task.released) return;
    task.released = true;
    task.lifetimeTimer?.cancel();
    task.foregroundTimer?.cancel();
    task.ownerTimer?.cancel();
    task.confirmTimer?.cancel();
    this.unbindOwner(task);
    this.tasks.delete(task.origin.taskId);
  }

  private resolveExit(task: LiveTask): void {
    if (task.exitResolved) return;
    task.exitResolved = true;
    task.resolveExited(task.exit ?? { value: undefined });
  }

  private emit(task: LiveTask): void {
    if (!task.published || task.released) return;
    this.emitId(task.origin.taskId);
  }

  private emitId(taskId: string): void {
    for (const listener of [...this.listeners]) {
      try {
        listener(taskId);
      } catch {
        // One waiter cannot block the others or the settle path.
      }
    }
  }

  private viewOf(task: LiveTask, trusted: boolean): BackgroundTaskView {
    const view: BackgroundTaskView = {
      origin: { ...task.origin },
      expiresAt: task.expiresAt,
      retention: task.retention,
      status: task.status,
      notified: task.notified,
    };
    if (task.progress !== undefined) view.progress = task.progress;
    if (task.status === 'failed' && task.errorCode !== undefined) view.errorCode = task.errorCode;
    if (task.stopUnconfirmed) view.stopUnconfirmed = true;
    if (!trusted) return view;
    if (task.result?.state === 'consumed') view.result = { state: 'consumed' };
    if (task.result?.state === 'available') {
      let value = task.result.value;
      try {
        value = jsonCopy(task.result.value);
      } catch {
        // The stored snapshot was already JSON. A second copy failing still returns it.
      }
      view.result = { state: 'available', value };
    }
    if (task.toModel !== undefined) {
      Object.defineProperty(view, 'toModel', {
        value: task.toModel,
        enumerable: false,
        writable: false,
        configurable: false,
      });
    }
    return view;
  }
}
