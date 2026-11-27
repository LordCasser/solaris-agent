/** `background_task` control surface: the ports shared by the control actions, and the bounded event-driven `wait`.

    The batch and the operation entry own every judgement this module does
    not make: `resolveTargets` resolves each `taskId` for the current caller
    (branch, creator, a committed `detach`, loss) under both current gates and
    throws the typed refusal; the batch maps that onto the call's failed
    receipt. A wait fixes its target list at admission, suspends on task
    events, the stop signal, an admitted boundary and one clock timer, and
    resolves and authorizes every target again after each wake before
    anything is delivered. Its own timeout is a normal receipt that leaves
    the tasks alone. The batch commits the receipt; only then does `commit`
    consume a claimed result and mark the terminal statuses the model has now
    seen. Nothing here mutates a task before that receipt is durable. */
import { ServiceError } from '../../errors/serviceError.js';
import { canPersist } from '../../util/json.js';
import { callLater, epochMs, expired, isoAt, millisecondsUntil, now } from '../../util/time.js';
import type { BackgroundResult, BackgroundStatus, BackgroundTasks, BackgroundTaskView } from './background.js';
import type { BackgroundArguments } from './backgroundSpec.js';

export type { BackgroundResult, BackgroundStatus, BackgroundTaskView };

/** One `taskId` as the operation entry resolved it for the current caller. */
export type BackgroundTarget = {
  /** The Session's live task. */
  readonly view: BackgroundTaskView;
  /** The handoff callRef, persisted on the receipt as its material origin. */
  readonly originRef: string;
  /** The original call's frozen material sources. */
  readonly sources: readonly string[];
};

/** The prepared `wait` arguments; `parseBackgroundArguments` has applied every default and bound. */
export type WaitArguments = Extract<BackgroundArguments, { action: 'wait' }>;

/** The manager members a wait depends on. */
export type BackgroundTaskStore = Pick<BackgroundTasks, 'subscribe' | 'markNotified' | 'consume'>;

/** What the operation entry supplies to one control action. */
export type BackgroundControlPort = {
  readonly tasks: BackgroundTaskStore;
  /** The turn's stop signal. */
  readonly signal: AbortSignal;
  /** The turn deadline, read live; reached means the original `deadline` adjudication. */
  readonly deadlineAt?: string;
  /** Resolve every target of the fixed list for the current caller under the
      current decisions, or throw the typed refusal: `background-task-not-found`,
      `result-unknown`, `forbidden`, `authorization-unavailable`, `cancelled`
      or `deadline`. Called at admission and again after every wake. */
  resolveTargets(): readonly { readonly taskId: string; readonly target: BackgroundTarget }[];
  /** Register one broad wake; only `hasBoundary()` decides whether a message is deliverable. */
  readonly onBoundary?: (wake: () => void) => () => void;
  /** Whether a steer or internal message this caller may claim is already pending. */
  readonly hasBoundary?: () => boolean;
};

/** What one control action hands back: the raw receipt value, its provenance
    and material closure, the original formatter when a result was claimed,
    and the effects that run only once the receipt is committed. */
export type BackgroundControlOutcome = {
  readonly value: unknown;
  /** The handoff callRefs the receipt names as its material origins. */
  readonly originRefs: readonly string[];
  readonly sources: readonly string[];
  /** Display text of the receipt value, keeping the envelope and replacing a
      claimed raw result with the original tool's own text. */
  readonly format?: (value: unknown) => string;
  /** Run synchronously after the receipt committed, with no await between;
      a failed receipt never runs it. */
  readonly commit?: () => void;
};

/** Why a wait returned. */
export type BackgroundWaitReason = 'terminal' | 'progress' | 'timeout' | 'message';

/** One target as the wait left it: its visible state, without any result. */
export type BackgroundWaitItem = {
  readonly taskId: string;
  readonly status: BackgroundStatus;
  readonly progress?: string;
  /** The failure code a `failed` task stored. */
  readonly errorCode?: string;
  /** A requested stop the work has not confirmed: `status` is then `stopping`. */
  readonly code?: 'stop-unconfirmed';
};

/** The raw receipt value of a wait. `result` appears only for a single target
    that reached a terminal status; a multi-target wait reports statuses. */
export type BackgroundWaitValue = {
  readonly reason: BackgroundWaitReason;
  readonly items: readonly BackgroundWaitItem[];
  readonly result?: BackgroundResult;
};

type Resolved = { readonly taskId: string; readonly target: BackgroundTarget };

const TERMINAL: ReadonlySet<BackgroundStatus> = new Set<BackgroundStatus>(['completed', 'failed', 'cancelled', 'timed_out']);

function terminal(status: BackgroundStatus): boolean {
  return TERMINAL.has(status);
}

/** Abort and deadline keep the turn's own adjudication; both propagate as typed codes.

    The owner's clock can re-enter and stop the turn while the deadline is
    read, so the stop is read again after it: a stop wins over a deadline. */
function requireOpen(port: BackgroundControlPort): void {
  if (port.signal.aborted) throw new ServiceError('cancelled');
  const deadline = expired(port.deadlineAt);
  if (port.signal.aborted) throw new ServiceError('cancelled');
  if (deadline) throw new ServiceError('deadline');
}

/** The release the current facts allow, or null to keep waiting.

    A satisfied condition wins over a pending message; the message is then
    claimed at the batch's own boundary. `progress` releases on a progress
    summary or a terminal status, and reports `terminal` when terminal
    statuses alone satisfied the mode. */
function release(port: BackgroundControlPort, targets: readonly Resolved[], mode: 'all' | 'any', until: 'terminal' | 'progress'): BackgroundWaitReason | null {
  const settled = (target: Resolved): boolean => terminal(target.target.view.status) || (until === 'progress' && target.target.view.progress !== undefined);
  const met = mode === 'all' ? targets.every(settled) : targets.some(settled);
  if (met) {
    const done = mode === 'all' ? targets.every(target => terminal(target.target.view.status)) : targets.some(target => terminal(target.target.view.status));
    return done ? 'terminal' : 'progress';
  }
  return port.hasBoundary?.() === true ? 'message' : null;
}

/** Suspend until a task event, a boundary wake, the stop signal or the clock.

    The wake-up is the earlier of the wait's own deadline and the turn's
    current deadline; a deadline a steer tightens later is read again after
    the next wake. Every registration is released before the caller looks
    again, so a wait that returns leaves no listener or timer behind. */
function suspend(port: BackgroundControlPort, waitUntil: string): { readonly promise: Promise<void>; readonly release: () => void } {
  const { promise, resolve } = Promise.withResolvers<void>();
  const cleanups: (() => void)[] = [];
  const wake = (): void => resolve();
  cleanups.push(port.tasks.subscribe(wake));
  if (port.onBoundary !== undefined) cleanups.push(port.onBoundary(wake));
  const abort = (): void => resolve();
  port.signal.addEventListener('abort', abort, { once: true });
  cleanups.push(() => port.signal.removeEventListener('abort', abort));
  const turnDeadline = port.deadlineAt;
  const until = turnDeadline !== undefined && epochMs(turnDeadline) < epochMs(waitUntil) ? turnDeadline : waitUntil;
  const timer = callLater(Math.max(0, millisecondsUntil(until)), wake);
  cleanups.push(() => timer.cancel());
  return {
    promise,
    release: () => {
      for (const cleanup of cleanups.splice(0)) cleanup();
    },
  };
}

/** The original tool's display of the claimed result, inside the wait envelope. */
function formatter(toModel: (evidence: unknown) => string, claimed: unknown): (value: unknown) => string {
  return value => {
    const text = toModel(claimed);
    if (typeof text !== 'string') throw new Error('toModel must return text');
    if (!canPersist(text)) throw new ServiceError('invalid-tool-result');
    // The batch projects a JSON copy of this very envelope: reason, items and
    // the result's state survive, the raw value becomes the host's own text.
    const envelope = value as BackgroundWaitValue;
    return JSON.stringify({ ...envelope, result: { state: 'available', value: text } });
  };
}

/** The receipt value and post-commit effects of one returned wait.

    A single terminal target carries its result as the manager staged it —
    the value, or the fact that an earlier claim consumed it — and a failure
    or cancellation carries only its status. Every terminal status the model
    reads here is marked notified, and an available result is consumed, once
    the receipt is committed. */
function outcome(port: BackgroundControlPort, targets: readonly Resolved[], reason: BackgroundWaitReason): BackgroundControlOutcome {
  const items: BackgroundWaitItem[] = targets.map(({ taskId, target }) => ({
    taskId,
    status: target.view.status,
    ...(target.view.progress === undefined ? {} : { progress: target.view.progress }),
    ...(target.view.errorCode === undefined ? {} : { errorCode: target.view.errorCode }),
    ...(target.view.stopUnconfirmed === true ? { code: 'stop-unconfirmed' as const } : {}),
  }));
  const single = targets.length === 1 ? targets[0] : undefined;
  const result = single !== undefined && terminal(single.target.view.status) ? single.target.view.result : undefined;
  const value: BackgroundWaitValue = { reason, items, ...(result === undefined ? {} : { result }) };
  const toModel = single?.target.view.toModel;
  const claim = single !== undefined && result?.state === 'available' ? { taskId: single.taskId, value: result.value, toModel } : undefined;
  const settled = targets.filter(({ target }) => terminal(target.view.status)).map(({ taskId }) => taskId);
  const commit = claim === undefined && settled.length === 0
    ? undefined
    : () => {
      for (const taskId of settled) port.tasks.markNotified(taskId);
      if (claim !== undefined) port.tasks.consume(claim.taskId);
    };
  return {
    value,
    originRefs: targets.map(({ target }) => target.originRef),
    sources: [...new Set(targets.flatMap(({ target }) => [...target.sources]))],
    ...(claim?.toModel === undefined ? {} : { format: formatter(claim.toModel, claim.value) }),
    ...(commit === undefined ? {} : { commit }),
  };
}

/** Wait, bounded by `timeoutMs`, for the fixed target list to satisfy `mode` × `until`.

    The targets are resolved and authorized at admission and again after
    every asynchronous wake, before any status, progress or result is
    delivered. The wait never polls: it re-arms only on a task event, a
    boundary wake, the stop signal or its own timer. Its timeout is a normal
    receipt; a stop or the turn deadline propagates as `cancelled` or
    `deadline` for the batch's own adjudication. */
export async function runBackgroundWait(args: WaitArguments, port: BackgroundControlPort): Promise<BackgroundControlOutcome> {
  const { mode, until, timeoutMs } = args;
  requireOpen(port);
  let targets: readonly Resolved[] = port.resolveTargets();
  const waitUntil = isoAt(epochMs(now()) + timeoutMs);
  while (true) {
    const reason = release(port, targets, mode, until);
    if (reason !== null) return outcome(port, targets, reason);
    if (expired(waitUntil)) return outcome(port, targets, 'timeout');
    const armed = suspend(port, waitUntil);
    try {
      await armed.promise;
    } finally {
      armed.release();
    }
    requireOpen(port);
    targets = port.resolveTargets();
  }
}
