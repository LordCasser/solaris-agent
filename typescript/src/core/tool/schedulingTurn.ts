/** Coordinates one conversation Turn's tool events with its ordinary answer driver. */
import { isDeepStrictEqual } from 'node:util';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelMessage } from '../../llm/types.js';
import { parseAttemptKey, requestAttempts } from '../../records/attempt.js';
import type { Change } from '../../storage/journal.js';
import { isJsonObject } from '../../util/json.js';
import { callLater, epochMs, now, type Timer } from '../../util/time.js';
import type { FrozenRequest } from '../model/request.js';
import {
  buildScheduleProjection, lastVisibleScheduleProjection, readScheduleProjection, type ScheduleView,
} from '../model/scheduleProjection.js';
import { parseCall, type CallRecord, type CallSchedule } from './records.js';
import { TurnScheduler } from './turnScheduler.js';

const COALESCE_QUIET_MS = 250;
const COALESCE_MAX_MS = 1_200;
const ERROR_SIBLING_GRACE_MS = 1_500;
const UNSEEN_GRACE_MS = 2_000;
const CONFIRMATION_MS = 60_000;
const MAX_TIMER_MS = 2_147_483_647;
const CALL_PREFIX = 'call:';
const REQUEST_PREFIX = 'request:';

function clamp(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, value));
}

type ScheduledCallRecord = CallRecord & { schedule: CallSchedule };
type SchedulingProjection = NonNullable<FrozenRequest['scheduling']>;
type ScheduledAnswer = {
  messages: readonly unknown[];
  scheduling: SchedulingProjection;
  result?: Record<string, unknown>;
};
type SendGate = { callRef: string; until?: number; timer?: Timer };

export interface SchedulingTurnPort {
  readonly turnId: string;
  /** The live Journal view. Its reads reflect a successful synchronous commit. */
  readonly records: ReadonlyMap<string, unknown>;
  /** Optional legacy predicate (defaults to always readable when omitted). */
  read?(call: CallRecord): boolean | null;
  commit(changes: readonly Change[]): void;
  get deadlineAt(): string | undefined;
  onBoundary?(fn: () => void): () => void;
  hasBoundary?(): boolean;
}

function scheduledCall(callRef: string, value: unknown, turnId: string): ScheduledCallRecord | undefined {
  if (!isJsonObject(value) || value.turnId !== turnId || value.schedule === undefined) return undefined;
  const call = parseCall(callRef, value);
  if (call.schedule === undefined) throw new ServiceError('corrupt-session', 503);
  return { ...call, schedule: call.schedule };
}

function* scheduledCallsAt(records: ReadonlyMap<string, unknown>, turnId: string): Iterable<ScheduledCallRecord> {
  for (const [key, value] of records) {
    if (!key.startsWith(CALL_PREFIX)) continue;
    const call = scheduledCall(key.slice(CALL_PREFIX.length), value, turnId);
    if (call !== undefined) yield call;
  }
}

function releaseKey(callRef: string): string {
  return `schedule-release:${callRef}`;
}

function sendReleased(records: ReadonlyMap<string, unknown>, call: ScheduledCallRecord): boolean {
  const release = records.get(releaseKey(call.callRef));
  if (release === undefined) return false;
  if (!isJsonObject(release) || release.callRef !== call.callRef || release.turnId !== call.turnId
    || typeof release.requestRef !== 'string' || typeof release.attempt !== 'number'
    || !Number.isSafeInteger(release.attempt) || release.attempt < 1) throw new ServiceError('corrupt-session', 503);
  return true;
}

function awaitingSend(records: ReadonlyMap<string, unknown>, call: ScheduledCallRecord): boolean {
  return call.status !== 'running' && call.schedule.awaitingSend === true && !sendReleased(records, call);
}

function viewAt(records: ReadonlyMap<string, unknown>, call: ScheduledCallRecord): ScheduleView {
  const { callRef, name, status, schedule } = call;
  const { batchRef, callId, queueId, ack, content, terminalOrder, deliveredRef } = schedule;
  let state: ScheduleView['state'];
  if (status === 'running') state = call.dispatchStarted === true ? 'running' : 'queued';
  else if (awaitingSend(records, call)) state = 'awaiting-send';
  else if (status === 'succeeded') state = 'completed';
  else if (status === 'failed' && call.error?.code === 'cancelled') state = 'cancelled';
  else state = status;
  return {
    callRef, batchRef, callId, name, state,
    ...(queueId === undefined ? {} : { queueId }),
    ...(ack === undefined ? {} : { ack }),
    ...(content === undefined ? {} : { content }),
    ...(status === 'failed' || status === 'not-executed' ? { isError: true } : {}),
    ...(terminalOrder === undefined ? {} : { terminalOrder }),
    ...(deliveredRef === undefined ? {} : { deliveredRef }),
  };
}

/** The durable state of one Turn at the supplied Journal cut, in admission order. */
export function scheduleViewsAt(records: ReadonlyMap<string, unknown>, turnId: string): ScheduleView[] {
  return Array.from(scheduledCallsAt(records, turnId), call => viewAt(records, call));
}

/** The send gate at that cut. A release fact takes precedence over the gate marker. */
export function scheduleBarrierAt(records: ReadonlyMap<string, unknown>, turnId: string): string | undefined {
  for (const call of scheduledCallsAt(records, turnId)) {
    if (awaitingSend(records, call)) return call.callRef;
  }
  return undefined;
}

/** Allocate after the latest durable terminal. One atomic batch can share this order. */
export function nextScheduleTerminalOrder(records: ReadonlyMap<string, unknown>, turnId: string): number {
  let last = 0;
  for (const call of scheduledCallsAt(records, turnId)) last = Math.max(last, call.schedule.terminalOrder ?? 0);
  return last + 1;
}

export { isAdoptableSchedulingReply } from '../model/attempt.js';

function scheduledAnswer(value: unknown, turnId: string): ScheduledAnswer | undefined {
  if (!isJsonObject(value) || (value.purpose !== 'turn' && value.purpose !== 'answer') || !isJsonObject(value.owner)
    || value.owner.turnId !== turnId || value.scheduling === undefined) return undefined;
  const scheduling = readScheduleProjection(value.scheduling);
  if (!Array.isArray(value.messages) || scheduling === undefined || (value.result !== undefined && !isJsonObject(value.result))) {
    throw new ServiceError('corrupt-session', 503);
  }
  return { messages: value.messages, scheduling, result: value.result };
}

function adoptedForDelivery(answer: ScheduledAnswer, requestRef: string, attempt: unknown): boolean {
  const stop = answer.result?.stop;
  return (stop === 'stop' || stop === 'tools') && isJsonObject(attempt) && attempt.stop === stop
    && attempt.status === 'succeeded' && attempt.responseRef === requestRef && attempt.schedulingAccepted === true;
}

/** A terminal original receipt pairs within its own assistant declaration, even when provider IDs repeat. */
function immediateReceipts(messages: readonly unknown[], calls: ReadonlyMap<string, ScheduledCallRecord>): ScheduledCallRecord[] {
  const pairs = new Map<string, ScheduledCallRecord>();
  const included: ScheduledCallRecord[] = [];
  for (const message of messages) {
    if (!isJsonObject(message)) continue;
    if (message.role !== 'tool') {
      pairs.clear();
      if (message.role !== 'assistant' || !Array.isArray(message.toolCalls)) continue;
      for (const entry of message.toolCalls) {
        if (!isJsonObject(entry) || typeof entry.callRef !== 'string' || typeof entry.id !== 'string') continue;
        const call = calls.get(entry.callRef);
        if (call === undefined || call.status === 'running' || call.schedule.ack !== undefined) continue;
        if (call.schedule.batchRef === message.responseRef && call.schedule.callId === entry.id) pairs.set(entry.id, call);
      }
    } else if (typeof message.callId === 'string') {
      const call = pairs.get(message.callId);
      if (call !== undefined && call.schedule.content !== undefined && message.content === call.schedule.content) included.push(call);
      pairs.delete(message.callId);
    }
  }
  return included;
}

function includedResults(answer: ScheduledAnswer, calls: ReadonlyMap<string, ScheduledCallRecord>): Set<string> {
  const included = new Set<string>();
  const include = (call: ScheduledCallRecord): void => {
    included.add(call.callRef);
    const deliveredRef = call.schedule.deliveredRef;
    if (deliveredRef === undefined) return;
    const origin = calls.get(deliveredRef);
    if (origin !== undefined && origin.status !== 'running') included.add(deliveredRef);
  };
  for (const item of answer.scheduling.results) {
    const call = calls.get(item.callRef);
    if (call !== undefined && call.status !== 'running' && item.content === call.schedule.content) include(call);
  }
  for (const call of immediateReceipts(answer.messages, calls)) include(call);
  return included;
}

function callsByRef(records: ReadonlyMap<string, unknown>, turnId: string): Map<string, ScheduledCallRecord> {
  const calls = new Map<string, ScheduledCallRecord>();
  for (const call of scheduledCallsAt(records, turnId)) calls.set(call.callRef, call);
  return calls;
}

/** Whether a legacy or directive stream interrupt discarded this attempt. */
export function isAttemptInterrupted(records: ReadonlyMap<string, unknown>, requestRef: string, attempt: number): boolean {
  return records.has(`interrupt:${requestRef}:${attempt}`) || records.has(`directive-interrupt:${requestRef}:${attempt}`);
}

/** Material covered by an adopted answer's precise frozen payload at this Journal cut. */
export function scheduleDeliveredAt(records: ReadonlyMap<string, unknown>, turnId: string): ReadonlySet<string> {
  const calls = callsByRef(records, turnId);
  const delivered = new Set<string>();
  for (const [key, value] of records) {
    if (!isJsonObject(value) || value.schedulingAccepted !== true) continue;
    const identity = parseAttemptKey(key);
    if (identity === null || identity.number === null || identity.number !== value.number) continue;
    const { requestRef, number } = identity;
    if (isAttemptInterrupted(records, requestRef, number)) continue;
    const answer = scheduledAnswer(records.get(`${REQUEST_PREFIX}${requestRef}`), turnId);
    if (answer === undefined || !adoptedForDelivery(answer, requestRef, value)) continue;
    for (const callRef of includedResults(answer, calls)) delivered.add(callRef);
  }
  return delivered;
}

export class SchedulingTurn {
  readonly serialTools: ReadonlySet<string>;
  readonly scheduler: TurnScheduler;
  private readonly shutdown = new AbortController();
  /** The driver can also observe fatal scheduler errors and the send cap during transport. */
  readonly failureSignal = this.shutdown.signal;
  private readonly waiters = new Set<() => void>();
  private readonly delivered: Set<string>;
  private readonly offScheduler: () => void;
  private readonly offErrors: () => void;
  private answerActive = false;
  private activeWaits = 0;
  private gate?: SendGate;
  /** Refs the previous frozen projection showed as active and read-authorized. */
  private lastShownActive = new Set<string>();
  /** In-memory EMA of observed live model round-trip latency (ms). */
  private observedModelMs?: number;
  /** Consecutive speculative plain candidates rejected solely because work/results were still pending. */
  private wastedCandidates = 0;
  /** First observed scheduler start timestamp (ms) per callRef, for wave-aware coalescing. */
  private readonly runStartedAt = new Map<string, number>();

  constructor(readonly limit: number, serialTools: readonly string[], private readonly port: SchedulingTurnPort) {
    this.serialTools = new Set(serialTools);
    this.scheduler = new TurnScheduler(limit);
    this.delivered = new Set(scheduleDeliveredAt(port.records, port.turnId));
    this.offScheduler = this.scheduler.subscribe(() => this.notify());
    this.offErrors = this.scheduler.subscribeErrors(({ error }) => this.fail(error));
  }

  /** Track observed live model round-trip latency with an in-memory EMA. */
  recordModelLatency(durationMs: number): void {
    if (!Number.isFinite(durationMs) || durationMs < 0) return;
    this.observedModelMs = this.observedModelMs === undefined
      ? durationMs
      : this.observedModelMs * 0.5 + durationMs * 0.5;
  }

  private recordRunningStarts(): void {
    let at: number | undefined;
    for (const entry of this.scheduler.snapshot()) {
      if (entry.state !== 'running' || this.runStartedAt.has(entry.callRef)) continue;
      at ??= epochMs(now());
      this.runStartedAt.set(entry.callRef, at);
    }
  }

  /** Wake model boundaries after a durable change that can precede the scheduler's own event. */
  notify(): void {
    if (this.failureSignal.aborted) return;
    try {
      this.recordRunningStarts();
      this.updateSendGate();
    } catch (error) {
      this.fail(error);
    } finally {
      for (const wake of [...this.waiters]) {
        if (!this.waiters.has(wake)) continue;
        try { wake(); } catch (error) { this.fail(error); }
      }
    }
  }

  /** Observe durable call changes and scheduler transitions through the same wake-up path. */
  subscribe(wake: () => void): () => void {
    this.waiters.add(wake);
    return () => { this.waiters.delete(wake); };
  }

  /** Own one logical answer across its transport attempts. The lease is taken before returning. */
  async acquireAnswer(signal: AbortSignal): Promise<() => void> {
    for (;;) {
      this.bounds(signal, undefined);
      this.checkSendWindow();
      this.requireOpen(signal);
      if (this.canAcquireAnswer()) {
        this.answerActive = true;
        let active = true;
        return () => {
          if (!active) return;
          active = false;
          this.answerActive = false;
          this.notify();
        };
      }
      await this.waitAtBoundary(signal, () => this.canAcquireAnswer() ? true : undefined);
    }
  }

  private canAcquireAnswer(): boolean {
    return !this.answerActive && this.activeWaits === 0;
  }

  canParkWait(): boolean {
    return !this.answerActive && !this.failureSignal.aborted;
  }

  /** A control call parks only once the current answer has been adopted or abandoned. */
  beginWait(): (() => void) | undefined {
    this.failureSignal.throwIfAborted();
    if (!this.canParkWait()) return undefined;
    this.activeWaits += 1;
    this.notify();
    let active = true;
    return () => {
      if (!active) return;
      active = false;
      this.activeWaits -= 1;
      this.notify();
    };
  }

  /** Park the batch before ACK so completed batches and coalesced siblings use original receipts. */
  async waitForRound(
    batchRefs: readonly string[], signal: AbortSignal, deadlineAt?: string, nonAckRefs?: ReadonlySet<string>,
  ): Promise<void> {
    const startedAt = epochMs(now());
    const batchSet = new Set(batchRefs);
    const baseQuiet = this.observedModelMs === undefined
      ? COALESCE_QUIET_MS
      : clamp(Math.round(this.observedModelMs * 0.20), 250, 900);
    const baseMax = this.observedModelMs === undefined
      ? COALESCE_MAX_MS
      : clamp(Math.round(this.observedModelMs * 0.50), 1_200, 2_400);
    const errorGrace = this.observedModelMs === undefined
      ? ERROR_SIBLING_GRACE_MS
      : clamp(Math.round(this.observedModelMs * 0.60), 1_500, 3_000);
    const unseenGrace = this.observedModelMs === undefined
      ? UNSEEN_GRACE_MS
      : clamp(Math.round(this.observedModelMs * 0.60), 2_000, 3_500);
    const scale = this.wastedCandidates > 0 ? 1 + 0.5 * Math.min(this.wastedCandidates, 2) : 1;
    const effectiveMax = this.wastedCandidates > 0 ? Math.min(4_000, Math.round(baseMax * scale)) : baseMax;
    const effectiveQuiet = this.wastedCandidates > 0 ? Math.min(effectiveMax, Math.round(baseQuiet * scale)) : baseQuiet;
    const completedAt = new Map<string, number>();
    let firstSuccessAt: number | undefined;
    let seenBatchTerminals = 0;
    let lastBatchTerminalAt: number | undefined;
    let firstFailureAt: number | undefined;
    let seenUnseenCount = 0;
    let lastUnseenAt: number | undefined;
    let nextWakeAt: number | undefined;

    await this.waitAtBoundary(signal, at => {
      nextWakeAt = undefined;
      if (!this.canAcquireAnswer()) return undefined;
      if (this.gate !== undefined) return true;

      const { records, turnId } = this.port;
      let succeededCount = 0;
      let failedCount = 0;
      let nonAckRunning = false;
      const runningRefs: { ref: string; dispatchStarted: boolean | undefined }[] = [];
      for (const ref of batchRefs) {
        const value = records.get(`${CALL_PREFIX}${ref}`);
        if (!isJsonObject(value) || value.turnId !== turnId) continue;
        const call = parseCall(ref, value);
        if (call.status === 'running') {
          if (nonAckRefs?.has(ref) === true) nonAckRunning = true;
          runningRefs.push({ ref, dispatchStarted: call.dispatchStarted });
          continue;
        }
        if (call.status === 'succeeded' || call.status === 'backgrounded') {
          succeededCount += 1;
          if (!completedAt.has(ref)) completedAt.set(ref, at);
        } else {
          failedCount += 1;
        }
      }
      if (nonAckRunning) return undefined;
      if (this.port.hasBoundary?.() === true) return true;
      const runningCount = batchRefs.length - succeededCount - failedCount;
      if (runningCount === 0) return true;

      const unseenCount = this.countUnseen(batchSet);
      if (unseenCount < seenUnseenCount) {
        seenUnseenCount = unseenCount;
        if (unseenCount === 0) lastUnseenAt = undefined;
      }

      let readyAt = Infinity;
      const batchTerminals = succeededCount + failedCount;
      if (succeededCount > 0) {
        firstSuccessAt ??= at;
        if (batchTerminals > seenBatchTerminals) {
          seenBatchTerminals = batchTerminals;
          lastBatchTerminalAt = at;
        }
        let targetAt = (lastBatchTerminalAt ?? at) + effectiveQuiet;
        if (runningRefs.length === runningCount) {
          let maxCompletedMs = 0;
          for (const [ref, doneAt] of completedAt) {
            const start = this.runStartedAt.get(ref);
            if (start !== undefined && doneAt > start) {
              maxCompletedMs = Math.max(maxCompletedMs, doneAt - start);
            }
          }
          if (maxCompletedMs > 0) {
            let allRemainingBackfilled = true;
            let newestRunningStart = -Infinity;
            for (const { ref, dispatchStarted } of runningRefs) {
              const start = this.runStartedAt.get(ref);
              const backfilledOrQueued = start !== undefined ? start > startedAt : dispatchStarted !== true;
              if (!backfilledOrQueued) {
                allRemainingBackfilled = false;
                break;
              }
              newestRunningStart = Math.max(newestRunningStart, start ?? at);
            }
            if (allRemainingBackfilled && newestRunningStart > -Infinity) {
              const waveTargetAt = newestRunningStart + Math.ceil(maxCompletedMs * 1.25) + 50;
              targetAt = Math.max(targetAt, waveTargetAt);
            }
          }
        }
        readyAt = Math.min(readyAt, Math.min(firstSuccessAt + effectiveMax, targetAt));
      } else if (failedCount > 0) {
        firstFailureAt ??= at;
        readyAt = Math.min(readyAt, firstFailureAt + errorGrace);
      }

      if (unseenCount > 0) {
        if (unseenCount > seenUnseenCount) {
          seenUnseenCount = unseenCount;
          lastUnseenAt = at;
        }
        readyAt = Math.min(readyAt, Math.max(
          startedAt + unseenGrace,
          (lastUnseenAt ?? startedAt) + effectiveQuiet,
        ));
      }

      if (at >= readyAt) return true;
      if (Number.isFinite(readyAt)) nextWakeAt = readyAt;
      return undefined;
    }, deadlineAt, () => this.canAcquireAnswer() ? nextWakeAt : undefined);
  }

  /** A final candidate waits for owned work to converge. A send gate, input, or late failure can supersede it immediately. */
  async readyToFinish(signal: AbortSignal): Promise<boolean> {
    let wasted = false;
    const ready = await this.waitAtBoundary(signal, () => {
      wasted = false;
      if (!this.canAcquireAnswer()) return undefined;
      if (this.gate !== undefined || this.port.hasBoundary?.() === true || this.hasUnseenFailure()) return false;
      if (this.scheduler.snapshot().length > 0) return undefined;
      // The candidate's request already paired the immediate results. An isolated child end may have just paired its own receipt.
      if (this.hasUnseen()) {
        wasted = true;
        return false;
      }
      return true;
    });
    if (!ready && wasted) this.wastedCandidates = Math.min(this.wastedCandidates + 1, 2);
    return ready;
  }

  views(): ScheduleView[] {
    return this.visibleViews(this.port.records);
  }

  /**
   * Freeze this Turn's version-5 scheduling projection.
   *
   * The runtime judgment is intentionally in-memory: a cold-opened Turn starts
   * with an empty shown set and simply re-notifies current active tasks.
   */
  freeze(records: ReadonlyMap<string, unknown> = this.port.records, messages?: readonly ModelMessage[]): SchedulingProjection {
    const barrier = scheduleBarrierAt(records, this.port.turnId);
    const delivered = records === this.port.records ? this.delivered : scheduleDeliveredAt(records, this.port.turnId);
    const present = new Set(delivered);
    if (messages !== undefined) {
      for (const call of immediateReceipts(messages, callsByRef(records, this.port.turnId))) {
        const origin = call.schedule.deliveredRef;
        if (origin !== undefined && this.readable(call, records)) present.add(origin);
      }
    }
    const views = this.visibleViews(records, view => view.callRef === barrier || view.state === 'queued' || view.state === 'running'
      || (view.ack !== undefined && view.content !== undefined && !present.has(view.callRef)));
    if (barrier !== undefined && !views.some(view => view.callRef === barrier)) throw new ServiceError('forbidden', 403);
    const shownActive = new Set(views.filter(view => view.state === 'running' || view.state === 'queued' || view.state === 'awaiting-send')
      .map(view => view.callRef));
    const allSettled = shownActive.size === 0 && this.shownTasksSettled(records);
    const candidate = buildScheduleProjection(
      this.limit, views, present, barrier, 5, allSettled ? { allSettled: true as const } : undefined,
    );
    let projection = candidate;
    if (messages !== undefined && candidate.xml !== undefined && barrier === undefined) {
      const lastVisible = lastVisibleScheduleProjection(messages, records);
      if (lastVisible?.xml === candidate.xml) {
        const lastOrigins = new Set(lastVisible.origins);
        if (shownActive.size > 0 && [...shownActive].every(ref => lastOrigins.has(ref))) {
          const nonActive = views.filter(view => view.state !== 'running' && view.state !== 'queued' && view.state !== 'awaiting-send');
          projection = buildScheduleProjection(this.limit, nonActive, present, undefined, 5);
        }
      }
    }
    this.lastShownActive = shownActive;
    return projection;
  }

  /** Whether every task the previous freeze showed as active has since settled and stays readable. */
  private shownTasksSettled(records: ReadonlyMap<string, unknown>): boolean {
    if (this.lastShownActive.size === 0) return false;
    const calls = callsByRef(records, this.port.turnId);
    for (const callRef of this.lastShownActive) {
      const call = calls.get(callRef);
      // Queued work is still `status: 'running'` until dispatch starts. A revoked or vanished task must not count as settled.
      if (call === undefined || call.status === 'running' || awaitingSend(records, call) || !this.readable(call, records)) return false;
    }
    return true;
  }

  /** Check the absolute send bound before a new attempt, including before its timer callback runs. */
  checkSendWindow(): void {
    this.failureSignal.throwIfAborted();
    const gate = this.gate;
    if (gate?.until !== undefined && epochMs(now()) >= gate.until) this.expireSendGate(gate);
    this.failureSignal.throwIfAborted();
  }

  /** Commit the send proof before the scheduler can dispatch the barrier's successors. */
  confirmed(requestRef: string, record: FrozenRequest, attempt: number): void {
    const gate = this.gate;
    if (gate === undefined || record.scheduling?.barrier !== gate.callRef || !this.confirmationOpen(gate, requestRef, attempt)) return;
    const answer = this.matchAnswer(requestRef, record);
    if (answer === undefined || answer.result !== undefined) return;
    const calls = callsByRef(this.port.records, this.port.turnId);
    const call = calls.get(gate.callRef);
    if (call === undefined || !awaitingSend(this.port.records, call) || !includedResults(answer, calls).has(gate.callRef)) return;
    const readable = this.readable(call, this.port.records);
    if (!this.confirmationOpen(gate, requestRef, attempt)) return;
    if (!readable) throw new ServiceError('forbidden', 403);
    const id = releaseKey(gate.callRef);
    if (this.port.records.has(id)) return;
    const value = { callRef: gate.callRef, turnId: this.port.turnId, requestRef, attempt };
    this.port.commit([{ id, value }]);
    if (this.failureSignal.aborted) return;
    if (!isDeepStrictEqual(this.port.records.get(id), value)) throw new ServiceError('storage-failed', 503);
    this.notify();
  }

  /** Record in memory only the material the adopted response durably covered. */
  accepted(requestRef: string, record: FrozenRequest): void {
    const answer = this.matchAnswer(requestRef, record);
    if (answer === undefined || answer.result === undefined) return;
    const { records, turnId } = this.port;
    const attempt = requestAttempts(records, requestRef).at(-1);
    if (attempt === undefined || isAttemptInterrupted(records, requestRef, attempt.number)
      || !adoptedForDelivery(answer, requestRef, attempt.value)) return;
    const calls = callsByRef(records, turnId);
    for (const callRef of includedResults(answer, calls)) this.delivered.add(callRef);
    if (answer.result.stop === 'tools' && (answer.scheduling.xml !== undefined || this.lastShownActive.size > 0)) {
      this.wastedCandidates = 0;
    }
  }

  stop(): void {
    this.close(new ServiceError('cancelled'));
  }

  /** Close the scheduling driver when the batch can no longer continue. */
  fail(error: unknown): void {
    this.close(error instanceof ServiceError ? error : new ServiceError('internal-error', 500));
  }

  private close(error: ServiceError): void {
    if (this.failureSignal.aborted) return;
    this.clearSendGate();
    this.offScheduler();
    this.offErrors();
    this.shutdown.abort(error);
    this.scheduler.stop();
  }

  private visibleViews(records: ReadonlyMap<string, unknown>, include?: (view: ScheduleView) => boolean): ScheduleView[] {
    const candidates = Array.from(scheduledCallsAt(records, this.port.turnId), call => ({ call, view: viewAt(records, call) }));
    const views: ScheduleView[] = [];
    for (const { call, view } of candidates) {
      if (include?.(view) !== false && this.readable(call, records)) views.push(view);
    }
    return views;
  }

  private readable(call: ScheduledCallRecord, records: ReadonlyMap<string, unknown>): boolean {
    if (!this.readAllowed(call)) return false;
    for (const ref of call.schedule.originRefs ?? []) {
      const origin = scheduledCall(ref, records.get(`${CALL_PREFIX}${ref}`), this.port.turnId);
      if (origin === undefined) throw new ServiceError('corrupt-session', 503);
      if (!this.readAllowed(origin)) return false;
    }
    return true;
  }

  private readAllowed(call: CallRecord): boolean {
    if (this.port.read === undefined) return true;
    const decision = this.port.read(call);
    this.failureSignal.throwIfAborted();
    if (decision === null) throw new ServiceError('authorization-unavailable', 503);
    return decision;
  }

  private hasUnseen(): boolean {
    const records = this.port.records;
    for (const call of scheduledCallsAt(records, this.port.turnId)) {
      if (call.status === 'running' || call.schedule.ack === undefined || call.schedule.content === undefined
        || this.delivered.has(call.callRef)) continue;
      if (this.readable(call, records)) return true;
    }
    return false;
  }

  private hasUnseenFailure(): boolean {
    const records = this.port.records;
    for (const call of scheduledCallsAt(records, this.port.turnId)) {
      if (call.status !== 'failed' || call.schedule.ack === undefined || call.schedule.content === undefined
        || this.delivered.has(call.callRef)) continue;
      if (this.readable(call, records)) return true;
    }
    return false;
  }

  private countUnseen(exclude: ReadonlySet<string>): number {
    const records = this.port.records;
    let count = 0;
    for (const call of scheduledCallsAt(records, this.port.turnId)) {
      if (exclude.has(call.callRef) || call.status === 'running' || call.schedule.ack === undefined
        || call.schedule.content === undefined || this.delivered.has(call.callRef)) continue;
      if (this.readable(call, records)) count += 1;
    }
    return count;
  }

  private updateSendGate(): void {
    const { records, turnId } = this.port;
    const snapshot = this.scheduler.snapshot();
    const waiting = snapshot.find(item => item.state === 'awaiting-send');
    if (waiting !== undefined) {
      const { callRef } = waiting;
      const call = scheduledCall(callRef, records.get(`${CALL_PREFIX}${callRef}`), turnId);
      if (call === undefined || call.status === 'running' || call.schedule.awaitingSend !== true) {
        throw new ServiceError('corrupt-session', 503);
      }
      if (sendReleased(records, call)) {
        this.clearSendGate();
        const deadline = this.port.deadlineAt;
        const ended = deadline !== undefined && epochMs(now()) >= epochMs(deadline);
        if (ended) this.close(new ServiceError('deadline'));
        else if (!this.failureSignal.aborted) this.scheduler.release(callRef);
        return;
      }
    }
    const active = waiting ?? snapshot.find(item => {
      if (item.state !== 'running') return false;
      const call = scheduledCall(item.callRef, records.get(`${CALL_PREFIX}${item.callRef}`), turnId);
      return call !== undefined && awaitingSend(records, call);
    });
    if (this.gate?.callRef === active?.callRef) return;
    this.clearSendGate();
    if (active === undefined) return;
    const gate: SendGate = { callRef: active.callRef };
    this.gate = gate;
    if (this.port.deadlineAt !== undefined) return;
    const until = epochMs(now()) + CONFIRMATION_MS;
    if (this.gate !== gate) return;
    gate.until = until;
    gate.timer = callLater(CONFIRMATION_MS, () => this.expireSendGate(gate));
  }

  private expireSendGate(gate: SendGate): void {
    if (this.gate !== gate) return;
    try {
      const { records, turnId } = this.port;
      const call = scheduledCall(gate.callRef, records.get(`${CALL_PREFIX}${gate.callRef}`), turnId);
      if (call !== undefined && sendReleased(records, call)) this.notify();
      else this.close(new ServiceError('deadline'));
    } catch (error) {
      this.fail(error);
    }
  }

  private clearSendGate(): void {
    const gate = this.gate;
    this.gate = undefined;
    gate?.timer?.cancel();
  }

  private confirmationOpen(gate: SendGate, requestRef: string, attempt: number): boolean {
    if (this.gate !== gate || this.failureSignal.aborted) return false;
    const deadline = this.port.deadlineAt;
    const at = epochMs(now());
    if (this.gate !== gate) return false;
    if (gate.until !== undefined && at >= gate.until) {
      this.expireSendGate(gate);
      return false;
    }
    const records = this.port.records;
    if ((deadline !== undefined && at >= epochMs(deadline)) || isAttemptInterrupted(records, requestRef, attempt)) return false;
    const active = requestAttempts(records, requestRef).at(-1);
    return active?.number === attempt && active.value.status === 'pending';
  }

  private matchAnswer(requestRef: string, record: FrozenRequest): ScheduledAnswer | undefined {
    if ((record.purpose !== 'turn' && (record.purpose as string) !== 'answer') || record.owner.turnId !== this.port.turnId || record.scheduling === undefined) return undefined;
    const stored = scheduledAnswer(this.port.records.get(`${REQUEST_PREFIX}${requestRef}`), this.port.turnId);
    if (stored === undefined || !isDeepStrictEqual(record.scheduling, stored.scheduling)
      || !isDeepStrictEqual(record.messages, stored.messages)) return undefined;
    return stored;
  }

  private async waitAtBoundary<T>(signal: AbortSignal, inspect: (at: number) => T | undefined,
    deadlineAt?: string, wakeAt?: (at: number) => number | undefined): Promise<T> {
    for (;;) {
      const { promise, resolve } = Promise.withResolvers<void>();
      let notified = false;
      const wake = (): void => { notified = true; resolve(); };
      let offBoundary: (() => void) | undefined;
      let timer: Timer | undefined;
      const offSchedule = this.subscribe(wake);
      signal.addEventListener('abort', wake, { once: true });
      this.failureSignal.addEventListener('abort', wake, { once: true });
      try {
        offBoundary = this.port.onBoundary?.(wake);
        const before = this.bounds(signal, deadlineAt);
        let result: T | undefined;
        let after: ReturnType<SchedulingTurn['bounds']>;
        try {
          result = inspect(before.at);
        } finally {
          after = this.bounds(signal, deadlineAt);
        }
        if (!notified && result !== undefined) return result;
        const nextWake = wakeAt?.(after.at);
        if (nextWake !== undefined && before.at < nextWake && nextWake <= after.at) wake();
        const next = Math.min(after.deadline, nextWake !== undefined && nextWake > after.at ? nextWake : Infinity);
        if (!notified && Number.isFinite(next)) timer = callLater(Math.min(next - after.at, MAX_TIMER_MS), wake);
        await promise;
      } finally {
        timer?.cancel();
        offBoundary?.();
        offSchedule();
        signal.removeEventListener('abort', wake);
        this.failureSignal.removeEventListener('abort', wake);
      }
    }
  }

  private bounds(signal: AbortSignal, deadlineAt: string | undefined): { at: number; deadline: number } {
    this.requireOpen(signal);
    const live = this.port.deadlineAt;
    const deadline = Math.min(live === undefined ? Infinity : epochMs(live), deadlineAt === undefined ? Infinity : epochMs(deadlineAt));
    const at = epochMs(now());
    this.requireOpen(signal);
    if (at >= deadline) throw new ServiceError('deadline');
    return { at, deadline };
  }

  private requireOpen(signal: AbortSignal): void {
    if (signal.aborted) throw new ServiceError('cancelled');
    this.failureSignal.throwIfAborted();
  }
}
