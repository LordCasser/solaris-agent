/** Coordinates one conversation Turn's tool events with its model sampling loop. */
import { isDeepStrictEqual } from 'node:util';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelMessage, StoredMessagePart } from '../../llm/types.js';
import { parseAttemptKey, requestAttempts } from '../../records/attempt.js';
import { getBranchMetaView } from '../../records/branchMetaView.js';
import type { Change } from '../../records/change.js';
import { buildToolSchedulingResultsEvent, type StagedRuntimeEventRecord } from '../../records/runtimeEvent.js';
import { isJsonObject } from '../../util/json.js';
import { callLater, epochMs, now, type Timer } from '../../util/time.js';
import {
  buildScheduleProjection, formatScheduleResultsContent, lastVisibleScheduleProjection, readScheduleProjection,
  type SchedulableRequest, type ScheduleProjection, type ScheduleView,
} from './scheduleProjection.js';
import {
  callChange,
  parseCall,
  resolveScheduledCallContent,
  type CallRecord,
  type CallSchedule,
} from '../tools/records.js';
import { TurnScheduler } from './turnScheduler.js';

const COALESCE_QUIET_MS = 250;
const COALESCE_MAX_MS = 1_200;
const ERROR_SIBLING_GRACE_MS = 1_500;
const UNSEEN_GRACE_MS = 2_000;
const MAX_TIMER_MS = 2_147_483_647;
const CALL_PREFIX = 'call:';
const REQUEST_PREFIX = 'request:';

function clamp(value: number, min: number, max: number): number {
  return Math.min(max, Math.max(min, value));
}

type ScheduledCallRecord = CallRecord & { schedule: CallSchedule };
type ScheduledAnswer = {
  messages: readonly unknown[];
  scheduling: ScheduleProjection;
  result?: Record<string, unknown>;
};

export interface SchedulingTurnPort {
  readonly turnId: string;
  /** The live Journal view. Its reads reflect a successful synchronous commit. */
  readonly records: ReadonlyMap<string, unknown>;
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
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.calls()) {
      if (slot.meta.turnId !== turnId || slot.meta.hasSchedule !== true) continue;
      const value = records.get(`${CALL_PREFIX}${slot.meta.callRef}`);
      const call = scheduledCall(slot.meta.callRef, value, turnId);
      if (call !== undefined) yield call;
    }
    return;
  }
  for (const key of records.keys()) {
    if (!key.startsWith(CALL_PREFIX)) continue;
    const call = scheduledCall(key.slice(CALL_PREFIX.length), records.get(key), turnId);
    if (call !== undefined) yield call;
  }
}

function viewOf(call: ScheduledCallRecord): ScheduleView {
  const { callRef, name, status, schedule } = call;
  const { batchRef, callId, ack, terminalOrder, deliveredRef } = schedule;
  const content = resolveScheduledCallContent(call);
  let state: ScheduleView['state'];
  if (status === 'running') state = call.dispatchStarted === true ? 'running' : 'queued';
  else if (status === 'succeeded') state = 'completed';
  else if (status === 'failed' && call.error?.code === 'cancelled') state = 'cancelled';
  else state = status;
  return {
    callRef, batchRef, callId, name, state,
    ...(ack === undefined ? {} : { ack }),
    ...(content === undefined ? {} : { content }),
    ...(status === 'failed' || status === 'not-executed' ? { isError: true } : {}),
    ...(terminalOrder === undefined ? {} : { terminalOrder }),
    ...(deliveredRef === undefined ? {} : { deliveredRef }),
  };
}

/** Allocate after the latest durable terminal. One atomic batch can share this order. */
export function nextScheduleTerminalOrder(records: ReadonlyMap<string, unknown>, turnId: string): number {
  let last = 0;
  for (const call of scheduledCallsAt(records, turnId)) last = Math.max(last, call.schedule.terminalOrder ?? 0);
  return last + 1;
}

export { isAdoptableSchedulingReply } from '../../llm/attempt.js';

function scheduledAnswer(value: unknown, turnId: string): ScheduledAnswer | undefined {
  if (!isJsonObject(value) || value.purpose !== 'turn' || !isJsonObject(value.owner)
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
      const callContent = call === undefined ? undefined : resolveScheduledCallContent(call);
      if (call !== undefined && callContent !== undefined && message.content === callContent) included.push(call);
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
    if (call !== undefined && call.status !== 'running' && item.content === resolveScheduledCallContent(call)) include(call);
  }
  for (const call of immediateReceipts(answer.messages, calls)) include(call);
  return included;
}

function callsByRef(records: ReadonlyMap<string, unknown>, turnId: string): Map<string, ScheduledCallRecord> {
  const calls = new Map<string, ScheduledCallRecord>();
  for (const call of scheduledCallsAt(records, turnId)) calls.set(call.callRef, call);
  return calls;
}

/** Build `call:<callRef>` updates marking newly delivered ACKed calls with `schedule.delivered = true`
 *  for the same atomic commit as an adopted scheduling reply (`stop === 'stop' || stop === 'tools'`).
 *  Covers BOTH `completedRequest.scheduling.results` (`item.callRef` + `call.schedule.deliveredRef`)
 *  AND `immediateReceipts(completedRequest.messages, calls)` (`call.schedule.deliveredRef`). */
export function buildScheduleDeliveredChanges(
  records: ReadonlyMap<string, unknown>,
  turnId: string,
  completedRequest: SchedulableRequest,
  stop: unknown,
): Change[] {
  if ((stop !== 'stop' && stop !== 'tools') || completedRequest.scheduling === undefined) {
    return [];
  }
  const calls = callsByRef(records, turnId);
  const deliveredRefs = includedResults(
    { messages: completedRequest.messages, scheduling: completedRequest.scheduling },
    calls,
  );
  const changes: Change[] = [];
  for (const callRef of deliveredRefs) {
    const existing = calls.get(callRef);
    if (
      existing !== undefined
      && existing.status !== 'running'
      && existing.schedule.ack !== undefined
      && existing.schedule.delivered !== true
    ) {
      changes.push(
        callChange({
          ...existing,
          schedule: { ...existing.schedule, delivered: true },
        }),
      );
    }
  }
  return changes;
}

/** Whether a stream interrupt discarded this attempt. */
export function isAttemptInterrupted(records: ReadonlyMap<string, unknown>, requestRef: string, attempt: number): boolean {
  return records.has(`interrupt:${requestRef}:${attempt}`) || records.has(`directive-interrupt:${requestRef}:${attempt}`);
}

/** Collect undelivered late settled scheduled calls for `(turnId)` at `BoundaryCommit` and build a single
 *  persistent `role: 'event'` (`tool_scheduling_results`) record (preserving any multimodal `receiptParts` images)
 *  plus atomic `call.schedule.delivered = true` updates. */
export function collectPendingLateSchedulingResults(
  records: ReadonlyMap<string, unknown>,
  turnId: string,
  limit: number,
  stamp = now(),
): {
  readonly event: StagedRuntimeEventRecord;
  readonly callChanges: readonly Change[];
  readonly deliveredRefs: readonly string[];
} | null {
  const calls = callsByRef(records, turnId);
  if (calls.size === 0) return null;
  const delivered = scheduleDeliveredAt(records, turnId);
  const views: ScheduleView[] = [];
  for (const call of calls.values()) {
    const view = viewOf(call);
    if (view.ack !== undefined && view.state !== 'queued' && view.state !== 'running' && view.content !== undefined && !delivered.has(view.callRef)) {
      views.push(view);
    }
  }
  if (views.length === 0) return null;
  const projection = buildScheduleProjection(Math.max(1, limit), views, delivered);
  if (projection.results.length === 0) return null;

  const content = formatScheduleResultsContent(projection.results);
  const deliveredRefs: string[] = [];
  const callChanges: Change[] = [];
  const imageParts: StoredMessagePart[] = [];
  const marked = new Set<string>();

  const markCallDelivered = (callRef: string): void => {
    if (marked.has(callRef)) return;
    marked.add(callRef);
    deliveredRefs.push(callRef);
    const existing = calls.get(callRef);
    if (existing !== undefined && existing.status !== 'running' && existing.schedule.delivered !== true) {
      callChanges.push(callChange({
        ...existing,
        schedule: { ...existing.schedule, delivered: true },
      }));
    }
  };

  for (const item of projection.results) {
    markCallDelivered(item.callRef);
    const call = calls.get(item.callRef);
    if (call !== undefined) {
      if (call.schedule.deliveredRef !== undefined) {
        const origin = calls.get(call.schedule.deliveredRef);
        if (origin !== undefined && origin.status !== 'running') {
          markCallDelivered(origin.callRef);
        }
      }
      if (call.receiptParts !== undefined) {
        for (const part of call.receiptParts) {
          if (part.type === 'image') {
            imageParts.push(part);
          }
        }
      }
    }
  }

  const parts: StoredMessagePart[] | undefined = imageParts.length > 0
    ? [{ type: 'text', text: content }, ...imageParts]
    : undefined;

  return {
    event: buildToolSchedulingResultsEvent({
      content,
      callRefs: deliveredRefs,
      ...(parts === undefined ? {} : { parts }),
      createdAt: stamp,
    }),
    callChanges,
    deliveredRefs,
  };
}

/** Material covered by an adopted Turn request's precise frozen payload (or BoundaryCommit/recovery `delivered: true`) at this Journal cut. */
export function scheduleDeliveredAt(records: ReadonlyMap<string, unknown>, turnId: string): ReadonlySet<string> {
  const calls = callsByRef(records, turnId);
  const delivered = new Set<string>();
  for (const call of calls.values()) {
    if (call.status !== 'running' && call.schedule.delivered === true) {
      delivered.add(call.callRef);
    }
  }
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.attempts()) {
      if (slot.meta.turnId !== turnId || slot.meta.status !== 'succeeded') continue;
      const value = records.get(slot.meta.key);
      if (!isJsonObject(value) || value.schedulingAccepted !== true) continue;
      const identity = parseAttemptKey(slot.meta.key);
      if (identity === null || identity.number === null || identity.number !== value.number) continue;
      const { requestRef, number } = identity;
      if (isAttemptInterrupted(records, requestRef, number)) continue;
      const answer = scheduledAnswer(records.get(`${REQUEST_PREFIX}${requestRef}`), turnId);
      if (answer === undefined || !adoptedForDelivery(answer, requestRef, value)) continue;
      for (const callRef of includedResults(answer, calls)) delivered.add(callRef);
    }
    return delivered;
  }
  for (const key of records.keys()) {
    const identity = parseAttemptKey(key);
    if (identity === null || identity.number === null) continue;
    const value = records.get(key);
    if (!isJsonObject(value) || value.schedulingAccepted !== true || identity.number !== value.number) continue;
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
  /** The driver observes fatal scheduler errors through this signal. */
  readonly failureSignal = this.shutdown.signal;
  private readonly waiters = new Set<() => void>();
  private readonly delivered: Set<string>;
  private readonly offScheduler: () => void;
  private readonly offErrors: () => void;
  private answerActive = false;
  private activeWaits = 0;
  /** Refs the previous frozen projection showed as active. */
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

  /** Own one logical model step across its transport attempts. The lease is taken before returning. */
  async acquireAnswer(signal: AbortSignal): Promise<() => void> {
    for (;;) {
      this.bounds(signal, undefined);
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

  /** A suspend-wait call parks only once the current sampling step has been adopted or abandoned. */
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

  /** A final candidate waits for owned work to converge. External input or a late failure supersedes it immediately. */
  async readyToFinish(signal: AbortSignal): Promise<boolean> {
    let wasted = false;
    const ready = await this.waitAtBoundary(signal, () => {
      wasted = false;
      if (!this.canAcquireAnswer()) return undefined;
      if (this.port.hasBoundary?.() === true || this.hasUnseenFailure()) return false;
      if (this.scheduler.snapshot().length > 0) return undefined;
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
  freeze(records: ReadonlyMap<string, unknown> = this.port.records, messages?: readonly ModelMessage[]): ScheduleProjection {
    const delivered = records === this.port.records ? this.delivered : scheduleDeliveredAt(records, this.port.turnId);
    const present = new Set(delivered);
    if (messages !== undefined) {
      for (const call of immediateReceipts(messages, callsByRef(records, this.port.turnId))) {
        const origin = call.schedule.deliveredRef;
        if (origin !== undefined) present.add(origin);
      }
    }
    const views = this.visibleViews(records, view => view.state === 'queued' || view.state === 'running'
      || (view.ack !== undefined && view.content !== undefined && !present.has(view.callRef)));
    const shownActive = new Set(views.filter(view => view.state === 'running' || view.state === 'queued')
      .map(view => view.callRef));
    const allSettled = shownActive.size === 0 && this.shownTasksSettled(records);
    const candidate = buildScheduleProjection(
      this.limit, views, present, allSettled ? { allSettled: true as const } : undefined,
    );
    let projection = candidate;
    if (messages !== undefined && candidate.xml !== undefined) {
      const lastVisible = lastVisibleScheduleProjection(messages, records);
      if (lastVisible?.xml === candidate.xml) {
        const lastOrigins = new Set(lastVisible.origins);
        if (shownActive.size > 0 && [...shownActive].every(ref => lastOrigins.has(ref))) {
          const nonActive = views.filter(view => view.state !== 'running' && view.state !== 'queued');
          projection = buildScheduleProjection(this.limit, nonActive, present);
        }
      }
    }
    this.lastShownActive = shownActive;
    return projection;
  }

  /** Whether every task the previous freeze showed as active has since settled. */
  private shownTasksSettled(records: ReadonlyMap<string, unknown>): boolean {
    if (this.lastShownActive.size === 0) return false;
    const calls = callsByRef(records, this.port.turnId);
    for (const callRef of this.lastShownActive) {
      const call = calls.get(callRef);
      if (call === undefined || call.status === 'running') return false;
    }
    return true;
  }

  /** Mark callRefs already durably persisted as `tool_scheduling_results` events in `BoundaryCommit`. */
  markDelivered(callRefs: readonly string[]): void {
    for (const ref of callRefs) {
      this.delivered.add(ref);
    }
  }

  /** Record in memory only the material the adopted response durably covered. */
  accepted(requestRef: string, record: SchedulableRequest): void {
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
    this.offScheduler();
    this.offErrors();
    this.shutdown.abort(error);
    this.scheduler.stop();
  }

  private visibleViews(records: ReadonlyMap<string, unknown>, include?: (view: ScheduleView) => boolean): ScheduleView[] {
    const views: ScheduleView[] = [];
    for (const call of scheduledCallsAt(records, this.port.turnId)) {
      const view = viewOf(call);
      if (include?.(view) !== false) views.push(view);
    }
    return views;
  }

  private hasUnseen(): boolean {
    const records = this.port.records;
    for (const call of scheduledCallsAt(records, this.port.turnId)) {
      if (call.status === 'running' || call.schedule.ack === undefined || call.schedule.delivered === true
        || resolveScheduledCallContent(call) === undefined || this.delivered.has(call.callRef)) continue;
      return true;
    }
    return false;
  }

  private hasUnseenFailure(): boolean {
    const records = this.port.records;
    for (const call of scheduledCallsAt(records, this.port.turnId)) {
      if (call.status !== 'failed' || call.schedule.ack === undefined || call.schedule.delivered === true
        || resolveScheduledCallContent(call) === undefined || this.delivered.has(call.callRef)) continue;
      return true;
    }
    return false;
  }

  private countUnseen(exclude: ReadonlySet<string>): number {
    const records = this.port.records;
    let count = 0;
    for (const call of scheduledCallsAt(records, this.port.turnId)) {
      if (exclude.has(call.callRef) || call.status === 'running' || call.schedule.ack === undefined
        || call.schedule.delivered === true || resolveScheduledCallContent(call) === undefined
        || this.delivered.has(call.callRef)) continue;
      count += 1;
    }
    return count;
  }

  private matchAnswer(requestRef: string, record: SchedulableRequest): ScheduledAnswer | undefined {
    if (record.purpose !== 'turn' || record.owner.turnId !== this.port.turnId || record.scheduling === undefined) return undefined;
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
