/** Journal boundaries for an opted-in tool batch and its original model receipts. */
import type { ToolSchedulingMode } from '../../definitions/interactiveChannel.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelToolCall } from '../../llm/types.js';
import type { Change } from '../../storage/journal.js';
import { isJsonObject } from '../../util/json.js';
import { now } from '../../util/time.js';
import { messageChange } from '../conversation/conversation.js';
import type { ToolCallEntry } from '../conversation/conversation.js';
import { PREVIEW_STAMP } from '../conversation/delegation/receipts.js';
import { argumentsMarker, referencePrepared } from './arguments.js';
import type { BatchOutcome, ToolChain } from './batch.js';
import { scheduleTaskLocator } from '../model/scheduleProjection.js';
import { errorContent } from './projection.js';
import { callChange, countTurnCalls, parseCall, toolReceiptMessage } from './records.js';
import type { CallRecord } from './records.js';
import { nextScheduleTerminalOrder } from './schedulingTurn.js';
import type { SchedulingTurn } from './schedulingTurn.js';

export type CallSchedule = NonNullable<CallRecord['schedule']>;
export type ScheduledMark = 'entered' | 'closed' | 'too-large';
export type StagedScheduledDispatch = {
  readonly entry: ToolCallEntry;
  readonly queueId: number | undefined;
  readonly prepared: unknown;
  readonly sources: readonly string[];
  readonly open: () => boolean;
  readonly resolve: (mark: ScheduledMark) => void;
  readonly reject: (error: unknown) => void;
};
type RecoveryBudget = {
  fits(changes: readonly Change[]): boolean;
  fitsLine?(changes: readonly Change[]): boolean;
  pair(): boolean;
};

const active = new WeakMap<SchedulingTurn, Map<string, Promise<BatchOutcome>>>();

/** An adopted answer owns one declaration. A reentrant call joins the writer already pairing it. */
export async function onceScheduledBatch(
  chain: ToolChain,
  scheduling: SchedulingTurn,
  batchRef: string,
  calls: readonly ModelToolCall[],
  used: number,
  run: () => Promise<BatchOutcome>,
): Promise<BatchOutcome> {
  let rounds = active.get(scheduling);
  if (rounds === undefined) {
    rounds = new Map();
    active.set(scheduling, rounds);
  }
  const inFlight = rounds.get(batchRef);
  if (inFlight !== undefined) return await inFlight;
  const history = chain.messages();
  const declared = history.find(message => message.role === 'assistant' && message.turnId === chain.turnId
    && message.toolCalls?.some(entry => scheduledRecord(chain, entry.callRef)?.schedule.batchRef === batchRef));
  if (declared?.toolCalls !== undefined) {
    if (declared.toolCalls.length !== calls.length || declared.toolCalls.some((entry, i) => {
      const call = calls[i];
      return entry.id !== call.id || entry.name !== call.name || entry.arguments !== argumentsMarker(call.arguments);
    })) throw new ServiceError('corrupt-session', 503);
    const paired = new Set(history.filter(message => message.role === 'tool').map(message => message.callRef));
    if (declared.toolCalls.some(entry => !paired.has(entry.callRef))) throw new ServiceError('result-unknown', 503);
    return { done: chain.dispatchOpen?.() === false, used: Math.max(used, countTurnCalls(chain.records, chain.turnId)) };
  }
  if (new Set(calls.map(call => call.id)).size !== calls.length) throw new ServiceError('invalid-tool-response');
  const { promise, resolve, reject } = Promise.withResolvers<BatchOutcome>();
  rounds.set(batchRef, promise);
  try {
    void run().then(resolve, reject);
    return await promise;
  } finally {
    rounds.delete(batchRef);
  }
}

type ScheduledRecord = CallRecord & { schedule: CallSchedule };

export function scheduledRecord(chain: ToolChain, callRef: string): ScheduledRecord | undefined {
  const value = chain.records.get(`call:${callRef}`);
  if (!isJsonObject(value) || value.schedule === undefined) return undefined;
  const record = parseCall(callRef, value);
  return record as ScheduledRecord;
}

export function scheduledPlaceholder(chain: ToolChain, entry: ToolCallEntry, schedule: CallSchedule, sources: readonly string[]): Change {
  return callChange({
    callRef: entry.callRef, name: entry.name, rawArguments: entry.arguments, prepared: null, sources: [...sources],
    turnId: chain.turnId, requestId: chain.requestId, status: 'running', dispatchStarted: false, schedule,
  });
}

/** Save the authorized snapshot and the actual assignment before the host can enter. */
export function markScheduledDispatch(
  chain: ToolChain,
  entry: ToolCallEntry,
  queueId: number | undefined,
  prepared: unknown,
  sources: readonly string[],
  open: () => boolean,
  budget: RecoveryBudget,
): ScheduledMark {
  const snapshot = prepared === null ? null : referencePrepared(structuredClone(prepared), chain.artifactsDir);
  const attempt = (canPair: boolean): ScheduledMark => {
    const record = scheduledRecord(chain, entry.callRef);
    if (record?.status !== 'running' || record.dispatchStarted !== false || !open()) return 'closed';
    const schedule = { ...record.schedule, ...(queueId === undefined ? {} : { queueId }) };
    const pending = [callChange({ ...record, prepared: snapshot, sources: [...sources], dispatchStarted: true, schedule })];
    if (!budget.fits(pending)) return canPair && budget.pair() ? attempt(false) : 'too-large';
    // Eligibility checks may re-enter and close the turn. Adopt the mark only against its original placeholder.
    if (!open() || chain.records.get(pending[0].id) !== record) return 'closed';
    chain.commit(pending);
    const saved = scheduledRecord(chain, entry.callRef);
    return open() && saved?.status === 'running' && saved.dispatchStarted === true ? 'entered' : 'closed';
  };
  return attempt(true);
}

/** Commit one initial wave of ordinary scheduled dispatches in a single journal append. */
export function markScheduledDispatchBatch(
  chain: ToolChain,
  items: readonly StagedScheduledDispatch[],
  budget: RecoveryBudget,
): void {
  if (items.length === 0) return;
  if (items.length === 1) {
    const [item] = items;
    try {
      chain.qualify?.();
      item.resolve(markScheduledDispatch(chain, item.entry, item.queueId, item.prepared, item.sources, item.open, budget));
    } catch (error) {
      item.reject(error);
    }
    return;
  }

  const fallback = (): void => {
    for (const item of items) {
      try {
        chain.qualify?.();
        item.resolve(markScheduledDispatch(chain, item.entry, item.queueId, item.prepared, item.sources, item.open, budget));
      } catch (error) {
        item.reject(error);
      }
    }
  };

  try {
    chain.qualify?.();
    const candidates: {
      item: StagedScheduledDispatch;
      record: ScheduledRecord;
      change: Change;
    }[] = [];
    const closed: StagedScheduledDispatch[] = [];
    for (const item of items) {
      const record = scheduledRecord(chain, item.entry.callRef);
      if (record?.status !== 'running' || record.dispatchStarted !== false || !item.open()) {
        closed.push(item);
        continue;
      }
      const snapshot = item.prepared === null ? null : referencePrepared(structuredClone(item.prepared), chain.artifactsDir);
      const schedule = { ...record.schedule, ...(item.queueId === undefined ? {} : { queueId: item.queueId }) };
      const change = callChange({ ...record, prepared: snapshot, sources: [...item.sources], dispatchStarted: true, schedule });
      candidates.push({ item, record, change });
    }
    if (candidates.length === 0) {
      for (const item of closed) item.resolve('closed');
      return;
    }
    if (candidates.length === 1) {
      for (const item of closed) item.resolve('closed');
      const [only] = candidates;
      only.item.resolve(markScheduledDispatch(
        chain, only.item.entry, only.item.queueId, only.item.prepared, only.item.sources, only.item.open, budget,
      ));
      return;
    }
    const allPending = candidates.map(({ change }) => change);
    if (!budget.fits(allPending)) {
      fallback();
      return;
    }
    if (candidates.some(({ item, record, change }) => !item.open() || chain.records.get(change.id) !== record)) {
      fallback();
      return;
    }
    try {
      chain.commit(allPending);
    } catch (error) {
      if (payloadRefused(error)) {
        fallback();
        return;
      }
      throw error;
    }
    for (const item of closed) item.resolve('closed');
    for (const { item } of candidates) {
      const saved = scheduledRecord(chain, item.entry.callRef);
      item.resolve(item.open() && saved?.status === 'running' && saved.dispatchStarted === true ? 'entered' : 'closed');
    }
  } catch (error) {
    for (const item of items) item.reject(error);
  }
}

/** One result commit owns the original CallRecord and all staged coordination effects. */
export function commitScheduledTerminal(
  chain: ToolChain,
  scheduling: SchedulingTurn,
  entry: ToolCallEntry,
  changes: readonly Change[],
  sendBarrier: boolean,
  budget?: RecoveryBudget,
  verify?: () => void,
  batchEntries?: readonly ToolCallEntry[],
  ackMode: ToolSchedulingMode = scheduling.mode,
): boolean {
  if (changes.length === 0) return false;
  if (scheduledRecord(chain, entry.callRef)?.status !== 'running') return false;
  verify?.();
  const previous = scheduledRecord(chain, entry.callRef);
  if (previous?.status !== 'running') return false;
  const callKey = `call:${entry.callRef}`;
  const staged = changes.find(change => change.id === callKey)?.value as CallRecord | undefined;
  const receipt = changes.find(change => isJsonObject(change.value) && change.value.role === 'tool'
    && change.value.callRef === entry.callRef);
  if (staged === undefined || staged.status === 'running' || receipt === undefined || !isJsonObject(receipt.value)
    || typeof receipt.value.content !== 'string') throw new ServiceError('internal-error', 500);
  const terminalOrder = nextScheduleTerminalOrder(chain.records, chain.turnId);
  const record: ScheduledRecord = {
    ...previous, ...staged,
    rawArguments: previous.rawArguments,
    prepared: previous.dispatchStarted === true && staged.backgroundOriginRefs === undefined ? previous.prepared : staged.prepared,
    dispatchStarted: previous.dispatchStarted,
    schedule: {
      ...previous.schedule, ...staged.schedule, content: receipt.value.content, terminalOrder,
      ...(sendBarrier && previous.schedule.forceSerial === true ? { awaitingSend: true } : {}),
    },
  };
  // Allocate the physical index from the sender's current history during pairing.
  const pending = changes.filter(change => change !== receipt).map(change => change.id === callKey ? callChange(record) : change);
  let prefixPaired = false;
  if (record.status === 'succeeded' && record.name === 'conversation_message'
    && pending.some(change => change.id === `inbox:${entry.callRef}`)) {
    // A recipient can validate the inbox as soon as this commit wakes it.
    // Keep the accepted result and the original receipt prefix in this commit.
    const history = chain.messages();
    const declared = history.findLast(message => message.role === 'assistant' && message.turnId === record.turnId
      && message.toolCalls?.some(item => item.callRef === entry.callRef))?.toolCalls;
    if (declared === undefined || typeof receipt.value.createdAt !== 'string') throw new ServiceError('internal-error', 500);
    const position = declared.findIndex(item => item.callRef === entry.callRef);
    pending.push(...pairingChanges(chain, declared.slice(0, position + 1), receipt.value.createdAt, record, history, ackMode));
    prefixPaired = true;
  }
  if (budget !== undefined && !budget.fits(pending)) {
    budget.pair();
    // Pairing can add ACKs and can re-enter a stop writer. Rebuild from what was actually saved.
    return commitScheduledTerminal(chain, scheduling, entry, changes, sendBarrier, undefined, verify, undefined, ackMode);
  }
  let combined: Change[] | undefined;
  if (!prefixPaired && batchEntries !== undefined && record.schedule.ack === undefined
    && typeof receipt.value.createdAt === 'string') {
    const allTerminal = batchEntries.every(item => {
      const current = item.callRef === entry.callRef ? record : scheduledRecord(chain, item.callRef);
      return current !== undefined && current.status !== 'running'
        && current.schedule.ack === undefined && current.schedule.content !== undefined;
    });
    if (allTerminal) {
      const history = chain.messages();
      const pairAt = receipt.value.createdAt === PREVIEW_STAMP ? safeStamp() : receipt.value.createdAt;
      const piggyback = pairingChanges(chain, batchEntries, pairAt, record, history, ackMode);
      if (piggyback.length > 0) {
        const candidate = [...pending, ...piggyback];
        if ((budget === undefined || budget.fits(candidate)) && (budget?.fitsLine === undefined || budget.fitsLine(candidate))) {
          combined = candidate;
        }
      }
    }
  }
  let committedCombined = false;
  if (combined !== undefined) {
    try {
      chain.commit(combined);
      committedCombined = true;
    } catch (error) {
      if (!payloadRefused(error)) throw error;
    }
  }
  if (!committedCombined) {
    try {
      chain.commit(pending);
    } catch (error) {
      if (!payloadRefused(error) || record.error === undefined || pending.length !== 1) throw error;
      const codes = [...new Set([record.error.code, 'internal-error'])];
      for (const [at, code] of codes.entries()) {
        const bounded = { ...record, error: { code }, schedule: { ...record.schedule, content: errorContent(code, code) } };
        try { chain.commit([callChange(bounded)]); break; } catch (refusal) {
          if (!payloadRefused(refusal) || at === codes.length - 1) throw refusal;
        }
      }
    }
  }
  const saved = scheduledRecord(chain, entry.callRef);
  const committed = saved?.status === record.status && saved.schedule.terminalOrder === terminalOrder;
  if (committed) scheduling.notify();
  return committed;
}

function safeStamp(): string {
  try {
    return now();
  } catch {
    return PREVIEW_STAMP;
  }
}

function payloadRefused(error: unknown): boolean {
  return error instanceof ServiceError && (error.code === 'invalid-json' || error.code === 'record-too-large');
}

/** ACK text includes an address usable by the control tool, even for an unusually long provider id. */
export function acknowledge(
  record: Pick<ScheduledRecord, 'callRef' | 'schedule'>,
  ack: 'queued' | 'running',
  mode: ToolSchedulingMode = 'control',
): string {
  if (mode === 'overlap') return JSON.stringify({ status: ack });
  const { batchRef, callId, queueId } = record.schedule;
  const taskId = scheduleTaskLocator({ callRef: record.callRef, batchRef, callId });
  return JSON.stringify({ status: ack, taskId, ...(queueId === undefined ? {} : { queue_id: queueId }) });
}

/** Append one physical receipt per declaration position. Terminal entries already own their content. */
export function pairScheduledBatch(
  chain: ToolChain,
  entries: readonly ToolCallEntry[],
  at: string,
  ackMode: ToolSchedulingMode = 'control',
): boolean {
  try {
    const pending = pairingChanges(chain, entries, at, undefined, undefined, ackMode);
    if (pending.length > 0) chain.commit(pending);
  } catch (error) {
    if (!payloadRefused(error) || entries.length === 1) throw error;
    // The declaration preflight bounds recovery. ACKs can still grow the aggregate line.
    for (const entry of entries) {
      const pending = pairingChanges(chain, [entry], at, undefined, undefined, ackMode);
      if (pending.length > 0) chain.commit(pending);
    }
  }
  const paired = new Set(chain.messages().filter(message => message.role === 'tool').map(message => message.callRef));
  return entries.every(entry => paired.has(entry.callRef));
}

function pairingChanges(
  chain: ToolChain,
  entries: readonly ToolCallEntry[],
  at: string,
  terminal?: ScheduledRecord,
  history = chain.messages(),
  ackMode: ToolSchedulingMode = 'control',
): Change[] {
  const paired = new Set(history.filter(message => message.role === 'tool').map(message => message.callRef));
  const pending: Change[] = [];
  let index = history.length;
  for (const entry of entries) {
    if (paired.has(entry.callRef)) continue;
    const record = terminal?.callRef === entry.callRef ? terminal : scheduledRecord(chain, entry.callRef);
    if (record === undefined || record.schedule.ack !== undefined) throw new ServiceError('corrupt-session', 503);
    let content = record.schedule.content;
    if (record.status === 'running') {
      const ack = record.dispatchStarted === true ? 'running' : 'queued';
      pending.push(callChange({ ...record, schedule: { ...record.schedule, ack } }));
      content = acknowledge(record, ack, ackMode);
    }
    if (content === undefined) throw new ServiceError('corrupt-session', 503);
    const message = toolReceiptMessage(index, entry.callRef, entry.name, content,
      record.status === 'failed' || record.status === 'not-executed', at, chain.requestId, chain.turnId);
    pending.push(messageChange(message, chain.conversationId));
    index += 1;
  }
  return pending;
}
