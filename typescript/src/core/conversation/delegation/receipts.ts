/** Receipt writes shared by wait resumption, stop and cold recovery.

    Scheduled work can have an early receipt or an independently saved
    terminal. Only the original declaration is paired into tool history. */
import type { Change } from '../../../storage/journal.js';
import { MAX_RECORD_BYTES } from '../../../storage/journal.js';
import { ServiceError } from '../../../errors/serviceError.js';
import { isJsonObject } from '../../../util/json.js';
import { now } from '../../../util/time.js';
import type { ConversationMessage, ToolCallEntry } from '../conversation.js';
import { messageChange } from '../conversation.js';
import { artifactsDirOf, storeEvidence } from '../../tool/evidence.js';
import type { CallEvidence, CallRecord, CallSchedule } from '../../tool/records.js';
import { savedDirectoryReceipt, turnDeclaresSystemSearch } from '../../tool/discovery.js';
import { savedSkillReceipt, turnDeclaresSystemSkill } from '../../tool/skillTools.js';
import { callChange, parseCall, toolReceiptMessage } from '../../tool/records.js';
import { errorContent, projectedContent } from '../../tool/projection.js';
import { nextScheduleTerminalOrder, scheduleBarrierAt } from '../../tool/schedulingTurn.js';
import { COORDINATION_TOOLS } from './specs.js';
import type { Caller, DelegationState } from './state.js';

/** The session id baked into a continuation locator. A journal without one is damaged. */
function committedSessionId(records: ReadonlyMap<string, unknown>): string {
  const saved = records.get('session');
  if (!isJsonObject(saved) || typeof saved.sessionId !== 'string' || saved.sessionId.length === 0) {
    throw new ServiceError('corrupt-session', 503);
  }
  return saved.sessionId;
}

/** The identity fields of one coordination call record. */
function base(caller: Caller, entry: ToolCallEntry, prepared: unknown, status: string): Record<string, unknown> {
  return {
    callRef: entry.callRef,
    name: entry.name,
    rawArguments: entry.arguments,
    prepared,
    status,
    turnId: caller.turnId,
    requestId: caller.requestId,
  };
}

/** Admit an observe that is about to suspend. Scheduled observes already
    have their prepared dispatch facts from the batch owner. A legacy wait
    replaces its placeholder here and becomes eligible for explicit resume. */
export function admitCall(state: DelegationState, caller: Caller, entry: ToolCallEntry, prepared: unknown): void {
  caller.qualify?.();
  const scheduled = scheduledCall(entry.callRef, state.port.records.get(`call:${entry.callRef}`));
  if (scheduled !== undefined) {
    if (scheduled.status !== 'running') throw new ServiceError('cancelled');
    if (scheduled.dispatchStarted !== true || scheduled.prepared == null) throw new ServiceError('corrupt-session', 503);
    return;
  }
  state.commit([{ id: `call:${entry.callRef}`, value: base(caller, entry, prepared, 'running') }]);
}

type ScheduledCall = CallRecord & { schedule: CallSchedule };

function scheduledCall(callRef: string, value: unknown): ScheduledCall | undefined {
  if (!isJsonObject(value) || value.schedule === undefined) return undefined;
  return parseCall(callRef, value) as ScheduledCall;
}

/** A persisted work terminal removes the active wait and its dependency edges. */
export function callRunning(state: DelegationState, callRef: string): boolean {
  const value = state.port.records.get(`call:${callRef}`);
  return isJsonObject(value) && value.status === 'running';
}

/** Commit one resumed wait's answer with its evidence and paired receipt.

    A wait that already left `running` — its own receipt, or a closure that
    paired it — is left as committed. Recovery and a later admission can both
    reach this call; the second writer must not append another receipt. */
export function completeCall(state: DelegationState, caller: Caller, entry: ToolCallEntry, prepared: unknown, value: unknown): void {
  if (!callRunning(state, entry.callRef)) return;
  caller.qualify?.();
  if (!callRunning(state, entry.callRef)) return;
  const artifactsDir = artifactsDirOf(state.port.journalPath);
  const evidence: CallEvidence = storeEvidence(value, artifactsDir);
  const spec = COORDINATION_TOOLS.get(entry.name);
  if (spec === undefined) throw new ServiceError('internal-error', 500);
  const projected = projectedContent(spec, evidence, value, artifactsDir, caller.qualify, {
    callRef: entry.callRef,
    sessionId: () => committedSessionId(state.port.records),
  });
  const scheduled = scheduledCall(entry.callRef, state.port.records.get(`call:${entry.callRef}`));
  if (scheduled !== undefined) {
    if (scheduled.status !== 'running') return;
    const record: CallRecord = {
      ...scheduled, status: 'succeeded', evidence,
      ...(projected.continuation === undefined ? {} : { continuation: projected.continuation }),
      schedule: {
        ...scheduled.schedule, content: projected.content,
        terminalOrder: nextScheduleTerminalOrder(state.port.records, scheduled.turnId),
        ...(scheduled.schedule.forceSerial === true ? { awaitingSend: true } : {}),
      },
    };
    // A different conversation can settle this observe. The original batch
    // still owns receipt order and the lifetime of its other calls.
    const changes = [callChange(record)];
    if (state.port.recoveryBytes(changes) <= MAX_RECORD_BYTES) state.commit(changes);
    return;
  }
  const receipt = toolReceiptMessage(caller.history().length, entry.callRef, entry.name, projected.content, false, now(), caller.requestId, caller.turnId);
  const changes: Change[] = [
    {
      id: `call:${entry.callRef}`,
      value: {
        ...base(caller, entry, prepared, 'running'),
        status: 'succeeded',
        evidence,
        ...(projected.continuation === undefined ? {} : { continuation: projected.continuation }),
      },
    },
    messageChange(receipt, caller.scope),
  ];
  // S6 tails were declared but never dispatched. Their receipts follow the
  // resumed wait in this same commit, before another model can see the batch.
  const tail = undispatchedTail(state, caller, entry.callRef);
  if (tail.size > 0) {
    const keep = new Set(caller.history().flatMap(message => message.toolCalls ?? []).map(call => call.callRef).filter(ref => !tail.has(ref)));
    stageOpenClosures(changes, state, caller.history(), caller, 'result-unknown', {
      keep,
      message: 'the interrupted batch never dispatched this call',
    });
  }
  caller.qualify?.();
  if (!callRunning(state, entry.callRef)) return;
  state.commit(changes);
}

/** What one closure batch keeps open, and the reason its receipts carry. */
export type ClosureScope = {
  /** Call refs that stay open: the admitted wait the caller resumes. */
  keep?: ReadonlySet<string>;
  /** The bounded reason recorded on each closure; the default is a closed conversation. */
  message?: string;
};

/** Fixed-width stand-in for `now()` when a preflight builds a closure it must not stamp.

    A hooked clock is a host callback. The measurement has to stay pure, and a
    real timestamp is the same width, so the byte count does not change. */
export const PREVIEW_STAMP = '9999-12-31T23:59:59.999Z';

/** A non-mutating view of the journal after a not-yet-committed dispatch.

    Recovery staging reads it instead of the live journal when a preflight
    measures the close that would follow that dispatch. Absent means the
    live records and the history's own committed length. */
export type ClosureView = {
  records: ReadonlyMap<string, unknown>;
  history?(scope: string | undefined): readonly ConversationMessage[] | undefined;
};

/** Messages `pending` would append to one conversation, without copying the base when there are none. */
export function overlayMessages(base: readonly ConversationMessage[], scope: string | undefined, pending: readonly Change[]): readonly ConversationMessage[] {
  const added: ConversationMessage[] = [];
  const prefix = scope === undefined ? undefined : `message:${scope}:`;
  for (const change of pending) {
    const main = prefix === undefined && /^message:\d+$/.test(change.id);
    if (!main && (prefix === undefined || !change.id.startsWith(prefix))) continue;
    if (!isJsonObject(change.value)) continue;
    added.push(change.value as ConversationMessage);
  }
  return added.length === 0 ? base : [...base, ...added];
}

/** The closing conversation's identity: the input and turn the closures belong to.

    A closure receipt is written by the turn that ends the conversation, so it
    carries that turn — the same identity Python's `stage_open_closures` takes.
    `scope` is the conversation's message-id scope, absent for the main one. */
type ClosureCaller = { requestId: string; turnId: string; scope?: string };

/** Stage a closing conversation's work terminals and any missing original receipts. */
export function stageOpenClosures(batch: Change[], state: DelegationState, history: readonly ConversationMessage[], caller: ClosureCaller, code: string, scope: ClosureScope = {}, view?: ClosureView, at?: string): void {
  const records = view?.records ?? state.port.records;
  // The preview includes the dispatch that has not landed. Live history
  // keeps the carrier's own count.
  const length = view === undefined ? historyLength(state, caller.scope) : history.length;
  closePendingCalls(batch, records, history, caller, length, { ...scope, code, at, includeUnscheduled: true });
}

/** A plain session uses its replayed journal and history to close after a crash. */
export function stageRunningClosures(batch: Change[], history: readonly ConversationMessage[], records: ReadonlyMap<string, unknown>, caller: ClosureCaller, committedLength: number, code: string, reason = 'conversation closed', at?: string): void {
  closePendingCalls(batch, records, history, caller, committedLength, { code, message: reason, at, includeUnscheduled: true });
}

/** A plain session's live stop owns scheduled calls; legacy batches finish themselves. */
export function stageScheduledClosures(batch: Change[], history: readonly ConversationMessage[], records: ReadonlyMap<string, unknown>, caller: ClosureCaller, code: string, at?: string): void {
  closePendingCalls(batch, records, history, caller, history.length, { code, at });
}

/** The committed length of one conversation's history inside the tree. */
function historyLength(state: DelegationState, scope: string | undefined): number {
  if (scope === undefined) {
    const main = state.port.main;
    if (main === null) throw new ServiceError('corrupt-session', 503);
    return main.history().length;
  }
  const child = [...state.children.values()].find(item => item.record.conversationId === scope);
  if (child !== undefined) return child.messages.length;
  const investigation = state.port.investigations?.().find(item => item.conversationId === scope);
  return investigation === undefined ? 0 : investigation.history().length;
}

type Closing = ClosureScope & { code: string; at?: string; includeUnscheduled?: true };

/** Pair in declaration order, after any receipts already staged in this scope. */
function closePendingCalls(batch: Change[], records: ReadonlyMap<string, unknown>, history: readonly ConversationMessage[], caller: ClosureCaller, committedLength: number, closing: Closing): void {
  const stagedHistory = overlayMessages(history, caller.scope, batch);
  const receipts = new Map(stagedHistory.filter(item => item.role === 'tool').map(item => [item.callRef, item]));
  const stagedCalls = new Map<string, number>();
  for (const [position, change] of batch.entries()) {
    if (change.id.startsWith('call:')) stagedCalls.set(change.id, position);
  }
  const { code, at } = closing;
  const reason = closing.message ?? 'conversation closed';
  let index = committedLength + stagedHistory.length - history.length;
  let terminalOrder: number | undefined;
  for (const message of history) {
    if (message.role !== 'assistant' || message.toolCalls === undefined) continue;
    for (const call of message.toolCalls) {
      if (closing.keep?.has(call.callRef)) continue;
      const receipt = receipts.get(call.callRef);
      if (message.turnId !== caller.turnId && (closing.includeUnscheduled !== true || receipt !== undefined)) continue;
      const id = `call:${call.callRef}`;
      const position = stagedCalls.get(id);
      const saved = position === undefined ? records.get(id) : batch[position].value;
      const scheduled = scheduledCall(call.callRef, saved);
      if (scheduled !== undefined) {
        if (message.turnId !== caller.turnId) continue;
        const abandonSend = scheduled.schedule.awaitingSend === true && (closing.keep?.size ?? 0) === 0
          && scheduleBarrierAt(records, caller.turnId) === scheduled.callRef;
        const closed = closeScheduledCall(scheduled, call, message, receipt, code, reason, abandonSend);
        if (closed !== scheduled) {
          if (scheduled.status === 'running') {
            terminalOrder ??= nextScheduleTerminalOrder(records, caller.turnId);
            closed.schedule.terminalOrder = terminalOrder;
          }
          const change = callChange(closed);
          if (position === undefined) batch.push(change);
          else batch[position] = change;
        }
        if (receipt === undefined) {
          const content = closed.schedule.content;
          if (content === undefined) throw new ServiceError('corrupt-session', 503);
          const failed = closed.status === 'failed' || closed.status === 'not-executed';
          batch.push(messageChange(toolReceiptMessage(index, closed.callRef, closed.name, content, failed,
            at ?? now(), closed.requestId, closed.turnId), caller.scope));
          index += 1;
        }
        continue;
      }
      if (receipt !== undefined || closing.includeUnscheduled !== true) continue;
      const open = openBase(records, call, caller);
      const neverDispatched = open.dispatchStarted === false;
      // Only a lost result may reuse evidence that already committed. A saved
      // stop or an expired deadline keeps that code and does not adopt a body.
      const recoverable = code === 'result-unknown' && !neverDispatched && isJsonObject(saved) ? saved : undefined;
      const directory = recoverable !== undefined && turnDeclaresSystemSearch(records, recoverable.turnId, recoverable.requestId)
        ? savedDirectoryReceipt(recoverable)
        : undefined;
      const skill = directory === undefined && recoverable !== undefined && turnDeclaresSystemSkill(records, recoverable.turnId, recoverable.requestId, recoverable.name)
        ? savedSkillReceipt(recoverable)
        : undefined;
      const restored = directory ?? skill;
      if (restored !== undefined) {
        batch.push(
          { id: `call:${call.callRef}`, value: restored.record },
          messageChange(toolReceiptMessage(index, call.callRef, call.name, restored.content, false, at ?? now(), caller.requestId, caller.turnId), caller.scope),
        );
      } else {
        batch.push(
          { id: `call:${call.callRef}`, value: { ...open, status: neverDispatched ? 'not-executed' : 'failed', error: { code } } },
          messageChange(toolReceiptMessage(index, call.callRef, call.name, errorContent(code, reason), true, at ?? now(), caller.requestId, caller.turnId), caller.scope),
        );
      }
      index += 1;
    }
  }
}

/** Preserve the original ACK or real terminal; only the unresolved work changes. */
function closeScheduledCall(saved: ScheduledCall, entry: ToolCallEntry, declaration: ConversationMessage, receipt: ConversationMessage | undefined, code: string, reason: string, abandonSend: boolean): ScheduledCall {
  const { schedule } = saved;
  if (saved.name !== entry.name || saved.rawArguments !== entry.arguments || schedule.callId !== entry.id
    || saved.turnId !== declaration.turnId || saved.requestId !== declaration.requestId
    || (declaration.responseRef !== undefined && schedule.batchRef !== declaration.responseRef)) throw new ServiceError('corrupt-session', 503);
  if (receipt === undefined) {
    if (schedule.ack !== undefined) throw new ServiceError('corrupt-session', 503);
  } else if (receipt.name !== saved.name || receipt.turnId !== saved.turnId || receipt.requestId !== saved.requestId
    || (saved.status === 'running' && schedule.ack === undefined)) throw new ServiceError('corrupt-session', 503);
  if (saved.status !== 'running') {
    if (!abandonSend) return saved;
    const { awaitingSend: _abandoned, ...terminal } = schedule;
    return { ...saved, schedule: terminal };
  }
  const dispatched = saved.dispatchStarted === true;
  return {
    ...saved, status: dispatched ? 'failed' : 'not-executed', error: { code },
    schedule: { ...schedule, content: errorContent(code, dispatched ? reason : 'the call was never dispatched') },
  };
}

/** Close the calls an interrupted batch left beside its admitted wait.

    Only a process that died while a wait was suspended leaves a running
    admitted call, and that wait's batch died with it. The calls declared
    beside it may have been dispatched without persisting any evidence, so
    each legacy call closes as failed with `result-unknown`; the resumed wait
    keeps its own record for the result the caller is about to write. S6 false
    siblings after that wait stay open until `completeCall` pairs them after
    the wait's own receipt, preserving the original declaration order. */
export function closeInterruptedBatch(state: DelegationState, caller: Caller, suspended: string): void {
  const batch: Change[] = [];
  stageOpenClosures(batch, state, caller.history(), caller, 'result-unknown', {
    keep: new Set([suspended, ...undispatchedTail(state, caller, suspended)]),
    message: 'the interrupted batch never confirmed this call',
  });
  state.commit(batch);
}

/** Unstarted S6 positions after one admitted wait in its original declaration. */
function undispatchedTail(state: DelegationState, caller: Caller, suspended: string): Set<string> {
  for (const message of [...caller.history()].reverse()) {
    const entries = message.toolCalls ?? [];
    const at = entries.findIndex(entry => entry.callRef === suspended);
    if (at < 0) continue;
    return new Set(entries.slice(at + 1).filter(entry => {
      const record = state.port.records.get(`call:${entry.callRef}`);
      return record !== null && typeof record === 'object' && 'status' in record && record.status === 'running'
        && 'dispatchStarted' in record && record.dispatchStarted === false;
    }).map(entry => entry.callRef));
  }
  return new Set();
}

/** The identity of one open call, read back from its persisted record. */
function openBase(records: ReadonlyMap<string, unknown>, call: ToolCallEntry, caller: { requestId: string }): Record<string, unknown> {
  const record = records.get(`call:${call.callRef}`);
  const known = record !== undefined && typeof record === 'object' ? record as Record<string, unknown> : {};
  return { callRef: call.callRef, name: call.name, rawArguments: call.arguments, prepared: known.prepared ?? null, ...(known.dispatchStarted === false || known.dispatchStarted === true ? { dispatchStarted: known.dispatchStarted } : {}), ...(Array.isArray(known.sources) ? { sources: known.sources } : {}), turnId: known.turnId ?? '', requestId: caller.requestId };
}
