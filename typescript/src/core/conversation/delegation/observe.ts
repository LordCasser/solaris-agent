/** conversation_observe: bounded snapshots and the persistent blocking wait.

    A snapshot reads committed facts only. A blocking wait is decided on one
    synchronous boundary: release first (readable mail, or any wait-any target
    already finished), then the wait graph. Mail the host currently allows
    only decides whether this waiter returns now; that read is revocable and
    does not remove edges. Only a passing wait is persisted `running` and
    suspended — no model
    request, no task, no polling. A cycle
    throws `wait-deadlock` and leaves no admitted record. Restart uses that
    same order: a release already committed completes the original call, and
    only a wait that is still blocked can be `wait-deadlock`. */
import { ServiceError } from '../../../errors/serviceError.js';
import type { Change } from '../../../storage/journal.js';
import { now } from '../../../util/time.js';
import type { ToolCallEntry } from '../conversation.js';
import { messageChange } from '../conversation.js';
import type { CallRecord } from '../../tool/records.js';
import { toolReceiptMessage } from '../../tool/records.js';
import { prepareArguments } from './specs.js';
import { COORDINATION_TOOLS } from './specs.js';
import type { Caller, ConversationEntry, DelegationState } from './state.js';
import { childrenOf, requireSameTree, summary, suspendedCall } from './state.js';
import { admitCall, closeInterruptedBatch, completeCall, stageOpenClosures } from './receipts.js';
import { deadlockTarget, releasedWait, watch } from './waitGraph.js';
import { consume } from './message.js';

export const MAX_TARGETS = 100;

/** Resolve the explicit ids, or the caller's direct children, as entries. */
export function resolveTargets(state: DelegationState, caller: Caller, prepared: Record<string, unknown>): ConversationEntry[] {
  const ids = prepared.conversationIds;
  if (ids === undefined) {
    const children = childrenOf(state, caller.turnId);
    if (children.length > MAX_TARGETS) throw new ServiceError('observation-too-large');
    return children.map(child => requireSameTree(state, caller, child.record.conversationId, true));
  }
  if (!Array.isArray(ids) || ids.length < 1 || ids.length > MAX_TARGETS) throw new ServiceError('invalid-arguments');
  if (ids.some(id => typeof id !== 'string') || new Set(ids).size !== ids.length) throw new ServiceError('invalid-arguments');
  return (ids as string[]).map(id => requireSameTree(state, caller, id, true));
}

/** Snapshot the targets, or wait for one to settle or for mail. */
export async function runObserve(state: DelegationState, caller: Caller, entry: ToolCallEntry, prepared: Record<string, unknown>): Promise<Record<string, unknown>> {
  const targets = resolveTargets(state, caller, prepared);
  if (prepared.wait !== true) return { items: targets.map(target => summary(target)), reason: 'snapshot' };
  // Release before the graph: mail this turn can read, or any wait-any target
  // that has already finished. A cycle is only a refusal while the wait is
  // still blocked. Nothing else can admit an edge between this check and the
  // running record; they share this turn of the event loop.
  const release = releasedWait(state, caller, targets);
  if (release !== null) return { items: targets.map(target => summary(target)), reason: release };
  const cycle = deadlockTarget(state, state.entryOf(caller), targets);
  if (cycle !== null) throw waitDeadlock(caller.conversationId, cycle.conversationId);
  admitCall(state, caller, entry, prepared);
  const reason = await awaitTargets(state, targets, caller);
  return observeValue(state, targets, caller, reason);
}

/** Wait until mail for this turn arrives or any target settles.

    `caller.turnId` is the waiting conversation's own turn on both the first
    dispatch and a rebuild: a child keeps its recorded turn and a replayed
    input keeps the turn it was admitted under, so neither reads the turn that
    merely opened the input. Both facts are read from committed records on
    entry and after every wakeup, before the next registration, so a
    notification racing the check is never lost. Deliverable mail comes first:
    it ends the wait with `message` even when a target settled meanwhile. The
    wakeup only asks the wait to look again; it carries no fact of its own. */
async function awaitTargets(state: DelegationState, targets: readonly ConversationEntry[], caller: Caller): Promise<'message' | 'completed'> {
  const ids = targets.map(target => target.conversationId);
  while (true) {
    const found = ids.map(id => state.find(id));
    const current = found.every((target): target is ConversationEntry => target !== undefined) ? found : [];
    const release = releasedWait(state, caller, current);
    if (release !== null) return release;
    await watch(state, caller.deadlineAt, caller.signal);
    caller.qualify?.();
    if (state.closing) throw new ServiceError('cancelled');
  }
}

/** The wait's return value reads the freshest committed summaries. */
function observeValue(state: DelegationState, targets: readonly ConversationEntry[], caller: Caller, reason: 'message' | 'completed'): Record<string, unknown> {
  const items = targets.map(target => summary(requireSameTree(state, caller, target.conversationId, true)));
  return { items, reason };
}

/** Resume one wait admitted before an interruption, then receipt it.

    The admitted record is necessary but not sufficient: a crash can leave a
    running wait that closes a cycle. Recovery uses the same order as a new
    wait: a release that has already committed completes this call, and only
    a wait that is still blocked is refused as `wait-deadlock`. A closure
    that paired the call while the caller was stopped leaves nothing to write. */
export async function resumeWait(state: DelegationState, caller: Caller, call: CallRecord): Promise<void> {
  const prepared = prepareArguments(COORDINATION_TOOLS.get('conversation_observe')!, call.rawArguments);
  const targets = resolveTargets(state, caller, prepared);
  caller.qualify?.();
  if (state.closing || !caller.live() || caller.signal?.aborted) return;
  // Same order as a new wait. Mail does not omit edges, so a message that
  // already releases this waiter has to leave `running` before this resume
  // yields: a sibling judged later in the same restart would otherwise treat
  // the edge as still there. A monotonic release already drops the edge, and
  // its receipt stays after the yield below — publishing it inside the
  // synchronous restart would surface the result before the turn continues.
  // A release that appears during the graph walk (its host read can re-enter)
  // is not a cycle either; that completion uses the same yield.
  const ready = releasedWait(state, caller, targets);
  if (ready === 'message') {
    const held = state.port.trackTool(call.callRef);
    try {
      if (state.closing || !caller.live()) return;
      completeCall(state, caller, declaredCall(caller, call.callRef), prepared, observeValue(state, targets, caller, ready));
    } finally {
      held();
    }
    return;
  }
  if (ready === null) {
    const cycle = deadlockTarget(state, state.entryOf(caller), targets);
    if (cycle !== null && releasedWait(state, caller, targets) === null) {
      rejectWait(state, caller, call, cycle);
      return;
    }
  }
  const release = state.port.trackTool(call.callRef);
  let reason: 'message' | 'completed';
  try {
    reason = await awaitTargets(state, targets, caller);
  } catch (error) {
    if (state.closing) return;
    throw error;
  } finally {
    release();
  }
  if (state.closing || !caller.live()) return;
  completeCall(state, caller, declaredCall(caller, call.callRef), prepared, observeValue(state, targets, caller, reason));
}

/** The refusal shared by a new wait and a restarted one. Status stays 409. */
function waitDeadlock(conversationId: string, targetConversationId: string): ServiceError {
  return new ServiceError('wait-deadlock', 409, {
    constraint: 'wait-cycle',
    conversationId,
    targetConversationId,
  });
}

/** Record one restarted wait as `wait-deadlock` instead of suspending it.

    The receipt matches the live tool failure: code, message and details. The
    calls declared beside the wait and still open close as interrupted work,
    so the history stays pairable and the conversation can continue. */
function rejectWait(state: DelegationState, caller: Caller, call: CallRecord, target: ConversationEntry): void {
  caller.qualify?.();
  const failure = waitDeadlock(caller.conversationId, target.conversationId);
  const error = { code: failure.code, message: failure.message, details: failure.details };
  const entry = declaredCall(caller, call.callRef);
  const receipt = toolReceiptMessage(
    caller.history().length, entry.callRef, entry.name,
    JSON.stringify({ error }), true, now(), caller.requestId, caller.turnId,
  );
  const changes: Change[] = [
    { id: `call:${call.callRef}`, value: { ...call, status: 'failed', error } },
    messageChange(receipt, caller.scope),
  ];
  stageOpenClosures(changes, state, caller.history(), caller, 'result-unknown', {
    keep: new Set([call.callRef]),
    message: 'the interrupted batch never confirmed this call',
  });
  caller.qualify?.();
  state.commit(changes);
}

/** The original model call fact of one admitted coordination call. */
function declaredCall(caller: Caller, callRef: string): ToolCallEntry {
  for (const message of caller.history()) {
    for (const call of message.toolCalls ?? []) {
      if (call.callRef === callRef) return call;
    }
  }
  throw new ServiceError('corrupt-session', 503);
}

/** Resume one interrupted batch's admitted wait, then consume internal messages.

    The wait's batch died with the process that admitted it, so the calls
    declared beside it close first: they may have been dispatched without
    persisting any evidence, which is `result-unknown`, and a receipt is what
    keeps the history pairable. The wait keeps its own record and returns
    through `resumeWait`. */
export async function beforeRound(state: DelegationState, caller: Caller): Promise<void> {
  const suspended = suspendedCall(state, caller);
  if (suspended !== undefined) {
    closeInterruptedBatch(state, caller, suspended.callRef);
    await resumeWait(state, caller, suspended);
  }
  consume(state, caller);
}
