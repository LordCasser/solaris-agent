/** conversation_observe: bounded snapshots and the persistent blocking wait.

    A snapshot reads committed facts only. A wait persists its admission
    (the call record stays `running`), passes the wait graph's cycle check,
    and only then suspends the original call — no model request, no task,
    no polling. Restart rebuilds the wait from the admitted call. */
import { ServiceError } from '../../../errors/serviceError.js';
import type { ToolCallEntry } from '../conversation.js';
import type { CallRecord } from '../../tool/records.js';
import { prepareArguments } from './specs.js';
import { COORDINATION_TOOLS } from './specs.js';
import type { Caller, ConversationEntry, DelegationState } from './state.js';
import { childrenOf, requireSameTree, summary, suspendedCall } from './state.js';
import { admitCall, closeInterruptedBatch, completeCall } from './receipts.js';
import { deadlockTarget, watch } from './waitGraph.js';
import { consumablePending, consume } from './message.js';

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
  // Only material the receiver may still read counts as mail: a message whose
  // frozen sources are refused or undecided is not one this turn can claim.
  if (consumablePending(state, caller).length > 0) return { items: targets.map(target => summary(target)), reason: 'message' };
  if (targets.length === 0 || targets.some(target => target.status !== 'working')) {
    return { items: targets.map(target => summary(target)), reason: 'completed' };
  }
  admitCall(state, caller, entry, prepared);
  const cycle = deadlockTarget(state, state.entryOf(caller), targets);
  if (cycle !== null) {
    throw new ServiceError('wait-deadlock', 409, {
      constraint: 'wait-cycle',
      conversationId: caller.conversationId,
      targetConversationId: cycle.conversationId,
    });
  }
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
    if (consumablePending(state, caller).length > 0) return 'message';
    if (!ids.every(id => state.find(id)?.status === 'working')) return 'completed';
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

    Admission already validated the wait against the same graph, so the
    resumed wait only re-reads facts; a closure that paired the call while
    the caller was stopped leaves nothing to write. */
export async function resumeWait(state: DelegationState, caller: Caller, call: CallRecord): Promise<void> {
  const prepared = prepareArguments(COORDINATION_TOOLS.get('conversation_observe')!, call.rawArguments);
  const targets = resolveTargets(state, caller, prepared);
  caller.qualify?.();
  if (state.closing || !caller.live() || caller.signal?.aborted) return;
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
