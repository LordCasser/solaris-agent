/** conversation_observe: bounded snapshots and the persistent blocking wait.

    A snapshot reads committed facts only. A blocking wait is decided on one
    synchronous boundary: this call's own release first, then every other
    admitted wait that can already return is settled, then the wait graph.
    Settling commits that other wait's terminal before the graph is built.
    An opted-in scheduled batch pairs its own receipt in declaration order.
    Mail and a finished target can make a wait returnable; neither
    removes its edges, and a receipt that cannot be committed leaves them
    in place. Only a passing wait is persisted `running` and suspended — no
    model request, no task, no polling. A cycle throws `wait-deadlock` and
    leaves no admitted record. Restart uses that same order. A message
    release commits before the resume yields, so a sibling judged in the
    same restart no longer sees that edge. A target that has already
    finished does not delete the edge; its receipt is committed after the
    yield, and only a wait that is still blocked can be `wait-deadlock`. */
import { ServiceError } from '../../../errors/serviceError.js';
import type { Change } from '../../../storage/journal.js';
import { originalArguments, originalPrepared } from '../../tool/arguments.js';
import { artifactsDirOf } from '../../tool/evidence.js';
import { expired, now } from '../../../util/time.js';
import type { ToolCallEntry } from '../conversation.js';
import { messageChange } from '../conversation.js';
import type { CallRecord } from '../../tool/records.js';
import { toolReceiptMessage } from '../../tool/records.js';
import { prepareArguments } from './specs.js';
import { COORDINATION_TOOLS } from './specs.js';
import type { Caller, ConversationEntry, DelegationState } from './state.js';
import { activeObserveCall, callRecord, childrenOf, conversations, requireSameTree, summary, suspendedCall } from './state.js';
import { admitCall, callRunning, closeInterruptedBatch, completeCall, stageOpenClosures } from './receipts.js';
import { blockingTargets, deadlockTarget, notify, releasedWait, watch } from './waitGraph.js';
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
  // Other admitted waits that can already return are settled here, before
  // the graph exists. Their receipts are committed in this same turn; a
  // wait that cannot be committed still contributes every edge.
  settleReleasedWaits(state);
  const cycle = deadlockTarget(state, state.entryOf(caller), targets);
  if (cycle !== null) throw waitDeadlock(caller.conversationId, cycle.conversationId);
  admitCall(state, caller, entry, prepared);
  if (callRecord(state, entry.callRef)?.schedule !== undefined) state.activeScheduledObserves.add(entry.callRef);
  try {
    const reason = await awaitTargets(state, targets, caller, entry.callRef);
    return observeValue(state, targets, caller, reason);
  } finally {
    state.activeScheduledObserves.delete(entry.callRef);
  }
}

/** Commit paired receipts for admitted waits that can already return.

    Runs inside the admission that is about to build the wait graph, and
    does not yield. Each success removes that wait's edges by leaving
    `running`. A stop, deadline, revoked execution right, or a rejected
    commit leaves the wait running, so the following cycle check still
    sees it. The original waiters are woken only after every receipt that
    did commit is visible. */
function settleReleasedWaits(state: DelegationState): void {
  let settled = false;
  for (const entry of conversations(state).values()) {
    const waiter = callerFor(state, entry);
    if (waiter === undefined) continue;
    const call = activeObserveCall(state, waiter);
    if (call === undefined) continue;
    try {
      if (settleOne(state, waiter, call)) settled = true;
    } catch (error) {
      if (!(error instanceof ServiceError) || error.code === 'corrupt-session') throw error;
    }
  }
  if (settled) notify(state);
}

/** The caller that owns one conversation's admitted wait, when it can be judged. */
function callerFor(state: DelegationState, entry: ConversationEntry): Caller | undefined {
  if (entry.status !== 'working' || entry.turnId === null || entry.requestId === null) return undefined;
  if (entry.child !== undefined) return entry.child.caller();
  const signal = state.port.signalFor(entry.requestId);
  const requestId = entry.requestId;
  return {
    conversationId: entry.conversationId,
    journalKey: entry.key,
    generation: entry.generation,
    turnId: entry.turnId,
    requestId,
    deadlineAt: state.port.deadlineFor(requestId),
    scope: entry.key === 'conversation' ? undefined : entry.conversationId,
    history: () => entry.history(),
    live: () => entry.status === 'working' && !state.closing && !signal.aborted,
    signal,
  };
}

/** Whether this admitted wait may still receive a success receipt. */
function canFinish(state: DelegationState, caller: Caller): boolean {
  return !state.closing && caller.live() && caller.signal?.aborted !== true
    && !expired(caller.deadlineAt) && !state.port.inputSettled(caller.requestId);
}

/** Commit one releasable wait, or leave it running when the receipt cannot land.

    The return condition is read again after the original qualification and
    the current execute decision: a host callback can revoke the mail that
    made the wait look finished. False means no receipt was committed. */
function settleOne(state: DelegationState, caller: Caller, call: CallRecord): boolean {
  if (!callRunning(state, call.callRef) || !canFinish(state, caller)) return false;
  const artifactsDir = artifactsDirOf(state.port.journalPath);
  const rawArguments = call.schedule === undefined ? originalArguments(call.rawArguments, artifactsDir) : undefined;
  const targetArguments = rawArguments ?? call;
  if (releasedWait(state, caller, blockingTargets(state, caller, targetArguments)) === null) return false;
  caller.qualify?.();
  if (!callRunning(state, call.callRef) || !canFinish(state, caller)) return false;
  const sources = call.schedule === undefined ? [] : call.sources;
  if (sources === undefined) throw new ServiceError('corrupt-session', 503);
  const authorized = rawArguments ?? originalPrepared(call.prepared, artifactsDir);
  if (state.port.toolDecision('execute', { name: call.name, arguments: authorized }, sources) !== true) return false;
  const targets = blockingTargets(state, caller, targetArguments);
  const reason = releasedWait(state, caller, targets);
  if (reason === null || (call.schedule !== undefined && !canFinish(state, caller)) || !callRunning(state, call.callRef)) return false;
  const spec = COORDINATION_TOOLS.get('conversation_observe');
  if (spec === undefined) throw new ServiceError('internal-error', 500);
  const prepared = rawArguments === undefined ? call.prepared : prepareArguments(spec, rawArguments);
  completeCall(state, caller, declaredCall(caller, call.callRef), prepared, observeValue(state, targets, caller, reason));
  return !callRunning(state, call.callRef);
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
async function awaitTargets(state: DelegationState, targets: readonly ConversationEntry[], caller: Caller, callRef: string): Promise<'message' | 'completed'> {
  const ids = targets.map(target => target.conversationId);
  while (true) {
    // Another admission may already have committed this receipt. The return
    // value is then discarded by the batch that finds the call closed.
    if (!callRunning(state, callRef)) return 'completed';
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
  const prepared = prepareArguments(
    COORDINATION_TOOLS.get('conversation_observe')!,
    originalArguments(call.rawArguments, artifactsDirOf(state.port.journalPath)),
  );
  const targets = resolveTargets(state, caller, prepared);
  caller.qualify?.();
  if (state.closing || !caller.live() || caller.signal?.aborted) return;
  // Same order as a new wait. Mail does not omit edges, so a message that
  // already releases this waiter has to leave `running` before this resume
  // yields: a sibling judged later in the same restart would otherwise treat
  // the edge as still there. A target that has already finished does not
  // omit the edge either, but its receipt stays after the yield below —
  // publishing it inside the synchronous restart surfaces the result before
  // the turn continues. A release that appears during the graph walk is not
  // a cycle; that completion uses the same yield.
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
    reason = await awaitTargets(state, targets, caller, call.callRef);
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
