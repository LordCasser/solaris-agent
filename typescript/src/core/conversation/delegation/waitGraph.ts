/** Wait dependencies: wakeups, bounded waits, joins, and cycle detection.

    Waiting never creates a task or a ledger: a waiter registers one wakeup,
    the notification only wakes it, and the committed facts decide the
    return. Dependency edges come from parent joins and admitted observe(wait)
    calls. A live scheduled wait also has an in-process owner. Legacy waits
    can rebuild their edges on explicit restart recovery. */
import { ServiceError } from '../../../errors/serviceError.js';
import { expired, millisecondsUntil } from '../../../util/time.js';
import { originalArguments, originalPrepared } from '../../tool/arguments.js';
import { artifactsDirOf } from '../../tool/evidence.js';
import type { Caller, ConversationEntry, DelegationState } from './state.js';
import { activeObserveCall, childrenOf, conversations } from './state.js';
import type { CallRecord } from '../../tool/records.js';
import { isJsonObject } from '../../../util/json.js';
import { completionError, completionGate, consumablePending, consume, unjudgedPending } from './message.js';

/** Wake every registered waiter; each re-checks the committed facts. */
export function notify(state: DelegationState): void {
  for (const wake of [...state.waiters]) wake();
}

/** Register one wakeup and await it, bounded by an optional deadline. */
export async function watch(state: DelegationState, deadlineAt?: string, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) throw new ServiceError('cancelled');
  const { promise, resolve } = Promise.withResolvers<void>();
  state.waiters.push(resolve);
  const abort = (): void => resolve();
  signal?.addEventListener('abort', abort, { once: true });
  let timer: NodeJS.Timeout | undefined;
  try {
    if (deadlineAt !== undefined) {
      timer = setTimeout(resolve, Math.max(0, millisecondsUntil(deadlineAt)));
    }
    await promise;
  } finally {
    const at = state.waiters.indexOf(resolve);
    if (at >= 0) state.waiters.splice(at, 1);
    if (timer !== undefined) clearTimeout(timer);
    signal?.removeEventListener('abort', abort);
  }
  if (signal?.aborted) throw new ServiceError('cancelled');
  if (expired(deadlineAt) && !state.closing) throw new ServiceError('deadline');
}

/** Join children, or let an owning main completion gate defer its candidate.

    The optional predicate reads facts only; child/workflow callers omit it. */
export async function joinChildren(state: DelegationState, caller: Caller, interrupted?: () => boolean): Promise<boolean> {
  while (true) {
    caller.qualify?.();
    if (interrupted?.()) return false;
    const working = childrenOf(state, caller.turnId).filter(child => child.record.status === 'working');
    if (working.length === 0) return true;
    await watch(state, caller.deadlineAt, caller.signal);
  }
}

/** Process accepted messages and finished children before a success commit.

    A message accepted before the commit is consumed first and the caller
    keeps looping: the next model round, not the completion, judges it.
    Children join before the commit, and a message arriving during the join
    restarts the round the same way.

    The completion gate has three outcomes over the messages this turn still
    holds. `consumable` defers the candidate so the next boundary claims it.
    A decided refusal fails this turn with `conversation-forbidden`, and an
    unavailable decision is the existing `authorization-unavailable`
    checkpoint: neither may be discarded by a success. A message accepted
    during the gate's own host callbacks was not judged by it, so the
    candidate defers instead of bypassing that entry.

    A claim and the gate both ask the receiver's current read per message, and
    that read reenters the host. The carrier's own terminal, its input, a
    session close and its deadline are therefore read again around every claim
    and after the gate: a stop or close saved inside the callback wins over the
    candidate, and a deadline that passed inside it is this input's terminal.
    The interactive main conversation and its children have no qualification
    callback of their own, so `guarded` supplies the same re-read. */
export async function readyToFinish(state: DelegationState, caller: Caller, interrupted?: () => boolean): Promise<boolean> {
  const guarded = guardedCaller(state, caller);
  if (consume(state, guarded)) return false;
  if (!(await joinChildren(state, guarded, interrupted))) return false;
  const gate = completionGate(state, caller);
  if (!stillOwns(state, caller, interrupted)) return false;
  if (gate.consumable.length > 0) {
    consume(state, guarded);
    return false;
  }
  if (unjudgedPending(state, caller, gate).length > 0) return false;
  const error = completionError(gate, caller.conversationId);
  if (error !== undefined) throw error;
  return true;
}

/** Whether this carrier still owns a success after one host callback. */
function stillOwns(state: DelegationState, caller: Caller, interrupted?: () => boolean): boolean {
  if (state.closing || interrupted?.() === true || !caller.live() || state.port.inputSettled(caller.requestId)) return false;
  if (expired(caller.deadlineAt)) throw new ServiceError('deadline');
  return true;
}

/** The caller plus the liveness read every claim must re-apply.

    `consume` asks the receiver's current read once per pending message, and a
    stop, close or deadline can be saved by that callback. Re-reading the same
    facts before the claim commits keeps a message from entering a conversation
    that already closed, instead of leaving it claimed under a terminal. */
function guardedCaller(state: DelegationState, caller: Caller): Caller {
  return {
    ...caller,
    qualify: () => {
      if (state.closing || !caller.live()) throw new ServiceError('cancelled');
      if (expired(caller.deadlineAt)) throw new ServiceError('deadline');
      caller.qualify?.();
    },
  };
}

/** Current dependency edges: parent joins plus admitted blocking waits. */
function edges(state: DelegationState): Map<string, Set<string>> {
  const graph = new Map<string, Set<string>>();
  const index = conversations(state);
  for (const child of state.children.values()) {
    if (child.record.status !== 'working') continue;
    const parent = index.get(child.record.parent.conversationKey);
    if (parent !== undefined && parent.status === 'working') {
      addEdge(graph, parent.key, child.record.key);
    }
  }
  for (const entry of index.values()) waitEdges(state, graph, entry);
  return graph;
}

/** A wait-any return that is satisfied by the targets alone.

    No targets, or any target that has already left `working`. This decides
    whether the wait can complete. It does not delete edges: a later commit
    can read that same target as `working` again, and the edge stays until
    this wait's own receipt is committed. */
function monotonicRelease(targets: readonly ConversationEntry[]): boolean {
  return targets.length === 0 || targets.some(target => target.status !== 'working');
}

/** Whether mail this caller can read right now.

    Empty sources are deliverable without asking. Any other pending message
    asks the host's current read, which can be revoked after this returns.
    Either kind ends the wait now; neither is an edge fact. */
function readableMail(state: DelegationState, caller: Caller): boolean {
  return consumablePending(state, caller).length > 0;
}

/** Whether this waiter can return now, before any cycle check.

    Readable mail wins, then a monotonic wait-any release. Null means the
    wait is still blocked. Neither fact deletes an edge: mail can be
    revoked, and a finished target can be read as `working` again. Only
    the wait's own committed receipt takes the call out of `running`. */
export function releasedWait(state: DelegationState, caller: Caller, targets: readonly ConversationEntry[]): 'message' | 'completed' | null {
  if (readableMail(state, caller)) return 'message';
  if (monotonicRelease(targets)) return 'completed';
  return null;
}

/** The edges of one conversation's admitted observe(wait) suspension.

    A running admitted wait contributes its whole set, one edge to every
    target that still resolves, whatever that target's status is. Mail the
    caller can read, an empty target list, and a target that has left
    `working` are return conditions only. The set disappears when the
    call itself leaves `running`. */
function waitEdges(state: DelegationState, graph: Map<string, Set<string>>, entry: ConversationEntry): void {
  if (entry.status !== 'working' || entry.turnId === null || entry.requestId === null) return;
  const child = entry.child;
  const caller: Caller = {
    conversationId: entry.conversationId,
    journalKey: entry.key,
    generation: entry.generation,
    turnId: entry.turnId,
    requestId: entry.requestId,
    deadlineAt: state.port.deadlineFor(entry.requestId),
    scope: child === undefined ? undefined : child.record.conversationId,
    history: () => entry.history(),
    live: () => entry.status === 'working' && !state.closing,
  };
  const call = activeObserveCall(state, caller);
  if (call === undefined) return;
  for (const target of blockingTargets(state, caller, call)) addEdge(graph, entry.key, target.key);
}

/** A scheduled observe uses the prepared business arguments shared with execution and authorization. */
export function blockingTargets(state: DelegationState, caller: Caller, call: string | CallRecord): ConversationEntry[] {
  const declared = typeof call === 'string' || call.schedule === undefined
    ? declaredTargets(state, typeof call === 'string' ? call : call.rawArguments)
    : preparedTargets(originalPrepared(call.prepared, artifactsDirOf(state.port.journalPath)));
  if (declared === undefined) return childrenOf(state, caller.turnId).map(child => child.entry());
  if (!Array.isArray(declared) || declared.some(id => typeof id !== 'string')) {
    throw new ServiceError('corrupt-session', 503);
  }
  return (declared as string[]).map(id => {
    const target = state.find(id);
    if (target === undefined) throw new ServiceError('corrupt-session', 503);
    return target;
  });
}

/** Legacy waits restore their original declaration, including referenced arguments. */
function declaredTargets(state: DelegationState, rawArguments: string): unknown {
  const original = originalArguments(rawArguments, artifactsDirOf(state.port.journalPath));
  try {
    return (JSON.parse(original) as { conversationIds?: unknown }).conversationIds;
  } catch {
    throw new ServiceError('corrupt-session', 503);
  }
}

function preparedTargets(prepared: unknown): unknown {
  if (!isJsonObject(prepared) || prepared.wait !== true) throw new ServiceError('corrupt-session', 503);
  return prepared.conversationIds;
}

function addEdge(graph: Map<string, Set<string>>, from: string, to: string): void {
  const set = graph.get(from) ?? new Set<string>();
  set.add(to);
  graph.set(from, set);
}

/** The cycle decision shared by admission and restart. */
export type CycleDecision = (
  state: DelegationState,
  caller: ConversationEntry,
  targets: readonly ConversationEntry[],
) => ConversationEntry | null;

/** The first candidate target that reaches the caller in the wait graph. */
function findDeadlock(state: DelegationState, caller: ConversationEntry, targets: readonly ConversationEntry[]): ConversationEntry | null {
  const graph = edges(state);
  for (const target of targets) {
    if (reaches(graph, target.key, caller.key)) return target;
  }
  return null;
}

let cycleDecision: CycleDecision = findDeadlock;

/** The first candidate target that reaches the caller in the wait graph.

    Admission and recovery both call this, so a restarted wait is judged on
    the same graph as a new one. */
export function deadlockTarget(state: DelegationState, caller: ConversationEntry, targets: readonly ConversationEntry[]): ConversationEntry | null {
  return cycleDecision(state, caller, targets);
}

/** Install a cycle decision and return the one it replaced.

    Production uses the graph walk. A test replaces it only to persist an
    admitted cycle the live path would refuse, then restores the walk before
    recovery. */
export function replaceCycleDecision(next: CycleDecision): CycleDecision {
  const previous = cycleDecision;
  cycleDecision = next;
  return previous;
}

/** Whether the dependency graph walks from one key to another. */
function reaches(graph: Map<string, Set<string>>, start: string, goal: string): boolean {
  const pending = [start];
  const seen = new Set<string>();
  while (pending.length > 0) {
    const node = pending.pop() as string;
    if (node === goal) return true;
    if (seen.has(node)) continue;
    seen.add(node);
    pending.push(...(graph.get(node) ?? []));
  }
  return false;
}
