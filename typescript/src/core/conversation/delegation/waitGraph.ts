/** Wait dependencies: wakeups, bounded waits, joins, and cycle detection.

    Waiting never creates a task or a ledger: a waiter registers one wakeup,
    the notification only wakes it, and the committed facts decide the
    return. Dependency edges derive from two committed shapes — the implicit
    parent-joins-child edges and each conversation's admitted observe(wait)
    call — so a restart rebuilds the same graph. */
import { ServiceError } from '../../../errors/serviceError.js';
import { expired, millisecondsUntil } from '../../../util/time.js';
import type { Caller, ConversationEntry, DelegationState } from './state.js';
import { callRecord, childrenOf, conversations, suspendedCall } from './state.js';
import { consume } from './message.js';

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
    restarts the round the same way. */
export async function readyToFinish(state: DelegationState, caller: Caller, interrupted?: () => boolean): Promise<boolean> {
  if (consume(state, caller)) return false;
  if (!(await joinChildren(state, caller, interrupted))) return false;
  return !consume(state, caller);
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

/** The edges of one conversation's admitted observe(wait) suspension. */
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
  const call = suspendedCall(state, caller);
  if (call === undefined) return;
  for (const target of waitTargets(state, caller, call.rawArguments)) {
    if (target.status === 'working') addEdge(graph, entry.key, target.key);
  }
}

/** The resolved targets of one admitted wait's raw arguments. */
function waitTargets(state: DelegationState, caller: Caller, rawArguments: string): ConversationEntry[] {
  let declared: unknown;
  try {
    declared = (JSON.parse(rawArguments) as { conversationIds?: unknown }).conversationIds;
  } catch {
    throw new ServiceError('corrupt-session', 503);
  }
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

function addEdge(graph: Map<string, Set<string>>, from: string, to: string): void {
  const set = graph.get(from) ?? new Set<string>();
  set.add(to);
  graph.set(from, set);
}

/** The first candidate target that reaches the caller in the wait graph. */
export function deadlockTarget(state: DelegationState, caller: ConversationEntry, targets: readonly ConversationEntry[]): ConversationEntry | null {
  const graph = edges(state);
  for (const target of targets) {
    if (reaches(graph, target.key, caller.key)) return target;
  }
  return null;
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
