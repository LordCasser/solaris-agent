/** Cross-conversation DependencyWaitGraph for synchronous cycle detection, delegation mirror edges, and event-driven observation (Layer 3).
 *
 *  Unifies inside one structure (always mutated under lock order `commitMutex -> waitGraph`):
 *  - Explicit sync wait edges (`conversation_observe({ wait: true })`, `conversation_ask`)
 *  - Active delegation mirror edges (`(delegatorId -> targetId, callRef)`) for open delegations owned by active turns
 *  - `inDelegationGateWait` membership for transitive POSIX `SIGTTIN` HITL clock-freeze detection.
 *
 *  NEVER treats conversation tree `parentId -> activeChild` as an implicit wait edge. */
import { ServiceError } from '../../errors/serviceError.js';

export type DelegationMirrorEdge = {
  readonly callRef: string;
  readonly delegatorId: string;
  readonly targetId: string;
};

export class DependencyWaitGraph {
  /** waiterId -> map of targetId -> active explicit wait edge refcount. */
  private readonly explicitEdges = new Map<string, Map<string, number>>();
  /** callRef -> active open delegation mirror edge `(delegatorId -> targetId)`. */
  private readonly activeDelegations = new Map<string, { readonly delegatorId: string; readonly targetId: string }>();
  /** Conversations currently suspended inside `CompletionGate` Step ② waiting on open delegations. */
  private readonly delegationGateWaiters = new Set<string>();
  private readonly listeners = new Set<(changedConversationId?: string) => void>();

  /** Subscribe to any conversation lifecycle, delegation, interaction, inbox, or topology change event. */
  subscribe(listener: (changedConversationId?: string) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  /** Wake all waiting observers and CompletionGate waiters synchronously after a relevant state transition. */
  notify(changedConversationId?: string): void {
    for (const listener of [...this.listeners]) {
      if (!this.listeners.has(listener)) continue;
      try {
        listener(changedConversationId);
      } catch {
        // Observer callbacks cannot disrupt state transitions.
      }
    }
  }

  /** Mark `conversationId` as currently suspended in `CompletionGate` Step ② and emit `stateChange`. */
  enterDelegationGateWait(conversationId: string): void {
    if (!this.delegationGateWaiters.has(conversationId)) {
      this.delegationGateWaiters.add(conversationId);
      this.notify(conversationId);
    }
  }

  /** Clear `conversationId`'s `CompletionGate` Step ② wait flag and emit `stateChange`. */
  leaveDelegationGateWait(conversationId: string): void {
    if (this.delegationGateWaiters.delete(conversationId)) {
      this.notify(conversationId);
    }
  }

  /** Whether `conversationId` is currently suspended in `CompletionGate` Step ②. */
  isInDelegationGateWait(conversationId: string): boolean {
    return this.delegationGateWaiters.has(conversationId);
  }

  /** Check whether adding directed edge(s) `from -> targets` would form a cycle.
   *  - `includeDelegations = true`: checks `explicit ∪ activeDelegation` (for `observe(wait=true)` & `conversation_delegate`).
   *  - `includeDelegations = false`: checks `explicit` only (for `conversation_ask`). */
  wouldCycle(
    from: string,
    targets: readonly string[],
    includeDelegations = true,
  ): boolean {
    for (const target of targets) {
      if (target === from) return true;
      if (this.canReach(target, from, includeDelegations)) return true;
    }
    return false;
  }

  /** Atomically check for cycles on `explicit ∪ activeDelegation` and pre-insert mirror edge `(delegatorId -> targetId, callRef)`.
   *  Caller MUST roll back via `removeDelegationEdge(callRef)` if the subsequent durable commit fails. */
  tryAddDelegationEdge(callRef: string, delegatorId: string, targetId: string): void {
    if (this.wouldCycle(delegatorId, [targetId], true)) {
      throw new ServiceError('deadlock-detected', 409, {
        waiterId: delegatorId,
        targets: [targetId],
        callRef,
      });
    }
    this.activeDelegations.set(callRef, { delegatorId, targetId });
  }

  /** Remove one settled/cancelled/rolled-back delegation mirror edge by `callRef`. */
  removeDelegationEdge(callRef: string): void {
    this.activeDelegations.delete(callRef);
  }

  /** Remove multiple delegation mirror edges (e.g., when a delegator turn terminates or target subtree closes). */
  removeDelegationEdges(callRefs: Iterable<string>): void {
    for (const ref of callRefs) {
      this.activeDelegations.delete(ref);
    }
  }

  /** Replace the entire active delegation mirror edge table (used during `hydrate`, `rewind`, and `recover`). */
  syncDelegations(edges: readonly DelegationMirrorEdge[]): void {
    this.activeDelegations.clear();
    for (const edge of edges) {
      this.activeDelegations.set(edge.callRef, {
        delegatorId: edge.delegatorId,
        targetId: edge.targetId,
      });
    }
  }

  /** Synchronously check for cycles and register explicit wait edges `waiterId -> targetIds`.
   *  - `observe(wait=true)` passes `includeDelegations: true` (default).
   *  - `conversation_ask` passes `includeDelegations: false`.
   *  Returns an idempotent `release()` handle that MUST be invoked in `finally`. */
  tryAcquireWaitEdge(
    waiterId: string,
    targetIds: readonly string[],
    options?: { readonly includeDelegations?: boolean },
  ): () => void {
    const includeDelegations = options?.includeDelegations !== false;
    const uniqueTargets = [...new Set(targetIds)];
    if (this.wouldCycle(waiterId, uniqueTargets, includeDelegations)) {
      throw new ServiceError('deadlock-detected', 409, {
        waiterId,
        targets: uniqueTargets,
      });
    }
    let edges = this.explicitEdges.get(waiterId);
    if (edges === undefined) {
      edges = new Map();
      this.explicitEdges.set(waiterId, edges);
    }
    for (const target of uniqueTargets) {
      edges.set(target, (edges.get(target) ?? 0) + 1);
    }
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const map = this.explicitEdges.get(waiterId);
      if (map === undefined) return;
      for (const target of uniqueTargets) {
        const count = (map.get(target) ?? 0) - 1;
        if (count <= 0) map.delete(target);
        else map.set(target, count);
      }
      if (map.size === 0) this.explicitEdges.delete(waiterId);
    };
  }

  private neighborsOf(node: string, includeDelegations: boolean): string[] {
    const next = new Set<string>();
    const explicit = this.explicitEdges.get(node);
    if (explicit !== undefined) {
      for (const target of explicit.keys()) next.add(target);
    }
    if (includeDelegations) {
      for (const edge of this.activeDelegations.values()) {
        if (edge.delegatorId === node) {
          next.add(edge.targetId);
        }
      }
    }
    return [...next];
  }

  private canReach(start: string, goal: string, includeDelegations: boolean): boolean {
    const visited = new Set<string>();
    const stack: string[] = [start];
    while (stack.length > 0) {
      const current = stack.pop()!;
      if (current === goal) return true;
      if (visited.has(current)) continue;
      visited.add(current);
      for (const neighbor of this.neighborsOf(current, includeDelegations)) {
        if (!visited.has(neighbor)) stack.push(neighbor);
      }
    }
    return false;
  }
}
