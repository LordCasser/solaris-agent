/** Cross-conversation DependencyWaitGraph for synchronous cycle detection and event-driven observation (Layer 3).
 *
 *  Combines:
 *  - Implicit active parent->child edges (`child.lifecycle === 'active'`)
 *  - Explicit wait edges acquired synchronously at `BatchAdmit` by `conversation_observe({ wait: true })`
 *
 *  Prevents cyclic waits (`A <-> B`, `A -> B -> C -> A`, self-wait, and child waiting on active
 *  ancestor) with immediate `ServiceError('deadlock-detected', 409)` before suspending. */
import { ServiceError } from '../../../errors/serviceError.js';

export type ImplicitEdgesProvider = (conversationId: string) => readonly string[];

export class DependencyWaitGraph {
  /** waiterId -> map of targetId -> active edge refcount (supports concurrent waits from same waiter). */
  private readonly explicitEdges = new Map<string, Map<string, number>>();
  private readonly listeners = new Set<(changedConversationId?: string) => void>();

  constructor(private readonly activeChildrenOf: ImplicitEdgesProvider) {}

  /** Subscribe to any conversation lifecycle, inbox, or topology change event. */
  subscribe(listener: (changedConversationId?: string) => void): () => void {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  }

  /** Wake all waiting observers synchronously after a relevant state transition. */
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

  /** Check whether adding directed edge(s) `from -> targets` would form a cycle in the combined wait graph. */
  wouldCycle(
    from: string,
    targets: readonly string[],
    extraEdge?: { from: string; to: string; removeEdge?: { from: string; to: string } },
  ): boolean {
    for (const target of targets) {
      if (target === from) return true;
      if (this.canReach(target, from, extraEdge)) return true;
    }
    return false;
  }

  /** Check whether reparenting `childId` from `oldParentId` to `newParentId` creates a cycle in the wait graph. */
  wouldCycleOnReparent(childId: string, oldParentId: string | null, newParentId: string, childIsActive: boolean): boolean {
    if (!childIsActive) return false;
    const extra = {
      from: newParentId,
      to: childId,
      ...(oldParentId === null ? {} : { removeEdge: { from: oldParentId, to: childId } }),
    };
    return this.wouldCycle(newParentId, [childId], extra);
  }

  /** Synchronously check for cycles and register explicit wait edges `waiterId -> targetIds`.
   *  Returns an idempotent `release()` handle that MUST be invoked in `finally`. */
  tryAcquireWaitEdge(waiterId: string, targetIds: readonly string[]): () => void {
    const uniqueTargets = [...new Set(targetIds)];
    if (this.wouldCycle(waiterId, uniqueTargets)) {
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

  private neighborsOf(
    node: string,
    extraEdge?: { from: string; to: string; removeEdge?: { from: string; to: string } },
  ): string[] {
    const next = new Set<string>();
    for (const child of this.activeChildrenOf(node)) {
      if (extraEdge?.removeEdge !== undefined
        && extraEdge.removeEdge.from === node
        && extraEdge.removeEdge.to === child) {
        continue;
      }
      next.add(child);
    }
    const explicit = this.explicitEdges.get(node);
    if (explicit !== undefined) {
      for (const target of explicit.keys()) next.add(target);
    }
    if (extraEdge !== undefined && extraEdge.from === node) {
      next.add(extraEdge.to);
    }
    return [...next];
  }

  private canReach(
    start: string,
    goal: string,
    extraEdge?: { from: string; to: string; removeEdge?: { from: string; to: string } },
  ): boolean {
    const visited = new Set<string>();
    const stack: string[] = [start];
    while (stack.length > 0) {
      const current = stack.pop()!;
      if (current === goal) return true;
      if (visited.has(current)) continue;
      visited.add(current);
      for (const neighbor of this.neighborsOf(current, extraEdge)) {
        if (!visited.has(neighbor)) stack.push(neighbor);
      }
    }
    return false;
  }
}
