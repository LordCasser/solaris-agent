/** Durable `delegation:<callRef>` settlement helpers, QNX late-reply filters, WaitGraph mirror extraction, and POSIX `SIGTTIN` transitive HITL predicate. */
import type { Change } from '../../records/change.js';
import {
  compactReclaimedPendingDirective,
  CONVERSATION_PREFIX,
  loadQueuedPendingDirectives,
  parseConversationRecord,
  pendingDirectiveChange,
  type ConversationRecord,
  type PauseReason,
  type PendingDirectiveRecord,
} from '../../records/conversation.js';
import {
  buildDelegationOutcome,
  delegationChange,
  isOpenDelegationStatus,
  loadDelegationByRef,
  loadDelegations,
  loadDelegationsForTarget,
  loadDelegationsForTurn,
  type DelegationOutcome,
  type DelegationRecord,
  type DelegationSettledStatus,
} from '../../records/delegation.js';
import type { DelegationMirrorEdge } from './waitGraph.js';

export type DelegationSettlementBatch = {
  readonly changes: readonly Change[];
  readonly settledCallRefs: readonly string[];
  readonly affectedDelegatorIds: ReadonlySet<string>;
};

export type PausedDelegationSettlementBatch = DelegationSettlementBatch & {
  readonly reclaimedDirectiveIds: ReadonlySet<string>;
};

/** Settle any open `running` delegation(s) bound to `(targetCid, targetTurnId)` on terminal turn completion/failure/cancel. */
export function settleTargetRunningDelegationChanges(
  records: ReadonlyMap<string, unknown>,
  targetCid: string,
  targetTurnId: string,
  status: DelegationSettledStatus,
  outcome: DelegationOutcome,
  stamp: string,
): DelegationSettlementBatch {
  const changes: Change[] = [];
  const settledCallRefs: string[] = [];
  const affectedDelegatorIds = new Set<string>();
  const pauseReason = status === 'paused' ? (outcome.pauseReason ?? null) : null;
  for (const d of loadDelegationsForTarget(records, targetCid, true)) {
    if (d.status !== 'running' || d.targetTurnId !== targetTurnId) continue;
    changes.push(
      delegationChange({
        ...d,
        status,
        settledAt: stamp,
        pauseReason,
        outcome,
      }),
    );
    settledCallRefs.push(d.delegationRef);
    affectedDelegatorIds.add(d.delegatorConversationId);
  }
  return { changes, settledCallRefs, affectedDelegatorIds };
}

/** POSIX `WUNTRACED`: when target `targetCid` enters `paused(pauseReason)`, atomically settle BOTH its `running`
 *  delegation(s) AND its `queued` delegation(s) to `status: 'paused'` (with `pauseReason`), selectively reclaiming
 *  ONLY `pending-directive` items carrying `rec.delegation` (leaving normal host `followUp`s untouched). */
export function settleTargetPausedDelegationsChanges(
  records: ReadonlyMap<string, unknown>,
  targetCid: string,
  pauseReason: PauseReason,
  stamp: string,
): PausedDelegationSettlementBatch {
  const changes: Change[] = [];
  const settledCallRefs: string[] = [];
  const affectedDelegatorIds = new Set<string>();
  const reclaimedDirectiveIds = new Set<string>();
  const outcome = buildDelegationOutcome({ status: 'paused', pauseReason });

  for (const d of loadDelegationsForTarget(records, targetCid, true)) {
    changes.push(
      delegationChange({
        ...d,
        status: 'paused',
        settledAt: stamp,
        pauseReason,
        outcome,
      }),
    );
    settledCallRefs.push(d.delegationRef);
    affectedDelegatorIds.add(d.delegatorConversationId);
  }

  for (const rec of loadQueuedPendingDirectives(records, targetCid)) {
    if (rec.delegation === undefined) continue;
    changes.push(pendingDirectiveChange(compactReclaimedPendingDirective(rec, stamp)));
    reclaimedDirectiveIds.add(rec.requestId);
  }

  return { changes, settledCallRefs, affectedDelegatorIds, reclaimedDirectiveIds };
}

/** OTP `DOWN`: settle all remaining open (`queued` or `running`) delegations targeting any conversation in
 *  `closingTargetSet` to `status: 'closed'`, skipping refs already settled with a more specific terminal status
 *  (e.g., an `ephemeral` turn's own `completed`/`failed`/`cancelled` delegation). */
export function settleClosedSubtreeDelegationsChanges(
  records: ReadonlyMap<string, unknown>,
  closingTargetSet: ReadonlySet<string>,
  alreadySettledRefs: ReadonlySet<string>,
  stamp: string,
): DelegationSettlementBatch {
  const changes: Change[] = [];
  const settledCallRefs: string[] = [];
  const affectedDelegatorIds = new Set<string>();
  const outcome = buildDelegationOutcome({ status: 'closed' });

  for (const tid of closingTargetSet) {
    for (const d of loadDelegationsForTarget(records, tid, true)) {
      if (alreadySettledRefs.has(d.delegationRef)) continue;
      changes.push(
        delegationChange({
          ...d,
          status: 'closed',
          settledAt: stamp,
          pauseReason: null,
          outcome,
        }),
      );
      settledCallRefs.push(d.delegationRef);
      affectedDelegatorIds.add(d.delegatorConversationId);
    }
  }

  return { changes, settledCallRefs, affectedDelegatorIds };
}

/** Settle open `queued` delegations whose `pending-directive` items were reclaimed by `cancel` or
 *  `interrupt({ reclaimQueuedInputs: true })`. */
export function settleReclaimedDelegationDirectivesChanges(
  records: ReadonlyMap<string, unknown>,
  reclaimedDirectives: readonly PendingDirectiveRecord[],
  alreadySettledRefs: ReadonlySet<string>,
  stamp: string,
): DelegationSettlementBatch {
  const changes: Change[] = [];
  const settledCallRefs: string[] = [];
  const affectedDelegatorIds = new Set<string>();
  const outcome = buildDelegationOutcome({ status: 'cancelled', error: { code: 'cancelled' } });

  for (const rec of reclaimedDirectives) {
    const ref = rec.delegation?.delegationRef;
    if (ref === undefined || alreadySettledRefs.has(ref)) continue;
    const d = loadDelegationByRef(records, ref);
    if (d === null || !isOpenDelegationStatus(d.status)) continue;
    changes.push(
      delegationChange({
        ...d,
        status: 'cancelled',
        settledAt: stamp,
        pauseReason: null,
        outcome,
      }),
    );
    settledCallRefs.push(d.delegationRef);
    affectedDelegatorIds.add(d.delegatorConversationId);
  }

  return { changes, settledCallRefs, affectedDelegatorIds };
}

/** Extract all live `activeDelegation` mirror edges `(delegatorId -> targetId, callRef)` for open delegations
 *  whose delegator conversation is currently `active` on the matching `delegatorTurnId`. */
export function collectActiveDelegationMirrorEdges(
  records: ReadonlyMap<string, unknown>,
): DelegationMirrorEdge[] {
  const edges: DelegationMirrorEdge[] = [];
  const convCache = new Map<string, ConversationRecord | null>();
  const readConv = (cid: string): ConversationRecord | null => {
    if (convCache.has(cid)) return convCache.get(cid)!;
    const raw = records.get(`${CONVERSATION_PREFIX}${cid}`);
    const parsed = raw === undefined ? null : parseConversationRecord(cid, raw);
    convCache.set(cid, parsed);
    return parsed;
  };
  for (const d of loadDelegations(records, meta => isOpenDelegationStatus(meta.status))) {
    if (!isOpenDelegationStatus(d.status)) continue;
    const delegator = readConv(d.delegatorConversationId);
    if (delegator !== null && delegator.lifecycle === 'active' && delegator.activeTurnId === d.delegatorTurnId) {
      edges.push({
        callRef: d.delegationRef,
        delegatorId: d.delegatorConversationId,
        targetId: d.targetConversationId,
      });
    }
  }
  return edges;
}

/** Collect all open delegation `callRef`s owned by `(delegatorCid, delegatorTurnId)` so terminating the delegator
 *  turn removes its mirror edges from `DependencyWaitGraph` (QNX late-reply isolation). */
export function collectDelegatorTurnOpenCallRefs(
  records: ReadonlyMap<string, unknown>,
  delegatorCid: string,
  delegatorTurnId: string,
): string[] {
  return loadDelegationsForTurn(records, delegatorCid, delegatorTurnId, meta => isOpenDelegationStatus(meta.status))
    .filter(d => isOpenDelegationStatus(d.status))
    .map(d => d.delegationRef);
}

/** Collect all settled, undelivered, unobserved delegations owned by `(delegatorCid, delegatorTurnId)` for
 *  `BoundaryCommit` `delegation_settled` materialization (strictly QNX-scoped to the owning turn). */
export function collectUndeliveredSettledDelegations(
  records: ReadonlyMap<string, unknown>,
  delegatorCid: string,
  delegatorTurnId: string,
): DelegationRecord[] {
  const list = loadDelegationsForTurn(
    records,
    delegatorCid,
    delegatorTurnId,
    meta => !isOpenDelegationStatus(meta.status) && meta.deliveredToDelegator !== true && meta.observedByDelegator !== true,
  ).filter(
    d => !isOpenDelegationStatus(d.status) && !d.deliveredToDelegator && !d.observedByDelegator,
  );
  list.sort((a, b) => {
    const ta = a.settledAt ?? a.createdAt;
    const tb = b.settledAt ?? b.createdAt;
    if (ta !== tb) return ta < tb ? -1 : 1;
    return a.delegationRef < b.delegationRef ? -1 : a.delegationRef > b.delegationRef ? 1 : 0;
  });
  return list;
}

/** Whether `(callerId, callerTurnId)` has any unseen settled delegation targeting one of `targetIds`
 *  (wakes `conversation_observe({ wait: true })` even if the target immediately began a new turn). */
export function hasUnseenSettledDelegationForTargets(
  records: ReadonlyMap<string, unknown>,
  callerId: string,
  callerTurnId: string,
  targetIds: readonly string[],
): boolean {
  if (targetIds.length === 0) return false;
  const targets = new Set(targetIds);
  for (const d of loadDelegationsForTurn(
    records,
    callerId,
    callerTurnId,
    meta => targets.has(meta.cid) && !isOpenDelegationStatus(meta.status) && meta.deliveredToDelegator !== true && meta.observedByDelegator !== true,
  )) {
    if (
      targets.has(d.targetConversationId)
      && !isOpenDelegationStatus(d.status)
      && !d.deliveredToDelegator
      && !d.observedByDelegator
    ) {
      return true;
    }
  }
  return false;
}

/** POSIX `SIGTTIN` strict non-empty transitive HITL clock-freeze predicate:
 *  True iff `d` is open (`queued` | `running`), target `C` is `active`, and either:
 *  (1) `C` itself has `>= 1` pending `interaction:*`, OR
 *  (2) `C` is currently in `CompletionGate` Step ② (`isInDelegationGateWait(C)`), has a non-empty set of open
 *      delegations for `(C, C.activeTurnId)`, and EVERY such child delegation recursively satisfies this predicate. */
export function isDelegationHitlBlocked(params: {
  readonly records: ReadonlyMap<string, unknown>;
  readonly delegation: DelegationRecord;
  readonly getConversation: (cid: string) => ConversationRecord | undefined;
  readonly hasPendingInteraction: (cid: string) => boolean;
  readonly isInDelegationGateWait: (cid: string) => boolean;
  readonly visited: ReadonlySet<string>;
}): boolean {
  const {
    records,
    delegation,
    getConversation,
    hasPendingInteraction,
    isInDelegationGateWait,
    visited,
  } = params;
  if (!isOpenDelegationStatus(delegation.status)) return false;
  const targetCid = delegation.targetConversationId;
  if (visited.has(targetCid)) return false;
  const targetConv = getConversation(targetCid);
  if (targetConv === undefined || targetConv.lifecycle !== 'active') return false;
  if (hasPendingInteraction(targetCid)) return true;
  if (!isInDelegationGateWait(targetCid) || targetConv.activeTurnId === null) return false;
  const childOpen = loadDelegationsForTurn(
    records,
    targetCid,
    targetConv.activeTurnId,
    meta => isOpenDelegationStatus(meta.status),
  ).filter(child =>
    isOpenDelegationStatus(child.status),
  );
  if (childOpen.length === 0) return false;
  const nextVisited = new Set(visited);
  nextVisited.add(targetCid);
  return childOpen.every(child =>
    isDelegationHitlBlocked({
      records,
      delegation: child,
      getConversation,
      hasPendingInteraction,
      isInDelegationGateWait,
      visited: nextVisited,
    }),
  );
}
