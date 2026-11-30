/** Decorate Session journal commits with Timeline nodes, branch heads, and quiescent safe points. */
import { ServiceError } from '../errors/serviceError.js';
import {
  CONVERSATION_PREFIX,
  parseMessageKey,
  parseTurnKey,
  SIDEBAND_PREFIX,
} from '../records/conversation.js';
import { INTERACTION_PREFIX } from '../records/interaction.js';
import {
  BRANCH_PREFIX,
  checkedTimeline,
  CURRENT_KEY,
  newBranch,
  newCurrent,
  newNode,
  newPoint,
  NODE_PREFIX,
  POINT_PREFIX,
  withHead,
  type PointKind,
  type TimelineBranch,
  type TimelineNode,
} from '../records/timeline.js';
import type { Change } from '../storage/journal.js';
import { newRef } from '../util/ids.js';
import { isJsonObject } from '../util/json.js';

function candidateOf(before: ReadonlyMap<string, unknown>, changes: readonly Change[]): Map<string, unknown> {
  const candidate = new Map(before);
  for (const change of changes) candidate.set(change.id, change.value);
  return candidate;
}

/** Check whether the candidate state is completely quiescent across all conversations, calls,
 *  attempts, interactions, sidebands, staged backfills, and inbox queues. */
export function pointReady(records: ReadonlyMap<string, unknown>): boolean {
  const calls = new Set<string>();
  const receipts = new Set<string>();
  for (const [id, value] of records) {
    if (!isJsonObject(value)) continue;
    if (id.startsWith(CONVERSATION_PREFIX)) {
      if (value.lifecycle === 'active') return false;
      if (Array.isArray(value.stagedBackfills) && value.stagedBackfills.length > 0) return false;
    } else if (parseTurnKey(id) !== null) {
      if (value.status === 'running') return false;
    } else if (id.startsWith('call:')) {
      if (value.status === 'running') return false;
    } else if (id.startsWith('attempt:')) {
      if (value.status === 'pending') return false;
    } else if (id.startsWith(INTERACTION_PREFIX)) {
      if (value.status === 'pending') return false;
    } else if (id.startsWith(SIDEBAND_PREFIX)) {
      if (value.status === 'running') return false;
    } else if (id.includes(':inbox:')) {
      if (value.status === 'queued') return false;
    } else if (id.includes(':pending-directive:')) {
      if (value.status === 'queued') return false;
    } else if (parseMessageKey(id) !== null) {
      if (Array.isArray(value.toolCalls)) {
        for (const call of value.toolCalls) {
          if (isJsonObject(call) && typeof call.callRef === 'string') calls.add(call.callRef);
        }
      }
      if (value.role === 'tool' && typeof value.callRef === 'string') receipts.add(value.callRef);
    }
  }
  for (const callRef of calls) {
    if (!receipts.has(callRef)) return false;
  }
  return true;
}

/** Attach Timeline node + active branch head + optional quiescent safe point to a business commit. */
export function decorateTimeline(
  beforeTimelineRecords: ReadonlyMap<string, unknown>,
  beforeBranchRecords: ReadonlyMap<string, unknown>,
  nextSeq: number,
  changes: readonly Change[],
  pointKind?: PointKind,
  initialBranchId?: string,
): { readonly changes: Change[]; readonly branchId: string; readonly nodeId: string } {
  if (changes.length === 0) {
    throw new ServiceError('invalid-change');
  }
  const index = checkedTimeline(beforeTimelineRecords);
  const current = index.current;
  const nodeId = newRef();
  let branchId: string;
  let branch: TimelineBranch;
  let node: TimelineNode;

  if (current === null) {
    node = newNode(nodeId, null, nextSeq);
    branchId = initialBranchId ?? newRef();
    branch = newBranch(branchId, nodeId, nodeId, nextSeq);
  } else {
    const parent = index.nodes.get(current.head);
    const existing = index.branches.get(current.branchId);
    if (parent === undefined || existing === undefined) throw new ServiceError('corrupt-session', 503);
    node = newNode(nodeId, parent, nextSeq);
    branchId = current.branchId;
    branch = withHead(existing, nodeId);
  }

  const decorated: Change[] = [
    ...changes,
    { id: `${NODE_PREFIX}${nodeId}`, value: node },
    { id: `${BRANCH_PREFIX}${branchId}`, value: branch },
    { id: CURRENT_KEY, value: newCurrent(branchId, nodeId) },
  ];

  if (pointKind !== undefined && pointReady(candidateOf(beforeBranchRecords, changes))) {
    const point = newPoint(newRef(), nodeId, pointKind);
    decorated.push({ id: `${POINT_PREFIX}${point.pointId}`, value: point });
  }

  return { changes: decorated, branchId, nodeId };
}
