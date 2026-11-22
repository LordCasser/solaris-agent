/** Decorate one business commit with timeline facts, without publishing it. */
import type { Channel } from '../definitions/channel.js';
import { ServiceError } from '../errors/serviceError.js';
import {
  BRANCH_PREFIX,
  CURRENT_KEY,
  NODE_PREFIX,
  POINT_PREFIX,
  checkedTimeline,
  newBranch,
  newCurrent,
  newNode,
  newPoint,
  withHead,
} from '../records/timeline.js';
import type { PointKind, TimelineBranch, TimelineNode } from '../records/timeline.js';
import type { Change } from '../storage/journal.js';
import { newRef } from '../util/ids.js';
import { isJsonObject } from '../util/json.js';
import { FINISHED } from './status.js';

const OPEN_TURNS: readonly string[] = ['running', 'blocked'];

/** Apply one batch to an isolated record view in journal order. */
function candidateOf(before: ReadonlyMap<string, unknown>, changes: readonly Change[]): Map<string, unknown> {
  const candidate = new Map(before);
  for (const change of changes) candidate.set(change.id, change.value);
  return candidate;
}

/** Whether the candidate closed every fact relevant to a requested point.

    A workflow's accepted parent input remains live across `save`, so that one
    shape is allowed while its investigations, calls, attempts, children and
    inbox still must be closed. Pending attempts always withhold a point: a
    later bookkeeping batch creates only a node and never gets a second chance
    to issue the point requested by this business boundary. */
function pointReady(kind: Channel['kind'], records: ReadonlyMap<string, unknown>): boolean {
  const calls = new Set<string>();
  const receipts = new Set<string>();
  for (const [id, value] of records) {
    if (!isJsonObject(value)) continue;
    const status = value.status;
    if (id.startsWith('input:')) {
      if (status === 'queued' || status === 'pending') return false;
      if (value.turnId === undefined && (typeof status !== 'string' || !FINISHED.includes(status))) {
        if (kind !== 'workflow' || status !== 'accepted') return false;
      }
    } else if (id.startsWith('turn:') && typeof status === 'string' && OPEN_TURNS.includes(status)) {
      return false;
    } else if (id.startsWith('call:') && status === 'running') {
      return false;
    } else if (id.startsWith('attempt:') && status === 'pending') {
      return false;
    } else if (id.startsWith('conversation:child:') && status === 'working') {
      return false;
    } else if (id.startsWith('inbox:') && value.delivery === 'pending') {
      return false;
    } else if (id.startsWith('message:')) {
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

/** Add one node and head revision to an interactive/workflow business batch.

    Point intent is supplied by the business caller; this decorator only
    qualifies it against the complete candidate state. Generation and loop
    never receive timeline facts, and rewind uses its separate control append. */
export function decorateTimeline(
  kind: Channel['kind'],
  before: ReadonlyMap<string, unknown>,
  nextSeq: number,
  changes: readonly Change[],
  pointKind?: PointKind,
): readonly Change[] {
  if ((kind !== 'interactive' && kind !== 'workflow') || changes.length === 0) return changes;
  const index = checkedTimeline(before);
  const current = index.current;
  const nodeId = newRef();
  let branchId: string;
  let branch: TimelineBranch;
  let node: TimelineNode;
  if (current === null) {
    if (before.size > 0) throw new ServiceError('corrupt-session', 503);
    node = newNode(nodeId, null, nextSeq);
    branchId = newRef();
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
  if (pointKind !== undefined && pointReady(kind, candidateOf(before, changes))) {
    const point = newPoint(newRef(), nodeId, pointKind);
    decorated.push({ id: `${POINT_PREFIX}${point.pointId}`, value: point });
  }
  return decorated;
}
