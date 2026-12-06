/** Timeline records: nodes, branches, quiescent safe points, current marker, and compaction-view inheritance. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';
import {
  compactionViewPrefixFor,
  CONVERSATION_PREFIX,
  parseMessageKey,
  parseTurnKey,
  SIDEBAND_PREFIX,
  SUBTREE_CLOSE_PREFIX,
  SUBTREE_REPARENT_PREFIX,
  type CompactionViewRecord,
} from './conversation.js';
import { INTERACTION_PREFIX } from './interaction.js';
import { getBranchMetaView } from './metaIndex.js';

export const NODE_PREFIX = 'node:';
export const BRANCH_PREFIX = 'branch:';
export const POINT_PREFIX = 'point:';
export const CURRENT_KEY = 'current';
export const REWIND_PREFIX = 'rewind:';

export type PointKind = 'session-start' | 'quiescent-turn';

export type TimelineNode = {
  nodeId: string;
  parent: string | null;
  seq: number;
  depth: number;
};

export type TimelineBranch = {
  branchId: string;
  head: string;
  baseHead: string;
  createdSeq: number;
  frozen?: boolean;
};

export type TimelinePoint = { pointId: string; nodeId: string; kind: PointKind };

export type CurrentMarker = { branchId: string; head: string };

export type TimelineIndex = {
  nodes: ReadonlyMap<string, TimelineNode>;
  branches: ReadonlyMap<string, TimelineBranch>;
  points: ReadonlyMap<string, TimelinePoint>;
  current: CurrentMarker | null;
};

export type VisibleRange = {
  branchId: string | null;
  head: string | null;
  nodes: readonly string[];
  seqs: ReadonlySet<number> | null;
  baseSeq: number | null;
  untilSeq: number | null;
};

export type OpenWork = {
  activeConversations: number;
  unpairedCalls: number;
  queuedInputs: number;
  pendingInteractions: number;
  inFlightSidebands: number;
  pendingEvents: number;
  openDelegations: number;
  closing: boolean;
  reparenting?: boolean;
};

const NODE_FIELDS: readonly string[] = ['nodeId', 'parent', 'seq', 'depth'];
const BRANCH_FIELDS: readonly string[] = ['branchId', 'head', 'baseHead', 'createdSeq'];
const POINT_FIELDS: readonly string[] = ['pointId', 'nodeId', 'kind'];
const CURRENT_FIELDS: readonly string[] = ['branchId', 'head'];
const POINT_KINDS: readonly string[] = ['session-start', 'quiescent-turn'];

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

function invalidChange(): ServiceError {
  return new ServiceError('invalid-change');
}

function isCount(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 1;
}

function isId(value: unknown): value is string {
  return typeof value === 'string' && value !== '';
}

function exactFields(value: Record<string, unknown>, required: readonly string[], optional: readonly string[] = []): boolean {
  const allowed = new Set([...required, ...optional]);
  return Object.keys(value).every(key => allowed.has(key)) && required.every(field => field in value);
}

export function newNode(nodeId: string, parent: TimelineNode | null, seq: number): TimelineNode {
  if (!isCount(seq) || (parent !== null && parent.seq >= seq)) throw invalidChange();
  return { nodeId, parent: parent === null ? null : parent.nodeId, seq, depth: parent === null ? 1 : parent.depth + 1 };
}

export function newBranch(branchId: string, head: string, baseHead: string, createdSeq: number): TimelineBranch {
  if (!isCount(createdSeq)) throw invalidChange();
  return { branchId, head, baseHead, createdSeq };
}

export function withHead(branch: TimelineBranch, head: string): TimelineBranch {
  if (branch.frozen === true) throw invalidChange();
  return { ...branch, head };
}

export function freeze(branch: TimelineBranch): TimelineBranch {
  return { ...branch, frozen: true };
}

export function newPoint(pointId: string, nodeId: string, kind: PointKind): TimelinePoint {
  if (!POINT_KINDS.includes(kind)) throw invalidChange();
  return { pointId, nodeId, kind };
}

export function newCurrent(branchId: string, head: string): CurrentMarker {
  return { branchId, head };
}

export function hasOpenWork(work: OpenWork): boolean {
  return work.activeConversations !== 0
    || work.unpairedCalls !== 0
    || work.queuedInputs !== 0
    || work.pendingInteractions !== 0
    || work.inFlightSidebands !== 0
    || work.pendingEvents !== 0
    || work.openDelegations !== 0
    || work.closing
    || work.reparenting === true;
}

function checkedNode(key: string, value: unknown): TimelineNode {
  if (!isJsonObject(value) || !exactFields(value, NODE_FIELDS)) throw corrupt();
  const { nodeId, parent, seq, depth } = value;
  if (!isId(nodeId) || key !== `${NODE_PREFIX}${nodeId}`) throw corrupt();
  if (!isCount(seq) || !isCount(depth)) throw corrupt();
  if (parent !== null && !isId(parent)) throw corrupt();
  return { nodeId, parent, seq, depth };
}

function checkedBranch(key: string, value: unknown): TimelineBranch {
  if (!isJsonObject(value) || !exactFields(value, BRANCH_FIELDS, ['frozen'])) throw corrupt();
  const { branchId, head, baseHead, createdSeq, frozen } = value;
  if (!isId(branchId) || key !== `${BRANCH_PREFIX}${branchId}`) throw corrupt();
  if (!isId(head) || !isId(baseHead) || !isCount(createdSeq)) throw corrupt();
  if (frozen !== undefined && typeof frozen !== 'boolean') throw corrupt();
  return frozen === undefined ? { branchId, head, baseHead, createdSeq } : { branchId, head, baseHead, createdSeq, frozen };
}

function checkedPoint(key: string, value: unknown): TimelinePoint {
  if (!isJsonObject(value) || !exactFields(value, POINT_FIELDS)) throw corrupt();
  const { pointId, nodeId, kind } = value;
  if (!isId(pointId) || key !== `${POINT_PREFIX}${pointId}`) throw corrupt();
  if (!isId(nodeId) || typeof kind !== 'string' || !POINT_KINDS.includes(kind)) throw corrupt();
  return { pointId, nodeId, kind: kind as PointKind };
}

function checkedCurrent(value: unknown): CurrentMarker {
  if (!isJsonObject(value) || !exactFields(value, CURRENT_FIELDS)) throw corrupt();
  const { branchId, head } = value;
  if (!isId(branchId) || !isId(head)) throw corrupt();
  return { branchId, head };
}

function checkedParent(nodes: ReadonlyMap<string, TimelineNode>, node: TimelineNode): void {
  if (node.parent === null) {
    if (node.depth !== 1) throw corrupt();
    return;
  }
  const parent = nodes.get(node.parent);
  if (parent === undefined || parent.seq >= node.seq || parent.depth + 1 !== node.depth) throw corrupt();
}

function checkedBase(index: TimelineIndex, branch: TimelineBranch): void {
  const base = index.nodes.get(branch.baseHead);
  const head = index.nodes.get(branch.head);
  if (base === undefined || head === undefined) throw corrupt();
  if (base.seq > branch.createdSeq) throw corrupt();
  if (!chain(index, branch.head).includes(branch.baseHead)) throw corrupt();
}

function checkedMarker(index: TimelineIndex): void {
  const current = index.current;
  if (current === null) {
    if (index.nodes.size > 0 || index.branches.size > 0 || index.points.size > 0) throw corrupt();
    return;
  }
  const branch = index.branches.get(current.branchId);
  if (branch === undefined || branch.frozen === true || branch.head !== current.head) throw corrupt();
}

export function checkedTimeline(records: ReadonlyMap<string, unknown>): TimelineIndex {
  const nodes = new Map<string, TimelineNode>();
  const branches = new Map<string, TimelineBranch>();
  const points = new Map<string, TimelinePoint>();
  let current: CurrentMarker | null = null;
  for (const key of records.keys()) {
    if (key.startsWith(NODE_PREFIX)) {
      const node = checkedNode(key, records.get(key));
      nodes.set(node.nodeId, node);
    } else if (key.startsWith(BRANCH_PREFIX)) {
      const branch = checkedBranch(key, records.get(key));
      branches.set(branch.branchId, branch);
    } else if (key.startsWith(POINT_PREFIX)) {
      const point = checkedPoint(key, records.get(key));
      points.set(point.pointId, point);
    } else if (key === CURRENT_KEY) {
      current = checkedCurrent(records.get(key));
    }
  }
  const index: TimelineIndex = { nodes, branches, points, current };
  for (const node of index.nodes.values()) checkedParent(index.nodes, node);
  for (const branch of index.branches.values()) checkedBase(index, branch);
  for (const point of index.points.values()) {
    if (!index.nodes.has(point.nodeId)) throw corrupt();
  }
  checkedMarker(index);
  return index;
}

function seqOf(index: TimelineIndex, nodeId: string): number {
  const node = index.nodes.get(nodeId);
  if (node === undefined) throw corrupt();
  return node.seq;
}

export function chain(index: TimelineIndex, head: string): readonly string[] {
  const path: string[] = [];
  let current: string | null = head;
  while (current !== null) {
    const node: TimelineNode | undefined = index.nodes.get(current);
    if (node === undefined || path.length > index.nodes.size) throw corrupt();
    path.push(current);
    current = node.parent;
  }
  return path.reverse();
}

function linear(): VisibleRange {
  return { branchId: null, head: null, nodes: [], seqs: null, baseSeq: null, untilSeq: null };
}

export function visible(index: TimelineIndex, branchId?: string, head?: string): VisibleRange | null {
  const chosen = branchId ?? index.current?.branchId;
  if (chosen === undefined) return linear();
  const branch = index.branches.get(chosen);
  if (branch === undefined) return null;
  const path = chain(index, branch.head);
  const target = head ?? branch.head;
  const end = path.indexOf(target);
  if (end < 0) return null;
  const nodes = path.slice(0, end + 1);
  return {
    branchId: chosen,
    head: target,
    nodes,
    seqs: new Set(nodes.map(nodeId => seqOf(index, nodeId))),
    baseSeq: seqOf(index, nodes[0]),
    untilSeq: seqOf(index, target),
  };
}

/** Resolve the effective CompactionView for a conversation on a given branch snapshot.
 *
 *  A compaction view committed at or before the fork cut (and whose `coveredThroughSeq`
 *  does not extend past the cut) is zero-copy inherited; views created past the fork point
 *  are excluded, falling back to an earlier ancestor view or raw units. */
export function resolveEffectiveCompactionView(
  records: ReadonlyMap<string, unknown>,
  cid: string,
  maxCommitSeq: number,
  firstCommitSeqOf: (recordId: string) => number | undefined,
): CompactionViewRecord | null {
  const prefix = compactionViewPrefixFor(cid);
  let best: CompactionViewRecord | null = null;
  for (const key of records.keys()) {
    if (!key.startsWith(prefix)) continue;
    const value = records.get(key);
    if (!isJsonObject(value)) continue;
    const view = value as unknown as CompactionViewRecord;
    const committedAt = firstCommitSeqOf(key);
    if (committedAt !== undefined && committedAt > maxCommitSeq) continue;
    if (view.coveredThroughSeq > maxCommitSeq) continue;
    if (best === null || view.coveredThroughSeq > best.coveredThroughSeq) {
      best = view;
    }
  }
  return best;
}

/** Check whether a branch record snapshot is completely quiescent across all conversations, calls,
 *  attempts, interactions, sidebands, staged events, open delegations, and inbox/directive queues. */
export function pointReady(records: ReadonlyMap<string, unknown>): boolean {
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const key of records.keys()) {
      if (!key.startsWith(CONVERSATION_PREFIX)) continue;
      const value = records.get(key);
      if (!isJsonObject(value)) continue;
      if (value.lifecycle === 'active') return false;
      if (Array.isArray(value.stagedEvents) && value.stagedEvents.length > 0) return false;
    }
    for (const slot of metaView.lifecycleByKind('turn')) {
      if (slot.meta.status === 'running') return false;
    }
    for (const slot of metaView.calls()) {
      if (slot.meta.status === 'running') return false;
    }
    for (const slot of metaView.attempts()) {
      if (slot.meta.status === 'pending') return false;
    }
    for (const slot of metaView.lifecycleByKind('interaction')) {
      if (slot.meta.status === 'pending') return false;
    }
    for (const slot of metaView.lifecycleByKind('sideband')) {
      if (slot.meta.status === 'running') return false;
    }
    for (const slot of metaView.lifecycleByKind('inbox')) {
      if (slot.meta.status === 'queued') return false;
    }
    for (const slot of metaView.lifecycleByKind('pending-directive')) {
      if (slot.meta.status === 'queued') return false;
    }
    for (const slot of metaView.lifecycleByKind('delegation')) {
      if (slot.meta.status === 'queued' || slot.meta.status === 'running') return false;
    }
    for (const slot of metaView.lifecycleByKind('subtree-close')) {
      if (slot.meta.status === 'closing') return false;
    }
    for (const slot of metaView.lifecycleByKind('subtree-reparent')) {
      if (slot.meta.status === 'reparenting') return false;
    }
    const calls = new Set<string>();
    const receipts = new Set<string>();
    for (const slot of metaView.allMessages()) {
      if (slot.meta.assistantToolCallRefs !== undefined) {
        for (const callRef of slot.meta.assistantToolCallRefs) calls.add(callRef);
      }
      if (slot.meta.role === 'tool' && typeof slot.meta.callRef === 'string' && slot.meta.callRef.length > 0) {
        receipts.add(slot.meta.callRef);
      }
    }
    for (const callRef of calls) {
      if (!receipts.has(callRef)) return false;
    }
    return true;
  }

  const calls = new Set<string>();
  const receipts = new Set<string>();
  for (const id of records.keys()) {
    const isConv = id.startsWith(CONVERSATION_PREFIX);
    const isTurn = !isConv && parseTurnKey(id) !== null;
    const isCall = !isConv && !isTurn && id.startsWith('call:');
    const isAttempt = !isConv && !isTurn && !isCall && id.startsWith('attempt:');
    const isInter = !isConv && !isTurn && !isCall && !isAttempt && id.startsWith(INTERACTION_PREFIX);
    const isSideband = !isConv && !isTurn && !isCall && !isAttempt && !isInter && id.startsWith(SIDEBAND_PREFIX);
    const isDelegation = !isConv && !isTurn && !isCall && !isAttempt && !isInter && !isSideband && id.startsWith('delegation:');
    const isSubtreeClose = !isConv && !isTurn && !isCall && !isAttempt && !isInter && !isSideband && !isDelegation && id.startsWith(SUBTREE_CLOSE_PREFIX);
    const isSubtreeReparent = !isConv && !isTurn && !isCall && !isAttempt && !isInter && !isSideband && !isDelegation && !isSubtreeClose && id.startsWith(SUBTREE_REPARENT_PREFIX);
    const isInbox = !isConv && !isTurn && !isCall && !isAttempt && !isInter && !isSideband && !isDelegation && !isSubtreeClose && !isSubtreeReparent && id.includes(':inbox:');
    const isDirective = !isConv && !isTurn && !isCall && !isAttempt && !isInter && !isSideband && !isDelegation && !isSubtreeClose && !isSubtreeReparent && !isInbox && id.includes(':pending-directive:');
    const isMsg = !isConv && !isTurn && !isCall && !isAttempt && !isInter && !isSideband && !isDelegation && !isSubtreeClose && !isSubtreeReparent && !isInbox && !isDirective && parseMessageKey(id) !== null;
    if (!isConv && !isTurn && !isCall && !isAttempt && !isInter && !isSideband && !isDelegation && !isSubtreeClose && !isSubtreeReparent && !isInbox && !isDirective && !isMsg) continue;
    const value = records.get(id);
    if (!isJsonObject(value)) continue;
    if (isConv) {
      if (value.lifecycle === 'active') return false;
      if (Array.isArray(value.stagedEvents) && value.stagedEvents.length > 0) return false;
    } else if (isTurn) {
      if (value.status === 'running') return false;
    } else if (isCall) {
      if (value.status === 'running') return false;
    } else if (isAttempt) {
      if (value.status === 'pending') return false;
    } else if (isInter) {
      if (value.status === 'pending') return false;
    } else if (isSideband) {
      if (value.status === 'running') return false;
    } else if (isDelegation) {
      if (value.status === 'queued' || value.status === 'running') return false;
    } else if (isSubtreeClose) {
      if (value.status === 'closing') return false;
    } else if (isSubtreeReparent) {
      if (value.status === 'reparenting') return false;
    } else if (isInbox) {
      if (value.status === 'queued') return false;
    } else if (isDirective) {
      if (value.status === 'queued') return false;
    } else if (isMsg) {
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
