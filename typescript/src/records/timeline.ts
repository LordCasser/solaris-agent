/** Timeline records: nodes, branches, points, the current marker, and the index.

    A node is one committed step of one session timeline and its parent link is
    the path, so a branch is a head plus the node it forked from. These records
    are born fixed: a node is never re-appended, and a frozen branch accepts no
    revision. The index is derived from the records alone, so a cold replay
    rebuilds the same paths without keeping a second copy of history. This layer
    is pure — no I/O, no session state: the rewind command and the read paths
    call it, never the other way round. */
import { ServiceError } from '../errors/serviceError.js';
import { isJsonObject } from '../util/json.js';

/** Journal id prefix of one timeline node record. */
export const NODE_PREFIX = 'node:';
/** Journal id prefix of one branch record. */
export const BRANCH_PREFIX = 'branch:';
/** Journal id prefix of one safe fork point record. */
export const POINT_PREFIX = 'point:';
/** Journal id of the one current-branch marker. */
export const CURRENT_KEY = 'current';

/** The four kinds of a safe fork boundary, named by channel and by position. */
export type PointKind = 'interactive-start' | 'interactive-turn' | 'workflow-start' | 'workflow-checkpoint';

/** One committed step of the timeline; born fixed, never re-appended. */
export type TimelineNode = {
  nodeId: string;
  /** The node this one was committed after; a root has none. */
  parent: string | null;
  /** Commit ordinal that produced this node; always larger than the parent's. */
  seq: number;
  /** 1 for a root, `parent.depth + 1` otherwise, so a chain can never loop. */
  depth: number;
};

/** One branch: its head, the node it forked from, and the commit creating it. */
export type TimelineBranch = {
  branchId: string;
  head: string;
  baseHead: string;
  createdSeq: number;
  /** A frozen branch keeps its nodes readable but accepts no revision. */
  frozen?: boolean;
};

/** One node marked as a safe fork boundary. */
export type TimelinePoint = { pointId: string; nodeId: string; kind: PointKind };

/** The selected branch; re-appending this record is the atomic switch. */
export type CurrentMarker = { branchId: string; head: string };

/** The timeline derived from replayed records; a session that wrote none gets no branch. */
export type TimelineIndex = {
  nodes: ReadonlyMap<string, TimelineNode>;
  branches: ReadonlyMap<string, TimelineBranch>;
  points: ReadonlyMap<string, TimelinePoint>;
  current: CurrentMarker | null;
};

/** What one read may see: the ancestor chain of a head and the batches it covers. */
export type VisibleRange = {
  /** null only on the linear default: no branch record exists to filter by. */
  branchId: string | null;
  head: string | null;
  /** Root-first ancestor chain, head last. */
  nodes: readonly string[];
  /** Authoritative attribution: the seqs of `nodes`; null means no filtering. */
  seqs: ReadonlySet<number> | null;
  /** Coarse lower bound of `seqs`; not a sufficient visibility test. */
  baseSeq: number | null;
  /** Coarse upper bound of `seqs`; not a sufficient visibility test. */
  untilSeq: number | null;
};

const NODE_FIELDS: readonly string[] = ['nodeId', 'parent', 'seq', 'depth'];
const BRANCH_FIELDS: readonly string[] = ['branchId', 'head', 'baseHead', 'createdSeq'];
const POINT_FIELDS: readonly string[] = ['pointId', 'nodeId', 'kind'];
const CURRENT_FIELDS: readonly string[] = ['branchId', 'head'];
const POINT_KINDS: readonly string[] = ['interactive-start', 'interactive-turn', 'workflow-start', 'workflow-checkpoint'];
const START_KINDS: Readonly<Record<string, PointKind>> = { interactive: 'interactive-start', workflow: 'workflow-start' };
const LATER_KINDS: Readonly<Record<string, PointKind>> = {
  interactive: 'interactive-turn',
  workflow: 'workflow-checkpoint',
};

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

function invalidChange(): ServiceError {
  return new ServiceError('invalid-change');
}

/** A positive safe integer: the only shape a commit ordinal or depth takes. */
function isCount(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 1;
}

/** A record id is a non-empty string; the journal fixes its character set. */
function isId(value: unknown): value is string {
  return typeof value === 'string' && value !== '';
}

/** Replay check: the record carries every required field and nothing unknown. */
function exactFields(value: Record<string, unknown>, required: readonly string[], optional: readonly string[] = []): boolean {
  const allowed = new Set([...required, ...optional]);
  return Object.keys(value).every(key => allowed.has(key)) && required.every(field => field in value);
}

/** One node record born at commit `seq`; its depth follows its parent.

    The root carries no parent and sits at depth 1, so a parent's sequence is
    always smaller than its child's and a chain can never loop. */
export function newNode(nodeId: string, parent: TimelineNode | null, seq: number): TimelineNode {
  if (!isCount(seq) || (parent !== null && parent.seq >= seq)) throw invalidChange();
  return { nodeId, parent: parent === null ? null : parent.nodeId, seq, depth: parent === null ? 1 : parent.depth + 1 };
}

/** One branch record: its head node and the node it forked from.

    The two node ids are checked to exist, and the fork node is checked to lie
    on this branch's own path, by `checkedTimeline`, which is the only place
    that can see the other records; this constructor holds ids only. */
export function newBranch(branchId: string, head: string, baseHead: string, createdSeq: number): TimelineBranch {
  if (!isCount(createdSeq)) throw invalidChange();
  return { branchId, head, baseHead, createdSeq };
}

/** One revision moving a branch head; a frozen branch takes none.

    Freezing is what keeps a rewind irreversible: the old path stays readable,
    but no later `withHead` can move it, so continuing along it needs a new
    branch. The head id itself is checked against the node records at replay. */
export function withHead(branch: TimelineBranch, head: string): TimelineBranch {
  if (branch.frozen === true) throw invalidChange();
  return { ...branch, head };
}

/** One revision making a branch read-only; its nodes stay readable. */
export function freeze(branch: TimelineBranch): TimelineBranch {
  return { ...branch, frozen: true };
}

/** One point record marking a node as a safe fork boundary. */
export function newPoint(pointId: string, nodeId: string, kind: string): TimelinePoint {
  if (!POINT_KINDS.includes(kind)) throw invalidChange();
  return { pointId, nodeId, kind: kind as PointKind };
}

/** The selected branch marker; writing it is the atomic switch. */
export function newCurrent(branchId: string, head: string): CurrentMarker {
  return { branchId, head };
}

/** The kind one node's commit carries: the channel's start or a later boundary.

    Deriving the kind here keeps the four-kind vocabulary in one place: the
    rewind side writes points, and no caller re-spells `interactive-turn`. */
export function pointKind(channel: string, first: boolean): PointKind {
  const kind = (first ? START_KINDS : LATER_KINDS)[channel];
  if (kind === undefined) throw invalidChange();
  return kind;
}

/** What one committed snapshot still leaves open: the safe-point exclusion set.

    Each count names one source of the contract's list — in-flight model or tool
    calls, queued inputs, admitted inputs without a terminal, open children (and
    the parent callback that has not adopted their result), pending auxiliary
    work, a round still holding the loop schedule — plus a started close, which
    is not business closure either. The counts are taken by the session from committed
    records, so a live query and a cold replay answer identically. */
export type OpenWork = {
  /** Model attempts still `pending`, and tool calls still `running`. */
  unpairedCalls: number;
  /** Admitted inputs still waiting for a turn slot. */
  queuedInputs: number;
  /** Inputs without a terminal, `blocked` included: a checkpoint is not closure. */
  unsettledInputs: number;
  /** Delegated children still working, or whose result the parent has not adopted. */
  openChildren: number;
  /** Accepted auxiliary work no reader consumed yet. */
  pendingAuxiliary: number;
  /** Rounds still holding the loop schedule. */
  scheduledRounds: number;
  /** The session started closing. */
  closing: boolean;
};

/** Whether this snapshot still holds work a fork may not cut through. */
export function hasOpenWork(work: OpenWork): boolean {
  return work.unpairedCalls !== 0 || work.queuedInputs !== 0 || work.unsettledInputs !== 0
    || work.openChildren !== 0 || work.pendingAuxiliary !== 0 || work.scheduledRounds !== 0
    || work.closing;
}

/** The published point of one node, or null while any of its work is open.

    Pure: it reads the caller's counts and nothing else, so the same input
    yields the same answer and a repeat query publishes the same record. A
    point is not withheld by one source only — a busy snapshot offers none —
    because a fork freezes the whole branch rather than a single commit. */
export function safePoint(point: TimelinePoint, work: OpenWork): TimelinePoint | null {
  if (hasOpenWork(work)) return null;
  return { pointId: point.pointId, nodeId: point.nodeId, kind: point.kind };
}

/** Check one replayed node record; deviations are corruption. */
function checkedNode(key: string, value: unknown): TimelineNode {
  if (!isJsonObject(value) || !exactFields(value, NODE_FIELDS)) throw corrupt();
  const { nodeId, parent, seq, depth } = value;
  if (!isId(nodeId) || key !== `${NODE_PREFIX}${nodeId}`) throw corrupt();
  if (!isCount(seq) || !isCount(depth)) throw corrupt();
  if (parent !== null && !isId(parent)) throw corrupt();
  return { nodeId, parent, seq, depth };
}

/** Check one replayed branch record; deviations are corruption. */
function checkedBranch(key: string, value: unknown): TimelineBranch {
  if (!isJsonObject(value) || !exactFields(value, BRANCH_FIELDS, ['frozen'])) throw corrupt();
  const { branchId, head, baseHead, createdSeq, frozen } = value;
  if (!isId(branchId) || key !== `${BRANCH_PREFIX}${branchId}`) throw corrupt();
  if (!isId(head) || !isId(baseHead) || !isCount(createdSeq)) throw corrupt();
  if (frozen !== undefined && typeof frozen !== 'boolean') throw corrupt();
  return frozen === undefined ? { branchId, head, baseHead, createdSeq } : { branchId, head, baseHead, createdSeq, frozen };
}

/** Check one replayed point record; deviations are corruption. */
function checkedPoint(key: string, value: unknown): TimelinePoint {
  if (!isJsonObject(value) || !exactFields(value, POINT_FIELDS)) throw corrupt();
  const { pointId, nodeId, kind } = value;
  if (!isId(pointId) || key !== `${POINT_PREFIX}${pointId}`) throw corrupt();
  if (!isId(nodeId) || typeof kind !== 'string' || !POINT_KINDS.includes(kind)) throw corrupt();
  return { pointId, nodeId, kind: kind as PointKind };
}

/** Check one replayed current marker; deviations are corruption. */
function checkedCurrent(value: unknown): CurrentMarker {
  if (!isJsonObject(value) || !exactFields(value, CURRENT_FIELDS)) throw corrupt();
  const { branchId, head } = value;
  if (!isId(branchId) || !isId(head)) throw corrupt();
  return { branchId, head };
}

/** Check one node against its parent: a root sits at depth 1, a child below it. */
function checkedParent(nodes: ReadonlyMap<string, TimelineNode>, node: TimelineNode): void {
  if (node.parent === null) {
    if (node.depth !== 1) throw corrupt();
    return;
  }
  const parent = nodes.get(node.parent);
  if (parent === undefined || parent.seq >= node.seq || parent.depth + 1 !== node.depth) throw corrupt();
}

/** Check one branch against its nodes: both ends exist, the fork lies on the path.

    `head` and `createdSeq` are facts of two different dimensions with no size
    relation between them: a branch forked at A3 keeps A3 as its head (seq 3)
    while the commit that created it is seq 6, so `createdSeq > head.seq` is
    legal and necessary (the root contract's "B's head is still A3"). The only
    ordering this layer holds is `base.seq <= createdSeq`: a branch's creating
    commit never precedes the node it forked from. */
function checkedBase(index: TimelineIndex, branch: TimelineBranch): void {
  const base = index.nodes.get(branch.baseHead);
  const head = index.nodes.get(branch.head);
  if (base === undefined || head === undefined) throw corrupt();
  if (base.seq > branch.createdSeq) throw corrupt();
  if (!chain(index, branch.head).includes(branch.baseHead)) throw corrupt();
}

/** Check the current marker: it names a live branch at that branch's own head.

    A written timeline without a marker is damage, not a session that predates
    branching: the default read would otherwise fall back to "every commit is
    visible" and quietly show the caller a path nobody selected. */
function checkedMarker(index: TimelineIndex): void {
  const current = index.current;
  if (current === null) {
    if (index.nodes.size > 0 || index.branches.size > 0 || index.points.size > 0) throw corrupt();
    return;
  }
  const branch = index.branches.get(current.branchId);
  if (branch === undefined || branch.frozen === true || branch.head !== current.head) throw corrupt();
}

/** Check every relation the record set claims; ids alone cannot be trusted. */
function checkedRelations(index: TimelineIndex): void {
  for (const node of index.nodes.values()) checkedParent(index.nodes, node);
  for (const branch of index.branches.values()) checkedBase(index, branch);
  for (const point of index.points.values()) {
    if (!index.nodes.has(point.nodeId)) throw corrupt();
  }
  checkedMarker(index);
}

/** Validate replayed timeline records and derive the branch index from them.

    Every node, branch, point and the current marker is checked as written, and
    the cross-record relations are checked before anything is derived: a node's
    parent exists and is older, a branch's ends exist with the fork on its path,
    a point names a node, and the current marker names a live branch. A session
    that wrote no timeline records predates branching and indexes to no branch
    (`current` stays null) instead of inventing one nobody wrote. The index
    holds copies of the records it read, so a later batch changes the journal
    without changing this reconstruction. */
export function checkedTimeline(records: ReadonlyMap<string, unknown>): TimelineIndex {
  const nodes = new Map<string, TimelineNode>();
  const branches = new Map<string, TimelineBranch>();
  const points = new Map<string, TimelinePoint>();
  let current: CurrentMarker | null = null;
  for (const [key, value] of records) {
    if (key.startsWith(NODE_PREFIX)) {
      const node = checkedNode(key, value);
      nodes.set(node.nodeId, node);
    } else if (key.startsWith(BRANCH_PREFIX)) {
      const branch = checkedBranch(key, value);
      branches.set(branch.branchId, branch);
    } else if (key.startsWith(POINT_PREFIX)) {
      const point = checkedPoint(key, value);
      points.set(point.pointId, point);
    } else if (key === CURRENT_KEY) {
      current = checkedCurrent(value);
    }
  }
  const index: TimelineIndex = { nodes, branches, points, current };
  checkedRelations(index);
  return index;
}

/** The commit ordinal of one existing node; a missing node is damage. */
function seqOf(index: TimelineIndex, nodeId: string): number {
  const node = index.nodes.get(nodeId);
  if (node === undefined) throw corrupt();
  return node.seq;
}

/** The root-first node chain ending at one head; a dangling link is damage.

    The path is walked through `parent` links rather than trusted from a stored
    chain: the length bound turns a loop, which validated records cannot form,
    into reported damage instead of an endless walk. */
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

/** The linear default one read of a session without branches sees.

    Every field is absent rather than filled with a stand-in: there is no
    branch id to name, no chain to walk and no seq set to filter by, so a read
    takes the whole log. Filling the coarse bounds here would invite a caller to
    treat `[baseSeq, untilSeq]` as a real interval when the whole point of the
    default is that nothing is excluded. */
function linear(): VisibleRange {
  return { branchId: null, head: null, nodes: [], seqs: null, baseSeq: null, untilSeq: null };
}

/** Resolve a branch and an optional explicit head to the history it can see.

    Attribution is the SET of commit seqs of the nodes on the returned chain: a
    record is visible exactly when the seq of the commit batch it belongs to is
    in `seqs`. `baseSeq`/`untilSeq` only bracket that set — a contiguous window
    is never a sufficient test. Forking A1..A4 at A3 and continuing on B gives B
    the seqs {1, 2, 3, 5, 6}, while its window is [1, 6]: the window would
    wrongly include A4 (seq 4), the set excludes it, and excluding it is what
    the spec requires ("A4 不进入 B 的模型上下文或业务进度"). Any read path that
    filters history must therefore test `seqs`, not the window bounds.

    A session that wrote no branch record keeps the linear default: `branchId`,
    `head` and `seqs` stay null and nothing is filtered, which is what a
    timeline written before branching means — no `main` branch is invented. An
    unknown branch, or a head outside that branch's own path, returns null so
    the read layer reports its own public error instead of calling it damage. */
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