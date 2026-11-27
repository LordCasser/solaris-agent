/** Branch operations: the safe-point query and the rewind command.

    Both answer one question — does this committed snapshot still leave work
    open? — and differ in what they do with it: `safePoints` publishes the
    points one fixed snapshot offers, `rewind` prepares a new branch at one of
    them in a single persistent commit. Neither admits an input, dispatches a
    model or tool call, or revives an old execution (design-f9 §二): rewind only
    prepares a starting point, and the continuation that lands on it is a
    separate action.

    `rewind` is synchronous on purpose. Host authorization callbacks may still
    reenter the session, so it fixes target History before asking and rebuilds
    the timeline after they return. The final check-then-append block has no
    callback or await: that block is the session's serial commit boundary,
    which is why the switch cannot half-happen and why two operations on the
    same `expectedHead` cannot both win.

    Branch membership is the seq set of an ancestor chain (design-f9 §三之二):
    `records/timeline` returns that chain, and the read paths that filter by it
    arrive with F9-3. A frozen branch stays readable, so both operations resolve
    a branch by name instead of following `current` silently. */
import { CONVERSATION_KEY } from '../core/conversation/conversation.js';
import { REWIND_KINDS } from '../core/surface/views.js';
import { ServiceError } from '../errors/serviceError.js';
import { checkedRecord, WORKFLOW_KEY } from '../records/checkpoint.js';
import { LOOP_KEY } from '../records/loop.js';
import {
  BRANCH_PREFIX,
  CURRENT_KEY,
  chain,
  checkedTimeline,
  freeze,
  hasOpenWork,
  newBranch,
  newCurrent,
} from '../records/timeline.js';
import type { CurrentMarker, OpenWork, TimelineBranch, TimelineIndex, TimelinePoint } from '../records/timeline.js';
import { captureHistory, decodeHistoryCursor, encodeHistoryCursor, readHistory } from './history.js';
import type { HistoryCursor, HistoryOptions, HistorySnapshot } from './history.js';
import { newRef } from '../util/ids.js';
import { isJsonObject } from '../util/json.js';
import type { Session } from './session.js';
import { FINISHED } from './status.js';

const INPUT_PREFIX = 'input:';
const CALL_PREFIX = 'call:';
const ATTEMPT_PREFIX = 'attempt:';
const CHILD_PREFIX = 'conversation:child:';
const INBOX_PREFIX = 'inbox:';
const RECEIPT_PREFIX = 'rewind:';

/** Turn states that still hold the conversation's open slot. */
const OPEN_TURNS: readonly string[] = ['running', 'blocked'];

/** The bounded-list rule of every session read: default 50, range 1–200. */
const DEFAULT_LIMIT = 50;
const MAX_LIMIT = 200;

/** A durable receipt's caller id: 1–128 ASCII characters, excluding the internal key prefix. */
const OPERATION_ID = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$/;

/** One published point: the stored point plus that node's own branch and seq.

    `commitSeq` is the node's seq in the fixed snapshot, not the page upper
    bound. `branchId` is the branch that created the node, not the query
    branch. `requestId` is still not derived; it needs the business input
    committed with the node. */
export type SafePoint = TimelinePoint & {
  branchId: string | null;
  commitSeq: number;
};

/** One branch reference as a receipt and a page state it. */
export type BranchRef = { branchId: string; head: string };

/** Options for a page over one fixed branch snapshot. */
export type SafePointQuery = { branch?: string; cursor?: string; limit?: number };

/** One page of the fixed snapshot; `cursor` is an opaque continuation token. */
export type SafePointPage = {
  items: SafePoint[];
  branch: BranchRef | null;
  untilCommit: number;
  cursor: string | null;
};

/** What one rewind asks for: its idempotency key, the point and the snapshot it expects. */
export type RewindRequest = { operationId: string; pointId: string; expectedHead: BranchRef };

/** The durable receipt of one rewind; `created` says first attempt or replay. */
export type RewindReceipt = {
  operationId: string;
  pointId: string;
  from: BranchRef;
  branch: BranchRef;
  commitSeq: number;
  created: boolean;
};

/** The receipt as it is persisted: the caller's expected head included. */
type StoredReceipt = Omit<RewindReceipt, 'created'> & { expectedHead: BranchRef };

const RECEIPT_FIELDS: readonly string[] = ['operationId', 'pointId', 'expectedHead', 'from', 'branch', 'commitSeq'];
const HEAD_FIELDS: readonly string[] = ['branchId', 'head'];

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** Only interactive and workflow declare the four point kinds, so only they fork.

    The criterion is the kind, not whether the journal already carries branch
    records: generation and loop never write a timeline, so they refuse even on
    a log that has one (design-f9 §六). */
function requireBranching(kind: string): void {
  if (!REWIND_KINDS.includes(kind)) throw new ServiceError('unsupported-capability');
}

/** Count persisted open work plus a submission driver still settling.

    Persisted records describe the business work a cold replay can see; an
    attached local driver may still commit its final facts after a terminal is
    saved, so the live fork/idle boundary counts that existing runtime work too.
    `blocked` and a started close remain open. Safe-point pages still resolve
    their persisted snapshot independently and keep previously committed points
    visible while this live work settles. */
export function openWork(session: Session): OpenWork {
  const work: OpenWork = {
    unpairedCalls: 0,
    queuedInputs: 0,
    unsettledInputs: 0,
    openChildren: 0,
    pendingAuxiliary: 0,
    scheduledRounds: 0,
    closing: session.closing,
  };
  const turns = turnStatuses(session.journal.records);
  for (const [id, value] of session.journal.records) {
    if (isJsonObject(value)) counted(work, id, value, turns);
  }
  for (const submission of session.submissions.values()) {
    if (submission.settling()) work.pendingAuxiliary += 1;
  }
  if (work.queuedInputs + work.unsettledInputs > 0) work.unpairedCalls += pendingAttempts(session.journal.records);
  return work;
}

/** Live background work that may still be running. Not an `openWork` count.

    `whenIdle` stays on committed business facts, so a detached or ready
    service does not hold the turn cycle. `rewind`, delete and rebind read
    this separately and refuse while original work, including a stop that is
    still unconfirmed, may run. Project 2 also refuses while ordinary host
    work is still in `activeToolCalls`. A ready service's `backgrounded`
    call is not that ordinary job; it blocks here only while the service
    table still reports it unsettled. */
export function backgroundResourcesActive(session: Session): boolean {
  return session.background?.hasActive() === true || session.schedulingResourcesActive();
}

/** Count one committed record against the source it belongs to. */
function counted(work: OpenWork, id: string, value: Record<string, unknown>, turns: ReadonlyMap<string, string>): void {
  if (id.startsWith('compaction-op:') && (value.status === 'pending' || value.status === 'blocked')) work.pendingAuxiliary += 1;
  else if (id.startsWith(INPUT_PREFIX)) countInput(work, value, turns);
  else if (id.startsWith(CALL_PREFIX)) {
    if (value.status === 'running') work.unpairedCalls += 1;
  } else if (id.startsWith(CHILD_PREFIX)) {
    if (value.status === 'working') work.openChildren += 1;
  } else if (id.startsWith(INBOX_PREFIX)) {
    if (value.delivery === 'pending') work.pendingAuxiliary += 1;
  } else if (id === LOOP_KEY) {
    if (typeof value.active === 'string') work.scheduledRounds += 1;
  }
}

/** Count one input against the slot its committed state occupies.

    A terminal input is closed for good and a queued one is waiting for the
    turn slot. Interactive inputs record their delivery instead of a terminal,
    so there the turn record says whether the work finished — `included` with an
    open (or missing) turn is unsettled, and a blocked turn is a checkpoint. */
function countInput(work: OpenWork, value: Record<string, unknown>, turns: ReadonlyMap<string, string>): void {
  const status = value.status;
  if (status === 'queued') work.queuedInputs += 1;
  else if (status === 'pending') work.unsettledInputs += 1;
  else if (status === 'included') {
    const turnId = value.turnId;
    if (typeof turnId !== 'string' || !closedTurn(turns.get(turnId))) work.unsettledInputs += 1;
  } else if (typeof status !== 'string' || !FINISHED.includes(status)) work.unsettledInputs += 1;
}

/** Whether one turn reached a state it never leaves; a missing turn is not closure. */
function closedTurn(status: string | undefined): boolean {
  return status !== undefined && !OPEN_TURNS.includes(status);
}

/** Every turn's status, by its own turn id — the identity its record is keyed by. */
function turnStatuses(records: ReadonlyMap<string, unknown>): ReadonlyMap<string, string> {
  const turns = new Map<string, string>();
  for (const [id, value] of records) {
    if (!id.startsWith('turn:') || !isJsonObject(value) || typeof value.status !== 'string') continue;
    if (typeof value.turnId !== 'string' || value.turnId === '') continue;
    turns.set(value.turnId, value.status);
  }
  return turns;
}

/** How many model attempts are still `pending`; each is one unpaired dispatch.

    Counted only while an input still owns one: every attempt's terminal is
    written before its input's, so a pending attempt under finished inputs is
    an orphan fact whose local closure is already saved. Counting it would make
    a cancelled session unforkable forever, which the contract forbids — the
    caller stops first and may then rewind. */
function pendingAttempts(records: ReadonlyMap<string, unknown>): number {
  let pending = 0;
  for (const [id, value] of records) {
    if (id.startsWith(ATTEMPT_PREFIX) && isJsonObject(value) && value.status === 'pending') pending += 1;
  }
  return pending;
}

/** List persisted fork points from one fixed branch snapshot, root first.

    A point's eligibility was decided by the business commit that wrote it.
    Later inputs, calls, blocked work or closing do not hide that old point;
    `rewind` separately checks current work before switching. Each page captures
    its own bounded history before asking for current read authorization.

    Each item keeps the stored point and adds that node's own `branchId` and
    `commitSeq` from this fixed snapshot: the branch that created the node,
    and the node's seq. Those are not the query branch or the page upper
    bound, and a cursor page does not reread latest. `requestId` is still
    not derived. No persistent field is added. */
export function safePoints(session: Session, options: SafePointQuery = {}): SafePointPage {
  requireBranching(session.channel.kind);
  if (!isJsonObject(options)) throw new ServiceError('invalid-input');
  const limit = options.limit === undefined ? DEFAULT_LIMIT : options.limit;
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_LIMIT) throw new ServiceError('invalid-input');
  const query = options as SafePointQuery;
  const { snapshot, nextPosition } = safePointSnapshot(session, query);
  session.check('read');

  const points = pointsInSnapshot(snapshot);
  const items = points.slice(nextPosition, nextPosition + limit);
  const afterPage = nextPosition + items.length;
  const cursor = afterPage < points.length ? encodeHistoryCursor({
    channel: session.channel.name,
    sessionId: session.sessionId,
    kind: 'safe-points',
    conversationId: null,
    branchId: snapshot.branchId,
    head: snapshot.head,
    untilCommit: snapshot.untilCommit,
    nextPosition: afterPage,
  }) : null;
  const branch = snapshot.branchId === null || snapshot.head === null
    ? null
    : { branchId: snapshot.branchId, head: snapshot.head };
  return { items, branch, untilCommit: snapshot.untilCommit, cursor };
}

/** Resolve a continuation before looking up any explicit conflicting branch. */
function safePointSnapshot(session: Session, options: SafePointQuery): { snapshot: HistorySnapshot; nextPosition: number } {
  if (options.branch !== undefined && (typeof options.branch !== 'string' || options.branch.length === 0)) {
    throw new ServiceError('invalid-branch-id');
  }
  if (options.cursor === undefined) {
    const historyOptions: HistoryOptions = options.branch === undefined ? {} : { branchId: options.branch };
    return { snapshot: captureHistory(session, historyOptions), nextPosition: 0 };
  }

  const cursor: HistoryCursor = decodeHistoryCursor(options.cursor);
  if (cursor.channel !== session.channel.name || cursor.sessionId !== session.sessionId
    || cursor.kind !== 'safe-points' || cursor.conversationId !== null) throw new ServiceError('invalid-cursor');
  if (options.branch !== undefined && options.branch !== cursor.branchId) throw new ServiceError('invalid-cursor');

  let snapshot: HistorySnapshot;
  try {
    snapshot = captureHistory(session, {
      ...(cursor.branchId === null ? {} : { branchId: cursor.branchId }),
      ...(cursor.head === null ? {} : { head: cursor.head }),
      untilCommit: cursor.untilCommit,
    });
  } catch (error) {
    if (error instanceof ServiceError && ['invalid-branch-id', 'invalid-head', 'invalid-input'].includes(error.code)) {
      throw new ServiceError('invalid-cursor');
    }
    throw error;
  }
  if (snapshot.branchId !== cursor.branchId || snapshot.head !== cursor.head) throw new ServiceError('invalid-cursor');
  return { snapshot, nextPosition: cursor.nextPosition };
}

/** The points whose node commits are in the captured ancestor seq set.

    Item fields come from this snapshot's timeline, not the latest journal.
    Which branch created a node is tabulated once for this snapshot's head;
    a page must not walk that chain again for every point. */
function pointsInSnapshot(snapshot: HistorySnapshot): SafePoint[] {
  const index = checkedTimeline(snapshot.records);
  const creators = creatorsOn(index, snapshot.head);
  const nodes = [...index.nodes.values()]
    .filter(node => snapshot.seqs === null || snapshot.seqs.has(node.seq))
    .sort((left, right) => left.seq - right.seq);
  const positions = new Map(nodes.map((node, position) => [node.nodeId, position]));
  const placed: { position: number; point: TimelinePoint }[] = [];
  for (const point of index.points.values()) {
    const position = positions.get(point.nodeId);
    if (position !== undefined) placed.push({ position, point });
  }
  placed.sort((left, right) => left.position - right.position || compareIds(left.point.pointId, right.point.pointId));
  return placed.map(entry => pointItem(entry.point, index, snapshot.branchId, creators));
}

/** One public item: the stored point plus its own node facts.

    `commitSeq` is that node's seq in the fixed snapshot, not the page upper
    bound. `branchId` is the branch that created the node. `requestId` is
    still not derived; it needs the business input committed with the node. */
function pointItem(point: TimelinePoint, index: TimelineIndex, queryBranch: string | null, creators: ReadonlyMap<string, BranchChoice>): SafePoint {
  const node = index.nodes.get(point.nodeId);
  if (node === undefined) throw corrupt();
  return {
    pointId: point.pointId,
    nodeId: point.nodeId,
    kind: point.kind,
    commitSeq: node.seq,
    branchId: creators.get(node.nodeId)?.branchId ?? queryBranch,
  };
}

/** One candidate for the branch that was current when a node was committed. */
type BranchChoice = { branchId: string; createdSeq: number };

/** nodeId → creating branch, for the chain truncated at this read's `head`.

    Among branches whose chain contains the node and whose `createdSeq` is
    at most the node's seq, the greatest `createdSeq` wins. A later fork
    shares the ancestor but was not current when the node was written.
    Creation commits are unique, so `createdSeq` does not tie. A committed
    point always has a creating branch; the query branch is only a fallback
    and does not change the normal path.

    The captured head cuts the chain: nodes past it are not in this snapshot,
    and a different head must not reuse the table. One walk of that head
    covers every branch head the snapshot still holds. A head that is not on
    it — not a captured ancestor — keeps its own walk, so the answer stays
    the one the per-point scan used to compute. */
export function creatorsOn(index: TimelineIndex, head: string | null): ReadonlyMap<string, BranchChoice> {
  const winners = new Map<string, BranchChoice>();
  const shared = head !== null && index.nodes.has(head) ? chain(index, head) : null;
  const sharedAt = shared === null ? null : new Map(shared.map((nodeId, position) => [nodeId, position]));
  for (const branch of index.branches.values()) {
    const end = sharedAt?.get(branch.head);
    if (shared !== null && end !== undefined) coverBranch(index, branch, shared, end, winners);
    else {
      const path = chain(index, branch.head);
      coverBranch(index, branch, path, path.length - 1, winners);
    }
  }
  return winners;
}

/** Consider one branch for each node of its chain, root first through `end`.

    Branch iteration order matches the old scan: a greater `createdSeq`
    replaces the current choice, and an equal one does not. */
function coverBranch(index: TimelineIndex, branch: TimelineBranch, path: readonly string[], end: number, winners: Map<string, BranchChoice>): void {
  for (let position = 0; position <= end; position += 1) {
    const nodeId = path[position];
    if (nodeId === undefined) throw corrupt();
    const node = index.nodes.get(nodeId);
    if (node === undefined) throw corrupt();
    if (branch.createdSeq > node.seq) continue;
    const current = winners.get(node.nodeId);
    if (current === undefined || branch.createdSeq > current.createdSeq) {
      winners.set(node.nodeId, { branchId: branch.branchId, createdSeq: branch.createdSeq });
    }
  }
}

/** Code-unit order, which the journal's ASCII ids make the byte order. */
function compareIds(left: string, right: string): number {
  if (left === right) return 0;
  return left < right ? -1 : 1;
}

/** Prepare a new branch at one safe point and select it, as one commit.

    The batch freezes the branch the caller expects, starts the new branch at
    the point's node, moves `current` to it and keeps the receipt — so a lost
    reply replays the same receipt instead of switching twice. Nothing is
    dispatched, and nothing committed before the switch is rewritten: the old
    branch keeps every message, call fact, terminal and usage record it had. */
export function rewind(session: Session, request: RewindRequest): RewindReceipt {
  requireBranching(session.channel.kind);
  const operationId = request.operationId;
  requireOperation(operationId);
  const expected = expectedHead(request.expectedHead);
  const command: RewindRequest = { operationId, pointId: request.pointId, expectedHead: expected };
  const entry = session.journal.records.get('current');
  const matchedAtEntry = isJsonObject(entry) && entry.head === expected.head && entry.branchId === expected.branchId;
  const currentForRewind = (index: TimelineIndex): CurrentMarker => {
    // A newly admitted interrupt moved this same head during a host callback.
    if (matchedAtEntry && index.current?.branchId === expected.branchId && index.current.head !== expected.head
      && session.interactive?.pendingInterrupt?.branchId === expected.branchId) throw new ServiceError('rewind-busy', 409);
    return requireCurrent(index, expected);
  };
  session.check('rewind');
  const index = checkedTimeline(session.journal.records);
  const stored = session.journal.records.get(RECEIPT_PREFIX + command.operationId);
  if (stored !== undefined) replay(stored, command, expected);
  else currentForRewind(index);
  const point = requirePoint(index, command.pointId);
  if (stored === undefined && (hasOpenWork(openWork(session)) || backgroundResourcesActive(session))) throw new ServiceError('rewind-busy', 409);
  readRewindTarget(session, index, point);

  // Synchronous host read callbacks may admit work or finish another rewind.
  // Only these refreshed facts may decide the final control commit or replay.
  const latest = checkedTimeline(session.journal.records);
  const committed = session.journal.records.get(RECEIPT_PREFIX + command.operationId);
  if (committed !== undefined) return replay(committed, command, expected);
  const current = currentForRewind(latest);
  if (hasOpenWork(openWork(session)) || backgroundResourcesActive(session)) throw new ServiceError('rewind-busy', 409);
  return fork(session, latest, current, requirePoint(latest, command.pointId), command, expected);
}

/** Authorize the point's fixed History, including only its original sources. */
function readRewindTarget(session: Session, index: TimelineIndex, point: TimelinePoint): void {
  let branch = index.current === null ? undefined : index.branches.get(index.current.branchId);
  if (branch === undefined || !chain(index, branch.head).includes(point.nodeId)) {
    branch = [...index.branches.values()].find(candidate => chain(index, candidate.head).includes(point.nodeId));
  }
  if (branch === undefined) throw corrupt();
  const snapshot = captureHistory(session, { branchId: branch.branchId, head: point.nodeId, untilCommit: session.journal.seq });
  if (session.channel.kind === 'interactive') {
    readHistory(session, snapshot, CONVERSATION_KEY);
    return;
  }
  const checkpoint = checkedRecord(snapshot.records.get(WORKFLOW_KEY));
  const investigations = Object.values(checkpoint.investigations);
  if (investigations.length === 0) session.check('read');
  for (const entry of investigations) readHistory(session, snapshot, entry.conversationKey);
}

/** Check one operation id: it names a durable receipt, like a request id. */
export function requireOperation(operationId: unknown): asserts operationId is string {
  if (typeof operationId !== 'string' || !OPERATION_ID.test(operationId)) throw new ServiceError('invalid-request-id');
}

/** The caller's snapshot as one `{branchId, head}` pair.

    The shape is exact: a body with any other key is not the declared
    confirmation and refuses with `invalid-input` before either field is
    judged. Rewind and rebind share this reader, so both confirmations name
    the same declared shape. */
export function expectedHead(value: unknown): BranchRef {
  if (!isJsonObject(value) || !sameFields(value, HEAD_FIELDS)) throw new ServiceError('invalid-input');
  const { branchId, head } = value;
  if (typeof branchId !== 'string' || branchId === '') throw new ServiceError('invalid-branch-id');
  if (typeof head !== 'string' || head === '') throw new ServiceError('invalid-head');
  return { branchId, head };
}

/** The current marker, once it still equals the caller's whole snapshot.

    The comparison is the `{branchId, head}` pair, never the head alone: an
    empty new branch still points at the node it forked from, so a request that
    only the head still matches is stale and must not switch again. */
function requireCurrent(index: TimelineIndex, expected: BranchRef): CurrentMarker {
  if (!index.branches.has(expected.branchId)) throw new ServiceError('invalid-branch-id');
  const current = index.current;
  if (current === null || current.branchId !== expected.branchId || current.head !== expected.head) {
    throw new ServiceError('stale-branch', 409);
  }
  return current;
}

/** The point this session committed; an unknown one is the read's own 404. */
function requirePoint(index: TimelineIndex, pointId: unknown): TimelinePoint {
  if (typeof pointId !== 'string' || pointId === '') throw new ServiceError('invalid-input');
  const point = index.points.get(pointId);
  if (point === undefined) throw new ServiceError('rewind-point-not-found', 404);
  return point;
}

/** Freeze the old branch, start the new one, select it, and keep the receipt.

    The new branch begins at the point's node without a node of its own: nodes
    are business commits, and `rewind` performs none. Its `createdSeq` is the
    commit that creates it — this rewind's own commit — which may exceed the
    inherited head's seq (the forked branch's head is still the point's node,
    per the root contract's "B's head is still A3"); what it never precedes is
    the fork node's own commit. */
function fork(session: Session, index: TimelineIndex, current: CurrentMarker, point: TimelinePoint, request: RewindRequest, expected: BranchRef): RewindReceipt {
  const node = index.nodes.get(point.nodeId);
  const old = index.branches.get(current.branchId);
  if (node === undefined || old === undefined) throw corrupt();
  const branchId = newRef();
  const receipt: StoredReceipt = {
    operationId: request.operationId,
    pointId: point.pointId,
    expectedHead: expected,
    from: { branchId: current.branchId, head: current.head },
    branch: { branchId, head: point.nodeId },
    commitSeq: session.journal.seq + 1,
  };
  // Slice 5: these four records are one atomic batch. Request publication before
  // the commit so the batch is in the generation file and the state fold when
  // append returns, and the manifest frontier moves past it. A publication
  // failure does not roll back the canonical rewind. replay never reaches here.
  session.journal.requestForcedPublication();
  session.commitChanges([
    { id: `${BRANCH_PREFIX}${current.branchId}`, value: freeze(old) },
    { id: `${BRANCH_PREFIX}${branchId}`, value: newBranch(branchId, point.nodeId, point.nodeId, receipt.commitSeq) },
    { id: CURRENT_KEY, value: newCurrent(branchId, point.nodeId) },
    { id: RECEIPT_PREFIX + request.operationId, value: receipt },
  ]);
  return published(receipt, true);
}

/** The original receipt when the caller repeats the same operation.

    The same id with the same arguments is the same operation: it returns what
    the first commit produced — the branch it created, its commit seq and the
    branch it came from — even when that branch has moved on or another branch
    is current now. The receipt reports that commit, not the state at hand, so
    it never rolls a head back and never switches the session again. The same
    id with different arguments is a conflict. */
function replay(stored: unknown, request: RewindRequest, expected: BranchRef): RewindReceipt {
  const receipt = checkedReceipt(stored, request.operationId);
  const same = receipt.pointId === request.pointId
    && receipt.expectedHead.branchId === expected.branchId
    && receipt.expectedHead.head === expected.head;
  if (!same) throw new ServiceError('rewind-id-conflict', 409);
  return published(receipt, false);
}

/** Check one replayed receipt's shape; a deviation is session damage. */
function checkedReceipt(stored: unknown, operationId: string): StoredReceipt {
  if (!isJsonObject(stored) || !sameFields(stored, RECEIPT_FIELDS)) throw corrupt();
  if (stored.operationId !== operationId || typeof stored.pointId !== 'string') throw corrupt();
  if (!isHead(stored.expectedHead) || !isHead(stored.from) || !isHead(stored.branch)) throw corrupt();
  if (!Number.isSafeInteger(stored.commitSeq)) throw corrupt();
  return stored as StoredReceipt;
}

/** Whether one record carries exactly these fields, in any order. */
function sameFields(record: Record<string, unknown>, fields: readonly string[]): boolean {
  const keys = Object.keys(record);
  return keys.length === fields.length && fields.every(field => field in record);
}

/** Whether one receipt branch reference has the published shape. */
function isHead(value: unknown): value is BranchRef {
  return isJsonObject(value) && sameFields(value, HEAD_FIELDS)
    && typeof value.branchId === 'string' && typeof value.head === 'string';
}

/** One receipt as the caller reads it, cloned out of the record. */
function published(stored: StoredReceipt, created: boolean): RewindReceipt {
  return {
    operationId: stored.operationId,
    pointId: stored.pointId,
    from: { branchId: stored.from.branchId, head: stored.from.head },
    branch: { branchId: stored.branch.branchId, head: stored.branch.head },
    commitSeq: stored.commitSeq,
    created,
  };
}