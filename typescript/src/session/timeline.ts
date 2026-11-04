/** Branch operations: the safe-point query and the rewind command.

    Both answer one question — does this committed snapshot still leave work
    open? — and differ in what they do with it: `safePoints` publishes the
    points one fixed snapshot offers, `rewind` prepares a new branch at one of
    them in a single persistent commit. Neither admits an input, dispatches a
    model or tool call, or revives an old execution (design-f9 §二): rewind only
    prepares a starting point, and the continuation that lands on it is a
    separate action.

    `rewind` is synchronous on purpose: the whole check-then-append block runs
    without an await, so no stop decision, no new input and no terminal of an
    in-flight call can interleave with it. That single block *is* the session's
    serial commit boundary, which is why the switch cannot half-happen and why
    two operations on the same `expectedHead` cannot both win.

    Branch membership is the seq set of an ancestor chain (design-f9 §三之二):
    `records/timeline` returns that chain, and the read paths that filter by it
    arrive with F9-3. A frozen branch stays readable, so both operations resolve
    a branch by name instead of following `current` silently. */
import { REWIND_KINDS } from '../core/surface/views.js';
import { ServiceError } from '../errors/serviceError.js';
import { LOOP_KEY } from '../records/loop.js';
import {
  BRANCH_PREFIX,
  CURRENT_KEY,
  checkedTimeline,
  freeze,
  hasOpenWork,
  newBranch,
  newCurrent,
  safePoint,
  visible,
} from '../records/timeline.js';
import type { CurrentMarker, OpenWork, TimelineIndex, TimelinePoint, VisibleRange } from '../records/timeline.js';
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

/** An operation id names one durable receipt, so it follows the request-id shape. */
const OPERATION_ID = /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,119}$/;

/** One published point: the committed record's own identity, nothing added. */
export type SafePoint = TimelinePoint;

/** One branch reference as a receipt and a page state it. */
export type BranchRef = { branchId: string; head: string };

/** One page of the fixed snapshot; `cursor` continues after the page. */
export type SafePointPage = {
  items: SafePoint[];
  branch: BranchRef | null;
  untilCommit: number;
  cursor?: number;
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

/** Refuse a page no fixed snapshot could honour; the message page does the same. */
function requirePage(cursor: number, limit: number): void {
  if (!Number.isSafeInteger(cursor) || cursor < 0) throw new ServiceError('invalid-cursor');
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_LIMIT) throw new ServiceError('invalid-limit');
}

/** Count what one committed snapshot still leaves open, source by source.

    The counts read the journal's committed records — the same facts a cold
    replay rebuilds — so a live query and a restarted one answer identically.
    `blocked` is a checkpoint and a started close is not closure either, so
    neither lets a fork cut here. */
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
  if (work.queuedInputs + work.unsettledInputs > 0) work.unpairedCalls += pendingAttempts(session.journal.records);
  return work;
}

/** Count one committed record against the source it belongs to. */
function counted(work: OpenWork, id: string, value: Record<string, unknown>, turns: ReadonlyMap<string, string>): void {
  if (id.startsWith(INPUT_PREFIX)) countInput(work, value, turns);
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

/** List the safe fork points of one branch path, from one fixed snapshot.

    The branch (defaulting to `current`), the point records and the runtime
    counts all come from the same read, so the page is what `rewind` would act
    on. Anything open withholds every point: a busy timeline has no boundary a
    fork may cut through, and it is the same judgement `rewind` refuses with.

    Read-only: it writes nothing, recovers nothing, dispatches nothing. An
    unknown branch is the read's own `invalid-branch-id`, never damage; a
    damaged timeline is `corrupt-session`, never an empty page. */
export function safePoints(session: Session, options: { branch?: string; cursor?: number; limit?: number } = {}): SafePointPage {
  requireBranching(session.channel.kind);
  session.check('read');
  const cursor = options.cursor ?? 0;
  const limit = options.limit ?? DEFAULT_LIMIT;
  requirePage(cursor, limit);
  const index = checkedTimeline(session.journal.records);
  const range = visible(index, options.branch, undefined);
  if (range === null) throw new ServiceError('invalid-branch-id');
  const points = publishable(index, range, openWork(session));
  return pageOf(points, range, session.journal.seq, cursor, limit);
}

/** One bounded page of the ordered points, with the branch the snapshot named. */
function pageOf(points: readonly SafePoint[], range: VisibleRange, untilCommit: number, cursor: number, limit: number): SafePointPage {
  const items = points.slice(cursor, cursor + limit);
  const page: SafePointPage = { items, branch: branchOf(range), untilCommit };
  if (cursor + items.length < points.length) page.cursor = cursor + items.length;
  return page;
}

/** The query's branch as published; a session without a branch names none. */
function branchOf(range: VisibleRange): BranchRef | null {
  if (range.branchId === null || range.head === null) return null;
  return { branchId: range.branchId, head: range.head };
}

/** The points on one path, root first, each withheld while work is open. */
function publishable(index: TimelineIndex, range: VisibleRange, work: OpenWork): SafePoint[] {
  const position = new Map(range.nodes.map((nodeId, place) => [nodeId, place]));
  const placed: { place: number; point: TimelinePoint }[] = [];
  for (const point of index.points.values()) {
    const place = position.get(point.nodeId);
    if (place !== undefined) placed.push({ place, point });
  }
  placed.sort((left, right) => left.place - right.place || compareIds(left.point.pointId, right.point.pointId));
  const points: SafePoint[] = [];
  for (const { point } of placed) {
    const safe = safePoint(point, work);
    if (safe !== null) points.push(safe);
  }
  return points;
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
  requireOperation(request.operationId);
  const expected = expectedHead(request.expectedHead);
  session.check('rewind');
  const index = checkedTimeline(session.journal.records);
  const stored = session.journal.records.get(RECEIPT_PREFIX + request.operationId);
  if (stored !== undefined) return replay(stored, request, expected);
  const current = requireCurrent(index, expected);
  const point = requirePoint(index, request.pointId);
  if (hasOpenWork(openWork(session))) throw new ServiceError('rewind-busy', 409);
  return fork(session, index, current, point, request, expected);
}

/** Check one operation id: it names a durable receipt, like a request id. */
function requireOperation(operationId: unknown): void {
  if (typeof operationId !== 'string' || !OPERATION_ID.test(operationId)) throw new ServiceError('invalid-request-id');
}

/** The caller's snapshot as one `{branchId, head}` pair. */
function expectedHead(value: unknown): BranchRef {
  if (!isJsonObject(value)) throw new ServiceError('invalid-input');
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
  session.journal.append([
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