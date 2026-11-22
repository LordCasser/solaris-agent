/** Public tool-fact pages: Session owns the original path, authority and token. */
import { factScope, selectFactCalls } from '../core/surface/factScope.js';
import type { FactScope } from '../core/surface/factScope.js';
import { toolFacts } from '../core/surface/facts.js';
import type { ToolFact } from '../core/surface/facts.js';
import { serialize } from '../core/tool/evidence.js';
import { ServiceError } from '../errors/serviceError.js';
import { checkedRecord } from '../records/checkpoint.js';
import { chain, checkedTimeline } from '../records/timeline.js';
import type { TimelineIndex } from '../records/timeline.js';
import { isJsonObject } from '../util/json.js';
import { FactRead } from './factRead.js';
import { historySeqs, type HistorySnapshot } from './history.js';
import type { Session } from './session.js';
import { checkMetadataRead, requireMetadataOpen } from './usage.js';

export type ToolFactsQuery = FactScope & { untilCommit?: number; cursor?: string; limit?: number; maxBytes?: number };
export type ToolFactPage = { untilCommit: number; items: ToolFact[]; nextCursor: string | null };
type Query = { scope: FactScope; untilCommit?: number; cursor?: string; limit: number; maxBytes: number };
export type Origin = { snapshot: HistorySnapshot; scope: FactScope };
/** One request's original path, shared by every investigation root on a page. */
export type SharedFactPath = { index: TimelineIndex; snapshot: HistorySnapshot };
type Cursor = {
  kind: 'tool-facts'; channel: string; sessionId: string; requestId: string;
  scope: { conversationId: string } | { investigationRef: string };
  branchId: string | null; head: string | null; untilCommit: number; nextPosition: number;
};
const FIELDS = ['kind', 'channel', 'sessionId', 'requestId', 'scope', 'branchId', 'head', 'untilCommit', 'nextPosition'];
const corrupt = () => new ServiceError('corrupt-session', 503);
const forbidden = () => new ServiceError('investigation-forbidden', 403);
const invalidCursor = () => new ServiceError('invalid-cursor', 400);
const nonempty = (value: unknown): value is string => typeof value === 'string' && value !== '';
const positive = (value: unknown): value is number => typeof value === 'number' && Number.isSafeInteger(value) && value >= 1;

/** Capture every identity and runtime fact before the first reentrant callback. */
export function readToolFacts(session: Session, options: ToolFactsQuery): ToolFactPage {
  requireMetadataOpen(session);
  const query = checkedQuery(options);
  const physicalSeq = session.journal.seq;
  const physical = session.journal.snapshot({ untilSeq: physicalSeq });
  const runtime = { activeToolCalls: [...session.activeToolCalls] };
  let located: Origin | undefined;
  let token: Cursor | undefined;
  let locationError: unknown;
  try {
    token = query.cursor === undefined ? undefined : decode(session, query.scope, query.cursor);
    if (token !== undefined && query.untilCommit !== undefined && query.untilCommit !== token.untilCommit) throw invalidCursor();
    checkCommit(query.untilCommit, physicalSeq);
    const index = checkedTimeline(physical);
    const original = origin(session, physical, index, query.scope, physicalSeq);
    const upper = token?.untilCommit ?? query.untilCommit ?? original.snapshot.untilCommit;
    if (token !== undefined && upper > original.snapshot.untilCommit) throw invalidCursor();
    checkCommit(upper, original.snapshot.untilCommit);
    const snapshot = path(session, index, original.snapshot.branchId, upper);
    if (token !== undefined && (token.branchId !== snapshot.branchId || token.head !== snapshot.head)) throw invalidCursor();
    located = { snapshot, scope: original.scope };
  } catch (error) { locationError = error; }
  checkMetadataRead(session, physical);
  if (session.channel.kind === 'generation') throw new ServiceError('unsupported-capability', 400);
  if (locationError !== undefined) throw locationError;
  if (located === undefined) throw corrupt();
  const { snapshot, scope } = located;
  const calls = selectFactCalls(snapshot.records, scope);
  const position = token?.nextPosition ?? 0;
  if (token !== undefined && (position < 1 || position >= calls.length)) throw invalidCursor();
  const binding = {
    kind: 'tool-facts' as const, channel: session.channel.name, sessionId: session.sessionId,
    requestId: query.scope.requestId, scope: scopeBinding(query.scope),
    branchId: snapshot.branchId, head: snapshot.head, untilCommit: snapshot.untilCommit,
  };
  const pageOf = (limit: number, forceRefs: boolean): ToolFactPage => {
    const projected = toolFacts(snapshot.records, snapshot.untilCommit, { scope, runtime, cursor: position, limit, forceRefs });
    return { ...projected, nextCursor: projected.nextCursor === null ? null : encode({ ...binding, nextPosition: projected.nextCursor }) };
  };
  let page = pageOf(query.limit, false);
  if (pageBytes(page) > query.maxBytes) {
    page = pageOf(query.limit, true);
    while (pageBytes(page) > query.maxBytes) {
      if (page.items.length <= 1) throw new ServiceError('fact-page-too-small', 400);
      page = pageOf(page.items.length - 1, true);
    }
  }
  const producers = page.items.map(item => {
    const entry = calls.find(entry => entry.call.callRef === item.callRef);
    if (entry === undefined) throw corrupt();
    return { snapshot, ...entry };
  });
  const materials = new FactRead(session, physical);
  materials.authorize(producers);
  checkMetadataRead(session, physical);
  materials.authorize(producers);
  materials.checkOpenOwner();
  return page;
}

/** Reuse the accepted original-path interpretation without public pagination or authorization. */
export function captureFactScope(session: Session, physical: ReadonlyMap<string, unknown>, physicalSeq: number,
  scope: FactScope, untilCommit?: number): Origin {
  checkCommit(untilCommit, physicalSeq);
  const index = checkedTimeline(physical);
  const original = origin(session, physical, index, scope, physicalSeq);
  const upper = untilCommit ?? original.snapshot.untilCommit;
  checkCommit(upper, original.snapshot.untilCommit);
  return { snapshot: path(session, index, original.snapshot.branchId, upper), scope: original.scope };
}

/** The one original-path snapshot every investigation of this request shares at `physicalSeq`.

    `branchId` comes from that one input and `physicalSeq` is the page upper, so
    the path does not depend on which root is about to be tested. A missing
    input is `investigation-forbidden`, the same code `captureFactScope` raises. */
export function materializeRequestPath(session: Session, physical: ReadonlyMap<string, unknown>, physicalSeq: number,
  requestId: string): SharedFactPath {
  const index = checkedTimeline(physical);
  return { index, snapshot: requestSnapshot(session, physical, index, requestId, physicalSeq, new Set()).snapshot };
}

/** Interpret one investigation on a path already materialized for its request.

    A root the path owns keeps that snapshot. A continuation that resolves to a
    different head still walks its own prefix, as `captureFactScope` does.
    `investigation-forbidden` and `corrupt-session` leave this function unchanged. */
export function captureInvestigation(session: Session, physical: ReadonlyMap<string, unknown>, physicalSeq: number,
  scope: FactScope, shared: SharedFactPath): Origin {
  const original = origin(session, physical, shared.index, scope, physicalSeq, new Set(), shared.snapshot);
  const upper = original.snapshot.untilCommit;
  checkCommit(upper, original.snapshot.untilCommit);
  if (original.snapshot.branchId === shared.snapshot.branchId && original.snapshot.head === shared.snapshot.head
    && original.snapshot.untilCommit === shared.snapshot.untilCommit) {
    return { snapshot: shared.snapshot, scope: original.scope };
  }
  return { snapshot: path(session, shared.index, original.snapshot.branchId, upper), scope: original.scope };
}

function pageBytes(page: ToolFactPage): number { return Buffer.byteLength(serialize(page), 'utf8'); }
function scopeBinding(scope: FactScope): Cursor['scope'] {
  return scope.conversationId !== undefined ? { conversationId: scope.conversationId } : { investigationRef: scope.investigationRef };
}

function checkedQuery(value: unknown): Query {
  if (!isJsonObject(value) || ![Object.prototype, null].includes(Object.getPrototypeOf(value))) throw new ServiceError('invalid-fact-scope', 400);
  const scope: Record<string, unknown> = {};
  const range: Record<string, unknown> = {};
  for (const key of Reflect.ownKeys(value)) {
    if (key === 'requestId' || key === 'conversationId' || key === 'investigationRef') scope[key] = value[key];
    else if (key === 'untilCommit' || key === 'cursor' || key === 'limit' || key === 'maxBytes') range[key] = value[key];
    else throw new ServiceError('invalid-fact-scope', 400);
  }
  const selected = factScope(scope);
  const limit = range.limit === undefined ? 50 : range.limit;
  const maxBytes = range.maxBytes === undefined ? 65536 : range.maxBytes;
  if (!positive(limit) || limit > 100 || !positive(maxBytes) || maxBytes < 256 || maxBytes > 65536) throw new ServiceError('invalid-fact-range', 400);
  if (range.untilCommit !== undefined && !positive(range.untilCommit)) throw new ServiceError('invalid-commit', 400);
  if (range.cursor !== undefined && typeof range.cursor !== 'string') throw invalidCursor();
  return { scope: selected, limit, maxBytes, untilCommit: range.untilCommit as number | undefined, cursor: range.cursor as string | undefined };
}
function checkCommit(value: number | undefined, upper: number): void {
  if (value !== undefined && (!positive(value) || value > upper)) throw new ServiceError('invalid-commit', 400);
}

/** A branch's ancestor seq set is authoritative, including prefixes before its creation. */
export function path(session: Session, index: TimelineIndex, branchId: string | null, upper: number, head?: string): HistorySnapshot {
  if (branchId === null) {
    if (index.branches.size !== 0 || head !== undefined) throw corrupt();
    return { branchId: null, head: null, untilCommit: upper, seqs: null, records: session.journal.sharedSnapshot({ untilSeq: upper }) };
  }
  const branch = index.branches.get(branchId);
  if (branch === undefined) throw corrupt();
  let nodes = [...chain(index, branch.head)];
  if (head !== undefined) {
    const end = nodes.indexOf(head);
    if (end < 0) throw corrupt();
    nodes = nodes.slice(0, end + 1);
  }
  nodes = nodes.filter(id => index.nodes.get(id)!.seq <= upper);
  if (nodes.length === 0 || (head !== undefined && nodes.at(-1) !== head)) throw new ServiceError('invalid-commit', 400);
  const seqs = historySeqs(session, index, nodes, branchId, upper);
  return { branchId, head: nodes.at(-1)!, untilCommit: upper, seqs, records: session.journal.snapshot({ seqs, untilSeq: upper }) };
}

/** The input's own path at `upper`. `shared` must already be that path. */
function requestSnapshot(session: Session, physical: ReadonlyMap<string, unknown>, index: TimelineIndex, requestId: string,
  upper: number, seen: Set<string>, shared?: HistorySnapshot): { input: Record<string, unknown>; snapshot: HistorySnapshot } {
  if (seen.has(requestId)) throw corrupt();
  seen.add(requestId);
  const input = physical.get(`input:${requestId}`);
  if (input === undefined) throw forbidden();
  if (!isJsonObject(input) || input.requestId !== requestId) throw corrupt();
  const branchId = input.branchId;
  if (index.branches.size !== 0 && !nonempty(branchId)) throw corrupt();
  const resolved = typeof branchId === 'string' ? branchId : null;
  if (shared !== undefined) {
    if (shared.branchId !== resolved || shared.untilCommit !== upper) throw corrupt();
    return { input, snapshot: shared };
  }
  return { input, snapshot: path(session, index, resolved, upper) };
}

/** Continuation only lends the exact completed root retained at its explicit head.

    `shared`, when present, is the path this request would materialize at `upper`.
    A page that already built it once passes it in so later roots do not build it again. */
function origin(session: Session, physical: ReadonlyMap<string, unknown>, index: TimelineIndex, scope: FactScope, upper: number,
  seen = new Set<string>(), shared?: HistorySnapshot): Origin {
  const { input, snapshot } = requestSnapshot(session, physical, index, scope.requestId, upper, seen, shared);
  try {
    selectFactCalls(snapshot.records, scope);
    return { snapshot, scope };
  } catch (error) {
    if (!(error instanceof ServiceError) || error.code !== 'investigation-forbidden') throw error;
  }
  if (session.channel.kind !== 'workflow' || scope.investigationRef === undefined || input.continuation === undefined) throw forbidden();
  const continuation = input.continuation;
  if (!isJsonObject(continuation) || Object.keys(continuation).length !== 2 || !nonempty(continuation.requestId) || !nonempty(continuation.head)) throw corrupt();
  const node = index.nodes.get(continuation.head);
  if (node === undefined || node.seq > upper) throw corrupt();
  const prefix = path(session, index, snapshot.branchId, node.seq, continuation.head);
  const entries = Object.values(checkedRecord(prefix.records.get('workflow')).investigations)
    .filter(entry => entry.conversationKey === scope.investigationRef);
  if (entries.length !== 1 || entries[0].status !== 'completed') throw forbidden();
  const root = prefix.records.get(scope.investigationRef);
  if (!isJsonObject(root) || root.parent != null || !nonempty(root.turnId) || !nonempty(root.conversationId)) throw corrupt();
  const opening = prefix.records.get(`message:${root.conversationId}:1`);
  if (!isJsonObject(opening) || opening.index !== 1 || opening.role !== 'user'
    || opening.turnId !== root.turnId || !nonempty(opening.requestId)) throw corrupt();
  const originalScope = { requestId: opening.requestId, investigationRef: scope.investigationRef };
  // TS investigation turns are carried by the root and opening, not a separate
  // turn record. The existing pure pairing rule proves its completed end.
  const calls = selectFactCalls(prefix.records, originalScope);
  const ended = calls.some((entry, position) => entry.conversationId === root.conversationId
    && entry.call.turnId === root.turnId && entry.call.name === 'end'
    && toolFacts(prefix.records, prefix.untilCommit, { scope: originalScope, cursor: position, limit: 1 }).items[0]?.status === 'completed');
  if (!ended) throw corrupt();
  if (!prefix.records.has(`input:${continuation.requestId}`)) throw corrupt();
  const inherited = origin(session, physical, index, { requestId: continuation.requestId, investigationRef: scope.investigationRef }, node.seq, seen);
  if (inherited.scope.requestId !== opening.requestId) throw corrupt();
  return inherited;
}

function encode(cursor: Cursor): string { return Buffer.from(serialize(cursor), 'utf8').toString('base64url'); }
function decode(session: Session, scope: FactScope, token: string): Cursor {
  if (!/^[A-Za-z0-9_-]+$/.test(token)) throw invalidCursor();
  let value: unknown;
  try {
    const bytes = Buffer.from(token, 'base64url');
    if (bytes.toString('base64url') !== token) throw invalidCursor();
    value = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
  } catch { throw invalidCursor(); }
  if (!isJsonObject(value) || Object.keys(value).length !== FIELDS.length || !FIELDS.every(key => key in value)
    || value.kind !== 'tool-facts' || value.channel !== session.channel.name || value.sessionId !== session.sessionId
    || value.requestId !== scope.requestId || !isJsonObject(value.scope) || serialize(value.scope) !== serialize(scopeBinding(scope))
    || !positive(value.untilCommit) || !positive(value.nextPosition)
    || (value.branchId === null) !== (value.head === null)
    || (value.branchId !== null && (!nonempty(value.branchId) || !nonempty(value.head)))) throw invalidCursor();
  const cursor: Cursor = { kind: 'tool-facts', channel: session.channel.name, sessionId: session.sessionId,
    requestId: scope.requestId, scope: scopeBinding(scope), branchId: value.branchId as string | null,
    head: value.head as string | null, untilCommit: value.untilCommit, nextPosition: value.nextPosition };
  if (encode(cursor) !== token) throw invalidCursor();
  return cursor;
}
