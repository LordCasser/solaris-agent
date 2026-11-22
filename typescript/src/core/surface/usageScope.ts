/** Usage scope over one physical snapshot; identity metadata only, never message content. */
import { ServiceError } from '../../errors/serviceError.js';
import { parseRecallLink } from '../model/request.js';
import { INVESTIGATION_PREFIX } from '../../records/checkpoint.js';
import { isJsonObject } from '../../util/json.js';

export type UsageQuery = { requestId?: string; investigationRef?: string };
export type UsageScope = { channel: string; sessionId: string } & UsageQuery;
type Owner = { submissionId: string; turnId?: string; conversationKey?: string; operationId?: never };
type ManualOwner = { operationId: string; submissionId?: never; turnId?: never; conversationKey: 'conversation' };

/** A maintenance sample is owned by its operation and its one registered summary. */
export function manualOwner(records: ReadonlyMap<string, unknown>, ref: string, request: Record<string, unknown>): ManualOwner {
  const owner = request.owner;
  if (request.origin !== 'manual-compaction' || request.purpose !== 'summary' || !isJsonObject(owner)
    || Object.keys(owner).length !== 2 || typeof owner.operationId !== 'string' || owner.conversationKey !== 'conversation'
    || request.summaryFor !== `manual:${owner.operationId}`) throw corrupt();
  const op = records.get(`compaction-op:${owner.operationId}`);
  const span = records.get(`compaction:${request.summaryFor}`);
  if (!isJsonObject(op) || op.operationId !== owner.operationId || op.model !== request.model || !isJsonObject(span)
    || span.source !== request.summaryFor || span.summary !== ref || span.historyId !== 'main') throw corrupt();
  return { operationId: owner.operationId, conversationKey: 'conversation' };
}
type Root = { key: string; conversationId: string; turnId: string; requestId: string };

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

function notFound(): ServiceError {
  return new ServiceError('usage-scope-not-found', 404);
}

/** Copy the two supported strings before a host authorization callback can reenter. */
export function usageQuery(value: unknown): UsageQuery {
  if (value === undefined) return {};
  if (!isJsonObject(value)) throw new ServiceError('invalid-usage-scope');
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) throw new ServiceError('invalid-usage-scope');
  const query: UsageQuery = {};
  for (const key of Reflect.ownKeys(value)) {
    if (key !== 'requestId' && key !== 'investigationRef') throw new ServiceError('invalid-usage-scope');
    const field = value[key];
    if (field === undefined) continue;
    if (typeof field !== 'string' || field === '') throw new ServiceError('invalid-usage-scope');
    query[key] = field;
  }
  if (query.investigationRef !== undefined && query.requestId === undefined) throw new ServiceError('invalid-usage-scope');
  return query;
}

/** Validate only references a measured request actually carries. */
export function usageOwner(records: ReadonlyMap<string, unknown>, requestRef: string, request: Record<string, unknown>, seen = new Set<string>()): Owner | ManualOwner {
  if (request.origin === 'manual-compaction') return manualOwner(records, requestRef, request);
  if (seen.has(requestRef)) throw corrupt();
  seen.add(requestRef);
  const value = request.owner;
  if (!isJsonObject(value) || value.operationId !== undefined || typeof value.submissionId !== 'string' || value.submissionId === '') throw corrupt();
  for (const key of ['turnId', 'conversationKey'] as const) {
    if (value[key] !== undefined && (typeof value[key] !== 'string' || value[key] === '')) throw corrupt();
  }
  const owner = value as Owner;
  const input = ownedInput(records, owner.submissionId);
  if ((owner.turnId === undefined) !== (owner.conversationKey === undefined)) throw corrupt();
  if (owner.conversationKey === 'conversation') {
    checkMain(records, input, owner.turnId);
  } else if (owner.conversationKey !== undefined) {
    const root = ownerRoot(records, owner);
    if (root !== null && root.requestId !== owner.submissionId) throw corrupt();
  } else if (input.status === 'included' || input.status === 'queued' || input.status === 'discarded') {
    // Interactive samples always freeze the actual bound conversation/turn.
    throw corrupt();
  }
  if (request.purpose === 'summary' || request.summaryFor !== undefined) {
    if (request.purpose !== 'summary' || typeof request.summaryFor !== 'string' || request.summaryFor === '') throw corrupt();
    const source = records.get(`request:${request.summaryFor}`);
    if (!isJsonObject(source)) throw corrupt();
    const original = usageOwner(records, request.summaryFor, source, seen);
    if (original.submissionId !== owner.submissionId || original.turnId !== owner.turnId || original.conversationKey !== owner.conversationKey) throw corrupt();
  }
  if (request.purpose === 'recall' || request.recallFor !== undefined) {
    if (request.purpose !== 'recall') throw corrupt();
    const link = parseRecallLink(request.recallFor);
    const source = records.get(`request:${link.answerRef}`);
    if (!isJsonObject(source) || source.purpose !== 'answer') throw corrupt();
    const original = usageOwner(records, link.answerRef, source, seen);
    if (original.submissionId !== owner.submissionId || original.turnId !== owner.turnId || original.conversationKey !== owner.conversationKey) throw corrupt();
    const call = records.get(`call:${link.callRef}`);
    if (!isJsonObject(call) || call.callRef !== link.callRef || call.turnId !== owner.turnId || call.requestId !== owner.submissionId) throw corrupt();
  }
  return owner;
}

function ownedInput(records: ReadonlyMap<string, unknown>, requestId: string): Record<string, unknown> {
  if (!records.has(`input:${requestId}`)) throw corrupt();
  return inputOf(records, requestId);
}

function checkMain(records: ReadonlyMap<string, unknown>, input: Record<string, unknown>, turnId: string | undefined): void {
  const main = records.get('conversation');
  if (!isJsonObject(main) || main.conversationId !== 'main' || typeof turnId !== 'string' || turnId === '') throw corrupt();
  if (input.status !== 'included' || input.turnId !== turnId) throw corrupt();
  const turn = records.get(`turn:${turnId}`);
  if (!isJsonObject(turn) || turn.turnId !== turnId || typeof turn.requestId !== 'string') throw corrupt();
  const canonical = ownedInput(records, turn.requestId);
  if (canonical.status !== 'included' || canonical.turnId !== turnId) throw corrupt();
}

/** Resolve the logical tree while retaining historical parent identities.
 * A recovered investigation can replace its record under the same scoped key.
 * Its original opening messages remain physical facts; latest id/turn is not
 * the identity of an old child's frozen parent edge.
 */
function ownerRoot(records: ReadonlyMap<string, unknown>, owner: Owner): Root | null {
  let key = owner.conversationKey;
  let turnId = owner.turnId;
  const visited = new Set<string>();
  while (key !== undefined && key.startsWith('conversation:child:')) {
    if (visited.has(key)) throw corrupt();
    visited.add(key);
    const child = records.get(key);
    if (!isJsonObject(child) || child.key !== key || child.requestId !== owner.submissionId || child.turnId !== turnId
      || typeof child.conversationId !== 'string' || child.conversationId === '' || !isJsonObject(child.parent)) throw corrupt();
    const parent = child.parent;
    if (typeof parent.conversationKey !== 'string' || typeof parent.conversationId !== 'string'
      || typeof parent.turnId !== 'string' || parent.turnId === '') throw corrupt();
    if (parent.conversationKey.startsWith(INVESTIGATION_PREFIX)) {
      const root = rootOf(records, parent.conversationKey);
      if (root === null || root.requestId !== owner.submissionId
        || openingInput(records, parent.conversationId, parent.turnId) !== owner.submissionId) throw corrupt();
      return root;
    }
    const record = records.get(parent.conversationKey);
    if (!isJsonObject(record) || record.conversationId !== parent.conversationId) throw corrupt();
    key = parent.conversationKey;
    turnId = parent.turnId;
  }
  if (key === 'conversation') {
    checkMain(records, ownedInput(records, owner.submissionId), turnId);
    return null;
  }
  if (key === undefined) throw corrupt();
  const root = rootOf(records, key);
  if (root === null || root.requestId !== owner.submissionId) throw corrupt();
  if (root.turnId !== turnId) {
    // Investigation turns have no standalone turn:<id> record in TS. The
    // physical opening metadata proves the old turn without reading content.
    const openings = [...records].filter(([id, value]) => id.startsWith('message:') && id.endsWith(':1')
      && isJsonObject(value) && value.index === 1 && value.requestId === owner.submissionId && value.turnId === turnId);
    if (openings.length !== 1) throw corrupt();
  }
  return root;
}

function openingInput(records: ReadonlyMap<string, unknown>, conversationId: string, turnId: string): string {
  const opening = records.get(`message:${conversationId}:1`);
  if (!isJsonObject(opening) || opening.index !== 1 || typeof opening.requestId !== 'string'
    || opening.requestId === '' || opening.turnId !== turnId) throw corrupt();
  ownedInput(records, opening.requestId);
  return opening.requestId;
}

/** Resolve the requested execution once, before selecting any attempt. */
export function usageScope(records: ReadonlyMap<string, unknown>, query: UsageQuery): { scope: UsageScope; includes: (owner: Owner | ManualOwner) => boolean } {
  const session = records.get('session');
  if (!isJsonObject(session) || typeof session.channel !== 'string' || typeof session.sessionId !== 'string') throw corrupt();
  const scope: UsageScope = { channel: session.channel, sessionId: session.sessionId, ...query };
  if (query.requestId === undefined) return { scope, includes: () => true };
  const input = inputOf(records, query.requestId);
  if (query.investigationRef !== undefined) {
    if (session.kind !== 'workflow' && session.kind !== 'loop') throw notFound();
    const root = rootOf(records, query.investigationRef);
    if (root === null || root.requestId !== query.requestId) throw notFound();
    return { scope, includes: owner => owner.submissionId !== undefined && owner.submissionId === query.requestId && owner.conversationKey !== undefined && ownerRoot(records, owner)?.key === root.key };
  }
  if (session.kind !== 'interactive') return { scope, includes: owner => owner.submissionId === query.requestId };
  // Pending has a target turn but has not joined its execution. Discarded
  // before claim keeps that turnId and still has an empty range. Queued
  // inputs are not bound to a turn.
  if (input.status === 'pending') {
    if (typeof input.turnId !== 'string' || input.turnId === '') throw corrupt();
    return { scope, includes: () => false };
  }
  if (input.status === 'queued' || input.status === 'discarded') {
    if (input.status === 'queued' && input.turnId !== undefined) throw corrupt();
    if (input.status === 'discarded' && input.turnId !== undefined && (typeof input.turnId !== 'string' || input.turnId === '')) throw corrupt();
    return { scope, includes: () => false };
  }
  if (input.status !== 'included' || typeof input.turnId !== 'string' || input.turnId === '') throw corrupt();
  const turn = records.get(`turn:${input.turnId}`);
  if (!isJsonObject(turn) || turn.turnId !== input.turnId || typeof turn.requestId !== 'string') throw corrupt();
  if (!records.has(`input:${turn.requestId}`)) throw corrupt();
  const canonical = inputOf(records, turn.requestId);
  if (canonical.status !== 'included' || canonical.turnId !== input.turnId) throw corrupt();
  return {
    scope,
    // Main requests share the bound turn. Supervised children have their own
    // turns, but retain the canonical input, as do their summaries and asks.
    includes: owner => owner.submissionId === turn.requestId || (owner.conversationKey === 'conversation' && owner.turnId === input.turnId),
  };
}

function inputOf(records: ReadonlyMap<string, unknown>, requestId: string): Record<string, unknown> {
  const value = records.get(`input:${requestId}`);
  if (value === undefined) throw notFound();
  if (!isJsonObject(value) || value.requestId !== requestId || typeof value.status !== 'string') throw corrupt();
  if (!['accepted', 'completed', 'failed', 'cancelled', 'blocked', 'included', 'queued', 'pending', 'discarded'].includes(value.status)) throw corrupt();
  return value;
}

/** Only a real program investigation key with no parent is a public root. */
function rootOf(records: ReadonlyMap<string, unknown>, key: string): Root | null {
  if (!key.startsWith(INVESTIGATION_PREFIX)) return null;
  const value = records.get(key);
  if (value === undefined) return null;
  if (!isJsonObject(value) || value.key !== key || typeof value.conversationId !== 'string' || value.conversationId === ''
    || typeof value.turnId !== 'string' || value.turnId === '' || typeof value.configuration !== 'string' || value.configuration === '') throw corrupt();
  if (value.parent !== undefined && value.parent !== null) return null;
  const requestId = openingInput(records, value.conversationId, value.turnId);
  return { key, conversationId: value.conversationId, turnId: value.turnId, requestId };
}
