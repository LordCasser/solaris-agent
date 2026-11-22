/** Tool-fact ownership on the caller's fixed path. No Session, authorization or I/O. */
import { ServiceError } from '../../errors/serviceError.js';
import { INVESTIGATION_PREFIX } from '../../records/checkpoint.js';
import { isJsonObject } from '../../util/json.js';
import { loadCalls } from '../tool/records.js';
import type { CallRecord } from '../tool/records.js';

export type FactScope = { requestId: string } & (
  | { conversationId: string; investigationRef?: never }
  | { investigationRef: string; conversationId?: never }
);
type Identity = { key: string; conversationId: string; turnId: string; requestId: string; root: string };
export type ScopedFactCall = { call: CallRecord; conversationId: string };

function corrupt(): ServiceError { return new ServiceError('corrupt-session', 503); }
function forbidden(): ServiceError { return new ServiceError('investigation-forbidden', 403); }
function object(value: unknown): Record<string, unknown> {
  if (!isJsonObject(value)) throw corrupt();
  return value;
}
function text(value: unknown): string {
  if (typeof value !== 'string' || value === '') throw corrupt();
  return value;
}

/** Reject malformed or widening scopes before interpreting any persisted identity. */
export function factScope(value: unknown): FactScope {
  const invalid = () => new ServiceError('invalid-fact-scope', 400);
  if (!isJsonObject(value)) throw invalid();
  const prototype = Object.getPrototypeOf(value);
  if (prototype !== Object.prototype && prototype !== null) throw invalid();
  const keys = Reflect.ownKeys(value);
  if (keys.length !== 2 || !keys.includes('requestId')
    || (keys.includes('conversationId') === keys.includes('investigationRef'))) throw invalid();
  for (const key of keys) {
    if (key !== 'requestId' && key !== 'conversationId' && key !== 'investigationRef') throw invalid();
    if (typeof value[key] !== 'string' || value[key] === '') throw invalid();
  }
  return value.conversationId !== undefined
    ? { requestId: value.requestId as string, conversationId: value.conversationId as string }
    : { requestId: value.requestId as string, investigationRef: value.investigationRef as string };
}

function inputOf(records: ReadonlyMap<string, unknown>, id: string): Record<string, unknown> {
  const value = object(records.get(`input:${id}`));
  if (value.requestId !== id || !['accepted', 'completed', 'failed', 'cancelled', 'blocked', 'included', 'queued', 'pending', 'discarded'].includes(text(value.status))) throw corrupt();
  return value;
}

function mainTurn(records: ReadonlyMap<string, unknown>, requestId: string): { turnId: string; canonical: string } | null {
  const input = inputOf(records, requestId);
  if (input.status === 'queued' || input.status === 'pending' || input.status === 'discarded') {
    if (input.status === 'queued' && input.turnId !== undefined) throw corrupt();
    if (input.status === 'pending' && (typeof input.turnId !== 'string' || input.turnId === '')) throw corrupt();
    if (input.status === 'discarded' && input.turnId !== undefined && (typeof input.turnId !== 'string' || input.turnId === '')) throw corrupt();
    return null;
  }
  if (input.status !== 'included') throw corrupt();
  const turnId = text(input.turnId);
  const turn = object(records.get(`turn:${turnId}`));
  if (turn.turnId !== turnId) throw corrupt();
  const canonical = text(turn.requestId);
  const original = inputOf(records, canonical);
  if (original.status !== 'included' || original.turnId !== turnId) throw corrupt();
  return { turnId, canonical };
}

function opening(records: ReadonlyMap<string, unknown>, cid: string, turnId: string): string {
  const value = object(records.get(`message:${cid}:1`));
  if (value.index !== 1 || value.turnId !== turnId || value.role !== 'user') throw corrupt();
  const requestId = text(value.requestId);
  inputOf(records, requestId);
  return requestId;
}

function programRoot(records: ReadonlyMap<string, unknown>, key: string): Identity | null {
  if (!key.startsWith(INVESTIGATION_PREFIX) || !records.has(key)) return null;
  const value = object(records.get(key));
  if (value.key !== key) throw corrupt();
  if (value.parent !== undefined && value.parent !== null) return null;
  text(value.configuration);
  const conversationId = text(value.conversationId);
  const turnId = text(value.turnId);
  return { key, conversationId, turnId, requestId: opening(records, conversationId, turnId), root: key };
}

/** Resolve the original lifecycle of a root whose stable record may have been replaced. */
function rootIdentity(records: ReadonlyMap<string, unknown>, key: string, turnId: string, requestId: string): Identity {
  const latest = programRoot(records, key);
  if (latest === null || latest.requestId !== requestId) throw corrupt();
  if (latest.turnId === turnId) return latest;
  const ids: string[] = [];
  for (const [id, value] of records) {
    if (id.startsWith('message:') && id.endsWith(':1') && isJsonObject(value)
      && value.index === 1 && value.role === 'user' && value.turnId === turnId && value.requestId === requestId) {
      ids.push(id.slice('message:'.length, -2));
    }
  }
  if (ids.length !== 1) throw corrupt();
  const conversationId = ids[0];
  for (const [id, value] of records) {
    if (!id.startsWith('conversation:child:') || !isJsonObject(value) || !isJsonObject(value.parent)) continue;
    if (value.parent.conversationKey === key && value.parent.turnId === turnId
      && (value.parent.conversationId !== conversationId || value.requestId !== requestId)) throw corrupt();
  }
  return { key, conversationId, turnId, requestId, root: key };
}

/** Frozen parent edges retain their physical id and turn, including pre-recovery roots. */
function identity(records: ReadonlyMap<string, unknown>, key: string, turnId: string, requestId: string, seen = new Set<string>()): Identity {
  if (seen.has(key)) throw corrupt();
  seen.add(key);
  if (key === 'conversation') {
    const bound = mainTurn(records, requestId);
    if (bound === null || bound.turnId !== turnId) throw corrupt();
    return { key, turnId, requestId: bound.canonical, conversationId: text(object(records.get(key)).conversationId), root: key };
  }
  if (key.startsWith(INVESTIGATION_PREFIX)) return rootIdentity(records, key, turnId, requestId);
  if (!key.startsWith('conversation:child:')) throw corrupt();
  const child = object(records.get(key));
  if (child.key !== key || child.turnId !== turnId || child.requestId !== requestId) throw corrupt();
  const parent = object(child.parent);
  const owner = identity(records, text(parent.conversationKey), text(parent.turnId), requestId, seen);
  if (owner.conversationId !== text(parent.conversationId) || owner.requestId !== requestId) throw corrupt();
  return { key, turnId, requestId, conversationId: text(child.conversationId), root: owner.root };
}

/** Return the original call objects, so Session can authorize the page's exact producers. */
export function selectFactCalls(records: ReadonlyMap<string, unknown>, scope: FactScope): ScopedFactCall[] {
  if (!records.has(`input:${scope.requestId}`)) throw forbidden();
  const session = object(records.get('session'));
  inputOf(records, scope.requestId);
  let canonical = scope.requestId;
  let target: Identity;
  if (session.kind === 'interactive' && scope.conversationId !== undefined) {
    const bound = mainTurn(records, scope.requestId);
    if (bound === null) throw forbidden();
    canonical = bound.canonical;
    const mainId = text(object(records.get('conversation')).conversationId);
    if (scope.conversationId === mainId) {
      target = identity(records, 'conversation', bound.turnId, canonical);
    } else {
      const children = [...records].filter(([key, value]) => key.startsWith('conversation:child:')
        && isJsonObject(value) && value.conversationId === scope.conversationId);
      if (children.length === 0) throw forbidden();
      if (children.length !== 1) throw corrupt();
      const [key, value] = children[0];
      const child = object(value);
      // A real child from another tree is inaccessible, even when it has no calls.
      const childOwner = text(child.requestId);
      const candidate = identity(records, key, text(child.turnId), childOwner);
      if (candidate.root !== 'conversation' || candidate.requestId !== canonical) throw forbidden();
      const ancestor = mainAncestor(records, key);
      if (ancestor.turnId !== bound.turnId || ancestor.conversationId !== mainId) throw forbidden();
      target = candidate;
    }
  } else if ((session.kind === 'workflow' || session.kind === 'loop') && scope.investigationRef !== undefined) {
    const root = programRoot(records, scope.investigationRef);
    if (root === null || root.requestId !== canonical) throw forbidden();
    target = root;
  } else {
    throw forbidden();
  }

  const owners = new Map<string, Identity>();
  for (const [id, value] of records) {
    if (!id.startsWith('request:') || !isJsonObject(value) || value.purpose !== 'answer') continue;
    const owner = object(value.owner);
    if (owner.turnId === undefined && owner.conversationKey === undefined) continue;
    const turnId = text(owner.turnId);
    const submissionId = text(owner.submissionId);
    if (submissionId !== canonical && !(target.key === 'conversation' && turnId === target.turnId)) continue;
    const resolved = identity(records, text(owner.conversationKey), turnId, submissionId);
    const prior = owners.get(turnId);
    if (prior !== undefined && (prior.key !== resolved.key || prior.conversationId !== resolved.conversationId)) throw corrupt();
    owners.set(turnId, resolved);
  }
  const selected: ScopedFactCall[] = [];
  for (const call of loadCalls(records).values()) {
    text(call.callRef);
    text(call.turnId);
    text(call.requestId);
    const owner = owners.get(call.turnId);
    if (owner === undefined) {
      if (call.requestId === canonical) throw corrupt();
      continue;
    }
    // A call cannot borrow a legitimate turn while claiming a foreign input.
    if (owner.key === 'conversation') {
      const bound = mainTurn(records, call.requestId);
      if (bound === null || bound.turnId !== call.turnId || bound.canonical !== owner.requestId) throw corrupt();
    } else if (call.requestId !== owner.requestId) throw corrupt();
    const includes = scope.investigationRef !== undefined ? owner.root === target.key
      : owner.key === target.key && owner.turnId === target.turnId;
    if (includes) selected.push({ call, conversationId: owner.conversationId });
  }
  return selected.sort((left, right) => Buffer.compare(Buffer.from(left.call.callRef, 'utf8'), Buffer.from(right.call.callRef, 'utf8')));
}

function mainAncestor(records: ReadonlyMap<string, unknown>, key: string): { conversationId: string; turnId: string } {
  const seen = new Set<string>();
  while (key.startsWith('conversation:child:')) {
    if (seen.has(key)) throw corrupt();
    seen.add(key);
    const parent = object(object(records.get(key)).parent);
    key = text(parent.conversationKey);
    if (key === 'conversation') return { conversationId: text(parent.conversationId), turnId: text(parent.turnId) };
  }
  throw forbidden();
}
