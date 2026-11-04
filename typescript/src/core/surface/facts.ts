/** Tool facts: bounded, read-only pages of committed calls over one snapshot.

    Each fact carries the call's identity, its public status, the validated
    argument snapshot in the form the writer already bounded it (inline, or a
    content-addressed marker turned into a reference) and the closing code of a
    refused or failed call. The result value is never inlined: the fact carries
    a reference — callRef, field, byte length and content address — which is
    also the shard entry for a later authorized read of the original value.

    Ownership is not checked here. The function reads a snapshot its caller
    fixed, so a caller narrows the page with `scope` and checks the current
    read right around the call; nothing in this layer authorizes, awaits or
    writes.

    Statuses use the public fact vocabulary of the tool-conversations contract.
    A call record still marked `running` is published as `running` only while
    the caller's runtime summary lists that dispatch; otherwise its outcome is
    `unknown`, never a guessed success and never a guessed non-execution. */

import { digestOf, serialize } from '../tool/evidence.js';
import { loadCalls } from '../tool/records.js';
import type { CallRecord } from '../tool/records.js';
import { loadTurns } from '../conversation/turn.js';
import { ServiceError } from '../../errors/serviceError.js';
import { INVESTIGATION_PREFIX } from '../../records/checkpoint.js';
import { clone, isJsonObject } from '../../util/json.js';

/** Journal id of the main conversation record; its messages use plain physical ids. */
const CONVERSATION_KEY = 'conversation';
/** Journal id prefix of every other conversation record: investigations and children. */
const CONVERSATION_PREFIX = 'conversation:';

/** One page holds this many facts unless the caller asks for fewer. */
export const DEFAULT_LIMIT = 50;
/** One page never holds more than this many facts. */
export const MAX_LIMIT = 100;
/** The offsets a page starts at; 0 is the first fact of the snapshot. */
const DEFAULT_CURSOR = 0;
/** The narrowing keys one fact scope may declare. */
const SCOPE_KEYS: readonly string[] = ['requestId', 'conversationId', 'investigationRef'];
/** The marker the writer leaves in place of an oversized prepared snapshot. */
const PREPARED_KEYS: readonly string[] = ['preparedRef', 'bytes'];
/** The marker the writer leaves in place of an oversized evidence value. */
const EVIDENCE_KEYS: readonly string[] = ['artifactRef', 'bytes'];

/** The public fact status of one committed call. */
export type ToolFactStatus = 'not-executed' | 'running' | 'completed' | 'failed' | 'cancelled' | 'unknown';

/** The one stored value a reference addresses. */
export type FactField = 'arguments' | 'evidence';

/** One value reference: shard-entry identity, byte length, content address. */
export type FactValueRef = { callRef: string; field: FactField; bytes: number; sha256: string };

/** The validated arguments: inline as stored, or one reference to the artifact. */
export type FactPrepared = { value: unknown } | { ref: FactValueRef };

/** One published call fact. */
export type ToolFact = {
  callRef: string;
  name: string;
  status: ToolFactStatus;
  turnId: string;
  conversationId?: string;
  investigationRef?: string;
  code?: string;
  prepared?: FactPrepared;
  evidence?: { ref: FactValueRef };
};

/** One page of the fixed snapshot; `nextCursor` starts the page after it. */
export type ToolFactPage = { untilCommit: number; items: ToolFact[]; nextCursor?: number };

/** The narrowing one fact read declares; an unusable key is refused, never ignored. */
export type FactScope = { requestId?: string; conversationId?: string; investigationRef?: string };

/** The live-dispatch slice of one caller's runtime summary. */
export type FactsRuntime = { readonly activeToolCalls?: readonly string[] };

export type ToolFactOptions = {
  scope?: FactScope;
  runtime?: FactsRuntime;
  cursor?: number;
  limit?: number;
};

/** The committed identity one call's turn resolves to, by turn id. */
type ConversationFacts = { conversationId: string; key: string };

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** A byte count: a non-negative safe integer. */
function isBytes(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

/** Project one bounded page of committed tool facts.

    `cursor` is the offset into the ordered facts of this fixed snapshot and
    `nextCursor` continues after the page, so a resumed page keeps reading the
    same commit boundary. `scope` narrows the page to one input, one
    conversation or one investigation; the investigation reference is the
    conversation record's journal key, the same identity the usage read names. */
export function toolFacts(records: ReadonlyMap<string, unknown>, commitSeq: number, options: ToolFactOptions = {}): ToolFactPage {
  const cursor = options.cursor ?? DEFAULT_CURSOR;
  const limit = options.limit ?? DEFAULT_LIMIT;
  bounds(cursor, limit);
  const scope = scopeOf(options.scope);
  const facts = factsOf(records, scope, activeCalls(options.runtime));
  const page = facts.slice(cursor, cursor + limit);
  if (cursor + limit >= facts.length) return { untilCommit: commitSeq, items: page };
  return { untilCommit: commitSeq, items: page, nextCursor: cursor + limit };
}

/** Every committed call fact in one scope, ordered by call reference. */
function factsOf(records: ReadonlyMap<string, unknown>, scope: FactScope, active: ReadonlySet<string>): ToolFact[] {
  const conversations = conversationIndex(records);
  const calls = [...loadCalls(records).values()].sort((left, right) => compare(left.callRef, right.callRef));
  const facts: ToolFact[] = [];
  for (const call of calls) {
    const conversation = conversations.get(call.turnId);
    if (!selected(call, conversation, scope)) continue;
    facts.push(factOf(call, conversation, scope, active));
  }
  return facts;
}

/** Whether one call belongs to the declared scope; an unresolvable owner never matches. */
function selected(call: CallRecord, conversation: ConversationFacts | undefined, scope: FactScope): boolean {
  if (scope.requestId !== undefined && call.requestId !== scope.requestId) return false;
  if (scope.conversationId !== undefined && conversation?.conversationId !== scope.conversationId) return false;
  if (scope.investigationRef !== undefined && conversation?.key !== scope.investigationRef) return false;
  return true;
}

/** One public fact: identity, status, bounded arguments, result reference. */
function factOf(call: CallRecord, conversation: ConversationFacts | undefined, scope: FactScope, active: ReadonlySet<string>): ToolFact {
  const fact: ToolFact = {
    callRef: call.callRef,
    name: nameOf(call),
    status: statusOf(call, active),
    turnId: turnIdOf(call),
  };
  if (conversation !== undefined) fact.conversationId = conversation.conversationId;
  if (scope.investigationRef !== undefined) fact.investigationRef = scope.investigationRef;
  if (call.error !== undefined) fact.code = errorCodeOf(call.error);
  const prepared = preparedOf(call);
  if (prepared !== undefined) fact.prepared = prepared;
  const evidence = evidenceOf(call);
  if (evidence !== undefined) fact.evidence = evidence;
  return fact;
}

/** The tool identity one committed call names. */
function nameOf(call: CallRecord): string {
  if (call.name === '') throw corrupt();
  return call.name;
}

/** The turn one committed call was issued in. */
function turnIdOf(call: CallRecord): string {
  if (call.turnId === '') throw corrupt();
  return call.turnId;
}

/** The closing reason a failed or refused call carries. */
function errorCodeOf(error: unknown): string {
  if (!isJsonObject(error) || typeof error.code !== 'string' || error.code === '') throw corrupt();
  return error.code;
}

/** The public fact status of one committed call.

    A stored `running` is only a dispatch; the fact is running while the runtime
    summary still lists it and unknown once the dispatch is gone. A stop closes
    a running call as failed with the stopping cause, which surfaces as
    `cancelled` rather than a business failure. */
function statusOf(call: CallRecord, active: ReadonlySet<string>): ToolFactStatus {
  if (call.status === 'succeeded') return 'completed';
  if (call.status === 'not-executed') return 'not-executed';
  if (call.status === 'running') return active.has(call.callRef) ? 'running' : 'unknown';
  return errorCodeOf(call.error) === 'cancelled' ? 'cancelled' : 'failed';
}

/** The validated argument snapshot: inline as stored, or one reference.

    The writer already bounded this value — inline within its own limit, a
    content-addressed marker beyond it — so the projection republishes exactly
    what was committed instead of applying a second bound. */
function preparedOf(call: CallRecord): FactPrepared | undefined {
  const value = call.prepared;
  if (value === undefined) return undefined;
  const marker = markerOf(value, PREPARED_KEYS, 'preparedRef');
  if (marker !== undefined) return { ref: valueRef(call.callRef, 'arguments', marker) };
  return { value: clone(value) };
}

/** The result reference and its shard entry; the stored value never rides along. */
function evidenceOf(call: CallRecord): { ref: FactValueRef } | undefined {
  const saved = call.evidence;
  if (saved === undefined) return undefined;
  if (!isJsonObject(saved)) throw corrupt();
  const marker = markerOf(saved, EVIDENCE_KEYS, 'artifactRef');
  if (marker !== undefined) return { ref: valueRef(call.callRef, 'evidence', marker) };
  if (Object.keys(saved).length !== 1 || !('value' in saved)) throw corrupt();
  const text = storedText(saved.value);
  return { ref: valueRef(call.callRef, 'evidence', { ref: digestOf(text), bytes: Buffer.byteLength(text, 'utf8') }) };
}

/** The stored form of one evidence value: the writer's canonical bytes. */
function storedText(value: unknown): string {
  try {
    return serialize(value);
  } catch {
    throw corrupt();
  }
}

/** Read one content-addressed marker exactly as the writer shaped it. */
function markerOf(value: unknown, keys: readonly string[], reference: string): { ref: string; bytes: number } | undefined {
  if (!isJsonObject(value)) return undefined;
  if (Object.keys(value).length !== keys.length) return undefined;
  if (!keys.every(key => key in value)) return undefined;
  const ref = value[reference];
  const bytes = value.bytes;
  if (typeof ref !== 'string' || ref === '' || !isBytes(bytes)) return undefined;
  return { ref, bytes };
}

/** One value reference; a value the shard table cannot address is damage. */
function valueRef(callRef: string, field: FactField, marker: { ref: string; bytes: number }): FactValueRef {
  if (!isBytes(marker.bytes) || marker.ref === '') throw corrupt();
  return { callRef, field, bytes: marker.bytes, sha256: marker.ref };
}

/** The conversation each committed turn belongs to, by turn id.

    A record of this kind carries its own turn id, so a call resolves its
    conversation without a request owner. The main conversation has no turn id
    of its own: its turns are the committed interactive turn records, and a
    turn claimed by two conversations is damage rather than a silent pick. */
function conversationIndex(records: ReadonlyMap<string, unknown>): ReadonlyMap<string, ConversationFacts> {
  const byTurn = new Map<string, ConversationFacts>();
  for (const [key, value] of records) {
    if (!key.startsWith(CONVERSATION_PREFIX)) continue;
    if (!isJsonObject(value)) throw corrupt();
    const { conversationId, turnId } = value;
    if (typeof conversationId !== 'string' || conversationId === '') throw corrupt();
    if (typeof turnId !== 'string' || turnId === '') throw corrupt();
    claim(byTurn, turnId, { conversationId, key });
  }
  const turns = loadTurns(records);
  if (turns.size > 0) {
    const main = mainConversation(records);
    for (const turn of turns.values()) claim(byTurn, turn.turnId, main);
  }
  return byTurn;
}

/** The main conversation of an interactive session, addressed by its journal key. */
function mainConversation(records: ReadonlyMap<string, unknown>): ConversationFacts {
  const record = records.get(CONVERSATION_KEY);
  if (!isJsonObject(record) || typeof record.conversationId !== 'string' || record.conversationId === '') throw corrupt();
  return { conversationId: record.conversationId, key: CONVERSATION_KEY };
}

/** Attribute one turn to one conversation; a disagreement is damage. */
function claim(byTurn: Map<string, ConversationFacts>, turnId: string, facts: ConversationFacts): void {
  const known = byTurn.get(turnId);
  if (known === undefined) {
    byTurn.set(turnId, facts);
    return;
  }
  if (known.conversationId !== facts.conversationId || known.key !== facts.key) throw corrupt();
}

/** Read one fact scope: exactly the declarable narrowing keys, each a real value. */
function scopeOf(scope: FactScope | undefined): FactScope {
  if (scope === undefined) return {};
  if (!isJsonObject(scope)) throw new ServiceError('invalid-input');
  const read: FactScope = {};
  for (const [key, value] of Object.entries(scope)) {
    if (!SCOPE_KEYS.includes(key) || typeof value !== 'string' || value === '') throw new ServiceError('invalid-input');
    read[key as keyof FactScope] = value;
  }
  return read;
}

/** The call refs the runtime summary lists as live dispatches. */
function activeCalls(runtime: FactsRuntime | undefined): ReadonlySet<string> {
  const value = runtime?.activeToolCalls;
  if (value === undefined) return new Set();
  if (!Array.isArray(value)) throw new ServiceError('invalid-input');
  return new Set(value);
}

/** Refuse a paging request no page could honour: both bounds are declared. */
function bounds(cursor: number, limit: number): void {
  if (!Number.isSafeInteger(cursor) || cursor < 0) throw new ServiceError('invalid-input');
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_LIMIT) throw new ServiceError('invalid-input');
}

/** Code-unit order, which the journal's ASCII record ids make the byte order. */
function compare(left: string, right: string): number {
  if (left === right) return 0;
  return left < right ? -1 : 1;
}
