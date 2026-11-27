/** Pure bounded facts on one caller-fixed path. Scope ownership is interpreted
 * from original inputs, frozen request owners and parent edges; Session owns
 * path selection, current read authorization and public cursor/page budgets. */

import { digestOf, serialize } from '../tool/evidence.js';
import { parseCall, type CallRecord } from '../tool/records.js';
import { ServiceError } from '../../errors/serviceError.js';
import { clone, isJsonObject } from '../../util/json.js';
import { factScope, selectFactCalls } from './factScope.js';
import type { FactScope, ScopedFactCall } from './factScope.js';
export type { FactScope } from './factScope.js';

/** One page holds this many facts unless the caller asks for fewer. */
export const DEFAULT_LIMIT = 50;
/** One page never holds more than this many facts. */
export const MAX_LIMIT = 100;
/** The offsets a page starts at; 0 is the first fact of the snapshot. */
const DEFAULT_CURSOR = 0;
const INLINE_ARGUMENT_BYTES = 8192;
/** The marker the writer leaves in place of an oversized prepared snapshot. */
const PREPARED_KEYS: readonly string[] = ['preparedRef', 'bytes'];
/** The marker the writer leaves in place of an oversized evidence value. */
const EVIDENCE_KEYS: readonly string[] = ['artifactRef', 'bytes'];

/** The public fact status of one committed call.

    `backgrounded` reports a handoff while the underlying work may still be
    running. A scheduled service can also supply its saved readiness value. */
export type ToolFactStatus = 'not-executed' | 'running' | 'completed' | 'failed' | 'cancelled' | 'unknown' | 'backgrounded';

/** The one stored value a reference addresses. */
export type FactField = 'arguments' | 'evidence';

/** One value reference: shard-entry identity, byte length, content address. */
export type FactValueRef = { callRef: string; field: FactField; bytes: number; sha256: string };

/** The validated arguments: inline as stored, or one reference to the artifact. */
export type FactPrepared = { value: unknown } | { ref: FactValueRef };

/** The saved fields the shared call rules interpret; every other field stays unread.

    `unknown` keeps a persisted value unvalidated until the rule that owns it
    interprets it, so a caller can defer damage to the item it reaches instead of
    rejecting the whole snapshot. */
export type CallFields = {
  callRef: string;
  name?: unknown;
  turnId?: unknown;
  status?: unknown;
  dispatchStarted?: unknown;
  schedule?: unknown;
  evidence?: unknown;
  error?: unknown;
};

/** One call beside the real conversation its own messages live in. */
export type PairCall = { readonly call: CallFields; readonly conversationId: string };

/** One published call fact. */
export type ToolFact = {
  callRef: string;
  name: string;
  status: ToolFactStatus;
  turnId: string;
  conversationId: string;
  investigationRef?: string;
  code?: string;
  /** The saved diagnostic. Absent when the call stored none or only `{}`. */
  details?: Record<string, unknown>;
  prepared?: FactPrepared;
  evidence?: { ref: FactValueRef };
};

/** One page of the fixed snapshot; `nextCursor` starts the page after it. */
export type ToolFactPage = { untilCommit: number; items: ToolFact[]; nextCursor: number | null };

/** The live-dispatch slice of one caller's runtime summary. */
export type FactsRuntime = { readonly activeToolCalls?: readonly string[] };

export type ToolFactOptions = {
  scope: FactScope;
  runtime?: FactsRuntime;
  cursor?: number;
  limit?: number;
  forceRefs?: boolean;
};

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** A byte count: a non-negative safe integer. */
function isBytes(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0;
}

/** Offset pagination over original call identities ordered by UTF-8 bytes. */
export function toolFacts(records: ReadonlyMap<string, unknown>, commitSeq: number, options: ToolFactOptions): ToolFactPage {
  if (!isJsonObject(options)) throw new ServiceError('invalid-fact-scope', 400);
  const scope = factScope(options.scope);
  const cursor = options.cursor === undefined ? DEFAULT_CURSOR : options.cursor;
  const limit = options.limit === undefined ? DEFAULT_LIMIT : options.limit;
  bounds(cursor, limit);
  if (options.forceRefs !== undefined && typeof options.forceRefs !== 'boolean') throw new ServiceError('invalid-fact-range', 400);
  const active = activeCalls(options.runtime);
  const calls = selectFactCalls(records, scope);
  const completed = pairedCalls(records, calls);
  const page = calls.slice(cursor, cursor + limit).map(entry => factOf(entry, scope, active, completed, options.forceRefs === true));
  return { untilCommit: commitSeq, items: page, nextCursor: cursor + page.length < calls.length ? cursor + page.length : null };
}

/** One public fact: original identity, conservative status and bounded values. */
function factOf(entry: ScopedFactCall, scope: FactScope, active: ReadonlySet<string>, completed: ReadonlySet<string>, forceRefs: boolean): ToolFact {
  const { call, conversationId } = entry;
  const fact: ToolFact = {
    callRef: call.callRef,
    name: nameOf(call),
    status: statusOf(call, active, completed),
    turnId: turnIdOf(call),
    conversationId,
  };
  if (scope.investigationRef !== undefined) fact.investigationRef = scope.investigationRef;
  if (call.error !== undefined) {
    fact.code = errorCodeOf(call.error);
    const details = errorDetailsOf(call.error);
    if (details !== undefined) fact.details = details;
  }
  const prepared = preparedOf(call, forceRefs);
  if (prepared !== undefined) fact.prepared = prepared;
  const evidence = evidenceOf(call);
  if (evidence !== undefined) fact.evidence = evidence;
  return fact;
}

/** The tool identity one committed call names. */
export function nameOf(call: CallFields): string {
  if (typeof call.name !== 'string' || call.name === '') throw corrupt();
  return call.name;
}

/** The turn one committed call was issued in. */
export function turnIdOf(call: CallFields): string {
  if (typeof call.turnId !== 'string' || call.turnId === '') throw corrupt();
  return call.turnId;
}

/** The closing reason a failed or refused call carries. */
function errorCodeOf(error: unknown): string {
  if (!isJsonObject(error) || typeof error.code !== 'string' || error.code === '') throw corrupt();
  return error.code;
}

/** Copy a saved diagnostic object; omit it when the call has none.

    A present non-object is a damaged record. An empty object is not a
    diagnostic and is left off the fact, matching a call that never stored one. */
function errorDetailsOf(error: unknown): Record<string, unknown> | undefined {
  if (!isJsonObject(error) || !('details' in error)) return undefined;
  const details = error.details;
  if (details === undefined || details === null) return undefined;
  if (!isJsonObject(details)) throw corrupt();
  if (Object.keys(details).length === 0) return undefined;
  return clone(details);
}

/** Persistent state never turns evidence or a stale runtime ref into success.

    A handoff stays a handoff whatever the runtime lists: live dispatch behind
    it is not a success, and neither is a receipt another call received. */
export function statusOf(call: CallFields, active: ReadonlySet<string>, completed: ReadonlySet<string>): ToolFactStatus {
  if (call.status === 'succeeded') return evidencePresent(call) && completed.has(call.callRef) ? 'completed' : 'unknown';
  if (call.status === 'not-executed') return 'not-executed';
  if (call.status === 'backgrounded') return 'backgrounded';
  if (call.status === 'running') return call.dispatchStarted === false ? 'not-executed' : active.has(call.callRef) ? 'running' : 'unknown';
  const code = errorCodeOf(call.error);
  return code === 'cancelled' ? 'cancelled' : code === 'result-unknown' || code === 'stop-unknown' ? 'unknown' : 'failed';
}

/** Whether one call saved evidence, checked only in its container shape.

    The body is never serialized or traversed: a projection that publishes no
    value must not read one, and only a legal container can support success. */
export function evidencePresent(call: CallFields): boolean {
  const saved = call.evidence;
  if (saved === undefined || saved === null) return false;
  if (!isJsonObject(saved)) throw corrupt();
  if (markerOf(saved, EVIDENCE_KEYS, 'artifactRef') !== undefined) return true;
  if (Object.keys(saved).length !== 1 || !('value' in saved)) throw corrupt();
  return true;
}

/** The writer's canonical JSON, bounded again for the fact-page contract. */
function preparedOf(call: CallRecord, forceRefs: boolean): FactPrepared | undefined {
  const value = call.prepared;
  if (value === undefined || value === null) return undefined;
  const marker = markerOf(value, PREPARED_KEYS, 'preparedRef');
  if (marker !== undefined) return { ref: valueRef(call.callRef, 'arguments', marker) };
  const text = storedText(value);
  const bytes = Buffer.byteLength(text, 'utf8');
  if (forceRefs || bytes > INLINE_ARGUMENT_BYTES) return { ref: valueRef(call.callRef, 'arguments', { ref: digestOf(text), bytes }) };
  return { value: JSON.parse(text) as unknown };
}

/** The result reference and its shard entry; the stored value never rides along. */
function evidenceOf(call: CallRecord): { ref: FactValueRef } | undefined {
  const saved = call.evidence;
  if (saved === undefined || saved === null) return undefined;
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
  if (!isJsonObject(value) || !(reference in value)) return undefined;
  if (Reflect.ownKeys(value).length !== keys.length || !keys.every(key => key in value)) throw corrupt();
  const ref = value[reference];
  const bytes = value.bytes;
  if (typeof ref !== 'string' || !/^[0-9a-f]{64}$/.test(ref) || !isBytes(bytes)) throw corrupt();
  return { ref, bytes };
}

/** One value reference; a value the shard table cannot address is damage. */
function valueRef(callRef: string, field: FactField, marker: { ref: string; bytes: number }): FactValueRef {
  if (!isBytes(marker.bytes) || marker.ref === '') throw corrupt();
  return { callRef, field, bytes: marker.bytes, sha256: marker.ref };
}

/** Success requires the original declaration and later pairing. A scheduled
 * ACK counts as pairing only alongside the independently saved terminal
 * projection. Each call is checked in its own conversation and snapshot. */
export function pairedCalls(records: ReadonlyMap<string, unknown>, calls: readonly PairCall[]): ReadonlySet<string> {
  const selected = new Map(calls.map(entry => [entry.call.callRef, entry]));
  const declared = new Map<string, number>();
  const received = new Set<string>();
  const completed = new Set<string>();
  const messages = [...records].filter(([id]) => id.startsWith('message:'));
  const histories = calls.map(entry => ({ turnId: entry.call.turnId,
    prefix: entry.conversationId === 'main' ? 'message:' : `message:${entry.conversationId}:` }));
  messages.sort(([left], [right]) => Number(left.slice(left.lastIndexOf(':') + 1)) - Number(right.slice(right.lastIndexOf(':') + 1)));
  for (const [id, value] of messages) {
    if (!isJsonObject(value)) throw corrupt();
    const inScope = histories.some(history => history.turnId === value.turnId && id === `${history.prefix}${value.index}`);
    const entries = value.role === 'assistant' ? value.toolCalls : undefined;
    if (entries !== undefined) {
      if (!Array.isArray(entries)) throw corrupt();
      for (const declaration of entries) {
        if (!isJsonObject(declaration)) throw corrupt();
        const entry = selected.get(declaration.callRef as string);
        if (entry === undefined) {
          if (inScope) throw corrupt();
          continue;
        }
        checkMessageIdentity(id, value, entry);
        if (declaration.name !== entry.call.name || declared.has(entry.call.callRef)) throw corrupt();
        declared.set(entry.call.callRef, value.index as number);
      }
    }
    if (value.role !== 'tool') continue;
    const entry = selected.get(value.callRef as string);
    if (entry === undefined) {
      if (inScope) throw corrupt();
      continue;
    }
    checkMessageIdentity(id, value, entry);
    const prior = declared.get(entry.call.callRef);
    if (value.name !== entry.call.name || typeof value.isError !== 'boolean' || received.has(entry.call.callRef)) throw corrupt();
    received.add(entry.call.callRef);
    // An isolated receipt is not evidence of an original assistant decision.
    if (prior === undefined) continue;
    if (prior >= (value.index as number)) throw corrupt();
    if (value.isError) continue;
    const schedule = entry.call.schedule === undefined ? undefined : parseCall(entry.call.callRef, entry.call).schedule;
    if (schedule === undefined || (schedule.content !== undefined && (schedule.ack !== undefined || value.content === schedule.content))) {
      completed.add(entry.call.callRef);
    }
  }
  return completed;
}

function checkMessageIdentity(id: string, message: Record<string, unknown>, entry: PairCall): void {
  const prefix = entry.conversationId === 'main' ? 'message:' : `message:${entry.conversationId}:`;
  if (!Number.isSafeInteger(message.index) || (message.index as number) < 0
    || id !== `${prefix}${message.index}` || message.turnId !== entry.call.turnId) throw corrupt();
}

/** The call refs the runtime summary lists as live dispatches. */
export function activeCalls(runtime: FactsRuntime | undefined): ReadonlySet<string> {
  if (runtime === undefined) return new Set();
  if (!isJsonObject(runtime)) throw new ServiceError('invalid-input');
  const value = runtime.activeToolCalls;
  if (value === undefined) return new Set();
  if (!Array.isArray(value) || value.some(ref => typeof ref !== 'string' || ref === '')) throw new ServiceError('invalid-input');
  return new Set(value);
}

/** Refuse a paging request no page could honour. */
function bounds(cursor: number, limit: number): void {
  if (!Number.isSafeInteger(cursor) || cursor < 0) throw new ServiceError('invalid-fact-range', 400);
  if (!Number.isSafeInteger(limit) || limit < 1 || limit > MAX_LIMIT) throw new ServiceError('invalid-fact-range', 400);
}
