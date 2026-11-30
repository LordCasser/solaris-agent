/** Persisted tool call records without business-IAM source lineage. */
import { ServiceError } from '../../errors/serviceError.js';
import type { StoredMessagePart } from '../../llm/types.js';
import type { Change } from '../../records/change.js';
import { isUuid, newRef } from '../../util/ids.js';
import { canPersist, isJsonObject } from '../../util/json.js';

/** The UTF-8 byte bound of every model-visible tool text. */
export const MODEL_OUTPUT_BYTES = 8192;

const CALL_STATUSES: readonly string[] = ['running', 'succeeded', 'failed', 'not-executed', 'backgrounded'];
const BACKGROUND_ORIGIN_REFS_MAX = 32;
const SCHEDULE_ORIGIN_REFS_MAX = 50;

export type CallEvidence =
  | { value: unknown }
  | { artifactRef: string; bytes: number };

export type ContinuationKind = 'evidence' | 'projection';

export type CallContinuation = {
  p1: string;
  kind: ContinuationKind;
  bytes: number;
  digest: string;
};

export type CallSchedule = {
  batchRef: string;
  callId: string;
  queueId?: number;
  forceSerial?: boolean;
  ack?: 'queued' | 'running';
  content?: string;
  terminalOrder?: number;
  awaitingSend?: true;
  originRefs?: readonly string[];
  deliveredRef?: string;
  askRequestRef?: string;
};

export type CallRecord = {
  callRef: string;
  conversationId: string;
  name: string;
  rawArguments: string;
  prepared: unknown;
  status: 'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded';
  dispatchStarted?: boolean;
  /** Frozen schema/metadata fingerprint copied from `FrozenRequest.toolFingerprints[name]` at `BatchAdmit`. */
  toolFingerprint?: string;
  schedule?: CallSchedule;
  evidence?: CallEvidence;
  continuation?: CallContinuation;
  producerCallRef?: string;
  recallRequestRef?: string;
  interactionId?: string;
  receiptContent?: string;
  receiptParts?: readonly StoredMessagePart[];
  receiptIsError?: boolean;
  error?: { code: string; message?: string; details?: Record<string, unknown> };
  discovery?: { requestRef: string; candidates: readonly { name: string; fingerprint: string }[] };
  skillHits?: readonly { id: string; description: string; whenToUse: string }[];
  backgroundOriginRefs?: readonly string[];
  turnId: string;
  requestId: string;
};

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

export function newCallRef(): string {
  return newRef();
}

export function callChange(record: CallRecord): Change {
  return { id: `call:${record.callRef}`, value: record };
}

export function parseCall(callRef: string, value: unknown): CallRecord {
  if (!isJsonObject(value) || value.callRef !== callRef) throw corrupt();
  if (typeof value.name !== 'string' || typeof value.rawArguments !== 'string') throw corrupt();
  if (typeof value.status !== 'string' || !CALL_STATUSES.includes(value.status)) throw corrupt();
  if (value.dispatchStarted !== undefined && typeof value.dispatchStarted !== 'boolean') throw corrupt();
  if (value.toolFingerprint !== undefined && (typeof value.toolFingerprint !== 'string' || value.toolFingerprint === '')) throw corrupt();
  if (typeof value.turnId !== 'string' || typeof value.requestId !== 'string') throw corrupt();
  if (value.conversationId !== undefined && typeof value.conversationId !== 'string') throw corrupt();
  if (value.continuation !== undefined) parseContinuation(value.continuation);
  if (value.producerCallRef !== undefined) parseProducerCallRef(value.producerCallRef, callRef, value.name, value.status);
  if (value.recallRequestRef !== undefined) parseRecallRequestRef(value.recallRequestRef, value.name);
  if (value.interactionId !== undefined && (typeof value.interactionId !== 'string' || value.interactionId === '')) throw corrupt();
  if (value.receiptContent !== undefined && typeof value.receiptContent !== 'string') throw corrupt();
  if (value.receiptParts !== undefined && !Array.isArray(value.receiptParts)) throw corrupt();
  if (value.receiptIsError !== undefined && typeof value.receiptIsError !== 'boolean') throw corrupt();
  if (value.discovery !== undefined) parseDiscovery(value.discovery, value.name, value.status);
  if (value.skillHits !== undefined) parseSkillHits(value.skillHits, value.name, value.status);
  if (value.backgroundOriginRefs !== undefined) parseBackgroundOriginRefs(value.backgroundOriginRefs, callRef, value.name, value.status);
  if (value.schedule !== undefined) parseCallSchedule(value.schedule, callRef, value.name, value.status);
  const call = value as CallRecord;
  if (call.status === 'backgrounded' && (call.evidence != null || call.continuation !== undefined)
    && !isCallResultProducer(call)) throw corrupt();
  return call;
}

export function isCallResultProducer(call: CallRecord): boolean {
  return call.status === 'succeeded' || (call.status === 'backgrounded' && call.schedule?.content !== undefined && call.evidence != null);
}

export function mayAwaitToolReceipt(callRef: string, value: unknown): boolean {
  if (!isJsonObject(value)) return false;
  if (value.schedule === undefined) return value.status === 'running';
  const record = parseCall(callRef, value);
  return record.schedule?.ack === undefined && (record.status === 'running' || record.schedule?.content !== undefined);
}

function parseCallSchedule(value: unknown, callRef: string, name: string, status: string): void {
  if (!isJsonObject(value) || typeof value.batchRef !== 'string' || value.batchRef === ''
    || typeof value.callId !== 'string' || value.callId === '') throw corrupt();
  if (value.queueId !== undefined && !positiveInteger(value.queueId)) throw corrupt();
  if (value.forceSerial !== undefined && typeof value.forceSerial !== 'boolean') throw corrupt();
  if (value.ack !== undefined && value.ack !== 'queued' && value.ack !== 'running') throw corrupt();
  if (value.content !== undefined && (status === 'running' || typeof value.content !== 'string'
    || Buffer.byteLength(value.content, 'utf8') > MODEL_OUTPUT_BYTES || !canPersist(value.content))) throw corrupt();
  if (value.terminalOrder !== undefined && (status === 'running' || !positiveInteger(value.terminalOrder))) throw corrupt();
  if (value.awaitingSend !== undefined && (status === 'running' || value.awaitingSend !== true || value.forceSerial !== true)) throw corrupt();
  if (value.originRefs !== undefined) {
    if (name !== 'background_task' || status !== 'succeeded') throw corrupt();
    parseOriginRefs(value.originRefs, callRef, SCHEDULE_ORIGIN_REFS_MAX);
  }
  if (value.deliveredRef !== undefined && (!Array.isArray(value.originRefs) || !value.originRefs.includes(value.deliveredRef))) throw corrupt();
  if (value.askRequestRef !== undefined && ((name !== 'conversation_ask' && name !== 'conversation_message') || status !== 'succeeded' || !isUuid(value.askRequestRef))) throw corrupt();
}

function positiveInteger(value: unknown): boolean {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0;
}

function parseBackgroundOriginRefs(value: unknown, callRef: string, name: string, status: string): void {
  if (name !== 'background_task' || status !== 'succeeded') throw corrupt();
  parseOriginRefs(value, callRef, BACKGROUND_ORIGIN_REFS_MAX);
}

function parseOriginRefs(value: unknown, callRef: string, limit: number): void {
  if (!Array.isArray(value) || value.length === 0 || value.length > limit
    || new Set(value).size !== value.length) throw corrupt();
  for (const ref of value) {
    if (!isUuid(ref) || ref === callRef) throw corrupt();
  }
}

const CONTINUATION_KEYS = ['p1', 'kind', 'bytes', 'digest'];

export function parseContinuation(value: unknown): CallContinuation {
  if (!isJsonObject(value) || Object.keys(value).length !== CONTINUATION_KEYS.length) throw corrupt();
  if (CONTINUATION_KEYS.some(key => !Object.hasOwn(value, key))) throw corrupt();
  if (typeof value.p1 !== 'string' || !/^p1\.[0-9a-f]{64}$/.test(value.p1)) throw corrupt();
  if (value.kind !== 'evidence' && value.kind !== 'projection') throw corrupt();
  if (typeof value.bytes !== 'number' || !Number.isSafeInteger(value.bytes) || value.bytes < 0) throw corrupt();
  if (typeof value.digest !== 'string' || !/^[0-9a-f]{64}$/.test(value.digest)) throw corrupt();
  return value as CallContinuation;
}

function parseProducerCallRef(value: unknown, callRef: string, name: string, status: string): void {
  if (typeof value !== 'string' || value.length === 0 || /\s/.test(value)) throw corrupt();
  if (value === callRef) throw corrupt();
  if (name !== 'read_artifact' || status !== 'succeeded') throw corrupt();
}

function parseDiscovery(value: unknown, name: string, status: string): void {
  if (name !== 'search_tools' || status !== 'succeeded' || !isJsonObject(value)) throw corrupt();
  const keys = Object.keys(value);
  if (keys.length !== 2 || !keys.includes('requestRef') || !keys.includes('candidates')) throw corrupt();
  if (typeof value.requestRef !== 'string' || value.requestRef.length === 0 || /\s/.test(value.requestRef)) throw corrupt();
  if (!Array.isArray(value.candidates)) throw corrupt();
  for (const item of value.candidates) {
    if (!isJsonObject(item) || Object.keys(item).length !== 2 || !Object.hasOwn(item, 'name') || !Object.hasOwn(item, 'fingerprint')) throw corrupt();
    if (typeof item.name !== 'string' || item.name.length === 0 || /\s/.test(item.name)) throw corrupt();
    if (typeof item.fingerprint !== 'string' || !/^[0-9a-f]{64}$/.test(item.fingerprint)) throw corrupt();
  }
}

function parseSkillHits(value: unknown, name: string, status: string): void {
  if (name !== 'search_skills' || status !== 'succeeded' || !Array.isArray(value)) throw corrupt();
  for (const item of value) {
    if (!isJsonObject(item) || Object.keys(item).length !== 3) throw corrupt();
    if (typeof item.id !== 'string' || item.id === '' || typeof item.description !== 'string' || typeof item.whenToUse !== 'string') throw corrupt();
  }
}

function parseRecallRequestRef(value: unknown, name: string): void {
  if (typeof value !== 'string' || value.length === 0 || /\s/.test(value)) throw corrupt();
  if (name !== 'recall_context' && name !== 'recall') throw corrupt();
}

export function loadCalls(records: ReadonlyMap<string, unknown>): Map<string, CallRecord> {
  const calls = new Map<string, CallRecord>();
  for (const [key, value] of records) {
    if (!key.startsWith('call:')) continue;
    const record = parseCall(key.slice('call:'.length), value);
    calls.set(record.callRef, record);
  }
  return calls;
}

export function countTurnCalls(records: ReadonlyMap<string, unknown>, turnId: string): number {
  let used = 0;
  for (const [id, value] of records) {
    if (id.startsWith('call:') && isJsonObject(value) && value.turnId === turnId) used += 1;
  }
  return used;
}

export function callsAlreadyClosed(records: ReadonlyMap<string, unknown>, changes: readonly Change[]): boolean {
  for (const change of changes) {
    if (!change.id.startsWith('call:')) continue;
    const committed = records.get(change.id);
    if (isJsonObject(committed) && committed.status !== 'running') return true;
  }
  return false;
}
