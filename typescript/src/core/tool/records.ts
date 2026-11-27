/** Persisted tool facts: call records, their assistant declaration and receipts. */
import { ServiceError } from '../../errors/serviceError.js';
import { isUuid, newRef } from '../../util/ids.js';
import type { ModelResult } from '../../llm/types.js';
import { canPersist, isJsonObject } from '../../util/json.js';
import { callSources } from '../../records/readSources.js';
import type { Change } from '../../storage/journal.js';
import type { ConversationMessage, ToolCallEntry } from '../conversation/conversation.js';
import { MODEL_OUTPUT_BYTES } from './projection.js';

const CALL_STATUSES: readonly string[] = ['running', 'succeeded', 'failed', 'not-executed', 'backgrounded'];
/** The most handed-off calls one control call names: the Session capacity hard cap. */
const BACKGROUND_ORIGIN_REFS_MAX = 32;
/** A scheduled control page may name up to fifty tasks. */
const SCHEDULE_ORIGIN_REFS_MAX = 50;

/** The stored evidence of one call: an inline value or an artifact reference. */
export type CallEvidence =
  | { value: unknown }
  | { artifactRef: string; bytes: number };

/** Which bytes a truncated model receipt continues from. */
export type ContinuationKind = 'evidence' | 'projection';

/** The producer link of one truncated model receipt.

    `p1` is the locator printed in the receipt. `digest` is the content
    address of the bytes it reads, which may be the original evidence file.
    Absent on every call that did not omit a suffix, including older logs. */
export type CallContinuation = {
  p1: string;
  kind: ContinuationKind;
  bytes: number;
  digest: string;
};

/** Private scheduling facts carried by every replacement of the call record. */
export type CallSchedule = {
  batchRef: string;
  callId: string;
  queueId?: number;
  forceSerial?: boolean;
  /** The immutable state reported by this call's early role:tool receipt. */
  ack?: 'queued' | 'running';
  /** The bounded, authorized model projection of the actual terminal. */
  content?: string;
  terminalOrder?: number;
  /** This terminal reached the force-serial send barrier. */
  awaitingSend?: true;
  /** Original scheduled calls whose material this successful control call read. */
  originRefs?: readonly string[];
  /** The original call whose terminal projection this single-target wait delivered. */
  deliveredRef?: string;
  /** The frozen auxiliary request of a successful conversation ask. */
  askRequestRef?: string;
};

/** One tool call's persisted dispatch facts and eventual terminal receipt.

    `running` represents an admitted coordination wait, a serial dispatch
    entered for either replay tier, or a parallel declaration.
    `dispatchStarted: false` is a declaration, pairing placeholder, or quota
    reservation that has not crossed its own linearization point — any replay
    tier. `true` is a parallel group's dispatch commit. An absent flag is a
    serial entry or an admitted wait, and keeps the older unknown-dispatch
    meaning.

    `rawArguments` is the model's original string, or its `argumentsRef`
    marker when the serialized text outgrew the inline bound; `prepared` is
    the parse snapshot, or its `preparedRef` marker under the same bound. In
    both cases the artifact beside the journal holds the only full copy.

    `backgrounded` is the one handoff receipt of a call whose work outlived its
    foreground window. The receipt is paired and the call is settled as handed
    off, while the underlying work may still be running: the call keeps its
    dispatch facts and never becomes `succeeded`. A later consumer persists the
    outcome under its own callRef, so this record carries neither `evidence`
    nor `continuation`.

    A scheduled call can stay `running` after its original receipt paired an
    early ACK. The batch owns the receipt. The call's work status, evidence
    and saved model projection can reach a terminal in a separate commit.
    A scheduled service can also save readiness evidence with its
    `backgrounded` receipt while its process still runs. */
export type CallRecord = {
  callRef: string;
  name: string;
  rawArguments: string;
  prepared: unknown;
  status: 'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded';
  /** Private S6 declaration marker: false means this call was never dispatched. */
  dispatchStarted?: boolean;
  schedule?: CallSchedule;
  evidence?: CallEvidence;
  /** Set with the work result when its model projection omitted a suffix. */
  continuation?: CallContinuation;
  /** Actual producer callRef for a succeeded `read_artifact` page; absent on older logs and non-page calls. */
  producerCallRef?: string;
  /** Frozen `purpose: 'recall'` request reference for synthesized recall calls. */
  recallRequestRef?: string;
  error?: { code: string; message?: string; details?: Record<string, unknown> };
  /** Material sources in effect at dispatch; absent only on records older than this field. */
  sources?: readonly string[];
  /** Candidate replacement committed with a successful system directory receipt.
   * Absent on older calls, failures, and business tools of the same name. */
  discovery?: { requestRef: string; candidates: readonly { name: string; fingerprint: string }[] };
  /** Metadata a system skill search delivered. Absent on older calls and on a business tool of the same name. */
  skillHits?: readonly { id: string; description: string; whenToUse: string }[];
  /** Original producers of the material a succeeded `background_task` call persisted: the handed-off
   * calls' callRefs, which are their task ids. Absent on every other record. */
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

/** The received internal result; dispatch alone supplies an adopted response reference. */
export type ToolBatchResponse = ModelResult & { responseRef?: string };

/** The assistant declaration preserves the exact adopted body beside its original calls. */
export function assistantToolCallsMessage(index: number, entries: readonly ToolCallEntry[], createdAt: string, requestId: string, turnId: string, response?: ToolBatchResponse): ConversationMessage {
  return {
    index, role: 'assistant', content: response?.responseRef !== undefined ? response.text : '',
    ...(response?.responseRef !== undefined ? { blocks: structuredClone(response.blocks), responseRef: response.responseRef } : {}),
    toolCalls: [...entries], createdAt, requestId, turnId,
  };
}

/** The paired receipt of one call: bounded text the next request carries. */
export function toolReceiptMessage(index: number, callRef: string, name: string, content: string, isError: boolean, createdAt: string, requestId: string, turnId: string): ConversationMessage {
  return { index, role: 'tool', content, callRef, name, isError, createdAt, requestId, turnId };
}

/** Parse one replayed call record; the record id must carry its own callRef. */
export function parseCall(callRef: string, value: unknown): CallRecord {
  if (!isJsonObject(value) || value.callRef !== callRef) throw corrupt();
  if (typeof value.name !== 'string' || typeof value.rawArguments !== 'string') throw corrupt();
  if (typeof value.status !== 'string' || !CALL_STATUSES.includes(value.status)) throw corrupt();
  if (value.dispatchStarted !== undefined && typeof value.dispatchStarted !== 'boolean') throw corrupt();
  if (typeof value.turnId !== 'string' || typeof value.requestId !== 'string') throw corrupt();
  // A record older than the field keeps its original meaning; a present one
  // must be the exact frozen set.
  callSources(value);
  if (value.continuation !== undefined) parseContinuation(value.continuation);
  if (value.producerCallRef !== undefined) parseProducerCallRef(value.producerCallRef, callRef, value.name, value.status);
  if (value.recallRequestRef !== undefined) parseRecallRequestRef(value.recallRequestRef, value.name);
  if (value.discovery !== undefined) parseDiscovery(value.discovery, value.name, value.status);
  if (value.skillHits !== undefined) parseSkillHits(value.skillHits, value.name, value.status);
  if (value.backgroundOriginRefs !== undefined) parseBackgroundOriginRefs(value.backgroundOriginRefs, callRef, value.name, value.status);
  if (value.schedule !== undefined) parseCallSchedule(value.schedule, callRef, value.name, value.status);
  const call = value as CallRecord;
  if (call.status === 'backgrounded' && (call.evidence != null || call.continuation !== undefined)
    && !isCallResultProducer(call)) throw corrupt();
  return call;
}

/** Ordinary success and scheduled service readiness can both own a result projection. */
export function isCallResultProducer(call: CallRecord): boolean {
  return call.status === 'succeeded' || (call.status === 'backgrounded' && call.schedule?.content !== undefined && call.evidence != null);
}

/** A saved terminal can precede its one original receipt in the async batch. */
export function mayAwaitToolReceipt(callRef: string, value: unknown): boolean {
  if (!isJsonObject(value)) return false;
  if (value.schedule === undefined) return value.status === 'running';
  const record = parseCall(callRef, value);
  return record.schedule?.ack === undefined && (record.status === 'running' || record.schedule?.content !== undefined);
}

/** Decode private facts without letting a running call own a terminal projection. */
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
  if (value.askRequestRef !== undefined && (name !== 'conversation_message' || status !== 'succeeded' || !isUuid(value.askRequestRef))) throw corrupt();
}

function positiveInteger(value: unknown): boolean {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0;
}

/** Only a succeeded `background_task` control call names original producers.

    The list is non-empty, holds at most the Session capacity, and every entry
    is another call's generated reference: a task id is the handed-off call's
    own callRef, so a duplicate or the control call itself is damage. */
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

/** A present producer link is exact. A missing one stays the old record. */
export function parseContinuation(value: unknown): CallContinuation {
  if (!isJsonObject(value) || Object.keys(value).length !== CONTINUATION_KEYS.length) throw corrupt();
  if (CONTINUATION_KEYS.some(key => !Object.hasOwn(value, key))) throw corrupt();
  if (typeof value.p1 !== 'string' || !/^p1\.[0-9a-f]{64}$/.test(value.p1)) throw corrupt();
  if (value.kind !== 'evidence' && value.kind !== 'projection') throw corrupt();
  if (typeof value.bytes !== 'number' || !Number.isSafeInteger(value.bytes) || value.bytes < 0) throw corrupt();
  if (typeof value.digest !== 'string' || !/^[0-9a-f]{64}$/.test(value.digest)) throw corrupt();
  return value as CallContinuation;
}

/** A present page producer locator must name another call on a succeeded read_artifact record. */
function parseProducerCallRef(value: unknown, callRef: string, name: string, status: string): void {
  if (typeof value !== 'string' || value.length === 0 || /\s/.test(value)) throw corrupt();
  if (value === callRef) throw corrupt();
  if (name !== 'read_artifact' || status !== 'succeeded') throw corrupt();
}

/** A present directory replacement belongs only to a succeeded system search. */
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

/** A present skill-search hit list belongs only to a succeeded system search. */
function parseSkillHits(value: unknown, name: string, status: string): void {
  if (name !== 'search_skills' || status !== 'succeeded' || !Array.isArray(value)) throw corrupt();
  for (const item of value) {
    if (!isJsonObject(item) || Object.keys(item).length !== 3) throw corrupt();
    if (typeof item.id !== 'string' || item.id === '' || typeof item.description !== 'string' || typeof item.whenToUse !== 'string') throw corrupt();
  }
}

/** A present recall synthesis request locator must name a request on a recall call record. */
function parseRecallRequestRef(value: unknown, name: string): void {
  if (typeof value !== 'string' || value.length === 0 || /\s/.test(value)) throw corrupt();
  if (name !== 'recall') throw corrupt();
}

/** Rebuild every call record from replayed records, validating each one. */
export function loadCalls(records: ReadonlyMap<string, unknown>): Map<string, CallRecord> {
  const calls = new Map<string, CallRecord>();
  for (const [key, value] of records) {
    if (!key.startsWith('call:')) continue;
    const record = parseCall(key.slice('call:'.length), value);
    calls.set(record.callRef, record);
  }
  return calls;
}

/** Count each admitted call identity once for its original conversation turn.

    The journal map already folds running/terminal replacements of one callRef.
    Every admitted position counts, including system, invalid and unstarted
    calls; other turns and descendant conversations retain their own quotas. */
export function countTurnCalls(records: ReadonlyMap<string, unknown>, turnId: string): number {
  let used = 0;
  for (const [id, value] of records) {
    if (id.startsWith('call:') && isJsonObject(value) && value.turnId === turnId) used += 1;
  }
  return used;
}

/** Whether one batch's calls were already closed by another batch.

    A stop, cancel or recovery batch may close this batch's calls while it is
    still in flight. Such a call keeps the state that batch gave it: a late
    commit must not rewrite it, and — since one batch commits atomically — must
    not duplicate its record or its receipt either. A `running` record is the
    admitted shape of a suspended coordination wait, so it does not count as
    closed. */
export function callsAlreadyClosed(records: ReadonlyMap<string, unknown>, changes: readonly Change[]): boolean {
  for (const change of changes) {
    if (!change.id.startsWith('call:')) continue;
    const committed = records.get(change.id);
    if (isJsonObject(committed) && committed.status !== 'running') return true;
  }
  return false;
}
