/** Persisted tool call records without business-IAM source lineage. */
import {
  DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
  MAX_TOOL_OUTPUT_BYTES,
} from '../../definitions/profile.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { StoredMessagePart } from '../../llm/types.js';
import type { Change } from '../../records/change.js';
import { isUuid, newRef } from '../../util/ids.js';
import { canPersist, isJsonObject, serializedInnerJsonBytes } from '../../util/json.js';

/** Standalone fallback serialized byte bound when model `contextTokens` is unavailable. */
export const MODEL_OUTPUT_BYTES = DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES;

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
  ack?: 'queued' | 'running';
  delivered?: boolean;
  content?: string;
  terminalOrder?: number;
  originRefs?: readonly string[];
  deliveredRef?: string;
  askRequestRef?: string;
};

export type ToolScheduleView = {
  readonly batchRef: string;
  readonly ack?: 'running' | 'queued';
  readonly delivered?: boolean;
};

export type CallRecord = {
  callRef: string;
  callId?: string;
  conversationId: string;
  name: string;
  rawArguments: string;
  prepared: unknown;
  status: 'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded';
  dispatchStarted?: boolean;
  /** Replay safety persisted at admission/dispatch (`'safe'` for idempotent or system built-ins, else `'unsafe'`). */
  replay?: 'safe' | 'unsafe';
  effectUncertain?: boolean;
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
  error?: { code: string; message?: string; details?: Record<string, unknown>; effectUncertain?: boolean };
  discovery?: { requestRef: string; candidates: readonly { name: string; fingerprint: string }[] };
  backgroundOriginRefs?: readonly string[];
  turnId: string;
  requestId: string;
};

const LEGACY_BUILTIN_SYSTEM_TOOLS: ReadonlySet<string> = new Set([
  'read_artifact',
  'recall_context',
  'search_tools',
  'search_skills',
  'load_skill',
  'read_skill_resource',
  'submit_turn_output',
  'ask_user',
  'task_board',
  'background_task',
]);

/** Determine the replay safety attribute to persist on `call:<callRef>` from the tool definition at admission/dispatch. */
export function callReplayForDefinition(
  def: { readonly system?: unknown; readonly idempotent?: boolean } | undefined,
): 'safe' | 'unsafe' {
  return def !== undefined && (def.system !== undefined || def.idempotent === true) ? 'safe' : 'unsafe';
}

/** Determine whether a persisted `CallRecord` is replay-safe strictly from `call.replay`
 *  (NEVER re-reading post-restart or hot-updated host tool definitions).
 *  Legacy records omitting `call.replay` are treated conservatively as unsafe except for inherently system-defined built-ins. */
export function isCallReplaySafe(call: Pick<CallRecord, 'name' | 'replay'>): boolean {
  if (call.replay === 'safe') return true;
  if (call.replay === 'unsafe') return false;
  return (
    LEGACY_BUILTIN_SYSTEM_TOOLS.has(call.name)
    || call.name.startsWith('conversation_')
    || call.name.startsWith('task_board_')
    || call.name.startsWith('background_task_')
  );
}

/** Resolve a call's provider-assigned `callId` (preferring top-level `callId`, falling back to legacy `schedule.callId`). */
export function resolveCallId(call: CallRecord): string | undefined {
  return call.callId ?? call.schedule?.callId;
}

/** Project public `ToolScheduleView` (`delivered` included only when `true`). */
export function projectToolScheduleView(schedule: CallSchedule | undefined): ToolScheduleView | undefined {
  if (schedule === undefined || typeof schedule.batchRef !== 'string' || schedule.batchRef.length === 0) {
    return undefined;
  }
  return {
    batchRef: schedule.batchRef,
    ...(schedule.ack === undefined ? {} : { ack: schedule.ack }),
    ...(schedule.delivered === true ? { delivered: true } : {}),
  };
}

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
  if (value.callId !== undefined && (typeof value.callId !== 'string' || value.callId === '')) throw corrupt();
  if (typeof value.name !== 'string' || typeof value.rawArguments !== 'string') throw corrupt();
  if (typeof value.status !== 'string' || !CALL_STATUSES.includes(value.status)) throw corrupt();
  if (value.dispatchStarted !== undefined && typeof value.dispatchStarted !== 'boolean') throw corrupt();
  if (value.replay !== undefined && value.replay !== 'safe' && value.replay !== 'unsafe') throw corrupt();
  if (value.effectUncertain !== undefined && typeof value.effectUncertain !== 'boolean') throw corrupt();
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
  if (value.backgroundOriginRefs !== undefined) parseBackgroundOriginRefs(value.backgroundOriginRefs, callRef, value.name, value.status);
  if (value.schedule !== undefined) parseCallSchedule(value.schedule, callRef, value.name, value.status);
  const call = value as CallRecord;
  if (call.status === 'backgrounded' && (call.evidence != null || call.continuation !== undefined)
    && !isCallResultProducer(call)) throw corrupt();
  return call;
}

/** Resolve the bounded model receipt text for a non-running scheduled call
 *  (new records keep it once in `receiptContent`; legacy v6 records may carry `schedule.content`). */
export function resolveScheduledCallContent(call: CallRecord): string | undefined {
  if (call.schedule?.content !== undefined) return call.schedule.content;
  return call.status !== 'running' ? call.receiptContent : undefined;
}

export function isCallResultProducer(call: CallRecord): boolean {
  return call.status === 'succeeded'
    || (call.status === 'backgrounded'
      && (call.receiptContent !== undefined || call.schedule?.content !== undefined)
      && call.evidence != null);
}

function parseCallSchedule(value: unknown, callRef: string, name: string, status: string): void {
  if (!isJsonObject(value) || typeof value.batchRef !== 'string' || value.batchRef === ''
    || typeof value.callId !== 'string' || value.callId === '') throw corrupt();
  if (value.ack !== undefined && value.ack !== 'queued' && value.ack !== 'running') throw corrupt();
  if (value.delivered !== undefined && typeof value.delivered !== 'boolean') throw corrupt();
  if (value.content !== undefined && (status === 'running' || typeof value.content !== 'string'
    || !canPersist(value.content) || serializedInnerJsonBytes(value.content) > MAX_TOOL_OUTPUT_BYTES)) throw corrupt();
  if (value.terminalOrder !== undefined && (status === 'running' || !positiveInteger(value.terminalOrder))) throw corrupt();
  if (value.originRefs !== undefined) {
    if (name !== 'background_task' || status !== 'succeeded') throw corrupt();
    parseOriginRefs(value.originRefs, callRef, SCHEDULE_ORIGIN_REFS_MAX);
  }
  if (value.deliveredRef !== undefined && (!Array.isArray(value.originRefs) || !value.originRefs.includes(value.deliveredRef))) throw corrupt();
  if (value.askRequestRef !== undefined && (name !== 'conversation_ask' || status !== 'succeeded' || !isUuid(value.askRequestRef))) throw corrupt();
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

function parseRecallRequestRef(value: unknown, name: string): void {
  if (typeof value !== 'string' || value.length === 0 || /\s/.test(value)) throw corrupt();
  if (name !== 'recall_context') throw corrupt();
}
