/** Persisted tool facts: call records, their assistant declaration and receipts. */
import { ServiceError } from '../../errors/serviceError.js';
import { newRef } from '../../util/ids.js';
import { isJsonObject } from '../../util/json.js';
import type { Change } from '../../storage/journal.js';
import type { ConversationMessage, ToolCallEntry } from '../conversation/conversation.js';
import { messageChange } from '../conversation/conversation.js';

const CALL_STATUSES: readonly string[] = ['running', 'succeeded', 'failed', 'not-executed'];

/** The stored evidence of one call: an inline value or an artifact reference. */
export type CallEvidence =
  | { value: unknown }
  | { artifactRef: string; bytes: number };

/** One tool call's persisted terminal facts; written once, with its receipt.

    `running` is the admitted state of one coordination wait: the record
    persists before the call suspends and is replaced by its terminal when
    the wait returns.

    `rawArguments` is the model's original string, or its `argumentsRef`
    marker when the serialized text outgrew the inline bound; `prepared` is
    the parse snapshot, or its `preparedRef` marker under the same bound. In
    both cases the artifact beside the journal holds the only full copy. */
export type CallRecord = {
  callRef: string;
  name: string;
  rawArguments: string;
  prepared: unknown;
  status: 'running' | 'succeeded' | 'failed' | 'not-executed';
  evidence?: CallEvidence;
  error?: { code: string; message?: string; details?: Record<string, unknown> };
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

/** The assistant message that carries the model's original tool calls. */
export function assistantToolCallsMessage(index: number, entries: readonly ToolCallEntry[], createdAt: string, requestId: string, turnId: string): ConversationMessage {
  return { index, role: 'assistant', content: '', toolCalls: [...entries], createdAt, requestId, turnId };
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
  if (typeof value.turnId !== 'string' || typeof value.requestId !== 'string') throw corrupt();
  return value as CallRecord;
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
