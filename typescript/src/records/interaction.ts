/** Persistent HITL interaction records for the non-destructive pending-reply queue (Layer 5). */
import { ServiceError } from '../errors/serviceError.js';
import type { Change } from '../storage/journal.js';
import { isJsonObject } from '../util/json.js';

export const INTERACTION_PREFIX = 'interaction:';

export type InteractionKind = 'ask_user' | 'tool_approval';

export type InteractionStatus = 'pending' | 'resolved' | 'expired' | 'cancelled';

export type InteractionTimeoutBehavior = 'return_timeout_notice' | 'fail_tool' | 'deny_and_fail';

export type InteractionRecord = {
  readonly interactionId: string;
  readonly sessionId: string;
  readonly conversationId: string;
  readonly turnId: string;
  readonly callRef: string;
  readonly kind: InteractionKind;
  readonly payload: Readonly<Record<string, unknown>>;
  readonly createdAt: string;
  readonly expiresAt: string;
  readonly timeoutBehavior: InteractionTimeoutBehavior;
  readonly status: InteractionStatus;
  readonly resolution?: Readonly<Record<string, unknown>>;
  readonly settledAt?: string;
  readonly cancelReason?: string;
};

const KINDS: readonly InteractionKind[] = ['ask_user', 'tool_approval'];
const STATUSES: readonly InteractionStatus[] = ['pending', 'resolved', 'expired', 'cancelled'];
const TIMEOUT_BEHAVIORS: readonly InteractionTimeoutBehavior[] = ['return_timeout_notice', 'fail_tool', 'deny_and_fail'];

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

export function interactionKey(interactionId: string): string {
  return `${INTERACTION_PREFIX}${interactionId}`;
}

export function interactionChange(record: InteractionRecord): Change {
  return { id: interactionKey(record.interactionId), value: record };
}

export function isTerminalInteraction(status: InteractionStatus): boolean {
  return status !== 'pending';
}

export function parseInteraction(interactionId: string, value: unknown): InteractionRecord {
  if (!isJsonObject(value) || value.interactionId !== interactionId) throw corrupt();
  if (typeof value.sessionId !== 'string' || value.sessionId === '') throw corrupt();
  if (typeof value.conversationId !== 'string' || value.conversationId === '') throw corrupt();
  if (typeof value.turnId !== 'string' || value.turnId === '') throw corrupt();
  if (typeof value.callRef !== 'string' || value.callRef === '') throw corrupt();
  if (typeof value.kind !== 'string' || !(KINDS as readonly string[]).includes(value.kind)) throw corrupt();
  if (!isJsonObject(value.payload)) throw corrupt();
  if (typeof value.createdAt !== 'string' || value.createdAt === '') throw corrupt();
  if (typeof value.expiresAt !== 'string' || value.expiresAt === '') throw corrupt();
  if (typeof value.timeoutBehavior !== 'string' || !(TIMEOUT_BEHAVIORS as readonly string[]).includes(value.timeoutBehavior)) {
    throw corrupt();
  }
  if (typeof value.status !== 'string' || !(STATUSES as readonly string[]).includes(value.status)) throw corrupt();
  if (value.resolution !== undefined && !isJsonObject(value.resolution)) throw corrupt();
  if (value.settledAt !== undefined && typeof value.settledAt !== 'string') throw corrupt();
  if (value.cancelReason !== undefined && typeof value.cancelReason !== 'string') throw corrupt();
  return value as unknown as InteractionRecord;
}

export function loadInteractions(records: ReadonlyMap<string, unknown>): Map<string, InteractionRecord> {
  const out = new Map<string, InteractionRecord>();
  for (const [key, value] of records) {
    if (!key.startsWith(INTERACTION_PREFIX)) continue;
    const id = key.slice(INTERACTION_PREFIX.length);
    out.set(id, parseInteraction(id, value));
  }
  return out;
}
