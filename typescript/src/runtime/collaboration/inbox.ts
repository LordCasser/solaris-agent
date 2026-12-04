/** Cross-conversation inbox queueing, host `postEvent` coalescing, synthetic draining, and same-session artifact handoff (Layer 3 & v0.5.0). */
import { ServiceError } from '../../errors/serviceError.js';
import { getBranchMetaView } from '../../records/branchMetaView.js';
import {
  inboxChange,
  inboxPrefixFor,
  type InboxMessageRecord,
  type PostEventWakeMode,
} from '../../records/conversation.js';
import {
  buildInboxDeliveryExchange,
  type SyntheticExchangeRecord,
} from '../../records/synthetic.js';
import type { Change } from '../../storage/journal.js';
import { canPersist, clone, isJsonObject } from '../../util/json.js';
import { newRef } from '../../util/ids.js';
import { now } from '../../util/time.js';
import { ARTIFACT_REF, CONTINUATION_REF } from '../tools/evidence.js';
import { isCallResultProducer, parseCall, type CallRecord } from '../tools/records.js';

const MAX_POST_EVENT_DATA_BYTES = 64 * 1024;
const VALID_WAKE_MODES: readonly PostEventWakeMode[] = ['always', 'if_active', 'never'];

export type PostEventDelivery = 'woke_idle_turn' | 'queued_active_turn' | 'queued_idle' | 'queued_paused';

export type PostEventOptions = {
  readonly source: string;
  readonly content: string;
  readonly data?: Record<string, unknown>;
  readonly artifactRefs?: readonly string[];
  readonly coalesceKey?: string;
  readonly requestId?: string;
  readonly wake?: PostEventWakeMode;
};

export type PostEventResult = {
  readonly conversationId: string;
  readonly messageId: string;
  readonly status: 'woken' | 'queued';
  readonly delivery: PostEventDelivery;
  readonly woke: boolean;
  readonly coalesced: boolean;
  readonly coalesceCount: number;
  readonly commitSeq: number;
  readonly replayed: boolean;
  readonly requestId?: string;
  readonly turnId?: string;
};

export type ValidatedPostEventInput = {
  readonly source: string;
  readonly content: string;
  readonly data?: Record<string, unknown>;
  readonly artifactRefs?: readonly string[];
  readonly coalesceKey?: string;
  readonly requestId?: string;
  readonly wake: PostEventWakeMode;
};

export function validatePostEventInput(options: unknown): ValidatedPostEventInput {
  if (!isJsonObject(options)) {
    throw new ServiceError('invalid-input', 400, { reason: 'options-must-be-object' });
  }
  if (typeof options.source !== 'string' || options.source.trim().length === 0 || !canPersist(options.source)) {
    throw new ServiceError('invalid-input', 400, { field: 'source' });
  }
  if (typeof options.content !== 'string' || options.content.trim().length === 0 || !canPersist(options.content)) {
    throw new ServiceError('invalid-input', 400, { field: 'content' });
  }
  let cleanData: Record<string, unknown> | undefined;
  if (options.data !== undefined) {
    if (!isJsonObject(options.data) || !canPersist(options.data)) {
      throw new ServiceError('invalid-input', 400, { field: 'data' });
    }
    if (Buffer.byteLength(JSON.stringify(options.data), 'utf8') > MAX_POST_EVENT_DATA_BYTES) {
      throw new ServiceError('invalid-input', 400, { field: 'data', maxBytes: MAX_POST_EVENT_DATA_BYTES });
    }
    cleanData = clone(options.data);
  }
  let cleanArtifactRefs: string[] | undefined;
  if (options.artifactRefs !== undefined) {
    if (!Array.isArray(options.artifactRefs)) {
      throw new ServiceError('invalid-input', 400, { field: 'artifactRefs' });
    }
    const trimmedRefs: string[] = [];
    for (const rawRef of options.artifactRefs) {
      if (typeof rawRef !== 'string' || !canPersist(rawRef)) {
        throw new ServiceError('invalid-input', 400, { field: 'artifactRefs' });
      }
      const trimmed = rawRef.trim();
      if (!ARTIFACT_REF.test(trimmed) && !CONTINUATION_REF.test(trimmed)) {
        throw new ServiceError('invalid-input', 400, { field: 'artifactRefs' });
      }
      trimmedRefs.push(trimmed);
    }
    cleanArtifactRefs = [...new Set(trimmedRefs)];
  }
  let cleanCoalesceKey: string | undefined;
  if (options.coalesceKey !== undefined) {
    if (typeof options.coalesceKey !== 'string' || options.coalesceKey.trim().length === 0 || !canPersist(options.coalesceKey)) {
      throw new ServiceError('invalid-input', 400, { field: 'coalesceKey' });
    }
    cleanCoalesceKey = options.coalesceKey.trim();
  }
  let cleanRequestId: string | undefined;
  if (options.requestId !== undefined) {
    if (typeof options.requestId !== 'string' || options.requestId.trim().length === 0 || !canPersist(options.requestId)) {
      throw new ServiceError('invalid-input', 400, { field: 'requestId' });
    }
    cleanRequestId = options.requestId.trim();
  }
  let wake: PostEventWakeMode = 'always';
  if (options.wake !== undefined) {
    if (typeof options.wake !== 'string' || !(VALID_WAKE_MODES as readonly string[]).includes(options.wake)) {
      throw new ServiceError('invalid-input', 400, { field: 'wake' });
    }
    wake = options.wake as PostEventWakeMode;
  }
  return {
    source: options.source.trim(),
    content: options.content,
    ...(cleanData === undefined ? {} : { data: cleanData }),
    ...(cleanArtifactRefs === undefined ? {} : { artifactRefs: cleanArtifactRefs }),
    ...(cleanCoalesceKey === undefined ? {} : { coalesceKey: cleanCoalesceKey }),
    ...(cleanRequestId === undefined ? {} : { requestId: cleanRequestId }),
    wake,
  };
}

/** Whether `conversationId` has any inbox message (queued or delivered) carrying artifact references. */
export function hasConversationInboxArtifacts(records: ReadonlyMap<string, unknown>, conversationId: string): boolean {
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('inbox', conversationId)) {
      if (slot.meta.hasArtifacts === true) return true;
    }
    return false;
  }
  const prefix = inboxPrefixFor(conversationId);
  for (const key of records.keys()) {
    if (!key.startsWith(prefix)) continue;
    const value = records.get(key);
    if (!isJsonObject(value)) continue;
    if (typeof value.artifactRef === 'string' && value.artifactRef.length > 0) return true;
    if (Array.isArray(value.artifactRefs) && value.artifactRefs.length > 0) return true;
  }
  return false;
}

/** Whether `conversationId` owns any committed call record with a persisted evidence artifact or `p1.` continuation. */
export function hasConversationPersistedArtifacts(records: ReadonlyMap<string, unknown>, conversationId: string): boolean {
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.calls(conversationId)) {
      if (slot.meta.isOwnArtifact === true) return true;
    }
    return false;
  }
  for (const key of records.keys()) {
    if (!key.startsWith('call:')) continue;
    const value = records.get(key);
    if (!isJsonObject(value)) continue;
    if (value.conversationId !== conversationId) continue;
    if (isJsonObject(value.continuation)) return true;
    if (isJsonObject(value.evidence) && typeof value.evidence.artifactRef === 'string') return true;
  }
  return false;
}

/** Load all queued inbox records addressed to `conversationId` in ascending creation order. */
export function loadQueuedInbox(records: ReadonlyMap<string, unknown>, conversationId: string): InboxMessageRecord[] {
  const queued: InboxMessageRecord[] = [];
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('inbox', conversationId)) {
      if (slot.meta.status !== 'queued') continue;
      const value = records.get(slot.meta.id);
      if (!isJsonObject(value) || value.status !== 'queued') continue;
      queued.push(value as unknown as InboxMessageRecord);
    }
    queued.sort((a, b) => a.createdAt.localeCompare(b.createdAt) || a.messageId.localeCompare(b.messageId));
    return queued;
  }
  const prefix = inboxPrefixFor(conversationId);
  for (const key of records.keys()) {
    if (!key.startsWith(prefix)) continue;
    const value = records.get(key);
    if (!isJsonObject(value) || value.status !== 'queued') continue;
    queued.push(value as unknown as InboxMessageRecord);
  }
  queued.sort((a, b) => a.createdAt.localeCompare(b.createdAt) || a.messageId.localeCompare(b.messageId));
  return queued;
}

/** Whether `conversationId` has any queued inbox record that should wake an `Idle` conversation (`wake === 'always'`). */
export function hasIdleWakeableInbox(records: ReadonlyMap<string, unknown>, conversationId: string): boolean {
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('inbox', conversationId)) {
      if (slot.meta.status === 'queued' && (slot.meta.wake === undefined || slot.meta.wake === 'always')) return true;
    }
    return false;
  }
  return loadQueuedInbox(records, conversationId).some(item => (item.wake ?? 'always') === 'always');
}

/** Whether `conversationId` has any queued inbox record that should wake active `Coalescing` / `CompletionGate` / `observe(wait=true)` (`wake !== 'never'`). */
export function hasActiveWakeableInbox(records: ReadonlyMap<string, unknown>, conversationId: string): boolean {
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('inbox', conversationId)) {
      if (slot.meta.status === 'queued' && (slot.meta.wake ?? 'always') !== 'never') return true;
    }
    return false;
  }
  return loadQueuedInbox(records, conversationId).some(item => (item.wake ?? 'always') !== 'never');
}

/** Count wakeable queued inbox messages across the session (`wake === 'always'` or default). */
export function countQueuedInbox(records: ReadonlyMap<string, unknown>): number {
  let count = 0;
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('inbox')) {
      if (slot.meta.status === 'queued' && (slot.meta.wake === undefined || slot.meta.wake === 'always')) {
        count += 1;
      }
    }
    return count;
  }
  for (const key of records.keys()) {
    if (!key.includes(':inbox:')) continue;
    const value = records.get(key);
    if (isJsonObject(value) && value.status === 'queued') {
      if (value.wake === undefined || value.wake === 'always') count += 1;
    }
  }
  return count;
}

function mergeWakeMode(a: PostEventWakeMode | undefined, b: PostEventWakeMode): PostEventWakeMode {
  const prev = a ?? 'always';
  if (prev === 'always' || b === 'always') return 'always';
  if (prev === 'if_active' || b === 'if_active') return 'if_active';
  return 'never';
}

/** Build or coalesce a host `postEvent` record in `conversationId`'s durable Inbox. */
export function prepareHostPostEvent(
  records: ReadonlyMap<string, unknown>,
  conversationId: string,
  input: ValidatedPostEventInput,
  stamp = now(),
): {
  readonly record: InboxMessageRecord;
  readonly coalesced: boolean;
  readonly coalesceCount: number;
} {
  if (input.coalesceKey !== undefined) {
    const existing = loadQueuedInbox(records, conversationId).find(item => item.coalesceKey === input.coalesceKey);
    if (existing !== undefined) {
      const nextCount = (existing.coalesceCount ?? 1) + 1;
      const mergedRefs = [...new Set([...(existing.artifactRefs ?? []), ...(input.artifactRefs ?? [])])];
      const merged: InboxMessageRecord = {
        messageId: existing.messageId,
        source: input.source,
        toConversationId: conversationId,
        content: input.content,
        ...(input.data === undefined ? {} : { data: clone(input.data) }),
        ...(mergedRefs.length === 0 ? {} : { artifactRefs: mergedRefs }),
        coalesceKey: input.coalesceKey,
        coalesceCount: nextCount,
        wake: mergeWakeMode(existing.wake, input.wake),
        status: 'queued',
        createdAt: existing.createdAt,
        updatedAt: stamp,
      };
      return { record: merged, coalesced: true, coalesceCount: nextCount };
    }
  }

  const record: InboxMessageRecord = {
    messageId: newRef(),
    source: input.source,
    toConversationId: conversationId,
    content: input.content,
    ...(input.data === undefined ? {} : { data: clone(input.data) }),
    ...(input.artifactRefs === undefined || input.artifactRefs.length === 0
      ? {}
      : { artifactRefs: [...input.artifactRefs] }),
    ...(input.coalesceKey === undefined ? {} : { coalesceKey: input.coalesceKey }),
    coalesceCount: 1,
    wake: input.wake,
    status: 'queued',
    createdAt: stamp,
  };
  return { record, coalesced: false, coalesceCount: 1 };
}

/** Build durable cancellation changes for every `status === 'queued'` inbox record of `conversationId`. */
export function cancelQueuedInboxChanges(
  records: ReadonlyMap<string, unknown>,
  conversationId: string,
  stamp = now(),
): Change[] {
  const queued = loadQueuedInbox(records, conversationId);
  return queued.map(item =>
    inboxChange({
      ...item,
      status: 'cancelled',
      cancelledAt: stamp,
    }),
  );
}

function findAnySessionProducer(records: ReadonlyMap<string, unknown>, artifactRef: string): string | undefined {
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.calls()) {
      if (slot.meta.isResultProducer !== true) continue;
      if (
        slot.meta.evidenceArtifactRef === artifactRef
        || slot.meta.p1 === artifactRef
        || slot.meta.continuationDigest === artifactRef
      ) {
        return slot.meta.callRef;
      }
    }
    return undefined;
  }
  for (const key of records.keys()) {
    if (!key.startsWith('call:')) continue;
    const value = records.get(key);
    if (!isJsonObject(value)) continue;
    const call: CallRecord = parseCall(key.slice('call:'.length), value);
    if (!isCallResultProducer(call)) continue;
    if (call.evidence && 'artifactRef' in call.evidence && call.evidence.artifactRef === artifactRef) {
      return call.callRef;
    }
    if (call.continuation !== undefined && (call.continuation.p1 === artifactRef || call.continuation.digest === artifactRef)) {
      return call.callRef;
    }
  }
  return undefined;
}

function hasCommittedMessageImageRef(records: ReadonlyMap<string, unknown>, artifactRef: string): boolean {
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.allMessages()) {
      if (slot.meta.imageArtifactRefs?.includes(artifactRef)) return true;
    }
    return false;
  }
  for (const key of records.keys()) {
    if (!key.startsWith('conv:') || !key.includes(':msg:')) continue;
    const value = records.get(key);
    if (!isJsonObject(value) || !Array.isArray(value.parts)) continue;
    for (const part of value.parts) {
      if (!isJsonObject(part) || part.type !== 'image') continue;
      if (part.artifactRef === artifactRef) {
        return true;
      }
    }
  }
  return false;
}

/** Stage 2 commit-lock reachability check for host `postEvent.artifactRefs`:
 *  every `ref` MUST exist on the active branch (`records`) as either a committed tool call result producer
 *  or a committed message image part; otherwise fails atomically with `404 artifact-not-found`. */
export function assertSessionArtifactRefsReachable(
  records: ReadonlyMap<string, unknown>,
  artifactRefs: readonly string[] | undefined,
): void {
  if (artifactRefs === undefined || artifactRefs.length === 0) return;
  for (const ref of artifactRefs) {
    if (findAnySessionProducer(records, ref) !== undefined) continue;
    if (hasCommittedMessageImageRef(records, ref)) continue;
    throw new ServiceError('artifact-not-found', 404, { artifactRef: ref });
  }
}

/** Resolve and validate an `artifactRef` handed off via `conversation_send` or `postEvent` in the same session.
 *  Enforces sender reachability: `senderConversationId` may hand off an artifact ONLY if it
 *  produced the artifact itself OR legitimately received it via an earlier inbox delivery. */
export function resolveSessionArtifactProducer(
  records: ReadonlyMap<string, unknown>,
  artifactRef: string,
  senderConversationId: string,
): string {
  if (!ARTIFACT_REF.test(artifactRef) && !CONTINUATION_REF.test(artifactRef)) {
    throw new ServiceError('artifact-not-found', 404, { artifactRef });
  }
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    // 1. Direct producer lookup owned by `senderConversationId` (zero preads).
    for (const slot of metaView.calls(senderConversationId)) {
      if (slot.meta.isResultProducer !== true) continue;
      if (
        slot.meta.evidenceArtifactRef === artifactRef
        || slot.meta.p1 === artifactRef
        || slot.meta.continuationDigest === artifactRef
      ) {
        return slot.meta.callRef;
      }
    }
    // 2. Multi-hop / host-posted handoff: only pread delivered inbox entries that carry artifacts.
    for (const slot of metaView.lifecycleByKind('inbox', senderConversationId)) {
      if (slot.meta.status !== 'delivered' || slot.meta.hasArtifacts !== true) continue;
      const value = records.get(slot.meta.id);
      if (!isJsonObject(value) || value.status !== 'delivered') continue;
      if (value.artifactRef === artifactRef && typeof value.producerCallRef === 'string' && value.producerCallRef !== '') {
        return value.producerCallRef;
      }
      if (Array.isArray(value.artifactRefs) && value.artifactRefs.includes(artifactRef)) {
        const producer = findAnySessionProducer(records, artifactRef);
        if (producer !== undefined) return producer;
      }
    }
    throw new ServiceError('artifact-not-found', 404, { artifactRef });
  }
  // 1. Direct producer lookup owned by `senderConversationId`.
  for (const key of records.keys()) {
    if (!key.startsWith('call:')) continue;
    const value = records.get(key);
    if (!isJsonObject(value)) continue;
    const call: CallRecord = parseCall(key.slice('call:'.length), value);
    if (call.conversationId !== senderConversationId || !isCallResultProducer(call)) continue;
    if (call.evidence && 'artifactRef' in call.evidence && call.evidence.artifactRef === artifactRef) {
      return call.callRef;
    }
    if (call.continuation !== undefined && (call.continuation.p1 === artifactRef || call.continuation.digest === artifactRef)) {
      return call.callRef;
    }
  }
  // 2. Multi-hop / host-posted handoff: previously delivered to `senderConversationId` via inbox.
  const senderInboxPrefix = inboxPrefixFor(senderConversationId);
  for (const key of records.keys()) {
    if (!key.startsWith(senderInboxPrefix)) continue;
    const value = records.get(key);
    if (!isJsonObject(value) || value.status !== 'delivered') continue;
    if (value.artifactRef === artifactRef && typeof value.producerCallRef === 'string' && value.producerCallRef !== '') {
      return value.producerCallRef;
    }
    if (Array.isArray(value.artifactRefs) && value.artifactRefs.includes(artifactRef)) {
      const producer = findAnySessionProducer(records, artifactRef);
      if (producer !== undefined) return producer;
    }
  }
  throw new ServiceError('artifact-not-found', 404, { artifactRef });
}

/** Build a newly queued inbox record for `conversation_send`. */
export function createInboxMessage(params: {
  readonly fromConversationId: string;
  readonly toConversationId: string;
  readonly senderCallRef: string;
  readonly content: string;
  readonly wake?: PostEventWakeMode;
  readonly artifactRef?: string;
  readonly producerCallRef?: string;
}): InboxMessageRecord {
  return {
    messageId: newRef(),
    fromConversationId: params.fromConversationId,
    toConversationId: params.toConversationId,
    senderCallRef: params.senderCallRef,
    content: params.content,
    ...(params.wake === undefined ? {} : { wake: params.wake }),
    ...(params.artifactRef === undefined ? {} : { artifactRef: params.artifactRef }),
    ...(params.producerCallRef === undefined ? {} : { producerCallRef: params.producerCallRef }),
    status: 'queued',
    createdAt: now(),
  };
}

/** Drain queued inbox messages into `conversation_inbox_delivery` synthetic exchanges + delivered status updates. */
export function drainInboxToSynthetic(
  queued: readonly InboxMessageRecord[],
  deliveredAt = now(),
): { readonly exchanges: SyntheticExchangeRecord[]; readonly changes: Change[] } {
  const exchanges: SyntheticExchangeRecord[] = [];
  const changes: Change[] = [];
  for (const item of queued) {
    exchanges.push(
      buildInboxDeliveryExchange({
        messageId: item.messageId,
        ...(item.fromConversationId === undefined ? {} : { fromConversationId: item.fromConversationId }),
        ...(item.source === undefined ? {} : { source: item.source }),
        content: item.content,
        ...(item.data === undefined ? {} : { data: clone(item.data) }),
        ...(item.artifactRef === undefined ? {} : { artifactRef: item.artifactRef }),
        ...(item.artifactRefs === undefined ? {} : { artifactRefs: [...item.artifactRefs] }),
        ...(item.coalesceKey === undefined ? {} : { coalesceKey: item.coalesceKey }),
        ...(item.coalesceCount === undefined ? {} : { coalesceCount: item.coalesceCount }),
        createdAt: deliveredAt,
      }),
    );
    changes.push(
      inboxChange({
        ...item,
        status: 'delivered',
        deliveredAt,
      }),
    );
  }
  return { exchanges, changes };
}
