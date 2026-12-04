/** Orthogonal persistent records for Session metadata, Conversations, messages, turns, inbox, and compaction views. */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import { isReasoningEffort } from '../definitions/configOptions.js';
import type { RetentionPolicy } from '../definitions/profile.js';
import {
  DEFAULT_TOOL_GROUP,
  isValidGroupPattern,
  RESERVED_TOOL_NAMES,
  TOOL_GROUP,
  TOOL_NAME,
} from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import { canPersist, clone, isJsonObject } from '../util/json.js';
import { getBranchMetaView } from './branchMetaView.js';
import type { Change } from './change.js';
import type { StoredMessage, StoredToolCallEntry } from './message.js';
import { parseSyntheticExchange, type SyntheticExchangeRecord } from './synthetic.js';

export type { StoredMessage, StoredToolCallEntry };

export const SESSION_SCHEMA_VERSION = 6;
export const MAX_CONVERSATION_METADATA_BYTES = 16 * 1024;
export const SESSION_META_KEY = 'session:meta';
export const SESSION_OVERRIDES_KEY = 'session:overrides';
export const ROOT_CONVERSATION_ID = 'main';
export const CONVERSATION_PREFIX = 'conversation:';
export const CONV_PREFIX = 'conv:';
export const SIDEBAND_PREFIX = 'sideband:';

/** Neutral conversation-level tool pool persisted in `ConversationRecord.toolPool` (Schema v6). */
export type ConversationToolPool =
  | { readonly mode: 'locked'; readonly tools: readonly string[] }
  | {
      readonly mode: 'dynamic';
      readonly allowedTools?: readonly string[];
      readonly allowedGroups?: readonly string[];
    };

/** Three-state override entry for `session.setOverrides`. */
export type ToolOverrideState = 'disabled' | 'enabled' | 'inherit';

/** Patch passed to `session.setOverrides(patch, { scope })`. */
export type SessionOverridesPatch = {
  readonly toolGroups?: Readonly<Record<string, ToolOverrideState>>;
  readonly tools?: Readonly<Record<string, ToolOverrideState>>;
};

/** Materialized override map for one layer (`memory` or `session`). */
export type SessionOverridesLayer = {
  readonly toolGroups: Readonly<Record<string, 'disabled' | 'enabled'>>;
  readonly tools: Readonly<Record<string, 'disabled' | 'enabled'>>;
};

/** Durable `session:overrides` branch record persisted by `scope: 'session'`. */
export type SessionOverridesRecord = {
  readonly toolGroups: Readonly<Record<string, 'disabled' | 'enabled'>>;
  readonly tools: Readonly<Record<string, 'disabled' | 'enabled'>>;
  readonly updatedAt: string;
};

/** Public read-only view returned by `session.overrides()` and `session.setOverrides(...)`. */
export type SessionOverridesView = {
  readonly rev: number;
  readonly memory: SessionOverridesLayer;
  readonly session: SessionOverridesLayer;
  readonly effective: SessionOverridesLayer;
};

export type ConversationLifecycle = 'idle' | 'active' | 'paused' | 'closed';

export type PauseReason = 'user_interrupt' | 'quota_paused' | 'host_pause';

export type ReActPhase =
  | 'Idle'
  | 'BoundaryCommit'
  | 'BlockingCompact'
  | 'Sampling'
  | 'BatchAdmit'
  | 'Coalescing'
  | 'SuspendedWait'
  | 'PairReceipts'
  | 'CompletionGate'
  | 'Paused'
  | 'Closed';

export type SessionMetaRecord = {
  readonly sessionId: string;
  readonly schemaVersion: number;
  readonly rootConversationId: string;
  readonly foregroundConversationId: string;
  readonly metadata?: Record<string, unknown>;
  readonly maxSessionTokens?: number | null;
  readonly workspaceInstructions?: string;
  readonly createdAt: string;
  readonly updatedAt?: string;
};

export type ActiveBinding = {
  readonly model: string;
  readonly effort?: ReasoningEffort | null;
  readonly maxOutputTokens?: number | null;
  readonly instructionPreset?: string;
  readonly settlePreset?: string | null;
  readonly tools?: readonly string[];
  readonly allowAskUser: boolean;
  readonly loadedSkills: readonly string[];
  readonly turnDurationMs?: number;
};

export type ConversationCreator =
  | { readonly kind: 'host' }
  | { readonly kind: 'delegation'; readonly callerId: string; readonly turnId: string; readonly callRef: string };

export type ConversationRecord = {
  readonly conversationId: string;
  readonly parentId: string | null;
  readonly depth: number;
  readonly remainingDepth: number;
  readonly maxDepthCeiling: number;
  readonly profileKey: string;
  readonly createdBy: ConversationCreator;
  readonly toolPool: ConversationToolPool;
  readonly retention: RetentionPolicy;
  readonly activeBinding: ActiveBinding;
  readonly lifecycle: ConversationLifecycle;
  readonly pauseReason?: PauseReason;
  readonly pauseNote?: string;
  readonly activeTurnId: string | null;
  readonly activeBranchId: string;
  readonly messageCount: number;
  readonly stagedBackfills: readonly SyntheticExchangeRecord[];
  readonly metadata?: Record<string, unknown>;
  readonly meta?: Readonly<Record<string, Readonly<Record<string, unknown>>>>;
  readonly createdAt: string;
  readonly closedAt?: string;
};

export type TurnRecord = {
  readonly turnId: string;
  readonly conversationId: string;
  readonly requestId: string;
  readonly branchId: string;
  readonly status: 'running' | 'completed' | 'failed' | 'cancelled';
  readonly output?: unknown;
  readonly outputKind?: 'reply' | 'contract';
  readonly responseRef?: string;
  readonly error?: { readonly code: string; readonly details?: Record<string, unknown> };
  readonly startedAt: string;
  readonly finishedAt?: string;
};

export type PostEventWakeMode = 'always' | 'if_active' | 'never';

export type InboxMessageRecord = {
  readonly messageId: string;
  readonly fromConversationId?: string;
  readonly source?: string;
  readonly toConversationId: string;
  readonly senderCallRef?: string;
  readonly content: string;
  readonly data?: Record<string, unknown>;
  readonly artifactRef?: string;
  readonly artifactRefs?: readonly string[];
  readonly producerCallRef?: string;
  readonly coalesceKey?: string;
  readonly coalesceCount?: number;
  readonly wake?: PostEventWakeMode;
  readonly status: 'queued' | 'delivered' | 'cancelled';
  readonly createdAt: string;
  readonly updatedAt?: string;
  readonly deliveredAt?: string;
  readonly cancelledAt?: string;
};

/** Exact physical message index range of one immutable ContextUnit preserved inside a CompactionView. */
export type CompactionUnitRange = {
  readonly unitId: string;
  readonly startMsgIndex: number;
  readonly endMsgIndex: number;
};

export type CompactionViewEntry =
  | {
      readonly action: 'keep';
      readonly fromUnitId: string;
      readonly toUnitId: string;
      readonly startMsgIndex: number;
      readonly endMsgIndex: number;
      readonly unitRanges?: readonly CompactionUnitRange[];
    }
  | {
      readonly action: 'compact';
      readonly fromUnitId: string;
      readonly toUnitId: string;
      /** Unique monotonic ContextUnit ID assigned to this compacted summary anchor for subsequent generations. */
      readonly summaryUnitId?: string;
      readonly startMsgIndex: number;
      readonly endMsgIndex: number;
      readonly summary: string;
      readonly preservedRefs?: readonly string[];
      /** Exact per-unit message boundaries folded into this span (including nested generations) for precise recall. */
      readonly unitRanges?: readonly CompactionUnitRange[];
    };

export type CompactionViewRecord = {
  readonly viewId: string;
  readonly conversationId: string;
  readonly branchId: string;
  readonly coveredThroughSeq: number;
  readonly coveredThroughMsgIndex: number;
  readonly parentViewId: string | null;
  readonly entries: readonly CompactionViewEntry[];
  /** Next unused monotonic atomic `u_<ordinal>` strictly greater than every atomic unit ID ever emitted on this branch. */
  readonly nextUnitOrdinal?: number;
  /** Next unused monotonic summary `c_<ordinal>` strictly greater than every compacted summary anchor ID on this branch. */
  readonly nextSummaryOrdinal?: number;
  readonly beforeTokens: number;
  readonly afterTokens: number;
  readonly createdAt: string;
};

export type PendingDirectiveStatus = 'queued' | 'included' | 'reclaimed';

/** Durable queued Directive payload persisted atomically alongside `directive:<cid>:<requestId>` (P0-A). */
export type PendingDirectiveRecord = {
  readonly requestId: string;
  readonly conversationId: string;
  readonly control: 'followUp' | 'steer' | 'interrupt';
  readonly reduced: Record<string, unknown>;
  readonly nextBinding: ActiveBinding;
  readonly nextMaxSessionTokens?: number | null;
  readonly closeConversation?: boolean;
  readonly reclaimQueuedInputs?: boolean;
  readonly cancelRunningTools?: boolean;
  readonly discardUncommittedDraft?: boolean;
  readonly status: PendingDirectiveStatus;
  readonly order: number;
  readonly createdAt: string;
  readonly settledAt?: string;
};

export type SidebandRunRecord = {
  readonly runId: string;
  readonly conversationId: string;
  readonly branchId: string;
  readonly kind: string;
  readonly snapshotSeq: number;
  readonly requestRef: string;
  readonly status: 'running' | 'completed' | 'failed' | 'cancelled';
  readonly createdAt: string;
  readonly finishedAt?: string;
};

const LIFECYCLES: readonly ConversationLifecycle[] = ['idle', 'active', 'paused', 'closed'];
const RETENTIONS: readonly RetentionPolicy[] = ['persistent', 'ephemeral'];

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

export function conversationKey(cid: string): string {
  return `${CONVERSATION_PREFIX}${cid}`;
}

export function messageKey(cid: string, index: number): string {
  return `${CONV_PREFIX}${cid}:msg:${index}`;
}

export function messagePrefixFor(cid: string): string {
  return `${CONV_PREFIX}${cid}:msg:`;
}

export function turnKey(cid: string, turnId: string): string {
  return `${CONV_PREFIX}${cid}:turn:${turnId}`;
}

export function inboxKey(cid: string, messageId: string): string {
  return `${CONV_PREFIX}${cid}:inbox:${messageId}`;
}

export function inboxPrefixFor(cid: string): string {
  return `${CONV_PREFIX}${cid}:inbox:`;
}

export function compactionViewKey(cid: string, viewId: string): string {
  return `${CONV_PREFIX}${cid}:compaction:${viewId}`;
}

export function compactionViewPrefixFor(cid: string): string {
  return `${CONV_PREFIX}${cid}:compaction:`;
}

export function sidebandKey(cid: string, runId: string): string {
  return `${SIDEBAND_PREFIX}${cid}:${runId}`;
}

export function pendingDirectiveKey(cid: string, requestId: string): string {
  return `${CONV_PREFIX}${cid}:pending-directive:${requestId}`;
}

export function pendingDirectivePrefixFor(cid: string): string {
  return `${CONV_PREFIX}${cid}:pending-directive:`;
}

export function pendingDirectiveChange(record: PendingDirectiveRecord): Change {
  return { id: pendingDirectiveKey(record.conversationId, record.requestId), value: record };
}

export function loadQueuedPendingDirectives(
  records: ReadonlyMap<string, unknown>,
  cid: string,
): PendingDirectiveRecord[] {
  const out: PendingDirectiveRecord[] = [];
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('pending-directive', cid)) {
      if (slot.meta.status !== 'queued') continue;
      const value = records.get(slot.meta.id);
      if (!isJsonObject(value) || value.status !== 'queued') continue;
      out.push(value as unknown as PendingDirectiveRecord);
    }
    out.sort((a, b) => a.order - b.order || a.createdAt.localeCompare(b.createdAt));
    return out;
  }
  const prefix = pendingDirectivePrefixFor(cid);
  for (const key of records.keys()) {
    if (!key.startsWith(prefix)) continue;
    const value = records.get(key);
    if (!isJsonObject(value) || value.status !== 'queued') continue;
    out.push(value as unknown as PendingDirectiveRecord);
  }
  out.sort((a, b) => a.order - b.order || a.createdAt.localeCompare(b.createdAt));
  return out;
}

export function sessionMetaChange(record: SessionMetaRecord): Change {
  return { id: SESSION_META_KEY, value: record };
}

export function sessionOverridesChange(record: SessionOverridesRecord): Change {
  return { id: SESSION_OVERRIDES_KEY, value: record };
}

export function emptyOverridesLayer(): SessionOverridesLayer {
  return { toolGroups: {}, tools: {} };
}

export function parseSessionOverrides(value: unknown): SessionOverridesRecord {
  if (!isJsonObject(value)) throw corrupt();
  if (!isJsonObject(value.toolGroups) || !isJsonObject(value.tools)) throw corrupt();
  if (typeof value.updatedAt !== 'string' || value.updatedAt === '') throw corrupt();
  const toolGroups: Record<string, 'disabled' | 'enabled'> = {};
  for (const [groupId, state] of Object.entries(value.toolGroups)) {
    if (!TOOL_GROUP.test(groupId) || groupId === DEFAULT_TOOL_GROUP) throw corrupt();
    if (state !== 'disabled' && state !== 'enabled') throw corrupt();
    toolGroups[groupId] = state;
  }
  const tools: Record<string, 'disabled' | 'enabled'> = {};
  for (const [toolName, state] of Object.entries(value.tools)) {
    if (!TOOL_NAME.test(toolName) || RESERVED_TOOL_NAMES.includes(toolName)) throw corrupt();
    if (state !== 'disabled' && state !== 'enabled') throw corrupt();
    tools[toolName] = state;
  }
  return { toolGroups, tools, updatedAt: value.updatedAt };
}

export function loadSessionOverrides(records: ReadonlyMap<string, unknown>): SessionOverridesLayer {
  const raw = records.get(SESSION_OVERRIDES_KEY);
  if (raw === undefined) return emptyOverridesLayer();
  const parsed = parseSessionOverrides(raw);
  return { toolGroups: { ...parsed.toolGroups }, tools: { ...parsed.tools } };
}

/** Verify `session:meta.schemaVersion === SESSION_SCHEMA_VERSION` strictly BEFORE parsing any `conversation:*` record. */
export function assertSupportedSessionSchema(records: ReadonlyMap<string, unknown>): SessionMetaRecord {
  const meta = parseSessionMeta(records.get(SESSION_META_KEY));
  if (meta.schemaVersion !== SESSION_SCHEMA_VERSION) {
    throw new ServiceError('session-schema-unsupported', 409, {
      found: meta.schemaVersion,
      supported: SESSION_SCHEMA_VERSION,
    });
  }
  return meta;
}

export function conversationChange(record: ConversationRecord): Change {
  return { id: conversationKey(record.conversationId), value: record };
}

/** Return an updated `SessionMetaRecord` resetting `foregroundConversationId` to `rootConversationId`
 *  when the current foreground falls inside `closedIds`, or `null` if unaffected. */
export function maybeResetForegroundOnClose(
  meta: SessionMetaRecord,
  closedIds: ReadonlySet<string>,
): SessionMetaRecord | null {
  if (!closedIds.has(meta.foregroundConversationId) || meta.foregroundConversationId === meta.rootConversationId) {
    return null;
  }
  return {
    ...meta,
    foregroundConversationId: meta.rootConversationId,
  };
}

export function messageChange(cid: string, message: StoredMessage): Change {
  return { id: messageKey(cid, message.index), value: message };
}

export function turnChange(record: TurnRecord): Change {
  return { id: turnKey(record.conversationId, record.turnId), value: record };
}

export function inboxChange(record: InboxMessageRecord): Change {
  return { id: inboxKey(record.toConversationId, record.messageId), value: record };
}

export function compactionViewChange(record: CompactionViewRecord): Change {
  return { id: compactionViewKey(record.conversationId, record.viewId), value: record };
}

export function sidebandChange(record: SidebandRunRecord): Change {
  return { id: sidebandKey(record.conversationId, record.runId), value: record };
}

export function parseSessionMeta(value: unknown): SessionMetaRecord {
  if (!isJsonObject(value)) throw corrupt();
  if (typeof value.sessionId !== 'string' || value.sessionId === '') throw corrupt();
  if (!Number.isSafeInteger(value.schemaVersion) || (value.schemaVersion as number) < 1) throw corrupt();
  if (value.rootConversationId !== undefined && (typeof value.rootConversationId !== 'string' || value.rootConversationId === '')) {
    throw corrupt();
  }
  if (typeof value.foregroundConversationId !== 'string' || value.foregroundConversationId === '') throw corrupt();
  if (typeof value.createdAt !== 'string' || value.createdAt === '') throw corrupt();
  if (value.updatedAt !== undefined && (typeof value.updatedAt !== 'string' || value.updatedAt === '')) throw corrupt();
  if (value.metadata !== undefined && !isJsonObject(value.metadata)) throw corrupt();
  if (value.maxSessionTokens !== undefined && value.maxSessionTokens !== null
    && (typeof value.maxSessionTokens !== 'number' || !Number.isSafeInteger(value.maxSessionTokens) || value.maxSessionTokens < 1)) {
    throw corrupt();
  }
  if (value.rootConversationId === undefined) {
    return {
      ...(value as unknown as SessionMetaRecord),
      rootConversationId: ROOT_CONVERSATION_ID,
    };
  }
  return value as unknown as SessionMetaRecord;
}

export function parseActiveBinding(value: unknown): ActiveBinding {
  if (!isJsonObject(value)) throw corrupt();
  if (typeof value.model !== 'string' || value.model === '') throw corrupt();
  if (value.effort !== undefined && value.effort !== null && !isReasoningEffort(value.effort)) throw corrupt();
  if (
    value.maxOutputTokens !== undefined
    && value.maxOutputTokens !== null
    && (typeof value.maxOutputTokens !== 'number' || !Number.isSafeInteger(value.maxOutputTokens) || value.maxOutputTokens < 1)
  ) {
    throw corrupt();
  }
  if (value.instructionPreset !== undefined && (typeof value.instructionPreset !== 'string' || value.instructionPreset === '')) {
    throw corrupt();
  }
  if (value.instructionsPreset !== undefined || value.skills !== undefined) {
    throw corrupt();
  }
  if (value.settlePreset !== undefined && value.settlePreset !== null && (typeof value.settlePreset !== 'string' || value.settlePreset === '')) {
    throw corrupt();
  }
  if (value.tools !== undefined && (!Array.isArray(value.tools) || value.tools.some(item => typeof item !== 'string'))) throw corrupt();
  if (typeof value.allowAskUser !== 'boolean') throw corrupt();
  if (!Array.isArray(value.loadedSkills) || value.loadedSkills.some(item => typeof item !== 'string' || item === '')) {
    throw corrupt();
  }
  if (value.turnDurationMs !== undefined && (typeof value.turnDurationMs !== 'number' || !Number.isSafeInteger(value.turnDurationMs) || value.turnDurationMs < 1)) {
    throw corrupt();
  }
  return value as unknown as ActiveBinding;
}

export function parseConversationToolPool(value: unknown, errorFn: () => ServiceError = corrupt): ConversationToolPool {
  if (!isJsonObject(value)) throw errorFn();
  if (value.mode === 'locked') {
    for (const key of Object.keys(value)) {
      if (key !== 'mode' && key !== 'tools') throw errorFn();
    }
    if (!Array.isArray(value.tools) || value.tools.some(item => typeof item !== 'string' || item === '')) {
      throw errorFn();
    }
    return { mode: 'locked', tools: [...(value.tools as string[])] };
  }
  if (value.mode === 'dynamic') {
    for (const key of Object.keys(value)) {
      if (key !== 'mode' && key !== 'allowedTools' && key !== 'allowedGroups') throw errorFn();
    }
    if (value.allowedTools !== undefined) {
      if (!Array.isArray(value.allowedTools) || value.allowedTools.some(item => typeof item !== 'string' || item === '')) {
        throw errorFn();
      }
    }
    if (value.allowedGroups !== undefined) {
      if (!Array.isArray(value.allowedGroups) || value.allowedGroups.some(item => !isValidGroupPattern(item))) {
        throw errorFn();
      }
    }
    return {
      mode: 'dynamic',
      ...(value.allowedTools === undefined ? {} : { allowedTools: [...(value.allowedTools as string[])] }),
      ...(value.allowedGroups === undefined ? {} : { allowedGroups: [...(value.allowedGroups as string[])] }),
    };
  }
  throw errorFn();
}

function assertStrictJsonValue(value: unknown, stack: Set<object>): void {
  if (value === null || typeof value === 'boolean') return;
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new ServiceError('invalid-input', 400, { field: 'metadata' });
    }
    return;
  }
  if (typeof value === 'string') {
    if (!canPersist(value)) {
      throw new ServiceError('invalid-input', 400, { field: 'metadata' });
    }
    return;
  }
  if (typeof value !== 'object') {
    throw new ServiceError('invalid-input', 400, { field: 'metadata' });
  }
  if (stack.has(value)) {
    throw new ServiceError('invalid-input', 400, { field: 'metadata' });
  }
  stack.add(value);
  try {
    if (Array.isArray(value)) {
      for (let i = 0; i < value.length; i += 1) {
        if (!(i in value)) {
          throw new ServiceError('invalid-input', 400, { field: 'metadata' });
        }
        assertStrictJsonValue(value[i], stack);
      }
      return;
    }
    const proto = Object.getPrototypeOf(value);
    if (proto !== Object.prototype && proto !== null) {
      throw new ServiceError('invalid-input', 400, { field: 'metadata' });
    }
    for (const key of Object.keys(value)) {
      if (!canPersist(key)) {
        throw new ServiceError('invalid-input', 400, { field: 'metadata' });
      }
      assertStrictJsonValue((value as Record<string, unknown>)[key], stack);
    }
  } finally {
    stack.delete(value);
  }
}

/** Strictly validate a `Session.updateMetadata(patch)` object (rejects non-plain objects, `undefined`, non-finite numbers,
 *  unpaired surrogates, functions/symbols/bigints, and cycles; allows top-level and nested `null`). */
export function assertStrictMetadataPatch(patch: unknown): asserts patch is Record<string, unknown> {
  if (!isJsonObject(patch)) {
    throw new ServiceError('invalid-input', 400, { field: 'metadata' });
  }
  const proto = Object.getPrototypeOf(patch);
  if (proto !== Object.prototype && proto !== null) {
    throw new ServiceError('invalid-input', 400, { field: 'metadata' });
  }
  assertStrictJsonValue(patch, new Set<object>());
}

export function validateConversationMetadata(metadata: unknown): Record<string, unknown> | undefined {
  if (metadata === undefined) return undefined;
  if (!isJsonObject(metadata) || !canPersist(metadata)) {
    throw new ServiceError('invalid-input', 400, { field: 'metadata' });
  }
  const encoded = JSON.stringify(metadata);
  if (Buffer.byteLength(encoded, 'utf8') > MAX_CONVERSATION_METADATA_BYTES) {
    throw new ServiceError('invalid-input', 400, {
      field: 'metadata',
      maxBytes: MAX_CONVERSATION_METADATA_BYTES,
    });
  }
  return clone(metadata);
}

export function parseConversationRecord(cid: string, value: unknown): ConversationRecord {
  if (!isJsonObject(value) || value.conversationId !== cid) throw corrupt();
  if (value.parentId !== null && (typeof value.parentId !== 'string' || value.parentId === '')) throw corrupt();
  if (typeof value.depth !== 'number' || !Number.isSafeInteger(value.depth) || value.depth < 0) throw corrupt();
  if (typeof value.remainingDepth !== 'number' || !Number.isSafeInteger(value.remainingDepth) || value.remainingDepth < 0) throw corrupt();
  if (typeof value.maxDepthCeiling !== 'number' || !Number.isSafeInteger(value.maxDepthCeiling) || value.maxDepthCeiling < 0) throw corrupt();
  if (typeof value.profileKey !== 'string' || value.profileKey === '') throw corrupt();
  parseConversationToolPool(value.toolPool, corrupt);
  if (typeof value.retention !== 'string' || !(RETENTIONS as readonly string[]).includes(value.retention)) throw corrupt();
  if (typeof value.lifecycle !== 'string' || !(LIFECYCLES as readonly string[]).includes(value.lifecycle)) throw corrupt();
  if (value.pauseNote !== undefined && typeof value.pauseNote !== 'string') throw corrupt();
  if (value.activeTurnId !== null && typeof value.activeTurnId !== 'string') throw corrupt();
  if (typeof value.activeBranchId !== 'string' || value.activeBranchId === '') throw corrupt();
  if (typeof value.messageCount !== 'number' || !Number.isSafeInteger(value.messageCount) || value.messageCount < 0) throw corrupt();
  if (!Array.isArray(value.stagedBackfills)) throw corrupt();
  for (const item of value.stagedBackfills) parseSyntheticExchange(item);
  if (value.metadata !== undefined) {
    if (!isJsonObject(value.metadata) || Buffer.byteLength(JSON.stringify(value.metadata), 'utf8') > MAX_CONVERSATION_METADATA_BYTES) {
      throw corrupt();
    }
  }
  parseActiveBinding(value.activeBinding);
  if (typeof value.createdAt !== 'string' || value.createdAt === '') throw corrupt();
  return value as unknown as ConversationRecord;
}

export function parseStoredMessage(key: string, cid: string, value: unknown): StoredMessage {
  if (!isJsonObject(value)) throw corrupt();
  if (typeof value.index !== 'number' || !Number.isSafeInteger(value.index) || value.index < 0) throw corrupt();
  if (key !== messageKey(cid, value.index)) throw corrupt();
  if (value.role !== 'system' && value.role !== 'user' && value.role !== 'assistant' && value.role !== 'tool') throw corrupt();
  if (typeof value.content !== 'string') throw corrupt();
  if (value.model !== undefined && typeof value.model !== 'string') throw corrupt();
  if (value.modelBindingHash !== undefined && typeof value.modelBindingHash !== 'string') throw corrupt();
  if (typeof value.createdAt !== 'string') throw corrupt();
  return value as unknown as StoredMessage;
}

/** Extract all stored messages for one conversation in ascending index order. */
export function loadConversationMessages(records: ReadonlyMap<string, unknown>, cid: string): StoredMessage[] {
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    const slots = metaView.messagesForConversation(cid);
    const items: StoredMessage[] = [];
    for (const slot of slots) {
      const key = messageKey(cid, slot.meta.index);
      const value = records.get(key);
      if (value !== undefined) items.push(parseStoredMessage(key, cid, value));
    }
    items.sort((a, b) => a.index - b.index);
    return items;
  }
  const prefix = messagePrefixFor(cid);
  const items: StoredMessage[] = [];
  for (const key of records.keys()) {
    if (!key.startsWith(prefix)) continue;
    items.push(parseStoredMessage(key, cid, records.get(key)));
  }
  items.sort((a, b) => a.index - b.index);
  return items;
}

/** Extract only the uncompacted active-window messages (kept spans + indices > `coveredThroughMsgIndex`).
 *  When `activeView` is null, falls back to loading all conversation messages. */
export function loadActiveWindowMessages(
  records: ReadonlyMap<string, unknown>,
  cid: string,
  activeView: CompactionViewRecord | null,
): StoredMessage[] {
  if (activeView === null) return loadConversationMessages(records, cid);
  const keepSpans: Array<{ start: number; end: number }> = [];
  for (const entry of activeView.entries) {
    if (entry.action === 'keep') {
      keepSpans.push({ start: entry.startMsgIndex, end: entry.endMsgIndex });
    }
  }
  const inWindow = (idx: number): boolean => {
    if (idx > activeView.coveredThroughMsgIndex) return true;
    for (const span of keepSpans) {
      if (idx >= span.start && idx <= span.end) return true;
    }
    return false;
  };
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    const items: StoredMessage[] = [];
    for (const slot of metaView.messagesForConversation(cid)) {
      if (!inWindow(slot.meta.index)) continue;
      const key = messageKey(cid, slot.meta.index);
      const value = records.get(key);
      if (value !== undefined) items.push(parseStoredMessage(key, cid, value));
    }
    items.sort((a, b) => a.index - b.index);
    return items;
  }
  const prefix = messagePrefixFor(cid);
  const items: StoredMessage[] = [];
  for (const key of records.keys()) {
    if (!key.startsWith(prefix)) continue;
    const parsed = parseMessageKey(key);
    if (parsed !== null && !inWindow(parsed.index)) continue;
    items.push(parseStoredMessage(key, cid, records.get(key)));
  }
  items.sort((a, b) => a.index - b.index);
  return items;
}

/** Parse one message key `conv:<cid>:msg:<index>`, or null if unrelated. */
export function parseMessageKey(key: string): { conversationId: string; index: number } | null {
  if (!key.startsWith(CONV_PREFIX)) return null;
  const rest = key.slice(CONV_PREFIX.length);
  const marker = rest.lastIndexOf(':msg:');
  if (marker <= 0) return null;
  const conversationId = rest.slice(0, marker);
  const rawIndex = rest.slice(marker + ':msg:'.length);
  if (!/^(?:0|[1-9][0-9]*)$/.test(rawIndex)) return null;
  const index = Number(rawIndex);
  if (!Number.isSafeInteger(index)) return null;
  return { conversationId, index };
}

/** Parse one turn key `conv:<cid>:turn:<turnId>`, or null if unrelated. */
export function parseTurnKey(key: string): { conversationId: string; turnId: string } | null {
  if (!key.startsWith(CONV_PREFIX)) return null;
  const rest = key.slice(CONV_PREFIX.length);
  const marker = rest.lastIndexOf(':turn:');
  if (marker <= 0) return null;
  const conversationId = rest.slice(0, marker);
  const turnId = rest.slice(marker + ':turn:'.length);
  if (turnId === '') return null;
  return { conversationId, turnId };
}
