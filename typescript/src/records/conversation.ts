/** Orthogonal persistent records for Session metadata, Conversations, messages, turns, inbox, and compaction views. */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import { isReasoningEffort } from '../definitions/configOptions.js';
import type { RetentionPolicy } from '../definitions/profile.js';
import { ServiceError } from '../errors/serviceError.js';
import type { ContentBlock, StoredMessagePart } from '../llm/types.js';
import type { Change } from '../storage/journal.js';
import { canPersist, clone, isJsonObject } from '../util/json.js';
import { parseSyntheticExchange, type SyntheticExchangeRecord } from './synthetic.js';

export const SESSION_SCHEMA_VERSION = 4;
export const MAX_CONVERSATION_METADATA_BYTES = 16 * 1024;
export const SESSION_META_KEY = 'session:meta';
export const ROOT_CONVERSATION_ID = 'main';
export const CONVERSATION_PREFIX = 'conversation:';
export const CONV_PREFIX = 'conv:';
export const SIDEBAND_PREFIX = 'sideband:';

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
};

export type ActiveBinding = {
  readonly model: string;
  readonly effort?: ReasoningEffort;
  readonly maxOutputTokens?: number;
  readonly instructionsPreset?: string;
  readonly settlePreset?: string | null;
  readonly tools: readonly string[];
  readonly allowAskUser: boolean;
  readonly skills?: readonly string[];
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
  readonly birthTools: readonly string[];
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

export type StoredToolCallEntry = {
  readonly callRef: string;
  readonly id: string;
  readonly name: string;
  readonly arguments: string;
};

export type StoredMessage = {
  readonly index: number;
  readonly role: 'system' | 'user' | 'assistant' | 'tool';
  readonly content: string;
  /** Exact `<providerId>/<modelId>` that generated a non-synthetic assistant message (for reasoning signature binding). */
  readonly model?: string;
  readonly parts?: readonly StoredMessagePart[];
  readonly blocks?: readonly ContentBlock[];
  readonly responseRef?: string;
  readonly toolCalls?: readonly StoredToolCallEntry[];
  readonly callRef?: string;
  readonly callId?: string;
  readonly name?: string;
  readonly isError?: boolean;
  readonly synthetic?: true;
  readonly kind?: 'interrupt';
  readonly turnId?: string;
  readonly requestId?: string;
  readonly createdAt: string;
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
  readonly status: 'queued' | 'delivered';
  readonly createdAt: string;
  readonly updatedAt?: string;
  readonly deliveredAt?: string;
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
  const prefix = pendingDirectivePrefixFor(cid);
  const out: PendingDirectiveRecord[] = [];
  for (const [key, value] of records) {
    if (!key.startsWith(prefix) || !isJsonObject(value)) continue;
    if (value.status !== 'queued') continue;
    out.push(value as unknown as PendingDirectiveRecord);
  }
  out.sort((a, b) => a.order - b.order || a.createdAt.localeCompare(b.createdAt));
  return out;
}

export function sessionMetaChange(record: SessionMetaRecord): Change {
  return { id: SESSION_META_KEY, value: record };
}

export function conversationChange(record: ConversationRecord): Change {
  return { id: conversationKey(record.conversationId), value: record };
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
  if (typeof value.rootConversationId !== 'string' || value.rootConversationId === '') throw corrupt();
  if (typeof value.foregroundConversationId !== 'string' || value.foregroundConversationId === '') throw corrupt();
  if (typeof value.createdAt !== 'string' || value.createdAt === '') throw corrupt();
  if (value.metadata !== undefined && !isJsonObject(value.metadata)) throw corrupt();
  if (value.maxSessionTokens !== undefined && value.maxSessionTokens !== null
    && (typeof value.maxSessionTokens !== 'number' || !Number.isSafeInteger(value.maxSessionTokens) || value.maxSessionTokens < 1)) {
    throw corrupt();
  }
  return value as unknown as SessionMetaRecord;
}

export function parseActiveBinding(value: unknown): ActiveBinding {
  if (!isJsonObject(value)) throw corrupt();
  if (typeof value.model !== 'string' || value.model === '') throw corrupt();
  if (value.effort !== undefined && !isReasoningEffort(value.effort)) throw corrupt();
  if (value.maxOutputTokens !== undefined && (typeof value.maxOutputTokens !== 'number' || !Number.isSafeInteger(value.maxOutputTokens) || value.maxOutputTokens < 1)) {
    throw corrupt();
  }
  if (value.settlePreset !== undefined && value.settlePreset !== null && (typeof value.settlePreset !== 'string' || value.settlePreset === '')) {
    throw corrupt();
  }
  if (!Array.isArray(value.tools) || value.tools.some(item => typeof item !== 'string')) throw corrupt();
  if (typeof value.allowAskUser !== 'boolean') throw corrupt();
  if (value.skills !== undefined && (!Array.isArray(value.skills) || value.skills.some(item => typeof item !== 'string'))) throw corrupt();
  if (value.turnDurationMs !== undefined && (typeof value.turnDurationMs !== 'number' || !Number.isSafeInteger(value.turnDurationMs) || value.turnDurationMs < 1)) {
    throw corrupt();
  }
  return value as unknown as ActiveBinding;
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
  if (!Array.isArray(value.birthTools) || value.birthTools.some(item => typeof item !== 'string')) throw corrupt();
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
  if (typeof value.createdAt !== 'string') throw corrupt();
  return value as unknown as StoredMessage;
}

/** Extract all stored messages for one conversation in ascending index order. */
export function loadConversationMessages(records: ReadonlyMap<string, unknown>, cid: string): StoredMessage[] {
  const prefix = messagePrefixFor(cid);
  const items: StoredMessage[] = [];
  for (const [key, value] of records) {
    if (!key.startsWith(prefix)) continue;
    items.push(parseStoredMessage(key, cid, value));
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
