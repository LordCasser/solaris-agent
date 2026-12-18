/** Orthogonal persistent records for Session metadata, Conversations, messages, turns, inbox, and compaction views. */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import { isReasoningEffort } from '../definitions/configOptions.js';
import type { RetentionPolicy } from '../definitions/profile.js';
import {
  DEFAULT_TOOL_GROUP,
  isReservedToolName,
  isValidGroupPattern,
  TOOL_GROUP,
  TOOL_NAME,
} from '../definitions/tool.js';
import { ServiceError } from '../errors/serviceError.js';
import { canPersist, clone, isJsonObject } from '../util/json.js';
import { getBranchMetaView } from './branchMetaView.js';
import type { Change } from './change.js';
import type { StoredMessage, StoredToolCallEntry } from './message.js';
import type { TurnPartialOutput } from './partialOutput.js';
import {
  isPersistentRuntimeEventKind,
  parseStagedRuntimeEvent,
  type StagedRuntimeEventRecord,
} from './runtimeEvent.js';

export type { StoredMessage, StoredToolCallEntry, StagedRuntimeEventRecord };

export const SESSION_SCHEMA_VERSION = 8;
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

export type PauseReason = 'user_interrupt' | 'quota_paused' | 'host_pause' | 'implementation-drift';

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
  readonly stagedEvents: readonly StagedRuntimeEventRecord[];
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
  readonly partialOutput?: TurnPartialOutput;
  readonly startedAt: string;
  readonly finishedAt?: string;
};

export type PostToInboxWakeMode = 'always' | 'if_active' | 'never';

export type InboxMessageRecord = {
  readonly messageId: string;
  readonly fromConversationId?: string;
  readonly source?: string;
  readonly toConversationId: string;
  readonly senderCallRef?: string;
  /** Omitted on compact `status === 'cancelled'` tombstones (zero payload duplication). */
  readonly content?: string;
  readonly data?: Record<string, unknown>;
  readonly artifactRefs?: readonly string[];
  readonly producerCallRef?: string;
  readonly producerCallRefs?: Readonly<Record<string, string>>;
  readonly coalesceKey?: string;
  readonly coalesceCount?: number;
  readonly wake?: PostToInboxWakeMode;
  readonly status: 'queued' | 'delivered' | 'cancelled';
  readonly createdAt: string;
  readonly updatedAt?: string;
  readonly deliveredAt?: string;
  readonly cancelledAt?: string;
};

/** Build a compact `status: 'cancelled'` inbox tombstone stripping payload/data/artifacts while preserving identity keys. */
export function compactCancelledInboxRecord(
  item: InboxMessageRecord,
  cancelledAt: string,
): InboxMessageRecord {
  return {
    messageId: item.messageId,
    ...(item.fromConversationId === undefined ? {} : { fromConversationId: item.fromConversationId }),
    ...(item.source === undefined ? {} : { source: item.source }),
    toConversationId: item.toConversationId,
    ...(item.senderCallRef === undefined ? {} : { senderCallRef: item.senderCallRef }),
    ...(item.coalesceKey === undefined ? {} : { coalesceKey: item.coalesceKey }),
    status: 'cancelled',
    createdAt: item.createdAt,
    cancelledAt,
  };
}

/** Exact physical message index range of one immutable ContextUnit preserved inside a CompactionView. */
export type CompactionUnitRange = {
  readonly unitId: string;
  readonly startMsgIndex: number;
  readonly endMsgIndex: number;
};

export type CompactionViewEntry =
  | {
      readonly kind: 'keep';
      readonly startUnitId: string;
      readonly endUnitId: string;
      readonly startMsgIndex: number;
      readonly endMsgIndex: number;
      /** Leaf atomic `u_<N>` ranges only, strictly ascending by `startMsgIndex` and non-overlapping. */
      readonly unitRanges: readonly CompactionUnitRange[];
    }
  | {
      readonly kind: 'compact';
      /** Unique monotonic `c_<N>` ContextUnit ID assigned to this compacted summary anchor. */
      readonly summaryId: string;
      readonly startUnitId: string;
      readonly endUnitId: string;
      readonly startMsgIndex: number;
      readonly endMsgIndex: number;
      readonly summary: string;
      readonly preservedRefs?: readonly string[];
      /** Leaf atomic `u_<N>` ranges only, strictly ascending by `startMsgIndex` and non-overlapping. */
      readonly unitRanges: readonly CompactionUnitRange[];
      /** Absorbed ancestor `c_<N>` summary ranges from multi-generation compaction; omitted when empty. */
      readonly summaryRanges?: readonly CompactionUnitRange[];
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

/** Durable delegation queue item embedded in a FIFO `PendingDirectiveRecord` (never mixed into `inbox:*`). */
export type PendingDelegationPayload = {
  readonly delegationRef: string;
  readonly fromConversationId: string;
  readonly fromTurnId: string;
  /** Omitted on compact `status === 'reclaimed'` tombstones. */
  readonly prompt?: string;
  readonly artifactRefs?: readonly string[];
};

export type QueuedPendingDelegationPayload = PendingDelegationPayload & {
  readonly prompt: string;
};

/** Durable queued Directive or queued Delegation payload persisted atomically in FIFO order (P0-A & Schema v7). */
export type PendingDirectiveRecord = {
  readonly requestId: string;
  readonly conversationId: string;
  readonly control: 'followUp' | 'steer' | 'interrupt';
  /** Omitted on compact `status === 'reclaimed'` tombstones (zero payload duplication). */
  readonly reduced?: Record<string, unknown>;
  /** Omitted on compact `status === 'reclaimed'` tombstones. */
  readonly nextBinding?: ActiveBinding;
  readonly nextMaxSessionTokens?: number | null;
  readonly reclaimQueuedInputs?: boolean;
  readonly cancelRunningTools?: boolean;
  readonly discardUncommittedDraft?: boolean;
  readonly delegation?: PendingDelegationPayload;
  readonly status: PendingDirectiveStatus;
  readonly order: number;
  readonly createdAt: string;
  readonly settledAt?: string;
};

export type QueuedPendingDirectiveRecord = Omit<PendingDirectiveRecord, 'reduced' | 'nextBinding' | 'delegation'> & {
  readonly reduced: Record<string, unknown>;
  readonly nextBinding: ActiveBinding;
  readonly delegation?: QueuedPendingDelegationPayload;
};

/** Build a compact `status: 'reclaimed'` pending-directive tombstone stripping body/binding/prompt payloads. */
export function compactReclaimedPendingDirective(
  rec: PendingDirectiveRecord,
  settledAt: string,
): PendingDirectiveRecord {
  return {
    requestId: rec.requestId,
    conversationId: rec.conversationId,
    control: rec.control,
    ...(rec.delegation === undefined
      ? {}
      : {
          delegation: {
            delegationRef: rec.delegation.delegationRef,
            fromConversationId: rec.delegation.fromConversationId,
            fromTurnId: rec.delegation.fromTurnId,
          },
        }),
    status: 'reclaimed',
    order: rec.order,
    createdAt: rec.createdAt,
    settledAt,
  };
}

/** Max per-commit byte budget (`512 KiB`) for recoverable chunked close & recovery batches. */
export const CLOSE_CHUNK_BUDGET_BYTES = 512 * 1024;
/** Overhead reserved per physical JSONL commit row for envelope, timeline node/branch/point, and optional `BINDING_KEY`
 *  so every committed chunk stays strictly `<= 512 KiB` on disk. */
export const CLOSE_CHUNK_OVERHEAD_RESERVE_BYTES = 4 * 1024;

export function estimateChangeBytes(change: Change): number {
  return Buffer.byteLength(JSON.stringify(change), 'utf8') + 2;
}

export function estimateChangesBytes(changes: readonly Change[]): number {
  if (changes.length === 0) return 0;
  let total = CLOSE_CHUNK_OVERHEAD_RESERVE_BYTES;
  for (const ch of changes) total += estimateChangeBytes(ch);
  return total;
}

/** Pack atomic change groups into deterministic `<= budgetBytes` chunks (never splitting a group).
 *  Reserves `CLOSE_CHUNK_OVERHEAD_RESERVE_BYTES` per chunk for JSONL row envelope & timeline metadata.
 *  When multiple groups in the same chunk overwrite the same `change.id` (e.g. monotonic `conversation:<cid>.messageCount`),
 *  the later value replaces the earlier one in-place so each chunk has strictly unique IDs for `Journal.append`. */
export function packChangeGroupsIntoChunks(
  groups: readonly (readonly Change[])[],
  budgetBytes: number = CLOSE_CHUNK_BUDGET_BYTES,
): Change[][] {
  const chunks: Change[][] = [];
  let current = new Map<string, { readonly change: Change; readonly bytes: number }>();
  let currentBytes = CLOSE_CHUNK_OVERHEAD_RESERVE_BYTES;

  const flush = (): void => {
    if (current.size === 0) return;
    chunks.push([...current.values()].map(entry => entry.change));
    current = new Map();
    currentBytes = CLOSE_CHUNK_OVERHEAD_RESERVE_BYTES;
  };

  for (const group of groups) {
    if (group.length === 0) continue;
    const dedupGroup = new Map<string, { readonly change: Change; readonly bytes: number }>();
    for (const ch of group) {
      dedupGroup.set(ch.id, { change: ch, bytes: estimateChangeBytes(ch) });
    }
    let deltaBytes = 0;
    for (const [id, entry] of dedupGroup) {
      const existing = current.get(id);
      deltaBytes += entry.bytes - (existing?.bytes ?? 0);
    }
    if (current.size > 0 && currentBytes + deltaBytes > budgetBytes) {
      flush();
    }
    for (const [id, entry] of dedupGroup) {
      const existing = current.get(id);
      currentBytes += entry.bytes - (existing?.bytes ?? 0);
      current.set(id, entry);
    }
  }
  flush();
  return chunks;
}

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

function compareQueuedPendingDirectives(
  a: QueuedPendingDirectiveRecord,
  b: QueuedPendingDirectiveRecord,
): number {
  if (a.order !== b.order) return a.order - b.order;
  if (a.createdAt !== b.createdAt) return a.createdAt < b.createdAt ? -1 : 1;
  return a.requestId < b.requestId ? -1 : a.requestId > b.requestId ? 1 : 0;
}

export function loadQueuedPendingDirectives(
  records: ReadonlyMap<string, unknown>,
  cid: string,
): QueuedPendingDirectiveRecord[] {
  const out: QueuedPendingDirectiveRecord[] = [];
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('pending-directive', cid)) {
      if (slot.meta.status !== 'queued') continue;
      const value = records.get(slot.meta.id);
      if (!isJsonObject(value) || value.status !== 'queued') continue;
      out.push(value as unknown as QueuedPendingDirectiveRecord);
    }
    out.sort(compareQueuedPendingDirectives);
    return out;
  }
  const prefix = pendingDirectivePrefixFor(cid);
  for (const key of records.keys()) {
    if (!key.startsWith(prefix)) continue;
    const value = records.get(key);
    if (!isJsonObject(value) || value.status !== 'queued') continue;
    out.push(value as unknown as QueuedPendingDirectiveRecord);
  }
  out.sort(compareQueuedPendingDirectives);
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
    if (!TOOL_NAME.test(toolName) || isReservedToolName(toolName)) throw corrupt();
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
  if (!Array.isArray(value.stagedEvents)) throw corrupt();
  for (const item of value.stagedEvents) parseStagedRuntimeEvent(item);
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
  if (
    value.role !== 'system'
    && value.role !== 'user'
    && value.role !== 'assistant'
    && value.role !== 'tool'
    && value.role !== 'event'
  ) {
    throw corrupt();
  }
  if (typeof value.content !== 'string') throw corrupt();
  if (value.synthetic !== undefined || value.kind !== undefined) throw corrupt();
  if (value.role === 'event') {
    if (!isPersistentRuntimeEventKind(value.event)) throw corrupt();
    if (
      value.toolCalls !== undefined
      || value.callId !== undefined
      || value.callRef !== undefined
      || value.name !== undefined
      || value.isError !== undefined
    ) {
      throw corrupt();
    }
    if (value.meta !== undefined && !isJsonObject(value.meta)) throw corrupt();
    if (value.parts !== undefined && !Array.isArray(value.parts)) throw corrupt();
  } else {
    if (value.event !== undefined) throw corrupt();
  }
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
    if (entry.kind === 'keep') {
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

export const SUBTREE_CLOSE_PREFIX = 'subtree-close:';

export type SubtreeCloseIntentStatus = 'closing' | 'completed';

export type SubtreeCloseIntentRecord = {
  readonly targetConversationId: string;
  readonly status: SubtreeCloseIntentStatus;
  readonly startedAt: string;
  readonly completedAt?: string;
};

export function subtreeCloseKey(targetConversationId: string): string {
  return `${SUBTREE_CLOSE_PREFIX}${targetConversationId}`;
}

export function subtreeCloseChange(record: SubtreeCloseIntentRecord): Change {
  return { id: subtreeCloseKey(record.targetConversationId), value: clone(record) };
}

export function parseSubtreeCloseRecord(
  targetConversationId: string,
  value: unknown,
): SubtreeCloseIntentRecord | null {
  if (!isJsonObject(value)) return null;
  if (value.status !== 'closing' && value.status !== 'completed') return null;
  if (typeof value.startedAt !== 'string' || value.startedAt.length === 0) return null;
  const target = typeof value.targetConversationId === 'string' && value.targetConversationId.length > 0
    ? value.targetConversationId
    : targetConversationId;
  if (target.length === 0) return null;
  const completedAt = typeof value.completedAt === 'string' && value.completedAt.length > 0
    ? value.completedAt
    : undefined;
  return {
    targetConversationId: target,
    status: value.status,
    startedAt: value.startedAt,
    ...(completedAt === undefined ? {} : { completedAt }),
  };
}

/** O(1) index-backed check for any active (`status === 'closing'`) durable `subtree-close:*` intent on the branch. */
export function hasActiveSubtreeCloseIntent(records: ReadonlyMap<string, unknown>): boolean {
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('subtree-close')) {
      if (slot.meta.status === 'closing') return true;
    }
    return false;
  }
  for (const key of records.keys()) {
    if (!key.startsWith(SUBTREE_CLOSE_PREFIX)) continue;
    const raw = records.get(key);
    if (isJsonObject(raw) && raw.status === 'closing') return true;
  }
  return false;
}

/** Collect all root `targetConversationId`s currently covered by an active `subtree-close:*` intent (0 disk preads on warm index). */
export function activeSubtreeCloseTargetIds(records: ReadonlyMap<string, unknown>): Set<string> {
  const targets = new Set<string>();
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('subtree-close')) {
      if (slot.meta.status === 'closing' && slot.meta.cid.length > 0) {
        targets.add(slot.meta.cid);
      }
    }
    return targets;
  }
  for (const key of records.keys()) {
    if (!key.startsWith(SUBTREE_CLOSE_PREFIX)) continue;
    const parsed = parseSubtreeCloseRecord(key.slice(SUBTREE_CLOSE_PREFIX.length), records.get(key));
    if (parsed !== null && parsed.status === 'closing') {
      targets.add(parsed.targetConversationId);
    }
  }
  return targets;
}

/** Load all active (`status === 'closing'`) `SubtreeCloseIntentRecord`s on the branch. */
export function loadActiveSubtreeCloseIntents(records: ReadonlyMap<string, unknown>): SubtreeCloseIntentRecord[] {
  const out: SubtreeCloseIntentRecord[] = [];
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('subtree-close')) {
      if (slot.meta.status !== 'closing') continue;
      const parsed = parseSubtreeCloseRecord(slot.meta.cid, records.get(slot.meta.id));
      if (parsed !== null && parsed.status === 'closing') {
        out.push(parsed);
      }
    }
    return out;
  }
  for (const key of records.keys()) {
    if (!key.startsWith(SUBTREE_CLOSE_PREFIX)) continue;
    const parsed = parseSubtreeCloseRecord(key.slice(SUBTREE_CLOSE_PREFIX.length), records.get(key));
    if (parsed !== null && parsed.status === 'closing') {
      out.push(parsed);
    }
  }
  return out;
}

export const SUBTREE_REPARENT_PREFIX = 'subtree-reparent:';

export type SubtreeReparentIntentStatus = 'reparenting' | 'completed';

export type SubtreeReparentIntentRecord = {
  readonly targetId: string;
  readonly newParentId: string;
  readonly newDepth: number;
  readonly newRemainingDepth: number;
  readonly maxDepthCeiling?: number;
  readonly status: SubtreeReparentIntentStatus;
  readonly updatedAt: string;
};

export function subtreeReparentKey(targetId: string): string {
  return `${SUBTREE_REPARENT_PREFIX}${targetId}`;
}

export function subtreeReparentChange(record: SubtreeReparentIntentRecord): Change {
  return { id: subtreeReparentKey(record.targetId), value: clone(record) };
}

export function subtreeReparentTombstoneChange(targetId: string): Change {
  return { id: subtreeReparentKey(targetId), value: null };
}

export function parseSubtreeReparentRecord(
  targetId: string,
  value: unknown,
): SubtreeReparentIntentRecord | null {
  if (!isJsonObject(value)) return null;
  if (value.status !== 'reparenting' && value.status !== 'completed') return null;
  if (typeof value.newParentId !== 'string' || value.newParentId.length === 0) return null;
  if (typeof value.newDepth !== 'number' || !Number.isSafeInteger(value.newDepth) || value.newDepth < 0) return null;
  if (
    typeof value.newRemainingDepth !== 'number'
    || !Number.isSafeInteger(value.newRemainingDepth)
    || value.newRemainingDepth < 0
  ) {
    return null;
  }
  if (
    value.maxDepthCeiling !== undefined
    && (typeof value.maxDepthCeiling !== 'number' || !Number.isSafeInteger(value.maxDepthCeiling) || value.maxDepthCeiling < 0)
  ) {
    return null;
  }
  if (typeof value.updatedAt !== 'string' || value.updatedAt.length === 0) return null;
  const target = typeof value.targetId === 'string' && value.targetId.length > 0
    ? value.targetId
    : targetId;
  if (target.length === 0) return null;
  return {
    targetId: target,
    newParentId: value.newParentId,
    newDepth: value.newDepth,
    newRemainingDepth: value.newRemainingDepth,
    ...(value.maxDepthCeiling === undefined ? {} : { maxDepthCeiling: value.maxDepthCeiling }),
    status: value.status,
    updatedAt: value.updatedAt,
  };
}

/** O(1) index-backed check for any active (`status === 'reparenting'`) durable `subtree-reparent:*` intent on the branch. */
export function hasActiveSubtreeReparentIntent(records: ReadonlyMap<string, unknown>): boolean {
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('subtree-reparent')) {
      if (slot.meta.status === 'reparenting') return true;
    }
    return false;
  }
  for (const key of records.keys()) {
    if (!key.startsWith(SUBTREE_REPARENT_PREFIX)) continue;
    const raw = records.get(key);
    if (isJsonObject(raw) && raw.status === 'reparenting') return true;
  }
  return false;
}

/** Load all active (`status === 'reparenting'`) `SubtreeReparentIntentRecord`s on the branch. */
export function loadActiveSubtreeReparentIntents(records: ReadonlyMap<string, unknown>): SubtreeReparentIntentRecord[] {
  const out: SubtreeReparentIntentRecord[] = [];
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.lifecycleByKind('subtree-reparent')) {
      if (slot.meta.status !== 'reparenting') continue;
      const parsed = parseSubtreeReparentRecord(slot.meta.cid, records.get(slot.meta.id));
      if (parsed !== null && parsed.status === 'reparenting') {
        out.push(parsed);
      }
    }
    return out;
  }
  for (const key of records.keys()) {
    if (!key.startsWith(SUBTREE_REPARENT_PREFIX)) continue;
    const parsed = parseSubtreeReparentRecord(key.slice(SUBTREE_REPARENT_PREFIX.length), records.get(key));
    if (parsed !== null && parsed.status === 'reparenting') {
      out.push(parsed);
    }
  }
  return out;
}
