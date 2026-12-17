/** Pure synchronous read-only projections of Session, Conversation, Turn, Message, indexed `messagesPage`, `messageSummaries`, and `SessionInspector` views (zero IAM). */
import { RETRYABLE_MODEL_CODES } from '../errors/modelError.js';
import { ServiceError } from '../errors/serviceError.js';
import type { PublicDiagnostics } from '../llm/attempt.js';
import type { ContentBlock, StoredMessagePart } from '../llm/types.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import {
  conversationKey,
  messageKey,
  messagePrefixFor,
  parseMessageKey,
  parseSessionMeta,
  parseStoredMessage,
  SESSION_META_KEY,
  type ConversationLifecycle,
  type ConversationRecord,
  type PauseReason,
  type SessionMetaRecord,
  type StoredMessage,
  type StoredToolCallEntry,
  type TurnRecord,
} from '../records/conversation.js';
import {
  DEFAULT_SUMMARY_PREVIEW_CHARS,
  extractMessagePreviewAndBytes,
  maxIsoTimestamp,
  MAX_SUMMARY_PREVIEW_CHARS,
  truncateCodePoints,
} from '../records/metaIndex.js';
import type { TurnPartialOutput } from '../records/partialOutput.js';
import { checkedTimeline } from '../records/timeline.js';
import { clone, isJsonObject } from '../util/json.js';

export const RETRYABLE_FAILURES: ReadonlySet<string> = RETRYABLE_MODEL_CODES;

export const MODEL_FAILURES: ReadonlySet<string> = new Set([
  'transport', 'rate-limit', 'incomplete-stream', 'stream-idle-timeout',
  'model-error', 'model-auth', 'invalid-request', 'invalid-stream',
  'invalid-usage', 'context-overflow', 'context-budget',
  'model-output-too-large', 'model-stream-too-large',
  'unsupported-finish-reason', 'protocol-closed',
]);

export const MAX_MESSAGES_PAGE_LIMIT = 500;
export const DEFAULT_MESSAGES_PAGE_LIMIT = 50;
export const MAX_MESSAGE_SUMMARIES_LIMIT = 1000;
export const DEFAULT_MESSAGE_SUMMARIES_LIMIT = 200;

const VALID_MESSAGE_ROLES: ReadonlySet<string> = new Set(['user', 'assistant', 'tool', 'event', 'system']);

export type MessageRole = 'user' | 'assistant' | 'tool' | 'event' | 'system';

export function modelRetryable(code: string): boolean | undefined {
  if (RETRYABLE_FAILURES.has(code)) return true;
  if (MODEL_FAILURES.has(code)) return false;
  return undefined;
}

export type ImplementationView = {
  readonly boundHash: string;
  readonly availableHash: string;
  readonly compatible: boolean;
  readonly missingProfiles?: readonly string[];
  readonly invalidModels?: readonly {
    readonly conversationId: string;
    readonly profileId: string;
    readonly model: string;
  }[];
  readonly invalidEfforts?: readonly {
    readonly conversationId: string;
    readonly profileId: string;
    readonly model: string;
    readonly effort: string;
    readonly supportedEfforts: readonly string[];
  }[];
  readonly invalidFallbackBindings?: readonly {
    readonly conversationId: string;
    readonly profileId: string;
    readonly reason: string;
    readonly code: 'invalid-fallback-binding';
  }[];
  readonly missingInstructionPresets?: readonly {
    readonly conversationId: string;
    readonly profileId: string;
    readonly preset: string;
  }[];
  readonly missingSettlePresets?: readonly {
    readonly conversationId: string;
    readonly profileId: string;
    readonly preset: string;
  }[];
};

export type SessionView = {
  readonly sessionId: string;
  readonly schemaVersion: number;
  readonly rootConversationId: string;
  readonly foregroundConversationId: string;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly maxSessionTokens: number | null;
  readonly activeConversations: number;
  readonly pendingInteractions: number;
  readonly branch: { readonly branchId: string; readonly head: string } | null;
  readonly implementation?: ImplementationView;
  readonly metadata?: Record<string, unknown>;
};

export type BranchSummary = {
  readonly branchId: string;
  readonly head: string;
  readonly baseHead: string;
  readonly headSeq: number;
  readonly baseSeq: number;
  readonly createdSeq: number;
  readonly frozen: boolean;
  readonly isCurrent: boolean;
};

export type MessageView = {
  readonly index: number;
  readonly role: MessageRole;
  readonly event?: string;
  readonly content: string;
  readonly meta?: Record<string, unknown>;
  readonly model?: string;
  readonly parts?: StoredMessagePart[];
  readonly blocks?: ContentBlock[];
  readonly responseRef?: string;
  readonly createdAt?: string;
  readonly requestId?: string;
  readonly turnId?: string;
  readonly toolCalls?: StoredToolCallEntry[];
  readonly name?: string;
  readonly callRef?: string;
  readonly callId?: string;
  readonly isError?: boolean;
};

export type MessagePage = {
  readonly items: MessageView[];
  readonly cursor?: number;
};

export type MessagesPageOptions = {
  readonly conversationId?: string;
  readonly branchId?: string;
  readonly mode?: 'latest' | 'before' | 'after' | 'around';
  readonly index?: number;
  readonly limit?: number;
  readonly before?: number;
  readonly after?: number;
  readonly maxBytes?: number | null;
};

export type ConversationMessagesPageOptions = Omit<MessagesPageOptions, 'conversationId'>;

export type MessagesPage = {
  readonly conversationId: string;
  readonly branchId: string | null;
  readonly commitSeq: number;
  readonly totalMessages: number;
  readonly items: MessageView[];
  readonly hasOlder: boolean;
  readonly hasNewer: boolean;
};

export type MessageSummariesOptions = {
  readonly conversationId?: string;
  readonly branchId?: string;
  readonly roles?: readonly MessageRole[];
  readonly cursor?: number;
  readonly limit?: number;
  readonly maxPreviewChars?: number;
};

export type ConversationMessageSummariesOptions = Omit<MessageSummariesOptions, 'conversationId'>;

export type MessageSummary = {
  readonly index: number;
  readonly role: MessageRole;
  readonly turnId: string | null;
  readonly createdAt: string | null;
  readonly hasToolCalls: boolean;
  readonly toolCallCount: number;
  readonly contentBytes: number;
  readonly preview: string;
  readonly event?: string;
  readonly callRef?: string;
  readonly name?: string;
  readonly isError?: boolean;
};

export type MessageSummaryPage = {
  readonly conversationId: string;
  readonly branchId: string | null;
  readonly commitSeq: number;
  readonly totalMessages: number;
  readonly totalMatching: number;
  readonly items: MessageSummary[];
  readonly nextCursor: number | null;
};

export type InspectorConversationSummary = {
  readonly conversationId: string;
  readonly parentId: string | null;
  readonly depth: number;
  readonly profileKey: string;
  readonly lifecycle: ConversationLifecycle;
  readonly pauseReason?: PauseReason;
  readonly pauseNote?: string;
  readonly activeTurnId: string | null;
  readonly messageCount: number;
  readonly createdAt: string;
  readonly closedAt?: string;
  readonly metadata?: Record<string, unknown>;
};

export type InspectorSessionView = {
  readonly sessionId: string;
  readonly schemaVersion: number;
  readonly rootProfileId: string;
  readonly foregroundConversationId: string;
  readonly createdAt: string;
  readonly updatedAt: string;
  readonly commitSeq: number;
  readonly branch: { readonly branchId: string; readonly head: string } | null;
  readonly metadata?: Record<string, unknown>;
  readonly conversations: InspectorConversationSummary[];
  readonly pendingInteractionCount: number;
};

export type SessionSummaryStatus = 'ok' | 'unsupported_schema' | 'corrupt';

export type SessionSummary = {
  readonly sessionId: string;
  readonly status: SessionSummaryStatus;
  readonly isOpen: boolean;
  readonly schemaVersion?: number;
  readonly createdAt?: string;
  readonly updatedAt?: string;
  readonly rootProfileId?: string;
  readonly foregroundConversationId?: string;
  readonly messageCount?: number;
  readonly conversationCount?: number;
  readonly metadata?: Record<string, unknown>;
  readonly errorCode?: string;
};

export type TurnResultView =
  | { readonly status: 'running'; readonly turnId: string }
  | { readonly status: 'completed'; readonly turnId: string; readonly output: unknown; readonly outputKind?: 'reply' | 'contract' }
  | { readonly status: 'failed'; readonly turnId: string; readonly code: string; readonly details?: PublicDiagnostics | Record<string, unknown>; readonly retryable?: boolean }
  | { readonly status: 'cancelled'; readonly turnId: string; readonly partialOutput?: TurnPartialOutput };

export function projectSessionView(params: {
  readonly meta: SessionMetaRecord;
  readonly conversations: readonly ConversationRecord[];
  readonly pendingInteractions: number;
  readonly branch: { readonly branchId: string; readonly head: string } | null;
  readonly implementation?: ImplementationView | null;
  readonly updatedAt?: string;
}): SessionView {
  const { meta, conversations, pendingInteractions, branch, implementation, updatedAt } = params;
  const derivedUpdatedAt = updatedAt ?? maxIsoTimestamp(meta.createdAt, meta.updatedAt) ?? meta.createdAt;
  return {
    sessionId: meta.sessionId,
    schemaVersion: meta.schemaVersion,
    rootConversationId: meta.rootConversationId,
    foregroundConversationId: meta.foregroundConversationId,
    createdAt: meta.createdAt,
    updatedAt: derivedUpdatedAt,
    maxSessionTokens: meta.maxSessionTokens ?? null,
    activeConversations: conversations.filter(c => c.lifecycle === 'active').length,
    pendingInteractions,
    branch,
    ...(implementation ? { implementation } : {}),
    ...(meta.metadata === undefined ? {} : { metadata: clone(meta.metadata) }),
  };
}

/** Deterministic read-only topology enumeration of all active and frozen branches sorted by `(createdSeq ASC, branchId ASCII ASC)`.
 *  Performs zero `journal.jsonl` body `pread`s on a warm index. */
export function projectBranches(journalRecords: ReadonlyMap<string, unknown>): BranchSummary[] {
  const timeline = checkedTimeline(journalRecords);
  const currentBranchId = timeline.current?.branchId ?? null;
  const out: BranchSummary[] = [];
  for (const branch of timeline.branches.values()) {
    const headNode = timeline.nodes.get(branch.head);
    const baseNode = timeline.nodes.get(branch.baseHead);
    if (headNode === undefined || baseNode === undefined) {
      throw new ServiceError('corrupt-session', 503);
    }
    out.push({
      branchId: branch.branchId,
      head: branch.head,
      baseHead: branch.baseHead,
      headSeq: headNode.seq,
      baseSeq: baseNode.seq,
      createdSeq: branch.createdSeq,
      frozen: branch.frozen === true,
      isCurrent: currentBranchId !== null && branch.branchId === currentBranchId,
    });
  }
  out.sort((a, b) => {
    if (a.createdSeq !== b.createdSeq) return a.createdSeq - b.createdSeq;
    return a.branchId < b.branchId ? -1 : a.branchId > b.branchId ? 1 : 0;
  });
  return out;
}

export function projectTurnView(turn: TurnRecord): TurnResultView {
  if (turn.status === 'running') return { status: 'running', turnId: turn.turnId };
  if (turn.status === 'completed') {
    return {
      status: 'completed',
      turnId: turn.turnId,
      output: clone(turn.output),
      ...(turn.outputKind === undefined ? {} : { outputKind: turn.outputKind }),
    };
  }
  if (turn.status === 'cancelled') {
    return {
      status: 'cancelled',
      turnId: turn.turnId,
      ...(turn.partialOutput === undefined ? {} : { partialOutput: clone(turn.partialOutput) }),
    };
  }
  const code = turn.error?.code ?? 'internal-error';
  const retryable = modelRetryable(code);
  return {
    status: 'failed',
    turnId: turn.turnId,
    code,
    ...(turn.error?.details === undefined ? {} : { details: clone(turn.error.details) }),
    ...(retryable === undefined ? {} : { retryable }),
  };
}

export function projectMessageView(
  message: StoredMessage,
  providerIds: ReadonlyMap<string, string>,
): MessageView | null {
  if (message.role === 'system') return null;
  if (message.role === 'tool') {
    const callRef = message.callRef ?? '';
    const callId = message.callId ?? providerIds.get(callRef);
    if (callId === undefined) throw new ServiceError('corrupt-session', 503);
    return {
      index: message.index,
      role: 'tool',
      content: message.content,
      ...(message.parts === undefined ? {} : { parts: clone(message.parts) as StoredMessagePart[] }),
      callRef,
      callId,
      name: message.name ?? '',
      isError: message.isError ?? false,
      ...(message.turnId === undefined ? {} : { turnId: message.turnId }),
    };
  }
  if (message.role === 'event') {
    return {
      index: message.index,
      role: 'event',
      ...(message.event === undefined ? {} : { event: message.event }),
      content: message.content,
      ...(message.meta === undefined ? {} : { meta: clone(message.meta) as Record<string, unknown> }),
      ...(message.parts === undefined ? {} : { parts: clone(message.parts) as StoredMessagePart[] }),
      ...(message.turnId === undefined ? {} : { turnId: message.turnId }),
      ...(message.requestId === undefined ? {} : { requestId: message.requestId }),
      createdAt: message.createdAt,
    };
  }
  return {
    index: message.index,
    role: message.role,
    content: message.content,
    ...(message.model === undefined ? {} : { model: message.model }),
    ...(message.parts === undefined ? {} : { parts: clone(message.parts) as StoredMessagePart[] }),
    createdAt: message.createdAt,
    ...(message.requestId === undefined ? {} : { requestId: message.requestId }),
    ...(message.turnId === undefined ? {} : { turnId: message.turnId }),
    ...(message.blocks === undefined ? {} : { blocks: clone(message.blocks) as ContentBlock[] }),
    ...(message.responseRef === undefined ? {} : { responseRef: message.responseRef }),
    ...(message.toolCalls === undefined ? {} : { toolCalls: clone(message.toolCalls) as StoredToolCallEntry[] }),
  };
}

/** Direct single-message projection using persisted `tool.callId` (zero cross-page `providerIds` scan). */
export function projectMessageViewDirect(message: StoredMessage): MessageView | null {
  if (message.role === 'system') return null;
  if (message.role === 'tool') {
    const callRef = message.callRef ?? '';
    const callId = message.callId;
    if (typeof callId !== 'string' || callId.length === 0) throw new ServiceError('corrupt-session', 503);
    return {
      index: message.index,
      role: 'tool',
      content: message.content,
      ...(message.parts === undefined ? {} : { parts: clone(message.parts) as StoredMessagePart[] }),
      callRef,
      callId,
      name: message.name ?? '',
      isError: message.isError ?? false,
      ...(message.turnId === undefined ? {} : { turnId: message.turnId }),
    };
  }
  if (message.role === 'event') {
    return {
      index: message.index,
      role: 'event',
      ...(message.event === undefined ? {} : { event: message.event }),
      content: message.content,
      ...(message.meta === undefined ? {} : { meta: clone(message.meta) as Record<string, unknown> }),
      ...(message.parts === undefined ? {} : { parts: clone(message.parts) as StoredMessagePart[] }),
      ...(message.turnId === undefined ? {} : { turnId: message.turnId }),
      ...(message.requestId === undefined ? {} : { requestId: message.requestId }),
      createdAt: message.createdAt,
    };
  }
  return {
    index: message.index,
    role: message.role,
    content: message.content,
    ...(message.model === undefined ? {} : { model: message.model }),
    ...(message.parts === undefined ? {} : { parts: clone(message.parts) as StoredMessagePart[] }),
    createdAt: message.createdAt,
    ...(message.requestId === undefined ? {} : { requestId: message.requestId }),
    ...(message.turnId === undefined ? {} : { turnId: message.turnId }),
    ...(message.blocks === undefined ? {} : { blocks: clone(message.blocks) as ContentBlock[] }),
    ...(message.responseRef === undefined ? {} : { responseRef: message.responseRef }),
    ...(message.toolCalls === undefined ? {} : { toolCalls: clone(message.toolCalls) as StoredToolCallEntry[] }),
  };
}

export function projectMessageViews(messages: readonly StoredMessage[]): (MessageView | null)[] {
  const providerIds = new Map<string, string>();
  return messages.map(msg => {
    if (msg.role === 'assistant') {
      for (const call of msg.toolCalls ?? []) providerIds.set(call.callRef, call.id);
    }
    return projectMessageView(msg, providerIds);
  });
}

export function projectMessagePage(messages: readonly StoredMessage[], limit: number, cursor: number): MessagePage {
  const visible: MessageView[] = [];
  for (const view of projectMessageViews(messages)) {
    if (view !== null && view.index >= cursor) visible.push(view);
  }
  const items = visible.slice(0, limit);
  if (visible.length <= limit) return { items };
  return { items, cursor: items[items.length - 1]!.index + 1 };
}

function invalidArgs(field?: string): ServiceError {
  return new ServiceError('invalid-arguments', 400, field === undefined ? undefined : { field });
}

function isSafeIntInRange(value: unknown, min: number, max: number): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= min && value <= max;
}

/** Resolve target conversationId on `branchRecords` (defaulting to that branch's `session:meta.foregroundConversationId`)
 *  and verify `conversation:<cid>` exists in `branchRecords` (`404 conversation-not-found`). */
export function resolveBranchConversationId(
  branchRecords: ReadonlyMap<string, unknown>,
  requestedCid?: string,
): string {
  if (requestedCid !== undefined && (typeof requestedCid !== 'string' || requestedCid.length === 0)) {
    throw invalidArgs('conversationId');
  }
  const cid = requestedCid ?? parseSessionMeta(branchRecords.get(SESSION_META_KEY)).foregroundConversationId;
  if (!branchRecords.has(conversationKey(cid))) {
    throw new ServiceError('conversation-not-found', 404, { conversationId: cid });
  }
  return cid;
}

function lowerBound(arr: readonly number[], target: number): number {
  let lo = 0;
  let hi = arr.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (arr[mid]! < target) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

function upperBound(arr: readonly number[], target: number): number {
  let lo = 0;
  let hi = arr.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (arr[mid]! <= target) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

/** Indexed range pagination (`latest` / `before` / `after` / `around`) with compact UTF-8 JSON `maxBytes`,
 *  gapless `around` expansion, 1-item progress floor, and exact saturating `hasOlder`/`hasNewer`.
 *  Only `pread`s the messages actually packed into the returned page. */
export function projectMessagesPage(params: {
  readonly records: ReadonlyMap<string, unknown>;
  readonly branchId: string | null;
  readonly commitSeq: number;
  readonly options?: MessagesPageOptions;
}): MessagesPage {
  const { records, branchId, commitSeq } = params;
  const options = params.options ?? {};
  if (!isJsonObject(options)) throw invalidArgs();

  const mode = options.mode ?? 'latest';
  if (mode !== 'latest' && mode !== 'before' && mode !== 'after' && mode !== 'around') {
    throw invalidArgs('mode');
  }

  let maxBytes: number | null = null;
  if (options.maxBytes !== undefined && options.maxBytes !== null) {
    if (!isSafeIntInRange(options.maxBytes, 1, Number.MAX_SAFE_INTEGER)) {
      throw invalidArgs('maxBytes');
    }
    maxBytes = options.maxBytes;
  }

  let limit = DEFAULT_MESSAGES_PAGE_LIMIT;
  let anchorIndex = 0;
  let aroundBefore = 0;
  let aroundAfter = 0;

  if (mode === 'latest') {
    if (options.index !== undefined || options.before !== undefined || options.after !== undefined) {
      throw invalidArgs();
    }
    if (options.limit !== undefined) {
      if (!isSafeIntInRange(options.limit, 1, MAX_MESSAGES_PAGE_LIMIT)) throw invalidArgs('limit');
      limit = options.limit;
    }
  } else if (mode === 'before' || mode === 'after') {
    if (options.before !== undefined || options.after !== undefined) throw invalidArgs();
    if (!isSafeIntInRange(options.index, 0, Number.MAX_SAFE_INTEGER)) throw invalidArgs('index');
    anchorIndex = options.index;
    if (options.limit !== undefined) {
      if (!isSafeIntInRange(options.limit, 1, MAX_MESSAGES_PAGE_LIMIT)) throw invalidArgs('limit');
      limit = options.limit;
    }
  } else {
    if (options.limit !== undefined) throw invalidArgs('limit');
    if (!isSafeIntInRange(options.index, 0, Number.MAX_SAFE_INTEGER)) throw invalidArgs('index');
    anchorIndex = options.index;
    if (options.before !== undefined) {
      if (!isSafeIntInRange(options.before, 0, MAX_MESSAGES_PAGE_LIMIT)) throw invalidArgs('before');
      aroundBefore = options.before;
    }
    if (options.after !== undefined) {
      if (!isSafeIntInRange(options.after, 0, MAX_MESSAGES_PAGE_LIMIT)) throw invalidArgs('after');
      aroundAfter = options.after;
    }
  }

  const cid = resolveBranchConversationId(records, options.conversationId);

  // Collect sorted visible physical message indices without reading message bodies when metaView is attached.
  const visibleIndices: number[] = [];
  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    for (const slot of metaView.messagesForConversation(cid)) {
      if (slot.meta.role === 'system') continue;
      visibleIndices.push(slot.meta.index);
    }
  } else {
    const prefix = messagePrefixFor(cid);
    const rawIndices: number[] = [];
    for (const key of records.keys()) {
      if (!key.startsWith(prefix)) continue;
      const parsed = parseMessageKey(key);
      if (parsed !== null) rawIndices.push(parsed.index);
    }
    rawIndices.sort((a, b) => a - b);
    for (const idx of rawIndices) {
      const raw = records.get(messageKey(cid, idx));
      if (!isJsonObject(raw)) continue;
      if (raw.role === 'system') continue;
      visibleIndices.push(idx);
    }
  }

  const totalMessages = visibleIndices.length;
  if (totalMessages === 0) {
    return {
      conversationId: cid,
      branchId,
      commitSeq,
      totalMessages: 0,
      items: [],
      hasOlder: false,
      hasNewer: false,
    };
  }

  const minIdx = visibleIndices[0]!;
  const maxIdx = visibleIndices[totalMessages - 1]!;

  // Determine ordered candidate physical indices to inspect/pread one-by-one.
  const candidates: number[] = [];
  if (mode === 'latest') {
    const start = Math.max(0, totalMessages - limit);
    for (let i = totalMessages - 1; i >= start; i -= 1) {
      candidates.push(visibleIndices[i]!);
    }
  } else if (mode === 'before') {
    const end = lowerBound(visibleIndices, anchorIndex); // count of indices < anchorIndex
    const start = Math.max(0, end - limit);
    for (let i = end - 1; i >= start; i -= 1) {
      candidates.push(visibleIndices[i]!);
    }
  } else if (mode === 'after') {
    const start = upperBound(visibleIndices, anchorIndex); // first index > anchorIndex
    const end = Math.min(totalMessages, start + limit);
    for (let i = start; i < end; i += 1) {
      candidates.push(visibleIndices[i]!);
    }
  } else {
    // around: target inclusive range [saturating_sub(anchorIndex, aroundBefore) ..= saturating_add(anchorIndex, aroundAfter)]
    const low = Math.max(0, anchorIndex - aroundBefore);
    const high = Math.min(Number.MAX_SAFE_INTEGER, anchorIndex + aroundAfter);
    const loPos = lowerBound(visibleIndices, low);
    const hiPos = upperBound(visibleIndices, high); // exclusive
    if (loPos < hiPos) {
      const windowSlice = visibleIndices.slice(loPos, hiPos);
      const winMin = windowSlice[0]!;
      const winMax = windowSlice[windowSlice.length - 1]!;
      if (anchorIndex > winMax) {
        // Anchor is past the end of the window -> fill leftward contiguously from winMax.
        for (let i = windowSlice.length - 1; i >= 0; i -= 1) {
          candidates.push(windowSlice[i]!);
        }
      } else if (anchorIndex < winMin) {
        // Anchor is before the start of the window -> fill rightward contiguously from winMin.
        for (let i = 0; i < windowSlice.length; i += 1) {
          candidates.push(windowSlice[i]!);
        }
      } else {
        const winSet = new Set(windowSlice);
        if (winSet.has(anchorIndex)) {
          candidates.push(anchorIndex);
        }
        const maxDist = Math.max(anchorIndex - winMin, winMax - anchorIndex);
        for (let d = 1; d <= maxDist; d += 1) {
          const left = anchorIndex - d;
          if (left >= winMin && winSet.has(left)) candidates.push(left);
          const right = anchorIndex + d;
          if (right <= winMax && winSet.has(right)) candidates.push(right);
        }
      }
    }
  }

  // Lazily materialize & pack candidates with compact UTF-8 JSON byte limit, immediate stop, and 1-item floor.
  const items: MessageView[] = [];
  let usedBytes = 0;
  for (const idx of candidates) {
    const key = messageKey(cid, idx);
    const raw = records.get(key);
    if (raw === undefined) continue;
    const stored = parseStoredMessage(key, cid, raw);
    const view = projectMessageViewDirect(stored);
    if (view === null) continue;
    if (maxBytes !== null) {
      const size = Buffer.byteLength(JSON.stringify(view), 'utf8');
      if (items.length > 0 && usedBytes + size > maxBytes) {
        break;
      }
      items.push(view);
      usedBytes += size;
      if (usedBytes >= maxBytes) {
        break;
      }
    } else {
      items.push(view);
    }
  }

  items.sort((a, b) => a.index - b.index);

  let hasOlder: boolean;
  let hasNewer: boolean;
  if (items.length > 0) {
    hasOlder = items[0]!.index > minIdx;
    hasNewer = items[items.length - 1]!.index < maxIdx;
  } else if (mode === 'before') {
    hasOlder = false;
    hasNewer = anchorIndex <= maxIdx;
  } else if (mode === 'after') {
    hasOlder = anchorIndex >= minIdx;
    hasNewer = false;
  } else {
    // around with empty window and totalMessages > 0
    const low = Math.max(0, anchorIndex - aroundBefore);
    const high = Math.min(Number.MAX_SAFE_INTEGER, anchorIndex + aroundAfter);
    hasOlder = low > minIdx;
    hasNewer = high < maxIdx;
  }

  return {
    conversationId: cid,
    branchId,
    commitSeq,
    totalMessages,
    items,
    hasOlder,
    hasNewer,
  };
}

/** Lightweight neutral message outline pagination.
 *  Performs ZERO `journal.jsonl` body `pread`s when `SecondaryMetaIndex` (`BranchMetaView`) is attached. */
export function projectMessageSummaries(params: {
  readonly records: ReadonlyMap<string, unknown>;
  readonly branchId: string | null;
  readonly commitSeq: number;
  readonly options?: MessageSummariesOptions;
}): MessageSummaryPage {
  const { records, branchId, commitSeq } = params;
  const options = params.options ?? {};
  if (!isJsonObject(options)) throw invalidArgs();

  let roleSet: ReadonlySet<MessageRole> | null = null;
  if (options.roles !== undefined) {
    if (!Array.isArray(options.roles)) throw invalidArgs('roles');
    const set = new Set<MessageRole>();
    for (const r of options.roles) {
      if (typeof r !== 'string' || !VALID_MESSAGE_ROLES.has(r)) throw invalidArgs('roles');
      set.add(r as MessageRole);
    }
    roleSet = set;
  }

  const cursor = options.cursor ?? 0;
  if (!isSafeIntInRange(cursor, 0, Number.MAX_SAFE_INTEGER)) throw invalidArgs('cursor');

  const limit = options.limit ?? DEFAULT_MESSAGE_SUMMARIES_LIMIT;
  if (!isSafeIntInRange(limit, 1, MAX_MESSAGE_SUMMARIES_LIMIT)) throw invalidArgs('limit');

  const maxPreviewChars = options.maxPreviewChars ?? DEFAULT_SUMMARY_PREVIEW_CHARS;
  if (!isSafeIntInRange(maxPreviewChars, 0, MAX_SUMMARY_PREVIEW_CHARS)) throw invalidArgs('maxPreviewChars');

  const cid = resolveBranchConversationId(records, options.conversationId);

  const metaView = getBranchMetaView(records);
  if (metaView !== undefined) {
    const visible = metaView.messagesForConversation(cid).filter(
      slot => slot.meta.role !== 'system',
    );
    const totalMessages = visible.length;
    const matching = roleSet === null
      ? visible
      : visible.filter(slot => roleSet!.has(slot.meta.role));
    const totalMatching = matching.length;
    if (cursor >= totalMatching) {
      return {
        conversationId: cid,
        branchId,
        commitSeq,
        totalMessages,
        totalMatching,
        items: [],
        nextCursor: null,
      };
    }
    const slice = matching.slice(cursor, cursor + limit);
    const items: MessageSummary[] = slice.map(slot => {
      const m = slot.meta;
      const preview = truncateCodePoints(m.preview, maxPreviewChars);
      return {
        index: m.index,
        role: m.role,
        turnId: m.turnId,
        createdAt: m.role === 'tool' ? null : m.createdAt,
        hasToolCalls: m.hasToolCalls,
        toolCallCount: m.toolCallCount,
        contentBytes: m.contentBytes,
        preview,
        ...(m.role === 'event' && m.event !== undefined ? { event: m.event } : {}),
        ...(m.role === 'tool'
          ? {
              callRef: m.callRef ?? '',
              name: m.name ?? '',
              isError: m.isError === true,
            }
          : {}),
      };
    });
    const nextCursor = cursor + items.length < totalMatching ? cursor + items.length : null;
    return {
      conversationId: cid,
      branchId,
      commitSeq,
      totalMessages,
      totalMatching,
      items,
      nextCursor,
    };
  }

  // Fallback for plain Map without attached BranchMetaView.
  const prefix = messagePrefixFor(cid);
  const rawMsgs: StoredMessage[] = [];
  for (const key of records.keys()) {
    if (!key.startsWith(prefix)) continue;
    const raw = records.get(key);
    if (raw === undefined) continue;
    const parsed = parseStoredMessage(key, cid, raw);
    if (parsed.role === 'system') continue;
    rawMsgs.push(parsed);
  }
  rawMsgs.sort((a, b) => a.index - b.index);
  const totalMessages = rawMsgs.length;
  const matching = roleSet === null ? rawMsgs : rawMsgs.filter(m => roleSet!.has(m.role));
  const totalMatching = matching.length;
  if (cursor >= totalMatching) {
    return {
      conversationId: cid,
      branchId,
      commitSeq,
      totalMessages,
      totalMatching,
      items: [],
      nextCursor: null,
    };
  }
  const slice = matching.slice(cursor, cursor + limit);
  const items: MessageSummary[] = slice.map(msg => {
    const { contentBytes, preview } = extractMessagePreviewAndBytes(
      msg as unknown as Record<string, unknown>,
      maxPreviewChars,
    );
    const toolCalls = msg.toolCalls ?? [];
    return {
      index: msg.index,
      role: msg.role,
      turnId: msg.turnId ?? null,
      createdAt: msg.role === 'tool' ? null : (typeof msg.createdAt === 'string' ? msg.createdAt : null),
      hasToolCalls: toolCalls.length > 0,
      toolCallCount: toolCalls.length,
      contentBytes,
      preview,
      ...(msg.role === 'event' && msg.event !== undefined ? { event: msg.event } : {}),
      ...(msg.role === 'tool'
        ? {
            callRef: msg.callRef ?? '',
            name: msg.name ?? '',
            isError: msg.isError === true,
          }
        : {}),
    };
  });
  const nextCursor = cursor + items.length < totalMatching ? cursor + items.length : null;
  return {
    conversationId: cid,
    branchId,
    commitSeq,
    totalMessages,
    totalMatching,
    items,
    nextCursor,
  };
}
