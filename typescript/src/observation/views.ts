/** Pure synchronous read-only projections of Session, Conversation, Turn, and Message views (zero IAM). */
import { ServiceError } from '../errors/serviceError.js';
import type { ContentBlock, StoredMessagePart } from '../llm/types.js';
import type {
  ConversationRecord,
  SessionMetaRecord,
  StoredMessage,
  StoredToolCallEntry,
  TurnRecord,
} from '../records/conversation.js';
import type { PublicDiagnostics } from '../llm/attempt.js';
import { clone } from '../util/json.js';

const RETRYABLE_FAILURES: ReadonlySet<string> = new Set(['transport', 'rate-limit', 'incomplete-stream']);

const MODEL_FAILURES: ReadonlySet<string> = new Set([
  'transport', 'rate-limit', 'incomplete-stream', 'model-error', 'model-auth',
  'invalid-request', 'invalid-stream', 'invalid-usage', 'context-overflow',
  'context-budget', 'model-output-too-large', 'model-stream-too-large',
  'unsupported-finish-reason', 'protocol-closed',
]);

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
  readonly maxSessionTokens: number | null;
  readonly activeConversations: number;
  readonly pendingInteractions: number;
  readonly branch: { readonly branchId: string; readonly head: string } | null;
  readonly implementation?: ImplementationView;
  readonly metadata?: Record<string, unknown>;
};

export type MessageView = {
  readonly index: number;
  readonly role: 'user' | 'assistant' | 'tool' | 'system';
  readonly kind?: 'interrupt';
  readonly content: string;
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
  readonly synthetic?: true;
};

export type MessagePage = {
  readonly items: MessageView[];
  readonly cursor?: number;
};

export type TurnResultView =
  | { readonly status: 'running'; readonly turnId: string }
  | { readonly status: 'completed'; readonly turnId: string; readonly output: unknown; readonly outputKind?: 'reply' | 'contract' }
  | { readonly status: 'failed'; readonly turnId: string; readonly code: string; readonly details?: PublicDiagnostics | Record<string, unknown>; readonly retryable?: boolean }
  | { readonly status: 'cancelled'; readonly turnId: string };

export function projectSessionView(params: {
  readonly meta: SessionMetaRecord;
  readonly conversations: readonly ConversationRecord[];
  readonly pendingInteractions: number;
  readonly branch: { readonly branchId: string; readonly head: string } | null;
  readonly implementation?: ImplementationView | null;
}): SessionView {
  const { meta, conversations, pendingInteractions, branch, implementation } = params;
  return {
    sessionId: meta.sessionId,
    schemaVersion: meta.schemaVersion,
    rootConversationId: meta.rootConversationId,
    foregroundConversationId: meta.foregroundConversationId,
    createdAt: meta.createdAt,
    maxSessionTokens: meta.maxSessionTokens ?? null,
    activeConversations: conversations.filter(c => c.lifecycle === 'active').length,
    pendingInteractions,
    branch,
    ...(implementation ? { implementation } : {}),
    ...(meta.metadata === undefined ? {} : { metadata: clone(meta.metadata) }),
  };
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
  if (turn.status === 'cancelled') return { status: 'cancelled', turnId: turn.turnId };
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
  if (message.role === 'system' && message.kind !== 'interrupt') return null;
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
      ...(message.synthetic === true ? { synthetic: true as const } : {}),
    };
  }
  return {
    index: message.index,
    role: message.role,
    content: message.content,
    ...(message.model === undefined ? {} : { model: message.model }),
    ...(message.parts === undefined ? {} : { parts: clone(message.parts) as StoredMessagePart[] }),
    createdAt: message.createdAt,
    ...(message.kind === undefined ? {} : { kind: message.kind }),
    ...(message.requestId === undefined ? {} : { requestId: message.requestId }),
    ...(message.turnId === undefined ? {} : { turnId: message.turnId }),
    ...(message.blocks === undefined ? {} : { blocks: clone(message.blocks) as ContentBlock[] }),
    ...(message.responseRef === undefined ? {} : { responseRef: message.responseRef }),
    ...(message.toolCalls === undefined ? {} : { toolCalls: message.toolCalls.map(c => ({ ...c })) }),
    ...(message.synthetic === true ? { synthetic: true as const } : {}),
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
