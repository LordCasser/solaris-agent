/** Pure synchronous activity projection for Conversations, Requests, and live runtime state (zero IAM). */
import { ServiceError } from '../../errors/serviceError.js';
import {
  CONVERSATION_PREFIX,
  parseConversationRecord,
  parseSessionMeta,
  SESSION_META_KEY,
  type ConversationLifecycle,
  type PauseReason,
  type ReActPhase,
} from '../../records/conversation.js';
import { ATTEMPT_PREFIX, parseAttemptKey, uniqueAttemptForms } from '../../records/attempt.js';
import { loadTaskBoard, type TaskBoardSummary } from '../../records/taskBoard.js';
import { clone, isJsonObject } from '../../util/json.js';

export type RequestStage = 'pending' | 'running' | 'unknown' | 'completed' | 'failed' | 'cancelled';

export type ActivityRequest = {
  readonly requestRef: string;
  readonly purpose: string;
  readonly status: RequestStage;
  readonly conversationId: string | null;
};

export type ActivityConversation = {
  readonly conversationId: string;
  readonly parentId: string | null;
  readonly profileKey: string;
  readonly depth: number;
  readonly lifecycle: ConversationLifecycle;
  readonly pauseReason?: PauseReason;
  readonly pauseNote?: string;
  readonly phase: ReActPhase;
  readonly activeTurnId: string | null;
  readonly modelCalls: number;
  readonly toolCalls: number;
  readonly pendingInteractions: number;
  readonly activeHeadline: string | null;
  readonly taskBoard?: TaskBoardSummary;
  readonly metadata?: Record<string, unknown>;
};

export type ActivityRuntime = {
  readonly phases?: ReadonlyMap<string, ReActPhase>;
  readonly activeRequests?: ReadonlySet<string>;
  readonly pendingInteractionsByConv?: ReadonlyMap<string, number>;
};

export type ActivityView = {
  readonly sessionId: string;
  readonly commitSeq: number;
  readonly conversations: ActivityConversation[];
  readonly requests: ActivityRequest[];
};

export function projectActivityView(
  records: ReadonlyMap<string, unknown>,
  commitSeq: number,
  runtime?: ActivityRuntime,
  conversationId?: string,
): ActivityView {
  const meta = parseSessionMeta(records.get(SESSION_META_KEY));

  // Index latest attempt status per requestRef
  const forms: Array<{ id: string; requestRef: string; number: number; value: Record<string, unknown> }> = [];
  for (const [key, value] of records) {
    if (!key.startsWith(ATTEMPT_PREFIX) || !isJsonObject(value)) continue;
    const identity = parseAttemptKey(key);
    if (identity === null || typeof value.number !== 'number') continue;
    forms.push({ id: key, requestRef: identity.requestRef, number: identity.number ?? value.number, value });
  }
  const attemptsByReq = new Map<string, Array<{ number: number; status: string }>>();
  for (const form of uniqueAttemptForms(forms)) {
    const list = attemptsByReq.get(form.requestRef) ?? [];
    list.push({ number: form.number, status: String(form.value.status) });
    attemptsByReq.set(form.requestRef, list);
  }

  // Project requests
  const requests: ActivityRequest[] = [];
  const modelCallsByConv = new Map<string, number>();
  for (const [key, value] of records) {
    if (!key.startsWith('request:') || !isJsonObject(value)) continue;
    const requestRef = key.slice('request:'.length);
    const ownerCid = isJsonObject(value.owner) && typeof value.owner.conversationId === 'string'
      ? value.owner.conversationId
      : null;
    const attempts = attemptsByReq.get(requestRef) ?? [];
    if (ownerCid !== null) {
      modelCallsByConv.set(ownerCid, (modelCallsByConv.get(ownerCid) ?? 0) + attempts.length);
    }
    const latest = attempts.at(-1);
    let status: RequestStage = 'pending';
    if (attempts.some(a => a.status === 'succeeded') || value.result !== undefined) status = 'completed';
    else if (latest?.status === 'cancelled') status = 'cancelled';
    else if (latest?.status === 'failed') status = 'failed';
    else if (latest?.status === 'pending') status = runtime?.activeRequests?.has(requestRef) ? 'running' : 'unknown';

    if (conversationId === undefined || ownerCid === conversationId) {
      requests.push({
        requestRef,
        purpose: typeof value.purpose === 'string' ? value.purpose : 'turn',
        status,
        conversationId: ownerCid,
      });
    }
  }

  // Count tool calls per conversation
  const toolCallsByConv = new Map<string, number>();
  for (const [key, value] of records) {
    if (!key.startsWith('call:') || !isJsonObject(value)) continue;
    if (typeof value.conversationId === 'string') {
      toolCallsByConv.set(value.conversationId, (toolCallsByConv.get(value.conversationId) ?? 0) + 1);
    }
  }

  const conversations: ActivityConversation[] = [];
  for (const [key, value] of records) {
    if (!key.startsWith(CONVERSATION_PREFIX)) continue;
    const cid = key.slice(CONVERSATION_PREFIX.length);
    const rec = parseConversationRecord(cid, value);
    if (conversationId !== undefined && cid !== conversationId) continue;
    const defaultPhase: ReActPhase =
      rec.lifecycle === 'closed'
        ? 'Closed'
        : rec.lifecycle === 'paused'
          ? 'Paused'
          : rec.lifecycle === 'active'
            ? 'Sampling'
            : 'Idle';
    const board = loadTaskBoard(records, cid);
    conversations.push({
      conversationId: cid,
      parentId: rec.parentId,
      profileKey: rec.profileKey,
      depth: rec.depth,
      lifecycle: rec.lifecycle,
      ...(rec.pauseReason === undefined ? {} : { pauseReason: rec.pauseReason }),
      ...(rec.pauseNote === undefined ? {} : { pauseNote: rec.pauseNote }),
      phase: runtime?.phases?.get(cid) ?? defaultPhase,
      activeTurnId: rec.activeTurnId,
      modelCalls: modelCallsByConv.get(cid) ?? 0,
      toolCalls: toolCallsByConv.get(cid) ?? 0,
      pendingInteractions: runtime?.pendingInteractionsByConv?.get(cid) ?? 0,
      activeHeadline: board?.activeHeadline ?? null,
      ...(board === null ? {} : { taskBoard: clone(board.summary) }),
      ...(rec.metadata === undefined ? {} : { metadata: clone(rec.metadata) }),
    });
  }

  if (conversationId !== undefined && conversations.length === 0) {
    throw new ServiceError('conversation-not-found', 404, { conversationId });
  }

  return {
    sessionId: meta.sessionId,
    commitSeq,
    conversations,
    requests,
  };
}
