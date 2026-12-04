/** Pure synchronous activity projection for Conversations, Requests, and live runtime state (zero IAM). */
import type { ReasoningEffort } from '../definitions/configOptions.js';
import { ServiceError } from '../errors/serviceError.js';
import {
  CONVERSATION_PREFIX,
  parseConversationRecord,
  parseSessionMeta,
  SESSION_META_KEY,
  type ConversationLifecycle,
  type PauseReason,
  type ReActPhase,
} from '../records/conversation.js';
import { ATTEMPT_PREFIX, parseAttemptKey, uniqueAttemptForms } from '../records/attempt.js';
import { getBranchMetaView } from '../records/branchMetaView.js';
import { loadTaskBoard, type TaskBoardSummary } from '../records/taskBoard.js';
import { resolveEffectiveEffort } from '../runtime/context/selection.js';
import { clone, isJsonObject } from '../util/json.js';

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
  readonly model: string;
  readonly effort?: ReasoningEffort;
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
  const metaView = getBranchMetaView(records);

  const requests: ActivityRequest[] = [];
  const modelCallsByConv = new Map<string, number>();
  const toolCallsByConv = new Map<string, number>();

  if (metaView !== undefined) {
    // O(working_set) projection using SecondaryMetaIndex (zero historical request/attempt/call preads).
    const forms: Array<{ id: string; requestRef: string; number: number; value: { status: string; digest: string } }> = [];
    for (const slot of metaView.attempts()) {
      if (slot.meta.number < 1) continue;
      forms.push({
        id: slot.meta.key,
        requestRef: slot.meta.ref,
        number: slot.meta.number,
        value: { status: slot.meta.status, digest: slot.digest },
      });
    }
    const attemptsByReq = new Map<string, Array<{ number: number; status: string }>>();
    for (const form of uniqueAttemptForms(forms)) {
      const list = attemptsByReq.get(form.requestRef) ?? [];
      list.push({ number: form.number, status: form.value.status });
      attemptsByReq.set(form.requestRef, list);
    }
    for (const list of attemptsByReq.values()) {
      list.sort((a, b) => a.number - b.number);
    }

    for (const slot of metaView.requests()) {
      const requestRef = slot.meta.requestRef;
      const ownerCid = slot.meta.conversationId;
      const attempts = attemptsByReq.get(requestRef) ?? [];
      if (ownerCid !== null) {
        modelCallsByConv.set(ownerCid, (modelCallsByConv.get(ownerCid) ?? 0) + attempts.length);
      }
      const latest = attempts.at(-1);
      let status: RequestStage = 'pending';
      if (attempts.some(a => a.status === 'succeeded') || slot.meta.hasResult) status = 'completed';
      else if (latest?.status === 'cancelled') status = 'cancelled';
      else if (latest?.status === 'failed') status = 'failed';
      else if (latest?.status === 'pending') status = runtime?.activeRequests?.has(requestRef) ? 'running' : 'unknown';

      if (conversationId === undefined || ownerCid === conversationId) {
        requests.push({
          requestRef,
          purpose: slot.meta.purpose || 'turn',
          status,
          conversationId: ownerCid,
        });
      }
    }

    for (const slot of metaView.calls()) {
      const cid = slot.meta.conversationId;
      if (cid.length > 0) {
        toolCallsByConv.set(cid, (toolCallsByConv.get(cid) ?? 0) + 1);
      }
    }
  } else {
    // Index latest attempt status per requestRef
    const forms: Array<{ id: string; requestRef: string; number: number; value: Record<string, unknown> }> = [];
    for (const key of records.keys()) {
      if (!key.startsWith(ATTEMPT_PREFIX)) continue;
      const value = records.get(key);
      if (!isJsonObject(value)) continue;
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
    for (const list of attemptsByReq.values()) {
      list.sort((a, b) => a.number - b.number);
    }

    // Project requests
    for (const key of records.keys()) {
      if (!key.startsWith('request:')) continue;
      const value = records.get(key);
      if (!isJsonObject(value)) continue;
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
    for (const key of records.keys()) {
      if (!key.startsWith('call:')) continue;
      const value = records.get(key);
      if (!isJsonObject(value)) continue;
      if (typeof value.conversationId === 'string') {
        toolCallsByConv.set(value.conversationId, (toolCallsByConv.get(value.conversationId) ?? 0) + 1);
      }
    }
  }

  const conversations: ActivityConversation[] = [];
  for (const key of records.keys()) {
    if (!key.startsWith(CONVERSATION_PREFIX)) continue;
    const cid = key.slice(CONVERSATION_PREFIX.length);
    const value = records.get(key);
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
    const effectiveEffort = resolveEffectiveEffort(rec.activeBinding);
    conversations.push({
      conversationId: cid,
      parentId: rec.parentId,
      profileKey: rec.profileKey,
      model: rec.activeBinding.model,
      ...(effectiveEffort === null ? {} : { effort: effectiveEffort }),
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
