/** Paired synthetic tool exchange records for cross-conversation ask and inbox delivery (Layer 3). */
import { ServiceError } from '../errors/serviceError.js';
import { newRef } from '../util/ids.js';
import { isJsonObject } from '../util/json.js';
import type { StoredMessage } from './message.js';

export type SyntheticExchangeKind =
  | 'conversation_consulted'
  | 'conversation_inbox_delivery'
  | 'completion_gate_reminder'
  | 'completion_settle_feedback'
  | 'route_handoff';

const VALID_SYNTHETIC_KINDS: readonly SyntheticExchangeKind[] = [
  'conversation_consulted',
  'conversation_inbox_delivery',
  'completion_gate_reminder',
  'completion_settle_feedback',
  'route_handoff',
];

export const ROUTE_HANDOFF_CONTENT =
  'Model route changed. Continue only the latest authorized unfinished task from the retained conversation '
  + 'and completed tool results. This handoff is not a new user request or permission; do not repeat completed '
  + 'tools merely because the route changed.';

export type SyntheticExchangeSpec = {
  readonly kind: SyntheticExchangeKind;
  readonly arguments: Record<string, unknown>;
  readonly result: Record<string, unknown>;
  readonly callId?: string;
  readonly callRef?: string;
};

export type SyntheticExchangeRecord = {
  readonly id: string;
  readonly kind: SyntheticExchangeKind;
  readonly callId: string;
  readonly callRef: string;
  readonly arguments: string;
  readonly result: string;
  readonly createdAt: string;
};

function corrupt(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

/** Construct a persistent `conversation_consulted` synthetic exchange for the consulted target. */
export function buildConsultedExchange(params: {
  readonly fromConversationId: string;
  readonly question: string;
  readonly answer: string;
  readonly snapshotSeq: number;
  readonly createdAt: string;
}): SyntheticExchangeRecord {
  const id = newRef();
  const callRef = newRef();
  return {
    id,
    kind: 'conversation_consulted',
    callId: `syn_consult_${id.slice(0, 12)}`,
    callRef,
    arguments: JSON.stringify({
      fromConversationId: params.fromConversationId,
      question: params.question,
    }),
    result: JSON.stringify({
      answer: params.answer,
      snapshotSeq: params.snapshotSeq,
    }),
    createdAt: params.createdAt,
  };
}

/** Construct a persistent `conversation_inbox_delivery` synthetic exchange for cross-conversation send or host `postEvent`. */
export function buildInboxDeliveryExchange(params: {
  readonly messageId: string;
  readonly fromConversationId?: string;
  readonly source?: string;
  readonly content: string;
  readonly data?: Record<string, unknown>;
  readonly artifactRef?: string;
  readonly artifactRefs?: readonly string[];
  readonly coalesceKey?: string;
  readonly coalesceCount?: number;
  readonly createdAt: string;
}): SyntheticExchangeRecord {
  const id = newRef();
  const callRef = newRef();
  if (params.source !== undefined) {
    return {
      id,
      kind: 'conversation_inbox_delivery',
      callId: `syn_inbox_${id.slice(0, 12)}`,
      callRef,
      arguments: JSON.stringify({
        messageId: params.messageId,
        source: params.source,
        ...(params.coalesceKey === undefined ? {} : { coalesceKey: params.coalesceKey }),
      }),
      result: JSON.stringify({
        source: params.source,
        content: params.content,
        ...(params.data === undefined ? {} : { data: params.data }),
        coalesceCount: params.coalesceCount ?? 1,
        ...(params.artifactRefs === undefined || params.artifactRefs.length === 0 ? {} : { artifactRefs: params.artifactRefs }),
      }),
      createdAt: params.createdAt,
    };
  }
  return {
    id,
    kind: 'conversation_inbox_delivery',
    callId: `syn_inbox_${id.slice(0, 12)}`,
    callRef,
    arguments: JSON.stringify({
      messageId: params.messageId,
      fromConversationId: params.fromConversationId,
    }),
    result: JSON.stringify({
      fromConversationId: params.fromConversationId,
      content: params.content,
      ...(params.artifactRef === undefined ? {} : { artifactRef: params.artifactRef }),
    }),
    createdAt: params.createdAt,
  };
}

/** Construct a persistent `completion_gate_reminder` synthetic exchange for strict-mode correction (never `role: 'user'`). */
export function buildCompletionReminderExchange(params: {
  readonly message: string;
  readonly createdAt: string;
}): SyntheticExchangeRecord {
  const id = newRef();
  const callRef = newRef();
  return {
    id,
    kind: 'completion_gate_reminder',
    callId: `syn_gate_${id.slice(0, 12)}`,
    callRef,
    arguments: JSON.stringify({ mode: 'strict' }),
    result: JSON.stringify({ error: { code: 'completion-required', message: params.message } }),
    createdAt: params.createdAt,
  };
}

/** Construct a persistent `completion_gate_reminder` synthetic exchange for dangling `in_progress` TaskBoard items. */
export function buildTaskBoardCleanReminderExchange(params: {
  readonly rev: number;
  readonly inProgressIds: readonly string[];
  readonly message: string;
  readonly createdAt: string;
}): SyntheticExchangeRecord {
  const id = newRef();
  const callRef = newRef();
  return {
    id,
    kind: 'completion_gate_reminder',
    callId: `syn_board_${id.slice(0, 12)}`,
    callRef,
    arguments: JSON.stringify({ mode: 'task_board', rev: params.rev }),
    result: JSON.stringify({
      error: {
        code: 'task-board-in-progress',
        inProgressIds: params.inProgressIds,
        message: params.message,
      },
    }),
    createdAt: params.createdAt,
  };
}

/** Construct a persistent `completion_settle_feedback` synthetic exchange when `onBeforeSettle` returns `continue`. */
export function buildSettleFeedbackExchange(params: {
  readonly feedback: string;
  readonly bounce: number;
  readonly maxBounces: number;
  readonly source?: string;
  readonly preset?: string | null;
  readonly createdAt: string;
}): SyntheticExchangeRecord {
  const id = newRef();
  const callRef = newRef();
  return {
    id,
    kind: 'completion_settle_feedback',
    callId: `syn_settle_${id.slice(0, 12)}`,
    callRef,
    arguments: JSON.stringify({
      bounce: params.bounce,
      ...(params.source === undefined ? {} : { source: params.source }),
      ...(params.preset === undefined || params.preset === null ? {} : { preset: params.preset }),
    }),
    result: JSON.stringify({
      action: 'continue',
      feedback: params.feedback,
      bounce: params.bounce,
      maxBounces: params.maxBounces,
      ...(params.source === undefined ? {} : { source: params.source }),
    }),
    createdAt: params.createdAt,
  };
}

/** Construct a persistent `route_handoff` synthetic exchange when mid-turn tool loop switches actual model route. */
export function buildRouteHandoffExchange(params: {
  readonly fromModel: string;
  readonly toModel: string;
  readonly createdAt: string;
}): SyntheticExchangeRecord {
  const id = newRef();
  const callRef = newRef();
  return {
    id,
    kind: 'route_handoff',
    callId: `syn_route_${id.slice(0, 12)}`,
    callRef,
    arguments: JSON.stringify({
      fromModel: params.fromModel,
      toModel: params.toModel,
    }),
    result: ROUTE_HANDOFF_CONTENT,
    createdAt: params.createdAt,
  };
}

/** Construct a synthetic exchange record from a generic `SidebandCommit.recordSyntheticExchange` spec. */
export function buildSyntheticExchange(spec: SyntheticExchangeSpec, createdAt: string): SyntheticExchangeRecord {
  if (!VALID_SYNTHETIC_KINDS.includes(spec.kind)) {
    throw new ServiceError('invalid-input', 400, { reason: 'invalid-synthetic-kind' });
  }
  const id = newRef();
  const callRef = spec.callRef ?? newRef();
  const callId = spec.callId ?? `syn_${id.slice(0, 12)}`;
  return {
    id,
    kind: spec.kind,
    callId,
    callRef,
    arguments: JSON.stringify(spec.arguments),
    result: JSON.stringify(spec.result),
    createdAt,
  };
}

/** Validate a replayed synthetic exchange record. */
export function parseSyntheticExchange(value: unknown): SyntheticExchangeRecord {
  if (!isJsonObject(value)) throw corrupt();
  if (typeof value.id !== 'string' || value.id === '') throw corrupt();
  if (typeof value.kind !== 'string' || !VALID_SYNTHETIC_KINDS.includes(value.kind as SyntheticExchangeKind)) throw corrupt();
  if (typeof value.callId !== 'string' || value.callId === '') throw corrupt();
  if (typeof value.callRef !== 'string' || value.callRef === '') throw corrupt();
  if (typeof value.arguments !== 'string' || typeof value.result !== 'string') throw corrupt();
  if (typeof value.createdAt !== 'string' || value.createdAt === '') throw corrupt();
  return value as unknown as SyntheticExchangeRecord;
}

/** Materialize k synthetic exchanges into ONE paired `assistant(tool_calls)` + k `role: 'tool'` messages.
 *
 *  All messages carry `synthetic: true` and NEVER produce `role: 'user'`. */
export function materializeSyntheticMessages(
  exchanges: readonly SyntheticExchangeRecord[],
  startIndex: number,
  createdAt: string,
  turnId?: string,
  requestId?: string,
): StoredMessage[] {
  if (exchanges.length === 0) return [];
  const messages: StoredMessage[] = [];
  messages.push({
    index: startIndex,
    role: 'assistant',
    content: '',
    synthetic: true,
    toolCalls: exchanges.map(ex => ({
      callRef: ex.callRef,
      id: ex.callId,
      name: ex.kind,
      arguments: ex.arguments,
    })),
    createdAt,
    ...(turnId === undefined ? {} : { turnId }),
    ...(requestId === undefined ? {} : { requestId }),
  });
  let cursor = startIndex + 1;
  for (const ex of exchanges) {
    messages.push({
      index: cursor,
      role: 'tool',
      content: ex.result,
      callRef: ex.callRef,
      callId: ex.callId,
      name: ex.kind,
      isError: false,
      synthetic: true,
      createdAt,
      ...(turnId === undefined ? {} : { turnId }),
      ...(requestId === undefined ? {} : { requestId }),
    });
    cursor += 1;
  }
  return messages;
}
