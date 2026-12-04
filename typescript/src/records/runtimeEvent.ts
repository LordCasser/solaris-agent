/** Native first-class `role: 'event'` runtime event model, closed 12-kind taxonomy, builders, and materialization (Schema v7). */
import type { StoredMessagePart } from '../definitions/content.js';
import { ServiceError } from '../errors/serviceError.js';
import { canPersist, clone, isJsonObject, onlyKeys } from '../util/json.js';
import { now } from '../util/time.js';
import type { StoredMessage } from './message.js';

/** The 9 persistent runtime event kinds permitted in durable `conv:<cid>:msg:*` history and `SidebandCommit.recordEvent`. */
export const PERSISTENT_RUNTIME_EVENT_KINDS = [
  'conversation_consulted',
  'conversation_inbox_delivery',
  'delegation_assigned',
  'delegation_settled',
  'route_handoff',
  'tool_scheduling_results',
  'strict_mode_nudge',
  'task_board_settle_reminder',
  'completion_settle_feedback',
] as const;

export type PersistentRuntimeEventKind = (typeof PERSISTENT_RUNTIME_EVENT_KINDS)[number];

/** The 3 transient-only runtime event kinds emitted exclusively in outbound `ModelPayload.messages` (never persisted). */
export const TRANSIENT_RUNTIME_EVENT_KINDS = [
  'compacted_context_anchor',
  'task_board_notice',
  'tool_changes_notice',
] as const;

export type TransientRuntimeEventKind = (typeof TRANSIENT_RUNTIME_EVENT_KINDS)[number];

/** Closed 12-kind canonical runtime event taxonomy (`9 persistent + 3 transient-only`). */
export const RUNTIME_EVENT_KINDS = [
  ...PERSISTENT_RUNTIME_EVENT_KINDS,
  ...TRANSIENT_RUNTIME_EVENT_KINDS,
] as const;

export type RuntimeEventKind = (typeof RUNTIME_EVENT_KINDS)[number];

const PERSISTENT_KIND_SET: ReadonlySet<string> = new Set(PERSISTENT_RUNTIME_EVENT_KINDS);
const ALL_KIND_SET: ReadonlySet<string> = new Set(RUNTIME_EVENT_KINDS);

export function isPersistentRuntimeEventKind(value: unknown): value is PersistentRuntimeEventKind {
  return typeof value === 'string' && PERSISTENT_KIND_SET.has(value);
}

export function isRuntimeEventKind(value: unknown): value is RuntimeEventKind {
  return typeof value === 'string' && ALL_KIND_SET.has(value);
}

/** Public descriptor accepted by `SidebandCommit.recordEvent(spec)`. */
export type RuntimeEventSpec = {
  readonly event: PersistentRuntimeEventKind;
  readonly content: string;
  readonly meta?: Readonly<Record<string, unknown>>;
  readonly parts?: readonly StoredMessagePart[];
};

/** Persisted staged runtime event stored in `ConversationRecord.stagedEvents` while `active` or `paused`. */
export type StagedRuntimeEventRecord = {
  readonly event: PersistentRuntimeEventKind;
  readonly content: string;
  readonly meta?: Readonly<Record<string, unknown>>;
  readonly parts?: readonly StoredMessagePart[];
  readonly createdAt: string;
};

function normalizeMeta(meta: Readonly<Record<string, unknown>> | undefined): Readonly<Record<string, unknown>> | undefined {
  if (meta === undefined) return undefined;
  const keys = Object.keys(meta);
  if (keys.length === 0) return undefined;
  return clone(meta) as Readonly<Record<string, unknown>>;
}

function normalizeParts(parts: readonly StoredMessagePart[] | undefined): readonly StoredMessagePart[] | undefined {
  if (parts === undefined || parts.length === 0) return undefined;
  return clone(parts) as readonly StoredMessagePart[];
}

/** Validate and normalize a `SidebandCommit.recordEvent(spec)` input (rejects unknown & transient-only event kinds with 400). */
export function buildRuntimeEventFromSpec(spec: RuntimeEventSpec, createdAt = now()): StagedRuntimeEventRecord {
  if (!isJsonObject(spec)) {
    throw new ServiceError('invalid-input', 400, { reason: 'invalid-runtime-event' });
  }
  onlyKeys(spec, ['event', 'content', 'meta', 'parts'], 'invalid-input');
  if (!isPersistentRuntimeEventKind(spec.event)) {
    throw new ServiceError('invalid-input', 400, {
      reason: 'invalid-runtime-event-kind',
      event: typeof spec.event === 'string' ? spec.event : undefined,
    });
  }
  if (typeof spec.content !== 'string' || !canPersist(spec.content)) {
    throw new ServiceError('invalid-input', 400, { field: 'content' });
  }
  if (spec.meta !== undefined) {
    if (!isJsonObject(spec.meta) || !canPersist(spec.meta)) {
      throw new ServiceError('invalid-input', 400, { field: 'meta' });
    }
  }
  if (spec.parts !== undefined) {
    if (!Array.isArray(spec.parts) || !canPersist(spec.parts)) {
      throw new ServiceError('invalid-input', 400, { field: 'parts' });
    }
  }
  const meta = normalizeMeta(spec.meta);
  const parts = normalizeParts(spec.parts);
  return {
    event: spec.event,
    content: spec.content,
    ...(meta === undefined ? {} : { meta }),
    ...(parts === undefined ? {} : { parts }),
    createdAt,
  };
}

/** Construct a persistent `conversation_consulted` runtime event for the consulted target. */
export function buildConsultedEvent(params: {
  readonly fromConversationId: string;
  readonly question: string;
  readonly answer: string;
  readonly createdAt?: string;
}): StagedRuntimeEventRecord {
  const { fromConversationId, question, answer, createdAt = now() } = params;
  return {
    event: 'conversation_consulted',
    content: JSON.stringify({
      fromConversationId,
      question,
      answer,
    }),
    meta: { fromConversationId },
    createdAt,
  };
}

/** Construct a persistent `conversation_inbox_delivery` runtime event for cross-conversation send or host `postToInbox`. */
export function buildInboxDeliveryEvent(params: {
  readonly messages: ReadonlyArray<{
    readonly messageId: string;
    readonly fromConversationId: string;
    readonly source?: string;
    readonly content: string;
    readonly data?: Readonly<Record<string, unknown>>;
    readonly artifactRefs?: readonly string[];
    readonly coalesceKey?: string;
    readonly coalesceCount?: number;
    readonly createdAt: string;
  }>;
  readonly createdAt?: string;
}): StagedRuntimeEventRecord {
  const { messages, createdAt = now() } = params;
  const payload = messages.map(m => ({
    messageId: m.messageId,
    from: m.fromConversationId,
    ...(m.source === undefined ? {} : { source: m.source }),
    content: m.content,
    ...(m.data === undefined ? {} : { data: m.data }),
    ...(m.artifactRefs !== undefined && m.artifactRefs.length > 0 ? { artifactRefs: [...m.artifactRefs] } : {}),
    ...(m.coalesceKey === undefined ? {} : { coalesceKey: m.coalesceKey }),
    ...(m.coalesceCount !== undefined && m.coalesceCount > 1 ? { coalesceCount: m.coalesceCount } : {}),
    createdAt: m.createdAt,
  }));
  const messageIds = messages.map(m => m.messageId);
  return {
    event: 'conversation_inbox_delivery',
    content: JSON.stringify({ delivered: payload }),
    meta: { messageIds, count: messages.length },
    createdAt,
  };
}

/** Construct a persistent `delegation_assigned` runtime event for a target's dedicated delegated Turn. */
export function buildDelegationAssignedEvent(params: {
  readonly delegationRef: string;
  readonly fromConversationId: string;
  readonly fromTurnId: string;
  readonly prompt: string;
  readonly artifactRefs?: readonly string[];
  readonly createdAt?: string;
}): StagedRuntimeEventRecord {
  const { delegationRef, fromConversationId, fromTurnId, prompt, artifactRefs, createdAt = now() } = params;
  const cleanRefs = artifactRefs !== undefined && artifactRefs.length > 0 ? [...artifactRefs] : undefined;
  return {
    event: 'delegation_assigned',
    content: JSON.stringify({
      delegationRef,
      fromConversationId,
      prompt,
      ...(cleanRefs === undefined ? {} : { artifactRefs: cleanRefs }),
    }),
    meta: {
      delegationRef,
      fromConversationId,
      fromTurnId,
      ...(cleanRefs === undefined ? {} : { artifactRefs: cleanRefs }),
    },
    createdAt,
  };
}

/** Construct a persistent `delegation_settled` runtime event delivered to the delegator's active Turn. */
export function buildDelegationSettledEvent(params: {
  readonly delegationRef: string;
  readonly targetConversationId: string;
  readonly targetTurnId: string | null;
  readonly status: 'completed' | 'failed' | 'cancelled' | 'closed' | 'paused';
  readonly summary?: string;
  readonly output?: unknown;
  readonly error?: { readonly code: string; readonly message?: string };
  readonly pauseReason?: string;
  readonly createdAt?: string;
}): StagedRuntimeEventRecord {
  const {
    delegationRef,
    targetConversationId,
    targetTurnId,
    status,
    summary,
    output,
    error,
    pauseReason,
    createdAt = now(),
  } = params;
  return {
    event: 'delegation_settled',
    content: JSON.stringify({
      delegationRef,
      targetConversationId,
      targetTurnId,
      status,
      ...(summary === undefined ? {} : { summary }),
      ...(output === undefined ? {} : { output }),
      ...(error === undefined ? {} : { error }),
      ...(pauseReason === undefined ? {} : { pauseReason }),
    }),
    meta: {
      delegationRef,
      targetConversationId,
      targetTurnId,
      status,
      ...(pauseReason === undefined ? {} : { pauseReason }),
    },
    createdAt,
  };
}

/** Construct a persistent `strict_mode_nudge` runtime event when strict mode rejects plain-text completion. */
export function buildStrictModeNudgeEvent(params: {
  readonly message: string;
  readonly createdAt?: string;
}): StagedRuntimeEventRecord {
  return {
    event: 'strict_mode_nudge',
    content: params.message,
    createdAt: params.createdAt ?? now(),
  };
}

/** Construct a persistent `task_board_settle_reminder` runtime event for dangling `in_progress` TaskBoard items. */
export function buildTaskBoardSettleReminderEvent(params: {
  readonly rev: number;
  readonly inProgressIds: readonly string[];
  readonly message: string;
  readonly createdAt?: string;
}): StagedRuntimeEventRecord {
  const { rev, inProgressIds, message, createdAt = now() } = params;
  return {
    event: 'task_board_settle_reminder',
    content: message,
    meta: { rev, inProgressIds: [...inProgressIds] },
    createdAt,
  };
}

/** Construct a persistent `completion_settle_feedback` runtime event when `onBeforeSettle` returns `continue`. */
export function buildCompletionSettleFeedbackEvent(params: {
  readonly feedback: string;
  readonly bounceCount: number;
  readonly maxBounces: number;
  readonly source?: string;
  readonly preset?: string | null;
  readonly createdAt?: string;
}): StagedRuntimeEventRecord {
  const { feedback, bounceCount, maxBounces, source, preset, createdAt = now() } = params;
  const hasPreset = typeof preset === 'string' && preset.length > 0;
  return {
    event: 'completion_settle_feedback',
    content: JSON.stringify({
      action: 'continue',
      feedback,
      bounceCount,
      maxBounces,
      ...(hasPreset ? { preset } : {}),
    }),
    meta: {
      bounceCount,
      maxBounces,
      ...(source === undefined ? {} : { source }),
      ...(hasPreset ? { preset } : {}),
    },
    createdAt,
  };
}

export const ROUTE_HANDOFF_CONTENT =
  'Model route changed. Continue only the latest authorized unfinished task from the retained conversation '
  + 'and completed tool results. This handoff is not a new user request or permission; do not repeat completed '
  + 'tools merely because the route changed.';

/** Construct a persistent `route_handoff` runtime event when a mid-turn tool loop switches actual model route. */
export function buildRouteHandoffEvent(params: {
  readonly fromModel: string;
  readonly toModel: string;
  readonly createdAt?: string;
}): StagedRuntimeEventRecord {
  const { fromModel, toModel, createdAt = now() } = params;
  const routeNote = fromModel.length > 0 && toModel.length > 0
    ? `Model route changed (${fromModel} -> ${toModel}). `
      + 'Continue only the latest authorized unfinished task from the retained conversation '
      + 'and completed tool results. This handoff is not a new user request or permission; do not repeat completed '
      + 'tools merely because the route changed.'
    : ROUTE_HANDOFF_CONTENT;
  return {
    event: 'route_handoff',
    content: routeNote,
    meta: { fromModel, toModel },
    createdAt,
  };
}

/** Construct a persistent `tool_scheduling_results` runtime event for late settled scheduled tool calls. */
export function buildToolSchedulingResultsEvent(params: {
  readonly content: string;
  readonly callRefs: readonly string[];
  readonly parts?: readonly StoredMessagePart[];
  readonly createdAt?: string;
}): StagedRuntimeEventRecord {
  const { content, callRefs, parts, createdAt = now() } = params;
  const normalizedParts = normalizeParts(parts);
  return {
    event: 'tool_scheduling_results',
    content,
    meta: { callRefs: [...callRefs] },
    ...(normalizedParts === undefined ? {} : { parts: normalizedParts }),
    createdAt,
  };
}

/** Validate a replayed `StagedRuntimeEventRecord` inside `ConversationRecord.stagedEvents`. */
export function parseStagedRuntimeEvent(value: unknown): StagedRuntimeEventRecord {
  if (!isJsonObject(value)) throw new ServiceError('corrupt-session', 503);
  if (!isPersistentRuntimeEventKind(value.event)) throw new ServiceError('corrupt-session', 503);
  if (typeof value.content !== 'string') throw new ServiceError('corrupt-session', 503);
  if (typeof value.createdAt !== 'string' || value.createdAt.length === 0) {
    throw new ServiceError('corrupt-session', 503);
  }
  if (value.meta !== undefined && !isJsonObject(value.meta)) {
    throw new ServiceError('corrupt-session', 503);
  }
  if (value.parts !== undefined && !Array.isArray(value.parts)) {
    throw new ServiceError('corrupt-session', 503);
  }
  const meta = value.meta !== undefined ? normalizeMeta(value.meta) : undefined;
  const parts = value.parts !== undefined ? normalizeParts(value.parts as readonly StoredMessagePart[]) : undefined;
  return {
    event: value.event,
    content: value.content,
    ...(meta === undefined ? {} : { meta }),
    ...(parts === undefined ? {} : { parts }),
    createdAt: value.createdAt,
  };
}

/** Materialize `k` staged/constructed runtime events into `k` consecutive native `role: 'event'` `StoredMessage` records.
 *  Strictly omits empty `meta`/`parts`/`turnId`/`requestId` and NEVER writes `synthetic`/`toolCalls`/`callId`/`callRef`/`name`/`isError`. */
export function materializeRuntimeEvents(params: {
  readonly events: readonly StagedRuntimeEventRecord[];
  readonly startIndex: number;
  readonly turnId?: string;
  readonly requestId?: string;
}): StoredMessage[] {
  const { events, startIndex, turnId, requestId } = params;
  if (events.length === 0) return [];
  const out: StoredMessage[] = [];
  for (let i = 0; i < events.length; i += 1) {
    const ev = events[i]!;
    const meta = normalizeMeta(ev.meta);
    const parts = normalizeParts(ev.parts);
    out.push({
      index: startIndex + i,
      role: 'event',
      event: ev.event,
      content: ev.content,
      ...(meta === undefined ? {} : { meta }),
      ...(parts === undefined ? {} : { parts }),
      ...(turnId === undefined || turnId.length === 0 ? {} : { turnId }),
      ...(requestId === undefined || requestId.length === 0 ? {} : { requestId }),
      createdAt: ev.createdAt,
    });
  }
  return out;
}
