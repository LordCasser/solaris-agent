/** Frozen logical model request for one accepted input. */
import type { Channel } from '../../definitions/channel.js';
import type { Sampling } from '../../definitions/configOptions.js';
import { modelBindingHash } from '../../definitions/provider.js';
import { ServiceError } from '../../errors/serviceError.js';
import type { ModelBinding } from './selection.js';
import type { ModelTool } from '../../llm/types.js';
import { estimateInputTokens } from '../../llm/protocol.js';
import { isUuid, newRef } from '../../util/ids.js';
import { clone, isJsonObject } from '../../util/json.js';
import { now } from '../../util/time.js';
import { providerToolReceiptMessages, type LogicalModelMessage } from '../context/messages.js';
import { projectSchedulingSchema } from '../tool/schedulingSchema.js';
import { readScheduleHistory, readScheduleProjection, schedulingMessages } from './scheduleProjection.js';
import type { ScheduleHistoryEntry, ScheduleProjection } from './scheduleProjection.js';

/** What a request freeze reads off its channel or named configuration. */
export type RequestSource = { model: string; sampling: Sampling };

/** The channel kinds that initiate a sampling; each one freezes its own origin. */
export type ChannelKind = Channel['kind'];

/** The execution class that initiated one sampling. */
export type RequestOrigin = 'manual-compaction' | 'interactive-turn' | 'investigation' | 'generation' | 'loop-round' | `child-${ChannelKind}`;

/** The sampling role of one request: a main answer, a summary, an internal ask, or recall synthesis. */
export type RequestPurpose = 'answer' | 'summary' | 'ask' | 'recall';

/** One candidate message locator persisted with a `purpose: 'recall'` request (including uncited items). */
export type RecallCandidateLocator = {
  readonly ref: string;
  readonly messageId: string;
  readonly role: 'assistant' | 'tool';
  readonly index: number;
  readonly callRef?: string;
  readonly responseRef?: string;
};

/** Internal link from a `purpose: 'recall'` request to its tool call, answer, budget, and provided candidates. */
export type RecallRequestLink = {
  readonly callRef: string;
  readonly answerRef: string;
  readonly query: string;
  readonly cursor?: string;
  readonly status: 'matches' | 'partial';
  readonly next: { readonly query: string; readonly cursor: string } | null;
  readonly cap: number;
  readonly candidates: readonly RecallCandidateLocator[];
};

/** One background task a request references: the identity the model acts on
 * (the handed-over call's ref), its state when the request froze, and who
 * closes it out. It names no body, tool or time. */
export type BackgroundNote = {
  readonly taskId: string;
  readonly status: 'running' | 'stopping' | 'completed' | 'failed' | 'cancelled' | 'timed_out';
  readonly retention: 'turn' | 'session';
};

/** A sampling belongs either to an admitted input or to an idle maintenance operation. */
export type RequestOwner = { submissionId: string; turnId?: string; conversationKey?: string; operationId?: never }
  | { operationId: string; conversationKey: 'conversation'; submissionId?: never; turnId?: never };

/** Why and for whom one request was sampled; frozen with it. */
export type RequestAttribution = { origin: RequestOrigin; purpose: RequestPurpose; owner: RequestOwner };

/** The conversation one sampling runs in; only a delegated child carries a parent. */
export type AttributionConversation = { readonly key: string; readonly turnId?: string; readonly parent?: unknown };

/** Private basis captured from TS's required model window and actual wire input. */
export type RequestContextBudget = {
  contextTokens: number;
  estimatedInputTokens: number;
  reservedOutputTokens: number;
  headroomTokens: 0;
};

export type FrozenRequest = {
  model: string;
  wireModel: string;
  /** Private route fingerprint. Absent on records frozen before route binding. */
  modelBindingHash?: string;
  maxOutputTokens: number;
  origin: RequestOrigin;
  purpose: RequestPurpose;
  owner: RequestOwner;
  messages: LogicalModelMessage[];
  tools?: readonly ModelTool[];
  /** Internal `skill:<id>` sources the input selected; never wire input. */
  sources?: readonly string[];
  frozenAt: string;
  /** Absent only on requests frozen before budget-basis persistence. */
  contextBudget?: RequestContextBudget;
  /** Internal compaction facts; they do not change the public request API. */
  summaryFor?: string;
  replaces?: string;
  compactionAttempted?: boolean;
  /** Internal actual History basis; only summaries add a half-open physical range.
   * Generation, direct samples and older requests may have no history source. */
  historySource?: {
    branchId: string | null;
    head: string | null;
    untilCommit: number;
    conversationKey: string;
    conversationId: string;
    range?: { from: number; to: number };
  };
  /** Internal ask preparation bound; source reads keep this physical snapshot. */
  historyUntilCommit?: number;
  /** Internal id of the one included external input whose submitter this answer may use.
   * Absent unless that input was unique at freeze. Not a provider or public field. */
  submitterInputId?: string;
  /** Internal summary-body filter. Absent replays the original unfiltered projection. */
  summaryMaterialVersion?: 1;
  /** Internal frozen synthesis flag copied from the channel onto an adopted answer. */
  recallSynthesis?: boolean;
  /** Internal recall synthesis binding: callRef, answerRef, original query/cap, and all provided candidates. */
  recallFor?: RecallRequestLink;
  /** Internal ordinary names this answer may discover. Absent when every ordinary tool is shown.
   * Not a provider or public field, and not a tool schema. */
  discoverableTools?: readonly string[];
  /** Internal deferred tools this answer actually admitted, with the definition fingerprint frozen at admission.
   * Not a provider or public field. Dispatch uses it to refuse a same-name tool whose definition moved. */
  admittedTools?: readonly { name: string; fingerprint: string }[];
  /** Internal skill catalog this answer froze. Absent means this request has no skill discovery.
   * Not a provider field. A replacement copies it instead of measuring the freed window. */
  skillDisclosure?: { mode: 'list' | 'search'; entries: readonly { id: string; description: string; whenToUse: string }[]; loadable: readonly string[]; catalogBudgetTokens: number };
  /** Internal `skill:` sources disclosed as metadata or receipts. They authorize a read and never expand a body. */
  catalogSkills?: readonly string[];
  /** Internal background-task list a producer froze for this one request. It is never stored as a message:
   * `messages` stays physically aligned with the History `sourceMessages` recovers, and `providerRequest`
   * strips this field and appends one bounded system note on its outbound copy only. A compaction summary
   * does not inherit it; the replacement it adopts does. Not a provider or public field. */
  backgroundNotes?: readonly BackgroundNote[];
  /** Private P2 projection captured at freeze, with its exact producer references. */
  scheduling?: ScheduleProjection;
  /** Prior P2 blocks replayed before their adopted assistant responses, in History order. */
  schedulingHistory?: readonly ScheduleHistoryEntry[];
};

/** The origin of a sampling that ran in a root conversation of each channel kind. */
const CHANNEL_ORIGIN: Readonly<Record<ChannelKind, RequestOrigin>> = {
  generation: 'generation',
  interactive: 'interactive-turn',
  workflow: 'investigation',
  loop: 'loop-round',
};

/**
 * The execution attribution of one sampling: its origin, role and owner.
 *
 * `origin` names the execution class that initiated the sampling: every
 * channel kind has its own value, and a sampling inside a delegated child
 * conversation (its record carries its parent) names that kind in
 * `child-<kind>`. `purpose` is the sampling role, which is not derivable from
 * the origin: a main answer and an internal ask can run in the same
 * conversation. `owner` is the business input the sampling belongs to,
 * narrowed to the turn and conversation it ran in; a direct sample (a
 * generation input or a workflow phase) runs in neither, so it records the
 * input alone.
 */
export function requestAttribution(kind: ChannelKind, purpose: RequestPurpose, submissionId: string, conversation?: AttributionConversation): RequestAttribution {
  const child = conversation?.parent !== undefined && conversation.parent !== null;
  const owner: RequestOwner = { submissionId };
  if (conversation?.turnId !== undefined) owner.turnId = conversation.turnId;
  if (conversation !== undefined) owner.conversationKey = conversation.key;
  return { origin: child ? `child-${kind}` : CHANNEL_ORIGIN[kind], purpose, owner };
}

/**
 * Resolve sampling limits and freeze the request record.
 *
 * Returns the unique request reference and the persisted record value; the
 * record is the retry identity, so attempts always reuse its exact payload.
 * A declared sampling ceiling never raises the model's own output limit: the
 * request takes the smaller of the two. The execution attribution freezes with
 * it, and tool schemas, when a conversation carries tools, freeze here too.
 */
export function buildRequest(source: RequestSource, binding: ModelBinding, messages: LogicalModelMessage[], attribution: RequestAttribution, tools?: readonly ModelTool[]): { ref: string; record: FrozenRequest } {
  const { provider, entry: model } = binding;
  const declared = source.sampling.maxOutputTokens;
  const contextTokens = model.contextTokens;
  const record: FrozenRequest = {
    model: source.model,
    wireModel: model.wireModelId ?? model.id,
    modelBindingHash: modelBindingHash(source.model, provider, model),
    maxOutputTokens: declared === undefined ? model.maxOutputTokens : Math.min(declared, model.maxOutputTokens),
    origin: attribution.origin,
    purpose: attribution.purpose,
    owner: attribution.owner,
    messages: clone(messages),
    frozenAt: now(),
    ...(tools === undefined ? {} : { tools: clone(tools) }),
  };
  record.contextBudget = {
    contextTokens,
    estimatedInputTokens: estimateInputTokens({ ...record, messages: providerToolReceiptMessages(record.messages) }),
    reservedOutputTokens: record.maxOutputTokens,
    headroomTokens: 0,
  };
  return { ref: newRef(), record };
}

/** Strip private metadata and project model-visible tool state on the send copy.

    History and compaction keep reading the original logical messages and tool
    definitions. The wire estimate and each attempt use this same projection. */
export function providerRequest(request: FrozenRequest): FrozenRequest {
  const messages = providerToolReceiptMessages(request.messages);
  if (messages === request.messages && request.submitterInputId === undefined && request.modelBindingHash === undefined
    && request.recallSynthesis === undefined && request.recallFor === undefined
    && request.summaryMaterialVersion === undefined && request.discoverableTools === undefined
    && request.admittedTools === undefined && request.skillDisclosure === undefined
    && request.catalogSkills === undefined && request.backgroundNotes === undefined
    && request.scheduling === undefined && request.schedulingHistory === undefined) {
    return request;
  }
  const notes = readBackgroundNotes(request.backgroundNotes);
  const scheduling = readScheduleProjection(request.scheduling);
  const history = readScheduleHistory(request.schedulingHistory);
  if ((scheduling === undefined && history.length > 0) || (scheduling !== undefined && request.purpose !== 'answer')) {
    throw new ServiceError('corrupt-session', 503);
  }
  const {
    submitterInputId: _submitterInputId,
    modelBindingHash: _modelBindingHash,
    recallSynthesis: _recallSynthesis,
    recallFor: _recallFor,
    summaryMaterialVersion: _summaryMaterialVersion,
    discoverableTools: _discoverableTools,
    admittedTools: _admittedTools,
    skillDisclosure: _skillDisclosure,
    catalogSkills: _catalogSkills,
    backgroundNotes: _backgroundNotes,
    scheduling: _scheduling,
    schedulingHistory: _schedulingHistory,
    ...visible
  } = request;
  visible.messages = messages;
  if (notes.length > 0) visible.messages = [...visible.messages, { role: 'system', content: backgroundNote(notes) }];
  if (scheduling !== undefined) {
    visible.messages = schedulingMessages(visible.messages, scheduling, history);
    if (visible.tools !== undefined) visible.tools = projectSchedulingSchema(visible.tools, scheduling.limit, scheduling.mode ?? 'control');
  }
  return visible;
}

const RECALL_LINK_KEYS = ['callRef', 'answerRef', 'query', 'cursor', 'status', 'next', 'cap', 'candidates'];
const RECALL_CANDIDATE_KEYS = ['ref', 'messageId', 'role', 'index', 'callRef', 'responseRef'];

function corruptRecallLink(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

function nonemptyString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0;
}

/** Strictly validate a persisted `recallFor` link on a `purpose: 'recall'` request. */
export function parseRecallLink(value: unknown): RecallRequestLink {
  if (!isJsonObject(value)) throw corruptRecallLink();
  for (const key of Reflect.ownKeys(value)) {
    if (typeof key !== 'string' || !RECALL_LINK_KEYS.includes(key)) throw corruptRecallLink();
  }
  const { callRef, answerRef, query, cursor, status, next, cap, candidates } = value;
  if (!nonemptyString(callRef) || !nonemptyString(answerRef) || !nonemptyString(query)) throw corruptRecallLink();
  if (cursor !== undefined && !nonemptyString(cursor)) throw corruptRecallLink();
  if (status !== 'matches' && status !== 'partial') throw corruptRecallLink();
  if (status === 'partial') {
    if (!isJsonObject(next)) throw corruptRecallLink();
    const nextKeys = Reflect.ownKeys(next);
    if (nextKeys.length !== 2 || !nextKeys.includes('query') || !nextKeys.includes('cursor')) throw corruptRecallLink();
    if (!nonemptyString(next.query) || !nonemptyString(next.cursor)) throw corruptRecallLink();
  } else if (next !== null) {
    throw corruptRecallLink();
  }
  if (typeof cap !== 'number' || !Number.isSafeInteger(cap) || cap < 1) throw corruptRecallLink();
  if (!Array.isArray(candidates) || candidates.length === 0) throw corruptRecallLink();
  const seenRefs = new Set<string>();
  for (const item of candidates) {
    if (!isJsonObject(item)) throw corruptRecallLink();
    for (const key of Reflect.ownKeys(item)) {
      if (typeof key !== 'string' || !RECALL_CANDIDATE_KEYS.includes(key)) throw corruptRecallLink();
    }
    if (!nonemptyString(item.ref) || !nonemptyString(item.messageId)) throw corruptRecallLink();
    if (item.role !== 'assistant' && item.role !== 'tool') throw corruptRecallLink();
    if (typeof item.index !== 'number' || !Number.isSafeInteger(item.index) || item.index < 0) throw corruptRecallLink();
    if (item.callRef !== undefined && !nonemptyString(item.callRef)) throw corruptRecallLink();
    if (item.responseRef !== undefined && !nonemptyString(item.responseRef)) throw corruptRecallLink();
    if (seenRefs.has(item.ref)) throw corruptRecallLink();
    seenRefs.add(item.ref);
  }
  return value as unknown as RecallRequestLink;
}

/** The most notes one request freezes: the Session's hard background-task capacity. */
const BACKGROUND_NOTE_LIMIT = 32;
const BACKGROUND_NOTE_KEYS = ['taskId', 'status', 'retention'];
const BACKGROUND_NOTE_STATUSES: readonly BackgroundNote['status'][] = ['running', 'stopping', 'completed', 'failed', 'cancelled', 'timed_out'];

function corruptBackgroundNotes(): ServiceError {
  return new ServiceError('corrupt-session', 503);
}

function isBackgroundNoteStatus(value: unknown): value is BackgroundNote['status'] {
  return BACKGROUND_NOTE_STATUSES.some(status => status === value);
}

/**
 * Freeze the background-task list a producer attaches to one request.
 *
 * `undefined` means no task. Anything else must be an array of at most 32 exact
 * `{taskId, status, retention}` objects with distinct task ids; any other value
 * is refused whole, never repaired field by field. A task id is the UUID ref of
 * the call that was handed over, so no other text can reach the model through
 * it. The copy returned is sorted by task id, so one task set always freezes in
 * the same order and every projection of this request carries the same note.
 * `providerRequest` reads a persisted list through here as well: a journal copy
 * never gets a shape or an order a frozen one could not have. A later change of
 * the task table is read by the next request, not by this list.
 */
export function readBackgroundNotes(value: unknown): readonly BackgroundNote[] {
  if (value === undefined) return [];
  if (!Array.isArray(value) || value.length > BACKGROUND_NOTE_LIMIT) throw corruptBackgroundNotes();
  const seen = new Set<string>();
  const notes: BackgroundNote[] = [];
  for (const item of value) {
    if (!isJsonObject(item)) throw corruptBackgroundNotes();
    const keys = Reflect.ownKeys(item);
    if (keys.length !== BACKGROUND_NOTE_KEYS.length || keys.some(key => typeof key !== 'string' || !BACKGROUND_NOTE_KEYS.includes(key))) {
      throw corruptBackgroundNotes();
    }
    const { taskId, status, retention } = item;
    if (!isUuid(taskId) || !isBackgroundNoteStatus(status) || (retention !== 'turn' && retention !== 'session')) {
      throw corruptBackgroundNotes();
    }
    if (seen.has(taskId)) throw corruptBackgroundNotes();
    seen.add(taskId);
    notes.push({ taskId, status, retention });
  }
  return notes.sort((left, right) => (left.taskId < right.taskId ? -1 : 1));
}

/** The one system note the outbound copy adds for a frozen list, in the frozen order.

    Only identity, the frozen state and the instruction reach the model: no body,
    tool name or time, and nothing read from the live task table. */
function backgroundNote(notes: readonly BackgroundNote[]): string {
  const lines = ['Background tasks frozen with this request: task id, status at freeze, and retention '
    + '(turn: closed out by its turn; session: closed out by the Session). The list does not refresh while '
    + 'this request is retried; use background_task to check, wait for, cancel or detach a task. '
    + 'A single-target wait returns a finished task\'s result.'];
  for (const note of notes) lines.push(`- ${note.taskId}: ${note.status}, ${note.retention}`);
  return lines.join('\n');
}
