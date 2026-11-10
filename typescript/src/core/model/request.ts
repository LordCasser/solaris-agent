/** Frozen logical model request for one accepted input. */
import type { Channel } from '../../definitions/channel.js';
import type { Sampling } from '../../definitions/configOptions.js';
import type { ProviderModel } from '../../definitions/provider.js';
import type { ModelMessage, ModelTool } from '../../llm/types.js';
import { estimateInputTokens } from '../../llm/protocol.js';
import { newRef } from '../../util/ids.js';
import { clone } from '../../util/json.js';
import { now } from '../../util/time.js';

/** What a request freeze reads off its channel or named configuration. */
export type RequestSource = { model: string; sampling: Sampling };

/** The channel kinds that initiate a sampling; each one freezes its own origin. */
export type ChannelKind = Channel['kind'];

/** The execution class that initiated one sampling. */
export type RequestOrigin = 'interactive-turn' | 'investigation' | 'generation' | 'loop-round' | `child-${ChannelKind}`;

/** The sampling role of one request: a main answer, a summary, or an internal ask. */
export type RequestPurpose = 'answer' | 'summary' | 'ask';

/** The business input one sampling belongs to, with the turn and conversation it ran in. */
export type RequestOwner = { submissionId: string; turnId?: string; conversationKey?: string };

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
  maxOutputTokens: number;
  origin: RequestOrigin;
  purpose: RequestPurpose;
  owner: RequestOwner;
  messages: ModelMessage[];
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
export function buildRequest(source: RequestSource, model: ProviderModel, messages: ModelMessage[], attribution: RequestAttribution, tools?: readonly ModelTool[]): { ref: string; record: FrozenRequest } {
  const declared = source.sampling.maxOutputTokens;
  const contextTokens = model.contextTokens;
  const record: FrozenRequest = {
    model: source.model,
    wireModel: model.wireModelId ?? model.id,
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
    estimatedInputTokens: estimateInputTokens(record),
    reservedOutputTokens: record.maxOutputTokens,
    headroomTokens: 0,
  };
  return { ref: newRef(), record };
}
