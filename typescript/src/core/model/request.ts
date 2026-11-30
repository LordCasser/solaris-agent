/** Frozen model requests, context window budget computation, and provider request projection. */
import type { ReasoningEffort } from '../../definitions/configOptions.js';
import type { Provider, ProviderModel } from '../../definitions/provider.js';
import { estimateInputTokens } from '../../llm/protocol.js';
import type { ContentBlock, ModelMessage, ModelTool } from '../../llm/types.js';
import type { TaskBoardNoticeProjection } from '../../records/taskBoard.js';
import { clone } from '../../util/json.js';
import { providerToolReceiptMessages, type LogicalModelMessage } from '../context/messages.js';
import { projectSchedulingSchema } from '../tool/schedulingSchema.js';
import { schedulingMessages, type ScheduleHistoryEntry, type ScheduleProjection } from './scheduleProjection.js';

export type RequestPurpose = 'turn' | 'sideband' | 'compaction' | 'recall';

export type ContextBudgetSnapshot = {
  readonly contextTokens: number;
  readonly estimatedInputTokens: number;
  readonly reservedOutputTokens: number;
  readonly headroomTokens: number;
  readonly availableInputBudget: number;
  readonly remainingInputTokens: number;
  readonly ratio: number;
};

export type RequestOwner = {
  readonly conversationId: string;
  readonly branchId: string;
  readonly turnId?: string;
  readonly submissionId?: string;
  readonly sidebandRunId?: string;
};

export type FrozenRequest = {
  readonly requestRef: string;
  readonly purpose: RequestPurpose;
  readonly owner: RequestOwner;
  readonly model: string;
  readonly wireModel: string;
  readonly providerId: string;
  readonly maxOutputTokens: number;
  readonly effort?: ReasoningEffort;
  readonly messages: ModelMessage[];
  readonly tools?: readonly ModelTool[];
  readonly toolChoice?: 'auto' | 'none';
  readonly responseFormat?: {
    readonly type: 'json_schema';
    readonly name: string;
    readonly schema: Record<string, unknown>;
  };
  readonly budget: ContextBudgetSnapshot;
  readonly compactionViewId?: string | null;
  readonly scheduling?: ScheduleProjection;
  schedulingHistory?: readonly ScheduleHistoryEntry[];
  readonly taskBoardNotice?: TaskBoardNoticeProjection;
  result?: {
    readonly text: string;
    readonly blocks: ContentBlock[];
    readonly stop: 'stop' | 'tools' | 'length';
  };
  readonly createdAt: string;
};

/** Compute default headroom `max(1024, ceil(0.05 * contextTokens))` unless overridden. */
export function resolveHeadroomTokens(contextTokens: number, override?: number): number {
  if (override !== undefined) return override;
  return Math.min(Math.floor(contextTokens / 4), Math.max(1024, Math.ceil(contextTokens * 0.05)));
}

/** Compute deterministic context budget snapshot for a candidate model payload. */
export function computeContextBudget(params: {
  readonly entry: ProviderModel;
  readonly maxOutputTokens: number;
  readonly headroomOverride?: number;
  readonly messages: ModelMessage[];
  readonly tools?: readonly ModelTool[];
  readonly toolChoice?: 'auto' | 'none';
  readonly effort?: ReasoningEffort;
}): ContextBudgetSnapshot {
  const { entry, maxOutputTokens, headroomOverride, messages, tools, toolChoice, effort } = params;
  const headroomTokens = resolveHeadroomTokens(entry.contextTokens, headroomOverride);
  const availableInputBudget = Math.max(1, entry.contextTokens - maxOutputTokens - headroomTokens);
  const estimatedInputTokens = estimateInputTokens({
    model: entry.wireModelId ?? entry.id,
    messages,
    ...(tools === undefined ? {} : { tools }),
    ...(toolChoice === undefined ? {} : { toolChoice }),
    maxOutputTokens,
    ...(effort === undefined ? {} : { effort }),
  });
  const remainingInputTokens = availableInputBudget - estimatedInputTokens;
  const ratio = estimatedInputTokens / availableInputBudget;
  return {
    contextTokens: entry.contextTokens,
    estimatedInputTokens,
    reservedOutputTokens: maxOutputTokens,
    headroomTokens,
    availableInputBudget,
    remainingInputTokens,
    ratio,
  };
}

/** Project one frozen request into the provider-ready payload copy (leaving frozen logical history intact). */
export function providerRequest(request: FrozenRequest): FrozenRequest {
  const logical = clone(request.messages) as LogicalModelMessage[];
  const base = providerToolReceiptMessages(logical);
  const scheduled = request.scheduling === undefined
    ? base
    : schedulingMessages(base, request.scheduling, request.schedulingHistory ?? []);
  const messages: ModelMessage[] = request.taskBoardNotice === undefined
    ? scheduled
    : [
        ...scheduled,
        {
          role: 'assistant',
          content: '',
          synthetic: true,
          toolCalls: [
            {
              id: request.taskBoardNotice.callId,
              name: 'task_board_notice',
              arguments: JSON.stringify({
                reason: request.taskBoardNotice.reason,
                rev: request.taskBoardNotice.rev,
              }),
            },
          ],
        },
        {
          role: 'tool',
          callId: request.taskBoardNotice.callId,
          content: request.taskBoardNotice.content,
          synthetic: true,
        },
      ];
  const tools = request.tools === undefined
    ? undefined
    : request.scheduling === undefined
      ? request.tools
      : projectSchedulingSchema(request.tools);
  return {
    ...request,
    messages,
    ...(tools === undefined ? {} : { tools }),
  };
}

/** Resolve effective output token limit clamped against catalog entry bounds. */
export function effectiveMaxOutputTokens(
  entry: ProviderModel,
  requested: number | undefined,
  provider?: Provider,
): number {
  void provider;
  const cap = Math.min(entry.maxOutputTokens, Math.max(1, entry.contextTokens - 1));
  if (requested === undefined) return cap;
  return Math.min(requested, cap);
}
