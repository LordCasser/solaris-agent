/** Public package entrypoint for `solaris-agent` (unified multi-conversation TypeScript SDK). */

// Server & Session lifecycle
export { createAgentServer } from './server/agentServer.js';
export type {
  AgentServer,
  AgentServerOptions,
  CreateSessionOptions,
  ForkSessionOptions,
  ListToolsFilter,
  ResolveSpawnMetadata,
  ResolveSpawnMetadataContext,
  ServerToolView,
  StorageLayoutMode,
  StorageLockScope,
  StorageOptions,
  ToolGroupUpdate,
  UpdateSurfacePatch,
  UpdateSurfaceResult,
} from './server/agentServer.js';
export type {
  OverrideScope,
  SessionToolStatus,
  SessionToolView,
  ToolGroupSnapshot,
} from './server/surface.js';
export { Session } from './session/session.js';
export type {
  ConversationHandle,
  ConversationRegistryHandle,
  CreateChildConversationInput,
  RebindOptions,
  RecoveryReport,
  ResolveCredential,
  RewindOptions,
  RewindResult,
  SafePointsPage,
  SessionDirectiveOptions,
  SessionPostEventOptions,
  SetOverridesOptions,
} from './session/session.js';
export type { PostEventDelivery, PostEventOptions, PostEventResult } from './core/conversation/inbox.js';

// Declarative Profiles, Tools, Providers, MCP
export {
  defineProfile,
  DEFAULT_APPROVAL_TIMEOUT_MS,
  DEFAULT_ASK_TIMEOUT_MS,
  DEFAULT_BACKGROUND_TRIGGER_RATIO,
  DEFAULT_BLOCKING_LIMIT_RATIO,
  DEFAULT_MAX_SETTLE_BOUNCES,
  DEFAULT_TASK_BOARD_MAX_ITEMS,
  DEFAULT_TASK_BOARD_STALE_STEPS,
  DEFAULT_TASK_BOARD_VISIBILITY,
} from './definitions/profile.js';
export type {
  BackgroundOptions,
  CompactionOptions,
  CompletionMode,
  CompletionPolicy,
  CompletionSettleOptions,
  ContextOptions,
  DelegationOptions,
  HumanInteractionOptions,
  KnowledgeOptions,
  NormalizedTaskBoardConfig,
  ProfileDefinition,
  ProfileInput,
  ProfileLimits,
  ProfileModelsOptions,
  RecallOptions,
  RetentionPolicy,
  SessionLimitOptions,
  SettleCandidate,
  SettleDecision,
  SettlePolicyFn,
  SettleProbeOptions,
  SettleProbeResult,
  SidebandToolsMode,
  SkillCatalogEntryDeclaration,
  TaskBoardOptions,
  TaskBoardVisibility,
  ToolDiscoveryMode,
  ToolPoolMode,
  ToolPoolOptions,
  ToolSchedulingOptions,
  TurnQuotaOptions,
  TurnSettleContext,
  TurnValidationContext,
  ValidationVerdict,
  WatchdogOptions,
} from './definitions/profile.js';

export {
  defineTool,
  COLLABORATION_TOOL_NAMES,
  DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS,
  DEFAULT_TOOL_GROUP,
  DEFAULT_TOOL_KIND,
  DEFAULT_TOOL_MAX_LIFETIME_MS,
  LAYER7_NOTICE_NAMES,
  RESERVED_TOOL_NAMES,
  TOOL_GROUP,
  TOOL_KIND,
  intersectGroupPatterns,
  isValidGroupPattern,
} from './definitions/tool.js';
export type {
  ApprovalDecision,
  ApprovalEvaluationContext,
  ApprovalPolicy,
  SystemToolRole,
  ToolBackground,
  ToolContext,
  ToolDefinition,
  ToolDelivery,
  ToolInput,
  ToolOwner,
} from './definitions/tool.js';

export { defineMcpTools, McpToolSource } from './definitions/mcpTool.js';

export { validateProvider, modelBindingHash, splitModel } from './definitions/provider.js';
export type {
  AuthScheme,
  InputModality,
  OutputLimitField,
  Provider,
  ProviderModel,
  ProviderType,
  ThinkingEffortKey,
} from './definitions/provider.js';

export { REASONING_EFFORTS, isReasoningEffort } from './definitions/configOptions.js';
export type { ReasoningEffort } from './definitions/configOptions.js';

// Errors
export { ServiceError } from './errors/serviceError.js';
export { ModelError } from './errors/modelError.js';

// Protocol & LLM types
export { chatCompletions, estimateInputTokens } from './llm/protocol.js';
export { openaiResponses } from './llm/openaiResponses.js';
export { anthropicMessages } from './llm/anthropicMessages.js';
export { defaultProtocol } from './llm/defaultProtocol.js';
export type {
  ContentBlock,
  ImageMediaType,
  InputContentPart,
  ModelEvent,
  ModelMessage,
  ModelMessagePart,
  ModelPayload,
  ModelRequest,
  ModelResult,
  ModelTool,
  ModelToolCall,
  ProviderProtocol,
  StoredMessagePart,
  Usage,
  UsageField,
} from './llm/types.js';

// Directives (Layer 2)
export type {
  DirectiveBehavior,
  DirectiveControl,
  DirectiveOptions,
  DirectiveResult,
  DirectiveSubmission,
} from './session/directive.js';

// Sideband & Probe (Layer 3)
export type { SidebandCommit, SidebandSnapshot } from './core/sideband/commit.js';
export type { SidebandOutcome, SidebandSpec } from './core/sideband/sideband.js';
export type { ProbeOptions, ProbeResult } from './session/probe.js';

// Compaction & Context Units (Layer 4)
export type {
  CompactionLifecycleEvent,
  CompactionOutcome,
  CompactionRunOptions,
  CompactionSettledStatus,
  CompactionTriggerKind,
} from './core/execution/compaction.js';
export type { ContextUnit, ContextUnitKind, ContextUnitsSnapshot } from './core/context/units.js';
export type { CompactionPlan, CompactionPlanSpan } from './core/context/compactionPlan.js';

// HITL InteractionChannel (Layer 5)
export type {
  AskUserResolution,
  InteractionChannel,
  InteractionFilter,
  InteractionHook,
  InteractionResolution,
  InteractionSubscribeOptions,
  ToolApprovalResolution,
} from './session/interactions.js';
export type {
  InteractionKind,
  InteractionRecord,
  InteractionStatus,
  InteractionTimeoutBehavior,
} from './records/interaction.js';

// Topology, Records, Timeline & Surface Projections
export type { ConversationListFilter, CreateConversationOptions, TopologyPolicy } from './session/registry.js';
export { SESSION_SCHEMA_VERSION } from './records/conversation.js';
export type {
  ActiveBinding,
  CompactionUnitRange,
  CompactionViewEntry,
  CompactionViewRecord,
  ConversationCreator,
  ConversationLifecycle,
  ConversationRecord,
  ConversationToolPool,
  InboxMessageRecord,
  PauseReason,
  PostEventWakeMode,
  ReActPhase,
  SessionMetaRecord,
  SessionOverridesLayer,
  SessionOverridesPatch,
  SessionOverridesRecord,
  SessionOverridesView,
  SidebandRunRecord,
  StoredMessage,
  StoredToolCallEntry,
  ToolOverrideState,
  TurnRecord,
} from './records/conversation.js';
export type { SyntheticExchangeKind, SyntheticExchangeRecord, SyntheticExchangeSpec } from './records/synthetic.js';
export type {
  TaskBoardItem,
  TaskBoardItemInput,
  TaskBoardNoticeProjection,
  TaskBoardRecord,
  TaskBoardStatus,
  TaskBoardSummary,
} from './records/taskBoard.js';
export type { PointKind, TimelineBranch, TimelineNode, TimelinePoint } from './records/timeline.js';
export type {
  AnnouncedToolGroup,
  AnnouncedToolPool,
  ContextBudgetSnapshot,
  Layer7Notice,
  Layer7NoticeName,
} from './core/model/request.js';
export type { ActivityConversation, ActivityRequest, ActivityView, RequestStage } from './core/surface/activity.js';
export type { ContextView } from './core/surface/context.js';
export type { ToolFactView } from './core/surface/facts.js';
export type { TurnListEntry } from './core/surface/inputs.js';
export type { ResponseView } from './core/surface/response.js';
export type { ToolEvent } from './core/surface/toolEvents.js';
export type {
  UsageCache,
  UsageConversationGroup,
  UsageMetric,
  UsageModelGroup,
  UsagePurposeGroup,
  UsageQuery,
  UsageTokens,
  UsageTotals,
  UsageView,
} from './core/surface/usage.js';
export type {
  ImplementationView,
  MessagePage,
  MessageView,
  SessionView,
  TurnResultView,
} from './core/surface/views.js';
export type {
  WatchCompactionStatus,
  WatchCompactionTrigger,
  WatchEvent,
  WatchOptions,
  WatchStream,
} from './session/watch.js';

// Clock hook for deterministic testing
export { useClock, clock } from './util/time.js';
export type { Clock, Timer } from './util/time.js';
