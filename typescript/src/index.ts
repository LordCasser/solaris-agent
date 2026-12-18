/** Public package entrypoint for `solaris-agent` (unified multi-conversation TypeScript SDK). */

// Server & Session lifecycle
export { createAgentServer, DEFAULT_MODEL_ERROR_POLICY } from './server/agentServer.js';
export type {
  AgentServer,
  AgentServerOptions,
  BindingFallbackContext,
  BindingFallbackDecision,
  BindingFallbackPhase,
  BindingFallbackPolicy,
  BindingFallbackReason,
  CreateSessionOptions,
  DefaultModelErrorDecision,
  ForkSessionOptions,
  InspectorConversationSummary,
  InspectorSessionView,
  InspectorToolFactsOptions,
  InspectorToolValueOptions,
  ListSkillsFilter,
  ListToolsFilter,
  ModelCapabilitySummary,
  ModelDefaultsSnapshot,
  ModelErrorContext,
  ModelErrorDecision,
  ModelErrorPolicy,
  ModelErrorSnapshot,
  OpenSessionOptions,
  ProfileModelDefaults,
  ResolveBindingFallback,
  ResolveModelErrorPolicy,
  ServerToolView,
  SessionSummary,
  SessionSummaryStatus,
  SkillDefinition,
  SkillSummary,
  StorageLayoutMode,
  StorageLockScope,
  StorageOptions,
  ToolGroupUpdate,
  UpdateSurfacePatch,
  UpdateSurfaceResult,
} from './server/agentServer.js';
export { SessionInspector } from './session/inspector.js';
export type { ToolGroupSnapshot } from './surface/snapshot.js';
export type {
  OverrideScope,
  SessionToolStatus,
  SessionToolView,
} from './surface/toolPool.js';
export { Session } from './session/session.js';
export type {
  ConversationHandle,
  ConversationRegistryHandle,
  CreateChildConversationInput,
  RebindOptions,
  RecoveryReport,
  ResolveCredential,
  ResumeResult,
  RewindOptions,
  RewindResult,
  SafePointsPage,
  SessionDirectiveOptions,
  SessionPostToInboxOptions,
  SetOverridesOptions,
  UpdateMetadataOptions,
} from './session/session.js';
export type {
  PostToInboxDelivery,
  PostToInboxOptions,
  PostToInboxResult,
} from './runtime/collaboration/inbox.js';

// Agent Skills (agentskills.io parser, live in-memory SkillLoader, disk discovery & validators)
export { createSkillLoader } from './surface/skillLoader.js';
export type {
  SkillLoader,
  SkillLoaderOptions,
  SkillReloadEvent,
  SkillReloadResult,
  SkillSurfaceSink,
  SkillWatchOptions,
} from './surface/skillLoader.js';
export {
  discoverSkills,
  parseSkillDir,
  parseSkillMarkdown,
} from './surface/skillParser.js';
export {
  DEFAULT_CATALOG_BUDGET_TOKENS,
  MAX_SKILL_BODY_BYTES,
  MAX_SKILL_ID_BYTES,
  MAX_SKILL_ID_SEGMENTS,
  SKILL_ID_SEGMENT,
  SKILL_INLINE_RECEIPT_BYTES,
  isValidSkillId,
  isValidSkillPattern,
  isValidSkillPrefixFilter,
  matchesSkillPattern,
} from './definitions/skill.js';
export type {
  DiscoveredSkill,
  DiscoverSkillsOptions,
  DiscoverSkillsResult,
  ParsedSkill,
  ParseSkillDirOptions,
  ParseSkillDirResult,
  ParseSkillMarkdownOptions,
  ParseSkillMarkdownResult,
  SkillDisclosurePolicy,
  SkillDiscoveryDiagnostic,
  SkillDiscoverySeverity,
  SkillDuplicateStrategy,
  SkillIdStrategy,
  SkillResourceEntry,
  SkillResourceKind,
  SkillValidationMode,
} from './definitions/skill.js';

// Declarative Profiles, Tools, Providers, MCP
export {
  defineProfile,
  resolveSingleToolOutputLimit,
  resolveToolOutputLimit,
  BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
  DEFAULT_APPROVAL_TIMEOUT_MS,
  DEFAULT_ASK_TIMEOUT_MS,
  DEFAULT_BACKGROUND_TRIGGER_RATIO,
  DEFAULT_BLOCKING_LIMIT_RATIO,
  DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
  DEFAULT_MAX_SETTLE_BOUNCES,
  DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS,
  DEFAULT_MODEL_RETRY_MAX_ATTEMPTS,
  DEFAULT_MODEL_RETRY_MAX_DELAY_MS,
  DEFAULT_MODEL_RETRY_ON_MID_STREAM,
  DEFAULT_RECALL_MAX_PAGE_BYTES,
  DEFAULT_RECALL_SPINE_MAX_BYTES,
  DEFAULT_TASK_BOARD_MAX_ITEMS,
  DEFAULT_TASK_BOARD_STALE_STEPS,
  DEFAULT_TASK_BOARD_VISIBILITY,
  DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO,
  ERROR_CONTENT_MAX_BYTES,
  MAX_MODEL_RETRY_ATTEMPTS,
  MAX_MODEL_RETRY_INITIAL_DELAY_MS,
  MAX_MODEL_RETRY_MAX_DELAY_MS,
  MAX_RECALL_MAX_PAGE_BYTES,
  MAX_RECALL_SPINE_MAX_BYTES,
  MAX_TOOL_OUTPUT_BYTES,
  MAX_TOOL_OUTPUT_CONTEXT_RATIO,
  MIN_BATCH_PER_CALL_OUTPUT_BYTES,
  MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES,
  MIN_RECALL_MAX_PAGE_BYTES,
  MIN_TOOL_OUTPUT_BYTES,
  TOOL_OUTPUT_BYTES_PER_TOKEN,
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
  ModelRetryOptions,
  NormalizedModelRetryPolicy,
  NormalizedTaskBoardConfig,
  ProfileDefinition,
  ProfileInput,
  ProfileLimits,
  ProfileModelsOptions,
  RecallOptions,
  ResolveSpawn,
  RetentionPolicy,
  SessionLimitOptions,
  SettleCandidate,
  SettleDecision,
  SettlePolicyFn,
  SettleProbeOptions,
  SettleProbeResult,
  SidebandToolsMode,
  SkillInheritancePolicy,
  SpawnResolution,
  SpawnResolveContext,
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
  isReservedToolName,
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

export { defineMcpTools, McpToolSource } from './runtime/tools/mcpTool.js';

export {
  validateProvider,
  modelBindingHash,
  splitModel,
  resolveEffectiveProvider,
} from './definitions/provider.js';
export type {
  AuthScheme,
  InputModality,
  OutputLimitField,
  Provider,
  ProviderAuth,
  ProviderEndpoint,
  ProviderModel,
  ProviderType,
  ThinkingEffortKey,
} from './definitions/provider.js';

export { REASONING_EFFORTS, isReasoningEffort } from './definitions/configOptions.js';
export type { ReasoningEffort } from './definitions/configOptions.js';

// Errors
export { ServiceError } from './errors/serviceError.js';
export { INVALID_STREAM_REASONS, ModelError, RETRYABLE_MODEL_CODES, TRANSPORT_SOURCES } from './errors/modelError.js';
export type {
  InvalidStreamReason,
  ModelErrorDetails,
  RetryableModelCode,
  TransportDiagnostic,
  TransportSource,
  UpstreamDiagnostic,
  UpstreamRawError,
} from './errors/modelError.js';

// Protocol & LLM types
export { chatCompletions } from './llm/protocol.js';
export { estimateInputTokens } from './llm/estimate.js';
export { openaiResponses } from './llm/openaiResponses.js';
export { anthropicMessages } from './llm/anthropicMessages.js';
export { createDefaultProtocol, defaultProtocol } from './llm/defaultProtocol.js';
export type { CustomProxyConfig, DefaultProtocolOptions, ProxyConfig } from './llm/proxy.js';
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

// Directives & Configuration (Layer 5)
export type {
  ConfigureConversationPatch,
  ConfigureConversationResult,
  DirectiveBehavior,
  DirectiveControl,
  DirectiveOptions,
  DirectiveResult,
  DirectiveSubmission,
} from './session/directiveValidation.js';

// Sideband & Probe (Layer 3)
export type {
  ProbeOptions,
  ProbeResult,
  SidebandCommit,
  SidebandOutcome,
  SidebandSnapshot,
  SidebandSpec,
} from './runtime/sideband.js';

// Compaction & Context Units (Layer 4)
export type {
  CompactionLifecycleEvent,
  CompactionOutcome,
  CompactionRunOptions,
  CompactionSettledStatus,
  CompactionTriggerKind,
} from './runtime/execution/compaction.js';
export type { ContextUnit, ContextUnitKind, ContextUnitsSnapshot } from './runtime/context/units.js';
export type { CompactionPlan, CompactionPlanSpan } from './runtime/context/compactionPlan.js';

// HITL InteractionChannel (Layer 5)
export type {
  AskUserResolution,
  InteractionChannel,
  InteractionFilter,
  InteractionHook,
  InteractionResolution,
  InteractionSubscribeOptions,
  ToolApprovalResolution,
} from './runtime/interaction.js';
export type {
  InteractionKind,
  InteractionRecord,
  InteractionStatus,
  InteractionTimeoutBehavior,
} from './records/interaction.js';

// Topology, Records, Timeline & Observation Projections
export type { ConversationListFilter, TopologyPolicy } from './session/registry.js';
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
  PostToInboxWakeMode,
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
export {
  MAX_PARTIAL_OUTPUT_BLOCKS,
  MAX_PARTIAL_OUTPUT_REASONING_BYTES,
  MAX_PARTIAL_OUTPUT_TEXT_BYTES,
} from './records/partialOutput.js';
export type {
  PartialOutputBlock,
  TurnPartialOutput,
} from './records/partialOutput.js';
export {
  PERSISTENT_RUNTIME_EVENT_KINDS,
  RUNTIME_EVENT_KINDS,
  TRANSIENT_RUNTIME_EVENT_KINDS,
} from './records/runtimeEvent.js';
export type {
  PersistentRuntimeEventKind,
  RuntimeEventKind,
  RuntimeEventSpec,
  StagedRuntimeEventRecord,
  TransientRuntimeEventKind,
} from './records/runtimeEvent.js';
export type {
  DelegationKind,
  DelegationOutcome,
  DelegationRecord,
  DelegationSettledStatus,
  DelegationStatus,
} from './records/delegation.js';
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
  RequestPurpose,
} from './runtime/context/request.js';
export type { ActivityConversation, ActivityRequest, ActivityView, RequestStage } from './observation/activity.js';
export { DEFAULT_READ_ARTIFACT_LIMIT, MAX_READ_ARTIFACT_LIMIT } from './observation/artifacts.js';
export type {
  ArtifactKind,
  ArtifactSlice,
  ArtifactSource,
  ArtifactSourceOptions,
  ReadArtifactOptions,
} from './observation/artifacts.js';
export type { ContextView } from './observation/context.js';
export type {
  ToolFactsByRefsOptions,
  ToolFactsByRefsResult,
  ToolFactsQueryOptions,
  ToolFactView,
  ToolScheduleView,
} from './observation/facts.js';
export type { CallContinuation, ContinuationKind } from './runtime/tools/records.js';
export type { TurnListEntry, TurnsQueryOptions } from './observation/inputs.js';
export type { ResponseView } from './observation/response.js';
export { MAX_WATCH_TOOL_RAW_ARGUMENTS_BYTES } from './observation/toolEvents.js';
export type { ToolEvent } from './observation/toolEvents.js';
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
} from './observation/usage.js';
export type {
  BranchSummary,
  ConversationMessagesPageOptions,
  ConversationMessageSummariesOptions,
  ImplementationView,
  MessageRole,
  MessagesPage,
  MessagesPageOptions,
  MessageSummariesOptions,
  MessageSummary,
  MessageSummaryPage,
  MessageView,
  SessionView,
  TurnResultView,
} from './observation/views.js';
export {
  DEFAULT_WATCH_QUEUE_BYTES,
  DEFAULT_WATCH_QUEUE_ITEMS,
  MAX_CONFIGURED_WATCH_QUEUE_BYTES,
  MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
  MIN_WATCH_QUEUE_BYTES,
  MIN_WATCH_QUEUE_ITEMS,
  WATCH_EVENT_TYPES,
} from './observation/watch.js';
export type {
  AttemptRetryWatchEvent,
  ConversationBindingChangedField,
  ConversationBindingWatchEvent,
  ConversationWatchOptions,
  UsageWatchEvent,
  WatchCompactionStatus,
  WatchCompactionTrigger,
  WatchEvent,
  WatchEventType,
  WatchOptions,
  WatchServerOptions,
  WatchStream,
  WatchUsageAttemptStatus,
} from './observation/watch.js';

// Clock hook for deterministic testing
export { useClock, clock } from './util/time.js';
export type { Clock, Timer } from './util/time.js';
