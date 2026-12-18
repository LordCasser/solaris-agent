//! Solaris Agent Rust SDK — Unified orthogonal cloud agent runtime (Layers 1–5).

pub mod definitions;
pub mod errors;
pub mod llm;
mod observation;
mod records;
mod runtime;
pub mod server;
pub mod session;
mod storage;
mod surface;
pub mod util;

pub use crate::definitions::{
    ApprovalDecision, ApprovalEvaluationContext, ApprovalPolicy, BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES,
    BackgroundOptions, BoxFuture, CompactionOptions, CompletionPolicy, ContentPart, ContextOptions,
    ConversationConfigurePatch, DEFAULT_APPROVAL_TIMEOUT_MS, DEFAULT_ASK_TIMEOUT_MS,
    DEFAULT_BACKGROUND_TRIGGER_RATIO, DEFAULT_BLOCKING_LIMIT_RATIO, DEFAULT_CATALOG_BUDGET_TOKENS,
    DEFAULT_DISCOVER_MAX_DEPTH, DEFAULT_DISCOVER_MAX_DIRECTORIES,
    DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES, DEFAULT_MAX_RESOURCES_PER_SKILL,
    DEFAULT_MAX_SETTLE_BOUNCES, DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS,
    DEFAULT_MODEL_RETRY_MAX_ATTEMPTS, DEFAULT_MODEL_RETRY_MAX_DELAY_MS,
    DEFAULT_MODEL_RETRY_ON_MID_STREAM, DEFAULT_RECALL_MAX_PAGE_BYTES,
    DEFAULT_RECALL_SPINE_MAX_BYTES, DEFAULT_SKILL_IGNORE_DIRS, DEFAULT_TASK_BOARD_MAX_ITEMS,
    DEFAULT_TASK_BOARD_STALE_STEPS, DEFAULT_TASK_BOARD_VISIBILITY,
    DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS, DEFAULT_TOOL_GROUP, DEFAULT_TOOL_KIND,
    DEFAULT_TOOL_MAX_LIFETIME_MS, DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO, DelegationOptions,
    DiscoverSkillsOptions, DiscoveredSkill, DynamicApprovalFn, ERROR_CONTENT_MAX_BYTES,
    EffortOverride, HumanInteractionOptions, InheritSkillsMode, KnowledgeOptions,
    LAYER7_NOTICE_NAMES, MAX_MODEL_RETRY_INITIAL_DELAY_MS, MAX_MODEL_RETRY_MAX_ATTEMPTS,
    MAX_MODEL_RETRY_MAX_DELAY_MS, MAX_RECALL_MAX_PAGE_BYTES, MAX_RECALL_SPINE_MAX_BYTES,
    MAX_SKILL_BODY_BYTES, MAX_SKILL_ID_BYTES, MAX_SKILL_ID_SEGMENTS, MAX_SKILL_SEGMENT_BYTES,
    MAX_TOOL_OUTPUT_BYTES, MAX_TOOL_OUTPUT_CONTEXT_RATIO, MIN_BATCH_PER_CALL_OUTPUT_BYTES,
    MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES, MIN_RECALL_MAX_PAGE_BYTES, MIN_TOOL_OUTPUT_BYTES,
    MaxOutputTokensOverride, McpToolSource, MetadataOverride, ModelRetryOptions, OutputValidateFn,
    ParseSkillOptions, ParsedSkill, ProfileDefinition, ProfileLimits, ProfileModelsOptions,
    ProfileOptions, REASONING_EFFORTS, RESERVED_TOOL_NAMES, RecallOptions, ResolveSpawnFn,
    RetentionPolicy, SKILL_INLINE_RECEIPT_BYTES,
    SettleCandidate, SettleDecision, SettlePolicyFn, SettleProbeFn, SettleProbeOptions,
    SettleProbeResult, SidebandToolsMode, SkillDefinition, SkillDiagnosticSeverity,
    SkillDirParseResult, SkillDisclosureMode, SkillDiscoveryDiagnostic, SkillDiscoveryResult,
    SkillDuplicatePolicy, SkillIdStrategy, SkillMarkdownParseResult, SkillResourceEntry,
    SkillResourceKind, SkillSummary, SkillValidationMode, SpawnResolution, SpawnResolveContext,
    TOOL_OUTPUT_BYTES_PER_TOKEN, TaskBoardConfig, TaskBoardVisibility, ToolBackground, ToolContext,
    ToolDefinition, ToolDelivery, ToolDiscoveryMode, ToolExecuteFn, ToolOptions, ToolOwner,
    ToolParseFn, ToolPoolConfig, ToolPoolMode, ToolSchedulingOptions, ToolStatus, ToolToModelFn,
    ToolToModelPartsFn, TurnSettleContext, TurnValidationContext, ValidationVerdict,
    define_mcp_tools, define_profile, define_tool, is_reserved_tool_name, is_valid_skill_id,
    is_valid_skill_pattern, is_valid_skill_resource_path, match_skill_pattern,
    resolve_single_tool_output_limit, resolve_tool_output_limit,
};
pub use crate::errors::{Error, Result, UpstreamRawError};
pub use crate::llm::{CustomProxyConfig, DefaultProtocol, ModelStream, Protocol, ProxyConfig};
pub use crate::records::attempt::UsageQuery;
pub use crate::records::conversation::{ConversationToolPool, SESSION_SCHEMA_VERSION};
pub use crate::records::runtime_event::{
    PERSISTENT_RUNTIME_EVENT_KINDS, RUNTIME_EVENT_KINDS, RuntimeEventSpec,
    TRANSIENT_RUNTIME_EVENT_KINDS,
};
pub use crate::records::{
    MAX_PARTIAL_OUTPUT_BLOCKS, MAX_PARTIAL_OUTPUT_REASONING_BYTES, MAX_PARTIAL_OUTPUT_TEXT_BYTES,
    PartialOutputBlock, TurnPartialOutput,
};
pub use crate::runtime::execution::compaction::CompactOptions;
pub use crate::runtime::sideband::{SidebandCommit, SidebandCompleteFn, SidebandOptions};
#[cfg(feature = "mcp")]
pub use crate::runtime::tools::mcp::{McpConnection, connect_stdio_mcp};
pub use crate::server::{
    AgentServer, AgentServerOptions, BindingFallbackContext, BindingFallbackDecision,
    BindingFallbackFn, BindingFallbackPhase, BindingFallbackPolicy, BindingFallbackReason,
    CreateSessionOptions, DEFAULT_JOURNAL_FILE, DEFAULT_LOCK_FILE, DEFAULT_SESSIONS_DIR,
    DefaultModelErrorDecision, EffectiveOverrideScope, ForkSessionOptions, InspectorSessionView,
    ModelCapabilitySummary, ModelDefaultsSnapshot, ModelErrorContext, ModelErrorDecision,
    ModelErrorPolicy, ModelErrorPolicyFn, ModelErrorPurpose, ModelErrorSnapshot, ModelProtocol,
    OverrideScope, OverridesLayer, ProfileModelDefaults, ServerToolEntry, SessionInspector,
    SessionOverridesPatch, SessionOverridesView, SessionSummary, SessionSummaryStatus,
    SessionToolEntry, StorageLayout, StorageLockScope, StorageOptions, ToolGroupUpdate,
    ToolListFilter, ToolOverrideState, UpdateSurfacePatch, UpdateSurfaceResult,
    create_agent_server,
};
pub use crate::session::{
    ArtifactKind, ArtifactSlice, ArtifactSource, ArtifactSourceKind, BranchSummary,
    ConversationHandle, ConversationRegistry, CreateConversationOptions, CredentialResolverFn,
    DEFAULT_READ_ARTIFACT_BYTES, DEFAULT_WATCH_QUEUE_BYTES, DEFAULT_WATCH_QUEUE_ITEMS,
    DirectiveBehavior, DirectiveOptions, InteractionCallbackFn, InteractionChannel,
    InteractionSubscription, MAX_CONFIGURED_WATCH_QUEUE_BYTES, MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
    MAX_READ_ARTIFACT_BYTES, MAX_WATCH_QUEUE_BYTES, MAX_WATCH_QUEUE_ITEMS, MIN_WATCH_QUEUE_BYTES,
    MIN_WATCH_QUEUE_ITEMS, MessageSummariesOptions, MessageSummary, MessageSummaryPage,
    MessagesPage, MessagesPageOptions, MessagesPageQuery, PostToInboxOptions, ProbeOptions,
    ReadArtifactOptions, Session, ToolFactsByRefsOptions, ToolFactsByRefsResult, ToolFactsOptions,
    UpdateMetadataOptions, WATCH_EVENT_TYPES, WatchOptions, WatchServerOptions, WatchStream,
};
pub use crate::surface::{
    MIN_SKILL_WATCH_POLL_INTERVAL_MS, SkillLoader, SkillLoaderOptions, SkillReloadCallbackFn,
    SkillReloadEvent, SkillReloadResult, SkillTransformFn, SkillWatchOptions, discover_skills,
    parse_skill_dir, parse_skill_markdown,
};
pub use crate::util::time::{Clock, Timer, use_clock};
