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
    ApprovalDecision, ApprovalEvaluationContext, ApprovalPolicy, BackgroundOptions, BoxFuture,
    CompactionOptions, CompletionPolicy, ContentPart, ContextOptions, DEFAULT_APPROVAL_TIMEOUT_MS,
    DEFAULT_ASK_TIMEOUT_MS, DEFAULT_BACKGROUND_TRIGGER_RATIO, DEFAULT_BLOCKING_LIMIT_RATIO,
    DEFAULT_MAX_SETTLE_BOUNCES, DEFAULT_TASK_BOARD_MAX_ITEMS, DEFAULT_TASK_BOARD_STALE_STEPS,
    DEFAULT_TASK_BOARD_VISIBILITY, DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS, DEFAULT_TOOL_GROUP,
    DEFAULT_TOOL_KIND, DEFAULT_TOOL_MAX_LIFETIME_MS, DelegationOptions, DiscoverableSkillsOptions,
    DynamicApprovalFn, HumanInteractionOptions, KnowledgeOptions, LAYER7_NOTICE_NAMES,
    McpToolSource, OutputValidateFn, ProfileDefinition, ProfileLimits, ProfileModelsOptions,
    ProfileOptions, RESERVED_TOOL_NAMES, RetentionPolicy, SettleCandidate, SettleDecision,
    SettlePolicyFn, SettleProbeFn, SettleProbeOptions, SettleProbeResult, SidebandToolsMode,
    SkillCatalogEntry, TaskBoardConfig, TaskBoardVisibility, ToolBackground, ToolContext,
    ToolDefinition, ToolDelivery, ToolDiscoveryMode, ToolExecuteFn, ToolOptions, ToolOwner,
    ToolParseFn, ToolPoolConfig, ToolPoolMode, ToolSchedulingOptions, ToolStatus, ToolToModelFn,
    ToolToModelPartsFn, TurnSettleContext, TurnValidationContext, ValidationVerdict,
    define_mcp_tools, define_profile, define_tool,
};
pub use crate::errors::{Error, Result};
pub use crate::llm::{DefaultProtocol, ModelStream, Protocol};
pub use crate::records::conversation::{ConversationToolPool, SESSION_SCHEMA_VERSION};
pub use crate::runtime::execution::compaction::CompactOptions;
pub use crate::runtime::sideband::{SidebandCommit, SidebandCompleteFn, SidebandOptions};
#[cfg(feature = "mcp")]
pub use crate::runtime::tools::mcp::{McpConnection, connect_stdio_mcp};
pub use crate::server::{
    AgentServer, AgentServerOptions, CreateSessionOptions, DEFAULT_JOURNAL_FILE,
    DEFAULT_LOCK_FILE, DEFAULT_SESSIONS_DIR, EffectiveOverrideScope, ForkSessionOptions,
    OverrideScope, OverridesLayer, ResolveSpawnMetadataContext, ResolveSpawnMetadataFn,
    ServerToolEntry, SessionOverridesPatch, SessionOverridesView, SessionToolEntry, StorageLayout,
    StorageLockScope, StorageOptions, ToolGroupUpdate, ToolListFilter, ToolOverrideState,
    UpdateSurfacePatch, UpdateSurfaceResult, create_agent_server,
};
pub use crate::session::{
    ConversationHandle, ConversationRegistry, CreateConversationOptions, CredentialResolverFn,
    DirectiveBehavior, DirectiveOptions, InteractionCallbackFn, InteractionChannel,
    InteractionSubscription, MAX_WATCH_QUEUE_BYTES, MAX_WATCH_QUEUE_ITEMS, PostEventOptions,
    ProbeOptions, Session, WatchStream,
};
pub use crate::util::time::{Clock, Timer, use_clock};
