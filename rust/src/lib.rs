//! Solaris Agent Rust SDK — Unified orthogonal cloud agent runtime (Layers 1–5).

mod core;
pub mod definitions;
pub mod errors;
pub mod llm;
mod records;
pub mod server;
pub mod session;
mod storage;
pub mod util;

pub use crate::core::execution::compaction::CompactOptions;
pub use crate::core::sideband::{SidebandCommit, SidebandCompleteFn, SidebandOptions};
#[cfg(feature = "mcp")]
pub use crate::core::tool::mcp::{McpConnection, connect_stdio_mcp};
pub use crate::definitions::{
    ApprovalDecision, ApprovalEvaluationContext, ApprovalPolicy, BackgroundOptions, BoxFuture,
    CompactionOptions, CompletionPolicy, ContentPart, ContextOptions, DEFAULT_APPROVAL_TIMEOUT_MS,
    DEFAULT_ASK_TIMEOUT_MS, DEFAULT_BACKGROUND_TRIGGER_RATIO, DEFAULT_BLOCKING_LIMIT_RATIO,
    DEFAULT_MAX_SETTLE_BOUNCES, DEFAULT_TASK_BOARD_MAX_ITEMS, DEFAULT_TASK_BOARD_STALE_STEPS,
    DEFAULT_TASK_BOARD_VISIBILITY, DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS,
    DEFAULT_TOOL_MAX_LIFETIME_MS, DelegationOptions, DiscoverableSkillsOptions, DynamicApprovalFn,
    HumanInteractionOptions, KnowledgeOptions, McpToolSource, OutputValidateFn, ProfileDefinition,
    ProfileLimits, ProfileModelsOptions, ProfileOptions, RESERVED_TOOL_NAMES, RetentionPolicy,
    SettleCandidate, SettleDecision, SettlePolicyFn, SettleProbeFn, SettleProbeOptions,
    SettleProbeResult, SkillCatalogEntry, TaskBoardConfig, TaskBoardVisibility, ToolBackground,
    ToolContext, ToolDefinition, ToolExecuteFn, ToolOptions, ToolParseFn, ToolSchedulingOptions,
    ToolToModelFn, ToolToModelPartsFn, TurnSettleContext, TurnValidationContext,
    ValidationVerdict, define_mcp_tools, define_profile, define_tool,
};
pub use crate::errors::{Error, Result};
pub use crate::llm::{DefaultProtocol, ModelStream, Protocol};
pub use crate::server::{
    AgentServer, AgentServerOptions, CreateSessionOptions, DEFAULT_JOURNAL_FILE,
    DEFAULT_LOCK_FILE, DEFAULT_SESSIONS_DIR, ForkSessionOptions, ResolveSpawnMetadataContext,
    ResolveSpawnMetadataFn, StorageLayout, StorageLockScope, StorageOptions, create_agent_server,
};
pub use crate::session::{
    ConversationHandle, ConversationRegistry, CreateConversationOptions, CredentialResolverFn,
    DirectiveOptions, InteractionCallbackFn, InteractionChannel, InteractionSubscription,
    MAX_WATCH_QUEUE_BYTES, MAX_WATCH_QUEUE_ITEMS, PostEventOptions, Session, WatchStream,
};
pub use crate::util::time::{Clock, Timer, use_clock};
