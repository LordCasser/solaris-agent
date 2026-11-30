//! Public declaration factories and static validation for Profile, Tool, Provider, and optional MCP.

pub mod mcp_tool;
pub mod profile;
pub(crate) mod provider;
pub mod tool;

pub use mcp_tool::{McpToolSource, define_mcp_tools};
pub use profile::{
    BackgroundOptions, CompactionOptions, CompletionPolicy, ContextOptions,
    DEFAULT_APPROVAL_TIMEOUT_MS, DEFAULT_ASK_TIMEOUT_MS, DEFAULT_BACKGROUND_TRIGGER_RATIO,
    DEFAULT_BLOCKING_LIMIT_RATIO, DEFAULT_MAX_SETTLE_BOUNCES, DEFAULT_TASK_BOARD_MAX_ITEMS,
    DEFAULT_TASK_BOARD_STALE_STEPS, DEFAULT_TASK_BOARD_VISIBILITY, DelegationOptions,
    DiscoverableSkillsOptions, HumanInteractionOptions, KnowledgeOptions, OutputValidateFn,
    ProfileDefinition, ProfileLimits, ProfileModelsOptions, ProfileOptions, RetentionPolicy,
    SettleCandidate, SettleDecision, SettlePolicyFn, SettleProbeFn, SettleProbeOptions,
    SettleProbeResult, SkillCatalogEntry, TaskBoardConfig, TaskBoardVisibility,
    ToolSchedulingOptions, TurnSettleContext, TurnValidationContext, ValidationVerdict,
    define_profile,
};
pub use tool::{
    ApprovalDecision, ApprovalEvaluationContext, ApprovalPolicy, BoxFuture, ContentPart,
    DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS, DEFAULT_TOOL_MAX_LIFETIME_MS, DynamicApprovalFn,
    RESERVED_TOOL_NAMES, ToolBackground, ToolContext, ToolDefinition, ToolExecuteFn, ToolOptions,
    ToolParseFn, ToolToModelFn, ToolToModelPartsFn, define_tool,
};
