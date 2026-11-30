//! Public declaration factories and static validation for Profile, Tool, Provider, and optional MCP.

pub mod mcp_tool;
pub mod profile;
pub(crate) mod provider;
pub mod tool;

pub use mcp_tool::{McpToolSource, define_mcp_tools};
pub use profile::{
    BackgroundOptions, CompactionOptions, CompletionPolicy, ContextOptions, CredentialResolverFn,
    DEFAULT_APPROVAL_TIMEOUT_MS, DEFAULT_ASK_TIMEOUT_MS, DEFAULT_BACKGROUND_TRIGGER_RATIO,
    DEFAULT_BLOCKING_LIMIT_RATIO, DEFAULT_MAX_SETTLE_BOUNCES, DEFAULT_TASK_BOARD_MAX_ITEMS,
    DEFAULT_TASK_BOARD_STALE_STEPS, DEFAULT_TASK_BOARD_VISIBILITY, DelegationOptions,
    DiscoverableSkillsOptions, HumanInteractionOptions, KnowledgeOptions, OutputValidateFn,
    ProfileDefinition, ProfileLimits, ProfileModelsOptions, ProfileOptions,
    ResolveSpawnMetadataContext, ResolveSpawnMetadataFn, RetentionPolicy, SettleCandidate,
    SettleDecision, SettlePolicyFn, SettleProbeFn, SettleProbeOptions, SettleProbeResult,
    SidebandToolsMode, SkillCatalogEntry, TaskBoardConfig, TaskBoardVisibility, ToolDiscoveryMode,
    ToolPoolConfig, ToolPoolMode, ToolSchedulingOptions, TurnSettleContext, TurnValidationContext,
    ValidationVerdict, define_profile,
};
pub use tool::{
    ApprovalDecision, ApprovalEvaluationContext, ApprovalPolicy, BoxFuture, ContentPart,
    DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS, DEFAULT_TOOL_GROUP, DEFAULT_TOOL_KIND,
    DEFAULT_TOOL_MAX_LIFETIME_MS, DynamicApprovalFn, LAYER7_NOTICE_NAMES, RESERVED_TOOL_NAMES,
    ToolBackground, ToolContext, ToolDefinition, ToolDelivery, ToolExecuteFn, ToolOptions,
    ToolOwner, ToolParseFn, ToolStatus, ToolToModelFn, ToolToModelPartsFn, define_tool,
};
pub(crate) use tool::{
    tool_fingerprint, valid_tool_group, valid_tool_group_pattern, valid_tool_kind, valid_tool_name,
};
