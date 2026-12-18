//! Public declaration factories and static validation for Profile, Tool, Skill, Provider, and optional MCP.

pub mod mcp_tool;
pub mod profile;
pub(crate) mod provider;
pub mod skill;
pub mod tool;

pub use mcp_tool::{McpToolSource, define_mcp_tools};
pub use provider::REASONING_EFFORTS;
pub use profile::{
    BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES, BackgroundOptions, CompactionOptions, CompletionPolicy,
    ContextOptions, ConversationConfigurePatch, CredentialResolverFn, DEFAULT_APPROVAL_TIMEOUT_MS,
    DEFAULT_ASK_TIMEOUT_MS, DEFAULT_BACKGROUND_TRIGGER_RATIO, DEFAULT_BLOCKING_LIMIT_RATIO,
    DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES, DEFAULT_MAX_SETTLE_BOUNCES,
    DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS, DEFAULT_MODEL_RETRY_MAX_ATTEMPTS,
    DEFAULT_MODEL_RETRY_MAX_DELAY_MS, DEFAULT_MODEL_RETRY_ON_MID_STREAM,
    DEFAULT_RECALL_MAX_PAGE_BYTES, DEFAULT_RECALL_SPINE_MAX_BYTES, DEFAULT_TASK_BOARD_MAX_ITEMS,
    DEFAULT_TASK_BOARD_STALE_STEPS, DEFAULT_TASK_BOARD_VISIBILITY,
    DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO, DelegationOptions, ERROR_CONTENT_MAX_BYTES, EffortOverride,
    HumanInteractionOptions, InheritSkillsMode, KnowledgeOptions, MAX_MODEL_RETRY_INITIAL_DELAY_MS,
    MAX_MODEL_RETRY_MAX_ATTEMPTS, MAX_MODEL_RETRY_MAX_DELAY_MS, MAX_RECALL_MAX_PAGE_BYTES,
    MAX_RECALL_SPINE_MAX_BYTES, MAX_TOOL_OUTPUT_BYTES, MAX_TOOL_OUTPUT_CONTEXT_RATIO,
    MIN_BATCH_PER_CALL_OUTPUT_BYTES, MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES,
    MIN_RECALL_MAX_PAGE_BYTES, MIN_TOOL_OUTPUT_BYTES, MaxOutputTokensOverride, MetadataOverride,
    ModelRetryOptions, OutputValidateFn, ProfileDefinition, ProfileLimits, ProfileModelsOptions,
    ProfileOptions, RecallOptions, ResolveSpawnFn, RetentionPolicy, SettleCandidate,
    SettleDecision, SettlePolicyFn, SettleProbeFn, SettleProbeOptions, SettleProbeResult,
    SidebandToolsMode, SpawnResolution, SpawnResolveContext, TOOL_OUTPUT_BYTES_PER_TOKEN,
    TaskBoardConfig, TaskBoardVisibility, ToolDiscoveryMode, ToolPoolConfig, ToolPoolMode,
    ToolSchedulingOptions, TurnSettleContext, TurnValidationContext, ValidationVerdict,
    define_profile, resolve_single_tool_output_limit, resolve_tool_output_limit,
};
pub(crate) use profile::{
    ResolvedModelRetry, resolve_model_retry, validate_context_options, validate_model_retry,
};
pub use skill::{
    DEFAULT_CATALOG_BUDGET_TOKENS, DEFAULT_DISCOVER_MAX_DEPTH, DEFAULT_DISCOVER_MAX_DIRECTORIES,
    DEFAULT_MAX_RESOURCES_PER_SKILL, DEFAULT_SKILL_IGNORE_DIRS, DiscoverSkillsOptions,
    DiscoveredSkill, MAX_SKILL_BODY_BYTES, MAX_SKILL_ID_BYTES, MAX_SKILL_ID_SEGMENTS,
    MAX_SKILL_SEGMENT_BYTES, ParseSkillOptions, ParsedSkill, SKILL_INLINE_RECEIPT_BYTES,
    SkillDefinition, SkillDiagnosticSeverity, SkillDirParseResult, SkillDisclosureMode,
    SkillDiscoveryDiagnostic, SkillDiscoveryResult, SkillDuplicatePolicy, SkillIdStrategy,
    SkillMarkdownParseResult, SkillResourceEntry, SkillResourceKind, SkillSummary,
    SkillValidationMode, is_valid_skill_id, is_valid_skill_pattern, is_valid_skill_resource_path,
    match_skill_pattern,
};
pub use tool::{
    ApprovalDecision, ApprovalEvaluationContext, ApprovalPolicy, BoxFuture, ContentPart,
    DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS, DEFAULT_TOOL_GROUP, DEFAULT_TOOL_KIND,
    DEFAULT_TOOL_MAX_LIFETIME_MS, DynamicApprovalFn, LAYER7_NOTICE_NAMES, RESERVED_TOOL_NAMES,
    ToolBackground, ToolContext, ToolDefinition, ToolDelivery, ToolExecuteFn, ToolOptions,
    ToolOwner, ToolParseFn, ToolStatus, ToolToModelFn, ToolToModelPartsFn, define_tool,
    is_reserved_tool_name,
};
pub(crate) use tool::{
    tool_fingerprint, valid_tool_group, valid_tool_group_pattern, valid_tool_kind, valid_tool_name,
};
