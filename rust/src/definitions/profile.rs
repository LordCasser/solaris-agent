//! Declarative Profile definition: completion policy, retention, scheduling, HITL, compaction, and 3-tier quotas.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::definitions::provider::{REASONING_EFFORTS, split_model};
use crate::definitions::skill::{
    DEFAULT_CATALOG_BUDGET_TOKENS, SkillDisclosureMode, is_valid_skill_id, is_valid_skill_pattern,
};
use crate::definitions::tool::{
    ApprovalPolicy, BoxFuture, ToolDelivery, is_reserved_tool_name, valid_tool_group_pattern,
    valid_tool_name,
};
use crate::errors::{Error, Result};

pub const DEFAULT_ASK_TIMEOUT_MS: u64 = 300_000;
pub const DEFAULT_APPROVAL_TIMEOUT_MS: u64 = 300_000;
pub const DEFAULT_BACKGROUND_TRIGGER_RATIO: f64 = 0.75;
pub const DEFAULT_BLOCKING_LIMIT_RATIO: f64 = 0.95;
pub const DEFAULT_MAX_SETTLE_BOUNCES: usize = 5;
pub const DEFAULT_TASK_BOARD_VISIBILITY: TaskBoardVisibility = TaskBoardVisibility::Tree;
pub const DEFAULT_TASK_BOARD_STALE_STEPS: usize = 4;
pub const DEFAULT_TASK_BOARD_MAX_ITEMS: usize = 24;
pub const DEFAULT_MODEL_RETRY_MAX_ATTEMPTS: u32 = 4;
pub const MAX_MODEL_RETRY_MAX_ATTEMPTS: u32 = 10;
pub const DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS: u64 = 500;
pub const MAX_MODEL_RETRY_INITIAL_DELAY_MS: u64 = 60_000;
pub const DEFAULT_MODEL_RETRY_MAX_DELAY_MS: u64 = 30_000;
pub const MAX_MODEL_RETRY_MAX_DELAY_MS: u64 = 300_000;
pub const DEFAULT_MODEL_RETRY_ON_MID_STREAM: bool = true;
pub const TOOL_OUTPUT_BYTES_PER_TOKEN: usize = 4;
pub const DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO: f64 = 0.10;
pub const MAX_TOOL_OUTPUT_CONTEXT_RATIO: f64 = 0.50;
pub const MIN_TOOL_OUTPUT_BYTES: usize = 8_192;
pub const MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES: usize = 4_096;
pub const MAX_TOOL_OUTPUT_BYTES: usize = 262_144;
pub const DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES: usize = 65_536;
pub const BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES: usize = 393_216;
pub const MIN_BATCH_PER_CALL_OUTPUT_BYTES: usize = 1_024;
pub const ERROR_CONTENT_MAX_BYTES: usize = 8_192;
pub const DEFAULT_RECALL_MAX_PAGE_BYTES: usize = 16_384;
pub const MIN_RECALL_MAX_PAGE_BYTES: usize = 2_048;
pub const MAX_RECALL_MAX_PAGE_BYTES: usize = 65_536;
pub const DEFAULT_RECALL_SPINE_MAX_BYTES: usize = 2_048;
pub const MAX_RECALL_SPINE_MAX_BYTES: usize = 8_192;

pub(crate) fn valid_profile_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > 64 {
        return false;
    }
    bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'_' | b'.' | b'-'))
}

pub(crate) fn valid_conversation_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'_' | b'.' | b'-'))
}

#[derive(Clone, Debug)]
pub struct TurnValidationContext {
    pub session_id: String,
    pub conversation_id: String,
    pub parent_conversation_id: Option<String>,
    pub depth: u32,
    pub profile_key: String,
    pub conversation_metadata: Option<Value>,
    pub turn_id: String,
    pub call_ref: String,
}

#[derive(Clone, Debug)]
pub enum ValidationVerdict {
    Accepted {
        normalized_output: Option<Value>,
    },
    Rejected {
        feedback: String,
        code: Option<String>,
    },
}

pub type OutputValidateFn =
    Arc<dyn Fn(Value, TurnValidationContext) -> BoxFuture<ValidationVerdict> + Send + Sync>;

/// Async credential resolver callback: receives `provider.auth.credentialRef` and returns the secret token.
pub type CredentialResolverFn = Arc<dyn Fn(String) -> BoxFuture<Result<String>> + Send + Sync>;

/// Declarative skill inheritance mode for `Profile.delegation`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum InheritSkillsMode {
    /// Do not inherit parent pinned skills (default).
    #[default]
    None,
    /// Inherit `parent_pinned_skills ∩ child_allowed_skills` (preserving parent order).
    Intersect,
}

impl InheritSkillsMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Intersect => "intersect",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "none" => Some(Self::None),
            "intersect" => Some(Self::Intersect),
            _ => None,
        }
    }
}

/// Three-way metadata override returned inside [`SpawnResolution`] so omitted vs explicit `null` is unambiguous.
#[derive(Clone, Debug, PartialEq, Default)]
pub enum MetadataOverride {
    /// Inherit `parent_metadata` read-only (default).
    #[default]
    Inherit,
    /// Explicitly clear child metadata (`None`).
    Clear,
    /// Bind a custom JSON object (`<= 16 KiB`) on the child conversation.
    Set(Value),
}

/// Three-way reasoning effort override distinguishing omitted (`Unspecified`), explicit `null` (`Clear`),
/// and an explicit effort tier (`Set`).
///
/// - `Unspecified`: caller omitted the field (at birth, resolves via profile default rules; in a
///   configure patch, retains the current value).
/// - `Clear`: explicitly clears `activeBinding.effort` (`null`, omitted on wire).
/// - `Set(String)`: explicitly binds a reasoning effort string (no `.trim()`).
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub enum EffortOverride {
    /// Omitted by caller (birth resolves via profile default; configure patch keeps current value).
    #[default]
    Unspecified,
    /// Explicitly clear `activeBinding.effort` (`null`).
    Clear,
    /// Explicitly bind a reasoning effort string (no `.trim()`).
    Set(String),
}

/// Three-way `maxOutputTokens` override distinguishing omitted (`Unspecified`), explicit `null`
/// (`Clear` -> reset to profile clamped default or omit), and an explicit positive limit (`Set`).
///
/// - `Unspecified`: caller omitted the field (at birth, resolves via profile default rules; in a
///   configure patch, retains the current value).
/// - `Clear`: explicitly clears custom `maxOutputTokens` override (falls back to clamped
///   `profile.models.max_output_tokens`, or omits the key when profile sets none).
/// - `Set(u64)`: explicitly binds a positive `maxOutputTokens` ceiling.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub enum MaxOutputTokensOverride {
    /// Omitted by caller (birth resolves via profile default; configure patch keeps current value).
    #[default]
    Unspecified,
    /// Explicitly clear custom `maxOutputTokens` (`null`).
    Clear,
    /// Explicitly bind a positive `maxOutputTokens` ceiling.
    Set(u64),
}

/// Non-waking configuration patch passed to `conversations().configure(cid, patch)` and
/// `ConversationHandle::configure(patch)`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ConversationConfigurePatch {
    pub model: Option<String>,
    pub effort: EffortOverride,
    pub max_output_tokens: MaxOutputTokensOverride,
}

impl ConversationConfigurePatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    pub fn with_effort(mut self, effort: impl Into<String>) -> Self {
        self.effort = EffortOverride::Set(effort.into());
        self
    }

    pub fn clear_effort(mut self) -> Self {
        self.effort = EffortOverride::Clear;
        self
    }

    pub fn with_max_output_tokens(mut self, max_output_tokens: u64) -> Self {
        self.max_output_tokens = MaxOutputTokensOverride::Set(max_output_tokens);
        self
    }

    pub fn clear_max_output_tokens(mut self) -> Self {
        self.max_output_tokens = MaxOutputTokensOverride::Clear;
        self
    }

    pub fn is_empty(&self) -> bool {
        self.model.is_none()
            && self.effort == EffortOverride::Unspecified
            && self.max_output_tokens == MaxOutputTokensOverride::Unspecified
    }
}

/// Read-only context passed to `AgentServerOptions::resolve_spawn` when `conversation_spawn` creates a child conversation.
#[derive(Clone, Debug)]
pub struct SpawnResolveContext {
    pub session_id: String,
    pub parent_conversation_id: String,
    pub parent_profile_id: String,
    pub parent_model: String,
    pub parent_effort: Option<String>,
    pub parent_metadata: Option<Value>,
    pub parent_pinned_skills: Vec<String>,
    pub parent_instruction_preset: Option<String>,
    pub child_conversation_id: String,
    pub profile_id: String,
    pub requested_model: Option<String>,
    pub requested_effort: EffortOverride,
    pub requested_skills: Option<Vec<String>>,
    pub signal: tokio::sync::watch::Receiver<bool>,
}

/// Authoritative host resolution returned by `AgentServerOptions::resolve_spawn`.
#[derive(Clone, Debug, Default)]
pub struct SpawnResolution {
    pub metadata: MetadataOverride,
    pub skills: Option<Vec<String>>,
    pub instruction_preset: Option<String>,
    pub initial_tasks: Option<Vec<Value>>,
    pub model: Option<String>,
    pub effort: EffortOverride,
    pub max_output_tokens: MaxOutputTokensOverride,
}

impl SpawnResolution {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_metadata(mut self, metadata: Value) -> Self {
        self.metadata = MetadataOverride::Set(metadata);
        self
    }

    pub fn clear_metadata(mut self) -> Self {
        self.metadata = MetadataOverride::Clear;
        self
    }

    pub fn with_skills(mut self, skills: Vec<String>) -> Self {
        self.skills = Some(skills);
        self
    }

    pub fn with_instruction_preset(mut self, preset: impl Into<String>) -> Self {
        self.instruction_preset = Some(preset.into());
        self
    }

    pub fn with_initial_tasks(mut self, tasks: Vec<Value>) -> Self {
        self.initial_tasks = Some(tasks);
        self
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    pub fn with_effort(mut self, effort: impl Into<String>) -> Self {
        self.effort = EffortOverride::Set(effort.into());
        self
    }

    pub fn clear_effort(mut self) -> Self {
        self.effort = EffortOverride::Clear;
        self
    }

    pub fn with_max_output_tokens(mut self, max_output_tokens: u64) -> Self {
        self.max_output_tokens = MaxOutputTokensOverride::Set(max_output_tokens);
        self
    }

    pub fn clear_max_output_tokens(mut self) -> Self {
        self.max_output_tokens = MaxOutputTokensOverride::Clear;
        self
    }
}

pub type ResolveSpawnFn =
    Arc<dyn Fn(SpawnResolveContext) -> BoxFuture<Result<Option<SpawnResolution>>> + Send + Sync>;

/// Candidate turn output inspected by `on_before_settle` / `settle_presets`.
#[derive(Clone, Debug, PartialEq)]
pub enum SettleCandidate {
    Reply {
        text: String,
        model: String,
        response_ref: String,
    },
    Contract {
        output: Value,
    },
}

/// Tool propagation strategy for sideband / probe / compaction sampling requests.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SidebandToolsMode {
    /// Inherit the conversation's effective `tools` array with `tool_choice: "none"` (preserves KV cache).
    #[default]
    Inherit,
    /// Omit `tools` and `tool_choice` completely and fold historical tool blocks into plain text.
    Disabled,
}

impl SidebandToolsMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Inherit => "inherit",
            Self::Disabled => "disabled",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "inherit" => Some(Self::Inherit),
            "disabled" => Some(Self::Disabled),
            _ => None,
        }
    }
}

/// Conversation tool pool lifecycle mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ToolPoolMode {
    /// Freeze allowed tools at conversation creation (default).
    #[default]
    Locked,
    /// Dynamically follow host `tool_groups` and `Profile.tools` at each `BoundaryCommit`.
    Dynamic,
}

impl ToolPoolMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Locked => "locked",
            Self::Dynamic => "dynamic",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "locked" => Some(Self::Locked),
            "dynamic" => Some(Self::Dynamic),
            _ => None,
        }
    }
}

/// Mounting policy for built-in `search_tools` discovery.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum ToolDiscoveryMode {
    /// Mount `search_tools` only when the effective deferred pool is non-empty (default).
    #[default]
    Auto,
    /// Always mount `search_tools` and constant `<deferred_tools>` guidance for stable KV prefixes.
    Always,
}

impl ToolDiscoveryMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Always => "always",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "auto" => Some(Self::Auto),
            "always" => Some(Self::Always),
            _ => None,
        }
    }
}

/// Declarative neutral tool pool policy attached to a `Profile`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolPoolConfig {
    pub mode: ToolPoolMode,
    pub groups: Vec<String>,
    pub dynamic_delivery: ToolDelivery,
    pub discovery: ToolDiscoveryMode,
}

impl Default for ToolPoolConfig {
    fn default() -> Self {
        Self {
            mode: ToolPoolMode::Locked,
            groups: Vec::new(),
            dynamic_delivery: ToolDelivery::Deferred,
            discovery: ToolDiscoveryMode::Auto,
        }
    }
}

impl ToolPoolConfig {
    pub fn locked() -> Self {
        Self::default()
    }

    pub fn dynamic(groups: Vec<String>) -> Self {
        Self {
            mode: ToolPoolMode::Dynamic,
            groups,
            dynamic_delivery: ToolDelivery::Deferred,
            discovery: ToolDiscoveryMode::Auto,
        }
    }

    pub fn with_groups(mut self, groups: Vec<String>) -> Self {
        self.groups = groups;
        self
    }

    pub fn with_dynamic_delivery(mut self, delivery: ToolDelivery) -> Self {
        self.dynamic_delivery = delivery;
        self
    }

    pub fn with_discovery(mut self, discovery: ToolDiscoveryMode) -> Self {
        self.discovery = discovery;
        self
    }
}

/// Zero-mutation sideband probe options exposed inside [`TurnSettleContext`].
#[derive(Clone, Debug)]
pub struct SettleProbeOptions {
    pub prompt: String,
    pub output_schema: Option<Value>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub max_output_tokens: Option<u64>,
    pub tools_mode: SidebandToolsMode,
}

impl SettleProbeOptions {
    pub fn new(prompt: impl Into<String>) -> Self {
        Self {
            prompt: prompt.into(),
            output_schema: None,
            model: None,
            effort: None,
            max_output_tokens: None,
            tools_mode: SidebandToolsMode::Inherit,
        }
    }
}

/// Result of invoking [`TurnSettleContext::probe`].
#[derive(Clone, Debug)]
pub struct SettleProbeResult {
    pub output: Value,
    pub raw_text: String,
    pub snapshot_seq: u64,
    pub request_ref: String,
    pub usage: Option<Value>,
}

pub type SettleProbeFn =
    Arc<dyn Fn(SettleProbeOptions) -> BoxFuture<Result<SettleProbeResult>> + Send + Sync>;

/// Read-only context supplied to `ProfileOptions::on_before_settle` and `settle_presets[preset]`.
#[derive(Clone)]
pub struct TurnSettleContext {
    pub session_id: String,
    pub conversation_id: String,
    pub parent_conversation_id: Option<String>,
    pub depth: u32,
    pub profile_key: String,
    pub turn_id: String,
    pub candidate: SettleCandidate,
    pub bounce_count: usize,
    pub max_settle_bounces: usize,
    pub preset: Option<String>,
    pub conversation_metadata: Option<Value>,
    pub task_board: Option<Value>,
    pub cancel: tokio::sync::watch::Receiver<bool>,
    probe_fn: SettleProbeFn,
}

impl TurnSettleContext {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        session_id: String,
        conversation_id: String,
        parent_conversation_id: Option<String>,
        depth: u32,
        profile_key: String,
        turn_id: String,
        candidate: SettleCandidate,
        bounce_count: usize,
        max_settle_bounces: usize,
        preset: Option<String>,
        conversation_metadata: Option<Value>,
        task_board: Option<Value>,
        cancel: tokio::sync::watch::Receiver<bool>,
        probe_fn: SettleProbeFn,
    ) -> Self {
        Self {
            session_id,
            conversation_id,
            parent_conversation_id,
            depth,
            profile_key,
            turn_id,
            candidate,
            bounce_count,
            max_settle_bounces,
            preset,
            conversation_metadata,
            task_board,
            cancel,
            probe_fn,
        }
    }

    /// Execute a read-only sideband probe against the current conversation's closed prefix
    /// (including the uncommitted/current reply candidate for 100% prefix KV cache parity).
    pub fn probe(&self, options: SettleProbeOptions) -> BoxFuture<Result<SettleProbeResult>> {
        (self.probe_fn)(options)
    }
}

/// Decision returned by `on_before_settle` / `settle_presets[preset]`.
#[derive(Clone, Debug)]
pub enum SettleDecision {
    Settle {
        normalized_output: Option<Value>,
    },
    Continue {
        feedback: String,
        source: Option<String>,
    },
    Pause {
        reason: Option<String>,
    },
}

pub type SettlePolicyFn =
    Arc<dyn Fn(TurnSettleContext) -> BoxFuture<Result<SettleDecision>> + Send + Sync>;

/// Cross-conversation read visibility scope for a conversation's optional `TaskBoard`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskBoardVisibility {
    SelfOnly,
    Ancestors,
    Tree,
}

impl TaskBoardVisibility {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::SelfOnly => "self",
            Self::Ancestors => "ancestors",
            Self::Tree => "tree",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "self" => Some(Self::SelfOnly),
            "ancestors" => Some(Self::Ancestors),
            "tree" => Some(Self::Tree),
            _ => None,
        }
    }
}

/// Progressive configuration options for per-conversation `TaskBoard`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskBoardConfig {
    pub visibility: TaskBoardVisibility,
    pub stale_steps_reminder: usize,
    pub require_clean_on_settle: bool,
    pub max_items: usize,
}

impl Default for TaskBoardConfig {
    fn default() -> Self {
        Self::enabled()
    }
}

impl TaskBoardConfig {
    pub fn enabled() -> Self {
        Self {
            visibility: DEFAULT_TASK_BOARD_VISIBILITY,
            stale_steps_reminder: DEFAULT_TASK_BOARD_STALE_STEPS,
            require_clean_on_settle: true,
            max_items: DEFAULT_TASK_BOARD_MAX_ITEMS,
        }
    }
}

#[derive(Clone)]
pub enum CompletionPolicy {
    Open,
    Strict {
        output_schema: Value,
        validate: Option<OutputValidateFn>,
    },
    Collaborative {
        output_schema: Value,
        validate: Option<OutputValidateFn>,
    },
}

impl CompletionPolicy {
    pub fn mode_str(&self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Strict { .. } => "strict",
            Self::Collaborative { .. } => "collaborative",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetentionPolicy {
    Persistent,
    Ephemeral,
}

impl RetentionPolicy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Persistent => "persistent",
            Self::Ephemeral => "ephemeral",
        }
    }

    pub fn parse_str(s: &str) -> Option<Self> {
        match s {
            "persistent" => Some(Self::Persistent),
            "ephemeral" => Some(Self::Ephemeral),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ProfileModelsOptions {
    pub default: String,
    pub allowed: Option<Vec<String>>,
    pub default_effort: Option<String>,
    pub max_output_tokens: Option<u64>,
}

#[derive(Clone, Debug, Default)]
pub struct DelegationOptions {
    pub allowed_profiles: Vec<String>,
    pub max_depth: u32,
    /// Maximum number of non-closed direct children (including in-flight `pendingSpawn`
    /// reservations) a parent conversation may hold simultaneously. Persistent children occupy
    /// a slot while `idle | active | paused` and release it immediately upon `terminate()`.
    pub max_open_children: u32,
    pub default_retention: Option<RetentionPolicy>,
    pub allow_communication: Option<bool>,
    pub allow_configure: Option<bool>,
    pub inherit_skills: InheritSkillsMode,
}

impl DelegationOptions {
    pub fn with_max_open_children(mut self, max_open_children: u32) -> Self {
        self.max_open_children = max_open_children;
        self
    }
}

#[derive(Clone, Debug, Default)]
pub struct ToolSchedulingOptions {
    pub max_concurrent_tools: Option<u64>,
    pub serial_tools: Vec<String>,
}

#[derive(Clone, Debug, Default)]
pub struct BackgroundOptions {
    pub max_tasks: Option<usize>,
    pub allow_detach: Option<bool>,
}

#[derive(Clone, Default)]
pub struct HumanInteractionOptions {
    pub allow_ask_user: bool,
    pub ask_timeout_ms: Option<u64>,
    pub on_ask_timeout: Option<String>,
    pub approval_timeout_ms: Option<u64>,
    pub approval_policy: Option<ApprovalPolicy>,
}

/// Declarative skill & knowledge selector attached to a `Profile` (zero disk scanning).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KnowledgeOptions {
    pub static_text: Option<String>,
    pub default_skills: Vec<String>,
    pub allowed_skills: Vec<String>,
    pub disclosure: SkillDisclosureMode,
    /// Token budget for inline `<available_skills>` disclosure (`Some(2048)` by default; `None` = unlimited).
    pub catalog_budget_tokens: Option<usize>,
}

impl Default for KnowledgeOptions {
    fn default() -> Self {
        Self {
            static_text: None,
            default_skills: Vec::new(),
            allowed_skills: Vec::new(),
            disclosure: SkillDisclosureMode::Auto,
            catalog_budget_tokens: Some(DEFAULT_CATALOG_BUDGET_TOKENS),
        }
    }
}

impl KnowledgeOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_static_text(mut self, text: impl Into<String>) -> Self {
        self.static_text = Some(text.into());
        self
    }

    pub fn with_default_skills(mut self, skills: Vec<String>) -> Self {
        self.default_skills = skills;
        self
    }

    pub fn with_allowed_skills(mut self, patterns: Vec<String>) -> Self {
        self.allowed_skills = patterns;
        self
    }

    pub fn with_disclosure(mut self, disclosure: SkillDisclosureMode) -> Self {
        self.disclosure = disclosure;
        self
    }

    pub fn with_catalog_budget_tokens(mut self, budget: Option<usize>) -> Self {
        self.catalog_budget_tokens = budget;
        self
    }
}

#[derive(Clone, Debug, Default)]
pub struct CompactionOptions {
    pub prompt: Option<String>,
    pub background_trigger_ratio: Option<f64>,
    pub blocking_limit_ratio: Option<f64>,
    pub model: Option<String>,
    pub tools_mode: Option<SidebandToolsMode>,
    pub max_output_tokens: Option<u64>,
    pub effort: Option<String>,
}

impl CompactionOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_prompt(mut self, prompt: impl Into<String>) -> Self {
        self.prompt = Some(prompt.into());
        self
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    pub fn with_tools_mode(mut self, tools_mode: SidebandToolsMode) -> Self {
        self.tools_mode = Some(tools_mode);
        self
    }

    pub fn with_max_output_tokens(mut self, max_output_tokens: u64) -> Self {
        self.max_output_tokens = Some(max_output_tokens);
        self
    }

    pub fn with_effort(mut self, effort: impl Into<String>) -> Self {
        self.effort = Some(effort.into());
        self
    }
}

/// Pure local deterministic recall & `<unit_spine>` configuration (`Profile.context.recall`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecallOptions {
    /// Maximum serialized JSON page bytes returned by `recall_context`.
    /// Default: `16_384` (`16 KiB`). Valid range: `2_048..=65_536`.
    pub max_page_bytes: Option<usize>,
    /// Maximum byte budget for projection-time `<unit_spine>` inside `<compacted_context>`.
    /// Default: `2_048` (`2 KiB`). Valid range: `0..=8_192` (`0` disables `<unit_spine>`).
    pub spine_max_bytes: Option<usize>,
}

impl RecallOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_page_bytes(mut self, max_page_bytes: usize) -> Self {
        self.max_page_bytes = Some(max_page_bytes);
        self
    }

    pub fn with_spine_max_bytes(mut self, spine_max_bytes: usize) -> Self {
        self.spine_max_bytes = Some(spine_max_bytes);
        self
    }

    pub fn effective_max_page_bytes(&self) -> usize {
        self.max_page_bytes.unwrap_or(DEFAULT_RECALL_MAX_PAGE_BYTES)
    }

    pub fn effective_spine_max_bytes(&self) -> usize {
        self.spine_max_bytes
            .unwrap_or(DEFAULT_RECALL_SPINE_MAX_BYTES)
    }
}

#[derive(Clone, Debug, Default)]
pub struct ContextOptions {
    pub headroom_tokens: Option<u64>,
    pub compaction: Option<CompactionOptions>,
    pub recall: Option<RecallOptions>,
    /// Fraction of the active model's `contextTokens` allocated to a single tool output receipt.
    /// Default: `0.10` (`10%`). Valid range: finite `(0.0, 0.50]`.
    pub tool_output_context_ratio: Option<f64>,
    /// Hard upper ceiling in bytes for a single tool output receipt.
    /// Default: `262_144` (`256 KiB`). Valid range: `4_096..=262_144`.
    pub max_tool_output_bytes: Option<usize>,
}

impl ContextOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_recall(mut self, recall: RecallOptions) -> Self {
        self.recall = Some(recall);
        self
    }

    pub fn with_tool_output_context_ratio(mut self, ratio: f64) -> Self {
        self.tool_output_context_ratio = Some(ratio);
        self
    }

    pub fn with_max_tool_output_bytes(mut self, max_bytes: usize) -> Self {
        self.max_tool_output_bytes = Some(max_bytes);
        self
    }

    pub fn effective_tool_output_context_ratio(&self) -> f64 {
        self.tool_output_context_ratio
            .unwrap_or(DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO)
    }

    pub fn effective_max_tool_output_bytes(&self) -> usize {
        self.max_tool_output_bytes.unwrap_or(MAX_TOOL_OUTPUT_BYTES)
    }

    pub fn effective_recall_max_page_bytes(&self) -> usize {
        self.recall
            .as_ref()
            .map_or(DEFAULT_RECALL_MAX_PAGE_BYTES, RecallOptions::effective_max_page_bytes)
    }

    pub fn effective_recall_spine_max_bytes(&self) -> usize {
        self.recall
            .as_ref()
            .map_or(DEFAULT_RECALL_SPINE_MAX_BYTES, RecallOptions::effective_spine_max_bytes)
    }
}

pub(crate) fn validate_context_options(
    opts: Option<&ContextOptions>,
    profile_id: Option<&str>,
) -> Result<()> {
    let Some(ctx) = opts else {
        return Ok(());
    };
    let make_err = |field: &str| {
        let mut details = serde_json::Map::new();
        if let Some(pid) = profile_id {
            details.insert("profile".to_owned(), json!(pid));
        }
        details.insert("field".to_owned(), json!(field));
        Error::new("invalid-profile", 400).with_details(Value::Object(details))
    };
    if let Some(ratio) = ctx.tool_output_context_ratio
        && (!ratio.is_finite() || ratio <= 0.0 || ratio > MAX_TOOL_OUTPUT_CONTEXT_RATIO)
    {
        return Err(make_err("context.toolOutputContextRatio"));
    }
    if let Some(max_bytes) = ctx.max_tool_output_bytes
        && !(MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES..=MAX_TOOL_OUTPUT_BYTES).contains(&max_bytes)
    {
        return Err(make_err("context.maxToolOutputBytes"));
    }
    if let Some(ref recall) = ctx.recall {
        if let Some(mp) = recall.max_page_bytes
            && !(MIN_RECALL_MAX_PAGE_BYTES..=MAX_RECALL_MAX_PAGE_BYTES).contains(&mp)
        {
            return Err(make_err("context.recall.maxPageBytes"));
        }
        if let Some(sp) = recall.spine_max_bytes
            && sp > MAX_RECALL_SPINE_MAX_BYTES
        {
            return Err(make_err("context.recall.spineMaxBytes"));
        }
    }
    if let Some(ref comp) = ctx.compaction {
        let bg_r = comp
            .background_trigger_ratio
            .unwrap_or(DEFAULT_BACKGROUND_TRIGGER_RATIO);
        let blk_r = comp
            .blocking_limit_ratio
            .unwrap_or(DEFAULT_BLOCKING_LIMIT_RATIO);
        if !bg_r.is_finite()
            || !blk_r.is_finite()
            || !(0.0 < bg_r && bg_r < blk_r && blk_r < 1.0)
        {
            return Err(make_err("context.compaction"));
        }
        if let Some(ref prompt) = comp.prompt
            && prompt.trim().is_empty()
        {
            return Err(make_err("context.compaction.prompt"));
        }
        if let Some(ref model) = comp.model
            && split_model(model).is_err()
        {
            return Err(make_err("context.compaction.model"));
        }
        if comp.max_output_tokens == Some(0) {
            return Err(make_err("context.compaction.maxOutputTokens"));
        }
        if let Some(ref eff) = comp.effort
            && !REASONING_EFFORTS.contains(&eff.as_str())
        {
            return Err(make_err("context.compaction.effort"));
        }
    }
    Ok(())
}

/// Resolve the dynamic single-call inline tool output byte limit from the active model's
/// `contextTokens` and optional [`ContextOptions`] using deterministic IEEE-754 `f64` arithmetic.
pub fn resolve_single_tool_output_limit(
    context_tokens: Option<usize>,
    profile_context: Option<&ContextOptions>,
) -> usize {
    let ratio = profile_context
        .and_then(|c| c.tool_output_context_ratio)
        .filter(|r| r.is_finite() && *r > 0.0 && *r <= MAX_TOOL_OUTPUT_CONTEXT_RATIO)
        .unwrap_or(DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO);
    let ceiling = profile_context
        .and_then(|c| c.max_tool_output_bytes)
        .filter(|m| (MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES..=MAX_TOOL_OUTPUT_BYTES).contains(m))
        .unwrap_or(MAX_TOOL_OUTPUT_BYTES);
    if let Some(tokens) = context_tokens
        && tokens > 0
    {
        let window_bytes = tokens.saturating_mul(TOOL_OUTPUT_BYTES_PER_TOKEN);
        let floor_bytes = MIN_BATCH_PER_CALL_OUTPUT_BYTES
            .max(MIN_TOOL_OUTPUT_BYTES.min(ceiling).min(window_bytes));
        let raw_f = ((tokens as f64) * ratio * (TOOL_OUTPUT_BYTES_PER_TOKEN as f64)).floor();
        let raw = if raw_f.is_finite() && raw_f >= 0.0 {
            if raw_f >= (usize::MAX as f64) {
                usize::MAX
            } else {
                raw_f as usize
            }
        } else {
            0
        };
        return ceiling.min(floor_bytes.max(raw));
    }
    ceiling.min(DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES)
}

/// Resolve the dynamic per-call inline tool output byte limit for a tool batch of `batch_size`
/// parallel calls using deterministic IEEE-754 `f64` arithmetic.
pub fn resolve_tool_output_limit(
    context_tokens: Option<usize>,
    profile_context: Option<&ContextOptions>,
    batch_size: usize,
) -> usize {
    let single_limit = resolve_single_tool_output_limit(context_tokens, profile_context);
    if batch_size <= 1 {
        return single_limit;
    }
    let ratio = profile_context
        .and_then(|c| c.tool_output_context_ratio)
        .filter(|r| r.is_finite() && *r > 0.0 && *r <= MAX_TOOL_OUTPUT_CONTEXT_RATIO)
        .unwrap_or(DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO);
    let ceiling = profile_context
        .and_then(|c| c.max_tool_output_bytes)
        .filter(|m| (MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES..=MAX_TOOL_OUTPUT_BYTES).contains(m))
        .unwrap_or(MAX_TOOL_OUTPUT_BYTES);
    let batch_cap = if let Some(tokens) = context_tokens
        && tokens > 0
    {
        let window_bytes = tokens.saturating_mul(TOOL_OUTPUT_BYTES_PER_TOKEN);
        let batch_floor = MIN_BATCH_PER_CALL_OUTPUT_BYTES.max(
            16_384usize
                .min(ceiling.saturating_mul(batch_size))
                .min(window_bytes),
        );
        let batch_ratio = (ratio * 2.0_f64).min(0.30_f64);
        let raw_batch_f =
            ((tokens as f64) * batch_ratio * (TOOL_OUTPUT_BYTES_PER_TOKEN as f64)).floor();
        let raw_batch = if raw_batch_f.is_finite() && raw_batch_f >= 0.0 {
            if raw_batch_f >= (usize::MAX as f64) {
                usize::MAX
            } else {
                raw_batch_f as usize
            }
        } else {
            0
        };
        BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES.min(batch_floor.max(raw_batch))
    } else {
        BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES
    };
    let per_call_share = MIN_BATCH_PER_CALL_OUTPUT_BYTES.max(batch_cap / batch_size);
    single_limit.min(per_call_share)
}

/// Bounded in-step retry policy for retryable model protocol errors (`Profile.limits.modelRetry`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ModelRetryOptions {
    /// Total attempts per frozen model request (`1` disables automatic retries). Default: `4`. Range: `1..=10`.
    pub max_attempts: Option<u32>,
    /// Base backoff delay before the first retry in ms (`0` allows deterministic zero-delay tests). Default: `500`. Range: `0..=60_000`.
    pub initial_delay_ms: Option<u64>,
    /// Maximum backoff delay cap in ms (effective `max_delay_ms >= effective initial_delay_ms`). Default: `30_000`. Range: `0..=300_000`.
    pub max_delay_ms: Option<u64>,
    /// Whether to retry after `>= 1` non-empty preview delta was emitted on the failed attempt. Default: `true`.
    pub retry_on_mid_stream: Option<bool>,
}

impl ModelRetryOptions {
    pub fn new() -> Self {
        Self::default()
    }

    /// Convenience preset disabling automatic in-step retries (`max_attempts = Some(1)`).
    pub fn disabled() -> Self {
        Self {
            max_attempts: Some(1),
            ..Self::default()
        }
    }

    pub fn with_max_attempts(mut self, max_attempts: u32) -> Self {
        self.max_attempts = Some(max_attempts);
        self
    }

    pub fn with_initial_delay_ms(mut self, initial_delay_ms: u64) -> Self {
        self.initial_delay_ms = Some(initial_delay_ms);
        self
    }

    pub fn with_max_delay_ms(mut self, max_delay_ms: u64) -> Self {
        self.max_delay_ms = Some(max_delay_ms);
        self
    }

    pub fn with_retry_on_mid_stream(mut self, retry_on_mid_stream: bool) -> Self {
        self.retry_on_mid_stream = Some(retry_on_mid_stream);
        self
    }

    pub fn effective_max_attempts(&self) -> u32 {
        self.max_attempts.unwrap_or(DEFAULT_MODEL_RETRY_MAX_ATTEMPTS)
    }

    pub fn effective_initial_delay_ms(&self) -> u64 {
        self.initial_delay_ms
            .unwrap_or(DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS)
    }

    pub fn effective_max_delay_ms(&self) -> u64 {
        self.max_delay_ms.unwrap_or(DEFAULT_MODEL_RETRY_MAX_DELAY_MS)
    }

    pub fn effective_retry_on_mid_stream(&self) -> bool {
        self.retry_on_mid_stream
            .unwrap_or(DEFAULT_MODEL_RETRY_ON_MID_STREAM)
    }

    /// Canonical 4-field camelCase JSON representation (identical for omitted, all-`None`, and explicit defaults).
    pub fn to_canonical_json(&self) -> Value {
        json!({
            "maxAttempts": self.effective_max_attempts(),
            "initialDelayMs": self.effective_initial_delay_ms(),
            "maxDelayMs": self.effective_max_delay_ms(),
            "retryOnMidStream": self.effective_retry_on_mid_stream(),
        })
    }
}

/// Fully resolved effective `modelRetry` policy values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedModelRetry {
    pub max_attempts: u32,
    pub initial_delay_ms: u64,
    pub max_delay_ms: u64,
    pub retry_on_mid_stream: bool,
}

impl ResolvedModelRetry {
    pub(crate) fn to_canonical_json(&self) -> Value {
        json!({
            "maxAttempts": self.max_attempts,
            "initialDelayMs": self.initial_delay_ms,
            "maxDelayMs": self.max_delay_ms,
            "retryOnMidStream": self.retry_on_mid_stream,
        })
    }
}

pub(crate) fn resolve_model_retry(opts: Option<&ModelRetryOptions>) -> ResolvedModelRetry {
    match opts {
        Some(mr) => ResolvedModelRetry {
            max_attempts: mr.effective_max_attempts(),
            initial_delay_ms: mr.effective_initial_delay_ms(),
            max_delay_ms: mr.effective_max_delay_ms(),
            retry_on_mid_stream: mr.effective_retry_on_mid_stream(),
        },
        None => ResolvedModelRetry {
            max_attempts: DEFAULT_MODEL_RETRY_MAX_ATTEMPTS,
            initial_delay_ms: DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS,
            max_delay_ms: DEFAULT_MODEL_RETRY_MAX_DELAY_MS,
            retry_on_mid_stream: DEFAULT_MODEL_RETRY_ON_MID_STREAM,
        },
    }
}

pub(crate) fn validate_model_retry(
    opts: Option<&ModelRetryOptions>,
    profile_id: Option<&str>,
) -> Result<()> {
    let Some(mr) = opts else {
        return Ok(());
    };
    let make_err = |field: &str| {
        let mut details = serde_json::Map::new();
        if let Some(pid) = profile_id {
            details.insert("profile".to_owned(), json!(pid));
        }
        details.insert("field".to_owned(), json!(field));
        Error::new("invalid-profile", 400).with_details(Value::Object(details))
    };
    if let Some(max_attempts) = mr.max_attempts
        && !(1..=MAX_MODEL_RETRY_MAX_ATTEMPTS).contains(&max_attempts)
    {
        return Err(make_err("limits.modelRetry.maxAttempts"));
    }
    if let Some(initial_delay_ms) = mr.initial_delay_ms
        && initial_delay_ms > MAX_MODEL_RETRY_INITIAL_DELAY_MS
    {
        return Err(make_err("limits.modelRetry.initialDelayMs"));
    }
    if let Some(max_delay_ms) = mr.max_delay_ms
        && max_delay_ms > MAX_MODEL_RETRY_MAX_DELAY_MS
    {
        return Err(make_err("limits.modelRetry.maxDelayMs"));
    }
    let resolved = resolve_model_retry(Some(mr));
    if resolved.max_delay_ms < resolved.initial_delay_ms {
        return Err(make_err("limits.modelRetry.maxDelayMs"));
    }
    Ok(())
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProfileLimits {
    pub max_turn_steps: Option<u64>,
    pub max_turn_model_calls: Option<u64>,
    pub max_turn_tool_calls: Option<u64>,
    pub turn_duration_ms: Option<u64>,
    pub max_queued_inputs: Option<usize>,
    pub stream_idle_timeout_ms: Option<u64>,
    pub tool_execution_timeout_ms: Option<u64>,
    pub max_session_tokens: Option<u64>,
    pub model_retry: Option<ModelRetryOptions>,
}

#[derive(Clone)]
pub struct ProfileDefinition {
    pub id: String,
    pub instructions: String,
    pub instruction_presets: BTreeMap<String, String>,
    pub models: ProfileModelsOptions,
    pub tools: Vec<String>,
    pub deferred_tools: Vec<String>,
    pub tool_pool: Option<ToolPoolConfig>,
    pub completion: CompletionPolicy,
    pub on_before_settle: Option<SettlePolicyFn>,
    pub settle_presets: BTreeMap<String, SettlePolicyFn>,
    pub max_settle_bounces: Option<usize>,
    pub retention: RetentionPolicy,
    pub delegation: Option<DelegationOptions>,
    pub tool_scheduling: Option<ToolSchedulingOptions>,
    pub background: Option<BackgroundOptions>,
    pub human_interaction: Option<HumanInteractionOptions>,
    pub knowledge: Option<KnowledgeOptions>,
    pub context: Option<ContextOptions>,
    pub task_board: Option<TaskBoardConfig>,
    pub limits: ProfileLimits,
}

impl ProfileDefinition {
    pub fn effective_tool_pool(&self) -> ToolPoolConfig {
        self.tool_pool.clone().unwrap_or_default()
    }

    pub(crate) fn effective_recall_max_page_bytes(&self) -> usize {
        self.context
            .as_ref()
            .map_or(DEFAULT_RECALL_MAX_PAGE_BYTES, ContextOptions::effective_recall_max_page_bytes)
    }

    pub(crate) fn effective_recall_spine_max_bytes(&self) -> usize {
        self.context
            .as_ref()
            .map_or(DEFAULT_RECALL_SPINE_MAX_BYTES, ContextOptions::effective_recall_spine_max_bytes)
    }
}

#[derive(Clone)]
pub struct ProfileOptions {
    pub id: String,
    pub instructions: String,
    pub instruction_presets: BTreeMap<String, String>,
    pub models: ProfileModelsOptions,
    pub tools: Vec<String>,
    pub deferred_tools: Vec<String>,
    pub tool_pool: Option<ToolPoolConfig>,
    pub completion: CompletionPolicy,
    pub on_before_settle: Option<SettlePolicyFn>,
    pub settle_presets: BTreeMap<String, SettlePolicyFn>,
    pub max_settle_bounces: Option<usize>,
    pub retention: RetentionPolicy,
    pub delegation: Option<DelegationOptions>,
    pub tool_scheduling: Option<ToolSchedulingOptions>,
    pub background: Option<BackgroundOptions>,
    pub human_interaction: Option<HumanInteractionOptions>,
    pub knowledge: Option<KnowledgeOptions>,
    pub context: Option<ContextOptions>,
    pub task_board: Option<TaskBoardConfig>,
    pub limits: ProfileLimits,
}

impl ProfileOptions {
    pub fn new(
        id: impl Into<String>,
        instructions: impl Into<String>,
        default_model: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            instructions: instructions.into(),
            instruction_presets: BTreeMap::new(),
            models: ProfileModelsOptions {
                default: default_model.into(),
                allowed: None,
                default_effort: None,
                max_output_tokens: None,
            },
            tools: Vec::new(),
            deferred_tools: Vec::new(),
            tool_pool: None,
            completion: CompletionPolicy::Open,
            on_before_settle: None,
            settle_presets: BTreeMap::new(),
            max_settle_bounces: None,
            retention: RetentionPolicy::Persistent,
            delegation: None,
            tool_scheduling: None,
            background: None,
            human_interaction: None,
            knowledge: None,
            context: None,
            task_board: None,
            limits: ProfileLimits::default(),
        }
    }
}

pub fn define_profile(opts: ProfileOptions) -> Result<ProfileDefinition> {
    if !valid_profile_id(&opts.id) {
        return Err(Error::new("invalid-profile", 400));
    }
    split_model(&opts.models.default).map_err(|_| Error::new("invalid-profile", 400))?;
    if let Some(ref allowed) = opts.models.allowed {
        if allowed.is_empty() {
            return Err(Error::new("invalid-profile", 400));
        }
        let mut seen = HashSet::new();
        for m in allowed {
            split_model(m).map_err(|_| Error::new("invalid-profile", 400))?;
            if !seen.insert(m.as_str()) {
                return Err(Error::new("invalid-profile", 400));
            }
        }
        if !seen.contains(opts.models.default.as_str()) {
            return Err(Error::new("invalid-profile", 400));
        }
    }
    if let Some(ref eff) = opts.models.default_effort
        && !REASONING_EFFORTS.contains(&eff.as_str())
    {
        return Err(Error::new("invalid-profile", 400));
    }
    if opts.models.max_output_tokens == Some(0) {
        return Err(Error::new("invalid-profile", 400));
    }

    let mut tool_set = HashSet::new();
    for t in &opts.tools {
        if !valid_tool_name(t) || is_reserved_tool_name(t) || !tool_set.insert(t.as_str()) {
            return Err(Error::new("invalid-profile", 400));
        }
    }
    let mut def_set = HashSet::new();
    for d in &opts.deferred_tools {
        if !tool_set.contains(d.as_str()) || !def_set.insert(d.as_str()) {
            return Err(Error::new("invalid-profile", 400));
        }
    }

    match &opts.completion {
        CompletionPolicy::Open => {}
        CompletionPolicy::Strict { output_schema, .. }
        | CompletionPolicy::Collaborative { output_schema, .. } => {
            if !output_schema.is_object() || output_schema["type"] != "object" {
                return Err(Error::new("invalid-profile", 400));
            }
        }
    }

    for k in opts.instruction_presets.keys() {
        if k.trim().is_empty() {
            return Err(Error::new("invalid-profile", 400));
        }
    }
    for k in opts.settle_presets.keys() {
        if k.trim().is_empty() {
            return Err(Error::new("invalid-profile", 400));
        }
    }
    if let Some(max_bounces) = opts.max_settle_bounces
        && !(1..=64).contains(&max_bounces)
    {
        return Err(Error::new("invalid-profile", 400));
    }

    if let Some(ref tb) = opts.task_board
        && (tb.stale_steps_reminder > 64 || !(1..=100).contains(&tb.max_items))
    {
        return Err(Error::new("invalid-profile", 400));
    }

    if let Some(ref sched) = opts.tool_scheduling {
        if sched.max_concurrent_tools == Some(0) {
            return Err(Error::new("invalid-profile", 400));
        }
        let mut seen_serial = HashSet::new();
        for s in &sched.serial_tools {
            if !tool_set.contains(s.as_str()) || !seen_serial.insert(s.as_str()) {
                return Err(Error::new("invalid-profile", 400));
            }
        }
    }

    if let Some(ref bg) = opts.background
        && let Some(max_t) = bg.max_tasks
        && !(1..=32).contains(&max_t)
    {
        return Err(Error::new("invalid-profile", 400));
    }

    if let Some(ref hitl) = opts.human_interaction {
        if hitl.ask_timeout_ms == Some(0) || hitl.approval_timeout_ms == Some(0) {
            return Err(Error::new("invalid-profile", 400));
        }
        if let Some(ref behavior) = hitl.on_ask_timeout
            && behavior != "return_timeout_notice"
            && behavior != "fail_tool"
        {
            return Err(Error::new("invalid-profile", 400));
        }
    }

    let normalized_tool_pool = if let Some(tp) = opts.tool_pool {
        let mut seen_pat = HashSet::new();
        let mut norm_groups = Vec::with_capacity(tp.groups.len());
        for pat in tp.groups {
            if !valid_tool_group_pattern(&pat) {
                return Err(Error::new("invalid-profile", 400).with_details(json!({
                    "field": "toolPool.groups",
                    "pattern": pat,
                })));
            }
            if seen_pat.insert(pat.clone()) {
                norm_groups.push(pat);
            }
        }
        Some(ToolPoolConfig {
            mode: tp.mode,
            groups: norm_groups,
            dynamic_delivery: tp.dynamic_delivery,
            discovery: tp.discovery,
        })
    } else {
        None
    };

    let normalized_knowledge = if let Some(k) = opts.knowledge {
        if k.catalog_budget_tokens == Some(0) {
            return Err(Error::new("invalid-profile", 400).with_details(json!({
                "field": "knowledge.catalogBudgetTokens",
            })));
        }
        let mut seen_def = HashSet::new();
        let mut norm_def = Vec::with_capacity(k.default_skills.len());
        for sid in k.default_skills {
            if !is_valid_skill_id(&sid) {
                return Err(Error::new("invalid-profile", 400).with_details(json!({
                    "field": "knowledge.defaultSkills",
                    "skillId": sid,
                })));
            }
            if seen_def.insert(sid.clone()) {
                norm_def.push(sid);
            }
        }
        let mut seen_pat = HashSet::new();
        let mut norm_allowed = Vec::with_capacity(k.allowed_skills.len());
        for pat in k.allowed_skills {
            if !is_valid_skill_pattern(&pat) {
                return Err(Error::new("invalid-profile", 400).with_details(json!({
                    "field": "knowledge.allowedSkills",
                    "pattern": pat,
                })));
            }
            if seen_pat.insert(pat.clone()) {
                norm_allowed.push(pat);
            }
        }
        Some(KnowledgeOptions {
            static_text: k.static_text,
            default_skills: norm_def,
            allowed_skills: norm_allowed,
            disclosure: k.disclosure,
            catalog_budget_tokens: k.catalog_budget_tokens,
        })
    } else {
        None
    };

    validate_context_options(opts.context.as_ref(), None)?;
    validate_model_retry(opts.limits.model_retry.as_ref(), None)?;

    Ok(ProfileDefinition {
        id: opts.id,
        instructions: opts.instructions,
        instruction_presets: opts.instruction_presets,
        models: opts.models,
        tools: opts.tools,
        deferred_tools: opts.deferred_tools,
        tool_pool: normalized_tool_pool,
        completion: opts.completion,
        on_before_settle: opts.on_before_settle,
        settle_presets: opts.settle_presets,
        max_settle_bounces: opts.max_settle_bounces,
        retention: opts.retention,
        delegation: opts.delegation,
        tool_scheduling: opts.tool_scheduling,
        background: opts.background,
        human_interaction: opts.human_interaction,
        knowledge: normalized_knowledge,
        context: opts.context,
        task_board: opts.task_board,
        limits: opts.limits,
    })
}
