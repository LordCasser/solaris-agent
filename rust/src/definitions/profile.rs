//! Declarative Profile definition: completion policy, retention, scheduling, HITL, compaction, and 3-tier quotas.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::definitions::provider::{REASONING_EFFORTS, split_model};
use crate::definitions::tool::{
    ApprovalPolicy, BoxFuture, RESERVED_TOOL_NAMES, ToolDelivery, valid_tool_group_pattern,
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

/// Read-only context passed to `AgentServerOptions::resolve_spawn_metadata` when `conversation_spawn` creates a child conversation.
#[derive(Clone, Debug)]
pub struct ResolveSpawnMetadataContext {
    pub session_id: String,
    pub parent_conversation_id: String,
    pub parent_profile_id: String,
    pub parent_metadata: Option<Value>,
    pub child_conversation_id: String,
    pub profile_id: String,
}

pub type ResolveSpawnMetadataFn =
    Arc<dyn Fn(ResolveSpawnMetadataContext) -> BoxFuture<Result<Option<Value>>> + Send + Sync>;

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

#[derive(Clone, Debug)]
pub struct DelegationOptions {
    pub allowed_profiles: Vec<String>,
    pub max_depth: u32,
    pub max_active_children: u32,
    pub default_retention: Option<RetentionPolicy>,
    pub allow_communication: Option<bool>,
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

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillCatalogEntry {
    pub id: String,
    pub description: String,
    pub when_to_use: String,
}

#[derive(Clone, Debug)]
pub struct DiscoverableSkillsOptions {
    pub directory: String,
    pub entries: Vec<SkillCatalogEntry>,
    pub catalog_budget_tokens: Option<usize>,
}

#[derive(Clone, Debug, Default)]
pub struct KnowledgeOptions {
    pub static_text: Option<String>,
    pub skills_directory: Option<String>,
    pub default_skills: Vec<String>,
    pub on_demand_skills: Vec<String>,
    pub discoverable_skills: Option<DiscoverableSkillsOptions>,
}

#[derive(Clone, Debug, Default)]
pub struct CompactionOptions {
    pub prompt: Option<String>,
    pub background_trigger_ratio: Option<f64>,
    pub blocking_limit_ratio: Option<f64>,
    pub model: Option<String>,
    pub tools_mode: Option<SidebandToolsMode>,
}

#[derive(Clone, Debug, Default)]
pub struct ContextOptions {
    pub headroom_tokens: Option<u64>,
    pub compaction: Option<CompactionOptions>,
    pub recall_synthesis: Option<bool>,
}

#[derive(Clone, Debug, Default)]
pub struct ProfileLimits {
    pub max_turn_steps: Option<u64>,
    pub max_turn_model_calls: Option<u64>,
    pub max_turn_tool_calls: Option<u64>,
    pub turn_duration_ms: Option<u64>,
    pub max_queued_inputs: Option<usize>,
    pub stream_idle_timeout_ms: Option<u64>,
    pub tool_execution_timeout_ms: Option<u64>,
    pub max_session_tokens: Option<u64>,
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
        if !valid_tool_name(t) || RESERVED_TOOL_NAMES.contains(&t.as_str()) || !tool_set.insert(t.as_str()) {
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

    if let Some(ref ctx) = opts.context
        && let Some(ref comp) = ctx.compaction
    {
        let bg_r = comp
            .background_trigger_ratio
            .unwrap_or(DEFAULT_BACKGROUND_TRIGGER_RATIO);
        let blk_r = comp
            .blocking_limit_ratio
            .unwrap_or(DEFAULT_BLOCKING_LIMIT_RATIO);
        if !(0.0 < bg_r && bg_r < 1.0 && 0.0 < blk_r && blk_r < 1.0 && bg_r < blk_r) {
            return Err(Error::new("invalid-profile", 400));
        }
        if let Some(ref m) = comp.model {
            split_model(m).map_err(|_| Error::new("invalid-profile", 400))?;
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
        knowledge: opts.knowledge,
        context: opts.context,
        task_board: opts.task_board,
        limits: opts.limits,
    })
}
