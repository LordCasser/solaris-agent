//! Immutable versioned `HostSurfaceSnapshot`, dynamic `tool_groups`, 3-layer override types,
//! group pattern algebra, in-flight tool call drain tracking, and task/thread reentrancy guard.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::core::model::selection::lookup_catalog_model;
use crate::definitions::provider::validate_provider;
use crate::definitions::{
    ApprovalPolicy, BoxFuture, CompletionPolicy, DEFAULT_TOOL_GROUP, DEFAULT_TOOL_KIND,
    ProfileDefinition, RESERVED_TOOL_NAMES, ToolDefinition, ToolDelivery, ToolOwner, ToolStatus,
    tool_fingerprint, valid_tool_group, valid_tool_group_pattern, valid_tool_kind, valid_tool_name,
};
use crate::errors::{Error, Result};

tokio::task_local! {
    /// Task-local flag checked alongside [`IN_COMMIT_THREAD_DEPTH`]; callers that explicitly scope
    /// async work inside a commit boundary can set this via `IN_COMMIT_TASK_LOCAL.scope(...)`.
    /// Synchronous `Session::with_state` critical sections automatically set [`IN_COMMIT_THREAD_DEPTH`]
    /// (and mirror into this task-local when already scoped) via [`CommitReentrancyGuard`].
    pub(crate) static IN_COMMIT_TASK_LOCAL: Cell<bool>;
}

thread_local! {
    /// Thread-local depth counter set by synchronous `Session::with_state` RAII guards.
    static IN_COMMIT_THREAD_DEPTH: Cell<usize> = const { Cell::new(0) };
}

/// RAII guard marking the current thread (and task-local when scoped) as holding a `Session`
/// commit lock so any reentrant `update_surface` or `set_overrides` fails fast with
/// `409 reentrant-surface-update` instead of deadlocking.
pub(crate) struct CommitReentrancyGuard;

impl CommitReentrancyGuard {
    pub(crate) fn enter() -> Self {
        IN_COMMIT_THREAD_DEPTH.with(|c| c.set(c.get() + 1));
        let _ = IN_COMMIT_TASK_LOCAL.try_with(|c| c.set(true));
        Self
    }
}

impl Drop for CommitReentrancyGuard {
    fn drop(&mut self) {
        IN_COMMIT_THREAD_DEPTH.with(|c| c.set(c.get().saturating_sub(1)));
        let still_in = IN_COMMIT_THREAD_DEPTH.with(|c| c.get() > 0);
        if !still_in {
            let _ = IN_COMMIT_TASK_LOCAL.try_with(|c| c.set(false));
        }
    }
}

pub(crate) fn is_in_commit_lock() -> bool {
    if IN_COMMIT_THREAD_DEPTH.with(|c| c.get() > 0) {
        return true;
    }
    IN_COMMIT_TASK_LOCAL.try_with(|c| c.get()).unwrap_or(false)
}

pub(crate) fn check_not_reentrant() -> Result<()> {
    if is_in_commit_lock() {
        return Err(Error::new("reentrant-surface-update", 409));
    }
    Ok(())
}

/// Declarative definition for one dynamic tool group registered at startup or via `update_surface`.
#[derive(Clone)]
pub struct ToolGroupUpdate {
    pub tools: Vec<ToolDefinition>,
    /// Optional group-level kind (e.g. `"mcp"`). When omitted, inferred from member tools' explicit
    /// `kind` (all agree -> that kind; none declared -> `"custom"`; mixed -> `400 invalid-tool`).
    pub kind: Option<String>,
    /// Optional group-level default delivery (`Eager | Deferred`).
    pub delivery: Option<ToolDelivery>,
    /// Global server-level enabled switch (`true` by default; `false` = standby group).
    pub enabled: Option<bool>,
}

impl ToolGroupUpdate {
    pub fn new(tools: Vec<ToolDefinition>) -> Self {
        Self {
            tools,
            kind: None,
            delivery: None,
            enabled: None,
        }
    }

    pub fn with_kind(mut self, kind: impl Into<String>) -> Self {
        self.kind = Some(kind.into());
        self
    }

    pub fn with_delivery(mut self, delivery: ToolDelivery) -> Self {
        self.delivery = Some(delivery);
        self
    }

    pub fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = Some(enabled);
        self
    }
}

/// Atomic hot-update patch accepted by [`crate::AgentServer::update_surface`].
#[derive(Clone, Default)]
pub struct UpdateSurfacePatch {
    pub providers: Option<Vec<Value>>,
    pub profiles: Option<Vec<ProfileDefinition>>,
    /// `None` = unchanged; `Some(None)` = clear explicit default; `Some(Some(id))` = set default profile.
    pub default_profile_id: Option<Option<String>>,
    /// Full replacement of non-`mcp_sources` static core tools (`group = "default"`).
    /// Startup `mcp_sources` tools are always preserved.
    pub registered_tools: Option<Vec<ToolDefinition>>,
    /// Incremental per-group upsert (`Some(update)`) or removal (`None`).
    pub tool_groups: Option<BTreeMap<String, Option<ToolGroupUpdate>>>,
    /// `None` = unchanged; `Some(None)` = clear; `Some(Some(text))` = set workspace instructions.
    pub workspace_instructions: Option<Option<String>>,
    /// When `true`, strictly validate & atomically refresh `skills.json` and in-memory skill snapshots
    /// for all open sessions using a two-phase staging protocol.
    pub refresh_open_session_skills: bool,
}

impl UpdateSurfacePatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_providers(mut self, providers: Vec<Value>) -> Self {
        self.providers = Some(providers);
        self
    }

    pub fn with_profiles(mut self, profiles: Vec<ProfileDefinition>) -> Self {
        self.profiles = Some(profiles);
        self
    }

    pub fn with_default_profile_id(mut self, id: Option<String>) -> Self {
        self.default_profile_id = Some(id);
        self
    }

    pub fn with_registered_tools(mut self, tools: Vec<ToolDefinition>) -> Self {
        self.registered_tools = Some(tools);
        self
    }

    pub fn with_tool_groups(
        mut self,
        groups: BTreeMap<String, Option<ToolGroupUpdate>>,
    ) -> Self {
        self.tool_groups = Some(groups);
        self
    }

    pub fn with_tool_group(
        mut self,
        group_id: impl Into<String>,
        update: ToolGroupUpdate,
    ) -> Self {
        self.tool_groups
            .get_or_insert_with(BTreeMap::new)
            .insert(group_id.into(), Some(update));
        self
    }

    pub fn remove_tool_group(mut self, group_id: impl Into<String>) -> Self {
        self.tool_groups
            .get_or_insert_with(BTreeMap::new)
            .insert(group_id.into(), None);
        self
    }

    pub fn with_workspace_instructions(mut self, instructions: Option<String>) -> Self {
        self.workspace_instructions = Some(instructions);
        self
    }

    pub fn with_refresh_open_session_skills(mut self, refresh: bool) -> Self {
        self.refresh_open_session_skills = refresh;
        self
    }
}

/// Result returned by [`crate::AgentServer::update_surface`].
pub struct UpdateSurfaceResult {
    pub generation: u64,
    pub changed: bool,
    /// Resolves once all in-flight tool calls referencing replaced/removed tools have completed.
    pub retired: BoxFuture<()>,
    pub skills_refreshed: bool,
    pub binding_failures: BTreeMap<String, String>,
    pub skill_refresh_failures: BTreeMap<String, String>,
}

/// Read-only filter for [`crate::AgentServer::list_tools`] and [`crate::Session::list_tools`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolListFilter {
    pub owner: Option<ToolOwner>,
    pub kind: Option<String>,
    pub group: Option<String>,
    pub status: Option<ToolStatus>,
}

impl ToolListFilter {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_owner(mut self, owner: ToolOwner) -> Self {
        self.owner = Some(owner);
        self
    }

    pub fn with_kind(mut self, kind: impl Into<String>) -> Self {
        self.kind = Some(kind.into());
        self
    }

    pub fn with_group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(group.into());
        self
    }

    pub fn with_status(mut self, status: ToolStatus) -> Self {
        self.status = Some(status);
        self
    }
}

/// Server-level tool registry entry returned by [`crate::AgentServer::list_tools`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServerToolEntry {
    pub name: String,
    pub owner: ToolOwner,
    pub kind: String,
    pub group: String,
    pub delivery: ToolDelivery,
    pub enabled: bool,
    pub description: String,
    pub fingerprint: String,
}

/// Effective override scope that determined a tool's enable/disable state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EffectiveOverrideScope {
    None,
    Session,
    Memory,
}

impl EffectiveOverrideScope {
    pub fn as_str(self) -> &'static str {
        match self {
            EffectiveOverrideScope::None => "none",
            EffectiveOverrideScope::Session => "session",
            EffectiveOverrideScope::Memory => "memory",
        }
    }
}

/// Conversation-level evaluated tool entry returned by [`crate::Session::list_tools`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionToolEntry {
    pub name: String,
    pub owner: ToolOwner,
    pub kind: String,
    pub group: String,
    pub delivery: ToolDelivery,
    pub status: ToolStatus,
    pub override_scope: EffectiveOverrideScope,
    pub admitted: bool,
    pub description: String,
    pub fingerprint: String,
}

/// Three-state override value for `tool_groups` or individual `tools`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToolOverrideState {
    Disabled,
    Enabled,
    Inherit,
}

impl ToolOverrideState {
    pub fn as_str(self) -> &'static str {
        match self {
            ToolOverrideState::Disabled => "disabled",
            ToolOverrideState::Enabled => "enabled",
            ToolOverrideState::Inherit => "inherit",
        }
    }

    pub fn from_str_checked(raw: &str) -> Option<Self> {
        match raw {
            "disabled" => Some(ToolOverrideState::Disabled),
            "enabled" => Some(ToolOverrideState::Enabled),
            "inherit" => Some(ToolOverrideState::Inherit),
            _ => None,
        }
    }
}

/// Persistence scope for [`crate::Session::set_overrides`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum OverrideScope {
    /// Ephemeral process memory only (highest precedence, cleared on close/restart, unaffected by rewind/fork).
    #[default]
    Memory,
    /// Persisted to current timeline branch `session:overrides` (survives restart, evolves with rewind/fork).
    Session,
}

impl OverrideScope {
    pub fn as_str(self) -> &'static str {
        match self {
            OverrideScope::Memory => "memory",
            OverrideScope::Session => "session",
        }
    }
}

/// Normalized override map for a single layer (`memory` or `session`) or merged effective view.
/// Stored entries are strictly `Disabled` or `Enabled` (`Inherit` removes the key).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OverridesLayer {
    pub tool_groups: BTreeMap<String, ToolOverrideState>,
    pub tools: BTreeMap<String, ToolOverrideState>,
}

impl OverridesLayer {
    pub fn is_empty(&self) -> bool {
        self.tool_groups.is_empty() && self.tools.is_empty()
    }

    pub(crate) fn apply_patch(&mut self, patch: &SessionOverridesPatch) {
        for (g, state) in &patch.tool_groups {
            match state {
                ToolOverrideState::Inherit => {
                    self.tool_groups.remove(g);
                }
                ToolOverrideState::Disabled | ToolOverrideState::Enabled => {
                    self.tool_groups.insert(g.clone(), *state);
                }
            }
        }
        for (t, state) in &patch.tools {
            match state {
                ToolOverrideState::Inherit => {
                    self.tools.remove(t);
                }
                ToolOverrideState::Disabled | ToolOverrideState::Enabled => {
                    self.tools.insert(t.clone(), *state);
                }
            }
        }
    }

    pub(crate) fn merge_with_higher(lower: &OverridesLayer, higher: &OverridesLayer) -> OverridesLayer {
        let mut out = lower.clone();
        for (k, v) in &higher.tool_groups {
            out.tool_groups.insert(k.clone(), *v);
        }
        for (k, v) in &higher.tools {
            out.tools.insert(k.clone(), *v);
        }
        out
    }

    pub(crate) fn to_json(&self) -> Value {
        let mut groups_obj = serde_json::Map::new();
        for (k, v) in &self.tool_groups {
            groups_obj.insert(k.clone(), json!(v.as_str()));
        }
        let mut tools_obj = serde_json::Map::new();
        for (k, v) in &self.tools {
            tools_obj.insert(k.clone(), json!(v.as_str()));
        }
        json!({
            "toolGroups": groups_obj,
            "tools": tools_obj,
        })
    }

    pub(crate) fn from_json(val: &Value) -> Result<Self> {
        let Some(obj) = val.as_object() else {
            return Ok(Self::default());
        };
        let mut out = Self::default();
        if let Some(groups_obj) = obj.get("toolGroups").and_then(Value::as_object) {
            for (k, v) in groups_obj {
                if k == DEFAULT_TOOL_GROUP || !valid_tool_group(k) {
                    return Err(Error::new("corrupt-session", 503));
                }
                let Some(s) = v.as_str().and_then(ToolOverrideState::from_str_checked) else {
                    return Err(Error::new("corrupt-session", 503));
                };
                if s != ToolOverrideState::Inherit {
                    out.tool_groups.insert(k.clone(), s);
                }
            }
        }
        if let Some(tools_obj) = obj.get("tools").and_then(Value::as_object) {
            for (k, v) in tools_obj {
                if !valid_tool_name(k) || RESERVED_TOOL_NAMES.contains(&k.as_str()) {
                    return Err(Error::new("corrupt-session", 503));
                }
                let Some(s) = v.as_str().and_then(ToolOverrideState::from_str_checked) else {
                    return Err(Error::new("corrupt-session", 503));
                };
                if s != ToolOverrideState::Inherit {
                    out.tools.insert(k.clone(), s);
                }
            }
        }
        Ok(out)
    }
}

/// Patch passed to [`crate::Session::set_overrides`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SessionOverridesPatch {
    pub tool_groups: BTreeMap<String, ToolOverrideState>,
    pub tools: BTreeMap<String, ToolOverrideState>,
}

impl SessionOverridesPatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_group(mut self, group_id: impl Into<String>, state: ToolOverrideState) -> Self {
        self.tool_groups.insert(group_id.into(), state);
        self
    }

    pub fn with_tool(mut self, tool_name: impl Into<String>, state: ToolOverrideState) -> Self {
        self.tools.insert(tool_name.into(), state);
        self
    }
}

/// Current snapshot of a session's 3-layer override state returned by `set_overrides` / `overrides`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SessionOverridesView {
    pub rev: u64,
    pub session: OverridesLayer,
    pub memory: OverridesLayer,
    pub effective: OverridesLayer,
}

/// Validate a [`SessionOverridesPatch`]: rejects `"default"` group key, invalid group syntax,
/// empty tool names, and system reserved tool names (`400 invalid-override`). Allows unknown future
/// group and tool names so hosts can pre-disable asynchronous groups/tools before arrival.
pub(crate) fn validate_overrides_patch(patch: &SessionOverridesPatch) -> Result<()> {
    for group_id in patch.tool_groups.keys() {
        if group_id == DEFAULT_TOOL_GROUP || !valid_tool_group(group_id) {
            return Err(Error::new("invalid-override", 400).with_details(json!({
                "field": "toolGroups",
                "group": group_id,
            })));
        }
    }
    for tool_name in patch.tools.keys() {
        if !valid_tool_name(tool_name) || RESERVED_TOOL_NAMES.contains(&tool_name.as_str()) {
            return Err(Error::new("invalid-override", 400).with_details(json!({
                "field": "tools",
                "tool": tool_name,
            })));
        }
    }
    Ok(())
}

/// Normalized dynamic tool group inside [`HostSurfaceSnapshot`].
#[derive(Clone)]
pub(crate) struct NormalizedToolGroup {
    pub kind: String,
    pub delivery: Option<ToolDelivery>,
    pub enabled: bool,
    pub tools: BTreeMap<String, ToolDefinition>,
}

/// Immutable, validated, versioned snapshot of an `AgentServer`'s host surface.
#[derive(Clone)]
pub(crate) struct HostSurfaceSnapshot {
    pub generation: u64,
    pub providers: BTreeMap<String, Value>,
    pub profiles: BTreeMap<String, ProfileDefinition>,
    pub default_profile_id: Option<String>,
    /// Startup `mcp_sources` tools (preserved across `update_surface({ registered_tools })`).
    pub startup_mcp_tools: BTreeMap<String, ToolDefinition>,
    /// Non-`mcp_sources` static core tools (`group == "default"`).
    pub static_registered_tools: BTreeMap<String, ToolDefinition>,
    /// Union of `startup_mcp_tools ∪ static_registered_tools` (`group == "default"`).
    pub core_tools: BTreeMap<String, ToolDefinition>,
    /// Dynamic tool groups keyed by `group_id != "default"`.
    pub tool_groups: BTreeMap<String, NormalizedToolGroup>,
    /// Flat index of all registered tools (`core_tools ∪ union(tool_groups[*].tools)`).
    pub all_tools: BTreeMap<String, ToolDefinition>,
    /// Global workspace instructions (placed after Layer 1 and before Layer 2).
    pub workspace_instructions: Option<String>,
}

/// Two-tier effective surface combining a turn-pinned core snapshot with live dynamic `tool_groups`.
#[derive(Clone)]
pub(crate) struct EffectiveSurface {
    pub core: Arc<HostSurfaceSnapshot>,
    pub dynamic: Arc<HostSurfaceSnapshot>,
}

impl EffectiveSurface {
    pub(crate) fn from_single(snap: Arc<HostSurfaceSnapshot>) -> Self {
        Self {
            core: Arc::clone(&snap),
            dynamic: snap,
        }
    }

    pub(crate) fn pinned(
        core: Arc<HostSurfaceSnapshot>,
        dynamic: Arc<HostSurfaceSnapshot>,
    ) -> Self {
        Self { core, dynamic }
    }

    pub(crate) fn profiles(&self) -> &BTreeMap<String, ProfileDefinition> {
        &self.core.profiles
    }

    pub(crate) fn providers(&self) -> &BTreeMap<String, Value> {
        &self.core.providers
    }

    pub(crate) fn core_tools(&self) -> &BTreeMap<String, ToolDefinition> {
        &self.core.core_tools
    }

    pub(crate) fn tool_groups(&self) -> &BTreeMap<String, NormalizedToolGroup> {
        &self.dynamic.tool_groups
    }

    pub(crate) fn workspace_instructions(&self) -> Option<&str> {
        self.core.workspace_instructions.as_deref()
    }

    /// Iterate all visible registered tools (pinned core + non-colliding live dynamic group tools).
    pub(crate) fn all_registered_tools(&self) -> BTreeMap<String, ToolDefinition> {
        let mut out = self.core.core_tools.clone();
        for grp in self.dynamic.tool_groups.values() {
            for (name, tdef) in &grp.tools {
                out.entry(name.clone()).or_insert_with(|| tdef.clone());
            }
        }
        out
    }
}

/// Exact pattern matching for `Profile.tool_pool.groups` (`"*"`, exact `group_id`, or `<prefix>*`).
pub(crate) fn match_group_pattern(pattern: &str, group_id: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        return group_id.starts_with(prefix);
    }
    pattern == group_id
}

pub(crate) fn match_any_group_pattern(patterns: &[String], group_id: &str) -> bool {
    patterns.iter().any(|p| match_group_pattern(p, group_id))
}

fn intersect_pair(a: &str, b: &str) -> Option<String> {
    if a == "*" {
        return Some(b.to_owned());
    }
    if b == "*" {
        return Some(a.to_owned());
    }
    match (a.strip_suffix('*'), b.strip_suffix('*')) {
        (Some(p), Some(q)) => {
            if p.starts_with(q) {
                Some(a.to_owned())
            } else if q.starts_with(p) {
                Some(b.to_owned())
            } else {
                None
            }
        }
        (Some(p), None) => b.starts_with(p).then(|| b.to_owned()),
        (None, Some(q)) => a.starts_with(q).then(|| a.to_owned()),
        (None, None) => (a == b).then(|| a.to_owned()),
    }
}

fn pattern_strictly_subsumes(broader: &str, narrower: &str) -> bool {
    if broader == narrower {
        return false;
    }
    if broader == "*" {
        return true;
    }
    let Some(p) = broader.strip_suffix('*') else {
        return false;
    };
    if narrower == "*" {
        return false;
    }
    if let Some(q) = narrower.strip_suffix('*') {
        q.len() > p.len() && q.starts_with(p)
    } else {
        narrower.starts_with(p)
    }
}

/// Canonical prefix-pattern intersection algebra (design.md §3.3):
/// pairwise intersection -> deduplication -> subsumption pruning -> ASCII ascending sort.
pub(crate) fn intersect_group_patterns(a: &[String], b: &[String]) -> Vec<String> {
    let mut candidates: BTreeSet<String> = BTreeSet::new();
    for pa in a {
        for pb in b {
            if let Some(inter) = intersect_pair(pa, pb) {
                candidates.insert(inter);
            }
        }
    }
    let all: Vec<String> = candidates.into_iter().collect();
    all.iter()
        .filter(|cand| !all.iter().any(|other| pattern_strictly_subsumes(other, cand)))
        .cloned()
        .collect()
}

/// Validate and build a fresh immutable [`HostSurfaceSnapshot`] from raw components.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_surface_snapshot(
    generation: u64,
    raw_providers: &[Value],
    profiles: Vec<ProfileDefinition>,
    default_profile_id: Option<String>,
    startup_mcp_tools: BTreeMap<String, ToolDefinition>,
    static_registered_tools_list: Vec<ToolDefinition>,
    raw_tool_groups: BTreeMap<String, ToolGroupUpdate>,
    workspace_instructions: Option<String>,
) -> Result<HostSurfaceSnapshot> {
    if profiles.is_empty() {
        return Err(Error::new("invalid-profile", 400)
            .with_details(json!({"reason": "profiles-required"})));
    }
    if raw_providers.is_empty() {
        return Err(Error::new("invalid-provider", 400)
            .with_details(json!({"reason": "providers-required"})));
    }

    // 1. Validate providers
    let mut provider_map: BTreeMap<String, Value> = BTreeMap::new();
    for raw_prov in raw_providers {
        let prov = validate_provider(raw_prov)?;
        let pid = prov["id"].as_str().unwrap_or_default().to_owned();
        if provider_map.contains_key(&pid) {
            return Err(
                Error::new("invalid-provider", 400).with_details(json!({"duplicate": pid})),
            );
        }
        provider_map.insert(pid, prov);
    }

    // 2. Validate & index core tools (startup_mcp_tools ∪ static_registered_tools), strictly group == "default"
    let mut all_tools: BTreeMap<String, ToolDefinition> = BTreeMap::new();
    let mut tool_group_owner: HashMap<String, String> = HashMap::new();
    let mut core_tools: BTreeMap<String, ToolDefinition> = BTreeMap::new();
    let mut norm_startup_mcp: BTreeMap<String, ToolDefinition> = BTreeMap::new();
    let mut norm_static_reg: BTreeMap<String, ToolDefinition> = BTreeMap::new();

    for (_, mut tdef) in startup_mcp_tools {
        if RESERVED_TOOL_NAMES.contains(&tdef.name.as_str()) {
            return Err(Error::new("reserved-tool-name", 400)
                .with_details(json!({"tool": tdef.name})));
        }
        if let Some(ref g) = tdef.group
            && g != DEFAULT_TOOL_GROUP
        {
            return Err(Error::new("invalid-tool", 400).with_details(json!({
                "tool": tdef.name,
                "group": g,
                "reason": "core-tool-must-belong-to-default-group",
            })));
        }
        if let Some(ref k) = tdef.kind
            && !valid_tool_kind(k)
        {
            return Err(Error::new("invalid-tool", 400)
                .with_details(json!({"tool": tdef.name, "field": "kind"})));
        }
        if let Some(existing_group) = tool_group_owner.get(&tdef.name) {
            return Err(Error::new("tool-name-conflict", 409).with_details(json!({
                "tool": tdef.name,
                "existingGroup": existing_group,
                "incomingGroup": DEFAULT_TOOL_GROUP,
            })));
        }
        tdef.group = Some(DEFAULT_TOOL_GROUP.to_owned());
        tdef.kind = Some(tdef.effective_kind().to_owned());
        tool_group_owner.insert(tdef.name.clone(), DEFAULT_TOOL_GROUP.to_owned());
        norm_startup_mcp.insert(tdef.name.clone(), tdef.clone());
        core_tools.insert(tdef.name.clone(), tdef.clone());
        all_tools.insert(tdef.name.clone(), tdef);
    }

    for mut tdef in static_registered_tools_list {
        if RESERVED_TOOL_NAMES.contains(&tdef.name.as_str()) {
            return Err(Error::new("reserved-tool-name", 400)
                .with_details(json!({"tool": tdef.name})));
        }
        if let Some(ref g) = tdef.group
            && g != DEFAULT_TOOL_GROUP
        {
            return Err(Error::new("invalid-tool", 400).with_details(json!({
                "tool": tdef.name,
                "group": g,
                "reason": "core-tool-must-belong-to-default-group",
            })));
        }
        if let Some(ref k) = tdef.kind
            && !valid_tool_kind(k)
        {
            return Err(Error::new("invalid-tool", 400)
                .with_details(json!({"tool": tdef.name, "field": "kind"})));
        }
        if let Some(existing_group) = tool_group_owner.get(&tdef.name) {
            return Err(Error::new("tool-name-conflict", 409).with_details(json!({
                "tool": tdef.name,
                "existingGroup": existing_group,
                "incomingGroup": DEFAULT_TOOL_GROUP,
            })));
        }
        tdef.group = Some(DEFAULT_TOOL_GROUP.to_owned());
        tdef.kind = Some(tdef.effective_kind().to_owned());
        tool_group_owner.insert(tdef.name.clone(), DEFAULT_TOOL_GROUP.to_owned());
        norm_static_reg.insert(tdef.name.clone(), tdef.clone());
        core_tools.insert(tdef.name.clone(), tdef.clone());
        all_tools.insert(tdef.name.clone(), tdef);
    }

    // 3. Validate & normalize dynamic `tool_groups`
    let mut norm_groups: BTreeMap<String, NormalizedToolGroup> = BTreeMap::new();
    for (group_id, update) in raw_tool_groups {
        if group_id == DEFAULT_TOOL_GROUP || !valid_tool_group(&group_id) {
            return Err(Error::new("invalid-tool", 400).with_details(json!({
                "field": "toolGroups",
                "group": group_id,
                "reason": "invalid-group-id",
            })));
        }
        if let Some(ref gk) = update.kind
            && !valid_tool_kind(gk)
        {
            return Err(Error::new("invalid-tool", 400).with_details(json!({
                "field": "toolGroups.kind",
                "group": group_id,
                "kind": gk,
            })));
        }

        // Resolve group-level `kind` per design.md §2.2
        let resolved_kind = if let Some(ref gk) = update.kind {
            for tdef in &update.tools {
                if let Some(ref tk) = tdef.kind {
                    if !valid_tool_kind(tk) {
                        return Err(Error::new("invalid-tool", 400)
                            .with_details(json!({"tool": tdef.name, "field": "kind"})));
                    }
                    if tk != gk {
                        return Err(Error::new("invalid-tool", 400).with_details(json!({
                            "group": group_id,
                            "tool": tdef.name,
                            "reason": "mismatched-group-kind",
                        })));
                    }
                }
            }
            gk.clone()
        } else {
            let mut inferred: Option<String> = None;
            for tdef in &update.tools {
                if let Some(ref tk) = tdef.kind {
                    if !valid_tool_kind(tk) {
                        return Err(Error::new("invalid-tool", 400)
                            .with_details(json!({"tool": tdef.name, "field": "kind"})));
                    }
                    match &inferred {
                        None => inferred = Some(tk.clone()),
                        Some(prev) if prev != tk => {
                            return Err(Error::new("invalid-tool", 400).with_details(json!({
                                "group": group_id,
                                "tool": tdef.name,
                                "reason": "mixed-group-kinds",
                            })));
                        }
                        Some(_) => {}
                    }
                }
            }
            inferred.unwrap_or_else(|| DEFAULT_TOOL_KIND.to_owned())
        };

        let mut grp_tools: BTreeMap<String, ToolDefinition> = BTreeMap::new();
        for mut tdef in update.tools {
            if RESERVED_TOOL_NAMES.contains(&tdef.name.as_str()) {
                return Err(Error::new("reserved-tool-name", 400)
                    .with_details(json!({"tool": tdef.name})));
            }
            if let Some(ref tg) = tdef.group
                && tg != &group_id
            {
                return Err(Error::new("invalid-tool", 400).with_details(json!({
                    "tool": tdef.name,
                    "group": tg,
                    "expectedGroup": group_id,
                    "reason": "mismatched-tool-group",
                })));
            }
            if let Some(existing_group) = tool_group_owner.get(&tdef.name) {
                return Err(Error::new("tool-name-conflict", 409).with_details(json!({
                    "tool": tdef.name,
                    "existingGroup": existing_group,
                    "incomingGroup": group_id,
                })));
            }
            tdef.group = Some(group_id.clone());
            tdef.kind = Some(resolved_kind.clone());
            tool_group_owner.insert(tdef.name.clone(), group_id.clone());
            grp_tools.insert(tdef.name.clone(), tdef.clone());
            all_tools.insert(tdef.name.clone(), tdef);
        }

        norm_groups.insert(
            group_id,
            NormalizedToolGroup {
                kind: resolved_kind,
                delivery: update.delivery,
                enabled: update.enabled.unwrap_or(true),
                tools: grp_tools,
            },
        );
    }

    // 4. Index & cross-validate profiles (strictly referencing CORE tools only!)
    let mut profile_map: BTreeMap<String, ProfileDefinition> = BTreeMap::new();
    for prof in profiles {
        if profile_map.contains_key(&prof.id) {
            return Err(
                Error::new("invalid-profile", 400).with_details(json!({"duplicate": prof.id})),
            );
        }
        profile_map.insert(prof.id.clone(), prof);
    }

    if let Some(ref dpid) = default_profile_id
        && !profile_map.contains_key(dpid)
    {
        return Err(Error::new("profile-not-found", 400)
            .with_details(json!({"field": "defaultProfileId", "profileId": dpid})));
    }

    for prof in profile_map.values() {
        let (_, def_entry) = lookup_catalog_model(&provider_map, &prof.models.default)?;
        if let Some(max_out) = prof.models.max_output_tokens
            && max_out > def_entry["maxOutputTokens"].as_u64().unwrap_or(0)
        {
            return Err(Error::new("invalid-profile", 400)
                .with_details(json!({"field": "models.maxOutputTokens"})));
        }
        if let Some(ref allowed) = prof.models.allowed {
            for mkey in allowed {
                let _ = lookup_catalog_model(&provider_map, mkey)?;
            }
        }
        if let Some(cm) = prof
            .context
            .as_ref()
            .and_then(|c| c.compaction.as_ref())
            .and_then(|c| c.model.as_deref())
        {
            let _ = lookup_catalog_model(&provider_map, cm)?;
        }
        if let Some(ref def_eff) = prof.models.default_effort {
            let (_, def_entry) = lookup_catalog_model(&provider_map, &prof.models.default)?;
            let supported = def_entry
                .get("reasoningEfforts")
                .and_then(Value::as_array)
                .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(def_eff.as_str())));
            if !supported {
                return Err(
                    Error::new("effort-not-allowed", 400).with_details(json!({"effort": def_eff})),
                );
            }
        }
        // Validate `tool_pool.groups` patterns
        if let Some(ref tp) = prof.tool_pool {
            for pat in &tp.groups {
                if !valid_tool_group_pattern(pat) {
                    return Err(Error::new("invalid-profile", 400).with_details(json!({
                        "profile": prof.id,
                        "field": "toolPool.groups",
                        "pattern": pat,
                    })));
                }
            }
        }
        // Core-only checks: `tools`, `deferred_tools`, and `tool_scheduling.serial_tools`
        for tname in &prof.tools {
            if !core_tools.contains_key(tname) {
                return Err(Error::new("tool-not-registered", 400)
                    .with_details(json!({"profile": prof.id, "tool": tname})));
            }
        }
        for tname in &prof.deferred_tools {
            if !core_tools.contains_key(tname) {
                return Err(Error::new("tool-not-registered", 400)
                    .with_details(json!({"profile": prof.id, "field": "deferredTools", "tool": tname})));
            }
        }
        if let Some(ref sched) = prof.tool_scheduling {
            for tname in &sched.serial_tools {
                if !core_tools.contains_key(tname) {
                    return Err(Error::new("tool-not-registered", 400).with_details(json!({
                        "profile": prof.id,
                        "field": "toolScheduling.serialTools",
                        "tool": tname,
                    })));
                }
            }
        }
        if let Some(ref deleg) = prof.delegation {
            for target_pid in &deleg.allowed_profiles {
                if !profile_map.contains_key(target_pid) {
                    return Err(Error::new("unknown-profile", 400)
                        .with_details(json!({"profile": prof.id, "target": target_pid})));
                }
            }
        }
    }

    Ok(HostSurfaceSnapshot {
        generation,
        providers: provider_map,
        profiles: profile_map,
        default_profile_id,
        startup_mcp_tools: norm_startup_mcp,
        static_registered_tools: norm_static_reg,
        core_tools,
        tool_groups: norm_groups,
        all_tools,
        workspace_instructions,
    })
}

fn approval_policy_tag(pol: Option<&ApprovalPolicy>) -> &'static str {
    match pol {
        None | Some(ApprovalPolicy::Never) => "never",
        Some(ApprovalPolicy::Always) => "always",
        Some(ApprovalPolicy::Dynamic(_)) => "dynamic",
    }
}

fn tool_descriptor(tdef: &ToolDefinition) -> Value {
    let bg = tdef.background.as_ref().map(|b| {
        json!({
            "kind": b.kind,
            "foregroundTimeoutMs": b.foreground_timeout_ms,
            "maxLifetimeMs": b.max_lifetime_ms,
            "allowDetach": b.allow_detach,
        })
    });
    json!({
        "name": tdef.name,
        "description": tdef.description,
        "parameters": tdef.parameters,
        "kind": tdef.effective_kind(),
        "group": tdef.effective_group(),
        "delivery": tdef.delivery.map(|d| d.as_str()),
        "usagePrompt": tdef.usage_prompt,
        "replay": tdef.replay,
        "idempotent": tdef.idempotent,
        "background": bg,
        "approvalPolicy": approval_policy_tag(tdef.approval_policy.as_ref()),
        "hasParse": tdef.parse.is_some(),
        "hasToModel": tdef.to_model.is_some(),
        "hasToModelParts": tdef.to_model_parts.is_some(),
    })
}

fn profile_descriptor(profile: &ProfileDefinition) -> Value {
    let settle_preset_names: Vec<&String> = profile.settle_presets.keys().collect();
    let completion = match &profile.completion {
        CompletionPolicy::Open => json!({
            "mode": "open",
            "hasSettlePolicy": profile.on_before_settle.is_some(),
            "settlePresetNames": settle_preset_names,
            "maxSettleBounces": profile.max_settle_bounces,
        }),
        CompletionPolicy::Strict {
            output_schema,
            validate,
        } => json!({
            "mode": "strict",
            "outputSchema": output_schema,
            "hasValidate": validate.is_some(),
            "hasSettlePolicy": profile.on_before_settle.is_some(),
            "settlePresetNames": settle_preset_names,
            "maxSettleBounces": profile.max_settle_bounces,
        }),
        CompletionPolicy::Collaborative {
            output_schema,
            validate,
        } => json!({
            "mode": "collaborative",
            "outputSchema": output_schema,
            "hasValidate": validate.is_some(),
            "hasSettlePolicy": profile.on_before_settle.is_some(),
            "settlePresetNames": settle_preset_names,
            "maxSettleBounces": profile.max_settle_bounces,
        }),
    };
    let effective_pool = profile.effective_tool_pool();
    let knowledge = profile.knowledge.as_ref().map(|k| {
        let disc = k.discoverable_skills.as_ref().map(|d| {
            let entries: Vec<Value> = d
                .entries
                .iter()
                .map(|e| {
                    json!({
                        "id": e.id,
                        "description": e.description,
                        "whenToUse": e.when_to_use,
                    })
                })
                .collect();
            json!({
                "directory": d.directory,
                "entries": entries,
                "catalogBudgetTokens": d.catalog_budget_tokens,
            })
        });
        json!({
            "staticText": k.static_text,
            "skillsDirectory": k.skills_directory,
            "defaultSkills": k.default_skills,
            "onDemandSkills": k.on_demand_skills,
            "discoverableSkills": disc,
        })
    });
    let context = profile.context.as_ref().map(|c| {
        let comp = c.compaction.as_ref().map(|co| {
            json!({
                "prompt": co.prompt,
                "backgroundTriggerRatio": co.background_trigger_ratio,
                "blockingLimitRatio": co.blocking_limit_ratio,
                "model": co.model,
                "toolsMode": co.tools_mode.map(|m| m.as_str()),
            })
        });
        json!({
            "headroomTokens": c.headroom_tokens,
            "compaction": comp,
            "recallSynthesis": c.recall_synthesis,
        })
    });
    json!({
        "id": profile.id,
        "instructions": profile.instructions,
        "instructionPresets": profile.instruction_presets,
        "models": {
            "default": profile.models.default,
            "allowed": profile.models.allowed,
            "defaultEffort": profile.models.default_effort,
            "maxOutputTokens": profile.models.max_output_tokens,
        },
        "tools": profile.tools,
        "deferredTools": profile.deferred_tools,
        "toolPool": {
            "mode": effective_pool.mode.as_str(),
            "groups": effective_pool.groups,
            "dynamicDelivery": effective_pool.dynamic_delivery.as_str(),
            "discovery": effective_pool.discovery.as_str(),
        },
        "completion": completion,
        "retention": profile.retention.as_str(),
        "delegation": profile.delegation.as_ref().map(|d| json!({
            "allowedProfiles": d.allowed_profiles,
            "maxDepth": d.max_depth,
            "maxActiveChildren": d.max_active_children,
            "defaultRetention": d.default_retention.map(|r| r.as_str()),
            "allowCommunication": d.allow_communication,
        })),
        "toolScheduling": profile.tool_scheduling.as_ref().map(|s| json!({
            "maxConcurrentTools": s.max_concurrent_tools,
            "serialTools": s.serial_tools,
        })),
        "background": profile.background.as_ref().map(|b| json!({
            "maxTasks": b.max_tasks,
            "allowDetach": b.allow_detach,
        })),
        "humanInteraction": profile.human_interaction.as_ref().map(|h| json!({
            "allowAskUser": h.allow_ask_user,
            "askTimeoutMs": h.ask_timeout_ms,
            "onAskTimeout": h.on_ask_timeout,
            "approvalTimeoutMs": h.approval_timeout_ms,
            "approvalPolicy": approval_policy_tag(h.approval_policy.as_ref()),
        })),
        "knowledge": knowledge,
        "context": context,
        "taskBoard": profile.task_board.as_ref().map(|tb| json!({
            "visibility": tb.visibility.as_str(),
            "staleStepsReminder": tb.stale_steps_reminder,
            "requireCleanOnSettle": tb.require_clean_on_settle,
            "maxItems": tb.max_items,
        })),
        "limits": {
            "maxTurnSteps": profile.limits.max_turn_steps,
            "maxTurnModelCalls": profile.limits.max_turn_model_calls,
            "maxTurnToolCalls": profile.limits.max_turn_tool_calls,
            "turnDurationMs": profile.limits.turn_duration_ms,
            "maxQueuedInputs": profile.limits.max_queued_inputs,
            "streamIdleTimeoutMs": profile.limits.stream_idle_timeout_ms,
            "toolExecutionTimeoutMs": profile.limits.tool_execution_timeout_ms,
            "maxSessionTokens": profile.limits.max_session_tokens,
        },
    })
}

/// Pure declarative canonical descriptor of a [`HostSurfaceSnapshot`] (ignores handler Arc pointers).
pub(crate) fn canonical_surface_descriptor(snap: &HostSurfaceSnapshot) -> Value {
    let mut profiles_obj = serde_json::Map::new();
    for (id, prof) in &snap.profiles {
        profiles_obj.insert(id.clone(), profile_descriptor(prof));
    }
    let mut core_obj = serde_json::Map::new();
    for (name, tdef) in &snap.core_tools {
        core_obj.insert(name.clone(), tool_descriptor(tdef));
    }
    let mut groups_obj = serde_json::Map::new();
    for (gid, grp) in &snap.tool_groups {
        let mut tmap = serde_json::Map::new();
        for (name, tdef) in &grp.tools {
            tmap.insert(name.clone(), tool_descriptor(tdef));
        }
        groups_obj.insert(
            gid.clone(),
            json!({
                "kind": grp.kind,
                "delivery": grp.delivery.map(|d| d.as_str()),
                "enabled": grp.enabled,
                "tools": tmap,
            }),
        );
    }
    let mut canonical = json!({
        "providers": snap.providers,
        "profiles": profiles_obj,
        "defaultProfileId": snap.default_profile_id,
        "workspaceInstructions": snap.workspace_instructions,
        "coreTools": core_obj,
        "toolGroups": groups_obj,
    });
    canonical.sort_all_objects();
    canonical
}

fn arc_data_ptr_eq<T: ?Sized>(a: &Arc<T>, b: &Arc<T>) -> bool {
    std::ptr::eq(
        Arc::as_ptr(a) as *const (),
        Arc::as_ptr(b) as *const (),
    )
}

fn opt_arc_data_ptr_eq<T: ?Sized>(a: &Option<Arc<T>>, b: &Option<Arc<T>>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => arc_data_ptr_eq(x, y),
        _ => false,
    }
}

fn approval_policy_handlers_eq(a: Option<&ApprovalPolicy>, b: Option<&ApprovalPolicy>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(ApprovalPolicy::Never), Some(ApprovalPolicy::Never)) => true,
        (Some(ApprovalPolicy::Always), Some(ApprovalPolicy::Always)) => true,
        (Some(ApprovalPolicy::Dynamic(x)), Some(ApprovalPolicy::Dynamic(y))) => {
            arc_data_ptr_eq(x, y)
        }
        _ => false,
    }
}

fn tool_handlers_eq(a: &ToolDefinition, b: &ToolDefinition) -> bool {
    arc_data_ptr_eq(&a.execute, &b.execute)
        && opt_arc_data_ptr_eq(&a.parse, &b.parse)
        && opt_arc_data_ptr_eq(&a.to_model, &b.to_model)
        && opt_arc_data_ptr_eq(&a.to_model_parts, &b.to_model_parts)
        && approval_policy_handlers_eq(a.approval_policy.as_ref(), b.approval_policy.as_ref())
}

fn completion_handlers_eq(a: &CompletionPolicy, b: &CompletionPolicy) -> bool {
    match (a, b) {
        (CompletionPolicy::Open, CompletionPolicy::Open) => true,
        (
            CompletionPolicy::Strict { validate: va, .. },
            CompletionPolicy::Strict { validate: vb, .. },
        )
        | (
            CompletionPolicy::Collaborative { validate: va, .. },
            CompletionPolicy::Collaborative { validate: vb, .. },
        ) => opt_arc_data_ptr_eq(va, vb),
        _ => false,
    }
}

/// Compare all executable handler `Arc` identities between two snapshots (design.md §4.2 #2).
pub(crate) fn surface_handlers_equal(
    old: &HostSurfaceSnapshot,
    new: &HostSurfaceSnapshot,
) -> bool {
    if old.core_tools.len() != new.core_tools.len()
        || old.tool_groups.len() != new.tool_groups.len()
        || old.profiles.len() != new.profiles.len()
    {
        return false;
    }
    for (name, old_t) in &old.core_tools {
        let Some(new_t) = new.core_tools.get(name) else {
            return false;
        };
        if !tool_handlers_eq(old_t, new_t) {
            return false;
        }
    }
    for (gid, old_g) in &old.tool_groups {
        let Some(new_g) = new.tool_groups.get(gid) else {
            return false;
        };
        if old_g.tools.len() != new_g.tools.len() {
            return false;
        }
        for (name, old_t) in &old_g.tools {
            let Some(new_t) = new_g.tools.get(name) else {
                return false;
            };
            if !tool_handlers_eq(old_t, new_t) {
                return false;
            }
        }
    }
    for (pid, old_p) in &old.profiles {
        let Some(new_p) = new.profiles.get(pid) else {
            return false;
        };
        if !completion_handlers_eq(&old_p.completion, &new_p.completion) {
            return false;
        }
        if !opt_arc_data_ptr_eq(&old_p.on_before_settle, &new_p.on_before_settle) {
            return false;
        }
        if old_p.settle_presets.len() != new_p.settle_presets.len() {
            return false;
        }
        for (k, old_preset) in &old_p.settle_presets {
            let Some(new_preset) = new_p.settle_presets.get(k) else {
                return false;
            };
            if !arc_data_ptr_eq(old_preset, new_preset) {
                return false;
            }
        }
        let old_hitl = old_p
            .human_interaction
            .as_ref()
            .and_then(|h| h.approval_policy.as_ref());
        let new_hitl = new_p
            .human_interaction
            .as_ref()
            .and_then(|h| h.approval_policy.as_ref());
        if !approval_policy_handlers_eq(old_hitl, new_hitl) {
            return false;
        }
    }
    true
}

/// Enumerate server-level registered tools from a [`HostSurfaceSnapshot`].
/// Passing `owner: Some(ToolOwner::System)` returns an empty vector because system tools are
/// mounted strictly per conversation capability.
pub(crate) fn server_list_tools(
    snap: &HostSurfaceSnapshot,
    filter: Option<&ToolListFilter>,
) -> Vec<ServerToolEntry> {
    if let Some(f) = filter
        && f.owner == Some(ToolOwner::System)
    {
        return Vec::new();
    }
    let mut entries = Vec::new();
    for tdef in snap.all_tools.values() {
        let group = tdef.effective_group().to_owned();
        let kind = tdef.effective_kind().to_owned();
        let (enabled, group_delivery) = if group == DEFAULT_TOOL_GROUP {
            (true, None)
        } else if let Some(grp) = snap.tool_groups.get(&group) {
            (grp.enabled, grp.delivery)
        } else {
            (false, None)
        };
        let delivery = if group == DEFAULT_TOOL_GROUP {
            tdef.delivery.unwrap_or(ToolDelivery::Eager)
        } else {
            tdef.delivery
                .or(group_delivery)
                .unwrap_or(ToolDelivery::Deferred)
        };
        if let Some(f) = filter {
            if let Some(ref fk) = f.kind
                && fk != &kind
            {
                continue;
            }
            if let Some(ref fg) = f.group
                && fg != &group
            {
                continue;
            }
        }
        entries.push(ServerToolEntry {
            name: tdef.name.clone(),
            owner: ToolOwner::Registered,
            kind,
            group,
            delivery,
            enabled,
            description: tdef.description.clone(),
            fingerprint: tool_fingerprint(tdef),
        });
    }
    entries.sort_by(|a, b| a.group.cmp(&b.group).then_with(|| a.name.cmp(&b.name)));
    entries
}

/// Extract heap data pointer identity of a tool's `execute` closure for `retired` drain tracking.
pub(crate) fn tool_exec_addr(tdef: &ToolDefinition) -> usize {
    Arc::as_ptr(&tdef.execute) as *const () as usize
}

/// Tracks active in-flight tool executions across all open sessions so `update_surface`'s
/// `retired` future resolves linearly once all calls bound to replaced/removed handlers finish.
pub(crate) struct InFlightToolTracker {
    state: Mutex<InFlightState>,
    notify: Notify,
}

struct InFlightState {
    next_id: u64,
    active: HashMap<u64, (String, usize)>,
}

pub(crate) struct InFlightCallGuard {
    tracker: Arc<InFlightToolTracker>,
    id: u64,
}

impl Drop for InFlightCallGuard {
    fn drop(&mut self) {
        {
            let mut g = self.tracker.state.lock().unwrap_or_else(|e| e.into_inner());
            g.active.remove(&self.id);
        }
        self.tracker.notify.notify_waiters();
    }
}

impl InFlightToolTracker {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(InFlightState {
                next_id: 1,
                active: HashMap::new(),
            }),
            notify: Notify::new(),
        }
    }

    pub(crate) fn register(
        self: &Arc<Self>,
        tool_name: &str,
        exec_addr: usize,
    ) -> InFlightCallGuard {
        let mut g = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let id = g.next_id;
        g.next_id = g.next_id.wrapping_add(1).max(1);
        g.active.insert(id, (tool_name.to_owned(), exec_addr));
        InFlightCallGuard {
            tracker: Arc::clone(self),
            id,
        }
    }

    /// Snapshot all currently in-flight call IDs whose `(tool_name, exec_addr)` belong to `retired`,
    /// returning a future that resolves once every one of those calls has completed.
    pub(crate) fn retire_matching(
        self: &Arc<Self>,
        retired_targets: &HashSet<(String, usize)>,
    ) -> BoxFuture<()> {
        if retired_targets.is_empty() {
            return Box::pin(async {});
        }
        let watched: Vec<u64> = {
            let g = self.state.lock().unwrap_or_else(|e| e.into_inner());
            g.active
                .iter()
                .filter(|(_, key)| retired_targets.contains(*key))
                .map(|(id, _)| *id)
                .collect()
        };
        if watched.is_empty() {
            return Box::pin(async {});
        }
        let tracker = Arc::clone(self);
        Box::pin(async move {
            loop {
                let notified = tracker.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                let still_running = {
                    let g = tracker.state.lock().unwrap_or_else(|e| e.into_inner());
                    watched.iter().any(|id| g.active.contains_key(id))
                };
                if !still_running {
                    return;
                }
                notified.await;
            }
        })
    }
}

/// Compute the set of `(tool_name, old_exec_addr)` entries that are replaced or removed between
/// `old` and `new` snapshots.
pub(crate) fn collect_retired_tool_targets(
    old: &HostSurfaceSnapshot,
    new: &HostSurfaceSnapshot,
) -> HashSet<(String, usize)> {
    let mut retired = HashSet::new();
    for (name, old_def) in &old.all_tools {
        let keep = new.all_tools.get(name).is_some_and(|new_def| {
            arc_data_ptr_eq(&old_def.execute, &new_def.execute)
                && old_def.effective_group() == new_def.effective_group()
        });
        if !keep {
            retired.insert((name.clone(), tool_exec_addr(old_def)));
        }
    }
    retired
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intersect_group_patterns_exact_algebra() {
        let s = |xs: &[&str]| xs.iter().map(|x| (*x).to_owned()).collect::<Vec<_>>();
        assert_eq!(
            intersect_group_patterns(&s(&["*"]), &s(&["mcp:*", "git:ops"])),
            s(&["git:ops", "mcp:*"])
        );
        assert_eq!(
            intersect_group_patterns(&s(&["mcp:*", "git:*"]), &s(&["mcp:github*", "mcp:github:read", "db:*"])),
            s(&["mcp:github*"])
        );
        assert_eq!(
            intersect_group_patterns(&s(&["mcp:a*"]), &s(&["mcp:ab*", "mcp:ac"])),
            s(&["mcp:ab*", "mcp:ac"])
        );
        assert_eq!(
            intersect_group_patterns(&s(&["mcp:a"]), &s(&["mcp:b"])),
            Vec::<String>::new()
        );
        assert_eq!(
            intersect_group_patterns(&s(&["*", "mcp:*"]), &s(&["*"])),
            s(&["*"])
        );
    }

    #[tokio::test]
    async fn reentrancy_guard_blocks_both_sync_and_task_local_scopes() {
        assert!(check_not_reentrant().is_ok());
        {
            let _g = CommitReentrancyGuard::enter();
            let err = check_not_reentrant().unwrap_err();
            assert_eq!(err.code, "reentrant-surface-update");
            assert_eq!(err.status, 409);
        }
        assert!(check_not_reentrant().is_ok());

        let inner_err = IN_COMMIT_TASK_LOCAL
            .scope(std::cell::Cell::new(true), async {
                check_not_reentrant().unwrap_err()
            })
            .await;
        assert_eq!(inner_err.code, "reentrant-surface-update");
        assert_eq!(inner_err.status, 409);
        assert!(check_not_reentrant().is_ok());
    }

    #[test]
    fn build_surface_snapshot_preserves_startup_mcp_tools_across_registered_tools_replacement() {
        let provider = json!({
            "id": "p",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "m", "contextTokens": 32768, "maxOutputTokens": 4096}],
        });
        let make_t = |name: &str, kind: Option<&str>| {
            let mut opts = crate::definitions::ToolOptions::new(
                name,
                format!("Tool {name}"),
                json!({"type": "object"}),
                Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
            );
            opts.kind = kind.map(str::to_owned);
            crate::definitions::define_tool(opts).unwrap()
        };
        let mut startup_mcp = BTreeMap::new();
        startup_mcp.insert("mcp_startup".to_owned(), make_t("mcp_startup", Some("mcp")));

        let mut prof_opts = crate::definitions::ProfileOptions::new("main", "sys", "p/m");
        prof_opts.tools = vec!["mcp_startup".into(), "static_v2".into()];
        let prof = crate::definitions::define_profile(prof_opts).unwrap();

        let snap = build_surface_snapshot(
            1,
            &[provider.clone()],
            vec![prof.clone()],
            None,
            startup_mcp.clone(),
            vec![make_t("static_v2", None)],
            BTreeMap::new(),
            None,
        )
        .unwrap();
        assert!(snap.core_tools.contains_key("mcp_startup"));
        assert_eq!(snap.core_tools["mcp_startup"].effective_kind(), "mcp");
        assert!(snap.core_tools.contains_key("static_v2"));
        assert!(!snap.static_registered_tools.contains_key("mcp_startup"));

        // Duplicate name colliding with startup MCP tool -> 409 tool-name-conflict!
        let err = build_surface_snapshot(
            1,
            &[provider],
            vec![prof],
            None,
            startup_mcp,
            vec![make_t("mcp_startup", None)],
            BTreeMap::new(),
            None,
        )
        .err()
        .unwrap();
        assert_eq!(err.code, "tool-name-conflict");
        assert_eq!(err.status, 409);
    }

    #[test]
    fn overrides_layer_from_json_and_validate_patch_enforce_strict_keys() {
        // Malformed tool name rejected in patch (`400 invalid-override`)
        let bad_patch = SessionOverridesPatch::new()
            .with_tool("bad tool!<xml>", ToolOverrideState::Disabled);
        let err = validate_overrides_patch(&bad_patch).unwrap_err();
        assert_eq!(err.code, "invalid-override");
        assert_eq!(err.status, 400);

        // Symmetric validation in `OverridesLayer::from_json` (`503 corrupt-session`)
        for bad_json in [
            json!({"toolGroups": {"default": "disabled"}, "tools": {}}),
            json!({"toolGroups": {"bad group!": "disabled"}, "tools": {}}),
            json!({"toolGroups": {}, "tools": {"bad tool!<xml>": "disabled"}}),
            json!({"toolGroups": {}, "tools": {"tool_changes_notice": "disabled"}}),
        ] {
            let err = OverridesLayer::from_json(&bad_json).unwrap_err();
            assert_eq!(err.code, "corrupt-session");
            assert_eq!(err.status, 503);
        }

        let good = OverridesLayer::from_json(&json!({
            "toolGroups": {"mcp:github": "disabled"},
            "tools": {"gh_pr": "enabled"},
        }))
        .unwrap();
        assert_eq!(
            good.tool_groups.get("mcp:github"),
            Some(&ToolOverrideState::Disabled)
        );
        assert_eq!(good.tools.get("gh_pr"), Some(&ToolOverrideState::Enabled));
    }
}
