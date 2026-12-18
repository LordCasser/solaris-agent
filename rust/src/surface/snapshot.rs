//! Immutable versioned `HostSurfaceSnapshot`, validation, canonical descriptor diffing,
//! handler identity equality, in-flight tool call drain tracking, and task/thread reentrancy guard (Layer 3).

use std::cell::Cell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::definitions::provider::{
    default_output_limit_field, lookup_catalog_model, validate_provider,
};
use crate::definitions::skill::{
    SkillDefinition, SkillSummary, is_valid_skill_id, is_valid_skill_pattern,
};
use crate::definitions::{
    ApprovalPolicy, BoxFuture, CompletionPolicy, ContextOptions, DEFAULT_BACKGROUND_TRIGGER_RATIO,
    DEFAULT_BLOCKING_LIMIT_RATIO, DEFAULT_RECALL_MAX_PAGE_BYTES, DEFAULT_RECALL_SPINE_MAX_BYTES,
    DEFAULT_TOOL_GROUP, DEFAULT_TOOL_KIND, DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO,
    MAX_TOOL_OUTPUT_BYTES, ProfileDefinition, SidebandToolsMode, ToolDefinition, ToolDelivery,
    is_reserved_tool_name, resolve_model_retry, valid_tool_group, valid_tool_group_pattern,
    valid_tool_kind, validate_context_options, validate_model_retry,
};
use crate::errors::{Error, Result};
use crate::surface::binding_fallback::{
    ModelDefaultsSnapshot, build_model_defaults_snapshot_from_parts,
};
use crate::surface::skills::{
    NormalizedSkill, normalize_skill_definition, validate_skill_list_prefix,
};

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
    /// Full replacement of server-level registered skills.
    pub skills: Option<Vec<SkillDefinition>>,
    /// `None` = unchanged; `Some(None)` = clear; `Some(Some(text))` = set workspace instructions.
    pub workspace_instructions: Option<Option<String>>,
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

    pub fn with_skills(mut self, skills: Vec<SkillDefinition>) -> Self {
        self.skills = Some(skills);
        self
    }

    pub fn with_workspace_instructions(mut self, instructions: Option<String>) -> Self {
        self.workspace_instructions = Some(instructions);
        self
    }
}

/// Result returned by [`crate::AgentServer::update_surface`].
pub struct UpdateSurfaceResult {
    pub generation: u64,
    pub changed: bool,
    /// Resolves once all in-flight tool calls referencing replaced/removed tools have completed.
    pub retired: BoxFuture<()>,
    pub binding_failures: BTreeMap<String, String>,
}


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
    /// First declared profile ID (used by `model_defaults()` when `default_profile_id` is unset).
    pub first_profile_id: String,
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
    /// Server-level registered skills (host paths stripped, sorted by `SKILL_ID`).
    pub skills: BTreeMap<String, NormalizedSkill>,
    /// Global workspace instructions (placed after Layer 1 and before Layer 2).
    pub workspace_instructions: Option<String>,
    /// Cached per-generation read-only model defaults snapshot for true O(1) `model_defaults()`
    /// and `BindingFallbackContext.live_defaults` reads (P2-5).
    pub cached_model_defaults: Arc<ModelDefaultsSnapshot>,
}

impl HostSurfaceSnapshot {
    /// Update `first_profile_id` while keeping `cached_model_defaults.default_profile_id` in sync in O(1).
    pub(crate) fn set_first_profile_id(&mut self, id: String) {
        self.first_profile_id = id;
        if self.default_profile_id.is_none()
            && !self.first_profile_id.is_empty()
            && self.profiles.contains_key(&self.first_profile_id)
        {
            Arc::make_mut(&mut self.cached_model_defaults).default_profile_id =
                self.first_profile_id.clone();
        }
    }

    /// Update `generation` while keeping `cached_model_defaults.generation` in sync in O(1).
    pub(crate) fn set_generation(&mut self, generation: u64) {
        self.generation = generation;
        Arc::make_mut(&mut self.cached_model_defaults).generation = generation;
    }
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

    pub(crate) fn skills(&self) -> &BTreeMap<String, NormalizedSkill> {
        &self.core.skills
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

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_surface_snapshot(
    generation: u64,
    raw_providers: &[Value],
    profiles: Vec<ProfileDefinition>,
    default_profile_id: Option<String>,
    startup_mcp_tools: BTreeMap<String, ToolDefinition>,
    static_registered_tools_list: Vec<ToolDefinition>,
    raw_tool_groups: BTreeMap<String, ToolGroupUpdate>,
    raw_skills: Vec<SkillDefinition>,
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
        if is_reserved_tool_name(&tdef.name) {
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
        if is_reserved_tool_name(&tdef.name) {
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
            if is_reserved_tool_name(&tdef.name) {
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

    // 3.5. Validate & index server-level registered skills (host paths stripped, unique SKILL_ID)
    let mut skills_map: BTreeMap<String, NormalizedSkill> = BTreeMap::new();
    for raw_skill in raw_skills {
        let norm = normalize_skill_definition(raw_skill)?;
        if skills_map.contains_key(&norm.id) {
            return Err(Error::new("invalid-skill", 400).with_details(json!({
                "duplicate": norm.id,
            })));
        }
        skills_map.insert(norm.id.clone(), norm);
    }

    // 4. Index & cross-validate profiles (strictly referencing CORE tools only!)
    let first_profile_id = profiles
        .first()
        .map(|p| p.id.clone())
        .unwrap_or_default();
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
        return Err(Error::new("profile-not-found", 404)
            .with_details(json!({"field": "defaultProfileId", "profileId": dpid})));
    }

    for prof in profile_map.values() {
        validate_context_options(prof.context.as_ref(), Some(&prof.id))?;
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
        if let Some(comp) = prof.context.as_ref().and_then(|c| c.compaction.as_ref()) {
            let comp_model_key = comp.model.as_deref().unwrap_or(&prof.models.default);
            let (_, comp_entry) = lookup_catalog_model(&provider_map, comp_model_key)?;
            let comp_limit = comp_entry["maxOutputTokens"].as_u64().unwrap_or(0);
            if let Some(max_out) = comp.max_output_tokens
                && max_out > comp_limit
            {
                return Err(Error::new("invalid-profile", 400).with_details(json!({
                    "profile": prof.id,
                    "field": "context.compaction.maxOutputTokens",
                    "maxOutputTokens": max_out,
                    "limit": comp_limit,
                })));
            }
            if let Some(ref ceff) = comp.effort {
                let supported: Vec<String> = comp_entry
                    .get("reasoningEfforts")
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|v| v.as_str().map(str::to_owned))
                            .collect()
                    })
                    .unwrap_or_default();
                if !supported.iter().any(|s| s == ceff) {
                    return Err(Error::new("invalid-profile", 400).with_details(json!({
                        "profile": prof.id,
                        "field": "context.compaction.effort",
                        "effort": ceff,
                        "model": comp_model_key,
                        "supportedEfforts": supported,
                    })));
                }
            }
        }
        if let Some(ref def_eff) = prof.models.default_effort {
            let supported: Vec<String> = def_entry
                .get("reasoningEfforts")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                })
                .unwrap_or_default();
            if !supported.iter().any(|s| s == def_eff) {
                return Err(Error::new("effort-not-allowed", 400).with_details(json!({
                    "effort": def_eff,
                    "model": prof.models.default,
                    "supportedEfforts": supported,
                })));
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
        if let Some(ref k) = prof.knowledge {
            if k.catalog_budget_tokens == Some(0) {
                return Err(Error::new("invalid-profile", 400).with_details(json!({
                    "profile": prof.id,
                    "field": "knowledge.catalogBudgetTokens",
                })));
            }
            for sid in &k.default_skills {
                if !is_valid_skill_id(sid) {
                    return Err(Error::new("invalid-profile", 400).with_details(json!({
                        "profile": prof.id,
                        "field": "knowledge.defaultSkills",
                        "skillId": sid,
                    })));
                }
            }
            for pat in &k.allowed_skills {
                if !is_valid_skill_pattern(pat) {
                    return Err(Error::new("invalid-profile", 400).with_details(json!({
                        "profile": prof.id,
                        "field": "knowledge.allowedSkills",
                        "pattern": pat,
                    })));
                }
            }
        }
        validate_model_retry(prof.limits.model_retry.as_ref(), Some(&prof.id))?;
    }

    let cached_model_defaults = Arc::new(build_model_defaults_snapshot_from_parts(
        generation,
        &provider_map,
        &profile_map,
        default_profile_id.as_deref(),
        &first_profile_id,
    ));

    Ok(HostSurfaceSnapshot {
        generation,
        providers: provider_map,
        profiles: profile_map,
        default_profile_id,
        first_profile_id,
        startup_mcp_tools: norm_startup_mcp,
        static_registered_tools: norm_static_reg,
        core_tools,
        tool_groups: norm_groups,
        all_tools,
        skills: skills_map,
        workspace_instructions,
        cached_model_defaults,
    })
}

/// Read-only list of server-registered skills sorted by `id`, optionally filtered by `prefix`.
pub(crate) fn server_list_skills(
    snap: &HostSurfaceSnapshot,
    prefix: Option<&str>,
) -> Result<Vec<SkillSummary>> {
    if let Some(p) = prefix {
        validate_skill_list_prefix(p)?;
    }
    Ok(snap
        .skills
        .values()
        .filter(|ns| match prefix {
            Some(p) if !p.is_empty() => ns.id.starts_with(p),
            _ => true,
        })
        .map(NormalizedSkill::to_summary)
        .collect())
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
        json!({
            "staticText": k.static_text,
            "defaultSkills": k.default_skills,
            "allowedSkills": k.allowed_skills,
            "disclosure": k.disclosure.as_str(),
            "catalogBudgetTokens": k.catalog_budget_tokens,
        })
    });
    let context = {
        let c = profile.context.as_ref();
        let comp = c.and_then(|ctx| ctx.compaction.as_ref()).map(|co| {
            json!({
                "prompt": co.prompt,
                "backgroundTriggerRatio": co.background_trigger_ratio.unwrap_or(DEFAULT_BACKGROUND_TRIGGER_RATIO),
                "blockingLimitRatio": co.blocking_limit_ratio.unwrap_or(DEFAULT_BLOCKING_LIMIT_RATIO),
                "model": co.model,
                "toolsMode": co.tools_mode.unwrap_or(SidebandToolsMode::Inherit).as_str(),
                "maxOutputTokens": co.max_output_tokens,
                "effort": co.effort,
            })
        });
        let eff_recall_max_page = c
            .map(ContextOptions::effective_recall_max_page_bytes)
            .unwrap_or(DEFAULT_RECALL_MAX_PAGE_BYTES);
        let eff_recall_spine_max = c
            .map(ContextOptions::effective_recall_spine_max_bytes)
            .unwrap_or(DEFAULT_RECALL_SPINE_MAX_BYTES);
        let eff_ratio = c
            .and_then(|ctx| ctx.tool_output_context_ratio)
            .unwrap_or(DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO);
        let eff_max = c
            .and_then(|ctx| ctx.max_tool_output_bytes)
            .unwrap_or(MAX_TOOL_OUTPUT_BYTES);
        json!({
            "headroomTokens": c.and_then(|ctx| ctx.headroom_tokens),
            "compaction": comp,
            "recall": {
                "maxPageBytes": eff_recall_max_page,
                "spineMaxBytes": eff_recall_spine_max,
            },
            "toolOutputContextRatio": eff_ratio,
            "maxToolOutputBytes": eff_max,
        })
    };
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
            "maxOpenChildren": d.max_open_children,
            "defaultRetention": d.default_retention.map(|r| r.as_str()),
            "allowCommunication": d.allow_communication,
            "allowConfigure": d.allow_configure.unwrap_or(false),
            "inheritSkills": d.inherit_skills.as_str(),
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
            "modelRetry": resolve_model_retry(profile.limits.model_retry.as_ref()).to_canonical_json(),
        },
    })
}

fn canonical_auth_descriptor(auth: &Value) -> Value {
    let scheme = auth["scheme"].as_str().unwrap_or("bearer");
    let header = if scheme == "bearer" {
        "authorization".to_owned()
    } else {
        auth.get("header")
            .and_then(Value::as_str)
            .unwrap_or("x-api-key")
            .to_ascii_lowercase()
    };
    json!({
        "scheme": scheme,
        "header": header,
        "credentialRef": auth.get("credentialRef").cloned().unwrap_or(Value::Null),
    })
}

fn canonical_endpoint_descriptor(endpoint: &Value) -> Value {
    let Some(obj) = endpoint.as_object() else {
        return endpoint.clone();
    };
    let mut out = serde_json::Map::new();
    if let Some(url) = obj.get("url") {
        out.insert("url".into(), url.clone());
    }
    if let Some(query) = obj.get("query") {
        out.insert("query".into(), query.clone());
    }
    if let Some(headers) = obj.get("headers") {
        if let Some(hmap) = headers.as_object() {
            let mut lowered = serde_json::Map::new();
            for (k, v) in hmap {
                lowered.insert(k.to_ascii_lowercase(), v.clone());
            }
            out.insert("headers".into(), Value::Object(lowered));
        } else {
            out.insert("headers".into(), headers.clone());
        }
    }
    Value::Object(out)
}

fn canonical_provider_descriptor(provider: &Value) -> Value {
    let Some(obj) = provider.as_object() else {
        return provider.clone();
    };
    let kind = obj
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("chat-completions");
    let output_limit_field = obj
        .get("outputLimitField")
        .and_then(Value::as_str)
        .unwrap_or_else(|| default_output_limit_field(kind));

    let mut out = serde_json::Map::new();
    if let Some(id) = obj.get("id") {
        out.insert("id".into(), id.clone());
    }
    out.insert("type".into(), json!(kind));
    out.insert("outputLimitField".into(), json!(output_limit_field));
    if let Some(base_url) = obj.get("baseUrl") {
        out.insert("baseUrl".into(), base_url.clone());
    }
    if let Some(endpoint) = obj.get("endpoint") {
        out.insert("endpoint".into(), canonical_endpoint_descriptor(endpoint));
    }
    if let Some(auth) = obj.get("auth") {
        out.insert("auth".into(), canonical_auth_descriptor(auth));
    }
    if let Some(models) = obj.get("models").and_then(Value::as_array) {
        let canon_models: Vec<Value> = models
            .iter()
            .map(|entry| {
                let Some(mobj) = entry.as_object() else {
                    return entry.clone();
                };
                let mut mout = mobj.clone();
                if let Some(ep) = mobj.get("endpoint") {
                    mout.insert("endpoint".into(), canonical_endpoint_descriptor(ep));
                }
                if let Some(auth) = mobj.get("auth") {
                    mout.insert("auth".into(), canonical_auth_descriptor(auth));
                }
                Value::Object(mout)
            })
            .collect();
        out.insert("models".into(), Value::Array(canon_models));
    }
    Value::Object(out)
}

/// Pure declarative canonical descriptor of a [`HostSurfaceSnapshot`] (ignores handler Arc pointers).
pub(crate) fn canonical_surface_descriptor(snap: &HostSurfaceSnapshot) -> Value {
    let mut providers_obj = serde_json::Map::new();
    for (id, prov) in &snap.providers {
        providers_obj.insert(id.clone(), canonical_provider_descriptor(prov));
    }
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
    let mut skills_obj = serde_json::Map::new();
    for (id, ns) in &snap.skills {
        skills_obj.insert(id.clone(), ns.to_descriptor_json());
    }
    let mut canonical = json!({
        "providers": providers_obj,
        "profiles": profiles_obj,
        "defaultProfileId": snap.default_profile_id,
        "workspaceInstructions": snap.workspace_instructions,
        "coreTools": core_obj,
        "toolGroups": groups_obj,
        "skills": skills_obj,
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
            Vec::new(),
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
            Vec::new(),
            None,
        )
        .err()
        .unwrap();
        assert_eq!(err.code, "tool-name-conflict");
        assert_eq!(err.status, 409);
    }

}
