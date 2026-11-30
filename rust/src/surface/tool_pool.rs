//! Neutral ToolPool algebra, 3-layer override types, server/session tool views,
//! Journal commit-order deferred admission, and `tools_changed` diffing (Layer 3).

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde_json::{Value, json};

use crate::definitions::{
    DEFAULT_TOOL_GROUP, ProfileDefinition, RESERVED_TOOL_NAMES, ToolDefinition, ToolDelivery,
    ToolOwner, ToolStatus, tool_fingerprint, valid_tool_group, valid_tool_name,
};
use crate::errors::{Error, Result};
use crate::records::conversation::ConversationToolPool;
use crate::storage::Journal;

use super::snapshot::{EffectiveSurface, HostSurfaceSnapshot};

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


pub(crate) fn parse_conversation_tool_pool(conv_record: &Value) -> ConversationToolPool {
    if let Some(tp) = conv_record.get("toolPool")
        && let Ok(parsed) = ConversationToolPool::from_json(tp)
    {
        return parsed;
    }
    ConversationToolPool::Locked { tools: Vec::new() }
}

/// `parentStaticBoundary(P, S)` (design.md §3.3): static core tools allowed by `P`'s pool boundary.
pub(crate) fn parent_static_boundary(
    conv_record: &Value,
    profile: &ProfileDefinition,
    surface: &EffectiveSurface,
) -> Vec<String> {
    let core = surface.core_tools();
    match parse_conversation_tool_pool(conv_record) {
        ConversationToolPool::Locked { tools } => tools
            .into_iter()
            .filter(|t| core.contains_key(t))
            .collect(),
        ConversationToolPool::Dynamic { allowed_tools, .. } => {
            let source: &[String] = allowed_tools.as_deref().unwrap_or(&profile.tools);
            source
                .iter()
                .filter(|t| core.contains_key(t.as_str()))
                .cloned()
                .collect()
        }
    }
}

/// `parentGroupPatterns(P, S)` (design.md §3.3): dynamic group patterns allowed by `P`'s pool boundary.
pub(crate) fn parent_group_patterns(
    conv_record: &Value,
    profile: &ProfileDefinition,
) -> Vec<String> {
    match parse_conversation_tool_pool(conv_record) {
        ConversationToolPool::Locked { .. } => Vec::new(),
        ConversationToolPool::Dynamic { allowed_groups, .. } => match allowed_groups {
            Some(groups) => groups,
            None => profile.effective_tool_pool().groups,
        },
    }
}

/// `parentBoundaryTools(P, S)` (design.md §3.3): pure pool boundary tool names WITHOUT memory/session
/// overrides, `activeBinding.tools` narrowing, or deferred admission state.
pub(crate) fn conversation_pool_boundary_tools(
    conv_record: &Value,
    profile: &ProfileDefinition,
    surface: &EffectiveSurface,
) -> HashSet<String> {
    let all = surface.all_registered_tools();
    match parse_conversation_tool_pool(conv_record) {
        ConversationToolPool::Locked { tools } => tools
            .into_iter()
            .filter(|t| all.contains_key(t))
            .collect(),
        ConversationToolPool::Dynamic {
            allowed_tools,
            allowed_groups,
        } => {
            let mut out: HashSet<String> = HashSet::new();
            let core_source: &[String] = allowed_tools.as_deref().unwrap_or(&profile.tools);
            for t in core_source {
                if surface.core_tools().contains_key(t) {
                    out.insert(t.clone());
                }
            }
            let patterns = allowed_groups.unwrap_or_else(|| profile.effective_tool_pool().groups);
            for (gid, grp) in surface.tool_groups() {
                if match_any_group_pattern(&patterns, gid) {
                    for name in grp.tools.keys() {
                        out.insert(name.clone());
                    }
                }
            }
            out
        }
    }
}

/// `childCapTools(childProfile, S)` (design.md §3.3): deterministic ordered list of all tools
/// reachable by `child_profile` (core `profile.tools` order + matching dynamic groups in `(group, name)` ASCII order).
pub(crate) fn child_cap_tools(
    child_profile: &ProfileDefinition,
    surface: &EffectiveSurface,
) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for t in &child_profile.tools {
        if surface.core_tools().contains_key(t) && seen.insert(t.clone()) {
            out.push(t.clone());
        }
    }
    let tp = child_profile.effective_tool_pool();
    if !tp.groups.is_empty() {
        for (gid, grp) in surface.tool_groups() {
            if match_any_group_pattern(&tp.groups, gid) {
                for name in grp.tools.keys() {
                    if seen.insert(name.clone()) {
                        out.push(name.clone());
                    }
                }
            }
        }
    }
    out
}

// ==================== Announced Tool Pool & Evaluation Result ====================

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct AnnouncedToolGroup {
    pub kind: String,
    pub tools: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct AnnouncedToolPool {
    pub standalone: Vec<String>,
    pub groups: BTreeMap<String, AnnouncedToolGroup>,
}

impl AnnouncedToolPool {
    pub(crate) fn to_json(&self) -> Value {
        let mut groups_obj = serde_json::Map::new();
        for (gid, g) in &self.groups {
            groups_obj.insert(
                gid.clone(),
                json!({
                    "kind": g.kind,
                    "tools": g.tools,
                }),
            );
        }
        json!({
            "standalone": self.standalone,
            "groups": groups_obj,
        })
    }

    pub(crate) fn from_json(val: &Value) -> Option<Self> {
        let obj = val.as_object()?;
        let standalone: Vec<String> = obj
            .get("standalone")?
            .as_array()?
            .iter()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect();
        let mut groups = BTreeMap::new();
        if let Some(gobj) = obj.get("groups").and_then(Value::as_object) {
            for (gid, gval) in gobj {
                let kind = gval["kind"].as_str()?.to_owned();
                let tools: Vec<String> = gval["tools"]
                    .as_array()?
                    .iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect();
                groups.insert(gid.clone(), AnnouncedToolGroup { kind, tools });
            }
        }
        Some(Self { standalone, groups })
    }
}

/// Complete evaluated tool view for a single conversation at a specific `(surface, overrides, journal)` point.
pub(crate) struct AssembledTools {
    /// Outbound tools in exact 4-segment deterministic order:
    /// `[eager core (Profile.tools order)] -> [built-in system (fixed order)] -> [eager dynamic ((group, name) ASCII)] -> [admitted deferred (Journal commit_seq order)]`.
    pub tools: Vec<ToolDefinition>,
    pub by_name: BTreeMap<String, ToolDefinition>,
    pub wire_tools: Vec<Value>,
    /// All tools in the current effective deferred pool (eligible for `search_tools`), in deterministic order.
    pub effective_deferred_pool: Vec<ToolDefinition>,
    /// All domain tool names currently allowed to execute (`status == Active || status == Deferred`
    /// in the effective pool, used by `tools_changed` & `<tool_changes>`).
    pub effective_pool_names: BTreeSet<String>,
    /// All exposed active domain tool names (`status == Active`, used for 3-point dispatch check).
    pub active_domain_by_name: BTreeMap<String, ToolDefinition>,
    /// Lightweight announced pool persisted on `FrozenRequest.announcedToolPool`.
    pub announced_tool_pool: AnnouncedToolPool,
    /// Map of exposed domain tool name -> SHA-256 `tool_fingerprint` persisted on `FrozenRequest.toolFingerprints`.
    pub tool_fingerprints: BTreeMap<String, String>,
    /// Per-pool dynamic group enabled map (`group_id -> enabled`) for `tools_changed` diffing.
    pub pool_group_enabled: BTreeMap<String, bool>,
    /// Full evaluated `SessionToolEntry` list (mounted system tools + all registered tools).
    pub session_entries: Vec<SessionToolEntry>,
    pub has_submit_output: bool,
    pub has_search_tools: bool,
    pub can_spawn: bool,
    pub can_comm: bool,
    pub has_ask_user: bool,
    pub scheduling_limit: Option<u64>,
}

/// Compute `effectiveDelivery(tool, profile)` per design.md §5.3 single precedence chain:
/// 1. `Profile.deferred_tools` contains `tool.name` -> `Deferred`
/// 2. `tool.delivery` declared -> `tool.delivery`
/// 3. dynamic group declares `group.delivery` -> `group.delivery`
/// 4. core -> `Eager`, dynamic group -> `Profile.tool_pool.dynamic_delivery` (default `Deferred`).
pub(crate) fn effective_delivery(
    tdef: &ToolDefinition,
    profile: &ProfileDefinition,
    surface: &EffectiveSurface,
) -> ToolDelivery {
    if profile.deferred_tools.iter().any(|n| n == &tdef.name) {
        return ToolDelivery::Deferred;
    }
    if let Some(d) = tdef.delivery {
        return d;
    }
    let group = tdef.effective_group();
    if group != DEFAULT_TOOL_GROUP {
        if let Some(gd) = surface.tool_groups().get(group).and_then(|g| g.delivery) {
            return gd;
        }
        return profile.effective_tool_pool().dynamic_delivery;
    }
    ToolDelivery::Eager
}

/// Derive admitted deferred tool names strictly in Journal physical `(commit_seq, change_idx)`
/// order from live `status == "succeeded"` `search_tools` calls on the current branch!
/// NEVER uses alphabetical `BTreeMap` key (`call:<random_ref>`) order.
pub(crate) fn derive_admitted_deferred_order(
    journal: &Journal,
    cid: &str,
    effective_deferred_names: &HashSet<String>,
) -> Vec<String> {
    if effective_deferred_names.is_empty() {
        return Vec::new();
    }
    let records = journal.records();
    let mut succeeded_searches: Vec<((u64, usize), Vec<String>)> = Vec::new();

    for (key, val) in records {
        if !key.starts_with("call:") || !val.is_object() {
            continue;
        }
        if val["conversationId"].as_str() != Some(cid)
            || val["name"].as_str() != Some("search_tools")
            || val["status"].as_str() != Some("succeeded")
        {
            continue;
        }
        let admitted_list = extract_search_tools_admitted(val);
        if admitted_list.is_empty() {
            continue;
        }
        let order = journal
            .first_matching_commit_order(key, |v| v["status"].as_str() == Some("succeeded"))
            .unwrap_or((u64::MAX, usize::MAX));
        succeeded_searches.push((order, admitted_list));
    }

    succeeded_searches.sort_by_key(|(order, _)| *order);

    let mut ordered = Vec::new();
    let mut seen = HashSet::new();
    for (_, names) in succeeded_searches {
        for name in names {
            if effective_deferred_names.contains(&name) && seen.insert(name.clone()) {
                ordered.push(name);
            }
        }
    }
    ordered
}

fn extract_search_tools_admitted(call_val: &Value) -> Vec<String> {
    if let Some(arr) = call_val
        .pointer("/evidence/value/admitted")
        .and_then(Value::as_array)
    {
        return arr
            .iter()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect();
    }
    if let Some(rc) = call_val.get("receiptContent").and_then(Value::as_str)
        && let Ok(parsed) = serde_json::from_str::<Value>(rc)
    {
        if let Some(arr) = parsed.get("admitted").and_then(Value::as_array) {
            return arr
                .iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect();
        }
        if let Some(arr) = parsed.get("tools").and_then(Value::as_array) {
            return arr
                .iter()
                .filter_map(|v| v["name"].as_str().map(str::to_owned))
                .collect();
        }
    }
    Vec::new()
}

pub(crate) fn resolve_group_switch(
    group_id: &str,
    is_dynamic: bool,
    allowed_groups: &[String],
    surface: &EffectiveSurface,
    session_overrides: &OverridesLayer,
    memory_overrides: &OverridesLayer,
) -> (bool, Option<ToolStatus>, EffectiveOverrideScope) {
    if group_id == DEFAULT_TOOL_GROUP {
        return (true, None, EffectiveOverrideScope::None);
    }
    let server_on = surface
        .tool_groups()
        .get(group_id)
        .is_some_and(|g| g.enabled);

    let (ov_state, ov_scope) = if let Some(&s) = memory_overrides.tool_groups.get(group_id) {
        (Some(s), EffectiveOverrideScope::Memory)
    } else if let Some(&s) = session_overrides.tool_groups.get(group_id) {
        (Some(s), EffectiveOverrideScope::Session)
    } else {
        (None, EffectiveOverrideScope::None)
    };

    match ov_state {
        Some(ToolOverrideState::Disabled) => {
            (false, Some(ToolStatus::DisabledBySession), ov_scope)
        }
        Some(ToolOverrideState::Enabled) => {
            if (is_dynamic && match_any_group_pattern(allowed_groups, group_id)) || server_on {
                (true, None, ov_scope)
            } else {
                (
                    false,
                    Some(ToolStatus::DisabledByServer),
                    EffectiveOverrideScope::None,
                )
            }
        }
        None | Some(ToolOverrideState::Inherit) => {
            if server_on {
                (true, None, EffectiveOverrideScope::None)
            } else {
                (
                    false,
                    Some(ToolStatus::DisabledByServer),
                    EffectiveOverrideScope::None,
                )
            }
        }
    }
}


pub(crate) fn filter_session_tool_entries(
    entries: Vec<SessionToolEntry>,
    filter: Option<&ToolListFilter>,
) -> Vec<SessionToolEntry> {
    let Some(f) = filter else {
        return entries;
    };
    entries
        .into_iter()
        .filter(|e| {
            if let Some(owner) = f.owner
                && e.owner != owner
            {
                return false;
            }
            if let Some(ref kind) = f.kind
                && &e.kind != kind
            {
                return false;
            }
            if let Some(ref group) = f.group
                && &e.group != group
            {
                return false;
            }
            if let Some(status) = f.status
                && e.status != status
            {
                return false;
            }
            true
        })
        .collect()
}

/// Lightweight per-conversation summary used to diff `before` vs `after` and emit the 14th
/// WatchStream event `tools_changed` (design.md §6.3).
#[derive(Clone, Debug)]
pub(crate) struct ConversationToolsSnapshot {
    pub pool_group_enabled: BTreeMap<String, bool>,
    pub effective_pool_names: BTreeSet<String>,
}

impl ConversationToolsSnapshot {
    pub(crate) fn from_assembled(assembled: &AssembledTools) -> Self {
        Self {
            pool_group_enabled: assembled.pool_group_enabled.clone(),
            effective_pool_names: assembled.effective_pool_names.clone(),
        }
    }
}

pub(crate) fn compute_tools_changed_event(
    conversation_id: &str,
    generation: u64,
    overrides_rev: u64,
    before: &ConversationToolsSnapshot,
    after: &ConversationToolsSnapshot,
) -> Option<Value> {
    let mut added_groups = Vec::new();
    let mut removed_groups = Vec::new();
    let mut disabled_groups = Vec::new();
    let mut enabled_groups = Vec::new();

    for (gid, &after_on) in &after.pool_group_enabled {
        match before.pool_group_enabled.get(gid) {
            None => {
                if after_on {
                    added_groups.push(gid.clone());
                }
            }
            Some(&before_on) => {
                if before_on && !after_on {
                    disabled_groups.push(gid.clone());
                } else if !before_on && after_on {
                    enabled_groups.push(gid.clone());
                }
            }
        }
    }
    for (gid, &before_on) in &before.pool_group_enabled {
        if !after.pool_group_enabled.contains_key(gid) && before_on {
            removed_groups.push(gid.clone());
        }
    }

    let added_tools: Vec<String> = after
        .effective_pool_names
        .difference(&before.effective_pool_names)
        .cloned()
        .collect();
    let removed_tools: Vec<String> = before
        .effective_pool_names
        .difference(&after.effective_pool_names)
        .cloned()
        .collect();

    if added_groups.is_empty()
        && removed_groups.is_empty()
        && disabled_groups.is_empty()
        && enabled_groups.is_empty()
        && added_tools.is_empty()
        && removed_tools.is_empty()
    {
        return None;
    }

    Some(json!({
        "type": "tools_changed",
        "conversationId": conversation_id,
        "generation": generation,
        "overridesRev": overrides_rev,
        "addedGroups": added_groups,
        "removedGroups": removed_groups,
        "disabledGroups": disabled_groups,
        "enabledGroups": enabled_groups,
        "addedTools": added_tools,
        "removedTools": removed_tools,
    }))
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
