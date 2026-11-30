//! Built-in runtime tool definitions, unified 3-layer tool pool evaluation,
//! Journal commit-order deferred admission, 4-segment outbound ordering, and `tools_changed` diffing.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::definitions::{
    CompletionPolicy, DEFAULT_TOOL_GROUP, ProfileDefinition, ToolDefinition, ToolDelivery,
    ToolDiscoveryMode, ToolOwner, ToolStatus, tool_fingerprint,
};
use crate::records::conversation::ConversationToolPool;
use crate::server::surface::{
    EffectiveOverrideScope, EffectiveSurface, OverridesLayer, SessionToolEntry, ToolListFilter,
    ToolOverrideState, match_any_group_pattern,
};
use crate::storage::Journal;

use super::ask_user::build_ask_user_tool;
use super::background::build_background_task_tool;
use super::scheduling_schema::project_scheduling_schema;
use super::submit_turn_output::build_submit_turn_output_tool;
use super::task_board::build_task_board_tool;

fn builtin_stub(
    name: &str,
    description: &str,
    parameters: Value,
    system: &str,
    idempotent: bool,
) -> ToolDefinition {
    ToolDefinition {
        name: name.to_owned(),
        description: description.to_owned(),
        parameters,
        execute: Arc::new(|_, _| Box::pin(async { Ok(Value::Null) })),
        system: Some(system.to_owned()),
        kind: None,
        group: None,
        delivery: None,
        usage_prompt: None,
        parse: None,
        to_model: None,
        to_model_parts: None,
        idempotent,
        replay: if idempotent { "safe" } else { "unsafe" }.to_owned(),
        background: None,
        approval_policy: None,
    }
}

pub(crate) fn build_read_artifact_tool() -> ToolDefinition {
    builtin_stub(
        "read_artifact",
        "Read a character slice from a previously persisted tool call output artifact.",
        json!({
            "type": "object",
            "required": ["callRef"],
            "properties": {
                "callRef": {"type": "string", "minLength": 1},
                "offset": {"type": "integer", "minimum": 0},
                "limit": {"type": "integer", "minimum": 1, "maximum": 32000},
            }
        }),
        "read-artifact",
        true,
    )
}

pub(crate) fn build_recall_context_tool() -> ToolDefinition {
    builtin_stub(
        "recall_context",
        "Recover verbatim or synthesized details from previously compacted context units.",
        json!({
            "type": "object",
            "required": ["startUnitId", "endUnitId"],
            "properties": {
                "startUnitId": {"type": "string", "minLength": 1},
                "endUnitId": {"type": "string", "minLength": 1},
                "question": {"type": "string"},
            }
        }),
        "recall",
        true,
    )
}

pub(crate) fn build_search_tools_tool() -> ToolDefinition {
    builtin_stub(
        "search_tools",
        "Search deferred domain tools available on this conversation and activate matching ones.",
        json!({
            "type": "object",
            "required": ["query"],
            "properties": {
                "query": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 20},
            }
        }),
        "search-tools",
        true,
    )
}

pub(crate) fn build_search_skills_tool() -> ToolDefinition {
    builtin_stub(
        "search_skills",
        "Search the discoverable skills catalog for relevant operational guidance.",
        json!({
            "type": "object",
            "required": ["query"],
            "properties": {
                "query": {"type": "string"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 20},
            }
        }),
        "skill-search",
        true,
    )
}

pub(crate) fn build_load_skill_tool() -> ToolDefinition {
    builtin_stub(
        "load_skill",
        "Load a declared skill's full Markdown instructions into this conversation's active context.",
        json!({
            "type": "object",
            "required": ["skillId"],
            "properties": {"skillId": {"type": "string", "minLength": 1}}
        }),
        "skill-load",
        true,
    )
}

pub(crate) fn build_conversation_spawn_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_spawn",
        "Spawn a supervised child conversation under an allowed profile.",
        json!({
            "type": "object",
            "required": ["profileId"],
            "additionalProperties": false,
            "properties": {
                "profileId": {"type": "string", "minLength": 1},
                "conversationId": {"type": "string", "minLength": 1},
                "retention": {"type": "string", "enum": ["persistent", "ephemeral"]},
                "initialMessage": {"type": "string"},
                "prompt": {"type": "string", "minLength": 1},
                "remainingDepth": {"type": "integer", "minimum": 0},
                "allowAskUser": {"type": "boolean"},
                "tools": {"type": "array", "items": {"type": "string"}},
                "model": {"type": "string"},
                "instructions": {"type": "string"},
            }
        }),
        "conversation",
        false,
    )
}

pub(crate) fn build_conversation_observe_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_observe",
        "Inspect target conversations immediately (wait=false) or suspend zero-slot waiting for settlement/messages (wait=true).",
        json!({
            "type": "object",
            "properties": {
                "conversationIds": {"type": "array", "items": {"type": "string"}},
                "wait": {"type": "boolean"},
                "timeoutMs": {"type": "integer", "minimum": 1},
            }
        }),
        "conversation",
        true,
    )
}

pub(crate) fn build_conversation_ask_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_ask",
        "Ask a read-only question against another conversation's closed context via sideband without interrupting it.",
        json!({
            "type": "object",
            "required": ["targetId", "question"],
            "properties": {
                "targetId": {"type": "string", "minLength": 1},
                "question": {"type": "string", "minLength": 1},
                "model": {"type": "string"},
                "effort": {"type": "string"},
            }
        }),
        "conversation",
        true,
    )
}

pub(crate) fn build_conversation_send_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_send",
        "Deliver a durable message to another conversation's inbox and optionally auto-wake idle persistent targets.",
        json!({
            "type": "object",
            "required": ["targetId", "content"],
            "properties": {
                "targetId": {"type": "string", "minLength": 1},
                "content": {"type": "string", "minLength": 1},
                "autoWake": {"type": "boolean"},
                "wakeMode": {"type": "string", "enum": ["followUp", "steer"]},
                "artifactRefs": {"type": "array", "items": {"type": "string"}},
            }
        }),
        "conversation",
        false,
    )
}

pub(crate) fn build_conversation_cancel_tool() -> ToolDefinition {
    builtin_stub(
        "conversation_cancel",
        "Cancel a strict descendant conversation and its subtree.",
        json!({
            "type": "object",
            "required": ["targetId"],
            "properties": {"targetId": {"type": "string", "minLength": 1}}
        }),
        "conversation",
        false,
    )
}

// ==================== Pure ToolPool Boundary Helpers (design.md §3.3) ====================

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

fn resolve_group_switch(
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

/// Evaluate the full 3-layer tool pool, 6-state statuses, 4-segment outbound order,
/// `announcedToolPool`, and `toolFingerprints` for one conversation.
#[allow(clippy::too_many_arguments)]
pub(crate) fn evaluate_conversation_tools(
    surface: &EffectiveSurface,
    profile: &ProfileDefinition,
    conv_record: &Value,
    session_overrides: &OverridesLayer,
    memory_overrides: &OverridesLayer,
    journal: &Journal,
    has_compaction_view: bool,
    has_active_bg_task: bool,
) -> AssembledTools {
    let cid = conv_record["conversationId"].as_str().unwrap_or_default();
    let active_binding = &conv_record["activeBinding"];
    let binding_narrow_set: Option<HashSet<&str>> = active_binding
        .get("tools")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect());

    let tool_pool = parse_conversation_tool_pool(conv_record);
    let (is_dynamic, locked_tools_set, core_allowed_set, allowed_groups): (
        bool,
        HashSet<String>,
        HashSet<String>,
        Vec<String>,
    ) = match &tool_pool {
        ConversationToolPool::Locked { tools } => (
            false,
            tools.iter().cloned().collect(),
            HashSet::new(),
            Vec::new(),
        ),
        ConversationToolPool::Dynamic {
            allowed_tools,
            allowed_groups,
        } => {
            let core_src: &[String] = allowed_tools.as_deref().unwrap_or(&profile.tools);
            let grp_src: Vec<String> = allowed_groups
                .clone()
                .unwrap_or_else(|| profile.effective_tool_pool().groups);
            (
                true,
                HashSet::new(),
                core_src.iter().cloned().collect(),
                grp_src,
            )
        }
    };

    let all_registered = surface.all_registered_tools();

    // Track per-group pool membership & enabled state for `tools_changed`.
    let mut pool_group_enabled: BTreeMap<String, bool> = BTreeMap::new();
    for (gid, grp) in surface.tool_groups() {
        let group_in_pool = if is_dynamic {
            match_any_group_pattern(&allowed_groups, gid)
        } else {
            grp.tools.keys().any(|name| locked_tools_set.contains(name))
        };
        if group_in_pool {
            let (grp_on, _, _) = resolve_group_switch(
                gid,
                is_dynamic,
                &allowed_groups,
                surface,
                session_overrides,
                memory_overrides,
            );
            pool_group_enabled.insert(gid.clone(), grp_on);
        }
    }

    // Pass 1: Classify every registered tool's pre-admission status & collect effective deferred pool.
    struct PreEval {
        tdef: ToolDefinition,
        delivery: ToolDelivery,
        pre_status: ToolStatus,
        override_scope: EffectiveOverrideScope,
        in_effective_pool: bool,
    }

    let mut pre_evals: BTreeMap<String, PreEval> = BTreeMap::new();
    let mut effective_deferred_names: HashSet<String> = HashSet::new();
    let mut effective_pool_names: BTreeSet<String> = BTreeSet::new();

    for (name, tdef) in &all_registered {
        let group = tdef.effective_group();
        let in_pool = if is_dynamic {
            if group == DEFAULT_TOOL_GROUP {
                core_allowed_set.contains(name) && surface.core_tools().contains_key(name)
            } else {
                match_any_group_pattern(&allowed_groups, group)
                    && surface.tool_groups().contains_key(group)
            }
        } else {
            locked_tools_set.contains(name)
        };
        let delivery = effective_delivery(tdef, profile, surface);

        if !in_pool {
            pre_evals.insert(
                name.clone(),
                PreEval {
                    tdef: tdef.clone(),
                    delivery,
                    pre_status: ToolStatus::OutsidePool,
                    override_scope: EffectiveOverrideScope::None,
                    in_effective_pool: false,
                },
            );
            continue;
        }

        let (grp_on, grp_disabled_status, grp_scope) = resolve_group_switch(
            group,
            is_dynamic,
            &allowed_groups,
            surface,
            session_overrides,
            memory_overrides,
        );
        if !grp_on {
            // Tool-level `Enabled` NEVER bypasses a closed group! Group key decides `override_scope`.
            pre_evals.insert(
                name.clone(),
                PreEval {
                    tdef: tdef.clone(),
                    delivery,
                    pre_status: grp_disabled_status.unwrap_or(ToolStatus::DisabledByServer),
                    override_scope: grp_scope,
                    in_effective_pool: false,
                },
            );
            continue;
        }

        let (ov_t, t_scope) = if let Some(&s) = memory_overrides.tools.get(name) {
            (Some(s), EffectiveOverrideScope::Memory)
        } else if let Some(&s) = session_overrides.tools.get(name) {
            (Some(s), EffectiveOverrideScope::Session)
        } else {
            (None, EffectiveOverrideScope::None)
        };

        if ov_t == Some(ToolOverrideState::Disabled) {
            pre_evals.insert(
                name.clone(),
                PreEval {
                    tdef: tdef.clone(),
                    delivery,
                    pre_status: ToolStatus::DisabledBySession,
                    override_scope: t_scope,
                    in_effective_pool: false,
                },
            );
            continue;
        }

        // Group key takes precedence over tool key for deciding `override_scope`.
        let deciding_scope = if grp_scope != EffectiveOverrideScope::None {
            grp_scope
        } else {
            t_scope
        };

        if let Some(ref narrow) = binding_narrow_set
            && !narrow.contains(name.as_str())
        {
            pre_evals.insert(
                name.clone(),
                PreEval {
                    tdef: tdef.clone(),
                    delivery,
                    pre_status: ToolStatus::NarrowedByBinding,
                    override_scope: deciding_scope,
                    in_effective_pool: false,
                },
            );
            continue;
        }

        effective_pool_names.insert(name.clone());
        let pre_status = if delivery == ToolDelivery::Deferred {
            effective_deferred_names.insert(name.clone());
            ToolStatus::Deferred
        } else {
            ToolStatus::Active
        };

        pre_evals.insert(
            name.clone(),
            PreEval {
                tdef: tdef.clone(),
                delivery,
                pre_status,
                override_scope: deciding_scope,
                in_effective_pool: true,
            },
        );
    }

    // Pass 2: Pure Journal physical commit_seq derivation of admitted deferred tools!
    let admitted_order = derive_admitted_deferred_order(journal, cid, &effective_deferred_names);
    let admitted_set: HashSet<&str> = admitted_order.iter().map(String::as_str).collect();

    // Build deterministic effective_deferred_pool list (Profile.tools order for core, then (group, name) ASCII).
    let mut effective_deferred_pool: Vec<ToolDefinition> = Vec::new();
    let mut def_seen = HashSet::new();
    for name in &profile.tools {
        if effective_deferred_names.contains(name)
            && let Some(pe) = pre_evals.get(name)
            && def_seen.insert(name.clone())
        {
            effective_deferred_pool.push(pe.tdef.clone());
        }
    }
    let mut remaining_deferred: Vec<(&str, &str, &ToolDefinition)> = pre_evals
        .values()
        .filter(|pe| {
            pe.in_effective_pool
                && pe.delivery == ToolDelivery::Deferred
                && !def_seen.contains(&pe.tdef.name)
        })
        .map(|pe| (pe.tdef.effective_group(), pe.tdef.name.as_str(), &pe.tdef))
        .collect();
    remaining_deferred.sort_by(|a, b| a.0.cmp(b.0).then_with(|| a.1.cmp(b.1)));
    for (_, _, tdef) in remaining_deferred {
        effective_deferred_pool.push(tdef.clone());
    }

    // Build Segments 1, 3, and 4 for active domain tools.
    // Segment 1: Eager static core tools in `Profile.tools` declaration order
    // (plus any locked-only core tools not in profile.tools in sorted order as defensive fallback).
    let mut seg1_eager_core: Vec<ToolDefinition> = Vec::new();
    let mut seg1_seen: HashSet<String> = HashSet::new();
    for name in &profile.tools {
        if let Some(pe) = pre_evals.get(name)
            && pe.in_effective_pool
            && pe.tdef.effective_group() == DEFAULT_TOOL_GROUP
            && pe.delivery == ToolDelivery::Eager
            && seg1_seen.insert(name.clone())
        {
            seg1_eager_core.push(pe.tdef.clone());
        }
    }
    for (name, pe) in &pre_evals {
        if pe.in_effective_pool
            && pe.tdef.effective_group() == DEFAULT_TOOL_GROUP
            && pe.delivery == ToolDelivery::Eager
            && seg1_seen.insert(name.clone())
        {
            seg1_eager_core.push(pe.tdef.clone());
        }
    }

    // Segment 3: Eager dynamic group tools in `(group, name)` ASCII order.
    let mut seg3_pairs: Vec<(&str, &str, ToolDefinition)> = pre_evals
        .values()
        .filter(|pe| {
            pe.in_effective_pool
                && pe.tdef.effective_group() != DEFAULT_TOOL_GROUP
                && pe.delivery == ToolDelivery::Eager
        })
        .map(|pe| {
            (
                pe.tdef.effective_group(),
                pe.tdef.name.as_str(),
                pe.tdef.clone(),
            )
        })
        .collect();
    seg3_pairs.sort_by(|a, b| a.0.cmp(b.0).then_with(|| a.1.cmp(b.1)));
    let seg3_eager_dynamic: Vec<ToolDefinition> =
        seg3_pairs.into_iter().map(|(_, _, t)| t).collect();

    // Segment 4: Admitted deferred tools (static + dynamic) strictly in Journal commit_seq order!
    let mut seg4_admitted_deferred: Vec<ToolDefinition> = Vec::with_capacity(admitted_order.len());
    for name in &admitted_order {
        if let Some(pe) = pre_evals.get(name) {
            seg4_admitted_deferred.push(pe.tdef.clone());
        }
    }

    let mut active_domain_by_name: BTreeMap<String, ToolDefinition> = BTreeMap::new();
    let mut tool_fingerprints: BTreeMap<String, String> = BTreeMap::new();
    for tdef in seg1_eager_core
        .iter()
        .chain(seg3_eager_dynamic.iter())
        .chain(seg4_admitted_deferred.iter())
    {
        active_domain_by_name.insert(tdef.name.clone(), tdef.clone());
        tool_fingerprints.insert(tdef.name.clone(), tool_fingerprint(tdef));
    }

    // Segment 2: Built-in system tools in fixed constant order.
    let mut seg2_builtins: Vec<ToolDefinition> = Vec::new();

    let has_submit_output = match &profile.completion {
        CompletionPolicy::Strict { output_schema, .. }
        | CompletionPolicy::Collaborative { output_schema, .. } => {
            seg2_builtins.push(build_submit_turn_output_tool(output_schema.clone()));
            true
        }
        CompletionPolicy::Open => false,
    };

    let rem_depth = conv_record["remainingDepth"].as_u64().unwrap_or(0);
    let (can_spawn, can_comm) = match &profile.delegation {
        Some(deleg) => {
            let spawn = rem_depth > 0
                && deleg.max_active_children > 0
                && !deleg.allowed_profiles.is_empty();
            let comm = deleg.allow_communication == Some(true) || spawn;
            (spawn, comm)
        }
        None => (false, false),
    };

    let discovery_always = profile.effective_tool_pool().discovery == ToolDiscoveryMode::Always;
    let has_search_tools = discovery_always || !effective_deferred_pool.is_empty();

    // `read_artifact` mounted whenever domain tools, deferred tools, `search_tools`, or cross-conv comm exist.
    // Including `has_search_tools` guarantees byte-identical prefix stability under `discovery: Always`!
    if !active_domain_by_name.is_empty()
        || !effective_deferred_pool.is_empty()
        || has_search_tools
        || can_comm
    {
        seg2_builtins.push(build_read_artifact_tool());
    }

    if has_compaction_view {
        seg2_builtins.push(build_recall_context_tool());
    }

    if has_search_tools {
        seg2_builtins.push(build_search_tools_tool());
    }

    if let Some(ref k) = profile.knowledge {
        if k.discoverable_skills.is_some() {
            seg2_builtins.push(build_search_skills_tool());
        }
        if !k.on_demand_skills.is_empty() || k.discoverable_skills.is_some() {
            seg2_builtins.push(build_load_skill_tool());
        }
    }

    if can_spawn {
        seg2_builtins.push(build_conversation_spawn_tool());
        seg2_builtins.push(build_conversation_cancel_tool());
    }
    if can_comm {
        seg2_builtins.push(build_conversation_observe_tool());
        seg2_builtins.push(build_conversation_ask_tool());
        seg2_builtins.push(build_conversation_send_tool());
    }

    // `background_task` stays mounted whenever profile.background is set, any active domain tool has
    // background config, OR an active background task exists for this conversation!
    let has_bg_domain_tool = active_domain_by_name
        .values()
        .any(|t| t.background.is_some());
    if profile.background.is_some() || has_bg_domain_tool || has_active_bg_task {
        seg2_builtins.push(build_background_task_tool());
    }

    let has_ask_user = active_binding["allowAskUser"].as_bool() == Some(true);
    if has_ask_user {
        seg2_builtins.push(build_ask_user_tool());
    }

    if profile.task_board.is_some() {
        seg2_builtins.push(build_task_board_tool());
    }

    // Assemble final 4-segment outbound `tools` array!
    let mut all_defs = Vec::with_capacity(
        seg1_eager_core.len()
            + seg2_builtins.len()
            + seg3_eager_dynamic.len()
            + seg4_admitted_deferred.len(),
    );
    all_defs.extend(seg1_eager_core);
    all_defs.extend(seg2_builtins.iter().cloned());
    all_defs.extend(seg3_eager_dynamic);
    all_defs.extend(seg4_admitted_deferred);

    let by_name: BTreeMap<String, ToolDefinition> = all_defs
        .iter()
        .map(|t| (t.name.clone(), t.clone()))
        .collect();
    let wire_tools: Vec<Value> = all_defs
        .iter()
        .map(|t| {
            json!({
                "name": t.name,
                "description": t.description,
                "parameters": project_scheduling_schema(&t.parameters),
            })
        })
        .collect();

    // Build `AnnouncedToolPool` over all effective-pool registered tools (active + deferred).
    let mut announced_standalone: BTreeSet<String> = BTreeSet::new();
    let mut announced_groups_map: BTreeMap<String, (String, BTreeSet<String>)> = BTreeMap::new();
    for (name, pe) in &pre_evals {
        if !pe.in_effective_pool {
            continue;
        }
        let grp = pe.tdef.effective_group();
        if grp == DEFAULT_TOOL_GROUP {
            announced_standalone.insert(name.clone());
        } else {
            let gkind = surface
                .tool_groups()
                .get(grp)
                .map(|g| g.kind.clone())
                .unwrap_or_else(|| pe.tdef.effective_kind().to_owned());
            announced_groups_map
                .entry(grp.to_owned())
                .or_insert_with(|| (gkind, BTreeSet::new()))
                .1
                .insert(name.clone());
        }
    }
    let announced_tool_pool = AnnouncedToolPool {
        standalone: announced_standalone.into_iter().collect(),
        groups: announced_groups_map
            .into_iter()
            .map(|(gid, (kind, set))| {
                (
                    gid,
                    AnnouncedToolGroup {
                        kind,
                        tools: set.into_iter().collect(),
                    },
                )
            })
            .collect(),
    };

    // Build `SessionToolEntry` list: mounted system tools + all registered tools.
    let mut session_entries: Vec<SessionToolEntry> =
        Vec::with_capacity(seg2_builtins.len() + pre_evals.len());
    for sys_t in &seg2_builtins {
        session_entries.push(SessionToolEntry {
            name: sys_t.name.clone(),
            owner: ToolOwner::System,
            kind: "system".to_owned(),
            group: "system".to_owned(),
            delivery: ToolDelivery::Eager,
            status: ToolStatus::Active,
            override_scope: EffectiveOverrideScope::None,
            admitted: false,
            description: sys_t.description.clone(),
            fingerprint: tool_fingerprint(sys_t),
        });
    }
    for (name, pe) in &pre_evals {
        let is_admitted = pe.delivery == ToolDelivery::Deferred && admitted_set.contains(name.as_str());
        let final_status = if pe.pre_status == ToolStatus::Deferred && is_admitted {
            ToolStatus::Active
        } else {
            pe.pre_status
        };
        session_entries.push(SessionToolEntry {
            name: name.clone(),
            owner: ToolOwner::Registered,
            kind: pe.tdef.effective_kind().to_owned(),
            group: pe.tdef.effective_group().to_owned(),
            delivery: pe.delivery,
            status: final_status,
            override_scope: pe.override_scope,
            admitted: is_admitted,
            description: pe.tdef.description.clone(),
            fingerprint: tool_fingerprint(&pe.tdef),
        });
    }

    let scheduling_limit = profile
        .tool_scheduling
        .as_ref()
        .map(|s| s.max_concurrent_tools.unwrap_or(8));

    AssembledTools {
        tools: all_defs,
        by_name,
        wire_tools,
        effective_deferred_pool,
        effective_pool_names,
        active_domain_by_name,
        announced_tool_pool,
        tool_fingerprints,
        pool_group_enabled,
        session_entries,
        has_submit_output,
        has_search_tools,
        can_spawn,
        can_comm,
        has_ask_user,
        scheduling_limit,
    }
}

/// Filter `SessionToolEntry` list according to optional [`ToolListFilter`].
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
