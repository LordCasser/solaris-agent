//! Runtime tool registry: assembles built-in system tools alongside 3-layer ToolPool
//! evaluation into the 4-segment outbound `tools` array and 6-status `SessionToolEntry` views.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use serde_json::{Value, json};

use crate::definitions::{
    CompletionPolicy, DEFAULT_TOOL_GROUP, ProfileDefinition, ToolDefinition, ToolDelivery,
    ToolDiscoveryMode, ToolOwner, ToolStatus, tool_fingerprint,
};
use crate::records::conversation::ConversationToolPool;
use crate::runtime::tools::builtin_catalog::{
    build_ask_user_tool, build_background_task_tool, build_conversation_ask_tool,
    build_conversation_cancel_tool, build_conversation_terminate_tool,
    build_conversation_configure_tool, build_conversation_delegate_tool,
    build_conversation_observe_tool, build_conversation_send_tool, build_conversation_spawn_tool,
    build_load_skill_tool, build_read_artifact_tool, build_recall_context_tool,
    build_search_skills_tool, build_search_tools_tool, build_task_board_tool,
};
use crate::runtime::tools::evidence::conversation_has_artifact_access_sources;
use crate::runtime::tools::submit_turn_output::build_submit_turn_output_tool;
use crate::storage::Journal;
use crate::surface::skills::evaluate_skill_disclosure;
use crate::surface::snapshot::EffectiveSurface;
pub(crate) use crate::surface::tool_pool::{
    AnnouncedToolGroup, AnnouncedToolPool, AssembledTools, ConversationToolsSnapshot,
    EffectiveOverrideScope, OverridesLayer, SessionToolEntry, ToolOverrideState, child_cap_tools,
    compute_tools_changed_event, conversation_pool_boundary_tools, effective_delivery,
    filter_session_tool_entries, match_any_group_pattern, parent_group_patterns,
    parent_static_boundary, parse_conversation_tool_pool, resolve_group_switch,
};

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
    let admitted_order = journal.derive_admitted_deferred_order(cid, &effective_deferred_names);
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
    // Pure in-memory O(N_convs) zero-pread check over active branch `conversation:*` records
    // (including `closed` children so mounting is monotonic sticky and preserves KV cache!).
    let has_any_descendants = journal.working_set().iter().any(|(k, v)| {
        k.starts_with(crate::records::conversation::CONVERSATION_PREFIX)
            && v.is_object()
            && v["parentId"].as_str() == Some(cid)
    });
    let (can_spawn, can_configure, can_manage_children, can_comm) = match &profile.delegation {
        Some(deleg) => {
            let spawn = rem_depth > 0
                && deleg.max_open_children > 0
                && !deleg.allowed_profiles.is_empty();
            let manage = spawn || has_any_descendants;
            let configure = deleg.allow_configure == Some(true) && manage;
            let comm = deleg.allow_communication == Some(true) || manage;
            (spawn, configure, manage, comm)
        }
        None => (false, false, false, false),
    };

    let discovery_always = profile.effective_tool_pool().discovery == ToolDiscoveryMode::Always;
    let has_search_tools = discovery_always || !effective_deferred_pool.is_empty();

    let loaded_skill_ids: Vec<String> = active_binding["loadedSkills"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();
    let skill_disc = evaluate_skill_disclosure(Some(profile), &loaded_skill_ids, surface.skills());
    let (has_inbox_artifacts, has_own_persisted_artifacts) =
        conversation_has_artifact_access_sources(journal, cid);

    // Unified `read_artifact` mount predicate across all artifact producers and handoff consumers.
    if !active_domain_by_name.is_empty()
        || !effective_deferred_pool.is_empty()
        || has_search_tools
        || can_comm
        || skill_disc.mount_load_skill
        || has_compaction_view
        || has_inbox_artifacts
        || has_own_persisted_artifacts
    {
        seg2_builtins.push(build_read_artifact_tool());
    }

    if has_compaction_view {
        seg2_builtins.push(build_recall_context_tool());
    }

    if has_search_tools {
        seg2_builtins.push(build_search_tools_tool());
    }

    if skill_disc.mount_search_skills {
        seg2_builtins.push(build_search_skills_tool());
    }
    if skill_disc.mount_load_skill {
        seg2_builtins.push(build_load_skill_tool());
    }

    if can_spawn {
        seg2_builtins.push(build_conversation_spawn_tool());
    }
    if can_configure {
        seg2_builtins.push(build_conversation_configure_tool());
    }
    if can_manage_children {
        seg2_builtins.push(build_conversation_cancel_tool());
        seg2_builtins.push(build_conversation_terminate_tool());
    }
    if can_comm {
        seg2_builtins.push(build_conversation_observe_tool());
        seg2_builtins.push(build_conversation_ask_tool());
        seg2_builtins.push(build_conversation_delegate_tool());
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
                "parameters": t.parameters.clone(),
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
        has_recall_context: has_compaction_view,
        has_search_tools,
        can_spawn,
        can_configure,
        can_manage_children,
        can_comm,
        has_ask_user,
        scheduling_limit,
    }
}

