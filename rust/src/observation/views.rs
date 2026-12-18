//! Read-only tool facts, tool value, activity, response, context budget, context, and session views.

use std::collections::BTreeMap;
use std::path::Path;

use serde_json::{Value, json};

use crate::definitions::ProfileDefinition;
use crate::definitions::provider::model_binding_hash;
use crate::runtime::context::messages::{assemble_system_prompt, build_model_messages_for_model};
use crate::runtime::context::units::{build_logical_units, serialize_unit_ranges};
use crate::runtime::context::request::{
    append_layer7_notices, build_layer7_notices, build_wire_payload,
};
use crate::runtime::context::selection::{
    effective_binding_values, lookup_catalog_model, resolve_context_budget,
};
use crate::surface::skills::{evaluate_skill_disclosure, load_active_skills};
use crate::runtime::tools::image_artifact::model_supports_image;
use crate::runtime::tools::registry::evaluate_conversation_tools;
use crate::errors::{Error, Result};
use crate::llm::estimate::estimate_input_tokens;
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, foreground_conversation_id_from_meta,
    load_compaction_view, load_conversation_turns,
};
use crate::records::interaction::load_interactions;
use crate::records::task_board::load_task_board;
use crate::records::timeline::checked_timeline;
use crate::surface::{
    BindingFallbackPhase, BindingFallbackPolicy, EffectiveSurface, OverridesLayer,
    resolve_binding_with_fallback,
};
use crate::storage::Journal;

pub(crate) fn project_session_view(
    journal: &Journal,
    implementation_info: Value,
    session_id: &str,
) -> Result<Value> {
    let records = journal.working_set();
    let meta = records.get(SESSION_META_KEY).unwrap_or(&Value::Null);
    let summary = journal.compute_summary();
    let tl = checked_timeline(records)?;
    let branch = tl
        .current
        .as_ref()
        .map(|c| json!({"branchId": c.branch_id, "head": c.head}))
        .unwrap_or(Value::Null);

    let mut convs = Vec::new();
    for (k, val) in records {
        if !k.starts_with(CONVERSATION_PREFIX) || !val.is_object() {
            continue;
        }
        let mut item = json!({
            "conversationId": val["conversationId"],
            "parentId": val["parentId"],
            "depth": val["depth"],
            "remainingDepth": val["remainingDepth"],
            "profileKey": val["profileKey"],
            "retention": val["retention"],
            "lifecycle": val["lifecycle"],
            "messageCount": val["messageCount"],
        });
        if let Some(pr) = val.get("pauseReason").filter(|v| !v.is_null()) {
            item["pauseReason"] = pr.clone();
        }
        if let Some(pn) = val.get("pauseNote").filter(|v| !v.is_null()) {
            item["pauseNote"] = pn.clone();
        }
        if let Some(meta) = val.get("metadata").filter(|v| v.is_object()) {
            item["metadata"] = meta.clone();
        }
        convs.push(item);
    }

    let pending_interactions = load_interactions(records, None, Some("pending"));
    let mut out = json!({
        "sessionId": session_id,
        "rootProfileId": meta["rootProfileId"],
        "foregroundConversationId": foreground_conversation_id_from_meta(meta),
        "branch": branch,
        "conversations": convs,
        "pendingInteractionCount": pending_interactions.len(),
        "implementation": implementation_info,
        "updatedAt": summary.updated_at,
    });
    if let Some(m) = meta.get("metadata").filter(|v| v.is_object()) {
        out["metadata"] = m.clone();
    }
    Ok(out)
}

pub(crate) fn project_conversation_activity(
    records: &BTreeMap<String, Value>,
    conversation_id: &str,
    live_phase: Option<&str>,
    profiles: Option<&BTreeMap<String, ProfileDefinition>>,
) -> Value {
    let conv = records
        .get(&format!("{CONVERSATION_PREFIX}{conversation_id}"))
        .unwrap_or(&Value::Null);
    let turns = load_conversation_turns(records, conversation_id);
    let active_turn = turns
        .iter()
        .rev()
        .find(|t| t["status"].as_str() == Some("running"));
    let pending = load_interactions(records, Some(conversation_id), Some("pending"));
    let lifecycle = conv["lifecycle"].as_str().unwrap_or("idle");
    let phase = if lifecycle == "closed" {
        "Closed"
    } else {
        live_phase.unwrap_or(match lifecycle {
            "idle" => "Idle",
            _ => "Paused",
        })
    };
    let board = load_task_board(records, conversation_id);
    let prof = profiles.and_then(|pm| {
        conv["profileKey"]
            .as_str()
            .and_then(|pk| pm.get(pk))
    });
    let (eff_model, eff_effort, _) = effective_binding_values(conv, prof);
    let mut out = json!({
        "conversationId": conversation_id,
        "lifecycle": lifecycle,
        "phase": phase,
        "model": eff_model,
        "activeTurnId": active_turn.and_then(|t| t["turnId"].as_str()),
        "activeHeadline": board.as_ref().map(|b| b["activeHeadline"].clone()).unwrap_or(Value::Null),
        "pendingInteractions": pending.iter().filter_map(|p| p["interactionId"].as_str()).collect::<Vec<_>>(),
    });
    if let Some(eff) = eff_effort {
        out["effort"] = json!(eff);
    }
    if let Some(ref b) = board {
        out["taskBoard"] = b["summary"].clone();
    }
    if let Some(pr) = conv.get("pauseReason").filter(|v| !v.is_null()) {
        out["pauseReason"] = pr.clone();
    }
    if let Some(pn) = conv.get("pauseNote").filter(|v| !v.is_null()) {
        out["pauseNote"] = pn.clone();
    }
    out
}

pub(crate) fn project_watch_snapshot(
    records: &BTreeMap<String, Value>,
    session_id: &str,
    commit_seq: u64,
    conversation_id: Option<&str>,
    profiles: Option<&BTreeMap<String, ProfileDefinition>>,
    phase_lookup: impl Fn(&str) -> Option<String>,
) -> Value {
    let meta = records.get(SESSION_META_KEY).unwrap_or(&Value::Null);
    let fg = foreground_conversation_id_from_meta(meta);

    if let Some(cid) = conversation_id {
        let phase = phase_lookup(cid);
        let act = project_conversation_activity(records, cid, phase.as_deref(), profiles);
        let mut out = json!({
            "type": "snapshot",
            "sessionId": session_id,
            "conversationId": cid,
            "commitSeq": commit_seq,
            "foregroundConversationId": fg,
            "lifecycle": act["lifecycle"],
            "phase": act["phase"],
            "model": act["model"],
            "activeTurnId": act["activeTurnId"],
            "activeHeadline": act["activeHeadline"],
            "pendingInteractions": act["pendingInteractions"],
            "conversations": [act],
        });
        if let Some(eff) = out["conversations"][0].get("effort").cloned() {
            out["effort"] = eff;
        }
        if let Some(tb) = out["conversations"][0].get("taskBoard").cloned() {
            out["taskBoard"] = tb;
        }
        if let Some(pr) = out["conversations"][0].get("pauseReason").cloned() {
            out["pauseReason"] = pr;
        }
        if let Some(pn) = out["conversations"][0].get("pauseNote").cloned() {
            out["pauseNote"] = pn;
        }
        return out;
    }

    let mut convs = Vec::new();
    for (k, val) in records {
        if !k.starts_with(CONVERSATION_PREFIX) || !val.is_object() {
            continue;
        }
        let cid = val["conversationId"].as_str().unwrap_or_default();
        let phase = phase_lookup(cid);
        convs.push(project_conversation_activity(
            records,
            cid,
            phase.as_deref(),
            profiles,
        ));
    }
    let pending = load_interactions(records, None, Some("pending"));
    json!({
        "type": "snapshot",
        "sessionId": session_id,
        "commitSeq": commit_seq,
        "foregroundConversationId": fg,
        "conversations": convs,
        "pendingInteractionCount": pending.len(),
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn project_context_budget(
    journal: &mut Journal,
    session_id: &str,
    conversation_id: &str,
    surface: &EffectiveSurface,
    binding_fallback: &BindingFallbackPolicy,
    session_overrides: &OverridesLayer,
    memory_overrides: &OverridesLayer,
    has_active_bg_task: bool,
    artifacts_dir: &Path,
) -> Result<Value> {
    let (conv, comp) = {
        let ws = journal.working_set();
        let conv = ws
            .get(&format!("{CONVERSATION_PREFIX}{conversation_id}"))
            .filter(|v| v.is_object())
            .cloned()
            .ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": conversation_id}))
            })?;
        let comp = load_compaction_view(ws, conversation_id);
        (conv, comp)
    };
    let profile_key = conv["profileKey"].as_str().unwrap_or_default();
    let profile = surface.profiles().get(profile_key).ok_or_else(|| {
        Error::new("profile-not-found", 404).with_details(json!({"profileId": profile_key}))
    })?;
    let active_binding = &conv["activeBinding"];
    let resolved = resolve_binding_with_fallback(
        &surface.core,
        binding_fallback,
        BindingFallbackPhase::Execution,
        session_id,
        conversation_id,
        profile,
        active_binding,
    )?;
    let model_key = resolved.model.as_str();
    let (raw_provider, model_entry) = lookup_catalog_model(surface.providers(), model_key)?;
    let active_binding_hash = model_binding_hash(model_key, raw_provider, model_entry);
    let resolved_max_out = resolved.effective_max_output_tokens;
    let effort: Option<&str> = resolved.effort.as_deref();

    let budget = resolve_context_budget(profile, model_entry, resolved_max_out);
    let has_compact = comp
        .as_ref()
        .and_then(|v| v["entries"].as_array())
        .is_some_and(|arr| arr.iter().any(|e| e["kind"].as_str() == Some("compact")));
    let assembled = evaluate_conversation_tools(
        surface,
        profile,
        &conv,
        session_overrides,
        memory_overrides,
        journal,
        has_compact,
        has_active_bg_task,
    );
    let spine_max_bytes = profile.effective_recall_spine_max_bytes();
    let raw_msgs = if comp.is_some() && spine_max_bytes > 0 {
        journal.load_conversation_messages(conversation_id)?
    } else {
        journal.load_conversation_active_window_messages(conversation_id, comp.as_ref())?
    };
    let loaded_ids: Vec<String> = active_binding["loadedSkills"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();
    let loaded_skills = load_active_skills(&loaded_ids, Some(profile), surface.skills());
    let skill_disc = evaluate_skill_disclosure(Some(profile), &loaded_ids, surface.skills());
    let sys_prompt = assemble_system_prompt(
        profile,
        surface.workspace_instructions(),
        active_binding,
        &assembled,
        &loaded_skills,
        skill_disc.catalog_text.as_deref(),
    );
    let staged_events = conv["stagedEvents"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let mut wire_msgs = build_model_messages_for_model(
        &sys_prompt,
        &raw_msgs,
        comp.as_ref(),
        &staged_events,
        &[],
        Some(artifacts_dir),
        model_supports_image(model_entry),
        Some(model_key),
        Some(&active_binding_hash),
        spine_max_bytes,
    )?;
    // Single shared Layer 7 notice projection (`[task_board_notice, tool_changes_notice]`).
    let layer7_notices = build_layer7_notices(
        journal,
        conversation_id,
        profile,
        comp.as_ref(),
        &assembled.announced_tool_pool,
        assembled.has_search_tools,
    )?;
    append_layer7_notices(&mut wire_msgs, &layer7_notices);
    let payload = build_wire_payload(
        model_entry,
        wire_msgs,
        if assembled.wire_tools.is_empty() {
            None
        } else {
            Some(assembled.wire_tools)
        },
        resolved_max_out,
        effort,
        None,
        None,
        Some(model_key),
        Some(&active_binding_hash),
    );
    let eff_provider_type = model_entry
        .get("type")
        .and_then(Value::as_str)
        .or_else(|| raw_provider.get("type").and_then(Value::as_str));
    let raw_estimated = estimate_input_tokens(&payload, eff_provider_type) as u64;
    let cal_ratio = crate::runtime::context::selection::resolve_input_token_calibration_ratio(
        journal,
        conversation_id,
        model_key,
        Some(&active_binding_hash),
        comp.as_ref(),
    );
    let estimated = if cal_ratio > 1.0 {
        ((raw_estimated as f64) * cal_ratio).ceil() as i64
    } else {
        raw_estimated as i64
    };
    let avail = budget.available_input_tokens as i64;
    let remaining = avail - estimated;
    let ratio = (estimated as f64) / (budget.available_input_tokens.max(1) as f64);

    Ok(json!({
        "model": model_key,
        "contextTokens": budget.context_tokens,
        "estimatedInputTokens": estimated,
        "reservedOutputTokens": budget.max_output_tokens,
        "headroomTokens": budget.headroom_tokens,
        "availableInputBudget": budget.available_input_tokens,
        "availableInputTokens": budget.available_input_tokens,
        "remainingInputTokens": remaining,
        "ratio": ratio,
        "softTriggerTokens": budget.soft_trigger_tokens,
        "blockingTriggerTokens": budget.blocking_trigger_tokens,
    }))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn project_conversation_context_full(
    journal: &mut Journal,
    session_id: &str,
    conversation_id: &str,
    surface: &EffectiveSurface,
    binding_fallback: &BindingFallbackPolicy,
    session_overrides: &OverridesLayer,
    memory_overrides: &OverridesLayer,
    has_active_bg_task: bool,
    artifacts_dir: &Path,
) -> Result<Value> {
    let budget = project_context_budget(
        journal,
        session_id,
        conversation_id,
        surface,
        binding_fallback,
        session_overrides,
        memory_overrides,
        has_active_bg_task,
        artifacts_dir,
    )?;
    let commit_seq = journal.seq();
    let comp = load_compaction_view(journal.working_set(), conversation_id);
    let spine_max_bytes = journal
        .working_set()
        .get(&crate::records::conversation::conversation_key(conversation_id))
        .and_then(|c| c["profileKey"].as_str())
        .and_then(|pk| surface.profiles().get(pk))
        .map_or(
            crate::definitions::DEFAULT_RECALL_SPINE_MAX_BYTES,
            crate::definitions::ProfileDefinition::effective_recall_spine_max_bytes,
        );
    let msgs = if comp.is_some() && spine_max_bytes > 0 {
        journal.load_conversation_messages(conversation_id)?
    } else {
        journal.load_conversation_active_window_messages(conversation_id, comp.as_ref())?
    };
    let total_msg_count = journal.active_conversation_message_count(conversation_id);
    let (units, _, _) = build_logical_units(&msgs, comp.as_ref(), spine_max_bytes);
    let closed_units: Vec<Value> = units
        .into_iter()
        .map(|u| {
            let mut item = json!({
                "unitId": u.unit_id,
                "kind": u.kind,
                "startMsgIndex": u.start_msg_index,
                "endMsgIndex": u.end_msg_index,
                "unitRanges": serialize_unit_ranges(&u.leaf_ranges),
            });
            if let Some(sid) = u.summary_id {
                item["summaryId"] = json!(sid);
            }
            if let Some(su) = u.start_unit_id {
                item["startUnitId"] = json!(su);
            }
            if let Some(eu) = u.end_unit_id {
                item["endUnitId"] = json!(eu);
            }
            if let Some(sum) = u.summary {
                item["summary"] = json!(sum);
            }
            if !u.summary_ranges.is_empty() {
                item["summaryRanges"] = serialize_unit_ranges(&u.summary_ranges);
            }
            if !u.preserved_refs.is_empty() {
                item["preservedRefs"] = json!(u.preserved_refs);
            }
            item
        })
        .collect();

    Ok(json!({
        "conversationId": conversation_id,
        "commitSeq": commit_seq,
        "messageCount": total_msg_count,
        "budget": budget,
        "compaction": comp,
        "activeCompactionView": comp,
        "closedUnits": closed_units,
    }))
}
