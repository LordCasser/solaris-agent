//! Read-only tool facts, tool value, activity, response, context budget, context, and session views.

use std::collections::BTreeMap;
use std::path::Path;

use serde_json::{Value, json};

use crate::runtime::context::messages::{assemble_system_prompt, build_model_messages_for_model};
use crate::runtime::context::units::build_logical_units;
use crate::runtime::context::request::{
    append_layer7_notices, build_layer7_notices, build_wire_payload,
};
use crate::runtime::context::selection::{lookup_catalog_model, resolve_context_budget};
use crate::surface::skills::{
    LoadedSkillSnapshot, evaluate_skill_disclosure, load_active_skills,
};
use crate::runtime::tools::evidence::load_evidence_value;
use crate::runtime::tools::image_artifact::model_supports_image;
use crate::runtime::tools::registry::evaluate_conversation_tools;
use crate::errors::{Error, Result};
use crate::llm::chat_completions::estimate_input_tokens;
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, load_compaction_view, load_conversation_messages,
    load_conversation_turns,
};
use crate::records::interaction::load_interactions;
use crate::records::task_board::load_task_board;
use crate::records::timeline::checked_timeline;
use crate::surface::{EffectiveSurface, OverridesLayer};
use crate::storage::Journal;

pub(crate) fn project_tool_facts(
    records: &BTreeMap<String, Value>,
    order: &[String],
    conversation_id: Option<&str>,
    turn_id: Option<&str>,
    limit: Option<usize>,
    cursor: usize,
) -> Vec<Value> {
    let mut items = Vec::new();
    for key in order {
        if !key.starts_with("call:") {
            continue;
        }
        let Some(val) = records.get(key).filter(|v| v.is_object()) else {
            continue;
        };
        if let Some(cid) = conversation_id
            && val["conversationId"].as_str() != Some(cid)
        {
            continue;
        }
        if let Some(tid) = turn_id
            && val["turnId"].as_str() != Some(tid)
        {
            continue;
        }
        let mut fact = json!({
            "callRef": val["callRef"],
            "conversationId": val["conversationId"],
            "name": val["name"],
            "status": val["status"],
            "turnId": val["turnId"],
            "requestId": val["requestId"],
            "dispatchStarted": val["dispatchStarted"].as_bool().unwrap_or(false),
        });
        if let Some(iid) = val.get("interactionId") {
            fact["interactionId"] = iid.clone();
        }
        if let Some(err) = val.get("error") {
            fact["error"] = err.clone();
        }
        if let Some(eu) = val.get("effectUncertain") {
            fact["effectUncertain"] = eu.clone();
        }
        if let Some(ev) = val.get("evidence").and_then(Value::as_object) {
            if let Some(bytes) = ev.get("bytes") {
                fact["evidenceBytes"] = bytes.clone();
            }
            if let Some(aref) = ev.get("artifactRef") {
                fact["artifactRef"] = aref.clone();
            }
        }
        if let Some(cont) = val.get("continuation").filter(|v| v.is_object()) {
            fact["continuation"] = cont.clone();
            if fact.get("artifactRef").is_none()
                && let Some(p1) = cont.get("p1")
            {
                fact["artifactRef"] = p1.clone();
            }
        }
        items.push(fact);
    }
    let sliced = if cursor < items.len() {
        &items[cursor..]
    } else {
        &[]
    };
    match limit {
        Some(lim) => sliced.iter().take(lim).cloned().collect(),
        None => sliced.to_vec(),
    }
}

pub(crate) fn project_tool_value(
    records: &BTreeMap<String, Value>,
    artifacts_dir: &Path,
    call_ref: &str,
) -> Result<Option<Value>> {
    let Some(raw) = records.get(&format!("call:{call_ref}")).filter(|v| v.is_object()) else {
        return Ok(None);
    };
    load_evidence_value(&raw["evidence"], artifacts_dir)
}

pub(crate) fn project_session_view(
    records: &BTreeMap<String, Value>,
    implementation_info: Value,
    session_id: &str,
) -> Result<Value> {
    let meta = records.get(SESSION_META_KEY).unwrap_or(&Value::Null);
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
    Ok(json!({
        "sessionId": session_id,
        "rootProfileId": meta["rootProfileId"],
        "foregroundConversationId": meta["foregroundConversationId"].as_str().unwrap_or("main"),
        "branch": branch,
        "conversations": convs,
        "pendingInteractionCount": pending_interactions.len(),
        "implementation": implementation_info,
    }))
}

pub(crate) fn project_conversation_activity(
    records: &BTreeMap<String, Value>,
    conversation_id: &str,
    live_phase: Option<&str>,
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
    let mut out = json!({
        "conversationId": conversation_id,
        "lifecycle": lifecycle,
        "phase": phase,
        "activeTurnId": active_turn.and_then(|t| t["turnId"].as_str()),
        "activeHeadline": board.as_ref().map(|b| b["activeHeadline"].clone()).unwrap_or(Value::Null),
        "pendingInteractions": pending.iter().filter_map(|p| p["interactionId"].as_str()).collect::<Vec<_>>(),
    });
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
    phase_lookup: impl Fn(&str) -> Option<String>,
) -> Value {
    let meta = records.get(SESSION_META_KEY).unwrap_or(&Value::Null);
    let fg = meta["foregroundConversationId"].as_str().unwrap_or("main");

    if let Some(cid) = conversation_id {
        let phase = phase_lookup(cid);
        let act = project_conversation_activity(records, cid, phase.as_deref());
        let mut out = json!({
            "type": "snapshot",
            "sessionId": session_id,
            "conversationId": cid,
            "commitSeq": commit_seq,
            "foregroundConversationId": fg,
            "lifecycle": act["lifecycle"],
            "phase": act["phase"],
            "activeTurnId": act["activeTurnId"],
            "activeHeadline": act["activeHeadline"],
            "pendingInteractions": act["pendingInteractions"],
            "conversations": [act],
        });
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
        convs.push(project_conversation_activity(records, cid, phase.as_deref()));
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
    journal: &Journal,
    conversation_id: &str,
    surface: &EffectiveSurface,
    session_overrides: &OverridesLayer,
    memory_overrides: &OverridesLayer,
    skill_snapshot: &LoadedSkillSnapshot,
    has_active_bg_task: bool,
    data_dir: &Path,
    artifacts_dir: &Path,
) -> Result<Value> {
    let records = journal.records();
    let conv = records
        .get(&format!("{CONVERSATION_PREFIX}{conversation_id}"))
        .filter(|v| v.is_object())
        .ok_or_else(|| {
            Error::new("conversation-not-found", 404)
                .with_details(json!({"conversationId": conversation_id}))
        })?;
    let profile_key = conv["profileKey"].as_str().unwrap_or_default();
    let profile = surface.profiles().get(profile_key).ok_or_else(|| {
        Error::new("profile-not-found", 404).with_details(json!({"profileId": profile_key}))
    })?;
    let active_binding = &conv["activeBinding"];
    let model_key = active_binding["model"]
        .as_str()
        .unwrap_or(&profile.models.default);
    let (_provider, model_entry) = lookup_catalog_model(surface.providers(), model_key)?;
    let entry_max = model_entry["maxOutputTokens"].as_u64().unwrap_or(4096);
    let resolved_max_out = active_binding["maxOutputTokens"]
        .as_u64()
        .or(profile.models.max_output_tokens)
        .unwrap_or(entry_max);
    let effort: Option<&str> = if active_binding
        .as_object()
        .is_some_and(|m| m.contains_key("effort"))
    {
        active_binding["effort"].as_str()
    } else {
        profile.models.default_effort.as_deref()
    };

    let budget = resolve_context_budget(profile, model_entry, resolved_max_out);
    let comp = load_compaction_view(records, conversation_id);
    let has_compact = comp
        .as_ref()
        .and_then(|v| v["entries"].as_array())
        .is_some_and(|arr| arr.iter().any(|e| e["kind"].as_str() == Some("compact")));
    let assembled = evaluate_conversation_tools(
        surface,
        profile,
        conv,
        session_overrides,
        memory_overrides,
        journal,
        skill_snapshot,
        has_compact,
        has_active_bg_task,
    );
    let raw_msgs = load_conversation_messages(records, conversation_id);
    let loaded_ids: Vec<String> = active_binding["loadedSkills"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();
    let loaded_skills = load_active_skills(&loaded_ids, skill_snapshot, data_dir)?;
    let skill_disc = evaluate_skill_disclosure(&profile.id, &loaded_ids, skill_snapshot);
    let sys_prompt = assemble_system_prompt(
        profile,
        surface.workspace_instructions(),
        active_binding,
        &assembled.tools,
        &loaded_skills,
        skill_disc.catalog_text.as_deref(),
        assembled.can_spawn,
        assembled.can_comm,
        assembled.has_submit_output,
        assembled.has_ask_user,
        assembled.has_search_tools,
        assembled.scheduling_limit,
    );
    let staged_backfills = conv["stagedBackfills"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let mut wire_msgs = build_model_messages_for_model(
        &sys_prompt,
        &raw_msgs,
        comp.as_ref(),
        &staged_backfills,
        &[],
        Some(artifacts_dir),
        model_supports_image(model_entry),
        Some(model_key),
    )?;
    // Single shared Layer 7 notice projection (`[task_board_notice, tool_changes_notice]`).
    let layer7_notices = build_layer7_notices(
        records,
        conversation_id,
        profile,
        &raw_msgs,
        comp.as_ref(),
        &assembled.announced_tool_pool,
        assembled.has_search_tools,
    );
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
    );
    let estimated = estimate_input_tokens(&payload) as i64;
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
    journal: &Journal,
    conversation_id: &str,
    surface: &EffectiveSurface,
    session_overrides: &OverridesLayer,
    memory_overrides: &OverridesLayer,
    skill_snapshot: &LoadedSkillSnapshot,
    has_active_bg_task: bool,
    data_dir: &Path,
    artifacts_dir: &Path,
) -> Result<Value> {
    let budget = project_context_budget(
        journal,
        conversation_id,
        surface,
        session_overrides,
        memory_overrides,
        skill_snapshot,
        has_active_bg_task,
        data_dir,
        artifacts_dir,
    )?;
    let records = journal.records();
    let commit_seq = journal.seq();
    let msgs = load_conversation_messages(records, conversation_id);
    let comp = load_compaction_view(records, conversation_id);
    let (units, _, _) = build_logical_units(&msgs, comp.as_ref());
    let closed_units: Vec<Value> = units
        .into_iter()
        .map(|u| {
            let mut item = json!({
                "unitId": u.unit_id,
                "kind": u.kind,
                "startMsgIndex": u.start_msg_index,
                "endMsgIndex": u.end_msg_index,
            });
            if let Some(sid) = u.summary_id {
                item["summaryId"] = json!(sid);
            }
            if let Some(sum) = u.summary {
                item["summary"] = json!(sum);
            }
            if !u.covered_unit_ids.is_empty() {
                item["coveredUnitIds"] = json!(u.covered_unit_ids);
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
        "messageCount": msgs.len(),
        "budget": budget,
        "compaction": comp,
        "activeCompactionView": comp,
        "closedUnits": closed_units,
    }))
}

pub(crate) fn project_last_response(
    records: &BTreeMap<String, Value>,
    conversation_id: &str,
) -> Option<Value> {
    let turns = load_conversation_turns(records, conversation_id);
    for t in turns.into_iter().rev() {
        if t["status"].as_str() == Some("completed") {
            return Some(json!({
                "turnId": t["turnId"],
                "requestId": t["requestId"],
                "output": t["output"],
                "responseRef": t["responseRef"],
                "finishedAt": t["finishedAt"],
            }));
        }
    }
    None
}
