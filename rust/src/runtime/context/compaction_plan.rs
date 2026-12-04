//! CompactionPlanSchema and strict partition + net-token-reduction validator (Layer 4).

use std::collections::{BTreeMap, HashMap};

use serde_json::{Value, json};

use crate::runtime::prompts::selective_compaction_prompt;
use crate::records::runtime_event::build_compacted_context_anchor_event;

use super::units::{LogicalUnit, build_logical_units, serialize_unit_ranges_map};

pub(crate) fn compaction_plan_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["spans"],
        "properties": {
            "spans": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["action", "startUnitId", "endUnitId", "summary", "preservedRefs"],
                    "properties": {
                        "action": {"type": "string", "enum": ["keep", "compact"]},
                        "startUnitId": {"type": "string"},
                        "endUnitId": {"type": "string"},
                        "summary": {"type": ["string", "null"]},
                        "preservedRefs": {
                            "anyOf": [
                                {"type": "array", "items": {"type": "string"}},
                                {"type": "null"}
                            ]
                        }
                    }
                }
            }
        }
    })
}

pub(crate) fn estimate_messages_tokens(messages: &[Value]) -> usize {
    let mut vision = 0usize;
    let mut has_inline_img = false;
    for m in messages {
        if let Some(parts) = m.get("parts").and_then(Value::as_array) {
            for p in parts {
                if p["type"].as_str() == Some("image") {
                    vision = vision.saturating_add(
                        crate::runtime::tools::image_artifact::estimate_image_part_tokens(p),
                    );
                    if p.get("data").is_some() {
                        has_inline_img = true;
                    }
                }
            }
        }
    }
    if !has_inline_img {
        let bytes = serde_json::to_vec(messages).map_or(0, |b| b.len());
        return bytes.div_ceil(3).saturating_add(vision);
    }
    let mut stripped = messages.to_vec();
    for m in &mut stripped {
        if let Some(obj) = m.as_object_mut() {
            obj.remove("parts");
        }
    }
    let bytes = serde_json::to_vec(&stripped).map_or(0, |b| b.len());
    bytes.div_ceil(3).saturating_add(vision)
}

fn unit_preview(unit: &LogicalUnit) -> String {
    if unit.kind == "compact" {
        return unit
            .summary
            .as_deref()
            .unwrap_or_default()
            .chars()
            .take(160)
            .collect::<String>()
            .replace('\n', " ");
    }
    let mut parts = Vec::new();
    for m in &unit.messages {
        let role = m["role"].as_str().unwrap_or("?");
        if role == "assistant"
            && let Some(tcs) = m["toolCalls"].as_array()
            && !tcs.is_empty()
        {
            let names: Vec<&str> = tcs
                .iter()
                .map(|tc| tc["name"].as_str().unwrap_or("?"))
                .collect();
            parts.push(format!("assistant[tools:{}]", names.join(",")));
        } else {
            let snip: String = m["content"]
                .as_str()
                .unwrap_or_default()
                .chars()
                .take(80)
                .collect::<String>()
                .replace('\n', " ");
            parts.push(format!("{role}:{snip}"));
        }
    }
    parts.join(" | ").chars().take(180).collect()
}

pub(crate) fn format_compaction_directive(
    units: &[LogicalUnit],
    custom_prompt: Option<&str>,
    focus: Option<&str>,
) -> String {
    let mut lines = vec![selective_compaction_prompt().to_owned()];
    if let Some(cp) = custom_prompt
        && !cp.trim().is_empty()
    {
        lines.push(format!(
            "<custom_compaction_guidance>\n{}\n</custom_compaction_guidance>",
            cp.trim()
        ));
    }
    if let Some(f) = focus
        && !f.trim().is_empty()
    {
        lines.push(format!(
            "<compaction_focus>\n{}\n</compaction_focus>",
            f.trim()
        ));
    }
    lines.push("<context_units>".to_owned());
    for u in units {
        let tok = estimate_messages_tokens(&u.messages);
        lines.push(format!(
            "- {} [{}, ~{} tok]: {}",
            u.unit_id,
            u.kind,
            tok,
            unit_preview(u)
        ));
    }
    lines.push("</context_units>".to_owned());
    lines.push(format!(
        "Return JSON matching the CompactionPlanSchema covering EVERY unit contiguously from {} to {}.",
        units.first().map(|u| u.unit_id.as_str()).unwrap_or(""),
        units.last().map(|u| u.unit_id.as_str()).unwrap_or("")
    ));
    lines.join("\n")
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn validate_and_materialize_compaction_plan_for_prefix(
    plan: &Value,
    messages: &[Value],
    existing_view: Option<&Value>,
    snapshot_seq: u64,
    created_at: &str,
    prefix_len: Option<usize>,
    covered_through_seq_override: Option<u64>,
) -> std::result::Result<Value, &'static str> {
    let (all_units, all_next_u, mut next_c) = build_logical_units(messages, existing_view);
    if all_units.is_empty() {
        return Err("no-units");
    }
    let effective_len = match prefix_len {
        Some(0) => return Err("no-units"),
        Some(k) if k < all_units.len() => k,
        _ => all_units.len(),
    };
    let units = &all_units[..effective_len];
    let is_prefix = effective_len < all_units.len();

    let spans = plan
        .get("spans")
        .and_then(Value::as_array)
        .filter(|s| !s.is_empty())
        .ok_or("invalid-spans")?;

    let id_to_pos: HashMap<&str, usize> = units
        .iter()
        .enumerate()
        .map(|(i, u)| (u.unit_id.as_str(), i))
        .collect();

    let mut cursor = 0usize;
    let mut has_compact = false;
    let mut entries = Vec::new();
    let mut projected_messages = Vec::new();

    for span in spans {
        let action = span["action"].as_str().ok_or("invalid-span-action")?;
        let start_id = span["startUnitId"].as_str().ok_or("unknown-unit-id")?;
        let end_id = span["endUnitId"].as_str().ok_or("unknown-unit-id")?;
        let &s_pos = id_to_pos.get(start_id).ok_or("unknown-unit-id")?;
        let &e_pos = id_to_pos.get(end_id).ok_or("unknown-unit-id")?;
        if s_pos != cursor || e_pos < s_pos {
            return Err("non-contiguous-or-overlapping-span");
        }
        let slice = &units[s_pos..=e_pos];
        let s_msg = slice.first().unwrap().start_msg_index;
        let e_msg = slice.last().unwrap().end_msg_index;

        match action {
            "keep" => {
                // `keep` accepts `summary: null` or string (including `""`) and
                // `preservedRefs: null` or string array (normalized to no preserved refs).
                match span.get("summary") {
                    None | Some(Value::Null) | Some(Value::String(_)) => {}
                    Some(_) => return Err("invalid-spans"),
                }
                match span.get("preservedRefs") {
                    None | Some(Value::Null) => {}
                    Some(Value::Array(arr)) => {
                        if arr.iter().any(|v| !v.is_string()) {
                            return Err("invalid-spans");
                        }
                    }
                    Some(_) => return Err("invalid-spans"),
                }
                let mut unit_ids = Vec::new();
                let mut unit_ranges: BTreeMap<String, (u64, u64)> = BTreeMap::new();
                for u in slice {
                    if u.kind == "compact" {
                        if !unit_ids.is_empty() {
                            let ks = unit_ranges[&unit_ids[0]].0;
                            let ke = unit_ranges[unit_ids.last().unwrap()].1;
                            entries.push(json!({
                                "kind": "keep",
                                "unitIds": unit_ids,
                                "startMsgIndex": ks,
                                "endMsgIndex": ke,
                                "unitRanges": serialize_unit_ranges_map(&unit_ranges),
                            }));
                            unit_ids = Vec::new();
                            unit_ranges = BTreeMap::new();
                        }
                        entries.push(json!({
                            "kind": "compact",
                            "summaryId": u.summary_id.as_deref().unwrap_or(&u.unit_id),
                            "startUnitId": u.start_unit_id.as_deref().unwrap_or(&u.unit_id),
                            "endUnitId": u.end_unit_id.as_deref().unwrap_or(&u.unit_id),
                            "startMsgIndex": u.start_msg_index,
                            "endMsgIndex": u.end_msg_index,
                            "coveredUnitIds": u.covered_unit_ids,
                            "unitRanges": serialize_unit_ranges_map(&u.unit_ranges),
                            "summary": u.summary.as_deref().unwrap_or_default(),
                            "preservedRefs": u.preserved_refs,
                        }));
                        projected_messages.extend(u.messages.iter().cloned());
                    } else {
                        unit_ids.push(u.unit_id.clone());
                        unit_ranges.insert(u.unit_id.clone(), (u.start_msg_index, u.end_msg_index));
                        projected_messages.extend(u.messages.iter().cloned());
                    }
                }
                if !unit_ids.is_empty() {
                    let ks = unit_ranges[&unit_ids[0]].0;
                    let ke = unit_ranges[unit_ids.last().unwrap()].1;
                    entries.push(json!({
                        "kind": "keep",
                        "unitIds": unit_ids,
                        "startMsgIndex": ks,
                        "endMsgIndex": ke,
                        "unitRanges": serialize_unit_ranges_map(&unit_ranges),
                    }));
                }
            }
            "compact" => {
                has_compact = true;
                let summary = span["summary"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or("empty-compact-summary")?;
                let preserved: Vec<String> = match span.get("preservedRefs") {
                    None | Some(Value::Null) => Vec::new(),
                    Some(Value::Array(arr)) => arr
                        .iter()
                        .map(|v| v.as_str().map(str::to_owned).ok_or("invalid-spans"))
                        .collect::<std::result::Result<Vec<_>, _>>()?,
                    _ => return Err("invalid-spans"),
                };
                let summary_id = format!("c_{next_c}");
                next_c += 1;
                let mut covered_ids = Vec::new();
                let mut merged_ranges: BTreeMap<String, (u64, u64)> = BTreeMap::new();
                for u in slice {
                    covered_ids.push(u.unit_id.clone());
                    for (rid, &rval) in &u.unit_ranges {
                        merged_ranges.insert(rid.clone(), rval);
                    }
                    merged_ranges.insert(u.unit_id.clone(), (u.start_msg_index, u.end_msg_index));
                }
                merged_ranges.insert(summary_id.clone(), (s_msg, e_msg));
                entries.push(json!({
                    "kind": "compact",
                    "summaryId": summary_id,
                    "startUnitId": slice.first().unwrap().unit_id,
                    "endUnitId": slice.last().unwrap().unit_id,
                    "startMsgIndex": s_msg,
                    "endMsgIndex": e_msg,
                    "coveredUnitIds": covered_ids,
                    "unitRanges": serialize_unit_ranges_map(&merged_ranges),
                    "summary": summary,
                    "preservedRefs": preserved,
                }));
                projected_messages.push(build_compacted_context_anchor_event(
                    &summary_id,
                    &slice.first().unwrap().unit_id,
                    &slice.last().unwrap().unit_id,
                    summary,
                    &preserved,
                    &covered_ids,
                ));
            }
            _ => return Err("invalid-span-action"),
        }
        cursor = e_pos + 1;
    }

    if cursor != units.len() {
        return Err("incomplete-partition");
    }
    if !has_compact {
        return Err("no-compact-span");
    }

    let before_messages: Vec<Value> = units
        .iter()
        .flat_map(|u| u.messages.iter().cloned())
        .collect();
    let before_tokens = estimate_messages_tokens(&before_messages);
    let after_tokens = estimate_messages_tokens(&projected_messages);
    if after_tokens >= before_tokens {
        return Err("no-net-token-reduction");
    }

    let mut covered_through_msg_index = units.last().unwrap().end_msg_index;
    let mut covered_through_seq = if is_prefix {
        covered_through_seq_override.unwrap_or(snapshot_seq)
    } else {
        snapshot_seq
    };

    // If prefix truncation stopped before the end of an existing CompactionView (e.g., compaction
    // model window shrank below the previous view), preserve any trailing already-compacted view
    // entries untouched so previously compacted summaries are never lost or expanded.
    if is_prefix
        && let Some(ev) = existing_view
        && let Some(ev_entries) = ev["entries"].as_array()
    {
        for trailing in ev_entries {
            let s = trailing["startMsgIndex"].as_u64().unwrap_or(0);
            let e = trailing["endMsgIndex"].as_u64().unwrap_or(s);
            if s > covered_through_msg_index {
                entries.push(trailing.clone());
                covered_through_msg_index = covered_through_msg_index.max(e);
            }
        }
        if let Some(ev_cov_seq) = ev["coveredThroughSeq"].as_u64() {
            covered_through_seq = covered_through_seq.max(ev_cov_seq);
        }
    }

    let next_u = if is_prefix {
        let mut ord = existing_view
            .and_then(|v| v["nextUnitOrdinal"].as_u64())
            .unwrap_or(1);
        for u in units {
            if let Some(rest) = u.unit_id.strip_prefix("u_")
                && let Ok(n) = rest.parse::<u64>()
            {
                ord = ord.max(n + 1);
            }
        }
        ord
    } else {
        all_next_u
    };

    let generation = existing_view
        .and_then(|v| v["generation"].as_u64())
        .unwrap_or(0)
        + 1;
    let view_id = format!("cv_{generation}");
    Ok(json!({
        "viewId": view_id,
        "generation": generation,
        "snapshotSeq": snapshot_seq,
        "coveredThroughSeq": covered_through_seq,
        "coveredThroughMsgIndex": covered_through_msg_index,
        "nextUnitOrdinal": next_u,
        "nextSummaryOrdinal": next_c,
        "beforeTokens": before_tokens,
        "afterTokens": after_tokens,
        "createdAt": created_at,
        "entries": entries,
    }))
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) fn validate_and_materialize_compaction_plan(
    plan: &Value,
    messages: &[Value],
    existing_view: Option<&Value>,
    snapshot_seq: u64,
    created_at: &str,
) -> std::result::Result<Value, &'static str> {
    validate_and_materialize_compaction_plan_for_prefix(
        plan,
        messages,
        existing_view,
        snapshot_seq,
        created_at,
        None,
        None,
    )
}
