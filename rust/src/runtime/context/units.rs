//! Closed ContextUnit segmentation (u_<N> atomic / c_<N> compacted summary anchors) & projection (Schema v8).

use std::collections::{BTreeMap, HashSet};

use serde_json::{Value, json};

use crate::records::runtime_event::{
    build_compacted_context_anchor_event, staged_event_to_transient_message,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnitRange {
    pub unit_id: String,
    pub start_msg_index: u64,
    pub end_msg_index: u64,
}

impl UnitRange {
    pub(crate) fn to_json(&self) -> Value {
        json!({
            "unitId": self.unit_id,
            "startMsgIndex": self.start_msg_index,
            "endMsgIndex": self.end_msg_index,
        })
    }
}

#[derive(Clone, Debug)]
pub(crate) struct LogicalUnit {
    pub unit_id: String,
    pub kind: String, // "raw" | "event" | "compact"
    pub start_msg_index: u64,
    pub end_msg_index: u64,
    pub messages: Vec<Value>,
    /// Strictly ascending leaf `u_<N>` ranges covered by this unit.
    pub leaf_ranges: Vec<UnitRange>,
    /// Nested absorbed `c_<N>` ranges from multi-generation compaction (empty for single-gen or leaf units).
    pub summary_ranges: Vec<UnitRange>,
    pub summary_id: Option<String>,
    pub start_unit_id: Option<String>,
    pub end_unit_id: Option<String>,
    pub summary: Option<String>,
    pub preserved_refs: Vec<String>,
}

pub(crate) fn parse_unit_ranges_array(val: &Value) -> Vec<UnitRange> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    if let Some(arr) = val.as_array() {
        for item in arr {
            if let (Some(uid), Some(s), Some(e)) = (
                item["unitId"].as_str().filter(|s| !s.is_empty()),
                item["startMsgIndex"].as_u64(),
                item["endMsgIndex"].as_u64(),
            ) && seen.insert(uid.to_owned())
            {
                out.push(UnitRange {
                    unit_id: uid.to_owned(),
                    start_msg_index: s,
                    end_msg_index: e,
                });
            }
        }
    }
    out.sort_by(|a, b| {
        (a.start_msg_index, a.end_msg_index, a.unit_id.as_str()).cmp(&(
            b.start_msg_index,
            b.end_msg_index,
            b.unit_id.as_str(),
        ))
    });
    out
}

pub(crate) fn serialize_unit_ranges(ranges: &[UnitRange]) -> Value {
    Value::Array(ranges.iter().map(UnitRange::to_json).collect())
}

pub(crate) fn segment_raw_units(messages: &[Value], start_ordinal: u64) -> (Vec<LogicalUnit>, u64) {
    let mut units = Vec::new();
    let mut ordinal = start_ordinal;
    let mut i = 0;
    let n = messages.len();
    while i < n {
        let msg = &messages[i];
        let role = msg["role"].as_str().unwrap_or_default();
        if role == "system" {
            i += 1;
            continue;
        }
        if role == "assistant"
            && let Some(tcs) = msg["toolCalls"].as_array()
            && !tcs.is_empty()
        {
            let expected: HashSet<String> = tcs
                .iter()
                .filter_map(|tc| {
                    tc["callRef"]
                        .as_str()
                        .or_else(|| tc["id"].as_str())
                        .map(str::to_owned)
                })
                .collect();
            let mut group = vec![msg.clone()];
            let mut j = i + 1;
            let mut seen: HashSet<String> = HashSet::new();
            while j < n && seen.len() < expected.len() {
                let nxt = &messages[j];
                if nxt["role"].as_str() == Some("tool")
                    && let Some(r) = nxt["callRef"].as_str().or_else(|| nxt["callId"].as_str())
                    && expected.contains(r)
                {
                    seen.insert(r.to_owned());
                    group.push(nxt.clone());
                    j += 1;
                    continue;
                }
                break;
            }
            if seen.len() < expected.len() {
                // Stop before including an open/unpaired assistant tool step.
                break;
            }
            let s_idx = group.first().unwrap()["index"].as_u64().unwrap_or(0);
            let e_idx = group.last().unwrap()["index"].as_u64().unwrap_or(s_idx);
            let uid = format!("u_{ordinal}");
            units.push(LogicalUnit {
                unit_id: uid.clone(),
                kind: "raw".to_owned(),
                start_msg_index: s_idx,
                end_msg_index: e_idx,
                messages: group,
                leaf_ranges: vec![UnitRange {
                    unit_id: uid,
                    start_msg_index: s_idx,
                    end_msg_index: e_idx,
                }],
                summary_ranges: Vec::new(),
                summary_id: None,
                start_unit_id: None,
                end_unit_id: None,
                summary: None,
                preserved_refs: Vec::new(),
            });
            ordinal += 1;
            i = j;
            continue;
        }
        let idx = msg["index"].as_u64().unwrap_or(0);
        let uid = format!("u_{ordinal}");
        let unit_kind = if role == "event" { "event" } else { "raw" };
        units.push(LogicalUnit {
            unit_id: uid.clone(),
            kind: unit_kind.to_owned(),
            start_msg_index: idx,
            end_msg_index: idx,
            messages: vec![msg.clone()],
            leaf_ranges: vec![UnitRange {
                unit_id: uid,
                start_msg_index: idx,
                end_msg_index: idx,
            }],
            summary_ranges: Vec::new(),
            summary_id: None,
            start_unit_id: None,
            end_unit_id: None,
            summary: None,
            preserved_refs: Vec::new(),
        });
        ordinal += 1;
        i += 1;
    }
    (units, ordinal)
}

pub(crate) fn build_logical_units(
    messages: &[Value],
    compaction_view: Option<&Value>,
    spine_max_bytes: usize,
) -> (Vec<LogicalUnit>, u64, u64) {
    let Some(view) = compaction_view else {
        let (raw, next_u) = segment_raw_units(messages, 1);
        return (raw, next_u, 1);
    };
    let msg_by_idx: BTreeMap<u64, &Value> = messages
        .iter()
        .filter_map(|m| m["index"].as_u64().map(|idx| (idx, m)))
        .collect();
    let covered_through = view["coveredThroughMsgIndex"].as_i64().unwrap_or(-1);
    let mut next_u = view["nextUnitOrdinal"].as_u64().unwrap_or(1);
    let next_c = view["nextSummaryOrdinal"].as_u64().unwrap_or(1);
    let mut units = Vec::new();

    if let Some(entries) = view["entries"].as_array() {
        for entry in entries {
            match entry["kind"].as_str() {
                Some("keep") => {
                    let leaf_ranges = parse_unit_ranges_array(&entry["unitRanges"]);
                    for ur in leaf_ranges {
                        let grp: Vec<Value> = (ur.start_msg_index..=ur.end_msg_index)
                            .filter_map(|idx| msg_by_idx.get(&idx).map(|v| (*v).clone()))
                            .collect();
                        if grp.is_empty() {
                            continue;
                        }
                        let unit_kind =
                            if grp.len() == 1 && grp[0]["role"].as_str() == Some("event") {
                                "event"
                            } else {
                                "raw"
                            };
                        units.push(LogicalUnit {
                            unit_id: ur.unit_id.clone(),
                            kind: unit_kind.to_owned(),
                            start_msg_index: ur.start_msg_index,
                            end_msg_index: ur.end_msg_index,
                            messages: grp,
                            leaf_ranges: vec![ur],
                            summary_ranges: Vec::new(),
                            summary_id: None,
                            start_unit_id: None,
                            end_unit_id: None,
                            summary: None,
                            preserved_refs: Vec::new(),
                        });
                    }
                }
                Some("compact") => {
                    let sid = entry["summaryId"].as_str().unwrap_or_default().to_owned();
                    let start_uid = entry["startUnitId"].as_str().unwrap_or_default().to_owned();
                    let end_uid = entry["endUnitId"].as_str().unwrap_or_default().to_owned();
                    let summary = entry["summary"].as_str().unwrap_or_default().to_owned();
                    let s_idx = entry["startMsgIndex"].as_u64().unwrap_or(0);
                    let e_idx = entry["endMsgIndex"].as_u64().unwrap_or(s_idx);
                    let preserved: Vec<String> = entry["preservedRefs"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect();
                    let leaf_ranges = parse_unit_ranges_array(&entry["unitRanges"]);
                    let summary_ranges = parse_unit_ranges_array(&entry["summaryRanges"]);
                    let anchor_msg =
                        build_compacted_context_anchor_event(entry, &msg_by_idx, spine_max_bytes);
                    units.push(LogicalUnit {
                        unit_id: sid.clone(),
                        kind: "compact".to_owned(),
                        start_msg_index: s_idx,
                        end_msg_index: e_idx,
                        messages: vec![anchor_msg],
                        leaf_ranges,
                        summary_ranges,
                        summary_id: Some(sid),
                        start_unit_id: Some(start_uid),
                        end_unit_id: Some(end_uid),
                        summary: Some(summary),
                        preserved_refs: preserved,
                    });
                }
                _ => {}
            }
        }
    }

    let tail: Vec<Value> = messages
        .iter()
        .filter(|m| m["index"].as_i64().unwrap_or(-1) > covered_through)
        .cloned()
        .collect();
    if !tail.is_empty() {
        let (tail_units, new_next_u) = segment_raw_units(&tail, next_u);
        next_u = new_next_u;
        units.extend(tail_units);
    }

    (units, next_u, next_c)
}

pub(crate) fn trim_compaction_view_to_messages(
    compaction_view: Option<&Value>,
    max_msg_index: i64,
) -> Option<Value> {
    let view = compaction_view?;
    if max_msg_index < 0 {
        return None;
    }
    let mut kept = Vec::new();
    let mut highest: i64 = -1;
    if let Some(entries) = view["entries"].as_array() {
        for entry in entries {
            let e_idx = entry["endMsgIndex"].as_i64().unwrap_or(i64::MAX);
            if e_idx <= max_msg_index {
                kept.push(entry.clone());
                highest = highest.max(e_idx);
            } else {
                break;
            }
        }
    }
    if kept.is_empty() || !kept.iter().any(|e| e["kind"].as_str() == Some("compact")) {
        return None;
    }
    let mut out = view.clone();
    out["coveredThroughMsgIndex"] = json!(highest);
    out["entries"] = Value::Array(kept);
    Some(out)
}

pub(crate) fn project_effective_messages(
    messages: &[Value],
    compaction_view: Option<&Value>,
    staged_events: &[Value],
    spine_max_bytes: usize,
) -> Vec<Value> {
    let mut out = Vec::new();
    if let Some(view) = compaction_view {
        let covered_through = view["coveredThroughMsgIndex"].as_i64().unwrap_or(-1);
        let msg_by_idx: BTreeMap<u64, &Value> = messages
            .iter()
            .filter_map(|m| m["index"].as_u64().map(|idx| (idx, m)))
            .collect();
        if let Some(entries) = view["entries"].as_array() {
            for entry in entries {
                match entry["kind"].as_str() {
                    Some("keep") => {
                        let s = entry["startMsgIndex"].as_u64().unwrap_or(0);
                        let e = entry["endMsgIndex"].as_u64().unwrap_or(s);
                        for idx in s..=e {
                            if let Some(m) = msg_by_idx.get(&idx) {
                                out.push((*m).clone());
                            }
                        }
                    }
                    Some("compact") => {
                        out.push(build_compacted_context_anchor_event(
                            entry,
                            &msg_by_idx,
                            spine_max_bytes,
                        ));
                    }
                    _ => {}
                }
            }
        }
        for m in messages {
            if m["index"].as_i64().unwrap_or(-1) > covered_through {
                out.push(m.clone());
            }
        }
    } else {
        out.extend(messages.iter().cloned());
    }

    for ev in staged_events {
        if ev.is_object() {
            out.push(staged_event_to_transient_message(ev));
        }
    }
    out
}
