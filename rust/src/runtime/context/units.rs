//! Closed ContextUnit segmentation (u_<N> atomic / c_<N> compacted summary anchors) & projection.

use std::collections::{BTreeMap, HashSet};

use serde_json::{Map, Value, json};

use crate::records::synthetic::build_compaction_anchor_pair;

#[derive(Clone, Debug)]
pub(crate) struct LogicalUnit {
    pub unit_id: String,
    pub kind: String, // "raw" | "compact"
    pub start_msg_index: u64,
    pub end_msg_index: u64,
    pub messages: Vec<Value>,
    pub unit_ranges: BTreeMap<String, (u64, u64)>,
    pub summary_id: Option<String>,
    pub start_unit_id: Option<String>,
    pub end_unit_id: Option<String>,
    pub covered_unit_ids: Vec<String>,
    pub summary: Option<String>,
    pub preserved_refs: Vec<String>,
}

pub(crate) fn segment_raw_units(messages: &[Value], start_ordinal: u64) -> (Vec<LogicalUnit>, u64) {
    let mut units = Vec::new();
    let mut ordinal = start_ordinal;
    let mut i = 0;
    let n = messages.len();
    while i < n {
        let msg = &messages[i];
        let role = msg["role"].as_str().unwrap_or_default();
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
            let mut ranges = BTreeMap::new();
            ranges.insert(uid.clone(), (s_idx, e_idx));
            units.push(LogicalUnit {
                unit_id: uid,
                kind: "raw".to_owned(),
                start_msg_index: s_idx,
                end_msg_index: e_idx,
                messages: group,
                unit_ranges: ranges,
                summary_id: None,
                start_unit_id: None,
                end_unit_id: None,
                covered_unit_ids: Vec::new(),
                summary: None,
                preserved_refs: Vec::new(),
            });
            ordinal += 1;
            i = j;
            continue;
        }
        let idx = msg["index"].as_u64().unwrap_or(0);
        let uid = format!("u_{ordinal}");
        let mut ranges = BTreeMap::new();
        ranges.insert(uid.clone(), (idx, idx));
        units.push(LogicalUnit {
            unit_id: uid,
            kind: "raw".to_owned(),
            start_msg_index: idx,
            end_msg_index: idx,
            messages: vec![msg.clone()],
            unit_ranges: ranges,
            summary_id: None,
            start_unit_id: None,
            end_unit_id: None,
            covered_unit_ids: Vec::new(),
            summary: None,
            preserved_refs: Vec::new(),
        });
        ordinal += 1;
        i += 1;
    }
    (units, ordinal)
}

fn parse_unit_ranges_map(val: &Value) -> BTreeMap<String, (u64, u64)> {
    let mut map = BTreeMap::new();
    if let Some(obj) = val.as_object() {
        for (k, r) in obj {
            if let (Some(s), Some(e)) = (r["startMsgIndex"].as_u64(), r["endMsgIndex"].as_u64()) {
                map.insert(k.clone(), (s, e));
            }
        }
    }
    map
}

pub(crate) fn serialize_unit_ranges_map(map: &BTreeMap<String, (u64, u64)>) -> Value {
    let mut obj = Map::new();
    for (k, (s, e)) in map {
        obj.insert(k.clone(), json!({"startMsgIndex": s, "endMsgIndex": e}));
    }
    Value::Object(obj)
}

pub(crate) fn build_logical_units(
    messages: &[Value],
    compaction_view: Option<&Value>,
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
                    let ranges_map = parse_unit_ranges_map(&entry["unitRanges"]);
                    if let Some(uids) = entry["unitIds"].as_array() {
                        for uid_val in uids {
                            let Some(uid) = uid_val.as_str() else {
                                continue;
                            };
                            let Some(&(s_idx, e_idx)) = ranges_map.get(uid) else {
                                continue;
                            };
                            let grp: Vec<Value> = (s_idx..=e_idx)
                                .filter_map(|idx| msg_by_idx.get(&idx).map(|v| (*v).clone()))
                                .collect();
                            if grp.is_empty() {
                                continue;
                            }
                            let mut r = BTreeMap::new();
                            r.insert(uid.to_owned(), (s_idx, e_idx));
                            units.push(LogicalUnit {
                                unit_id: uid.to_owned(),
                                kind: "raw".to_owned(),
                                start_msg_index: s_idx,
                                end_msg_index: e_idx,
                                messages: grp,
                                unit_ranges: r,
                                summary_id: None,
                                start_unit_id: None,
                                end_unit_id: None,
                                covered_unit_ids: Vec::new(),
                                summary: None,
                                preserved_refs: Vec::new(),
                            });
                        }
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
                    let covered: Vec<String> = entry["coveredUnitIds"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect();
                    let (a_msg, t_msg) = build_compaction_anchor_pair(
                        &sid,
                        &start_uid,
                        &end_uid,
                        &summary,
                        &preserved,
                        &covered,
                    );
                    let mut ranges = parse_unit_ranges_map(&entry["unitRanges"]);
                    ranges.insert(sid.clone(), (s_idx, e_idx));
                    units.push(LogicalUnit {
                        unit_id: sid.clone(),
                        kind: "compact".to_owned(),
                        start_msg_index: s_idx,
                        end_msg_index: e_idx,
                        messages: vec![a_msg, t_msg],
                        unit_ranges: ranges,
                        summary_id: Some(sid),
                        start_unit_id: Some(start_uid),
                        end_unit_id: Some(end_uid),
                        covered_unit_ids: covered,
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
    staged_backfills: &[Value],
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
                        let sid = entry["summaryId"].as_str().unwrap_or_default();
                        let start_uid = entry["startUnitId"].as_str().unwrap_or_default();
                        let end_uid = entry["endUnitId"].as_str().unwrap_or_default();
                        let summary = entry["summary"].as_str().unwrap_or_default();
                        let preserved: Vec<String> = entry["preservedRefs"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(|v| v.as_str().map(str::to_owned))
                            .collect();
                        let covered: Vec<String> = entry["coveredUnitIds"]
                            .as_array()
                            .into_iter()
                            .flatten()
                            .filter_map(|v| v.as_str().map(str::to_owned))
                            .collect();
                        let (a_msg, t_msg) = build_compaction_anchor_pair(
                            sid,
                            start_uid,
                            end_uid,
                            summary,
                            &preserved,
                            &covered,
                        );
                        out.push(a_msg);
                        out.push(t_msg);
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

    for ex in staged_backfills {
        out.push(json!({
            "role": "assistant",
            "content": "",
            "blocks": [],
            "synthetic": true,
            "toolCalls": [{
                "id": ex["callId"],
                "callRef": ex["callRef"],
                "name": ex["toolName"],
                "arguments": ex["arguments"],
            }],
        }));
        out.push(json!({
            "role": "tool",
            "content": ex["result"],
            "callId": ex["callId"],
            "callRef": ex["callRef"],
            "name": ex["toolName"],
            "isError": ex["isError"].as_bool().unwrap_or(false),
            "synthetic": true,
        }));
    }
    out
}

pub(crate) fn resolve_unit_physical_range(
    unit_id: &str,
    messages: &[Value],
    compaction_view: Option<&Value>,
) -> Option<(u64, u64)> {
    let (units, _, _) = build_logical_units(messages, compaction_view);
    for u in units {
        if u.unit_id == unit_id {
            return Some((u.start_msg_index, u.end_msg_index));
        }
        if let Some(&range) = u.unit_ranges.get(unit_id) {
            return Some(range);
        }
    }
    None
}
