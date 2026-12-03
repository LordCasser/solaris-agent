//! Scheduling history projection & row-budgeted durable BoundaryCommit materialization (Layer 4).

use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::records::synthetic::{build_synthetic_exchange, materialize_synthetic_pair};
use crate::runtime::tools::arguments::serialized_inner_json_bytes;
use crate::runtime::tools::records::call_change;

/// Target upper bound on total physical Journal row bytes for late scheduling materialization
/// (`a_msg + t_msg [incl. double-escaping & parts] + selected call_updates + envelope <= 768 KiB`).
pub(crate) const LATE_SCHEDULING_ROW_CAP_BYTES: usize = 768 * 1024;

/// Read a settled call's display content from legacy `schedule.content` or fallback to
/// `receiptContent` (strictly excluding `running` calls).
fn read_schedule_content(rec: &Value) -> &str {
    rec.get("schedule")
        .and_then(Value::as_object)
        .and_then(|s| s.get("content"))
        .and_then(Value::as_str)
        .or_else(|| {
            if rec.get("status").and_then(Value::as_str) != Some("running") {
                rec.get("receiptContent").and_then(Value::as_str)
            } else {
                None
            }
        })
        .unwrap_or("")
}

pub(crate) fn collect_undelivered_late_settled(
    records: &BTreeMap<String, Value>,
    conversation_id: &str,
    turn_id: &str,
) -> Vec<Value> {
    let mut found: Vec<(u64, String, Value)> = Vec::new();
    for (key, val) in records {
        if !key.starts_with("call:") || !val.is_object() {
            continue;
        }
        if val["conversationId"].as_str() != Some(conversation_id)
            || val["turnId"].as_str() != Some(turn_id)
        {
            continue;
        }
        let Some(sched) = val.get("schedule").and_then(Value::as_object) else {
            continue;
        };
        if !matches!(sched.get("ack").and_then(Value::as_str), Some("running" | "queued")) {
            continue;
        }
        if val["status"].as_str() == Some("running") {
            continue;
        }
        if sched.get("delivered").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let order = sched
            .get("terminalOrder")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let cref = val["callRef"].as_str().unwrap_or_default().to_owned();
        found.push((order, cref, val.clone()));
    }
    found.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    found.into_iter().map(|(_, _, v)| v).collect()
}

struct SelectedLateSettled {
    settled_items: Vec<Value>,
    call_updates: Vec<Value>,
    extra_images: Vec<Value>,
}

/// Select the maximal prefix of `undelivered` settled calls whose ENTIRE physical Journal row
/// (`a_msg + t_msg [with JSON-in-JSON escaping & parts duplication] + selected call_updates +
/// envelope headroom`) fits within `LATE_SCHEDULING_ROW_CAP_BYTES` (`768 KiB`), guaranteeing
/// single-item forward progress whenever `undelivered` is non-empty.
fn select_bounded_late_settled(undelivered: Vec<Value>) -> SelectedLateSettled {
    let mut settled_items = Vec::new();
    let mut call_updates = Vec::new();
    let mut extra_images = Vec::new();

    let mut content_ser_bytes = 0usize;
    let mut images_bytes = 0usize;
    let mut has_images = false;
    let mut call_updates_bytes = 0usize;

    for rec in undelivered {
        let sched = rec["schedule"].as_object();
        let status = rec["status"].as_str().unwrap_or_default();
        let content = read_schedule_content(&rec);
        let is_err = rec["receiptIsError"]
            .as_bool()
            .unwrap_or(matches!(status, "failed" | "not-executed"));

        let mut item_images: Vec<Value> = Vec::new();
        if !is_err
            && let Some(parts) = rec.get("receiptParts").and_then(Value::as_array)
        {
            for p in parts {
                if p["type"].as_str() == Some("image") {
                    item_images.push(p.clone());
                }
            }
        }

        let item = json!({
            "callId": sched.and_then(|s| s.get("callId")).or_else(|| rec.get("callId")),
            "callRef": rec["callRef"],
            "name": rec["name"],
            "status": status,
            "content": content,
            "isError": is_err,
        });
        let item_content_ser = serialized_inner_json_bytes(&item.to_string()) + 1;
        let item_images_bytes: usize = item_images
            .iter()
            .map(|img| img.to_string().len() + 1)
            .sum();

        let mut upd = rec.clone();
        if let Some(obj) = upd["schedule"].as_object_mut() {
            obj.insert("delivered".to_owned(), json!(true));
        }
        let upd_change = call_change(upd);
        let upd_change_bytes = upd_change.to_string().len() + 1;

        let next_content_ser = content_ser_bytes + item_content_ser;
        let next_images_bytes = images_bytes + item_images_bytes;
        let next_has_images = has_images || !item_images.is_empty();
        let next_calls_bytes = call_updates_bytes + upd_change_bytes;

        // Exact projected row size: `{"settled":[...]}` outer JSON-in-JSON escaping + optional
        // `parts[0].text` duplication + images + `a_msg` + `call_updates` + conversation/timeline headroom.
        let escaped_payload_bytes = next_content_ser + 32;
        let t_msg_bytes = 512
            + escaped_payload_bytes
            + if next_has_images {
                escaped_payload_bytes + next_images_bytes + 64
            } else {
                0
            };
        let projected_row_bytes = 512 + t_msg_bytes + next_calls_bytes + 4_096;

        if !settled_items.is_empty() && projected_row_bytes > LATE_SCHEDULING_ROW_CAP_BYTES {
            break;
        }

        content_ser_bytes = next_content_ser;
        images_bytes = next_images_bytes;
        has_images = next_has_images;
        call_updates_bytes = next_calls_bytes;
        settled_items.push(item);
        extra_images.extend(item_images);
        call_updates.push(upd_change);
    }

    SelectedLateSettled {
        settled_items,
        call_updates,
        extra_images,
    }
}

pub(crate) fn materialize_late_scheduling_results(
    records: &BTreeMap<String, Value>,
    conversation_id: &str,
    turn_id: &str,
    request_id: &str,
    next_msg_index: u64,
) -> (Vec<Value>, Vec<Value>, u64) {
    let undelivered = collect_undelivered_late_settled(records, conversation_id, turn_id);
    if undelivered.is_empty() {
        return (Vec::new(), Vec::new(), next_msg_index);
    }
    let SelectedLateSettled {
        settled_items,
        call_updates,
        extra_images,
    } = select_bounded_late_settled(undelivered);
    if settled_items.is_empty() {
        return (Vec::new(), Vec::new(), next_msg_index);
    }
    let ex = build_synthetic_exchange(
        "tool_scheduling_results",
        json!({"settledCount": settled_items.len(), "view": "settled"}),
        json!({"settled": settled_items}),
        false,
    );
    let (a_msg, mut t_msg) =
        materialize_synthetic_pair(&ex, next_msg_index, Some(turn_id), Some(request_id));
    if !extra_images.is_empty() {
        let mut combined = vec![json!({"type": "text", "text": t_msg["content"]})];
        combined.extend(extra_images);
        t_msg["parts"] = Value::Array(combined);
    }
    (call_updates, vec![a_msg, t_msg], next_msg_index + 2)
}

pub(crate) fn build_scheduling_delivery_messages(
    records: &BTreeMap<String, Value>,
    conversation_id: &str,
    turn_id: &str,
) -> Vec<Value> {
    let undelivered = collect_undelivered_late_settled(records, conversation_id, turn_id);
    let SelectedLateSettled {
        settled_items,
        extra_images,
        ..
    } = select_bounded_late_settled(undelivered);

    let mut still_active: Vec<Value> = Vec::new();
    for (key, val) in records {
        if !key.starts_with("call:") || !val.is_object() {
            continue;
        }
        if val["conversationId"].as_str() != Some(conversation_id)
            || val["turnId"].as_str() != Some(turn_id)
        {
            continue;
        }
        let Some(sched) = val.get("schedule").and_then(Value::as_object) else {
            continue;
        };
        let ack = sched.get("ack").and_then(Value::as_str);
        if !matches!(ack, Some("running" | "queued")) {
            continue;
        }
        if val["status"].as_str() == Some("running") {
            still_active.push(json!({
                "callId": sched.get("callId").or_else(|| val.get("callId")),
                "callRef": val["callRef"],
                "name": val["name"],
                "status": if val["dispatchStarted"].as_bool() == Some(true) { "running" } else { "queued" },
            }));
        }
    }

    if settled_items.is_empty() && still_active.is_empty() {
        return Vec::new();
    }

    let short_turn = &turn_id[..turn_id.len().min(8)];
    let call_id = format!("sched_{short_turn}_{}_{}", settled_items.len(), still_active.len());

    let mut payload = serde_json::Map::new();
    if !settled_items.is_empty() {
        payload.insert("settled".into(), Value::Array(settled_items.clone()));
    }
    if !still_active.is_empty() {
        payload.insert("active".into(), Value::Array(still_active.clone()));
    }
    let payload_str = Value::Object(payload).to_string();

    let a_msg = json!({
        "role": "assistant",
        "content": "",
        "blocks": [],
        "synthetic": true,
        "toolCalls": [{
            "id": call_id,
            "name": "tool_scheduling_results",
            "arguments": json!({"settledCount": settled_items.len(), "activeCount": still_active.len()}).to_string(),
        }],
    });
    let mut t_msg = json!({
        "role": "tool",
        "callId": call_id,
        "name": "tool_scheduling_results",
        "synthetic": true,
        "content": payload_str,
    });
    if !extra_images.is_empty() {
        let mut combined = vec![json!({"type": "text", "text": t_msg["content"]})];
        combined.extend(extra_images);
        t_msg["parts"] = Value::Array(combined);
    }
    vec![a_msg, t_msg]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_schedule_content_prefers_legacy_and_excludes_running_receipt() {
        let legacy = json!({
            "status": "completed",
            "receiptContent": "new-receipt",
            "schedule": {"content": "legacy-content"}
        });
        assert_eq!(read_schedule_content(&legacy), "legacy-content");

        let v015 = json!({
            "status": "completed",
            "receiptContent": "settled-receipt",
            "schedule": {"ack": "running"}
        });
        assert_eq!(read_schedule_content(&v015), "settled-receipt");

        let still_running = json!({
            "status": "running",
            "receiptContent": "stale-or-ack-content",
            "schedule": {"ack": "running"}
        });
        assert_eq!(read_schedule_content(&still_running), "");
    }

    #[test]
    fn late_scheduling_row_budget_splits_and_keeps_single_item_progress() {
        // Case 1: 4 valid max-sized escape-heavy receipts (~195 KiB serialized each <= 262 KiB)
        // must split into <= 768 KiB rows and match preview selection count.
        let mut records = BTreeMap::new();
        let big = "\"\\\n\u{0000}x".repeat(15_000);
        assert!(serialized_inner_json_bytes(&big) <= crate::definitions::MAX_TOOL_OUTPUT_BYTES);
        for i in 0..4 {
            let cref = format!("c{i}");
            records.insert(
                format!("call:{cref}"),
                json!({
                    "callRef": cref,
                    "callId": format!("id_{i}"),
                    "conversationId": "main",
                    "turnId": "t1",
                    "name": "slow",
                    "status": "completed",
                    "receiptContent": big,
                    "receiptIsError": false,
                    "schedule": {"ack": "running", "terminalOrder": i as u64 + 1}
                }),
            );
        }
        let (call_updates, msgs, next_idx) =
            materialize_late_scheduling_results(&records, "main", "t1", "r1", 10);
        assert_eq!(msgs.len(), 2);
        assert_eq!(next_idx, 12);
        assert!(
            !call_updates.is_empty() && call_updates.len() < 4,
            "expected budgeted split, got {} items",
            call_updates.len()
        );
        let row_bytes = json!({"changes": call_updates, "msgs": msgs})
            .to_string()
            .len();
        assert!(
            row_bytes <= LATE_SCHEDULING_ROW_CAP_BYTES,
            "budgeted row must fit within 768 KiB, got {row_bytes}"
        );
        // Delivery preview MUST select the exact same subset count.
        let preview = build_scheduling_delivery_messages(&records, "main", "t1");
        let parsed: Value = serde_json::from_str(preview[1]["content"].as_str().unwrap()).unwrap();
        assert_eq!(
            parsed["settled"].as_array().unwrap().len(),
            call_updates.len()
        );

        // Case 2: Single-item forward progress guarantee even if one legacy item exceeds 768 KiB.
        let mut oversized = BTreeMap::new();
        oversized.insert(
            "call:c_huge".to_owned(),
            json!({
                "callRef": "c_huge",
                "callId": "id_huge",
                "conversationId": "main",
                "turnId": "t1",
                "name": "slow",
                "status": "completed",
                "receiptContent": "x".repeat(500_000),
                "receiptIsError": false,
                "schedule": {"ack": "running", "terminalOrder": 1}
            }),
        );
        let (huge_updates, huge_msgs, _) =
            materialize_late_scheduling_results(&oversized, "main", "t1", "r1", 20);
        assert_eq!(huge_updates.len(), 1);
        assert_eq!(huge_msgs.len(), 2);
    }
}
