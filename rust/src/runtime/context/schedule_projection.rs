//! Scheduling history projection & durable BoundaryCommit materialization (Layer 2).

use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::runtime::tools::records::call_change;
use crate::records::synthetic::{build_synthetic_exchange, materialize_synthetic_pair};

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
    let mut settled_items = Vec::with_capacity(undelivered.len());
    let mut call_updates = Vec::with_capacity(undelivered.len());
    let mut extra_images: Vec<Value> = Vec::new();
    for rec in undelivered {
        let sched = rec["schedule"].as_object();
        let status = rec["status"].as_str().unwrap_or_default();
        let content = sched
            .and_then(|s| s.get("content").and_then(Value::as_str))
            .or_else(|| rec["receiptContent"].as_str())
            .unwrap_or("");
        let is_err = rec["receiptIsError"]
            .as_bool()
            .unwrap_or(matches!(status, "failed" | "not-executed"));
        if !is_err
            && let Some(parts) = rec.get("receiptParts").and_then(Value::as_array)
        {
            for p in parts {
                if p["type"].as_str() == Some("image") {
                    extra_images.push(p.clone());
                }
            }
        }
        settled_items.push(json!({
            "callId": sched.and_then(|s| s.get("callId")).or_else(|| rec.get("callId")),
            "callRef": rec["callRef"],
            "name": rec["name"],
            "status": status,
            "content": content,
            "isError": is_err,
        }));
        let mut upd = rec.clone();
        if let Some(obj) = upd["schedule"].as_object_mut() {
            obj.insert("delivered".to_owned(), json!(true));
        }
        call_updates.push(call_change(upd));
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
    let mut late_settled: Vec<(u64, String, Value, Option<Vec<Value>>)> = Vec::new();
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
        let status = val["status"].as_str().unwrap_or_default();
        if status == "running" {
            still_active.push(json!({
                "callId": sched.get("callId").or_else(|| val.get("callId")),
                "callRef": val["callRef"],
                "name": val["name"],
                "status": if val["dispatchStarted"].as_bool() == Some(true) { "running" } else { "queued" },
            }));
        } else if sched.get("delivered").and_then(Value::as_bool) != Some(true) {
            let order = sched
                .get("terminalOrder")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let cref = val["callRef"].as_str().unwrap_or_default().to_owned();
            let content = sched
                .get("content")
                .and_then(Value::as_str)
                .or_else(|| val["receiptContent"].as_str())
                .unwrap_or("");
            let is_err = val["receiptIsError"]
                .as_bool()
                .unwrap_or(matches!(status, "failed" | "not-executed"));
            let rparts = val
                .get("receiptParts")
                .and_then(Value::as_array)
                .cloned()
                .filter(|_| !is_err);
            late_settled.push((
                order,
                cref.clone(),
                json!({
                    "callId": sched.get("callId").or_else(|| val.get("callId")),
                    "callRef": cref,
                    "name": val["name"],
                    "status": status,
                    "content": content,
                    "isError": is_err,
                }),
                rparts,
            ));
        }
    }

    if late_settled.is_empty() && still_active.is_empty() {
        return Vec::new();
    }

    late_settled.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
    let mut extra_images: Vec<Value> = Vec::new();
    let mut settled_items: Vec<Value> = Vec::with_capacity(late_settled.len());
    for (_, _, v, rparts) in late_settled {
        settled_items.push(v);
        if let Some(parts) = rparts {
            for p in parts {
                if p["type"].as_str() == Some("image") {
                    extra_images.push(p);
                }
            }
        }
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
