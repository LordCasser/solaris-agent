//! Durable per-conversation Inbox (`conv:<cid>:inbox:<msgId>`) and native `conversation_inbox_delivery` event draining (Layer 3).
//! Supports both peer-to-peer `conversation_send` and host-side `post_to_inbox` (with `coalesceKey` & `wake`).

use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::records::conversation::{inbox_change, load_queued_inbox};
use crate::records::interaction::load_interactions;
use crate::records::runtime_event::{EVENT_CONVERSATION_INBOX_DELIVERY, build_runtime_event_message};
use crate::util::ids::new_ref;
use crate::util::time::now;

pub(crate) fn build_inbox_record(
    sender_id: &str,
    target_id: &str,
    content: &str,
    artifact_refs: Option<&[String]>,
    call_ref: Option<&str>,
    artifact_origins: Option<&BTreeMap<String, String>>,
    wake: &str,
) -> Value {
    let mut rec = json!({
        "messageId": new_ref(),
        "fromConversationId": sender_id,
        "toConversationId": target_id,
        "content": content,
        "status": "queued",
        "wake": wake,
        "createdAt": now(),
    });
    if let Some(refs) = artifact_refs
        && !refs.is_empty()
    {
        rec["artifactRefs"] = json!(refs);
    }
    if let Some(cr) = call_ref {
        rec["sourceCallRef"] = json!(cr);
    }
    if let Some(origins) = artifact_origins
        && !origins.is_empty()
    {
        rec["artifactOrigins"] = json!(origins);
    }
    rec
}

fn merge_wake_mode(prev: &str, next: &str) -> &'static str {
    if prev == "always" || next == "always" {
        "always"
    } else if prev == "if_active" || next == "if_active" {
        "if_active"
    } else {
        "never"
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn build_or_coalesce_external_inbox_record(
    records: &BTreeMap<String, Value>,
    target_id: &str,
    source: &str,
    content: &str,
    data: Option<&Value>,
    artifact_refs: Option<&[String]>,
    source_call_ref: Option<&str>,
    artifact_origins: Option<&BTreeMap<String, String>>,
    coalesce_key: Option<&str>,
    wake: &str,
) -> (Value, bool, u64, String) {
    let stamp = now();
    if let Some(ck) = coalesce_key.filter(|k| !k.is_empty()) {
        for item in load_queued_inbox(records, target_id) {
            if item["coalesceKey"].as_str() == Some(ck) {
                let next_count = item["coalesceCount"].as_u64().unwrap_or(1) + 1;
                let prev_wake = item["wake"].as_str().unwrap_or("always");
                let merged_wake = merge_wake_mode(prev_wake, wake);
                let mut updated = item;
                updated["source"] = json!(source);
                updated["content"] = json!(content);
                updated["coalesceCount"] = json!(next_count);
                updated["updatedAt"] = json!(stamp);
                updated["wake"] = json!(merged_wake);
                match data.filter(|v| !v.is_null()) {
                    Some(d) => updated["data"] = d.clone(),
                    None => {
                        if let Some(obj) = updated.as_object_mut() {
                            obj.remove("data");
                        }
                    }
                }
                let mut merged_refs: Vec<String> = Vec::new();
                if let Some(prev_arr) = updated.get("artifactRefs").and_then(Value::as_array) {
                    for v in prev_arr {
                        if let Some(s) = v.as_str()
                            && !merged_refs.iter().any(|x| x == s)
                        {
                            merged_refs.push(s.to_owned());
                        }
                    }
                }
                if let Some(refs) = artifact_refs {
                    for s in refs {
                        if !merged_refs.iter().any(|x| x == s) {
                            merged_refs.push(s.clone());
                        }
                    }
                }
                if !merged_refs.is_empty() {
                    updated["artifactRefs"] = json!(merged_refs);
                } else if let Some(obj) = updated.as_object_mut() {
                    obj.remove("artifactRefs");
                }
                let mut merged_origins: BTreeMap<String, String> = BTreeMap::new();
                if let Some(prev_map) = updated.get("artifactOrigins").and_then(Value::as_object) {
                    for (k, v) in prev_map {
                        if let Some(s) = v.as_str()
                            && !s.is_empty()
                        {
                            merged_origins.insert(k.clone(), s.to_owned());
                        }
                    }
                }
                if let Some(origins) = artifact_origins {
                    for (k, v) in origins {
                        if !v.is_empty() {
                            merged_origins.entry(k.clone()).or_insert_with(|| v.clone());
                        }
                    }
                }
                if !merged_origins.is_empty() {
                    updated["artifactOrigins"] = json!(merged_origins);
                }
                let has_prev_scr = updated
                    .get("sourceCallRef")
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty());
                if !has_prev_scr {
                    if let Some(cr) = source_call_ref.filter(|s| !s.is_empty()) {
                        updated["sourceCallRef"] = json!(cr);
                    } else if let Some(first_origin) = merged_refs
                        .first()
                        .and_then(|r| merged_origins.get(r))
                        .map(String::as_str)
                    {
                        updated["sourceCallRef"] = json!(first_origin);
                    }
                }
                return (updated, true, next_count, merged_wake.to_owned());
            }
        }
    }

    let mut rec = json!({
        "messageId": new_ref(),
        "source": source,
        "toConversationId": target_id,
        "content": content,
        "status": "queued",
        "wake": wake,
        "coalesceCount": 1,
        "createdAt": stamp,
    });
    if let Some(ck) = coalesce_key.filter(|k| !k.is_empty()) {
        rec["coalesceKey"] = json!(ck);
    }
    if let Some(d) = data.filter(|v| !v.is_null()) {
        rec["data"] = d.clone();
    }
    if let Some(refs) = artifact_refs.filter(|r| !r.is_empty()) {
        rec["artifactRefs"] = json!(refs);
    }
    if let Some(cr) = source_call_ref.filter(|s| !s.is_empty()) {
        rec["sourceCallRef"] = json!(cr);
    }
    if let Some(origins) = artifact_origins.filter(|m| !m.is_empty()) {
        rec["artifactOrigins"] = json!(origins);
    }
    (rec, false, 1, wake.to_owned())
}

pub(crate) fn has_wakeable_inbox(records: &BTreeMap<String, Value>, cid: &str) -> bool {
    load_queued_inbox(records, cid)
        .into_iter()
        .any(|m| m["wake"].as_str() != Some("never"))
}

pub(crate) fn has_always_wake_inbox(records: &BTreeMap<String, Value>, cid: &str) -> bool {
    load_queued_inbox(records, cid)
        .into_iter()
        .any(|m| m["wake"].as_str().unwrap_or("always") == "always")
}

pub(crate) fn has_pending_ask_user(records: &BTreeMap<String, Value>, cid: &str) -> bool {
    load_interactions(records, Some(cid), Some("pending"))
        .iter()
        .any(|i| i["kind"].as_str() == Some("ask_user"))
}

/// Drain queued inbox messages into `delivered` inbox changes + native `role: "event"`
/// (`event: "conversation_inbox_delivery"`) messages.
pub(crate) fn drain_inbox_to_event_changes(
    records: &BTreeMap<String, Value>,
    cid: &str,
    mut next_msg_index: u64,
    turn_id: Option<&str>,
    request_id: Option<&str>,
) -> (Vec<Value>, Vec<Value>, u64) {
    let queued = load_queued_inbox(records, cid);
    if queued.is_empty() {
        return (Vec::new(), Vec::new(), next_msg_index);
    }
    let delivered_at = now();
    let mut inbox_changes = Vec::new();
    let mut msg_records = Vec::new();
    for item in queued {
        let mut updated = item.clone();
        updated["status"] = json!("delivered");
        updated["deliveredAt"] = json!(delivered_at);
        inbox_changes.push(inbox_change(cid, updated));

        let (meta, content_obj) = if let Some(source) = item.get("source").and_then(Value::as_str) {
            let mut m = json!({
                "messageId": item["messageId"],
                "source": source,
            });
            if let Some(ck) = item.get("coalesceKey").filter(|v| !v.is_null()) {
                m["coalesceKey"] = ck.clone();
            }
            if let Some(refs) = item.get("artifactRefs").filter(|v| !v.is_null()) {
                m["artifactRefs"] = refs.clone();
            }
            let mut body = json!({
                "source": source,
                "content": item["content"],
                "artifactRefs": item.get("artifactRefs").cloned().unwrap_or_else(|| json!([])),
            });
            if let Some(d) = item.get("data").filter(|v| !v.is_null()) {
                body["data"] = d.clone();
            }
            if let Some(cc) = item.get("coalesceCount").and_then(Value::as_u64) {
                body["coalesceCount"] = json!(cc);
            }
            (m, body)
        } else {
            let mut m = json!({
                "messageId": item["messageId"],
                "fromConversationId": item["fromConversationId"],
            });
            if let Some(refs) = item.get("artifactRefs").filter(|v| !v.is_null()) {
                m["artifactRefs"] = refs.clone();
            }
            let body = json!({
                "fromConversationId": item["fromConversationId"],
                "content": item["content"],
                "artifactRefs": item.get("artifactRefs").cloned().unwrap_or_else(|| json!([])),
            });
            (m, body)
        };
        let ev_msg = build_runtime_event_message(
            Some(next_msg_index),
            EVENT_CONVERSATION_INBOX_DELIVERY,
            content_obj.to_string(),
            Some(meta),
            None,
            turn_id,
            request_id,
            Some(&delivered_at),
        );
        next_msg_index += 1;
        msg_records.push(ev_msg);
    }
    (inbox_changes, msg_records, next_msg_index)
}
