//! Orthogonal Conversation, Turn, Message, Compaction, Inbox, PendingDirective, and SessionMeta records.

use std::collections::BTreeMap;

use serde_json::{Value, json};

pub(crate) const SESSION_META_KEY: &str = "session:meta";
pub(crate) const CONVERSATION_PREFIX: &str = "conversation:";
pub(crate) const DIRECTIVE_PREFIX: &str = "directive:";

pub(crate) fn conversation_key(cid: &str) -> String {
    format!("{CONVERSATION_PREFIX}{cid}")
}

pub(crate) fn message_key(cid: &str, index: u64) -> String {
    format!("conv:{cid}:msg:{index}")
}

pub(crate) fn turn_key(cid: &str, turn_id: &str) -> String {
    format!("conv:{cid}:turn:{turn_id}")
}

pub(crate) fn compaction_key(cid: &str) -> String {
    format!("conv:{cid}:compaction")
}

pub(crate) fn inbox_key(cid: &str, msg_id: &str) -> String {
    format!("conv:{cid}:inbox:{msg_id}")
}

pub(crate) fn pending_directive_key(cid: &str, req_id: &str) -> String {
    format!("conv:{cid}:pending-directive:{req_id}")
}

pub(crate) fn directive_key(cid: &str, req_id: &str) -> String {
    format!("{DIRECTIVE_PREFIX}{cid}:{req_id}")
}

pub(crate) fn parse_message_key(key: &str) -> Option<(&str, u64)> {
    let rest = key.strip_prefix("conv:")?;
    let (cid, idx_str) = rest.split_once(":msg:")?;
    if cid.is_empty() || cid.contains(':') {
        return None;
    }
    let idx = idx_str.parse::<u64>().ok()?;
    Some((cid, idx))
}

pub(crate) fn parse_turn_key(key: &str) -> Option<(&str, &str)> {
    let rest = key.strip_prefix("conv:")?;
    let (cid, tid) = rest.split_once(":turn:")?;
    if cid.is_empty() || tid.is_empty() || cid.contains(':') || tid.contains(':') {
        return None;
    }
    Some((cid, tid))
}

pub(crate) fn parse_inbox_key(key: &str) -> Option<(&str, &str)> {
    let rest = key.strip_prefix("conv:")?;
    let (cid, mid) = rest.split_once(":inbox:")?;
    if cid.is_empty() || mid.is_empty() || cid.contains(':') || mid.contains(':') {
        return None;
    }
    Some((cid, mid))
}

pub(crate) fn parse_compaction_key(key: &str) -> Option<&str> {
    let rest = key.strip_prefix("conv:")?;
    let cid = rest.strip_suffix(":compaction")?;
    if cid.is_empty() || cid.contains(':') {
        return None;
    }
    Some(cid)
}

pub(crate) fn parse_pending_directive_key(key: &str) -> Option<(&str, &str)> {
    let rest = key.strip_prefix("conv:")?;
    let (cid, req_id) = rest.split_once(":pending-directive:")?;
    if cid.is_empty() || req_id.is_empty() || cid.contains(':') {
        return None;
    }
    Some((cid, req_id))
}

pub(crate) fn session_meta_change(value: Value) -> Value {
    json!({"id": SESSION_META_KEY, "value": value})
}

pub(crate) fn conversation_change(value: Value) -> Value {
    let cid = value["conversationId"].as_str().unwrap_or_default().to_owned();
    json!({"id": conversation_key(&cid), "value": value})
}

pub(crate) fn message_change(cid: &str, value: Value) -> Value {
    let idx = value["index"].as_u64().unwrap_or_default();
    json!({"id": message_key(cid, idx), "value": value})
}

pub(crate) fn turn_change(value: Value) -> Value {
    let cid = value["conversationId"].as_str().unwrap_or_default().to_owned();
    let tid = value["turnId"].as_str().unwrap_or_default().to_owned();
    json!({"id": turn_key(&cid, &tid), "value": value})
}

pub(crate) fn compaction_change(cid: &str, value: Value) -> Value {
    json!({"id": compaction_key(cid), "value": value})
}

pub(crate) fn inbox_change(cid: &str, value: Value) -> Value {
    let mid = value["messageId"].as_str().unwrap_or_default().to_owned();
    json!({"id": inbox_key(cid, &mid), "value": value})
}

pub(crate) fn pending_directive_change(value: Value) -> Value {
    let cid = value["conversationId"].as_str().unwrap_or_default().to_owned();
    let rid = value["requestId"].as_str().unwrap_or_default().to_owned();
    json!({"id": pending_directive_key(&cid, &rid), "value": value})
}

pub(crate) fn directive_change(value: Value) -> Value {
    let cid = value["conversationId"].as_str().unwrap_or_default().to_owned();
    let rid = value["requestId"].as_str().unwrap_or_default().to_owned();
    json!({"id": directive_key(&cid, &rid), "value": value})
}

pub(crate) fn load_conversation_messages(records: &BTreeMap<String, Value>, cid: &str) -> Vec<Value> {
    let prefix = format!("conv:{cid}:msg:");
    let mut items: Vec<(u64, Value)> = records
        .iter()
        .filter_map(|(k, v)| {
            if !k.starts_with(&prefix) || !v.is_object() {
                return None;
            }
            let (parsed_cid, idx) = parse_message_key(k)?;
            if parsed_cid != cid {
                return None;
            }
            Some((idx, v.clone()))
        })
        .collect();
    items.sort_by_key(|(idx, _)| *idx);
    items.into_iter().map(|(_, v)| v).collect()
}

pub(crate) fn load_conversation_turns(records: &BTreeMap<String, Value>, cid: &str) -> Vec<Value> {
    let prefix = format!("conv:{cid}:turn:");
    let mut turns: Vec<Value> = records
        .iter()
        .filter_map(|(k, v)| {
            if k.starts_with(&prefix) && v.is_object() {
                Some(v.clone())
            } else {
                None
            }
        })
        .collect();
    turns.sort_by(|a, b| {
        let ka = (
            a["createdAt"].as_str().unwrap_or_default(),
            a["turnId"].as_str().unwrap_or_default(),
        );
        let kb = (
            b["createdAt"].as_str().unwrap_or_default(),
            b["turnId"].as_str().unwrap_or_default(),
        );
        ka.cmp(&kb)
    });
    turns
}

pub(crate) fn load_pending_directives(
    records: &BTreeMap<String, Value>,
    cid: Option<&str>,
    only_queued: bool,
) -> Vec<Value> {
    let mut items: Vec<Value> = records
        .iter()
        .filter_map(|(k, v)| {
            if !v.is_object() {
                return None;
            }
            let (pcid, _) = parse_pending_directive_key(k)?;
            if let Some(target) = cid
                && pcid != target
            {
                return None;
            }
            if only_queued && v["status"].as_str() != Some("queued") {
                return None;
            }
            Some(v.clone())
        })
        .collect();
    items.sort_by(|a, b| {
        let ka = (
            a["sequence"].as_u64().unwrap_or(0),
            a["createdAt"].as_str().unwrap_or_default(),
            a["requestId"].as_str().unwrap_or_default(),
        );
        let kb = (
            b["sequence"].as_u64().unwrap_or(0),
            b["createdAt"].as_str().unwrap_or_default(),
            b["requestId"].as_str().unwrap_or_default(),
        );
        ka.cmp(&kb)
    });
    items
}

pub(crate) fn load_compaction_view(records: &BTreeMap<String, Value>, cid: &str) -> Option<Value> {
    records
        .get(&compaction_key(cid))
        .filter(|v| v.is_object())
        .cloned()
}
