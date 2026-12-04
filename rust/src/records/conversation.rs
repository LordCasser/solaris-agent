//! Orthogonal Conversation, Turn, Message, Compaction, Inbox, PendingDirective, and SessionMeta records.

use std::collections::{BTreeMap, HashSet};

use serde_json::{Value, json};

use crate::errors::{Error, Result};

/// Current persisted session schema version (`v0.9.0`).
pub const SESSION_SCHEMA_VERSION: u64 = 6;

pub(crate) const SESSION_META_KEY: &str = "session:meta";
pub(crate) const SESSION_OVERRIDES_KEY: &str = "session:overrides";
pub(crate) const CONVERSATION_PREFIX: &str = "conversation:";
pub(crate) const DIRECTIVE_PREFIX: &str = "directive:";

/// Canonical session root conversation ID from `session:meta`, with pre-v0.17.0 v6 disk fallback `"main"`.
pub(crate) fn root_conversation_id_from_meta(meta: &Value) -> &str {
    meta.get("rootConversationId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("main")
}

/// Canonical foreground conversation ID from `session:meta`, falling back to `root_conversation_id_from_meta`.
pub(crate) fn foreground_conversation_id_from_meta(meta: &Value) -> &str {
    meta.get("foregroundConversationId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| root_conversation_id_from_meta(meta))
}

/// Per-conversation neutral tool pool boundary persisted on `ConversationRecord.toolPool`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConversationToolPool {
    /// Fixed tool set: never auto-expands with dynamic `tool_groups` and cannot be widened by overrides.
    Locked { tools: Vec<String> },
    /// Dynamic tool pool: may subscribe to matching dynamic `tool_groups` and enable standby groups via overrides.
    /// On root conversations, `allowed_tools` and `allowed_groups` are `None` (follow live Profile).
    /// On delegated child conversations, both are materialized at spawn time to enforce monotonic convergence.
    Dynamic {
        allowed_tools: Option<Vec<String>>,
        allowed_groups: Option<Vec<String>>,
    },
}

impl ConversationToolPool {
    pub fn to_json(&self) -> Value {
        match self {
            ConversationToolPool::Locked { tools } => json!({
                "mode": "locked",
                "tools": tools,
            }),
            ConversationToolPool::Dynamic {
                allowed_tools,
                allowed_groups,
            } => {
                let mut obj = serde_json::Map::new();
                obj.insert("mode".to_owned(), json!("dynamic"));
                if let Some(tools) = allowed_tools {
                    obj.insert("allowedTools".to_owned(), json!(tools));
                }
                if let Some(groups) = allowed_groups {
                    obj.insert("allowedGroups".to_owned(), json!(groups));
                }
                Value::Object(obj)
            }
        }
    }

    pub fn from_json(value: &Value) -> Result<Self> {
        let obj = value
            .as_object()
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        match obj.get("mode").and_then(Value::as_str) {
            Some("locked") => {
                let arr = obj
                    .get("tools")
                    .and_then(Value::as_array)
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                let mut tools = Vec::with_capacity(arr.len());
                for item in arr {
                    let s = item
                        .as_str()
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    tools.push(s.to_owned());
                }
                Ok(ConversationToolPool::Locked { tools })
            }
            Some("dynamic") => {
                let allowed_tools = match obj.get("allowedTools") {
                    None | Some(Value::Null) => None,
                    Some(v) => {
                        let arr = v
                            .as_array()
                            .ok_or_else(|| Error::new("corrupt-session", 503))?;
                        let mut out = Vec::with_capacity(arr.len());
                        for item in arr {
                            let s = item
                                .as_str()
                                .ok_or_else(|| Error::new("corrupt-session", 503))?;
                            out.push(s.to_owned());
                        }
                        Some(out)
                    }
                };
                let allowed_groups = match obj.get("allowedGroups") {
                    None | Some(Value::Null) => None,
                    Some(v) => {
                        let arr = v
                            .as_array()
                            .ok_or_else(|| Error::new("corrupt-session", 503))?;
                        let mut out = Vec::with_capacity(arr.len());
                        for item in arr {
                            let s = item
                                .as_str()
                                .ok_or_else(|| Error::new("corrupt-session", 503))?;
                            out.push(s.to_owned());
                        }
                        Some(out)
                    }
                };
                Ok(ConversationToolPool::Dynamic {
                    allowed_tools,
                    allowed_groups,
                })
            }
            _ => Err(Error::new("corrupt-session", 503)),
        }
    }
}

/// Validate `session:meta.schemaVersion == SESSION_SCHEMA_VERSION` BEFORE parsing any `conversation:*` record.
pub(crate) fn validate_session_schema_version(records: &BTreeMap<String, Value>) -> Result<()> {
    let Some(meta) = records.get(SESSION_META_KEY).filter(|v| v.is_object()) else {
        return Err(Error::new("corrupt-session", 503));
    };
    let found = meta.get("schemaVersion").cloned().unwrap_or(Value::Null);
    if found.as_u64() != Some(SESSION_SCHEMA_VERSION) {
        return Err(
            Error::new("session-schema-unsupported", 409).with_details(json!({
                "found": found,
                "supported": SESSION_SCHEMA_VERSION,
            })),
        );
    }
    Ok(())
}

pub(crate) fn session_overrides_change(value: Value) -> Value {
    json!({"id": SESSION_OVERRIDES_KEY, "value": value})
}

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

/// Pure helper: return direct children of `parent_id` in the persisted conversation records.
pub(crate) fn children_of_in_records(
    records: &BTreeMap<String, Value>,
    parent_id: &str,
    include_closed: bool,
) -> Vec<Value> {
    let mut out = Vec::new();
    for (k, val) in records {
        if k.starts_with(CONVERSATION_PREFIX)
            && val.is_object()
            && val["parentId"].as_str() == Some(parent_id)
            && (include_closed || val["lifecycle"].as_str() != Some("closed"))
        {
            out.push(val.clone());
        }
    }
    out
}

/// Pure helper: true iff `target_id` is a STRICT descendant of `ancestor_id`.
pub(crate) fn is_descendant_in_records(
    records: &BTreeMap<String, Value>,
    ancestor_id: &str,
    target_id: &str,
) -> bool {
    if ancestor_id == target_id {
        return false;
    }
    let mut cur = records
        .get(&format!("{CONVERSATION_PREFIX}{target_id}"))
        .filter(|v| v.is_object());
    let mut seen: HashSet<String> = HashSet::new();
    while let Some(rec) = cur {
        let Some(pid) = rec["parentId"].as_str() else {
            return false;
        };
        if pid == ancestor_id {
            return true;
        }
        if !seen.insert(pid.to_owned()) {
            return false;
        }
        cur = records
            .get(&format!("{CONVERSATION_PREFIX}{pid}"))
            .filter(|v| v.is_object());
    }
    false
}
