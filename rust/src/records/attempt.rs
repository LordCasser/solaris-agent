//! Request and attempt record key/change builders and pure attempt usage aggregation.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use super::summary::{AttemptMeta, AttemptUsageMeta};

pub(crate) fn request_key(request_ref: &str) -> String {
    format!("request:{request_ref}")
}

pub(crate) fn request_change(record: Value) -> Value {
    let r = record["requestRef"].as_str().unwrap_or_default().to_owned();
    json!({"id": request_key(&r), "value": record})
}

pub(crate) fn attempt_key(request_ref: &str, number: u64) -> String {
    format!("attempt:{request_ref}:{number}")
}

pub(crate) fn attempt_change(record: Value) -> Value {
    let r = record["requestRef"].as_str().unwrap_or_default().to_owned();
    let n = record["number"].as_u64().unwrap_or(1);
    json!({"id": attempt_key(&r, n), "value": record})
}

#[derive(Default)]
struct UsageBucket {
    attempts: u64,
    input: u64,
    output: u64,
    cache_read: u64,
    cache_write: u64,
    reasoning: u64,
    total: u64,
}

impl UsageBucket {
    fn add_meta(&mut self, u: &AttemptUsageMeta) {
        self.attempts += 1;
        self.input += u.input;
        self.output += u.output;
        self.cache_read += u.cache_read;
        self.cache_write += u.cache_write;
        self.reasoning += u.reasoning;
        self.total += u.input + u.output;
    }

    fn to_json(&self) -> Value {
        json!({
            "attempts": self.attempts,
            "tokens": {
                "input": self.input,
                "output": self.output,
                "cacheRead": self.cache_read,
                "cacheWrite": self.cache_write,
                "reasoning": self.reasoning,
                "total": self.total,
            }
        })
    }
}

/// Zero-pread 5-dimensional usage aggregation over `SecondaryMetaIndex` `AttemptMeta` entries
/// across all physical branches.
pub(crate) fn project_usage_from_attempts<'a>(
    attempts: impl IntoIterator<Item = &'a AttemptMeta>,
    conversation_id: Option<&str>,
    turn_id: Option<&str>,
    commit_seq: u64,
) -> Value {
    let mut totals = UsageBucket::default();
    let mut by_conv: BTreeMap<String, UsageBucket> = BTreeMap::new();
    let mut by_model: BTreeMap<String, UsageBucket> = BTreeMap::new();
    let mut by_purpose: BTreeMap<String, UsageBucket> = BTreeMap::new();

    for att in attempts {
        if att.status != "succeeded" && !att.has_usage {
            continue;
        }
        let cid = att.conversation_id.as_deref();
        let tid = att.turn_id.as_deref();
        if let Some(target_cid) = conversation_id
            && cid != Some(target_cid)
        {
            continue;
        }
        if let Some(target_tid) = turn_id
            && tid != Some(target_tid)
        {
            continue;
        }
        totals.add_meta(&att.usage);
        if let Some(cid_str) = cid.filter(|s| !s.is_empty()) {
            by_conv
                .entry(cid_str.to_owned())
                .or_default()
                .add_meta(&att.usage);
        }
        if let Some(model_key) = att.model.as_deref().filter(|s| !s.is_empty()) {
            by_model
                .entry(model_key.to_owned())
                .or_default()
                .add_meta(&att.usage);
        }
        let purpose = att
            .purpose
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("turn");
        by_purpose
            .entry(purpose.to_owned())
            .or_default()
            .add_meta(&att.usage);
    }

    let by_conversation: Vec<Value> = by_conv
        .into_iter()
        .map(|(cid, b)| json!({"conversationId": cid, "usage": b.to_json()}))
        .collect();
    let by_model_list: Vec<Value> = by_model
        .into_iter()
        .map(|(m, b)| json!({"model": m, "usage": b.to_json()}))
        .collect();
    let by_purpose_list: Vec<Value> = by_purpose
        .into_iter()
        .map(|(p, b)| json!({"purpose": p, "usage": b.to_json()}))
        .collect();

    json!({
        "totals": totals.to_json(),
        "byConversation": by_conversation,
        "byModel": by_model_list,
        "byPurpose": by_purpose_list,
        "snapshot": {"commitSeq": commit_seq},
    })
}
