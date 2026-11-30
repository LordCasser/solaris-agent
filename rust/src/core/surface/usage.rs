//! Read-only usage aggregation (`totals`, `byConversation`, `byModel`, `byPurpose`, `snapshot`).

use std::collections::BTreeMap;

use serde_json::{Value, json};

#[derive(Default)]
struct Bucket {
    attempts: u64,
    input: u64,
    output: u64,
    cache_read: u64,
    cache_write: u64,
    reasoning: u64,
    total: u64,
}

impl Bucket {
    fn add(&mut self, usage: &Value) {
        self.attempts += 1;
        let inp = usage["input"].as_u64().unwrap_or(0);
        let out = usage["output"].as_u64().unwrap_or(0);
        let cr = usage["cacheRead"].as_u64().unwrap_or(0);
        let cw = usage["cacheWrite"].as_u64().unwrap_or(0);
        let rs = usage["reasoning"].as_u64().unwrap_or(0);
        self.input += inp;
        self.output += out;
        self.cache_read += cr;
        self.cache_write += cw;
        self.reasoning += rs;
        self.total += inp + out;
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

pub(crate) fn project_usage(
    records: &BTreeMap<String, Value>,
    conversation_id: Option<&str>,
    turn_id: Option<&str>,
    commit_seq: u64,
) -> Value {
    let mut totals = Bucket::default();
    let mut by_conv: BTreeMap<String, Bucket> = BTreeMap::new();
    let mut by_model: BTreeMap<String, Bucket> = BTreeMap::new();
    let mut by_purpose: BTreeMap<String, Bucket> = BTreeMap::new();

    for (key, val) in records {
        if !key.starts_with("attempt:") || !val.is_object() {
            continue;
        }
        let status = val["status"].as_str().unwrap_or_default();
        let usage = val.get("usage").unwrap_or(&Value::Null);
        let has_usage = usage.as_object().is_some_and(|m| !m.is_empty());
        if status != "succeeded" && !has_usage {
            continue;
        }
        let cid = val["conversationId"].as_str();
        let tid = val["turnId"].as_str();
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
        totals.add(usage);
        if let Some(cid_str) = cid.filter(|s| !s.is_empty()) {
            by_conv.entry(cid_str.to_owned()).or_default().add(usage);
        }
        if let Some(model_key) = val["model"].as_str().filter(|s| !s.is_empty()) {
            by_model.entry(model_key.to_owned()).or_default().add(usage);
        }
        let purpose = val["purpose"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or("answer");
        by_purpose.entry(purpose.to_owned()).or_default().add(usage);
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
