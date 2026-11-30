//! Persistent HITL `interaction:<id>` records and loaders (Layer 5).

use std::collections::BTreeMap;

use serde_json::{Value, json};

pub(crate) const INTERACTION_PREFIX: &str = "interaction:";

pub(crate) fn interaction_key(interaction_id: &str) -> String {
    format!("{INTERACTION_PREFIX}{interaction_id}")
}

pub(crate) fn interaction_change(record: Value) -> Value {
    let id = record["interactionId"].as_str().unwrap_or_default().to_owned();
    json!({"id": interaction_key(&id), "value": record})
}

pub(crate) fn load_interactions(
    records: &BTreeMap<String, Value>,
    conversation_id: Option<&str>,
    status: Option<&str>,
) -> Vec<Value> {
    let mut out: Vec<Value> = records
        .iter()
        .filter_map(|(k, v)| {
            if !k.starts_with(INTERACTION_PREFIX) || !v.is_object() {
                return None;
            }
            if let Some(cid) = conversation_id
                && v["conversationId"].as_str() != Some(cid)
            {
                return None;
            }
            if let Some(st) = status
                && v["status"].as_str() != Some(st)
            {
                return None;
            }
            Some(v.clone())
        })
        .collect();
    out.sort_by(|a, b| {
        let ka = (
            a["createdAt"].as_str().unwrap_or_default(),
            a["interactionId"].as_str().unwrap_or_default(),
        );
        let kb = (
            b["createdAt"].as_str().unwrap_or_default(),
            b["interactionId"].as_str().unwrap_or_default(),
        );
        ka.cmp(&kb)
    });
    out
}
