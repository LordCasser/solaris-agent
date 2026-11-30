//! Orthogonal closed message boundary derivation (zero open assistant tool calls).

use std::collections::{BTreeMap, HashSet};

use serde_json::Value;

use super::conversation::{
    CONVERSATION_PREFIX, load_conversation_messages, load_pending_directives, parse_turn_key,
};
use super::interaction::load_interactions;

/// Return `true` ONLY when the entire session is quiescent with zero open work.
pub(crate) fn point_ready(records: &BTreeMap<String, Value>) -> bool {
    let mut conv_ids: Vec<String> = Vec::new();
    for (key, val) in records {
        if !val.is_object() {
            continue;
        }
        if key.starts_with(CONVERSATION_PREFIX) {
            if val["lifecycle"].as_str() == Some("active") {
                return false;
            }
            if let Some(cid) = val["conversationId"].as_str() {
                conv_ids.push(cid.to_owned());
            }
        } else if key.contains(":turn:") && parse_turn_key(key).is_some() {
            if val["status"].as_str() == Some("running") {
                return false;
            }
        } else if key.starts_with("call:") && val["status"].as_str() == Some("running") {
            return false;
        }
    }

    if !load_interactions(records, None, Some("pending")).is_empty() {
        return false;
    }
    if !load_pending_directives(records, None, true).is_empty() {
        return false;
    }

    for cid in conv_ids {
        let msgs = load_conversation_messages(records, &cid);
        let mut open_refs: HashSet<String> = HashSet::new();
        for m in msgs {
            match m["role"].as_str() {
                Some("assistant") => {
                    if let Some(tcs) = m["toolCalls"].as_array() {
                        for tc in tcs {
                            if let Some(r) = tc["callRef"].as_str().or_else(|| tc["id"].as_str()) {
                                open_refs.insert(r.to_owned());
                            }
                        }
                    }
                }
                Some("tool") => {
                    if let Some(r) = m["callRef"].as_str().or_else(|| m["callId"].as_str()) {
                        open_refs.remove(r);
                    }
                }
                _ => {}
            }
        }
        if !open_refs.is_empty() {
            return false;
        }
    }
    true
}

/// Return the highest exclusive physical message index with zero open tool calls.
pub(crate) fn closed_boundary_index(messages: &[Value]) -> u64 {
    if messages.is_empty() {
        return 0;
    }
    let mut open_refs: HashSet<String> = HashSet::new();
    let mut last_closed: u64 = 0;
    for msg in messages {
        let idx = msg["index"].as_u64().unwrap_or(0);
        match msg["role"].as_str() {
            Some("assistant") => {
                if let Some(tcs) = msg["toolCalls"].as_array() {
                    for tc in tcs {
                        if let Some(cref) = tc["callRef"].as_str().or_else(|| tc["id"].as_str()) {
                            open_refs.insert(cref.to_owned());
                        }
                    }
                }
                if open_refs.is_empty() {
                    last_closed = idx + 1;
                }
            }
            Some("tool") => {
                if let Some(cref) = msg["callRef"].as_str().or_else(|| msg["callId"].as_str()) {
                    open_refs.remove(cref);
                }
                if open_refs.is_empty() {
                    last_closed = idx + 1;
                }
            }
            _ => {
                if open_refs.is_empty() {
                    last_closed = idx + 1;
                }
            }
        }
    }
    last_closed
}
