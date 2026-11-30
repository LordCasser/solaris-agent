//! Orthogonal closed message boundary derivation (zero open assistant tool calls).

use std::collections::HashSet;

use serde_json::Value;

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
