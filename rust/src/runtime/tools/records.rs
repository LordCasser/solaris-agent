//! Tool CallRecord helpers, structured error receipts, and schedule terminal ordering.

use std::collections::BTreeMap;

use serde_json::{Value, json};

pub(crate) fn call_key(call_ref: &str) -> String {
    format!("call:{call_ref}")
}

pub(crate) fn call_change(record: Value) -> Value {
    let cref = record["callRef"].as_str().unwrap_or_default().to_owned();
    json!({"id": call_key(&cref), "value": record})
}

pub(crate) fn error_content(code: &str, message: Option<&str>) -> String {
    let mut err = json!({"code": code});
    if let Some(m) = message {
        err["message"] = json!(m);
    }
    json!({"error": err}).to_string()
}

pub(crate) fn next_schedule_terminal_order(records: &BTreeMap<String, Value>, turn_id: &str) -> u64 {
    let mut highest = 0u64;
    for (k, v) in records {
        if !k.starts_with("call:") || v["turnId"].as_str() != Some(turn_id) {
            continue;
        }
        if let Some(order) = v["schedule"]["terminalOrder"].as_u64() {
            highest = highest.max(order);
        }
    }
    highest + 1
}
