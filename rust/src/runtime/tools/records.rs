//! Tool CallRecord helpers and structured error receipts.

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
