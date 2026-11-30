//! Request and attempt record key/change builders.

use serde_json::{Value, json};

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
