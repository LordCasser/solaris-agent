//! Leaf helpers shared across runtime modules. No module state lives here.

use crate::core::storage::journal::Records;
use crate::{Error, Result};
use serde_json::Value;
use std::time::{SystemTime, UNIX_EPOCH};

pub(crate) fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
pub(crate) fn uid() -> String {
    uuid::Uuid::new_v4().to_string()
}
pub(crate) fn text(v: &Value) -> &str {
    v.as_str().unwrap_or_default()
}
pub(crate) fn number(v: &Value) -> u64 {
    v.as_u64().unwrap_or(0)
}
pub(crate) fn array(v: &Value) -> Vec<Value> {
    v.as_array().cloned().unwrap_or_default()
}
pub(crate) fn err(code: &str) -> Error {
    Error::new(code, 400)
}
pub(crate) fn principal(p: &Value) -> Result<()> {
    if ["id", "namespace", "scope"]
        .iter()
        .any(|k| text(&p[*k]).is_empty())
    {
        return Err(Error::new("unauthenticated", 401));
    }
    Ok(())
}
pub(crate) fn owned(a: &Value, b: &Value) -> bool {
    a["id"] == b["id"] && a["namespace"] == b["namespace"]
}
pub(crate) fn set(v: &Value, k: &str, value: Value) -> Value {
    let mut v = v.clone();
    v[k] = value;
    v
}
pub(crate) fn record(records: &Records, key: &str) -> Result<Value> {
    records
        .get(key)
        .cloned()
        .ok_or_else(|| Error::new("corrupt-session", 503))
}
