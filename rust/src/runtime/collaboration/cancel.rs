//! Built-in `conversation_cancel` and `conversation_close` argument parsers
//! (strict descendant isolation enforced in dispatch).

use serde_json::{Value, json};

use crate::errors::{Error, Result};

pub(crate) fn parse_cancel_arguments(raw: &Value) -> Result<Value> {
    let obj = raw
        .as_object()
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let target_id = obj
        .get("targetId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    Ok(json!({"targetId": target_id}))
}

pub(crate) fn parse_close_arguments(raw: &Value) -> Result<Value> {
    let obj = raw
        .as_object()
        .ok_or_else(|| Error::new("invalid-tool-arguments", 400))?;
    for key in obj.keys() {
        if key != "targetId" {
            return Err(Error::new("invalid-tool-arguments", 400)
                .with_details(json!({"field": key, "reason": "unknown-property"})));
        }
    }
    let target_id = obj
        .get("targetId")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            Error::new("invalid-tool-arguments", 400)
                .with_details(json!({"field": "targetId", "reason": "must-be-non-empty-string"}))
        })?;
    Ok(json!({"targetId": target_id}))
}
