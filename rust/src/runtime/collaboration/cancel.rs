//! Built-in `conversation_cancel` argument parser (strict descendant isolation in Layer 1).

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
