//! Built-in `conversation_cancel`, `conversation_close`, and `conversation_configure` argument parsers
//! (strict descendant isolation enforced in dispatch/session).

use serde_json::{Value, json};

use crate::definitions::{ConversationConfigurePatch, EffortOverride};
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
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    for key in obj.keys() {
        if key != "targetId" {
            return Err(Error::new("invalid-arguments", 400)
                .with_details(json!({"field": key, "reason": "unknown-property"})));
        }
    }
    let target_id = obj
        .get("targetId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            Error::new("invalid-arguments", 400)
                .with_details(json!({"field": "targetId", "reason": "must-be-non-empty-string"}))
        })?;
    Ok(json!({"targetId": target_id}))
}

pub(crate) fn parse_configure_arguments(raw: &Value) -> Result<(String, ConversationConfigurePatch)> {
    let obj = raw
        .as_object()
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    for key in obj.keys() {
        if !matches!(key.as_str(), "targetId" | "model" | "effort") {
            return Err(Error::new("invalid-arguments", 400)
                .with_details(json!({"field": key, "reason": "unknown-property"})));
        }
    }
    let target_id = obj
        .get("targetId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            Error::new("invalid-arguments", 400)
                .with_details(json!({"field": "targetId", "reason": "must-be-non-empty-string"}))
        })?;
    let mut patch = ConversationConfigurePatch::new();
    if let Some(mval) = obj.get("model") {
        let s = mval
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "model", "reason": "must-be-non-empty-string"}))
            })?;
        patch.model = Some(s.to_owned());
    }
    if let Some(eval) = obj.get("effort") {
        match eval {
            Value::Null => {
                patch.effort = EffortOverride::Clear;
            }
            Value::String(s) => {
                patch.effort = EffortOverride::Set(s.clone());
            }
            _ => {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "effort", "reason": "must-be-string-or-null"})));
            }
        }
    }
    if patch.is_empty() {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"reason": "at-least-one-field-required"})));
    }
    Ok((target_id.to_owned(), patch))
}
