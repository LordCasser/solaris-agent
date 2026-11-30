//! Built-in `ask_user` tool definition, parser, and bounded timeout receipts (Layer 5).

use std::sync::Arc;

use serde_json::{Value, json};

use crate::definitions::ToolDefinition;
use crate::errors::{Error, Result};

pub(crate) const ASK_USER_TOOL_NAME: &str = "ask_user";

pub(crate) fn build_ask_user_tool() -> ToolDefinition {
    ToolDefinition {
        name: ASK_USER_TOOL_NAME.to_owned(),
        description: "Ask the human user a clarifying question or request a decision, optionally providing structured options.".to_owned(),
        parameters: json!({
            "type": "object",
            "required": ["question"],
            "properties": {
                "question": {"type": "string", "minLength": 1},
                "options": {"type": "array", "items": {"type": "string"}},
                "multiSelect": {"type": "boolean"},
                "timeoutMs": {"type": "integer", "minimum": 1},
                "responseSchema": {"type": "object"},
            }
        }),
        execute: Arc::new(|_, _| Box::pin(async { Ok(Value::Null) })),
        system: Some("ask-user".to_owned()),
        kind: None,
        group: None,
        delivery: None,
        usage_prompt: None,
        parse: None,
        to_model: None,
        to_model_parts: None,
        idempotent: false,
        replay: "unsafe".to_owned(),
        background: None,
        approval_policy: None,
    }
}

pub(crate) fn parse_ask_user_arguments(raw: &Value) -> Result<Value> {
    let obj = raw
        .as_object()
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let q = obj
        .get("question")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let mut out = json!({"question": q});
    if let Some(opts) = obj.get("options").filter(|v| !v.is_null()) {
        let arr = opts
            .as_array()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        if arr
            .iter()
            .any(|v| v.as_str().is_none_or(|s| s.is_empty()))
        {
            return Err(Error::new("invalid-arguments", 400));
        }
        out["options"] = Value::Array(arr.clone());
    }
    if let Some(ms) = obj.get("multiSelect").filter(|v| !v.is_null()) {
        if !ms.is_boolean() {
            return Err(Error::new("invalid-arguments", 400));
        }
        out["multiSelect"] = ms.clone();
    }
    if let Some(t) = obj.get("timeoutMs").filter(|v| !v.is_null()) {
        if t.as_u64().is_none_or(|v| v < 1) {
            return Err(Error::new("invalid-arguments", 400));
        }
        out["timeoutMs"] = t.clone();
    }
    if let Some(rs) = obj.get("responseSchema").filter(|v| !v.is_null()) {
        if !rs.is_object() {
            return Err(Error::new("invalid-arguments", 400));
        }
        out["responseSchema"] = rs.clone();
    }
    Ok(out)
}

pub(crate) fn ask_user_timeout_receipt() -> (String, bool, Value) {
    let payload = json!({
        "status": "timed_out",
        "notice": "The user did not respond before the ask_user timeout expired. Proceed using conservative reasonable defaults or summarize any remaining open items clearly."
    });
    (payload.to_string(), false, payload)
}

pub(crate) fn ask_user_fail_timeout_receipt() -> (String, bool, Value) {
    let payload = json!({
        "error": {
            "code": "ask-user-timed-out",
            "message": "The user did not respond before ask_user timed out."
        }
    });
    (payload.to_string(), true, payload)
}
