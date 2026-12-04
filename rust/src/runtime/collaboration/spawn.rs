//! Built-in `conversation_spawn` argument parser (Layer 1/3).

use serde_json::{Value, json};

use crate::definitions::skill::is_valid_skill_id;
use crate::errors::{Error, Result};

pub(crate) fn parse_spawn_arguments(raw: &Value) -> Result<Value> {
    let obj = raw
        .as_object()
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    // P1-1: Confused Deputy protection — `metadata` (and any undeclared property) is strictly forbidden
    // in LLM `conversation_spawn`; child conversations inherit parent host `metadata` read-only!
    for k in obj.keys() {
        if !matches!(
            k.as_str(),
            "profileId"
                | "conversationId"
                | "retention"
                | "initialMessage"
                | "prompt"
                | "remainingDepth"
                | "allowAskUser"
                | "tools"
                | "skills"
                | "model"
                | "effort"
                | "instructions"
        ) {
            return Err(Error::new("invalid-arguments", 400).with_details(json!({"field": k})));
        }
    }
    let profile_id = obj
        .get("profileId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let mut out = json!({"profileId": profile_id});
    if let Some(cid) = obj.get("conversationId").filter(|v| !v.is_null()) {
        let s = cid
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        out["conversationId"] = json!(s);
    }
    if let Some(ret) = obj.get("retention").filter(|v| !v.is_null()) {
        let s = ret
            .as_str()
            .filter(|s| matches!(*s, "persistent" | "ephemeral"))
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        out["retention"] = json!(s);
    }
    if let Some(init) = obj.get("initialMessage").filter(|v| !v.is_null()) {
        let s = init
            .as_str()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        out["initialMessage"] = json!(s);
    } else if let Some(prompt) = obj.get("prompt").filter(|v| !v.is_null()) {
        let s = prompt
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        out["initialMessage"] = json!(s);
    }
    if let Some(rem) = obj.get("remainingDepth").filter(|v| !v.is_null()) {
        let n = rem
            .as_u64()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        out["remainingDepth"] = json!(n);
    }
    if let Some(ask) = obj.get("allowAskUser").filter(|v| !v.is_null()) {
        let b = ask
            .as_bool()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        out["allowAskUser"] = json!(b);
    }
    if let Some(tools) = obj.get("tools").filter(|v| !v.is_null()) {
        let arr = tools
            .as_array()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        if arr.iter().any(|v| !v.is_string()) {
            return Err(Error::new("invalid-arguments", 400));
        }
        out["tools"] = Value::Array(arr.clone());
    }
    if let Some(skills) = obj.get("skills").filter(|v| !v.is_null()) {
        let arr = skills
            .as_array()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        if arr.len() > 64 {
            return Err(Error::new("invalid-arguments", 400)
                .with_details(json!({"field": "skills", "maxItems": 64})));
        }
        for v in arr {
            if !v.as_str().is_some_and(is_valid_skill_id) {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "skills"})));
            }
        }
        out["skills"] = Value::Array(arr.clone());
    }
    if let Some(model) = obj.get("model") {
        let s = model
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::new("invalid-arguments", 400).with_details(json!({"field": "model"}))
            })?;
        out["model"] = json!(s);
    }
    if let Some(effort) = obj.get("effort") {
        match effort {
            Value::Null => {
                out["effort"] = Value::Null;
            }
            Value::String(s) => {
                out["effort"] = json!(s);
            }
            _ => {
                return Err(
                    Error::new("invalid-arguments", 400).with_details(json!({"field": "effort"}))
                );
            }
        }
    }
    if let Some(inst) = obj.get("instructions").filter(|v| !v.is_null()) {
        let s = inst
            .as_str()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        out["instructions"] = json!(s);
    }
    Ok(out)
}
