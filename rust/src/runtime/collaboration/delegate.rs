//! Built-in `conversation_delegate` argument parser (`1 delegation = 1 dedicated Turn`, Layer 3).

use std::collections::HashSet;

use serde_json::{Value, json};

use crate::errors::{Error, Result};

pub(crate) fn parse_delegate_arguments(raw: &Value) -> Result<Value> {
    let obj = raw
        .as_object()
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    for k in obj.keys() {
        if !matches!(k.as_str(), "targetId" | "prompt" | "artifactRefs") {
            return Err(Error::new("invalid-arguments", 400).with_details(json!({"field": k})));
        }
    }
    let target_id = obj
        .get("targetId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            Error::new("invalid-arguments", 400).with_details(json!({"field": "targetId"}))
        })?;
    let prompt = obj
        .get("prompt")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| {
            Error::new("invalid-arguments", 400).with_details(json!({"field": "prompt"}))
        })?;

    let mut out = json!({
        "targetId": target_id,
        "prompt": prompt,
    });

    // P1-4: Only validate JSON shape (`array` of `string` -> `400 invalid-arguments`) here;
    // `is_valid_artifact_ref` (`400 invalid-input`) runs in `delegate_conversation` Step 5
    // strictly AFTER `409 target-paused` and BEFORE `404 artifact-not-found` / `409 deadlock-detected`.
    if let Some(refs) = obj.get("artifactRefs").filter(|v| !v.is_null()) {
        let arr = refs.as_array().ok_or_else(|| {
            Error::new("invalid-arguments", 400).with_details(json!({"field": "artifactRefs"}))
        })?;
        let mut seen = HashSet::new();
        let mut dedup = Vec::with_capacity(arr.len());
        for item in arr {
            let Some(raw_s) = item.as_str() else {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "artifactRefs"})));
            };
            let s = raw_s.trim();
            if seen.insert(s.to_owned()) {
                dedup.push(json!(s));
            }
        }
        if !dedup.is_empty() {
            out["artifactRefs"] = Value::Array(dedup);
        }
    }

    Ok(out)
}
