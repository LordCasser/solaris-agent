//! Built-in `conversation_send` durable inbox delivery + artifact auth + atomic peer wake (Layer 3).

use std::collections::{BTreeMap, HashSet};

use serde_json::{Value, json};

use crate::runtime::collaboration::inbox::build_inbox_record;
use crate::runtime::tools::evidence::can_conversation_access_artifact;
use crate::errors::{Error, Result};
use crate::records::conversation::inbox_change;

pub(crate) fn parse_send_arguments(raw: &Value) -> Result<Value> {
    let obj = raw
        .as_object()
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let target_id = obj
        .get("targetId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;
    let content = obj
        .get("content")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| Error::new("invalid-arguments", 400))?;

    let mut out = json!({
        "targetId": target_id,
        "content": content,
        "autoWake": true,
        "wakeMode": "followUp",
    });
    if let Some(aw) = obj.get("autoWake").filter(|v| !v.is_null()) {
        let b = aw
            .as_bool()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        out["autoWake"] = json!(b);
    }
    if let Some(wm) = obj.get("wakeMode").filter(|v| !v.is_null()) {
        let s = wm
            .as_str()
            .filter(|s| matches!(*s, "followUp" | "steer"))
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        out["wakeMode"] = json!(s);
    }
    if let Some(refs) = obj.get("artifactRefs").filter(|v| !v.is_null()) {
        let arr = refs
            .as_array()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        let mut seen = HashSet::new();
        let mut dedup = Vec::new();
        for item in arr {
            let s = item
                .as_str()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::new("invalid-arguments", 400))?;
            if seen.insert(s.to_owned()) {
                dedup.push(json!(s));
            }
        }
        out["artifactRefs"] = Value::Array(dedup);
    }
    Ok(out)
}

/// P2-2: Check whether ANY call record matching `aref` (by callRef or content-addressed artifactRef)
/// is accessible to `caller_id`, preventing false denials when two conversations produce identical content.
fn caller_can_access_artifact_ref(
    records: &BTreeMap<String, Value>,
    caller_id: &str,
    aref: &str,
) -> bool {
    if let Some(direct) = records.get(&format!("call:{aref}")).filter(|v| v.is_object()) {
        return can_conversation_access_artifact(records, caller_id, direct);
    }
    for (k, v) in records {
        if !k.starts_with("call:") || !v.is_object() {
            continue;
        }
        if v["evidence"]["artifactRef"].as_str() == Some(aref)
            && can_conversation_access_artifact(records, caller_id, v)
        {
            return true;
        }
    }
    false
}

/// Validate target + artifact authorization and build the durable inbox change + optional wake plan (P0-7, P0-9).
pub(crate) fn prepare_conversation_send_locked(
    args: &Value,
    caller_id: &str,
    call_ref: &str,
    records: &BTreeMap<String, Value>,
) -> Result<(Value, String, String, Option<String>)> {
    let target_id = args["targetId"].as_str().unwrap_or_default();
    if target_id == caller_id {
        return Err(
            Error::new("self-target-forbidden", 400).with_details(json!({"conversationId": caller_id}))
        );
    }
    let target = records
        .get(&crate::records::conversation::conversation_key(target_id))
        .filter(|v| v.is_object())
        .ok_or_else(|| {
            Error::new("conversation-not-found", 404).with_details(json!({"conversationId": target_id}))
        })?;
    if target["lifecycle"].as_str() == Some("closed") {
        return Err(
            Error::new("target-closed", 409).with_details(json!({"conversationId": target_id}))
        );
    }

    let artifact_refs: Option<Vec<String>> = args
        .get("artifactRefs")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        });
    if let Some(ref refs) = artifact_refs {
        for r in refs {
            if !caller_can_access_artifact_ref(records, caller_id, r) {
                return Err(
                    Error::new("artifact-not-found", 404).with_details(json!({"artifactRef": r}))
                );
            }
        }
    }

    let rec = build_inbox_record(
        caller_id,
        target_id,
        args["content"].as_str().unwrap_or_default(),
        artifact_refs.as_deref(),
        Some(call_ref),
    );
    let msg_id = rec["messageId"].as_str().unwrap_or_default().to_owned();
    let change = inbox_change(target_id, rec);
    let wake_mode = if args["autoWake"].as_bool().unwrap_or(true) {
        Some(args["wakeMode"].as_str().unwrap_or("followUp").to_owned())
    } else {
        None
    };
    Ok((change, target_id.to_owned(), msg_id, wake_mode))
}
