//! Built-in `conversation_send` durable inbox delivery + artifact auth + atomic peer wake (Layer 3).

use std::collections::{BTreeMap, HashSet};

use serde_json::{Value, json};

use crate::runtime::collaboration::inbox::build_inbox_record;
use crate::runtime::tools::evidence::{
    find_accessible_artifact_producer_in_journal, is_valid_artifact_ref,
};
use crate::errors::{Error, Result};
use crate::records::conversation::inbox_change;
use crate::storage::Journal;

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
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| Error::new("invalid-input", 400))?;
            if !is_valid_artifact_ref(s) {
                return Err(Error::new("invalid-input", 400)
                    .with_details(json!({"field": "artifactRefs", "artifactRef": s})));
            }
            if seen.insert(s.to_owned()) {
                dedup.push(json!(s));
            }
        }
        out["artifactRefs"] = Value::Array(dedup);
    }
    Ok(out)
}

/// Validate target + artifact authorization and build the durable inbox change + optional wake plan.
pub(crate) fn prepare_conversation_send_locked(
    args: &Value,
    caller_id: &str,
    call_ref: &str,
    journal: &Journal,
) -> Result<(Value, String, String, Option<String>)> {
    let target_id = args["targetId"].as_str().unwrap_or_default();
    if target_id == caller_id {
        return Err(
            Error::new("self-target-forbidden", 400).with_details(json!({"conversationId": caller_id}))
        );
    }
    let target = journal
        .working_set()
        .get(&crate::records::conversation::conversation_key(target_id))
        .filter(|v| v.is_object())
        .ok_or_else(|| {
            Error::new("conversation-not-found", 404).with_details(json!({"conversationId": target_id}))
        })?;
    if target["lifecycle"].as_str() == Some("closed") {
        let retention = target["retention"].as_str().unwrap_or("persistent");
        let hint = if retention == "ephemeral" {
            format!(
                "Conversation '{target_id}' used ephemeral retention and permanently auto-closed when its turn ended. Do not retry conversation_send; use conversation_ask for read-only questions against its closed context, or conversation_spawn (with retention=\"persistent\" if follow-up turns are needed) for new work."
            )
        } else {
            format!(
                "Conversation '{target_id}' is permanently closed and cannot receive inbox messages. Do not retry conversation_send; use conversation_ask for read-only questions against its closed context, or conversation_spawn a new conversation for new work."
            )
        };
        let mut details = json!({
            "conversationId": target_id,
            "retention": retention,
            "canAsk": true,
            "hint": hint,
        });
        if let Some(ca) = target.get("closedAt").filter(|v| v.is_string()) {
            details["closedAt"] = ca.clone();
        }
        return Err(Error::new("target-closed", 409).with_details(details));
    }

    let artifact_refs: Option<Vec<String>> = args
        .get("artifactRefs")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        });
    let mut artifact_origins: BTreeMap<String, String> = BTreeMap::new();
    if let Some(ref refs) = artifact_refs {
        for r in refs {
            let Some((orig_call_ref, _)) =
                find_accessible_artifact_producer_in_journal(journal, caller_id, r)
            else {
                return Err(
                    Error::new("artifact-not-found", 404).with_details(json!({"artifactRef": r}))
                );
            };
            artifact_origins.insert(r.clone(), orig_call_ref);
        }
    }

    // Preserve the true original producer `callRef` on single/multi-hop handoff when artifactRefs
    // are attached; fall back to `call_ref` for plain text messages.
    let origin_source_call_ref = artifact_refs
        .as_ref()
        .and_then(|refs| refs.first())
        .and_then(|r| artifact_origins.get(r))
        .map(String::as_str)
        .unwrap_or(call_ref);

    let rec = build_inbox_record(
        caller_id,
        target_id,
        args["content"].as_str().unwrap_or_default(),
        artifact_refs.as_deref(),
        Some(origin_source_call_ref),
        if artifact_origins.is_empty() {
            None
        } else {
            Some(&artifact_origins)
        },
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
