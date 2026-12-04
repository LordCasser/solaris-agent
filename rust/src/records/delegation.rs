//! Durable `delegation:<callRef>` records, bounded outcome projection (`summary <= 4096 B`,
//! `output <= 8192 B`), and active-branch delegation query helpers (Schema v7, Layer 1).

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};

pub(crate) use crate::records::summary::DELEGATION_PREFIX;

pub(crate) const MAX_DELEGATION_SUMMARY_BYTES: usize = 4_096;
pub(crate) const MAX_DELEGATION_OUTPUT_BYTES: usize = 8_192;
pub(crate) const MAX_DELEGATION_ERROR_MESSAGE_BYTES: usize = 1_024;

pub(crate) fn delegation_key(call_ref: &str) -> String {
    format!("{DELEGATION_PREFIX}{call_ref}")
}

pub(crate) fn delegation_change(record: Value) -> Value {
    let dref = record["delegationRef"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    json!({"id": delegation_key(&dref), "value": record})
}

pub(crate) fn is_delegation_unsettled(status: &str) -> bool {
    matches!(status, "queued" | "running")
}

pub(crate) fn is_delegation_abnormal_or_paused(status: &str) -> bool {
    matches!(status, "failed" | "cancelled" | "closed" | "paused")
}

/// UTF-8 char-boundary safe byte prefix bounded to `<= max_bytes`.
pub(crate) fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_owned()
}

/// Construct a new `delegation:<callRef>` record for `conversation_spawn(prompt)` or `conversation_delegate`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_delegation_record(
    call_ref: &str,
    kind: &str,
    delegator_cid: &str,
    delegator_turn_id: &str,
    target_cid: &str,
    target_turn_id: Option<&str>,
    status: &str,
    artifact_refs: Option<&[String]>,
    producer_call_refs: Option<&BTreeMap<String, String>>,
    created_at: &str,
) -> Value {
    let mut rec = json!({
        "delegationRef": call_ref,
        "kind": kind,
        "delegatorConversationId": delegator_cid,
        "delegatorTurnId": delegator_turn_id,
        "targetConversationId": target_cid,
        "targetTurnId": target_turn_id,
        "status": status,
        "createdAt": created_at,
        "settledAt": Value::Null,
        "pauseReason": Value::Null,
        "outcome": Value::Null,
        "deliveredToDelegator": false,
        "observedByDelegator": false,
    });
    if let Some(refs) = artifact_refs
        && !refs.is_empty()
    {
        rec["artifactRefs"] = json!(refs);
    }
    if let Some(producers) = producer_call_refs
        && !producers.is_empty()
    {
        rec["producerCallRefs"] = json!(producers);
    }
    rec
}

/// Construct a bounded `completed` outcome for a delegated Turn:
/// - Plain text reply (`output_kind != "contract"` or no contract output): `summary <= 4096 B`, omits `output`.
/// - Structured contract (`submit_turn_output`): `output <= 8192 B` (degrading to `{"_truncated": true, "bytes": N}`
///   if exceeded), plus optional short `summary <= 4096 B` when non-empty assistant text exists.
pub(crate) fn build_completed_delegation_outcome(
    output_kind: &str,
    reply_text: &str,
    contract_output: Option<&Value>,
) -> Value {
    let mut out = Map::new();
    out.insert("status".into(), json!("completed"));
    if output_kind == "contract"
        && let Some(val) = contract_output
        && !val.is_null()
    {
        let ser = val.to_string();
        if ser.len() <= MAX_DELEGATION_OUTPUT_BYTES {
            out.insert("output".into(), val.clone());
        } else {
            out.insert(
                "output".into(),
                json!({
                    "_truncated": true,
                    "bytes": ser.len(),
                }),
            );
        }
        if !reply_text.trim().is_empty() {
            out.insert(
                "summary".into(),
                json!(truncate_utf8_bytes(reply_text, MAX_DELEGATION_SUMMARY_BYTES)),
            );
        }
    } else {
        out.insert(
            "summary".into(),
            json!(truncate_utf8_bytes(reply_text, MAX_DELEGATION_SUMMARY_BYTES)),
        );
    }
    Value::Object(out)
}

/// Construct a bounded terminal outcome for `failed | cancelled | closed | paused`.
pub(crate) fn build_terminal_delegation_outcome(
    status: &str,
    error: Option<&Value>,
    pause_reason: Option<&str>,
) -> Value {
    let mut out = Map::new();
    out.insert("status".into(), json!(status));
    if let Some(err) = error
        && !err.is_null()
    {
        let mut bounded_err = Map::new();
        if let Some(code) = err.get("code").and_then(Value::as_str) {
            bounded_err.insert("code".into(), json!(code));
        }
        if let Some(msg) = err.get("message").and_then(Value::as_str) {
            bounded_err.insert(
                "message".into(),
                json!(truncate_utf8_bytes(msg, MAX_DELEGATION_ERROR_MESSAGE_BYTES)),
            );
        }
        if !bounded_err.is_empty() {
            out.insert("error".into(), Value::Object(bounded_err));
        }
    }
    if let Some(pr) = pause_reason.filter(|s| !s.is_empty()) {
        out.insert("pauseReason".into(), json!(pr));
    }
    Value::Object(out)
}

/// Transition an unsettled `delegation:<callRef>` record into a terminal status in one pure step.
pub(crate) fn settle_delegation_record(
    rec: &Value,
    status: &str,
    outcome: Value,
    pause_reason: Option<&str>,
    settled_at: &str,
) -> Value {
    let mut upd = rec.clone();
    upd["status"] = json!(status);
    upd["settledAt"] = json!(settled_at);
    upd["outcome"] = outcome;
    if let Some(pr) = pause_reason.filter(|s| !s.is_empty()) {
        upd["pauseReason"] = json!(pr);
    }
    upd
}

/// Load all live `delegation:*` records from `working_set` sorted deterministically by `(createdAt, delegationRef)`.
pub(crate) fn load_all_delegations(records: &BTreeMap<String, Value>) -> Vec<Value> {
    let mut out: Vec<Value> = records
        .iter()
        .filter(|(k, v)| k.starts_with(DELEGATION_PREFIX) && v.is_object())
        .map(|(_, v)| v.clone())
        .collect();
    out.sort_by(|a, b| {
        let ka = (
            a["createdAt"].as_str().unwrap_or_default(),
            a["delegationRef"].as_str().unwrap_or_default(),
        );
        let kb = (
            b["createdAt"].as_str().unwrap_or_default(),
            b["delegationRef"].as_str().unwrap_or_default(),
        );
        ka.cmp(&kb)
    });
    out
}

/// Collect `(delegationRef, delegatorConversationId, targetConversationId)` for all unsettled
/// (`queued | running`) delegations whose delegator conversation is still active on `delegatorTurnId`
/// to synchronize `DependencyWaitGraph`.
pub(crate) fn collect_active_delegation_edges(
    records: &BTreeMap<String, Value>,
) -> Vec<(String, String, String)> {
    load_all_delegations(records)
        .into_iter()
        .filter(|d| is_delegation_unsettled(d["status"].as_str().unwrap_or_default()))
        .filter_map(|d| {
            let dref = d["delegationRef"].as_str()?.to_owned();
            let from = d["delegatorConversationId"].as_str()?.to_owned();
            let from_turn = d["delegatorTurnId"].as_str()?;
            let to = d["targetConversationId"].as_str()?.to_owned();
            if dref.is_empty() || from.is_empty() || to.is_empty() || from_turn.is_empty() {
                return None;
            }
            let del_conv = records.get(&crate::records::conversation::conversation_key(&from))?;
            if del_conv["lifecycle"].as_str() != Some("active") {
                return None;
            }
            let active_tid = del_conv
                .get("activeTurnId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty());
            if let Some(atid) = active_tid {
                if atid != from_turn {
                    return None;
                }
            } else if records
                .get(&crate::records::conversation::turn_key(&from, from_turn))
                .and_then(|t| t["status"].as_str())
                != Some("running")
            {
                return None;
            }
            Some((dref, from, to))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_outcome_bounds_summary_and_output() {
        let long_text = "测".repeat(2_000); // 6000 bytes
        let plain = build_completed_delegation_outcome("reply", &long_text, None);
        assert_eq!(plain["status"], "completed");
        assert!(plain.get("output").is_none());
        let sum = plain["summary"].as_str().unwrap();
        assert!(sum.len() <= MAX_DELEGATION_SUMMARY_BYTES);
        assert!(sum.len() >= MAX_DELEGATION_SUMMARY_BYTES - 3);

        let big_out = json!({"blob": "a".repeat(10_000)});
        let contract_big = build_completed_delegation_outcome("contract", "", Some(&big_out));
        assert_eq!(contract_big["output"]["_truncated"], json!(true));
        assert!(contract_big.get("summary").is_none());

        let small_out = json!({"ok": true});
        let contract_small = build_completed_delegation_outcome("contract", "short", Some(&small_out));
        assert_eq!(contract_small["output"], small_out);
        assert_eq!(contract_small["summary"], "short");
    }
}
