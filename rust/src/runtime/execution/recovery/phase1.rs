//! Crash recovery Phase 1 (locked): incomplete `subtree-close:*` BFS scan, pending HITL
//! offline-expiration/cancellation partitioning, orphaned running `call:*` 3-way classification,
//! and orphaned pending `attempt:*` failure settlement.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use serde_json::{Value, json};

use crate::errors::Result;
use crate::records::attempt::attempt_change;
use crate::records::conversation::{
    active_subtree_close_roots, children_of_in_records, conversation_key,
};
use crate::records::interaction::{interaction_change, load_interactions};
use crate::runtime::host::{SessionCore, SessionState};
use crate::runtime::interaction::{
    approval_timeout_receipt, ask_user_fail_timeout_receipt, ask_user_timeout_receipt,
};
use crate::runtime::tools::records::{call_change, error_content};
use crate::util::time::expired;

use super::hitl::load_interaction_record;

pub(super) struct Phase1RecoveryState {
    pub incomplete_close_roots: Vec<String>,
    pub forced_close_cids: HashSet<String>,
    pub unexpired_by_cid: HashMap<String, Vec<Value>>,
    pub updated_calls: HashMap<String, Value>,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_recovery_phase1_locked(
    core: &SessionCore,
    st: &mut SessionState,
    records_snap: &BTreeMap<String, Value>,
    live_running_cids: &HashSet<String>,
    root_cid: &str,
    stamp: &str,
    changes: &mut Vec<Value>,
    expired_hitl_recs: &mut Vec<Value>,
) -> Result<Phase1RecoveryState> {
    // 0. Scan incomplete durable `subtree-close:<root>` intents (status == "closing")
    // left by a mid-chunked-close crash, collecting all target roots + descendants via BFS
    // (`include_closed = true`). Strictly driven by `subtree-close:<root>` so legitimate
    // `persistent` children left behind by an `ephemeral` parent auto-close are NEVER touched!
    let incomplete_close_roots = active_subtree_close_roots(records_snap);
    let mut forced_close_cids: HashSet<String> = HashSet::new();
    for close_root in &incomplete_close_roots {
        let mut q = VecDeque::from([close_root.clone()]);
        let mut seen_sub = HashSet::from([close_root.clone()]);
        while let Some(cur) = q.pop_front() {
            if cur != root_cid && !live_running_cids.contains(&cur) {
                forced_close_cids.insert(cur.clone());
            }
            for child in children_of_in_records(records_snap, &cur, true) {
                if let Some(chid) = child["conversationId"].as_str()
                    && seen_sub.insert(chid.to_owned())
                {
                    q.push_back(chid.to_owned());
                }
            }
        }
    }

    // 1. Partition pending interactions into offline-expired vs unexpired-live!
    let pending_all: Vec<Value> = load_interactions(records_snap, None, Some("pending"))
        .into_iter()
        .filter(|r| {
            !live_running_cids.contains(r["conversationId"].as_str().unwrap_or_default())
        })
        .collect();

    let mut expired_ids: HashMap<String, Value> = HashMap::new();
    let mut unexpired_by_id: HashMap<String, Value> = HashMap::new();
    let mut unexpired_by_cid: HashMap<String, Vec<Value>> = HashMap::new();

    for rec in pending_all {
        let iid = rec["interactionId"].as_str().unwrap_or_default().to_owned();
        let cid = rec["conversationId"].as_str().unwrap_or_default().to_owned();
        let conv_already_closed = forced_close_cids.contains(&cid)
            || records_snap
                .get(&conversation_key(&cid))
                .is_some_and(|c| c["lifecycle"].as_str() == Some("closed"));
        if conv_already_closed {
            let mut canc_rec = rec;
            canc_rec["status"] = json!("cancelled");
            canc_rec["settledAt"] = json!(stamp);
            changes.push(interaction_change(canc_rec.clone()));
            expired_hitl_recs.push(canc_rec);
        } else if expired(rec["expiresAt"].as_str()) {
            let mut exp_rec = rec;
            exp_rec["status"] = json!("expired");
            exp_rec["settledAt"] = json!(stamp);
            changes.push(interaction_change(exp_rec.clone()));
            expired_ids.insert(iid, exp_rec.clone());
            expired_hitl_recs.push(exp_rec);
        } else {
            unexpired_by_id.insert(iid, rec.clone());
            unexpired_by_cid.entry(cid).or_default().push(rec);
        }
    }

    // 2. Repair running CallRecords
    let mut updated_calls: HashMap<String, Value> = HashMap::new();
    for (key, val) in records_snap {
        if !key.starts_with("call:") || !val.is_object() {
            continue;
        }
        let call_cid = val["conversationId"].as_str().unwrap_or_default();
        if live_running_cids.contains(call_cid) {
            continue;
        }
        if val["status"].as_str() != Some("running") {
            continue;
        }
        let iid = val["interactionId"].as_str();
        if let Some(i) = iid
            && unexpired_by_id.contains_key(i)
        {
            continue;
        }
        let call_conv_paused = !forced_close_cids.contains(call_cid)
            && records_snap
                .get(&conversation_key(call_cid))
                .is_some_and(|c| c["lifecycle"].as_str() == Some("paused"));
        let inter_on_disk = match iid {
            Some(i) => load_interaction_record(st, records_snap, i)?,
            None => None,
        };
        if call_conv_paused
            && inter_on_disk
                .as_ref()
                .is_some_and(|ir| ir["status"].as_str() == Some("resolved"))
        {
            continue;
        }
        let exp_inter_opt = iid
            .and_then(|i| expired_ids.get(i).cloned())
            .or_else(|| {
                inter_on_disk
                    .as_ref()
                    .filter(|ir| ir["status"].as_str() == Some("expired"))
                    .cloned()
            });
        let mut upd_call = val.clone();
        if let Some(exp_inter) = exp_inter_opt {
            if exp_inter["kind"].as_str() == Some("tool_approval") {
                upd_call["status"] = json!("failed");
                upd_call["error"] = json!({"code": "approval-timed-out"});
                upd_call["receiptContent"] = json!(approval_timeout_receipt());
                upd_call["receiptIsError"] = json!(true);
                upd_call["finishedAt"] = json!(stamp);
            } else {
                let tb = exp_inter["timeoutBehavior"]
                    .as_str()
                    .unwrap_or("return_timeout_notice");
                let (content, is_err, rval) = if tb == "fail_tool" {
                    ask_user_fail_timeout_receipt()
                } else {
                    ask_user_timeout_receipt()
                };
                upd_call["status"] = json!(if is_err { "failed" } else { "succeeded" });
                upd_call["receiptContent"] = json!(content);
                upd_call["receiptIsError"] = json!(is_err);
                if is_err {
                    upd_call["error"] = json!({"code": "ask-user-timed-out"});
                } else {
                    upd_call["evidence"] = json!({"value": rval});
                }
                upd_call["finishedAt"] = json!(stamp);
            }
        } else {
            let dispatched = val["dispatchStarted"].as_bool().unwrap_or(false);
            let tname = val["name"].as_str().unwrap_or_default();
            let replay_safe = core
                .surface_snapshot()
                .all_tools
                .get(tname)
                .is_some_and(|t| t.replay == "safe");
            if !dispatched {
                let msg = "Tool call was not executed before process crash.";
                upd_call["status"] = json!("not-executed");
                upd_call["error"] = json!({
                    "code": "not-executed",
                    "message": msg,
                });
                upd_call["receiptContent"] = json!(error_content("not-executed", Some(msg)));
            } else if replay_safe {
                let msg = "Tool call interrupted by process crash.";
                upd_call["status"] = json!("failed");
                upd_call["error"] = json!({
                    "code": "interrupted-by-crash",
                    "message": msg,
                });
                upd_call["receiptContent"] =
                    json!(error_content("interrupted-by-crash", Some(msg)));
            } else {
                let msg = "Non-idempotent tool call interrupted by process crash after dispatch; side effect uncertain.";
                upd_call["status"] = json!("failed");
                upd_call["error"] = json!({
                    "code": "interrupted-unknown",
                    "message": msg,
                    "effectUncertain": true,
                });
                upd_call["effectUncertain"] = json!(true);
                upd_call["receiptContent"] = json!(error_content("interrupted-unknown", Some(msg)));
            }
            upd_call["receiptIsError"] = json!(true);
            upd_call["finishedAt"] = json!(stamp);
        }
        let cref = upd_call["callRef"].as_str().unwrap_or_default().to_owned();
        updated_calls.insert(cref, upd_call.clone());
        changes.push(call_change(upd_call));
    }

    // 2.5. Settle any orphaned "pending" attempt:* records left by crash mid-stream -> "failed".
    for (key, val) in records_snap {
        if !key.starts_with("attempt:") || !val.is_object() {
            continue;
        }
        if val["status"].as_str() != Some("pending") {
            continue;
        }
        if let Some(acid) = val["conversationId"].as_str()
            && live_running_cids.contains(acid)
        {
            continue;
        }
        let mut upd_att = val.clone();
        upd_att["status"] = json!("failed");
        upd_att["error"] = json!({"code": "interrupted-by-crash"});
        upd_att["finishedAt"] = json!(stamp);
        changes.push(attempt_change(upd_att));
    }

    Ok(Phase1RecoveryState {
        incomplete_close_roots,
        forced_close_cids,
        unexpired_by_cid,
        updated_calls,
    })
}
