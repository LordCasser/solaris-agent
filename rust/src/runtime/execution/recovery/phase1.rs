//! Crash recovery Phase 1 (locked): incomplete `subtree-close:*` & `subtree-reparent:*` BFS scans,
//! pending HITL offline-expiration/cancellation partitioning, orphaned running `call:*` 3-way
//! classification, and orphaned pending `attempt:*` failure settlement.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

use serde_json::{Value, json};

use crate::errors::Result;
use crate::records::attempt::attempt_change;
use crate::records::conversation::{
    active_subtree_close_roots, active_subtree_reparents, children_of_in_records, conversation_key,
};
use crate::records::interaction::{interaction_change, load_interactions};
use crate::runtime::host::{SessionCore, SessionState};
use crate::runtime::interaction::{
    approval_denied_receipt, approval_timeout_receipt, ask_user_fail_timeout_receipt,
    ask_user_timeout_receipt,
};
use crate::runtime::tools::records::{call_change, error_content, is_persisted_call_replay_safe};
use crate::util::time::expired;

use super::hitl::load_interaction_record;

pub(super) struct Phase1RecoveryState {
    pub incomplete_close_roots: Vec<String>,
    pub forced_close_cids: HashSet<String>,
    pub incomplete_reparent_ids: Vec<String>,
    pub reparent_updates: HashMap<String, (Option<String>, u64, u64)>,
    pub reparent_bfs_order: Vec<String>,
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

    // 0.5. Scan incomplete durable `subtree-reparent:<targetId>` barriers (`status == "reparenting"`)
    // left by a crash after Batch 1 before Final Batch, running idempotent BFS depth/remainingDepth
    // tightening over all descendants (skipping already-matching nodes).
    let mut active_reparents = active_subtree_reparents(records_snap);
    active_reparents.sort_by(|a, b| {
        (a.1["newDepth"].as_u64().unwrap_or(0), &a.0)
            .cmp(&(b.1["newDepth"].as_u64().unwrap_or(0), &b.0))
    });
    let mut incomplete_reparent_ids: Vec<String> = Vec::with_capacity(active_reparents.len());
    let mut reparent_updates: HashMap<String, (Option<String>, u64, u64)> = HashMap::new();
    let mut reparent_bfs_order: Vec<String> = Vec::new();
    if !active_reparents.is_empty() {
        let surface_snap = core.surface_snapshot();
        let mut effective_rem: HashMap<String, u64> = HashMap::new();
        for (target_id, intent) in active_reparents {
            incomplete_reparent_ids.push(target_id.clone());
            let Some(target_rec) = records_snap
                .get(&conversation_key(&target_id))
                .filter(|v| v.is_object())
            else {
                continue;
            };
            let new_parent_id = intent["newParentId"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let target_depth = intent["newDepth"]
                .as_u64()
                .unwrap_or_else(|| target_rec["depth"].as_u64().unwrap_or(0));
            let target_rem = intent["newRemainingDepth"]
                .as_u64()
                .unwrap_or_else(|| target_rec["remainingDepth"].as_u64().unwrap_or(0));
            effective_rem.insert(target_id.clone(), target_rem);

            let cur_parent = target_rec["parentId"].as_str().map(str::to_owned);
            let target_parent_differs = new_parent_id.is_some() && cur_parent != new_parent_id;
            if target_parent_differs
                || target_rec["depth"].as_u64() != Some(target_depth)
                || target_rec["remainingDepth"].as_u64() != Some(target_rem)
            {
                if !reparent_updates.contains_key(&target_id) {
                    reparent_bfs_order.push(target_id.clone());
                }
                reparent_updates.insert(
                    target_id.clone(),
                    (new_parent_id.clone(), target_depth, target_rem),
                );
            }

            let mut bfs = VecDeque::from([(target_id.clone(), target_rem, target_depth)]);
            let mut seen_rep = HashSet::from([target_id]);
            while let Some((cur_id, parent_rem, parent_depth)) = bfs.pop_front() {
                for child in children_of_in_records(records_snap, &cur_id, true) {
                    let Some(ch_id) = child["conversationId"].as_str() else {
                        continue;
                    };
                    if !seen_rep.insert(ch_id.to_owned()) {
                        continue;
                    }
                    let pk = child["profileKey"].as_str().unwrap_or_default();
                    let own_max = surface_snap.profiles.get(pk).map(|p| {
                        p.delegation
                            .as_ref()
                            .map(|d| d.max_depth as u64)
                            .unwrap_or(0)
                    });
                    let new_depth = parent_depth + 1;
                    let old_rem = effective_rem
                        .get(ch_id)
                        .copied()
                        .unwrap_or_else(|| child["remainingDepth"].as_u64().unwrap_or(0));
                    let mut new_rem = old_rem.min(parent_rem.saturating_sub(1));
                    if let Some(om) = own_max {
                        new_rem = new_rem.min(om);
                    }
                    effective_rem.insert(ch_id.to_owned(), new_rem);

                    if child["depth"].as_u64() != Some(new_depth)
                        || child["remainingDepth"].as_u64() != Some(new_rem)
                    {
                        let keep_parent =
                            reparent_updates.get(ch_id).and_then(|(p, _, _)| p.clone());
                        if !reparent_updates.contains_key(ch_id) {
                            reparent_bfs_order.push(ch_id.to_owned());
                        }
                        reparent_updates
                            .insert(ch_id.to_owned(), (keep_parent, new_depth, new_rem));
                    }
                    bfs.push_back((ch_id.to_owned(), new_rem, new_depth));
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
        let call_conv_closed = forced_close_cids.contains(call_cid)
            || records_snap
                .get(&conversation_key(call_cid))
                .is_some_and(|c| c["lifecycle"].as_str() == Some("closed"));
        let call_conv_paused = !call_conv_closed
            && records_snap
                .get(&conversation_key(call_cid))
                .is_some_and(|c| c["lifecycle"].as_str() == Some("paused"));
        let inter_on_disk = match iid {
            Some(i) => load_interaction_record(st, records_snap, i)?,
            None => None,
        };
        let resolved_inter_opt = if !call_conv_closed {
            inter_on_disk
                .as_ref()
                .filter(|ir| ir["status"].as_str() == Some("resolved"))
        } else {
            None
        };
        if call_conv_paused && resolved_inter_opt.is_some() {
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
        if let Some(res_inter) = resolved_inter_opt
            && res_inter["kind"].as_str() == Some("ask_user")
        {
            let mut payload = json!({
                "status": "answered",
                "interactionId": res_inter["interactionId"]
                    .as_str()
                    .unwrap_or_else(|| iid.unwrap_or_default()),
            });
            if let Some(obj) = res_inter["resolution"].as_object() {
                for (k, v) in obj {
                    payload[k] = v.clone();
                }
            }
            upd_call["status"] = json!("succeeded");
            upd_call["receiptContent"] = json!(payload.to_string());
            upd_call["receiptIsError"] = json!(false);
            upd_call["evidence"] = json!({"value": payload});
            upd_call["finishedAt"] = json!(stamp);
        } else if let Some(res_inter) = resolved_inter_opt
            && res_inter["kind"].as_str() == Some("tool_approval")
            && res_inter["resolution"]["approved"].as_bool() == Some(false)
        {
            let reason = res_inter["resolution"]["reason"].as_str();
            let mut err_obj = json!({"code": "approval-denied"});
            if let Some(r) = reason {
                err_obj["message"] = json!(r);
            }
            upd_call["status"] = json!("failed");
            upd_call["error"] = err_obj;
            upd_call["receiptContent"] = json!(approval_denied_receipt(reason));
            upd_call["receiptIsError"] = json!(true);
            upd_call["finishedAt"] = json!(stamp);
        } else if let Some(exp_inter) = exp_inter_opt {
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
            let replay_safe = is_persisted_call_replay_safe(val);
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
        incomplete_reparent_ids,
        reparent_updates,
        reparent_bfs_order,
        unexpired_by_cid,
        updated_calls,
    })
}
