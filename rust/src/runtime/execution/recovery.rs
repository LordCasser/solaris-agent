//! Two-phase explicit `recover()` convergence: settles offline-expired HITL interactions,
//! repairs orphaned running CallRecords/TurnRecords/Attempts, pairs missing tool receipts,
//! re-arms unexpired HITL timers, and resumes recoverable turns.

mod interactions;

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::errors::Result;
use crate::records::attempt::attempt_change;
use crate::records::conversation::{
    CONVERSATION_PREFIX, active_subtree_close_roots, children_of_in_records,
    compact_cancelled_pending_directive, conversation_change, conversation_key,
    load_conversation_turns, load_pending_directives, message_change, parse_message_key,
    pending_directive_change, subtree_close_completed_change, turn_change, turn_key,
};
use crate::records::delegation::{
    build_terminal_delegation_outcome, collect_active_delegation_edges, delegation_change,
    settle_delegations_for_target_turn_locked, settle_delegations_on_pause_locked,
};
use crate::records::interaction::{interaction_change, interaction_key, load_interactions};
use crate::records::runtime_event::materialize_staged_events_into_changes;
use crate::records::summary::DELEGATION_PREFIX;
use crate::runtime::collaboration::inbox::has_always_wake_inbox;
use crate::runtime::host::{BoundedSettlementPlan, SessionCore};
use crate::runtime::interaction::{
    approval_timeout_receipt, ask_user_fail_timeout_receipt, ask_user_timeout_receipt,
};
use crate::runtime::tools::records::{call_change, error_content};
use crate::util::ids::new_ref;
use crate::util::time::{expired, now};

use super::turn_driver::{ExecutionHost, RecoveredPendingCall};

/// Look up an `interaction:<iid>` record from `working_set` (pending) OR on-demand journal `pread`
/// (settled: `resolved`/`expired`/`cancelled`, which are evicted from `working_set` upon settlement).
fn load_interaction_record(
    st: &mut crate::runtime::host::SessionState,
    records_snap: &BTreeMap<String, Value>,
    iid: &str,
) -> Result<Option<Value>> {
    let key = interaction_key(iid);
    if let Some(v) = records_snap.get(&key).filter(|v| v.is_object()) {
        return Ok(Some(v.clone()));
    }
    Ok(st.journal.get_record(&key)?.filter(|v| v.is_object()))
}

/// Crash-recovery double-delivery guard: whenever recovery synchronously pairs an unpaired
/// `call:<ref>` whose `schedule.ack` was already persisted, mark `schedule.delivered = true`
/// on that settled record (updating any in-batch change in place to avoid duplicate IDs).
fn mark_ack_call_delivered_in_changes(changes: &mut Vec<Value>, call_obj: Option<&Value>) {
    let Some(co) = call_obj else {
        return;
    };
    let needs_mark = co
        .get("schedule")
        .and_then(Value::as_object)
        .is_some_and(|s| {
            matches!(s.get("ack").and_then(Value::as_str), Some("running" | "queued"))
                && s.get("delivered").and_then(Value::as_bool) != Some(true)
        });
    if !needs_mark {
        return;
    }
    let Some(cref) = co["callRef"].as_str().filter(|s| !s.is_empty()) else {
        return;
    };
    let key = format!("call:{cref}");
    let mut upd = co.clone();
    if let Some(sched) = upd["schedule"].as_object_mut() {
        sched.insert("delivered".to_owned(), json!(true));
    }
    if let Some(existing_ch) = changes.iter_mut().find(|ch| ch["id"].as_str() == Some(&key)) {
        existing_ch["value"] = upd;
    } else {
        changes.push(call_change(upd));
    }
}

/// Settle any offline-expired (or, when `cancel_all` is true, ALL) pending HITL interactions,
/// settle their corresponding running `call:*` records, and pair all non-live unpaired
/// `assistant(toolCalls)` receipts BEFORE resuming a `paused` conversation (P0-4, R2-P0-2).
///
/// When `!cancel_all`, both unexpired `pending` HITL AND already-`resolved` HITL attached to
/// unpaired `running` `call:*` records are preserved from crash overwrite; when `attach_live`
/// is true, live pending items are re-attached via `InteractionChannel` and already-resolved
/// items are returned with pre-populated `watch::channel(Some(resolved_inter)).1` receivers.
/// When `cancel_all` is true (`interrupt(cancel_running_tools=true)`), an already-`resolved`
/// `ask_user` preserves its authoritative human answer receipt (matching `builtins.rs`), while
/// undispatched `tool_approval` and remaining calls are settled as `cancelled`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare_paused_hitl_before_resume_locked(
    st: &mut crate::runtime::host::SessionState,
    interactions: &crate::runtime::interaction::InteractionChannel,
    surface: &crate::surface::HostSurfaceSnapshot,
    cid: &str,
    fallback_tid: &str,
    fallback_rid: &str,
    stamp: &str,
    cancel_all: bool,
    attach_live: bool,
    cursor: &mut u64,
    changes: &mut Vec<Value>,
    settled_hitl: &mut Vec<Value>,
) -> Result<Option<Vec<RecoveredPendingCall>>> {
    let records_snap = st.journal.working_set().clone();
    let unpaired_indices = st.journal.unpaired_assistant_msg_indices(cid);
    let mut paired_refs: HashSet<String> = if unpaired_indices.is_empty() {
        HashSet::new()
    } else {
        st.journal
            .active_conversation_messages_meta(cid)
            .map(|slots| {
                slots
                    .values()
                    .filter(|s| s.meta.role == "tool")
                    .filter_map(|s| s.meta.call_ref.clone())
                    .collect()
            })
            .unwrap_or_default()
    };
    let mut unpaired_msgs: Vec<Value> = Vec::with_capacity(unpaired_indices.len());
    let mut unpaired_call_refs: HashSet<String> = HashSet::new();
    for (idx, seq) in &unpaired_indices {
        let Some(m) = st.journal.read_message_at_seq(cid, *idx, *seq)? else {
            continue;
        };
        if m["role"].as_str() == Some("assistant")
            && let Some(tcs) = m["toolCalls"].as_array()
        {
            for tc in tcs {
                if let Some(cref) = tc["callRef"].as_str()
                    && !paired_refs.contains(cref)
                {
                    unpaired_call_refs.insert(cref.to_owned());
                }
            }
        }
        unpaired_msgs.push(m);
    }

    let pending = load_interactions(&records_snap, Some(cid), Some("pending"));
    let mut cancelled_ids: HashSet<String> = HashSet::new();
    let mut expired_ids: HashMap<String, Value> = HashMap::new();
    let mut live_pending: Vec<Value> = Vec::new();

    for rec in pending {
        let iid = rec["interactionId"].as_str().unwrap_or_default().to_owned();
        if cancel_all {
            let mut canc = rec;
            canc["status"] = json!("cancelled");
            canc["settledAt"] = json!(stamp);
            changes.push(interaction_change(canc.clone()));
            settled_hitl.push(canc);
            cancelled_ids.insert(iid);
        } else if expired(rec["expiresAt"].as_str()) {
            let mut exp_rec = rec;
            exp_rec["status"] = json!("expired");
            exp_rec["settledAt"] = json!(stamp);
            changes.push(interaction_change(exp_rec.clone()));
            settled_hitl.push(exp_rec.clone());
            expired_ids.insert(iid, exp_rec);
        } else {
            live_pending.push(rec);
        }
    }

    let live_iids: HashSet<String> = live_pending
        .iter()
        .filter_map(|p| p["interactionId"].as_str().map(str::to_owned))
        .collect();
    let live_call_refs: HashSet<String> = live_pending
        .iter()
        .filter_map(|p| p["callRef"].as_str().map(str::to_owned))
        .collect();

    // R2-P0-2: When `!cancel_all`, preserve already-`resolved` HITL interactions attached to
    // unpaired `running` `call:*` records so `resume()` / `directive()` feed their authoritative
    // resolution through `resume_recovered_interactions` instead of overwriting them as crashed.
    let mut resolved_unpaired: Vec<(Value, Value)> = Vec::new();
    let mut resolved_call_refs: HashSet<String> = HashSet::new();
    if !cancel_all {
        for m in &unpaired_msgs {
            if m["role"].as_str() == Some("assistant")
                && let Some(tcs) = m["toolCalls"].as_array()
            {
                for tc in tcs {
                    let Some(cref) = tc["callRef"].as_str() else {
                        continue;
                    };
                    if !unpaired_call_refs.contains(cref)
                        || live_call_refs.contains(cref)
                        || resolved_call_refs.contains(cref)
                    {
                        continue;
                    }
                    if let Some(c_obj) = records_snap.get(&format!("call:{cref}")).filter(|v| {
                        v.is_object()
                            && v["conversationId"].as_str() == Some(cid)
                            && v["status"].as_str() == Some("running")
                    }) && let Some(iid) = c_obj["interactionId"].as_str()
                        && let Some(res_inter) = load_interaction_record(st, &records_snap, iid)?
                            .filter(|v| v["status"].as_str() == Some("resolved"))
                    {
                        resolved_call_refs.insert(cref.to_owned());
                        resolved_unpaired.push((c_obj.clone(), res_inter));
                    }
                }
            }
        }
    }

    let mut updated_calls: HashMap<String, Value> = HashMap::new();
    for (key, val) in &records_snap {
        if !key.starts_with("call:") || !val.is_object() {
            continue;
        }
        if val["conversationId"].as_str() != Some(cid) || val["status"].as_str() != Some("running") {
            continue;
        }
        let cref_val = val["callRef"].as_str().unwrap_or_default();
        let iid = val["interactionId"].as_str();
        if let Some(i) = iid
            && live_iids.contains(i)
        {
            continue;
        }
        if resolved_call_refs.contains(cref_val) {
            continue;
        }
        let inter_on_disk = match iid {
            Some(i) => load_interaction_record(st, &records_snap, i)?,
            None => None,
        };
        let exp_inter_opt = iid
            .and_then(|i| expired_ids.get(i).cloned())
            .or_else(|| {
                inter_on_disk
                    .as_ref()
                    .filter(|ir| ir["status"].as_str() == Some("expired"))
                    .cloned()
            });
        let resolved_ask_opt = if cancel_all {
            inter_on_disk
                .as_ref()
                .filter(|ir| {
                    ir["status"].as_str() == Some("resolved")
                        && ir["kind"].as_str() == Some("ask_user")
                })
                .cloned()
        } else {
            None
        };
        let mut upd_call = val.clone();
        if let Some(i) = iid
            && cancelled_ids.contains(i)
        {
            let msg = "Tool call cancelled by interrupt.";
            upd_call["status"] = json!("failed");
            upd_call["error"] = json!({"code": "cancelled", "message": msg});
            upd_call["receiptContent"] = json!(error_content("cancelled", Some(msg)));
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
        } else if let Some(res_inter) = resolved_ask_opt {
            // R2-P0-2: Under `interrupt(cancel_running_tools=true)`, an already-`200 OK` resolved
            // `ask_user` preserves its authoritative human answer receipt (consistent with `builtins.rs`).
            let mut payload = json!({
                "status": "answered",
                "interactionId": iid.unwrap_or_default(),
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
        } else if cancel_all {
            let msg = "Tool call cancelled by interrupt.";
            upd_call["status"] = json!("failed");
            upd_call["error"] = json!({"code": "cancelled", "message": msg});
            upd_call["receiptContent"] = json!(error_content("cancelled", Some(msg)));
            upd_call["receiptIsError"] = json!(true);
            upd_call["finishedAt"] = json!(stamp);
        } else {
            let dispatched = val["dispatchStarted"].as_bool().unwrap_or(false);
            let tname = val["name"].as_str().unwrap_or_default();
            let replay_safe = surface
                .all_tools
                .get(tname)
                .is_some_and(|t| t.replay == "safe");
            if !dispatched {
                let msg = "Tool call was not executed before pause.";
                upd_call["status"] = json!("not-executed");
                upd_call["error"] = json!({"code": "not-executed", "message": msg});
                upd_call["receiptContent"] = json!(error_content("not-executed", Some(msg)));
            } else if replay_safe {
                let msg = "Tool call interrupted by process crash.";
                upd_call["status"] = json!("failed");
                upd_call["error"] = json!({"code": "interrupted-by-crash", "message": msg});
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

    if unpaired_indices.is_empty() && live_pending.is_empty() && resolved_unpaired.is_empty() {
        return Ok(None);
    }

    let mut has_preserved_unpaired = false;
    for m in &unpaired_msgs {
        if m["role"].as_str() == Some("assistant")
            && let Some(tcs) = m["toolCalls"].as_array()
        {
            for tc in tcs {
                let Some(cref) = tc["callRef"].as_str() else {
                    continue;
                };
                if paired_refs.contains(cref) {
                    continue;
                }
                if live_call_refs.contains(cref) || resolved_call_refs.contains(cref) {
                    has_preserved_unpaired = true;
                    continue;
                }
                paired_refs.insert(cref.to_owned());
                let c_obj = if let Some(u) = updated_calls.get(cref) {
                    Some(u.clone())
                } else {
                    st.journal
                        .get_record(&format!("call:{cref}"))?
                        .filter(|v| v.is_object())
                };
                let (rc, is_err) = match c_obj.as_ref() {
                    Some(co) if co["receiptContent"].is_string() => (
                        co["receiptContent"].as_str().unwrap_or_default().to_owned(),
                        co["receiptIsError"].as_bool().unwrap_or_else(|| {
                            matches!(co["status"].as_str(), Some("failed" | "not-executed"))
                        }),
                    ),
                    _ => {
                        let code = if cancel_all {
                            "cancelled"
                        } else {
                            "interrupted-by-crash"
                        };
                        let msg = if cancel_all {
                            "Tool call cancelled by interrupt."
                        } else {
                            "Tool call interrupted by process crash."
                        };
                        (error_content(code, Some(msg)), true)
                    }
                };
                mark_ack_call_delivered_in_changes(changes, c_obj.as_ref());
                changes.push(message_change(
                    cid,
                    json!({
                        "index": *cursor,
                        "role": "tool",
                        "content": rc,
                        "callRef": cref,
                        "callId": tc["id"],
                        "name": tc["name"],
                        "isError": is_err,
                        "turnId": m["turnId"].as_str().unwrap_or(fallback_tid),
                        "requestId": m["requestId"].as_str().unwrap_or(fallback_rid),
                        "createdAt": stamp,
                    }),
                ));
                *cursor += 1;
            }
        }
    }

    if attach_live
        && has_preserved_unpaired
        && (!live_pending.is_empty() || !resolved_unpaired.is_empty())
    {
        let mut pending_items = Vec::new();
        for inter in &live_pending {
            let cref = inter["callRef"].as_str().unwrap_or_default();
            if !unpaired_call_refs.contains(cref) {
                continue;
            }
            let c_obj = records_snap
                .get(&format!("call:{cref}"))
                .filter(|v| v.is_object())
                .cloned()
                .or_else(|| {
                    st.journal
                        .get_record(&format!("call:{cref}"))
                        .ok()
                        .flatten()
                        .filter(|v| v.is_object())
                });
            if let Some(c_obj) = c_obj {
                let rx = interactions.attach_recovered_pending(inter);
                pending_items.push(RecoveredPendingCall {
                    call: c_obj,
                    interaction: inter.clone(),
                    settled_rx: rx,
                });
            }
        }
        for (c_obj, resolved_inter) in resolved_unpaired {
            let (_tx, rx) = watch::channel(Some(resolved_inter.clone()));
            pending_items.push(RecoveredPendingCall {
                call: c_obj,
                interaction: resolved_inter,
                settled_rx: rx,
            });
        }
        return Ok(if pending_items.is_empty() {
            None
        } else {
            Some(pending_items)
        });
    }

    Ok(None)
}

/// Explicit deterministic recovery after cold open / SIGKILL (P0-C, P0-11, P0-12, P1-10).
pub(crate) async fn recover_session(host: &Arc<dyn ExecutionHost>) -> Result<Value> {
    let core = host.core();
    let mut expired_hitl_recs: Vec<Value> = Vec::new();
    let mut resume_launches: Vec<(String, String, String, Option<Vec<RecoveredPendingCall>>)> =
        Vec::new();
    let mut idle_to_drain: Vec<String> = Vec::new();

    let live_running_cids = host.live_running_cids();

    let (res, compatible) = core.with_state(|st| -> Result<(Value, bool)> {
        let stamp = now();
        let mut changes: Vec<Value> = Vec::new();
        let records_snap = st.journal.working_set().clone();
        let compatible = core.implementation_info_locked(st)["compatible"]
            .as_bool()
            .unwrap_or(false);
        let root_cid = SessionCore::root_conversation_id_locked(st);

        // 0. P1-1: Scan incomplete durable `subtree-close:<root>` intents (status == "closing")
        // left by a mid-chunked-close crash, and collect all target roots + descendants via BFS
        // (`include_closed = true`). Strictly driven by `subtree-close:<root>` so legitimate
        // `persistent` children left behind by an `ephemeral` parent auto-close are NEVER touched!
        let incomplete_close_roots = active_subtree_close_roots(&records_snap);
        let mut forced_close_cids: HashSet<String> = HashSet::new();
        for close_root in &incomplete_close_roots {
            let mut q = VecDeque::from([close_root.clone()]);
            let mut seen_sub = HashSet::from([close_root.clone()]);
            while let Some(cur) = q.pop_front() {
                if cur != root_cid && !live_running_cids.contains(&cur) {
                    forced_close_cids.insert(cur.clone());
                }
                for child in children_of_in_records(&records_snap, &cur, true) {
                    if let Some(chid) = child["conversationId"].as_str()
                        && seen_sub.insert(chid.to_owned())
                    {
                        q.push_back(chid.to_owned());
                    }
                }
            }
        }

        // 1. Partition pending interactions into offline-expired vs unexpired-live!
        let pending_all: Vec<Value> = load_interactions(&records_snap, None, Some("pending"))
            .into_iter()
            .filter(|r| {
                !live_running_cids
                    .contains(r["conversationId"].as_str().unwrap_or_default())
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
                // Mid-close crash left a pending HITL on an already-closed conversation -> cancel!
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
        for (key, val) in &records_snap {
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
            // R2-P0-2: Preserve `running` call belonging to a HITL interaction resolved while
            // its conversation was `paused`; Step 3 either preserves it (non-drift / drifted paused)
            // or hands a pre-resolved `RecoveredPendingCall` to `start_turn` (thawed drift).
            let call_conv_paused = !forced_close_cids.contains(call_cid)
                && records_snap
                    .get(&conversation_key(call_cid))
                    .is_some_and(|c| c["lifecycle"].as_str() == Some("paused"));
            let inter_on_disk = match iid {
                Some(i) => load_interaction_record(st, &records_snap, i)?,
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
                    upd_call["receiptContent"] =
                        json!(error_content("interrupted-unknown", Some(msg)));
                }
                upd_call["receiptIsError"] = json!(true);
                upd_call["finishedAt"] = json!(stamp);
            }
            let cref = upd_call["callRef"].as_str().unwrap_or_default().to_owned();
            updated_calls.insert(cref, upd_call.clone());
            changes.push(call_change(upd_call));
        }

        // 2.5. Settle any orphaned "pending" attempt:* records left by crash mid-stream -> "failed".
        for (key, val) in &records_snap {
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

        // 3. Walk EVERY conversation to pair unpaired assistant toolCalls (P0-C, P1-10) using
        // `SecondaryMetaIndex` so clean sessions execute ZERO historical `pread`s!
        let mut recovered_convs: Vec<String> = Vec::new();
        let mut resumed_interaction_ids: Vec<String> = Vec::new();
        let mut failed_target_turns: Vec<(String, String)> = Vec::new();
        let mut failed_turn_ids: HashSet<String> = HashSet::new();
        let mut ephemeral_closed_cids: HashSet<String> = HashSet::new();
        let mut drifted_paused_cids: HashSet<String> = HashSet::new();
        let mut resumed_turns: HashSet<(String, String)> = HashSet::new();
        let mut paired_receipt_groups: Vec<(Vec<Value>, Value)> = Vec::new();
        for (key, val) in &records_snap {
            if !key.starts_with(CONVERSATION_PREFIX) || !val.is_object() {
                continue;
            }
            let cid = val["conversationId"].as_str().unwrap_or_default().to_owned();
            if live_running_cids.contains(&cid) {
                continue;
            }
            let is_forced_close = forced_close_cids.contains(&cid);
            let is_paused = !is_forced_close && val["lifecycle"].as_str() == Some("paused");
            let is_non_drift_paused =
                is_paused && val["pauseReason"].as_str() != Some("implementation-drift");
            let is_drift_paused =
                is_paused && val["pauseReason"].as_str() == Some("implementation-drift");
            let live_pending = if is_forced_close {
                Vec::new()
            } else {
                unexpired_by_cid.get(&cid).cloned().unwrap_or_default()
            };
            let live_call_refs: HashSet<String> = live_pending
                .iter()
                .filter_map(|p| p["callRef"].as_str().map(str::to_owned))
                .collect();

            let unpaired_indices = st.journal.unpaired_assistant_msg_indices(&cid);
            let mut paired_refs: HashSet<String> = if unpaired_indices.is_empty() {
                HashSet::new()
            } else {
                st.journal
                    .active_conversation_messages_meta(&cid)
                    .map(|slots| {
                        slots
                            .values()
                            .filter(|s| s.meta.role == "tool")
                            .filter_map(|s| s.meta.call_ref.clone())
                            .collect()
                    })
                    .unwrap_or_default()
            };

            let mut unpaired_msgs: Vec<Value> = Vec::with_capacity(unpaired_indices.len());
            let mut unpaired_call_refs: HashSet<String> = HashSet::new();
            let mut has_unpaired = false;
            let mut has_live_unpaired = false;
            let mut resolved_paused_items: Vec<(Value, Value)> = Vec::new();
            let mut resolved_paused_call_refs: HashSet<String> = HashSet::new();
            for (idx, seq) in &unpaired_indices {
                let Some(m) = st.journal.read_message_at_seq(&cid, *idx, *seq)? else {
                    continue;
                };
                if m["role"].as_str() == Some("assistant")
                    && let Some(tcs) = m["toolCalls"].as_array()
                {
                    for tc in tcs {
                        if let Some(cref) = tc["callRef"].as_str()
                            && !paired_refs.contains(cref)
                        {
                            has_unpaired = true;
                            unpaired_call_refs.insert(cref.to_owned());
                            if live_call_refs.contains(cref) {
                                has_live_unpaired = true;
                            } else if is_paused
                                && !resolved_paused_call_refs.contains(cref)
                                && let Some(c_obj) =
                                    records_snap.get(&format!("call:{cref}")).filter(|v| {
                                        v.is_object()
                                            && v["conversationId"].as_str() == Some(cid.as_str())
                                            && v["status"].as_str() == Some("running")
                                    })
                                && let Some(iid) = c_obj["interactionId"].as_str()
                                && let Some(settled_inter) =
                                    load_interaction_record(st, &records_snap, iid)?
                                        .filter(|v| v["status"].as_str() == Some("resolved"))
                            {
                                resolved_paused_call_refs.insert(cref.to_owned());
                                resolved_paused_items.push((c_obj.clone(), settled_inter));
                            }
                        }
                    }
                }
                unpaired_msgs.push(m);
            }

            let turns = load_conversation_turns(&records_snap, &cid);
            let running_turn = turns
                .iter()
                .rev()
                .find(|t| t["status"].as_str() == Some("running"))
                .cloned();

            if (has_live_unpaired && !live_pending.is_empty()) || !resolved_paused_items.is_empty()
            {
                let preserved_call_refs: HashSet<String> = live_call_refs
                    .union(&resolved_paused_call_refs)
                    .cloned()
                    .collect();

                // R2-P0-1 / R2-P0-2: NEVER thaw, mutate `pauseReason`/`pauseNote`, launch,
                // attach waiters, mark drifted, or report `resumedInteractions` for a
                // `paused(pauseReason != "implementation-drift")` conversation! Pair only any
                // non-preserved sibling calls (e.g. offline-expired sibling HITL) while keeping
                // `lifecycle == "paused"`, original `pauseReason`/`pauseNote`, and `running` turn.
                if is_non_drift_paused {
                    let mut paused_cursor = val["messageCount"].as_u64().unwrap_or(0);
                    let mut non_drift_paired = false;
                    let fallback_tid = running_turn
                        .as_ref()
                        .and_then(|t| t["turnId"].as_str())
                        .unwrap_or("recovered");
                    let fallback_rid = running_turn
                        .as_ref()
                        .and_then(|t| t["requestId"].as_str())
                        .unwrap_or("recovered");
                    for m in &unpaired_msgs {
                        if m["role"].as_str() == Some("assistant")
                            && let Some(tcs) = m["toolCalls"].as_array()
                        {
                            for tc in tcs {
                                let Some(cref) = tc["callRef"].as_str() else {
                                    continue;
                                };
                                if preserved_call_refs.contains(cref)
                                    || !paired_refs.insert(cref.to_owned())
                                {
                                    continue;
                                }
                                let c_obj = if let Some(u) = updated_calls.get(cref) {
                                    Some(u.clone())
                                } else {
                                    st.journal
                                        .get_record(&format!("call:{cref}"))?
                                        .filter(|v| v.is_object())
                                };
                                let (rc, is_err) = match c_obj.as_ref() {
                                    Some(co) if co["receiptContent"].is_string() => (
                                        co["receiptContent"]
                                            .as_str()
                                            .unwrap_or_default()
                                            .to_owned(),
                                        co["receiptIsError"].as_bool().unwrap_or(true),
                                    ),
                                    _ => (
                                        error_content(
                                            "interrupted-by-crash",
                                            Some("Tool call interrupted by process crash."),
                                        ),
                                        true,
                                    ),
                                };
                                mark_ack_call_delivered_in_changes(&mut changes, c_obj.as_ref());
                                changes.push(message_change(
                                    &cid,
                                    json!({
                                        "index": paused_cursor,
                                        "role": "tool",
                                        "content": rc,
                                        "callRef": cref,
                                        "callId": tc["id"],
                                        "name": tc["name"],
                                        "isError": is_err,
                                        "turnId": m["turnId"].as_str().unwrap_or(fallback_tid),
                                        "requestId": m["requestId"].as_str().unwrap_or(fallback_rid),
                                        "createdAt": stamp,
                                    }),
                                ));
                                paused_cursor += 1;
                                non_drift_paired = true;
                            }
                        }
                    }
                    if non_drift_paired {
                        let mut upd = val.clone();
                        upd["messageCount"] = json!(paused_cursor);
                        upd["updatedAt"] = json!(stamp);
                        changes.push(conversation_change(upd));
                        recovered_convs.push(cid);
                    }
                    continue;
                }

                if compatible {
                    let t_id = running_turn
                        .as_ref()
                        .and_then(|t| t["turnId"].as_str())
                        .or_else(|| live_pending.first().and_then(|p| p["turnId"].as_str()))
                        .or_else(|| {
                            resolved_paused_items
                                .first()
                                .and_then(|(_, inter)| inter["turnId"].as_str())
                        })
                        .unwrap_or_default()
                        .to_owned();
                    let r_id = running_turn
                        .as_ref()
                        .and_then(|t| t["requestId"].as_str().map(str::to_owned))
                        .unwrap_or_else(new_ref);
                    // Pair any non-preserved unpaired sibling calls (e.g. offline-expired sibling HITL or
                    // crashed sibling tool calls in the same batch) before resuming!
                    let mut live_cursor = val["messageCount"].as_u64().unwrap_or(0);
                    let mut live_paired = false;
                    for m in &unpaired_msgs {
                        if m["role"].as_str() == Some("assistant")
                            && let Some(tcs) = m["toolCalls"].as_array()
                        {
                            for tc in tcs {
                                let Some(cref) = tc["callRef"].as_str() else {
                                    continue;
                                };
                                if preserved_call_refs.contains(cref)
                                    || !paired_refs.insert(cref.to_owned())
                                {
                                    continue;
                                }
                                let c_obj = if let Some(u) = updated_calls.get(cref) {
                                    Some(u.clone())
                                } else {
                                    st.journal
                                        .get_record(&format!("call:{cref}"))?
                                        .filter(|v| v.is_object())
                                };
                                let (rc, is_err) = match c_obj.as_ref() {
                                    Some(co) if co["receiptContent"].is_string() => (
                                        co["receiptContent"].as_str().unwrap_or_default().to_owned(),
                                        co["receiptIsError"].as_bool().unwrap_or(true),
                                    ),
                                    _ => (
                                        error_content(
                                            "interrupted-by-crash",
                                            Some("Tool call interrupted by process crash."),
                                        ),
                                        true,
                                    ),
                                };
                                mark_ack_call_delivered_in_changes(&mut changes, c_obj.as_ref());
                                changes.push(message_change(
                                    &cid,
                                    json!({
                                        "index": live_cursor,
                                        "role": "tool",
                                        "content": rc,
                                        "callRef": cref,
                                        "callId": tc["id"],
                                        "name": tc["name"],
                                        "isError": is_err,
                                        "turnId": m["turnId"].as_str().unwrap_or(&t_id),
                                        "requestId": m["requestId"].as_str().unwrap_or(&r_id),
                                        "createdAt": stamp,
                                    }),
                                ));
                                live_cursor += 1;
                                live_paired = true;
                            }
                        }
                    }
                    // P0-4 / R2-P0-2: If this conversation was previously parked in
                    // `paused(implementation-drift)` (or paired non-live sibling calls), transition
                    // it back to `active` and strip `pauseReason`/`pauseNote` in the same atomic
                    // commit before `wait_graph` sync & `start_turn`!
                    if live_paired
                        || val["lifecycle"].as_str() != Some("active")
                        || val.get("pauseReason").is_some_and(|v| !v.is_null())
                        || val.get("pauseNote").is_some_and(|v| !v.is_null())
                    {
                        let mut upd = val.clone();
                        upd["messageCount"] = json!(live_cursor);
                        upd["lifecycle"] = json!("active");
                        if !t_id.is_empty() {
                            upd["activeTurnId"] = json!(t_id);
                        }
                        if let Some(obj) = upd.as_object_mut() {
                            obj.remove("pauseReason");
                            obj.remove("pauseNote");
                        }
                        upd["updatedAt"] = json!(stamp);
                        changes.push(conversation_change(upd));
                    }
                    let mut pending_items = Vec::new();
                    for inter in &live_pending {
                        let cref = inter["callRef"].as_str().unwrap_or_default();
                        if !unpaired_call_refs.contains(cref) {
                            continue;
                        }
                        let c_obj = records_snap
                            .get(&format!("call:{cref}"))
                            .filter(|v| v.is_object())
                            .cloned()
                            .or_else(|| {
                                st.journal
                                    .get_record(&format!("call:{cref}"))
                                    .ok()
                                    .flatten()
                                    .filter(|v| v.is_object())
                            });
                        if let Some(c_obj) = c_obj {
                            let rx = host.interactions().attach_recovered_pending(inter);
                            if let Some(iid) = inter["interactionId"].as_str() {
                                resumed_interaction_ids.push(iid.to_owned());
                            }
                            pending_items.push(RecoveredPendingCall {
                                call: c_obj,
                                interaction: inter.clone(),
                                settled_rx: rx,
                            });
                        }
                    }
                    for (c_obj, settled_inter) in resolved_paused_items {
                        let (_tx, rx) = watch::channel(Some(settled_inter.clone()));
                        pending_items.push(RecoveredPendingCall {
                            call: c_obj,
                            interaction: settled_inter,
                            settled_rx: rx,
                        });
                    }
                    resumed_turns.insert((cid.clone(), t_id.clone()));
                    resume_launches.push((cid.clone(), t_id, r_id, Some(pending_items)));
                    recovered_convs.push(cid);
                    continue;
                }
                // P1-10 / P1-8 / R2-P0-2: Drifted session with live pending or paused-resolved
                // HITL parks in `paused(implementation-drift)` without overwriting preserved calls,
                // while STILL pairing any failed non-HITL sibling calls from the same batch!
                let mut drift_cursor = val["messageCount"].as_u64().unwrap_or(0);
                let mut drift_paired = false;
                let fallback_tid = running_turn
                    .as_ref()
                    .and_then(|t| t["turnId"].as_str())
                    .unwrap_or("recovered");
                let fallback_rid = running_turn
                    .as_ref()
                    .and_then(|t| t["requestId"].as_str())
                    .unwrap_or("recovered");
                for m in &unpaired_msgs {
                    if m["role"].as_str() == Some("assistant")
                        && let Some(tcs) = m["toolCalls"].as_array()
                    {
                        for tc in tcs {
                            let Some(cref) = tc["callRef"].as_str() else {
                                continue;
                            };
                            if preserved_call_refs.contains(cref)
                                || !paired_refs.insert(cref.to_owned())
                            {
                                continue;
                            }
                            let c_obj = if let Some(u) = updated_calls.get(cref) {
                                Some(u.clone())
                            } else {
                                st.journal
                                    .get_record(&format!("call:{cref}"))?
                                    .filter(|v| v.is_object())
                            };
                            let (rc, is_err) = match c_obj.as_ref() {
                                Some(co) if co["receiptContent"].is_string() => (
                                    co["receiptContent"].as_str().unwrap_or_default().to_owned(),
                                    co["receiptIsError"].as_bool().unwrap_or(true),
                                ),
                                _ => (
                                    error_content(
                                        "interrupted-by-crash",
                                        Some("Tool call interrupted by process crash."),
                                    ),
                                    true,
                                ),
                            };
                            mark_ack_call_delivered_in_changes(&mut changes, c_obj.as_ref());
                            changes.push(message_change(
                                &cid,
                                json!({
                                    "index": drift_cursor,
                                    "role": "tool",
                                    "content": rc,
                                    "callRef": cref,
                                    "callId": tc["id"],
                                    "name": tc["name"],
                                    "isError": is_err,
                                    "turnId": m["turnId"].as_str().unwrap_or(fallback_tid),
                                    "requestId": m["requestId"].as_str().unwrap_or(fallback_rid),
                                    "createdAt": stamp,
                                }),
                            ));
                            drift_cursor += 1;
                            drift_paired = true;
                        }
                    }
                }
                if drift_paired
                    || val["lifecycle"].as_str() != Some("paused")
                    || val["pauseReason"].as_str() != Some("implementation-drift")
                {
                    let mut upd = val.clone();
                    upd["messageCount"] = json!(drift_cursor);
                    upd["lifecycle"] = json!("paused");
                    upd["pauseReason"] = json!("implementation-drift");
                    if let Some(obj) = upd.as_object_mut() {
                        obj.remove("pauseNote");
                    }
                    upd["updatedAt"] = json!(stamp);
                    changes.push(conversation_change(upd));
                }
                drifted_paused_cids.insert(cid.clone());
                recovered_convs.push(cid);
                continue;
            }

            // Pair ALL unpaired assistant toolCalls in declaration order right now!
            let mut cursor = val["messageCount"].as_u64().unwrap_or(0);
            let mut added_receipts = false;
            if has_unpaired {
                for m in &unpaired_msgs {
                    if m["role"].as_str() == Some("assistant")
                        && let Some(tcs) = m["toolCalls"].as_array()
                    {
                        for tc in tcs {
                            let Some(cref) = tc["callRef"].as_str() else {
                                continue;
                            };
                            if !paired_refs.insert(cref.to_owned()) {
                                continue;
                            }
                            let c_obj = if let Some(u) = updated_calls.get(cref) {
                                Some(u.clone())
                            } else {
                                st.journal
                                    .get_record(&format!("call:{cref}"))?
                                    .filter(|v| v.is_object())
                            };
                            let (rc, is_err) = match c_obj.as_ref() {
                                Some(co) if co["receiptContent"].is_string() => (
                                    co["receiptContent"]
                                        .as_str()
                                        .unwrap_or_default()
                                        .to_owned(),
                                    co["receiptIsError"].as_bool().unwrap_or_else(|| {
                                        matches!(
                                            co["status"].as_str(),
                                            Some("failed" | "not-executed")
                                        )
                                    }),
                                ),
                                _ => (
                                    error_content(
                                        "interrupted-by-crash",
                                        Some("Tool call interrupted by process crash."),
                                    ),
                                    true,
                                ),
                            };
                            let fallback_tid = running_turn
                                .as_ref()
                                .and_then(|t| t["turnId"].as_str())
                                .unwrap_or("recovered");
                            let fallback_rid = running_turn
                                .as_ref()
                                .and_then(|t| t["requestId"].as_str())
                                .unwrap_or("recovered");
                            mark_ack_call_delivered_in_changes(&mut changes, c_obj.as_ref());
                            changes.push(message_change(
                                &cid,
                                json!({
                                    "index": cursor,
                                    "role": "tool",
                                    "content": rc,
                                    "callRef": cref,
                                    "callId": tc["id"],
                                    "name": tc["name"],
                                    "isError": is_err,
                                    "turnId": m["turnId"].as_str().unwrap_or(fallback_tid),
                                    "requestId": m["requestId"].as_str().unwrap_or(fallback_rid),
                                    "createdAt": stamp,
                                }),
                            ));
                            cursor += 1;
                            added_receipts = true;
                        }
                    }
                }
            }

            let had_offline_expired = expired_hitl_recs
                .iter()
                .any(|r| r["conversationId"].as_str() == Some(cid.as_str()));

            // P1-1: Unsealed descendants of an incomplete `subtree-close:<root>` intent and
            // already-closed conversations left with mid-close crash residuals are sealed/cleaned
            // strictly BEFORE any active/drift resume branches!
            if val["lifecycle"].as_str() == Some("closed") || is_forced_close {
                let was_unclosed = val["lifecycle"].as_str() != Some("closed");
                let mut upd = val.clone();
                upd["messageCount"] = json!(cursor);
                let mut conv_dirty = added_receipts;
                let mut cleaned_closed = added_receipts;

                if was_unclosed {
                    upd["lifecycle"] = json!("closed");
                    if !upd.get("closedAt").is_some_and(Value::is_string) {
                        upd["closedAt"] = json!(stamp);
                    }
                    conv_dirty = true;
                    cleaned_closed = true;
                }

                for mut t in turns {
                    if t["status"].as_str() == Some("running") {
                        t["status"] = json!("cancelled");
                        t["finishedAt"] = json!(stamp);
                        changes.push(turn_change(t));
                        cleaned_closed = true;
                    }
                }
                if SessionCore::append_close_cleanup_locked(
                    &records_snap,
                    &cid,
                    &stamp,
                    &mut changes,
                ) {
                    cleaned_closed = true;
                }
                if upd["stagedEvents"]
                    .as_array()
                    .is_some_and(|a| !a.is_empty())
                {
                    upd["stagedEvents"] = json!([]);
                    conv_dirty = true;
                    cleaned_closed = true;
                }
                if upd.get("activeTurnId").is_some_and(|v| !v.is_null())
                    || upd.get("pauseReason").is_some_and(|v| !v.is_null())
                    || upd.get("pauseNote").is_some_and(|v| !v.is_null())
                {
                    if let Some(obj) = upd.as_object_mut() {
                        obj.remove("activeTurnId");
                        obj.remove("pauseReason");
                        obj.remove("pauseNote");
                    }
                    conv_dirty = true;
                    cleaned_closed = true;
                }
                let closed_set = HashSet::from([cid.clone()]);
                if SessionCore::maybe_reset_foreground_on_close_locked(
                    st,
                    &closed_set,
                    &stamp,
                    &mut changes,
                ) {
                    cleaned_closed = true;
                }
                if conv_dirty {
                    upd["updatedAt"] = json!(stamp);
                    changes.push(conversation_change(upd));
                }
                // Always include closed & forced-close conversations in Class 2 delegation cleanup
                // so any lingering queued/running delegation targeting a closed node settles!
                ephemeral_closed_cids.insert(cid.clone());
                if cleaned_closed {
                    recovered_convs.push(cid);
                }
                continue;
            }

            // P0-4: Resume BOTH `active` AND thawed `paused(implementation-drift)` conversations
            // whose pending HITL expired offline once the surface is compatible!
            if (val["lifecycle"].as_str() == Some("active") || is_drift_paused)
                && had_offline_expired
                && let Some(ref rt) = running_turn
                && compatible
            {
                let rt_tid = rt["turnId"].as_str().unwrap_or_default().to_owned();
                if added_receipts || is_drift_paused {
                    let mut upd = val.clone();
                    upd["messageCount"] = json!(cursor);
                    upd["lifecycle"] = json!("active");
                    if !rt_tid.is_empty() {
                        upd["activeTurnId"] = json!(rt_tid);
                    }
                    if let Some(obj) = upd.as_object_mut() {
                        obj.remove("pauseReason");
                        obj.remove("pauseNote");
                    }
                    upd["updatedAt"] = json!(stamp);
                    changes.push(conversation_change(upd));
                }
                resumed_turns.insert((cid.clone(), rt_tid.clone()));
                resume_launches.push((
                    cid.clone(),
                    rt_tid,
                    rt["requestId"].as_str().unwrap_or_default().to_owned(),
                    None,
                ));
                recovered_convs.push(cid);
                continue;
            }

            if val["lifecycle"].as_str() == Some("active") {
                if let Some(mut rt) = running_turn {
                    let rt_tid = rt["turnId"].as_str().unwrap_or_default().to_owned();
                    rt["status"] = json!("failed");
                    rt["code"] = json!("interrupted-by-crash");
                    rt["error"] = json!({"code": "interrupted-by-crash", "message": "Turn interrupted by crash."});
                    rt["finishedAt"] = json!(stamp);
                    changes.push(turn_change(rt));
                    if !rt_tid.is_empty() {
                        failed_target_turns.push((cid.clone(), rt_tid.clone()));
                        failed_turn_ids.insert(rt_tid);
                    }
                }
                let mut upd = val.clone();
                upd["messageCount"] = json!(cursor);
                if let Some(obj) = upd.as_object_mut() {
                    obj.remove("activeTurnId");
                    obj.remove("pauseReason");
                    obj.remove("pauseNote");
                }
                let next_lc = if upd["retention"].as_str() == Some("ephemeral") && cid != root_cid {
                    SessionCore::append_close_cleanup_locked(
                        &records_snap,
                        &cid,
                        &stamp,
                        &mut changes,
                    );
                    upd["closedAt"] = json!(stamp);
                    upd["stagedEvents"] = json!([]);
                    let closed_set = HashSet::from([cid.clone()]);
                    SessionCore::maybe_reset_foreground_on_close_locked(
                        st,
                        &closed_set,
                        &stamp,
                        &mut changes,
                    );
                    ephemeral_closed_cids.insert(cid.clone());
                    "closed"
                } else {
                    materialize_staged_events_into_changes(
                        &cid,
                        &mut upd,
                        None,
                        None,
                        &stamp,
                        &mut changes,
                    );
                    "idle"
                };
                upd["lifecycle"] = json!(next_lc);
                upd["updatedAt"] = json!(stamp);
                changes.push(conversation_change(upd));
                recovered_convs.push(cid.clone());
                if next_lc == "idle" {
                    idle_to_drain.push(cid);
                }
            } else {
                let mut upd = val.clone();
                upd["messageCount"] = json!(cursor);
                let mut materialized_idle = false;
                if upd["lifecycle"].as_str() == Some("idle")
                    && upd["stagedEvents"]
                        .as_array()
                        .is_some_and(|a| !a.is_empty())
                {
                    materialize_staged_events_into_changes(
                        &cid,
                        &mut upd,
                        None,
                        None,
                        &stamp,
                        &mut changes,
                    );
                    materialized_idle = true;
                }
                if added_receipts || materialized_idle {
                    upd["updatedAt"] = json!(stamp);
                    changes.push(conversation_change(upd));
                    recovered_convs.push(cid.clone());
                }
                if val["lifecycle"].as_str() == Some("idle") {
                    let has_pending_ask = unexpired_by_cid
                        .get(&cid)
                        .is_some_and(|list| list.iter().any(|i| i["kind"].as_str() == Some("ask_user")));
                    if !load_pending_directives(&records_snap, Some(&cid), true).is_empty()
                        || (!has_pending_ask && has_always_wake_inbox(&records_snap, &cid))
                    {
                        idle_to_drain.push(cid);
                    }
                }
            }
        }

        // 4. Schema v7: Recover all 4 delegation classes atomically in the same commit batch!
        let mut settled_delegations: HashSet<String> = HashSet::new();

        // Class 1: `running` delegations whose target turn was failed by crash recovery.
        let crash_err = json!({
            "code": "interrupted-by-crash",
            "message": "Delegated turn interrupted by process crash.",
        });
        let crash_outcome = build_terminal_delegation_outcome("failed", Some(&crash_err), None);
        for (target_cid, target_tid) in &failed_target_turns {
            let refs = settle_delegations_for_target_turn_locked(
                &records_snap,
                target_cid,
                target_tid,
                "failed",
                crash_outcome.clone(),
                None,
                &stamp,
                &mut changes,
            );
            settled_delegations.extend(refs);
        }

        // Class 2: Remaining `queued`/`running` delegations targeting `ephemeral` targets auto-closed by recovery.
        let closed_outcome = build_terminal_delegation_outcome("closed", None, None);
        for target_cid in &ephemeral_closed_cids {
            for (k, v) in &records_snap {
                if !k.starts_with(DELEGATION_PREFIX) || !v.is_object() {
                    continue;
                }
                if v["targetConversationId"].as_str() != Some(target_cid.as_str()) {
                    continue;
                }
                if !matches!(v["status"].as_str(), Some("queued" | "running")) {
                    continue;
                }
                let Some(dref) = v["delegationRef"].as_str() else {
                    continue;
                };
                if !settled_delegations.insert(dref.to_owned()) {
                    continue;
                }
                let mut upd = v.clone();
                upd["status"] = json!("closed");
                upd["settledAt"] = json!(stamp);
                upd["outcome"] = closed_outcome.clone();
                changes.push(delegation_change(upd));
            }
        }

        // Class 3: `running` & `queued` delegations targeting drifted conversations parked as `paused(implementation-drift)`.
        for target_cid in &drifted_paused_cids {
            let refs = settle_delegations_on_pause_locked(
                &records_snap,
                target_cid,
                "implementation-drift",
                &stamp,
                &mut changes,
            );
            settled_delegations.extend(refs);
        }

        // Class 4: Orphaned `queued` delegations whose `delegatorTurnId` is no longer running.
        let orphan_err = json!({
            "code": "delegator-turn-terminated",
            "message": "Delegator turn ended before queued delegation started.",
        });
        let orphan_outcome =
            build_terminal_delegation_outcome("cancelled", Some(&orphan_err), None);
        let mut already_changed_keys: HashSet<String> = changes
            .iter()
            .filter_map(|ch| ch["id"].as_str().map(str::to_owned))
            .collect();
        for (k, v) in &records_snap {
            if !k.starts_with(DELEGATION_PREFIX) || !v.is_object() {
                continue;
            }
            if v["status"].as_str() != Some("queued") {
                continue;
            }
            let Some(dref) = v["delegationRef"].as_str() else {
                continue;
            };
            if settled_delegations.contains(dref) {
                continue;
            }
            let del_cid = v["delegatorConversationId"].as_str().unwrap_or_default();
            let del_tid = v["delegatorTurnId"].as_str().unwrap_or_default();
            let del_conv = records_snap.get(&conversation_key(del_cid));
            let del_turn_running = records_snap
                .get(&turn_key(del_cid, del_tid))
                .is_some_and(|t| t["status"].as_str() == Some("running"));
            let del_active = (live_running_cids.contains(del_cid)
                || resumed_turns.contains(&(del_cid.to_owned(), del_tid.to_owned())))
                && (del_conv.is_some_and(|c| c["lifecycle"].as_str() == Some("active"))
                    || resumed_turns.contains(&(del_cid.to_owned(), del_tid.to_owned())));
            // P0-3: Retain queued delegations whose delegator turn is still `running` on a
            // `paused` delegator (already paused or newly parked in `drifted_paused_cids`
            // with `activeTurnId == del_tid`).
            let del_paused = (del_conv.is_some_and(|c| c["lifecycle"].as_str() == Some("paused"))
                || drifted_paused_cids.contains(del_cid))
                && del_conv
                    .and_then(|c| c.get("activeTurnId").and_then(Value::as_str))
                    == Some(del_tid);
            let delegator_still_running = !forced_close_cids.contains(del_cid)
                && !failed_turn_ids.contains(del_tid)
                && del_turn_running
                && (del_active || del_paused);
            if delegator_still_running {
                continue;
            }
            settled_delegations.insert(dref.to_owned());
            let mut upd = v.clone();
            upd["status"] = json!("cancelled");
            upd["settledAt"] = json!(stamp);
            upd["outcome"] = orphan_outcome.clone();
            changes.push(delegation_change(upd));

            // Cancel the matching queued `pending-directive` on targetConversationId using compact tombstone!
            if let Some(target_cid) = v["targetConversationId"].as_str() {
                for pd in load_pending_directives(&records_snap, Some(target_cid), true) {
                    if pd["delegationRef"].as_str() == Some(dref) {
                        let pd_ch_key = format!(
                            "conv:{target_cid}:pending-directive:{}",
                            pd["requestId"].as_str().unwrap_or_default()
                        );
                        if already_changed_keys.insert(pd_ch_key) {
                            changes.push(pending_directive_change(
                                compact_cancelled_pending_directive(&pd, &stamp, None),
                            ));
                        }
                    }
                }
            }
        }

        if !changes.is_empty() || !incomplete_close_roots.is_empty() {
            // Group any paired message receipts (`conv:<cid>:msg:<idx>`) with their owning
            // `conversation:<cid>` update into `phase2_paired_receipt_groups`, seal forced-close
            // descendants in `phase1_close_seals`, and clear completed `subtree-close:<root>`
            // intents ONLY in `final_only_changes` so even `> 512 KiB` mid-close crash backlogs
            // recover cleanly in `<= 512 KiB` chunks with `safePoint: true` in the final batch.
            let mut msg_by_cid: HashMap<String, Vec<Value>> = HashMap::new();
            let mut conv_by_cid: HashMap<String, Value> = HashMap::new();
            let mut other_changes: Vec<Value> = Vec::new();
            let mut phase1_seals: Vec<Value> = Vec::new();
            for ch in changes {
                let id = ch["id"].as_str().unwrap_or_default();
                if let Some((mcid, _)) = parse_message_key(id) {
                    msg_by_cid.entry(mcid.to_owned()).or_default().push(ch);
                } else if let Some(ccid) = id.strip_prefix(CONVERSATION_PREFIX) {
                    conv_by_cid.insert(ccid.to_owned(), ch["value"].clone());
                } else {
                    other_changes.push(ch);
                }
            }
            for (mcid, msgs) in msg_by_cid {
                if let Some(conv_val) = conv_by_cid.remove(&mcid) {
                    if forced_close_cids.contains(&mcid) {
                        let mut seal = conv_val.clone();
                        if let Some(orig_mc) = records_snap
                            .get(&conversation_key(&mcid))
                            .and_then(|c| c["messageCount"].as_u64())
                        {
                            seal["messageCount"] = json!(orig_mc);
                        }
                        phase1_seals.push(conversation_change(seal));
                    }
                    paired_receipt_groups.push((msgs, conv_val));
                } else {
                    other_changes.extend(msgs);
                }
            }
            for (ccid, conv_val) in conv_by_cid {
                if forced_close_cids.contains(&ccid) {
                    phase1_seals.push(conversation_change(conv_val));
                } else {
                    other_changes.push(conversation_change(conv_val));
                }
            }
            let mut plan = BoundedSettlementPlan::new(true, "conversation-turn");
            plan.phase1_close_seals = phase1_seals;
            plan.phase2_paired_receipt_groups = paired_receipt_groups;
            plan.phase3_settlements = other_changes;
            for close_root in &incomplete_close_roots {
                plan.final_only_changes
                    .push(subtree_close_completed_change(close_root, &stamp));
            }
            st.commit_bounded_settlement(plan)?;
        }

        // Sync `wait_graph` mirror edges under strict lock order `commitMutex -> waitGraph`.
        host.wait_graph()
            .sync_delegation_edges(collect_active_delegation_edges(st.journal.working_set()));

        let exp_ids: Vec<&str> = expired_hitl_recs
            .iter()
            .filter_map(|r| r["interactionId"].as_str())
            .collect();
        Ok((
            json!({
                "recoveredConversations": recovered_convs,
                "expiredInteractions": exp_ids,
                "resumedInteractions": resumed_interaction_ids,
            }),
            compatible,
        ))
    })?;

    if !expired_hitl_recs.is_empty() {
        host
            .interactions()
            .finalize_settled_records(&expired_hitl_recs);
    }
    for (cid, tid, rid, pending_calls) in resume_launches {
        host.driver_for(&cid)
            .start_turn(tid, rid, false, pending_calls);
    }
    if compatible {
        for cid in idle_to_drain {
            host.drain_one_follow_up(cid).await;
        }
    }
    core.notify_state_change();
    Ok(res)
}
