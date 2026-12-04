//! Two-phase explicit `recover()` convergence: settles offline-expired HITL interactions,
//! repairs orphaned running CallRecords/TurnRecords/Attempts, pairs missing tool receipts,
//! re-arms unexpired HITL timers, and resumes recoverable turns.

mod interactions;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::Result;
use crate::records::attempt::attempt_change;
use crate::records::conversation::{
    CONVERSATION_PREFIX, conversation_change, load_conversation_turns, load_pending_directives,
    message_change, turn_change,
};
use crate::records::interaction::{interaction_change, load_interactions};
use crate::runtime::collaboration::inbox::has_always_wake_inbox;
use crate::runtime::interaction::{
    approval_timeout_receipt, ask_user_fail_timeout_receipt, ask_user_timeout_receipt,
};
use crate::runtime::tools::records::{call_change, error_content};
use crate::util::ids::new_ref;
use crate::util::time::{expired, now};

use super::turn_driver::{ExecutionHost, RecoveredPendingCall};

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
            if expired(rec["expiresAt"].as_str()) {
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
            if live_running_cids.contains(val["conversationId"].as_str().unwrap_or_default()) {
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
            let mut upd_call = val.clone();
            if let Some(i) = iid
                && let Some(exp_inter) = expired_ids.get(i)
            {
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
                let uncertain = dispatched && !replay_safe;
                let status = if dispatched { "failed" } else { "not-executed" };
                let msg = if uncertain {
                    "Non-idempotent tool call interrupted by process crash after dispatch; side effect uncertain."
                } else {
                    "Tool call interrupted by process crash."
                };
                upd_call["status"] = json!(status);
                upd_call["error"] = json!({
                    "code": "interrupted-by-crash",
                    "effectUncertain": uncertain,
                });
                if uncertain {
                    upd_call["effectUncertain"] = json!(true);
                }
                upd_call["receiptContent"] = json!(error_content("interrupted-by-crash", Some(msg)));
                upd_call["receiptIsError"] = json!(true);
                upd_call["finishedAt"] = json!(stamp);
            }
            let cref = upd_call["callRef"].as_str().unwrap_or_default().to_owned();
            updated_calls.insert(cref, upd_call.clone());
            changes.push(call_change(upd_call));
        }

        // 2.5. P1-8: Settle any orphaned "pending" attempt:* records left by crash mid-stream!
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
            upd_att["status"] = json!("interrupted");
            upd_att["error"] = json!({"code": "interrupted-by-crash"});
            upd_att["finishedAt"] = json!(stamp);
            changes.push(attempt_change(upd_att));
        }

        // 3. Walk EVERY conversation to pair unpaired assistant toolCalls (P0-C, P1-10) using
        // `SecondaryMetaIndex` so clean sessions execute ZERO historical `pread`s!
        let mut recovered_convs: Vec<String> = Vec::new();
        for (key, val) in &records_snap {
            if !key.starts_with(CONVERSATION_PREFIX) || !val.is_object() {
                continue;
            }
            let cid = val["conversationId"].as_str().unwrap_or_default().to_owned();
            if live_running_cids.contains(&cid) {
                continue;
            }
            let live_pending = unexpired_by_cid.get(&cid).cloned().unwrap_or_default();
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
            let mut has_unpaired = false;
            let mut has_live_unpaired = false;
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
                            if live_call_refs.contains(cref) {
                                has_live_unpaired = true;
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

            if has_live_unpaired && !live_pending.is_empty() {
                if compatible {
                    let t_id = running_turn
                        .as_ref()
                        .and_then(|t| t["turnId"].as_str())
                        .or_else(|| live_pending[0]["turnId"].as_str())
                        .unwrap_or_default()
                        .to_owned();
                    let r_id = running_turn
                        .as_ref()
                        .and_then(|t| t["requestId"].as_str().map(str::to_owned))
                        .unwrap_or_else(new_ref);
                    let mut pending_items = Vec::new();
                    for inter in &live_pending {
                        let cref = inter["callRef"].as_str().unwrap_or_default();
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
                            pending_items.push(RecoveredPendingCall {
                                call: c_obj,
                                interaction: inter.clone(),
                                settled_rx: rx,
                            });
                        }
                    }
                    resume_launches.push((cid.clone(), t_id, r_id, Some(pending_items)));
                    recovered_convs.push(cid);
                    continue;
                }
                // P1-10 / P1-8: Drifted session with live pending HITL parks in paused(implementation-drift),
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
                            if live_call_refs.contains(cref) || !paired_refs.insert(cref.to_owned()) {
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

            if val["lifecycle"].as_str() == Some("active") {
                let had_offline_expired = expired_hitl_recs
                    .iter()
                    .any(|r| r["conversationId"].as_str() == Some(cid.as_str()));
                if had_offline_expired
                    && let Some(ref rt) = running_turn
                    && compatible
                {
                    if added_receipts {
                        let mut upd = val.clone();
                        upd["messageCount"] = json!(cursor);
                        upd["updatedAt"] = json!(stamp);
                        changes.push(conversation_change(upd));
                    }
                    resume_launches.push((
                        cid.clone(),
                        rt["turnId"].as_str().unwrap_or_default().to_owned(),
                        rt["requestId"].as_str().unwrap_or_default().to_owned(),
                        None,
                    ));
                    recovered_convs.push(cid);
                    continue;
                }

                if let Some(mut rt) = running_turn {
                    rt["status"] = json!("failed");
                    rt["code"] = json!("interrupted-by-crash");
                    rt["error"] = json!({"code": "interrupted-by-crash", "message": "Turn interrupted by crash."});
                    rt["finishedAt"] = json!(stamp);
                    changes.push(turn_change(rt));
                }
                let mut upd = val.clone();
                upd["messageCount"] = json!(cursor);
                if let Some(obj) = upd.as_object_mut() {
                    obj.remove("pauseReason");
                    obj.remove("pauseNote");
                }
                let next_lc = if upd["retention"].as_str() == Some("ephemeral") {
                    crate::runtime::host::SessionCore::append_close_cleanup_locked(
                        &records_snap,
                        &cid,
                        &stamp,
                        &mut changes,
                    );
                    upd["closedAt"] = json!(stamp);
                    upd["stagedBackfills"] = json!([]);
                    let closed_set = HashSet::from([cid.clone()]);
                    crate::runtime::host::SessionCore::maybe_reset_foreground_on_close_locked(
                        st,
                        &closed_set,
                        &stamp,
                        &mut changes,
                    );
                    "closed"
                } else {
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
                if added_receipts {
                    let mut upd = val.clone();
                    upd["messageCount"] = json!(cursor);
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

        if !changes.is_empty() {
            st.commit_with_timeline_point(&changes, "conversation-turn")?;
        }

        let exp_ids: Vec<&str> = expired_hitl_recs
            .iter()
            .filter_map(|r| r["interactionId"].as_str())
            .collect();
        let res_ids: Vec<&str> = unexpired_by_id
            .values()
            .filter_map(|r| r["interactionId"].as_str())
            .collect();
        Ok((
            json!({
                "recoveredConversations": recovered_convs,
                "expiredInteractions": exp_ids,
                "resumedInteractions": res_ids,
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
