//! Shared HITL & paused-turn recovery helpers (`prepare_paused_hitl_before_resume_locked`).

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::errors::Result;
use crate::records::conversation::message_change;
use crate::records::interaction::{interaction_change, interaction_key, load_interactions};
use crate::runtime::interaction::{
    approval_timeout_receipt, ask_user_fail_timeout_receipt, ask_user_timeout_receipt,
};
use crate::runtime::tools::records::{call_change, error_content};
use crate::util::time::expired;

use crate::runtime::execution::turn_driver::RecoveredPendingCall;

/// Look up an `interaction:<iid>` record from `working_set` (pending) OR on-demand journal `pread`
/// (settled: `resolved`/`expired`/`cancelled`, which are evicted from `working_set` upon settlement).
pub(super) fn load_interaction_record(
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
pub(super) fn mark_ack_call_delivered_in_changes(
    changes: &mut Vec<Value>,
    call_obj: Option<&Value>,
) {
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
