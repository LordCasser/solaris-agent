//! Crash recovery Phase 2 (locked): per-conversation unpaired tool receipt pairing,
//! HITL re-attachment / drift parking, forced-close sealing, 4-class delegation recovery,
//! bounded `<= 512 KiB` settlement commit, and `DependencyWaitGraph` edge synchronization.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::errors::Result;
use crate::records::conversation::{
    CONVERSATION_PREFIX, compact_cancelled_pending_directive, conversation_change,
    conversation_key, load_conversation_turns, load_pending_directives, message_change,
    parse_message_key, pending_directive_change, subtree_close_completed_change,
    subtree_reparent_tombstone_change, turn_change, turn_key,
};
use crate::records::delegation::{
    build_terminal_delegation_outcome, collect_active_delegation_edges, delegation_change,
};
use crate::records::runtime_event::materialize_staged_events_into_changes;
use crate::records::summary::DELEGATION_PREFIX;
use crate::runtime::collaboration::inbox::has_always_wake_inbox;
use crate::runtime::collaboration::settlement::{
    settle_delegations_for_target_turn_locked, settle_delegations_on_pause_locked,
};
use crate::runtime::execution::turn_driver::{ExecutionHost, RecoveredPendingCall};
use crate::runtime::host::{BoundedSettlementPlan, PairedReceiptGroup, SessionCore, SessionState};
use crate::runtime::tools::records::error_content;
use crate::util::ids::new_ref;

use super::hitl::{load_interaction_record, mark_ack_call_delivered_in_changes};
use super::phase1::Phase1RecoveryState;

#[allow(clippy::too_many_arguments)]
pub(super) fn run_recovery_phase2_locked(
    host: &Arc<dyn ExecutionHost>,
    st: &mut SessionState,
    records_snap: &BTreeMap<String, Value>,
    live_running_cids: &HashSet<String>,
    root_cid: &str,
    compatible: bool,
    stamp: &str,
    phase1: Phase1RecoveryState,
    mut changes: Vec<Value>,
    expired_hitl_recs: &[Value],
    resume_launches: &mut Vec<(String, String, String, Option<Vec<RecoveredPendingCall>>)>,
    idle_to_drain: &mut Vec<String>,
) -> Result<Value> {
    let Phase1RecoveryState {
        incomplete_close_roots,
        forced_close_cids,
        incomplete_reparent_ids,
        reparent_updates,
        reparent_bfs_order,
        unexpired_by_cid,
        updated_calls,
    } = phase1;

    // 3. Walk EVERY conversation to pair unpaired assistant toolCalls using `SecondaryMetaIndex`
    // so clean sessions execute ZERO historical `pread`s!
    let mut recovered_convs: Vec<String> = Vec::new();
    let mut resumed_interaction_ids: Vec<String> = Vec::new();
    let mut failed_target_turns: Vec<(String, String)> = Vec::new();
    let mut failed_turn_ids: HashSet<String> = HashSet::new();
    let mut ephemeral_closed_cids: HashSet<String> = HashSet::new();
    let mut drifted_paused_cids: HashSet<String> = HashSet::new();
    let mut resumed_turns: HashSet<(String, String)> = HashSet::new();
    let mut paired_receipt_groups: Vec<PairedReceiptGroup> = Vec::new();

    for (key, val) in records_snap {
        if !key.starts_with(CONVERSATION_PREFIX) || !val.is_object() {
            continue;
        }
        let cid = val["conversationId"].as_str().unwrap_or_default().to_owned();
        let reparent_patch = reparent_updates.get(&cid);
        let reparent_dirty = reparent_patch.is_some();
        let patched_val: Value;
        let val = if let Some((new_parent_opt, new_depth, new_rem)) = reparent_patch {
            let mut v = val.clone();
            if let Some(np) = new_parent_opt {
                v["parentId"] = json!(np);
            }
            v["depth"] = json!(*new_depth);
            v["remainingDepth"] = json!(*new_rem);
            patched_val = v;
            &patched_val
        } else {
            val
        };
        if live_running_cids.contains(&cid) {
            if reparent_dirty {
                let mut upd = val.clone();
                upd["updatedAt"] = json!(stamp);
                changes.push(conversation_change(upd));
                recovered_convs.push(cid);
            }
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
                                load_interaction_record(st, records_snap, iid)?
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

        let turns = load_conversation_turns(records_snap, &cid);
        let running_turn = turns
            .iter()
            .rev()
            .find(|t| t["status"].as_str() == Some("running"))
            .cloned();

        if (has_live_unpaired && !live_pending.is_empty()) || !resolved_paused_items.is_empty() {
            let preserved_call_refs: HashSet<String> = live_call_refs
                .union(&resolved_paused_call_refs)
                .cloned()
                .collect();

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
                if non_drift_paired || reparent_dirty {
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
                if live_paired
                    || reparent_dirty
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
                || reparent_dirty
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

        if val["lifecycle"].as_str() == Some("closed") || is_forced_close {
            let was_unclosed = val["lifecycle"].as_str() != Some("closed");
            let mut upd = val.clone();
            upd["messageCount"] = json!(cursor);
            let mut conv_dirty = added_receipts || reparent_dirty;
            let mut cleaned_closed = added_receipts || reparent_dirty;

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
            if SessionCore::append_close_cleanup_locked(records_snap, &cid, stamp, &mut changes) {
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
                stamp,
                &mut changes,
            ) {
                cleaned_closed = true;
            }
            if conv_dirty {
                upd["updatedAt"] = json!(stamp);
                changes.push(conversation_change(upd));
            }
            ephemeral_closed_cids.insert(cid.clone());
            if cleaned_closed {
                recovered_convs.push(cid);
            }
            continue;
        }

        if (val["lifecycle"].as_str() == Some("active") || is_drift_paused)
            && had_offline_expired
            && let Some(ref rt) = running_turn
            && compatible
        {
            let rt_tid = rt["turnId"].as_str().unwrap_or_default().to_owned();
            if added_receipts || is_drift_paused || reparent_dirty {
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
                SessionCore::append_close_cleanup_locked(records_snap, &cid, stamp, &mut changes);
                upd["closedAt"] = json!(stamp);
                upd["stagedEvents"] = json!([]);
                let closed_set = HashSet::from([cid.clone()]);
                SessionCore::maybe_reset_foreground_on_close_locked(
                    st,
                    &closed_set,
                    stamp,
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
                    stamp,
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
                    stamp,
                    &mut changes,
                );
                materialized_idle = true;
            }
            if added_receipts || materialized_idle || reparent_dirty {
                upd["updatedAt"] = json!(stamp);
                changes.push(conversation_change(upd));
                recovered_convs.push(cid.clone());
            }
            if val["lifecycle"].as_str() == Some("idle") {
                let has_pending_ask = unexpired_by_cid
                    .get(&cid)
                    .is_some_and(|list| list.iter().any(|i| i["kind"].as_str() == Some("ask_user")));
                if !load_pending_directives(records_snap, Some(&cid), true).is_empty()
                    || (!has_pending_ask && has_always_wake_inbox(records_snap, &cid))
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
            records_snap,
            target_cid,
            target_tid,
            "failed",
            crash_outcome.clone(),
            None,
            stamp,
            &mut changes,
        );
        settled_delegations.extend(refs);
    }

    // Class 2: Remaining `queued`/`running` delegations targeting closed/auto-closed conversations.
    let closed_outcome = build_terminal_delegation_outcome("closed", None, None);
    for target_cid in &ephemeral_closed_cids {
        for (k, v) in records_snap {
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
            records_snap,
            target_cid,
            "implementation-drift",
            stamp,
            &mut changes,
        );
        settled_delegations.extend(refs);
    }

    // Class 4: Orphaned `queued` delegations whose `delegatorTurnId` is no longer running.
    let orphan_err = json!({
        "code": "delegator-turn-terminated",
        "message": "Delegator turn ended before queued delegation started.",
    });
    let orphan_outcome = build_terminal_delegation_outcome("cancelled", Some(&orphan_err), None);
    let mut already_changed_keys: HashSet<String> = changes
        .iter()
        .filter_map(|ch| ch["id"].as_str().map(str::to_owned))
        .collect();
    for (k, v) in records_snap {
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

        if let Some(target_cid) = v["targetConversationId"].as_str() {
            for pd in load_pending_directives(records_snap, Some(target_cid), true) {
                if pd["delegationRef"].as_str() == Some(dref) {
                    let pd_ch_key = format!(
                        "conv:{target_cid}:pending-directive:{}",
                        pd["requestId"].as_str().unwrap_or_default()
                    );
                    if already_changed_keys.insert(pd_ch_key) {
                        changes.push(pending_directive_change(
                            compact_cancelled_pending_directive(&pd, stamp, None),
                        ));
                    }
                }
            }
        }
    }

    if !changes.is_empty()
        || !incomplete_close_roots.is_empty()
        || !incomplete_reparent_ids.is_empty()
    {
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
                paired_receipt_groups.push(PairedReceiptGroup::new(msgs, conv_val));
            } else {
                other_changes.extend(msgs);
            }
        }
        // Emit reparent-converged conversations in BFS order before remaining updates so even a
        // mid-recovery crash converges shallower descendants first.
        for rcid in &reparent_bfs_order {
            if let Some(conv_val) = conv_by_cid.remove(rcid) {
                if forced_close_cids.contains(rcid) {
                    phase1_seals.push(conversation_change(conv_val));
                } else {
                    other_changes.push(conversation_change(conv_val));
                }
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
                .push(subtree_close_completed_change(close_root, stamp));
        }
        for reparent_root in &incomplete_reparent_ids {
            plan.final_only_changes
                .push(subtree_reparent_tombstone_change(reparent_root));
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
    Ok(json!({
        "recoveredConversations": recovered_convs,
        "expiredInteractions": exp_ids,
        "resumedInteractions": resumed_interaction_ids,
    }))
}
