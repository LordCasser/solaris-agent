//! Conversation stop & cancellation settlement (`Session::cancel_conversation`,
//! `cancel_conversation_internal`, and shared `settle_conversation_for_stop_locked`).

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::attempt::attempt_change;
use crate::records::conversation::{
    compact_cancelled_pending_directive, conversation_change, is_descendant_in_records,
    load_conversation_turns, load_pending_directives, message_change, pending_directive_change,
    turn_change,
};
use crate::records::delegation::{build_terminal_delegation_outcome, delegation_change};
use crate::records::runtime_event::materialize_staged_events_into_changes;
use crate::records::summary::DELEGATION_PREFIX;
use crate::runtime::collaboration::settlement::{
    cancel_delegation_by_ref_locked, settle_delegations_for_target_turn_locked,
    settle_delegations_on_close_locked,
};
use crate::runtime::host::{BoundedSettlementPlan, SessionCore, SessionState};
use crate::runtime::interaction::InteractionChannel;
use crate::runtime::tools::records::{call_change, error_content};
use crate::session::Session;
use crate::session::directive::{DirectiveOptions, canonical_directive_fingerprint};
use crate::session::registry::children_of_in_records;
use crate::util::time::now;

pub(super) struct StopSettleSummary {
    pub updated_conv: Value,
    pub phase1_close_seal: Option<Value>,
    pub phase2_receipt_group: Option<(Vec<Value>, Value)>,
    pub phase3_settlements: Vec<Value>,
    pub settled_any_work: bool,
    pub has_preserved_follow_up: bool,
    pub removed_delegation_edges: Vec<String>,
}

impl Session {
    pub async fn cancel_conversation(
        self: &Arc<Self>,
        cid: &str,
        cascade_children: bool,
        request_id: Option<&str>,
    ) -> Result<Value> {
        let mut options = DirectiveOptions::new();
        options.conversation_id = Some(cid.to_owned());
        options.cascade_children = cascade_children;
        options.request_id = request_id.map(str::to_owned);
        options.reclaim_queued_inputs = Some(true);
        self.directive("cancel", Vec::new(), options).await
    }

    pub(crate) async fn cancel_conversation_internal(
        self: &Arc<Self>,
        cid: &str,
        cascade_children: bool,
        reclaim_queued_inputs: bool,
        request_id: Option<&str>,
        fingerprint: Option<&str>,
        required_ancestor: Option<&str>,
    ) -> Result<Value> {
        let target_ids = self.with_state(|st| -> Result<Vec<String>> {
            let root = st.get_conversation(cid).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid}))
            })?;
            let ws = st.journal.working_set();
            if let Some(anc) = required_ancestor
                && !is_descendant_in_records(ws, anc, cid)
            {
                return Err(Error::new("not-descendant", 403)
                    .with_details(json!({"callerId": anc, "targetId": cid})));
            }
            if st.is_conversation_closing(cid) {
                return Err(Error::new("conversation-closed", 409)
                    .with_details(json!({"conversationId": cid})));
            }
            let mut ids: Vec<String> = Vec::new();
            if !st.is_conv_record_closed_or_closing(cid, &root) {
                ids.push(cid.to_owned());
            }
            if cascade_children {
                // Traverse with `include_closed = true` to penetrate closed intermediate nodes,
                // collecting ONLY non-closed/non-closing descendants so already-closed nodes
                // never receive redundant writes!
                let mut q = VecDeque::from([cid.to_owned()]);
                let mut seen = HashSet::from([cid.to_owned()]);
                while let Some(cur) = q.pop_front() {
                    for child in children_of_in_records(ws, &cur, true) {
                        if let Some(chid) = child["conversationId"].as_str()
                            && seen.insert(chid.to_owned())
                        {
                            if !st.is_conv_record_closed_or_closing(chid, &child) {
                                ids.push(chid.to_owned());
                            }
                            q.push_back(chid.to_owned());
                        }
                    }
                }
            }
            Ok(ids)
        })?;

        // 1. Abort all live TurnDrivers and in-flight compactions OUTSIDE commit lock (P2-8).
        for tid in &target_ids {
            let drv = self.drivers.lock().unwrap().get(tid).cloned();
            if let Some(d) = drv
                && d.is_running()
            {
                d.abort_for_cancel().await;
            }
            self.compactor.cancel_conversation(tid).await;
        }

        let mut cancelled_hitl: Vec<Value> = Vec::new();
        let mut drain_targets: Vec<String> = Vec::new();
        let mut auto_closed_ephemeral: HashSet<String> = HashSet::new();

        // 2. Single atomic JSONL batch commits ALL cancellations + timeline point!
        let res = self.with_state(|st| -> Result<Value> {
            let ws = st.journal.working_set();
            if let Some(anc) = required_ancestor
                && !is_descendant_in_records(ws, anc, cid)
            {
                return Err(Error::new("not-descendant", 403)
                    .with_details(json!({"callerId": anc, "targetId": cid})));
            }
            if st.is_conversation_closing(cid) {
                return Err(Error::new("conversation-closed", 409)
                    .with_details(json!({"conversationId": cid})));
            }

            let stamp = now();
            let mut plan = BoundedSettlementPlan::new(true, "conversation-turn");
            let records_snap = st.journal.working_set().clone();
            let mut actually_cancelled: Vec<String> = Vec::new();
            let mut removed_delegation_edges: Vec<String> = Vec::new();

            for tid in &target_ids {
                let Some(conv) = st.get_conversation(tid) else {
                    continue;
                };
                if st.is_conv_record_closed_or_closing(tid, &conv) {
                    continue;
                }
                let summary = self.settle_conversation_for_stop_locked(
                    st,
                    &records_snap,
                    tid,
                    conv,
                    reclaim_queued_inputs,
                    false,
                    &stamp,
                    &mut cancelled_hitl,
                )?;
                removed_delegation_edges.extend(summary.removed_delegation_edges);
                actually_cancelled.push(tid.clone());
                if let Some(seal) = summary.phase1_close_seal {
                    plan.phase1_close_seals.push(seal);
                }
                if let Some(rg) = summary.phase2_receipt_group {
                    plan.phase2_paired_receipt_groups.push(rg);
                }
                plan.phase3_settlements.extend(summary.phase3_settlements);
                if summary.updated_conv["lifecycle"].as_str() == Some("closed") {
                    auto_closed_ephemeral.insert(tid.clone());
                } else if summary.has_preserved_follow_up
                    && summary.updated_conv["lifecycle"].as_str() == Some("idle")
                {
                    drain_targets.push(tid.clone());
                }
            }

            if !auto_closed_ephemeral.is_empty() {
                let mut fg_ch = Vec::new();
                SessionCore::maybe_reset_foreground_on_close_locked(
                    st,
                    &auto_closed_ephemeral,
                    &stamp,
                    &mut fg_ch,
                );
                // Place foreground reset right after target seal in Batch 1!
                if !fg_ch.is_empty() {
                    let insert_at = usize::from(!plan.phase1_close_seals.is_empty());
                    for (offset, ch) in fg_ch.into_iter().enumerate() {
                        plan.phase1_close_seals.insert(insert_at + offset, ch);
                    }
                }
            }

            if let Some(rid) = request_id {
                let fp = fingerprint.map(str::to_owned).unwrap_or_else(|| {
                    canonical_directive_fingerprint(
                        "cancel",
                        &[],
                        false,
                        cascade_children,
                        reclaim_queued_inputs,
                    )
                });
                plan.final_directive_receipt = Some(json!({
                    "conversationId": cid,
                    "requestId": rid,
                    "control": "cancel",
                    "fingerprint": fp,
                    "createdAt": stamp,
                }));
            }

            let seq = if plan.is_empty() {
                st.journal.seq()
            } else {
                st.commit_bounded_settlement(plan)?
            };
            if !removed_delegation_edges.is_empty() {
                self.wait_graph
                    .remove_delegation_edges(&removed_delegation_edges);
            }
            let mut out = json!({
                "conversationId": cid,
                "cancelledConversations": actually_cancelled,
                "commitSeq": seq,
            });
            if let Some(rid) = request_id {
                out["requestId"] = json!(rid);
            }
            Ok(out)
        })?;

        // Synchronously finalize HITL and notify waiters BEFORE any `.await` (cancel-safe!).
        if !cancelled_hitl.is_empty() {
            self.interactions.finalize_settled_records(&cancelled_hitl);
        }
        self.notify_state_change();
        if !auto_closed_ephemeral.is_empty() {
            let eph_ids: Vec<String> = auto_closed_ephemeral.into_iter().collect();
            self.background_tasks().stop_conversations(&eph_ids).await;
        }
        // R2-P1-2: Automatically drain preserved queued followUp directives when cancel did NOT reclaim them!
        for tid in drain_targets {
            self.schedule_post_turn_drain(&tid);
        }
        Ok(res)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn settle_conversation_for_stop_locked(
        &self,
        st: &mut SessionState,
        records_snap: &BTreeMap<String, Value>,
        tid: &str,
        conv: Value,
        reclaim_queued_inputs: bool,
        close_permanently: bool,
        stamp: &str,
        cancelled_hitl: &mut Vec<Value>,
    ) -> Result<StopSettleSummary> {
        let mut settled_any_work = false;
        let mut phase3_settlements: Vec<Value> = Vec::new();
        let root_cid = SessionCore::root_conversation_id_locked(st);
        let will_close = close_permanently
            || (conv["retention"].as_str() == Some("ephemeral") && tid != root_cid);

        let (h_ch, h_recs) =
            InteractionChannel::build_cancel_changes_for_conversation_locked(records_snap, tid);
        if !h_ch.is_empty() {
            settled_any_work = true;
        }
        phase3_settlements.extend(h_ch);
        cancelled_hitl.extend(h_recs);

        // Settle orphaned `pending` `attempt:*` ONLY for `purpose ∈ {"turn", "compaction", "recall"}`
        // (NEVER touch valid concurrent read-only `"sideband"` / `"probe"` attempts!).
        let attempt_err_code = if close_permanently {
            "conversation-closed"
        } else {
            "cancelled"
        };
        for (key, val) in records_snap {
            if key.starts_with("attempt:")
                && val.is_object()
                && val["conversationId"].as_str() == Some(tid)
                && val["status"].as_str() == Some("pending")
                && matches!(
                    val["purpose"].as_str(),
                    Some("turn" | "compaction" | "recall")
                )
            {
                let mut upd_att = val.clone();
                upd_att["status"] = json!("cancelled");
                upd_att["error"] = json!({"code": attempt_err_code});
                upd_att["finishedAt"] = json!(stamp);
                phase3_settlements.push(attempt_change(upd_att));
                settled_any_work = true;
            }
        }

        let mut has_preserved_follow_up = false;
        let mut reclaimed_delegation_refs: Vec<String> = Vec::new();
        if will_close {
            if SessionCore::append_close_cleanup_locked(
                records_snap,
                tid,
                stamp,
                &mut phase3_settlements,
            ) {
                settled_any_work = true;
            }
            if let Some(drv) = self.drivers.lock().unwrap().get(tid) {
                drv.clear_pending_queues_locked();
            }
        } else {
            for pd in load_pending_directives(records_snap, Some(tid), true) {
                if reclaim_queued_inputs || pd["control"].as_str() != Some("followUp") {
                    if let Some(dref) = pd["delegationRef"].as_str() {
                        reclaimed_delegation_refs.push(dref.to_owned());
                    }
                    phase3_settlements.push(pending_directive_change(
                        compact_cancelled_pending_directive(&pd, stamp, None),
                    ));
                    settled_any_work = true;
                } else {
                    has_preserved_follow_up = true;
                }
            }
            // P2-2: Clear in-memory driver `steer_queue` / `interrupt_queue` even when
            // `!drv.is_running()` (`paused`/`idle`) so cancelled directives cannot linger in RAM.
            if let Some(drv) = self.drivers.lock().unwrap().get(tid) {
                drv.clear_pending_queues_locked();
            }
        }

        let mut active_turn_id: Option<String> = None;
        let mut active_req_id: Option<String> = None;
        for mut t in load_conversation_turns(records_snap, tid) {
            if t["status"].as_str() == Some("running") {
                active_turn_id = t["turnId"].as_str().map(str::to_owned);
                active_req_id = t["requestId"].as_str().map(str::to_owned);
                t["status"] = json!("cancelled");
                t["finishedAt"] = json!(stamp);
                phase3_settlements.push(turn_change(t));
                settled_any_work = true;
            }
        }

        // Schema v7: Atomically settle delegations targeting `tid` + collect mirror edges to remove.
        let mut removed_delegation_edges: Vec<String> = Vec::new();
        let mut settled_drefs: HashSet<String> = HashSet::new();
        if close_permanently {
            let closing_set = HashSet::from([tid.to_owned()]);
            let closed_refs = settle_delegations_on_close_locked(
                records_snap,
                &closing_set,
                &settled_drefs,
                stamp,
                &mut phase3_settlements,
            );
            if !closed_refs.is_empty() {
                settled_any_work = true;
            }
            for r in closed_refs {
                settled_drefs.insert(r.clone());
                removed_delegation_edges.push(r);
            }
        } else {
            // 1. Real terminal status (`cancelled`) of cancelled running turn takes priority over `ephemeral` close!
            if let Some(ref atid) = active_turn_id {
                let err_obj =
                    json!({"code": "cancelled", "message": "Delegated turn was cancelled."});
                let outcome = build_terminal_delegation_outcome("cancelled", Some(&err_obj), None);
                let refs = settle_delegations_for_target_turn_locked(
                    records_snap,
                    tid,
                    atid,
                    "cancelled",
                    outcome,
                    None,
                    stamp,
                    &mut phase3_settlements,
                );
                if !refs.is_empty() {
                    settled_any_work = true;
                }
                for r in refs {
                    settled_drefs.insert(r.clone());
                    removed_delegation_edges.push(r);
                }
            }
            // 2. Reclaimed queued delegation directives settle to `cancelled`.
            for dref in &reclaimed_delegation_refs {
                if !settled_drefs.contains(dref)
                    && cancel_delegation_by_ref_locked(
                        records_snap,
                        dref,
                        stamp,
                        &mut phase3_settlements,
                    )
                {
                    settled_drefs.insert(dref.clone());
                    removed_delegation_edges.push(dref.clone());
                    settled_any_work = true;
                }
            }
            // 3. If `ephemeral` auto-close, settle any remaining unsettled delegations targeting `tid` as `closed`.
            if will_close {
                let closed_outcome = build_terminal_delegation_outcome("closed", None, None);
                for (k, v) in records_snap {
                    if !k.starts_with(DELEGATION_PREFIX) || !v.is_object() {
                        continue;
                    }
                    if v["targetConversationId"].as_str() != Some(tid) {
                        continue;
                    }
                    if !matches!(v["status"].as_str(), Some("queued" | "running")) {
                        continue;
                    }
                    let Some(dref) = v["delegationRef"].as_str() else {
                        continue;
                    };
                    if !settled_drefs.insert(dref.to_owned()) {
                        continue;
                    }
                    let mut upd_d = v.clone();
                    upd_d["status"] = json!("closed");
                    upd_d["settledAt"] = json!(stamp);
                    upd_d["outcome"] = closed_outcome.clone();
                    phase3_settlements.push(delegation_change(upd_d));
                    removed_delegation_edges.push(dref.to_owned());
                    settled_any_work = true;
                }
            }
        }
        // QNX isolation: remove outbound mirror wait-graph edges owned by `tid`'s stopped turn.
        if let Some(ref atid) = active_turn_id {
            removed_delegation_edges.extend(
                st.journal
                    .collect_outbound_unsettled_delegation_refs(tid, atid),
            );
        }

        // R2-P1-1: Track freshly finalized running calls so paired tool receipts below
        // preserve "result-unknown" for dispatched non-idempotent tools!
        let mut updated_calls: HashMap<String, Value> = HashMap::new();
        for (key, val) in records_snap {
            if key.starts_with("call:")
                && val.is_object()
                && val["conversationId"].as_str() == Some(tid)
                && val["status"].as_str() == Some("running")
            {
                let dispatched = val["dispatchStarted"].as_bool().unwrap_or(false);
                let tname = val["name"].as_str().unwrap_or_default();
                let replay_safe = self
                    .surface_snapshot()
                    .all_tools
                    .get(tname)
                    .is_some_and(|t| t.replay == "safe");
                let uncertain = dispatched && !replay_safe;
                let code = if uncertain { "result-unknown" } else { "cancelled" };
                let msg = if uncertain {
                    "Non-idempotent tool call was cancelled after dispatch started; external side effect is uncertain."
                } else if close_permanently {
                    "Conversation was closed."
                } else {
                    "Conversation was cancelled."
                };
                let rc = error_content(code, Some(msg));
                let mut upd_call = val.clone();
                upd_call["status"] = json!(if dispatched { "failed" } else { "not-executed" });
                upd_call["error"] = json!({"code": code, "effectUncertain": uncertain});
                if uncertain {
                    upd_call["effectUncertain"] = json!(true);
                }
                upd_call["receiptContent"] = json!(rc);
                upd_call["receiptIsError"] = json!(true);
                upd_call["finishedAt"] = json!(stamp);
                if let Some(cr) = upd_call["callRef"].as_str() {
                    updated_calls.insert(cr.to_owned(), upd_call.clone());
                }
                phase3_settlements.push(call_change(upd_call));
                settled_any_work = true;
            }
        }

        let orig_cursor = conv["messageCount"].as_u64().unwrap_or(0);
        let mut upd = conv;
        let mut cursor = orig_cursor;
        let mut paired_msg_changes: Vec<Value> = Vec::new();
        let unpaired = st.journal.unpaired_assistant_msg_indices(tid);
        if !unpaired.is_empty() {
            let mut paired_refs: HashSet<String> = st
                .journal
                .active_conversation_messages_meta(tid)
                .map(|slots| {
                    slots
                        .values()
                        .filter(|s| s.meta.role == "tool")
                        .filter_map(|s| s.meta.call_ref.clone())
                        .collect()
                })
                .unwrap_or_default();
            for (idx, seq) in unpaired {
                let Some(m) = st.journal.read_message_at_seq(tid, idx, seq)? else {
                    continue;
                };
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
                        let call_obj = if let Some(u) = updated_calls.get(cref) {
                            Some(u.clone())
                        } else {
                            st.journal
                                .get_record(&format!("call:{cref}"))?
                                .filter(|v| v.is_object())
                        };
                        let (rc, is_err) = match call_obj.as_ref() {
                            Some(co)
                                if co["status"].as_str() != Some("running")
                                    && co["receiptContent"].is_string() =>
                            {
                                (
                                    co["receiptContent"]
                                        .as_str()
                                        .unwrap_or_default()
                                        .to_owned(),
                                    co["receiptIsError"].as_bool().unwrap_or(false),
                                )
                            }
                            _ => (
                                error_content(
                                    "cancelled",
                                    Some(if close_permanently {
                                        "Conversation was closed."
                                    } else {
                                        "Conversation was cancelled."
                                    }),
                                ),
                                true,
                            ),
                        };
                        paired_msg_changes.push(message_change(
                            tid,
                            json!({
                                "index": cursor,
                                "role": "tool",
                                "content": rc,
                                "callRef": cref,
                                "callId": tc["id"],
                                "name": tc["name"],
                                "isError": is_err,
                                "turnId": m["turnId"].as_str().or(active_turn_id.as_deref()).unwrap_or("cancelled"),
                                "requestId": m["requestId"].as_str().or(active_req_id.as_deref()).unwrap_or("cancelled"),
                                "createdAt": stamp,
                            }),
                        ));
                        cursor += 1;
                        settled_any_work = true;
                    }
                }
            }
        }
        let was_already_closed = upd["lifecycle"].as_str() == Some("closed");
        let had_active_or_pause = upd.get("activeTurnId").is_some_and(|v| !v.is_null())
            || upd.get("pauseReason").is_some_and(|v| !v.is_null())
            || upd.get("pauseNote").is_some_and(|v| !v.is_null());
        let had_staged_events = upd
            .get("stagedEvents")
            .and_then(Value::as_array)
            .is_some_and(|a| !a.is_empty());

        upd["messageCount"] = json!(cursor);
        if let Some(obj) = upd.as_object_mut() {
            obj.remove("activeTurnId");
            obj.remove("pauseReason");
            obj.remove("pauseNote");
        }
        let mut phase1_close_seal: Option<Value> = None;
        let mut already_closed_conv_changed = false;
        if !was_already_closed {
            if will_close {
                upd["lifecycle"] = json!("closed");
                upd["closedAt"] = json!(stamp);
                upd["stagedEvents"] = json!([]);
                upd["updatedAt"] = json!(stamp);
                let mut seal = upd.clone();
                seal["messageCount"] = json!(orig_cursor);
                phase1_close_seal = Some(conversation_change(seal));
            } else {
                if materialize_staged_events_into_changes(
                    tid,
                    &mut upd,
                    None,
                    None,
                    stamp,
                    &mut paired_msg_changes,
                ) > 0
                {
                    settled_any_work = true;
                }
                upd["lifecycle"] = json!("idle");
                upd["updatedAt"] = json!(stamp);
            }
        } else {
            // P0-1: Already-closed node (e.g. sealed in Batch 1 before a crash) keeps its
            // original `closedAt`, emits NO redundant `phase1_close_seal`, and only emits an
            // updated `conversation:<tid>` record when `messageCount`/`stagedEvents`/active-pause
            // fields actually changed.
            if had_staged_events {
                upd["stagedEvents"] = json!([]);
            }
            if cursor != orig_cursor || had_active_or_pause || had_staged_events {
                already_closed_conv_changed = true;
                settled_any_work = true;
                upd["updatedAt"] = json!(stamp);
            }
        }

        let phase2_receipt_group = if !paired_msg_changes.is_empty() {
            Some((paired_msg_changes, upd.clone()))
        } else {
            if phase1_close_seal.is_none() && (!was_already_closed || already_closed_conv_changed) {
                phase3_settlements.push(conversation_change(upd.clone()));
            }
            None
        };

        Ok(StopSettleSummary {
            updated_conv: upd,
            phase1_close_seal,
            phase2_receipt_group,
            phase3_settlements,
            settled_any_work,
            has_preserved_follow_up,
            removed_delegation_edges,
        })
    }
}
