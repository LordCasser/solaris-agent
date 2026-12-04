//! Conversation turn control: `resume`, `cancel_conversation`, convergent subtree `close`,
//! and post-turn follow-up drain.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::attempt::attempt_change;
use crate::records::conversation::{
    active_subtree_close_roots, compact_cancelled_pending_directive, conversation_change,
    is_descendant_in_records, load_conversation_turns, load_pending_directives, load_queued_inbox,
    message_change, pending_directive_change, subtree_close_completed_change, turn_change,
};
use crate::records::delegation::{
    build_terminal_delegation_outcome, cancel_delegation_by_ref_locked,
    collect_active_delegation_edges, collect_outbound_unsettled_delegation_refs, delegation_change,
    delegation_key, settle_delegations_for_target_turn_locked, settle_delegations_on_close_locked,
};
use crate::records::runtime_event::{
    build_delegation_assigned_event_message, materialize_staged_events_into_changes,
};
use crate::records::summary::DELEGATION_PREFIX;
use crate::runtime::collaboration::inbox::{has_always_wake_inbox, has_pending_ask_user};
use crate::runtime::execution::recovery::prepare_paused_hitl_before_resume_locked;
use crate::runtime::execution::turn_driver::{RecoveredPendingCall, apply_binding_behaviors};
use crate::runtime::host::{BoundedSettlementPlan, SessionCore, SessionState};
use crate::runtime::interaction::InteractionChannel;
use crate::runtime::tools::records::{call_change, error_content};
use crate::session::Session;
use crate::session::directive::canonical_directive_fingerprint;
use crate::session::registry::children_of_in_records;
use crate::surface::{
    BindingFallbackPhase, BindingFallbackReason, resolve_binding_with_fallback,
};
use crate::util::ids::new_ref;
use crate::util::time::now;

pub(crate) struct CloseSubtreeOutcome {
    pub record: Value,
    pub closed_subtree_count: usize,
    pub already_closed: bool,
}

struct StopSettleSummary {
    updated_conv: Value,
    phase1_close_seal: Option<Value>,
    phase2_receipt_group: Option<(Vec<Value>, Value)>,
    phase3_settlements: Vec<Value>,
    settled_any_work: bool,
    has_preserved_follow_up: bool,
    removed_delegation_edges: Vec<String>,
}

impl Session {
    pub async fn resume(self: &Arc<Self>, conversation_id: Option<&str>) -> Result<Value> {
        self.ensure_compatible()?;
        let cid = self.with_state(|st| {
            let id = conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st));
            let conv = st.get_conversation(&id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": id}))
            })?;
            if st.is_conv_record_closed_or_closing(&id, &conv) {
                return Err(Error::new("conversation-closed", 409)
                    .with_details(json!({"conversationId": id})));
            }
            Ok(id)
        })?;
        // P0-6: Await any finishing post-pause cleanup on the existing driver BEFORE launching a resumed turn!
        // Bind outside `if let` so the `MutexGuard` is dropped BEFORE `.await` (keeps `resume()` `Send` and deadlock-free!).
        let existing_drv = self.drivers.lock().unwrap().get(&cid).cloned();
        if let Some(existing_drv) = existing_drv {
            existing_drv.wait_until_stopped().await;
        }
        let mut launch_info: Option<(String, String, bool, Option<Vec<RecoveredPendingCall>>)> =
            None;
        let mut settled_hitl: Vec<Value> = Vec::new();
        let mut should_drain = false;

        let res = self.with_state(|st| -> Result<Value> {
            let conv = st.get_conversation(&cid).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid}))
            })?;
            if st.is_conv_record_closed_or_closing(&cid, &conv) {
                return Err(Error::new("conversation-closed", 409)
                    .with_details(json!({"conversationId": cid})));
            }
            let lc = conv["lifecycle"].as_str().unwrap_or_default();
            if lc == "idle" {
                let has_queued_directives =
                    !load_pending_directives(st.journal.working_set(), Some(&cid), true).is_empty();
                let has_wake_inbox = has_always_wake_inbox(st.journal.working_set(), &cid)
                    && !has_pending_ask_user(st.journal.working_set(), &cid);
                if has_queued_directives || has_wake_inbox {
                    should_drain = true;
                    return Ok(json!({"conversationId": cid, "status": "draining"}));
                }
                return Err(Error::new("not-paused", 409)
                    .with_details(json!({"conversationId": cid, "lifecycle": "idle"})));
            }
            if lc != "paused" {
                return Err(Error::new("not-paused", 409)
                    .with_details(json!({"conversationId": cid, "lifecycle": lc})));
            }
            if conv["pauseReason"].as_str() == Some("quota_paused") {
                let pk = conv["profileKey"].as_str().unwrap_or_default();
                let profile = self.get_profile(pk)?;
                let eff_lim = st.effective_limits(&profile);
                if let Some(limit) = eff_lim.max_session_tokens {
                    let actual = st.journal.confirmed_session_tokens_lower_bound()?;
                    if actual >= limit {
                        return Err(Error::new("session-token-quota-reached", 429)
                            .with_details(json!({"limit": limit, "actual": actual})));
                    }
                }
            }
            let stamp = now();
            let turns = load_conversation_turns(st.journal.working_set(), &cid);
            let running_turn = turns
                .iter()
                .rev()
                .find(|t| t["status"].as_str() == Some("running"));
            let (turn_id, req_id, fresh) = match running_turn {
                Some(t) => (
                    t["turnId"].as_str().unwrap_or_default().to_owned(),
                    t["requestId"].as_str().unwrap_or_default().to_owned(),
                    false,
                ),
                None => (new_ref(), new_ref(), true),
            };
            let mut changes: Vec<Value> = Vec::new();
            let mut cursor = conv["messageCount"].as_u64().unwrap_or(0);
            let snap = self.surface_snapshot();
            // P0-4: Before transitioning `paused -> active`, atomically settle any offline-expired
            // pending HITL & unpaired tool calls, and attach any surviving live HITL waiters so
            // `resume_recovered_interactions` pairs them cleanly.
            let pending_items = prepare_paused_hitl_before_resume_locked(
                st,
                &self.interactions,
                &snap,
                &cid,
                &turn_id,
                &req_id,
                &stamp,
                false,
                true,
                &mut cursor,
                &mut changes,
                &mut settled_hitl,
            )?;
            let mut upd = conv;
            upd["messageCount"] = json!(cursor);
            upd["lifecycle"] = json!("active");
            upd["activeTurnId"] = json!(turn_id);
            if let Some(obj) = upd.as_object_mut() {
                obj.remove("pauseReason");
                obj.remove("pauseNote");
            }
            upd["updatedAt"] = json!(stamp);
            changes.push(conversation_change(upd));
            if fresh {
                changes.push(turn_change(json!({
                    "turnId": turn_id,
                    "conversationId": cid,
                    "requestId": req_id,
                    "status": "running",
                    "createdAt": stamp,
                })));
            }
            st.commit_changes(&changes)?;
            // P0-2: Re-inject active outbound delegation edges under strict lock order `commitMutex -> waitGraph`.
            self.wait_graph
                .sync_delegation_edges(collect_active_delegation_edges(st.journal.working_set()));
            launch_info = Some((turn_id.clone(), req_id, fresh, pending_items));
            Ok(json!({"conversationId": cid, "turnId": turn_id, "status": "resumed"}))
        })?;

        if !settled_hitl.is_empty() {
            self.interactions.finalize_settled_records(&settled_hitl);
        }
        if !self.is_closing() {
            if let Some((tid, rid, fresh, pending_items)) = launch_info {
                self.driver_for(&cid)
                    .start_turn(tid, rid, fresh, pending_items);
            }
            if should_drain {
                self.drain_one_follow_up(&cid).await;
            }
        }
        self.notify_state_change();
        Ok(res)
    }

    pub async fn cancel_conversation(
        self: &Arc<Self>,
        cid: &str,
        cascade_children: bool,
        request_id: Option<&str>,
    ) -> Result<Value> {
        self.cancel_conversation_internal(cid, cascade_children, true, request_id, None, None)
            .await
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
    fn settle_conversation_for_stop_locked(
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
            removed_delegation_edges.extend(collect_outbound_unsettled_delegation_refs(
                records_snap,
                tid,
                atid,
            ));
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

    /// Convergent, race-free, cancel-safe subtree closure:
    /// 1. Upfront `ensure_compatible()`.
    /// 2. Under `with_state`, verify `cid` exists, reject `session:meta.rootConversationId`
    ///    (`409 cannot-close-root`), atomically check `required_ancestor`, BFS full subtree
    ///    (`include_closed = true`), and increment ref-counted `closing_conversations` barrier.
    /// 3. BEFORE checking `target_ids.is_empty()` fast-return, quiesce ALL live drivers and
    ///    compactions across `all_subtree_ids` outside `with_state`.
    /// 4. Once quiescent, atomically settle pending HITL/attempts/directives/inbox/turns/calls/
    ///    delegations/unpaired tool calls, clear `stagedEvents`, close every node, and reset foreground to
    ///    `rootConversationId` when closed.
    /// 5. Synchronously finalize HITL and notify state waiters BEFORE any `.await`, then
    ///    cancel-safely stop all background tasks (including `detached`) across `all_subtree_ids`.
    pub(crate) async fn close_subtree_internal(
        self: &Arc<Self>,
        cid: &str,
        required_ancestor: Option<&str>,
    ) -> Result<CloseSubtreeOutcome> {
        self.ensure_compatible()?;

        struct CloseBarrierGuard<'a> {
            session: &'a Session,
            registered: HashSet<String>,
        }
        impl<'a> CloseBarrierGuard<'a> {
            fn new(session: &'a Session) -> Self {
                Self {
                    session,
                    registered: HashSet::new(),
                }
            }
            fn register_locked(&mut self, st: &mut SessionState, ids: &[String]) {
                for id in ids {
                    if self.registered.insert(id.clone()) {
                        *st.closing_conversations.entry(id.clone()).or_insert(0) += 1;
                    }
                }
            }
        }
        impl Drop for CloseBarrierGuard<'_> {
            fn drop(&mut self) {
                if self.registered.is_empty() {
                    return;
                }
                {
                    let mut st = self.session.core.lock_state_raw();
                    for id in &self.registered {
                        if let Some(cnt) = st.closing_conversations.get_mut(id) {
                            *cnt = cnt.saturating_sub(1);
                            if *cnt == 0 {
                                st.closing_conversations.remove(id);
                            }
                        }
                    }
                }
                self.session.notify_state_change();
            }
        }

        let mut barrier = CloseBarrierGuard::new(self);
        let mut settled_hitl: Vec<Value> = Vec::new();
        let mut subtree_cleanup_ids: Vec<String> = Vec::new();
        let mut did_commit = false;

        let res = loop {
            let mut to_abort_drivers: Vec<String> = Vec::new();
            let mut to_cancel_compactions: Vec<String> = Vec::new();

            let attempt = self.with_state(|st| -> Result<Option<CloseSubtreeOutcome>> {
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

                let session_root_id = SessionCore::root_conversation_id_locked(st);
                if cid == session_root_id {
                    return Err(Error::new("cannot-close-root", 409)
                        .with_details(json!({"conversationId": session_root_id})));
                }

                let mut all_subtree_ids: Vec<String> = vec![cid.to_owned()];
                let mut target_ids: Vec<String> = Vec::new();
                let mut q = VecDeque::from([cid.to_owned()]);
                let mut seen = HashSet::from([cid.to_owned()]);
                if root["lifecycle"].as_str() != Some("closed") {
                    target_ids.push(cid.to_owned());
                }
                while let Some(cur) = q.pop_front() {
                    for child in children_of_in_records(ws, &cur, true) {
                        if let Some(chid) = child["conversationId"].as_str()
                            && seen.insert(chid.to_owned())
                        {
                            all_subtree_ids.push(chid.to_owned());
                            if child["lifecycle"].as_str() != Some("closed") {
                                target_ids.push(chid.to_owned());
                            }
                            q.push_back(chid.to_owned());
                        }
                    }
                }

                // Register ref-counted barrier for the entire subtree BEFORE quiescing or returning!
                barrier.register_locked(st, &all_subtree_ids);

                // Quiesce live drivers and compactions across ALL nodes in `all_subtree_ids`
                // BEFORE checking the `already_closed` fast-return (fixes P1-1!).
                for tid in &all_subtree_ids {
                    if self.is_driver_running(tid) {
                        to_abort_drivers.push(tid.clone());
                    }
                    if self.compactor.is_running(tid) {
                        to_cancel_compactions.push(tid.clone());
                    }
                }
                if !to_abort_drivers.is_empty() || !to_cancel_compactions.is_empty() {
                    return Ok(None);
                }

                let needs_fg_reset =
                    SessionCore::needs_foreground_reset_on_close_locked(st, &seen);
                let lingering_intent_roots: Vec<String> = {
                    let mut roots: Vec<String> =
                        active_subtree_close_roots(st.journal.working_set())
                            .into_iter()
                            .filter(|r| seen.contains(r))
                            .collect();
                    roots.sort();
                    roots
                };

                if target_ids.is_empty() && !needs_fg_reset && lingering_intent_roots.is_empty() {
                    subtree_cleanup_ids = all_subtree_ids;
                    return Ok(Some(CloseSubtreeOutcome {
                        record: root,
                        closed_subtree_count: 0,
                        already_closed: true,
                    }));
                }

                let stamp = now();
                let mut plan = BoundedSettlementPlan::new(false, "conversation-turn");
                plan.chunked_subtree_close_intent = Some((cid.to_owned(), stamp.clone()));
                for r in &lingering_intent_roots {
                    plan.final_only_changes
                        .push(subtree_close_completed_change(r, &stamp));
                }
                let records_snap = st.journal.working_set().clone();

                // P0-1: Include EVERY already-closed node reachable under any crashed
                // `subtree-close:<r>` root in `lingering_intent_roots` so Batch-1-sealed nodes'
                // Phase 2/3 residuals (running turns, unpaired calls, HITL, inbox/directives,
                // delegations) are completely settled before any intent is marked `"completed"`.
                let mut lingering_reachable: HashSet<String> = HashSet::new();
                if !lingering_intent_roots.is_empty() {
                    let mut lq: VecDeque<String> = VecDeque::new();
                    for r in &lingering_intent_roots {
                        if lingering_reachable.insert(r.clone()) {
                            lq.push_back(r.clone());
                        }
                    }
                    while let Some(cur) = lq.pop_front() {
                        for child in children_of_in_records(&records_snap, &cur, true) {
                            if let Some(chid) = child["conversationId"].as_str()
                                && lingering_reachable.insert(chid.to_owned())
                            {
                                lq.push_back(chid.to_owned());
                            }
                        }
                    }
                }
                let target_set: HashSet<&str> = target_ids.iter().map(String::as_str).collect();
                let settle_ids: Vec<&String> = all_subtree_ids
                    .iter()
                    .filter(|tid| {
                        target_set.contains(tid.as_str())
                            || lingering_reachable.contains(tid.as_str())
                    })
                    .collect();

                let mut settled_any_work = false;
                let mut updated_root: Option<Value> = None;
                let mut root_has_phase1_seal = false;
                let mut removed_delegation_edges: Vec<String> = Vec::new();

                for tid in settle_ids {
                    let Some(conv) = st.get_conversation(tid) else {
                        continue;
                    };
                    let summary = self.settle_conversation_for_stop_locked(
                        st,
                        &records_snap,
                        tid,
                        conv,
                        true,
                        true,
                        &stamp,
                        &mut settled_hitl,
                    )?;
                    removed_delegation_edges.extend(summary.removed_delegation_edges);
                    if summary.settled_any_work {
                        settled_any_work = true;
                    }
                    if let Some(seal) = summary.phase1_close_seal {
                        if tid == cid {
                            root_has_phase1_seal = true;
                        }
                        plan.phase1_close_seals.push(seal);
                    }
                    if tid == cid {
                        updated_root = Some(summary.updated_conv);
                    }
                    if let Some(rg) = summary.phase2_receipt_group {
                        plan.phase2_paired_receipt_groups.push(rg);
                    }
                    plan.phase3_settlements.extend(summary.phase3_settlements);
                }

                // Invariant 1 (P1-6): Always insert foreground reset at the front of
                // `phase1_close_seals` (index 0 when root was already closed, or index 1 right
                // after the target root close seal) so even very wide subtrees (`> 512 KiB` of
                // close seals) ALWAYS commit target root seal + foreground reset in Batch 1!
                let mut fg_reset_changes = Vec::new();
                SessionCore::maybe_reset_foreground_on_close_locked(
                    st,
                    &seen,
                    &stamp,
                    &mut fg_reset_changes,
                );
                if !fg_reset_changes.is_empty() {
                    let insert_at =
                        usize::from(root_has_phase1_seal && !plan.phase1_close_seals.is_empty());
                    for (offset, ch) in fg_reset_changes.into_iter().enumerate() {
                        plan.phase1_close_seals.insert(insert_at + offset, ch);
                    }
                }

                plan.emit_safe_point = settled_any_work || !lingering_intent_roots.is_empty();
                st.commit_bounded_settlement(plan)?;
                if !removed_delegation_edges.is_empty() {
                    self.wait_graph
                        .remove_delegation_edges(&removed_delegation_edges);
                }
                did_commit = true;

                let closed_subtree_count = target_ids.len();
                let already_closed = closed_subtree_count == 0;
                subtree_cleanup_ids = all_subtree_ids;
                let record = updated_root.unwrap_or(root);
                Ok(Some(CloseSubtreeOutcome {
                    record,
                    closed_subtree_count,
                    already_closed,
                }))
            })?;

            if let Some(outcome) = attempt {
                break outcome;
            }

            for tid in to_abort_drivers {
                let drv = self.drivers.lock().unwrap().get(&tid).cloned();
                if let Some(d) = drv
                    && d.is_running()
                {
                    d.abort_for_cancel().await;
                }
            }
            for tid in to_cancel_compactions {
                self.compactor.cancel_conversation(&tid).await;
            }
        };

        // Synchronously finalize HITL and wake state listeners BEFORE any `.await` (cancel-safe!).
        if !settled_hitl.is_empty() {
            self.interactions.finalize_settled_records(&settled_hitl);
        }
        if did_commit {
            self.notify_state_change();
        }
        self.background_tasks()
            .stop_conversations(&subtree_cleanup_ids)
            .await;
        drop(barrier);
        Ok(res)
    }

    pub(crate) async fn close_conversation_for_tool(
        self: &Arc<Self>,
        caller_id: &str,
        cid: &str,
    ) -> Result<Value> {
        let outcome = self.close_subtree_internal(cid, Some(caller_id)).await?;
        let mut out = json!({
            "conversationId": cid,
            "lifecycle": "closed",
            "closedSubtreeCount": outcome.closed_subtree_count,
            "alreadyClosed": outcome.already_closed,
        });
        if let Some(ca) = outcome.record.get("closedAt").filter(|v| v.is_string()) {
            out["closedAt"] = ca.clone();
        }
        Ok(out)
    }

    // ==================== Post-Turn Follow-Up Drain ====================

    pub(crate) fn schedule_post_turn_drain(self: &Arc<Self>, cid: &str) {
        if self.core.is_closed_or_closing() {
            return;
        }
        let sess = Arc::clone(self);
        let cid_owned = cid.to_owned();
        tokio::spawn(async move {
            sess.drain_one_follow_up(&cid_owned).await;
        });
    }

    pub(crate) async fn drain_one_follow_up(self: &Arc<Self>, cid: &str) {
        if self.core.is_closed_or_closing() {
            return;
        }
        enum DrainOutcome {
            None,
            AbsorbedIdle,
            LaunchTurn(String, String),
        }

        let outcome = self
            .with_state(|st| -> Result<DrainOutcome> {
                if self.implementation_info_locked(st)["compatible"].as_bool() != Some(true) {
                    return Ok(DrainOutcome::None);
                }
                let Some(conv) = st.get_conversation(cid) else {
                    return Ok(DrainOutcome::None);
                };
                if st.is_conv_record_closed_or_closing(cid, &conv)
                    || conv["lifecycle"].as_str() != Some("idle")
                    || self.is_driver_running(cid)
                {
                    return Ok(DrainOutcome::None);
                }

                let snap = self.surface_snapshot();
                let pk = conv["profileKey"].as_str().unwrap_or_default();
                let profile = snap.profiles.get(pk);
                let raw_queued =
                    load_pending_directives(st.journal.working_set(), Some(cid), true);
                // P2-1: Partition strictly as `interrupt` (FIFO) -> `steer` (FIFO) -> `followUp` (FIFO),
                // matching `boundary.rs` and `directive.rs`.
                let mut queued = Vec::with_capacity(raw_queued.len());
                for ctrl in ["interrupt", "steer", "followUp"] {
                    for pd in &raw_queued {
                        if pd["control"].as_str() == Some(ctrl) {
                            queued.push(pd.clone());
                        }
                    }
                }
                for pd in raw_queued {
                    if !matches!(
                        pd["control"].as_str(),
                        Some("interrupt" | "steer" | "followUp")
                    ) {
                        queued.push(pd);
                    }
                }

                let stamp = now();
                let orig_model = conv["activeBinding"]["model"].as_str().map(str::to_owned);
                let mut upd_conv = conv;
                let mut fallback_reason: Option<BindingFallbackReason> = None;
                let mut changes: Vec<Value> = Vec::new();
                let mut absorbed_count: usize = 0;
                let mut absorbed_req_ids: HashSet<String> = HashSet::new();
                let mut msg_directive: Option<Value> = None;

                if let Some(prof) = profile {
                    let base_fb = resolve_binding_with_fallback(
                        &snap,
                        self.binding_fallback(),
                        BindingFallbackPhase::Execution,
                        self.session_id(),
                        cid,
                        prof,
                        &upd_conv["activeBinding"],
                    )?;
                    if let (Some(upd_ab), Some(reason)) =
                        (base_fb.updated_active_binding, base_fb.fallback_reason)
                    {
                        upd_conv["activeBinding"] = upd_ab;
                        fallback_reason = Some(reason);
                    }
                }

                for pd in queued {
                    let is_delegation = pd.get("delegationRef").and_then(Value::as_str).is_some();
                    let behaviors = pd["behaviors"].as_array().cloned().unwrap_or_default();
                    let has_msg = is_delegation
                        || pd["hasMessage"].as_bool().unwrap_or_else(|| {
                            behaviors
                                .iter()
                                .any(|b| b["type"].as_str() == Some("message"))
                        });
                    if !has_msg {
                        if !behaviors.is_empty() {
                            upd_conv["activeBinding"] = apply_binding_behaviors(
                                &upd_conv["activeBinding"],
                                &behaviors,
                                profile,
                                Some(&snap.providers),
                            );
                            if let Some(prof) = profile {
                                let fb = resolve_binding_with_fallback(
                                    &snap,
                                    self.binding_fallback(),
                                    BindingFallbackPhase::Execution,
                                    self.session_id(),
                                    cid,
                                    prof,
                                    &upd_conv["activeBinding"],
                                )?;
                                if let (Some(upd_ab), Some(reason)) =
                                    (fb.updated_active_binding, fb.fallback_reason)
                                {
                                    upd_conv["activeBinding"] = upd_ab;
                                    fallback_reason = Some(reason);
                                }
                            }
                        }
                        if let Some(rid) = pd["requestId"].as_str().filter(|s| !s.is_empty()) {
                            absorbed_req_ids.insert(rid.to_owned());
                        }
                        let mut absorbed_pd = pd;
                        absorbed_pd["status"] = json!("absorbed");
                        absorbed_pd["absorbedAt"] = json!(stamp);
                        changes.push(pending_directive_change(absorbed_pd));
                        absorbed_count += 1;
                    } else {
                        msg_directive = Some(pd);
                        break;
                    }
                }

                let prune_driver_queues = |ids: &HashSet<String>| {
                    if !ids.is_empty()
                        && let Some(drv) = self.drivers.lock().unwrap().get(cid)
                    {
                        drv.prune_absorbed_locked(ids);
                    }
                };

                if let Some(nxt) = msg_directive {
                    // Schema v7: Formal `1 delegation = 1 dedicated Turn` FIFO drain!
                    if let Some(dref) = nxt.get("delegationRef").and_then(Value::as_str) {
                        let req_id = nxt["requestId"].as_str().unwrap_or_default().to_owned();
                        if !req_id.is_empty() {
                            absorbed_req_ids.insert(req_id.clone());
                        }
                        let existing_del = st
                            .journal
                            .working_set()
                            .get(&delegation_key(dref))
                            .filter(|v| v.is_object())
                            .cloned();
                        if let Some(mut del_rec) = existing_del
                            && del_rec["status"].as_str() == Some("queued")
                        {
                            let model_changed =
                                upd_conv["activeBinding"]["model"].as_str() != orig_model.as_deref();
                            let turn_id = new_ref();
                            let short_ref: String = dref.chars().take(12).collect();
                            let turn_req_id = format!("deleg_{short_ref}");
                            let mut cursor = upd_conv["messageCount"].as_u64().unwrap_or(0);
                            let from_cid = nxt["fromConversationId"]
                                .as_str()
                                .or_else(|| del_rec["delegatorConversationId"].as_str())
                                .unwrap_or_default();
                            let from_tid = nxt["fromTurnId"]
                                .as_str()
                                .or_else(|| del_rec["delegatorTurnId"].as_str())
                                .unwrap_or_default();
                            let prompt = nxt["prompt"].as_str().unwrap_or_default();
                            let artifact_refs: Vec<String> = nxt
                                .get("artifactRefs")
                                .or_else(|| del_rec.get("artifactRefs"))
                                .and_then(Value::as_array)
                                .map(|arr| {
                                    arr.iter()
                                        .filter_map(|v| v.as_str().map(str::to_owned))
                                        .collect()
                                })
                                .unwrap_or_default();
                            let refs_opt =
                                (!artifact_refs.is_empty()).then_some(artifact_refs.as_slice());

                            let mut absorbed_pd = nxt.clone();
                            absorbed_pd["status"] = json!("absorbed");
                            absorbed_pd["absorbedAt"] = json!(stamp);
                            changes.push(pending_directive_change(absorbed_pd));

                            let assigned_msg = build_delegation_assigned_event_message(
                                cursor,
                                dref,
                                from_cid,
                                from_tid,
                                prompt,
                                refs_opt,
                                &turn_id,
                                &turn_req_id,
                                &stamp,
                            );
                            changes.push(message_change(cid, assigned_msg));
                            cursor += 1;

                            del_rec["status"] = json!("running");
                            del_rec["targetTurnId"] = json!(turn_id);
                            changes.push(delegation_change(del_rec));

                            upd_conv["messageCount"] = json!(cursor);
                            upd_conv["lifecycle"] = json!("active");
                            upd_conv["activeTurnId"] = json!(turn_id);
                            if let Some(obj) = upd_conv.as_object_mut() {
                                obj.remove("pauseReason");
                                obj.remove("pauseNote");
                            }
                            upd_conv["updatedAt"] = json!(stamp);
                            changes.push(turn_change(json!({
                                "turnId": turn_id,
                                "conversationId": cid,
                                "requestId": turn_req_id,
                                "status": "running",
                                "createdAt": stamp,
                            })));
                            changes.push(conversation_change(upd_conv));
                            if model_changed {
                                self.core
                                    .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                            }
                            if let Some(reason) = fallback_reason {
                                st.pending_binding_fallback_reasons
                                    .insert(cid.to_owned(), reason.as_str());
                            }
                            st.commit_changes(&changes)?;
                            prune_driver_queues(&absorbed_req_ids);
                            return Ok(DrainOutcome::LaunchTurn(turn_id, turn_req_id));
                        } else {
                            // Already settled delegation queue item -> compact cancel tombstone!
                            changes.push(pending_directive_change(
                                compact_cancelled_pending_directive(&nxt, &stamp, None),
                            ));
                            let model_changed =
                                upd_conv["activeBinding"]["model"].as_str() != orig_model.as_deref();
                            upd_conv["updatedAt"] = json!(stamp);
                            changes.push(conversation_change(upd_conv));
                            if model_changed {
                                self.core
                                    .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                            }
                            if let Some(reason) = fallback_reason {
                                st.pending_binding_fallback_reasons
                                    .insert(cid.to_owned(), reason.as_str());
                            }
                            st.commit_with_timeline_point(&changes, "conversation-turn")?;
                            prune_driver_queues(&absorbed_req_ids);
                            return Ok(DrainOutcome::AbsorbedIdle);
                        }
                    }

                    let behaviors = nxt["behaviors"].as_array().cloned().unwrap_or_default();
                    upd_conv["activeBinding"] = apply_binding_behaviors(
                        &upd_conv["activeBinding"],
                        &behaviors,
                        profile,
                        Some(&snap.providers),
                    );
                    if let Some(prof) = profile {
                        let fb = resolve_binding_with_fallback(
                            &snap,
                            self.binding_fallback(),
                            BindingFallbackPhase::Execution,
                            self.session_id(),
                            cid,
                            prof,
                            &upd_conv["activeBinding"],
                        )?;
                        if let (Some(upd_ab), Some(reason)) =
                            (fb.updated_active_binding, fb.fallback_reason)
                        {
                            upd_conv["activeBinding"] = upd_ab;
                            fallback_reason = Some(reason);
                        }
                    }
                    let model_changed =
                        upd_conv["activeBinding"]["model"].as_str() != orig_model.as_deref();
                    let req_id = nxt["requestId"].as_str().unwrap_or_default().to_owned();
                    if !req_id.is_empty() {
                        absorbed_req_ids.insert(req_id.clone());
                    }
                    let mut absorbed_pd = nxt.clone();
                    absorbed_pd["status"] = json!("absorbed");
                    absorbed_pd["absorbedAt"] = json!(stamp);
                    changes.push(pending_directive_change(absorbed_pd));
                    let mut cursor = upd_conv["messageCount"].as_u64().unwrap_or(0);
                    let turn_id = new_ref();
                    for b in &behaviors {
                        if b["type"].as_str() == Some("message") {
                            let mut mrec = json!({
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                "turnId": turn_id,
                                "requestId": req_id,
                                "createdAt": stamp,
                            });
                            if let Some(parts) = b.get("parts") {
                                mrec["parts"] = parts.clone();
                            }
                            changes.push(message_change(cid, mrec));
                            cursor += 1;
                        }
                    }
                    upd_conv["messageCount"] = json!(cursor);
                    upd_conv["lifecycle"] = json!("active");
                    upd_conv["activeTurnId"] = json!(turn_id);
                    if let Some(obj) = upd_conv.as_object_mut() {
                        obj.remove("pauseReason");
                        obj.remove("pauseNote");
                    }
                    upd_conv["updatedAt"] = json!(stamp);
                    changes.push(turn_change(json!({
                        "turnId": turn_id,
                        "conversationId": cid,
                        "requestId": req_id,
                        "status": "running",
                        "createdAt": stamp,
                    })));
                    changes.push(conversation_change(upd_conv));
                    if model_changed {
                        self.core
                            .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                    }
                    if let Some(reason) = fallback_reason {
                        st.pending_binding_fallback_reasons
                            .insert(cid.to_owned(), reason.as_str());
                    }
                    st.commit_changes(&changes)?;
                    prune_driver_queues(&absorbed_req_ids);
                    return Ok(DrainOutcome::LaunchTurn(turn_id, req_id));
                }

                // No message directive remains: check queued `wake == "always"` inbox when no pending `ask_user`.
                let wake_inbox = if !has_pending_ask_user(st.journal.working_set(), cid) {
                    load_queued_inbox(st.journal.working_set(), cid)
                        .into_iter()
                        .find(|m| m["wake"].as_str().unwrap_or("always") == "always")
                } else {
                    None
                };
                if let Some(inbox_item) = wake_inbox {
                    let model_changed =
                        upd_conv["activeBinding"]["model"].as_str() != orig_model.as_deref();
                    let turn_id = new_ref();
                    let msg_id = inbox_item["messageId"].as_str().unwrap_or_default();
                    let short_id: String = if !msg_id.is_empty() {
                        msg_id.chars().take(12).collect()
                    } else {
                        turn_id.chars().take(12).collect()
                    };
                    let req_id = format!("event_{short_id}");
                    upd_conv["lifecycle"] = json!("active");
                    upd_conv["activeTurnId"] = json!(turn_id);
                    if let Some(obj) = upd_conv.as_object_mut() {
                        obj.remove("pauseReason");
                        obj.remove("pauseNote");
                    }
                    upd_conv["updatedAt"] = json!(stamp);
                    changes.push(turn_change(json!({
                        "turnId": turn_id,
                        "conversationId": cid,
                        "requestId": req_id,
                        "status": "running",
                        "createdAt": stamp,
                    })));
                    changes.push(conversation_change(upd_conv));
                    if model_changed {
                        self.core
                            .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                    }
                    if let Some(reason) = fallback_reason {
                        st.pending_binding_fallback_reasons
                            .insert(cid.to_owned(), reason.as_str());
                    }
                    st.commit_changes(&changes)?;
                    prune_driver_queues(&absorbed_req_ids);
                    return Ok(DrainOutcome::LaunchTurn(turn_id, req_id));
                }

                if absorbed_count > 0 {
                    let model_changed =
                        upd_conv["activeBinding"]["model"].as_str() != orig_model.as_deref();
                    upd_conv["updatedAt"] = json!(stamp);
                    changes.push(conversation_change(upd_conv));
                    if model_changed {
                        self.core
                            .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                    }
                    if let Some(reason) = fallback_reason {
                        st.pending_binding_fallback_reasons
                            .insert(cid.to_owned(), reason.as_str());
                    }
                    st.commit_with_timeline_point(&changes, "conversation-turn")?;
                    prune_driver_queues(&absorbed_req_ids);
                    return Ok(DrainOutcome::AbsorbedIdle);
                }

                Ok(DrainOutcome::None)
            })
            .unwrap_or(DrainOutcome::None);

        match outcome {
            DrainOutcome::LaunchTurn(tid, rid) if !self.is_closing() => {
                self.driver_for(cid).start_turn(tid, rid, true, None);
                self.notify_state_change();
            }
            DrainOutcome::AbsorbedIdle => {
                self.notify_state_change();
            }
            _ => {}
        }
    }

    // ==================== Explicit Crash Recovery (SIGKILL) ====================

}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use async_trait::async_trait;
    use serde_json::{Value, json};
    use tokio::sync::Notify;

    use crate::definitions::{ProfileOptions, ToolOptions, define_profile, define_tool};
    use crate::llm::{ModelStream, Protocol};
    use crate::records::conversation::pending_directive_change;
    use crate::runtime::execution::turn_driver::{InterruptEntry, SteerEntry};
    use crate::server::{AgentServerOptions, CreateSessionOptions, create_agent_server};
    use crate::session::directive::{DirectiveBehavior, DirectiveOptions};

    #[tokio::test]
    async fn p1_1_and_p2_1_drain_prunes_raced_driver_queues_and_orders_interrupt_steer_followup() {
        let dir = tempfile::tempdir().unwrap();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ent_c = Arc::clone(&entered);
        let rel_c = Arc::clone(&release);
        let gate_tool = define_tool(ToolOptions::new(
            "gate",
            "Gate tool",
            json!({"type": "object", "properties": {}}),
            Arc::new(move |_, _| {
                let e = Arc::clone(&ent_c);
                let r = Arc::clone(&rel_c);
                Box::pin(async move {
                    e.notify_waiters();
                    r.notified().await;
                    Ok(json!({"ok": true}))
                })
            }),
        ))
        .unwrap();

        struct TwoStepProto(AtomicUsize);
        #[async_trait]
        impl Protocol for TwoStepProto {
            async fn stream(&self, _req: Value) -> crate::Result<ModelStream> {
                let n = self.0.fetch_add(1, Ordering::SeqCst);
                let ev = if n == 0 {
                    json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "g1", "name": "gate", "arguments": "{}"}],
                        "usage": {"input": 10, "output": 5}
                    })
                } else {
                    json!({
                        "type": "result",
                        "text": format!("turn2-done-{n}"),
                        "stop": "stop",
                        "usage": {"input": 10, "output": 5}
                    })
                };
                Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
            }
        }

        let prov = json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [
                {"id": "compact", "contextTokens": 32_000, "maxOutputTokens": 2048},
                {"id": "smart", "contextTokens": 128_000, "maxOutputTokens": 8192, "reasoningEfforts": ["low", "medium", "high"]},
            ],
        });
        let mut prof = ProfileOptions::new("main", "P1-1 test", "prov/compact");
        prof.models.allowed = Some(vec!["prov/compact".into(), "prov/smart".into()]);
        prof.tools = vec!["gate".into()];

        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(prof).unwrap()],
            vec![prov],
        );
        opts.registered_tools = vec![gate_tool];
        opts.protocol = Some(Arc::new(TwoStepProto(AtomicUsize::new(0))) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("main"))
            .await
            .unwrap();

        // Simulate raced durable + in-memory driver queues arriving right as Turn 1 finishes:
        // - `steer-raced` (seq 1): switches model -> `prov/smart`
        // - `int-raced` (seq 2): empty `interrupt([])` (higher priority than steer, must run FIRST & be pruned!)
        // - `fu-raced` (seq 3): sets `effort: "high"` (valid on `prov/smart`!)
        let drv = sess.driver_for("main");
        sess.with_state(|st| {
            st.commit_changes(&[
                pending_directive_change(json!({
                    "conversationId": "main",
                    "requestId": "steer-raced",
                    "control": "steer",
                    "behaviors": [{"type": "model", "model": "prov/smart"}],
                    "hasMessage": false,
                    "status": "queued",
                    "sequence": 1,
                    "createdAt": "2026-12-03T00:00:00.000Z"
                })),
                pending_directive_change(json!({
                    "conversationId": "main",
                    "requestId": "int-raced",
                    "control": "interrupt",
                    "behaviors": [],
                    "hasMessage": false,
                    "status": "queued",
                    "sequence": 2,
                    "createdAt": "2026-12-03T00:00:00.001Z"
                })),
                pending_directive_change(json!({
                    "conversationId": "main",
                    "requestId": "fu-raced",
                    "control": "followUp",
                    "behaviors": [{"type": "effort", "effort": "high"}],
                    "hasMessage": false,
                    "status": "queued",
                    "sequence": 3,
                    "createdAt": "2026-12-03T00:00:00.002Z"
                })),
            ])?;
            drv.stage_steer_locked(SteerEntry {
                request_id: "steer-raced".into(),
                behaviors: vec![json!({"type": "model", "model": "prov/smart"})],
                has_message: false,
            });
            let _ = drv.stage_interrupt_locked(InterruptEntry {
                request_id: "int-raced".into(),
                behaviors: vec![],
                cancel_running_tools: false,
            });
            Ok(())
        })
        .unwrap();
        assert_eq!(drv.debug_pending_queues(), (1, 1, true));

        // Drain while idle -> MUST absorb all 3 in `interrupt -> steer -> followUp` order AND prune driver queues!
        sess.drain_one_follow_up("main").await;
        assert_eq!(
            drv.debug_pending_queues(),
            (0, 0, false),
            "absorbed raced steer/interrupt MUST be pruned from driver queues and clear interrupt_tx"
        );
        let rec = sess.conversation("main").unwrap().record().unwrap();
        assert_eq!(rec["lifecycle"], json!("idle"));
        assert_eq!(rec["activeBinding"]["model"], json!("prov/smart"));
        assert_eq!(rec["activeBinding"]["effort"], json!("high"));

        // Launch Turn 2 and issue a mid-turn `steer` -> MUST NOT be paused by absorbed `int-raced` or clobbered by `steer-raced`!
        sess.submit("turn 2 after pruned race", None, None)
            .await
            .unwrap();
        entered.notified().await;
        sess.directive(
            "steer",
            vec![DirectiveBehavior::Effort(Some("low".into())).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
        release.notify_waiters();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let rec2 = sess.conversation("main").unwrap().record().unwrap();
        assert_eq!(rec2["lifecycle"], json!("idle"));
        assert_eq!(rec2["activeBinding"]["effort"], json!("low"));
        assert_eq!(sess.turns(Some("main")).unwrap().len(), 1);
        assert_eq!(sess.turns(Some("main")).unwrap()[0]["status"], json!("completed"));

        sess.close().await;
        srv.close().await;
    }

    #[tokio::test]
    async fn v0_17_0_closing_conversations_ref_counted_barrier_enforces_all_contracts() {
        let dir = tempfile::tempdir().unwrap();
        struct OkProto;
        #[async_trait]
        impl Protocol for OkProto {
            async fn stream(&self, _req: Value) -> crate::Result<ModelStream> {
                let ev = json!({
                    "type": "result",
                    "text": "ok",
                    "stop": "stop",
                    "usage": {"input": 5, "output": 2}
                });
                Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
            }
        }
        let prov = json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 2048}],
        });
        let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
        p_main.delegation = Some(crate::definitions::DelegationOptions {
            allowed_profiles: vec!["worker".into()],
            max_depth: 2,
            max_active_children: 4,
            allow_communication: Some(true),
            ..Default::default()
        });
        let p_worker = ProfileOptions::new("worker", "Worker", "prov/fast");
        let mut s_opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p_main).unwrap(), define_profile(p_worker).unwrap()],
            vec![prov],
        );
        s_opts.protocol = Some(Arc::new(OkProto) as Arc<dyn Protocol>);
        let srv = create_agent_server(s_opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("main"))
            .await
            .unwrap();
        let start_pt = sess.safe_points(None).unwrap()[0]["pointId"]
            .as_str()
            .unwrap()
            .to_owned();

        for cid in ["target_c", "other_c"] {
            let mut o = crate::session::CreateConversationOptions::new("worker");
            o.parent_id = Some("main".into());
            o.conversation_id = Some(cid.into());
            sess.conversations().create(o).await.unwrap();
        }

        // Simulate ref-count = 2 (overlapping close(parent) + close(target_c)), then decrement once
        // -> ref-count = 1 MUST keep barrier active!
        sess.with_state(|st| {
            st.closing_conversations.insert("target_c".to_owned(), 2);
            if let Some(cnt) = st.closing_conversations.get_mut("target_c") {
                *cnt -= 1;
            }
            assert!(st.is_conversation_closing("target_c"));
            assert!(st.has_any_closing_conversations());
            Ok(())
        })
        .unwrap();

        // 1. All mutation endpoints reject with exact codes while count == 1!
        assert_eq!(
            sess.submit("hi", Some("target_c"), None).await.unwrap_err().code,
            "conversation-closed"
        );
        assert_eq!(
            sess.resume(Some("target_c")).await.unwrap_err().code,
            "conversation-closed"
        );
        assert_eq!(
            sess.compact(Some("target_c"), None).await.unwrap_err().code,
            "conversation-closed"
        );
        assert_eq!(
            sess.conversations()
                .set_foreground("target_c")
                .await
                .unwrap_err()
                .code,
            "conversation-closed"
        );
        let mut child_o = crate::session::CreateConversationOptions::new("worker");
        child_o.parent_id = Some("target_c".into());
        assert_eq!(
            sess.conversations().create(child_o).await.unwrap_err().code,
            "conversation-closed"
        );
        assert_eq!(
            sess.conversations()
                .reparent("target_c", "other_c")
                .await
                .unwrap_err()
                .code,
            "conversation-closed"
        );
        assert_eq!(
            sess.conversations()
                .reparent("other_c", "target_c")
                .await
                .unwrap_err()
                .code,
            "conversation-closed"
        );
        let mut ev_o = crate::session::PostEventOptions::new("src", "body");
        ev_o.conversation_id = Some("target_c".into());
        let ev_err = sess.post_event(ev_o).await.unwrap_err();
        assert_eq!(ev_err.code, "target-closed");
        assert_eq!(ev_err.details, Some(json!({"conversationId": "target_c"})));
        assert_eq!(
            sess.rewind(&start_pt, None, None).await.unwrap_err().code,
            "rewind-busy"
        );
        assert_eq!(
            sess.rebind(None, None).await.unwrap_err().code,
            "session-busy"
        );
        // `conversation_send` -> `409 target-closed` with pure structured details (no hint)
        sess.with_state(|st| {
            let err = crate::runtime::collaboration::send::prepare_conversation_send_locked(
                &json!({"targetId": "target_c", "content": "msg"}),
                "main",
                "cref1",
                &st.journal,
                st.is_conversation_closing("target_c"),
            )
            .unwrap_err();
            assert_eq!(err.code, "target-closed");
            assert_eq!(err.status, 409);
            let d = err.details.unwrap();
            assert_eq!(d["conversationId"], json!("target_c"));
            assert_eq!(d["canAsk"], json!(true));
            assert!(d.get("hint").is_none());
            // `start_turn_locked` refuses to launch a driver while closing!
            let drv = sess.driver_for("target_c");
            assert!(!drv.start_turn_locked(st, "t1".into(), "r1".into(), true, None));
            Ok(())
        })
        .unwrap();
        // `when_idle` waits while closing barrier is held!
        assert_eq!(
            sess.when_idle(Some(Duration::from_millis(60)))
                .await
                .unwrap_err()
                .code,
            "timeout"
        );
        // Release last ref-count -> `when_idle` & `rewind` succeed immediately!
        sess.with_state(|st| {
            st.closing_conversations.remove("target_c");
            Ok(())
        })
        .unwrap();
        sess.notify_state_change();
        sess.when_idle(Some(Duration::from_secs(2))).await.unwrap();
        sess.rewind(&start_pt, None, None).await.unwrap();

        sess.close().await;
        srv.close().await;
    }

    /// Surgical deterministic verification of:
    /// - P1-1: post-Commit-1 `conversation_send` in `collaboration.rs` MUST check
    ///   `st.is_conversation_closed_or_closing(&drv_s.cid)` inside `with_state` even when
    ///   `cancel_rx` has not yet been signalled, writing ZERO inbox records and waking ZERO peers.
    /// - P1-2: `InteractionChannel::resolve()` rejects with `409 conversation-closed` and
    ///   `expire_interaction()` is a no-op while the interaction's conversation is in
    ///   `closing_conversations`.
    #[tokio::test]
    async fn v0_17_0_p1_1_post_commit1_conversation_send_and_p1_2_expire_blocked_by_closing_barrier()
    {
        use crate::Session;
        use crate::definitions::{
            DelegationOptions, HumanInteractionOptions, ProfileOptions, RetentionPolicy,
            ToolOptions, define_profile, define_tool,
        };
        use crate::errors::Result as SolarisResult;
        use crate::llm::{ModelStream, Protocol};
        use crate::server::{AgentServerOptions, CreateSessionOptions, create_agent_server};
        use crate::session::CreateConversationOptions;
        use std::sync::{Arc, Mutex as StdMutex};
        use std::time::Duration;

        struct SendAndAskProto {
            peer_called: Arc<std::sync::atomic::AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl Protocol for SendAndAskProto {
            async fn stream(&self, req: Value) -> SolarisResult<ModelStream> {
                let msgs = req["payload"]["messages"].as_array().unwrap();
                let last = msgs
                    .last()
                    .and_then(|m| m["content"].as_str())
                    .unwrap_or("");
                let ev = if last == "batch-send" {
                    json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [
                            {"id": "p1", "name": "barrier_trip_tool", "arguments": "{}"},
                            {
                                "id": "s1",
                                "name": "conversation_send",
                                "arguments": r#"{"targetId":"peer_u","content":"leaked-after-commit1","autoWake":true}"#
                            }
                        ],
                        "usage": {"input": 5, "output": 3},
                    })
                } else if last == "ask-expire" {
                    json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [
                            {"id": "a1", "name": "ask_user", "arguments": r#"{"question":"exp?","timeoutMs":50}"#}
                        ],
                        "usage": {"input": 5, "output": 3},
                    })
                } else {
                    self.peer_called
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    json!({
                        "type": "result",
                        "text": "ok",
                        "stop": "stop",
                        "usage": {"input": 4, "output": 2},
                    })
                };
                Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let sess_slot: Arc<StdMutex<Option<Arc<Session>>>> = Arc::new(StdMutex::new(None));
        let slot_parse = Arc::clone(&sess_slot);
        let barrier_tripped = Arc::new(tokio::sync::Notify::new());
        let bt_c = Arc::clone(&barrier_tripped);

        // `parse` runs synchronously in `BatchAdmit` AFTER Commit 1 succeeds and BEFORE
        // `schedule_batch` launches `conversation_send` — with `cancel_rx` still `false`!
        let mut t_opts = ToolOptions::new(
            "barrier_trip_tool",
            "Trips closing_conversations on caller right after Commit 1",
            json!({"type": "object"}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
        );
        t_opts.parse = Some(Arc::new(move |args| {
            if let Some(sess) = slot_parse.lock().unwrap().clone() {
                sess.with_state(|st| {
                    st.closing_conversations.insert("caller_u".into(), 1);
                    Ok(())
                })?;
                bt_c.notify_one();
            }
            Ok(args)
        }));
        let trip_tool = define_tool(t_opts).unwrap();

        let prov = json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "http://127.0.0.1:9/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_000}],
        });

        let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
        p_main.tools = vec!["barrier_trip_tool".into()];
        p_main.delegation = Some(DelegationOptions {
            allowed_profiles: vec!["sender".into(), "hitl".into()],
            max_depth: 2,
            max_active_children: 6,
            default_retention: Some(RetentionPolicy::Persistent),
            allow_communication: Some(true),
            ..Default::default()
        });
        let mut p_sender = ProfileOptions::new("sender", "Sender", "prov/fast");
        p_sender.tools = vec!["barrier_trip_tool".into()];
        p_sender.delegation = Some(DelegationOptions {
            allowed_profiles: vec![],
            max_depth: 0,
            max_active_children: 0,
            default_retention: Some(RetentionPolicy::Persistent),
            allow_communication: Some(true),
            ..Default::default()
        });
        let mut p_hitl = ProfileOptions::new("hitl", "HITL", "prov/fast");
        p_hitl.human_interaction = Some(HumanInteractionOptions {
            allow_ask_user: true,
            ask_timeout_ms: Some(50),
            on_ask_timeout: Some("return_timeout_notice".into()),
            approval_timeout_ms: Some(50),
            approval_policy: None,
        });

        let peer_called = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut s_opts = AgentServerOptions::new(
            dir.path(),
            vec![
                define_profile(p_main).unwrap(),
                define_profile(p_sender).unwrap(),
                define_profile(p_hitl).unwrap(),
            ],
            vec![prov],
        );
        s_opts.registered_tools = vec![trip_tool];
        s_opts.protocol = Some(Arc::new(SendAndAskProto {
            peer_called: Arc::clone(&peer_called),
        }) as Arc<dyn Protocol>);
        let srv = create_agent_server(s_opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("main"))
            .await
            .unwrap();
        *sess_slot.lock().unwrap() = Some(Arc::clone(&sess));

        for (cid, prof) in [
            ("caller_u", "sender"),
            ("peer_u", "sender"),
            ("hitl_u", "hitl"),
        ] {
            let mut o = CreateConversationOptions::new(prof);
            o.parent_id = Some("main".into());
            o.conversation_id = Some(cid.into());
            sess.conversations().create(o).await.unwrap();
        }

        // 1. Trigger post-Commit-1 `conversation_send` while `caller_u` is in `closing_conversations`
        // with `cancel_rx == false`!
        sess.submit("batch-send", Some("caller_u"), None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), barrier_tripped.notified())
            .await
            .expect("barrier_trip_tool.parse must fire right after Commit 1");
        // Give `schedule_batch` time to run `conversation_send` directly against the barrier!
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Assert ZERO inbox records written to `peer_u` and ZERO wakes/model calls on `peer_u`!
        sess.with_state(|st| {
            let peer_inbox_count = st
                .journal
                .working_set()
                .keys()
                .filter(|k| k.starts_with("conv:peer_u:inbox:"))
                .count();
            assert_eq!(
                peer_inbox_count, 0,
                "post-Commit-1 conversation_send MUST NOT write inbox records when caller is closing"
            );
            Ok(())
        })
        .unwrap();
        assert_eq!(
            peer_called.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "post-Commit-1 conversation_send MUST NOT wake peer_u when caller is closing"
        );
        assert!(sess.turns(Some("peer_u")).unwrap().is_empty());

        // Release caller_u's synthetic barrier and close cleanly.
        sess.with_state(|st| {
            st.closing_conversations.remove("caller_u");
            Ok(())
        })
        .unwrap();
        sess.conversations().close("caller_u").await.unwrap();

        // 2. P1-2: Verify `expire_interaction()` is a no-op and `resolve()` returns
        // `409 conversation-closed` while `hitl_u` is in `closing_conversations`.
        sess.submit("ask-expire", Some("hitl_u"), None)
            .await
            .unwrap();
        let iid = {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                let list = sess.interactions().list_pending(Some("hitl_u")).unwrap();
                if let Some(rec) = list.first() {
                    break rec["interactionId"].as_str().unwrap().to_owned();
                }
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        sess.with_state(|st| {
            st.closing_conversations.insert("hitl_u".into(), 1);
            Ok(())
        })
        .unwrap();
        // Wait past the 50ms timeout and invoke `expire_interaction()` explicitly.
        tokio::time::sleep(Duration::from_millis(80)).await;
        sess.interactions().expire_interaction(&iid).await;
        // Must STILL be pending (NOT mutated to `expired` while behind barrier)!
        assert_eq!(
            sess.interactions().get(&iid).unwrap().unwrap()["status"],
            json!("pending")
        );
        // `resolve()` MUST reject with 409 `conversation-closed` (even though `expiresAt` passed!).
        let r_err = sess
            .interactions()
            .resolve(&iid, json!({"answer": "late"}))
            .await
            .unwrap_err();
        assert_eq!(r_err.status, 409);
        assert_eq!(r_err.code, "conversation-closed");
        assert_eq!(
            r_err.details,
            Some(json!({"conversationId": "hitl_u", "interactionId": iid}))
        );

        sess.with_state(|st| {
            st.closing_conversations.remove("hitl_u");
            Ok(())
        })
        .unwrap();
        sess.conversations().close("hitl_u").await.unwrap();
        assert_eq!(
            sess.interactions().get(&iid).unwrap().unwrap()["status"],
            json!("cancelled")
        );

        sess.close().await;
        srv.close().await;
    }
}
