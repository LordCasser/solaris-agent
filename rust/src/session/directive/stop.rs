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
use crate::records::partial_output::materialize as materialize_partial_output;
use crate::records::runtime_event::materialize_staged_events_into_changes;
use crate::records::summary::DELEGATION_PREFIX;
use crate::runtime::collaboration::settlement::{
    cancel_delegation_by_ref_locked, settle_delegations_for_target_turn_locked,
    settle_delegations_on_close_locked,
};
use crate::runtime::host::{
    BoundedSettlementPlan, PairedReceiptGroup, SessionCore, SessionState,
};
use crate::runtime::interaction::InteractionChannel;
use crate::runtime::tools::records::{call_change, error_content, is_persisted_call_replay_safe};
use crate::session::Session;
use crate::session::directive::{DirectiveOptions, canonical_directive_fingerprint};
use crate::session::registry::children_of_in_records;
use crate::util::time::now;

pub(super) struct StopSettleSummary {
    pub updated_conv: Value,
    pub phase1_close_seal: Option<Value>,
    pub phase2_receipt_group: Option<PairedReceiptGroup>,
    pub phase3_settlements: Vec<Value>,
    /// Final non-closing `conversation:<tid>` transition (`lifecycle: "idle"`, `activeTurnId`
    /// removed, `stagedEvents: []`) emitted strictly AFTER all Phase 3 turn/delegation/interaction
    /// settlements across all cancelled targets.
    pub final_idle_conv: Option<Value>,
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
            let mut deferred_idle_convs: Vec<Value> = Vec::new();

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
                if let Some(idle_conv) = summary.final_idle_conv {
                    deferred_idle_convs.push(idle_conv);
                }
                if summary.updated_conv["lifecycle"].as_str() == Some("closed") {
                    auto_closed_ephemeral.insert(tid.clone());
                } else if summary.has_preserved_follow_up
                    && summary.updated_conv["lifecycle"].as_str() == Some("idle")
                {
                    drain_targets.push(tid.clone());
                }
            }
            // Append non-closing `conversation:<tid>` `idle` transitions strictly AFTER all
            // `turn_change(cancelled)`, `delegation:*`, and `interaction:*` settlements so no
            // chunk can ever mark a conversation `idle` while its turn/delegations are still
            // `running` (preserving crash-recovery safety across multi-batch cancels).
            plan.phase3_settlements.extend(deferred_idle_convs);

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
        let mut cancelled_turns: Vec<Value> = Vec::new();
        for mut t in load_conversation_turns(records_snap, tid) {
            if t["status"].as_str() == Some("running") {
                active_turn_id = t["turnId"].as_str().map(str::to_owned);
                active_req_id = t["requestId"].as_str().map(str::to_owned);
                t["status"] = json!("cancelled");
                t["finishedAt"] = json!(stamp);
                cancelled_turns.push(t);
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
                let replay_safe = is_persisted_call_replay_safe(val);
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
        let orig_conv = conv.clone();
        let prev_lifecycle = orig_conv["lifecycle"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let orig_staged_len = orig_conv
            .get("stagedEvents")
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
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
        let staged_receipt_offset = paired_msg_changes.len();
        let mut staged_materialized_count = 0usize;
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
                staged_materialized_count = materialize_staged_events_into_changes(
                    tid,
                    &mut upd,
                    None,
                    None,
                    stamp,
                    &mut paired_msg_changes,
                );
                if staged_materialized_count > 0 {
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

        // Attach any bounded cancelled partial output AFTER unpaired tool receipts and
        // `stagedEvents` materialization have finalized `upd["messageCount"]` so
        // `afterMessageIndex` points to the exact last committed message (or `null` when 0).
        let final_message_count = upd["messageCount"].as_u64().unwrap_or(0);
        let drv = self.drivers.lock().unwrap().get(tid).cloned();
        for mut t in cancelled_turns {
            if let Some(ref d) = drv
                && let Some(turn_id) = t["turnId"].as_str()
                && let Some(draft) = d.take_cancelled_partial_output(turn_id)
            {
                t["partialOutput"] =
                    materialize_partial_output(draft, final_message_count).to_json();
            }
            phase3_settlements.push(turn_change(t));
        }
        if let Some(ref d) = drv {
            d.clear_cancelled_partial_output();
        }

        let mut final_idle_conv: Option<Value> = None;
        let phase2_receipt_group = if !paired_msg_changes.is_empty() {
            if will_close {
                Some(PairedReceiptGroup::new(paired_msg_changes, upd.clone()))
            } else {
                // Keep intermediate Phase 2 chunks at pre-settlement non-idle `lifecycle`
                // (`active`/`paused`) + `activeTurnId` while monotonically trimming
                // `stagedEvents` per flushed chunk, and defer the final `idle` transition
                // until AFTER all Phase 3 turn/delegation/interaction settlements commit.
                let mut phase2_template = orig_conv;
                phase2_template["messageCount"] = json!(orig_cursor);
                phase2_template["updatedAt"] = json!(stamp);
                let grp = if prev_lifecycle == "idle" {
                    phase2_template["stagedEvents"] = json!([]);
                    PairedReceiptGroup::new(paired_msg_changes, phase2_template)
                } else if staged_materialized_count > 0
                    && staged_materialized_count == orig_staged_len
                {
                    PairedReceiptGroup::with_staged_events(
                        paired_msg_changes,
                        phase2_template,
                        staged_receipt_offset,
                    )
                } else {
                    PairedReceiptGroup::new(paired_msg_changes, phase2_template)
                };
                if !was_already_closed {
                    final_idle_conv = Some(conversation_change(upd.clone()));
                }
                Some(grp)
            }
        } else {
            if !will_close && !was_already_closed {
                final_idle_conv = Some(conversation_change(upd.clone()));
            } else if phase1_close_seal.is_none()
                && (!was_already_closed || already_closed_conv_changed)
            {
                phase3_settlements.push(conversation_change(upd.clone()));
            }
            None
        };

        Ok(StopSettleSummary {
            updated_conv: upd,
            phase1_close_seal,
            phase2_receipt_group,
            phase3_settlements,
            final_idle_conv,
            settled_any_work,
            has_preserved_follow_up,
            removed_delegation_edges,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use serde_json::{Value, json};
    use tokio::sync::Notify;

    use crate::{
        AgentServerOptions, CreateSessionOptions, ModelStream, ProfileOptions, Protocol, Result,
        UsageQuery, create_agent_server, define_profile,
    };

    struct GatedRaceProtocol {
        delta_sent: Arc<Notify>,
        release_result: Arc<Notify>,
    }

    #[async_trait]
    impl Protocol for GatedRaceProtocol {
        async fn stream(&self, _request: Value) -> Result<ModelStream> {
            let delta_sent = Arc::clone(&self.delta_sent);
            let release_result = Arc::clone(&self.release_result);
            let s = async_stream::try_stream! {
                yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "Pre-commit reasoning."});
                yield json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": "Commit1 race draft."});
                tokio::task::yield_now().await;
                delta_sent.notify_one();
                release_result.notified().await;
                yield json!({
                    "type": "result",
                    "text": "Commit1 race draft.",
                    "blocks": [
                        {"type": "reasoning", "text": "Pre-commit reasoning."},
                        {"type": "text", "text": "Commit1 race draft."}
                    ],
                    "stop": "stop",
                    "usage": {"input": 41, "output": 19},
                    "finalFields": ["input", "output"]
                });
            };
            Ok(Box::pin(s))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn v150_review_p1_2_commit1_cancel_race_preserves_partial_output_and_usage() {
        let dir = tempfile::tempdir().unwrap();
        let delta_sent = Arc::new(Notify::new());
        let release_result = Arc::new(Notify::new());
        let proto = Arc::new(GatedRaceProtocol {
            delta_sent: Arc::clone(&delta_sent),
            release_result: Arc::clone(&release_result),
        });
        let provider = json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "http://127.0.0.1:9/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "fast", "contextTokens": 32768, "maxOutputTokens": 4096}],
        });
        let profile =
            define_profile(ProfileOptions::new("main", "You are helpful.", "prov/fast")).unwrap();
        let mut opts = AgentServerOptions::new(dir.path(), vec![profile], vec![provider]);
        opts.resolve_credential =
            Some(Arc::new(|_| Box::pin(async { Ok("test-key".to_owned()) })));
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("main"))
            .await
            .unwrap();

        sess.submit("Trigger Commit 1 cancel race", None, None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), delta_sent.notified())
            .await
            .expect("delta_sent timeout");

        // Hold SessionCore.state on an OS thread so sampling.rs completes run_model_attempt
        // cleanly and blocks right at Commit 1's `with_state(...)`.
        let (lock_held_tx, lock_held_rx) = std::sync::mpsc::channel::<()>();
        let (release_lock_tx, release_lock_rx) = std::sync::mpsc::channel::<()>();
        let core_lock = Arc::clone(&sess.core);
        let lock_thread = std::thread::spawn(move || {
            let _guard = core_lock.lock_state_raw();
            let _ = lock_held_tx.send(());
            let _ = release_lock_rx.recv();
        });
        lock_held_rx.recv().unwrap();

        // Release stream result so model_task finishes and sampling.rs parks on Commit 1 lock.
        release_result.notify_one();
        tokio::time::sleep(Duration::from_millis(40)).await;

        // Arm cancel_tx while sampling.rs is parked on Commit 1 lock, then release the lock.
        let drv = sess.drivers.lock().unwrap().get("main").cloned().unwrap();
        let abort_task = tokio::spawn(async move {
            drv.abort_for_cancel().await;
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let _ = release_lock_tx.send(());
        lock_thread.join().unwrap();
        tokio::time::timeout(Duration::from_secs(5), abort_task)
            .await
            .expect("abort_task timeout")
            .unwrap();

        sess.cancel_conversation("main", false, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        // Commit 1 MUST NOT have committed an assistant message; partialOutput + usage preserved.
        let msgs = sess.messages(None).unwrap();
        assert_eq!(msgs.len(), 1, "expected only user message, got {msgs:?}");
        assert_eq!(msgs[0]["role"], json!("user"));

        let turns = sess.turns(None).unwrap();
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0]["status"], json!("cancelled"));
        let po = &turns[0]["partialOutput"];
        assert_eq!(po["text"], json!("Commit1 race draft."), "turn={:?}", turns[0]);
        assert_eq!(
            po["blocks"],
            json!([
                {"type": "reasoning", "text": "Pre-commit reasoning."},
                {"type": "text", "text": "Commit1 race draft."}
            ])
        );
        assert_eq!(po["afterMessageIndex"], json!(0));
        assert_eq!(po["attempt"], json!(1));
        assert_eq!(po["truncated"], json!(false));

        let usage = sess.usage_query(UsageQuery::default()).unwrap();
        assert_eq!(usage["totals"]["tokens"]["input"]["observed"], json!(41));
        assert_eq!(usage["totals"]["tokens"]["output"]["observed"], json!(19));

        sess.close().await;
        srv.close().await;
    }
}
