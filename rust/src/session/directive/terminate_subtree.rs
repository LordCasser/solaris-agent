//! Convergent, race-free, cancel-safe active-branch subtree termination (`terminate_subtree_internal`,
//! `terminate_conversation_for_tool`).

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::conversation::{
    active_subtree_close_roots, is_descendant_in_records, subtree_close_completed_change,
};
use crate::runtime::host::{BoundedSettlementPlan, SessionCore, SessionState};
use crate::session::Session;
use crate::session::registry::children_of_in_records;
use crate::util::time::now;

pub(crate) struct CloseSubtreeOutcome {
    pub record: Value,
    pub closed_subtree_count: usize,
    pub already_closed: bool,
}

impl Session {
    /// Convergent, race-free, cancel-safe subtree termination:
    /// 1. Upfront `ensure_compatible()`.
    /// 2. Under `with_state`, verify `cid` exists, reject `session:meta.rootConversationId`
    ///    (`409 cannot-close-root`), atomically check `required_ancestor`, BFS full subtree
    ///    (`include_closed = true`), and increment ref-counted `closing_conversations` barrier.
    /// 3. BEFORE checking `target_ids.is_empty()` fast-return, quiesce ALL live drivers and
    ///    compactions across `all_subtree_ids` outside `with_state`.
    /// 4. Once quiescent, atomically settle pending HITL/attempts/directives/inbox/turns/calls/
    ///    delegations/unpaired tool calls, clear `stagedEvents`, mark every node `lifecycle: "closed"`,
    ///    and reset foreground to `rootConversationId` when terminated.
    /// 5. Synchronously finalize HITL and notify state waiters BEFORE any `.await`, then
    ///    cancel-safely stop all background tasks (including `detached`) across `all_subtree_ids`.
    pub(crate) async fn terminate_subtree_internal(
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

    pub(crate) async fn terminate_conversation_for_tool(
        self: &Arc<Self>,
        caller_id: &str,
        cid: &str,
    ) -> Result<Value> {
        let outcome = self
            .terminate_subtree_internal(cid, Some(caller_id))
            .await?;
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
}
