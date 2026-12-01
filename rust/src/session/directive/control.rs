//! Conversation turn control: `resume`, `cancel_conversation`, and post-turn follow-up drain.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::conversation::{
    conversation_change, directive_change, load_conversation_turns, load_pending_directives,
    message_change, pending_directive_change, turn_change,
};
use crate::runtime::execution::turn_driver::apply_binding_behaviors;
use crate::runtime::interaction::InteractionChannel;
use crate::runtime::tools::records::{call_change, error_content};
use crate::session::Session;
use crate::session::directive::canonical_directive_fingerprint;
use crate::session::registry::children_of_in_records;
use crate::util::ids::new_ref;
use crate::util::time::now;

impl Session {
    pub async fn resume(self: &Arc<Self>, conversation_id: Option<&str>) -> Result<Value> {
        self.ensure_compatible()?;
        let cid = self.with_state(|st| {
            Ok(conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st)))
        })?;
        // P0-6: Await any finishing post-pause cleanup on the existing driver BEFORE launching a resumed turn!
        if let Some(existing_drv) = self.drivers.lock().unwrap().get(&cid).cloned() {
            existing_drv.wait_until_stopped().await;
        }
        let mut launch_info: Option<(String, String, bool)> = None;
        let mut should_drain = false;

        let res = self.with_state(|st| -> Result<Value> {
            let conv = st.get_conversation(&cid).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid}))
            })?;
            let lc = conv["lifecycle"].as_str().unwrap_or_default();
            if lc == "idle" {
                if !load_pending_directives(st.journal.working_set(), Some(&cid), true).is_empty() {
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
            let mut upd = conv;
            upd["lifecycle"] = json!("active");
            if let Some(obj) = upd.as_object_mut() {
                obj.remove("pauseReason");
                obj.remove("pauseNote");
            }
            upd["updatedAt"] = json!(stamp);
            let mut changes = vec![conversation_change(upd)];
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
            launch_info = Some((turn_id.clone(), req_id, fresh));
            Ok(json!({"conversationId": cid, "turnId": turn_id, "status": "resumed"}))
        })?;

        if !self.is_closing() {
            if let Some((tid, rid, fresh)) = launch_info {
                self.driver_for(&cid).start_turn(tid, rid, fresh, None);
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
        self.cancel_conversation_internal(cid, cascade_children, true, request_id, None)
            .await
    }

    pub(super) async fn cancel_conversation_internal(
        self: &Arc<Self>,
        cid: &str,
        cascade_children: bool,
        reclaim_queued_inputs: bool,
        request_id: Option<&str>,
        fingerprint: Option<&str>,
    ) -> Result<Value> {
        let target_ids = self.with_state(|st| -> Result<Vec<String>> {
            if st.get_conversation(cid).is_none() {
                return Err(Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid})));
            }
            let mut ids = vec![cid.to_owned()];
            if cascade_children {
                let mut q = VecDeque::from([cid.to_owned()]);
                let mut seen = HashSet::from([cid.to_owned()]);
                while let Some(cur) = q.pop_front() {
                    for child in children_of_in_records(st.journal.working_set(), &cur, false) {
                        if let Some(chid) = child["conversationId"].as_str()
                            && seen.insert(chid.to_owned())
                        {
                            ids.push(chid.to_owned());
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

        // 2. Single atomic JSONL batch commits ALL cancellations + timeline point!
        let res = self.with_state(|st| -> Result<Value> {
            let stamp = now();
            let mut changes: Vec<Value> = Vec::new();
            let records_snap = st.journal.working_set().clone();

            for tid in &target_ids {
                let Some(conv) = st.get_conversation(tid) else {
                    continue;
                };
                let (h_ch, h_recs) =
                    InteractionChannel::build_cancel_changes_for_conversation_locked(
                        &records_snap,
                        tid,
                    );
                changes.extend(h_ch);
                cancelled_hitl.extend(h_recs);

                let mut has_preserved_follow_up = false;
                for mut pd in load_pending_directives(&records_snap, Some(tid), true) {
                    if reclaim_queued_inputs || pd["control"].as_str() != Some("followUp") {
                        pd["status"] = json!("cancelled");
                        pd["cancelledAt"] = json!(stamp);
                        changes.push(pending_directive_change(pd));
                    } else {
                        has_preserved_follow_up = true;
                    }
                }

                let mut active_turn_id: Option<String> = None;
                let mut active_req_id: Option<String> = None;
                for mut t in load_conversation_turns(&records_snap, tid) {
                    if t["status"].as_str() == Some("running") {
                        active_turn_id = t["turnId"].as_str().map(str::to_owned);
                        active_req_id = t["requestId"].as_str().map(str::to_owned);
                        t["status"] = json!("cancelled");
                        t["finishedAt"] = json!(stamp);
                        changes.push(turn_change(t));
                    }
                }

                // R2-P1-1: Track freshly finalized running calls so paired tool receipts below
                // preserve "result-unknown" for dispatched non-idempotent tools!
                let mut updated_calls: HashMap<String, Value> = HashMap::new();
                for (key, val) in &records_snap {
                    if key.starts_with("call:")
                        && val.is_object()
                        && val["conversationId"].as_str() == Some(tid.as_str())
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
                        changes.push(call_change(upd_call));
                    }
                }

                let mut upd = conv;
                let mut cursor = upd["messageCount"].as_u64().unwrap_or(0);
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
                                        error_content("cancelled", Some("Conversation was cancelled.")),
                                        true,
                                    ),
                                };
                                changes.push(message_change(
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
                            }
                        }
                    }
                }
                upd["messageCount"] = json!(cursor);
                if let Some(obj) = upd.as_object_mut() {
                    obj.remove("pauseReason");
                    obj.remove("pauseNote");
                }
                if upd["lifecycle"].as_str() != Some("closed") {
                    if upd["retention"].as_str() == Some("ephemeral") {
                        upd["lifecycle"] = json!("closed");
                        upd["closedAt"] = json!(stamp);
                    } else {
                        upd["lifecycle"] = json!("idle");
                    }
                }
                if has_preserved_follow_up && upd["lifecycle"].as_str() == Some("idle") {
                    drain_targets.push(tid.clone());
                }
                upd["updatedAt"] = json!(stamp);
                changes.push(conversation_change(upd));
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
                let next_seq = st.journal.seq() + 1;
                changes.push(directive_change(json!({
                    "conversationId": cid,
                    "requestId": rid,
                    "control": "cancel",
                    "fingerprint": fp,
                    "commitSeq": next_seq,
                    "createdAt": stamp,
                })));
            }

            let seq = st.commit_with_timeline_point(&changes, "conversation-turn")?;
            let mut out = json!({
                "conversationId": cid,
                "cancelledConversations": target_ids,
                "commitSeq": seq,
            });
            if let Some(rid) = request_id {
                out["requestId"] = json!(rid);
            }
            Ok(out)
        })?;

        if !cancelled_hitl.is_empty() {
            self.interactions.finalize_settled_records(&cancelled_hitl);
        }
        self.notify_state_change();
        // R2-P1-2: Automatically drain preserved queued followUp directives when cancel did NOT reclaim them!
        for tid in drain_targets {
            self.schedule_post_turn_drain(&tid);
        }
        Ok(res)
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
        let launch_info = self
            .with_state(|st| -> Result<Option<(String, String)>> {
                let Some(conv) = st.get_conversation(cid) else {
                    return Ok(None);
                };
                if conv["lifecycle"].as_str() != Some("idle") || self.is_driver_running(cid) {
                    return Ok(None);
                }
                let queued = load_pending_directives(st.journal.working_set(), Some(cid), true);
                let Some(nxt) = queued.into_iter().next() else {
                    return Ok(None);
                };
                let stamp = now();
                let orig_model = conv["activeBinding"]["model"].as_str().map(str::to_owned);
                let mut upd_conv = conv;
                let behaviors = nxt["behaviors"].as_array().cloned().unwrap_or_default();
                upd_conv["activeBinding"] =
                    apply_binding_behaviors(&upd_conv["activeBinding"], &behaviors);
                let model_changed =
                    upd_conv["activeBinding"]["model"].as_str() != orig_model.as_deref();
                let mut absorbed_pd = nxt.clone();
                absorbed_pd["status"] = json!("absorbed");
                absorbed_pd["absorbedAt"] = json!(stamp);
                let mut changes = vec![pending_directive_change(absorbed_pd)];
                let mut cursor = upd_conv["messageCount"].as_u64().unwrap_or(0);
                let turn_id = new_ref();
                let req_id = nxt["requestId"].as_str().unwrap_or_default().to_owned();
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
                st.commit_changes(&changes)?;
                Ok(Some((turn_id, req_id)))
            })
            .ok()
            .flatten();

        if let Some((tid, rid)) = launch_info
            && !self.is_closing()
        {
            self.driver_for(cid).start_turn(tid, rid, true, None);
            self.notify_state_change();
        }
    }

    // ==================== Explicit Crash Recovery (SIGKILL) ====================

}
