//! Post-turn and idle-state persisted-FIFO directive & inbox drain (`schedule_post_turn_drain`,
//! `drain_one_follow_up`).

use std::collections::HashSet;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::Result;
use crate::records::conversation::{
    compact_cancelled_pending_directive, conversation_change, load_pending_directives,
    load_queued_inbox, message_change, pending_directive_change, turn_change,
};
use crate::records::delegation::{delegation_change, delegation_key};
use crate::records::runtime_event::build_delegation_assigned_event_message;
use crate::runtime::collaboration::inbox::has_pending_ask_user;
use crate::runtime::execution::turn_driver::apply_binding_behaviors;
use crate::session::Session;
use crate::surface::{BindingFallbackPhase, BindingFallbackReason, resolve_binding_with_fallback};
use crate::util::ids::new_ref;
use crate::util::time::now;

impl Session {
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
                // On `idle` (no active turn), replay ALL queued `pending-directive`s in strict
                // persisted FIFO order (`(sequence, createdAt, requestId)`).
                let queued = load_pending_directives(st.journal.working_set(), Some(cid), true);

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
                                self.core.append_reconciled_binding_if_needed_locked(
                                    st,
                                    &mut changes,
                                    &stamp,
                                );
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
                                self.core.append_reconciled_binding_if_needed_locked(
                                    st,
                                    &mut changes,
                                    &stamp,
                                );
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
}
