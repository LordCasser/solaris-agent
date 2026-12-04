//! Built-in `conversation_delegate`: formal `1 delegation = 1 dedicated Turn` dispatch with
//! atomic cycle check, artifact provenance handoff, and FIFO queuing.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::conversation::{
    conversation_change, load_conversation_turns, load_pending_directives, message_change,
    pending_directive_change, turn_change,
};
use crate::records::delegation::{build_delegation_record, delegation_change};
use crate::records::runtime_event::build_delegation_assigned_event_message;
use crate::runtime::collaboration::inbox::has_pending_ask_user;
use crate::runtime::tools::evidence::{
    find_accessible_artifact_producer_in_journal, is_valid_artifact_ref,
};
use crate::session::session::Session;
use crate::util::ids::new_ref;
use crate::util::time::now;

impl Session {
    /// Built-in `conversation_delegate`: formal `1 delegation = 1 dedicated Turn` dispatch with
    /// atomic cycle check (`commitMutex -> waitGraph`), artifact provenance handoff, and FIFO queuing.
    pub(crate) async fn delegate_conversation(
        self: &Arc<Self>,
        caller_cid: &str,
        caller_turn_id: &str,
        call_ref: &str,
        args: &Value,
    ) -> Result<Value> {
        self.ensure_compatible()?;
        let target_id = args["targetId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::new("invalid-arguments", 400).with_details(json!({"field": "targetId"}))
            })?;
        let prompt = args["prompt"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                Error::new("invalid-arguments", 400).with_details(json!({"field": "prompt"}))
            })?;
        let artifact_refs: Vec<String> = args
            .get("artifactRefs")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();

        enum DelegateLaunch {
            Immediate(String, String),
            DrainQueued,
            None,
        }

        let (receipt, launch) = self.with_state(|st| -> Result<(Value, DelegateLaunch)> {
            // Verify caller conversation and turn are still active.
            let caller = st
                .get_conversation(caller_cid)
                .ok_or_else(|| Error::new("cancelled", 499))?;
            if st.is_conv_record_closed_or_closing(caller_cid, &caller) {
                return Err(Error::new("cancelled", 499));
            }
            let caller_active_tid = load_conversation_turns(st.journal.working_set(), caller_cid)
                .into_iter()
                .rev()
                .find(|t| t["status"].as_str() == Some("running"))
                .and_then(|t| t["turnId"].as_str().map(str::to_owned));
            if caller["lifecycle"].as_str() != Some("active")
                || caller_active_tid.as_deref() != Some(caller_turn_id)
            {
                return Err(Error::new("cancelled", 499));
            }

            // 1. Self-target forbidden
            if target_id == caller_cid {
                return Err(Error::new("self-target-forbidden", 400)
                    .with_details(json!({"conversationId": caller_cid})));
            }

            // 2. Existence check
            let target = st.get_conversation(target_id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": target_id}))
            })?;

            // 3. Closed or closing barrier check
            if st.is_conv_record_closed_or_closing(target_id, &target) {
                let mut details = json!({
                    "conversationId": target_id,
                    "retention": target["retention"],
                    "canAsk": true,
                });
                if let Some(ca) = target.get("closedAt").filter(|v| v.is_string()) {
                    details["closedAt"] = ca.clone();
                }
                return Err(Error::new("target-closed", 409).with_details(details));
            }

            // 4. Paused check -> `409 target-paused { conversationId, pauseReason }`
            let lc = target["lifecycle"].as_str().unwrap_or("idle");
            if lc == "paused" {
                return Err(Error::new("target-paused", 409).with_details(json!({
                    "conversationId": target_id,
                    "pauseReason": target["pauseReason"],
                })));
            }

            // 5. Validate `artifactRefs` format (`400 invalid-input`) then resolve accessible
            //    producers (`404 artifact-not-found`) — strictly after `409 target-paused` and
            //    before `409 deadlock-detected` (P1-4).
            let mut producer_call_refs: BTreeMap<String, String> = BTreeMap::new();
            for aref in &artifact_refs {
                if aref.is_empty() || !is_valid_artifact_ref(aref) {
                    return Err(Error::new("invalid-input", 400)
                        .with_details(json!({"field": "artifactRefs", "artifactRef": aref})));
                }
                let (orig_call_ref, _) =
                    find_accessible_artifact_producer_in_journal(&st.journal, caller_cid, aref)
                        .ok_or_else(|| {
                            Error::new("artifact-not-found", 404)
                                .with_details(json!({"artifactRef": aref}))
                        })?;
                producer_call_refs.insert(aref.clone(), orig_call_ref);
            }

            // 6. Atomic cycle check & mirror edge insertion under strict lock order `commitMutex -> waitGraph`
            self.wait_graph
                .try_insert_delegation_edge(call_ref, caller_cid, target_id)?;

            let stamp = now();
            let drv_running = self.is_driver_running(target_id);
            let has_queued =
                !load_pending_directives(st.journal.working_set(), Some(target_id), true)
                    .is_empty();
            let has_pending_ask = has_pending_ask_user(st.journal.working_set(), target_id);
            let refs_opt = (!artifact_refs.is_empty()).then_some(artifact_refs.as_slice());
            let prod_opt = (!producer_call_refs.is_empty()).then_some(&producer_call_refs);

            if lc == "idle" && !drv_running && !has_queued && !has_pending_ask {
                let child_tid = new_ref();
                let short_ref: String = call_ref.chars().take(12).collect();
                let child_rid = format!("deleg_{short_ref}");
                let cursor = target["messageCount"].as_u64().unwrap_or(0);
                let mut upd_target = target;
                upd_target["lifecycle"] = json!("active");
                upd_target["activeTurnId"] = json!(child_tid);
                upd_target["messageCount"] = json!(cursor + 1);
                if let Some(obj) = upd_target.as_object_mut() {
                    obj.remove("pauseReason");
                    obj.remove("pauseNote");
                }
                upd_target["updatedAt"] = json!(stamp);

                let assigned_msg = build_delegation_assigned_event_message(
                    cursor,
                    call_ref,
                    caller_cid,
                    caller_turn_id,
                    prompt,
                    refs_opt,
                    &child_tid,
                    &child_rid,
                    &stamp,
                );
                let del_rec = build_delegation_record(
                    call_ref,
                    "delegate",
                    caller_cid,
                    caller_turn_id,
                    target_id,
                    Some(&child_tid),
                    "running",
                    refs_opt,
                    prod_opt,
                    &stamp,
                );
                let changes = vec![
                    message_change(target_id, assigned_msg),
                    turn_change(json!({
                        "turnId": child_tid,
                        "conversationId": target_id,
                        "requestId": child_rid,
                        "status": "running",
                        "createdAt": stamp,
                    })),
                    delegation_change(del_rec),
                    conversation_change(upd_target),
                ];
                if let Err(err) = st.commit_changes(&changes) {
                    self.wait_graph.remove_delegation_edge(call_ref);
                    return Err(err);
                }
                let out = json!({
                    "delegationRef": call_ref,
                    "targetConversationId": target_id,
                    "status": "running",
                    "turnId": child_tid,
                });
                Ok((out, DelegateLaunch::Immediate(child_tid, child_rid)))
            } else {
                st.pending_directive_seq += 1;
                let pd_seq = st.pending_directive_seq;
                let pd_req_id = format!("deleg_{call_ref}");
                let del_rec = build_delegation_record(
                    call_ref,
                    "delegate",
                    caller_cid,
                    caller_turn_id,
                    target_id,
                    None,
                    "queued",
                    refs_opt,
                    prod_opt,
                    &stamp,
                );
                let mut pd_rec = json!({
                    "conversationId": target_id,
                    "requestId": pd_req_id,
                    "control": "followUp",
                    "kind": "delegation",
                    "delegationRef": call_ref,
                    "prompt": prompt,
                    "fromConversationId": caller_cid,
                    "fromTurnId": caller_turn_id,
                    "hasMessage": true,
                    "behaviors": [],
                    "status": "queued",
                    "sequence": pd_seq,
                    "createdAt": stamp,
                });
                if !artifact_refs.is_empty() {
                    pd_rec["artifactRefs"] = json!(artifact_refs);
                }
                let changes = vec![
                    delegation_change(del_rec),
                    pending_directive_change(pd_rec),
                ];
                if let Err(err) = st.commit_changes(&changes) {
                    self.wait_graph.remove_delegation_edge(call_ref);
                    return Err(err);
                }
                let next = if lc == "idle" && !drv_running && !has_pending_ask {
                    DelegateLaunch::DrainQueued
                } else {
                    DelegateLaunch::None
                };
                let out = json!({
                    "delegationRef": call_ref,
                    "targetConversationId": target_id,
                    "status": "queued",
                });
                Ok((out, next))
            }
        })?;

        if !self.is_closing() {
            match launch {
                DelegateLaunch::Immediate(tid, rid) => {
                    self.driver_for(target_id).start_turn(tid, rid, true, None);
                }
                DelegateLaunch::DrainQueued => {
                    self.schedule_post_turn_drain(target_id);
                }
                DelegateLaunch::None => {}
            }
        }
        self.notify_state_change();
        Ok(receipt)
    }
}
