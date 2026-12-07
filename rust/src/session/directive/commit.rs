//! Directive single-flight idempotency, preflight reduction, cancellation dispatch,
//! and atomic commit (`Session::directive`, `execute_cancel_directive`, `execute_directive`).

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::definitions::ContentPart;
use crate::errors::{Error, Result};
use crate::records::conversation::{
    compact_cancelled_pending_directive, conversation_change, directive_change, directive_key,
    load_conversation_turns, load_pending_directives, message_change, pending_directive_change,
    turn_change,
};
use crate::records::delegation::collect_active_delegation_edges;
use crate::runtime::collaboration::settlement::cancel_delegation_by_ref_locked;
use crate::runtime::execution::recovery::prepare_paused_hitl_before_resume_locked;
use crate::runtime::execution::turn_driver::{
    ConversationTurnDriver, InterruptEntry, RecoveredPendingCall, StagedInterrupt, SteerEntry,
    apply_binding_behaviors,
};
use crate::runtime::interaction::InteractionChannel;
use crate::session::Session;
use crate::session::directive::{
    DirectiveOptions, NormalizedDirective, apply_persisted_images, normalize_directive_syntax,
    persist_directive_images, validate_directive_against_surface,
};
use crate::surface::{BindingFallbackPhase, resolve_baseline_before_explicit_behaviors};
use crate::util::ids::{is_valid_request_id, new_ref};
use crate::util::time::now;

impl Session {
    /// Unified orthogonal Directive entry with single-flight idempotency and single-batch atomic commits.
    pub async fn directive(
        self: &Arc<Self>,
        control: &str,
        behaviors: Vec<Value>,
        options: DirectiveOptions,
    ) -> Result<Value> {
        let cid = self.with_state(|st| {
            Ok(options
                .conversation_id
                .clone()
                .unwrap_or_else(|| Self::foreground_id_locked(st)))
        })?;
        let req_id = options.request_id.clone().unwrap_or_else(new_ref);
        if !is_valid_request_id(&req_id) {
            return Err(Error::new("invalid-request-id", 400));
        }

        if control != "cancel" {
            self.ensure_compatible()?;
        }

        // Pure-syntax normalization + canonical fingerprint FIRST; check persisted idempotency
        // BEFORE live-surface validation so hot-removing a skill/tool/preset NEVER breaks replay!
        let reclaim = options.reclaim_queued_inputs.unwrap_or(control == "cancel");
        enum SyntaxPreflight {
            Replayed { receipt: Value, should_drain: bool },
            Proceed(NormalizedDirective),
        }
        let preflight = self.with_state(|st| -> Result<SyntaxPreflight> {
            let conv = st.get_conversation(&cid).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid}))
            })?;
            let parsed = normalize_directive_syntax(
                control,
                &behaviors,
                options.cancel_running_tools,
                options.cascade_children,
                reclaim,
            )?;
            if let Some(prior) = st
                .journal
                .get_record(&directive_key(&cid, &req_id))?
                .filter(|v| v.is_object())
            {
                if prior["fingerprint"].as_str() != Some(parsed.fingerprint.as_str()) {
                    return Err(Error::new("request-id-conflict", 409)
                        .with_details(json!({"requestId": req_id})));
                }
                let mut should_drain = false;
                if control != "cancel" {
                    let pd_key = format!("conv:{cid}:pending-directive:{req_id}");
                    if let Some(pd_rec) = st.journal.get_record(&pd_key)?.filter(|v| v.is_object())
                        && pd_rec["status"].as_str() == Some("queued")
                        && conv["lifecycle"].as_str() == Some("idle")
                    {
                        should_drain = true;
                    }
                }
                let mut out = json!({
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": control,
                    "commitSeq": prior["commitSeq"],
                    "replayed": true,
                });
                if let Some(tid) = prior.get("turnId") {
                    out["turnId"] = tid.clone();
                }
                return Ok(SyntaxPreflight::Replayed {
                    receipt: out,
                    should_drain,
                });
            }
            Ok(SyntaxPreflight::Proceed(parsed))
        })?;
        let parsed_syntax = match preflight {
            SyntaxPreflight::Replayed {
                receipt,
                should_drain,
            } => {
                if should_drain && !self.is_closing() {
                    self.drain_one_follow_up(&cid).await;
                }
                return Ok(receipt);
            }
            SyntaxPreflight::Proceed(parsed) => parsed,
        };

        // P0-8 / R2-P1-3 / P1-3: Atomic single-lock Entry + RAII cancel-safety guard for (cid, req_id)!
        let sf_key = (cid.clone(), req_id.clone());
        let flight_tx = loop {
            let existing_rx = {
                let mut map = self.in_flight_directives.lock().unwrap();
                match map.entry(sf_key.clone()) {
                    Entry::Occupied(occ) => Some(occ.get().clone()),
                    Entry::Vacant(vac) => {
                        let (tx, rx) = watch::channel(None);
                        vac.insert(rx);
                        break tx;
                    }
                }
            };
            if let Some(mut rx) = existing_rx {
                loop {
                    if let Some(res) = rx.borrow().clone() {
                        let (first_val, first_fp) = res?;
                        if first_fp != parsed_syntax.fingerprint {
                            return Err(Error::new("request-id-conflict", 409)
                                .with_details(json!({"requestId": req_id})));
                        }
                        let mut out = json!({
                            "requestId": req_id,
                            "conversationId": cid,
                            "control": control,
                            "commitSeq": first_val["commitSeq"],
                            "replayed": true,
                        });
                        if let Some(tid) = first_val.get("turnId") {
                            out["turnId"] = tid.clone();
                        }
                        return Ok(out);
                    }
                    if rx.changed().await.is_err() {
                        // Leader was cancelled/dropped before producing a result; retry acquiring slot.
                        break;
                    }
                }
            }
        };

        struct InFlightDirectiveGuard<'a> {
            map: &'a Mutex<HashMap<(String, String), watch::Receiver<Option<Result<(Value, String)>>>>>,
            key: (String, String),
            tx: Option<watch::Sender<Option<Result<(Value, String)>>>>,
        }
        impl Drop for InFlightDirectiveGuard<'_> {
            fn drop(&mut self) {
                self.map.lock().unwrap().remove(&self.key);
                // Dropping tx without sending unblocks any waiters cleanly to retry!
                self.tx.take();
            }
        }
        let mut guard = InFlightDirectiveGuard {
            map: &self.in_flight_directives,
            key: sf_key,
            tx: Some(flight_tx),
        };

        let res = if control == "cancel" {
            self.execute_cancel_directive(
                &cid,
                &req_id,
                options.cascade_children,
                reclaim,
                &parsed_syntax.fingerprint,
            )
            .await
        } else {
            // Validate against live surface BEFORE persisting images to `artifacts_dir` (and re-check
            // persisted replay in case a previous single-flight leader just committed!).
            let leader_precheck = self.with_state(|st| -> Result<Option<(Value, bool)>> {
                let conv = st.get_conversation(&cid).ok_or_else(|| {
                    Error::new("conversation-not-found", 404)
                        .with_details(json!({"conversationId": cid}))
                })?;
                if let Some(prior) = st
                    .journal
                    .get_record(&directive_key(&cid, &req_id))?
                    .filter(|v| v.is_object())
                {
                    if prior["fingerprint"].as_str() != Some(parsed_syntax.fingerprint.as_str()) {
                        return Err(Error::new("request-id-conflict", 409)
                            .with_details(json!({"requestId": req_id})));
                    }
                    let mut should_drain = false;
                    let pd_key = format!("conv:{cid}:pending-directive:{req_id}");
                    if let Some(pd_rec) = st.journal.get_record(&pd_key)?.filter(|v| v.is_object())
                        && pd_rec["status"].as_str() == Some("queued")
                        && conv["lifecycle"].as_str() == Some("idle")
                    {
                        should_drain = true;
                    }
                    let mut out = json!({
                        "requestId": req_id,
                        "conversationId": cid,
                        "control": control,
                        "commitSeq": prior["commitSeq"],
                        "replayed": true,
                    });
                    if let Some(tid) = prior.get("turnId") {
                        out["turnId"] = tid.clone();
                    }
                    return Ok(Some((out, should_drain)));
                }
                let eff_surface = self.effective_surface_for_directive_locked(&cid, &conv, control);
                let pk = conv["profileKey"].as_str().unwrap_or_default();
                let prof = eff_surface.profiles().get(pk).cloned().ok_or_else(|| {
                    Error::new("profile-not-found", 404).with_details(json!({"profileId": pk}))
                })?;
                let pending_q = load_pending_directives(st.journal.working_set(), Some(&cid), true);
                validate_directive_against_surface(
                    self.session_id(),
                    control,
                    &parsed_syntax,
                    &conv,
                    &prof,
                    &eff_surface,
                    self.binding_fallback(),
                    &pending_q,
                    Some(&req_id),
                )?;
                if st.is_conv_record_closed_or_closing(&cid, &conv) {
                    return Err(Error::new("conversation-closed", 409)
                        .with_details(json!({"conversationId": cid})));
                }
                if !(control == "interrupt" && parsed_syntax.behaviors.is_empty())
                    && conv["lifecycle"].as_str() == Some("paused")
                    && conv["pauseReason"].as_str() == Some("quota_paused")
                {
                    let eff_lim = st.effective_limits(&prof);
                    if let Some(limit) = eff_lim.max_session_tokens {
                        let actual = st.journal.confirmed_session_tokens_lower_bound()?;
                        if actual >= limit {
                            return Err(Error::new("session-token-quota-reached", 429)
                                .with_details(json!({"limit": limit, "actual": actual})));
                        }
                    }
                }
                Ok(None)
            });
            match leader_precheck {
                Ok(Some((receipt, should_drain))) => {
                    if should_drain && !self.is_closing() {
                        self.drain_one_follow_up(&cid).await;
                    }
                    Ok((receipt, parsed_syntax.fingerprint.clone()))
                }
                Ok(None) => {
                    let persisted_images =
                        persist_directive_images(&parsed_syntax.behaviors, self.artifacts_dir())?;
                    self.execute_directive(
                        &cid,
                        &req_id,
                        control,
                        &parsed_syntax,
                        &persisted_images,
                        reclaim,
                    )
                    .await
                }
                Err(err) => Err(err),
            }
        };

        if let Some(tx) = guard.tx.take() {
            let _ = tx.send(Some(res.clone()));
        }
        drop(guard);
        res.map(|(v, _)| v)
    }

    async fn execute_cancel_directive(
        self: &Arc<Self>,
        cid: &str,
        req_id: &str,
        cascade_children: bool,
        reclaim_queued_inputs: bool,
        fingerprint: &str,
    ) -> Result<(Value, String)> {
        let replayed = self.with_state(|st| -> Result<Option<Value>> {
            if let Some(existing_d) = st
                .journal
                .get_record(&directive_key(cid, req_id))?
                .filter(|v| v.is_object())
            {
                if existing_d["fingerprint"].as_str() != Some(fingerprint) {
                    return Err(Error::new("request-id-conflict", 409)
                        .with_details(json!({"requestId": req_id})));
                }
                return Ok(Some(json!({
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": "cancel",
                    "commitSeq": existing_d["commitSeq"],
                    "replayed": true,
                })));
            }
            Ok(None)
        })?;
        if let Some(r) = replayed {
            return Ok((r, fingerprint.to_owned()));
        }
        let val = self
            .cancel_conversation_internal(
                cid,
                cascade_children,
                reclaim_queued_inputs,
                Some(req_id),
                Some(fingerprint),
                None,
            )
            .await?;
        Ok((val, fingerprint.to_owned()))
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn execute_directive(
        self: &Arc<Self>,
        cid: &str,
        req_id: &str,
        control: &str,
        parsed_syntax: &NormalizedDirective,
        persisted_images: &HashMap<String, Value>,
        reclaim_queued_inputs: bool,
    ) -> Result<(Value, String)> {
        let mut cancelled_hitl: Vec<Value> = Vec::new();
        let mut launch_info: Option<(String, String, bool, Option<Vec<RecoveredPendingCall>>)> =
            None;
        let mut should_drain_replay = false;
        let mut notify_steer_boundary = false;
        let mut staged_interrupt: Option<StagedInterrupt> = None;

        let (result_val, fp) = loop {
            let mut wait_drv: Option<Arc<ConversationTurnDriver>> = None;
            let step = self.with_state(|st| -> Result<Option<(Value, String)>> {
                let conv = st.get_conversation(cid).ok_or_else(|| {
                    Error::new("conversation-not-found", 404)
                        .with_details(json!({"conversationId": cid}))
                })?;

                // Check committed directive idempotency record FIRST (before live-surface validation!)
                if let Some(prior) = st
                    .journal
                    .get_record(&directive_key(cid, req_id))?
                    .filter(|v| v.is_object())
                {
                    if prior["fingerprint"].as_str() != Some(parsed_syntax.fingerprint.as_str()) {
                        return Err(Error::new("request-id-conflict", 409)
                            .with_details(json!({"requestId": req_id})));
                    }
                    let pd_key = format!("conv:{cid}:pending-directive:{req_id}");
                    if let Some(pd_rec) = st.journal.get_record(&pd_key)?.filter(|v| v.is_object())
                        && pd_rec["status"].as_str() == Some("queued")
                        && conv["lifecycle"].as_str() == Some("idle")
                    {
                        should_drain_replay = true;
                    }
                    let mut out = json!({
                        "requestId": req_id,
                        "conversationId": cid,
                        "control": control,
                        "commitSeq": prior["commitSeq"],
                        "replayed": true,
                    });
                    if let Some(tid) = prior.get("turnId") {
                        out["turnId"] = tid.clone();
                    }
                    return Ok(Some((out, parsed_syntax.fingerprint.clone())));
                }

                let eff_surface = self.effective_surface_for_directive_locked(cid, &conv, control);
                let pk = conv["profileKey"].as_str().unwrap_or_default();
                let profile = eff_surface.profiles().get(pk).cloned().ok_or_else(|| {
                    Error::new("profile-not-found", 404).with_details(json!({"profileId": pk}))
                })?;
                let pending_q =
                    load_pending_directives(st.journal.working_set(), Some(cid), true);
                validate_directive_against_surface(
                    self.session_id(),
                    control,
                    parsed_syntax,
                    &conv,
                    &profile,
                    &eff_surface,
                    self.binding_fallback(),
                    &pending_q,
                    Some(req_id),
                )?;
                let mut parsed = parsed_syntax.clone();
                apply_persisted_images(&mut parsed.behaviors, persisted_images);

                if st.is_conv_record_closed_or_closing(cid, &conv) {
                    return Err(Error::new("conversation-closed", 409)
                        .with_details(json!({"conversationId": cid})));
                }

                let stamp = now();
                let drv_running = self.is_driver_running(cid);
                let lc = conv["lifecycle"].as_str();

                // R2-P1-4: If the conversation already committed "paused" or "idle" while its
                // previous turn driver is still finishing post-loop cleanup, await the driver
                // stopping BEFORE committing so we enter Case 1/2 instead of stranding in Case 3!
                if (lc == Some("paused") || lc == Some("idle")) && drv_running {
                    wait_drv = self.drivers.lock().unwrap().get(cid).cloned();
                    return Ok(None);
                }

                // Schema v7: `quota_paused` Joint Preflight gate for waking directives!
                if lc == Some("paused")
                    && conv["pauseReason"].as_str() == Some("quota_paused")
                    && !(control == "interrupt" && parsed.behaviors.is_empty())
                {
                    let eff_lim = st.effective_limits(&profile);
                    if let Some(limit) = eff_lim.max_session_tokens {
                        let actual = st.journal.confirmed_session_tokens_lower_bound()?;
                        if actual >= limit {
                            return Err(Error::new("session-token-quota-reached", 429)
                                .with_details(json!({"limit": limit, "actual": actual})));
                        }
                    }
                }

                let has_queued =
                    !load_pending_directives(st.journal.working_set(), Some(cid), true).is_empty();

                // Case 1: IDLE -> atomic opening batch (unless followUp must preserve FIFO behind existing queued directives)!
                if lc == Some("idle")
                    && !drv_running
                    && !(control == "followUp" && has_queued)
                {
                    if control == "interrupt" && parsed.behaviors.is_empty() {
                        let next_seq = st.journal.seq() + 1;
                        let d_rec = json!({
                            "conversationId": cid,
                            "requestId": req_id,
                            "control": control,
                            "fingerprint": parsed.fingerprint,
                            "commitSeq": next_seq,
                            "createdAt": stamp,
                        });
                        let mut changes = vec![directive_change(d_rec)];
                        let mut reclaimed_drefs: Vec<String> = Vec::new();
                        if reclaim_queued_inputs {
                            let ws_snap = st.journal.working_set().clone();
                            for pd in load_pending_directives(&ws_snap, Some(cid), true) {
                                if let Some(dref) = pd["delegationRef"].as_str()
                                    && cancel_delegation_by_ref_locked(
                                        &ws_snap,
                                        dref,
                                        &stamp,
                                        &mut changes,
                                    )
                                {
                                    reclaimed_drefs.push(dref.to_owned());
                                }
                                changes.push(pending_directive_change(
                                    compact_cancelled_pending_directive(&pd, &stamp, None),
                                ));
                            }
                            if let Some(drv) = self.drivers.lock().unwrap().get(cid) {
                                drv.clear_steer_queue_locked();
                            }
                        }
                        let seq = st.commit_changes(&changes)?;
                        if !reclaimed_drefs.is_empty() {
                            self.wait_graph.remove_delegation_edges(&reclaimed_drefs);
                        }
                        return Ok(Some((
                            json!({
                                "requestId": req_id,
                                "conversationId": cid,
                                "control": control,
                                "commitSeq": seq,
                            }),
                            parsed.fingerprint,
                        )));
                    }

                    let orig_model = conv["activeBinding"]["model"].as_str().map(str::to_owned);
                    let mut upd_conv = conv.clone();
                    let (base_binding, fallback_reason) = resolve_baseline_before_explicit_behaviors(
                        &eff_surface.core,
                        self.binding_fallback(),
                        BindingFallbackPhase::Execution,
                        self.session_id(),
                        cid,
                        &profile,
                        &upd_conv["activeBinding"],
                        &parsed.behaviors,
                    )?;
                    upd_conv["activeBinding"] = apply_binding_behaviors(
                        &base_binding,
                        &parsed.behaviors,
                        Some(&profile),
                        Some(eff_surface.providers()),
                    );
                    let model_changed =
                        upd_conv["activeBinding"]["model"].as_str() != orig_model.as_deref();
                    let mut changes = Vec::new();
                    let mut cursor = upd_conv["messageCount"].as_u64().unwrap_or(0);
                    let turn_id = parsed.has_message.then(new_ref);

                    for b in &parsed.behaviors {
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
                    upd_conv["updatedAt"] = json!(stamp);

                    let next_seq = st.journal.seq() + 1;
                    let mut d_rec = json!({
                        "conversationId": cid,
                        "requestId": req_id,
                        "control": control,
                        "fingerprint": parsed.fingerprint,
                        "commitSeq": next_seq,
                        "createdAt": stamp,
                    });
                    if let Some(ref tid) = turn_id {
                        upd_conv["lifecycle"] = json!("active");
                        upd_conv["activeTurnId"] = json!(tid);
                        if let Some(obj) = upd_conv.as_object_mut() {
                            obj.remove("pauseReason");
                            obj.remove("pauseNote");
                        }
                        d_rec["turnId"] = json!(tid);
                        changes.push(turn_change(json!({
                            "turnId": tid,
                            "conversationId": cid,
                            "requestId": req_id,
                            "status": "running",
                            "createdAt": stamp,
                        })));
                        launch_info = Some((tid.clone(), req_id.to_owned(), true, None));
                    }
                    let mut reclaimed_drefs: Vec<String> = Vec::new();
                    if control == "interrupt" && reclaim_queued_inputs {
                        let ws_snap = st.journal.working_set().clone();
                        for pd in load_pending_directives(&ws_snap, Some(cid), true) {
                            if let Some(dref) = pd["delegationRef"].as_str()
                                && cancel_delegation_by_ref_locked(
                                    &ws_snap,
                                    dref,
                                    &stamp,
                                    &mut changes,
                                )
                            {
                                reclaimed_drefs.push(dref.to_owned());
                            }
                            changes.push(pending_directive_change(
                                compact_cancelled_pending_directive(&pd, &stamp, None),
                            ));
                        }
                        if let Some(drv) = self.drivers.lock().unwrap().get(cid) {
                            drv.clear_steer_queue_locked();
                        }
                    }
                    changes.push(conversation_change(upd_conv));
                    changes.push(directive_change(d_rec));
                    if model_changed {
                        self.core
                            .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                    }
                    if let Some(reason) = fallback_reason {
                        st.pending_binding_fallback_reasons
                            .insert(cid.to_owned(), reason.as_str());
                    }
                    let seq = if turn_id.is_none() {
                        st.commit_with_timeline_point(&changes, "conversation-turn")?
                    } else {
                        st.commit_changes(&changes)?
                    };
                    if !reclaimed_drefs.is_empty() {
                        self.wait_graph.remove_delegation_edges(&reclaimed_drefs);
                    }
                    let mut out = json!({
                        "requestId": req_id,
                        "conversationId": cid,
                        "control": control,
                        "commitSeq": seq,
                    });
                    if let Some(tid) = turn_id {
                        out["turnId"] = json!(tid);
                    }
                    return Ok(Some((out, parsed.fingerprint)));
                }

                // Case 2: PAUSED -> settle expired/cancelled HITL, pair unpaired tool calls,
                // and resume with new behaviors/message in ONE atomic batch (P0-2, P0-4, P1-1)!
                if lc == Some("paused") && !drv_running {
                    let orig_model = conv["activeBinding"]["model"].as_str().map(str::to_owned);
                    let mut upd_conv = conv.clone();
                    let (base_binding, fallback_reason) = resolve_baseline_before_explicit_behaviors(
                        &eff_surface.core,
                        self.binding_fallback(),
                        BindingFallbackPhase::Execution,
                        self.session_id(),
                        cid,
                        &profile,
                        &upd_conv["activeBinding"],
                        &parsed.behaviors,
                    )?;
                    let mut changes = Vec::new();
                    let mut cursor = upd_conv["messageCount"].as_u64().unwrap_or(0);
                    let mut resumed_turn_id: Option<String> = None;

                    let turns = load_conversation_turns(st.journal.working_set(), cid);
                    let running_turn = turns
                        .iter()
                        .rev()
                        .find(|t| t["status"].as_str() == Some("running"))
                        .cloned();
                    let existing_tid = running_turn
                        .as_ref()
                        .and_then(|t| t["turnId"].as_str())
                        .unwrap_or("recovered");
                    let existing_rid = running_turn
                        .as_ref()
                        .and_then(|t| t["requestId"].as_str())
                        .unwrap_or(req_id);

                    // P0-4: Inspect pending HITL & unpaired assistant toolCalls BEFORE writing
                    // any `role: "user"` message or transitioning `paused -> active`!
                    // - Offline-expired HITL & calls are atomically settled and paired first.
                    // - `interrupt(cancel_running_tools=true)` cancels ALL pending HITL & calls
                    //   and pairs every unpaired toolCall regardless of whether `behaviors` is empty!
                    // - If live unexpired HITL still survives when resuming, attach recovered
                    //   waiters and queue message-bearing directives as `pending-directive` instead
                    //   of writing `role: "user"` after an unpaired `assistant(toolCalls)`.
                    let cancel_running_hitl =
                        control == "interrupt" && parsed.cancel_running_tools;
                    let pending_items = prepare_paused_hitl_before_resume_locked(
                        st,
                        &self.interactions,
                        cid,
                        existing_tid,
                        existing_rid,
                        &stamp,
                        cancel_running_hitl,
                        !parsed.behaviors.is_empty(),
                        &mut cursor,
                        &mut changes,
                        &mut cancelled_hitl,
                    )?;

                    // Reclaim ALL previously queued `pending-directive`s (including `steer`!) BEFORE
                    // possibly queuing a new `pending-directive` for this directive (P1-1).
                    let mut reclaimed_drefs: Vec<String> = Vec::new();
                    if control == "interrupt" && reclaim_queued_inputs {
                        let ws_snap = st.journal.working_set().clone();
                        for pd in load_pending_directives(&ws_snap, Some(cid), true) {
                            if let Some(dref) = pd["delegationRef"].as_str()
                                && cancel_delegation_by_ref_locked(
                                    &ws_snap,
                                    dref,
                                    &stamp,
                                    &mut changes,
                                )
                            {
                                reclaimed_drefs.push(dref.to_owned());
                            }
                            changes.push(pending_directive_change(
                                compact_cancelled_pending_directive(&pd, &stamp, None),
                            ));
                        }
                        if let Some(drv) = self.drivers.lock().unwrap().get(cid) {
                            drv.clear_steer_queue_locked();
                        }
                    }

                    let mut queued_live_hitl_directive = false;
                    let mut launch_now_in_lock: Option<(
                        String,
                        String,
                        bool,
                        Option<Vec<RecoveredPendingCall>>,
                    )> = None;

                    if !parsed.behaviors.is_empty() {
                        let (turn_id, turn_req_id, fresh) = match running_turn.as_ref() {
                            Some(t) => (
                                t["turnId"].as_str().unwrap_or_default().to_owned(),
                                t["requestId"]
                                    .as_str()
                                    .filter(|s| !s.is_empty())
                                    .unwrap_or(req_id)
                                    .to_owned(),
                                false,
                            ),
                            None => (new_ref(), req_id.to_owned(), true),
                        };

                        if pending_items.is_some() && parsed.has_message {
                            // Live unexpired HITL survives + message-bearing directive:
                            // NEVER append `role: "user"` directly after unpaired `assistant(toolCalls)`!
                            // Queue as durable `pending-directive` so `resume_recovered_interactions`
                            // pairs all tool calls first, then `BoundaryCommit` / `drain_one_follow_up`
                            // absorbs the directive cleanly!
                            queued_live_hitl_directive = true;
                            upd_conv["activeBinding"] = base_binding;
                            st.pending_directive_seq += 1;
                            let pd_rec = json!({
                                "conversationId": cid,
                                "requestId": req_id,
                                "control": control,
                                "behaviors": parsed.behaviors,
                                "options": {
                                    "cancelRunningTools": parsed.cancel_running_tools,
                                    "cascadeChildren": parsed.cascade_children,
                                },
                                "hasMessage": parsed.has_message,
                                "status": "queued",
                                "sequence": st.pending_directive_seq,
                                "createdAt": stamp,
                            });
                            changes.push(pending_directive_change(pd_rec));
                        } else {
                            upd_conv["activeBinding"] = apply_binding_behaviors(
                                &base_binding,
                                &parsed.behaviors,
                                Some(&profile),
                                Some(eff_surface.providers()),
                            );
                            for b in &parsed.behaviors {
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
                        }

                        upd_conv["lifecycle"] = json!("active");
                        upd_conv["activeTurnId"] = json!(turn_id);
                        if let Some(obj) = upd_conv.as_object_mut() {
                            obj.remove("pauseReason");
                            obj.remove("pauseNote");
                        }
                        if fresh {
                            changes.push(turn_change(json!({
                                "turnId": turn_id,
                                "conversationId": cid,
                                "requestId": turn_req_id,
                                "status": "running",
                                "createdAt": stamp,
                            })));
                        }
                        if queued_live_hitl_directive && matches!(control, "steer" | "interrupt") {
                            launch_now_in_lock = Some((
                                turn_id.clone(),
                                turn_req_id,
                                fresh,
                                pending_items,
                            ));
                        } else {
                            launch_info = Some((
                                turn_id.clone(),
                                turn_req_id,
                                fresh,
                                pending_items,
                            ));
                        }
                        resumed_turn_id = Some(turn_id);
                    } else {
                        upd_conv["activeBinding"] = apply_binding_behaviors(
                            &base_binding,
                            &parsed.behaviors,
                            Some(&profile),
                            Some(eff_surface.providers()),
                        );
                        // R2-P1-1: Empty `interrupt([])` on `paused(implementation-drift)` converts
                        // `pauseReason` to `"user_interrupt"` and clears `pauseNote` (aligned with TS/Python).
                        if control == "interrupt"
                            && upd_conv["pauseReason"].as_str() == Some("implementation-drift")
                        {
                            upd_conv["pauseReason"] = json!("user_interrupt");
                            if let Some(obj) = upd_conv.as_object_mut() {
                                obj.remove("pauseNote");
                            }
                        }
                    }
                    let model_changed =
                        upd_conv["activeBinding"]["model"].as_str() != orig_model.as_deref();
                    upd_conv["messageCount"] = json!(cursor);
                    upd_conv["updatedAt"] = json!(stamp);

                    let next_seq = st.journal.seq() + 1;
                    let mut d_rec = json!({
                        "conversationId": cid,
                        "requestId": req_id,
                        "control": control,
                        "fingerprint": parsed.fingerprint,
                        "commitSeq": next_seq,
                        "createdAt": stamp,
                    });
                    if let Some(ref tid) = resumed_turn_id {
                        d_rec["turnId"] = json!(tid);
                    }
                    changes.push(conversation_change(upd_conv));
                    changes.push(directive_change(d_rec));
                    if model_changed {
                        self.core
                            .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                    }
                    if let Some(reason) = fallback_reason {
                        st.pending_binding_fallback_reasons
                            .insert(cid.to_owned(), reason.as_str());
                    }
                    let seq = st.commit_changes(&changes)?;
                    // P0-2: Sync active delegation edges under `commitMutex -> waitGraph` lock order
                    // (re-injects resumed outbound edges and removes any reclaimed edges).
                    if resumed_turn_id.is_some() || !reclaimed_drefs.is_empty() {
                        self.wait_graph.sync_delegation_edges(
                            collect_active_delegation_edges(st.journal.working_set()),
                        );
                    }
                    // P0-4: For message-bearing `steer`/`interrupt` queued behind live recovered HITL,
                    // launch the driver FIRST inside the lock (`start_turn_locked` resets `interrupt_tx`),
                    // THEN stage the steer/interrupt entry into driver queues before releasing `Session.state`!
                    if let Some((tid, rid, fresh, items)) = launch_now_in_lock
                        && !self.is_closing()
                    {
                        let drv = self.driver_for(cid);
                        drv.start_turn_locked(st, tid, rid, fresh, items);
                        if control == "steer" {
                            drv.stage_steer_locked(SteerEntry {
                                request_id: req_id.to_owned(),
                                behaviors: parsed.behaviors,
                                has_message: parsed.has_message,
                            });
                            notify_steer_boundary = true;
                        } else if control == "interrupt" {
                            staged_interrupt = Some(drv.stage_interrupt_locked(InterruptEntry {
                                request_id: req_id.to_owned(),
                                behaviors: parsed.behaviors,
                                cancel_running_tools: parsed.cancel_running_tools,
                            }));
                        }
                    }
                    let mut out = json!({
                        "requestId": req_id,
                        "conversationId": cid,
                        "control": control,
                        "commitSeq": seq,
                    });
                    if let Some(tid) = resumed_turn_id {
                        out["turnId"] = json!(tid);
                    }
                    return Ok(Some((out, parsed.fingerprint)));
                }

                // Case 3: ACTIVE -> durably commit PendingDirective + Directive in ONE atomic batch!
                let eff_lim = st.effective_limits(&profile);
                if let Some(max_q) = eff_lim.max_queued_inputs
                    && control == "followUp"
                {
                    let cur_q =
                        load_pending_directives(st.journal.working_set(), Some(cid), true).len();
                    if cur_q >= max_q {
                        return Err(
                            Error::new("queue-full", 429).with_details(json!({"limit": max_q})),
                        );
                    }
                }

                st.pending_directive_seq += 1;
                let pd_rec = json!({
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "behaviors": parsed.behaviors,
                    "options": {
                        "cancelRunningTools": parsed.cancel_running_tools,
                        "cascadeChildren": parsed.cascade_children,
                    },
                    "hasMessage": parsed.has_message,
                    "status": "queued",
                    "sequence": st.pending_directive_seq,
                    "createdAt": stamp,
                });
                let next_seq = st.journal.seq() + 1;
                let d_rec = json!({
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "fingerprint": parsed.fingerprint,
                    "commitSeq": next_seq,
                    "createdAt": stamp,
                });
                let mut changes = vec![pending_directive_change(pd_rec), directive_change(d_rec)];

                if control == "interrupt" && parsed.cancel_running_tools {
                    let (h_ch, h_cancelled) =
                        InteractionChannel::build_cancel_changes_for_conversation_locked(
                            st.journal.working_set(),
                            cid,
                        );
                    changes.extend(h_ch);
                    cancelled_hitl.extend(h_cancelled);
                }
                let mut reclaimed_drefs: Vec<String> = Vec::new();
                if control == "interrupt" && reclaim_queued_inputs {
                    let ws_snap = st.journal.working_set().clone();
                    for pd in load_pending_directives(&ws_snap, Some(cid), true) {
                        if let Some(dref) = pd["delegationRef"].as_str()
                            && cancel_delegation_by_ref_locked(
                                &ws_snap,
                                dref,
                                &stamp,
                                &mut changes,
                            )
                        {
                            reclaimed_drefs.push(dref.to_owned());
                        }
                        changes.push(pending_directive_change(
                            compact_cancelled_pending_directive(&pd, &stamp, None),
                        ));
                    }
                    if let Some(drv) = self.drivers.lock().unwrap().get(cid) {
                        drv.clear_steer_queue_locked();
                    }
                }

                let seq = st.commit_changes(&changes)?;
                if !reclaimed_drefs.is_empty() {
                    self.wait_graph.remove_delegation_edges(&reclaimed_drefs);
                }
                if lc == Some("idle") && !drv_running && control == "followUp" {
                    should_drain_replay = true;
                }
                // R2-P1-4 / R3-P0-1: Stage steer/interrupt into driver queues WHILE holding commit lock
                // (pure in-memory, zero callbacks) so boundary_commit cannot race past it, then fire
                // aborts / cancel_all_live / notify_boundary AFTER releasing `self.state` lock!
                if control == "steer" {
                    self.driver_for(cid).stage_steer_locked(SteerEntry {
                        request_id: req_id.to_owned(),
                        behaviors: parsed.behaviors,
                        has_message: parsed.has_message,
                    });
                    notify_steer_boundary = true;
                } else if control == "interrupt" {
                    staged_interrupt = Some(self.driver_for(cid).stage_interrupt_locked(
                        InterruptEntry {
                            request_id: req_id.to_owned(),
                            behaviors: parsed.behaviors,
                            cancel_running_tools: parsed.cancel_running_tools,
                        },
                    ));
                }
                Ok(Some((
                    json!({
                        "requestId": req_id,
                        "conversationId": cid,
                        "control": control,
                        "commitSeq": seq,
                    }),
                    parsed.fingerprint,
                )))
            })?;

            if let Some(drv) = wait_drv {
                drv.wait_until_stopped().await;
                continue;
            }
            if let Some(res) = step {
                break res;
            }
        };

        if !cancelled_hitl.is_empty() {
            self.interactions.finalize_settled_records(&cancelled_hitl);
        }
        if notify_steer_boundary {
            self.driver_for(cid).notify_boundary();
        }
        if let Some(sig) = staged_interrupt {
            self.driver_for(cid).fire_interrupt_signal(sig);
        }
        if !self.is_closing() {
            if let Some((tid, rid, fresh, pending_items)) = launch_info {
                self.driver_for(cid)
                    .start_turn(tid, rid, fresh, pending_items);
            }
            if should_drain_replay {
                self.drain_one_follow_up(cid).await;
            }
        }
        self.notify_state_change();
        Ok((result_val, fp))
    }


    pub async fn submit(
        self: &Arc<Self>,
        content: &str,
        conversation_id: Option<&str>,
        request_id: Option<&str>,
    ) -> Result<Value> {
        let mut opts = DirectiveOptions::new();
        opts.conversation_id = conversation_id.map(str::to_owned);
        opts.request_id = request_id.map(str::to_owned);
        self.directive(
            "followUp",
            vec![json!({"type": "message", "content": content})],
            opts,
        )
        .await
    }

    pub async fn submit_parts(
        self: &Arc<Self>,
        content: Vec<ContentPart>,
        conversation_id: Option<&str>,
        request_id: Option<&str>,
    ) -> Result<Value> {
        let mut opts = DirectiveOptions::new();
        opts.conversation_id = conversation_id.map(str::to_owned);
        opts.request_id = request_id.map(str::to_owned);
        let parts_json: Vec<Value> = content.iter().map(ContentPart::to_json).collect();
        self.directive(
            "followUp",
            vec![json!({"type": "message", "content": parts_json})],
            opts,
        )
        .await
    }


}
