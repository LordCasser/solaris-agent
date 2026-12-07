//! Driver-side Phase 2 recovery: resumes unexpired HITL interactions (`ask_user` and
//! `tool_approval`) with Point 3 pre-dispatch `toolFingerprint` verification.

use std::collections::HashSet;
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::definitions::{BoxFuture, ProfileDefinition, ToolContext};
use crate::errors::{Error, Result};
use crate::runtime::interaction::{
    approval_denied_receipt, approval_timeout_receipt, ask_user_fail_timeout_receipt,
    ask_user_timeout_receipt,
};
use crate::runtime::context::selection::resolve_conversation_tool_output_limit;
use crate::runtime::execution::quotas::ToolWatchdog;
use crate::runtime::scheduler::scheduling_turn::SchedulingTurn;
use crate::runtime::scheduler::turn_scheduler::{LaneMode, ScheduledCall};
use crate::runtime::tools::arguments::resolve_prepared_reference;
use crate::runtime::tools::evidence::store_evidence;
use crate::runtime::tools::projection::projected_content;
use crate::runtime::tools::records::{call_change, error_content, resolve_call_replay};
use crate::surface::{HostSurfaceSnapshot, tool_exec_addr};
use crate::util::time::now;

use crate::runtime::execution::turn_driver::{
    CallDoneGuard, ConversationTurnDriver, DispatchCheckResult, RecoveredPendingCall,
    await_ask_user_or_interrupt, await_interaction_or_abort, wait_true,
};

impl ConversationTurnDriver {
    pub(in crate::runtime::execution) async fn resume_recovered_interactions(
        self: &Arc<Self>,
        turn_id: &str,
        request_id: &str,
        pending_calls: Vec<RecoveredPendingCall>,
        sched_turn: &Arc<SchedulingTurn>,
        pinned_core: &Arc<HostSurfaceSnapshot>,
    ) -> Result<()> {
        let (profile, conv_snap) = self.core.with_state(|st| -> Result<Option<(ProfileDefinition, Value)>> {
            let Some(conv) = st.get_conversation(&self.cid) else {
                return Ok(None);
            };
            if st.is_conv_record_closed_or_closing(&self.cid, &conv) {
                return Ok(None);
            }
            let pk = conv["profileKey"].as_str().unwrap_or_default();
            let prof = pinned_core
                .profiles
                .get(pk)
                .cloned()
                .ok_or_else(|| Error::new("profile-not-found", 404).with_details(json!({"profileId": pk})))?;
            Ok(Some((prof, conv)))
        })?
        .map_or((None, None), |(p, c)| (Some(p), Some(c)));
        let Some(profile) = profile else {
            return Ok(());
        };
        let limits = self
            .core
            .with_state(|st| Ok(st.effective_limits(&profile)))?;
        let batch_size = pending_calls.len().max(1);
        let effective_limit = resolve_conversation_tool_output_limit(
            pinned_core,
            self.core.binding_fallback(),
            self.core.session_id(),
            &profile,
            conv_snap.as_ref(),
            batch_size,
        );
        let serial_set: HashSet<String> = profile
            .tool_scheduling
            .as_ref()
            .map(|s| s.serial_tools.iter().cloned().collect())
            .unwrap_or_default();

        let _susp = self.enter_suspend_phase();
        let _hitl = self.quota_tracker.enter_hitl_wait();

        let mut handles = Vec::with_capacity(pending_calls.len());
        for item in pending_calls {
            let drv = Arc::clone(self);
            let prof = profile.clone();
            let sset = serial_set.clone();
            let st_ref = Arc::clone(sched_turn);
            let tid = turn_id.to_owned();
            let tool_timeout_ms = limits.tool_execution_timeout_ms;
            let pinned_core_r = Arc::clone(pinned_core);

            handles.push(tokio::spawn(async move {
                let (_, dummy_abort_rx) = watch::channel(false);
                let kind = item.interaction["kind"].as_str().unwrap_or_default();
                let iid = item.interaction["interactionId"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                let mut outcome = if kind == "ask_user" {
                    // R2-P2-1: Recovered ask_user also wakes on steer(message) / non-cancelling interrupt!
                    let state_notify = drv.core.state_notifier();
                    await_ask_user_or_interrupt(
                        item.settled_rx,
                        &drv.cancel_rx,
                        &dummy_abort_rx,
                        &drv.cancel_rx,
                        &drv.interrupt_rx,
                        &state_notify,
                        || drv.has_interruptive_boundary(),
                    )
                    .await
                } else {
                    await_interaction_or_abort(
                        item.settled_rx,
                        &drv.cancel_rx,
                        &dummy_abort_rx,
                        &drv.cancel_rx,
                    )
                    .await
                };
                if kind == "ask_user" {
                    if outcome.is_none() {
                        // R2-P1-6: Preserve any concurrent `200 OK` resolve committed before cancel_one!
                        outcome = drv
                            .host
                            .interactions()
                            .cancel_one(&iid, "interrupted")
                            .ok()
                            .flatten();
                    }
                    let tb = prof
                        .human_interaction
                        .as_ref()
                        .and_then(|h| h.on_ask_timeout.as_deref())
                        .unwrap_or("return_timeout_notice");
                    match outcome {
                        None => {
                            drv.commit_recovered_call_terminal(
                                &item.call,
                                "failed",
                                error_content("cancelled", Some("ask_user cancelled.")),
                                true,
                                Some(json!({"code": "cancelled"})),
                                None,
                                None,
                            );
                        }
                        Some(rec) if rec["status"].as_str() == Some("cancelled") => {
                            drv.commit_recovered_call_terminal(
                                &item.call,
                                "failed",
                                error_content("cancelled", Some("ask_user cancelled.")),
                                true,
                                Some(json!({"code": "cancelled"})),
                                None,
                                None,
                            );
                        }
                        Some(rec) if rec["status"].as_str() == Some("expired") => {
                            let (content, is_err, val) = if tb == "fail_tool" {
                                ask_user_fail_timeout_receipt()
                            } else {
                                ask_user_timeout_receipt()
                            };
                            drv.commit_recovered_call_terminal(
                                &item.call,
                                if is_err { "failed" } else { "succeeded" },
                                content,
                                is_err,
                                if is_err {
                                    Some(json!({"code": "ask-user-timed-out"}))
                                } else {
                                    None
                                },
                                if is_err { None } else { Some(json!({"value": val})) },
                                None,
                            );
                        }
                        Some(rec) => {
                            let mut payload = json!({
                                "status": "answered",
                                "interactionId": item.interaction["interactionId"],
                            });
                            if let Some(obj) = rec["resolution"].as_object() {
                                for (k, v) in obj {
                                    payload[k] = v.clone();
                                }
                            }
                            drv.commit_recovered_call_terminal(
                                &item.call,
                                "succeeded",
                                payload.to_string(),
                                false,
                                None,
                                Some(json!({"value": payload})),
                                None,
                            );
                        }
                    }
                    return;
                }

                // kind == "tool_approval"
                match outcome {
                    None => {
                        drv.commit_recovered_call_terminal(
                            &item.call,
                            "failed",
                            error_content("cancelled", Some("Tool approval cancelled.")),
                            true,
                            Some(json!({"code": "cancelled"})),
                            None,
                            None,
                        );
                        return;
                    }
                    Some(rec) if rec["status"].as_str() == Some("cancelled") => {
                        drv.commit_recovered_call_terminal(
                            &item.call,
                            "failed",
                            error_content("cancelled", Some("Tool approval cancelled.")),
                            true,
                            Some(json!({"code": "cancelled"})),
                            None,
                            None,
                        );
                        return;
                    }
                    Some(rec) if rec["status"].as_str() == Some("expired") => {
                        drv.commit_recovered_call_terminal(
                            &item.call,
                            "failed",
                            approval_timeout_receipt(),
                            true,
                            Some(json!({"code": "approval-timed-out"})),
                            None,
                            None,
                        );
                        return;
                    }
                    Some(rec) if rec["resolution"]["approved"].as_bool() != Some(true) => {
                        let reason = rec["resolution"]["reason"].as_str();
                        let mut err_obj = json!({"code": "approval-denied"});
                        if let Some(r) = reason {
                            err_obj["message"] = json!(r);
                        }
                        drv.commit_recovered_call_terminal(
                            &item.call,
                            "failed",
                            approval_denied_receipt(reason),
                            true,
                            Some(err_obj),
                            None,
                            None,
                        );
                        return;
                    }
                    Some(_) => {}
                }

                // Approved after recovery! Run through TurnScheduler with Point 3 atomic pre-dispatch
                // re-check (`tool-disabled` / `tool-changed`) inside commit lock before `dispatchStarted = true`!
                let tname = item.call["name"].as_str().unwrap_or_default().to_owned();
                let pargs = resolve_prepared_reference(
                    &item.call["prepared"],
                    drv.core.artifacts_dir(),
                )
                .unwrap_or(Value::Null);

                let (exec_tx, mut exec_rx) = watch::channel(false);
                let call_run = item.call.clone();
                let drv_run = Arc::clone(&drv);
                let tid_run = tid.clone();
                let exec_tx_run = exec_tx.clone();
                let pinned_core_run = Arc::clone(&pinned_core_r);
                let tname_run = tname.clone();

                let start_rec = Box::new(move |call_cancel: watch::Receiver<bool>| {
                    Box::pin(async move {
                        let _done = CallDoneGuard::new(
                            call_run["callRef"].as_str().unwrap_or_default().to_owned(),
                            Arc::new(Mutex::new(HashSet::new())),
                            exec_tx_run,
                        );
                        if *call_cancel.borrow() || *drv_run.cancel_rx.borrow() {
                            if !*drv_run.cancel_rx.borrow() {
                                drv_run.commit_recovered_call_terminal(
                                    &call_run,
                                    "not-executed",
                                    error_content("cancelled", Some("Cancelled before execution.")),
                                    true,
                                    Some(json!({"code": "cancelled"})),
                                    None,
                                    Some(false),
                                );
                            }
                            return;
                        }
                        // Point 3 atomic pre-dispatch re-check + `dispatchStarted = true` + `InFlightCallGuard`!
                        let expected_fp = call_run
                            .get("toolFingerprint")
                            .and_then(Value::as_str)
                            .map(str::to_owned);
                        let rec_dispatch = drv_run.core.with_state(|st| {
                            if st.is_conversation_closed_or_closing(&drv_run.cid) {
                                return Err(Error::new("cancelled", 499));
                            }
                            match drv_run.check_tool_dispatch_allowed_locked(
                                st,
                                &pinned_core_run,
                                &tname_run,
                                expected_fp.as_deref(),
                            ) {
                                DispatchCheckResult::Disabled => Ok(Err((
                                    "tool-disabled",
                                    format!(
                                        "Tool '{tname_run}' was disabled or removed before recovered dispatch."
                                    ),
                                ))),
                                DispatchCheckResult::Changed => Ok(Err((
                                    "tool-changed",
                                    format!(
                                        "Tool '{tname_run}' definition changed before recovered dispatch."
                                    ),
                                ))),
                                DispatchCheckResult::Allowed(live_tdef) => {
                                    let mut upd = call_run.clone();
                                    upd["dispatchStarted"] = json!(true);
                                    upd["replay"] = json!(resolve_call_replay(
                                        &live_tdef.name,
                                        Some(&live_tdef),
                                    ));
                                    st.commit_changes(&[call_change(upd)])?;
                                    let inflight = drv_run
                                        .core
                                        .in_flight_tools()
                                        .register(&live_tdef.name, tool_exec_addr(&live_tdef));
                                    let live_c = st.get_conversation(&drv_run.cid);
                                    Ok(Ok((live_tdef, inflight, live_c)))
                                }
                            }
                        });
                        let (tdef_run, _in_flight_guard, live_c) = match rec_dispatch {
                            Ok(Ok(triple)) => triple,
                            Ok(Err((code, msg))) => {
                                drv_run.commit_recovered_call_terminal(
                                    &call_run,
                                    "not-executed",
                                    error_content(code, Some(&msg)),
                                    true,
                                    Some(json!({"code": code, "message": msg})),
                                    None,
                                    Some(false),
                                );
                                return;
                            }
                            Err(_) => return,
                        };
                        let rec_call_id = call_run["callId"]
                            .as_str()
                            .or_else(|| call_run["schedule"]["callId"].as_str())
                            .unwrap_or_default()
                            .to_owned();
                        let mut watchdog = ToolWatchdog::new(tool_timeout_ms, &call_cancel);
                        let wd_rx = watchdog.cancel_rx();
                        let rec_cref = call_run["callRef"].as_str().unwrap_or_default().to_owned();
                        let sess_rec_p = Arc::clone(&drv_run.core);
                        let cid_rec_p = drv_run.cid.clone();
                        let tid_rec_p = tid_run.clone();
                        let cref_rec_p = rec_cref.clone();
                        let name_rec_p = tdef_run.name.clone();
                        let rec_progress: Arc<dyn Fn(String) + Send + Sync> =
                            Arc::new(move |s: String| {
                                let truncated: String = s.chars().take(512).collect();
                                sess_rec_p.emit_watch(json!({
                                    "type": "tool_progress",
                                    "conversationId": cid_rec_p,
                                    "turnId": tid_rec_p,
                                    "callRef": cref_rec_p,
                                    "name": name_rec_p,
                                    "summary": truncated,
                                    "progress": truncated,
                                }));
                            });
                        let ctx = ToolContext {
                            session_id: drv_run.core.session_id().to_owned(),
                            conversation_id: drv_run.cid.clone(),
                            parent_conversation_id: live_c
                                .as_ref()
                                .and_then(|c| c["parentId"].as_str().map(str::to_owned)),
                            depth: live_c
                                .as_ref()
                                .and_then(|c| c["depth"].as_u64())
                                .unwrap_or(0) as u32,
                            profile_key: live_c
                                .as_ref()
                                .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                                .unwrap_or_default(),
                            conversation_metadata: live_c
                                .as_ref()
                                .and_then(|c| c.get("metadata"))
                                .filter(|v| v.is_object())
                                .cloned(),
                            turn_id: tid_run,
                            call_id: rec_call_id,
                            call_ref: rec_cref,
                            name: tdef_run.name.clone(),
                            cancel: wd_rx.clone(),
                            expires_at: None,
                            heartbeat: Some(watchdog.heartbeat_fn()),
                            report_progress: Some(rec_progress),
                            ready: None,
                        };
                        let fut = (tdef_run.execute)(pargs, ctx);
                        let mut w_rx = wd_rx;
                        let mut s_rx = drv_run.cancel_rx.clone();
                        let res = tokio::select! {
                            biased;
                            r = fut => r,
                            _ = wait_true(&mut w_rx) => {
                                if watchdog.timed_out() {
                                    Err(Error::new("tool-timeout", 408))
                                } else {
                                    Err(Error::new("cancelled", 499))
                                }
                            }
                            _ = wait_true(&mut s_rx) => Err(Error::new("cancelled", 499)),
                        };
                        let timed_out = watchdog.timed_out();
                        watchdog.dispose();

                        if *drv_run.cancel_rx.borrow() {
                            return;
                        }
                        match res {
                            Ok(val) => {
                                match store_evidence(&val, drv_run.core.artifacts_dir()) {
                                    Ok(ev) => {
                                        // P0-1: Pass raw `&val`, dynamic `effective_limit`, and preserve `proj.continuation`!
                                        match projected_content(
                                            &tdef_run,
                                            &val,
                                            drv_run.core.session_id(),
                                            call_run["callRef"].as_str().unwrap_or_default(),
                                            drv_run.core.artifacts_dir(),
                                            effective_limit,
                                        ) {
                                            Ok(proj) => drv_run.commit_recovered_call_terminal_full(
                                                &call_run,
                                                "succeeded",
                                                proj.content,
                                                proj.parts,
                                                false,
                                                None,
                                                Some(ev),
                                                proj.continuation,
                                                Some(true),
                                            ),
                                            Err(err) => drv_run.commit_recovered_call_terminal(
                                                &call_run,
                                                "failed",
                                                error_content(&err.code, Some(&err.to_string())),
                                                true,
                                                Some(json!({"code": err.code, "message": err.to_string()})),
                                                Some(ev),
                                                Some(true),
                                            ),
                                        }
                                    }
                                    Err(err) => {
                                        // P1-5: Never leave recovered call stuck in "running" on storage error!
                                        drv_run.commit_recovered_call_terminal(
                                            &call_run,
                                            "failed",
                                            error_content(&err.code, Some("Failed to store evidence.")),
                                            true,
                                            Some(json!({"code": err.code})),
                                            None,
                                            Some(true),
                                        );
                                    }
                                }
                            }
                            Err(err) => {
                                let code = if timed_out {
                                    "tool-timeout".to_owned()
                                } else {
                                    err.code.clone()
                                };
                                drv_run.commit_recovered_call_terminal(
                                    &call_run,
                                    "failed",
                                    error_content(&code, Some(&err.to_string())),
                                    true,
                                    Some(json!({"code": code, "message": err.to_string()})),
                                    None,
                                    Some(true),
                                );
                            }
                        }
                    }) as BoxFuture<()>
                });

                let call_cq = item.call.clone();
                let drv_cq = Arc::clone(&drv);
                let cancel_rec_q = Box::new(move || {
                    if !*drv_cq.cancel_rx.borrow() {
                        drv_cq.commit_recovered_call_terminal(
                            &call_cq,
                            "not-executed",
                            error_content("cancelled", Some("Recovered tool call cancelled while queued.")),
                            true,
                            Some(json!({"code": "cancelled"})),
                            None,
                            Some(false),
                        );
                    }
                    let _ = exec_tx.send(true);
                });

                let mode = if sset.contains(&tname) {
                    LaneMode::Serial
                } else {
                    LaneMode::Parallel
                };
                st_ref.scheduler.admit(vec![ScheduledCall {
                    call_ref: item.call["callRef"].as_str().unwrap_or_default().to_owned(),
                    mode,
                    start: start_rec,
                    cancel_queued: Some(cancel_rec_q),
                }]);
                wait_true(&mut exec_rx).await;
            }));
        }

        for h in handles {
            let _ = h.await;
        }

        if !*self.cancel_rx.borrow() {
            self.core.with_state(|st| {
                if st.is_conversation_closed_or_closing(&self.cid) {
                    return Ok(());
                }
                st.pair_unpaired_calls_locked(&self.cid, turn_id, request_id)
            })?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_recovered_call_terminal(
        &self,
        call_rec: &Value,
        status: &str,
        content: String,
        is_error: bool,
        error: Option<Value>,
        evidence: Option<Value>,
        dispatch_started: Option<bool>,
    ) {
        self.commit_recovered_call_terminal_full(
            call_rec,
            status,
            content,
            None,
            is_error,
            error,
            evidence,
            None,
            dispatch_started,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn commit_recovered_call_terminal_full(
        &self,
        call_rec: &Value,
        status: &str,
        content: String,
        receipt_parts: Option<Vec<Value>>,
        is_error: bool,
        error: Option<Value>,
        evidence: Option<Value>,
        continuation: Option<Value>,
        dispatch_started: Option<bool>,
    ) {
        let cref = call_rec["callRef"].as_str().unwrap_or_default();
        let _ = self.core.with_state(|st| -> Result<()> {
            if st.is_conversation_closed_or_closing(&self.cid) {
                return Ok(());
            }
            let mut upd = st
                .journal
                .get_record(&format!("call:{cref}"))?
                .filter(|v| v.is_object())
                .unwrap_or_else(|| call_rec.clone());
            upd["status"] = json!(status);
            upd["receiptContent"] = json!(content);
            upd["receiptIsError"] = json!(is_error);
            upd["finishedAt"] = json!(now());
            if let Some(rp) = receipt_parts
                && !is_error
            {
                upd["receiptParts"] = Value::Array(rp);
            }
            if let Some(ds) = dispatch_started {
                upd["dispatchStarted"] = json!(ds);
            }
            if let Some(err) = error {
                upd["error"] = err;
            }
            if let Some(ev) = evidence {
                upd["evidence"] = ev;
            }
            if let Some(cont) = continuation {
                upd["continuation"] = cont;
            }
            st.commit_changes(&[call_change(upd)])?;
            Ok(())
        });
    }

}
