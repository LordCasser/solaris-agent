//! Domain tool admission (Lane 3 parallel / Lane 4 serial): JSON schema validation, `parse`,
//! 3-point atomic pre-dispatch re-check, `ApprovalGate`, and background detach admission.

use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::definitions::{
    ApprovalEvaluationContext, ApprovalPolicy, BoxFuture, DEFAULT_APPROVAL_TIMEOUT_MS,
    ToolDefinition,
};
use crate::runtime::interaction::{
    ApprovalOutcome, approval_denied_receipt, approval_timeout_receipt, evaluate_tool_approval,
};
use crate::runtime::scheduler::turn_scheduler::{LaneMode, ScheduledCall};
use crate::runtime::tools::arguments::reference_prepared;
use crate::runtime::tools::records::{call_change, error_content};
use crate::runtime::tools::schema::argument_violation;
use crate::util::time::now;

use super::BatchDispatchCtx;
use crate::runtime::execution::turn_driver::{
    BatchEntry, CallDoneGuard, ConversationTurnDriver, DispatchCheckResult,
    await_interaction_or_abort,
};

impl ConversationTurnDriver {
    pub(super) fn admit_domain_call(
        self: &Arc<Self>,
        ctx: &mut BatchDispatchCtx,
        entry: BatchEntry,
        raw_parsed: Value,
        tdef: ToolDefinition,
    ) {
        if let Some(v) = argument_violation(&tdef.parameters, &raw_parsed, "$") {
            ctx.fail_immediately(
                &entry,
                "invalid-arguments",
                &format!("{}: {}", v.field, v.message),
            );
            return;
        }
        let prepared_args = if let Some(ref parse_fn) = tdef.parse {
            match parse_fn(raw_parsed) {
                Ok(v) => v,
                Err(e) => {
                    ctx.fail_immediately(&entry, "invalid-arguments", &e.to_string());
                    return;
                }
            }
        } else {
            raw_parsed
        };

        let mode = if ctx.serial_set.contains(&tdef.name) {
            LaneMode::Serial
        } else {
            LaneMode::Parallel
        };
        let eff_policy = tdef.approval_policy.as_ref().or_else(|| {
            ctx.profile
                .human_interaction
                .as_ref()
                .and_then(|h| h.approval_policy.as_ref())
        });
        let needs_approval_guard = eff_policy
            .is_some_and(|p| !matches!(p, ApprovalPolicy::Never));
        if needs_approval_guard || mode == LaneMode::Serial {
            ctx.non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
        }

        let (done_tx, done_rx) = watch::channel(false);
        ctx.all_done_rxs.push(done_rx);
        let persisted_prepared =
            reference_prepared(&prepared_args, self.core.artifacts_dir());

        let e_s = entry.clone();
        let def_s = tdef.clone();
        let pargs_s = prepared_args.clone();
        let pprep_s = persisted_prepared;
        let nar_s = Arc::clone(&ctx.non_ack_refs);
        let dtx_s = done_tx.clone();
        let cct_s = Arc::clone(&ctx.commit_call_terminal);
        let cct_parts_s = Arc::clone(&ctx.commit_call_terminal_with_parts);
        let drv_s = Arc::clone(self);
        let prof_s = ctx.profile.clone();
        let st_s = Arc::clone(&ctx.sched_turn);
        let tid_s = ctx.turn_id.clone();
        let rid_s = ctx.request_id.clone();
        let rref_s = ctx.response_ref.clone();
        let babort_s = ctx.batch_abort_rx.clone();
        let tool_timeout_ms = ctx.limits.tool_execution_timeout_ms;
        let effective_limit = ctx.effective_limit;
        let pinned_core_s = Arc::clone(&ctx.pinned_core);
        let scheduling_enabled = ctx.scheduling_enabled;

        let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
            Box::pin(async move {
                let mut guard = CallDoneGuard::new(
                    e_s.call_ref.clone(),
                    Arc::clone(&nar_s),
                    dtx_s.clone(),
                );
                if *call_cancel.borrow()
                    || *babort_s.borrow()
                    || *drv_s.cancel_rx.borrow()
                {
                    if !*drv_s.cancel_rx.borrow() {
                        cct_s(
                            &e_s,
                            "not-executed",
                            error_content(
                                "cancelled",
                                Some("Tool call cancelled before approval evaluation."),
                            ),
                            true,
                            Some(&pargs_s),
                            None,
                            None,
                            Some(json!({"code": "cancelled"})),
                            None,
                            Some(false),
                        );
                    }
                    return;
                }

                // Point 1 atomic pre-dispatch re-check BEFORE approval evaluation (design.md §6.3)!
                let pre_check = drv_s.core.with_state(|st| {
                    let conv_snap = st.get_conversation(&drv_s.cid);
                    let chk = drv_s.check_tool_dispatch_allowed_locked(
                        st,
                        &pinned_core_s,
                        &e_s.name,
                        e_s.tool_fingerprint.as_deref(),
                    );
                    Ok((conv_snap, chk))
                });
                let (conv_snap, live_def_for_approval) = match pre_check {
                    Ok((conv_snap, DispatchCheckResult::Allowed(live_def))) => {
                        (conv_snap, live_def)
                    }
                    Ok((_, DispatchCheckResult::Disabled)) => {
                        cct_s(
                            &e_s,
                            "not-executed",
                            error_content(
                                "tool-disabled",
                                Some(&format!(
                                    "Tool '{}' was disabled or removed before dispatch.",
                                    e_s.name
                                )),
                            ),
                            true,
                            Some(&pargs_s),
                            None,
                            None,
                            Some(json!({"code": "tool-disabled"})),
                            None,
                            Some(false),
                        );
                        return;
                    }
                    Ok((_, DispatchCheckResult::Changed)) => {
                        cct_s(
                            &e_s,
                            "not-executed",
                            error_content(
                                "tool-changed",
                                Some(&format!(
                                    "Tool '{}' definition changed before dispatch.",
                                    e_s.name
                                )),
                            ),
                            true,
                            Some(&pargs_s),
                            None,
                            None,
                            Some(json!({"code": "tool-changed"})),
                            None,
                            Some(false),
                        );
                        return;
                    }
                    Err(_) => return,
                };

                let eval_ctx = ApprovalEvaluationContext {
                    session_id: drv_s.core.session_id().to_owned(),
                    conversation_id: drv_s.cid.clone(),
                    parent_conversation_id: conv_snap
                        .as_ref()
                        .and_then(|c| c["parentId"].as_str().map(str::to_owned)),
                    depth: conv_snap
                        .as_ref()
                        .and_then(|c| c["depth"].as_u64())
                        .unwrap_or(0) as u32,
                    profile_key: conv_snap
                        .as_ref()
                        .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                        .unwrap_or_default(),
                    conversation_metadata: conv_snap
                        .as_ref()
                        .and_then(|c| c.get("metadata").filter(|v| v.is_object()).cloned()),
                    turn_id: tid_s.clone(),
                    call_id: e_s.call_id.clone(),
                    call_ref: e_s.call_ref.clone(),
                    name: live_def_for_approval.name.clone(),
                };
                let prof_pol = prof_s
                    .human_interaction
                    .as_ref()
                    .and_then(|h| h.approval_policy.as_ref());
                let approval = evaluate_tool_approval(
                    &live_def_for_approval,
                    &pargs_s,
                    eval_ctx,
                    prof_pol,
                )
                .await;

                if *call_cancel.borrow()
                    || *babort_s.borrow()
                    || *drv_s.cancel_rx.borrow()
                {
                    if !*drv_s.cancel_rx.borrow() {
                        cct_s(
                            &e_s,
                            "not-executed",
                            error_content(
                                "cancelled",
                                Some("Tool call cancelled during approval evaluation."),
                            ),
                            true,
                            Some(&pargs_s),
                            None,
                            None,
                            Some(json!({"code": "cancelled"})),
                            None,
                            Some(false),
                        );
                    }
                    return;
                }

                match approval {
                    ApprovalOutcome::Deny { reason } => {
                        nar_s.lock().unwrap().remove(&e_s.call_ref);
                        cct_s(
                            &e_s,
                            "failed",
                            approval_denied_receipt(Some(&reason)),
                            true,
                            Some(&pargs_s),
                            None,
                            None,
                            Some(json!({"code": "approval-denied", "message": reason})),
                            None,
                            Some(false),
                        );
                        return;
                    }
                    ApprovalOutcome::RequireApproval { summary, metadata } => {
                        let susp_guard = drv_s.enter_suspend_phase();
                        let hitl_guard = drv_s.quota_tracker.enter_hitl_wait();
                        let timeout_ms = prof_s
                            .human_interaction
                            .as_ref()
                            .and_then(|h| h.approval_timeout_ms)
                            .unwrap_or(DEFAULT_APPROVAL_TIMEOUT_MS);
                        let mut payload_obj = json!({
                            "toolName": def_s.name,
                            "arguments": pargs_s,
                            "summary": summary,
                        });
                        if let Some(meta) = metadata {
                            payload_obj["metadata"] = meta;
                        }
                        let created = drv_s.host.interactions().create_pending(
                            &drv_s.core,
                            &drv_s.cid,
                            &tid_s,
                            &e_s.call_ref,
                            "tool_approval",
                            payload_obj,
                            timeout_ms,
                            "deny",
                            |iid, st| {
                                let existing = st
                                    .journal
                                    .working_set()
                                    .get(&format!("call:{}", e_s.call_ref))
                                    .filter(|v| v.is_object());
                                let created_at = existing
                                    .and_then(|e| e["createdAt"].as_str().map(str::to_owned))
                                    .unwrap_or_else(now);
                                let replay = existing
                                    .and_then(|e| e["replay"].as_str())
                                    .unwrap_or(e_s.replay);
                                let mut c = json!({
                                    "callRef": e_s.call_ref,
                                    "callId": e_s.call_id,
                                    "conversationId": drv_s.cid,
                                    "name": e_s.name,
                                    "rawArguments": e_s.persisted_raw_arguments,
                                    "prepared": pprep_s,
                                    "status": "running",
                                    "dispatchStarted": false,
                                    "replay": replay,
                                    "interactionId": iid,
                                    "turnId": tid_s,
                                    "requestId": rid_s,
                                    "createdAt": created_at,
                                });
                                if let Some(ref fp) = e_s.tool_fingerprint {
                                    c["toolFingerprint"] = json!(fp);
                                }
                                if e_s.is_oversized {
                                    c["argumentsOversized"] = json!(true);
                                    c["argumentsBytes"] = json!(e_s.raw_arguments.len());
                                }
                                if scheduling_enabled {
                                    let sched = existing
                                        .and_then(|e| {
                                            e.get("schedule").filter(|v| v.is_object()).cloned()
                                        })
                                        .unwrap_or_else(|| {
                                            json!({"batchRef": rref_s, "callId": e_s.call_id})
                                        });
                                    c["schedule"] = sched;
                                }
                                vec![call_change(c)]
                            },
                        );
                        let Ok((inter_rec, settled_rx)) = created else {
                            drop(hitl_guard);
                            drop(susp_guard);
                            cct_s(
                                &e_s,
                                "failed",
                                error_content(
                                    "tool-error",
                                    Some("Failed to create tool approval request."),
                                ),
                                true,
                                Some(&pargs_s),
                                None,
                                None,
                                Some(json!({"code": "tool-error"})),
                                None,
                                Some(false),
                            );
                            return;
                        };
                        let iid = inter_rec["interactionId"]
                            .as_str()
                            .unwrap_or_default()
                            .to_owned();

                        // Release concurrency slot IMMEDIATELY so waiting sibling tools run at full speed!
                        st_s.scheduler.suspend_for_approval(&e_s.call_ref);
                        guard.hand_off();

                        // Spawn approval monitor with its OWN RAII guard and register it on
                        // TurnScheduler so cancel/close ALWAYS drains and aborts it cleanly!
                        let mon_call_ref = e_s.call_ref.clone();
                        let mon_sched = st_s.scheduler.clone();
                        let mon_handle = tokio::spawn(async move {
                            let mut mon_guard = CallDoneGuard::new(
                                e_s.call_ref.clone(),
                                Arc::clone(&nar_s),
                                dtx_s.clone(),
                            );
                            let outcome = await_interaction_or_abort(
                                settled_rx,
                                &call_cancel,
                                &babort_s,
                                &drv_s.cancel_rx,
                            )
                            .await;
                            drop(hitl_guard);
                            drop(susp_guard);

                            match outcome {
                                None => {
                                    if !*drv_s.cancel_rx.borrow() {
                                        cct_s(
                                            &e_s,
                                            "failed",
                                            error_content(
                                                "cancelled",
                                                Some("Tool approval was cancelled."),
                                            ),
                                            true,
                                            Some(&pargs_s),
                                            None,
                                            None,
                                            Some(json!({"code": "cancelled"})),
                                            Some(&iid),
                                            Some(false),
                                        );
                                    }
                                    st_s.scheduler.finish_without_slot(&e_s.call_ref);
                                    return;
                                }
                                Some(rec) if rec["status"].as_str() == Some("cancelled") => {
                                    if !*drv_s.cancel_rx.borrow() {
                                        cct_s(
                                            &e_s,
                                            "failed",
                                            error_content(
                                                "cancelled",
                                                Some("Tool approval was cancelled."),
                                            ),
                                            true,
                                            Some(&pargs_s),
                                            None,
                                            None,
                                            Some(json!({"code": "cancelled"})),
                                            Some(&iid),
                                            Some(false),
                                        );
                                    }
                                    st_s.scheduler.finish_without_slot(&e_s.call_ref);
                                    return;
                                }
                                Some(rec) if rec["status"].as_str() == Some("expired") => {
                                    cct_s(
                                        &e_s,
                                        "failed",
                                        approval_timeout_receipt(),
                                        true,
                                        Some(&pargs_s),
                                        None,
                                        None,
                                        Some(json!({"code": "approval-timed-out"})),
                                        Some(&iid),
                                        Some(false),
                                    );
                                    st_s.scheduler.finish_without_slot(&e_s.call_ref);
                                    return;
                                }
                                Some(rec)
                                    if rec["resolution"]["approved"].as_bool() != Some(true) =>
                                {
                                    let reason = rec["resolution"]["reason"].as_str();
                                    let mut err_obj = json!({"code": "approval-denied"});
                                    if let Some(r) = reason {
                                        err_obj["message"] = json!(r);
                                    }
                                    cct_s(
                                        &e_s,
                                        "failed",
                                        approval_denied_receipt(reason),
                                        true,
                                        Some(&pargs_s),
                                        None,
                                        None,
                                        Some(err_obj),
                                        Some(&iid),
                                        Some(false),
                                    );
                                    st_s.scheduler.finish_without_slot(&e_s.call_ref);
                                    return;
                                }
                                Some(_) => {}
                            }

                            // Approved! P2-5: Preserve non_ack_refs for serial tools!
                            if mode != LaneMode::Serial {
                                nar_s.lock().unwrap().remove(&e_s.call_ref);
                            }
                            st_s.notify();

                            let e_app = e_s.clone();
                            let def_app = def_s.clone();
                            let pargs_app = pargs_s.clone();
                            let pprep_app = pprep_s.clone();
                            let nar_app = Arc::clone(&nar_s);
                            let dtx_app = dtx_s.clone();
                            let cct_parts_app = Arc::clone(&cct_parts_s);
                            let drv_app = Arc::clone(&drv_s);
                            let prof_app = prof_s.clone();
                            let tid_app = tid_s.clone();
                            let rid_app = rid_s.clone();
                            let babort_app = babort_s.clone();
                            let pinned_core_app = Arc::clone(&pinned_core_s);

                            let run_approved = Box::new(move |app_cancel: watch::Receiver<bool>| {
                                Box::pin(async move {
                                    let _app_guard = CallDoneGuard::new(
                                        e_app.call_ref.clone(),
                                        nar_app,
                                        dtx_app,
                                    );
                                    drv_app
                                        .run_domain_body(
                                            &e_app,
                                            &def_app,
                                            &pargs_app,
                                            &pprep_app,
                                            &prof_app,
                                            &pinned_core_app,
                                            &tid_app,
                                            &rid_app,
                                            tool_timeout_ms,
                                            effective_limit,
                                            &app_cancel,
                                            &babort_app,
                                            cct_parts_app.as_ref(),
                                        )
                                        .await;
                                }) as BoxFuture<()>
                            });

                            let e_acq = e_s.clone();
                            let pargs_acq = pargs_s.clone();
                            let nar_acq = Arc::clone(&nar_s);
                            let dtx_acq = dtx_s.clone();
                            let cct_acq = Arc::clone(&cct_s);
                            let cancel_app_q = Box::new(move || {
                                cct_acq(
                                    &e_acq,
                                    "not-executed",
                                    error_content(
                                        "cancelled",
                                        Some("Approved tool call cancelled while queued."),
                                    ),
                                    true,
                                    Some(&pargs_acq),
                                    None,
                                    None,
                                    Some(json!({"code": "cancelled"})),
                                    None,
                                    Some(false),
                                );
                                nar_acq.lock().unwrap().remove(&e_acq.call_ref);
                                let _ = dtx_acq.send(true);
                            });

                            let resumed = st_s.scheduler.resume_approved(
                                &e_s.call_ref,
                                run_approved,
                                Some(cancel_app_q),
                            );
                            if resumed {
                                mon_guard.hand_off();
                            } else if !*drv_s.cancel_rx.borrow() {
                                cct_s(
                                    &e_s,
                                    "failed",
                                    error_content(
                                        "cancelled",
                                        Some("Scheduler closed before approved tool ran."),
                                    ),
                                    true,
                                    Some(&pargs_s),
                                    None,
                                    None,
                                    Some(json!({"code": "cancelled"})),
                                    Some(&iid),
                                    Some(false),
                                );
                            }
                        });
                        mon_sched.track_approval_monitor(&mon_call_ref, mon_handle);
                        return;
                    }
                    ApprovalOutcome::Allow => {
                        if mode != LaneMode::Serial
                            && nar_s.lock().unwrap().remove(&e_s.call_ref)
                        {
                            st_s.notify();
                        }
                        drv_s
                            .run_domain_body(
                                &e_s,
                                &def_s,
                                &pargs_s,
                                &pprep_s,
                                &prof_s,
                                &pinned_core_s,
                                &tid_s,
                                &rid_s,
                                tool_timeout_ms,
                                effective_limit,
                                &call_cancel,
                                &babort_s,
                                cct_parts_s.as_ref(),
                            )
                            .await;
                    }
                }
            }) as BoxFuture<()>
        });

        let e_cq = entry.clone();
        let pargs_cq = prepared_args;
        let nar_cq = Arc::clone(&ctx.non_ack_refs);
        let cct_cq = Arc::clone(&ctx.commit_call_terminal);
        let cancel_queued = Box::new(move || {
            cct_cq(
                &e_cq,
                "not-executed",
                error_content("cancelled", Some("Queued domain tool cancelled.")),
                true,
                Some(&pargs_cq),
                None,
                None,
                Some(json!({"code": "cancelled"})),
                None,
                Some(false),
            );
            nar_cq.lock().unwrap().remove(&e_cq.call_ref);
            let _ = done_tx.send(true);
        });

        ctx.scheduled_batch.push(ScheduledCall {
            call_ref: entry.call_ref,
            mode,
            start: start_fn,
            cancel_queued: Some(cancel_queued),
        });
    }
}
