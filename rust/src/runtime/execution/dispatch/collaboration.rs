//! Cross-conversation collaboration tool admission (`conversation_observe`, `conversation_spawn`,
//! `conversation_delegate`, `conversation_send`, `conversation_cancel`, `conversation_close`,
//! `conversation_configure`, `conversation_ask`) with unified `DependencyWaitGraph` checks.

use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::definitions::{BoxFuture, ProfileDefinition};
use crate::errors::{Error, Result};
use crate::llm::transport_diagnostics::public_diagnostics;
use crate::records::delegation::load_unseen_settled_delegations_for_turn;
use crate::runtime::collaboration::ask::{parse_ask_arguments, run_conversation_ask};
use crate::runtime::collaboration::cancel::{
    parse_cancel_arguments, parse_close_arguments, parse_configure_arguments,
};
use crate::runtime::collaboration::delegate::parse_delegate_arguments;
use crate::runtime::collaboration::inbox::has_wakeable_inbox;
use crate::runtime::collaboration::observe::{
    parse_observe_arguments, run_conversation_observe,
};
use crate::runtime::collaboration::send::{
    parse_send_arguments, prepare_conversation_send_locked,
};
use crate::runtime::collaboration::spawn::parse_spawn_arguments;
use crate::runtime::scheduler::turn_scheduler::{LaneMode, ScheduledCall};
use crate::runtime::tools::records::{bounded_error_receipt_and_record, error_content};

use super::BatchDispatchCtx;
use crate::runtime::execution::turn_driver::{
    BatchEntry, CallDoneGuard, ConversationTurnDriver,
};

fn compute_caller_can_spawn(drv: &ConversationTurnDriver, profile: &ProfileDefinition) -> bool {
    let Some(ref deleg) = profile.delegation else {
        return false;
    };
    if deleg.max_active_children == 0 || deleg.allowed_profiles.is_empty() {
        return false;
    }
    let rem_depth = drv
        .core
        .with_state(|st| {
            Ok(st
                .get_conversation(&drv.cid)
                .and_then(|c| c["remainingDepth"].as_u64())
                .unwrap_or(0))
        })
        .unwrap_or(0);
    rem_depth > 0
}

fn collaboration_error_receipt_and_record(
    err: &Error,
    tool_name: &str,
    caller_can_spawn: bool,
) -> (String, Value) {
    let safe_details = if err.is_model_error {
        public_diagnostics(&err.code, err.details.as_ref())
    } else {
        err.details.clone()
    };
    let msg: String = match err.code.as_str() {
        "target-closed" if matches!(tool_name, "conversation_send" | "conversation_delegate") => {
            let target_id = safe_details
                .as_ref()
                .and_then(|d| d.get("conversationId"))
                .and_then(Value::as_str)
                .unwrap_or("target");
            let is_ephemeral = safe_details
                .as_ref()
                .and_then(|d| d.get("retention"))
                .and_then(Value::as_str)
                == Some("ephemeral");
            match (is_ephemeral, caller_can_spawn) {
                (true, true) => format!(
                    "Conversation '{target_id}' used ephemeral retention and permanently closed; use conversation_ask for read-only questions or conversation_spawn (with retention=\"persistent\" for follow-ups) for new work."
                ),
                (true, false) => format!(
                    "Conversation '{target_id}' used ephemeral retention and permanently closed; use conversation_ask for read-only questions against its closed context."
                ),
                (false, true) => format!(
                    "Conversation '{target_id}' is permanently closed; use conversation_ask for read-only questions or conversation_spawn for new work."
                ),
                (false, false) => format!(
                    "Conversation '{target_id}' is permanently closed; use conversation_ask for read-only questions against its closed context."
                ),
            }
        }
        "max-active-children" if tool_name == "conversation_spawn" => {
            "Active child limit reached; call conversation_close on finished persistent children to free slots.".to_owned()
        }
        _ => safe_details
            .as_ref()
            .and_then(|d| d.get("message").and_then(Value::as_str))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| err.to_string()),
    };
    bounded_error_receipt_and_record(&err.code, Some(&msg), safe_details.as_ref())
}

impl ConversationTurnDriver {
    pub(super) fn admit_collaboration_call(
        self: &Arc<Self>,
        ctx: &mut BatchDispatchCtx,
        entry: BatchEntry,
        raw_parsed: Value,
    ) {
        if entry.name == "conversation_observe" {
            let obs_args = match parse_observe_arguments(&raw_parsed) {
                Ok(a) => a,
                Err(_) => {
                    ctx.fail_immediately(
                        &entry,
                        "invalid-arguments",
                        "Invalid conversation_observe arguments.",
                    );
                    return;
                }
            };
            let is_wait = obs_args["wait"].as_bool() == Some(true);
            if !is_wait {
                ctx.non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
                let (done_tx, done_rx) = watch::channel(false);
                ctx.all_done_rxs.push(done_rx);

                let e_s = entry.clone();
                let oa_s = obs_args.clone();
                let nar_s = Arc::clone(&ctx.non_ack_refs);
                let dtx_s = done_tx.clone();
                let cct_s = Arc::clone(&ctx.commit_call_terminal);
                let drv_s = Arc::clone(self);

                let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
                    Box::pin(async move {
                        let _guard =
                            CallDoneGuard::new(e_s.call_ref.clone(), nar_s, dtx_s);
                        let wake = drv_s.core.state_notifier();
                        let res = run_conversation_observe(
                            &oa_s,
                            &drv_s.cid,
                            &call_cancel,
                            |req| drv_s.host.resolve_observe_targets(&drv_s.cid, req),
                            |tid| drv_s.host.snapshot_observe_item(&drv_s.cid, tid),
                            |i| {
                                drv_s
                                    .core
                                    .with_state(|st| {
                                        Ok(has_wakeable_inbox(st.journal.working_set(), i))
                                    })
                                    .unwrap_or(false)
                            },
                            || drv_s.has_interruptive_boundary(),
                            |_| false,
                            wake,
                            None,
                        )
                        .await;
                        if *drv_s.cancel_rx.borrow() {
                            return;
                        }
                        match res {
                            Ok(v) => cct_s(
                                &e_s,
                                "succeeded",
                                v.to_string(),
                                false,
                                Some(&oa_s),
                                Some(json!({"value": v})),
                                None,
                                None,
                                None,
                                Some(true),
                            ),
                            Err(err) => {
                                let (rc, err_rec) = collaboration_error_receipt_and_record(
                                    &err,
                                    &e_s.name,
                                    false,
                                );
                                cct_s(
                                    &e_s,
                                    "failed",
                                    rc,
                                    true,
                                    Some(&oa_s),
                                    None,
                                    None,
                                    Some(err_rec),
                                    None,
                                    Some(true),
                                );
                            }
                        }
                    }) as BoxFuture<()>
                });

                let e_cq = entry.clone();
                let oa_cq = obs_args;
                let nar_cq = Arc::clone(&ctx.non_ack_refs);
                let cct_cq = Arc::clone(&ctx.commit_call_terminal);
                let cancel_queued = Box::new(move || {
                    cct_cq(
                        &e_cq,
                        "not-executed",
                        error_content("cancelled", Some("Queued observe cancelled.")),
                        true,
                        Some(&oa_cq),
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
                    mode: LaneMode::Control,
                    start: start_fn,
                    cancel_queued: Some(cancel_queued),
                });
                return;
            }

            // Lane 2 (`SuspendWait`): synchronous WaitGraph check at BatchAdmit!
            let explicit_ids: Option<Vec<String>> = obs_args
                .get("conversationIds")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect()
                });
            let target_ids = self
                .host
                .resolve_observe_targets(&self.cid, explicit_ids.as_deref());
            let mut missing = None;
            for tid in &target_ids {
                if self.host.snapshot_observe_item(&self.cid, tid).is_none() {
                    missing = Some(tid.clone());
                    break;
                }
            }
            if let Some(m) = missing {
                ctx.fail_immediately(
                    &entry,
                    "conversation-not-found",
                    &format!("Unknown target conversation '{m}' for observe."),
                );
                return;
            }
            let pre_lease = if !target_ids.is_empty() {
                match self
                    .host
                    .wait_graph()
                    .acquire_observe(&self.cid, &target_ids)
                {
                    Ok(lease) => Some(lease),
                    Err(err) => {
                        ctx.fail_immediately(
                            &entry,
                            &err.code,
                            "Cyclic cross-conversation wait detected (deadlock-detected).",
                        );
                        return;
                    }
                }
            } else {
                None
            };

            ctx.non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
            let (done_tx, done_rx) = watch::channel(false);
            ctx.all_done_rxs.push(done_rx);

            let e_s = entry.clone();
            let oa_s = obs_args.clone();
            let tids_s = target_ids;
            let nar_s = Arc::clone(&ctx.non_ack_refs);
            let dtx_s = done_tx.clone();
            let cct_s = Arc::clone(&ctx.commit_call_terminal);
            let drv_s = Arc::clone(self);
            let tid_obs = ctx.turn_id.clone();
            let shared_lease = Arc::new(Mutex::new(pre_lease));
            let lease_start = Arc::clone(&shared_lease);

            let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
                Box::pin(async move {
                    let _guard = CallDoneGuard::new(e_s.call_ref.clone(), nar_s, dtx_s);
                    let _susp = drv_s.enter_suspend_phase();
                    let lease = lease_start.lock().unwrap().take();
                    let wake = drv_s.core.state_notifier();
                    let res = run_conversation_observe(
                        &oa_s,
                        &drv_s.cid,
                        &call_cancel,
                        |_| tids_s.clone(),
                        |tid| drv_s.host.snapshot_observe_item(&drv_s.cid, tid),
                        |i| {
                            drv_s
                                .core
                                .with_state(|st| {
                                    Ok(has_wakeable_inbox(st.journal.working_set(), i))
                                })
                                .unwrap_or(false)
                        },
                        || drv_s.has_interruptive_boundary(),
                        |targets| {
                            drv_s
                                .core
                                .with_state(|st| {
                                    let unseen = load_unseen_settled_delegations_for_turn(
                                        st.journal.working_set(),
                                        &drv_s.cid,
                                        &tid_obs,
                                    );
                                    Ok(unseen.iter().any(|d| {
                                        d["targetConversationId"]
                                            .as_str()
                                            .is_some_and(|tc| targets.iter().any(|t| t == tc))
                                    }))
                                })
                                .unwrap_or(false)
                        },
                        wake,
                        lease,
                    )
                    .await;
                    if *drv_s.cancel_rx.borrow() {
                        return;
                    }
                    match res {
                        Ok(v) => cct_s(
                            &e_s,
                            "succeeded",
                            v.to_string(),
                            false,
                            Some(&oa_s),
                            Some(json!({"value": v})),
                            None,
                            None,
                            None,
                            Some(true),
                        ),
                        Err(err) => {
                            let (rc, err_rec) =
                                collaboration_error_receipt_and_record(&err, &e_s.name, false);
                            cct_s(
                                &e_s,
                                "failed",
                                rc,
                                true,
                                Some(&oa_s),
                                None,
                                None,
                                Some(err_rec),
                                None,
                                Some(true),
                            );
                        }
                    }
                }) as BoxFuture<()>
            });

            let e_cq = entry.clone();
            let oa_cq = obs_args;
            let nar_cq = Arc::clone(&ctx.non_ack_refs);
            let cct_cq = Arc::clone(&ctx.commit_call_terminal);
            let lease_cq = shared_lease;
            let cancel_queued = Box::new(move || {
                drop(lease_cq.lock().unwrap().take());
                cct_cq(
                    &e_cq,
                    "not-executed",
                    error_content("cancelled", Some("Queued observe wait cancelled.")),
                    true,
                    Some(&oa_cq),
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
                mode: LaneMode::Suspend,
                start: start_fn,
                cancel_queued: Some(cancel_queued),
            });
            return;
        }

        // spawn / send / cancel / close (Lane 1 control) & ask (Lane 3 parallel + WaitGraph!)
        let is_ask = entry.name == "conversation_ask";
        let mut parsed_ask: Option<Value> = None;
        let mut pre_ask_lease = None;
        if is_ask {
            let pa = match parse_ask_arguments(&raw_parsed) {
                Ok(a) => a,
                Err(_) => {
                    ctx.fail_immediately(
                        &entry,
                        "invalid-arguments",
                        "Invalid conversation_ask arguments.",
                    );
                    return;
                }
            };
            let target_id = pa["targetId"].as_str().unwrap_or_default().to_owned();
            if target_id == self.cid {
                ctx.fail_immediately(
                    &entry,
                    "self-target-forbidden",
                    "A conversation cannot ask itself.",
                );
                return;
            }
            match self
                .host
                .wait_graph()
                .acquire_ask(&self.cid, &[target_id])
            {
                Ok(l) => pre_ask_lease = Some(l),
                Err(err) => {
                    ctx.fail_immediately(
                        &entry,
                        &err.code,
                        "Cyclic cross-conversation ask/wait detected (deadlock-detected).",
                    );
                    return;
                }
            }
            parsed_ask = Some(pa);
        } else {
            ctx.non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
        }

        let (done_tx, done_rx) = watch::channel(false);
        ctx.all_done_rxs.push(done_rx);

        let e_s = entry.clone();
        let rp_s = raw_parsed.clone();
        let pask_s = parsed_ask;
        let shared_ask_lease = Arc::new(Mutex::new(pre_ask_lease));
        let lease_s = Arc::clone(&shared_ask_lease);
        let nar_s = Arc::clone(&ctx.non_ack_refs);
        let dtx_s = done_tx.clone();
        let cct_s = Arc::clone(&ctx.commit_call_terminal);
        let drv_s = Arc::clone(self);
        let prof_s = ctx.profile.clone();
        let babort_s = ctx.batch_abort_rx.clone();
        let tid_s = ctx.turn_id.clone();

        let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
            Box::pin(async move {
                let _guard = CallDoneGuard::new(e_s.call_ref.clone(), nar_s, dtx_s);
                let _lease = lease_s.lock().unwrap().take();
                if *call_cancel.borrow() || *babort_s.borrow() || *drv_s.cancel_rx.borrow() {
                    if !*drv_s.cancel_rx.borrow() {
                        cct_s(
                            &e_s,
                            "not-executed",
                            error_content("cancelled", Some("Cancelled before execution.")),
                            true,
                            Some(&rp_s),
                            None,
                            None,
                            Some(json!({"code": "cancelled"})),
                            None,
                            Some(false),
                        );
                    }
                    return;
                }
                let res: Result<Value> = match e_s.name.as_str() {
                    "conversation_spawn" => match parse_spawn_arguments(&rp_s) {
                        Ok(pa) => {
                            drv_s
                                .host
                                .spawn_child(
                                    drv_s.cid.clone(),
                                    tid_s.clone(),
                                    e_s.call_ref.clone(),
                                    pa,
                                    call_cancel.clone(),
                                    babort_s.clone(),
                                )
                                .await
                        }
                        Err(e) => Err(e),
                    },
                    "conversation_delegate" => match parse_delegate_arguments(&rp_s) {
                        Ok(pa) => {
                            drv_s
                                .host
                                .delegate_conversation(
                                    drv_s.cid.clone(),
                                    tid_s.clone(),
                                    e_s.call_ref.clone(),
                                    pa,
                                )
                                .await
                        }
                        Err(e) => Err(e),
                    },
                    "conversation_send" => match parse_send_arguments(&rp_s) {
                        Ok(pa) => {
                            let r = drv_s.core.with_state(|st| {
                                if st.is_conversation_closed_or_closing(&drv_s.cid) {
                                    return Err(Error::new("cancelled", 499));
                                }
                                let target_closing = pa["targetId"]
                                    .as_str()
                                    .is_some_and(|tid| st.is_conversation_closing(tid));
                                let (inbox_ch, tid, msg_id, wake_mode) =
                                    prepare_conversation_send_locked(
                                        &pa,
                                        &drv_s.cid,
                                        &e_s.call_ref,
                                        &st.journal,
                                        target_closing,
                                    )?;
                                st.commit_changes(&[inbox_ch])?;
                                let woke = drv_s.host.wake_peer_locked(st, &tid, &wake_mode);
                                Ok(json!({
                                    "targetId": tid,
                                    "messageId": msg_id,
                                    "status": "queued",
                                    "woke": woke,
                                }))
                            });
                            if r.is_ok() {
                                // P1-7: Always notify state listeners so observe(wait=True) wakes even with autoWake=False!
                                drv_s.core.notify_state_change();
                            }
                            r
                        }
                        Err(e) => Err(e),
                    },
                    "conversation_cancel" => match parse_cancel_arguments(&rp_s) {
                        Ok(pa) => {
                            let tid = pa["targetId"].as_str().unwrap_or_default().to_owned();
                            drv_s
                                .host
                                .cancel_conversation(Some(drv_s.cid.clone()), tid, true, None)
                                .await
                        }
                        Err(e) => Err(e),
                    },
                    "conversation_close" => match parse_close_arguments(&rp_s) {
                        Ok(pa) => {
                            let tid = pa["targetId"].as_str().unwrap_or_default().to_owned();
                            drv_s
                                .host
                                .close_conversation(drv_s.cid.clone(), tid)
                                .await
                        }
                        Err(e) => Err(e),
                    },
                    "conversation_configure" => match parse_configure_arguments(&rp_s) {
                        Ok((tid, patch)) => {
                            drv_s
                                .host
                                .configure_conversation(drv_s.cid.clone(), tid, patch)
                                .await
                        }
                        Err(e) => Err(e),
                    },
                    "conversation_ask" => {
                        let pa = pask_s.unwrap_or(Value::Null);
                        run_conversation_ask(
                            &drv_s.core,
                            &drv_s.cid,
                            &pa,
                            Some(call_cancel.clone()),
                        )
                        .await
                    }
                    other => Err(Error::new("unknown-tool", 400).with_details(json!({
                        "tool": other,
                    }))),
                };
                if *drv_s.cancel_rx.borrow() {
                    return;
                }
                match res {
                    Ok(v) => cct_s(
                        &e_s,
                        "succeeded",
                        v.to_string(),
                        false,
                        Some(&rp_s),
                        Some(json!({"value": v})),
                        None,
                        None,
                        None,
                        Some(true),
                    ),
                    Err(err) => {
                        let can_spawn_now = compute_caller_can_spawn(&drv_s, &prof_s);
                        let (rc, err_rec) = collaboration_error_receipt_and_record(
                            &err,
                            &e_s.name,
                            can_spawn_now,
                        );
                        cct_s(
                            &e_s,
                            "failed",
                            rc,
                            true,
                            Some(&rp_s),
                            None,
                            None,
                            Some(err_rec),
                            None,
                            Some(true),
                        );
                    }
                }
            }) as BoxFuture<()>
        });

        let e_cq = entry.clone();
        let rp_cq = raw_parsed;
        let nar_cq = Arc::clone(&ctx.non_ack_refs);
        let cct_cq = Arc::clone(&ctx.commit_call_terminal);
        let lease_cq = shared_ask_lease;
        let cancel_queued = Box::new(move || {
            drop(lease_cq.lock().unwrap().take());
            cct_cq(
                &e_cq,
                "not-executed",
                error_content("cancelled", Some("Queued conversation tool cancelled.")),
                true,
                Some(&rp_cq),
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
            mode: if is_ask {
                LaneMode::Parallel
            } else {
                LaneMode::Control
            },
            start: start_fn,
            cancel_queued: Some(cancel_queued),
        });
    }
}
