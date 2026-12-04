//! Phase 8 `CompletionGate`: drains async scheduled tools and active child conversations,
//! enforces `strict` / `collaborative` / `task_board` clean guards, evaluates host settle policies
//! (`settle_presets` / `on_before_settle` + `SettleProbeFn`), and settles or pauses the turn.

use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::definitions::{
    CompletionPolicy, DEFAULT_MAX_SETTLE_BOUNCES, ProfileDefinition, SettleCandidate,
    SettleDecision, SettleProbeFn, SettleProbeOptions, SettleProbeResult, TurnSettleContext,
};
use crate::errors::{Error, Result};
use crate::records::conversation::{
    children_of_in_records, conversation_change, message_change,
};
use crate::records::synthetic::{
    SYNTHETIC_COMPLETION_REMINDER_TOOL, build_settle_feedback_exchange, build_synthetic_exchange,
    build_task_board_clean_reminder_exchange, materialize_synthetic_pair,
};
use crate::records::task_board::load_task_board;
use crate::runtime::collaboration::inbox::has_wakeable_inbox;
use crate::runtime::context::schedule_projection::collect_undelivered_late_settled;
use crate::runtime::scheduler::scheduling_turn::SchedulingTurn;
use crate::runtime::sideband::{SidebandOptions, run_sideband};
use crate::runtime::tools::submit_turn_output::SUBMIT_TURN_OUTPUT_NAME;
use crate::util::time::now;

use super::quotas::resolve_turn_duration_ms;
use super::turn_driver::{ConversationTurnDriver, GateOutcome, SuspendPhaseGuard, wait_true};

impl ConversationTurnDriver {
    async fn run_completion_gate(
        &self,
        turn_id: &str,
        scheduling_enabled: bool,
        sched_turn: &Arc<SchedulingTurn>,
        profile: &ProfileDefinition,
    ) -> Result<&'static str> {
        self.set_phase("CompletionGate");
        if !scheduling_enabled {
            if self.has_external_boundary() {
                return Ok("boundary-preempted");
            }
            return Ok("drained");
        }

        let sess_r = Arc::clone(&self.core);
        let cid_r = self.cid.clone();
        let tid_r = turn_id.to_owned();
        let running_refs_fn = move || -> Vec<String> {
            sess_r
                .with_state(|st| {
                    let mut refs = Vec::new();
                    for (k, v) in st.journal.working_set() {
                        if k.starts_with("call:")
                            && v.is_object()
                            && v["conversationId"].as_str() == Some(cid_r.as_str())
                            && v["turnId"].as_str() == Some(tid_r.as_str())
                            && v["status"].as_str() == Some("running")
                            && let Some(cr) = v["callRef"].as_str()
                        {
                            refs.push(cr.to_owned());
                        }
                    }
                    Ok(refs)
                })
                .unwrap_or_default()
        };

        let sess_f = Arc::clone(&self.core);
        let cid_f = self.cid.clone();
        let tid_f = turn_id.to_owned();
        let has_new_failure_fn = || -> bool {
            let mut found_ref: Option<String> = None;
            let _ = sess_f.with_state(|st| {
                let seen = &self.state.lock().unwrap().seen_failed_call_refs;
                for (k, v) in st.journal.working_set() {
                    if !k.starts_with("call:") || !v.is_object() {
                        continue;
                    }
                    if v["conversationId"].as_str() != Some(cid_f.as_str())
                        || v["turnId"].as_str() != Some(tid_f.as_str())
                    {
                        continue;
                    }
                    let Some(sched) = v.get("schedule").and_then(Value::as_object) else {
                        continue;
                    };
                    if !matches!(
                        sched.get("ack").and_then(Value::as_str),
                        Some("running" | "queued")
                    ) {
                        continue;
                    }
                    if sched.get("delivered").and_then(Value::as_bool) == Some(true) {
                        continue;
                    }
                    if v["status"].as_str() == Some("failed")
                        && let Some(cr) = v["callRef"].as_str()
                        && !seen.contains(cr)
                    {
                        found_ref = Some(cr.to_owned());
                        break;
                    }
                }
                Ok(())
            });
            if let Some(cr) = found_ref {
                self.state.lock().unwrap().seen_failed_call_refs.insert(cr);
                return true;
            }
            false
        };

        let sess_rem = Arc::clone(&self.core);
        let cid_rem = self.cid.clone();
        let prof_rem = profile.clone();
        let qt_rem = self.quota_tracker.clone();
        let get_rem = move || {
            let dur = sess_rem
                .with_state(|st| {
                    let eff = st.effective_limits(&prof_rem);
                    Ok(st
                        .get_conversation(&cid_rem)
                        .map(|c| resolve_turn_duration_ms(&c["activeBinding"], &eff))
                        .unwrap_or(eff.turn_duration_ms))
                })
                .ok()
                .flatten();
            qt_rem.remaining_duration(dur)
        };

        let gate = sched_turn
            .drain_for_completion_gate(
                running_refs_fn,
                has_new_failure_fn,
                get_rem,
                &self.cancel_rx,
                || self.has_external_boundary(),
            )
            .await?;

        // P0-4: Even when all drained tools SUCCEEDED, if ANY late result is undelivered, re-enter BoundaryCommit -> Sampling!
        if gate == "drained" {
            let has_late = self
                .core
                .with_state(|st| {
                    Ok(!collect_undelivered_late_settled(
                        st.journal.working_set(),
                        &self.cid,
                        turn_id,
                    )
                    .is_empty())
                })
                .unwrap_or(false);
            if has_late {
                return Ok("late-results");
            }
        }
        Ok(gate)
    }

    async fn drain_active_children_for_gate(
        self: &Arc<Self>,
        profile: &ProfileDefinition,
    ) -> Result<&'static str> {
        let state_notify = self.core.state_notifier();
        let mut c_rx = self.cancel_rx.clone();
        let mut i_rx = self.interrupt_rx.clone();
        let mut _susp: Option<SuspendPhaseGuard> = None;

        loop {
            let notified = state_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            if *c_rx.borrow() {
                return Ok("cancelled");
            }
            if *i_rx.borrow() {
                return Ok("boundary-preempted");
            }
            {
                let g = self.state.lock().unwrap();
                if !g.steer_queue.is_empty() || !g.interrupt_queue.is_empty() {
                    return Ok("boundary-preempted");
                }
            }

            let (wakeable_inbox, has_active_children, eff_turn_dur_ms) =
                self.core.with_state(|st| {
                    let records = st.journal.working_set();
                    let wakeable = has_wakeable_inbox(records, &self.cid);
                    let active_child = children_of_in_records(records, &self.cid, false)
                        .iter()
                        .any(|c| c["lifecycle"].as_str() == Some("active"))
                        || st
                            .pending_spawn_counts_by_parent
                            .get(&self.cid)
                            .copied()
                            .unwrap_or(0)
                            > 0;
                    let eff = st.effective_limits(profile);
                    let dur = st
                        .get_conversation(&self.cid)
                        .map(|c| resolve_turn_duration_ms(&c["activeBinding"], &eff))
                        .unwrap_or(eff.turn_duration_ms);
                    Ok((wakeable, active_child, dur))
                })?;

            if wakeable_inbox {
                return Ok("boundary-preempted");
            }
            if !has_active_children {
                return Ok("drained");
            }

            if _susp.is_none() {
                _susp = Some(self.enter_suspend_phase());
            }

            let rem_dur = self.quota_tracker.remaining_duration(eff_turn_dur_ms);
            if matches!(rem_dur, Some(d) if d.is_zero()) {
                return Err(Error::new("turn-duration-exceeded", 408));
            }

            tokio::select! {
                _ = &mut notified => {}
                _ = wait_true(&mut c_rx) => return Ok("cancelled"),
                _ = wait_true(&mut i_rx) => return Ok("boundary-preempted"),
                _ = async {
                    match rem_dur {
                        Some(d) => tokio::time::sleep(d).await,
                        None => std::future::pending::<()>().await,
                    }
                } => return Err(Error::new("turn-duration-exceeded", 408)),
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn execute_completion_gate(
        self: &Arc<Self>,
        turn_id: &str,
        request_id: &str,
        scheduling_enabled: bool,
        sched_turn: &Arc<SchedulingTurn>,
        profile: &ProfileDefinition,
        candidate: SettleCandidate,
    ) -> Result<GateOutcome> {
        // 1. Drain scheduled tools & late results
        let gate = self
            .run_completion_gate(turn_id, scheduling_enabled, sched_turn, profile)
            .await?;
        if gate == "cancelled" {
            return Ok(GateOutcome::SettledOrPaused);
        }
        if gate == "boundary-preempted" {
            return Ok(GateOutcome::BoundaryPreempted(candidate));
        }
        if gate != "drained" {
            return Ok(GateOutcome::ContinueSampling);
        }
        if *self.cancel_rx.borrow() {
            return Ok(GateOutcome::SettledOrPaused);
        }
        if self.has_external_boundary() {
            return Ok(GateOutcome::BoundaryPreempted(candidate));
        }

        // 2. Drain direct active child conversations & in-flight spawn reservations (Step ②)
        let child_gate = self.drain_active_children_for_gate(profile).await?;
        if child_gate == "cancelled" {
            return Ok(GateOutcome::SettledOrPaused);
        }
        if child_gate == "boundary-preempted" {
            return Ok(GateOutcome::BoundaryPreempted(candidate));
        }
        self.set_phase("CompletionGate");
        if scheduling_enabled {
            let has_late = self
                .core
                .with_state(|st| {
                    Ok(!collect_undelivered_late_settled(
                        st.journal.working_set(),
                        &self.cid,
                        turn_id,
                    )
                    .is_empty())
                })
                .unwrap_or(false);
            if has_late {
                return Ok(GateOutcome::ContinueSampling);
            }
        }
        if *self.cancel_rx.borrow() {
            return Ok(GateOutcome::SettledOrPaused);
        }
        if self.has_external_boundary() {
            return Ok(GateOutcome::BoundaryPreempted(candidate));
        }

        // 3. Enforce Strict completion mode (plain reply without submit_turn_output)
        if matches!(&candidate, SettleCandidate::Reply { .. })
            && matches!(profile.completion, CompletionPolicy::Strict { .. })
        {
            let committed = self.core.with_state(|st| -> Result<bool> {
                let Some(live_conv) = st.get_conversation(&self.cid) else {
                    return Ok(false);
                };
                if st.is_conv_record_closed_or_closing(&self.cid, &live_conv) {
                    return Ok(false);
                }
                let ex = build_synthetic_exchange(
                    SYNTHETIC_COMPLETION_REMINDER_TOOL,
                    json!({"mode": "strict", "requiredTool": SUBMIT_TURN_OUTPUT_NAME}),
                    json!({
                        "error": {
                            "code": "completion-output-required",
                            "message": format!(
                                "This conversation uses strict completion mode. \
                                 Call `{SUBMIT_TURN_OUTPUT_NAME}` alone in its own tool batch \
                                 with JSON matching the output schema to complete the turn."
                            )
                        }
                    }),
                    true,
                );
                let idx = live_conv["messageCount"].as_u64().unwrap_or(0);
                let (a_msg, t_msg) =
                    materialize_synthetic_pair(&ex, idx, Some(turn_id), Some(request_id));
                let mut upd = live_conv;
                upd["messageCount"] = json!(idx + 2);
                upd["updatedAt"] = json!(now());
                st.commit_changes(&[
                    message_change(&self.cid, a_msg),
                    message_change(&self.cid, t_msg),
                    conversation_change(upd),
                ])?;
                Ok(true)
            })?;
            return Ok(if committed {
                GateOutcome::ContinueSampling
            } else {
                GateOutcome::SettledOrPaused
            });
        }

        // 3. Enforce optional TaskBoard clean-settle guard (`require_clean_on_settle`, max once per board `rev`)
        if profile
            .task_board
            .as_ref()
            .is_some_and(|tb| tb.require_clean_on_settle)
        {
            let reminded = self.core.with_state(|st| -> Result<bool> {
                let Some(board) = load_task_board(st.journal.working_set(), &self.cid) else {
                    return Ok(false);
                };
                let rev = board["rev"].as_u64().unwrap_or(0);
                let in_progress_ids: Vec<String> = board["items"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|item| item["status"].as_str() == Some("in_progress"))
                    .filter_map(|item| item["id"].as_str().map(str::to_owned))
                    .collect();
                if in_progress_ids.is_empty() {
                    return Ok(false);
                }
                {
                    let mut g = self.state.lock().unwrap();
                    if g.clean_board_reminded_rev == Some(rev) {
                        return Ok(false);
                    }
                    g.clean_board_reminded_rev = Some(rev);
                }
                let Some(live_conv) = st.get_conversation(&self.cid) else {
                    return Ok(false);
                };
                if st.is_conv_record_closed_or_closing(&self.cid, &live_conv) {
                    return Ok(false);
                }
                let msg = format!(
                    "Task board still has in_progress item(s) ({}). Update task_board to mark completed/blocked/skipped items before finishing this turn, or finish the remaining work.",
                    in_progress_ids.join(", ")
                );
                let ex = build_task_board_clean_reminder_exchange(rev, &in_progress_ids, &msg);
                let idx = live_conv["messageCount"].as_u64().unwrap_or(0);
                let (a_msg, t_msg) =
                    materialize_synthetic_pair(&ex, idx, Some(turn_id), Some(request_id));
                let mut upd = live_conv;
                upd["messageCount"] = json!(idx + 2);
                upd["updatedAt"] = json!(now());
                st.commit_changes(&[
                    message_change(&self.cid, a_msg),
                    message_change(&self.cid, t_msg),
                    conversation_change(upd),
                ])?;
                Ok(true)
            })?;
            if reminded {
                return Ok(GateOutcome::ContinueSampling);
            }
        }

        // 4. Evaluate optional host settle policy (`settle_presets[activeBinding.settlePreset]` or `on_before_settle`)
        let (conv_snap, eff_turn_dur_ms, task_board_snap) =
            self.core.with_state(|st| -> Result<(Option<Value>, Option<u64>, Option<Value>)> {
                let conv = st
                    .get_conversation(&self.cid)
                    .filter(|c| !st.is_conv_record_closed_or_closing(&self.cid, c));
                let eff = st.effective_limits(profile);
                let dur = conv
                    .as_ref()
                    .map(|c| resolve_turn_duration_ms(&c["activeBinding"], &eff))
                    .unwrap_or(eff.turn_duration_ms);
                let tb = load_task_board(st.journal.working_set(), &self.cid);
                Ok((conv, dur, tb))
            })?;
        let Some(conv_snap) = conv_snap else {
            return Ok(GateOutcome::SettledOrPaused);
        };

        let (policy_fn, effective_preset) = match conv_snap["activeBinding"].get("settlePreset") {
            Some(Value::Null) => (None, None),
            Some(Value::String(p)) => (profile.settle_presets.get(p).cloned(), Some(p.clone())),
            _ => (profile.on_before_settle.clone(), None),
        };

        let mut resolved_output = match &candidate {
            SettleCandidate::Contract { output } => output.clone(),
            SettleCandidate::Reply { text, .. } => json!(text),
        };

        if let Some(pfn) = policy_fn {
            let max_bounces = profile
                .max_settle_bounces
                .unwrap_or(DEFAULT_MAX_SETTLE_BOUNCES);
            let cur_bounce = self.state.lock().unwrap().settle_bounce_count;
            let (settle_cancel_tx, settle_cancel_rx) = watch::channel(false);
            struct SettleCancelGuard(watch::Sender<bool>);
            impl Drop for SettleCancelGuard {
                fn drop(&mut self) {
                    let _ = self.0.send(true);
                }
            }
            let settle_cancel_guard = SettleCancelGuard(settle_cancel_tx);

            let sess_p = Arc::clone(&self.core);
            let cid_p = self.cid.clone();
            let crx_p = settle_cancel_rx.clone();
            let probe_fn: SettleProbeFn = Arc::new(move |p_opts: SettleProbeOptions| {
                let sess_i = Arc::clone(&sess_p);
                let cid_i = cid_p.clone();
                let crx_i = crx_p.clone();
                Box::pin(async move {
                    let has_schema = p_opts.output_schema.is_some();
                    let mut sb = SidebandOptions::new(p_opts.prompt);
                    sb.purpose = "probe".to_owned();
                    sb.model = p_opts.model;
                    sb.effort = p_opts.effort;
                    sb.max_output_tokens = p_opts.max_output_tokens;
                    sb.output_schema = p_opts.output_schema;
                    sb.tools_mode = p_opts.tools_mode;
                    sb.on_complete = None;
                    sb.cancel = Some(crx_i);
                    let res = run_sideband(&sess_i, &cid_i, sb)
                        .await?
                        .ok_or_else(|| Error::new("invalid-sideband", 400))?;
                    let raw_text = res["text"].as_str().unwrap_or_default().to_owned();
                    let output = if has_schema {
                        res.get("output").cloned().unwrap_or(Value::Null)
                    } else {
                        json!(raw_text)
                    };
                    Ok(SettleProbeResult {
                        output,
                        raw_text,
                        snapshot_seq: res["snapshotSeq"].as_u64().unwrap_or(0),
                        request_ref: res["requestRef"].as_str().unwrap_or_default().to_owned(),
                        usage: res.get("usage").filter(|u| u.is_object()).cloned(),
                    })
                })
            });

            let settle_ctx = TurnSettleContext::new(
                self.core.session_id().to_owned(),
                self.cid.clone(),
                conv_snap["parentId"].as_str().map(str::to_owned),
                conv_snap["depth"].as_u64().unwrap_or(0) as u32,
                conv_snap["profileKey"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                turn_id.to_owned(),
                candidate.clone(),
                cur_bounce,
                max_bounces,
                effective_preset.clone(),
                conv_snap
                    .get("metadata")
                    .filter(|v| v.is_object())
                    .cloned(),
                task_board_snap,
                settle_cancel_rx,
                probe_fn,
            );

            let mut c_rx = self.cancel_rx.clone();
            let mut i_rx = self.interrupt_rx.clone();
            if *c_rx.borrow() {
                drop(settle_cancel_guard);
                return Ok(GateOutcome::SettledOrPaused);
            }
            if *i_rx.borrow() || self.has_external_boundary() {
                drop(settle_cancel_guard);
                return Ok(GateOutcome::BoundaryPreempted(candidate));
            }
            let rem_dur = self.quota_tracker.remaining_duration(eff_turn_dur_ms);
            if matches!(rem_dur, Some(d) if d.is_zero()) {
                drop(settle_cancel_guard);
                return Err(Error::new("turn-duration-exceeded", 408));
            }

            let policy_outcome: std::result::Result<Result<SettleDecision>, &'static str> =
                tokio::select! {
                    res = pfn(settle_ctx) => Ok(res),
                    _ = wait_true(&mut c_rx) => Err("cancelled"),
                    _ = wait_true(&mut i_rx) => Err("interrupted"),
                    _ = async {
                        match rem_dur {
                            Some(d) => tokio::time::sleep(d).await,
                            None => std::future::pending::<()>().await,
                        }
                    } => Err("timeout"),
                };
            // [P1-3]: Immediately fire settle cancellation on return/timeout/interrupt/error so any in-flight `ctx.probe()` aborts!
            drop(settle_cancel_guard);

            let decision = match policy_outcome {
                Ok(Ok(d)) => d,
                Ok(Err(err)) => {
                    if *self.cancel_rx.borrow() {
                        return Ok(GateOutcome::SettledOrPaused);
                    }
                    if self.has_external_boundary() {
                        return Ok(GateOutcome::BoundaryPreempted(candidate));
                    }
                    return Err(err);
                }
                Err("cancelled") => return Ok(GateOutcome::SettledOrPaused),
                Err("interrupted") => return Ok(GateOutcome::BoundaryPreempted(candidate)),
                Err(_) => return Err(Error::new("turn-duration-exceeded", 408)),
            };

            if *self.cancel_rx.borrow() {
                return Ok(GateOutcome::SettledOrPaused);
            }
            if self.has_external_boundary() {
                return Ok(GateOutcome::BoundaryPreempted(candidate));
            }

            match decision {
                SettleDecision::Continue { feedback, source } => {
                    let fb = feedback.trim();
                    if fb.is_empty() {
                        return Err(Error::new("invalid-settle-decision", 500)
                            .with_details(json!({"reason": "missing-feedback"})));
                    }
                    if cur_bounce < max_bounces {
                        let next_bounce = {
                            let mut g = self.state.lock().unwrap();
                            g.settle_bounce_count += 1;
                            g.settle_bounce_count
                        };
                        let src = source
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty());
                        let committed = self.core.with_state(|st| -> Result<bool> {
                            let Some(live_conv) = st.get_conversation(&self.cid) else {
                                return Ok(false);
                            };
                            if st.is_conv_record_closed_or_closing(&self.cid, &live_conv) {
                                return Ok(false);
                            }
                            let ex = build_settle_feedback_exchange(
                                fb,
                                next_bounce,
                                max_bounces,
                                src,
                                effective_preset.as_deref(),
                            );
                            let idx = live_conv["messageCount"].as_u64().unwrap_or(0);
                            let (a_msg, t_msg) = materialize_synthetic_pair(
                                &ex,
                                idx,
                                Some(turn_id),
                                Some(request_id),
                            );
                            let mut upd = live_conv;
                            upd["messageCount"] = json!(idx + 2);
                            upd["updatedAt"] = json!(now());
                            st.commit_changes(&[
                                message_change(&self.cid, a_msg),
                                message_change(&self.cid, t_msg),
                                conversation_change(upd),
                            ])?;
                            Ok(true)
                        })?;
                        return Ok(if committed {
                            GateOutcome::ContinueSampling
                        } else {
                            GateOutcome::SettledOrPaused
                        });
                    }
                }
                SettleDecision::Pause { reason } => {
                    let pause_note = reason
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned);
                    let committed = self.core.with_state(|st| -> Result<bool> {
                        let Some(live_conv) = st.get_conversation(&self.cid) else {
                            return Ok(false);
                        };
                        if st.is_conv_record_closed_or_closing(&self.cid, &live_conv) {
                            return Ok(false);
                        }
                        let mut upd = live_conv;
                        upd["lifecycle"] = json!("paused");
                        upd["pauseReason"] = json!("host_pause");
                        if let Some(note) = pause_note {
                            upd["pauseNote"] = json!(note);
                        } else if let Some(obj) = upd.as_object_mut() {
                            obj.remove("pauseNote");
                        }
                        upd["updatedAt"] = json!(now());
                        st.commit_changes(&[conversation_change(upd)])?;
                        Ok(true)
                    })?;
                    if committed {
                        self.set_phase("Paused");
                        self.core.notify_state_change();
                    }
                    return Ok(GateOutcome::SettledOrPaused);
                }
                SettleDecision::Settle { normalized_output } => {
                    if let Some(norm) = normalized_output {
                        resolved_output = norm;
                    }
                }
            }
        }

        // 5. Commit terminal turn output + retention lifecycle transition atomically!
        let output_kind = match &candidate {
            SettleCandidate::Contract { .. } => "contract",
            SettleCandidate::Reply { .. } => {
                if resolved_output.is_string() {
                    "reply"
                } else {
                    "contract"
                }
            }
        };
        let response_ref_opt = match &candidate {
            SettleCandidate::Reply {
                text, response_ref, ..
            } if resolved_output.as_str() == Some(text.as_str()) => Some(response_ref.as_str()),
            _ => None,
        };
        self.complete_turn(
            turn_id,
            request_id,
            resolved_output,
            output_kind,
            response_ref_opt,
        )?;
        Ok(GateOutcome::SettledOrPaused)
    }

}
