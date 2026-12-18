//! Phases 4–7: `BatchAdmit`, 3-point atomic pre-dispatch `toolFingerprint` re-check,
//! Lane 5 `submit_turn_output`, Coalescing/Wait, and `PairReceipts`.

mod builtins;
mod collaboration;
mod domain_admit;
mod domain_exec;

use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::definitions::{
    BoxFuture, DEFAULT_TOOL_GROUP, ProfileDefinition, ProfileLimits,
    TurnValidationContext, tool_fingerprint,
};
use crate::errors::Result;
use crate::records::conversation::{
    conversation_change, load_compaction_view, message_change,
};
use crate::runtime::context::schedule_projection::collect_undelivered_late_settled;
use crate::runtime::context::selection::resolve_conversation_tool_output_limit;
use crate::runtime::interaction::ASK_USER_TOOL_NAME;
use crate::runtime::scheduler::scheduling_turn::SchedulingTurn;
use crate::runtime::scheduler::turn_scheduler::{LaneMode, ScheduledCall};
use crate::runtime::tools::arguments::reference_prepared;
use crate::runtime::tools::records::{call_change, error_content};
use crate::runtime::tools::registry::evaluate_conversation_tools;
use crate::runtime::tools::submit_turn_output::{SUBMIT_TURN_OUTPUT_NAME, evaluate_turn_output};
use crate::surface::{EffectiveSurface, HostSurfaceSnapshot};
use crate::util::time::now;

use super::quotas::resolve_turn_duration_ms;
use super::turn_driver::{
    BatchEntry, CallDoneGuard, ConversationTurnDriver, DispatchCheckResult, TerminalReceipt,
    await_all_done,
};

pub(super) type CommitCallTerminalWithPartsFn = Arc<
    dyn Fn(
            &BatchEntry,
            &str,
            String,
            Option<Vec<Value>>,
            bool,
            Option<&Value>,
            Option<Value>,
            Option<Value>,
            Option<Value>,
            Option<&str>,
            Option<bool>,
        ) + Send
        + Sync,
>;

pub(super) type CommitCallTerminalFn = Arc<
    dyn Fn(
            &BatchEntry,
            &str,
            String,
            bool,
            Option<&Value>,
            Option<Value>,
            Option<Value>,
            Option<Value>,
            Option<&str>,
            Option<bool>,
        ) + Send
        + Sync,
>;

pub(super) struct BatchDispatchCtx {
    pub turn_id: String,
    pub request_id: String,
    pub response_ref: String,
    pub sched_turn: Arc<SchedulingTurn>,
    pub scheduling_enabled: bool,
    pub profile: ProfileDefinition,
    pub pinned_core: Arc<HostSurfaceSnapshot>,
    pub limits: ProfileLimits,
    pub batch_size: usize,
    pub recall_batch_count: usize,
    pub remaining_input_tokens: i64,
    pub effective_limit: usize,
    pub serial_set: HashSet<String>,
    pub batch_abort_rx: watch::Receiver<bool>,
    pub non_ack_refs: Arc<Mutex<HashSet<String>>>,
    pub all_done_rxs: Vec<watch::Receiver<bool>>,
    pub scheduled_batch: Vec<ScheduledCall>,
    pub commit_call_terminal_with_parts: CommitCallTerminalWithPartsFn,
    pub commit_call_terminal: CommitCallTerminalFn,
}

impl BatchDispatchCtx {
    pub(super) fn fail_immediately(&self, entry: &BatchEntry, code: &str, msg: &str) {
        (self.commit_call_terminal)(
            entry,
            "failed",
            error_content(code, Some(msg)),
            true,
            None,
            None,
            None,
            Some(json!({"code": code, "message": msg})),
            None,
            Some(false),
        );
    }
}

impl ConversationTurnDriver {
    pub(in crate::runtime::execution) fn check_tool_dispatch_allowed_locked(
        &self,
        st: &crate::runtime::host::SessionState,
        pinned_core: &Arc<HostSurfaceSnapshot>,
        tool_name: &str,
        expected_fingerprint: Option<&str>,
    ) -> DispatchCheckResult {
        let Some(conv) = st.get_conversation(&self.cid) else {
            return DispatchCheckResult::Disabled;
        };
        let live_surface = self.core.surface_snapshot();
        let eff = EffectiveSurface::pinned(Arc::clone(pinned_core), live_surface);
        let pk = conv["profileKey"].as_str().unwrap_or_default();
        let Some(profile) = eff.profiles().get(pk) else {
            return DispatchCheckResult::Disabled;
        };
        let sess_ov = st.session_overrides();
        let has_comp = load_compaction_view(st.journal.working_set(), &self.cid).is_some();
        let has_bg = self
            .core
            .background_tasks()
            .has_active_for_conversation(&self.cid);
        let assembled = evaluate_conversation_tools(
            &eff,
            profile,
            &conv,
            &sess_ov,
            &st.memory_overrides,
            &st.journal,
            has_comp,
            has_bg,
        );
        let Some(curr_def) = assembled.active_domain_by_name.get(tool_name) else {
            return DispatchCheckResult::Disabled;
        };
        let curr_fp = tool_fingerprint(curr_def);
        if let Some(exp_fp) = expected_fingerprint
            && !exp_fp.is_empty()
            && curr_fp != exp_fp
        {
            return DispatchCheckResult::Changed;
        }
        // For core tools (`group == "default"`), if `live_surface` holds a refreshed closure with
        // an IDENTICAL `tool_fingerprint`, adopt the live closure so `retired` drains cleanly while
        // preserving the turn's pinned core schema/policy!
        let chosen_def = if curr_def.effective_group() == DEFAULT_TOOL_GROUP
            && let Some(live_core_def) = eff.dynamic.core_tools.get(tool_name)
            && tool_fingerprint(live_core_def) == curr_fp
        {
            live_core_def.clone()
        } else {
            curr_def.clone()
        };
        DispatchCheckResult::Allowed(chosen_def)
    }


    #[allow(clippy::too_many_arguments)]
    pub(super) async fn execute_tool_batch(
        self: &Arc<Self>,
        turn_id: &str,
        request_id: &str,
        response_ref: &str,
        batch_entries: Vec<BatchEntry>,
        remaining_input_tokens: i64,
        scheduling_enabled: bool,
        profile: &ProfileDefinition,
        sched_turn: &Arc<SchedulingTurn>,
        pinned_core: &Arc<HostSurfaceSnapshot>,
    ) -> Result<()> {
        self.set_phase("BatchAdmit");
        let (batch_abort_tx, batch_abort_rx) = watch::channel(false);
        self.state.lock().unwrap().batch_abort_tx = Some(batch_abort_tx);

        let batch_terminal: Arc<Mutex<HashMap<String, TerminalReceipt>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let non_ack_refs: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
        let serial_set: HashSet<String> = profile
            .tool_scheduling
            .as_ref()
            .map(|s| s.serial_tools.iter().cloned().collect())
            .unwrap_or_default();
        let batch_size = batch_entries.len().max(1);
        let recall_batch_count = batch_entries
            .iter()
            .filter(|e| e.name == "recall_context")
            .count()
            .max(1);
        let (limits, effective_limit) = self.core.with_state(|st| {
            let lim = st.effective_limits(profile);
            let conv = st.get_conversation(&self.cid);
            let eff_lim = resolve_conversation_tool_output_limit(
                pinned_core,
                self.core.binding_fallback(),
                self.core.session_id(),
                profile,
                conv.as_ref(),
                batch_size,
            );
            Ok((lim, eff_lim))
        })?;

        let commit_call_terminal_with_parts = {
            let sess = Arc::clone(&self.core);
            let cid = self.cid.clone();
            let tid = turn_id.to_owned();
            let rid = request_id.to_owned();
            let rref = response_ref.to_owned();
            let bt = Arc::clone(&batch_terminal);
            let st_ref = Arc::clone(sched_turn);
            Arc::new(
                move |entry: &BatchEntry,
                      status: &str,
                      content: String,
                      receipt_parts: Option<Vec<Value>>,
                      is_error: bool,
                      prepared: Option<&Value>,
                      evidence: Option<Value>,
                      continuation: Option<Value>,
                      error: Option<Value>,
                      interaction_id: Option<&str>,
                      dispatch_started: Option<bool>| {
                    let _ = sess.with_state(|st| -> Result<()> {
                        if st.is_conversation_closed_or_closing(&cid) {
                            return Ok(());
                        }
                        let existing = st
                            .journal
                            .get_record(&format!("call:{}", entry.call_ref))?
                            .filter(|v| v.is_object());
                        let order = if scheduling_enabled {
                            Some(st.journal.next_schedule_terminal_order(&tid))
                        } else {
                            None
                        };
                        let prep_val = if let Some(p) = prepared {
                            reference_prepared(p, sess.artifacts_dir())
                        } else {
                            existing
                                .as_ref()
                                .and_then(|e| e.get("prepared").cloned())
                                .unwrap_or(Value::Null)
                        };
                        let disp = dispatch_started.unwrap_or_else(|| {
                            existing
                                .as_ref()
                                .and_then(|e| e["dispatchStarted"].as_bool())
                                .unwrap_or(false)
                        });
                        let created = existing
                            .as_ref()
                            .and_then(|e| e["createdAt"].as_str().map(str::to_owned))
                            .unwrap_or_else(now);
                        let replay = existing
                            .as_ref()
                            .and_then(|e| e["replay"].as_str())
                            .unwrap_or(entry.replay);
                        let mut next_rec = json!({
                            "callRef": entry.call_ref,
                            "callId": entry.call_id,
                            "conversationId": cid,
                            "name": entry.name,
                            "rawArguments": entry.persisted_raw_arguments,
                            "prepared": prep_val,
                            "status": status,
                            "dispatchStarted": disp,
                            "replay": replay,
                            "turnId": tid,
                            "requestId": rid,
                            "receiptContent": content,
                            "receiptIsError": is_error,
                            "createdAt": created,
                            "finishedAt": now(),
                        });
                        if let Some(fp) = entry.tool_fingerprint.as_deref().or_else(|| {
                            existing
                                .as_ref()
                                .and_then(|e| e["toolFingerprint"].as_str())
                        }) {
                            next_rec["toolFingerprint"] = json!(fp);
                        }
                        if let Some(ref rp) = receipt_parts
                            && !is_error
                        {
                            next_rec["receiptParts"] = Value::Array(rp.clone());
                        }
                        if entry.is_oversized {
                            next_rec["argumentsOversized"] = json!(true);
                            next_rec["argumentsBytes"] = json!(entry.raw_arguments.len());
                        }
                        if let Some(ev) = evidence {
                            next_rec["evidence"] = ev;
                        }
                        if let Some(cont) = continuation {
                            next_rec["continuation"] = cont;
                        }
                        if let Some(err) = error {
                            next_rec["error"] = err;
                        }
                        let eff_inter = interaction_id.map(str::to_owned).or_else(|| {
                            existing
                                .as_ref()
                                .and_then(|e| e["interactionId"].as_str().map(str::to_owned))
                        });
                        if let Some(iid) = eff_inter {
                            next_rec["interactionId"] = json!(iid);
                        }
                        let is_non_ack_system = entry
                            .def
                            .as_ref()
                            .is_some_and(|d| d.system.is_some() && entry.name != "conversation_ask");
                        if scheduling_enabled {
                            if !is_non_ack_system {
                                let mut prev_sched = existing
                                    .as_ref()
                                    .and_then(|e| e.get("schedule").cloned())
                                    .filter(|v| v.is_object())
                                    .unwrap_or_else(|| {
                                        json!({"batchRef": rref, "callId": entry.call_id})
                                    });
                                // v0.15.0: Never duplicate `receiptContent` into `call.schedule.content`.
                                if let Some(obj) = prev_sched.as_object_mut() {
                                    obj.remove("content");
                                }
                                if let Some(o) = order {
                                    prev_sched["terminalOrder"] = json!(o);
                                }
                                next_rec["schedule"] = prev_sched;
                            } else if let Some(prev_sched) = existing
                                .as_ref()
                                .and_then(|e| e.get("schedule").cloned())
                                .filter(|v| v.is_object())
                            {
                                next_rec["schedule"] = prev_sched;
                            }
                        }
                        st.commit_changes(&[call_change(next_rec)])?;
                        Ok(())
                    });
                    bt.lock().unwrap().insert(
                        entry.call_ref.clone(),
                        TerminalReceipt {
                            content,
                            parts: receipt_parts,
                            is_error,
                        },
                    );
                    st_ref.notify();
                },
            )
        };

        let commit_call_terminal = {
            let inner = Arc::clone(&commit_call_terminal_with_parts);
            Arc::new(
                move |entry: &BatchEntry,
                      status: &str,
                      content: String,
                      is_error: bool,
                      prepared: Option<&Value>,
                      evidence: Option<Value>,
                      continuation: Option<Value>,
                      error: Option<Value>,
                      interaction_id: Option<&str>,
                      dispatch_started: Option<bool>| {
                    inner(
                        entry,
                        status,
                        content,
                        None,
                        is_error,
                        prepared,
                        evidence,
                        continuation,
                        error,
                        interaction_id,
                        dispatch_started,
                    );
                },
            )
        };

        let mut ctx = BatchDispatchCtx {
            turn_id: turn_id.to_owned(),
            request_id: request_id.to_owned(),
            response_ref: response_ref.to_owned(),
            sched_turn: Arc::clone(sched_turn),
            scheduling_enabled,
            profile: profile.clone(),
            pinned_core: Arc::clone(pinned_core),
            limits,
            batch_size,
            recall_batch_count,
            remaining_input_tokens,
            effective_limit,
            serial_set,
            batch_abort_rx: batch_abort_rx.clone(),
            non_ack_refs: Arc::clone(&non_ack_refs),
            all_done_rxs: Vec::new(),
            scheduled_batch: Vec::new(),
            commit_call_terminal_with_parts: Arc::clone(&commit_call_terminal_with_parts) as CommitCallTerminalWithPartsFn,
            commit_call_terminal: Arc::clone(&commit_call_terminal) as CommitCallTerminalFn,
        };

        // Lane 5 exclusivity check: `submit_turn_output` MUST be called alone in its own batch!
        let has_submit = batch_entries
            .iter()
            .any(|e| e.name == SUBMIT_TURN_OUTPUT_NAME);
        if has_submit && batch_entries.len() > 1 {
            for entry in &batch_entries {
                ctx.fail_immediately(
                    entry,
                    "invalid-tool-batch",
                    "submit_turn_output must be called alone in its own tool batch without sibling tool calls.",
                );
            }
            self.commit_batch_receipts(
                turn_id,
                request_id,
                &batch_entries,
                &batch_terminal,
                scheduling_enabled,
            )?;
            self.state.lock().unwrap().batch_abort_tx = None;
            return Ok(());
        }

        for entry in batch_entries.clone() {
            if entry.is_oversized {
                ctx.fail_immediately(
                    &entry,
                    "tool-arguments-too-large",
                    "Tool arguments exceed the 1 MiB byte bound.",
                );
                continue;
            }
            let Some(tdef) = entry.def.clone() else {
                ctx.fail_immediately(
                    &entry,
                    "unknown-tool",
                    &format!("Tool '{}' is not available on this conversation.", entry.name),
                );
                continue;
            };

            // 1. Lane 5 (`submit_turn_output`)
            if tdef.system.as_deref() == Some("submit-output") {
                non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
                let (done_tx, done_rx) = watch::channel(false);
                ctx.all_done_rxs.push(done_rx);

                let e_start = entry.clone();
                let nar_start = Arc::clone(&non_ack_refs);
                let dtx_start = done_tx.clone();
                let cct_start = Arc::clone(&commit_call_terminal);
                let drv_start = Arc::clone(self);
                let prof_start = profile.clone();
                let tid_s = turn_id.to_owned();
                let babort_s = batch_abort_rx.clone();
                let tool_timeout = ctx.limits.tool_execution_timeout_ms;

                let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
                    Box::pin(async move {
                        let _guard = CallDoneGuard::new(
                            e_start.call_ref.clone(),
                            nar_start,
                            dtx_start,
                        );
                        if *call_cancel.borrow() || *babort_s.borrow() {
                            if !*drv_start.cancel_rx.borrow() {
                                cct_start(
                                    &e_start,
                                    "not-executed",
                                    error_content("cancelled", Some("Tool call cancelled before execution started.")),
                                    true,
                                    None,
                                    None,
                                    None,
                                    Some(json!({"code": "cancelled"})),
                                    None,
                                    Some(false),
                                );
                            }
                            return;
                        }
                        // P0-4: If earlier scheduled tools settled while submit_turn_output waited, let model review them!
                        if scheduling_enabled {
                            let has_late = drv_start
                                .core
                                .with_state(|st| {
                                    Ok(!collect_undelivered_late_settled(
                                        st.journal.working_set(),
                                        &drv_start.cid,
                                        &tid_s,
                                    )
                                    .is_empty())
                                })
                                .unwrap_or(false);
                            if has_late {
                                cct_start(
                                    &e_start,
                                    "failed",
                                    error_content(
                                        "pending-tool-results",
                                        Some("Earlier scheduled tool calls have now settled; review their results before submitting final output."),
                                    ),
                                    true,
                                    None,
                                    None,
                                    None,
                                    Some(json!({"code": "pending-tool-results"})),
                                    None,
                                    Some(true),
                                );
                                return;
                            }
                        }
                        let conv_opt = drv_start
                            .core
                            .with_state(|st| Ok(st.get_conversation(&drv_start.cid)))
                            .ok()
                            .flatten();
                        let ctx = TurnValidationContext {
                            session_id: drv_start.core.session_id().to_owned(),
                            conversation_id: drv_start.cid.clone(),
                            parent_conversation_id: conv_opt
                                .as_ref()
                                .and_then(|c| c["parentId"].as_str().map(str::to_owned)),
                            depth: conv_opt
                                .as_ref()
                                .and_then(|c| c["depth"].as_u64())
                                .unwrap_or(0) as u32,
                            profile_key: conv_opt
                                .as_ref()
                                .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                                .unwrap_or_default(),
                            conversation_metadata: conv_opt
                                .as_ref()
                                .and_then(|c| c.get("metadata").filter(|v| v.is_object()).cloned()),
                            turn_id: tid_s,
                            call_ref: e_start.call_ref.clone(),
                        };
                        let ev = evaluate_turn_output(
                            &prof_start.completion,
                            &e_start.raw_arguments,
                            ctx,
                            tool_timeout,
                        )
                        .await;
                        if ev.accepted {
                            let out_val = ev.output.unwrap_or(Value::Null);
                            drv_start.state.lock().unwrap().accepted_contract_output =
                                Some(out_val.clone());
                            cct_start(
                                &e_start,
                                "succeeded",
                                ev.receipt_content,
                                false,
                                None,
                                Some(json!({"value": out_val})),
                                None,
                                None,
                                None,
                                Some(true),
                            );
                        } else {
                            cct_start(
                                &e_start,
                                "failed",
                                ev.receipt_content,
                                true,
                                None,
                                None,
                                None,
                                Some(json!({"code": ev.code, "message": ev.feedback})),
                                None,
                                Some(true),
                            );
                        }
                    }) as BoxFuture<()>
                });

                let e_cq = entry.clone();
                let nar_cq = Arc::clone(&non_ack_refs);
                let cct_cq = Arc::clone(&commit_call_terminal);
                let cancel_queued = Box::new(move || {
                    cct_cq(
                        &e_cq,
                        "not-executed",
                        error_content("cancelled", Some("Queued tool call was cancelled.")),
                        true,
                        None,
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
                    mode: LaneMode::Serial,
                    start: start_fn,
                    cancel_queued: Some(cancel_queued),
                });
                continue;
            }

            // Parse JSON arguments for all other tools.
            let raw_parsed: Value = match serde_json::from_str(&entry.raw_arguments) {
                Ok(v) => v,
                Err(_) => {
                    ctx.fail_immediately(
                        &entry,
                        "invalid-arguments",
                        "Tool arguments must be valid JSON.",
                    );
                    continue;
                }
            };

            // 2. Lane 2 (`ask_user`)
            if tdef.system.as_deref() == Some("ask-user") || entry.name == ASK_USER_TOOL_NAME {
                self.admit_ask_user_call(&mut ctx, entry, raw_parsed);
                continue;
            }

            // 3. Cross-conversation collaboration tools (`observe`, `spawn`, `send`, `cancel`, `close`, `ask`)
            if tdef.system.as_deref() == Some("conversation") {
                self.admit_collaboration_call(&mut ctx, entry, raw_parsed);
                continue;
            }

            // 4. Other built-ins (`read_artifact`, `recall_context` -> serial; `background_task(wait)` -> suspend; rest -> control)
            if let Some(sys_role) = tdef.system.clone() {
                self.admit_builtin_call(&mut ctx, entry, raw_parsed, sys_role);
                continue;
            }

            // 5. Domain tools (Lane 3 parallel or Lane 4 serial + ApprovalGate + Background + Tier 2 watchdog)
            self.admit_domain_call(&mut ctx, entry, raw_parsed, tdef);
        }

        let mut all_done_rxs = ctx.all_done_rxs;
        let scheduled_batch = ctx.scheduled_batch;
        if !scheduled_batch.is_empty() {
            sched_turn.scheduler.admit(scheduled_batch);
        }

        // ==================== PHASE: Coalescing / Wait ====================
        if self.active_suspend_count.load(Ordering::SeqCst) > 0 {
            self.set_phase("SuspendedWait");
        } else {
            self.set_phase("Coalescing");
        }
        let batch_refs: Vec<String> = batch_entries.iter().map(|e| e.call_ref.clone()).collect();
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

        let wait_res = if scheduling_enabled {
            let r = sched_turn
                .wait_for_round(
                    &batch_refs,
                    &non_ack_refs,
                    |cref| batch_terminal.lock().unwrap().contains_key(cref),
                    |cref| {
                        batch_terminal
                            .lock()
                            .unwrap()
                            .get(cref)
                            .is_some_and(|t| t.is_error)
                    },
                    &get_rem,
                    &self.cancel_rx,
                    &batch_abort_rx,
                    || self.has_interruptive_boundary_or_inbox(),
                )
                .await;
            if *batch_abort_rx.borrow() && !*self.cancel_rx.borrow() {
                await_all_done(&mut all_done_rxs).await;
            }
            r
        } else {
            let sess_d2 = Arc::clone(&self.core);
            let cid_d2 = self.cid.clone();
            let prof_d2 = profile.clone();
            self.quota_tracker
                .race_with_turn_duration(
                    await_all_done(&mut all_done_rxs),
                    move || {
                        sess_d2
                            .with_state(|st| {
                                let eff = st.effective_limits(&prof_d2);
                                Ok(st
                                    .get_conversation(&cid_d2)
                                    .map(|c| resolve_turn_duration_ms(&c["activeBinding"], &eff))
                                    .unwrap_or(eff.turn_duration_ms))
                            })
                            .ok()
                            .flatten()
                    },
                    &self.cancel_rx,
                    None,
                )
                .await
        };

        self.state.lock().unwrap().batch_abort_tx = None;
        wait_res?;
        if *self.cancel_rx.borrow() {
            return Ok(());
        }

        // ==================== PHASE: PairReceipts ====================
        self.set_phase("PairReceipts");
        self.commit_batch_receipts(
            turn_id,
            request_id,
            &batch_entries,
            &batch_terminal,
            scheduling_enabled,
        )?;
        Ok(())
    }


    fn commit_batch_receipts(
        &self,
        turn_id: &str,
        request_id: &str,
        batch_entries: &[BatchEntry],
        batch_terminal: &Arc<Mutex<HashMap<String, TerminalReceipt>>>,
        scheduling_enabled: bool,
    ) -> Result<()> {
        const PAIR_RECEIPTS_ROW_CAP_BYTES: usize = 768 * 1024;
        const ACK_CHUNK_CAP_BYTES: usize = 512 * 1024;

        let term_snap = batch_terminal.lock().unwrap().clone();
        self.core.with_state(|st| -> Result<()> {
            let Some(conv) = st.get_conversation(&self.cid) else {
                return Ok(());
            };
            if st.is_conv_record_closed_or_closing(&self.cid, &conv) {
                return Ok(());
            }
            let mut ack_call_changes = Vec::new();
            let mut msg_and_conv_changes = Vec::new();
            let mut observed_delegation_refs: std::collections::HashSet<String> =
                std::collections::HashSet::new();
            let mut cursor = conv["messageCount"].as_u64().unwrap_or(0);
            let stamp = now();

            for entry in batch_entries {
                if let Some(term) = term_snap.get(&entry.call_ref) {
                    let mut mrec = json!({
                        "index": cursor,
                        "role": "tool",
                        "content": term.content,
                        "callRef": entry.call_ref,
                        "callId": entry.call_id,
                        "name": entry.name,
                        "isError": term.is_error,
                        "turnId": turn_id,
                        "requestId": request_id,
                        "createdAt": stamp,
                    });
                    if let Some(ref p) = term.parts
                        && !term.is_error
                    {
                        mrec["parts"] = Value::Array(p.clone());
                    }
                    msg_and_conv_changes.push(message_change(&self.cid, mrec));
                    cursor += 1;

                    // Deduplicate `delegation_settled` strictly on durable `PairReceipts` commit
                    // for succeeded, non-timed-out/non-cancelled `conversation_observe` receipts
                    // whose snapshot item matches a settled delegation's `targetTurnId`!
                    if entry.name == "conversation_observe"
                        && !term.is_error
                        && let Ok(parsed) = serde_json::from_str::<Value>(&term.content)
                        && !matches!(
                            parsed.get("status").and_then(Value::as_str),
                            Some("timed_out" | "cancelled")
                        )
                        && let Some(items) = parsed.get("conversations").and_then(Value::as_array)
                    {
                        let turn_delegations =
                            st.journal.load_turn_delegations(&self.cid, turn_id);
                        for item in items {
                            let Some(obs_cid) = item["conversationId"].as_str() else {
                                continue;
                            };
                            let Some(obs_last_tid) = item
                                .get("lastTurnId")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                            else {
                                continue;
                            };
                            let obs_last_status = item.get("lastTurnStatus").and_then(Value::as_str);
                            let obs_lc = item.get("lifecycle").and_then(Value::as_str);
                            let item_shows_settled =
                                obs_last_status != Some("running") || obs_lc == Some("paused");
                            if !item_shows_settled {
                                continue;
                            }
                            for d in &turn_delegations {
                                if d["targetConversationId"].as_str() != Some(obs_cid) {
                                    continue;
                                }
                                let dst = d["status"].as_str().unwrap_or_default();
                                if crate::records::delegation::is_delegation_unsettled(dst) {
                                    continue;
                                }
                                if d["observedByDelegator"].as_bool() == Some(true) {
                                    continue;
                                }
                                if d["targetTurnId"].as_str() != Some(obs_last_tid) {
                                    continue;
                                }
                                if let Some(dref) = d["delegationRef"].as_str()
                                    && observed_delegation_refs.insert(dref.to_owned())
                                {
                                    let mut upd_d = d.clone();
                                    upd_d["observedByDelegator"] = json!(true);
                                    msg_and_conv_changes
                                        .push(crate::records::delegation::delegation_change(upd_d));
                                }
                            }
                        }
                    }
                    continue;
                }
                // Still running under async scheduling: emit compact ACK!
                let raw_call = st
                    .journal
                    .get_record(&format!("call:{}", entry.call_ref))?
                    .filter(|v| v.is_object());
                let ack = if raw_call
                    .as_ref()
                    .and_then(|c| c["dispatchStarted"].as_bool())
                    == Some(true)
                {
                    "running"
                } else {
                    "queued"
                };
                let ack_content = json!({"status": ack}).to_string();
                if scheduling_enabled
                    && let Some(mut updated_call) = raw_call
                    && updated_call["schedule"].is_object()
                {
                    updated_call["schedule"]["ack"] = json!(ack);
                    ack_call_changes.push(call_change(updated_call));
                }
                msg_and_conv_changes.push(message_change(
                    &self.cid,
                    json!({
                        "index": cursor,
                        "role": "tool",
                        "content": ack_content,
                        "callRef": entry.call_ref,
                        "callId": entry.call_id,
                        "name": entry.name,
                        "isError": false,
                        "turnId": turn_id,
                        "requestId": request_id,
                        "createdAt": stamp,
                    }),
                ));
                cursor += 1;
            }
            let mut upd = conv;
            upd["messageCount"] = json!(cursor);
            upd["updatedAt"] = json!(stamp);
            msg_and_conv_changes.push(conversation_change(upd));

            let ack_bytes: usize = ack_call_changes
                .iter()
                .map(|c| c.to_string().len() + 1)
                .sum();
            let msg_conv_bytes: usize = msg_and_conv_changes
                .iter()
                .map(|c| c.to_string().len() + 1)
                .sum();

            if ack_call_changes.is_empty()
                || ack_bytes + msg_conv_bytes <= PAIR_RECEIPTS_ROW_CAP_BYTES
            {
                let mut changes =
                    Vec::with_capacity(ack_call_changes.len() + msg_and_conv_changes.len());
                changes.extend(ack_call_changes);
                changes.extend(msg_and_conv_changes);
                st.commit_changes(&changes)?;
            } else {
                // Chunk sibling ACK `call:<ref>` updates (<= 512 KiB per chunk) inside the same
                // commit lock immediately prior to `tool` messages + conversation update.
                let mut chunk: Vec<Value> = Vec::new();
                let mut chunk_bytes = 0usize;
                for ch in ack_call_changes {
                    let sz = ch.to_string().len() + 1;
                    if !chunk.is_empty() && chunk_bytes + sz > ACK_CHUNK_CAP_BYTES {
                        st.commit_changes(&chunk)?;
                        chunk.clear();
                        chunk_bytes = 0;
                    }
                    chunk_bytes += sz;
                    chunk.push(ch);
                }
                if !chunk.is_empty() {
                    st.commit_changes(&chunk)?;
                }
                st.commit_changes(&msg_and_conv_changes)?;
            }
            Ok(())
        })
    }

}
