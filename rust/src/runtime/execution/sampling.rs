//! Phases 2–3: Tier 1 quota enforcement, FrozenRequest assembly, Compaction Watermarks
//! (`BlockingCompact` & background compaction), model attempt streaming, and Commit 1 persistence.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

use crate::definitions::provider::{
    model_binding_hash, resolve_effective_provider, strip_model_transport_overrides,
};
use crate::definitions::{ProfileDefinition, ToolDefinition, resolve_model_retry};
use crate::errors::{Error, Result};
use crate::llm::attempt::{PartialUsage, build_attempt_retry_event, run_model_attempt};
use crate::llm::estimate::estimate_input_tokens;
use crate::llm::transport_diagnostics::public_diagnostics;
use crate::records::attempt::{attempt_change, request_change};
use crate::records::conversation::{conversation_change, load_compaction_view, message_change};
use crate::records::partial_output::PartialOutputBuffer;
use crate::records::summary::parse_offload_stub;
use crate::runtime::context::messages::{assemble_system_prompt, build_model_messages_for_model};
use crate::runtime::context::request::{
    Layer7Notice, append_layer7_notices, build_layer7_notices, build_request_record,
    build_wire_payload,
};
use crate::runtime::context::schedule_projection::build_scheduling_delivery_messages;
use crate::runtime::context::selection::{
    lookup_catalog_model, resolve_context_budget,
};
use crate::runtime::execution::quotas::resolve_turn_duration_ms;
use crate::runtime::model_error_policy::{
    EffectiveModelErrorAction, ModelErrorEvalInput, ModelErrorPurpose, ModelProtocol,
    evaluate_model_error_policy, provider_id_from_model_key,
};
use crate::runtime::tools::arguments::{
    MessageToolArgInput, is_oversized_raw_arguments, persist_raw_arguments,
    select_message_tool_arguments,
};
use crate::runtime::tools::image_artifact::model_supports_image;
use crate::runtime::tools::records::call_change;
use crate::runtime::tools::registry::{AnnouncedToolPool, evaluate_conversation_tools};
use crate::surface::skills::{evaluate_skill_disclosure, load_active_skills};
use crate::surface::{
    BindingFallbackPhase, EffectiveSurface, HostSurfaceSnapshot, resolve_binding_with_fallback,
};
use crate::util::ids::new_ref;
use crate::util::time::now;

use super::turn_driver::{BatchEntry, ConversationTurnDriver, wait_true};

#[derive(Default)]
struct DeltaTracker {
    sequence: u64,
    last_kind: Option<String>,
    block_index: Option<u64>,
}

impl DeltaTracker {
    fn next_delta(&mut self, kind: &str, explicit_block_index: Option<u64>) -> (u64, u64) {
        let block_idx = match explicit_block_index {
            Some(idx) => {
                self.last_kind = Some(kind.to_owned());
                self.block_index = Some(idx);
                idx
            }
            None => {
                if self.last_kind.as_deref() == Some(kind)
                    && let Some(cur) = self.block_index
                {
                    cur
                } else {
                    let next = match self.block_index {
                        None => 0,
                        Some(cur) => cur + 1,
                    };
                    self.last_kind = Some(kind.to_owned());
                    self.block_index = Some(next);
                    next
                }
            }
        };
        self.sequence += 1;
        (block_idx, self.sequence)
    }
}

pub(super) enum StepSamplingOutcome {
    Cancelled,
    RetryLoop,
    ToolBatch {
        req_ref: String,
        batch_entries: Vec<BatchEntry>,
        remaining_input_tokens: i64,
    },
    Reply {
        text: String,
        model_key: String,
        req_ref: String,
    },
}

struct AttemptSettlementCtx<'a> {
    req_ref: &'a str,
    attempt_number: u64,
    turn_id: &'a str,
    model_key: &'a str,
    started_at: &'a str,
    partial_buf: &'a Arc<Mutex<PartialOutputBuffer>>,
}

impl ConversationTurnDriver {
    /// Centralize post-stream preemption evaluation and terminal attempt recording under
    /// strict precedence `cancel / closing > interrupt > turnDurationMs`.
    ///
    /// Lock-ordering invariant: ALWAYS evaluates `self.core.is_conversation_closing(&self.cid)`
    /// (acquiring `SessionCore.state`) strictly BEFORE reading `*self.cancel_rx.borrow()` so a
    /// cancel armed by `abort_for_cancel()` while waiting on the lock can never fall through
    /// into `interrupt_rx` (`abort_for_cancel()` raises `cancel_tx` before `interrupt_tx`).
    ///
    /// Returns `None` when not preempted while leaving `active_partial_buf` untouched so the
    /// normal `Ok(Ok(Ok(o)))` path keeps it live across `break 'overflow_retry` until Commit 1
    /// succeeds (protecting the 300ms forced `abort_for_cancel()` fallback).
    fn settle_preempted_attempt(
        &self,
        ctx: &AttemptSettlementCtx<'_>,
        usage: Option<&Value>,
        final_fields: Option<&[String]>,
        race_err: Option<&Error>,
        get_turn_duration_ms: impl Fn() -> Option<u64>,
    ) -> Option<Result<StepSamplingOutcome>> {
        let is_cancel_or_closing = || {
            let is_closing = self.core.is_conversation_closing(&self.cid);
            *self.cancel_rx.borrow() || is_closing
        };
        let finish_cancel = || {
            self.finish_active_partial_buf_for_cancel(ctx.turn_id, ctx.partial_buf);
            self.record_attempt_terminal(
                ctx.req_ref,
                ctx.attempt_number,
                ctx.turn_id,
                ctx.model_key,
                ctx.started_at,
                "cancelled",
                "cancelled",
                None,
                usage,
                final_fields,
            );
            Some(Ok(StepSamplingOutcome::Cancelled))
        };
        let finish_interrupt = || {
            self.clear_active_and_cancelled_partial_output();
            self.record_attempt_terminal(
                ctx.req_ref,
                ctx.attempt_number,
                ctx.turn_id,
                ctx.model_key,
                ctx.started_at,
                "cancelled",
                "interrupted",
                None,
                usage,
                final_fields,
            );
            Some(Ok(StepSamplingOutcome::RetryLoop))
        };

        if is_cancel_or_closing() || race_err.is_some_and(|e| e.code == "cancelled") {
            return finish_cancel();
        }
        if *self.interrupt_rx.borrow() || race_err.is_some_and(|e| e.code == "interrupted") {
            if is_cancel_or_closing() {
                return finish_cancel();
            }
            return finish_interrupt();
        }
        let turn_dur_expired = race_err.is_some_and(|e| e.code == "turn-duration-exceeded")
            || self
                .quota_tracker
                .remaining_duration(get_turn_duration_ms())
                .is_some_and(|d| d.is_zero());
        if turn_dur_expired {
            if is_cancel_or_closing() {
                return finish_cancel();
            }
            if *self.interrupt_rx.borrow() {
                if is_cancel_or_closing() {
                    return finish_cancel();
                }
                return finish_interrupt();
            }
            self.clear_active_and_cancelled_partial_output();
            let timeout_err = race_err.filter(|e| e.code == "turn-duration-exceeded");
            self.record_attempt_terminal(
                ctx.req_ref,
                ctx.attempt_number,
                ctx.turn_id,
                ctx.model_key,
                ctx.started_at,
                "failed",
                "turn-duration-exceeded",
                timeout_err.and_then(|e| e.details.as_ref()),
                usage,
                final_fields,
            );
            return Some(Err(timeout_err
                .cloned()
                .unwrap_or_else(|| Error::new("turn-duration-exceeded", 408))));
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn execute_sampling_step(
        self: &Arc<Self>,
        turn_id: &str,
        request_id: &str,
        conv: &Value,
        profile: &ProfileDefinition,
        scheduling_enabled: bool,
        pinned_core: &Arc<HostSurfaceSnapshot>,
    ) -> Result<StepSamplingOutcome> {
        self.clear_active_and_cancelled_partial_output();
        let active_binding = conv["activeBinding"].clone();
        let limits = self
            .core
            .with_state(|st| Ok(st.effective_limits(&profile)))?;

        // Enforce Tier 1 turn quotas BEFORE starting step!
        self.quota_tracker
            .check_before_step(&limits, &active_binding)?;

        let resolved_binding = resolve_binding_with_fallback(
            pinned_core,
            self.core.binding_fallback(),
            BindingFallbackPhase::Execution,
            self.core.session_id(),
            &self.cid,
            profile,
            &active_binding,
        )?;
        let model_key = resolved_binding.model;
        let effort: Option<String> = resolved_binding.effort;
        let resolved_max_out = resolved_binding.effective_max_output_tokens;
        let (provider, model_entry, active_binding_hash) = {
            let (p, e) = lookup_catalog_model(&pinned_core.providers, &model_key)?;
            let binding_hash = model_binding_hash(&model_key, p, e);
            let eff_provider = resolve_effective_provider(p, e);
            let stripped_entry = strip_model_transport_overrides(e);
            (eff_provider, stripped_entry, binding_hash)
        };
        let budget = resolve_context_budget(&profile, &model_entry, resolved_max_out);

        struct StepPayloadBuilt {
            payload: Value,
            est_tokens: u64,
            by_name: HashMap<String, ToolDefinition>,
            announced_tool_pool: AnnouncedToolPool,
            tool_fingerprints: BTreeMap<String, String>,
            layer7_notices: Vec<Layer7Notice>,
        }

        let build_step_payload = || -> Result<StepPayloadBuilt> {
            self.core.with_state(|st| {
                let ws = st.journal.working_set();
                let live_conv = st.get_conversation(&self.cid).unwrap_or_else(|| conv.clone());
                let live_comp = load_compaction_view(ws, &self.cid);
                let has_compact = live_comp
                    .as_ref()
                    .and_then(|v| v["entries"].as_array())
                    .is_some_and(|arr| arr.iter().any(|e| e["kind"].as_str() == Some("compact")));
                let eff_surface = EffectiveSurface::pinned(
                    Arc::clone(pinned_core),
                    self.core.surface_snapshot(),
                );
                let sess_ov = st.session_overrides();
                let has_bg = self
                    .core
                    .background_tasks()
                    .has_active_for_conversation(&self.cid);
                let assembled = evaluate_conversation_tools(
                    &eff_surface,
                    &profile,
                    &live_conv,
                    &sess_ov,
                    &st.memory_overrides,
                    &st.journal,
                    has_compact,
                    has_bg,
                );
                let spine_max_bytes = profile.effective_recall_spine_max_bytes();
                let raw_msgs = if live_comp.is_some() && spine_max_bytes > 0 {
                    st.journal.load_conversation_messages(&self.cid)?
                } else {
                    st.journal
                        .load_conversation_active_window_messages(&self.cid, live_comp.as_ref())?
                };
                let loaded_ids: Vec<String> = active_binding["loadedSkills"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect();
                let loaded_skills = load_active_skills(
                    &loaded_ids,
                    Some(profile),
                    &pinned_core.skills,
                );
                let skill_disc = evaluate_skill_disclosure(
                    Some(profile),
                    &loaded_ids,
                    &pinned_core.skills,
                );
                let sys_prompt = assemble_system_prompt(
                    &profile,
                    eff_surface.workspace_instructions(),
                    &active_binding,
                    &assembled,
                    &loaded_skills,
                    skill_disc.catalog_text.as_deref(),
                );
                let sched_msgs = if scheduling_enabled {
                    build_scheduling_delivery_messages(st.journal.working_set(), &self.cid, turn_id)
                } else {
                    Vec::new()
                };
                let staged_events = live_conv["stagedEvents"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let mut wire_msgs = build_model_messages_for_model(
                    &sys_prompt,
                    &raw_msgs,
                    live_comp.as_ref(),
                    &staged_events,
                    &sched_msgs,
                    Some(self.core.artifacts_dir()),
                    model_supports_image(&model_entry),
                    Some(&model_key),
                    Some(&active_binding_hash),
                    spine_max_bytes,
                )?;
                let layer7_notices = build_layer7_notices(
                    &st.journal,
                    &self.cid,
                    &profile,
                    live_comp.as_ref(),
                    &assembled.announced_tool_pool,
                    assembled.has_search_tools,
                )?;
                append_layer7_notices(&mut wire_msgs, &layer7_notices);
                let payload = build_wire_payload(
                    &model_entry,
                    wire_msgs,
                    if assembled.wire_tools.is_empty() {
                        None
                    } else {
                        Some(assembled.wire_tools)
                    },
                    resolved_max_out,
                    effort.as_deref(),
                    None,
                    None,
                    Some(&model_key),
                    Some(&active_binding_hash),
                );
                let raw_est =
                    estimate_input_tokens(&payload, provider["type"].as_str()) as u64;
                let cal_ratio =
                    crate::runtime::context::selection::resolve_input_token_calibration_ratio(
                        &st.journal,
                        &self.cid,
                        &model_key,
                        Some(&active_binding_hash),
                        live_comp.as_ref(),
                    );
                let est_tokens = if cal_ratio > 1.0 {
                    ((raw_est as f64) * cal_ratio).ceil() as u64
                } else {
                    raw_est
                };
                let by_name: HashMap<String, ToolDefinition> =
                    assembled.by_name.into_iter().collect();
                Ok(StepPayloadBuilt {
                    payload,
                    est_tokens,
                    by_name,
                    announced_tool_pool: assembled.announced_tool_pool,
                    tool_fingerprints: assembled.tool_fingerprints,
                    layer7_notices,
                })
            })
        };

        let mut step_built = build_step_payload()?;

        let get_turn_duration_ms = || -> Option<u64> {
            self.core
                .with_state(|st| {
                    let eff = st.effective_limits(profile);
                    Ok(st
                        .get_conversation(&self.cid)
                        .map(|c| resolve_turn_duration_ms(&c["activeBinding"], &eff))
                        .unwrap_or(eff.turn_duration_ms))
                })
                .ok()
                .flatten()
        };

        // ==================== PHASE 2: Compaction Watermarks ====================
        if profile
            .context
            .as_ref()
            .and_then(|c| c.compaction.as_ref())
            .is_some()
        {
            if step_built.est_tokens >= budget.blocking_trigger_tokens {
                self.set_phase("BlockingCompact");
                let run_phase2_blocking = || async {
                    let rem_now = self
                        .quota_tracker
                        .remaining_duration(get_turn_duration_ms());
                    if rem_now.is_some_and(|d| d.is_zero()) {
                        return;
                    }
                    let comp_fut = self.host.compactor().run_blocking(
                        &self.core,
                        &self.cid,
                        &self.cancel_rx,
                        &self.interrupt_rx,
                    );
                    match rem_now {
                        Some(d) => {
                            tokio::select! {
                                biased;
                                _ = comp_fut => {}
                                _ = tokio::time::sleep(d) => {
                                    self.host.compactor().cancel_conversation(&self.cid).await;
                                }
                            }
                        }
                        None => {
                            let _ = comp_fut.await;
                        }
                    }
                };
                let was_already_running = self.host.compactor().is_running(&self.cid);
                run_phase2_blocking().await;
                if *self.cancel_rx.borrow() {
                    return Ok(StepSamplingOutcome::Cancelled);
                }
                if *self.interrupt_rx.borrow() {
                    return Ok(StepSamplingOutcome::RetryLoop);
                }
                if self
                    .quota_tracker
                    .remaining_duration(get_turn_duration_ms())
                    .is_some_and(|d| d.is_zero())
                {
                    return Err(Error::new("turn-duration-exceeded", 408));
                }
                step_built = build_step_payload()?;
                // P1-6: If joined an older background compaction and STILL >= 0.95, run one fresh pass!
                if was_already_running && step_built.est_tokens >= budget.blocking_trigger_tokens {
                    run_phase2_blocking().await;
                    if *self.cancel_rx.borrow() {
                        return Ok(StepSamplingOutcome::Cancelled);
                    }
                    if *self.interrupt_rx.borrow() {
                        return Ok(StepSamplingOutcome::RetryLoop);
                    }
                    if self
                        .quota_tracker
                        .remaining_duration(get_turn_duration_ms())
                        .is_some_and(|d| d.is_zero())
                    {
                        return Err(Error::new("turn-duration-exceeded", 408));
                    }
                    step_built = build_step_payload()?;
                }
            } else if step_built.est_tokens >= budget.soft_trigger_tokens {
                self.host
                    .compactor()
                    .trigger_background(&self.core, &self.cid);
            }
        }

        // Pre-send hard window guard: applies unconditionally (both with and without compaction enabled)!
        if step_built.est_tokens > budget.available_input_tokens {
            return Err(Error::new("context-overflow", 400).with_details(json!({
                "estimatedInputTokens": step_built.est_tokens,
                "availableInputTokens": budget.available_input_tokens,
            })));
        }

        // ==================== PHASE 3: Sampling (with bounded in-step retry + 1x overflow compact recovery) ====================
        if *self.cancel_rx.borrow() {
            return Ok(StepSamplingOutcome::Cancelled);
        }
        if *self.interrupt_rx.borrow() {
            return Ok(StepSamplingOutcome::RetryLoop);
        }
        self.set_phase("Sampling");
        self.quota_tracker.inc_steps();

        let retry_policy = resolve_model_retry(limits.model_retry.as_ref());
        let cred_ref = provider["auth"]["credentialRef"]
            .as_str()
            .unwrap_or_default()
            .to_owned();

        let mut overflow_retried = false;
        let (
            outcome,
            succeeded_attempt_number,
            succeeded_started_at,
            req_ref,
            by_name,
            tool_fingerprints,
            succeeded_partial_buf,
        ) = 'overflow_retry: loop {
                let StepPayloadBuilt {
                    payload,
                    est_tokens: _,
                    by_name,
                    announced_tool_pool,
                    tool_fingerprints,
                    layer7_notices,
                } = step_built;
                let req_ref = new_ref();
                let mut attempt_number: u64 = 1;
                loop {
                    self.clear_active_and_cancelled_partial_output();
                    if *self.cancel_rx.borrow() {
                        return Ok(StepSamplingOutcome::Cancelled);
                    }
                    if *self.interrupt_rx.borrow() {
                        return Ok(StepSamplingOutcome::RetryLoop);
                    }
                    if self
                        .quota_tracker
                        .remaining_duration(get_turn_duration_ms())
                        .is_some_and(|d| d.is_zero())
                    {
                        return Err(Error::new("turn-duration-exceeded", 408));
                    }

                    // Re-resolve credentials before EVERY attempt (supports secret rotation mid-retry).
                    // Race with cancel/interrupt/turnDurationMs so preemption is immediate.
                    let secret = {
                        let mut c_rx = self.cancel_rx.clone();
                        let mut i_rx = self.interrupt_rx.clone();
                        let rem_opt = self.quota_tracker.remaining_duration(get_turn_duration_ms());
                        let fut = self.core.resolve_credential(&cred_ref);
                        tokio::select! {
                            biased;
                            _ = wait_true(&mut c_rx) => return Ok(StepSamplingOutcome::Cancelled),
                            _ = wait_true(&mut i_rx) => return Ok(StepSamplingOutcome::RetryLoop),
                            _ = async {
                                match rem_opt {
                                    Some(d) => tokio::time::sleep(d).await,
                                    None => std::future::pending::<()>().await,
                                }
                            } => return Err(Error::new("turn-duration-exceeded", 408)),
                            res = fut => res?,
                        }
                    };
                    if *self.cancel_rx.borrow() {
                        return Ok(StepSamplingOutcome::Cancelled);
                    }
                    if *self.interrupt_rx.borrow() {
                        return Ok(StepSamplingOutcome::RetryLoop);
                    }
                    if self
                        .quota_tracker
                        .remaining_duration(get_turn_duration_ms())
                        .is_some_and(|d| d.is_zero())
                    {
                        return Err(Error::new("turn-duration-exceeded", 408));
                    }

                    let live_limits = self
                        .core
                        .with_state(|st| Ok(st.effective_limits(profile)))
                        .unwrap_or_else(|_| limits.clone());
                    // Increment `maxTurnModelCalls` immediately before committing `attempt:<ref>:<k>`.
                    self.quota_tracker.inc_model_calls();

                    let started_at = now();
                    let committed_attempt = self.core.with_state(|st| -> Result<bool> {
                        if st.is_conversation_closed_or_closing(&self.cid) {
                            return Ok(false);
                        }
                        let att_rec = json!({
                            "requestRef": req_ref,
                            "number": attempt_number,
                            "status": "pending",
                            "conversationId": self.cid,
                            "turnId": turn_id,
                            "purpose": "turn",
                            "model": model_key,
                            "createdAt": started_at,
                        });
                        if attempt_number == 1 {
                            let mut req_rec = build_request_record(
                                &req_ref,
                                "turn",
                                json!({
                                    "conversationId": self.cid,
                                    "turnId": turn_id,
                                    "requestId": request_id,
                                }),
                                &model_key,
                                provider["id"].as_str().unwrap_or_default(),
                                provider["type"].as_str(),
                                &payload,
                                &budget,
                                &started_at,
                                Some(&active_binding_hash),
                            );
                            req_rec["announcedToolPool"] = announced_tool_pool.to_json();
                            req_rec["toolFingerprints"] = json!(tool_fingerprints);
                            if !layer7_notices.is_empty() {
                                req_rec["layer7Notices"] = Value::Array(
                                    layer7_notices
                                        .iter()
                                        .map(Layer7Notice::to_record_json)
                                        .collect(),
                                );
                            }
                            st.commit_accounting_changes(&[
                                request_change(req_rec),
                                attempt_change(att_rec),
                            ])?;
                        } else {
                            st.commit_accounting_changes(&[attempt_change(att_rec)])?;
                        }
                        Ok(true)
                    })?;
                    if !committed_attempt {
                        return Ok(StepSamplingOutcome::Cancelled);
                    }

                    let partial_usage = Arc::new(Mutex::new(PartialUsage::default()));
                    let partial_usage_cb = Arc::clone(&partial_usage);
                    let partial_buf = Arc::new(Mutex::new(PartialOutputBuffer::new(
                        req_ref.clone(),
                        attempt_number,
                    )));
                    let partial_buf_cb = Arc::clone(&partial_buf);
                    let had_delta_flag = Arc::new(AtomicBool::new(false));
                    let had_delta_cb = Arc::clone(&had_delta_flag);
                    let sess_delta = Arc::clone(&self.core);
                    let cid_delta = self.cid.clone();
                    let tid_delta = turn_id.to_owned();
                    let req_ref_delta = req_ref.clone();
                    let proto_opt = self.core.protocol().cloned();
                    let prov_clone = provider.clone();
                    let entry_clone = model_entry.clone();
                    let payload_clone = payload.clone();
                    let secret_clone = secret.clone();
                    let idle_ms = live_limits.stream_idle_timeout_ms;

                    let mut model_task = tokio::spawn(async move {
                        let delta_tracker = Mutex::new(DeltaTracker::default());
                        let on_event = move |ev: &Value| {
                            match ev["type"].as_str() {
                                Some("usage") => {
                                    partial_usage_cb
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .record_event(ev);
                                }
                                Some("delta") => {
                                    let text =
                                        ev.get("text").and_then(Value::as_str).unwrap_or("");
                                    if text.is_empty() {
                                        return;
                                    }
                                    let kind = match ev.get("kind").and_then(Value::as_str) {
                                        Some("reasoning") => "reasoning",
                                        _ => "text",
                                    };
                                    let explicit_idx =
                                        ev.get("blockIndex").and_then(Value::as_u64);
                                    let (block_idx, seq) = delta_tracker
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .next_delta(kind, explicit_idx);
                                    partial_buf_cb
                                        .lock()
                                        .unwrap_or_else(|e| e.into_inner())
                                        .push(kind, block_idx, text);
                                    had_delta_cb.store(true, Ordering::SeqCst);
                                    if sess_delta.has_watch_subscribers_for("delta") {
                                        sess_delta.emit_watch(json!({
                                            "type": "delta",
                                            "conversationId": cid_delta,
                                            "turnId": tid_delta,
                                            "requestRef": req_ref_delta,
                                            "attempt": attempt_number,
                                            "kind": kind,
                                            "blockIndex": block_idx,
                                            "text": text,
                                            "sequence": seq,
                                        }));
                                    }
                                }
                                _ => {}
                            }
                        };
                        run_model_attempt(
                            proto_opt.as_ref(),
                            &prov_clone,
                            &entry_clone,
                            &payload_clone,
                            &secret_clone,
                            idle_ms,
                            Some(&on_event),
                        )
                        .await
                    });
                    let abort_handle = model_task.abort_handle();
                    {
                        let mut g = self.state.lock().unwrap();
                        g.active_partial_buf =
                            Some((turn_id.to_owned(), Arc::clone(&partial_buf)));
                        if *self.interrupt_rx.borrow()
                            || !g.interrupt_queue.is_empty()
                            || *self.cancel_rx.borrow()
                        {
                            abort_handle.abort();
                        } else {
                            g.active_model_abort = Some(abort_handle.clone());
                        }
                    }

                    let sess_dur = Arc::clone(&self.core);
                    let cid_dur = self.cid.clone();
                    let prof_dur = profile.clone();
                    let raced = self
                        .quota_tracker
                        .race_with_turn_duration(
                            &mut model_task,
                            move || {
                                sess_dur
                                    .with_state(|st| {
                                        let eff = st.effective_limits(&prof_dur);
                                        Ok(st
                                            .get_conversation(&cid_dur)
                                            .map(|c| {
                                                resolve_turn_duration_ms(&c["activeBinding"], &eff)
                                            })
                                            .unwrap_or(eff.turn_duration_ms))
                                    })
                                    .ok()
                                    .flatten()
                            },
                            &self.cancel_rx,
                            Some(&self.interrupt_rx),
                        )
                        .await;
                    self.state.lock().unwrap().active_model_abort = None;
                    if raced.is_err() {
                        abort_handle.abort();
                        let _ =
                            tokio::time::timeout(Duration::from_millis(50), &mut model_task).await;
                    }

                    let att_ctx = AttemptSettlementCtx {
                        req_ref: &req_ref,
                        attempt_number,
                        turn_id,
                        model_key: &model_key,
                        started_at: &started_at,
                        partial_buf: &partial_buf,
                    };
                    match raced {
                        Ok(Ok(Ok(o))) => {
                            if let Some(res) = self.settle_preempted_attempt(
                                &att_ctx,
                                Some(&o.usage),
                                Some(&o.final_fields),
                                None,
                                &get_turn_duration_ms,
                            ) {
                                return res;
                            }
                            // Keep `active_partial_buf` live until Commit 1 succeeds so even a
                            // 300ms forced `abort_for_cancel` timeout while parked on `core.state`
                            // preserves the bounded draft via `abort_for_cancel`'s fallback.
                            break 'overflow_retry (
                                o,
                                attempt_number,
                                started_at,
                                req_ref,
                                by_name,
                                tool_fingerprints,
                                partial_buf,
                            );
                        }
                        Ok(Ok(Err(model_err))) => {
                            let (p_usage, p_ff) = partial_usage
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .snapshot();
                            // Preemption precedence BEFORE retry classification:
                            // `cancel > interrupt > turnDurationMs > stream-idle-timeout`.
                            if let Some(res) = self.settle_preempted_attempt(
                                &att_ctx,
                                p_usage.as_ref(),
                                Some(&p_ff),
                                None,
                                &get_turn_duration_ms,
                            ) {
                                return res;
                            }
                            // Attempt failed cleanly (or timed out): discard draft immediately
                            // so retries and backoff cancellation never leak stale deltas.
                            self.clear_active_and_cancelled_partial_output();

                            let sanitized_details = if model_err.is_model_error {
                                public_diagnostics(&model_err.code, model_err.details.as_ref())
                            } else {
                                model_err.details.clone()
                            };
                            let commit_seq = self.record_attempt_terminal(
                                &req_ref,
                                attempt_number,
                                turn_id,
                                &model_key,
                                &started_at,
                                "failed",
                                &model_err.code,
                                sanitized_details.as_ref(),
                                p_usage.as_ref(),
                                Some(&p_ff),
                            );

                            // Re-check preemption and close state BEFORE invoking `modelErrorPolicy`.
                            if *self.cancel_rx.borrow() {
                                return Ok(StepSamplingOutcome::Cancelled);
                            }
                            if *self.interrupt_rx.borrow() {
                                return Ok(StepSamplingOutcome::RetryLoop);
                            }
                            let closed_for_policy = self.core.is_closed_or_closing()
                                || self
                                    .core
                                    .with_state(|st| {
                                        Ok(st.is_conversation_closed_or_closing(&self.cid))
                                    })
                                    .unwrap_or(true);
                            if closed_for_policy {
                                return Ok(StepSamplingOutcome::Cancelled);
                            }

                            let had_delta = had_delta_flag.load(Ordering::SeqCst);
                            let cur_limits = self
                                .core
                                .with_state(|st| Ok(st.effective_limits(profile)))
                                .unwrap_or_else(|_| limits.clone());
                            let has_model_budget = cur_limits
                                .max_turn_model_calls
                                .is_none_or(|max_mc| self.quota_tracker.model_calls() < max_mc);
                            let compaction_configured = profile
                                .context
                                .as_ref()
                                .and_then(|c| c.compaction.as_ref())
                                .is_some();
                            let provider_id = provider_id_from_model_key(
                                &model_key,
                                provider["id"].as_str().unwrap_or_default(),
                            );
                            let protocol =
                                ModelProtocol::from_provider_type(provider["type"].as_str());

                            let action = evaluate_model_error_policy(
                                ModelErrorEvalInput {
                                    policy: self.core.model_error_policy(),
                                    session_id: self.core.session_id(),
                                    conversation_id: &self.cid,
                                    turn_id: Some(turn_id),
                                    profile_id: &profile.id,
                                    purpose: ModelErrorPurpose::Turn,
                                    request_ref: &req_ref,
                                    model: &model_key,
                                    provider_id,
                                    protocol,
                                    attempt_number,
                                    retry_policy: &retry_policy,
                                    had_delta,
                                    overflow_compacted: overflow_retried,
                                    compaction_configured,
                                    has_model_call_budget: has_model_budget,
                                    error: &model_err,
                                },
                                || {
                                    self.quota_tracker
                                        .remaining_duration(get_turn_duration_ms())
                                },
                            );

                            if *self.cancel_rx.borrow() {
                                return Ok(StepSamplingOutcome::Cancelled);
                            }
                            if *self.interrupt_rx.borrow() {
                                return Ok(StepSamplingOutcome::RetryLoop);
                            }

                            let delay_ms = match action {
                                EffectiveModelErrorAction::Fail => return Err(model_err),
                                EffectiveModelErrorAction::TurnDurationExceeded => {
                                    return Err(Error::new("turn-duration-exceeded", 408));
                                }
                                EffectiveModelErrorAction::PolicyError(policy_err) => {
                                    return Err(policy_err);
                                }
                                EffectiveModelErrorAction::CompactAndRetry => {
                                    let rem_before = self
                                        .quota_tracker
                                        .remaining_duration(get_turn_duration_ms());
                                    if rem_before.is_some_and(|d| d.is_zero()) {
                                        return Err(Error::new("turn-duration-exceeded", 408));
                                    }
                                    overflow_retried = true;
                                    self.set_phase("BlockingCompact");
                                    let run_timed_blocking = || async {
                                        let rem_now = self
                                            .quota_tracker
                                            .remaining_duration(get_turn_duration_ms());
                                        let comp_fut = self.host.compactor().run_blocking(
                                            &self.core,
                                            &self.cid,
                                            &self.cancel_rx,
                                            &self.interrupt_rx,
                                        );
                                        match rem_now {
                                            Some(d) => {
                                                tokio::select! {
                                                    biased;
                                                    v = comp_fut => v,
                                                    _ = tokio::time::sleep(d) => {
                                                        self.host.compactor().cancel_conversation(&self.cid).await;
                                                        None
                                                    }
                                                }
                                            }
                                            None => comp_fut.await,
                                        }
                                    };
                                    let was_running = self.host.compactor().is_running(&self.cid);
                                    let mut compacted_view = run_timed_blocking().await;
                                    // Check preemption FIRST (`cancel > interrupt > turnDurationMs`)!
                                    if *self.cancel_rx.borrow() {
                                        return Ok(StepSamplingOutcome::Cancelled);
                                    }
                                    if *self.interrupt_rx.borrow() {
                                        return Ok(StepSamplingOutcome::RetryLoop);
                                    }
                                    if self
                                        .quota_tracker
                                        .remaining_duration(get_turn_duration_ms())
                                        .is_some_and(|d| d.is_zero())
                                    {
                                        return Err(Error::new("turn-duration-exceeded", 408));
                                    }
                                    // If we joined an older background pass that yielded no commit, try 1 fresh pass.
                                    if was_running && compacted_view.is_none() {
                                        compacted_view = run_timed_blocking().await;
                                        if *self.cancel_rx.borrow() {
                                            return Ok(StepSamplingOutcome::Cancelled);
                                        }
                                        if *self.interrupt_rx.borrow() {
                                            return Ok(StepSamplingOutcome::RetryLoop);
                                        }
                                        if self
                                            .quota_tracker
                                            .remaining_duration(get_turn_duration_ms())
                                            .is_some_and(|d| d.is_zero())
                                        {
                                            return Err(Error::new("turn-duration-exceeded", 408));
                                        }
                                    }
                                    if compacted_view.is_some() {
                                        let post_limits = self
                                            .core
                                            .with_state(|st| Ok(st.effective_limits(profile)))
                                            .unwrap_or_else(|_| limits.clone());
                                        let still_has_budget = post_limits
                                            .max_turn_model_calls
                                            .is_none_or(|max_mc| {
                                                self.quota_tracker.model_calls() < max_mc
                                            });
                                        if still_has_budget
                                            && let Ok(rebuilt) = build_step_payload()
                                            && rebuilt.est_tokens <= budget.available_input_tokens
                                        {
                                            step_built = rebuilt;
                                            self.set_phase("Sampling");
                                            continue 'overflow_retry;
                                        }
                                    }
                                    return Err(model_err);
                                }
                                EffectiveModelErrorAction::Retry { delay_ms } => delay_ms,
                            };

                            // Emit 17th Watch event `attempt_retry` strictly AFTER failed attempt commits
                            // (so partial `usage` emits BEFORE `attempt_retry`) and ONLY while open.
                            if let Some(cseq) = commit_seq {
                                self.core.emit_watch_if_open(build_attempt_retry_event(
                                    cseq,
                                    &self.cid,
                                    Some(turn_id),
                                    &req_ref,
                                    "turn",
                                    &model_key,
                                    attempt_number,
                                    retry_policy.max_attempts,
                                    delay_ms,
                                    &model_err.code,
                                    had_delta,
                                    model_err.details.as_ref(),
                                ));
                            }

                            // Backoff sleep with 0ms preemption by cancel / interrupt / turnDurationMs.
                            if delay_ms > 0 {
                                let deadline_sleep =
                                    tokio::time::sleep(Duration::from_millis(delay_ms));
                                tokio::pin!(deadline_sleep);
                                let mut c_rx = self.cancel_rx.clone();
                                let mut i_rx = self.interrupt_rx.clone();
                                loop {
                                    let rem_now = self
                                        .quota_tracker
                                        .remaining_duration(get_turn_duration_ms());
                                    if rem_now.is_some_and(|d| d.is_zero()) {
                                        return Err(Error::new("turn-duration-exceeded", 408));
                                    }
                                    tokio::select! {
                                        biased;
                                        _ = wait_true(&mut c_rx) => return Ok(StepSamplingOutcome::Cancelled),
                                        _ = wait_true(&mut i_rx) => return Ok(StepSamplingOutcome::RetryLoop),
                                        _ = &mut deadline_sleep => break,
                                        _ = async {
                                            match rem_now {
                                                Some(d) => tokio::time::sleep(d).await,
                                                None => std::future::pending::<()>().await,
                                            }
                                        } => {
                                            if self
                                                .quota_tracker
                                                .remaining_duration(get_turn_duration_ms())
                                                .is_some_and(|d| d.is_zero())
                                            {
                                                return Err(Error::new("turn-duration-exceeded", 408));
                                            }
                                        }
                                    }
                                }
                            }

                            // Post-sleep re-checks BEFORE consuming another `maxTurnModelCalls` slot or
                            // writing `attempt:<ref>:(k+1)`.
                            if *self.cancel_rx.borrow() {
                                return Ok(StepSamplingOutcome::Cancelled);
                            }
                            if *self.interrupt_rx.borrow() {
                                return Ok(StepSamplingOutcome::RetryLoop);
                            }
                            if self
                                .quota_tracker
                                .remaining_duration(get_turn_duration_ms())
                                .is_some_and(|d| d.is_zero())
                            {
                                return Err(Error::new("turn-duration-exceeded", 408));
                            }
                            let post_limits = self
                                .core
                                .with_state(|st| Ok(st.effective_limits(profile)))
                                .unwrap_or_else(|_| limits.clone());
                            if post_limits
                                .max_turn_model_calls
                                .is_some_and(|max_mc| self.quota_tracker.model_calls() >= max_mc)
                            {
                                return Err(model_err);
                            }

                            attempt_number += 1;
                        }
                        Ok(Err(_join_err)) => {
                            let (p_usage, p_ff) = partial_usage
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .snapshot();
                            if let Some(res) = self.settle_preempted_attempt(
                                &att_ctx,
                                p_usage.as_ref(),
                                Some(&p_ff),
                                None,
                                &get_turn_duration_ms,
                            ) {
                                return res;
                            }
                            self.clear_active_and_cancelled_partial_output();
                            self.record_attempt_terminal(
                                &req_ref,
                                attempt_number,
                                turn_id,
                                &model_key,
                                &started_at,
                                "cancelled",
                                "cancelled",
                                None,
                                p_usage.as_ref(),
                                Some(&p_ff),
                            );
                            return Err(Error::new("cancelled", 499));
                        }
                        Err(quota_or_cancel_err) => {
                            let (p_usage, p_ff) = partial_usage
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .snapshot();
                            if let Some(res) = self.settle_preempted_attempt(
                                &att_ctx,
                                p_usage.as_ref(),
                                Some(&p_ff),
                                Some(&quota_or_cancel_err),
                                &get_turn_duration_ms,
                            ) {
                                return res;
                            }
                            self.clear_active_and_cancelled_partial_output();
                            self.record_attempt_terminal(
                                &req_ref,
                                attempt_number,
                                turn_id,
                                &model_key,
                                &started_at,
                                "failed",
                                &quota_or_cancel_err.code,
                                quota_or_cancel_err.details.as_ref(),
                                p_usage.as_ref(),
                                Some(&p_ff),
                            );
                            return Err(quota_or_cancel_err);
                        }
                    }
                }
            };

        // Prepare tool batch entries (P0-6: NEVER embed > 1 MiB raw arguments into JSONL!)
        let mut batch_entries: Vec<BatchEntry> = Vec::with_capacity(outcome.tool_calls.len());
        for tc in &outcome.tool_calls {
            let cref = new_ref();
            let raw_args = match tc.get("arguments") {
                Some(Value::String(s)) => s.clone(),
                Some(other) => other.to_string(),
                None => String::new(),
            };
            let oversized = is_oversized_raw_arguments(&raw_args);
            let persisted_raw = if oversized {
                None
            } else {
                Some(persist_raw_arguments(&raw_args, self.core.artifacts_dir())?)
            };
            let name = tc["name"].as_str().unwrap_or_default().to_owned();
            let fp = tool_fingerprints.get(&name).cloned();
            let def = by_name.get(&name).cloned();
            let replay = crate::runtime::tools::records::resolve_call_replay(&name, def.as_ref());
            batch_entries.push(BatchEntry {
                call_ref: cref,
                call_id: tc["id"].as_str().unwrap_or_default().to_owned(),
                def,
                tool_fingerprint: fp,
                replay,
                name,
                raw_arguments: raw_args,
                persisted_raw_arguments: persisted_raw,
                is_oversized: oversized,
            });
        }

        if !batch_entries.is_empty() {
            if let Err(limit_err) = self
                .quota_tracker
                .check_tool_budget(&limits, batch_entries.len() as u64)
            {
                // P1-11: Persist completed attempt + usage BEFORE failing with turn-tool-limit!
                self.core.with_state(|st| -> Result<()> {
                    if st.is_conversation_closed_or_closing(&self.cid) {
                        return Ok(());
                    }
                    let stamp = now();
                    let mut req_val = st
                        .journal
                        .get_record(&format!("request:{req_ref}"))?
                        .unwrap_or_else(|| json!({"requestRef": req_ref}));
                    req_val["result"] = json!({
                        "text": outcome.text,
                        "blocks": outcome.blocks,
                        "stop": outcome.stop,
                    });
                    let mut att_rec = json!({
                        "requestRef": req_ref,
                        "number": succeeded_attempt_number,
                        "status": "succeeded",
                        "responseRef": req_ref,
                        "conversationId": self.cid,
                        "turnId": turn_id,
                        "purpose": "turn",
                        "model": model_key,
                        "text": outcome.text,
                        "blocks": outcome.blocks,
                        "stop": outcome.stop,
                        "usage": outcome.usage,
                        "createdAt": succeeded_started_at,
                        "finishedAt": stamp,
                    });
                    if !outcome.final_fields.is_empty() {
                        att_rec["finalFields"] = json!(outcome.final_fields);
                    }
                    st.commit_accounting_changes(&[
                        request_change(req_val),
                        attempt_change(att_rec),
                    ])?;
                    Ok(())
                })?;
                self.clear_active_and_cancelled_partial_output();
                return Err(limit_err);
            }
            self.quota_tracker.add_tool_calls(batch_entries.len() as u64);
        }

        // Commit 1: succeeded request + attempt + assistant message + running CallRecords
        let committed_step = self.core.with_state(|st| -> Result<bool> {
            let Some(live_conv) = st.get_conversation(&self.cid) else {
                return Ok(false);
            };
            if st.is_conv_record_closed_or_closing(&self.cid, &live_conv)
                || *self.cancel_rx.borrow()
            {
                return Ok(false);
            }
            let stamp = now();
            let mut req_val = st
                .journal
                .get_record(&format!("request:{req_ref}"))?
                .unwrap_or_else(|| json!({"requestRef": req_ref}));
            req_val["result"] = json!({
                "text": outcome.text,
                "blocks": outcome.blocks,
                "stop": outcome.stop,
            });
            let msg_idx = live_conv["messageCount"].as_u64().unwrap_or(0);
            let mut msg_rec = json!({
                "index": msg_idx,
                "role": "assistant",
                "model": model_key,
                "modelBindingHash": active_binding_hash,
                "content": outcome.text,
                "blocks": outcome.blocks,
                "responseRef": req_ref,
                "turnId": turn_id,
                "requestId": request_id,
                "createdAt": stamp,
            });
            let mut upd_conv = live_conv;
            upd_conv["messageCount"] = json!(msg_idx + 1);
            upd_conv["updatedAt"] = json!(stamp);

            let mut att_rec = json!({
                "requestRef": req_ref,
                "number": succeeded_attempt_number,
                "status": "succeeded",
                "responseRef": req_ref,
                "conversationId": self.cid,
                "turnId": turn_id,
                "purpose": "turn",
                "model": model_key,
                "text": outcome.text,
                "blocks": outcome.blocks,
                "stop": outcome.stop,
                "usage": outcome.usage,
                "createdAt": succeeded_started_at,
                "finishedAt": stamp,
            });
            if !outcome.final_fields.is_empty() {
                att_rec["finalFields"] = json!(outcome.final_fields);
            }

            let mut call_changes = Vec::with_capacity(batch_entries.len());
            for e in &batch_entries {
                let mut call_rec = json!({
                    "callRef": e.call_ref,
                    "callId": e.call_id,
                    "conversationId": self.cid,
                    "name": e.name,
                    "rawArguments": e.persisted_raw_arguments,
                    "prepared": Value::Null,
                    "status": "running",
                    "dispatchStarted": false,
                    "replay": e.replay,
                    "turnId": turn_id,
                    "requestId": request_id,
                    "createdAt": stamp,
                });
                if let Some(ref fp) = e.tool_fingerprint {
                    call_rec["toolFingerprint"] = json!(fp);
                }
                if e.is_oversized {
                    call_rec["argumentsOversized"] = json!(true);
                    call_rec["argumentsBytes"] = json!(e.raw_arguments.len());
                }
                if scheduling_enabled {
                    call_rec["schedule"] = json!({"batchRef": req_ref, "callId": e.call_id});
                }
                call_changes.push(call_change(call_rec));
            }

            if !batch_entries.is_empty() {
                // Measure exact physical Commit 1 overhead (mirroring `storage::response::encode_with_dir`)
                // before choosing verbatim (`<= 256 KiB`) vs deterministic Tier-1/Tier-2 summaries.
                let req_physical_bytes = {
                    let mut req_shell = req_val.clone();
                    let body_len =
                        crate::util::canonical_json_bytes(&json!({"blocks": outcome.blocks})).len();
                    if body_len > 8_192 {
                        req_shell["result"] = json!({"stop": outcome.stop});
                        req_shell["resultBody"] = json!({
                            "artifactRef": "0".repeat(64),
                            "bytes": body_len,
                        });
                    } else {
                        req_shell["result"] = json!({
                            "blocks": outcome.blocks,
                            "stop": outcome.stop,
                        });
                    }
                    request_change(req_shell).to_string().len()
                };
                let att_physical_bytes = {
                    let mut att_shell = att_rec.clone();
                    if let Some(obj) = att_shell.as_object_mut() {
                        obj.remove("text");
                        obj.remove("blocks");
                    }
                    attempt_change(att_shell).to_string().len()
                };
                let msg_shell_bytes = {
                    let mut msg_shell = msg_rec.clone();
                    if let Some(obj) = msg_shell.as_object_mut() {
                        obj.remove("content");
                        obj.remove("blocks");
                    }
                    let shell_tcs: Vec<Value> = batch_entries
                        .iter()
                        .map(|e| {
                            json!({
                                "id": e.call_id,
                                "callRef": e.call_ref,
                                "name": e.name,
                                "arguments": "",
                            })
                        })
                        .collect();
                    msg_shell["toolCalls"] = Value::Array(shell_tcs);
                    message_change(&self.cid, msg_shell).to_string().len()
                };
                let conv_bytes = conversation_change(upd_conv.clone()).to_string().len();
                let calls_bytes: usize = call_changes.iter().map(|c| c.to_string().len() + 1).sum();
                let fixed_overhead = req_physical_bytes
                    + att_physical_bytes
                    + msg_shell_bytes
                    + conv_bytes
                    + calls_bytes
                    + 2_048;

                let arg_inputs: Vec<MessageToolArgInput<'_>> = batch_entries
                    .iter()
                    .map(|e| MessageToolArgInput {
                        raw_arguments: &e.raw_arguments,
                        is_oversized: e.is_oversized,
                        artifact_ref: e
                            .persisted_raw_arguments
                            .as_ref()
                            .and_then(parse_offload_stub)
                            .map(|(aref, _)| aref),
                    })
                    .collect();
                let selected_args = select_message_tool_arguments(&arg_inputs, fixed_overhead);
                let tcs: Vec<Value> = batch_entries
                    .iter()
                    .zip(selected_args)
                    .map(|(e, bounded_args)| {
                        json!({
                            "id": e.call_id,
                            "callRef": e.call_ref,
                            "name": e.name,
                            "arguments": bounded_args,
                        })
                    })
                    .collect();
                msg_rec["toolCalls"] = Value::Array(tcs);
            }

            let mut changes = vec![
                request_change(req_val),
                attempt_change(att_rec),
                message_change(&self.cid, msg_rec),
                conversation_change(upd_conv),
            ];
            changes.extend(call_changes);
            st.commit_changes(&changes)?;
            Ok(true)
        })?;
        if !committed_step {
            let is_closing = self.core.is_conversation_closing(&self.cid);
            if *self.cancel_rx.borrow() || is_closing {
                self.finish_active_partial_buf_for_cancel(turn_id, &succeeded_partial_buf);
                self.record_attempt_terminal(
                    &req_ref,
                    succeeded_attempt_number,
                    turn_id,
                    &model_key,
                    &succeeded_started_at,
                    "cancelled",
                    "cancelled",
                    None,
                    Some(&outcome.usage),
                    Some(&outcome.final_fields),
                );
            } else {
                self.clear_active_and_cancelled_partial_output();
            }
            return Ok(StepSamplingOutcome::Cancelled);
        }
        self.clear_active_and_cancelled_partial_output();

        if !batch_entries.is_empty() {
            let remaining_input_tokens =
                (budget.available_input_tokens as i64).saturating_sub(step_built.est_tokens as i64);
            Ok(StepSamplingOutcome::ToolBatch {
                req_ref,
                batch_entries,
                remaining_input_tokens,
            })
        } else {
            Ok(StepSamplingOutcome::Reply {
                text: outcome.text,
                model_key,
                req_ref,
            })
        }
    }
}
