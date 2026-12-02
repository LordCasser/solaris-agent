//! Phases 2–3: Tier 1 quota enforcement, FrozenRequest assembly, Compaction Watermarks
//! (`BlockingCompact` & background compaction), model attempt streaming, and Commit 1 persistence.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};

use crate::definitions::{ProfileDefinition, ToolDefinition};
use crate::errors::{Error, Result};
use crate::llm::chat_completions::estimate_input_tokens;
use crate::records::attempt::{attempt_change, request_change};
use crate::records::conversation::{conversation_change, load_compaction_view, message_change};
use crate::runtime::context::messages::{assemble_system_prompt, build_model_messages_for_model};
use crate::runtime::context::request::{
    Layer7Notice, append_layer7_notices, build_layer7_notices, build_request_record,
    build_wire_payload,
};
use crate::runtime::context::schedule_projection::build_scheduling_delivery_messages;
use crate::runtime::context::selection::{resolve_context_budget, validate_model_for_profile};
use crate::llm::attempt::run_model_attempt;
use crate::runtime::tools::arguments::{is_oversized_raw_arguments, persist_raw_arguments};
use crate::runtime::tools::image_artifact::model_supports_image;
use crate::runtime::tools::records::call_change;
use crate::runtime::tools::registry::{AnnouncedToolPool, evaluate_conversation_tools};
use crate::surface::skills::{evaluate_skill_disclosure, load_active_skills};
use crate::surface::{EffectiveSurface, HostSurfaceSnapshot};
use crate::util::ids::new_ref;
use crate::util::time::now;

use super::turn_driver::{BatchEntry, ConversationTurnDriver, wait_true};

pub(super) enum StepSamplingOutcome {
    Cancelled,
    RetryLoop,
    ToolBatch {
        req_ref: String,
        batch_entries: Vec<BatchEntry>,
    },
    Reply {
        text: String,
        model_key: String,
        req_ref: String,
    },
}

impl ConversationTurnDriver {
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
        let active_binding = conv["activeBinding"].clone();
        let limits = self
            .core
            .with_state(|st| Ok(st.effective_limits(&profile)))?;

        // Enforce Tier 1 turn quotas BEFORE starting step!
        self.quota_tracker
            .check_before_step(&limits, &active_binding)?;

        let model_key = active_binding["model"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| profile.models.default.clone());
        let effort: Option<String> = if active_binding
            .as_object()
            .is_some_and(|m| m.contains_key("effort"))
        {
            active_binding["effort"].as_str().map(str::to_owned)
        } else {
            profile.models.default_effort.clone()
        };
        let max_out_opt = active_binding["maxOutputTokens"].as_u64();
        let (provider, model_entry, resolved_max_out) = {
            let (p, e, rm) = validate_model_for_profile(
                &profile,
                &pinned_core.providers,
                &model_key,
                effort.as_deref(),
                max_out_opt,
            )?;
            (p.clone(), e.clone(), rm)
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
                let raw_msgs = st
                    .journal
                    .load_conversation_active_window_messages(&self.cid, live_comp.as_ref())?;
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
                    &assembled.tools,
                    &loaded_skills,
                    skill_disc.catalog_text.as_deref(),
                    assembled.can_spawn,
                    assembled.can_comm,
                    assembled.has_submit_output,
                    assembled.has_ask_user,
                    assembled.has_search_tools,
                    assembled.scheduling_limit,
                );
                let sched_msgs = if scheduling_enabled {
                    build_scheduling_delivery_messages(st.journal.working_set(), &self.cid, turn_id)
                } else {
                    Vec::new()
                };
                let staged_backfills = live_conv["stagedBackfills"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let mut wire_msgs = build_model_messages_for_model(
                    &sys_prompt,
                    &raw_msgs,
                    live_comp.as_ref(),
                    &staged_backfills,
                    &sched_msgs,
                    Some(self.core.artifacts_dir()),
                    model_supports_image(&model_entry),
                    Some(&model_key),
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
                );
                let est_tokens = estimate_input_tokens(&payload) as u64;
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

        // ==================== PHASE 2: Compaction Watermarks ====================
        if profile
            .context
            .as_ref()
            .and_then(|c| c.compaction.as_ref())
            .is_some()
        {
            if step_built.est_tokens >= budget.blocking_trigger_tokens {
                self.set_phase("BlockingCompact");
                let was_already_running = self.host.compactor().is_running(&self.cid);
                let _ = self
                    .host
                    .compactor()
                    .run_blocking(&self.core, &self.cid, &self.cancel_rx, &self.interrupt_rx)
                    .await;
                if *self.cancel_rx.borrow() {
                    return Ok(StepSamplingOutcome::Cancelled);
                }
                if *self.interrupt_rx.borrow() {
                    return Ok(StepSamplingOutcome::RetryLoop);
                }
                step_built = build_step_payload()?;
                // P1-6: If joined an older background compaction and STILL >= 0.95, run one fresh pass!
                if was_already_running && step_built.est_tokens >= budget.blocking_trigger_tokens {
                    let _ = self
                        .host
                        .compactor()
                        .run_blocking(
                            &self.core,
                            &self.cid,
                            &self.cancel_rx,
                            &self.interrupt_rx,
                        )
                        .await;
                    if *self.cancel_rx.borrow() {
                        return Ok(StepSamplingOutcome::Cancelled);
                    }
                    if *self.interrupt_rx.borrow() {
                        return Ok(StepSamplingOutcome::RetryLoop);
                    }
                    step_built = build_step_payload()?;
                }
                // P1-4: After BlockingCompact, refuse to blindly send an oversized request!
                if step_built.est_tokens > budget.available_input_tokens {
                    return Err(Error::new("context-overflow", 400).with_details(json!({
                        "estimatedInputTokens": step_built.est_tokens,
                        "availableInputTokens": budget.available_input_tokens,
                    })));
                }
            } else if step_built.est_tokens >= budget.soft_trigger_tokens {
                self.host
                    .compactor()
                    .trigger_background(&self.core, &self.cid);
            }
        }

        let StepPayloadBuilt {
            payload,
            est_tokens: _,
            by_name,
            announced_tool_pool,
            tool_fingerprints,
            layer7_notices,
        } = step_built;

        // ==================== PHASE 3: Sampling ====================
        if *self.cancel_rx.borrow() {
            return Ok(StepSamplingOutcome::Cancelled);
        }
        if *self.interrupt_rx.borrow() {
            return Ok(StepSamplingOutcome::RetryLoop);
        }
        self.set_phase("Sampling");
        self.quota_tracker.inc_steps();
        self.quota_tracker.inc_model_calls();

        let req_ref = new_ref();
        let started_at = now();
        let cred_ref = provider["auth"]["credentialRef"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        // P1-2: Race resolve_credential with cancel/interrupt so interrupt aborts immediately!
        let secret = {
            let mut c_rx = self.cancel_rx.clone();
            let mut i_rx = self.interrupt_rx.clone();
            let fut = self.core.resolve_credential(&cred_ref);
            tokio::select! {
                biased;
                _ = wait_true(&mut c_rx) => return Ok(StepSamplingOutcome::Cancelled),
                _ = wait_true(&mut i_rx) => return Ok(StepSamplingOutcome::RetryLoop),
                res = fut => res?,
            }
        };
        if *self.cancel_rx.borrow() {
            return Ok(StepSamplingOutcome::Cancelled);
        }
        if *self.interrupt_rx.borrow() {
            return Ok(StepSamplingOutcome::RetryLoop);
        }

        self.core.with_state(|st| -> Result<()> {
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
                &payload,
                &budget,
                &started_at,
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
            let att_rec = json!({
                "requestRef": req_ref,
                "number": 1,
                "status": "pending",
                "conversationId": self.cid,
                "turnId": turn_id,
                "purpose": "turn",
                "model": model_key,
                "createdAt": started_at,
            });
            st.commit_accounting_changes(&[request_change(req_rec), attempt_change(att_rec)])?;
            Ok(())
        })?;

        let sess_delta = Arc::clone(&self.core);
        let cid_delta = self.cid.clone();
        let tid_delta = turn_id.to_owned();
        let req_ref_delta = req_ref.clone();
        let proto_opt = self.core.protocol().cloned();
        let prov_clone = provider.clone();
        let entry_clone = model_entry.clone();
        let payload_clone = payload.clone();
        let secret_clone = secret.clone();
        let idle_ms = limits.stream_idle_timeout_ms;

        let model_task = tokio::spawn(async move {
            let delta_seq = AtomicUsize::new(0);
            let on_delta = move |ev: &Value| {
                if ev["type"].as_str() == Some("delta") {
                    let seq = delta_seq.fetch_add(1, Ordering::Relaxed);
                    sess_delta.emit_watch(json!({
                        "type": "delta",
                        "conversationId": cid_delta,
                        "turnId": tid_delta,
                        "requestRef": req_ref_delta,
                        "attempt": 1,
                        "sequence": seq,
                        "kind": ev.get("kind"),
                        "text": ev["text"].as_str().unwrap_or(""),
                    }));
                }
            };
            run_model_attempt(
                proto_opt.as_ref(),
                &prov_clone,
                &entry_clone,
                &payload_clone,
                &secret_clone,
                idle_ms,
                Some(&on_delta),
            )
            .await
        });
        let abort_handle = model_task.abort_handle();
        {
            let mut g = self.state.lock().unwrap();
            if *self.interrupt_rx.borrow() || !g.interrupt_queue.is_empty() || *self.cancel_rx.borrow() {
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
                model_task,
                move || {
                    sess_dur
                        .with_state(|st| {
                            let eff = st.effective_limits(&prof_dur);
                            Ok(st
                                .get_conversation(&cid_dur)
                                .and_then(|c| c["activeBinding"]["turnDurationMs"].as_u64())
                                .or(eff.turn_duration_ms))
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
        }

        let outcome = match raced {
            Ok(Ok(Ok(o))) => o,
            Ok(Ok(Err(model_err))) => {
                self.record_attempt_terminal(
                    &req_ref,
                    turn_id,
                    &model_key,
                    &started_at,
                    "failed",
                    &model_err.code,
                    None,
                    None,
                );
                return Err(model_err);
            }
            Ok(Err(_join_err)) => {
                // Task was aborted by interrupt or cancel!
                let status = if *self.interrupt_rx.borrow() && !*self.cancel_rx.borrow() {
                    "interrupted"
                } else {
                    "cancelled"
                };
                self.record_attempt_terminal(
                    &req_ref,
                    turn_id,
                    &model_key,
                    &started_at,
                    status,
                    status,
                    None,
                    None,
                );
                if *self.cancel_rx.borrow() {
                    return Ok(StepSamplingOutcome::Cancelled);
                }
                if *self.interrupt_rx.borrow() {
                    return Ok(StepSamplingOutcome::RetryLoop);
                }
                return Err(Error::new("cancelled", 499));
            }
            Err(quota_or_cancel_err) => {
                let is_int = quota_or_cancel_err.code == "interrupted" && !*self.cancel_rx.borrow();
                self.record_attempt_terminal(
                    &req_ref,
                    turn_id,
                    &model_key,
                    &started_at,
                    if is_int { "interrupted" } else { "cancelled" },
                    &quota_or_cancel_err.code,
                    None,
                    None,
                );
                if *self.cancel_rx.borrow() {
                    return Ok(StepSamplingOutcome::Cancelled);
                }
                if is_int {
                    return Ok(StepSamplingOutcome::RetryLoop);
                }
                return Err(quota_or_cancel_err);
            }
        };

        // If an interrupt landed right as sampling completed, discard unadopted response,
        // while STILL persisting confirmed token usage on the attempt record (P1-11)!
        if *self.interrupt_rx.borrow() && !*self.cancel_rx.borrow() {
            self.record_attempt_terminal(
                &req_ref,
                turn_id,
                &model_key,
                &started_at,
                "interrupted",
                "interrupted",
                Some(&outcome.usage),
                Some(&outcome.final_fields),
            );
            return Ok(StepSamplingOutcome::RetryLoop);
        }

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
            batch_entries.push(BatchEntry {
                call_ref: cref,
                call_id: tc["id"].as_str().unwrap_or_default().to_owned(),
                def: by_name.get(&name).cloned(),
                tool_fingerprint: fp,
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
                        "number": 1,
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
                        "createdAt": started_at,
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
                return Err(limit_err);
            }
            self.quota_tracker.add_tool_calls(batch_entries.len() as u64);
        }

        // Commit 1: succeeded request + attempt + assistant message + running CallRecords
        self.core.with_state(|st| -> Result<()> {
            let Some(live_conv) = st.get_conversation(&self.cid) else {
                return Ok(());
            };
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
                "content": outcome.text,
                "blocks": outcome.blocks,
                "responseRef": req_ref,
                "turnId": turn_id,
                "requestId": request_id,
                "createdAt": stamp,
            });
            if !batch_entries.is_empty() {
                let tcs: Vec<Value> = batch_entries
                    .iter()
                    .map(|e| {
                        let bounded_args = if e.is_oversized {
                            json!({"_oversized": true, "bytes": e.raw_arguments.len()})
                                .to_string()
                        } else if e.raw_arguments.chars().count() <= 4096 {
                            e.raw_arguments.clone()
                        } else {
                            e.raw_arguments.chars().take(4096).collect()
                        };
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

            let mut upd_conv = live_conv;
            upd_conv["messageCount"] = json!(msg_idx + 1);
            upd_conv["updatedAt"] = json!(stamp);

            let mut att_rec = json!({
                "requestRef": req_ref,
                "number": 1,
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
                "createdAt": started_at,
                "finishedAt": stamp,
            });
            if !outcome.final_fields.is_empty() {
                att_rec["finalFields"] = json!(outcome.final_fields);
            }
            let mut changes = vec![
                request_change(req_val),
                attempt_change(att_rec),
                message_change(&self.cid, msg_rec),
                conversation_change(upd_conv),
            ];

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
                changes.push(call_change(call_rec));
            }
            st.commit_changes(&changes)?;
            Ok(())
        })?;

        if !batch_entries.is_empty() {
            Ok(StepSamplingOutcome::ToolBatch {
                req_ref,
                batch_entries,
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
