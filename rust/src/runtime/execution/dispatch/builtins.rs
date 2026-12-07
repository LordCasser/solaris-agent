//! Built-in tool admission and execution: Lane 2 `ask_user`, Lane 1/4/2 runtime built-ins
//! (`read_artifact`, `recall_context`, `search_tools`, `search_skills`, `load_skill`, `task_board`,
//! and `background_task`).

use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::definitions::skill::{SKILL_INLINE_RECEIPT_BYTES, is_valid_skill_id};
use crate::definitions::{
    BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES, BoxFuture, DEFAULT_ASK_TIMEOUT_MS,
    MIN_BATCH_PER_CALL_OUTPUT_BYTES, ProfileDefinition,
};
use crate::errors::{Error, Result};
use crate::records::conversation::{is_descendant_in_records, load_compaction_view};
use crate::records::task_board::{
    apply_task_board_update, empty_task_board_summary, load_task_board, task_board_change,
};
use crate::runtime::execution::recall::{
    format_recall_receipt, parse_recall_arguments, run_recall_context,
};
use crate::runtime::interaction::{
    ask_user_fail_timeout_receipt, ask_user_timeout_receipt, parse_ask_user_arguments,
};
use crate::runtime::scheduler::turn_scheduler::{LaneMode, ScheduledCall};
use crate::runtime::taskboard::{
    TaskBoardToolArgs, can_read_conversation_task_board, parse_task_board_arguments,
};
use crate::runtime::tools::arguments::{reference_prepared, serialized_inner_json_bytes};
use crate::runtime::tools::evidence::{read_artifact_slice, store_evidence};
use crate::runtime::tools::projection::format_skill_overflow_receipt;
use crate::runtime::tools::records::{call_change, error_content};
use crate::runtime::tools::registry::evaluate_conversation_tools;
use crate::surface::skills::{
    DEFAULT_SEARCH_SKILLS_LIMIT, effective_allowed_skill_ids, search_allowed_skills,
};
use crate::surface::{EffectiveSurface, HostSurfaceSnapshot};
use crate::util::time::now;

use super::BatchDispatchCtx;
use crate::runtime::execution::turn_driver::{
    BatchEntry, CallDoneGuard, ConversationTurnDriver, await_ask_user_or_interrupt,
};

impl ConversationTurnDriver {
    pub(super) fn admit_ask_user_call(
        self: &Arc<Self>,
        ctx: &mut BatchDispatchCtx,
        entry: BatchEntry,
        raw_parsed: Value,
    ) {
        let allow_ask = self
            .core
            .with_state(|st| {
                Ok(st
                    .get_conversation(&self.cid)
                    .and_then(|c| c["activeBinding"]["allowAskUser"].as_bool())
                    .unwrap_or(false))
            })
            .unwrap_or(false);
        if !allow_ask {
            ctx.fail_immediately(
                &entry,
                "ask-user-not-allowed",
                "ask_user is disabled on this conversation.",
            );
            return;
        }
        let ask_args = match parse_ask_user_arguments(&raw_parsed) {
            Ok(a) => a,
            Err(_) => {
                ctx.fail_immediately(&entry, "invalid-arguments", "Invalid ask_user arguments.");
                return;
            }
        };
        ctx.non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
        let (done_tx, done_rx) = watch::channel(false);
        ctx.all_done_rxs.push(done_rx);

        let e_start = entry.clone();
        let args_start = ask_args.clone();
        let nar_start = Arc::clone(&ctx.non_ack_refs);
        let dtx_start = done_tx.clone();
        let cct_start = Arc::clone(&ctx.commit_call_terminal);
        let drv_start = Arc::clone(self);
        let prof_start = ctx.profile.clone();
        let tid_s = ctx.turn_id.clone();
        let rid_s = ctx.request_id.clone();
        let rref_s = ctx.response_ref.clone();
        let scheduling_enabled = ctx.scheduling_enabled;
        let babort_s = ctx.batch_abort_rx.clone();

        let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
            Box::pin(async move {
                let _guard = CallDoneGuard::new(
                    e_start.call_ref.clone(),
                    nar_start,
                    dtx_start,
                );
                let _susp = drv_start.enter_suspend_phase();
                let _hitl = drv_start.quota_tracker.enter_hitl_wait();
                if *call_cancel.borrow() || *babort_s.borrow() || *drv_start.cancel_rx.borrow() {
                    if !*drv_start.cancel_rx.borrow() {
                        cct_start(
                            &e_start,
                            "not-executed",
                            error_content("cancelled", Some("ask_user cancelled before start.")),
                            true,
                            Some(&args_start),
                            None,
                            None,
                            Some(json!({"code": "cancelled"})),
                            None,
                            Some(false),
                        );
                    }
                    return;
                }
                let hitl_cfg = prof_start.human_interaction.as_ref();
                let timeout_ms = args_start["timeoutMs"]
                    .as_u64()
                    .or_else(|| hitl_cfg.and_then(|h| h.ask_timeout_ms))
                    .unwrap_or(DEFAULT_ASK_TIMEOUT_MS);
                let timeout_behavior = hitl_cfg
                    .and_then(|h| h.on_ask_timeout.as_deref())
                    .unwrap_or("return_timeout_notice");
                let mut payload_obj = json!({"question": args_start["question"]});
                for k in ["options", "multiSelect", "responseSchema"] {
                    if let Some(v) = args_start.get(k) {
                        payload_obj[k] = v.clone();
                    }
                }

                let prep_ref = reference_prepared(&args_start, drv_start.core.artifacts_dir());
                let created = drv_start.host.interactions().create_pending(
                    &drv_start.core,
                    &drv_start.cid,
                    &tid_s,
                    &e_start.call_ref,
                    "ask_user",
                    payload_obj,
                    timeout_ms,
                    timeout_behavior,
                    |iid, st| {
                        let existing = st
                            .journal
                            .working_set()
                            .get(&format!("call:{}", e_start.call_ref))
                            .filter(|v| v.is_object());
                        let created_at = existing
                            .and_then(|e| e["createdAt"].as_str().map(str::to_owned))
                            .unwrap_or_else(now);
                        let replay = existing
                            .and_then(|e| e["replay"].as_str())
                            .unwrap_or(e_start.replay);
                        let mut c = json!({
                            "callRef": e_start.call_ref,
                            "callId": e_start.call_id,
                            "conversationId": drv_start.cid,
                            "name": e_start.name,
                            "rawArguments": e_start.persisted_raw_arguments,
                            "prepared": prep_ref,
                            "status": "running",
                            "dispatchStarted": true,
                            "replay": replay,
                            "interactionId": iid,
                            "turnId": tid_s,
                            "requestId": rid_s,
                            "createdAt": created_at,
                        });
                        if scheduling_enabled {
                            let sched = existing
                                .and_then(|e| e.get("schedule").filter(|v| v.is_object()).cloned())
                                .unwrap_or_else(|| {
                                    json!({"batchRef": rref_s, "callId": e_start.call_id})
                                });
                            c["schedule"] = sched;
                        }
                        vec![call_change(c)]
                    },
                );
                let Ok((inter_rec, settled_rx)) = created else {
                    cct_start(
                        &e_start,
                        "failed",
                        error_content("tool-error", Some("Failed to create ask_user interaction.")),
                        true,
                        Some(&args_start),
                        None,
                        None,
                        Some(json!({"code": "tool-error"})),
                        None,
                        Some(false),
                    );
                    return;
                };
                let iid = inter_rec["interactionId"].as_str().unwrap_or_default().to_owned();
                let state_notify = drv_start.core.state_notifier();
                let mut outcome = await_ask_user_or_interrupt(
                    settled_rx,
                    &call_cancel,
                    &babort_s,
                    &drv_start.cancel_rx,
                    &drv_start.interrupt_rx,
                    &state_notify,
                    || drv_start.has_interruptive_boundary(),
                )
                .await;
                if outcome.is_none() {
                    // R2-P1-6: Atomically cancel pending OR read authoritative already-settled record
                    // so a concurrent `200 OK` human resolve is NEVER overwritten as cancelled!
                    outcome = drv_start
                        .host
                        .interactions()
                        .cancel_one(&iid, "interrupted")
                        .ok()
                        .flatten();
                }
                match outcome {
                    None => {
                        if !*drv_start.cancel_rx.borrow() {
                            cct_start(
                                &e_start,
                                "failed",
                                error_content("cancelled", Some("ask_user interaction was interrupted.")),
                                true,
                                Some(&args_start),
                                None,
                                None,
                                Some(json!({"code": "cancelled"})),
                                Some(&iid),
                                Some(true),
                            );
                        }
                    }
                    Some(rec) if rec["status"].as_str() == Some("cancelled") => {
                        if !*drv_start.cancel_rx.borrow() {
                            cct_start(
                                &e_start,
                                "failed",
                                error_content("cancelled", Some("ask_user interaction was cancelled.")),
                                true,
                                Some(&args_start),
                                None,
                                None,
                                Some(json!({"code": "cancelled"})),
                                Some(&iid),
                                Some(true),
                            );
                        }
                    }
                    Some(rec) if rec["status"].as_str() == Some("expired") => {
                        let (content, is_err, val) = if timeout_behavior == "fail_tool" {
                            ask_user_fail_timeout_receipt()
                        } else {
                            ask_user_timeout_receipt()
                        };
                        cct_start(
                            &e_start,
                            if is_err { "failed" } else { "succeeded" },
                            content,
                            is_err,
                            Some(&args_start),
                            if is_err { None } else { Some(json!({"value": val})) },
                            None,
                            if is_err { Some(json!({"code": "ask-user-timed-out"})) } else { None },
                            Some(&iid),
                            Some(true),
                        );
                    }
                    Some(rec) => {
                        let mut res_payload = json!({
                            "status": "answered",
                            "interactionId": iid,
                        });
                        if let Some(res_obj) = rec["resolution"].as_object() {
                            for (k, v) in res_obj {
                                res_payload[k] = v.clone();
                            }
                        }
                        cct_start(
                            &e_start,
                            "succeeded",
                            res_payload.to_string(),
                            false,
                            Some(&args_start),
                            Some(json!({"value": res_payload})),
                            None,
                            None,
                            Some(&iid),
                            Some(true),
                        );
                    }
                }
            }) as BoxFuture<()>
        });

        let e_cq = entry.clone();
        let args_cq = ask_args;
        let nar_cq = Arc::clone(&ctx.non_ack_refs);
        let cct_cq = Arc::clone(&ctx.commit_call_terminal);
        let cancel_queued = Box::new(move || {
            cct_cq(
                &e_cq,
                "not-executed",
                error_content("cancelled", Some("Queued ask_user cancelled.")),
                true,
                Some(&args_cq),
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
    }

    pub(super) fn admit_builtin_call(
        self: &Arc<Self>,
        ctx: &mut BatchDispatchCtx,
        entry: BatchEntry,
        raw_parsed: Value,
        sys_role: String,
    ) {
        let is_bg_wait = sys_role == "background-task"
            && raw_parsed["action"].as_str() == Some("wait");
        let is_serial_builtin = matches!(sys_role.as_str(), "read-artifact" | "recall");
        ctx.non_ack_refs.lock().unwrap().insert(entry.call_ref.clone());
        let (done_tx, done_rx) = watch::channel(false);
        ctx.all_done_rxs.push(done_rx);

        let e_s = entry.clone();
        let rp_s = raw_parsed.clone();
        let prof_s = ctx.profile.clone();
        let nar_s = Arc::clone(&ctx.non_ack_refs);
        let dtx_s = done_tx.clone();
        let cct_s = Arc::clone(&ctx.commit_call_terminal);
        let drv_s = Arc::clone(self);
        let babort_s = ctx.batch_abort_rx.clone();
        let pinned_core_b = Arc::clone(&ctx.pinned_core);
        let effective_limit_b = ctx.effective_limit;
        let batch_size_b = ctx.batch_size;

        let start_fn = Box::new(move |call_cancel: watch::Receiver<bool>| {
            Box::pin(async move {
                let _guard = CallDoneGuard::new(e_s.call_ref.clone(), nar_s, dtx_s);
                let _susp = if is_bg_wait {
                    Some(drv_s.enter_suspend_phase())
                } else {
                    None
                };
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
                let builtin_res = drv_s
                    .execute_builtin(
                        &sys_role,
                        &e_s.call_ref,
                        &rp_s,
                        &prof_s,
                        &pinned_core_b,
                        effective_limit_b,
                        batch_size_b,
                        &call_cancel,
                        &babort_s,
                    )
                    .await;
                if *drv_s.cancel_rx.borrow() {
                    return;
                }
                match builtin_res {
                    Ok((content, ev, cont)) => cct_s(
                        &e_s,
                        "succeeded",
                        content,
                        false,
                        Some(&rp_s),
                        Some(ev),
                        cont,
                        None,
                        None,
                        Some(true),
                    ),
                    Err(err) => cct_s(
                        &e_s,
                        "failed",
                        error_content(&err.code, Some(&err.to_string())),
                        true,
                        Some(&rp_s),
                        None,
                        None,
                        Some(json!({"code": err.code})),
                        None,
                        Some(true),
                    ),
                }
            }) as BoxFuture<()>
        });

        let e_cq = entry.clone();
        let rp_cq = raw_parsed;
        let nar_cq = Arc::clone(&ctx.non_ack_refs);
        let cct_cq = Arc::clone(&ctx.commit_call_terminal);
        let cancel_queued = Box::new(move || {
            cct_cq(
                &e_cq,
                "not-executed",
                error_content("cancelled", Some("Queued built-in cancelled.")),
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

        let mode = if is_bg_wait {
            LaneMode::Suspend
        } else if is_serial_builtin {
            LaneMode::Serial
        } else {
            LaneMode::Control
        };
        ctx.scheduled_batch.push(ScheduledCall {
            call_ref: entry.call_ref,
            mode,
            start: start_fn,
            cancel_queued: Some(cancel_queued),
        });
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_builtin(
        &self,
        system_role: &str,
        call_ref: &str,
        raw_parsed: &Value,
        profile: &ProfileDefinition,
        pinned_core: &Arc<HostSurfaceSnapshot>,
        effective_limit: usize,
        batch_size: usize,
        call_cancel: &watch::Receiver<bool>,
        batch_abort: &watch::Receiver<bool>,
    ) -> Result<(String, Value, Option<Value>)> {
        match system_role {
            "read-artifact" => {
                let obj = raw_parsed
                    .as_object()
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?;
                for k in obj.keys() {
                    if !matches!(k.as_str(), "artifactRef" | "offset" | "limit") {
                        return Err(Error::new("invalid-arguments", 400)
                            .with_details(json!({"field": k})));
                    }
                }
                let aref = obj
                    .get("artifactRef")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?;
                let offset = match obj.get("offset") {
                    None | Some(Value::Null) => 0usize,
                    Some(v) => v
                        .as_u64()
                        .ok_or_else(|| Error::new("invalid-arguments", 400))?
                        as usize,
                };
                let limit = match obj.get("limit") {
                    None | Some(Value::Null) => None,
                    Some(v) => Some(
                        v.as_u64()
                            .filter(|n| *n >= 1)
                            .ok_or_else(|| Error::new("invalid-arguments", 400))?
                            as usize,
                    ),
                };
                let res = self.core.with_state(|st| {
                    read_artifact_slice(
                        &st.journal,
                        self.core.artifacts_dir(),
                        &self.cid,
                        aref,
                        offset,
                        limit,
                        Some(effective_limit),
                    )
                })?;
                // Terminal paging primitive: NEVER re-truncated, NEVER creates secondary artifact.
                Ok((res.to_string(), json!({"value": res}), None))
            }
            "recall" => {
                let parsed = parse_recall_arguments(raw_parsed)?;
                let res =
                    run_recall_context(&self.core, &self.cid, &parsed, Some(call_cancel.clone()))
                        .await?;
                format_recall_receipt(
                    &res,
                    self.core.session_id(),
                    call_ref,
                    self.core.artifacts_dir(),
                    effective_limit,
                )
            }
            "search-tools" => {
                let query = raw_parsed["query"]
                    .as_str()
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?
                    .trim()
                    .to_ascii_lowercase();
                let tokens: Vec<&str> = query.split_whitespace().collect();
                let limit = raw_parsed["limit"].as_u64().unwrap_or(10) as usize;
                let res = self.core.with_state(|st| -> Result<Value> {
                    let Some(conv) = st.get_conversation(&self.cid) else {
                        return Ok(json!({"tools": [], "admitted": []}));
                    };
                    let eff_surface = EffectiveSurface::pinned(
                        Arc::clone(pinned_core),
                        self.core.surface_snapshot(),
                    );
                    let sess_ov = st.session_overrides();
                    let has_comp = load_compaction_view(st.journal.working_set(), &self.cid).is_some();
                    let has_bg = self
                        .core
                        .background_tasks()
                        .has_active_for_conversation(&self.cid);
                    let assembled = evaluate_conversation_tools(
                        &eff_surface,
                        profile,
                        &conv,
                        &sess_ov,
                        &st.memory_overrides,
                        &st.journal,
                        has_comp,
                        has_bg,
                    );
                    let mut matches = Vec::new();
                    let mut admitted = Vec::new();
                    for tdef in &assembled.effective_deferred_pool {
                        let hay = format!(
                            "{} {} {} {}",
                            tdef.name,
                            tdef.description,
                            tdef.effective_group(),
                            tdef.effective_kind()
                        )
                        .to_ascii_lowercase();
                        if tokens.is_empty() || tokens.iter().any(|tok| hay.contains(tok)) {
                            matches.push(json!({
                                "name": tdef.name,
                                "description": tdef.description,
                                "group": tdef.effective_group(),
                                "kind": tdef.effective_kind(),
                            }));
                            admitted.push(tdef.name.clone());
                        }
                        if matches.len() >= limit {
                            break;
                        }
                    }
                    Ok(json!({"tools": matches, "admitted": admitted}))
                })?;
                Ok((res.to_string(), json!({"value": res}), None))
            }
            "skill-search" => {
                let obj = raw_parsed
                    .as_object()
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?;
                for k in obj.keys() {
                    if !matches!(k.as_str(), "query" | "prefix" | "limit") {
                        return Err(Error::new("invalid-arguments", 400)
                            .with_details(json!({"field": k})));
                    }
                }
                let query = obj
                    .get("query")
                    .and_then(Value::as_str)
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?;
                let prefix = match obj.get("prefix") {
                    None | Some(Value::Null) => None,
                    Some(v) => Some(
                        v.as_str()
                            .ok_or_else(|| Error::new("invalid-arguments", 400))?,
                    ),
                };
                let limit = match obj.get("limit") {
                    None | Some(Value::Null) => DEFAULT_SEARCH_SKILLS_LIMIT,
                    Some(v) => v
                        .as_u64()
                        .filter(|n| *n >= 1)
                        .ok_or_else(|| Error::new("invalid-arguments", 400))?
                        as usize,
                };
                let loaded_ids = self.core.with_state(|st| {
                    Ok(st
                        .get_conversation(&self.cid)
                        .and_then(|c| c["activeBinding"]["loadedSkills"].as_array().cloned())
                        .unwrap_or_default()
                        .into_iter()
                        .filter_map(|v| v.as_str().map(str::to_owned))
                        .collect::<Vec<String>>())
                })?;
                let res = search_allowed_skills(
                    Some(profile),
                    &loaded_ids,
                    &pinned_core.skills,
                    query,
                    prefix,
                    limit,
                )?;
                Ok((res.to_string(), json!({"value": res}), None))
            }
            "skill-load" => {
                let obj = raw_parsed
                    .as_object()
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?;
                for k in obj.keys() {
                    if k != "id" {
                        return Err(Error::new("invalid-arguments", 400)
                            .with_details(json!({"field": k})));
                    }
                }
                let sid = obj
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| is_valid_skill_id(s))
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?;
                let allowed_set = effective_allowed_skill_ids(profile, &pinned_core.skills);
                let Some(entry) = pinned_core
                    .skills
                    .get(sid)
                    .filter(|_| allowed_set.contains(sid))
                else {
                    return Err(
                        Error::new("skill-not-found", 404).with_details(json!({"skillId": sid}))
                    );
                };
                // KV-cache-safe: read from Turn-Start pinned in-memory catalog and return directly
                // as `role: "tool"` tail receipt. NEVER mutate `activeBinding.loadedSkills`!
                let body = &entry.body;
                let mut receipt_obj = json!({
                    "id": entry.id,
                    "name": entry.name,
                    "description": entry.description,
                    "content": body,
                });
                if let Some(ref compat) = entry.compatibility {
                    receipt_obj["compatibility"] = json!(compat);
                }
                if !entry.resources.is_empty() {
                    let paths: Vec<&str> = entry.resources.iter().map(|r| r.path.as_str()).collect();
                    receipt_obj["resources"] = json!(paths);
                }
                let receipt_str = receipt_obj.to_string();
                let batch_cap_per_call = (BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES / batch_size.max(1))
                    .max(MIN_BATCH_PER_CALL_OUTPUT_BYTES);
                let skill_inline_limit = SKILL_INLINE_RECEIPT_BYTES
                    .max(effective_limit)
                    .min(batch_cap_per_call);
                if serialized_inner_json_bytes(&receipt_str) <= skill_inline_limit {
                    let ev = store_evidence(&receipt_obj, self.core.artifacts_dir())?;
                    Ok((receipt_str, ev, None))
                } else {
                    let (preview_str, preview_val, cont) = format_skill_overflow_receipt(
                        entry,
                        body,
                        self.core.session_id(),
                        call_ref,
                        self.core.artifacts_dir(),
                        effective_limit,
                    )?;
                    Ok((preview_str, json!({"value": preview_val}), Some(cont)))
                }
            }
            "background-task" => {
                let res = self
                    .core
                    .background_tasks()
                    .execute_tool(&self.cid, raw_parsed, call_cancel, batch_abort, &self.cancel_rx)
                    .await?;
                Ok((res.to_string(), json!({"value": res}), None))
            }
            "task-board" => match parse_task_board_arguments(raw_parsed)? {
                TaskBoardToolArgs::Update {
                    items,
                    conversation_id,
                } => {
                    if let Some(ref target_cid) = conversation_id
                        && target_cid != &self.cid
                    {
                        return Err(Error::new("board-access-denied", 403)
                            .with_details(json!({"conversationId": target_cid})));
                    }
                    let board_cfg = profile.task_board.as_ref().ok_or_else(|| {
                        Error::new("invalid-arguments", 400)
                            .with_details(json!({"reason": "task-board-disabled"}))
                    })?;
                    let cur_step = self.quota_tracker.steps();
                    let updated = self.core.with_state(|st| -> Result<Value> {
                        let conv = st.get_conversation(&self.cid).ok_or_else(|| {
                            Error::new("conversation-not-found", 404)
                                .with_details(json!({"conversationId": self.cid}))
                        })?;
                        if st.is_conv_record_closed_or_closing(&self.cid, &conv) {
                            return Err(Error::new("conversation-closed", 409)
                                .with_details(json!({"conversationId": self.cid})));
                        }
                        let existing = load_task_board(st.journal.working_set(), &self.cid);
                        let stamp = now();
                        let msg_count = conv["messageCount"].as_i64().unwrap_or(0);
                        let msg_index = (msg_count - 1).max(0);
                        let predicted_seq = st.journal.seq() + 1;
                        let next_board = apply_task_board_update(
                            &self.cid,
                            existing.as_ref(),
                            &items,
                            board_cfg.max_items,
                            cur_step,
                            predicted_seq,
                            msg_index,
                            &stamp,
                        )?;
                        st.commit_changes(&[task_board_change(next_board.clone())])?;
                        Ok(next_board)
                    })?;
                    let val = json!({
                        "conversationId": self.cid,
                        "rev": updated["rev"],
                        "activeHeadline": updated["activeHeadline"],
                        "summary": updated["summary"],
                        "items": updated["items"],
                    });
                    Ok((val.to_string(), json!({"value": val}), None))
                }
                TaskBoardToolArgs::Read { conversation_id } => {
                    let target_id = conversation_id.unwrap_or_else(|| self.cid.clone());
                    let val = self.core.with_state(|st| -> Result<Value> {
                        let records = st.journal.working_set();
                        let target_conv = st.get_conversation(&target_id).ok_or_else(|| {
                            Error::new("conversation-not-found", 404)
                                .with_details(json!({"conversationId": target_id}))
                        })?;
                        let target_prof = target_conv["profileKey"]
                            .as_str()
                            .and_then(|pk| pinned_core.profiles.get(pk));
                        let allowed = can_read_conversation_task_board(
                            &self.cid,
                            &target_id,
                            Some(profile),
                            target_prof,
                            |anc, tgt| is_descendant_in_records(records, anc, tgt),
                        );
                        if !allowed {
                            return Err(Error::new("board-access-denied", 403)
                                .with_details(json!({"conversationId": target_id})));
                        }
                        let out = match load_task_board(records, &target_id) {
                            Some(board) => json!({
                                "conversationId": target_id,
                                "rev": board["rev"],
                                "activeHeadline": board["activeHeadline"],
                                "summary": board["summary"],
                                "items": board["items"],
                            }),
                            None => json!({
                                "conversationId": target_id,
                                "rev": 0,
                                "activeHeadline": Value::Null,
                                "summary": empty_task_board_summary(0),
                                "items": [],
                            }),
                        };
                        Ok(out)
                    })?;
                    Ok((val.to_string(), json!({"value": val}), None))
                }
            },
            _ => Err(Error::new("unknown-tool", 400)),
        }
    }

}
