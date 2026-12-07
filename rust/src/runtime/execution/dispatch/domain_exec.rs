//! Domain tool execution body: Tier 2 `ToolWatchdog`, `InFlightCallGuard`, foreground/background
//! detach lifecycle, evidence persistence, multimodal projection, and terminal receipt commit.

use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::definitions::{
    DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS, DEFAULT_TOOL_MAX_LIFETIME_MS, ProfileDefinition,
    ToolContext, ToolDefinition,
};
use crate::errors::Error;
use crate::runtime::execution::quotas::ToolWatchdog;
use crate::runtime::scheduler::background::ForegroundOutcome;
use crate::runtime::tools::evidence::store_evidence;
use crate::runtime::tools::projection::projected_content;
use crate::runtime::tools::records::{call_change, error_content, resolve_call_replay};
use crate::surface::{HostSurfaceSnapshot, tool_exec_addr};

use crate::runtime::execution::turn_driver::{
    BatchEntry, ConversationTurnDriver, DispatchCheckResult, wait_true,
};

impl ConversationTurnDriver {
    #[allow(clippy::too_many_arguments)]
    pub(in crate::runtime::execution) async fn run_domain_body<F: ?Sized>(
        &self,
        entry: &BatchEntry,
        _initial_tdef: &ToolDefinition,
        prepared_args: &Value,
        persisted_prepared: &Value,
        profile: &ProfileDefinition,
        pinned_core: &Arc<HostSurfaceSnapshot>,
        turn_id: &str,
        request_id: &str,
        tool_timeout_ms: Option<u64>,
        effective_limit: usize,
        call_cancel: &watch::Receiver<bool>,
        batch_abort: &watch::Receiver<bool>,
        commit_call_terminal: &F,
    ) where
        F: Fn(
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
        ),
    {
        if *call_cancel.borrow() || *batch_abort.borrow() || *self.cancel_rx.borrow() {
            if !*self.cancel_rx.borrow() {
                commit_call_terminal(
                    entry,
                    "not-executed",
                    error_content("cancelled", Some("Tool call cancelled before execution started.")),
                    None,
                    true,
                    Some(prepared_args),
                    None,
                    None,
                    Some(json!({"code": "cancelled"})),
                    None,
                    Some(false),
                );
            }
            return;
        }

        // Point 2 atomic pre-dispatch re-check + `dispatchStarted = true` + `InFlightCallGuard`
        // ALL inside ONE commit-lock critical section (design.md §4.1 & §6.3)!
        let dispatch_res = self.core.with_state(|st| {
            if st.is_conversation_closed_or_closing(&self.cid) {
                return Err(Error::new("cancelled", 499));
            }
            match self.check_tool_dispatch_allowed_locked(
                st,
                pinned_core,
                &entry.name,
                entry.tool_fingerprint.as_deref(),
            ) {
                DispatchCheckResult::Disabled => {
                    return Ok(Err((
                        "tool-disabled",
                        format!("Tool '{}' was disabled or removed before dispatch.", entry.name),
                    )));
                }
                DispatchCheckResult::Changed => {
                    return Ok(Err((
                        "tool-changed",
                        format!("Tool '{}' definition changed before dispatch.", entry.name),
                    )));
                }
                DispatchCheckResult::Allowed(live_tdef) => {
                    let replay = resolve_call_replay(&live_tdef.name, Some(&live_tdef));
                    let mut base = st
                        .journal
                        .get_record(&format!("call:{}", entry.call_ref))?
                        .filter(|v| v.is_object())
                        .unwrap_or_else(|| {
                            json!({
                                "callRef": entry.call_ref,
                                "callId": entry.call_id,
                                "conversationId": self.cid,
                                "name": entry.name,
                                "rawArguments": entry.persisted_raw_arguments,
                                "status": "running",
                                "replay": replay,
                                "turnId": turn_id,
                                "requestId": request_id,
                            })
                        });
                    base["prepared"] = persisted_prepared.clone();
                    base["dispatchStarted"] = json!(true);
                    base["replay"] = json!(replay);
                    st.commit_changes(&[call_change(base)])?;
                    let inflight_guard = self
                        .core
                        .in_flight_tools()
                        .register(&live_tdef.name, tool_exec_addr(&live_tdef));
                    let conv = st.get_conversation(&self.cid);
                    Ok(Ok((live_tdef, inflight_guard, conv)))
                }
            }
        });

        let (live_tdef, in_flight_guard, conv) = match dispatch_res {
            Ok(Ok(triple)) => triple,
            Ok(Err((code, msg))) => {
                commit_call_terminal(
                    entry,
                    "not-executed",
                    error_content(code, Some(&msg)),
                    None,
                    true,
                    Some(prepared_args),
                    None,
                    None,
                    Some(json!({"code": code, "message": msg})),
                    None,
                    Some(false),
                );
                return;
            }
            Err(_) => return,
        };
        let tdef = &live_tdef;

        let make_progress_watch = || -> Arc<dyn Fn(&str) + Send + Sync> {
            let sess_p = Arc::clone(&self.core);
            let cid_p = self.cid.clone();
            let tid_p = turn_id.to_owned();
            let cref_p = entry.call_ref.clone();
            let name_p = tdef.name.clone();
            Arc::new(move |progress: &str| {
                let summary: String = progress.chars().take(512).collect();
                sess_p.emit_watch(json!({
                    "type": "tool_progress",
                    "conversationId": cid_p,
                    "turnId": tid_p,
                    "callRef": cref_p,
                    "name": name_p,
                    "summary": summary,
                    "progress": summary,
                }));
            })
        };

        // Background-eligible domain tool
        if let Some(ref bg) = tdef.background {
            let fg_ms = bg
                .foreground_timeout_ms
                .unwrap_or(DEFAULT_TOOL_FOREGROUND_TIMEOUT_MS);
            let life_ms = bg.max_lifetime_ms.unwrap_or(DEFAULT_TOOL_MAX_LIFETIME_MS);
            let allow_detach = bg.allow_detach == Some(true)
                && profile
                    .background
                    .as_ref()
                    .and_then(|b| b.allow_detach)
                    .unwrap_or(true);

            let exec_fn = Arc::clone(&tdef.execute);
            let args_bg = prepared_args.clone();
            let sid_bg = self.core.session_id().to_owned();
            let cid_bg = self.cid.clone();
            let pid_bg = conv
                .as_ref()
                .and_then(|c| c["parentId"].as_str().map(str::to_owned));
            let depth_bg = conv
                .as_ref()
                .and_then(|c| c["depth"].as_u64())
                .unwrap_or(0) as u32;
            let pkey_bg = conv
                .as_ref()
                .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                .unwrap_or_default();
            let cmeta_bg = conv
                .as_ref()
                .and_then(|c| c.get("metadata"))
                .filter(|v| v.is_object())
                .cloned();
            let tid_bg = turn_id.to_owned();
            let call_id_bg = entry.call_id.clone();
            let call_ref_bg = entry.call_ref.clone();
            let tname_bg = tdef.name.clone();
            let progress_watch = make_progress_watch();

            let started = self.core.background_tasks().start(
                entry.call_ref.clone(),
                self.cid.clone(),
                turn_id.to_owned(),
                tdef.name.clone(),
                allow_detach,
                fg_ms,
                life_ms,
                bg.kind.clone(),
                Some(progress_watch),
                Box::new(move |bg_cancel, _expires, report_progress, ready_cb| {
                    let ctx = ToolContext {
                        session_id: sid_bg,
                        conversation_id: cid_bg,
                        parent_conversation_id: pid_bg,
                        depth: depth_bg,
                        profile_key: pkey_bg,
                        conversation_metadata: cmeta_bg,
                        turn_id: tid_bg,
                        call_id: call_id_bg,
                        call_ref: call_ref_bg,
                        name: tname_bg,
                        cancel: bg_cancel,
                        expires_at: Some(_expires),
                        heartbeat: Some(Arc::new(|| {})),
                        report_progress: Some(report_progress),
                        ready: ready_cb,
                    };
                    // Hold `in_flight_guard` across the ENTIRE background task lifetime so
                    // `update_surface().retired` never resolves prematurely on foreground handoff!
                    Box::pin(async move {
                        let _guard = in_flight_guard;
                        exec_fn(args_bg, ctx).await
                    })
                }),
            );
            let Some(started_bg) = started else {
                commit_call_terminal(
                    entry,
                    "failed",
                    error_content("background-capacity", Some("Background task capacity reached.")),
                    None,
                    true,
                    Some(prepared_args),
                    None,
                    None,
                    Some(json!({"code": "background-capacity"})),
                    None,
                    Some(true),
                );
                return;
            };

            let mut cc = call_cancel.clone();
            let mut ba = batch_abort.clone();
            let mut sc = self.cancel_rx.clone();
            let fg_res = tokio::select! {
                biased;
                fg = started_bg.foreground => Some(fg),
                _ = wait_true(&mut cc) => None,
                _ = wait_true(&mut ba) => None,
                _ = wait_true(&mut sc) => None,
            };
            let Some(fg) = fg_res else {
                // P1-11: Cancel & remove the spawned background task so it does not leak a capacity slot!
                self.core.background_tasks().cancel_task(&entry.call_ref).await;
                if !*self.cancel_rx.borrow() {
                    commit_call_terminal(
                        entry,
                        "failed",
                        error_content("cancelled", Some(&format!("Tool '{}' was cancelled.", tdef.name))),
                        None,
                        true,
                        Some(prepared_args),
                        None,
                        None,
                        Some(json!({"code": "cancelled"})),
                        None,
                        Some(true),
                    );
                }
                return;
            };
            match fg {
                ForegroundOutcome::Finished(val) => {
                    match store_evidence(&val, self.core.artifacts_dir()) {
                        Ok(ev) => {
                            // P0-1: Pass raw `val` (NOT storage wrapper `ev`) to projected_content!
                            match projected_content(
                                tdef,
                                &val,
                                self.core.session_id(),
                                &entry.call_ref,
                                self.core.artifacts_dir(),
                                effective_limit,
                            ) {
                                Ok(proj) => commit_call_terminal(
                                    entry,
                                    "succeeded",
                                    proj.content,
                                    proj.parts,
                                    false,
                                    Some(prepared_args),
                                    Some(ev),
                                    proj.continuation,
                                    None,
                                    None,
                                    Some(true),
                                ),
                                Err(err) => commit_call_terminal(
                                    entry,
                                    "failed",
                                    error_content(&err.code, Some(&err.to_string())),
                                    None,
                                    true,
                                    Some(prepared_args),
                                    Some(ev),
                                    None,
                                    Some(json!({"code": err.code, "message": err.to_string()})),
                                    None,
                                    Some(true),
                                ),
                            }
                        }
                        Err(err) => {
                            // P1-5: Never drop commit_call_terminal on evidence storage error!
                            commit_call_terminal(
                                entry,
                                "failed",
                                error_content(&err.code, Some("Failed to store evidence.")),
                                None,
                                true,
                                Some(prepared_args),
                                None,
                                None,
                                Some(json!({"code": err.code})),
                                None,
                                Some(true),
                            );
                        }
                    }
                }
                ForegroundOutcome::Handoff => {
                    (started_bg.publish)();
                    let rc = json!({"status": "backgrounded", "taskId": entry.call_ref}).to_string();
                    commit_call_terminal(
                        entry,
                        "backgrounded",
                        rc,
                        None,
                        false,
                        Some(prepared_args),
                        None,
                        None,
                        None,
                        None,
                        Some(true),
                    );
                }
                ForegroundOutcome::Ready(val) => {
                    (started_bg.publish)();
                    match store_evidence(&val, self.core.artifacts_dir()) {
                        Ok(ev) => {
                            match projected_content(
                                tdef,
                                &val,
                                self.core.session_id(),
                                &entry.call_ref,
                                self.core.artifacts_dir(),
                                effective_limit,
                            ) {
                                Ok(proj) => commit_call_terminal(
                                    entry,
                                    "backgrounded",
                                    proj.content,
                                    proj.parts,
                                    false,
                                    Some(prepared_args),
                                    Some(ev),
                                    proj.continuation,
                                    None,
                                    None,
                                    Some(true),
                                ),
                                Err(err) => commit_call_terminal(
                                    entry,
                                    "failed",
                                    error_content(&err.code, Some(&err.to_string())),
                                    None,
                                    true,
                                    Some(prepared_args),
                                    Some(ev),
                                    None,
                                    Some(json!({"code": err.code, "message": err.to_string()})),
                                    None,
                                    Some(true),
                                ),
                            }
                        }
                        Err(err) => {
                            commit_call_terminal(
                                entry,
                                "failed",
                                error_content(&err.code, Some("Failed to store evidence.")),
                                None,
                                true,
                                Some(prepared_args),
                                None,
                                None,
                                Some(json!({"code": err.code})),
                                None,
                                Some(true),
                            );
                        }
                    }
                }
                ForegroundOutcome::Failed { code, message } => {
                    commit_call_terminal(
                        entry,
                        "failed",
                        error_content(&code, Some(&message)),
                        None,
                        true,
                        Some(prepared_args),
                        None,
                        None,
                        Some(json!({"code": code, "message": message})),
                        None,
                        Some(true),
                    );
                }
            }
            return;
        }

        // Standard domain tool with Tier 2 isolated watchdog + heartbeat() + universal report_progress()
        let _in_flight_guard = in_flight_guard;
        let mut watchdog = ToolWatchdog::new(tool_timeout_ms, call_cancel);
        let wd_cancel = watchdog.cancel_rx();
        let progress_watch = make_progress_watch();
        let std_progress: Arc<dyn Fn(String) + Send + Sync> = Arc::new(move |s: String| {
            let truncated: String = s.chars().take(512).collect();
            progress_watch(&truncated);
        });
        let ctx = ToolContext {
            session_id: self.core.session_id().to_owned(),
            conversation_id: self.cid.clone(),
            parent_conversation_id: conv
                .as_ref()
                .and_then(|c| c["parentId"].as_str().map(str::to_owned)),
            depth: conv.as_ref().and_then(|c| c["depth"].as_u64()).unwrap_or(0) as u32,
            profile_key: conv
                .as_ref()
                .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                .unwrap_or_default(),
            conversation_metadata: conv
                .as_ref()
                .and_then(|c| c.get("metadata"))
                .filter(|v| v.is_object())
                .cloned(),
            turn_id: turn_id.to_owned(),
            call_id: entry.call_id.clone(),
            call_ref: entry.call_ref.clone(),
            name: tdef.name.clone(),
            cancel: wd_cancel.clone(),
            expires_at: None,
            heartbeat: Some(watchdog.heartbeat_fn()),
            report_progress: Some(std_progress),
            ready: None,
        };

        let fut = (tdef.execute)(prepared_args.clone(), ctx);
        let mut w_rx = wd_cancel;
        let mut b_rx = batch_abort.clone();
        let mut s_rx = self.cancel_rx.clone();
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
            _ = wait_true(&mut b_rx) => Err(Error::new("cancelled", 499)),
            _ = wait_true(&mut s_rx) => Err(Error::new("cancelled", 499)),
        };
        let timed_out = watchdog.timed_out();
        watchdog.dispose();

        if *self.cancel_rx.borrow() {
            return;
        }

        match res {
            Ok(raw_val) => match store_evidence(&raw_val, self.core.artifacts_dir()) {
                Ok(ev) => {
                    // P0-1: Pass raw `&raw_val` (NOT storage wrapper `&ev`) to projected_content!
                    match projected_content(
                        tdef,
                        &raw_val,
                        self.core.session_id(),
                        &entry.call_ref,
                        self.core.artifacts_dir(),
                        effective_limit,
                    ) {
                        Ok(proj) => commit_call_terminal(
                            entry,
                            "succeeded",
                            proj.content,
                            proj.parts,
                            false,
                            Some(prepared_args),
                            Some(ev),
                            proj.continuation,
                            None,
                            None,
                            Some(true),
                        ),
                        Err(err) => commit_call_terminal(
                            entry,
                            "failed",
                            error_content(&err.code, Some(&err.to_string())),
                            None,
                            true,
                            Some(prepared_args),
                            Some(ev),
                            None,
                            Some(json!({"code": err.code, "message": err.to_string()})),
                            None,
                            Some(true),
                        ),
                    }
                }
                Err(err) => {
                    commit_call_terminal(
                        entry,
                        "failed",
                        error_content(&err.code, Some("Failed to store evidence.")),
                        None,
                        true,
                        Some(prepared_args),
                        None,
                        None,
                        Some(json!({"code": err.code})),
                        None,
                        Some(true),
                    );
                }
            },
            Err(err) => {
                let code = if timed_out {
                    "tool-timeout".to_owned()
                } else if *call_cancel.borrow() || *batch_abort.borrow() {
                    "cancelled".to_owned()
                } else {
                    err.code.clone()
                };
                let msg = if timed_out {
                    format!("Tool '{}' exceeded toolExecutionTimeoutMs.", tdef.name)
                } else {
                    err.to_string()
                };
                commit_call_terminal(
                    entry,
                    "failed",
                    error_content(&code, Some(&msg)),
                    None,
                    true,
                    Some(prepared_args),
                    None,
                    None,
                    Some(json!({"code": code, "message": msg})),
                    None,
                    Some(true),
                );
            }
        }
    }

}
