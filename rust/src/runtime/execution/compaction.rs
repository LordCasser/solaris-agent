//! Single-flight selective unit compaction runner (background 0.75 + blocking 0.95 + manual with optional `focus`, Layer 4).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::definitions::SidebandToolsMode;
use crate::errors::{Error, Result};
use crate::runtime::context::compaction_plan::{
    compaction_plan_schema, format_compaction_directive, validate_and_materialize_compaction_plan,
};
use crate::runtime::context::selection::{
    entry_supported_efforts, lookup_catalog_model, validate_model_for_profile,
};
use crate::runtime::context::units::build_logical_units;
use crate::runtime::host::SessionCore;
use crate::runtime::sideband::{
    SidebandCaptureContext, SidebandCommit, SidebandOptions, default_compaction_max_output_tokens,
    run_sideband,
};
use crate::util::time::now;

/// Optional host parameters for manual `Session::compact` / `ConversationHandle::compact`.
#[derive(Clone, Debug, Default)]
pub struct CompactOptions {
    pub focus: Option<String>,
    pub prompt: Option<String>,
    pub model: Option<String>,
    pub tools_mode: Option<SidebandToolsMode>,
    pub max_output_tokens: Option<u64>,
    pub effort: Option<String>,
}

impl CompactOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_focus(focus: impl Into<String>) -> Self {
        Self {
            focus: Some(focus.into()),
            ..Self::default()
        }
    }

    pub fn with_prompt(mut self, prompt: impl Into<String>) -> Self {
        self.prompt = Some(prompt.into());
        self
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    pub fn with_tools_mode(mut self, tools_mode: SidebandToolsMode) -> Self {
        self.tools_mode = Some(tools_mode);
        self
    }

    pub fn with_max_output_tokens(mut self, max_output_tokens: u64) -> Self {
        self.max_output_tokens = Some(max_output_tokens);
        self
    }

    pub fn with_effort(mut self, effort: impl Into<String>) -> Self {
        self.effort = Some(effort.into());
        self
    }
}

enum PlanOutcome {
    Materialized(Value),
    Noop(&'static str),
    Failed(&'static str),
}

fn map_sideband_error_to_settled(err: &Error) -> (&'static str, &'static str, Option<String>) {
    let stop_reason = err
        .details
        .as_ref()
        .and_then(|d| d["stopReason"].as_str())
        .map(str::to_owned);
    if err.code == "cancelled" {
        return ("cancelled", "cancelled", stop_reason);
    }
    if err.code == "context-overflow" {
        return ("failed", "context-overflow", stop_reason);
    }
    if err.code == "invalid-output" {
        if stop_reason.as_deref() == Some("length") {
            return ("failed", "stop-length", stop_reason);
        }
        if err
            .details
            .as_ref()
            .and_then(|d| d["reason"].as_str())
            == Some("sideband-json-parse-failed")
        {
            return ("failed", "invalid-json", stop_reason);
        }
        if err
            .details
            .as_ref()
            .and_then(|d| d["field"].as_str())
            .is_some_and(|f| f.ends_with(".action"))
        {
            return ("failed", "invalid-span-action", stop_reason);
        }
        return ("failed", "invalid-spans", stop_reason);
    }
    ("failed", "model-error", stop_reason)
}

struct InFlightEntry {
    run_id: u64,
    is_background_default: bool,
    done_rx: watch::Receiver<Option<std::result::Result<Option<Value>, Error>>>,
    handle: tokio::task::JoinHandle<()>,
}

/// Single-flight per-conversation selective compaction coordinator (Layer 4).
pub(crate) struct ConversationCompactor {
    in_flight: Arc<Mutex<HashMap<String, InFlightEntry>>>,
    next_run_id: AtomicU64,
}

impl ConversationCompactor {
    pub(crate) fn new() -> Self {
        Self {
            in_flight: Arc::new(Mutex::new(HashMap::new())),
            next_run_id: AtomicU64::new(1),
        }
    }

    pub(crate) fn has_in_flight(&self) -> bool {
        !self.in_flight.lock().unwrap().is_empty()
    }

    pub(crate) fn is_running(&self, conversation_id: &str) -> bool {
        self.in_flight.lock().unwrap().contains_key(conversation_id)
    }

    /// Strict pre-flight validation of manual `CompactOptions` BEFORE preempting any in-flight
    /// background compaction and BEFORE emitting `compaction_started`.
    /// Returns `Ok(true)` if any explicit option differs from the default background compaction.
    fn validate_manual_options(
        session: &Arc<SessionCore>,
        conversation_id: &str,
        options: Option<&CompactOptions>,
    ) -> Result<bool> {
        if let Some(opts) = options {
            if let Some(ref f) = opts.focus
                && f.trim().is_empty()
            {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "focus"})));
            }
            if let Some(ref p) = opts.prompt
                && p.trim().is_empty()
            {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "prompt"})));
            }
            if let Some(ref m) = opts.model
                && m.trim().is_empty()
            {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "model"})));
            }
        }

        session.with_state(|st| {
            let conv = st.get_conversation(conversation_id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": conversation_id}))
            })?;
            if st.is_conv_record_closed_or_closing(conversation_id, &conv) {
                return Err(Error::new("conversation-closed", 409)
                    .with_details(json!({"conversationId": conversation_id})));
            }
            let surface_snap = session.surface_snapshot();
            let profile_key = conv["profileKey"].as_str().unwrap_or_default();
            let profile = surface_snap.profiles.get(profile_key).ok_or_else(|| {
                Error::new("profile-not-found", 404).with_details(json!({"profileId": profile_key}))
            })?;
            let comp_cfg = profile.context.as_ref().and_then(|c| c.compaction.as_ref());
            let active_model = conv["activeBinding"]["model"]
                .as_str()
                .unwrap_or(profile.models.default.as_str());
            let bg_model = comp_cfg
                .and_then(|c| c.model.as_deref())
                .unwrap_or(active_model);
            let bg_prompt = comp_cfg.and_then(|c| c.prompt.as_deref()).map(str::trim);
            let bg_tools_mode = comp_cfg
                .and_then(|c| c.tools_mode)
                .unwrap_or(SidebandToolsMode::Inherit);
            let (_, bg_entry) = lookup_catalog_model(&surface_snap.providers, bg_model)?;
            let bg_entry_max = bg_entry["maxOutputTokens"].as_u64().unwrap_or(4096);
            let bg_supported = entry_supported_efforts(bg_entry);
            let bg_effort: Option<&str> = comp_cfg
                .and_then(|c| c.effort.as_deref())
                .filter(|e| bg_supported.iter().any(|s| s == e));
            let bg_max_out = comp_cfg
                .and_then(|c| c.max_output_tokens)
                .map(|pm| pm.min(bg_entry_max).max(1))
                .unwrap_or_else(|| default_compaction_max_output_tokens(bg_entry));

            let Some(opts) = options else {
                return Ok(false);
            };

            let chosen_model = opts.model.as_deref().unwrap_or(bg_model);
            let chosen_entry = if let Some(ref explicit_m) = opts.model {
                if comp_cfg.and_then(|c| c.model.as_deref()) == Some(explicit_m.as_str()) {
                    lookup_catalog_model(&surface_snap.providers, explicit_m)?.1
                } else {
                    validate_model_for_profile(
                        profile,
                        &surface_snap.providers,
                        explicit_m,
                        None,
                        None,
                    )?
                    .1
                }
            } else {
                bg_entry
            };

            if let Some(ref eff) = opts.effort {
                let supported = entry_supported_efforts(chosen_entry);
                if eff.is_empty() || !supported.iter().any(|s| s == eff) {
                    return Err(Error::new("effort-not-allowed", 400).with_details(json!({
                        "effort": eff,
                        "model": chosen_model,
                        "supportedEfforts": supported,
                    })));
                }
            }
            if let Some(m) = opts.max_output_tokens {
                let emax = chosen_entry["maxOutputTokens"].as_u64().unwrap_or(4096);
                if m < 1 || m > emax {
                    return Err(Error::new("invalid-sampling", 400).with_details(json!({
                        "field": "maxOutputTokens",
                        "maxOutputTokens": m,
                        "limit": emax,
                    })));
                }
            }

            let differs = opts.focus.is_some()
                || opts
                    .prompt
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|p| Some(p) != bg_prompt)
                || opts.model.as_deref().is_some_and(|m| m != bg_model)
                || opts.tools_mode.is_some_and(|tm| tm != bg_tools_mode)
                || opts.effort.as_deref().is_some_and(|e| Some(e) != bg_effort)
                || opts.max_output_tokens.is_some_and(|m| m != bg_max_out);
            Ok(differs)
        })
    }

    async fn execute_once(
        session: &Arc<SessionCore>,
        conversation_id: &str,
        trigger: &'static str,
        manual_opts: Option<CompactOptions>,
    ) -> Result<Option<Value>> {
        let manual_model = manual_opts
            .as_ref()
            .and_then(|o| o.model.as_deref())
            .filter(|m| !m.trim().is_empty())
            .map(str::to_owned);
        let manual_tools_mode = manual_opts.as_ref().and_then(|o| o.tools_mode);
        let manual_effort = manual_opts.as_ref().and_then(|o| o.effort.clone());
        let manual_max_out = manual_opts.as_ref().and_then(|o| o.max_output_tokens);
        let manual_prompt = manual_opts
            .as_ref()
            .and_then(|o| o.prompt.as_deref())
            .filter(|p| !p.trim().is_empty())
            .map(str::to_owned);
        let manual_focus = manual_opts
            .and_then(|o| o.focus)
            .filter(|f| !f.trim().is_empty());

        let Some((model_opt, resolved_tools_mode)) =
            session.with_state(|st| -> Result<Option<(Option<String>, SidebandToolsMode)>> {
                let Some(conv) = st.get_conversation(conversation_id) else {
                    return Ok(None);
                };
                if st.is_conv_record_closed_or_closing(conversation_id, &conv) {
                    if trigger == "manual" {
                        return Err(Error::new("conversation-closed", 409)
                            .with_details(json!({"conversationId": conversation_id})));
                    }
                    return Ok(None);
                }
                let profile_key = conv["profileKey"].as_str().unwrap_or_default();
                let profile = session.get_profile(profile_key)?;
                let comp_cfg = profile.context.as_ref().and_then(|c| c.compaction.as_ref());
                let chosen_model =
                    manual_model.or_else(|| comp_cfg.and_then(|c| c.model.clone()));
                let tm = manual_tools_mode
                    .or_else(|| comp_cfg.and_then(|c| c.tools_mode))
                    .unwrap_or(SidebandToolsMode::Inherit);
                Ok(Some((chosen_model, tm)))
            })?
        else {
            return Ok(None);
        };

        let started_snap_seq: Arc<Mutex<Option<u64>>> = Arc::new(Mutex::new(None));
        let early_noop_reason: Arc<Mutex<Option<&'static str>>> = Arc::new(Mutex::new(None));
        let snap_seq_cb = Arc::clone(&started_snap_seq);
        let early_noop_cb = Arc::clone(&early_noop_reason);
        let sess_ev = Arc::clone(session);
        let cid_ev = conversation_id.to_owned();
        let focus_for_builder = manual_focus;
        let prompt_for_builder = manual_prompt;

        // P1-2③: RAII guard ensuring ANY task that emitted `compaction_started` ALWAYS emits a paired
        // `compaction_settled` even if aborted mid-flight via `JoinHandle::abort()` (e.g. focused preemption)!
        struct CompactionSettledGuard {
            session: Arc<SessionCore>,
            conversation_id: String,
            trigger: &'static str,
            started_snap_seq: Arc<Mutex<Option<u64>>>,
            disarmed: bool,
        }
        impl Drop for CompactionSettledGuard {
            fn drop(&mut self) {
                if !self.disarmed && self.started_snap_seq.lock().unwrap().is_some() {
                    self.session.emit_watch(json!({
                        "type": "compaction_settled",
                        "conversationId": self.conversation_id,
                        "trigger": self.trigger,
                        "compacted": false,
                        "status": "cancelled",
                        "reason": "cancelled",
                    }));
                }
            }
        }
        let mut settled_guard = CompactionSettledGuard {
            session: Arc::clone(session),
            conversation_id: conversation_id.to_owned(),
            trigger,
            started_snap_seq: Arc::clone(&started_snap_seq),
            disarmed: false,
        };

        // P1-6: Build units & compaction directive atomically inside run_sideband's SINGLE commit lock!
        let directive_builder = Arc::new(move |cap: &SidebandCaptureContext<'_>| -> Option<String> {
            if cap.target_closed || cap.conv["lifecycle"].as_str() == Some("closed") {
                return None;
            }
            let (units, _, _) = build_logical_units(cap.closed_msgs, cap.comp_view);
            *snap_seq_cb.lock().unwrap() = Some(cap.snapshot_seq);
            let mut started_ev = json!({
                "type": "compaction_started",
                "conversationId": cid_ev,
                "trigger": trigger,
                "snapshotSeq": cap.snapshot_seq,
            });
            if let Some(ref f) = focus_for_builder {
                started_ev["focus"] = json!(f);
            }
            sess_ev.emit_watch(started_ev);
            if units.is_empty() {
                *early_noop_cb.lock().unwrap() = Some("no-units");
                return None;
            }
            let custom = prompt_for_builder.as_deref().or_else(|| {
                cap.profile
                    .context
                    .as_ref()
                    .and_then(|c| c.compaction.as_ref())
                    .and_then(|c| c.prompt.as_deref())
            });
            Some(format_compaction_directive(
                &units,
                custom,
                focus_for_builder.as_deref(),
            ))
        });

        let plan_outcome_slot: Arc<Mutex<Option<PlanOutcome>>> = Arc::new(Mutex::new(None));
        let stop_reason_slot: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let outcome_cb = Arc::clone(&plan_outcome_slot);
        let stop_cb = Arc::clone(&stop_reason_slot);
        let on_complete = Arc::new(move |result: Value, commit: Arc<SidebandCommit>| {
            let outcome_inner = Arc::clone(&outcome_cb);
            let stop_inner = Arc::clone(&stop_cb);
            Box::pin(async move {
                if let Some(sr) = result["stop"].as_str() {
                    *stop_inner.lock().unwrap() = Some(sr.to_owned());
                }
                let plan = &result["output"];
                let snap_seq = result["snapshotSeq"].as_u64().unwrap_or(0);
                let closed_msgs = result["closedMessages"]
                    .as_array()
                    .cloned()
                    .unwrap_or_default();
                let existing = result
                    .get("existingCompactionView")
                    .filter(|v| v.is_object());
                match validate_and_materialize_compaction_plan(
                    plan,
                    &closed_msgs,
                    existing,
                    snap_seq,
                    &now(),
                ) {
                    Ok(view) => {
                        *outcome_inner.lock().unwrap() =
                            Some(PlanOutcome::Materialized(view.clone()));
                        commit.commit_compaction_view(view)?;
                    }
                    Err(reason) => {
                        let outcome = if matches!(
                            reason,
                            "no-units"
                                | "already-covered"
                                | "no-compact-span"
                                | "no-net-token-reduction"
                                | "cas-stale"
                        ) {
                            PlanOutcome::Noop(reason)
                        } else {
                            PlanOutcome::Failed(reason)
                        };
                        *outcome_inner.lock().unwrap() = Some(outcome);
                    }
                }
                Ok(())
            }) as crate::definitions::BoxFuture<Result<()>>
        });

        let mut opts = SidebandOptions::new("");
        opts.purpose = "compaction".to_owned();
        opts.model = model_opt;
        opts.effort = manual_effort;
        opts.max_output_tokens = manual_max_out;
        opts.tools_mode = resolved_tools_mode;
        opts.output_schema = Some(compaction_plan_schema());
        opts.on_complete = Some(on_complete);
        opts.directive_builder = Some(directive_builder);

        let res = run_sideband(session, conversation_id, opts).await;
        settled_guard.disarmed = true;
        let was_started = started_snap_seq.lock().unwrap().is_some();
        match res {
            Ok(Some(sb)) => {
                let did_commit = sb["compactionCommitted"].as_bool() == Some(true);
                let stop_reason = sb["stop"]
                    .as_str()
                    .map(str::to_owned)
                    .or_else(|| stop_reason_slot.lock().unwrap().take());
                let outcome = plan_outcome_slot.lock().unwrap().take();
                match outcome {
                    Some(PlanOutcome::Materialized(view)) if did_commit => {
                        if was_started {
                            let commit_seq = session.with_state(|st| Ok(st.journal.seq())).ok();
                            let mut ev = json!({
                                "type": "compaction_settled",
                                "conversationId": conversation_id,
                                "trigger": trigger,
                                "compacted": true,
                                "status": "committed",
                            });
                            if let Some(cs) = commit_seq {
                                ev["commitSeq"] = json!(cs);
                            }
                            if let Some(vid) = view.get("viewId") {
                                ev["viewId"] = vid.clone();
                            }
                            if let Some(cov) = view.get("coveredThroughSeq") {
                                ev["coveredThroughSeq"] = cov.clone();
                            }
                            if let Some(bt) = view.get("beforeTokens") {
                                ev["beforeTokens"] = bt.clone();
                            }
                            if let Some(at) = view.get("afterTokens") {
                                ev["afterTokens"] = at.clone();
                            }
                            if let Some(ref sr) = stop_reason {
                                ev["stopReason"] = json!(sr);
                            }
                            session.emit_watch(ev);
                        }
                        Ok(Some(view))
                    }
                    Some(PlanOutcome::Materialized(_)) => {
                        if was_started {
                            let mut ev = json!({
                                "type": "compaction_settled",
                                "conversationId": conversation_id,
                                "trigger": trigger,
                                "compacted": false,
                                "status": "noop",
                                "reason": "cas-stale",
                            });
                            if let Some(ref sr) = stop_reason {
                                ev["stopReason"] = json!(sr);
                            }
                            session.emit_watch(ev);
                        }
                        Ok(None)
                    }
                    Some(PlanOutcome::Noop(reason)) => {
                        if was_started {
                            let mut ev = json!({
                                "type": "compaction_settled",
                                "conversationId": conversation_id,
                                "trigger": trigger,
                                "compacted": false,
                                "status": "noop",
                                "reason": reason,
                            });
                            if let Some(ref sr) = stop_reason {
                                ev["stopReason"] = json!(sr);
                            }
                            session.emit_watch(ev);
                        }
                        Ok(None)
                    }
                    Some(PlanOutcome::Failed(reason)) => {
                        if was_started {
                            let effective_reason = if stop_reason.as_deref() == Some("length") {
                                "stop-length"
                            } else {
                                reason
                            };
                            let mut ev = json!({
                                "type": "compaction_settled",
                                "conversationId": conversation_id,
                                "trigger": trigger,
                                "compacted": false,
                                "status": "failed",
                                "reason": effective_reason,
                            });
                            if let Some(ref sr) = stop_reason {
                                ev["stopReason"] = json!(sr);
                            }
                            session.emit_watch(ev);
                        }
                        Ok(None)
                    }
                    None => {
                        if was_started {
                            let mut ev = json!({
                                "type": "compaction_settled",
                                "conversationId": conversation_id,
                                "trigger": trigger,
                                "compacted": false,
                                "status": "noop",
                                "reason": "no-units",
                            });
                            if let Some(ref sr) = stop_reason {
                                ev["stopReason"] = json!(sr);
                            }
                            session.emit_watch(ev);
                        }
                        Ok(None)
                    }
                }
            }
            Ok(None) => {
                if was_started {
                    let reason = early_noop_reason
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap_or("no-units");
                    session.emit_watch(json!({
                        "type": "compaction_settled",
                        "conversationId": conversation_id,
                        "trigger": trigger,
                        "compacted": false,
                        "status": "noop",
                        "reason": reason,
                    }));
                }
                Ok(None)
            }
            Err(err) => {
                if was_started {
                    let (status, reason, stop_reason) = map_sideband_error_to_settled(&err);
                    let mut ev = json!({
                        "type": "compaction_settled",
                        "conversationId": conversation_id,
                        "trigger": trigger,
                        "compacted": false,
                        "status": status,
                        "reason": reason,
                    });
                    if let Some(sr) = stop_reason {
                        ev["stopReason"] = json!(sr);
                    }
                    session.emit_watch(ev);
                }
                Err(err)
            }
        }
    }

    fn start_or_join(
        &self,
        session: &Arc<SessionCore>,
        conversation_id: &str,
        trigger: &'static str,
        manual_opts: Option<CompactOptions>,
    ) -> watch::Receiver<Option<std::result::Result<Option<Value>, Error>>> {
        let mut guard = self.in_flight.lock().unwrap();
        if let Some(entry) = guard.get(conversation_id) {
            return entry.done_rx.clone();
        }
        let is_background_default = trigger == "background" && manual_opts.is_none();
        let (tx, rx) = watch::channel(None);
        let run_id = self.next_run_id.fetch_add(1, Ordering::SeqCst);
        let map_ref = Arc::clone(&self.in_flight);
        let sess = Arc::clone(session);
        let cid = conversation_id.to_owned();
        let handle = tokio::spawn(async move {
            let res = Self::execute_once(&sess, &cid, trigger, manual_opts).await;
            // R2-P1-5: Remove in_flight entry BEFORE broadcasting tx.send so a follow-up BlockingCompact
            // pass never joins a stale completed entry!
            {
                let mut map = map_ref.lock().unwrap();
                if map.get(&cid).is_some_and(|e| e.run_id == run_id) {
                    map.remove(&cid);
                }
            }
            let _ = tx.send(Some(res));
        });
        guard.insert(
            conversation_id.to_owned(),
            InFlightEntry {
                run_id,
                is_background_default,
                done_rx: rx.clone(),
                handle,
            },
        );
        rx
    }

    /// Launch detached soft-watermark compaction; failures are 100% fault-isolated.
    pub(crate) fn trigger_background(&self, session: &Arc<SessionCore>, conversation_id: &str) {
        if self.is_running(conversation_id) {
            return;
        }
        // Synchronously verify >= 1 closed logical unit exists AT trigger time (`BoundaryCommit`).
        let has_enough_units = session
            .with_state(|st| {
                let Some(conv) = st.get_conversation(conversation_id) else {
                    return Ok(false);
                };
                if st.is_conv_record_closed_or_closing(conversation_id, &conv) {
                    return Ok(false);
                }
                let comp_view = crate::records::conversation::load_compaction_view(
                    st.journal.working_set(),
                    conversation_id,
                )
                .or_else(|| conv.get("compactionView").filter(|v| v.is_object()).cloned());
                let msgs = st.journal.load_conversation_active_window_messages(
                    conversation_id,
                    comp_view.as_ref(),
                )?;
                let (units, _, _) = build_logical_units(&msgs, comp_view.as_ref());
                Ok(!units.is_empty())
            })
            .unwrap_or(false);
        if !has_enough_units {
            return;
        }
        let _ = self.start_or_join(session, conversation_id, "background", None);
    }

    /// Single-flight await or run blocking compaction; abortable by interrupt/cancel and fault-tolerant.
    pub(crate) async fn run_blocking(
        &self,
        session: &Arc<SessionCore>,
        conversation_id: &str,
        cancel_rx: &watch::Receiver<bool>,
        interrupt_rx: &watch::Receiver<bool>,
    ) -> Option<Value> {
        let mut rx = self.start_or_join(session, conversation_id, "blocking", None);
        let mut c_rx = cancel_rx.clone();
        let mut i_rx = interrupt_rx.clone();
        loop {
            if *c_rx.borrow() || *i_rx.borrow() {
                // P1-2: interrupt MUST abort the in-flight compaction stream immediately!
                self.cancel_conversation(conversation_id).await;
                return None;
            }
            if let Some(res) = rx.borrow().clone() {
                return res.ok().flatten();
            }
            tokio::select! {
                biased;
                _ = c_rx.changed() => {
                    if *c_rx.borrow() {
                        self.cancel_conversation(conversation_id).await;
                        return None;
                    }
                }
                _ = i_rx.changed() => {
                    if *i_rx.borrow() {
                        self.cancel_conversation(conversation_id).await;
                        return None;
                    }
                }
                changed = rx.changed() => {
                    if changed.is_err() {
                        return None;
                    }
                }
            }
        }
    }

    /// Explicit host-triggered compaction (pre-validates all options before preempting any
    /// in-flight default background compaction or emitting `compaction_started`).
    pub(crate) async fn run_manual(
        &self,
        session: &Arc<SessionCore>,
        conversation_id: &str,
        options: Option<CompactOptions>,
    ) -> Result<Option<Value>> {
        let should_preempt_bg =
            Self::validate_manual_options(session, conversation_id, options.as_ref())?;
        if should_preempt_bg {
            let preempt_handle = {
                let mut g = self.in_flight.lock().unwrap();
                if g.get(conversation_id)
                    .is_some_and(|e| e.is_background_default)
                {
                    g.remove(conversation_id).map(|e| e.handle)
                } else {
                    None
                }
            };
            if let Some(h) = preempt_handle {
                h.abort();
                let _ = h.await;
            }
        }

        let mut rx = self.start_or_join(session, conversation_id, "manual", options);
        loop {
            if let Some(res) = rx.borrow().clone() {
                return res;
            }
            if rx.changed().await.is_err() {
                return Ok(None);
            }
        }
    }

    /// Cancel any in-flight compaction for `conversation_id` (P2-8).
    pub(crate) async fn cancel_conversation(&self, conversation_id: &str) {
        let entry = self.in_flight.lock().unwrap().remove(conversation_id);
        if let Some(e) = entry {
            e.handle.abort();
            let _ = e.handle.await;
        }
    }

    pub(crate) async fn close(&self) {
        let handles: Vec<tokio::task::JoinHandle<()>> = {
            let mut guard = self.in_flight.lock().unwrap();
            guard.drain().map(|(_, e)| e.handle).collect()
        };
        for h in handles {
            h.abort();
            let _ = h.await;
        }
    }
}
