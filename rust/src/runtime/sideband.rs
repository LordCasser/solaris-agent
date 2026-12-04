//! Layer 3 sideband: non-intrusive dual-mode (`Inherit | Disabled`) model sampling
//! and quadruple-CAS [`SidebandCommit`].
//!
//! Guarantees:
//! 1. 100% Prefix KV Cache parity: reuses exact system prompt, `provider_tool_receipt_messages`
//!    projection, and `lockedTools` + `toolChoice: "none"` (omitting `toolChoice` when empty).
//! 2. Captures closed boundary `snapshotSeq`, `branchId`, `activeBranchId`, `closed_msgs`, and
//!    `stagedBackfills` in ONE atomic commit-lock acquisition (zero compaction TOCTOU race).
//! 3. Enforces `profile.models.allowed` & `reasoningEfforts` on optional overrides while allowing
//!    `profile.context.compaction.model` from catalog without inheriting incompatible effort.
//! 4. Persists attempt usage BEFORE `output_schema` validation so schema errors never lose usage.
//! 5. Executes `on_complete` OUTSIDE the commit lock, seals immediately, then CAS-commits checking
//!    `branchId`, `activeBranchId`, `lifecycle != "closed"`, `generation`, `snapshotSeq`, and bounds.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

use crate::definitions::provider::{
    model_binding_hash, resolve_effective_provider, strip_model_transport_overrides,
};
use crate::definitions::{
    BoxFuture, ProfileDefinition, ResolvedModelRetry, SidebandToolsMode, resolve_model_retry,
};
use crate::errors::{Error, Result};
use crate::llm::attempt::{
    PartialUsage, build_attempt_retry_event, compute_retry_delay_ms, is_retryable_model_error,
    run_model_attempt,
};
use crate::llm::transport_diagnostics::public_diagnostics;
use crate::records::attempt::{attempt_change, request_change};
use crate::records::conversation::{
    compaction_change, conversation_change, load_compaction_view,
};
use crate::runtime::context::messages::{
    assemble_system_prompt, build_model_messages_for_model, fold_tool_history_to_text,
};
use crate::runtime::context::request::{build_request_record, build_wire_payload};
use crate::runtime::context::selection::{
    ContextBudget, entry_supported_efforts, lookup_catalog_model, resolve_context_budget,
    resolve_effective_effort, validate_model_for_profile,
};
use crate::runtime::host::SessionCore;
use crate::runtime::tools::image_artifact::model_supports_image;
use crate::runtime::tools::registry::evaluate_conversation_tools;
use crate::runtime::tools::schema::argument_violation;
use crate::surface::EffectiveSurface;
use crate::surface::skills::{evaluate_skill_disclosure, load_active_skills};
use crate::util::ids::new_ref;
use crate::util::time::now;

// ==================== SidebandCommit ====================

struct CommitInner {
    synthetic_exchanges: Vec<Value>,
    compaction_view: Option<Value>,
    meta_updates: BTreeMap<String, Value>,
}

/// Bounded mutation collector handed to sideband `on_complete` callbacks.
/// Callbacks run OUTSIDE the session commit lock; mutations are flushed
/// atomically inside the commit lock ONLY after `on_complete` returns and `seal()` runs.
pub struct SidebandCommit {
    target_closed: bool,
    sealed: AtomicBool,
    inner: Mutex<CommitInner>,
}

impl SidebandCommit {
    pub(crate) fn new(target_closed: bool) -> Self {
        Self {
            target_closed,
            sealed: AtomicBool::new(false),
            inner: Mutex::new(CommitInner {
                synthetic_exchanges: Vec::new(),
                compaction_view: None,
                meta_updates: BTreeMap::new(),
            }),
        }
    }

    pub(crate) fn seal(&self) {
        self.sealed.store(true, Ordering::SeqCst);
    }

    pub fn record_synthetic_exchange(&self, exchange: Value) -> Result<()> {
        if self.sealed.load(Ordering::SeqCst) {
            return Err(Error::new("sideband-sealed", 409));
        }
        if self.target_closed {
            // Read-only sideband on closed conversations performs zero writeback!
            return Ok(());
        }
        self.inner
            .lock()
            .unwrap()
            .synthetic_exchanges
            .push(exchange);
        Ok(())
    }

    pub fn commit_compaction_view(&self, view: Value) -> Result<()> {
        if self.sealed.load(Ordering::SeqCst) {
            return Err(Error::new("sideband-sealed", 409));
        }
        if self.target_closed {
            return Ok(());
        }
        self.inner.lock().unwrap().compaction_view = Some(view);
        Ok(())
    }

    pub fn set_conversation_meta(&self, key: impl Into<String>, value: Value) -> Result<()> {
        if self.sealed.load(Ordering::SeqCst) {
            return Err(Error::new("sideband-sealed", 409));
        }
        let key = key.into();
        if key.is_empty() {
            return Err(Error::new("invalid-metadata", 400));
        }
        if self.target_closed {
            return Ok(());
        }
        self.inner.lock().unwrap().meta_updates.insert(key, value);
        Ok(())
    }

    pub(crate) fn take_mutations(&self) -> (Vec<Value>, Option<Value>, BTreeMap<String, Value>) {
        let mut g = self.inner.lock().unwrap();
        let ex = std::mem::take(&mut g.synthetic_exchanges);
        let cv = g.compaction_view.take();
        let meta = std::mem::take(&mut g.meta_updates);
        (ex, cv, meta)
    }
}

// ==================== Sideband Execution ====================

pub type SidebandCompleteFn =
    Arc<dyn Fn(Value, Arc<SidebandCommit>) -> BoxFuture<Result<()>> + Send + Sync>;

pub(crate) struct SidebandCaptureContext<'a> {
    pub conv: &'a Value,
    pub profile: &'a ProfileDefinition,
    pub closed_msgs: &'a [Value],
    pub comp_view: Option<&'a Value>,
    pub snapshot_seq: u64,
    pub target_closed: bool,
}

pub(crate) type DirectiveBuilderFn =
    Arc<dyn Fn(&SidebandCaptureContext<'_>) -> Option<String> + Send + Sync>;

#[derive(Clone)]
pub struct SidebandOptions {
    pub directive_prompt: String,
    pub purpose: String,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub max_output_tokens: Option<u64>,
    pub output_schema: Option<Value>,
    /// Controls whether sideband inherits main conversation tools + `tool_choice: "none"`
    /// (`Inherit`, default) or omits `tools`/`tool_choice` and folds tool history to text (`Disabled`).
    pub tools_mode: SidebandToolsMode,
    pub on_complete: Option<SidebandCompleteFn>,
    pub(crate) directive_builder: Option<DirectiveBuilderFn>,
    pub(crate) cancel: Option<tokio::sync::watch::Receiver<bool>>,
}

impl SidebandOptions {
    pub fn new(directive_prompt: impl Into<String>) -> Self {
        Self {
            directive_prompt: directive_prompt.into(),
            purpose: "sideband".to_owned(),
            model: None,
            effort: None,
            max_output_tokens: None,
            output_schema: None,
            tools_mode: SidebandToolsMode::Inherit,
            on_complete: None,
            directive_builder: None,
            cancel: None,
        }
    }

    pub fn with_tools_mode(mut self, tools_mode: SidebandToolsMode) -> Self {
        self.tools_mode = tools_mode;
        self
    }
}

fn extract_json_candidate(text: &str) -> std::result::Result<Value, serde_json::Error> {
    let trimmed = text.trim();
    if trimmed.starts_with("```") {
        let lines: Vec<&str> = trimmed.lines().collect();
        if lines.len() >= 2 && lines.last().is_some_and(|l| l.trim().starts_with("```")) {
            let inner = lines[1..lines.len() - 1].join("\n");
            return serde_json::from_str(inner.trim());
        }
    }
    serde_json::from_str(trimmed)
}

/// Default output token ceiling for `purpose == "compaction"` when neither manual nor profile
/// `compaction.maxOutputTokens` is configured:
/// `min(32_768, entry.maxOutputTokens, max(1_024, floor(entry.contextTokens / 4)))`.
pub(crate) fn default_compaction_max_output_tokens(entry: &Value) -> u64 {
    let entry_max = entry["maxOutputTokens"].as_u64().unwrap_or(4096);
    let ctx_tokens = entry["contextTokens"].as_u64().unwrap_or(128_000);
    let quarter_ctx = (ctx_tokens / 4).max(1_024);
    32_768u64.min(entry_max).min(quarter_ctx).max(1)
}

fn has_compact_span(comp_view: Option<&Value>) -> bool {
    comp_view
        .and_then(|v| v["entries"].as_array())
        .is_some_and(|arr| arr.iter().any(|e| e["kind"].as_str() == Some("compact")))
}

struct SidebandSnapshot {
    provider: Value,
    entry: Value,
    model_key: String,
    model_binding_hash: String,
    budget: ContextBudget,
    payload: Value,
    snapshot_seq: u64,
    closed_end: u64,
    closed_msgs: Vec<Value>,
    comp_view: Option<Value>,
    target_closed: bool,
    branch_id: String,
    active_branch_id: String,
    stream_idle_timeout_ms: Option<u64>,
    model_retry: ResolvedModelRetry,
}

pub(crate) async fn run_sideband(
    core: &Arc<SessionCore>,
    conversation_id: &str,
    opts: SidebandOptions,
) -> Result<Option<Value>> {
    if opts.directive_builder.is_none() && opts.directive_prompt.trim().is_empty() {
        return Err(
            Error::new("invalid-sideband", 400).with_details(json!({"field": "directivePrompt"})),
        );
    }
    let purpose = if opts.purpose.is_empty() {
        "sideband".to_owned()
    } else {
        opts.purpose
    };

    // 1. Capture consistent closed snapshot synchronously in ONE commit lock acquisition!
    let snap_opt = core.with_state(|st| -> Result<Option<SidebandSnapshot>> {
        let conv = st.get_conversation(conversation_id).ok_or_else(|| {
            Error::new("conversation-not-found", 404)
                .with_details(json!({"conversationId": conversation_id}))
        })?;
        let surface_snap = core.surface_snapshot();
        let eff_surface = EffectiveSurface::from_single(Arc::clone(&surface_snap));
        let profile_key = conv["profileKey"].as_str().unwrap_or_default();
        let profile = surface_snap.profiles.get(profile_key).ok_or_else(|| {
            Error::new("profile-not-found", 404).with_details(json!({"profileId": profile_key}))
        })?;
        let active_binding = &conv["activeBinding"];
        let comp_cfg = profile.context.as_ref().and_then(|c| c.compaction.as_ref());
        let comp_override_model = comp_cfg.and_then(|c| c.model.as_deref());

        let chosen_model = opts
            .model
            .clone()
            .or_else(|| active_binding["model"].as_str().map(str::to_owned))
            .unwrap_or_else(|| profile.models.default.clone());

        let (provider, entry, resolved_max_out, chosen_effort, active_binding_hash) =
            if purpose == "compaction" {
                let is_profile_comp_model = comp_override_model == Some(chosen_model.as_str());
                let (p, e) = if is_profile_comp_model {
                    lookup_catalog_model(&surface_snap.providers, &chosen_model)?
                } else {
                    let (p, e, _) = validate_model_for_profile(
                        profile,
                        &surface_snap.providers,
                        &chosen_model,
                        None,
                        None,
                    )?;
                    (p, e)
                };
                let bh = model_binding_hash(&chosen_model, p, e);
                let supported_efforts = entry_supported_efforts(e);
                let resolved_effort = if let Some(ref eff) = opts.effort {
                    if eff.is_empty() || !supported_efforts.iter().any(|s| s == eff) {
                        return Err(Error::new("effort-not-allowed", 400).with_details(json!({
                            "effort": eff,
                            "model": chosen_model,
                            "supportedEfforts": supported_efforts,
                        })));
                    }
                    Some(eff.clone())
                } else if let Some(ref pe) = comp_cfg.and_then(|c| c.effort.as_ref()) {
                    if supported_efforts.iter().any(|s| s == *pe) {
                        Some((*pe).clone())
                    } else {
                        None
                    }
                } else {
                    None
                };
                let emax = e["maxOutputTokens"].as_u64().unwrap_or(4096);
                let resolved_max = if let Some(m) = opts.max_output_tokens {
                    if m < 1 || m > emax {
                        return Err(Error::new("invalid-sampling", 400).with_details(json!({
                            "field": "maxOutputTokens",
                            "maxOutputTokens": m,
                            "limit": emax,
                        })));
                    }
                    m
                } else if let Some(pm) = comp_cfg.and_then(|c| c.max_output_tokens) {
                    pm.min(emax).max(1)
                } else {
                    default_compaction_max_output_tokens(e)
                };
                (
                    resolve_effective_provider(p, e),
                    strip_model_transport_overrides(e),
                    resolved_max,
                    resolved_effort,
                    bh,
                )
            } else {
                let chosen_effort = if let Some(ref e) = opts.effort {
                    Some(e.clone())
                } else {
                    resolve_effective_effort(active_binding).map(str::to_owned)
                };
                let chosen_max_out = opts
                    .max_output_tokens
                    .or_else(|| active_binding["maxOutputTokens"].as_u64());
                let (p, e, rm) = validate_model_for_profile(
                    profile,
                    &surface_snap.providers,
                    &chosen_model,
                    chosen_effort.as_deref(),
                    chosen_max_out,
                )?;
                let bh = model_binding_hash(&chosen_model, p, e);
                (
                    resolve_effective_provider(p, e),
                    strip_model_transport_overrides(e),
                    rm,
                    chosen_effort,
                    bh,
                )
            };

        let budget = resolve_context_budget(profile, &entry, resolved_max_out);
        let ws = st.journal.working_set();
        let comp_view = load_compaction_view(ws, conversation_id);
        let closed_end = st.journal.closed_boundary_index(conversation_id);
        let raw_msgs = st
            .journal
            .load_conversation_active_window_messages(conversation_id, comp_view.as_ref())?;
        let closed_msgs: Vec<Value> = raw_msgs
            .into_iter()
            .filter(|m| m["index"].as_u64().unwrap_or(u64::MAX) < closed_end)
            .collect();
        let staged: Vec<Value> = conv["stagedBackfills"]
            .as_array()
            .cloned()
            .unwrap_or_default();

        let target_closed = st.is_conv_record_closed_or_closing(conversation_id, &conv);
        let prompt_text = if let Some(ref builder) = opts.directive_builder {
            let cap = SidebandCaptureContext {
                conv: &conv,
                profile,
                closed_msgs: &closed_msgs,
                comp_view: comp_view.as_ref(),
                snapshot_seq: st.journal.seq(),
                target_closed,
            };
            let Some(built) = builder(&cap) else {
                return Ok(None);
            };
            if built.trim().is_empty() {
                return Err(Error::new("invalid-sideband", 400)
                    .with_details(json!({"field": "directivePrompt"})));
            }
            built
        } else {
            opts.directive_prompt.clone()
        };

        let sess_ov = st.session_overrides();
        let has_bg = core.background_tasks().has_active_for_conversation(conversation_id);
        let assembled = evaluate_conversation_tools(
            &eff_surface,
            profile,
            &conv,
            &sess_ov,
            &st.memory_overrides,
            &st.journal,
            has_compact_span(comp_view.as_ref()),
            has_bg,
        );
        let loaded_skill_ids: Vec<String> = active_binding["loadedSkills"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect();
        let loaded_skills = load_active_skills(
            &loaded_skill_ids,
            Some(profile),
            eff_surface.skills(),
        );
        // Prefix parity for `Inherit`; `Disabled` sideband omits extra skill search catalog text.
        let catalog_text = if opts.tools_mode == SidebandToolsMode::Disabled {
            None
        } else {
            evaluate_skill_disclosure(Some(profile), &loaded_skill_ids, eff_surface.skills())
                .catalog_text
        };
        let system_prompt = assemble_system_prompt(
            profile,
            eff_surface.workspace_instructions(),
            active_binding,
            &assembled.tools,
            &loaded_skills,
            catalog_text.as_deref(),
            assembled.can_spawn,
            assembled.can_configure,
            assembled.can_manage_children,
            assembled.can_comm,
            assembled.has_submit_output,
            assembled.has_ask_user,
            assembled.has_search_tools,
            assembled.scheduling_limit,
        );

        let mut wire_messages = build_model_messages_for_model(
            &system_prompt,
            &closed_msgs,
            comp_view.as_ref(),
            &staged,
            &[],
            Some(core.artifacts_dir()),
            model_supports_image(&entry),
            Some(&chosen_model),
            Some(&active_binding_hash),
        )?;
        if opts.tools_mode == SidebandToolsMode::Disabled {
            wire_messages = fold_tool_history_to_text(wire_messages);
        }
        wire_messages.push(json!({"role": "user", "content": prompt_text}));

        let response_format = opts.output_schema.as_ref().map(|schema| {
            json!({
                "type": "json_schema",
                "json_schema": {
                    "name": format!("sideband_{purpose}"),
                    "strict": true,
                    "schema": schema,
                }
            })
        });

        let (payload_tools, payload_tool_choice) = match opts.tools_mode {
            SidebandToolsMode::Disabled => (None, None),
            SidebandToolsMode::Inherit => {
                let has_tools = !assembled.wire_tools.is_empty();
                (
                    if has_tools {
                        Some(assembled.wire_tools)
                    } else {
                        None
                    },
                    if has_tools { Some("none") } else { None },
                )
            }
        };
        let payload = build_wire_payload(
            &entry,
            wire_messages,
            payload_tools,
            resolved_max_out,
            chosen_effort.as_deref(),
            payload_tool_choice,
            response_format,
            Some(&chosen_model),
            Some(&active_binding_hash),
        );

        let branch_id = st
            .journal
            .working_set()
            .get("current")
            .and_then(|c| c["branchId"].as_str())
            .unwrap_or_default()
            .to_owned();
        let active_branch_id = conv["activeBranchId"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let eff_limits = st.effective_limits(profile);

        Ok(Some(SidebandSnapshot {
            provider,
            entry,
            model_key: chosen_model,
            model_binding_hash: active_binding_hash,
            budget,
            payload,
            snapshot_seq: st.journal.seq(),
            closed_end,
            closed_msgs,
            comp_view,
            target_closed,
            branch_id,
            active_branch_id,
            stream_idle_timeout_ms: eff_limits.stream_idle_timeout_ms,
            model_retry: resolve_model_retry(eff_limits.model_retry.as_ref()),
        }))
    })?;

    let Some(snap) = snap_opt else {
        return Ok(None);
    };

    let mut cancel_rx = opts.cancel;
    if cancel_rx.as_ref().is_some_and(|crx| *crx.borrow()) {
        return Err(Error::new("cancelled", 499));
    }

    async fn wait_cancel(crx: &mut tokio::sync::watch::Receiver<bool>) {
        while !*crx.borrow_and_update() {
            if crx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    // 2. Execute model call OUTSIDE commit lock (with bounded in-step retry loop)!
    let req_ref = new_ref();
    let cred_ref = snap.provider["auth"]["credentialRef"]
        .as_str()
        .unwrap_or_default()
        .to_owned();

    // RAII drop guard: armed ONLY while `attempt:<ref>:<k>` is live `pending`.
    // Disarmed BEFORE committing terminal `:k` and kept disarmed throughout backoff sleep
    // so future Drop during sleep NEVER corrupts `:k` or writes phantom `:(k+1)`.
    struct SidebandCancelGuard {
        core: Arc<SessionCore>,
        req_ref: String,
        cid: String,
        purpose: String,
        model_key: String,
        attempt_number: AtomicU64,
        armed: AtomicBool,
        started_at: Mutex<String>,
        partial_usage: Mutex<Arc<Mutex<PartialUsage>>>,
    }
    impl Drop for SidebandCancelGuard {
        fn drop(&mut self) {
            if self.armed.swap(false, Ordering::SeqCst) {
                let attempt_num = self.attempt_number.load(Ordering::SeqCst);
                let started = self
                    .started_at
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let (p_usage, p_ff) = self
                    .partial_usage
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .snapshot();
                let _ = self.core.with_state_for_shutdown(|st| {
                    let mut rec = json!({
                        "requestRef": self.req_ref,
                        "number": attempt_num,
                        "status": "cancelled",
                        "conversationId": self.cid,
                        "purpose": self.purpose,
                        "model": self.model_key,
                        "error": {"code": "cancelled"},
                        "createdAt": started,
                        "finishedAt": now(),
                    });
                    if let Some(ref u) = p_usage {
                        rec["usage"] = u.clone();
                    }
                    if !p_ff.is_empty() {
                        rec["finalFields"] = json!(p_ff);
                    }
                    st.commit_accounting_changes(&[attempt_change(rec)])
                });
            }
        }
    }
    let cancel_guard = SidebandCancelGuard {
        core: Arc::clone(core),
        req_ref: req_ref.clone(),
        cid: conversation_id.to_owned(),
        purpose: purpose.clone(),
        model_key: snap.model_key.clone(),
        attempt_number: AtomicU64::new(1),
        armed: AtomicBool::new(false),
        started_at: Mutex::new(String::new()),
        partial_usage: Mutex::new(Arc::new(Mutex::new(PartialUsage::default()))),
    };

    let mut attempt_number: u64 = 1;
    let (outcome, succeeded_attempt_number, succeeded_started_at) = loop {
        if cancel_rx.as_ref().is_some_and(|crx| *crx.borrow()) {
            return Err(Error::new("cancelled", 499));
        }

        // Re-resolve credentials before EVERY attempt (supports key rotation mid-retry).
        let secret = if let Some(ref mut crx) = cancel_rx {
            let fut = core.resolve_credential(&cred_ref);
            tokio::select! {
                biased;
                _ = wait_cancel(crx) => return Err(Error::new("cancelled", 499)),
                res = fut => res?,
            }
        } else {
            core.resolve_credential(&cred_ref).await?
        };
        if cancel_rx.as_ref().is_some_and(|crx| *crx.borrow()) {
            return Err(Error::new("cancelled", 499));
        }

        let started_at = now();
        let partial_usage = Arc::new(Mutex::new(PartialUsage::default()));
        cancel_guard
            .attempt_number
            .store(attempt_number, Ordering::SeqCst);
        *cancel_guard
            .started_at
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = started_at.clone();
        *cancel_guard
            .partial_usage
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Arc::clone(&partial_usage);

        // Commit `request:<ref>` + `attempt:<ref>:1` on attempt 1;
        // ONLY `attempt:<ref>:<k>` on attempt >= 2 (never rewrite `request:<ref>`).
        core.with_state(|st| -> Result<()> {
            let att_rec = json!({
                "requestRef": req_ref,
                "number": attempt_number,
                "status": "pending",
                "conversationId": conversation_id,
                "purpose": purpose,
                "model": snap.model_key,
                "createdAt": started_at,
            });
            if attempt_number == 1 {
                let req_rec = build_request_record(
                    &req_ref,
                    &purpose,
                    json!({"conversationId": conversation_id, "snapshotSeq": snap.snapshot_seq}),
                    &snap.model_key,
                    snap.provider["id"].as_str().unwrap_or_default(),
                    &snap.payload,
                    &snap.budget,
                    &started_at,
                    Some(&snap.model_binding_hash),
                );
                st.commit_accounting_changes(&[request_change(req_rec), attempt_change(att_rec)])?;
            } else {
                st.commit_accounting_changes(&[attempt_change(att_rec)])?;
            }
            Ok(())
        })?;
        // Arm immediately (zero `.await` between commit and arm).
        cancel_guard.armed.store(true, Ordering::SeqCst);

        let partial_usage_cb = Arc::clone(&partial_usage);
        let on_sb_event = move |ev: &Value| {
            partial_usage_cb
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .record_event(ev);
        };
        let attempt_fut = run_model_attempt(
            core.protocol(),
            &snap.provider,
            &snap.entry,
            &snap.payload,
            &secret,
            snap.stream_idle_timeout_ms,
            Some(&on_sb_event),
        );
        let outcome_res = if let Some(ref mut crx) = cancel_rx {
            if *crx.borrow() {
                Err(Error::new("cancelled", 499))
            } else {
                tokio::select! {
                    biased;
                    _ = wait_cancel(crx) => Err(Error::new("cancelled", 499)),
                    res = attempt_fut => res,
                }
            }
        } else {
            attempt_fut.await
        };

        match outcome_res {
            Ok(o) => {
                // Disarm BEFORE committing terminal succeeded attempt!
                cancel_guard.armed.store(false, Ordering::SeqCst);
                if cancel_rx.as_ref().is_some_and(|crx| *crx.borrow()) {
                    let _ = core.with_state_for_shutdown(|st| {
                        let mut rec = json!({
                            "requestRef": req_ref,
                            "number": attempt_number,
                            "status": "cancelled",
                            "conversationId": conversation_id,
                            "purpose": purpose,
                            "model": snap.model_key,
                            "error": {"code": "cancelled"},
                            "createdAt": started_at,
                            "finishedAt": now(),
                        });
                        if o.usage.as_object().is_some_and(|m| !m.is_empty()) {
                            rec["usage"] = o.usage.clone();
                        }
                        if !o.final_fields.is_empty() {
                            rec["finalFields"] = json!(o.final_fields);
                        }
                        st.commit_accounting_changes(&[attempt_change(rec)])
                    });
                    return Err(Error::new("cancelled", 499));
                }
                break (o, attempt_number, started_at);
            }
            Err(err) => {
                // Disarm BEFORE committing terminal failed/cancelled attempt!
                cancel_guard.armed.store(false, Ordering::SeqCst);
                let (p_usage, p_ff) = partial_usage
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .snapshot();
                let is_cancelled =
                    err.code == "cancelled" || cancel_rx.as_ref().is_some_and(|crx| *crx.borrow());
                let status = if is_cancelled { "cancelled" } else { "failed" };
                let err_code = if is_cancelled { "cancelled" } else { &err.code };
                let sanitized_details = if !is_cancelled && err.is_model_error {
                    public_diagnostics(&err.code, err.details.as_ref())
                } else {
                    None
                };
                let commit_seq = core
                    .with_state_for_shutdown(|st| {
                        let mut err_obj = json!({"code": err_code});
                        if let Some(ref d) = sanitized_details {
                            err_obj["details"] = d.clone();
                        }
                        let mut rec = json!({
                            "requestRef": req_ref,
                            "number": attempt_number,
                            "status": status,
                            "conversationId": conversation_id,
                            "purpose": purpose,
                            "model": snap.model_key,
                            "error": err_obj,
                            "createdAt": started_at,
                            "finishedAt": now(),
                        });
                        if let Some(ref u) = p_usage {
                            rec["usage"] = u.clone();
                        }
                        if !p_ff.is_empty() {
                            rec["finalFields"] = json!(p_ff);
                        }
                        st.commit_accounting_changes(&[attempt_change(rec)])
                    })
                    .ok();

                if is_cancelled {
                    return Err(Error::new("cancelled", 499));
                }
                let can_retry = is_retryable_model_error(&err)
                    && attempt_number < u64::from(snap.model_retry.max_attempts)
                    && cancel_rx.as_ref().is_none_or(|crx| !*crx.borrow());
                if !can_retry {
                    return Err(err);
                }

                let delay_ms =
                    compute_retry_delay_ms(&snap.model_retry, attempt_number, err.retry_after_ms);
                // Emit `attempt_retry` strictly AFTER failed attempt commits (so partial `usage`
                // emits BEFORE `attempt_retry`) and ONLY while open; omit `turnId`, `hadDelta = false`.
                if let Some(cseq) = commit_seq {
                    core.emit_watch_if_open(build_attempt_retry_event(
                        cseq,
                        conversation_id,
                        None,
                        &req_ref,
                        &purpose,
                        &snap.model_key,
                        attempt_number,
                        snap.model_retry.max_attempts,
                        delay_ms,
                        &err.code,
                        false,
                        err.details.as_ref(),
                    ));
                }

                // Backoff sleep (cancel_guard remains DISARMED throughout!).
                if delay_ms > 0 {
                    let sleep_fut = tokio::time::sleep(Duration::from_millis(delay_ms));
                    if let Some(ref mut crx) = cancel_rx {
                        tokio::select! {
                            biased;
                            _ = wait_cancel(crx) => return Err(Error::new("cancelled", 499)),
                            _ = sleep_fut => {}
                        }
                    } else {
                        sleep_fut.await;
                    }
                }
                if cancel_rx.as_ref().is_some_and(|crx| *crx.borrow()) {
                    return Err(Error::new("cancelled", 499));
                }

                attempt_number += 1;
            }
        }
    };

    let finished_at = now();

    // P1-11 / R2-P1-1: Persist succeeded request/attempt usage via accounting append BEFORE output_schema validation!
    core.with_state(|st| -> Result<()> {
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
            "conversationId": conversation_id,
            "purpose": purpose,
            "model": snap.model_key,
            "text": outcome.text,
            "blocks": outcome.blocks,
            "stop": outcome.stop,
            "usage": outcome.usage,
            "createdAt": succeeded_started_at,
            "finishedAt": finished_at,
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

    let mut parsed_output: Option<Value> = None;
    if let Some(ref schema) = opts.output_schema {
        let candidate = extract_json_candidate(&outcome.text).map_err(|_| {
            Error::new("invalid-output", 400).with_details(json!({
                "reason": "sideband-json-parse-failed",
                "stopReason": outcome.stop,
            }))
        })?;
        if let Some(v) = argument_violation(schema, &candidate, "$") {
            return Err(Error::new("invalid-output", 400).with_details(json!({
                "field": v.field,
                "message": v.message,
                "stopReason": outcome.stop,
            })));
        }
        parsed_output = Some(candidate);
    }

    let mut cb_result = json!({
        "requestRef": req_ref,
        "snapshotSeq": snap.snapshot_seq,
        "closedMessageCount": snap.closed_end,
        "closedMessages": snap.closed_msgs,
        "existingCompactionView": snap.comp_view,
        "text": outcome.text,
        "blocks": outcome.blocks,
        "stop": outcome.stop,
        "usage": outcome.usage,
    });
    if let Some(out) = parsed_output {
        cb_result["output"] = out;
    }

    // 3. Invoke on_complete OUTSIDE commit lock, seal immediately, then strict CAS-commit!
    let commit = Arc::new(SidebandCommit::new(snap.target_closed));
    if let Some(cb) = opts.on_complete {
        let cb_res = cb(cb_result.clone(), Arc::clone(&commit)).await;
        commit.seal();
        cb_res?;
    } else {
        commit.seal();
    }

    let (exchanges, comp_view_opt, meta_updates) = commit.take_mutations();
    let mut compaction_committed = false;
    if !exchanges.is_empty() || comp_view_opt.is_some() || !meta_updates.is_empty() {
        core.with_state(|st| -> Result<()> {
            let live_branch = st
                .journal
                .working_set()
                .get("current")
                .and_then(|c| c["branchId"].as_str())
                .unwrap_or_default();
            if live_branch != snap.branch_id {
                return Ok(());
            }
            let Some(live) = st.get_conversation(conversation_id) else {
                return Ok(());
            };
            if st.is_conv_record_closed_or_closing(conversation_id, &live) {
                return Ok(());
            }
            if live["activeBranchId"].as_str().unwrap_or_default() != snap.active_branch_id {
                return Ok(());
            }
            let mut changes = Vec::new();
            if !exchanges.is_empty() || !meta_updates.is_empty() {
                let mut updated = live.clone();
                if !exchanges.is_empty() {
                    let mut staged = updated["stagedBackfills"]
                        .as_array()
                        .cloned()
                        .unwrap_or_default();
                    staged.extend(exchanges);
                    updated["stagedBackfills"] = Value::Array(staged);
                }
                if !meta_updates.is_empty() {
                    let mut meta_map = updated
                        .get("meta")
                        .and_then(Value::as_object)
                        .cloned()
                        .unwrap_or_default();
                    for (k, v) in meta_updates {
                        meta_map.insert(k, v);
                    }
                    updated["meta"] = Value::Object(meta_map);
                }
                updated["updatedAt"] = json!(now());
                changes.push(conversation_change(updated));
            }
            let mut did_compact = false;
            if let Some(cv) = comp_view_opt {
                let cur_view = load_compaction_view(st.journal.working_set(), conversation_id);
                let cur_gen = cur_view
                    .as_ref()
                    .and_then(|v| v["generation"].as_u64())
                    .unwrap_or(0);
                let cur_snap = cur_view
                    .as_ref()
                    .and_then(|v| v["snapshotSeq"].as_u64())
                    .unwrap_or(0);
                let new_gen = cv["generation"].as_u64().unwrap_or(1);
                let new_snap = cv["snapshotSeq"].as_u64().unwrap_or(0);
                let covered_idx = cv["coveredThroughMsgIndex"].as_u64().unwrap_or(u64::MAX);
                let live_msg_count = live["messageCount"].as_u64().unwrap_or(0);
                if new_gen > cur_gen && new_snap >= cur_snap && covered_idx < live_msg_count {
                    changes.push(compaction_change(conversation_id, cv));
                    did_compact = true;
                }
            }
            if !changes.is_empty() {
                st.commit_changes(&changes)?;
                compaction_committed = did_compact;
            }
            Ok(())
        })?;
    }

    if let Some(obj) = cb_result.as_object_mut() {
        obj.remove("closedMessages");
        obj.remove("existingCompactionView");
        obj.insert("compactionCommitted".to_owned(), json!(compaction_committed));
    }
    Ok(Some(cb_result))
}
