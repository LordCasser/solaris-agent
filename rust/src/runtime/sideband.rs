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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};

use crate::definitions::{BoxFuture, ProfileDefinition, SidebandToolsMode};
use crate::errors::{Error, Result};
use crate::llm::attempt::run_model_attempt;
use crate::records::attempt::{attempt_change, request_change};
use crate::records::conversation::{
    compaction_change, conversation_change, load_compaction_view,
};
use crate::runtime::context::messages::{
    assemble_system_prompt, build_model_messages_for_model, fold_tool_history_to_text,
};
use crate::runtime::context::request::{build_request_record, build_wire_payload};
use crate::runtime::context::selection::{
    ContextBudget, lookup_catalog_model, resolve_context_budget, validate_model_for_profile,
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

fn has_compact_span(comp_view: Option<&Value>) -> bool {
    comp_view
        .and_then(|v| v["entries"].as_array())
        .is_some_and(|arr| arr.iter().any(|e| e["kind"].as_str() == Some("compact")))
}

struct SidebandSnapshot {
    provider: Value,
    entry: Value,
    model_key: String,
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
        let comp_override_model = profile
            .context
            .as_ref()
            .and_then(|c| c.compaction.as_ref())
            .and_then(|c| c.model.as_deref());

        let chosen_model = opts
            .model
            .clone()
            .or_else(|| active_binding["model"].as_str().map(str::to_owned))
            .unwrap_or_else(|| profile.models.default.clone());
        let is_compaction_override =
            purpose == "compaction" && comp_override_model == Some(chosen_model.as_str());

        let chosen_effort = if let Some(ref e) = opts.effort {
            Some(e.clone())
        } else if is_compaction_override {
            None
        } else if active_binding.as_object().is_some_and(|m| m.contains_key("effort")) {
            active_binding["effort"].as_str().map(str::to_owned)
        } else {
            profile.models.default_effort.clone()
        };
        let chosen_max_out = if purpose == "compaction" {
            opts.max_output_tokens
        } else {
            opts.max_output_tokens
                .or_else(|| active_binding["maxOutputTokens"].as_u64())
        };

        let (provider, entry, resolved_max_out) = if is_compaction_override {
            let (p, e) = lookup_catalog_model(&surface_snap.providers, &chosen_model)?;
            let emax = e["maxOutputTokens"].as_u64().unwrap_or(4096);
            let rm = chosen_max_out.unwrap_or_else(|| 4_096.min(emax)).min(emax);
            if let Some(ref eff) = chosen_effort {
                let supported = e
                    .get("reasoningEfforts")
                    .and_then(Value::as_array)
                    .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(eff.as_str())));
                if !supported {
                    return Err(Error::new("effort-not-allowed", 400)
                        .with_details(json!({"effort": eff, "model": chosen_model})));
                }
            }
            (p.clone(), e.clone(), rm)
        } else {
            let (p, e, rm) = validate_model_for_profile(
                profile,
                &surface_snap.providers,
                &chosen_model,
                chosen_effort.as_deref(),
                chosen_max_out,
            )?;
            let emax = e["maxOutputTokens"].as_u64().unwrap_or(4096);
            let final_rm = if purpose == "compaction" && opts.max_output_tokens.is_none() {
                4_096.min(emax)
            } else {
                rm
            };
            (p.clone(), e.clone(), final_rm)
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

        let prompt_text = if let Some(ref builder) = opts.directive_builder {
            let cap = SidebandCaptureContext {
                conv: &conv,
                profile,
                closed_msgs: &closed_msgs,
                comp_view: comp_view.as_ref(),
                snapshot_seq: st.journal.seq(),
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
            budget,
            payload,
            snapshot_seq: st.journal.seq(),
            closed_end,
            closed_msgs,
            comp_view,
            target_closed: conv["lifecycle"].as_str() == Some("closed"),
            branch_id,
            active_branch_id,
            stream_idle_timeout_ms: eff_limits.stream_idle_timeout_ms,
        }))
    })?;

    let Some(snap) = snap_opt else {
        return Ok(None);
    };

    if let Some(ref crx) = opts.cancel
        && *crx.borrow()
    {
        return Err(Error::new("cancelled", 499));
    }

    // 2. Execute model call OUTSIDE commit lock!
    let req_ref = new_ref();
    let cred_ref = snap.provider["auth"]["credentialRef"]
        .as_str()
        .unwrap_or_default();
    let secret = core.resolve_credential(cred_ref).await?;
    if let Some(ref crx) = opts.cancel
        && *crx.borrow()
    {
        return Err(Error::new("cancelled", 499));
    }
    let started_at = now();

    core.with_state(|st| -> Result<()> {
        let req_rec = build_request_record(
            &req_ref,
            &purpose,
            json!({"conversationId": conversation_id, "snapshotSeq": snap.snapshot_seq}),
            &snap.model_key,
            snap.provider["id"].as_str().unwrap_or_default(),
            &snap.payload,
            &snap.budget,
            &started_at,
        );
        let att_rec = json!({
            "requestRef": req_ref,
            "number": 1,
            "status": "pending",
            "conversationId": conversation_id,
            "purpose": purpose,
            "model": snap.model_key,
            "createdAt": started_at,
        });
        st.commit_accounting_changes(&[request_change(req_rec), attempt_change(att_rec)])?;
        Ok(())
    })?;

    // R2-P2-1: RAII drop guard commits cancelled attempt if the task is aborted mid-flight!
    struct SidebandCancelGuard {
        core: Arc<SessionCore>,
        req_ref: String,
        cid: String,
        purpose: String,
        model_key: String,
        started_at: String,
        settled: bool,
    }
    impl Drop for SidebandCancelGuard {
        fn drop(&mut self) {
            if !self.settled {
                let _ = self.core.with_state_for_shutdown(|st| {
                    st.commit_accounting_changes(&[attempt_change(json!({
                        "requestRef": self.req_ref,
                        "number": 1,
                        "status": "cancelled",
                        "conversationId": self.cid,
                        "purpose": self.purpose,
                        "model": self.model_key,
                        "error": {"code": "cancelled"},
                        "createdAt": self.started_at,
                        "finishedAt": now(),
                    }))])
                });
            }
        }
    }
    let mut cancel_guard = SidebandCancelGuard {
        core: Arc::clone(core),
        req_ref: req_ref.clone(),
        cid: conversation_id.to_owned(),
        purpose: purpose.clone(),
        model_key: snap.model_key.clone(),
        started_at: started_at.clone(),
        settled: false,
    };

    let attempt_fut = run_model_attempt(
        core.protocol(),
        &snap.provider,
        &snap.entry,
        &snap.payload,
        &secret,
        snap.stream_idle_timeout_ms,
        None,
    );
    let outcome_res = if let Some(mut crx) = opts.cancel {
        if *crx.borrow() {
            Err(Error::new("cancelled", 499))
        } else {
            tokio::select! {
                res = attempt_fut => res,
                _ = async {
                    while !*crx.borrow_and_update() {
                        if crx.changed().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    }
                } => Err(Error::new("cancelled", 499)),
            }
        }
    } else {
        attempt_fut.await
    };

    let outcome = match outcome_res {
        Ok(o) => o,
        Err(err) => {
            cancel_guard.settled = true;
            let status = if err.code == "cancelled" {
                "cancelled"
            } else {
                "failed"
            };
            let _ = core.with_state_for_shutdown(|st| {
                st.commit_accounting_changes(&[attempt_change(json!({
                    "requestRef": req_ref,
                    "number": 1,
                    "status": status,
                    "conversationId": conversation_id,
                    "purpose": purpose,
                    "model": snap.model_key,
                    "error": {"code": err.code},
                    "createdAt": started_at,
                    "finishedAt": now(),
                }))])
            });
            return Err(err);
        }
    };

    let finished_at = now();
    cancel_guard.settled = true;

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
            "number": 1,
            "status": "succeeded",
            "responseRef": req_ref,
            "conversationId": conversation_id,
            "purpose": purpose,
            "model": snap.model_key,
            "text": outcome.text,
            "blocks": outcome.blocks,
            "stop": outcome.stop,
            "usage": outcome.usage,
            "createdAt": started_at,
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
            Error::new("invalid-output", 400)
                .with_details(json!({"reason": "sideband-json-parse-failed"}))
        })?;
        if let Some(v) = argument_violation(schema, &candidate, "$") {
            return Err(Error::new("invalid-output", 400)
                .with_details(json!({"field": v.field, "message": v.message})));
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
            if live["lifecycle"].as_str() == Some("closed") {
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
