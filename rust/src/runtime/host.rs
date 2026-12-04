//! Layer 4 runtime session host: commit-locked [`SessionState`], [`SessionCore`],
//! [`WatchEventSink`] event boundary, and atomic [`commit_with_timeline`].
//!
//! All state held here belongs strictly to Layers 0–4 so `runtime/` never depends upward on
//! Layer 5 `observation/`, `session/`, or `server/`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::definitions::{
    CredentialResolverFn, ProfileDefinition, ProfileLimits, ResolveSpawnFn,
};
use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::records::binding::{BINDING_KEY, binding_record};
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, SESSION_OVERRIDES_KEY, conversation_change,
    conversation_key, foreground_conversation_id_from_meta, inbox_change, load_pending_directives,
    message_change, pending_directive_change, root_conversation_id_from_meta, session_meta_change,
};
use crate::records::timeline::{
    BRANCH_PREFIX, CURRENT_KEY, NODE_PREFIX, POINT_PREFIX, branch_record, checked_timeline,
    current_record, new_branch, new_current, new_node, new_point, node_record, point_record,
    with_head,
};
use crate::runtime::collaboration::inbox::load_queued_inbox;
use crate::runtime::scheduler::background::BackgroundTaskManager;
use crate::runtime::tools::records::{call_change, error_content};
use crate::storage::Journal;
use crate::surface::implementation::{
    check_active_branch_referential_integrity, compute_session_implementation_hash,
    extract_active_branch_seeds,
};
use crate::surface::{
    CommitReentrancyGuard, HostSurfaceSnapshot, InFlightToolTracker, OverridesLayer,
};
use crate::util::ids::new_ref;
use crate::util::time::now;

/// Sink boundary implemented by L5 `observation::watch::WatchHub` so L4 runtime commits and
/// execution phases can emit watch events without depending upward on L5.
pub(crate) trait WatchEventSink: Send + Sync {
    fn derive_commit_events(
        &self,
        prev_records: &BTreeMap<String, Value>,
        prev_attempt_statuses: &HashMap<String, String>,
        profiles: Option<&BTreeMap<String, ProfileDefinition>>,
        changes: &[Value],
        commit_seq: u64,
    ) -> Vec<Value>;
    fn emit(&self, event: Value);
    fn emit_many(&self, events: Vec<Value>);
}

/// Append changes alongside timeline node, branch advance, current marker, and optional safePoint (P0-1).
pub(crate) fn commit_with_timeline(
    journal: &mut Journal,
    changes: &[Value],
    kind: &str,
    emit_safe_point: bool,
    initial_branch_id: Option<&str>,
) -> Result<u64> {
    let idx = checked_timeline(journal.working_set())?;
    let next_seq = journal.seq() + 1;
    let node_id = new_ref();
    let mut extra: Vec<Value> = Vec::new();

    if let Some(ref cur) = idx.current {
        let parent_node = idx
            .nodes
            .get(&cur.head)
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let node = new_node(&node_id, Some(parent_node), next_seq)?;
        let cur_branch = idx
            .branches
            .get(&cur.branch_id)
            .ok_or_else(|| Error::new("corrupt-session", 503))?;
        let branch = with_head(cur_branch, &node_id)?;
        let cur_rec = new_current(&cur.branch_id, &node_id);
        extra.push(json!({"id": format!("{NODE_PREFIX}{node_id}"), "value": node_record(&node)}));
        extra.push(
            json!({"id": format!("{BRANCH_PREFIX}{}", cur.branch_id), "value": branch_record(&branch)}),
        );
        extra.push(json!({"id": CURRENT_KEY, "value": current_record(&cur_rec)}));
    } else {
        let node = new_node(&node_id, None, next_seq)?;
        let branch_id = initial_branch_id
            .map(str::to_owned)
            .unwrap_or_else(new_ref);
        let branch = new_branch(&branch_id, &node_id, &node_id, next_seq)?;
        let cur_rec = new_current(&branch_id, &node_id);
        extra.push(json!({"id": format!("{NODE_PREFIX}{node_id}"), "value": node_record(&node)}));
        extra.push(
            json!({"id": format!("{BRANCH_PREFIX}{branch_id}"), "value": branch_record(&branch)}),
        );
        extra.push(json!({"id": CURRENT_KEY, "value": current_record(&cur_rec)}));
    }

    if emit_safe_point && journal.is_point_ready_with_overlay(changes) {
        let point_id = new_ref();
        let pt = new_point(&point_id, &node_id, kind)?;
        extra.push(json!({"id": format!("{POINT_PREFIX}{point_id}"), "value": point_record(&pt)}));
    }

    let mut all = changes.to_vec();
    all.extend(extra);
    journal.append(&all)
}

/// Synchronous commit-locked session state (NEVER held across `.await`!).
pub(crate) struct SessionState {
    pub journal: Journal,
    pub surface: Arc<RwLock<Arc<HostSurfaceSnapshot>>>,
    pub event_sink: Arc<dyn WatchEventSink>,
    pub closed: bool,
    pub limit_overrides: BTreeMap<String, u64>,
    pub pending_directive_seq: u64,
    pub pending_spawn_ids: HashSet<String>,
    pub pending_spawn_counts_by_parent: HashMap<String, usize>,
    /// In-flight `conversation_spawn` target profile reservations (`child_cid -> profile_id`)
    /// checked by `update_surface` to prevent deleting an in-flight spawn target profile.
    pub pending_spawn_profiles: HashMap<String, String>,
    /// In-flight `conversation_spawn` target model reservations (`child_cid -> (profile_id, model_key)`)
    /// checked by `update_surface` to prevent retiring an in-flight spawn target model.
    pub pending_spawn_models: HashMap<String, (String, String)>,
    /// Ref-counted close barrier (`conversation_id -> active close_subtree_internal count`).
    /// While `count > 0`, mutations / spawns / wakes / sideband backfills / rewinds targeting
    /// or conflicting with the closing subtree are rejected or held until closure commits.
    pub closing_conversations: HashMap<String, usize>,
    /// Layer 3 (highest) ephemeral process-memory override layer (never persisted, cleared on close).
    pub memory_overrides: OverridesLayer,
    /// Monotonically incremented on every `Session::set_overrides` call.
    pub overrides_rev: u64,
}

impl SessionState {
    pub(crate) fn is_conversation_closing(&self, cid: &str) -> bool {
        self.closing_conversations.get(cid).copied().unwrap_or(0) > 0
    }

    pub(crate) fn has_any_closing_conversations(&self) -> bool {
        self.closing_conversations.values().any(|&n| n > 0)
    }

    pub(crate) fn is_conv_record_closed_or_closing(&self, cid: &str, conv: &Value) -> bool {
        conv["lifecycle"].as_str() == Some("closed") || self.is_conversation_closing(cid)
    }

    pub(crate) fn is_conversation_closed_or_closing(&self, cid: &str) -> bool {
        self.is_conversation_closing(cid)
            || self
                .get_conversation(cid)
                .is_some_and(|c| c["lifecycle"].as_str() == Some("closed"))
    }

    pub(crate) fn session_overrides(&self) -> OverridesLayer {
        self.journal
            .working_set()
            .get(SESSION_OVERRIDES_KEY)
            .and_then(|v| OverridesLayer::from_json(v).ok())
            .unwrap_or_default()
    }

    pub(crate) fn get_conversation(&self, cid: &str) -> Option<Value> {
        self.journal
            .working_set()
            .get(&conversation_key(cid))
            .filter(|v| v.is_object())
            .cloned()
    }

    pub(crate) fn effective_limits(&self, profile: &ProfileDefinition) -> ProfileLimits {
        let mut lim = profile.limits.clone();
        let mut merged = self.limit_overrides.clone();
        if let Some(obj) = self
            .journal
            .working_set()
            .get(SESSION_META_KEY)
            .and_then(|m| m["limitOverrides"].as_object())
        {
            for (k, v) in obj {
                if let Some(n) = v.as_u64() {
                    merged.insert(k.clone(), n);
                }
            }
        }
        if let Some(&v) = merged.get("maxTurnSteps") {
            lim.max_turn_steps = Some(v);
        }
        if let Some(&v) = merged.get("maxTurnModelCalls") {
            lim.max_turn_model_calls = Some(v);
        }
        if let Some(&v) = merged.get("maxTurnToolCalls") {
            lim.max_turn_tool_calls = Some(v);
        }
        if let Some(&v) = merged.get("turnDurationMs") {
            lim.turn_duration_ms = Some(v);
        }
        if let Some(&v) = merged.get("maxQueuedInputs") {
            lim.max_queued_inputs = Some(v as usize);
        }
        if let Some(&v) = merged.get("streamIdleTimeoutMs") {
            lim.stream_idle_timeout_ms = Some(v);
        }
        if let Some(&v) = merged.get("toolExecutionTimeoutMs") {
            lim.tool_execution_timeout_ms = Some(v);
        }
        if let Some(&v) = merged.get("maxSessionTokens") {
            lim.max_session_tokens = Some(v);
        }
        lim
    }

    fn derive_commit_events_locked(&self, changes: &[Value], next_seq: u64) -> Vec<Value> {
        let mut prev_attempt_statuses: HashMap<String, String> = HashMap::new();
        for ch in changes {
            if let Some(id) = ch.get("id").and_then(Value::as_str)
                && id.starts_with("attempt:")
                && !prev_attempt_statuses.contains_key(id)
                && let Some(prev_st) = self
                    .journal
                    .working_set()
                    .get(id)
                    .and_then(|v| v["status"].as_str())
                    .or_else(|| self.journal.latest_attempt_status(id))
            {
                prev_attempt_statuses.insert(id.to_owned(), prev_st.to_owned());
            }
        }
        let snap = Arc::clone(&self.surface.read().unwrap_or_else(|e| e.into_inner()));
        self.event_sink.derive_commit_events(
            self.journal.working_set(),
            &prev_attempt_statuses,
            Some(&snap.profiles),
            changes,
            next_seq,
        )
    }

    /// P0-1: Every branch-scoped commit advances the active branch's timeline node chain!
    pub(crate) fn commit_changes(&mut self, changes: &[Value]) -> Result<u64> {
        let next_seq = self.journal.seq() + 1;
        let watch_events = self.derive_commit_events_locked(changes, next_seq);
        let seq = commit_with_timeline(&mut self.journal, changes, "conversation-turn", false, None)?;
        if !watch_events.is_empty() && !self.closed {
            self.event_sink.emit_many(watch_events);
        }
        Ok(seq)
    }

    /// R2-P1-1: Session-global request/attempt accounting MUST NOT advance timeline:current.head!
    /// P2-3: Derive watch events before append and emit ONLY AFTER append succeeds and `!closed`.
    pub(crate) fn commit_accounting_changes(&mut self, changes: &[Value]) -> Result<u64> {
        let next_seq = self.journal.seq() + 1;
        let watch_events = self.derive_commit_events_locked(changes, next_seq);
        let seq = self.journal.append(changes)?;
        if !watch_events.is_empty() && !self.closed {
            self.event_sink.emit_many(watch_events);
        }
        Ok(seq)
    }

    pub(crate) fn commit_with_timeline_point(
        &mut self,
        changes: &[Value],
        kind: &str,
    ) -> Result<u64> {
        let next_seq = self.journal.seq() + 1;
        let watch_events = self.derive_commit_events_locked(changes, next_seq);
        let seq = commit_with_timeline(&mut self.journal, changes, kind, true, None)?;
        if !watch_events.is_empty() && !self.closed {
            self.event_sink.emit_many(watch_events);
        }
        Ok(seq)
    }

    pub(crate) fn pair_unpaired_calls_locked(
        &mut self,
        cid: &str,
        turn_id: &str,
        request_id: &str,
    ) -> Result<()> {
        let Some(conv) = self.get_conversation(cid) else {
            return Ok(());
        };
        let unpaired = self.journal.unpaired_assistant_msg_indices(cid);
        if unpaired.is_empty() {
            return Ok(());
        }
        let mut paired_refs: HashSet<String> = self
            .journal
            .active_conversation_messages_meta(cid)
            .map(|slots| {
                slots
                    .values()
                    .filter(|s| s.meta.role == "tool")
                    .filter_map(|s| s.meta.call_ref.clone())
                    .collect()
            })
            .unwrap_or_default();
        let mut delivered_call_changes = Vec::new();
        let mut msg_changes = Vec::new();
        let mut cursor = conv["messageCount"].as_u64().unwrap_or(0);
        let stamp = now();
        for (idx, seq) in unpaired {
            let Some(m) = self.journal.read_message_at_seq(cid, idx, seq)? else {
                continue;
            };
            if m["role"].as_str() == Some("assistant")
                && let Some(tcs) = m["toolCalls"].as_array()
            {
                for tc in tcs {
                    let Some(cref) = tc["callRef"].as_str() else {
                        continue;
                    };
                    if paired_refs.contains(cref) {
                        continue;
                    }
                    let call_obj = self
                        .journal
                        .get_record(&format!("call:{cref}"))?
                        .filter(|v| v.is_object());
                    let (rc, is_err) = match call_obj.as_ref() {
                        Some(co) if co["status"].as_str() != Some("running") => (
                            co["receiptContent"]
                                .as_str()
                                .map(str::to_owned)
                                .unwrap_or_else(|| {
                                    error_content(
                                        "interrupted-by-crash",
                                        Some("Recovered terminal call."),
                                    )
                                }),
                            co["receiptIsError"].as_bool().unwrap_or_else(|| {
                                matches!(co["status"].as_str(), Some("failed" | "not-executed"))
                            }),
                        ),
                        _ => (
                            error_content(
                                "interrupted-by-crash",
                                Some("Tool call interrupted by process crash."),
                            ),
                            true,
                        ),
                    };
                    paired_refs.insert(cref.to_owned());
                    // Crash-recovery double-delivery guard: if this paired call already had
                    // `schedule.ack`, mark `schedule.delivered = true` so resumed turns never
                    // re-deliver it as a synthetic late scheduling result.
                    if let Some(co) = call_obj.as_ref()
                        && co
                            .get("schedule")
                            .and_then(Value::as_object)
                            .is_some_and(|s| {
                                matches!(
                                    s.get("ack").and_then(Value::as_str),
                                    Some("running" | "queued")
                                ) && s.get("delivered").and_then(Value::as_bool) != Some(true)
                            })
                    {
                        let mut upd_call = co.clone();
                        if let Some(sched) = upd_call["schedule"].as_object_mut() {
                            sched.insert("delivered".to_owned(), json!(true));
                        }
                        delivered_call_changes.push(call_change(upd_call));
                    }
                    let mut mrec = json!({
                        "index": cursor,
                        "role": "tool",
                        "content": rc,
                        "callRef": cref,
                        "callId": tc["id"],
                        "name": tc["name"],
                        "isError": is_err,
                        "turnId": m["turnId"].as_str().unwrap_or(turn_id),
                        "requestId": m["requestId"].as_str().unwrap_or(request_id),
                        "createdAt": stamp,
                    });
                    if !is_err
                        && let Some(co) = call_obj.as_ref()
                        && let Some(rp) = co.get("receiptParts")
                    {
                        mrec["parts"] = rp.clone();
                    }
                    msg_changes.push(message_change(cid, mrec));
                    cursor += 1;
                }
            }
        }
        if !msg_changes.is_empty() {
            let mut upd = conv;
            upd["messageCount"] = json!(cursor);
            upd["updatedAt"] = json!(stamp);
            msg_changes.push(conversation_change(upd));

            const PAIR_ROW_CAP: usize = 768 * 1024;
            const CALL_CHUNK_CAP: usize = 512 * 1024;
            let call_bytes: usize = delivered_call_changes
                .iter()
                .map(|c| c.to_string().len() + 1)
                .sum();
            let msg_bytes: usize = msg_changes.iter().map(|c| c.to_string().len() + 1).sum();
            if delivered_call_changes.is_empty() || call_bytes + msg_bytes <= PAIR_ROW_CAP {
                let mut changes =
                    Vec::with_capacity(delivered_call_changes.len() + msg_changes.len());
                changes.extend(delivered_call_changes);
                changes.extend(msg_changes);
                self.commit_changes(&changes)?;
            } else {
                let mut chunk: Vec<Value> = Vec::new();
                let mut chunk_bytes = 0usize;
                for ch in delivered_call_changes {
                    let sz = ch.to_string().len() + 1;
                    if !chunk.is_empty() && chunk_bytes + sz > CALL_CHUNK_CAP {
                        self.commit_changes(&chunk)?;
                        chunk.clear();
                        chunk_bytes = 0;
                    }
                    chunk_bytes += sz;
                    chunk.push(ch);
                }
                if !chunk.is_empty() {
                    self.commit_changes(&chunk)?;
                }
                self.commit_changes(&msg_changes)?;
            }
        }
        Ok(())
    }
}

/// Core session state & lock funnel owned by Layer 4 (`runtime/`) and wrapped by Layer 5 [`crate::session::Session`].
pub(crate) struct SessionCore {
    session_id: String,
    artifacts_dir: PathBuf,
    surface: Arc<RwLock<Arc<HostSurfaceSnapshot>>>,
    in_flight_tools: Arc<InFlightToolTracker>,
    resolve_credential_fn: CredentialResolverFn,
    resolve_spawn: Option<ResolveSpawnFn>,
    protocol: Option<Arc<dyn Protocol>>,
    state: Mutex<SessionState>,
    resources_closed: AtomicBool,
    state_notify: Arc<Notify>,
    event_sink: Arc<dyn WatchEventSink>,
    background_tasks: BackgroundTaskManager,
}

impl SessionCore {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        session_id: String,
        journal: Journal,
        artifacts_dir: PathBuf,
        surface: Arc<RwLock<Arc<HostSurfaceSnapshot>>>,
        in_flight_tools: Arc<InFlightToolTracker>,
        resolve_credential_fn: CredentialResolverFn,
        resolve_spawn: Option<ResolveSpawnFn>,
        protocol: Option<Arc<dyn Protocol>>,
        event_sink: Arc<dyn WatchEventSink>,
        initial_pd_seq: u64,
        max_bg: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            session_id,
            artifacts_dir,
            surface: Arc::clone(&surface),
            in_flight_tools,
            resolve_credential_fn,
            resolve_spawn,
            protocol,
            state: Mutex::new(SessionState {
                journal,
                surface,
                event_sink: Arc::clone(&event_sink),
                closed: false,
                limit_overrides: BTreeMap::new(),
                pending_directive_seq: initial_pd_seq,
                pending_spawn_ids: HashSet::new(),
                pending_spawn_counts_by_parent: HashMap::new(),
                pending_spawn_profiles: HashMap::new(),
                pending_spawn_models: HashMap::new(),
                closing_conversations: HashMap::new(),
                memory_overrides: OverridesLayer::default(),
                overrides_rev: 0,
            }),
            resources_closed: AtomicBool::new(false),
            state_notify: Arc::new(Notify::new()),
            event_sink,
            background_tasks: BackgroundTaskManager::new(max_bg),
        })
    }

    pub(crate) fn session_id(&self) -> &str {
        &self.session_id
    }

    pub(crate) fn is_closing(&self) -> bool {
        self.resources_closed.load(Ordering::SeqCst)
    }

    pub(crate) fn mark_closing(&self) -> bool {
        self.resources_closed.swap(true, Ordering::SeqCst)
    }

    pub(crate) fn is_closed_or_closing(&self) -> bool {
        self.resources_closed.load(Ordering::SeqCst) || self.state.lock().unwrap().closed
    }

    pub(crate) fn artifacts_dir(&self) -> &Path {
        &self.artifacts_dir
    }

    pub(crate) fn surface_snapshot(&self) -> Arc<HostSurfaceSnapshot> {
        Arc::clone(&self.surface.read().unwrap_or_else(|e| e.into_inner()))
    }

    pub(crate) fn in_flight_tools(&self) -> &Arc<InFlightToolTracker> {
        &self.in_flight_tools
    }

    /// Acquire the raw session commit mutex (used by `AgentServer::update_surface` in strict
    /// ascending `session_id` lock order and by `Session::close`).
    pub(crate) fn lock_state_raw(&self) -> std::sync::MutexGuard<'_, SessionState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn protocol(&self) -> Option<&Arc<dyn Protocol>> {
        self.protocol.as_ref()
    }

    pub(crate) fn resolve_spawn(&self) -> Option<&ResolveSpawnFn> {
        self.resolve_spawn.as_ref()
    }

    pub(crate) fn background_tasks(&self) -> &BackgroundTaskManager {
        &self.background_tasks
    }

    pub(crate) fn state_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.state_notify)
    }

    pub(crate) fn notify_state_change(&self) {
        self.state_notify.notify_waiters();
    }

    pub(crate) fn emit_watch(&self, event: Value) {
        self.event_sink.emit(event);
    }

    /// Emit a watch event ONLY while the session is open (matching `commit_accounting_changes`'s
    /// closed-session guard and preserving `SessionState -> WatchHub.inner` lock order).
    pub(crate) fn emit_watch_if_open(&self, event: Value) {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !st.closed && !self.resources_closed.load(Ordering::SeqCst) {
            st.event_sink.emit(event);
        }
    }

    pub(crate) fn get_profile(&self, profile_id: &str) -> Result<ProfileDefinition> {
        let snap = self.surface_snapshot();
        snap.profiles.get(profile_id).cloned().ok_or_else(|| {
            Error::new("profile-not-found", 404).with_details(json!({"profileId": profile_id}))
        })
    }

    pub(crate) async fn resolve_credential(&self, cred_ref: &str) -> Result<String> {
        let val = (self.resolve_credential_fn)(cred_ref.to_owned()).await?;
        if val.is_empty() {
            return Err(Error::new("invalid-credential", 503)
                .with_details(json!({"credentialRef": cred_ref})));
        }
        Ok(val)
    }

    /// Execute `f` synchronously under the single-writer commit lock, enforcing `_ensure_open()`.
    /// Installs [`CommitReentrancyGuard`] so any reentrant `update_surface` / `set_overrides`
    /// fails fast with `409 reentrant-surface-update` instead of deadlocking.
    pub(crate) fn with_state<R>(&self, f: impl FnOnce(&mut SessionState) -> Result<R>) -> Result<R> {
        let mut st = self.state.lock().unwrap();
        let _reentry = CommitReentrancyGuard::enter();
        if st.closed || self.resources_closed.load(Ordering::SeqCst) {
            return Err(Error::new("session-closed", 503));
        }
        f(&mut st)
    }

    /// Internal shutdown-only state lock used exclusively by RAII cancel guards (e.g.
    /// `SidebandCancelGuard::drop`) while `Session::close()` is draining live tasks before
    /// `st.closed` is finalized (R2-P1-3).
    pub(crate) fn with_state_for_shutdown<R>(
        &self,
        f: impl FnOnce(&mut SessionState) -> Result<R>,
    ) -> Result<R> {
        let mut st = self.state.lock().unwrap();
        let _reentry = CommitReentrancyGuard::enter();
        if st.closed {
            return Err(Error::new("session-closed", 503));
        }
        f(&mut st)
    }

    pub(crate) fn implementation_info_for_surface_locked(
        &self,
        st: &SessionState,
        snap: &HostSurfaceSnapshot,
    ) -> Value {
        let records = st.journal.working_set();
        let root_pid = records
            .get(SESSION_META_KEY)
            .and_then(|m| m["rootProfileId"].as_str())
            .unwrap_or_default();
        let (seed_profiles, active_models) = extract_active_branch_seeds(records, root_pid);
        let available_hash = compute_session_implementation_hash(
            root_pid,
            &snap.profiles,
            &snap.providers,
            &snap.core_tools,
            &seed_profiles,
            &active_models,
        );
        let bound_hash = records
            .get(BINDING_KEY)
            .and_then(|b| b["boundHash"].as_str())
            .unwrap_or(&available_hash)
            .to_owned();
        let integrity =
            check_active_branch_referential_integrity(records, &snap.profiles, &snap.providers);
        let compatible = (bound_hash == available_hash) && integrity.is_ok();
        let mut info = json!({
            "boundHash": bound_hash,
            "availableHash": available_hash,
            "compatible": compatible,
        });
        if !integrity.missing_profiles.is_empty() {
            info["missingProfiles"] = json!(integrity.missing_profiles);
        }
        if !integrity.invalid_models.is_empty() {
            info["invalidModels"] = Value::Array(integrity.invalid_models);
        }
        if !integrity.missing_instruction_presets.is_empty() {
            info["missingInstructionPresets"] = Value::Array(integrity.missing_instruction_presets);
        }
        if !integrity.missing_settle_presets.is_empty() {
            info["missingSettlePresets"] = Value::Array(integrity.missing_settle_presets);
        }
        info
    }

    /// Reconcile `BINDING_KEY` atomically inside `out_changes` whenever a compatible session's
    /// active-branch `seedProfileIds` or `boundModels` change (new profile birth or ANY
    /// `activeBinding.model` switch including `M1 -> M2` and `M2 -> M1`).
    pub(crate) fn append_reconciled_binding_if_needed_locked(
        &self,
        st: &SessionState,
        out_changes: &mut Vec<Value>,
        stamp: &str,
    ) {
        let snap = self.surface_snapshot();
        if self.implementation_info_for_surface_locked(st, &snap)["compatible"].as_bool()
            != Some(true)
        {
            return;
        }
        let ws = st.journal.working_set();
        let mut candidate: BTreeMap<String, Value> = ws
            .iter()
            .filter(|(k, _)| k.as_str() == SESSION_META_KEY || k.starts_with(CONVERSATION_PREFIX))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        for ch in out_changes.iter() {
            if let Some(id) = ch["id"].as_str()
                && (id == SESSION_META_KEY || id.starts_with(CONVERSATION_PREFIX))
            {
                candidate.insert(id.to_owned(), ch["value"].clone());
            }
        }
        let root_pid = candidate
            .get(SESSION_META_KEY)
            .and_then(|m| m["rootProfileId"].as_str())
            .unwrap_or_default()
            .to_owned();
        let (seed_profiles, active_models) = extract_active_branch_seeds(&candidate, &root_pid);
        let next_hash = compute_session_implementation_hash(
            &root_pid,
            &snap.profiles,
            &snap.providers,
            &snap.core_tools,
            &seed_profiles,
            &active_models,
        );
        let cur_bound = ws.get(BINDING_KEY).and_then(|b| b["boundHash"].as_str());
        if cur_bound != Some(next_hash.as_str()) {
            out_changes.retain(|c| c["id"].as_str() != Some(BINDING_KEY));
            out_changes.push(json!({
                "id": BINDING_KEY,
                "value": binding_record(&next_hash, stamp),
            }));
        }
    }

    pub(crate) fn implementation_info_locked(&self, st: &SessionState) -> Value {
        let snap = self.surface_snapshot();
        self.implementation_info_for_surface_locked(st, &snap)
    }

    pub(crate) fn ensure_compatible_locked(&self, st: &SessionState) -> Result<()> {
        let info = self.implementation_info_locked(st);
        if info["compatible"].as_bool() != Some(true) {
            return Err(Error::new("implementation-incompatible", 409).with_details(json!({
                "boundHash": info["boundHash"],
                "availableHash": info["availableHash"],
            })));
        }
        Ok(())
    }

    pub(crate) fn ensure_compatible(&self) -> Result<()> {
        self.with_state(|st| self.ensure_compatible_locked(st))
    }

    pub(crate) fn root_conversation_id_locked(st: &SessionState) -> String {
        st.journal
            .working_set()
            .get(SESSION_META_KEY)
            .map(root_conversation_id_from_meta)
            .unwrap_or("main")
            .to_owned()
    }

    pub(crate) fn foreground_id_locked(st: &SessionState) -> String {
        st.journal
            .working_set()
            .get(SESSION_META_KEY)
            .map(foreground_conversation_id_from_meta)
            .unwrap_or("main")
            .to_owned()
    }

    pub(crate) fn needs_foreground_reset_on_close_locked(
        st: &SessionState,
        closed_ids: &HashSet<String>,
    ) -> bool {
        let ws = st.journal.working_set();
        let Some(meta_val) = ws.get(SESSION_META_KEY).filter(|v| v.is_object()) else {
            return false;
        };
        let root_id = root_conversation_id_from_meta(meta_val);
        let fg = foreground_conversation_id_from_meta(meta_val);
        closed_ids.contains(fg)
            && !closed_ids.contains(root_id)
            && st
                .get_conversation(root_id)
                .is_some_and(|m| m["lifecycle"].as_str() != Some("closed"))
    }

    /// Unified foreground reset helper across explicit close, `conversation_close`, and `ephemeral`
    /// auto-close: resets `session:meta.foregroundConversationId` back to `rootConversationId` in
    /// the same atomic commit batch whenever the closed set contains the current foreground.
    pub(crate) fn maybe_reset_foreground_on_close_locked(
        st: &SessionState,
        closed_ids: &HashSet<String>,
        stamp: &str,
        changes: &mut Vec<Value>,
    ) -> bool {
        if !Self::needs_foreground_reset_on_close_locked(st, closed_ids) {
            return false;
        }
        let ws = st.journal.working_set();
        let Some(meta_val) = ws.get(SESSION_META_KEY).filter(|v| v.is_object()) else {
            return false;
        };
        let root_id = root_conversation_id_from_meta(meta_val);
        let mut next_meta = meta_val.clone();
        next_meta["foregroundConversationId"] = json!(root_id);
        next_meta["updatedAt"] = json!(stamp);
        changes.push(session_meta_change(next_meta));
        true
    }

    /// Cancel all queued `pending-directive` and queued `conv:<tid>:inbox:*` records for a
    /// permanently closed conversation (explicit close or ephemeral auto-close) so no orphaned
    /// queued records remain to poison `is_point_ready()` / `rewind`.
    pub(crate) fn append_close_cleanup_locked(
        records_snap: &BTreeMap<String, Value>,
        tid: &str,
        stamp: &str,
        changes: &mut Vec<Value>,
    ) -> bool {
        let mut cleaned = false;
        for mut pd in load_pending_directives(records_snap, Some(tid), true) {
            pd["status"] = json!("cancelled");
            pd["cancelledAt"] = json!(stamp);
            changes.push(pending_directive_change(pd));
            cleaned = true;
        }
        for mut msg in load_queued_inbox(records_snap, tid) {
            msg["status"] = json!("cancelled");
            msg["cancelledAt"] = json!(stamp);
            changes.push(inbox_change(tid, msg));
            cleaned = true;
        }
        cleaned
    }
}
