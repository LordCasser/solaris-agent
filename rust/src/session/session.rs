//! Unified Session coordinator: durable Directives, Conversations, HITL, Compaction, Rewind, and Recovery.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::{Notify, watch};

use crate::core::conversation::delegation::wait_graph::DependencyWaitGraph;
use crate::core::conversation::inbox::build_or_coalesce_external_inbox_record;
use crate::core::execution::compaction::{CompactOptions, ConversationCompactor};
use crate::core::execution::turn_driver::{
    ConversationTurnDriver, InterruptEntry, RecoveredPendingCall, StagedInterrupt, SteerEntry,
    apply_binding_behaviors,
};
use crate::core::model::skill_catalog::LoadedSkillSnapshot;
use crate::core::sideband::{SidebandOptions, run_sideband};
use crate::core::surface::usage::project_usage;
use crate::core::surface::views::{
    project_context_budget, project_conversation_activity, project_conversation_context_full,
    project_session_view, project_tool_facts, project_tool_value, project_watch_snapshot,
};
use crate::core::tool::approval_gate::approval_timeout_receipt;
use crate::core::tool::ask_user::{ask_user_fail_timeout_receipt, ask_user_timeout_receipt};
use crate::core::tool::background::{BackgroundTaskManager, DEFAULT_MAX_BACKGROUND_TASKS};
use crate::core::tool::records::{call_change, error_content};
use crate::core::tool::registry::{
    ConversationToolsSnapshot, compute_tools_changed_event, evaluate_conversation_tools,
    filter_session_tool_entries,
};
use crate::core::tool::task_board::can_read_conversation_task_board;
use crate::definitions::{BoxFuture, ContentPart, ProfileDefinition, ProfileLimits};
use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::records::attempt::attempt_change;
use crate::records::binding::{BINDING_KEY, binding_record};
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, SESSION_OVERRIDES_KEY, conversation_change,
    conversation_key, directive_change, directive_key, inbox_change, load_compaction_view,
    load_conversation_messages, load_conversation_turns, load_pending_directives, message_change,
    parse_turn_key, pending_directive_change, session_meta_change, session_overrides_change,
    turn_change,
};
use crate::records::interaction::{interaction_change, load_interactions};
use crate::records::task_board::{load_task_board, parse_task_board_key};
use crate::server::implementation::compute_session_implementation_hash;
use crate::server::surface::{
    CommitReentrancyGuard, EffectiveSurface, HostSurfaceSnapshot, InFlightToolTracker,
    OverrideScope, OverridesLayer, SessionOverridesPatch, SessionOverridesView, SessionToolEntry,
    ToolListFilter, check_not_reentrant, validate_overrides_patch,
};
use crate::server::{ResolveSpawnMetadataContext, ResolveSpawnMetadataFn};
use crate::session::directive::{
    DirectiveOptions, apply_persisted_images, canonical_directive_fingerprint,
    normalize_and_validate_directive, persist_directive_images,
};
use crate::session::interactions::{InteractionCallbackFn, InteractionChannel};
use crate::session::registry::{
    ConversationHandle, ConversationRegistry, CreateConversationOptions, children_of_in_records,
    is_descendant_in_records,
};
use crate::session::timeline_commit::{
    commit_with_timeline, list_safe_points as list_safe_points_impl, point_ready,
    rewind_to_safe_point,
};
use crate::session::watch::{WatchHub, WatchStream};
use crate::storage::Journal;
use crate::util::ids::new_ref;
use crate::util::time::{expired, now};

pub type CredentialResolverFn = Arc<dyn Fn(String) -> BoxFuture<Result<String>> + Send + Sync>;

/// Options for host-side non-human asynchronous event delivery via `Session::post_event` / `ConversationHandle::post_event`.
#[derive(Clone, Debug)]
pub struct PostEventOptions {
    pub conversation_id: Option<String>,
    pub source: String,
    pub content: String,
    pub data: Option<Value>,
    pub artifact_refs: Option<Vec<String>>,
    pub coalesce_key: Option<String>,
    pub request_id: Option<String>,
    /// `"always"` (default) | `"if_active"` | `"never"`
    pub wake: Option<String>,
}

impl PostEventOptions {
    pub fn new(source: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            conversation_id: None,
            source: source.into(),
            content: content.into(),
            data: None,
            artifact_refs: None,
            coalesce_key: None,
            request_id: None,
            wake: None,
        }
    }
}

fn derive_commit_watch_events(
    prev_records: &BTreeMap<String, Value>,
    changes: &[Value],
    commit_seq: u64,
) -> Vec<Value> {
    let mut early_events: Vec<Value> = Vec::new();
    let mut terminal_turn_events: Vec<Value> = Vec::new();
    let mut conv_state_events: Vec<Value> = Vec::new();

    for ch in changes {
        let Some(id) = ch.get("id").and_then(Value::as_str) else {
            continue;
        };
        let Some(val) = ch.get("value").filter(|v| v.is_object()) else {
            continue;
        };

        if parse_turn_key(id).is_some() {
            let prev_status = prev_records.get(id).and_then(|v| v["status"].as_str());
            let new_status = val["status"].as_str();
            if prev_status != new_status {
                match new_status {
                    Some("running") => {
                        early_events.push(json!({
                            "type": "turn_started",
                            "conversationId": val["conversationId"],
                            "turnId": val["turnId"],
                            "requestId": val["requestId"],
                            "commitSeq": commit_seq,
                        }));
                    }
                    Some("completed") => {
                        let mut ev = json!({
                            "type": "turn_completed",
                            "conversationId": val["conversationId"],
                            "turnId": val["turnId"],
                            "requestId": val["requestId"],
                            "output": val["output"],
                            "commitSeq": commit_seq,
                        });
                        if let Some(ok) = val.get("outputKind").filter(|v| !v.is_null()) {
                            ev["outputKind"] = ok.clone();
                        }
                        if let Some(rref) = val.get("responseRef").filter(|v| !v.is_null()) {
                            ev["responseRef"] = rref.clone();
                        }
                        terminal_turn_events.push(ev);
                    }
                    Some("failed") => {
                        let code = val["code"]
                            .as_str()
                            .or_else(|| val["error"]["code"].as_str())
                            .unwrap_or("internal-error");
                        let mut ev = json!({
                            "type": "turn_failed",
                            "conversationId": val["conversationId"],
                            "turnId": val["turnId"],
                            "requestId": val["requestId"],
                            "code": code,
                            "commitSeq": commit_seq,
                        });
                        if let Some(err) = val.get("error").filter(|v| !v.is_null()) {
                            ev["error"] = err.clone();
                        }
                        terminal_turn_events.push(ev);
                    }
                    Some("cancelled") => {
                        terminal_turn_events.push(json!({
                            "type": "turn_cancelled",
                            "conversationId": val["conversationId"],
                            "turnId": val["turnId"],
                            "requestId": val["requestId"],
                            "commitSeq": commit_seq,
                        }));
                    }
                    _ => {}
                }
            }
        } else if let Some(cid) = val.get("conversationId").and_then(Value::as_str)
            && id == conversation_key(cid)
        {
            let prev = prev_records.get(id);
            let changed = match prev {
                None => true,
                Some(p) => {
                    p.get("lifecycle") != val.get("lifecycle")
                        || p.get("pauseReason") != val.get("pauseReason")
                        || p.get("pauseNote") != val.get("pauseNote")
                }
            };
            if changed {
                let lc = val["lifecycle"].as_str().unwrap_or("idle");
                let phase = match lc {
                    "idle" => "Idle",
                    "paused" => "Paused",
                    "closed" => "Closed",
                    _ => "BoundaryCommit",
                };
                let mut ev = json!({
                    "type": "conversation_state",
                    "conversationId": cid,
                    "lifecycle": lc,
                    "phase": phase,
                    "commitSeq": commit_seq,
                });
                if let Some(pr) = val.get("pauseReason").filter(|v| !v.is_null()) {
                    ev["pauseReason"] = pr.clone();
                }
                if let Some(pn) = val.get("pauseNote").filter(|v| !v.is_null()) {
                    ev["pauseNote"] = pn.clone();
                }
                conv_state_events.push(ev);
            }
        } else if id.starts_with("call:") {
            let mut ev = json!({
                "type": "tool",
                "conversationId": val["conversationId"],
                "turnId": val["turnId"],
                "requestId": val["requestId"],
                "callRef": val["callRef"],
                "name": val["name"],
                "status": val["status"],
                "dispatchStarted": val["dispatchStarted"].as_bool().unwrap_or(false),
                "commitSeq": commit_seq,
            });
            if let Some(iid) = val.get("interactionId").filter(|v| !v.is_null()) {
                ev["interactionId"] = iid.clone();
            }
            if let Some(err) = val.get("error").filter(|v| !v.is_null()) {
                ev["error"] = err.clone();
            }
            if let Some(eu) = val.get("effectUncertain").filter(|v| !v.is_null()) {
                ev["effectUncertain"] = eu.clone();
            }
            early_events.push(ev);
        } else if id.starts_with("interaction:") {
            let mut ev = json!({
                "type": "interaction",
                "conversationId": val["conversationId"],
                "turnId": val["turnId"],
                "callRef": val["callRef"],
                "interactionId": val["interactionId"],
                "kind": val["kind"],
                "status": val["status"],
                "commitSeq": commit_seq,
            });
            if let Some(exp) = val.get("expiresAt").filter(|v| !v.is_null()) {
                ev["expiresAt"] = exp.clone();
            }
            early_events.push(ev);
        } else if let Some(cid) = parse_task_board_key(id) {
            early_events.push(json!({
                "type": "task_board",
                "conversationId": cid,
                "commitSeq": commit_seq,
                "rev": val["rev"],
                "activeHeadline": val["activeHeadline"],
                "summary": val["summary"],
                "items": val["items"],
            }));
        }
    }

    early_events.extend(terminal_turn_events);
    early_events.extend(conv_state_events);
    early_events
}

/// Synchronous commit-locked session state (NEVER held across `.await`!).
pub(crate) struct SessionState {
    pub journal: Journal,
    pub watch_hub: WatchHub,
    pub closed: bool,
    pub limit_overrides: BTreeMap<String, u64>,
    pub pending_directive_seq: u64,
    pub pending_spawn_ids: HashSet<String>,
    pub pending_spawn_counts_by_parent: HashMap<String, usize>,
    /// In-flight `conversation_spawn` target profile reservations (`child_cid -> profile_id`)
    /// checked by `update_surface` to prevent deleting an in-flight spawn target profile.
    pub pending_spawn_profiles: HashMap<String, String>,
    /// Layer 3 (highest) ephemeral process-memory override layer (never persisted, cleared on close).
    pub memory_overrides: OverridesLayer,
    /// Monotonically incremented on every `Session::set_overrides` call.
    pub overrides_rev: u64,
    /// Frozen per-session skill snapshot (`skills.json`) updated only on create, open, or `refresh_open_session_skills`.
    pub skill_snapshot: LoadedSkillSnapshot,
}

impl SessionState {
    pub(crate) fn session_overrides(&self) -> OverridesLayer {
        self.journal
            .records()
            .get(SESSION_OVERRIDES_KEY)
            .and_then(|v| OverridesLayer::from_json(v).ok())
            .unwrap_or_default()
    }

    pub(crate) fn get_conversation(&self, cid: &str) -> Option<Value> {
        self.journal
            .records()
            .get(&conversation_key(cid))
            .filter(|v| v.is_object())
            .cloned()
    }

    pub(crate) fn effective_limits(&self, profile: &ProfileDefinition) -> ProfileLimits {
        let mut lim = profile.limits.clone();
        let mut merged = self.limit_overrides.clone();
        if let Some(obj) = self
            .journal
            .records()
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

    /// P0-1: Every branch-scoped commit advances the active branch's timeline node chain!
    pub(crate) fn commit_changes(&mut self, changes: &[Value]) -> Result<u64> {
        let next_seq = self.journal.seq() + 1;
        let watch_events = derive_commit_watch_events(self.journal.records(), changes, next_seq);
        let seq = commit_with_timeline(&mut self.journal, changes, "conversation-turn", false, None)?;
        if !watch_events.is_empty() {
            self.watch_hub.emit_many(watch_events);
        }
        Ok(seq)
    }

    /// R2-P1-1: Session-global request/attempt accounting MUST NOT advance timeline:current.head!
    pub(crate) fn commit_accounting_changes(&mut self, changes: &[Value]) -> Result<u64> {
        self.journal.append(changes)
    }

    pub(crate) fn commit_with_timeline_point(
        &mut self,
        changes: &[Value],
        kind: &str,
    ) -> Result<u64> {
        let next_seq = self.journal.seq() + 1;
        let watch_events = derive_commit_watch_events(self.journal.records(), changes, next_seq);
        let seq = commit_with_timeline(&mut self.journal, changes, kind, true, None)?;
        if !watch_events.is_empty() {
            self.watch_hub.emit_many(watch_events);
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
        let msgs = load_conversation_messages(self.journal.records(), cid);
        let mut paired_refs: HashSet<String> = msgs
            .iter()
            .filter(|m| m["role"].as_str() == Some("tool"))
            .filter_map(|m| m["callRef"].as_str().map(str::to_owned))
            .collect();
        let mut changes = Vec::new();
        let mut cursor = conv["messageCount"].as_u64().unwrap_or(0);
        let stamp = now();
        for m in &msgs {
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
                        .records()
                        .get(&format!("call:{cref}"))
                        .filter(|v| v.is_object());
                    let (rc, is_err) = match call_obj {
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
                        && let Some(co) = call_obj
                        && let Some(rp) = co.get("receiptParts")
                    {
                        mrec["parts"] = rp.clone();
                    }
                    changes.push(message_change(cid, mrec));
                    cursor += 1;
                }
            }
        }
        if !changes.is_empty() {
            let mut upd = conv;
            upd["messageCount"] = json!(cursor);
            upd["updatedAt"] = json!(stamp);
            changes.push(conversation_change(upd));
            self.commit_changes(&changes)?;
        }
        Ok(())
    }
}

type InFlightSlot = watch::Receiver<Option<std::result::Result<(Value, String), Error>>>;

/// One persistent multi-Conversation agent session backed by an fsynced JSONL Journal.
pub struct Session {
    session_id: String,
    artifacts_dir: PathBuf,
    skills_path: PathBuf,
    surface: Arc<RwLock<Arc<HostSurfaceSnapshot>>>,
    in_flight_tools: Arc<InFlightToolTracker>,
    resolve_credential_fn: CredentialResolverFn,
    resolve_spawn_metadata: Option<ResolveSpawnMetadataFn>,
    protocol: Option<Arc<dyn Protocol>>,
    on_closing: Option<Arc<dyn Fn(&str) + Send + Sync>>,
    on_close: Option<Arc<dyn Fn(&str) + Send + Sync>>,
    on_close_fired: AtomicBool,
    close_done_tx: watch::Sender<bool>,
    state: Mutex<SessionState>,
    resources_closed: AtomicBool,
    in_flight_directives: Mutex<HashMap<(String, String), InFlightSlot>>,
    drivers: Mutex<HashMap<String, Arc<ConversationTurnDriver>>>,
    state_notify: Arc<Notify>,
    watch_hub: WatchHub,
    wait_graph: DependencyWaitGraph,
    compactor: ConversationCompactor,
    background_tasks: BackgroundTaskManager,
    interactions: InteractionChannel,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("session_id", &self.session_id)
            .finish()
    }
}

impl Session {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        session_id: String,
        journal: Journal,
        artifacts_dir: PathBuf,
        skills_path: PathBuf,
        skill_snapshot: LoadedSkillSnapshot,
        surface: Arc<RwLock<Arc<HostSurfaceSnapshot>>>,
        in_flight_tools: Arc<InFlightToolTracker>,
        resolve_credential_fn: CredentialResolverFn,
        resolve_spawn_metadata: Option<ResolveSpawnMetadataFn>,
        protocol: Option<Arc<dyn Protocol>>,
        on_interaction: Option<InteractionCallbackFn>,
        on_closing: Option<Arc<dyn Fn(&str) + Send + Sync>>,
        on_close: Option<Arc<dyn Fn(&str) + Send + Sync>>,
    ) -> Arc<Self> {
        let initial_surface = Arc::clone(&surface.read().unwrap_or_else(|e| e.into_inner()));
        let max_bg = journal
            .records()
            .get(SESSION_META_KEY)
            .and_then(|m| m["rootProfileId"].as_str())
            .and_then(|pid| initial_surface.profiles.get(pid))
            .and_then(|p| p.background.as_ref())
            .and_then(|b| b.max_tasks)
            .unwrap_or(DEFAULT_MAX_BACKGROUND_TASKS);

        // P1-7: Restore pending_directive_seq monotonic watermark from existing journal records on cold reopen!
        let initial_pd_seq = journal
            .records()
            .iter()
            .filter(|(k, v)| k.contains(":pending-directive:") && v.is_object())
            .filter_map(|(_, v)| v["sequence"].as_u64())
            .max()
            .unwrap_or(0);

        let watch_hub = WatchHub::new(128);
        let (close_done_tx, _) = watch::channel(false);
        let session = Arc::new(Self {
            session_id,
            artifacts_dir,
            skills_path,
            surface,
            in_flight_tools,
            resolve_credential_fn,
            resolve_spawn_metadata,
            protocol,
            on_closing,
            on_close,
            on_close_fired: AtomicBool::new(false),
            close_done_tx,
            state: Mutex::new(SessionState {
                journal,
                watch_hub: watch_hub.clone(),
                closed: false,
                limit_overrides: BTreeMap::new(),
                pending_directive_seq: initial_pd_seq,
                pending_spawn_ids: HashSet::new(),
                pending_spawn_counts_by_parent: HashMap::new(),
                pending_spawn_profiles: HashMap::new(),
                memory_overrides: OverridesLayer::default(),
                overrides_rev: 0,
                skill_snapshot,
            }),
            resources_closed: AtomicBool::new(false),
            in_flight_directives: Mutex::new(HashMap::new()),
            drivers: Mutex::new(HashMap::new()),
            state_notify: Arc::new(Notify::new()),
            watch_hub,
            wait_graph: DependencyWaitGraph::new(),
            compactor: ConversationCompactor::new(),
            background_tasks: BackgroundTaskManager::new(max_bg),
            interactions: InteractionChannel::new(on_interaction),
        });
        session.interactions.bind_session(Arc::downgrade(&session));
        session
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub(crate) fn is_closing(&self) -> bool {
        self.resources_closed.load(Ordering::SeqCst)
    }

    pub(crate) fn artifacts_dir(&self) -> &Path {
        &self.artifacts_dir
    }

    pub(crate) fn skills_path(&self) -> &Path {
        &self.skills_path
    }

    pub(crate) fn surface_snapshot(&self) -> Arc<HostSurfaceSnapshot> {
        Arc::clone(&self.surface.read().unwrap_or_else(|e| e.into_inner()))
    }

    pub(crate) fn in_flight_tools(&self) -> &Arc<InFlightToolTracker> {
        &self.in_flight_tools
    }

    /// Acquire the raw session commit mutex (used exclusively by `AgentServer::update_surface`
    /// in strict ascending `session_id` lock order).
    pub(crate) fn lock_state_raw(&self) -> std::sync::MutexGuard<'_, SessionState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn protocol(&self) -> Option<&Arc<dyn Protocol>> {
        self.protocol.as_ref()
    }

    pub(crate) fn compactor(&self) -> &ConversationCompactor {
        &self.compactor
    }

    pub(crate) fn wait_graph(&self) -> &DependencyWaitGraph {
        &self.wait_graph
    }

    pub(crate) fn background_tasks(&self) -> &BackgroundTaskManager {
        &self.background_tasks
    }

    pub fn interactions(&self) -> &InteractionChannel {
        &self.interactions
    }

    pub fn conversations(self: &Arc<Self>) -> ConversationRegistry {
        ConversationRegistry::new(Arc::clone(self))
    }

    pub fn conversation(self: &Arc<Self>, conversation_id: &str) -> Result<ConversationHandle> {
        self.conversations().get(conversation_id)?.ok_or_else(|| {
            Error::new("conversation-not-found", 404)
                .with_details(json!({"conversationId": conversation_id}))
        })
    }

    pub(crate) fn state_notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.state_notify)
    }

    pub(crate) fn notify_state_change(&self) {
        self.state_notify.notify_waiters();
    }

    pub(crate) fn emit_watch(&self, event: Value) {
        self.watch_hub.emit(event);
    }

    pub(crate) fn get_profile(&self, profile_id: &str) -> Result<ProfileDefinition> {
        let snap = self.surface_snapshot();
        snap.profiles.get(profile_id).cloned().ok_or_else(|| {
            Error::new("unknown-profile", 404).with_details(json!({"profileId": profile_id}))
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

    pub(crate) fn compute_impl_hash(
        &self,
        root_profile_id: &str,
        extra_profile_ids: &[String],
    ) -> String {
        let snap = self.surface_snapshot();
        compute_session_implementation_hash(
            root_profile_id,
            &snap.profiles,
            &snap.providers,
            &snap.core_tools,
            snap.workspace_instructions.as_deref(),
            extra_profile_ids,
        )
    }

    pub(crate) fn implementation_info_for_surface_locked(
        &self,
        st: &SessionState,
        snap: &HostSurfaceSnapshot,
    ) -> Value {
        let records = st.journal.records();
        let root_pid = records
            .get(SESSION_META_KEY)
            .and_then(|m| m["rootProfileId"].as_str())
            .unwrap_or_default();
        let mut extra: Vec<String> = records
            .iter()
            .filter(|(k, v)| k.starts_with(CONVERSATION_PREFIX) && v.is_object())
            .filter_map(|(_, v)| v["profileKey"].as_str().map(str::to_owned))
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        extra.sort();
        let available_hash = compute_session_implementation_hash(
            root_pid,
            &snap.profiles,
            &snap.providers,
            &snap.core_tools,
            snap.workspace_instructions.as_deref(),
            &extra,
        );
        let bound_hash = records
            .get(BINDING_KEY)
            .and_then(|b| b["boundHash"].as_str())
            .unwrap_or(&available_hash)
            .to_owned();
        json!({
            "boundHash": bound_hash,
            "availableHash": available_hash,
            "compatible": bound_hash == available_hash,
        })
    }

    fn implementation_info_locked(&self, st: &SessionState) -> Value {
        let snap = self.surface_snapshot();
        self.implementation_info_for_surface_locked(st, &snap)
    }

    pub fn implementation_info(&self) -> Result<Value> {
        self.with_state(|st| Ok(self.implementation_info_locked(st)))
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

    /// Resolve the effective surface for directive preflight validation:
    /// mid-turn `steer` and `interrupt` against an active conversation MUST validate against the
    /// turn's pinned core snapshot + live dynamic `tool_groups` (so a hot-added model or preset
    /// cannot pass preflight and asynchronously fail the active turn), while `followUp` / idle /
    /// paused directives validate against the live surface for the next turn.
    fn effective_surface_for_directive_locked(
        &self,
        cid: &str,
        conv: &Value,
        control: &str,
    ) -> EffectiveSurface {
        let live = self.surface_snapshot();
        if matches!(control, "steer" | "interrupt") && conv["lifecycle"].as_str() == Some("active")
        {
            let pinned = self
                .drivers
                .lock()
                .unwrap()
                .get(cid)
                .and_then(|d| d.active_pinned_core());
            if let Some(core) = pinned {
                return EffectiveSurface::pinned(core, live);
            }
        }
        EffectiveSurface::from_single(live)
    }

    pub(crate) fn is_driver_running(&self, cid: &str) -> bool {
        self.drivers
            .lock()
            .unwrap()
            .get(cid)
            .is_some_and(|d| d.is_running())
    }

    pub(crate) fn driver_phase(&self, cid: &str) -> Option<String> {
        self.drivers
            .lock()
            .unwrap()
            .get(cid)
            .map(|d| d.phase())
    }

    fn any_driver_running(&self) -> bool {
        self.drivers
            .lock()
            .unwrap()
            .values()
            .any(|d| d.is_running())
    }

    pub(crate) fn is_busy_locked(&self, st: &SessionState) -> bool {
        if self.any_driver_running() {
            return true;
        }
        !point_ready(st.journal.records())
    }

    /// Atomically verify session is idle and reserve it for deletion (R2-P2-5, R3-P1-1).
    /// Marks `st.closed = true` and closes the journal under the commit lock while leaving
    /// `resources_closed = false` so the caller's subsequent `Session::close().await` runs
    /// `interactions.close()`, `watch_hub.close()`, and `on_close` (`open_sessions.remove`).
    pub(crate) fn reserve_for_deletion(&self) -> Result<()> {
        self.with_state(|st| {
            if self.is_busy_locked(st) {
                return Err(Error::new("session-busy", 409)
                    .with_details(json!({"sessionId": self.session_id})));
            }
            st.closed = true;
            st.journal.close();
            Ok(())
        })?;
        self.state_notify.notify_waiters();
        Ok(())
    }

    fn driver_for(self: &Arc<Self>, cid: &str) -> Arc<ConversationTurnDriver> {
        let mut g = self.drivers.lock().unwrap();
        Arc::clone(
            g.entry(cid.to_owned())
                .or_insert_with(|| ConversationTurnDriver::new(Arc::clone(self), cid.to_owned())),
        )
    }

    fn foreground_id_locked(st: &SessionState) -> String {
        st.journal
            .records()
            .get(SESSION_META_KEY)
            .and_then(|m| m["foregroundConversationId"].as_str())
            .unwrap_or("main")
            .to_owned()
    }

    // ==================== Read-Only Views ====================

    pub fn view(&self) -> Result<Value> {
        self.with_state(|st| {
            let impl_info = self.implementation_info_locked(st);
            project_session_view(st.journal.records(), impl_info, &self.session_id)
        })
    }

    pub fn turns(&self, conversation_id: Option<&str>) -> Result<Vec<Value>> {
        self.with_state(|st| {
            let cid = conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st));
            Ok(load_conversation_turns(st.journal.records(), &cid))
        })
    }

    pub fn messages(&self, conversation_id: Option<&str>) -> Result<Vec<Value>> {
        self.with_state(|st| {
            let cid = conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st));
            Ok(load_conversation_messages(st.journal.records(), &cid))
        })
    }

    pub fn task_board(&self, conversation_id: Option<&str>) -> Result<Option<Value>> {
        self.with_state(|st| {
            let cid = conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st));
            if st.get_conversation(&cid).is_none() {
                return Err(Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid})));
            }
            Ok(load_task_board(st.journal.records(), &cid))
        })
    }

    pub fn activity(&self, conversation_id: Option<&str>) -> Result<Value> {
        let cid = self.with_state(|st| {
            let resolved = conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st));
            if st.get_conversation(&resolved).is_none() {
                return Err(Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": resolved})));
            }
            Ok(resolved)
        })?;
        let phase = self.driver_phase(&cid);
        self.with_state(|st| {
            Ok(project_conversation_activity(
                st.journal.records(),
                &cid,
                phase.as_deref(),
            ))
        })
    }

    pub fn tool_facts(
        &self,
        conversation_id: Option<&str>,
        turn_id: Option<&str>,
        limit: Option<usize>,
        cursor: usize,
    ) -> Result<Vec<Value>> {
        self.with_state(|st| {
            Ok(project_tool_facts(
                st.journal.records(),
                st.journal.order(),
                conversation_id,
                turn_id,
                limit,
                cursor,
            ))
        })
    }

    pub fn tool_value(&self, call_ref: &str) -> Result<Option<Value>> {
        self.with_state(|st| {
            project_tool_value(st.journal.records(), &self.artifacts_dir, call_ref)
        })
    }

    pub fn usage(&self, conversation_id: Option<&str>, turn_id: Option<&str>) -> Result<Value> {
        self.with_state(|st| {
            Ok(project_usage(
                st.journal.records(),
                conversation_id,
                turn_id,
                st.journal.seq(),
            ))
        })
    }

    pub fn safe_points(&self, branch_id: Option<&str>) -> Result<Vec<Value>> {
        let page = self.list_safe_points(branch_id, None, 0)?;
        Ok(page["items"].as_array().cloned().unwrap_or_default())
    }

    pub fn list_safe_points(
        &self,
        branch_id: Option<&str>,
        limit: Option<usize>,
        cursor: usize,
    ) -> Result<Value> {
        self.with_state(|st| list_safe_points_impl(st.journal.records(), branch_id, limit, cursor))
    }

    pub fn context(&self, conversation_id: Option<&str>) -> Result<Value> {
        self.with_state(|st| {
            let cid = conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st));
            let surface = EffectiveSurface::from_single(self.surface_snapshot());
            let sess_ov = st.session_overrides();
            let has_bg = self.background_tasks.has_active_for_conversation(&cid);
            project_conversation_context_full(
                &st.journal,
                &cid,
                &surface,
                &sess_ov,
                &st.memory_overrides,
                &st.skill_snapshot,
                has_bg,
                &self.artifacts_dir,
            )
        })
    }

    pub fn context_budget(&self, conversation_id: Option<&str>) -> Result<Value> {
        self.with_state(|st| {
            let cid = conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st));
            let surface = EffectiveSurface::from_single(self.surface_snapshot());
            let sess_ov = st.session_overrides();
            let has_bg = self.background_tasks.has_active_for_conversation(&cid);
            project_context_budget(
                &st.journal,
                &cid,
                &surface,
                &sess_ov,
                &st.memory_overrides,
                &st.skill_snapshot,
                has_bg,
                &self.artifacts_dir,
            )
        })
    }

    /// Read-only enumeration of mounted system tools and all 3-layer evaluated registered tools
    /// for `conversation_id` (defaults to current `foregroundConversationId`).
    pub fn list_tools(
        &self,
        conversation_id: Option<&str>,
        filter: Option<ToolListFilter>,
    ) -> Result<Vec<SessionToolEntry>> {
        self.with_state(|st| {
            let cid = conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st));
            let conv = st.get_conversation(&cid).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid}))
            })?;
            let snap = self.surface_snapshot();
            let pk = conv["profileKey"].as_str().unwrap_or_default();
            let profile = snap.profiles.get(pk).ok_or_else(|| {
                Error::new("profile-not-found", 404).with_details(json!({"profileId": pk}))
            })?;
            let eff_surface = EffectiveSurface::from_single(Arc::clone(&snap));
            let sess_ov = st.session_overrides();
            let has_comp = load_compaction_view(st.journal.records(), &cid).is_some();
            let has_bg = self.background_tasks.has_active_for_conversation(&cid);
            let eval = evaluate_conversation_tools(
                &eff_surface,
                profile,
                &conv,
                &sess_ov,
                &st.memory_overrides,
                &st.journal,
                has_comp,
                has_bg,
            );
            Ok(filter_session_tool_entries(eval.session_entries, filter.as_ref()))
        })
    }

    /// Read the current 3-layer override state (`session`, `memory`, merged `effective`, and `rev`).
    pub fn overrides(&self) -> Result<SessionOverridesView> {
        self.with_state(|st| {
            let sess_ov = st.session_overrides();
            let mem_ov = st.memory_overrides.clone();
            let effective = OverridesLayer::merge_with_higher(&sess_ov, &mem_ov);
            Ok(SessionOverridesView {
                rev: st.overrides_rev,
                session: sess_ov,
                memory: mem_ov,
                effective,
            })
        })
    }

    /// Apply a session-level 3-state override patch (`Disabled | Enabled | Inherit`) to either
    /// Layer 3 ephemeral process memory (`OverrideScope::Memory`, default) or Layer 2 branch-scoped
    /// Journal persistence (`OverrideScope::Session`). Emits per-conversation `tools_changed` events.
    pub async fn set_overrides(
        &self,
        patch: SessionOverridesPatch,
        scope: OverrideScope,
    ) -> Result<SessionOverridesView> {
        check_not_reentrant()?;
        validate_overrides_patch(&patch)?;
        let view = self.with_state(|st| -> Result<SessionOverridesView> {
            if scope == OverrideScope::Session {
                self.ensure_compatible_locked(st)?;
            }
            let snap = self.surface_snapshot();
            let eff_surface = EffectiveSurface::from_single(Arc::clone(&snap));
            let before_sess_ov = st.session_overrides();
            let before_mem_ov = st.memory_overrides.clone();

            let mut before_snaps: BTreeMap<String, ConversationToolsSnapshot> = BTreeMap::new();
            for (k, v) in st.journal.records() {
                if k.starts_with(CONVERSATION_PREFIX)
                    && v.is_object()
                    && v["lifecycle"].as_str() != Some("closed")
                    && let Some(cid) = v["conversationId"].as_str()
                    && let Some(pk) = v["profileKey"].as_str()
                    && let Some(prof) = snap.profiles.get(pk)
                {
                    let has_comp = load_compaction_view(st.journal.records(), cid).is_some();
                    let has_bg = self.background_tasks.has_active_for_conversation(cid);
                    let eval = evaluate_conversation_tools(
                        &eff_surface,
                        prof,
                        v,
                        &before_sess_ov,
                        &before_mem_ov,
                        &st.journal,
                        has_comp,
                        has_bg,
                    );
                    before_snaps.insert(
                        cid.to_owned(),
                        ConversationToolsSnapshot::from_assembled(&eval),
                    );
                }
            }

            let (after_sess_ov, after_mem_ov) = match scope {
                OverrideScope::Memory => {
                    st.memory_overrides.apply_patch(&patch);
                    (before_sess_ov, st.memory_overrides.clone())
                }
                OverrideScope::Session => {
                    let mut next_sess = before_sess_ov;
                    next_sess.apply_patch(&patch);
                    st.commit_changes(&[session_overrides_change(next_sess.to_json())])?;
                    (next_sess, before_mem_ov)
                }
            };
            st.overrides_rev += 1;

            let mut events = Vec::new();
            for (k, v) in st.journal.records() {
                if k.starts_with(CONVERSATION_PREFIX)
                    && v.is_object()
                    && v["lifecycle"].as_str() != Some("closed")
                    && let Some(cid) = v["conversationId"].as_str()
                    && let Some(pk) = v["profileKey"].as_str()
                    && let Some(prof) = snap.profiles.get(pk)
                {
                    let has_comp = load_compaction_view(st.journal.records(), cid).is_some();
                    let has_bg = self.background_tasks.has_active_for_conversation(cid);
                    let eval = evaluate_conversation_tools(
                        &eff_surface,
                        prof,
                        v,
                        &after_sess_ov,
                        &after_mem_ov,
                        &st.journal,
                        has_comp,
                        has_bg,
                    );
                    let after = ConversationToolsSnapshot::from_assembled(&eval);
                    if let Some(before) = before_snaps.get(cid)
                        && let Some(ev) = compute_tools_changed_event(
                            cid,
                            snap.generation,
                            st.overrides_rev,
                            before,
                            &after,
                        )
                    {
                        events.push(ev);
                    }
                }
            }
            if !events.is_empty() {
                st.watch_hub.emit_many(events);
            }

            let effective = OverridesLayer::merge_with_higher(&after_sess_ov, &after_mem_ov);
            Ok(SessionOverridesView {
                rev: st.overrides_rev,
                session: after_sess_ov,
                memory: after_mem_ov,
                effective,
            })
        })?;
        self.notify_state_change();
        Ok(view)
    }

    pub fn watch(&self, conversation_id: Option<&str>) -> Result<WatchStream> {
        self.with_state(|st| {
            if let Some(cid) = conversation_id
                && st.get_conversation(cid).is_none()
            {
                return Err(Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid})));
            }
            let snap = project_watch_snapshot(
                st.journal.records(),
                &self.session_id,
                st.journal.seq(),
                conversation_id,
                |cid| self.driver_phase(cid),
            );
            Ok(self
                .watch_hub
                .subscribe(conversation_id.map(str::to_owned), snap))
        })
    }

    // ==================== Directives, Submit, Resume, Cancel ====================

    pub async fn submit(
        self: &Arc<Self>,
        content: &str,
        conversation_id: Option<&str>,
        request_id: Option<&str>,
    ) -> Result<Value> {
        let mut opts = DirectiveOptions::new();
        opts.conversation_id = conversation_id.map(str::to_owned);
        opts.request_id = request_id.map(str::to_owned);
        self.directive(
            "followUp",
            vec![json!({"type": "message", "content": content})],
            opts,
        )
        .await
    }

    pub async fn submit_parts(
        self: &Arc<Self>,
        content: Vec<ContentPart>,
        conversation_id: Option<&str>,
        request_id: Option<&str>,
    ) -> Result<Value> {
        let mut opts = DirectiveOptions::new();
        opts.conversation_id = conversation_id.map(str::to_owned);
        opts.request_id = request_id.map(str::to_owned);
        let parts_json: Vec<Value> = content.iter().map(ContentPart::to_json).collect();
        self.directive(
            "followUp",
            vec![json!({"type": "message", "content": parts_json})],
            opts,
        )
        .await
    }

    /// Unified orthogonal Directive entry with single-flight idempotency and single-batch atomic commits.
    pub async fn directive(
        self: &Arc<Self>,
        control: &str,
        behaviors: Vec<Value>,
        options: DirectiveOptions,
    ) -> Result<Value> {
        let cid = self.with_state(|st| {
            Ok(options
                .conversation_id
                .clone()
                .unwrap_or_else(|| Self::foreground_id_locked(st)))
        })?;
        let req_id = options.request_id.clone().unwrap_or_else(new_ref);
        if req_id.is_empty() {
            return Err(Error::new("invalid-request-id", 400));
        }

        if control != "cancel" {
            self.ensure_compatible()?;
        }

        // Validate directive upfront (so concurrent single-flight callers get exact fingerprint & validation!)
        let reclaim = options.reclaim_queued_inputs.unwrap_or(control == "cancel");
        let parsed_check = self.with_state(|st| {
            let conv = st.get_conversation(&cid).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid}))
            })?;
            let eff_surface = self.effective_surface_for_directive_locked(&cid, &conv, control);
            let pk = conv["profileKey"].as_str().unwrap_or_default();
            let prof = eff_surface.profiles().get(pk).cloned().ok_or_else(|| {
                Error::new("unknown-profile", 404).with_details(json!({"profileId": pk}))
            })?;
            normalize_and_validate_directive(
                control,
                &behaviors,
                &conv,
                &prof,
                &eff_surface,
                options.cancel_running_tools,
                options.cascade_children,
                reclaim,
            )
        })?;

        // P0-8 / R2-P1-3 / P1-3: Atomic single-lock Entry + RAII cancel-safety guard for (cid, req_id)!
        let sf_key = (cid.clone(), req_id.clone());
        let flight_tx = loop {
            let existing_rx = {
                let mut map = self.in_flight_directives.lock().unwrap();
                match map.entry(sf_key.clone()) {
                    Entry::Occupied(occ) => Some(occ.get().clone()),
                    Entry::Vacant(vac) => {
                        let (tx, rx) = watch::channel(None);
                        vac.insert(rx);
                        break tx;
                    }
                }
            };
            if let Some(mut rx) = existing_rx {
                loop {
                    if let Some(res) = rx.borrow().clone() {
                        let (first_val, first_fp) = res?;
                        if first_fp != parsed_check.fingerprint {
                            return Err(Error::new("request-id-conflict", 409)
                                .with_details(json!({"requestId": req_id})));
                        }
                        let mut out = json!({
                            "requestId": req_id,
                            "conversationId": cid,
                            "control": control,
                            "commitSeq": first_val["commitSeq"],
                            "replayed": true,
                        });
                        if let Some(tid) = first_val.get("turnId") {
                            out["turnId"] = tid.clone();
                        }
                        return Ok(out);
                    }
                    if rx.changed().await.is_err() {
                        // Leader was cancelled/dropped before producing a result; retry acquiring slot.
                        break;
                    }
                }
            }
        };

        struct InFlightDirectiveGuard<'a> {
            map: &'a Mutex<HashMap<(String, String), watch::Receiver<Option<Result<(Value, String)>>>>>,
            key: (String, String),
            tx: Option<watch::Sender<Option<Result<(Value, String)>>>>,
        }
        impl Drop for InFlightDirectiveGuard<'_> {
            fn drop(&mut self) {
                self.map.lock().unwrap().remove(&self.key);
                // Dropping tx without sending unblocks any waiters cleanly to retry!
                self.tx.take();
            }
        }
        let mut guard = InFlightDirectiveGuard {
            map: &self.in_flight_directives,
            key: sf_key,
            tx: Some(flight_tx),
        };

        let res = if control == "cancel" {
            self.execute_cancel_directive(
                &cid,
                &req_id,
                options.cascade_children,
                reclaim,
                &parsed_check.fingerprint,
            )
            .await
        } else {
            let persisted_images =
                persist_directive_images(&parsed_check.behaviors, &self.artifacts_dir)?;
            self.execute_directive(
                &cid,
                &req_id,
                control,
                &behaviors,
                &persisted_images,
                options.cancel_running_tools,
                options.cascade_children,
                reclaim,
            )
            .await
        };

        if let Some(tx) = guard.tx.take() {
            let _ = tx.send(Some(res.clone()));
        }
        drop(guard);
        res.map(|(v, _)| v)
    }

    async fn execute_cancel_directive(
        self: &Arc<Self>,
        cid: &str,
        req_id: &str,
        cascade_children: bool,
        reclaim_queued_inputs: bool,
        fingerprint: &str,
    ) -> Result<(Value, String)> {
        let replayed = self.with_state(|st| -> Result<Option<Value>> {
            if let Some(existing_d) = st
                .journal
                .records()
                .get(&directive_key(cid, req_id))
                .filter(|v| v.is_object())
            {
                if existing_d["fingerprint"].as_str() != Some(fingerprint) {
                    return Err(Error::new("request-id-conflict", 409)
                        .with_details(json!({"requestId": req_id})));
                }
                return Ok(Some(json!({
                    "requestId": req_id,
                    "conversationId": cid,
                    "control": "cancel",
                    "commitSeq": existing_d["commitSeq"],
                    "replayed": true,
                })));
            }
            Ok(None)
        })?;
        if let Some(r) = replayed {
            return Ok((r, fingerprint.to_owned()));
        }
        let val = self
            .cancel_conversation_internal(
                cid,
                cascade_children,
                reclaim_queued_inputs,
                Some(req_id),
                Some(fingerprint),
            )
            .await?;
        Ok((val, fingerprint.to_owned()))
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_directive(
        self: &Arc<Self>,
        cid: &str,
        req_id: &str,
        control: &str,
        behaviors: &[Value],
        persisted_images: &HashMap<String, Value>,
        cancel_running_tools: bool,
        cascade_children: bool,
        reclaim_queued_inputs: bool,
    ) -> Result<(Value, String)> {
        let mut cancelled_hitl: Vec<Value> = Vec::new();
        let mut launch_info: Option<(String, String, bool)> = None;
        let mut should_drain_replay = false;
        let mut notify_steer_boundary = false;
        let mut staged_interrupt: Option<StagedInterrupt> = None;

        let (result_val, fp) = loop {
            let mut wait_drv: Option<Arc<ConversationTurnDriver>> = None;
            let step = self.with_state(|st| -> Result<Option<(Value, String)>> {
                let conv = st.get_conversation(cid).ok_or_else(|| {
                    Error::new("conversation-not-found", 404)
                        .with_details(json!({"conversationId": cid}))
                })?;
                let eff_surface = self.effective_surface_for_directive_locked(cid, &conv, control);
                let pk = conv["profileKey"].as_str().unwrap_or_default();
                let profile = eff_surface.profiles().get(pk).cloned().ok_or_else(|| {
                    Error::new("unknown-profile", 404).with_details(json!({"profileId": pk}))
                })?;
                let mut parsed = normalize_and_validate_directive(
                    control,
                    behaviors,
                    &conv,
                    &profile,
                    &eff_surface,
                    cancel_running_tools,
                    cascade_children,
                    reclaim_queued_inputs,
                )?;
                apply_persisted_images(&mut parsed.behaviors, persisted_images);

                // Check committed directive idempotency record
                if let Some(prior) = st
                    .journal
                    .records()
                    .get(&directive_key(cid, req_id))
                    .filter(|v| v.is_object())
                {
                    if prior["fingerprint"].as_str() != Some(parsed.fingerprint.as_str()) {
                        return Err(Error::new("request-id-conflict", 409)
                            .with_details(json!({"requestId": req_id})));
                    }
                    let pd_key = format!("conv:{cid}:pending-directive:{req_id}");
                    if let Some(pd_rec) = st.journal.records().get(&pd_key).filter(|v| v.is_object())
                        && pd_rec["status"].as_str() == Some("queued")
                        && conv["lifecycle"].as_str() == Some("idle")
                    {
                        should_drain_replay = true;
                    }
                    let mut out = json!({
                        "requestId": req_id,
                        "conversationId": cid,
                        "control": control,
                        "commitSeq": prior["commitSeq"],
                        "replayed": true,
                    });
                    if let Some(tid) = prior.get("turnId") {
                        out["turnId"] = tid.clone();
                    }
                    return Ok(Some((out, parsed.fingerprint)));
                }

                if conv["lifecycle"].as_str() == Some("closed") {
                    return Err(Error::new("conversation-closed", 409)
                        .with_details(json!({"conversationId": cid})));
                }

                let stamp = now();
                let drv_running = self.is_driver_running(cid);
                let lc = conv["lifecycle"].as_str();

                // R2-P1-4: If the conversation already committed "paused" or "idle" while its
                // previous turn driver is still finishing post-loop cleanup, await the driver
                // stopping BEFORE committing so we enter Case 1/2 instead of stranding in Case 3!
                if (lc == Some("paused") || lc == Some("idle")) && drv_running {
                    wait_drv = self.drivers.lock().unwrap().get(cid).cloned();
                    return Ok(None);
                }

                let has_queued =
                    !load_pending_directives(st.journal.records(), Some(cid), true).is_empty();

                // Case 1: IDLE -> atomic opening batch (unless followUp must preserve FIFO behind existing queued directives)!
                if lc == Some("idle")
                    && !drv_running
                    && !(control == "followUp" && has_queued)
                {
                    if control == "interrupt" && parsed.behaviors.is_empty() {
                        let next_seq = st.journal.seq() + 1;
                        let d_rec = json!({
                            "conversationId": cid,
                            "requestId": req_id,
                            "control": control,
                            "fingerprint": parsed.fingerprint,
                            "commitSeq": next_seq,
                            "createdAt": stamp,
                        });
                        let mut changes = vec![directive_change(d_rec)];
                        if reclaim_queued_inputs {
                            for mut pd in
                                load_pending_directives(st.journal.records(), Some(cid), true)
                            {
                                if pd["control"].as_str() == Some("followUp") {
                                    pd["status"] = json!("cancelled");
                                    pd["cancelledAt"] = json!(stamp);
                                    changes.push(pending_directive_change(pd));
                                }
                            }
                        }
                        let seq = st.commit_changes(&changes)?;
                        return Ok(Some((
                            json!({
                                "requestId": req_id,
                                "conversationId": cid,
                                "control": control,
                                "commitSeq": seq,
                            }),
                            parsed.fingerprint,
                        )));
                    }

                    let mut upd_conv = conv.clone();
                    upd_conv["activeBinding"] =
                        apply_binding_behaviors(&upd_conv["activeBinding"], &parsed.behaviors);
                    let mut changes = Vec::new();
                    let mut cursor = upd_conv["messageCount"].as_u64().unwrap_or(0);
                    let turn_id = parsed.has_message.then(new_ref);

                    for b in &parsed.behaviors {
                        if b["type"].as_str() == Some("message") {
                            let mut mrec = json!({
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                "turnId": turn_id,
                                "requestId": req_id,
                                "createdAt": stamp,
                            });
                            if let Some(parts) = b.get("parts") {
                                mrec["parts"] = parts.clone();
                            }
                            changes.push(message_change(cid, mrec));
                            cursor += 1;
                        }
                    }
                    upd_conv["messageCount"] = json!(cursor);
                    upd_conv["updatedAt"] = json!(stamp);

                    let next_seq = st.journal.seq() + 1;
                    let mut d_rec = json!({
                        "conversationId": cid,
                        "requestId": req_id,
                        "control": control,
                        "fingerprint": parsed.fingerprint,
                        "commitSeq": next_seq,
                        "createdAt": stamp,
                    });
                    if let Some(ref tid) = turn_id {
                        upd_conv["lifecycle"] = json!("active");
                        if let Some(obj) = upd_conv.as_object_mut() {
                            obj.remove("pauseReason");
                            obj.remove("pauseNote");
                        }
                        d_rec["turnId"] = json!(tid);
                        changes.push(turn_change(json!({
                            "turnId": tid,
                            "conversationId": cid,
                            "requestId": req_id,
                            "status": "running",
                            "createdAt": stamp,
                        })));
                        launch_info = Some((tid.clone(), req_id.to_owned(), true));
                    }
                    if control == "interrupt" && reclaim_queued_inputs {
                        for mut pd in load_pending_directives(st.journal.records(), Some(cid), true)
                        {
                            if pd["control"].as_str() == Some("followUp") {
                                pd["status"] = json!("cancelled");
                                pd["cancelledAt"] = json!(stamp);
                                changes.push(pending_directive_change(pd));
                            }
                        }
                    }
                    changes.push(conversation_change(upd_conv));
                    changes.push(directive_change(d_rec));
                    let seq = st.commit_changes(&changes)?;
                    let mut out = json!({
                        "requestId": req_id,
                        "conversationId": cid,
                        "control": control,
                        "commitSeq": seq,
                    });
                    if let Some(tid) = turn_id {
                        out["turnId"] = json!(tid);
                    }
                    return Ok(Some((out, parsed.fingerprint)));
                }

                // Case 2: PAUSED -> resume with new behaviors/message in ONE atomic batch!
                if lc == Some("paused") && !drv_running {
                    let mut upd_conv = conv.clone();
                    upd_conv["activeBinding"] =
                        apply_binding_behaviors(&upd_conv["activeBinding"], &parsed.behaviors);
                    let mut changes = Vec::new();
                    let mut cursor = upd_conv["messageCount"].as_u64().unwrap_or(0);
                    let turns = load_conversation_turns(st.journal.records(), cid);
                    let running_turn = turns
                        .iter()
                        .rev()
                        .find(|t| t["status"].as_str() == Some("running"));
                    let (turn_id, fresh) = match running_turn {
                        Some(t) => (t["turnId"].as_str().unwrap_or_default().to_owned(), false),
                        None => (new_ref(), true),
                    };

                    for b in &parsed.behaviors {
                        if b["type"].as_str() == Some("message") {
                            let mut mrec = json!({
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                "turnId": turn_id,
                                "requestId": req_id,
                                "createdAt": stamp,
                            });
                            if let Some(parts) = b.get("parts") {
                                mrec["parts"] = parts.clone();
                            }
                            changes.push(message_change(cid, mrec));
                            cursor += 1;
                        }
                    }
                    upd_conv["messageCount"] = json!(cursor);
                    upd_conv["updatedAt"] = json!(stamp);
                    if !parsed.behaviors.is_empty() {
                        upd_conv["lifecycle"] = json!("active");
                        if let Some(obj) = upd_conv.as_object_mut() {
                            obj.remove("pauseReason");
                            obj.remove("pauseNote");
                        }
                        if fresh {
                            changes.push(turn_change(json!({
                                "turnId": turn_id,
                                "conversationId": cid,
                                "requestId": req_id,
                                "status": "running",
                                "createdAt": stamp,
                            })));
                        }
                        launch_info = Some((turn_id.clone(), req_id.to_owned(), fresh));
                    }
                    if control == "interrupt" && reclaim_queued_inputs {
                        for mut pd in load_pending_directives(st.journal.records(), Some(cid), true)
                        {
                            if pd["control"].as_str() == Some("followUp") {
                                pd["status"] = json!("cancelled");
                                pd["cancelledAt"] = json!(stamp);
                                changes.push(pending_directive_change(pd));
                            }
                        }
                    }

                    let next_seq = st.journal.seq() + 1;
                    let d_rec = json!({
                        "conversationId": cid,
                        "requestId": req_id,
                        "control": control,
                        "turnId": turn_id,
                        "fingerprint": parsed.fingerprint,
                        "commitSeq": next_seq,
                        "createdAt": stamp,
                    });
                    changes.push(conversation_change(upd_conv));
                    changes.push(directive_change(d_rec));
                    let seq = st.commit_changes(&changes)?;
                    return Ok(Some((
                        json!({
                            "requestId": req_id,
                            "conversationId": cid,
                            "control": control,
                            "turnId": turn_id,
                            "commitSeq": seq,
                        }),
                        parsed.fingerprint,
                    )));
                }

                // Case 3: ACTIVE -> durably commit PendingDirective + Directive in ONE atomic batch!
                let eff_lim = st.effective_limits(&profile);
                if let Some(max_q) = eff_lim.max_queued_inputs
                    && control == "followUp"
                {
                    let cur_q = load_pending_directives(st.journal.records(), Some(cid), true).len();
                    if cur_q >= max_q {
                        return Err(
                            Error::new("queue-full", 429).with_details(json!({"limit": max_q})),
                        );
                    }
                }

                st.pending_directive_seq += 1;
                let pd_rec = json!({
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "behaviors": parsed.behaviors,
                    "options": {
                        "cancelRunningTools": parsed.cancel_running_tools,
                        "cascadeChildren": parsed.cascade_children,
                    },
                    "hasMessage": parsed.has_message,
                    "status": "queued",
                    "sequence": st.pending_directive_seq,
                    "createdAt": stamp,
                });
                let next_seq = st.journal.seq() + 1;
                let d_rec = json!({
                    "conversationId": cid,
                    "requestId": req_id,
                    "control": control,
                    "fingerprint": parsed.fingerprint,
                    "commitSeq": next_seq,
                    "createdAt": stamp,
                });
                let mut changes = vec![pending_directive_change(pd_rec), directive_change(d_rec)];

                if control == "interrupt" && parsed.cancel_running_tools {
                    let (h_ch, h_cancelled) =
                        InteractionChannel::build_cancel_changes_for_conversation_locked(
                            st.journal.records(),
                            cid,
                        );
                    changes.extend(h_ch);
                    cancelled_hitl.extend(h_cancelled);
                }
                if control == "interrupt" && reclaim_queued_inputs {
                    for mut pd in load_pending_directives(st.journal.records(), Some(cid), true) {
                        if pd["control"].as_str() == Some("followUp") {
                            pd["status"] = json!("cancelled");
                            pd["cancelledAt"] = json!(stamp);
                            changes.push(pending_directive_change(pd));
                        }
                    }
                }

                let seq = st.commit_changes(&changes)?;
                if lc == Some("idle") && !drv_running && control == "followUp" {
                    should_drain_replay = true;
                }
                // R2-P1-4 / R3-P0-1: Stage steer/interrupt into driver queues WHILE holding commit lock
                // (pure in-memory, zero callbacks) so boundary_commit cannot race past it, then fire
                // aborts / cancel_all_live / notify_boundary AFTER releasing `self.state` lock!
                if control == "steer" {
                    self.driver_for(cid).stage_steer_locked(SteerEntry {
                        request_id: req_id.to_owned(),
                        behaviors: parsed.behaviors,
                        has_message: parsed.has_message,
                    });
                    notify_steer_boundary = true;
                } else if control == "interrupt" {
                    staged_interrupt = Some(self.driver_for(cid).stage_interrupt_locked(
                        InterruptEntry {
                            request_id: req_id.to_owned(),
                            behaviors: parsed.behaviors,
                            cancel_running_tools: parsed.cancel_running_tools,
                        },
                    ));
                }
                Ok(Some((
                    json!({
                        "requestId": req_id,
                        "conversationId": cid,
                        "control": control,
                        "commitSeq": seq,
                    }),
                    parsed.fingerprint,
                )))
            })?;

            if let Some(drv) = wait_drv {
                drv.wait_until_stopped().await;
                continue;
            }
            if let Some(res) = step {
                break res;
            }
        };

        if !cancelled_hitl.is_empty() {
            self.interactions.finalize_settled_records(&cancelled_hitl);
        }
        if notify_steer_boundary {
            self.driver_for(cid).notify_boundary();
        }
        if let Some(sig) = staged_interrupt {
            self.driver_for(cid).fire_interrupt_signal(sig);
        }
        if !self.resources_closed.load(Ordering::SeqCst) {
            if let Some((tid, rid, fresh)) = launch_info {
                self.driver_for(cid).start_turn(tid, rid, fresh, None);
            }
            if should_drain_replay {
                self.drain_one_follow_up(cid).await;
            }
        }
        self.notify_state_change();
        Ok((result_val, fp))
    }

    pub async fn resume(self: &Arc<Self>, conversation_id: Option<&str>) -> Result<Value> {
        self.ensure_compatible()?;
        let cid = self.with_state(|st| {
            Ok(conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st)))
        })?;
        // P0-6: Await any finishing post-pause cleanup on the existing driver BEFORE launching a resumed turn!
        if let Some(existing_drv) = self.drivers.lock().unwrap().get(&cid).cloned() {
            existing_drv.wait_until_stopped().await;
        }
        let mut launch_info: Option<(String, String, bool)> = None;
        let mut should_drain = false;

        let res = self.with_state(|st| -> Result<Value> {
            let conv = st.get_conversation(&cid).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid}))
            })?;
            let lc = conv["lifecycle"].as_str().unwrap_or_default();
            if lc == "idle" {
                if !load_pending_directives(st.journal.records(), Some(&cid), true).is_empty() {
                    should_drain = true;
                    return Ok(json!({"conversationId": cid, "status": "draining"}));
                }
                return Err(Error::new("not-paused", 409)
                    .with_details(json!({"conversationId": cid, "lifecycle": "idle"})));
            }
            if lc != "paused" {
                return Err(Error::new("not-paused", 409)
                    .with_details(json!({"conversationId": cid, "lifecycle": lc})));
            }
            let stamp = now();
            let turns = load_conversation_turns(st.journal.records(), &cid);
            let running_turn = turns
                .iter()
                .rev()
                .find(|t| t["status"].as_str() == Some("running"));
            let (turn_id, req_id, fresh) = match running_turn {
                Some(t) => (
                    t["turnId"].as_str().unwrap_or_default().to_owned(),
                    t["requestId"].as_str().unwrap_or_default().to_owned(),
                    false,
                ),
                None => (new_ref(), new_ref(), true),
            };
            let mut upd = conv;
            upd["lifecycle"] = json!("active");
            if let Some(obj) = upd.as_object_mut() {
                obj.remove("pauseReason");
                obj.remove("pauseNote");
            }
            upd["updatedAt"] = json!(stamp);
            let mut changes = vec![conversation_change(upd)];
            if fresh {
                changes.push(turn_change(json!({
                    "turnId": turn_id,
                    "conversationId": cid,
                    "requestId": req_id,
                    "status": "running",
                    "createdAt": stamp,
                })));
            }
            st.commit_changes(&changes)?;
            launch_info = Some((turn_id.clone(), req_id, fresh));
            Ok(json!({"conversationId": cid, "turnId": turn_id, "status": "resumed"}))
        })?;

        if !self.resources_closed.load(Ordering::SeqCst) {
            if let Some((tid, rid, fresh)) = launch_info {
                self.driver_for(&cid).start_turn(tid, rid, fresh, None);
            }
            if should_drain {
                self.drain_one_follow_up(&cid).await;
            }
        }
        self.notify_state_change();
        Ok(res)
    }

    pub async fn cancel_conversation(
        self: &Arc<Self>,
        cid: &str,
        cascade_children: bool,
        request_id: Option<&str>,
    ) -> Result<Value> {
        self.cancel_conversation_internal(cid, cascade_children, true, request_id, None)
            .await
    }

    async fn cancel_conversation_internal(
        self: &Arc<Self>,
        cid: &str,
        cascade_children: bool,
        reclaim_queued_inputs: bool,
        request_id: Option<&str>,
        fingerprint: Option<&str>,
    ) -> Result<Value> {
        let target_ids = self.with_state(|st| -> Result<Vec<String>> {
            if st.get_conversation(cid).is_none() {
                return Err(Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid})));
            }
            let mut ids = vec![cid.to_owned()];
            if cascade_children {
                let mut q = VecDeque::from([cid.to_owned()]);
                let mut seen = HashSet::from([cid.to_owned()]);
                while let Some(cur) = q.pop_front() {
                    for child in children_of_in_records(st.journal.records(), &cur, false) {
                        if let Some(chid) = child["conversationId"].as_str()
                            && seen.insert(chid.to_owned())
                        {
                            ids.push(chid.to_owned());
                            q.push_back(chid.to_owned());
                        }
                    }
                }
            }
            Ok(ids)
        })?;

        // 1. Abort all live TurnDrivers and in-flight compactions OUTSIDE commit lock (P2-8).
        for tid in &target_ids {
            let drv = self.drivers.lock().unwrap().get(tid).cloned();
            if let Some(d) = drv
                && d.is_running()
            {
                d.abort_for_cancel().await;
            }
            self.compactor.cancel_conversation(tid).await;
        }

        let mut cancelled_hitl: Vec<Value> = Vec::new();
        let mut drain_targets: Vec<String> = Vec::new();

        // 2. Single atomic JSONL batch commits ALL cancellations + timeline point!
        let res = self.with_state(|st| -> Result<Value> {
            let stamp = now();
            let mut changes: Vec<Value> = Vec::new();
            let records_snap = st.journal.records().clone();

            for tid in &target_ids {
                let Some(conv) = st.get_conversation(tid) else {
                    continue;
                };
                let (h_ch, h_recs) =
                    InteractionChannel::build_cancel_changes_for_conversation_locked(
                        &records_snap,
                        tid,
                    );
                changes.extend(h_ch);
                cancelled_hitl.extend(h_recs);

                let mut has_preserved_follow_up = false;
                for mut pd in load_pending_directives(&records_snap, Some(tid), true) {
                    if reclaim_queued_inputs || pd["control"].as_str() != Some("followUp") {
                        pd["status"] = json!("cancelled");
                        pd["cancelledAt"] = json!(stamp);
                        changes.push(pending_directive_change(pd));
                    } else {
                        has_preserved_follow_up = true;
                    }
                }

                let mut active_turn_id: Option<String> = None;
                let mut active_req_id: Option<String> = None;
                for mut t in load_conversation_turns(&records_snap, tid) {
                    if t["status"].as_str() == Some("running") {
                        active_turn_id = t["turnId"].as_str().map(str::to_owned);
                        active_req_id = t["requestId"].as_str().map(str::to_owned);
                        t["status"] = json!("cancelled");
                        t["finishedAt"] = json!(stamp);
                        changes.push(turn_change(t));
                    }
                }

                // R2-P1-1: Track freshly finalized running calls so paired tool receipts below
                // preserve "result-unknown" for dispatched non-idempotent tools!
                let mut updated_calls: HashMap<String, Value> = HashMap::new();
                for (key, val) in &records_snap {
                    if key.starts_with("call:")
                        && val.is_object()
                        && val["conversationId"].as_str() == Some(tid.as_str())
                        && val["status"].as_str() == Some("running")
                    {
                        let dispatched = val["dispatchStarted"].as_bool().unwrap_or(false);
                        let tname = val["name"].as_str().unwrap_or_default();
                        let replay_safe = self
                            .surface_snapshot()
                            .all_tools
                            .get(tname)
                            .is_some_and(|t| t.replay == "safe");
                        let uncertain = dispatched && !replay_safe;
                        let code = if uncertain { "result-unknown" } else { "cancelled" };
                        let msg = if uncertain {
                            "Non-idempotent tool call was cancelled after dispatch started; external side effect is uncertain."
                        } else {
                            "Conversation was cancelled."
                        };
                        let rc = error_content(code, Some(msg));
                        let mut upd_call = val.clone();
                        upd_call["status"] = json!(if dispatched { "failed" } else { "not-executed" });
                        upd_call["error"] = json!({"code": code, "effectUncertain": uncertain});
                        if uncertain {
                            upd_call["effectUncertain"] = json!(true);
                        }
                        upd_call["receiptContent"] = json!(rc);
                        upd_call["receiptIsError"] = json!(true);
                        upd_call["finishedAt"] = json!(stamp);
                        if let Some(cr) = upd_call["callRef"].as_str() {
                            updated_calls.insert(cr.to_owned(), upd_call.clone());
                        }
                        changes.push(call_change(upd_call));
                    }
                }

                let mut upd = conv;
                let mut cursor = upd["messageCount"].as_u64().unwrap_or(0);
                let msgs = load_conversation_messages(&records_snap, tid);
                let mut paired_refs: HashSet<String> = msgs
                    .iter()
                    .filter(|m| m["role"].as_str() == Some("tool"))
                    .filter_map(|m| m["callRef"].as_str().map(str::to_owned))
                    .collect();
                for m in &msgs {
                    if m["role"].as_str() == Some("assistant")
                        && let Some(tcs) = m["toolCalls"].as_array()
                    {
                        for tc in tcs {
                            let Some(cref) = tc["callRef"].as_str() else {
                                continue;
                            };
                            if !paired_refs.insert(cref.to_owned()) {
                                continue;
                            }
                            let call_obj = updated_calls.get(cref).or_else(|| {
                                records_snap
                                    .get(&format!("call:{cref}"))
                                    .filter(|v| v.is_object())
                            });
                            let (rc, is_err) = match call_obj {
                                Some(co)
                                    if co["status"].as_str() != Some("running")
                                        && co["receiptContent"].is_string() =>
                                {
                                    (
                                        co["receiptContent"]
                                            .as_str()
                                            .unwrap_or_default()
                                            .to_owned(),
                                        co["receiptIsError"].as_bool().unwrap_or(false),
                                    )
                                }
                                _ => (
                                    error_content("cancelled", Some("Conversation was cancelled.")),
                                    true,
                                ),
                            };
                            changes.push(message_change(
                                tid,
                                json!({
                                    "index": cursor,
                                    "role": "tool",
                                    "content": rc,
                                    "callRef": cref,
                                    "callId": tc["id"],
                                    "name": tc["name"],
                                    "isError": is_err,
                                    "turnId": m["turnId"].as_str().or(active_turn_id.as_deref()).unwrap_or("cancelled"),
                                    "requestId": m["requestId"].as_str().or(active_req_id.as_deref()).unwrap_or("cancelled"),
                                    "createdAt": stamp,
                                }),
                            ));
                            cursor += 1;
                        }
                    }
                }
                upd["messageCount"] = json!(cursor);
                if let Some(obj) = upd.as_object_mut() {
                    obj.remove("pauseReason");
                    obj.remove("pauseNote");
                }
                if upd["lifecycle"].as_str() != Some("closed") {
                    if upd["retention"].as_str() == Some("ephemeral") {
                        upd["lifecycle"] = json!("closed");
                        upd["closedAt"] = json!(stamp);
                    } else {
                        upd["lifecycle"] = json!("idle");
                    }
                }
                if has_preserved_follow_up && upd["lifecycle"].as_str() == Some("idle") {
                    drain_targets.push(tid.clone());
                }
                upd["updatedAt"] = json!(stamp);
                changes.push(conversation_change(upd));
            }

            if let Some(rid) = request_id {
                let fp = fingerprint.map(str::to_owned).unwrap_or_else(|| {
                    canonical_directive_fingerprint(
                        "cancel",
                        &[],
                        false,
                        cascade_children,
                        reclaim_queued_inputs,
                    )
                });
                let next_seq = st.journal.seq() + 1;
                changes.push(directive_change(json!({
                    "conversationId": cid,
                    "requestId": rid,
                    "control": "cancel",
                    "fingerprint": fp,
                    "commitSeq": next_seq,
                    "createdAt": stamp,
                })));
            }

            let seq = st.commit_with_timeline_point(&changes, "conversation-turn")?;
            let mut out = json!({
                "conversationId": cid,
                "cancelledConversations": target_ids,
                "commitSeq": seq,
            });
            if let Some(rid) = request_id {
                out["requestId"] = json!(rid);
            }
            Ok(out)
        })?;

        if !cancelled_hitl.is_empty() {
            self.interactions.finalize_settled_records(&cancelled_hitl);
        }
        self.notify_state_change();
        // R2-P1-2: Automatically drain preserved queued followUp directives when cancel did NOT reclaim them!
        for tid in drain_targets {
            self.schedule_post_turn_drain(&tid);
        }
        Ok(res)
    }

    // ==================== Post-Turn Follow-Up Drain ====================

    pub(crate) fn schedule_post_turn_drain(self: &Arc<Self>, cid: &str) {
        if self.resources_closed.load(Ordering::SeqCst) || self.state.lock().unwrap().closed {
            return;
        }
        let sess = Arc::clone(self);
        let cid_owned = cid.to_owned();
        tokio::spawn(async move {
            sess.drain_one_follow_up(&cid_owned).await;
        });
    }

    async fn drain_one_follow_up(self: &Arc<Self>, cid: &str) {
        let launch_info = self
            .with_state(|st| -> Result<Option<(String, String)>> {
                let Some(conv) = st.get_conversation(cid) else {
                    return Ok(None);
                };
                if conv["lifecycle"].as_str() != Some("idle") || self.is_driver_running(cid) {
                    return Ok(None);
                }
                let queued = load_pending_directives(st.journal.records(), Some(cid), true);
                let Some(nxt) = queued.into_iter().next() else {
                    return Ok(None);
                };
                let stamp = now();
                let mut upd_conv = conv;
                let behaviors = nxt["behaviors"].as_array().cloned().unwrap_or_default();
                upd_conv["activeBinding"] =
                    apply_binding_behaviors(&upd_conv["activeBinding"], &behaviors);
                let mut absorbed_pd = nxt.clone();
                absorbed_pd["status"] = json!("absorbed");
                absorbed_pd["absorbedAt"] = json!(stamp);
                let mut changes = vec![pending_directive_change(absorbed_pd)];
                let mut cursor = upd_conv["messageCount"].as_u64().unwrap_or(0);
                let turn_id = new_ref();
                let req_id = nxt["requestId"].as_str().unwrap_or_default().to_owned();
                for b in &behaviors {
                    if b["type"].as_str() == Some("message") {
                        let mut mrec = json!({
                            "index": cursor,
                            "role": "user",
                            "content": b["content"],
                            "turnId": turn_id,
                            "requestId": req_id,
                            "createdAt": stamp,
                        });
                        if let Some(parts) = b.get("parts") {
                            mrec["parts"] = parts.clone();
                        }
                        changes.push(message_change(cid, mrec));
                        cursor += 1;
                    }
                }
                upd_conv["messageCount"] = json!(cursor);
                upd_conv["lifecycle"] = json!("active");
                if let Some(obj) = upd_conv.as_object_mut() {
                    obj.remove("pauseReason");
                    obj.remove("pauseNote");
                }
                upd_conv["updatedAt"] = json!(stamp);
                changes.push(turn_change(json!({
                    "turnId": turn_id,
                    "conversationId": cid,
                    "requestId": req_id,
                    "status": "running",
                    "createdAt": stamp,
                })));
                changes.push(conversation_change(upd_conv));
                st.commit_changes(&changes)?;
                Ok(Some((turn_id, req_id)))
            })
            .ok()
            .flatten();

        if let Some((tid, rid)) = launch_info
            && !self.resources_closed.load(Ordering::SeqCst)
        {
            self.driver_for(cid).start_turn(tid, rid, true, None);
            self.notify_state_change();
        }
    }

    // ==================== Explicit Crash Recovery (SIGKILL) ====================

    /// Explicit deterministic recovery after cold open / SIGKILL (P0-C, P0-11, P0-12, P1-10).
    pub async fn recover(self: &Arc<Self>) -> Result<Value> {
        let mut expired_hitl_recs: Vec<Value> = Vec::new();
        let mut resume_launches: Vec<(String, String, String, Option<Vec<RecoveredPendingCall>>)> =
            Vec::new();
        let mut idle_to_drain: Vec<String> = Vec::new();

        let live_running_cids: HashSet<String> = self
            .drivers
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, d)| d.is_running())
            .map(|(k, _)| k.clone())
            .collect();

        let (res, compatible) = self.with_state(|st| -> Result<(Value, bool)> {
            let stamp = now();
            let mut changes: Vec<Value> = Vec::new();
            let records_snap = st.journal.records().clone();
            let compatible = self.implementation_info_locked(st)["compatible"]
                .as_bool()
                .unwrap_or(false);

            // 1. Partition pending interactions into offline-expired vs unexpired-live!
            let pending_all: Vec<Value> = load_interactions(&records_snap, None, Some("pending"))
                .into_iter()
                .filter(|r| {
                    !live_running_cids
                        .contains(r["conversationId"].as_str().unwrap_or_default())
                })
                .collect();

            let mut expired_ids: HashMap<String, Value> = HashMap::new();
            let mut unexpired_by_id: HashMap<String, Value> = HashMap::new();
            let mut unexpired_by_cid: HashMap<String, Vec<Value>> = HashMap::new();

            for rec in pending_all {
                let iid = rec["interactionId"].as_str().unwrap_or_default().to_owned();
                let cid = rec["conversationId"].as_str().unwrap_or_default().to_owned();
                if expired(rec["expiresAt"].as_str()) {
                    let mut exp_rec = rec;
                    exp_rec["status"] = json!("expired");
                    exp_rec["settledAt"] = json!(stamp);
                    changes.push(interaction_change(exp_rec.clone()));
                    expired_ids.insert(iid, exp_rec.clone());
                    expired_hitl_recs.push(exp_rec);
                } else {
                    unexpired_by_id.insert(iid, rec.clone());
                    unexpired_by_cid.entry(cid).or_default().push(rec);
                }
            }

            // 2. Repair running CallRecords
            let mut updated_calls: HashMap<String, Value> = HashMap::new();
            for (key, val) in &records_snap {
                if !key.starts_with("call:") || !val.is_object() {
                    continue;
                }
                if live_running_cids.contains(val["conversationId"].as_str().unwrap_or_default()) {
                    continue;
                }
                if val["status"].as_str() != Some("running") {
                    continue;
                }
                let iid = val["interactionId"].as_str();
                if let Some(i) = iid
                    && unexpired_by_id.contains_key(i)
                {
                    continue;
                }
                let mut upd_call = val.clone();
                if let Some(i) = iid
                    && let Some(exp_inter) = expired_ids.get(i)
                {
                    if exp_inter["kind"].as_str() == Some("tool_approval") {
                        upd_call["status"] = json!("failed");
                        upd_call["error"] = json!({"code": "approval-timed-out"});
                        upd_call["receiptContent"] = json!(approval_timeout_receipt());
                        upd_call["receiptIsError"] = json!(true);
                        upd_call["finishedAt"] = json!(stamp);
                    } else {
                        let tb = exp_inter["timeoutBehavior"]
                            .as_str()
                            .unwrap_or("return_timeout_notice");
                        let (content, is_err, rval) = if tb == "fail_tool" {
                            ask_user_fail_timeout_receipt()
                        } else {
                            ask_user_timeout_receipt()
                        };
                        upd_call["status"] = json!(if is_err { "failed" } else { "succeeded" });
                        upd_call["receiptContent"] = json!(content);
                        upd_call["receiptIsError"] = json!(is_err);
                        if is_err {
                            upd_call["error"] = json!({"code": "ask-user-timed-out"});
                        } else {
                            upd_call["evidence"] = json!({"value": rval});
                        }
                        upd_call["finishedAt"] = json!(stamp);
                    }
                } else {
                    let dispatched = val["dispatchStarted"].as_bool().unwrap_or(false);
                    let tname = val["name"].as_str().unwrap_or_default();
                    let replay_safe = self
                        .surface_snapshot()
                        .all_tools
                        .get(tname)
                        .is_some_and(|t| t.replay == "safe");
                    let uncertain = dispatched && !replay_safe;
                    let status = if dispatched { "failed" } else { "not-executed" };
                    let msg = if uncertain {
                        "Non-idempotent tool call interrupted by process crash after dispatch; side effect uncertain."
                    } else {
                        "Tool call interrupted by process crash."
                    };
                    upd_call["status"] = json!(status);
                    upd_call["error"] = json!({
                        "code": "interrupted-by-crash",
                        "effectUncertain": uncertain,
                    });
                    if uncertain {
                        upd_call["effectUncertain"] = json!(true);
                    }
                    upd_call["receiptContent"] = json!(error_content("interrupted-by-crash", Some(msg)));
                    upd_call["receiptIsError"] = json!(true);
                    upd_call["finishedAt"] = json!(stamp);
                }
                let cref = upd_call["callRef"].as_str().unwrap_or_default().to_owned();
                updated_calls.insert(cref, upd_call.clone());
                changes.push(call_change(upd_call));
            }

            // 2.5. P1-8: Settle any orphaned "pending" attempt:* records left by crash mid-stream!
            for (key, val) in &records_snap {
                if !key.starts_with("attempt:") || !val.is_object() {
                    continue;
                }
                if val["status"].as_str() != Some("pending") {
                    continue;
                }
                if let Some(acid) = val["conversationId"].as_str()
                    && live_running_cids.contains(acid)
                {
                    continue;
                }
                let mut upd_att = val.clone();
                upd_att["status"] = json!("interrupted");
                upd_att["error"] = json!({"code": "interrupted-by-crash"});
                upd_att["finishedAt"] = json!(stamp);
                changes.push(attempt_change(upd_att));
            }

            // 3. Walk EVERY conversation to pair unpaired assistant toolCalls (P0-C, P1-10)!
            let mut recovered_convs: Vec<String> = Vec::new();
            for (key, val) in &records_snap {
                if !key.starts_with(CONVERSATION_PREFIX) || !val.is_object() {
                    continue;
                }
                let cid = val["conversationId"].as_str().unwrap_or_default().to_owned();
                if live_running_cids.contains(&cid) {
                    continue;
                }
                let msgs = load_conversation_messages(&records_snap, &cid);
                let mut paired_refs: HashSet<String> = msgs
                    .iter()
                    .filter(|m| m["role"].as_str() == Some("tool"))
                    .filter_map(|m| m["callRef"].as_str().map(str::to_owned))
                    .collect();
                let live_pending = unexpired_by_cid.get(&cid).cloned().unwrap_or_default();
                let live_call_refs: HashSet<String> = live_pending
                    .iter()
                    .filter_map(|p| p["callRef"].as_str().map(str::to_owned))
                    .collect();

                let mut has_unpaired = false;
                let mut has_live_unpaired = false;
                for m in &msgs {
                    if m["role"].as_str() == Some("assistant")
                        && let Some(tcs) = m["toolCalls"].as_array()
                    {
                        for tc in tcs {
                            if let Some(cref) = tc["callRef"].as_str()
                                && !paired_refs.contains(cref)
                            {
                                has_unpaired = true;
                                if live_call_refs.contains(cref) {
                                    has_live_unpaired = true;
                                }
                            }
                        }
                    }
                }

                let turns = load_conversation_turns(&records_snap, &cid);
                let running_turn = turns
                    .iter()
                    .rev()
                    .find(|t| t["status"].as_str() == Some("running"))
                    .cloned();

                if has_live_unpaired && !live_pending.is_empty() {
                    if compatible {
                        let t_id = running_turn
                            .as_ref()
                            .and_then(|t| t["turnId"].as_str())
                            .or_else(|| live_pending[0]["turnId"].as_str())
                            .unwrap_or_default()
                            .to_owned();
                        let r_id = running_turn
                            .as_ref()
                            .and_then(|t| t["requestId"].as_str().map(str::to_owned))
                            .unwrap_or_else(new_ref);
                        let mut pending_items = Vec::new();
                        for inter in &live_pending {
                            let cref = inter["callRef"].as_str().unwrap_or_default();
                            if let Some(c_obj) = records_snap
                                .get(&format!("call:{cref}"))
                                .filter(|v| v.is_object())
                            {
                                let rx = self.interactions.attach_recovered_pending(self, inter);
                                pending_items.push(RecoveredPendingCall {
                                    call: c_obj.clone(),
                                    interaction: inter.clone(),
                                    settled_rx: rx,
                                });
                            }
                        }
                        resume_launches.push((cid.clone(), t_id, r_id, Some(pending_items)));
                        recovered_convs.push(cid);
                        continue;
                    }
                    // P1-10 / P1-8: Drifted session with live pending HITL parks in paused(implementation-drift),
                    // while STILL pairing any failed non-HITL sibling calls from the same batch!
                    let mut drift_cursor = val["messageCount"].as_u64().unwrap_or(0);
                    let mut drift_paired = false;
                    let fallback_tid = running_turn
                        .as_ref()
                        .and_then(|t| t["turnId"].as_str())
                        .unwrap_or("recovered");
                    let fallback_rid = running_turn
                        .as_ref()
                        .and_then(|t| t["requestId"].as_str())
                        .unwrap_or("recovered");
                    for m in &msgs {
                        if m["role"].as_str() == Some("assistant")
                            && let Some(tcs) = m["toolCalls"].as_array()
                        {
                            for tc in tcs {
                                let Some(cref) = tc["callRef"].as_str() else {
                                    continue;
                                };
                                if live_call_refs.contains(cref) || !paired_refs.insert(cref.to_owned()) {
                                    continue;
                                }
                                let c_obj = updated_calls.get(cref).or_else(|| {
                                    records_snap
                                        .get(&format!("call:{cref}"))
                                        .filter(|v| v.is_object())
                                });
                                let (rc, is_err) = match c_obj {
                                    Some(co) if co["receiptContent"].is_string() => (
                                        co["receiptContent"].as_str().unwrap_or_default().to_owned(),
                                        co["receiptIsError"].as_bool().unwrap_or(true),
                                    ),
                                    _ => (
                                        error_content(
                                            "interrupted-by-crash",
                                            Some("Tool call interrupted by process crash."),
                                        ),
                                        true,
                                    ),
                                };
                                changes.push(message_change(
                                    &cid,
                                    json!({
                                        "index": drift_cursor,
                                        "role": "tool",
                                        "content": rc,
                                        "callRef": cref,
                                        "callId": tc["id"],
                                        "name": tc["name"],
                                        "isError": is_err,
                                        "turnId": m["turnId"].as_str().unwrap_or(fallback_tid),
                                        "requestId": m["requestId"].as_str().unwrap_or(fallback_rid),
                                        "createdAt": stamp,
                                    }),
                                ));
                                drift_cursor += 1;
                                drift_paired = true;
                            }
                        }
                    }
                    if drift_paired
                        || val["lifecycle"].as_str() != Some("paused")
                        || val["pauseReason"].as_str() != Some("implementation-drift")
                    {
                        let mut upd = val.clone();
                        upd["messageCount"] = json!(drift_cursor);
                        upd["lifecycle"] = json!("paused");
                        upd["pauseReason"] = json!("implementation-drift");
                        if let Some(obj) = upd.as_object_mut() {
                            obj.remove("pauseNote");
                        }
                        upd["updatedAt"] = json!(stamp);
                        changes.push(conversation_change(upd));
                    }
                    recovered_convs.push(cid);
                    continue;
                }

                // Pair ALL unpaired assistant toolCalls in declaration order right now!
                let mut cursor = val["messageCount"].as_u64().unwrap_or(0);
                let mut added_receipts = false;
                if has_unpaired {
                    for m in &msgs {
                        if m["role"].as_str() == Some("assistant")
                            && let Some(tcs) = m["toolCalls"].as_array()
                        {
                            for tc in tcs {
                                let Some(cref) = tc["callRef"].as_str() else {
                                    continue;
                                };
                                if !paired_refs.insert(cref.to_owned()) {
                                    continue;
                                }
                                let c_obj = updated_calls
                                    .get(cref)
                                    .or_else(|| {
                                        records_snap
                                            .get(&format!("call:{cref}"))
                                            .filter(|v| v.is_object())
                                    });
                                let (rc, is_err) = match c_obj {
                                    Some(co) if co["receiptContent"].is_string() => (
                                        co["receiptContent"]
                                            .as_str()
                                            .unwrap_or_default()
                                            .to_owned(),
                                        co["receiptIsError"].as_bool().unwrap_or_else(|| {
                                            matches!(
                                                co["status"].as_str(),
                                                Some("failed" | "not-executed")
                                            )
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
                                let fallback_tid = running_turn
                                    .as_ref()
                                    .and_then(|t| t["turnId"].as_str())
                                    .unwrap_or("recovered");
                                let fallback_rid = running_turn
                                    .as_ref()
                                    .and_then(|t| t["requestId"].as_str())
                                    .unwrap_or("recovered");
                                changes.push(message_change(
                                    &cid,
                                    json!({
                                        "index": cursor,
                                        "role": "tool",
                                        "content": rc,
                                        "callRef": cref,
                                        "callId": tc["id"],
                                        "name": tc["name"],
                                        "isError": is_err,
                                        "turnId": m["turnId"].as_str().unwrap_or(fallback_tid),
                                        "requestId": m["requestId"].as_str().unwrap_or(fallback_rid),
                                        "createdAt": stamp,
                                    }),
                                ));
                                cursor += 1;
                                added_receipts = true;
                            }
                        }
                    }
                }

                if val["lifecycle"].as_str() == Some("active") {
                    let had_offline_expired = expired_hitl_recs
                        .iter()
                        .any(|r| r["conversationId"].as_str() == Some(cid.as_str()));
                    if had_offline_expired
                        && let Some(ref rt) = running_turn
                        && compatible
                    {
                        if added_receipts {
                            let mut upd = val.clone();
                            upd["messageCount"] = json!(cursor);
                            upd["updatedAt"] = json!(stamp);
                            changes.push(conversation_change(upd));
                        }
                        resume_launches.push((
                            cid.clone(),
                            rt["turnId"].as_str().unwrap_or_default().to_owned(),
                            rt["requestId"].as_str().unwrap_or_default().to_owned(),
                            None,
                        ));
                        recovered_convs.push(cid);
                        continue;
                    }

                    if let Some(mut rt) = running_turn {
                        rt["status"] = json!("failed");
                        rt["code"] = json!("interrupted-by-crash");
                        rt["error"] = json!({"code": "interrupted-by-crash", "message": "Turn interrupted by crash."});
                        rt["finishedAt"] = json!(stamp);
                        changes.push(turn_change(rt));
                    }
                    let mut upd = val.clone();
                    upd["messageCount"] = json!(cursor);
                    if let Some(obj) = upd.as_object_mut() {
                        obj.remove("pauseReason");
                        obj.remove("pauseNote");
                    }
                    let next_lc = if upd["retention"].as_str() == Some("ephemeral") {
                        "closed"
                    } else {
                        "idle"
                    };
                    upd["lifecycle"] = json!(next_lc);
                    upd["updatedAt"] = json!(stamp);
                    changes.push(conversation_change(upd));
                    recovered_convs.push(cid.clone());
                    if next_lc == "idle" {
                        idle_to_drain.push(cid);
                    }
                } else if added_receipts {
                    let mut upd = val.clone();
                    upd["messageCount"] = json!(cursor);
                    upd["updatedAt"] = json!(stamp);
                    changes.push(conversation_change(upd));
                    recovered_convs.push(cid);
                } else if val["lifecycle"].as_str() == Some("idle")
                    && !load_pending_directives(&records_snap, Some(&cid), true).is_empty()
                {
                    idle_to_drain.push(cid);
                }
            }

            if !changes.is_empty() {
                st.commit_with_timeline_point(&changes, "conversation-turn")?;
            }

            let exp_ids: Vec<&str> = expired_hitl_recs
                .iter()
                .filter_map(|r| r["interactionId"].as_str())
                .collect();
            let res_ids: Vec<&str> = unexpired_by_id
                .values()
                .filter_map(|r| r["interactionId"].as_str())
                .collect();
            Ok((
                json!({
                    "recoveredConversations": recovered_convs,
                    "expiredInteractions": exp_ids,
                    "resumedInteractions": res_ids,
                }),
                compatible,
            ))
        })?;

        if !expired_hitl_recs.is_empty() {
            self.interactions
                .finalize_settled_records(&expired_hitl_recs);
        }
        for (cid, tid, rid, pending_calls) in resume_launches {
            self.driver_for(&cid)
                .start_turn(tid, rid, false, pending_calls);
        }
        if compatible {
            for cid in idle_to_drain {
                self.drain_one_follow_up(&cid).await;
            }
        }
        self.notify_state_change();
        Ok(res)
    }

    // ==================== Limits, Compaction, Rebind, Rewind, Sideband ====================

    pub async fn update_limits(&self, limits: Value) -> Result<Value> {
        let obj = limits
            .as_object()
            .ok_or_else(|| Error::new("invalid-limits", 400))?;
        let key_map: [(&str, &str); 8] = [
            ("maxSessionTokens", "max_session_tokens"),
            ("maxTurnSteps", "max_turn_steps"),
            ("maxTurnModelCalls", "max_turn_model_calls"),
            ("maxTurnToolCalls", "max_turn_tool_calls"),
            ("turnDurationMs", "turn_duration_ms"),
            ("maxQueuedInputs", "max_queued_inputs"),
            ("streamIdleTimeoutMs", "stream_idle_timeout_ms"),
            ("toolExecutionTimeoutMs", "tool_execution_timeout_ms"),
        ];
        let mut parsed: BTreeMap<String, u64> = BTreeMap::new();
        for (camel, snake) in key_map {
            if let Some(val) = obj.get(camel).or_else(|| obj.get(snake)) {
                let n = val.as_u64().filter(|n| *n >= 1).ok_or_else(|| {
                    Error::new("invalid-limits", 400).with_details(json!({"field": camel}))
                })?;
                parsed.insert(camel.to_owned(), n);
            }
        }
        self.with_state(|st| {
            for (k, v) in &parsed {
                st.limit_overrides.insert(k.clone(), *v);
            }
            let mut meta = st
                .journal
                .records()
                .get(SESSION_META_KEY)
                .cloned()
                .unwrap_or_else(|| json!({}));
            let mut overrides = meta["limitOverrides"]
                .as_object()
                .cloned()
                .unwrap_or_default();
            for (k, v) in &parsed {
                overrides.insert(k.clone(), json!(v));
            }
            meta["limitOverrides"] = Value::Object(overrides.clone());
            meta["updatedAt"] = json!(now());
            st.commit_changes(&[session_meta_change(meta)])?;
            Ok(Value::Object(overrides))
        })
    }

    pub async fn compact(
        self: &Arc<Self>,
        conversation_id: Option<&str>,
        options: Option<CompactOptions>,
    ) -> Result<Option<Value>> {
        self.ensure_compatible()?;
        let cid = self.with_state(|st| {
            let id = conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st));
            if st.get_conversation(&id).is_none() {
                return Err(Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": id})));
            }
            Ok(id)
        })?;
        self.compactor.run_manual(self, &cid, options).await
    }

    pub async fn post_event(self: &Arc<Self>, opts: PostEventOptions) -> Result<Value> {
        let source = opts.source.trim().to_owned();
        if source.is_empty() || source.len() > 128 {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "source"})));
        }
        if opts.content.trim().is_empty() || opts.content.len() > 65_536 {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "content"})));
        }
        let wake = opts.wake.as_deref().unwrap_or("always");
        if !matches!(wake, "always" | "if_active" | "never") {
            return Err(
                Error::new("invalid-input", 400).with_details(json!({"field": "wake", "wake": wake}))
            );
        }
        if let Some(ref ck) = opts.coalesce_key
            && (ck.trim().is_empty() || ck.len() > 128)
        {
            return Err(
                Error::new("invalid-input", 400).with_details(json!({"field": "coalesceKey"}))
            );
        }
        if let Some(ref rid) = opts.request_id
            && rid.trim().is_empty()
        {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "requestId"})));
        }
        if let Some(ref d) = opts.data
            && (!d.is_object() || d.to_string().len() > 65_536)
        {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "data"})));
        }

        // P0-4 Stage 1: Validate `artifactRefs` format and deduplicate in order.
        let clean_artifact_refs: Option<Vec<String>> = if let Some(ref raw_refs) = opts.artifact_refs {
            let mut seen = HashSet::new();
            let mut dedup = Vec::with_capacity(raw_refs.len());
            for r in raw_refs {
                let trimmed = r.trim();
                let is_lower_hex = |s: &str, len: usize| {
                    s.len() == len && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
                };
                let valid_fmt = is_lower_hex(trimmed, 64)
                    || crate::util::ids::is_uuid(trimmed)
                    || trimmed
                        .strip_prefix("p1.")
                        .is_some_and(|rest| is_lower_hex(rest, 64));
                if !valid_fmt {
                    return Err(Error::new("invalid-input", 400)
                        .with_details(json!({"field": "artifactRefs", "artifactRef": r})));
                }
                if seen.insert(trimmed.to_owned()) {
                    dedup.push(trimmed.to_owned());
                }
            }
            Some(dedup)
        } else {
            None
        };

        self.ensure_compatible()?;

        let cid = self.with_state(|st| {
            Ok(opts
                .conversation_id
                .clone()
                .unwrap_or_else(|| Self::foreground_id_locked(st)))
        })?;

        let clean_coalesce_key = opts.coalesce_key.as_ref().map(|s| s.trim().to_owned());
        let clean_request_id = opts.request_id.as_ref().map(|s| s.trim().to_owned());

        let fp_doc = {
            let mut d = json!({
                "source": source,
                "content": opts.content,
                "data": opts.data,
                "artifactRefs": clean_artifact_refs,
                "coalesceKey": clean_coalesce_key,
                "wake": wake,
            });
            d.sort_all_objects();
            use sha2::{Digest, Sha256};
            format!("{:x}", Sha256::digest(d.to_string().as_bytes()))
        };

        let mut launch_turn: Option<(String, String)> = None;
        let mut notify_active_drv = false;

        let out = loop {
            let mut wait_drv: Option<Arc<ConversationTurnDriver>> = None;
            let step = self.with_state(|st| -> Result<Option<Value>> {
                let conv = st.get_conversation(&cid).ok_or_else(|| {
                    Error::new("conversation-not-found", 404)
                        .with_details(json!({"conversationId": cid}))
                })?;

                if let Some(ref rid) = clean_request_id {
                    let req_key = format!("conv:{cid}:event-req:{rid}");
                    if let Some(existing) = st
                        .journal
                        .records()
                        .get(&req_key)
                        .filter(|v| v.is_object())
                    {
                        if existing["fingerprint"].as_str() != Some(fp_doc.as_str()) {
                            return Err(Error::new("request-id-conflict", 409)
                                .with_details(json!({"requestId": rid, "conversationId": cid})));
                        }
                        if let Some(stored) = existing.get("receipt").filter(|v| v.is_object()) {
                            let mut rep = stored.clone();
                            rep["replayed"] = json!(true);
                            return Ok(Some(rep));
                        }
                    }
                }

                if conv["lifecycle"].as_str() == Some("closed") {
                    return Err(Error::new("target-closed", 409)
                        .with_details(json!({"conversationId": cid})));
                }

                // P0-4 Stage 2: Verify every `artifactRef` exists & is reachable on this session's active branch!
                if let Some(ref refs) = clean_artifact_refs {
                    let recs = st.journal.records();
                    for r in refs {
                        let stripped_p1 = r.strip_prefix("p1.").unwrap_or(r.as_str());
                        let mut found = false;
                        if let Some(direct) = recs.get(&format!("call:{r}")).filter(|v| v.is_object())
                            && direct["status"].as_str() == Some("succeeded")
                            && direct.get("evidence").is_some_and(|e| !e.is_null())
                        {
                            found = true;
                        }
                        if !found {
                            for (k, v) in recs {
                                if k.starts_with("call:") && v.is_object() {
                                    if v["status"].as_str() == Some("succeeded")
                                        && (v["evidence"]["artifactRef"].as_str() == Some(r.as_str())
                                            || v["evidence"]["artifactRef"].as_str()
                                                == Some(stripped_p1)
                                            || v["continuation"]["p1"].as_str() == Some(r.as_str())
                                            || v["continuation"]["digest"].as_str()
                                                == Some(r.as_str()))
                                    {
                                        found = true;
                                        break;
                                    }
                                } else if k.contains(":msg:") && v.is_object()
                                    && let Some(parts) = v["parts"].as_array()
                                    && parts.iter().any(|p| {
                                        p["artifactRef"].as_str() == Some(stripped_p1)
                                            || p["sha256"].as_str() == Some(stripped_p1)
                                    })
                                {
                                    found = true;
                                    break;
                                }
                            }
                        }
                        if !found {
                            return Err(Error::new("artifact-not-found", 404)
                                .with_details(json!({"artifactRef": r})));
                        }
                    }
                }

                let lc = conv["lifecycle"].as_str().unwrap_or("idle");
                let drv_running = self.is_driver_running(&cid);
                if wake == "always" && lc == "idle" && drv_running {
                    wait_drv = self.drivers.lock().unwrap().get(&cid).cloned();
                    return Ok(None);
                }

                let (inbox_rec, coalesced, coalesce_count, effective_wake) =
                    build_or_coalesce_external_inbox_record(
                        st.journal.records(),
                        &cid,
                        &source,
                        &opts.content,
                        opts.data.as_ref(),
                        clean_artifact_refs.as_deref(),
                        clean_coalesce_key.as_deref(),
                        wake,
                    );
                let msg_id = inbox_rec["messageId"].as_str().unwrap_or_default().to_owned();
                let mut changes = vec![inbox_change(&cid, inbox_rec)];
                let stamp = now();
                let mut woke = false;
                let mut started_tid: Option<String> = None;

                // Strictly respect `Paused` and pending `ask_user`!
                let has_pending_ask =
                    load_interactions(st.journal.records(), Some(&cid), Some("pending"))
                        .iter()
                        .any(|i| i["kind"].as_str() == Some("ask_user"));

                let delivery = if lc == "paused" {
                    "queued_paused"
                } else if lc == "idle" && !drv_running {
                    if !has_pending_ask && effective_wake == "always" {
                        let tid = new_ref();
                        let rid = clean_request_id
                            .clone()
                            .unwrap_or_else(|| format!("event_{}", &new_ref()[..12]));
                        let mut upd = conv;
                        upd["lifecycle"] = json!("active");
                        upd["updatedAt"] = json!(stamp);
                        changes.push(turn_change(json!({
                            "turnId": tid,
                            "conversationId": cid,
                            "requestId": rid,
                            "status": "running",
                            "createdAt": stamp,
                        })));
                        changes.push(conversation_change(upd));
                        launch_turn = Some((tid.clone(), rid));
                        started_tid = Some(tid);
                        woke = true;
                        "woke_idle_turn"
                    } else {
                        "queued_idle"
                    }
                } else {
                    if !has_pending_ask && effective_wake != "never" {
                        notify_active_drv = true;
                        woke = true;
                    }
                    "queued_active_turn"
                };

                let next_seq = st.journal.seq() + 1;
                let mut res = json!({
                    "conversationId": cid,
                    "messageId": msg_id,
                    "status": if woke { "woken" } else { "queued" },
                    "delivery": delivery,
                    "woke": woke,
                    "coalesced": coalesced,
                    "coalesceCount": coalesce_count,
                    "commitSeq": next_seq,
                    "replayed": false,
                });
                if let Some(ref rid) = clean_request_id {
                    res["requestId"] = json!(rid);
                }
                if let Some(ref tid) = started_tid {
                    res["turnId"] = json!(tid);
                }

                if let Some(ref rid) = clean_request_id {
                    changes.push(json!({
                        "id": format!("conv:{cid}:event-req:{rid}"),
                        "value": {
                            "requestId": rid,
                            "conversationId": cid,
                            "fingerprint": fp_doc,
                            "receipt": res.clone(),
                            "createdAt": stamp,
                        },
                    }));
                }

                let seq = st.commit_changes(&changes)?;
                res["commitSeq"] = json!(seq);
                Ok(Some(res))
            })?;

            if let Some(drv) = wait_drv {
                drv.wait_until_stopped().await;
                continue;
            }
            if let Some(v) = step {
                break v;
            }
        };

        let should_notify = launch_turn.is_some() || notify_active_drv;
        if !self.resources_closed.load(Ordering::SeqCst) {
            if let Some((tid, rid)) = launch_turn {
                self.driver_for(&cid).start_turn(tid, rid, true, None);
            } else if notify_active_drv {
                self.driver_for(&cid).notify_boundary();
            }
        }
        // P0-5: NEVER fire `notify_state_change` on `wake: "never"` (or `Paused`/`ask_user`),
        // otherwise `conversation_observe(wait=true)` would spuriously wake up!
        if should_notify {
            self.notify_state_change();
        }
        Ok(out)
    }

    pub async fn rebind(
        &self,
        expected_commit_seq: Option<u64>,
        expected_hash: Option<&str>,
    ) -> Result<Value> {
        self.with_state(|st| {
            if self.is_busy_locked(st) {
                return Err(Error::new("session-busy", 409));
            }
            if let Some(exp_seq) = expected_commit_seq
                && st.journal.seq() != exp_seq
            {
                return Err(Error::new("stale-branch", 409).with_details(json!({
                    "expectedCommitSeq": exp_seq,
                    "actual": st.journal.seq(),
                })));
            }
            let snap = self.surface_snapshot();
            let records = st.journal.records();
            if let Some(root_pid) = records
                .get(SESSION_META_KEY)
                .and_then(|m| m["rootProfileId"].as_str())
                && !root_pid.is_empty()
                && !snap.profiles.contains_key(root_pid)
            {
                return Err(Error::new("profile-not-found", 404)
                    .with_details(json!({"profileId": root_pid})));
            }
            for (k, v) in records {
                if k.starts_with(CONVERSATION_PREFIX)
                    && v.is_object()
                    && let Some(pk) = v["profileKey"].as_str()
                    && !pk.is_empty()
                    && !snap.profiles.contains_key(pk)
                {
                    return Err(Error::new("profile-not-found", 404)
                        .with_details(json!({"profileId": pk})));
                }
            }
            let info = self.implementation_info_for_surface_locked(st, &snap);
            let avail = info["availableHash"].as_str().unwrap_or_default().to_owned();
            if let Some(eh) = expected_hash
                && avail != eh
            {
                return Err(Error::new("implementation-mismatch", 409).with_details(json!({
                    "expectedHash": eh,
                    "availableHash": avail,
                })));
            }
            // Binding is session-global (does NOT create a timeline node or advance branch head!).
            st.journal.append(&[json!({
                "id": BINDING_KEY,
                "value": binding_record(&avail, &now()),
            })])?;
            Ok(self.implementation_info_locked(st))
        })
    }

    pub async fn rewind(
        &self,
        point_id: &str,
        expected_head: Option<(&str, &str)>,
        operation_id: Option<&str>,
    ) -> Result<Value> {
        self.ensure_compatible()?;
        let res = self.with_state(|st| {
            if let Some(op_id) = operation_id
                && st
                    .journal
                    .records()
                    .get(&format!("rewind-op:{op_id}"))
                    .is_some_and(Value::is_object)
            {
                return rewind_to_safe_point(
                    &mut st.journal,
                    point_id,
                    expected_head,
                    Some(op_id),
                    None::<fn(&str, &[String]) -> Option<Value>>,
                );
            }
            if self.is_busy_locked(st) {
                return Err(Error::new("rewind-busy", 409));
            }
            let cur_bound = st
                .journal
                .records()
                .get(BINDING_KEY)
                .and_then(|b| b["boundHash"].as_str())
                .map(str::to_owned);
            let snap = self.surface_snapshot();
            let reconcile = |root_pid: &str, post_profiles: &[String]| -> Option<Value> {
                if !root_pid.is_empty() && !snap.profiles.contains_key(root_pid) {
                    return None;
                }
                if post_profiles.iter().any(|p| !snap.profiles.contains_key(p)) {
                    return None;
                }
                let new_hash = compute_session_implementation_hash(
                    root_pid,
                    &snap.profiles,
                    &snap.providers,
                    &snap.core_tools,
                    snap.workspace_instructions.as_deref(),
                    post_profiles,
                );
                if cur_bound.as_deref() == Some(new_hash.as_str()) {
                    return None;
                }
                Some(json!({"id": BINDING_KEY, "value": binding_record(&new_hash, &now())}))
            };
            rewind_to_safe_point(
                &mut st.journal,
                point_id,
                expected_head,
                operation_id,
                Some(reconcile),
            )
        })?;
        self.notify_state_change();
        Ok(res)
    }

    pub async fn run_sideband_for(
        self: &Arc<Self>,
        cid: &str,
        opts: SidebandOptions,
    ) -> Result<Option<Value>> {
        self.ensure_compatible()?;
        run_sideband(self, cid, opts).await
    }

    // ==================== Delegation Host Hooks ====================

    pub(crate) async fn spawn_child(
        self: &Arc<Self>,
        parent_cid: &str,
        parent_turn_id: &str,
        call_ref: &str,
        args: &Value,
        call_cancel: &watch::Receiver<bool>,
        batch_abort: &watch::Receiver<bool>,
    ) -> Result<Value> {
        self.ensure_compatible()?;

        struct SpawnReservationGuard<'a> {
            session: &'a Session,
            parent_cid: String,
            child_cid: String,
            active: bool,
        }
        impl Drop for SpawnReservationGuard<'_> {
            fn drop(&mut self) {
                if !self.active {
                    return;
                }
                {
                    let mut st = self.session.state.lock().unwrap();
                    st.pending_spawn_ids.remove(&self.child_cid);
                    st.pending_spawn_profiles.remove(&self.child_cid);
                    if let Some(cnt) = st.pending_spawn_counts_by_parent.get_mut(&self.parent_cid) {
                        *cnt = cnt.saturating_sub(1);
                        if *cnt == 0 {
                            st.pending_spawn_counts_by_parent.remove(&self.parent_cid);
                        }
                    }
                }
                self.session.notify_state_change();
            }
        }

        let child_cid = args["conversationId"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("conv_{}", &new_ref()[..12]));
        let mut opts =
            CreateConversationOptions::new(args["profileId"].as_str().unwrap_or_default());
        opts.parent_id = Some(parent_cid.to_owned());
        opts.conversation_id = Some(child_cid.clone());
        opts.retention = args["retention"].as_str().map(str::to_owned);
        opts.tools = args["tools"].as_array().map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        });
        opts.model = args["model"].as_str().map(str::to_owned);
        opts.instructions = args["instructions"].as_str().map(str::to_owned);
        let rem_cap = args["remainingDepth"].as_u64();
        let allow_ask_override = args["allowAskUser"].as_bool();

        // Phase 1 (short commit lock, ZERO .await): dry-run validate topology & delegation + reserve ID & child slot!
        let (parent_profile_id, parent_metadata) =
            self.with_state(|st| -> Result<(String, Option<Value>)> {
                if *call_cancel.borrow() || *batch_abort.borrow() {
                    return Err(Error::new("cancelled", 499));
                }
                let parent = st.get_conversation(parent_cid).ok_or_else(|| {
                    Error::new("conversation-not-found", 404)
                        .with_details(json!({"conversationId": parent_cid}))
                })?;
                let active_tid = load_conversation_turns(st.journal.records(), parent_cid)
                    .into_iter()
                    .rev()
                    .find(|t| t["status"].as_str() == Some("running"))
                    .and_then(|t| t["turnId"].as_str().map(str::to_owned));
                if parent["lifecycle"].as_str() != Some("active")
                    || active_tid.as_deref() != Some(parent_turn_id)
                {
                    return Err(Error::new("cancelled", 499));
                }
                self.conversations().prepare_conversation_locked(
                    st,
                    &opts,
                    true,
                    rem_cap,
                    allow_ask_override,
                )?;
                st.pending_spawn_ids.insert(child_cid.clone());
                st.pending_spawn_profiles
                    .insert(child_cid.clone(), opts.profile_id.clone());
                *st.pending_spawn_counts_by_parent
                    .entry(parent_cid.to_owned())
                    .or_insert(0) += 1;
                let ppid = parent["profileKey"].as_str().unwrap_or_default().to_owned();
                let pmeta = parent.get("metadata").filter(|v| v.is_object()).cloned();
                Ok((ppid, pmeta))
            })?;

        let mut guard = SpawnReservationGuard {
            session: self,
            parent_cid: parent_cid.to_owned(),
            child_cid: child_cid.clone(),
            active: true,
        };

        // Outside commit lock: invoke optional host `resolve_spawn_metadata` hook racing with cancellation!
        if let Some(ref hook) = self.resolve_spawn_metadata {
            let mut cc_rx = call_cancel.clone();
            let mut ba_rx = batch_abort.clone();
            if *cc_rx.borrow() || *ba_rx.borrow() {
                return Err(Error::new("cancelled", 499));
            }
            let ctx = ResolveSpawnMetadataContext {
                session_id: self.session_id.clone(),
                parent_conversation_id: parent_cid.to_owned(),
                parent_profile_id,
                parent_metadata,
                child_conversation_id: child_cid.clone(),
                profile_id: opts.profile_id.clone(),
            };
            let hook_res = tokio::select! {
                res = hook(ctx) => res,
                _ = async {
                    while !*cc_rx.borrow_and_update() {
                        if cc_rx.changed().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    }
                } => return Err(Error::new("cancelled", 499)),
                _ = async {
                    while !*ba_rx.borrow_and_update() {
                        if ba_rx.changed().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    }
                } => return Err(Error::new("cancelled", 499)),
            }?;
            match hook_res {
                Some(m) => {
                    if !m.is_object() || m.to_string().len() > 16_384 {
                        return Err(Error::new("invalid-input", 400)
                            .with_details(json!({"field": "metadata"})));
                    }
                    opts.metadata = Some(m);
                }
                None => {
                    opts.metadata = None;
                }
            }
        } else {
            opts.metadata = parent_metadata;
        }

        // Phase 2 (short commit lock, ZERO .await): re-verify parent still active on same turn, commit child + optional initial turn!
        let (rec, launch_child) =
            self.with_state(|st| -> Result<(Value, Option<(String, String)>)> {
                if *call_cancel.borrow() || *batch_abort.borrow() {
                    return Err(Error::new("cancelled", 499));
                }
                let parent = st
                    .get_conversation(parent_cid)
                    .ok_or_else(|| Error::new("cancelled", 499))?;
                let active_tid = load_conversation_turns(st.journal.records(), parent_cid)
                    .into_iter()
                    .rev()
                    .find(|t| t["status"].as_str() == Some("running"))
                    .and_then(|t| t["turnId"].as_str().map(str::to_owned));
                if parent["lifecycle"].as_str() != Some("active")
                    || active_tid.as_deref() != Some(parent_turn_id)
                {
                    return Err(Error::new("cancelled", 499));
                }

                st.pending_spawn_ids.remove(&child_cid);
                st.pending_spawn_profiles.remove(&child_cid);
                if let Some(cnt) = st.pending_spawn_counts_by_parent.get_mut(parent_cid) {
                    *cnt = cnt.saturating_sub(1);
                    if *cnt == 0 {
                        st.pending_spawn_counts_by_parent.remove(parent_cid);
                    }
                }
                guard.active = false;

                let mut conv_rec = self.conversations().prepare_conversation_locked(
                    st,
                    &opts,
                    true,
                    rem_cap,
                    allow_ask_override,
                )?;
                let stamp = conv_rec["createdAt"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                conv_rec["createdBy"] = json!({
                    "kind": "delegation",
                    "callerId": parent_cid,
                    "turnId": parent_turn_id,
                    "callRef": call_ref,
                });

                let mut changes = Vec::new();
                let mut child_launch = None;
                if let Some(init_msg) = args["initialMessage"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                {
                    let child_tid = new_ref();
                    let child_rid = new_ref();
                    conv_rec["lifecycle"] = json!("active");
                    conv_rec["activeTurnId"] = json!(child_tid);
                    conv_rec["messageCount"] = json!(1);
                    changes.push(message_change(
                        &child_cid,
                        json!({
                            "index": 0,
                            "role": "user",
                            "content": init_msg,
                            "turnId": child_tid,
                            "requestId": child_rid,
                            "createdAt": stamp,
                        }),
                    ));
                    changes.push(turn_change(json!({
                        "turnId": child_tid,
                        "conversationId": child_cid,
                        "requestId": child_rid,
                        "status": "running",
                        "createdAt": stamp,
                    })));
                    child_launch = Some((child_tid, child_rid));
                }
                changes.push(conversation_change(conv_rec.clone()));
                self.conversations().append_expanded_binding_if_needed(
                    st,
                    &opts.profile_id,
                    &stamp,
                    &mut changes,
                );
                st.commit_changes(&changes)?;
                Ok((conv_rec, child_launch))
            })?;

        let launched_turn_id = if let Some((ref child_tid, ref child_rid)) = launch_child {
            if !self.resources_closed.load(Ordering::SeqCst) {
                self.driver_for(&child_cid).start_turn(
                    child_tid.clone(),
                    child_rid.clone(),
                    true,
                    None,
                );
            }
            Some(child_tid.clone())
        } else {
            None
        };
        self.notify_state_change();

        let mut out = json!({
            "conversationId": child_cid,
            "parentId": rec["parentId"],
            "profileId": rec["profileKey"],
            "retention": rec["retention"],
            "lifecycle": rec["lifecycle"],
            "depth": rec["depth"],
            "remainingDepth": rec["remainingDepth"],
        });
        if let Some(tid) = launched_turn_id {
            out["turnId"] = json!(tid);
        }
        if let Some(m) = rec.get("metadata").filter(|v| v.is_object()) {
            out["metadata"] = m.clone();
        }
        Ok(out)
    }

    pub(crate) fn resolve_observe_targets(
        &self,
        caller_id: &str,
        requested: Option<&[String]>,
    ) -> Vec<String> {
        if let Some(ids) = requested {
            return ids.to_vec();
        }
        self.with_state(|st| {
            Ok(children_of_in_records(st.journal.records(), caller_id, true)
                .into_iter()
                .filter_map(|c| c["conversationId"].as_str().map(str::to_owned))
                .collect())
        })
        .unwrap_or_default()
    }

    pub(crate) fn snapshot_observe_item(&self, caller_id: &str, cid: &str) -> Option<Value> {
        self.with_state(|st| {
            let records = st.journal.records();
            let Some(conv) = st.get_conversation(cid) else {
                return Ok(None);
            };
            let turns = load_conversation_turns(records, cid);
            let last_turn = turns.last();
            let mut out = json!({
                "conversationId": cid,
                "parentId": conv["parentId"],
                "profileKey": conv["profileKey"],
                "retention": conv["retention"],
                "lifecycle": conv["lifecycle"],
                "messageCount": conv["messageCount"],
            });
            if let Some(pr) = conv.get("pauseReason").filter(|v| !v.is_null()) {
                out["pauseReason"] = pr.clone();
            }
            if let Some(pn) = conv.get("pauseNote").filter(|v| !v.is_null()) {
                out["pauseNote"] = pn.clone();
            }
            if let Some(lt) = last_turn {
                out["lastTurnStatus"] = lt["status"].clone();
                if lt["status"].as_str() == Some("completed") {
                    out["lastOutput"] = lt["output"].clone();
                    out["lastTurnOutput"] = lt["output"].clone();
                }
            }
            let snap = self.surface_snapshot();
            let caller_prof = st
                .get_conversation(caller_id)
                .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                .and_then(|pk| snap.profiles.get(&pk));
            let target_prof = conv["profileKey"]
                .as_str()
                .and_then(|pk| snap.profiles.get(pk));
            let can_see_board = can_read_conversation_task_board(
                caller_id,
                cid,
                caller_prof,
                target_prof,
                |anc, tgt| is_descendant_in_records(records, anc, tgt),
            );
            if can_see_board
                && let Some(board) = load_task_board(records, cid)
            {
                out["activeHeadline"] = board["activeHeadline"].clone();
                out["taskBoard"] = board["summary"].clone();
            }
            Ok(Some(out))
        })
        .ok()
        .flatten()
    }

    /// Wake target peer after durable inbox delivery (called inside `with_state` commit lock!).
    pub(crate) fn wake_peer_locked(
        self: &Arc<Self>,
        st: &mut SessionState,
        target_id: &str,
        _mode: &str,
    ) -> bool {
        let Some(conv) = st.get_conversation(target_id) else {
            return false;
        };
        let lc = conv["lifecycle"].as_str().unwrap_or_default();
        if matches!(lc, "closed" | "paused") {
            return false;
        }
        let drv = self.driver_for(target_id);
        if lc == "idle" && !drv.is_running() {
            let stamp = now();
            let turn_id = new_ref();
            let req_id = format!("inbox_{}", &new_ref()[..12]);
            let mut upd = conv;
            upd["lifecycle"] = json!("active");
            upd["updatedAt"] = json!(stamp);
            if st
                .commit_changes(&[
                    turn_change(json!({
                        "turnId": turn_id,
                        "conversationId": target_id,
                        "requestId": req_id,
                        "status": "running",
                        "createdAt": stamp,
                    })),
                    conversation_change(upd),
                ])
                .is_ok()
            {
                drv.start_turn(turn_id, req_id, true, None);
                return true;
            }
            return false;
        }
        if drv.is_running() {
            drv.notify_boundary();
            return true;
        }
        false
    }

    // ==================== Idle & Close ====================

    /// Await until all active TurnDrivers and queued follow-up drains settle (P0-3 strict timeout!).
    pub async fn when_idle(self: &Arc<Self>, timeout: Option<Duration>) -> Result<()> {
        self.with_state(|_| Ok(()))?;
        let deadline = timeout.map(|d| tokio::time::Instant::now() + d);

        loop {
            // P0-2: Register & enable Notify BEFORE checking drivers/pending so wakeups are NEVER lost!
            let notified = self.state_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            // R2-P1-3: Re-check session open state EVERY iteration (after enabling notify) so close()
            // wakes parked callers immediately with 503 session-closed instead of hanging!
            self.with_state(|_| Ok(()))?;

            let running_notifiers: Vec<Arc<Notify>> = self
                .drivers
                .lock()
                .unwrap()
                .values()
                .filter(|d| d.is_running())
                .map(|d| d.done_notifier())
                .collect();

            if running_notifiers.is_empty() {
                tokio::task::yield_now().await;
                if !self.any_driver_running() {
                    let (has_active_conv, pending_idle) = self.with_state(|st| {
                        let records = st.journal.records();
                        let mut any_active = false;
                        let mut cids = Vec::new();
                        for (k, v) in records {
                            if k.starts_with(CONVERSATION_PREFIX) && v.is_object() {
                                let lc = v["lifecycle"].as_str();
                                if lc == Some("active") {
                                    any_active = true;
                                } else if lc == Some("idle")
                                    && let Some(cid) = v["conversationId"].as_str()
                                    && !load_pending_directives(records, Some(cid), true).is_empty()
                                {
                                    cids.push(cid.to_owned());
                                }
                            }
                        }
                        Ok((any_active, cids))
                    })?;
                    if !has_active_conv && pending_idle.is_empty() && !self.any_driver_running() {
                        return Ok(());
                    }
                    for cid in pending_idle {
                        self.drain_one_follow_up(&cid).await;
                    }
                    if !has_active_conv {
                        continue;
                    }
                }
            }

            // P0-3: Check raw remaining deadline BEFORE awaiting so timeout ALWAYS fires!
            if let Some(dl) = deadline {
                let now_i = tokio::time::Instant::now();
                if now_i >= dl {
                    return Err(Error::new("timeout", 408));
                }
                let rem = dl - now_i;
                tokio::select! {
                    _ = &mut notified => {}
                    _ = tokio::time::sleep(rem) => {}
                }
            } else {
                notified.await;
            }
        }
    }

    pub async fn close(&self) {
        if self.resources_closed.swap(true, Ordering::SeqCst) {
            let mut rx = self.close_done_tx.subscribe();
            while !*rx.borrow_and_update() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
            return;
        }
        // Notify host immediately before awaiting drain so concurrent open/fork/delete cannot grab a closing handle.
        if let Some(ref cb) = self.on_closing {
            cb(&self.session_id);
        }

        // RAII guard guarantees journal close, resource teardown, on_close (session lock release),
        // and close_done broadcast ALWAYS fire even on future cancellation or panic.
        struct CloseFinalizeGuard<'a> {
            session: &'a Session,
        }
        impl Drop for CloseFinalizeGuard<'_> {
            fn drop(&mut self) {
                {
                    let mut st = self
                        .session
                        .state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    st.closed = true;
                    st.journal.close();
                }
                self.session.state_notify.notify_waiters();
                self.session.interactions.close();
                self.session.watch_hub.close();
                if !self.session.on_close_fired.swap(true, Ordering::SeqCst)
                    && let Some(ref cb) = self.session.on_close
                {
                    cb(&self.session.session_id);
                }
                self.session.close_done_tx.send_replace(true);
            }
        }
        let _finalize_guard = CloseFinalizeGuard { session: self };

        // R2-P1-3: Wake any waiters parked in `when_idle(None)` immediately so they observe
        // `resources_closed == true` via `with_state()` and exit with `503 session-closed`.
        self.state_notify.notify_waiters();

        // P0-5: Abort live drivers, compactor, and background tasks FIRST while st.closed is STILL false
        // so SidebandCancelGuard::drop can commit "cancelled" attempt terminals cleanly via with_state_for_shutdown!
        let drvs: Vec<Arc<ConversationTurnDriver>> =
            self.drivers.lock().unwrap().values().cloned().collect();
        for d in drvs {
            if d.is_running() {
                d.abort_for_cancel().await;
            }
        }
        self.compactor.close().await;
        self.background_tasks.close().await;

        // Abort any late-starting driver that was between with_state unlock and start_turn right as close began.
        let late_drvs: Vec<Arc<ConversationTurnDriver>> =
            self.drivers.lock().unwrap().values().cloned().collect();
        for d in late_drvs {
            if d.is_running() {
                d.abort_for_cancel().await;
            }
        }

        // P0-5: Atomically settle any active running turns, running calls, pending HITL interactions,
        // orphaned pending attempts, and unpaired assistant(toolCalls) BEFORE marking st.closed = true!
        let mut cancelled_hitl: Vec<Value> = Vec::new();
        {
            let mut st = self.state.lock().unwrap();
            if !st.closed {
                let stamp = now();
                let records_snap = st.journal.records().clone();
                let mut changes: Vec<Value> = Vec::new();
                let mut closed_call_receipts: HashMap<String, (String, bool)> = HashMap::new();

                for (key, val) in &records_snap {
                    if key.starts_with("attempt:")
                        && val.is_object()
                        && val["status"].as_str() == Some("pending")
                    {
                        let mut upd_att = val.clone();
                        upd_att["status"] = json!("cancelled");
                        upd_att["error"] = json!({"code": "session-closed"});
                        upd_att["finishedAt"] = json!(stamp);
                        changes.push(attempt_change(upd_att));
                    } else if key.starts_with("call:")
                        && val.is_object()
                        && val["status"].as_str() == Some("running")
                        && val["conversationId"]
                            .as_str()
                            .and_then(|ccid| records_snap.get(&conversation_key(ccid)))
                            .and_then(|c| c["lifecycle"].as_str())
                            == Some("active")
                    {
                        let dispatched = val["dispatchStarted"].as_bool().unwrap_or(false);
                        let tname = val["name"].as_str().unwrap_or_default();
                        let replay_safe = self
                            .surface_snapshot()
                            .all_tools
                            .get(tname)
                            .is_some_and(|t| t.replay == "safe");
                        // R2-P2-2: Classify dispatched non-idempotent tools as result-unknown + effectUncertain!
                        let uncertain = dispatched && !replay_safe;
                        let code = if uncertain {
                            "result-unknown"
                        } else {
                            "session-closed"
                        };
                        let msg = if uncertain {
                            "Non-idempotent tool call was interrupted by session close after dispatch started; external side effect is uncertain."
                        } else {
                            "Session closed before tool completed."
                        };
                        let rc = error_content(code, Some(msg));
                        let mut upd_call = val.clone();
                        upd_call["status"] = json!(if dispatched { "failed" } else { "not-executed" });
                        upd_call["error"] = json!({"code": code, "effectUncertain": uncertain});
                        if uncertain {
                            upd_call["effectUncertain"] = json!(true);
                        }
                        upd_call["receiptContent"] = json!(rc);
                        upd_call["receiptIsError"] = json!(true);
                        upd_call["finishedAt"] = json!(stamp);
                        if let Some(cr) = upd_call["callRef"].as_str() {
                            closed_call_receipts.insert(cr.to_owned(), (rc, true));
                        }
                        changes.push(call_change(upd_call));
                    }
                }

                for (key, val) in &records_snap {
                    if !key.starts_with(CONVERSATION_PREFIX) || !val.is_object() {
                        continue;
                    }
                    // [P1-1]: Restrict close() fallback turn/tool/HITL cancellation strictly to `active`
                    // conversations so `paused` (`host_pause` / `user_interrupt` / `quota_paused` / `implementation-drift`)
                    // conversations preserve their parked `status == "running"` TurnRecord across cold reopen!
                    if val["lifecycle"].as_str() != Some("active") {
                        continue;
                    }
                    let cid = val["conversationId"].as_str().unwrap_or_default();
                    let (h_ch, h_recs) =
                        InteractionChannel::build_cancel_changes_for_conversation_locked(
                            &records_snap,
                            cid,
                        );
                    changes.extend(h_ch);
                    cancelled_hitl.extend(h_recs);

                    let mut active_tid: Option<String> = None;
                    let mut active_rid: Option<String> = None;
                    for mut t in load_conversation_turns(&records_snap, cid) {
                        if t["status"].as_str() == Some("running") {
                            active_tid = t["turnId"].as_str().map(str::to_owned);
                            active_rid = t["requestId"].as_str().map(str::to_owned);
                            t["status"] = json!("cancelled");
                            t["finishedAt"] = json!(stamp);
                            changes.push(turn_change(t));
                        }
                    }

                    let msgs = load_conversation_messages(&records_snap, cid);
                    let mut paired_refs: HashSet<String> = msgs
                        .iter()
                        .filter(|m| m["role"].as_str() == Some("tool"))
                        .filter_map(|m| m["callRef"].as_str().map(str::to_owned))
                        .collect();
                    let mut cursor = val["messageCount"].as_u64().unwrap_or(0);
                    let mut added_msg = false;
                    for m in &msgs {
                        if m["role"].as_str() == Some("assistant")
                            && let Some(tcs) = m["toolCalls"].as_array()
                        {
                            for tc in tcs {
                                let Some(cref) = tc["callRef"].as_str() else {
                                    continue;
                                };
                                if !paired_refs.insert(cref.to_owned()) {
                                    continue;
                                }
                                let (rc, is_err) = if let Some((c, e)) = closed_call_receipts.get(cref) {
                                    (c.clone(), *e)
                                } else if let Some(co) = records_snap
                                    .get(&format!("call:{cref}"))
                                    .filter(|v| v.is_object())
                                    && co["receiptContent"].is_string()
                                {
                                    (
                                        co["receiptContent"].as_str().unwrap_or_default().to_owned(),
                                        co["receiptIsError"].as_bool().unwrap_or(true),
                                    )
                                } else {
                                    (
                                        error_content(
                                            "session-closed",
                                            Some("Session closed before tool completed."),
                                        ),
                                        true,
                                    )
                                };
                                changes.push(message_change(
                                    cid,
                                    json!({
                                        "index": cursor,
                                        "role": "tool",
                                        "content": rc,
                                        "callRef": cref,
                                        "callId": tc["id"],
                                        "name": tc["name"],
                                        "isError": is_err,
                                        "turnId": m["turnId"].as_str().or(active_tid.as_deref()).unwrap_or("closed"),
                                        "requestId": m["requestId"].as_str().or(active_rid.as_deref()).unwrap_or("closed"),
                                        "createdAt": stamp,
                                    }),
                                ));
                                cursor += 1;
                                added_msg = true;
                            }
                        }
                    }

                    if added_msg || val["lifecycle"].as_str() == Some("active") {
                        let mut upd = val.clone();
                        upd["messageCount"] = json!(cursor);
                        if upd["lifecycle"].as_str() == Some("active") {
                            if upd["retention"].as_str() == Some("ephemeral") {
                                upd["lifecycle"] = json!("closed");
                                upd["closedAt"] = json!(stamp);
                            } else {
                                upd["lifecycle"] = json!("idle");
                            }
                        }
                        upd["updatedAt"] = json!(stamp);
                        changes.push(conversation_change(upd));
                    }
                }

                if !changes.is_empty() {
                    // Closing is NOT a forkable safe-point boundary; commit paired closing receipts directly.
                    let _ = st.commit_changes(&changes);
                }
                st.closed = true;
                st.journal.close();
            }
        }
        self.state_notify.notify_waiters();

        if !cancelled_hitl.is_empty() {
            self.interactions.finalize_settled_records(&cancelled_hitl);
        }
        // CloseFinalizeGuard::drop closes interactions/watch_hub, invokes on_close (releasing any
        // held session lock AFTER journal close), and notifies all concurrent close() waiters.
        drop(_finalize_guard);
    }
}
