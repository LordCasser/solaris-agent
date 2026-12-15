//! Lean Session coordinator: wraps Layer 4 [`SessionCore`] with conversation drivers,
//! single-flight compaction, wait graph, HITL channel, watch hub, read views, `when_idle`,
//! and single-flight `close`.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::{Notify, watch};

use crate::definitions::{
    BoxFuture, ConversationConfigurePatch, ProfileDefinition, ResolveSpawnFn,
};
use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::observation::indexed::{
    ArtifactSlice, ArtifactSource, BranchSummary, MessageSummariesOptions, MessageSummaryPage,
    MessagesPage, MessagesPageOptions, ReadArtifactOptions, ToolFactsByRefsOptions,
    ToolFactsByRefsResult, ToolFactsOptions, project_artifact_source, project_branches,
    project_message_summaries, project_messages_page, project_read_artifact,
    project_tool_facts_by_refs, project_tool_facts_from_journal, project_tool_value_from_journal,
    project_turns_in_branch,
};
use crate::observation::views::{
    project_context_budget, project_conversation_activity, project_conversation_context_full,
    project_session_view,
};
use crate::observation::watch::{WatchHub, WatchServerOptions};
use crate::records::attempt::{UsageQuery, attempt_change};
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, conversation_change, conversation_key,
    load_conversation_turns, load_pending_directives, message_change, turn_change,
};
use crate::records::delegation::{
    build_terminal_delegation_outcome, collect_active_delegation_edges, delegation_change,
};
use crate::records::runtime_event::materialize_staged_events_into_changes;
use crate::records::summary::DELEGATION_PREFIX;
use crate::records::task_board::load_task_board;
use crate::runtime::collaboration::inbox::{has_always_wake_inbox, has_pending_ask_user};
use crate::runtime::collaboration::settlement::settle_delegations_for_target_turn_locked;
use crate::runtime::collaboration::wait_graph::DependencyWaitGraph;
use crate::runtime::execution::compaction::{CompactOptions, ConversationCompactor};
use crate::runtime::execution::recovery::recover_session;
use crate::runtime::execution::turn_driver::{ConversationTurnDriver, ExecutionHost};
use crate::runtime::host::{SessionCore, WatchEventSink};
use crate::runtime::interaction::{InteractionCallbackFn, InteractionChannel};
use crate::runtime::model_error_policy::ModelErrorPolicy;
use crate::runtime::scheduler::background::{BackgroundTaskManager, DEFAULT_MAX_BACKGROUND_TASKS};
use crate::runtime::sideband::{SidebandOptions, run_sideband};
use crate::runtime::tools::records::{call_change, error_content, is_persisted_call_replay_safe};
use crate::session::conversation::ConversationHandle;
use crate::session::registry::ConversationRegistry;
use crate::storage::Journal;
use crate::surface::{
    BindingFallbackPhase, BindingFallbackPolicy, EffectiveSurface, HostSurfaceSnapshot,
    InFlightToolTracker,
};
use crate::util::time::now;

pub use crate::definitions::CredentialResolverFn;
pub(crate) use crate::runtime::host::SessionState;
pub use super::events::PostToInboxOptions;

pub(super) type InFlightSlot = watch::Receiver<Option<std::result::Result<(Value, String), Error>>>;

/// One persistent multi-Conversation agent session backed by an fsynced JSONL Journal.
pub struct Session {
    pub(super) core: Arc<SessionCore>,
    self_weak: OnceLock<Weak<Session>>,
    pub(super) on_closing: Option<Arc<dyn Fn(&str) + Send + Sync>>,
    pub(super) on_close: Option<Arc<dyn Fn(&str) + Send + Sync>>,
    pub(super) on_close_fired: AtomicBool,
    pub(super) close_done_tx: watch::Sender<bool>,
    pub(super) in_flight_directives: Mutex<HashMap<(String, String), InFlightSlot>>,
    pub(super) in_flight_sidebands: Mutex<HashMap<String, usize>>,
    pub(super) drivers: Mutex<HashMap<String, Arc<ConversationTurnDriver>>>,
    pub(super) watch_hub: Arc<WatchHub>,
    pub(super) wait_graph: DependencyWaitGraph,
    pub(super) compactor: ConversationCompactor,
    pub(super) interactions: Arc<InteractionChannel>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("session_id", &self.core.session_id())
            .finish()
    }
}

impl Session {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        session_id: String,
        journal: Journal,
        artifacts_dir: std::path::PathBuf,
        surface: Arc<RwLock<Arc<HostSurfaceSnapshot>>>,
        binding_fallback: Arc<BindingFallbackPolicy>,
        model_error_policy: Arc<ModelErrorPolicy>,
        in_flight_tools: Arc<InFlightToolTracker>,
        resolve_credential_fn: CredentialResolverFn,
        resolve_spawn: Option<ResolveSpawnFn>,
        protocol: Option<Arc<dyn Protocol>>,
        on_interaction: Option<InteractionCallbackFn>,
        on_closing: Option<Arc<dyn Fn(&str) + Send + Sync>>,
        on_close: Option<Arc<dyn Fn(&str) + Send + Sync>>,
        watch_defaults: WatchServerOptions,
        is_cold_open: bool,
    ) -> Arc<Self> {
        let initial_surface = Arc::clone(&surface.read().unwrap_or_else(|e| e.into_inner()));
        let max_bg = journal
            .working_set()
            .get(SESSION_META_KEY)
            .and_then(|m| m["rootProfileId"].as_str())
            .and_then(|pid| initial_surface.profiles.get(pid))
            .and_then(|p| p.background.as_ref())
            .and_then(|b| b.max_tasks)
            .unwrap_or(DEFAULT_MAX_BACKGROUND_TASKS);

        // P1-7: Restore pending_directive_seq monotonic watermark from SecondaryMetaIndex (0 preads)!
        let initial_pd_seq = journal.max_pending_directive_seq();
        let initial_delegation_edges = collect_active_delegation_edges(journal.working_set());

        let watch_hub = Arc::new(WatchHub::with_defaults(watch_defaults));
        let event_sink: Arc<dyn WatchEventSink> = Arc::clone(&watch_hub) as Arc<dyn WatchEventSink>;
        let core = SessionCore::new(
            session_id,
            journal,
            artifacts_dir,
            surface,
            binding_fallback,
            model_error_policy,
            in_flight_tools,
            resolve_credential_fn,
            resolve_spawn,
            protocol,
            event_sink,
            initial_pd_seq,
            max_bg,
            is_cold_open,
        );
        let interactions = InteractionChannel::new(on_interaction);
        interactions.bind_core(Arc::downgrade(&core));

        let wait_graph = DependencyWaitGraph::new();
        wait_graph.sync_delegation_edges(initial_delegation_edges);

        let (close_done_tx, _) = watch::channel(false);
        let session = Arc::new(Self {
            core,
            self_weak: OnceLock::new(),
            on_closing,
            on_close,
            on_close_fired: AtomicBool::new(false),
            close_done_tx,
            in_flight_directives: Mutex::new(HashMap::new()),
            in_flight_sidebands: Mutex::new(HashMap::new()),
            drivers: Mutex::new(HashMap::new()),
            watch_hub,
            wait_graph,
            compactor: ConversationCompactor::new(),
            interactions,
        });
        let _ = session.self_weak.set(Arc::downgrade(&session));
        session
    }

    fn arc_self(&self) -> Arc<Self> {
        self.self_weak
            .get()
            .and_then(Weak::upgrade)
            .expect("Session is always managed behind Arc<Session>")
    }

    pub fn session_id(&self) -> &str {
        self.core.session_id()
    }

    pub(crate) fn is_closing(&self) -> bool {
        self.core.is_closing()
    }

    pub(crate) fn artifacts_dir(&self) -> &Path {
        self.core.artifacts_dir()
    }

    pub(crate) fn surface_snapshot(&self) -> Arc<HostSurfaceSnapshot> {
        self.core.surface_snapshot()
    }

    pub(crate) fn binding_fallback(&self) -> &BindingFallbackPolicy {
        self.core.binding_fallback()
    }

    /// Acquire the raw session commit mutex (used exclusively by `AgentServer::update_surface`
    /// in strict ascending `session_id` lock order).
    pub(crate) fn lock_state_raw(&self) -> std::sync::MutexGuard<'_, SessionState> {
        self.core.lock_state_raw()
    }

    pub(crate) fn background_tasks(&self) -> &BackgroundTaskManager {
        self.core.background_tasks()
    }

    pub(crate) fn compactor(&self) -> &ConversationCompactor {
        &self.compactor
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

    pub(crate) fn notify_state_change(&self) {
        self.core.notify_state_change();
    }

    pub(crate) fn get_profile(&self, profile_id: &str) -> Result<ProfileDefinition> {
        self.core.get_profile(profile_id)
    }

    /// Execute `f` synchronously under the single-writer commit lock, enforcing `_ensure_open()`.
    /// Installs `CommitReentrancyGuard` so any reentrant `update_surface` / `set_overrides`
    /// fails fast with `409 reentrant-surface-update` instead of deadlocking.
    pub(crate) fn with_state<R>(&self, f: impl FnOnce(&mut SessionState) -> Result<R>) -> Result<R> {
        self.core.with_state(f)
    }

    pub(crate) fn implementation_info_with_phase_locked(
        &self,
        st: &SessionState,
        snap: &HostSurfaceSnapshot,
        phase: BindingFallbackPhase,
    ) -> Value {
        self.core
            .implementation_info_with_phase_locked(st, snap, phase)
    }

    pub(crate) fn implementation_info_for_surface_locked(
        &self,
        st: &SessionState,
        snap: &HostSurfaceSnapshot,
    ) -> Value {
        self.core.implementation_info_for_surface_locked(st, snap)
    }

    pub(crate) fn implementation_info_locked(&self, st: &SessionState) -> Value {
        self.core.implementation_info_locked(st)
    }

    pub fn implementation_info(&self) -> Result<Value> {
        self.with_state(|st| Ok(self.implementation_info_locked(st)))
    }

    pub(crate) fn ensure_compatible_locked(&self, st: &SessionState) -> Result<()> {
        self.core.ensure_compatible_locked(st)
    }

    pub(crate) fn ensure_compatible(&self) -> Result<()> {
        self.core.ensure_compatible()
    }

    /// Resolve the effective surface for directive preflight validation:
    /// mid-turn `steer` and `interrupt` against an active conversation MUST validate against the
    /// turn's pinned core snapshot + live dynamic `tool_groups` (so a hot-added model or preset
    /// cannot pass preflight and asynchronously fail the active turn), while `followUp` / idle /
    /// paused directives validate against the live surface for the next turn.
    pub(super) fn effective_surface_for_directive_locked(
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

    pub(crate) fn live_running_cids(&self) -> HashSet<String> {
        self.drivers
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, d)| d.is_running())
            .map(|(k, _)| k.clone())
            .collect()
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

    pub(super) fn any_driver_running(&self) -> bool {
        self.drivers
            .lock()
            .unwrap()
            .values()
            .any(|d| d.is_running())
    }

    pub(crate) fn has_any_in_flight_sideband(&self) -> bool {
        !self
            .in_flight_sidebands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_empty()
    }

    pub(crate) fn has_in_flight_sideband(&self, cid: &str) -> bool {
        self.in_flight_sidebands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(cid)
            .copied()
            .unwrap_or(0)
            > 0
    }

    pub(crate) fn is_busy_locked(&self, st: &SessionState) -> bool {
        if self.any_driver_running() || st.has_any_closing_conversations() {
            return true;
        }
        !st.journal.is_point_ready()
    }

    /// Synchronous drop-safe teardown for a freshly constructed [`Session`] that was cancelled
    /// before being registered in `AgentServer::open_sessions` (zero disk writes).
    pub(crate) fn close_unregistered_sync(&self) {
        self.core.mark_closing();
        {
            let mut st = self.core.lock_state_raw();
            st.closed = true;
            st.journal.close_without_publish();
        }
        self.interactions.close();
        self.watch_hub.close();
        self.notify_state_change();
        self.close_done_tx.send_replace(true);
    }

    /// Atomically verify session is idle and reserve it for deletion (R2-P2-5, R3-P1-1).
    /// Marks `st.closed = true` and releases journal handles without publishing derived `index/`
    /// files (zero blocking disk write/fsync under `AgentServer.lifecycle` + `SessionCore.state`),
    /// leaving `resources_closed = false` so the caller's subsequent `Session::close().await` runs
    /// `interactions.close()`, `watch_hub.close()`, and `on_close` (`open_sessions.remove`).
    pub(crate) fn reserve_for_deletion(&self) -> Result<()> {
        self.with_state(|st| {
            if self.is_busy_locked(st) {
                return Err(Error::new("session-busy", 409)
                    .with_details(json!({"sessionId": self.session_id()})));
            }
            st.closed = true;
            st.journal.close_without_publish();
            Ok(())
        })?;
        self.notify_state_change();
        Ok(())
    }

    pub(crate) fn driver_for(self: &Arc<Self>, cid: &str) -> Arc<ConversationTurnDriver> {
        let mut g = self.drivers.lock().unwrap();
        Arc::clone(g.entry(cid.to_owned()).or_insert_with(|| {
            ConversationTurnDriver::new(
                Arc::clone(&self.core),
                Arc::clone(self) as Arc<dyn ExecutionHost>,
                cid.to_owned(),
            )
        }))
    }

    pub(super) fn foreground_id_locked(st: &SessionState) -> String {
        SessionCore::foreground_id_locked(st)
    }

    // ==================== Read-Only Views ====================

    pub fn view(&self) -> Result<Value> {
        self.with_state(|st| {
            let impl_info = self.implementation_info_locked(st);
            project_session_view(&st.journal, impl_info, self.session_id())
        })
    }

    /// Zero-pread timeline branch topology enumeration sorted by `(createdSeq ASC, branchId ASCII ASC)`.
    pub fn branches(&self) -> Result<Vec<BranchSummary>> {
        self.with_state(|st| project_branches(&st.journal))
    }

    pub fn turns(&self, conversation_id: Option<&str>) -> Result<Vec<Value>> {
        self.turns_in_branch(conversation_id, None)
    }

    /// Branch-aware conversation turns projection (`404 branch-not-found` / `404 conversation-not-found`).
    pub fn turns_in_branch(
        &self,
        conversation_id: Option<&str>,
        branch_id: Option<&str>,
    ) -> Result<Vec<Value>> {
        self.with_state(|st| project_turns_in_branch(&mut st.journal, conversation_id, branch_id))
    }

    pub fn messages(&self, conversation_id: Option<&str>) -> Result<Vec<Value>> {
        self.with_state(|st| {
            let cid = conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st));
            st.journal.load_conversation_messages(&cid)
        })
    }

    /// Indexed range pagination (`latest` / `before` / `after` / `around`) with compact UTF-8 JSON `max_bytes`.
    pub fn messages_page(&self, options: MessagesPageOptions) -> Result<MessagesPage> {
        self.with_state(|st| project_messages_page(&mut st.journal, &options))
    }

    /// Zero-body-pread message outline pagination.
    pub fn message_summaries(
        &self,
        options: MessageSummariesOptions,
    ) -> Result<MessageSummaryPage> {
        self.with_state(|st| project_message_summaries(&mut st.journal, &options))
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
            Ok(load_task_board(st.journal.working_set(), &cid))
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
        let snap = self.surface_snapshot();
        self.with_state(|st| {
            Ok(project_conversation_activity(
                st.journal.working_set(),
                &cid,
                phase.as_deref(),
                Some(&snap.profiles),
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
        self.tool_facts_in_branch(conversation_id, turn_id, None, limit, cursor)
    }

    /// Branch-aware paginated tool call metadata (`404 branch-not-found` on unknown `branch_id`).
    pub fn tool_facts_in_branch(
        &self,
        conversation_id: Option<&str>,
        turn_id: Option<&str>,
        branch_id: Option<&str>,
        limit: Option<usize>,
        cursor: usize,
    ) -> Result<Vec<Value>> {
        self.tool_facts_with_options(ToolFactsOptions {
            conversation_id: conversation_id.map(str::to_owned),
            turn_id: turn_id.map(str::to_owned),
            branch_id: branch_id.map(str::to_owned),
            limit,
            cursor,
            include_values: false,
            include_arguments: false,
        })
    }

    /// Branch-aware paginated tool call facts with optional `include_values` and `include_arguments`
    /// (zero `artifacts/` disk reads when both are `false`; `503 artifact-unavailable` on missing/tampered artifacts).
    pub fn tool_facts_with_options(&self, options: ToolFactsOptions) -> Result<Vec<Value>> {
        self.with_state(|st| {
            project_tool_facts_from_journal(&mut st.journal, self.artifacts_dir(), &options)
        })
    }

    /// Zero-disk-I/O, zero-`pread` artifact provenance lookup scoped to the active or specified `branch_id`
    /// (`503 session-closed`, `400 invalid-arguments`, `404 branch-not-found`, `Ok(None)` when unowned).
    pub fn artifact_source(
        &self,
        artifact_ref: &str,
        branch_id: Option<&str>,
    ) -> Result<Option<ArtifactSource>> {
        self.with_state(|st| project_artifact_source(&st.journal, artifact_ref, branch_id))
    }

    /// Branch-scoped, symlink-safe, full-file SHA-256-verified read-only artifact slicing.
    pub fn read_artifact(
        &self,
        artifact_ref: &str,
        options: ReadArtifactOptions,
    ) -> Result<ArtifactSlice> {
        self.with_state(|st| {
            project_read_artifact(&st.journal, self.artifacts_dir(), artifact_ref, &options)
        })
    }

    /// Batch O(k) tool fact lookup by `call_refs` (max 256, stable dedup, branch-aware).
    pub fn tool_facts_by_refs(
        &self,
        call_refs: &[&str],
        options: ToolFactsByRefsOptions,
    ) -> Result<ToolFactsByRefsResult> {
        self.with_state(|st| {
            project_tool_facts_by_refs(
                &mut st.journal,
                self.artifacts_dir(),
                call_refs,
                &options,
                None,
            )
        })
    }

    pub fn tool_value(&self, call_ref: &str) -> Result<Option<Value>> {
        self.tool_value_in_branch(call_ref, None)
    }

    /// Branch-aware tool evidence value lookup (`404 branch-not-found` on unknown `branch_id`,
    /// `503 artifact-unavailable` on missing/tampered/corrupt artifact file).
    pub fn tool_value_in_branch(
        &self,
        call_ref: &str,
        branch_id: Option<&str>,
    ) -> Result<Option<Value>> {
        self.with_state(|st| {
            project_tool_value_from_journal(
                &mut st.journal,
                self.artifacts_dir(),
                call_ref,
                branch_id,
            )
        })
    }

    pub fn usage(&self, conversation_id: Option<&str>, turn_id: Option<&str>) -> Result<Value> {
        self.with_state(|st| st.journal.project_usage(conversation_id, turn_id))
    }

    /// Zero-pread `usage-statistics@0.4.0` aggregation with full scope filter (`conversationId` / `turnId` / `purpose`).
    pub fn usage_query(&self, query: UsageQuery) -> Result<Value> {
        self.with_state(|st| st.journal.project_usage_query(&query))
    }

    pub fn context(&self, conversation_id: Option<&str>) -> Result<Value> {
        self.with_state(|st| {
            let cid = conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st));
            let surface = EffectiveSurface::from_single(self.surface_snapshot());
            let sess_ov = st.session_overrides();
            let has_bg = self.background_tasks().has_active_for_conversation(&cid);
            project_conversation_context_full(
                &mut st.journal,
                self.session_id(),
                &cid,
                &surface,
                self.binding_fallback(),
                &sess_ov,
                &st.memory_overrides,
                has_bg,
                self.artifacts_dir(),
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
            let has_bg = self.background_tasks().has_active_for_conversation(&cid);
            project_context_budget(
                &mut st.journal,
                self.session_id(),
                &cid,
                &surface,
                self.binding_fallback(),
                &sess_ov,
                &st.memory_overrides,
                has_bg,
                self.artifacts_dir(),
            )
        })
    }

    /// Explicit deterministic recovery after cold open / SIGKILL (P0-C, P0-11, P0-12, P1-10).
    pub async fn recover(self: &Arc<Self>) -> Result<Value> {
        let host: Arc<dyn ExecutionHost> = Arc::clone(self) as Arc<dyn ExecutionHost>;
        recover_session(&host).await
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
            let conv = st.get_conversation(&id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": id}))
            })?;
            if st.is_conv_record_closed_or_closing(&id, &conv) {
                return Err(Error::new("conversation-closed", 409)
                    .with_details(json!({"conversationId": id})));
            }
            Ok(id)
        })?;
        self.compactor.run_manual(&self.core, &cid, options).await
    }

    pub async fn run_sideband_for(
        self: &Arc<Self>,
        cid: &str,
        opts: SidebandOptions,
    ) -> Result<Option<Value>> {
        self.ensure_compatible()?;
        struct SidebandInFlightGuard<'a> {
            session: &'a Session,
            cid: String,
        }
        impl Drop for SidebandInFlightGuard<'_> {
            fn drop(&mut self) {
                {
                    let mut map = self
                        .session
                        .in_flight_sidebands
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    if let Some(cnt) = map.get_mut(&self.cid) {
                        *cnt = cnt.saturating_sub(1);
                        if *cnt == 0 {
                            map.remove(&self.cid);
                        }
                    }
                }
                self.session.notify_state_change();
            }
        }
        {
            let mut map = self
                .in_flight_sidebands
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            *map.entry(cid.to_owned()).or_insert(0) += 1;
        }
        let _guard = SidebandInFlightGuard {
            session: self,
            cid: cid.to_owned(),
        };
        run_sideband(&self.core, cid, opts).await
    }

    pub async fn when_idle(self: &Arc<Self>, timeout: Option<Duration>) -> Result<()> {
        self.with_state(|_| Ok(()))?;
        let deadline = timeout.map(|d| tokio::time::Instant::now() + d);
        let state_notify = self.core.state_notifier();

        loop {
            // P0-2: Register & enable Notify BEFORE checking drivers/pending/sideband/compactor so wakeups are NEVER lost!
            let notified = state_notify.notified();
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
                    let (has_active_conv, has_closing, pending_idle, seq_before) =
                        self.with_state(|st| {
                            let compatible = self.implementation_info_locked(st)["compatible"]
                                .as_bool()
                                == Some(true);
                            let has_closing = st.has_in_memory_closing_conversations();
                            let seq_now = st.journal.seq();
                            let records = st.journal.working_set();
                            let mut any_active = false;
                            let mut cids = Vec::new();
                            for (k, v) in records {
                                if k.starts_with(CONVERSATION_PREFIX) && v.is_object() {
                                    let lc = v["lifecycle"].as_str();
                                    if lc == Some("active") {
                                        any_active = true;
                                    } else if compatible
                                        && lc == Some("idle")
                                        && let Some(cid) = v["conversationId"].as_str()
                                        && !st.is_conversation_closing(cid)
                                        && (!load_pending_directives(records, Some(cid), true)
                                            .is_empty()
                                            || (has_always_wake_inbox(records, cid)
                                                && !has_pending_ask_user(records, cid)))
                                    {
                                        cids.push(cid.to_owned());
                                    }
                                }
                            }
                            Ok((any_active, has_closing, cids, seq_now))
                        })?;
                    let has_aux_busy =
                        self.has_any_in_flight_sideband() || self.compactor.has_in_flight();
                    if !has_active_conv
                        && !has_closing
                        && pending_idle.is_empty()
                        && !self.any_driver_running()
                        && !has_aux_busy
                    {
                        return Ok(());
                    }
                    let drained_any = !pending_idle.is_empty();
                    for cid in pending_idle {
                        self.drain_one_follow_up(&cid).await;
                    }
                    let has_aux_busy_after =
                        self.has_any_in_flight_sideband() || self.compactor.has_in_flight();
                    if !has_active_conv && !has_closing && !has_aux_busy_after {
                        if drained_any && !self.any_driver_running() {
                            let (seq_after, closing_after) = self.with_state(|st| {
                                Ok((st.journal.seq(), st.has_in_memory_closing_conversations()))
                            })?;
                            if seq_after == seq_before
                                && !closing_after
                                && !self.has_any_in_flight_sideband()
                                && !self.compactor.has_in_flight()
                            {
                                return Ok(());
                            }
                        }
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

    /// Wait until a single conversation `cid` is no longer active, running, closing, running
    /// in-flight compaction or sideband/probe, or holding drainable queued directives /
    /// `wake == "always"` inbox entries (unaffected by busy siblings).
    pub(crate) async fn when_conversation_idle(
        self: &Arc<Self>,
        cid: &str,
        timeout: Option<Duration>,
    ) -> Result<()> {
        self.with_state(|st| {
            if st.get_conversation(cid).is_none() {
                return Err(Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid})));
            }
            Ok(())
        })?;
        let deadline = timeout.map(|d| tokio::time::Instant::now() + d);
        let state_notify = self.core.state_notifier();

        loop {
            let notified = state_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            self.with_state(|_| Ok(()))?;

            if !self.is_driver_running(cid) {
                tokio::task::yield_now().await;
                if !self.is_driver_running(cid) {
                    let (is_active, is_closing, should_drain, seq_before) =
                        self.with_state(|st| {
                            let conv = st.get_conversation(cid).ok_or_else(|| {
                                Error::new("conversation-not-found", 404)
                                    .with_details(json!({"conversationId": cid}))
                            })?;
                            let compatible = self.implementation_info_locked(st)["compatible"]
                                .as_bool()
                                == Some(true);
                            let is_closing = st.is_in_memory_conversation_closing(cid);
                            let seq_now = st.journal.seq();
                            let records = st.journal.working_set();
                            let lc = conv["lifecycle"].as_str();
                            let is_active = lc == Some("active");
                            let should_drain = compatible
                                && lc == Some("idle")
                                && !st.is_conversation_closing(cid)
                                && (!load_pending_directives(records, Some(cid), true).is_empty()
                                    || (has_always_wake_inbox(records, cid)
                                        && !has_pending_ask_user(records, cid)));
                            Ok((is_active, is_closing, should_drain, seq_now))
                        })?;
                    let has_aux_busy =
                        self.has_in_flight_sideband(cid) || self.compactor.is_running(cid);
                    if !is_active
                        && !is_closing
                        && !should_drain
                        && !self.is_driver_running(cid)
                        && !has_aux_busy
                    {
                        return Ok(());
                    }
                    if should_drain {
                        self.drain_one_follow_up(cid).await;
                    }
                    let has_aux_busy_after =
                        self.has_in_flight_sideband(cid) || self.compactor.is_running(cid);
                    if !is_active && !is_closing && !has_aux_busy_after {
                        if should_drain && !self.is_driver_running(cid) {
                            let (seq_after, closing_after) = self.with_state(|st| {
                                Ok((st.journal.seq(), st.is_in_memory_conversation_closing(cid)))
                            })?;
                            if seq_after == seq_before
                                && !closing_after
                                && !self.has_in_flight_sideband(cid)
                                && !self.compactor.is_running(cid)
                            {
                                return Ok(());
                            }
                        }
                        continue;
                    }
                }
            }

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
        if self.core.mark_closing() {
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
            cb(self.session_id());
        }

        // RAII guard guarantees journal close, resource teardown, on_close (session lock release),
        // and close_done broadcast ALWAYS fire even on future cancellation or panic.
        struct CloseFinalizeGuard<'a> {
            session: &'a Session,
        }
        impl Drop for CloseFinalizeGuard<'_> {
            fn drop(&mut self) {
                {
                    let mut st = self.session.core.lock_state_raw();
                    st.closed = true;
                    st.journal.close();
                }
                self.session
                    .drivers
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clear();
                self.session.wait_graph.sync_delegation_edges(Vec::new());
                self.session.notify_state_change();
                self.session.interactions.close();
                self.session.watch_hub.close();
                if !self.session.on_close_fired.swap(true, Ordering::SeqCst)
                    && let Some(ref cb) = self.session.on_close
                {
                    cb(self.session.session_id());
                }
                self.session.close_done_tx.send_replace(true);
            }
        }
        let _finalize_guard = CloseFinalizeGuard { session: self };

        // R2-P1-3: Wake any waiters parked in `when_idle(None)` immediately so they observe
        // `resources_closed == true` via `with_state()` and exit with `503 session-closed`.
        self.notify_state_change();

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
        self.background_tasks().close().await;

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
            let mut st = self.core.lock_state_raw();
            if !st.closed {
                let stamp = now();
                let records_snap = st.journal.working_set().clone();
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
                        let replay_safe = is_persisted_call_replay_safe(val);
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

                let mut auto_closed_ephemeral: HashSet<String> = HashSet::new();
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

                    // Settle any running delegation targeting this cancelled turn BEFORE ephemeral close.
                    let mut settled_drefs: HashSet<String> = HashSet::new();
                    if let Some(ref atid) = active_tid {
                        let err_obj = json!({
                            "code": "session-closed",
                            "message": "Session closed before delegated turn completed.",
                        });
                        let outcome =
                            build_terminal_delegation_outcome("cancelled", Some(&err_obj), None);
                        settled_drefs.extend(settle_delegations_for_target_turn_locked(
                            &records_snap,
                            cid,
                            atid,
                            "cancelled",
                            outcome,
                            None,
                            &stamp,
                            &mut changes,
                        ));
                    }

                    let unpaired = st.journal.unpaired_assistant_msg_indices(cid);
                    let mut cursor = val["messageCount"].as_u64().unwrap_or(0);
                    let mut added_msg = false;
                    if !unpaired.is_empty() {
                        let mut paired_refs: HashSet<String> = st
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
                        for (idx, seq) in unpaired {
                            let Ok(Some(m)) = st.journal.read_message_at_seq(cid, idx, seq) else {
                                continue;
                            };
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
                                    let (rc, is_err) = if let Some((c, e)) =
                                        closed_call_receipts.get(cref)
                                    {
                                        (c.clone(), *e)
                                    } else if let Ok(Some(co)) =
                                        st.journal.get_record(&format!("call:{cref}"))
                                        && co.is_object()
                                        && co["receiptContent"].is_string()
                                    {
                                        (
                                            co["receiptContent"]
                                                .as_str()
                                                .unwrap_or_default()
                                                .to_owned(),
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
                    }

                    if added_msg || val["lifecycle"].as_str() == Some("active") {
                        let mut upd = val.clone();
                        upd["messageCount"] = json!(cursor);
                        if let Some(obj) = upd.as_object_mut() {
                            obj.remove("activeTurnId");
                        }
                        if upd["lifecycle"].as_str() == Some("active") {
                            let root_cid = SessionCore::root_conversation_id_locked(&st);
                            if upd["retention"].as_str() == Some("ephemeral") && cid != root_cid {
                                SessionCore::append_close_cleanup_locked(
                                    &records_snap,
                                    cid,
                                    &stamp,
                                    &mut changes,
                                );
                                // Settle remaining unsettled delegations targeting closing ephemeral conversation.
                                let closed_outcome =
                                    build_terminal_delegation_outcome("closed", None, None);
                                for (dk, dv) in &records_snap {
                                    if dk.starts_with(DELEGATION_PREFIX)
                                        && dv.is_object()
                                        && dv["targetConversationId"].as_str() == Some(cid)
                                        && matches!(dv["status"].as_str(), Some("queued" | "running"))
                                        && let Some(dref) = dv["delegationRef"].as_str()
                                        && settled_drefs.insert(dref.to_owned())
                                    {
                                        let mut upd_d = dv.clone();
                                        upd_d["status"] = json!("closed");
                                        upd_d["settledAt"] = json!(stamp);
                                        upd_d["outcome"] = closed_outcome.clone();
                                        changes.push(delegation_change(upd_d));
                                    }
                                }
                                upd["lifecycle"] = json!("closed");
                                upd["closedAt"] = json!(stamp);
                                upd["stagedEvents"] = json!([]);
                                auto_closed_ephemeral.insert(cid.to_owned());
                            } else {
                                materialize_staged_events_into_changes(
                                    cid,
                                    &mut upd,
                                    None,
                                    None,
                                    &stamp,
                                    &mut changes,
                                );
                                upd["lifecycle"] = json!("idle");
                            }
                        }
                        upd["updatedAt"] = json!(stamp);
                        changes.push(conversation_change(upd));
                    }
                }
                if !auto_closed_ephemeral.is_empty() {
                    SessionCore::maybe_reset_foreground_on_close_locked(
                        &st,
                        &auto_closed_ephemeral,
                        &stamp,
                        &mut changes,
                    );
                }

                if !changes.is_empty() {
                    // Closing is NOT a forkable safe-point boundary; commit paired closing receipts directly.
                    let _ = st.commit_changes(&changes);
                }
                st.closed = true;
                st.journal.close();
            }
        }
        self.notify_state_change();

        if !cancelled_hitl.is_empty() {
            self.interactions.finalize_settled_records(&cancelled_hitl);
        }
        // CloseFinalizeGuard::drop closes interactions/watch_hub, invokes on_close (releasing any
        // held session lock AFTER journal close), and notifies all concurrent close() waiters.
        drop(_finalize_guard);
    }
}

impl ExecutionHost for Session {
    fn core(&self) -> &Arc<SessionCore> {
        &self.core
    }

    fn interactions(&self) -> &InteractionChannel {
        &self.interactions
    }

    fn compactor(&self) -> &ConversationCompactor {
        &self.compactor
    }

    fn wait_graph(&self) -> &DependencyWaitGraph {
        &self.wait_graph
    }

    fn driver_for(&self, cid: &str) -> Arc<ConversationTurnDriver> {
        Session::driver_for(&self.arc_self(), cid)
    }

    fn driver_if_exists(&self, cid: &str) -> Option<Arc<ConversationTurnDriver>> {
        self.drivers.lock().unwrap().get(cid).cloned()
    }

    fn live_running_cids(&self) -> HashSet<String> {
        Session::live_running_cids(self)
    }

    fn schedule_post_turn_drain(&self, cid: &str) {
        Session::schedule_post_turn_drain(&self.arc_self(), cid);
    }

    fn drain_one_follow_up(&self, cid: String) -> BoxFuture<()> {
        let sess = self.arc_self();
        Box::pin(async move {
            sess.drain_one_follow_up(&cid).await;
        })
    }

    fn spawn_child(
        &self,
        parent_cid: String,
        parent_turn_id: String,
        call_ref: String,
        args: Value,
        call_cancel: watch::Receiver<bool>,
        batch_abort: watch::Receiver<bool>,
    ) -> BoxFuture<Result<Value>> {
        let sess = self.arc_self();
        Box::pin(async move {
            sess.spawn_child(
                &parent_cid,
                &parent_turn_id,
                &call_ref,
                &args,
                &call_cancel,
                &batch_abort,
            )
            .await
        })
    }

    fn delegate_conversation(
        &self,
        caller_cid: String,
        caller_turn_id: String,
        call_ref: String,
        args: Value,
    ) -> BoxFuture<Result<Value>> {
        let sess = self.arc_self();
        Box::pin(async move {
            sess.delegate_conversation(&caller_cid, &caller_turn_id, &call_ref, &args)
                .await
        })
    }

    fn cancel_conversation(
        &self,
        caller_id: Option<String>,
        cid: String,
        cascade_children: bool,
        request_id: Option<String>,
    ) -> BoxFuture<Result<Value>> {
        let sess = self.arc_self();
        Box::pin(async move {
            sess.cancel_conversation_internal(
                &cid,
                cascade_children,
                true,
                request_id.as_deref(),
                None,
                caller_id.as_deref(),
            )
            .await
        })
    }

    fn terminate_conversation(&self, caller_id: String, cid: String) -> BoxFuture<Result<Value>> {
        let sess = self.arc_self();
        Box::pin(async move { sess.terminate_conversation_for_tool(&caller_id, &cid).await })
    }

    fn configure_conversation(
        &self,
        caller_id: String,
        cid: String,
        patch: ConversationConfigurePatch,
    ) -> BoxFuture<Result<Value>> {
        let sess = self.arc_self();
        Box::pin(async move {
            sess.configure_conversation_for_tool(&caller_id, &cid, patch)
                .await
        })
    }

    fn resolve_observe_targets(&self, caller_id: &str, requested: Option<&[String]>) -> Vec<String> {
        Session::resolve_observe_targets(self, caller_id, requested)
    }

    fn snapshot_observe_item(&self, caller_id: &str, cid: &str) -> Option<Value> {
        Session::snapshot_observe_item(self, caller_id, cid)
    }

    fn wake_peer_locked(&self, st: &mut SessionState, target_id: &str, mode: &str) -> bool {
        Session::wake_peer_locked(&self.arc_self(), st, target_id, mode)
    }
}
