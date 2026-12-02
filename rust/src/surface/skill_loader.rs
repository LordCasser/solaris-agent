//! Unified in-memory `SkillLoader` with zero-dependency debounced `lstat` directory watcher,
//! coalescing single-flight `reload()`, lock-free `on_reload` notifications, and one-way L3
//! [`SkillSurfaceSink`] binding (Layer 3).

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant, UNIX_EPOCH};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::watch;

use crate::definitions::BoxFuture;
use crate::definitions::skill::{
    DiscoverSkillsOptions, DiscoveredSkill, SkillDefinition, SkillDiagnosticSeverity,
    SkillDiscoveryDiagnostic, SkillDuplicatePolicy, SkillSummary, SkillValidationMode,
    is_valid_skill_id,
};
use crate::errors::{Error, Result};
use crate::surface::skill_parser::discover_skills;
use crate::surface::skills::{
    NormalizedSkill, diff_skill_descriptor_maps, normalize_skill_definition,
    validate_skill_list_prefix,
};

/// Minimum allowed polling interval (milliseconds) for [`SkillWatchOptions::poll_interval_ms`].
pub const MIN_SKILL_WATCH_POLL_INTERVAL_MS: u64 = 50;

/// Result returned by L5 [`SkillSurfaceSink::apply_skills`] after an atomic surface update.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SkillSurfaceApplyResult {
    pub changed: bool,
    pub generation: u64,
}

/// One-way L3 -> L5 boundary implemented by `AgentServer` via a `Weak`-backed sink so
/// L3 `SkillLoader` has zero upward imports and zero `Arc` reference cycles.
pub(crate) trait SkillSurfaceSink: Send + Sync {
    /// Fast synchronous reentrancy check invoked before acquiring `reload_mutex` so a bound
    /// `loader.reload()` called from inside a session commit lock fails fast with
    /// `409 reentrant-surface-update` instead of deadlocking on an in-flight reload.
    fn assert_not_reentrant(&self) -> Result<()> {
        Ok(())
    }

    fn apply_skills(
        &self,
        skills: Vec<SkillDefinition>,
    ) -> BoxFuture<Result<SkillSurfaceApplyResult>>;
}

/// Zero-dependency debounced directory watcher options for [`SkillLoader`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillWatchOptions {
    pub enabled: bool,
    pub poll_interval_ms: u64,
    pub debounce_ms: u64,
}

impl Default for SkillWatchOptions {
    fn default() -> Self {
        Self {
            enabled: false,
            poll_interval_ms: 1000,
            debounce_ms: 150,
        }
    }
}

impl SkillWatchOptions {
    pub fn enabled() -> Self {
        Self {
            enabled: true,
            ..Self::default()
        }
    }

    pub fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    pub fn with_poll_interval_ms(mut self, poll_interval_ms: u64) -> Self {
        self.poll_interval_ms = poll_interval_ms;
        self
    }

    pub fn with_debounce_ms(mut self, debounce_ms: u64) -> Self {
        self.debounce_ms = debounce_ms;
        self
    }
}

/// Pure observation event delivered to [`SkillLoaderOptions::on_reload`] AFTER releasing
/// internal reload locks and finishing any bound server `update_surface`.
#[derive(Clone, Debug, PartialEq)]
pub struct SkillReloadEvent {
    pub changed: bool,
    /// Present ONLY when bound to an `AgentServer` AND `update_surface` ran for this reload.
    pub generation: Option<u64>,
    pub added: Vec<String>,
    pub updated: Vec<String>,
    pub removed: Vec<String>,
    pub diagnostics: Vec<SkillDiscoveryDiagnostic>,
    pub error: Option<Error>,
}

impl SkillReloadEvent {
    pub fn to_json(&self) -> Value {
        let mut obj = json!({
            "changed": self.changed,
            "added": self.added,
            "updated": self.updated,
            "removed": self.removed,
            "diagnostics": diagnostics_to_json(&self.diagnostics),
        });
        if let Some(generation) = self.generation {
            obj["generation"] = json!(generation);
        }
        if let Some(ref err) = self.error {
            obj["error"] = json!({
                "code": err.code,
                "status": err.status,
                "message": err.to_string(),
            });
        }
        obj
    }
}

/// Structured result returned by [`SkillLoader::reload`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillReloadResult {
    pub changed: bool,
    /// Present ONLY when bound to an `AgentServer` AND `update_surface` ran for this reload.
    pub generation: Option<u64>,
    pub added: Vec<String>,
    pub updated: Vec<String>,
    pub removed: Vec<String>,
    pub diagnostics: Vec<SkillDiscoveryDiagnostic>,
}

impl SkillReloadResult {
    pub fn to_json(&self) -> Value {
        let mut obj = json!({
            "changed": self.changed,
            "added": self.added,
            "updated": self.updated,
            "removed": self.removed,
            "diagnostics": diagnostics_to_json(&self.diagnostics),
        });
        if let Some(generation) = self.generation {
            obj["generation"] = json!(generation);
        }
        obj
    }
}

fn diagnostics_to_json(diags: &[SkillDiscoveryDiagnostic]) -> Value {
    Value::Array(
        diags
            .iter()
            .map(|d| {
                let mut item = json!({
                    "severity": d.severity.as_str(),
                    "code": d.code,
                    "message": d.message,
                });
                if let Some(ref p) = d.path {
                    item["path"] = json!(p);
                }
                if let Some(ref sid) = d.skill_id {
                    item["skillId"] = json!(sid);
                }
                item
            })
            .collect(),
    )
}

/// Optional synchronous transform hook mapping discovered disk skills into pure [`SkillDefinition`]s.
pub type SkillTransformFn = Arc<
    dyn Fn(Vec<DiscoveredSkill>, &[SkillDiscoveryDiagnostic]) -> Result<Vec<SkillDefinition>>
        + Send
        + Sync,
>;

/// Optional lock-free observation callback invoked after each reload pass completes.
pub type SkillReloadCallbackFn = Arc<dyn Fn(SkillReloadEvent) + Send + Sync>;

/// Configuration for [`SkillLoader::new`].
#[derive(Clone, Default)]
pub struct SkillLoaderOptions {
    pub roots: Vec<PathBuf>,
    pub static_skills: Vec<SkillDefinition>,
    pub transform: Option<SkillTransformFn>,
    pub discover_options: DiscoverSkillsOptions,
    pub watch: SkillWatchOptions,
    pub on_reload: Option<SkillReloadCallbackFn>,
}

impl SkillLoaderOptions {
    pub fn new<P: Into<PathBuf>>(roots: impl IntoIterator<Item = P>) -> Self {
        Self {
            roots: roots.into_iter().map(Into::into).collect(),
            ..Self::default()
        }
    }

    pub fn with_static_skills(mut self, static_skills: Vec<SkillDefinition>) -> Self {
        self.static_skills = static_skills;
        self
    }

    pub fn with_transform(mut self, transform: SkillTransformFn) -> Self {
        self.transform = Some(transform);
        self
    }

    pub fn with_discover_options(mut self, discover_options: DiscoverSkillsOptions) -> Self {
        self.discover_options = discover_options;
        self
    }

    pub fn with_watch(mut self, watch: SkillWatchOptions) -> Self {
        self.watch = watch;
        self
    }

    pub fn with_on_reload(mut self, on_reload: SkillReloadCallbackFn) -> Self {
        self.on_reload = Some(on_reload);
        self
    }
}

struct LoaderConfig {
    roots: Vec<PathBuf>,
    static_skills: Vec<SkillDefinition>,
    transform: Option<SkillTransformFn>,
    discover_options: DiscoverSkillsOptions,
    watch: SkillWatchOptions,
    on_reload: Option<SkillReloadCallbackFn>,
}

struct LoaderState {
    skills: BTreeMap<String, NormalizedSkill>,
    diagnostics: Vec<SkillDiscoveryDiagnostic>,
    bound_sink: Option<Arc<dyn SkillSurfaceSink>>,
    closed: bool,
    watcher_stop_tx: Option<watch::Sender<bool>>,
    watcher_task: Option<tokio::task::JoinHandle<()>>,
}

type CoalesceSlot = watch::Receiver<Option<Result<SkillReloadResult>>>;

/// Unified in-memory Agent Skills loader with optional debounced directory watching,
/// coalescing single-flight `reload()`, and 1-to-1 `AgentServer` binding.
pub struct SkillLoader {
    config: Arc<LoaderConfig>,
    state: Mutex<LoaderState>,
    reload_mutex: tokio::sync::Mutex<()>,
    coalesce: Mutex<Option<CoalesceSlot>>,
}

impl std::fmt::Debug for SkillLoader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        f.debug_struct("SkillLoader")
            .field("roots", &self.config.roots)
            .field("skill_count", &st.skills.len())
            .field("bound", &st.bound_sink.is_some())
            .field("closed", &st.closed)
            .finish()
    }
}

impl SkillLoader {
    /// Synchronously validate options, perform the initial deterministic discovery + merge pass,
    /// and (when `watch.enabled == true`) start the zero-dependency debounced polling watcher
    /// on the current Tokio runtime (`400 invalid-server-config` if outside a Tokio runtime).
    pub fn new(options: SkillLoaderOptions) -> Result<Arc<Self>> {
        if options.watch.poll_interval_ms < MIN_SKILL_WATCH_POLL_INTERVAL_MS {
            return Err(Error::new("invalid-server-config", 400).with_details(json!({
                "field": "watch.pollIntervalMs",
                "min": MIN_SKILL_WATCH_POLL_INTERVAL_MS,
                "actual": options.watch.poll_interval_ms,
            })));
        }

        let watch_rt = if options.watch.enabled {
            match tokio::runtime::Handle::try_current() {
                Ok(h) => Some(h),
                Err(_) => {
                    return Err(Error::new("invalid-server-config", 400).with_details(json!({
                        "field": "watch.enabled",
                        "reason": "tokio-runtime-required",
                    })));
                }
            }
        } else {
            None
        };

        let config = Arc::new(LoaderConfig {
            roots: options.roots,
            static_skills: options.static_skills,
            transform: options.transform,
            discover_options: options.discover_options,
            watch: options.watch,
            on_reload: options.on_reload,
        });

        // Compute initial fingerprint BEFORE initial discovery so any concurrent edit during
        // startup discovery is detected on the very first watcher poll.
        let initial_fp = if watch_rt.is_some() {
            Some(compute_roots_fingerprint(
                &config.roots,
                &config.discover_options,
            ))
        } else {
            None
        };

        let (initial_skills, initial_diags) = match load_batch_sync(&config) {
            Ok(pair) => pair,
            Err((err, _)) => return Err(err),
        };

        let loader = Arc::new(Self {
            config,
            state: Mutex::new(LoaderState {
                skills: initial_skills,
                diagnostics: initial_diags,
                bound_sink: None,
                closed: false,
                watcher_stop_tx: None,
                watcher_task: None,
            }),
            reload_mutex: tokio::sync::Mutex::new(()),
            coalesce: Mutex::new(None),
        });

        if let (Some(rt), Some(fp0)) = (watch_rt, initial_fp) {
            let (stop_tx, stop_rx) = watch::channel(false);
            let weak_loader = Arc::downgrade(&loader);
            let cfg_w = Arc::clone(&loader.config);
            let task = rt.spawn(async move {
                run_watcher_loop(weak_loader, cfg_w, fp0, stop_rx).await;
            });
            let mut st = loader.state.lock().unwrap_or_else(|e| e.into_inner());
            st.watcher_stop_tx = Some(stop_tx);
            st.watcher_task = Some(task);
        }

        Ok(loader)
    }

    /// Read-only in-memory skill summary listing sorted by ASCII `id`, optionally filtered by `prefix`.
    /// Returns `400 invalid-skill-id` if `prefix` violates skill prefix syntax.
    pub fn skills(&self, prefix: Option<&str>) -> Result<Vec<SkillSummary>> {
        if let Some(p) = prefix {
            validate_skill_list_prefix(p)?;
        }
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        Ok(st
            .skills
            .values()
            .filter(|ns| match prefix {
                Some(p) if !p.is_empty() => ns.id.starts_with(p),
                _ => true,
            })
            .map(NormalizedSkill::to_summary)
            .collect())
    }

    /// Read-only lookup of a normalized, host-path-free [`SkillDefinition`] copy by ID.
    /// Returns `None` for missing or syntactically invalid IDs.
    pub fn get(&self, id: &str) -> Option<SkillDefinition> {
        if !is_valid_skill_id(id) {
            return None;
        }
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.skills.get(id).map(NormalizedSkill::to_definition)
    }

    /// Read-only independent copy of all loaded skills sorted by ASCII `id`.
    pub fn snapshot(&self) -> Vec<SkillDefinition> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.skills
            .values()
            .map(NormalizedSkill::to_definition)
            .collect()
    }

    /// Read-only copy of diagnostics from the most recent load or reload pass.
    pub fn diagnostics(&self) -> Vec<SkillDiscoveryDiagnostic> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.diagnostics.clone()
    }

    /// Coalescing single-flight asynchronous reload.
    ///
    /// - Rejects with `503 loader-closed` once [`Self::close`] has been called.
    /// - Concurrent callers coalesce behind the active pass and trigger at most 1 trailing rescan.
    /// - Scans disk outside all locks (`tokio::task::spawn_blocking`), updates the in-memory
    ///   snapshot and bound `AgentServer` ONLY when canonical descriptors change, and invokes
    ///   `on_reload` AFTER releasing `reload_mutex` and finishing `update_surface`.
    pub async fn reload(&self) -> Result<SkillReloadResult> {
        self.reload_coalesced(false).await
    }

    /// Idempotently stop the background watcher and drain any in-flight `reload()` pass without
    /// closing a bound `AgentServer`. Post-close read methods continue returning the last frozen
    /// in-memory snapshot; subsequent `reload()` calls return `503 loader-closed`.
    pub async fn close(&self) {
        let task = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.closed = true;
            if let Some(tx) = st.watcher_stop_tx.take() {
                let _ = tx.send(true);
            }
            st.watcher_task.take()
        };
        if let Some(handle) = task {
            let _ = handle.await;
        }
        // Drain any in-flight `reload()` pass before returning.
        let _drain = self.reload_mutex.lock().await;
    }

    // ==================== Crate-private AgentServer binding lifecycle ====================

    /// Pre-startup check that this loader is neither closed nor already bound to another server.
    pub(crate) fn check_bindable(&self) -> Result<()> {
        let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.closed {
            return Err(Error::new("invalid-server-config", 400).with_details(json!({
                "field": "skillLoader",
                "reason": "loader-closed",
            })));
        }
        if st.bound_sink.is_some() {
            return Err(Error::new("invalid-server-config", 400).with_details(json!({
                "field": "skillLoader",
                "reason": "loader-already-bound",
            })));
        }
        Ok(())
    }

    /// Atomically bind `sink` under `state` lock and return the exact bind-time `snapshot()` so
    /// `create_agent_server` builds its initial `HostSurfaceSnapshot` with zero startup TOCTOU.
    pub(crate) fn bind(&self, sink: Arc<dyn SkillSurfaceSink>) -> Result<Vec<SkillDefinition>> {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if st.closed {
            return Err(Error::new("invalid-server-config", 400).with_details(json!({
                "field": "skillLoader",
                "reason": "loader-closed",
            })));
        }
        if st.bound_sink.is_some() {
            return Err(Error::new("invalid-server-config", 400).with_details(json!({
                "field": "skillLoader",
                "reason": "loader-already-bound",
            })));
        }
        st.bound_sink = Some(sink);
        Ok(st
            .skills
            .values()
            .map(NormalizedSkill::to_definition)
            .collect())
    }

    /// Rollback unbind when server startup fails after `bind()`.
    pub(crate) fn unbind(&self) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.bound_sink = None;
    }

    /// Executed FIRST by `AgentServer::close().await`:
    /// 1) Unbind the server sink so future standalone `loader.reload()` calls never touch the closed server;
    /// 2) Stop the background watcher task so zero background handles survive `server.close()`;
    /// 3) Drain any in-flight `reload()` pass (absorbing `503 server-closed`).
    pub(crate) async fn stop_and_drain_for_server_close(&self) {
        let task = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.bound_sink = None;
            if let Some(tx) = st.watcher_stop_tx.take() {
                let _ = tx.send(true);
            }
            st.watcher_task.take()
        };
        if let Some(handle) = task {
            let _ = handle.await;
        }
        let _drain = self.reload_mutex.lock().await;
    }

    /// Synchronous drop-path detach when an `AgentServer` is dropped without calling `.close().await`.
    pub(crate) fn detach_on_server_drop(&self) {
        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
        st.bound_sink = None;
        if let Some(tx) = st.watcher_stop_tx.take() {
            let _ = tx.send(true);
        }
        if let Some(handle) = st.watcher_task.take() {
            handle.abort();
        }
    }

    // ==================== Coalescing single-flight reload implementation ====================

    async fn reload_coalesced(&self, from_watcher: bool) -> Result<SkillReloadResult> {
        loop {
            let bound_sink = {
                let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                if st.closed {
                    return Err(Error::new("loader-closed", 503));
                }
                st.bound_sink.as_ref().map(Arc::clone)
            };
            if let Some(sink) = bound_sink {
                sink.assert_not_reentrant()?;
            }

            // Fast path: no reload currently active -> run immediately as leader.
            if let Ok(guard) = self.reload_mutex.try_lock() {
                return self.execute_single_reload(guard, from_watcher).await;
            }

            // Slow path: a reload is already in flight -> join or become the single trailing rescan leader.
            enum WaitRole {
                Follower(CoalesceSlot),
                TrailingLeader(watch::Sender<Option<Result<SkillReloadResult>>>),
            }
            let role = {
                let mut slot = self.coalesce.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(rx) = slot.as_ref() {
                    WaitRole::Follower(rx.clone())
                } else {
                    let (tx, rx) = watch::channel(None);
                    *slot = Some(rx);
                    WaitRole::TrailingLeader(tx)
                }
            };

            match role {
                WaitRole::Follower(mut rx) => loop {
                    if let Some(res) = rx.borrow().clone() {
                        return res;
                    }
                    if rx.changed().await.is_err() {
                        // Trailing leader was cancelled before completing; retry loop.
                        break;
                    }
                },
                WaitRole::TrailingLeader(tx) => {
                    struct TrailingSlotGuard<'a> {
                        coalesce: &'a Mutex<Option<CoalesceSlot>>,
                        tx: Option<watch::Sender<Option<Result<SkillReloadResult>>>>,
                        slot_cleared: bool,
                    }
                    impl Drop for TrailingSlotGuard<'_> {
                        fn drop(&mut self) {
                            if !self.slot_cleared {
                                *self.coalesce.lock().unwrap_or_else(|e| e.into_inner()) = None;
                            }
                            self.tx.take();
                        }
                    }

                    let mut tguard = TrailingSlotGuard {
                        coalesce: &self.coalesce,
                        tx: Some(tx),
                        slot_cleared: false,
                    };

                    // Wait for the currently running reload pass to finish.
                    let reload_guard = self.reload_mutex.lock().await;
                    // Clear the trailing slot BEFORE executing so any newer concurrent callers
                    // coalesce into the next trailing pass rather than joining this one.
                    {
                        *self.coalesce.lock().unwrap_or_else(|e| e.into_inner()) = None;
                        tguard.slot_cleared = true;
                    }

                    let res = self.execute_single_reload(reload_guard, from_watcher).await;
                    if let Some(sender) = tguard.tx.take() {
                        let _ = sender.send(Some(res.clone()));
                    }
                    return res;
                }
            }
        }
    }

    async fn execute_single_reload(
        &self,
        reload_guard: tokio::sync::MutexGuard<'_, ()>,
        from_watcher: bool,
    ) -> Result<SkillReloadResult> {
        {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.closed {
                drop(st);
                drop(reload_guard);
                return Err(Error::new("loader-closed", 503));
            }
        }

        let prev_descs: BTreeMap<String, Vec<u8>> = {
            let st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            st.skills
                .iter()
                .map(|(id, ns)| (id.clone(), ns.canonical_descriptor_bytes()))
                .collect()
        };

        // Run filesystem discovery + transform + merge off the async worker threads without holding `state`.
        let cfg = Arc::clone(&self.config);
        let scan_res = tokio::task::spawn_blocking(move || load_batch_sync(&cfg))
            .await
            .map_err(|_| Error::new("storage-failed", 503))?;

        match scan_res {
            Err((err, diags)) => {
                {
                    let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                    st.diagnostics = diags.clone();
                }
                drop(reload_guard);
                if from_watcher {
                    self.invoke_on_reload(SkillReloadEvent {
                        changed: false,
                        generation: None,
                        added: Vec::new(),
                        updated: Vec::new(),
                        removed: Vec::new(),
                        diagnostics: diags,
                        error: Some(err.clone()),
                    });
                }
                Err(err)
            }
            Ok((next_skills, diags)) => {
                let next_descs: BTreeMap<String, Vec<u8>> = next_skills
                    .iter()
                    .map(|(id, ns)| (id.clone(), ns.canonical_descriptor_bytes()))
                    .collect();
                let (added, updated, removed) = diff_skill_descriptor_maps(&prev_descs, &next_descs);
                let changed = !added.is_empty() || !updated.is_empty() || !removed.is_empty();

                if !changed {
                    {
                        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        st.diagnostics = diags.clone();
                    }
                    drop(reload_guard);
                    self.invoke_on_reload(SkillReloadEvent {
                        changed: false,
                        generation: None,
                        added: Vec::new(),
                        updated: Vec::new(),
                        removed: Vec::new(),
                        diagnostics: diags.clone(),
                        error: None,
                    });
                    return Ok(SkillReloadResult {
                        changed: false,
                        generation: None,
                        added,
                        updated,
                        removed,
                        diagnostics: diags,
                    });
                }

                let next_defs: Vec<SkillDefinition> = next_skills
                    .values()
                    .map(NormalizedSkill::to_definition)
                    .collect();

                let mut applied_sink = false;
                let mut sink_succeeded = false;
                let mut generation: Option<u64> = None;
                let mut pending_skills = Some(next_skills);

                // Loop at most twice: handles the rare startup race where `loader.bind(sink)`
                // happened while this pass was scanning unbound.
                loop {
                    let sink_opt = {
                        let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                        if !sink_succeeded && st.closed {
                            drop(st);
                            drop(reload_guard);
                            return Err(Error::new("loader-closed", 503));
                        }
                        if !applied_sink && let Some(ref sink) = st.bound_sink {
                            Some(Arc::clone(sink))
                        } else {
                            if let Some(skills) = pending_skills.take() {
                                st.skills = skills;
                            }
                            st.diagnostics = diags.clone();
                            None
                        }
                    };

                    let Some(sink) = sink_opt else {
                        break;
                    };

                    applied_sink = true;
                    match sink.apply_skills(next_defs.clone()).await {
                        Ok(apply_res) => {
                            sink_succeeded = true;
                            generation = if apply_res.changed {
                                Some(apply_res.generation)
                            } else {
                                None
                            };
                        }
                        Err(err) if err.code == "server-closed" => {
                            // Server closed concurrently while reload was in flight: absorb cleanly
                            // and commit the updated standalone snapshot (if loader is still open)
                            // without reporting a generation.
                            generation = None;
                        }
                        Err(err) => {
                            {
                                let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
                                st.diagnostics = diags.clone();
                            }
                            drop(reload_guard);
                            if from_watcher {
                                self.invoke_on_reload(SkillReloadEvent {
                                    changed: false,
                                    generation: None,
                                    added: Vec::new(),
                                    updated: Vec::new(),
                                    removed: Vec::new(),
                                    diagnostics: diags,
                                    error: Some(err.clone()),
                                });
                            }
                            return Err(err);
                        }
                    }
                }

                // Release `reload_mutex` BEFORE invoking `on_reload` so reentrant calls to
                // `loader.skills()`, `loader.reload()`, or `server.update_surface(...)` never deadlock.
                drop(reload_guard);

                self.invoke_on_reload(SkillReloadEvent {
                    changed: true,
                    generation,
                    added: added.clone(),
                    updated: updated.clone(),
                    removed: removed.clone(),
                    diagnostics: diags.clone(),
                    error: None,
                });

                Ok(SkillReloadResult {
                    changed: true,
                    generation,
                    added,
                    updated,
                    removed,
                    diagnostics: diags,
                })
            }
        }
    }

    fn invoke_on_reload(&self, event: SkillReloadEvent) {
        if let Some(ref cb) = self.config.on_reload {
            let _ = catch_unwind(AssertUnwindSafe(|| cb(event)));
        }
    }
}

impl Drop for SkillLoader {
    fn drop(&mut self) {
        if let Ok(mut st) = self.state.lock() {
            st.closed = true;
            if let Some(tx) = st.watcher_stop_tx.take() {
                let _ = tx.send(true);
            }
            if let Some(handle) = st.watcher_task.take() {
                handle.abort();
            }
        }
    }
}

// ==================== Deterministic load + transform + merge pipeline ====================

fn load_batch_sync(
    config: &LoaderConfig,
) -> std::result::Result<
    (BTreeMap<String, NormalizedSkill>, Vec<SkillDiscoveryDiagnostic>),
    (Error, Vec<SkillDiscoveryDiagnostic>),
> {
    let disc = match discover_skills(&config.roots, &config.discover_options) {
        Ok(res) => res,
        Err(err) => return Err((err, Vec::new())),
    };
    let mut diagnostics = disc.diagnostics;

    // Duplicate conflicts within discovery under `on_duplicate == Error` are fatal even in `Lenient` mode.
    if config.discover_options.on_duplicate == SkillDuplicatePolicy::Error
        && let Some(dup_diag) = diagnostics
            .iter()
            .find(|d| d.severity == SkillDiagnosticSeverity::Error && d.code == "duplicate-skill-id")
    {
        return Err((
            Error::new("invalid-skill", 400).with_details(json!({
                "reason": "duplicate-skill-id",
                "skillId": dup_diag.skill_id,
                "message": dup_diag.message,
            })),
            diagnostics,
        ));
    }

    // In `Strict` mode, any error-severity discovery diagnostic aborts the batch.
    if config.discover_options.validation == SkillValidationMode::Strict
        && let Some(err_diag) = diagnostics
            .iter()
            .find(|d| d.severity == SkillDiagnosticSeverity::Error)
    {
        return Err((
            Error::new("invalid-skill", 400).with_details(json!({
                "reason": err_diag.code,
                "skillId": err_diag.skill_id,
                "path": err_diag.path,
                "message": err_diag.message,
            })),
            diagnostics,
        ));
    }

    let transformed_discovered: Vec<SkillDefinition> = if let Some(ref tf) = config.transform {
        match catch_unwind(AssertUnwindSafe(|| tf(disc.skills, &diagnostics))) {
            Ok(Ok(defs)) => defs,
            Ok(Err(err)) => return Err((err, diagnostics)),
            Err(_) => {
                return Err((
                    Error::new("invalid-skill", 400)
                        .with_details(json!({"reason": "transform-panicked"})),
                    diagnostics,
                ));
            }
        }
    } else {
        disc.skills.into_iter().map(SkillDefinition::from).collect()
    };

    // Deterministic merge order: `[...transformed_discovered, ...static_skills]`.
    let mut merged: BTreeMap<String, NormalizedSkill> = BTreeMap::new();
    for def in transformed_discovered
        .into_iter()
        .chain(config.static_skills.iter().cloned())
    {
        let ns = match normalize_skill_definition(def) {
            Ok(ns) => ns,
            Err(err) => return Err((err, diagnostics)),
        };
        if merged.contains_key(&ns.id) {
            match config.discover_options.on_duplicate {
                SkillDuplicatePolicy::FirstWins => {
                    diagnostics.push(SkillDiscoveryDiagnostic {
                        severity: SkillDiagnosticSeverity::Warning,
                        code: "duplicate-skill-id".to_owned(),
                        message: format!(
                            "Duplicate skill ID '{}' skipped during merge (first-wins).",
                            ns.id
                        ),
                        path: None,
                        skill_id: Some(ns.id),
                    });
                }
                SkillDuplicatePolicy::LastWins => {
                    diagnostics.push(SkillDiscoveryDiagnostic {
                        severity: SkillDiagnosticSeverity::Warning,
                        code: "duplicate-skill-id".to_owned(),
                        message: format!(
                            "Duplicate skill ID '{}' replaced earlier entry during merge (last-wins).",
                            ns.id
                        ),
                        path: None,
                        skill_id: Some(ns.id.clone()),
                    });
                    merged.insert(ns.id.clone(), ns);
                }
                SkillDuplicatePolicy::Error => {
                    let dup_id = ns.id.clone();
                    diagnostics.push(SkillDiscoveryDiagnostic {
                        severity: SkillDiagnosticSeverity::Error,
                        code: "duplicate-skill-id".to_owned(),
                        message: format!(
                            "Duplicate skill ID '{dup_id}' rejected during merge (on_duplicate=error)."
                        ),
                        path: None,
                        skill_id: Some(dup_id.clone()),
                    });
                    return Err((
                        Error::new("invalid-skill", 400).with_details(json!({
                            "reason": "duplicate-skill-id",
                            "skillId": dup_id,
                        })),
                        diagnostics,
                    ));
                }
            }
        } else {
            merged.insert(ns.id.clone(), ns);
        }
    }

    Ok((merged, diagnostics))
}

// ==================== Zero-dependency debounced `lstat` fingerprint watcher ====================

async fn run_watcher_loop(
    weak_loader: Weak<SkillLoader>,
    config: Arc<LoaderConfig>,
    mut last_committed_fp: [u8; 32],
    mut stop_rx: watch::Receiver<bool>,
) {
    let poll_interval = Duration::from_millis(config.watch.poll_interval_ms);
    let debounce = Duration::from_millis(config.watch.debounce_ms);
    let mut pending: Option<([u8; 32], Instant)> = None;

    while !*stop_rx.borrow() {
        let sleep_dur = match pending {
            Some((_, since)) => {
                let rem = debounce.saturating_sub(since.elapsed());
                if rem.is_zero() {
                    Duration::from_millis(1)
                } else {
                    poll_interval.min(rem)
                }
            }
            None => poll_interval,
        };

        tokio::select! {
            _ = tokio::time::sleep(sleep_dur) => {}
            _ = stop_rx.changed() => {
                if *stop_rx.borrow() {
                    break;
                }
            }
        }
        if *stop_rx.borrow() {
            break;
        }

        let Some(loader) = weak_loader.upgrade() else {
            break;
        };

        let cfg_scan = Arc::clone(&config);
        let fp_res = tokio::task::spawn_blocking(move || {
            compute_roots_fingerprint(&cfg_scan.roots, &cfg_scan.discover_options)
        })
        .await;
        let Ok(current_fp) = fp_res else {
            continue;
        };

        if *stop_rx.borrow() {
            break;
        }

        if current_fp == last_committed_fp {
            pending = None;
            continue;
        }

        let ready_to_reload = if debounce.is_zero() {
            true
        } else {
            match pending {
                Some((prev_fp, since)) if prev_fp == current_fp => since.elapsed() >= debounce,
                _ => {
                    pending = Some((current_fp, Instant::now()));
                    false
                }
            }
        };

        if ready_to_reload {
            pending = None;
            last_committed_fp = current_fp;
            match loader.reload_coalesced(true).await {
                Ok(_) => {}
                Err(err) if err.code == "loader-closed" => break,
                Err(_) => {
                    // Fatal batch errors are already reported via `on_reload({ error })` and
                    // previous valid snapshot is preserved; keep watching for user fixes!
                }
            }
        }
    }
}

fn hash_file_stat(hasher: &mut Sha256, tag: &str, rel_path: &str, meta: &fs::Metadata) {
    hasher.update(tag.as_bytes());
    hasher.update(b"\0");
    hasher.update(rel_path.as_bytes());
    hasher.update(b"\0");
    hasher.update(meta.len().to_le_bytes());
    let (secs, nanos) = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| (d.as_secs(), d.subsec_nanos()))
        .unwrap_or((0, 0));
    hasher.update(secs.to_le_bytes());
    hasher.update(nanos.to_le_bytes());
    hasher.update(b"\n");
}

fn compute_roots_fingerprint(roots: &[PathBuf], opts: &DiscoverSkillsOptions) -> [u8; 32] {
    let ignore_set: HashSet<&str> = opts.ignore_dirs.iter().map(String::as_str).collect();
    let mut hasher = Sha256::new();
    let mut visited_dirs: usize = 0;

    for (root_idx, root) in roots.iter().enumerate() {
        hasher.update(b"R:");
        hasher.update((root_idx as u64).to_le_bytes());
        hasher.update(b"\n");
        let Ok(meta) = fs::symlink_metadata(root) else {
            hasher.update(b"MISSING\n");
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_dir() {
            hasher.update(b"NOT_DIR\n");
            continue;
        }
        fingerprint_dir_recursive(
            root,
            "",
            0,
            &ignore_set,
            opts.max_depth,
            opts.max_directories,
            opts.max_resources_per_skill,
            &mut visited_dirs,
            &mut hasher,
        );
    }

    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

#[allow(clippy::too_many_arguments)]
fn fingerprint_dir_recursive(
    dir: &Path,
    rel_dir: &str,
    depth: usize,
    ignore_set: &HashSet<&str>,
    max_depth: usize,
    max_directories: usize,
    max_resources_per_skill: usize,
    visited_dirs: &mut usize,
    hasher: &mut Sha256,
) {
    // Match `discover_skills`: root (`depth == 0`) is NOT charged against `max_directories`.
    if depth >= 1 {
        if *visited_dirs >= max_directories {
            return;
        }
        *visited_dirs += 1;
    }

    let Ok(rd) = fs::read_dir(dir) else {
        hasher.update(b"UNREADABLE:");
        hasher.update(rel_dir.as_bytes());
        hasher.update(b"\n");
        return;
    };

    let mut entries: Vec<(String, PathBuf)> = Vec::new();
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        entries.push((name, entry.path()));
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    hasher.update(b"D:");
    hasher.update(rel_dir.as_bytes());
    hasher.update(b"\n");

    let mut skill_md_present = false;
    let mut subdirs: Vec<(String, PathBuf)> = Vec::new();

    for (name, path) in &entries {
        let Ok(meta) = fs::symlink_metadata(path) else {
            continue;
        };
        let ft = meta.file_type();
        let kind_tag = if ft.is_symlink() {
            "l"
        } else if ft.is_dir() {
            "d"
        } else if ft.is_file() {
            "f"
        } else {
            "o"
        };
        hasher.update(b"E:");
        hasher.update(kind_tag.as_bytes());
        hasher.update(b":");
        hasher.update(name.as_bytes());
        hasher.update(b"\n");

        if ft.is_symlink() {
            continue;
        }
        // Match `discover_skills`: only subdirectories (`depth >= 1`) can be skill directories;
        // a stray `root/SKILL.md` at `depth == 0` MUST NOT blind the watcher to child subdirs.
        if depth >= 1 && name == "SKILL.md" && ft.is_file() {
            skill_md_present = true;
            let rel = if rel_dir.is_empty() {
                "SKILL.md".to_owned()
            } else {
                format!("{rel_dir}/SKILL.md")
            };
            hash_file_stat(hasher, "SKILL", &rel, &meta);
        } else if ft.is_dir() && !ignore_set.contains(name.as_str()) {
            subdirs.push((name.clone(), path.clone()));
        }
    }

    if skill_md_present {
        // Hash bundled resource files inside this skill directory (`references/`, `scripts/`,
        // `assets/`, etc.) without following symlinks, bounded by remaining `max_depth`,
        // `max_directories`, and `max_resources_per_skill`.
        let mut res_count = 0usize;
        let max_res_depth = max_depth.saturating_sub(depth);
        fingerprint_skill_resources(
            dir,
            rel_dir,
            0,
            max_res_depth,
            ignore_set,
            max_resources_per_skill,
            max_directories,
            visited_dirs,
            &mut res_count,
            hasher,
        );
        // Mirror `discover_skills`: do not descend for nested skills once a skill directory is found.
        return;
    }

    if depth >= max_depth {
        return;
    }

    for (name, path) in subdirs {
        if *visited_dirs >= max_directories {
            break;
        }
        let child_rel = if rel_dir.is_empty() {
            name
        } else {
            format!("{rel_dir}/{name}")
        };
        fingerprint_dir_recursive(
            &path,
            &child_rel,
            depth + 1,
            ignore_set,
            max_depth,
            max_directories,
            max_resources_per_skill,
            visited_dirs,
            hasher,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn fingerprint_skill_resources(
    dir: &Path,
    rel_prefix: &str,
    res_depth: usize,
    max_res_depth: usize,
    ignore_set: &HashSet<&str>,
    max_resources: usize,
    max_directories: usize,
    visited_dirs: &mut usize,
    res_count: &mut usize,
    hasher: &mut Sha256,
) {
    if *res_count >= max_resources {
        return;
    }
    let Ok(rd) = fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<(String, PathBuf)> = Vec::new();
    for entry in rd.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        entries.push((name, entry.path()));
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    for (name, path) in entries {
        if *res_count >= max_resources {
            break;
        }
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        let ft = meta.file_type();
        if ft.is_symlink() {
            continue;
        }
        if ft.is_dir() {
            if ignore_set.contains(name.as_str()) {
                continue;
            }
            if res_depth >= max_res_depth || *visited_dirs >= max_directories {
                continue;
            }
            *visited_dirs += 1;
            let next_rel = if rel_prefix.is_empty() {
                name
            } else {
                format!("{rel_prefix}/{name}")
            };
            fingerprint_skill_resources(
                &path,
                &next_rel,
                res_depth + 1,
                max_res_depth,
                ignore_set,
                max_resources,
                max_directories,
                visited_dirs,
                res_count,
                hasher,
            );
        } else if ft.is_file() {
            // Skip ONLY the skill root's own `SKILL.md` (`res_depth == 0`); nested resource
            // files named `SKILL.md` (e.g. `references/SKILL.md`) are real bundled resources!
            if res_depth == 0 && name == "SKILL.md" {
                continue;
            }
            let file_rel = if rel_prefix.is_empty() {
                name
            } else {
                format!("{rel_prefix}/{name}")
            };
            hash_file_stat(hasher, "RES", &file_rel, &meta);
            *res_count += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::sync::Notify;

    use crate::surface::snapshot::{CommitReentrancyGuard, check_not_reentrant};

    struct BarrierSink {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        applied_count: Arc<AtomicUsize>,
        report_changed: Arc<AtomicBool>,
        generation: u64,
    }

    impl SkillSurfaceSink for BarrierSink {
        fn assert_not_reentrant(&self) -> Result<()> {
            check_not_reentrant()
        }

        fn apply_skills(
            &self,
            _skills: Vec<SkillDefinition>,
        ) -> BoxFuture<Result<SkillSurfaceApplyResult>> {
            let entered = Arc::clone(&self.entered);
            let release = Arc::clone(&self.release);
            let applied_count = Arc::clone(&self.applied_count);
            let changed = self.report_changed.load(Ordering::SeqCst);
            let generation = self.generation;
            Box::pin(async move {
                entered.notify_waiters();
                release.notified().await;
                applied_count.fetch_add(1, Ordering::SeqCst);
                Ok(SkillSurfaceApplyResult {
                    changed,
                    generation,
                })
            })
        }
    }

    #[tokio::test]
    async fn p2_2_close_racing_succeeded_sink_preserves_applied_snapshot_and_changed_generation() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("skills");
        fs::create_dir_all(root.join("team/alpha")).unwrap();
        fs::write(
            root.join("team/alpha/SKILL.md"),
            "---\nname: alpha\ndescription: V1\n---\nBODY_V1\n",
        )
        .unwrap();

        let loader = SkillLoader::new(SkillLoaderOptions::new([root.clone()])).unwrap();

        // First test `apply_res.changed == false` -> `result.generation == None`!
        let entered_nc = Arc::new(Notify::new());
        let release_nc = Arc::new(Notify::new());
        let count_nc = Arc::new(AtomicUsize::new(0));
        let sink_nc: Arc<dyn SkillSurfaceSink> = Arc::new(BarrierSink {
            entered: Arc::clone(&entered_nc),
            release: Arc::clone(&release_nc),
            applied_count: Arc::clone(&count_nc),
            report_changed: Arc::new(AtomicBool::new(false)),
            generation: 7,
        });
        loader.bind(sink_nc).unwrap();

        fs::write(
            root.join("team/alpha/SKILL.md"),
            "---\nname: alpha\ndescription: V2\n---\nBODY_V2\n",
        )
        .unwrap();
        release_nc.notify_one();
        let res_nc = loader.reload().await.unwrap();
        assert!(res_nc.changed);
        assert_eq!(
            res_nc.generation, None,
            "generation MUST be None when sink reports changed == false"
        );
        loader.unbind();

        // Now test `loader.close().await` racing an in-flight `sink.apply_skills()` that SUCCEEDS:
        // post-close frozen snapshot MUST reflect the V3 skill already applied to the sink!
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let applied_count = Arc::new(AtomicUsize::new(0));
        let sink: Arc<dyn SkillSurfaceSink> = Arc::new(BarrierSink {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
            applied_count: Arc::clone(&applied_count),
            report_changed: Arc::new(AtomicBool::new(true)),
            generation: 42,
        });
        loader.bind(sink).unwrap();

        fs::write(
            root.join("team/alpha/SKILL.md"),
            "---\nname: alpha\ndescription: V3\n---\nBODY_V3\n",
        )
        .unwrap();

        let loader_reload = Arc::clone(&loader);
        let reload_task = tokio::spawn(async move { loader_reload.reload().await });

        // Wait until `sink.apply_skills` is actively in flight (holding `reload_mutex`)
        entered.notified().await;

        // While reload is in flight inside `sink.apply_skills`, check reentrant `reload()` from
        // inside a commit lock -> MUST fail fast with `409 reentrant-surface-update` (zero deadlock)!
        {
            let _guard = CommitReentrancyGuard::enter();
            let err = tokio::time::timeout(Duration::from_secs(1), loader.reload())
                .await
                .expect("reentrant reload() MUST fail fast instead of deadlocking on reload_mutex")
                .unwrap_err();
            assert_eq!(err.code, "reentrant-surface-update");
            assert_eq!(err.status, 409);
        }

        // Start `loader.close().await` concurrently while `sink.apply_skills` is still in flight
        let loader_close = Arc::clone(&loader);
        let close_task = tokio::spawn(async move { loader_close.close().await });
        tokio::task::yield_now().await;

        // Allow `sink.apply_skills` to succeed!
        release.notify_waiters();

        let reload_res = reload_task.await.unwrap().unwrap();
        close_task.await.unwrap();
        assert_eq!(applied_count.load(Ordering::SeqCst), 1);
        assert_eq!(reload_res.generation, Some(42));
        assert_eq!(
            loader.get("team/alpha").unwrap().body,
            "BODY_V3",
            "post-close frozen snapshot MUST commit skills already applied to sink"
        );
        assert_eq!(loader.reload().await.unwrap_err().code, "loader-closed");
    }

    #[test]
    fn p2_1_fingerprint_bounds_deeply_nested_and_wide_empty_resource_subdirs() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("skills");
        let skill_dir = root.join("alpha");
        fs::create_dir_all(&skill_dir).unwrap();
        fs::write(
            skill_dir.join("SKILL.md"),
            "---\nname: alpha\ndescription: Bounded\n---\nBODY\n",
        )
        .unwrap();

        // Build a 25-level deep chain of empty resource subdirs + 30 wide sibling empty subdirs
        let mut deep = skill_dir.join("deep");
        for i in 0..25 {
            deep = deep.join(format!("lvl_{i:02}"));
        }
        fs::create_dir_all(&deep).unwrap();
        for i in 0..30 {
            fs::create_dir_all(skill_dir.join(format!("wide_{i:02}"))).unwrap();
        }

        let ignore_set: HashSet<&str> = HashSet::new();
        let mut visited_dirs = 0usize;
        let mut hasher = Sha256::new();
        fingerprint_dir_recursive(
            &root,
            "",
            0,
            &ignore_set,
            6,  // max_depth
            10, // max_directories
            64, // max_resources_per_skill
            &mut visited_dirs,
            &mut hasher,
        );
        assert!(
            visited_dirs <= 10,
            "visited_dirs ({visited_dirs}) MUST stay bounded by max_directories (10)"
        );
        assert!(visited_dirs >= 1);
    }
}
