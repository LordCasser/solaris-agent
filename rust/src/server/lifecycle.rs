//! Server lifecycle synchronization, RAII operation/lock/cancellation guards, session hooks,
//! exclusive per-session lock acquisition, `PendingOpenGuard` drop-safe handoff, and
//! non-blocking `delete_session` / `close`.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::json;
use tokio::sync::{Notify, watch};

use crate::errors::{Error, Result};
use crate::records::conversation::{SESSION_META_KEY, validate_session_schema_version};
use crate::session::Session;
use crate::storage::{
    FileIdentity, Journal, JournalOpenOptions, SessionPaths, StorageLockScope, VolumeLock,
    cleanup_lock_file, file_identity, is_valid_session_id, locked_cleanup_session_paths,
    session_paths_of, verify_readonly_meta_from_path,
};
use crate::util::ids::new_ref;

use super::agent_server::AgentServer;

pub(super) struct ServerLifecycle {
    pub(super) closed: bool,
    /// In-flight server lifecycle operations (`create_session`, `open_session`, `delete_session`,
    /// `fork_session`, `update_surface`, `inspect_session`, `list_session_summaries`).
    pub(super) active_ops: usize,
    /// In-flight session opening operations (`create_session`, `open_session`, `fork_session`).
    /// `update_surface` waits for `opening_sessions == 0` under `surface_updating = true` so no
    /// concurrently opening session can miss a snapshot swap or skill refresh.
    pub(super) opening_sessions: usize,
    /// True while `update_surface` is draining openings & executing the atomic surface swap.
    pub(super) surface_updating: bool,
    /// Sessions actively draining inside `Session::close()` (inserted by `on_closing`, cleared ONLY by `on_close`).
    pub(super) closing: HashSet<String>,
    /// Sessions currently owned exclusively by an in-flight server operation (cleared ONLY by `ServerOpGuard::drop`).
    pub(super) exclusive_ops: HashSet<String>,
    /// Active `fork_session` source-reader counts per `source_session_id`, blocking concurrent
    /// `delete_session(source_session_id)` until log prefix & artifact copy completes.
    pub(super) fork_readers: HashMap<String, usize>,
    /// Canonical `sessionId` indexed by live journal `FileIdentity` (registered on open/create/fork, cleared on close).
    pub(super) open_by_identity: HashMap<FileIdentity, String>,
    /// Reverse index from canonical `sessionId` to its registered journal `FileIdentity` for O(1) teardown.
    pub(super) identity_by_session: HashMap<String, FileIdentity>,
    /// Journal `FileIdentity` entries currently undergoing `delete_session` cleanup (cleared by RAII guard).
    pub(super) deleting_by_identity: HashSet<FileIdentity>,
}

/// RAII guard for `surface_updating` flag & `active_ops` during `AgentServer::update_surface`.
pub(super) struct SurfaceUpdateGuard<'a> {
    pub(super) lifecycle: &'a Mutex<ServerLifecycle>,
    pub(super) notify: &'a Notify,
}

impl Drop for SurfaceUpdateGuard<'_> {
    fn drop(&mut self) {
        let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
        lc.surface_updating = false;
        lc.active_ops = lc.active_ops.saturating_sub(1);
        drop(lc);
        self.notify.notify_waiters();
    }
}

/// Owned (`Send + 'static`) RAII tracker for an in-flight `delete_session` journal `FileIdentity`.
pub(super) struct DeletingIdentityGuard {
    pub(super) lifecycle: Arc<Mutex<ServerLifecycle>>,
    pub(super) notify: Arc<Notify>,
    pub(super) identity: FileIdentity,
}

impl Drop for DeletingIdentityGuard {
    fn drop(&mut self) {
        self.lifecycle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .deleting_by_identity
            .remove(&self.identity);
        self.notify.notify_waiters();
    }
}

/// Owned (`Send + 'static`) RAII tracker for an in-flight server operation and optional
/// per-session exclusivity. Safely movable into `tokio::task::spawn_blocking` closures and
/// [`PendingOpenGuard`] so cancellation NEVER releases `exclusive_ops` prematurely.
pub(super) struct ServerOpGuard {
    pub(super) lifecycle: Arc<Mutex<ServerLifecycle>>,
    pub(super) notify: Arc<Notify>,
    pub(super) exclusive_session_id: Option<String>,
    pub(super) counts_as_opening: bool,
}

impl Drop for ServerOpGuard {
    fn drop(&mut self) {
        let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
        lc.active_ops = lc.active_ops.saturating_sub(1);
        if self.counts_as_opening {
            lc.opening_sessions = lc.opening_sessions.saturating_sub(1);
        }
        if let Some(ref sid) = self.exclusive_session_id {
            lc.exclusive_ops.remove(sid);
        }
        drop(lc);
        self.notify.notify_waiters();
    }
}

/// Owned (`Send + 'static`) RAII read-pin protecting `source_session_id` from concurrent
/// `delete_session` while `fork_session` copies `[0..snapshot_offset]` and `artifacts/`,
/// and optionally holding `exclusive_ops[source_session_id]` for cold head forks until AFTER
/// `source_lock` is closed.
pub(super) struct ForkReaderGuard {
    pub(super) lifecycle: Arc<Mutex<ServerLifecycle>>,
    pub(super) notify: Arc<Notify>,
    pub(super) source_session_id: String,
    pub(super) holds_source_exclusive: bool,
}

impl Drop for ForkReaderGuard {
    fn drop(&mut self) {
        let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(cnt) = lc.fork_readers.get_mut(&self.source_session_id) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                lc.fork_readers.remove(&self.source_session_id);
            }
        }
        if self.holds_source_exclusive {
            lc.exclusive_ops.remove(&self.source_session_id);
        }
        drop(lc);
        self.notify.notify_waiters();
    }
}

/// Async-side cancellation sentinel: sets the shared `Arc<AtomicBool>` flag on drop unless
/// explicitly disarmed after `spawn_blocking` returns.
pub(super) struct CancelOnDrop {
    flag: Arc<AtomicBool>,
    disarmed: bool,
}

impl CancelOnDrop {
    pub(super) fn new(flag: Arc<AtomicBool>) -> Self {
        Self {
            flag,
            disarmed: false,
        }
    }

    pub(super) fn disarm(&mut self) {
        self.disarmed = true;
    }
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if !self.disarmed {
            self.flag.store(true, Ordering::SeqCst);
        }
    }
}

/// RAII owner of a per-session `VolumeLock` transferred out of `session_locks` (or newly acquired).
/// Guarantees `VolumeLock::close()` executes even if an async operation is cancelled/dropped.
pub(super) struct HeldSessionLockGuard(Option<VolumeLock>);

impl HeldSessionLockGuard {
    pub(super) fn new(lock: Option<VolumeLock>) -> Self {
        Self(lock)
    }

    pub(super) fn is_some(&self) -> bool {
        self.0.is_some()
    }

    pub(super) fn take(&mut self) -> Option<VolumeLock> {
        self.0.take()
    }
}

impl Drop for HeldSessionLockGuard {
    fn drop(&mut self) {
        if let Some(mut lk) = self.0.take() {
            lk.close();
        }
    }
}

/// Optional destination filesystem cleanup attached to a `PendingOpenGuard` for `fork_session`.
pub(super) struct ForkDestCleanup {
    pub(super) sessions_root: PathBuf,
    pub(super) dest_paths: SessionPaths,
    pub(super) dir_created: bool,
}

/// Cancellation-safe RAII handoff returned from `spawn_blocking` for `open_session` and `fork_session`.
///
/// The blocking worker NEVER inserts into `open_sessions`. Only after `.await` returns on the
/// async side does `AgentServer::commit_pending_open` atomically register the session and
/// `defuse()` this guard. If the calling Future is dropped at ANY point before registration,
/// `PendingOpenGuard::drop` executes strictly in order:
/// 1. `Session::close_unregistered_sync()` (closes `Journal` handles, zero disk writes)
/// 2. `VolumeLock::close()` (or `locked_cleanup_session_paths` for `fork_session`)
/// 3. `ServerOpGuard::drop()` (removes `exclusive_ops[sid]`, decrements `opening_sessions`/`active_ops`, wakes waiters).
pub(super) struct PendingOpenGuard {
    pub(super) session: Option<Arc<Session>>,
    pub(super) registered: Arc<AtomicBool>,
    pub(super) lock: Option<VolumeLock>,
    pub(super) journal_ident: Option<FileIdentity>,
    pub(super) fork_cleanup: Option<ForkDestCleanup>,
    pub(super) op_guard: Option<ServerOpGuard>,
}

impl PendingOpenGuard {
    pub(super) fn take_for_commit(
        &mut self,
    ) -> (
        Arc<Session>,
        Arc<AtomicBool>,
        Option<VolumeLock>,
        Option<FileIdentity>,
        Option<ForkDestCleanup>,
        Option<ServerOpGuard>,
    ) {
        (
            self.session.take().expect("PendingOpenGuard session present"),
            Arc::clone(&self.registered),
            self.lock.take(),
            self.journal_ident.take(),
            self.fork_cleanup.take(),
            self.op_guard.take(),
        )
    }
}

impl Drop for PendingOpenGuard {
    fn drop(&mut self) {
        if let Some(sess) = self.session.take() {
            sess.close_unregistered_sync();
        }
        let lock = self.lock.take();
        if let Some(cleanup) = self.fork_cleanup.take() {
            let _ = locked_cleanup_session_paths(
                &cleanup.sessions_root,
                &cleanup.dest_paths,
                lock,
                cleanup.dir_created,
                true,
            );
        } else if let Some(mut lk) = lock {
            lk.close();
        }
        // Explicitly release `op_guard` LAST so `exclusive_ops[sid]` stays held until BOTH
        // `Journal` and `VolumeLock` are completely closed!
        drop(self.op_guard.take());
    }
}

/// Owned snapshot of `AgentServer` fields needed to build a `Session` inside `spawn_blocking`.
pub(super) struct SessionBuildContext {
    pub(super) surface: Arc<std::sync::RwLock<Arc<crate::surface::HostSurfaceSnapshot>>>,
    pub(super) binding_fallback: Arc<crate::surface::BindingFallbackPolicy>,
    pub(super) model_error_policy: Arc<crate::runtime::model_error_policy::ModelErrorPolicy>,
    pub(super) watch: crate::observation::watch::WatchServerOptions,
    pub(super) in_flight_tools: Arc<crate::surface::InFlightToolTracker>,
    pub(super) resolve_credential: crate::session::CredentialResolverFn,
    pub(super) resolve_spawn: Option<crate::definitions::ResolveSpawnFn>,
    pub(super) protocol: Option<Arc<dyn crate::llm::Protocol>>,
    pub(super) on_interaction: Option<crate::runtime::interaction::InteractionCallbackFn>,
    pub(super) open_sessions: Arc<Mutex<HashMap<String, Arc<Session>>>>,
    pub(super) session_locks: Arc<Mutex<HashMap<String, VolumeLock>>>,
    pub(super) lifecycle: Arc<Mutex<ServerLifecycle>>,
    pub(super) lifecycle_notify: Arc<Notify>,
}

impl SessionBuildContext {
    pub(super) fn make_session_hooks(
        &self,
    ) -> (
        Arc<AtomicBool>,
        Arc<dyn Fn(&str) + Send + Sync>,
        Arc<dyn Fn(&str) + Send + Sync>,
    ) {
        make_session_hooks_parts(
            &self.open_sessions,
            &self.session_locks,
            &self.lifecycle,
            &self.lifecycle_notify,
        )
    }

    pub(super) fn open_journal_and_build_session(
        &self,
        session_id: &str,
        paths: &SessionPaths,
        cancel_flag: Option<Arc<AtomicBool>>,
        is_cold_open: bool,
    ) -> Result<(Arc<Session>, Arc<AtomicBool>)> {
        let journal = Journal::open_with(
            &paths.journal_path,
            JournalOpenOptions {
                session_id: Some(session_id.to_owned()),
                response_artifacts_dir: Some(paths.artifacts_dir.clone()),
                index_dir: Some(paths.index_dir.clone()),
                read_only: false,
                initial_data: None,
                cancel_flag,
            },
        )?;
        let Some(meta) = journal.working_set().get(SESSION_META_KEY) else {
            drop(journal);
            return Err(Error::new("corrupt-session", 503));
        };
        if meta["sessionId"].as_str() != Some(session_id) {
            drop(journal);
            return Err(Error::new("session-not-found", 404)
                .with_details(json!({"sessionId": session_id})));
        }
        if let Err(err) = validate_session_schema_version(journal.working_set()) {
            drop(journal);
            return Err(err);
        }
        let (registered, on_closing, on_close) = self.make_session_hooks();
        let session = Session::new(
            session_id.to_owned(),
            journal,
            paths.artifacts_dir.clone(),
            Arc::clone(&self.surface),
            Arc::clone(&self.binding_fallback),
            Arc::clone(&self.model_error_policy),
            Arc::clone(&self.in_flight_tools),
            Arc::clone(&self.resolve_credential),
            self.resolve_spawn.clone(),
            self.protocol.clone(),
            self.on_interaction.clone(),
            Some(on_closing),
            Some(on_close),
            self.watch.clone(),
            is_cold_open,
        );
        Ok((session, registered))
    }
}

pub(super) fn acquire_existing_session_lock_path(paths: &SessionPaths) -> Result<VolumeLock> {
    if !paths.journal_path.is_file() {
        return Err(Error::new("session-not-found", 404)
            .with_details(json!({"sessionId": paths.session_id})));
    }
    // `create_dir = false` guarantees we NEVER resurrect a concurrently deleted session dir.
    let mut lock = VolumeLock::acquire_with(
        &paths.lock_dir,
        &paths.lock_file,
        Some(&paths.session_id),
        false,
    )?;
    if !paths.journal_path.is_file() {
        // Stage-rename orphan lock while STILL holding it before dropping.
        let staging = paths
            .lock_dir
            .join(format!(".delete-lock-{}", new_ref()));
        let staged = fs::rename(&paths.lock_path, &staging).is_ok();
        lock.close();
        if staged {
            let _ = fs::remove_file(&staging);
        } else {
            cleanup_lock_file(&paths.lock_path);
        }
        return Err(Error::new("session-not-found", 404)
            .with_details(json!({"sessionId": paths.session_id})));
    }
    Ok(lock)
}

pub(super) fn acquire_new_session_lock_path(paths: &SessionPaths) -> Result<(VolumeLock, bool)> {
    let dir_created = paths.session_dir.as_ref().is_some_and(|d| !d.exists());
    let mut lock = match VolumeLock::acquire_with(
        &paths.lock_dir,
        &paths.lock_file,
        Some(&paths.session_id),
        true,
    ) {
        Ok(lk) => lk,
        Err(err) => {
            if err.code == "session-already-open" && paths.journal_path.is_file() {
                return Err(Error::new("session-already-exists", 409)
                    .with_details(json!({"sessionId": paths.session_id})));
            }
            return Err(err);
        }
    };
    if paths.journal_path.is_file() {
        lock.close();
        return Err(Error::new("session-already-exists", 409)
            .with_details(json!({"sessionId": paths.session_id})));
    }
    Ok((lock, dir_created))
}

fn make_session_hooks_parts(
    open_sessions: &Arc<Mutex<HashMap<String, Arc<Session>>>>,
    session_locks: &Arc<Mutex<HashMap<String, VolumeLock>>>,
    lifecycle: &Arc<Mutex<ServerLifecycle>>,
    lifecycle_notify: &Arc<Notify>,
) -> (
    Arc<AtomicBool>,
    Arc<dyn Fn(&str) + Send + Sync>,
    Arc<dyn Fn(&str) + Send + Sync>,
) {
    let registered = Arc::new(AtomicBool::new(false));
    let reg_closing = Arc::clone(&registered);
    let open_weak_closing = Arc::downgrade(open_sessions);
    let lc_closing = Arc::clone(lifecycle);
    let on_closing = Arc::new(move |closing_id: &str| {
        if !reg_closing.load(Ordering::SeqCst) {
            return;
        }
        let mut lc = lc_closing.lock().unwrap_or_else(|e| e.into_inner());
        lc.closing.insert(closing_id.to_owned());
        if let Some(open_map) = open_weak_closing.upgrade() {
            open_map
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(closing_id);
        }
    });

    let reg_close = Arc::clone(&registered);
    let open_weak_close = Arc::downgrade(open_sessions);
    let locks_ref = Arc::clone(session_locks);
    let lc_close = Arc::clone(lifecycle);
    let notify_close = Arc::clone(lifecycle_notify);
    let on_close = Arc::new(move |closed_id: &str| {
        if !reg_close.load(Ordering::SeqCst) {
            return;
        }
        let held = {
            let _lc = lc_close.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(open_map) = open_weak_close.upgrade() {
                open_map
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(closed_id);
            }
            locks_ref
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(closed_id)
        };
        if let Some(mut lk) = held {
            lk.close();
        }
        {
            let mut lc = lc_close.lock().unwrap_or_else(|e| e.into_inner());
            lc.closing.remove(closed_id);
            if let Some(ident) = lc.identity_by_session.remove(closed_id)
                && lc.open_by_identity.get(&ident).map(String::as_str) == Some(closed_id)
            {
                lc.open_by_identity.remove(&ident);
            }
        }
        notify_close.notify_waiters();
    });

    (registered, on_closing, on_close)
}

impl AgentServer {
    pub(super) fn build_context(&self) -> SessionBuildContext {
        SessionBuildContext {
            surface: Arc::clone(&self.surface),
            binding_fallback: Arc::clone(&self.binding_fallback),
            model_error_policy: Arc::clone(&self.model_error_policy),
            watch: self.watch.clone(),
            in_flight_tools: Arc::clone(&self.in_flight_tools),
            resolve_credential: Arc::clone(&self.resolve_credential),
            resolve_spawn: self.resolve_spawn.clone(),
            protocol: self.protocol.clone(),
            on_interaction: self.on_interaction.clone(),
            open_sessions: Arc::clone(&self.open_sessions),
            session_locks: Arc::clone(&self.session_locks),
            lifecycle: Arc::clone(&self.lifecycle),
            lifecycle_notify: Arc::clone(&self.lifecycle_notify),
        }
    }

    pub(super) fn ensure_open(&self) -> Result<()> {
        if self
            .lifecycle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .closed
        {
            return Err(Error::new("server-closed", 503));
        }
        Ok(())
    }

    pub(super) fn transitioning_error(&self, session_id: &str) -> Error {
        if self.storage.lock_scope == StorageLockScope::Session {
            Error::new("session-already-open", 409).with_details(json!({
                "constraint": "storage-owner",
                "sessionId": session_id,
            }))
        } else {
            Error::new("session-busy", 409).with_details(json!({"sessionId": session_id}))
        }
    }

    pub(super) fn paths_for(&self, session_id: &str) -> Result<SessionPaths> {
        if !is_valid_session_id(session_id) {
            return Err(Error::new("invalid-session-id", 400)
                .with_details(json!({"sessionId": session_id})));
        }
        Ok(session_paths_of(&self.data_dir, &self.storage, session_id))
    }

    pub(super) fn make_session_hooks(
        &self,
    ) -> (
        Arc<AtomicBool>,
        Arc<dyn Fn(&str) + Send + Sync>,
        Arc<dyn Fn(&str) + Send + Sync>,
    ) {
        make_session_hooks_parts(
            &self.open_sessions,
            &self.session_locks,
            &self.lifecycle,
            &self.lifecycle_notify,
        )
    }

    pub(super) fn acquire_new_session_lock(&self, paths: &SessionPaths) -> Result<(VolumeLock, bool)> {
        acquire_new_session_lock_path(paths)
    }

    /// Atomically commit a [`PendingOpenGuard`] into `open_sessions` + `session_locks` on the
    /// async side after `spawn_blocking` completes. On registration failure, cleans up in strict
    /// `Journal close -> VolumeLock release -> ServerOpGuard release` order.
    pub(super) fn commit_pending_open(
        &self,
        session_id: &str,
        mut pending: PendingOpenGuard,
    ) -> Result<Arc<Session>> {
        let (session, registered, acquired_lock, journal_ident, fork_cleanup, op_guard) =
            pending.take_for_commit();
        match self.register_opened_session(
            session_id,
            &session,
            &registered,
            acquired_lock,
            journal_ident,
        ) {
            Ok(()) => {
                drop(op_guard);
                Ok(session)
            }
            Err((err, returned_lock)) => {
                session.close_unregistered_sync();
                if let Some(cleanup) = fork_cleanup {
                    let _ = locked_cleanup_session_paths(
                        &cleanup.sessions_root,
                        &cleanup.dest_paths,
                        returned_lock,
                        cleanup.dir_created,
                        true,
                    );
                } else if let Some(mut lk) = returned_lock {
                    lk.close();
                }
                drop(op_guard);
                Err(err)
            }
        }
    }

    pub(super) fn register_opened_session(
        &self,
        session_id: &str,
        session: &Arc<Session>,
        registered: &AtomicBool,
        acquired_lock: Option<VolumeLock>,
        journal_identity: Option<FileIdentity>,
    ) -> std::result::Result<(), (Error, Option<VolumeLock>)> {
        let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
        if lc.closed {
            return Err((Error::new("server-closed", 503), acquired_lock));
        }
        if lc.closing.contains(session_id) {
            return Err((self.transitioning_error(session_id), acquired_lock));
        }
        if let Some(ref ident) = journal_identity {
            if lc
                .open_by_identity
                .get(ident)
                .is_some_and(|other| other != session_id)
            {
                return Err((
                    Error::new("session-already-open", 409).with_details(json!({
                        "constraint": "storage-owner",
                        "sessionId": session_id,
                    })),
                    acquired_lock,
                ));
            }
            if lc.deleting_by_identity.contains(ident) {
                return Err((
                    Error::new("session-busy", 409)
                        .with_details(json!({"sessionId": session_id})),
                    acquired_lock,
                ));
            }
        }
        let mut open = self
            .open_sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if open.contains_key(session_id) {
            return Err((
                Error::new("session-already-exists", 409)
                    .with_details(json!({"sessionId": session_id})),
                acquired_lock,
            ));
        }
        if let Some(lk) = acquired_lock {
            self.session_locks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(session_id.to_owned(), lk);
        }
        if let Some(ident) = journal_identity {
            lc.open_by_identity
                .insert(ident.clone(), session_id.to_owned());
            lc.identity_by_session.insert(session_id.to_owned(), ident);
        }
        open.insert(session_id.to_owned(), Arc::clone(session));
        registered.store(true, Ordering::SeqCst);
        Ok(())
    }

    /// Delete a quiescent session's journal, artifacts, and index files; waits for any in-flight
    /// `fork_session` source readers and runs cold inspection + disk cleanup on `spawn_blocking`.
    pub async fn delete_session(&self, session_id: &str) -> Result<()> {
        let paths = self.paths_for(session_id)?;

        // Wait for per-session exclusivity AND any active `fork_readers` on `session_id` (zero disk I/O under lock!).
        let (op_guard, opened, taken_lock, del_ident) = loop {
            let mut notified = pin!(self.lifecycle_notify.notified());
            notified.as_mut().enable();
            let acquired = {
                let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                if lc.closed {
                    return Err(Error::new("server-closed", 503));
                }
                if lc.closing.contains(session_id) {
                    return Err(self.transitioning_error(session_id));
                }
                if lc.exclusive_ops.contains(session_id)
                    || lc.fork_readers.get(session_id).copied().unwrap_or(0) > 0
                {
                    None
                } else {
                    let existing = {
                        let open = self
                            .open_sessions
                            .lock()
                            .unwrap_or_else(|e| e.into_inner());
                        open.get(session_id).cloned()
                    };
                    let (taken_lock, del_ident) = if let Some(ref sess) = existing {
                        if sess.is_closing() {
                            return Err(self.transitioning_error(session_id));
                        }
                        if let Err(err) = sess.reserve_for_deletion() {
                            if err.code == "session-closed" {
                                return Err(self.transitioning_error(session_id));
                            }
                            return Err(err);
                        }
                        self.open_sessions
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(session_id);
                        let lk = self
                            .session_locks
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .remove(session_id);
                        let ident = lc.identity_by_session.get(session_id).cloned();
                        if let Some(ref id) = ident {
                            lc.deleting_by_identity.insert(id.clone());
                        }
                        (lk, ident)
                    } else {
                        (None, None)
                    };
                    lc.active_ops += 1;
                    lc.exclusive_ops.insert(session_id.to_owned());
                    let guard = ServerOpGuard {
                        lifecycle: Arc::clone(&self.lifecycle),
                        notify: Arc::clone(&self.lifecycle_notify),
                        exclusive_session_id: Some(session_id.to_owned()),
                        counts_as_opening: false,
                    };
                    Some((guard, existing, taken_lock, del_ident))
                }
            };
            if let Some(tuple) = acquired {
                break tuple;
            }
            notified.await;
        };

        let del_ident_guard = del_ident.map(|identity| DeletingIdentityGuard {
            lifecycle: Arc::clone(&self.lifecycle),
            notify: Arc::clone(&self.lifecycle_notify),
            identity,
        });
        let mut held_lock = HeldSessionLockGuard::new(taken_lock);

        if let Some(sess) = opened {
            let _op_guard_keep = op_guard;
            let _del_ident_keep = del_ident_guard;
            sess.close().await;
            if self.storage.lock_scope == StorageLockScope::Session && !held_lock.is_some() {
                return Err(Error::new("storage-failed", 503));
            }
            let sessions_root = self.sessions_root.clone();
            let sid_owned = session_id.to_owned();
            let lock_for_bg = held_lock.take();
            return tokio::task::spawn_blocking(move || {
                let _op = _op_guard_keep;
                let _di = _del_ident_keep;
                let mut hlk = HeldSessionLockGuard::new(lock_for_bg);
                if !paths.journal_path.exists() {
                    return Err(Error::new("session-not-found", 404)
                        .with_details(json!({"sessionId": sid_owned})));
                }
                locked_cleanup_session_paths(&sessions_root, &paths, hlk.take(), true, false)?;
                Ok(())
            })
            .await
            .map_err(|_| Error::new("storage-failed", 503))?;
        }

        // Cold `delete_session`: run ALL disk checks, lock acquisition, warm read-only `is_point_ready()`,
        // and cleanup inside `spawn_blocking` owning `op_guard`.
        let lock_scope = self.storage.lock_scope;
        let sessions_root = self.sessions_root.clone();
        let lifecycle = Arc::clone(&self.lifecycle);
        let notify = Arc::clone(&self.lifecycle_notify);
        let sid_owned = session_id.to_owned();

        tokio::task::spawn_blocking(move || -> Result<()> {
            let _op = op_guard;
            let _di_existing = del_ident_guard;
            let mut hlk = held_lock;
            if !paths.journal_path.is_file() {
                return Err(Error::new("session-not-found", 404)
                    .with_details(json!({"sessionId": sid_owned})));
            }
            // APFS case-alias check & `deleting_by_identity` registration under brief lifecycle lock.
            let _del_ident_guard = if let Some(ident) = file_identity(&paths.journal_path) {
                let mut lc = lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                if lc
                    .open_by_identity
                    .get(&ident)
                    .is_some_and(|other| other != &sid_owned)
                {
                    return Err(Error::new("session-already-open", 409).with_details(json!({
                        "constraint": "storage-owner",
                        "sessionId": sid_owned,
                    })));
                }
                if lc.deleting_by_identity.contains(&ident) {
                    return Err(Error::new("session-busy", 409)
                        .with_details(json!({"sessionId": sid_owned})));
                }
                lc.deleting_by_identity.insert(ident.clone());
                Some(DeletingIdentityGuard {
                    lifecycle: Arc::clone(&lifecycle),
                    notify: Arc::clone(&notify),
                    identity: ident,
                })
            } else {
                None
            };

            if lock_scope == StorageLockScope::Session {
                hlk = HeldSessionLockGuard::new(Some(acquire_existing_session_lock_path(&paths)?));
            }
            verify_readonly_meta_from_path(&paths.journal_path, &sid_owned)?;
            let mut journal = Journal::open_with(
                &paths.journal_path,
                JournalOpenOptions {
                    session_id: Some(sid_owned.clone()),
                    response_artifacts_dir: Some(paths.artifacts_dir.clone()),
                    index_dir: Some(paths.index_dir.clone()),
                    read_only: true,
                    initial_data: None,
                    cancel_flag: None,
                },
            )?;
            let Some(meta) = journal.working_set().get(SESSION_META_KEY) else {
                journal.close();
                return Err(Error::new("corrupt-session", 503));
            };
            if meta["sessionId"].as_str() != Some(sid_owned.as_str()) {
                journal.close();
                return Err(Error::new("session-not-found", 404)
                    .with_details(json!({"sessionId": sid_owned})));
            }
            validate_session_schema_version(journal.working_set())?;
            let ready = journal.is_point_ready();
            journal.close();
            if !ready {
                return Err(Error::new("session-busy", 409)
                    .with_details(json!({"sessionId": sid_owned})));
            }
            if lock_scope == StorageLockScope::Session && !hlk.is_some() {
                return Err(Error::new("storage-failed", 503));
            }
            if !paths.journal_path.exists() {
                return Err(Error::new("session-not-found", 404)
                    .with_details(json!({"sessionId": sid_owned})));
            }
            locked_cleanup_session_paths(&sessions_root, &paths, hlk.take(), true, false)?;
            Ok(())
        })
        .await
        .map_err(|_| Error::new("storage-failed", 503))?
    }

    pub async fn close(&self) {
        let should_spawn = {
            let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
            if lc.closed {
                false
            } else {
                lc.closed = true;
                true
            }
        };
        if should_spawn {
            self.lifecycle_notify.notify_waiters();

            let lifecycle = Arc::clone(&self.lifecycle);
            let lifecycle_notify = Arc::clone(&self.lifecycle_notify);
            let open_sessions = Arc::clone(&self.open_sessions);
            let session_locks = Arc::clone(&self.session_locks);
            let volume_lock = Arc::clone(&self.lock);
            let skill_loader = self.skill_loader.clone();
            #[cfg(feature = "mcp")]
            let mcp_connections = Arc::clone(&self.mcp_connections);
            let close_done_tx = Arc::clone(&self.close_done_tx);

            // Spawn an independent background teardown task so cancelling/dropping the first
            // `close().await` future NEVER aborts teardown or broadcasts premature completion!
            tokio::spawn(async move {
                struct ServerCloseDoneGuard {
                    tx: Arc<watch::Sender<bool>>,
                }
                impl Drop for ServerCloseDoneGuard {
                    fn drop(&mut self) {
                        self.tx.send_replace(true);
                    }
                }
                let _done_guard = ServerCloseDoneGuard { tx: close_done_tx };

                // Close order: FIRST unbind `skill_loader`, stop its background watcher, and drain any
                // in-flight `reload()` (absorbing `503 server-closed`), THEN close sessions & release locks.
                if let Some(ref loader) = skill_loader {
                    loader.stop_and_drain_for_server_close().await;
                }

                loop {
                    let sessions: Vec<Arc<Session>> = open_sessions
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .drain()
                        .map(|(_, s)| s)
                        .collect();
                    for s in sessions {
                        s.close().await;
                    }

                    let mut notified = pin!(lifecycle_notify.notified());
                    notified.as_mut().enable();
                    let drained = {
                        let lc = lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                        let open_empty = open_sessions
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .is_empty();
                        lc.active_ops == 0
                            && !lc.surface_updating
                            && lc.opening_sessions == 0
                            && lc.closing.is_empty()
                            && lc.exclusive_ops.is_empty()
                            && lc.fork_readers.is_empty()
                            && lc.deleting_by_identity.is_empty()
                            && open_empty
                    };
                    if drained {
                        break;
                    }
                    notified.await;
                }

                let remaining_locks: Vec<VolumeLock> = session_locks
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .drain()
                    .map(|(_, lk)| lk)
                    .collect();
                for mut lk in remaining_locks {
                    lk.close();
                }
                #[cfg(feature = "mcp")]
                {
                    let conns: Vec<Arc<crate::runtime::tools::mcp::McpConnection>> = std::mem::take(
                        &mut *mcp_connections
                            .lock()
                            .unwrap_or_else(|e| e.into_inner()),
                    );
                    for conn in conns {
                        conn.close().await;
                    }
                }
                if let Some(mut lk) = volume_lock.lock().unwrap_or_else(|e| e.into_inner()).take() {
                    lk.close();
                }
            });
        }

        let mut rx = self.close_done_tx.subscribe();
        while !*rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    }
}

impl Drop for AgentServer {
    fn drop(&mut self) {
        if let Some(ref loader) = self.skill_loader {
            loader.detach_on_server_drop();
        }
        {
            let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
            lc.closed = true;
            lc.open_by_identity.clear();
            lc.identity_by_session.clear();
            lc.deleting_by_identity.clear();
            lc.fork_readers.clear();
        }
        self.open_sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        let remaining_locks: Vec<VolumeLock> = self
            .session_locks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
            .map(|(_, lk)| lk)
            .collect();
        for mut lk in remaining_locks {
            lk.close();
        }
        if let Some(mut lk) = self.lock.lock().unwrap_or_else(|e| e.into_inner()).take() {
            lk.close();
        }
        self.close_done_tx.send_replace(true);
    }
}
