//! Server lifecycle synchronization, RAII operation/lock guards, session hooks,
//! exclusive per-session lock acquisition, and session opening/registration helpers.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::json;
use tokio::sync::{Notify, watch};

use crate::errors::{Error, Result};
use crate::records::closure::point_ready;
use crate::records::conversation::{SESSION_META_KEY, validate_session_schema_version};
use crate::session::Session;
use crate::storage::{
    FileIdentity, Journal, JournalOpenOptions, SessionPaths, StorageLockScope, VolumeLock,
    cleanup_lock_file, file_identity, is_valid_session_id, locked_cleanup_session_paths,
    session_paths_of, verify_readonly_meta_from_path,
};
use crate::surface::skills::load_skill_snapshot;
use crate::util::ids::new_ref;

use super::agent_server::AgentServer;

pub(super) struct ServerLifecycle {
    pub(super) closed: bool,
    /// In-flight server lifecycle operations (`create_session`, `open_session`, `delete_session`, `fork_session`, `update_surface`).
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

/// RAII tracker for an in-flight `delete_session` journal `FileIdentity`.
pub(super) struct DeletingIdentityGuard<'a> {
    pub(super) lifecycle: &'a Mutex<ServerLifecycle>,
    pub(super) notify: &'a Notify,
    pub(super) identity: FileIdentity,
}

impl Drop for DeletingIdentityGuard<'_> {
    fn drop(&mut self) {
        self.lifecycle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .deleting_by_identity
            .remove(&self.identity);
        self.notify.notify_waiters();
    }
}

/// RAII tracker for an in-flight server lifecycle operation and optional per-session exclusivity.
pub(super) struct ServerOpGuard<'a> {
    pub(super) lifecycle: &'a Mutex<ServerLifecycle>,
    pub(super) notify: &'a Notify,
    pub(super) exclusive_session_id: Option<String>,
    pub(super) counts_as_opening: bool,
}

impl Drop for ServerOpGuard<'_> {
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

/// RAII owner of a per-session `VolumeLock` transferred out of `session_locks` (or newly acquired).
/// Guarantees `VolumeLock::close()` executes even if an async operation (e.g. `delete_session`)
/// is cancelled/dropped mid-await, preventing `session_locks` / global `OWNERS` leaks.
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


impl AgentServer {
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

    /// Construct `(registered, on_closing, on_close)` callbacks for a freshly built `Session`.
    /// Callbacks are strict no-ops until `register_opened_session` flips `registered` to `true`,
    /// guaranteeing unregistered rollback closes can NEVER evict a winner's `open_sessions`,
    /// release a winner's lock, or mutate `lifecycle.closing`.
    ///
    /// Lock order strictly follows `lifecycle -> open_sessions -> session_locks`.
    pub(super) fn make_session_hooks(
        &self,
    ) -> (
        Arc<AtomicBool>,
        Arc<dyn Fn(&str) + Send + Sync>,
        Arc<dyn Fn(&str) + Send + Sync>,
    ) {
        let registered = Arc::new(AtomicBool::new(false));
        let reg_closing = Arc::clone(&registered);
        let open_weak_closing = Arc::downgrade(&self.open_sessions);
        let lc_closing = Arc::clone(&self.lifecycle);
        let on_closing = Arc::new(move |closing_id: &str| {
            if !reg_closing.load(Ordering::SeqCst) {
                return;
            }
            // Record `closing` BEFORE removing from `open_sessions` under the same `lifecycle` lock
            // so concurrent `delete_session` / `open_session` can never slip into the unopened branch!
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
        let open_weak_close = Arc::downgrade(&self.open_sessions);
        let locks_ref = Arc::clone(&self.session_locks);
        let lc_close = Arc::clone(&self.lifecycle);
        let notify_close = Arc::clone(&self.lifecycle_notify);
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
                // If `delete_session` already transferred lock ownership out of `session_locks`,
                // `remove` returns `None` and `delete_session` retains exclusive lock ownership.
                locks_ref
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(closed_id)
            };
            // Release OS lock & global `OWNERS` BEFORE clearing `lc.closing`, `open_by_identity`, and waking waiters.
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

    pub(super) fn acquire_existing_session_lock(&self, paths: &SessionPaths) -> Result<VolumeLock> {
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

    pub(super) fn acquire_new_session_lock(&self, paths: &SessionPaths) -> Result<(VolumeLock, bool)> {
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

    pub(super) fn open_journal_and_build_session(
        &self,
        session_id: &str,
        paths: &SessionPaths,
    ) -> Result<(Arc<Session>, Arc<AtomicBool>)> {
        let journal = Journal::open_with(
            &paths.journal_path,
            JournalOpenOptions {
                session_id: Some(session_id.to_owned()),
                response_artifacts_dir: Some(paths.artifacts_dir.clone()),
                index_dir: Some(paths.index_dir.clone()),
                read_only: false,
                initial_data: None,
            },
        )?;
        let Some(meta) = journal.records().get(SESSION_META_KEY) else {
            drop(journal);
            return Err(Error::new("corrupt-session", 503));
        };
        if meta["sessionId"].as_str() != Some(session_id) {
            // Drop without `journal.close()` so we NEVER overwrite the canonical session's
            // derived index manifest with a case-alias `sessionId`.
            drop(journal);
            return Err(Error::new("session-not-found", 404)
                .with_details(json!({"sessionId": session_id})));
        }
        // Strictly check `session:meta.schemaVersion == 6` BEFORE parsing any `conversation:*` record!
        if let Err(err) = validate_session_schema_version(journal.records()) {
            drop(journal);
            return Err(err);
        }
        let skill_snapshot = load_skill_snapshot(&paths.skills_path, &self.data_dir)?;
        let (registered, on_closing, on_close) = self.make_session_hooks();
        let session = Session::new(
            session_id.to_owned(),
            journal,
            self.data_dir.clone(),
            paths.artifacts_dir.clone(),
            paths.skills_path.clone(),
            skill_snapshot,
            Arc::clone(&self.surface),
            Arc::clone(&self.in_flight_tools),
            Arc::clone(&self.resolve_credential),
            self.resolve_spawn.clone(),
            self.protocol.clone(),
            self.on_interaction.clone(),
            Some(on_closing),
            Some(on_close),
        );
        Ok((session, registered))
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


    /// Delete a quiescent session's journal, artifacts, and index files; reject busy live OR cold sessions with 409 session-busy (P1-1, R2-P2-5).
    pub async fn delete_session(&self, session_id: &str) -> Result<()> {
        let paths = self.paths_for(session_id)?;

        // Atomically acquire per-session exclusivity, inspect `open_sessions`, reserve an open
        // session for deletion, record `deleting_by_identity`, and transfer `session_locks[session_id]`
        // into `HeldSessionLockGuard` under `lifecycle`.
        // Lock order: `lifecycle -> open_sessions -> session_locks -> Session.state`.
        // Separate declarations enforce drop order on future cancellation:
        // `sess.close()` -> `held_lock` (closes VolumeLock) -> `_del_ident_guard` -> `_op_guard`.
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
                if lc.exclusive_ops.contains(session_id) {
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
                        // Atomically verify quiescent & close journal BEFORE transferring lock
                        // ownership, eliminating any window where a failed `409 session-busy`
                        // temporarily removes `session_locks[session_id]` from a concurrent `sess.close()`.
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
                        let ident = lc
                            .identity_by_session
                            .get(session_id)
                            .cloned()
                            .or_else(|| file_identity(&paths.journal_path));
                        if let Some(ref id) = ident {
                            lc.deleting_by_identity.insert(id.clone());
                        }
                        (lk, ident)
                    } else {
                        // Case-insensitive filesystem alias guard: NEVER delete an underlying
                        // journal file owned by another open or deleting session.
                        let ident = if paths.journal_path.is_file() {
                            if let Some(id) = file_identity(&paths.journal_path) {
                                if lc
                                    .open_by_identity
                                    .get(&id)
                                    .is_some_and(|other| other != session_id)
                                {
                                    return Err(Error::new("session-already-open", 409)
                                        .with_details(json!({
                                            "constraint": "storage-owner",
                                            "sessionId": session_id,
                                        })));
                                }
                                if lc.deleting_by_identity.contains(&id) {
                                    return Err(Error::new("session-busy", 409)
                                        .with_details(json!({"sessionId": session_id})));
                                }
                                lc.deleting_by_identity.insert(id.clone());
                                Some(id)
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        (None, ident)
                    };
                    lc.active_ops += 1;
                    lc.exclusive_ops.insert(session_id.to_owned());
                    let guard = ServerOpGuard {
                        lifecycle: &self.lifecycle,
                        notify: &self.lifecycle_notify,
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
        let _op_guard = op_guard;
        let _del_ident_guard = del_ident.map(|identity| DeletingIdentityGuard {
            lifecycle: &self.lifecycle,
            notify: &self.lifecycle_notify,
            identity,
        });
        let mut held_lock = HeldSessionLockGuard::new(taken_lock);

        if let Some(sess) = opened {
            // `held_lock` is already owned by this `delete_session` call; `on_close` will see
            // `session_locks.remove(session_id) == None`. If this future is cancelled mid-await,
            // `CloseFinalizeGuard::drop` -> `HeldSessionLockGuard::drop` -> `DeletingIdentityGuard::drop`
            // -> `ServerOpGuard::drop` guarantees zero lock leak and zero unlocked disk deletion!
            sess.close().await;
            if self.storage.lock_scope == StorageLockScope::Session && !held_lock.is_some() {
                return Err(Error::new("storage-failed", 503));
            }
        } else {
            if !paths.journal_path.is_file() {
                return Err(Error::new("session-not-found", 404)
                    .with_details(json!({"sessionId": session_id})));
            }
            if self.storage.lock_scope == StorageLockScope::Session {
                held_lock = HeldSessionLockGuard::new(Some(
                    self.acquire_existing_session_lock(&paths)?,
                ));
            }
            verify_readonly_meta_from_path(&paths.journal_path, session_id)?;
            let journal = Journal::open_with(
                &paths.journal_path,
                JournalOpenOptions {
                    session_id: Some(session_id.to_owned()),
                    response_artifacts_dir: Some(paths.artifacts_dir.clone()),
                    index_dir: Some(paths.index_dir.clone()),
                    read_only: true,
                    initial_data: None,
                },
            )?;
            let Some(meta) = journal.records().get(SESSION_META_KEY) else {
                return Err(Error::new("corrupt-session", 503));
            };
            if meta["sessionId"].as_str() != Some(session_id) {
                return Err(Error::new("session-not-found", 404)
                    .with_details(json!({"sessionId": session_id})));
            }
            validate_session_schema_version(journal.records())?;
            let ready = point_ready(journal.records());
            if !ready {
                return Err(Error::new("session-busy", 409)
                    .with_details(json!({"sessionId": session_id})));
            }
        }

        // Never physically remove disk files without holding the session lock in `Session` scope.
        if self.storage.lock_scope == StorageLockScope::Session && !held_lock.is_some() {
            return Err(Error::new("storage-failed", 503));
        }
        if !paths.journal_path.exists() {
            return Err(Error::new("session-not-found", 404)
                .with_details(json!({"sessionId": session_id})));
        }
        locked_cleanup_session_paths(&self.sessions_root, &paths, held_lock.take(), true);
        Ok(())
    }



    pub async fn close(&self) {
        let already_closed = {
            let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
            if lc.closed {
                true
            } else {
                lc.closed = true;
                false
            }
        };
        if already_closed {
            let mut rx = self.close_done_tx.subscribe();
            while !*rx.borrow_and_update() {
                if rx.changed().await.is_err() {
                    break;
                }
            }
            return;
        }
        // Wake any lifecycle waiters parked on `exclusive_ops` so they immediately observe `lc.closed`.
        self.lifecycle_notify.notify_waiters();

        struct ServerCloseDoneGuard<'a> {
            tx: &'a watch::Sender<bool>,
        }
        impl Drop for ServerCloseDoneGuard<'_> {
            fn drop(&mut self) {
                self.tx.send_replace(true);
            }
        }
        let _done_guard = ServerCloseDoneGuard {
            tx: &self.close_done_tx,
        };

        // Drain all open sessions and wait for every in-flight `create_session` / `open_session` /
        // `delete_session` / `fork_session` and concurrent `Session::close()` to finish completely
        // BEFORE releasing MCP connections and `volume_lock`!
        loop {
            let sessions: Vec<Arc<Session>> = self
                .open_sessions
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .drain()
                .map(|(_, s)| s)
                .collect();
            for s in sessions {
                s.close().await;
            }

            let mut notified = pin!(self.lifecycle_notify.notified());
            notified.as_mut().enable();
            let drained = {
                let lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                let open_empty = self
                    .open_sessions
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .is_empty();
                lc.active_ops == 0
                    && !lc.surface_updating
                    && lc.opening_sessions == 0
                    && lc.closing.is_empty()
                    && lc.exclusive_ops.is_empty()
                    && lc.deleting_by_identity.is_empty()
                    && open_empty
            };
            if drained {
                break;
            }
            notified.await;
        }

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
        #[cfg(feature = "mcp")]
        {
            let conns: Vec<Arc<crate::runtime::tools::mcp::McpConnection>> = std::mem::take(
                &mut *self
                    .mcp_connections
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()),
            );
            for conn in conns {
                conn.close().await;
            }
        }
        if let Some(mut lk) = self.lock.lock().unwrap_or_else(|e| e.into_inner()).take() {
            lk.close();
        }
    }
}

impl Drop for AgentServer {
    fn drop(&mut self) {
        {
            let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
            lc.closed = true;
            lc.open_by_identity.clear();
            lc.identity_by_session.clear();
            lc.deleting_by_identity.clear();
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

