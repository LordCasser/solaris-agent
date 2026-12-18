//! 数据卷/会话排他所有权锁:支持整卷独占 (`volume`) 与按会话独占 (`session`) 双粒度。

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::path::Path;
use std::sync::{Mutex, OnceLock};

use serde_json::json;

use crate::errors::{Error, Result};

/// Default volume or per-session exclusive ownership lock filename.
pub const DEFAULT_LOCK_FILE: &str = ".lock";

const MAX_LOCK_RETRIES: usize = 8;

/// Process-global canonical lock owners held by this process (`<canonical_dir>\0<lock_file>`).
/// Ensures same-process re-acquisition and symlink aliases collide uniformly on all platforms.
static OWNERS: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

fn owners() -> &'static Mutex<HashSet<String>> {
    OWNERS.get_or_init(|| Mutex::new(HashSet::new()))
}

fn already_open(session_id: Option<&str>) -> Error {
    match session_id {
        Some(sid) => Error::new("session-already-open", 409)
            .with_details(json!({"constraint": "storage-owner", "sessionId": sid})),
        None => Error::new("volume-already-open", 409)
            .with_details(json!({"constraint": "storage-owner"})),
    }
}

/// Best-effort cleanup of a released lock file after session deletion or failed creation.
/// ONLY invoked on non-Unix platforms (Windows fallback where OS mandatory locks prevent
/// atomic directory/lock staging rename while locked); on POSIX, NEVER unlink an active
/// lock path after releasing the lock!
#[cfg_attr(unix, allow(dead_code))]
pub(crate) fn cleanup_lock_file(lock_path: &Path) {
    #[cfg(not(unix))]
    {
        let _ = fs::remove_file(lock_path);
    }
    #[cfg(unix)]
    {
        let _ = lock_path;
    }
}

/// 覆盖服务或单会话生命周期的独占锁。
///
/// 用 `std::fs::File::try_lock`（Rust 1.89+ 稳定；`OpenOptions` 在 Unix 恒带 `O_CLOEXEC`，
/// Windows 句柄默认不可继承）搭配进程内规范化真实路径集合 `OWNERS`，并在 Unix 上加锁后
/// 严格核对打开句柄与当前路径的 `(dev, ino)` 防止过期 inode 脑裂；释锁时先显式调用
/// `File::unlock`（`flock(LOCK_UN)` / `UnlockFileEx`）再关闭句柄，避免同进程并发
/// `fork()..execve()` 子进程在 `O_CLOEXEC` 生效前短暂共享同一打开文件描述（`f_count > 1`）
/// 导致内核锁残留：所有权由打开的文件描述与进程内登记共同界定——显式 [`close`](Self::close)、
/// 持有方被 drop 或进程异常退出（含 `SIGKILL`）均自动释放。
/// 锁只约束同一操作系统内的协作进程，不构成跨主机或分布式锁承诺。
pub struct VolumeLock {
    /// 文件描述关闭即释放；`None` 表示所有权已显式释放。
    handle: Option<File>,
    owner_key: String,
}

impl VolumeLock {
    /// 以指定锁文件名及可选 `session_id` 取得数据卷或单会话非阻塞独占所有权。
    ///
    /// - `create_dir == false` 用于打开/删除/分叉既有会话：若目标目录已被并发删除（`NotFound`），
    ///   直接返回 `404 session-not-found`（`session_id.is_some()`），绝不复活空目录。
    /// - POSIX 上加锁后校验 `handle.metadata()` 与 `fs::metadata(&lock_path)` 的 `(dev, ino)` 一致，
    ///   若不一致则立刻放弃过期句柄（绝不删除 `lock_path`）并在有界循环内重试，杜绝 flock 脑裂。
    /// - `session_id == None`：冲突返回 `409 volume-already-open` (`details: {"constraint": "storage-owner"}`)。
    /// - `session_id == Some(sid)`：冲突返回 `409 session-already-open` (`details: {"constraint": "storage-owner", "sessionId": sid}`)。
    pub fn acquire_with(
        directory: &Path,
        lock_file: &str,
        session_id: Option<&str>,
        create_dir: bool,
    ) -> Result<Self> {
        for _ in 0..MAX_LOCK_RETRIES {
            if create_dir {
                fs::create_dir_all(directory).map_err(|_| storage_failed())?;
            }
            let canonical_dir = match fs::canonicalize(directory) {
                Ok(dir) => dir,
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    if create_dir {
                        // Concurrent deletion moved the directory right after `create_dir_all`; retry and recreate.
                        continue;
                    }
                    if let Some(sid) = session_id {
                        return Err(Error::new("session-not-found", 404)
                            .with_details(json!({"sessionId": sid})));
                    }
                    return Err(storage_failed());
                }
                Err(_) => return Err(storage_failed()),
            };
            let owner_key = format!("{}\0{lock_file}", canonical_dir.display());
            let lock_path = canonical_dir.join(lock_file);

            {
                let mut guard = owners().lock().unwrap_or_else(|e| e.into_inner());
                if !guard.insert(owner_key.clone()) {
                    return Err(already_open(session_id));
                }
            }

            let handle = match OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .open(&lock_path)
            {
                Ok(h) => h,
                Err(err) => {
                    owners()
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&owner_key);
                    if err.kind() == io::ErrorKind::NotFound {
                        if create_dir {
                            // Concurrent deletion moved the directory between `canonicalize` and `open`; retry.
                            continue;
                        }
                        if let Some(sid) = session_id {
                            return Err(Error::new("session-not-found", 404)
                                .with_details(json!({"sessionId": sid})));
                        }
                    }
                    return Err(storage_failed());
                }
            };

            match handle.try_lock() {
                Ok(()) => {
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::MetadataExt;
                        let same_inode = match (handle.metadata(), fs::metadata(&lock_path)) {
                            (Ok(fd_meta), Ok(path_meta)) => {
                                fd_meta.dev() == path_meta.dev()
                                    && fd_meta.ino() == path_meta.ino()
                            }
                            _ => false,
                        };
                        if !same_inode {
                            // Stale inode (concurrently renamed/unlinked): explicitly unlock the
                            // open file description BEFORE dropping `handle` so any sibling
                            // `fork()..execve()` child sharing `struct file` never retains flock,
                            // drop WITHOUT deleting `lock_path`, remove owner_key, and retry.
                            let _ = handle.unlock();
                            drop(handle);
                            owners()
                                .lock()
                                .unwrap_or_else(|e| e.into_inner())
                                .remove(&owner_key);
                            if !create_dir && !directory.exists() {
                                if let Some(sid) = session_id {
                                    return Err(Error::new("session-not-found", 404)
                                        .with_details(json!({"sessionId": sid})));
                                }
                                return Err(storage_failed());
                            }
                            continue;
                        }
                    }
                    return Ok(Self {
                        handle: Some(handle),
                        owner_key,
                    });
                }
                Err(TryLockError::WouldBlock) => {
                    drop(handle);
                    owners()
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&owner_key);
                    return Err(already_open(session_id));
                }
                Err(TryLockError::Error(_)) => {
                    drop(handle);
                    owners()
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remove(&owner_key);
                    return Err(storage_failed());
                }
            }
        }
        Err(storage_failed())
    }

    /// 显式解除 OS 文件锁（`flock(LOCK_UN)` / `UnlockFileEx`）后关闭句柄并移出 `OWNERS`；
    /// 常规关闭保留锁文件本身。
    pub fn close(&mut self) {
        if let Some(handle) = self.handle.take() {
            let _ = handle.unlock();
            drop(handle);
            owners()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(&self.owner_key);
        }
    }
}

impl Drop for VolumeLock {
    fn drop(&mut self) {
        self.close();
    }
}

/// 锁文件的读写失败：不是所有权冲突，也不是可修复的卷内容问题。
fn storage_failed() -> Error {
    Error::new("storage-failed", 503)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn acquire_with_create_dir_retries_when_directory_is_concurrently_removed() {
        let base = tempfile::tempdir().unwrap();
        let target = base.path().join("S_RETRY");
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);
        let target_bg = target.clone();

        // Concurrently remove/rename the directory while acquiring with `create_dir = true`.
        let deleter = std::thread::spawn(move || {
            let mut n = 0usize;
            while !stop_bg.load(Ordering::Relaxed) && n < 200 {
                let staging = target_bg.with_file_name(format!(".gone-{n}"));
                if fs::rename(&target_bg, &staging).is_ok() {
                    let _ = fs::remove_dir_all(&staging);
                }
                std::thread::yield_now();
                n += 1;
            }
        });

        // Repeatedly acquire & release while directory is being deleted out from under it:
        // must succeed via bounded retry (or wait until deleter settles) without panicking.
        let mut acquired_count = 0usize;
        for _ in 0..20 {
            if let Ok(mut lk) = VolumeLock::acquire_with(&target, ".lock", Some("S_RETRY"), true) {
                acquired_count += 1;
                lk.close();
            }
        }
        stop.store(true, Ordering::Relaxed);
        deleter.join().unwrap();

        // After churn stops, acquisition MUST succeed cleanly with zero leaked OWNERS entry.
        let mut final_lk =
            VolumeLock::acquire_with(&target, ".lock", Some("S_RETRY"), true).unwrap();
        final_lk.close();
        assert!(acquired_count > 0);
    }

    #[test]
    fn acquire_with_no_create_dir_returns_404_without_resurrecting_directory() {
        let base = tempfile::tempdir().unwrap();
        let missing = base.path().join("NEVER_EXISTS");
        let err = VolumeLock::acquire_with(&missing, ".lock", Some("NEVER_EXISTS"), false)
            .err()
            .unwrap();
        assert_eq!(err.code, "session-not-found");
        assert_eq!(err.status, 404);
        assert!(!missing.exists());
    }

    #[test]
    fn close_explicitly_unlocks_even_while_duplicated_fd_simulates_concurrent_fork_pre_exec() {
        let base = tempfile::tempdir().unwrap();
        let mut lk = VolumeLock::acquire_with(base.path(), ".lock", None, true).unwrap();
        // `try_clone()` duplicates the descriptor pointing to the exact same kernel open file
        // description (`f_count == 2`), deterministically reproducing a sibling thread's child
        // process between `fork()` and `execve()` (`O_CLOEXEC` teardown).
        let pre_exec_dup = lk.handle.as_ref().unwrap().try_clone().unwrap();
        lk.close();

        // While `pre_exec_dup` is STILL open, explicit `handle.unlock()` MUST have released the
        // OS lock so immediate re-acquisition succeeds instead of failing with 409.
        let mut lk2 = VolumeLock::acquire_with(base.path(), ".lock", None, true)
            .expect("VolumeLock::close MUST explicitly unlock OS lock before closing fd");
        lk2.close();
        drop(pre_exec_dup);
    }
}
