//! Declarative storage layout, neutral lock naming, configuration validation, and explicit per-session paths.

use std::fs;
use std::path::{Path, PathBuf};

use serde_json::json;

use crate::errors::{Error, Result};

/// Default neutral lock filename (replaces branded `.solaris-agent.lock` in v0.7.0).
pub const DEFAULT_LOCK_FILE: &str = ".lock";
/// Default sessions subdirectory relative to `data_dir`.
pub const DEFAULT_SESSIONS_DIR: &str = "sessions";
/// Default main journal filename inside each session directory for [`StorageLayout::PerSessionDir`].
pub const DEFAULT_JOURNAL_FILE: &str = "journal.jsonl";

const RESERVED_PER_SESSION_NAMES: &[&str] = &["artifacts", "index", "skills.json"];
const RESERVED_FLAT_LOCK_SUFFIXES: &[&str] = &[".jsonl", ".artifacts", ".index", ".skills.json"];
const WINDOWS_ILLEGAL_CHARS: &[char] = &['<', '>', ':', '"', '|', '?', '*'];

/// Exclusive ownership lock granularity for writable session storage.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum StorageLockScope {
    /// Hold one exclusive lock over `data_dir` for the entire `AgentServer` lifetime (default).
    #[default]
    Volume,
    /// Hold one exclusive lock per open `Session`, enabling multi-process concurrency on distinct sessions.
    Session,
}

/// On-disk session directory layout under `sessions_root`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum StorageLayout {
    /// Cohesive `<sessions_root>/<session_id>/{<journal_file>, artifacts/, index/, <lock_file>?}` (v0.7.0 default).
    #[default]
    PerSessionDir,
    /// Legacy flat `<sessions_root>/{<session_id>.jsonl, <session_id>.artifacts/, <session_id>.index/, <session_id><lock_file>?}`.
    Flat,
}

impl StorageLayout {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            StorageLayout::PerSessionDir => "per-session-dir",
            StorageLayout::Flat => "flat",
        }
    }
}

/// Declarative storage configuration for [`crate::AgentServerOptions`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageOptions {
    /// Exclusive lock granularity (`Volume` or `Session`).
    pub lock_scope: StorageLockScope,
    /// Single-segment lock filename (defaults to neutral `".lock"`).
    pub lock_file: String,
    /// On-disk session layout (`PerSessionDir` or `Flat`).
    pub layout: StorageLayout,
    /// Relative subdirectory under `data_dir` (`"sessions"` by default; `""` places sessions directly in `data_dir`).
    pub sessions_dir: String,
    /// Main journal filename in `PerSessionDir` layout (`"journal.jsonl"` by default).
    pub journal_file: String,
}

impl Default for StorageOptions {
    fn default() -> Self {
        Self {
            lock_scope: StorageLockScope::Volume,
            lock_file: DEFAULT_LOCK_FILE.to_owned(),
            layout: StorageLayout::PerSessionDir,
            sessions_dir: DEFAULT_SESSIONS_DIR.to_owned(),
            journal_file: DEFAULT_JOURNAL_FILE.to_owned(),
        }
    }
}

impl StorageOptions {
    /// Construct default v0.7.0 storage options (`Volume`, `".lock"`, `PerSessionDir`, `"sessions"`, `"journal.jsonl"`).
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_lock_scope(mut self, lock_scope: StorageLockScope) -> Self {
        self.lock_scope = lock_scope;
        self
    }

    pub fn with_lock_file(mut self, lock_file: impl Into<String>) -> Self {
        self.lock_file = lock_file.into();
        self
    }

    pub fn with_layout(mut self, layout: StorageLayout) -> Self {
        self.layout = layout;
        self
    }

    pub fn with_sessions_dir(mut self, sessions_dir: impl Into<String>) -> Self {
        self.sessions_dir = sessions_dir.into();
        self
    }

    pub fn with_journal_file(mut self, journal_file: impl Into<String>) -> Self {
        self.journal_file = journal_file.into();
        self
    }
}

/// Resolved concrete on-disk paths for a single session under a [`StorageOptions`] configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SessionPaths {
    pub session_id: String,
    pub layout: StorageLayout,
    pub session_dir: Option<PathBuf>,
    pub journal_path: PathBuf,
    pub artifacts_dir: PathBuf,
    pub response_artifacts_dir: PathBuf,
    pub index_dir: PathBuf,
    pub skills_path: PathBuf,
    pub lock_dir: PathBuf,
    pub lock_file: String,
    pub lock_path: PathBuf,
}

/// Canonical `SESSION_ID_SHAPE` validator (`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`).
/// Single source of truth shared between layout validation and `AgentServer`.
pub(crate) fn is_valid_session_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'_' | b'.' | b'-'))
}

fn has_control_chars(value: &str) -> bool {
    value.chars().any(|c| {
        let code = c as u32;
        code < 0x20 || code == 0x7f || (0x80..=0x9f).contains(&code)
    })
}

fn is_windows_reserved_name(segment: &str) -> bool {
    let cleaned = segment.trim_end().trim_end_matches('.');
    let stem = cleaned.split('.').next().unwrap_or(cleaned).trim_end();
    matches!(
        stem.to_ascii_uppercase().as_str(),
        "CON"
            | "PRN"
            | "AUX"
            | "NUL"
            | "COM1"
            | "COM2"
            | "COM3"
            | "COM4"
            | "COM5"
            | "COM6"
            | "COM7"
            | "COM8"
            | "COM9"
            | "LPT1"
            | "LPT2"
            | "LPT3"
            | "LPT4"
            | "LPT5"
            | "LPT6"
            | "LPT7"
            | "LPT8"
            | "LPT9"
    )
}

fn invalid_config(field: &str, reason: Option<&str>) -> Error {
    let details = match reason {
        Some(r) => json!({"field": field, "reason": r}),
        None => json!({"field": field}),
    };
    Error::new("invalid-server-config", 400).with_details(details)
}

fn validate_path_segment(segment: &str, field: &str) -> Result<()> {
    if segment.is_empty() || segment.trim().is_empty() || segment != segment.trim() {
        return Err(invalid_config(field, None));
    }
    if segment == "." || segment == ".." || segment.ends_with('.') {
        return Err(invalid_config(field, None));
    }
    if segment.contains('/')
        || segment.contains('\\')
        || segment.contains('\0')
        || segment.chars().any(|c| WINDOWS_ILLEGAL_CHARS.contains(&c))
        || has_control_chars(segment)
    {
        return Err(invalid_config(field, None));
    }
    if is_windows_reserved_name(segment) {
        return Err(invalid_config(field, Some("reserved-device-name")));
    }
    Ok(())
}

fn validate_single_filename(value: &str, field: &str) -> Result<()> {
    if value.is_empty() || value.len() > 128 {
        return Err(invalid_config(field, None));
    }
    validate_path_segment(value, field)
}

fn validate_relative_subdir(value: &str, field: &str) -> Result<()> {
    if value.len() > 256 {
        return Err(invalid_config(field, None));
    }
    if value.is_empty() {
        return Ok(());
    }
    if value.starts_with('/')
        || value.ends_with('/')
        || value.contains('\\')
        || value.contains('\0')
        || value.chars().any(|c| WINDOWS_ILLEGAL_CHARS.contains(&c))
        || has_control_chars(value)
    {
        return Err(invalid_config(field, None));
    }
    for segment in value.split('/') {
        validate_path_segment(segment, field)?;
    }
    Ok(())
}

/// Strictly validate [`StorageOptions`] before creating any directory or acquiring any lock.
pub(crate) fn validate_storage_options(opts: &StorageOptions) -> Result<()> {
    validate_single_filename(&opts.lock_file, "storage.lockFile")?;
    validate_relative_subdir(&opts.sessions_dir, "storage.sessionsDir")?;
    validate_single_filename(&opts.journal_file, "storage.journalFile")?;

    let lock_lower = opts.lock_file.to_ascii_lowercase();
    let journal_lower = opts.journal_file.to_ascii_lowercase();

    if !opts.journal_file.ends_with(".jsonl")
        || opts.journal_file.len() <= ".jsonl".len()
        || opts.journal_file.starts_with('.')
    {
        return Err(invalid_config("storage.journalFile", None));
    }
    if opts.layout == StorageLayout::Flat && opts.journal_file != DEFAULT_JOURNAL_FILE {
        return Err(invalid_config(
            "storage.journalFile",
            Some("journalFile-unsupported-in-flat-layout"),
        ));
    }

    match opts.layout {
        StorageLayout::PerSessionDir => {
            if RESERVED_PER_SESSION_NAMES.contains(&journal_lower.as_str()) {
                return Err(invalid_config("storage.journalFile", Some("reserved-name")));
            }
            if opts.lock_scope == StorageLockScope::Session
                && (RESERVED_PER_SESSION_NAMES.contains(&lock_lower.as_str())
                    || lock_lower == journal_lower)
            {
                return Err(invalid_config("storage.lockFile", Some("reserved-name")));
            }
        }
        StorageLayout::Flat => {
            let flat_suffix_lower = if lock_lower.starts_with('.') {
                lock_lower.clone()
            } else {
                format!(".{lock_lower}")
            };
            if opts.lock_scope == StorageLockScope::Session
                && RESERVED_FLAT_LOCK_SUFFIXES
                    .iter()
                    .any(|suffix| flat_suffix_lower.ends_with(suffix))
            {
                return Err(invalid_config("storage.lockFile", Some("reserved-name")));
            }
        }
    }

    if opts.lock_scope == StorageLockScope::Volume {
        if !opts.sessions_dir.is_empty() {
            let first_segment_lower = opts
                .sessions_dir
                .split('/')
                .next()
                .unwrap_or_default()
                .to_ascii_lowercase();
            let conflicts_sidecar = ["-journal", "-wal", "-shm"]
                .iter()
                .any(|suffix| format!("{lock_lower}{suffix}") == first_segment_lower);
            if lock_lower == first_segment_lower || conflicts_sidecar {
                return Err(invalid_config(
                    "storage.lockFile",
                    Some("conflicts-with-sessionsDir"),
                ));
            }
        } else {
            // When sessionsDir is empty, volume lock sits directly beside session entries:
            // reject names matching `SESSION_ID_SHAPE` (preventing sessionId collision) as well as
            // reserved names and session artifact suffixes; names outside SESSION_ID_SHAPE (e.g.
            // `.lock`, `.grow.lock`, `app@host.lock`) are permitted.
            if is_valid_session_id(&opts.lock_file)
                || RESERVED_PER_SESSION_NAMES.contains(&lock_lower.as_str())
                || RESERVED_FLAT_LOCK_SUFFIXES
                    .iter()
                    .any(|suffix| lock_lower.ends_with(suffix))
            {
                return Err(invalid_config(
                    "storage.lockFile",
                    Some("conflicts-with-sessions"),
                ));
            }
        }
    }

    Ok(())
}

/// Root directory where sessions are stored under `data_dir`.
pub(crate) fn sessions_root_of(data_dir: &Path, storage: &StorageOptions) -> PathBuf {
    if storage.sessions_dir.is_empty() {
        return data_dir.to_path_buf();
    }
    let mut path = data_dir.to_path_buf();
    for segment in storage.sessions_dir.split('/') {
        path.push(segment);
    }
    path
}

/// Compute all concrete on-disk paths for one session under the configured layout.
pub(crate) fn session_paths_of(
    data_dir: &Path,
    storage: &StorageOptions,
    session_id: &str,
) -> SessionPaths {
    let root = sessions_root_of(data_dir, storage);
    match storage.layout {
        StorageLayout::PerSessionDir => {
            let session_dir = root.join(session_id);
            let artifacts_dir = session_dir.join("artifacts");
            let lock_path = session_dir.join(&storage.lock_file);
            SessionPaths {
                session_id: session_id.to_owned(),
                layout: StorageLayout::PerSessionDir,
                journal_path: session_dir.join(&storage.journal_file),
                response_artifacts_dir: artifacts_dir.clone(),
                artifacts_dir,
                index_dir: session_dir.join("index"),
                skills_path: session_dir.join("skills.json"),
                lock_dir: session_dir.clone(),
                lock_file: storage.lock_file.clone(),
                lock_path,
                session_dir: Some(session_dir),
            }
        }
        StorageLayout::Flat => {
            let flat_lock_file = if storage.lock_file.starts_with('.') {
                format!("{session_id}{}", storage.lock_file)
            } else {
                format!("{session_id}.{}", storage.lock_file)
            };
            let artifacts_dir = root.join(format!("{session_id}.artifacts"));
            let lock_path = root.join(&flat_lock_file);
            SessionPaths {
                session_id: session_id.to_owned(),
                layout: StorageLayout::Flat,
                session_dir: None,
                journal_path: root.join(format!("{session_id}.jsonl")),
                response_artifacts_dir: artifacts_dir.clone(),
                artifacts_dir,
                index_dir: root.join(format!("{session_id}.index")),
                skills_path: root.join(format!("{session_id}.skills.json")),
                lock_dir: root,
                lock_file: flat_lock_file,
                lock_path,
            }
        }
    }
}

/// Enumerate stored session IDs matching `is_valid_id` in ascending lexicographical order.
pub(crate) fn list_stored_session_ids(
    data_dir: &Path,
    storage: &StorageOptions,
    is_valid_id: impl Fn(&str) -> bool,
) -> Vec<String> {
    let root = sessions_root_of(data_dir, storage);
    let Ok(entries) = fs::read_dir(&root) else {
        return Vec::new();
    };
    let mut ids = Vec::new();
    match storage.layout {
        StorageLayout::PerSessionDir => {
            for entry in entries.flatten() {
                let Ok(ft) = entry.file_type() else {
                    continue;
                };
                if !ft.is_dir() {
                    continue;
                }
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                if !is_valid_id(&name) {
                    continue;
                }
                if entry.path().join(&storage.journal_file).is_file() {
                    ids.push(name);
                }
            }
        }
        StorageLayout::Flat => {
            for entry in entries.flatten() {
                let Ok(ft) = entry.file_type() else {
                    continue;
                };
                if !ft.is_file() {
                    continue;
                }
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                if let Some(stem) = name.strip_suffix(".jsonl")
                    && is_valid_id(stem)
                {
                    ids.push(stem.to_owned());
                }
            }
        }
    }
    ids.sort();
    ids
}

/// Zero-write startup probe checking whether `sessions_root` already contains persisted
/// sessions belonging to the opposite [`StorageLayout`].
///
/// - Under [`StorageLayout::PerSessionDir`]: any non-hidden regular file ending in strictly
///   lowercase `.jsonl` with a non-empty stem indicates [`StorageLayout::Flat`].
/// - Under [`StorageLayout::Flat`]: any non-hidden subdirectory containing regular file
///   `journal.jsonl` indicates [`StorageLayout::PerSessionDir`].
pub(crate) fn detect_storage_layout_mismatch(
    sessions_root: &Path,
    opts: &StorageOptions,
) -> Option<StorageLayout> {
    let Ok(entries) = fs::read_dir(sessions_root) else {
        return None;
    };
    match opts.layout {
        StorageLayout::PerSessionDir => {
            for entry in entries.flatten() {
                let Ok(ft) = entry.file_type() else {
                    continue;
                };
                if !ft.is_file() {
                    continue;
                }
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                if name.starts_with('.') {
                    continue;
                }
                if let Some(stem) = name.strip_suffix(".jsonl")
                    && !stem.is_empty()
                {
                    return Some(StorageLayout::Flat);
                }
            }
        }
        StorageLayout::Flat => {
            for entry in entries.flatten() {
                let Ok(ft) = entry.file_type() else {
                    continue;
                };
                if !ft.is_dir() {
                    continue;
                }
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                if name.starts_with('.') {
                    continue;
                }
                if entry.path().join(DEFAULT_JOURNAL_FILE).is_file() {
                    return Some(StorageLayout::PerSessionDir);
                }
            }
        }
    }
    None
}
