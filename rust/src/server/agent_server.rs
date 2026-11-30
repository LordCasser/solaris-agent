//! In-process AgentServer: declarative storage layout, Profile/Provider/Tool assembly,
//! volume/session-scoped exclusive locks, and Session lifecycle.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use serde_json::{Value, json};
use tokio::sync::{Notify, watch};

use crate::core::model::selection::lookup_catalog_model;
use crate::core::model::skill_catalog::{
    collect_skill_snapshot_strict, commit_staged_skill_snapshot, load_skill_snapshot,
    stage_skill_snapshot_tmp, write_skill_snapshot_atomic,
};
use crate::core::tool::registry::{
    ConversationToolsSnapshot, child_cap_tools, compute_tools_changed_event,
    evaluate_conversation_tools,
};
use crate::definitions::{
    BoxFuture, DEFAULT_TOOL_GROUP, McpToolSource, ProfileDefinition, ToolDefinition, ToolPoolMode,
    valid_tool_group,
};
use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::records::binding::{BINDING_KEY, binding_record};
use crate::records::conversation::{
    CONVERSATION_PREFIX, ConversationToolPool, SESSION_META_KEY, SESSION_SCHEMA_VERSION,
    conversation_change, load_compaction_view, parse_compaction_key, parse_pending_directive_key,
    parse_turn_key, session_meta_change, validate_session_schema_version,
};
use crate::records::task_board::{
    build_initial_task_board, parse_task_board_key, task_board_change,
};
use crate::records::timeline::{
    BRANCH_PREFIX, CURRENT_KEY, NODE_PREFIX, POINT_PREFIX, chain, checked_timeline,
};
use crate::server::implementation::compute_session_implementation_hash;
use crate::server::surface::{
    EffectiveSurface, HostSurfaceSnapshot, InFlightToolTracker, ServerToolEntry, ToolGroupUpdate,
    ToolListFilter, UpdateSurfacePatch, UpdateSurfaceResult, build_surface_snapshot,
    canonical_surface_descriptor, check_not_reentrant, collect_retired_tool_targets,
    server_list_tools, surface_handlers_equal,
};
use crate::session::timeline_commit::{commit_with_timeline, point_ready};
use crate::session::{CredentialResolverFn, InteractionCallbackFn, Session};
use crate::storage::{
    Journal, JournalOpenOptions, SessionPaths, StorageLayout, StorageLockScope, StorageOptions,
    VolumeLock, cleanup_lock_file, detect_storage_layout_mismatch, is_valid_session_id,
    list_stored_session_ids, remove_index_directory_at, session_paths_of, sessions_root_of,
    validate_storage_options,
};
use crate::util::ids::new_ref;
use crate::util::time::now;

const MAX_JOURNAL_RECORD_BYTES: usize = 1024 * 1024;

fn is_hex64(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn collect_referenced_hex_digests(text: &str) -> HashSet<String> {
    let bytes = text.as_bytes();
    let mut out = HashSet::new();
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i].is_ascii_hexdigit() {
            let start = i;
            let mut all_lower_hex = true;
            while i < bytes.len() && bytes[i].is_ascii_hexdigit() {
                if bytes[i].is_ascii_uppercase() {
                    all_lower_hex = false;
                }
                i += 1;
            }
            if all_lower_hex && i - start == 64 {
                if let Ok(s) = std::str::from_utf8(&bytes[start..i]) {
                    out.insert(s.to_owned());
                }
            }
        } else {
            i += 1;
        }
    }
    out
}

fn collect_image_part_artifacts(parts: Option<&Value>, required_files: &mut HashSet<String>) {
    let Some(arr) = parts.and_then(Value::as_array) else {
        return;
    };
    for part in arr {
        if part.get("type").and_then(Value::as_str) == Some("image")
            && let Some(aref) = part.get("artifactRef").and_then(Value::as_str)
            && is_hex64(aref)
        {
            required_files.insert(format!("{aref}.bin"));
        }
    }
}

/// Match ONLY an exact storage-owned 2-key JSON artifact descriptor `{"artifactRef": <64-hex>, "bytes": <u64>}`.
/// Never misclassifies opaque inline business objects (e.g. inline `prepared` or `metadata`)!
fn collect_exact_json_descriptor(val: Option<&Value>, required_files: &mut HashSet<String>) {
    let Some(obj) = val.and_then(Value::as_object) else {
        return;
    };
    if obj.len() == 2
        && let Some(aref) = obj.get("artifactRef").and_then(Value::as_str)
        && is_hex64(aref)
        && obj.get("bytes").and_then(Value::as_u64).is_some()
    {
        required_files.insert(format!("{aref}.json"));
    }
}

fn collect_tool_call_argument_artifacts(
    tool_calls: Option<&Value>,
    required_files: &mut HashSet<String>,
) {
    let Some(arr) = tool_calls.and_then(Value::as_array) else {
        return;
    };
    for tc in arr {
        collect_exact_json_descriptor(tc.get("arguments"), required_files);
    }
}

/// Extract every authoritative storage-owned artifact filename referenced by forked batches.
/// Inspects ONLY storage-owned schema slots keyed by `ch.id`, never opaque business payloads
/// (`metadata`, inline `evidence.value`, inline `prepared`, `turn.output`, `post-event`, or text).
fn collect_required_artifact_files(rewritten_batches: &[(u64, Vec<Value>)]) -> HashSet<String> {
    // Track each `call:*` record's FINAL status at the fork cut point so an earlier `running`
    // batch for a call that already settled (`succeeded`/`failed`/`not-executed`/`backgrounded`)
    // never falsely demands an inline `prepared` parameter as a missing artifact.
    let mut latest_call_status: HashMap<&str, &str> = HashMap::new();
    for (_, changes) in rewritten_batches {
        for ch in changes {
            if let Some(id) = ch["id"].as_str()
                && id.starts_with("call:")
                && let Some(status) = ch["value"].get("status").and_then(Value::as_str)
            {
                latest_call_status.insert(id, status);
            }
        }
    }

    let mut required = HashSet::new();
    for (_, changes) in rewritten_batches {
        for ch in changes {
            let Some(id) = ch["id"].as_str() else {
                continue;
            };
            let val = &ch["value"];
            if !val.is_object() {
                continue;
            }
            if id.starts_with("request:") {
                collect_exact_json_descriptor(val.get("resultBody"), &mut required);
                if let Some(msgs) = val.get("messages").and_then(Value::as_array) {
                    for msg in msgs {
                        collect_image_part_artifacts(msg.get("parts"), &mut required);
                        collect_tool_call_argument_artifacts(msg.get("toolCalls"), &mut required);
                    }
                }
            } else if id.starts_with("attempt:") {
                collect_tool_call_argument_artifacts(val.get("toolCalls"), &mut required);
            } else if id.starts_with("call:") {
                collect_exact_json_descriptor(val.get("evidence"), &mut required);
                collect_exact_json_descriptor(val.get("rawArguments"), &mut required);
                // Terminal calls (`succeeded`/`failed`/`not-executed`/`backgrounded`) never re-execute
                // `prepared`; treat a 2-key `{artifactRef, bytes > 65536}` on terminal calls as optional
                // (opportunistically copied via `referenced_digests` if present on disk) so inline
                // business parameters matching that shape never falsely abort a healthy fork.
                let is_terminal = matches!(
                    latest_call_status.get(id).copied(),
                    Some("succeeded" | "failed" | "not-executed" | "backgrounded")
                );
                if !is_terminal
                    && let Some(prep_obj) = val.get("prepared").and_then(Value::as_object)
                    && prep_obj.len() == 2
                    && let Some(aref) = prep_obj.get("artifactRef").and_then(Value::as_str)
                    && is_hex64(aref)
                    && prep_obj
                        .get("bytes")
                        .and_then(Value::as_u64)
                        .is_some_and(|b| b > 65_536)
                {
                    required.insert(format!("{aref}.json"));
                }
                if let Some(s) = val.get("argumentsRef").and_then(Value::as_str)
                    && is_hex64(s)
                {
                    required.insert(format!("{s}.json"));
                } else {
                    collect_exact_json_descriptor(val.get("argumentsRef"), &mut required);
                }
                if !is_terminal {
                    if let Some(s) = val.get("preparedRef").and_then(Value::as_str)
                        && is_hex64(s)
                    {
                        required.insert(format!("{s}.json"));
                    } else {
                        collect_exact_json_descriptor(val.get("preparedRef"), &mut required);
                    }
                }
                if let Some(digest) = val
                    .get("continuation")
                    .and_then(|c| c.get("digest"))
                    .and_then(Value::as_str)
                {
                    let raw = digest.strip_prefix("sha256:").unwrap_or(digest);
                    if is_hex64(raw) {
                        required.insert(format!("{raw}.json"));
                    }
                }
                collect_image_part_artifacts(val.get("receiptParts"), &mut required);
            } else if (id.starts_with("conv:") && id.contains(":msg:"))
                || id.starts_with("message:")
            {
                collect_image_part_artifacts(val.get("parts"), &mut required);
                collect_tool_call_argument_artifacts(val.get("toolCalls"), &mut required);
            } else if id.starts_with("directive:") || id.contains(":pending-directive:") {
                collect_image_part_artifacts(val.get("parts"), &mut required);
                collect_image_part_artifacts(val.get("messageParts"), &mut required);
                if let Some(behaviors) = val.get("behaviors").and_then(Value::as_array) {
                    for b in behaviors {
                        collect_image_part_artifacts(b.get("parts"), &mut required);
                    }
                }
            }
        }
    }
    required
}

fn link_or_atomic_copy(src_path: &Path, dst_dir: &Path, fname: &str) -> io::Result<()> {
    let dst_path = dst_dir.join(fname);
    if dst_path.exists() {
        return Ok(());
    }
    if fs::hard_link(src_path, &dst_path).is_err() {
        let data = fs::read(src_path)?;
        let tmp_path = dst_dir.join(format!(".fork-art-{}-{}", new_ref(), fname));
        let mut f = File::create(&tmp_path)?;
        f.write_all(&data)?;
        f.sync_all()?;
        drop(f);
        if let Err(err) = fs::rename(&tmp_path, &dst_path) {
            let _ = fs::remove_file(&tmp_path);
            return Err(err);
        }
    }
    Ok(())
}

/// Copy all required artifacts (failing strictly if any vanishes concurrently) plus any other
/// existing artifact files referenced by 64-hex digest in the forked payload.
fn copy_fork_artifacts(
    src_paths: &SessionPaths,
    dst_paths: &SessionPaths,
    required_files: &HashSet<String>,
    referenced_digests: &HashSet<String>,
) -> io::Result<()> {
    let mut created_dirs: HashSet<PathBuf> = HashSet::new();
    let mut ensure_dir = |dir: &Path| -> io::Result<()> {
        if !created_dirs.contains(dir) {
            fs::create_dir_all(dir)?;
            created_dirs.insert(dir.to_path_buf());
        }
        Ok(())
    };

    // 1. Verify and copy every required artifact file strictly.
    for fname in required_files {
        let primary_src = src_paths.artifacts_dir.join(fname);
        if primary_src.is_file() {
            ensure_dir(&dst_paths.artifacts_dir)?;
            link_or_atomic_copy(&primary_src, &dst_paths.artifacts_dir, fname)?;
            continue;
        }
        if src_paths.response_artifacts_dir != src_paths.artifacts_dir {
            let alt_src = src_paths.response_artifacts_dir.join(fname);
            if alt_src.is_file() {
                ensure_dir(&dst_paths.response_artifacts_dir)?;
                link_or_atomic_copy(&alt_src, &dst_paths.response_artifacts_dir, fname)?;
                continue;
            }
        }
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("missing required source artifact: {fname}"),
        ));
    }

    // 2. Also link/copy any remaining referenced digest files present in source artifact directories.
    let copy_dir_matches = |src_dir: &Path,
                            dst_dir: &Path,
                            ensure: &mut dyn FnMut(&Path) -> io::Result<()>|
     -> io::Result<()> {
        if referenced_digests.is_empty() || !src_dir.is_dir() {
            return Ok(());
        }
        for entry_res in fs::read_dir(src_dir)? {
            let entry = entry_res?;
            let src_path = entry.path();
            if !src_path.is_file() {
                continue;
            }
            let Some(fname) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if fname.starts_with('.') {
                continue;
            }
            let stem = fname.split('.').next().unwrap_or_default();
            if stem.len() != 64 || !referenced_digests.contains(stem) {
                continue;
            }
            ensure(dst_dir)?;
            link_or_atomic_copy(&src_path, dst_dir, &fname)?;
        }
        Ok(())
    };

    copy_dir_matches(
        &src_paths.artifacts_dir,
        &dst_paths.artifacts_dir,
        &mut ensure_dir,
    )?;
    if src_paths.response_artifacts_dir != src_paths.artifacts_dir {
        copy_dir_matches(
            &src_paths.response_artifacts_dir,
            &dst_paths.response_artifacts_dir,
            &mut ensure_dir,
        )?;
    }

    #[cfg(unix)]
    for dir in created_dirs {
        if let Ok(df) = File::open(&dir) {
            let _ = df.sync_all();
        }
    }
    Ok(())
}

/// Atomically remove session artifacts and release `held_lock` without ANY post-unlock recursive
/// deletion or lock-file unlink race against concurrent creators.
fn locked_cleanup_session_paths(
    sessions_root: &Path,
    paths: &SessionPaths,
    mut held_lock: Option<VolumeLock>,
    owns_session_dir: bool,
) {
    if paths.layout == StorageLayout::PerSessionDir
        && let Some(ref sdir) = paths.session_dir
    {
        if owns_session_dir {
            let staging_candidate = sessions_root.join(format!(".delete-{}", new_ref()));
            let staging_dir = match fs::rename(sdir, &staging_candidate) {
                Ok(()) => Some(staging_candidate),
                Err(_) => {
                    // Fallback (e.g. Windows lock preventing directory rename): delete data while locked.
                    let _ = fs::remove_file(&paths.journal_path);
                    let _ = fs::remove_file(&paths.skills_path);
                    let _ = fs::remove_dir_all(&paths.artifacts_dir);
                    if paths.response_artifacts_dir != paths.artifacts_dir {
                        let _ = fs::remove_dir_all(&paths.response_artifacts_dir);
                    }
                    let _ = remove_index_directory_at(&paths.index_dir);
                    None
                }
            };
            if let Some(mut lk) = held_lock.take() {
                lk.close();
            }
            if let Some(staging) = staging_dir {
                let _ = fs::remove_dir_all(&staging);
            } else {
                cleanup_lock_file(&paths.lock_path);
                // Strictly non-recursive rmdir: never destroy a concurrently recreated directory.
                let _ = fs::remove_dir(sdir);
            }
            return;
        }

        // Rollback on a pre-existing session directory we did NOT create: remove only our data
        // and stage-rename our lock file while still holding the lock.
        let _ = fs::remove_file(&paths.journal_path);
        let _ = fs::remove_file(&paths.skills_path);
        let _ = fs::remove_dir_all(&paths.artifacts_dir);
        if paths.response_artifacts_dir != paths.artifacts_dir {
            let _ = fs::remove_dir_all(&paths.response_artifacts_dir);
        }
        let _ = remove_index_directory_at(&paths.index_dir);
        if let Some(mut lk) = held_lock.take() {
            let staging_lock = paths
                .lock_dir
                .join(format!(".delete-lock-{}", new_ref()));
            let staged = fs::rename(&paths.lock_path, &staging_lock).is_ok();
            lk.close();
            if staged {
                let _ = fs::remove_file(&staging_lock);
            } else {
                cleanup_lock_file(&paths.lock_path);
            }
        }
        return;
    }

    // Flat layout: remove ONLY `<sid>.jsonl`, `<sid>.skills.json`, `<sid>.artifacts`, `<sid>.index` (NEVER `sessions_root.join(sid)`!).
    let _ = fs::remove_file(&paths.journal_path);
    let _ = fs::remove_file(&paths.skills_path);
    let _ = fs::remove_dir_all(&paths.artifacts_dir);
    if paths.response_artifacts_dir != paths.artifacts_dir {
        let _ = fs::remove_dir_all(&paths.response_artifacts_dir);
    }
    let _ = remove_index_directory_at(&paths.index_dir);

    if let Some(mut lk) = held_lock.take() {
        let staging_lock = paths
            .lock_dir
            .join(format!(".delete-lock-{}", new_ref()));
        let staged = fs::rename(&paths.lock_path, &staging_lock).is_ok();
        lk.close();
        if staged {
            let _ = fs::remove_file(&staging_lock);
        } else {
            cleanup_lock_file(&paths.lock_path);
        }
    }
}

/// Read-only context passed to [`AgentServerOptions::resolve_spawn_metadata`] when `conversation_spawn` creates a child conversation.
#[derive(Clone, Debug)]
pub struct ResolveSpawnMetadataContext {
    pub session_id: String,
    pub parent_conversation_id: String,
    pub parent_profile_id: String,
    pub parent_metadata: Option<Value>,
    pub child_conversation_id: String,
    pub profile_id: String,
}

pub type ResolveSpawnMetadataFn =
    Arc<dyn Fn(ResolveSpawnMetadataContext) -> BoxFuture<Result<Option<Value>>> + Send + Sync>;

/// Options for cloning a quiescent session or historical safePoint via [`AgentServer::fork_session`].
#[derive(Clone, Debug, Default)]
pub struct ForkSessionOptions {
    pub point_id: Option<String>,
    pub new_session_id: Option<String>,
    pub metadata: Option<Value>,
}

pub struct AgentServerOptions {
    pub data_dir: PathBuf,
    pub storage: StorageOptions,
    pub profiles: Vec<ProfileDefinition>,
    pub default_profile_id: Option<String>,
    pub providers: Vec<Value>,
    pub registered_tools: Vec<ToolDefinition>,
    pub tool_groups: BTreeMap<String, ToolGroupUpdate>,
    pub mcp_sources: Vec<McpToolSource>,
    pub workspace_instructions: Option<String>,
    pub resolve_credential: Option<CredentialResolverFn>,
    pub resolve_spawn_metadata: Option<ResolveSpawnMetadataFn>,
    pub protocol: Option<Arc<dyn Protocol>>,
    pub on_interaction: Option<InteractionCallbackFn>,
}

impl AgentServerOptions {
    pub fn new(
        data_dir: impl Into<PathBuf>,
        profiles: Vec<ProfileDefinition>,
        providers: Vec<Value>,
    ) -> Self {
        Self {
            data_dir: data_dir.into(),
            storage: StorageOptions::default(),
            profiles,
            default_profile_id: None,
            providers,
            registered_tools: Vec::new(),
            tool_groups: BTreeMap::new(),
            mcp_sources: Vec::new(),
            workspace_instructions: None,
            resolve_credential: None,
            resolve_spawn_metadata: None,
            protocol: None,
            on_interaction: None,
        }
    }

    pub fn with_default_profile_id(mut self, id: impl Into<String>) -> Self {
        self.default_profile_id = Some(id.into());
        self
    }

    pub fn with_tool_groups(mut self, tool_groups: BTreeMap<String, ToolGroupUpdate>) -> Self {
        self.tool_groups = tool_groups;
        self
    }

    pub fn with_tool_group(
        mut self,
        group_id: impl Into<String>,
        update: ToolGroupUpdate,
    ) -> Self {
        self.tool_groups.insert(group_id.into(), update);
        self
    }

    pub fn with_workspace_instructions(mut self, instructions: impl Into<String>) -> Self {
        self.workspace_instructions = Some(instructions.into());
        self
    }

    pub fn with_storage(mut self, storage: StorageOptions) -> Self {
        self.storage = storage;
        self
    }

    pub fn with_lock_scope(mut self, lock_scope: StorageLockScope) -> Self {
        self.storage.lock_scope = lock_scope;
        self
    }

    pub fn with_lock_file(mut self, lock_file: impl Into<String>) -> Self {
        self.storage.lock_file = lock_file.into();
        self
    }

    pub fn with_layout(mut self, layout: StorageLayout) -> Self {
        self.storage.layout = layout;
        self
    }

    pub fn with_sessions_dir(mut self, sessions_dir: impl Into<String>) -> Self {
        self.storage.sessions_dir = sessions_dir.into();
        self
    }

    pub fn with_journal_file(mut self, journal_file: impl Into<String>) -> Self {
        self.storage.journal_file = journal_file.into();
        self
    }
}

#[derive(Clone, Debug, Default)]
pub struct CreateSessionOptions {
    pub profile_id: String,
    pub session_id: Option<String>,
    pub metadata: Option<Value>,
    pub initial_tasks: Option<Vec<Value>>,
}

impl CreateSessionOptions {
    pub fn new(profile_id: impl Into<String>) -> Self {
        Self {
            profile_id: profile_id.into(),
            session_id: None,
            metadata: None,
            initial_tasks: None,
        }
    }
}

/// Underlying filesystem identity of a journal file for case-insensitive FS alias detection
/// (macOS APFS / Windows NTFS) while preserving full case-sensitive `sessionId` compatibility.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum FileIdentity {
    #[cfg(unix)]
    Unix { dev: u64, ino: u64 },
    #[cfg(not(unix))]
    CanonicalPath(String),
}

fn file_identity(path: &Path) -> Option<FileIdentity> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let meta = fs::metadata(path).ok()?;
        Some(FileIdentity::Unix {
            dev: meta.dev(),
            ino: meta.ino(),
        })
    }
    #[cfg(not(unix))]
    {
        let canonical = fs::canonicalize(path).ok()?;
        Some(FileIdentity::CanonicalPath(
            canonical.to_string_lossy().to_ascii_lowercase(),
        ))
    }
}

/// Fast zero-side-effect check of line 1's `session:meta.sessionId` and `schemaVersion` before
/// opening a writable or read-only `Journal` (prevents tail repair or derived index mutation on
/// case-insensitive aliases or unsupported v4 journals, and guarantees v6+ journals with extended
/// line 2+ shapes return `409 session-schema-unsupported` instead of `503 corrupt-session`).
fn verify_readonly_first_line_meta(first_line: &str, expected_session_id: &str) -> Result<()> {
    if !first_line.ends_with('\n') {
        return Ok(());
    }
    let Ok(parsed) = serde_json::from_str::<Value>(first_line) else {
        return Ok(());
    };
    if let Some(changes) = parsed.get("changes").and_then(Value::as_array) {
        for ch in changes {
            if ch.get("id").and_then(Value::as_str) == Some(SESSION_META_KEY)
                && let Some(meta) = ch.get("value").filter(|v| v.is_object())
            {
                if let Some(meta_sid) = meta.get("sessionId").and_then(Value::as_str)
                    && meta_sid != expected_session_id
                {
                    return Err(Error::new("session-not-found", 404)
                        .with_details(json!({"sessionId": expected_session_id})));
                }
                let found = meta.get("schemaVersion").cloned().unwrap_or(Value::Null);
                if found.as_u64() != Some(SESSION_SCHEMA_VERSION) {
                    return Err(
                        Error::new("session-schema-unsupported", 409).with_details(json!({
                            "found": found,
                            "supported": SESSION_SCHEMA_VERSION,
                        })),
                    );
                }
                return Ok(());
            }
        }
    }
    Ok(())
}

fn verify_readonly_meta_from_path(journal_path: &Path, expected_session_id: &str) -> Result<()> {
    let Ok(file) = File::open(journal_path) else {
        return Ok(());
    };
    let mut reader = io::BufReader::new(file);
    let mut first_line = String::new();
    let Ok(n) = io::BufRead::read_line(&mut reader, &mut first_line) else {
        return Ok(());
    };
    if n == 0 {
        return Ok(());
    }
    verify_readonly_first_line_meta(&first_line, expected_session_id)
}

fn verify_readonly_meta_from_bytes(bytes: &[u8], expected_session_id: &str) -> Result<()> {
    let Some(nl_pos) = bytes.iter().position(|&b| b == b'\n') else {
        return Ok(());
    };
    let Ok(first_line) = std::str::from_utf8(&bytes[..=nl_pos]) else {
        return Ok(());
    };
    verify_readonly_first_line_meta(first_line, expected_session_id)
}

struct ServerLifecycle {
    closed: bool,
    /// In-flight server lifecycle operations (`create_session`, `open_session`, `delete_session`, `fork_session`, `update_surface`).
    active_ops: usize,
    /// In-flight session opening operations (`create_session`, `open_session`, `fork_session`).
    /// `update_surface` waits for `opening_sessions == 0` under `surface_updating = true` so no
    /// concurrently opening session can miss a snapshot swap or skill refresh.
    opening_sessions: usize,
    /// True while `update_surface` is draining openings & executing the atomic surface swap.
    surface_updating: bool,
    /// Sessions actively draining inside `Session::close()` (inserted by `on_closing`, cleared ONLY by `on_close`).
    closing: HashSet<String>,
    /// Sessions currently owned exclusively by an in-flight server operation (cleared ONLY by `ServerOpGuard::drop`).
    exclusive_ops: HashSet<String>,
    /// Canonical `sessionId` indexed by live journal `FileIdentity` (registered on open/create/fork, cleared on close).
    open_by_identity: HashMap<FileIdentity, String>,
    /// Reverse index from canonical `sessionId` to its registered journal `FileIdentity` for O(1) teardown.
    identity_by_session: HashMap<String, FileIdentity>,
    /// Journal `FileIdentity` entries currently undergoing `delete_session` cleanup (cleared by RAII guard).
    deleting_by_identity: HashSet<FileIdentity>,
}

/// RAII guard for `surface_updating` flag & `active_ops` during `AgentServer::update_surface`.
struct SurfaceUpdateGuard<'a> {
    lifecycle: &'a Mutex<ServerLifecycle>,
    notify: &'a Notify,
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
struct DeletingIdentityGuard<'a> {
    lifecycle: &'a Mutex<ServerLifecycle>,
    notify: &'a Notify,
    identity: FileIdentity,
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
struct ServerOpGuard<'a> {
    lifecycle: &'a Mutex<ServerLifecycle>,
    notify: &'a Notify,
    exclusive_session_id: Option<String>,
    counts_as_opening: bool,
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
struct HeldSessionLockGuard(Option<VolumeLock>);

impl HeldSessionLockGuard {
    fn new(lock: Option<VolumeLock>) -> Self {
        Self(lock)
    }

    fn is_some(&self) -> bool {
        self.0.is_some()
    }

    fn take(&mut self) -> Option<VolumeLock> {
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

/// In-process Solaris Agent host holding volume/session exclusive ownership locks,
/// versioned `HostSurfaceSnapshot`, and Session registry.
pub struct AgentServer {
    data_dir: PathBuf,
    storage: StorageOptions,
    sessions_root: PathBuf,
    lock: Mutex<Option<VolumeLock>>,
    session_locks: Arc<Mutex<HashMap<String, VolumeLock>>>,
    surface: Arc<RwLock<Arc<HostSurfaceSnapshot>>>,
    update_mutex: tokio::sync::Mutex<()>,
    in_flight_tools: Arc<InFlightToolTracker>,
    resolve_credential: CredentialResolverFn,
    resolve_spawn_metadata: Option<ResolveSpawnMetadataFn>,
    protocol: Option<Arc<dyn Protocol>>,
    on_interaction: Option<InteractionCallbackFn>,
    open_sessions: Arc<Mutex<HashMap<String, Arc<Session>>>>,
    #[cfg(feature = "mcp")]
    mcp_connections: Mutex<Vec<Arc<crate::core::tool::mcp::McpConnection>>>,
    lifecycle: Arc<Mutex<ServerLifecycle>>,
    lifecycle_notify: Arc<Notify>,
    close_done_tx: watch::Sender<bool>,
}

impl AgentServer {
    fn surface_snapshot(&self) -> Arc<HostSurfaceSnapshot> {
        Arc::clone(&self.surface.read().unwrap_or_else(|e| e.into_inner()))
    }

    pub fn generation(&self) -> u64 {
        self.surface_snapshot().generation
    }

    /// Read-only enumeration of currently registered tools on this server.
    /// Passing `filter.owner == Some(ToolOwner::System)` returns an empty vector because
    /// built-in system tools are capability-mounted per conversation.
    pub fn list_tools(&self, filter: Option<ToolListFilter>) -> Result<Vec<ServerToolEntry>> {
        self.ensure_open()?;
        let snap = self.surface_snapshot();
        Ok(server_list_tools(&snap, filter.as_ref()))
    }
    fn ensure_open(&self) -> Result<()> {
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

    fn transitioning_error(&self, session_id: &str) -> Error {
        if self.storage.lock_scope == StorageLockScope::Session {
            Error::new("session-already-open", 409).with_details(json!({
                "constraint": "storage-owner",
                "sessionId": session_id,
            }))
        } else {
            Error::new("session-busy", 409).with_details(json!({"sessionId": session_id}))
        }
    }

    fn paths_for(&self, session_id: &str) -> Result<SessionPaths> {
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
    fn make_session_hooks(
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

    fn acquire_existing_session_lock(&self, paths: &SessionPaths) -> Result<VolumeLock> {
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

    fn acquire_new_session_lock(&self, paths: &SessionPaths) -> Result<(VolumeLock, bool)> {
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

    fn open_journal_and_build_session(
        &self,
        session_id: &str,
        paths: &SessionPaths,
    ) -> Result<(Arc<Session>, Arc<AtomicBool>)> {
        let journal = Journal::open_with(
            &paths.journal_path,
            JournalOpenOptions {
                session_id: Some(session_id.to_owned()),
                response_artifacts_dir: Some(paths.response_artifacts_dir.clone()),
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
        // Strictly check `session:meta.schemaVersion == 5` BEFORE parsing any `conversation:*` record!
        if let Err(err) = validate_session_schema_version(journal.records()) {
            drop(journal);
            return Err(err);
        }
        let skill_snapshot = load_skill_snapshot(&paths.skills_path)?;
        let (registered, on_closing, on_close) = self.make_session_hooks();
        let session = Session::new(
            session_id.to_owned(),
            journal,
            paths.artifacts_dir.clone(),
            paths.skills_path.clone(),
            skill_snapshot,
            Arc::clone(&self.surface),
            Arc::clone(&self.in_flight_tools),
            Arc::clone(&self.resolve_credential),
            self.resolve_spawn_metadata.clone(),
            self.protocol.clone(),
            self.on_interaction.clone(),
            Some(on_closing),
            Some(on_close),
        );
        Ok((session, registered))
    }

    fn register_opened_session(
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

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn storage(&self) -> &StorageOptions {
        &self.storage
    }

    pub fn list_sessions(&self) -> Result<Vec<String>> {
        self.ensure_open()?;
        Ok(list_stored_session_ids(
            &self.data_dir,
            &self.storage,
            is_valid_session_id,
        ))
    }

    /// Create a new durable Session initialized with root `main` Conversation and start safePoint (P2-4 atomic batch!).
    pub async fn create_session(&self, opts: CreateSessionOptions) -> Result<Arc<Session>> {
        self.ensure_open()?;
        let sid = opts.session_id.unwrap_or_else(new_ref);
        let paths = self.paths_for(&sid)?;
        if let Some(ref m) = opts.metadata
            && (!m.is_object() || m.to_string().len() > 16_384)
        {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "metadata"})));
        }

        // Atomically acquire per-session exclusivity, `active_ops`, and `opening_sessions` under
        // `lifecycle` (waiting while any `update_surface` is in progress).
        let _op_guard = loop {
            let mut notified = pin!(self.lifecycle_notify.notified());
            notified.as_mut().enable();
            let acquired = {
                let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                if lc.closed {
                    return Err(Error::new("server-closed", 503));
                }
                if lc.closing.contains(&sid) {
                    return Err(self.transitioning_error(&sid));
                }
                if lc.surface_updating || lc.exclusive_ops.contains(&sid) {
                    None
                } else {
                    if self
                        .open_sessions
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .contains_key(&sid)
                        || paths.journal_path.exists()
                    {
                        return Err(Error::new("session-already-exists", 409)
                            .with_details(json!({"sessionId": sid})));
                    }
                    lc.active_ops += 1;
                    lc.opening_sessions += 1;
                    lc.exclusive_ops.insert(sid.clone());
                    Some(ServerOpGuard {
                        lifecycle: &self.lifecycle,
                        notify: &self.lifecycle_notify,
                        exclusive_session_id: Some(sid.clone()),
                        counts_as_opening: true,
                    })
                }
            };
            if let Some(guard) = acquired {
                break guard;
            }
            notified.await;
        };

        let surface = self.surface_snapshot();
        let resolved_profile_id = if opts.profile_id.is_empty() {
            surface
                .default_profile_id
                .clone()
                .ok_or_else(|| {
                    Error::new("unknown-profile", 404).with_details(json!({"profileId": ""}))
                })?
        } else {
            opts.profile_id.clone()
        };
        let profile = surface.profiles.get(&resolved_profile_id).ok_or_else(|| {
            Error::new("unknown-profile", 404)
                .with_details(json!({"profileId": resolved_profile_id}))
        })?;
        if profile.task_board.is_none()
            && opts.initial_tasks.as_ref().is_some_and(|t| !t.is_empty())
        {
            return Err(Error::new("invalid-input", 400).with_details(json!({
                "field": "initialTasks",
                "reason": "task-board-disabled",
            })));
        }
        let stamp = now();
        let initial_board = match profile.task_board.as_ref() {
            Some(tb_cfg) => build_initial_task_board(
                "main",
                opts.initial_tasks.as_deref(),
                tb_cfg.max_items,
                1,
                &stamp,
            )?,
            None => None,
        };
        let skill_snapshot = collect_skill_snapshot_strict(
            &surface.profiles,
            std::slice::from_ref(&resolved_profile_id),
        )?;

        let (acquired_lock, dir_created) =
            if self.storage.lock_scope == StorageLockScope::Session {
                let (lk, created) = self.acquire_new_session_lock(&paths)?;
                (Some(lk), created)
            } else {
                let created = paths.session_dir.as_ref().is_some_and(|d| !d.exists());
                (None, created)
            };

        let mut journal = match Journal::open_with(
            &paths.journal_path,
            JournalOpenOptions {
                session_id: Some(sid.clone()),
                response_artifacts_dir: Some(paths.response_artifacts_dir.clone()),
                index_dir: Some(paths.index_dir.clone()),
                read_only: false,
                initial_data: None,
            },
        ) {
            Ok(j) => j,
            Err(err) => {
                locked_cleanup_session_paths(&self.sessions_root, &paths, acquired_lock, dir_created);
                return Err(err);
            }
        };

        if !skill_snapshot.is_empty()
            && let Err(err) = write_skill_snapshot_atomic(&paths.skills_path, &skill_snapshot)
        {
            journal.close();
            locked_cleanup_session_paths(&self.sessions_root, &paths, acquired_lock, dir_created);
            return Err(err);
        }

        let impl_hash = compute_session_implementation_hash(
            &resolved_profile_id,
            &surface.profiles,
            &surface.providers,
            &surface.core_tools,
            surface.workspace_instructions.as_deref(),
            std::slice::from_ref(&resolved_profile_id),
        );
        let mut meta_rec = json!({
            "schemaVersion": SESSION_SCHEMA_VERSION,
            "sessionId": sid,
            "rootProfileId": resolved_profile_id,
            "foregroundConversationId": "main",
            "createdAt": stamp,
            "updatedAt": stamp,
        });
        let root_metadata = opts.metadata.clone();
        if let Some(m) = opts.metadata {
            meta_rec["metadata"] = m;
        }

        let allow_ask = profile
            .human_interaction
            .as_ref()
            .is_some_and(|h| h.allow_ask_user);
        // `activeBinding.tools` is omitted by default (follow `toolPool`).
        let mut active_binding = json!({
            "model": profile.models.default,
            "instructions": profile.instructions,
            "allowAskUser": allow_ask,
            "loadedSkills": [],
        });
        if let Some(ref eff) = profile.models.default_effort {
            active_binding["effort"] = json!(eff);
        }
        if let Some(mo) = profile.models.max_output_tokens {
            active_binding["maxOutputTokens"] = json!(mo);
        }
        if let Some(td) = profile.limits.turn_duration_ms {
            active_binding["turnDurationMs"] = json!(td);
        }

        let eff_surface = EffectiveSurface::from_single(Arc::clone(&surface));
        let root_pool = match profile.effective_tool_pool().mode {
            ToolPoolMode::Dynamic => ConversationToolPool::Dynamic {
                allowed_tools: None,
                allowed_groups: None,
            },
            ToolPoolMode::Locked => ConversationToolPool::Locked {
                tools: child_cap_tools(profile, &eff_surface),
            },
        };

        let own_max_depth = profile
            .delegation
            .as_ref()
            .map(|d| d.max_depth)
            .unwrap_or(0);
        let initial_branch_id = new_ref();
        let mut root_conv = json!({
            "conversationId": "main",
            "parentId": Value::Null,
            "depth": 0,
            "remainingDepth": own_max_depth,
            "profileKey": resolved_profile_id,
            "retention": profile.retention.as_str(),
            "lifecycle": "idle",
            "activeBranchId": initial_branch_id,
            "toolPool": root_pool.to_json(),
            "activeBinding": active_binding,
            "stagedBackfills": [],
            "messageCount": 0,
            "createdAt": stamp,
            "updatedAt": stamp,
        });
        if let Some(m) = root_metadata {
            root_conv["metadata"] = m;
        }

        // P2-4: Single atomic initial batch including root conversation, binding, optional initial taskBoard, and initial timeline branch!
        let mut init_changes = vec![
            session_meta_change(meta_rec),
            json!({"id": BINDING_KEY, "value": binding_record(&impl_hash, &stamp)}),
            conversation_change(root_conv),
        ];
        if let Some(board_rec) = initial_board {
            init_changes.push(task_board_change(board_rec));
        }
        if let Err(err) = commit_with_timeline(
            &mut journal,
            &init_changes,
            "conversation-start",
            true,
            Some(&initial_branch_id),
        ) {
            journal.close();
            locked_cleanup_session_paths(&self.sessions_root, &paths, acquired_lock, dir_created);
            return Err(err);
        }

        let (registered, on_closing, on_close) = self.make_session_hooks();
        let session = Session::new(
            sid.clone(),
            journal,
            paths.artifacts_dir.clone(),
            paths.skills_path.clone(),
            skill_snapshot,
            Arc::clone(&self.surface),
            Arc::clone(&self.in_flight_tools),
            Arc::clone(&self.resolve_credential),
            self.resolve_spawn_metadata.clone(),
            self.protocol.clone(),
            self.on_interaction.clone(),
            Some(on_closing),
            Some(on_close),
        );
        let journal_ident = file_identity(&paths.journal_path);
        if let Err((err, returned_lock)) =
            self.register_opened_session(&sid, &session, &registered, acquired_lock, journal_ident)
        {
            // `registered` is still false -> `session.close()` will NOT invoke host callbacks.
            session.close().await;
            locked_cleanup_session_paths(&self.sessions_root, &paths, returned_lock, dir_created);
            return Err(err);
        }
        Ok(session)
    }

    /// Open an existing session from disk (cold replay via Journal).
    pub async fn open_session(&self, session_id: &str) -> Result<Arc<Session>> {
        let paths = self.paths_for(session_id)?;

        // Wait for any in-flight exclusive op (`open_session`/`create_session`/`delete_session`/`fork_session`)
        // on `session_id` so concurrent dual-open returns the live handle idempotently and concurrent
        // open+delete never resurrects a zombie empty `journal.jsonl`.
        let _op_guard = loop {
            let mut notified = pin!(self.lifecycle_notify.notified());
            notified.as_mut().enable();
            let step = {
                let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                if lc.closed {
                    return Err(Error::new("server-closed", 503));
                }
                if lc.closing.contains(session_id) {
                    return Err(self.transitioning_error(session_id));
                }
                if let Some(existing) = self
                    .open_sessions
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(session_id)
                    .cloned()
                {
                    if existing.is_closing() {
                        return Err(self.transitioning_error(session_id));
                    }
                    return Ok(existing);
                }
                // Case-insensitive filesystem alias guard: reject if the underlying journal file
                // belongs to another currently open or deleting session.
                if paths.journal_path.is_file()
                    && let Some(ident) = file_identity(&paths.journal_path)
                {
                    if lc
                        .open_by_identity
                        .get(&ident)
                        .is_some_and(|other| other != session_id)
                    {
                        return Err(Error::new("session-already-open", 409).with_details(json!({
                            "constraint": "storage-owner",
                            "sessionId": session_id,
                        })));
                    }
                    if lc.deleting_by_identity.contains(&ident) {
                        return Err(Error::new("session-busy", 409)
                            .with_details(json!({"sessionId": session_id})));
                    }
                }
                if lc.surface_updating || lc.exclusive_ops.contains(session_id) {
                    None
                } else {
                    lc.active_ops += 1;
                    lc.opening_sessions += 1;
                    lc.exclusive_ops.insert(session_id.to_owned());
                    Some(ServerOpGuard {
                        lifecycle: &self.lifecycle,
                        notify: &self.lifecycle_notify,
                        exclusive_session_id: Some(session_id.to_owned()),
                        counts_as_opening: true,
                    })
                }
            };
            if let Some(guard) = step {
                break guard;
            }
            notified.await;
        };

        if !paths.journal_path.is_file() {
            return Err(Error::new("session-not-found", 404)
                .with_details(json!({"sessionId": session_id})));
        }
        let acquired_lock = if self.storage.lock_scope == StorageLockScope::Session {
            Some(self.acquire_existing_session_lock(&paths)?)
        } else {
            None
        };
        verify_readonly_meta_from_path(&paths.journal_path, session_id)?;
        let (session, registered) = self.open_journal_and_build_session(session_id, &paths)?;
        let journal_ident = file_identity(&paths.journal_path);
        if let Err((err, mut returned_lock)) = self.register_opened_session(
            session_id,
            &session,
            &registered,
            acquired_lock,
            journal_ident,
        ) {
            // `registered` is still false -> `session.close()` will NOT invoke host callbacks.
            session.close().await;
            if let Some(mut lk) = returned_lock.take() {
                lk.close();
            }
            return Err(err);
        }
        Ok(session)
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
                    response_artifacts_dir: Some(paths.response_artifacts_dir.clone()),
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

    /// Storage-layer clone of a quiescent session or any historical `pointId` (even across dead branches
    /// or while the source session is currently active/paused on a later turn or held by another process).
    pub async fn fork_session(
        &self,
        source_session_id: &str,
        opts: ForkSessionOptions,
    ) -> Result<Arc<Session>> {
        self.ensure_open()?;
        let source_paths = self.paths_for(source_session_id)?;
        let new_sid = opts.new_session_id.unwrap_or_else(new_ref);
        let dest_paths = self.paths_for(&new_sid)?;
        if let Some(ref pid) = opts.point_id
            && pid.trim().is_empty()
        {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "pointId"})));
        }
        if let Some(ref m) = opts.metadata
            && (!m.is_object() || m.to_string().len() > 16_384)
        {
            return Err(
                Error::new("invalid-input", 400).with_details(json!({"field": "metadata"})),
            );
        }

        // Atomically verify server open, source existence (P2-1 before destination collision),
        // and reserve `active_ops` + `exclusive_ops[new_sid]` under `lifecycle` so `AgentServer::close()`
        // waits for this fork to complete or roll back before releasing `volume_lock`.
        let (_op_guard, existing_source) = loop {
            let mut notified = pin!(self.lifecycle_notify.notified());
            notified.as_mut().enable();
            let acquired = {
                let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                if lc.closed {
                    return Err(Error::new("server-closed", 503));
                }
                if opts.point_id.is_none()
                    && (lc.closing.contains(source_session_id)
                        || lc.exclusive_ops.contains(source_session_id))
                {
                    return Err(self.transitioning_error(source_session_id));
                }
                let open = self
                    .open_sessions
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let src_sess = open
                    .get(source_session_id)
                    .cloned()
                    .filter(|s| !s.is_closing());
                if src_sess.is_none() {
                    if !source_paths.journal_path.is_file() {
                        return Err(Error::new("session-not-found", 404)
                            .with_details(json!({"sessionId": source_session_id})));
                    }
                    if let Some(ident) = file_identity(&source_paths.journal_path)
                        && lc
                            .open_by_identity
                            .get(&ident)
                            .is_some_and(|other| other != source_session_id)
                    {
                        return Err(Error::new("session-not-found", 404)
                            .with_details(json!({"sessionId": source_session_id})));
                    }
                    verify_readonly_meta_from_path(&source_paths.journal_path, source_session_id)?;
                }
                if new_sid == source_session_id
                    || open.contains_key(&new_sid)
                    || dest_paths.journal_path.exists()
                {
                    return Err(Error::new("session-already-exists", 409)
                        .with_details(json!({"sessionId": new_sid})));
                }
                if lc.closing.contains(&new_sid) {
                    return Err(self.transitioning_error(&new_sid));
                }
                if lc.surface_updating || lc.exclusive_ops.contains(&new_sid) {
                    None
                } else {
                    lc.active_ops += 1;
                    lc.opening_sessions += 1;
                    lc.exclusive_ops.insert(new_sid.clone());
                    let guard = ServerOpGuard {
                        lifecycle: &self.lifecycle,
                        notify: &self.lifecycle_notify,
                        exclusive_session_id: Some(new_sid.clone()),
                        counts_as_opening: true,
                    };
                    Some((guard, src_sess))
                }
            };
            if let Some(pair) = acquired {
                break pair;
            }
            notified.await;
        };

        let is_quiescent_records = |records: &BTreeMap<String, Value>| -> bool {
            if !point_ready(records) {
                return false;
            }
            for (k, v) in records {
                if k.starts_with(CONVERSATION_PREFIX)
                    && v.is_object()
                    && matches!(v["lifecycle"].as_str(), Some("active" | "paused"))
                {
                    return false;
                }
            }
            true
        };

        struct CutInfo {
            nodes: Vec<String>,
            seqs: BTreeSet<u64>,
            upper_seq: u64,
            live_limit_overrides: Option<Value>,
            live_binding: Option<Value>,
            src_is_compatible: bool,
        }

        let surface_for_fork = self.surface_snapshot();
        let resolve_cut = |records: &BTreeMap<String, Value>,
                           latest_seq: u64,
                           live_busy: bool|
         -> Result<CutInfo> {
            let src_root_pid = records
                .get(SESSION_META_KEY)
                .and_then(|m| m["rootProfileId"].as_str())
                .unwrap_or_default();
            let mut src_extra: Vec<String> = records
                .iter()
                .filter(|(k, v)| k.starts_with(CONVERSATION_PREFIX) && v.is_object())
                .filter_map(|(_, v)| v["profileKey"].as_str().map(str::to_owned))
                .collect::<HashSet<_>>()
                .into_iter()
                .collect();
            src_extra.sort();
            let src_avail_hash = compute_session_implementation_hash(
                src_root_pid,
                &surface_for_fork.profiles,
                &surface_for_fork.providers,
                &surface_for_fork.core_tools,
                surface_for_fork.workspace_instructions.as_deref(),
                &src_extra,
            );
            let src_bound_hash = records
                .get(BINDING_KEY)
                .and_then(|b| b["boundHash"].as_str())
                .unwrap_or(&src_avail_hash);
            let src_is_compatible = src_bound_hash == src_avail_hash;
            let live_limit_overrides = records
                .get(SESSION_META_KEY)
                .and_then(|m| m.get("limitOverrides"))
                .filter(|v| v.is_object())
                .cloned();
            let live_binding = records.get(BINDING_KEY).filter(|v| v.is_object()).cloned();

            let idx = checked_timeline(records)?;
            if let Some(ref raw_pid) = opts.point_id {
                let pid = raw_pid.trim();
                let pt = idx.points.get(pid).ok_or_else(|| {
                    Error::new("safe-point-not-found", 404).with_details(json!({"pointId": pid}))
                })?;
                let target_node = idx
                    .nodes
                    .get(&pt.node_id)
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                let nodes = chain(&idx, &pt.node_id)?;
                let seqs: BTreeSet<u64> = nodes
                    .iter()
                    .filter_map(|nid| idx.nodes.get(nid).map(|n| n.seq))
                    .collect();
                Ok(CutInfo {
                    nodes,
                    seqs,
                    upper_seq: target_node.seq,
                    live_limit_overrides: None,
                    live_binding,
                    src_is_compatible,
                })
            } else {
                // [P1-2]: Unified quiescence check for both open & closed sessions when point_id is omitted!
                if live_busy || !is_quiescent_records(records) {
                    return Err(Error::new("session-busy", 409)
                        .with_details(json!({"sessionId": source_session_id})));
                }
                let current = idx
                    .current
                    .as_ref()
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                let _target_node = idx
                    .nodes
                    .get(&current.head)
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                let nodes = chain(&idx, &current.head)?;
                let seqs: BTreeSet<u64> = nodes
                    .iter()
                    .filter_map(|nid| idx.nodes.get(nid).map(|n| n.seq))
                    .collect();
                Ok(CutInfo {
                    nodes,
                    seqs,
                    upper_seq: latest_seq,
                    live_limit_overrides,
                    live_binding,
                    src_is_compatible,
                })
            }
        };

        // For head fork (no point_id) on a session not open in this server under Session lock scope,
        // hold `source_lock` until referenced artifacts have been copied.
        // For historical `point_id` fork, read strictly read-only with ZERO source write lock!
        let mut source_lock: Option<VolumeLock> = None;
        let (cut, raw_bytes) = if let Some(sess) = existing_source {
            let comp_busy = sess.compactor().has_in_flight();
            sess.with_state(|st| {
                let live_busy =
                    comp_busy || sess.is_busy_locked(st) || !st.pending_spawn_ids.is_empty();
                let cut = resolve_cut(st.journal.records(), st.journal.seq(), live_busy)?;
                let bytes = fs::read(&source_paths.journal_path)
                    .map_err(|_| Error::new("storage-failed", 503))?;
                Ok((cut, bytes))
            })?
        } else {
            if self.storage.lock_scope == StorageLockScope::Session && opts.point_id.is_none() {
                source_lock = Some(self.acquire_existing_session_lock(&source_paths)?);
            }
            let bytes = match fs::read(&source_paths.journal_path) {
                Ok(b) => b,
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    return Err(Error::new("session-not-found", 404)
                        .with_details(json!({"sessionId": source_session_id})));
                }
                Err(_) => return Err(Error::new("storage-failed", 503)),
            };
            verify_readonly_meta_from_bytes(&bytes, source_session_id)?;
            let tmp_journal = Journal::open_with(
                &source_paths.journal_path,
                JournalOpenOptions {
                    session_id: Some(source_session_id.to_owned()),
                    response_artifacts_dir: Some(source_paths.response_artifacts_dir.clone()),
                    index_dir: Some(source_paths.index_dir.clone()),
                    read_only: true,
                    initial_data: Some(bytes.clone()),
                },
            )?;
            let Some(meta) = tmp_journal.records().get(SESSION_META_KEY) else {
                return Err(Error::new("corrupt-session", 503));
            };
            if meta["sessionId"].as_str() != Some(source_session_id) {
                return Err(Error::new("session-not-found", 404)
                    .with_details(json!({"sessionId": source_session_id})));
            }
            validate_session_schema_version(tmp_journal.records())?;
            let cut = resolve_cut(tmp_journal.records(), tmp_journal.seq(), false)?;
            (cut, bytes)
        };
        let (path_nodes, path_node_seqs, upper_seq) = (cut.nodes, cut.seqs, cut.upper_seq);

        if upper_seq == 0 || path_nodes.is_empty() || path_node_seqs.is_empty() {
            return Err(Error::new("corrupt-session", 503));
        }

        // Slice raw bytes at the last `\n` BEFORE UTF-8 decoding so any uncommitted torn tail
        // (even a split multi-byte UTF-8 character from an active peer writer) is safely ignored!
        let complete_end = raw_bytes
            .iter()
            .rposition(|&b| b == b'\n')
            .map_or(0, |idx| idx + 1);
        let raw_text = std::str::from_utf8(&raw_bytes[..complete_end])
            .map_err(|_| Error::new("corrupt-session", 503))?;
        let raw_lines: Vec<&str> = raw_text.split('\n').filter(|l| !l.is_empty()).collect();
        if (raw_lines.len() as u64) < upper_seq {
            return Err(Error::new("corrupt-session", 503));
        }

        let mut prefix_rows: Vec<(u64, Vec<Value>)> = Vec::with_capacity(upper_seq as usize);
        for (idx_0, line) in raw_lines.into_iter().take(upper_seq as usize).enumerate() {
            let parsed: Value =
                serde_json::from_str(line).map_err(|_| Error::new("corrupt-session", 503))?;
            let expected_seq = idx_0 as u64 + 1;
            if parsed["seq"].as_u64() != Some(expected_seq) {
                return Err(Error::new("corrupt-session", 503));
            }
            let changes = parsed["changes"]
                .as_array()
                .ok_or_else(|| Error::new("corrupt-session", 503))?
                .clone();
            prefix_rows.push((expected_seq, changes));
        }

        // Collect visible turns, referenced responseRefs, and per-seq branch visibility across
        // `1..=upper_seq` so post-rewind / post-rebind / consecutive sideband/probe accounting rows
        // on the visible branch are preserved while dead-branch accounting rows are excluded!
        let visible_node_set: HashSet<&str> = path_nodes.iter().map(String::as_str).collect();
        let mut visible_turns: HashSet<String> = HashSet::new();
        let mut visible_response_refs: HashSet<String> = HashSet::new();
        let mut seq_branch_visible: HashMap<u64, bool> = HashMap::with_capacity(prefix_rows.len());
        let mut last_seen_node_visible = true;
        for (seq, changes) in &prefix_rows {
            for ch in changes {
                let Some(id) = ch["id"].as_str() else {
                    continue;
                };
                let val = &ch["value"];
                if id == CURRENT_KEY
                    && let Some(head) = val["head"].as_str()
                {
                    last_seen_node_visible = visible_node_set.contains(head);
                }
                if let Some(suffix) = id.strip_prefix(NODE_PREFIX) {
                    let nid = val["nodeId"].as_str().unwrap_or(suffix);
                    last_seen_node_visible = visible_node_set.contains(nid);
                }
            }
            seq_branch_visible.insert(*seq, last_seen_node_visible);

            if !path_node_seqs.contains(seq) {
                continue;
            }
            for ch in changes {
                let Some(id) = ch["id"].as_str() else {
                    continue;
                };
                let val = &ch["value"];
                if parse_turn_key(id).is_some()
                    && let Some(tid) = val["turnId"].as_str()
                {
                    visible_turns.insert(tid.to_owned());
                }
                if let Some(rref) = val["responseRef"].as_str() {
                    visible_response_refs.insert(rref.to_owned());
                }
            }
        }

        let mut included_accounting_req_refs: HashSet<String> = HashSet::new();
        let mut filtered_rows: Vec<(u64, Vec<Value>)> = Vec::new();
        for (seq, changes) in prefix_rows {
            if path_node_seqs.contains(&seq) {
                filtered_rows.push((seq, changes));
                continue;
            }
            let is_accounting = !changes.is_empty()
                && changes.iter().all(|ch| {
                    ch["id"].as_str().is_some_and(|id| {
                        id.starts_with("request:") || id.starts_with("attempt:")
                    })
                });
            if !is_accounting {
                continue;
            }
            let mut batch_req_refs: Vec<String> = Vec::new();
            let mut belongs_to_visible = true;
            for ch in &changes {
                let id = ch["id"].as_str().unwrap_or_default();
                let Some(req_ref) = id.strip_prefix("request:") else {
                    continue;
                };
                let val = &ch["value"];
                let ok = if visible_response_refs.contains(req_ref) {
                    true
                } else if let Some(tid) = val["turnId"]
                    .as_str()
                    .or_else(|| val["owner"]["turnId"].as_str())
                {
                    visible_turns.contains(tid)
                } else {
                    let snap_seq = val["owner"]["snapshotSeq"].as_u64();
                    snap_seq.map_or_else(
                        || seq_branch_visible.get(&seq).copied().unwrap_or(false),
                        |s| s <= upper_seq && seq_branch_visible.get(&s).copied().unwrap_or(false),
                    )
                };
                if ok {
                    batch_req_refs.push(req_ref.to_owned());
                } else {
                    belongs_to_visible = false;
                }
            }
            if belongs_to_visible {
                for ch in &changes {
                    let id = ch["id"].as_str().unwrap_or_default();
                    let Some(rest) = id.strip_prefix("attempt:") else {
                        continue;
                    };
                    let req_ref = rest.rsplit_once(':').map_or(rest, |(r, _)| r);
                    let val = &ch["value"];
                    let ok = if visible_response_refs.contains(req_ref)
                        || included_accounting_req_refs.contains(req_ref)
                        || batch_req_refs.iter().any(|r| r == req_ref)
                    {
                        true
                    } else if let Some(tid) = val["turnId"]
                        .as_str()
                        .or_else(|| val["owner"]["turnId"].as_str())
                    {
                        visible_turns.contains(tid)
                    } else {
                        false
                    };
                    if !ok {
                        belongs_to_visible = false;
                        break;
                    }
                }
            }
            if belongs_to_visible {
                included_accounting_req_refs.extend(batch_req_refs);
                filtered_rows.push((seq, changes));
            }
        }

        if filtered_rows.is_empty() {
            return Err(Error::new("corrupt-session", 503));
        }

        let old_seqs: Vec<u64> = filtered_rows.iter().map(|(s, _)| *s).collect();
        let seq_map: HashMap<u64, u64> = old_seqs
            .iter()
            .enumerate()
            .map(|(i, &s)| (s, i as u64 + 1))
            .collect();
        let remap_seq = |s: u64| -> u64 {
            if s == 0 {
                return 0;
            }
            if let Some(&hit) = seq_map.get(&s) {
                return hit;
            }
            let mut mapped = 1u64;
            for (i, &old_s) in old_seqs.iter().enumerate() {
                if old_s <= s {
                    mapped = i as u64 + 1;
                } else {
                    break;
                }
            }
            mapped
        };

        let fork_branch_id = new_ref();
        let root_conv_key = format!("{CONVERSATION_PREFIX}main");

        let mut node_depth = 0u64;
        let mut prev_node_id: Option<String> = None;
        let mut root_node_id: Option<String> = None;
        let mut root_node_seq = 1u64;
        let mut last_node_batch_idx: Option<usize> = None;

        let mut rewritten_batches: Vec<(u64, Vec<Value>)> = Vec::with_capacity(filtered_rows.len());
        for (i, (_old_seq, changes)) in filtered_rows.into_iter().enumerate() {
            let new_seq = i as u64 + 1;
            let mut batch_node_id: Option<String> = None;
            let mut out_changes: Vec<Value> = Vec::new();
            for ch in changes {
                let Some(id) = ch["id"].as_str().map(str::to_owned) else {
                    continue;
                };
                let mut val = ch["value"].clone();
                if val.is_null()
                    || id.starts_with(BRANCH_PREFIX)
                    || id == CURRENT_KEY
                    || id.starts_with("rewind:")
                    || id.starts_with("rewind-op:")
                {
                    continue;
                }
                if id.starts_with(POINT_PREFIX) {
                    if let Some(nid) = val["nodeId"].as_str()
                        && !visible_node_set.contains(nid)
                    {
                        continue;
                    }
                    out_changes.push(json!({"id": id, "value": val}));
                    continue;
                }
                if let Some(suffix) = id.strip_prefix(NODE_PREFIX) {
                    let nid = val["nodeId"]
                        .as_str()
                        .unwrap_or(suffix)
                        .to_owned();
                    node_depth += 1;
                    val["seq"] = json!(new_seq);
                    val["depth"] = json!(node_depth);
                    val["parent"] = match &prev_node_id {
                        Some(p) => json!(p),
                        None => Value::Null,
                    };
                    if root_node_id.is_none() {
                        root_node_id = Some(nid.clone());
                        root_node_seq = new_seq;
                    }
                    prev_node_id = Some(nid.clone());
                    batch_node_id = Some(nid);
                    last_node_batch_idx = Some(i);
                    out_changes.push(json!({"id": id, "value": val}));
                    continue;
                }
                if id.starts_with("request:") && val.is_object() {
                    if let Some(owner) = val.get_mut("owner").and_then(Value::as_object_mut) {
                        if let Some(ss) = owner.get("snapshotSeq").and_then(Value::as_u64) {
                            owner.insert("snapshotSeq".to_owned(), json!(remap_seq(ss)));
                        }
                        if owner.contains_key("branchId") {
                            owner.insert("branchId".to_owned(), json!(fork_branch_id));
                        }
                    }
                    out_changes.push(json!({"id": id, "value": val}));
                    continue;
                }
                if id == SESSION_META_KEY && val.is_object() {
                    val["sessionId"] = json!(new_sid);
                    if let Some(ref m) = opts.metadata {
                        val["metadata"] = m.clone();
                    }
                    out_changes.push(json!({"id": id, "value": val}));
                    continue;
                }
                if id.starts_with(CONVERSATION_PREFIX) && val.is_object() {
                    val["activeBranchId"] = json!(fork_branch_id);
                    if id == root_conv_key
                        && let Some(ref m) = opts.metadata
                    {
                        val["metadata"] = m.clone();
                    }
                    out_changes.push(json!({"id": id, "value": val}));
                    continue;
                }
                if id.starts_with("interaction:") && val.is_object() {
                    if val.get("sessionId").is_some() {
                        val["sessionId"] = json!(new_sid);
                    }
                    out_changes.push(json!({"id": id, "value": val}));
                    continue;
                }
                if parse_compaction_key(&id).is_some() && val.is_object() {
                    if let Some(cs) = val.get("coveredThroughSeq").and_then(Value::as_u64) {
                        val["coveredThroughSeq"] = json!(remap_seq(cs));
                    }
                    if let Some(ss) = val.get("snapshotSeq").and_then(Value::as_u64) {
                        val["snapshotSeq"] = json!(remap_seq(ss));
                    }
                    if val.get("branchId").is_some() {
                        val["branchId"] = json!(fork_branch_id);
                    }
                    out_changes.push(json!({"id": id, "value": val}));
                    continue;
                }
                if parse_task_board_key(&id).is_some() && val.is_object() {
                    if let Some(ls) = val.get("lastUpdatedCommitSeq").and_then(Value::as_u64) {
                        val["lastUpdatedCommitSeq"] = json!(remap_seq(ls));
                    }
                    out_changes.push(json!({"id": id, "value": val}));
                    continue;
                }
                if parse_turn_key(&id).is_some() && val.is_object() {
                    if val.get("branchId").is_some() {
                        val["branchId"] = json!(fork_branch_id);
                    }
                    out_changes.push(json!({"id": id, "value": val}));
                    continue;
                }
                if id.starts_with("directive:") && val.is_object() {
                    if let Some(cs) = val.get("commitSeq").and_then(Value::as_u64) {
                        val["commitSeq"] = json!(remap_seq(cs));
                    }
                    out_changes.push(json!({"id": id, "value": val}));
                    continue;
                }
                if id.contains(":event-req:") && val.is_object() {
                    if let Some(cs) = val.pointer("/receipt/commitSeq").and_then(Value::as_u64) {
                        val["receipt"]["commitSeq"] = json!(remap_seq(cs));
                    }
                    out_changes.push(json!({"id": id, "value": val}));
                    continue;
                }
                out_changes.push(json!({"id": id, "value": val}));
            }
            if let (Some(r_nid), Some(b_nid)) = (&root_node_id, &batch_node_id) {
                out_changes.push(json!({
                    "id": format!("{BRANCH_PREFIX}{fork_branch_id}"),
                    "value": {
                        "branchId": fork_branch_id,
                        "head": b_nid,
                        "baseHead": r_nid,
                        "createdSeq": root_node_seq,
                    }
                }));
                out_changes.push(json!({
                    "id": CURRENT_KEY,
                    "value": {
                        "branchId": fork_branch_id,
                        "head": b_nid,
                    }
                }));
            }
            rewritten_batches.push((new_seq, out_changes));
        }

        let Some(node_batch_idx) = last_node_batch_idx else {
            return Err(Error::new("corrupt-session", 503));
        };

        // Reconcile effective `session:meta` (`limitOverrides` across rewind) and `binding`
        // (across standalone `rebind()` or `rewind`) onto the LAST `timeline:node:*` batch
        // (NEVER contaminating trailing `request:*`/`attempt:*` accounting-only batches! `[P1-3]`).
        let mut effective_meta: Option<Value> = None;
        let mut effective_convs: BTreeMap<String, Value> = BTreeMap::new();
        let mut effective_binding: Option<Value> = None;
        for (_, batch_changes) in &rewritten_batches {
            for ch in batch_changes {
                let Some(id) = ch["id"].as_str() else {
                    continue;
                };
                if id == SESSION_META_KEY && ch["value"].is_object() {
                    effective_meta = Some(ch["value"].clone());
                } else if id.starts_with(CONVERSATION_PREFIX) {
                    if ch["value"].is_object() {
                        effective_convs.insert(id.to_owned(), ch["value"].clone());
                    } else {
                        effective_convs.remove(id);
                    }
                } else if id == BINDING_KEY && ch["value"].is_object() {
                    effective_binding = Some(ch["value"].clone());
                }
            }
        }

        if let Some((_, node_batch_changes)) = rewritten_batches.get_mut(node_batch_idx) {
            if let Some(ref lim) = cut.live_limit_overrides
                && let Some(mut meta) = effective_meta
            {
                if meta.get("limitOverrides") != Some(lim) {
                    meta["limitOverrides"] = lim.clone();
                    node_batch_changes.retain(|c| c["id"].as_str() != Some(SESSION_META_KEY));
                    node_batch_changes.push(session_meta_change(meta.clone()));
                }
                effective_meta = Some(meta);
            }

            let desired_binding = if opts.point_id.is_none() {
                cut.live_binding
            } else if cut.src_is_compatible {
                let f_root_pid = effective_meta
                    .as_ref()
                    .and_then(|m| m["rootProfileId"].as_str())
                    .unwrap_or_default();
                let mut f_extra: Vec<String> = effective_convs
                    .values()
                    .filter_map(|v| v["profileKey"].as_str().map(str::to_owned))
                    .collect::<HashSet<_>>()
                    .into_iter()
                    .collect();
                f_extra.sort();
                let f_hash = compute_session_implementation_hash(
                    f_root_pid,
                    &surface_for_fork.profiles,
                    &surface_for_fork.providers,
                    &surface_for_fork.core_tools,
                    surface_for_fork.workspace_instructions.as_deref(),
                    &f_extra,
                );
                Some(binding_record(&f_hash, &now()))
            } else {
                None
            };

            if let Some(next_b) = desired_binding
                && effective_binding.as_ref() != Some(&next_b)
            {
                node_batch_changes.retain(|c| c["id"].as_str() != Some(BINDING_KEY));
                node_batch_changes.push(json!({"id": BINDING_KEY, "value": next_b}));
            }
        }

        let required_artifact_files = collect_required_artifact_files(&rewritten_batches);
        let mut serialized = String::new();
        for (seq, changes) in &rewritten_batches {
            if changes.is_empty() {
                return Err(Error::new("corrupt-session", 503));
            }
            let line = serde_json::to_string(&json!({
                "version": 1,
                "seq": seq,
                "changes": changes,
            }))
            .map_err(|_| Error::new("storage-failed", 503))?;
            if line.len() + 1 > MAX_JOURNAL_RECORD_BYTES {
                return Err(Error::new("record-too-large", 413));
            }
            serialized.push_str(&line);
            serialized.push('\n');
        }
        let referenced_digests = collect_referenced_hex_digests(&serialized);

        // Re-validate server open state, non-closing dest, and destination uniqueness
        // immediately before touching destination disk / acquiring destination lock.
        {
            let lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
            if lc.closed {
                return Err(Error::new("server-closed", 503));
            }
            if lc.closing.contains(&new_sid) {
                return Err(self.transitioning_error(&new_sid));
            }
        }
        if self
            .open_sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(&new_sid)
            || dest_paths.journal_path.exists()
        {
            return Err(Error::new("session-already-exists", 409)
                .with_details(json!({"sessionId": new_sid})));
        }

        // Acquire destination lock and keep it across artifact copy, journal write, AND opening!
        let (dest_lock, dest_dir_created) =
            if self.storage.lock_scope == StorageLockScope::Session {
                let (lk, created) = self.acquire_new_session_lock(&dest_paths)?;
                (Some(lk), created)
            } else {
                let created = dest_paths.session_dir.as_ref().is_some_and(|d| !d.exists());
                (None, created)
            };

        let dest_journal_dir = dest_paths
            .journal_path
            .parent()
            .unwrap_or(&self.sessions_root);
        let tmp_jsonl = dest_journal_dir.join(format!(".fork-{new_sid}-{}.tmp", new_ref()));

        let write_res = (|| -> io::Result<()> {
            fs::create_dir_all(dest_journal_dir)?;
            copy_fork_artifacts(
                &source_paths,
                &dest_paths,
                &required_artifact_files,
                &referenced_digests,
            )?;
            if source_paths.skills_path.is_file() {
                let skill_bytes = fs::read(&source_paths.skills_path)?;
                let tmp_skills = dest_journal_dir.join(format!(".fork-skills-{}.tmp", new_ref()));
                let mut sf = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&tmp_skills)?;
                sf.write_all(&skill_bytes)?;
                sf.sync_all()?;
                drop(sf);
                if let Err(err) = fs::rename(&tmp_skills, &dest_paths.skills_path) {
                    let _ = fs::remove_file(&tmp_skills);
                    return Err(err);
                }
            }
            // Release source lock immediately after artifacts & skills snapshot are linked/copied.
            if let Some(mut slk) = source_lock.take() {
                slk.close();
            }
            let mut f = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&tmp_jsonl)?;
            f.write_all(serialized.as_bytes())?;
            f.sync_all()?;
            drop(f);
            fs::rename(&tmp_jsonl, &dest_paths.journal_path)?;
            #[cfg(unix)]
            if let Ok(dir_f) = File::open(dest_journal_dir) {
                let _ = dir_f.sync_all();
            }
            Ok(())
        })();

        // Ensure source lock is released even on error.
        if let Some(mut slk) = source_lock.take() {
            slk.close();
        }

        if write_res.is_err() {
            let _ = fs::remove_file(&tmp_jsonl);
            locked_cleanup_session_paths(
                &self.sessions_root,
                &dest_paths,
                dest_lock,
                dest_dir_created,
            );
            return Err(Error::new("storage-failed", 503));
        }

        // Open and attach destination session INSIDE the rollback boundary while STILL holding `dest_lock`!
        let (session, registered) = match self.open_journal_and_build_session(&new_sid, &dest_paths)
        {
            Ok(pair) => pair,
            Err(err) => {
                locked_cleanup_session_paths(
                    &self.sessions_root,
                    &dest_paths,
                    dest_lock,
                    dest_dir_created,
                );
                return Err(err);
            }
        };

        // Atomically hand off `dest_lock` directly into `session_locks` without releasing in between!
        let dest_ident = file_identity(&dest_paths.journal_path);
        if let Err((err, returned_lock)) =
            self.register_opened_session(&new_sid, &session, &registered, dest_lock, dest_ident)
        {
            // `registered` is still false -> `session.close()` will NOT invoke host callbacks.
            session.close().await;
            locked_cleanup_session_paths(
                &self.sessions_root,
                &dest_paths,
                returned_lock,
                dest_dir_created,
            );
            return Err(err);
        }
        Ok(session)
    }

    /// Single atomic hot-update entry point for providers, profiles, default_profile_id,
    /// core `registered_tools`, dynamic `tool_groups`, `workspace_instructions`, and optional
    /// two-phase `refresh_open_session_skills`.
    ///
    /// Strict deadlock-free lock order:
    /// `update_mutex` -> `lifecycle` (`surface_updating = true`, wait `opening_sessions == 0`)
    /// -> snapshot open sessions & drop `lifecycle` -> acquire all open sessions' `Session.state`
    /// in ascending `session_id` order -> validate & stage skills -> brief `surface.write()` swap
    /// (never acquiring any session lock inside write lock!) -> sync `BINDING_KEY` for compatible
    /// sessions & commit staged skills -> release locks & emit `tools_changed`.
    pub async fn update_surface(&self, patch: UpdateSurfacePatch) -> Result<UpdateSurfaceResult> {
        check_not_reentrant()?;
        self.ensure_open()?;

        let _upd_mutex = self.update_mutex.lock().await;

        // Acquire `surface_updating = true` and drain all concurrently opening sessions.
        let _upd_guard = {
            let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
            if lc.closed {
                return Err(Error::new("server-closed", 503));
            }
            lc.surface_updating = true;
            lc.active_ops += 1;
            SurfaceUpdateGuard {
                lifecycle: &self.lifecycle,
                notify: &self.lifecycle_notify,
            }
        };
        loop {
            let mut notified = pin!(self.lifecycle_notify.notified());
            notified.as_mut().enable();
            let ready = {
                let lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                if lc.closed {
                    return Err(Error::new("server-closed", 503));
                }
                lc.opening_sessions == 0
            };
            if ready {
                break;
            }
            notified.await;
        }

        // Snapshot open sessions sorted strictly in ascending ASCII `session_id` order,
        // then drop `open_sessions` lock BEFORE acquiring any `Session.state` lock!
        let mut sessions_sorted: Vec<(String, Arc<Session>)> = {
            let open = self
                .open_sessions
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            open.iter()
                .filter(|(_, s)| !s.is_closing())
                .map(|(id, s)| (id.clone(), Arc::clone(s)))
                .collect()
        };
        sessions_sorted.sort_by(|a, b| a.0.cmp(&b.0));

        // Lock all open sessions' commit mutexes in ascending `session_id` order.
        let mut locked_sessions: Vec<(&str, &Arc<Session>, std::sync::MutexGuard<'_, crate::session::session::SessionState>)> =
            Vec::with_capacity(sessions_sorted.len());
        for (sid, sess) in &sessions_sorted {
            let guard = sess.lock_state_raw();
            if guard.closed || sess.is_closing() {
                drop(guard);
                continue;
            }
            locked_sessions.push((sid.as_str(), sess, guard));
        }

        let old_snap = self.surface_snapshot();

        // Validate & assemble candidate snapshot on a copy without mutating `self.surface`.
        let next_providers: Vec<Value> = match patch.providers {
            Some(p) => p,
            None => old_snap.providers.values().cloned().collect(),
        };
        let next_profiles: Vec<ProfileDefinition> = match patch.profiles {
            Some(p) => p,
            None => old_snap.profiles.values().cloned().collect(),
        };
        let next_default_profile_id: Option<String> = match patch.default_profile_id {
            Some(opt) => opt,
            None => old_snap.default_profile_id.clone(),
        };
        let next_static_reg_tools: Vec<ToolDefinition> = match patch.registered_tools {
            Some(t) => t,
            None => old_snap.static_registered_tools.values().cloned().collect(),
        };
        let mut next_raw_groups: BTreeMap<String, ToolGroupUpdate> = old_snap
            .tool_groups
            .iter()
            .map(|(gid, grp)| {
                (
                    gid.clone(),
                    ToolGroupUpdate {
                        tools: grp.tools.values().cloned().collect(),
                        kind: Some(grp.kind.clone()),
                        delivery: grp.delivery,
                        enabled: Some(grp.enabled),
                    },
                )
            })
            .collect();
        if let Some(delta_groups) = patch.tool_groups {
            for (gid, opt_upd) in delta_groups {
                if gid == DEFAULT_TOOL_GROUP || !valid_tool_group(&gid) {
                    return Err(Error::new("invalid-tool", 400).with_details(json!({
                        "field": "toolGroups",
                        "group": gid,
                        "reason": "invalid-group-id",
                    })));
                }
                match opt_upd {
                    None => {
                        next_raw_groups.remove(&gid);
                    }
                    Some(upd) => {
                        next_raw_groups.insert(gid, upd);
                    }
                }
            }
        }
        let next_workspace_instructions: Option<String> = match patch.workspace_instructions {
            Some(opt) => opt,
            None => old_snap.workspace_instructions.clone(),
        };

        let mut candidate = build_surface_snapshot(
            old_snap.generation,
            &next_providers,
            next_profiles,
            next_default_profile_id,
            old_snap.startup_mcp_tools.clone(),
            next_static_reg_tools,
            next_raw_groups,
            next_workspace_instructions,
        )?;

        // Full-branch referential integrity checks across EVERY open session (no orphan_model_policy; always reject).
        for (sid, _, st) in &locked_sessions {
            let mut ref_profiles: BTreeSet<String> = BTreeSet::new();
            let mut ref_models: BTreeSet<(String, String)> = BTreeSet::new();
            let mut conv_profile_by_id: HashMap<String, String> = HashMap::new();

            st.journal.for_each_batch_change(|_seq, id, val| {
                if !val.is_object() {
                    return;
                }
                if id == SESSION_META_KEY {
                    if let Some(rpid) = val["rootProfileId"].as_str()
                        && !rpid.is_empty()
                    {
                        ref_profiles.insert(rpid.to_owned());
                    }
                } else if id.starts_with(CONVERSATION_PREFIX) {
                    let pk = val["profileKey"].as_str().unwrap_or_default();
                    if !pk.is_empty() {
                        ref_profiles.insert(pk.to_owned());
                        if let Some(cid) = val["conversationId"].as_str() {
                            conv_profile_by_id.insert(cid.to_owned(), pk.to_owned());
                        }
                    }
                    if let Some(m) = val.pointer("/activeBinding/model").and_then(Value::as_str)
                        && !m.is_empty()
                    {
                        ref_models.insert((pk.to_owned(), m.to_owned()));
                    }
                }
            });

            // Also include live in-flight `conversation_spawn` target profile reservations!
            for pid in st.pending_spawn_profiles.values() {
                if !pid.is_empty() {
                    ref_profiles.insert(pid.clone());
                }
            }

            // Include all queued `PendingDirective` target models on the live branch!
            for (id, val) in st.journal.records() {
                if let Some((cid, _)) = parse_pending_directive_key(id)
                    && val.is_object()
                    && val["status"].as_str() == Some("queued")
                {
                    let pk = st
                        .get_conversation(cid)
                        .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                        .or_else(|| conv_profile_by_id.get(cid).cloned())
                        .unwrap_or_default();
                    if let Some(m) = val.pointer("/nextBinding/model").and_then(Value::as_str)
                        && !m.is_empty()
                    {
                        ref_models.insert((pk.clone(), m.to_owned()));
                    }
                    if let Some(behaviors) = val["behaviors"].as_array() {
                        for b in behaviors {
                            if b["type"].as_str() == Some("model")
                                && let Some(m) = b["model"].as_str()
                                && !m.is_empty()
                            {
                                ref_models.insert((pk.clone(), m.to_owned()));
                            }
                        }
                    }
                }
            }

            for pid in &ref_profiles {
                if old_snap.profiles.contains_key(pid) && !candidate.profiles.contains_key(pid) {
                    return Err(Error::new("surface-in-use", 409).with_details(json!({
                        "sessionId": sid,
                        "profileId": pid,
                    })));
                }
            }

            for (pk, mkey) in &ref_models {
                if lookup_catalog_model(&old_snap.providers, mkey).is_ok()
                    && lookup_catalog_model(&candidate.providers, mkey).is_err()
                {
                    return Err(Error::new("model-in-use", 409).with_details(json!({
                        "sessionId": sid,
                        "model": mkey,
                    })));
                }
                if let (Some(old_prof), Some(new_prof)) =
                    (old_snap.profiles.get(pk), candidate.profiles.get(pk))
                {
                    let old_allowed = match &old_prof.models.allowed {
                        Some(list) => list.iter().any(|m| m == mkey),
                        None => mkey == &old_prof.models.default,
                    };
                    let new_allowed = match &new_prof.models.allowed {
                        Some(list) => list.iter().any(|m| m == mkey),
                        None => mkey == &new_prof.models.default,
                    };
                    if old_allowed && !new_allowed {
                        return Err(Error::new("model-in-use", 409).with_details(json!({
                            "sessionId": sid,
                            "profileId": pk,
                            "model": mkey,
                            "reason": "outside-profile-allowed-models",
                        })));
                    }
                }
            }
        }

        // Canonical descriptor equality vs handler closure identity decoupling (design.md §4.2 #2).
        let desc_equal =
            canonical_surface_descriptor(&old_snap) == canonical_surface_descriptor(&candidate);
        let handlers_equal = desc_equal && surface_handlers_equal(&old_snap, &candidate);

        if desc_equal && handlers_equal && !patch.refresh_open_session_skills {
            return Ok(UpdateSurfaceResult {
                generation: old_snap.generation,
                changed: false,
                retired: Box::pin(async {}),
                skills_refreshed: false,
                binding_failures: BTreeMap::new(),
                skill_refresh_failures: BTreeMap::new(),
            });
        }

        let changed = !desc_equal;
        let next_generation = if changed {
            old_snap.generation + 1
        } else {
            old_snap.generation
        };
        candidate.generation = next_generation;
        let new_snap = Arc::new(candidate);

        // Phase 1 of `refresh_open_session_skills` BEFORE swapping snapshot:
        // Unconditionally validate ALL profiles in `new_snap.profiles` strictly, then stage
        // `.skills-<ref>.tmp` + `fsync` for every non-orphan open session (skipping read-only
        // orphan sessions whose referenced profile is absent from `new_snap.profiles` so their
        // historical `skills.json` is preserved!).
        let mut staged_skills: Vec<
            Option<(PathBuf, crate::core::model::skill_catalog::LoadedSkillSnapshot)>,
        > = vec![None; locked_sessions.len()];
        let mut staged_count = 0usize;
        if patch.refresh_open_session_skills {
            let all_pids: Vec<String> = new_snap.profiles.keys().cloned().collect();
            collect_skill_snapshot_strict(&new_snap.profiles, &all_pids)?;

            let mut created_tmps: Vec<PathBuf> = Vec::new();
            for (idx, (_, sess, st)) in locked_sessions.iter().enumerate() {
                let records = st.journal.records();
                let mut seeds: Vec<String> = Vec::new();
                if let Some(rpid) = records
                    .get(SESSION_META_KEY)
                    .and_then(|m| m["rootProfileId"].as_str())
                    && !rpid.is_empty()
                {
                    seeds.push(rpid.to_owned());
                }
                for (k, v) in records {
                    if k.starts_with(CONVERSATION_PREFIX)
                        && v.is_object()
                        && let Some(pk) = v["profileKey"].as_str()
                        && !seeds.iter().any(|s| s == pk)
                    {
                        seeds.push(pk.to_owned());
                    }
                }
                if seeds.iter().any(|p| !new_snap.profiles.contains_key(p)) {
                    // Orphan read-only session whose profile was deleted offline: preserve its
                    // historical `skills.json` and in-memory skill snapshot untouched!
                    continue;
                }
                let collected = match collect_skill_snapshot_strict(&new_snap.profiles, &seeds) {
                    Ok(s) => s,
                    Err(err) => {
                        for p in created_tmps {
                            let _ = fs::remove_file(p);
                        }
                        return Err(err);
                    }
                };
                let tmp_path = match stage_skill_snapshot_tmp(sess.skills_path(), &collected) {
                    Ok(p) => p,
                    Err(err) => {
                        for p in created_tmps {
                            let _ = fs::remove_file(p);
                        }
                        return Err(err);
                    }
                };
                created_tmps.push(tmp_path.clone());
                staged_skills[idx] = Some((tmp_path, collected));
                staged_count += 1;
            }
        }

        // Capture pre-update compatibility & per-conversation tool snapshots BEFORE swapping surface.
        let old_eff = EffectiveSurface::from_single(Arc::clone(&old_snap));
        let new_eff = EffectiveSurface::from_single(Arc::clone(&new_snap));
        let mut pre_compatible: Vec<bool> = Vec::with_capacity(locked_sessions.len());
        let mut pre_tool_snaps: Vec<BTreeMap<String, ConversationToolsSnapshot>> =
            Vec::with_capacity(locked_sessions.len());

        for (_, sess, st) in &locked_sessions {
            let info = sess.implementation_info_for_surface_locked(st, &old_snap);
            pre_compatible.push(info["compatible"].as_bool() == Some(true));
            if changed {
                let sess_ov = st.session_overrides();
                let mut cmap = BTreeMap::new();
                for (k, v) in st.journal.records() {
                    if k.starts_with(CONVERSATION_PREFIX)
                        && v.is_object()
                        && v["lifecycle"].as_str() != Some("closed")
                        && let Some(cid) = v["conversationId"].as_str()
                        && let Some(pk) = v["profileKey"].as_str()
                        && let Some(prof) = old_snap.profiles.get(pk)
                    {
                        let has_comp = load_compaction_view(st.journal.records(), cid).is_some();
                        let has_bg = sess.background_tasks().has_active_for_conversation(cid);
                        let eval = evaluate_conversation_tools(
                            &old_eff,
                            prof,
                            v,
                            &sess_ov,
                            &st.memory_overrides,
                            &st.journal,
                            has_comp,
                            has_bg,
                        );
                        cmap.insert(cid.to_owned(), ConversationToolsSnapshot::from_assembled(&eval));
                    }
                }
                pre_tool_snaps.push(cmap);
            } else {
                pre_tool_snaps.push(BTreeMap::new());
            }
        }

        let retired_targets = collect_retired_tool_targets(&old_snap, &new_snap);

        // Brief leaf write lock ONLY to swap the immutable `Arc<HostSurfaceSnapshot>`.
        // NEVER acquire any session lock inside this critical section!
        {
            let mut w = self.surface.write().unwrap_or_else(|e| e.into_inner());
            *w = Arc::clone(&new_snap);
        }

        // Capture linearizable `retired` future while STILL holding all open sessions' commit locks.
        let retired = self.in_flight_tools.retire_matching(&retired_targets);

        // Post-swap per-session actions: sync BINDING_KEY advance (ONLY for previously-compatible
        // sessions!), Phase 2 atomic skill rename, and `tools_changed` watch events.
        let stamp = now();
        let mut binding_failures: BTreeMap<String, String> = BTreeMap::new();
        let mut skill_refresh_failures: BTreeMap<String, String> = BTreeMap::new();
        let mut any_skill_committed = false;

        for (idx, (sid, sess, st)) in locked_sessions.iter_mut().enumerate() {
            if pre_compatible[idx] {
                let info_after = sess.implementation_info_for_surface_locked(st, &new_snap);
                if info_after["compatible"].as_bool() != Some(true)
                    && let Some(new_hash) = info_after["availableHash"].as_str()
                {
                    if let Err(err) = st.journal.append(&[json!({
                        "id": BINDING_KEY,
                        "value": binding_record(new_hash, &stamp),
                    })]) {
                        binding_failures.insert((*sid).to_owned(), err.code);
                    }
                }
            }

            if let Some((tmp_path, new_skill_snap)) = staged_skills[idx].take() {
                match commit_staged_skill_snapshot(&tmp_path, sess.skills_path()) {
                    Ok(()) => {
                        st.skill_snapshot = new_skill_snap;
                        any_skill_committed = true;
                    }
                    Err(err) => {
                        let _ = fs::remove_file(&tmp_path);
                        skill_refresh_failures.insert((*sid).to_owned(), err.code);
                    }
                }
            }

            if changed {
                let sess_ov = st.session_overrides();
                let before_map = &pre_tool_snaps[idx];
                let mut events = Vec::new();
                for (k, v) in st.journal.records() {
                    if k.starts_with(CONVERSATION_PREFIX)
                        && v.is_object()
                        && v["lifecycle"].as_str() != Some("closed")
                        && let Some(cid) = v["conversationId"].as_str()
                        && let Some(pk) = v["profileKey"].as_str()
                        && let Some(prof) = new_snap.profiles.get(pk)
                    {
                        let has_comp = load_compaction_view(st.journal.records(), cid).is_some();
                        let has_bg = sess.background_tasks().has_active_for_conversation(cid);
                        let eval = evaluate_conversation_tools(
                            &new_eff,
                            prof,
                            v,
                            &sess_ov,
                            &st.memory_overrides,
                            &st.journal,
                            has_comp,
                            has_bg,
                        );
                        let after = ConversationToolsSnapshot::from_assembled(&eval);
                        if let Some(before) = before_map.get(cid)
                            && let Some(ev) = compute_tools_changed_event(
                                cid,
                                next_generation,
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
            }
        }

        drop(locked_sessions);
        for (_, sess) in &sessions_sorted {
            sess.notify_state_change();
        }

        let skills_refreshed = patch.refresh_open_session_skills
            && (staged_count == 0 || any_skill_committed);

        Ok(UpdateSurfaceResult {
            generation: next_generation,
            changed,
            retired,
            skills_refreshed,
            binding_failures,
            skill_refresh_failures,
        })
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
            let conns: Vec<Arc<crate::core::tool::mcp::McpConnection>> = std::mem::take(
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

/// Validate `StorageOptions`, Profiles, Providers, Tools, and optional MCP sources, acquire
/// VolumeLock (in `Volume` scope), and return `AgentServer`.
pub fn create_agent_server(opts: AgentServerOptions) -> Result<AgentServer> {
    if opts.data_dir.as_os_str().is_empty() || opts.data_dir.to_string_lossy().trim().is_empty() {
        return Err(
            Error::new("invalid-server-config", 400).with_details(json!({"field": "dataDir"}))
        );
    }
    // Validate declarative storage configuration strictly BEFORE creating any directory or lock.
    validate_storage_options(&opts.storage)?;

    // Convert startup MCP sources (if any) and retain their connections for `AgentServer::close`.
    #[cfg(feature = "mcp")]
    let mut mcp_connections: Vec<Arc<crate::core::tool::mcp::McpConnection>> = Vec::new();
    let mut startup_mcp_tools: BTreeMap<String, ToolDefinition> = BTreeMap::new();
    for source in opts.mcp_sources {
        let converted = crate::definitions::mcp_tool::convert_face(&source)?;
        #[cfg(feature = "mcp")]
        if let Some(conn) = source.connection {
            mcp_connections.push(conn);
        }
        for tdef in converted {
            if startup_mcp_tools.contains_key(&tdef.name) {
                return Err(Error::new("tool-name-conflict", 409).with_details(json!({
                    "tool": tdef.name,
                    "existingGroup": DEFAULT_TOOL_GROUP,
                    "incomingGroup": DEFAULT_TOOL_GROUP,
                })));
            }
            startup_mcp_tools.insert(tdef.name.clone(), tdef);
        }
    }

    // Build and cross-validate the initial immutable `HostSurfaceSnapshot` (generation = 1).
    let initial_surface = build_surface_snapshot(
        1,
        &opts.providers,
        opts.profiles,
        opts.default_profile_id,
        startup_mcp_tools,
        opts.registered_tools,
        opts.tool_groups,
        opts.workspace_instructions,
    )?;

    let sessions_root = sessions_root_of(&opts.data_dir, &opts.storage);
    let mut volume_lock = match opts.storage.lock_scope {
        StorageLockScope::Volume => {
            let mut lk =
                VolumeLock::acquire_with(&opts.data_dir, &opts.storage.lock_file, None, true)?;
            if fs::create_dir_all(&sessions_root).is_err() {
                lk.close();
                return Err(Error::new("storage-failed", 503));
            }
            Some(lk)
        }
        StorageLockScope::Session => {
            fs::create_dir_all(&opts.data_dir).map_err(|_| Error::new("storage-failed", 503))?;
            fs::create_dir_all(&sessions_root).map_err(|_| Error::new("storage-failed", 503))?;
            None
        }
    };

    if let Some(detected) = detect_storage_layout_mismatch(&sessions_root, &opts.storage) {
        if let Some(mut lk) = volume_lock.take() {
            lk.close();
        }
        return Err(
            Error::new("storage-layout-mismatch", 409).with_details(json!({
                "constraint": "storage-layout",
                "expectedLayout": opts.storage.layout.as_str(),
                "detectedLayout": detected.as_str(),
            })),
        );
    }

    let resolve_credential = opts.resolve_credential.unwrap_or_else(|| {
        Arc::new(|_ref: String| Box::pin(async { Ok("dummy-credential".to_owned()) }))
    });

    let (close_done_tx, _) = watch::channel(false);

    Ok(AgentServer {
        data_dir: opts.data_dir,
        storage: opts.storage,
        sessions_root,
        lock: Mutex::new(volume_lock),
        session_locks: Arc::new(Mutex::new(HashMap::new())),
        surface: Arc::new(RwLock::new(Arc::new(initial_surface))),
        update_mutex: tokio::sync::Mutex::new(()),
        in_flight_tools: Arc::new(InFlightToolTracker::new()),
        resolve_credential,
        resolve_spawn_metadata: opts.resolve_spawn_metadata,
        protocol: opts.protocol,
        on_interaction: opts.on_interaction,
        open_sessions: Arc::new(Mutex::new(HashMap::new())),
        #[cfg(feature = "mcp")]
        mcp_connections: Mutex::new(mcp_connections),
        lifecycle: Arc::new(Mutex::new(ServerLifecycle {
            closed: false,
            active_ops: 0,
            opening_sessions: 0,
            surface_updating: false,
            closing: HashSet::new(),
            exclusive_ops: HashSet::new(),
            open_by_identity: HashMap::new(),
            identity_by_session: HashMap::new(),
            deleting_by_identity: HashSet::new(),
        })),
        lifecycle_notify: Arc::new(Notify::new()),
        close_done_tx,
    })
}

#[cfg(all(test, feature = "mcp"))]
mod mcp_tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use serde_json::{Map, Value, json};

    use crate::core::tool::mcp::{
        McpCallResult, McpClient, McpConnection, McpContent, McpDeclaredSource, McpToolListing,
        McpToolPage,
    };
    use crate::definitions::{ProfileOptions, define_mcp_tools, define_profile};
    use crate::errors::Result;
    use crate::server::{AgentServerOptions, create_agent_server};

    struct FakeMcpClient {
        closed: Arc<AtomicBool>,
    }

    impl McpClient for FakeMcpClient {
        fn close(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            let c = Arc::clone(&self.closed);
            Box::pin(async move {
                c.store(true, Ordering::SeqCst);
            })
        }

        fn list_tools(
            &self,
            _cursor: Option<String>,
        ) -> Pin<Box<dyn Future<Output = Result<McpToolPage>> + Send + '_>> {
            Box::pin(async {
                Ok(McpToolPage {
                    tools: vec![],
                    next_cursor: None,
                })
            })
        }

        fn call_tool(
            &self,
            name: &str,
            arguments: Option<Map<String, Value>>,
        ) -> Pin<Box<dyn Future<Output = Result<McpCallResult>> + Send + '_>> {
            let n = name.to_owned();
            Box::pin(async move {
                if n == "fail_op" {
                    return Ok(McpCallResult {
                        is_error: true,
                        content: vec![McpContent::Text("upstream-mcp-boom".to_owned())],
                    });
                }
                let v = arguments
                    .and_then(|m| m.get("x").cloned())
                    .unwrap_or(json!("ok"));
                Ok(McpCallResult {
                    is_error: false,
                    content: vec![McpContent::Text(format!("mcp:{v}"))],
                })
            })
        }
    }

    #[tokio::test]
    async fn mcp_source_error_details_and_agent_server_close_lifecycle() {
        let dir = tempfile::tempdir().unwrap();
        let closed = Arc::new(AtomicBool::new(false));
        let client = Arc::new(FakeMcpClient {
            closed: Arc::clone(&closed),
        });
        let conn = Arc::new(McpConnection {
            source: McpDeclaredSource {
                command: vec!["fake-mcp".into()],
                env: None,
                name_prefix: "ext".into(),
            },
            server_id: "fake".into(),
            client,
            tools: vec![
                McpToolListing {
                    name: "echo_op".into(),
                    description: Some("Echo via MCP".into()),
                    input_schema: Some(json!({"type": "object"})),
                },
                McpToolListing {
                    name: "fail_op".into(),
                    description: Some("Fail via MCP".into()),
                    input_schema: Some(json!({"type": "object"})),
                },
            ],
        });
        let mut src = define_mcp_tools(vec!["fake-mcp".into()], None, "ext").unwrap();
        src.connection = Some(conn);

        let mut p = ProfileOptions::new("main", "MCP test", "prov/fast");
        p.tools = vec!["ext_echo_op".into(), "ext_fail_op".into()];

        let provider = json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_000}],
        });

        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![provider],
        );
        opts.mcp_sources = vec![src];
        let srv = create_agent_server(opts).unwrap();

        // Exercise fail_op directly to verify is_error preserves upstream message in Error.details (P2-3)!
        let surf = srv.surface_snapshot();
        let fail_tool = surf.core_tools.get("ext_fail_op").unwrap();
        let (_, cancel_rx) = tokio::sync::watch::channel(false);
        let ctx = crate::definitions::ToolContext {
            session_id: "s".into(),
            conversation_id: "main".into(),
            parent_conversation_id: None,
            depth: 0,
            profile_key: "main".into(),
            conversation_metadata: None,
            turn_id: "t".into(),
            call_id: "c".into(),
            call_ref: "cr".into(),
            name: "ext_fail_op".into(),
            cancel: cancel_rx,
            heartbeat: None,
            expires_at: None,
            report_progress: None,
            ready: None,
        };
        let err = (fail_tool.execute)(json!({}), ctx).await.unwrap_err();
        assert_eq!(err.code, "tool-failed");
        assert_eq!(
            err.details.unwrap()["message"],
            json!("upstream-mcp-boom")
        );

        assert!(!closed.load(Ordering::SeqCst));
        srv.close().await;
        assert!(
            closed.load(Ordering::SeqCst),
            "AgentServer::close MUST close retained McpConnection handles (P2-3)"
        );
    }
}
