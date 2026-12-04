//! Lean AgentServer lifecycle: startup, `create_session`, `open_session`, `delete_session`,
//! `list_sessions`, `fork_session` (delegated to `storage::fork`), and single-flight `close`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use serde_json::{Value, json};
use tokio::sync::{Notify, watch};

use crate::definitions::skill::{SkillDefinition, SkillSummary};
use crate::definitions::{
    DEFAULT_TOOL_GROUP, EffortOverride, MaxOutputTokensOverride, McpToolSource, ProfileDefinition,
    ToolDefinition, ToolPoolMode,
};
use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::records::binding::{BINDING_KEY, binding_record};
use crate::records::conversation::{
    ConversationToolPool, SESSION_META_KEY, SESSION_SCHEMA_VERSION, conversation_change,
    session_meta_change, validate_session_schema_version,
};
use crate::records::task_board::{build_initial_task_board, task_board_change};
use crate::runtime::context::selection::resolve_initial_binding;
use crate::runtime::host::commit_with_timeline;
use crate::runtime::interaction::InteractionCallbackFn;
use crate::runtime::tools::registry::child_cap_tools;
use crate::session::{CredentialResolverFn, Session};
use crate::storage::fork::{
    materialize_fork_files, read_file_prefix, resolve_fork_cut, rewrite_fork_journal,
};
use crate::storage::journal_index::{find_last_newline, open_readonly_shared};
use crate::storage::{
    Journal, JournalOpenOptions, StorageLayout, StorageLockScope, StorageOptions, VolumeLock,
    detect_storage_layout_mismatch, file_identity, is_valid_session_id, list_stored_session_ids,
    locked_cleanup_session_paths, sessions_root_of, validate_storage_options,
    verify_readonly_meta_from_file, verify_readonly_meta_from_path,
};
use crate::surface::implementation::{
    check_active_branch_referential_integrity, compute_session_implementation_hash,
    extract_active_branch_seeds,
};
use crate::surface::skills::{
    effective_allowed_skill_ids, effective_default_skill_ids, validate_explicit_skill_ids,
};
use crate::surface::{
    BindingFallbackPhase, BindingFallbackPolicy, EffectiveSurface, HostSurfaceSnapshot,
    InFlightToolTracker, ModelDefaultsSnapshot, ServerToolEntry, SkillLoader, ToolGroupUpdate,
    ToolListFilter, build_surface_snapshot, server_list_skills, server_list_tools,
};
use crate::util::ids::new_ref;
use crate::util::time::now;

use super::lifecycle::{
    CancelOnDrop, ForkDestCleanup, ForkReaderGuard, HeldSessionLockGuard, PendingOpenGuard,
    ServerLifecycle, ServerOpGuard, acquire_existing_session_lock_path,
    acquire_new_session_lock_path,
};
use super::surface_update::{ServerSkillSink, SurfaceCoordinator};

pub use crate::definitions::{
    MetadataOverride, ResolveSpawnFn, SpawnResolution, SpawnResolveContext,
};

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
    /// Server-level registered skills (pure data, host paths stripped).
    /// Mutually exclusive with `skill_loader` (`400 invalid-server-config`).
    pub skills: Vec<SkillDefinition>,
    /// Optional unified in-memory [`SkillLoader`] bound 1-to-1 to this `AgentServer`.
    /// Mutually exclusive with `skills` (`400 invalid-server-config`).
    pub skill_loader: Option<Arc<SkillLoader>>,
    skills_explicitly_set: bool,
    pub workspace_instructions: Option<String>,
    pub resolve_credential: Option<CredentialResolverFn>,
    /// Unified child spawn resolution hook (replaces removed `resolve_spawn_metadata`).
    pub resolve_spawn: Option<ResolveSpawnFn>,
    pub protocol: Option<Arc<dyn Protocol>>,
    pub on_interaction: Option<InteractionCallbackFn>,
    /// Open policy governing persisted `(model, effort)` bindings invalidated by `update_surface`,
    /// cold restart, or `rewind` (default: [`BindingFallbackPolicy::Fallback`]).
    pub binding_fallback: BindingFallbackPolicy,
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
            skills: Vec::new(),
            skill_loader: None,
            skills_explicitly_set: false,
            workspace_instructions: None,
            resolve_credential: None,
            resolve_spawn: None,
            protocol: None,
            on_interaction: None,
            binding_fallback: BindingFallbackPolicy::Fallback,
        }
    }

    pub fn with_binding_fallback(mut self, policy: BindingFallbackPolicy) -> Self {
        self.binding_fallback = policy;
        self
    }

    pub fn with_skills(mut self, skills: Vec<SkillDefinition>) -> Self {
        self.skills = skills;
        self.skills_explicitly_set = true;
        self
    }

    pub fn with_skill_loader(mut self, skill_loader: Arc<SkillLoader>) -> Self {
        self.skill_loader = Some(skill_loader);
        self
    }

    pub fn with_resolve_spawn(mut self, resolve_spawn: ResolveSpawnFn) -> Self {
        self.resolve_spawn = Some(resolve_spawn);
        self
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
    /// Optional initial Layer 3 pinned skill IDs (`None` -> `profile.knowledge.default_skills`; `Some(vec![])` clears all).
    pub skills: Option<Vec<String>>,
    /// Optional named preset key in `profile.instruction_presets` (persisted as `activeBinding.instructionPreset`).
    pub instruction_preset: Option<String>,
    /// Optional initial model key override (must be allowed by `profile.models.allowed ?? [default]`).
    pub model: Option<String>,
    /// Optional three-state initial reasoning effort override (`Inherit` / `Clear` / `Set`).
    pub effort: EffortOverride,
    /// Optional three-state initial `maxOutputTokens` override (`Inherit` / `Clear` / `Set`).
    pub max_output_tokens: MaxOutputTokensOverride,
}

impl CreateSessionOptions {
    pub fn new(profile_id: impl Into<String>) -> Self {
        Self {
            profile_id: profile_id.into(),
            ..Default::default()
        }
    }

    pub fn with_skills(mut self, skills: Vec<String>) -> Self {
        self.skills = Some(skills);
        self
    }

    pub fn with_instruction_preset(mut self, preset: impl Into<String>) -> Self {
        self.instruction_preset = Some(preset.into());
        self
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    pub fn with_effort(mut self, effort: impl Into<String>) -> Self {
        self.effort = EffortOverride::Set(effort.into());
        self
    }

    pub fn clear_effort(mut self) -> Self {
        self.effort = EffortOverride::Clear;
        self
    }

    pub fn with_max_output_tokens(mut self, max_output_tokens: u64) -> Self {
        self.max_output_tokens = MaxOutputTokensOverride::Set(max_output_tokens);
        self
    }

    pub fn clear_max_output_tokens(mut self) -> Self {
        self.max_output_tokens = MaxOutputTokensOverride::Clear;
        self
    }
}


/// In-process Solaris Agent host holding volume/session exclusive ownership locks,
/// versioned `HostSurfaceSnapshot`, and Session registry.
pub struct AgentServer {
    pub(super) data_dir: PathBuf,
    pub(super) storage: StorageOptions,
    pub(super) sessions_root: PathBuf,
    pub(super) lock: Mutex<Option<VolumeLock>>,
    pub(super) session_locks: Arc<Mutex<HashMap<String, VolumeLock>>>,
    pub(super) surface: Arc<RwLock<Arc<HostSurfaceSnapshot>>>,
    pub(super) binding_fallback: Arc<BindingFallbackPolicy>,
    pub(super) coordinator: Arc<SurfaceCoordinator>,
    pub(super) skill_loader: Option<Arc<SkillLoader>>,
    pub(super) in_flight_tools: Arc<InFlightToolTracker>,
    pub(super) resolve_credential: CredentialResolverFn,
    pub(super) resolve_spawn: Option<ResolveSpawnFn>,
    pub(super) protocol: Option<Arc<dyn Protocol>>,
    pub(super) on_interaction: Option<InteractionCallbackFn>,
    pub(super) open_sessions: Arc<Mutex<HashMap<String, Arc<Session>>>>,
    #[cfg(feature = "mcp")]
    pub(super) mcp_connections: Mutex<Vec<Arc<crate::runtime::tools::mcp::McpConnection>>>,
    pub(super) lifecycle: Arc<Mutex<ServerLifecycle>>,
    pub(super) lifecycle_notify: Arc<Notify>,
    pub(super) close_done_tx: watch::Sender<bool>,
}

impl AgentServer {
    pub(super) fn surface_snapshot(&self) -> Arc<HostSurfaceSnapshot> {
        Arc::clone(&self.surface.read().unwrap_or_else(|e| e.into_inner()))
    }

    pub fn generation(&self) -> u64 {
        self.surface_snapshot().generation
    }

    /// Zero-side-effect true O(1) cached memory snapshot of current live default models, built-in
    /// 3-tier `fallback_effort` values, allowed model lists, and model capability summaries
    /// (zero disk I/O, zero credentials, cached per `HostSurfaceSnapshot` generation).
    pub fn model_defaults(&self) -> Arc<ModelDefaultsSnapshot> {
        Arc::clone(&self.surface_snapshot().cached_model_defaults)
    }

    /// Read-only enumeration of currently registered tools on this server.
    /// Passing `filter.owner == Some(ToolOwner::System)` returns an empty vector because
    /// built-in system tools are capability-mounted per conversation.
    pub fn list_tools(&self, filter: Option<ToolListFilter>) -> Result<Vec<ServerToolEntry>> {
        self.ensure_open()?;
        let snap = self.surface_snapshot();
        Ok(server_list_tools(&snap, filter.as_ref()))
    }

    /// Read-only list of server-registered skills sorted by `id`, optionally filtered by `prefix`.
    /// Returns `400 invalid-skill-id` if `prefix` violates skill prefix syntax.
    pub fn list_skills(&self, prefix: Option<&str>) -> Result<Vec<SkillSummary>> {
        self.ensure_open()?;
        let snap = self.surface_snapshot();
        server_list_skills(&snap, prefix)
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
            return Err(Error::new("invalid-input", 400)
                .with_details(json!({"field": "metadata", "maxBytes": 16_384})));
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
                    {
                        return Err(Error::new("session-already-exists", 409)
                            .with_details(json!({"sessionId": sid})));
                    }
                    lc.active_ops += 1;
                    lc.opening_sessions += 1;
                    lc.exclusive_ops.insert(sid.clone());
                    Some(ServerOpGuard {
                        lifecycle: Arc::clone(&self.lifecycle),
                        notify: Arc::clone(&self.lifecycle_notify),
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

        if paths.journal_path.exists() {
            return Err(Error::new("session-already-exists", 409)
                .with_details(json!({"sessionId": sid})));
        }

        let surface = self.surface_snapshot();
        let resolved_profile_id = if opts.profile_id.is_empty() {
            surface
                .default_profile_id
                .clone()
                .ok_or_else(|| {
                    Error::new("profile-not-found", 404).with_details(json!({"profileId": ""}))
                })?
        } else {
            opts.profile_id.clone()
        };
        let profile = surface.profiles.get(&resolved_profile_id).ok_or_else(|| {
            Error::new("profile-not-found", 404)
                .with_details(json!({"profileId": resolved_profile_id}))
        })?;
        if profile.retention.as_str() == "ephemeral" {
            return Err(Error::new("invalid-input", 400).with_details(json!({
                "field": "profile",
                "reason": "root-must-be-persistent",
            })));
        }
        if profile.task_board.is_none()
            && opts.initial_tasks.as_ref().is_some_and(|t| !t.is_empty())
        {
            return Err(Error::new("invalid-input", 400).with_details(json!({
                "field": "initialTasks",
                "reason": "task-board-disabled",
            })));
        }
        if let Some(ref preset) = opts.instruction_preset
            && !profile.instruction_presets.contains_key(preset)
        {
            return Err(Error::new("invalid-instruction-preset", 400).with_details(json!({
                "profileId": resolved_profile_id,
                "preset": preset,
            })));
        }
        let (resolved_binding, _, _) = resolve_initial_binding(
            profile,
            &surface.providers,
            opts.model.as_deref(),
            &opts.effort,
            &opts.max_output_tokens,
        )?;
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
        let allowed_live = effective_allowed_skill_ids(profile, &surface.skills);
        let resolved_skills: Vec<String> = match &opts.skills {
            Some(requested) => {
                validate_explicit_skill_ids(requested, &surface.skills, &allowed_live)?
            }
            None => effective_default_skill_ids(profile, &surface.skills),
        };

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
                response_artifacts_dir: Some(paths.artifacts_dir.clone()),
                index_dir: Some(paths.index_dir.clone()),
                read_only: false,
                initial_data: None,
                cancel_flag: None,
            },
        ) {
            Ok(j) => j,
            Err(err) => {
                locked_cleanup_session_paths(&self.sessions_root, &paths, acquired_lock, dir_created);
                return Err(err);
            }
        };

        let mut init_models = vec![profile.models.default.clone()];
        if resolved_binding.model != profile.models.default {
            init_models.push(resolved_binding.model.clone());
        }
        let impl_hash = compute_session_implementation_hash(
            &resolved_profile_id,
            &surface.profiles,
            &surface.providers,
            &surface.core_tools,
            std::slice::from_ref(&resolved_profile_id),
            &init_models,
        );
        let mut meta_rec = json!({
            "schemaVersion": SESSION_SCHEMA_VERSION,
            "sessionId": sid,
            "rootProfileId": resolved_profile_id,
            "rootConversationId": "main",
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
        // Canonical v0.9.0 ActiveBinding: omit `instructions` at birth so Layer 2 resolves
        // `profile.instructions` or `profile.instruction_presets[instructionPreset]` live.
        let mut active_binding = json!({
            "model": resolved_binding.model,
            "allowAskUser": allow_ask,
            "loadedSkills": resolved_skills,
        });
        if let Some(ref preset) = opts.instruction_preset {
            active_binding["instructionPreset"] = json!(preset);
        }
        match resolved_binding.effort {
            Some(Some(ref eff)) => {
                active_binding["effort"] = json!(eff);
            }
            Some(None) => {
                active_binding["effort"] = Value::Null;
            }
            None => {}
        }
        if let Some(mo) = resolved_binding.max_output_tokens {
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
            "stagedEvents": [],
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
            Arc::clone(&self.surface),
            Arc::clone(&self.binding_fallback),
            Arc::clone(&self.in_flight_tools),
            Arc::clone(&self.resolve_credential),
            self.resolve_spawn.clone(),
            self.protocol.clone(),
            self.on_interaction.clone(),
            Some(on_closing),
            Some(on_close),
            false,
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

    /// Open an existing session from disk (warm lazy prefix or cold dense replay on `spawn_blocking`,
    /// with cancellation-safe `PendingOpenGuard` handoff and zero lock-held disk I/O).
    pub async fn open_session(&self, session_id: &str) -> Result<Arc<Session>> {
        let paths = self.paths_for(session_id)?;

        // Wait for any in-flight exclusive op (`open_session`/`create_session`/`delete_session`/`fork_session`)
        // on `session_id` so concurrent dual-open returns the live handle idempotently and concurrent
        // open+delete never resurrects a zombie empty `journal.jsonl`. ZERO disk I/O under locks!
        let op_guard = loop {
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
                if lc.surface_updating || lc.exclusive_ops.contains(session_id) {
                    None
                } else {
                    lc.active_ops += 1;
                    lc.opening_sessions += 1;
                    lc.exclusive_ops.insert(session_id.to_owned());
                    Some(ServerOpGuard {
                        lifecycle: Arc::clone(&self.lifecycle),
                        notify: Arc::clone(&self.lifecycle_notify),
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

        let cancel_flag = Arc::new(AtomicBool::new(false));
        let mut cancel_guard = CancelOnDrop::new(Arc::clone(&cancel_flag));
        let ctx = self.build_context();
        let lock_scope = self.storage.lock_scope;
        let sid = session_id.to_owned();

        let pending = tokio::task::spawn_blocking(move || -> Result<PendingOpenGuard> {
            // Declared FIRST so on any early error return it drops LAST (after `held_lock`).
            let op_guard = op_guard;
            let check_cancelled = || {
                if cancel_flag.load(Ordering::SeqCst) {
                    Err(Error::new("cancelled", 499))
                } else {
                    Ok(())
                }
            };

            check_cancelled()?;
            if !paths.journal_path.is_file() {
                return Err(Error::new("session-not-found", 404)
                    .with_details(json!({"sessionId": sid})));
            }
            // Case-insensitive filesystem alias guard (outside lifecycle lock for stat, brief lock for map check).
            if let Some(ident) = file_identity(&paths.journal_path) {
                let lc = ctx.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                if lc
                    .open_by_identity
                    .get(&ident)
                    .is_some_and(|other| other != &sid)
                {
                    return Err(Error::new("session-already-open", 409).with_details(json!({
                        "constraint": "storage-owner",
                        "sessionId": sid,
                    })));
                }
                if lc.deleting_by_identity.contains(&ident) {
                    return Err(Error::new("session-busy", 409)
                        .with_details(json!({"sessionId": sid})));
                }
            }

            check_cancelled()?;
            let mut held_lock = HeldSessionLockGuard::new(
                if lock_scope == StorageLockScope::Session {
                    Some(acquire_existing_session_lock_path(&paths)?)
                } else {
                    None
                },
            );

            check_cancelled()?;
            verify_readonly_meta_from_path(&paths.journal_path, &sid)?;
            check_cancelled()?;

            let (session, registered) = ctx.open_journal_and_build_session(
                &sid,
                &paths,
                Some(Arc::clone(&cancel_flag)),
                true,
            )?;
            if cancel_flag.load(Ordering::SeqCst) {
                session.close_unregistered_sync();
                return Err(Error::new("cancelled", 499));
            }
            let journal_ident = file_identity(&paths.journal_path);
            Ok(PendingOpenGuard {
                session: Some(session),
                registered,
                lock: held_lock.take(),
                journal_ident,
                fork_cleanup: None,
                op_guard: Some(op_guard),
            })
        })
        .await
        .map_err(|_| Error::new("storage-failed", 503))??;

        cancel_guard.disarm();
        self.commit_pending_open(session_id, pending)
    }

    /// Storage-layer clone of a quiescent session or any historical `pointId` (even across dead branches
    /// or while the source session is currently active/paused on a later turn or held by another process).
    /// All blocking disk I/O runs on `spawn_blocking` with `fork_readers` protecting the source from
    /// concurrent `delete_session` and `PendingOpenGuard` guaranteeing cancellation-safe teardown.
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
            return Err(Error::new("invalid-input", 400)
                .with_details(json!({"field": "metadata", "maxBytes": 16_384})));
        }

        // Acquire `new_sid` exclusivity + `fork_readers[source_session_id]` pin under `lifecycle`
        // with ZERO disk I/O under locks.
        let (op_guard, fork_reader_guard, existing_source) = loop {
            let mut notified = pin!(self.lifecycle_notify.notified());
            notified.as_mut().enable();
            let acquired = {
                let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                if lc.closed {
                    return Err(Error::new("server-closed", 503));
                }
                if opts.point_id.is_none() && lc.closing.contains(source_session_id) {
                    return Err(self.transitioning_error(source_session_id));
                }
                let open = self
                    .open_sessions
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                let raw_src = open.get(source_session_id).cloned();
                if opts.point_id.is_none() && raw_src.as_ref().is_some_and(|s| s.is_closing()) {
                    return Err(self.transitioning_error(source_session_id));
                }
                let src_sess = raw_src.filter(|s| !s.is_closing());
                if src_sess.is_some()
                    && (new_sid == source_session_id || open.contains_key(&new_sid))
                {
                    return Err(Error::new("session-already-exists", 409)
                        .with_details(json!({"sessionId": new_sid})));
                }
                if lc.closing.contains(&new_sid) {
                    return Err(self.transitioning_error(&new_sid));
                }
                if lc.surface_updating
                    || lc.exclusive_ops.contains(&new_sid)
                    || lc.exclusive_ops.contains(source_session_id)
                {
                    None
                } else {
                    // Cold head fork (`point_id.is_none()` on a closed source) acquires the OS
                    // `VolumeLock` on `source_session_id` inside `spawn_blocking`. Hold
                    // `exclusive_ops[source_session_id]` until AFTER `source_lock` is closed so
                    // cancellation or concurrent `open_session`/`fork_session` never collides with
                    // a still-held `source_lock` (`409 session-already-open`).
                    let holds_source_exclusive = opts.point_id.is_none()
                        && src_sess.is_none()
                        && source_session_id != new_sid;
                    lc.active_ops += 1;
                    lc.opening_sessions += 1;
                    lc.exclusive_ops.insert(new_sid.clone());
                    if holds_source_exclusive {
                        lc.exclusive_ops.insert(source_session_id.to_owned());
                    }
                    *lc.fork_readers
                        .entry(source_session_id.to_owned())
                        .or_insert(0) += 1;
                    let guard = ServerOpGuard {
                        lifecycle: Arc::clone(&self.lifecycle),
                        notify: Arc::clone(&self.lifecycle_notify),
                        exclusive_session_id: Some(new_sid.clone()),
                        counts_as_opening: true,
                    };
                    let reader_guard = ForkReaderGuard {
                        lifecycle: Arc::clone(&self.lifecycle),
                        notify: Arc::clone(&self.lifecycle_notify),
                        source_session_id: source_session_id.to_owned(),
                        holds_source_exclusive,
                    };
                    Some((guard, reader_guard, src_sess))
                }
            };
            if let Some(triple) = acquired {
                break triple;
            }
            notified.await;
        };

        let surface_for_fork = self.surface_snapshot();
        let binding_fallback_for_fork = Arc::clone(&self.binding_fallback);
        let cancel_flag = Arc::new(AtomicBool::new(false));
        let mut cancel_guard = CancelOnDrop::new(Arc::clone(&cancel_flag));
        let ctx = self.build_context();
        let lock_scope = self.storage.lock_scope;
        let sessions_root = self.sessions_root.clone();
        let src_sid = source_session_id.to_owned();
        let new_sid_bg = new_sid.clone();
        let point_id = opts.point_id;
        let metadata = opts.metadata;
        let transitioning_new_err = self.transitioning_error(&new_sid);

        let pending = tokio::task::spawn_blocking(move || -> Result<PendingOpenGuard> {
            // Declared FIRST so `op_guard` drops LAST on any error return.
            let op_guard = op_guard;
            let mut fork_reader_guard = Some(fork_reader_guard);
            let check_cancelled = || {
                if cancel_flag.load(Ordering::SeqCst) {
                    Err(Error::new("cancelled", 499))
                } else {
                    Ok(())
                }
            };
            check_cancelled()?;

            let src_compat_and_coverage =
                |records: &BTreeMap<String, Value>,
                 phase: BindingFallbackPhase|
                 -> (bool, HashSet<String>, HashSet<String>) {
                    let src_root_pid = records
                        .get(SESSION_META_KEY)
                        .and_then(|m| m["rootProfileId"].as_str())
                        .unwrap_or_default();
                    let integrity = check_active_branch_referential_integrity(
                        records,
                        &surface_for_fork,
                        &binding_fallback_for_fork,
                        &src_sid,
                        phase,
                    );
                    let (src_seeds, src_models) = extract_active_branch_seeds(
                        records,
                        src_root_pid,
                        Some(&integrity.effective_models),
                    );
                    let src_avail_hash = compute_session_implementation_hash(
                        src_root_pid,
                        &surface_for_fork.profiles,
                        &surface_for_fork.providers,
                        &surface_for_fork.core_tools,
                        &src_seeds,
                        &src_models,
                    );
                    let src_bound_hash = records
                        .get(BINDING_KEY)
                        .and_then(|b| b["boundHash"].as_str())
                        .unwrap_or(&src_avail_hash);
                    let mut covered_seeds: HashSet<String> = src_seeds.into_iter().collect();
                    if !src_root_pid.is_empty() {
                        covered_seeds.insert(src_root_pid.to_owned());
                    }
                    let mut covered_models: HashSet<String> = src_models.into_iter().collect();
                    for pid in &covered_seeds {
                        if let Some(prof) = surface_for_fork.profiles.get(pid) {
                            covered_models.insert(prof.models.default.clone());
                        }
                    }
                    (
                        src_bound_hash == src_avail_hash && integrity.is_ok(),
                        covered_seeds,
                        covered_models,
                    )
                };

            let mut source_lock = HeldSessionLockGuard::new(None);
            let (cut, raw_bytes, fork_phase, dest_is_cold_open) = if let Some(sess) = existing_source {
                if dest_paths.journal_path.exists() {
                    return Err(Error::new("session-already-exists", 409)
                        .with_details(json!({"sessionId": new_sid_bg})));
                }
                let comp_busy = sess.compactor().has_in_flight();
                // ZERO disk I/O inside `with_state`: resolve cut + snapshot offset purely from `working_set`.
                let (cut, snapshot_offset, src_phase, src_cold_drifted) = sess.with_state(|st| {
                    let live_busy =
                        comp_busy || sess.is_busy_locked(st) || !st.pending_spawn_ids.is_empty();
                    let ws = st.journal.working_set();
                    let src_cold_drifted = st.cold_open_drifted;
                    let src_phase = if src_cold_drifted {
                        BindingFallbackPhase::Open
                    } else {
                        BindingFallbackPhase::Execution
                    };
                    let (src_ok, src_seeds, src_models) = src_compat_and_coverage(ws, src_phase);
                    let cut = resolve_fork_cut(
                        &src_sid,
                        point_id.as_deref(),
                        ws,
                        st.journal.is_point_ready(),
                        st.journal.seq(),
                        live_busy,
                        src_ok,
                        src_seeds,
                        src_models,
                    )?;
                    let snapshot_offset = st
                        .journal
                        .row_end_offset(cut.upper_seq)
                        .ok_or_else(|| Error::new("corrupt-session", 503))?;
                    Ok((cut, snapshot_offset, src_phase, src_cold_drifted))
                })?;
                check_cancelled()?;
                let file = match open_readonly_shared(&source_paths.journal_path) {
                    Ok(f) => f,
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {
                        return Err(Error::new("session-not-found", 404)
                            .with_details(json!({"sessionId": src_sid})));
                    }
                    Err(_) => return Err(Error::new("storage-failed", 503)),
                };
                let bytes = read_file_prefix(&file, snapshot_offset)
                    .map_err(|_| Error::new("storage-failed", 503))?;
                (cut, bytes, src_phase, src_cold_drifted)
            } else {
                if !source_paths.journal_path.is_file() {
                    return Err(Error::new("session-not-found", 404)
                        .with_details(json!({"sessionId": src_sid})));
                }
                if let Some(ident) = file_identity(&source_paths.journal_path) {
                    let lc = ctx.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                    if lc
                        .open_by_identity
                        .get(&ident)
                        .is_some_and(|other| other != &src_sid)
                    {
                        return Err(Error::new("session-not-found", 404)
                            .with_details(json!({"sessionId": src_sid})));
                    }
                }
                if lock_scope == StorageLockScope::Session && point_id.is_none() {
                    source_lock = HeldSessionLockGuard::new(Some(
                        acquire_existing_session_lock_path(&source_paths)?,
                    ));
                }
                let file = match open_readonly_shared(&source_paths.journal_path) {
                    Ok(f) => f,
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {
                        return Err(Error::new("session-not-found", 404)
                            .with_details(json!({"sessionId": src_sid})));
                    }
                    Err(_) => return Err(Error::new("storage-failed", 503)),
                };
                let last_nl = find_last_newline(&file)
                    .map_err(|_| Error::new("storage-failed", 503))?;
                verify_readonly_meta_from_file(&file, last_nl, &src_sid)?;
                if new_sid_bg == src_sid
                    || ctx
                        .open_sessions
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .contains_key(&new_sid_bg)
                    || dest_paths.journal_path.exists()
                {
                    return Err(Error::new("session-already-exists", 409)
                        .with_details(json!({"sessionId": new_sid_bg})));
                }
                check_cancelled()?;
                let cloned = file
                    .try_clone()
                    .map_err(|_| Error::new("storage-failed", 503))?;
                let tmp_journal = Journal::open_pinned_readonly(
                    &source_paths.journal_path,
                    cloned,
                    last_nl,
                    JournalOpenOptions {
                        session_id: Some(src_sid.clone()),
                        response_artifacts_dir: Some(source_paths.artifacts_dir.clone()),
                        index_dir: Some(source_paths.index_dir.clone()),
                        read_only: true,
                        initial_data: None,
                        cancel_flag: Some(Arc::clone(&cancel_flag)),
                    },
                )?;
                let ws = tmp_journal.working_set();
                let Some(meta) = ws.get(SESSION_META_KEY) else {
                    return Err(Error::new("corrupt-session", 503));
                };
                if meta["sessionId"].as_str() != Some(src_sid.as_str()) {
                    return Err(Error::new("session-not-found", 404)
                        .with_details(json!({"sessionId": src_sid})));
                }
                validate_session_schema_version(ws)?;
                let (src_ok, src_seeds, src_models) =
                    src_compat_and_coverage(ws, BindingFallbackPhase::Open);
                let cut = resolve_fork_cut(
                    &src_sid,
                    point_id.as_deref(),
                    ws,
                    tmp_journal.is_point_ready(),
                    tmp_journal.seq(),
                    false,
                    src_ok,
                    src_seeds,
                    src_models,
                )?;
                let snapshot_offset = tmp_journal
                    .row_end_offset(cut.upper_seq)
                    .ok_or_else(|| Error::new("corrupt-session", 503))?;
                drop(tmp_journal);
                check_cancelled()?;
                let bytes = read_file_prefix(&file, snapshot_offset)
                    .map_err(|_| Error::new("storage-failed", 503))?;
                (cut, bytes, BindingFallbackPhase::Open, true)
            };

            check_cancelled()?;
            let payload = rewrite_fork_journal(
                &raw_bytes,
                cut,
                &new_sid_bg,
                point_id.as_deref(),
                metadata.as_ref(),
                |f_root_pid, f_convs| {
                    let mut f_seeds: Vec<String> = f_convs
                        .values()
                        .filter_map(|v| v["profileKey"].as_str().map(str::to_owned))
                        .collect::<HashSet<_>>()
                        .into_iter()
                        .collect();
                    f_seeds.sort();
                    let mut f_models: Vec<String> = f_convs
                        .values()
                        .filter_map(|v| {
                            let cid = v["conversationId"].as_str().unwrap_or_default();
                            let pk = v["profileKey"].as_str().unwrap_or_default();
                            if let Some(prof) = surface_for_fork.profiles.get(pk)
                                && let Ok(res) = crate::surface::resolve_binding_with_fallback(
                                    &surface_for_fork,
                                    &binding_fallback_for_fork,
                                    fork_phase,
                                    &new_sid_bg,
                                    cid,
                                    prof,
                                    &v["activeBinding"],
                                )
                            {
                                return Some(res.model);
                            }
                            v.pointer("/activeBinding/model")
                                .and_then(Value::as_str)
                                .map(str::to_owned)
                        })
                        .collect::<HashSet<_>>()
                        .into_iter()
                        .collect();
                    f_models.sort();
                    let f_hash = compute_session_implementation_hash(
                        f_root_pid,
                        &surface_for_fork.profiles,
                        &surface_for_fork.providers,
                        &surface_for_fork.core_tools,
                        &f_seeds,
                        &f_models,
                    );
                    binding_record(&f_hash, &now())
                },
            )?;

            check_cancelled()?;
            {
                let lc = ctx.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                if lc.closed {
                    return Err(Error::new("server-closed", 503));
                }
                if lc.closing.contains(&new_sid_bg) {
                    return Err(transitioning_new_err);
                }
            }
            if ctx
                .open_sessions
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .contains_key(&new_sid_bg)
                || dest_paths.journal_path.exists()
            {
                return Err(Error::new("session-already-exists", 409)
                    .with_details(json!({"sessionId": new_sid_bg})));
            }

            let (dest_lock_opt, dest_dir_created) = if lock_scope == StorageLockScope::Session {
                let (lk, created) = acquire_new_session_lock_path(&dest_paths)?;
                (Some(lk), created)
            } else {
                let created = dest_paths.session_dir.as_ref().is_some_and(|d| !d.exists());
                (None, created)
            };
            let mut dest_lock = HeldSessionLockGuard::new(dest_lock_opt);

            let write_res = materialize_fork_files(
                &sessions_root,
                &source_paths,
                &dest_paths,
                &new_sid_bg,
                &payload,
                || {
                    if let Some(mut slk) = source_lock.take() {
                        slk.close();
                    }
                },
            );
            if let Some(mut slk) = source_lock.take() {
                slk.close();
            }
            // Source reads & artifact copies are complete: release `fork_readers` pin immediately.
            drop(fork_reader_guard.take());

            if let Err(io_err) = write_res {
                locked_cleanup_session_paths(
                    &sessions_root,
                    &dest_paths,
                    dest_lock.take(),
                    dest_dir_created,
                );
                if io_err.kind() == io::ErrorKind::NotFound {
                    return Err(Error::new("artifact-unavailable", 503));
                }
                return Err(Error::new("storage-failed", 503));
            }

            if cancel_flag.load(Ordering::SeqCst) {
                locked_cleanup_session_paths(
                    &sessions_root,
                    &dest_paths,
                    dest_lock.take(),
                    dest_dir_created,
                );
                return Err(Error::new("cancelled", 499));
            }

            let (session, registered) = match ctx.open_journal_and_build_session(
                &new_sid_bg,
                &dest_paths,
                Some(Arc::clone(&cancel_flag)),
                dest_is_cold_open,
            ) {
                Ok(pair) => pair,
                Err(err) => {
                    locked_cleanup_session_paths(
                        &sessions_root,
                        &dest_paths,
                        dest_lock.take(),
                        dest_dir_created,
                    );
                    return Err(err);
                }
            };

            if cancel_flag.load(Ordering::SeqCst) {
                session.close_unregistered_sync();
                locked_cleanup_session_paths(
                    &sessions_root,
                    &dest_paths,
                    dest_lock.take(),
                    dest_dir_created,
                );
                return Err(Error::new("cancelled", 499));
            }

            let dest_ident = file_identity(&dest_paths.journal_path);
            Ok(PendingOpenGuard {
                session: Some(session),
                registered,
                lock: dest_lock.take(),
                journal_ident: dest_ident,
                fork_cleanup: Some(ForkDestCleanup {
                    sessions_root,
                    dest_paths,
                    dir_created: dest_dir_created,
                }),
                op_guard: Some(op_guard),
            })
        })
        .await
        .map_err(|_| Error::new("storage-failed", 503))??;

        cancel_guard.disarm();
        self.commit_pending_open(&new_sid, pending)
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
    if opts.skill_loader.is_some() && (!opts.skills.is_empty() || opts.skills_explicitly_set) {
        return Err(Error::new("invalid-server-config", 400).with_details(json!({
            "reason": "skills-and-skill-loader-mutually-exclusive",
        })));
    }
    if let Some(ref loader) = opts.skill_loader {
        loader.check_bindable()?;
    }
    // Validate declarative storage configuration strictly BEFORE creating any directory or lock.
    validate_storage_options(&opts.storage)?;

    // Convert startup MCP sources (if any) and retain their connections for `AgentServer::close`.
    #[cfg(feature = "mcp")]
    let mut mcp_connections: Vec<Arc<crate::runtime::tools::mcp::McpConnection>> = Vec::new();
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

    // Dry-run validate providers, profiles, tools, and initial skills BEFORE acquiring disk locks
    // or binding `skill_loader` so invalid configs fail fast without side effects.
    let precheck_skills = match opts.skill_loader {
        Some(ref loader) => loader.snapshot(),
        None => opts.skills,
    };
    let initial_surface = build_surface_snapshot(
        1,
        &opts.providers,
        opts.profiles.clone(),
        opts.default_profile_id.clone(),
        startup_mcp_tools.clone(),
        opts.registered_tools.clone(),
        opts.tool_groups.clone(),
        precheck_skills,
        opts.workspace_instructions.clone(),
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

    let surface = Arc::new(RwLock::new(Arc::new(initial_surface)));
    let binding_fallback = Arc::new(opts.binding_fallback);
    let in_flight_tools = Arc::new(InFlightToolTracker::new());
    let open_sessions = Arc::new(Mutex::new(HashMap::new()));
    let lifecycle = Arc::new(Mutex::new(ServerLifecycle {
        closed: false,
        active_ops: 0,
        opening_sessions: 0,
        surface_updating: false,
        closing: HashSet::new(),
        exclusive_ops: HashSet::new(),
        fork_readers: HashMap::new(),
        open_by_identity: HashMap::new(),
        identity_by_session: HashMap::new(),
        deleting_by_identity: HashSet::new(),
    }));
    let lifecycle_notify = Arc::new(Notify::new());
    let coordinator = Arc::new(SurfaceCoordinator {
        surface: Arc::clone(&surface),
        binding_fallback: Arc::clone(&binding_fallback),
        update_mutex: tokio::sync::Mutex::new(()),
        in_flight_tools: Arc::clone(&in_flight_tools),
        open_sessions: Arc::clone(&open_sessions),
        lifecycle: Arc::clone(&lifecycle),
        lifecycle_notify: Arc::clone(&lifecycle_notify),
    });

    // Post-startup atomic 1-to-1 binding: hold `coordinator.update_mutex` while binding `loader`
    // and installing the bind-time snapshot so any concurrent watcher reload waits until generation 1
    // reflects the exact bind-time snapshot (zero TOCTOU!).
    if let Some(ref loader) = opts.skill_loader {
        let _bind_guard = coordinator
            .update_mutex
            .try_lock()
            .expect("fresh SurfaceCoordinator update_mutex is uncontended");
        let sink = ServerSkillSink::new(Arc::downgrade(&coordinator));
        let bind_skills = match loader.bind(sink) {
            Ok(s) => s,
            Err(err) => {
                if let Some(mut lk) = volume_lock.take() {
                    lk.close();
                }
                return Err(err);
            }
        };
        let bound_surface = match build_surface_snapshot(
            1,
            &opts.providers,
            opts.profiles,
            opts.default_profile_id,
            startup_mcp_tools,
            opts.registered_tools,
            opts.tool_groups,
            bind_skills,
            opts.workspace_instructions,
        ) {
            Ok(s) => s,
            Err(err) => {
                loader.unbind();
                if let Some(mut lk) = volume_lock.take() {
                    lk.close();
                }
                return Err(err);
            }
        };
        *surface.write().unwrap_or_else(|e| e.into_inner()) = Arc::new(bound_surface);
    }

    let (close_done_tx, _) = watch::channel(false);

    Ok(AgentServer {
        data_dir: opts.data_dir,
        storage: opts.storage,
        sessions_root,
        lock: Mutex::new(volume_lock),
        session_locks: Arc::new(Mutex::new(HashMap::new())),
        surface,
        binding_fallback,
        coordinator,
        skill_loader: opts.skill_loader,
        in_flight_tools,
        resolve_credential,
        resolve_spawn: opts.resolve_spawn,
        protocol: opts.protocol,
        on_interaction: opts.on_interaction,
        open_sessions,
        #[cfg(feature = "mcp")]
        mcp_connections: Mutex::new(mcp_connections),
        lifecycle,
        lifecycle_notify,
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

    use crate::runtime::tools::mcp::{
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
