//! In-process AgentServer: Profile/Provider/Tool assembly, VolumeLock ownership, and Session lifecycle.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};

use crate::core::model::selection::lookup_catalog_model;
use crate::definitions::provider::validate_provider;
use crate::definitions::{BoxFuture, McpToolSource, ProfileDefinition, ToolDefinition};
use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::records::binding::{BINDING_KEY, binding_record};
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, conversation_change, parse_compaction_key,
    parse_turn_key, session_meta_change,
};
use crate::records::task_board::{
    build_initial_task_board, parse_task_board_key, task_board_change,
};
use crate::records::timeline::{
    BRANCH_PREFIX, CURRENT_KEY, NODE_PREFIX, POINT_PREFIX, chain, checked_timeline,
};
use crate::server::implementation::compute_session_implementation_hash;
use crate::session::timeline_commit::{commit_with_timeline, point_ready};
use crate::session::{CredentialResolverFn, InteractionCallbackFn, Session};
use crate::storage::{Journal, VolumeLock, remove_index_directory};
use crate::util::ids::new_ref;
use crate::util::time::now;

fn valid_session_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'_' | b'.' | b'-'))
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

fn copy_referenced_artifacts(
    src_dir: &Path,
    dst_dir: &Path,
    referenced: &HashSet<String>,
) -> std::io::Result<()> {
    let mut created_dir = false;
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
        if stem.len() != 64 || !referenced.contains(stem) {
            continue;
        }
        if !created_dir {
            fs::create_dir_all(dst_dir)?;
            created_dir = true;
        }
        let dst_path = dst_dir.join(&fname);
        if dst_path.exists() {
            continue;
        }
        if fs::hard_link(&src_path, &dst_path).is_err() {
            let data = fs::read(&src_path)?;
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
    }
    #[cfg(unix)]
    if created_dir
        && let Ok(df) = File::open(dst_dir)
    {
        let _ = df.sync_all();
    }
    Ok(())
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
    pub profiles: Vec<ProfileDefinition>,
    pub providers: Vec<Value>,
    pub registered_tools: Vec<ToolDefinition>,
    pub mcp_sources: Vec<McpToolSource>,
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
            profiles,
            providers,
            registered_tools: Vec::new(),
            mcp_sources: Vec::new(),
            resolve_credential: None,
            resolve_spawn_metadata: None,
            protocol: None,
            on_interaction: None,
        }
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

/// In-process Solaris Agent host holding exclusive VolumeLock and Session registry.
pub struct AgentServer {
    data_dir: PathBuf,
    sessions_dir: PathBuf,
    lock: Mutex<Option<VolumeLock>>,
    profiles: BTreeMap<String, ProfileDefinition>,
    providers: BTreeMap<String, Value>,
    registered_tools: BTreeMap<String, ToolDefinition>,
    resolve_credential: CredentialResolverFn,
    resolve_spawn_metadata: Option<ResolveSpawnMetadataFn>,
    protocol: Option<Arc<dyn Protocol>>,
    on_interaction: Option<InteractionCallbackFn>,
    open_sessions: Arc<Mutex<HashMap<String, Arc<Session>>>>,
    #[cfg(feature = "mcp")]
    mcp_connections: Mutex<Vec<Arc<crate::core::tool::mcp::McpConnection>>>,
    closed: AtomicBool,
}

impl AgentServer {
    fn ensure_open(&self) -> Result<()> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(Error::new("server-closed", 503));
        }
        Ok(())
    }

    fn session_path(&self, session_id: &str) -> Result<PathBuf> {
        if !valid_session_id(session_id) {
            return Err(Error::new("invalid-session-id", 400)
                .with_details(json!({"sessionId": session_id})));
        }
        Ok(self.sessions_dir.join(format!("{session_id}.jsonl")))
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn list_sessions(&self) -> Result<Vec<String>> {
        self.ensure_open()?;
        let mut out = Vec::new();
        if let Ok(entries) = fs::read_dir(&self.sessions_dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.extension().and_then(|e| e.to_str()) == Some("jsonl")
                    && let Some(stem) = p.file_stem().and_then(|s| s.to_str())
                {
                    out.push(stem.to_owned());
                }
            }
        }
        out.sort();
        Ok(out)
    }

    /// Create a new durable Session initialized with root `main` Conversation and start safePoint (P2-4 atomic batch!).
    pub async fn create_session(&self, opts: CreateSessionOptions) -> Result<Arc<Session>> {
        self.ensure_open()?;
        let profile = self.profiles.get(&opts.profile_id).ok_or_else(|| {
            Error::new("unknown-profile", 404).with_details(json!({"profileId": opts.profile_id}))
        })?;
        let sid = opts.session_id.unwrap_or_else(new_ref);
        let path = self.session_path(&sid)?;
        if self.open_sessions.lock().unwrap().contains_key(&sid) || path.exists() {
            return Err(
                Error::new("session-already-exists", 409).with_details(json!({"sessionId": sid}))
            );
        }
        if let Some(ref m) = opts.metadata
            && (!m.is_object() || m.to_string().len() > 16_384)
        {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "metadata"})));
        }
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

        let mut journal = Journal::open(&path)?;
        let impl_hash = compute_session_implementation_hash(
            &opts.profile_id,
            &self.profiles,
            &self.providers,
            &self.registered_tools,
            std::slice::from_ref(&opts.profile_id),
        );
        let mut meta_rec = json!({
            "sessionId": sid,
            "rootProfileId": opts.profile_id,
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
        let mut active_binding = json!({
            "model": profile.models.default,
            "tools": profile.tools,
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
            "profileKey": opts.profile_id,
            "retention": profile.retention.as_str(),
            "lifecycle": "idle",
            "activeBranchId": initial_branch_id,
            "birthTools": profile.tools,
            "discoveredTools": [],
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
            return Err(err);
        }

        let map_ref = Arc::clone(&self.open_sessions);
        let on_close = Arc::new(move |closed_id: &str| {
            map_ref.lock().unwrap().remove(closed_id);
        });
        let session = Session::new(
            sid.clone(),
            journal,
            self.profiles.clone(),
            self.providers.clone(),
            self.registered_tools.clone(),
            Arc::clone(&self.resolve_credential),
            self.resolve_spawn_metadata.clone(),
            self.protocol.clone(),
            self.on_interaction.clone(),
            Some(on_close),
        );
        self.open_sessions
            .lock()
            .unwrap()
            .insert(sid, Arc::clone(&session));
        Ok(session)
    }

    /// Open an existing session from disk (cold replay via Journal).
    pub async fn open_session(&self, session_id: &str) -> Result<Arc<Session>> {
        self.ensure_open()?;
        if let Some(existing) = self.open_sessions.lock().unwrap().get(session_id).cloned() {
            return Ok(existing);
        }
        let path = self.session_path(session_id)?;
        if !path.is_file() {
            return Err(Error::new("session-not-found", 404)
                .with_details(json!({"sessionId": session_id})));
        }
        let mut journal = Journal::open(&path)?;
        if !journal.records().contains_key(SESSION_META_KEY) {
            journal.close();
            return Err(Error::new("corrupt-session", 503));
        }
        let map_ref = Arc::clone(&self.open_sessions);
        let on_close = Arc::new(move |closed_id: &str| {
            map_ref.lock().unwrap().remove(closed_id);
        });
        let session = Session::new(
            session_id.to_owned(),
            journal,
            self.profiles.clone(),
            self.providers.clone(),
            self.registered_tools.clone(),
            Arc::clone(&self.resolve_credential),
            self.resolve_spawn_metadata.clone(),
            self.protocol.clone(),
            self.on_interaction.clone(),
            Some(on_close),
        );
        self.open_sessions
            .lock()
            .unwrap()
            .insert(session_id.to_owned(), Arc::clone(&session));
        Ok(session)
    }

    /// Delete a quiescent session's journal, artifacts, and index files; reject busy live OR cold sessions with 409 session-busy (P1-1, R2-P2-5).
    pub async fn delete_session(&self, session_id: &str) -> Result<()> {
        self.ensure_open()?;
        let path = self.session_path(session_id)?;
        let opened = self.open_sessions.lock().unwrap().get(session_id).cloned();
        if let Some(sess) = opened {
            sess.reserve_for_deletion()?;
            sess.close().await;
        } else {
            if !path.exists() {
                return Err(Error::new("session-not-found", 404)
                    .with_details(json!({"sessionId": session_id})));
            }
            let mut journal = Journal::open(&path)?;
            let ready = point_ready(journal.records());
            journal.close();
            if !ready {
                return Err(Error::new("session-busy", 409)
                    .with_details(json!({"sessionId": session_id})));
            }
        }
        if !path.exists() {
            return Err(Error::new("session-not-found", 404)
                .with_details(json!({"sessionId": session_id})));
        }
        let _ = fs::remove_file(&path);
        let stem = path.file_stem().unwrap_or_default().to_string_lossy();
        let artifacts = path.with_file_name(format!("{stem}.artifacts"));
        if artifacts.exists() {
            let _ = fs::remove_dir_all(&artifacts);
        }
        let _ = remove_index_directory(&path);
        Ok(())
    }

    /// Storage-layer clone of a quiescent session or any historical `pointId` (even across dead branches
    /// or while the source session is currently active/paused on a later turn).
    pub async fn fork_session(
        &self,
        source_session_id: &str,
        opts: ForkSessionOptions,
    ) -> Result<Arc<Session>> {
        self.ensure_open()?;
        let source_path = self.session_path(source_session_id)?;
        let new_sid = opts.new_session_id.unwrap_or_else(new_ref);
        let dest_path = self.session_path(&new_sid)?;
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
        // [P2-1]: Verify source session exists BEFORE checking destination collision!
        let existing_source = self
            .open_sessions
            .lock()
            .unwrap()
            .get(source_session_id)
            .cloned();
        if existing_source.is_none() && !source_path.is_file() {
            return Err(Error::new("session-not-found", 404)
                .with_details(json!({"sessionId": source_session_id})));
        }
        if new_sid == source_session_id
            || self.open_sessions.lock().unwrap().contains_key(&new_sid)
            || dest_path.exists()
        {
            return Err(Error::new("session-already-exists", 409)
                .with_details(json!({"sessionId": new_sid})));
        }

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
                &self.profiles,
                &self.providers,
                &self.registered_tools,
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

        let cut = if let Some(sess) = existing_source {
            let comp_busy = sess.compactor().has_in_flight();
            sess.with_state(|st| {
                let live_busy =
                    comp_busy || sess.is_busy_locked(st) || !st.pending_spawn_ids.is_empty();
                resolve_cut(st.journal.records(), st.journal.seq(), live_busy)
            })?
        } else {
            if !source_path.is_file() {
                return Err(Error::new("session-not-found", 404)
                    .with_details(json!({"sessionId": source_session_id})));
            }
            let mut tmp_journal = Journal::open(&source_path)?;
            let cut_res = resolve_cut(tmp_journal.records(), tmp_journal.seq(), false);
            tmp_journal.close();
            cut_res?
        };
        let (path_nodes, path_node_seqs, upper_seq) = (cut.nodes, cut.seqs, cut.upper_seq);

        if upper_seq == 0 || path_nodes.is_empty() || path_node_seqs.is_empty() {
            return Err(Error::new("corrupt-session", 503));
        }

        let raw_text =
            fs::read_to_string(&source_path).map_err(|_| Error::new("storage-failed", 503))?;
        let complete_end = raw_text.rfind('\n').map_or(0, |idx| idx + 1);
        let raw_lines: Vec<&str> = raw_text[..complete_end]
            .split('\n')
            .filter(|l| !l.is_empty())
            .collect();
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
            // Allow session-global accounting rows (`request:*` / `attempt:*`)
            // ONLY if they belong to visible turns / visible branch snapshots!
            let is_accounting = !changes.is_empty()
                && changes.iter().all(|ch| {
                    ch["id"].as_str().is_some_and(|id| {
                        id.starts_with("request:") || id.starts_with("attempt:")
                    })
                });
            if !is_accounting {
                continue;
            }
            // Evaluate `request:*` first within the batch so a same-batch `[request:R, attempt:R:1]`
            // pair records `R` before checking `attempt:R:1`.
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
                    &self.profiles,
                    &self.providers,
                    &self.registered_tools,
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
            serialized.push_str(&line);
            serialized.push('\n');
        }

        let referenced_digests = collect_referenced_hex_digests(&serialized);
        let src_artifacts = self
            .sessions_dir
            .join(format!("{source_session_id}.artifacts"));
        let dst_artifacts = self.sessions_dir.join(format!("{new_sid}.artifacts"));
        let tmp_jsonl = self
            .sessions_dir
            .join(format!(".fork-{new_sid}-{}.tmp", new_ref()));

        let write_res = (|| -> std::io::Result<()> {
            if !referenced_digests.is_empty() && src_artifacts.is_dir() {
                copy_referenced_artifacts(&src_artifacts, &dst_artifacts, &referenced_digests)?;
            }
            let mut f = File::create(&tmp_jsonl)?;
            f.write_all(serialized.as_bytes())?;
            f.sync_all()?;
            drop(f);
            fs::rename(&tmp_jsonl, &dest_path)?;
            #[cfg(unix)]
            if let Ok(dir_f) = File::open(&self.sessions_dir) {
                let _ = dir_f.sync_all();
            }
            Ok(())
        })();

        if write_res.is_err() {
            let _ = fs::remove_file(&tmp_jsonl);
            if dst_artifacts.exists() {
                let _ = fs::remove_dir_all(&dst_artifacts);
            }
            return Err(Error::new("storage-failed", 503));
        }

        self.open_session(&new_sid).await
    }

    pub async fn close(&self) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        let sessions: Vec<Arc<Session>> = self
            .open_sessions
            .lock()
            .unwrap()
            .drain()
            .map(|(_, s)| s)
            .collect();
        for s in sessions {
            s.close().await;
        }
        #[cfg(feature = "mcp")]
        {
            let conns: Vec<Arc<crate::core::tool::mcp::McpConnection>> =
                std::mem::take(&mut *self.mcp_connections.lock().unwrap());
            for conn in conns {
                conn.close().await;
            }
        }
        if let Some(mut lk) = self.lock.lock().unwrap().take() {
            lk.close();
        }
    }
}

/// Validate Profiles, Providers, Tools, and optional MCP sources, acquire VolumeLock, and return AgentServer.
pub fn create_agent_server(opts: AgentServerOptions) -> Result<AgentServer> {
    if opts.profiles.is_empty() {
        return Err(Error::new("invalid-profile", 400)
            .with_details(json!({"reason": "profiles-required"})));
    }
    if opts.providers.is_empty() {
        return Err(Error::new("invalid-provider", 400)
            .with_details(json!({"reason": "providers-required"})));
    }

    // Validate providers
    let mut provider_map: BTreeMap<String, Value> = BTreeMap::new();
    for raw_prov in &opts.providers {
        let prov = validate_provider(raw_prov)?;
        let pid = prov["id"].as_str().unwrap_or_default().to_owned();
        if provider_map.contains_key(&pid) {
            return Err(
                Error::new("invalid-provider", 400).with_details(json!({"duplicate": pid})),
            );
        }
        provider_map.insert(pid, prov);
    }

    // Index registered domain tools + connected MCP sources
    let mut tool_map: BTreeMap<String, ToolDefinition> = BTreeMap::new();
    for tdef in opts.registered_tools {
        if tool_map.contains_key(&tdef.name) {
            return Err(
                Error::new("invalid-tool", 400).with_details(json!({"duplicate": tdef.name})),
            );
        }
        tool_map.insert(tdef.name.clone(), tdef);
    }
    #[cfg(feature = "mcp")]
    let mut mcp_connections: Vec<Arc<crate::core::tool::mcp::McpConnection>> = Vec::new();
    for source in opts.mcp_sources {
        let converted = crate::definitions::mcp_tool::convert_face(&source)?;
        #[cfg(feature = "mcp")]
        if let Some(conn) = source.connection {
            mcp_connections.push(conn);
        }
        for tdef in converted {
            if tool_map.contains_key(&tdef.name) {
                return Err(
                    Error::new("invalid-tool", 400).with_details(json!({"duplicate": tdef.name})),
                );
            }
            tool_map.insert(tdef.name.clone(), tdef);
        }
    }

    // Index & cross-validate profiles
    let mut profile_map: BTreeMap<String, ProfileDefinition> = BTreeMap::new();
    for prof in opts.profiles {
        if profile_map.contains_key(&prof.id) {
            return Err(
                Error::new("invalid-profile", 400).with_details(json!({"duplicate": prof.id})),
            );
        }
        profile_map.insert(prof.id.clone(), prof);
    }

    for prof in profile_map.values() {
        // Validate default model against profile.models.maxOutputTokens.
        let (_, def_entry) = lookup_catalog_model(&provider_map, &prof.models.default)?;
        if let Some(max_out) = prof.models.max_output_tokens
            && max_out > def_entry["maxOutputTokens"].as_u64().unwrap_or(0)
        {
            return Err(Error::new("invalid-profile", 400)
                .with_details(json!({"field": "models.maxOutputTokens"})));
        }
        // P1-12: Verify secondary allowed models & compaction.model exist in catalog without rejecting
        // smaller compaction/fallback models whose own ceiling is clamped at dispatch time!
        if let Some(ref allowed) = prof.models.allowed {
            for mkey in allowed {
                let _ = lookup_catalog_model(&provider_map, mkey)?;
            }
        }
        if let Some(cm) = prof
            .context
            .as_ref()
            .and_then(|c| c.compaction.as_ref())
            .and_then(|c| c.model.as_deref())
        {
            let _ = lookup_catalog_model(&provider_map, cm)?;
        }
        if let Some(ref def_eff) = prof.models.default_effort {
            let (_, def_entry) = lookup_catalog_model(&provider_map, &prof.models.default)?;
            let supported = def_entry
                .get("reasoningEfforts")
                .and_then(Value::as_array)
                .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(def_eff.as_str())));
            if !supported {
                return Err(
                    Error::new("effort-not-allowed", 400).with_details(json!({"effort": def_eff})),
                );
            }
        }
        for tname in &prof.tools {
            if !tool_map.contains_key(tname) {
                return Err(Error::new("unknown-tool", 400)
                    .with_details(json!({"profile": prof.id, "tool": tname})));
            }
        }
        if let Some(ref deleg) = prof.delegation {
            for target_pid in &deleg.allowed_profiles {
                if !profile_map.contains_key(target_pid) {
                    return Err(Error::new("unknown-profile", 400)
                        .with_details(json!({"profile": prof.id, "target": target_pid})));
                }
            }
        }
    }

    fs::create_dir_all(&opts.data_dir).map_err(|_| Error::new("storage-failed", 503))?;
    let sessions_dir = opts.data_dir.join("sessions");
    fs::create_dir_all(&sessions_dir).map_err(|_| Error::new("storage-failed", 503))?;
    let lock = VolumeLock::acquire(&opts.data_dir)?;

    let resolve_credential = opts.resolve_credential.unwrap_or_else(|| {
        Arc::new(|_ref: String| Box::pin(async { Ok("dummy-credential".to_owned()) }))
    });

    Ok(AgentServer {
        data_dir: opts.data_dir,
        sessions_dir,
        lock: Mutex::new(Some(lock)),
        profiles: profile_map,
        providers: provider_map,
        registered_tools: tool_map,
        resolve_credential,
        resolve_spawn_metadata: opts.resolve_spawn_metadata,
        protocol: opts.protocol,
        on_interaction: opts.on_interaction,
        open_sessions: Arc::new(Mutex::new(HashMap::new())),
        #[cfg(feature = "mcp")]
        mcp_connections: Mutex::new(mcp_connections),
        closed: AtomicBool::new(false),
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
        let fail_tool = srv.registered_tools.get("ext_fail_op").unwrap();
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
