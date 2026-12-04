//! Lock-free, zero-mutation read-only server operations:
//! - Catalog & state queries (`generation`, `model_defaults`, `profiles`, `is_closed`, `list_tools`, `list_skills`, `list_sessions`, `data_dir`, `storage`)
//! - [`AgentServer::inspect_session`] (pinned `(File, snapshot_limit_offset)` -> [`SessionInspector`])
//! - [`AgentServer::list_session_summaries`] (per-item fault-tolerant O(1) manifest + tail advance)

use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::io;
use std::path::Path;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::definitions::ProfileDefinition;
use crate::definitions::skill::SkillSummary;
use crate::errors::{Error, Result};
use crate::observation::indexed::{SessionSummary, SessionSummaryStatus};
use crate::records::binding::BINDING_KEY;
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, parse_message_key, parse_turn_key,
    validate_session_schema_version,
};
use crate::records::summary::{REWIND_OP_PREFIX, REWIND_PREFIX, max_iso_timestamp};
use crate::records::timeline::{BRANCH_PREFIX, CURRENT_KEY};
use crate::session::SessionInspector;
use crate::storage::journal_index::{
    ClassifyOptions, ManifestSummary, RejectReason, SourceVerdict, classify_source,
    find_last_newline, observe_file_metadata, open_readonly_shared, read_exact_at_full,
};
use crate::storage::{
    FirstLineSummaryCheck, Journal, JournalOpenOptions, SessionPaths, StorageOptions,
    inspect_first_line_for_summary, is_valid_session_id, list_stored_session_ids, session_paths_of,
    verify_readonly_meta_from_file,
};
use crate::surface::{
    ModelDefaultsSnapshot, ServerToolEntry, ToolListFilter, server_list_skills, server_list_tools,
};

use super::agent_server::AgentServer;
use super::lifecycle::ServerOpGuard;

const TAIL_CHUNK_SIZE: usize = 64 * 1024;
const MAX_LINE_BYTES: usize = 1024 * 1024;

enum TailAdvanceOutcome {
    Updated(ManifestSummary),
    NeedsWarmJournal,
    Corrupt,
}

fn try_advance_summary_over_tail(
    file: &File,
    frontier_offset: u64,
    frontier_seq: u64,
    limit_offset: u64,
    mut summary: ManifestSummary,
) -> TailAdvanceOutcome {
    let mut pos = frontier_offset;
    let mut expected_seq = frontier_seq + 1;
    let mut carry: Vec<u8> = Vec::new();
    let mut buf = vec![0u8; TAIL_CHUNK_SIZE];

    while pos < limit_offset {
        let to_read = ((limit_offset - pos) as usize).min(TAIL_CHUNK_SIZE);
        if read_exact_at_full(file, &mut buf[..to_read], pos).is_err() {
            return TailAdvanceOutcome::Corrupt;
        }
        pos += to_read as u64;
        let mut slice = &buf[..to_read];

        while let Some(nl) = slice.iter().position(|&b| b == b'\n') {
            if carry.len() + nl + 1 > MAX_LINE_BYTES {
                return TailAdvanceOutcome::Corrupt;
            }
            carry.extend_from_slice(&slice[..nl]);
            let trimmed = if carry.last() == Some(&b'\r') {
                &carry[..carry.len() - 1]
            } else {
                &carry[..]
            };
            let Ok(text) = std::str::from_utf8(trimmed) else {
                return TailAdvanceOutcome::Corrupt;
            };
            let Ok(entry) = serde_json::from_str::<Value>(text) else {
                return TailAdvanceOutcome::Corrupt;
            };
            if entry["version"].as_u64() != Some(1) || entry["seq"].as_u64() != Some(expected_seq) {
                return TailAdvanceOutcome::Corrupt;
            }
            let Some(changes) = entry["changes"].as_array() else {
                return TailAdvanceOutcome::Corrupt;
            };
            expected_seq += 1;

            let mut conv_ids_updated_in_batch: HashSet<String> = HashSet::new();
            let mut msg_cids_in_batch: Vec<String> = Vec::new();

            for ch in changes {
                if !ch.is_object() || ch.get("value").is_none() {
                    return TailAdvanceOutcome::Corrupt;
                }
                let Some(id) = ch["id"].as_str() else {
                    return TailAdvanceOutcome::Corrupt;
                };
                let val = &ch["value"];

                if id.starts_with(REWIND_PREFIX) || id.starts_with(REWIND_OP_PREFIX) {
                    return TailAdvanceOutcome::NeedsWarmJournal;
                }
                if id == CURRENT_KEY {
                    if val.is_object()
                        && let Some(bid) = val["branchId"].as_str()
                    {
                        if summary.active_branch_id.as_deref() != Some(bid) {
                            return TailAdvanceOutcome::NeedsWarmJournal;
                        }
                    } else {
                        return TailAdvanceOutcome::NeedsWarmJournal;
                    }
                    continue;
                }
                if let Some(bid) = id.strip_prefix(BRANCH_PREFIX) {
                    if !val.is_object() || val["frozen"].as_bool() == Some(true) {
                        return TailAdvanceOutcome::NeedsWarmJournal;
                    }
                    if summary.active_branch_id.as_deref() == Some(bid) {
                        max_iso_timestamp(&mut summary.updated_at, val["createdAt"].as_str());
                    }
                    continue;
                }
                if id == SESSION_META_KEY {
                    if !val.is_object() {
                        return TailAdvanceOutcome::Corrupt;
                    }
                    if let Some(fg) = val["foregroundConversationId"].as_str() {
                        summary.foreground_conversation_id = fg.to_owned();
                    }
                    if let Some(rp) = val["rootProfileId"].as_str().filter(|s| !s.is_empty()) {
                        summary.root_profile_id = rp.to_owned();
                    }
                    summary.metadata = val.get("metadata").filter(|v| v.is_object()).cloned();
                    max_iso_timestamp(&mut summary.updated_at, val["createdAt"].as_str());
                    max_iso_timestamp(&mut summary.updated_at, val["updatedAt"].as_str());
                    continue;
                }
                if id == BINDING_KEY || id == "session:binding" {
                    if val.is_object() {
                        max_iso_timestamp(&mut summary.updated_at, val["boundAt"].as_str());
                    }
                    continue;
                }
                if let Some(cid_suffix) = id.strip_prefix(CONVERSATION_PREFIX) {
                    if val.is_null() {
                        return TailAdvanceOutcome::NeedsWarmJournal;
                    }
                    if !val.is_object() {
                        continue;
                    }
                    let cid = val["conversationId"]
                        .as_str()
                        .unwrap_or(cid_suffix)
                        .to_owned();
                    let Some(mc) = val["messageCount"].as_u64() else {
                        return TailAdvanceOutcome::NeedsWarmJournal;
                    };
                    summary.conversation_message_counts.insert(cid.clone(), mc);
                    conv_ids_updated_in_batch.insert(cid);
                    max_iso_timestamp(&mut summary.updated_at, val["createdAt"].as_str());
                    max_iso_timestamp(&mut summary.updated_at, val["updatedAt"].as_str());
                    if summary.root_profile_id.is_empty()
                        && val["parentId"].is_null()
                        && let Some(pk) = val["profileKey"].as_str().filter(|s| !s.is_empty())
                    {
                        summary.root_profile_id = pk.to_owned();
                    }
                    continue;
                }
                if let Some((cid, _idx)) = parse_message_key(id) {
                    if val.is_null() {
                        return TailAdvanceOutcome::NeedsWarmJournal;
                    }
                    if val.is_object() {
                        max_iso_timestamp(&mut summary.updated_at, val["createdAt"].as_str());
                        msg_cids_in_batch.push(cid.to_owned());
                    }
                    continue;
                }
                if parse_turn_key(id).is_some() && val.is_object() {
                    max_iso_timestamp(&mut summary.updated_at, val["createdAt"].as_str());
                    max_iso_timestamp(&mut summary.updated_at, val["completedAt"].as_str());
                    max_iso_timestamp(&mut summary.updated_at, val["finishedAt"].as_str());
                }
            }

            // If a batch added messages without updating the owning `conversation:<cid>.messageCount`,
            // defer to warm read-only Journal so message counts remain exact.
            for mcid in msg_cids_in_batch {
                if !conv_ids_updated_in_batch.contains(&mcid) {
                    return TailAdvanceOutcome::NeedsWarmJournal;
                }
            }

            carry.clear();
            slice = &slice[nl + 1..];
        }

        if !slice.is_empty() {
            if carry.len() + slice.len() > MAX_LINE_BYTES {
                return TailAdvanceOutcome::Corrupt;
            }
            carry.extend_from_slice(slice);
        }
    }

    if !carry.is_empty() {
        return TailAdvanceOutcome::Corrupt;
    }
    TailAdvanceOutcome::Updated(summary)
}

fn summarize_unopened_session(paths: &SessionPaths, session_id: &str) -> Option<SessionSummary> {
    let file = match open_readonly_shared(&paths.journal_path) {
        Ok(f) => f,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return None,
        Err(_) => return Some(SessionSummary::corrupt(session_id.to_owned())),
    };
    let Ok(last_nl) = find_last_newline(&file) else {
        return Some(SessionSummary::corrupt(session_id.to_owned()));
    };
    match inspect_first_line_for_summary(&file, last_nl, session_id) {
        FirstLineSummaryCheck::UnsupportedSchema(found) => {
            return Some(SessionSummary::unsupported_schema(
                session_id.to_owned(),
                found,
            ));
        }
        FirstLineSummaryCheck::Corrupt => {
            return Some(SessionSummary::corrupt(session_id.to_owned()));
        }
        FirstLineSummaryCheck::Ok => {}
    }

    // Attempt O(1) manifest summary check (with 1 bounded retry on `GenerationMissing`).
    let obs = observe_file_metadata(&file, Some(last_nl));
    let actual_len = file.metadata().map(|m| m.len()).unwrap_or(last_nl);
    let check_stat = actual_len == last_nl;
    let mut attempt = 0;
    let accepted = loop {
        attempt += 1;
        match classify_source(
            &paths.journal_path,
            &obs,
            ClassifyOptions {
                verify_index: false,
                stat_signals: check_stat,
                file: Some(&file),
                from: None,
                index_dir: Some(&paths.index_dir),
                session_id: Some(session_id),
            },
        ) {
            SourceVerdict::Accept(acc) => break Some(acc),
            SourceVerdict::Reject(RejectReason::GenerationMissing) if attempt == 1 => continue,
            SourceVerdict::Reject(_) => break None,
        }
    };

    if let Some(acc) = accepted {
        let frontier_off = acc.manifest.frontier.offset;
        if last_nl == frontier_off {
            return Some(SessionSummary::from_manifest_summary(
                session_id.to_owned(),
                false,
                &acc.manifest.summary,
            ));
        }
        if last_nl > frontier_off {
            match try_advance_summary_over_tail(
                &file,
                frontier_off,
                acc.manifest.frontier.seq,
                last_nl,
                acc.manifest.summary,
            ) {
                TailAdvanceOutcome::Updated(summary) => {
                    return Some(SessionSummary::from_manifest_summary(
                        session_id.to_owned(),
                        false,
                        &summary,
                    ));
                }
                // Fall through to `Journal::open_pinned_readonly` (which validates `index/` with
                // `verify_index: true` and replays `journal.jsonl` on rejection): a tampered
                // `manifest.json` over a healthy `journal.jsonl` recovers cleanly to `Ok`, while
                // genuinely corrupt tail lines still fail `open_pinned_readonly` as `Corrupt`.
                TailAdvanceOutcome::Corrupt | TailAdvanceOutcome::NeedsWarmJournal => {}
            }
        }
    }

    // Fallback: pinned read-only `Journal` (uses warm index + tail if index valid, else cold stream,
    // zero disk writes, zero locks, ignores torn tail bytes after `last_nl`).
    let journal = match Journal::open_pinned_readonly(
        &paths.journal_path,
        file,
        last_nl,
        JournalOpenOptions {
            session_id: Some(session_id.to_owned()),
            response_artifacts_dir: Some(paths.artifacts_dir.clone()),
            index_dir: Some(paths.index_dir.clone()),
            read_only: true,
            initial_data: None,
            cancel_flag: None,
        },
    ) {
        Ok(j) => j,
        Err(err) => {
            if err.code == "session-schema-unsupported" {
                let found = err.details.as_ref().and_then(|d| d["found"].as_u64());
                return Some(SessionSummary::unsupported_schema(
                    session_id.to_owned(),
                    found,
                ));
            }
            return Some(SessionSummary::corrupt(session_id.to_owned()));
        }
    };

    let Some(meta) = journal.working_set().get(SESSION_META_KEY) else {
        return Some(SessionSummary::corrupt(session_id.to_owned()));
    };
    if meta["sessionId"].as_str() != Some(session_id) {
        return Some(SessionSummary::corrupt(session_id.to_owned()));
    }
    if let Err(err) = validate_session_schema_version(journal.working_set()) {
        if err.code == "session-schema-unsupported" {
            let found = err.details.as_ref().and_then(|d| d["found"].as_u64());
            return Some(SessionSummary::unsupported_schema(
                session_id.to_owned(),
                found,
            ));
        }
        return Some(SessionSummary::corrupt(session_id.to_owned()));
    }
    let summary = journal.compute_summary();
    let item = SessionSummary::from_manifest_summary(session_id.to_owned(), false, &summary);
    debug_assert_eq!(item.status, SessionSummaryStatus::Ok);
    Some(item)
}

impl AgentServer {
    pub fn generation(&self) -> u64 {
        self.surface_snapshot().generation
    }

    /// Zero-side-effect true O(1) cached memory snapshot of current live default models, built-in
    /// 3-tier `fallback_effort` values, allowed model lists, and model capability summaries
    /// (zero disk I/O, zero credentials, cached per `HostSurfaceSnapshot` generation).
    pub fn model_defaults(&self) -> Arc<ModelDefaultsSnapshot> {
        Arc::clone(&self.surface_snapshot().cached_model_defaults)
    }

    /// Read-only list of live registered profiles sorted by `id` ASCII ascending
    /// (independent cloned vector, never exposing mutable internal snapshot references).
    pub fn profiles(&self) -> Vec<ProfileDefinition> {
        let snap = self.surface_snapshot();
        snap.profiles.values().cloned().collect()
    }

    /// Whether [`AgentServer::close`] has begun or completed closing this server.
    pub fn is_closed(&self) -> bool {
        self.lifecycle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .closed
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

    fn acquire_readonly_op_guard(&self) -> Result<ServerOpGuard> {
        let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
        if lc.closed {
            return Err(Error::new("server-closed", 503));
        }
        lc.active_ops += 1;
        Ok(ServerOpGuard {
            lifecycle: Arc::clone(&self.lifecycle),
            notify: Arc::clone(&self.lifecycle_notify),
            exclusive_session_id: None,
            counts_as_opening: false,
        })
    }

    /// 100% lock-free, point-in-time read-only session inspection (`SessionInspector`).
    ///
    /// Opens `journal.jsonl` ONCE (full sharing on Windows), pins `(File, snapshot_limit_offset = last_nl)`
    /// silently ignoring torn uncommitted tail bytes, never acquires any `VolumeLock` or `open_sessions`
    /// slot, and never mutates disk or `index/`.
    pub async fn inspect_session(&self, session_id: &str) -> Result<SessionInspector> {
        let paths = self.paths_for(session_id)?;
        let op_guard = self.acquire_readonly_op_guard()?;
        let sid = session_id.to_owned();

        tokio::task::spawn_blocking(move || -> Result<SessionInspector> {
            let _op = op_guard;
            let file = match open_readonly_shared(&paths.journal_path) {
                Ok(f) => f,
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    return Err(Error::new("session-not-found", 404)
                        .with_details(json!({"sessionId": sid})));
                }
                Err(_) => return Err(Error::new("storage-failed", 503)),
            };
            let snapshot_limit_offset = find_last_newline(&file)
                .map_err(|_| Error::new("storage-failed", 503))?;
            verify_readonly_meta_from_file(&file, snapshot_limit_offset, &sid)?;
            let journal = Journal::open_pinned_readonly(
                &paths.journal_path,
                file,
                snapshot_limit_offset,
                JournalOpenOptions {
                    session_id: Some(sid.clone()),
                    response_artifacts_dir: Some(paths.artifacts_dir.clone()),
                    index_dir: Some(paths.index_dir.clone()),
                    read_only: true,
                    initial_data: None,
                    cancel_flag: None,
                },
            )?;
            let Some(meta) = journal.working_set().get(SESSION_META_KEY) else {
                return Err(Error::new("corrupt-session", 503));
            };
            if meta["sessionId"].as_str() != Some(sid.as_str()) {
                return Err(Error::new("session-not-found", 404)
                    .with_details(json!({"sessionId": sid})));
            }
            validate_session_schema_version(journal.working_set())?;
            Ok(SessionInspector::new(sid, journal, paths.artifacts_dir))
        })
        .await
        .map_err(|_| Error::new("storage-failed", 503))?
    }

    /// Fault-tolerant, 100% lock-free enumeration of all sessions under `sessionsRoot` sorted
    /// by `sessionId` ASCII ascending (`ok` | `unsupported_schema` | `corrupt`).
    pub async fn list_session_summaries(&self) -> Result<Vec<SessionSummary>> {
        let op_guard = self.acquire_readonly_op_guard()?;

        // Snapshot currently open sessions in memory (`is_open: true`).
        let open_handles: Vec<(String, Arc<crate::session::Session>)> = {
            let open = self
                .open_sessions
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            open.iter()
                .filter(|(_, s)| !s.is_closing())
                .map(|(id, s)| (id.clone(), Arc::clone(s)))
                .collect()
        };
        let mut open_summaries: BTreeMap<String, SessionSummary> = BTreeMap::new();
        for (sid, sess) in open_handles {
            if let Ok(summary) = sess.with_state(|st| Ok(st.journal.compute_summary())) {
                open_summaries.insert(
                    sid.clone(),
                    SessionSummary::from_manifest_summary(sid, true, &summary),
                );
            }
        }

        let data_dir = self.data_dir.clone();
        let storage = self.storage.clone();

        tokio::task::spawn_blocking(move || -> Result<Vec<SessionSummary>> {
            let _op = op_guard;
            let candidate_ids = list_stored_session_ids(&data_dir, &storage, is_valid_session_id);
            let mut results: BTreeMap<String, SessionSummary> = open_summaries;

            for sid in candidate_ids {
                if results.contains_key(&sid) {
                    continue;
                }
                let paths = session_paths_of(&data_dir, &storage, &sid);
                if let Some(summary) = summarize_unopened_session(&paths, &sid) {
                    results.insert(sid, summary);
                }
            }
            Ok(results.into_values().collect())
        })
        .await
        .map_err(|_| Error::new("storage-failed", 503))?
    }
}
