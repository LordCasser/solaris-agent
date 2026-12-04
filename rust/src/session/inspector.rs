//! Lock-free, point-in-time read-only [`SessionInspector`] handle returned by
//! [`crate::AgentServer::inspect_session`].

use std::path::PathBuf;
use std::sync::Mutex;

use serde_json::Value;

use crate::errors::{Error, Result};
use crate::observation::indexed::{
    ArtifactSlice, ArtifactSource, BranchSummary, InspectorSessionView, MessageSummariesOptions,
    MessageSummaryPage, MessagesPage, MessagesPageOptions, ReadArtifactOptions,
    ToolFactsByRefsOptions, ToolFactsByRefsResult, ToolFactsOptions, project_artifact_source,
    project_branches, project_conversations_summary, project_inspector_session_view,
    project_message_summaries, project_messages_page, project_read_artifact,
    project_tool_facts_by_refs, project_tool_facts_from_journal, project_tool_value_from_journal,
    project_turns_in_branch,
};
use crate::records::attempt::UsageQuery;
use crate::session::timeline::list_safe_points as project_safe_points;
use crate::storage::Journal;

struct InspectorInner {
    journal: Journal,
    artifacts_dir: PathBuf,
}

/// Independent, 100% lock-free read-only snapshot handle over a persisted session pinned at
/// `(file_handle, snapshot_limit_offset)`.
///
/// - Never acquires any `VolumeLock` or session lock;
/// - Never trims torn tail bytes or mutates `index/`;
/// - Exposes synchronous read methods bounded to O(working_set) / O(page_size) verified `pread`s;
/// - `close()` is idempotent and releases the underlying read-only file handle (`503 session-closed`
///   on any subsequent read).
pub struct SessionInspector {
    session_id: String,
    state: Mutex<Option<InspectorInner>>,
}

impl std::fmt::Debug for SessionInspector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionInspector")
            .field("session_id", &self.session_id)
            .finish()
    }
}

impl SessionInspector {
    pub(crate) fn new(session_id: String, journal: Journal, artifacts_dir: PathBuf) -> Self {
        Self {
            session_id,
            state: Mutex::new(Some(InspectorInner {
                journal,
                artifacts_dir,
            })),
        }
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    fn with_inner<R>(&self, f: impl FnOnce(&mut InspectorInner) -> Result<R>) -> Result<R> {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let Some(ref mut inner) = *guard else {
            return Err(Error::new("session-closed", 503));
        };
        f(inner)
    }

    /// Return the dedicated 11-field read-only [`InspectorSessionView`] (no runtime `implementation`).
    pub fn view(&self) -> Result<InspectorSessionView> {
        self.with_inner(|inner| project_inspector_session_view(&inner.journal, &self.session_id))
    }

    /// Return active-branch conversation summaries sorted by `(createdAt, conversationId)`.
    pub fn conversations(&self) -> Result<Vec<Value>> {
        self.with_inner(|inner| Ok(project_conversations_summary(&inner.journal)))
    }

    /// Zero-pread timeline branch topology enumeration sorted by `(createdSeq ASC, branchId ASCII ASC)`.
    pub fn branches(&self) -> Result<Vec<BranchSummary>> {
        self.with_inner(|inner| project_branches(&inner.journal))
    }

    /// Branch-aware conversation turns projection (`404 branch-not-found` / `404 conversation-not-found`).
    pub fn turns(
        &self,
        conversation_id: Option<&str>,
        branch_id: Option<&str>,
    ) -> Result<Vec<Value>> {
        self.with_inner(|inner| {
            project_turns_in_branch(&mut inner.journal, conversation_id, branch_id)
        })
    }

    /// Indexed range pagination (`latest` / `before` / `after` / `around`) with compact UTF-8 JSON `max_bytes`.
    pub fn messages_page(&self, options: MessagesPageOptions) -> Result<MessagesPage> {
        self.with_inner(|inner| project_messages_page(&mut inner.journal, &options))
    }

    /// Zero-body-pread message outline pagination.
    pub fn message_summaries(
        &self,
        options: MessageSummariesOptions,
    ) -> Result<MessageSummaryPage> {
        self.with_inner(|inner| project_message_summaries(&mut inner.journal, &options))
    }

    /// Paginated tool call metadata on the active branch.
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
        self.with_inner(|inner| {
            project_tool_facts_from_journal(&mut inner.journal, &inner.artifacts_dir, &options)
        })
    }

    /// Zero-disk-I/O, zero-`pread` artifact provenance lookup scoped to the active or specified `branch_id`
    /// (`503 session-closed`, `400 invalid-arguments`, `404 branch-not-found`, `Ok(None)` when unowned).
    pub fn artifact_source(
        &self,
        artifact_ref: &str,
        branch_id: Option<&str>,
    ) -> Result<Option<ArtifactSource>> {
        self.with_inner(|inner| project_artifact_source(&inner.journal, artifact_ref, branch_id))
    }

    /// Branch-scoped, symlink-safe, full-file SHA-256-verified read-only artifact slicing.
    pub fn read_artifact(
        &self,
        artifact_ref: &str,
        options: ReadArtifactOptions,
    ) -> Result<ArtifactSlice> {
        self.with_inner(|inner| {
            project_read_artifact(&inner.journal, &inner.artifacts_dir, artifact_ref, &options)
        })
    }

    /// Batch O(k) tool fact lookup by `call_refs` (max 256, stable dedup, branch-aware).
    pub fn tool_facts_by_refs(
        &self,
        call_refs: &[&str],
        options: ToolFactsByRefsOptions,
    ) -> Result<ToolFactsByRefsResult> {
        self.with_inner(|inner| {
            project_tool_facts_by_refs(
                &mut inner.journal,
                &inner.artifacts_dir,
                call_refs,
                &options,
                None,
            )
        })
    }

    /// Load a single tool call's full evidence value on the active or specified `branch_id`.
    pub fn tool_value(&self, call_ref: &str, branch_id: Option<&str>) -> Result<Option<Value>> {
        self.with_inner(|inner| {
            project_tool_value_from_journal(
                &mut inner.journal,
                &inner.artifacts_dir,
                call_ref,
                branch_id,
            )
        })
    }

    /// Zero-pread `usage-statistics@0.4.0` aggregation across all physical branches.
    pub fn usage(&self, conversation_id: Option<&str>, turn_id: Option<&str>) -> Result<Value> {
        self.with_inner(|inner| inner.journal.project_usage(conversation_id, turn_id))
    }

    /// Zero-pread `usage-statistics@0.4.0` aggregation with full scope filter (`conversationId` / `turnId` / `purpose`).
    pub fn usage_query(&self, query: UsageQuery) -> Result<Value> {
        self.with_inner(|inner| inner.journal.project_usage_query(&query))
    }

    /// List safe points visible on the active or specified `branch_id` (`404 branch-not-found` on unknown branch).
    pub fn list_safe_points(
        &self,
        branch_id: Option<&str>,
        limit: Option<usize>,
        cursor: usize,
    ) -> Result<Value> {
        self.with_inner(|inner| {
            project_safe_points(inner.journal.working_set(), branch_id, limit, cursor)
        })
    }

    /// Idempotently release the pinned read-only file handle; subsequent reads fail with `503 session-closed`.
    pub fn close(&self) {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(mut inner) = guard.take() {
            inner.journal.close();
        }
    }
}

impl Drop for SessionInspector {
    fn drop(&mut self) {
        self.close();
    }
}
