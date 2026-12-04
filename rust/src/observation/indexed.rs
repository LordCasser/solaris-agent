//! Indexed, branch-aware read projections (`messages_page`, `tool_facts_by_refs`,
//! `message_summaries`, `InspectorSessionView`, and `SessionSummary`) built on `Journal`'s
//! `SecondaryMetaIndex` and shallow on-demand `pread` (Layer 5).

use std::collections::{BTreeMap, HashSet};
use std::ops::Bound;
use std::path::Path;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, SESSION_SCHEMA_VERSION, conversation_key,
    foreground_conversation_id_from_meta,
};
use crate::records::interaction::load_interactions;
use crate::records::summary::{DEFAULT_PREVIEW_CHARS, MAX_PREVIEW_CHARS, truncate_unicode_scalars};
use crate::records::timeline::{checked_timeline, visible};
use crate::runtime::tools::evidence::{
    is_valid_artifact_ref, load_evidence_value, read_cas_artifact_bytes_verified,
    read_verified_artifact_file,
};
use crate::storage::journal_index::ManifestSummary;
use crate::storage::{Journal, MsgSlot};
use crate::util::base64::encode as base64_encode;

const MAX_SAFE_INTEGER: u64 = (1u64 << 53) - 1;
const MAX_MESSAGES_PAGE_LIMIT: usize = 500;
const MAX_TOOL_FACTS_BY_REFS: usize = 256;
const MAX_SUMMARIES_LIMIT: usize = 1000;
const DEFAULT_MESSAGES_PAGE_LIMIT: usize = 50;
const DEFAULT_SUMMARIES_LIMIT: usize = 200;
pub const DEFAULT_READ_ARTIFACT_BYTES: usize = 1_048_576;
pub const MAX_READ_ARTIFACT_BYTES: usize = 20_971_520;

// ==================== Public Strongly-Typed API Types ====================

/// Mutually-exclusive range locator for `messages_page`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MessagesPageQuery {
    Latest { limit: usize },
    Before { index: u64, limit: usize },
    After { index: u64, limit: usize },
    Around { index: u64, before: usize, after: usize },
}

impl Default for MessagesPageQuery {
    fn default() -> Self {
        Self::Latest {
            limit: DEFAULT_MESSAGES_PAGE_LIMIT,
        }
    }
}

/// Options for indexed message paging (`Session::messages_page`, `ConversationHandle::messages_page`,
/// `SessionInspector::messages_page`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MessagesPageOptions {
    pub conversation_id: Option<String>,
    pub branch_id: Option<String>,
    pub query: MessagesPageQuery,
    pub max_bytes: Option<usize>,
}

impl MessagesPageOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn latest(limit: usize) -> Self {
        Self {
            query: MessagesPageQuery::Latest { limit },
            ..Self::default()
        }
    }

    pub fn before(index: u64, limit: usize) -> Self {
        Self {
            query: MessagesPageQuery::Before { index, limit },
            ..Self::default()
        }
    }

    pub fn after(index: u64, limit: usize) -> Self {
        Self {
            query: MessagesPageQuery::After { index, limit },
            ..Self::default()
        }
    }

    pub fn around(index: u64, before: usize, after: usize) -> Self {
        Self {
            query: MessagesPageQuery::Around {
                index,
                before,
                after,
            },
            ..Self::default()
        }
    }

    pub fn with_conversation_id(mut self, conversation_id: impl Into<String>) -> Self {
        self.conversation_id = Some(conversation_id.into());
        self
    }

    pub fn with_branch_id(mut self, branch_id: impl Into<String>) -> Self {
        self.branch_id = Some(branch_id.into());
        self
    }

    pub fn with_query(mut self, query: MessagesPageQuery) -> Self {
        self.query = query;
        self
    }

    pub fn with_max_bytes(mut self, max_bytes: usize) -> Self {
        self.max_bytes = Some(max_bytes);
        self
    }
}

/// Result of indexed message paging (`items` always strictly ascending by `index`).
#[derive(Clone, Debug, PartialEq)]
pub struct MessagesPage {
    pub conversation_id: String,
    pub branch_id: Option<String>,
    pub commit_seq: u64,
    pub total_messages: usize,
    pub items: Vec<Value>,
    pub has_older: bool,
    pub has_newer: bool,
}

impl MessagesPage {
    pub fn to_json(&self) -> Value {
        json!({
            "conversationId": self.conversation_id,
            "branchId": self.branch_id,
            "commitSeq": self.commit_seq,
            "totalMessages": self.total_messages,
            "items": self.items,
            "hasOlder": self.has_older,
            "hasNewer": self.has_newer,
        })
    }
}

/// Options for paginated tool fact queries (`Session::tool_facts_with_options`,
/// `SessionInspector::tool_facts_with_options`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolFactsOptions {
    pub conversation_id: Option<String>,
    pub turn_id: Option<String>,
    pub branch_id: Option<String>,
    pub limit: Option<usize>,
    pub cursor: usize,
    pub include_values: bool,
    pub include_arguments: bool,
}

impl ToolFactsOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_conversation_id(mut self, conversation_id: impl Into<String>) -> Self {
        self.conversation_id = Some(conversation_id.into());
        self
    }

    pub fn with_turn_id(mut self, turn_id: impl Into<String>) -> Self {
        self.turn_id = Some(turn_id.into());
        self
    }

    pub fn with_branch_id(mut self, branch_id: impl Into<String>) -> Self {
        self.branch_id = Some(branch_id.into());
        self
    }

    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }

    pub fn with_cursor(mut self, cursor: usize) -> Self {
        self.cursor = cursor;
        self
    }

    pub fn with_include_values(mut self, include_values: bool) -> Self {
        self.include_values = include_values;
        self
    }

    pub fn with_include_arguments(mut self, include_arguments: bool) -> Self {
        self.include_arguments = include_arguments;
        self
    }
}

/// Options for batch tool fact lookup (`tool_facts_by_refs`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolFactsByRefsOptions {
    pub include_values: bool,
    pub include_arguments: bool,
    pub branch_id: Option<String>,
}

impl ToolFactsByRefsOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_include_values(mut self, include_values: bool) -> Self {
        self.include_values = include_values;
        self
    }

    pub fn with_include_arguments(mut self, include_arguments: bool) -> Self {
        self.include_arguments = include_arguments;
        self
    }

    pub fn with_branch_id(mut self, branch_id: impl Into<String>) -> Self {
        self.branch_id = Some(branch_id.into());
        self
    }
}

/// Result of `tool_facts_by_refs`.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolFactsByRefsResult {
    pub items: Vec<Value>,
    pub missing: Vec<String>,
    pub commit_seq: u64,
}

impl ToolFactsByRefsResult {
    pub fn to_json(&self) -> Value {
        json!({
            "items": self.items,
            "missing": self.missing,
            "commitSeq": self.commit_seq,
        })
    }
}

/// Options for zero-body-pread message outline queries (`message_summaries`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageSummariesOptions {
    pub conversation_id: Option<String>,
    pub branch_id: Option<String>,
    pub roles: Option<Vec<String>>,
    pub cursor: usize,
    pub limit: usize,
    pub max_preview_chars: usize,
}

impl Default for MessageSummariesOptions {
    fn default() -> Self {
        Self {
            conversation_id: None,
            branch_id: None,
            roles: None,
            cursor: 0,
            limit: DEFAULT_SUMMARIES_LIMIT,
            max_preview_chars: DEFAULT_PREVIEW_CHARS,
        }
    }
}

impl MessageSummariesOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_conversation_id(mut self, conversation_id: impl Into<String>) -> Self {
        self.conversation_id = Some(conversation_id.into());
        self
    }

    pub fn with_branch_id(mut self, branch_id: impl Into<String>) -> Self {
        self.branch_id = Some(branch_id.into());
        self
    }

    pub fn with_roles<I, S>(mut self, roles: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.roles = Some(roles.into_iter().map(Into::into).collect());
        self
    }

    pub fn with_cursor(mut self, cursor: usize) -> Self {
        self.cursor = cursor;
        self
    }

    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = limit;
        self
    }

    pub fn with_max_preview_chars(mut self, max_preview_chars: usize) -> Self {
        self.max_preview_chars = max_preview_chars;
        self
    }
}

/// Neutral per-message outline item returned by `message_summaries`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageSummary {
    pub index: u64,
    pub role: String,
    pub event: Option<String>,
    pub turn_id: Option<String>,
    pub created_at: Option<String>,
    pub has_tool_calls: bool,
    pub tool_call_count: usize,
    pub content_bytes: usize,
    pub preview: String,
    pub call_ref: Option<String>,
    pub name: Option<String>,
    pub is_error: Option<bool>,
}

impl MessageSummary {
    pub fn to_json(&self) -> Value {
        let mut obj = json!({
            "index": self.index,
            "role": self.role,
            "turnId": self.turn_id,
            "createdAt": if self.role == "tool" { Value::Null } else { json!(self.created_at) },
            "hasToolCalls": self.has_tool_calls,
            "toolCallCount": self.tool_call_count,
            "contentBytes": self.content_bytes,
            "preview": self.preview,
        });
        if self.role == "event"
            && let Some(ref ev) = self.event
        {
            obj["event"] = json!(ev);
        }
        if self.role == "tool" {
            if let Some(ref cr) = self.call_ref {
                obj["callRef"] = json!(cr);
            }
            if let Some(ref n) = self.name {
                obj["name"] = json!(n);
            }
            if let Some(ie) = self.is_error {
                obj["isError"] = json!(ie);
            }
        }
        obj
    }
}

/// Paginated outline result returned by `message_summaries`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MessageSummaryPage {
    pub conversation_id: String,
    pub branch_id: Option<String>,
    pub commit_seq: u64,
    pub total_messages: usize,
    pub total_matching: usize,
    pub items: Vec<MessageSummary>,
    pub next_cursor: Option<usize>,
}

impl MessageSummaryPage {
    pub fn to_json(&self) -> Value {
        json!({
            "conversationId": self.conversation_id,
            "branchId": self.branch_id,
            "commitSeq": self.commit_seq,
            "totalMessages": self.total_messages,
            "totalMatching": self.total_matching,
            "items": self.items.iter().map(MessageSummary::to_json).collect::<Vec<_>>(),
            "nextCursor": self.next_cursor,
        })
    }
}

/// Dedicated 11-field read-only session view returned by `SessionInspector::view()`
/// (deliberately omits `implementation` since lock-free inspection does not bind a runtime surface).
#[derive(Clone, Debug, PartialEq)]
pub struct InspectorSessionView {
    pub session_id: String,
    pub schema_version: u64,
    pub root_profile_id: Option<String>,
    pub foreground_conversation_id: String,
    pub created_at: Option<String>,
    pub updated_at: Option<String>,
    pub commit_seq: u64,
    pub branch: Value,
    pub metadata: Option<Value>,
    pub conversations: Vec<Value>,
    pub pending_interaction_count: usize,
}

impl InspectorSessionView {
    pub fn to_json(&self) -> Value {
        json!({
            "sessionId": self.session_id,
            "schemaVersion": self.schema_version,
            "rootProfileId": self.root_profile_id,
            "foregroundConversationId": self.foreground_conversation_id,
            "createdAt": self.created_at,
            "updatedAt": self.updated_at,
            "commitSeq": self.commit_seq,
            "branch": self.branch,
            "metadata": self.metadata,
            "conversations": self.conversations,
            "pendingInteractionCount": self.pending_interaction_count,
        })
    }
}

/// Per-item health status in `AgentServer::list_session_summaries()`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionSummaryStatus {
    Ok,
    UnsupportedSchema,
    Corrupt,
}

impl SessionSummaryStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            SessionSummaryStatus::Ok => "ok",
            SessionSummaryStatus::UnsupportedSchema => "unsupported_schema",
            SessionSummaryStatus::Corrupt => "corrupt",
        }
    }
}

/// Fault-tolerant per-session summary entry returned by `AgentServer::list_session_summaries()`.
#[derive(Clone, Debug, PartialEq)]
pub struct SessionSummary {
    pub session_id: String,
    pub status: SessionSummaryStatus,
    pub is_open: bool,
    pub schema_version: Option<u64>,
    pub created_at: Option<String>,
    pub updated_at: Option<String>,
    pub root_profile_id: Option<String>,
    pub foreground_conversation_id: Option<String>,
    pub message_count: Option<u64>,
    pub conversation_count: Option<usize>,
    pub metadata: Option<Value>,
    pub error_code: Option<String>,
}

impl SessionSummary {
    pub(crate) fn from_manifest_summary(
        session_id: String,
        is_open: bool,
        s: &ManifestSummary,
    ) -> Self {
        let fg = if s.foreground_conversation_id.is_empty() {
            "main".to_owned()
        } else {
            s.foreground_conversation_id.clone()
        };
        let msg_count = s
            .conversation_message_counts
            .get(&fg)
            .copied()
            .unwrap_or(0);
        let conv_count = s.conversation_message_counts.len();
        Self {
            session_id,
            status: SessionSummaryStatus::Ok,
            is_open,
            schema_version: Some(SESSION_SCHEMA_VERSION),
            created_at: Some(s.created_at.clone()).filter(|v| !v.is_empty()),
            updated_at: Some(s.updated_at.clone()).filter(|v| !v.is_empty()),
            root_profile_id: Some(s.root_profile_id.clone()).filter(|v| !v.is_empty()),
            foreground_conversation_id: Some(fg),
            message_count: Some(msg_count),
            conversation_count: Some(conv_count),
            metadata: s.metadata.clone(),
            error_code: None,
        }
    }

    pub(crate) fn unsupported_schema(session_id: String, found: Option<u64>) -> Self {
        Self {
            session_id,
            status: SessionSummaryStatus::UnsupportedSchema,
            is_open: false,
            schema_version: found,
            created_at: None,
            updated_at: None,
            root_profile_id: None,
            foreground_conversation_id: None,
            message_count: None,
            conversation_count: None,
            metadata: None,
            error_code: Some("session-schema-unsupported".to_owned()),
        }
    }

    pub(crate) fn corrupt(session_id: String) -> Self {
        Self {
            session_id,
            status: SessionSummaryStatus::Corrupt,
            is_open: false,
            schema_version: None,
            created_at: None,
            updated_at: None,
            root_profile_id: None,
            foreground_conversation_id: None,
            message_count: None,
            conversation_count: None,
            metadata: None,
            error_code: Some("corrupt-session".to_owned()),
        }
    }

    pub fn to_json(&self) -> Value {
        let mut obj = serde_json::Map::new();
        obj.insert("sessionId".to_owned(), json!(self.session_id));
        obj.insert("status".to_owned(), json!(self.status.as_str()));
        obj.insert("isOpen".to_owned(), json!(self.is_open));
        if let Some(sv) = self.schema_version {
            obj.insert("schemaVersion".to_owned(), json!(sv));
        }
        if let Some(ref ca) = self.created_at {
            obj.insert("createdAt".to_owned(), json!(ca));
        }
        if let Some(ref ua) = self.updated_at {
            obj.insert("updatedAt".to_owned(), json!(ua));
        }
        if let Some(ref rp) = self.root_profile_id {
            obj.insert("rootProfileId".to_owned(), json!(rp));
        }
        if let Some(ref fg) = self.foreground_conversation_id {
            obj.insert("foregroundConversationId".to_owned(), json!(fg));
        }
        if let Some(mc) = self.message_count {
            obj.insert("messageCount".to_owned(), json!(mc));
        }
        if let Some(cc) = self.conversation_count {
            obj.insert("conversationCount".to_owned(), json!(cc));
        }
        if let Some(ref meta) = self.metadata {
            obj.insert("metadata".to_owned(), meta.clone());
        }
        if let Some(ref ec) = self.error_code {
            obj.insert("errorCode".to_owned(), json!(ec));
        }
        Value::Object(obj)
    }
}

/// Branch topology summary returned by [`crate::Session::branches`] and [`crate::SessionInspector::branches`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BranchSummary {
    pub branch_id: String,
    pub head: String,
    pub base_head: String,
    pub head_seq: u64,
    pub base_seq: u64,
    pub created_seq: u64,
    pub frozen: bool,
    pub is_current: bool,
}

impl BranchSummary {
    pub fn to_json(&self) -> Value {
        json!({
            "branchId": self.branch_id,
            "head": self.head,
            "baseHead": self.base_head,
            "headSeq": self.head_seq,
            "baseSeq": self.base_seq,
            "createdSeq": self.created_seq,
            "frozen": self.frozen,
            "isCurrent": self.is_current,
        })
    }
}

/// Options for [`crate::Session::read_artifact`] and [`crate::SessionInspector::read_artifact`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReadArtifactOptions {
    pub branch_id: Option<String>,
    pub offset: u64,
    pub limit: Option<usize>,
}

impl ReadArtifactOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_branch_id(mut self, branch_id: impl Into<String>) -> Self {
        self.branch_id = Some(branch_id.into());
        self
    }

    pub fn with_offset(mut self, offset: u64) -> Self {
        self.offset = offset;
        self
    }

    pub fn with_limit(mut self, limit: usize) -> Self {
        self.limit = Some(limit);
        self
    }
}

/// Semantic kind of a verified persisted artifact returned by [`ArtifactSlice`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArtifactKind {
    Json,
    Text,
    Binary,
}

impl ArtifactKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::Text => "text",
            Self::Binary => "binary",
        }
    }
}

/// Producer provenance kind of a persisted artifact returned by [`ArtifactSource`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArtifactSourceKind {
    ToolContinuation,
    ToolEvidence,
    ToolArguments,
    ToolPrepared,
    ResponseBody,
    ToolImage,
    MessageImage,
}

impl ArtifactSourceKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ToolContinuation => "tool_continuation",
            Self::ToolEvidence => "tool_evidence",
            Self::ToolArguments => "tool_arguments",
            Self::ToolPrepared => "tool_prepared",
            Self::ResponseBody => "response_body",
            Self::ToolImage => "tool_image",
            Self::MessageImage => "message_image",
        }
    }
}

/// Zero-disk-I/O provenance metadata for a branch-owned persisted artifact returned by
/// [`crate::Session::artifact_source`], [`crate::SessionInspector::artifact_source`],
/// and attached as [`ArtifactSlice::source`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtifactSource {
    pub artifact_ref: String,
    pub sha256: String,
    pub content_kind: ArtifactKind,
    pub kind: ArtifactSourceKind,
    pub conversation_id: String,
    pub turn_id: Option<String>,
    pub call_ref: Option<String>,
    pub tool_name: Option<String>,
    pub request_ref: Option<String>,
    pub model: Option<String>,
    pub purpose: Option<String>,
    pub message_index: Option<u64>,
    pub role: Option<String>,
}

impl ArtifactSource {
    pub fn to_json(&self) -> Value {
        let mut obj = serde_json::Map::new();
        obj.insert("artifactRef".to_owned(), json!(self.artifact_ref));
        obj.insert("sha256".to_owned(), json!(self.sha256));
        obj.insert("contentKind".to_owned(), json!(self.content_kind.as_str()));
        obj.insert("kind".to_owned(), json!(self.kind.as_str()));
        obj.insert("conversationId".to_owned(), json!(self.conversation_id));
        if let Some(ref tid) = self.turn_id {
            obj.insert("turnId".to_owned(), json!(tid));
        }
        match self.kind {
            ArtifactSourceKind::ToolContinuation
            | ArtifactSourceKind::ToolEvidence
            | ArtifactSourceKind::ToolArguments
            | ArtifactSourceKind::ToolPrepared
            | ArtifactSourceKind::ToolImage => {
                if let Some(ref cr) = self.call_ref {
                    obj.insert("callRef".to_owned(), json!(cr));
                }
                if let Some(ref tn) = self.tool_name {
                    obj.insert("toolName".to_owned(), json!(tn));
                }
            }
            ArtifactSourceKind::ResponseBody => {
                if let Some(ref rr) = self.request_ref {
                    obj.insert("requestRef".to_owned(), json!(rr));
                }
                if let Some(ref m) = self.model {
                    obj.insert("model".to_owned(), json!(m));
                }
                if let Some(ref p) = self.purpose {
                    obj.insert("purpose".to_owned(), json!(p));
                }
            }
            ArtifactSourceKind::MessageImage => {
                if let Some(idx) = self.message_index {
                    obj.insert("messageIndex".to_owned(), json!(idx));
                }
                if let Some(ref r) = self.role {
                    obj.insert("role".to_owned(), json!(r));
                }
                if let Some(ref cr) = self.call_ref {
                    obj.insert("callRef".to_owned(), json!(cr));
                }
                if let Some(ref tn) = self.tool_name {
                    obj.insert("toolName".to_owned(), json!(tn));
                }
            }
        }
        Value::Object(obj)
    }
}

/// Verified byte slice returned by [`crate::Session::read_artifact`] and [`crate::SessionInspector::read_artifact`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtifactSlice {
    pub artifact_ref: String,
    pub sha256: String,
    pub kind: ArtifactKind,
    pub bytes: Vec<u8>,
    pub offset: u64,
    pub total_bytes: u64,
    pub done: bool,
    pub source: ArtifactSource,
}

impl ArtifactSlice {
    pub fn to_json(&self) -> Value {
        json!({
            "artifactRef": self.artifact_ref,
            "sha256": self.sha256,
            "kind": self.kind.as_str(),
            "bytesBase64": base64_encode(&self.bytes),
            "offset": self.offset,
            "totalBytes": self.total_bytes,
            "done": self.done,
            "source": self.source.to_json(),
        })
    }
}

// ==================== Branch & Conversation Resolution ====================

struct ResolvedBranch {
    branch_id: Option<String>,
    branch_seqs: Option<std::collections::BTreeSet<u64>>,
}

fn resolve_branch_view(journal: &Journal, branch_id: Option<&str>) -> Result<ResolvedBranch> {
    let tl = checked_timeline(journal.working_set())?;
    if tl.current.is_none() && branch_id.is_none() {
        return Ok(ResolvedBranch {
            branch_id: None,
            branch_seqs: None,
        });
    }
    let vis = visible(&tl, branch_id, None)?.ok_or_else(|| {
        Error::new("branch-not-found", 404).with_details(json!({"branchId": branch_id}))
    })?;
    let is_active = branch_id.is_none()
        || tl
            .current
            .as_ref()
            .is_some_and(|c| Some(c.branch_id.as_str()) == vis.branch_id.as_deref());
    Ok(ResolvedBranch {
        branch_id: vis.branch_id,
        branch_seqs: if is_active { None } else { vis.seqs },
    })
}

fn resolve_conversation_in_branch(
    journal: &mut Journal,
    requested_cid: Option<&str>,
    branch_seqs: Option<&std::collections::BTreeSet<u64>>,
) -> Result<String> {
    let cid = match requested_cid {
        Some(c) => c.to_owned(),
        None => {
            let meta = match branch_seqs {
                None => journal.working_set().get(SESSION_META_KEY).cloned(),
                Some(seqs) => journal.get_record_in_branch(SESSION_META_KEY, Some(seqs))?,
            };
            meta.as_ref()
                .map(foreground_conversation_id_from_meta)
                .unwrap_or("main")
                .to_owned()
        }
    };
    let exists = match branch_seqs {
        None => journal
            .working_set()
            .get(&conversation_key(&cid))
            .is_some_and(Value::is_object),
        Some(seqs) => journal
            .get_record_in_branch(&conversation_key(&cid), Some(seqs))?
            .is_some_and(|v| v.is_object()),
    };
    if !exists {
        return Err(Error::new("conversation-not-found", 404)
            .with_details(json!({"conversationId": cid})));
    }
    Ok(cid)
}

// ==================== messages_page ====================

fn validate_messages_page_options(opts: &MessagesPageOptions) -> Result<()> {
    if let Some(mb) = opts.max_bytes
        && mb < 1
    {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "maxBytes", "maxBytes": mb})));
    }
    match opts.query {
        MessagesPageQuery::Latest { limit } => {
            if !(1..=MAX_MESSAGES_PAGE_LIMIT).contains(&limit) {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "limit", "limit": limit})));
            }
        }
        MessagesPageQuery::Before { index, limit } | MessagesPageQuery::After { index, limit } => {
            if index > MAX_SAFE_INTEGER {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "index", "index": index})));
            }
            if !(1..=MAX_MESSAGES_PAGE_LIMIT).contains(&limit) {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "limit", "limit": limit})));
            }
        }
        MessagesPageQuery::Around {
            index,
            before,
            after,
        } => {
            if index > MAX_SAFE_INTEGER {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "index", "index": index})));
            }
            if before > MAX_MESSAGES_PAGE_LIMIT {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "before", "before": before})));
            }
            if after > MAX_MESSAGES_PAGE_LIMIT {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "after", "after": after})));
            }
        }
    }
    Ok(())
}

/// Branch-aware, compact UTF-8 JSON byte-budgeted, O(page) lazy message paging.
pub(crate) fn project_messages_page(
    journal: &mut Journal,
    opts: &MessagesPageOptions,
) -> Result<MessagesPage> {
    validate_messages_page_options(opts)?;
    let resolved = resolve_branch_view(journal, opts.branch_id.as_deref())?;
    let cid = resolve_conversation_in_branch(
        journal,
        opts.conversation_id.as_deref(),
        resolved.branch_seqs.as_ref(),
    )?;

    let commit_seq = journal.seq();
    let (total_messages, min_idx, max_idx, candidates) = {
        let owned_slots: Option<BTreeMap<u64, MsgSlot>>;
        let slots: &BTreeMap<u64, MsgSlot> = match resolved.branch_seqs.as_ref() {
            None => match journal.active_conversation_messages_meta(&cid) {
                Some(s) => s,
                None => {
                    owned_slots = Some(BTreeMap::new());
                    owned_slots.as_ref().unwrap()
                }
            },
            Some(seqs) => {
                owned_slots = Some(journal.resolve_branch_messages_meta(&cid, Some(seqs)));
                owned_slots.as_ref().unwrap()
            }
        };

        let total_messages = slots.len();
        if total_messages == 0 {
            return Ok(MessagesPage {
                conversation_id: cid,
                branch_id: resolved.branch_id,
                commit_seq,
                total_messages: 0,
                items: Vec::new(),
                has_older: false,
                has_newer: false,
            });
        }

        let min_idx = *slots.keys().next().unwrap();
        let max_idx = *slots.keys().next_back().unwrap();

        let candidates: Vec<(u64, u64)> = match opts.query {
            MessagesPageQuery::Latest { limit } => slots
                .iter()
                .rev()
                .take(limit)
                .map(|(&idx, s)| (idx, s.seq))
                .collect(),
            MessagesPageQuery::Before { index, limit } => slots
                .range(..index)
                .rev()
                .take(limit)
                .map(|(&idx, s)| (idx, s.seq))
                .collect(),
            MessagesPageQuery::After { index, limit } => slots
                .range((Bound::Excluded(index), Bound::Unbounded))
                .take(limit)
                .map(|(&idx, s)| (idx, s.seq))
                .collect(),
            MessagesPageQuery::Around {
                index,
                before,
                after,
            } => {
                let lo = index.saturating_sub(before as u64);
                let hi = index.saturating_add(after as u64);
                let mut order = Vec::new();
                if let Some(anchor) = slots.get(&index) {
                    order.push((index, anchor.seq));
                }
                let left_desc: Vec<(u64, u64)> = slots
                    .range(lo..index)
                    .rev()
                    .map(|(&idx, s)| (idx, s.seq))
                    .collect();
                let right_asc: Vec<(u64, u64)> = slots
                    .range((Bound::Excluded(index), Bound::Included(hi)))
                    .map(|(&idx, s)| (idx, s.seq))
                    .collect();
                let max_steps = left_desc.len().max(right_asc.len());
                for step in 0..max_steps {
                    if let Some(&item) = left_desc.get(step) {
                        order.push(item);
                    }
                    if let Some(&item) = right_asc.get(step) {
                        order.push(item);
                    }
                }
                order
            }
        };
        (total_messages, min_idx, max_idx, candidates)
    };

    let mut picked: Vec<(u64, Value)> = Vec::new();
    let mut used_bytes: usize = 0;

    for (idx, seq) in candidates {
        // Early stop BEFORE extra pread once budget is already exhausted on at least 1 accepted item:
        // every valid JSON object is >= 2 bytes, so `used_bytes >= cap` guarantees the next item overflows.
        if !picked.is_empty()
            && let Some(cap) = opts.max_bytes
            && used_bytes >= cap
        {
            break;
        }
        let Some(msg) = journal.read_message_at_seq(&cid, idx, seq)? else {
            continue;
        };
        let item_bytes = serde_json::to_string(&msg)
            .map_err(|_| Error::new("corrupt-session", 503))?
            .len();
        if picked.is_empty() {
            // 1-item progress floor: always accept the closest candidate even if > max_bytes.
            used_bytes = used_bytes.saturating_add(item_bytes);
            picked.push((idx, msg));
            if let Some(cap) = opts.max_bytes
                && used_bytes > cap
            {
                break;
            }
        } else {
            if let Some(cap) = opts.max_bytes
                && used_bytes.saturating_add(item_bytes) > cap
            {
                // Immediate stop preserves strict gapless contiguity (especially in `Around`).
                break;
            }
            used_bytes = used_bytes.saturating_add(item_bytes);
            picked.push((idx, msg));
        }
    }

    picked.sort_by_key(|(idx, _)| *idx);
    let (has_older, has_newer) = if !picked.is_empty() {
        let first_idx = picked.first().unwrap().0;
        let last_idx = picked.last().unwrap().0;
        (first_idx > min_idx, last_idx < max_idx)
    } else {
        match opts.query {
            MessagesPageQuery::Before { index, .. } => (false, index <= max_idx),
            MessagesPageQuery::After { index, .. } => (index >= min_idx, false),
            MessagesPageQuery::Around {
                index,
                before,
                after,
            } => (
                index.saturating_sub(before as u64) > min_idx,
                index.saturating_add(after as u64) < max_idx,
            ),
            MessagesPageQuery::Latest { .. } => (false, false),
        }
    };

    let items: Vec<Value> = picked.into_iter().map(|(_, v)| v).collect();
    Ok(MessagesPage {
        conversation_id: cid,
        branch_id: resolved.branch_id,
        commit_seq,
        total_messages,
        items,
        has_older,
        has_newer,
    })
}

// ==================== tool_facts & tool_facts_by_refs ====================

fn offload_marker_ref_bytes(val: Option<&Value>) -> Option<(&str, u64)> {
    val.and_then(crate::records::summary::parse_offload_stub)
}

pub(crate) fn extract_call_id(val: &Value) -> Option<&str> {
    val.get("callId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| {
            val.pointer("/schedule/callId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        })
}

pub(crate) fn build_tool_schedule_view(val: &Value) -> Option<Value> {
    let sched = val.get("schedule")?.as_object()?;
    let batch_ref = sched
        .get("batchRef")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())?;
    let mut out = serde_json::Map::new();
    out.insert("batchRef".to_owned(), json!(batch_ref));
    if let Some(ack) = sched
        .get("ack")
        .and_then(Value::as_str)
        .filter(|s| matches!(*s, "running" | "queued"))
    {
        out.insert("ack".to_owned(), json!(ack));
    }
    if sched.get("delivered").and_then(Value::as_bool) == Some(true) {
        out.insert("delivered".to_owned(), json!(true));
    }
    Some(Value::Object(out))
}

pub(crate) struct CallArgumentsMeta<'a> {
    pub arguments_bytes: Option<u64>,
    pub arguments_artifact_ref: Option<&'a str>,
    pub arguments_oversized: bool,
    pub inline_raw: Option<&'a str>,
    pub prepared_artifact_ref: Option<&'a str>,
}

pub(crate) fn inspect_call_arguments_meta(val: &Value) -> CallArgumentsMeta<'_> {
    let arguments_oversized =
        val.get("argumentsOversized").and_then(Value::as_bool) == Some(true);
    let (arguments_bytes, arguments_artifact_ref, inline_raw) = if arguments_oversized {
        (val.get("argumentsBytes").and_then(Value::as_u64), None, None)
    } else if let Some(s) = val.get("rawArguments").and_then(Value::as_str) {
        (Some(s.len() as u64), None, Some(s))
    } else if let Some((aref, bytes)) = offload_marker_ref_bytes(val.get("rawArguments")) {
        (Some(bytes), Some(aref), None)
    } else {
        (None, None, None)
    };
    let prepared_artifact_ref =
        offload_marker_ref_bytes(val.get("prepared")).map(|(aref, _)| aref);
    CallArgumentsMeta {
        arguments_bytes,
        arguments_artifact_ref,
        arguments_oversized,
        inline_raw,
        prepared_artifact_ref,
    }
}

fn hydrate_tool_fact_arguments(fact: &mut Value, val: &Value, artifacts_dir: &Path) -> Result<()> {
    let meta = inspect_call_arguments_meta(val);
    if !meta.arguments_oversized {
        if let Some(raw) = meta.inline_raw {
            fact["rawArguments"] = json!(raw);
        } else if let Some(aref) = meta.arguments_artifact_ref {
            let bytes = read_cas_artifact_bytes_verified(artifacts_dir, aref)?;
            let parsed: Value = serde_json::from_slice(&bytes).map_err(|_| {
                Error::new("artifact-unavailable", 503).with_details(json!({"artifactRef": aref}))
            })?;
            let raw = parsed.get("raw").and_then(Value::as_str).ok_or_else(|| {
                Error::new("artifact-unavailable", 503).with_details(json!({"artifactRef": aref}))
            })?;
            fact["rawArguments"] = json!(raw);
        }
    }
    if let Some(prep) = val.get("prepared").filter(|v| !v.is_null()) {
        if let Some(aref) = meta.prepared_artifact_ref {
            let bytes = read_cas_artifact_bytes_verified(artifacts_dir, aref)?;
            let parsed: Value = serde_json::from_slice(&bytes).map_err(|_| {
                Error::new("artifact-unavailable", 503).with_details(json!({"artifactRef": aref}))
            })?;
            if !parsed.is_null() {
                fact["prepared"] = parsed;
            }
        } else {
            fact["prepared"] = prep.clone();
        }
    }
    Ok(())
}

pub(crate) fn build_tool_fact(val: &Value) -> Value {
    let mut fact = json!({
        "callRef": val["callRef"],
        "conversationId": val["conversationId"],
        "name": val["name"],
        "status": val["status"],
        "turnId": val["turnId"],
        "requestId": val["requestId"],
        "dispatchStarted": val["dispatchStarted"].as_bool().unwrap_or(false),
    });
    if let Some(call_id) = extract_call_id(val) {
        fact["callId"] = json!(call_id);
    }
    if let Some(iid) = val.get("interactionId").filter(|v| !v.is_null()) {
        fact["interactionId"] = iid.clone();
    }
    if let Some(err) = val.get("error").filter(|v| !v.is_null()) {
        fact["error"] = err.clone();
    }
    if let Some(eu) = val.get("effectUncertain").filter(|v| !v.is_null()) {
        fact["effectUncertain"] = eu.clone();
    }
    if let Some(ev) = val.get("evidence").and_then(Value::as_object) {
        if let Some(bytes) = ev.get("bytes") {
            fact["evidenceBytes"] = bytes.clone();
        }
        if let Some(aref) = ev.get("artifactRef") {
            fact["artifactRef"] = aref.clone();
        }
    }
    if let Some(cont) = val.get("continuation").filter(|v| v.is_object()) {
        fact["continuation"] = cont.clone();
        if fact.get("artifactRef").is_none()
            && let Some(p1) = cont.get("p1")
        {
            fact["artifactRef"] = p1.clone();
        }
    }
    let arg_meta = inspect_call_arguments_meta(val);
    if let Some(bytes) = arg_meta.arguments_bytes {
        fact["argumentsBytes"] = json!(bytes);
    }
    if let Some(aref) = arg_meta.arguments_artifact_ref {
        fact["argumentsArtifactRef"] = json!(aref);
    }
    if arg_meta.arguments_oversized {
        fact["argumentsOversized"] = json!(true);
    }
    if let Some(pref) = arg_meta.prepared_artifact_ref {
        fact["preparedArtifactRef"] = json!(pref);
    }
    if let Some(sched) = build_tool_schedule_view(val) {
        fact["schedule"] = sched;
    }
    fact
}

/// Indexed, lazy `tool_facts` filtering through `SecondaryMetaIndex` first and `pread`ing ONLY
/// the sliced `[cursor..cursor+limit]` page on the active or specified `branch_id`.
pub(crate) fn project_tool_facts_from_journal(
    journal: &mut Journal,
    artifacts_dir: &Path,
    opts: &ToolFactsOptions,
) -> Result<Vec<Value>> {
    let resolved = resolve_branch_view(journal, opts.branch_id.as_deref())?;
    let slice: Vec<(String, u64)> = {
        let calls = journal.resolve_branch_calls_meta(resolved.branch_seqs.as_ref());
        let mut matched: Vec<(String, u64)> = Vec::new();
        for (key, seq, meta) in calls {
            if let Some(cid) = opts.conversation_id.as_deref()
                && meta.conversation_id != cid
            {
                continue;
            }
            if let Some(tid) = opts.turn_id.as_deref()
                && meta.turn_id.as_deref() != Some(tid)
            {
                continue;
            }
            matched.push((key, seq));
        }
        let tail = if opts.cursor < matched.len() {
            &matched[opts.cursor..]
        } else {
            &[]
        };
        let sliced = match opts.limit {
            Some(lim) => &tail[..tail.len().min(lim)],
            None => tail,
        };
        sliced.to_vec()
    };
    let mut items = Vec::with_capacity(slice.len());
    for (key, seq) in slice {
        if let Some(val) = journal.read_record_at_seq(&key, seq)?
            && val.is_object()
        {
            let mut fact = build_tool_fact(&val);
            if opts.include_values
                && let Some(ev) = val.get("evidence")
                && let Some(loaded) = load_evidence_value(ev, artifacts_dir)?
            {
                fact["value"] = loaded;
            }
            if opts.include_arguments {
                hydrate_tool_fact_arguments(&mut fact, &val, artifacts_dir)?;
            }
            items.push(fact);
        }
    }
    Ok(items)
}

/// Zero-pread timeline branch topology enumeration sorted by `(createdSeq ASC, branchId ASCII ASC)`.
pub(crate) fn project_branches(journal: &Journal) -> Result<Vec<BranchSummary>> {
    let tl = checked_timeline(journal.working_set())?;
    let current_bid = tl.current.as_ref().map(|c| c.branch_id.as_str());
    let mut out = Vec::with_capacity(tl.branches.len());
    for (bid, br) in &tl.branches {
        let head_seq = tl
            .nodes
            .get(&br.head)
            .ok_or_else(|| Error::new("corrupt-session", 503))?
            .seq;
        let base_seq = tl
            .nodes
            .get(&br.base_head)
            .ok_or_else(|| Error::new("corrupt-session", 503))?
            .seq;
        out.push(BranchSummary {
            branch_id: bid.clone(),
            head: br.head.clone(),
            base_head: br.base_head.clone(),
            head_seq,
            base_seq,
            created_seq: br.created_seq,
            frozen: br.frozen,
            is_current: current_bid == Some(bid.as_str()),
        });
    }
    out.sort_by(|a, b| (a.created_seq, &a.branch_id).cmp(&(b.created_seq, &b.branch_id)));
    Ok(out)
}

/// Single-source 15-code read-time retryability classification for model protocol failures.
///
/// Never persisted to `journal.jsonl`; projected at read time onto failed turns in [`project_turns_in_branch`].
pub(crate) fn model_retryable(code: &str) -> Option<bool> {
    match code {
        "transport" | "rate-limit" | "incomplete-stream" | "stream-idle-timeout" => Some(true),
        "context-overflow"
        | "context-budget"
        | "model-auth"
        | "invalid-request"
        | "invalid-stream"
        | "invalid-usage"
        | "unsupported-finish-reason"
        | "protocol-closed"
        | "model-error"
        | "model-output-too-large"
        | "model-stream-too-large" => Some(false),
        _ => None,
    }
}

/// Branch-aware conversation turns projection:
/// - Omitted `conversation_id` resolves target branch's `foregroundConversationId`;
/// - Explicit unknown `conversation_id` returns `404 conversation-not-found`;
/// - Unknown `branch_id` returns `404 branch-not-found`;
/// - Failed turns project read-time `retryable` (for the 15 model codes only) and top-level
///   `details` (cloned from `error.details` when present, preserving `error` intact).
pub(crate) fn project_turns_in_branch(
    journal: &mut Journal,
    conversation_id: Option<&str>,
    branch_id: Option<&str>,
) -> Result<Vec<Value>> {
    let resolved = resolve_branch_view(journal, branch_id)?;
    let cid = resolve_conversation_in_branch(
        journal,
        conversation_id,
        resolved.branch_seqs.as_ref(),
    )?;
    let mut turns = journal.load_conversation_turns_in_branch(&cid, resolved.branch_seqs.as_ref())?;
    for turn in &mut turns {
        if turn["status"].as_str() == Some("failed") {
            let code = turn["code"]
                .as_str()
                .or_else(|| turn.pointer("/error/code").and_then(Value::as_str))
                .unwrap_or_default()
                .to_owned();
            let retryable = model_retryable(&code);
            let top_details = turn
                .pointer("/error/details")
                .filter(|v| v.is_object())
                .cloned();
            if let Some(obj) = turn.as_object_mut() {
                if let Some(r) = retryable {
                    obj.insert("retryable".to_owned(), json!(r));
                } else {
                    obj.remove("retryable");
                }
                if let Some(d) = top_details {
                    obj.insert("details".to_owned(), d);
                }
            }
        }
    }
    Ok(turns)
}

fn tool_artifact_source(
    artifact_ref: &str,
    sha256: String,
    content_kind: ArtifactKind,
    kind: ArtifactSourceKind,
    meta: &crate::records::summary::CallMeta,
) -> ArtifactSource {
    ArtifactSource {
        artifact_ref: artifact_ref.to_owned(),
        sha256,
        content_kind,
        kind,
        conversation_id: meta.conversation_id.clone(),
        turn_id: meta.turn_id.clone(),
        call_ref: Some(meta.call_ref.clone()),
        tool_name: Some(meta.name.clone()),
        request_ref: None,
        model: None,
        purpose: None,
        message_index: None,
        role: None,
    }
}

/// Deterministic zero-disk-I/O artifact ownership & provenance resolution over `SecondaryMetaIndex`.
///
/// Strict cross-language precedence & tie-breaking:
/// - Tier 0 (`p1.<64-hex>`): `CallMeta.p1` earliest `(firstCommitSeq ASC, changeIndex ASC)`
/// - Tier (a1) (`<64-hex>`): `CallMeta.evidence_artifact_ref` (`tool_evidence`, `Json`)
/// - Tier (a2) (`<64-hex>`): `CallMeta.args_artifact_ref` (`tool_arguments`, `Json`)
/// - Tier (a3) (`<64-hex>`): `CallMeta.prepared_artifact_ref` (`tool_prepared`, `Json`)
/// - Tier (b) (`<64-hex>`): `RequestMeta.result_body_artifact_ref` earliest `(commitSeq ASC, requestRef ASCII ASC)` (`response_body`, `Json`)
/// - Tier (c) (`<64-hex>`): `CallMeta.continuation_digest` (`tool_continuation`, `Text`)
/// - Tier (d1) (`<64-hex>`): `CallMeta.receipt_image_refs` (`tool_image`, `Binary`)
/// - Tier (d2) (`<64-hex>`): `MessageMeta.image_artifact_refs` earliest `(conversationId ASCII ASC, messageIndex ASC)` (`message_image`, `Binary`)
fn resolve_artifact_source_in_branch(
    journal: &Journal,
    artifact_ref: &str,
    branch_id: Option<&str>,
) -> Result<Option<(ArtifactSource, String)>> {
    if !is_valid_artifact_ref(artifact_ref) {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "artifactRef", "artifactRef": artifact_ref})));
    }

    let tl = checked_timeline(journal.working_set())?;
    let (target_branch_id, vis_seqs, is_active) =
        if tl.current.is_none() && branch_id.is_none() {
            (None, None, true)
        } else {
            let vis = visible(&tl, branch_id, None)?.ok_or_else(|| {
                Error::new("branch-not-found", 404).with_details(json!({"branchId": branch_id}))
            })?;
            let active = branch_id.is_none()
                || tl
                    .current
                    .as_ref()
                    .is_some_and(|c| Some(c.branch_id.as_str()) == vis.branch_id.as_deref());
            (vis.branch_id, vis.seqs, active)
        };

    let call_filter_seqs = if is_active { None } else { vis_seqs.as_ref() };
    // Already deterministically sorted by `(firstCommitSeq ASC, changeIndex ASC, key ASCII ASC)`.
    let branch_calls = journal.resolve_branch_calls_meta(call_filter_seqs);

    if artifact_ref.starts_with("p1.") {
        // Tier 0: `p1.<64-hex>` -> `CallMeta.p1`
        for (_, _, meta) in &branch_calls {
            if meta.p1.as_deref() == Some(artifact_ref)
                && let Some(ref digest) = meta.continuation_digest
            {
                let src = tool_artifact_source(
                    artifact_ref,
                    digest.clone(),
                    ArtifactKind::Text,
                    ArtifactSourceKind::ToolContinuation,
                    meta,
                );
                return Ok(Some((src, format!("{digest}.json"))));
            }
        }
        return Ok(None);
    }

    // Tier (a1): `CallMeta.evidence_artifact_ref` -> `tool_evidence` (Json)
    for (_, _, meta) in &branch_calls {
        if meta.evidence_artifact_ref.as_deref() == Some(artifact_ref) {
            let src = tool_artifact_source(
                artifact_ref,
                artifact_ref.to_owned(),
                ArtifactKind::Json,
                ArtifactSourceKind::ToolEvidence,
                meta,
            );
            return Ok(Some((src, format!("{artifact_ref}.json"))));
        }
    }

    // Tier (a2): `CallMeta.args_artifact_ref` -> `tool_arguments` (Json)
    for (_, _, meta) in &branch_calls {
        if meta.args_artifact_ref.as_deref() == Some(artifact_ref) {
            let src = tool_artifact_source(
                artifact_ref,
                artifact_ref.to_owned(),
                ArtifactKind::Json,
                ArtifactSourceKind::ToolArguments,
                meta,
            );
            return Ok(Some((src, format!("{artifact_ref}.json"))));
        }
    }

    // Tier (a3): `CallMeta.prepared_artifact_ref` -> `tool_prepared` (Json)
    for (_, _, meta) in &branch_calls {
        if meta.prepared_artifact_ref.as_deref() == Some(artifact_ref) {
            let src = tool_artifact_source(
                artifact_ref,
                artifact_ref.to_owned(),
                ArtifactKind::Json,
                ArtifactSourceKind::ToolPrepared,
                meta,
            );
            return Ok(Some((src, format!("{artifact_ref}.json"))));
        }
    }

    // Tier (b): Branch-visible `RequestMeta.result_body_artifact_ref` (sorted by `(commitSeq ASC, requestRef ASCII ASC)`)
    let branch_requests = journal.resolve_branch_requests_meta(
        &tl,
        target_branch_id.as_deref(),
        vis_seqs.as_ref(),
    );
    for (_, rm) in branch_requests {
        if rm.result_body_artifact_ref.as_deref() == Some(artifact_ref) {
            let src = ArtifactSource {
                artifact_ref: artifact_ref.to_owned(),
                sha256: artifact_ref.to_owned(),
                content_kind: ArtifactKind::Json,
                kind: ArtifactSourceKind::ResponseBody,
                conversation_id: rm.conversation_id.clone().unwrap_or_default(),
                turn_id: rm.turn_id.clone(),
                call_ref: None,
                tool_name: None,
                request_ref: Some(rm.request_ref.clone()),
                model: Some(rm.model.clone().unwrap_or_default()),
                purpose: Some(
                    rm.purpose
                        .clone()
                        .unwrap_or_else(|| "turn".to_owned()),
                ),
                message_index: None,
                role: None,
            };
            return Ok(Some((src, format!("{artifact_ref}.json"))));
        }
    }

    // Tier (c): `CallMeta.continuation_digest` -> `tool_continuation` (Text)
    for (_, _, meta) in &branch_calls {
        if meta.continuation_digest.as_deref() == Some(artifact_ref) {
            let src = tool_artifact_source(
                artifact_ref,
                artifact_ref.to_owned(),
                ArtifactKind::Text,
                ArtifactSourceKind::ToolContinuation,
                meta,
            );
            return Ok(Some((src, format!("{artifact_ref}.json"))));
        }
    }

    // Tier (d1): `CallMeta.receipt_image_refs` -> `tool_image` (Binary)
    for (_, _, meta) in &branch_calls {
        if meta.receipt_image_refs.iter().any(|r| r == artifact_ref) {
            let src = tool_artifact_source(
                artifact_ref,
                artifact_ref.to_owned(),
                ArtifactKind::Binary,
                ArtifactSourceKind::ToolImage,
                meta,
            );
            return Ok(Some((src, format!("{artifact_ref}.bin"))));
        }
    }

    // Tier (d2): `MessageMeta.image_artifact_refs` (sorted by `(conversationId ASCII ASC, messageIndex ASC)`) -> `message_image` (Binary)
    let branch_messages = journal.resolve_all_branch_messages_meta(call_filter_seqs);
    for mm in branch_messages {
        if mm.image_artifact_refs.iter().any(|r| r == artifact_ref) {
            let src = ArtifactSource {
                artifact_ref: artifact_ref.to_owned(),
                sha256: artifact_ref.to_owned(),
                content_kind: ArtifactKind::Binary,
                kind: ArtifactSourceKind::MessageImage,
                conversation_id: mm.cid.clone(),
                turn_id: mm.turn_id.clone(),
                call_ref: mm.call_ref.clone(),
                tool_name: mm.name.clone(),
                request_ref: None,
                model: None,
                purpose: None,
                message_index: Some(mm.index),
                role: Some(mm.role.clone()),
            };
            return Ok(Some((src, format!("{artifact_ref}.bin"))));
        }
    }

    Ok(None)
}

/// Zero-disk-I/O, zero-`pread` artifact provenance lookup scoped to the active or specified `branch_id`.
pub(crate) fn project_artifact_source(
    journal: &Journal,
    artifact_ref: &str,
    branch_id: Option<&str>,
) -> Result<Option<ArtifactSource>> {
    Ok(resolve_artifact_source_in_branch(journal, artifact_ref, branch_id)?.map(|(src, _)| src))
}

/// Branch-scoped, symlink-safe, full-file SHA-256-verified read-only artifact slicing.
///
/// Always checks symlink safety and verifies full-file SHA-256 BEFORE applying `offset`/`limit` slicing.
pub(crate) fn project_read_artifact(
    journal: &Journal,
    artifacts_dir: &Path,
    artifact_ref: &str,
    options: &ReadArtifactOptions,
) -> Result<ArtifactSlice> {
    if !is_valid_artifact_ref(artifact_ref) {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "artifactRef", "artifactRef": artifact_ref})));
    }
    if options.offset > MAX_SAFE_INTEGER {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "offset", "offset": options.offset})));
    }
    let limit = options.limit.unwrap_or(DEFAULT_READ_ARTIFACT_BYTES);
    if !(1..=MAX_READ_ARTIFACT_BYTES).contains(&limit) {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "field": "limit",
            "limit": limit,
            "maxBytes": MAX_READ_ARTIFACT_BYTES,
        })));
    }

    let Some((source, filename)) =
        resolve_artifact_source_in_branch(journal, artifact_ref, options.branch_id.as_deref())?
    else {
        return Err(Error::new("artifact-not-found", 404)
            .with_details(json!({"artifactRef": artifact_ref})));
    };

    // Always verify non-symlink regular file + full-file SHA-256 BEFORE slicing (even when
    // `offset >= total_bytes` or `total_bytes == 0`)!
    let raw = read_verified_artifact_file(artifacts_dir, &filename, &source.sha256, artifact_ref)?;

    let total_bytes = raw.len() as u64;
    let bytes = if options.offset >= total_bytes {
        Vec::new()
    } else {
        let start = options.offset as usize;
        let end = start.saturating_add(limit).min(raw.len());
        raw[start..end].to_vec()
    };
    let done = options.offset.saturating_add(bytes.len() as u64) >= total_bytes;

    Ok(ArtifactSlice {
        artifact_ref: artifact_ref.to_owned(),
        sha256: source.sha256.clone(),
        kind: source.content_kind,
        bytes,
        offset: options.offset,
        total_bytes,
        done,
        source,
    })
}

/// Branch-aware, O(1)-`pread` `tool_value` lookup (`503 artifact-unavailable` on missing/tampered/corrupt artifact).
pub(crate) fn project_tool_value_from_journal(
    journal: &mut Journal,
    artifacts_dir: &Path,
    call_ref: &str,
    branch_id: Option<&str>,
) -> Result<Option<Value>> {
    let resolved = resolve_branch_view(journal, branch_id)?;
    let Some(seq) = journal
        .resolve_call_meta_in_branch(call_ref, resolved.branch_seqs.as_ref())
        .map(|(s, _)| s)
    else {
        return Ok(None);
    };
    let key = format!("call:{call_ref}");
    let Some(raw) = journal.read_record_at_seq(&key, seq)? else {
        return Ok(None);
    };
    if !raw.is_object() {
        return Ok(None);
    }
    load_evidence_value(&raw["evidence"], artifacts_dir)
}

/// Batch, deduplicated, branch- and conversation-scoped O(k) tool fact lookup.
pub(crate) fn project_tool_facts_by_refs(
    journal: &mut Journal,
    artifacts_dir: &Path,
    call_refs: &[&str],
    opts: &ToolFactsByRefsOptions,
    conversation_scope: Option<&str>,
) -> Result<ToolFactsByRefsResult> {
    if call_refs.len() > MAX_TOOL_FACTS_BY_REFS {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "field": "callRefs",
            "max": MAX_TOOL_FACTS_BY_REFS,
            "actual": call_refs.len(),
        })));
    }
    let mut dedup: Vec<&str> = Vec::with_capacity(call_refs.len());
    let mut seen: HashSet<&str> = HashSet::with_capacity(call_refs.len());
    for &raw_ref in call_refs {
        if raw_ref.is_empty() || raw_ref.trim().is_empty() {
            return Err(Error::new("invalid-arguments", 400)
                .with_details(json!({"field": "callRefs", "reason": "empty-call-ref"})));
        }
        if seen.insert(raw_ref) {
            dedup.push(raw_ref);
        }
    }

    let resolved = resolve_branch_view(journal, opts.branch_id.as_deref())?;
    let commit_seq = journal.seq();
    if dedup.is_empty() {
        return Ok(ToolFactsByRefsResult {
            items: Vec::new(),
            missing: Vec::new(),
            commit_seq,
        });
    }

    let mut items = Vec::with_capacity(dedup.len());
    let mut missing = Vec::new();
    for cref in dedup {
        let Some((seq, in_scope)) = journal
            .resolve_call_meta_in_branch(cref, resolved.branch_seqs.as_ref())
            .map(|(s, meta)| {
                (
                    s,
                    conversation_scope.is_none_or(|scope_cid| meta.conversation_id == scope_cid),
                )
            })
        else {
            missing.push(cref.to_owned());
            continue;
        };
        if !in_scope {
            missing.push(cref.to_owned());
            continue;
        }
        let key = format!("call:{cref}");
        let Some(val) = journal.read_record_at_seq(&key, seq)? else {
            missing.push(cref.to_owned());
            continue;
        };
        if !val.is_object() {
            missing.push(cref.to_owned());
            continue;
        }
        let mut fact = build_tool_fact(&val);
        if opts.include_values
            && let Some(ev) = val.get("evidence")
            && let Some(loaded) = load_evidence_value(ev, artifacts_dir)?
        {
            fact["value"] = loaded;
        }
        if opts.include_arguments {
            hydrate_tool_fact_arguments(&mut fact, &val, artifacts_dir)?;
        }
        items.push(fact);
    }

    Ok(ToolFactsByRefsResult {
        items,
        missing,
        commit_seq,
    })
}

// ==================== message_summaries ====================

fn validate_summaries_options(opts: &MessageSummariesOptions) -> Result<Option<HashSet<&str>>> {
    if !(1..=MAX_SUMMARIES_LIMIT).contains(&opts.limit) {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "limit", "limit": opts.limit})));
    }
    if opts.max_preview_chars > MAX_PREVIEW_CHARS {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "field": "maxPreviewChars",
            "maxPreviewChars": opts.max_preview_chars,
        })));
    }
    if (opts.cursor as u64) > MAX_SAFE_INTEGER {
        return Err(Error::new("invalid-arguments", 400)
            .with_details(json!({"field": "cursor", "cursor": opts.cursor})));
    }
    if let Some(ref roles) = opts.roles {
        let mut set = HashSet::with_capacity(roles.len());
        for r in roles {
            if !matches!(r.as_str(), "user" | "assistant" | "tool" | "event" | "system") {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "roles", "role": r})));
            }
            set.insert(r.as_str());
        }
        Ok(Some(set))
    } else {
        Ok(None)
    }
}

/// Zero-body-pread message outline query strictly powered by `SecondaryMetaIndex`.
pub(crate) fn project_message_summaries(
    journal: &mut Journal,
    opts: &MessageSummariesOptions,
) -> Result<MessageSummaryPage> {
    let role_filter = validate_summaries_options(opts)?;
    let resolved = resolve_branch_view(journal, opts.branch_id.as_deref())?;
    let cid = resolve_conversation_in_branch(
        journal,
        opts.conversation_id.as_deref(),
        resolved.branch_seqs.as_ref(),
    )?;

    let owned_slots: Option<BTreeMap<u64, MsgSlot>>;
    let slots: &BTreeMap<u64, MsgSlot> = match resolved.branch_seqs.as_ref() {
        None => match journal.active_conversation_messages_meta(&cid) {
            Some(s) => s,
            None => {
                owned_slots = Some(BTreeMap::new());
                owned_slots.as_ref().unwrap()
            }
        },
        Some(seqs) => {
            owned_slots = Some(journal.resolve_branch_messages_meta(&cid, Some(seqs)));
            owned_slots.as_ref().unwrap()
        }
    };

    let total_messages = slots.len();
    let commit_seq = journal.seq();
    let matching: Vec<&MsgSlot> = slots
        .values()
        .filter(|s| {
            role_filter
                .as_ref()
                .is_none_or(|rf| rf.contains(s.meta.role.as_str()))
        })
        .collect();
    let total_matching = matching.len();

    if opts.cursor >= total_matching {
        return Ok(MessageSummaryPage {
            conversation_id: cid,
            branch_id: resolved.branch_id,
            commit_seq,
            total_messages,
            total_matching,
            items: Vec::new(),
            next_cursor: None,
        });
    }

    let end = (opts.cursor + opts.limit).min(total_matching);
    let next_cursor = if end < total_matching {
        Some(end)
    } else {
        None
    };

    let items: Vec<MessageSummary> = matching[opts.cursor..end]
        .iter()
        .map(|slot| {
            let m = &slot.meta;
            let is_tool = m.role == "tool";
            let is_event = m.role == "event";
            MessageSummary {
                index: m.index,
                role: m.role.clone(),
                event: if is_event { m.event.clone() } else { None },
                turn_id: m.turn_id.clone(),
                created_at: if is_tool { None } else { m.created_at.clone() },
                has_tool_calls: m.has_tool_calls,
                tool_call_count: m.tool_call_count as usize,
                content_bytes: m.content_bytes as usize,
                preview: truncate_unicode_scalars(&m.preview, opts.max_preview_chars),
                call_ref: if is_tool { m.call_ref.clone() } else { None },
                name: if is_tool { m.name.clone() } else { None },
                is_error: if is_tool { m.is_error } else { None },
            }
        })
        .collect();

    Ok(MessageSummaryPage {
        conversation_id: cid,
        branch_id: resolved.branch_id,
        commit_seq,
        total_messages,
        total_matching,
        items,
        next_cursor,
    })
}

// ==================== Last Response & Inspector Views ====================

/// O(1) last completed turn response lookup (at most 1 `pread` for the latest completed turn).
pub(crate) fn project_last_response_from_journal(
    journal: &mut Journal,
    conversation_id: &str,
) -> Result<Option<Value>> {
    let Some((key, seq)) = journal
        .find_last_turn_meta(conversation_id, |m| m.status == "completed")
        .map(|(k, s, _)| (k, s))
    else {
        return Ok(None);
    };
    let Some(t) = journal.read_record_at_seq(&key, seq)? else {
        return Ok(None);
    };
    if !t.is_object() {
        return Ok(None);
    }
    Ok(Some(json!({
        "turnId": t["turnId"],
        "requestId": t["requestId"],
        "output": t["output"],
        "responseRef": t["responseRef"],
        "finishedAt": t["finishedAt"],
    })))
}

/// Active-branch conversation summaries sorted by `(createdAt, conversationId)` (0 `pread`s).
pub(crate) fn project_conversations_summary(journal: &Journal) -> Vec<Value> {
    let mut convs: Vec<(&str, &str, Value)> = Vec::new();
    for (k, val) in journal.working_set() {
        if !k.starts_with(CONVERSATION_PREFIX) || !val.is_object() {
            continue;
        }
        let mut item = json!({
            "conversationId": val["conversationId"],
            "parentId": val["parentId"],
            "depth": val["depth"],
            "remainingDepth": val["remainingDepth"],
            "profileKey": val["profileKey"],
            "retention": val["retention"],
            "lifecycle": val["lifecycle"],
            "messageCount": val["messageCount"],
        });
        if let Some(pr) = val.get("pauseReason").filter(|v| !v.is_null()) {
            item["pauseReason"] = pr.clone();
        }
        if let Some(pn) = val.get("pauseNote").filter(|v| !v.is_null()) {
            item["pauseNote"] = pn.clone();
        }
        if let Some(meta) = val.get("metadata").filter(|v| v.is_object()) {
            item["metadata"] = meta.clone();
        }
        convs.push((
            val["createdAt"].as_str().unwrap_or_default(),
            val["conversationId"].as_str().unwrap_or_default(),
            item,
        ));
    }
    convs.sort_by(|a, b| (a.0, a.1).cmp(&(b.0, b.1)));
    convs.into_iter().map(|(_, _, v)| v).collect()
}

/// Dedicated 11-field read-only `InspectorSessionView` (0 `pread`s).
pub(crate) fn project_inspector_session_view(
    journal: &Journal,
    session_id: &str,
) -> Result<InspectorSessionView> {
    let ws = journal.working_set();
    let meta = ws.get(SESSION_META_KEY).unwrap_or(&Value::Null);
    let summary = journal.compute_summary();
    let tl = checked_timeline(ws)?;
    let branch = tl
        .current
        .as_ref()
        .map(|c| json!({"branchId": c.branch_id, "head": c.head}))
        .unwrap_or(Value::Null);
    let conversations = project_conversations_summary(journal);
    let pending_interaction_count = load_interactions(ws, None, Some("pending")).len();
    let schema_version = meta["schemaVersion"]
        .as_u64()
        .unwrap_or(SESSION_SCHEMA_VERSION);

    Ok(InspectorSessionView {
        session_id: session_id.to_owned(),
        schema_version,
        root_profile_id: Some(summary.root_profile_id).filter(|v| !v.is_empty()),
        foreground_conversation_id: if summary.foreground_conversation_id.is_empty() {
            "main".to_owned()
        } else {
            summary.foreground_conversation_id
        },
        created_at: Some(summary.created_at).filter(|v| !v.is_empty()),
        updated_at: Some(summary.updated_at).filter(|v| !v.is_empty()),
        commit_seq: journal.seq(),
        branch,
        metadata: summary.metadata,
        conversations,
        pending_interaction_count,
    })
}

#[cfg(test)]
mod model_retryable_parity_tests {
    use super::model_retryable;
    use crate::llm::transport_diagnostics::{RETRYABLE_MODEL_CODES, is_retryable_model_code};

    #[test]
    fn fifteen_code_table_matches_protocol_and_retry_set_parity() {
        const RETRYABLE: [&str; 4] = [
            "transport",
            "rate-limit",
            "incomplete-stream",
            "stream-idle-timeout",
        ];
        const NON_RETRYABLE: [&str; 11] = [
            "context-overflow",
            "context-budget",
            "model-auth",
            "invalid-request",
            "invalid-stream",
            "invalid-usage",
            "unsupported-finish-reason",
            "protocol-closed",
            "model-error",
            "model-output-too-large",
            "model-stream-too-large",
        ];
        assert_eq!(RETRYABLE, RETRYABLE_MODEL_CODES);
        for code in RETRYABLE {
            assert_eq!(model_retryable(code), Some(true), "retryable={code}");
            assert!(is_retryable_model_code(code), "retryable={code}");
        }
        for code in NON_RETRYABLE {
            assert_eq!(model_retryable(code), Some(false), "non-retryable={code}");
            assert!(!is_retryable_model_code(code), "non-retryable={code}");
        }
        for non_model in [
            "turn-step-limit",
            "turn-model-limit",
            "turn-tool-limit",
            "turn-duration-exceeded",
            "interrupted-by-crash",
            "cancelled",
            "session-closed",
            "storage-failed",
            "corrupt-session",
            "invalid-profile",
            "invalid-proxy",
        ] {
            assert_eq!(model_retryable(non_model), None, "non-model={non_model}");
            assert!(!is_retryable_model_code(non_model), "non-model={non_model}");
        }

        // Live protocol-vs-table parity: assert `model_retryable(&err.code) == Some(err.retryable)`
        // directly against the real protocol/attempt classifiers (zero duplicated hardcoded table!).
        use std::sync::Arc;
        use std::time::Instant;

        use async_trait::async_trait;
        use serde_json::{Map, Value, json};

        use crate::errors::{Error, Result};
        use crate::llm::attempt::{run_model_attempt, test_stream_idle_timeout_error};
        use crate::llm::chat_completions::{
            test_add_semantic, test_error_object, test_incomplete_stream_error, test_non_sse_error,
            test_response_error, test_stream_error, test_token_classes, test_transport_error,
        };
        use crate::llm::{ModelStream, Protocol};

        let assert_err_parity = |label: &str, err: Error| {
            assert!(err.is_model_error, "{label}: expected model error");
            assert_eq!(
                model_retryable(&err.code),
                Some(err.retryable),
                "protocol-vs-table mismatch on {label} (code={}, retryable={})",
                err.code,
                err.retryable
            );
        };

        let started = Instant::now();

        // 1. Every row in `chat_completions::TOKEN_CLASSES` via BOTH `stream_error` AND `error_object`
        for &(tokens, table_code, table_retryable) in test_token_classes() {
            assert_eq!(
                model_retryable(table_code),
                Some(table_retryable),
                "TOKEN_CLASSES mismatch for {table_code}"
            );
            for &tok in tokens {
                let mut m = Map::new();
                m.insert("code".into(), json!(tok));
                assert_err_parity(
                    &format!("error_object(code={tok})"),
                    test_error_object(200, &m, started, 32),
                );
                assert_err_parity(
                    &format!("stream_error(code={tok})"),
                    test_stream_error(&json!({"code": tok}), started, 32),
                );
                let mut m_type = Map::new();
                m_type.insert("type".into(), json!(tok));
                assert_err_parity(
                    &format!("error_object(type={tok})"),
                    test_error_object(200, &m_type, started, 32),
                );
                assert_err_parity(
                    &format!("stream_error(type={tok})"),
                    test_stream_error(&json!({"type": tok}), started, 32),
                );
            }
        }

        // 2. HTTP status classifier (`response_error`) across key non-2xx statuses (including 407 & context override)
        for status in [400u16, 401, 403, 407, 429, 500, 502, 503] {
            assert_err_parity(
                &format!("response_error({status}, None)"),
                test_response_error(status, None),
            );
            assert_err_parity(
                &format!("response_error({status}, context_length_exceeded)"),
                test_response_error(status, Some("context_length_exceeded")),
            );
        }

        // 3. Embedded status paths in `stream_error` & `error_object` + unknown token / non-object / non-SSE
        for embedded in [401u16, 403, 429, 500, 502, 503] {
            let mut m = Map::new();
            m.insert("code".into(), json!(embedded));
            assert_err_parity(
                &format!("error_object(embedded={embedded})"),
                test_error_object(200, &m, started, 64),
            );
            assert_err_parity(
                &format!("stream_error(embedded={embedded})"),
                test_stream_error(&json!({"code": embedded}), started, 64),
            );
        }
        assert_err_parity(
            "stream_error(non-object)",
            test_stream_error(&json!("oops"), started, 16),
        );
        assert_err_parity(
            "stream_error(unknown-token)",
            test_stream_error(&json!({"type": "mystery_token"}), started, 16),
        );
        assert_err_parity(
            "non_sse_error(200 plain)",
            test_non_sse_error(200, b"<html>bad gateway</html>", false, started, 24),
        );
        assert_err_parity(
            "transport_error(send-exception)",
            test_transport_error("send-exception", started, None, None),
        );
        assert_err_parity(
            "incomplete_stream_error",
            test_incomplete_stream_error(started, Some(10)),
        );
        assert_err_parity(
            "add_semantic(overflow)",
            test_add_semantic(10, "overflow", 12).unwrap_err(),
        );

        // 4. Live L2 `attempt.rs` error paths: `stream-idle-timeout`, empty-stream `incomplete-stream`,
        //    non-object `invalid-stream`, and `unsupported-finish-reason` / `invalid-usage`
        assert_err_parity(
            "attempt::stream_idle_timeout_error",
            test_stream_idle_timeout_error(50, started),
        );

        struct MockAttemptProto(Vec<Result<Value>>);
        #[async_trait]
        impl Protocol for MockAttemptProto {
            async fn stream(&self, _request: Value) -> Result<ModelStream> {
                let items = self.0.clone();
                Ok(Box::pin(futures_util::stream::iter(items)))
            }
        }
        struct PendingAttemptProto;
        #[async_trait]
        impl Protocol for PendingAttemptProto {
            async fn stream(&self, _request: Value) -> Result<ModelStream> {
                Ok(Box::pin(futures_util::stream::pending::<Result<Value>>()))
            }
        }

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let prov = json!({"id": "p", "type": "chat-completions"});
            let entry = json!({"id": "m"});
            let payload = json!({"model": "m"});

            // Empty stream -> `incomplete-stream`
            let empty_p: Arc<dyn Protocol> = Arc::new(MockAttemptProto(vec![]));
            let err_empty = run_model_attempt(
                Some(&empty_p),
                &prov,
                &entry,
                &payload,
                "sk",
                None,
                None,
            )
            .await
            .unwrap_err();
            assert_eq!(err_empty.code, "incomplete-stream");
            assert_err_parity("attempt::empty-stream", err_empty);

            // Non-object event -> `invalid-stream`
            let bad_ev_p: Arc<dyn Protocol> = Arc::new(MockAttemptProto(vec![Ok(json!(123))]));
            let err_bad_ev = run_model_attempt(
                Some(&bad_ev_p),
                &prov,
                &entry,
                &payload,
                "sk",
                None,
                None,
            )
            .await
            .unwrap_err();
            assert_eq!(err_bad_ev.code, "invalid-stream");
            assert_err_parity("attempt::non-object-event", err_bad_ev);

            // Stalled stream -> `stream-idle-timeout`
            let stall_p: Arc<dyn Protocol> = Arc::new(PendingAttemptProto);
            let err_idle = run_model_attempt(
                Some(&stall_p),
                &prov,
                &entry,
                &payload,
                "sk",
                Some(15),
                None,
            )
            .await
            .unwrap_err();
            assert_eq!(err_idle.code, "stream-idle-timeout");
            assert_err_parity("attempt::stalled-stream", err_idle);
        });
    }
}
