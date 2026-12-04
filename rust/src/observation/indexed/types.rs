//! Strongly-typed DTOs and constants for indexed read projections (`MessagesPage`,
//! `ToolFactsOptions`, `MessageSummaryPage`, `InspectorSessionView`, `SessionSummary`,
//! `BranchSummary`, `ArtifactSource`, `ArtifactSlice`).

use serde_json::{Value, json};

use crate::records::conversation::SESSION_SCHEMA_VERSION;
use crate::records::summary::DEFAULT_PREVIEW_CHARS;
use crate::storage::journal_index::ManifestSummary;
use crate::util::base64::encode as base64_encode;

pub(super) const MAX_SAFE_INTEGER: u64 = (1u64 << 53) - 1;
pub(super) const MAX_MESSAGES_PAGE_LIMIT: usize = 500;
pub(super) const MAX_TOOL_FACTS_BY_REFS: usize = 256;
pub(super) const MAX_SUMMARIES_LIMIT: usize = 1000;
pub(super) const DEFAULT_MESSAGES_PAGE_LIMIT: usize = 50;
pub(super) const DEFAULT_SUMMARIES_LIMIT: usize = 200;
pub const DEFAULT_READ_ARTIFACT_BYTES: usize = 1_048_576;
pub const MAX_READ_ARTIFACT_BYTES: usize = 20_971_520;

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
