//! Public bounded facts: fixed original Journal path, current reads, and opaque cursors.

use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

use super::fact_read::MaterialRead;
use super::history::{HistorySnapshot, decode_cursor_value, encode_cursor_value};
use super::{MessageQuery, Session, SessionKind, SessionState};
use crate::core::surface::{FactScope, FactsRuntime, tool_facts};
use crate::errors::{Error, Result};
use crate::records::{checkpoint, timeline};

/// Original input and exactly one real conversation or program investigation.
///
/// `limit` defaults to 50 (1..=100); `max_bytes` defaults to 65536
/// (256..=65536), including the complete JSON page and its actual cursor.
#[derive(Default, Debug, Clone, Copy)]
pub struct ToolFactsQuery<'a> {
    pub request_id: &'a str,
    pub conversation_id: Option<&'a str>,
    pub investigation_ref: Option<&'a str>,
    pub until_commit: Option<u64>,
    pub cursor: Option<&'a str>,
    pub limit: Option<u64>,
    pub max_bytes: Option<u64>,
}

pub(super) struct FactView {
    pub(super) snapshot: HistorySnapshot,
    pub(super) request_id: String,
}

impl Session {
    /// Read a bounded page from the input's original branch and frozen scope.
    ///
    /// Each delivery checks current basic read and the page's actual material
    /// producers using saved sources and original prepared arguments. Callbacks
    /// and artifact reads run outside the state lock. This operation never
    /// executes tools, resolves credentials, samples a model or writes Journal.
    /// Generation returns `unsupported-capability` after the basic read check.
    /// Invalid scope/range/cursor is 400; inaccessible scope is
    /// `investigation-forbidden` (403); missing saved sources are
    /// `authorization-unavailable` (503), and malformed facts are
    /// `corrupt-session` (503). Closed handles never deliver buffered data.
    pub fn tool_facts(&self, query: ToolFactsQuery<'_>) -> Result<Value> {
        let (owner, physical, runtime, located) = {
            let state = self.lock();
            if self.closing() || state.journal.closed() {
                return Err(Error::new("session-closed", 503));
            }
            let physical = state.journal.records().clone();
            let owner = physical.get("session").ok_or_else(corrupt)?["owner"].clone();
            let runtime = FactsRuntime {
                active_tool_calls: state.active_tool_calls.clone(),
            };
            // Preserve even a failed location until the basic read is checked.
            let located = locate(self, &state, query);
            (owner, physical, runtime, located)
        };
        self.authorize_metadata_read(&owner)?;
        let (view, position) = located?;
        let scope = FactScope {
            request_id: &view.request_id,
            conversation_id: query.conversation_id,
            investigation_ref: query.investigation_ref,
        };
        let mut count = query.limit.unwrap_or(50) as usize;
        let budget = query.max_bytes.unwrap_or(65536) as usize;
        let mut force_refs = false;
        let page = loop {
            let mut page = tool_facts(
                &view.snapshot.records,
                &view.snapshot.order,
                view.snapshot.until_commit,
                &scope,
                &runtime,
                position,
                count,
                force_refs,
            )
            .map_err(|error| {
                if position > 0 && error.code == "invalid-fact-range" {
                    invalid_cursor()
                } else {
                    error
                }
            })?;
            let items = page["items"].as_array().ok_or_else(corrupt)?;
            if position > 0 && items.is_empty() {
                return Err(invalid_cursor());
            }
            page["nextCursor"] = match page["nextCursor"].as_u64() {
                Some(next) => json!(encode(self, query, &view.snapshot, next)),
                None => Value::Null,
            };
            if serde_json::to_vec(&page).map_err(|_| corrupt())?.len() <= budget {
                break page;
            }
            if !force_refs {
                force_refs = true;
                continue;
            }
            let len = page["items"].as_array().ok_or_else(corrupt)?.len();
            if len <= 1 {
                return Err(Error::new("fact-page-too-small", 400));
            }
            count = len - 1;
        };
        let mut material = MaterialRead::new(self, &owner, &physical);
        material.authorize(
            &view.snapshot,
            page["items"].as_array().ok_or_else(corrupt)?,
        )?;
        self.authorize_metadata_read(&owner)?;
        // Values/dependencies may be cached within this read, permissions never are.
        material.authorize(
            &view.snapshot,
            page["items"].as_array().ok_or_else(corrupt)?,
        )?;
        self.check_metadata_reader(&owner)?;
        Ok(page)
    }
}

pub(super) fn locate(
    session: &Session,
    state: &SessionState,
    query: ToolFactsQuery<'_>,
) -> Result<(FactView, usize)> {
    if state.kind == SessionKind::Generation {
        return Err(Error::new("unsupported-capability", 400));
    }
    if query.request_id.is_empty()
        || query.conversation_id == Some("")
        || query.investigation_ref == Some("")
        || query.conversation_id.is_some() == query.investigation_ref.is_some()
        || (state.kind == SessionKind::Interactive) != query.conversation_id.is_some()
    {
        return Err(Error::new("invalid-fact-scope", 400));
    }
    if !(1..=100).contains(&query.limit.unwrap_or(50))
        || !(256..=65536).contains(&query.max_bytes.unwrap_or(65536))
    {
        return Err(Error::new("invalid-fact-range", 400));
    }
    let captured = state.journal.seq();
    if query
        .until_commit
        .is_some_and(|upper| upper == 0 || upper > captured)
    {
        return Err(invalid_commit());
    }
    let token = query
        .cursor
        .map(|token| decode(session, query, token))
        .transpose()?;
    let mut view = original_view(state, query)?;
    if query
        .until_commit
        .is_some_and(|upper| upper > view.snapshot.until_commit)
    {
        return Err(invalid_commit());
    }
    let position = if let Some(token) = token {
        if query.until_commit.is_some_and(|upper| upper != token.upper)
            || token.branch != view.snapshot.branch_id
            || token.upper > view.snapshot.until_commit
        {
            return Err(invalid_cursor());
        }
        view.snapshot = capture_path(state, token.branch.as_deref(), None, token.upper)
            .map_err(|_| invalid_cursor())?;
        if view.snapshot.head != token.head {
            return Err(invalid_cursor());
        }
        token.position
    } else {
        if let Some(upper) = query.until_commit {
            view.snapshot = capture_path(state, view.snapshot.branch_id.as_deref(), None, upper)?;
        }
        0
    };
    Ok((view, position))
}

pub(super) fn original_view(state: &SessionState, query: ToolFactsQuery<'_>) -> Result<FactView> {
    let records = state.journal.records();
    let mut request = query.request_id.to_owned();
    let input = records
        .get(&format!("input:{request}"))
        .ok_or_else(forbidden)?;
    let branch = input_branch(state, input)?;
    let mut snapshot = HistorySnapshot::capture(
        state,
        &MessageQuery {
            branch_id: branch,
            ..Default::default()
        },
    )
    .map_err(location_error)?;
    let mut seen = BTreeSet::new();
    loop {
        if !seen.insert(request.clone()) {
            return Err(corrupt());
        }
        let input = snapshot
            .records
            .get(&format!("input:{request}"))
            .ok_or_else(forbidden)?;
        if input["requestId"] != request {
            return Err(corrupt());
        }
        let direct = query.investigation_ref.is_none_or(|reference| {
            snapshot
                .records
                .get(reference)
                .and_then(|root| root["turnId"].as_str())
                .and_then(|turn| snapshot.records.get(&format!("turn:{turn}")))
                .is_some_and(|turn| turn["requestId"] == request)
        });
        if direct || input.get("continuation").is_none() {
            return Ok(FactView {
                snapshot,
                request_id: request,
            });
        }
        // Only capture versioned paths here; full scope interpretation and
        // projection run after releasing the lock and checking basic read.
        let continuation = &input["continuation"];
        let source = text(continuation, "requestId")?.to_owned();
        let head = text(continuation, "head")?;
        let index = timeline::checked_timeline(records)?;
        let upper = index.nodes.get(head).ok_or_else(corrupt)?.seq;
        let prefix = capture_path(state, snapshot.branch_id.as_deref(), Some(head), upper)?;
        let workflow = checkpoint::checked(prefix.records.get("workflow").ok_or_else(corrupt)?)?;
        let reference = query.investigation_ref.ok_or_else(forbidden)?;
        if !workflow["investigations"]
            .as_object()
            .ok_or_else(corrupt)?
            .values()
            .any(|entry| entry["conversationKey"] == reference && entry["status"] == "completed")
        {
            return Err(forbidden());
        }
        let root = prefix.records.get(reference).ok_or_else(forbidden)?;
        let root_turn = prefix
            .records
            .get(&format!("turn:{}", text(root, "turnId")?))
            .ok_or_else(corrupt)?;
        if root_turn["status"] != "completed" {
            return Err(forbidden());
        }
        let source_input = prefix
            .records
            .get(&format!("input:{source}"))
            .ok_or_else(corrupt)?;
        let source_branch = input_branch(state, source_input)?;
        // Reconstruct the source's original branch at this inherited node, not
        // the new branch's creation sequence (which is later than the facts).
        snapshot = capture_path(state, source_branch.as_deref(), Some(head), upper)?;
        request = source;
    }
}

fn input_branch(state: &SessionState, input: &Value) -> Result<Option<String>> {
    if state.kind == SessionKind::Loop {
        return Ok(None);
    }
    match input.get("branchId") {
        Some(Value::String(branch)) if !branch.is_empty() => Ok(Some(branch.clone())),
        None if timeline::checked_timeline(state.journal.records())?
            .current
            .is_none() =>
        {
            Ok(None)
        }
        _ => Err(corrupt()),
    }
}

/// A pure path selection plus the Journal's immutable in-memory version lookup.
/// Unlike public History capture this permits an inherited head before branch birth.
pub(super) fn capture_path(
    state: &SessionState,
    branch: Option<&str>,
    head: Option<&str>,
    upper: u64,
) -> Result<HistorySnapshot> {
    if upper == 0 || upper > state.journal.seq() {
        return Err(invalid_commit());
    }
    let index = timeline::checked_timeline(state.journal.records())?;
    let mut range = timeline::visible(&index, branch, head)?.ok_or_else(forbidden)?;
    if head.is_none()
        && let Some(last) = range
            .nodes
            .iter()
            .rev()
            .find(|id| index.nodes[*id].seq <= upper)
    {
        range = timeline::visible(&index, branch, Some(last))?.ok_or_else(forbidden)?;
    }
    if range.until_seq.is_some_and(|seq| seq > upper) {
        return Err(invalid_commit());
    }
    let seqs = super::history::history_seqs(&state.journal, &index, &range, upper)?;
    let records = state.journal.snapshot(seqs.as_ref(), Some(upper));
    let order = state
        .journal
        .order()
        .iter()
        .filter(|id| records.contains_key(*id))
        .cloned()
        .collect();
    Ok(HistorySnapshot {
        records,
        order,
        branch_id: range.branch_id,
        head: range.head,
        until_commit: upper,
    })
}

struct Cursor {
    branch: Option<String>,
    head: Option<String>,
    upper: u64,
    position: usize,
}
fn binding(
    session: &Session,
    query: ToolFactsQuery<'_>,
    view: &HistorySnapshot,
    next: u64,
) -> Value {
    json!({"kind":"tool-facts", "channel":session.channel().name(), "sessionId":session.session_id(),
        "requestId":query.request_id, "conversationId":query.conversation_id,
        "investigationRef":query.investigation_ref, "branchId":view.branch_id,
        "head":view.head, "untilCommit":view.until_commit, "nextPosition":next})
}
fn encode(
    session: &Session,
    query: ToolFactsQuery<'_>,
    view: &HistorySnapshot,
    next: u64,
) -> String {
    encode_cursor_value(&binding(session, query, view, next))
}
fn decode(session: &Session, query: ToolFactsQuery<'_>, token: &str) -> Result<Cursor> {
    let value = decode_cursor_value(token).ok_or_else(invalid_cursor)?;
    if encode_cursor_value(&value) != token {
        return Err(invalid_cursor());
    }
    let optional = |key: &str| match &value[key] {
        Value::Null => Ok(None),
        Value::String(text) if !text.is_empty() => Ok(Some(text.clone())),
        _ => Err(invalid_cursor()),
    };
    let branch = optional("branchId")?;
    let head = optional("head")?;
    let upper = value["untilCommit"]
        .as_u64()
        .filter(|upper| *upper > 0)
        .ok_or_else(invalid_cursor)?;
    let next = value["nextPosition"]
        .as_u64()
        .filter(|next| *next > 0)
        .ok_or_else(invalid_cursor)?;
    let view = HistorySnapshot {
        records: BTreeMap::new(),
        order: Vec::new(),
        branch_id: branch.clone(),
        head: head.clone(),
        until_commit: upper,
    };
    if branch.is_some() != head.is_some() || value != binding(session, query, &view, next) {
        return Err(invalid_cursor());
    }
    Ok(Cursor {
        branch,
        head,
        upper,
        position: usize::try_from(next).map_err(|_| invalid_cursor())?,
    })
}
fn location_error(error: Error) -> Error {
    if error.status == 400 {
        forbidden()
    } else {
        error
    }
}
pub(super) fn text<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .filter(|text| !text.is_empty())
        .ok_or_else(corrupt)
}
pub(super) fn corrupt() -> Error {
    Error::new("corrupt-session", 503)
}
fn forbidden() -> Error {
    Error::new("investigation-forbidden", 403)
}
fn invalid_commit() -> Error {
    Error::new("invalid-commit", 400)
}
fn invalid_cursor() -> Error {
    Error::new("invalid-cursor", 400)
}
