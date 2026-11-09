//! Original JSON value bytes, authorized at one fixed input/path boundary.

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::fact_read::MaterialRead;
use super::facts::{self, FactView, ToolFactsQuery, corrupt};
use super::{Session, SessionKind, SessionState};
use crate::core::surface::{FactScope, FactsRuntime, tool_facts};
use crate::errors::{Error, Result};

/// Read one original prepared argument or evidence value as UTF-8 JSON bytes.
///
/// Exactly one conversation/investigation scope is required. `field` accepts
/// `arguments` or `evidence`; `offset` defaults to zero and `max_bytes` defaults
/// to 65536 (valid range 1..=65536). The budget applies to `text` bytes only.
#[derive(Default, Debug, Clone, Copy)]
pub struct ToolValueQuery<'a> {
    pub request_id: &'a str,
    pub call_ref: &'a str,
    pub field: &'a str,
    pub conversation_id: Option<&'a str>,
    pub investigation_ref: Option<&'a str>,
    pub until_commit: Option<u64>,
    pub offset: Option<u64>,
    pub max_bytes: Option<u64>,
}

impl Session {
    /// Read a chunk of a committed tool value without executing or recovering work.
    ///
    /// The original input branch/continuation prefix and producer are fixed
    /// before current authorization. Reads use saved sources and prepared
    /// arguments, including system-tool material dependencies, outside the lock.
    /// Artifact chunks preserve the exact validated file bytes; all chunks carry
    /// the complete value's byte length and SHA-256. EOF permits empty text.
    ///
    /// Invalid scope, field/range or commit returns 400; an inaccessible call
    /// returns `investigation-forbidden` (403), a missing saved field returns
    /// `tool-value-not-found` (404), and invalid committed values return
    /// `corrupt-session` (503). Basic read denial precedes location errors.
    pub fn read_tool_value(&self, query: ToolValueQuery<'_>) -> Result<Value> {
        let (owner, physical, located) = {
            let state = self.lock();
            if self.closing() || state.journal.closed() {
                return Err(Error::new("session-closed", 503));
            }
            let physical = state.journal.records().clone();
            let owner = physical.get("session").ok_or_else(corrupt)?["owner"].clone();
            let located = locate(self, &state, query);
            (owner, physical, located)
        };
        self.authorize_metadata_read(&owner)?;
        let view = located?;
        let item = selected_call(&view, query)?;
        let call = view
            .snapshot
            .records
            .get(&format!("call:{}", query.call_ref))
            .ok_or_else(forbidden)?;
        let key = if query.field == "arguments" {
            "prepared"
        } else {
            "evidence"
        };
        if call.get(key).is_none_or(Value::is_null) {
            return Err(Error::new("tool-value-not-found", 404));
        }
        let mut material = MaterialRead::for_value(self, &owner, &physical);
        material.authorize(&view.snapshot, std::slice::from_ref(&item))?;
        let bytes = material.value_bytes(call, query.field)?;
        let page = chunk(
            &bytes,
            query.offset.unwrap_or(0),
            query.max_bytes.unwrap_or(65536),
        )?;
        self.authorize_metadata_read(&owner)?;
        material.authorize(&view.snapshot, std::slice::from_ref(&item))?;
        self.check_metadata_reader(&owner)?;
        Ok(page)
    }
}

fn locate(session: &Session, state: &SessionState, query: ToolValueQuery<'_>) -> Result<FactView> {
    if state.kind == SessionKind::Generation {
        return Err(Error::new("unsupported-capability", 400));
    }
    if query.call_ref.is_empty() {
        return Err(Error::new("invalid-fact-scope", 400));
    }
    if !matches!(query.field, "arguments" | "evidence")
        || !(1..=65536).contains(&query.max_bytes.unwrap_or(65536))
    {
        return Err(invalid_range());
    }
    let (view, _) = facts::locate(
        session,
        state,
        ToolFactsQuery {
            request_id: query.request_id,
            conversation_id: query.conversation_id,
            investigation_ref: query.investigation_ref,
            until_commit: query.until_commit,
            ..Default::default()
        },
    )?;
    Ok(view)
}

/// Reuse the accepted pure scope interpreter and pairing checks. This consumes
/// only the captured records; it never calls the public facts API or recaptures.
fn selected_call(view: &FactView, query: ToolValueQuery<'_>) -> Result<Value> {
    let scope = FactScope {
        request_id: &view.request_id,
        conversation_id: query.conversation_id,
        investigation_ref: query.investigation_ref,
    };
    let mut cursor = 0;
    loop {
        let page = tool_facts(
            &view.snapshot.records,
            &view.snapshot.order,
            view.snapshot.until_commit,
            &scope,
            &FactsRuntime::default(),
            cursor,
            100,
            true,
        )?;
        if let Some(item) = page["items"]
            .as_array()
            .ok_or_else(corrupt)?
            .iter()
            .find(|item| item["callRef"] == query.call_ref)
        {
            return Ok(item.clone());
        }
        let Some(next) = page["nextCursor"].as_u64() else {
            return Err(forbidden());
        };
        cursor = usize::try_from(next).map_err(|_| corrupt())?;
    }
}

fn chunk(bytes: &[u8], offset: u64, max_bytes: u64) -> Result<Value> {
    let text = std::str::from_utf8(bytes).map_err(|_| corrupt())?;
    let start = usize::try_from(offset).map_err(|_| invalid_range())?;
    if start > bytes.len() || !text.is_char_boundary(start) {
        return Err(invalid_range());
    }
    let budget = usize::try_from(max_bytes).map_err(|_| invalid_range())?;
    let mut end = start.saturating_add(budget).min(bytes.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    if end == start && start < bytes.len() {
        return Err(Error::new("fact-page-too-small", 400));
    }
    Ok(
        json!({"text": &text[start..end], "nextOffset": end, "done": end == bytes.len(),
        "bytes": bytes.len(), "sha256": format!("{:x}", Sha256::digest(bytes))}),
    )
}
fn invalid_range() -> Error {
    Error::new("invalid-fact-range", 400)
}
fn forbidden() -> Error {
    Error::new("investigation-forbidden", 403)
}
