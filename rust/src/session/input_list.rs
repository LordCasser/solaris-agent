//! Fixed physical input admission pages and current whole-page qualification.

use serde_json::{Value, json};

use super::facts::corrupt;
use super::history::{decode_cursor_value, encode_cursor_value};
use super::inputs::{self, PreparedInput};
use super::{Session, SessionState};
use crate::errors::{Error, Result};

/// Fixed input pagination. `limit` defaults to 50 (1..=200). Cursor is an
/// opaque binding to the original physical upper bound and next input position.
#[derive(Default, Debug, Clone, Copy)]
pub struct InputQuery<'a> {
    pub cursor: Option<&'a str>,
    pub limit: Option<u64>,
}

struct Page {
    upper: u64,
    next: Option<usize>,
    prepared: Vec<PreparedInput>,
}

impl Session {
    /// List every branch's inputs and each loop round in first-admission order.
    ///
    /// The whole selected page is prepared under one short state lock before
    /// current basic read, including original history/checkpoint/material scope.
    /// Callbacks and artifact IO run outside that lock; any item rejection
    /// rejects the whole delivery. Grants are rechecked before delivery.
    ///
    /// Invalid limits return `invalid-input` (400); malformed, cross-identity,
    /// future or out-of-range cursors return `invalid-cursor` (400). Basic read
    /// rejection precedes preparation errors. Reads never execute or write work.
    pub fn list_inputs(&self, query: InputQuery<'_>) -> Result<Value> {
        let (owner, physical, page) = {
            let state = self.lock();
            if self.closing() || state.journal.closed() {
                return Err(Error::new("session-closed", 503));
            }
            let physical = state.journal.records().clone();
            let owner = physical.get("session").ok_or_else(corrupt)?["owner"].clone();
            let page = prepare_page(self, &state, query, &owner);
            (owner, physical, page)
        };
        self.authorize_metadata_read(&owner)?;
        let page = page?;
        inputs::qualify_delivery(self, &owner, &physical, &page.prepared)?;
        let items = page
            .prepared
            .into_iter()
            .map(|input| input.value.ok_or_else(corrupt))
            .collect::<Result<Vec<_>>>()?;
        let cursor = page
            .next
            .map(|next| encode_cursor_value(&binding(self, page.upper, next)));
        Ok(json!({"untilCommit":page.upper, "items":items, "nextCursor":cursor}))
    }
}

fn prepare_page(
    session: &Session,
    state: &SessionState,
    query: InputQuery<'_>,
    owner: &Value,
) -> Result<Page> {
    let limit = query.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(Error::new("invalid-input", 400));
    }
    let (upper, start) = match query.cursor {
        Some(token) => decode(session, token, state.journal.seq())?,
        None => (state.journal.seq(), 0),
    };
    let full = state.journal.snapshot(None, Some(upper));
    // Journal order preserves first insertion including changes within one batch;
    // keys in later commits cannot enter this token's frozen collection.
    let ids: Vec<_> = state
        .journal
        .order()
        .iter()
        .filter(|key| key.starts_with("input:") && full.contains_key(*key))
        .collect();
    if query.cursor.is_some() && start >= ids.len() {
        return Err(invalid_cursor());
    }
    let end = start.saturating_add(limit as usize).min(ids.len());
    let runtime = inputs::driving_runtime(state);
    let prepared = ids[start..end]
        .iter()
        .map(|key| {
            let request_id = key.strip_prefix("input:").ok_or_else(corrupt)?;
            inputs::prepare(session, state, &full, upper, request_id, &runtime, owner)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Page {
        upper,
        next: (end < ids.len()).then_some(end),
        prepared,
    })
}

fn binding(session: &Session, upper: u64, next: usize) -> Value {
    json!({"kind":"inputs", "channel":session.channel().name(), "sessionId":session.session_id(),
        "untilCommit":upper, "nextPosition":next})
}
fn decode(session: &Session, token: &str, captured: u64) -> Result<(u64, usize)> {
    let value = decode_cursor_value(token).ok_or_else(invalid_cursor)?;
    let upper = value["untilCommit"]
        .as_u64()
        .filter(|upper| *upper > 0 && *upper <= captured)
        .ok_or_else(invalid_cursor)?;
    let next = value["nextPosition"]
        .as_u64()
        .filter(|next| *next > 0)
        .ok_or_else(invalid_cursor)?;
    let next = usize::try_from(next).map_err(|_| invalid_cursor())?;
    if encode_cursor_value(&value) != token || value != binding(session, upper, next) {
        return Err(invalid_cursor());
    }
    Ok((upper, next))
}
fn invalid_cursor() -> Error {
    Error::new("invalid-cursor", 400)
}
