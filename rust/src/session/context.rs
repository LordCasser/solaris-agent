//! Original request numeric metadata with current basic read authorization.

use super::Session;
use crate::core::surface::context_budget_view;
use crate::errors::{Error, Result};
use serde_json::Value;

impl Session {
    /// Read the numeric budget frozen with one original logical request.
    ///
    /// Empty opaque references return `invalid-context-scope` (400) before read
    /// authorization. All other references first require current basic read;
    /// an absent request then returns `request-not-found` (404). Corrupt original
    /// ownership or known budget values return `corrupt-session` (503).
    ///
    /// Captures all physical branches/rounds before the first callback. Current
    /// basic read is checked again before delivery; callbacks run outside the
    /// state lock. Reads do not inspect payloads/attempts/artifacts, consult the
    /// current catalog, invoke business/model/credential code or write Journal.
    pub fn context(&self, request_ref: &str) -> Result<Value> {
        if request_ref.is_empty() {
            return Err(Error::new("invalid-context-scope", 400));
        }
        let (records, seq, owner) = {
            let state = self.lock();
            if self.closing() || state.journal.closed() {
                return Err(Error::new("session-closed", 503));
            }
            let records = state.journal.records().clone();
            let owner = records
                .get("session")
                .ok_or_else(|| Error::new("corrupt-session", 503))?["owner"]
                .clone();
            (records, state.journal.seq(), owner)
        };
        self.authorize_metadata_read(&owner)?;
        let value = context_budget_view(&records, seq, request_ref)?;
        self.authorize_metadata_read(&owner)?;
        Ok(value)
    }
}
