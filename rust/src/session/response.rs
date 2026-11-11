//! Fixed original result delivery with current original model and material reads.

use serde_json::Value;

use super::Session;
use super::fact_read::MaterialRead;
use super::facts::corrupt;
use super::request_material::request_material;
use crate::core::surface::response_view;
use crate::errors::{Error, Result};
use crate::records::timeline;

impl Session {
    /// Read the complete response adopted by one original frozen request.
    ///
    /// Captures every physical branch before any host callback. Current basic
    /// read, the saved full model key and the original material producers are
    /// checked outside the state lock, then checked again before delivery.
    /// No current catalog, execution callback, clock or Journal write is used.
    ///
    /// Empty references and absent/null results return `response-not-found`
    /// (404). Known corruption is `corrupt-session` (503); missing necessary
    /// history sources and unknown authorization are `authorization-unavailable`
    /// (503). Read denial is `forbidden` (403), and close prevents delivery.
    pub fn response(&self, request_ref: &str) -> Result<Value> {
        if request_ref.is_empty() {
            return Err(Error::new("response-not-found", 404));
        }
        let (physical, order, seq, owner) = {
            let state = self.lock();
            if self.closing() || state.journal.closed() {
                return Err(Error::new("session-closed", 503));
            }
            let physical = state.journal.records().clone();
            let owner = physical.get("session").ok_or_else(corrupt)?["owner"].clone();
            (
                physical,
                state.journal.order().to_vec(),
                state.journal.seq(),
                owner,
            )
        };
        // Even timeline errors remain behind basic read and selected result
        // validation. Its index must never be rebuilt after a reentrant callback.
        let index = timeline::checked_timeline(&physical);
        self.authorize_metadata_read(&owner)?;
        let response = response_view(&physical, seq, request_ref)?;
        if let Some(request) = physical.get(&format!("request:{request_ref}")) {
            crate::core::model::skill_text::authorize_saved_skills(self, request)?;
        }
        let model = response["model"].as_str().ok_or_else(corrupt)?;
        let mut material = MaterialRead::new(self, &owner, &physical);
        material.authorize_model(model)?;
        let selected =
            request_material(self, &physical, &order, seq, request_ref, &index, &material)?;
        if let Some((view, items)) = &selected {
            material.authorize(view, items)?;
        }
        self.authorize_metadata_read(&owner)?;
        material.authorize_model(model)?;
        if let Some((view, items)) = &selected {
            material.authorize(view, items)?;
        }
        self.check_metadata_reader(&owner)?;
        Ok(response)
    }
}
