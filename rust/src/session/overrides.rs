//! Session-level 3-layer tool overrides (`set_overrides`, `overrides`) and `list_tools`.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, load_compaction_view,
    session_meta_change, session_overrides_change,
};
use crate::runtime::host::commit_with_timeline;
use crate::runtime::tools::registry::{
    ConversationToolsSnapshot, compute_tools_changed_event, evaluate_conversation_tools,
    filter_session_tool_entries,
};
use crate::session::Session;
use crate::surface::{
    EffectiveSurface, OverrideScope, OverridesLayer, SessionOverridesPatch, SessionOverridesView,
    SessionToolEntry, ToolListFilter, check_not_reentrant, validate_overrides_patch,
};
use crate::util::canonical_json_bytes;
use crate::util::time::now;

/// Maximum compact UTF-8 JSON byte length of `session:meta.metadata` (16 KiB).
const MAX_SESSION_METADATA_BYTES: usize = 16_384;

/// Options for [`Session::update_metadata`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UpdateMetadataOptions {
    /// When `false` (default), preserves existing `session:meta.updatedAt` and short-circuits
    /// no-op patches with zero journal writes. When `true`, advances `session:meta.updatedAt`
    /// even when the metadata patch is empty or deletes only missing keys.
    pub touch_updated_at: bool,
}

impl UpdateMetadataOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_touch_updated_at(mut self, touch_updated_at: bool) -> Self {
        self.touch_updated_at = touch_updated_at;
        self
    }
}

impl Session {
    /// Read-only enumeration of mounted system tools and all 3-layer evaluated registered tools
    /// for `conversation_id` (defaults to current `foregroundConversationId`).
    pub fn list_tools(
        &self,
        conversation_id: Option<&str>,
        filter: Option<ToolListFilter>,
    ) -> Result<Vec<SessionToolEntry>> {
        self.with_state(|st| {
            let cid = conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st));
            let conv = st.get_conversation(&cid).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": cid}))
            })?;
            let snap = self.surface_snapshot();
            let pk = conv["profileKey"].as_str().unwrap_or_default();
            let profile = snap.profiles.get(pk).ok_or_else(|| {
                Error::new("profile-not-found", 404).with_details(json!({"profileId": pk}))
            })?;
            let eff_surface = EffectiveSurface::from_single(Arc::clone(&snap));
            let sess_ov = st.session_overrides();
            let has_comp = load_compaction_view(st.journal.working_set(), &cid).is_some();
            let has_bg = self.background_tasks().has_active_for_conversation(&cid);
            let eval = evaluate_conversation_tools(
                &eff_surface,
                profile,
                &conv,
                &sess_ov,
                &st.memory_overrides,
                &st.journal,
                has_comp,
                has_bg,
            );
            Ok(filter_session_tool_entries(eval.session_entries, filter.as_ref()))
        })
    }

    /// Read the current 3-layer override state (`session`, `memory`, merged `effective`, and `rev`).
    pub fn overrides(&self) -> Result<SessionOverridesView> {
        self.with_state(|st| {
            let sess_ov = st.session_overrides();
            let mem_ov = st.memory_overrides.clone();
            let effective = OverridesLayer::merge_with_higher(&sess_ov, &mem_ov);
            Ok(SessionOverridesView {
                rev: st.overrides_rev,
                session: sess_ov,
                memory: mem_ov,
                effective,
            })
        })
    }

    /// Apply a session-level 3-state override patch (`Disabled | Enabled | Inherit`) to either
    /// Layer 3 ephemeral process memory (`OverrideScope::Memory`, default) or Layer 2 branch-scoped
    /// Journal persistence (`OverrideScope::Session`). Emits per-conversation `tools_changed` events.
    pub async fn set_overrides(
        &self,
        patch: SessionOverridesPatch,
        scope: OverrideScope,
    ) -> Result<SessionOverridesView> {
        check_not_reentrant()?;
        validate_overrides_patch(&patch)?;
        let view = self.with_state(|st| -> Result<SessionOverridesView> {
            if scope == OverrideScope::Session {
                self.ensure_compatible_locked(st)?;
            }
            let snap = self.surface_snapshot();
            let eff_surface = EffectiveSurface::from_single(Arc::clone(&snap));
            let before_sess_ov = st.session_overrides();
            let before_mem_ov = st.memory_overrides.clone();

            let mut before_snaps: BTreeMap<String, ConversationToolsSnapshot> = BTreeMap::new();
            for (k, v) in st.journal.working_set() {
                if k.starts_with(CONVERSATION_PREFIX)
                    && v.is_object()
                    && v["lifecycle"].as_str() != Some("closed")
                    && let Some(cid) = v["conversationId"].as_str()
                    && let Some(pk) = v["profileKey"].as_str()
                    && let Some(prof) = snap.profiles.get(pk)
                {
                    let has_comp = load_compaction_view(st.journal.working_set(), cid).is_some();
                    let has_bg = self.background_tasks().has_active_for_conversation(cid);
                    let eval = evaluate_conversation_tools(
                        &eff_surface,
                        prof,
                        v,
                        &before_sess_ov,
                        &before_mem_ov,
                        &st.journal,
                        has_comp,
                        has_bg,
                    );
                    before_snaps.insert(
                        cid.to_owned(),
                        ConversationToolsSnapshot::from_assembled(&eval),
                    );
                }
            }

            let (after_sess_ov, after_mem_ov) = match scope {
                OverrideScope::Memory => {
                    st.memory_overrides.apply_patch(&patch);
                    (before_sess_ov, st.memory_overrides.clone())
                }
                OverrideScope::Session => {
                    let mut next_sess = before_sess_ov;
                    next_sess.apply_patch(&patch);
                    st.commit_changes(&[session_overrides_change(next_sess.to_json())])?;
                    (next_sess, before_mem_ov)
                }
            };
            st.overrides_rev += 1;

            let mut events = Vec::new();
            for (k, v) in st.journal.working_set() {
                if k.starts_with(CONVERSATION_PREFIX)
                    && v.is_object()
                    && v["lifecycle"].as_str() != Some("closed")
                    && let Some(cid) = v["conversationId"].as_str()
                    && let Some(pk) = v["profileKey"].as_str()
                    && let Some(prof) = snap.profiles.get(pk)
                {
                    let has_comp = load_compaction_view(st.journal.working_set(), cid).is_some();
                    let has_bg = self.background_tasks().has_active_for_conversation(cid);
                    let eval = evaluate_conversation_tools(
                        &eff_surface,
                        prof,
                        v,
                        &after_sess_ov,
                        &after_mem_ov,
                        &st.journal,
                        has_comp,
                        has_bg,
                    );
                    let after = ConversationToolsSnapshot::from_assembled(&eval);
                    if let Some(before) = before_snaps.get(cid)
                        && let Some(ev) = compute_tools_changed_event(
                            cid,
                            snap.generation,
                            st.overrides_rev,
                            before,
                            &after,
                        )
                    {
                        events.push(ev);
                    }
                }
            }
            if !events.is_empty() {
                st.event_sink.emit_many(events);
            }

            let effective = OverridesLayer::merge_with_higher(&after_sess_ov, &after_mem_ov);
            Ok(SessionOverridesView {
                rev: st.overrides_rev,
                session: after_sess_ov,
                memory: after_mem_ov,
                effective,
            })
        })?;
        self.notify_state_change();
        Ok(view)
    }


    pub async fn update_limits(&self, limits: Value) -> Result<Value> {
        let obj = limits
            .as_object()
            .ok_or_else(|| Error::new("invalid-limits", 400))?;
        let key_map: [(&str, &str); 8] = [
            ("maxSessionTokens", "max_session_tokens"),
            ("maxTurnSteps", "max_turn_steps"),
            ("maxTurnModelCalls", "max_turn_model_calls"),
            ("maxTurnToolCalls", "max_turn_tool_calls"),
            ("turnDurationMs", "turn_duration_ms"),
            ("maxQueuedInputs", "max_queued_inputs"),
            ("streamIdleTimeoutMs", "stream_idle_timeout_ms"),
            ("toolExecutionTimeoutMs", "tool_execution_timeout_ms"),
        ];
        // Reject unknown / non-scalar keys (including `modelRetry` / `model_retry`).
        for key in obj.keys() {
            let known = key_map
                .iter()
                .any(|(camel, snake)| key == camel || key == snake);
            if !known {
                return Err(Error::new("invalid-limits", 400).with_details(json!({"field": key})));
            }
        }
        let mut parsed: BTreeMap<String, Option<u64>> = BTreeMap::new();
        for (camel, snake) in key_map {
            let has_camel = obj.contains_key(camel);
            let has_snake = obj.contains_key(snake);
            if has_camel && has_snake {
                return Err(Error::new("invalid-limits", 400).with_details(json!({"field": camel})));
            }
            if let Some(val) = obj.get(camel).or_else(|| obj.get(snake)) {
                if val.is_null() && camel == "maxSessionTokens" {
                    parsed.insert(camel.to_owned(), None);
                } else {
                    let n = val
                        .as_u64()
                        .filter(|n| *n >= 1 && *n <= crate::records::summary::MAX_SAFE_INTEGER)
                        .ok_or_else(|| {
                            Error::new("invalid-limits", 400).with_details(json!({"field": camel}))
                        })?;
                    parsed.insert(camel.to_owned(), Some(n));
                }
            }
        }
        self.with_state(|st| {
            for (k, v) in &parsed {
                st.limit_overrides.insert(k.clone(), *v);
            }
            let mut meta = st
                .journal
                .working_set()
                .get(SESSION_META_KEY)
                .cloned()
                .unwrap_or_else(|| json!({}));
            let mut overrides = meta["limitOverrides"]
                .as_object()
                .cloned()
                .unwrap_or_default();
            for (k, v) in &parsed {
                match v {
                    Some(n) => {
                        overrides.insert(k.clone(), json!(n));
                    }
                    None => {
                        overrides.insert(k.clone(), Value::Null);
                    }
                }
            }
            meta["limitOverrides"] = Value::Object(overrides.clone());
            meta["updatedAt"] = json!(now());
            st.commit_changes(&[session_meta_change(meta)])?;
            Ok(Value::Object(overrides))
        })
    }

    /// Top-level merge-patch update of mutable session metadata (`session:meta.metadata`).
    ///
    /// - Allowed during active turns and `implementationIncompatible` drifted sessions.
    /// - Top-level `null` deletes a key; nested `null` values (e.g. `{"a": {"b": null}}`) are preserved.
    /// - Empty resulting object omits `session:meta.metadata` and returns `Ok(None)`.
    /// - Enforces `<= 16_384` compact UTF-8 JSON bytes (`400 invalid-input`).
    /// - Zero-write no-op when canonically unchanged and `!options.touch_updated_at` (except
    ///   normalizing legacy empty `{}` to omitted).
    /// - Commits via standard timeline path (`emit_safe_point = false`, zero `WatchStream` events)
    ///   and NEVER mutates any `conversation:<cid>.metadata`.
    pub async fn update_metadata(
        &self,
        patch: Value,
        options: UpdateMetadataOptions,
    ) -> Result<Option<Value>> {
        if self.core.is_closed_or_closing() {
            return Err(Error::new("session-closed", 503));
        }
        let patch_obj = patch
            .as_object()
            .ok_or_else(|| Error::new("invalid-input", 400).with_details(json!({"field": "metadata"})))?;

        self.with_state(|st| {
            let mut meta = st
                .journal
                .working_set()
                .get(SESSION_META_KEY)
                .filter(|v| v.is_object())
                .cloned()
                .unwrap_or_else(|| json!({}));

            let existing_raw = meta.get("metadata");
            let had_legacy_empty_obj = existing_raw
                .and_then(Value::as_object)
                .is_some_and(|o| o.is_empty());

            let mut merged = existing_raw
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            for (k, v) in patch_obj {
                if v.is_null() {
                    merged.remove(k);
                } else {
                    merged.insert(k.clone(), v.clone());
                }
            }

            let next_metadata: Option<Value> = if merged.is_empty() {
                None
            } else {
                let candidate = Value::Object(merged);
                if candidate.to_string().len() > MAX_SESSION_METADATA_BYTES {
                    return Err(Error::new("invalid-input", 400).with_details(json!({
                        "field": "metadata",
                        "maxBytes": MAX_SESSION_METADATA_BYTES,
                    })));
                }
                Some(candidate)
            };

            let existing_canon = existing_raw
                .filter(|v| v.is_object())
                .map(canonical_json_bytes);
            let next_canon = next_metadata.as_ref().map(canonical_json_bytes);
            let metadata_unchanged = !had_legacy_empty_obj && existing_canon == next_canon;

            if metadata_unchanged && !options.touch_updated_at {
                return Ok(next_metadata);
            }

            if let Some(obj) = meta.as_object_mut() {
                match &next_metadata {
                    Some(v) => {
                        obj.insert("metadata".to_owned(), v.clone());
                    }
                    None => {
                        obj.remove("metadata");
                    }
                }
                if options.touch_updated_at {
                    obj.insert("updatedAt".to_owned(), json!(now()));
                }
            }

            commit_with_timeline(
                &mut st.journal,
                &[session_meta_change(meta)],
                "session-meta",
                false,
                None,
            )?;
            Ok(next_metadata)
        })
    }
}
