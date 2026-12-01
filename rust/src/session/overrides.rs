//! Session-level 3-layer tool overrides (`set_overrides`, `overrides`) and `list_tools`.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, load_compaction_view,
    session_meta_change, session_overrides_change,
};
use crate::runtime::tools::registry::{
    ConversationToolsSnapshot, compute_tools_changed_event, evaluate_conversation_tools,
    filter_session_tool_entries,
};
use crate::session::Session;
use crate::surface::{
    EffectiveSurface, OverrideScope, OverridesLayer, SessionOverridesPatch, SessionOverridesView,
    SessionToolEntry, ToolListFilter, check_not_reentrant, validate_overrides_patch,
};
use crate::util::time::now;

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
                &st.skill_snapshot,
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
                        &st.skill_snapshot,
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
                        &st.skill_snapshot,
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
        let mut parsed: BTreeMap<String, u64> = BTreeMap::new();
        for (camel, snake) in key_map {
            if let Some(val) = obj.get(camel).or_else(|| obj.get(snake)) {
                let n = val.as_u64().filter(|n| *n >= 1).ok_or_else(|| {
                    Error::new("invalid-limits", 400).with_details(json!({"field": camel}))
                })?;
                parsed.insert(camel.to_owned(), n);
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
                overrides.insert(k.clone(), json!(v));
            }
            meta["limitOverrides"] = Value::Object(overrides.clone());
            meta["updatedAt"] = json!(now());
            st.commit_changes(&[session_meta_change(meta)])?;
            Ok(Value::Object(overrides))
        })
    }

}
