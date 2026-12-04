//! Conversation tree registry: topology creation, reparenting, single foreground focus,
//! child spawning reservation, peer wake, and observation snapshots.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::definitions::profile::{
    ConversationConfigurePatch, EffortOverride, InheritSkillsMode, MaxOutputTokensOverride,
    MetadataOverride, SpawnResolveContext, SpawnResolution, valid_conversation_id,
};
use crate::definitions::{
    ToolPoolMode, is_reserved_tool_name, valid_tool_group_pattern, valid_tool_name,
};
use crate::errors::{Error, Result};
use crate::records::conversation::{
    CONVERSATION_PREFIX, ConversationToolPool, SESSION_META_KEY, conversation_change,
    load_conversation_turns, load_pending_directives, message_change, pending_directive_change,
    session_meta_change, turn_change,
};
use crate::records::delegation::{build_delegation_record, delegation_change};
use crate::records::runtime_event::build_delegation_assigned_event_message;
use crate::records::task_board::{build_initial_task_board, load_task_board, task_board_change};
use crate::runtime::collaboration::inbox::has_pending_ask_user;
use crate::runtime::context::selection::{
    effective_binding_values, resolve_effective_effort, resolve_initial_binding,
    validate_model_for_profile,
};
use crate::runtime::execution::turn_driver::{
    ConversationTurnDriver, SteerEntry, apply_binding_behaviors,
};
use crate::runtime::taskboard::can_read_conversation_task_board;
use crate::runtime::tools::evidence::{
    find_accessible_artifact_producer_in_journal, is_valid_artifact_ref,
};
use crate::runtime::tools::registry::{
    child_cap_tools, conversation_pool_boundary_tools, parent_group_patterns,
    parent_static_boundary, parse_conversation_tool_pool,
};
use crate::session::session::{Session, SessionState};
use crate::surface::skills::{
    effective_allowed_skill_ids, effective_default_skill_ids, validate_explicit_skill_ids,
};
use crate::surface::{
    BindingFallbackPhase, BindingFallbackReason, EffectiveSurface, HostSurfaceSnapshot,
    intersect_group_patterns, resolve_baseline_before_explicit_behaviors,
    resolve_binding_with_fallback,
};
use crate::util::ids::new_ref;
use crate::util::time::now;

pub use super::conversation::{ConversationHandle, CreateConversationOptions, ProbeOptions};
pub(crate) use crate::records::conversation::{children_of_in_records, is_descendant_in_records};

/// Multi-Conversation tree registry enforcing structural safety invariants (Layer 1).
#[derive(Clone)]
pub struct ConversationRegistry {
    session: Arc<Session>,
}

impl ConversationRegistry {
    pub(crate) fn new(session: Arc<Session>) -> Self {
        Self { session }
    }

    pub fn get(&self, conversation_id: &str) -> Result<Option<ConversationHandle>> {
        let exists = self
            .session
            .with_state(|st| Ok(st.get_conversation(conversation_id).is_some()))?;
        Ok(exists.then(|| ConversationHandle::new(Arc::clone(&self.session), conversation_id.to_owned())))
    }

    pub fn foreground(&self) -> Result<ConversationHandle> {
        let cid = self
            .session
            .with_state(|st| Ok(crate::runtime::host::SessionCore::foreground_id_locked(st)))?;
        Ok(ConversationHandle::new(Arc::clone(&self.session), cid))
    }

    pub fn list(&self) -> Result<Vec<Value>> {
        self.session.with_state(|st| {
            let mut out: Vec<Value> = st
                .journal
                .working_set()
                .iter()
                .filter(|(k, v)| k.starts_with(CONVERSATION_PREFIX) && v.is_object())
                .map(|(_, v)| v.clone())
                .collect();
            out.sort_by(|a, b| {
                (
                    a["createdAt"].as_str().unwrap_or(""),
                    a["conversationId"].as_str().unwrap_or(""),
                )
                    .cmp(&(
                        b["createdAt"].as_str().unwrap_or(""),
                        b["conversationId"].as_str().unwrap_or(""),
                    ))
            });
            Ok(out)
        })
    }

    pub fn children_of(&self, parent_id: &str, include_closed: bool) -> Result<Vec<Value>> {
        self.session.with_state(|st| {
            Ok(children_of_in_records(
                st.journal.working_set(),
                parent_id,
                include_closed,
            ))
        })
    }

    pub fn is_descendant(&self, ancestor_id: &str, target_id: &str) -> Result<bool> {
        self.session.with_state(|st| {
            Ok(is_descendant_in_records(
                st.journal.working_set(),
                ancestor_id,
                target_id,
            ))
        })
    }

    pub async fn set_foreground(&self, conversation_id: &str) -> Result<()> {
        self.session.with_state(|st| -> Result<()> {
            let conv = st.get_conversation(conversation_id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": conversation_id}))
            })?;
            if st.is_conv_record_closed_or_closing(conversation_id, &conv) {
                return Err(Error::new("conversation-closed", 409)
                    .with_details(json!({"conversationId": conversation_id})));
            }
            let mut meta = st
                .journal
                .working_set()
                .get(SESSION_META_KEY)
                .cloned()
                .unwrap_or_else(|| json!({}));
            meta["foregroundConversationId"] = json!(conversation_id);
            meta["updatedAt"] = json!(now());
            st.commit_changes(&[session_meta_change(meta)])?;
            Ok(())
        })?;
        self.session.notify_state_change();
        Ok(())
    }

    /// Create a new Conversation enforcing toolPool intersection, remainingDepth, and maxActiveChildren.
    pub async fn create(&self, opts: CreateConversationOptions) -> Result<ConversationHandle> {
        self.create_internal(opts, false).await
    }

    /// Update a conversation's `(model, effort, maxOutputTokens)` binding without waking `paused`
    /// conversations, launching ghost turns on `idle`, or interrupting in-flight tool batches on `active`.
    pub async fn configure(
        &self,
        conversation_id: &str,
        patch: ConversationConfigurePatch,
    ) -> Result<Value> {
        let (rec, _, _, _) = self
            .session
            .configure_conversation_internal(conversation_id, patch, None)
            .await?;
        Ok(rec)
    }

    pub(crate) fn prepare_conversation_locked(
        &self,
        st: &crate::session::session::SessionState,
        opts: &CreateConversationOptions,
        from_delegation: bool,
        remaining_depth_cap: Option<u64>,
        allow_ask_user_override: Option<bool>,
    ) -> Result<Value> {
        if let Some(ref m) = opts.metadata
            && (!m.is_object() || m.to_string().len() > 16_384)
        {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "metadata"})));
        }
        let surface_snap = self.session.surface_snapshot();
        let surface = EffectiveSurface::from_single(Arc::clone(&surface_snap));
        let profile = surface_snap.profiles.get(&opts.profile_id).ok_or_else(|| {
            Error::new("profile-not-found", 404).with_details(json!({"profileId": opts.profile_id}))
        })?;
        if profile.task_board.is_none()
            && opts.initial_tasks.as_ref().is_some_and(|t| !t.is_empty())
        {
            return Err(Error::new("invalid-input", 400).with_details(json!({
                "field": "initialTasks",
                "reason": "task-board-disabled",
            })));
        }
        if let Some(ref preset) = opts.instruction_preset
            && !profile.instruction_presets.contains_key(preset)
        {
            return Err(Error::new("invalid-instruction-preset", 400).with_details(json!({
                "profileId": opts.profile_id,
                "preset": preset,
            })));
        }
        let allowed_live = effective_allowed_skill_ids(profile, &surface_snap.skills);
        let resolved_skills: Vec<String> = match &opts.skills {
            Some(requested) => {
                validate_explicit_skill_ids(requested, &surface_snap.skills, &allowed_live)?
            }
            None => effective_default_skill_ids(profile, &surface_snap.skills),
        };
        let cid = opts
            .conversation_id
            .clone()
            .unwrap_or_else(|| format!("conv_{}", &new_ref()[..12]));
        if !valid_conversation_id(&cid) {
            return Err(
                Error::new("invalid-input", 400).with_details(json!({"conversationId": cid})),
            );
        }
        if st.get_conversation(&cid).is_some() || st.pending_spawn_ids.contains(&cid) {
            return Err(Error::new("conversation-already-exists", 409)
                .with_details(json!({"conversationId": cid})));
        }

        let mut eff_retention = opts
            .retention
            .clone()
            .unwrap_or_else(|| profile.retention.as_str().to_owned());
        if !matches!(eff_retention.as_str(), "persistent" | "ephemeral") {
            return Err(
                Error::new("invalid-input", 400).with_details(json!({"retention": eff_retention}))
            );
        }

        let mut depth: u64 = 0;
        let own_max_depth: u64 = profile
            .delegation
            .as_ref()
            .map(|d| d.max_depth as u64)
            .unwrap_or(0);
        let mut remaining_depth: u64 = own_max_depth;

        let conv_tool_pool: ConversationToolPool = if let Some(ref parent_id) = opts.parent_id {
            let parent = st.get_conversation(parent_id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": parent_id}))
            })?;
            if st.is_conv_record_closed_or_closing(parent_id, &parent) {
                return Err(Error::new("conversation-closed", 409)
                    .with_details(json!({"conversationId": parent_id})));
            }
            let parent_pk = parent["profileKey"].as_str().unwrap_or_default();
            let parent_profile = surface_snap.profiles.get(parent_pk).ok_or_else(|| {
                Error::new("profile-not-found", 404).with_details(json!({"profileId": parent_pk}))
            })?;
            let parent_deleg = parent_profile.delegation.as_ref();

            if from_delegation {
                let deleg = parent_deleg.ok_or_else(|| Error::new("delegation-disabled", 403))?;
                if !deleg.allowed_profiles.iter().any(|p| p == &opts.profile_id) {
                    return Err(Error::new("profile-not-allowed", 403)
                        .with_details(json!({"profileId": opts.profile_id})));
                }
                if opts.retention.is_none()
                    && let Some(def_ret) = deleg.default_retention
                {
                    eff_retention = def_ret.as_str().to_owned();
                }
            }

            let parent_rem = parent["remainingDepth"].as_u64().unwrap_or(0);
            if (from_delegation || parent_deleg.is_some()) && parent_rem == 0 {
                return Err(Error::new("max-depth-exceeded", 409)
                    .with_details(json!({"parentId": parent_id})));
            }

            // P0-2 / P1-1: Enforce maxActiveChildren on BOTH delegation AND host create including pending spawn reservations!
            if let Some(deleg) = parent_deleg {
                let non_closed = children_of_in_records(st.journal.working_set(), parent_id, false)
                    .len()
                    + st.pending_spawn_counts_by_parent
                        .get(parent_id)
                        .copied()
                        .unwrap_or(0);
                if non_closed >= deleg.max_active_children as usize {
                    return Err(Error::new("max-active-children", 409).with_details(json!({
                        "parentId": parent_id,
                        "limit": deleg.max_active_children,
                    })));
                }
            }

            depth = parent["depth"].as_u64().unwrap_or(0) + 1;
            remaining_depth = parent_rem.saturating_sub(1).min(own_max_depth);
            if let Some(cap) = remaining_depth_cap {
                remaining_depth = remaining_depth.min(cap);
            }

            if !from_delegation
                && let Some(ref custom_tp) = opts.tool_pool
            {
                validate_host_custom_tool_pool(custom_tp)?;
                custom_tp.clone()
            } else {
                // Monotonic delegation derivation strictly from pure parentBoundary (design.md §3.3):
                let parent_tp = parse_conversation_tool_pool(&parent);
                let child_pool_cfg = profile.effective_tool_pool();
                if matches!(parent_tp, ConversationToolPool::Locked { .. })
                    || child_pool_cfg.mode == ToolPoolMode::Locked
                    || opts.tools.is_some()
                {
                    let parent_boundary =
                        conversation_pool_boundary_tools(&parent, parent_profile, &surface);
                    let child_cap = child_cap_tools(profile, &surface);
                    let intersected: Vec<String> = child_cap
                        .into_iter()
                        .filter(|t| parent_boundary.contains(t))
                        .collect();
                    let final_tools = if let Some(ref requested) = opts.tools {
                        let allowed_set: HashSet<&str> =
                            intersected.iter().map(String::as_str).collect();
                        let mut seen = HashSet::new();
                        let mut dedup = Vec::new();
                        for t in requested {
                            if !allowed_set.contains(t.as_str()) {
                                return Err(Error::new("tool-not-allowed", 400)
                                    .with_details(json!({"tool": t})));
                            }
                            if seen.insert(t.clone()) {
                                dedup.push(t.clone());
                            }
                        }
                        dedup
                    } else {
                        intersected
                    };
                    ConversationToolPool::Locked { tools: final_tools }
                } else {
                    // dynamic parent + dynamic child without explicit `tools` narrowing:
                    // MUST materialize BOTH `allowedTools` and canonical `allowedGroups`!
                    let p_static = parent_static_boundary(&parent, parent_profile, &surface);
                    let p_static_set: HashSet<&str> = p_static.iter().map(String::as_str).collect();
                    let allowed_tools: Vec<String> = profile
                        .tools
                        .iter()
                        .filter(|t| p_static_set.contains(t.as_str()))
                        .cloned()
                        .collect();
                    let p_groups = parent_group_patterns(&parent, parent_profile);
                    let allowed_groups =
                        intersect_group_patterns(&p_groups, &child_pool_cfg.groups);
                    ConversationToolPool::Dynamic {
                        allowed_tools: Some(allowed_tools),
                        allowed_groups: Some(allowed_groups),
                    }
                }
            }
        } else {
            if let Some(cap) = remaining_depth_cap {
                remaining_depth = remaining_depth.min(cap);
            }
            if !from_delegation
                && let Some(ref custom_tp) = opts.tool_pool
            {
                validate_host_custom_tool_pool(custom_tp)?;
                custom_tp.clone()
            } else if let Some(ref requested) = opts.tools {
                let cap = child_cap_tools(profile, &surface);
                let allowed_set: HashSet<&str> = cap.iter().map(String::as_str).collect();
                let mut seen = HashSet::new();
                let mut dedup = Vec::new();
                for t in requested {
                    if !allowed_set.contains(t.as_str()) {
                        return Err(
                            Error::new("tool-not-allowed", 400).with_details(json!({"tool": t})),
                        );
                    }
                    if seen.insert(t.clone()) {
                        dedup.push(t.clone());
                    }
                }
                ConversationToolPool::Locked { tools: dedup }
            } else if profile.effective_tool_pool().mode == ToolPoolMode::Dynamic {
                ConversationToolPool::Dynamic {
                    allowed_tools: None,
                    allowed_groups: None,
                }
            } else {
                ConversationToolPool::Locked {
                    tools: child_cap_tools(profile, &surface),
                }
            }
        };

        let (resolved_binding, _, _) = resolve_initial_binding(
            profile,
            &surface_snap.providers,
            opts.model.as_deref(),
            &opts.effort,
            &opts.max_output_tokens,
        )?;

        let profile_allow_ask = profile
            .human_interaction
            .as_ref()
            .is_some_and(|h| h.allow_ask_user);
        let allow_ask = match allow_ask_user_override {
            Some(req) => profile_allow_ask && req,
            None => profile_allow_ask,
        };
        // Canonical v0.9.0 ActiveBinding:
        // - NEVER copy `profile.instructions` into `activeBinding.instructions` at birth;
        // - Persist `instructionPreset` when selected (or custom `instructions` ONLY if explicitly provided);
        // - Persist `loadedSkills` as the single source of truth for Layer 3 pinned skills.
        let mut active_binding = json!({
            "model": resolved_binding.model,
            "allowAskUser": allow_ask,
            "loadedSkills": resolved_skills,
        });
        if let Some(ref preset) = opts.instruction_preset {
            active_binding["instructionPreset"] = json!(preset);
        } else if let Some(ref custom_inst) = opts.instructions {
            active_binding["instructions"] = json!(custom_inst);
        }
        match resolved_binding.effort {
            Some(Some(ref eff)) => {
                active_binding["effort"] = json!(eff);
            }
            Some(None) => {
                active_binding["effort"] = Value::Null;
            }
            None => {}
        }
        if let Some(mo) = resolved_binding.max_output_tokens {
            active_binding["maxOutputTokens"] = json!(mo);
        }
        if let Some(td) = profile.limits.turn_duration_ms {
            active_binding["turnDurationMs"] = json!(td);
        }

        let branch_id = st
            .journal
            .working_set()
            .get("current")
            .and_then(|c| c["branchId"].as_str())
            .unwrap_or("main")
            .to_owned();
        let stamp = now();
        let mut conv_rec = json!({
            "conversationId": cid,
            "parentId": opts.parent_id,
            "depth": depth,
            "remainingDepth": remaining_depth,
            "profileKey": opts.profile_id,
            "retention": eff_retention,
            "lifecycle": "idle",
            "activeBranchId": branch_id,
            "toolPool": conv_tool_pool.to_json(),
            "activeBinding": active_binding,
            "stagedEvents": [],
            "messageCount": 0,
            "createdAt": stamp,
            "updatedAt": stamp,
        });
        if let Some(ref m) = opts.metadata {
            conv_rec["metadata"] = m.clone();
        }
        Ok(conv_rec)
    }

    pub(crate) async fn create_internal(
        &self,
        opts: CreateConversationOptions,
        from_delegation: bool,
    ) -> Result<ConversationHandle> {
        self.session.ensure_compatible()?;

        let cid = self.session.with_state(|st| -> Result<String> {
            let surface_snap = self.session.surface_snapshot();
            let profile = surface_snap.profiles.get(&opts.profile_id).ok_or_else(|| {
                Error::new("profile-not-found", 404)
                    .with_details(json!({"profileId": opts.profile_id}))
            })?;
            let conv_rec = self.prepare_conversation_locked(
                st,
                &opts,
                from_delegation,
                None,
                None,
            )?;
            let cid = conv_rec["conversationId"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let stamp = conv_rec["createdAt"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let initial_board = match profile.task_board.as_ref() {
                Some(tb_cfg) => build_initial_task_board(
                    &cid,
                    opts.initial_tasks.as_deref(),
                    tb_cfg.max_items,
                    st.journal.seq() + 1,
                    &stamp,
                )?,
                None => None,
            };
            let mut changes = vec![conversation_change(conv_rec)];
            if let Some(board_rec) = initial_board {
                changes.push(task_board_change(board_rec));
            }
            self.session
                .core
                .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
            st.commit_changes(&changes)?;
            Ok(cid)
        })?;

        self.session.notify_state_change();
        Ok(ConversationHandle::new(Arc::clone(&self.session), cid))
    }

    /// Atomically reparent `conversation_id` under `new_parent_id` enforcing all 4 structural invariants (P1-1, P2-2).
    pub async fn reparent(&self, conversation_id: &str, new_parent_id: &str) -> Result<Value> {
        self.session.ensure_compatible()?;

        let updated = self.session.with_state(|st| -> Result<Value> {
            let records = st.journal.working_set();
            let target = st.get_conversation(conversation_id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": conversation_id}))
            })?;
            // P2-2: Root conversation cannot be reparented!
            if target["parentId"].is_null()
                || conversation_id == crate::runtime::host::SessionCore::root_conversation_id_locked(st)
            {
                return Err(Error::new("invalid-reparent", 409).with_details(json!({
                    "conversationId": conversation_id,
                    "reason": "cannot-reparent-root",
                })));
            }
            let new_parent = st.get_conversation(new_parent_id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": new_parent_id}))
            })?;
            // P1-5: Closing-barrier active on target or new parent -> `409 conversation-closed`;
            // already-terminal `lifecycle == "closed"` target or new parent -> `409 invalid-reparent`.
            if st.is_conversation_closing(conversation_id) {
                return Err(Error::new("conversation-closed", 409)
                    .with_details(json!({"conversationId": conversation_id})));
            }
            if st.is_conversation_closing(new_parent_id) {
                return Err(Error::new("conversation-closed", 409)
                    .with_details(json!({"conversationId": new_parent_id})));
            }
            if target["lifecycle"].as_str() == Some("closed") {
                return Err(Error::new("invalid-reparent", 409).with_details(json!({
                    "conversationId": conversation_id,
                    "reason": "conversation-closed",
                })));
            }
            if new_parent["lifecycle"].as_str() == Some("closed") {
                return Err(Error::new("invalid-reparent", 409).with_details(json!({
                    "conversationId": new_parent_id,
                    "reason": "new-parent-closed",
                })));
            }
            if new_parent_id == conversation_id
                || is_descendant_in_records(records, conversation_id, new_parent_id)
            {
                return Err(Error::new("reparent-cycle", 409).with_details(json!({
                    "conversationId": conversation_id,
                    "newParentId": new_parent_id,
                })));
            }

            if target["parentId"].as_str() != Some(new_parent_id) {
                let np_prof = self
                    .session
                    .get_profile(new_parent["profileKey"].as_str().unwrap_or_default())?;
                if let Some(ref np_deleg) = np_prof.delegation {
                    let non_closed = children_of_in_records(records, new_parent_id, false).len()
                        + st.pending_spawn_counts_by_parent
                            .get(new_parent_id)
                            .copied()
                            .unwrap_or(0);
                    if non_closed >= np_deleg.max_active_children as usize {
                        return Err(Error::new("max-active-children", 409)
                            .with_details(json!({"parentId": new_parent_id})));
                    }
                }
            }

            // Collect entire subtree to verify depth fit and full-subtree closing barrier
            let mut subtree: Vec<Value> = Vec::new();
            let mut q = VecDeque::from([conversation_id.to_owned()]);
            let mut seen = HashSet::new();
            while let Some(cid) = q.pop_front() {
                if !seen.insert(cid.clone()) {
                    continue;
                }
                if st.is_conversation_closing(&cid) {
                    return Err(Error::new("conversation-closed", 409)
                        .with_details(json!({"conversationId": cid})));
                }
                if let Some(rec) = st.get_conversation(&cid) {
                    subtree.push(rec);
                    for child in children_of_in_records(records, &cid, true) {
                        if let Some(ch_id) = child["conversationId"].as_str() {
                            q.push_back(ch_id.to_owned());
                        }
                    }
                }
            }

            let target_depth = target["depth"].as_u64().unwrap_or(0);
            let max_rel_depth = subtree
                .iter()
                .map(|n| n["depth"].as_u64().unwrap_or(0).saturating_sub(target_depth))
                .max()
                .unwrap_or(0);
            let np_rem = new_parent["remainingDepth"].as_u64().unwrap_or(0);
            if np_rem < 1 + max_rel_depth {
                return Err(Error::new("max-depth-exceeded", 409));
            }

            let stamp = now();
            let mut bfs = VecDeque::from([(
                conversation_id.to_owned(),
                np_rem,
                new_parent["depth"].as_u64().unwrap_or(0),
            )]);
            let mut changes = Vec::new();
            let mut root_updated: Option<Value> = None;

            while let Some((cid, parent_rem, parent_depth)) = bfs.pop_front() {
                let Some(node) = st.get_conversation(&cid) else {
                    continue;
                };
                let node_prof = self
                    .session
                    .get_profile(node["profileKey"].as_str().unwrap_or_default())?;
                let own_max = node_prof
                    .delegation
                    .as_ref()
                    .map(|d| d.max_depth as u64)
                    .unwrap_or(0);
                let mut upd = node.clone();
                if cid == conversation_id {
                    upd["parentId"] = json!(new_parent_id);
                }
                let new_depth = parent_depth + 1;
                // P1-1: Monotonic tightening — remainingDepth can NEVER increase on reparent!
                let old_rem = node["remainingDepth"].as_u64().unwrap_or(0);
                let new_rem = old_rem.min(parent_rem.saturating_sub(1)).min(own_max);
                upd["depth"] = json!(new_depth);
                upd["remainingDepth"] = json!(new_rem);
                upd["updatedAt"] = json!(stamp);
                if cid == conversation_id {
                    root_updated = Some(upd.clone());
                }
                changes.push(conversation_change(upd));
                for child in children_of_in_records(records, &cid, true) {
                    if let Some(ch_id) = child["conversationId"].as_str() {
                        bfs.push_back((ch_id.to_owned(), new_rem, new_depth));
                    }
                }
            }

            st.commit_changes(&changes)?;
            Ok(root_updated.unwrap_or(target))
        })?;

        self.session.notify_state_change();
        Ok(updated)
    }

    /// Permanently close a conversation and its non-closed descendant subtree (aborting live turns,
    /// compactions, and background tasks, settling pending state, and releasing active child slots).
    pub async fn close(&self, conversation_id: &str) -> Result<Value> {
        Ok(self
            .session
            .close_subtree_internal(conversation_id, None)
            .await?
            .record)
    }
}

fn validate_host_custom_tool_pool(custom_tp: &ConversationToolPool) -> Result<()> {
    match custom_tp {
        ConversationToolPool::Locked { tools } => {
            for t in tools {
                if !valid_tool_name(t) || is_reserved_tool_name(t) {
                    return Err(Error::new("invalid-profile", 400).with_details(json!({
                        "field": "toolPool.tools",
                        "tool": t,
                    })));
                }
            }
        }
        ConversationToolPool::Dynamic {
            allowed_tools,
            allowed_groups,
        } => {
            if let Some(tools) = allowed_tools {
                for t in tools {
                    if !valid_tool_name(t) || is_reserved_tool_name(t) {
                        return Err(Error::new("invalid-profile", 400).with_details(json!({
                            "field": "toolPool.allowedTools",
                            "tool": t,
                        })));
                    }
                }
            }
            if let Some(groups) = allowed_groups {
                for pat in groups {
                    if !valid_tool_group_pattern(pat) {
                        return Err(Error::new("invalid-profile", 400).with_details(json!({
                            "field": "toolPool.allowedGroups",
                            "pattern": pat,
                        })));
                    }
                }
            }
        }
    }
    Ok(())
}

impl Session {
    pub(crate) async fn spawn_child(
        self: &Arc<Self>,
        parent_cid: &str,
        parent_turn_id: &str,
        call_ref: &str,
        args: &Value,
        call_cancel: &watch::Receiver<bool>,
        batch_abort: &watch::Receiver<bool>,
    ) -> Result<Value> {
        self.ensure_compatible()?;

        struct SpawnReservationGuard<'a> {
            session: &'a Session,
            parent_cid: String,
            child_cid: String,
            active: bool,
        }
        impl Drop for SpawnReservationGuard<'_> {
            fn drop(&mut self) {
                if !self.active {
                    return;
                }
                {
                    let mut st = self.session.lock_state_raw();
                    st.pending_spawn_ids.remove(&self.child_cid);
                    st.pending_spawn_profiles.remove(&self.child_cid);
                    st.pending_spawn_bindings.remove(&self.child_cid);
                    if let Some(cnt) = st.pending_spawn_counts_by_parent.get_mut(&self.parent_cid) {
                        *cnt = cnt.saturating_sub(1);
                        if *cnt == 0 {
                            st.pending_spawn_counts_by_parent.remove(&self.parent_cid);
                        }
                    }
                }
                self.session.notify_state_change();
            }
        }

        let child_cid = args["conversationId"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("conv_{}", &new_ref()[..12]));
        let mut opts =
            CreateConversationOptions::new(args["profileId"].as_str().unwrap_or_default());
        opts.parent_id = Some(parent_cid.to_owned());
        opts.conversation_id = Some(child_cid.clone());
        opts.retention = args["retention"].as_str().map(str::to_owned);
        opts.tools = args["tools"].as_array().map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        });
        opts.model = args["model"].as_str().map(str::to_owned);
        opts.effort = if let Some(obj) = args.as_object()
            && let Some(ev) = obj.get("effort")
        {
            match ev {
                Value::Null => EffortOverride::Clear,
                Value::String(s) => EffortOverride::Set(s.clone()),
                _ => EffortOverride::Inherit,
            }
        } else {
            EffortOverride::Inherit
        };
        let requested_skills: Option<Vec<String>> = args["skills"].as_array().map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        });
        let rem_cap = args["remainingDepth"].as_u64();
        let allow_ask_override = args["allowAskUser"].as_bool();

        // Phase 1 (short commit lock, ZERO .await):
        // Dry-run validate topology, delegation, model/effort & model `skills` (bounded by
        // `parentVisible ∩ childAllowedInSnapshot`) BEFORE calling `resolve_spawn`, and reserve
        // ID, profile, model & active child slot!
        let (
            parent_profile_id,
            parent_model,
            parent_effort,
            parent_metadata,
            parent_pinned_skills,
            parent_instruction_preset,
        ) = self.with_state(|st| -> Result<(String, String, Option<String>, Option<Value>, Vec<String>, Option<String>)> {
                if *call_cancel.borrow() || *batch_abort.borrow() {
                    return Err(Error::new("cancelled", 499));
                }
                let parent = st.get_conversation(parent_cid).ok_or_else(|| {
                    Error::new("conversation-not-found", 404)
                        .with_details(json!({"conversationId": parent_cid}))
                })?;
                if st.is_conv_record_closed_or_closing(parent_cid, &parent) {
                    return Err(Error::new("conversation-closed", 409)
                        .with_details(json!({"conversationId": parent_cid})));
                }
                let active_tid = load_conversation_turns(st.journal.working_set(), parent_cid)
                    .into_iter()
                    .rev()
                    .find(|t| t["status"].as_str() == Some("running"))
                    .and_then(|t| t["turnId"].as_str().map(str::to_owned));
                if parent["lifecycle"].as_str() != Some("active")
                    || active_tid.as_deref() != Some(parent_turn_id)
                {
                    return Err(Error::new("cancelled", 499));
                }

                let surface_snap = self.surface_snapshot();
                let child_profile = surface_snap.profiles.get(&opts.profile_id).ok_or_else(|| {
                    Error::new("profile-not-found", 404)
                        .with_details(json!({"profileId": opts.profile_id}))
                })?;
                let ppid = parent["profileKey"].as_str().unwrap_or_default().to_owned();
                let (p_model, p_effort, _) =
                    effective_binding_values(&parent, surface_snap.profiles.get(&ppid));
                let parent_pinned: Vec<String> = parent["activeBinding"]["loadedSkills"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect();

                // Model `requested_skills` MUST exist in live `HostSurfaceSnapshot.skills`
                // (`400 skill-not-registered`) AND be in `parentVisibleSkills ∩ childAllowedSkills`
                // (`400 skill-not-allowed`)!
                if let Some(ref req) = requested_skills {
                    let parent_visible: BTreeSet<String> = surface_snap
                        .profiles
                        .get(&ppid)
                        .map(|p| effective_allowed_skill_ids(p, &surface_snap.skills))
                        .unwrap_or_default();
                    let child_allowed = effective_allowed_skill_ids(child_profile, &surface_snap.skills);
                    let intersection: BTreeSet<String> = parent_visible
                        .intersection(&child_allowed)
                        .cloned()
                        .collect();
                    let _ = validate_explicit_skill_ids(req, &surface_snap.skills, &intersection)?;
                }

                let preflight_rec = self.conversations().prepare_conversation_locked(
                    st,
                    &opts,
                    true,
                    rem_cap,
                    allow_ask_override,
                )?;
                let preflight_model = preflight_rec["activeBinding"]["model"]
                    .as_str()
                    .unwrap_or(child_profile.models.default.as_str())
                    .to_owned();
                let preflight_effort =
                    resolve_effective_effort(&preflight_rec["activeBinding"]).map(str::to_owned);
                st.pending_spawn_ids.insert(child_cid.clone());
                st.pending_spawn_profiles
                    .insert(child_cid.clone(), opts.profile_id.clone());
                st.pending_spawn_bindings.insert(
                    child_cid.clone(),
                    (opts.profile_id.clone(), preflight_model, preflight_effort),
                );
                *st.pending_spawn_counts_by_parent
                    .entry(parent_cid.to_owned())
                    .or_insert(0) += 1;
                let pmeta = parent.get("metadata").filter(|v| v.is_object()).cloned();
                let ppreset = parent["activeBinding"]["instructionPreset"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                Ok((ppid, p_model, p_effort, pmeta, parent_pinned, ppreset))
            })?;

        let mut guard = SpawnReservationGuard {
            session: self,
            parent_cid: parent_cid.to_owned(),
            child_cid: child_cid.clone(),
            active: true,
        };

        // Outside commit lock: invoke optional host `resolve_spawn` hook racing with call/batch/session cancel!
        // Because no session lock is held here, host callbacks may safely call `server.update_surface(...)`!
        let mut host_skills_override: Option<Vec<String>> = None;
        if let Some(hook) = self.core.resolve_spawn() {
            let mut cc_rx = call_cancel.clone();
            let mut ba_rx = batch_abort.clone();
            let mut close_rx = self.close_done_tx.subscribe();
            if *cc_rx.borrow() || *ba_rx.borrow() || self.is_closing() {
                return Err(Error::new("cancelled", 499));
            }
            let (sig_tx, sig_rx) = watch::channel(false);
            let mut cc_fwd = call_cancel.clone();
            let mut ba_fwd = batch_abort.clone();
            let mut cl_fwd = self.close_done_tx.subscribe();
            let sig_fwd = tokio::spawn(async move {
                async fn wait_watch(rx: &mut watch::Receiver<bool>) {
                    while !*rx.borrow_and_update() {
                        if rx.changed().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    }
                }
                tokio::select! {
                    _ = wait_watch(&mut cc_fwd) => {}
                    _ = wait_watch(&mut ba_fwd) => {}
                    _ = wait_watch(&mut cl_fwd) => {}
                }
                let _ = sig_tx.send(true);
            });

            let ctx = SpawnResolveContext {
                session_id: self.session_id().to_owned(),
                parent_conversation_id: parent_cid.to_owned(),
                parent_profile_id,
                parent_model,
                parent_effort,
                parent_metadata: parent_metadata.clone(),
                parent_pinned_skills,
                parent_instruction_preset,
                child_conversation_id: child_cid.clone(),
                profile_id: opts.profile_id.clone(),
                requested_model: opts.model.clone(),
                requested_effort: opts.effort.clone(),
                requested_skills: requested_skills.clone(),
                signal: sig_rx,
            };
            let hook_res = tokio::select! {
                res = hook(ctx) => res,
                _ = async {
                    while !*cc_rx.borrow_and_update() {
                        if cc_rx.changed().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    }
                } => {
                    sig_fwd.abort();
                    return Err(Error::new("cancelled", 499));
                }
                _ = async {
                    while !*ba_rx.borrow_and_update() {
                        if ba_rx.changed().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    }
                } => {
                    sig_fwd.abort();
                    return Err(Error::new("cancelled", 499));
                }
                _ = async {
                    while !*close_rx.borrow_and_update() {
                        if close_rx.changed().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    }
                } => {
                    sig_fwd.abort();
                    return Err(Error::new("cancelled", 499));
                }
            };
            sig_fwd.abort();
            let resolved_opt: Option<SpawnResolution> = hook_res?;
            match resolved_opt {
                None => {
                    // Top-level None => all defaults (inherit parent metadata, base skills, no preset, no tasks)
                    opts.metadata = parent_metadata;
                }
                Some(res) => {
                    match res.metadata {
                        MetadataOverride::Inherit => opts.metadata = parent_metadata,
                        MetadataOverride::Clear => opts.metadata = None,
                        MetadataOverride::Set(m) => {
                            if !m.is_object() || m.to_string().len() > 16_384 {
                                return Err(Error::new("invalid-spawn-resolution", 400)
                                    .with_details(json!({"field": "metadata"})));
                            }
                            opts.metadata = Some(m);
                        }
                    }
                    host_skills_override = res.skills;
                    if let Some(preset) = res.instruction_preset {
                        opts.instruction_preset = Some(preset);
                        opts.instructions = None;
                    }
                    opts.initial_tasks = res.initial_tasks;
                    if let Some(m) = res.model {
                        if m.is_empty() {
                            return Err(Error::new("invalid-spawn-resolution", 400)
                                .with_details(json!({"field": "model"})));
                        }
                        opts.model = Some(m);
                    }
                    if res.effort != EffortOverride::Inherit {
                        opts.effort = res.effort;
                    }
                    if res.max_output_tokens != MaxOutputTokensOverride::Inherit {
                        opts.max_output_tokens = res.max_output_tokens;
                    }
                }
            }
        } else {
            opts.metadata = parent_metadata;
        }

        // Phase 2 (short commit lock, ZERO .await):
        // Re-verify parent & live in-memory surface, recompute live base skills or validate
        // host skills override, write initial TaskBoard + commit!
        let (rec, launch_child) =
            self.with_state(|st| -> Result<(Value, Option<(String, String)>)> {
                if *call_cancel.borrow() || *batch_abort.borrow() {
                    return Err(Error::new("cancelled", 499));
                }
                let parent = st
                    .get_conversation(parent_cid)
                    .ok_or_else(|| Error::new("cancelled", 499))?;
                if st.is_conv_record_closed_or_closing(parent_cid, &parent) {
                    return Err(Error::new("conversation-closed", 409)
                        .with_details(json!({"conversationId": parent_cid})));
                }
                let active_tid = load_conversation_turns(st.journal.working_set(), parent_cid)
                    .into_iter()
                    .rev()
                    .find(|t| t["status"].as_str() == Some("running"))
                    .and_then(|t| t["turnId"].as_str().map(str::to_owned));
                if parent["lifecycle"].as_str() != Some("active")
                    || active_tid.as_deref() != Some(parent_turn_id)
                {
                    return Err(Error::new("cancelled", 499));
                }

                st.pending_spawn_ids.remove(&child_cid);
                st.pending_spawn_profiles.remove(&child_cid);
                st.pending_spawn_bindings.remove(&child_cid);
                if let Some(cnt) = st.pending_spawn_counts_by_parent.get_mut(parent_cid) {
                    *cnt = cnt.saturating_sub(1);
                    if *cnt == 0 {
                        st.pending_spawn_counts_by_parent.remove(parent_cid);
                    }
                }
                guard.active = false;

                let surface_snap = self.surface_snapshot();
                let child_profile = surface_snap.profiles.get(&opts.profile_id).ok_or_else(|| {
                    Error::new("profile-not-found", 404)
                        .with_details(json!({"profileId": opts.profile_id}))
                })?;
                let parent_pk = parent["profileKey"].as_str().unwrap_or_default();
                let parent_profile = surface_snap.profiles.get(parent_pk).ok_or_else(|| {
                    Error::new("profile-not-found", 404).with_details(json!({"profileId": parent_pk}))
                })?;

                let child_allowed_live =
                    effective_allowed_skill_ids(child_profile, &surface_snap.skills);
                let live_parent_pinned: Vec<String> = parent["activeBinding"]["loadedSkills"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect();

                let final_skills: Vec<String> = if let Some(ref host_skills) = host_skills_override {
                    validate_explicit_skill_ids(
                        host_skills,
                        &surface_snap.skills,
                        &child_allowed_live,
                    )?
                } else {
                    // Re-validate `requested_skills` against LIVE `parentVisible ∩ childAllowedLive`
                    if let Some(ref req) = requested_skills {
                        let parent_visible_live =
                            effective_allowed_skill_ids(parent_profile, &surface_snap.skills);
                        let intersection: BTreeSet<String> = parent_visible_live
                            .intersection(&child_allowed_live)
                            .cloned()
                            .collect();
                        let _ =
                            validate_explicit_skill_ids(req, &surface_snap.skills, &intersection)?;
                    }
                    let mut seen = HashSet::new();
                    let mut base = Vec::new();
                    // 1. child default_skills ∩ live_catalog
                    for s in effective_default_skill_ids(child_profile, &surface_snap.skills) {
                        if seen.insert(s.clone()) {
                            base.push(s);
                        }
                    }
                    // 2. inherit_skills == Intersect => parentPinnedSkills ∩ live_catalog ∩ childAllowedLive
                    if parent_profile
                        .delegation
                        .as_ref()
                        .is_some_and(|d| d.inherit_skills == InheritSkillsMode::Intersect)
                    {
                        for s in &live_parent_pinned {
                            if child_allowed_live.contains(s.as_str())
                                && surface_snap.skills.contains_key(s)
                                && seen.insert(s.clone())
                            {
                                base.push(s.clone());
                            }
                        }
                    }
                    // 3. model requested_skills
                    if let Some(ref req) = requested_skills {
                        for s in req {
                            if seen.insert(s.clone()) {
                                base.push(s.clone());
                            }
                        }
                    }
                    base
                };

                opts.skills = Some(final_skills);

                let mut conv_rec = self.conversations().prepare_conversation_locked(
                    st,
                    &opts,
                    true,
                    rem_cap,
                    allow_ask_override,
                )?;
                let stamp = conv_rec["createdAt"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                conv_rec["createdBy"] = json!({
                    "kind": "delegation",
                    "callerId": parent_cid,
                    "turnId": parent_turn_id,
                    "callRef": call_ref,
                });

                let initial_board = match child_profile.task_board.as_ref() {
                    Some(tb_cfg) => build_initial_task_board(
                        &child_cid,
                        opts.initial_tasks.as_deref(),
                        tb_cfg.max_items,
                        st.journal.seq() + 1,
                        &stamp,
                    )?,
                    None => None,
                };

                let mut changes = Vec::new();
                if let Some(board_rec) = initial_board {
                    changes.push(task_board_change(board_rec));
                }
                let mut child_launch = None;
                let mut inserted_delegation_edge = false;
                if let Some(prompt_text) = args["prompt"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                {
                    let child_tid = new_ref();
                    let child_rid = new_ref();
                    conv_rec["lifecycle"] = json!("active");
                    conv_rec["activeTurnId"] = json!(child_tid);
                    conv_rec["messageCount"] = json!(1);
                    changes.push(message_change(
                        &child_cid,
                        json!({
                            "index": 0,
                            "role": "user",
                            "content": prompt_text,
                            "turnId": child_tid,
                            "requestId": child_rid,
                            "createdAt": stamp,
                        }),
                    ));
                    changes.push(turn_change(json!({
                        "turnId": child_tid,
                        "conversationId": child_cid,
                        "requestId": child_rid,
                        "status": "running",
                        "createdAt": stamp,
                    })));
                    let del_rec = build_delegation_record(
                        call_ref,
                        "spawn",
                        parent_cid,
                        parent_turn_id,
                        &child_cid,
                        Some(&child_tid),
                        "running",
                        None,
                        None,
                        &stamp,
                    );
                    changes.push(delegation_change(del_rec));
                    // Strict lock order: `commitMutex -> waitGraph`.
                    self.wait_graph
                        .try_insert_delegation_edge(call_ref, parent_cid, &child_cid)?;
                    inserted_delegation_edge = true;
                    child_launch = Some((child_tid, child_rid));
                }
                changes.push(conversation_change(conv_rec.clone()));
                self.core
                    .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                if let Err(err) = st.commit_changes(&changes) {
                    if inserted_delegation_edge {
                        self.wait_graph.remove_delegation_edge(call_ref);
                    }
                    return Err(err);
                }
                Ok((conv_rec, child_launch))
            })?;

        let launched_turn_id = if let Some((ref child_tid, ref child_rid)) = launch_child {
            if !self.is_closing() {
                self.driver_for(&child_cid).start_turn(
                    child_tid.clone(),
                    child_rid.clone(),
                    true,
                    None,
                );
            }
            Some(child_tid.clone())
        } else {
            None
        };
        self.notify_state_change();

        let mut out = json!({
            "conversationId": child_cid,
            "parentId": rec["parentId"],
            "profileId": rec["profileKey"],
            "retention": rec["retention"],
            "lifecycle": rec["lifecycle"],
            "acceptsSend": rec["lifecycle"].as_str() != Some("closed"),
            "model": rec["activeBinding"]["model"],
            "depth": rec["depth"],
            "remainingDepth": rec["remainingDepth"],
        });
        if let Some(eff) = resolve_effective_effort(&rec["activeBinding"]) {
            out["effort"] = json!(eff);
        }
        if let Some(tid) = launched_turn_id {
            out["turnId"] = json!(tid);
            out["delegationRef"] = json!(call_ref);
        }
        if let Some(m) = rec.get("metadata").filter(|v| v.is_object()) {
            out["metadata"] = m.clone();
        }
        Ok(out)
    }

    /// Built-in `conversation_delegate`: formal `1 delegation = 1 dedicated Turn` dispatch with
    /// atomic cycle check (`commitMutex -> waitGraph`), artifact provenance handoff, and FIFO queuing.
    pub(crate) async fn delegate_conversation(
        self: &Arc<Self>,
        caller_cid: &str,
        caller_turn_id: &str,
        call_ref: &str,
        args: &Value,
    ) -> Result<Value> {
        self.ensure_compatible()?;
        let target_id = args["targetId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Error::new("invalid-arguments", 400).with_details(json!({"field": "targetId"}))
            })?;
        let prompt = args["prompt"]
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| {
                Error::new("invalid-arguments", 400).with_details(json!({"field": "prompt"}))
            })?;
        let artifact_refs: Vec<String> = args
            .get("artifactRefs")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();

        enum DelegateLaunch {
            Immediate(String, String),
            DrainQueued,
            None,
        }

        let (receipt, launch) = self.with_state(|st| -> Result<(Value, DelegateLaunch)> {
            // Verify caller conversation and turn are still active.
            let caller = st
                .get_conversation(caller_cid)
                .ok_or_else(|| Error::new("cancelled", 499))?;
            if st.is_conv_record_closed_or_closing(caller_cid, &caller) {
                return Err(Error::new("cancelled", 499));
            }
            let caller_active_tid = load_conversation_turns(st.journal.working_set(), caller_cid)
                .into_iter()
                .rev()
                .find(|t| t["status"].as_str() == Some("running"))
                .and_then(|t| t["turnId"].as_str().map(str::to_owned));
            if caller["lifecycle"].as_str() != Some("active")
                || caller_active_tid.as_deref() != Some(caller_turn_id)
            {
                return Err(Error::new("cancelled", 499));
            }

            // 1. Self-target forbidden
            if target_id == caller_cid {
                return Err(Error::new("self-target-forbidden", 400)
                    .with_details(json!({"conversationId": caller_cid})));
            }

            // 2. Existence check
            let target = st.get_conversation(target_id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": target_id}))
            })?;

            // 3. Closed or closing barrier check
            if st.is_conv_record_closed_or_closing(target_id, &target) {
                let mut details = json!({
                    "conversationId": target_id,
                    "retention": target["retention"],
                    "canAsk": true,
                });
                if let Some(ca) = target.get("closedAt").filter(|v| v.is_string()) {
                    details["closedAt"] = ca.clone();
                }
                return Err(Error::new("target-closed", 409).with_details(details));
            }

            // 4. Paused check -> `409 target-paused { conversationId, pauseReason }`
            let lc = target["lifecycle"].as_str().unwrap_or("idle");
            if lc == "paused" {
                return Err(Error::new("target-paused", 409).with_details(json!({
                    "conversationId": target_id,
                    "pauseReason": target["pauseReason"],
                })));
            }

            // 5. Validate `artifactRefs` format (`400 invalid-input`) then resolve accessible
            //    producers (`404 artifact-not-found`) — strictly after `409 target-paused` and
            //    before `409 deadlock-detected` (P1-4).
            let mut producer_call_refs: BTreeMap<String, String> = BTreeMap::new();
            for aref in &artifact_refs {
                if aref.is_empty() || !is_valid_artifact_ref(aref) {
                    return Err(Error::new("invalid-input", 400)
                        .with_details(json!({"field": "artifactRefs", "artifactRef": aref})));
                }
                let (orig_call_ref, _) =
                    find_accessible_artifact_producer_in_journal(&st.journal, caller_cid, aref)
                        .ok_or_else(|| {
                            Error::new("artifact-not-found", 404)
                                .with_details(json!({"artifactRef": aref}))
                        })?;
                producer_call_refs.insert(aref.clone(), orig_call_ref);
            }

            // 6. Atomic cycle check & mirror edge insertion under strict lock order `commitMutex -> waitGraph`
            self.wait_graph
                .try_insert_delegation_edge(call_ref, caller_cid, target_id)?;

            let stamp = now();
            let drv_running = self.is_driver_running(target_id);
            let has_queued =
                !load_pending_directives(st.journal.working_set(), Some(target_id), true)
                    .is_empty();
            let has_pending_ask = has_pending_ask_user(st.journal.working_set(), target_id);
            let refs_opt = (!artifact_refs.is_empty()).then_some(artifact_refs.as_slice());
            let prod_opt = (!producer_call_refs.is_empty()).then_some(&producer_call_refs);

            if lc == "idle" && !drv_running && !has_queued && !has_pending_ask {
                let child_tid = new_ref();
                let short_ref: String = call_ref.chars().take(12).collect();
                let child_rid = format!("deleg_{short_ref}");
                let cursor = target["messageCount"].as_u64().unwrap_or(0);
                let mut upd_target = target;
                upd_target["lifecycle"] = json!("active");
                upd_target["activeTurnId"] = json!(child_tid);
                upd_target["messageCount"] = json!(cursor + 1);
                if let Some(obj) = upd_target.as_object_mut() {
                    obj.remove("pauseReason");
                    obj.remove("pauseNote");
                }
                upd_target["updatedAt"] = json!(stamp);

                let assigned_msg = build_delegation_assigned_event_message(
                    cursor,
                    call_ref,
                    caller_cid,
                    caller_turn_id,
                    prompt,
                    refs_opt,
                    &child_tid,
                    &child_rid,
                    &stamp,
                );
                let del_rec = build_delegation_record(
                    call_ref,
                    "delegate",
                    caller_cid,
                    caller_turn_id,
                    target_id,
                    Some(&child_tid),
                    "running",
                    refs_opt,
                    prod_opt,
                    &stamp,
                );
                let changes = vec![
                    message_change(target_id, assigned_msg),
                    turn_change(json!({
                        "turnId": child_tid,
                        "conversationId": target_id,
                        "requestId": child_rid,
                        "status": "running",
                        "createdAt": stamp,
                    })),
                    delegation_change(del_rec),
                    conversation_change(upd_target),
                ];
                if let Err(err) = st.commit_changes(&changes) {
                    self.wait_graph.remove_delegation_edge(call_ref);
                    return Err(err);
                }
                let out = json!({
                    "delegationRef": call_ref,
                    "targetConversationId": target_id,
                    "status": "running",
                    "turnId": child_tid,
                });
                Ok((out, DelegateLaunch::Immediate(child_tid, child_rid)))
            } else {
                st.pending_directive_seq += 1;
                let pd_seq = st.pending_directive_seq;
                let pd_req_id = format!("deleg_{call_ref}");
                let del_rec = build_delegation_record(
                    call_ref,
                    "delegate",
                    caller_cid,
                    caller_turn_id,
                    target_id,
                    None,
                    "queued",
                    refs_opt,
                    prod_opt,
                    &stamp,
                );
                let mut pd_rec = json!({
                    "conversationId": target_id,
                    "requestId": pd_req_id,
                    "control": "followUp",
                    "kind": "delegation",
                    "delegationRef": call_ref,
                    "prompt": prompt,
                    "fromConversationId": caller_cid,
                    "fromTurnId": caller_turn_id,
                    "hasMessage": true,
                    "behaviors": [],
                    "status": "queued",
                    "sequence": pd_seq,
                    "createdAt": stamp,
                });
                if !artifact_refs.is_empty() {
                    pd_rec["artifactRefs"] = json!(artifact_refs);
                }
                let changes = vec![
                    delegation_change(del_rec),
                    pending_directive_change(pd_rec),
                ];
                if let Err(err) = st.commit_changes(&changes) {
                    self.wait_graph.remove_delegation_edge(call_ref);
                    return Err(err);
                }
                let next = if lc == "idle" && !drv_running && !has_pending_ask {
                    DelegateLaunch::DrainQueued
                } else {
                    DelegateLaunch::None
                };
                let out = json!({
                    "delegationRef": call_ref,
                    "targetConversationId": target_id,
                    "status": "queued",
                });
                Ok((out, next))
            }
        })?;

        if !self.is_closing() {
            match launch {
                DelegateLaunch::Immediate(tid, rid) => {
                    self.driver_for(target_id).start_turn(tid, rid, true, None);
                }
                DelegateLaunch::DrainQueued => {
                    self.schedule_post_turn_drain(target_id);
                }
                DelegateLaunch::None => {}
            }
        }
        self.notify_state_change();
        Ok(receipt)
    }

    pub(crate) fn resolve_observe_targets(
        &self,
        caller_id: &str,
        requested: Option<&[String]>,
    ) -> Vec<String> {
        if let Some(ids) = requested {
            return ids.to_vec();
        }
        self.with_state(|st| {
            Ok(children_of_in_records(st.journal.working_set(), caller_id, true)
                .into_iter()
                .filter_map(|c| c["conversationId"].as_str().map(str::to_owned))
                .collect())
        })
        .unwrap_or_default()
    }

    pub(crate) fn snapshot_observe_item(&self, caller_id: &str, cid: &str) -> Option<Value> {
        self.with_state(|st| {
            let Some(conv) = st.get_conversation(cid) else {
                return Ok(None);
            };
            let last_turn = match st
                .journal
                .find_last_turn_meta(cid, |_| true)
                .map(|(key, seq, _)| (key, seq))
            {
                Some((key, seq)) => st.journal.read_record_at_seq(&key, seq)?,
                None => None,
            };
            let snap = self.surface_snapshot();
            let caller_prof = st
                .get_conversation(caller_id)
                .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                .and_then(|pk| snap.profiles.get(&pk));
            let target_prof = conv["profileKey"]
                .as_str()
                .and_then(|pk| snap.profiles.get(pk));
            let (eff_model, eff_effort, _) = effective_binding_values(&conv, target_prof);
            let mut out = json!({
                "conversationId": cid,
                "parentId": conv["parentId"],
                "profileKey": conv["profileKey"],
                "retention": conv["retention"],
                "lifecycle": conv["lifecycle"],
                "acceptsSend": !st.is_conv_record_closed_or_closing(cid, &conv),
                "model": eff_model,
                "messageCount": conv["messageCount"],
            });
            if let Some(eff) = eff_effort {
                out["effort"] = json!(eff);
            }
            if let Some(ca) = conv.get("closedAt").filter(|v| v.is_string()) {
                out["closedAt"] = ca.clone();
            }
            if let Some(pr) = conv.get("pauseReason").filter(|v| !v.is_null()) {
                out["pauseReason"] = pr.clone();
            }
            if let Some(pn) = conv.get("pauseNote").filter(|v| !v.is_null()) {
                out["pauseNote"] = pn.clone();
            }
            if let Some(ref lt) = last_turn {
                if let Some(tid) = lt["turnId"].as_str().filter(|s| !s.is_empty()) {
                    out["lastTurnId"] = json!(tid);
                }
                out["lastTurnStatus"] = lt["status"].clone();
                if lt["status"].as_str() == Some("completed") {
                    out["lastOutput"] = lt["output"].clone();
                    out["lastTurnOutput"] = lt["output"].clone();
                } else if lt["status"].as_str() == Some("failed")
                    && let Some(err) = lt.get("error").filter(|v| !v.is_null())
                {
                    out["lastTurnError"] = err.clone();
                }
            }
            let ws = st.journal.working_set();
            let can_see_board = can_read_conversation_task_board(
                caller_id,
                cid,
                caller_prof,
                target_prof,
                |anc, tgt| is_descendant_in_records(ws, anc, tgt),
            );
            if can_see_board
                && let Some(board) = load_task_board(ws, cid)
            {
                out["activeHeadline"] = board["activeHeadline"].clone();
                out["taskBoard"] = board["summary"].clone();
            }
            Ok(Some(out))
        })
        .ok()
        .flatten()
    }

    /// Wake target peer after durable inbox delivery (called inside `with_state` commit lock!).
    ///
    /// - `mode == "if_active"`: never wakes `idle` targets (`false`), but triggers
    ///   `drv.notify_boundary()` (`true`) when target is actively running without a pending `ask_user` (P2-1).
    /// - `mode == "always"` / `"followUp"`: starts a new turn on `idle` targets (unless pending `ask_user`),
    ///   and triggers `drv.notify_boundary()` on active targets without a pending `ask_user`.
    pub(crate) fn wake_peer_locked(
        self: &Arc<Self>,
        st: &mut SessionState,
        target_id: &str,
        mode: &str,
    ) -> bool {
        let Some(conv) = st.get_conversation(target_id) else {
            return false;
        };
        if st.is_conv_record_closed_or_closing(target_id, &conv) {
            return false;
        }
        let lc = conv["lifecycle"].as_str().unwrap_or_default();
        if matches!(lc, "closed" | "paused") {
            return false;
        }
        let drv = self.driver_for(target_id);
        if lc == "idle" && !drv.is_running() {
            if mode == "if_active" {
                return false;
            }
            if has_pending_ask_user(st.journal.working_set(), target_id) {
                return false;
            }
            let stamp = now();
            let turn_id = new_ref();
            let req_id = format!("inbox_{}", &new_ref()[..12]);
            let mut upd = conv;
            upd["lifecycle"] = json!("active");
            upd["activeTurnId"] = json!(turn_id);
            upd["updatedAt"] = json!(stamp);
            if st
                .commit_changes(&[
                    turn_change(json!({
                        "turnId": turn_id,
                        "conversationId": target_id,
                        "requestId": req_id,
                        "status": "running",
                        "createdAt": stamp,
                    })),
                    conversation_change(upd),
                ])
                .is_ok()
            {
                return drv.start_turn_locked(st, turn_id, req_id, true, None);
            }
            return false;
        }
        if drv.is_running() && !has_pending_ask_user(st.journal.working_set(), target_id) {
            drv.notify_boundary();
            return true;
        }
        false
    }

    // ==================== Non-waking Configure ====================

    pub(crate) async fn configure_conversation_for_tool(
        self: &Arc<Self>,
        caller_id: &str,
        target_cid: &str,
        patch: ConversationConfigurePatch,
    ) -> Result<Value> {
        let (rec, applied, model, effort) = self
            .configure_conversation_internal(target_cid, patch, Some(caller_id))
            .await?;
        let mut out = json!({
            "conversationId": target_cid,
            "lifecycle": rec["lifecycle"],
            "applied": applied,
            "model": model,
        });
        if let Some(eff) = effort {
            out["effort"] = json!(eff);
        }
        Ok(out)
    }

    pub(crate) async fn configure_conversation_internal(
        self: &Arc<Self>,
        target_cid: &str,
        patch: ConversationConfigurePatch,
        caller_ancestor: Option<&str>,
    ) -> Result<(Value, &'static str, String, Option<String>)> {
        if patch.is_empty() {
            return Err(Error::new("invalid-arguments", 400)
                .with_details(json!({"reason": "at-least-one-field-required"})));
        }
        if let Some(ref m) = patch.model
            && m.is_empty()
        {
            return Err(Error::new("invalid-arguments", 400)
                .with_details(json!({"field": "model", "reason": "must-be-non-empty-string"})));
        }

        let explicit_empty_effort = matches!(&patch.effort, EffortOverride::Set(s) if s.is_empty());
        let mut behaviors: Vec<Value> = Vec::new();
        if let Some(ref m) = patch.model {
            behaviors.push(json!({"type": "model", "model": m}));
        }
        match &patch.effort {
            EffortOverride::Inherit => {}
            EffortOverride::Clear => {
                behaviors.push(json!({"type": "effort", "effort": Value::Null}));
            }
            EffortOverride::Set(eff) => {
                behaviors.push(json!({"type": "effort", "effort": eff}));
            }
        }
        match &patch.max_output_tokens {
            MaxOutputTokensOverride::Inherit => {}
            MaxOutputTokensOverride::Clear => {
                behaviors.push(json!({"type": "maxOutputTokens", "maxOutputTokens": Value::Null}));
            }
            MaxOutputTokensOverride::Set(m) => {
                behaviors.push(json!({"type": "maxOutputTokens", "maxOutputTokens": m}));
            }
        }

        self.ensure_compatible()?;

        let mut should_drain = false;
        let mut should_notify = false;
        let result = loop {
            let mut wait_drv: Option<Arc<ConversationTurnDriver>> = None;
            let step = self.with_state(|st| -> Result<Option<(Value, &'static str, String, Option<String>)>> {
                let conv = st.get_conversation(target_cid).ok_or_else(|| {
                    Error::new("conversation-not-found", 404)
                        .with_details(json!({"conversationId": target_cid}))
                })?;
                if let Some(caller_id) = caller_ancestor {
                    if st.is_conversation_closed_or_closing(caller_id) {
                        return Err(Error::new("cancelled", 499));
                    }
                    if !is_descendant_in_records(st.journal.working_set(), caller_id, target_cid) {
                        return Err(Error::new("not-descendant", 403).with_details(json!({
                            "callerId": caller_id,
                            "targetId": target_cid,
                        })));
                    }
                }
                if st.is_conv_record_closed_or_closing(target_cid, &conv) {
                    if caller_ancestor.is_some() {
                        let mut details = json!({
                            "conversationId": target_cid,
                            "retention": conv["retention"],
                            "canAsk": true,
                        });
                        if let Some(ca) = conv.get("closedAt").filter(|v| v.is_string()) {
                            details["closedAt"] = ca.clone();
                        }
                        return Err(Error::new("target-closed", 409).with_details(details));
                    }
                    return Err(Error::new("conversation-closed", 409)
                        .with_details(json!({"conversationId": target_cid})));
                }

                let lc = conv["lifecycle"].as_str().unwrap_or("idle");
                let drv_running = self.is_driver_running(target_cid);
                if matches!(lc, "idle" | "paused") && drv_running {
                    wait_drv = self.drivers.lock().unwrap().get(target_cid).cloned();
                    return Ok(None);
                }

                let stamp = now();
                let pk = conv["profileKey"].as_str().unwrap_or_default();

                let explicit_max_out_opt = match patch.max_output_tokens {
                    MaxOutputTokensOverride::Set(m) => Some(m),
                    MaxOutputTokensOverride::Inherit | MaxOutputTokensOverride::Clear => None,
                };
                let project_cfg_on_surface = |target_snap: &HostSurfaceSnapshot,
                                              target_prof: &crate::definitions::ProfileDefinition,
                                              queued_slice: &[Value]|
                 -> Result<(Value, Option<BindingFallbackReason>, String, Option<String>)> {
                    let mut cur_binding = conv["activeBinding"].clone();
                    let mut fb_reason: Option<BindingFallbackReason> = None;
                    let mut replayed_any = false;
                    for pd in queued_slice {
                        if let Some(pb) = pd["behaviors"].as_array()
                            && !pb.is_empty()
                        {
                            if !replayed_any {
                                let res0 = resolve_binding_with_fallback(
                                    target_snap,
                                    self.binding_fallback(),
                                    BindingFallbackPhase::Execution,
                                    self.session_id(),
                                    target_cid,
                                    target_prof,
                                    &cur_binding,
                                )?;
                                if let (Some(u), Some(r)) =
                                    (res0.updated_active_binding, res0.fallback_reason)
                                {
                                    cur_binding = u;
                                    fb_reason = Some(r);
                                }
                                replayed_any = true;
                            }
                            cur_binding = apply_binding_behaviors(
                                &cur_binding,
                                pb,
                                Some(target_prof),
                                Some(&target_snap.providers),
                            );
                            let res_i = resolve_binding_with_fallback(
                                target_snap,
                                self.binding_fallback(),
                                BindingFallbackPhase::Execution,
                                self.session_id(),
                                target_cid,
                                target_prof,
                                &cur_binding,
                            )?;
                            if let (Some(u), Some(r)) =
                                (res_i.updated_active_binding, res_i.fallback_reason)
                            {
                                cur_binding = u;
                                fb_reason = Some(r);
                            }
                        }
                    }
                    let (base_b, base_r) = resolve_baseline_before_explicit_behaviors(
                        target_snap,
                        self.binding_fallback(),
                        BindingFallbackPhase::Execution,
                        self.session_id(),
                        target_cid,
                        target_prof,
                        &cur_binding,
                        &behaviors,
                    )?;
                    if base_r.is_some() {
                        fb_reason = base_r;
                    }
                    let mut next_binding = apply_binding_behaviors(
                        &base_b,
                        &behaviors,
                        Some(target_prof),
                        Some(&target_snap.providers),
                    );
                    let eff_model = next_binding["model"]
                        .as_str()
                        .unwrap_or(&target_prof.models.default)
                        .to_owned();
                    let eff_effort = resolve_effective_effort(&next_binding).map(str::to_owned);
                    let validate_effort = if explicit_empty_effort {
                        Some("")
                    } else {
                        eff_effort.as_deref()
                    };
                    let (_, entry, _) = validate_model_for_profile(
                        target_prof,
                        &target_snap.providers,
                        &eff_model,
                        validate_effort,
                        explicit_max_out_opt,
                    )?;
                    if explicit_max_out_opt.is_none()
                        && let Some(m) = next_binding["maxOutputTokens"].as_u64()
                    {
                        let entry_max = entry["maxOutputTokens"].as_u64().unwrap_or(4096).max(1);
                        if m > entry_max {
                            next_binding["maxOutputTokens"] = json!(entry_max);
                        }
                    }
                    Ok((next_binding, fb_reason, eff_model, eff_effort))
                };

                if lc == "active" {
                    let eff_surface =
                        self.effective_surface_for_directive_locked(target_cid, &conv, "steer");
                    let pinned_prof = eff_surface.profiles().get(pk).ok_or_else(|| {
                        Error::new("profile-not-found", 404).with_details(json!({"profileId": pk}))
                    })?;
                    let live_prof = eff_surface.dynamic.profiles.get(pk).ok_or_else(|| {
                        Error::new("profile-not-found", 404).with_details(json!({"profileId": pk}))
                    })?;

                    let pending_q =
                        load_pending_directives(st.journal.working_set(), Some(target_cid), true);
                    let mut ordered_is: Vec<Value> = Vec::new();
                    for ctrl in ["interrupt", "steer"] {
                        for pd in &pending_q {
                            if pd["control"].as_str() == Some(ctrl) {
                                ordered_is.push(pd.clone());
                            }
                        }
                    }
                    // Dual validation: pinned core (current turn sampling) AND live surface (no explicit retired model refs)!
                    let (_, _, eff_model, eff_effort) =
                        project_cfg_on_surface(&eff_surface.core, pinned_prof, &ordered_is)?;
                    if !Arc::ptr_eq(&eff_surface.core, &eff_surface.dynamic) {
                        let _ =
                            project_cfg_on_surface(&eff_surface.dynamic, live_prof, &ordered_is)?;
                    }

                    let req_id = format!("cfg_{}", &new_ref()[..12]);
                    st.pending_directive_seq += 1;
                    let pd_seq = st.pending_directive_seq;
                    let pd_rec = json!({
                        "conversationId": target_cid,
                        "requestId": req_id,
                        "control": "steer",
                        "behaviors": behaviors,
                        "hasMessage": false,
                        "sequence": pd_seq,
                        "status": "queued",
                        "createdAt": stamp,
                    });
                    st.commit_changes(&[pending_directive_change(pd_rec)])?;
                    // Stage purely in-memory without firing interrupt or boundary wakeup.
                    self.driver_for(target_cid).stage_steer_locked(SteerEntry {
                        request_id: req_id,
                        behaviors: behaviors.clone(),
                        has_message: false,
                    });
                    return Ok(Some((conv, "queued", eff_model, eff_effort)));
                }

                let live_snap = self.surface_snapshot();
                let live_prof = live_snap.profiles.get(pk).ok_or_else(|| {
                    Error::new("profile-not-found", 404).with_details(json!({"profileId": pk}))
                })?;

                if lc == "paused" {
                    let orig_model = conv["activeBinding"]["model"].as_str().map(str::to_owned);
                    let (next_binding, fb_reason, eff_model, eff_effort) =
                        project_cfg_on_surface(&live_snap, live_prof, &[])?;

                    let mut upd_conv = conv.clone();
                    upd_conv["activeBinding"] = next_binding;
                    upd_conv["updatedAt"] = json!(stamp);
                    let model_changed =
                        upd_conv["activeBinding"]["model"].as_str() != orig_model.as_deref();
                    let mut changes = vec![conversation_change(upd_conv.clone())];
                    if model_changed {
                        self.core
                            .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                    }
                    if let Some(reason) = fb_reason {
                        st.pending_binding_fallback_reasons
                            .insert(target_cid.to_owned(), reason.as_str());
                    }
                    st.commit_changes(&changes)?;
                    should_notify = true;
                    return Ok(Some((
                        upd_conv,
                        "immediate",
                        eff_model,
                        eff_effort,
                    )));
                }

                // `lc == "idle"`
                let queued =
                    load_pending_directives(st.journal.working_set(), Some(target_cid), true);
                let mut ordered_queued: Vec<Value> = Vec::with_capacity(queued.len());
                for ctrl in ["interrupt", "steer", "followUp"] {
                    for pd in &queued {
                        if pd["control"].as_str() == Some(ctrl) {
                            ordered_queued.push(pd.clone());
                        }
                    }
                }
                let (next_binding, fb_reason, eff_model, eff_effort) =
                    project_cfg_on_surface(&live_snap, live_prof, &ordered_queued)?;

                let has_queued_message = ordered_queued.iter().any(|pd| {
                    pd["hasMessage"].as_bool() == Some(true)
                        || pd.get("delegationRef").and_then(Value::as_str).is_some()
                });
                if has_queued_message {
                    let req_id = format!("cfg_{}", &new_ref()[..12]);
                    st.pending_directive_seq += 1;
                    let pd_seq = st.pending_directive_seq;
                    let pd_rec = json!({
                        "conversationId": target_cid,
                        "requestId": req_id,
                        "control": "followUp",
                        "behaviors": behaviors,
                        "hasMessage": false,
                        "sequence": pd_seq,
                        "status": "queued",
                        "createdAt": stamp,
                    });
                    st.commit_changes(&[pending_directive_change(pd_rec)])?;
                    should_drain = true;
                    return Ok(Some((
                        conv,
                        "queued",
                        eff_model,
                        eff_effort,
                    )));
                }

                // Empty queue or config-only queue: fold FIFO in one atomic batch, stay `idle`, zero ghost turns!
                let orig_model = conv["activeBinding"]["model"].as_str().map(str::to_owned);
                let mut changes = Vec::new();
                let mut absorbed_ids = HashSet::new();
                for mut pd in ordered_queued {
                    pd["status"] = json!("absorbed");
                    pd["absorbedAt"] = json!(stamp);
                    if let Some(rid) = pd["requestId"].as_str() {
                        absorbed_ids.insert(rid.to_owned());
                    }
                    changes.push(pending_directive_change(pd));
                }
                let mut upd_conv = conv.clone();
                upd_conv["activeBinding"] = next_binding;
                upd_conv["updatedAt"] = json!(stamp);
                let model_changed =
                    upd_conv["activeBinding"]["model"].as_str() != orig_model.as_deref();
                changes.push(conversation_change(upd_conv.clone()));
                if model_changed {
                    self.core
                        .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                }
                if let Some(reason) = fb_reason {
                    st.pending_binding_fallback_reasons
                        .insert(target_cid.to_owned(), reason.as_str());
                }
                st.commit_with_timeline_point(&changes, "conversation-turn")?;
                if !absorbed_ids.is_empty()
                    && let Some(drv) = self.drivers.lock().unwrap().get(target_cid).cloned()
                {
                    drv.prune_absorbed_locked(&absorbed_ids);
                }
                should_notify = true;
                Ok(Some((
                    upd_conv,
                    "immediate",
                    eff_model,
                    eff_effort,
                )))
            })?;

            if let Some(res) = step {
                break res;
            }
            if let Some(drv) = wait_drv {
                drv.wait_until_stopped().await;
            }
        };

        if should_notify {
            self.notify_state_change();
        }
        if should_drain {
            self.drain_one_follow_up(target_cid).await;
        }
        Ok(result)
    }

    // ==================== Idle & Close ====================

}
