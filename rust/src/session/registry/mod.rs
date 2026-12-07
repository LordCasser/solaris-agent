//! Conversation tree registry: topology creation, reparenting, single foreground focus,
//! subtree termination, peer wake, and observation snapshots.

mod configure;
mod delegate;
mod spawn;

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::definitions::profile::{ConversationConfigurePatch, valid_conversation_id};
use crate::definitions::{
    ToolPoolMode, is_reserved_tool_name, valid_tool_group_pattern, valid_tool_name,
};
use crate::errors::{Error, Result};
use crate::records::conversation::{
    CONVERSATION_PREFIX, ConversationToolPool, SESSION_META_KEY, active_subtree_reparents,
    conversation_change, session_meta_change, turn_change,
};
use crate::records::task_board::{build_initial_task_board, load_task_board, task_board_change};
use crate::runtime::collaboration::inbox::has_pending_ask_user;
use crate::runtime::context::selection::{effective_binding_values, resolve_initial_binding};
use crate::runtime::taskboard::can_read_conversation_task_board;
use crate::runtime::tools::registry::{
    child_cap_tools, conversation_pool_boundary_tools, parent_group_patterns,
    parent_static_boundary, parse_conversation_tool_pool,
};
use crate::session::session::{Session, SessionState};
use crate::surface::skills::{
    effective_allowed_skill_ids, effective_default_skill_ids, validate_explicit_skill_ids,
};
use crate::surface::{EffectiveSurface, intersect_group_patterns};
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
        Ok(exists.then(|| {
            ConversationHandle::new(Arc::clone(&self.session), conversation_id.to_owned())
        }))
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

    /// Create a new Conversation enforcing toolPool intersection, remainingDepth, and maxOpenChildren.
    pub async fn create(&self, opts: CreateConversationOptions) -> Result<ConversationHandle> {
        self.create_internal(opts, false).await
    }

    /// Update a conversation's `(model, effort, maxOutputTokens)` binding without waking `paused`
    /// conversations, launching ghost turns on `idle`, or interrupting in-flight tool batches on `active`.
    ///
    /// Returns `{ conversation, applied: "immediate" | "queued", model, effort?, maxOutputTokens? }`.
    pub async fn configure(
        &self,
        conversation_id: &str,
        patch: ConversationConfigurePatch,
    ) -> Result<Value> {
        let (rec, applied, model, effort, max_output_tokens) = self
            .session
            .configure_conversation_internal(conversation_id, patch, None)
            .await?;
        let mut out = json!({
            "conversation": rec,
            "applied": applied,
            "model": model,
        });
        if let Some(eff) = effort {
            out["effort"] = json!(eff);
        }
        if let Some(mo) = max_output_tokens {
            out["maxOutputTokens"] = json!(mo);
        }
        Ok(out)
    }

    pub(crate) fn prepare_conversation_locked(
        &self,
        st: &SessionState,
        opts: &CreateConversationOptions,
        from_delegation: bool,
        remaining_depth_cap: Option<u64>,
        allow_ask_user_override: Option<bool>,
    ) -> Result<Value> {
        if !active_subtree_reparents(st.journal.working_set()).is_empty() {
            return Err(Error::new("invalid-reparent", 409).with_details(json!({
                "conversationId": opts.parent_id,
                "reason": "reparent-recovery-pending",
            })));
        }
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

            // Enforce maxOpenChildren on BOTH delegation AND host create including pending spawn reservations!
            if let Some(deleg) = parent_deleg {
                let non_closed = children_of_in_records(st.journal.working_set(), parent_id, false)
                    .len()
                    + st.pending_spawn_counts_by_parent
                        .get(parent_id)
                        .copied()
                        .unwrap_or(0);
                if non_closed >= deleg.max_open_children as usize {
                    return Err(Error::new("max-open-children", 409).with_details(json!({
                        "parentId": parent_id,
                        "limit": deleg.max_open_children,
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
            let conv_rec = self.prepare_conversation_locked(
                st,
                &opts,
                from_delegation,
                None,
                None,
            )?;
            let surface_snap = self.session.surface_snapshot();
            let profile = surface_snap.profiles.get(&opts.profile_id).ok_or_else(|| {
                Error::new("profile-not-found", 404)
                    .with_details(json!({"profileId": opts.profile_id}))
            })?;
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
            if !active_subtree_reparents(records).is_empty() {
                return Err(Error::new("session-busy", 409).with_details(json!({
                    "conversationId": conversation_id,
                    "reason": "subtree-reparent-pending",
                })));
            }
            let target = st.get_conversation(conversation_id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": conversation_id}))
            })?;
            // P2-2: Root conversation cannot be reparented!
            if target["parentId"].is_null()
                || conversation_id
                    == crate::runtime::host::SessionCore::root_conversation_id_locked(st)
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
                    if non_closed >= np_deleg.max_open_children as usize {
                        return Err(Error::new("max-open-children", 409).with_details(json!({
                            "parentId": new_parent_id,
                            "limit": np_deleg.max_open_children,
                        })));
                    }
                }
            }

            // Collect entire subtree to verify full-subtree closing barrier, open-only nodes, and depth fit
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
            for node in &subtree {
                if node["lifecycle"].as_str() == Some("closed") {
                    let closed_cid = node["conversationId"].as_str().unwrap_or_default();
                    return Err(Error::new("invalid-reparent", 409).with_details(json!({
                        "conversationId": conversation_id,
                        "closedDescendantId": closed_cid,
                        "reason": "subtree-contains-closed",
                    })));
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
            let mut descendant_changes = Vec::new();
            let mut root_updated: Option<(Value, u64, u64)> = None;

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
                    root_updated = Some((upd, new_depth, new_rem));
                } else {
                    descendant_changes.push(conversation_change(upd));
                }
                for child in children_of_in_records(records, &cid, true) {
                    if let Some(ch_id) = child["conversationId"].as_str() {
                        bfs.push_back((ch_id.to_owned(), new_rem, new_depth));
                    }
                }
            }

            let (root_rec, root_depth, root_rem) = match root_updated {
                Some(entry) => entry,
                None => return Ok(target),
            };
            st.commit_bounded_reparent(
                conversation_id,
                new_parent_id,
                root_depth,
                root_rem,
                &stamp,
                conversation_change(root_rec.clone()),
                descendant_changes,
            )?;
            Ok(root_rec)
        })?;

        self.session.notify_state_change();
        Ok(updated)
    }

    /// Irreversibly terminate a non-root conversation and its non-closed descendant subtree on the
    /// active branch (aborting live turns, compactions, and background tasks, settling pending state,
    /// and releasing `maxOpenChildren` slots).
    pub async fn terminate(&self, conversation_id: &str) -> Result<Value> {
        Ok(self
            .session
            .terminate_subtree_internal(conversation_id, None)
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
}
