//! Conversation tree registry: topology creation, reparenting, single foreground focus,
//! child spawning reservation, peer wake, and observation snapshots.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::definitions::profile::{
    InheritSkillsMode, MetadataOverride, SpawnResolveContext, SpawnResolution,
    valid_conversation_id,
};
use crate::definitions::skill::is_valid_skill_id;
use crate::definitions::{
    ProfileDefinition, RESERVED_TOOL_NAMES, ToolPoolMode, valid_tool_group_pattern,
    valid_tool_name,
};
use crate::errors::{Error, Result};
use crate::records::conversation::{
    CONVERSATION_PREFIX, ConversationToolPool, SESSION_META_KEY, conversation_change,
    load_conversation_turns, message_change, session_meta_change, turn_change,
};
use crate::records::task_board::{build_initial_task_board, load_task_board, task_board_change};
use crate::runtime::context::selection::validate_model_for_profile;
use crate::runtime::taskboard::can_read_conversation_task_board;
use crate::runtime::tools::registry::{
    child_cap_tools, conversation_pool_boundary_tools, parent_group_patterns,
    parent_static_boundary, parse_conversation_tool_pool,
};
use crate::session::session::{Session, SessionState};
use crate::surface::skills::{
    LoadedSkillSnapshot, NormalizedSkill, materialize_profile_into_snapshot,
    resolve_profile_skill_scope,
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
        Ok(exists.then(|| ConversationHandle::new(Arc::clone(&self.session), conversation_id.to_owned())))
    }

    pub fn foreground(&self) -> Result<ConversationHandle> {
        let cid = self.session.with_state(|st| {
            Ok(st
                .journal
                .working_set()
                .get(SESSION_META_KEY)
                .and_then(|m| m["foregroundConversationId"].as_str())
                .unwrap_or("main")
                .to_owned())
        })?;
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
            if conv["lifecycle"].as_str() == Some("closed") {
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

    pub(crate) fn prepare_conversation_locked(
        &self,
        st: &crate::session::session::SessionState,
        opts: &CreateConversationOptions,
        skill_snapshot: &LoadedSkillSnapshot,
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
        let allowed_in_snap = skill_snapshot.allowed_skill_set_for(&opts.profile_id);
        let resolved_skills: Vec<String> = match &opts.skills {
            Some(requested) => {
                let mut seen = HashSet::new();
                let mut dedup = Vec::with_capacity(requested.len());
                for s in requested {
                    if !is_valid_skill_id(s)
                        || !allowed_in_snap.contains(s.as_str())
                        || !skill_snapshot.skills.contains_key(s)
                    {
                        return Err(Error::new("skill-not-allowed", 400).with_details(json!({
                            "profileId": opts.profile_id,
                            "skillId": s,
                        })));
                    }
                    if seen.insert(s.clone()) {
                        dedup.push(s.clone());
                    }
                }
                dedup
            }
            None => skill_snapshot
                .default_skills_for(&opts.profile_id)
                .into_iter()
                .filter(|s| skill_snapshot.skills.contains_key(s))
                .collect(),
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
            if parent["lifecycle"].as_str() == Some("closed") {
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
                    return Err(Error::new("delegation-profile-not-allowed", 400)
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
                return Err(Error::new("delegation-depth-exceeded", 409)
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

        let chosen_model = opts
            .model
            .clone()
            .unwrap_or_else(|| profile.models.default.clone());
        validate_model_for_profile(
            profile,
            &surface_snap.providers,
            &chosen_model,
            None,
            None,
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
            "model": chosen_model,
            "allowAskUser": allow_ask,
            "loadedSkills": resolved_skills,
        });
        if let Some(ref preset) = opts.instruction_preset {
            active_binding["instructionPreset"] = json!(preset);
        } else if let Some(ref custom_inst) = opts.instructions {
            active_binding["instructions"] = json!(custom_inst);
        }
        if let Some(ref eff) = profile.models.default_effort {
            active_binding["effort"] = json!(eff);
        }
        if let Some(mo) = profile.models.max_output_tokens {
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
            "stagedBackfills": [],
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
            let preview_snap =
                preview_materialize_profile(&st.skill_snapshot, profile, &surface_snap.skills);
            let conv_rec = self.prepare_conversation_locked(
                st,
                &opts,
                &preview_snap,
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
            // Validation succeeded: incrementally materialize profile into `.skill-blobs/` + `skills.json` if missing.
            if let Some(next_snap) = materialize_profile_into_snapshot(
                &st.skill_snapshot,
                profile,
                &surface_snap.skills,
                self.session.data_dir(),
                self.session.skills_path(),
            )? {
                st.skill_snapshot = next_snap;
            }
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
            // P2-2: Root conversation (parentId == null) cannot be reparented!
            if target["parentId"].is_null() {
                return Err(Error::new("invalid-reparent", 400).with_details(json!({
                    "conversationId": conversation_id,
                    "reason": "cannot-reparent-root",
                })));
            }
            let new_parent = st.get_conversation(new_parent_id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": new_parent_id}))
            })?;
            if target["lifecycle"].as_str() == Some("closed")
                || new_parent["lifecycle"].as_str() == Some("closed")
            {
                return Err(Error::new("conversation-closed", 409));
            }
            if new_parent_id == conversation_id
                || is_descendant_in_records(records, conversation_id, new_parent_id)
            {
                return Err(Error::new("conversation-cycle", 400).with_details(json!({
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

            // Collect entire subtree to verify depth fit
            let mut subtree: Vec<Value> = Vec::new();
            let mut q = VecDeque::from([conversation_id.to_owned()]);
            let mut seen = HashSet::new();
            while let Some(cid) = q.pop_front() {
                if !seen.insert(cid.clone()) {
                    continue;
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
                return Err(Error::new("conversation-depth-exceeded", 409));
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

    /// Close a conversation (cancelling live turns & compaction first, releasing its slot in parent's maxActiveChildren).
    pub async fn close(&self, conversation_id: &str) -> Result<Value> {
        if self.session.is_driver_running(conversation_id) {
            self.session
                .cancel_conversation(conversation_id, true, None)
                .await?;
        } else {
            // P2-8: Cancel any in-flight compaction even if turn driver is idle!
            self.session
                .compactor()
                .cancel_conversation(conversation_id)
                .await;
        }

        let updated = self.session.with_state(|st| -> Result<Value> {
            let conv = st.get_conversation(conversation_id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": conversation_id}))
            })?;
            if conv["lifecycle"].as_str() == Some("closed") {
                return Ok(conv);
            }
            let stamp = now();
            let mut upd = conv;
            upd["lifecycle"] = json!("closed");
            if let Some(obj) = upd.as_object_mut() {
                obj.remove("pauseReason");
                obj.remove("pauseNote");
            }
            upd["closedAt"] = json!(stamp);
            upd["updatedAt"] = json!(stamp);
            st.commit_changes(&[conversation_change(upd.clone())])?;
            Ok(upd)
        })?;

        self.session.notify_state_change();
        Ok(updated)
    }
}

fn preview_materialize_profile(
    current: &LoadedSkillSnapshot,
    profile: &ProfileDefinition,
    server_skills: &std::collections::BTreeMap<String, NormalizedSkill>,
) -> LoadedSkillSnapshot {
    if current.profiles.contains_key(&profile.id) {
        return current.clone();
    }
    let mut next = current.clone();
    let p_scope = resolve_profile_skill_scope(profile, server_skills);
    for sid in &p_scope.allowed_skill_ids {
        if let Some(ns) = server_skills.get(sid) {
            next.skills
                .entry(sid.clone())
                .or_insert_with(|| ns.to_snapshot_entry());
        }
    }
    next.profiles.insert(profile.id.clone(), p_scope);
    next
}

fn validate_host_custom_tool_pool(custom_tp: &ConversationToolPool) -> Result<()> {
    match custom_tp {
        ConversationToolPool::Locked { tools } => {
            for t in tools {
                if !valid_tool_name(t) || RESERVED_TOOL_NAMES.contains(&t.as_str()) {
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
                    if !valid_tool_name(t) || RESERVED_TOOL_NAMES.contains(&t.as_str()) {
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
        opts.instructions = args["instructions"].as_str().map(str::to_owned);
        let requested_skills: Option<Vec<String>> = args["skills"].as_array().map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        });
        let rem_cap = args["remainingDepth"].as_u64();
        let allow_ask_override = args["allowAskUser"].as_bool();

        // Phase 1 (short commit lock, ZERO .await):
        // Dry-run validate topology, delegation & model `skills` (bounded by `parentVisible ∩ childAllowedInSnapshot`)
        // BEFORE calling `resolve_spawn`, and reserve ID, profile & active child slot!
        let (parent_profile_id, parent_metadata, parent_pinned_skills, parent_instruction_preset) =
            self.with_state(|st| -> Result<(String, Option<Value>, Vec<String>, Option<String>)> {
                if *call_cancel.borrow() || *batch_abort.borrow() {
                    return Err(Error::new("cancelled", 499));
                }
                let parent = st.get_conversation(parent_cid).ok_or_else(|| {
                    Error::new("conversation-not-found", 404)
                        .with_details(json!({"conversationId": parent_cid}))
                })?;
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
                let parent_pinned: Vec<String> = parent["activeBinding"]["loadedSkills"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect();

                let preview_snap =
                    preview_materialize_profile(&st.skill_snapshot, child_profile, &surface_snap.skills);

                // Model `requested_skills` MUST be a subset of `parentVisibleSkills ∩ childAllowedSkillsInSnapshot`!
                if let Some(ref req) = requested_skills {
                    let mut parent_visible: HashSet<String> = st
                        .skill_snapshot
                        .allowed_skill_set_for(&ppid)
                        .into_iter()
                        .collect();
                    for s in &parent_pinned {
                        parent_visible.insert(s.clone());
                    }
                    let child_allowed = preview_snap.allowed_skill_set_for(&opts.profile_id);
                    for s in req {
                        if !is_valid_skill_id(s)
                            || !parent_visible.contains(s)
                            || !child_allowed.contains(s.as_str())
                            || !preview_snap.skills.contains_key(s)
                        {
                            return Err(Error::new("skill-not-allowed", 400).with_details(json!({
                                "skillId": s,
                                "profileId": opts.profile_id,
                            })));
                        }
                    }
                }

                self.conversations().prepare_conversation_locked(
                    st,
                    &opts,
                    &preview_snap,
                    true,
                    rem_cap,
                    allow_ask_override,
                )?;
                st.pending_spawn_ids.insert(child_cid.clone());
                st.pending_spawn_profiles
                    .insert(child_cid.clone(), opts.profile_id.clone());
                *st.pending_spawn_counts_by_parent
                    .entry(parent_cid.to_owned())
                    .or_insert(0) += 1;
                let pmeta = parent.get("metadata").filter(|v| v.is_object()).cloned();
                let ppreset = parent["activeBinding"]["instructionPreset"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                Ok((ppid, pmeta, parent_pinned, ppreset))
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
                parent_metadata: parent_metadata.clone(),
                parent_pinned_skills,
                parent_instruction_preset,
                child_conversation_id: child_cid.clone(),
                profile_id: opts.profile_id.clone(),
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
                }
            }
        } else {
            opts.metadata = parent_metadata;
        }

        // Phase 2 (short commit lock, ZERO .await):
        // Re-verify parent & live surface/skills.json, incrementally materialize child profile,
        // recompute live base skills or validate host skills override, write initial TaskBoard + commit!
        let (rec, launch_child) =
            self.with_state(|st| -> Result<(Value, Option<(String, String)>)> {
                if *call_cancel.borrow() || *batch_abort.borrow() {
                    return Err(Error::new("cancelled", 499));
                }
                let parent = st
                    .get_conversation(parent_cid)
                    .ok_or_else(|| Error::new("cancelled", 499))?;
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

                // Preview materialization on LIVE `st.skill_snapshot` & LIVE `surface_snap.skills`
                let candidate_snap = preview_materialize_profile(
                    &st.skill_snapshot,
                    child_profile,
                    &surface_snap.skills,
                );
                let child_allowed_live = candidate_snap.allowed_skill_set_for(&opts.profile_id);
                let live_parent_pinned: Vec<String> = parent["activeBinding"]["loadedSkills"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect();

                let final_skills: Vec<String> = if let Some(ref host_skills) = host_skills_override {
                    let mut seen = HashSet::new();
                    let mut out = Vec::with_capacity(host_skills.len());
                    for s in host_skills {
                        if !is_valid_skill_id(s)
                            || !child_allowed_live.contains(s.as_str())
                            || !candidate_snap.skills.contains_key(s)
                        {
                            return Err(Error::new("skill-not-allowed", 400).with_details(json!({
                                "skillId": s,
                                "profileId": opts.profile_id,
                            })));
                        }
                        if seen.insert(s.clone()) {
                            out.push(s.clone());
                        }
                    }
                    out
                } else {
                    // Re-validate `requested_skills` against LIVE `parentVisible ∩ childAllowedInSnapshot`
                    if let Some(ref req) = requested_skills {
                        let mut parent_visible_live: HashSet<String> = candidate_snap
                            .allowed_skill_set_for(parent_pk)
                            .into_iter()
                            .collect();
                        for s in &live_parent_pinned {
                            parent_visible_live.insert(s.clone());
                        }
                        for s in req {
                            if !is_valid_skill_id(s)
                                || !parent_visible_live.contains(s)
                                || !child_allowed_live.contains(s.as_str())
                                || !candidate_snap.skills.contains_key(s)
                            {
                                return Err(Error::new("skill-not-allowed", 400).with_details(json!({
                                    "skillId": s,
                                    "profileId": opts.profile_id,
                                })));
                            }
                        }
                    }
                    let mut seen = HashSet::new();
                    let mut base = Vec::new();
                    // 1. child default_skills (in live snapshot)
                    for s in candidate_snap.default_skills_for(&opts.profile_id) {
                        if child_allowed_live.contains(s.as_str())
                            && candidate_snap.skills.contains_key(&s)
                            && seen.insert(s.clone())
                        {
                            base.push(s);
                        }
                    }
                    // 2. inherit_skills == Intersect => parentPinnedSkills ∩ childAllowedLive
                    if parent_profile
                        .delegation
                        .as_ref()
                        .is_some_and(|d| d.inherit_skills == InheritSkillsMode::Intersect)
                    {
                        for s in &live_parent_pinned {
                            if child_allowed_live.contains(s.as_str())
                                && candidate_snap.skills.contains_key(s)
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
                    &candidate_snap,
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

                // All validations passed: materialize child profile on disk if missing from snapshot!
                if let Some(next_snap) = materialize_profile_into_snapshot(
                    &st.skill_snapshot,
                    child_profile,
                    &surface_snap.skills,
                    self.data_dir(),
                    self.skills_path(),
                )? {
                    st.skill_snapshot = next_snap;
                }

                let mut changes = Vec::new();
                if let Some(board_rec) = initial_board {
                    changes.push(task_board_change(board_rec));
                }
                let mut child_launch = None;
                if let Some(init_msg) = args["initialMessage"]
                    .as_str()
                    .filter(|s| !s.is_empty())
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
                            "content": init_msg,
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
                    child_launch = Some((child_tid, child_rid));
                }
                changes.push(conversation_change(conv_rec.clone()));
                self.core
                    .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                st.commit_changes(&changes)?;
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
            "depth": rec["depth"],
            "remainingDepth": rec["remainingDepth"],
        });
        if let Some(tid) = launched_turn_id {
            out["turnId"] = json!(tid);
        }
        if let Some(m) = rec.get("metadata").filter(|v| v.is_object()) {
            out["metadata"] = m.clone();
        }
        Ok(out)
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
            let mut out = json!({
                "conversationId": cid,
                "parentId": conv["parentId"],
                "profileKey": conv["profileKey"],
                "retention": conv["retention"],
                "lifecycle": conv["lifecycle"],
                "messageCount": conv["messageCount"],
            });
            if let Some(pr) = conv.get("pauseReason").filter(|v| !v.is_null()) {
                out["pauseReason"] = pr.clone();
            }
            if let Some(pn) = conv.get("pauseNote").filter(|v| !v.is_null()) {
                out["pauseNote"] = pn.clone();
            }
            if let Some(ref lt) = last_turn {
                out["lastTurnStatus"] = lt["status"].clone();
                if lt["status"].as_str() == Some("completed") {
                    out["lastOutput"] = lt["output"].clone();
                    out["lastTurnOutput"] = lt["output"].clone();
                }
            }
            let snap = self.surface_snapshot();
            let caller_prof = st
                .get_conversation(caller_id)
                .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                .and_then(|pk| snap.profiles.get(&pk));
            let target_prof = conv["profileKey"]
                .as_str()
                .and_then(|pk| snap.profiles.get(pk));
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
    pub(crate) fn wake_peer_locked(
        self: &Arc<Self>,
        st: &mut SessionState,
        target_id: &str,
        _mode: &str,
    ) -> bool {
        let Some(conv) = st.get_conversation(target_id) else {
            return false;
        };
        let lc = conv["lifecycle"].as_str().unwrap_or_default();
        if matches!(lc, "closed" | "paused") {
            return false;
        }
        let drv = self.driver_for(target_id);
        if lc == "idle" && !drv.is_running() {
            let stamp = now();
            let turn_id = new_ref();
            let req_id = format!("inbox_{}", &new_ref()[..12]);
            let mut upd = conv;
            upd["lifecycle"] = json!("active");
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
                drv.start_turn(turn_id, req_id, true, None);
                return true;
            }
            return false;
        }
        if drv.is_running() {
            drv.notify_boundary();
            return true;
        }
        false
    }

    // ==================== Idle & Close ====================

}
