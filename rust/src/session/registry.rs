//! Conversation tree registry: topology creation, reparenting, single foreground focus,
//! child spawning reservation, peer wake, and observation snapshots.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::definitions::profile::valid_conversation_id;
use crate::definitions::{
    RESERVED_TOOL_NAMES, ToolPoolMode,
    valid_tool_group_pattern, valid_tool_name,
};
use crate::errors::{Error, Result};
use crate::records::binding::{BINDING_KEY, binding_record};
use crate::records::conversation::{
    CONVERSATION_PREFIX, ConversationToolPool, SESSION_META_KEY, conversation_change, load_conversation_turns, message_change, session_meta_change,
    turn_change,
};
use crate::records::task_board::{build_initial_task_board, load_task_board, task_board_change};
use crate::runtime::context::selection::validate_model_for_profile;
use crate::runtime::taskboard::can_read_conversation_task_board;
use crate::runtime::tools::registry::{
    child_cap_tools, conversation_pool_boundary_tools, parent_group_patterns,
    parent_static_boundary, parse_conversation_tool_pool,
};
use crate::definitions::ResolveSpawnMetadataContext;
use crate::session::session::{Session, SessionState};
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
                .records()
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
                .records()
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
        self.session
            .with_state(|st| Ok(children_of_in_records(st.journal.records(), parent_id, include_closed)))
    }

    pub fn is_descendant(&self, ancestor_id: &str, target_id: &str) -> Result<bool> {
        self.session
            .with_state(|st| Ok(is_descendant_in_records(st.journal.records(), ancestor_id, target_id)))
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
                .records()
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
            Error::new("unknown-profile", 404).with_details(json!({"profileId": opts.profile_id}))
        })?;
        if profile.task_board.is_none()
            && opts.initial_tasks.as_ref().is_some_and(|t| !t.is_empty())
        {
            return Err(Error::new("invalid-input", 400).with_details(json!({
                "field": "initialTasks",
                "reason": "task-board-disabled",
            })));
        }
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
                Error::new("unknown-profile", 404).with_details(json!({"profileId": parent_pk}))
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
                let non_closed = children_of_in_records(st.journal.records(), parent_id, false)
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
        // `activeBinding.tools` is omitted by default (follows `toolPool`).
        let mut active_binding = json!({
            "model": chosen_model,
            "instructions": opts.instructions.clone().unwrap_or_else(|| profile.instructions.clone()),
            "allowAskUser": allow_ask,
            "loadedSkills": [],
        });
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
            .records()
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

    pub(crate) fn append_expanded_binding_if_needed(
        &self,
        st: &crate::session::session::SessionState,
        new_profile_id: &str,
        stamp: &str,
        changes: &mut Vec<Value>,
    ) {
        let root_pid = st
            .journal
            .records()
            .get(SESSION_META_KEY)
            .and_then(|m| m["rootProfileId"].as_str())
            .unwrap_or_default()
            .to_owned();
        let mut existing_profiles: HashSet<String> = st
            .journal
            .records()
            .iter()
            .filter(|(k, v)| k.starts_with(CONVERSATION_PREFIX) && v.is_object())
            .filter_map(|(_, v)| v["profileKey"].as_str().map(str::to_owned))
            .collect();
        if existing_profiles.insert(new_profile_id.to_owned()) {
            let mut sorted: Vec<String> = existing_profiles.into_iter().collect();
            sorted.sort();
            let new_hash = self.session.compute_impl_hash(&root_pid, &sorted);
            changes.push(json!({"id": BINDING_KEY, "value": binding_record(&new_hash, stamp)}));
        }
    }

    pub(crate) async fn create_internal(
        &self,
        opts: CreateConversationOptions,
        from_delegation: bool,
    ) -> Result<ConversationHandle> {
        self.session.ensure_compatible()?;

        let cid = self.session.with_state(|st| -> Result<String> {
            let conv_rec =
                self.prepare_conversation_locked(st, &opts, from_delegation, None, None)?;
            let cid = conv_rec["conversationId"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let stamp = conv_rec["createdAt"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let profile = self.session.get_profile(&opts.profile_id)?;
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
            self.append_expanded_binding_if_needed(st, &opts.profile_id, &stamp, &mut changes);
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
            let records = st.journal.records();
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
        let rem_cap = args["remainingDepth"].as_u64();
        let allow_ask_override = args["allowAskUser"].as_bool();

        // Phase 1 (short commit lock, ZERO .await): dry-run validate topology & delegation + reserve ID & child slot!
        let (parent_profile_id, parent_metadata) =
            self.with_state(|st| -> Result<(String, Option<Value>)> {
                if *call_cancel.borrow() || *batch_abort.borrow() {
                    return Err(Error::new("cancelled", 499));
                }
                let parent = st.get_conversation(parent_cid).ok_or_else(|| {
                    Error::new("conversation-not-found", 404)
                        .with_details(json!({"conversationId": parent_cid}))
                })?;
                let active_tid = load_conversation_turns(st.journal.records(), parent_cid)
                    .into_iter()
                    .rev()
                    .find(|t| t["status"].as_str() == Some("running"))
                    .and_then(|t| t["turnId"].as_str().map(str::to_owned));
                if parent["lifecycle"].as_str() != Some("active")
                    || active_tid.as_deref() != Some(parent_turn_id)
                {
                    return Err(Error::new("cancelled", 499));
                }
                self.conversations().prepare_conversation_locked(
                    st,
                    &opts,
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
                let ppid = parent["profileKey"].as_str().unwrap_or_default().to_owned();
                let pmeta = parent.get("metadata").filter(|v| v.is_object()).cloned();
                Ok((ppid, pmeta))
            })?;

        let mut guard = SpawnReservationGuard {
            session: self,
            parent_cid: parent_cid.to_owned(),
            child_cid: child_cid.clone(),
            active: true,
        };

        // Outside commit lock: invoke optional host `resolve_spawn_metadata` hook racing with cancellation!
        if let Some(hook) = self.core.resolve_spawn_metadata() {
            let mut cc_rx = call_cancel.clone();
            let mut ba_rx = batch_abort.clone();
            if *cc_rx.borrow() || *ba_rx.borrow() {
                return Err(Error::new("cancelled", 499));
            }
            let ctx = ResolveSpawnMetadataContext {
                session_id: self.session_id().to_owned(),
                parent_conversation_id: parent_cid.to_owned(),
                parent_profile_id,
                parent_metadata,
                child_conversation_id: child_cid.clone(),
                profile_id: opts.profile_id.clone(),
            };
            let hook_res = tokio::select! {
                res = hook(ctx) => res,
                _ = async {
                    while !*cc_rx.borrow_and_update() {
                        if cc_rx.changed().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    }
                } => return Err(Error::new("cancelled", 499)),
                _ = async {
                    while !*ba_rx.borrow_and_update() {
                        if ba_rx.changed().await.is_err() {
                            std::future::pending::<()>().await;
                        }
                    }
                } => return Err(Error::new("cancelled", 499)),
            }?;
            match hook_res {
                Some(m) => {
                    if !m.is_object() || m.to_string().len() > 16_384 {
                        return Err(Error::new("invalid-input", 400)
                            .with_details(json!({"field": "metadata"})));
                    }
                    opts.metadata = Some(m);
                }
                None => {
                    opts.metadata = None;
                }
            }
        } else {
            opts.metadata = parent_metadata;
        }

        // Phase 2 (short commit lock, ZERO .await): re-verify parent still active on same turn, commit child + optional initial turn!
        let (rec, launch_child) =
            self.with_state(|st| -> Result<(Value, Option<(String, String)>)> {
                if *call_cancel.borrow() || *batch_abort.borrow() {
                    return Err(Error::new("cancelled", 499));
                }
                let parent = st
                    .get_conversation(parent_cid)
                    .ok_or_else(|| Error::new("cancelled", 499))?;
                let active_tid = load_conversation_turns(st.journal.records(), parent_cid)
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

                let mut changes = Vec::new();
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
                self.conversations().append_expanded_binding_if_needed(
                    st,
                    &opts.profile_id,
                    &stamp,
                    &mut changes,
                );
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
            Ok(children_of_in_records(st.journal.records(), caller_id, true)
                .into_iter()
                .filter_map(|c| c["conversationId"].as_str().map(str::to_owned))
                .collect())
        })
        .unwrap_or_default()
    }

    pub(crate) fn snapshot_observe_item(&self, caller_id: &str, cid: &str) -> Option<Value> {
        self.with_state(|st| {
            let records = st.journal.records();
            let Some(conv) = st.get_conversation(cid) else {
                return Ok(None);
            };
            let turns = load_conversation_turns(records, cid);
            let last_turn = turns.last();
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
            if let Some(lt) = last_turn {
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
            let can_see_board = can_read_conversation_task_board(
                caller_id,
                cid,
                caller_prof,
                target_prof,
                |anc, tgt| is_descendant_in_records(records, anc, tgt),
            );
            if can_see_board
                && let Some(board) = load_task_board(records, cid)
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
