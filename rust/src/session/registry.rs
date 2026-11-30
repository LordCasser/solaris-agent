//! ConversationHandle and ConversationRegistry enforcing topology, toolPool, and reparent invariants.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::sync::Arc;

use serde_json::{Value, json};

use crate::core::execution::compaction::CompactOptions;
use crate::core::model::selection::validate_model_for_profile;
use crate::core::sideband::SidebandOptions;
use crate::core::surface::views::{project_conversation_activity, project_last_response};
use crate::core::tool::registry::{
    child_cap_tools, conversation_pool_boundary_tools, parent_group_patterns,
    parent_static_boundary, parse_conversation_tool_pool,
};
use crate::definitions::profile::valid_conversation_id;
use crate::definitions::{
    ContentPart, RESERVED_TOOL_NAMES, SidebandToolsMode, ToolPoolMode, valid_tool_group_pattern,
    valid_tool_name,
};
use crate::errors::{Error, Result};
use crate::records::binding::{BINDING_KEY, binding_record};
use crate::records::conversation::{
    CONVERSATION_PREFIX, ConversationToolPool, SESSION_META_KEY, conversation_change,
    session_meta_change,
};
use crate::records::task_board::{build_initial_task_board, task_board_change};
use crate::server::surface::{
    EffectiveSurface, SessionToolEntry, ToolListFilter, intersect_group_patterns,
};
use crate::session::directive::DirectiveOptions;
use crate::session::{PostEventOptions, Session};
use crate::util::ids::new_ref;
use crate::util::time::now;

/// Options for read-only [`ConversationHandle::probe_with`] inspection.
#[derive(Clone, Debug, Default)]
pub struct ProbeOptions {
    pub prompt: String,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub output_schema: Option<Value>,
    pub tools_mode: Option<SidebandToolsMode>,
}

impl ProbeOptions {
    pub fn new(prompt: impl Into<String>) -> Self {
        Self {
            prompt: prompt.into(),
            ..Default::default()
        }
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    pub fn with_effort(mut self, effort: impl Into<String>) -> Self {
        self.effort = Some(effort.into());
        self
    }

    pub fn with_output_schema(mut self, schema: Value) -> Self {
        self.output_schema = Some(schema);
        self
    }

    pub fn with_tools_mode(mut self, tools_mode: SidebandToolsMode) -> Self {
        self.tools_mode = Some(tools_mode);
        self
    }
}

#[derive(Clone, Debug, Default)]
pub struct CreateConversationOptions {
    pub profile_id: String,
    pub parent_id: Option<String>,
    pub conversation_id: Option<String>,
    pub retention: Option<String>,
    pub tools: Option<Vec<String>>,
    /// Optional explicit host-defined tool pool (ignored on `conversation_spawn` delegation,
    /// which always enforces strict monotonic convergence from parent's toolPool boundary).
    pub tool_pool: Option<ConversationToolPool>,
    pub model: Option<String>,
    pub instructions: Option<String>,
    pub metadata: Option<Value>,
    pub initial_tasks: Option<Vec<Value>>,
}

impl CreateConversationOptions {
    pub fn new(profile_id: impl Into<String>) -> Self {
        Self {
            profile_id: profile_id.into(),
            ..Default::default()
        }
    }
}

/// Public handle bound to one `conversationId` inside a `Session`.
#[derive(Clone)]
pub struct ConversationHandle {
    session: Arc<Session>,
    id: String,
}

impl std::fmt::Debug for ConversationHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConversationHandle")
            .field("id", &self.id)
            .finish()
    }
}

impl ConversationHandle {
    pub(crate) fn new(session: Arc<Session>, id: String) -> Self {
        Self { session, id }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn record(&self) -> Result<Value> {
        self.session.with_state(|st| {
            st.get_conversation(&self.id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": self.id}))
            })
        })
    }

    pub fn messages(&self) -> Result<Vec<Value>> {
        self.session.messages(Some(&self.id))
    }

    pub fn turns(&self) -> Result<Vec<Value>> {
        self.session.turns(Some(&self.id))
    }

    pub fn activity(&self) -> Result<Value> {
        let phase = self.session.driver_phase(&self.id);
        self.session.with_state(|st| {
            Ok(project_conversation_activity(
                st.journal.records(),
                &self.id,
                phase.as_deref(),
            ))
        })
    }

    pub fn context(&self) -> Result<Value> {
        self.session.context(Some(&self.id))
    }

    pub fn context_budget(&self) -> Result<Value> {
        self.session.context_budget(Some(&self.id))
    }

    pub fn response(&self) -> Result<Option<Value>> {
        self.session
            .with_state(|st| Ok(project_last_response(st.journal.records(), &self.id)))
    }

    pub fn task_board(&self) -> Result<Option<Value>> {
        self.session.task_board(Some(&self.id))
    }

    pub fn list_tools(&self, filter: Option<ToolListFilter>) -> Result<Vec<SessionToolEntry>> {
        self.session.list_tools(Some(&self.id), filter)
    }

    pub async fn submit(&self, content: &str, request_id: Option<&str>) -> Result<Value> {
        self.session
            .submit(content, Some(&self.id), request_id)
            .await
    }

    pub async fn submit_parts(
        &self,
        content: Vec<ContentPart>,
        request_id: Option<&str>,
    ) -> Result<Value> {
        self.session
            .submit_parts(content, Some(&self.id), request_id)
            .await
    }

    pub async fn post_event(&self, mut opts: PostEventOptions) -> Result<Value> {
        opts.conversation_id = Some(self.id.clone());
        self.session.post_event(opts).await
    }

    pub async fn directive(
        &self,
        control: &str,
        behaviors: Vec<Value>,
        mut options: DirectiveOptions,
    ) -> Result<Value> {
        options.conversation_id = Some(self.id.clone());
        self.session.directive(control, behaviors, options).await
    }

    pub async fn cancel(
        &self,
        cascade_children: bool,
        request_id: Option<&str>,
    ) -> Result<Value> {
        self.session
            .cancel_conversation(&self.id, cascade_children, request_id)
            .await
    }

    pub async fn resume(&self) -> Result<Value> {
        self.session.resume(Some(&self.id)).await
    }

    pub async fn compact(&self, options: Option<CompactOptions>) -> Result<Option<Value>> {
        self.session.compact(Some(&self.id), options).await
    }

    pub async fn sideband(&self, opts: SidebandOptions) -> Result<Option<Value>> {
        self.session.run_sideband_for(&self.id, opts).await
    }

    /// Pure read-only sideband inspection (zero writeback).
    pub async fn probe(
        &self,
        prompt: &str,
        model: Option<String>,
        effort: Option<String>,
        output_schema: Option<Value>,
    ) -> Result<Option<Value>> {
        self.probe_with(ProbeOptions {
            prompt: prompt.to_owned(),
            model,
            effort,
            output_schema,
            tools_mode: None,
        })
        .await
    }

    /// Pure read-only sideband inspection supporting configurable `tools_mode` (`Inherit | Disabled`).
    pub async fn probe_with(&self, probe: ProbeOptions) -> Result<Option<Value>> {
        let mut opts = SidebandOptions::new(probe.prompt);
        opts.purpose = "probe".to_owned();
        opts.model = probe.model;
        opts.effort = probe.effort;
        opts.output_schema = probe.output_schema;
        if let Some(tm) = probe.tools_mode {
            opts.tools_mode = tm;
        }
        opts.on_complete = None;
        self.session.run_sideband_for(&self.id, opts).await
    }

    pub async fn close(&self) -> Result<Value> {
        self.session.conversations().close(&self.id).await
    }
}

/// Pure helper: list children of `parent_id` directly from journal records.
pub(crate) fn children_of_in_records(
    records: &BTreeMap<String, Value>,
    parent_id: &str,
    include_closed: bool,
) -> Vec<Value> {
    let mut out = Vec::new();
    for (k, val) in records {
        if k.starts_with(CONVERSATION_PREFIX)
            && val.is_object()
            && val["parentId"].as_str() == Some(parent_id)
            && (include_closed || val["lifecycle"].as_str() != Some("closed"))
        {
            out.push(val.clone());
        }
    }
    out
}

/// Pure helper: true iff `target_id` is a STRICT descendant of `ancestor_id`.
pub(crate) fn is_descendant_in_records(
    records: &BTreeMap<String, Value>,
    ancestor_id: &str,
    target_id: &str,
) -> bool {
    if ancestor_id == target_id {
        return false;
    }
    let mut cur = records
        .get(&format!("{CONVERSATION_PREFIX}{target_id}"))
        .filter(|v| v.is_object());
    let mut seen: HashSet<String> = HashSet::new();
    while let Some(rec) = cur {
        let Some(pid) = rec["parentId"].as_str() else {
            return false;
        };
        if pid == ancestor_id {
            return true;
        }
        if !seen.insert(pid.to_owned()) {
            return false;
        }
        cur = records
            .get(&format!("{CONVERSATION_PREFIX}{pid}"))
            .filter(|v| v.is_object());
    }
    false
}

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
