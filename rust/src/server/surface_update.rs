//! Atomic `AgentServer::update_surface` orchestration: strict deadlock-free lock order
//! (`update_mutex -> lifecycle -> ascending Session.state -> brief surface.write()`), O(1)
//! `surface_shrunk` fast path, zero-pread active-branch + pending-work referential integrity
//! validation (including `pending_spawn_profiles` and `pending_spawn_models`), handler-identity
//! decoupling & `retired` drain, zero-disk-write live memory skills swap with `skills_changed`
//! WatchStream diffing, and `Weak`-backed `ServerSkillSink`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::pin::pin;
use std::sync::{Arc, Mutex, RwLock, Weak};

use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::definitions::provider::lookup_catalog_model;
use crate::definitions::skill::SkillDefinition;
use crate::definitions::{
    BoxFuture, DEFAULT_TOOL_GROUP, ProfileDefinition, ToolDefinition, valid_tool_group,
};
use crate::errors::{Error, Result};
use crate::records::binding::{BINDING_KEY, binding_record};
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, load_compaction_view, parse_pending_directive_key,
};
use crate::runtime::tools::registry::{
    ConversationToolsSnapshot, compute_tools_changed_event, evaluate_conversation_tools,
};
use crate::session::Session;
use crate::surface::skills::{diff_skill_descriptor_maps, visible_skill_descriptors};
use crate::surface::{
    EffectiveSurface, HostSurfaceSnapshot, InFlightToolTracker, SkillSurfaceApplyResult,
    SkillSurfaceSink, ToolGroupUpdate, UpdateSurfacePatch, UpdateSurfaceResult,
    build_surface_snapshot, canonical_surface_descriptor, check_not_reentrant,
    collect_retired_tool_targets, surface_handlers_equal,
};
use crate::util::time::now;

use super::agent_server::AgentServer;
use super::lifecycle::{ServerLifecycle, SurfaceUpdateGuard};

/// Return `true` iff `candidate` removes or narrows any profile, catalog model, surviving
/// profile `models.allowed` set, `instruction_presets` key, or `settle_presets` key relative
/// to `old_snap`. Purely additive / non-shrinking updates take an O(1) fast path skipping open
/// session scanning.
fn surface_shrunk(old_snap: &HostSurfaceSnapshot, candidate: &HostSurfaceSnapshot) -> bool {
    for (pid, old_prof) in &old_snap.profiles {
        let Some(new_prof) = candidate.profiles.get(pid) else {
            return true;
        };
        let old_allowed: BTreeSet<&str> = match &old_prof.models.allowed {
            Some(list) => list.iter().map(String::as_str).collect(),
            None => std::iter::once(old_prof.models.default.as_str()).collect(),
        };
        let new_allowed: BTreeSet<&str> = match &new_prof.models.allowed {
            Some(list) => list.iter().map(String::as_str).collect(),
            None => std::iter::once(new_prof.models.default.as_str()).collect(),
        };
        if old_allowed.iter().any(|m| !new_allowed.contains(m)) {
            return true;
        }
        if old_prof
            .instruction_presets
            .keys()
            .any(|k| !new_prof.instruction_presets.contains_key(k))
        {
            return true;
        }
        if old_prof
            .settle_presets
            .keys()
            .any(|k| !new_prof.settle_presets.contains_key(k))
        {
            return true;
        }
    }
    for (prov_id, prov) in &old_snap.providers {
        if let Some(models) = prov["models"].as_array() {
            for m in models {
                if let Some(mid) = m["id"].as_str()
                    && !mid.is_empty()
                {
                    let mkey = format!("{prov_id}/{mid}");
                    if lookup_catalog_model(&candidate.providers, &mkey).is_err() {
                        return true;
                    }
                }
            }
        }
    }
    false
}

/// Shared synchronization handles backing [`AgentServer::update_surface`] and the `Weak`-backed
/// [`ServerSkillSink`] registered on a bound [`crate::SkillLoader`].
pub(super) struct SurfaceCoordinator {
    pub(super) surface: Arc<RwLock<Arc<HostSurfaceSnapshot>>>,
    pub(super) update_mutex: tokio::sync::Mutex<()>,
    pub(super) in_flight_tools: Arc<InFlightToolTracker>,
    pub(super) open_sessions: Arc<Mutex<HashMap<String, Arc<Session>>>>,
    pub(super) lifecycle: Arc<Mutex<ServerLifecycle>>,
    pub(super) lifecycle_notify: Arc<Notify>,
}

/// Non-owning `Weak`-backed L5 implementation of L3 [`SkillSurfaceSink`].
/// Guarantees zero `Arc` reference cycles between `AgentServer` and `SkillLoader`.
pub(super) struct ServerSkillSink {
    coordinator: Weak<SurfaceCoordinator>,
}

impl ServerSkillSink {
    pub(super) fn new(coordinator: Weak<SurfaceCoordinator>) -> Arc<dyn SkillSurfaceSink> {
        Arc::new(Self { coordinator })
    }
}

impl SkillSurfaceSink for ServerSkillSink {
    fn assert_not_reentrant(&self) -> Result<()> {
        check_not_reentrant()
    }

    fn apply_skills(
        &self,
        skills: Vec<SkillDefinition>,
    ) -> BoxFuture<Result<SkillSurfaceApplyResult>> {
        let Some(coord) = self.coordinator.upgrade() else {
            return Box::pin(async { Err(Error::new("server-closed", 503)) });
        };
        Box::pin(async move {
            let res = coord
                .update_surface_internal(UpdateSurfacePatch::new().with_skills(skills))
                .await?;
            Ok(SkillSurfaceApplyResult {
                changed: res.changed,
                generation: res.generation,
            })
        })
    }
}

impl SurfaceCoordinator {
    fn surface_snapshot(&self) -> Arc<HostSurfaceSnapshot> {
        Arc::clone(&self.surface.read().unwrap_or_else(|e| e.into_inner()))
    }

    fn ensure_open(&self) -> Result<()> {
        if self
            .lifecycle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .closed
        {
            return Err(Error::new("server-closed", 503));
        }
        Ok(())
    }

    pub(super) async fn update_surface_internal(
        &self,
        patch: UpdateSurfacePatch,
    ) -> Result<UpdateSurfaceResult> {
        check_not_reentrant()?;
        self.ensure_open()?;

        let _upd_mutex = self.update_mutex.lock().await;

        // Acquire `surface_updating = true` and drain all concurrently opening sessions.
        let _upd_guard = {
            let mut lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
            if lc.closed {
                return Err(Error::new("server-closed", 503));
            }
            lc.surface_updating = true;
            lc.active_ops += 1;
            SurfaceUpdateGuard {
                lifecycle: &self.lifecycle,
                notify: &self.lifecycle_notify,
            }
        };
        loop {
            let mut notified = pin!(self.lifecycle_notify.notified());
            notified.as_mut().enable();
            let ready = {
                let lc = self.lifecycle.lock().unwrap_or_else(|e| e.into_inner());
                if lc.closed {
                    return Err(Error::new("server-closed", 503));
                }
                lc.opening_sessions == 0
            };
            if ready {
                break;
            }
            notified.await;
        }

        // Snapshot open sessions sorted strictly in ascending ASCII `session_id` order,
        // then drop `open_sessions` lock BEFORE acquiring any `Session.state` lock!
        let mut sessions_sorted: Vec<(String, Arc<Session>)> = {
            let open = self
                .open_sessions
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            open.iter()
                .filter(|(_, s)| !s.is_closing())
                .map(|(id, s)| (id.clone(), Arc::clone(s)))
                .collect()
        };
        sessions_sorted.sort_by(|a, b| a.0.cmp(&b.0));

        // Lock all open sessions' commit mutexes in ascending `session_id` order.
        let mut locked_sessions: Vec<(
            &str,
            &Arc<Session>,
            std::sync::MutexGuard<'_, crate::runtime::host::SessionState>,
        )> = Vec::with_capacity(sessions_sorted.len());
        for (sid, sess) in &sessions_sorted {
            let guard = sess.lock_state_raw();
            if guard.closed || sess.is_closing() {
                drop(guard);
                continue;
            }
            locked_sessions.push((sid.as_str(), sess, guard));
        }

        let old_snap = self.surface_snapshot();

        // Validate & assemble candidate snapshot on a copy without mutating `self.surface`.
        let next_providers: Vec<Value> = match patch.providers {
            Some(p) => p,
            None => old_snap.providers.values().cloned().collect(),
        };
        let next_profiles: Vec<ProfileDefinition> = match patch.profiles {
            Some(p) => p,
            None => old_snap.profiles.values().cloned().collect(),
        };
        let next_default_profile_id: Option<String> = match patch.default_profile_id {
            Some(opt) => opt,
            None => old_snap.default_profile_id.clone(),
        };
        let next_static_reg_tools: Vec<ToolDefinition> = match patch.registered_tools {
            Some(t) => t,
            None => old_snap.static_registered_tools.values().cloned().collect(),
        };
        let mut next_raw_groups: BTreeMap<String, ToolGroupUpdate> = old_snap
            .tool_groups
            .iter()
            .map(|(gid, grp)| {
                (
                    gid.clone(),
                    ToolGroupUpdate {
                        tools: grp.tools.values().cloned().collect(),
                        kind: Some(grp.kind.clone()),
                        delivery: grp.delivery,
                        enabled: Some(grp.enabled),
                    },
                )
            })
            .collect();
        if let Some(delta_groups) = patch.tool_groups {
            for (gid, opt_upd) in delta_groups {
                if gid == DEFAULT_TOOL_GROUP || !valid_tool_group(&gid) {
                    return Err(Error::new("invalid-tool", 400).with_details(json!({
                        "field": "toolGroups",
                        "group": gid,
                        "reason": "invalid-group-id",
                    })));
                }
                match opt_upd {
                    None => {
                        next_raw_groups.remove(&gid);
                    }
                    Some(upd) => {
                        next_raw_groups.insert(gid, upd);
                    }
                }
            }
        }
        let next_skills: Vec<SkillDefinition> = match patch.skills {
            Some(s) => s,
            None => old_snap.skills.values().map(|ns| ns.to_definition()).collect(),
        };
        let next_workspace_instructions: Option<String> = match patch.workspace_instructions {
            Some(opt) => opt,
            None => old_snap.workspace_instructions.clone(),
        };

        let mut candidate = build_surface_snapshot(
            old_snap.generation,
            &next_providers,
            next_profiles,
            next_default_profile_id,
            old_snap.startup_mcp_tools.clone(),
            next_static_reg_tools,
            next_raw_groups,
            next_skills,
            next_workspace_instructions,
        )?;

        // v0.18.0: O(1) fast path when surface did not shrink; otherwise zero-pread active-branch
        // referential integrity check across EVERY open session's active branch (`session:meta` +
        // active `conversation:*` including closed conversations on the active branch), queued
        // `pending-directive`, and live in-flight `pending_spawn_{profiles,models}` reservations.
        // Frozen-branch entities are NOT scanned here and are gated atomically at `rewind()`.
        // Removing skills from the live memory catalog NEVER blocks update_surface!
        if surface_shrunk(&old_snap, &candidate) {
            for (sid, _, st) in &mut locked_sessions {
                let mut ref_profiles: BTreeSet<String> = BTreeSet::new();
                let mut ref_models: BTreeSet<(String, String)> = BTreeSet::new();
                let mut ref_inst_presets: BTreeSet<(String, String)> = BTreeSet::new();
                let mut ref_settle_presets: BTreeSet<(String, String)> = BTreeSet::new();
                let mut conv_profile_by_id: HashMap<String, String> = HashMap::new();

                let ws = st.journal.working_set();
                if let Some(meta) = ws.get(SESSION_META_KEY).filter(|v| v.is_object())
                    && let Some(rpid) = meta["rootProfileId"].as_str()
                    && !rpid.is_empty()
                {
                    ref_profiles.insert(rpid.to_owned());
                }
                for (id, val) in ws {
                    if !id.starts_with(CONVERSATION_PREFIX) || !val.is_object() {
                        continue;
                    }
                    let pk = val["profileKey"].as_str().unwrap_or_default();
                    if !pk.is_empty() {
                        ref_profiles.insert(pk.to_owned());
                        if let Some(cid) = val["conversationId"].as_str() {
                            conv_profile_by_id.insert(cid.to_owned(), pk.to_owned());
                        }
                    }
                    if let Some(m) = val.pointer("/activeBinding/model").and_then(Value::as_str)
                        && !m.is_empty()
                    {
                        ref_models.insert((pk.to_owned(), m.to_owned()));
                    }
                    if let Some(ip) = val
                        .pointer("/activeBinding/instructionPreset")
                        .and_then(Value::as_str)
                        && !ip.is_empty()
                    {
                        ref_inst_presets.insert((pk.to_owned(), ip.to_owned()));
                    }
                    if let Some(sp) = val
                        .pointer("/activeBinding/settlePreset")
                        .and_then(Value::as_str)
                        && !sp.is_empty()
                    {
                        ref_settle_presets.insert((pk.to_owned(), sp.to_owned()));
                    }
                }

                // Include live in-flight `conversation_spawn` target profile & model reservations!
                for pid in st.pending_spawn_profiles.values() {
                    if !pid.is_empty() {
                        ref_profiles.insert(pid.clone());
                    }
                }
                for (pk, mkey) in st.pending_spawn_models.values() {
                    if !pk.is_empty() {
                        ref_profiles.insert(pk.clone());
                    }
                    if !mkey.is_empty() {
                        ref_models.insert((pk.clone(), mkey.clone()));
                    }
                }

                // Include all queued `PendingDirective` target models and presets from working_set!
                for (id, val) in ws {
                    if let Some((cid, _)) = parse_pending_directive_key(id)
                        && val.is_object()
                        && val["status"].as_str() == Some("queued")
                    {
                        let pk = conv_profile_by_id.get(cid).cloned().unwrap_or_default();
                        if let Some(m) = val.pointer("/nextBinding/model").and_then(Value::as_str)
                            && !m.is_empty()
                        {
                            ref_models.insert((pk.clone(), m.to_owned()));
                        }
                        if let Some(behaviors) = val["behaviors"].as_array() {
                            for b in behaviors {
                                match b["type"].as_str() {
                                    Some("model") => {
                                        if let Some(m) = b["model"].as_str()
                                            && !m.is_empty()
                                        {
                                            ref_models.insert((pk.clone(), m.to_owned()));
                                        }
                                    }
                                    Some("instructions") => {
                                        if let Some(ip) = b["preset"].as_str()
                                            && !ip.is_empty()
                                        {
                                            ref_inst_presets.insert((pk.clone(), ip.to_owned()));
                                        }
                                    }
                                    Some("settlePolicy") => {
                                        if let Some(sp) = b["preset"].as_str()
                                            && !sp.is_empty()
                                        {
                                            ref_settle_presets.insert((pk.clone(), sp.to_owned()));
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                    }
                }

                for pid in &ref_profiles {
                    if old_snap.profiles.contains_key(pid) && !candidate.profiles.contains_key(pid)
                    {
                        return Err(Error::new("surface-in-use", 409).with_details(json!({
                            "sessionId": sid,
                            "profileId": pid,
                        })));
                    }
                }

                for (pk, mkey) in &ref_models {
                    if lookup_catalog_model(&old_snap.providers, mkey).is_ok()
                        && lookup_catalog_model(&candidate.providers, mkey).is_err()
                    {
                        return Err(Error::new("model-in-use", 409).with_details(json!({
                            "sessionId": sid,
                            "model": mkey,
                        })));
                    }
                    if let (Some(old_prof), Some(new_prof)) =
                        (old_snap.profiles.get(pk), candidate.profiles.get(pk))
                    {
                        let old_allowed = match &old_prof.models.allowed {
                            Some(list) => list.iter().any(|m| m == mkey),
                            None => mkey == &old_prof.models.default,
                        };
                        let new_allowed = match &new_prof.models.allowed {
                            Some(list) => list.iter().any(|m| m == mkey),
                            None => mkey == &new_prof.models.default,
                        };
                        if old_allowed && !new_allowed {
                            return Err(Error::new("model-in-use", 409).with_details(json!({
                                "sessionId": sid,
                                "profileId": pk,
                                "model": mkey,
                                "reason": "outside-profile-allowed-models",
                            })));
                        }
                    }
                }

                for (pk, ip) in &ref_inst_presets {
                    if let (Some(old_prof), Some(new_prof)) =
                        (old_snap.profiles.get(pk), candidate.profiles.get(pk))
                        && old_prof.instruction_presets.contains_key(ip)
                        && !new_prof.instruction_presets.contains_key(ip)
                    {
                        return Err(Error::new("surface-in-use", 409).with_details(json!({
                            "sessionId": sid,
                            "profileId": pk,
                            "instructionPreset": ip,
                        })));
                    }
                }

                for (pk, sp) in &ref_settle_presets {
                    if let (Some(old_prof), Some(new_prof)) =
                        (old_snap.profiles.get(pk), candidate.profiles.get(pk))
                        && old_prof.settle_presets.contains_key(sp)
                        && !new_prof.settle_presets.contains_key(sp)
                    {
                        return Err(Error::new("surface-in-use", 409).with_details(json!({
                            "sessionId": sid,
                            "profileId": pk,
                            "settlePreset": sp,
                        })));
                    }
                }
            }
        }

        // Canonical descriptor equality vs handler closure identity decoupling (design.md §4.2 #2).
        let desc_equal =
            canonical_surface_descriptor(&old_snap) == canonical_surface_descriptor(&candidate);
        let handlers_equal = desc_equal && surface_handlers_equal(&old_snap, &candidate);

        if desc_equal && handlers_equal {
            return Ok(UpdateSurfaceResult {
                generation: old_snap.generation,
                changed: false,
                retired: Box::pin(async {}),
                binding_failures: BTreeMap::new(),
            });
        }

        let changed = !desc_equal;
        let next_generation = if changed {
            old_snap.generation + 1
        } else {
            old_snap.generation
        };
        candidate.generation = next_generation;
        let new_snap = Arc::new(candidate);

        // Capture pre-update compatibility, per-conversation tool snapshots, and per-conversation
        // visible canonical skill descriptor maps BEFORE swapping surface.
        let old_eff = EffectiveSurface::from_single(Arc::clone(&old_snap));
        let new_eff = EffectiveSurface::from_single(Arc::clone(&new_snap));
        let mut pre_compatible: Vec<bool> = Vec::with_capacity(locked_sessions.len());
        let mut pre_tool_snaps: Vec<BTreeMap<String, ConversationToolsSnapshot>> =
            Vec::with_capacity(locked_sessions.len());
        let mut pre_skill_snaps: Vec<BTreeMap<String, BTreeMap<String, Vec<u8>>>> =
            Vec::with_capacity(locked_sessions.len());

        for (_, sess, st) in &locked_sessions {
            let info = sess.implementation_info_for_surface_locked(st, &old_snap);
            pre_compatible.push(info["compatible"].as_bool() == Some(true));
            if changed {
                let sess_ov = st.session_overrides();
                let mut cmap = BTreeMap::new();
                let mut smap = BTreeMap::new();
                for (k, v) in st.journal.working_set() {
                    if k.starts_with(CONVERSATION_PREFIX)
                        && v.is_object()
                        && v["lifecycle"].as_str() != Some("closed")
                        && let Some(cid) = v["conversationId"].as_str()
                        && let Some(pk) = v["profileKey"].as_str()
                    {
                        if let Some(prof) = old_snap.profiles.get(pk) {
                            let has_comp =
                                load_compaction_view(st.journal.working_set(), cid).is_some();
                            let has_bg = sess.background_tasks().has_active_for_conversation(cid);
                            let eval = evaluate_conversation_tools(
                                &old_eff,
                                prof,
                                v,
                                &sess_ov,
                                &st.memory_overrides,
                                &st.journal,
                                has_comp,
                                has_bg,
                            );
                            cmap.insert(
                                cid.to_owned(),
                                ConversationToolsSnapshot::from_assembled(&eval),
                            );
                        }
                        smap.insert(
                            cid.to_owned(),
                            visible_skill_descriptors(old_snap.profiles.get(pk), &old_snap.skills),
                        );
                    }
                }
                pre_tool_snaps.push(cmap);
                pre_skill_snaps.push(smap);
            } else {
                pre_tool_snaps.push(BTreeMap::new());
                pre_skill_snaps.push(BTreeMap::new());
            }
        }

        let retired_targets = collect_retired_tool_targets(&old_snap, &new_snap);

        // Brief leaf write lock ONLY to swap the immutable `Arc<HostSurfaceSnapshot>`.
        // NEVER acquire any session lock inside this critical section!
        {
            let mut w = self.surface.write().unwrap_or_else(|e| e.into_inner());
            *w = Arc::clone(&new_snap);
        }

        // Capture linearizable `retired` future while STILL holding all open sessions' commit locks.
        let retired = self.in_flight_tools.retire_matching(&retired_targets);

        // Post-swap per-session actions: sync BINDING_KEY advance (ONLY for previously-compatible
        // sessions!) and emit `tools_changed` + `skills_changed` watch events (zero disk writes for skills!).
        let stamp = now();
        let mut binding_failures: BTreeMap<String, String> = BTreeMap::new();

        for (idx, (sid, sess, st)) in locked_sessions.iter_mut().enumerate() {
            if pre_compatible[idx] {
                let info_after = sess.implementation_info_for_surface_locked(st, &new_snap);
                let bound_after = info_after["boundHash"].as_str();
                let avail_after = info_after["availableHash"].as_str();
                if bound_after != avail_after
                    && let Some(new_hash) = avail_after
                {
                    if let Err(err) = st.journal.append(&[json!({
                        "id": BINDING_KEY,
                        "value": binding_record(new_hash, &stamp),
                    })]) {
                        binding_failures.insert((*sid).to_owned(), err.code);
                    }
                }
            }

            if changed {
                let sess_ov = st.session_overrides();
                let before_tools = &pre_tool_snaps[idx];
                let before_skills = &pre_skill_snaps[idx];
                let mut events = Vec::new();
                for (k, v) in st.journal.working_set() {
                    if k.starts_with(CONVERSATION_PREFIX)
                        && v.is_object()
                        && v["lifecycle"].as_str() != Some("closed")
                        && let Some(cid) = v["conversationId"].as_str()
                        && let Some(pk) = v["profileKey"].as_str()
                    {
                        if let Some(prof) = new_snap.profiles.get(pk) {
                            let has_comp =
                                load_compaction_view(st.journal.working_set(), cid).is_some();
                            let has_bg = sess.background_tasks().has_active_for_conversation(cid);
                            let eval = evaluate_conversation_tools(
                                &new_eff,
                                prof,
                                v,
                                &sess_ov,
                                &st.memory_overrides,
                                &st.journal,
                                has_comp,
                                has_bg,
                            );
                            let after = ConversationToolsSnapshot::from_assembled(&eval);
                            if let Some(before) = before_tools.get(cid)
                                && let Some(ev) = compute_tools_changed_event(
                                    cid,
                                    next_generation,
                                    st.overrides_rev,
                                    before,
                                    &after,
                                )
                            {
                                events.push(ev);
                            }
                        }

                        let after_skill_map =
                            visible_skill_descriptors(new_snap.profiles.get(pk), &new_snap.skills);
                        let empty_before = BTreeMap::new();
                        let before_skill_map = before_skills.get(cid).unwrap_or(&empty_before);
                        let (added_skills, updated_skills, removed_skills) =
                            diff_skill_descriptor_maps(before_skill_map, &after_skill_map);
                        if !added_skills.is_empty()
                            || !removed_skills.is_empty()
                            || !updated_skills.is_empty()
                        {
                            events.push(json!({
                                "type": "skills_changed",
                                "conversationId": cid,
                                "generation": next_generation,
                                "addedSkills": added_skills,
                                "removedSkills": removed_skills,
                                "updatedSkills": updated_skills,
                            }));
                        }
                    }
                }
                if !events.is_empty() {
                    st.event_sink.emit_many(events);
                }
            }
        }

        drop(locked_sessions);
        for (_, sess) in &sessions_sorted {
            sess.notify_state_change();
        }

        Ok(UpdateSurfaceResult {
            generation: next_generation,
            changed,
            retired,
            binding_failures,
        })
    }
}

impl AgentServer {
    /// Single atomic hot-update entry point for providers, profiles, default_profile_id,
    /// core `registered_tools`, dynamic `tool_groups`, `skills` (when NOT bound to a
    /// [`crate::SkillLoader`]), and `workspace_instructions`.
    ///
    /// Returns `409 skill-loader-managed` if this server is bound to a [`crate::SkillLoader`]
    /// and `patch.skills.is_some()`.
    pub async fn update_surface(&self, patch: UpdateSurfacePatch) -> Result<UpdateSurfaceResult> {
        check_not_reentrant()?;
        self.ensure_open()?;
        if self.skill_loader.is_some() && patch.skills.is_some() {
            return Err(Error::new("skill-loader-managed", 409));
        }
        self.coordinator.update_surface_internal(patch).await
    }
}
