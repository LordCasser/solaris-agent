//! Atomic `AgentServer::update_surface` orchestration: strict deadlock-free lock order
//! (`update_mutex -> lifecycle -> ascending Session.state -> brief surface.write()`), full-branch
//! integrity validation, handler-identity decoupling & `retired` drain, and 2-phase atomic skills refresh.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::definitions::provider::lookup_catalog_model;
use crate::definitions::{
    DEFAULT_TOOL_GROUP, ProfileDefinition, ToolDefinition, valid_tool_group,
};
use crate::errors::{Error, Result};
use crate::records::binding::{BINDING_KEY, binding_record};
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, load_compaction_view,
    parse_pending_directive_key,
};
use crate::runtime::tools::registry::{
    ConversationToolsSnapshot, compute_tools_changed_event, evaluate_conversation_tools,
};
use crate::session::Session;
use crate::surface::skills::{
    collect_skill_snapshot_strict, commit_staged_skill_snapshot,
    stage_skill_snapshot_tmp,
};
use crate::surface::{
    EffectiveSurface, ToolGroupUpdate, UpdateSurfacePatch, UpdateSurfaceResult,
    build_surface_snapshot,
    canonical_surface_descriptor, check_not_reentrant, collect_retired_tool_targets,
    surface_handlers_equal,
};
use crate::util::time::now;

use super::agent_server::AgentServer;
use super::lifecycle::SurfaceUpdateGuard;

impl AgentServer {
    /// Single atomic hot-update entry point for providers, profiles, default_profile_id,
    /// core `registered_tools`, dynamic `tool_groups`, `workspace_instructions`, and optional
    /// two-phase `refresh_open_session_skills`.
    ///
    /// Strict deadlock-free lock order:
    /// `update_mutex` -> `lifecycle` (`surface_updating = true`, wait `opening_sessions == 0`)
    /// -> snapshot open sessions & drop `lifecycle` -> acquire all open sessions' `Session.state`
    /// in ascending `session_id` order -> validate & stage skills -> brief `surface.write()` swap
    /// (never acquiring any session lock inside write lock!) -> sync `BINDING_KEY` for compatible
    /// sessions & commit staged skills -> release locks & emit `tools_changed`.
    pub async fn update_surface(&self, patch: UpdateSurfacePatch) -> Result<UpdateSurfaceResult> {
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
        let mut locked_sessions: Vec<(&str, &Arc<Session>, std::sync::MutexGuard<'_, crate::runtime::host::SessionState>)> =
            Vec::with_capacity(sessions_sorted.len());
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
            next_workspace_instructions,
        )?;

        // Full-branch referential integrity checks across EVERY open session (no orphan_model_policy; always reject).
        for (sid, _, st) in &locked_sessions {
            let mut ref_profiles: BTreeSet<String> = BTreeSet::new();
            let mut ref_models: BTreeSet<(String, String)> = BTreeSet::new();
            let mut conv_profile_by_id: HashMap<String, String> = HashMap::new();

            st.journal.for_each_batch_change(|_seq, id, val| {
                if !val.is_object() {
                    return;
                }
                if id == SESSION_META_KEY {
                    if let Some(rpid) = val["rootProfileId"].as_str()
                        && !rpid.is_empty()
                    {
                        ref_profiles.insert(rpid.to_owned());
                    }
                } else if id.starts_with(CONVERSATION_PREFIX) {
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
                }
            });

            // Also include live in-flight `conversation_spawn` target profile reservations!
            for pid in st.pending_spawn_profiles.values() {
                if !pid.is_empty() {
                    ref_profiles.insert(pid.clone());
                }
            }

            // Include all queued `PendingDirective` target models on the live branch!
            for (id, val) in st.journal.records() {
                if let Some((cid, _)) = parse_pending_directive_key(id)
                    && val.is_object()
                    && val["status"].as_str() == Some("queued")
                {
                    let pk = st
                        .get_conversation(cid)
                        .and_then(|c| c["profileKey"].as_str().map(str::to_owned))
                        .or_else(|| conv_profile_by_id.get(cid).cloned())
                        .unwrap_or_default();
                    if let Some(m) = val.pointer("/nextBinding/model").and_then(Value::as_str)
                        && !m.is_empty()
                    {
                        ref_models.insert((pk.clone(), m.to_owned()));
                    }
                    if let Some(behaviors) = val["behaviors"].as_array() {
                        for b in behaviors {
                            if b["type"].as_str() == Some("model")
                                && let Some(m) = b["model"].as_str()
                                && !m.is_empty()
                            {
                                ref_models.insert((pk.clone(), m.to_owned()));
                            }
                        }
                    }
                }
            }

            for pid in &ref_profiles {
                if old_snap.profiles.contains_key(pid) && !candidate.profiles.contains_key(pid) {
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
        }

        // Canonical descriptor equality vs handler closure identity decoupling (design.md §4.2 #2).
        let desc_equal =
            canonical_surface_descriptor(&old_snap) == canonical_surface_descriptor(&candidate);
        let handlers_equal = desc_equal && surface_handlers_equal(&old_snap, &candidate);

        if desc_equal && handlers_equal && !patch.refresh_open_session_skills {
            return Ok(UpdateSurfaceResult {
                generation: old_snap.generation,
                changed: false,
                retired: Box::pin(async {}),
                skills_refreshed: false,
                binding_failures: BTreeMap::new(),
                skill_refresh_failures: BTreeMap::new(),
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

        // Phase 1 of `refresh_open_session_skills` BEFORE swapping snapshot:
        // Unconditionally validate ALL profiles in `new_snap.profiles` strictly, then stage
        // `.skills-<ref>.tmp` + `fsync` for every non-orphan open session (skipping read-only
        // orphan sessions whose referenced profile is absent from `new_snap.profiles` so their
        // historical `skills.json` is preserved!).
        let mut staged_skills: Vec<
            Option<(PathBuf, crate::surface::skills::LoadedSkillSnapshot)>,
        > = vec![None; locked_sessions.len()];
        let mut staged_count = 0usize;
        if patch.refresh_open_session_skills {
            let all_pids: Vec<String> = new_snap.profiles.keys().cloned().collect();
            collect_skill_snapshot_strict(&new_snap.profiles, &all_pids)?;

            let mut created_tmps: Vec<PathBuf> = Vec::new();
            for (idx, (_, sess, st)) in locked_sessions.iter().enumerate() {
                let records = st.journal.records();
                let mut seeds: Vec<String> = Vec::new();
                if let Some(rpid) = records
                    .get(SESSION_META_KEY)
                    .and_then(|m| m["rootProfileId"].as_str())
                    && !rpid.is_empty()
                {
                    seeds.push(rpid.to_owned());
                }
                for (k, v) in records {
                    if k.starts_with(CONVERSATION_PREFIX)
                        && v.is_object()
                        && let Some(pk) = v["profileKey"].as_str()
                        && !seeds.iter().any(|s| s == pk)
                    {
                        seeds.push(pk.to_owned());
                    }
                }
                if seeds.iter().any(|p| !new_snap.profiles.contains_key(p)) {
                    // Orphan read-only session whose profile was deleted offline: preserve its
                    // historical `skills.json` and in-memory skill snapshot untouched!
                    continue;
                }
                let collected = match collect_skill_snapshot_strict(&new_snap.profiles, &seeds) {
                    Ok(s) => s,
                    Err(err) => {
                        for p in created_tmps {
                            let _ = fs::remove_file(p);
                        }
                        return Err(err);
                    }
                };
                let tmp_path = match stage_skill_snapshot_tmp(sess.skills_path(), &collected) {
                    Ok(p) => p,
                    Err(err) => {
                        for p in created_tmps {
                            let _ = fs::remove_file(p);
                        }
                        return Err(err);
                    }
                };
                created_tmps.push(tmp_path.clone());
                staged_skills[idx] = Some((tmp_path, collected));
                staged_count += 1;
            }
        }

        // Capture pre-update compatibility & per-conversation tool snapshots BEFORE swapping surface.
        let old_eff = EffectiveSurface::from_single(Arc::clone(&old_snap));
        let new_eff = EffectiveSurface::from_single(Arc::clone(&new_snap));
        let mut pre_compatible: Vec<bool> = Vec::with_capacity(locked_sessions.len());
        let mut pre_tool_snaps: Vec<BTreeMap<String, ConversationToolsSnapshot>> =
            Vec::with_capacity(locked_sessions.len());

        for (_, sess, st) in &locked_sessions {
            let info = sess.implementation_info_for_surface_locked(st, &old_snap);
            pre_compatible.push(info["compatible"].as_bool() == Some(true));
            if changed {
                let sess_ov = st.session_overrides();
                let mut cmap = BTreeMap::new();
                for (k, v) in st.journal.records() {
                    if k.starts_with(CONVERSATION_PREFIX)
                        && v.is_object()
                        && v["lifecycle"].as_str() != Some("closed")
                        && let Some(cid) = v["conversationId"].as_str()
                        && let Some(pk) = v["profileKey"].as_str()
                        && let Some(prof) = old_snap.profiles.get(pk)
                    {
                        let has_comp = load_compaction_view(st.journal.records(), cid).is_some();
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
                        cmap.insert(cid.to_owned(), ConversationToolsSnapshot::from_assembled(&eval));
                    }
                }
                pre_tool_snaps.push(cmap);
            } else {
                pre_tool_snaps.push(BTreeMap::new());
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
        // sessions!), Phase 2 atomic skill rename, and `tools_changed` watch events.
        let stamp = now();
        let mut binding_failures: BTreeMap<String, String> = BTreeMap::new();
        let mut skill_refresh_failures: BTreeMap<String, String> = BTreeMap::new();
        let mut any_skill_committed = false;

        for (idx, (sid, sess, st)) in locked_sessions.iter_mut().enumerate() {
            if pre_compatible[idx] {
                let info_after = sess.implementation_info_for_surface_locked(st, &new_snap);
                if info_after["compatible"].as_bool() != Some(true)
                    && let Some(new_hash) = info_after["availableHash"].as_str()
                {
                    if let Err(err) = st.journal.append(&[json!({
                        "id": BINDING_KEY,
                        "value": binding_record(new_hash, &stamp),
                    })]) {
                        binding_failures.insert((*sid).to_owned(), err.code);
                    }
                }
            }

            if let Some((tmp_path, new_skill_snap)) = staged_skills[idx].take() {
                match commit_staged_skill_snapshot(&tmp_path, sess.skills_path()) {
                    Ok(()) => {
                        st.skill_snapshot = new_skill_snap;
                        any_skill_committed = true;
                    }
                    Err(err) => {
                        let _ = fs::remove_file(&tmp_path);
                        skill_refresh_failures.insert((*sid).to_owned(), err.code);
                    }
                }
            }

            if changed {
                let sess_ov = st.session_overrides();
                let before_map = &pre_tool_snaps[idx];
                let mut events = Vec::new();
                for (k, v) in st.journal.records() {
                    if k.starts_with(CONVERSATION_PREFIX)
                        && v.is_object()
                        && v["lifecycle"].as_str() != Some("closed")
                        && let Some(cid) = v["conversationId"].as_str()
                        && let Some(pk) = v["profileKey"].as_str()
                        && let Some(prof) = new_snap.profiles.get(pk)
                    {
                        let has_comp = load_compaction_view(st.journal.records(), cid).is_some();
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
                        if let Some(before) = before_map.get(cid)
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

        let skills_refreshed = patch.refresh_open_session_skills
            && (staged_count == 0 || any_skill_committed);

        Ok(UpdateSurfaceResult {
            generation: next_generation,
            changed,
            retired,
            skills_refreshed,
            binding_failures,
            skill_refresh_failures,
        })
    }

}
