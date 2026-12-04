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
    BindingFallbackPhase, BindingFallbackPolicy, EffectiveSurface, HostSurfaceSnapshot,
    InFlightToolTracker, SkillSurfaceApplyResult, SkillSurfaceSink, ToolGroupUpdate,
    UpdateSurfacePatch, UpdateSurfaceResult, build_surface_snapshot, canonical_surface_descriptor,
    check_not_reentrant, collect_retired_tool_targets, entry_reasoning_efforts,
    profile_allows_model, project_binding_delta_l3, resolve_binding_with_fallback,
    surface_handlers_equal,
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
                    let Ok((_, new_entry)) = lookup_catalog_model(&candidate.providers, &mkey)
                    else {
                        return true;
                    };
                    let old_efforts = entry_reasoning_efforts(m);
                    let new_efforts = entry_reasoning_efforts(new_entry);
                    if old_efforts.iter().any(|e| !new_efforts.contains(e)) {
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
    pub(super) binding_fallback: Arc<BindingFallbackPolicy>,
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
        let preserve_first_profile_id = patch.profiles.is_none();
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
        if preserve_first_profile_id
            && !old_snap.first_profile_id.is_empty()
            && candidate.profiles.contains_key(&old_snap.first_profile_id)
        {
            candidate.set_first_profile_id(old_snap.first_profile_id.clone());
        }

        // O(1) fast path when surface did not shrink; otherwise zero-pread active-branch
        // referential integrity & `binding_fallback` check across EVERY open session's active
        // branch (`session:meta` + active `conversation:*` including closed conversations on the
        // active branch), queued `pending-directive`s, and live in-flight `pending_spawn`
        // reservations (which NEVER fall back).
        // Frozen-branch entities are NOT scanned here and are gated atomically at `rewind()`.
        // Removing skills from the live memory catalog NEVER blocks update_surface!
        if surface_shrunk(&old_snap, &candidate) {
            for (sid, _, st) in &mut locked_sessions {
                let mut ref_profiles: BTreeSet<String> = BTreeSet::new();
                let mut ref_inst_presets: BTreeSet<(String, String)> = BTreeSet::new();
                let mut ref_settle_presets: BTreeSet<(String, String)> = BTreeSet::new();
                let mut conv_records: Vec<(String, String, Value)> = Vec::new();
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
                    let cid = val["conversationId"].as_str().unwrap_or_default();
                    let pk = val["profileKey"].as_str().unwrap_or_default();
                    if !pk.is_empty() {
                        ref_profiles.insert(pk.to_owned());
                        if !cid.is_empty() {
                            conv_profile_by_id.insert(cid.to_owned(), pk.to_owned());
                            conv_records.push((
                                cid.to_owned(),
                                pk.to_owned(),
                                val["activeBinding"].clone(),
                            ));
                        }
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

                // 1. Live in-flight `pending_spawn` reservations: NEVER fall back regardless of
                // `binding_fallback`! Any retired profile/model or narrowed effort rejects strictly.
                for pid in st.pending_spawn_profiles.values() {
                    if !pid.is_empty() {
                        ref_profiles.insert(pid.clone());
                    }
                }
                for (child_cid, (pk, mkey, eff_opt)) in &st.pending_spawn_bindings {
                    if !pk.is_empty() && old_snap.profiles.contains_key(pk) && !candidate.profiles.contains_key(pk) {
                        return Err(Error::new("surface-in-use", 409).with_details(json!({
                            "sessionId": sid,
                            "conversationId": child_cid,
                            "profileId": pk,
                        })));
                    }
                    if !mkey.is_empty() {
                        if lookup_catalog_model(&old_snap.providers, mkey).is_ok()
                            && lookup_catalog_model(&candidate.providers, mkey).is_err()
                        {
                            return Err(Error::new("model-in-use", 409).with_details(json!({
                                "sessionId": sid,
                                "conversationId": child_cid,
                                "profileId": pk,
                                "model": mkey,
                            })));
                        }
                        if let (Some(old_prof), Some(new_prof)) =
                            (old_snap.profiles.get(pk), candidate.profiles.get(pk))
                            && profile_allows_model(old_prof, mkey)
                            && !profile_allows_model(new_prof, mkey)
                        {
                            return Err(Error::new("model-in-use", 409).with_details(json!({
                                "sessionId": sid,
                                "conversationId": child_cid,
                                "profileId": pk,
                                "model": mkey,
                                "reason": "outside-profile-allowed-models",
                            })));
                        }
                        if let Some(eff) = eff_opt
                            && let Ok((_, old_entry)) = lookup_catalog_model(&old_snap.providers, mkey)
                            && let Ok((_, cand_entry)) = lookup_catalog_model(&candidate.providers, mkey)
                        {
                            let old_effs = entry_reasoning_efforts(old_entry);
                            let cand_effs = entry_reasoning_efforts(cand_entry);
                            if old_effs.iter().any(|e| e == eff) && !cand_effs.iter().any(|e| e == eff) {
                                return Err(Error::new("effort-in-use", 409).with_details(json!({
                                    "sessionId": sid,
                                    "conversationId": child_cid,
                                    "profileId": pk,
                                    "model": mkey,
                                    "effort": eff,
                                    "supportedEfforts": cand_effs,
                                })));
                            }
                        }
                    }
                }

                // Collect queued `PendingDirective` presets and group directives per conversation.
                let mut queued_by_conv: BTreeMap<String, Vec<Value>> = BTreeMap::new();
                for (id, val) in ws {
                    if let Some((cid, _)) = parse_pending_directive_key(id)
                        && val.is_object()
                        && val["status"].as_str() == Some("queued")
                    {
                        let pk = conv_profile_by_id.get(cid).cloned().unwrap_or_default();
                        if let Some(behaviors) = val["behaviors"].as_array() {
                            for b in behaviors {
                                match b["type"].as_str() {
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
                        queued_by_conv
                            .entry(cid.to_owned())
                            .or_default()
                            .push(val.clone());
                    }
                }

                // 2. Profiles, instructionPresets, and settlePresets NEVER fall back (`409 surface-in-use`).
                for pid in &ref_profiles {
                    if old_snap.profiles.contains_key(pid) && !candidate.profiles.contains_key(pid)
                    {
                        return Err(Error::new("surface-in-use", 409).with_details(json!({
                            "sessionId": sid,
                            "profileId": pid,
                        })));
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

                // 3. Active-branch persisted `conversation:<cid>.activeBinding` and queued
                // `pending-directive`s governed by `self.binding_fallback`.
                // P1-3: Always evaluate `candidate` under `SurfaceUpdate`; propagate any
                // `400 invalid-fallback-binding` fail-closed unconditionally (even on
                // pre-existing cold-drifted sessions!). Only allow a cold-drifted binding
                // through when `old_snap` legitimately rejected it (`err.code != "invalid-fallback-binding"`)
                // AND `candidate` returned a normal strict `409 model-in-use` / `409 effort-in-use`.
                let old_phase = if st.cold_open_drifted {
                    BindingFallbackPhase::Open
                } else {
                    BindingFallbackPhase::Execution
                };
                let eval_surface_binding = |cid: &str,
                                            old_prof: &crate::definitions::ProfileDefinition,
                                            new_prof: &crate::definitions::ProfileDefinition,
                                            old_b: &Value,
                                            cand_b: &Value|
                 -> Result<(Option<Value>, Option<Value>)> {
                    let old_res = resolve_binding_with_fallback(
                        &old_snap,
                        &self.binding_fallback,
                        old_phase,
                        sid,
                        cid,
                        old_prof,
                        old_b,
                    );
                    let cand_res = resolve_binding_with_fallback(
                        &candidate,
                        &self.binding_fallback,
                        BindingFallbackPhase::SurfaceUpdate,
                        sid,
                        cid,
                        new_prof,
                        cand_b,
                    );
                    let cand_upd = match cand_res {
                        Ok(r) => r.updated_active_binding,
                        Err(err) => {
                            if err.code == "invalid-fallback-binding" {
                                return Err(err);
                            }
                            let old_legit_drifted = match &old_res {
                                Err(old_err) => old_err.code != "invalid-fallback-binding",
                                Ok(_) => false,
                            };
                            if old_legit_drifted
                                && matches!(err.code.as_str(), "model-in-use" | "effort-in-use")
                            {
                                None
                            } else {
                                return Err(err);
                            }
                        }
                    };
                    let old_upd = old_res.ok().and_then(|r| r.updated_active_binding);
                    Ok((old_upd, cand_upd))
                };

                for (cid, pk, active_binding) in &conv_records {
                    let (Some(old_prof), Some(new_prof)) =
                        (old_snap.profiles.get(pk), candidate.profiles.get(pk))
                    else {
                        continue;
                    };

                    let (old_upd, cand_upd) = eval_surface_binding(
                        cid,
                        old_prof,
                        new_prof,
                        active_binding,
                        active_binding,
                    )?;
                    let mut old_proj = old_upd.unwrap_or_else(|| active_binding.clone());
                    let mut cand_proj = cand_upd.unwrap_or_else(|| active_binding.clone());

                    if let Some(pds) = queued_by_conv.get_mut(cid) {
                        pds.sort_by(|a, b| {
                            let rank = |v: &Value| match v["control"].as_str() {
                                Some("interrupt") => 0u8,
                                Some("steer") => 1u8,
                                Some("followUp") => 2u8,
                                _ => 3u8,
                            };
                            (
                                rank(a),
                                a["sequence"].as_u64().unwrap_or(0),
                                a["requestId"].as_str().unwrap_or_default(),
                            )
                                .cmp(&(
                                    rank(b),
                                    b["sequence"].as_u64().unwrap_or(0),
                                    b["requestId"].as_str().unwrap_or_default(),
                                ))
                        });
                        for pd in pds.iter() {
                            if let Some(nb) = pd.get("nextBinding").filter(|v| v.is_object()) {
                                let _ =
                                    eval_surface_binding(cid, old_prof, new_prof, nb, nb)?;
                            }
                            if let Some(behaviors) = pd["behaviors"].as_array()
                                && behaviors.iter().any(|b| {
                                    matches!(
                                        b["type"].as_str(),
                                        Some("model" | "effort" | "maxOutputTokens")
                                    )
                                })
                            {
                                old_proj = project_binding_delta_l3(
                                    &old_proj,
                                    behaviors,
                                    old_prof,
                                    &old_snap.providers,
                                );
                                cand_proj = project_binding_delta_l3(
                                    &cand_proj,
                                    behaviors,
                                    new_prof,
                                    &candidate.providers,
                                );
                                let (o_u, c_u) = eval_surface_binding(
                                    cid,
                                    old_prof,
                                    new_prof,
                                    &old_proj,
                                    &cand_proj,
                                )?;
                                if let Some(u) = o_u {
                                    old_proj = u;
                                }
                                if let Some(u) = c_u {
                                    cand_proj = u;
                                }
                            }
                        }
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
        candidate.set_generation(next_generation);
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
                let info_after = sess.implementation_info_with_phase_locked(
                    st,
                    &new_snap,
                    BindingFallbackPhase::SurfaceUpdate,
                );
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
