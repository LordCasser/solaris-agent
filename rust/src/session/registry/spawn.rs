//! Two-phase child conversation spawning with slot reservation and host `resolve_spawn` hook.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use serde_json::{Value, json};
use tokio::sync::watch;

use crate::definitions::profile::{
    EffortOverride, InheritSkillsMode, MaxOutputTokensOverride, MetadataOverride, SpawnResolution,
    SpawnResolveContext,
};
use crate::errors::{Error, Result};
use crate::records::conversation::{
    conversation_change, load_conversation_turns, message_change, turn_change,
};
use crate::records::delegation::{build_delegation_record, delegation_change};
use crate::records::task_board::{build_initial_task_board, task_board_change};
use crate::runtime::context::selection::{effective_binding_values, resolve_effective_effort};
use crate::session::conversation::CreateConversationOptions;
use crate::session::session::Session;
use crate::surface::skills::{
    effective_allowed_skill_ids, effective_default_skill_ids, validate_explicit_skill_ids,
};
use crate::util::ids::new_ref;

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
                _ => EffortOverride::Unspecified,
            }
        } else {
            EffortOverride::Unspecified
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
        // ID, profile, model & open child slot!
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
                    if res.effort != EffortOverride::Unspecified {
                        opts.effort = res.effort;
                    }
                    if res.max_output_tokens != MaxOutputTokensOverride::Unspecified {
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
}
