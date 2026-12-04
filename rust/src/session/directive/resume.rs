//! Single-conversation `Session::resume(Option<&str>)` (foreground default) and single-lock
//! atomic `Session::resume_all()`.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::records::conversation::{
    CONVERSATION_PREFIX, conversation_change, load_conversation_turns, load_pending_directives,
    turn_change,
};
use crate::records::delegation::collect_active_delegation_edges;
use crate::runtime::collaboration::inbox::{has_always_wake_inbox, has_pending_ask_user};
use crate::runtime::execution::recovery::prepare_paused_hitl_before_resume_locked;
use crate::runtime::execution::turn_driver::{ConversationTurnDriver, RecoveredPendingCall};
use crate::session::Session;
use crate::surface::{BindingFallbackPhase, BindingFallbackReason, resolve_binding_with_fallback};
use crate::util::ids::new_ref;
use crate::util::time::now;

type LaunchSpec = (String, String, String, bool, Option<Vec<RecoveredPendingCall>>);

impl Session {
    /// Resume a single conversation (defaulting strictly to `foregroundConversationId` when `None`).
    ///
    /// Returns `{"conversationId", "turnId", "status": "resumed"}` for a paused conversation or
    /// `{"conversationId", "status": "draining"}` for an idle conversation with queued work.
    pub async fn resume(self: &Arc<Self>, conversation_id: Option<&str>) -> Result<Value> {
        self.ensure_compatible()?;
        let cid = self.with_state(|st| {
            let id = conversation_id
                .map(str::to_owned)
                .unwrap_or_else(|| Self::foreground_id_locked(st));
            let conv = st.get_conversation(&id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": id}))
            })?;
            if st.is_conv_record_closed_or_closing(&id, &conv) {
                return Err(Error::new("conversation-closed", 409)
                    .with_details(json!({"conversationId": id})));
            }
            let lc = conv["lifecycle"].as_str().unwrap_or_default();
            if lc == "active" {
                return Err(Error::new("not-paused", 409)
                    .with_details(json!({"conversationId": id, "lifecycle": "active"})));
            }
            Ok(id)
        })?;

        let mut launch_info: Option<(String, String, bool, Option<Vec<RecoveredPendingCall>>)>;
        let mut settled_hitl: Vec<Value> = Vec::new();
        let mut should_drain: bool;

        let res = loop {
            let mut wait_drv: Option<Arc<ConversationTurnDriver>> = None;
            launch_info = None;
            settled_hitl.clear();
            should_drain = false;

            let attempt = self.with_state(|st| -> Result<Option<Value>> {
                self.ensure_compatible_locked(st)?;
                let conv = st.get_conversation(&cid).ok_or_else(|| {
                    Error::new("conversation-not-found", 404)
                        .with_details(json!({"conversationId": cid}))
                })?;
                if st.is_conv_record_closed_or_closing(&cid, &conv) {
                    return Err(Error::new("conversation-closed", 409)
                        .with_details(json!({"conversationId": cid})));
                }
                let lc = conv["lifecycle"].as_str().unwrap_or_default();
                if lc == "active" {
                    return Err(Error::new("not-paused", 409)
                        .with_details(json!({"conversationId": cid, "lifecycle": "active"})));
                }
                // Await any finishing post-pause/post-turn cleanup on an unwinding non-active driver
                // outside the state lock (never await an `active` driver; keeps `resume()` `Send`).
                if matches!(lc, "paused" | "idle") && self.is_driver_running(&cid) {
                    wait_drv = self.drivers.lock().unwrap().get(&cid).cloned();
                    return Ok(None);
                }
                if lc == "idle" {
                    let has_queued_directives =
                        !load_pending_directives(st.journal.working_set(), Some(&cid), true)
                            .is_empty();
                    let has_wake_inbox = has_always_wake_inbox(st.journal.working_set(), &cid)
                        && !has_pending_ask_user(st.journal.working_set(), &cid);
                    if has_queued_directives || has_wake_inbox {
                        should_drain = true;
                        return Ok(Some(json!({"conversationId": cid, "status": "draining"})));
                    }
                    return Err(Error::new("not-paused", 409)
                        .with_details(json!({"conversationId": cid, "lifecycle": "idle"})));
                }
                if lc != "paused" {
                    return Err(Error::new("not-paused", 409)
                        .with_details(json!({"conversationId": cid, "lifecycle": lc})));
                }
                let snap = self.surface_snapshot();
                let pk = conv["profileKey"].as_str().unwrap_or_default();
                let profile = snap.profiles.get(pk).ok_or_else(|| {
                    Error::new("profile-not-found", 404).with_details(json!({"profileId": pk}))
                })?;
                if conv["pauseReason"].as_str() == Some("quota_paused") {
                    let eff_lim = st.effective_limits(profile);
                    if let Some(limit) = eff_lim.max_session_tokens {
                        let actual = st.journal.confirmed_session_tokens_lower_bound()?;
                        if actual >= limit {
                            return Err(Error::new("session-token-quota-reached", 429)
                                .with_details(json!({"limit": limit, "actual": actual})));
                        }
                    }
                }
                let fb = resolve_binding_with_fallback(
                    &snap,
                    self.binding_fallback(),
                    BindingFallbackPhase::Execution,
                    self.session_id(),
                    &cid,
                    profile,
                    &conv["activeBinding"],
                )?;

                let stamp = now();
                let turns = load_conversation_turns(st.journal.working_set(), &cid);
                let running_turn = turns
                    .iter()
                    .rev()
                    .find(|t| t["status"].as_str() == Some("running"));
                let (turn_id, req_id, fresh) = match running_turn {
                    Some(t) => (
                        t["turnId"].as_str().unwrap_or_default().to_owned(),
                        t["requestId"].as_str().unwrap_or_default().to_owned(),
                        false,
                    ),
                    None => (new_ref(), new_ref(), true),
                };
                let mut changes: Vec<Value> = Vec::new();
                let mut cursor = conv["messageCount"].as_u64().unwrap_or(0);
                let pending_items = prepare_paused_hitl_before_resume_locked(
                    st,
                    &self.interactions,
                    &snap,
                    &cid,
                    &turn_id,
                    &req_id,
                    &stamp,
                    false,
                    true,
                    &mut cursor,
                    &mut changes,
                    &mut settled_hitl,
                )?;
                let orig_model = conv["activeBinding"]["model"].as_str().map(str::to_owned);
                let mut upd = conv;
                if let Some(new_ab) = fb.updated_active_binding {
                    upd["activeBinding"] = new_ab;
                }
                let model_changed =
                    upd["activeBinding"]["model"].as_str() != orig_model.as_deref();
                upd["messageCount"] = json!(cursor);
                upd["lifecycle"] = json!("active");
                upd["activeTurnId"] = json!(turn_id);
                if let Some(obj) = upd.as_object_mut() {
                    obj.remove("pauseReason");
                    obj.remove("pauseNote");
                }
                upd["updatedAt"] = json!(stamp);
                changes.push(conversation_change(upd));
                if fresh {
                    changes.push(turn_change(json!({
                        "turnId": turn_id,
                        "conversationId": cid,
                        "requestId": req_id,
                        "status": "running",
                        "createdAt": stamp,
                    })));
                }
                if model_changed {
                    self.core
                        .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                }
                if let Some(reason) = fb.fallback_reason {
                    st.pending_binding_fallback_reasons
                        .insert(cid.clone(), reason.as_str());
                }
                if let Err(err) = st.commit_changes(&changes) {
                    if fb.fallback_reason.is_some() {
                        st.pending_binding_fallback_reasons.remove(&cid);
                    }
                    return Err(err);
                }
                // Re-inject active outbound delegation edges under strict lock order `commitMutex -> waitGraph`.
                self.wait_graph
                    .sync_delegation_edges(collect_active_delegation_edges(
                        st.journal.working_set(),
                    ));
                launch_info = Some((turn_id.clone(), req_id, fresh, pending_items));
                Ok(Some(
                    json!({"conversationId": cid, "turnId": turn_id, "status": "resumed"}),
                ))
            })?;
            match attempt {
                Some(v) => break v,
                None => {
                    if let Some(drv) = wait_drv {
                        drv.wait_until_stopped().await;
                    }
                }
            }
        };

        if !settled_hitl.is_empty() {
            self.interactions.finalize_settled_records(&settled_hitl);
        }
        if !self.is_closing() {
            if let Some((tid, rid, fresh, pending_items)) = launch_info {
                self.driver_for(&cid)
                    .start_turn(tid, rid, fresh, pending_items);
            }
            if should_drain {
                self.drain_one_follow_up(&cid).await;
            }
        }
        self.notify_state_change();
        Ok(res)
    }

    /// Atomically preflight and resume ALL paused and drainable idle conversations on the active
    /// branch in ASCII `conversationId` order.
    ///
    /// - Enforces session open + `ensure_compatible()` even when 0 targets exist.
    /// - Awaits stopping drivers outside the lock ONLY for `paused` candidates (never `active`).
    /// - Performs whole-batch quota (`effective_limits(&profile).max_session_tokens`) and
    ///   `binding_fallback` preflight under a single state lock BEFORE committing any target
    ///   (zero half-resumed state on failure).
    /// - Returns `Vec<Value>` in ASCII `conversationId` order (`[]` when nothing is resumable).
    pub async fn resume_all(self: &Arc<Self>) -> Result<Vec<Value>> {
        self.ensure_compatible()?;

        let mut to_launch: Vec<LaunchSpec> = Vec::new();
        let mut to_drain: Vec<String> = Vec::new();
        let mut settled_hitl: Vec<Value> = Vec::new();

        enum ResumeTarget {
            Paused(String, Value),
            DrainIdle(String),
        }

        let results = loop {
            let mut stopping_drivers: Vec<Arc<ConversationTurnDriver>> = Vec::new();
            to_launch.clear();
            to_drain.clear();
            settled_hitl.clear();

            let attempt = self.with_state(|st| -> Result<Option<Vec<Value>>> {
                self.ensure_compatible_locked(st)?;

                let ws = st.journal.working_set();
                let mut convs: Vec<(String, Value)> = ws
                    .iter()
                    .filter(|(k, v)| k.starts_with(CONVERSATION_PREFIX) && v.is_object())
                    .filter_map(|(_, v)| {
                        let cid = v["conversationId"].as_str()?;
                        if st.is_conv_record_closed_or_closing(cid, v) {
                            return None;
                        }
                        Some((cid.to_owned(), v.clone()))
                    })
                    .collect();
                convs.sort_by(|a, b| a.0.cmp(&b.0));

                // Check if any currently `paused` candidate still has a stopping driver finishing
                // post-loop cleanup; never await an `active` driver!
                {
                    let drv_map = self.drivers.lock().unwrap();
                    for (cid, conv) in &convs {
                        if conv["lifecycle"].as_str() == Some("paused")
                            && let Some(drv) = drv_map.get(cid)
                            && drv.is_running()
                        {
                            stopping_drivers.push(Arc::clone(drv));
                        }
                    }
                }
                if !stopping_drivers.is_empty() {
                    return Ok(None);
                }

                let mut targets: Vec<ResumeTarget> = Vec::new();
                for (cid, conv) in convs {
                    match conv["lifecycle"].as_str() {
                        Some("paused") => {
                            targets.push(ResumeTarget::Paused(cid, conv));
                        }
                        Some("idle") => {
                            if !self.is_driver_running(&cid) {
                                let has_queued_directives =
                                    !load_pending_directives(ws, Some(&cid), true).is_empty();
                                let has_wake_inbox = has_always_wake_inbox(ws, &cid)
                                    && !has_pending_ask_user(ws, &cid);
                                if has_queued_directives || has_wake_inbox {
                                    targets.push(ResumeTarget::DrainIdle(cid));
                                }
                            }
                        }
                        _ => {}
                    }
                }

                if targets.is_empty() {
                    return Ok(Some(Vec::new()));
                }

                let snap = self.surface_snapshot();

                // Whole-batch atomic preflight BEFORE any write or state mutation!
                let mut cached_actual_tokens: Option<u64> = None;
                let mut preflight_fb: HashMap<
                    String,
                    (Option<Value>, Option<BindingFallbackReason>),
                > = HashMap::new();

                for target in &targets {
                    let ResumeTarget::Paused(cid, conv) = target else {
                        continue;
                    };
                    let pk = conv["profileKey"].as_str().unwrap_or_default();
                    let profile = snap.profiles.get(pk).ok_or_else(|| {
                        Error::new("profile-not-found", 404).with_details(json!({"profileId": pk}))
                    })?;
                    if conv["pauseReason"].as_str() == Some("quota_paused") {
                        let eff_lim = st.effective_limits(profile);
                        if let Some(limit) = eff_lim.max_session_tokens {
                            let actual = match cached_actual_tokens {
                                Some(v) => v,
                                None => {
                                    let v = st.journal.confirmed_session_tokens_lower_bound()?;
                                    cached_actual_tokens = Some(v);
                                    v
                                }
                            };
                            if actual >= limit {
                                return Err(Error::new("session-token-quota-reached", 429)
                                    .with_details(json!({"limit": limit, "actual": actual})));
                            }
                        }
                    }
                    let fb = resolve_binding_with_fallback(
                        &snap,
                        self.binding_fallback(),
                        BindingFallbackPhase::Execution,
                        self.session_id(),
                        cid,
                        profile,
                        &conv["activeBinding"],
                    )?;
                    preflight_fb.insert(
                        cid.clone(),
                        (fb.updated_active_binding, fb.fallback_reason),
                    );
                }

                // Single-lock atomic commit of all `paused -> active` transitions!
                let stamp = now();
                let mut changes: Vec<Value> = Vec::new();
                let mut any_model_changed = false;
                let mut inserted_fb_reasons: Vec<(String, &'static str)> = Vec::new();
                let mut out: Vec<Value> = Vec::with_capacity(targets.len());

                for target in targets {
                    match target {
                        ResumeTarget::Paused(cid, conv) => {
                            let turns = load_conversation_turns(st.journal.working_set(), &cid);
                            let running_turn = turns
                                .iter()
                                .rev()
                                .find(|t| t["status"].as_str() == Some("running"));
                            let (turn_id, req_id, fresh) = match running_turn {
                                Some(t) => (
                                    t["turnId"].as_str().unwrap_or_default().to_owned(),
                                    t["requestId"].as_str().unwrap_or_default().to_owned(),
                                    false,
                                ),
                                None => (new_ref(), new_ref(), true),
                            };
                            let mut cursor = conv["messageCount"].as_u64().unwrap_or(0);
                            let pending_items = prepare_paused_hitl_before_resume_locked(
                                st,
                                &self.interactions,
                                &snap,
                                &cid,
                                &turn_id,
                                &req_id,
                                &stamp,
                                false,
                                true,
                                &mut cursor,
                                &mut changes,
                                &mut settled_hitl,
                            )?;
                            let orig_model =
                                conv["activeBinding"]["model"].as_str().map(str::to_owned);
                            let mut upd = conv;
                            if let Some((upd_ab, fb_reason)) = preflight_fb.remove(&cid) {
                                if let Some(new_ab) = upd_ab {
                                    upd["activeBinding"] = new_ab;
                                }
                                if let Some(reason) = fb_reason {
                                    inserted_fb_reasons.push((cid.clone(), reason.as_str()));
                                }
                            }
                            if upd["activeBinding"]["model"].as_str() != orig_model.as_deref() {
                                any_model_changed = true;
                            }
                            upd["messageCount"] = json!(cursor);
                            upd["lifecycle"] = json!("active");
                            upd["activeTurnId"] = json!(turn_id);
                            if let Some(obj) = upd.as_object_mut() {
                                obj.remove("pauseReason");
                                obj.remove("pauseNote");
                            }
                            upd["updatedAt"] = json!(stamp);
                            changes.push(conversation_change(upd));
                            if fresh {
                                changes.push(turn_change(json!({
                                    "turnId": turn_id,
                                    "conversationId": cid,
                                    "requestId": req_id,
                                    "status": "running",
                                    "createdAt": stamp,
                                })));
                            }
                            out.push(json!({
                                "conversationId": cid,
                                "turnId": turn_id,
                                "status": "resumed",
                            }));
                            to_launch.push((cid, turn_id, req_id, fresh, pending_items));
                        }
                        ResumeTarget::DrainIdle(cid) => {
                            out.push(json!({
                                "conversationId": cid,
                                "status": "draining",
                            }));
                            to_drain.push(cid);
                        }
                    }
                }

                if !changes.is_empty() {
                    if any_model_changed {
                        self.core.append_reconciled_binding_if_needed_locked(
                            st,
                            &mut changes,
                            &stamp,
                        );
                    }
                    for (cid, reason) in &inserted_fb_reasons {
                        st.pending_binding_fallback_reasons
                            .insert(cid.clone(), *reason);
                    }
                    if let Err(err) = st.commit_changes(&changes) {
                        for (cid, _) in &inserted_fb_reasons {
                            st.pending_binding_fallback_reasons.remove(cid);
                        }
                        return Err(err);
                    }
                    self.wait_graph.sync_delegation_edges(
                        collect_active_delegation_edges(st.journal.working_set()),
                    );
                }

                Ok(Some(out))
            })?;

            if let Some(out) = attempt {
                break out;
            }
            for drv in stopping_drivers {
                drv.wait_until_stopped().await;
            }
        };

        if !settled_hitl.is_empty() {
            self.interactions.finalize_settled_records(&settled_hitl);
        }
        let did_any_work = !to_launch.is_empty() || !to_drain.is_empty();
        if !self.is_closing() {
            for (cid, tid, rid, fresh, pending_items) in to_launch {
                self.driver_for(&cid)
                    .start_turn(tid, rid, fresh, pending_items);
            }
            for cid in to_drain {
                self.drain_one_follow_up(&cid).await;
            }
        }
        if did_any_work {
            self.notify_state_change();
        }
        Ok(results)
    }
}
