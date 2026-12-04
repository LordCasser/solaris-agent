//! Non-waking `configure` binding updates across `active` (queued), `paused` (immediate),
//! and `idle` (strict persisted FIFO folding or queued behind pending messages).

use std::collections::HashSet;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::definitions::profile::{
    ConversationConfigurePatch, EffortOverride, MaxOutputTokensOverride, ProfileDefinition,
};
use crate::errors::{Error, Result};
use crate::records::conversation::{
    conversation_change, is_descendant_in_records, load_pending_directives,
    pending_directive_change,
};
use crate::runtime::context::selection::{resolve_effective_effort, validate_model_for_profile};
use crate::runtime::execution::turn_driver::{
    ConversationTurnDriver, SteerEntry, apply_binding_behaviors,
};
use crate::session::session::Session;
use crate::surface::{
    BindingFallbackPhase, BindingFallbackReason, HostSurfaceSnapshot,
    resolve_baseline_before_explicit_behaviors, resolve_binding_with_fallback,
};
use crate::util::ids::new_ref;
use crate::util::time::now;

pub(super) type ConfigureResultTuple =
    (Value, &'static str, String, Option<String>, Option<u64>);

impl Session {
    pub(crate) async fn configure_conversation_for_tool(
        self: &Arc<Self>,
        caller_id: &str,
        target_cid: &str,
        patch: ConversationConfigurePatch,
    ) -> Result<Value> {
        let (rec, applied, model, effort, _) = self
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

    pub(super) async fn configure_conversation_internal(
        self: &Arc<Self>,
        target_cid: &str,
        patch: ConversationConfigurePatch,
        caller_ancestor: Option<&str>,
    ) -> Result<ConfigureResultTuple> {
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
            EffortOverride::Unspecified => {}
            EffortOverride::Clear => {
                behaviors.push(json!({"type": "effort", "effort": Value::Null}));
            }
            EffortOverride::Set(eff) => {
                behaviors.push(json!({"type": "effort", "effort": eff}));
            }
        }
        match &patch.max_output_tokens {
            MaxOutputTokensOverride::Unspecified => {}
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
            let step = self.with_state(|st| -> Result<Option<ConfigureResultTuple>> {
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
                    MaxOutputTokensOverride::Unspecified | MaxOutputTokensOverride::Clear => None,
                };
                let project_cfg_on_surface = |target_snap: &HostSurfaceSnapshot,
                                              target_prof: &ProfileDefinition,
                                              queued_slice: &[Value]|
                 -> Result<(
                    Value,
                    Option<BindingFallbackReason>,
                    String,
                    Option<String>,
                    Option<u64>,
                )> {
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
                    let eff_max_out = next_binding.get("maxOutputTokens").and_then(Value::as_u64);
                    Ok((next_binding, fb_reason, eff_model, eff_effort, eff_max_out))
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
                    let (_, _, eff_model, eff_effort, eff_max_out) =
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
                    return Ok(Some((conv, "queued", eff_model, eff_effort, eff_max_out)));
                }

                let live_snap = self.surface_snapshot();
                let live_prof = live_snap.profiles.get(pk).ok_or_else(|| {
                    Error::new("profile-not-found", 404).with_details(json!({"profileId": pk}))
                })?;

                if lc == "paused" {
                    let orig_model = conv["activeBinding"]["model"].as_str().map(str::to_owned);
                    let (next_binding, fb_reason, eff_model, eff_effort, eff_max_out) =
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
                        eff_max_out,
                    )));
                }

                // `lc == "idle"`: replay queued directives strictly in persisted FIFO order!
                let queued =
                    load_pending_directives(st.journal.working_set(), Some(target_cid), true);
                let (next_binding, fb_reason, eff_model, eff_effort, eff_max_out) =
                    project_cfg_on_surface(&live_snap, live_prof, &queued)?;

                let has_queued_message = queued.iter().any(|pd| {
                    pd["hasMessage"].as_bool() == Some(true)
                        || pd.get("delegationRef").and_then(Value::as_str).is_some()
                        || pd["behaviors"].as_array().is_some_and(|bs| {
                            bs.iter().any(|b| b["type"].as_str() == Some("message"))
                        })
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
                    return Ok(Some((conv, "queued", eff_model, eff_effort, eff_max_out)));
                }

                // Empty queue or config-only queue: fold FIFO in one atomic batch, stay `idle`, zero ghost turns!
                let orig_model = conv["activeBinding"]["model"].as_str().map(str::to_owned);
                let mut changes = Vec::new();
                let mut absorbed_ids = HashSet::new();
                for mut pd in queued {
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
                    eff_max_out,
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
}
