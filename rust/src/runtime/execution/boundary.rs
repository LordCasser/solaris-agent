//! Phase 1 `BoundaryCommit` funnel: applies staged events, inbox messages, QNX-isolated
//! `delegation_settled` events, late scheduling results, pending steers/interrupts,
//! `maxSessionTokens` confirmed-lower-bound pausing (`WUNTRACED`), and single `route_handoff` events.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Value, json};

use crate::definitions::ProfileDefinition;
use crate::definitions::provider::{lookup_catalog_model, model_binding_hash};
use crate::errors::{Error, Result};
use crate::records::conversation::{
    conversation_change, load_compaction_view, message_change, pending_directive_change,
};
use crate::records::delegation::{
    delegation_change, load_unseen_settled_delegations_for_turn, settle_delegations_on_pause_locked,
};
use crate::records::runtime_event::{
    build_delegation_settled_event_message, build_route_handoff_event_message,
    materialize_staged_event,
};
use crate::runtime::collaboration::inbox::drain_inbox_to_event_changes;
use crate::runtime::context::schedule_projection::materialize_late_scheduling_results;
use crate::runtime::context::selection::resolve_effective_effort;
use crate::surface::{
    BindingFallbackPhase, BindingFallbackReason, HostSurfaceSnapshot, resolve_binding_with_fallback,
};
use crate::util::time::now;

use super::turn_driver::ConversationTurnDriver;

/// Merge validated non-message behaviors into a copy of `activeBinding`.
///
/// Whenever `behaviors` changes `model` to a different target model `M_new` without explicitly
/// specifying `effort` or `maxOutputTokens`, clears any inherited `effort` on `activeBinding` not
/// supported by `M_new` (writing explicit `null`) and clamps inherited `maxOutputTokens` on
/// `activeBinding` to `M_new.maxOutputTokens`.
pub(crate) fn apply_binding_behaviors(
    binding: &Value,
    behaviors: &[Value],
    profile: Option<&ProfileDefinition>,
    providers: Option<&BTreeMap<String, Value>>,
) -> Value {
    let prev_model = binding["model"]
        .as_str()
        .or_else(|| profile.map(|p| p.models.default.as_str()));
    let mut next_b = binding.clone();
    let mut explicit_model: Option<String> = None;
    let mut explicit_effort = false;
    let mut explicit_max_output_tokens = false;
    let mut clear_max_output_tokens = false;

    for b in behaviors {
        match b["type"].as_str() {
            Some("model") => {
                next_b["model"] = b["model"].clone();
                if let Some(m) = b["model"].as_str() {
                    explicit_model = Some(m.to_owned());
                }
            }
            Some("effort") => {
                // P1-4: Preserve explicit null so cleared effort never falls back to defaultEffort!
                next_b["effort"] = b["effort"].clone();
                explicit_effort = true;
            }
            Some("maxOutputTokens") => {
                if b["maxOutputTokens"].is_null() {
                    clear_max_output_tokens = true;
                } else {
                    clear_max_output_tokens = false;
                    next_b["maxOutputTokens"] = b["maxOutputTokens"].clone();
                }
                explicit_max_output_tokens = true;
            }
            Some("instructions") => {
                if let Some(preset) = b.get("preset") {
                    if let Some(obj) = next_b.as_object_mut() {
                        obj.remove("instructions");
                        if preset.is_null() {
                            obj.remove("instructionPreset");
                        } else {
                            obj.insert("instructionPreset".to_owned(), preset.clone());
                        }
                    }
                } else if let Some(inst) = b.get("instructions") {
                    if let Some(obj) = next_b.as_object_mut() {
                        obj.remove("instructionPreset");
                        if inst.is_null() {
                            obj.remove("instructions");
                        } else {
                            obj.insert("instructions".to_owned(), inst.clone());
                        }
                    }
                }
            }
            Some("tools") => {
                if b["tools"].is_null() {
                    if let Some(obj) = next_b.as_object_mut() {
                        obj.remove("tools");
                    }
                } else {
                    next_b["tools"] = b["tools"].clone();
                }
            }
            Some("skills") => {
                next_b["loadedSkills"] = b["skills"].clone();
            }
            Some("timeout") => {
                next_b["turnDurationMs"] = b["turnDurationMs"].clone();
            }
            Some("allowAskUser") => {
                next_b["allowAskUser"] = b["allowAskUser"].clone();
            }
            Some("settlePolicy") => {
                next_b["settlePreset"] = b["preset"].clone();
            }
            _ => {}
        }
    }

    if let Some(ref new_model) = explicit_model
        && Some(new_model.as_str()) != prev_model
        && let Some(provs) = providers
        && let Ok((_, entry)) = lookup_catalog_model(provs, new_model)
    {
        if !explicit_effort {
            if let Some(eff) = resolve_effective_effort(&next_b) {
                let supported = entry
                    .get("reasoningEfforts")
                    .and_then(Value::as_array)
                    .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(eff)));
                if !supported {
                    next_b["effort"] = Value::Null;
                }
            }
        }
        if !explicit_max_output_tokens {
            let entry_max = entry["maxOutputTokens"].as_u64().unwrap_or(4096);
            if let Some(m) = next_b["maxOutputTokens"].as_u64()
                && m > entry_max
            {
                next_b["maxOutputTokens"] = json!(entry_max);
            }
        }
    }

    if clear_max_output_tokens {
        let target_model = next_b["model"]
            .as_str()
            .or_else(|| profile.map(|p| p.models.default.as_str()));
        let entry_max = target_model
            .and_then(|mk| providers.and_then(|p| lookup_catalog_model(p, mk).ok()))
            .and_then(|(_, e)| e["maxOutputTokens"].as_u64());
        if let Some(pm) = profile.and_then(|p| p.models.max_output_tokens) {
            let clamped = entry_max.map_or(pm, |em| pm.min(em));
            next_b["maxOutputTokens"] = json!(clamped);
        } else if let Some(obj) = next_b.as_object_mut() {
            obj.remove("maxOutputTokens");
        }
    }

    next_b
}

#[derive(Clone, Debug)]

pub(super) enum BoundaryAction {
    Continue,
    Pause,
    Cancelled,
}

pub(super) struct BoundaryResult {
    pub(super) action: BoundaryAction,
    pub(super) conv: Value,
}


impl ConversationTurnDriver {
    pub(super) fn boundary_commit(
        &self,
        turn_id: &str,
        request_id: &str,
        pinned_core: &Arc<HostSurfaceSnapshot>,
    ) -> Result<BoundaryResult> {
        let mut paused_notify = false;
        let res = self.core.with_state(|st| -> Result<BoundaryResult> {
            if *self.cancel_rx.borrow() {
                return Ok(BoundaryResult {
                    action: BoundaryAction::Cancelled,
                    conv: Value::Null,
                });
            }
            let Some(conv) = st.get_conversation(&self.cid) else {
                return Ok(BoundaryResult {
                    action: BoundaryAction::Cancelled,
                    conv: Value::Null,
                });
            };
            if st.is_conv_record_closed_or_closing(&self.cid, &conv) {
                return Ok(BoundaryResult {
                    action: BoundaryAction::Cancelled,
                    conv: Value::Null,
                });
            }
            let pk = conv["profileKey"].as_str().unwrap_or_default();
            let profile = pinned_core
                .profiles
                .get(pk)
                .ok_or_else(|| Error::new("profile-not-found", 404).with_details(json!({"profileId": pk})))?;
            let limits = st.effective_limits(profile);
            let orig_model = conv["activeBinding"]["model"].as_str().map(str::to_owned);
            let orig_active_binding = conv["activeBinding"].clone();
            let mut updated = conv;
            let mut fallback_reason: Option<BindingFallbackReason> = None;
            let mut changes: Vec<Value> = Vec::new();
            let initial_cursor = updated["messageCount"].as_u64().unwrap_or(0);
            let mut cursor = initial_cursor;
            let stamp = now();

            // Resolve persisted `activeBinding` under `binding_fallback` (in case surface shrank
            // before this turn resumed/started).
            let base_fb = resolve_binding_with_fallback(
                pinned_core,
                self.core.binding_fallback(),
                BindingFallbackPhase::Execution,
                self.core.session_id(),
                &self.cid,
                profile,
                &updated["activeBinding"],
            )?;
            if let (Some(upd_ab), Some(reason)) = (base_fb.updated_active_binding, base_fb.fallback_reason)
            {
                updated["activeBinding"] = upd_ab;
                fallback_reason = Some(reason);
            }

            // 1. Drain stagedEvents into durable `role: "event"` messages
            if let Some(staged) = updated["stagedEvents"]
                .as_array()
                .filter(|a| !a.is_empty())
                .cloned()
            {
                for ev in staged {
                    if !ev.is_object() {
                        continue;
                    }
                    let msg =
                        materialize_staged_event(&ev, cursor, Some(turn_id), Some(request_id), &stamp);
                    changes.push(message_change(&self.cid, msg));
                    cursor += 1;
                }
                updated["stagedEvents"] = json!([]);
            }

            // 2. Claim queued inbox messages as native `conversation_inbox_delivery` events
            let (inbox_ch, inbox_msgs, next_cursor_inbox) = drain_inbox_to_event_changes(
                st.journal.working_set(),
                &self.cid,
                cursor,
                Some(turn_id),
                Some(request_id),
            );
            cursor = next_cursor_inbox;
            if !inbox_ch.is_empty() {
                changes.extend(inbox_ch);
                for im in inbox_msgs {
                    changes.push(message_change(&self.cid, im));
                }
            }

            // 2.2. QNX-isolated `delegation_settled` delivery for `(self.cid, turn_id)` ONLY!
            let unseen_delegations = load_unseen_settled_delegations_for_turn(
                st.journal.working_set(),
                &self.cid,
                turn_id,
            );
            for d in unseen_delegations {
                let ev_msg =
                    build_delegation_settled_event_message(cursor, &d, turn_id, request_id, &stamp);
                changes.push(message_change(&self.cid, ev_msg));
                cursor += 1;
                let mut upd_d = d;
                upd_d["deliveredToDelegator"] = json!(true);
                changes.push(delegation_change(upd_d));
            }

            // 2.5. Durably materialize undelivered late-settled scheduled tool results as single `role: "event"`!
            let (sched_call_ch, sched_msgs, next_cursor) = materialize_late_scheduling_results(
                st.journal.working_set(),
                &self.cid,
                turn_id,
                request_id,
                cursor,
            );
            cursor = next_cursor;
            if !sched_call_ch.is_empty() {
                changes.extend(sched_call_ch);
                for sm in sched_msgs {
                    changes.push(message_change(&self.cid, sm));
                }
            }

            // 3. Drain interrupt directives (takes precedence over steer!)
            let (pending_ints, pending_steers) = {
                let mut g = self.state.lock().unwrap();
                let ints = std::mem::take(&mut g.interrupt_queue);
                // P1-2: Reset interrupt_tx UNDER self.state lock so concurrent enqueue_interrupt cannot lose its edge!
                if !ints.is_empty() {
                    let _ = self.interrupt_tx.send(false);
                }
                let has_empty_int = ints.iter().last().is_some_and(|i| i.behaviors.is_empty());
                let steers = if has_empty_int {
                    Vec::new()
                } else {
                    std::mem::take(&mut g.steer_queue)
                };
                (ints, steers)
            };

            let mut should_pause_interrupt = false;
            for item in pending_ints {
                let pd_key = format!("conv:{}:pending-directive:{}", self.cid, item.request_id);
                let pd_existing = st
                    .journal
                    .get_record(&pd_key)?
                    .filter(|v| v.is_object());
                // P1-2: Skip if already absorbed (e.g., by drain_one_follow_up across turn transition)!
                if pd_existing
                    .as_ref()
                    .is_some_and(|pd| pd["status"].as_str() != Some("queued"))
                {
                    continue;
                }
                if item.behaviors.is_empty() {
                    should_pause_interrupt = true;
                } else {
                    should_pause_interrupt = false;
                    updated["activeBinding"] = apply_binding_behaviors(
                        &updated["activeBinding"],
                        &item.behaviors,
                        Some(profile),
                        Some(&pinned_core.providers),
                    );
                    let fb = resolve_binding_with_fallback(
                        pinned_core,
                        self.core.binding_fallback(),
                        BindingFallbackPhase::Execution,
                        self.core.session_id(),
                        &self.cid,
                        profile,
                        &updated["activeBinding"],
                    )?;
                    if let (Some(upd_ab), Some(reason)) =
                        (fb.updated_active_binding, fb.fallback_reason)
                    {
                        updated["activeBinding"] = upd_ab;
                        fallback_reason = Some(reason);
                    }
                    for b in &item.behaviors {
                        if b["type"].as_str() == Some("message") {
                            let mut mrec = json!({
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                "turnId": turn_id,
                                "requestId": item.request_id,
                                "createdAt": stamp,
                            });
                            if let Some(parts) = b.get("parts") {
                                mrec["parts"] = parts.clone();
                            }
                            changes.push(message_change(&self.cid, mrec));
                            cursor += 1;
                        }
                    }
                }
                if let Some(mut upd_pd) = pd_existing {
                    upd_pd["status"] = json!("absorbed");
                    upd_pd["absorbedAt"] = json!(stamp);
                    changes.push(pending_directive_change(upd_pd));
                }
            }

            // 4. Drain steer directives (NEVER drain followUpQueue mid-Turn! P0-6!)
            if !should_pause_interrupt {
                for item in pending_steers {
                    let pd_key =
                        format!("conv:{}:pending-directive:{}", self.cid, item.request_id);
                    let pd_existing = st
                        .journal
                        .get_record(&pd_key)?
                        .filter(|v| v.is_object());
                    // P1-2: Skip if already absorbed by post-turn drain!
                    if pd_existing
                        .as_ref()
                        .is_some_and(|pd| pd["status"].as_str() != Some("queued"))
                    {
                        continue;
                    }
                    updated["activeBinding"] = apply_binding_behaviors(
                        &updated["activeBinding"],
                        &item.behaviors,
                        Some(profile),
                        Some(&pinned_core.providers),
                    );
                    let fb = resolve_binding_with_fallback(
                        pinned_core,
                        self.core.binding_fallback(),
                        BindingFallbackPhase::Execution,
                        self.core.session_id(),
                        &self.cid,
                        profile,
                        &updated["activeBinding"],
                    )?;
                    if let (Some(upd_ab), Some(reason)) =
                        (fb.updated_active_binding, fb.fallback_reason)
                    {
                        updated["activeBinding"] = upd_ab;
                        fallback_reason = Some(reason);
                    }
                    for b in &item.behaviors {
                        if b["type"].as_str() == Some("message") {
                            let mut mrec = json!({
                                "index": cursor,
                                "role": "user",
                                "content": b["content"],
                                "turnId": turn_id,
                                "requestId": item.request_id,
                                "createdAt": stamp,
                            });
                            if let Some(parts) = b.get("parts") {
                                mrec["parts"] = parts.clone();
                            }
                            changes.push(message_change(&self.cid, mrec));
                            cursor += 1;
                        }
                    }
                    if let Some(mut upd_pd) = pd_existing {
                        upd_pd["status"] = json!("absorbed");
                        upd_pd["absorbedAt"] = json!(stamp);
                        changes.push(pending_directive_change(upd_pd));
                    }
                }
            }

            if cursor > initial_cursor {
                let mut g = self.state.lock().unwrap();
                g.accepted_contract_output = None;
                g.pending_settle_candidate = None;
            }

            // 5. Check pause from empty interrupt([]) (POSIX WUNTRACED settles target delegations!)
            if should_pause_interrupt {
                let records_snap = st.journal.working_set().clone();
                let mut removed_del_refs = settle_delegations_on_pause_locked(
                    &records_snap,
                    &self.cid,
                    "user_interrupt",
                    &stamp,
                    &mut changes,
                );
                removed_del_refs.extend(
                    crate::records::delegation::collect_outbound_unsettled_delegation_refs(
                        &records_snap,
                        &self.cid,
                        turn_id,
                    ),
                );
                updated["messageCount"] = json!(cursor);
                updated["lifecycle"] = json!("paused");
                updated["pauseReason"] = json!("user_interrupt");
                if let Some(obj) = updated.as_object_mut() {
                    obj.remove("pauseNote");
                }
                updated["updatedAt"] = json!(stamp);
                changes.push(conversation_change(updated.clone()));
                if updated["activeBinding"]["model"].as_str() != orig_model.as_deref() {
                    self.core
                        .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                }
                if let Some(reason) = fallback_reason {
                    st.pending_binding_fallback_reasons
                        .insert(self.cid.clone(), reason.as_str());
                }
                st.commit_changes(&changes)?;
                self.host
                    .wait_graph()
                    .remove_delegation_edges(&removed_del_refs);
                paused_notify = true;
                return Ok(BoundaryResult {
                    action: BoundaryAction::Pause,
                    conv: updated,
                });
            }

            // 6. Check Tier 3 cumulative maxSessionTokens confirmed lower bound -> Paused(quota_paused)
            if let Some(max_sess_tok) = limits.max_session_tokens {
                let usage_now = st.journal.confirmed_session_tokens_lower_bound()?;
                if usage_now >= max_sess_tok {
                    let records_snap = st.journal.working_set().clone();
                    let mut removed_del_refs = settle_delegations_on_pause_locked(
                        &records_snap,
                        &self.cid,
                        "quota_paused",
                        &stamp,
                        &mut changes,
                    );
                    removed_del_refs.extend(
                        crate::records::delegation::collect_outbound_unsettled_delegation_refs(
                            &records_snap,
                            &self.cid,
                            turn_id,
                        ),
                    );
                    updated["messageCount"] = json!(cursor);
                    updated["lifecycle"] = json!("paused");
                    updated["pauseReason"] = json!("quota_paused");
                    if let Some(obj) = updated.as_object_mut() {
                        obj.remove("pauseNote");
                    }
                    updated["updatedAt"] = json!(stamp);
                    changes.push(conversation_change(updated.clone()));
                    if updated["activeBinding"]["model"].as_str() != orig_model.as_deref() {
                        self.core
                            .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                    }
                    if let Some(reason) = fallback_reason {
                        st.pending_binding_fallback_reasons
                            .insert(self.cid.clone(), reason.as_str());
                    }
                    st.commit_changes(&changes)?;
                    self.host
                        .wait_graph()
                        .remove_delegation_edges(&removed_del_refs);
                    paused_notify = true;
                    return Ok(BoundaryResult {
                        action: BoundaryAction::Pause,
                        conv: updated,
                    });
                }
            }

            // 7. Single native `route_handoff` event when mid-turn tool loop switched actual route
            // (evaluated strictly AFTER pause/quota checks, even when no new steer/inbox arrived).
            if cursor == initial_cursor {
                let comp_view = load_compaction_view(st.journal.working_set(), &self.cid);
                let is_compacted = |idx: u64| -> bool {
                    comp_view
                        .as_ref()
                        .and_then(|v| v["entries"].as_array())
                        .is_some_and(|entries| {
                            entries.iter().any(|e| {
                                e["kind"].as_str() == Some("compact")
                                    && e["startMsgIndex"].as_u64().is_some_and(|s| idx >= s)
                                    && e["endMsgIndex"].as_u64().is_some_and(|end| idx <= end)
                            })
                        })
                };
                let preceding_asst: Option<(u64, u64)> = st
                    .journal
                    .active_conversation_messages_meta(&self.cid)
                    .and_then(|slots| {
                        let mut rev = slots.iter().rev();
                        let tail_is_real_tool = rev.next().is_some_and(|(&idx, slot)| {
                            !is_compacted(idx) && slot.meta.role == "tool"
                        });
                        if !tail_is_real_tool {
                            return None;
                        }
                        for (&idx, slot) in rev {
                            if is_compacted(idx) {
                                break;
                            }
                            if slot.meta.role == "tool" {
                                continue;
                            }
                            if slot.meta.role == "assistant" && slot.meta.has_tool_calls {
                                return Some((idx, slot.seq));
                            }
                            break;
                        }
                        None
                    });
                if let Some((asst_idx, asst_seq)) = preceding_asst
                    && let Some(asst_msg) =
                        st.journal.read_message_at_seq(&self.cid, asst_idx, asst_seq)?
                {
                    let from_model = asst_msg["model"].as_str().unwrap_or_default();
                    let from_hash = asst_msg
                        .get("modelBindingHash")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty());
                    let active_model_key = updated["activeBinding"]["model"]
                        .as_str()
                        .unwrap_or(profile.models.default.as_str());
                    let active_hash = lookup_catalog_model(&pinned_core.providers, active_model_key)
                        .ok()
                        .map(|(rp, re)| model_binding_hash(active_model_key, rp, re));
                    let model_changed = !from_model.is_empty() && from_model != active_model_key;
                    let hash_changed = match (from_hash, active_hash.as_deref()) {
                        (Some(fh), Some(ah)) => fh != ah,
                        _ => false,
                    };
                    if model_changed || hash_changed {
                        let handoff_msg = build_route_handoff_event_message(
                            cursor,
                            from_model,
                            active_model_key,
                            Some(turn_id),
                            Some(request_id),
                            &stamp,
                        );
                        changes.push(message_change(&self.cid, handoff_msg));
                        cursor += 1;
                    }
                }
            }

            let binding_changed = updated["activeBinding"] != orig_active_binding;
            if !changes.is_empty() || binding_changed {
                updated["messageCount"] = json!(cursor);
                updated["updatedAt"] = json!(stamp);
                changes.push(conversation_change(updated.clone()));
                if updated["activeBinding"]["model"].as_str() != orig_model.as_deref() {
                    self.core
                        .append_reconciled_binding_if_needed_locked(st, &mut changes, &stamp);
                }
                if let Some(reason) = fallback_reason {
                    st.pending_binding_fallback_reasons
                        .insert(self.cid.clone(), reason.as_str());
                }
                st.commit_changes(&changes)?;
            }

            Ok(BoundaryResult {
                action: BoundaryAction::Continue,
                conv: updated,
            })
        })?;
        if paused_notify {
            self.core.notify_state_change();
        }
        Ok(res)
    }
}
