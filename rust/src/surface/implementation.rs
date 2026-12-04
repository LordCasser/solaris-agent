//! Structural per-session `implementationHash` (descriptor `version: 7`) over active-branch
//! `seedProfileIds` and `boundModels`, plus precise active-branch referential integrity checks (Layer 3).

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::definitions::provider::{lookup_catalog_model, model_binding_hash, split_model};
use crate::definitions::{ApprovalPolicy, CompletionPolicy, ProfileDefinition, ToolDefinition};
use crate::errors::Error;
use crate::records::conversation::{
    CONVERSATION_PREFIX, SESSION_META_KEY, parse_pending_directive_key,
};
use crate::surface::binding_fallback::{
    BindingFallbackPhase, BindingFallbackPolicy, BindingFallbackReason, binding_effective_effort,
    diagnose_binding_invalidation, entry_reasoning_efforts, profile_allows_model,
    project_binding_delta_l3, resolve_binding_with_fallback,
};
use crate::surface::snapshot::HostSurfaceSnapshot;

fn approval_policy_tag(pol: Option<&ApprovalPolicy>) -> &'static str {
    match pol {
        None | Some(ApprovalPolicy::Never) => "never",
        Some(ApprovalPolicy::Always) => "always",
        Some(ApprovalPolicy::Dynamic(_)) => "dynamic",
    }
}

/// Pure structural descriptor of a single `ProfileDefinition` (descriptor `version: 7`).
///
/// Explicitly strips soft text & additive catalogs:
/// - `workspaceInstructions`, `instructions`, `instructionPresets`, `knowledge`, `limits`, `context`
/// - `models.allowed` (unused entries), `defaultEffort`, `maxOutputTokens`
/// - `settlePresets`, `maxSettleBounces`
/// - core tool `description` and `usagePrompt`
/// - `delegation.allowedProfiles`
/// - `humanInteraction` soft timeouts (`askTimeoutMs`, `approvalTimeoutMs`)
fn structural_profile_descriptor(
    profile: &ProfileDefinition,
    core_tools: &BTreeMap<String, ToolDefinition>,
) -> Value {
    let mut sorted_tools = profile.tools.clone();
    sorted_tools.sort();

    let mut sorted_deferred = profile.deferred_tools.clone();
    sorted_deferred.sort();

    let mut tool_descs: BTreeMap<String, Value> = BTreeMap::new();
    for tname in &sorted_tools {
        let Some(tdef) = core_tools.get(tname) else {
            continue;
        };
        let bg = tdef.background.as_ref().map(|b| {
            json!({
                "kind": b.kind,
                "foregroundTimeoutMs": b.foreground_timeout_ms,
                "maxLifetimeMs": b.max_lifetime_ms,
                "allowDetach": b.allow_detach,
            })
        });
        tool_descs.insert(
            tname.clone(),
            json!({
                "name": tdef.name,
                "parameters": tdef.parameters,
                "kind": tdef.effective_kind(),
                "group": tdef.effective_group(),
                "delivery": tdef.delivery.map(|d| d.as_str()),
                "replay": tdef.replay,
                "idempotent": tdef.idempotent,
                "background": bg,
                "approvalPolicy": approval_policy_tag(tdef.approval_policy.as_ref()),
                "multimodal": tdef.to_model_parts.is_some(),
            }),
        );
    }

    let completion = match &profile.completion {
        CompletionPolicy::Open => json!({
            "mode": "open",
            "hasSettlePolicy": profile.on_before_settle.is_some(),
        }),
        CompletionPolicy::Strict {
            output_schema,
            validate,
        } => json!({
            "mode": "strict",
            "outputSchema": output_schema,
            "hasValidate": validate.is_some(),
            "hasSettlePolicy": profile.on_before_settle.is_some(),
        }),
        CompletionPolicy::Collaborative {
            output_schema,
            validate,
        } => json!({
            "mode": "collaborative",
            "outputSchema": output_schema,
            "hasValidate": validate.is_some(),
            "hasSettlePolicy": profile.on_before_settle.is_some(),
        }),
    };

    let effective_pool = profile.effective_tool_pool();
    let tool_pool = json!({
        "mode": effective_pool.mode.as_str(),
        "groups": effective_pool.groups,
        "dynamicDelivery": effective_pool.dynamic_delivery.as_str(),
        "discovery": effective_pool.discovery.as_str(),
    });

    let delegation = profile.delegation.as_ref().map(|d| {
        // Keep internal v7 descriptor key `"maxActiveChildren"` so existing v0.19.0 v7 volumes
        // open seamlessly with zero `409 implementation-incompatible`.
        json!({
            "maxDepth": d.max_depth,
            "maxActiveChildren": d.max_open_children,
            "defaultRetention": d.default_retention.map(|r| r.as_str()),
            "allowCommunication": d.allow_communication,
            "inheritSkills": d.inherit_skills.as_str(),
        })
    });

    let tool_scheduling = profile.tool_scheduling.as_ref().map(|s| {
        let mut serial = s.serial_tools.clone();
        serial.sort();
        json!({
            "maxConcurrentTools": s.max_concurrent_tools,
            "serialTools": serial,
        })
    });

    let background = profile.background.as_ref().map(|b| {
        json!({
            "maxTasks": b.max_tasks,
            "allowDetach": b.allow_detach,
        })
    });

    let hitl = profile.human_interaction.as_ref().map(|h| {
        json!({
            "allowAskUser": h.allow_ask_user,
            "onAskTimeout": h.on_ask_timeout,
            "approvalPolicy": approval_policy_tag(h.approval_policy.as_ref()),
        })
    });

    let task_board = profile.task_board.as_ref().map(|tb| {
        json!({
            "visibility": tb.visibility.as_str(),
            "staleStepsReminder": tb.stale_steps_reminder,
            "requireCleanOnSettle": tb.require_clean_on_settle,
            "maxItems": tb.max_items,
        })
    });

    json!({
        "id": profile.id,
        "tools": sorted_tools,
        "deferredTools": sorted_deferred,
        "toolDefinitions": tool_descs,
        "toolPool": tool_pool,
        "completion": completion,
        "retention": profile.retention.as_str(),
        "delegation": delegation,
        "toolScheduling": tool_scheduling,
        "background": background,
        "humanInteraction": hitl,
        "taskBoard": task_board,
    })
}

/// Extract active-branch `(seed_profile_ids, bound_model_keys)` from journal `records`.
/// When `effective_models` is supplied (from `check_active_branch_referential_integrity`), uses
/// the `binding_fallback`-resolved effective model for each conversation so `availableHash` and
/// `BINDING_KEY` stay 100% consistent across `update_surface`, restarts, `rebind`, and `rewind`.
pub(crate) fn extract_active_branch_seeds(
    records: &BTreeMap<String, Value>,
    root_profile_id: &str,
    effective_models: Option<&BTreeMap<String, String>>,
) -> (Vec<String>, Vec<String>) {
    let mut profile_ids: BTreeSet<String> = BTreeSet::new();
    let mut active_models: BTreeSet<String> = BTreeSet::new();
    if !root_profile_id.is_empty() {
        profile_ids.insert(root_profile_id.to_owned());
    }
    for (k, v) in records {
        if k.starts_with(CONVERSATION_PREFIX) && v.is_object() {
            let cid = v["conversationId"].as_str().unwrap_or_default();
            if let Some(pk) = v["profileKey"].as_str()
                && !pk.is_empty()
            {
                profile_ids.insert(pk.to_owned());
            }
            if let Some(eff_m) = effective_models.and_then(|map| map.get(cid))
                && !eff_m.is_empty()
            {
                active_models.insert(eff_m.clone());
            } else if let Some(m) = v.pointer("/activeBinding/model").and_then(Value::as_str)
                && !m.is_empty()
            {
                active_models.insert(m.to_owned());
            }
        }
    }
    (
        profile_ids.into_iter().collect(),
        active_models.into_iter().collect(),
    )
}

/// Compute structural per-session implementation hash (descriptor `version: 7`) over
/// active-branch `seed_profile_ids` and `bound_models` (`{ p.models.default } ∪ active_bound_models`).
pub(crate) fn compute_session_implementation_hash(
    root_profile_id: &str,
    profiles: &BTreeMap<String, ProfileDefinition>,
    providers: &BTreeMap<String, Value>,
    core_tools: &BTreeMap<String, ToolDefinition>,
    seed_profile_ids: &[String],
    active_bound_models: &[String],
) -> String {
    let mut seeds: BTreeSet<String> = BTreeSet::new();
    if !root_profile_id.is_empty() {
        seeds.insert(root_profile_id.to_owned());
    }
    for pid in seed_profile_ids {
        if !pid.is_empty() {
            seeds.insert(pid.clone());
        }
    }

    let mut missing_profiles: Vec<String> = Vec::new();
    let mut descriptors: BTreeMap<String, Value> = BTreeMap::new();
    let mut models_to_hash: BTreeSet<String> = active_bound_models
        .iter()
        .filter(|m| !m.is_empty())
        .cloned()
        .collect();

    for pid in &seeds {
        match profiles.get(pid) {
            Some(prof) => {
                models_to_hash.insert(prof.models.default.clone());
                descriptors.insert(pid.clone(), structural_profile_descriptor(prof, core_tools));
            }
            None => {
                missing_profiles.push(pid.clone());
            }
        }
    }

    let mut bound_models: BTreeMap<String, Value> = BTreeMap::new();
    for mkey in models_to_hash {
        let hash_val = split_model(&mkey)
            .ok()
            .and_then(|(pid, mid)| {
                let prov = providers.get(pid)?;
                let entry = prov["models"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .find(|e| e["id"].as_str() == Some(mid))?;
                Some(json!(model_binding_hash(&mkey, prov, entry)))
            })
            .unwrap_or(Value::Null);
        bound_models.insert(mkey, hash_val);
    }

    let canonical = json!({
        "version": 7,
        "rootProfileId": root_profile_id,
        "missingProfiles": missing_profiles,
        "boundModels": bound_models,
        "profiles": descriptors,
    });
    format!(
        "{:x}",
        Sha256::digest(&crate::util::canonical_json_bytes(&canonical))
    )
}

/// Active-branch referential integrity diagnostics for `implementationInfo()`, `open_session`,
/// `recover()`, `rebind()`, and `rewind()`.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct ReferentialIntegrityReport {
    pub missing_profiles: Vec<String>,
    pub invalid_models: Vec<Value>,
    pub invalid_efforts: Vec<Value>,
    pub invalid_fallback_bindings: Vec<Value>,
    pub missing_instruction_presets: Vec<Value>,
    pub missing_settle_presets: Vec<Value>,
    /// Fallback `activeBinding` updates to materialize ONLY on non-closed conversations (`rebind`/`rewind`).
    pub fallback_updates: BTreeMap<String, (Value, BindingFallbackReason)>,
    /// Effective resolved model key for every active-branch conversation (including closed ones).
    pub effective_models: BTreeMap<String, String>,
}

impl ReferentialIntegrityReport {
    pub(crate) fn is_ok(&self) -> bool {
        self.missing_profiles.is_empty()
            && self.invalid_models.is_empty()
            && self.invalid_efforts.is_empty()
            && self.invalid_fallback_bindings.is_empty()
            && self.missing_instruction_presets.is_empty()
            && self.missing_settle_presets.is_empty()
    }

    /// Map the highest-priority referential integrity violation for `Session::rebind`.
    pub(crate) fn first_error(&self) -> Option<Error> {
        if !self.invalid_fallback_bindings.is_empty() {
            return Some(Error::new("invalid-fallback-binding", 400).with_details(json!({
                "invalidFallbackBindings": self.invalid_fallback_bindings,
            })));
        }
        if !self.missing_profiles.is_empty() {
            return Some(Error::new("profile-not-found", 404).with_details(json!({
                "missingProfiles": self.missing_profiles,
            })));
        }
        if !self.invalid_models.is_empty() {
            return Some(Error::new("invalid-model", 400).with_details(json!({
                "invalidModels": self.invalid_models,
            })));
        }
        if !self.invalid_efforts.is_empty() {
            return Some(Error::new("effort-not-allowed", 400).with_details(json!({
                "invalidEfforts": self.invalid_efforts,
            })));
        }
        if !self.missing_instruction_presets.is_empty() {
            return Some(Error::new("invalid-instruction-preset", 400).with_details(json!({
                "missingInstructionPresets": self.missing_instruction_presets,
            })));
        }
        if !self.missing_settle_presets.is_empty() {
            return Some(Error::new("invalid-settle-preset", 400).with_details(json!({
                "missingSettlePresets": self.missing_settle_presets,
            })));
        }
        None
    }

    /// Map any target-branch referential integrity violation in `Session::rewind`:
    /// invalid custom fallback callback -> `400 invalid-fallback-binding`;
    /// all other integrity violations -> unified `409 implementation-incompatible`.
    pub(crate) fn into_incompatible_error(&self) -> Option<Error> {
        if !self.invalid_fallback_bindings.is_empty() {
            return Some(Error::new("invalid-fallback-binding", 400).with_details(json!({
                "invalidFallbackBindings": self.invalid_fallback_bindings,
            })));
        }
        if self.is_ok() {
            return None;
        }
        let mut details = serde_json::Map::new();
        if !self.missing_profiles.is_empty() {
            details.insert("missingProfiles".into(), json!(self.missing_profiles));
        }
        if !self.invalid_models.is_empty() {
            details.insert("invalidModels".into(), json!(self.invalid_models));
        }
        if !self.invalid_efforts.is_empty() {
            details.insert("invalidEfforts".into(), json!(self.invalid_efforts));
        }
        if !self.missing_instruction_presets.is_empty() {
            details.insert(
                "missingInstructionPresets".into(),
                json!(self.missing_instruction_presets),
            );
        }
        if !self.missing_settle_presets.is_empty() {
            details.insert(
                "missingSettlePresets".into(),
                json!(self.missing_settle_presets),
            );
        }
        Some(Error::new("implementation-incompatible", 409).with_details(Value::Object(details)))
    }
}

/// Verify active-branch conversations and queued `PendingDirective`s against `surface` under `policy`.
pub(crate) fn check_active_branch_referential_integrity(
    records: &BTreeMap<String, Value>,
    surface: &HostSurfaceSnapshot,
    policy: &BindingFallbackPolicy,
    session_id: &str,
    phase: BindingFallbackPhase,
) -> ReferentialIntegrityReport {
    let profiles = &surface.profiles;
    let providers = &surface.providers;
    let mut missing_profiles_set: BTreeSet<String> = BTreeSet::new();
    let mut invalid_models: Vec<Value> = Vec::new();
    let mut seen_invalid_models: BTreeSet<(String, String, String)> = BTreeSet::new();
    let mut invalid_efforts: Vec<Value> = Vec::new();
    let mut seen_invalid_efforts: BTreeSet<(String, String, String)> = BTreeSet::new();
    let mut invalid_fallback_bindings: Vec<Value> = Vec::new();
    let mut missing_inst_presets: Vec<Value> = Vec::new();
    let mut seen_inst_presets: BTreeSet<(String, String)> = BTreeSet::new();
    let mut missing_settle_presets: Vec<Value> = Vec::new();
    let mut seen_settle_presets: BTreeSet<(String, String)> = BTreeSet::new();
    let mut fallback_updates: BTreeMap<String, (Value, BindingFallbackReason)> = BTreeMap::new();
    let mut effective_models: BTreeMap<String, String> = BTreeMap::new();
    let mut conv_projected_bindings: BTreeMap<String, Value> = BTreeMap::new();

    if let Some(root_pid) = records
        .get(SESSION_META_KEY)
        .and_then(|m| m["rootProfileId"].as_str())
        && !root_pid.is_empty()
        && !profiles.contains_key(root_pid)
    {
        missing_profiles_set.insert(root_pid.to_owned());
    }

    let mut record_binding_err =
        |cid: &str, pk: &str, prof: &ProfileDefinition, binding: &Value, err: Error| {
            if err.code == "invalid-fallback-binding" {
                invalid_fallback_bindings.push(
                    err.details.unwrap_or_else(|| {
                        json!({"conversationId": cid, "profileId": pk})
                    }),
                );
                return;
            }
            let m = binding
                .get("model")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(prof.models.default.as_str());
            match diagnose_binding_invalidation(surface, prof, binding) {
                Some(BindingFallbackReason::EffortUnsupported) => {
                    let eff = binding_effective_effort(binding).unwrap_or_default();
                    let supported = lookup_catalog_model(providers, m)
                        .ok()
                        .map(|(_, e)| entry_reasoning_efforts(e))
                        .unwrap_or_default();
                    if seen_invalid_efforts.insert((cid.to_owned(), m.to_owned(), eff.to_owned())) {
                        invalid_efforts.push(json!({
                            "conversationId": cid,
                            "profileId": pk,
                            "model": m,
                            "effort": eff,
                            "supportedEfforts": supported,
                        }));
                    }
                }
                _ => {
                    let reason = if lookup_catalog_model(providers, m).is_err() {
                        "model-not-found"
                    } else if !profile_allows_model(prof, m) {
                        "outside-profile-allowed-models"
                    } else {
                        "model-unavailable"
                    };
                    if seen_invalid_models.insert((cid.to_owned(), m.to_owned(), reason.into())) {
                        invalid_models.push(json!({
                            "conversationId": cid,
                            "profileId": pk,
                            "model": m,
                            "reason": reason,
                        }));
                    }
                }
            }
        };

    let mut conv_profiles: BTreeMap<String, String> = BTreeMap::new();
    for (k, v) in records {
        if !k.starts_with(CONVERSATION_PREFIX) || !v.is_object() {
            continue;
        }
        let cid = v["conversationId"].as_str().unwrap_or_default();
        let pk = v["profileKey"].as_str().unwrap_or_default();
        if !cid.is_empty() && !pk.is_empty() {
            conv_profiles.insert(cid.to_owned(), pk.to_owned());
        }
        if !pk.is_empty() && !profiles.contains_key(pk) {
            missing_profiles_set.insert(pk.to_owned());
            continue;
        }
        let Some(prof) = profiles.get(pk) else {
            continue;
        };
        let active_binding = &v["activeBinding"];
        match resolve_binding_with_fallback(
            surface,
            policy,
            phase,
            session_id,
            cid,
            prof,
            active_binding,
        ) {
            Ok(res) => {
                effective_models.insert(cid.to_owned(), res.model.clone());
                let resolved_ab = res
                    .updated_active_binding
                    .clone()
                    .unwrap_or_else(|| active_binding.clone());
                conv_projected_bindings.insert(cid.to_owned(), resolved_ab);
                if v["lifecycle"].as_str() != Some("closed")
                    && let (Some(upd_ab), Some(reason)) =
                        (res.updated_active_binding, res.fallback_reason)
                {
                    fallback_updates.insert(cid.to_owned(), (upd_ab, reason));
                }
            }
            Err(err) => {
                conv_projected_bindings.insert(cid.to_owned(), active_binding.clone());
                record_binding_err(cid, pk, prof, active_binding, err);
            }
        }
        if let Some(preset) = v
            .pointer("/activeBinding/instructionPreset")
            .and_then(Value::as_str)
            && !preset.is_empty()
            && !prof.instruction_presets.contains_key(preset)
            && seen_inst_presets.insert((pk.to_owned(), preset.to_owned()))
        {
            missing_inst_presets.push(json!({
                "conversationId": cid,
                "profileId": pk,
                "preset": preset,
            }));
        }
        if let Some(sp) = v
            .pointer("/activeBinding/settlePreset")
            .and_then(Value::as_str)
            && !sp.is_empty()
            && !prof.settle_presets.contains_key(sp)
            && seen_settle_presets.insert((pk.to_owned(), sp.to_owned()))
        {
            missing_settle_presets.push(json!({
                "conversationId": cid,
                "profileId": pk,
                "preset": sp,
            }));
        }
    }

    // Group queued `PendingDirective`s per conversation in execution order:
    // `interrupt` -> `steer` -> `followUp`, ordered by `(sequence, requestId)`.
    let mut queued_by_conv: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for (k, v) in records {
        let Some((cid, _)) = parse_pending_directive_key(k) else {
            continue;
        };
        if !v.is_object() || v["status"].as_str() != Some("queued") {
            continue;
        }
        queued_by_conv
            .entry(cid.to_owned())
            .or_default()
            .push(v.clone());
    }

    for (cid, mut pds) in queued_by_conv {
        let Some(pk) = conv_profiles.get(&cid) else {
            continue;
        };
        let Some(prof) = profiles.get(pk) else {
            continue;
        };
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

        let mut projected = conv_projected_bindings
            .get(&cid)
            .cloned()
            .unwrap_or_else(|| json!({"model": prof.models.default}));

        for v in pds {
            if let Some(nb) = v.get("nextBinding").filter(|nb| nb.is_object()) {
                if let Err(err) =
                    resolve_binding_with_fallback(surface, policy, phase, session_id, &cid, prof, nb)
                {
                    record_binding_err(&cid, pk, prof, nb, err);
                }
            }
            if let Some(behaviors) = v["behaviors"].as_array() {
                let mut has_binding_delta = false;
                for b in behaviors {
                    match b["type"].as_str() {
                        Some("model" | "effort" | "maxOutputTokens") => {
                            has_binding_delta = true;
                        }
                        Some("instructions") => {
                            if let Some(preset) = b["preset"].as_str()
                                && !preset.is_empty()
                                && !prof.instruction_presets.contains_key(preset)
                                && seen_inst_presets.insert((pk.clone(), preset.to_owned()))
                            {
                                missing_inst_presets.push(json!({
                                    "conversationId": cid,
                                    "profileId": pk,
                                    "preset": preset,
                                }));
                            }
                        }
                        Some("settlePolicy") => {
                            if let Some(sp) = b["preset"].as_str()
                                && !sp.is_empty()
                                && !prof.settle_presets.contains_key(sp)
                                && seen_settle_presets.insert((pk.clone(), sp.to_owned()))
                            {
                                missing_settle_presets.push(json!({
                                    "conversationId": cid,
                                    "profileId": pk,
                                    "preset": sp,
                                }));
                            }
                        }
                        _ => {}
                    }
                }
                if has_binding_delta {
                    projected = project_binding_delta_l3(&projected, behaviors, prof, providers);
                    match resolve_binding_with_fallback(
                        surface,
                        policy,
                        phase,
                        session_id,
                        &cid,
                        prof,
                        &projected,
                    ) {
                        Ok(res) => {
                            if let Some(upd) = res.updated_active_binding {
                                projected = upd;
                            }
                        }
                        Err(err) => {
                            record_binding_err(&cid, pk, prof, &projected, err);
                        }
                    }
                }
            }
        }
    }

    ReferentialIntegrityReport {
        missing_profiles: missing_profiles_set.into_iter().collect(),
        invalid_models,
        invalid_efforts,
        invalid_fallback_bindings,
        missing_instruction_presets: missing_inst_presets,
        missing_settle_presets: missing_settle_presets,
        fallback_updates,
        effective_models,
    }
}
