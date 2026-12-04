//! Structural per-session `implementationHash` (descriptor `version: 6`) over active-branch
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

fn approval_policy_tag(pol: Option<&ApprovalPolicy>) -> &'static str {
    match pol {
        None | Some(ApprovalPolicy::Never) => "never",
        Some(ApprovalPolicy::Always) => "always",
        Some(ApprovalPolicy::Dynamic(_)) => "dynamic",
    }
}

/// Pure structural descriptor of a single `ProfileDefinition` (descriptor `version: 6`).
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
        json!({
            "maxDepth": d.max_depth,
            "maxActiveChildren": d.max_active_children,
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
/// Excludes queued `PendingDirective` models (checked separately by referential integrity)
/// and excludes dead/rewound branches (already tombstoned in `records`).
pub(crate) fn extract_active_branch_seeds(
    records: &BTreeMap<String, Value>,
    root_profile_id: &str,
) -> (Vec<String>, Vec<String>) {
    let mut profile_ids: BTreeSet<String> = BTreeSet::new();
    let mut active_models: BTreeSet<String> = BTreeSet::new();
    if !root_profile_id.is_empty() {
        profile_ids.insert(root_profile_id.to_owned());
    }
    for (k, v) in records {
        if k.starts_with(CONVERSATION_PREFIX) && v.is_object() {
            if let Some(pk) = v["profileKey"].as_str()
                && !pk.is_empty()
            {
                profile_ids.insert(pk.to_owned());
            }
            if let Some(m) = v.pointer("/activeBinding/model").and_then(Value::as_str)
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

/// Compute structural per-session implementation hash (descriptor `version: 6`) over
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
        "version": 6,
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
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ReferentialIntegrityReport {
    pub missing_profiles: Vec<String>,
    pub invalid_models: Vec<Value>,
    pub missing_instruction_presets: Vec<Value>,
    pub missing_settle_presets: Vec<Value>,
}

impl ReferentialIntegrityReport {
    pub(crate) fn is_ok(&self) -> bool {
        self.missing_profiles.is_empty()
            && self.invalid_models.is_empty()
            && self.missing_instruction_presets.is_empty()
            && self.missing_settle_presets.is_empty()
    }

    /// Map the highest-priority referential integrity violation to its canonical v0.9.0 error.
    pub(crate) fn first_error(&self) -> Option<Error> {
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

    /// Map any target-branch referential integrity violation in `Session::rewind` to the unified
    /// v0.18.0 `409 implementation-incompatible` error carrying structured diagnostics.
    pub(crate) fn into_incompatible_error(&self) -> Option<Error> {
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

fn model_allowed_by_profile(profile: &ProfileDefinition, model_key: &str) -> bool {
    match &profile.models.allowed {
        Some(list) => list.iter().any(|m| m == model_key),
        None => model_key == profile.models.default,
    }
}

/// Verify active-branch conversations and queued `PendingDirective`s against `profiles` & `providers`.
pub(crate) fn check_active_branch_referential_integrity(
    records: &BTreeMap<String, Value>,
    profiles: &BTreeMap<String, ProfileDefinition>,
    providers: &BTreeMap<String, Value>,
) -> ReferentialIntegrityReport {
    let mut missing_profiles_set: BTreeSet<String> = BTreeSet::new();
    let mut invalid_models: Vec<Value> = Vec::new();
    let mut seen_invalid_models: BTreeSet<(String, String, String)> = BTreeSet::new();
    let mut missing_inst_presets: Vec<Value> = Vec::new();
    let mut seen_inst_presets: BTreeSet<(String, String)> = BTreeSet::new();
    let mut missing_settle_presets: Vec<Value> = Vec::new();
    let mut seen_settle_presets: BTreeSet<(String, String)> = BTreeSet::new();

    if let Some(root_pid) = records
        .get(SESSION_META_KEY)
        .and_then(|m| m["rootProfileId"].as_str())
        && !root_pid.is_empty()
        && !profiles.contains_key(root_pid)
    {
        missing_profiles_set.insert(root_pid.to_owned());
    }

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
        if let Some(m) = v.pointer("/activeBinding/model").and_then(Value::as_str)
            && !m.is_empty()
        {
            if lookup_catalog_model(providers, m).is_err() {
                if seen_invalid_models.insert((cid.to_owned(), m.to_owned(), "model-not-found".into())) {
                    invalid_models.push(json!({
                        "conversationId": cid,
                        "profileId": pk,
                        "model": m,
                        "reason": "model-not-found",
                    }));
                }
            } else if !model_allowed_by_profile(prof, m) {
                if seen_invalid_models.insert((
                    cid.to_owned(),
                    m.to_owned(),
                    "outside-profile-allowed-models".into(),
                )) {
                    invalid_models.push(json!({
                        "conversationId": cid,
                        "profileId": pk,
                        "model": m,
                        "reason": "outside-profile-allowed-models",
                    }));
                }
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

    // Check queued `PendingDirective`s on the active branch as well.
    for (k, v) in records {
        let Some((cid, _)) = parse_pending_directive_key(k) else {
            continue;
        };
        if !v.is_object() || v["status"].as_str() != Some("queued") {
            continue;
        }
        let Some(pk) = conv_profiles.get(cid) else {
            continue;
        };
        let Some(prof) = profiles.get(pk) else {
            continue;
        };
        let mut check_model = |m: &str| {
            if lookup_catalog_model(providers, m).is_err() {
                if seen_invalid_models.insert((cid.to_owned(), m.to_owned(), "model-not-found".into())) {
                    invalid_models.push(json!({
                        "conversationId": cid,
                        "profileId": pk,
                        "model": m,
                        "reason": "model-not-found",
                    }));
                }
            } else if !model_allowed_by_profile(prof, m) {
                if seen_invalid_models.insert((
                    cid.to_owned(),
                    m.to_owned(),
                    "outside-profile-allowed-models".into(),
                )) {
                    invalid_models.push(json!({
                        "conversationId": cid,
                        "profileId": pk,
                        "model": m,
                        "reason": "outside-profile-allowed-models",
                    }));
                }
            }
        };
        if let Some(m) = v.pointer("/nextBinding/model").and_then(Value::as_str)
            && !m.is_empty()
        {
            check_model(m);
        }
        if let Some(behaviors) = v["behaviors"].as_array() {
            for b in behaviors {
                match b["type"].as_str() {
                    Some("model") => {
                        if let Some(m) = b["model"].as_str()
                            && !m.is_empty()
                        {
                            check_model(m);
                        }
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
        }
    }

    ReferentialIntegrityReport {
        missing_profiles: missing_profiles_set.into_iter().collect(),
        invalid_models,
        missing_instruction_presets: missing_inst_presets,
        missing_settle_presets: missing_settle_presets,
    }
}
