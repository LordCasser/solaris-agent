//! Per-session reachable-profile implementationHash computation (P1-2, P1-8, P2-2).

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::definitions::provider::{model_binding_hash, split_model};
use crate::definitions::{ApprovalPolicy, CompletionPolicy, ProfileDefinition, ToolDefinition};

fn approval_policy_tag(pol: Option<&ApprovalPolicy>) -> &'static str {
    match pol {
        None | Some(ApprovalPolicy::Never) => "never",
        Some(ApprovalPolicy::Always) => "always",
        Some(ApprovalPolicy::Dynamic(_)) => "dynamic",
    }
}

fn profile_snapshot(
    profile: &ProfileDefinition,
    providers: &BTreeMap<String, Value>,
    registered_tools: &BTreeMap<String, ToolDefinition>,
) -> Value {
    let mut models_to_hash: BTreeSet<String> = BTreeSet::new();
    models_to_hash.insert(profile.models.default.clone());
    if let Some(ref allowed) = profile.models.allowed {
        for m in allowed {
            models_to_hash.insert(m.clone());
        }
    }
    if let Some(m) = profile
        .context
        .as_ref()
        .and_then(|c| c.compaction.as_ref())
        .and_then(|c| c.model.as_deref())
    {
        models_to_hash.insert(m.to_owned());
    }

    let mut model_hashes: BTreeMap<String, String> = BTreeMap::new();
    for mkey in models_to_hash {
        let Ok((pid, mid)) = split_model(&mkey) else {
            continue;
        };
        let Some(prov) = providers.get(pid) else {
            continue;
        };
        let entry = prov["models"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|e| e["id"].as_str() == Some(mid));
        if let Some(e) = entry {
            model_hashes.insert(mkey.clone(), model_binding_hash(&mkey, prov, e));
        }
    }

    let mut tool_descs: BTreeMap<String, Value> = BTreeMap::new();
    let mut sorted_tools = profile.tools.clone();
    sorted_tools.sort();
    for tname in sorted_tools {
        let Some(tdef) = registered_tools.get(&tname) else {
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
        // Hash full core tool parameters JSON Schema, metadata (kind/group/delivery), description,
        // usagePrompt, replay, background, and approvalPolicy.
        tool_descs.insert(
            tname,
            json!({
                "name": tdef.name,
                "description": tdef.description,
                "parameters": tdef.parameters,
                "kind": tdef.effective_kind(),
                "group": tdef.effective_group(),
                "delivery": tdef.delivery.map(|d| d.as_str()),
                "usagePrompt": tdef.usage_prompt,
                "replay": tdef.replay,
                "idempotent": tdef.idempotent,
                "background": bg,
                "approvalPolicy": approval_policy_tag(tdef.approval_policy.as_ref()),
            }),
        );
    }

    let settle_preset_names: Vec<&String> = profile.settle_presets.keys().collect();
    let completion = match &profile.completion {
        CompletionPolicy::Open => json!({
            "mode": "open",
            "hasSettlePolicy": profile.on_before_settle.is_some(),
            "settlePresetNames": settle_preset_names,
            "maxSettleBounces": profile.max_settle_bounces,
        }),
        CompletionPolicy::Strict {
            output_schema,
            validate,
        } => json!({
            "mode": "strict",
            "outputSchema": output_schema,
            "hasValidate": validate.is_some(),
            "hasSettlePolicy": profile.on_before_settle.is_some(),
            "settlePresetNames": settle_preset_names,
            "maxSettleBounces": profile.max_settle_bounces,
        }),
        CompletionPolicy::Collaborative {
            output_schema,
            validate,
        } => json!({
            "mode": "collaborative",
            "outputSchema": output_schema,
            "hasValidate": validate.is_some(),
            "hasSettlePolicy": profile.on_before_settle.is_some(),
            "settlePresetNames": settle_preset_names,
            "maxSettleBounces": profile.max_settle_bounces,
        }),
    };

    let task_board = profile.task_board.as_ref().map(|tb| {
        json!({
            "visibility": tb.visibility.as_str(),
            "staleStepsReminder": tb.stale_steps_reminder,
            "requireCleanOnSettle": tb.require_clean_on_settle,
            "maxItems": tb.max_items,
        })
    });

    let hitl = profile.human_interaction.as_ref().map(|h| {
        json!({
            "allowAskUser": h.allow_ask_user,
            "askTimeoutMs": h.ask_timeout_ms,
            "onAskTimeout": h.on_ask_timeout,
            "approvalTimeoutMs": h.approval_timeout_ms,
            "approvalPolicy": approval_policy_tag(h.approval_policy.as_ref()),
        })
    });

    let delegation = profile.delegation.as_ref().map(|d| {
        json!({
            "allowedProfiles": d.allowed_profiles,
            "maxDepth": d.max_depth,
            "maxActiveChildren": d.max_active_children,
            "defaultRetention": d.default_retention.map(|r| r.as_str()),
            "allowCommunication": d.allow_communication,
        })
    });

    let tool_scheduling = profile.tool_scheduling.as_ref().map(|s| {
        json!({
            "maxConcurrentTools": s.max_concurrent_tools,
            "serialTools": s.serial_tools,
        })
    });

    let background = profile.background.as_ref().map(|b| {
        json!({
            "maxTasks": b.max_tasks,
            "allowDetach": b.allow_detach,
        })
    });

    let knowledge = profile.knowledge.as_ref().map(|k| {
        let disc = k.discoverable_skills.as_ref().map(|d| {
            let entries: Vec<Value> = d
                .entries
                .iter()
                .map(|e| {
                    json!({
                        "id": e.id,
                        "description": e.description,
                        "whenToUse": e.when_to_use,
                    })
                })
                .collect();
            json!({
                "directory": d.directory,
                "entries": entries,
                "catalogBudgetTokens": d.catalog_budget_tokens,
            })
        });
        json!({
            "staticText": k.static_text,
            "skillsDirectory": k.skills_directory,
            "defaultSkills": k.default_skills,
            "onDemandSkills": k.on_demand_skills,
            "discoverableSkills": disc,
        })
    });

    let context = profile.context.as_ref().map(|c| {
        let comp = c.compaction.as_ref().map(|co| {
            json!({
                "prompt": co.prompt,
                "backgroundTriggerRatio": co.background_trigger_ratio,
                "blockingLimitRatio": co.blocking_limit_ratio,
                "model": co.model,
                "toolsMode": co.tools_mode.map(|m| m.as_str()),
            })
        });
        json!({
            "headroomTokens": c.headroom_tokens,
            "compaction": comp,
            "recallSynthesis": c.recall_synthesis,
        })
    });

    let effective_pool = profile.effective_tool_pool();
    let tool_pool = json!({
        "mode": effective_pool.mode.as_str(),
        "groups": effective_pool.groups,
        "dynamicDelivery": effective_pool.dynamic_delivery.as_str(),
        "discovery": effective_pool.discovery.as_str(),
    });

    let limits = json!({
        "maxTurnSteps": profile.limits.max_turn_steps,
        "maxTurnModelCalls": profile.limits.max_turn_model_calls,
        "maxTurnToolCalls": profile.limits.max_turn_tool_calls,
        "turnDurationMs": profile.limits.turn_duration_ms,
        "maxQueuedInputs": profile.limits.max_queued_inputs,
        "streamIdleTimeoutMs": profile.limits.stream_idle_timeout_ms,
        "toolExecutionTimeoutMs": profile.limits.tool_execution_timeout_ms,
        "maxSessionTokens": profile.limits.max_session_tokens,
    });

    json!({
        "id": profile.id,
        "instructions": profile.instructions,
        "instructionPresets": profile.instruction_presets,
        "models": {
            "default": profile.models.default,
            "allowed": profile.models.allowed,
            "defaultEffort": profile.models.default_effort,
            "maxOutputTokens": profile.models.max_output_tokens,
        },
        "modelHashes": model_hashes,
        "tools": profile.tools,
        "toolDefinitions": tool_descs,
        "toolPool": tool_pool,
        "deferredTools": if profile.deferred_tools.is_empty() { Value::Null } else { json!(profile.deferred_tools) },
        "completion": completion,
        "retention": profile.retention.as_str(),
        "delegation": delegation,
        "toolScheduling": tool_scheduling,
        "background": background,
        "humanInteraction": hitl,
        "knowledge": knowledge,
        "context": context,
        "taskBoard": task_board,
        "limits": limits,
    })
}

/// Compute per-session fingerprint over reachable delegation profiles, core static tools,
/// models, and workspace instructions (v0.8.0 descriptor version 5).
/// Dynamic `tool_groups` are explicitly excluded so async tool group changes never trigger drift.
pub(crate) fn compute_session_implementation_hash(
    root_profile_id: &str,
    profiles: &BTreeMap<String, ProfileDefinition>,
    providers: &BTreeMap<String, Value>,
    core_tools: &BTreeMap<String, ToolDefinition>,
    workspace_instructions: Option<&str>,
    extra_profile_ids: &[String],
) -> String {
    let mut visited: HashSet<String> = HashSet::new();
    let mut queue: VecDeque<String> = VecDeque::new();
    if !root_profile_id.is_empty() {
        queue.push_back(root_profile_id.to_owned());
    }
    for pid in extra_profile_ids {
        if !pid.is_empty() && !queue.contains(pid) {
            queue.push_back(pid.clone());
        }
    }

    let mut descriptors: BTreeMap<String, Value> = BTreeMap::new();
    while let Some(pid) = queue.pop_front() {
        if !visited.insert(pid.clone()) {
            continue;
        }
        let Some(prof) = profiles.get(&pid) else {
            descriptors.insert(pid, json!({"missing": true}));
            continue;
        };
        descriptors.insert(pid, profile_snapshot(prof, providers, core_tools));
        if let Some(ref deleg) = prof.delegation {
            for allowed in &deleg.allowed_profiles {
                if !visited.contains(allowed) {
                    queue.push_back(allowed.clone());
                }
            }
        }
    }

    let mut canonical = json!({
        "version": 5,
        "rootProfileId": root_profile_id,
        "workspaceInstructions": workspace_instructions,
        "profiles": descriptors,
    });
    canonical.sort_all_objects();
    format!("{:x}", Sha256::digest(canonical.to_string().as_bytes()))
}
