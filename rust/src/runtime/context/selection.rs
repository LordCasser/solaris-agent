//! Model catalog lookup, profile whitelist enforcement, reasoningEfforts check, and context budget.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::definitions::provider::REASONING_EFFORTS;
pub(crate) use crate::definitions::provider::lookup_catalog_model;
use crate::definitions::{
    EffortOverride, MaxOutputTokensOverride, ProfileDefinition, resolve_tool_output_limit,
};
use crate::errors::{Error, Result};
use crate::storage::Journal;
use crate::surface::{
    BindingFallbackPhase, BindingFallbackPolicy, HostSurfaceSnapshot, resolve_binding_with_fallback,
};

/// Minimum uncalibrated static request estimate eligible for upward input calibration (`4_096`).
pub(crate) const MIN_CALIBRATION_RAW_TOKENS: u64 = 4_096;

/// Upper clamp for upward input token calibration ratio (`2.5`).
pub(crate) const MAX_CALIBRATION_RATIO: f64 = 2.5;

/// Strictly O(1) upward dynamic input token calibration ratio for `cid` on the active branch
/// (Layer 4 business policy over Layer 2 physical index slots):
///
/// Queries `Journal::latest_confirmed_turn_attempt_sample(cid)` and
/// `Journal::active_compaction_commit_seq(cid)` and returns
/// `clamp(actual / rawEst, 1.0, MAX_CALIBRATION_RATIO)` iff:
/// 1. `slot.request_commit_seq > max(comp_view.coveredThroughSeq, active_compaction_commit_seq)`,
/// 2. `slot.model == active_model`,
/// 3. `slot.raw_est >= MIN_CALIBRATION_RAW_TOKENS` (`4_096`),
/// 4. `slot.model_binding_hash` matches `active_model_binding_hash` when both are non-empty,
/// 5. `slot.actual_input > slot.raw_est`;
/// otherwise returns `1.0`.
pub(crate) fn resolve_input_token_calibration_ratio(
    journal: &Journal,
    cid: &str,
    active_model: &str,
    active_model_binding_hash: Option<&str>,
    comp_view: Option<&Value>,
) -> f64 {
    let Some(slot) = journal.latest_confirmed_turn_attempt_sample(cid) else {
        return 1.0;
    };

    let covered_through_seq = comp_view
        .and_then(|v| v["coveredThroughSeq"].as_u64())
        .unwrap_or(0);
    let comp_view_commit_seq = journal.active_compaction_commit_seq(cid);
    let barrier = covered_through_seq.max(comp_view_commit_seq);
    if slot.request_commit_seq <= barrier {
        return 1.0;
    }

    if slot.model != active_model {
        return 1.0;
    }

    if slot.raw_est < MIN_CALIBRATION_RAW_TOKENS {
        return 1.0;
    }

    if let (Some(req_h), Some(act_h)) = (
        slot.model_binding_hash
            .as_deref()
            .filter(|s| !s.is_empty()),
        active_model_binding_hash.filter(|s| !s.is_empty()),
    ) && req_h != act_h
    {
        return 1.0;
    }

    if slot.actual_input <= slot.raw_est {
        return 1.0;
    }
    ((slot.actual_input as f64) / (slot.raw_est as f64)).clamp(1.0, MAX_CALIBRATION_RATIO)
}

/// Extract normalized `supportedEfforts` from a catalog model entry (omitted -> `[]`).
pub(crate) fn entry_supported_efforts(entry: &Value) -> Vec<String> {
    entry
        .get("reasoningEfforts")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// Canonical single-source-of-truth reader for effective `effort` from `activeBinding`.
///
/// Never falls back to `profile.models.default_effort`: birth binding already persists any
/// applicable default effort onto `activeBinding.effort`, so an omitted or `null` key always
/// means no reasoning effort is active (protecting conversations created before a profile adds
/// `default_effort` via `update_surface` and legacy v0.17.0 volumes omitting `"effort"`).
pub(crate) fn resolve_effective_effort(active_binding: &Value) -> Option<&str> {
    active_binding
        .get("effort")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

/// Canonical effective `(model, effort, maxOutputTokens)` triple for a conversation record.
///
/// Reads `effort` via [`resolve_effective_effort`] and `maxOutputTokens` strictly from
/// `activeBinding` (never falling back to `profile.models.default_effort` or unclamped
/// `profile.models.max_output_tokens`).
pub(crate) fn effective_binding_values(
    conv: &Value,
    profile: Option<&ProfileDefinition>,
) -> (String, Option<String>, Option<u64>) {
    let ab = &conv["activeBinding"];
    let model = ab
        .get("model")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .or_else(|| profile.map(|p| p.models.default.as_str()))
        .unwrap_or_default()
        .to_owned();
    let effort = resolve_effective_effort(ab).map(str::to_owned);
    let max_output_tokens = ab.get("maxOutputTokens").and_then(Value::as_u64);
    (model, effort, max_output_tokens)
}

/// Unified initial binding resolved across `create_session`, `conversations().create`, and `spawn_child`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedInitialBinding {
    pub model: String,
    /// `None` => omit `"effort"` key; `Some(None)` => write explicit `"effort": null`; `Some(Some(s))` => write `"effort": s`.
    pub effort: Option<Option<String>>,
    /// `None` => omit `"maxOutputTokens"` key; `Some(n)` => write `"maxOutputTokens": n`.
    pub max_output_tokens: Option<u64>,
}

/// Resolve and validate initial `(model, effort, maxOutputTokens)` binding against `profile` and `providers`.
pub(crate) fn resolve_initial_binding<'a>(
    profile: &ProfileDefinition,
    providers: &'a BTreeMap<String, Value>,
    requested_model: Option<&str>,
    requested_effort: &EffortOverride,
    requested_max_output_tokens: &MaxOutputTokensOverride,
) -> Result<(ResolvedInitialBinding, &'a Value, &'a Value)> {
    let allowed_models: Vec<String> = profile
        .models
        .allowed
        .clone()
        .unwrap_or_else(|| vec![profile.models.default.clone()]);
    let chosen_model = match requested_model {
        Some(m) => {
            if m.is_empty() {
                return Err(Error::new("invalid-arguments", 400)
                    .with_details(json!({"field": "model"})));
            }
            m.to_owned()
        }
        None => profile.models.default.clone(),
    };
    if !allowed_models.iter().any(|m| m == &chosen_model) {
        return Err(Error::new("model-not-allowed", 400).with_details(json!({
            "model": chosen_model,
            "allowedModels": allowed_models,
        })));
    }
    let (provider, entry) = lookup_catalog_model(providers, &chosen_model)?;
    let supported_efforts = entry_supported_efforts(entry);

    let effort = match requested_effort {
        EffortOverride::Set(eff) => {
            if !REASONING_EFFORTS.contains(&eff.as_str())
                || !supported_efforts.iter().any(|s| s == eff)
            {
                return Err(Error::new("effort-not-allowed", 400).with_details(json!({
                    "effort": eff,
                    "model": chosen_model,
                    "supportedEfforts": supported_efforts,
                })));
            }
            Some(Some(eff.clone()))
        }
        EffortOverride::Clear => Some(None),
        EffortOverride::Unspecified => match &profile.models.default_effort {
            Some(def) => {
                if supported_efforts.iter().any(|s| s == def) {
                    Some(Some(def.clone()))
                } else {
                    // Non-default model does not support profile.models.default_effort:
                    // explicitly persist `"effort": null` so runtime never inherits an invalid tier!
                    Some(None)
                }
            }
            None => None,
        },
    };

    let entry_max = entry["maxOutputTokens"].as_u64().unwrap_or(4096);
    let max_output_tokens = match requested_max_output_tokens {
        MaxOutputTokensOverride::Set(m) => {
            if *m == 0 || *m > entry_max {
                return Err(Error::new("invalid-sampling", 400).with_details(json!({
                    "maxOutputTokens": m,
                    "limit": entry_max,
                })));
            }
            Some(*m)
        }
        MaxOutputTokensOverride::Unspecified | MaxOutputTokensOverride::Clear => {
            profile.models.max_output_tokens.map(|pm| pm.min(entry_max))
        }
    };

    Ok((
        ResolvedInitialBinding {
            model: chosen_model,
            effort,
            max_output_tokens,
        },
        provider,
        entry,
    ))
}

/// Resolve the dynamic per-call tool output limit for a conversation from its effective active
/// model's `contextTokens` (with `binding_fallback` resolution), `profile.context`, and batch size.
pub(crate) fn resolve_conversation_tool_output_limit(
    surface: &HostSurfaceSnapshot,
    binding_fallback: &BindingFallbackPolicy,
    session_id: &str,
    profile: &ProfileDefinition,
    conv: Option<&Value>,
    batch_size: usize,
) -> usize {
    let model_key = if let Some(c) = conv {
        let cid = c["conversationId"].as_str().unwrap_or_default();
        resolve_binding_with_fallback(
            surface,
            binding_fallback,
            BindingFallbackPhase::Execution,
            session_id,
            cid,
            profile,
            &c["activeBinding"],
        )
        .map(|r| r.model)
        .unwrap_or_else(|_| {
            c.pointer("/activeBinding/model")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(profile.models.default.as_str())
                .to_owned()
        })
    } else {
        profile.models.default.clone()
    };
    let context_tokens = lookup_catalog_model(&surface.providers, &model_key)
        .ok()
        .and_then(|(_, entry)| entry.get("contextTokens").and_then(Value::as_u64))
        .and_then(|n| usize::try_from(n).ok())
        .filter(|&n| n > 0);
    resolve_tool_output_limit(context_tokens, profile.context.as_ref(), batch_size)
}

pub(crate) fn validate_model_for_profile<'a>(
    profile: &ProfileDefinition,
    providers: &'a BTreeMap<String, Value>,
    model_key: &str,
    effort: Option<&str>,
    max_output_tokens: Option<u64>,
) -> Result<(&'a Value, &'a Value, u64)> {
    let allowed_models: Vec<String> = profile
        .models
        .allowed
        .clone()
        .unwrap_or_else(|| vec![profile.models.default.clone()]);
    if !allowed_models.iter().any(|m| m == model_key) {
        return Err(Error::new("model-not-allowed", 400).with_details(json!({
            "model": model_key,
            "allowedModels": allowed_models,
        })));
    }
    let (provider, entry) = lookup_catalog_model(providers, model_key)?;
    if let Some(eff) = effort {
        let supported_efforts = entry_supported_efforts(entry);
        if !REASONING_EFFORTS.contains(&eff)
            || !supported_efforts.iter().any(|s| s == eff)
        {
            return Err(Error::new("effort-not-allowed", 400).with_details(json!({
                "effort": eff,
                "model": model_key,
                "supportedEfforts": supported_efforts,
            })));
        }
    }
    let entry_max = entry["maxOutputTokens"].as_u64().unwrap_or(4096);
    let resolved_max = match max_output_tokens {
        Some(m) => {
            if m == 0 || m > entry_max {
                return Err(Error::new("invalid-sampling", 400)
                    .with_details(json!({"maxOutputTokens": m, "limit": entry_max})));
            }
            m
        }
        None => profile
            .models
            .max_output_tokens
            .map(|p| p.min(entry_max))
            .unwrap_or(entry_max),
    };
    Ok((provider, entry, resolved_max))
}

#[derive(Clone, Debug)]
pub(crate) struct ContextBudget {
    pub context_tokens: u64,
    pub max_output_tokens: u64,
    pub headroom_tokens: u64,
    pub available_input_tokens: u64,
    pub soft_trigger_tokens: u64,
    pub blocking_trigger_tokens: u64,
}

impl ContextBudget {
    pub(crate) fn to_json(&self) -> Value {
        json!({
            "contextTokens": self.context_tokens,
            "maxOutputTokens": self.max_output_tokens,
            "headroomTokens": self.headroom_tokens,
            "availableInputTokens": self.available_input_tokens,
            "softTriggerTokens": self.soft_trigger_tokens,
            "blockingTriggerTokens": self.blocking_trigger_tokens,
        })
    }
}

pub(crate) fn resolve_context_budget(
    profile: &ProfileDefinition,
    entry: &Value,
    max_output_tokens: u64,
) -> ContextBudget {
    let context_tokens = entry["contextTokens"].as_u64().unwrap_or(32_000);
    let headroom = profile
        .context
        .as_ref()
        .and_then(|c| c.headroom_tokens)
        .unwrap_or(0);
    let available = context_tokens
        .saturating_sub(max_output_tokens)
        .saturating_sub(headroom)
        .max(1);
    let bg_ratio = profile
        .context
        .as_ref()
        .and_then(|c| c.compaction.as_ref())
        .and_then(|c| c.background_trigger_ratio)
        .unwrap_or(0.75);
    let blk_ratio = profile
        .context
        .as_ref()
        .and_then(|c| c.compaction.as_ref())
        .and_then(|c| c.blocking_limit_ratio)
        .unwrap_or(0.95);
    ContextBudget {
        context_tokens,
        max_output_tokens,
        headroom_tokens: headroom,
        available_input_tokens: available,
        soft_trigger_tokens: ((available as f64) * bg_ratio).max(1.0) as u64,
        blocking_trigger_tokens: ((available as f64) * blk_ratio).max(1.0) as u64,
    }
}
