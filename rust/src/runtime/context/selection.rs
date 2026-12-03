//! Model catalog lookup, profile whitelist enforcement, reasoningEfforts check, and context budget.

use std::collections::BTreeMap;

use serde_json::{Value, json};

use crate::definitions::{ProfileDefinition, resolve_tool_output_limit};
pub(crate) use crate::definitions::provider::lookup_catalog_model;
use crate::definitions::provider::REASONING_EFFORTS;
use crate::errors::{Error, Result};

/// Resolve the dynamic per-call tool output limit for a conversation from its active model's
/// `contextTokens`, `profile.context`, and the current tool batch size.
pub(crate) fn resolve_conversation_tool_output_limit(
    providers: &BTreeMap<String, Value>,
    profile: &ProfileDefinition,
    conv: Option<&Value>,
    batch_size: usize,
) -> usize {
    let model_key = conv
        .and_then(|c| c.pointer("/activeBinding/model").and_then(Value::as_str))
        .filter(|s| !s.is_empty())
        .unwrap_or(profile.models.default.as_str());
    let context_tokens = lookup_catalog_model(providers, model_key)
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
    let allowed_ok = match &profile.models.allowed {
        Some(list) => list.iter().any(|m| m == model_key),
        None => model_key == profile.models.default,
    };
    if !allowed_ok {
        return Err(Error::new("model-not-allowed", 400).with_details(json!({"model": model_key})));
    }
    let (provider, entry) = lookup_catalog_model(providers, model_key)?;
    if let Some(eff) = effort {
        if !REASONING_EFFORTS.contains(&eff) {
            return Err(Error::new("effort-not-allowed", 400).with_details(json!({"effort": eff})));
        }
        let supported = entry
            .get("reasoningEfforts")
            .and_then(Value::as_array)
            .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(eff)));
        if !supported {
            return Err(Error::new("effort-not-allowed", 400)
                .with_details(json!({"effort": eff, "model": model_key})));
        }
    }
    let entry_max = entry["maxOutputTokens"].as_u64().unwrap_or(4096);
    let resolved_max = max_output_tokens
        .or(profile.models.max_output_tokens)
        .unwrap_or(entry_max);
    if resolved_max > entry_max {
        return Err(Error::new("invalid-sampling", 400)
            .with_details(json!({"maxOutputTokens": resolved_max, "limit": entry_max})));
    }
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
