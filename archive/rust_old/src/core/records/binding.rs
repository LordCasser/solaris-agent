//! Effective-configuration resolution: input-selected values layered onto the
//! bound session configuration, and submission→input lookup.

use serde_json::{Value, json};

use crate::core::storage::journal::Records;
use crate::{Error, Result};

pub(crate) fn config_for_input(config: &Value, input: &Value) -> Value {
    let values = &input["configuration"];
    if !values.is_object() || values.as_object().is_some_and(|values| values.is_empty()) {
        return config.clone();
    }
    let mut result = config.clone();
    if let Some(limits) = values["limits"].as_object() {
        for name in ["timeoutMs", "maxTransitions"] {
            if let Some(value) = limits.get(name) {
                result["limits"][name] = value.clone();
            }
        }
    }
    if let Some(delegation) = values["delegation"].as_object() {
        for name in ["maxGeneration", "maxChildren"] {
            if let Some(value) = delegation.get(name) {
                result["delegation"][name] = value.clone();
            }
        }
        if let Some(targets) = delegation.get("targets").and_then(Value::as_array) {
            if let Some(available) = result["delegation"]["targets"].as_object_mut() {
                available
                    .retain(|name, _| targets.iter().any(|target| target.as_str() == Some(name)));
            }
        }
    }
    if let Some(conversations) = values["conversations"].as_object() {
        for (selector, selection) in conversations {
            let role = if result["configurations"].get(selector).is_some() {
                &mut result["configurations"][selector]
            } else if selector == "generate" && result["generate"].is_object() {
                &mut result["generate"]
            } else if let Some(target) = selector.strip_prefix("delegate:") {
                &mut result["delegation"]["targets"][target]
            } else {
                &mut result["configurations"][selector]
            };
            if role.is_null() {
                continue;
            }
            if let Some(preset) = selection.get("instructions").and_then(Value::as_str) {
                role["instructions"] = config["configuration"]["conversations"][selector]["instructions"][preset]["value"].clone();
            }
            if let Some(model) = selection.get("model") {
                role["model"] = model.clone();
                if let Some((provider_id, _)) =
                    model.as_str().and_then(|model| model.split_once('/'))
                {
                    if let Some(provider) = config["sessionConfigurationProviders"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .find(|provider| provider["id"] == provider_id)
                    {
                        role["provider"] = provider.clone();
                    }
                }
            }
            if let Some(tokens) = selection.get("maxOutputTokens") {
                role["sampling"]["maxOutputTokens"] = tokens.clone();
            }
            if let Some(tools) = selection.get("tools").and_then(Value::as_array) {
                let original = role
                    .get("tools")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_else(|| config["tools"].as_array().cloned().unwrap_or_default());
                let narrowed = original
                    .into_iter()
                    .filter(|tool| {
                        tools.contains(tool)
                            && config["tools"]
                                .as_array()
                                .is_some_and(|available| available.contains(tool))
                    })
                    .collect::<Vec<_>>();
                role["tools"] = json!(narrowed);
            }
        }
    }
    let selected_sources = values["knowledge"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|id| json!(format!("skill:{}", id.as_str().unwrap_or_default())))
        .collect::<Vec<_>>();
    if !selected_sources.is_empty() {
        if let Some(roles) = result["configurations"].as_object_mut() {
            for role in roles.values_mut() {
                role["configurationSources"] = json!(selected_sources);
            }
        }
        if result["generate"].is_object() {
            result["generate"]["configurationSources"] = json!(selected_sources);
        }
        if let Some(targets) = result["delegation"]["targets"].as_object_mut() {
            for role in targets.values_mut() {
                role["configurationSources"] = json!(selected_sources);
            }
        }
    }
    result
}
pub(crate) fn binding_config(
    init: &Value,
    records: &Records,
    binding_id: Option<&str>,
) -> Result<Value> {
    let binding_id = binding_id
        .or_else(|| {
            records
                .get("session-binding")
                .and_then(|v| v["bindingId"].as_str())
        })
        .unwrap_or("initial");
    if binding_id == "initial" {
        return Ok(init["config"].clone());
    }
    records
        .get(&format!("binding:{binding_id}"))
        .map(|binding| binding["config"].clone())
        .filter(Value::is_object)
        .ok_or_else(|| Error::new("corrupt-session", 503))
}
pub(crate) fn input_binding_config(
    init: &Value,
    records: &Records,
    input: &Value,
) -> Result<Value> {
    binding_config(
        init,
        records,
        Some(
            input
                .get("bindingId")
                .and_then(Value::as_str)
                .unwrap_or("initial"),
        ),
    )
}
pub(crate) fn input_effective_config(
    init: &Value,
    records: &Records,
    input: &Value,
) -> Result<Value> {
    Ok(config_for_input(
        &input_binding_config(init, records, input)?,
        input,
    ))
}

pub(crate) fn input_for_submission<'a>(
    records: &'a Records,
    submission: &str,
) -> Option<&'a Value> {
    records
        .prefix("input:")
        .find_map(|(_, input)| (input["submissionId"] == submission).then_some(input))
}
