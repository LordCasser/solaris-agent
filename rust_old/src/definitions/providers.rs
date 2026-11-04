//! Provider declarations and model-reference parsing for outbound model calls.

use serde_json::Value;

use crate::definitions::{invalid, keys, positive, safe_integer, string};
use crate::error::Result;

pub(crate) fn model_parts(model: &Value) -> Result<(&str, &str)> {
    model
        .as_str()
        .and_then(|key| key.split_once('/'))
        .filter(|(provider, model)| !provider.is_empty() && !model.is_empty())
        .ok_or_else(|| invalid("invalid-model"))
}

pub fn validate_provider(provider: &Value) -> Result<Value> {
    keys(
        provider,
        &[
            "id",
            "type",
            "baseUrl",
            "auth",
            "models",
            "outputLimitField",
        ],
        "unsupported-configuration",
    )?;
    let id = string(provider, "id", "invalid-provider")?;
    if id.is_empty() || id.contains('/') {
        return Err(invalid("invalid-provider"));
    }
    if provider.get("type").and_then(Value::as_str) != Some("chat-completions") {
        return Err(invalid("unsupported-provider"));
    }
    let base = string(provider, "baseUrl", "invalid-provider-url")?;
    let url = reqwest::Url::parse(base).map_err(|_| invalid("invalid-provider-url"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid("invalid-provider-url"));
    }
    let auth = provider
        .get("auth")
        .ok_or_else(|| invalid("invalid-auth"))?;
    keys(auth, &["scheme", "credentialRef"], "invalid-auth")?;
    if !matches!(
        auth.get("scheme").and_then(Value::as_str),
        Some("bearer" | "x-api-key")
    ) || !auth
        .get("credentialRef")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty())
    {
        return Err(invalid("invalid-auth"));
    }
    if provider
        .get("outputLimitField")
        .is_some_and(|v| !matches!(v.as_str(), Some("max_tokens" | "max_completion_tokens")))
    {
        return Err(invalid("invalid-output-limit-field"));
    }
    let models = provider
        .get("models")
        .and_then(Value::as_array)
        .filter(|m| !m.is_empty())
        .ok_or_else(|| invalid("invalid-models"))?;
    let mut ids = std::collections::BTreeSet::new();
    for model in models {
        keys(
            model,
            &["id", "wireModelId", "contextTokens", "maxOutputTokens"],
            "unsupported-configuration",
        )?;
        let id = model
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| invalid("invalid-model"))?;
        if !ids.insert(id) {
            return Err(invalid("invalid-models"));
        }
        if model
            .get("wireModelId")
            .is_some_and(|v| v.as_str().is_none_or(str::is_empty))
        {
            return Err(invalid("invalid-model"));
        }
        for key in ["contextTokens", "maxOutputTokens"] {
            positive(
                model
                    .get(key)
                    .and_then(safe_integer)
                    .ok_or_else(|| invalid("invalid-limit"))?,
            )?;
        }
    }
    Ok(provider.clone())
}
