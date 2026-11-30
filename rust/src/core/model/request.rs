//! Frozen model request record and KV-identical wire payload builder.

use serde_json::{Value, json};

use crate::llm::chat_completions::estimate_input_tokens;

use super::selection::ContextBudget;

pub(crate) fn build_wire_payload(
    model_entry: &Value,
    messages: Vec<Value>,
    tools: Option<Vec<Value>>,
    max_output_tokens: u64,
    reasoning_effort: Option<&str>,
    tool_choice: Option<&str>,
    response_format: Option<Value>,
) -> Value {
    let wire_model = model_entry
        .get("wireModelId")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| model_entry["id"].as_str().unwrap_or_default());
    let mut payload = json!({
        "model": wire_model,
        "messages": messages,
        "maxOutputTokens": max_output_tokens,
    });
    if let Some(tlist) = tools {
        let non_empty = !tlist.is_empty();
        payload["tools"] = Value::Array(tlist);
        // P2-2: Only include toolChoice when tools is non-empty!
        if non_empty && let Some(choice) = tool_choice {
            payload["toolChoice"] = json!(choice);
        }
    }
    if let Some(eff) = reasoning_effort {
        payload["reasoningEffort"] = json!(eff);
    }
    if let Some(fmt) = response_format {
        payload["responseFormat"] = fmt;
    }
    payload
}

pub(crate) fn build_request_record(
    request_ref: &str,
    purpose: &str,
    owner: Value,
    model_key: &str,
    provider_id: &str,
    payload: &Value,
    budget: &ContextBudget,
    created_at: &str,
) -> Value {
    let est = estimate_input_tokens(payload);
    json!({
        "requestRef": request_ref,
        "purpose": purpose,
        "owner": owner,
        "model": model_key,
        "provider": provider_id,
        "estimatedInputTokens": est,
        "budget": budget.to_json(),
        "createdAt": created_at,
    })
}
