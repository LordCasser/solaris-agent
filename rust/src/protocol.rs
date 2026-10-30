use std::{collections::BTreeMap, pin::Pin};

use async_stream::try_stream;
use async_trait::async_trait;
use futures_util::Stream;
use reqwest::{
    Client, Url,
    header::{ACCEPT, CONTENT_TYPE},
    redirect::Policy,
};
use serde_json::{Map, Value, json};

use crate::{
    config::safe_integer,
    error::{Error, Result},
};

pub type ModelStream = Pin<Box<dyn Stream<Item = Result<Value>> + Send>>;
pub(crate) const MAX_MODEL_TEXT_BYTES: usize = 1024 * 1024;
const MAX_PROTOCOL_RESPONSE_BYTES: usize = 512 * 1024;

#[async_trait]
pub trait Protocol: Send + Sync {
    async fn stream(&self, request: Value) -> Result<ModelStream>;
}

#[derive(Default)]
pub struct ChatCompletions;

fn model_error(code: &str, retryable: bool) -> Error {
    Error::model(code, retryable)
}

fn wire_input(payload: &Value) -> Value {
    let messages: Vec<Value> = payload.get("messages").and_then(Value::as_array).into_iter().flatten().map(|message| {
        let reasoning_content = message["blocks"].as_array().into_iter().flatten()
            .filter(|block| block["type"] == "reasoning")
            .map(|block| block["text"].as_str().unwrap_or_default())
            .collect::<String>();
        match message.get("role").and_then(Value::as_str) {
            Some("tool") => json!({"role":"tool","tool_call_id":message.get("callId"),"content":message.get("content")}),
            Some("assistant") if message.get("toolCalls").and_then(Value::as_array).is_some_and(|calls| !calls.is_empty()) => {
                let calls: Vec<Value> = message["toolCalls"].as_array().unwrap().iter().map(|call| json!({"id":call.get("id"),"type":"function","function":{"name":call.get("name"),"arguments":call.get("arguments")}})).collect();
                let mut wire = json!({"role":"assistant","content":message.get("content"),"tool_calls":calls});
                if !reasoning_content.is_empty() { wire["reasoning_content"] = json!(reasoning_content); }
                wire
            }
            Some("assistant") => {
                let mut wire = json!({"role":"assistant","content":message.get("content")});
                if !reasoning_content.is_empty() { wire["reasoning_content"] = json!(reasoning_content); }
                wire
            }
            _ => json!({"role":message.get("role"),"content":message.get("content")}),
        }
    }).collect();
    let mut result = Map::new();
    result.insert("messages".into(), json!(messages));
    if let Some(tools) = payload.get("tools").and_then(Value::as_array) {
        result.insert("tools".into(), json!(tools.iter().map(|tool| json!({"type":"function","function":{"name":tool.get("name"),"description":tool.get("description"),"parameters":tool.get("parameters")}})).collect::<Vec<_>>()));
    }
    Value::Object(result)
}

pub(crate) fn estimate_input_tokens(payload: &Value) -> usize {
    (serde_json::to_vec(&wire_input(payload)).map_or(0, |bytes| bytes.len()) + 2) / 3
}

#[cfg(test)]
mod tests {
    use super::{estimate_input_tokens, wire_input};
    use serde_json::json;

    #[test]
    fn estimate_counts_the_wire_messages_tools_and_utf8_bytes() {
        let payload = json!({
            "model":"m",
            "messages":[{"role":"user","content":"你好"}],
            "tools":[{"name":"lookup","description":"d","parameters":{"type":"object"}}],
            "maxOutputTokens":50
        });
        let wire = json!({
            "messages":[{"role":"user","content":"你好"}],
            "tools":[{"type":"function","function":{"name":"lookup","description":"d","parameters":{"type":"object"}}}]
        });
        let bytes = serde_json::to_vec(&wire).unwrap().len();
        assert_eq!(estimate_input_tokens(&payload), (bytes + 2) / 3);
    }

    #[test]
    fn tool_messages_use_provider_wire_names() {
        let payload = json!({"messages":[{"role":"tool","callId":"c1","content":"done"}]});
        let wire = json!({"messages":[{"role":"tool","tool_call_id":"c1","content":"done"}]});
        assert_eq!(
            estimate_input_tokens(&payload),
            (serde_json::to_vec(&wire).unwrap().len() + 2) / 3
        );
    }

    #[test]
    fn assistant_history_replays_only_typed_reasoning_as_provider_reasoning_content() {
        let payload = json!({
            "messages":[{
                "role":"assistant",
                "content":"answer",
                "blocks":[{"type":"text","text":"answer"},{"type":"reasoning","text":"because"}],
                "toolCalls":[{"id":"c","name":"lookup","arguments":"{}"}]
            }]
        });
        assert_eq!(
            wire_input(&payload),
            json!({"messages":[{
                "role":"assistant",
                "content":"answer",
                "tool_calls":[{"id":"c","type":"function","function":{"name":"lookup","arguments":"{}"}}],
                "reasoning_content":"because"
            }]})
        );
    }
}

fn normalized(raw: &Value) -> Result<Value> {
    if !raw.is_object() {
        return Err(model_error("invalid-usage", false));
    }
    let mut usage = Map::new();
    for (source, target) in [
        ("prompt_tokens", "input"),
        ("completion_tokens", "output"),
        ("prompt_tokens_details.cached_tokens", "cacheRead"),
        ("prompt_tokens_details.cache_write_tokens", "cacheWrite"),
        ("completion_tokens_details.reasoning_tokens", "reasoning"),
    ] {
        let value = source
            .split('.')
            .fold(Some(raw), |v, key| v.and_then(|item| item.get(key)));
        if let Some(value) = value {
            usage.insert(
                target.into(),
                json!(safe_integer(value).ok_or_else(|| model_error("invalid-usage", false))?),
            );
        }
    }
    Ok(Value::Object(usage))
}

fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(value) => value.as_f64().is_some_and(|n| n != 0.0),
        Value::String(value) => !value.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

fn response_error(status: u16, code: Option<&str>) -> Error {
    if matches!(code, Some("context_length_exceeded" | "context_overflow")) {
        model_error("context-overflow", false)
    } else if status == 401 || status == 403 {
        model_error("model-auth", false)
    } else if status == 429 {
        model_error("rate-limit", true)
    } else if status >= 500 {
        model_error("transport", true)
    } else {
        model_error("invalid-request", false)
    }
}

fn append_tool_deltas(
    delta: &Value,
    calls: &mut BTreeMap<u64, (String, String, String)>,
) -> Result<()> {
    let items = delta
        .as_array()
        .ok_or_else(|| model_error("invalid-stream", false))?;
    for item in items {
        let index = item
            .get("index")
            .and_then(Value::as_u64)
            .filter(|n| *n < 64)
            .ok_or_else(|| model_error("invalid-stream", false))?;
        if !calls.contains_key(&index) && calls.len() >= 64 {
            return Err(model_error("invalid-stream", false));
        }
        let call = calls.entry(index).or_default();
        if let Some(id) = item.get("id") {
            call.0.push_str(
                id.as_str()
                    .ok_or_else(|| model_error("invalid-stream", false))?,
            );
        }
        if let Some(kind) = item.get("type") {
            if kind != "function" {
                return Err(model_error("invalid-stream", false));
            }
        }
        if let Some(function) = item.get("function") {
            if !function.is_object() {
                return Err(model_error("invalid-stream", false));
            }
            if let Some(name) = function.get("name") {
                call.1.push_str(
                    name.as_str()
                        .ok_or_else(|| model_error("invalid-stream", false))?,
                );
            }
            if let Some(args) = function.get("arguments") {
                call.2.push_str(
                    args.as_str()
                        .ok_or_else(|| model_error("invalid-stream", false))?,
                );
            }
        }
    }
    Ok(())
}

fn parse_frame(frame: &[u8]) -> Result<Vec<String>> {
    let text = std::str::from_utf8(frame).map_err(|_| model_error("transport", true))?;
    Ok(text
        .split("\r\n")
        .flat_map(|line| line.split('\n'))
        .filter_map(|line| {
            line.strip_prefix("data:")
                .map(|v| v.strip_prefix(' ').unwrap_or(v).to_owned())
        })
        .collect())
}

#[async_trait]
impl Protocol for ChatCompletions {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        let provider = request
            .get("provider")
            .ok_or_else(|| Error::new("invalid-request", 400))?;
        let payload = request
            .get("payload")
            .ok_or_else(|| Error::new("invalid-request", 400))?;
        let secret = request
            .get("secret")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::new("invalid-request", 400))?;
        let base = provider
            .get("baseUrl")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::new("invalid-request", 400))?;
        let mut base = base.to_owned();
        if !base.ends_with('/') {
            base.push('/');
        }
        let url = Url::parse(&base)
            .and_then(|u| u.join("chat/completions"))
            .map_err(|_| model_error("invalid-request", false))?;
        let client = Client::builder()
            .redirect(Policy::none())
            .build()
            .map_err(|_| model_error("transport", true))?;
        let mut body = Map::new();
        body.insert(
            "model".into(),
            payload.get("model").cloned().unwrap_or(Value::Null),
        );
        if let Value::Object(wire) = wire_input(payload) {
            body.extend(wire);
        }
        body.insert("stream".into(), json!(true));
        body.insert("stream_options".into(), json!({"include_usage":true}));
        let limit_field = provider
            .get("outputLimitField")
            .and_then(Value::as_str)
            .unwrap_or("max_completion_tokens");
        body.insert(
            limit_field.into(),
            payload
                .get("maxOutputTokens")
                .cloned()
                .unwrap_or(Value::Null),
        );
        let mut builder = client
            .post(url)
            .header(CONTENT_TYPE, "application/json")
            .header(ACCEPT, "text/event-stream")
            .json(&Value::Object(body));
        let scheme = provider
            .pointer("/auth/scheme")
            .and_then(Value::as_str)
            .unwrap_or("bearer");
        builder = if scheme == "bearer" {
            builder.bearer_auth(secret)
        } else {
            builder.header("x-api-key", secret)
        };
        let response = builder
            .send()
            .await
            .map_err(|_| model_error("transport", true))?;
        let status = response.status().as_u16();
        if !response.status().is_success() {
            let mut error_body = response.bytes_stream();
            let code = futures_util::StreamExt::next(&mut error_body)
                .await
                .and_then(|chunk| chunk.ok())
                .filter(|b| b.len() <= 8192)
                .and_then(|b| serde_json::from_slice::<Value>(&b).ok())
                .and_then(|v| {
                    v.pointer("/error/code")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                });
            return Err(response_error(status, code.as_deref()));
        }
        if !response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("text/event-stream"))
        {
            return Err(model_error("invalid-stream", false));
        }
        let mut bytes = response.bytes_stream();
        let stream = try_stream! {
            let mut buffer = Vec::<u8>::new();
            let mut total = 0usize;
            let mut text = String::new();
            let mut blocks = Vec::<Value>::new();
            let mut finish: Option<&'static str> = None;
            let mut done = false;
            let mut saw_tools = false;
            let mut saw_legacy = false;
            let mut tools = BTreeMap::new();
            let mut final_usage: Option<(Value, Value)> = None;
            while let Some(chunk) = futures_util::StreamExt::next(&mut bytes).await {
                let chunk = chunk.map_err(|_| model_error("transport", true))?;
                total += chunk.len();
                if total > MAX_PROTOCOL_RESPONSE_BYTES { Err(model_error("model-output-too-large", false))?; }
                buffer.extend_from_slice(&chunk);
                loop {
                    let end = (0..buffer.len()).find_map(|i| {
                        if buffer[i..].starts_with(b"\r\n\r\n") { Some((i, 4)) }
                        else if buffer[i..].starts_with(b"\n\r\n") { Some((i, 3)) }
                        else if buffer[i..].starts_with(b"\n\n") { Some((i, 2)) }
                        else { None }
                    });
                    let Some((index, width)) = end else { break; };
                    let frame = buffer.drain(..index).collect::<Vec<_>>();
                    buffer.drain(..width);
                    let lines = parse_frame(&frame)?;
                    if lines.is_empty() { continue; }
                    let encoded = lines.join("\n");
                    if done { Err(model_error("invalid-stream", false))?; }
                    if encoded == "[DONE]" { done = true; continue; }
                    let raw: Value = serde_json::from_str(&encoded).map_err(|_| model_error("invalid-stream", false))?;
                    if raw.get("error").is_some_and(truthy) { Err(model_error("model-error", false))?; }
                    let choices = raw.get("choices").and_then(Value::as_array).ok_or_else(|| model_error("invalid-stream", false))?;
                    if let Some(usage) = raw.get("usage").filter(|v| !v.is_null()) {
                        let usage = normalized(usage)?;
                        let fields = if choices.is_empty() { json!(usage.as_object().unwrap().keys().collect::<Vec<_>>()) } else { json!([]) };
                        yield json!({"type":"usage","usage":usage,"finalFields":fields});
                        final_usage = Some((usage, fields));
                    }
                    for choice in choices {
                        if choice.get("index") != Some(&json!(0)) || finish.is_some() { Err(model_error("invalid-stream", false))?; }
                        let delta = choice.get("delta").unwrap_or(&Value::Null);
                        if let Some(calls) = delta.get("tool_calls") { saw_tools = true; append_tool_deltas(calls, &mut tools)?; }
                        if let Some(legacy) = delta.get("function_call") {
                            if !legacy.is_object() { Err(model_error("invalid-stream", false))?; }
                            saw_tools = true; saw_legacy = true;
                        }
                        if let Some(content) = delta.get("content").filter(|v| !v.is_null()) {
                            let part = content.as_str().ok_or_else(|| model_error("invalid-stream", false))?;
                            text.push_str(part);
                            if !part.is_empty() {
                                let block_index = append_block(&mut blocks, "text", part);
                                yield json!({"type":"delta","kind":"text","blockIndex":block_index,"text":part});
                            }
                        }
                        if let Some(reasoning) = delta.get("reasoning_content").filter(|v| !v.is_null()) {
                            let part = reasoning.as_str().ok_or_else(|| model_error("invalid-stream", false))?;
                            if !part.is_empty() {
                                let block_index = append_block(&mut blocks, "reasoning", part);
                                yield json!({"type":"delta","kind":"reasoning","blockIndex":block_index,"text":part});
                            }
                        }
                        if let Some(reason) = choice.get("finish_reason").filter(|v| !v.is_null()) {
                            finish = Some(match reason.as_str() {
                                Some("length") => "length", Some("stop") => "stop", Some("tool_calls" | "function_call") => "tools",
                                _ => Err(model_error("unsupported-finish-reason", false))?,
                            });
                        }
                    }
                }
            }
            let trailing = std::str::from_utf8(&buffer).map_err(|_| model_error("transport", true))?;
            if !done || finish.is_none() || !trailing.trim().is_empty() { Err(model_error("incomplete-stream", true))?; }
            let mut complete_calls = Vec::new();
            if finish != Some("length") && !saw_legacy {
                let mut ids = std::collections::BTreeSet::new();
                for (_, (id, name, arguments)) in tools {
                    if id.is_empty() || name.is_empty() || !ids.insert(id.clone()) { Err(model_error("invalid-stream", false))?; }
                    complete_calls.push(json!({"id":id,"name":name,"arguments":arguments}));
                }
            }
            let stop = if finish == Some("length") { "length" } else if saw_tools { "tools" } else { finish.unwrap() };
            let mut result = json!({"type":"result","text":text,"stop":stop,"blocks":blocks});
            if !complete_calls.is_empty() { result["toolCalls"] = json!(complete_calls); }
            if let Some((usage, fields)) = final_usage {
                result["finalFields"] = fields;
                result["usage"] = usage;
            }
            yield result;
        };
        Ok(Box::pin(stream))
    }
}

fn append_block(blocks: &mut Vec<Value>, kind: &str, text: &str) -> usize {
    if blocks.last().is_some_and(|block| block["type"] == kind) {
        let index = blocks.len() - 1;
        let prior = blocks[index]["text"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        blocks[index]["text"] = json!(format!("{prior}{text}"));
        index
    } else {
        let index = blocks.len();
        blocks.push(json!({"type":kind,"text":text}));
        index
    }
}
