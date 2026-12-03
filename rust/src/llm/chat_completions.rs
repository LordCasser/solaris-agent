//! Chat Completions wire 实现:请求翻译、输入估算与 SSE 流解码。
//!
//! 帧格式沿用已验证的解析器。正文、推理与工具参数按 UTF-8 字节计入语义上限,
//! 传输层读到的原始字节另计;单帧与未收齐残留另有 1 MiB 上限。

use std::collections::BTreeMap;
use std::time::Instant;

use async_stream::try_stream;
#[cfg(test)]
use async_trait::async_trait;
use reqwest::{
    Url,
    header::{ACCEPT, CONTENT_TYPE, RETRY_AFTER},
};
use serde_json::{Map, Value, json};

use super::proxy::{TransportClient, resolve_env_proxy_for_url};
use super::transport_diagnostics::{
    TransportExtra, clamp_bytes, clamp_elapsed_ms, emit_transport_diagnostic, parse_retry_after_ms,
};
#[cfg(test)]
use crate::definitions::provider::{resolve_effective_provider, strip_model_transport_overrides};
#[cfg(test)]
use crate::llm::Protocol;
use crate::{
    definitions::provider::safe_integer,
    errors::{Error, Result},
    llm::ModelStream,
};

const MIB: u64 = 1024 * 1024;
const SEMANTIC_FLOOR: u64 = MIB;
const SEMANTIC_CAP: u64 = 8 * MIB;
const TRANSPORT_FLOOR: u64 = 4 * MIB;
const TRANSPORT_CAP: u64 = 64 * MIB;
/// 单个 SSE 帧和未收齐的残留各自不超过 1 MiB,与整段传输上限无关。
pub(super) const FRAME_LIMIT: u64 = MIB;
/// 传输计量按至多 8 KiB 分片累加,使已收齐的帧(含 usage)先于后续超限被解析。
pub(super) const STREAM_CHUNK: usize = 8192;

#[cfg(test)]
#[derive(Default)]
pub struct ChatCompletions;

pub(super) fn model_error(code: &str, retryable: bool) -> Error {
    Error::model(code, retryable)
}

/// Build a retryable `transport` error with bounded prose-free `details.transport`.
pub(super) fn transport_error(
    source: &str,
    started: Instant,
    bytes: Option<u64>,
    status: Option<u16>,
) -> Error {
    let mut err = model_error("transport", true);
    if let Some(details) = emit_transport_diagnostic(
        source,
        started,
        TransportExtra {
            bytes: bytes.and_then(|value| i64::try_from(value).ok()),
            status: status.map(i64::from),
        },
    ) {
        err = err.with_details(details);
    }
    err
}

/// Build a retryable `incomplete-stream` error with bounded `{elapsedMs, bytes?}`.
pub(super) fn incomplete_stream_error(started: Instant, bytes: Option<u64>) -> Error {
    let mut details = Map::new();
    details.insert("elapsedMs".into(), json!(clamp_elapsed_ms(started)));
    if let Some(b) = bytes {
        details.insert("bytes".into(), json!(clamp_bytes(b)));
    }
    model_error("incomplete-stream", true).with_details(Value::Object(details))
}

fn is_sse_content_type(raw: &str) -> bool {
    raw.split(';')
        .next()
        .is_some_and(|essence| essence.trim().eq_ignore_ascii_case("text/event-stream"))
}

fn declared_int(value: &Value) -> Option<u64> {
    safe_integer(value).filter(|number| *number >= 1)
}

/// 直调按 wire 名取目录项。`wireModelId` 非空时用它,否则用 `id`。
/// 恰好一条才返回;多条是歧义,不取第一条。没有 models 或没有命中时为 `None`。
pub(super) fn unique_wire_model<'a>(
    provider: &'a Value,
    payload: &'a Value,
) -> Result<Option<&'a Value>> {
    let Some(wire) = payload.get("model").and_then(Value::as_str) else {
        return Ok(None);
    };
    let Some(models) = provider.get("models").and_then(Value::as_array) else {
        return Ok(None);
    };
    let mut found = None;
    for model in models {
        let name = model
            .get("wireModelId")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
            .or_else(|| model.get("id").and_then(Value::as_str));
        if name == Some(wire) {
            if found.is_some() {
                return Err(Error::new("invalid-model", 400));
            }
            found = Some(model);
        }
    }
    Ok(found)
}

/// 语义上限与传输上限。语义是 `min(maxOutputTokens, contextTokens) × 4`,
/// 夹在 1–8 MiB;传输是 `max(4 MiB, 语义 × 8)`,封顶 64 MiB。
/// `streamByteLimit` 只替换传输上限。没有目录项时退到 payload 的输出上限,再退到地板。
pub(super) fn stream_limits(entry: Option<&Value>, payload: &Value) -> (u64, u64) {
    let model = entry.unwrap_or(&Value::Null);
    let max_output = model
        .get("maxOutputTokens")
        .and_then(declared_int)
        .or_else(|| payload.get("maxOutputTokens").and_then(declared_int));
    let context = model.get("contextTokens").and_then(declared_int);
    let tokens = match (max_output, context) {
        (Some(max_output), Some(context)) => max_output.min(context),
        (Some(max_output), None) => max_output,
        (None, Some(context)) => context,
        (None, None) => 0,
    };
    let semantic = SEMANTIC_CAP.min(SEMANTIC_FLOOR.max(tokens.saturating_mul(4)));
    let transport = model
        .get("streamByteLimit")
        .and_then(declared_int)
        .unwrap_or_else(|| TRANSPORT_CAP.min(TRANSPORT_FLOOR.max(semantic.saturating_mul(8))));
    (semantic, transport)
}

pub(super) fn add_semantic(total: u64, value: &str, limit: u64) -> Result<u64> {
    let total = total.saturating_add(value.len() as u64);
    if total > limit {
        return Err(model_error("model-output-too-large", false));
    }
    Ok(total)
}

fn has_live_image_part(parts: Option<&Vec<Value>>) -> bool {
    parts.is_some_and(|arr| {
        arr.iter()
            .any(|p| p["type"].as_str() == Some("image") && p["data"].is_string())
    })
}

fn chat_user_multimodal_content(content: &str, parts: &[Value]) -> Value {
    let mut blocks = Vec::new();
    let mut saw_text_part = false;
    for part in parts {
        match part["type"].as_str() {
            Some("text") => {
                saw_text_part = true;
                if let Some(t) = part["text"].as_str()
                    && !t.is_empty()
                {
                    blocks.push(json!({"type": "text", "text": t}));
                }
            }
            Some("image") => {
                if let (Some(mime), Some(data)) = (part["mediaType"].as_str(), part["data"].as_str())
                {
                    blocks.push(json!({
                        "type": "image_url",
                        "image_url": {"url": format!("data:{mime};base64,{data}")}
                    }));
                }
            }
            _ => {}
        }
    }
    if !saw_text_part && !content.is_empty() {
        blocks.insert(0, json!({"type": "text", "text": content}));
    }
    Value::Array(blocks)
}

pub(crate) fn wire_input(payload: &Value) -> Value {
    let raw_list = payload
        .get("messages")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut messages: Vec<Value> = Vec::with_capacity(raw_list.len());

    for message in &raw_list {
        let role = message.get("role").and_then(Value::as_str);
        let reasoning_content = message["blocks"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|block| block["type"] == "reasoning")
            .map(|block| block["text"].as_str().unwrap_or_default())
            .collect::<String>();
        let is_synthetic = message.get("synthetic").and_then(Value::as_bool) == Some(true);
        let parts_arr = message.get("parts").and_then(Value::as_array);

        match role {
            Some("tool") => {
                let mut text_content = message
                    .get("content")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                // P0-1: NEVER fabricate a `role: "user"` message to carry tool images in chat-completions!
                // Deterministically degrade tool result images in-place inside `role: "tool"` string content.
                if has_live_image_part(parts_arr)
                    && let Some(parts) = parts_arr
                {
                    for p in parts {
                        if p["type"].as_str() == Some("image")
                            && let Some(mime) = p["mediaType"].as_str()
                        {
                            let bytes = p["bytes"].as_u64().unwrap_or(0);
                            let ref_str = p
                                .get("ref")
                                .and_then(Value::as_str)
                                .or_else(|| p.get("artifactRef").and_then(Value::as_str))
                                .or_else(|| p.get("sha256").and_then(Value::as_str))
                                .unwrap_or("inline");
                            if !text_content.is_empty() {
                                text_content.push('\n');
                            }
                            text_content.push_str(&format!(
                                "[Image omitted in chat-completions tool result: mediaType={mime}, bytes={bytes}, ref={ref_str}]"
                            ));
                        }
                    }
                }
                messages.push(json!({
                    "role": "tool",
                    "tool_call_id": message.get("callId"),
                    "content": text_content,
                }));
            }
            Some("assistant")
                if message
                    .get("toolCalls")
                    .and_then(Value::as_array)
                    .is_some_and(|calls| !calls.is_empty()) =>
            {
                let calls: Vec<Value> = message["toolCalls"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|call| {
                        json!({
                            "id": call.get("id"),
                            "type": "function",
                            "function": {
                                "name": call.get("name"),
                                "arguments": call.get("arguments")
                            }
                        })
                    })
                    .collect();
                let mut wire = json!({
                    "role": "assistant",
                    "content": message.get("content"),
                    "tool_calls": calls
                });
                if !reasoning_content.is_empty() {
                    wire["reasoning_content"] = json!(reasoning_content);
                } else if is_synthetic {
                    // Reasoning models require reasoning_content on tool_calls assistant messages.
                    wire["reasoning_content"] = json!("");
                }
                messages.push(wire);
            }
            Some("assistant") => {
                let mut wire = json!({"role": "assistant", "content": message.get("content")});
                if !reasoning_content.is_empty() {
                    wire["reasoning_content"] = json!(reasoning_content);
                }
                messages.push(wire);
            }
            Some("user") if has_live_image_part(parts_arr) => {
                let text = message
                    .get("content")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                messages.push(json!({
                    "role": "user",
                    "content": chat_user_multimodal_content(text, parts_arr.unwrap()),
                }));
            }
            _ => {
                messages.push(json!({
                    "role": message.get("role"),
                    "content": message.get("content"),
                }));
            }
        }
    }

    let mut result = Map::new();
    result.insert("messages".into(), json!(messages));
    if let Some(tools) = payload.get("tools").and_then(Value::as_array) {
        result.insert("tools".into(), json!(tools.iter().map(|tool| json!({"type":"function","function":{"name":tool.get("name"),"description":tool.get("description"),"parameters":tool.get("parameters")}})).collect::<Vec<_>>()));
        if !tools.is_empty()
            && let Some(choice) = payload.get("toolChoice").filter(|v| !v.is_null())
        {
            result.insert("tool_choice".into(), choice.clone());
        }
    }
    if let Some(fmt) = payload.get("responseFormat").filter(|v| !v.is_null()) {
        result.insert("response_format".into(), fmt.clone());
    }
    if let Some(eff) = payload.get("reasoningEffort").filter(|v| !v.is_null()) {
        result.insert("reasoning_effort".into(), eff.clone());
    }
    Value::Object(result)
}

pub(crate) const DEFAULT_VISION_FALLBACK_TOKENS: usize = 1_600;

/// Conservative tile-based vision token estimate (never inflates by base64 string byte count).
pub(crate) fn estimate_image_part_tokens(part: &Value) -> usize {
    if let (Some(w), Some(h)) = (part["width"].as_u64(), part["height"].as_u64())
        && w > 0
        && h > 0
    {
        let tiles = w.div_ceil(512).saturating_mul(h.div_ceil(512));
        return (tiles.saturating_mul(170).saturating_add(85)).clamp(255, 2560) as usize;
    }
    DEFAULT_VISION_FALLBACK_TOKENS
}

pub(crate) fn estimate_input_tokens(payload: &Value) -> usize {
    let mut vision_tokens = 0usize;
    let mut has_images = false;
    if let Some(msgs) = payload.get("messages").and_then(Value::as_array) {
        for m in msgs {
            if let Some(parts) = m.get("parts").and_then(Value::as_array) {
                for p in parts {
                    if p["type"].as_str() == Some("image") && p["data"].is_string() {
                        has_images = true;
                        vision_tokens = vision_tokens.saturating_add(
                            estimate_image_part_tokens(p),
                        );
                    }
                }
            }
        }
    }
    if !has_images {
        return (serde_json::to_vec(&wire_input(payload)).map_or(0, |bytes| bytes.len()) + 2) / 3;
    }
    let mut stripped = payload.clone();
    if let Some(msgs) = stripped.get_mut("messages").and_then(Value::as_array_mut) {
        for m in msgs {
            if let Some(obj) = m.as_object_mut() {
                obj.remove("parts");
            }
        }
    }
    let text_tokens =
        (serde_json::to_vec(&wire_input(&stripped)).map_or(0, |bytes| bytes.len()) + 2) / 3;
    text_tokens.saturating_add(vision_tokens)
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

/// 2xx 非 SSE 响应体只读前 64 KiB;多读的 1 字节只用于发现截断,不解码。
const NON_SSE_LIMIT: usize = 64 * 1024;

/// `error.code` / `error.type` 的 wire 词表,顺序与 [`response_error`] 相同:
/// 上下文码优先于状态,401/403、429 之后是 ≥500。并发冲突与 429 同桶,
/// 都是可重试的容量失败。`api_error` 单独成不可重试桶:上游既用它表示瞬时
/// 故障,也用它表示确定性失败(例如 reasoning 吃光输出预算),token 本身
/// 不足以判可重试;它保留自报 token 的诊断,但不进入 `transport`。
const TOKEN_CLASSES: [(&[&str], &str, bool); 5] = [
    (
        &["context_length_exceeded", "context_overflow"],
        "context-overflow",
        false,
    ),
    (
        &[
            "authentication_error",
            "permission_error",
            "invalid_api_key",
            "invalid_authentication",
            "permission_denied",
            "access_denied",
        ],
        "model-auth",
        false,
    ),
    (
        &[
            "rate_limit_exceeded",
            "rate_limit_error",
            "rate_limit",
            "too_many_requests",
            "insufficient_quota",
            "concurrency_limit",
            "concurrency_limit_exceeded",
            "concurrency_exceeded",
            "too_many_concurrent_requests",
            "concurrent_requests",
            "request_concurrency_exceeded",
        ],
        "rate-limit",
        true,
    ),
    (
        &[
            "server_error",
            "internal_error",
            "internal_server_error",
            "bad_gateway",
            "service_unavailable",
            "gateway_timeout",
            "upstream_error",
            "overloaded",
            "overloaded_error",
            "engine_overloaded",
        ],
        "transport",
        true,
    ),
    (&["api_error"], "model-error", false),
];

/// `error.code` 里携带的 HTTP 状态:100–599 的整数或纯数字串,bool 与自由文本不算。
fn status_number(value: Option<&Value>) -> Option<u16> {
    let number = match value? {
        Value::Number(number) => number.as_u64()?,
        Value::String(text) if text.chars().all(|c| c.is_ascii_digit()) => text.parse().ok()?,
        _ => return None,
    };
    u16::try_from(number)
        .ok()
        .filter(|n| (100..=599).contains(n))
}

fn token_class(error: &Map<String, Value>) -> Option<(&'static str, bool)> {
    for &(tokens, code, retryable) in &TOKEN_CLASSES {
        let hit = [error.get("code"), error.get("type")]
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .any(|value| tokens.contains(&value));
        if hit {
            return Some((code, retryable));
        }
    }
    None
}

/// 已解析的 `{"error":{...}}` 沿用非 2xx 的状态表;词未命中时看 `code` 里的状态。
///
/// transport 词表和内嵌 5xx 是两条诊断,都不是这一次 HTTP 响应的状态。
fn error_object(status: u16, error: &Map<String, Value>, started: Instant, bytes: u64) -> Error {
    if let Some((code, retryable)) = token_class(error) {
        if code == "transport" {
            return transport_error("non-sse-error-token", started, Some(bytes), None);
        }
        return model_error(code, retryable);
    }
    if let Some(embedded) = status_number(error.get("code"))
        .filter(|status| matches!(status, 401 | 403 | 429) || *status >= 500)
    {
        let failure = response_error(embedded, None);
        if failure.code == "transport" {
            return transport_error(
                "non-sse-embedded-status",
                started,
                Some(bytes),
                Some(embedded),
            );
        }
        return failure;
    }
    response_error(status, None)
}

/// 流内 `error` 帧的分类。对象形状与 2xx 非 SSE 共用 [`TOKEN_CLASSES`]:
/// 先 `error.code`、后 `error.type`,类顺序同 [`response_error`];词未命中时
/// `error.code` 里的 401/403/429/≥500 回退状态表。其余形状和未命中 token
/// 都是不可重试的 `model-error`,不是非 SSE 的 `invalid-request` 形状失败;
/// 能收到诊断的帧另附 token-only 的 `details.upstream`。
pub(super) fn stream_error(value: &Value, started: Instant, bytes: u64) -> Error {
    let Some(error) = value.as_object() else {
        return model_error("model-error", false);
    };
    let (code, retryable) = match token_class(error) {
        Some(placed) => placed,
        None => {
            if let Some(status) = status_number(error.get("code"))
                .filter(|status| matches!(status, 401 | 403 | 429) || *status >= 500)
            {
                let failure = response_error(status, None);
                if failure.code == "transport" {
                    return transport_error("sse-embedded-status", started, Some(bytes), Some(status));
                }
                return failure;
            }
            ("model-error", false)
        }
    };
    if code == "transport" {
        return transport_error("sse-error-token", started, Some(bytes), None);
    }
    let classified = model_error(code, retryable);
    if code != "model-error" {
        return classified;
    }
    match upstream_details(error) {
        Some(details) => classified.with_details(details),
        None => classified,
    }
}

/// 未能分桶的 `error` 帧的唯一诊断:它自报的受控 `type` token。
///
/// 只复制 token,不复制 `message`、原始对象、嵌套字段或 `status`:上游散文可能
/// 回显请求正文片段,而 512 字节截断不是脱敏,分类也从不读它,因此散文不进入
/// 持久事实。token 是受控 ASCII 形状,结构上不携带材料,这条路径因此仍走「不触发
/// 材料授权」。token 缺失或不合法时整块省略,不写 `{"upstream":{}}`。
fn upstream_details(error: &Map<String, Value>) -> Option<Value> {
    let token = error
        .get("type")
        .and_then(Value::as_str)
        .filter(|token| token_shaped(token))?;
    Some(json!({"upstream": {"type": token}}))
}

/// 受控短 token:非空、至多 64 字节、只含 ASCII 字母数字与 `_.:-`。
fn token_shaped(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 64
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | ':' | '-'))
}

/// 已读到、且短到可以当诊断保留的 wire code。
fn short_token(value: Option<&Value>) -> Option<&str> {
    let text = value?.as_str()?;
    token_shaped(text).then_some(text)
}

fn diagnostic_code(parsed: Option<&Value>) -> Option<&str> {
    let fields = parsed?.as_object()?;
    short_token(fields.get("error")).or_else(|| short_token(fields.get("code")))
}

/// 只有 2xx 非 SSE 的兜底错误附 `{status, code?}`:HTTP 状态与已读到的短 wire
/// code,不含正文、`message` 或原始字节。
fn invalid_stream_seen(status: u16, parsed: Option<&Value>) -> Error {
    let mut details = Map::new();
    details.insert("status".into(), json!(status));
    if let Some(code) = diagnostic_code(parsed) {
        details.insert("code".into(), json!(code));
    }
    model_error("invalid-stream", false).with_details(Value::Object(details))
}

/// 有界文本:被上限切开的最后一个字符可以丢掉,更早的非法字节一律不解析。
fn bounded_text(sample: &[u8], truncated: bool) -> Option<&str> {
    let data = &sample[..sample.len().min(NON_SSE_LIMIT)];
    match std::str::from_utf8(data) {
        Ok(text) => Some(text),
        Err(error) if truncated && error.valid_up_to() + 3 >= data.len() => {
            std::str::from_utf8(&data[..error.valid_up_to()]).ok()
        }
        Err(_) => None,
    }
}

/// 开头一个完整 JSON 值即可;值之后的字节丢弃,不复制到错误里。
fn first_json_value(text: &str) -> Option<Value> {
    if text.starts_with([' ', '\t', '\n', '\r']) {
        return None;
    }
    serde_json::Deserializer::from_str(text)
        .into_iter::<Value>()
        .next()?
        .ok()
}

/// 2xx 但不是 `text/event-stream`:开头一个完整 JSON 值且是 `{"error":{...}}`
/// 时按状态表分类,其余形状仍是不可重试的 `invalid-stream`。
fn non_sse_error(
    status: u16,
    sample: &[u8],
    truncated: bool,
    started: Instant,
    bytes: u64,
) -> Error {
    let parsed = bounded_text(sample, truncated).and_then(first_json_value);
    match parsed
        .as_ref()
        .and_then(|value| value.get("error"))
        .and_then(Value::as_object)
    {
        Some(error) => error_object(status, error, started, bytes),
        None => invalid_stream_seen(status, parsed.as_ref()),
    }
}

fn append_tool_deltas(
    delta: &Value,
    calls: &mut BTreeMap<u64, (String, String, String)>,
) -> Result<Vec<String>> {
    let items = delta
        .as_array()
        .ok_or_else(|| model_error("invalid-stream", false))?;
    let mut arguments = Vec::new();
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
                let text = args
                    .as_str()
                    .ok_or_else(|| model_error("invalid-stream", false))?;
                arguments.push(text.to_owned());
                call.2.push_str(text);
            }
        }
    }
    Ok(arguments)
}

pub(super) fn parse_frame(frame: &[u8]) -> Result<Vec<String>> {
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

pub(super) fn parse_event_frame(frame: &[u8]) -> Result<(Option<String>, Vec<String>)> {
    let text = std::str::from_utf8(frame).map_err(|_| model_error("transport", true))?;
    let mut event_name: Option<String> = None;
    let mut data_lines: Vec<String> = Vec::new();
    for line in text.split("\r\n").flat_map(|l| l.split('\n')) {
        if let Some(ev) = line.strip_prefix("event:") {
            event_name = Some(ev.strip_prefix(' ').unwrap_or(ev).trim().to_owned());
        } else if let Some(d) = line.strip_prefix("data:") {
            data_lines.push(d.strip_prefix(' ').unwrap_or(d).to_owned());
        }
    }
    Ok((event_name, data_lines))
}

pub(super) fn request_url_with_suffix(provider: &Value, default_suffix: &str) -> Result<Url> {
    let endpoint = &provider["endpoint"];
    let mut url = if let Some(exact) = endpoint.get("url").and_then(Value::as_str) {
        Url::parse(exact)
    } else {
        let base = provider
            .get("baseUrl")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::new("invalid-request", 400))?;
        let mut base = base.to_owned();
        if !base.ends_with('/') {
            base.push('/');
        }
        Url::parse(&base).and_then(|url| url.join(default_suffix))
    }
    .map_err(|_| model_error("invalid-request", false))?;
    if let Some(query) = endpoint
        .get("query")
        .and_then(Value::as_object)
        .filter(|query| !query.is_empty())
    {
        url.query_pairs_mut().extend_pairs(
            query
                .iter()
                .filter_map(|(name, value)| value.as_str().map(|value| (name, value))),
        );
    }
    Ok(url)
}

/// Shared SSE POST transport opener used by `chat_completions`, `openai_responses`, and `anthropic_messages`.
pub(super) async fn open_sse_response(
    provider: &Value,
    default_suffix: &str,
    default_headers: &[(&str, &str)],
    secret: &str,
    body: Value,
    transport: &TransportClient,
) -> Result<(reqwest::Response, Instant)> {
    let url = request_url_with_suffix(provider, default_suffix)?;
    let started = Instant::now();
    // In `ProxyConfig::Env` mode, pre-validate any selected env proxy for this target URL
    // BEFORE sending so malformed or unsupported-scheme (e.g. `socks5://`) values fail closed
    // with retryable `transport` / `send-exception` (zero env value / credential leak).
    if transport.is_env_mode() {
        resolve_env_proxy_for_url(&url)
            .map_err(|_| transport_error("send-exception", started, None, None))?;
    }
    let client = transport
        .client()
        .map_err(|_| transport_error("send-exception", started, None, None))?;
    let mut builder = client
        .post(url)
        .header(CONTENT_TYPE, "application/json")
        .header(ACCEPT, "text/event-stream")
        .json(&body);
    let custom_headers = provider
        .pointer("/endpoint/headers")
        .and_then(Value::as_object);
    for &(def_name, def_val) in default_headers {
        let overridden = custom_headers.is_some_and(|map| {
            map.keys()
                .any(|k| k.eq_ignore_ascii_case(def_name))
        });
        if !overridden {
            builder = builder.header(def_name, def_val);
        }
    }
    if let Some(headers) = custom_headers {
        for (name, value) in headers {
            if let Some(value) = value.as_str() {
                builder = builder.header(name.as_str(), value);
            }
        }
    }
    let auth = &provider["auth"];
    let scheme = auth
        .get("scheme")
        .and_then(Value::as_str)
        .unwrap_or("bearer");
    builder = if scheme == "bearer" {
        builder.bearer_auth(secret)
    } else {
        let name = auth
            .get("header")
            .and_then(Value::as_str)
            .unwrap_or("x-api-key");
        builder.header(name, secret)
    };
    let response = builder
        .send()
        .await
        .map_err(|_| transport_error("send-exception", started, None, None))?;
    let status = response.status().as_u16();
    if !response.status().is_success() {
        // Direct HTTP forward proxy 407 maps to non-retryable `invalid-request` with zero details/body leak.
        if status == 407 {
            return Err(model_error("invalid-request", false));
        }
        // Parse Retry-After BEFORE consuming response body (only on real HTTP 429 / 503).
        let retry_after_ms = if status == 429 || status == 503 {
            response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(|raw| parse_retry_after_ms(raw, crate::util::time::now_ms()))
        } else {
            None
        };
        let mut error_body = response.bytes_stream();
        let mut body_buf = Vec::new();
        while body_buf.len() <= 8192 {
            let Some(chunk) = futures_util::StreamExt::next(&mut error_body).await else {
                break;
            };
            let Ok(chunk) = chunk else { break };
            let room = 8193 - body_buf.len();
            body_buf.extend_from_slice(&chunk[..chunk.len().min(room)]);
        }
        let code = if body_buf.len() <= 8192 {
            serde_json::from_slice::<Value>(&body_buf).ok().and_then(|v| {
                v.pointer("/error/code")
                    .and_then(Value::as_str)
                    .or_else(|| v.pointer("/error/type").and_then(Value::as_str))
                    .map(str::to_owned)
            })
        } else {
            None
        };
        let mut failure = response_error(status, code.as_deref());
        // Only real HTTP 5xx (NOT overridden to context-overflow) gets `http-response-5xx` & 503 Retry-After.
        if failure.code == "transport" {
            failure = transport_error("http-response-5xx", started, None, Some(status));
            if status == 503
                && let Some(ms) = retry_after_ms
            {
                failure.retry_after_ms = ms;
            }
        } else if failure.code == "rate-limit" {
            let mut details = Map::new();
            details.insert("status".into(), json!(429));
            if let Some(ms) = retry_after_ms {
                failure.retry_after_ms = ms;
                details.insert("retryAfterMs".into(), json!(ms));
            }
            failure = failure.with_details(Value::Object(details));
        }
        return Err(failure);
    }
    if !response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(is_sse_content_type)
    {
        let mut body_stream = response.bytes_stream();
        let mut sample = Vec::with_capacity(NON_SSE_LIMIT + 1);
        while sample.len() <= NON_SSE_LIMIT {
            let Some(chunk) = futures_util::StreamExt::next(&mut body_stream).await else {
                break;
            };
            let Ok(chunk) = chunk else { break };
            let room = NON_SSE_LIMIT + 1 - sample.len();
            sample.extend_from_slice(&chunk[..chunk.len().min(room)]);
        }
        let truncated = sample.len() > NON_SSE_LIMIT;
        return Err(non_sse_error(
            status,
            &sample,
            truncated,
            started,
            sample.len() as u64,
        ));
    }
    Ok((response, started))
}

/// 内置 Chat 的发送入口。`entry` 是调用方已选定的目录项,上限只读这一项。
/// wire 体的 `model` 仍是 `payload.model`,不改写。
pub(crate) async fn stream_selected_with_transport(
    request: Value,
    entry: &Value,
    transport: &TransportClient,
) -> Result<ModelStream> {
    open_stream(request, Some(entry), transport).await
}

async fn open_stream(
    request: Value,
    entry: Option<&Value>,
    transport: &TransportClient,
) -> Result<ModelStream> {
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
    let (response, started) = open_sse_response(
        provider,
        "chat/completions",
        &[],
        secret,
        Value::Object(body),
        transport,
    )
    .await?;
    let mut bytes = response.bytes_stream();
    let (semantic_limit, stream_limit) = stream_limits(entry, payload);
    let stream = try_stream! {
        let mut buffer = Vec::<u8>::new();
        let mut total = 0u64;
        let mut semantic = 0u64;
        let mut text = String::new();
        let mut blocks = Vec::<Value>::new();
        let mut finish: Option<&'static str> = None;
        let mut done = false;
        let mut saw_legacy = false;
        let mut tools = BTreeMap::new();
        let mut final_usage: Option<(Value, Value)> = None;
        while let Some(chunk) = futures_util::StreamExt::next(&mut bytes).await {
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(_) => {
                    Err(transport_error("stream-read-exception", started, Some(total), None))?
                }
            };
            let mut offset = 0;
            while offset < chunk.len() {
            let end = (offset + STREAM_CHUNK).min(chunk.len());
            total = total.saturating_add((end - offset) as u64);
            if total > stream_limit { Err(model_error("model-stream-too-large", false))?; }
            buffer.extend_from_slice(&chunk[offset..end]);
            offset = end;
            loop {
                let end = (0..buffer.len()).find_map(|i| {
                    if buffer[i..].starts_with(b"\r\n\r\n") { Some((i, 4)) }
                    else if buffer[i..].starts_with(b"\n\r\n") { Some((i, 3)) }
                    else if buffer[i..].starts_with(b"\n\n") { Some((i, 2)) }
                    else { None }
                });
                let Some((index, width)) = end else {
                    if buffer.len() as u64 > FRAME_LIMIT {
                        Err(model_error("model-stream-too-large", false))?;
                    }
                    break;
                };
                let frame = buffer.drain(..index).collect::<Vec<_>>();
                buffer.drain(..width);
                if frame.len() as u64 > FRAME_LIMIT {
                    Err(model_error("model-stream-too-large", false))?;
                }
                let lines = match parse_frame(&frame) {
                    Ok(lines) => lines,
                    Err(error) => {
                        if error.code == "transport" {
                            Err(transport_error("stream-read-exception", started, Some(total), None))?
                        }
                        Err(error)?
                    }
                };
                if lines.is_empty() { continue; }
                let encoded = lines.join("\n");
                if done { Err(model_error("invalid-stream", false))?; }
                if encoded == "[DONE]" { done = true; continue; }
                let raw: Value = serde_json::from_str(&encoded).map_err(|_| model_error("invalid-stream", false))?;
                if let Some(error) = raw.get("error").filter(|value| truthy(value)) {
                    Err(stream_error(error, started, total))?;
                }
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
                    // 缺省与 JSON null 是空增量。其余非对象与 Python
                    // `delta is not None and not isinstance(delta, dict)` 相同,
                    // 不能让 `Value::get` 的 None 把畸形帧当成没有增量。
                    if !delta.is_null() && !delta.is_object() {
                        Err(model_error("invalid-stream", false))?;
                    }
                    if let Some(calls) = delta.get("tool_calls") {
                        for fragment in append_tool_deltas(calls, &mut tools)? {
                            semantic = add_semantic(semantic, &fragment, semantic_limit)?;
                        }
                    }
                    if let Some(legacy) = delta.get("function_call") {
                        if !legacy.is_object() { Err(model_error("invalid-stream", false))?; }
                        saw_legacy = true;
                    }
                    if let Some(content) = delta.get("content").filter(|v| !v.is_null()) {
                        let part = content.as_str().ok_or_else(|| model_error("invalid-stream", false))?;
                        semantic = add_semantic(semantic, part, semantic_limit)?;
                        text.push_str(part);
                        if !part.is_empty() {
                            let block_index = append_block(&mut blocks, "text", part);
                            yield json!({"type":"delta","kind":"text","blockIndex":block_index,"text":part});
                        }
                    }
                    if let Some(reasoning) = delta.get("reasoning_content").filter(|v| !v.is_null()) {
                        let part = reasoning.as_str().ok_or_else(|| model_error("invalid-stream", false))?;
                        semantic = add_semantic(semantic, part, semantic_limit)?;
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
        }
        if buffer.len() as u64 > FRAME_LIMIT {
            Err(model_error("model-stream-too-large", false))?;
        }
        let trailing = match std::str::from_utf8(&buffer) {
            Ok(trailing) => trailing,
            Err(_) => {
                Err(transport_error("stream-read-exception", started, Some(total), None))?
            }
        };
        if !done || finish.is_none() || !trailing.trim().is_empty() {
            Err(incomplete_stream_error(started, Some(total)))?;
        }
        if saw_legacy && finish != Some("length") { Err(model_error("invalid-stream", false))?; }
        let mut complete_calls = Vec::new();
        if finish != Some("length") {
            let mut ids = std::collections::BTreeSet::new();
            for (_, (id, name, arguments)) in tools {
                if id.is_empty() || name.is_empty() || !ids.insert(id.clone()) { Err(model_error("invalid-stream", false))?; }
                complete_calls.push(json!({"id":id,"name":name,"arguments":arguments}));
            }
        }
        // 兼容服务会用 stop 结束完整工具轮次;收成 tools 后与 tool_calls 同一路径。
        if finish == Some("stop") && !complete_calls.is_empty() {
            finish = Some("tools");
        }
        let stop = finish.unwrap();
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

#[cfg(test)]
fn direct_entry(request: &Value) -> Result<Option<Value>> {
    let provider = request
        .get("provider")
        .ok_or_else(|| Error::new("invalid-request", 400))?;
    let payload = request
        .get("payload")
        .ok_or_else(|| Error::new("invalid-request", 400))?;
    Ok(unique_wire_model(provider, payload)?.cloned())
}

#[cfg(test)]
#[async_trait]
impl Protocol for ChatCompletions {
    async fn stream(&self, mut request: Value) -> Result<ModelStream> {
        // 旧直调只接受唯一 wire 名。SDK 派发不走这里,也不按 wire 名取第一条。
        let matched = direct_entry(&request)?;
        let stripped = if let Some(ref entry) = matched {
            if let Some(raw_provider) = request.get("provider") {
                let eff = resolve_effective_provider(raw_provider, entry);
                if let Some(obj) = request.as_object_mut() {
                    obj.insert("provider".into(), eff);
                }
            }
            Some(strip_model_transport_overrides(entry))
        } else {
            None
        };
        open_stream(request, stripped.as_ref(), &TransportClient::DirectLazy).await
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


#[cfg(test)]
pub(crate) fn test_token_classes() -> &'static [(&'static [&'static str], &'static str, bool)] {
    &TOKEN_CLASSES
}

#[cfg(test)]
pub(crate) fn test_response_error(status: u16, code: Option<&str>) -> Error {
    response_error(status, code)
}

#[cfg(test)]
pub(crate) fn test_error_object(
    status: u16,
    error: &Map<String, Value>,
    started: Instant,
    bytes: u64,
) -> Error {
    error_object(status, error, started, bytes)
}

#[cfg(test)]
pub(crate) fn test_stream_error(value: &Value, started: Instant, bytes: u64) -> Error {
    stream_error(value, started, bytes)
}

#[cfg(test)]
pub(crate) fn test_non_sse_error(
    status: u16,
    sample: &[u8],
    truncated: bool,
    started: Instant,
    bytes: u64,
) -> Error {
    non_sse_error(status, sample, truncated, started, bytes)
}

#[cfg(test)]
pub(crate) fn test_transport_error(
    source: &str,
    started: Instant,
    bytes: Option<u64>,
    status: Option<u16>,
) -> Error {
    transport_error(source, started, bytes, status)
}

#[cfg(test)]
pub(crate) fn test_incomplete_stream_error(started: Instant, bytes: Option<u64>) -> Error {
    incomplete_stream_error(started, bytes)
}

#[cfg(test)]
pub(crate) fn test_add_semantic(total: u64, value: &str, limit: u64) -> Result<u64> {
    add_semantic(total, value, limit)
}

#[cfg(test)]
mod tests;
