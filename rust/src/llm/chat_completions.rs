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
    Client, Url,
    header::{ACCEPT, CONTENT_TYPE},
    redirect::Policy,
};
use serde_json::{Map, Value, json};

use super::transport_diagnostics::{TransportExtra, emit_transport_diagnostic};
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

fn protocol_client() -> Result<Client> {
    // 归因描述到上游的这一跳。环境代理会把连接拒绝改写成自己的 5xx。
    Client::builder()
        .redirect(Policy::none())
        .no_proxy()
        .build()
        .map_err(|_| model_error("transport", true))
}

pub(super) fn model_error(code: &str, retryable: bool) -> Error {
    Error::model(code, retryable)
}

/// 一条 transport 归并。只交来源和数字;错误文本、异常种类和 URL 没有参数位。
pub(super) fn note_transport(source: &str, started: Instant, bytes: Option<u64>, status: Option<u16>) {
    emit_transport_diagnostic(
        source,
        started,
        TransportExtra {
            bytes: bytes.and_then(|value| i64::try_from(value).ok()),
            status: status.map(i64::from),
        },
    );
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
                            crate::core::tool::image_artifact::estimate_image_part_tokens(p),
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

    #[test]
    fn ceilings_follow_the_declared_window_and_stream_byte_limit() {
        let mib = 1024 * 1024u64;
        let cases = [
            (8192u64, 1_000_000u64, None, mib, 8 * mib),
            (300_000, 1_000_000, None, 1_200_000, 9_600_000),
            (3_000_000, 3_000_000, None, 8 * mib, 64 * mib),
            (1, 1, None, mib, 8 * mib),
            (300_000, 1_000_000, Some(5_000_000u64), 1_200_000, 5_000_000),
            (8192, 1_000_000, Some(12 * mib), mib, 12 * mib),
        ];
        for (max_output, context, limit, semantic, transport) in cases {
            let mut model =
                json!({"id":"text","maxOutputTokens":max_output,"contextTokens":context});
            if let Some(limit) = limit {
                model["streamByteLimit"] = json!(limit);
            }
            let payload = json!({"model":"text","maxOutputTokens":max_output});
            assert_eq!(
                super::stream_limits(Some(&model), &payload),
                (semantic, transport),
                "maxOutput {max_output} context {context}"
            );
        }
    }

    #[test]
    fn direct_calls_keep_a_unique_wire_match_and_reject_ambiguity() {
        let provider = json!({"models":[
            {"id":"first","wireModelId":"left","maxOutputTokens":8192,"contextTokens":1000000,"streamByteLimit":2048},
            {"id":"second","wireModelId":"right","maxOutputTokens":300000,"contextTokens":1000000,"streamByteLimit":4096}
        ]});
        let payload = json!({"model":"right","maxOutputTokens":8192});
        let entry = super::unique_wire_model(&provider, &payload)
            .unwrap()
            .unwrap();
        assert_eq!(entry["id"], "second");
        assert_eq!(super::stream_limits(Some(entry), &payload).1, 4096);

        let ambiguous = json!({"models":[
            {"id":"a","wireModelId":"shared","maxOutputTokens":8192,"contextTokens":1000000,"streamByteLimit":1024},
            {"id":"b","wireModelId":"shared","maxOutputTokens":8192,"contextTokens":1000000,"streamByteLimit":4096}
        ]});
        let error = super::unique_wire_model(&ambiguous, &json!({"model":"shared"})).unwrap_err();
        assert_eq!(error.code, "invalid-model");
        assert_eq!(error.status, 400);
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
            note_transport("non-sse-error-token", started, Some(bytes), None);
        }
        return model_error(code, retryable);
    }
    if let Some(embedded) = status_number(error.get("code"))
        .filter(|status| matches!(status, 401 | 403 | 429) || *status >= 500)
    {
        let failure = response_error(embedded, None);
        if failure.code == "transport" {
            note_transport(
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
                    note_transport("sse-embedded-status", started, Some(bytes), Some(status));
                }
                return failure;
            }
            ("model-error", false)
        }
    };
    if code == "transport" {
        note_transport("sse-error-token", started, Some(bytes), None);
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

#[cfg(test)]
mod non_sse {
    use serde_json::{Value, json};

    use std::time::Instant;

    use super::{NON_SSE_LIMIT, non_sse_error};
    use crate::errors::Error;

    fn classify(body: &[u8]) -> Error {
        non_sse_error(200, body, false, Instant::now(), body.len() as u64)
    }

    #[test]
    fn wire_tokens_share_the_non_2xx_status_table() {
        let cases = [
            (
                json!({"error":{"code":"context_length_exceeded"}}),
                "context-overflow",
                false,
            ),
            (
                json!({"error":{"code":"context_overflow"}}),
                "context-overflow",
                false,
            ),
            (
                json!({"error":{"type":"authentication_error"}}),
                "model-auth",
                false,
            ),
            (
                json!({"error":{"code":"invalid_api_key"}}),
                "model-auth",
                false,
            ),
            (
                json!({"error":{"type":"access_denied"}}),
                "model-auth",
                false,
            ),
            (
                json!({"error":{"code":"rate_limit_exceeded"}}),
                "rate-limit",
                true,
            ),
            (
                json!({"error":{"type":"too_many_requests"}}),
                "rate-limit",
                true,
            ),
            (
                json!({"error":{"code":"concurrency_exceeded"}}),
                "rate-limit",
                true,
            ),
            (
                json!({"error":{"code":"request_concurrency_exceeded"}}),
                "rate-limit",
                true,
            ),
            (json!({"error":{"type":"server_error"}}), "transport", true),
            (
                json!({"error":{"code":"engine_overloaded"}}),
                "transport",
                true,
            ),
            // `api_error` 同时指瞬时故障与确定性失败,不能据 token 判可重试;
            // 它是独立的不可重试桶,诊断不进非 SSE 的 details。
            (
                json!({"error":{"type":"api_error","message":"sk-LEAK-MSG"}}),
                "model-error",
                false,
            ),
            (json!({"error":{"code":"api_error"}}), "model-error", false),
            // 类的顺序与 response_error 一致:429 桶先于 ≥500,code 先于 type。
            (
                json!({"error":{"code":"rate_limit_exceeded","type":"server_error"}}),
                "rate-limit",
                true,
            ),
            (
                json!({"error":{"code":"concurrency_limit","type":"api_error"}}),
                "rate-limit",
                true,
            ),
            // 未命中的自由文本与空对象仍落在非 SSE 的 invalid-request。
            (
                json!({"error":{"type":"invalid_request_error"}}),
                "invalid-request",
                false,
            ),
            (
                json!({"error":{"type":"weird_error"}}),
                "invalid-request",
                false,
            ),
            (
                json!({"error":{"code":"unknown_parameter"}}),
                "invalid-request",
                false,
            ),
            (json!({"error":{}}), "invalid-request", false),
        ];
        for (body, code, retryable) in cases {
            let error = classify(body.to_string().as_bytes());
            assert_eq!(error.code, code, "{body}");
            assert_eq!(error.retryable, retryable, "{body}");
            assert_eq!(error.details, None, "{body}");
        }
    }

    #[test]
    fn embedded_status_numbers_follow_the_non_2xx_table() {
        let cases = [
            (json!({"error":{"code":401}}), "model-auth", false),
            (json!({"error":{"code":"403"}}), "model-auth", false),
            (json!({"error":{"code":429}}), "rate-limit", true),
            (json!({"error":{"code":"429"}}), "rate-limit", true),
            (json!({"error":{"code":503}}), "transport", true),
            (json!({"error":{"code":"529"}}), "transport", true),
            // 表外状态与不是状态的值按 2xx 落回 invalid-request。
            (json!({"error":{"code":400}}), "invalid-request", false),
            (json!({"error":{"code":429.5}}), "invalid-request", false),
            (json!({"error":{"code":true}}), "invalid-request", false),
            (json!({"error":{"code":"429x"}}), "invalid-request", false),
        ];
        for (body, code, retryable) in cases {
            let error = classify(body.to_string().as_bytes());
            assert_eq!(error.code, code, "{body}");
            assert_eq!(error.retryable, retryable, "{body}");
        }
    }

    #[test]
    fn other_shapes_stay_invalid_stream_with_only_a_short_wire_code() {
        let long = "z".repeat(65);
        let cases: [(Vec<u8>, Value); 7] = [
            (b"not-json".to_vec(), json!({"status":200})),
            // 值必须从第一字节开始,与 Python `raw_decode` 同口径。
            (
                br#" {"error":{"code":"rate_limit_exceeded"}}"#.to_vec(),
                json!({"status":200}),
            ),
            (
                br#"{"choices":[],"note":"sk-LEAK-BODY"}"#.to_vec(),
                json!({"status":200}),
            ),
            (
                br#"{"error":"see sk-LEAK-PROSE"}"#.to_vec(),
                json!({"status":200}),
            ),
            (
                br#"{"error":"rate_limit_exceeded"}"#.to_vec(),
                json!({"status":200,"code":"rate_limit_exceeded"}),
            ),
            (
                br#"{"code":"concurrency_exceeded","message":"sk-LEAK-FLAT"}"#.to_vec(),
                json!({"status":200,"code":"concurrency_exceeded"}),
            ),
            (
                json!({"error":long}).to_string().into_bytes(),
                json!({"status":200}),
            ),
        ];
        for (body, details) in cases {
            let error = classify(&body);
            assert_eq!(error.code, "invalid-stream", "{body:?}");
            assert!(!error.retryable, "{body:?}");
            assert_eq!(error.details, Some(details), "{body:?}");
            // 正文与 message 不进错误文本,只有状态与短 code。
            let text = format!("{error:?}");
            assert!(
                !text.contains("sk-LEAK") && !text.contains("see "),
                "{text}"
            );
        }
    }

    #[test]
    fn one_complete_value_at_the_start_is_enough() {
        let body = br#"{"error":{"code":"rate_limit_exceeded"}}MARKER-SECRET-TAIL"#;
        let error = classify(body);
        assert_eq!(error.code, "rate-limit");
        assert!(!format!("{error:?}").contains("MARKER"));
    }

    #[test]
    fn a_value_cut_by_the_bound_stays_invalid_stream() {
        let body = br#"{"error":{"code":"rate_limit_exceeded""#;
        let error = non_sse_error(200, body, true, Instant::now(), body.len() as u64);
        assert_eq!(error.code, "invalid-stream");
        assert_eq!(error.details, Some(json!({"status":200})));
    }

    #[test]
    fn a_character_split_by_the_bound_does_not_hide_the_value() {
        let mut body = br#"{"error":{"code":"rate_limit_exceeded"}}"#.to_vec();
        body.resize(NON_SSE_LIMIT - 1, b'a');
        // 「汉」占 3 字节,跨过上限:解码丢弃被切开的尾巴,开头仍是完整值。
        body.extend_from_slice("汉".as_bytes());
        body.extend_from_slice(b"tail");
        assert!(body.len() > NON_SSE_LIMIT);
        assert_eq!(
            non_sse_error(200, &body, true, Instant::now(), body.len() as u64).code,
            "rate-limit"
        );
    }

    #[test]
    fn invalid_utf8_is_not_parsed() {
        let mut split = br#"{"error":{"code":"rate_limit_exceeded"}}"#.to_vec();
        split.push(0x80);
        assert_eq!(classify(&split).code, "invalid-stream");

        let mut early = br#"{"error":{"code":"rate_limit_exceeded"}}"#.to_vec();
        early.extend_from_slice(&[0xff, 0xfe]);
        early.resize(NON_SSE_LIMIT + 8, b'a');
        let error = non_sse_error(200, &early, true, Instant::now(), early.len() as u64);
        assert_eq!(error.code, "invalid-stream");
        assert_eq!(error.details, Some(json!({"status":200})));
    }
}

#[cfg(test)]
mod stream_error_frame {
    use serde_json::{Value, json};

    use std::time::Instant;

    use super::stream_error;
    use crate::errors::Error;

    fn classify(error: Value) -> Error {
        stream_error(&error, Instant::now(), 0)
    }

    #[test]
    fn the_gateway_frame_is_unretryable_and_keeps_only_its_token() {
        let error = classify(json!({
            "message": "OpenCode Go: an empty reply, budget spent on reasoning",
            "type": "api_error"
        }));
        assert_eq!(error.code, "model-error");
        assert!(!error.retryable);
        assert_eq!(
            error.details,
            Some(json!({"upstream": {"type": "api_error"}}))
        );
    }

    #[test]
    fn prose_never_changes_the_classification() {
        let cases = [
            (
                json!({"type":"api_error","message":"do not retry"}),
                "model-error",
                false,
            ),
            (
                json!({"type":"api_error","message":"try again shortly"}),
                "model-error",
                false,
            ),
            (
                json!({"type":"server_error","message":"do not retry"}),
                "transport",
                true,
            ),
            (
                json!({"type":"weird_error","message":"try again"}),
                "model-error",
                false,
            ),
        ];
        for (error, code, retryable) in cases {
            let classified = classify(error.clone());
            assert_eq!(classified.code, code, "{error}");
            assert_eq!(classified.retryable, retryable, "{error}");
        }
    }

    #[test]
    fn known_tokens_keep_the_response_error_order_and_buckets() {
        let cases = [
            (json!({"type":"server_error"}), "transport", true),
            (json!({"type":"rate_limit"}), "rate-limit", true),
            (
                json!({"type":"context_length_exceeded"}),
                "context-overflow",
                false,
            ),
            (json!({"type":"authentication_error"}), "model-auth", false),
            // 类顺序与 response_error 一致:context 先于 429,429 先于 ≥500;
            // 同类内先 code 后 type。
            (
                json!({"code":"rate_limit","type":"context_length_exceeded"}),
                "context-overflow",
                false,
            ),
            (
                json!({"code":"rate_limit","type":"authentication_error"}),
                "model-auth",
                false,
            ),
            (
                json!({"code":"internal_error","type":"rate_limit"}),
                "rate-limit",
                true,
            ),
            (
                json!({"code":"authentication_error","type":"server_error"}),
                "model-auth",
                false,
            ),
        ];
        for (error, code, retryable) in cases {
            let classified = classify(error.clone());
            assert_eq!(classified.code, code, "{error}");
            assert_eq!(classified.retryable, retryable, "{error}");
            assert_eq!(classified.details, None, "{error}");
        }
    }

    #[test]
    fn numeric_codes_fall_back_to_the_status_table() {
        let cases = [
            (json!({"code":401}), "model-auth", false),
            (json!({"code":"403"}), "model-auth", false),
            (json!({"code":429}), "rate-limit", true),
            (json!({"code":"429"}), "rate-limit", true),
            (json!({"code":503}), "transport", true),
            (json!({"code":"529"}), "transport", true),
        ];
        for (error, code, retryable) in cases {
            let classified = classify(error.clone());
            assert_eq!(classified.code, code, "{error}");
            assert_eq!(classified.retryable, retryable, "{error}");
            assert_eq!(classified.details, None, "{error}");
        }
        // 表外状态仍是不可重试的 model-error,不是非 SSE 的 invalid-request。
        for status in [json!(400), json!(418), json!(200), json!("200")] {
            let error = classify(json!({"code": status}));
            assert_eq!(error.code, "model-error", "{status}");
            assert!(!error.retryable, "{status}");
            assert_eq!(error.details, None, "{status}");
        }
    }

    #[test]
    fn an_unknown_token_is_model_error_with_its_token() {
        let error = classify(json!({"type":"weird_error","message":"boom"}));
        assert_eq!(error.code, "model-error");
        assert!(!error.retryable);
        assert_eq!(
            error.details,
            Some(json!({"upstream":{"type":"weird_error"}}))
        );
    }

    /// 不合法 token 连整块诊断一起省略:没有可持久字段就不写半截 `upstream`。
    #[test]
    fn an_illegal_token_has_no_diagnostic_at_all() {
        let long = "x".repeat(65);
        for token in ["weird error", "bad/token", long.as_str(), "", "a\nb"] {
            let error = classify(json!({"type":token,"message":"boom"}));
            assert_eq!(error.code, "model-error", "{token:?}");
            assert!(!error.retryable, "{token:?}");
            assert_eq!(error.details, None, "{token:?}");
        }
    }

    /// 上游散文与其它字段都不复制:只有自报 token 进入诊断。
    #[test]
    fn only_the_token_is_copied() {
        let error = classify(json!({
            "type": "weird_error",
            "message": "boom",
            "code": "weird_error",
            "status": 500,
            "nested": {"secret": "sk-LEAK"},
            "ignored": "nope"
        }));
        assert_eq!(
            error.details,
            Some(json!({"upstream":{"type":"weird_error"}}))
        );
        assert!(!error.details.unwrap().to_string().contains("boom"));
    }

    #[test]
    fn a_non_object_error_has_no_diagnostic() {
        for value in [
            json!("text"),
            json!([]),
            json!(42),
            json!(true),
            json!({"error":"nested"}),
        ] {
            let error = classify(value.clone());
            assert_eq!(error.code, "model-error", "{value}");
            assert!(!error.retryable, "{value}");
            assert_eq!(error.details, None, "{value}");
        }
    }

    #[test]
    fn an_empty_error_object_has_no_upstream() {
        let error = classify(json!({}));
        assert_eq!(error.code, "model-error");
        assert!(!error.retryable);
        assert_eq!(error.details, None);
    }

    /// 任意长度的散文都不进入诊断:没有字节预算,只有 token。
    #[test]
    fn no_message_is_retained_whatever_its_length() {
        for message in [
            "a".to_owned() + &"😀".repeat(130),
            "汉".repeat(200),
            "x".repeat(64 * 1024),
        ] {
            let error = classify(json!({"type":"weird_error","message":message.clone()}));
            assert_eq!(
                error.details,
                Some(json!({"upstream":{"type":"weird_error"}})),
                "{message:?}"
            );
        }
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

fn request_url(provider: &Value) -> Result<Url> {
    request_url_with_suffix(provider, "chat/completions")
}

/// Shared SSE POST transport opener used by `chat_completions`, `openai_responses`, and `anthropic_messages`.
pub(super) async fn open_sse_response(
    provider: &Value,
    default_suffix: &str,
    default_headers: &[(&str, &str)],
    secret: &str,
    body: Value,
) -> Result<(reqwest::Response, Instant)> {
    let url = request_url_with_suffix(provider, default_suffix)?;
    let started = Instant::now();
    let client = protocol_client().map_err(|error| {
        note_transport("send-exception", started, None, None);
        error
    })?;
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
    let response = builder.send().await.map_err(|_| {
        note_transport("send-exception", started, None, None);
        model_error("transport", true)
    })?;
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
                    .or_else(|| v.pointer("/error/type"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            });
        let failure = response_error(status, code.as_deref());
        if failure.code == "transport" {
            note_transport("http-response-5xx", started, None, Some(status));
        }
        return Err(failure);
    }
    if !response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("text/event-stream"))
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
pub(crate) async fn stream_selected(request: Value, entry: &Value) -> Result<ModelStream> {
    open_stream(request, Some(entry)).await
}

async fn open_stream(request: Value, entry: Option<&Value>) -> Result<ModelStream> {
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
    let url = request_url(provider)?;
    // 归因从这次发送起算。更早的声明错误不是 transport,不记。
    let started = Instant::now();
    let client = protocol_client().map_err(|error| {
        note_transport("send-exception", started, None, None);
        error
    })?;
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
    // 静态 header 与协议、认证字段的冲突在 Provider 装配时校验。
    if let Some(headers) = provider
        .pointer("/endpoint/headers")
        .and_then(Value::as_object)
    {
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
    let response = builder.send().await.map_err(|_| {
        note_transport("send-exception", started, None, None);
        model_error("transport", true)
    })?;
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
        let failure = response_error(status, code.as_deref());
        // 只有真实 HTTP 5xx。被错误体先收成 context-overflow 的 5xx 不是 transport。
        if failure.code == "transport" {
            note_transport("http-response-5xx", started, None, Some(status));
        }
        return Err(failure);
    }
    if !response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.contains("text/event-stream"))
    {
        let mut body = response.bytes_stream();
        let mut sample = Vec::with_capacity(NON_SSE_LIMIT + 1);
        while sample.len() <= NON_SSE_LIMIT {
            let Some(chunk) = futures_util::StreamExt::next(&mut body).await else {
                break;
            };
            // 读失败时按已读到的字节分类:这是诊断取样,不是数据通路。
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
                    note_transport("stream-read-exception", started, Some(total), None);
                    Err(model_error("transport", true))?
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
                            note_transport("stream-read-exception", started, Some(total), None);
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
                note_transport("stream-read-exception", started, Some(total), None);
                Err(model_error("transport", true))?
            }
        };
        if !done || finish.is_none() || !trailing.trim().is_empty() { Err(model_error("incomplete-stream", true))?; }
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
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        // 旧直调只接受唯一 wire 名。SDK 派发不走这里,也不按 wire 名取第一条。
        let matched = direct_entry(&request)?;
        open_stream(request, matched.as_ref()).await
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
mod protocol_limits {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::{Duration, Instant};

    use futures_util::StreamExt;
    use serde_json::{Value, json};

    use super::ChatCompletions;
    use crate::llm::Protocol;

    fn serve(body: String) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
            let started = Instant::now();
            let socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if started.elapsed() > Duration::from_secs(30) {
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => return,
                }
            };
            let mut socket = socket;
            let _ = socket.set_nonblocking(false);
            let _ = socket.set_read_timeout(Some(Duration::from_secs(10)));
            let _ = socket.set_write_timeout(Some(Duration::from_secs(10)));
            let mut bytes = Vec::new();
            loop {
                let mut buffer = [0u8; 4096];
                match socket.read(&mut buffer) {
                    Ok(0) | Err(_) => break,
                    Ok(count) => bytes.extend_from_slice(&buffer[..count]),
                }
                if bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = socket.write_all(header.as_bytes());
            let _ = socket.write_all(body.as_bytes());
        });
        base
    }

    fn request(base: &str, max_output: u64) -> Value {
        json!({
            "provider": {
                "baseUrl": base,
                "models": [{
                    "id": "text",
                    "contextTokens": 1_000_000,
                    "maxOutputTokens": max_output
                }]
            },
            "secret": "secret",
            "payload": {"model": "text", "messages": [], "maxOutputTokens": max_output}
        })
    }

    async fn finish(base: &str, max_output: u64) -> Result<Value, crate::errors::Error> {
        let mut stream = ChatCompletions.stream(request(base, max_output)).await?;
        let mut last = Err(crate::errors::Error::model("incomplete-stream", true));
        while let Some(event) = stream.next().await {
            last = event;
        }
        last
    }

    #[tokio::test]
    async fn tool_arguments_share_the_semantic_budget_and_limits_are_not_retryable() {
        let under = format!(
            "data: {}\n\n",
            json!({
                "choices": [{
                    "index": 0,
                    "delta": {"tool_calls": [{
                        "index": 0,
                        "id": "call-1",
                        "function": {"name": "lookup", "arguments": "c".repeat(100)}
                    }]},
                    "finish_reason": "tool_calls"
                }]
            })
        );
        let base = serve(format!("{under}data: [DONE]\n\n"));
        let event = finish(&base, 8192).await.expect("tool call result");
        assert_eq!(event["toolCalls"][0]["arguments"], "c".repeat(100));

        let piece = |text: &str| {
            format!(
                "data: {}\n\n",
                json!({"choices":[{"index":0,"delta":{"content":text},"finish_reason":null}]})
            )
        };
        // 两帧都低于 1 MiB,合计越过语义地板,所以失败码来自语义而不是单帧。
        let base = serve(format!(
            "{}{}",
            piece(&"a".repeat(600_000)),
            piece(&"a".repeat(500_000))
        ));
        let error = finish(&base, 8192).await.expect_err("semantic overflow");
        assert_eq!(error.code, "model-output-too-large");
        assert!(!error.retryable);

        let padded = format!(":{}\n\n", "x".repeat(1024));
        let base = serve(format!(
            "{padded}data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]})
        ));
        let request = json!({
            "provider": {
                "baseUrl": base,
                "models": [{
                    "id": "text",
                    "contextTokens": 1_000_000,
                    "maxOutputTokens": 8192,
                    "streamByteLimit": 1024
                }]
            },
            "secret": "secret",
            "payload": {"model": "text", "messages": [], "maxOutputTokens": 8192}
        });
        let mut stream = ChatCompletions.stream(request).await.unwrap();
        let mut error = None;
        while let Some(event) = stream.next().await {
            if let Err(found) = event {
                error = Some(found);
                break;
            }
        }
        let error = error.expect("transport overflow");
        assert_eq!(error.code, "model-stream-too-large");
        assert!(!error.retryable);
    }

    fn choice_frame(choice: Value) -> String {
        format!("data: {}\n\ndata: [DONE]\n\n", json!({"choices": [choice]}))
    }

    async fn read_all(choice: Value) -> Vec<Result<Value, crate::errors::Error>> {
        let base = serve(choice_frame(choice));
        let mut stream = ChatCompletions
            .stream(request(&base, 128))
            .await
            .expect("stream opens");
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            events.push(event);
        }
        events
    }

    fn assert_invalid_stream(events: &[Result<Value, crate::errors::Error>]) {
        assert!(
            events.iter().all(|event| match event {
                Ok(value) => value["type"] != "result",
                Err(_) => true,
            }),
            "must not complete: {events:?}"
        );
        match events.last() {
            Some(Err(error)) => {
                assert_eq!(error.code, "invalid-stream");
                assert!(!error.retryable);
            }
            other => panic!("expected invalid-stream, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_string_delta_is_invalid_stream_and_does_not_complete() {
        let events = read_all(json!({"index": 0, "delta": "x", "finish_reason": "stop"})).await;
        assert_invalid_stream(&events);
    }

    #[tokio::test]
    async fn number_bool_and_array_deltas_are_invalid_stream() {
        for delta in [json!(42), json!(true), json!([])] {
            let events =
                read_all(json!({"index": 0, "delta": delta, "finish_reason": "stop"})).await;
            assert_invalid_stream(&events);
        }
    }

    #[tokio::test]
    async fn null_and_missing_deltas_still_finish() {
        let null_delta =
            read_all(json!({"index": 0, "delta": null, "finish_reason": "stop"})).await;
        let missing = read_all(json!({"index": 0, "finish_reason": "stop"})).await;
        let expected = json!({"type": "result", "text": "", "stop": "stop", "blocks": []});
        assert_eq!(null_delta.last().unwrap().as_ref().unwrap(), &expected);
        assert_eq!(missing.last().unwrap().as_ref().unwrap(), &expected);
    }

    #[tokio::test]
    async fn object_deltas_still_complete() {
        let text = read_all(json!({
            "index": 0,
            "delta": {"content": "ok"},
            "finish_reason": "stop"
        }))
        .await;
        assert_eq!(
            text.last().unwrap().as_ref().unwrap(),
            &json!({
                "type": "result",
                "text": "ok",
                "stop": "stop",
                "blocks": [{"type": "text", "text": "ok"}]
            })
        );

        let empty = read_all(json!({"index": 0, "delta": {}, "finish_reason": "stop"})).await;
        assert_eq!(
            empty.last().unwrap().as_ref().unwrap(),
            &json!({"type": "result", "text": "", "stop": "stop", "blocks": []})
        );

        let tools = read_all(json!({
            "index": 0,
            "delta": {"tool_calls": [{
                "index": 0,
                "id": "call-1",
                "function": {"name": "lookup", "arguments": "{}"}
            }]},
            "finish_reason": "tool_calls"
        }))
        .await;
        assert_eq!(
            tools.last().unwrap().as_ref().unwrap(),
            &json!({
                "type": "result",
                "text": "",
                "stop": "tools",
                "blocks": [],
                "toolCalls": [{"id": "call-1", "name": "lookup", "arguments": "{}"}]
            })
        );
    }

    #[tokio::test]
    async fn a_string_delta_fails_the_call() {
        let base = serve(choice_frame(json!({
            "index": 0,
            "delta": "x",
            "finish_reason": "stop"
        })));
        let directory = tempfile::tempdir().unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let profile = crate::define_profile(crate::ProfileOptions::new(
            "gen",
            "Answer",
            "prov/text",
        ))
        .unwrap();
        let mut opts = crate::AgentServerOptions::new(
            directory.path(),
            vec![profile],
            vec![json!({
                "id": "prov",
                "type": "chat-completions",
                "baseUrl": base,
                "auth": {"scheme": "bearer", "credentialRef": "key"},
                "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}],
            })],
        );
        opts.resolve_credential = Some(std::sync::Arc::new(|_| {
            Box::pin(async { Ok("secret".to_owned()) })
        }));
        let server = crate::create_agent_server(opts).unwrap();
        let mut s_opts = crate::CreateSessionOptions::new("gen");
        s_opts.session_id = Some(id.clone());
        let session = server.create_session(s_opts).await.unwrap();
        session.submit("hello", None, Some("r1")).await.unwrap();
        session
            .when_idle(Some(Duration::from_secs(10)))
            .await
            .expect("call should settle");
        let turns = session.turns(Some("main")).unwrap();
        assert_eq!(turns.last().unwrap()["status"], "failed");
        assert_eq!(turns.last().unwrap()["code"], "invalid-stream");
        let path = directory
            .path()
            .join("sessions")
            .join(&id)
            .join("journal.jsonl");
        let text = std::fs::read_to_string(&path).unwrap();
        let mut attempt = None;
        for line in text.lines() {
            let row: Value = serde_json::from_str(line).unwrap();
            for change in row["changes"].as_array().unwrap() {
                let change_id = change["id"].as_str().unwrap_or_default();
                if change_id.starts_with("attempt:") && change["value"]["status"] != "pending" {
                    attempt = Some(change["value"].clone());
                }
            }
        }
        let attempt = attempt.expect("terminal attempt");
        assert_eq!(attempt["status"], "failed");
        assert_eq!(attempt["error"], json!({"code": "invalid-stream"}));
        server.close().await;
    }
}
