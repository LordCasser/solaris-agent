//! Anthropic Messages (`POST .../messages`) streaming wire adapter.
//!
//! Manages up to 4 deterministic `cache_control: {"type": "ephemeral"}` breakpoints
//! (preserving `tools` + `tool_choice: {"type": "none"}` on `sideband` and isolating
//! `responseFormat` in a secondary uncached `system` block), replays signed `thinking` /
//! `redacted_thinking` blocks while safely stripping unsigned cross-model reasoning history,
//! and normalizes total-semantics 5-field `Usage` (`input = input_tokens + cache_read + cache_creation`).

use std::collections::BTreeMap;

use async_stream::try_stream;
use serde_json::{Map, Value, json};

use super::chat_completions::{
    FRAME_LIMIT, STREAM_CHUNK, add_semantic, incomplete_stream_error, model_error,
    open_sse_response, parse_event_frame, stream_error, stream_limits, transport_error,
};
use crate::{
    definitions::LAYER7_NOTICE_NAMES,
    definitions::provider::safe_integer,
    errors::{Error, Result},
    llm::ModelStream,
};

pub(crate) const ANTHROPIC_RAW_FALLBACK_BYTES: usize = 8_192;

fn utf8_codepoint_prefix(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Defensively decode a historical `toolCalls[].arguments` value into the JSON object
/// required by Anthropic Messages `tool_use.input`:
/// - Already an object -> shallow copy
/// - Empty / whitespace string -> `{}`
/// - Valid finite RFC 8259 JSON object -> parsed object
/// - Valid non-object JSON -> `{"_value": parsed}`
/// - Non-empty invalid / legacy-truncated / non-finite JSON -> `{"_raw": utf8_codepoint_prefix(raw, 8192)}`
///   (NEVER silently collapsed to `{}`).
pub(crate) fn parse_tool_use_input(raw_args: Option<&Value>) -> Value {
    match raw_args {
        Some(Value::Object(map)) => Value::Object(map.clone()),
        Some(Value::String(raw)) => {
            if raw.trim().is_empty() {
                return json!({});
            }
            match serde_json::from_str::<Value>(raw) {
                Ok(Value::Object(map)) => Value::Object(map),
                Ok(non_object) => json!({"_value": non_object}),
                Err(_) => json!({"_raw": utf8_codepoint_prefix(raw, ANTHROPIC_RAW_FALLBACK_BYTES)}),
            }
        }
        _ => json!({}),
    }
}

fn default_thinking_budget(effort: &str) -> Option<u64> {
    match effort {
        "minimal" => Some(1_024),
        "low" => Some(2_048),
        "medium" => Some(4_096),
        "high" => Some(8_192),
        "xhigh" => Some(16_384),
        "max" => Some(32_768),
        _ => None,
    }
}

fn anthropic_content_parts(content: &str, parts: Option<&Vec<Value>>) -> Vec<Value> {
    let mut blocks = Vec::new();
    let mut saw_text = false;
    if let Some(arr) = parts {
        for p in arr {
            match p["type"].as_str() {
                Some("text") => {
                    saw_text = true;
                    if let Some(t) = p["text"].as_str()
                        && !t.is_empty()
                    {
                        blocks.push(json!({"type": "text", "text": t}));
                    }
                }
                Some("image") => {
                    if let (Some(mime), Some(data)) =
                        (p["mediaType"].as_str(), p["data"].as_str())
                    {
                        blocks.push(json!({
                            "type": "image",
                            "source": {
                                "type": "base64",
                                "media_type": mime,
                                "data": data,
                            }
                        }));
                    }
                }
                _ => {}
            }
        }
    }
    if !saw_text && !content.is_empty() {
        blocks.insert(0, json!({"type": "text", "text": content}));
    }
    blocks
}

fn push_user_blocks(
    messages: &mut Vec<Value>,
    tool_results: Vec<Value>,
    other_blocks: Vec<Value>,
) {
    if tool_results.is_empty() && other_blocks.is_empty() {
        return;
    }
    if let Some(last) = messages.last_mut().filter(|m| m["role"] == "user")
        && let Some(arr) = last["content"].as_array_mut()
    {
        // Anthropic requires `tool_result` blocks at the front of the `user` message content array.
        if !tool_results.is_empty() {
            let insert_pos = arr
                .iter()
                .position(|b| b["type"] != "tool_result")
                .unwrap_or(arr.len());
            for (offset, tr) in tool_results.into_iter().enumerate() {
                arr.insert(insert_pos + offset, tr);
            }
        }
        arr.extend(other_blocks);
        return;
    }
    let mut content = tool_results;
    content.extend(other_blocks);
    messages.push(json!({
        "role": "user",
        "content": content,
    }));
}

pub(crate) fn wire_body(
    payload: &Value,
    entry: &Value,
    active_model_key: Option<&str>,
) -> Value {
    let mut sys_parts: Vec<&str> = Vec::new();
    let mut messages: Vec<Value> = Vec::new();

    // Strip ALL trailing transient Layer 7 synthetic notice pairs (`task_board_notice`,
    // `tool_changes_notice`) in a `while` loop BEFORE building durable `messages`, placing
    // Breakpoint 3, and evaluating Extended Thinking (`can_enable_thinking`).
    let raw_all = payload
        .get("messages")
        .and_then(Value::as_array)
        .map_or(&[][..], Vec::as_slice);
    let mut source_msgs = raw_all;
    let mut trailing_layer7_notices: Vec<&str> = Vec::new();
    while source_msgs.len() >= 2 {
        let prev = &source_msgs[source_msgs.len() - 2];
        let tail = &source_msgs[source_msgs.len() - 1];
        if prev["role"].as_str() == Some("assistant")
            && prev["synthetic"].as_bool() == Some(true)
            && let Some(tcs) = prev["toolCalls"].as_array()
            && tcs.len() == 1
            && let Some(tname) = tcs[0]["name"].as_str()
            && LAYER7_NOTICE_NAMES.contains(&tname)
            && tail["role"].as_str() == Some("tool")
            && tail["callId"] == tcs[0]["id"]
        {
            source_msgs = &source_msgs[..source_msgs.len() - 2];
            if let Some(txt) = tail
                .get("content")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                trailing_layer7_notices.push(txt);
            }
        } else {
            break;
        }
    }
    trailing_layer7_notices.reverse();

    for msg in source_msgs {
        let role = msg.get("role").and_then(Value::as_str).unwrap_or("user");
        let content_str = msg.get("content").and_then(Value::as_str).unwrap_or_default();
        let parts = msg.get("parts").and_then(Value::as_array);

        match role {
            "system" => {
                if !content_str.is_empty() {
                    sys_parts.push(content_str);
                }
            }
            "user" => {
                let mut ublocks = anthropic_content_parts(content_str, parts);
                if ublocks.is_empty() {
                    ublocks.push(json!({"type": "text", "text": " "}));
                }
                push_user_blocks(&mut messages, Vec::new(), ublocks);
            }
            "tool" => {
                let has_img = parts.is_some_and(|arr| {
                    arr.iter()
                        .any(|p| p["type"].as_str() == Some("image") && p["data"].is_string())
                });
                let tr_content = if has_img {
                    Value::Array(anthropic_content_parts(content_str, parts))
                } else {
                    json!(content_str)
                };
                let mut tr = json!({
                    "type": "tool_result",
                    "tool_use_id": msg["callId"],
                    "content": tr_content,
                });
                if msg.get("isError").and_then(Value::as_bool) == Some(true) {
                    tr["is_error"] = json!(true);
                }
                push_user_blocks(&mut messages, vec![tr], Vec::new());
            }
            "assistant" => {
                let mut ablocks: Vec<Value> = Vec::new();
                let mut saw_text_block = false;
                let same_origin_model = crate::llm::is_same_origin_model(msg, active_model_key);
                if let Some(b_arr) = msg.get("blocks").and_then(Value::as_array) {
                    for b in b_arr {
                        match b["type"].as_str() {
                            Some("reasoning") => {
                                // Strictly replay ONLY same-origin signed `thinking` or `redacted_thinking` blocks;
                                // foreign, unsigned, or synthetic reasoning history is safely omitted!
                                if !same_origin_model {
                                    continue;
                                }
                                if let Some(sig) = b
                                    .get("signature")
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty())
                                {
                                    ablocks.push(json!({
                                        "type": "thinking",
                                        "thinking": b["text"].as_str().unwrap_or_default(),
                                        "signature": sig,
                                    }));
                                } else if let Some(redacted) = b
                                    .get("redactedData")
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty())
                                {
                                    ablocks.push(json!({
                                        "type": "redacted_thinking",
                                        "data": redacted,
                                    }));
                                }
                            }
                            Some("text") => {
                                saw_text_block = true;
                                if let Some(t) = b["text"].as_str()
                                    && !t.is_empty()
                                {
                                    ablocks.push(json!({"type": "text", "text": t}));
                                }
                            }
                            _ => {}
                        }
                    }
                }
                if !saw_text_block && !content_str.is_empty() {
                    ablocks.push(json!({"type": "text", "text": content_str}));
                }
                if let Some(calls) = msg.get("toolCalls").and_then(Value::as_array) {
                    for tc in calls {
                        let parsed_input = parse_tool_use_input(tc.get("arguments"));
                        ablocks.push(json!({
                            "type": "tool_use",
                            "id": tc["id"],
                            "name": tc["name"],
                            "input": parsed_input,
                        }));
                    }
                }
                if ablocks.is_empty() {
                    ablocks.push(json!({"type": "text", "text": " "}));
                }
                if let Some(last) = messages.last_mut().filter(|m| m["role"] == "assistant")
                    && let Some(arr) = last["content"].as_array_mut()
                {
                    arr.extend(ablocks);
                } else {
                    messages.push(json!({
                        "role": "assistant",
                        "content": ablocks,
                    }));
                }
            }
            _ => {}
        }
    }

    // P0-2②: Anthropic API strictly requires `messages` to be non-empty and start with `role: "user"`.
    if messages.is_empty() || messages[0]["role"].as_str() != Some("user") {
        messages.insert(
            0,
            json!({
                "role": "user",
                "content": [{"type": "text", "text": "[Conversation context]"}],
            }),
        );
    }

    // Breakpoint 3 (rolling history prefix): scan backwards in second-to-last message for last cacheable block!
    if messages.len() >= 2 {
        let hist_idx = messages.len() - 2;
        if let Some(arr) = messages[hist_idx]["content"].as_array_mut() {
            for b in arr.iter_mut().rev() {
                if let Some(block_obj) = b.as_object_mut()
                    && !matches!(
                        block_obj.get("type").and_then(Value::as_str),
                        Some("thinking" | "redacted_thinking")
                    )
                {
                    block_obj.insert("cache_control".into(), json!({"type": "ephemeral"}));
                    break;
                }
            }
        }
    }

    let max_tokens = payload
        .get("maxOutputTokens")
        .and_then(Value::as_u64)
        .unwrap_or(4_096);

    let mut body = Map::new();
    body.insert(
        "model".into(),
        payload.get("model").cloned().unwrap_or(Value::Null),
    );
    body.insert("stream".into(), json!(true));
    body.insert("max_tokens".into(), json!(max_tokens));

    // Breakpoint 2: primary static `system` block; optional `responseFormat` goes in an uncached second block!
    let mut system_blocks: Vec<Value> = Vec::new();
    let joined_sys = sys_parts.join("\n\n");
    if !joined_sys.is_empty() {
        system_blocks.push(json!({
            "type": "text",
            "text": joined_sys,
            "cache_control": {"type": "ephemeral"},
        }));
    }
    if let Some(fmt) = payload.get("responseFormat").and_then(Value::as_object) {
        let schema = fmt
            .get("json_schema")
            .and_then(|j| j.get("schema"))
            .or_else(|| fmt.get("schema"))
            .cloned()
            .unwrap_or_else(|| json!({"type": "object"}));
        system_blocks.push(json!({
            "type": "text",
            "text": format!(
                "Respond ONLY with a valid JSON object strictly conforming to this JSON Schema (no markdown fences, no commentary):\n{schema}"
            ),
        }));
    }
    if !system_blocks.is_empty() {
        body.insert("system".into(), Value::Array(system_blocks));
    }

    // Breakpoint 1: last tool in `tools` array (preserved verbatim even on `sideband`!)
    if let Some(tools) = payload.get("tools").and_then(Value::as_array) {
        let mut mapped: Vec<Value> = tools
            .iter()
            .map(|t| {
                json!({
                    "name": t.get("name"),
                    "description": t.get("description"),
                    "input_schema": t.get("parameters"),
                })
            })
            .collect();
        if let Some(last_tool) = mapped.last_mut().and_then(Value::as_object_mut) {
            last_tool.insert("cache_control".into(), json!({"type": "ephemeral"}));
        }
        body.insert("tools".into(), Value::Array(mapped));
        if !tools.is_empty()
            && let Some(choice) = payload.get("toolChoice").and_then(Value::as_str)
        {
            body.insert("tool_choice".into(), json!({"type": choice}));
        }
    }

    // P0-2①: Anthropic rejects `thinking: enabled` with HTTP 400 whenever ANY `assistant` message
    // after the last real `user` turn (non-`tool_result`) fails to begin with a valid signed
    // `thinking` or `redacted_thinking` block (e.g. `post_event`/`conversation_send` synthetic step,
    // `compaction` anchor, or cross-model signature strip). Automatically omit `thinking` for this request!
    let last_real_user_idx = messages.iter().rposition(|m| {
        m["role"].as_str() == Some("user")
            && m["content"]
                .as_array()
                .is_some_and(|arr| arr.iter().any(|b| b["type"].as_str() != Some("tool_result")))
    });
    let tail_start = last_real_user_idx.map_or(0, |i| i + 1);
    let wire_tail_all_signed = messages[tail_start..].iter().all(|m| {
        if m["role"].as_str() != Some("assistant") {
            return true;
        }
        m["content"]
            .as_array()
            .and_then(|arr| arr.first())
            .and_then(|b| b["type"].as_str())
            .is_some_and(|t| matches!(t, "thinking" | "redacted_thinking"))
    });
    let raw_tail_all_signed = {
        let last_u = source_msgs
            .iter()
            .rposition(|m| m["role"].as_str() == Some("user"));
        let start = last_u.map_or(0, |i| i + 1);
        source_msgs[start..].iter().all(|m| {
            if m["role"].as_str() != Some("assistant") {
                return true;
            }
            if !crate::llm::is_same_origin_model(m, active_model_key) {
                return false;
            }
            m.get("blocks")
                .and_then(Value::as_array)
                .is_some_and(|bs| {
                    bs.iter().any(|b| {
                        b["type"].as_str() == Some("reasoning")
                            && (b.get("signature")
                                .and_then(Value::as_str)
                                .is_some_and(|s| !s.is_empty())
                                || b.get("redactedData")
                                    .and_then(Value::as_str)
                                    .is_some_and(|s| !s.is_empty()))
                    })
                })
        })
    };
    let can_enable_thinking = wire_tail_all_signed && raw_tail_all_signed;

    // Fold all transient Layer 7 notices back in original order onto the tail `user` wire message
    // AFTER Breakpoint 3 & Extended Thinking evaluation!
    if !trailing_layer7_notices.is_empty() {
        let notice_blocks: Vec<Value> = trailing_layer7_notices
            .into_iter()
            .map(|notice| json!({"type": "text", "text": notice}))
            .collect();
        push_user_blocks(&mut messages, Vec::new(), notice_blocks);
    }

    // Effort -> thinking.budget_tokens mapping
    if can_enable_thinking
        && let Some(eff) = payload.get("reasoningEffort").and_then(Value::as_str)
        && eff != "none"
        && max_tokens >= 1_025
    {
        let declared_budget = entry
            .get("thinkingBudgets")
            .and_then(|b| b.get(eff))
            .and_then(Value::as_u64)
            .or_else(|| default_thinking_budget(eff));
        if let Some(desired) = declared_budget {
            let max_budget = if max_tokens >= 2_048 {
                max_tokens - 1_024
            } else {
                max_tokens - 1
            };
            let clamped = desired.clamp(1_024, max_budget);
            body.insert(
                "thinking".into(),
                json!({
                    "type": "enabled",
                    "budget_tokens": clamped,
                }),
            );
        }
    }

    body.insert("messages".into(), Value::Array(messages));
    Value::Object(body)
}

#[derive(Default)]
struct AnthUsageState {
    raw_input: Option<u64>,
    output: Option<u64>,
    cache_read: Option<u64>,
    cache_write: Option<u64>,
}

impl AnthUsageState {
    fn ingest(&mut self, raw: &Value) -> Result<()> {
        let Some(obj) = raw.as_object() else {
            return Err(model_error("invalid-usage", false));
        };
        if let Some(v) = obj.get("input_tokens").filter(|v| !v.is_null()) {
            self.raw_input = Some(safe_integer(v).ok_or_else(|| model_error("invalid-usage", false))?);
        }
        if let Some(v) = obj.get("output_tokens").filter(|v| !v.is_null()) {
            self.output = Some(safe_integer(v).ok_or_else(|| model_error("invalid-usage", false))?);
        }
        if let Some(v) = obj.get("cache_read_input_tokens").filter(|v| !v.is_null()) {
            self.cache_read = Some(safe_integer(v).ok_or_else(|| model_error("invalid-usage", false))?);
        }
        if let Some(v) = obj.get("cache_creation_input_tokens").filter(|v| !v.is_null()) {
            self.cache_write = Some(safe_integer(v).ok_or_else(|| model_error("invalid-usage", false))?);
        }
        Ok(())
    }

    fn to_normalized(&self) -> (Value, Vec<Value>) {
        let mut u = Map::new();
        let mut fields = Vec::new();
        if self.raw_input.is_some() || self.cache_read.is_some() || self.cache_write.is_some() {
            let total_in = self
                .raw_input
                .unwrap_or(0)
                .saturating_add(self.cache_read.unwrap_or(0))
                .saturating_add(self.cache_write.unwrap_or(0));
            u.insert("input".into(), json!(total_in));
            fields.push(json!("input"));
        }
        if let Some(out) = self.output {
            u.insert("output".into(), json!(out));
            fields.push(json!("output"));
        }
        if let Some(cr) = self.cache_read {
            u.insert("cacheRead".into(), json!(cr));
            fields.push(json!("cacheRead"));
        }
        if let Some(cw) = self.cache_write {
            u.insert("cacheWrite".into(), json!(cw));
            fields.push(json!("cacheWrite"));
        }
        (Value::Object(u), fields)
    }
}

enum OpenBlock {
    Text {
        block_pos: usize,
    },
    Thinking {
        block_pos: usize,
        signature: String,
    },
    RedactedThinking {
        _block_pos: usize,
    },
    ToolUse {
        id: String,
        name: String,
        partial_json: String,
        initial_input: Option<Value>,
    },
}

pub(crate) async fn stream_selected_with_transport(
    request: Value,
    entry: &Value,
    transport: &super::proxy::TransportClient,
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
    let disallow_tools = payload.get("toolChoice").and_then(Value::as_str) == Some("none");
    let active_key = crate::llm::active_model_key(provider, entry, payload);
    let body = wire_body(payload, entry, active_key.as_deref());
    let (response, started) = open_sse_response(
        provider,
        "messages",
        &[("anthropic-version", "2023-06-01")],
        secret,
        body,
        transport,
    )
    .await?;
    let mut bytes = response.bytes_stream();
    let (semantic_limit, stream_limit) = stream_limits(Some(entry), payload);

    let stream = try_stream! {
        let mut buffer = Vec::<u8>::new();
        let mut total = 0u64;
        let mut semantic = 0u64;
        let mut text = String::new();
        let mut blocks = Vec::<Value>::new();
        let mut open_blocks = BTreeMap::<u64, OpenBlock>::new();
        let mut tool_calls = Vec::<Value>::new();
        let mut usage_state = AnthUsageState::default();
        let mut stop_reason: Option<&'static str> = None;
        let mut stopped = false;

        while let Some(chunk) = futures_util::StreamExt::next(&mut bytes).await {
            let chunk = match chunk {
                Ok(c) => c,
                Err(_) => {
                    Err(transport_error("stream-read-exception", started, Some(total), None))?
                }
            };
            let mut offset = 0;
            while offset < chunk.len() {
                let end = (offset + STREAM_CHUNK).min(chunk.len());
                total = total.saturating_add((end - offset) as u64);
                if total > stream_limit {
                    Err(model_error("model-stream-too-large", false))?;
                }
                buffer.extend_from_slice(&chunk[offset..end]);
                offset = end;

                loop {
                    let delim = (0..buffer.len()).find_map(|i| {
                        if buffer[i..].starts_with(b"\r\n\r\n") { Some((i, 4)) }
                        else if buffer[i..].starts_with(b"\n\r\n") { Some((i, 3)) }
                        else if buffer[i..].starts_with(b"\n\n") { Some((i, 2)) }
                        else { None }
                    });
                    let Some((idx, width)) = delim else {
                        if buffer.len() as u64 > FRAME_LIMIT {
                            Err(model_error("model-stream-too-large", false))?;
                        }
                        break;
                    };
                    let frame: Vec<u8> = buffer.drain(..idx + width).take(idx).collect();
                    let (sse_event, data_lines) = match parse_event_frame(&frame) {
                        Ok(parsed) => parsed,
                        Err(error) => {
                            if error.code == "transport" {
                                Err(transport_error("stream-read-exception", started, Some(total), None))?
                            }
                            Err(error)?
                        }
                    };
                    if data_lines.is_empty() {
                        continue;
                    }
                    let joined = data_lines.join("\n");
                    let ev: Value = serde_json::from_str(&joined)
                        .map_err(|_| model_error("invalid-stream", false))?;
                    let ev_type = ev
                        .get("type")
                        .and_then(Value::as_str)
                        .or(sse_event.as_deref())
                        .unwrap_or_default();

                    match ev_type {
                        "ping" => {}
                        "error" => {
                            let err_obj = ev.get("error").unwrap_or(&ev);
                            Err(stream_error(err_obj, started, total))?;
                        }
                        "message_start" => {
                            if let Some(u_raw) = ev.pointer("/message/usage").filter(|v| !v.is_null()) {
                                usage_state.ingest(u_raw)?;
                                let (u, _) = usage_state.to_normalized();
                                yield json!({"type": "usage", "usage": u, "finalFields": []});
                            }
                        }
                        "content_block_start" => {
                            let cidx = ev["index"]
                                .as_u64()
                                .ok_or_else(|| model_error("invalid-stream", false))?;
                            let cb = ev
                                .get("content_block")
                                .and_then(Value::as_object)
                                .ok_or_else(|| model_error("invalid-stream", false))?;
                            match cb.get("type").and_then(Value::as_str) {
                                Some("text") => {
                                    let init = cb.get("text").and_then(Value::as_str).unwrap_or_default();
                                    let pos = blocks.len();
                                    blocks.push(json!({"type": "text", "text": init}));
                                    open_blocks.insert(cidx, OpenBlock::Text { block_pos: pos });
                                    if !init.is_empty() {
                                        semantic = add_semantic(semantic, init, semantic_limit)?;
                                        text.push_str(init);
                                        yield json!({"type": "delta", "kind": "text", "text": init, "blockIndex": pos});
                                    }
                                }
                                Some("thinking") => {
                                    let init = cb.get("thinking").and_then(Value::as_str).unwrap_or_default();
                                    let sig = cb.get("signature").and_then(Value::as_str).unwrap_or_default().to_owned();
                                    let pos = blocks.len();
                                    blocks.push(json!({"type": "reasoning", "text": init}));
                                    open_blocks.insert(cidx, OpenBlock::Thinking { block_pos: pos, signature: sig });
                                    if !init.is_empty() {
                                        semantic = add_semantic(semantic, init, semantic_limit)?;
                                        yield json!({"type": "delta", "kind": "reasoning", "text": init, "blockIndex": pos});
                                    }
                                }
                                Some("redacted_thinking") => {
                                    let rdata = cb
                                        .get("data")
                                        .and_then(Value::as_str)
                                        .unwrap_or_default();
                                    let pos = blocks.len();
                                    let mut b = json!({
                                        "type": "reasoning",
                                        "text": "",
                                    });
                                    if !rdata.is_empty() {
                                        b["redactedData"] = json!(rdata);
                                    }
                                    blocks.push(b);
                                    open_blocks.insert(cidx, OpenBlock::RedactedThinking { _block_pos: pos });
                                }
                                Some("tool_use") => {
                                    let id = cb
                                        .get("id")
                                        .and_then(Value::as_str)
                                        .filter(|s| !s.is_empty())
                                        .ok_or_else(|| model_error("invalid-stream", false))?
                                        .to_owned();
                                    let name = cb
                                        .get("name")
                                        .and_then(Value::as_str)
                                        .filter(|s| !s.is_empty())
                                        .ok_or_else(|| model_error("invalid-stream", false))?
                                        .to_owned();
                                    let init_in = cb
                                        .get("input")
                                        .filter(|v| v.is_object() && !v.as_object().unwrap().is_empty())
                                        .cloned();
                                    open_blocks.insert(
                                        cidx,
                                        OpenBlock::ToolUse {
                                            id,
                                            name,
                                            partial_json: String::new(),
                                            initial_input: init_in,
                                        },
                                    );
                                }
                                _ => {}
                            }
                        }
                        "content_block_delta" => {
                            let cidx = ev["index"]
                                .as_u64()
                                .ok_or_else(|| model_error("invalid-stream", false))?;
                            let delta = ev
                                .get("delta")
                                .and_then(Value::as_object)
                                .ok_or_else(|| model_error("invalid-stream", false))?;
                            match delta.get("type").and_then(Value::as_str) {
                                Some("text_delta") => {
                                    let chunk_txt = delta
                                        .get("text")
                                        .and_then(Value::as_str)
                                        .ok_or_else(|| model_error("invalid-stream", false))?;
                                    if !chunk_txt.is_empty() {
                                        semantic = add_semantic(semantic, chunk_txt, semantic_limit)?;
                                        text.push_str(chunk_txt);
                                        if let Some(OpenBlock::Text { block_pos }) = open_blocks.get(&cidx) {
                                            let prev = blocks[*block_pos]["text"].as_str().unwrap_or_default().to_owned();
                                            blocks[*block_pos]["text"] = json!(format!("{prev}{chunk_txt}"));
                                            yield json!({"type": "delta", "kind": "text", "text": chunk_txt, "blockIndex": *block_pos});
                                        }
                                    }
                                }
                                Some("thinking_delta") => {
                                    let chunk_th = delta
                                        .get("thinking")
                                        .and_then(Value::as_str)
                                        .ok_or_else(|| model_error("invalid-stream", false))?;
                                    if !chunk_th.is_empty() {
                                        semantic = add_semantic(semantic, chunk_th, semantic_limit)?;
                                        if let Some(OpenBlock::Thinking { block_pos, .. }) = open_blocks.get(&cidx) {
                                            let prev = blocks[*block_pos]["text"].as_str().unwrap_or_default().to_owned();
                                            blocks[*block_pos]["text"] = json!(format!("{prev}{chunk_th}"));
                                            yield json!({"type": "delta", "kind": "reasoning", "text": chunk_th, "blockIndex": *block_pos});
                                        }
                                    }
                                }
                                Some("signature_delta") => {
                                    if let Some(sig_part) = delta.get("signature").and_then(Value::as_str)
                                        && let Some(OpenBlock::Thinking { signature, .. }) = open_blocks.get_mut(&cidx)
                                    {
                                        signature.push_str(sig_part);
                                    }
                                }
                                Some("input_json_delta") => {
                                    let part = delta
                                        .get("partial_json")
                                        .and_then(Value::as_str)
                                        .ok_or_else(|| model_error("invalid-stream", false))?;
                                    semantic = add_semantic(semantic, part, semantic_limit)?;
                                    if let Some(OpenBlock::ToolUse { partial_json, .. }) = open_blocks.get_mut(&cidx) {
                                        partial_json.push_str(part);
                                    }
                                }
                                _ => {}
                            }
                        }
                        "content_block_stop" => {
                            if let Some(cidx) = ev.get("index").and_then(Value::as_u64)
                                && let Some(closed_b) = open_blocks.remove(&cidx)
                            {
                                match closed_b {
                                    OpenBlock::Thinking { block_pos, signature } => {
                                        if !signature.is_empty() {
                                            blocks[block_pos]["signature"] = json!(signature);
                                        }
                                    }
                                    OpenBlock::ToolUse {
                                        id,
                                        name,
                                        partial_json,
                                        initial_input,
                                    } => {
                                        let arguments = if !partial_json.is_empty() {
                                            partial_json
                                        } else if let Some(init) = initial_input {
                                            init.to_string()
                                        } else {
                                            "{}".to_owned()
                                        };
                                        tool_calls.push(json!({
                                            "id": id,
                                            "name": name,
                                            "arguments": arguments,
                                        }));
                                    }
                                    OpenBlock::Text { .. } | OpenBlock::RedactedThinking { .. } => {}
                                }
                            }
                        }
                        "message_delta" => {
                            if let Some(u_raw) = ev.get("usage").filter(|v| !v.is_null()) {
                                usage_state.ingest(u_raw)?;
                                let (u, _) = usage_state.to_normalized();
                                yield json!({"type": "usage", "usage": u, "finalFields": []});
                            }
                            if let Some(sr) = ev.pointer("/delta/stop_reason").and_then(Value::as_str) {
                                stop_reason = Some(match sr {
                                    "end_turn" | "stop_sequence" => "stop",
                                    "tool_use" => "tools",
                                    "max_tokens" => "length",
                                    "model_context_window_exceeded" => {
                                        Err(model_error("context-overflow", false))?
                                    }
                                    "refusal" => {
                                        Err(model_error("model-error", false)
                                            .with_details(json!({"upstream": {"type": "refusal"}})))?
                                    }
                                    _ => Err(model_error("unsupported-finish-reason", false))?,
                                });
                            }
                        }
                        "message_stop" => {
                            if disallow_tools && !tool_calls.is_empty() {
                                Err(model_error("invalid-stream", false))?;
                            }
                            let (u, final_fields) = usage_state.to_normalized();
                            if !final_fields.is_empty() {
                                yield json!({
                                    "type": "usage",
                                    "usage": u.clone(),
                                    "finalFields": final_fields.clone(),
                                });
                            }
                            let mut stop = stop_reason.unwrap_or(if !tool_calls.is_empty() {
                                "tools"
                            } else {
                                "stop"
                            });
                            if stop == "stop" && !tool_calls.is_empty() {
                                stop = "tools";
                            }
                            let mut res_ev = json!({
                                "type": "result",
                                "text": text.clone(),
                                "blocks": blocks.clone(),
                                "stop": stop,
                                "usage": u,
                                "finalFields": final_fields,
                            });
                            if !tool_calls.is_empty() {
                                res_ev["toolCalls"] = Value::Array(tool_calls.clone());
                            }
                            stopped = true;
                            yield res_ev;
                        }
                        _ => {}
                    }
                }
            }
        }

        if std::str::from_utf8(&buffer).is_err() {
            Err(transport_error("stream-read-exception", started, Some(total), None))?;
        }
        if !stopped {
            Err(incomplete_stream_error(started, Some(total)))?;
        }
    };

    Ok(Box::pin(stream))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::context::messages::fold_tool_history_to_text;

    #[test]
    fn double_layer7_notices_preserve_bp3_and_extended_thinking() {
        let entry = json!({
            "id": "claude-sonnet-4-5",
            "contextWindow": 200_000,
            "maxOutputTokens": 64_000,
            "reasoningEfforts": ["low", "medium", "high"],
        });
        let payload = json!({
            "model": "anth/claude-sonnet-4-5",
            "reasoningEffort": "high",
            "maxOutputTokens": 16_000,
            "tools": [
                {
                    "name": "ping",
                    "description": "Ping",
                    "parameters": {"type": "object", "properties": {}},
                }
            ],
            "messages": [
                {"role": "system", "content": "Base instructions"},
                {"role": "user", "content": "Hello"},
                {
                    "role": "assistant",
                    "model": "anth/claude-sonnet-4-5",
                    "content": "Let me check",
                    "blocks": [
                        {"type": "reasoning", "text": "thinking...", "signature": "sig_valid_1"},
                        {"type": "text", "text": "Let me check"},
                    ],
                },
                {"role": "user", "content": "Continue please"},
                {
                    "role": "assistant",
                    "synthetic": true,
                    "toolCalls": [{"id": "syn_tb", "callRef": "syn_tb", "name": "task_board_notice", "arguments": {}}],
                },
                {
                    "role": "tool",
                    "synthetic": true,
                    "callId": "syn_tb",
                    "callRef": "syn_tb",
                    "name": "task_board_notice",
                    "content": "<task_board>\n[in_progress] #1 Build\n</task_board>",
                },
                {
                    "role": "assistant",
                    "synthetic": true,
                    "toolCalls": [{"id": "syn_tc", "callRef": "syn_tc", "name": "tool_changes_notice", "arguments": {}}],
                },
                {
                    "role": "tool",
                    "synthetic": true,
                    "callId": "syn_tc",
                    "callRef": "syn_tc",
                    "name": "tool_changes_notice",
                    "content": "<tool_changes>\nAdded groups: mcp:github [mcp]\n</tool_changes>",
                },
            ],
        });

        let body = wire_body(&payload, &entry, Some("anth/claude-sonnet-4-5"));
        // Extended Thinking MUST remain enabled (unsigned synthetic assistant pairs were stripped first!).
        assert_eq!(body["thinking"]["type"], json!("enabled"));

        let msgs = body["messages"].as_array().unwrap();
        assert_eq!(msgs.len(), 3, "only durable user/assistant/user messages remain");
        // BP3 cache_control sits on the durable second-to-last message (`msgs[1]`), NOT polluted by synthetic notices!
        assert_eq!(
            msgs[1]["content"][1]["cache_control"],
            json!({"type": "ephemeral"})
        );
        let last_user = &msgs[2];
        assert_eq!(last_user["role"], json!("user"));
        let blocks = last_user["content"].as_array().unwrap();
        assert_eq!(blocks.len(), 3, "durable user block + 2 folded Layer 7 notices");
        assert_eq!(blocks[0]["text"], json!("Continue please"));
        assert!(blocks[0].get("cache_control").is_none());
        assert_eq!(
            blocks[1]["text"],
            json!("<task_board>\n[in_progress] #1 Build\n</task_board>")
        );
        assert!(blocks[1].get("cache_control").is_none());
        assert_eq!(
            blocks[2]["text"],
            json!("<tool_changes>\nAdded groups: mcp:github [mcp]\n</tool_changes>")
        );
        assert!(blocks[2].get("cache_control").is_none());
    }

    #[test]
    fn disabled_tools_mode_folds_tool_history_and_omits_tools_across_all_3_protocols() {
        let entry = json!({
            "id": "claude-sonnet-4-5",
            "contextWindow": 200_000,
            "maxOutputTokens": 64_000,
        });
        let raw_msgs = vec![
            json!({"role": "system", "content": "Sys"}),
            json!({"role": "user", "content": "Run tool"}),
            json!({
                "role": "assistant",
                "content": "Calling ping",
                "toolCalls": [{"id": "c1", "callRef": "c1", "name": "ping", "arguments": "{\"x\":1}"}],
            }),
            json!({"role": "tool", "callId": "c1", "callRef": "c1", "name": "ping", "content": "{\"ok\":true}"}),
            json!({"role": "user", "content": "Summarize"}),
        ];
        let folded = fold_tool_history_to_text(raw_msgs);
        let payload = json!({
            "model": "claude-sonnet-4-5",
            "maxOutputTokens": 1024,
            "messages": folded,
        });

        // 1. Anthropic Messages
        let anth = wire_body(&payload, &entry, Some("anth/claude-sonnet-4-5"));
        assert!(anth.get("tools").is_none());
        assert!(anth.get("tool_choice").is_none());
        let anth_s = anth["messages"].to_string();
        assert!(!anth_s.contains("\"tool_use\""));
        assert!(!anth_s.contains("\"tool_result\""));
        assert!(anth_s.contains("Calling ping"));
        assert!(anth_s.contains("[tool_call name=ping"));
        assert!(anth_s.contains("[tool_result id=c1]"));

        // 2. OpenAI Responses
        let oai = crate::llm::openai_responses::wire_body(&payload, Some("oai/gpt-5"));
        assert!(oai.get("tools").is_none());
        assert!(oai.get("tool_choice").is_none());
        let oai_s = oai["input"].to_string();
        assert!(!oai_s.contains("\"function_call\""));
        assert!(!oai_s.contains("\"function_call_output\""));
        assert!(oai_s.contains("Calling ping"));
        assert!(oai_s.contains("[tool_call name=ping"));
        assert!(oai_s.contains("[tool_result id=c1]"));

        // 3. Chat Completions
        let cc = crate::llm::chat_completions::wire_input(&payload);
        assert!(cc.get("tools").is_none());
        assert!(cc.get("tool_choice").is_none());
        let cc_s = cc["messages"].to_string();
        assert!(!cc_s.contains("\"tool_calls\""));
        assert!(!cc_s.contains("\"role\":\"tool\""));
        assert!(cc_s.contains("Calling ping"));
        assert!(cc_s.contains("[tool_call name=ping"));
        assert!(cc_s.contains("[tool_result id=c1]"));
    }

    #[test]
    fn d3_l2_same_origin_check_strips_foreign_missing_and_synthetic_thinking() {
        let entry = json!({
            "id": "claude-sonnet-4-5",
            "contextWindow": 200_000,
            "maxOutputTokens": 64_000,
            "reasoningEfforts": ["low", "medium", "high"],
        });
        for bad_asst in [
            json!({
                "role": "assistant",
                "model": "anth/claude-opus-4-1",
                "content": "foreign",
                "blocks": [
                    {"type": "reasoning", "text": "foreign thought", "signature": "sig_foreign"},
                    {"type": "text", "text": "foreign"},
                ],
            }),
            json!({
                "role": "assistant",
                "content": "missing model",
                "blocks": [
                    {"type": "reasoning", "text": "no model", "signature": "sig_missing"},
                    {"type": "text", "text": "missing model"},
                ],
            }),
            json!({
                "role": "assistant",
                "model": "anth/claude-sonnet-4-5",
                "synthetic": true,
                "content": "synthetic",
                "blocks": [
                    {"type": "reasoning", "text": "syn", "signature": "sig_syn"},
                    {"type": "text", "text": "synthetic"},
                ],
            }),
        ] {
            let payload = json!({
                "model": "claude-sonnet-4-5",
                "reasoningEffort": "high",
                "maxOutputTokens": 16_000,
                "messages": [
                    {"role": "user", "content": "Hello"},
                    bad_asst,
                ],
            });
            let body = wire_body(&payload, &entry, Some("anth/claude-sonnet-4-5"));
            assert!(
                body.get("thinking").is_none(),
                "L2 must disable thinking when tail assistant is foreign/missing/synthetic"
            );
            let serialized = body["messages"].to_string();
            assert!(!serialized.contains("\"thinking\""));
            assert!(!serialized.contains("sig_"));
        }
    }
}
