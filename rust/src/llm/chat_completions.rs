//! Chat Completions (`POST .../chat/completions`) streaming wire adapter (Layer 2).
//!
//! Cleanly separated into:
//! 1. Outbound request encoding & static input token estimation (`wire_input`,
//!    `estimate_image_part_tokens`, `estimate_input_tokens`)
//! 2. Pure synchronous protocol state machine ([`ChatStreamDecoder`]) deferring `result` to EOF
//! 3. Thin async transport wrapper delegating HTTP/SSE/errors to [`super::wire`]
//!
//! Zero `unsafe`.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};

#[cfg(test)]
use async_trait::async_trait;
use serde_json::{Map, Value, json};

use super::proxy::TransportClient;
use super::sse::SseEvent;
use super::transport_diagnostics::invalid_stream_error;
use super::usage::{UsageTally, normalize_chat_usage};
use super::wire::{
    DecoderError, MAX_TOOL_CALLS, SseStreamDecoder, add_semantic, detect_sse_error_frame,
    merge_tool_identity, model_error, open_sse_response, parse_json_object_frame, run_sse_stream,
    safe_non_negative_u64, stream_limits,
};
#[cfg(test)]
pub(super) use super::wire::unique_wire_model;

#[cfg(test)]
pub(crate) use super::wire::{
    NON_SSE_LIMIT, non_sse_error, stream_error, test_add_semantic, test_error_object,
    test_incomplete_stream_error, test_non_sse_error, test_response_error, test_stream_error,
    test_token_classes, test_transport_error,
};

#[cfg(test)]
use crate::definitions::provider::{resolve_effective_provider, strip_model_transport_overrides};
#[cfg(test)]
use crate::llm::Protocol;
use crate::{
    definitions::LAYER7_NOTICE_NAMES,
    errors::{Error, Result},
    llm::ModelStream,
};

#[cfg(test)]
#[derive(Default)]
pub struct ChatCompletions;

// ==================== 1. Outbound Request Encoding & Token Estimation ====================

fn has_live_image_part(parts: Option<&Vec<Value>>) -> bool {
    parts.is_some_and(|arr| {
        arr.iter().any(|p| {
            p["type"].as_str() == Some("image")
                && p["mediaType"].as_str().is_some_and(|s| !s.is_empty())
                && p["data"].as_str().is_some_and(|s| !s.is_empty())
        })
    })
}

fn chat_user_multimodal_content_blocks(content: &str, parts: &[Value]) -> Vec<Value> {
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
                if let (Some(mime), Some(data)) = (
                    part["mediaType"].as_str().filter(|s| !s.is_empty()),
                    part["data"].as_str().filter(|s| !s.is_empty()),
                ) {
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
    blocks
}

fn push_chat_user_text(messages: &mut Vec<Value>, text: &str) {
    if let Some(last) = messages.last_mut().filter(|m| m["role"] == "user") {
        if text.is_empty() {
            return;
        }
        match last.get_mut("content") {
            Some(Value::String(prev)) => {
                if prev.is_empty() {
                    *prev = text.to_owned();
                } else {
                    prev.push_str("\n\n");
                    prev.push_str(text);
                }
            }
            Some(Value::Array(arr)) => {
                arr.push(json!({"type": "text", "text": text}));
            }
            _ => {
                last["content"] = json!(text);
            }
        }
        return;
    }
    messages.push(json!({
        "role": "user",
        "content": text,
    }));
}

fn push_chat_user_blocks(messages: &mut Vec<Value>, blocks: Vec<Value>) {
    if blocks.is_empty() {
        push_chat_user_text(messages, "");
        return;
    }
    if let Some(last) = messages.last_mut().filter(|m| m["role"] == "user") {
        match last.get_mut("content") {
            Some(Value::Array(arr)) => {
                arr.extend(blocks);
            }
            Some(Value::String(prev)) => {
                let mut merged = Vec::with_capacity(blocks.len() + 1);
                if !prev.is_empty() {
                    merged.push(json!({"type": "text", "text": prev.clone()}));
                }
                merged.extend(blocks);
                last["content"] = Value::Array(merged);
            }
            _ => {
                last["content"] = Value::Array(blocks);
            }
        }
        return;
    }
    messages.push(json!({
        "role": "user",
        "content": Value::Array(blocks),
    }));
}

fn extract_assistant_text<'a>(message: &'a Value, fallback: &'a str) -> Cow<'a, str> {
    let mut text_collected = String::new();
    if let Some(blocks) = message.get("blocks").and_then(Value::as_array) {
        for b in blocks {
            if b["type"].as_str() == Some("text")
                && let Some(t) = b["text"].as_str()
            {
                text_collected.push_str(t);
            }
        }
    }
    if !text_collected.is_empty() {
        Cow::Owned(text_collected)
    } else {
        Cow::Borrowed(fallback)
    }
}

pub(crate) fn wire_input(payload: &Value) -> Value {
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
            && tcs[0]["id"]
                .as_str()
                .is_some_and(|id| !id.is_empty() && tail["callId"].as_str() == Some(id))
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

    let mut messages: Vec<Value> = Vec::with_capacity(source_msgs.len() + 1);
    let mut synthetic_calls: HashMap<String, (String, String)> = HashMap::new();

    for message in source_msgs {
        let role = message.get("role").and_then(Value::as_str);
        let content_str = message
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or_default();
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
                let call_id = message
                    .get("callId")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                let is_synthetic_tool =
                    is_synthetic || (!call_id.is_empty() && synthetic_calls.contains_key(call_id));
                if is_synthetic_tool {
                    let (recorded_name, recorded_args) = synthetic_calls
                        .get(call_id)
                        .map(|(n, a)| (n.as_str(), a.as_str()))
                        .unwrap_or(("", ""));
                    let tool_name = if !recorded_name.is_empty() {
                        recorded_name
                    } else {
                        message
                            .get("name")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .unwrap_or("runtime_event")
                    };
                    if tool_name == "compacted_context_anchor" {
                        if has_live_image_part(parts_arr) {
                            push_chat_user_blocks(
                                &mut messages,
                                chat_user_multimodal_content_blocks(
                                    content_str,
                                    parts_arr.unwrap(),
                                ),
                            );
                        } else {
                            push_chat_user_text(&mut messages, content_str);
                        }
                    } else {
                        let trimmed_args = recorded_args.trim();
                        let event_text = if !trimmed_args.is_empty() && trimmed_args != "{}" {
                            format!(
                                "<runtime_event name=\"{tool_name}\">\n<arguments>{trimmed_args}</arguments>\n<result>{content_str}</result>\n</runtime_event>"
                            )
                        } else {
                            format!(
                                "<runtime_event name=\"{tool_name}\">{content_str}</runtime_event>"
                            )
                        };
                        if has_live_image_part(parts_arr)
                            && let Some(parts) = parts_arr
                        {
                            let mut event_blocks =
                                vec![json!({"type": "text", "text": event_text})];
                            for p in parts {
                                if p["type"].as_str() == Some("image")
                                    && let (Some(mime), Some(data)) = (
                                        p["mediaType"].as_str().filter(|s| !s.is_empty()),
                                        p["data"].as_str().filter(|s| !s.is_empty()),
                                    )
                                {
                                    event_blocks.push(json!({
                                        "type": "image_url",
                                        "image_url": {"url": format!("data:{mime};base64,{data}")}
                                    }));
                                }
                            }
                            push_chat_user_blocks(&mut messages, event_blocks);
                        } else {
                            push_chat_user_text(&mut messages, &event_text);
                        }
                    }
                    continue;
                }

                let mut text_content = content_str.to_owned();
                // P0-1: NEVER fabricate a `role: "user"` message to carry tool images in chat-completions!
                // Deterministically degrade tool result images in-place inside `role: "tool"` string content.
                if has_live_image_part(parts_arr)
                    && let Some(parts) = parts_arr
                {
                    for p in parts {
                        if p["type"].as_str() == Some("image")
                            && let (Some(mime), Some(_)) = (
                                p["mediaType"].as_str().filter(|s| !s.is_empty()),
                                p["data"].as_str().filter(|s| !s.is_empty()),
                            )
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
                let tcs = message["toolCalls"].as_array().unwrap();
                if is_synthetic {
                    // Project synthetic runtime tool pairs onto `role: "user"` messages rather
                    // than emitting undeclared `tool_calls` or synthetic `reasoning_content: ""`.
                    for tc in tcs {
                        if let Some(cid) = tc
                            .get("id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                        {
                            let name = tc
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_owned();
                            let args = match tc.get("arguments") {
                                Some(Value::String(s)) => s.clone(),
                                Some(v) if !v.is_null() => v.to_string(),
                                _ => String::new(),
                            };
                            synthetic_calls.insert(cid.to_owned(), (name, args));
                        }
                    }
                    let final_text = extract_assistant_text(message, content_str);
                    if !final_text.is_empty() {
                        if let Some(last) = messages.last_mut().filter(|m| {
                            m["role"] == "assistant"
                                && m.get("tool_calls").is_none()
                                && m.get("reasoning_content").is_none()
                        }) && let Some(Value::String(prev)) = last.get_mut("content")
                        {
                            if prev.is_empty() {
                                *prev = final_text.into_owned();
                            } else {
                                prev.push_str("\n\n");
                                prev.push_str(&final_text);
                            }
                        } else {
                            messages.push(json!({
                                "role": "assistant",
                                "content": final_text,
                            }));
                        }
                    }
                    continue;
                }

                let calls: Vec<Value> = tcs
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
            Some("user") => {
                if has_live_image_part(parts_arr) {
                    push_chat_user_blocks(
                        &mut messages,
                        chat_user_multimodal_content_blocks(content_str, parts_arr.unwrap()),
                    );
                } else {
                    push_chat_user_text(&mut messages, content_str);
                }
            }
            _ => {
                messages.push(json!({
                    "role": message.get("role"),
                    "content": message.get("content"),
                }));
            }
        }
    }

    for notice in trailing_layer7_notices {
        push_chat_user_text(&mut messages, notice);
    }

    let mut result = Map::new();
    result.insert("messages".into(), json!(messages));
    if let Some(tools) = payload.get("tools").and_then(Value::as_array) {
        result.insert(
            "tools".into(),
            json!(
                tools
                    .iter()
                    .map(|tool| json!({
                        "type": "function",
                        "function": {
                            "name": tool.get("name"),
                            "description": tool.get("description"),
                            "parameters": tool.get("parameters")
                        }
                    }))
                    .collect::<Vec<_>>()
            ),
        );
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
                    if p["type"].as_str() == Some("image")
                        && p["mediaType"].as_str().is_some_and(|s| !s.is_empty())
                        && p["data"].as_str().is_some_and(|s| !s.is_empty())
                    {
                        has_images = true;
                        vision_tokens =
                            vision_tokens.saturating_add(estimate_image_part_tokens(p));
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

fn wire_body(provider: &Value, payload: &Value) -> Value {
    let mut body = Map::new();
    body.insert(
        "model".into(),
        payload.get("model").cloned().unwrap_or(Value::Null),
    );
    if let Value::Object(wire) = wire_input(payload) {
        body.extend(wire);
    }
    body.insert("stream".into(), json!(true));
    body.insert("stream_options".into(), json!({"include_usage": true}));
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
    Value::Object(body)
}

// ==================== 2. Pure Synchronous ChatStreamDecoder ====================

#[derive(Default)]
struct ToolSlot {
    id: String,
    name: String,
    arguments: String,
}

/// Pure synchronous Chat Completions SSE state machine (zero clocks, zero sinks, zero I/O).
pub(crate) struct ChatStreamDecoder {
    semantic_limit: u64,
    disallow_tools: bool,
    semantic: u64,
    text: String,
    blocks: Vec<Value>,
    finish: Option<&'static str>,
    done: bool,
    saw_legacy: bool,
    tools: BTreeMap<u64, ToolSlot>,
    last_slot: Option<u64>,
    next_slot: u64,
    usage_tally: UsageTally,
}

impl ChatStreamDecoder {
    pub(crate) fn new(semantic_limit: u64, disallow_tools: bool) -> Self {
        Self {
            semantic_limit,
            disallow_tools,
            semantic: 0,
            text: String::new(),
            blocks: Vec::new(),
            finish: None,
            done: false,
            saw_legacy: false,
            tools: BTreeMap::new(),
            last_slot: None,
            next_slot: 0,
            usage_tally: UsageTally::default(),
        }
    }

    fn apply_tool_calls(&mut self, items: &[Value]) -> std::result::Result<(), DecoderError> {
        for item_val in items {
            let Some(item) = item_val.as_object() else {
                return Err(DecoderError::Invalid(invalid_stream_error(
                    "invalid-tool-call",
                )));
            };

            if let Some(kind) = item.get("type").filter(|v| !v.is_null()) {
                match kind.as_str() {
                    Some("") | Some("function") => {}
                    _ => {
                        return Err(DecoderError::Invalid(invalid_stream_error(
                            "invalid-tool-call",
                        )));
                    }
                }
            }

            let id = match item.get("id") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.as_str()),
                Some(_) => {
                    return Err(DecoderError::Invalid(invalid_stream_error(
                        "invalid-tool-call",
                    )));
                }
            };

            let (name, arguments) = match item.get("function") {
                None | Some(Value::Null) => (None, None),
                Some(Value::Object(f)) => {
                    let n = match f.get("name") {
                        None | Some(Value::Null) => None,
                        Some(Value::String(s)) => Some(s.as_str()),
                        Some(_) => {
                            return Err(DecoderError::Invalid(invalid_stream_error(
                                "invalid-tool-call",
                            )));
                        }
                    };
                    let a = match f.get("arguments") {
                        None | Some(Value::Null) => None,
                        Some(Value::String(s)) => Some(s.as_str()),
                        Some(_) => {
                            return Err(DecoderError::Invalid(invalid_stream_error(
                                "invalid-tool-call",
                            )));
                        }
                    };
                    (n, a)
                }
                Some(_) => {
                    return Err(DecoderError::Invalid(invalid_stream_error(
                        "invalid-tool-call",
                    )));
                }
            };

            let non_empty_id = id.filter(|s| !s.is_empty());
            let non_empty_name = name.filter(|s| !s.is_empty());

            let resolved: u64 = match item.get("index") {
                Some(v) if !v.is_null() => safe_non_negative_u64(v).ok_or_else(|| {
                    DecoderError::Invalid(invalid_stream_error("invalid-tool-call"))
                })?,
                _ => {
                    // Deterministic slot allocation when `index` is absent or null:
                    // (a) reuse slot matching non-empty `id`
                    if let Some(incoming_id) = non_empty_id
                        && let Some((&slot_idx, _)) =
                            self.tools.iter().find(|(_, slot)| slot.id == incoming_id)
                    {
                        slot_idx
                    } else if non_empty_id.is_some()
                        || (non_empty_name.is_some()
                            && match self.last_slot.and_then(|ls| self.tools.get(&ls)) {
                                None => true,
                                Some(last) => {
                                    !last.name.is_empty()
                                        && Some(last.name.as_str()) != non_empty_name
                                }
                            })
                    {
                        // (b) allocate next_slot for a brand-new id or distinct tool name
                        self.next_slot
                    } else if let Some(ls) = self.last_slot {
                        // (c) reuse last_slot
                        ls
                    } else {
                        // (d) default slot 0
                        0
                    }
                }
            };

            if !self.tools.contains_key(&resolved) && self.tools.len() >= MAX_TOOL_CALLS {
                return Err(DecoderError::Invalid(invalid_stream_error(
                    "tool-call-limit",
                )));
            }

            self.last_slot = Some(resolved);
            self.next_slot = self.next_slot.max(resolved.saturating_add(1));

            let slot = self.tools.entry(resolved).or_default();
            merge_tool_identity(&mut slot.id, non_empty_id)?;
            merge_tool_identity(&mut slot.name, non_empty_name)?;
            if let Some(args) = arguments
                && !args.is_empty()
            {
                self.semantic = add_semantic(self.semantic, args, self.semantic_limit)?;
                slot.arguments.push_str(args);
            }
        }
        Ok(())
    }
}

fn map_chat_finish_reason(val: Option<&Value>) -> Result<Option<&'static str>> {
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) if s.is_empty() => Ok(None),
        Some(Value::String(s)) => match s.as_str() {
            "stop" | "end_turn" | "stop_sequence" => Ok(Some("stop")),
            "tool_calls" | "function_call" | "tool_use" => Ok(Some("tools")),
            "length" | "max_tokens" => Ok(Some("length")),
            "refusal" => Err(model_error("model-error", false)
                .with_details(json!({"upstream": {"type": "refusal"}}))),
            _ => Err(model_error("unsupported-finish-reason", false)),
        },
        Some(_) => Err(model_error("unsupported-finish-reason", false)),
    }
}

fn extract_content_pieces(delta: &Map<String, Value>) -> Result<Vec<(&'static str, String)>> {
    let mut pieces = Vec::new();
    match delta.get("content") {
        None | Some(Value::Null) => {}
        Some(Value::String(s)) => {
            if !s.is_empty() {
                pieces.push(("text", s.clone()));
            }
        }
        Some(Value::Array(arr)) => {
            for item in arr {
                let Some(part) = item.as_object() else {
                    return Err(invalid_stream_error("invalid-delta"));
                };
                match part.get("type").and_then(Value::as_str) {
                    Some("thinking" | "reasoning") => match part.get("thinking") {
                        Some(Value::String(s)) => {
                            if !s.is_empty() {
                                pieces.push(("reasoning", s.clone()));
                            }
                        }
                        Some(Value::Array(sub)) => {
                            for entry in sub {
                                let Some(sub_obj) = entry.as_object() else {
                                    return Err(invalid_stream_error("invalid-delta"));
                                };
                                match sub_obj.get("text") {
                                    None | Some(Value::Null) => {}
                                    Some(Value::String(t)) => {
                                        if !t.is_empty() {
                                            pieces.push(("reasoning", t.clone()));
                                        }
                                    }
                                    Some(_) => return Err(invalid_stream_error("invalid-delta")),
                                }
                            }
                        }
                        None | Some(Value::Null) => match part.get("text") {
                            None | Some(Value::Null) => {}
                            Some(Value::String(t)) => {
                                if !t.is_empty() {
                                    pieces.push(("reasoning", t.clone()));
                                }
                            }
                            Some(_) => return Err(invalid_stream_error("invalid-delta")),
                        },
                        Some(_) => return Err(invalid_stream_error("invalid-delta")),
                    },
                    Some("text") => match part.get("text") {
                        None | Some(Value::Null) => {}
                        Some(Value::String(t)) => {
                            if !t.is_empty() {
                                pieces.push(("text", t.clone()));
                            }
                        }
                        Some(_) => return Err(invalid_stream_error("invalid-delta")),
                    },
                    _ => {}
                }
            }
        }
        Some(_) => return Err(invalid_stream_error("invalid-delta")),
    }
    Ok(pieces)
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
        blocks.push(json!({"type": kind, "text": text}));
        index
    }
}

impl SseStreamDecoder for ChatStreamDecoder {
    fn push(
        &mut self,
        event: SseEvent,
        out: &mut Vec<Value>,
    ) -> std::result::Result<(), DecoderError> {
        let trimmed = event.data.trim();
        if trimmed.is_empty() {
            return Ok(());
        }
        if self.done {
            return Err(DecoderError::Invalid(invalid_stream_error(
                "unexpected-post-terminal-output",
            )));
        }
        if trimmed == "[DONE]" {
            if self.finish.is_none() {
                return Err(DecoderError::IncompleteStream);
            }
            self.done = true;
            return Ok(());
        }

        let raw_map = parse_json_object_frame(&event.data)?;
        let raw_val = Value::Object(raw_map);
        if detect_sse_error_frame(&raw_val) {
            return Err(DecoderError::StreamError(raw_val));
        }
        let raw_map = raw_val.as_object().expect("just constructed object");

        // Validate `choices` BEFORE extracting `usage` so invalid `choices` never leaks usage.
        let empty_choices = Vec::new();
        let choices: &[Value] = match raw_map.get("choices") {
            None | Some(Value::Null) => &empty_choices,
            Some(Value::Array(arr)) => arr.as_slice(),
            Some(_) => {
                return Err(DecoderError::Invalid(invalid_stream_error(
                    "invalid-choices",
                )));
            }
        };
        let mut parsed_choices: Vec<(&Map<String, Value>, u64)> = Vec::with_capacity(choices.len());
        for choice_val in choices {
            let Some(choice) = choice_val.as_object() else {
                return Err(DecoderError::Invalid(invalid_stream_error(
                    "invalid-choices",
                )));
            };
            let idx = match choice.get("index") {
                None | Some(Value::Null) => 0u64,
                Some(v) => safe_non_negative_u64(v)
                    .ok_or_else(|| DecoderError::Invalid(invalid_stream_error("invalid-choices")))?,
            };
            parsed_choices.push((choice, idx));
        }

        if let Some(norm) = normalize_chat_usage(raw_map)?
            && let Some(usage_ev) = self.usage_tally.fold(&norm, choices.is_empty())
        {
            out.push(usage_ev);
        }

        let empty_obj = Map::new();
        for (choice, choice_index) in parsed_choices {
            if choice_index != 0 {
                continue;
            }

            let delta: &Map<String, Value> = match choice.get("delta") {
                Some(Value::Object(m)) => m,
                Some(Value::Null) | None => match choice.get("message") {
                    Some(Value::Object(m)) => m,
                    Some(Value::Null) | None => &empty_obj,
                    Some(_) => {
                        return Err(DecoderError::Invalid(invalid_stream_error(
                            "invalid-delta",
                        )));
                    }
                },
                Some(_) => {
                    return Err(DecoderError::Invalid(invalid_stream_error("invalid-delta")));
                }
            };

            let has_legacy = match delta.get("function_call") {
                None | Some(Value::Null) => false,
                Some(Value::Object(_)) => true,
                Some(_) => {
                    return Err(DecoderError::Invalid(invalid_stream_error(
                        "legacy-function-call",
                    )));
                }
            };

            // Reasoning first (before content), checking `reasoning` ONLY when `reasoning_content`
            // is absent, null, or empty string.
            let reasoning_primary = match delta.get("reasoning_content") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.as_str()),
                Some(_) => {
                    return Err(DecoderError::Invalid(invalid_stream_error("invalid-delta")));
                }
            };
            let reasoning_str: Option<&str> = match reasoning_primary {
                Some(s) if !s.is_empty() => Some(s),
                _ => match delta.get("reasoning") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(s)) if !s.is_empty() => Some(s.as_str()),
                    Some(Value::String(_)) => None,
                    Some(_) => {
                        return Err(DecoderError::Invalid(invalid_stream_error(
                            "invalid-delta",
                        )));
                    }
                },
            };

            let content_pieces = extract_content_pieces(delta)?;

            let tool_calls_slice: Option<&[Value]> = match delta.get("tool_calls") {
                None | Some(Value::Null) => None,
                Some(Value::Array(arr)) => Some(arr.as_slice()),
                Some(_) => {
                    return Err(DecoderError::Invalid(invalid_stream_error(
                        "invalid-tool-call",
                    )));
                }
            };

            let next_finish = map_chat_finish_reason(choice.get("finish_reason"))?;

            if let Some(existing_finish) = self.finish {
                let has_output = has_legacy
                    || reasoning_str.is_some()
                    || !content_pieces.is_empty()
                    || tool_calls_slice.is_some_and(|s| !s.is_empty());
                let finish_conflict = next_finish.is_some_and(|nf| nf != existing_finish);
                if has_output || finish_conflict {
                    return Err(DecoderError::Invalid(invalid_stream_error(
                        "unexpected-post-terminal-output",
                    )));
                }
                continue;
            }

            if has_legacy {
                self.saw_legacy = true;
            }

            if let Some(part) = reasoning_str {
                self.semantic = add_semantic(self.semantic, part, self.semantic_limit)?;
                let block_index = append_block(&mut self.blocks, "reasoning", part);
                out.push(json!({
                    "type": "delta",
                    "kind": "reasoning",
                    "blockIndex": block_index,
                    "text": part,
                }));
            }

            for (kind, part) in content_pieces {
                self.semantic = add_semantic(self.semantic, &part, self.semantic_limit)?;
                if kind == "text" {
                    self.text.push_str(&part);
                }
                let block_index = append_block(&mut self.blocks, kind, &part);
                out.push(json!({
                    "type": "delta",
                    "kind": kind,
                    "blockIndex": block_index,
                    "text": part,
                }));
            }

            if let Some(items) = tool_calls_slice {
                self.apply_tool_calls(items)?;
            }

            if let Some(nf) = next_finish {
                self.finish = Some(nf);
            }
        }
        Ok(())
    }

    fn finish(&mut self, out: &mut Vec<Value>) -> std::result::Result<(), DecoderError> {
        let Some(mut stop) = self.finish else {
            return Err(DecoderError::IncompleteStream);
        };

        // Check `toolChoice == "none"` BEFORE `length` truncation clears tool calls.
        if self.disallow_tools && (!self.tools.is_empty() || self.saw_legacy) {
            return Err(DecoderError::Invalid(invalid_stream_error(
                "disallowed-tool-call",
            )));
        }

        let mut complete_calls = Vec::new();
        if stop != "length" {
            if self.saw_legacy {
                return Err(DecoderError::Invalid(invalid_stream_error(
                    "legacy-function-call",
                )));
            }
            let mut seen_ids = HashSet::with_capacity(self.tools.len());
            for slot in self.tools.values() {
                if slot.id.is_empty() || slot.name.is_empty() {
                    return Err(DecoderError::Invalid(invalid_stream_error(
                        "incomplete-tool-call",
                    )));
                }
                if !seen_ids.insert(slot.id.as_str()) {
                    return Err(DecoderError::Invalid(invalid_stream_error(
                        "duplicate-tool-id",
                    )));
                }
                let args = if slot.arguments.trim().is_empty() {
                    "{}"
                } else {
                    slot.arguments.as_str()
                };
                complete_calls.push(json!({
                    "id": slot.id,
                    "name": slot.name,
                    "arguments": args,
                }));
            }
            // Compatible services may finish a tool turn with `stop`; promote to `tools`.
            if stop == "stop" && !complete_calls.is_empty() {
                stop = "tools";
            }
            if stop == "tools" && complete_calls.is_empty() {
                return Err(DecoderError::Invalid(invalid_stream_error(
                    "empty-tool-stop",
                )));
            }
        }

        let mut result = json!({
            "type": "result",
            "text": self.text,
            "stop": stop,
            "blocks": self.blocks,
        });
        if !complete_calls.is_empty() {
            result["toolCalls"] = Value::Array(complete_calls);
        }
        if !self.usage_tally.is_empty() {
            result["usage"] = self.usage_tally.usage_value();
            result["finalFields"] = self.usage_tally.final_fields_value();
        }
        out.push(result);
        Ok(())
    }
}

// ==================== 3. Thin Async Transport Wrapper ====================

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
    let disallow_tools = payload.get("toolChoice").and_then(Value::as_str) == Some("none");
    let body = wire_body(provider, payload);
    let (response, started) = open_sse_response(
        provider,
        "chat/completions",
        &[],
        secret,
        body,
        transport,
    )
    .await?;
    let (semantic_limit, stream_limit) = stream_limits(entry, payload);
    let decoder = ChatStreamDecoder::new(semantic_limit, disallow_tools);
    Ok(run_sse_stream(response, started, stream_limit, decoder))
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

#[cfg(test)]
mod tests;
