//! Anthropic Messages (`POST .../messages`) streaming wire adapter.
//!
//! Manages up to 4 deterministic `cache_control: {"type": "ephemeral"}` breakpoints
//! (preserving `tools` + `tool_choice: {"type": "none"}` on `sideband` and isolating
//! `responseFormat` in a secondary uncached `system` block), replays signed `thinking` /
//! `redacted_thinking` blocks while safely stripping unsigned cross-model reasoning history,
//! and normalizes total-semantics 5-field `Usage` (`input = input_tokens + cache_read + cache_creation`).

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{Map, Value, json};

use super::proxy::TransportClient;
use super::sse::SseEvent;
use super::transport_diagnostics::invalid_stream_error;
use super::usage::AnthropicUsageAccumulator;
use super::wire::{
    DecoderError, MAX_TOOL_CALLS, SseStreamDecoder, add_semantic, detect_sse_error_frame,
    model_error, open_sse_response, parse_json_object_frame, run_sse_stream, safe_non_negative_u64,
    stream_limits,
};
use crate::{
    definitions::LAYER7_NOTICE_NAMES,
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
                    if let (Some(mime), Some(data)) = (
                        p["mediaType"].as_str().filter(|s| !s.is_empty()),
                        p["data"].as_str().filter(|s| !s.is_empty()),
                    ) {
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
    emitted_asst_signed: &mut Vec<bool>,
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
    emitted_asst_signed.push(true);
}

fn push_assistant_blocks(
    messages: &mut Vec<Value>,
    emitted_asst_signed: &mut Vec<bool>,
    ablocks: Vec<Value>,
    this_asst_signed: bool,
) {
    if ablocks.is_empty() {
        return;
    }
    if let Some(last) = messages.last_mut().filter(|m| m["role"] == "assistant")
        && let Some(arr) = last["content"].as_array_mut()
    {
        // Never place `thinking` / `redacted_thinking` after existing `text` / `tool_use` blocks
        // when merging consecutive assistant messages, and mark the merged message unsigned if
        // either incoming blocks were unsigned or incoming thinking blocks had to be stripped.
        let mut stripped_thinking = false;
        let mut filtered = Vec::with_capacity(ablocks.len());
        for b in ablocks {
            if matches!(
                b["type"].as_str(),
                Some("thinking" | "redacted_thinking")
            ) {
                stripped_thinking = true;
            } else {
                filtered.push(b);
            }
        }
        arr.extend(filtered);
        if (!this_asst_signed || stripped_thinking)
            && let Some(slot) = emitted_asst_signed.last_mut()
        {
            *slot = false;
        }
        return;
    }
    messages.push(json!({
        "role": "assistant",
        "content": ablocks,
    }));
    emitted_asst_signed.push(this_asst_signed);
}

fn extract_assistant_text<'a>(msg: &'a Value, fallback: &'a str) -> Cow<'a, str> {
    let mut text_collected = String::new();
    if let Some(blocks) = msg.get("blocks").and_then(Value::as_array) {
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

pub(crate) fn wire_body(
    payload: &Value,
    entry: &Value,
    active_model_key: Option<&str>,
) -> Value {
    let mut sys_parts: Vec<&str> = Vec::new();
    let mut messages: Vec<Value> = Vec::new();
    let mut emitted_asst_signed: Vec<bool> = Vec::new();
    let mut synthetic_calls: HashMap<String, (String, String)> = HashMap::new();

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
                push_user_blocks(&mut messages, &mut emitted_asst_signed, Vec::new(), ublocks);
            }
            "tool" => {
                let call_id = msg.get("callId").and_then(Value::as_str).unwrap_or_default();
                let is_synthetic_tool = msg.get("synthetic").and_then(Value::as_bool) == Some(true)
                    || (!call_id.is_empty() && synthetic_calls.contains_key(call_id));
                if is_synthetic_tool {
                    let (recorded_name, recorded_args) = synthetic_calls
                        .get(call_id)
                        .map(|(n, a)| (n.as_str(), a.as_str()))
                        .unwrap_or(("", ""));
                    let tool_name = if !recorded_name.is_empty() {
                        recorded_name
                    } else {
                        msg.get("name")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                            .unwrap_or("runtime_event")
                    };
                    let mut ublocks = if tool_name == "compacted_context_anchor" {
                        anthropic_content_parts(content_str, parts)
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
                        let mut blocks = vec![json!({"type": "text", "text": event_text})];
                        if let Some(arr) = parts {
                            for p in arr {
                                if p["type"].as_str() == Some("image")
                                    && let (Some(mime), Some(data)) = (
                                        p["mediaType"].as_str().filter(|s| !s.is_empty()),
                                        p["data"].as_str().filter(|s| !s.is_empty()),
                                    )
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
                        }
                        blocks
                    };
                    if ublocks.is_empty() {
                        ublocks.push(json!({"type": "text", "text": " "}));
                    }
                    push_user_blocks(&mut messages, &mut emitted_asst_signed, Vec::new(), ublocks);
                    continue;
                }

                let has_img = parts.is_some_and(|arr| {
                    arr.iter().any(|p| {
                        p["type"].as_str() == Some("image")
                            && p["mediaType"].as_str().is_some_and(|s| !s.is_empty())
                            && p["data"].as_str().is_some_and(|s| !s.is_empty())
                    })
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
                push_user_blocks(&mut messages, &mut emitted_asst_signed, vec![tr], Vec::new());
            }
            "assistant" => {
                let is_synthetic = msg.get("synthetic").and_then(Value::as_bool) == Some(true);
                let tcs = msg.get("toolCalls").and_then(Value::as_array);
                let has_tool_calls = tcs.is_some_and(|calls| !calls.is_empty());
                if is_synthetic && has_tool_calls {
                    // Project synthetic runtime tool pairs onto `user` messages rather than
                    // emitting undeclared `tool_use` blocks or breaking Extended Thinking.
                    if let Some(calls) = tcs {
                        for tc in calls {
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
                    }
                    let final_text = extract_assistant_text(msg, content_str);
                    if !final_text.is_empty() {
                        push_assistant_blocks(
                            &mut messages,
                            &mut emitted_asst_signed,
                            vec![json!({"type": "text", "text": final_text})],
                            false,
                        );
                    }
                    continue;
                }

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
                if let Some(calls) = tcs {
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
                let this_asst_signed = same_origin_model
                    && ablocks
                        .first()
                        .and_then(|b| b["type"].as_str())
                        .is_some_and(|t| matches!(t, "thinking" | "redacted_thinking"));
                push_assistant_blocks(
                    &mut messages,
                    &mut emitted_asst_signed,
                    ablocks,
                    this_asst_signed,
                );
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
        emitted_asst_signed.insert(0, true);
    }
    debug_assert_eq!(messages.len(), emitted_asst_signed.len());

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
    // after the last pure `user` turn (containing ZERO `tool_result` blocks) fails to begin with a
    // valid same-origin signed `thinking` or `redacted_thinking` block. Evaluate ONCE over durable
    // messages BEFORE folding trailing Layer 7 notices!
    let last_pure_user_idx = messages.iter().rposition(|m| {
        m["role"].as_str() == Some("user")
            && m["content"].as_array().is_some_and(|arr| {
                !arr.is_empty() && arr.iter().all(|b| b["type"].as_str() != Some("tool_result"))
            })
    });
    let tail_start = last_pure_user_idx.map_or(0, |i| i + 1);
    let can_enable_thinking = (tail_start..messages.len()).all(|i| {
        if messages[i]["role"].as_str() != Some("assistant") {
            return true;
        }
        emitted_asst_signed[i]
            && messages[i]["content"]
                .as_array()
                .and_then(|arr| arr.first())
                .and_then(|b| b["type"].as_str())
                .is_some_and(|t| matches!(t, "thinking" | "redacted_thinking"))
    });

    // Fold all transient Layer 7 notices back in original order onto the tail `user` wire message
    // AFTER Breakpoint 3 & Extended Thinking evaluation!
    if !trailing_layer7_notices.is_empty() {
        let notice_blocks: Vec<Value> = trailing_layer7_notices
            .into_iter()
            .map(|notice| json!({"type": "text", "text": notice}))
            .collect();
        push_user_blocks(
            &mut messages,
            &mut emitted_asst_signed,
            Vec::new(),
            notice_blocks,
        );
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

// ==================== Pure Synchronous AnthropicStreamDecoder ====================

struct CompletedToolCall {
    id: String,
    name: String,
    arguments: String,
}

enum BlockSlot {
    Text {
        block_pos: Option<usize>,
    },
    Thinking {
        block_pos: Option<usize>,
        signature: String,
    },
    RedactedThinking {
        _block_pos: Option<usize>,
    },
    ToolUse {
        id: String,
        name: String,
        partial_json: String,
        initial_input: Option<String>,
        saw_non_empty_json_delta: bool,
    },
    Ignored,
    Closed,
}

fn optional_str_with_reason<'a>(
    val: Option<&'a Value>,
    reason: &'static str,
) -> std::result::Result<Option<&'a str>, DecoderError> {
    match val {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.as_str())),
        Some(_) => Err(DecoderError::Invalid(invalid_stream_error(reason))),
    }
}

/// Pure synchronous Anthropic Messages SSE state machine (zero clocks, zero sinks, zero I/O).
pub(crate) struct AnthropicStreamDecoder {
    semantic_limit: u64,
    disallow_tools: bool,
    semantic: u64,
    text: String,
    blocks: Vec<Value>,
    slots: BTreeMap<u64, BlockSlot>,
    tool_use_count: usize,
    completed_tool_calls: BTreeMap<u64, CompletedToolCall>,
    usage_state: AnthropicUsageAccumulator,
    stop_reason: Option<&'static str>,
    stopped: bool,
    pending_result: Option<Value>,
}

impl AnthropicStreamDecoder {
    pub(crate) fn new(semantic_limit: u64, disallow_tools: bool) -> Self {
        Self {
            semantic_limit,
            disallow_tools,
            semantic: 0,
            text: String::new(),
            blocks: Vec::new(),
            slots: BTreeMap::new(),
            tool_use_count: 0,
            completed_tool_calls: BTreeMap::new(),
            usage_state: AnthropicUsageAccumulator::default(),
            stop_reason: None,
            stopped: false,
            pending_result: None,
        }
    }

    fn close_block(&mut self, cidx: u64, slot: BlockSlot) {
        match slot {
            BlockSlot::Thinking {
                block_pos,
                signature,
            } => {
                if !signature.is_empty() {
                    let pos = match block_pos {
                        Some(p) => p,
                        None => {
                            let p = self.blocks.len();
                            self.blocks.push(json!({"type": "reasoning", "text": ""}));
                            p
                        }
                    };
                    self.blocks[pos]["signature"] = json!(signature);
                }
            }
            BlockSlot::ToolUse {
                id,
                name,
                partial_json,
                initial_input,
                saw_non_empty_json_delta,
            } => {
                let arguments = if saw_non_empty_json_delta {
                    partial_json
                } else if let Some(init) = initial_input {
                    init
                } else {
                    String::new()
                };
                self.completed_tool_calls
                    .insert(cidx, CompletedToolCall { id, name, arguments });
            }
            BlockSlot::Text { .. }
            | BlockSlot::RedactedThinking { .. }
            | BlockSlot::Ignored
            | BlockSlot::Closed => {}
        }
    }
}

impl SseStreamDecoder for AnthropicStreamDecoder {
    fn push(
        &mut self,
        event: SseEvent,
        out: &mut Vec<Value>,
    ) -> std::result::Result<(), DecoderError> {
        let trimmed = event.data.trim();
        if trimmed.is_empty() || trimmed == "[DONE]" {
            return Ok(());
        }

        let raw_map = parse_json_object_frame(&event.data)?;
        let ev = Value::Object(raw_map);
        let ev_type = ev
            .get("type")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| event.event.as_deref().map(str::trim).filter(|s| !s.is_empty()))
            .unwrap_or_default();

        if ev_type == "ping" {
            return Ok(());
        }
        if self.stopped {
            return Err(DecoderError::Invalid(invalid_stream_error(
                "unexpected-post-terminal-output",
            )));
        }
        if ev_type == "error" || detect_sse_error_frame(&ev) {
            return Err(DecoderError::StreamError(ev));
        }

        match ev_type {
            "message_start" => match ev.get("message") {
                None | Some(Value::Null) => {}
                Some(Value::Object(msg)) => {
                    if let Some(u_raw) = msg.get("usage").filter(|v| !v.is_null())
                        && self.usage_state.ingest(u_raw)?
                    {
                        let (u, _) = self.usage_state.to_normalized()?;
                        out.push(json!({"type": "usage", "usage": u, "finalFields": []}));
                    }
                }
                Some(_) => {
                    return Err(DecoderError::Invalid(invalid_stream_error(
                        "invalid-content-block",
                    )));
                }
            },
            "content_block_start" => {
                let cidx = ev
                    .get("index")
                    .and_then(safe_non_negative_u64)
                    .ok_or_else(|| {
                        DecoderError::Invalid(invalid_stream_error("invalid-content-block"))
                    })?;
                let cb = ev
                    .get("content_block")
                    .and_then(Value::as_object)
                    .ok_or_else(|| {
                        DecoderError::Invalid(invalid_stream_error("invalid-content-block"))
                    })?;
                match cb.get("type").and_then(Value::as_str) {
                    Some("text") => {
                        let init =
                            optional_str_with_reason(cb.get("text"), "invalid-content-block")?
                                .unwrap_or_default();
                        let block_pos = if !init.is_empty() {
                            self.semantic = add_semantic(self.semantic, init, self.semantic_limit)?;
                            self.text.push_str(init);
                            let pos = self.blocks.len();
                            self.blocks.push(json!({"type": "text", "text": init}));
                            out.push(json!({
                                "type": "delta",
                                "kind": "text",
                                "text": init,
                                "blockIndex": pos,
                            }));
                            Some(pos)
                        } else {
                            None
                        };
                        self.slots.insert(cidx, BlockSlot::Text { block_pos });
                    }
                    Some("thinking") => {
                        let init =
                            optional_str_with_reason(cb.get("thinking"), "invalid-content-block")?
                                .unwrap_or_default();
                        let sig =
                            optional_str_with_reason(cb.get("signature"), "invalid-content-block")?
                                .unwrap_or_default();
                        if !sig.is_empty() {
                            self.semantic = add_semantic(self.semantic, sig, self.semantic_limit)?;
                        }
                        let block_pos = if !init.is_empty() {
                            self.semantic = add_semantic(self.semantic, init, self.semantic_limit)?;
                            let pos = self.blocks.len();
                            self.blocks.push(json!({"type": "reasoning", "text": init}));
                            out.push(json!({
                                "type": "delta",
                                "kind": "reasoning",
                                "text": init,
                                "blockIndex": pos,
                            }));
                            Some(pos)
                        } else {
                            None
                        };
                        self.slots.insert(
                            cidx,
                            BlockSlot::Thinking {
                                block_pos,
                                signature: sig.to_owned(),
                            },
                        );
                    }
                    Some("redacted_thinking") => {
                        let rdata =
                            optional_str_with_reason(cb.get("data"), "invalid-content-block")?
                                .unwrap_or_default();
                        // Never emit an empty `redactedData` block (L2 attempt rejects empty string).
                        let block_pos = if !rdata.is_empty() {
                            self.semantic =
                                add_semantic(self.semantic, rdata, self.semantic_limit)?;
                            let pos = self.blocks.len();
                            self.blocks.push(json!({
                                "type": "reasoning",
                                "text": "",
                                "redactedData": rdata,
                            }));
                            Some(pos)
                        } else {
                            None
                        };
                        self.slots.insert(
                            cidx,
                            BlockSlot::RedactedThinking {
                                _block_pos: block_pos,
                            },
                        );
                    }
                    Some("tool_use") => {
                        if self.tool_use_count >= MAX_TOOL_CALLS {
                            return Err(DecoderError::Invalid(invalid_stream_error(
                                "tool-call-limit",
                            )));
                        }
                        let id = optional_str_with_reason(cb.get("id"), "invalid-tool-call")?
                            .unwrap_or_default()
                            .to_owned();
                        let name = optional_str_with_reason(cb.get("name"), "invalid-tool-call")?
                            .unwrap_or_default()
                            .to_owned();
                        let initial_input = match cb.get("input") {
                            None | Some(Value::Null) => None,
                            Some(Value::Object(m)) => {
                                if m.is_empty() {
                                    None
                                } else {
                                    let serialized = Value::Object(m.clone()).to_string();
                                    self.semantic = add_semantic(
                                        self.semantic,
                                        &serialized,
                                        self.semantic_limit,
                                    )?;
                                    Some(serialized)
                                }
                            }
                            Some(_) => {
                                return Err(DecoderError::Invalid(invalid_stream_error(
                                    "invalid-tool-call",
                                )));
                            }
                        };
                        self.tool_use_count += 1;
                        self.slots.insert(
                            cidx,
                            BlockSlot::ToolUse {
                                id,
                                name,
                                partial_json: String::new(),
                                initial_input,
                                saw_non_empty_json_delta: false,
                            },
                        );
                    }
                    Some(_) => {
                        // Unknown content block type (e.g. `server_tool_use`, `web_search_tool_result`).
                        self.slots.insert(cidx, BlockSlot::Ignored);
                    }
                    None => {
                        return Err(DecoderError::Invalid(invalid_stream_error(
                            "invalid-content-block",
                        )));
                    }
                }
            }
            "content_block_delta" => {
                let cidx = ev
                    .get("index")
                    .and_then(safe_non_negative_u64)
                    .ok_or_else(|| {
                        DecoderError::Invalid(invalid_stream_error("invalid-content-block"))
                    })?;
                match self.slots.get(&cidx) {
                    Some(BlockSlot::Ignored) => return Ok(()),
                    None | Some(BlockSlot::Closed) => {
                        return Err(DecoderError::Invalid(invalid_stream_error(
                            "invalid-content-block",
                        )));
                    }
                    Some(_) => {}
                }
                let delta = match ev.get("delta") {
                    None | Some(Value::Null) => return Ok(()),
                    Some(Value::Object(d)) => d,
                    Some(_) => {
                        return Err(DecoderError::Invalid(invalid_stream_error(
                            "invalid-content-block",
                        )));
                    }
                };
                match delta.get("type").and_then(Value::as_str) {
                    Some("text_delta") => {
                        let chunk_txt =
                            optional_str_with_reason(delta.get("text"), "invalid-content-block")?;
                        let Some(BlockSlot::Text { block_pos }) = self.slots.get_mut(&cidx) else {
                            return Err(DecoderError::Invalid(invalid_stream_error(
                                "invalid-content-block",
                            )));
                        };
                        if let Some(txt) = chunk_txt.filter(|s| !s.is_empty()) {
                            self.semantic = add_semantic(self.semantic, txt, self.semantic_limit)?;
                            self.text.push_str(txt);
                            let pos = match *block_pos {
                                Some(p) => {
                                    let prev = self.blocks[p]["text"]
                                        .as_str()
                                        .unwrap_or_default()
                                        .to_owned();
                                    self.blocks[p]["text"] = json!(format!("{prev}{txt}"));
                                    p
                                }
                                None => {
                                    let p = self.blocks.len();
                                    self.blocks.push(json!({"type": "text", "text": txt}));
                                    *block_pos = Some(p);
                                    p
                                }
                            };
                            out.push(json!({
                                "type": "delta",
                                "kind": "text",
                                "text": txt,
                                "blockIndex": pos,
                            }));
                        }
                    }
                    Some("thinking_delta") => {
                        let chunk_th = optional_str_with_reason(
                            delta.get("thinking"),
                            "invalid-content-block",
                        )?;
                        let Some(BlockSlot::Thinking { block_pos, .. }) =
                            self.slots.get_mut(&cidx)
                        else {
                            return Err(DecoderError::Invalid(invalid_stream_error(
                                "invalid-content-block",
                            )));
                        };
                        if let Some(th) = chunk_th.filter(|s| !s.is_empty()) {
                            self.semantic = add_semantic(self.semantic, th, self.semantic_limit)?;
                            let pos = match *block_pos {
                                Some(p) => {
                                    let prev = self.blocks[p]["text"]
                                        .as_str()
                                        .unwrap_or_default()
                                        .to_owned();
                                    self.blocks[p]["text"] = json!(format!("{prev}{th}"));
                                    p
                                }
                                None => {
                                    let p = self.blocks.len();
                                    self.blocks.push(json!({"type": "reasoning", "text": th}));
                                    *block_pos = Some(p);
                                    p
                                }
                            };
                            out.push(json!({
                                "type": "delta",
                                "kind": "reasoning",
                                "text": th,
                                "blockIndex": pos,
                            }));
                        }
                    }
                    Some("signature_delta") => {
                        let sig_part = optional_str_with_reason(
                            delta.get("signature"),
                            "invalid-content-block",
                        )?;
                        let Some(BlockSlot::Thinking { signature, .. }) =
                            self.slots.get_mut(&cidx)
                        else {
                            return Err(DecoderError::Invalid(invalid_stream_error(
                                "invalid-content-block",
                            )));
                        };
                        if let Some(sig) = sig_part.filter(|s| !s.is_empty()) {
                            self.semantic = add_semantic(self.semantic, sig, self.semantic_limit)?;
                            signature.push_str(sig);
                        }
                    }
                    Some("input_json_delta") => {
                        let part = optional_str_with_reason(
                            delta.get("partial_json"),
                            "invalid-tool-call",
                        )?;
                        let Some(BlockSlot::ToolUse {
                            partial_json,
                            saw_non_empty_json_delta,
                            ..
                        }) = self.slots.get_mut(&cidx)
                        else {
                            return Err(DecoderError::Invalid(invalid_stream_error(
                                "invalid-content-block",
                            )));
                        };
                        // ONLY non-empty `partial_json` switches into incremental buffer
                        // (empty `""` preserves `content_block_start.tool_use.input`).
                        if let Some(p) = part.filter(|s| !s.is_empty()) {
                            self.semantic = add_semantic(self.semantic, p, self.semantic_limit)?;
                            *saw_non_empty_json_delta = true;
                            partial_json.push_str(p);
                        }
                    }
                    _ => {
                        // Unknown delta types (e.g. `citations_delta`) are safely ignored.
                    }
                }
            }
            "content_block_stop" => {
                if let Some(cidx) = ev.get("index").and_then(safe_non_negative_u64)
                    && let Some(slot) = self.slots.get_mut(&cidx)
                    && !matches!(slot, BlockSlot::Closed)
                {
                    let prev = std::mem::replace(slot, BlockSlot::Closed);
                    self.close_block(cidx, prev);
                }
            }
            "message_delta" => {
                if let Some(u_raw) = ev.get("usage").filter(|v| !v.is_null())
                    && self.usage_state.ingest(u_raw)?
                {
                    let (u, _) = self.usage_state.to_normalized()?;
                    out.push(json!({"type": "usage", "usage": u, "finalFields": []}));
                }
                match ev.get("delta") {
                    None | Some(Value::Null) => {}
                    Some(Value::Object(delta)) => match delta.get("stop_reason") {
                        None | Some(Value::Null) => {}
                        Some(Value::String(s)) if s.is_empty() => {}
                        Some(Value::String(sr)) => {
                            self.stop_reason = Some(match sr.as_str() {
                                "end_turn" | "stop_sequence" | "pause_turn" | "stop" => "stop",
                                "tool_use" | "tool_calls" => "tools",
                                "max_tokens" | "length" => "length",
                                "model_context_window_exceeded" => {
                                    return Err(DecoderError::Invalid(model_error(
                                        "context-overflow",
                                        false,
                                    )));
                                }
                                "refusal" => {
                                    return Err(DecoderError::Invalid(
                                        model_error("model-error", false)
                                            .with_details(json!({"upstream": {"type": "refusal"}})),
                                    ));
                                }
                                _ => {
                                    return Err(DecoderError::Invalid(model_error(
                                        "unsupported-finish-reason",
                                        false,
                                    )));
                                }
                            });
                        }
                        Some(_) => {
                            return Err(DecoderError::Invalid(model_error(
                                "unsupported-finish-reason",
                                false,
                            )));
                        }
                    },
                    Some(_) => {
                        return Err(DecoderError::Invalid(invalid_stream_error("invalid-delta")));
                    }
                }
            }
            "message_stop" => {
                // Flush ALL remaining unclosed blocks in ascending `cidx` order.
                let open_keys: Vec<u64> = self.slots.keys().copied().collect();
                for cidx in open_keys {
                    if let Some(slot) = self.slots.get_mut(&cidx)
                        && !matches!(slot, BlockSlot::Closed)
                    {
                        let prev = std::mem::replace(slot, BlockSlot::Closed);
                        self.close_block(cidx, prev);
                    }
                }

                // Check `toolChoice == "none"` BEFORE `stop == "length"` clears tool calls.
                if self.disallow_tools && !self.completed_tool_calls.is_empty() {
                    return Err(DecoderError::Invalid(invalid_stream_error(
                        "disallowed-tool-call",
                    )));
                }

                let (u, final_fields) = self.usage_state.to_normalized()?;
                if !final_fields.is_empty() {
                    out.push(json!({
                        "type": "usage",
                        "usage": u.clone(),
                        "finalFields": final_fields.clone(),
                    }));
                }

                let mut stop = self.stop_reason.unwrap_or(
                    if !self.completed_tool_calls.is_empty() {
                        "tools"
                    } else {
                        "stop"
                    },
                );
                let mut tool_calls = Vec::new();
                if stop != "length" {
                    let mut seen_ids = HashSet::with_capacity(self.completed_tool_calls.len());
                    for tc in self.completed_tool_calls.values() {
                        if tc.id.is_empty() || tc.name.is_empty() {
                            return Err(DecoderError::Invalid(invalid_stream_error(
                                "incomplete-tool-call",
                            )));
                        }
                        if !seen_ids.insert(tc.id.as_str()) {
                            return Err(DecoderError::Invalid(invalid_stream_error(
                                "duplicate-tool-id",
                            )));
                        }
                        let args = if tc.arguments.trim().is_empty() {
                            "{}"
                        } else {
                            tc.arguments.as_str()
                        };
                        tool_calls.push(json!({
                            "id": tc.id,
                            "name": tc.name,
                            "arguments": args,
                        }));
                    }
                    if stop == "stop" && !tool_calls.is_empty() {
                        stop = "tools";
                    }
                    if stop == "tools" && tool_calls.is_empty() {
                        return Err(DecoderError::Invalid(invalid_stream_error(
                            "empty-tool-stop",
                        )));
                    }
                }

                let mut res_ev = json!({
                    "type": "result",
                    "text": self.text,
                    "blocks": self.blocks,
                    "stop": stop,
                    "usage": u,
                    "finalFields": final_fields,
                });
                if !tool_calls.is_empty() {
                    res_ev["toolCalls"] = Value::Array(tool_calls);
                }
                self.pending_result = Some(res_ev);
                self.stopped = true;
            }
            _ => {}
        }
        Ok(())
    }

    fn finish(&mut self, out: &mut Vec<Value>) -> std::result::Result<(), DecoderError> {
        let Some(res) = self.pending_result.take() else {
            return Err(DecoderError::IncompleteStream);
        };
        out.push(res);
        Ok(())
    }
}

// ==================== Thin Async Transport Wrapper ====================

pub(crate) async fn stream_selected_with_transport(
    request: Value,
    entry: &Value,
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
    let (semantic_limit, stream_limit) = stream_limits(Some(entry), payload);
    let decoder = AnthropicStreamDecoder::new(semantic_limit, disallow_tools);
    Ok(run_sse_stream(response, started, stream_limit, decoder))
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

    #[test]
    fn anthropic_pure_decoder_handles_unknown_blocks_unclosed_flush_caps_and_strict_guards() {
        let mut dec = AnthropicStreamDecoder::new(1024 * 1024, false);
        let mut out = Vec::new();
        let frames = [
            json!({"type": "message_start", "error": null, "message": {"usage": {"input_tokens": 50, "cache_read_input_tokens": 100}}}),
            // Unknown block at index 0 -> Ignored (and its deltas ignored!)
            json!({"type": "content_block_start", "index": 0.0, "content_block": {"type": "server_tool_use", "id": "srv_1", "name": "web_search"}}),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "input_json_delta", "partial_json": "{\"q\":\"x\"}"}}),
            json!({"type": "content_block_stop", "index": 0}),
            // Empty text block at index 1 -> cleaned up (never pollutes result.blocks)
            json!({"type": "content_block_start", "index": 1, "content_block": {"type": "text", "text": ""}}),
            json!({"type": "content_block_stop", "index": 1}),
            // Empty redacted_thinking at index 2 -> never emits empty redactedData
            json!({"type": "content_block_start", "index": 2, "content_block": {"type": "redacted_thinking", "data": ""}}),
            // Thinking block at index 3 left UNCLOSED until message_stop -> signature flushed!
            json!({"type": "content_block_start", "index": 3, "content_block": {"type": "thinking", "thinking": "deep "}}),
            json!({"type": "content_block_delta", "index": 3, "delta": {"type": "thinking_delta", "thinking": "thought"}}),
            json!({"type": "content_block_delta", "index": 3, "delta": {"type": "signature_delta", "signature": "sig_unclosed"}}),
            // Tool use at index 4 left UNCLOSED with initial input + empty partial_json "" preserving input!
            json!({"type": "content_block_start", "index": 4, "content_block": {"type": "tool_use", "id": "tu_1", "name": "read", "input": {"path": "a.rs"}}}),
            json!({"type": "content_block_delta", "index": 4, "delta": {"type": "input_json_delta", "partial_json": ""}}),
            // Tool use at index 5 closed early -> ascending index order puts tu_1 (4) before tu_2 (5)!
            json!({"type": "content_block_start", "index": 5, "content_block": {"type": "tool_use", "id": "tu_2", "name": "ping", "input": {}}}),
            json!({"type": "content_block_delta", "index": 5, "delta": {"type": "citations_delta", "x": 1}}),
            json!({"type": "content_block_stop", "index": 5}),
            json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 12, "output_tokens_details": {"thinking_tokens": 7}}}),
            json!({"type": "message_stop"}),
        ];
        for f in frames {
            dec.push(SseEvent { event: None, data: f.to_string() }, &mut out)
                .unwrap();
        }
        // Post-message_stop ping & [DONE] are skipped cleanly!
        dec.push(
            SseEvent { event: None, data: json!({"type": "ping"}).to_string() },
            &mut out,
        )
        .unwrap();
        dec.push(SseEvent { event: None, data: "[DONE]".to_owned() }, &mut out)
            .unwrap();
        assert!(out.iter().all(|e| e["type"] != "result"));
        dec.finish(&mut out).unwrap();

        let res = out.last().unwrap();
        assert_eq!(res["type"], "result");
        // Promoted from stop -> tools because toolCalls non-empty!
        assert_eq!(res["stop"], "tools");
        assert_eq!(
            res["blocks"],
            json!([{"type": "reasoning", "text": "deep thought", "signature": "sig_unclosed"}])
        );
        assert_eq!(
            res["toolCalls"],
            json!([
                {"id": "tu_1", "name": "read", "arguments": "{\"path\":\"a.rs\"}"},
                {"id": "tu_2", "name": "ping", "arguments": "{}"}
            ])
        );
        assert_eq!(
            res["usage"],
            json!({"input": 150, "output": 12, "cacheRead": 100, "reasoning": 7})
        );

        // 70 non-tool blocks + 1 tool_use succeeds (cap applies ONLY to tool_use)!
        let mut dec_many = AnthropicStreamDecoder::new(1024 * 1024, false);
        let mut out_many = Vec::new();
        for i in 0..70 {
            dec_many
                .push(
                    SseEvent {
                        event: None,
                        data: json!({"type": "content_block_start", "index": i, "content_block": {"type": "text", "text": ""}}).to_string(),
                    },
                    &mut out_many,
                )
                .unwrap();
        }
        dec_many
            .push(
                SseEvent {
                    event: None,
                    data: json!({"type": "content_block_start", "index": 70, "content_block": {"type": "tool_use", "id": "ok_1", "name": "f", "input": {}}}).to_string(),
                },
                &mut out_many,
            )
            .unwrap();
        dec_many
            .push(
                SseEvent { event: None, data: json!({"type": "message_stop"}).to_string() },
                &mut out_many,
            )
            .unwrap();
        dec_many.finish(&mut out_many).unwrap();
        assert_eq!(out_many.last().unwrap()["toolCalls"][0]["id"], "ok_1");

        // Delta on unstarted or closed slot -> invalid-content-block
        let mut dec_bad = AnthropicStreamDecoder::new(1024 * 1024, false);
        let mut out_bad = Vec::new();
        let err = dec_bad
            .push(
                SseEvent {
                    event: None,
                    data: json!({"type": "content_block_delta", "index": 9, "delta": {"type": "text_delta", "text": "x"}}).to_string(),
                },
                &mut out_bad,
            )
            .unwrap_err();
        match err {
            DecoderError::Invalid(e) => {
                assert_eq!(e.details, Some(json!({"reason": "invalid-content-block"})));
            }
            other => panic!("unexpected {other:?}"),
        }

        // stop == "length" clears unclosed toolCalls; duplicate tool_use ID rejected on non-length!
        let mut dec_len = AnthropicStreamDecoder::new(1024 * 1024, false);
        let mut out_len = Vec::new();
        for f in [
            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": "t1", "name": "f", "input": {}}}),
            json!({"type": "message_delta", "delta": {"stop_reason": "max_tokens"}}),
            json!({"type": "message_stop"}),
        ] {
            dec_len
                .push(SseEvent { event: None, data: f.to_string() }, &mut out_len)
                .unwrap();
        }
        dec_len.finish(&mut out_len).unwrap();
        assert_eq!(out_len.last().unwrap()["stop"], "length");
        assert!(out_len.last().unwrap().get("toolCalls").is_none());

        // Duplicate tool_use ID -> duplicate-tool-id
        let mut dec_dup = AnthropicStreamDecoder::new(1024 * 1024, false);
        let mut out_dup = Vec::new();
        for f in [
            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "tool_use", "id": "dup", "name": "a", "input": {}}}),
            json!({"type": "content_block_start", "index": 1, "content_block": {"type": "tool_use", "id": "dup", "name": "b", "input": {}}}),
        ] {
            dec_dup
                .push(SseEvent { event: None, data: f.to_string() }, &mut out_dup)
                .unwrap();
        }
        let err = dec_dup
            .push(
                SseEvent { event: None, data: json!({"type": "message_stop"}).to_string() },
                &mut out_dup,
            )
            .unwrap_err();
        match err {
            DecoderError::Invalid(e) => {
                assert_eq!(e.details, Some(json!({"reason": "duplicate-tool-id"})));
            }
            other => panic!("unexpected {other:?}"),
        }

        // P2-2: Empty delta strings targeted at mismatched block slot variants MUST still fail
        // with `invalid-content-block` (never silently skipped!).
        let mismatched = [
            (
                json!({"type": "tool_use", "id": "t1", "name": "f", "input": {}}),
                json!({"type": "text_delta", "text": ""}),
            ),
            (
                json!({"type": "text", "text": ""}),
                json!({"type": "thinking_delta", "thinking": ""}),
            ),
            (
                json!({"type": "text", "text": ""}),
                json!({"type": "signature_delta", "signature": ""}),
            ),
            (
                json!({"type": "text", "text": ""}),
                json!({"type": "input_json_delta", "partial_json": ""}),
            ),
        ];
        for (start_block, delta_obj) in mismatched {
            let mut d = AnthropicStreamDecoder::new(1024 * 1024, false);
            let mut o = Vec::new();
            d.push(
                SseEvent {
                    event: None,
                    data: json!({"type": "content_block_start", "index": 0, "content_block": start_block}).to_string(),
                },
                &mut o,
            )
            .unwrap();
            let err = d
                .push(
                    SseEvent {
                        event: None,
                        data: json!({"type": "content_block_delta", "index": 0, "delta": delta_obj}).to_string(),
                    },
                    &mut o,
                )
                .unwrap_err();
            match err {
                DecoderError::Invalid(e) => {
                    assert_eq!(
                        e.details,
                        Some(json!({"reason": "invalid-content-block"})),
                        "start={start_block}, delta={delta_obj}"
                    );
                }
                other => panic!("unexpected {other:?}"),
            }
        }
    }

    #[test]
    fn post_compaction_synthetic_projection_preserves_thinking_and_guards_tool_result_boundary() {
        let entry = json!({
            "id": "claude-sonnet-4-5",
            "contextWindow": 200_000,
            "maxOutputTokens": 64_000,
            "reasoningEfforts": ["low", "medium", "high"],
        });

        // 1. Compaction anchor (tool message omits `"name"`, matching `provider_tool_receipt_messages_for_model`)
        //    + signed real tool turn + trailing `task_board_notice`:
        //    - zero undeclared `tool_use`
        //    - zero `[Conversation context]` shim
        //    - Breakpoint 3 stays on `messages[1]` (second-to-last durable message)
        //    - `thinking` stays enabled!
        let compacted_with_signed_turn = json!({
            "model": "claude-sonnet-4-5",
            "reasoningEffort": "high",
            "maxOutputTokens": 16_000,
            "tools": [{"name": "ping", "description": "Ping", "parameters": {"type": "object"}}],
            "messages": [
                {"role": "system", "content": "Sys"},
                {
                    "role": "assistant",
                    "synthetic": true,
                    "content": "",
                    "blocks": [],
                    "toolCalls": [{"id": "cmp_c_1", "name": "compacted_context_anchor", "arguments": "{\"summaryId\":\"c_1\"}"}],
                },
                {
                    "role": "tool",
                    "synthetic": true,
                    "callId": "cmp_c_1",
                    "content": "{\"summary\":\"earlier facts\"}",
                },
                {
                    "role": "assistant",
                    "model": "anth/claude-sonnet-4-5",
                    "content": "",
                    "blocks": [{"type": "reasoning", "text": "plan", "signature": "sig_ok"}],
                    "toolCalls": [{"id": "tu_1", "name": "ping", "arguments": "{}"}],
                },
                {
                    "role": "tool",
                    "callId": "tu_1",
                    "content": "{\"ok\":true}",
                },
                {
                    "role": "assistant",
                    "synthetic": true,
                    "toolCalls": [{"id": "syn_tb", "name": "task_board_notice", "arguments": {"reason": "compacted"}}],
                },
                {
                    "role": "tool",
                    "synthetic": true,
                    "callId": "syn_tb",
                    "content": "<task_board>\n[in_progress] #1 Ship\n</task_board>",
                },
            ],
        });
        let b1 = wire_body(&compacted_with_signed_turn, &entry, Some("anth/claude-sonnet-4-5"));
        assert_eq!(b1["thinking"]["type"], json!("enabled"));
        let m1 = b1["messages"].as_array().unwrap();
        assert_eq!(m1.len(), 3);
        assert_eq!(m1[0]["role"], json!("user"));
        assert_eq!(m1[0]["content"][0]["text"], json!("{\"summary\":\"earlier facts\"}"));
        assert!(!b1["messages"].to_string().contains("compacted_context_anchor"));
        assert!(!b1["messages"].to_string().contains("[Conversation context]"));
        assert_eq!(m1[1]["content"][1]["cache_control"], json!({"type": "ephemeral"}));
        assert_eq!(m1[2]["content"][0]["type"], json!("tool_result"));
        assert_eq!(
            m1[2]["content"][1]["text"],
            json!("<task_board>\n[in_progress] #1 Ship\n</task_board>")
        );

        // 2. Single durable compacted anchor (zero kept assistant/tool turns -> `messages.len() == 1`):
        //    no Breakpoint 3, no `[Conversation context]`, `thinking` enabled.
        let compact_only = json!({
            "model": "claude-sonnet-4-5",
            "reasoningEffort": "high",
            "maxOutputTokens": 16_000,
            "messages": [
                {
                    "role": "assistant",
                    "synthetic": true,
                    "toolCalls": [{"id": "cmp_c_2", "name": "compacted_context_anchor", "arguments": "{}"}],
                },
                {
                    "role": "tool",
                    "synthetic": true,
                    "callId": "cmp_c_2",
                    "content": "{\"summary\":\"only summary\"}",
                },
            ],
        });
        let b2 = wire_body(&compact_only, &entry, Some("anth/claude-sonnet-4-5"));
        assert_eq!(b2["thinking"]["type"], json!("enabled"));
        assert_eq!(b2["messages"].as_array().unwrap().len(), 1);
        assert!(b2["messages"][0]["content"][0].get("cache_control").is_none());

        // 3. Unsigned real `assistant(tool_use)` + real `tool_result` + mid-history synthetic event
        //    merged onto the SAME `user` message MUST NOT reset thinking requirement!
        let unsigned_tool_then_synthetic = json!({
            "model": "claude-sonnet-4-5",
            "reasoningEffort": "high",
            "maxOutputTokens": 16_000,
            "messages": [
                {"role": "user", "content": "Run ping"},
                {
                    "role": "assistant",
                    "model": "anth/claude-opus-4-1",
                    "content": "",
                    "blocks": [{"type": "reasoning", "text": "foreign", "signature": "sig_foreign"}],
                    "toolCalls": [{"id": "tu_f", "name": "ping", "arguments": "{}"}],
                },
                {
                    "role": "tool",
                    "callId": "tu_f",
                    "content": "{\"ok\":true}",
                },
                {
                    "role": "assistant",
                    "synthetic": true,
                    "toolCalls": [{"id": "syn_in", "name": "conversation_inbox_delivery", "arguments": "{\"from\":\"parent\"}"}],
                },
                {
                    "role": "tool",
                    "synthetic": true,
                    "callId": "syn_in",
                    "content": "update",
                },
            ],
        });
        let b3 = wire_body(&unsigned_tool_then_synthetic, &entry, Some("anth/claude-sonnet-4-5"));
        assert!(
            b3.get("thinking").is_none(),
            "merged synthetic text inside a tool_result user message must not falsely enable thinking"
        );
        let m3 = b3["messages"].as_array().unwrap();
        assert_eq!(m3.len(), 3);
        assert_eq!(m3[2]["content"][0]["type"], json!("tool_result"));
        assert_eq!(
            m3[2]["content"][1]["text"],
            json!("<runtime_event name=\"conversation_inbox_delivery\">\n<arguments>{\"from\":\"parent\"}</arguments>\n<result>update</result>\n</runtime_event>")
        );

        // 4. Consecutive assistants merging (including synthetic assistant with non-empty text, or
        //    two signed assistants) never emit adjacent assistant roles or mid-message `thinking` blocks,
        //    and safely disable `thinking`.
        let merged_assts = json!({
            "model": "claude-sonnet-4-5",
            "reasoningEffort": "high",
            "maxOutputTokens": 16_000,
            "messages": [
                {"role": "user", "content": "Hi"},
                {
                    "role": "assistant",
                    "model": "anth/claude-sonnet-4-5",
                    "content": "A",
                    "blocks": [
                        {"type": "reasoning", "text": "t1", "signature": "sig_1"},
                        {"type": "text", "text": "A"},
                    ],
                },
                {
                    "role": "assistant",
                    "model": "anth/claude-sonnet-4-5",
                    "content": "B",
                    "blocks": [
                        {"type": "reasoning", "text": "t2", "signature": "sig_2"},
                        {"type": "text", "text": "B"},
                    ],
                },
                {
                    "role": "assistant",
                    "synthetic": true,
                    "content": "SynText",
                    "toolCalls": [{"id": "syn_m", "name": "conversation_consulted", "arguments": "{}"}],
                },
            ],
        });
        let b4 = wire_body(&merged_assts, &entry, Some("anth/claude-sonnet-4-5"));
        assert!(b4.get("thinking").is_none());
        let m4 = b4["messages"].as_array().unwrap();
        assert_eq!(m4.len(), 2);
        let c4 = m4[1]["content"].as_array().unwrap();
        assert_eq!(c4[0]["type"], json!("thinking"));
        assert!(c4[1..].iter().all(|b| b["type"] != "thinking"));
        assert_eq!(c4[1]["text"], json!("A"));
        assert_eq!(c4[2]["text"], json!("B"));
        assert_eq!(c4[3]["text"], json!("SynText"));
    }
}
