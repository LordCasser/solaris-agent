//! Stateless OpenAI Responses (`POST .../responses`) streaming wire adapter.
//!
//! Enforces `"store": false` (never sends `previous_response_id`), preserves `tools` +
//! `tool_choice: "none"` for `sideband` KV cache hits, losslessly round-trips both
//! `reasoning_text` (`content`) and `summary_text` (`summary` + `encrypted_content`)
//! reasoning items gated by L2 same-origin checks, projects Layer 7 and `synthetic: true`
//! tool pairs onto `user` input items without altering the persistent journal, encodes
//! multimodal `input_image` parts, and normalizes 5-field `Usage`.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{Map, Value, json};

use super::proxy::TransportClient;
use super::sse::SseEvent;
use super::transport_diagnostics::invalid_stream_error;
use super::usage::{UsageTally, normalize_responses_usage};
use super::wire::{
    DecoderError, MAX_TOOL_CALLS, SseStreamDecoder, add_semantic, detect_sse_error_frame,
    extract_error_object, merge_tool_identity, model_error, open_sse_response,
    parse_json_object_frame, run_sse_stream, safe_non_negative_u64, stream_limits,
};
use crate::{
    definitions::LAYER7_NOTICE_NAMES,
    errors::{Error, Result},
    llm::ModelStream,
};

fn build_user_or_tool_parts(content: &str, parts: Option<&Vec<Value>>) -> Vec<Value> {
    let mut out = Vec::new();
    let mut saw_text = false;
    if let Some(arr) = parts {
        for p in arr {
            match p["type"].as_str() {
                Some("text") => {
                    saw_text = true;
                    if let Some(t) = p["text"].as_str()
                        && !t.is_empty()
                    {
                        out.push(json!({"type": "input_text", "text": t}));
                    }
                }
                Some("image") => {
                    if let (Some(mime), Some(data)) = (
                        p["mediaType"].as_str().filter(|s| !s.is_empty()),
                        p["data"].as_str().filter(|s| !s.is_empty()),
                    ) {
                        out.push(json!({
                            "type": "input_image",
                            "image_url": format!("data:{mime};base64,{data}"),
                        }));
                    }
                }
                _ => {}
            }
        }
    }
    if !saw_text && !content.is_empty() {
        out.insert(0, json!({"type": "input_text", "text": content}));
    }
    if out.is_empty() {
        out.push(json!({"type": "input_text", "text": ""}));
    }
    out
}

fn push_user_parts(input_items: &mut Vec<Value>, parts: Vec<Value>) {
    if parts.is_empty() {
        return;
    }
    if let Some(last) = input_items
        .last_mut()
        .filter(|item| item["type"] == "message" && item["role"] == "user")
        && let Some(arr) = last.get_mut("content").and_then(Value::as_array_mut)
    {
        arr.extend(parts);
        return;
    }
    input_items.push(json!({
        "type": "message",
        "role": "user",
        "content": parts,
    }));
}

pub(crate) fn wire_body(payload: &Value, active_model_key: Option<&str>) -> Value {
    let mut sys_parts: Vec<&str> = Vec::new();
    let mut input_items: Vec<Value> = Vec::new();
    let mut synthetic_calls: HashMap<String, (String, String)> = HashMap::new();

    // Strip ALL trailing transient Layer 7 synthetic notice pairs (`task_board_notice`,
    // `tool_changes_notice`) in a `while` loop so they fold onto `user` input items at the tail.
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
                input_items.push(json!({
                    "type": "message",
                    "role": "user",
                    "content": build_user_or_tool_parts(content_str, parts),
                }));
            }
            "assistant" => {
                let is_synthetic = msg.get("synthetic").and_then(Value::as_bool) == Some(true);
                let tcs = msg.get("toolCalls").and_then(Value::as_array);
                let has_tool_calls = tcs.is_some_and(|calls| !calls.is_empty());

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
                let final_text = if !text_collected.is_empty() {
                    text_collected.as_str()
                } else {
                    content_str
                };

                if is_synthetic && has_tool_calls {
                    // Project synthetic runtime tool pairs onto user input items rather than
                    // emitting unreasoned assistant `function_call` items on wire.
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
                    if !final_text.is_empty() {
                        input_items.push(json!({
                            "type": "message",
                            "role": "assistant",
                            "content": [{"type": "output_text", "text": final_text}],
                        }));
                    }
                    continue;
                }

                let same_origin_model = crate::llm::is_same_origin_model(msg, active_model_key);
                if same_origin_model
                    && let Some(blocks) = msg.get("blocks").and_then(Value::as_array)
                {
                    for b in blocks {
                        if b["type"].as_str() != Some("reasoning") {
                            continue;
                        }
                        let rtext = b["text"].as_str().unwrap_or_default();
                        let enc = b
                            .get("encryptedContent")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty());
                        let rid = b
                            .get("reasoningId")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty());
                        if b.get("reasoningFormat").and_then(Value::as_str) == Some("content") {
                            if !rtext.is_empty() || enc.is_some() {
                                let rsum = b
                                    .get("reasoningSummary")
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty());
                                let mut item = Map::new();
                                item.insert("type".into(), json!("reasoning"));
                                if let (Some(r), Some(_)) = (rid, enc) {
                                    item.insert("id".into(), json!(r));
                                }
                                item.insert(
                                    "summary".into(),
                                    match rsum {
                                        Some(s) => json!([{"type": "summary_text", "text": s}]),
                                        None => json!([]),
                                    },
                                );
                                if !rtext.is_empty() {
                                    item.insert(
                                        "content".into(),
                                        json!([{"type": "reasoning_text", "text": rtext}]),
                                    );
                                }
                                if let Some(e) = enc {
                                    item.insert("encrypted_content".into(), json!(e));
                                }
                                input_items.push(Value::Object(item));
                            }
                        } else if let Some(e) = enc
                            && (!final_text.is_empty() || has_tool_calls)
                        {
                            // Stateless official OpenAI Responses (`store: false`) replays
                            // summary reasoning ONLY when `encrypted_content` is present AND a
                            // following `message` or `function_call` item exists (never orphaned).
                            let mut item = Map::new();
                            item.insert("type".into(), json!("reasoning"));
                            if let Some(r) = rid {
                                item.insert("id".into(), json!(r));
                            }
                            item.insert(
                                "summary".into(),
                                if rtext.is_empty() {
                                    json!([])
                                } else {
                                    json!([{"type": "summary_text", "text": rtext}])
                                },
                            );
                            item.insert("encrypted_content".into(), json!(e));
                            input_items.push(Value::Object(item));
                        }
                    }
                }
                if !final_text.is_empty() {
                    input_items.push(json!({
                        "type": "message",
                        "role": "assistant",
                        "content": [{"type": "output_text", "text": final_text}],
                    }));
                }
                if let Some(calls) = tcs {
                    for tc in calls {
                        input_items.push(json!({
                            "type": "function_call",
                            "call_id": tc["id"],
                            "name": tc["name"],
                            "arguments": tc["arguments"],
                        }));
                    }
                }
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
                    if tool_name == "compacted_context_anchor" {
                        push_user_parts(
                            &mut input_items,
                            build_user_or_tool_parts(content_str, parts),
                        );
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
                        let mut event_parts =
                            vec![json!({"type": "input_text", "text": event_text})];
                        if let Some(arr) = parts {
                            for p in arr {
                                if p["type"].as_str() == Some("image")
                                    && let (Some(mime), Some(data)) = (
                                        p["mediaType"].as_str().filter(|s| !s.is_empty()),
                                        p["data"].as_str().filter(|s| !s.is_empty()),
                                    )
                                {
                                    event_parts.push(json!({
                                        "type": "input_image",
                                        "image_url": format!("data:{mime};base64,{data}"),
                                    }));
                                }
                            }
                        }
                        push_user_parts(&mut input_items, event_parts);
                    }
                } else {
                    let has_img = parts.is_some_and(|arr| {
                        arr.iter()
                            .any(|p| p["type"].as_str() == Some("image") && p["data"].is_string())
                    });
                    let output_val = if has_img {
                        Value::Array(build_user_or_tool_parts(content_str, parts))
                    } else {
                        json!(content_str)
                    };
                    input_items.push(json!({
                        "type": "function_call_output",
                        "call_id": msg["callId"],
                        "output": output_val,
                    }));
                }
            }
            _ => {}
        }
    }

    // Append stripped Layer 7 notices in original order onto the tail user input item (or a new one).
    if !trailing_layer7_notices.is_empty() {
        let notice_parts: Vec<Value> = trailing_layer7_notices
            .into_iter()
            .map(|notice| json!({"type": "input_text", "text": notice}))
            .collect();
        push_user_parts(&mut input_items, notice_parts);
    }

    let mut body = Map::new();
    body.insert(
        "model".into(),
        payload.get("model").cloned().unwrap_or(Value::Null),
    );
    body.insert("stream".into(), json!(true));
    body.insert("store".into(), json!(false));
    body.insert(
        "max_output_tokens".into(),
        payload
            .get("maxOutputTokens")
            .cloned()
            .unwrap_or(Value::Null),
    );
    if !sys_parts.is_empty() {
        body.insert("instructions".into(), json!(sys_parts.join("\n\n")));
    }
    body.insert("input".into(), Value::Array(input_items));

    if let Some(tools) = payload.get("tools").and_then(Value::as_array) {
        let mapped: Vec<Value> = tools
            .iter()
            .map(|t| {
                json!({
                    "type": "function",
                    "name": t.get("name"),
                    "description": t.get("description"),
                    "parameters": t.get("parameters"),
                })
            })
            .collect();
        body.insert("tools".into(), Value::Array(mapped));
        if !tools.is_empty()
            && let Some(choice) = payload.get("toolChoice").filter(|v| !v.is_null())
        {
            body.insert("tool_choice".into(), choice.clone());
        }
    }

    if let Some(eff) = payload
        .get("reasoningEffort")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        if eff == "none" {
            body.insert("reasoning".into(), json!({"effort": "none"}));
        } else {
            body.insert(
                "reasoning".into(),
                json!({
                    "effort": eff,
                    "summary": "auto",
                }),
            );
            body.insert("include".into(), json!(["reasoning.encrypted_content"]));
        }
    }

    if let Some(fmt) = payload.get("responseFormat").and_then(Value::as_object) {
        let js = fmt.get("json_schema").and_then(Value::as_object);
        let name = js
            .and_then(|j| j.get("name"))
            .or_else(|| fmt.get("name"))
            .and_then(Value::as_str)
            .unwrap_or("structured_output");
        let schema = js
            .and_then(|j| j.get("schema"))
            .or_else(|| fmt.get("schema"))
            .cloned()
            .unwrap_or_else(|| json!({"type": "object"}));
        body.insert(
            "text".into(),
            json!({
                "format": {
                    "type": "json_schema",
                    "name": name,
                    "schema": schema,
                    "strict": true,
                }
            }),
        );
    }

    Value::Object(body)
}

// ==================== Pure Synchronous ResponsesStreamDecoder ====================

#[derive(Default)]
struct CallAccum {
    item_id: String,
    call_id: String,
    name: String,
    arguments: String,
    saw_delta: bool,
    finalized: bool,
}

#[derive(Default)]
struct ReasoningAccum {
    summary_text: String,
    content_text: String,
    captured_summary_parts: HashSet<u64>,
    saw_content_delta: bool,
    saw_content_done: bool,
    pending_summary_separator: bool,
    reasoning_id: Option<String>,
    encrypted_content: Option<String>,
    block_idx: Option<usize>,
}

fn claim_idx(idx: u64, next_out_idx: &mut u64) -> u64 {
    *next_out_idx = (*next_out_idx).max(idx.saturating_add(1));
    idx
}

fn alloc_idx(next_out_idx: &mut u64) -> u64 {
    let idx = *next_out_idx;
    *next_out_idx = idx.saturating_add(1);
    idx
}

fn resolve_output_index(
    ev: &Value,
    item_id_to_idx: &mut HashMap<String, u64>,
    next_out_idx: &mut u64,
) -> u64 {
    let item_id = ev
        .get("item_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    if let Some(idx) = ev.get("output_index").and_then(safe_non_negative_u64) {
        let out_idx = claim_idx(idx, next_out_idx);
        if let Some(iid) = item_id {
            item_id_to_idx.insert(iid.to_owned(), out_idx);
        }
        return out_idx;
    }
    if let Some(iid) = item_id {
        if let Some(&out_idx) = item_id_to_idx.get(iid) {
            return out_idx;
        }
        let out_idx = alloc_idx(next_out_idx);
        item_id_to_idx.insert(iid.to_owned(), out_idx);
        return out_idx;
    }
    claim_idx(0, next_out_idx)
}

fn reasoning_slot_collides(
    existing: &ReasoningAccum,
    item_id: Option<&str>,
    item_enc: Option<&str>,
    item_summary: &str,
    item_content: &str,
) -> bool {
    if let (Some(eid), Some(iid)) = (existing.reasoning_id.as_deref(), item_id)
        && eid != iid
    {
        return true;
    }
    if !existing.content_text.is_empty()
        && !item_content.is_empty()
        && existing.content_text != item_content
    {
        return true;
    }
    if !existing.summary_text.is_empty()
        && !item_summary.is_empty()
        && existing.summary_text != item_summary
    {
        return true;
    }
    if let (Some(eenc), Some(ienc)) = (existing.encrypted_content.as_deref(), item_enc)
        && eenc != ienc
    {
        return true;
    }
    if existing.reasoning_id.is_some() && item_id.is_none() {
        let same_content = !existing.content_text.is_empty() && existing.content_text == item_content;
        let same_summary = !existing.summary_text.is_empty() && existing.summary_text == item_summary;
        let same_enc = existing.encrypted_content.is_some()
            && existing.encrypted_content.as_deref() == item_enc;
        if !same_content && !same_summary && !same_enc {
            return true;
        }
    }
    false
}

fn resolve_item_output_index(
    ev: &Value,
    item: &Map<String, Value>,
    item_id_to_idx: &mut HashMap<String, u64>,
    next_out_idx: &mut u64,
    reconcile_anon: Option<(&BTreeMap<u64, ReasoningAccum>, &BTreeMap<u64, CallAccum>)>,
) -> u64 {
    let ev_item_id = ev
        .get("item_id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let obj_item_id = item
        .get("id")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let fallback_call_id = if item.get("type").and_then(Value::as_str) == Some("function_call") {
        item.get("call_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    } else {
        None
    };
    let effective_id = ev_item_id.or(obj_item_id).or(fallback_call_id);

    if let Some(idx) = ev.get("output_index").and_then(safe_non_negative_u64) {
        let out_idx = claim_idx(idx, next_out_idx);
        if let Some(iid) = ev_item_id {
            item_id_to_idx.insert(iid.to_owned(), out_idx);
        }
        if let Some(iid) = obj_item_id {
            item_id_to_idx.insert(iid.to_owned(), out_idx);
        }
        return out_idx;
    }
    if let Some(iid) = effective_id {
        if let Some(&out_idx) = item_id_to_idx.get(iid) {
            return out_idx;
        }
        if let Some((reasonings, calls)) = reconcile_anon {
            match item.get("type").and_then(Value::as_str) {
                Some("reasoning")
                    if reasonings.get(&0).is_some_and(|r| {
                        r.reasoning_id.is_none()
                            && !reasoning_slot_collides(
                                r,
                                obj_item_id.or(ev_item_id),
                                item.get("encrypted_content")
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty()),
                                &extract_reasoning_text(item.get("summary"), "summary_text"),
                                &extract_reasoning_text(item.get("content"), "reasoning_text"),
                            )
                    }) =>
                {
                    item_id_to_idx.insert(iid.to_owned(), 0);
                    return claim_idx(0, next_out_idx);
                }
                Some("function_call")
                    if calls.len() == 1
                        && calls.get(&0).is_some_and(|c| {
                            c.item_id.is_empty() && c.call_id.is_empty() && c.name.is_empty()
                        }) =>
                {
                    item_id_to_idx.insert(iid.to_owned(), 0);
                    return claim_idx(0, next_out_idx);
                }
                _ => {}
            }
        }
        let out_idx = alloc_idx(next_out_idx);
        item_id_to_idx.insert(iid.to_owned(), out_idx);
        return out_idx;
    }
    claim_idx(0, next_out_idx)
}

fn extract_reasoning_text(val: Option<&Value>, expected_type: &str) -> String {
    if let Some(s) = val.and_then(Value::as_str) {
        return s.to_owned();
    }
    let Some(arr) = val.and_then(Value::as_array) else {
        return String::new();
    };
    let mut out = String::new();
    for part in arr {
        if let Some(s) = part.as_str() {
            out.push_str(s);
        } else if let Some(obj) = part.as_object() {
            let type_ok = obj
                .get("type")
                .and_then(Value::as_str)
                .is_none_or(|t| t == expected_type || t == "text");
            if type_ok && let Some(t) = obj.get("text").and_then(Value::as_str) {
                out.push_str(t);
            }
        }
    }
    out
}

fn ensure_reasoning_block(acc: &mut ReasoningAccum, blocks: &mut Vec<Value>) -> usize {
    if let Some(idx) = acc.block_idx {
        idx
    } else {
        let idx = blocks.len();
        blocks.push(json!({"type": "reasoning", "text": ""}));
        acc.block_idx = Some(idx);
        idx
    }
}

fn finalize_reasoning_block(acc: &mut ReasoningAccum, blocks: &mut Vec<Value>) {
    let has_content = !acc.content_text.is_empty() || acc.saw_content_delta;
    let has_summary = !acc.summary_text.is_empty();
    let has_enc = acc
        .encrypted_content
        .as_deref()
        .is_some_and(|s| !s.is_empty());
    if !has_content && !has_summary && !has_enc {
        return;
    }
    let bidx = ensure_reasoning_block(acc, blocks);
    let mut b = Map::new();
    b.insert("type".into(), json!("reasoning"));
    if has_content {
        b.insert("text".into(), json!(acc.content_text));
        b.insert("reasoningFormat".into(), json!("content"));
        if has_summary {
            b.insert("reasoningSummary".into(), json!(acc.summary_text));
        }
    } else {
        b.insert("text".into(), json!(acc.summary_text));
    }
    if let Some(enc) = acc.encrypted_content.as_deref().filter(|s| !s.is_empty()) {
        b.insert("encryptedContent".into(), json!(enc));
    }
    if let Some(rid) = acc.reasoning_id.as_deref().filter(|s| !s.is_empty()) {
        b.insert("reasoningId".into(), json!(rid));
    }
    blocks[bidx] = Value::Object(b);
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

/// Pure synchronous OpenAI Responses SSE state machine (zero clocks, zero sinks, zero I/O).
pub(crate) struct ResponsesStreamDecoder {
    semantic_limit: u64,
    disallow_tools: bool,
    semantic: u64,
    text: String,
    blocks: Vec<Value>,
    calls: BTreeMap<u64, CallAccum>,
    item_id_to_idx: HashMap<String, u64>,
    next_out_idx: u64,
    reasonings: BTreeMap<u64, ReasoningAccum>,
    captured_content_parts: HashSet<(u64, u64)>,
    message_text_captured: HashSet<u64>,
    saw_unindexed_text_delta: bool,
    usage_tally: UsageTally,
    completed: bool,
    pending_result: Option<Value>,
}

impl ResponsesStreamDecoder {
    pub(crate) fn new(semantic_limit: u64, disallow_tools: bool) -> Self {
        Self {
            semantic_limit,
            disallow_tools,
            semantic: 0,
            text: String::new(),
            blocks: Vec::new(),
            calls: BTreeMap::new(),
            item_id_to_idx: HashMap::new(),
            next_out_idx: 0,
            reasonings: BTreeMap::new(),
            captured_content_parts: HashSet::new(),
            message_text_captured: HashSet::new(),
            saw_unindexed_text_delta: false,
            usage_tally: UsageTally::default(),
            completed: false,
            pending_result: None,
        }
    }

    fn ensure_call_slot(
        &mut self,
        out_idx: u64,
    ) -> std::result::Result<&mut CallAccum, DecoderError> {
        if !self.calls.contains_key(&out_idx) && self.calls.len() >= MAX_TOOL_CALLS {
            return Err(DecoderError::Invalid(invalid_stream_error(
                "tool-call-limit",
            )));
        }
        Ok(self.calls.entry(out_idx).or_default())
    }

    fn emit_text(
        &mut self,
        part: &str,
        out: &mut Vec<Value>,
    ) -> std::result::Result<(), DecoderError> {
        self.semantic = add_semantic(self.semantic, part, self.semantic_limit)?;
        self.text.push_str(part);
        if let Some(last) = self.blocks.last_mut().filter(|b| b["type"] == "text") {
            let cur = last["text"].as_str().unwrap_or_default().to_owned();
            last["text"] = json!(format!("{cur}{part}"));
        } else {
            self.blocks.push(json!({"type": "text", "text": part}));
        }
        let bidx = self.blocks.len() - 1;
        out.push(json!({
            "type": "delta",
            "kind": "text",
            "text": part,
            "blockIndex": bidx,
        }));
        Ok(())
    }

    fn resolve_text_event_indices(&mut self, ev: &Value) -> (u64, u64, bool) {
        let has_explicit_out = ev
            .get("output_index")
            .and_then(safe_non_negative_u64)
            .is_some()
            || ev
                .get("item_id")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty());
        let out_idx = resolve_output_index(ev, &mut self.item_id_to_idx, &mut self.next_out_idx);
        let content_idx = ev
            .get("content_index")
            .and_then(safe_non_negative_u64)
            .unwrap_or(0);
        (out_idx, content_idx, has_explicit_out)
    }

    fn mark_text_captured(&mut self, out_idx: u64, content_idx: u64, has_explicit_out: bool) {
        self.captured_content_parts.insert((out_idx, content_idx));
        self.message_text_captured.insert(out_idx);
        if !has_explicit_out {
            self.saw_unindexed_text_delta = true;
        }
    }

    fn update_call_slot(
        &mut self,
        out_idx: u64,
        item_id: Option<&str>,
        call_id: Option<&str>,
        name: Option<&str>,
        fallback_args: Option<&str>,
        mark_finalized: bool,
    ) -> std::result::Result<(), DecoderError> {
        let needs_backfill = {
            let entry_c = self.ensure_call_slot(out_idx)?;
            merge_tool_identity(&mut entry_c.item_id, item_id)?;
            merge_tool_identity(&mut entry_c.call_id, call_id)?;
            merge_tool_identity(&mut entry_c.name, name)?;
            if mark_finalized {
                entry_c.finalized = true;
            }
            !entry_c.saw_delta && entry_c.arguments.is_empty()
        };
        if needs_backfill && let Some(args) = fallback_args.filter(|s| !s.is_empty()) {
            self.semantic = add_semantic(self.semantic, args, self.semantic_limit)?;
            if let Some(entry_c) = self.calls.get_mut(&out_idx) {
                entry_c.arguments = args.to_owned();
            }
        }
        Ok(())
    }

    fn fail_from_response(&self, resp: &Value, raw: &Value) -> DecoderError {
        if extract_error_object(resp, false).is_some() {
            return DecoderError::StreamError(resp.clone());
        }
        if extract_error_object(raw, false).is_some() {
            return DecoderError::StreamError(raw.clone());
        }
        DecoderError::Invalid(
            model_error("model-error", false)
                .with_details(json!({"upstream": {"type": "response_failed"}})),
        )
    }
}

impl SseStreamDecoder for ResponsesStreamDecoder {
    fn push(
        &mut self,
        event: SseEvent,
        out: &mut Vec<Value>,
    ) -> std::result::Result<(), DecoderError> {
        let trimmed = event.data.trim();
        if trimmed.is_empty() || trimmed == "[DONE]" {
            return Ok(());
        }
        if self.completed {
            return Err(DecoderError::Invalid(invalid_stream_error(
                "unexpected-post-terminal-output",
            )));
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

        if ev_type == "response.failed" {
            let resp = ev.get("response").filter(|v| v.is_object()).unwrap_or(&ev);
            if let Some(norm) = normalize_responses_usage(resp.get("usage"))?
                && let Some(usage_ev) = self.usage_tally.fold(&norm, false)
            {
                out.push(usage_ev);
            }
            return Err(self.fail_from_response(resp, &ev));
        }

        if ev_type == "error" || detect_sse_error_frame(&ev) {
            return Err(DecoderError::StreamError(ev));
        }

        match ev_type {
            "response.output_item.added" => {
                if let Some(item) = ev.get("item").and_then(Value::as_object) {
                    let out_idx = resolve_item_output_index(
                        &ev,
                        item,
                        &mut self.item_id_to_idx,
                        &mut self.next_out_idx,
                        None,
                    );
                    if let Some(iid) = item
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        self.item_id_to_idx.insert(iid.to_owned(), out_idx);
                    }
                    match item.get("type").and_then(Value::as_str) {
                        Some("function_call") => {
                            let item_id =
                                optional_str_with_reason(item.get("id"), "invalid-tool-call")?;
                            let call_id =
                                optional_str_with_reason(item.get("call_id"), "invalid-tool-call")?;
                            let name =
                                optional_str_with_reason(item.get("name"), "invalid-tool-call")?;
                            let init_args = optional_str_with_reason(
                                item.get("arguments"),
                                "invalid-tool-call",
                            )?;
                            self.update_call_slot(out_idx, item_id, call_id, name, init_args, false)?;
                        }
                        Some("reasoning") => {
                            let acc = self.reasonings.entry(out_idx).or_default();
                            if let Some(rid) = item
                                .get("id")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                            {
                                acc.reasoning_id = Some(rid.to_owned());
                            }
                            if let Some(enc) = item
                                .get("encrypted_content")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                            {
                                acc.encrypted_content = Some(enc.to_owned());
                                ensure_reasoning_block(acc, &mut self.blocks);
                            }
                        }
                        _ => {}
                    }
                }
            }
            "response.content_part.added" => {
                if let Some(part) = ev.get("part").and_then(Value::as_object)
                    && part.get("type").and_then(Value::as_str) == Some("output_text")
                {
                    let text_part = optional_str_with_reason(part.get("text"), "invalid-delta")?;
                    if let Some(t) = text_part.filter(|s| !s.is_empty()) {
                        let (out_idx, content_idx, has_explicit_out) =
                            self.resolve_text_event_indices(&ev);
                        if !self.captured_content_parts.contains(&(out_idx, content_idx)) {
                            self.emit_text(t, out)?;
                            self.mark_text_captured(out_idx, content_idx, has_explicit_out);
                        }
                    }
                }
            }
            "response.output_text.delta" => {
                let delta = optional_str_with_reason(ev.get("delta"), "invalid-delta")?;
                if let Some(d) = delta.filter(|s| !s.is_empty()) {
                    let (out_idx, content_idx, has_explicit_out) =
                        self.resolve_text_event_indices(&ev);
                    self.emit_text(d, out)?;
                    self.mark_text_captured(out_idx, content_idx, has_explicit_out);
                }
            }
            "response.output_text.done" => {
                let done_text = optional_str_with_reason(ev.get("text"), "invalid-delta")?;
                if let Some(t) = done_text.filter(|s| !s.is_empty()) {
                    let (out_idx, content_idx, has_explicit_out) =
                        self.resolve_text_event_indices(&ev);
                    if !self.captured_content_parts.contains(&(out_idx, content_idx)) {
                        self.emit_text(t, out)?;
                        self.mark_text_captured(out_idx, content_idx, has_explicit_out);
                    }
                }
            }
            "response.content_part.done" => {
                if let Some(part) = ev.get("part").and_then(Value::as_object)
                    && part.get("type").and_then(Value::as_str) == Some("output_text")
                {
                    let done_text = optional_str_with_reason(part.get("text"), "invalid-delta")?;
                    if let Some(t) = done_text.filter(|s| !s.is_empty()) {
                        let (out_idx, content_idx, has_explicit_out) =
                            self.resolve_text_event_indices(&ev);
                        if !self.captured_content_parts.contains(&(out_idx, content_idx)) {
                            self.emit_text(t, out)?;
                            self.mark_text_captured(out_idx, content_idx, has_explicit_out);
                        }
                    }
                }
            }
            "response.reasoning_summary_part.added" => {
                let out_idx =
                    resolve_output_index(&ev, &mut self.item_id_to_idx, &mut self.next_out_idx);
                if let Some(acc) = self.reasonings.get_mut(&out_idx)
                    && !acc.summary_text.is_empty()
                {
                    acc.pending_summary_separator = true;
                }
            }
            "response.reasoning_summary_text.delta" => {
                let delta = optional_str_with_reason(ev.get("delta"), "invalid-delta")?;
                if let Some(d) = delta.filter(|s| !s.is_empty()) {
                    let out_idx =
                        resolve_output_index(&ev, &mut self.item_id_to_idx, &mut self.next_out_idx);
                    let summary_idx = ev
                        .get("summary_index")
                        .and_then(safe_non_negative_u64)
                        .unwrap_or(0);
                    let acc = self.reasonings.entry(out_idx).or_default();
                    if acc.reasoning_id.is_none()
                        && let Some(iid) = ev
                            .get("item_id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                    {
                        acc.reasoning_id = Some(iid.to_owned());
                    }
                    let chunk: Cow<'_, str> = if acc.pending_summary_separator {
                        acc.pending_summary_separator = false;
                        Cow::Owned(format!("\n\n{d}"))
                    } else {
                        Cow::Borrowed(d)
                    };
                    self.semantic = add_semantic(self.semantic, &chunk, self.semantic_limit)?;
                    acc.summary_text.push_str(&chunk);
                    acc.captured_summary_parts.insert(summary_idx);
                    let bidx = ensure_reasoning_block(acc, &mut self.blocks);
                    out.push(json!({
                        "type": "delta",
                        "kind": "reasoning",
                        "text": chunk,
                        "blockIndex": bidx,
                    }));
                }
            }
            "response.reasoning_text.delta" => {
                let delta = optional_str_with_reason(ev.get("delta"), "invalid-delta")?;
                if let Some(d) = delta.filter(|s| !s.is_empty()) {
                    self.semantic = add_semantic(self.semantic, d, self.semantic_limit)?;
                    let out_idx =
                        resolve_output_index(&ev, &mut self.item_id_to_idx, &mut self.next_out_idx);
                    let acc = self.reasonings.entry(out_idx).or_default();
                    if acc.reasoning_id.is_none()
                        && let Some(iid) = ev
                            .get("item_id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                    {
                        acc.reasoning_id = Some(iid.to_owned());
                    }
                    acc.content_text.push_str(d);
                    acc.saw_content_delta = true;
                    let bidx = ensure_reasoning_block(acc, &mut self.blocks);
                    out.push(json!({
                        "type": "delta",
                        "kind": "reasoning",
                        "text": d,
                        "blockIndex": bidx,
                    }));
                }
            }
            "response.reasoning_summary_text.done" => {
                let done_text = optional_str_with_reason(ev.get("text"), "invalid-delta")?;
                if let Some(done_text) = done_text.filter(|s| !s.is_empty()) {
                    let out_idx =
                        resolve_output_index(&ev, &mut self.item_id_to_idx, &mut self.next_out_idx);
                    let summary_idx = ev
                        .get("summary_index")
                        .and_then(safe_non_negative_u64)
                        .unwrap_or(0);
                    let acc = self.reasonings.entry(out_idx).or_default();
                    if acc.reasoning_id.is_none()
                        && let Some(iid) = ev
                            .get("item_id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                    {
                        acc.reasoning_id = Some(iid.to_owned());
                    }
                    if !acc.captured_summary_parts.contains(&summary_idx) {
                        let chunk: Cow<'_, str> = if acc.pending_summary_separator {
                            acc.pending_summary_separator = false;
                            Cow::Owned(format!("\n\n{done_text}"))
                        } else {
                            Cow::Borrowed(done_text)
                        };
                        self.semantic = add_semantic(self.semantic, &chunk, self.semantic_limit)?;
                        acc.summary_text.push_str(&chunk);
                        acc.captured_summary_parts.insert(summary_idx);
                        let bidx = ensure_reasoning_block(acc, &mut self.blocks);
                        out.push(json!({
                            "type": "delta",
                            "kind": "reasoning",
                            "text": chunk,
                            "blockIndex": bidx,
                        }));
                    }
                }
            }
            "response.reasoning_text.done" => {
                if let Some(done_text) = ev
                    .get("text")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    let out_idx =
                        resolve_output_index(&ev, &mut self.item_id_to_idx, &mut self.next_out_idx);
                    let acc = self.reasonings.entry(out_idx).or_default();
                    if acc.reasoning_id.is_none()
                        && let Some(iid) = ev
                            .get("item_id")
                            .and_then(Value::as_str)
                            .filter(|s| !s.is_empty())
                    {
                        acc.reasoning_id = Some(iid.to_owned());
                    }
                    if !acc.saw_content_delta {
                        self.semantic =
                            add_semantic(self.semantic, done_text, self.semantic_limit)?;
                        acc.content_text.push_str(done_text);
                        acc.saw_content_done = true;
                        let bidx = ensure_reasoning_block(acc, &mut self.blocks);
                        out.push(json!({
                            "type": "delta",
                            "kind": "reasoning",
                            "text": done_text,
                            "blockIndex": bidx,
                        }));
                    }
                }
            }
            "response.function_call_arguments.delta" => {
                let delta = optional_str_with_reason(ev.get("delta"), "invalid-tool-call")?;
                let ev_item_id = optional_str_with_reason(ev.get("item_id"), "invalid-tool-call")?;
                // ONLY non-empty delta switches into incremental buffer (empty "" preserves initial arguments).
                if let Some(d) = delta.filter(|s| !s.is_empty()) {
                    self.semantic = add_semantic(self.semantic, d, self.semantic_limit)?;
                    let out_idx =
                        resolve_output_index(&ev, &mut self.item_id_to_idx, &mut self.next_out_idx);
                    let entry_c = self.ensure_call_slot(out_idx)?;
                    merge_tool_identity(&mut entry_c.item_id, ev_item_id)?;
                    if !entry_c.saw_delta {
                        entry_c.saw_delta = true;
                        entry_c.arguments.clear();
                    }
                    entry_c.arguments.push_str(d);
                } else if let Some(iid) = ev_item_id.filter(|s| !s.is_empty())
                    && let Some(oidx) = ev.get("output_index").and_then(safe_non_negative_u64)
                    && let Some(entry_c) = self.calls.get_mut(&oidx)
                {
                    merge_tool_identity(&mut entry_c.item_id, Some(iid))?;
                }
            }
            "response.function_call_arguments.done" => {
                let done_args =
                    optional_str_with_reason(ev.get("arguments"), "invalid-tool-call")?;
                let done_name = optional_str_with_reason(ev.get("name"), "invalid-tool-call")?;
                let ev_item_id = optional_str_with_reason(ev.get("item_id"), "invalid-tool-call")?;
                let out_idx =
                    resolve_output_index(&ev, &mut self.item_id_to_idx, &mut self.next_out_idx);
                self.update_call_slot(out_idx, ev_item_id, None, done_name, done_args, false)?;
            }
            "response.output_item.done" => {
                if let Some(item) = ev.get("item").and_then(Value::as_object) {
                    let out_idx = resolve_item_output_index(
                        &ev,
                        item,
                        &mut self.item_id_to_idx,
                        &mut self.next_out_idx,
                        Some((&self.reasonings, &self.calls)),
                    );
                    if let Some(iid) = item
                        .get("id")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        self.item_id_to_idx.insert(iid.to_owned(), out_idx);
                    }
                    match item.get("type").and_then(Value::as_str) {
                        Some("function_call") => {
                            let item_id =
                                optional_str_with_reason(item.get("id"), "invalid-tool-call")?;
                            let call_id =
                                optional_str_with_reason(item.get("call_id"), "invalid-tool-call")?;
                            let name =
                                optional_str_with_reason(item.get("name"), "invalid-tool-call")?;
                            let args = optional_str_with_reason(
                                item.get("arguments"),
                                "invalid-tool-call",
                            )?;
                            self.update_call_slot(out_idx, item_id, call_id, name, args, true)?;
                        }
                        Some("reasoning") => {
                            let acc = self.reasonings.entry(out_idx).or_default();
                            if let Some(rid) = item
                                .get("id")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                            {
                                acc.reasoning_id = Some(rid.to_owned());
                            }
                            if let Some(enc) = item
                                .get("encrypted_content")
                                .and_then(Value::as_str)
                                .filter(|s| !s.is_empty())
                            {
                                acc.encrypted_content = Some(enc.to_owned());
                            }
                            if acc.captured_summary_parts.is_empty() {
                                let s_txt =
                                    extract_reasoning_text(item.get("summary"), "summary_text");
                                if !s_txt.is_empty() {
                                    self.semantic =
                                        add_semantic(self.semantic, &s_txt, self.semantic_limit)?;
                                    acc.summary_text = s_txt.clone();
                                    acc.captured_summary_parts.insert(0);
                                    let bidx = ensure_reasoning_block(acc, &mut self.blocks);
                                    out.push(json!({
                                        "type": "delta",
                                        "kind": "reasoning",
                                        "text": s_txt,
                                        "blockIndex": bidx,
                                    }));
                                }
                            }
                            if !acc.saw_content_delta && !acc.saw_content_done {
                                let c_txt =
                                    extract_reasoning_text(item.get("content"), "reasoning_text");
                                if !c_txt.is_empty() {
                                    self.semantic =
                                        add_semantic(self.semantic, &c_txt, self.semantic_limit)?;
                                    acc.content_text = c_txt.clone();
                                    acc.saw_content_done = true;
                                    let bidx = ensure_reasoning_block(acc, &mut self.blocks);
                                    out.push(json!({
                                        "type": "delta",
                                        "kind": "reasoning",
                                        "text": c_txt,
                                        "blockIndex": bidx,
                                    }));
                                }
                            }
                            finalize_reasoning_block(acc, &mut self.blocks);
                        }
                        Some("message") => {
                            if !self.message_text_captured.contains(&out_idx)
                                && !self.saw_unindexed_text_delta
                                && let Some(carr) = item.get("content").and_then(Value::as_array)
                            {
                                let mut emitted = false;
                                for (part_idx, c) in carr.iter().enumerate() {
                                    if c["type"].as_str() == Some("output_text")
                                        && let Some(t) = c["text"].as_str()
                                        && !t.is_empty()
                                    {
                                        self.emit_text(t, out)?;
                                        self.captured_content_parts
                                            .insert((out_idx, part_idx as u64));
                                        emitted = true;
                                    }
                                }
                                if emitted {
                                    self.message_text_captured.insert(out_idx);
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
            "response.completed" | "response.incomplete" => {
                let resp = ev.get("response").filter(|v| v.is_object()).unwrap_or(&ev);
                let status = resp
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("completed");

                // 1. Extract optional usage FIRST (preserving usage even when status == "failed").
                if let Some(norm) = normalize_responses_usage(resp.get("usage"))?
                    && let Some(usage_ev) = self.usage_tally.fold(&norm, status != "failed")
                {
                    out.push(usage_ev);
                }

                // 2. Check `status == "failed"` BEFORE `response.output` fallback extraction.
                if status == "failed" {
                    return Err(self.fail_from_response(resp, &ev));
                }

                // 3. Reconcile `response.output` fallback items.
                if let Some(out_arr) = resp.get("output").and_then(Value::as_array) {
                    let streamed_message_slots = self.message_text_captured.clone();
                    let had_streamed_message_text = !streamed_message_slots.is_empty();
                    let mut matched_tool_slots: HashSet<u64> = HashSet::new();
                    for (i, item) in out_arr.iter().enumerate() {
                        match item["type"].as_str() {
                            Some("reasoning") => {
                                let item_id = item
                                    .get("id")
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty());
                                let item_enc = item
                                    .get("encrypted_content")
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty());
                                let s_txt =
                                    extract_reasoning_text(item.get("summary"), "summary_text");
                                let c_txt =
                                    extract_reasoning_text(item.get("content"), "reasoning_text");

                                let out_idx = if let Some(idx) = item_id
                                    .and_then(|id| self.item_id_to_idx.get(id).copied())
                                {
                                    idx
                                } else {
                                    let cand = i as u64;
                                    let collides = self.calls.contains_key(&cand)
                                        || self.message_text_captured.contains(&cand)
                                        || self.reasonings.get(&cand).is_some_and(|existing| {
                                            reasoning_slot_collides(
                                                existing, item_id, item_enc, &s_txt, &c_txt,
                                            )
                                        });
                                    if collides {
                                        alloc_idx(&mut self.next_out_idx)
                                    } else {
                                        claim_idx(cand, &mut self.next_out_idx)
                                    }
                                };
                                if let Some(iid) = item_id {
                                    self.item_id_to_idx.insert(iid.to_owned(), out_idx);
                                }
                                let acc = self.reasonings.entry(out_idx).or_default();
                                if acc.reasoning_id.is_none()
                                    && let Some(rid) = item_id
                                {
                                    acc.reasoning_id = Some(rid.to_owned());
                                }
                                if acc.encrypted_content.is_none()
                                    && let Some(enc) = item_enc
                                {
                                    acc.encrypted_content = Some(enc.to_owned());
                                    ensure_reasoning_block(acc, &mut self.blocks);
                                }
                                if acc.captured_summary_parts.is_empty() && !s_txt.is_empty() {
                                    self.semantic =
                                        add_semantic(self.semantic, &s_txt, self.semantic_limit)?;
                                    acc.summary_text = s_txt.clone();
                                    acc.captured_summary_parts.insert(0);
                                    let bidx = ensure_reasoning_block(acc, &mut self.blocks);
                                    out.push(json!({
                                        "type": "delta",
                                        "kind": "reasoning",
                                        "text": s_txt,
                                        "blockIndex": bidx,
                                    }));
                                }
                                if !acc.saw_content_delta
                                    && !acc.saw_content_done
                                    && !c_txt.is_empty()
                                {
                                    self.semantic =
                                        add_semantic(self.semantic, &c_txt, self.semantic_limit)?;
                                    acc.content_text = c_txt.clone();
                                    acc.saw_content_done = true;
                                    let bidx = ensure_reasoning_block(acc, &mut self.blocks);
                                    out.push(json!({
                                        "type": "delta",
                                        "kind": "reasoning",
                                        "text": c_txt,
                                        "blockIndex": bidx,
                                    }));
                                }
                            }
                            Some("message") => {
                                let by_id = item
                                    .get("id")
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty())
                                    .and_then(|id| self.item_id_to_idx.get(id).copied());
                                let cand = i as u64;
                                let collides_other = self.reasonings.contains_key(&cand)
                                    || self.calls.contains_key(&cand);
                                let should_extract = if self.saw_unindexed_text_delta {
                                    false
                                } else if let Some(oidx) = by_id {
                                    !streamed_message_slots.contains(&oidx)
                                } else if collides_other {
                                    // Sparse/re-indexed `response.output` where `i` collides with
                                    // a streamed reasoning/tool slot: fall back only if no message
                                    // text was streamed prior to `response.output`.
                                    !had_streamed_message_text
                                } else {
                                    !streamed_message_slots.contains(&cand)
                                };
                                if should_extract
                                    && let Some(carr) =
                                        item.get("content").and_then(Value::as_array)
                                {
                                    let msg_slot = by_id.unwrap_or_else(|| {
                                        if collides_other
                                            || self.message_text_captured.contains(&cand)
                                        {
                                            alloc_idx(&mut self.next_out_idx)
                                        } else {
                                            claim_idx(cand, &mut self.next_out_idx)
                                        }
                                    });
                                    let mut emitted = false;
                                    for (part_idx, c) in carr.iter().enumerate() {
                                        if c["type"].as_str() == Some("output_text")
                                            && let Some(t) = c["text"].as_str()
                                            && !t.is_empty()
                                        {
                                            self.emit_text(t, out)?;
                                            self.captured_content_parts
                                                .insert((msg_slot, part_idx as u64));
                                            emitted = true;
                                        }
                                    }
                                    if emitted {
                                        self.message_text_captured.insert(msg_slot);
                                    }
                                }
                            }
                            Some("function_call") => {
                                let item_id =
                                    optional_str_with_reason(item.get("id"), "invalid-tool-call")?;
                                let call_id = optional_str_with_reason(
                                    item.get("call_id"),
                                    "invalid-tool-call",
                                )?;
                                let name = optional_str_with_reason(
                                    item.get("name"),
                                    "invalid-tool-call",
                                )?;
                                let args = optional_str_with_reason(
                                    item.get("arguments"),
                                    "invalid-tool-call",
                                )?;

                                let non_empty_item_id = item_id.filter(|s| !s.is_empty());
                                let non_empty_call_id = call_id.filter(|s| !s.is_empty());
                                // Never match or collapse two `function_call` items within the same
                                // `response.output` array (or repeat a streamed slot twice): each
                                // duplicate gets its own slot and fails finalize with `duplicate-tool-id`.
                                let out_idx = non_empty_item_id
                                    .and_then(|id| {
                                        self.item_id_to_idx
                                            .get(id)
                                            .copied()
                                            .filter(|idx| !matched_tool_slots.contains(idx))
                                    })
                                    .or_else(|| {
                                        non_empty_call_id.and_then(|cid| {
                                            self.calls.iter().find_map(|(&idx, c)| {
                                                (!matched_tool_slots.contains(&idx)
                                                    && c.call_id == cid)
                                                    .then_some(idx)
                                            })
                                        })
                                    })
                                    .or_else(|| {
                                        if !matched_tool_slots.contains(&0)
                                            && self.calls.len() == 1
                                            && self.calls.get(&0).is_some_and(|c| {
                                                c.item_id.is_empty()
                                                    && c.call_id.is_empty()
                                                    && c.name.is_empty()
                                            })
                                        {
                                            Some(0)
                                        } else {
                                            None
                                        }
                                    })
                                    .unwrap_or_else(|| {
                                        let cand = i as u64;
                                        if self.calls.contains_key(&cand)
                                            || self.reasonings.contains_key(&cand)
                                            || self.message_text_captured.contains(&cand)
                                        {
                                            alloc_idx(&mut self.next_out_idx)
                                        } else {
                                            claim_idx(cand, &mut self.next_out_idx)
                                        }
                                    });
                                matched_tool_slots.insert(out_idx);
                                if let Some(iid) = non_empty_item_id {
                                    self.item_id_to_idx.entry(iid.to_owned()).or_insert(out_idx);
                                }
                                self.update_call_slot(out_idx, item_id, call_id, name, args, true)?;
                            }
                            _ => {}
                        }
                    }
                }

                for acc in self.reasonings.values_mut() {
                    finalize_reasoning_block(acc, &mut self.blocks);
                }

                let stop = if ev_type == "response.incomplete" || status == "incomplete" {
                    let reason_val = resp
                        .get("incomplete_details")
                        .and_then(Value::as_object)
                        .and_then(|d| d.get("reason"));
                    match reason_val {
                        None | Some(Value::Null) => "length",
                        Some(Value::String(s)) if s.is_empty() || s == "max_output_tokens" => {
                            "length"
                        }
                        _ => {
                            return Err(DecoderError::Invalid(model_error(
                                "unsupported-finish-reason",
                                false,
                            )));
                        }
                    }
                } else if !self.calls.is_empty() {
                    "tools"
                } else {
                    "stop"
                };

                // Reject disallowed tool calls BEFORE `stop == "length"` clears truncated calls.
                if self.disallow_tools && !self.calls.is_empty() {
                    return Err(DecoderError::Invalid(invalid_stream_error(
                        "disallowed-tool-call",
                    )));
                }

                let mut tool_calls = Vec::with_capacity(self.calls.len());
                if stop != "length" {
                    let mut seen_call_ids = HashSet::with_capacity(self.calls.len());
                    for c in self.calls.values() {
                        let final_id = if !c.call_id.is_empty() {
                            c.call_id.as_str()
                        } else {
                            c.item_id.as_str()
                        };
                        if final_id.is_empty() || c.name.is_empty() {
                            return Err(DecoderError::Invalid(invalid_stream_error(
                                "incomplete-tool-call",
                            )));
                        }
                        if !seen_call_ids.insert(final_id) {
                            return Err(DecoderError::Invalid(invalid_stream_error(
                                "duplicate-tool-id",
                            )));
                        }
                        let args = if c.arguments.trim().is_empty() {
                            "{}"
                        } else {
                            c.arguments.as_str()
                        };
                        tool_calls.push(json!({
                            "id": final_id,
                            "name": c.name,
                            "arguments": args,
                        }));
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
                    "usage": self.usage_tally.usage_value(),
                    "finalFields": self.usage_tally.final_fields_value(),
                });
                if !tool_calls.is_empty() {
                    res_ev["toolCalls"] = Value::Array(tool_calls);
                }
                self.pending_result = Some(res_ev);
                self.completed = true;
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
    let body = wire_body(payload, active_key.as_deref());
    let (response, started) =
        open_sse_response(provider, "responses", &[], secret, body, transport).await?;
    let (semantic_limit, stream_limit) = stream_limits(Some(entry), payload);
    let decoder = ResponsesStreamDecoder::new(semantic_limit, disallow_tools);
    Ok(run_sse_stream(response, started, stream_limit, decoder))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::context::messages::fold_tool_history_to_text;

    #[test]
    fn d2_reasoning_effort_none_vs_enabled_and_include() {
        let base_msgs = json!([{"role": "user", "content": "hi"}]);

        let none_body = wire_body(
            &json!({
                "model": "gpt-5",
                "maxOutputTokens": 1024,
                "reasoningEffort": "none",
                "messages": base_msgs,
            }),
            Some("oai/gpt-5"),
        );
        assert_eq!(none_body["reasoning"], json!({"effort": "none"}));
        assert!(none_body["reasoning"].get("summary").is_none());
        assert!(none_body.get("include").is_none());

        let high_body = wire_body(
            &json!({
                "model": "gpt-5",
                "maxOutputTokens": 1024,
                "reasoningEffort": "high",
                "messages": base_msgs,
            }),
            Some("oai/gpt-5"),
        );
        assert_eq!(
            high_body["reasoning"],
            json!({"effort": "high", "summary": "auto"})
        );
        assert_eq!(
            high_body["include"],
            json!(["reasoning.encrypted_content"])
        );

        let omitted_body = wire_body(
            &json!({
                "model": "gpt-5",
                "maxOutputTokens": 1024,
                "messages": base_msgs,
            }),
            Some("oai/gpt-5"),
        );
        assert!(omitted_body.get("reasoning").is_none());
        assert!(omitted_body.get("include").is_none());
    }

    #[test]
    fn reasoning_replay_content_vs_summary_and_d3_same_origin_and_d7_no_empty_assistant() {
        let payload = json!({
            "model": "deepseek-reasoner",
            "maxOutputTokens": 2048,
            "messages": [
                {"role": "user", "content": "start"},
                // Same-origin DeepSeek content-format reasoning WITHOUT encrypted_content (id MUST be omitted!)
                {
                    "role": "assistant",
                    "model": "ds/deepseek-reasoner",
                    "content": "",
                    "blocks": [{
                        "type": "reasoning",
                        "text": "Step 1 thought",
                        "reasoningFormat": "content",
                        "reasoningId": "rs_ds_1",
                    }],
                    "toolCalls": [{"id": "c1", "name": "ping", "arguments": "{}"}],
                },
                {"role": "tool", "callId": "c1", "content": "pong"},
                // Same-origin hybrid content-format WITH encrypted_content + summary + id
                {
                    "role": "assistant",
                    "model": "ds/deepseek-reasoner",
                    "content": "",
                    "blocks": [{
                        "type": "reasoning",
                        "text": "Detailed chain",
                        "reasoningFormat": "content",
                        "reasoningSummary": "Short summary",
                        "encryptedContent": "ENC_HYB",
                        "reasoningId": "rs_hyb_1",
                    }],
                },
                // Foreign-origin reasoning MUST be stripped at L2 even if payload was not L4-filtered!
                {
                    "role": "assistant",
                    "model": "other/model",
                    "content": "foreign answer",
                    "blocks": [
                        {
                            "type": "reasoning",
                            "text": "Foreign chain",
                            "reasoningFormat": "content",
                            "encryptedContent": "ENC_FOREIGN",
                            "reasoningId": "rs_for",
                        },
                        {"type": "text", "text": "foreign answer"},
                    ],
                },
                // Missing-origin reasoning MUST be stripped at L2!
                {
                    "role": "assistant",
                    "content": "",
                    "blocks": [{
                        "type": "reasoning",
                        "text": "Missing origin",
                        "reasoningFormat": "content",
                    }],
                },
            ],
        });

        let body = wire_body(&payload, Some("ds/deepseek-reasoner"));
        let items = body["input"].as_array().unwrap();

        // Item 1: DeepSeek content reasoning without encrypted_content -> NO id, NO encrypted_content!
        assert_eq!(
            items[1],
            json!({
                "type": "reasoning",
                "summary": [],
                "content": [{"type": "reasoning_text", "text": "Step 1 thought"}],
            })
        );
        // Item 2: function_call, Item 3: function_call_output
        assert_eq!(items[2]["type"], json!("function_call"));
        assert_eq!(items[3]["type"], json!("function_call_output"));
        // Item 4: Hybrid content reasoning WITH encrypted_content -> includes id, summary, content, encrypted_content
        assert_eq!(
            items[4],
            json!({
                "type": "reasoning",
                "id": "rs_hyb_1",
                "summary": [{"type": "summary_text", "text": "Short summary"}],
                "content": [{"type": "reasoning_text", "text": "Detailed chain"}],
                "encrypted_content": "ENC_HYB",
            })
        );
        // D7: no empty assistant `output_text: ""` emitted after item 4 or for missing-origin empty assistant!
        // Item 5: only the foreign assistant's text (its reasoning was stripped at L2)
        assert_eq!(
            items[5],
            json!({
                "type": "message",
                "role": "assistant",
                "content": [{"type": "output_text", "text": "foreign answer"}],
            })
        );
        assert_eq!(items.len(), 6);

        // Official OpenAI summary format (omitted or "summary"): replays ONLY with encryptedContent and NEVER emits "content".
        let oai_payload = json!({
            "model": "gpt-5",
            "maxOutputTokens": 2048,
            "messages": [
                {"role": "user", "content": "hi"},
                {
                    "role": "assistant",
                    "model": "oai/gpt-5",
                    "content": "ok",
                    "blocks": [
                        {"type": "reasoning", "text": "unencrypted summary only"},
                        {
                            "type": "reasoning",
                            "text": "encrypted summary",
                            "encryptedContent": "ENC_OAI",
                            "reasoningId": "rs_oai_1",
                        },
                        {"type": "text", "text": "ok"},
                    ],
                },
            ],
        });
        let oai_body = wire_body(&oai_payload, Some("oai/gpt-5"));
        let oai_items = oai_body["input"].as_array().unwrap();
        assert_eq!(oai_items.len(), 3);
        assert_eq!(
            oai_items[1],
            json!({
                "type": "reasoning",
                "id": "rs_oai_1",
                "summary": [{"type": "summary_text", "text": "encrypted summary"}],
                "encrypted_content": "ENC_OAI",
            })
        );
        assert!(oai_items[1].get("content").is_none());
    }

    #[test]
    fn layer7_and_synthetic_tool_pair_wire_projection_including_multimodal() {
        // 1. Layer 7 notices merging into preceding `user` message + non-Layer-7 synthetic pairs
        let payload = json!({
            "model": "deepseek-reasoner",
            "maxOutputTokens": 2048,
            "messages": [
                {"role": "system", "content": "Sys"},
                // Compaction anchor synthetic pair
                {
                    "role": "assistant",
                    "synthetic": true,
                    "content": "",
                    "blocks": [],
                    "toolCalls": [{"id": "cmp_1", "name": "compacted_context_anchor", "arguments": "{\"summaryId\":\"s1\"}"}],
                },
                {
                    "role": "tool",
                    "synthetic": true,
                    "callId": "cmp_1",
                    "content": "{\"summary\":\"earlier facts\"}",
                },
                {"role": "user", "content": "User prompt"},
                // Synthetic inbox delivery with non-empty arguments
                {
                    "role": "assistant",
                    "synthetic": true,
                    "content": "",
                    "blocks": [],
                    "toolCalls": [{"id": "syn_in", "name": "conversation_inbox_delivery", "arguments": "{\"source\":\"ci\"}"}],
                },
                {
                    "role": "tool",
                    "synthetic": true,
                    "callId": "syn_in",
                    "content": "{\"status\":\"green\"}",
                },
                // Synthetic multimodal tool_scheduling_results with empty "{}" args + image part
                {
                    "role": "assistant",
                    "synthetic": true,
                    "content": "",
                    "blocks": [],
                    "toolCalls": [{"id": "sched_1", "name": "tool_scheduling_results", "arguments": "{}"}],
                },
                {
                    "role": "tool",
                    "synthetic": true,
                    "callId": "sched_1",
                    "content": "{\"settled\":[{\"name\":\"snap\"}]}",
                    "parts": [
                        {"type": "text", "text": "{\"settled\":[{\"name\":\"snap\"}]}"},
                        {"type": "image", "mediaType": "image/png", "data": "iVBORw0KGgo="},
                    ],
                },
                // Two trailing Layer 7 notices in order
                {
                    "role": "assistant",
                    "synthetic": true,
                    "content": "",
                    "blocks": [],
                    "toolCalls": [{"id": "syn_tb", "name": "task_board_notice", "arguments": "{\"rev\":1}"}],
                },
                {
                    "role": "tool",
                    "synthetic": true,
                    "callId": "syn_tb",
                    "content": "<task_board>\n[pending] #1 Ship\n</task_board>",
                },
                {
                    "role": "assistant",
                    "synthetic": true,
                    "content": "",
                    "blocks": [],
                    "toolCalls": [{"id": "syn_tc", "name": "tool_changes_notice", "arguments": "{}"}],
                },
                {
                    "role": "tool",
                    "synthetic": true,
                    "callId": "syn_tc",
                    "content": "<tool_changes>\nAdded groups: mcp:gh [mcp]\n</tool_changes>",
                },
            ],
        });
        let body = wire_body(&payload, Some("ds/deepseek-reasoner"));
        let items = body["input"].as_array().unwrap();
        let serialized = body["input"].to_string();
        assert!(!serialized.contains("\"function_call\""));
        assert!(!serialized.contains("\"function_call_output\""));
        // Item 0: compacted_context_anchor as raw input_text
        assert_eq!(
            items[0],
            json!({
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "{\"summary\":\"earlier facts\"}"}],
            })
        );
        // Item 1: User prompt + merged inbox event + merged multimodal scheduling event + merged Layer 7 notices
        let u1 = items[1]["content"].as_array().unwrap();
        assert_eq!(u1.len(), 6);
        assert_eq!(u1[0], json!({"type": "input_text", "text": "User prompt"}));
        assert_eq!(
            u1[1],
            json!({
                "type": "input_text",
                "text": "<runtime_event name=\"conversation_inbox_delivery\">\n<arguments>{\"source\":\"ci\"}</arguments>\n<result>{\"status\":\"green\"}</result>\n</runtime_event>",
            })
        );
        assert_eq!(
            u1[2],
            json!({
                "type": "input_text",
                "text": "<runtime_event name=\"tool_scheduling_results\">{\"settled\":[{\"name\":\"snap\"}]}</runtime_event>",
            })
        );
        assert_eq!(
            u1[3],
            json!({
                "type": "input_image",
                "image_url": "data:image/png;base64,iVBORw0KGgo=",
            })
        );
        assert_eq!(
            u1[4],
            json!({"type": "input_text", "text": "<task_board>\n[pending] #1 Ship\n</task_board>"})
        );
        assert_eq!(
            u1[5],
            json!({"type": "input_text", "text": "<tool_changes>\nAdded groups: mcp:gh [mcp]\n</tool_changes>"})
        );

        // 2. Layer 7 notice after a real function_call_output creates a new `user` message
        let after_tool = json!({
            "model": "deepseek-reasoner",
            "maxOutputTokens": 2048,
            "messages": [
                {"role": "user", "content": "Run tool"},
                {
                    "role": "assistant",
                    "model": "ds/deepseek-reasoner",
                    "content": "",
                    "blocks": [{"type": "reasoning", "text": "think", "reasoningFormat": "content"}],
                    "toolCalls": [{"id": "c_real", "name": "ping", "arguments": "{}"}],
                },
                {"role": "tool", "callId": "c_real", "content": "ok"},
                {
                    "role": "assistant",
                    "synthetic": true,
                    "content": "",
                    "blocks": [],
                    "toolCalls": [{"id": "syn_tb", "name": "task_board_notice", "arguments": "{}"}],
                },
                {
                    "role": "tool",
                    "synthetic": true,
                    "callId": "syn_tb",
                    "content": "<task_board>\n#1\n</task_board>",
                },
            ],
        });
        let body2 = wire_body(&after_tool, Some("ds/deepseek-reasoner"));
        let items2 = body2["input"].as_array().unwrap();
        assert_eq!(items2.len(), 5);
        assert_eq!(items2[1]["type"], json!("reasoning"));
        assert_eq!(items2[2]["type"], json!("function_call"));
        assert_eq!(items2[3]["type"], json!("function_call_output"));
        assert_eq!(
            items2[4],
            json!({
                "type": "message",
                "role": "user",
                "content": [{"type": "input_text", "text": "<task_board>\n#1\n</task_board>"}],
            })
        );
    }

    #[test]
    fn d8_fold_tool_history_strips_reasoning_blocks_so_no_orphaned_reasoning_replayed() {
        let raw_msgs = vec![
            json!({"role": "system", "content": "Sys"}),
            json!({"role": "user", "content": "Run ping"}),
            json!({
                "role": "assistant",
                "model": "ds/deepseek-reasoner",
                "content": "Calling ping",
                "blocks": [
                    {
                        "type": "reasoning",
                        "text": "Tool-step thought",
                        "reasoningFormat": "content",
                        "encryptedContent": "ENC_1",
                    },
                    {"type": "text", "text": "Calling ping"},
                ],
                "toolCalls": [{"id": "c1", "name": "ping", "arguments": "{\"x\":1}"}],
            }),
            json!({"role": "tool", "callId": "c1", "content": "{\"ok\":true}"}),
            json!({"role": "user", "content": "Summarize"}),
        ];
        let folded = fold_tool_history_to_text(raw_msgs);
        let body = wire_body(
            &json!({
                "model": "deepseek-reasoner",
                "maxOutputTokens": 1024,
                "messages": folded,
            }),
            Some("ds/deepseek-reasoner"),
        );
        let items = body["input"].as_array().unwrap();
        assert!(
            !items.iter().any(|item| item["type"] == "reasoning"),
            "D8: folded assistant tool-call message MUST NOT replay orphaned reasoning items"
        );
        let serialized = body["input"].to_string();
        assert!(!serialized.contains("\"function_call\""));
        assert!(!serialized.contains("\"function_call_output\""));
        assert!(serialized.contains("[tool_call name=ping"));
    }

    #[test]
    fn p2_3_extract_reasoning_text_accepts_bare_string_and_array_variants() {
        assert_eq!(
            extract_reasoning_text(Some(&json!("bare summary")), "summary_text"),
            "bare summary"
        );
        assert_eq!(
            extract_reasoning_text(Some(&json!("bare content")), "reasoning_text"),
            "bare content"
        );
        assert_eq!(
            extract_reasoning_text(
                Some(&json!([
                    {"type": "reasoning_text", "text": "a"},
                    {"type": "summary_text", "text": "ignored"},
                    {"text": "b"},
                    "c",
                ])),
                "reasoning_text",
            ),
            "abc"
        );
        assert_eq!(extract_reasoning_text(None, "reasoning_text"), "");
    }

    #[test]
    fn responses_pure_decoder_handles_dedup_deferred_separator_ids_args_and_strict_guards() {
        let mut dec = ResponsesStreamDecoder::new(1024 * 1024, false);
        let mut out = Vec::new();
        let frames = [
            // error: null & delta: null ignored
            json!({"type": "response.output_text.delta", "error": null, "delta": null}),
            // Reasoning summary with deferred `\n\n` separator AND trailing empty part (no dangling `\n\n`!)
            json!({"type": "response.output_item.added", "output_index": 0.0, "item": {"type": "reasoning", "id": "rs_1"}}),
            json!({"type": "response.reasoning_summary_text.delta", "output_index": 0, "delta": "Part A"}),
            json!({"type": "response.reasoning_summary_part.added", "output_index": 0}),
            json!({"type": "response.reasoning_summary_text.delta", "output_index": 0, "delta": "Part B"}),
            json!({"type": "response.reasoning_summary_part.added", "output_index": 0}),
            // Text part 0 via delta + duplicate .done ignored; text part 1 via .done fallback captured!
            json!({"type": "response.output_text.delta", "output_index": 1, "content_index": 0, "delta": "Hi "}),
            json!({"type": "response.output_text.done", "output_index": 1, "content_index": 0, "text": "Hi "}),
            json!({"type": "response.content_part.done", "output_index": 1, "content_index": 1, "part": {"type": "output_text", "text": "there"}}),
            // Function call with distinct item.id & item.call_id + initial arguments + empty delta "" preserving initial arguments!
            json!({"type": "response.output_item.added", "output_index": 2, "item": {"type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "lookup", "arguments": "{\"k\":1}"}}),
            json!({"type": "response.function_call_arguments.delta", "output_index": 2, "delta": ""}),
            json!({"type": "response.output_item.done", "output_index": 2, "item": {"type": "function_call", "id": "fc_1", "call_id": "call_1", "name": "lookup", "arguments": "{\"k\":1}"}}),
            // Function call 2 with initial arguments replaced by non-empty delta
            json!({"type": "response.output_item.added", "output_index": 3, "item": {"type": "function_call", "id": "fc_2", "call_id": "call_2", "name": "ping", "arguments": "{\"stale\":true}"}}),
            json!({"type": "response.function_call_arguments.delta", "output_index": 3, "delta": "{\"fresh\":1}"}),
            json!({"type": "response.completed", "response": {"status": "completed", "usage": {"input_tokens": 10, "output_tokens": 5, "input_tokens_details": {"cache_creation_tokens": 3}}}}),
        ];
        for f in frames {
            dec.push(SseEvent { event: None, data: f.to_string() }, &mut out)
                .unwrap();
        }
        // Post-completed `[DONE]` is allowed & skipped!
        dec.push(SseEvent { event: None, data: "[DONE]".to_owned() }, &mut out)
            .unwrap();
        // No premature `result` emitted before EOF finish()!
        assert!(out.iter().all(|e| e["type"] != "result"));
        dec.finish(&mut out).unwrap();

        let reasoning_deltas: String = out
            .iter()
            .filter(|e| e["type"] == "delta" && e["kind"] == "reasoning")
            .filter_map(|e| e["text"].as_str())
            .collect();
        assert_eq!(reasoning_deltas, "Part A\n\nPart B");

        let res = out.last().unwrap();
        assert_eq!(res["type"], "result");
        assert_eq!(res["text"], "Hi there");
        assert_eq!(res["blocks"][0]["text"], "Part A\n\nPart B");
        assert_eq!(
            res["toolCalls"],
            json!([
                {"id": "call_1", "name": "lookup", "arguments": "{\"k\":1}"},
                {"id": "call_2", "name": "ping", "arguments": "{\"fresh\":1}"}
            ])
        );
        assert_eq!(
            res["usage"],
            json!({"input": 10, "output": 5, "cacheWrite": 3})
        );

        // Post-completed extra JSON frame -> unexpected-post-terminal-output BEFORE result!
        let mut dec2 = ResponsesStreamDecoder::new(1024 * 1024, false);
        let mut out2 = Vec::new();
        dec2.push(
            SseEvent {
                event: None,
                data: json!({"type": "response.completed", "response": {"status": "completed"}}).to_string(),
            },
            &mut out2,
        )
        .unwrap();
        let err = dec2
            .push(
                SseEvent {
                    event: None,
                    data: json!({"type": "response.completed", "response": {"status": "completed"}}).to_string(),
                },
                &mut out2,
            )
            .unwrap_err();
        assert!(out2.iter().all(|e| e["type"] != "result"));
        match err {
            DecoderError::Invalid(e) => {
                assert_eq!(e.details, Some(json!({"reason": "unexpected-post-terminal-output"})));
            }
            other => panic!("unexpected {other:?}"),
        }

        // response.completed with status == "failed" -> StreamError (or sparse response_failed)
        let mut dec3 = ResponsesStreamDecoder::new(1024 * 1024, false);
        let mut out3 = Vec::new();
        let err = dec3
            .push(
                SseEvent {
                    event: None,
                    data: json!({"type": "response.completed", "response": {"status": "failed", "usage": {"input_tokens": 7}}}).to_string(),
                },
                &mut out3,
            )
            .unwrap_err();
        assert_eq!(out3.len(), 1);
        assert_eq!(out3[0]["type"], "usage");
        match err {
            DecoderError::Invalid(e) => {
                assert_eq!(e.code, "model-error");
                assert_eq!(e.details, Some(json!({"upstream": {"type": "response_failed"}})));
            }
            other => panic!("unexpected {other:?}"),
        }

        // response.incomplete with missing incomplete_details -> stop: "length"
        let mut dec4 = ResponsesStreamDecoder::new(1024 * 1024, false);
        let mut out4 = Vec::new();
        dec4.push(
            SseEvent {
                event: None,
                data: json!({"type": "response.incomplete", "response": {"status": "incomplete"}}).to_string(),
            },
            &mut out4,
        )
        .unwrap();
        dec4.finish(&mut out4).unwrap();
        assert_eq!(out4.last().unwrap()["stop"], "length");
    }

    #[test]
    fn p1_1_2_3_and_p2_1_and_duplicate_function_call_regressions() {
        // P1-1a: `item_id`-only text delta binds `item_id -> out_idx` (does NOT set saw_unindexed_text_delta)
        // so `msg_a` is deduped while unstreamed `msg_b` in `response.completed.output` IS extracted!
        let mut dec = ResponsesStreamDecoder::new(1024 * 1024, false);
        let mut out = Vec::new();
        for f in [
            json!({"type": "response.output_text.delta", "item_id": "msg_a", "delta": "Alpha"}),
            json!({"type": "response.completed", "response": {
                "status": "completed",
                "output": [
                    {"type": "message", "id": "msg_a", "content": [{"type": "output_text", "text": "Alpha"}]},
                    {"type": "message", "id": "msg_b", "content": [{"type": "output_text", "text": " Beta"}]}
                ]
            }}),
        ] {
            dec.push(SseEvent { event: None, data: f.to_string() }, &mut out).unwrap();
        }
        dec.finish(&mut out).unwrap();
        assert_eq!(out.last().unwrap()["text"], "Alpha Beta");

        // P1-1b: Unindexed delta on content_index=0 still allows unindexed .done on content_index=1,
        // while suppressing response.completed.output fallback via saw_unindexed_text_delta!
        let mut dec_u = ResponsesStreamDecoder::new(1024 * 1024, false);
        let mut out_u = Vec::new();
        for f in [
            json!({"type": "response.output_text.delta", "content_index": 0, "delta": "One "}),
            json!({"type": "response.output_text.done", "content_index": 0, "text": "One "}),
            json!({"type": "response.output_text.done", "content_index": 1, "text": "Two"}),
            json!({"type": "response.completed", "response": {
                "status": "completed",
                "output": [{"type": "message", "content": [{"type": "output_text", "text": "One Two"}]}]
            }}),
        ] {
            dec_u.push(SseEvent { event: None, data: f.to_string() }, &mut out_u).unwrap();
        }
        dec_u.finish(&mut out_u).unwrap();
        assert_eq!(out_u.last().unwrap()["text"], "One Two");

        // P1-1c: Pre-loop `had_streamed_message_text` snapshot allows extracting BOTH unstreamed
        // messages even when `response.output` indices collide with streamed reasoning/call slots,
        // AND streamed message slot 0 collides cleanly with unstreamed reasoning at array index 0.
        let mut dec_sp = ResponsesStreamDecoder::new(1024 * 1024, false);
        let mut out_sp = Vec::new();
        for f in [
            json!({"type": "response.output_item.added", "output_index": 0, "item": {"type": "reasoning", "id": "rs_0"}}),
            json!({"type": "response.reasoning_text.delta", "output_index": 0, "delta": "think"}),
            json!({"type": "response.completed", "response": {
                "status": "completed",
                "output": [
                    {"type": "message", "content": [{"type": "output_text", "text": "M1 "}]},
                    {"type": "message", "content": [{"type": "output_text", "text": "M2"}]}
                ]
            }}),
        ] {
            dec_sp.push(SseEvent { event: None, data: f.to_string() }, &mut out_sp).unwrap();
        }
        dec_sp.finish(&mut out_sp).unwrap();
        assert_eq!(out_sp.last().unwrap()["text"], "M1 M2");

        // P1-1d: Duplicate `function_call` items inside `response.completed.output`:
        // (1) Same `call_id`, (2) Same `id` + `call_id` with different `name` (MUST NOT misclassify as
        // conflicting-tool-identity!), and (3) Repeating a previously streamed call twice -> ALL `duplicate-tool-id`!
        let dup_cases = [
            vec![json!({"type": "response.completed", "response": {
                "status": "completed",
                "output": [
                    {"type": "function_call", "id": "fc_a", "call_id": "dup_1", "name": "f", "arguments": "{}"},
                    {"type": "function_call", "id": "fc_b", "call_id": "dup_1", "name": "f", "arguments": "{}"}
                ]
            }})],
            vec![json!({"type": "response.completed", "response": {
                "status": "completed",
                "output": [
                    {"type": "function_call", "id": "fc_same", "call_id": "dup_2", "name": "a", "arguments": "{}"},
                    {"type": "function_call", "id": "fc_same", "call_id": "dup_2", "name": "b", "arguments": "{}"}
                ]
            }})],
            vec![
                json!({"type": "response.output_item.added", "output_index": 0, "item": {"type": "function_call", "id": "fc_s", "call_id": "dup_3", "name": "f"}}),
                json!({"type": "response.completed", "response": {
                    "status": "completed",
                    "output": [
                        {"type": "function_call", "id": "fc_s", "call_id": "dup_3", "name": "f", "arguments": "{}"},
                        {"type": "function_call", "id": "fc_s", "call_id": "dup_3", "name": "f", "arguments": "{}"}
                    ]
                }}),
            ],
        ];
        for (idx, case) in dup_cases.into_iter().enumerate() {
            let mut d = ResponsesStreamDecoder::new(1024 * 1024, false);
            let mut o = Vec::new();
            let mut last_res = Ok(());
            for f in case {
                last_res = d.push(SseEvent { event: None, data: f.to_string() }, &mut o);
                if last_res.is_err() {
                    break;
                }
            }
            match last_res.unwrap_err() {
                DecoderError::Invalid(e) => {
                    assert_eq!(e.code, "invalid-stream", "case={idx}");
                    assert_eq!(
                        e.details,
                        Some(json!({"reason": "duplicate-tool-id"})),
                        "case={idx}"
                    );
                }
                other => panic!("case={idx}: unexpected {other:?}"),
            }
        }

        // P1-2: Multi-part reasoning summary where part 0 arrives via delta and part 1 arrives via .done ONLY.
        let mut dec_sum = ResponsesStreamDecoder::new(1024 * 1024, false);
        let mut out_sum = Vec::new();
        for f in [
            json!({"type": "response.output_item.added", "output_index": 0, "item": {"type": "reasoning", "id": "rs_m"}}),
            json!({"type": "response.reasoning_summary_text.delta", "output_index": 0, "summary_index": 0, "delta": "Part 0"}),
            json!({"type": "response.reasoning_summary_text.done", "output_index": 0, "summary_index": 0, "text": "Part 0"}),
            json!({"type": "response.reasoning_summary_part.added", "output_index": 0, "summary_index": 1}),
            json!({"type": "response.reasoning_summary_text.done", "output_index": 0, "summary_index": 1, "text": "Part 1"}),
            json!({"type": "response.completed", "response": {"status": "completed"}}),
        ] {
            dec_sum.push(SseEvent { event: None, data: f.to_string() }, &mut out_sum).unwrap();
        }
        dec_sum.finish(&mut out_sum).unwrap();
        let deltas: String = out_sum
            .iter()
            .filter(|e| e["type"] == "delta" && e["kind"] == "reasoning")
            .filter_map(|e| e["text"].as_str())
            .collect();
        assert_eq!(deltas, "Part 0\n\nPart 1");
        assert_eq!(out_sum.last().unwrap()["blocks"][0]["text"], "Part 0\n\nPart 1");

        // P1-3: `item_id` conflict on function_call_arguments.{delta,done} -> conflicting-tool-identity;
        // non-string `item_id` -> invalid-tool-call.
        for bad_ev in [
            json!({"type": "response.function_call_arguments.delta", "output_index": 0, "item_id": "fc_other", "delta": "{}"}),
            json!({"type": "response.function_call_arguments.delta", "output_index": 0, "item_id": "fc_other", "delta": ""}),
            json!({"type": "response.function_call_arguments.done", "output_index": 0, "item_id": "fc_other", "arguments": "{}"}),
        ] {
            let mut d = ResponsesStreamDecoder::new(1024 * 1024, false);
            let mut o = Vec::new();
            d.push(
                SseEvent {
                    event: None,
                    data: json!({"type": "response.output_item.added", "output_index": 0, "item": {"type": "function_call", "id": "fc_orig", "call_id": "c1", "name": "f"}}).to_string(),
                },
                &mut o,
            )
            .unwrap();
            match d.push(SseEvent { event: None, data: bad_ev.to_string() }, &mut o).unwrap_err() {
                DecoderError::Invalid(e) => {
                    assert_eq!(
                        e.details,
                        Some(json!({"reason": "conflicting-tool-identity"})),
                        "ev={bad_ev}"
                    );
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        for bad_type_ev in [
            json!({"type": "response.function_call_arguments.delta", "output_index": 0, "item_id": 123, "delta": "{}"}),
            json!({"type": "response.function_call_arguments.done", "output_index": 0, "item_id": 123, "arguments": "{}"}),
        ] {
            let mut d = ResponsesStreamDecoder::new(1024 * 1024, false);
            let mut o = Vec::new();
            match d.push(SseEvent { event: None, data: bad_type_ev.to_string() }, &mut o).unwrap_err() {
                DecoderError::Invalid(e) => {
                    assert_eq!(
                        e.details,
                        Some(json!({"reason": "invalid-tool-call"})),
                        "ev={bad_type_ev}"
                    );
                }
                other => panic!("unexpected {other:?}"),
            }
        }

        // P2-1: `response.failed` with BOTH outer `error` and `response.{usage,error}` preserves
        // usage AND prefers `response.error` over outer `error`!
        let mut dec_f = ResponsesStreamDecoder::new(1024 * 1024, false);
        let mut out_f = Vec::new();
        let err = dec_f
            .push(
                SseEvent {
                    event: None,
                    data: json!({
                        "type": "response.failed",
                        "error": {"code": "server_error"},
                        "response": {
                            "status": "failed",
                            "usage": {"input_tokens": 19},
                            "error": {"code": "rate_limit_exceeded"}
                        }
                    })
                    .to_string(),
                },
                &mut out_f,
            )
            .unwrap_err();
        assert_eq!(out_f.len(), 1);
        assert_eq!(out_f[0]["type"], "usage");
        assert_eq!(out_f[0]["usage"]["input"], 19);
        match err {
            DecoderError::StreamError(raw) => {
                assert_eq!(raw["error"]["code"], "rate_limit_exceeded");
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn official_encrypted_reasoning_without_following_item_is_omitted() {
        let payload = json!({
            "model": "gpt-5",
            "maxOutputTokens": 2048,
            "messages": [
                {"role": "user", "content": "Think hard"},
                {
                    "role": "assistant",
                    "model": "oai/gpt-5",
                    "content": "",
                    "blocks": [
                        {
                            "type": "reasoning",
                            "text": "truncated thought",
                            "encryptedContent": "enc_orphan",
                            "reasoningId": "rs_orphan",
                        }
                    ],
                },
                {"role": "user", "content": "Try again"},
            ],
        });
        let body = wire_body(&payload, Some("oai/gpt-5"));
        let items = body["input"].as_array().unwrap();
        assert_eq!(items.len(), 2, "orphaned encrypted reasoning item must be omitted");
        assert!(!body["input"].to_string().contains("enc_orphan"));
    }
}
