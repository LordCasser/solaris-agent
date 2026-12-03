//! Stateless OpenAI Responses (`POST .../responses`) streaming wire adapter.
//!
//! Enforces `"store": false` (never sends `previous_response_id`), preserves `tools` +
//! `tool_choice: "none"` for `sideband` KV cache hits, losslessly round-trips both
//! `reasoning_text` (`content`) and `summary_text` (`summary` + `encrypted_content`)
//! reasoning items gated by L2 same-origin checks, projects Layer 7 and `synthetic: true`
//! tool pairs onto `user` input items without altering the persistent journal, encodes
//! multimodal `input_image` parts, and normalizes 5-field `Usage`.

use std::collections::{BTreeMap, HashMap};

use async_stream::try_stream;
use serde_json::{Map, Value, json};

use super::chat_completions::{
    FRAME_LIMIT, STREAM_CHUNK, add_semantic, incomplete_stream_error, model_error,
    open_sse_response, parse_event_frame, stream_error, stream_limits, transport_error,
};
use crate::{
    definitions::{LAYER7_NOTICE_NAMES, provider::safe_integer},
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
                        } else if let Some(e) = enc {
                            // Stateless official OpenAI Responses (`store: false`) replays
                            // summary reasoning ONLY when `encrypted_content` is present,
                            // and never emits `content`.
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

fn normalize_responses_usage(raw: &Value) -> Result<(Value, Vec<&'static str>)> {
    if !raw.is_object() {
        return Err(model_error("invalid-usage", false));
    }
    let mut u = Map::new();
    let mut final_fields = Vec::new();
    for (src, dst) in [
        ("input_tokens", "input"),
        ("output_tokens", "output"),
        ("input_tokens_details.cached_tokens", "cacheRead"),
        ("input_tokens_details.cache_write_tokens", "cacheWrite"),
        ("output_tokens_details.reasoning_tokens", "reasoning"),
    ] {
        let val = src
            .split('.')
            .fold(Some(raw), |acc, k| acc.and_then(|v| v.get(k)));
        if let Some(v) = val.filter(|v| !v.is_null()) {
            let num = safe_integer(v).ok_or_else(|| model_error("invalid-usage", false))?;
            u.insert(dst.into(), json!(num));
            final_fields.push(dst);
        }
    }
    Ok((Value::Object(u), final_fields))
}

#[derive(Default)]
struct CallAccum {
    call_id: String,
    name: String,
    arguments: String,
    finalized: bool,
}

#[derive(Default)]
struct ReasoningAccum {
    summary_text: String,
    content_text: String,
    saw_summary_delta: bool,
    saw_content_delta: bool,
    saw_summary_done: bool,
    saw_content_done: bool,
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
    if let Some(idx) = ev.get("output_index").and_then(Value::as_u64) {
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
        let same_enc =
            existing.encrypted_content.is_some() && existing.encrypted_content.as_deref() == item_enc;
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

    if let Some(idx) = ev.get("output_index").and_then(Value::as_u64) {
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
        // On `output_item.done`, adopt an anonymous unindexed delta-only slot at 0 if compatible
        // (e.g. `reasoning_summary_text.delta` without `item_id` followed by `output_item.done` with `id`).
        if let Some((reasonings, calls)) = reconcile_anon {
            match item.get("type").and_then(Value::as_str) {
                Some("reasoning")
                    if reasonings
                        .get(&0)
                        .is_some_and(|r| {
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
                        && calls
                            .get(&0)
                            .is_some_and(|c| c.call_id.is_empty() && c.name.is_empty()) =>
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
    let body = wire_body(payload, active_key.as_deref());
    let (response, started) =
        open_sse_response(provider, "responses", &[], secret, body, transport).await?;
    let mut bytes = response.bytes_stream();
    let (semantic_limit, stream_limit) = stream_limits(Some(entry), payload);

    let stream = try_stream! {
        let mut buffer = Vec::<u8>::new();
        let mut total = 0u64;
        let mut semantic = 0u64;
        let mut text = String::new();
        let mut blocks = Vec::<Value>::new();
        let mut calls = BTreeMap::<u64, CallAccum>::new();
        let mut item_id_to_idx = HashMap::<String, u64>::new();
        let mut next_out_idx: u64 = 0;
        let mut reasonings = BTreeMap::<u64, ReasoningAccum>::new();
        let mut completed = false;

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
                    if joined == "[DONE]" {
                        continue;
                    }
                    let ev: Value = serde_json::from_str(&joined)
                        .map_err(|_| model_error("invalid-stream", false))?;
                    let ev_type = ev
                        .get("type")
                        .and_then(Value::as_str)
                        .or(sse_event.as_deref())
                        .unwrap_or_default();

                    match ev_type {
                        "error" => {
                            let err_obj = ev.get("error").unwrap_or(&ev);
                            Err(stream_error(err_obj, started, total))?;
                        }
                        "response.failed" => {
                            let err_obj = ev
                                .pointer("/response/error")
                                .or_else(|| ev.get("error"))
                                .unwrap_or(&ev);
                            Err(stream_error(err_obj, started, total))?;
                        }
                        "response.output_item.added" => {
                            if let Some(item) = ev.get("item").and_then(Value::as_object) {
                                let out_idx = resolve_item_output_index(
                                    &ev,
                                    item,
                                    &mut item_id_to_idx,
                                    &mut next_out_idx,
                                    None,
                                );
                                if let Some(iid) = item.get("id").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                                    item_id_to_idx.insert(iid.to_owned(), out_idx);
                                }
                                if item.get("type").and_then(Value::as_str) == Some("function_call") {
                                    let entry_c = calls.entry(out_idx).or_default();
                                    if let Some(cid) = item.get("call_id").or_else(|| item.get("id")).and_then(Value::as_str) {
                                        entry_c.call_id = cid.to_owned();
                                    }
                                    if let Some(n) = item.get("name").and_then(Value::as_str) {
                                        entry_c.name = n.to_owned();
                                    }
                                } else if item.get("type").and_then(Value::as_str) == Some("reasoning") {
                                    let acc = reasonings.entry(out_idx).or_default();
                                    if let Some(rid) = item.get("id").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                                        acc.reasoning_id = Some(rid.to_owned());
                                    }
                                    if let Some(enc) = item.get("encrypted_content").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                                        acc.encrypted_content = Some(enc.to_owned());
                                        ensure_reasoning_block(acc, &mut blocks);
                                    }
                                }
                            }
                        }
                        "response.output_text.delta" => {
                            if let Some(delta) = ev.get("delta").and_then(Value::as_str)
                                && !delta.is_empty()
                            {
                                semantic = add_semantic(semantic, delta, semantic_limit)?;
                                text.push_str(delta);
                                if let Some(last) = blocks.last_mut().filter(|b| b["type"] == "text") {
                                    let cur = last["text"].as_str().unwrap_or_default().to_owned();
                                    last["text"] = json!(format!("{cur}{delta}"));
                                } else {
                                    blocks.push(json!({"type": "text", "text": delta}));
                                }
                                let bidx = blocks.len() - 1;
                                yield json!({"type": "delta", "kind": "text", "text": delta, "blockIndex": bidx});
                            }
                        }
                        "response.reasoning_summary_text.delta" => {
                            if let Some(delta) = ev.get("delta").and_then(Value::as_str)
                                && !delta.is_empty()
                            {
                                semantic = add_semantic(semantic, delta, semantic_limit)?;
                                let out_idx = resolve_output_index(&ev, &mut item_id_to_idx, &mut next_out_idx);
                                let acc = reasonings.entry(out_idx).or_default();
                                if acc.reasoning_id.is_none()
                                    && let Some(iid) = ev
                                        .get("item_id")
                                        .and_then(Value::as_str)
                                        .filter(|s| !s.is_empty())
                                {
                                    acc.reasoning_id = Some(iid.to_owned());
                                }
                                acc.summary_text.push_str(delta);
                                acc.saw_summary_delta = true;
                                let bidx = ensure_reasoning_block(acc, &mut blocks);
                                yield json!({"type": "delta", "kind": "reasoning", "text": delta, "blockIndex": bidx});
                            }
                        }
                        "response.reasoning_text.delta" => {
                            if let Some(delta) = ev.get("delta").and_then(Value::as_str)
                                && !delta.is_empty()
                            {
                                semantic = add_semantic(semantic, delta, semantic_limit)?;
                                let out_idx = resolve_output_index(&ev, &mut item_id_to_idx, &mut next_out_idx);
                                let acc = reasonings.entry(out_idx).or_default();
                                if acc.reasoning_id.is_none()
                                    && let Some(iid) = ev
                                        .get("item_id")
                                        .and_then(Value::as_str)
                                        .filter(|s| !s.is_empty())
                                {
                                    acc.reasoning_id = Some(iid.to_owned());
                                }
                                acc.content_text.push_str(delta);
                                acc.saw_content_delta = true;
                                let bidx = ensure_reasoning_block(acc, &mut blocks);
                                yield json!({"type": "delta", "kind": "reasoning", "text": delta, "blockIndex": bidx});
                            }
                        }
                        "response.reasoning_summary_text.done" => {
                            if let Some(done_text) = ev.get("text").and_then(Value::as_str)
                                && !done_text.is_empty()
                            {
                                let out_idx = resolve_output_index(&ev, &mut item_id_to_idx, &mut next_out_idx);
                                let acc = reasonings.entry(out_idx).or_default();
                                if acc.reasoning_id.is_none()
                                    && let Some(iid) = ev
                                        .get("item_id")
                                        .and_then(Value::as_str)
                                        .filter(|s| !s.is_empty())
                                {
                                    acc.reasoning_id = Some(iid.to_owned());
                                }
                                if !acc.saw_summary_delta {
                                    semantic = add_semantic(semantic, done_text, semantic_limit)?;
                                    acc.summary_text.push_str(done_text);
                                    acc.saw_summary_done = true;
                                    let bidx = ensure_reasoning_block(acc, &mut blocks);
                                    yield json!({"type": "delta", "kind": "reasoning", "text": done_text, "blockIndex": bidx});
                                }
                            }
                        }
                        "response.reasoning_text.done" => {
                            if let Some(done_text) = ev.get("text").and_then(Value::as_str)
                                && !done_text.is_empty()
                            {
                                let out_idx = resolve_output_index(&ev, &mut item_id_to_idx, &mut next_out_idx);
                                let acc = reasonings.entry(out_idx).or_default();
                                if acc.reasoning_id.is_none()
                                    && let Some(iid) = ev
                                        .get("item_id")
                                        .and_then(Value::as_str)
                                        .filter(|s| !s.is_empty())
                                {
                                    acc.reasoning_id = Some(iid.to_owned());
                                }
                                if !acc.saw_content_delta {
                                    semantic = add_semantic(semantic, done_text, semantic_limit)?;
                                    acc.content_text.push_str(done_text);
                                    acc.saw_content_done = true;
                                    let bidx = ensure_reasoning_block(acc, &mut blocks);
                                    yield json!({"type": "delta", "kind": "reasoning", "text": done_text, "blockIndex": bidx});
                                }
                            }
                        }
                        "response.function_call_arguments.delta" => {
                            if let Some(delta) = ev.get("delta").and_then(Value::as_str) {
                                semantic = add_semantic(semantic, delta, semantic_limit)?;
                                let out_idx = resolve_output_index(&ev, &mut item_id_to_idx, &mut next_out_idx);
                                calls.entry(out_idx).or_default().arguments.push_str(delta);
                            }
                        }
                        "response.output_item.done" => {
                            if let Some(item) = ev.get("item").and_then(Value::as_object) {
                                let out_idx = resolve_item_output_index(
                                    &ev,
                                    item,
                                    &mut item_id_to_idx,
                                    &mut next_out_idx,
                                    Some((&reasonings, &calls)),
                                );
                                if let Some(iid) = item.get("id").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                                    item_id_to_idx.insert(iid.to_owned(), out_idx);
                                }
                                match item.get("type").and_then(Value::as_str) {
                                    Some("function_call") => {
                                        let entry_c = calls.entry(out_idx).or_default();
                                        if let Some(cid) = item.get("call_id").or_else(|| item.get("id")).and_then(Value::as_str)
                                            && entry_c.call_id.is_empty()
                                        {
                                            entry_c.call_id = cid.to_owned();
                                        }
                                        if let Some(n) = item.get("name").and_then(Value::as_str)
                                            && entry_c.name.is_empty()
                                        {
                                            entry_c.name = n.to_owned();
                                        }
                                        if let Some(args) = item.get("arguments").and_then(Value::as_str)
                                            && entry_c.arguments.is_empty()
                                            && !args.is_empty()
                                        {
                                            semantic = add_semantic(semantic, args, semantic_limit)?;
                                            entry_c.arguments = args.to_owned();
                                        }
                                        entry_c.finalized = true;
                                    }
                                    Some("reasoning") => {
                                        let acc = reasonings.entry(out_idx).or_default();
                                        if let Some(rid) = item.get("id").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                                            acc.reasoning_id = Some(rid.to_owned());
                                        }
                                        if let Some(enc) = item.get("encrypted_content").and_then(Value::as_str).filter(|s| !s.is_empty()) {
                                            acc.encrypted_content = Some(enc.to_owned());
                                        }
                                        if !acc.saw_summary_delta && !acc.saw_summary_done {
                                            let s_txt = extract_reasoning_text(item.get("summary"), "summary_text");
                                            if !s_txt.is_empty() {
                                                semantic = add_semantic(semantic, &s_txt, semantic_limit)?;
                                                acc.summary_text = s_txt.clone();
                                                acc.saw_summary_done = true;
                                                let bidx = ensure_reasoning_block(acc, &mut blocks);
                                                yield json!({"type": "delta", "kind": "reasoning", "text": s_txt, "blockIndex": bidx});
                                            }
                                        }
                                        if !acc.saw_content_delta && !acc.saw_content_done {
                                            let c_txt = extract_reasoning_text(item.get("content"), "reasoning_text");
                                            if !c_txt.is_empty() {
                                                semantic = add_semantic(semantic, &c_txt, semantic_limit)?;
                                                acc.content_text = c_txt.clone();
                                                acc.saw_content_done = true;
                                                let bidx = ensure_reasoning_block(acc, &mut blocks);
                                                yield json!({"type": "delta", "kind": "reasoning", "text": c_txt, "blockIndex": bidx});
                                            }
                                        }
                                        finalize_reasoning_block(acc, &mut blocks);
                                    }
                                    Some("message") => {
                                        if text.is_empty()
                                            && let Some(carr) = item.get("content").and_then(Value::as_array)
                                        {
                                            for c in carr {
                                                if c["type"].as_str() == Some("output_text")
                                                    && let Some(t) = c["text"].as_str()
                                                    && !t.is_empty()
                                                {
                                                    semantic = add_semantic(semantic, t, semantic_limit)?;
                                                    text.push_str(t);
                                                    blocks.push(json!({"type": "text", "text": t}));
                                                }
                                            }
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                        "response.completed" | "response.incomplete" => {
                            let resp = ev.get("response").unwrap_or(&ev);
                            let had_text = !text.is_empty();
                            // Always reconcile `reasoning` and `function_call` items from `response.output`
                            // and extract fallback `message` items for non-delta gateways.
                            if let Some(out_arr) = resp.get("output").and_then(Value::as_array) {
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
                                            let s_txt = extract_reasoning_text(item.get("summary"), "summary_text");
                                            let c_txt = extract_reasoning_text(item.get("content"), "reasoning_text");

                                            let out_idx = if let Some(idx) = item_id
                                                .and_then(|id| item_id_to_idx.get(id).copied())
                                            {
                                                idx
                                            } else {
                                                let cand = i as u64;
                                                let collides = calls.contains_key(&cand)
                                                    || reasonings.get(&cand).is_some_and(|existing| {
                                                        reasoning_slot_collides(
                                                            existing,
                                                            item_id,
                                                            item_enc,
                                                            &s_txt,
                                                            &c_txt,
                                                        )
                                                    });
                                                if collides {
                                                    alloc_idx(&mut next_out_idx)
                                                } else {
                                                    claim_idx(cand, &mut next_out_idx)
                                                }
                                            };
                                            if let Some(iid) = item_id {
                                                item_id_to_idx.insert(iid.to_owned(), out_idx);
                                            }
                                            let acc = reasonings.entry(out_idx).or_default();
                                            if acc.reasoning_id.is_none()
                                                && let Some(rid) = item_id
                                            {
                                                acc.reasoning_id = Some(rid.to_owned());
                                            }
                                            if acc.encrypted_content.is_none()
                                                && let Some(enc) = item_enc
                                            {
                                                acc.encrypted_content = Some(enc.to_owned());
                                                ensure_reasoning_block(acc, &mut blocks);
                                            }
                                            if !acc.saw_summary_delta && !acc.saw_summary_done && !s_txt.is_empty() {
                                                semantic = add_semantic(semantic, &s_txt, semantic_limit)?;
                                                acc.summary_text = s_txt.clone();
                                                acc.saw_summary_done = true;
                                                let bidx = ensure_reasoning_block(acc, &mut blocks);
                                                yield json!({"type": "delta", "kind": "reasoning", "text": s_txt, "blockIndex": bidx});
                                            }
                                            if !acc.saw_content_delta && !acc.saw_content_done && !c_txt.is_empty() {
                                                semantic = add_semantic(semantic, &c_txt, semantic_limit)?;
                                                acc.content_text = c_txt.clone();
                                                acc.saw_content_done = true;
                                                let bidx = ensure_reasoning_block(acc, &mut blocks);
                                                yield json!({"type": "delta", "kind": "reasoning", "text": c_txt, "blockIndex": bidx});
                                            }
                                        }
                                        Some("message") if !had_text => {
                                            for c in item["content"].as_array().into_iter().flatten() {
                                                if c["type"].as_str() == Some("output_text")
                                                    && let Some(t) = c["text"].as_str()
                                                    && !t.is_empty()
                                                {
                                                    semantic = add_semantic(semantic, t, semantic_limit)?;
                                                    text.push_str(t);
                                                    blocks.push(json!({"type": "text", "text": t}));
                                                }
                                            }
                                        }
                                        Some("function_call") => {
                                            let item_id = item
                                                .get("id")
                                                .and_then(Value::as_str)
                                                .filter(|s| !s.is_empty());
                                            let call_id = item
                                                .get("call_id")
                                                .and_then(Value::as_str)
                                                .filter(|s| !s.is_empty())
                                                .or(item_id);
                                            let out_idx = item_id
                                                .and_then(|id| item_id_to_idx.get(id).copied())
                                                .or_else(|| {
                                                    call_id.and_then(|cid| {
                                                        calls.iter().find_map(|(&idx, c)| {
                                                            (c.call_id == cid).then_some(idx)
                                                        })
                                                    })
                                                })
                                                .or_else(|| {
                                                    if calls.len() == 1
                                                        && calls.get(&0).is_some_and(|c| {
                                                            c.call_id.is_empty() && c.name.is_empty()
                                                        })
                                                    {
                                                        Some(0)
                                                    } else {
                                                        None
                                                    }
                                                })
                                                .unwrap_or_else(|| {
                                                    let cand = i as u64;
                                                    if calls.contains_key(&cand)
                                                        || reasonings.contains_key(&cand)
                                                    {
                                                        alloc_idx(&mut next_out_idx)
                                                    } else {
                                                        claim_idx(cand, &mut next_out_idx)
                                                    }
                                                });
                                            if let Some(iid) = item_id {
                                                item_id_to_idx.insert(iid.to_owned(), out_idx);
                                            }
                                            let entry_c = calls.entry(out_idx).or_default();
                                            if entry_c.call_id.is_empty()
                                                && let Some(cid) = call_id
                                            {
                                                entry_c.call_id = cid.to_owned();
                                            }
                                            if entry_c.name.is_empty()
                                                && let Some(n) = item
                                                    .get("name")
                                                    .and_then(Value::as_str)
                                                    .filter(|s| !s.is_empty())
                                            {
                                                entry_c.name = n.to_owned();
                                            }
                                            if entry_c.arguments.is_empty()
                                                && let Some(args) = item
                                                    .get("arguments")
                                                    .and_then(Value::as_str)
                                                    .filter(|s| !s.is_empty())
                                            {
                                                semantic = add_semantic(semantic, args, semantic_limit)?;
                                                entry_c.arguments = args.to_owned();
                                            }
                                            entry_c.finalized = true;
                                        }
                                        _ => {}
                                    }
                                }
                            }
                            for acc in reasonings.values_mut() {
                                finalize_reasoning_block(acc, &mut blocks);
                            }

                            let mut usage_val = json!({});
                            let mut final_fields_val = Vec::<Value>::new();
                            if let Some(u_raw) = resp.get("usage").filter(|v| !v.is_null()) {
                                let (u, ff) = normalize_responses_usage(u_raw)?;
                                final_fields_val = ff.into_iter().map(|s| json!(s)).collect();
                                yield json!({
                                    "type": "usage",
                                    "usage": u.clone(),
                                    "finalFields": final_fields_val.clone(),
                                });
                                usage_val = u;
                            }

                            let status = resp["status"].as_str().unwrap_or("completed");
                            let stop = if ev_type == "response.incomplete" || status == "incomplete" {
                                let reason = resp
                                    .pointer("/incomplete_details/reason")
                                    .and_then(Value::as_str);
                                if reason == Some("max_output_tokens") {
                                    "length"
                                } else {
                                    Err(model_error("unsupported-finish-reason", false))?
                                }
                            } else if !calls.is_empty() {
                                "tools"
                            } else {
                                "stop"
                            };

                            // Reject disallowed tool calls BEFORE `stop == "length"` discards truncated calls.
                            if disallow_tools && !calls.is_empty() {
                                Err(model_error("invalid-stream", false))?;
                            }

                            let mut tool_calls = Vec::with_capacity(calls.len());
                            if stop != "length" {
                                let mut seen_call_ids = std::collections::HashSet::with_capacity(calls.len());
                                for (_, c) in &calls {
                                    if c.call_id.is_empty()
                                        || c.name.is_empty()
                                        || !seen_call_ids.insert(c.call_id.as_str())
                                    {
                                        Err(model_error("invalid-stream", false))?;
                                    }
                                    let args = if c.arguments.is_empty() {
                                        "{}".to_owned()
                                    } else {
                                        c.arguments.clone()
                                    };
                                    tool_calls.push(json!({
                                        "id": c.call_id,
                                        "name": c.name,
                                        "arguments": args,
                                    }));
                                }
                            }

                            let mut res_ev = json!({
                                "type": "result",
                                "text": text.clone(),
                                "blocks": blocks.clone(),
                                "stop": stop,
                                "usage": usage_val,
                                "finalFields": final_fields_val,
                            });
                            if !tool_calls.is_empty() {
                                res_ev["toolCalls"] = Value::Array(tool_calls);
                            }
                            completed = true;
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
        if !completed {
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
}
