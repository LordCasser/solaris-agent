//! Stateless OpenAI Responses (`POST .../responses`) streaming wire adapter.
//!
//! Enforces `"store": false` (never sends `previous_response_id`), preserves `tools` +
//! `tool_choice: "none"` for `sideband` KV cache hits, replays encrypted reasoning items,
//! encodes multimodal `input_image` parts, and normalizes 5-field `Usage`.

use std::collections::{BTreeMap, HashMap};

use async_stream::try_stream;
use serde_json::{Map, Value, json};

use super::chat_completions::{
    FRAME_LIMIT, STREAM_CHUNK, add_semantic, model_error, note_transport, open_sse_response,
    parse_event_frame, stream_error, stream_limits,
};
use crate::{
    definitions::provider::safe_integer,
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
                    if let (Some(mime), Some(data)) =
                        (p["mediaType"].as_str(), p["data"].as_str())
                    {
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

pub(crate) fn wire_body(payload: &Value) -> Value {
    let mut sys_parts: Vec<&str> = Vec::new();
    let mut input_items: Vec<Value> = Vec::new();

    for msg in payload
        .get("messages")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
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
                let mut text_collected = String::new();
                if let Some(blocks) = msg.get("blocks").and_then(Value::as_array) {
                    for b in blocks {
                        match b["type"].as_str() {
                            Some("reasoning") => {
                                // Stateless Responses (`store: false`) only accepts reasoning replay items
                                // that carry upstream `encrypted_content`.
                                if let Some(enc) = b
                                    .get("encryptedContent")
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty())
                                {
                                    let rtext = b["text"].as_str().unwrap_or_default();
                                    let mut item = json!({
                                        "type": "reasoning",
                                        "summary": if rtext.is_empty() {
                                            json!([])
                                        } else {
                                            json!([{"type": "summary_text", "text": rtext}])
                                        },
                                        "encrypted_content": enc,
                                    });
                                    if let Some(rid) = b
                                        .get("reasoningId")
                                        .and_then(Value::as_str)
                                        .filter(|s| !s.is_empty())
                                    {
                                        item["id"] = json!(rid);
                                    }
                                    input_items.push(item);
                                }
                            }
                            Some("text") => {
                                if let Some(t) = b["text"].as_str() {
                                    text_collected.push_str(t);
                                }
                            }
                            _ => {}
                        }
                    }
                }
                let final_text = if !text_collected.is_empty() {
                    text_collected.as_str()
                } else {
                    content_str
                };
                let tcs = msg.get("toolCalls").and_then(Value::as_array);
                if !final_text.is_empty() || tcs.is_none_or(Vec::is_empty) {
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
            _ => {}
        }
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

    if let Some(eff) = payload.get("reasoningEffort").and_then(Value::as_str) {
        body.insert(
            "reasoning".into(),
            json!({
                "effort": eff,
                "summary": "auto",
            }),
        );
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

pub(crate) async fn stream_selected(request: Value, entry: &Value) -> Result<ModelStream> {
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
    let body = wire_body(payload);
    let (response, started) = open_sse_response(provider, "responses", &[], secret, body).await?;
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
        let mut reasoning_meta_by_idx = BTreeMap::<u64, (Option<String>, Option<String>)>::new();
        let mut completed = false;

        while let Some(chunk) = futures_util::StreamExt::next(&mut bytes).await {
            let chunk = match chunk {
                Ok(c) => c,
                Err(_) => {
                    note_transport("stream-read-exception", started, Some(total), None);
                    Err(model_error("transport", true))?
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
                    let (sse_event, data_lines) = parse_event_frame(&frame)?;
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
                            let out_idx = ev["output_index"].as_u64().unwrap_or(0);
                            if let Some(item) = ev.get("item").and_then(Value::as_object) {
                                if let Some(iid) = item.get("id").and_then(Value::as_str) {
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
                                    let rid = item.get("id").and_then(Value::as_str).map(str::to_owned);
                                    let enc = item.get("encrypted_content").and_then(Value::as_str).map(str::to_owned);
                                    reasoning_meta_by_idx.insert(out_idx, (rid, enc));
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
                        "response.reasoning_summary_text.delta" | "response.reasoning_text.delta" => {
                            if let Some(delta) = ev.get("delta").and_then(Value::as_str)
                                && !delta.is_empty()
                            {
                                semantic = add_semantic(semantic, delta, semantic_limit)?;
                                if let Some(last) = blocks.last_mut().filter(|b| b["type"] == "reasoning") {
                                    let cur = last["text"].as_str().unwrap_or_default().to_owned();
                                    last["text"] = json!(format!("{cur}{delta}"));
                                } else {
                                    blocks.push(json!({"type": "reasoning", "text": delta}));
                                }
                                let bidx = blocks.len() - 1;
                                yield json!({"type": "delta", "kind": "reasoning", "text": delta, "blockIndex": bidx});
                            }
                        }
                        "response.function_call_arguments.delta" => {
                            if let Some(delta) = ev.get("delta").and_then(Value::as_str) {
                                semantic = add_semantic(semantic, delta, semantic_limit)?;
                                let out_idx = ev
                                    .get("output_index")
                                    .and_then(Value::as_u64)
                                    .or_else(|| {
                                        ev.get("item_id")
                                            .and_then(Value::as_str)
                                            .and_then(|id| item_id_to_idx.get(id).copied())
                                    })
                                    .unwrap_or(0);
                                calls.entry(out_idx).or_default().arguments.push_str(delta);
                            }
                        }
                        "response.output_item.done" => {
                            let out_idx = ev["output_index"].as_u64().unwrap_or(0);
                            if let Some(item) = ev.get("item").and_then(Value::as_object) {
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
                                        let rid = item.get("id").and_then(Value::as_str).map(str::to_owned);
                                        let enc = item.get("encrypted_content").and_then(Value::as_str).map(str::to_owned);
                                        let summary_text: String = item
                                            .get("summary")
                                            .and_then(Value::as_array)
                                            .into_iter()
                                            .flatten()
                                            .filter_map(|s| s.get("text").and_then(Value::as_str))
                                            .collect::<Vec<_>>()
                                            .join("");
                                        if let Some(last_r) = blocks.iter_mut().rev().find(|b| b["type"] == "reasoning") {
                                            if let Some(e) = enc {
                                                last_r["encryptedContent"] = json!(e);
                                            }
                                            if let Some(r) = rid {
                                                last_r["reasoningId"] = json!(r);
                                            }
                                        } else if !summary_text.is_empty() || enc.is_some() {
                                            if !summary_text.is_empty() {
                                                semantic = add_semantic(semantic, &summary_text, semantic_limit)?;
                                            }
                                            let mut b = json!({"type": "reasoning", "text": summary_text});
                                            if let Some(e) = enc {
                                                b["encryptedContent"] = json!(e);
                                            }
                                            if let Some(r) = rid {
                                                b["reasoningId"] = json!(r);
                                            }
                                            blocks.push(b);
                                        }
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
                            // Also extract output items if gateway sent non-delta completed payload
                            if text.is_empty() && calls.is_empty()
                                && let Some(out_arr) = resp.get("output").and_then(Value::as_array)
                            {
                                for (i, item) in out_arr.iter().enumerate() {
                                    match item["type"].as_str() {
                                        Some("message") => {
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
                                            let args = item["arguments"].as_str().unwrap_or("{}");
                                            semantic = add_semantic(semantic, args, semantic_limit)?;
                                            calls.insert(i as u64, CallAccum {
                                                call_id: item["call_id"].as_str().or_else(|| item["id"].as_str()).unwrap_or_default().to_owned(),
                                                name: item["name"].as_str().unwrap_or_default().to_owned(),
                                                arguments: args.to_owned(),
                                                finalized: true,
                                            });
                                        }
                                        _ => {}
                                    }
                                }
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

                            if disallow_tools && !calls.is_empty() {
                                Err(model_error("invalid-stream", false))?;
                            }

                            let mut tool_calls = Vec::with_capacity(calls.len());
                            for (_, c) in &calls {
                                if c.call_id.is_empty() || c.name.is_empty() {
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

                            // Attach any reasoning metadata recorded at item.added if not already attached
                            if let Some((rid_opt, enc_opt)) = reasoning_meta_by_idx.values().next().cloned()
                                && let Some(rblock) = blocks.iter_mut().find(|b| b["type"] == "reasoning")
                            {
                                if rblock.get("encryptedContent").is_none()
                                    && let Some(enc) = enc_opt
                                {
                                    rblock["encryptedContent"] = json!(enc);
                                }
                                if rblock.get("reasoningId").is_none()
                                    && let Some(rid) = rid_opt
                                {
                                    rblock["reasoningId"] = json!(rid);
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

        if !completed {
            Err(model_error("incomplete-stream", true))?;
        }
    };

    Ok(Box::pin(stream))
}
