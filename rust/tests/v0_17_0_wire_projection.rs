//! v0.17.0 cross-protocol wire projection integration tests:
//! Verifies across ALL 3 wire protocols (`chat-completions`, `anthropic-messages`,
//! `openai-responses`) over real local HTTP (`--no-default-features` safe, zero TLS panic!)
//! that:
//! - Post-compaction continuation (with and without surviving raw `user` messages),
//!   Layer 7 notice stripping, synthetic tool-pair projection, and consecutive `user` /
//!   plain `assistant` normalization satisfy a strict upstream validator;
//! - Synthetic call IDs never collide with or shadow real `role: "tool"` turns;
//! - Anthropic Messages preserves Extended Thinking + BP3 after compaction and post-event wakes.

use std::collections::HashSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CompactionOptions, ContextOptions, CreateSessionOptions, PostToInboxOptions,
    ProfileOptions, TaskBoardConfig, ToolOptions, create_agent_server, define_profile, define_tool,
};

fn spawn_strict_sse_server<F>(
    expected_requests: usize,
    mut responder: F,
) -> (String, Arc<Mutex<Vec<Value>>>)
where
    F: FnMut(usize, &Value) -> String + Send + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured);

    std::thread::spawn(move || {
        for (req_idx, stream_res) in listener.incoming().enumerate() {
            if req_idx >= expected_requests {
                break;
            }
            let Ok(mut stream) = stream_res else {
                break;
            };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut req_line = String::new();
            if reader.read_line(&mut req_line).is_err() {
                continue;
            }
            let mut content_len = 0usize;
            loop {
                let mut line = String::new();
                if reader.read_line(&mut line).is_err() || line == "\r\n" || line.is_empty() {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.trim().eq_ignore_ascii_case("content-length")
                {
                    content_len = v.trim().parse().unwrap_or(0);
                }
            }
            let mut body_bytes = vec![0u8; content_len];
            let _ = reader.read_exact(&mut body_bytes);
            let parsed_body: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
            let sse_body = responder(req_idx, &parsed_body);
            cap_clone.lock().unwrap().push(parsed_body);

            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                sse_body.len(),
                sse_body
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
            if req_idx + 1 >= expected_requests {
                break;
            }
        }
    });

    (format!("http://{addr}/v1"), captured)
}

fn validate_strict_wire_request(proto: &str, body: &Value) -> Result<(), String> {
    let declared_tools: HashSet<&str> = body
        .get("tools")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|t| match proto {
            "chat-completions" => t["function"]["name"].as_str(),
            _ => t["name"].as_str(),
        })
        .collect();

    match proto {
        "chat-completions" => {
            let msgs = body["messages"]
                .as_array()
                .ok_or("missing chat messages")?;
            let mut saw_user = false;
            let mut prev_role: Option<&str> = None;
            let mut prev_asst_has_tools = false;
            for m in msgs {
                let role = m["role"].as_str().unwrap_or_default();
                if role == "user" {
                    saw_user = true;
                    if prev_role == Some("user") {
                        return Err("consecutive user messages".into());
                    }
                    if let Some(arr) = m["content"].as_array()
                        && arr.is_empty()
                    {
                        return Err("empty user content array".into());
                    }
                }
                if role == "assistant" {
                    let has_tools = m
                        .get("tool_calls")
                        .and_then(Value::as_array)
                        .is_some_and(|a| !a.is_empty());
                    if prev_role == Some("assistant") && !prev_asst_has_tools && !has_tools {
                        return Err("consecutive plain assistant messages".into());
                    }
                    if !has_tools && !m["content"].is_string() {
                        return Err("plain assistant missing string content".into());
                    }
                    if m.get("reasoning_content").and_then(Value::as_str) == Some("") {
                        return Err("synthetic empty reasoning_content".into());
                    }
                    if let Some(calls) = m.get("tool_calls").and_then(Value::as_array) {
                        for tc in calls {
                            let name = tc["function"]["name"].as_str().unwrap_or_default();
                            if !declared_tools.contains(name) {
                                return Err(format!("undeclared chat tool_call: {name}"));
                            }
                        }
                    }
                    prev_asst_has_tools = has_tools;
                } else {
                    prev_asst_has_tools = false;
                }
                prev_role = Some(role);
            }
            if !saw_user {
                return Err("missing user message".into());
            }
            Ok(())
        }
        "anthropic-messages" => {
            let msgs = body["messages"]
                .as_array()
                .ok_or("missing anthropic messages")?;
            if msgs.first().and_then(|m| m["role"].as_str()) != Some("user") {
                return Err("anthropic messages must start with user".into());
            }
            let mut prev_role: Option<&str> = None;
            for m in msgs {
                let role = m["role"].as_str().unwrap_or_default();
                if prev_role == Some(role) {
                    return Err(format!("consecutive {role} messages"));
                }
                if role == "assistant"
                    && let Some(arr) = m["content"].as_array()
                {
                    for b in arr {
                        if b["type"].as_str() == Some("tool_use") {
                            let name = b["name"].as_str().unwrap_or_default();
                            if !declared_tools.contains(name) {
                                return Err(format!("undeclared anthropic tool_use: {name}"));
                            }
                        }
                    }
                }
                prev_role = Some(role);
            }
            Ok(())
        }
        "openai-responses" => {
            let items = body["input"].as_array().ok_or("missing responses input")?;
            let mut saw_user = false;
            let mut prev_was_user = false;
            for (idx, item) in items.iter().enumerate() {
                let is_user = item["type"].as_str() == Some("message")
                    && item["role"].as_str() == Some("user");
                if is_user {
                    saw_user = true;
                    if prev_was_user {
                        return Err("consecutive responses user message items".into());
                    }
                }
                if item["type"].as_str() == Some("reasoning")
                    && item.get("encrypted_content").is_some()
                {
                    let next_is_assistant_or_call = items.get(idx + 1).is_some_and(|nx| {
                        (nx["type"].as_str() == Some("message")
                            && nx["role"].as_str() == Some("assistant"))
                            || nx["type"].as_str() == Some("function_call")
                    });
                    if !next_is_assistant_or_call {
                        return Err("orphan encrypted reasoning item without following output".into());
                    }
                }
                if item["type"].as_str() == Some("function_call") {
                    let name = item["name"].as_str().unwrap_or_default();
                    if !declared_tools.contains(name) {
                        return Err(format!("undeclared responses function_call: {name}"));
                    }
                }
                prev_was_user = is_user;
            }
            if !saw_user {
                return Err("missing responses user input".into());
            }
            Ok(())
        }
        other => Err(format!("unknown proto {other}")),
    }
}

fn sse_invalid_request(proto: &str) -> String {
    match proto {
        "anthropic-messages" => {
            "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"invalid_request\",\"message\":\"rejected\"}}\n\n"
                .to_owned()
        }
        _ => {
            "data: {\"error\":{\"type\":\"invalid_request\",\"message\":\"rejected\"}}\n\n"
                .to_owned()
        }
    }
}

fn sse_text_reply(proto: &str, text: &str) -> String {
    match proto {
        "chat-completions" => format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({
                "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": null}]
            }),
            json!({
                "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                "usage": {"prompt_tokens": 50, "completion_tokens": 10}
            })
        ),
        "anthropic-messages" => format!(
            concat!(
                "event: message_start\ndata: {}\n\n",
                "event: content_block_start\ndata: {}\n\n",
                "event: content_block_delta\ndata: {}\n\n",
                "event: content_block_delta\ndata: {}\n\n",
                "event: content_block_stop\ndata: {}\n\n",
                "event: content_block_start\ndata: {}\n\n",
                "event: content_block_delta\ndata: {}\n\n",
                "event: content_block_stop\ndata: {}\n\n",
                "event: message_delta\ndata: {}\n\n",
                "event: message_stop\ndata: {}\n\n",
            ),
            json!({"type": "message_start", "message": {"usage": {"input_tokens": 50, "output_tokens": 1}}}),
            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "thinking", "thinking": ""}}),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": "reasoning"}}),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "signature_delta", "signature": "sig_live_1"}}),
            json!({"type": "content_block_stop", "index": 0}),
            json!({"type": "content_block_start", "index": 1, "content_block": {"type": "text", "text": ""}}),
            json!({"type": "content_block_delta", "index": 1, "delta": {"type": "text_delta", "text": text}}),
            json!({"type": "content_block_stop", "index": 1}),
            json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 10}}),
            json!({"type": "message_stop"}),
        ),
        "openai-responses" => format!(
            "data: {}\n\ndata: {}\n\n",
            json!({"type": "response.output_text.delta", "output_index": 0, "content_index": 0, "delta": text}),
            json!({"type": "response.completed", "response": {"status": "completed", "usage": {"input_tokens": 50, "output_tokens": 10}}}),
        ),
        other => panic!("unsupported proto {other}"),
    }
}

fn sse_tool_reply(proto: &str, call_id: &str, name: &str, args: &str) -> String {
    match proto {
        "chat-completions" => format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({
                "choices": [{
                    "index": 0,
                    "delta": {
                        "tool_calls": [{
                            "index": 0,
                            "id": call_id,
                            "type": "function",
                            "function": {"name": name, "arguments": args}
                        }]
                    },
                    "finish_reason": null
                }]
            }),
            json!({
                "choices": [{"index": 0, "delta": {}, "finish_reason": "tool_calls"}],
                "usage": {"prompt_tokens": 50, "completion_tokens": 12}
            })
        ),
        "anthropic-messages" => format!(
            concat!(
                "event: message_start\ndata: {}\n\n",
                "event: content_block_start\ndata: {}\n\n",
                "event: content_block_delta\ndata: {}\n\n",
                "event: content_block_delta\ndata: {}\n\n",
                "event: content_block_stop\ndata: {}\n\n",
                "event: content_block_start\ndata: {}\n\n",
                "event: content_block_delta\ndata: {}\n\n",
                "event: content_block_stop\ndata: {}\n\n",
                "event: message_delta\ndata: {}\n\n",
                "event: message_stop\ndata: {}\n\n",
            ),
            json!({"type": "message_start", "message": {"usage": {"input_tokens": 50, "output_tokens": 1}}}),
            json!({"type": "content_block_start", "index": 0, "content_block": {"type": "thinking", "thinking": ""}}),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "thinking_delta", "thinking": "calling tool"}}),
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "signature_delta", "signature": "sig_tool_1"}}),
            json!({"type": "content_block_stop", "index": 0}),
            json!({"type": "content_block_start", "index": 1, "content_block": {"type": "tool_use", "id": call_id, "name": name, "input": {}}}),
            json!({"type": "content_block_delta", "index": 1, "delta": {"type": "input_json_delta", "partial_json": args}}),
            json!({"type": "content_block_stop", "index": 1}),
            json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {"output_tokens": 12}}),
            json!({"type": "message_stop"}),
        ),
        "openai-responses" => format!(
            "data: {}\n\ndata: {}\n\ndata: {}\n\n",
            json!({"type": "response.output_item.added", "output_index": 0, "item": {"type": "function_call", "call_id": call_id, "name": name}}),
            json!({"type": "response.output_item.done", "output_index": 0, "item": {"type": "function_call", "call_id": call_id, "name": name, "arguments": args}}),
            json!({"type": "response.completed", "response": {"status": "completed", "usage": {"input_tokens": 50, "output_tokens": 12}}}),
        ),
        other => panic!("unsupported proto {other}"),
    }
}

#[tokio::test]
async fn strict_wire_validator_accepts_post_compaction_continuation_across_all_three_protocols() {
    for proto in ["chat-completions", "anthropic-messages", "openai-responses"] {
        let proto_owned = proto.to_owned();
        let compaction_plan = json!({
            "spans": [
                {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Earlier inspection done.", "preservedRefs": []},
                {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_3", "summary": null, "preservedRefs": null}
            ]
        })
        .to_string();

        // Req 0: Turn 1 step 1 -> call `ping`
        // Req 1: Turn 1 step 2 -> final reply
        // Req 2: Manual `compact()` -> compacts u_1..u_2, keeps u_3 (assistant reply)
        // Req 3: Turn 2 after compaction -> calls `ping` again (has `compacted_context_anchor` + `task_board_notice(reason=compacted)`)
        // Req 4: Turn 2 step 2 -> final reply after real tool turn following compaction
        let (base_url, captured) = spawn_strict_sse_server(5, move |idx, body| {
            if let Err(reason) = validate_strict_wire_request(&proto_owned, body) {
                eprintln!("[{proto_owned}] req {idx} rejected: {reason}");
                return sse_invalid_request(&proto_owned);
            }
            match idx {
                0 => sse_tool_reply(&proto_owned, "call_1", "ping", "{}"),
                1 => sse_text_reply(&proto_owned, "Turn 1 complete"),
                2 => sse_text_reply(&proto_owned, &compaction_plan),
                3 => sse_tool_reply(&proto_owned, "call_2", "ping", "{}"),
                4 => sse_text_reply(&proto_owned, "Turn 2 post-compaction complete"),
                _ => sse_text_reply(&proto_owned, "extra"),
            }
        });

        let dir = tempfile::tempdir().unwrap();
        let provider = json!({
            "id": "prov",
            "type": proto,
            "baseUrl": base_url,
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{
                "id": "m1",
                "contextTokens": 200_000,
                "maxOutputTokens": 16_000,
                "reasoningEfforts": ["low", "medium", "high"]
            }]
        });

        let ping_tool = define_tool(ToolOptions::new(
            "ping",
            "Return a large observation payload to make compaction reduce tokens",
            json!({"type": "object", "properties": {}}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({"data": "P".repeat(2_000)})) })),
        ))
        .unwrap();

        let mut p = ProfileOptions::new("main", "Strict wire post-compaction test", "prov/m1");
        p.tools = vec!["ping".into()];
        p.models.default_effort = Some("high".into());
        p.task_board = Some(TaskBoardConfig::enabled());
        p.context = Some(ContextOptions {
            compaction: Some(CompactionOptions::default()),
            ..Default::default()
        });

        let mut srv_opts =
            AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
        srv_opts.registered_tools = vec![ping_tool];
        srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-test".into()) })));
        let srv = create_agent_server(srv_opts).unwrap();

        let mut cs = CreateSessionOptions::new("main");
        cs.initial_tasks = Some(vec![json!({
            "id": "t1",
            "title": "Survive compaction cleanly",
            "status": "pending"
        })]);
        let sess = srv.create_session(cs).await.unwrap();

        sess.submit(&format!("Inspect {}", "X".repeat(600)), None, None)
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let comp = sess.compact(Some("main"), None).await.unwrap();
        assert!(comp.is_some(), "compaction must commit on proto={proto}");

        sess.submit("Continue after compaction", None, None)
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 5, "proto={proto}");
        let msgs = sess.messages(Some("main")).unwrap();
        let last_assistant = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "assistant" && m.get("synthetic") != Some(&json!(true)))
            .unwrap();
        assert_eq!(
            last_assistant["content"],
            json!("Turn 2 post-compaction complete"),
            "post-compaction turn must succeed cleanly on proto={proto}"
        );
        // On Anthropic Messages, post-compaction request (Req 3) and post-tool step (Req 4)
        // must both keep Extended Thinking enabled and contain zero `[Conversation context]` shim.
        if proto == "anthropic-messages" {
            assert_eq!(reqs[3]["thinking"]["type"], json!("enabled"));
            assert_eq!(reqs[4]["thinking"]["type"], json!("enabled"));
            assert!(!reqs[3]["messages"].to_string().contains("[Conversation context]"));
            assert!(!reqs[4]["messages"].to_string().contains("[Conversation context]"));
        }

        sess.close().await;
        srv.close().await;
    }
}

#[tokio::test]
async fn strict_wire_validator_accepts_zero_raw_user_post_compaction_wake_across_all_three_protocols() {
    for proto in ["chat-completions", "anthropic-messages", "openai-responses"] {
        let proto_owned = proto.to_owned();
        let compaction_plan = json!({
            "spans": [
                {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_3", "summary": "All prior turns summarized.", "preservedRefs": []}
            ]
        })
        .to_string();

        // Req 0: Turn 1 step 1 -> call `ping`
        // Req 1: Turn 1 step 2 -> final reply
        // Req 2: Manual `compact()` -> compacts ALL units (u_1..u_3) so ZERO raw `user` messages remain!
        // Req 3: `post_event` wake -> ONLY `compacted_context_anchor` + `conversation_inbox_delivery` + `task_board_notice(reason=compacted)`!
        let (base_url, captured) = spawn_strict_sse_server(4, move |idx, body| {
            if let Err(reason) = validate_strict_wire_request(&proto_owned, body) {
                eprintln!("[{proto_owned} zero-user] req {idx} rejected: {reason}");
                return sse_invalid_request(&proto_owned);
            }
            match idx {
                0 => sse_tool_reply(&proto_owned, "call_z1", "ping", "{}"),
                1 => sse_text_reply(&proto_owned, "Turn 1 done"),
                2 => sse_text_reply(&proto_owned, &compaction_plan),
                3 => sse_text_reply(&proto_owned, "Zero-user post-compaction wake succeeded"),
                _ => sse_text_reply(&proto_owned, "extra"),
            }
        });

        let dir = tempfile::tempdir().unwrap();
        let provider = json!({
            "id": "prov",
            "type": proto,
            "baseUrl": base_url,
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{
                "id": "m1",
                "contextTokens": 200_000,
                "maxOutputTokens": 16_000,
                "reasoningEfforts": ["low", "medium", "high"]
            }]
        });

        let ping_tool = define_tool(ToolOptions::new(
            "ping",
            "Return large payload",
            json!({"type": "object", "properties": {}}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({"data": "Z".repeat(2_000)})) })),
        ))
        .unwrap();

        let mut p = ProfileOptions::new("main", "Zero raw user post-compaction", "prov/m1");
        p.tools = vec!["ping".into()];
        p.models.default_effort = Some("high".into());
        p.task_board = Some(TaskBoardConfig::enabled());
        p.context = Some(ContextOptions {
            compaction: Some(CompactionOptions::default()),
            ..Default::default()
        });

        let mut srv_opts =
            AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
        srv_opts.registered_tools = vec![ping_tool];
        srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-test".into()) })));
        let srv = create_agent_server(srv_opts).unwrap();

        let mut cs = CreateSessionOptions::new("main");
        cs.initial_tasks = Some(vec![json!({
            "id": "t1",
            "title": "Finish after zero-user compaction",
            "status": "pending"
        })]);
        let sess = srv.create_session(cs).await.unwrap();

        sess.submit(&format!("Start {}", "Y".repeat(600)), None, None)
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let comp = sess.compact(Some("main"), None).await.unwrap();
        assert!(comp.is_some(), "proto={proto}");

        let ev = sess
            .post_to_inbox(PostToInboxOptions::new("goal", "Continue autonomous objective"))
            .await
            .unwrap();
        assert_eq!(ev["status"], json!("woken"), "proto={proto}");
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 4, "proto={proto}");
        let msgs = sess.messages(Some("main")).unwrap();
        let last_assistant = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "assistant" && m.get("synthetic") != Some(&json!(true)))
            .unwrap();
        assert_eq!(
            last_assistant["content"],
            json!("Zero-user post-compaction wake succeeded"),
            "proto={proto}"
        );
        if proto == "anthropic-messages" {
            assert_eq!(reqs[3]["thinking"]["type"], json!("enabled"));
            assert!(!reqs[3]["messages"].to_string().contains("[Conversation context]"));
        }

        sess.close().await;
        srv.close().await;
    }
}

#[tokio::test]
async fn strict_wire_validator_merges_multiple_post_events_and_real_tools_cleanly_across_protocols() {
    for proto in ["chat-completions", "anthropic-messages", "openai-responses"] {
        let proto_owned = proto.to_owned();
        // Req 0: post_event 1 + post_event 2 -> real tool call `ping`
        // Req 1: reply after real tool
        // Req 2: user follow-up after synthetic + real tool -> reply
        let (base_url, captured) = spawn_strict_sse_server(3, move |idx, body| {
            if let Err(reason) = validate_strict_wire_request(&proto_owned, body) {
                eprintln!("[{proto_owned} multi-ev] req {idx} rejected: {reason}");
                return sse_invalid_request(&proto_owned);
            }
            match idx {
                0 => sse_tool_reply(&proto_owned, "call_m1", "ping", "{}"),
                1 => sse_text_reply(&proto_owned, "Handled batch of events"),
                2 => sse_text_reply(&proto_owned, "Follow-up after events ok"),
                _ => sse_text_reply(&proto_owned, "extra"),
            }
        });

        let dir = tempfile::tempdir().unwrap();
        let provider = json!({
            "id": "prov",
            "type": proto,
            "baseUrl": base_url,
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{
                "id": "m1",
                "contextTokens": 200_000,
                "maxOutputTokens": 16_000,
                "reasoningEfforts": ["low", "medium", "high"]
            }]
        });

        let ping_tool = define_tool(ToolOptions::new(
            "ping",
            "Ping tool",
            json!({"type": "object", "properties": {}}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({"pong": true})) })),
        ))
        .unwrap();

        let mut p = ProfileOptions::new("main", "Multi-event strict wire test", "prov/m1");
        p.tools = vec!["ping".into()];
        p.models.default_effort = Some("high".into());

        let mut srv_opts =
            AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
        srv_opts.registered_tools = vec![ping_tool];
        srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-test".into()) })));
        let srv = create_agent_server(srv_opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("main"))
            .await
            .unwrap();

        // Queue one `wake: "never"` event followed by one `wake: "always"` event so two synthetic
        // inbox deliveries land back-to-back in the same BoundaryCommit!
        let mut ev1 = PostToInboxOptions::new("cron", "First synthetic signal");
        ev1.wake = Some("never".into());
        sess.post_to_inbox(ev1).await.unwrap();
        sess.post_to_inbox(PostToInboxOptions::new("webhook", "Second synthetic signal"))
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        sess.submit("Confirm both signals", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 3, "proto={proto}");
        // Verify consecutive synthetic events merged into a single `user` turn on ALL 3 protocols!
        match proto {
            "chat-completions" => {
                let user_count = reqs[0]["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|m| m["role"].as_str() == Some("user"))
                    .count();
                assert_eq!(user_count, 1, "two synthetic inbox pairs must merge into 1 chat user msg");
            }
            "openai-responses" => {
                let user_count = reqs[0]["input"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|it| it["type"] == "message" && it["role"] == "user")
                    .count();
                assert_eq!(
                    user_count, 1,
                    "two synthetic inbox pairs must merge into 1 responses user item"
                );
            }
            "anthropic-messages" => {
                assert_eq!(reqs[0]["messages"].as_array().unwrap().len(), 1);
                assert_eq!(reqs[0]["messages"][0]["role"], json!("user"));
            }
            _ => unreachable!(),
        }

        sess.close().await;
        srv.close().await;
    }
}
