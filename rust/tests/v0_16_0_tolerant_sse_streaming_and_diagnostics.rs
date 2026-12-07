//! v0.16.0 (`model-catalog@0.8.0` + `session-service@0.14.0`) real HTTP/SSE integration,
//! relay compatibility, strictness guards, and prose-free `invalid-stream` `details.reason` tests.

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CreateSessionOptions, DefaultProtocol, ModelRetryOptions, ModelStream,
    ProfileLimits, ProfileOptions, Protocol, Result, ToolOptions, create_agent_server,
    define_profile, define_tool,
};

const SECRET: &str = "sk-test-secret-must-never-leak";
const PROSE_LEAK: &str = "UPSTREAM_PROSE_SENSITIVE_MARKER";

struct RawHttpReply {
    status: u16,
    content_type: &'static str,
    headers: Vec<(&'static str, &'static str)>,
    chunks: Vec<Vec<u8>>,
}

impl RawHttpReply {
    fn sse(body: impl Into<Vec<u8>>) -> Self {
        Self {
            status: 200,
            content_type: "text/event-stream; charset=utf-8",
            headers: vec![],
            chunks: vec![body.into()],
        }
    }

    fn sse_chunks(chunks: Vec<Vec<u8>>) -> Self {
        Self {
            status: 200,
            content_type: "text/event-stream",
            headers: vec![],
            chunks,
        }
    }

    fn status(
        status: u16,
        content_type: &'static str,
        headers: Vec<(&'static str, &'static str)>,
        body: impl Into<Vec<u8>>,
    ) -> Self {
        Self {
            status,
            content_type,
            headers,
            chunks: vec![body.into()],
        }
    }
}

struct MockHttpServer {
    base_url: String,
    _handle: std::thread::JoinHandle<()>,
}

impl MockHttpServer {
    fn start(replies: Vec<RawHttpReply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        let queue = Arc::new(Mutex::new(VecDeque::from(replies)));
        let q = Arc::clone(&queue);
        let handle = std::thread::spawn(move || {
            let started = Instant::now();
            loop {
                if q.lock().unwrap().is_empty() {
                    break;
                }
                match listener.accept() {
                    Ok((mut socket, _)) => {
                        let _ = socket.set_nonblocking(false);
                        let _ = socket.set_read_timeout(Some(Duration::from_secs(5)));
                        let _ = socket.set_write_timeout(Some(Duration::from_secs(5)));
                        // Drain request headers + body
                        let mut req_buf = Vec::new();
                        let mut header_end = None;
                        let mut content_len = 0usize;
                        loop {
                            let mut tmp = [0u8; 4096];
                            match socket.read(&mut tmp) {
                                Ok(0) | Err(_) => break,
                                Ok(n) => req_buf.extend_from_slice(&tmp[..n]),
                            }
                            if header_end.is_none()
                                && let Some(pos) =
                                    req_buf.windows(4).position(|w| w == b"\r\n\r\n")
                            {
                                header_end = Some(pos + 4);
                                let hdr_str = String::from_utf8_lossy(&req_buf[..pos]);
                                for line in hdr_str.lines() {
                                    if let Some((k, v)) = line.split_once(':')
                                        && k.trim().eq_ignore_ascii_case("content-length")
                                    {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                            if let Some(end) = header_end
                                && req_buf.len() >= end + content_len
                            {
                                break;
                            }
                        }

                        let Some(reply) = q.lock().unwrap().pop_front() else {
                            break;
                        };
                        let total_len: usize = reply.chunks.iter().map(Vec::len).sum();
                        let mut head = format!(
                            "HTTP/1.1 {status} OK\r\nContent-Type: {ct}\r\nContent-Length: {total_len}\r\n",
                            status = reply.status,
                            ct = reply.content_type
                        );
                        for (k, v) in &reply.headers {
                            head.push_str(&format!("{k}: {v}\r\n"));
                        }
                        head.push_str("Connection: close\r\n\r\n");
                        if socket.write_all(head.as_bytes()).is_err() {
                            continue;
                        }
                        for chunk in &reply.chunks {
                            if socket.write_all(chunk).is_err() {
                                break;
                            }
                            let _ = socket.flush();
                            if reply.chunks.len() > 1 {
                                std::thread::sleep(Duration::from_millis(2));
                            }
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        if started.elapsed() > Duration::from_secs(30) {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(2));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            base_url,
            _handle: handle,
        }
    }
}

async fn pull_stream(mut stream: ModelStream) -> (Vec<Value>, Option<solaris_agent::Error>) {
    let mut events = Vec::new();
    let mut err = None;
    while let Some(item) = stream.next().await {
        match item {
            Ok(ev) => events.push(ev),
            Err(e) => {
                err = Some(e);
                break;
            }
        }
    }
    (events, err)
}

fn provider_json(kind: &str, base_url: &str) -> Value {
    json!({
        "id": "prov",
        "type": kind,
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{
            "id": "m1",
            "contextTokens": 65536,
            "maxOutputTokens": 4096,
            "reasoningEfforts": ["low", "medium", "high"]
        }]
    })
}

fn chat_request(base_url: &str, tool_choice: Option<&str>) -> Value {
    let mut payload = json!({
        "model": "m1",
        "messages": [{"role": "user", "content": "hi"}],
        "maxOutputTokens": 128,
        "tools": [{"name": "ping", "description": "ping", "parameters": {"type": "object"}}]
    });
    if let Some(tc) = tool_choice {
        payload["toolChoice"] = json!(tc);
    }
    json!({
        "provider": provider_json("chat-completions", base_url),
        "secret": SECRET,
        "payload": payload
    })
}

fn responses_request(base_url: &str, tool_choice: Option<&str>) -> Value {
    let mut payload = json!({
        "model": "m1",
        "messages": [{"role": "user", "content": "hi"}],
        "maxOutputTokens": 128,
        "tools": [{"name": "ping", "description": "ping", "parameters": {"type": "object"}}]
    });
    if let Some(tc) = tool_choice {
        payload["toolChoice"] = json!(tc);
    }
    json!({
        "provider": provider_json("openai-responses", base_url),
        "secret": SECRET,
        "payload": payload
    })
}

fn anthropic_request(base_url: &str, tool_choice: Option<&str>) -> Value {
    let mut payload = json!({
        "model": "m1",
        "messages": [{"role": "user", "content": "hi"}],
        "maxOutputTokens": 128,
        "tools": [{"name": "ping", "description": "ping", "parameters": {"type": "object"}}]
    });
    if let Some(tc) = tool_choice {
        payload["toolChoice"] = json!(tc);
    }
    json!({
        "provider": provider_json("anthropic-messages", base_url),
        "secret": SECRET,
        "payload": payload
    })
}

// ==================== 1. Chat Completions Relay Tolerance + Strictness ====================

#[tokio::test]
async fn chat_completions_handles_bom_cr_splits_null_fields_repeat_ids_no_done_and_usage_aliases() {
    let f1 = json!({
        "error": null,
        "choices": [
            {"index": 1, "delta": {"content": "secondary-ignored"}},
            {
                "index": 0.0,
                "delta": {
                    "reasoning_content": "step1 ",
                    "reasoning": {"ignored_object": true},
                    "content": [
                        {"type": "thinking", "thinking": "step2"},
                        {"type": "text", "text": "hello "}
                    ],
                    "tool_calls": null,
                    "function_call": null
                },
                "finish_reason": ""
            }
        ]
    });
    let f2 = json!({
        "choices": [{
            "index": 0,
            "delta": null,
            "message": {
                "reasoning_content": "",
                "reasoning": " step3",
                "content": "世界",
                "tool_calls": [
                    {"index": 0.0, "id": "call_1", "type": null, "function": {"name": "ping", "arguments": "{\"a\":"}},
                    {"index": 0, "id": "call_1", "type": "", "function": {"name": "ping", "arguments": "1}"}},
                    {"id": "call_2", "type": "function", "function": {"name": "ping", "arguments": null}}
                ]
            },
            "finish_reason": "tool_calls"
        }]
    });
    let f3 = json!({
        "usage": null,
        "x_groq": {
            "usage": {
                "prompt_tokens": 120.0,
                "completion_tokens": 15,
                "prompt_tokens_details": "not-an-object",
                "prompt_cache_hit_tokens": 80,
                "cache_creation_input_tokens": 10,
                "completion_tokens_details": {"reasoning_tokens": 6}
            }
        }
    });

    // Split UTF-8 BOM [0xEF, 0xBB, 0xBF] across chunks, use bare \r\r and \r\n\n,
    // split multibyte UTF-8 "世界" mid-character across TCP chunks, and omit [DONE]!
    let mut body_rest = Vec::new();
    body_rest.extend_from_slice(b": keep-alive\r\n");
    body_rest.extend_from_slice(format!("data: {f1}\r\r").as_bytes());
    body_rest.extend_from_slice(format!("data: {f2}\r\n\n").as_bytes());
    body_rest.extend_from_slice(format!("data: {f3}\n").as_bytes()); // whole-line EOF without blank line or [DONE]!
    let split_mid = body_rest
        .windows(3)
        .position(|w| w == "世".as_bytes())
        .expect("utf8 char present")
        + 1;
    let chunks = vec![
        vec![0xEF],
        vec![0xBB],
        vec![0xBF],
        body_rest[..split_mid].to_vec(),
        body_rest[split_mid..].to_vec(),
    ];

    let server = MockHttpServer::start(vec![RawHttpReply::sse_chunks(chunks)]);
    let proto = DefaultProtocol::new();
    let stream = proto
        .stream(chat_request(&server.base_url, None))
        .await
        .expect("stream opens");
    let (events, err) = pull_stream(stream).await;
    assert!(err.is_none(), "unexpected error: {err:?}");

    let res = events.last().expect("result event");
    assert_eq!(res["type"], "result");
    assert_eq!(res["stop"], "tools");
    assert_eq!(res["text"], "hello 世界");
    assert_eq!(
        res["toolCalls"],
        json!([
            {"id": "call_1", "name": "ping", "arguments": "{\"a\":1}"},
            {"id": "call_2", "name": "ping", "arguments": "{}"}
        ])
    );
    assert_eq!(
        res["usage"],
        json!({"input": 120, "output": 15, "cacheRead": 80, "cacheWrite": 10, "reasoning": 6})
    );
}

#[tokio::test]
async fn chat_completions_strict_guards_and_turns_persistence_of_invalid_stream_reason() {
    // 1. Conflicting tool identity, disallowed tool call on toolChoice=none, truncated tail after [DONE]
    let conflict_body = format!(
        "data: {}\n\ndata: [DONE]\n\n",
        json!({
            "choices": [{
                "index": 0,
                "delta": {"tool_calls": [
                    {"index": 0, "id": "c1", "function": {"name": "ping"}},
                    {"index": 0, "id": "c2", "function": {"name": "ping"}}
                ]},
                "finish_reason": "tool_calls"
            }]
        })
    );
    let disallowed_body = format!(
        "data: {}\n\ndata: [DONE]\n\n",
        json!({
            "choices": [{
                "index": 0,
                "delta": {"tool_calls": [{"index": 0, "id": "c1", "function": {"name": "ping", "arguments": "{}"}}]},
                "finish_reason": "length"
            }]
        })
    );
    let truncated_after_done = format!(
        "data: {}\n\ndata: [DONE]\n\ndata: {{\"half",
        json!({"choices": [{"index": 0, "delta": {"content": "ok"}, "finish_reason": "stop"}]})
    );
    let bad_delta_for_session = format!(
        "data: {}\n\ndata: [DONE]\n\n",
        json!({"choices": [{"index": 0, "delta": format!("bad {PROSE_LEAK} {SECRET}"), "finish_reason": "stop"}]})
    );

    let mock = MockHttpServer::start(vec![
        RawHttpReply::sse(conflict_body),
        RawHttpReply::sse(disallowed_body),
        RawHttpReply::sse(truncated_after_done),
        RawHttpReply::sse(bad_delta_for_session),
    ]);
    let proto = DefaultProtocol::new();

    // Conflicting tool identity -> invalid-stream { reason: "conflicting-tool-identity" }
    let s1 = proto.stream(chat_request(&mock.base_url, None)).await.unwrap();
    let (ev1, err1) = pull_stream(s1).await;
    assert!(ev1.iter().all(|e| e["type"] != "result"));
    let err1 = err1.expect("conflict fails");
    assert_eq!(err1.code, "invalid-stream");
    assert_eq!(err1.to_string(), "invalid-stream");
    assert!(!err1.retryable);
    assert_eq!(
        err1.details,
        Some(json!({"reason": "conflicting-tool-identity"}))
    );

    // toolChoice: "none" rejects BEFORE length clears tool calls
    let s2 = proto
        .stream(chat_request(&mock.base_url, Some("none")))
        .await
        .unwrap();
    let (_, err2) = pull_stream(s2).await;
    let err2 = err2.expect("disallowed fails");
    assert_eq!(err2.code, "invalid-stream");
    assert_eq!(err2.details, Some(json!({"reason": "disallowed-tool-call"})));

    // Truncated mid-line tail after [DONE] -> incomplete-stream WITHOUT premature result!
    let s3 = proto.stream(chat_request(&mock.base_url, None)).await.unwrap();
    let (ev3, err3) = pull_stream(s3).await;
    assert!(
        ev3.iter().all(|e| e["type"] != "result"),
        "result MUST NOT leak before EOF check"
    );
    let err3 = err3.expect("truncated tail fails");
    assert_eq!(err3.code, "incomplete-stream");
    assert!(err3.retryable);
    assert!(err3.details.as_ref().unwrap()["elapsedMs"].is_u64());
    assert!(err3.details.as_ref().unwrap()["bytes"].is_u64());

    // End-to-end AgentServer + Session: `turns()` & `journal.jsonl` persist `{reason: "invalid-delta"}`
    // with `retryable: false` and ZERO upstream prose/secret leak!
    let dir = tempfile::tempdir().unwrap();
    let sid = uuid::Uuid::new_v4().to_string();
    let mut profile = ProfileOptions::new("gen", "Answer", "prov/m1");
    profile.limits = ProfileLimits {
        model_retry: Some(ModelRetryOptions {
            max_attempts: Some(1),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(profile).unwrap()],
        vec![provider_json("chat-completions", &mock.base_url)],
    );
    opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok(SECRET.to_owned()) })));
    let server = create_agent_server(opts).unwrap();
    let mut s_opts = CreateSessionOptions::new("gen");
    s_opts.session_id = Some(sid.clone());
    let session = server.create_session(s_opts).await.unwrap();
    session.submit("hello", None, Some("r1")).await.unwrap();
    session.when_idle(Some(Duration::from_secs(10))).await.unwrap();

    let turns = session.turns(Some("main")).unwrap();
    let last_turn = turns.last().unwrap();
    assert_eq!(last_turn["status"], "failed");
    assert_eq!(last_turn["code"], "invalid-stream");
    assert_eq!(last_turn["retryable"], false);
    assert_eq!(last_turn["details"], json!({"reason": "invalid-delta"}));
    assert_eq!(
        last_turn["error"],
        json!({
            "code": "invalid-stream",
            "message": "invalid-stream",
            "details": {"reason": "invalid-delta"}
        })
    );

    let journal = std::fs::read_to_string(dir.path().join("sessions").join(&sid).join("journal.jsonl"))
        .unwrap();
    assert!(!journal.contains(PROSE_LEAK));
    assert!(!journal.contains(SECRET));
    assert!(journal.contains("\"reason\":\"invalid-delta\""));

    server.close().await;
}

// ==================== 2. OpenAI Responses Real HTTP SSE ====================

#[tokio::test]
async fn openai_responses_handles_nulls_dedup_deferred_separator_failed_completed_and_incomplete() {
    // Reply 1: happy tolerant stream with error:null, delta:null, deferred \n\n summary separator,
    // output_text.done fallback, distinct item.id vs call_id, empty arguments.delta preserving init args,
    // post-completed [DONE]
    let ok_sse = [
        format!("data: {}\n\n", json!({"type": "response.output_text.delta", "error": null, "delta": null})),
        format!("data: {}\n\n", json!({"type": "response.output_item.added", "output_index": 0, "item": {"type": "reasoning", "id": "rs_1"}})),
        format!("data: {}\n\n", json!({"type": "response.reasoning_summary_text.delta", "output_index": 0, "delta": "First"})),
        format!("data: {}\n\n", json!({"type": "response.reasoning_summary_part.added", "output_index": 0})),
        format!("data: {}\n\n", json!({"type": "response.reasoning_summary_text.delta", "output_index": 0, "delta": "Second"})),
        format!("data: {}\n\n", json!({"type": "response.reasoning_summary_part.added", "output_index": 0})),
        format!("data: {}\n\n", json!({"type": "response.output_text.done", "output_index": 1, "content_index": 0, "text": "FallbackText"})),
        format!("data: {}\n\n", json!({"type": "response.output_item.added", "output_index": 2, "item": {"type": "function_call", "id": "fc_item_1", "call_id": "call_abc", "name": "ping", "arguments": "{\"ok\":true}"}})),
        format!("data: {}\n\n", json!({"type": "response.function_call_arguments.delta", "output_index": 2, "delta": ""})),
        format!("data: {}\n\n", json!({"type": "response.output_item.done", "output_index": 2, "item": {"type": "function_call", "id": "fc_item_1", "call_id": "call_abc", "name": "ping", "arguments": "{\"ok\":true}"}})),
        format!("data: {}\n\n", json!({"type": "response.completed", "response": {"status": "completed", "output": [{"type": "message", "id": "msg_1", "content": [{"type": "output_text", "text": "FallbackText"}]}], "usage": {"input_tokens": 40, "output_tokens": 12, "input_tokens_details": {"cached_tokens": 10, "cache_write_tokens": 5}}}})),
        "data: [DONE]\n\n".to_owned(),
    ]
    .concat();

    // Reply 2: response.completed with status: "failed" + rate_limit error
    let failed_completed = format!(
        "data: {}\n\n",
        json!({
            "type": "response.completed",
            "response": {
                "status": "failed",
                "usage": {"input_tokens": 15},
                "error": {"code": "rate_limit_exceeded", "message": PROSE_LEAK}
            }
        })
    );

    // Reply 3: sparse response.failed without error object -> model-error {upstream: {type: "response_failed"}}
    let sparse_failed = format!(
        "data: {}\n\n",
        json!({"type": "response.failed", "response": {"status": "failed"}})
    );

    // Reply 4: response.incomplete missing incomplete_details -> stop: "length"
    let incomplete_no_details = format!(
        "data: {}\n\n",
        json!({"type": "response.incomplete", "response": {"status": "incomplete"}})
    );

    let mock = MockHttpServer::start(vec![
        RawHttpReply::sse(ok_sse),
        RawHttpReply::sse(failed_completed),
        RawHttpReply::sse(sparse_failed),
        RawHttpReply::sse(incomplete_no_details),
    ]);
    let proto = DefaultProtocol::new();

    // 1. Tolerant happy path
    let (evs, err) = pull_stream(
        proto
            .stream(responses_request(&mock.base_url, None))
            .await
            .unwrap(),
    )
    .await;
    assert!(err.is_none(), "{err:?}");
    let r_deltas: String = evs
        .iter()
        .filter(|e| e["type"] == "delta" && e["kind"] == "reasoning")
        .filter_map(|e| e["text"].as_str())
        .collect();
    assert_eq!(r_deltas, "First\n\nSecond");
    let res = evs.last().unwrap();
    assert_eq!(res["stop"], "tools");
    assert_eq!(res["text"], "FallbackText");
    assert_eq!(res["blocks"][0]["text"], "First\n\nSecond");
    assert_eq!(
        res["toolCalls"],
        json!([{"id": "call_abc", "name": "ping", "arguments": "{\"ok\":true}"}])
    );
    assert_eq!(
        res["usage"],
        json!({"input": 40, "output": 12, "cacheRead": 10, "cacheWrite": 5})
    );

    // 2. response.completed status == "failed" yields usage then classifies rate-limit
    let (evs2, err2) = pull_stream(
        proto
            .stream(responses_request(&mock.base_url, None))
            .await
            .unwrap(),
    )
    .await;
    assert_eq!(evs2.len(), 1);
    assert_eq!(evs2[0]["type"], "usage");
    let err2 = err2.expect("failed completed");
    assert_eq!(err2.code, "rate-limit");
    assert!(err2.retryable);
    assert_eq!(
        err2.details,
        Some(json!({"upstream": {"code": "rate_limit_exceeded", "message": PROSE_LEAK}}))
    );

    // 3. Sparse response.failed
    let (_, err3) = pull_stream(
        proto
            .stream(responses_request(&mock.base_url, None))
            .await
            .unwrap(),
    )
    .await;
    let err3 = err3.expect("sparse failed");
    assert_eq!(err3.code, "model-error");
    assert_eq!(
        err3.details,
        Some(json!({"upstream": {"type": "response_failed"}}))
    );

    // 4. response.incomplete missing incomplete_details -> stop: "length"
    let (evs4, err4) = pull_stream(
        proto
            .stream(responses_request(&mock.base_url, None))
            .await
            .unwrap(),
    )
    .await;
    assert!(err4.is_none(), "{err4:?}");
    assert_eq!(evs4.last().unwrap()["stop"], "length");
}

// ==================== 3. Anthropic Messages Real HTTP SSE ====================

#[tokio::test]
async fn anthropic_messages_handles_unknown_blocks_unclosed_flush_done_and_strict_errors() {
    let ok_sse = [
        format!("event: message_start \ndata: {}\n\n", json!({"type": "message_start", "error": null, "message": {"usage": {"input_tokens": 100, "cache_read_input_tokens": 900, "cache_creation_input_tokens": 50}}})),
        format!("data: {}\n\n", json!({"type": "content_block_start", "index": 0, "content_block": {"type": "server_tool_use", "id": "srv_1", "name": "search"}})),
        format!("data: {}\n\n", json!({"type": "content_block_delta", "index": 0, "delta": {"type": "input_json_delta", "partial_json": "{}"}})),
        format!("data: {}\n\n", json!({"type": "content_block_start", "index": 1, "content_block": {"type": "redacted_thinking", "data": ""}})),
        format!("data: {}\n\n", json!({"type": "content_block_start", "index": 2, "content_block": {"type": "thinking", "thinking": "plan"}})),
        format!("data: {}\n\n", json!({"type": "content_block_delta", "index": 2, "delta": {"type": "signature_delta", "signature": "sig_live"}})),
        format!("data: {}\n\n", json!({"type": "content_block_start", "index": 3, "content_block": {"type": "tool_use", "id": "tu_live", "name": "ping", "input": {"x": 42}}})),
        format!("data: {}\n\n", json!({"type": "content_block_delta", "index": 3, "delta": {"type": "input_json_delta", "partial_json": ""}})),
        format!("data: {}\n\n", json!({"type": "message_delta", "delta": {"stop_reason": "tool_use"}, "usage": {"output_tokens": 40, "output_tokens_details": {"thinking_tokens": 9}}})),
        format!("data: {}\n\n", json!({"type": "message_stop"})),
        format!("data: {}\n\n", json!({"type": "ping"})),
        "data: [DONE]\n\n".to_owned(),
    ]
    .concat();

    let ctx_overflow_sse = [
        format!("data: {}\n\n", json!({"type": "message_delta", "delta": {"stop_reason": "model_context_window_exceeded"}})),
        format!("data: {}\n\n", json!({"type": "message_stop"})),
    ]
    .concat();

    let refusal_sse = format!(
        "data: {}\n\n",
        json!({"type": "message_delta", "delta": {"stop_reason": "refusal"}})
    );

    let post_stop_extra = [
        format!("data: {}\n\n", json!({"type": "message_stop"})),
        format!("data: {}\n\n", json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "late"}})),
    ]
    .concat();

    let mock = MockHttpServer::start(vec![
        RawHttpReply::sse(ok_sse),
        RawHttpReply::sse(ctx_overflow_sse),
        RawHttpReply::sse(refusal_sse),
        RawHttpReply::sse(post_stop_extra),
    ]);
    let proto = DefaultProtocol::new();

    // 1. Tolerant happy path with unclosed flush + [DONE] + thinking_tokens
    let (evs, err) = pull_stream(
        proto
            .stream(anthropic_request(&mock.base_url, None))
            .await
            .unwrap(),
    )
    .await;
    assert!(err.is_none(), "{err:?}");
    let res = evs.last().unwrap();
    assert_eq!(res["stop"], "tools");
    assert_eq!(
        res["blocks"],
        json!([{"type": "reasoning", "text": "plan", "signature": "sig_live"}])
    );
    assert_eq!(
        res["toolCalls"],
        json!([{"id": "tu_live", "name": "ping", "arguments": "{\"x\":42}"}])
    );
    assert_eq!(
        res["usage"],
        json!({"input": 1050, "output": 40, "cacheRead": 900, "cacheWrite": 50, "reasoning": 9})
    );

    // 2. model_context_window_exceeded -> context-overflow
    let (_, err2) = pull_stream(
        proto
            .stream(anthropic_request(&mock.base_url, None))
            .await
            .unwrap(),
    )
    .await;
    let err2 = err2.expect("context overflow");
    assert_eq!(err2.code, "context-overflow");
    assert!(!err2.retryable);

    // 3. refusal -> model-error {upstream: {type: "refusal"}}
    let (_, err3) = pull_stream(
        proto
            .stream(anthropic_request(&mock.base_url, None))
            .await
            .unwrap(),
    )
    .await;
    let err3 = err3.expect("refusal");
    assert_eq!(err3.code, "model-error");
    assert_eq!(err3.details, Some(json!({"upstream": {"type": "refusal"}})));

    // 4. Post-message_stop extra JSON frame -> unexpected-post-terminal-output BEFORE result!
    let (evs4, err4) = pull_stream(
        proto
            .stream(anthropic_request(&mock.base_url, None))
            .await
            .unwrap(),
    )
    .await;
    assert!(evs4.iter().all(|e| e["type"] != "result"));
    let err4 = err4.expect("post stop fails");
    assert_eq!(err4.code, "invalid-stream");
    assert_eq!(
        err4.details,
        Some(json!({"reason": "unexpected-post-terminal-output"}))
    );
}

// ==================== 4. HTTP 529 Retry-After, Cloudflare Envelopes, 2xx Non-SSE, Attempt Reasons ====================

#[tokio::test]
async fn http_529_retry_after_cloudflare_envelopes_and_non_sse_strictness() {
    let mock = MockHttpServer::start(vec![
        // 0. HTTP 529 with Retry-After: 4 -> transport (status 529, retry_after_ms 4000)
        RawHttpReply::status(
            529,
            "application/json",
            vec![("Retry-After", "4")],
            json!({"type": "error", "error": {"type": "overloaded_error", "message": PROSE_LEAK}})
                .to_string(),
        ),
        // 1. HTTP 529 with context_length_exceeded + Retry-After: 4 -> context-overflow (drops retry_after_ms)
        RawHttpReply::status(
            529,
            "application/json",
            vec![("Retry-After", "4")],
            json!({"errors": [{"code": "model_context_window_exceeded", "message": PROSE_LEAK}]})
                .to_string(),
        ),
        // 2. HTTP 200 application/json Cloudflare error envelope -> rate-limit, zero leak
        RawHttpReply::status(
            200,
            "application/json",
            vec![],
            json!({"errors": [{"code": "rate_limit_exceeded", "message": format!("{PROSE_LEAK} {SECRET}")}]})
                .to_string(),
        ),
        // 3. HTTP 200 application/json ordinary non-streaming response -> invalid-stream {status: 200} (NO fallback!)
        RawHttpReply::status(
            200,
            "application/json",
            vec![],
            json!({"choices": [{"message": {"role": "assistant", "content": "hi"}}]}).to_string(),
        ),
        // 4. HTTP 200 application/json Gemini array-wrapped error -> invalid-stream {status: 200} (NO Gemini array support!)
        RawHttpReply::status(
            200,
            "application/json",
            vec![],
            json!([{"error": {"code": "rate_limit_exceeded"}}]).to_string(),
        ),
        // 5. HTTP 200 SSE flat error envelope -> model-error with upstream.type = "custom_flat"
        RawHttpReply::sse(format!(
            "data: {}\n\n",
            json!({"type": "error", "code": "custom_flat", "message": PROSE_LEAK})
        )),
        // 6. HTTP 407 fast-return -> invalid-request zero details
        RawHttpReply::status(
            407,
            "application/json",
            vec![("Retry-After", "9")],
            json!({"error": {"code": "context_length_exceeded"}}).to_string(),
        ),
    ]);
    let proto = DefaultProtocol::new();

    // 0. HTTP 529 Retry-After
    let e0 = proto
        .stream(chat_request(&mock.base_url, None))
        .await
        .err()
        .expect("529 fails");
    assert_eq!(e0.code, "transport");
    assert!(e0.retryable);
    assert_eq!(e0.retry_after_ms, 4_000);
    assert_eq!(e0.details.as_ref().unwrap()["transport"]["source"], "http-response-5xx");
    assert_eq!(e0.details.as_ref().unwrap()["transport"]["status"], 529);
    assert_eq!(
        e0.details.as_ref().unwrap()["upstream"],
        json!({"type": "overloaded_error", "message": PROSE_LEAK})
    );

    // 1. HTTP 529 overridden by model_context_window_exceeded -> context-overflow
    let e1 = proto
        .stream(chat_request(&mock.base_url, None))
        .await
        .err()
        .expect("529 ctx overflow");
    assert_eq!(e1.code, "context-overflow");
    assert!(!e1.retryable);
    assert_eq!(e1.retry_after_ms, 0);
    assert_eq!(
        e1.details,
        Some(json!({
            "status": 529,
            "upstream": {"code": "model_context_window_exceeded", "message": PROSE_LEAK}
        }))
    );

    // 2. 200 non-SSE Cloudflare error -> rate-limit with bounded unredacted upstream
    let e2 = proto
        .stream(chat_request(&mock.base_url, None))
        .await
        .err()
        .expect("cloudflare rate-limit");
    assert_eq!(e2.code, "rate-limit");
    assert!(e2.retryable);
    assert_eq!(
        e2.details,
        Some(json!({
            "upstream": {
                "code": "rate_limit_exceeded",
                "message": format!("{PROSE_LEAK} {SECRET}")
            }
        }))
    );

    // 3. 200 non-SSE normal JSON -> invalid-stream {status: 200}, NO non-streaming fallback
    let e3 = proto
        .stream(chat_request(&mock.base_url, None))
        .await
        .err()
        .expect("non-sse rejected");
    assert_eq!(e3.code, "invalid-stream");
    assert!(!e3.retryable);
    assert_eq!(e3.details, Some(json!({"status": 200})));

    // 4. 200 non-SSE Gemini array -> invalid-stream {status: 200}
    let e4 = proto
        .stream(chat_request(&mock.base_url, None))
        .await
        .err()
        .expect("gemini array rejected");
    assert_eq!(e4.code, "invalid-stream");
    assert_eq!(e4.details, Some(json!({"status": 200})));

    // 5. SSE flat error envelope -> model-error with bounded upstream.{type, message}
    let s5 = proto.stream(chat_request(&mock.base_url, None)).await.unwrap();
    let (_, e5) = pull_stream(s5).await;
    let e5 = e5.expect("flat sse error");
    assert_eq!(e5.code, "model-error");
    assert!(!e5.retryable);
    assert_eq!(
        e5.details,
        Some(json!({"upstream": {"type": "custom_flat", "message": PROSE_LEAK}}))
    );

    // 6. HTTP 407 fast-return -> invalid-request zero details
    let e6 = proto
        .stream(chat_request(&mock.base_url, None))
        .await
        .err()
        .expect("407 fails");
    assert_eq!(e6.code, "invalid-request");
    assert!(!e6.retryable);
    assert_eq!(e6.retry_after_ms, 0);
    assert_eq!(e6.details, None);
}

#[tokio::test]
async fn attempt_validation_emits_empty_tool_stop_and_invalid_result_shape_reasons() {
    struct BadResultProto(Mutex<VecDeque<Value>>);

    #[async_trait]
    impl Protocol for BadResultProto {
        async fn stream(&self, _request: Value) -> Result<ModelStream> {
            let item = self.0.lock().unwrap().pop_front().unwrap();
            Ok(Box::pin(futures_util::stream::iter(vec![Ok(item)])))
        }
    }

    let proto = Arc::new(BadResultProto(Mutex::new(VecDeque::from([
        json!({"type": "result", "text": "", "stop": "tools", "toolCalls": []}),
        json!({"type": "result", "text": 123, "stop": "stop"}),
    ]))));

    let dir = tempfile::tempdir().unwrap();
    let ping_tool = define_tool(ToolOptions::new(
        "ping",
        "Ping",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    ))
    .unwrap();
    let mut profile = ProfileOptions::new("gen", "Answer", "prov/m1");
    profile.tools = vec!["ping".to_owned()];
    profile.limits = ProfileLimits {
        model_retry: Some(ModelRetryOptions {
            max_attempts: Some(1),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(profile).unwrap()],
        vec![provider_json("chat-completions", "http://127.0.0.1:1/v1")],
    );
    opts.registered_tools = vec![ping_tool];
    opts.protocol = Some(proto);
    opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".to_owned()) })));

    let server = create_agent_server(opts).unwrap();
    let session = server
        .create_session(CreateSessionOptions::new("gen"))
        .await
        .unwrap();

    // Turn 1: stop: "tools" with empty toolCalls -> invalid-stream { reason: "empty-tool-stop" }
    session.submit("hello", None, Some("r1")).await.unwrap();
    session.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    let turns = session.turns(Some("main")).unwrap();
    assert_eq!(turns.last().unwrap()["code"], "invalid-stream");
    assert_eq!(
        turns.last().unwrap()["details"],
        json!({"reason": "empty-tool-stop"})
    );

    // Probe: result with non-string text -> invalid-stream { reason: "invalid-result-shape" }
    let err = session
        .conversations()
        .get("main")
        .unwrap()
        .unwrap()
        .probe("check", None, None, None)
        .await
        .expect_err("bad result shape");
    assert_eq!(err.code, "invalid-stream");
    assert_eq!(err.details, Some(json!({"reason": "invalid-result-shape"})));

    server.close().await;
}

#[tokio::test]
async fn p1_4_attempt_strict_delta_tool_calls_and_blocks_validation_and_p2_3_non_sse_read_abort() {
    // Part A (P1-4): Validate attempt.rs rejects malformed delta, non-array toolCalls,
    // and invalid result.blocks while preserving empty-string delta.text == "".
    struct SeqProto(Mutex<VecDeque<Vec<Value>>>);

    #[async_trait]
    impl Protocol for SeqProto {
        async fn stream(&self, _request: Value) -> Result<ModelStream> {
            let items = self.0.lock().unwrap().pop_front().unwrap();
            Ok(Box::pin(futures_util::stream::iter(
                items.into_iter().map(Ok),
            )))
        }
    }

    let proto = Arc::new(SeqProto(Mutex::new(VecDeque::from([
        // 0: valid empty-string delta.text == "" MUST still succeed!
        vec![
            json!({"type": "delta", "kind": "text", "text": ""}),
            json!({"type": "result", "text": "ok", "stop": "stop", "blocks": [{"type": "text", "text": "ok"}]}),
        ],
        // 1: non-string delta.text -> invalid-result-shape
        vec![json!({"type": "delta", "kind": "text", "text": 42})],
        // 2: invalid delta.kind -> invalid-result-shape
        vec![json!({"type": "delta", "kind": "tool", "text": "x"})],
        // 3: non-array result.toolCalls -> invalid-result-shape
        vec![json!({"type": "result", "text": "ok", "stop": "stop", "toolCalls": "bad"})],
        // 4: non-array result.blocks -> invalid-content-block
        vec![json!({"type": "result", "text": "ok", "stop": "stop", "blocks": "bad"})],
        // 5: unknown block type -> invalid-content-block
        vec![json!({"type": "result", "text": "ok", "stop": "stop", "blocks": [{"type": "image", "text": "x"}]})],
        // 6: empty redactedData on reasoning block -> invalid-content-block
        vec![json!({"type": "result", "text": "", "stop": "stop", "blocks": [{"type": "reasoning", "text": "", "redactedData": ""}]})],
        // 7: invalid reasoningFormat -> invalid-content-block
        vec![json!({"type": "result", "text": "", "stop": "stop", "blocks": [{"type": "reasoning", "text": "x", "reasoningFormat": "xml"}]})],
        // 8: unknown extra key on text block -> invalid-content-block
        vec![json!({"type": "result", "text": "ok", "stop": "stop", "blocks": [{"type": "text", "text": "ok", "extra": 1}]})],
    ]))));

    let dir = tempfile::tempdir().unwrap();
    let mut profile = ProfileOptions::new("gen", "Answer", "prov/m1");
    profile.limits = ProfileLimits {
        model_retry: Some(ModelRetryOptions {
            max_attempts: Some(1),
            ..Default::default()
        }),
        ..Default::default()
    };
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(profile).unwrap()],
        vec![provider_json("chat-completions", "http://127.0.0.1:1/v1")],
    );
    opts.protocol = Some(proto);
    opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".to_owned()) })));
    let server = create_agent_server(opts).unwrap();
    let session = server
        .create_session(CreateSessionOptions::new("gen"))
        .await
        .unwrap();
    let main = session.conversations().get("main").unwrap().unwrap();

    // 0: empty delta.text == "" succeeds
    let ok = main.probe("p0", None, None, None).await.unwrap().unwrap();
    assert_eq!(ok["text"], "ok");

    let expected_reasons = [
        "invalid-result-shape",
        "invalid-result-shape",
        "invalid-result-shape",
        "invalid-content-block",
        "invalid-content-block",
        "invalid-content-block",
        "invalid-content-block",
        "invalid-content-block",
    ];
    for (idx, reason) in expected_reasons.into_iter().enumerate() {
        let err = main
            .probe(&format!("bad-{idx}"), None, None, None)
            .await
            .expect_err("must reject invalid attempt stream/result");
        assert_eq!(err.code, "invalid-stream", "idx={idx}");
        assert!(!err.retryable, "idx={idx}");
        assert_eq!(
            err.details,
            Some(json!({"reason": reason})),
            "idx={idx}"
        );
    }
    server.close().await;

    // Part B (P2-3): 2xx non-SSE response whose body stream aborts mid-read MUST return
    // retryable `transport` (`stream-read-exception`), NOT `invalid-stream`!
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base_url = format!("http://{}/v1", listener.local_addr().unwrap());
    let partial_bytes = b"{\"error\":{\"code\":\"x";
    let t = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        let mut buf = [0u8; 4096];
        let _ = socket.read(&mut buf);
        let head = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 4096\r\nConnection: close\r\n\r\n";
        let _ = socket.write_all(head.as_bytes());
        let _ = socket.write_all(partial_bytes);
        let _ = socket.flush();
        drop(socket);
    });
    let proto = DefaultProtocol::new();
    let err = proto
        .stream(chat_request(&base_url, None))
        .await
        .err()
        .expect("aborted non-sse read must fail");
    let _ = t.join();
    assert_eq!(err.code, "transport");
    assert!(err.retryable);
    assert_eq!(
        err.details.as_ref().unwrap()["transport"]["source"],
        "stream-read-exception"
    );
    assert_eq!(
        err.details.as_ref().unwrap()["transport"]["bytes"],
        partial_bytes.len() as u64
    );
}
