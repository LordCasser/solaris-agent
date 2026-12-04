//! v0.14.0 integration & adversarial test suite (`model-catalog@0.6.0`):
//! - End-to-end live local HTTP multi-protocol router (single logical provider hosting
//!   `openai-responses`, `anthropic-messages`, and `chat-completions` with distinct
//!   `credentialRef`, auth schemes/headers, `baseUrl`/`endpoint.url`, query, and headers)
//! - Mid-turn `steer` cross-protocol switching within the same logical provider verifying
//!   `<provider>/<model>` same-origin reasoning stripping & Anthropic unsigned-tail downgrade
//! - Built-in `conversation_spawn` for BOTH child-default model AND explicit
//!   `conversation_spawn({ profileId, model: "router/claude-msg" })` against `models.allowed`
//!   (zero `400 model-not-allowed`, zero synthetic `--<protocol>` IDs, persisted `activeBinding.model`)
//! - All 5 sampling purposes (`turn`, `sideband`, `probe`, `compaction`, `recall`) over live HTTP
//! - Validation & edge cases: `outputLimitField` cross-protocol reset/inheritance/rejection,
//!   cross-level `baseUrl` <-> `endpoint.url` replacement + `endpoint: {}` + `headers: {}`/`query: {}`,
//!   cross-level `auth.header` vs `endpoint.headers` conflict & non-conflict acceptance,
//!   explicit `null` rejections and exact 400 error codes
//! - `model_binding_hash` invariance, `update_surface` model-B isolation & case-only `changed: false`,
//!   custom `Protocol` decorator observation & mutation preservation across `DefaultProtocol`,
//!   and shared `wireModelId` unambiguous via `AgentServer` vs ambiguous on direct `DefaultProtocol::stream`

use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CompactOptions, CompactionOptions, ContextOptions, CreateSessionOptions,
    DefaultProtocol, DelegationOptions, DirectiveBehavior, DirectiveOptions, Error, ModelStream,
    ProfileOptions, Protocol, SidebandOptions, ToolOptions, UpdateSurfacePatch,
    create_agent_server, define_profile, define_tool,
};
use tokio::sync::Notify;

#[derive(Clone, Debug)]
struct CapturedHttp {
    path: String,
    headers: Vec<(String, String)>,
    body: Value,
}

impl CapturedHttp {
    fn header(&self, name: &str) -> Option<&str> {
        let lower = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| *k == lower)
            .map(|(_, v)| v.as_str())
    }
}

/// Spawn a live local HTTP/1.1 SSE router that handles concurrent connections and
/// dispatches each request to `responder(captured)` to produce an SSE body.
fn spawn_live_router<F>(responder: F) -> (String, Arc<Mutex<Vec<CapturedHttp>>>)
where
    F: Fn(&CapturedHttp) -> String + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured);
    let responder = Arc::new(responder);

    std::thread::spawn(move || {
        for stream_res in listener.incoming() {
            let Ok(mut stream) = stream_res else {
                break;
            };
            let cap_req = Arc::clone(&cap_clone);
            let resp_fn = Arc::clone(&responder);
            std::thread::spawn(move || {
                let Ok(cloned) = stream.try_clone() else {
                    return;
                };
                let mut reader = BufReader::new(cloned);
                let mut req_line = String::new();
                if reader.read_line(&mut req_line).is_err() || req_line.is_empty() {
                    return;
                }
                let path = req_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/")
                    .to_owned();
                let mut headers = Vec::new();
                let mut content_len = 0usize;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).is_err() || line == "\r\n" || line.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = line.split_once(':') {
                        let key = k.trim().to_ascii_lowercase();
                        let val = v.trim().to_owned();
                        if key == "content-length" {
                            content_len = val.parse().unwrap_or(0);
                        }
                        headers.push((key, val));
                    }
                }
                let mut body_bytes = vec![0u8; content_len];
                if content_len > 0 && reader.read_exact(&mut body_bytes).is_err() {
                    return;
                }
                let body: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
                let req = CapturedHttp {
                    path,
                    headers,
                    body,
                };
                let sse_body = resp_fn(&req);
                cap_req.lock().unwrap().push(req);
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    sse_body.len(),
                    sse_body
                );
                let _ = stream.write_all(response.as_bytes());
                let _ = stream.flush();
            });
        }
    });

    (format!("http://127.0.0.1:{}", addr.port()), captured)
}

fn chat_sse_text(text: &str) -> String {
    let c1 = json!({
        "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": null}]
    });
    let c2 = json!({
        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]
    });
    let c3 = json!({
        "choices": [],
        "usage": {"prompt_tokens": 11, "completion_tokens": 6}
    });
    format!("data: {c1}\n\ndata: {c2}\n\ndata: {c3}\n\ndata: [DONE]\n\n")
}

fn responses_sse_text(text: &str, reasoning_summary: Option<(&str, &str, &str)>) -> String {
    let mut out = String::new();
    let mut output_items = Vec::new();
    let mut next_idx = 0u64;
    if let Some((rid, enc, summary)) = reasoning_summary {
        let added = json!({
            "type": "response.output_item.added",
            "output_index": next_idx,
            "item": {"id": rid, "type": "reasoning", "summary": []}
        });
        let delta = json!({
            "type": "response.reasoning_summary_text.delta",
            "output_index": next_idx,
            "delta": summary
        });
        let done_item = json!({
            "id": rid,
            "type": "reasoning",
            "encrypted_content": enc,
            "summary": [{"type": "summary_text", "text": summary}]
        });
        let done = json!({
            "type": "response.output_item.done",
            "output_index": next_idx,
            "item": done_item
        });
        output_items.push(done_item);
        out.push_str(&format!(
            "event: response.output_item.added\ndata: {added}\n\nevent: response.reasoning_summary_text.delta\ndata: {delta}\n\nevent: response.output_item.done\ndata: {done}\n\n"
        ));
        next_idx += 1;
    }
    let msg_delta = json!({
        "type": "response.output_text.delta",
        "output_index": next_idx,
        "delta": text
    });
    output_items.push(json!({
        "type": "message",
        "role": "assistant",
        "content": [{"type": "output_text", "text": text}]
    }));
    let completed = json!({
        "type": "response.completed",
        "response": {
            "status": "completed",
            "output": output_items,
            "usage": {"input_tokens": 14, "output_tokens": 8}
        }
    });
    out.push_str(&format!(
        "event: response.output_text.delta\ndata: {msg_delta}\n\nevent: response.completed\ndata: {completed}\n\n"
    ));
    out
}

fn responses_sse_tool_call(
    call_id: &str,
    name: &str,
    arguments: &str,
    reasoning_summary: Option<(&str, &str, &str)>,
) -> String {
    let mut out = String::new();
    let mut output_items = Vec::new();
    let mut next_idx = 0u64;
    if let Some((rid, enc, summary)) = reasoning_summary {
        let added = json!({
            "type": "response.output_item.added",
            "output_index": next_idx,
            "item": {"id": rid, "type": "reasoning", "summary": []}
        });
        let delta = json!({
            "type": "response.reasoning_summary_text.delta",
            "output_index": next_idx,
            "delta": summary
        });
        let done_item = json!({
            "id": rid,
            "type": "reasoning",
            "encrypted_content": enc,
            "summary": [{"type": "summary_text", "text": summary}]
        });
        let done = json!({
            "type": "response.output_item.done",
            "output_index": next_idx,
            "item": done_item
        });
        output_items.push(done_item);
        out.push_str(&format!(
            "event: response.output_item.added\ndata: {added}\n\nevent: response.reasoning_summary_text.delta\ndata: {delta}\n\nevent: response.output_item.done\ndata: {done}\n\n"
        ));
        next_idx += 1;
    }
    let fn_item = json!({
        "type": "function_call",
        "id": format!("fc_{call_id}"),
        "call_id": call_id,
        "name": name,
        "arguments": arguments
    });
    let fn_added = json!({
        "type": "response.output_item.added",
        "output_index": next_idx,
        "item": {"type": "function_call", "id": format!("fc_{call_id}"), "call_id": call_id, "name": name, "arguments": ""}
    });
    let fn_args = json!({
        "type": "response.function_call_arguments.delta",
        "output_index": next_idx,
        "delta": arguments
    });
    let fn_done = json!({
        "type": "response.output_item.done",
        "output_index": next_idx,
        "item": fn_item
    });
    output_items.push(fn_item);
    let completed = json!({
        "type": "response.completed",
        "response": {
            "status": "completed",
            "output": output_items,
            "usage": {"input_tokens": 18, "output_tokens": 9}
        }
    });
    out.push_str(&format!(
        "event: response.output_item.added\ndata: {fn_added}\n\nevent: response.function_call_arguments.delta\ndata: {fn_args}\n\nevent: response.output_item.done\ndata: {fn_done}\n\nevent: response.completed\ndata: {completed}\n\n"
    ));
    out
}

fn anthropic_sse_text(text: &str, thinking: Option<(&str, &str)>) -> String {
    let mut out = String::new();
    let msg_start = json!({
        "type": "message_start",
        "message": {"usage": {"input_tokens": 12, "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}}
    });
    out.push_str(&format!("event: message_start\ndata: {msg_start}\n\n"));
    let mut idx = 0u64;
    if let Some((thought, sig)) = thinking {
        let start = json!({"type": "content_block_start", "index": idx, "content_block": {"type": "thinking", "thinking": ""}});
        let d_think = json!({"type": "content_block_delta", "index": idx, "delta": {"type": "thinking_delta", "thinking": thought}});
        let d_sig = json!({"type": "content_block_delta", "index": idx, "delta": {"type": "signature_delta", "signature": sig}});
        let stop = json!({"type": "content_block_stop", "index": idx});
        out.push_str(&format!(
            "event: content_block_start\ndata: {start}\n\nevent: content_block_delta\ndata: {d_think}\n\nevent: content_block_delta\ndata: {d_sig}\n\nevent: content_block_stop\ndata: {stop}\n\n"
        ));
        idx += 1;
    }
    let start = json!({"type": "content_block_start", "index": idx, "content_block": {"type": "text", "text": ""}});
    let delta = json!({"type": "content_block_delta", "index": idx, "delta": {"type": "text_delta", "text": text}});
    let stop = json!({"type": "content_block_stop", "index": idx});
    let msg_delta = json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 7}});
    let msg_stop = json!({"type": "message_stop"});
    out.push_str(&format!(
        "event: content_block_start\ndata: {start}\n\nevent: content_block_delta\ndata: {delta}\n\nevent: content_block_stop\ndata: {stop}\n\nevent: message_delta\ndata: {msg_delta}\n\nevent: message_stop\ndata: {msg_stop}\n\n"
    ));
    out
}

fn router_provider(base: &str) -> Value {
    json!({
        "id": "router",
        "type": "chat-completions",
        "baseUrl": format!("{base}/chat/v1"),
        "outputLimitField": "max_completion_tokens",
        "endpoint": {
            "query": {"gw": "default"},
            "headers": {"X-Gateway": "router-base"},
        },
        "auth": {"scheme": "bearer", "credentialRef": "cred-chat"},
        "models": [
            {
                "id": "chat-base",
                "wireModelId": "wire-chat",
                "contextTokens": 32_768,
                "maxOutputTokens": 4_096,
                "reasoningEfforts": ["low", "medium", "high"],
            },
            {
                "id": "gpt-resp",
                "wireModelId": "wire-gpt-resp",
                "contextTokens": 128_000,
                "maxOutputTokens": 8_192,
                "reasoningEfforts": ["low", "medium", "high"],
                "type": "openai-responses",
                "baseUrl": format!("{base}/openai/v1"),
                "auth": {"scheme": "bearer", "credentialRef": "cred-openai"},
                "endpoint": {
                    "query": {"api": "responses"},
                    "headers": {"X-Model-Route": "resp"},
                },
            },
            {
                "id": "claude-msg",
                "wireModelId": "wire-claude-msg",
                "contextTokens": 200_000,
                "maxOutputTokens": 8_192,
                "reasoningEfforts": ["low", "high"],
                "thinkingBudgets": {"high": 2_048},
                "type": "anthropic-messages",
                "auth": {
                    "scheme": "x-api-key",
                    "header": "X-Anthropic-Custom",
                    "credentialRef": "cred-anth",
                },
                "endpoint": {
                    "url": format!("{base}/anthropic/custom/messages"),
                    "headers": {"X-Anth-Tenant": "t1"},
                },
            },
        ],
    })
}

#[tokio::test]
async fn live_multi_protocol_router_steer_reasoning_isolation_and_all_five_purposes() {
    let step_queue = Arc::new(Mutex::new(VecDeque::from(vec![
        // 1. Turn 1 step 1 (`router/gpt-resp`, openai-responses): emits reasoning + hold_tool call
        responses_sse_tool_call(
            "call_hold_1",
            "hold_tool",
            r#"{"note":"pause"}"#,
            Some(("rs_gpt_1", "enc_gpt_secret_1", "GPT internal thought")),
        ),
        // 2. Turn 1 step 2 after mid-turn `steer` to `router/claude-msg` (anthropic-messages):
        //    unsigned cross-model tail forces Anthropic thinking downgrade (no top-level `thinking`)!
        //    > 12_000 chars so `recall_context` with `question` triggers live LLM `purpose: "recall"` synthesis!
        anthropic_sse_text(
            &format!("steered claude reply {}", "verbose-context ".repeat(900)),
            None,
        ),
        // 3. Turn 2 fresh user turn on `router/claude-msg` (high effort): thinking IS enabled + signed
        anthropic_sse_text(
            "signed claude turn 2",
            Some(("Claude deep thought", "sig_claude_opaque_2")),
        ),
        // 4. Turn 3 switched back to `router/gpt-resp` (openai-responses): Claude's thinking stripped!
        responses_sse_text("back to gpt reply", None),
        // 5. `sideband` on `router/claude-msg`
        anthropic_sse_text("sideband claude ok", None),
        // 6. `probe` on `router/chat-base` (inherited chat-completions)
        chat_sse_text("probe chat ok"),
        // 7. `compaction` on `router/claude-msg` (compaction.model catalog override)
        //    Units: u_1 (u), u_2 (tc+tr), u_3 (route_handoff), u_4 (a), u_5 (u), u_6 (a), u_7 (u), u_8 (a)
        anthropic_sse_text(
            r#"{"spans":[{"action":"compact","startUnitId":"u_1","endUnitId":"u_4","summary":"Short summary of turn 1.","preservedRefs":null},{"action":"keep","startUnitId":"u_5","endUnitId":"u_8","summary":null,"preservedRefs":null}]}"#,
            None,
        ),
        // 8. Turn 4 on `router/gpt-resp` (overridden openai-responses): invokes `recall_context` with `question`
        responses_sse_tool_call(
            "call_rec_1",
            "recall_context",
            r#"{"startUnitId":"c_1","endUnitId":"c_1","question":"what happened?"}"#,
            None,
        ),
        // 9. `recall` synthesis (runs on conversation active overridden model `router/gpt-resp`)
        responses_sse_text("synthesized recall answer", None),
        // 10. Turn 4 step 2 final reply on `router/gpt-resp`
        responses_sse_text("turn 4 done after recall", None),
    ])));

    let q_for_srv = Arc::clone(&step_queue);
    let (base, captured) = spawn_live_router(move |_req| {
        q_for_srv
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| chat_sse_text("fallback"))
    });

    let tool_entered = Arc::new(Notify::new());
    let tool_release = Arc::new(Notify::new());
    let entered_cb = Arc::clone(&tool_entered);
    let release_cb = Arc::clone(&tool_release);
    let hold_tool = define_tool(ToolOptions::new(
        "hold_tool",
        "Hold until steer arrives",
        json!({"type": "object", "properties": {"note": {"type": "string"}}}),
        Arc::new(move |_args, _ctx| {
            let e = Arc::clone(&entered_cb);
            let r = Arc::clone(&release_cb);
            Box::pin(async move {
                e.notify_one();
                r.notified().await;
                Ok(json!({"held": true}))
            })
        }),
    ))
    .unwrap();

    let mut prof = ProfileOptions::new("main", "Multi-protocol router test", "router/gpt-resp");
    prof.models.allowed = Some(vec![
        "router/chat-base".into(),
        "router/gpt-resp".into(),
        "router/claude-msg".into(),
    ]);
    prof.models.default_effort = Some("high".into());
    prof.tools = vec!["hold_tool".into()];
    prof.context = Some(ContextOptions {
        headroom_tokens: None,
        compaction: Some(CompactionOptions {
            prompt: Some("Compact history".into()),
            background_trigger_ratio: Some(0.99),
            blocking_limit_ratio: Some(0.999),
            model: Some("router/claude-msg".into()),
            tools_mode: None,
            ..Default::default()
        }),
        recall_synthesis: Some(true),
        ..Default::default()
    });

    let cred_log = Arc::new(Mutex::new(Vec::<String>::new()));
    let cred_cb = Arc::clone(&cred_log);
    let dir = tempfile::tempdir().unwrap();
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![router_provider(&base)],
    );
    opts.registered_tools = vec![hold_tool];
    opts.protocol = Some(Arc::new(DefaultProtocol::new()));
    opts.resolve_credential = Some(Arc::new(move |cred_ref: String| {
        let log = Arc::clone(&cred_cb);
        Box::pin(async move {
            log.lock().unwrap().push(cred_ref.clone());
            Ok(match cred_ref.as_str() {
                "cred-openai" => "sk-openai-live".into(),
                "cred-anth" => "sk-anthropic-live".into(),
                "cred-chat" => "sk-chat-live".into(),
                other => format!("sk-unknown-{other}"),
            })
        })
    }));

    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Turn 1: starts on `router/gpt-resp`; mid-turn `steer` switches to `router/claude-msg` (no user msg).
    sess.submit("trigger hold_tool", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), tool_entered.notified())
        .await
        .expect("hold_tool should run");
    sess.directive(
        "steer",
        vec![
            DirectiveBehavior::Model("router/claude-msg".into()).to_json(),
            DirectiveBehavior::Effort(Some("high".into())).to_json(),
        ],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    tool_release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Turn 2: fresh user turn on `router/claude-msg` (now tail is clean -> thinking enabled!).
    sess.submit("fresh claude turn", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Turn 3: switch back to `router/gpt-resp` via directive with user message.
    sess.directive(
        "followUp",
        vec![
            DirectiveBehavior::Model("router/gpt-resp".into()).to_json(),
            DirectiveBehavior::Effort(Some("high".into())).to_json(),
            DirectiveBehavior::Message("back to gpt".into()).to_json(),
        ],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Purpose 2: `sideband` targeting `router/claude-msg`.
    let mut sb_opts = SidebandOptions::new("summarize state");
    sb_opts.model = Some("router/claude-msg".into());
    let sb_res = sess
        .conversations()
        .foreground()
        .unwrap()
        .sideband(sb_opts)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sb_res["text"], json!("sideband claude ok"));

    // Purpose 3: `probe` targeting `router/chat-base`.
    let pr_res = sess
        .conversations()
        .foreground()
        .unwrap()
        .probe("quick check", Some("router/chat-base".to_owned()), None, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pr_res["text"], json!("probe chat ok"));

    // Purpose 4: `compaction` using profile's `compaction.model = "router/claude-msg"`.
    let comp_res = sess.compact(None, Some(CompactOptions::new())).await.unwrap();
    assert!(comp_res.is_some());

    // Purpose 5: `recall` synthesis triggered on overridden `router/gpt-resp` (`openai-responses` + `cred-openai`).
    sess.submit("please recall c_1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let reqs = captured.lock().unwrap().clone();
    assert_eq!(reqs.len(), 10, "expected 10 live HTTP requests across all 5 purposes");

    // Req 0: Turn 1 step 1 -> openai-responses (`router/gpt-resp`)
    assert_eq!(reqs[0].path, "/openai/v1/responses?api=responses");
    assert_eq!(reqs[0].header("authorization"), Some("Bearer sk-openai-live"));
    assert_eq!(reqs[0].header("x-model-route"), Some("resp"));
    assert_eq!(reqs[0].header("x-gateway"), None, "model headers replace provider headers");
    assert_eq!(reqs[0].body["model"], json!("wire-gpt-resp"));
    assert!(reqs[0].body.get("max_output_tokens").is_some());
    assert!(reqs[0].body.get("max_completion_tokens").is_none());

    // Req 1: Turn 1 step 2 (steered mid-turn to `router/claude-msg`, anthropic-messages)
    assert_eq!(reqs[1].path, "/anthropic/custom/messages?gw=default");
    assert_eq!(reqs[1].header("x-anthropic-custom"), Some("sk-anthropic-live"));
    assert_eq!(reqs[1].header("authorization"), None);
    assert_eq!(reqs[1].header("x-anth-tenant"), Some("t1"));
    assert_eq!(reqs[1].header("x-gateway"), None);
    assert_eq!(reqs[1].header("anthropic-version"), Some("2023-06-01"));
    assert_eq!(reqs[1].body["model"], json!("wire-claude-msg"));
    assert!(reqs[1].body.get("max_tokens").is_some());
    assert!(reqs[1].body.get("max_completion_tokens").is_none());
    // Same-origin stripping + Anthropic unsigned-tail downgrade!
    assert!(
        reqs[1].body.get("thinking").is_none(),
        "unsigned cross-model assistant tail inside same logical provider MUST downgrade thinking: {}",
        reqs[1].body
    );
    let body1_str = reqs[1].body.to_string();
    assert!(!body1_str.contains("enc_gpt_secret_1"));
    assert!(!body1_str.contains("GPT internal thought"));

    // Req 2: Turn 2 fresh user turn on `router/claude-msg` -> Extended Thinking enabled!
    assert_eq!(reqs[2].path, "/anthropic/custom/messages?gw=default");
    assert_eq!(
        reqs[2].body["thinking"],
        json!({"type": "enabled", "budget_tokens": 2048})
    );

    // Req 3: Turn 3 back on `router/gpt-resp` -> Claude's signed thinking MUST be stripped,
    // while `router/gpt-resp`'s OWN same-origin reasoning (`rs_gpt_1`) is preserved!
    assert_eq!(reqs[3].path, "/openai/v1/responses?api=responses");
    let body3_str = reqs[3].body.to_string();
    assert!(!body3_str.contains("sig_claude_opaque_2"));
    assert!(!body3_str.contains("Claude deep thought"));
    let input_items3 = reqs[3].body["input"].as_array().unwrap();
    let reasoning_items3: Vec<_> = input_items3
        .iter()
        .filter(|item| item["type"] == "reasoning")
        .collect();
    assert_eq!(
        reasoning_items3.len(),
        1,
        "only same-origin gpt-resp reasoning item should be replayed: {reasoning_items3:?}"
    );
    assert_eq!(reasoning_items3[0]["id"], json!("rs_gpt_1"));
    assert_eq!(
        reasoning_items3[0]["encrypted_content"],
        json!("enc_gpt_secret_1")
    );

    // Req 4: `sideband` -> `router/claude-msg`
    assert_eq!(reqs[4].path, "/anthropic/custom/messages?gw=default");
    assert_eq!(reqs[4].header("x-anthropic-custom"), Some("sk-anthropic-live"));

    // Req 5: `probe` -> `router/chat-base` (inherited chat-completions)
    assert_eq!(reqs[5].path, "/chat/v1/chat/completions?gw=default");
    assert_eq!(reqs[5].header("authorization"), Some("Bearer sk-chat-live"));
    assert_eq!(reqs[5].header("x-gateway"), Some("router-base"));
    assert!(reqs[5].body.get("max_completion_tokens").is_some());

    // Req 6: `compaction` -> `router/claude-msg`
    assert_eq!(reqs[6].path, "/anthropic/custom/messages?gw=default");
    assert_eq!(reqs[6].header("x-anthropic-custom"), Some("sk-anthropic-live"));

    // Req 7, 8, 9: Turn 4 (`router/gpt-resp`) -> `recall` synthesis (`router/gpt-resp`) -> final reply
    for i in [7, 8, 9] {
        assert_eq!(reqs[i].path, "/openai/v1/responses?api=responses");
        assert_eq!(reqs[i].header("authorization"), Some("Bearer sk-openai-live"));
        assert_eq!(reqs[i].header("x-model-route"), Some("resp"));
    }

    // Verify all 3 credentialRefs were resolved in exact sequence.
    assert_eq!(
        *cred_log.lock().unwrap(),
        vec![
            "cred-openai",
            "cred-anth",
            "cred-anth",
            "cred-openai",
            "cred-anth",
            "cred-chat",
            "cred-anth",
            "cred-openai",
            "cred-openai",
            "cred-openai",
        ]
    );

    // Verify usage accounting tracks canonical `<provider>/<slug>` keys AND all 5 sampling purposes!
    let usage = sess.usage(None, None).unwrap();
    let by_model: Vec<&str> = usage["byModel"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["model"].as_str())
        .collect();
    assert!(by_model.contains(&"router/gpt-resp"), "byModel={by_model:?}");
    assert!(by_model.contains(&"router/claude-msg"), "byModel={by_model:?}");
    assert!(by_model.contains(&"router/chat-base"), "byModel={by_model:?}");
    assert!(!by_model.iter().any(|k| k.contains("--")));
    let by_purpose: Vec<&str> = usage["byPurpose"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["purpose"].as_str())
        .collect();
    for p in ["turn", "sideband", "probe", "compaction", "recall"] {
        assert!(by_purpose.contains(&p), "missing usage purpose {p}: {by_purpose:?}");
    }

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn conversation_spawn_child_default_and_explicit_model_override_on_multi_protocol_router() {
    let parent_step = Arc::new(Mutex::new(0usize));
    let p_step = Arc::clone(&parent_step);
    let (base, captured) = spawn_live_router(move |req| {
        if req.path.starts_with("/openai/v1/responses") {
            let mut s = p_step.lock().unwrap();
            *s += 1;
            match *s {
                1 => {
                    // Spawn BOTH: child-default (uses profile default router/claude-msg)
                    // AND child-flex (explicitly passes model: "router/claude-msg" against models.allowed!)
                    let mut out = String::new();
                    let c1 = json!({
                        "type": "function_call",
                        "id": "fc_sp1",
                        "call_id": "sp1",
                        "name": "conversation_spawn",
                        "arguments": json!({
                            "profileId": "child-default",
                            "conversationId": "c_default",
                            "retention": "persistent",
                            "prompt": "work via default model"
                        }).to_string()
                    });
                    let c2 = json!({
                        "type": "function_call",
                        "id": "fc_sp2",
                        "call_id": "sp2",
                        "name": "conversation_spawn",
                        "arguments": json!({
                            "profileId": "child-flex",
                            "conversationId": "c_explicit",
                            "retention": "persistent",
                            "model": "router/claude-msg",
                            "prompt": "work via explicit model"
                        }).to_string()
                    });
                    let completed = json!({
                        "type": "response.completed",
                        "response": {
                            "status": "completed",
                            "output": [c1, c2],
                            "usage": {"input_tokens": 15, "output_tokens": 10}
                        }
                    });
                    out.push_str(&format!(
                        "event: response.completed\ndata: {completed}\n\n"
                    ));
                    out
                }
                _ => responses_sse_text("parent spawned both cleanly", None),
            }
        } else if req.path.starts_with("/anthropic/custom/messages") {
            anthropic_sse_text("child anthropic ok", None)
        } else {
            chat_sse_text("unexpected chat")
        }
    });

    let mut parent = ProfileOptions::new("parent", "Parent orchestrator", "router/gpt-resp");
    parent.models.allowed = Some(vec![
        "router/gpt-resp".into(),
        "router/claude-msg".into(),
        "router/chat-base".into(),
    ]);
    parent.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["child-default".into(), "child-flex".into()],
        max_depth: 2,
        max_active_children: 4,
        default_retention: None,
        allow_communication: Some(true),
        inherit_skills: Default::default(),
        ..Default::default()
    });

    let child_default = ProfileOptions::new(
        "child-default",
        "Child with claude default",
        "router/claude-msg",
    );

    let mut child_flex = ProfileOptions::new(
        "child-flex",
        "Child with chat default and claude allowed",
        "router/chat-base",
    );
    child_flex.models.allowed = Some(vec!["router/chat-base".into(), "router/claude-msg".into()]);

    let dir = tempfile::tempdir().unwrap();
    let profiles = vec![
        define_profile(parent).unwrap(),
        define_profile(child_default).unwrap(),
        define_profile(child_flex).unwrap(),
    ];
    let prov = router_provider(&base);

    let make_opts = || {
        let mut o = AgentServerOptions::new(dir.path(), profiles.clone(), vec![prov.clone()]);
        o.protocol = Some(Arc::new(DefaultProtocol::new()));
        o.resolve_credential = Some(Arc::new(|cred_ref: String| {
            Box::pin(async move { Ok(format!("tok-{cred_ref}")) })
        }));
        o
    };

    let srv = create_agent_server(make_opts()).unwrap();
    let mut create = CreateSessionOptions::new("parent");
    create.session_id = Some("spawn-multi".into());
    let sess = srv.create_session(create).await.unwrap();

    sess.submit("spawn children", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Verify neither spawn failed with `model-not-allowed`, and BOTH children ran on Anthropic!
    let main_facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(main_facts.len(), 2);
    for f in &main_facts {
        assert_eq!(f["status"], json!("succeeded"), "spawn fact failed: {f}");
    }

    let c_def_view = sess
        .conversations()
        .get("c_default")
        .unwrap()
        .unwrap()
        .record()
        .unwrap();
    let c_exp_view = sess
        .conversations()
        .get("c_explicit")
        .unwrap()
        .unwrap()
        .record()
        .unwrap();
    assert_eq!(c_def_view["activeBinding"]["model"], json!("router/claude-msg"));
    assert_eq!(c_exp_view["activeBinding"]["model"], json!("router/claude-msg"));

    let reqs = captured.lock().unwrap().clone();
    let anth_reqs: Vec<_> = reqs
        .iter()
        .filter(|r| r.path.starts_with("/anthropic/custom/messages"))
        .collect();
    assert_eq!(anth_reqs.len(), 2, "both spawned children must hit Anthropic endpoint");
    for ar in anth_reqs {
        assert_eq!(ar.header("x-anthropic-custom"), Some("tok-cred-anth"));
        assert_eq!(ar.body["model"], json!("wire-claude-msg"));
    }

    // Close and cold reopen: persisted `activeBinding.model` stays `"router/claude-msg"` and compatible!
    sess.close().await;
    srv.close().await;

    let srv2 = create_agent_server(make_opts()).unwrap();
    let reopened = srv2.open_session("spawn-multi").await.unwrap();
    assert_eq!(reopened.implementation_info().unwrap()["compatible"], json!(true));
    assert_eq!(
        reopened
            .conversations()
            .get("c_explicit")
            .unwrap()
            .unwrap()
            .record()
            .unwrap()["activeBinding"]["model"],
        json!("router/claude-msg")
    );
    reopened.close().await;
    srv2.close().await;
}

#[tokio::test]
async fn validation_matrix_nulls_output_limit_field_address_and_cross_level_auth_headers() {
    let dir = tempfile::tempdir().unwrap();
    let expect_err = |prov: Value, expected_code: &str| {
        let mut p_opts = ProfileOptions::new("main", "v", "prov/m");
        p_opts.models.allowed = Some(vec!["prov/m".into()]);
        let prof = define_profile(p_opts).unwrap();
        let err = create_agent_server(AgentServerOptions::new(
            dir.path().join(expected_code),
            vec![prof],
            vec![prov],
        ))
        .err()
        .expect("provider should be rejected");
        assert_eq!(err.status, 400);
        assert_eq!(err.code, expected_code);
    };

    let base_prov = |model_patch: Value| {
        let mut model = json!({
            "id": "m",
            "contextTokens": 8_192,
            "maxOutputTokens": 512,
        });
        for (k, v) in model_patch.as_object().unwrap() {
            model[k] = v.clone();
        }
        json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "outputLimitField": "max_completion_tokens",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [model],
        })
    };

    // 1. Explicit null rejections with exact 400 codes
    expect_err(base_prov(json!({"type": null})), "unsupported-provider");
    expect_err(base_prov(json!({"auth": null})), "invalid-auth");
    expect_err(base_prov(json!({"baseUrl": null})), "invalid-provider-url");
    expect_err(base_prov(json!({"endpoint": null})), "invalid-endpoint");
    expect_err(
        base_prov(json!({"outputLimitField": null})),
        "invalid-output-limit-field",
    );
    expect_err(
        base_prov(json!({"endpoint": {"url": null}})),
        "invalid-provider-url",
    );
    expect_err(
        base_prov(json!({"endpoint": {"query": null}})),
        "invalid-endpoint",
    );
    expect_err(
        base_prov(json!({"endpoint": {"headers": null}})),
        "invalid-endpoint",
    );

    // 2. Invalid type / auth / unknown key / endpoint shape / simultaneous URLs / managed headers / outputLimitField
    expect_err(base_prov(json!({"type": "bedrock"})), "unsupported-provider");
    expect_err(
        base_prov(json!({"auth": {"scheme": "basic", "credentialRef": "k"}})),
        "invalid-auth",
    );
    expect_err(base_prov(json!({"bogusField": 1})), "invalid-model");
    expect_err(
        base_prov(json!({"endpoint": {"unknown": true}})),
        "invalid-endpoint",
    );
    expect_err(
        base_prov(json!({
            "baseUrl": "https://a.invalid/v1",
            "endpoint": {"url": "https://b.invalid/v1/chat"}
        })),
        "invalid-provider-url",
    );
    expect_err(
        base_prov(json!({"endpoint": {"headers": {"Authorization": "Bearer x"}}})),
        "invalid-endpoint",
    );
    expect_err(
        base_prov(json!({"endpoint": {"headers": {"X-Api-Key": "x"}}})),
        "invalid-endpoint",
    );
    expect_err(
        base_prov(json!({"endpoint": {"headers": {"X-Dup": "a", "x-dup": "b"}}})),
        "invalid-endpoint",
    );
    expect_err(
        base_prov(json!({"type": "anthropic-messages", "outputLimitField": "max_completion_tokens"})),
        "invalid-output-limit-field",
    );
    expect_err(
        base_prov(json!({"type": "openai-responses", "outputLimitField": "max_tokens"})),
        "invalid-output-limit-field",
    );
    expect_err(
        base_prov(json!({"type": "chat-completions", "outputLimitField": "max_output_tokens"})),
        "invalid-output-limit-field",
    );

    // 3. Cross-level auth.header vs endpoint.headers conflicts
    let mut conflict1 = base_prov(json!({
        "auth": {"scheme": "x-api-key", "header": "X-GW-Auth", "credentialRef": "k2"}
    }));
    conflict1["endpoint"] = json!({"headers": {"x-gw-auth": "v"}});
    expect_err(conflict1, "invalid-endpoint");

    let mut conflict2 = base_prov(json!({
        "endpoint": {"headers": {"x-gw-auth": "v"}}
    }));
    conflict2["auth"] = json!({"scheme": "x-api-key", "header": "X-GW-Auth", "credentialRef": "k1"});
    expect_err(conflict2, "invalid-endpoint");

    // 4. Live HTTP verification of all positive cross-level resolution edge cases:
    //    - outputLimitField inherited when model.type == provider.type, reset when model.type != provider.type
    //    - model.baseUrl clears provider.endpoint.url while preserving inherited query/headers
    //    - model.endpoint: {} inherits provider address/query/headers
    //    - model.endpoint: { headers: {}, query: {} } clears inherited defaults (and resolves auth.header clash!)
    //    - model overriding provider's x-api-key(header: X-GW-Key) -> bearer + setting headers: { X-GW-Key: tag }
    let (base, captured) = spawn_live_router(|req| {
        if req.path.contains("/messages") {
            anthropic_sse_text("ok-anth", None)
        } else {
            chat_sse_text("ok-chat")
        }
    });

    let edge_prov = json!({
        "id": "edge",
        "type": "chat-completions",
        "outputLimitField": "max_tokens",
        "endpoint": {
            "url": format!("{base}/orig/chat/completions"),
            "query": {"q_base": "1"},
            "headers": {"X-Base": "b1", "X-GW-Auth": "from-base"},
        },
        "auth": {"scheme": "x-api-key", "header": "X-GW-Key", "credentialRef": "c-base"},
        "models": [
            {
                // Same type as provider -> inherits outputLimitField = "max_tokens", empty endpoint `{}` inherits all
                "id": "same-type-empty-ep",
                "contextTokens": 8_192,
                "maxOutputTokens": 512,
                "type": "chat-completions",
                "endpoint": {},
            },
            {
                // Model baseUrl clears inherited endpoint.url while preserving inherited query & headers
                "id": "base-url-keeps-opts",
                "contextTokens": 8_192,
                "maxOutputTokens": 512,
                "baseUrl": format!("{base}/override-base"),
            },
            {
                // Cross-protocol type resets outputLimitField; auth overrides to X-GW-Auth while headers: {} clears clash!
                "id": "clear-headers-and-query",
                "contextTokens": 8_192,
                "maxOutputTokens": 512,
                "type": "anthropic-messages",
                "baseUrl": format!("{base}/anth-v1"),
                "auth": {"scheme": "x-api-key", "header": "X-GW-Auth", "credentialRef": "c-anth"},
                "endpoint": {"headers": {}, "query": {}},
            },
            {
                // Model overrides provider x-api-key(X-GW-Key) -> bearer and sets X-GW-Key as static header!
                "id": "bearer-reuses-old-auth-header",
                "contextTokens": 8_192,
                "maxOutputTokens": 512,
                "auth": {"scheme": "bearer", "credentialRef": "c-bearer"},
                "endpoint": {"headers": {"X-GW-Key": "tag-value"}},
            },
        ],
    });

    let mut prof = ProfileOptions::new("main", "Edge check", "edge/same-type-empty-ep");
    prof.models.allowed = Some(vec![
        "edge/same-type-empty-ep".into(),
        "edge/base-url-keeps-opts".into(),
        "edge/clear-headers-and-query".into(),
        "edge/bearer-reuses-old-auth-header".into(),
    ]);

    let live_dir = tempfile::tempdir().unwrap();
    let mut s_opts = AgentServerOptions::new(
        live_dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![edge_prov],
    );
    s_opts.protocol = Some(Arc::new(DefaultProtocol::new()));
    s_opts.resolve_credential = Some(Arc::new(|r: String| {
        Box::pin(async move { Ok(format!("sec-{r}")) })
    }));
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let fg = sess.conversations().foreground().unwrap();

    for m in [
        "edge/same-type-empty-ep",
        "edge/base-url-keeps-opts",
        "edge/clear-headers-and-query",
        "edge/bearer-reuses-old-auth-header",
    ] {
        let _ = fg.probe("ping", Some(m.to_owned()), None, None).await.unwrap();
    }

    let reqs = captured.lock().unwrap().clone();
    assert_eq!(reqs.len(), 4);

    // 0: same-type-empty-ep
    assert_eq!(reqs[0].path, "/orig/chat/completions?q_base=1");
    assert_eq!(reqs[0].header("x-gw-key"), Some("sec-c-base"));
    assert_eq!(reqs[0].header("x-base"), Some("b1"));
    assert!(reqs[0].body.get("max_tokens").is_some());
    assert!(reqs[0].body.get("max_completion_tokens").is_none());

    // 1: base-url-keeps-opts (endpoint.url cleared, baseUrl + chat/completions used, query & headers preserved)
    assert_eq!(reqs[1].path, "/override-base/chat/completions?q_base=1");
    assert_eq!(reqs[1].header("x-gw-key"), Some("sec-c-base"));
    assert_eq!(reqs[1].header("x-base"), Some("b1"));

    // 2: clear-headers-and-query (headers: {} & query: {} cleared inherited values; auth X-GW-Auth sent)
    assert_eq!(reqs[2].path, "/anth-v1/messages");
    assert_eq!(reqs[2].header("x-gw-auth"), Some("sec-c-anth"));
    assert_eq!(reqs[2].header("x-base"), None);
    assert!(reqs[2].body.get("max_tokens").is_some());
    assert!(reqs[2].body.get("max_completion_tokens").is_none());

    // 3: bearer-reuses-old-auth-header
    assert_eq!(reqs[3].path, "/orig/chat/completions?q_base=1");
    assert_eq!(reqs[3].header("authorization"), Some("Bearer sec-c-bearer"));
    assert_eq!(reqs[3].header("x-gw-key"), Some("tag-value"));
    assert_eq!(reqs[3].header("x-base"), None);

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn update_surface_model_b_isolation_case_only_noop_and_model_a_drift() {
    let dir = tempfile::tempdir().unwrap();
    let prov_v1 = router_provider("https://router.example.invalid");

    let mut p_opts = ProfileOptions::new("main", "Surface test", "router/gpt-resp");
    p_opts.models.allowed = Some(vec![
        "router/chat-base".into(),
        "router/gpt-resp".into(),
        "router/claude-msg".into(),
    ]);
    let prof = define_profile(p_opts).unwrap();

    let srv = create_agent_server(AgentServerOptions::new(
        dir.path(),
        vec![prof.clone()],
        vec![prov_v1.clone()],
    ))
    .unwrap();

    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("surf-s1".into());
    let sess = srv.create_session(cs).await.unwrap();
    let hash_before = sess.implementation_info().unwrap()["boundHash"]
        .as_str()
        .unwrap()
        .to_owned();

    // 1. Case-only re-registration of model.endpoint.headers, model.auth.header, and top-level headers -> changed == false!
    let mut prov_case = prov_v1.clone();
    prov_case["endpoint"]["headers"] = json!({"x-gateway": "router-base"});
    prov_case["models"][1]["endpoint"]["headers"] = json!({"x-model-route": "resp"});
    prov_case["models"][2]["auth"]["header"] = json!("x-anthropic-custom");
    prov_case["models"][2]["endpoint"]["headers"] = json!({"x-anth-tenant": "t1"});
    let upd_case = srv
        .update_surface(UpdateSurfacePatch::new().with_providers(vec![prov_case]))
        .await
        .unwrap();
    assert!(!upd_case.changed, "case-only header re-registration must return changed == false");
    assert_eq!(upd_case.generation, 1);

    // 2. Modifying model B (`claude-msg`) overrides returns changed == true,
    //    yet leaves session bound to model A (`gpt-resp`) 100% compatible with identical boundHash!
    let mut prov_mod_b = prov_v1.clone();
    prov_mod_b["models"][2]["endpoint"]["url"] =
        json!("https://router.example.invalid/anthropic/v2/messages");
    let upd_b = srv
        .update_surface(UpdateSurfacePatch::new().with_providers(vec![prov_mod_b.clone()]))
        .await
        .unwrap();
    assert!(upd_b.changed);
    assert_eq!(upd_b.generation, 2);
    let info_after_b = sess.implementation_info().unwrap();
    assert_eq!(info_after_b["compatible"], json!(true));
    assert_eq!(info_after_b["boundHash"], json!(hash_before));
    assert_eq!(info_after_b["availableHash"], json!(hash_before));

    // Close and cold reopen with modified model B: zero drift / zero 409!
    sess.close().await;
    srv.close().await;

    let srv2 = create_agent_server(AgentServerOptions::new(
        dir.path(),
        vec![prof.clone()],
        vec![prov_mod_b.clone()],
    ))
    .unwrap();
    let reopened = srv2.open_session("surf-s1").await.unwrap();
    assert_eq!(reopened.implementation_info().unwrap()["compatible"], json!(true));
    assert_eq!(
        reopened.implementation_info().unwrap()["boundHash"],
        json!(hash_before)
    );
    assert_eq!(
        reopened.implementation_info().unwrap()["availableHash"],
        json!(hash_before)
    );

    // 3. Modifying model A (`gpt-resp`) override via update_surface advances BINDING_KEY for open compatible session!
    let mut prov_mod_a = prov_mod_b.clone();
    prov_mod_a["models"][1]["baseUrl"] = json!("https://router-canary.example.invalid/openai/v1");
    let upd_a = srv2
        .update_surface(UpdateSurfacePatch::new().with_providers(vec![prov_mod_a.clone()]))
        .await
        .unwrap();
    assert!(upd_a.changed);
    let hash_after_a = reopened.implementation_info().unwrap()["boundHash"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(hash_after_a, hash_before);
    assert_eq!(reopened.implementation_info().unwrap()["compatible"], json!(true));

    // Close and reopen against older prov_mod_b: now drift is detected cleanly!
    reopened.close().await;
    srv2.close().await;

    let srv3 = create_agent_server(AgentServerOptions::new(
        dir.path(),
        vec![prof],
        vec![prov_mod_b],
    ))
    .unwrap();
    let drifted = srv3.open_session("surf-s1").await.unwrap();
    assert_eq!(drifted.implementation_info().unwrap()["compatible"], json!(false));
    drifted.close().await;
    srv3.close().await;
}

#[tokio::test]
async fn custom_protocol_decorator_observes_effective_provider_and_preserves_mutations() {
    let (base, captured) = spawn_live_router(|_req| anthropic_sse_text("decorator-ok", None));

    struct CanaryDecorator {
        inner: DefaultProtocol,
        canary_url: String,
        use_stream_with_entry: AtomicBool,
        observed: Arc<Mutex<Vec<Value>>>,
    }

    #[async_trait]
    impl Protocol for CanaryDecorator {
        async fn stream(&self, mut request: Value) -> solaris_agent::Result<ModelStream> {
            self.observed.lock().unwrap().push(request["provider"].clone());
            // Mutate req.provider: redirect URL to canary and inject x-trace-id header!
            request["provider"]["endpoint"]["url"] = json!(self.canary_url);
            request["provider"]["endpoint"]["headers"]["x-trace-id"] = json!("trace-via-stream");
            self.inner.stream(request).await
        }

        async fn stream_with_entry(
            &self,
            mut request: Value,
            entry: &Value,
        ) -> solaris_agent::Result<ModelStream> {
            if !self.use_stream_with_entry.load(Ordering::SeqCst) {
                return self.stream(request).await;
            }
            self.observed.lock().unwrap().push(request["provider"].clone());
            // Verify entry passed to decorator is stripped of transport overrides!
            for k in ["type", "auth", "baseUrl", "endpoint", "outputLimitField"] {
                assert!(entry.get(k).is_none(), "entry leaked {k}");
            }
            request["provider"]["endpoint"]["url"] = json!(self.canary_url);
            request["provider"]["endpoint"]["headers"]["x-trace-id"] =
                json!("trace-via-stream-with-entry");
            self.inner.stream_with_entry(request, entry).await
        }
    }

    let observed = Arc::new(Mutex::new(Vec::new()));
    let decorator = Arc::new(CanaryDecorator {
        inner: DefaultProtocol::new(),
        canary_url: format!("{base}/canary/messages"),
        use_stream_with_entry: AtomicBool::new(false),
        observed: Arc::clone(&observed),
    });

    let dir = tempfile::tempdir().unwrap();
    let prof = define_profile(ProfileOptions::new("main", "Decorator", "router/claude-msg")).unwrap();
    let mut opts = AgentServerOptions::new(dir.path(), vec![prof], vec![router_provider(&base)]);
    opts.protocol = Some(Arc::clone(&decorator) as Arc<dyn Protocol>);
    opts.resolve_credential = Some(Arc::new(|r: String| {
        Box::pin(async move { Ok(format!("key-{r}")) })
    }));

    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Call 1: delegates via `inner.stream(mutated_req)`
    sess.submit("call 1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Call 2: delegates via `inner.stream_with_entry(mutated_req, entry)`
    decorator.use_stream_with_entry.store(true, Ordering::SeqCst);
    sess.submit("call 2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Verify decorator observed effective resolved provider (with stripped models[])
    let obs = observed.lock().unwrap().clone();
    assert_eq!(obs.len(), 2);
    for p in &obs {
        assert_eq!(p["id"], json!("router"));
        assert_eq!(p["type"], json!("anthropic-messages"));
        assert_eq!(p["auth"]["credentialRef"], json!("cred-anth"));
        for m in p["models"].as_array().unwrap() {
            for k in ["type", "auth", "baseUrl", "endpoint", "outputLimitField"] {
                assert!(m.get(k).is_none(), "eff.models leaked {k}");
            }
        }
    }

    // Verify live HTTP server received BOTH canary redirects and injected headers (NOT clobbered!)
    let reqs = captured.lock().unwrap().clone();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].path, "/canary/messages?gw=default");
    assert_eq!(reqs[0].header("x-trace-id"), Some("trace-via-stream"));
    assert_eq!(reqs[0].header("x-anthropic-custom"), Some("key-cred-anth"));
    assert_eq!(reqs[1].path, "/canary/messages?gw=default");
    assert_eq!(
        reqs[1].header("x-trace-id"),
        Some("trace-via-stream-with-entry")
    );
    assert_eq!(reqs[1].header("x-anthropic-custom"), Some("key-cred-anth"));

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn shared_wire_model_id_unambiguous_via_agent_server_and_ambiguous_on_direct_stream() {
    let (base, captured) = spawn_live_router(|req| {
        if req.path.contains("/responses") {
            responses_sse_text("resp-shared-ok", None)
        } else if req.path.contains("/messages") {
            anthropic_sse_text("anth-shared-ok", None)
        } else {
            chat_sse_text("chat-unique-ok")
        }
    });

    let shared_prov = json!({
        "id": "router",
        "type": "chat-completions",
        "baseUrl": format!("{base}/chat/v1"),
        "auth": {"scheme": "bearer", "credentialRef": "c-base"},
        "models": [
            {
                "id": "shared-resp",
                "wireModelId": "shared-wire",
                "contextTokens": 64_000,
                "maxOutputTokens": 4_096,
                "type": "openai-responses",
                "baseUrl": format!("{base}/resp/v1"),
                "auth": {"scheme": "bearer", "credentialRef": "c-resp"},
            },
            {
                "id": "shared-anth",
                "wireModelId": "shared-wire",
                "contextTokens": 64_000,
                "maxOutputTokens": 4_096,
                "type": "anthropic-messages",
                "baseUrl": format!("{base}/anth/v1"),
                "auth": {"scheme": "x-api-key", "credentialRef": "c-anth"},
            },
            {
                "id": "unique-anth",
                "wireModelId": "unique-wire-anth",
                "contextTokens": 64_000,
                "maxOutputTokens": 4_096,
                "type": "anthropic-messages",
                "baseUrl": format!("{base}/direct-anth/v1"),
                "auth": {"scheme": "x-api-key", "credentialRef": "c-direct"},
            },
        ],
    });

    // 1. Direct `DefaultProtocol::new().stream(raw)` with ambiguous shared `wireModelId` MUST reject 400 invalid-model!
    let direct_proto = DefaultProtocol::new();
    let ambig_err: Error = match direct_proto
        .stream(json!({
            "provider": shared_prov,
            "payload": {
                "model": "shared-wire",
                "messages": [{"role": "user", "content": "hi"}],
                "maxOutputTokens": 64,
            },
            "secret": "sk-direct",
        }))
        .await
    {
        Ok(_) => panic!("direct stream on shared wireModelId must reject ambiguity"),
        Err(err) => err,
    };
    assert_eq!(ambig_err.status, 400);
    assert_eq!(ambig_err.code, "invalid-model");

    // 2. Direct `DefaultProtocol::new().stream(raw)` with UNIQUE `wireModelId` resolves overrides & routes to Anthropic!
    let mut direct_stream = direct_proto
        .stream(json!({
            "provider": shared_prov,
            "payload": {
                "model": "unique-wire-anth",
                "messages": [{"role": "user", "content": "hi direct"}],
                "maxOutputTokens": 64,
            },
            "secret": "sk-direct-anth",
        }))
        .await
        .unwrap();
    let mut got_result = false;
    while let Some(ev) = direct_stream.next().await {
        let ev = ev.unwrap();
        if ev["type"] == "result" {
            assert_eq!(ev["text"], json!("anth-shared-ok"));
            got_result = true;
        }
    }
    assert!(got_result);

    // 3. Via `AgentServer` with BOTH `protocol: Some(DefaultProtocol::new())` AND `protocol: None`
    //    (built-in `stream_selected`): BOTH `router/shared-resp` AND `router/shared-anth` route unambiguously!
    for explicit_default in [true, false] {
        let mut prof = ProfileOptions::new("main", "Shared wire", "router/shared-resp");
        prof.models.allowed = Some(vec!["router/shared-resp".into(), "router/shared-anth".into()]);

        let dir = tempfile::tempdir().unwrap();
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(prof).unwrap()],
            vec![shared_prov.clone()],
        );
        if explicit_default {
            opts.protocol = Some(Arc::new(DefaultProtocol::new()));
        }
        opts.resolve_credential = Some(Arc::new(|r: String| {
            Box::pin(async move { Ok(format!("sec-{r}")) })
        }));
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("main"))
            .await
            .unwrap();
        let fg = sess.conversations().foreground().unwrap();
        let r1 = fg
            .probe("to resp", Some("router/shared-resp".to_owned()), None, None)
            .await
            .unwrap()
            .unwrap();
        let r2 = fg
            .probe("to anth", Some("router/shared-anth".to_owned()), None, None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r1["text"], json!("resp-shared-ok"));
        assert_eq!(r2["text"], json!("anth-shared-ok"));

        sess.close().await;
        srv.close().await;
    }

    let reqs = captured.lock().unwrap().clone();
    assert_eq!(reqs.len(), 5);
    assert_eq!(reqs[0].path, "/direct-anth/v1/messages");
    assert_eq!(reqs[0].header("x-api-key"), Some("sk-direct-anth"));
    for pair in [1usize, 3usize] {
        assert_eq!(reqs[pair].path, "/resp/v1/responses");
        assert_eq!(reqs[pair].header("authorization"), Some("Bearer sec-c-resp"));
        assert_eq!(reqs[pair + 1].path, "/anth/v1/messages");
        assert_eq!(reqs[pair + 1].header("x-api-key"), Some("sec-c-anth"));
    }
}
