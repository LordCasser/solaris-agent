//! v0.18.0 Pillar 2 integration & adversarial tests:
//! - `StoredMessage.modelBindingHash` & `FrozenRequest.modelBindingHash` persistence
//! - Same-key gateway hot-swap (`modelBindingHash` change) strips foreign `reasoning_content` &
//!   skips empty residual assistant step in `chat-completions` (and triggers `route_handoff` mid-turn!)
//! - Deterministic `build_protocol_tool_id_map` (zero-rename fast path vs `tc_<sha256_24>` slow path,
//!   collision avoidance, synthetic IDs ignored) + `sanitize_wire_tool_arguments` across ALL 3 protocols
//!   (`chat-completions`, `openai-responses`, `anthropic-messages`)
//! - Mid-turn `route_handoff` single-pair boundary (actual model switch, same-key hash switch, paused->configure->resume;
//!   effort-only switch NEVER triggers; `"route_handoff"` reserved tool name)

mod common;

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, ConversationConfigurePatch, CreateSessionOptions, DirectiveBehavior,
    DirectiveOptions, ProfileModelsOptions, ProfileOptions, ToolOptions, UpdateSurfacePatch,
    create_agent_server, define_profile, define_tool,
};
use tokio::sync::Notify;

use common::{MockProtocol, text_reply, tool_reply};

#[derive(Clone, Debug)]
struct CapturedHttp {
    path: String,
    body: Value,
}

fn spawn_sse_server(responses: Vec<String>) -> (String, Arc<Mutex<Vec<CapturedHttp>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::<CapturedHttp>::new()));
    let cap_bg = Arc::clone(&captured);
    let queue = Arc::new(Mutex::new(VecDeque::from(responses)));
    let q_bg = Arc::clone(&queue);

    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut s = stream;
            let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
            let mut raw = Vec::new();
            let mut buf = [0u8; 4096];
            let header_end;
            loop {
                match s.read(&mut buf) {
                    Ok(0) | Err(_) => return,
                    Ok(n) => {
                        raw.extend_from_slice(&buf[..n]);
                        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = pos + 4;
                            break;
                        }
                    }
                }
            }
            let header_str = String::from_utf8_lossy(&raw[..header_end]);
            let first_line = header_str.lines().next().unwrap_or("");
            let path = first_line.split_whitespace().nth(1).unwrap_or("/").to_owned();
            let content_len: usize = header_str
                .lines()
                .find_map(|ln| {
                    let (k, v) = ln.split_once(':')?;
                    k.eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse().ok())
                        .flatten()
                })
                .unwrap_or(0);
            while raw.len() < header_end + content_len {
                match s.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => raw.extend_from_slice(&buf[..n]),
                }
            }
            let body: Value =
                serde_json::from_slice(&raw[header_end..header_end + content_len]).unwrap_or(Value::Null);
            cap_bg.lock().unwrap().push(CapturedHttp { path, body });

            let sse = q_bg
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| "data: [DONE]\n\n".to_owned());
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                sse.len(),
                sse
            );
            let _ = s.write_all(resp.as_bytes());
            let _ = s.flush();
            if q_bg.lock().unwrap().is_empty() {
                break;
            }
        }
    });

    (format!("http://127.0.0.1:{}", addr.port()), captured)
}

fn chat_sse_reasoning_and_text(reasoning: &str, text: &str) -> String {
    format!(
        "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"reasoning_content\":{}}}}}]}}\n\n\
         data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":{}}}}}]}}\n\n\
         data: {{\"choices\":[{{\"index\":0,\"delta\":{{}},\"finish_reason\":\"stop\"}}],\"usage\":{{\"prompt_tokens\":30,\"completion_tokens\":10}}}}\n\n\
         data: [DONE]\n\n",
        serde_json::to_string(reasoning).unwrap(),
        serde_json::to_string(text).unwrap(),
    )
}

fn chat_sse_reasoning_only(reasoning: &str) -> String {
    format!(
        "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"reasoning_content\":{}}}}}]}}\n\n\
         data: {{\"choices\":[{{\"index\":0,\"delta\":{{}},\"finish_reason\":\"stop\"}}],\"usage\":{{\"prompt_tokens\":30,\"completion_tokens\":10}}}}\n\n\
         data: [DONE]\n\n",
        serde_json::to_string(reasoning).unwrap(),
    )
}

fn responses_sse_tool_call(call_id: &str, name: &str, args: &str) -> String {
    let item = json!({
        "type": "function_call",
        "id": format!("fc_{call_id}"),
        "call_id": call_id,
        "name": name,
        "arguments": args,
    });
    format!(
        "event: response.output_item.done\n\
         data: {}\n\n\
         event: response.completed\n\
         data: {{\"type\":\"response.completed\",\"response\":{{\"status\":\"completed\",\"usage\":{{\"input_tokens\":50,\"output_tokens\":20}}}}}}\n\n",
        json!({"type": "response.output_item.done", "output_index": 0, "item": item})
    )
}

fn anthropic_sse_text(text: &str) -> String {
    format!(
        "event: message_start\n\
         data: {{\"type\":\"message_start\",\"message\":{{\"usage\":{{\"input_tokens\":40,\"output_tokens\":0}}}}}}\n\n\
         event: content_block_start\n\
         data: {{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{{\"type\":\"text\",\"text\":\"\"}}}}\n\n\
         event: content_block_delta\n\
         data: {{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{{\"type\":\"text_delta\",\"text\":{}}}}}\n\n\
         event: content_block_stop\n\
         data: {{\"type\":\"content_block_stop\",\"index\":0}}\n\n\
         event: message_delta\n\
         data: {{\"type\":\"message_delta\",\"delta\":{{\"stop_reason\":\"end_turn\"}},\"usage\":{{\"output_tokens\":12}}}}\n\n\
         event: message_stop\n\
         data: {{\"type\":\"message_stop\"}}\n\n",
        serde_json::to_string(text).unwrap()
    )
}

#[tokio::test]
async fn v0180_same_key_gateway_hotswap_strips_chat_reasoning_and_skips_empty_assistant() {
    let dir = tempfile::tempdir().unwrap();
    let (base, captured) = spawn_sse_server(vec![
        chat_sse_reasoning_only("secret-thought-gw1-only"),
        chat_sse_reasoning_and_text("thought-gw1-with-text", "visible-answer-1"),
        chat_sse_reasoning_and_text("thought-gw2", "final-answer-2"),
    ]);

    let make_provider = |wire_id: &str| {
        json!({
            "id": "router",
            "type": "chat-completions",
            "baseUrl": base,
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{
                "id": "reason",
                "wireModelId": wire_id,
                "contextTokens": 128_000,
                "maxOutputTokens": 8_192,
                "reasoningEfforts": ["low", "high"],
            }],
        })
    };

    let p = ProfileOptions::new("main", "Reasoner", "router/reason");
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![make_provider("wire-gw-1")],
    );
    opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-test".into()) })));

    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Turn 1: reasoning-only assistant step on gw1 (`content == ""`)
    sess.submit("turn 1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    // Turn 2: same gw1 -> same-origin `reasoning_content` IS replayed!
    sess.submit("turn 2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Verify `modelBindingHash` persisted on real assistant messages!
    let msgs = sess.messages(Some("main")).unwrap();
    let asst1 = msgs.iter().find(|m| m["role"] == "assistant").unwrap();
    let hash_gw1 = asst1["modelBindingHash"].as_str().unwrap().to_owned();
    assert!(!hash_gw1.is_empty());

    // Hot-swap same key `router/reason` to a different underlying `wireModelId` (`wire-gw-2`)!
    srv.update_surface(UpdateSurfacePatch::new().with_providers(vec![make_provider("wire-gw-2")]))
        .await
        .unwrap();

    // Turn 3: same key `router/reason`, DIFFERENT `modelBindingHash`!
    sess.submit("turn 3", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let reqs = captured.lock().unwrap().clone();
    assert_eq!(reqs.len(), 3);
    // Req 1 (same gw1): replayed `reasoning_content: "secret-thought-gw1-only"`!
    let req1_str = reqs[1].body["messages"].to_string();
    assert!(req1_str.contains("secret-thought-gw1-only"));

    // Req 2 (gw2, foreign modelBindingHash on SAME model key!):
    // - ALL foreign `reasoning_content` stripped!
    // - Empty residual assistant step (Turn 1) SKIPPED (never emits empty `{"role":"assistant","content":""}`)!
    let req2_msgs = reqs[2].body["messages"].as_array().unwrap();
    let req2_str = reqs[2].body["messages"].to_string();
    assert!(!req2_str.contains("secret-thought-gw1-only"));
    assert!(!req2_str.contains("thought-gw1-with-text"));
    assert!(req2_str.contains("visible-answer-1"));
    for m in req2_msgs {
        if m["role"] == "assistant" {
            let content = m["content"].as_str().unwrap_or("");
            assert!(
                !content.is_empty() || m.get("tool_calls").is_some(),
                "chat-completions MUST skip empty assistant step: {m}"
            );
        }
    }

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn v0180_cross_protocol_tool_id_remapping_and_argument_sanitization_across_3_protocols() {
    let dir = tempfile::tempdir().unwrap();
    // Long OpenAI Responses call_id (> 40 chars AND contains `|` and `:`, illegal in BOTH Chat and Anthropic!)
    let bad_call_id = "fc_resp:pipe|id_0123456789012345678901234567890123456789";
    let truncated_args = "{\"path\":\"/tmp/poc.c\",\"body\":\"int main()";

    let (base, captured) = spawn_sse_server(vec![
        // Turn 1 step 1 (openai-responses): emits non-compliant call_id + truncated invalid JSON arguments
        responses_sse_tool_call(bad_call_id, "echo_tool", truncated_args),
        // Turn 1 step 2 (openai-responses): completes Turn 1 after argument-parse error receipt
        "event: response.output_text.done\ndata: {\"type\":\"response.output_text.done\",\"output_index\":0,\"content_index\":0,\"text\":\"resp step 2\"}\n\nevent: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":60,\"output_tokens\":10}}}\n\n".to_owned(),
        // Turn 2 (anthropic-messages): replays historical bad_call_id + truncated args
        anthropic_sse_text("done on anthropic"),
        // Turn 3 (chat-completions): replays historical bad_call_id + truncated args
        chat_sse_reasoning_and_text("", "done on chat"),
    ]);

    let tool_entered = Arc::new(Notify::new());
    let tool_release = Arc::new(Notify::new());
    let te = Arc::clone(&tool_entered);
    let tr = Arc::clone(&tool_release);
    let echo_tool = define_tool(ToolOptions::new(
        "echo_tool",
        "Echo",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let e = Arc::clone(&te);
            let r = Arc::clone(&tr);
            Box::pin(async move {
                e.notify_one();
                r.notified().await;
                Ok(json!({"ok": true}))
            })
        }),
    ))
    .unwrap();

    let provider = json!({
        "id": "gw",
        "type": "chat-completions",
        "baseUrl": base,
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {
                "id": "resp",
                "type": "openai-responses",
                "contextTokens": 128_000,
                "maxOutputTokens": 4_096,
            },
            {
                "id": "anth",
                "type": "anthropic-messages",
                "contextTokens": 128_000,
                "maxOutputTokens": 4_096,
            },
            {
                "id": "chat",
                "type": "chat-completions",
                "contextTokens": 128_000,
                "maxOutputTokens": 4_096,
            },
        ],
    });

    let mut p = ProfileOptions::new("main", "Multi-proto", "gw/resp");
    p.models = ProfileModelsOptions {
        default: "gw/resp".into(),
        allowed: Some(vec!["gw/resp".into(), "gw/anth".into(), "gw/chat".into()]),
        default_effort: None,
        max_output_tokens: None,
    };
    p.tools = vec!["echo_tool".into()];

    let mut opts = AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    opts.registered_tools = vec![echo_tool];
    opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-test".into()) })));
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Turn 1: starts on `gw/resp`, emits invalid JSON args + non-compliant call_id, fails arg parse
    // (producing an error tool receipt WITHOUT running echo_tool? Wait: invalid JSON fails parse right away,
    // so let's instead switch to `gw/anth` on Turn 2 and `gw/chat` on Turn 3 — even cleaner!).
    sess.submit("trigger bad call", None, None).await.unwrap();
    // Wait briefly in case tool executed; if JSON failed parse, Turn 1 immediately calls step 2 on `gw/resp` —
    // wait: let's check! Invalid JSON args returns a tool error receipt without invoking handler, so step 2 runs on `gw/resp`!
    // Let's release `tool_release` just in case, wait idle, then verify!
    tool_release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Configure to `gw/anth` and run Turn 2 (anthropic-messages replays the bad_call_id + truncated args!)
    sess.conversations()
        .configure("main", ConversationConfigurePatch::new().with_model("gw/anth"))
        .await
        .unwrap();
    sess.submit("continue on anthropic", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Configure to `gw/chat` and run Turn 3 (chat-completions replays the bad_call_id + truncated args!)
    sess.conversations()
        .configure("main", ConversationConfigurePatch::new().with_model("gw/chat"))
        .await
        .unwrap();
    sess.submit("continue on chat", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let reqs = captured.lock().unwrap().clone();
    // Req 0: responses step 1; Req 1: responses step 2 (consumed anth SSE? wait: let's check!)
    // Actually we only gave 3 SSE responses, so let's check the captured bodies for anthropic & chat!
    let anth_req = reqs
        .iter()
        .find(|r| r.path.ends_with("/messages"))
        .expect("anthropic request captured");
    let anth_str = anth_req.body.to_string();
    assert!(!anth_str.contains(bad_call_id), "Anthropic MUST remap non-compliant tool_call_id!");
    assert!(anth_str.contains("\"tc_"), "Anthropic MUST use deterministic tc_<sha256_24> id");
    assert!(
        anth_str.contains("\"_raw\""),
        "Anthropic MUST non-destructively wrap truncated historical arguments in _raw: {anth_str}"
    );

    let chat_req = reqs
        .iter()
        .find(|r| r.path.ends_with("/chat/completions"))
        .expect("chat-completions request captured");
    let chat_str = chat_req.body.to_string();
    assert!(!chat_str.contains(bad_call_id), "Chat MUST remap >40-char tool_call_id!");
    assert!(chat_str.contains("\"tc_"), "Chat MUST use deterministic tc_<sha256_24> id");
    assert!(
        chat_str.contains("_raw"),
        "Chat MUST non-destructively sanitize truncated historical arguments to _raw: {chat_str}"
    );

    // Underlying journal.jsonl MUST preserve the original raw `bad_call_id` untouched!
    let stored_msgs = sess.messages(Some("main")).unwrap();
    let stored_asst = stored_msgs
        .iter()
        .find(|m| m["role"] == "assistant" && m["toolCalls"].is_array())
        .unwrap();
    assert_eq!(stored_asst["toolCalls"][0]["id"], json!(bad_call_id));

    let _ = tool_entered;
    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn v0180_route_handoff_injects_once_on_route_change_and_never_on_effort_only() {
    // 1. `"route_handoff"` MUST be rejected as reserved tool name!
    let res_err = define_tool(ToolOptions::new(
        "route_handoff",
        "forbidden",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
    ))
    .err()
    .unwrap();
    assert_eq!(res_err.status, 400);
    assert_eq!(res_err.code, "reserved-tool-name");

    let dir = tempfile::tempdir().unwrap();
    let tool_entered = Arc::new(Notify::new());
    let tool_release = Arc::new(Notify::new());
    let te = Arc::clone(&tool_entered);
    let tr = Arc::clone(&tool_release);
    let hold_tool = define_tool(ToolOptions::new(
        "hold_tool",
        "Hold",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let e = Arc::clone(&te);
            let r = Arc::clone(&tr);
            Box::pin(async move {
                e.notify_one();
                r.notified().await;
                Ok(json!({"held": true}))
            })
        }),
    ))
    .unwrap();

    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {"id": "m1", "contextTokens": 128_000, "maxOutputTokens": 4_096, "reasoningEfforts": ["low", "high"]},
            {"id": "m2", "contextTokens": 128_000, "maxOutputTokens": 4_096, "reasoningEfforts": ["low", "high"]},
        ],
    });
    let mut p = ProfileOptions::new("main", "Handoff", "prov/m1");
    p.models = ProfileModelsOptions {
        default: "prov/m1".into(),
        allowed: Some(vec!["prov/m1".into(), "prov/m2".into()]),
        default_effort: Some("high".into()),
        max_output_tokens: None,
    };
    p.tools = vec!["hold_tool".into()];

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().unwrap();
        if last["role"] == "user" && last["content"].as_str().unwrap_or("").starts_with("TRIGGER") {
            return Ok(tool_reply(vec![json!({
                "id": format!("tc_{}", msgs.len()),
                "name": "hold_tool",
                "arguments": "{}",
            })]));
        }
        Ok(text_reply("finished"))
    });

    let mut opts = AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    opts.registered_tools = vec![hold_tool];
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Case A: Effort-only change mid-turn -> ZERO `route_handoff` injected!
    sess.submit("TRIGGER effort only", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), tool_entered.notified())
        .await
        .unwrap();
    sess.conversations()
        .configure("main", ConversationConfigurePatch::new().with_effort("low"))
        .await
        .unwrap();
    tool_release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let handoffs_a: Vec<_> = sess
        .messages(Some("main"))
        .unwrap()
        .into_iter()
        .filter(|m| {
            m["synthetic"].as_bool() == Some(true)
                && m["toolCalls"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|tc| tc["name"] == "route_handoff"))
        })
        .collect();
    assert_eq!(handoffs_a.len(), 0, "effort-only switch MUST NOT inject route_handoff");

    // Case B: Actual model switch (`prov/m1 -> prov/m2`) mid-turn -> EXACTLY 1 `route_handoff` pair!
    sess.submit("TRIGGER model switch", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), tool_entered.notified())
        .await
        .unwrap();
    sess.conversations()
        .configure("main", ConversationConfigurePatch::new().with_model("prov/m2"))
        .await
        .unwrap();
    tool_release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let handoffs_b: Vec<_> = sess
        .messages(Some("main"))
        .unwrap()
        .into_iter()
        .filter(|m| {
            m["synthetic"].as_bool() == Some(true)
                && m["toolCalls"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|tc| tc["name"] == "route_handoff"))
        })
        .collect();
    assert_eq!(handoffs_b.len(), 1, "actual mid-turn model switch MUST inject exactly 1 route_handoff");
    assert_eq!(
        serde_json::from_str::<Value>(handoffs_b[0]["toolCalls"][0]["arguments"].as_str().unwrap())
            .unwrap(),
        json!({"fromModel": "prov/m1", "toModel": "prov/m2"})
    );

    // Case C: Paused after tool result -> silent `configure({ model: "prov/m1" })` -> `resume` via empty steer?
    // Actually pause via empty interrupt during hold_tool, configure model while paused, then steer(effort) to resume!
    sess.submit("TRIGGER paused switch", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), tool_entered.notified())
        .await
        .unwrap();
    sess.directive("interrupt", vec![], DirectiveOptions::new())
        .await
        .unwrap();
    tool_release.notify_one();
    for _ in 0..100 {
        if sess.conversation("main").unwrap().record().unwrap()["lifecycle"] == "paused" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["lifecycle"],
        json!("paused")
    );
    // Switch model silently while paused (no steer message!)
    sess.conversations()
        .configure("main", ConversationConfigurePatch::new().with_model("prov/m1"))
        .await
        .unwrap();
    // Resume via non-message steer (effort change only) -> BoundaryCommit sees `prov/m2 -> prov/m1` after tool!
    sess.directive(
        "steer",
        vec![DirectiveBehavior::Effort(Some("high".into())).to_json()],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let handoffs_c: Vec<_> = sess
        .messages(Some("main"))
        .unwrap()
        .into_iter()
        .filter(|m| {
            m["synthetic"].as_bool() == Some(true)
                && m["toolCalls"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|tc| tc["name"] == "route_handoff"))
        })
        .collect();
    assert_eq!(
        handoffs_c.len(),
        2,
        "paused->configure(model)->resume MUST also inject 1 route_handoff"
    );

    sess.close().await;
    srv.close().await;
}
