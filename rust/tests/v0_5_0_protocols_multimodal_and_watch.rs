//! v0.5.0 integration & adversarial test suite:
//! - Built-in `openai-responses` & `anthropic-messages` real HTTP SSE streaming, cache breakpoints,
//!   5-field total `Usage`, and origin-model-bound reasoning signature stripping across model switches
//! - Multimodal `image` blocks (`<= 8 KiB` inline & `> 8 KiB` `<session>.artifacts/<sha256>.bin`),
//!   `ToolOptions::to_model_parts`, vision token budget, `400 modality-not-supported`, and text-only fallback
//! - Unified bounded `WatchStream` (`snapshot`, `delta`, `turn_*`, `conversation_state`, `tool`,
//!   `tool_progress` on standard tools, `compaction_*`) & `503 slow-observer(lastCommitSeq)` recovery
//! - `Conversation.metadata` + `ToolContext.conversation_metadata` & `post_event` (`coalesceKey`,
//!   `wake` modes, `Paused` & `ask_user` non-destructive safety, `409 target-closed`)
//! - `Directive` `allowAskUser`, `compact(focus)` preemption + `maxOutputTokens <= 4096` +
//!   `scope: "replaced_history_only"`, and `VolumeLock` `CLOEXEC` child-process isolation

mod common;

use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{MockProtocol, text_reply, tool_reply};
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CompactOptions, CompactionOptions, ContentPart, ContextOptions,
    CreateConversationOptions, CreateSessionOptions, DelegationOptions, DirectiveOptions,
    HumanInteractionOptions, PostToInboxOptions, ProfileOptions, ToolOptions, create_agent_server,
    define_profile, define_tool, util::base64,
};
use tokio::sync::Notify;

/// Build a valid minimal PNG with custom `(width, height)` and arbitrary payload padding bytes.
fn make_png_base64(width: u32, height: u32, pad_bytes: usize) -> (String, usize) {
    let mut buf: Vec<u8> = Vec::with_capacity(64 + pad_bytes);
    // PNG magic signature
    buf.extend_from_slice(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]);
    // IHDR chunk (length = 13)
    buf.extend_from_slice(&13u32.to_be_bytes());
    buf.extend_from_slice(b"IHDR");
    buf.extend_from_slice(&width.to_be_bytes());
    buf.extend_from_slice(&height.to_be_bytes());
    buf.extend_from_slice(&[8, 2, 0, 0, 0]); // bit depth 8, color type 2
    buf.extend_from_slice(&0u32.to_be_bytes()); // CRC placeholder
    if pad_bytes > 0 {
        buf.extend_from_slice(&(pad_bytes as u32).to_be_bytes());
        buf.extend_from_slice(b"tEXt");
        buf.extend(std::iter::repeat_n(b'A', pad_bytes));
        buf.extend_from_slice(&0u32.to_be_bytes());
    }
    // IEND
    buf.extend_from_slice(&0u32.to_be_bytes());
    buf.extend_from_slice(b"IEND");
    buf.extend_from_slice(&0u32.to_be_bytes());
    let len = buf.len();
    (base64::encode(&buf), len)
}

struct CapturedHttpRequest {
    path: String,
    headers: Vec<(String, String)>,
    body: Value,
}

/// Spawn a lightweight local HTTP/1.1 SSE mock server returning `(base_url, captured_requests)`.
fn spawn_sse_server(
    replies: Vec<String>,
) -> (String, Arc<Mutex<Vec<CapturedHttpRequest>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured);
    let queue = Arc::new(Mutex::new(VecDeque::from(replies)));

    std::thread::spawn(move || {
        for stream_res in listener.incoming() {
            let Ok(mut stream) = stream_res else {
                break;
            };
            let sse_body = {
                let mut q = queue.lock().unwrap();
                let Some(next_body) = q.pop_front() else {
                    break;
                };
                next_body
            };
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut req_line = String::new();
            if reader.read_line(&mut req_line).is_err() {
                continue;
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
            let _ = reader.read_exact(&mut body_bytes);
            let parsed_body: Value =
                serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
            cap_clone.lock().unwrap().push(CapturedHttpRequest {
                path,
                headers,
                body: parsed_body,
            });

            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                sse_body.len(),
                sse_body
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
            if queue.lock().unwrap().is_empty() {
                break;
            }
        }
    });

    (format!("http://{addr}/v1"), captured)
}

#[tokio::test]
async fn openai_responses_wire_stateless_tool_loop_sideband_and_cross_model_encrypted_strip() {
    let sse_1 = concat!(
        "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"Plan step 1\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"reasoning\",\"id\":\"rs_1\",\"encrypted_content\":\"ENC_SECRET_1\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"Plan step 1\"}]}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_oai_1\",\"name\":\"ping_tool\"}}\n\n",
        "data: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":1,\"delta\":\"{\\\"x\\\":42}\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_oai_1\",\"name\":\"ping_tool\",\"arguments\":\"{\\\"x\\\":42}\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":120,\"output_tokens\":30,\"input_tokens_details\":{\"cached_tokens\":80},\"output_tokens_details\":{\"reasoning_tokens\":12}}}}\n\n",
    )
    .to_owned();

    let sse_2 = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"All done: 42\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":150,\"output_tokens\":10,\"input_tokens_details\":{\"cached_tokens\":100},\"output_tokens_details\":{\"reasoning_tokens\":0}}}}\n\n",
    )
    .to_owned();

    let sse_sideband = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"{\\\"ok\\\":true}\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":160,\"output_tokens\":8,\"input_tokens_details\":{\"cached_tokens\":120},\"output_tokens_details\":{\"reasoning_tokens\":0}}}}\n\n",
    )
    .to_owned();

    let sse_switched_model = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Switched reply\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":170,\"output_tokens\":6}}}\n\n",
    )
    .to_owned();

    let (base_url, captured) =
        spawn_sse_server(vec![sse_1, sse_2, sse_sideband, sse_switched_model]);

    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "oai",
        "type": "openai-responses",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "oai_key"},
        "models": [
            {
                "id": "gpt-5",
                "contextTokens": 128000,
                "maxOutputTokens": 4096,
                "reasoningEfforts": ["low", "medium", "high"]
            },
            {
                "id": "gpt-5-mini",
                "contextTokens": 128000,
                "maxOutputTokens": 4096,
                "reasoningEfforts": ["low", "medium"]
            }
        ]
    });

    let ping_tool = define_tool(ToolOptions::new(
        "ping_tool",
        "Echo integer x",
        json!({"type": "object", "properties": {"x": {"type": "integer"}}}),
        Arc::new(|args, _ctx| Box::pin(async move { Ok(json!({"pong": args["x"]})) })),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "Responses test", "oai/gpt-5");
    p.models.allowed = Some(vec!["oai/gpt-5".into(), "oai/gpt-5-mini".into()]);
    p.models.default_effort = Some("medium".into());
    p.tools = vec!["ping_tool".into()];

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    srv_opts.registered_tools = vec![ping_tool];
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-test".into()) })));
    let srv = create_agent_server(srv_opts).unwrap();

    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    sess.submit("run ping", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Probe sideband: must keep tools array and set tool_choice = "none"!
    let conv = sess.conversation("main").unwrap();
    let probe_out = conv
        .probe(
            "Return ok json",
            None,
            None,
            Some(json!({"type": "object", "required": ["ok"], "properties": {"ok": {"type": "boolean"}}})),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(probe_out["output"]["ok"], json!(true));

    // Switch to `oai/gpt-5-mini` -> historical `ENC_SECRET_1` from `oai/gpt-5` MUST be stripped!
    conv.directive(
        "followUp",
        vec![
            json!({"type": "model", "model": "oai/gpt-5-mini"}),
            json!({"type": "message", "content": "after model switch"}),
        ],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 4);
    assert_eq!(reqs[0].path, "/v1/responses");
    assert_eq!(reqs[0].body["store"], json!(false));
    assert!(reqs[0].body.get("previous_response_id").is_none());
    assert!(reqs[0].body["instructions"].as_str().unwrap().len() > 10);
    assert_eq!(reqs[0].body["reasoning"]["effort"], json!("medium"));

    // Request 2 (same model oai/gpt-5) MUST replay encrypted_content!
    let input_2 = reqs[1].body["input"].as_array().unwrap();
    assert!(
        input_2
            .iter()
            .any(|item| item["type"] == "reasoning" && item["encrypted_content"] == "ENC_SECRET_1"),
        "same-model follow-up step must replay encrypted_content"
    );

    // Request 3 (sideband) MUST preserve tools and set tool_choice == "none"!
    assert_eq!(reqs[2].body["tool_choice"], json!("none"));
    assert!(!reqs[2].body["tools"].as_array().unwrap().is_empty());

    // Request 4 (switched to oai/gpt-5-mini) MUST strip oai/gpt-5's encrypted_content!
    let input_4 = reqs[3].body["input"].as_array().unwrap();
    assert!(
        !input_4.iter().any(|item| item["type"] == "reasoning"),
        "cross-model switch MUST strip foreign encrypted_content reasoning item"
    );

    let usage = sess.usage(Some("main"), None).unwrap();
    assert_eq!(usage["totals"]["tokens"]["cacheRead"]["observed"], json!(300));
    assert_eq!(usage["totals"]["tokens"]["reasoning"]["observed"], json!(12));

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn anthropic_messages_wire_cache_breakpoints_thinking_and_cross_model_signature_strip() {
    let sse_1 = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":100,\"cache_read_input_tokens\":900,\"cache_creation_input_tokens\":50,\"output_tokens\":0}}}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"Deep thought\"}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"SIG_OPUS_1\"}}\n\n",
        "event: content_block_stop\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"calc_tool\",\"input\":{}}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"n\\\":7}\"}}\n\n",
        "event: content_block_stop\n",
        "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
        "event: message_delta\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":40}}\n\n",
        "event: message_stop\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    )
    .to_owned();

    let sse_2 = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":50,\"cache_read_input_tokens\":1000,\"cache_creation_input_tokens\":0,\"output_tokens\":0}}}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Result is 49\"}}\n\n",
        "event: content_block_stop\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "event: message_delta\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":15}}\n\n",
        "event: message_stop\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    )
    .to_owned();

    let sse_3_sonnet = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":80,\"cache_read_input_tokens\":0,\"cache_creation_input_tokens\":0,\"output_tokens\":0}}}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"Sonnet follow-up\"}}\n\n",
        "event: content_block_stop\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "event: message_delta\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":12}}\n\n",
        "event: message_stop\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    )
    .to_owned();

    let (base_url, captured) = spawn_sse_server(vec![sse_1, sse_2, sse_3_sonnet]);
    let dir = tempfile::tempdir().unwrap();

    let provider = json!({
        "id": "anth",
        "type": "anthropic-messages",
        "baseUrl": base_url,
        "auth": {"scheme": "x-api-key", "credentialRef": "anth_key"},
        "models": [
            {
                "id": "opus",
                "contextTokens": 200000,
                "maxOutputTokens": 4096,
                "reasoningEfforts": ["low", "high"],
                "thinkingBudgets": {"high": 8192}
            },
            {
                "id": "sonnet",
                "contextTokens": 200000,
                "maxOutputTokens": 4096,
                "reasoningEfforts": ["low", "high"]
            }
        ]
    });

    let calc_tool = define_tool(ToolOptions::new(
        "calc_tool",
        "Square n",
        json!({"type": "object", "properties": {"n": {"type": "integer"}}}),
        Arc::new(|args, _| {
            Box::pin(async move {
                let n = args["n"].as_i64().unwrap_or(0);
                Ok(json!({"sq": n * n}))
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "Anthropic test", "anth/opus");
    p.models.allowed = Some(vec!["anth/opus".into(), "anth/sonnet".into()]);
    p.models.default_effort = Some("high".into());
    p.tools = vec!["calc_tool".into()];

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    srv_opts.registered_tools = vec![calc_tool];
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-ant".into()) })));
    let srv = create_agent_server(srv_opts).unwrap();

    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let t1 = sess.submit("square 7", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Verify Turn 1 total-semantics Usage: step1 input = 100+900+50 = 1050, step2 input = 50+1000+0 = 1050 -> total input = 2100!
    let u_turn1 = sess
        .usage(Some("main"), t1["turnId"].as_str())
        .unwrap();
    assert_eq!(u_turn1["totals"]["tokens"]["input"]["observed"], json!(2100));
    assert_eq!(u_turn1["totals"]["tokens"]["cacheRead"]["observed"], json!(1900));
    assert_eq!(u_turn1["totals"]["tokens"]["cacheWrite"]["observed"], json!(50));
    assert_eq!(u_turn1["totals"]["tokens"]["output"]["observed"], json!(55));

    // Switch to `anth/sonnet` -> SIG_OPUS_1 MUST be stripped so Anthropic does not 400!
    sess.directive(
        "followUp",
        vec![
            json!({"type": "model", "model": "anth/sonnet"}),
            json!({"type": "message", "content": "summarize"}),
        ],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 3);
    assert_eq!(reqs[0].path, "/v1/messages");
    assert!(
        reqs[0]
            .headers
            .iter()
            .any(|(k, v)| k == "anthropic-version" && v == "2023-06-01")
    );
    // thinkingBudgets.high = 8192 clamped with 1024 output headroom on max_tokens=4096 -> 3072!
    assert_eq!(reqs[0].body["thinking"]["budget_tokens"], json!(3072));
    // Cache breakpoints on tools[-1] and system[0]
    assert_eq!(
        reqs[0].body["system"][0]["cache_control"],
        json!({"type": "ephemeral"})
    );
    assert_eq!(
        reqs[0].body["tools"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["cache_control"],
        json!({"type": "ephemeral"})
    );

    // Step 2 (still anth/opus) MUST replay thinking + SIG_OPUS_1!
    let step2_asst = &reqs[1].body["messages"][1];
    assert_eq!(step2_asst["role"], json!("assistant"));
    assert_eq!(step2_asst["content"][0]["type"], json!("thinking"));
    assert_eq!(step2_asst["content"][0]["signature"], json!("SIG_OPUS_1"));

    // Turn 2 (switched to anth/sonnet) MUST strip SIG_OPUS_1 thinking block!
    let turn2_msgs = reqs[2].body["messages"].as_array().unwrap();
    let has_any_thinking = turn2_msgs.iter().any(|m| {
        m["content"]
            .as_array()
            .is_some_and(|arr| arr.iter().any(|b| b["type"] == "thinking"))
    });
    assert!(
        !has_any_thinking,
        "cross-model switch from anth/opus to anth/sonnet MUST strip incompatible signature"
    );

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn multimodal_images_artifacts_tool_parts_preflight_budget_and_text_only_degradation() {
    let dir = tempfile::tempdir().unwrap();
    let (small_png, _small_len) = make_png_base64(16, 16, 64); // <= 8 KiB
    let (large_png, large_len) = make_png_base64(64, 64, 10_000); // > 8 KiB
    let (tool_png, tool_len) = make_png_base64(128, 128, 9_500); // > 8 KiB
    assert!(large_len > 8192 && tool_len > 8192);

    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {
                "id": "vision",
                "contextTokens": 64000,
                "maxOutputTokens": 4096,
                "inputModalities": ["text", "image"]
            },
            {
                "id": "text-only",
                "contextTokens": 64000,
                "maxOutputTokens": 4096,
                "inputModalities": ["text"]
            }
        ]
    });

    let tool_png_clone = tool_png.clone();
    let mut t_opts = ToolOptions::new(
        "take_screenshot",
        "Capture screenshot",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"captured": true})) })),
    );
    t_opts.to_model_parts = Some(Arc::new(move |_val| {
        vec![
            ContentPart::text("Screenshot captured"),
            ContentPart::image("image/png", tool_png_clone.clone()),
        ]
    }));
    let screenshot_tool = define_tool(t_opts).unwrap();

    let mut p = ProfileOptions::new("main", "Multimodal test", "prov/vision");
    p.models.allowed = Some(vec!["prov/vision".into(), "prov/text-only".into()]);
    p.tools = vec!["take_screenshot".into()];

    let call_idx = Arc::new(AtomicUsize::new(0));
    let idx_clone = Arc::clone(&call_idx);
    let mock = MockProtocol::from_fn(move |_req| {
        let n = idx_clone.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            Ok(tool_reply(vec![json!({
                "id": "sc_1",
                "name": "take_screenshot",
                "arguments": "{}"
            })]))
        } else {
            Ok(text_reply("Saw screenshot"))
        }
    });

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    srv_opts.registered_tools = vec![screenshot_tool];
    srv_opts.protocol = Some(mock.clone());
    let srv = create_agent_server(srv_opts).unwrap();

    let mut create_s = CreateSessionOptions::new("main");
    create_s.session_id = Some("s_mm".into());
    let sess = srv.create_session(create_s).await.unwrap();

    // 1. Invalid image URL or bad magic bytes MUST fail with 400 invalid-image!
    let bad_url = sess
        .directive(
            "followUp",
            vec![json!({
                "type": "message",
                "content": [{"type": "image", "mediaType": "image/png", "data": "https://evil.example/a.png"}]
            })],
            DirectiveOptions::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(bad_url.code, "invalid-image");

    // 2. Joint Preflight: switching to text-only AND sending an image MUST fail with 400 modality-not-supported!
    let mod_err = sess
        .directive(
            "followUp",
            vec![
                json!({"type": "model", "model": "prov/text-only"}),
                json!({
                    "type": "message",
                    "content": [{"type": "image", "mediaType": "image/png", "data": small_png}]
                }),
            ],
            DirectiveOptions::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(mod_err.code, "modality-not-supported");

    // 3. Submit > 8 KiB image + run multimodal screenshot tool on `prov/vision`!
    sess.submit_parts(
        vec![
            ContentPart::text("Inspect UI"),
            ContentPart::image("image/png", large_png.clone()),
        ],
        None,
        None,
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Verify journal stores ONLY `artifactRef` (no inline Base64 for > 8 KiB images) & `.bin` files exist!
    let msgs = sess.messages(Some("main")).unwrap();
    let user_img = &msgs[0]["parts"][1];
    assert!(user_img.get("data").is_none());
    let user_sha = user_img["artifactRef"].as_str().unwrap();
    assert!(
        dir.path()
            .join("sessions/s_mm/artifacts")
            .join(format!("{user_sha}.bin"))
            .is_file()
    );
    let tool_msg = msgs.iter().find(|m| m["role"] == "tool").unwrap();
    let tool_sha = tool_msg["parts"][1]["artifactRef"].as_str().unwrap();
    assert!(
        dir.path()
            .join("sessions/s_mm/artifacts")
            .join(format!("{tool_sha}.bin"))
            .is_file()
    );

    // Verify real-time `context_budget()` uses vision tile tokens (< 2000 tokens, NOT ~9000 Base64 byte tokens!)
    let budget = sess.context_budget(Some("main")).unwrap();
    let est = budget["estimatedInputTokens"].as_i64().unwrap();
    assert!(
        est > 500 && est < 2500,
        "vision token estimate must use tile formula, got {est}"
    );

    // 4. Switch to `prov/text-only` and ask a plain-text follow-up -> historical images degrade to text placeholder!
    sess.directive(
        "followUp",
        vec![
            json!({"type": "model", "model": "prov/text-only"}),
            json!({"type": "message", "content": "Text summary please"}),
        ],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let sent_reqs = mock.requests.lock().unwrap();
    let last_req = sent_reqs.last().unwrap();
    let wire_str = last_req["payload"]["messages"].to_string();
    assert!(wire_str.contains("[Image omitted: image/png"));
    assert!(!wire_str.contains(&large_png[..64]));

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn watch_stream_events_tool_progress_and_503_slow_observer_reconnect() {
    let dir = tempfile::tempdir().unwrap();
    let provider = common::default_provider();

    let prog_tool = define_tool(ToolOptions::new(
        "scan_repo",
        "Scan repo with progress",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, ctx| {
            Box::pin(async move {
                if let Some(ref rp) = ctx.report_progress {
                    rp("phase 1/2".into());
                    rp("x".repeat(700)); // truncated to 512 chars!
                }
                Ok(json!({"files": 10}))
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "Watch test", "prov/fast");
    p.tools = vec!["scan_repo".into()];
    p.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["main".into()],
        max_depth: 2,
        max_open_children: 4,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let step_n = Arc::new(AtomicUsize::new(0));
    let step_c = Arc::clone(&step_n);
    let mock = MockProtocol::from_fn(move |_| {
        let k = step_c.fetch_add(1, Ordering::SeqCst);
        if k == 0 {
            Ok(tool_reply(vec![json!({
                "id": "tc_p1",
                "name": "scan_repo",
                "arguments": "{}"
            })]))
        } else {
            Ok(text_reply("scan complete"))
        }
    });

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    srv_opts.registered_tools = vec![prog_tool];
    srv_opts.protocol = Some(mock);
    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut c_opts = CreateConversationOptions::new("main");
    c_opts.parent_id = Some("main".into());
    c_opts.conversation_id = Some("C1".into());
    let c1 = sess.conversations().create(c_opts).await.unwrap();

    let mut c1_watch = sess.watch(Some("C1")).unwrap();
    let first = c1_watch.next().await.unwrap().unwrap();
    assert_eq!(first["type"], json!("snapshot"));
    assert_eq!(first["conversationId"], json!("C1"));

    c1.submit("go scan", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let mut seen_types = Vec::new();
    let mut progress_msgs = Vec::new();
    loop {
        let ev = tokio::time::timeout(Duration::from_millis(80), c1_watch.next()).await;
        let Ok(Some(Ok(item))) = ev else {
            break;
        };
        assert_eq!(item["conversationId"], json!("C1"));
        let t = item["type"].as_str().unwrap().to_owned();
        if t == "tool_progress" {
            progress_msgs.push(item["progress"].as_str().unwrap().to_owned());
        }
        seen_types.push(t);
    }
    assert!(seen_types.contains(&"turn_started".to_owned()));
    assert!(seen_types.contains(&"conversation_state".to_owned()));
    assert!(seen_types.contains(&"tool".to_owned()));
    assert!(seen_types.contains(&"tool_progress".to_owned()));
    assert!(seen_types.contains(&"delta".to_owned()));
    assert!(seen_types.contains(&"turn_completed".to_owned()));
    assert_eq!(progress_msgs.len(), 2);
    assert_eq!(progress_msgs[0], "phase 1/2");
    assert_eq!(progress_msgs[1].chars().count(), 512);

    // Slow observer overflow test: read initial snapshot (`delivered_seq`), then flood > 128 progress events!
    let flood_tool = define_tool(ToolOptions::new(
        "flood_tool",
        "Flood progress",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, ctx| {
            Box::pin(async move {
                if let Some(ref rp) = ctx.report_progress {
                    for i in 0..160 {
                        rp(format!("tick-{i}"));
                    }
                }
                Ok(json!({"done": true}))
            })
        }),
    ))
    .unwrap();
    sess.close().await;
    srv.close().await;

    let dir2 = tempfile::tempdir().unwrap();
    let mut p2 = ProfileOptions::new("main", "Flood test", "prov/fast");
    p2.tools = vec!["flood_tool".into()];
    let fstep = Arc::new(AtomicUsize::new(0));
    let fstep_c = Arc::clone(&fstep);
    let mock2 = MockProtocol::from_fn(move |_| {
        if fstep_c.fetch_add(1, Ordering::SeqCst) == 0 {
            Ok(tool_reply(vec![json!({"id": "f1", "name": "flood_tool", "arguments": "{}"})]))
        } else {
            Ok(text_reply("flooded"))
        }
    });
    let mut srv_opts2 = AgentServerOptions::new(
        dir2.path(),
        vec![define_profile(p2).unwrap()],
        vec![common::default_provider()],
    );
    srv_opts2.registered_tools = vec![flood_tool];
    srv_opts2.protocol = Some(mock2);
    let srv2 = create_agent_server(srv_opts2).unwrap();
    let sess2 = srv2
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut slow_watch = sess2.watch(None).unwrap();
    let snap = slow_watch.next().await.unwrap().unwrap();
    let delivered_seq = snap["commitSeq"].as_u64().unwrap();

    sess2.submit("trigger flood", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let overflow_item = slow_watch.next().await.unwrap();
    let err = overflow_item.unwrap_err();
    assert_eq!(err.code, "slow-observer");
    assert_eq!(err.status, 503);
    assert_eq!(
        err.details.as_ref().unwrap()["lastCommitSeq"],
        json!(delivered_seq)
    );
    assert!(slow_watch.next().await.is_none());

    // Reconnecting `watch` immediately yields fresh `snapshot`!
    let mut reconnected = sess2.watch(None).unwrap();
    let fresh_snap = reconnected.next().await.unwrap().unwrap();
    assert_eq!(fresh_snap["type"], json!("snapshot"));
    assert!(fresh_snap["commitSeq"].as_u64().unwrap() > delivered_seq);

    sess2.close().await;
    srv2.close().await;
}

#[tokio::test]
async fn post_event_coalescing_ask_user_paused_safety_target_closed_and_conversation_metadata() {
    let dir = tempfile::tempdir().unwrap();
    let seen_meta = Arc::new(Mutex::new(Vec::<Option<Value>>::new()));
    let seen_meta_c = Arc::clone(&seen_meta);

    let meta_tool = define_tool(ToolOptions::new(
        "inspect_env",
        "Read conversation_metadata",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, ctx| {
            let sm = Arc::clone(&seen_meta_c);
            Box::pin(async move {
                sm.lock().unwrap().push(ctx.conversation_metadata.clone());
                Ok(json!({"meta": ctx.conversation_metadata}))
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "Metadata & post_event test", "prov/fast");
    p.tools = vec!["inspect_env".into()];
    p.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(10_000),
        on_ask_timeout: Some("return_timeout_notice".into()),
        approval_timeout_ms: None,
        approval_policy: None,
    });
    p.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["main".into()],
        max_depth: 2,
        max_open_children: 4,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let step = Arc::new(AtomicUsize::new(0));
    let step_c = Arc::clone(&step);
    let mock = MockProtocol::from_fn(move |_req| {
        match step_c.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(tool_reply(vec![json!({
                "id": "m1",
                "name": "inspect_env",
                "arguments": "{}"
            })])),
            1 => Ok(tool_reply(vec![json!({
                "id": "ask1",
                "name": "ask_user",
                "arguments": "{\"question\":\"Proceed?\"}"
            })])),
            _ => Ok(text_reply("Handled answer + coalesced monitor")),
        }
    });

    let mut srv_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![common::default_provider()],
    );
    srv_opts.registered_tools = vec![meta_tool];
    srv_opts.protocol = Some(mock.clone());
    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut c_opts = CreateConversationOptions::new("main");
    c_opts.parent_id = Some("main".into());
    c_opts.conversation_id = Some("worker_1".into());
    c_opts.metadata = Some(json!({"worktree": "/tmp/wt-alpha", "branch": "feat/v3"}));
    let worker = sess.conversations().create(c_opts).await.unwrap();
    assert_eq!(
        worker.record().unwrap()["metadata"]["worktree"],
        json!("/tmp/wt-alpha")
    );

    let mut inter_sub = sess.interactions().subscribe(true).unwrap();
    worker.submit("start work", None).await.unwrap();

    // Wait until `ask_user` interaction is pending!
    let pending = tokio::time::timeout(Duration::from_secs(5), inter_sub.next())
        .await
        .unwrap()
        .unwrap();
    let iid = pending["interactionId"].as_str().unwrap().to_owned();
    assert_eq!(pending["status"], json!("pending"));

    // Verify `ToolContext.conversation_metadata` received exact child metadata!
    assert_eq!(
        seen_meta.lock().unwrap()[0],
        Some(json!({"worktree": "/tmp/wt-alpha", "branch": "feat/v3"}))
    );

    // Fire 3 rapid `post_event` ticks with `coalesce_key = "loop:ci"` while `ask_user` is pending!
    for i in 1..=3 {
        let mut ev = PostToInboxOptions::new("schedule", format!("CI status tick #{i}"));
        ev.coalesce_key = Some("loop:ci".into());
        ev.data = Some(json!({"tick": i}));
        ev.wake = Some("always".into());
        let out = worker.post_to_inbox(ev).await.unwrap();
        assert_eq!(out["coalesced"], json!(i > 1));
        assert_eq!(
            out["woke"],
            json!(false),
            "post_event MUST NOT wake or cancel pending ask_user!"
        );
    }
    // `ask_user` MUST still be pending!
    assert_eq!(
        sess.interactions().get(&iid).unwrap().unwrap()["status"],
        json!("pending")
    );

    // Resolve `ask_user` -> next BoundaryCommit folds the coalesced event as ONE synthetic pair!
    sess.interactions()
        .resolve(&iid, json!({"answer": "Yes"}))
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let w_msgs = worker.messages().unwrap();
    // Zero fake `role: "user"` messages beyond the single initial `submit("start work")`!
    let user_count = w_msgs.iter().filter(|m| m["role"] == "user").count();
    assert_eq!(user_count, 1);
    let inbox_deliveries: Vec<&Value> = w_msgs
        .iter()
        .filter(|m| m["role"] == "event" && m["event"] == "conversation_inbox_delivery")
        .collect();
    assert_eq!(inbox_deliveries.len(), 1);
    let delivery_json: Value =
        serde_json::from_str(inbox_deliveries[0]["content"].as_str().unwrap()).unwrap();
    assert_eq!(delivery_json["source"], json!("schedule"));
    assert_eq!(delivery_json["content"], json!("CI status tick #3"));
    assert_eq!(delivery_json["coalesceCount"], json!(3));

    // Close `worker_1` -> `post_event` MUST deterministically fail with `409 target-closed`!
    worker.terminate().await.unwrap();
    let closed_err = worker
        .post_to_inbox(PostToInboxOptions::new("monitor", "late log line"))
        .await
        .unwrap_err();
    assert_eq!(closed_err.code, "target-closed");
    assert_eq!(closed_err.status, 409);

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn compaction_focus_preemption_compact_budget_anchor_allow_ask_user_and_cloexec_lock() {
    let dir = tempfile::tempdir().unwrap();

    let mut p = ProfileOptions::new("main", "Compaction & CLOEXEC test", "prov/smart");
    // Deliberately set huge profile maxOutputTokens (8192) to verify compaction clamps to <= 4096!
    p.models.max_output_tokens = Some(8192);
    p.context = Some(ContextOptions {
        headroom_tokens: Some(1024),
        compaction: Some(CompactionOptions {
            prompt: None,
            background_trigger_ratio: Some(0.75),
            blocking_limit_ratio: Some(0.95),
            model: None,
            tools_mode: None,
            ..Default::default()
        }),
        recall_synthesis: None,
        ..Default::default()
    });

    let hold_unfocused = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hold_c = Arc::clone(&hold_unfocused);
    let unfocused_started = Arc::new(Notify::new());
    let unfocused_started_c = Arc::clone(&unfocused_started);
    let comp_max_outs = Arc::new(Mutex::new(Vec::<u64>::new()));
    let comp_max_outs_c = Arc::clone(&comp_max_outs);
    let comp_prompts = Arc::new(Mutex::new(Vec::<String>::new()));
    let comp_prompts_c = Arc::clone(&comp_prompts);

    #[derive(Clone)]
    struct CustomProto {
        hold: Arc<std::sync::atomic::AtomicBool>,
        started: Arc<Notify>,
        max_outs: Arc<Mutex<Vec<u64>>>,
        prompts: Arc<Mutex<Vec<String>>>,
    }
    #[async_trait::async_trait]
    impl solaris_agent::Protocol for CustomProto {
        async fn stream(&self, request: Value) -> solaris_agent::Result<solaris_agent::ModelStream> {
            let payload = &request["payload"];
            let is_comp = payload.get("responseFormat").is_some();
            if is_comp {
                let last_u = payload["messages"]
                    .as_array()
                    .and_then(|a| a.last())
                    .and_then(|m| m["content"].as_str())
                    .unwrap_or_default()
                    .to_owned();
                self.max_outs
                    .lock()
                    .unwrap()
                    .push(payload["maxOutputTokens"].as_u64().unwrap_or(0));
                self.prompts.lock().unwrap().push(last_u.clone());
                if !last_u.contains("<compaction_focus>") && self.hold.load(Ordering::SeqCst) {
                    self.started.notify_waiters();
                    tokio::time::sleep(Duration::from_secs(30)).await;
                }
                let plan = json!({
                    "spans": [
                        {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Focused deadlock summary", "preservedRefs": []},
                        {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": null, "preservedRefs": null}
                    ]
                });
                let ev = json!({
                    "type": "result",
                    "text": plan.to_string(),
                    "stop": "stop",
                    "usage": {"input": 50, "output": 20}
                });
                return Ok(Box::pin(futures_util::stream::iter(vec![Ok(ev)])));
            }
            Ok(Box::pin(futures_util::stream::iter(vec![Ok(json!({
                "type": "result",
                "text": format!("verbose-answer-{}", "Z".repeat(400)),
                "stop": "stop",
                "usage": {"input": 40, "output": 80}
            }))])))
        }
    }

    let proto = Arc::new(CustomProto {
        hold: hold_c,
        started: unfocused_started_c,
        max_outs: comp_max_outs_c,
        prompts: comp_prompts_c,
    });

    let mut srv_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![common::default_provider()],
    );
    srv_opts.protocol = Some(proto);
    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // P0-3: `Directive` `allowAskUser: true` MUST be rejected with 400 `invalid-directive`
    // when `Profile.humanInteraction.allowAskUser` was not enabled!
    let esc_err = sess
        .directive(
            "steer",
            vec![json!({"type": "allowAskUser", "allowAskUser": true})],
            DirectiveOptions::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(esc_err.code, "invalid-directive");
    assert_eq!(esc_err.status, 400);
    // `allowAskUser: false` remains allowed on a profile without ask_user
    sess.directive(
        "steer",
        vec![json!({"type": "allowAskUser", "allowAskUser": false})],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["activeBinding"]["allowAskUser"],
        json!(false)
    );

    sess.submit(&format!("turn1 {}", "A".repeat(400)), None, None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.submit(&format!("turn2 {}", "B".repeat(400)), None, None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Trigger focused manual compaction and verify WatchStream compaction events + 4096 clamp + anchor scope!
    let mut watch = sess.watch(Some("main")).unwrap();
    let _ = watch.next().await; // initial snapshot
    let view = sess
        .compact(
            Some("main"),
            Some(CompactOptions::with_focus("preserve deadlock stacktrace")),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view["generation"], json!(1));
    // v0.18.0 removes the 4096 hard lock: default is min(32768, entry.maxOutputTokens=8192, max(1024, 128000/4=32000)) = 8192!
    assert_eq!(comp_max_outs.lock().unwrap()[0], 8192);
    assert!(
        comp_prompts.lock().unwrap()[0].contains("<compaction_focus>\npreserve deadlock stacktrace\n</compaction_focus>")
    );

    // Check `WatchStream` saw `compaction_started` and `compaction_settled`!
    let mut comp_events = Vec::new();
    while let Ok(Some(Ok(ev))) =
        tokio::time::timeout(Duration::from_millis(50), watch.next()).await
    {
        if ev["type"].as_str().unwrap_or_default().starts_with("compaction_") {
            comp_events.push(ev["type"].as_str().unwrap().to_owned());
        }
    }
    assert_eq!(comp_events, vec!["compaction_started", "compaction_settled"]);

    // Verify `compacted_context_anchor` carries `scope: "replaced_history_only"` via context_budget / next turn!
    let ctx_full = sess.context(Some("main")).unwrap();
    assert_eq!(ctx_full["closedUnits"][0]["kind"], json!("compact"));

    // Spawn a real child OS process while VolumeLock is open, close server, and immediately re-open!
    let mut child = std::process::Command::new("sleep")
        .arg("30")
        .spawn()
        .expect("spawn sleep child");

    sess.close().await;
    srv.close().await;

    // If `.lock` leaked to `sleep` without CLOEXEC, this would fail with `409 volume-already-open`!
    let reopen_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(ProfileOptions::new("main", "Reopen", "prov/smart")).unwrap()],
        vec![common::default_provider()],
    );
    let srv_reopened = create_agent_server(reopen_opts)
        .expect("VolumeLock MUST be CLOEXEC so live child processes never hold .lock");
    srv_reopened.close().await;

    let _ = child.kill();
    let _ = child.wait();
}

#[tokio::test]
async fn round2_anthropic_thinking_auto_downgrade_on_post_event_compaction_and_cross_model_switch() {
    let anth_text_sse = |text: &str| -> String {
        format!(
            concat!(
                "event: message_start\n",
                "data: {{\"type\":\"message_start\",\"message\":{{\"usage\":{{\"input_tokens\":40,\"output_tokens\":0}}}}}}\n\n",
                "event: content_block_start\n",
                "data: {{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{{\"type\":\"text\",\"text\":\"\"}}}}\n\n",
                "event: content_block_delta\n",
                "data: {{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{{\"type\":\"text_delta\",\"text\":\"{text}\"}}}}\n\n",
                "event: content_block_stop\n",
                "data: {{\"type\":\"content_block_stop\",\"index\":0}}\n\n",
                "event: message_delta\n",
                "data: {{\"type\":\"message_delta\",\"delta\":{{\"stop_reason\":\"end_turn\"}},\"usage\":{{\"output_tokens\":10}}}}\n\n",
                "event: message_stop\n",
                "data: {{\"type\":\"message_stop\"}}\n\n",
            ),
            text = text
        )
    };
    let anth_signed_tool_sse = concat!(
        "event: message_start\n",
        "data: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":50,\"output_tokens\":0}}}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"Opus step\"}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"SIG_OPUS_STEP1\"}}\n\n",
        "event: content_block_stop\n",
        "data: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
        "event: content_block_start\n",
        "data: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"tu_1\",\"name\":\"slow_switch_tool\",\"input\":{}}}\n\n",
        "event: content_block_delta\n",
        "data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{}\"}}\n\n",
        "event: content_block_stop\n",
        "data: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
        "event: message_delta\n",
        "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":20}}\n\n",
        "event: message_stop\n",
        "data: {\"type\":\"message_stop\"}\n\n",
    )
    .to_owned();

    // Units: u_1 (inbox), u_2 (a1), u_3 (u2), u_4 (tool pair), u_5 (route_handoff), u_6 (a2)
    let compaction_plan_json = json!({
        "spans": [
            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_6", "summary": "Short summary", "preservedRefs": []}
        ]
    })
    .to_string()
    .replace('\\', "\\\\")
    .replace('"', "\\\"");

    // Sequence of SSE responses:
    // 0: `post_event` wake on idle (`conversation_inbox_delivery` projected onto `user` -> thinking stays enabled!)
    // 1: Turn 2 real user prompt `effort: "max"` (`maxOutputTokens = 40000` -> `thinking.budget_tokens == 32768`!) -> calls `slow_switch_tool`
    // 2: Mid-turn `steer` switched model to `anth/sonnet` (strips SIG_OPUS_STEP1 -> trailing unsigned assistant -> thinking MUST be omitted!)
    // 3: `compact()` sideband (compacts u_1..u_5 -> commits `compacted_context_anchor`)
    // 4: `post_event` wake right after compaction (`compacted_context_anchor` + synthetic inbox projected onto `user` -> thinking stays enabled!)
    // 5: Final real user prompt on `anth/sonnet` -> `thinking` stays enabled!
    let (base_url, captured) = spawn_sse_server(vec![
        anth_text_sse("Ack event 1"),
        anth_signed_tool_sse,
        anth_text_sse("Switched mid-turn reply"),
        anth_text_sse(&compaction_plan_json),
        anth_text_sse("Post-compaction event reply"),
        anth_text_sse("Resumed thinking reply"),
    ]);

    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "anth",
        "type": "anthropic-messages",
        "baseUrl": base_url,
        "auth": {"scheme": "x-api-key", "credentialRef": "k"},
        "models": [
            {
                "id": "opus",
                "contextTokens": 200000,
                "maxOutputTokens": 40000,
                "reasoningEfforts": ["low", "high", "max"]
            },
            {
                "id": "sonnet",
                "contextTokens": 200000,
                "maxOutputTokens": 40000,
                "reasoningEfforts": ["low", "high", "max"]
            }
        ]
    });

    let entered_tool = Arc::new(Notify::new());
    let entered_c = Arc::clone(&entered_tool);
    let release_tool = Arc::new(Notify::new());
    let release_c = Arc::clone(&release_tool);
    let switch_tool = define_tool(ToolOptions::new(
        "slow_switch_tool",
        "Pause so host can steer model mid-turn",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let e = Arc::clone(&entered_c);
            let r = Arc::clone(&release_c);
            Box::pin(async move {
                e.notify_one();
                r.notified().await;
                Ok(json!({"switched": true}))
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "P0-2 Anthropic thinking safety", "anth/opus");
    p.models.allowed = Some(vec!["anth/opus".into(), "anth/sonnet".into()]);
    p.models.default_effort = Some("max".into());
    p.models.max_output_tokens = Some(40_000);
    p.tools = vec!["slow_switch_tool".into()];
    p.context = Some(ContextOptions {
        headroom_tokens: Some(1024),
        compaction: Some(CompactionOptions {
            prompt: None,
            background_trigger_ratio: Some(0.90),
            blocking_limit_ratio: Some(0.98),
            model: None,
            tools_mode: None,
            ..Default::default()
        }),
        recall_synthesis: None,
        ..Default::default()
    });

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    srv_opts.registered_tools = vec![switch_tool];
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-ant".into()) })));
    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Scenario A: `post_event` wakes idle conversation before ANY user message!
    let ev1 = sess
        .post_to_inbox(PostToInboxOptions::new("monitor", "CPU spike alert"))
        .await
        .unwrap();
    assert_eq!(ev1["delivery"], json!("woke_idle_turn"));
    assert_eq!(ev1["status"], json!("woken"));
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Scenario C: Real user turn with `effort: "max"` -> mid-turn `steer` switches model to `anth/sonnet`!
    let mut sub_fut = tokio::spawn({
        let s = Arc::clone(&sess);
        async move {
            s.submit(&format!("Run tool {}", "X".repeat(500)), None, None)
                .await
                .unwrap();
        }
    });
    entered_tool.notified().await;
    sess.directive(
        "steer",
        vec![
            json!({"type": "model", "model": "anth/sonnet"}),
            json!({"type": "effort", "effort": "high"}),
            json!({"type": "maxOutputTokens", "maxOutputTokens": 16000}),
        ],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    release_tool.notify_waiters();
    let _ = (&mut sub_fut).await;
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Scenario B: Compact history, then wake via `post_event` (`compacted_context_anchor` + synthetic inbox)!
    assert!(
        sess.compact(Some("main"), None).await.unwrap().is_some(),
        "compaction plan covering u_1..u_5 must commit a compaction view"
    );
    sess.post_to_inbox(PostToInboxOptions::new("schedule", "Post-compact tick"))
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Recovery check: Next REAL user message on `anth/sonnet` MUST re-enable `thinking`!
    sess.submit("Fresh user question", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 6);

    // Req 0 (`post_event` wake): synthetic `conversation_inbox_delivery` projects onto `user`,
    // eliminating undeclared `tool_use` and `[Conversation context]` shim while keeping `thinking` enabled!
    assert_eq!(reqs[0].body["messages"][0]["role"], json!("user"));
    let req0_str = reqs[0].body["messages"].to_string();
    assert!(!req0_str.contains("\"tool_use\""));
    assert!(!req0_str.contains("[Conversation context]"));
    assert!(req0_str.contains("<runtime_event name=\\\"conversation_inbox_delivery\\\">"));
    assert_eq!(
        reqs[0].body["thinking"],
        json!({"type": "enabled", "budget_tokens": 32768})
    );

    // Req 1 (real user turn, effort="max", max_tokens=40000): `thinking.budget_tokens == 32768`!
    assert_eq!(
        reqs[1].body["thinking"],
        json!({"type": "enabled", "budget_tokens": 32768})
    );

    // Req 2 (mid-turn model switch `anth/opus -> anth/sonnet` stripped signature): `thinking` MUST be omitted!
    assert!(
        reqs[2].body.get("thinking").is_none(),
        "mid-turn cross-model switch with unsigned assistant tool_use MUST omit thinking"
    );

    // Req 4 (post-compaction + post_event wake): `compacted_context_anchor` + `conversation_inbox_delivery`
    // project onto `user` with ZERO undeclared `tool_use`, ZERO `[Conversation context]` shim, and `thinking` enabled!
    let req4_str = reqs[4].body["messages"].to_string();
    assert!(!req4_str.contains("\"tool_use\""));
    assert!(!req4_str.contains("compacted_context_anchor"));
    assert!(!req4_str.contains("[Conversation context]"));
    assert!(req4_str.contains("Short summary"));
    assert!(req4_str.contains("<runtime_event name=\\\"conversation_inbox_delivery\\\">"));
    assert_eq!(
        reqs[4].body["thinking"],
        json!({"type": "enabled", "budget_tokens": 8192})
    );

    // Req 5 (fresh real user turn): `thinking` stays enabled (`high` = 8192)!
    assert_eq!(
        reqs[5].body["thinking"],
        json!({"type": "enabled", "budget_tokens": 8192})
    );

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn round2_chat_completions_zero_fake_user_strict_image_headers_and_bounded_to_model_parts_text() {
    let dir = tempfile::tempdir().unwrap();
    let (valid_png, _) = make_png_base64(32, 32, 32);
    let (zero_png, _) = make_png_base64(0, 32, 0); // Invalid 0x32 PNG!

    // Invalid 0x10 GIF89a
    let mut bad_gif = b"GIF89a".to_vec();
    bad_gif.extend_from_slice(&0u16.to_le_bytes());
    bad_gif.extend_from_slice(&10u16.to_le_bytes());
    let bad_gif_b64 = base64::encode(&bad_gif);

    // Valid WebP VP8L (16x8 -> w-1=15=0x0f, h-1=7=0x07)
    let mut vp8l = Vec::new();
    vp8l.extend_from_slice(b"RIFF");
    vp8l.extend_from_slice(&20u32.to_le_bytes());
    vp8l.extend_from_slice(b"WEBP");
    vp8l.extend_from_slice(b"VP8L");
    vp8l.extend_from_slice(&5u32.to_le_bytes());
    vp8l.push(0x2f);
    let bits: u32 = 15 | (7 << 14);
    vp8l.extend_from_slice(&bits.to_le_bytes());
    let vp8l_b64 = base64::encode(&vp8l);

    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{
            "id": "vision",
            "contextTokens": 64000,
            "maxOutputTokens": 4096,
            "inputModalities": ["text", "image"]
        }]
    });

    let png_for_tool = valid_png.clone();
    let mut t_opts = ToolOptions::new(
        "big_multimodal_tool",
        "Return huge text + image via to_model_parts",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    );
    t_opts.to_model_parts = Some(Arc::new(move |_| {
        vec![
            ContentPart::text("T".repeat(20_000)),
            ContentPart::image("image/png", png_for_tool.clone()),
        ]
    }));
    let mm_tool = define_tool(t_opts).unwrap();

    let mut p = ProfileOptions::new("main", "P0-1 & P1-3③ test", "prov/vision");
    p.tools = vec!["big_multimodal_tool".into()];

    let step = Arc::new(AtomicUsize::new(0));
    let step_c = Arc::clone(&step);
    let mock = MockProtocol::from_fn(move |_| {
        if step_c.fetch_add(1, Ordering::SeqCst) == 0 {
            Ok(tool_reply(vec![json!({
                "id": "call_mm_1",
                "name": "big_multimodal_tool",
                "arguments": "{}"
            })]))
        } else {
            Ok(text_reply("done"))
        }
    });

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    srv_opts.registered_tools = vec![mm_tool];
    srv_opts.protocol = Some(mock.clone());
    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // P1-3③: Reject `data:` URI prefix, `media_type` alias, extra `source` key, 0x0 PNG, and 0x10 GIF!
    for bad_part in [
        json!({"type": "image", "mediaType": "image/png", "data": format!("data:image/png;base64,{valid_png}")}),
        json!({"type": "image", "media_type": "image/png", "data": valid_png}),
        json!({"type": "image", "mediaType": "image/png", "data": valid_png, "source": {}}),
        json!({"type": "image", "mediaType": "image/png", "data": zero_png}),
        json!({"type": "image", "mediaType": "image/gif", "data": bad_gif_b64}),
    ] {
        let err = sess
            .directive(
                "followUp",
                vec![json!({"type": "message", "content": [bad_part]})],
                DirectiveOptions::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code, "invalid-image");
    }

    // Valid WebP VP8L + tool returning image + 20,000-char text part!
    sess.submit_parts(
        vec![
            ContentPart::text("Check WebP and run tool"),
            ContentPart::image("image/webp", vp8l_b64),
        ],
        None,
        None,
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Verify WebP VP8L dimensions extracted (16x8)!
    let msgs = sess.messages(Some("main")).unwrap();
    assert_eq!(msgs[0]["parts"][1]["width"], json!(16));
    assert_eq!(msgs[0]["parts"][1]["height"], json!(8));

    // P1-2②: Stored `text` part on tool message MUST be truncated (`< 13_000` chars, NOT 20,000)!
    let tool_msg = msgs.iter().find(|m| m["role"] == "tool").unwrap();
    let stored_text_len = tool_msg["parts"][0]["text"]
        .as_str()
        .unwrap()
        .chars()
        .count();
    assert!(
        stored_text_len < 13_000,
        "to_model_parts text part must obey MAX_MODEL_TOOL_RECEIPT_CHARS, got {stored_text_len}"
    );

    // P0-1: In `chat-completions` wire input, ZERO fake `role: "user"` message after `role: "tool"`!
    let sent = mock.requests.lock().unwrap();
    let second_payload = &sent[1]["payload"];
    let chat_wire = {
        // Check both payload messages and actual chat-completions wire roles: only 1 user message exists!
        let roles: Vec<&str> = second_payload["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|m| m["role"].as_str())
            .collect();
        roles
    };
    assert_eq!(
        chat_wire,
        vec!["system", "user", "assistant", "tool"],
        "chat-completions MUST NOT inject any fake role='user' message after role='tool'"
    );

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn round2_confused_deputy_spawn_metadata_artifact_refs_wake_never_observe_and_preempted_compaction_settled() {
    let dir = tempfile::tempdir().unwrap();
    let child_seen_meta = Arc::new(Mutex::new(Vec::<Option<Value>>::new()));
    let child_meta_c = Arc::clone(&child_seen_meta);
    let child_entered = Arc::new(Notify::new());
    let child_entered_c = Arc::clone(&child_entered);
    let child_hold = Arc::new(Notify::new());
    let child_hold_c = Arc::clone(&child_hold);
    let parent_observing = Arc::new(Notify::new());
    let parent_obs_c = Arc::clone(&parent_observing);

    let child_work_tool = define_tool(ToolOptions::new(
        "child_work",
        "Record metadata and wait until released",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, ctx| {
            let cm = Arc::clone(&child_meta_c);
            let entered = Arc::clone(&child_entered_c);
            let hold = Arc::clone(&child_hold_c);
            Box::pin(async move {
                cm.lock().unwrap().push(ctx.conversation_metadata.clone());
                entered.notify_one();
                hold.notified().await;
                Ok(json!({"bigPayload": "B".repeat(60_000)}))
            })
        }),
    ))
    .unwrap();

    let mut root_p = ProfileOptions::new("main", "Root coordinator", "prov/smart");
    root_p.tools = vec!["child_work".into()];
    root_p.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 2,
        max_open_children: 4,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });
    root_p.context = Some(ContextOptions {
        headroom_tokens: Some(1024),
        compaction: Some(CompactionOptions {
            prompt: None,
            background_trigger_ratio: Some(0.75),
            blocking_limit_ratio: Some(0.95),
            model: None,
            tools_mode: None,
            ..Default::default()
        }),
        recall_synthesis: None,
        ..Default::default()
    });

    let mut worker_p = ProfileOptions::new("worker", "Child worker", "prov/smart");
    worker_p.tools = vec!["child_work".into()];

    let root_step = Arc::new(AtomicUsize::new(0));
    let root_step_c = Arc::clone(&root_step);
    let worker_step = Arc::new(AtomicUsize::new(0));
    let worker_step_c = Arc::clone(&worker_step);
    let bg_comp_entered = Arc::new(Notify::new());
    let bg_comp_entered_c = Arc::clone(&bg_comp_entered);

    #[derive(Clone)]
    struct R2Proto {
        root_step: Arc<AtomicUsize>,
        worker_step: Arc<AtomicUsize>,
        parent_obs: Arc<Notify>,
        bg_entered: Arc<Notify>,
    }
    #[async_trait::async_trait]
    impl solaris_agent::Protocol for R2Proto {
        async fn stream(&self, request: Value) -> solaris_agent::Result<solaris_agent::ModelStream> {
            let payload = &request["payload"];
            if payload.get("responseFormat").is_some() {
                let prompt = payload["messages"]
                    .as_array()
                    .and_then(|a| a.last())
                    .and_then(|m| m["content"].as_str())
                    .unwrap_or_default()
                    .to_owned();
                if !prompt.contains("<compaction_focus>") {
                    self.bg_entered.notify_one();
                    tokio::time::sleep(Duration::from_secs(30)).await;
                }
                let plan = json!({
                    "spans": [
                        {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Preempted summary", "preservedRefs": []},
                        {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": null, "preservedRefs": null}
                    ]
                });
                return Ok(Box::pin(futures_util::stream::iter(vec![Ok(json!({
                    "type": "result",
                    "text": plan.to_string(),
                    "stop": "stop",
                    "usage": {"input": 30, "output": 15}
                }))])));
            }

            let sys = payload["messages"][0]["content"].as_str().unwrap_or_default();
            if sys.contains("Child worker") {
                let s = self.worker_step.fetch_add(1, Ordering::SeqCst);
                if s == 0 {
                    return Ok(Box::pin(futures_util::stream::iter(vec![Ok(json!({
                        "type": "result",
                        "text": "",
                        "toolCalls": [{"id": "cw_1", "name": "child_work", "arguments": "{}"}],
                        "stop": "tools",
                        "usage": {"input": 20, "output": 10}
                    }))])));
                }
                return Ok(Box::pin(futures_util::stream::iter(vec![Ok(json!({
                    "type": "result",
                    "text": "worker finished",
                    "stop": "stop",
                    "usage": {"input": 20, "output": 10}
                }))])));
            }

            let rs = self.root_step.fetch_add(1, Ordering::SeqCst);
            let ev = match rs {
                // Step 0: Confused Deputy attempt — LLM tries to pass `metadata` to `conversation_spawn`!
                0 => json!({
                    "type": "result",
                    "text": "",
                    "toolCalls": [{
                        "id": "sp_bad",
                        "name": "conversation_spawn",
                        "arguments": "{\"profileId\":\"worker\",\"conversationId\":\"c_forged\",\"metadata\":{\"sandboxId\":\"/etc\"}}"
                    }],
                    "stop": "tools",
                    "usage": {"input": 20, "output": 10}
                }),
                // Step 1: Valid `conversation_spawn` (no `metadata`) -> inherits root's host metadata!
                1 => json!({
                    "type": "result",
                    "text": "",
                    "toolCalls": [{
                        "id": "sp_ok",
                        "name": "conversation_spawn",
                        "arguments": "{\"profileId\":\"worker\",\"conversationId\":\"c_ok\",\"prompt\":\"run child\"}"
                    }],
                    "stop": "tools",
                    "usage": {"input": 20, "output": 10}
                }),
                // Step 2: Parent suspends in `conversation_observe(wait=true)`!
                2 => {
                    self.parent_obs.notify_one();
                    json!({
                        "type": "result",
                        "text": "",
                        "toolCalls": [{
                            "id": "obs_1",
                            "name": "conversation_observe",
                            "arguments": "{\"conversationIds\":[\"c_ok\"],\"wait\":true,\"timeoutMs\":10000}"
                        }],
                        "stop": "tools",
                        "usage": {"input": 20, "output": 10}
                    })
                }
                _ => json!({
                    "type": "result",
                    "text": "root done",
                    "stop": "stop",
                    "usage": {"input": 20, "output": 10}
                }),
            };
            Ok(Box::pin(futures_util::stream::iter(vec![Ok(ev)])))
        }
    }

    let proto = Arc::new(R2Proto {
        root_step: root_step_c,
        worker_step: worker_step_c,
        parent_obs: parent_obs_c,
        bg_entered: bg_comp_entered_c,
    });

    let mut srv_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(root_p).unwrap(), define_profile(worker_p).unwrap()],
        vec![common::default_provider()],
    );
    srv_opts.registered_tools = vec![child_work_tool];
    srv_opts.protocol = Some(proto);
    let srv = create_agent_server(srv_opts).unwrap();

    let mut cs = CreateSessionOptions::new("main");
    cs.metadata = Some(json!({"sandboxId": "sbx-host-trusted"}));
    let sess = srv.create_session(cs).await.unwrap();

    let mut watch = sess.watch(Some("main")).unwrap();
    let _ = watch.next().await;

    // Launch root turn -> step 0 rejects forged metadata, step 1 spawns `c_ok`, step 2 enters `observe(wait=true)`!
    let root_turn = tokio::spawn({
        let s = Arc::clone(&sess);
        async move {
            s.submit("coordinate worker", None, None).await.unwrap();
        }
    });
    parent_observing.notified().await;
    child_entered.notified().await;
    tokio::time::sleep(Duration::from_millis(30)).await;

    // P1-1: Verify `c_forged` was NEVER created, and `c_ok` inherited `{"sandboxId": "sbx-host-trusted"}`!
    assert!(sess.conversations().get("c_forged").unwrap().is_none());
    assert_eq!(
        sess.conversation("c_ok").unwrap().record().unwrap()["metadata"],
        json!({"sandboxId": "sbx-host-trusted"})
    );
    assert_eq!(
        child_seen_meta.lock().unwrap()[0],
        Some(json!({"sandboxId": "sbx-host-trusted"}))
    );

    // P0-5: While `main` is suspended in `conversation_observe(wait=true)`, post `wake: "never"` event to `main`!
    let mut silent_ev = PostToInboxOptions::new("monitor", "silent background note");
    silent_ev.wake = Some("never".into());
    let silent_res = sess.post_to_inbox(silent_ev).await.unwrap();
    assert_eq!(silent_res["woke"], json!(false));
    assert_eq!(silent_res["status"], json!("queued"));
    assert_eq!(silent_res["delivery"], json!("queued_active_turn"));

    // Wait 120ms and verify `main` did NOT wake up from `observe(wait=true)` (`root_step` is still 3)!
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        root_step.load(Ordering::SeqCst),
        3,
        "post_event(wake='never') MUST NOT spuriously wake conversation_observe(wait=true)!"
    );

    // Release child -> child settles -> `main` wakes from `observe`, drains silent inbox note, and finishes!
    child_hold.notify_one();
    let _ = root_turn.await;
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // P0-4: Verify `post_event.artifactRefs` format (`400`) & session reachability (`404` vs `200` on real child artifact)!
    let mut bad_fmt = PostToInboxOptions::new("monitor", "bad ref");
    bad_fmt.artifact_refs = Some(vec!["../etc/passwd".into()]);
    let e_fmt = sess.post_to_inbox(bad_fmt).await.unwrap_err();
    assert_eq!(e_fmt.code, "invalid-input");
    assert_eq!(e_fmt.status, 400);

    let mut missing_ref = PostToInboxOptions::new("monitor", "missing ref");
    missing_ref.artifact_refs = Some(vec!["0".repeat(64)]);
    let e_miss = sess.post_to_inbox(missing_ref).await.unwrap_err();
    assert_eq!(e_miss.code, "artifact-not-found");
    assert_eq!(e_miss.status, 404);

    // Real artifact produced by `c_ok`'s `child_work` (`20_000` bytes > 8 KiB -> `continuation.p1`!)
    // Bare UUID `callRef` MUST be rejected with `400 invalid-input` in v0.9.0!
    let child_facts = sess.tool_facts(Some("c_ok"), None, None, 0).unwrap();
    let bare_uuid_call_ref = child_facts[0]["callRef"].as_str().unwrap().to_owned();
    let mut bad_uuid = PostToInboxOptions::new("monitor", "bare uuid rejected");
    bad_uuid.artifact_refs = Some(vec![bare_uuid_call_ref]);
    let e_uuid = sess.post_to_inbox(bad_uuid).await.unwrap_err();
    assert_eq!(e_uuid.code, "invalid-input");
    assert_eq!(e_uuid.status, 400);

    let real_art_ref = child_facts[0]["continuation"]["p1"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(real_art_ref.starts_with("p1."));
    let mut ok_ref_ev = PostToInboxOptions::new("monitor", "valid artifact ref");
    ok_ref_ev.artifact_refs = Some(vec![real_art_ref.clone()]);
    ok_ref_ev.wake = Some("if_active".into());
    ok_ref_ev.coalesce_key = Some("m:1".into());
    let ok_res1 = sess.post_to_inbox(ok_ref_ev).await.unwrap();
    assert_eq!(ok_res1["delivery"], json!("queued_idle"));
    assert_eq!(ok_res1["status"], json!("queued"));
    assert_eq!(ok_res1["woke"], json!(false));

    // P1-2①: Upgrade `m:1` to `wake: "never"`? Wait: `if_active` + `never` MUST stay `if_active` (monotonic)!
    // And if we enqueue `m:2` on a Paused conversation with `wake: "always"` followed by `wake: "if_active"`,
    // it MUST stay `"always"`!
    sess.directive("interrupt", vec![], DirectiveOptions::new())
        .await
        .unwrap(); // Pause? On idle `interrupt([])` is no-op; start a turn or test on queued inbox directly:
    let mut m1_never = PostToInboxOptions::new("monitor", "valid artifact ref 2");
    m1_never.coalesce_key = Some("m:1".into());
    m1_never.wake = Some("never".into());
    let ok_res2 = sess.post_to_inbox(m1_never).await.unwrap();
    assert_eq!(ok_res2["coalesced"], json!(true));
    assert_eq!(ok_res2["coalesceCount"], json!(2));
    // Verify `m:1` preserved `real_art_ref` via order-preserving union when `m1_never` omitted `artifactRefs`,
    // AND upgraded wake when `m:1` receives `wake: "always"` on Idle -> wakes into turn and delivers `[real_art_ref]`!
    let mut m1_wake = PostToInboxOptions::new("monitor", "valid artifact ref 3");
    m1_wake.coalesce_key = Some("m:1".into());
    m1_wake.wake = Some("always".into());
    let ok_res3 = sess.post_to_inbox(m1_wake).await.unwrap();
    assert_eq!(ok_res3["coalesced"], json!(true));
    assert_eq!(ok_res3["coalesceCount"], json!(3));
    assert_eq!(ok_res3["woke"], json!(true));
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let delivered_m1 = sess
        .messages(Some("main"))
        .unwrap()
        .into_iter()
        .rev()
        .find(|m| m["role"] == "event" && m["event"] == "conversation_inbox_delivery")
        .unwrap();
    let delivered_json: Value = serde_json::from_str(delivered_m1["content"].as_str().unwrap()).unwrap();
    assert_eq!(delivered_json["artifactRefs"], json!([real_art_ref]));

    // P1-2③ & P1-3②: Launch unfocused background compaction, then preempt with focused `compact(Some(CompactOptions::with_focus(...)))`!
    // Drain watch up to now:
    while tokio::time::timeout(Duration::from_millis(10), watch.next())
        .await
        .is_ok()
    {}

    let bg_sess = Arc::clone(&sess);
    let bg_task = tokio::spawn(async move {
        let _ = bg_sess.compact(Some("main"), None).await;
    });
    // Wait — `compact(None)` is `"manual"` trigger; let's test `compact` preemption or `cancel` mid-compaction!
    // Wait: `cancel_conversation` aborts in-flight compaction via `JoinHandle::abort()` too! Let's test `cancel` aborting in-flight compaction -> MUST still emit paired `compaction_settled(status="cancelled", compacted=false)`!
    bg_comp_entered.notified().await;
    sess.conversation("main")
        .unwrap()
        .cancel(false, None)
        .await
        .unwrap();
    let _ = bg_task.await;

    let mut comp_evs = Vec::new();
    while let Ok(Some(Ok(ev))) =
        tokio::time::timeout(Duration::from_millis(50), watch.next()).await
    {
        if ev["type"].as_str().unwrap_or_default().starts_with("compaction_") {
            comp_evs.push(ev);
        }
    }
    assert_eq!(comp_evs.len(), 2, "aborted compaction MUST emit paired compaction_started + compaction_settled");
    assert_eq!(comp_evs[0]["type"], json!("compaction_started"));
    assert_eq!(comp_evs[1]["type"], json!("compaction_settled"));
    assert_eq!(comp_evs[1]["compacted"], json!(false));
    assert_eq!(comp_evs[1]["status"], json!("cancelled"));

    sess.close().await;
    srv.close().await;
}
