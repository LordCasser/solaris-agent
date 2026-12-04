//! v0.11.1 integration & adversarial verification suite:
//! - Lossless `openai-responses` `reasoning_text` (`content`) round-trip (DeepSeek thinking mode
//!   without `encrypted_content`/`id`, plus hybrid `summary` + `content` + `encrypted_content` + `id`)
//! - Per-`output_index` multi-reasoning tracking, `.done`-only fallback, and non-delta
//!   `response.completed.response.output` reconciliation (D4)
//! - Official OpenAI `summary_text` unchanged + `include: ["reasoning.encrypted_content"]` +
//!   `effort == "none"` omitting `summary`/`include` (D2) + cross-model stripping (D3)
//! - Layer 7 (`task_board_notice` + `tool_changes_notice`) wire folding both merging into `user`
//!   and creating a new `user` item after `function_call_output`
//! - Non-Layer-7 `synthetic: true` tool-pair wire projection (`conversation_inbox_delivery`,
//!   `completion_settle_feedback`, `compacted_context_anchor`, multimodal `tool_scheduling_results`)
//!   without altering persistent journal records
//! - `sideband(tools_mode = Disabled)` filtering out `type: "reasoning"` on folded tool-call
//!   assistant messages (D8) and `SESSION_SCHEMA_VERSION = 6` cold-reopen persistence

use std::collections::VecDeque;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CompactionOptions, ContentPart, ContextOptions, CreateSessionOptions,
    DirectiveOptions, MessagesPageOptions, PostToInboxOptions, ProbeOptions, ProfileOptions,
    SESSION_SCHEMA_VERSION, SettleDecision, SidebandToolsMode, TaskBoardConfig, ToolDelivery,
    ToolDiscoveryMode, ToolGroupUpdate, ToolOptions, ToolPoolConfig, ToolPoolMode,
    ToolSchedulingOptions, UpdateSurfacePatch, create_agent_server, define_profile, define_tool,
    util::base64,
};

struct CapturedHttpRequest {
    path: String,
    body: Value,
}

fn spawn_sse_server_fn<F>(
    expected_requests: usize,
    mut responder: F,
) -> (String, Arc<Mutex<Vec<CapturedHttpRequest>>>)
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
            let path = req_line
                .split_whitespace()
                .nth(1)
                .unwrap_or("/")
                .to_owned();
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
            cap_clone.lock().unwrap().push(CapturedHttpRequest {
                path,
                body: parsed_body,
            });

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

fn spawn_sse_server(replies: Vec<String>) -> (String, Arc<Mutex<Vec<CapturedHttpRequest>>>) {
    let total = replies.len();
    let mut queue = VecDeque::from(replies);
    spawn_sse_server_fn(total, move |_, _| queue.pop_front().unwrap_or_default())
}

fn make_minimal_png_base64() -> String {
    let mut buf: Vec<u8> = Vec::with_capacity(64);
    buf.extend_from_slice(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]);
    buf.extend_from_slice(&13u32.to_be_bytes());
    buf.extend_from_slice(b"IHDR");
    buf.extend_from_slice(&16u32.to_be_bytes());
    buf.extend_from_slice(&16u32.to_be_bytes());
    buf.extend_from_slice(&[8, 2, 0, 0, 0]);
    buf.extend_from_slice(&0u32.to_be_bytes());
    buf.extend_from_slice(&0u32.to_be_bytes());
    buf.extend_from_slice(b"IEND");
    buf.extend_from_slice(&0u32.to_be_bytes());
    base64::encode(&buf)
}

#[tokio::test]
async fn deepseek_reasoning_text_multi_step_tool_loop_watch_non_dup_and_cold_reopen() {
    assert_eq!(SESSION_SCHEMA_VERSION, 7);

    // Step 1: DeepSeek-style `reasoning_text` deltas + `.done` + `output_item.done` + `response.completed`
    // (NO `encrypted_content`, HAS `id: "rs_ds_1"` which MUST NOT be replayed without encrypted_content!).
    let sse_1 = concat!(
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_ds_1\"}}\n\n",
        "data: {\"type\":\"response.reasoning_text.delta\",\"output_index\":0,\"item_id\":\"rs_ds_1\",\"delta\":\"Check X \"}\n\n",
        "data: {\"type\":\"response.reasoning_text.delta\",\"output_index\":0,\"item_id\":\"rs_ds_1\",\"delta\":\"then call ping\"}\n\n",
        "data: {\"type\":\"response.reasoning_text.done\",\"output_index\":0,\"item_id\":\"rs_ds_1\",\"text\":\"Check X then call ping\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_ds_1\",\"summary\":[],\"content\":[{\"type\":\"reasoning_text\",\"text\":\"Check X then call ping\"}]}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_ds_1\",\"name\":\"ping_tool\"}}\n\n",
        "data: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":1,\"delta\":\"{\\\"x\\\":7}\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_ds_1\",\"name\":\"ping_tool\",\"arguments\":\"{\\\"x\\\":7}\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"reasoning\",\"id\":\"rs_ds_1\",\"summary\":[],\"content\":[{\"type\":\"reasoning_text\",\"text\":\"Check X then call ping\"}]},{\"type\":\"function_call\",\"call_id\":\"call_ds_1\",\"name\":\"ping_tool\",\"arguments\":\"{\\\"x\\\":7}\"}],\"usage\":{\"input_tokens\":100,\"output_tokens\":25,\"output_tokens_details\":{\"reasoning_tokens\":15}}}}\n\n",
    )
    .to_owned();

    // Step 2: Final answer with a second `reasoning_text` block.
    let sse_2 = concat!(
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_ds_2\"}}\n\n",
        "data: {\"type\":\"response.reasoning_text.delta\",\"output_index\":0,\"delta\":\"Got pong 7\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_ds_2\",\"summary\":[],\"content\":[{\"type\":\"reasoning_text\",\"text\":\"Got pong 7\"}]}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"output_index\":1,\"delta\":\"Answer is 7\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":140,\"output_tokens\":12}}}\n\n",
    )
    .to_owned();

    let (base_url, captured) = spawn_sse_server(vec![sse_1, sse_2]);
    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "deepseek",
        "type": "openai-responses",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "ds_key"},
        "models": [{
            "id": "deepseek-reasoner",
            "contextTokens": 128_000,
            "maxOutputTokens": 8_192,
            "reasoningEfforts": ["low", "medium", "high"]
        }]
    });
    let ping_tool = define_tool(ToolOptions::new(
        "ping_tool",
        "Echo integer x",
        json!({"type": "object", "properties": {"x": {"type": "integer"}}}),
        Arc::new(|args, _| Box::pin(async move { Ok(json!({"pong": args["x"]})) })),
    ))
    .unwrap();
    let mut p = ProfileOptions::new("main", "DeepSeek test", "deepseek/deepseek-reasoner");
    p.models.default_effort = Some("medium".into());
    p.tools = vec!["ping_tool".into()];

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    srv_opts.registered_tools = vec![ping_tool.clone()];
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-ds".into()) })));
    let srv = create_agent_server(srv_opts).unwrap();

    let mut create_opts = CreateSessionOptions::new("main");
    create_opts.session_id = Some("ds-loop".into());
    let sess = srv.create_session(create_opts).await.unwrap();

    let mut watch = sess.watch(None).unwrap();
    let _snap = watch.next().await.unwrap().unwrap();
    let reasoning_deltas = Arc::new(Mutex::new(Vec::<String>::new()));
    let rd_bg = Arc::clone(&reasoning_deltas);
    let collector = tokio::spawn(async move {
        while let Some(Ok(ev)) = watch.next().await {
            if ev["type"] == "delta" && ev["kind"] == "reasoning" {
                rd_bg
                    .lock()
                    .unwrap()
                    .push(ev["text"].as_str().unwrap_or_default().to_owned());
            }
            if ev["type"] == "turn_completed" {
                break;
            }
        }
    });

    sess.submit("run ping 7", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    collector.await.unwrap();

    // WatchStream received each reasoning delta ONCE (`.done` and `response.completed` did NOT duplicate!).
    assert_eq!(
        *reasoning_deltas.lock().unwrap(),
        vec![
            "Check X ".to_owned(),
            "then call ping".to_owned(),
            "Got pong 7".to_owned(),
        ]
    );

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].path, "/v1/responses");
    assert_eq!(reqs[0].body["store"], json!(false));
    assert_eq!(
        reqs[0].body["include"],
        json!(["reasoning.encrypted_content"])
    );
    assert_eq!(
        reqs[0].body["reasoning"],
        json!({"effort": "medium", "summary": "auto"})
    );

    // Step 2 wire body MUST replay `reasoning_text` (`content`) WITHOUT `id` or `encrypted_content`!
    let input_2 = reqs[1].body["input"].as_array().unwrap();
    let reasoning_item = input_2
        .iter()
        .find(|it| it["type"] == "reasoning")
        .expect("step 2 must replay DeepSeek reasoning_text item");
    assert_eq!(
        *reasoning_item,
        json!({
            "type": "reasoning",
            "summary": [],
            "content": [{"type": "reasoning_text", "text": "Check X then call ping"}],
        })
    );
    assert!(reasoning_item.get("id").is_none());
    assert!(reasoning_item.get("encrypted_content").is_none());
    drop(reqs);

    // Verify persistent journal & cold reopen hydrate `reasoningFormat: "content"` losslessly.
    let page_before = sess.messages_page(MessagesPageOptions::latest(10)).unwrap();
    let step1_asst = &page_before.items[1];
    assert_eq!(step1_asst["blocks"][0]["reasoningFormat"], json!("content"));
    assert_eq!(step1_asst["blocks"][0]["reasoningId"], json!("rs_ds_1"));
    assert_eq!(
        step1_asst["blocks"][0]["text"],
        json!("Check X then call ping")
    );
    assert!(step1_asst["blocks"][0].get("reasoningSummary").is_none());

    sess.close().await;
    srv.close().await;

    // Cold reopen from disk with Schema v6 unchanged.
    let mut p2 = ProfileOptions::new("main", "DeepSeek test", "deepseek/deepseek-reasoner");
    p2.models.default_effort = Some("medium".into());
    p2.tools = vec!["ping_tool".into()];
    let prov2 = json!({
        "id": "deepseek",
        "type": "openai-responses",
        "baseUrl": "http://127.0.0.1:1/v1",
        "auth": {"scheme": "bearer", "credentialRef": "ds_key"},
        "models": [{
            "id": "deepseek-reasoner",
            "contextTokens": 128_000,
            "maxOutputTokens": 8_192,
            "reasoningEfforts": ["low", "medium", "high"]
        }]
    });
    let mut srv_opts2 =
        AgentServerOptions::new(dir.path(), vec![define_profile(p2).unwrap()], vec![prov2]);
    srv_opts2.registered_tools = vec![ping_tool];
    let srv2 = create_agent_server(srv_opts2).unwrap();
    let reopened = srv2.open_session("ds-loop").await.unwrap();
    let page_after = reopened
        .messages_page(MessagesPageOptions::latest(10))
        .unwrap();
    assert_eq!(page_after.items[1]["blocks"], step1_asst["blocks"]);
    reopened.close().await;
    srv2.close().await;
}

#[tokio::test]
async fn mixed_summary_content_multi_reasoning_output_index_and_completed_fallback() {
    // Turn 1 Step 1: mixed `summary` + `content` + `encrypted_content` + `id` (all 4 replayed on Step 2!)
    // PLUS a second reasoning item at `output_index: 2` with its OWN id/text (proving D4 per-output_index isolation!).
    let sse_1 = concat!(
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_mix_0\"}}\n\n",
        "data: {\"type\":\"response.reasoning_summary_text.delta\",\"output_index\":0,\"delta\":\"Brief plan\"}\n\n",
        "data: {\"type\":\"response.reasoning_text.delta\",\"output_index\":0,\"delta\":\"Detailed chain\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_mix_0\",\"encrypted_content\":\"ENC_MIX_0\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"Brief plan\"}],\"content\":[{\"type\":\"reasoning_text\",\"text\":\"Detailed chain\"}]}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"output_index\":1,\"delta\":\"Mid text\"}\n\n",
        // Second reasoning item at output_index=2 arriving via `.done` ONLY (no deltas!)
        "data: {\"type\":\"response.output_item.added\",\"output_index\":2,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_done_2\"}}\n\n",
        "data: {\"type\":\"response.reasoning_text.done\",\"item_id\":\"rs_done_2\",\"text\":\"Done-only thought\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":2,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_done_2\",\"summary\":[],\"content\":[{\"type\":\"reasoning_text\",\"text\":\"Done-only thought\"}]}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"output_index\":3,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_m1\",\"name\":\"echo_tool\"}}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":3,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_m1\",\"name\":\"echo_tool\",\"arguments\":\"{}\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":50,\"output_tokens\":20}}}\n\n",
    )
    .to_owned();

    // Turn 1 Step 2: pure non-delta gateway sending `reasoning` + `message` ONLY inside `response.completed.response.output`!
    let sse_2 = concat!(
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"reasoning\",\"id\":\"rs_completed_only\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"Sum C\"}],\"content\":[{\"type\":\"reasoning_text\",\"text\":\"Completed-only chain\"}]},{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"Non-delta final\"}]}],\"usage\":{\"input_tokens\":80,\"output_tokens\":10}}}\n\n",
    )
    .to_owned();

    // Turn 2: verifies the non-delta completed-only reasoning from Turn 1 Step 2 replays on Turn 2!
    let sse_3 = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Turn 2 ok\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":90,\"output_tokens\":5}}}\n\n",
    )
    .to_owned();

    let (base_url, captured) = spawn_sse_server(vec![sse_1, sse_2, sse_3]);
    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "hyb",
        "type": "openai-responses",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "m1", "contextTokens": 128_000, "maxOutputTokens": 4096}]
    });
    let echo_tool = define_tool(ToolOptions::new(
        "echo_tool",
        "Echo",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    ))
    .unwrap();
    let mut p = ProfileOptions::new("main", "Hybrid test", "hyb/m1");
    p.tools = vec!["echo_tool".into()];

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    srv_opts.registered_tools = vec![echo_tool];
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-h".into()) })));
    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    sess.submit("turn 1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.submit("turn 2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 3);

    // Request 2 must replay BOTH reasoning items from Step 1 independently without cross-contamination!
    let input_2 = reqs[1].body["input"].as_array().unwrap();
    let r_items_2: Vec<&Value> = input_2
        .iter()
        .filter(|it| it["type"] == "reasoning")
        .collect();
    assert_eq!(r_items_2.len(), 2);
    assert_eq!(
        *r_items_2[0],
        json!({
            "type": "reasoning",
            "id": "rs_mix_0",
            "summary": [{"type": "summary_text", "text": "Brief plan"}],
            "content": [{"type": "reasoning_text", "text": "Detailed chain"}],
            "encrypted_content": "ENC_MIX_0",
        })
    );
    assert_eq!(
        *r_items_2[1],
        json!({
            "type": "reasoning",
            "summary": [],
            "content": [{"type": "reasoning_text", "text": "Done-only thought"}],
        })
    );

    // Request 3 must ALSO replay the completed-only reasoning from Step 2!
    let input_3 = reqs[2].body["input"].as_array().unwrap();
    assert!(input_3.iter().any(|it| {
        *it == json!({
            "type": "reasoning",
            "summary": [{"type": "summary_text", "text": "Sum C"}],
            "content": [{"type": "reasoning_text", "text": "Completed-only chain"}],
        })
    }));

    // Verify persisted blocks on Turn 1 Step 1 & Step 2
    let msgs = sess.messages_page(MessagesPageOptions::latest(20)).unwrap().items;
    assert_eq!(msgs[1]["blocks"][0]["reasoningFormat"], json!("content"));
    assert_eq!(
        msgs[1]["blocks"][0]["reasoningSummary"],
        json!("Brief plan")
    );
    assert_eq!(msgs[1]["blocks"][0]["encryptedContent"], json!("ENC_MIX_0"));
    assert_eq!(msgs[1]["blocks"][0]["reasoningId"], json!("rs_mix_0"));
    assert_eq!(msgs[1]["blocks"][2]["text"], json!("Done-only thought"));
    assert_eq!(msgs[1]["blocks"][2]["reasoningId"], json!("rs_done_2"));
    assert!(msgs[1]["blocks"][2].get("encryptedContent").is_none());

    assert_eq!(msgs[3]["blocks"][0]["text"], json!("Completed-only chain"));
    assert_eq!(msgs[3]["blocks"][0]["reasoningSummary"], json!("Sum C"));
    assert_eq!(msgs[3]["blocks"][0]["reasoningFormat"], json!("content"));

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn official_openai_summary_unchanged_d2_effort_none_and_d3_cross_model_strip() {
    let sse_1 = concat!(
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_oai_1\"}}\n\n",
        "data: {\"type\":\"response.reasoning_summary_text.delta\",\"output_index\":0,\"delta\":\"OAI Plan\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_oai_1\",\"encrypted_content\":\"ENC_OAI_1\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"OAI Plan\"}]}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_o1\",\"name\":\"ping\"}}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_o1\",\"name\":\"ping\",\"arguments\":\"{}\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":40,\"output_tokens\":10}}}\n\n",
    )
    .to_owned();
    let sse_2 = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Done 1\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":60,\"output_tokens\":5}}}\n\n",
    )
    .to_owned();
    let sse_3 = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"No effort reply\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":70,\"output_tokens\":5}}}\n\n",
    )
    .to_owned();
    let sse_4 = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Switched model reply\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":80,\"output_tokens\":5}}}\n\n",
    )
    .to_owned();

    let (base_url, captured) = spawn_sse_server(vec![sse_1, sse_2, sse_3, sse_4]);
    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "oai",
        "type": "openai-responses",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "oai_key"},
        "models": [
            {
                "id": "gpt-5",
                "contextTokens": 128_000,
                "maxOutputTokens": 4096,
                "reasoningEfforts": ["none", "low", "medium", "high"]
            },
            {
                "id": "gpt-5-mini",
                "contextTokens": 128_000,
                "maxOutputTokens": 4096,
                "reasoningEfforts": ["none", "low"]
            }
        ]
    });
    let ping = define_tool(ToolOptions::new(
        "ping",
        "Ping",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"pong": true})) })),
    ))
    .unwrap();
    let mut p = ProfileOptions::new("main", "OAI test", "oai/gpt-5");
    p.models.allowed = Some(vec!["oai/gpt-5".into(), "oai/gpt-5-mini".into()]);
    p.models.default_effort = Some("high".into());
    p.tools = vec!["ping".into()];

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    srv_opts.registered_tools = vec![ping];
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-oai".into()) })));
    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Turn 1: high effort -> `include: ["reasoning.encrypted_content"]` + summary-only replay
    sess.submit("step 1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Turn 2: directive switches effort -> "none" (D2: NO "summary", NO "include"!)
    let conv = sess.conversation("main").unwrap();
    conv.directive(
        "followUp",
        vec![
            json!({"type": "effort", "effort": "none"}),
            json!({"type": "message", "content": "effort none turn"}),
        ],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Turn 3: directive switches model -> "oai/gpt-5-mini" (D3: foreign reasoning stripped!)
    conv.directive(
        "followUp",
        vec![
            json!({"type": "model", "model": "oai/gpt-5-mini"}),
            json!({"type": "effort", "effort": "low"}),
            json!({"type": "message", "content": "model switch turn"}),
        ],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 4);

    // Req 1: effort = "high"
    assert_eq!(
        reqs[0].body["reasoning"],
        json!({"effort": "high", "summary": "auto"})
    );
    assert_eq!(
        reqs[0].body["include"],
        json!(["reasoning.encrypted_content"])
    );

    // Req 2: summary_text replay MUST keep id/summary/encrypted_content and NEVER emit "content"!
    let r2 = reqs[1].body["input"]
        .as_array()
        .unwrap()
        .iter()
        .find(|it| it["type"] == "reasoning")
        .unwrap();
    assert_eq!(
        *r2,
        json!({
            "type": "reasoning",
            "id": "rs_oai_1",
            "summary": [{"type": "summary_text", "text": "OAI Plan"}],
            "encrypted_content": "ENC_OAI_1",
        })
    );
    assert!(r2.get("content").is_none());

    // Req 3: effort = "none" -> NO "summary", NO "include"!
    assert_eq!(reqs[2].body["reasoning"], json!({"effort": "none"}));
    assert!(reqs[2].body.get("include").is_none());

    // Req 4: switched to gpt-5-mini -> ZERO reasoning items replayed!
    assert!(
        !reqs[3].body["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|it| it["type"] == "reasoning")
    );

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn layer7_notices_synthetic_pairs_and_d8_sideband_disabled_over_live_sse() {
    // Req 1 (Turn 1 Step 1): receives `task_board_notice` (merged into initial `user` message),
    // responds with DeepSeek `reasoning_text` + `ping` tool call.
    let sse_1 = concat!(
        "data: {\"type\":\"response.reasoning_text.delta\",\"delta\":\"Think before ping\"}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"call_id\":\"c_real_1\",\"name\":\"ping\"}}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"call_id\":\"c_real_1\",\"name\":\"ping\",\"arguments\":\"{}\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":50,\"output_tokens\":10}}}\n\n",
    )
    .to_owned();
    // Req 2 (Turn 1 Step 2): receives `function_call_output` + `tool_changes_notice` (as a NEW `user` item after `function_call_output`!),
    // replies "draft" -> `on_before_settle` bounces ONCE (`completion_settle_feedback` synthetic pair!).
    let sse_2 = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"draft\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":70,\"output_tokens\":5}}}\n\n",
    )
    .to_owned();
    // Req 3 (Turn 1 Step 3): receives `<runtime_event name="completion_settle_feedback">` -> replies "final settled".
    let sse_3 = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"final settled\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":90,\"output_tokens\":5}}}\n\n",
    )
    .to_owned();
    // Req 4 (`post_event` wake -> Turn 2): receives `<runtime_event name="conversation_inbox_delivery">` -> replies "saw inbox".
    let sse_4 = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"saw inbox\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":110,\"output_tokens\":5}}}\n\n",
    )
    .to_owned();
    // Req 5 (`sideband(tools_mode = Disabled)`): D8 verifies ZERO orphaned `type: "reasoning"` and ZERO `tools`/`function_call`!
    let sse_5 = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"sideband clean\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":120,\"output_tokens\":5}}}\n\n",
    )
    .to_owned();

    let (base_url, captured) = spawn_sse_server(vec![sse_1, sse_2, sse_3, sse_4, sse_5]);
    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "ds",
        "type": "openai-responses",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "r1", "contextTokens": 128_000, "maxOutputTokens": 4096}]
    });

    let srv_slot: Arc<Mutex<Option<Arc<solaris_agent::AgentServer>>>> =
        Arc::new(Mutex::new(None));
    let srv_for_tool = Arc::clone(&srv_slot);
    let ping = define_tool(ToolOptions::new(
        "ping",
        "Ping and add dynamic tool group to trigger Layer 7 tool_changes_notice after function_call_output",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let srv_cell = Arc::clone(&srv_for_tool);
            Box::pin(async move {
                // Dynamically inject a tool group during tool execution so Step 2 sees
                // `tool_changes_notice` immediately after `function_call_output`!
                let srv_opt = srv_cell.lock().unwrap().clone();
                if let Some(s) = srv_opt {
                    let dyn_tool = define_tool(
                        ToolOptions::new(
                            "gh_issue",
                            "Dynamic GH tool",
                            json!({"type": "object", "properties": {}}),
                            Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
                        )
                        .with_kind("mcp"),
                    )
                    .unwrap();
                    let _ = s
                        .update_surface(UpdateSurfacePatch::new().with_tool_group(
                            "mcp:gh",
                            ToolGroupUpdate::new(vec![dyn_tool]),
                        ))
                        .await
                        .unwrap();
                }
                Ok(json!({"pong": true}))
            })
        }),
    ))
    .unwrap();

    let bounced = Arc::new(AtomicBool::new(false));
    let bounced_cb = Arc::clone(&bounced);

    let mut p = ProfileOptions::new("main", "Layer 7 + synthetic test", "ds/r1");
    p.tools = vec!["ping".into()];
    p.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Dynamic,
        groups: vec!["mcp:*".into()],
        dynamic_delivery: ToolDelivery::Eager,
        discovery: ToolDiscoveryMode::Always,
    });
    let mut tb = TaskBoardConfig::enabled();
    tb.require_clean_on_settle = false;
    p.task_board = Some(tb);
    p.on_before_settle = Some(Arc::new(move |_ctx| {
        let first = !bounced_cb.swap(true, Ordering::SeqCst);
        Box::pin(async move {
            if first {
                Ok(SettleDecision::Continue {
                    feedback: "Please refine draft".into(),
                    source: None,
                })
            } else {
                Ok(SettleDecision::Settle {
                    normalized_output: None,
                })
            }
        })
    }));

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    srv_opts.registered_tools = vec![ping];
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-ds".into()) })));
    let srv = Arc::new(create_agent_server(srv_opts).unwrap());
    *srv_slot.lock().unwrap() = Some(Arc::clone(&srv));

    let mut cs = CreateSessionOptions::new("main");
    cs.initial_tasks = Some(vec![json!({"id": "t1", "title": "Ship v0.11.1", "status": "in_progress"})]);
    let sess = srv.create_session(cs).await.unwrap();

    sess.submit("start work", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Deliver a `post_event` synthetic inbox message and wake the conversation!
    let mut ev_opts = PostToInboxOptions::new("ci", "build_passed");
    ev_opts.data = Some(json!({"sha": "abc123"}));
    ev_opts.wake = Some("always".into());
    sess.post_to_inbox(ev_opts).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Run `sideband(tools_mode = Disabled)` (D8)
    let probe_res = sess
        .conversation("main")
        .unwrap()
        .probe_with(
            ProbeOptions::new("Summarize state").with_tools_mode(SidebandToolsMode::Disabled),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(probe_res["text"], json!("sideband clean"));

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 5);

    // Req 1: `task_board_notice` merged into the initial `user` message (ZERO synthetic function_call!).
    let in1 = reqs[0].body["input"].as_array().unwrap();
    assert_eq!(in1.len(), 1);
    assert_eq!(in1[0]["role"], json!("user"));
    let u1_parts = in1[0]["content"].as_array().unwrap();
    assert_eq!(u1_parts.len(), 2);
    assert_eq!(u1_parts[0]["text"], json!("start work"));
    assert!(
        u1_parts[1]["text"]
            .as_str()
            .unwrap()
            .contains("<task_board")
    );

    // Req 2: Layer 7 notices (`task_board_notice` + `tool_changes_notice`) appear in order as a NEW
    // `user` message right after `function_call_output`!
    let in2 = reqs[1].body["input"].as_array().unwrap();
    assert_eq!(in2[in2.len() - 2]["type"], json!("function_call_output"));
    assert_eq!(in2[in2.len() - 1]["type"], json!("message"));
    assert_eq!(in2[in2.len() - 1]["role"], json!("user"));
    let tail2_parts = in2[in2.len() - 1]["content"].as_array().unwrap();
    assert_eq!(tail2_parts.len(), 2);
    assert!(
        tail2_parts[0]["text"]
            .as_str()
            .unwrap()
            .contains("<task_board")
    );
    assert!(
        tail2_parts[1]["text"]
            .as_str()
            .unwrap()
            .contains("<tool_changes>")
    );

    // Req 3: `completion_settle_feedback` projected as `<runtime_event name="completion_settle_feedback">`!
    let in3_str = reqs[2].body["input"].to_string();
    assert!(in3_str.contains("<runtime_event name=\\\"completion_settle_feedback\\\">"));
    assert!(in3_str.contains("Please refine draft"));
    assert!(
        !reqs[2].body["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|it| it["type"] == "function_call" && it["name"] == "completion_settle_feedback")
    );

    // Req 4: `conversation_inbox_delivery` projected as `<runtime_event name="conversation_inbox_delivery">`!
    let in4_str = reqs[3].body["input"].to_string();
    assert!(in4_str.contains("<runtime_event name=\\\"conversation_inbox_delivery\\\">"));
    assert!(in4_str.contains("build_passed"));
    assert!(
        !reqs[3].body["input"]
            .as_array()
            .unwrap()
            .iter()
            .any(|it| it["type"] == "function_call" && it["name"] == "conversation_inbox_delivery")
    );

    // Req 5: D8 `sideband(tools_mode = Disabled)` has NO tools, NO tool_choice, NO function_call,
    // and ZERO orphaned `type: "reasoning"` items on the folded tool-call assistant message!
    assert!(reqs[4].body.get("tools").is_none());
    assert!(reqs[4].body.get("tool_choice").is_none());
    let in5 = reqs[4].body["input"].as_array().unwrap();
    assert!(!in5.iter().any(|it| it["type"] == "function_call"));
    assert!(!in5.iter().any(|it| it["type"] == "function_call_output"));
    assert!(
        !in5.iter().any(|it| it["type"] == "reasoning"),
        "D8: sideband(tools_mode=Disabled) MUST NOT emit orphaned reasoning items"
    );

    // Confirm persistent journal holds native `role: "event"` records verbatim!
    let persisted = sess.messages_page(MessagesPageOptions::latest(50)).unwrap().items;
    assert!(
        persisted
            .iter()
            .any(|m| m["role"] == json!("event") && m["event"] == json!("completion_settle_feedback"))
    );
    assert!(
        persisted
            .iter()
            .any(|m| m["role"] == json!("event") && m["event"] == json!("conversation_inbox_delivery"))
    );

    *srv_slot.lock().unwrap() = None;
    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn multimodal_tool_scheduling_results_and_compacted_context_anchor_wire_projection() {
    let release_slow = Arc::new(tokio::sync::Notify::new());
    let release_slow_srv = Arc::clone(&release_slow);

    let (base_url, captured) = spawn_sse_server_fn(5, move |req_idx, body| match req_idx {
        // Req 1: call fast_t + slow_img_t concurrently
        0 => concat!(
            "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"call_id\":\"c_fast\",\"name\":\"fast_t\"}}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"call_id\":\"c_fast\",\"name\":\"fast_t\",\"arguments\":\"{}\"}}\n\n",
            "data: {\"type\":\"response.output_item.added\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"call_id\":\"c_slow\",\"name\":\"slow_img_t\"}}\n\n",
            "data: {\"type\":\"response.output_item.done\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"call_id\":\"c_slow\",\"name\":\"slow_img_t\",\"arguments\":\"{}\"}}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":50,\"output_tokens\":10}}}\n\n",
        )
        .to_owned(),
        // Req 2: fast_t done, slow_img_t still running -> release slow_img_t now & attempt early stop
        // so CompletionGate drains slow_img_t and materializes `tool_scheduling_results`!
        1 => {
            release_slow_srv.notify_one();
            concat!(
                "data: {\"type\":\"response.output_text.delta\",\"delta\":\"early stop\"}\n\n",
                "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":70,\"output_tokens\":5}}}\n\n",
            )
            .to_owned()
        }
        // Req 3: receives synthetic multimodal `tool_scheduling_results` (`<runtime_event>` + `input_image`!)
        2 => concat!(
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"saw late image\"}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":90,\"output_tokens\":5}}}\n\n",
        )
        .to_owned(),
        // Req 4: `compact()` sideband plan replacing `u_1..u_2` and keeping `u_3..last_unit`
        3 => {
            let prompt_txt = body["input"]
                .as_array()
                .and_then(|arr| arr.last())
                .and_then(|m| m["content"][0]["text"].as_str())
                .unwrap_or_default();
            // Extract the highest `u_N` unit ID listed in the compaction prompt.
            let mut max_u = 3u64;
            for tok in prompt_txt.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
                if let Some(rest) = tok.strip_prefix("u_")
                    && let Ok(n) = rest.parse::<u64>()
                {
                    max_u = max_u.max(n);
                }
            }
            let plan_json = serde_json::to_string(&json!({
                "spans": [
                    {
                        "action": "compact",
                        "startUnitId": "u_1",
                        "endUnitId": "u_2",
                        "summary": "Earlier turn captured late image cleanly.",
                        "preservedRefs": null
                    },
                    {
                        "action": "keep",
                        "startUnitId": "u_3",
                        "endUnitId": format!("u_{max_u}"),
                        "summary": null,
                        "preservedRefs": null
                    }
                ]
            }))
            .unwrap();
            format!(
                "data: {}\n\n{}\n\n",
                json!({"type": "response.output_text.delta", "delta": plan_json}),
                "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":100,\"output_tokens\":20}}}"
            )
        }
        // Req 5: next turn after compaction -> receives `compacted_context_anchor` directly as user `input_text`
        _ => concat!(
            "data: {\"type\":\"response.output_text.delta\",\"delta\":\"post compact ok\"}\n\n",
            "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":60,\"output_tokens\":5}}}\n\n",
        )
        .to_owned(),
    });
    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "ds",
        "type": "openai-responses",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{
            "id": "vl",
            "contextTokens": 128_000,
            "maxOutputTokens": 4096,
            "inputModalities": ["text", "image"]
        }]
    });

    let png_b64 = make_minimal_png_base64();
    let fast_t = define_tool(ToolOptions::new(
        "fast_t",
        "Fast",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"fast": true})) })),
    ))
    .unwrap();
    let release_slow_tool = Arc::clone(&release_slow);
    let mut slow_opts = ToolOptions::new(
        "slow_img_t",
        "Slow image tool",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let notify = Arc::clone(&release_slow_tool);
            Box::pin(async move {
                notify.notified().await;
                Ok(json!({"label": "LATE_PNG"}))
            })
        }),
    );
    let png_for_tool = png_b64.clone();
    slow_opts.to_model_parts = Some(Arc::new(move |_| {
        vec![
            ContentPart::text("{\"label\":\"LATE_PNG\"}"),
            ContentPart::image("image/png", png_for_tool.clone()),
        ]
    }));
    let slow_t = define_tool(slow_opts).unwrap();

    let mut p = ProfileOptions::new("main", "Multimodal + compact test", "ds/vl");
    p.tools = vec!["fast_t".into(), "slow_img_t".into()];
    p.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(4),
        serial_tools: vec![],
    });
    p.context = Some(ContextOptions {
        headroom_tokens: Some(1024),
        compaction: Some(CompactionOptions {
            prompt: Some("Summarize early history.".into()),
            background_trigger_ratio: Some(0.75),
            blocking_limit_ratio: Some(0.95),
            model: None,
            tools_mode: None,
            ..Default::default()
        }),
        recall_synthesis: Some(false),
        ..Default::default()
    });

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    srv_opts.registered_tools = vec![fast_t, slow_t];
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-vl".into()) })));
    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    sess.submit(
        &format!("capture image {}", "verbose-context ".repeat(60)),
        None,
        None,
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Trigger explicit compaction to materialize a `compacted_context_anchor` synthetic pair on projection.
    let compacted = sess.compact(None, None).await.unwrap();
    assert!(compacted.is_some());

    sess.submit("after compact", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 5);

    // Req 3: `tool_scheduling_results` projected as `<runtime_event>` + preserved `input_image`, ZERO synthetic `function_call`!
    let in3 = reqs[2].body["input"].as_array().unwrap();
    assert!(
        !in3.iter()
            .any(|it| it["type"] == "function_call" && it["name"] == "tool_scheduling_results")
    );
    let sched_user = in3
        .iter()
        .rev()
        .find(|it| it["type"] == "message" && it["role"] == "user")
        .expect("multimodal tool_scheduling_results must project onto a user message");
    let sched_parts = sched_user["content"].as_array().unwrap();
    assert!(sched_parts.iter().any(|p| {
        p["type"] == "input_text"
            && p["text"]
                .as_str()
                .unwrap_or_default()
                .contains("<runtime_event name=\"tool_scheduling_results\">")
            && p["text"]
                .as_str()
                .unwrap_or_default()
                .contains("LATE_PNG")
    }));
    assert!(sched_parts.iter().any(|p| {
        p["type"] == "input_image"
            && p["image_url"]
                .as_str()
                .unwrap_or_default()
                .starts_with("data:image/png;base64,")
    }));

    // Req 5: `compacted_context_anchor` projected directly as user `input_text` (no `<runtime_event>`, no `function_call`)!
    let in5 = reqs[4].body["input"].as_array().unwrap();
    assert!(
        !in5.iter()
            .any(|it| it["type"] == "function_call" && it["name"] == "compacted_context_anchor")
    );
    let anchor_text = in5[0]["content"][0]["text"].as_str().unwrap();
    assert!(anchor_text.contains("Earlier turn captured late image cleanly."));
    assert!(!anchor_text.contains("<runtime_event"));

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn review_p2_1_p2_3_and_parity_block_order_item_id_bare_string_and_incomplete_disallow_tools()
{
    use std::sync::atomic::AtomicUsize;

    // 1. P2-1: `response.completed` with interleaved `[encrypted-only reasoning, message, reasoning]`
    //    MUST preserve exact `[reasoning_0, text, reasoning_2]` block order!
    let sse_p2_1 = concat!(
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[",
        "{\"type\":\"reasoning\",\"id\":\"rs_enc_0\",\"summary\":[],\"encrypted_content\":\"ENC_0\"},",
        "{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"Answer\"}]},",
        "{\"type\":\"reasoning\",\"id\":\"rs_sum_2\",\"summary\":[{\"type\":\"summary_text\",\"text\":\"Sum 2\"}],\"encrypted_content\":\"ENC_2\"}",
        "],\"usage\":{\"input_tokens\":20,\"output_tokens\":10}}}\n\n",
    )
    .to_owned();

    // 2. P2-3a: `reasoning_text.delta` with `item_id` (NO `output_item.added`, NO `output_item.done`)
    let sse_p2_3_delta = concat!(
        "data: {\"type\":\"response.reasoning_text.delta\",\"output_index\":0,\"item_id\":\"rs_delta_only\",\"delta\":\"Delta chain\"}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"output_index\":1,\"delta\":\"ok delta\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":25,\"output_tokens\":8}}}\n\n",
    )
    .to_owned();

    // 3. P2-3b: `reasoning_summary_text.done` with `item_id` (NO `output_item.added`, NO delta, NO `output_item.done`)
    let sse_p2_3_done = concat!(
        "data: {\"type\":\"response.reasoning_summary_text.done\",\"output_index\":0,\"item_id\":\"rs_done_only\",\"text\":\"Done summary\"}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"output_index\":1,\"delta\":\"ok done\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":30,\"output_tokens\":8}}}\n\n",
    )
    .to_owned();

    // 4. P2-3c: bare-string `summary` and `content` on `output_item.done`
    let sse_p2_3_bare = concat!(
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_bare\",\"summary\":\"Bare sum\",\"content\":\"Bare chain\"}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"output_index\":1,\"delta\":\"ok bare\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":35,\"output_tokens\":8}}}\n\n",
    )
    .to_owned();

    // 5. Parity P1-3a: unindexed `function_call_arguments.delta` (no `output_index`, no `output_item.added`)
    //    followed by `response.completed` with `[reasoning, function_call]` at index 1 -> MUST reconcile
    //    into a SINGLE tool call (no false duplicate!) and execute once.
    let sse_unindexed_fc = concat!(
        "data: {\"type\":\"response.function_call_arguments.delta\",\"delta\":\"{\\\"x\\\":9}\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[",
        "{\"type\":\"reasoning\",\"id\":\"rs_fc\",\"content\":\"Think fc\"},",
        "{\"type\":\"function_call\",\"id\":\"fc_1\",\"call_id\":\"call_unidx_1\",\"name\":\"echo_tool\",\"arguments\":\"{\\\"x\\\":9}\"}",
        "],\"usage\":{\"input_tokens\":40,\"output_tokens\":10}}}\n\n",
    )
    .to_owned();
    let sse_after_fc = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"echoed 9\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":45,\"output_tokens\":5}}}\n\n",
    )
    .to_owned();

    // 6. Parity P1-3b: `probe` (`toolChoice: "none"`) receiving `response.incomplete` (`max_output_tokens`)
    //    containing a `function_call` -> MUST reject as `invalid-stream` BEFORE `stop == "length"` clears calls!
    let sse_incomplete_disallowed_tool = concat!(
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"function_call\",\"call_id\":\"call_bad\",\"name\":\"echo_tool\"}}\n\n",
        "data: {\"type\":\"response.incomplete\",\"response\":{\"status\":\"incomplete\",\"incomplete_details\":{\"reason\":\"max_output_tokens\"},\"usage\":{\"input_tokens\":50,\"output_tokens\":5}}}\n\n",
    )
    .to_owned();

    let (base_url, _captured) = spawn_sse_server(vec![
        sse_p2_1,
        sse_p2_3_delta,
        sse_p2_3_done,
        sse_p2_3_bare,
        sse_unindexed_fc,
        sse_after_fc,
        sse_incomplete_disallowed_tool,
    ]);
    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "oai",
        "type": "openai-responses",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "m1", "contextTokens": 128_000, "maxOutputTokens": 4096}]
    });
    let tool_runs = Arc::new(AtomicUsize::new(0));
    let tool_runs_cb = Arc::clone(&tool_runs);
    let echo_tool = define_tool(ToolOptions::new(
        "echo_tool",
        "Echo x",
        json!({"type": "object", "properties": {"x": {"type": "integer"}}}),
        Arc::new(move |args, _| {
            tool_runs_cb.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(json!({"echo": args["x"]})) })
        }),
    ))
    .unwrap();
    let mut p = ProfileOptions::new("main", "Review P2 tests", "oai/m1");
    p.tools = vec!["echo_tool".into()];

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    srv_opts.registered_tools = vec![echo_tool];
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-r".into()) })));
    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Turn 1: P2-1 block order preservation
    sess.submit("t1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let msgs = sess.messages_page(MessagesPageOptions::latest(20)).unwrap().items;
    let b1 = msgs[1]["blocks"].as_array().unwrap();
    assert_eq!(b1.len(), 3);
    assert_eq!(
        b1[0],
        json!({"type": "reasoning", "text": "", "encryptedContent": "ENC_0", "reasoningId": "rs_enc_0"})
    );
    assert_eq!(b1[1], json!({"type": "text", "text": "Answer"}));
    assert_eq!(
        b1[2],
        json!({"type": "reasoning", "text": "Sum 2", "encryptedContent": "ENC_2", "reasoningId": "rs_sum_2"})
    );

    // Turn 2: P2-3a delta item_id capture
    sess.submit("t2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let msgs = sess.messages_page(MessagesPageOptions::latest(20)).unwrap().items;
    assert_eq!(
        msgs[3]["blocks"][0],
        json!({"type": "reasoning", "text": "Delta chain", "reasoningFormat": "content", "reasoningId": "rs_delta_only"})
    );

    // Turn 3: P2-3b done item_id capture
    sess.submit("t3", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let msgs = sess.messages_page(MessagesPageOptions::latest(20)).unwrap().items;
    assert_eq!(
        msgs[5]["blocks"][0],
        json!({"type": "reasoning", "text": "Done summary", "reasoningId": "rs_done_only"})
    );

    // Turn 4: P2-3c bare-string summary & content
    sess.submit("t4", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let msgs = sess.messages_page(MessagesPageOptions::latest(20)).unwrap().items;
    assert_eq!(
        msgs[7]["blocks"][0],
        json!({"type": "reasoning", "text": "Bare chain", "reasoningFormat": "content", "reasoningSummary": "Bare sum", "reasoningId": "rs_bare"})
    );

    // Turn 5: Parity P1-3a unindexed function_call delta reconciled cleanly without false duplicate
    sess.submit("t5", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(tool_runs.load(Ordering::SeqCst), 1);
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("echoed 9")
    );

    // Probe (`toolChoice: "none"`): Parity P1-3b `response.incomplete` with a `function_call` MUST fail with `invalid-stream`!
    let err = sess
        .conversation("main")
        .unwrap()
        .probe("no tools allowed", None, None, None)
        .await
        .unwrap_err();
    assert_eq!(err.code, "invalid-stream");

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn review_p1_1_unindexed_distinct_item_ids_and_completed_slot_collisions() {
    // (a) Two unindexed `reasoning` items with distinct `item.id`s (NO `output_index` anywhere!)
    let sse_a = concat!(
        "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"reasoning\",\"id\":\"rs_unidx_a\"}}\n\n",
        "data: {\"type\":\"response.reasoning_text.delta\",\"item_id\":\"rs_unidx_a\",\"delta\":\"Thought A\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"reasoning\",\"id\":\"rs_unidx_a\",\"content\":[{\"type\":\"reasoning_text\",\"text\":\"Thought A\"}]}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"reasoning\",\"id\":\"rs_unidx_b\"}}\n\n",
        "data: {\"type\":\"response.reasoning_text.delta\",\"item_id\":\"rs_unidx_b\",\"delta\":\"Thought B\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"reasoning\",\"id\":\"rs_unidx_b\",\"content\":[{\"type\":\"reasoning_text\",\"text\":\"Thought B\"}]}}\n\n",
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Done A\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":20,\"output_tokens\":10}}}\n\n",
    )
    .to_owned();

    // (b) Two unindexed `function_call` items with distinct `item.id`s (NO `output_index` anywhere!)
    let sse_b_calls = concat!(
        "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"id\":\"fc_unidx_a\",\"call_id\":\"call_a\",\"name\":\"tag_tool\"}}\n\n",
        "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_unidx_a\",\"delta\":\"{\\\"tag\\\":\\\"A\\\"}\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"id\":\"fc_unidx_a\",\"call_id\":\"call_a\",\"name\":\"tag_tool\",\"arguments\":\"{\\\"tag\\\":\\\"A\\\"}\"}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"item\":{\"type\":\"function_call\",\"id\":\"fc_unidx_b\",\"call_id\":\"call_b\",\"name\":\"tag_tool\"}}\n\n",
        "data: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_unidx_b\",\"delta\":\"{\\\"tag\\\":\\\"B\\\"}\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"item\":{\"type\":\"function_call\",\"id\":\"fc_unidx_b\",\"call_id\":\"call_b\",\"name\":\"tag_tool\",\"arguments\":\"{\\\"tag\\\":\\\"B\\\"}\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":30,\"output_tokens\":10}}}\n\n",
    )
    .to_owned();
    let sse_b_done = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Done B\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":35,\"output_tokens\":5}}}\n\n",
    )
    .to_owned();

    // (c) `response.completed.output` delivering an unstreamed `reasoning` at index 0 colliding with
    //     streamed `rs_streamed` (output_index 0), AND an unstreamed `function_call` at index 1 colliding
    //     with streamed `fc_streamed` (output_index 1) -> ALL FOUR items MUST be preserved!
    let sse_c_collide = concat!(
        "data: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_streamed\"}}\n\n",
        "data: {\"type\":\"response.reasoning_text.delta\",\"output_index\":0,\"item_id\":\"rs_streamed\",\"delta\":\"Streamed R\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":0,\"item\":{\"type\":\"reasoning\",\"id\":\"rs_streamed\",\"content\":[{\"type\":\"reasoning_text\",\"text\":\"Streamed R\"}]}}\n\n",
        "data: {\"type\":\"response.output_item.added\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"id\":\"fc_streamed\",\"call_id\":\"call_s\",\"name\":\"tag_tool\"}}\n\n",
        "data: {\"type\":\"response.function_call_arguments.delta\",\"output_index\":1,\"item_id\":\"fc_streamed\",\"delta\":\"{\\\"tag\\\":\\\"S\\\"}\"}\n\n",
        "data: {\"type\":\"response.output_item.done\",\"output_index\":1,\"item\":{\"type\":\"function_call\",\"id\":\"fc_streamed\",\"call_id\":\"call_s\",\"name\":\"tag_tool\",\"arguments\":\"{\\\"tag\\\":\\\"S\\\"}\"}}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[",
        "{\"type\":\"reasoning\",\"id\":\"rs_unstreamed\",\"content\":[{\"type\":\"reasoning_text\",\"text\":\"Unstreamed R\"}]},",
        "{\"type\":\"function_call\",\"id\":\"fc_unstreamed\",\"call_id\":\"call_u\",\"name\":\"tag_tool\",\"arguments\":\"{\\\"tag\\\":\\\"U\\\"}\"}",
        "],\"usage\":{\"input_tokens\":40,\"output_tokens\":10}}}\n\n",
    )
    .to_owned();
    let sse_c_done = concat!(
        "data: {\"type\":\"response.output_text.delta\",\"delta\":\"Done C\"}\n\n",
        "data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"usage\":{\"input_tokens\":45,\"output_tokens\":5}}}\n\n",
    )
    .to_owned();

    let (base_url, _captured) =
        spawn_sse_server(vec![sse_a, sse_b_calls, sse_b_done, sse_c_collide, sse_c_done]);
    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "oai",
        "type": "openai-responses",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "m1", "contextTokens": 128_000, "maxOutputTokens": 4096}]
    });
    let tags = Arc::new(Mutex::new(Vec::<String>::new()));
    let tags_cb = Arc::clone(&tags);
    let tag_tool = define_tool(ToolOptions::new(
        "tag_tool",
        "Record tag",
        json!({"type": "object", "properties": {"tag": {"type": "string"}}}),
        Arc::new(move |args, _| {
            let tag = args["tag"].as_str().unwrap_or_default().to_owned();
            tags_cb.lock().unwrap().push(tag.clone());
            Box::pin(async move { Ok(json!({"recorded": tag})) })
        }),
    ))
    .unwrap();
    let mut p = ProfileOptions::new("main", "P1-1 collision test", "oai/m1");
    p.tools = vec!["tag_tool".into()];

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    srv_opts.registered_tools = vec![tag_tool];
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-p1".into()) })));
    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // (a) Two unindexed reasoning items remain distinct (zero overwrite/concatenation)
    sess.submit("turn a", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let msgs_a = sess.messages_page(MessagesPageOptions::latest(10)).unwrap().items;
    let blocks_a = msgs_a[1]["blocks"].as_array().unwrap();
    assert_eq!(blocks_a.len(), 3);
    assert_eq!(
        blocks_a[0],
        json!({"type": "reasoning", "text": "Thought A", "reasoningFormat": "content", "reasoningId": "rs_unidx_a"})
    );
    assert_eq!(
        blocks_a[1],
        json!({"type": "reasoning", "text": "Thought B", "reasoningFormat": "content", "reasoningId": "rs_unidx_b"})
    );
    assert_eq!(blocks_a[2], json!({"type": "text", "text": "Done A"}));

    // (b) Two unindexed function_call items both execute with distinct arguments
    sess.submit("turn b", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(*tags.lock().unwrap(), vec!["A".to_owned(), "B".to_owned()]);

    // (c) Colliding response.completed.output preserves ALL FOUR items (both reasonings + both tool calls)
    sess.submit("turn c", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        *tags.lock().unwrap(),
        vec!["A".to_owned(), "B".to_owned(), "S".to_owned(), "U".to_owned()]
    );
    let msgs_c = sess.messages_page(MessagesPageOptions::latest(20)).unwrap().items;
    let step_c_asst = msgs_c
        .iter()
        .find(|m| {
            m["role"] == "assistant"
                && m.get("toolCalls")
                    .and_then(Value::as_array)
                    .is_some_and(|tcs| tcs.iter().any(|tc| tc["id"] == "call_s"))
        })
        .expect("must find colliding tool step assistant message");
    let step_c_blocks = step_c_asst["blocks"].as_array().unwrap();
    assert_eq!(step_c_blocks.len(), 2);
    assert_eq!(
        step_c_blocks[0],
        json!({"type": "reasoning", "text": "Streamed R", "reasoningFormat": "content", "reasoningId": "rs_streamed"})
    );
    assert_eq!(
        step_c_blocks[1],
        json!({"type": "reasoning", "text": "Unstreamed R", "reasoningFormat": "content", "reasoningId": "rs_unstreamed"})
    );
    let step_c_tcs = step_c_asst["toolCalls"].as_array().unwrap();
    assert_eq!(step_c_tcs.len(), 2);
    assert_eq!(step_c_tcs[0]["id"], json!("call_s"));
    assert_eq!(step_c_tcs[1]["id"], json!("call_u"));

    sess.close().await;
    srv.close().await;
}
