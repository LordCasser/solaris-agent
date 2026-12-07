//! Comprehensive integration & adversarial test suite for Solaris Agent Rust SDK `v0.19.0`
//! (Schema v7 architectural closure: Native Runtime Events, Delegated Turns, Usage v0.4.0,
//! `maxSessionTokens` Confirmed Lower Bound, Unified Error Codes & Crash Recovery).

mod common;

use std::fs;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, BackgroundOptions, CompactionOptions, ContextOptions,
    ConversationConfigurePatch, CreateConversationOptions, CreateSessionOptions, DefaultProtocol,
    DelegationOptions, DirectiveBehavior, DirectiveOptions, Error, ForkSessionOptions,
    HumanInteractionOptions, MessageSummariesOptions, ModelStream, PERSISTENT_RUNTIME_EVENT_KINDS,
    ProfileLimits, ProfileOptions, Protocol, RUNTIME_EVENT_KINDS, RetentionPolicy,
    RuntimeEventSpec, SESSION_SCHEMA_VERSION, SessionSummaryStatus, SidebandOptions,
    TRANSIENT_RUNTIME_EVENT_KINDS, ToolBackground, ToolOptions, UsageQuery, create_agent_server,
    define_profile, define_tool,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

use common::{MockProtocol, default_provider, text_reply, tool_reply};

/// Minimal local HTTP mock server capturing wire requests and serving canned SSE responses.
struct MockWireServer {
    base_url: String,
    captured: Arc<Mutex<Vec<(String, Value)>>>,
    shutdown: tokio::sync::oneshot::Sender<()>,
}

impl MockWireServer {
    async fn start(handler: impl Fn(&str, &Value) -> String + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
        let cap_c = Arc::clone(&captured);
        let handler = Arc::new(handler);
        let (tx, mut rx) = tokio::sync::oneshot::channel::<()>();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    accept = listener.accept() => {
                        let Ok((mut sock, _)) = accept else { break };
                        let cap = Arc::clone(&cap_c);
                        let h = Arc::clone(&handler);
                        tokio::spawn(async move {
                            let mut buf = Vec::new();
                            let mut tmp = [0u8; 4096];
                            let mut header_end = None;
                            let mut content_len = 0usize;
                            while let Ok(n) = sock.read(&mut tmp).await {
                                if n == 0 {
                                    break;
                                }
                                buf.extend_from_slice(&tmp[..n]);
                                if header_end.is_none()
                                    && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                                {
                                    header_end = Some(pos + 4);
                                    let hdr = String::from_utf8_lossy(&buf[..pos]);
                                    for line in hdr.lines() {
                                        if let Some((k, v)) = line.split_once(':')
                                            && k.eq_ignore_ascii_case("content-length")
                                        {
                                            content_len = v.trim().parse().unwrap_or(0);
                                        }
                                    }
                                }
                                if let Some(he) = header_end
                                    && buf.len() >= he + content_len
                                {
                                    break;
                                }
                            }
                            let Some(he) = header_end else { return };
                            let first_line = String::from_utf8_lossy(&buf[..he])
                                .lines()
                                .next()
                                .unwrap_or("")
                                .to_owned();
                            let path = first_line
                                .split_whitespace()
                                .nth(1)
                                .unwrap_or("/")
                                .to_owned();
                            let body: Value = serde_json::from_slice(&buf[he..he + content_len])
                                .unwrap_or(json!({}));
                            cap.lock().unwrap().push((path.clone(), body.clone()));
                            let sse = h(&path, &body);
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                                sse.len(),
                                sse
                            );
                            let _ = sock.write_all(resp.as_bytes()).await;
                        });
                    }
                }
            }
        });

        Self {
            base_url: format!("http://127.0.0.1:{}", addr.port()),
            captured,
            shutdown: tx,
        }
    }

    fn stop(self) {
        let _ = self.shutdown.send(());
    }
}

struct Signal {
    fired: AtomicBool,
    notify: Notify,
}

impl Signal {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            fired: AtomicBool::new(false),
            notify: Notify::new(),
        })
    }

    fn fire(&self) {
        self.fired.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    async fn wait(&self) {
        loop {
            let fut = self.notify.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if self.fired.load(Ordering::SeqCst) {
                return;
            }
            fut.await;
        }
    }
}

fn append_raw_journal_line(jpath: &std::path::Path, changes: Vec<Value>) {
    let raw = fs::read_to_string(jpath).unwrap();
    let last_seq = raw
        .lines()
        .filter(|l| !l.trim().is_empty())
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter_map(|v| v["seq"].as_u64())
        .max()
        .unwrap_or(0);
    let line = json!({
        "version": 1,
        "seq": last_seq + 1,
        "changes": changes,
    });
    let mut updated = raw;
    if !updated.ends_with('\n') {
        updated.push('\n');
    }
    updated.push_str(&line.to_string());
    updated.push('\n');
    fs::write(jpath, updated).unwrap();
}

// ============================================================================
// PILLAR 1A: Schema v7 Rejection, 12-Kind Event Table, Sideband Whitelist,
// `idle => stagedEvents = []`, MessageSummary, Recall & ArtifactSource
// ============================================================================

#[tokio::test]
async fn v0190_pillar1_schema_v7_rejection_record_event_whitelist_staged_invariant_and_reads() {
    assert_eq!(SESSION_SCHEMA_VERSION, 7);
    assert_eq!(RUNTIME_EVENT_KINDS.len(), 12);
    assert_eq!(PERSISTENT_RUNTIME_EVENT_KINDS.len(), 9);
    assert_eq!(TRANSIENT_RUNTIME_EVENT_KINDS.len(), 3);

    let dir = tempfile::tempdir().unwrap();
    let hold_entered = Signal::new();
    let hold_release = Signal::new();
    let he_c = Arc::clone(&hold_entered);
    let hr_c = Arc::clone(&hold_release);
    let hold_tool = define_tool(ToolOptions::new(
        "hold_op",
        "Hold active turn",
        json!({"type": "object"}),
        Arc::new(move |_, mut ctx| {
            let e = Arc::clone(&he_c);
            let r = Arc::clone(&hr_c);
            Box::pin(async move {
                e.fire();
                tokio::select! {
                    _ = r.wait() => Ok(json!({"ok": true})),
                    _ = ctx.cancel.changed() => Err(Error::new("cancelled", 499)),
                }
            })
        }),
    ))
    .unwrap();

    // Large PNG (> 8 KiB) returned by slow tool so `tool_scheduling_results` persists an image part!
    let mut png_bytes = vec![
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, // PNG sig
        0x00, 0x00, 0x00, 0x0D, b'I', b'H', b'D', b'R', // IHDR
        0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00,
        0x90, 0x77, 0x53, 0xDE,
    ];
    png_bytes.resize(9_000, 0x42);
    let png_b64 = solaris_agent::util::base64::encode(&png_bytes);
    let png_b64_c = png_b64.clone();
    let img_gate = Signal::new();
    let ig_c = Arc::clone(&img_gate);
    let mut img_tool_opts = ToolOptions::new(
        "late_img",
        "Slow tool returning image",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let g = Arc::clone(&ig_c);
            Box::pin(async move {
                g.wait().await;
                Ok(json!({"captured": true}))
            })
        }),
    );
    img_tool_opts.to_model_parts = Some(Arc::new(move |_| {
        vec![
            solaris_agent::ContentPart::text("late-image-ready"),
            solaris_agent::ContentPart::image("image/png", png_b64_c.clone()),
        ]
    }));
    let img_tool = define_tool(img_tool_opts).unwrap();
    let fast_tool = define_tool(ToolOptions::new(
        "fast_op",
        "Fast op",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"fast": 1})) })),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "Pillar 1 main", "prov/fast");
    p.tools = vec!["hold_op".into(), "late_img".into(), "fast_op".into()];
    p.tool_scheduling = Some(solaris_agent::ToolSchedulingOptions {
        max_concurrent_tools: Some(4),
        serial_tools: vec![],
    });
    p.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        ..Default::default()
    });

    let ig_proto = Arc::clone(&img_gate);
    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let all = serde_json::to_string(msgs).unwrap();
        let last_txt = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
        if last_txt.contains("sideband-ask") {
            return Ok(text_reply("sideband-ok"));
        }
        if last_txt.contains("Compact the following") || all.contains("\"summary\"") && all.contains("compaction") {
            return Ok(text_reply(r#"{"summary":"Compacted history summary","actions":[]}"#));
        }
        if all.contains("TRIGGER_HOLD") && !all.contains("\"name\":\"hold_op\"") {
            return Ok(tool_reply(vec![json!({"id": "h1", "name": "hold_op", "arguments": "{}"})]));
        }
        if all.contains("TRIGGER_LATE_IMG") && !all.contains("\"name\":\"late_img\"") {
            return Ok(tool_reply(vec![
                json!({"id": "f1", "name": "fast_op", "arguments": "{}"}),
                json!({"id": "img1", "name": "late_img", "arguments": "{}"}),
            ]));
        }
        if all.contains("TRIGGER_LATE_IMG") && !all.contains("late-image-ready") {
            ig_proto.fire();
            return Ok(text_reply("waiting-for-late-img"));
        }
        Ok(text_reply("done"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![hold_tool, img_tool, fast_tool];
    s_opts.protocol = Some(proto);
    let srv = create_agent_server(s_opts).unwrap();

    // 1. Schema v6 and v8 volumes rejected BEFORE conversation parsing + `list_session_summaries` -> UnsupportedSchema!
    for (sid, bad_ver) in [("vol-v6", 6u64), ("vol-v8", 8u64)] {
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some(sid.into());
        let s = srv.create_session(cs).await.unwrap();
        s.close().await;
        let sdir = dir.path().join("sessions").join(sid);
        let _ = fs::remove_dir_all(sdir.join("index"));
        let jpath = sdir.join("journal.jsonl");
        let raw = fs::read_to_string(&jpath).unwrap();
        let rewritten: Vec<String> = raw
            .lines()
            .map(|l| {
                let mut v: Value = serde_json::from_str(l).unwrap();
                for ch in v["changes"].as_array_mut().unwrap() {
                    if ch["id"] == "session:meta" {
                        ch["value"]["schemaVersion"] = json!(bad_ver);
                    }
                }
                v.to_string()
            })
            .collect();
        fs::write(&jpath, format!("{}\n", rewritten.join("\n"))).unwrap();

        for err in [
            srv.open_session(sid).await.unwrap_err(),
            srv.inspect_session(sid).await.unwrap_err(),
            srv.fork_session(sid, ForkSessionOptions::default())
                .await
                .unwrap_err(),
            srv.delete_session(sid).await.unwrap_err(),
        ] {
            assert_eq!(err.code, "session-schema-unsupported");
            assert_eq!(err.status, 409);
            assert_eq!(err.details, Some(json!({"found": bad_ver, "supported": 7})));
        }
    }

    let summaries = srv.list_session_summaries().await.unwrap();
    for sid in ["vol-v6", "vol-v8"] {
        let item = summaries.iter().find(|s| s.session_id == sid).unwrap();
        assert_eq!(item.status, SessionSummaryStatus::UnsupportedSchema);
        assert_eq!(item.error_code.as_deref(), Some("session-schema-unsupported"));
    }

    // 2. Sideband `record_event` 9-kind whitelist + direct idle materialization + active staging -> idle flush!
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let main = sess.conversation("main").unwrap();

    // 2a. Transient-only & unknown event names MUST fail with `400 invalid-input`!
    for bad_ev in [
        "compacted_context_anchor",
        "task_board_notice",
        "tool_changes_notice",
        "unknown_custom_event",
    ] {
        let bad_ev_owned = bad_ev.to_owned();
        let mut sb = SidebandOptions::new("sideband-ask");
        sb.on_complete = Some(Arc::new(move |_, commit| {
            let ev_name = bad_ev_owned.clone();
            Box::pin(async move {
                let err = commit
                    .record_event(RuntimeEventSpec::new(ev_name, "should reject"))
                    .unwrap_err();
                assert_eq!(err.code, "invalid-input");
                assert_eq!(err.status, 400);
                Ok(())
            })
        }));
        main.sideband(sb).await.unwrap();
    }

    // 2b. Valid durable event on IDLE conversation -> directly materialized into durable history (`stagedEvents == []`)!
    let mut sb_idle = SidebandOptions::new("sideband-ask");
    sb_idle.on_complete = Some(Arc::new(|_, commit| {
        Box::pin(async move {
            commit.record_event(
                RuntimeEventSpec::new("conversation_consulted", r#"{"answer":"idle-direct"}"#)
                    .with_meta(json!({"source": "idle-test"})),
            )?;
            Ok(())
        })
    }));
    main.sideband(sb_idle).await.unwrap();
    let rec_idle = main.record().unwrap();
    assert_eq!(rec_idle["lifecycle"], json!("idle"));
    assert_eq!(rec_idle["stagedEvents"], json!([]));
    let msgs_after_idle = main.messages().unwrap();
    let direct_ev = msgs_after_idle
        .iter()
        .find(|m| m["role"] == "event" && m["event"] == "conversation_consulted")
        .expect("idle record_event MUST materialize immediately");
    assert_eq!(direct_ev["content"], json!(r#"{"answer":"idle-direct"}"#));
    assert_eq!(direct_ev["meta"], json!({"source": "idle-test"}));
    for forbidden in ["synthetic", "toolCalls", "callId", "callRef", "name", "isError"] {
        assert!(
            direct_ev.get(forbidden).is_none(),
            "role: event must NEVER contain {forbidden}"
        );
    }

    // 2c. Durable event on ACTIVE conversation -> stages in `stagedEvents`, then cancel -> idle materializes & clears `stagedEvents`!
    main.submit("TRIGGER_HOLD", None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), hold_entered.wait())
        .await
        .unwrap();

    let mut sb_active = SidebandOptions::new("sideband-ask");
    sb_active.on_complete = Some(Arc::new(|_, commit| {
        Box::pin(async move {
            commit.record_event(RuntimeEventSpec::new(
                "conversation_consulted",
                r#"{"answer":"active-staged-then-cancel"}"#,
            ))?;
            Ok(())
        })
    }));
    main.sideband(sb_active).await.unwrap();
    assert_eq!(
        main.record().unwrap()["stagedEvents"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // Cancel returns persistent conversation to `idle` -> MUST atomically materialize `stagedEvents` and clear `stagedEvents = []`!
    main.cancel(false, None).await.unwrap();
    let rec_after_cancel = main.record().unwrap();
    assert_eq!(rec_after_cancel["lifecycle"], json!("idle"));
    assert_eq!(rec_after_cancel["stagedEvents"], json!([]));
    assert!(main.messages().unwrap().iter().any(|m| {
        m["role"] == "event"
            && m["event"] == "conversation_consulted"
            && m["content"]
                .as_str()
                .unwrap_or("")
                .contains("active-staged-then-cancel")
    }));

    // 3. `MessageSummary` (`roles: ["event"]`, `event` field, NO `synthetic`) + `artifact_source` (`message_image.role == "event"`)!
    main.submit("TRIGGER_LATE_IMG", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let sum_page = main
        .message_summaries(MessageSummariesOptions {
            roles: Some(vec!["event".into()]),
            ..Default::default()
        })
        .unwrap();
    assert!(sum_page.items.len() >= 3);
    for item in &sum_page.items {
        assert_eq!(item.role, "event");
        assert!(item.event.is_some());
        assert!(item.created_at.is_some());
        let serialized = item.to_json();
        assert!(serialized.get("synthetic").is_none());
        assert!(serialized.get("event").is_some());
    }

    // Locate the persisted image artifactRef on `tool_scheduling_results` (`role: "event"`) and verify `artifact_source`!
    let sched_ev = main
        .messages()
        .unwrap()
        .into_iter()
        .find(|m| m["role"] == "event" && m["event"] == "tool_scheduling_results")
        .expect("late scheduling event must be persisted as role: event");
    let img_ref = sched_ev["parts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["type"] == "image")
        .and_then(|p| p["artifactRef"].as_str())
        .expect("large image (> 8 KiB) must be externalized to artifactRef")
        .to_owned();
    let src = sess.artifact_source(&img_ref, None).unwrap().unwrap();
    // Note: Tier (c) `tool_image` has higher priority than Tier (d2) `message_image` when call also holds receiptParts;
    // verify `artifact_source` resolves cleanly with zero disk I/O!
    assert_eq!(src.sha256, img_ref);

    // Also persist a direct `role: "event"` message with an externalized image (no owning call) -> Tier (d2) `message_image` MUST report `role == "event"`!
    let direct_img_sha = {
        use sha2::{Digest, Sha256};
        let mut b = vec![
            0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A,
            0x00, 0x00, 0x00, 0x0D, b'I', b'H', b'D', b'R',
            0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00,
            0x90, 0x77, 0x53, 0xDE,
        ];
        b.resize(9_100, 0x77);
        let h = format!("{:x}", Sha256::digest(&b));
        let art_dir = dir
            .path()
            .join("sessions")
            .join(sess.session_id())
            .join("artifacts");
        fs::create_dir_all(&art_dir).unwrap();
        fs::write(art_dir.join(format!("{h}.bin")), &b).unwrap();
        h
    };
    let sid = sess.session_id().to_owned();
    sess.close().await;
    let jpath = dir.path().join("sessions").join(&sid).join("journal.jsonl");
    let next_idx = {
        let s_tmp = srv.open_session(&sid).await.unwrap();
        let n = s_tmp.messages(Some("main")).unwrap().len() as u64;
        s_tmp.close().await;
        n
    };
    let _ = fs::remove_dir_all(dir.path().join("sessions").join(&sid).join("index"));
    append_raw_journal_line(
        &jpath,
        vec![json!({
            "id": format!("conv:main:msg:{next_idx}"),
            "value": {
                "index": next_idx,
                "role": "event",
                "event": "tool_scheduling_results",
                "content": "event-only-image",
                "parts": [
                    {"type": "text", "text": "event-only-image"},
                    {"type": "image", "mediaType": "image/png", "artifactRef": direct_img_sha, "bytes": 9100}
                ],
                "createdAt": "2026-12-04T00:00:00.000Z"
            }
        })],
    );
    let insp = srv.inspect_session(&sid).await.unwrap();
    let ev_src = insp.artifact_source(&direct_img_sha, None).unwrap().unwrap();
    assert_eq!(ev_src.kind.as_str(), "message_image");
    assert_eq!(ev_src.role.as_deref(), Some("event"));
    insp.close();

    srv.close().await;
}

// ============================================================================
// PILLAR 1B: Live HTTP Wire Projection Across All 3 Built-In Protocols
// (`meta` hidden, `compacted_context_anchor` verbatim, Anthropic `last_pure_user_idx`)
// ============================================================================

#[tokio::test]
async fn v0190_pillar1_live_http_three_protocols_meta_isolation_and_anthropic_thinking_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let step = Arc::new(AtomicUsize::new(0));
    let step_c = Arc::clone(&step);

    let wire_srv = MockWireServer::start(move |path, _body| {
        let n = step_c.fetch_add(1, Ordering::SeqCst);
        if path.contains("/messages") {
            // Anthropic Messages SSE
            if n == 0 {
                // Step 0: tool_use with thinking block from `anth/opus`
                concat!(
                    "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":50,\"output_tokens\":0}}}\n\n",
                    "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n",
                    "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"plan\"}}\n\n",
                    "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"sig_opus\"}}\n\n",
                    "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                    "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"tu_1\",\"name\":\"hold_switch\",\"input\":{}}}\n\n",
                    "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
                    "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":10}}\n\n",
                    "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
                ).to_owned()
            } else {
                concat!(
                    "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":60,\"output_tokens\":0}}}\n\n",
                    "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                    "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"anth-done\"}}\n\n",
                    "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                    "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":8}}\n\n",
                    "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
                ).to_owned()
            }
        } else if path.contains("/responses") {
            concat!(
                "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"oai-done\"}\n\n",
                "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"oai-done\"}]}],\"usage\":{\"input_tokens\":20,\"output_tokens\":5}}}\n\n"
            ).to_owned()
        } else {
            // Chat Completions SSE
            concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"cc-done\"},\"finish_reason\":\"stop\"}]}\n\n",
                "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":15,\"completion_tokens\":4}}\n\n",
                "data: [DONE]\n\n"
            ).to_owned()
        }
    })
    .await;

    let entered = Signal::new();
    let release = Signal::new();
    let ent_c = Arc::clone(&entered);
    let rel_c = Arc::clone(&release);
    let hold_switch = define_tool(ToolOptions::new(
        "hold_switch",
        "Hold for mid-turn model switch",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let e = Arc::clone(&ent_c);
            let r = Arc::clone(&rel_c);
            Box::pin(async move {
                e.fire();
                r.wait().await;
                Ok(json!({"switched": true}))
            })
        }),
    ))
    .unwrap();

    let prov_anth = json!({
        "id": "anth",
        "type": "anthropic-messages",
        "baseUrl": wire_srv.base_url,
        "auth": {"scheme": "x-api-key", "credentialRef": "k"},
        "models": [
            {"id": "opus", "contextTokens": 200_000, "maxOutputTokens": 16_000, "reasoningEfforts": ["low", "high"]},
            {"id": "sonnet", "contextTokens": 200_000, "maxOutputTokens": 16_000, "reasoningEfforts": ["low", "high"]},
        ]
    });
    let prov_oai = json!({
        "id": "oai",
        "type": "openai-responses",
        "baseUrl": wire_srv.base_url,
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "gpt5", "contextTokens": 128_000, "maxOutputTokens": 8_000}]
    });
    let prov_cc = json!({
        "id": "cc",
        "type": "chat-completions",
        "baseUrl": wire_srv.base_url,
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "chat1", "contextTokens": 64_000, "maxOutputTokens": 4_000}]
    });

    let mut p = ProfileOptions::new("main", "Wire test", "anth/opus");
    p.tools = vec!["hold_switch".into()];
    p.models.allowed = Some(vec![
        "anth/opus".into(),
        "anth/sonnet".into(),
        "oai/gpt5".into(),
        "cc/chat1".into(),
    ]);
    p.models.default_effort = Some("high".into());

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![prov_anth, prov_oai, prov_cc],
    );
    s_opts.registered_tools = vec![hold_switch];
    s_opts.protocol = Some(Arc::new(DefaultProtocol::new()));
    s_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("tok".into()) })));
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // 1. Mid-turn `anth/opus -> anth/sonnet` after real `tool_use` injects `role: "event"` `route_handoff`.
    //    `route_handoff` merges into the `tool_result` user message -> MUST NOT refresh `last_pure_user_idx` ->
    //    Anthropic `thinking` MUST be omitted on step 2 (preventing HTTP 400)!
    sess.submit("trigger route switch", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered.wait())
        .await
        .unwrap();
    sess.conversations()
        .configure(
            "main",
            ConversationConfigurePatch::new().with_model("anth/sonnet"),
        )
        .await
        .unwrap();
    release.fire();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // 2. Post an external event (standalone `role: "event"` `conversation_inbox_delivery` after plain assistant)
    //    and wake `anth/sonnet` -> standalone event refreshes `last_pure_user_idx` -> `thinking` IS enabled!
    sess.post_to_inbox(solaris_agent::PostToInboxOptions::new(
        "ci",
        "build-green-secret-check",
    ))
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // 3. Also send a turn on `oai/gpt5` (Responses) and `cc/chat1` (Chat Completions) to verify `meta` exclusion!
    sess.directive(
        "followUp",
        vec![
            DirectiveBehavior::Model("oai/gpt5".into()).to_json(),
            DirectiveBehavior::Message("check responses".into()).to_json(),
        ],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    sess.directive(
        "followUp",
        vec![
            DirectiveBehavior::Model("cc/chat1".into()).to_json(),
            DirectiveBehavior::Message("check chat".into()).to_json(),
        ],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let cap = wire_srv.captured.lock().unwrap().clone();
    assert_eq!(cap.len(), 5);
    // Req 1 (`anth/sonnet` post-tool `route_handoff`): `thinking` omitted, `route_handoff` wrapped, `meta` hidden!
    let (_, ref req_handoff) = cap[1];
    assert!(
        req_handoff.get("thinking").is_none(),
        "post-tool route_handoff merged into tool_result message MUST NOT falsely enable Anthropic thinking"
    );
    let handoff_str = req_handoff["messages"].to_string();
    assert!(handoff_str.contains("<runtime_event name=\\\"route_handoff\\\">"));
    assert!(!handoff_str.contains("fromModel"));

    // Req 2 (`anth/sonnet` standalone `conversation_inbox_delivery`): `thinking` ENABLED!
    let (_, ref req_standalone) = cap[2];
    assert_eq!(req_standalone["thinking"]["type"], json!("enabled"));
    assert!(
        req_standalone["messages"]
            .to_string()
            .contains("<runtime_event name=\\\"conversation_inbox_delivery\\\">")
    );

    // Req 3 (`oai/gpt5`) & Req 4 (`cc/chat1`): runtime events projected cleanly, ZERO `meta` (`fromModel`) on wire!
    assert!(!cap[3].1["input"].to_string().contains("fromModel"));
    assert!(
        cap[3].1["input"]
            .to_string()
            .contains("<runtime_event name=\\\"route_handoff\\\">")
    );
    assert!(!cap[4].1["messages"].to_string().contains("fromModel"));
    assert!(
        cap[4].1["messages"]
            .to_string()
            .contains("<runtime_event name=\\\"conversation_inbox_delivery\\\">")
    );

    sess.close().await;
    srv.close().await;
    wire_srv.stop();
}

// ============================================================================
// PILLAR 2A: Golden Interleaved Delegation, `conversation_delegate` (`1 = 1 Turn`),
// FIFO Queuing + Artifact Handoff, Tool Order, and QNX Late-Reply Isolation
// ============================================================================

#[tokio::test]
async fn v0190_pillar2_golden_interleaved_delegate_fifo_artifacts_and_qnx_isolation() {
    let dir = tempfile::tempdir().unwrap();

    let host_turn_entered = Signal::new();
    let host_turn_release = Signal::new();
    let hte_c = Arc::clone(&host_turn_entered);
    let htr_c = Arc::clone(&host_turn_release);
    let hold_c_tool = define_tool(ToolOptions::new(
        "hold_c",
        "Hold C host turn",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let e = Arc::clone(&hte_c);
            let r = Arc::clone(&htr_c);
            Box::pin(async move {
                e.fire();
                r.wait().await;
                Ok(json!({"c_host_done": true}))
            })
        }),
    ))
    .unwrap();

    let big_art_tool = define_tool(ToolOptions::new(
        "produce_blob",
        "Produce large artifact",
        json!({"type": "object"}),
        Arc::new(|_, _| {
            Box::pin(async { Ok(json!(format!("ART_PAYLOAD_{}", "Z".repeat(20_000)))) })
        }),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Coordinator", "prov/fast");
    p_main.tools = vec!["produce_blob".into(), "hold_c".into()];
    p_main.context = Some(ContextOptions::new().with_max_tool_output_bytes(4_096));
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into(), "expert".into()],
        max_depth: 2,
        max_open_children: 8,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        allow_configure: Some(true),
        ..Default::default()
    });

    let mut p_worker = ProfileOptions::new("worker", "Worker C", "prov/fast");
    p_worker.tools = vec!["hold_c".into()];
    p_worker.delegation = Some(DelegationOptions {
        allowed_profiles: vec![],
        max_depth: 0,
        max_open_children: 0,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    // Expert has ZERO domain tools -> verifies `read_artifact` auto-mounts via `delegation:*`!
    let mut p_expert = ProfileOptions::new("expert", "Expert E", "prov/fast");
    p_expert.delegation = Some(DelegationOptions {
        allowed_profiles: vec![],
        max_depth: 0,
        max_open_children: 0,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let saw_segment2_order = Arc::new(AtomicBool::new(false));
    let seg2_c = Arc::clone(&saw_segment2_order);
    let c_obs_parent_ok = Arc::new(AtomicBool::new(false));
    let c_obs_c = Arc::clone(&c_obs_parent_ok);
    let expert_read_ok = Arc::new(AtomicBool::new(false));
    let exp_read_c = Arc::clone(&expert_read_ok);
    let p_step = Arc::new(AtomicUsize::new(0));
    let p_step_c = Arc::clone(&p_step);
    let c_turn1_done = Signal::new();
    let c_t1_c = Arc::clone(&c_turn1_done);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or("");
        let tools: Vec<&str> = req["payload"]["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|t| t["name"].as_str())
            .collect();
        let non_sys = serde_json::to_string(&msgs[1..]).unwrap();

        if sys.contains("Coordinator") {
            let expected_seg2 = [
                "conversation_spawn",
                "conversation_configure",
                "conversation_cancel",
                "conversation_terminate",
                "conversation_observe",
                "conversation_ask",
                "conversation_delegate",
                "conversation_send",
            ];
            let actual_seg2: Vec<&str> = tools
                .iter()
                .copied()
                .filter(|t| expected_seg2.contains(t))
                .collect();
            if actual_seg2 == expected_seg2 {
                seg2_c.store(true, Ordering::SeqCst);
            }

            if non_sys.contains("DELEGATE_WITH_ARTIFACT") {
                if !non_sys.contains("produce_blob") {
                    return Ok(tool_reply(vec![json!({"id": "pb1", "name": "produce_blob", "arguments": "{}"})]));
                }
                if !non_sys.contains("conversation_delegate") {
                    // Extract p1 ref from tool receipt JSON
                    let receipt_msg = msgs.iter().rfind(|m| m["role"] == "tool").unwrap();
                    let parsed: Value =
                        serde_json::from_str(receipt_msg["content"].as_str().unwrap()).unwrap();
                    let p1 = parsed["artifactRef"].as_str().unwrap().to_owned();
                    return Ok(tool_reply(vec![
                        json!({"id": "del_self", "name": "conversation_delegate", "arguments": r#"{"targetId":"main","prompt":"self"}"#}),
                        json!({"id": "del_e1", "name": "conversation_delegate", "arguments": json!({"targetId": "exp_e", "prompt": "Task 1 with artifact", "artifactRefs": [p1]}).to_string()}),
                        json!({"id": "del_e2", "name": "conversation_delegate", "arguments": r#"{"targetId":"exp_e","prompt":"Task 2 queued behind first"}"#}),
                    ]));
                }
                if !non_sys.contains("delegation_settled") {
                    return Ok(text_reply("waiting-expert-both"));
                }
                return Ok(text_reply("both-expert-delegations-integrated"));
            }
            if non_sys.contains("GOLDEN_P2") {
                return Ok(text_reply("p2-unblocked-immediately"));
            }
            if non_sys.contains("GOLDEN_P1") {
                if !non_sys.contains("delegation_settled") {
                    if p_step_c.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Ok(tool_reply(vec![
                            // Invalid spawn params rejected cleanly + valid idle spawn + valid prompt spawn
                            json!({"id": "sp_bad_init", "name": "conversation_spawn", "arguments": r#"{"profileId":"worker","initialMessage":"nope"}"#}),
                            json!({"id": "sp_idle", "name": "conversation_spawn", "arguments": r#"{"profileId":"worker","conversationId":"c_idle"}"#}),
                            json!({"id": "sp_golden", "name": "conversation_spawn", "arguments": r#"{"profileId":"worker","conversationId":"c_gold","prompt":"compute R"}"#}),
                        ]));
                    }
                    return Ok(text_reply("p1-premature-candidate"));
                }
                return Ok(text_reply("p1-integrated-R"));
            }
        }

        if sys.contains("Worker C") {
            if non_sys.contains("compute R") && !non_sys.contains("T_HOST") {
                c_t1_c.fire();
                return Ok(text_reply("RESULT_R"));
            }
            if non_sys.contains("T_HOST") {
                if !non_sys.contains("hold_c") {
                    return Ok(tool_reply(vec![json!({"id": "hc1", "name": "hold_c", "arguments": "{}"})]));
                }
                if !non_sys.contains("conversation_observe") {
                    return Ok(tool_reply(vec![json!({
                        "id": "c_obs_p",
                        "name": "conversation_observe",
                        "arguments": r#"{"conversationIds":["main"],"wait":true,"timeoutMs":1500}"#
                    })]));
                }
                // Verify observe did NOT return deadlock-detected!
                if let Some(last_t) = msgs.iter().rfind(|m| m["role"] == "tool")
                    && !last_t["content"].as_str().unwrap_or("").contains("deadlock-detected")
                {
                    c_obs_c.store(true, Ordering::SeqCst);
                }
                return Ok(text_reply("T_HOST_DONE"));
            }
        }

        if sys.contains("Expert E") {
            let last_ev = msgs
                .iter()
                .rfind(|m| m["role"] == "event" && m["event"] == "delegation_assigned");
            if let Some(ev) = last_ev {
                let payload: Value =
                    serde_json::from_str(ev["content"].as_str().unwrap_or("{}")).unwrap();
                let prompt = payload["prompt"].as_str().unwrap_or("");
                if prompt.contains("Task 1") {
                    assert!(
                        tools.contains(&"read_artifact"),
                        "delegation with artifactRefs MUST mount read_artifact on zero-tool expert"
                    );
                    if !non_sys.contains("ART_PAYLOAD_") {
                        let aref = payload["artifactRefs"][0].as_str().unwrap();
                        return Ok(tool_reply(vec![json!({
                            "id": "ra1",
                            "name": "read_artifact",
                            "arguments": json!({"artifactRef": aref, "offset": 0, "limit": 64}).to_string()
                        })]));
                    }
                    exp_read_c.store(true, Ordering::SeqCst);
                    return Ok(text_reply("EXPERT_TASK1_OK"));
                }
                if prompt.contains("Task 2") {
                    return Ok(text_reply("EXPERT_TASK2_OK"));
                }
            }
        }

        Ok(text_reply("ok"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main).unwrap(),
            define_profile(p_worker).unwrap(),
            define_profile(p_expert).unwrap(),
        ],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![hold_c_tool, big_art_tool];
    s_opts.protocol = Some(proto);
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // 1. Golden interleaved scenario: P1 spawns c_gold -> c_gold finishes R -> host immediately starts T_HOST on c_gold!
    sess.submit("GOLDEN_P1", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), c_turn1_done.wait())
        .await
        .unwrap();
    // Immediately submit T_HOST on c_gold (either queues right behind R or starts right after R finishes)!
    sess.submit("T_HOST", Some("c_gold"), None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), host_turn_entered.wait())
        .await
        .unwrap();

    // Wait for P1 to complete WHILE c_gold is STILL blocked in hold_c (T_HOST)!
    for _ in 0..200 {
        if sess.conversation("main").unwrap().record().unwrap()["lifecycle"] == "idle" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["lifecycle"],
        json!("idle"),
        "P Turn 1 MUST settle cleanly with R even while c_gold is actively running T_HOST"
    );
    assert_eq!(
        sess.turns(Some("main")).unwrap()[0]["output"],
        json!("p1-integrated-R")
    );
    assert!(saw_segment2_order.load(Ordering::SeqCst));

    // Verify `sp_bad_init` failed with `invalid-arguments`, `sp_idle` omitted `turnId` & `delegationRef`,
    // and `sp_golden` returned BOTH `turnId` and `delegationRef`!
    let main_facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    let f_bad = main_facts.iter().find(|f| f["callId"] == "sp_bad_init").unwrap();
    assert_eq!(f_bad["status"], json!("failed"));
    assert_eq!(f_bad["error"]["code"], json!("invalid-arguments"));
    let f_idle = main_facts.iter().find(|f| f["callId"] == "sp_idle").unwrap();
    let v_idle = sess.tool_value(f_idle["callRef"].as_str().unwrap()).unwrap().unwrap();
    assert!(v_idle.get("turnId").is_none());
    assert!(v_idle.get("delegationRef").is_none());
    let f_gold = main_facts.iter().find(|f| f["callId"] == "sp_golden").unwrap();
    let v_gold = sess.tool_value(f_gold["callRef"].as_str().unwrap()).unwrap().unwrap();
    assert!(v_gold["turnId"].is_string());
    assert_eq!(v_gold["delegationRef"], f_gold["callRef"]);

    // Submit P Turn 2 while c_gold is STILL running T_HOST -> MUST finish immediately without blocking!
    sess.submit("GOLDEN_P2", None, None).await.unwrap();
    for _ in 0..200 {
        if sess.turns(Some("main")).unwrap().len() == 2
            && sess.turns(Some("main")).unwrap()[1]["status"] == "completed"
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(
        sess.turns(Some("main")).unwrap()[1]["output"],
        json!("p2-unblocked-immediately")
    );

    // Release T_HOST on c_gold -> c_gold calls `conversation_observe(main, wait=true)` with ZERO false deadlock!
    host_turn_release.fire();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(
        c_obs_parent_ok.load(Ordering::SeqCst),
        "c_gold observing idle parent with no active delegation MUST NOT hit false deadlock"
    );

    // 2. `conversation_delegate` with artifact handoff + FIFO queued 2nd delegation (`1 delegation = 1 dedicated Turn`)!
    let mut e_opts = CreateConversationOptions::new("expert");
    e_opts.parent_id = Some("main".into());
    e_opts.conversation_id = Some("exp_e".into());
    sess.conversations().create(e_opts).await.unwrap();

    sess.submit("DELEGATE_WITH_ARTIFACT", None, None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(expert_read_ok.load(Ordering::SeqCst));
    let e_turns = sess.turns(Some("exp_e")).unwrap();
    assert_eq!(
        e_turns.len(),
        2,
        "2 delegations to busy expert MUST execute as 2 strictly separate dedicated Turns"
    );
    assert_eq!(e_turns[0]["output"], json!("EXPERT_TASK1_OK"));
    assert_eq!(
        e_turns[1]["output"],
        json!("EXPERT_TASK2_OK"),
        "e_turns={e_turns:?} e_msgs={:?}",
        sess.messages(Some("exp_e")).unwrap()
    );
    // Verify self-target rejected with `400 self-target-forbidden`!
    let self_fact = sess
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["callId"] == "del_self")
        .unwrap();
    assert_eq!(self_fact["status"], json!("failed"));
    assert_eq!(self_fact["error"]["code"], json!("self-target-forbidden"));
    // Verify parent received BOTH `delegation_settled` events!
    let settled_count = sess
        .messages(Some("main"))
        .unwrap()
        .iter()
        .filter(|m| {
            m["role"] == "event"
                && m["event"] == "delegation_settled"
                && m["content"].as_str().unwrap_or("").contains("exp_e")
        })
        .count();
    assert_eq!(settled_count, 2);

    sess.close().await;
    srv.close().await;

    // 3. QNX Late-Reply Isolation: P Turn 1 times out (408) -> late child finishes -> P stays idle & P Turn 2 sees ZERO leak!
    let qnx_dir = tempfile::tempdir().unwrap();
    let late_entered = Signal::new();
    let late_release = Signal::new();
    let le_c = Arc::clone(&late_entered);
    let lr_c = Arc::clone(&late_release);
    let late_tool = define_tool(ToolOptions::new(
        "late_work",
        "Late child work",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let e = Arc::clone(&le_c);
            let r = Arc::clone(&lr_c);
            Box::pin(async move {
                e.fire();
                r.wait().await;
                Ok(json!({"late": true}))
            })
        }),
    ))
    .unwrap();

    let mut q_main = ProfileOptions::new("qmain", "QNX parent", "prov/fast");
    q_main.tools = vec!["late_work".into()];
    q_main.limits.turn_duration_ms = Some(150);
    q_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["qchild".into()],
        max_depth: 1,
        max_open_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut q_child = ProfileOptions::new("qchild", "QNX child", "prov/fast");
    q_child.tools = vec!["late_work".into()];

    let p2_saw_stale = Arc::new(AtomicBool::new(false));
    let p2s_c = Arc::clone(&p2_saw_stale);
    let q_proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or("");
        let non_sys = serde_json::to_string(&msgs[1..]).unwrap();
        if sys.contains("QNX parent") {
            if non_sys.contains("QNX_T2") {
                if non_sys.contains("delegation_settled") {
                    p2s_c.store(true, Ordering::SeqCst);
                }
                return Ok(text_reply("qnx-t2-clean"));
            }
            if !non_sys.contains("conversation_spawn") {
                return Ok(tool_reply(vec![json!({
                    "id": "q_sp",
                    "name": "conversation_spawn",
                    "arguments": r#"{"profileId":"qchild","conversationId":"c_late","prompt":"slow"}"#
                })]));
            }
            return Ok(text_reply("wait-in-gate-until-408"));
        }
        if !non_sys.contains("late_work") {
            return Ok(tool_reply(vec![json!({"id": "lw1", "name": "late_work", "arguments": "{}"})]));
        }
        Ok(text_reply("LATE_CHILD_RESULT"))
    });

    let mut q_opts = AgentServerOptions::new(
        qnx_dir.path(),
        vec![
            define_profile(q_main).unwrap(),
            define_profile(q_child).unwrap(),
        ],
        vec![default_provider()],
    );
    q_opts.registered_tools = vec![late_tool];
    q_opts.protocol = Some(q_proto);
    let q_srv = create_agent_server(q_opts).unwrap();
    let q_sess = q_srv
        .create_session(CreateSessionOptions::new("qmain"))
        .await
        .unwrap();

    q_sess.submit("QNX_T1", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), late_entered.wait())
        .await
        .unwrap();
    // Wait until qmain Turn 1 fails with `turn-duration-exceeded`!
    for _ in 0..200 {
        let turns = q_sess.turns(Some("main")).unwrap();
        if !turns.is_empty() && turns[0]["status"] == "failed" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(q_sess.turns(Some("main")).unwrap()[0]["code"], json!("turn-duration-exceeded"));
    assert_eq!(q_sess.conversation("main").unwrap().record().unwrap()["lifecycle"], json!("idle"));

    // Now release `c_late` -> completes AFTER parent Turn 1 died!
    late_release.fire();
    q_sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(q_sess.turns(Some("main")).unwrap().len(), 1, "late child MUST NOT wake idle parent");

    // Rewind MUST NOT be blocked by the settled-but-undelivered QNX delegation!
    let pts = q_sess.safe_points(None).unwrap();
    assert!(!pts.is_empty());

    // Start P Turn 2 -> MUST NOT see leaked `delegation_settled` from Turn 1!
    q_sess.submit("QNX_T2", None, None).await.unwrap();
    q_sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(!p2_saw_stale.load(Ordering::SeqCst));
    assert_eq!(q_sess.turns(Some("main")).unwrap()[1]["output"], json!("qnx-t2-clean"));

    q_sess.close().await;
    q_srv.close().await;
}

// ============================================================================
// PILLAR 2B: `WUNTRACED` Pause, `SIGTTIN` Transitive HITL Freeze, OTP `DOWN`,
// `ObserveItem.lastTurnId` Dedup, `DependencyWaitGraph` & `send(autoWake=false)`
// ============================================================================

#[tokio::test]
async fn v0190_pillar2_wuntraced_sigttin_otp_down_observe_dedup_wait_graph_and_autowake_false() {
    // --- Part 1: `WUNTRACED` pause (running + queued delegation settled as paused, host followUp preserved, resume does not re-notify) ---
    {
        let dir = tempfile::tempdir().unwrap();
        let c_tool_in = Signal::new();
        let c_tool_rel = Signal::new();
        let ci = Arc::clone(&c_tool_in);
        let cr = Arc::clone(&c_tool_rel);
        let c_hold = define_tool(ToolOptions::new(
            "c_hold",
            "Hold for pause",
            json!({"type": "object"}),
            Arc::new(move |_, mut ctx| {
                let i = Arc::clone(&ci);
                let r = Arc::clone(&cr);
                Box::pin(async move {
                    i.fire();
                    tokio::select! {
                        _ = r.wait() => Ok(json!({"ok": true})),
                        _ = ctx.cancel.changed() => Err(Error::new("cancelled", 499)),
                    }
                })
            }),
        ))
        .unwrap();

        let mut p_root = ProfileOptions::new("root", "Root P", "prov/fast");
        p_root.tools = vec!["c_hold".into()];
        p_root.delegation = Some(DelegationOptions {
            allowed_profiles: vec!["worker".into()],
            max_depth: 1,
            max_open_children: 4,
            default_retention: Some(RetentionPolicy::Persistent),
            allow_communication: Some(true),
            ..Default::default()
        });
        let mut p_w = ProfileOptions::new("worker", "Worker W", "prov/fast");
        p_w.tools = vec!["c_hold".into()];
        p_w.delegation = Some(DelegationOptions {
            allowed_profiles: vec![],
            max_depth: 0,
            max_open_children: 0,
            default_retention: Some(RetentionPolicy::Persistent),
            allow_communication: Some(true),
            ..Default::default()
        });

        let proto = MockProtocol::from_fn(|req| {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let sys = msgs[0]["content"].as_str().unwrap_or("");
            let non_sys = serde_json::to_string(&msgs[1..]).unwrap();
            if sys.contains("Root P") {
                if non_sys.contains("DELEG_TO_PAUSED") {
                    if !non_sys.contains("target-paused") {
                        return Ok(tool_reply(vec![json!({
                            "id": "dp1",
                            "name": "conversation_delegate",
                            "arguments": r#"{"targetId":"w1","prompt":"should fail target-paused"}"#
                        })]));
                    }
                    return Ok(text_reply("saw-target-paused"));
                }
                if !non_sys.contains("conversation_delegate") {
                    return Ok(tool_reply(vec![
                        json!({"id": "d_run", "name": "conversation_delegate", "arguments": r#"{"targetId":"w1","prompt":"run task"}"#}),
                        json!({"id": "d_q", "name": "conversation_delegate", "arguments": r#"{"targetId":"w1","prompt":"queued task"}"#}),
                    ]));
                }
                if !non_sys.contains("delegation_settled") {
                    return Ok(text_reply("candidate-before-pause"));
                }
                return Ok(text_reply("parent-saw-wuntraced"));
            }
            if non_sys.contains("HOST_FOLLOWUP") {
                return Ok(text_reply("host-followup-preserved"));
            }
            if !non_sys.contains("c_hold") {
                return Ok(tool_reply(vec![json!({"id": "ch1", "name": "c_hold", "arguments": "{}"})]));
            }
            Ok(text_reply("w1-resumed-done"))
        });

        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p_root).unwrap(), define_profile(p_w).unwrap()],
            vec![default_provider()],
        );
        opts.registered_tools = vec![c_hold];
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("root"))
            .await
            .unwrap();
        let mut wo = CreateConversationOptions::new("worker");
        wo.parent_id = Some("main".into());
        wo.conversation_id = Some("w1".into());
        sess.conversations().create(wo).await.unwrap();

        sess.submit("delegate two to w1", None, None).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), c_tool_in.wait())
            .await
            .unwrap();
        // Queue a normal host `followUp` on w1 (MUST survive WUNTRACED pause while queued delegation is reclaimed!).
        sess.submit("HOST_FOLLOWUP", Some("w1"), None).await.unwrap();

        // Pause w1 via empty `interrupt([])` with `cancel_running_tools: true`!
        let mut iopts = DirectiveOptions::new();
        iopts.conversation_id = Some("w1".into());
        iopts.cancel_running_tools = true;
        sess.directive("interrupt", vec![], iopts).await.unwrap();

        // Both running & queued delegations settle to `paused(user_interrupt)` -> parent wakes and finishes!
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(sess.conversation("w1").unwrap().record().unwrap()["lifecycle"], json!("paused"));
        assert_eq!(sess.turns(Some("main")).unwrap()[0]["output"], json!("parent-saw-wuntraced"));
        let paused_evs: Vec<Value> = sess
            .messages(Some("main"))
            .unwrap()
            .into_iter()
            .filter(|m| m["role"] == "event" && m["event"] == "delegation_settled")
            .collect();
        assert_eq!(paused_evs.len(), 2);
        for ev in &paused_evs {
            let body: Value = serde_json::from_str(ev["content"].as_str().unwrap()).unwrap();
            assert_eq!(body["status"], json!("paused"));
            assert_eq!(body["pauseReason"], json!("user_interrupt"));
        }

        // Calling `conversation_delegate` against paused `w1` MUST return `409 target-paused`!
        sess.submit("DELEG_TO_PAUSED", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let dp = sess
            .tool_facts(Some("main"), None, None, 0)
            .unwrap()
            .into_iter()
            .find(|f| f["callId"] == "dp1")
            .unwrap();
        assert_eq!(dp["status"], json!("failed"));
        assert_eq!(dp["error"]["code"], json!("target-paused"));
        assert_eq!(
            dp["error"]["details"],
            json!({"conversationId": "w1", "pauseReason": "user_interrupt"})
        );

        // Now `resume("w1")`: w1 completes its resumed turn AND drains preserved `HOST_FOLLOWUP` (2 turns total,
        // NOT the reclaimed queued delegation!) and NEVER wakes or re-notifies `main`!
        let main_turns_before = sess.turns(Some("main")).unwrap().len();
        c_tool_rel.fire();
        sess.resume(Some("w1")).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let w1_turns = sess.turns(Some("w1")).unwrap();
        assert_eq!(w1_turns.len(), 2);
        assert_eq!(w1_turns[0]["output"], json!("w1-resumed-done"));
        assert_eq!(w1_turns[1]["output"], json!("host-followup-preserved"));
        assert_eq!(sess.turns(Some("main")).unwrap().len(), main_turns_before);

        sess.close().await;
        srv.close().await;
    }

    // --- Part 2: `SIGTTIN` strict non-empty transitive HITL freeze (`P -> C(Step ②) -> G(ask_user)`) ---
    {
        let dir = tempfile::tempdir().unwrap();
        let mut p_top = ProfileOptions::new("top", "Top P", "prov/fast");
        p_top.limits.turn_duration_ms = Some(800);
        p_top.delegation = Some(DelegationOptions {
            allowed_profiles: vec!["mid".into()],
            max_depth: 2,
            max_open_children: 4,
            default_retention: Some(RetentionPolicy::Persistent),
            allow_communication: Some(true),
            ..Default::default()
        });
        let mut p_mid = ProfileOptions::new("mid", "Mid C", "prov/fast");
        p_mid.limits.turn_duration_ms = Some(800);
        p_mid.delegation = Some(DelegationOptions {
            allowed_profiles: vec!["leaf_hitl".into()],
            max_depth: 1,
            max_open_children: 4,
            default_retention: Some(RetentionPolicy::Persistent),
            allow_communication: Some(true),
            ..Default::default()
        });
        let mut p_leaf = ProfileOptions::new("leaf_hitl", "Leaf G", "prov/fast");
        p_leaf.human_interaction = Some(HumanInteractionOptions {
            allow_ask_user: true,
            ask_timeout_ms: Some(5_000),
            on_ask_timeout: Some("return_timeout_notice".into()),
            approval_timeout_ms: Some(5_000),
            approval_policy: None,
        });

        let proto = MockProtocol::from_fn(|req| {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let sys = msgs[0]["content"].as_str().unwrap_or("");
            let non_sys = serde_json::to_string(&msgs[1..]).unwrap();
            if sys.contains("Top P") {
                if !non_sys.contains("conversation_spawn") {
                    return Ok(tool_reply(vec![json!({
                        "id": "sp_m",
                        "name": "conversation_spawn",
                        "arguments": r#"{"profileId":"mid","conversationId":"c_mid","prompt":"ask leaf"}"#
                    })]));
                }
                return Ok(text_reply("top-ok-after-transitive-hitl"));
            }
            if sys.contains("Mid C") {
                if !non_sys.contains("conversation_spawn") {
                    return Ok(tool_reply(vec![json!({
                        "id": "sp_g",
                        "name": "conversation_spawn",
                        "arguments": r#"{"profileId":"leaf_hitl","conversationId":"g_leaf","prompt":"ask human"}"#
                    })]));
                }
                return Ok(text_reply("mid-ok"));
            }
            if !non_sys.contains("ask_user") {
                return Ok(tool_reply(vec![json!({
                    "id": "au1",
                    "name": "ask_user",
                    "arguments": r#"{"question":"Approve?"}"#
                })]));
            }
            Ok(text_reply("leaf-got-human-answer"))
        });

        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![
                define_profile(p_top).unwrap(),
                define_profile(p_mid).unwrap(),
                define_profile(p_leaf).unwrap(),
            ],
            vec![default_provider()],
        );
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("top"))
            .await
            .unwrap();
        let mut sub = sess.interactions().subscribe(true).unwrap();
        sess.submit("run transitive hitl", None, None).await.unwrap();
        let pending = tokio::time::timeout(Duration::from_secs(5), sub.next())
            .await
            .unwrap()
            .unwrap();
        let iid = pending["interactionId"].as_str().unwrap().to_owned();
        // Hold HITL longer than BOTH P and C's `turnDurationMs = 800ms`!
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        sess.interactions()
            .resolve(&iid, json!({"answer": "yes"}))
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(
            sess.turns(Some("main")).unwrap()[0]["status"],
            json!("completed"),
            "main={:?} mid={:?} leaf={:?}",
            sess.turns(Some("main")).unwrap(),
            sess.turns(Some("c_mid")).unwrap(),
            sess.turns(Some("g_leaf")).unwrap(),
        );
        assert_eq!(
            sess.turns(Some("main")).unwrap()[0]["output"],
            json!("top-ok-after-transitive-hitl")
        );

        sess.close().await;
        srv.close().await;
    }

    // --- Part 3: `ObserveItem.lastTurnId` dedup + `DependencyWaitGraph` (`observe`/`delegate` cycle vs `ask` ok) + `send(autoWake=false)` ---
    {
        let dir = tempfile::tempdir().unwrap();
        let mut p_root = ProfileOptions::new("root", "Root D", "prov/fast");
        p_root.delegation = Some(DelegationOptions {
            allowed_profiles: vec!["peer".into()],
            max_depth: 1,
            max_open_children: 4,
            default_retention: Some(RetentionPolicy::Persistent),
            allow_communication: Some(true),
            ..Default::default()
        });
        let mut p_peer = ProfileOptions::new("peer", "Peer D", "prov/fast");
        p_peer.delegation = Some(DelegationOptions {
            allowed_profiles: vec![],
            max_depth: 0,
            max_open_children: 0,
            default_retention: Some(RetentionPolicy::Persistent),
            allow_communication: Some(true),
            ..Default::default()
        });

        let dedup_calls = Arc::new(AtomicUsize::new(0));
        let dc_c = Arc::clone(&dedup_calls);
        let peer_calls = Arc::new(AtomicUsize::new(0));
        let pc_c = Arc::clone(&peer_calls);
        let proto = MockProtocol::from_fn(move |req| {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let sys = msgs[0]["content"].as_str().unwrap_or("");
            let non_sys = serde_json::to_string(&msgs[1..]).unwrap();
            let last_txt = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
            if last_txt.contains("consult-parent") {
                return Ok(text_reply("parent-consult-ok"));
            }
            if sys.contains("Root D") {
                if non_sys.contains("SEND_NO_WAKE") {
                    if !non_sys.contains("conversation_send") {
                        return Ok(tool_reply(vec![json!({
                            "id": "snw1",
                            "name": "conversation_send",
                            "arguments": r#"{"targetId":"p_idle","content":"quiet-note","autoWake":false}"#
                        })]));
                    }
                    return Ok(text_reply("sent-without-wake"));
                }
                if non_sys.contains("RUN_OBS_DEDUP") {
                    let k = dc_c.fetch_add(1, Ordering::SeqCst);
                    return match k {
                        0 => Ok(tool_reply(vec![json!({
                            "id": "sp_peer2",
                            "name": "conversation_spawn",
                            "arguments": r#"{"profileId":"peer","conversationId":"peer2","prompt":"simple work"}"#
                        })])),
                        1 => Ok(tool_reply(vec![json!({
                            "id": "obs_peer2",
                            "name": "conversation_observe",
                            "arguments": r#"{"conversationIds":["peer2"],"wait":true,"timeoutMs":5000}"#
                        })])),
                        // After observing peer2's settled `lastTurnId`, Turn 2 MUST finish in EXACTLY 3 calls & ZERO `delegation_settled` for peer2!
                        _ => Ok(text_reply("root-dedup-clean")),
                    };
                }
                if !non_sys.contains("sp_peer1") {
                    return Ok(tool_reply(vec![json!({
                        "id": "sp_peer1",
                        "name": "conversation_spawn",
                        "arguments": r#"{"profileId":"peer","conversationId":"peer1","prompt":"test wait graph"}"#
                    })]));
                }
                return Ok(text_reply("wait-graph-turn-done"));
            }
            if non_sys.contains("simple work") {
                return Ok(text_reply("peer2-finished"));
            }
            // Peer1 executing delegation from Root D:
            // - `observe(main, wait=true)` -> `409 deadlock-detected`
            // - `delegate(main)` -> `409 deadlock-detected`
            // - `ask(main)` -> SUCCEEDS (explicit-only check!)
            let pk = pc_c.fetch_add(1, Ordering::SeqCst);
            if pk == 0 {
                return Ok(tool_reply(vec![
                    json!({"id": "cy_obs", "name": "conversation_observe", "arguments": r#"{"conversationIds":["main"],"wait":true,"timeoutMs":2000}"#}),
                    json!({"id": "cy_del", "name": "conversation_delegate", "arguments": r#"{"targetId":"main","prompt":"cycle"}"#}),
                    json!({"id": "ok_ask", "name": "conversation_ask", "arguments": r#"{"targetId":"main","question":"consult-parent"}"#}),
                ]));
            }
            Ok(text_reply("peer1-finished"))
        });

        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![
                define_profile(p_root).unwrap(),
                define_profile(p_peer).unwrap(),
            ],
            vec![default_provider()],
        );
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("root"))
            .await
            .unwrap();

        // Turn 1: DependencyWaitGraph checks (`observe` & `delegate` -> `409 deadlock-detected`, `ask` -> `succeeded`)
        sess.submit("RUN_WAIT_GRAPH", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let p_facts = sess.tool_facts(Some("peer1"), None, None, 0).unwrap();
        let cy_obs = p_facts.iter().find(|f| f["callId"] == "cy_obs").unwrap();
        assert_eq!(cy_obs["status"], json!("failed"));
        assert_eq!(cy_obs["error"]["code"], json!("deadlock-detected"));
        let cy_del = p_facts.iter().find(|f| f["callId"] == "cy_del").unwrap();
        assert_eq!(cy_del["status"], json!("failed"));
        assert_eq!(cy_del["error"]["code"], json!("deadlock-detected"));
        let ok_ask = p_facts.iter().find(|f| f["callId"] == "ok_ask").unwrap();
        assert_eq!(ok_ask["status"], json!("succeeded"));

        // Turn 2: `ObserveItem.lastTurnId` + `PairReceipts` `observedByDelegator` dedup -> EXACTLY 3 calls & ZERO `delegation_settled` for peer2!
        sess.submit("RUN_OBS_DEDUP", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(dedup_calls.load(Ordering::SeqCst), 3);
        assert!(!sess.messages(Some("main")).unwrap().iter().any(|m| {
            m["role"] == "event"
                && m["event"] == "delegation_settled"
                && m["meta"]["targetConversationId"] == "peer2"
        }));
        let obs_fact = sess
            .tool_facts(Some("main"), None, None, 0)
            .unwrap()
            .into_iter()
            .find(|f| f["callId"] == "obs_peer2")
            .unwrap();
        let obs_val = sess
            .tool_value(obs_fact["callRef"].as_str().unwrap())
            .unwrap()
            .unwrap();
        let peer2_tid = sess.turns(Some("peer2")).unwrap()[0]["turnId"].clone();
        assert_eq!(obs_val["conversations"][0]["lastTurnId"], peer2_tid);

        // Verify `conversation_send(autoWake=false)` persists `wake: "if_active"` and NEVER wakes `p_idle`!
        let mut idle_o = CreateConversationOptions::new("peer");
        idle_o.parent_id = Some("main".into());
        idle_o.conversation_id = Some("p_idle".into());
        sess.conversations().create(idle_o).await.unwrap();
        sess.submit("SEND_NO_WAKE", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert!(
            sess.turns(Some("p_idle")).unwrap().is_empty(),
            "conversation_send(autoWake=false) MUST NOT wake idle target"
        );

        sess.close().await;
        srv.close().await;
    }
}

// ============================================================================
// PILLAR 2C: `SIGTTIN` Negative Control, OTP `DOWN` (close + ephemeral),
// and `observe(wait=true)` Race Against Target Advancing to `T_{c+1}`
// ============================================================================

#[tokio::test]
async fn v0190_pillar2_sigttin_negative_control_otp_down_and_observe_race_t_c_plus_1() {
    // --- 1. `SIGTTIN` negative control: non-HITL slow child does NOT freeze parent clock -> 408! ---
    {
        let dir = tempfile::tempdir().unwrap();
        let slow_in = Signal::new();
        let slow_rel = Signal::new();
        let si_c = Arc::clone(&slow_in);
        let sr_c = Arc::clone(&slow_rel);
        let slow_tool = define_tool(ToolOptions::new(
            "slow_compute",
            "Slow non-HITL compute",
            json!({"type": "object"}),
            Arc::new(move |_, mut ctx| {
                let i = Arc::clone(&si_c);
                let r = Arc::clone(&sr_c);
                Box::pin(async move {
                    i.fire();
                    tokio::select! {
                        _ = r.wait() => Ok(json!({"done": true})),
                        _ = ctx.cancel.changed() => Err(Error::new("cancelled", 499)),
                    }
                })
            }),
        ))
        .unwrap();

        let mut p_root = ProfileOptions::new("root", "Neg Root", "prov/fast");
        p_root.tools = vec!["slow_compute".into()];
        p_root.limits.turn_duration_ms = Some(200);
        p_root.delegation = Some(DelegationOptions {
            allowed_profiles: vec!["worker".into()],
            max_depth: 1,
            max_open_children: 4,
            default_retention: Some(RetentionPolicy::Persistent),
            allow_communication: Some(true),
            ..Default::default()
        });
        let mut p_worker = ProfileOptions::new("worker", "Neg Worker", "prov/fast");
        p_worker.tools = vec!["slow_compute".into()];

        let proto = MockProtocol::from_fn(|req| {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let sys = msgs[0]["content"].as_str().unwrap_or("");
            let non_sys = serde_json::to_string(&msgs[1..]).unwrap();
            if sys.contains("Neg Root") {
                if !non_sys.contains("conversation_spawn") {
                    return Ok(tool_reply(vec![json!({
                        "id": "sp_neg",
                        "name": "conversation_spawn",
                        "arguments": r#"{"profileId":"worker","conversationId":"c_slow","prompt":"compute"}"#
                    })]));
                }
                return Ok(text_reply("waiting-in-gate"));
            }
            if !non_sys.contains("slow_compute") {
                return Ok(tool_reply(vec![json!({"id": "sc1", "name": "slow_compute", "arguments": "{}"})]));
            }
            Ok(text_reply("slow-done"))
        });

        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p_root).unwrap(), define_profile(p_worker).unwrap()],
            vec![default_provider()],
        );
        opts.registered_tools = vec![slow_tool];
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("root"))
            .await
            .unwrap();
        sess.submit("start neg control", None, None).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), slow_in.wait())
            .await
            .unwrap();
        // Wait for parent `main` to hit `408 turn-duration-exceeded` while child is doing non-HITL compute!
        for _ in 0..200 {
            let turns = sess.turns(Some("main")).unwrap();
            if !turns.is_empty() && turns[0]["status"] == "failed" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(sess.turns(Some("main")).unwrap()[0]["status"], json!("failed"));
        assert_eq!(
            sess.turns(Some("main")).unwrap()[0]["code"],
            json!("turn-duration-exceeded")
        );
        slow_rel.fire();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        sess.close().await;
        srv.close().await;
    }

    // --- 2. OTP `DOWN`: explicit `conversations.close()` -> `"closed"`, AND `ephemeral` real terminal + queued -> `"closed"` ---
    {
        let dir = tempfile::tempdir().unwrap();
        let close_in = Signal::new();
        let ephem_in = Signal::new();
        let ephem_rel = Signal::new();
        let ci_c = Arc::clone(&close_in);
        let ei_c = Arc::clone(&ephem_in);
        let er_c = Arc::clone(&ephem_rel);
        let hold_close = define_tool(ToolOptions::new(
            "hold_close",
            "Hold until closed",
            json!({"type": "object"}),
            Arc::new(move |_, mut ctx| {
                let i = Arc::clone(&ci_c);
                Box::pin(async move {
                    i.fire();
                    let _ = ctx.cancel.changed().await;
                    Err(Error::new("cancelled", 499))
                })
            }),
        ))
        .unwrap();
        let hold_ephem = define_tool(ToolOptions::new(
            "hold_ephem",
            "Hold ephemeral turn 1 so 2nd delegation queues",
            json!({"type": "object"}),
            Arc::new(move |_, _| {
                let i = Arc::clone(&ei_c);
                let r = Arc::clone(&er_c);
                Box::pin(async move {
                    i.fire();
                    r.wait().await;
                    Ok(json!({"ephem_t1": true}))
                })
            }),
        ))
        .unwrap();

        let mut p_root = ProfileOptions::new("root", "OTP Root", "prov/fast");
        p_root.tools = vec!["hold_close".into(), "hold_ephem".into()];
        p_root.delegation = Some(DelegationOptions {
            allowed_profiles: vec!["w_pers".into(), "w_ephem".into()],
            max_depth: 1,
            max_open_children: 8,
            default_retention: Some(RetentionPolicy::Persistent),
            allow_communication: Some(true),
            ..Default::default()
        });
        let mut p_pers = ProfileOptions::new("w_pers", "Pers Close", "prov/fast");
        p_pers.tools = vec!["hold_close".into()];
        let mut p_eph = ProfileOptions::new("w_ephem", "Ephem Worker", "prov/fast");
        p_eph.tools = vec!["hold_ephem".into()];
        p_eph.retention = RetentionPolicy::Ephemeral;

        let proto = MockProtocol::from_fn(|req| {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let sys = msgs[0]["content"].as_str().unwrap_or("");
            let non_sys = serde_json::to_string(&msgs[1..]).unwrap();
            if sys.contains("OTP Root") {
                if non_sys.contains("TEST_EPHEM_DOWN") {
                    if !non_sys.contains("del_eph1") {
                        return Ok(tool_reply(vec![
                            json!({"id": "del_eph1", "name": "conversation_delegate", "arguments": r#"{"targetId":"c_eph","prompt":"ephem first"}"#}),
                            json!({"id": "del_eph2", "name": "conversation_delegate", "arguments": r#"{"targetId":"c_eph","prompt":"ephem queued second"}"#}),
                        ]));
                    }
                    if !non_sys.contains("EPHEM_FIRST_DONE") {
                        return Ok(text_reply("wait-ephem"));
                    }
                    return Ok(text_reply("ephem-down-ok"));
                }
                if !non_sys.contains("sp_cl") {
                    return Ok(tool_reply(vec![json!({
                        "id": "sp_cl",
                        "name": "conversation_spawn",
                        "arguments": r#"{"profileId":"w_pers","conversationId":"c_cl","prompt":"will be closed"}"#
                    })]));
                }
                if !non_sys.contains("delegation_settled") {
                    return Ok(text_reply("wait-close"));
                }
                return Ok(text_reply("saw-closed-down"));
            }
            if sys.contains("Pers Close") {
                return Ok(tool_reply(vec![json!({"id": "hcl", "name": "hold_close", "arguments": "{}"})]));
            }
            if sys.contains("Ephem Worker") {
                if !non_sys.contains("hold_ephem") {
                    return Ok(tool_reply(vec![json!({"id": "hep", "name": "hold_ephem", "arguments": "{}"})]));
                }
                return Ok(text_reply("EPHEM_FIRST_DONE"));
            }
            Ok(text_reply("ok"))
        });

        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![
                define_profile(p_root).unwrap(),
                define_profile(p_pers).unwrap(),
                define_profile(p_eph).unwrap(),
            ],
            vec![default_provider()],
        );
        opts.registered_tools = vec![hold_close, hold_ephem];
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("root"))
            .await
            .unwrap();

        // (a) Explicit `conversations.close("c_cl")` settles delegation to `"closed"`!
        sess.submit("TEST_EXPLICIT_CLOSE", None, None).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), close_in.wait())
            .await
            .unwrap();
        sess.conversations().terminate("c_cl").await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(sess.turns(Some("main")).unwrap()[0]["output"], json!("saw-closed-down"));
        let cl_ev = sess
            .messages(Some("main"))
            .unwrap()
            .into_iter()
            .find(|m| {
                m["role"] == "event"
                    && m["event"] == "delegation_settled"
                    && m["meta"]["targetConversationId"] == "c_cl"
            })
            .unwrap();
        let cl_body: Value = serde_json::from_str(cl_ev["content"].as_str().unwrap()).unwrap();
        assert_eq!(cl_body["status"], json!("closed"));

        // (b) `ephemeral` target: Turn 1 delegation finishes `"completed"`, 2nd queued delegation settles `"closed"`!
        let mut eo = CreateConversationOptions::new("w_ephem");
        eo.parent_id = Some("main".into());
        eo.conversation_id = Some("c_eph".into());
        sess.conversations().create(eo).await.unwrap();
        sess.submit("TEST_EPHEM_DOWN", None, None).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), ephem_in.wait())
            .await
            .unwrap();
        ephem_rel.fire();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(sess.conversation("c_eph").unwrap().record().unwrap()["lifecycle"], json!("closed"));
        let eph_evs: Vec<Value> = sess
            .messages(Some("main"))
            .unwrap()
            .into_iter()
            .filter(|m| {
                m["role"] == "event"
                    && m["event"] == "delegation_settled"
                    && m["meta"]["targetConversationId"] == "c_eph"
            })
            .map(|m| serde_json::from_str::<Value>(m["content"].as_str().unwrap()).unwrap())
            .collect();
        assert_eq!(eph_evs.len(), 2);
        let statuses: Vec<&str> = eph_evs
            .iter()
            .filter_map(|v| v["status"].as_str())
            .collect();
        assert!(statuses.contains(&"completed"), "running ephemeral delegation MUST keep real terminal status 'completed': {eph_evs:?}");
        assert!(statuses.contains(&"closed"), "queued delegation on ephemeral auto-close MUST settle as 'closed': {eph_evs:?}");

        sess.close().await;
        srv.close().await;
    }

    // --- 3. `observe(wait=true)` race against `T_{c+1}`: wakes immediately, `lastTurnId == T2 != T1` -> NOT deduped! ---
    {
        let dir = tempfile::tempdir().unwrap();
        let t1_in = Signal::new();
        let t1_rel = Signal::new();
        let t2_in = Signal::new();
        let t2_rel = Signal::new();
        let parent_in_step1 = Signal::new();
        let t1i_c = Arc::clone(&t1_in);
        let t1r_c = Arc::clone(&t1_rel);
        let t2i_c = Arc::clone(&t2_in);
        let t2r_c = Arc::clone(&t2_rel);

        let hold_t1 = define_tool(ToolOptions::new(
            "hold_t1",
            "Hold T1 on child",
            json!({"type": "object"}),
            Arc::new(move |_, _| {
                let i = Arc::clone(&t1i_c);
                let r = Arc::clone(&t1r_c);
                Box::pin(async move {
                    i.fire();
                    r.wait().await;
                    Ok(json!({"t1": true}))
                })
            }),
        ))
        .unwrap();
        let hold_t2 = define_tool(ToolOptions::new(
            "hold_t2",
            "Hold T2 on child",
            json!({"type": "object"}),
            Arc::new(move |_, _| {
                let i = Arc::clone(&t2i_c);
                let r = Arc::clone(&t2r_c);
                Box::pin(async move {
                    i.fire();
                    r.wait().await;
                    Ok(json!({"t2": true}))
                })
            }),
        ))
        .unwrap();

        let mut p_root = ProfileOptions::new("root", "Race Root", "prov/fast");
        p_root.tools = vec!["hold_t1".into(), "hold_t2".into()];
        p_root.delegation = Some(DelegationOptions {
            allowed_profiles: vec!["worker".into()],
            max_depth: 1,
            max_open_children: 4,
            default_retention: Some(RetentionPolicy::Persistent),
            allow_communication: Some(true),
            ..Default::default()
        });
        let mut p_w = ProfileOptions::new("worker", "Race Worker", "prov/fast");
        p_w.tools = vec!["hold_t1".into(), "hold_t2".into()];

        struct ObsRaceProto {
            r_step: AtomicUsize,
            parent_in_step1: Arc<Signal>,
            t2_in: Arc<Signal>,
        }
        #[async_trait]
        impl Protocol for ObsRaceProto {
            async fn stream(&self, req: Value) -> solaris_agent::Result<ModelStream> {
                let msgs = req["payload"]["messages"].as_array().unwrap();
                let sys = msgs[0]["content"].as_str().unwrap_or("");
                let non_sys = serde_json::to_string(&msgs[1..]).unwrap();
                let mut ev = if sys.contains("Race Root") {
                    if non_sys.contains("delegation_settled") {
                        text_reply("got-t1-settled-despite-t2-observe")
                    } else {
                        let k = self.r_step.fetch_add(1, Ordering::SeqCst);
                        match k {
                            0 => tool_reply(vec![json!({
                                "id": "sp_r",
                                "name": "conversation_spawn",
                                "arguments": r#"{"profileId":"worker","conversationId":"c_race","prompt":"RUN_T1"}"#
                            })]),
                            1 => {
                                // Signal test thread that BoundaryCommit already passed with T1 unsettled,
                                // then await c_race finishing T1 AND entering T2 before emitting `observe`!
                                self.parent_in_step1.fire();
                                self.t2_in.wait().await;
                                tool_reply(vec![json!({
                                    "id": "obs_r",
                                    "name": "conversation_observe",
                                    "arguments": r#"{"conversationIds":["c_race"],"wait":true,"timeoutMs":5000}"#
                                })])
                            }
                            _ => text_reply("candidate-after-t2-observe"),
                        }
                    }
                } else if non_sys.contains("RUN_T2_HOST") {
                    if !non_sys.contains("hold_t2") {
                        tool_reply(vec![json!({"id": "ht2", "name": "hold_t2", "arguments": "{}"})])
                    } else {
                        text_reply("T2_DONE")
                    }
                } else if !non_sys.contains("hold_t1") {
                    tool_reply(vec![json!({"id": "ht1", "name": "hold_t1", "arguments": "{}"})])
                } else {
                    text_reply("T1_RESULT")
                };
                if ev.get("type").is_none() {
                    ev["type"] = json!("result");
                }
                let text_delta = ev["text"].as_str().unwrap_or("").to_owned();
                let mut events = Vec::new();
                if !text_delta.is_empty() {
                    events.push(Ok(json!({"type": "delta", "kind": "text", "text": text_delta})));
                }
                events.push(Ok(ev));
                Ok(Box::pin(futures_util::stream::iter(events)))
            }
        }

        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p_root).unwrap(), define_profile(p_w).unwrap()],
            vec![default_provider()],
        );
        opts.registered_tools = vec![hold_t1, hold_t2];
        opts.protocol = Some(Arc::new(ObsRaceProto {
            r_step: AtomicUsize::new(0),
            parent_in_step1: Arc::clone(&parent_in_step1),
            t2_in: Arc::clone(&t2_in),
        }));
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("root"))
            .await
            .unwrap();
        sess.submit("START_OBS_RACE", None, None).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), t1_in.wait())
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), parent_in_step1.wait())
            .await
            .unwrap();

        // Release T1 on c_race, wait for T1 to complete, then immediately start T2 (`RUN_T2_HOST`)!
        t1_rel.fire();
        for _ in 0..200 {
            let ts = sess.turns(Some("c_race")).unwrap();
            if !ts.is_empty() && ts[0]["status"] == "completed" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let t1_id = sess.turns(Some("c_race")).unwrap()[0]["turnId"]
            .as_str()
            .unwrap()
            .to_owned();
        sess.submit("RUN_T2_HOST", Some("c_race"), None).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), t2_in.wait())
            .await
            .unwrap();
        let t2_id = sess.turns(Some("c_race")).unwrap()[1]["turnId"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_ne!(t1_id, t2_id);

        // `t2_in` already woke parent's Step 1 -> parent calls `observe(c_race, wait=true)` WHILE c_race is in T2!
        for _ in 0..200 {
            if sess.conversation("main").unwrap().record().unwrap()["lifecycle"] == "idle" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        // `observe` woke immediately (`target_settled` due to unseen T1), saw `lastTurnId == T2 != T1`,
        // did NOT mark `observedByDelegator`, so BoundaryCommit STILL delivered `delegation_settled` for T1!
        assert_eq!(
            sess.turns(Some("main")).unwrap()[0]["output"],
            json!("got-t1-settled-despite-t2-observe")
        );
        let obs_f = sess
            .tool_facts(Some("main"), None, None, 0)
            .unwrap()
            .into_iter()
            .find(|f| f["callId"] == "obs_r")
            .unwrap();
        let obs_v = sess.tool_value(obs_f["callRef"].as_str().unwrap()).unwrap().unwrap();
        assert_eq!(obs_v["conversations"][0]["lastTurnId"], json!(t2_id));
        assert!(sess.messages(Some("main")).unwrap().iter().any(|m| {
            m["role"] == "event"
                && m["event"] == "delegation_settled"
                && m["meta"]["targetTurnId"] == t1_id
        }));

        t2_rel.fire();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        sess.close().await;
        srv.close().await;
    }
}

// ============================================================================
// PILLAR 3B: Class 3 Drifted Delegation Recovery, `recall_context` Native Event
// Passthrough & Compile-Time `Send` Bounds Check
// ============================================================================

#[tokio::test]
async fn v0190_pillar3_class3_drifted_delegation_recovery_and_recall_event_passthrough() {
    // Compile-time `Send` assertions on public session handles & futures
    fn assert_send<T: Send>() {}
    assert_send::<solaris_agent::Session>();
    assert_send::<solaris_agent::ConversationHandle>();
    assert_send::<solaris_agent::SessionInspector>();

    // --- 1. Class 3 drifted delegation recovery (`paused(implementation-drift)`) ---
    {
        let dir = tempfile::tempdir().unwrap();
        let mut p_v1 = ProfileOptions::new("main", "Version 1 prompt", "prov/fast");
        p_v1.human_interaction = Some(HumanInteractionOptions {
            allow_ask_user: true,
            ask_timeout_ms: Some(60_000),
            on_ask_timeout: Some("return_timeout_notice".into()),
            approval_timeout_ms: Some(60_000),
            approval_policy: None,
        });
        let srv1 = create_agent_server(AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p_v1).unwrap()],
            vec![default_provider()],
        ))
        .unwrap();
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("drift-class3".into());
        let s1 = srv1.create_session(cs).await.unwrap();
        let mut co = CreateConversationOptions::new("main");
        co.parent_id = Some("main".into());
        co.conversation_id = Some("c_drift".into());
        s1.conversations().create(co).await.unwrap();
        s1.close().await;
        srv1.close().await;

        let jpath = dir.path().join("sessions/drift-class3/journal.jsonl");
        let _ = fs::remove_dir_all(dir.path().join("sessions/drift-class3/index"));
        let stamp = "2026-12-04T00:00:00.000Z";
        append_raw_journal_line(
            &jpath,
            vec![
                json!({
                    "id": "conversation:c_drift",
                    "value": {
                        "conversationId": "c_drift",
                        "parentId": "main",
                        "depth": 1,
                        "remainingDepth": 0,
                        "profileKey": "main",
                        "retention": "persistent",
                        "lifecycle": "active",
                        "activeTurnId": "t_drift_run",
                        "messageCount": 1,
                        "stagedEvents": [],
                        "activeBinding": {"model": "prov/fast", "loadedSkills": [], "toolPool": {"mode": "locked", "tools": []}},
                        "createdAt": stamp,
                        "updatedAt": stamp
                    }
                }),
                json!({
                    "id": "conv:c_drift:turn:t_drift_run",
                    "value": {
                        "turnId": "t_drift_run",
                        "conversationId": "c_drift",
                        "requestId": "req_drift_run",
                        "status": "running",
                        "createdAt": stamp
                    }
                }),
                // Unpaired assistant message referencing `call_ask_drift` + unexpired `ask_user` interaction!
                json!({
                    "id": "conv:c_drift:msg:0",
                    "value": {
                        "index": 0,
                        "role": "assistant",
                        "content": "",
                        "toolCalls": [{"id": "au_d", "callRef": "call_ask_drift", "name": "ask_user", "arguments": r#"{"question":"still waiting?"}"#}],
                        "turnId": "t_drift_run",
                        "requestId": "req_drift_run",
                        "createdAt": stamp
                    }
                }),
                json!({
                    "id": "interaction:int_drift",
                    "value": {
                        "interactionId": "int_drift",
                        "kind": "ask_user",
                        "conversationId": "c_drift",
                        "turnId": "t_drift_run",
                        "callRef": "call_ask_drift",
                        "status": "pending",
                        "question": "still waiting?",
                        "expiresAt": "2099-12-31T00:00:00.000Z",
                        "createdAt": stamp
                    }
                }),
                json!({
                    "id": "call:call_ask_drift",
                    "value": {
                        "callRef": "call_ask_drift",
                        "callId": "au_d",
                        "conversationId": "c_drift",
                        "turnId": "t_drift_run",
                        "requestId": "req_drift_run",
                        "name": "ask_user",
                        "interactionId": "int_drift",
                        "status": "running",
                        "dispatchStarted": true,
                        "createdAt": stamp
                    }
                }),
                json!({
                    "id": "delegation:d_drift_run",
                    "value": {
                        "delegationRef": "d_drift_run",
                        "kind": "delegate",
                        "delegatorConversationId": "main",
                        "delegatorTurnId": "t_parent_old",
                        "targetConversationId": "c_drift",
                        "targetTurnId": "t_drift_run",
                        "status": "running",
                        "deliveredToDelegator": false,
                        "observedByDelegator": false,
                        "createdAt": stamp
                    }
                }),
                json!({
                    "id": "delegation:d_drift_queued",
                    "value": {
                        "delegationRef": "d_drift_queued",
                        "kind": "delegate",
                        "delegatorConversationId": "main",
                        "delegatorTurnId": "t_parent_old",
                        "targetConversationId": "c_drift",
                        "targetTurnId": null,
                        "status": "queued",
                        "deliveredToDelegator": false,
                        "observedByDelegator": false,
                        "createdAt": stamp
                    }
                }),
                json!({
                    "id": "conv:c_drift:pending-directive:deleg_d_drift_queued",
                    "value": {
                        "conversationId": "c_drift",
                        "requestId": "deleg_d_drift_queued",
                        "control": "followUp",
                        "kind": "delegation",
                        "delegationRef": "d_drift_queued",
                        "prompt": "queued drift",
                        "hasMessage": true,
                        "behaviors": [],
                        "status": "queued",
                        "sequence": 1,
                        "createdAt": stamp
                    }
                }),
            ],
        );

        // Reopen with structurally drifted `human_interaction.on_ask_timeout` -> implementation drift!
        let mut p_v2 = ProfileOptions::new("main", "Version 2 drifted prompt", "prov/fast");
        p_v2.human_interaction = Some(HumanInteractionOptions {
            allow_ask_user: true,
            ask_timeout_ms: Some(60_000),
            on_ask_timeout: Some("fail_tool".into()),
            approval_timeout_ms: Some(60_000),
            approval_policy: None,
        });
        let srv2 = create_agent_server(AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p_v2).unwrap()],
            vec![default_provider()],
        ))
        .unwrap();
        let s2 = srv2.open_session("drift-class3").await.unwrap();
        s2.recover().await.unwrap();
        let cd_rec = s2.conversation("c_drift").unwrap().record().unwrap();
        assert_eq!(cd_rec["lifecycle"], json!("paused"));
        assert_eq!(cd_rec["pauseReason"], json!("implementation-drift"));
        s2.close().await;

        let raw_after = fs::read_to_string(&jpath).unwrap();
        let mut latest_by_id = std::collections::HashMap::<String, Value>::new();
        for line in raw_after.lines() {
            if let Ok(v) = serde_json::from_str::<Value>(line) {
                for ch in v["changes"].as_array().into_iter().flatten() {
                    if let Some(id) = ch["id"].as_str() {
                        latest_by_id.insert(id.to_owned(), ch["value"].clone());
                    }
                }
            }
        }
        assert_eq!(latest_by_id["delegation:d_drift_run"]["status"], json!("paused"));
        assert_eq!(
            latest_by_id["delegation:d_drift_run"]["pauseReason"],
            json!("implementation-drift")
        );
        assert_eq!(latest_by_id["delegation:d_drift_queued"]["status"], json!("paused"));
        assert_eq!(
            latest_by_id["delegation:d_drift_queued"]["pauseReason"],
            json!("implementation-drift")
        );
        assert_eq!(
            latest_by_id["conv:c_drift:pending-directive:deleg_d_drift_queued"]["status"],
            json!("cancelled")
        );
        srv2.close().await;
    }

    // --- 2. `recall_context` passthrough of durable `role: "event"` (preserving `event` field!) ---
    {
        let dir = tempfile::tempdir().unwrap();
        let mut p = ProfileOptions::new("main", "Recall event test", "prov/fast");
        p.context = Some(ContextOptions {
            compaction: Some(CompactionOptions::default()),
            ..Default::default()
        });
        let proto = MockProtocol::from_fn(|req| {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let non_sys = serde_json::to_string(&msgs[1..]).unwrap();
            let last_txt = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
            if last_txt.contains("sideband-note") {
                return Ok(text_reply("recorded-event"));
            }
            if non_sys.contains("DO_RECALL") {
                if !msgs.iter().any(|m| m["role"] == "tool") {
                    return Ok(tool_reply(vec![json!({
                        "id": "rc1",
                        "name": "recall_context",
                        "arguments": r#"{"startUnitId":"c_1","endUnitId":"c_1"}"#
                    })]));
                }
                return Ok(text_reply("recalled-ok"));
            }
            if last_txt.contains("u_1") || last_txt.contains("Compact") {
                return Ok(text_reply(
                    r#"{"spans":[{"action":"compact","startUnitId":"u_1","endUnitId":"u_3","summary":"Compacted history","preservedRefs":null}]}"#,
                ));
            }
            Ok(text_reply("turn-done"))
        });
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("main"))
            .await
            .unwrap();
        sess.submit("first turn", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        // Record a durable native `role: "event"` directly on idle target!
        let mut sb = SidebandOptions::new("sideband-note");
        sb.on_complete = Some(Arc::new(|_, commit| {
            Box::pin(async move {
                commit.record_event(RuntimeEventSpec::new(
                    "conversation_consulted",
                    r#"{"marker":"RECALL_MARKER_EV"}"#,
                ))?;
                Ok(())
            })
        }));
        sess.run_sideband_for("main", sb).await.unwrap();
        // Compact so `recall_context` is mounted and covers the event!
        sess.compact(None, None).await.unwrap();
        sess.submit("DO_RECALL", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let rc_f = sess
            .tool_facts(Some("main"), None, None, 0)
            .unwrap()
            .into_iter()
            .find(|f| f["callId"] == "rc1")
            .unwrap();
        assert_eq!(rc_f["status"], json!("succeeded"));
        let rc_val = sess.tool_value(rc_f["callRef"].as_str().unwrap()).unwrap().unwrap();
        let rc_str = rc_val.to_string();
        assert!(
            rc_str.contains("\"role\":\"event\"") && rc_str.contains("\"event\":\"conversation_consulted\"") && rc_str.contains("RECALL_MARKER_EV"),
            "recall_context MUST preserve native role=event and event field: {rc_val}"
        );

        sess.close().await;
        srv.close().await;
    }
}

// ============================================================================
// PILLAR 3: `usage-statistics@0.4.0`, `maxSessionTokens` Confirmed Lower Bound,
// Unified Error Codes & All 4 Crash Recovery Delegation Classes
// ============================================================================

#[tokio::test]
async fn v0190_pillar3_usage_0_4_0_confirmed_quota_gate_errors_and_crash_recovery() {
    // --- Part 1: Empty & Mixed `usage-statistics@0.4.0` + Warm vs Cold Parity + Corruption & Overflow ---
    {
        let dir = tempfile::tempdir().unwrap();
        struct MixedUsageProto(AtomicUsize);
        #[async_trait]
        impl Protocol for MixedUsageProto {
            async fn stream(&self, req: Value) -> solaris_agent::Result<ModelStream> {
                let n = self.0.fetch_add(1, Ordering::SeqCst);
                let msgs = req["payload"]["messages"].as_array().unwrap();
                let last = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
                if last.contains("probe-q") {
                    // Complete confirmed probe with input=200, output=50, cacheRead=100, cacheWrite=20, reasoning=10
                    let ev = json!({
                        "type": "result",
                        "text": "probe-ok",
                        "stop": "stop",
                        "usage": {"input": 200, "output": 50, "cacheRead": 100, "cacheWrite": 20, "reasoning": 10},
                        "finalFields": ["input", "output", "cacheRead", "cacheWrite", "reasoning"],
                    });
                    return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
                }
                if n == 0 {
                    // Attempt 1: input-only confirmed, then stream fails (non-retryable -> failed attempt with partial input!)
                    let events = vec![
                        Ok(json!({"type": "usage", "usage": {"input": 100}, "finalFields": ["input"]})),
                        Err(Error::model("invalid-request", false)),
                    ];
                    return Ok(Box::pin(futures_util::stream::iter(events)));
                }
                if n == 1 {
                    // Attempt 2: fails with ZERO usage at all (must still count in `attempts` & `incompleteAttempts`!)
                    return Err(Error::model("auth", false));
                }
                // Attempt 3: complete confirmed input=300, output=40, cacheRead=0
                let ev = json!({
                    "type": "result",
                    "text": "turn-ok",
                    "stop": "stop",
                    "usage": {"input": 300, "output": 40, "cacheRead": 0},
                    "finalFields": ["input", "output", "cacheRead"],
                });
                Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
            }
        }

        let p = ProfileOptions::new("main", "Usage test", "prov/fast");
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.protocol = Some(Arc::new(MixedUsageProto(AtomicUsize::new(0))) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("u-sess".into());
        let sess = srv.create_session(cs).await.unwrap();

        // 1a. Empty session returns exact deterministic zero structure!
        let u0 = sess.usage_query(UsageQuery::new()).unwrap();
        assert_eq!(u0["scope"], json!({}));
        assert_eq!(u0["totals"]["attempts"], json!(0));
        assert_eq!(u0["totals"]["incompleteAttempts"], json!(0));
        assert_eq!(u0["totals"]["tokens"]["input"]["observed"], json!(0));
        assert_eq!(u0["totals"]["tokens"]["total"], json!(0));
        assert_eq!(u0["totals"]["cache"]["hitRate"], json!(null));
        assert_eq!(u0["totals"]["cache"]["attemptCoverage"], json!(null));
        assert_eq!(u0["totals"]["cache"]["inputCoverage"], json!(null));
        assert_eq!(u0["totals"]["cache"]["nonReadInputTokens"], json!(0));
        assert_eq!(u0["byModel"], json!([]));
        assert_eq!(u0["byPurpose"], json!([]));
        assert_eq!(u0["byConversation"], json!([]));

        // Run 3 turn attempts + 1 probe attempt
        sess.submit("t1-fail-partial", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        sess.submit("t2-fail-zero", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        sess.submit("t3-ok", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        sess.conversation("main")
            .unwrap()
            .probe("probe-q", None, None, None)
            .await
            .unwrap();

        let u_all = sess.usage_query(UsageQuery::new()).unwrap();
        assert_eq!(u_all["totals"]["attempts"], json!(4));
        assert_eq!(u_all["totals"]["incompleteAttempts"], json!(2));
        assert_eq!(u_all["totals"]["tokens"]["total"], json!(null));
        assert_eq!(
            u_all["totals"]["tokens"]["input"],
            json!({"observed": 600, "reportedAttempts": 3, "finalAttempts": 3})
        );
        assert_eq!(
            u_all["totals"]["tokens"]["output"],
            json!({"observed": 90, "reportedAttempts": 2, "finalAttempts": 2})
        );
        assert_eq!(
            u_all["totals"]["cache"]["eligibleAttempts"],
            json!(2)
        );
        assert_eq!(u_all["totals"]["cache"]["eligibleInputTokens"], json!(500));
        assert_eq!(u_all["totals"]["cache"]["hitTokens"], json!(100));
        assert_eq!(u_all["totals"]["cache"]["hitRate"], json!(0.2));
        assert_eq!(u_all["totals"]["cache"]["attemptCoverage"], json!(0.5));
        assert_eq!(u_all["totals"]["cache"]["inputCoverage"], json!(null));
        assert_eq!(u_all["totals"]["cache"]["nonReadInputTokens"], json!(null));

        // Purpose filter: `probe` only -> complete total = 250, hitRate = 0.5, nonReadInputTokens = 100!
        let u_probe = sess
            .usage_query(UsageQuery::new().with_purpose("probe"))
            .unwrap();
        assert_eq!(u_probe["scope"], json!({"purpose": "probe"}));
        assert_eq!(u_probe["totals"]["attempts"], json!(1));
        assert_eq!(u_probe["totals"]["incompleteAttempts"], json!(0));
        assert_eq!(u_probe["totals"]["tokens"]["total"], json!(250));
        assert_eq!(u_probe["totals"]["cache"]["hitRate"], json!(0.5));
        assert_eq!(u_probe["totals"]["cache"]["attemptCoverage"], json!(1.0));
        assert_eq!(u_probe["totals"]["cache"]["inputCoverage"], json!(1.0));
        assert_eq!(u_probe["totals"]["cache"]["nonReadInputTokens"], json!(100));

        // Close -> verify warm index vs cold (deleted `index/`) byte-for-byte parity on BOTH Session & SessionInspector!
        sess.close().await;
        let insp_warm = srv.inspect_session("u-sess").await.unwrap();
        let warm_all = insp_warm.usage_query(UsageQuery::new()).unwrap();
        let warm_probe = insp_warm
            .usage_query(UsageQuery::new().with_purpose("probe"))
            .unwrap();
        insp_warm.close();
        assert_eq!(warm_all, u_all);
        assert_eq!(warm_probe, u_probe);

        let _ = fs::remove_dir_all(dir.path().join("sessions/u-sess/index"));
        let insp_cold = srv.inspect_session("u-sess").await.unwrap();
        assert_eq!(insp_cold.usage_query(UsageQuery::new()).unwrap(), warm_all);
        assert_eq!(
            insp_cold
                .usage_query(UsageQuery::new().with_purpose("probe"))
                .unwrap(),
            warm_probe
        );
        insp_cold.close();

        // Top-level `usage: null` & `finalFields: null` MUST NOT trigger `corrupt-session`!
        let jpath = dir.path().join("sessions/u-sess/journal.jsonl");
        append_raw_journal_line(
            &jpath,
            vec![
                json!({"id": "request:req_null", "value": {"requestRef": "req_null", "model": "prov/fast", "purpose": "turn", "owner": {"conversationId": "main"}}}),
                json!({"id": "attempt:req_null:1", "value": {"requestRef": "req_null", "number": 1, "conversationId": "main", "model": "prov/fast", "purpose": "turn", "status": "failed", "usage": null, "finalFields": null}}),
            ],
        );
        let insp_null = srv.inspect_session("u-sess").await.unwrap();
        assert_eq!(insp_null.usage(None, None).unwrap()["totals"]["attempts"], json!(5));
        insp_null.close();

        // Field `usage: { "input": null }` MUST return `503 corrupt-session`!
        let bad_dir = tempfile::tempdir().unwrap();
        let p2 = ProfileOptions::new("main", "Bad usage", "prov/fast");
        let srv_bad = create_agent_server(AgentServerOptions::new(
            bad_dir.path(),
            vec![define_profile(p2).unwrap()],
            vec![default_provider()],
        ))
        .unwrap();
        let mut cs_b = CreateSessionOptions::new("main");
        cs_b.session_id = Some("bad-null-field".into());
        let s_b = srv_bad.create_session(cs_b).await.unwrap();
        s_b.close().await;
        let _ = fs::remove_dir_all(bad_dir.path().join("sessions/bad-null-field/index"));
        append_raw_journal_line(
            &bad_dir.path().join("sessions/bad-null-field/journal.jsonl"),
            vec![
                json!({"id": "request:r_bad", "value": {"requestRef": "r_bad", "model": "prov/fast", "purpose": "turn", "owner": {"conversationId": "main"}}}),
                json!({"id": "attempt:r_bad:1", "value": {"requestRef": "r_bad", "number": 1, "conversationId": "main", "model": "prov/fast", "purpose": "turn", "status": "succeeded", "usage": {"input": null}}}),
            ],
        );
        let insp_bad = srv_bad.inspect_session("bad-null-field").await.unwrap();
        let err_bad = insp_bad.usage(None, None).unwrap_err();
        assert_eq!(err_bad.code, "corrupt-session");
        assert_eq!(err_bad.status, 503);
        insp_bad.close();

        // Conflicting non-pending attempt forms (`attempt:r_dup` vs `attempt:r_dup:1`) -> `503 corrupt-session`!
        let mut cs_dup = CreateSessionOptions::new("main");
        cs_dup.session_id = Some("dup-conflict".into());
        let s_dup = srv_bad.create_session(cs_dup).await.unwrap();
        s_dup.close().await;
        let _ = fs::remove_dir_all(bad_dir.path().join("sessions/dup-conflict/index"));
        append_raw_journal_line(
            &bad_dir.path().join("sessions/dup-conflict/journal.jsonl"),
            vec![
                json!({"id": "request:r_dup", "value": {"requestRef": "r_dup", "model": "prov/fast", "purpose": "turn", "owner": {"conversationId": "main"}}}),
                json!({"id": "attempt:r_dup", "value": {"requestRef": "r_dup", "number": 1, "conversationId": "main", "model": "prov/fast", "purpose": "turn", "status": "succeeded", "usage": {"input": 10}, "finalFields": ["input"]}}),
                json!({"id": "attempt:r_dup:1", "value": {"requestRef": "r_dup", "number": 1, "conversationId": "main", "model": "prov/fast", "purpose": "turn", "status": "succeeded", "usage": {"input": 20}, "finalFields": ["input"]}}),
            ],
        );
        let insp_dup = srv_bad.inspect_session("dup-conflict").await.unwrap();
        let err_dup = insp_dup.usage(None, None).unwrap_err();
        assert_eq!(err_dup.code, "corrupt-session");
        assert_eq!(err_dup.status, 503);
        insp_dup.close();

        // Safe integer overflow (> 9007199254740991) -> `503 usage-overflow`!
        let mut cs_ov = CreateSessionOptions::new("main");
        cs_ov.session_id = Some("ov-sess".into());
        let s_ov = srv_bad.create_session(cs_ov).await.unwrap();
        s_ov.close().await;
        let _ = fs::remove_dir_all(bad_dir.path().join("sessions/ov-sess/index"));
        append_raw_journal_line(
            &bad_dir.path().join("sessions/ov-sess/journal.jsonl"),
            vec![
                json!({"id": "request:r_ov1", "value": {"requestRef": "r_ov1", "model": "prov/fast", "purpose": "turn", "owner": {"conversationId": "main"}}}),
                json!({"id": "attempt:r_ov1:1", "value": {"requestRef": "r_ov1", "number": 1, "conversationId": "main", "model": "prov/fast", "purpose": "turn", "status": "succeeded", "usage": {"input": 9007199254740990u64, "output": 1}, "finalFields": ["input", "output"]}}),
                json!({"id": "request:r_ov2", "value": {"requestRef": "r_ov2", "model": "prov/fast", "purpose": "turn", "owner": {"conversationId": "main"}}}),
                json!({"id": "attempt:r_ov2:1", "value": {"requestRef": "r_ov2", "number": 1, "conversationId": "main", "model": "prov/fast", "purpose": "turn", "status": "succeeded", "usage": {"input": 10, "output": 0}, "finalFields": ["input", "output"]}}),
            ],
        );
        let insp_ov = srv_bad.inspect_session("ov-sess").await.unwrap();
        let err_ov = insp_ov.usage(None, None).unwrap_err();
        assert_eq!(err_ov.code, "usage-overflow");
        assert_eq!(err_ov.status, 503);
        insp_ov.close();

        srv_bad.close().await;
        srv.close().await;
    }

    // --- Part 2: `maxSessionTokens` confirmed lower bound + `resume()` & `directive()` 429 gate ---
    {
        let dir = tempfile::tempdir().unwrap();
        let step = Arc::new(AtomicUsize::new(0));
        let st_c = Arc::clone(&step);
        let ping = define_tool(ToolOptions::new(
            "ping",
            "Ping",
            json!({"type": "object"}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
        ))
        .unwrap();

        struct QuotaProto(Arc<AtomicUsize>);
        #[async_trait]
        impl Protocol for QuotaProto {
            async fn stream(&self, _req: Value) -> solaris_agent::Result<ModelStream> {
                let n = self.0.fetch_add(1, Ordering::SeqCst);
                let ev = match n {
                    // Step 0: unconfirmed snapshot `input: 1200` (`finalFields: []`) -> MUST NOT trigger quota_paused!
                    0 => json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "p1", "name": "ping", "arguments": "{}"}],
                        "usage": {"input": 1200, "output": 0},
                        "finalFields": [],
                    }),
                    // Step 1: confirmed `input: 700, output: 400` -> lower bound = 1100 >= 1000 EVEN WITH totals.tokens.total == null!
                    1 => json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "p2", "name": "ping", "arguments": "{}"}],
                        "usage": {"input": 700, "output": 400},
                        "finalFields": ["input", "output"],
                    }),
                    _ => json!({
                        "type": "result",
                        "text": "after-quota-raise",
                        "stop": "stop",
                        "usage": {"input": 10, "output": 5},
                        "finalFields": ["input", "output"],
                    }),
                };
                Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
            }
        }

        let mut p = ProfileOptions::new("main", "Quota test", "prov/fast");
        p.tools = vec!["ping".into()];
        p.limits = ProfileLimits {
            max_session_tokens: Some(1_000),
            ..Default::default()
        };
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.registered_tools = vec![ping];
        opts.protocol = Some(Arc::new(QuotaProto(st_c)) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("main"))
            .await
            .unwrap();

        sess.submit("run quota test", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        // Step 0 unconfirmed 1200 did NOT pause; Step 1 confirmed 1100 DID pause (`quota_paused`) even though total == null!
        assert_eq!(step.load(Ordering::SeqCst), 2);
        let rec = sess.conversation("main").unwrap().record().unwrap();
        assert_eq!(rec["lifecycle"], json!("paused"));
        assert_eq!(rec["pauseReason"], json!("quota_paused"));
        assert_eq!(sess.usage(None, None).unwrap()["totals"]["tokens"]["total"], json!(null));

        // Both `resume()` AND waking `directive()` MUST return `429 session-token-quota-reached { limit: 1000, actual: 1100 }`!
        let err_res = sess.resume(Some("main")).await.unwrap_err();
        assert_eq!(err_res.code, "session-token-quota-reached");
        assert_eq!(err_res.status, 429);
        assert_eq!(err_res.details, Some(json!({"limit": 1000, "actual": 1100})));

        let err_dir = sess.submit("wake me", None, None).await.unwrap_err();
        assert_eq!(err_dir.code, "session-token-quota-reached");
        assert_eq!(err_dir.status, 429);
        assert_eq!(err_dir.details, Some(json!({"limit": 1000, "actual": 1100})));

        // Non-waking `conversations.configure` still succeeds while `quota_paused`!
        sess.conversations()
            .configure("main", ConversationConfigurePatch::new().with_effort("low"))
            .await
            .unwrap();

        // Raise `maxSessionTokens` -> `resume()` succeeds and finishes!
        sess.update_limits(json!({"maxSessionTokens": 5_000}))
            .await
            .unwrap();
        sess.resume(Some("main")).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(sess.turns(Some("main")).unwrap()[0]["output"], json!("after-quota-raise"));

        sess.close().await;
        srv.close().await;
    }

    // --- Part 3: Unified Error Codes (`404 profile-not-found`, `403 profile-not-allowed`,
    // `409 max-depth-exceeded`, `409 invalid-reparent`, `404 background-task-not-found`,
    // `400 invalid-request-id` regex/128-len, `503 corrupt-session` on missing timeline current) ---
    {
        let dir = tempfile::tempdir().unwrap();
        let p = ProfileOptions::new("main", "Err test", "prov/fast");
        let mut bad_srv_opts = AgentServerOptions::new(
            dir.path().join("bad_def"),
            vec![define_profile(p.clone()).unwrap()],
            vec![default_provider()],
        );
        bad_srv_opts.default_profile_id = Some("nonexistent".into());
        let err_dp = match create_agent_server(bad_srv_opts) {
            Ok(_) => panic!("expected profile-not-found"),
            Err(e) => e,
        };
        assert_eq!(err_dp.code, "profile-not-found");
        assert_eq!(err_dp.status, 404);

        let mut p_root = ProfileOptions::new("root", "Root", "prov/fast");
        p_root.background = Some(BackgroundOptions {
            max_tasks: Some(2),
            allow_detach: Some(true),
        });
        p_root.tools = vec!["bg_op".into()];
        p_root.delegation = Some(DelegationOptions {
            allowed_profiles: vec!["allowed_w".into()],
            max_depth: 1,
            max_open_children: 4,
            allow_communication: Some(true),
            ..Default::default()
        });
        let mut p_allowed = ProfileOptions::new("allowed_w", "Allowed", "prov/fast");
        p_allowed.delegation = Some(DelegationOptions {
            allowed_profiles: vec!["allowed_w".into()],
            max_depth: 1,
            max_open_children: 4,
            ..Default::default()
        });
        let p_forbidden = ProfileOptions::new("forbidden_w", "Forbidden", "prov/fast");
        let mut bg_o = ToolOptions::new(
            "bg_op",
            "bg",
            json!({"type": "object"}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
        );
        bg_o.background = Some(ToolBackground {
            kind: None,
            foreground_timeout_ms: Some(1_000),
            max_lifetime_ms: Some(5_000),
            allow_detach: Some(true),
        });
        let bg_tool = define_tool(bg_o).unwrap();

        let proto = MockProtocol::from_fn(|req| {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let non_sys = serde_json::to_string(&msgs[1..]).unwrap();
            if non_sys.contains("TEST_TOOL_ERRORS") && !non_sys.contains("background_task") {
                return Ok(tool_reply(vec![
                    json!({"id": "e_prof", "name": "conversation_spawn", "arguments": r#"{"profileId":"forbidden_w"}"#}),
                    json!({"id": "e_bg", "name": "background_task", "arguments": r#"{"action":"status","taskId":"no-such-task"}"#}),
                ]));
            }
            Ok(text_reply("err-test-done"))
        });

        let mut s_opts = AgentServerOptions::new(
            dir.path().join("err_srv"),
            vec![
                define_profile(p_root).unwrap(),
                define_profile(p_allowed).unwrap(),
                define_profile(p_forbidden).unwrap(),
            ],
            vec![default_provider()],
        );
        s_opts.registered_tools = vec![bg_tool];
        s_opts.protocol = Some(proto);
        let srv = create_agent_server(s_opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("root"))
            .await
            .unwrap();

        // `409 invalid-reparent` on root, `409 max-depth-exceeded`, `409 not-paused` on idle
        let mut c1 = CreateConversationOptions::new("allowed_w");
        c1.parent_id = Some("main".into());
        c1.conversation_id = Some("c1".into());
        sess.conversations().create(c1).await.unwrap();

        let err_rep_root = sess.conversations().reparent("main", "c1").await.unwrap_err();
        assert_eq!(err_rep_root.code, "invalid-reparent");
        assert_eq!(err_rep_root.status, 409);

        let mut c2 = CreateConversationOptions::new("allowed_w");
        c2.parent_id = Some("c1".into());
        c2.conversation_id = Some("c2".into());
        let err_depth = sess.conversations().create(c2).await.unwrap_err();
        assert_eq!(err_depth.code, "max-depth-exceeded");
        assert_eq!(err_depth.status, 409);

        let err_np = sess.resume(Some("main")).await.unwrap_err();
        assert_eq!(err_np.code, "not-paused");
        assert_eq!(err_np.status, 409);

        // `400 invalid-request-id` regex & 128-char boundary on BOTH `directive` & `rewind`!
        let p0 = sess.safe_points(None).unwrap()[0]["pointId"]
            .as_str()
            .unwrap()
            .to_owned();
        let id_128 = "a".repeat(128);
        let id_129 = "a".repeat(129);
        for bad_id in ["", "-starts-dash", "has space", "bad/slash", id_129.as_str()] {
            let e_rw = sess.rewind(&p0, None, Some(bad_id)).await.unwrap_err();
            assert_eq!(e_rw.code, "invalid-request-id");
            assert_eq!(e_rw.status, 400);
            let e_sub = sess.submit("x", None, Some(bad_id)).await.unwrap_err();
            assert_eq!(e_sub.code, "invalid-request-id");
            assert_eq!(e_sub.status, 400);
        }
        // Valid 128-char `operationId` succeeds!
        sess.rewind(&p0, None, Some(&id_128)).await.unwrap();

        // `403 profile-not-allowed` & `404 background-task-not-found`
        sess.submit("TEST_TOOL_ERRORS", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
        let f_prof = facts.iter().find(|f| f["callId"] == "e_prof").unwrap();
        assert_eq!(f_prof["error"]["code"], json!("profile-not-allowed"));
        let f_bg = facts.iter().find(|f| f["callId"] == "e_bg").unwrap();
        assert_eq!(f_bg["error"]["code"], json!("background-task-not-found"));

        // Corrupt `timeline.current = null` -> `rewind()` MUST return `503 corrupt-session`!
        let sid = sess.session_id().to_owned();
        sess.close().await;
        let _ = fs::remove_dir_all(dir.path().join("err_srv/sessions").join(&sid).join("index"));
        append_raw_journal_line(
            &dir.path().join("err_srv/sessions").join(&sid).join("journal.jsonl"),
            vec![json!({"id": "current", "value": null})],
        );
        let s_corrupt = srv.open_session(&sid).await.unwrap();
        let err_cur = s_corrupt.rewind(&p0, None, None).await.unwrap_err();
        assert_eq!(err_cur.code, "corrupt-session");
        assert_eq!(err_cur.status, 503);
        s_corrupt.close().await;
        srv.close().await;
    }

    // --- Part 4: Crash Recovery of ALL 3 Call States, Pending Attempt (`failed`), and ALL 4 Delegation Classes ---
    {
        let dir = tempfile::tempdir().unwrap();
        let mut safe_opts = ToolOptions::new(
            "safe_t",
            "Safe idempotent tool",
            json!({"type": "object"}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
        );
        safe_opts.replay = Some("safe".into());
        let safe_tool = define_tool(safe_opts).unwrap();
        let unsafe_tool = define_tool(ToolOptions::new(
            "unsafe_t",
            "Non-idempotent tool",
            json!({"type": "object"}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
        ))
        .unwrap();

        let mut p_main = ProfileOptions::new("main", "Rec main", "prov/fast");
        p_main.tools = vec!["safe_t".into(), "unsafe_t".into()];
        let mut p_ephem = ProfileOptions::new("ephem", "Rec ephem", "prov/fast");
        p_ephem.retention = RetentionPolicy::Ephemeral;

        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![
                define_profile(p_main).unwrap(),
                define_profile(p_ephem).unwrap(),
            ],
            vec![default_provider()],
        );
        opts.registered_tools = vec![safe_tool, unsafe_tool];
        opts.protocol = Some(MockProtocol::from_fn(|_| Ok(text_reply("ok"))));
        let srv = create_agent_server(opts).unwrap();
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("rec-all".into());
        let sess = srv.create_session(cs).await.unwrap();

        let mut e_opts = CreateConversationOptions::new("ephem");
        e_opts.parent_id = Some("main".into());
        e_opts.conversation_id = Some("c_eph".into());
        sess.conversations().create(e_opts).await.unwrap();

        let mut w_opts = CreateConversationOptions::new("main");
        w_opts.parent_id = Some("main".into());
        w_opts.conversation_id = Some("c_orphan".into());
        sess.conversations().create(w_opts).await.unwrap();
        sess.close().await;

        // Synthesize a realistic SIGKILL crash snapshot covering:
        // - 3 running calls on `main` (`!dispatched`, `dispatched + safe`, `dispatched + unsafe`)
        // - 1 orphaned pending attempt on `main`
        // - `stagedEvents` on `main` (must materialize on persistent -> idle!)
        // - Class 1: `running` delegation on `c_eph` (`turn_eph`)
        // - Class 2: `queued` delegation on `c_eph` (ephemeral auto-close -> `closed`)
        // - Class 4: orphaned `queued` delegation on `c_orphan` whose delegator turn `turn_main` fails during recovery -> `cancelled` + pending-directive cancelled!
        let jpath = dir.path().join("sessions/rec-all/journal.jsonl");
        let _ = fs::remove_dir_all(dir.path().join("sessions/rec-all/index"));
        let stamp = "2026-12-04T00:00:00.000Z";
        append_raw_journal_line(
            &jpath,
            vec![
                json!({
                    "id": "conversation:main",
                    "value": {
                        "conversationId": "main",
                        "parentId": null,
                        "depth": 0,
                        "remainingDepth": 0,
                        "profileKey": "main",
                        "retention": "persistent",
                        "lifecycle": "active",
                        "activeTurnId": "turn_main",
                        "activeBranchId": "main",
                        "toolPool": {"mode": "locked", "tools": ["safe_t", "unsafe_t"]},
                        "activeBinding": {"model": "prov/fast", "allowAskUser": false, "loadedSkills": []},
                        "stagedEvents": [{"event": "conversation_consulted", "content": "recovered-staged"}],
                        "messageCount": 2,
                        "createdAt": stamp,
                        "updatedAt": stamp
                    }
                }),
                json!({"id": "conv:main:turn:turn_main", "value": {"turnId": "turn_main", "conversationId": "main", "requestId": "req_m", "status": "running", "createdAt": stamp}}),
                json!({"id": "conv:main:msg:0", "value": {"index": 0, "role": "user", "content": "go", "turnId": "turn_main", "requestId": "req_m", "createdAt": stamp}}),
                json!({
                    "id": "conv:main:msg:1",
                    "value": {
                        "index": 1,
                        "role": "assistant",
                        "content": "",
                        "toolCalls": [
                            {"id": "c_nodisp", "callRef": "cr_nodisp", "name": "unsafe_t", "arguments": "{}"},
                            {"id": "c_safe", "callRef": "cr_safe", "name": "safe_t", "arguments": "{}"},
                            {"id": "c_unsafe", "callRef": "cr_unsafe", "name": "unsafe_t", "arguments": "{}"},
                        ],
                        "turnId": "turn_main",
                        "requestId": "req_m",
                        "createdAt": stamp
                    }
                }),
                json!({"id": "call:cr_nodisp", "value": {"callRef": "cr_nodisp", "callId": "c_nodisp", "conversationId": "main", "turnId": "turn_main", "requestId": "req_m", "name": "unsafe_t", "replay": "unsafe", "status": "running", "dispatchStarted": false, "createdAt": stamp}}),
                json!({"id": "call:cr_safe", "value": {"callRef": "cr_safe", "callId": "c_safe", "conversationId": "main", "turnId": "turn_main", "requestId": "req_m", "name": "safe_t", "replay": "safe", "status": "running", "dispatchStarted": true, "createdAt": stamp}}),
                json!({"id": "call:cr_unsafe", "value": {"callRef": "cr_unsafe", "callId": "c_unsafe", "conversationId": "main", "turnId": "turn_main", "requestId": "req_m", "name": "unsafe_t", "replay": "unsafe", "status": "running", "dispatchStarted": true, "createdAt": stamp}}),
                json!({"id": "request:req_pend", "value": {"requestRef": "req_pend", "model": "prov/fast", "purpose": "turn", "owner": {"conversationId": "main", "turnId": "turn_main"}}}),
                json!({"id": "attempt:req_pend:1", "value": {"requestRef": "req_pend", "number": 1, "conversationId": "main", "turnId": "turn_main", "model": "prov/fast", "purpose": "turn", "status": "pending", "createdAt": stamp}}),
                // Active ephemeral child `c_eph` with Class 1 (`running`) and Class 2 (`queued`) delegations
                json!({
                    "id": "conversation:c_eph",
                    "value": {
                        "conversationId": "c_eph",
                        "parentId": "main",
                        "depth": 1,
                        "remainingDepth": 0,
                        "profileKey": "ephem",
                        "retention": "ephemeral",
                        "lifecycle": "active",
                        "activeTurnId": "turn_eph",
                        "activeBranchId": "main",
                        "toolPool": {"mode": "locked", "tools": []},
                        "activeBinding": {"model": "prov/fast", "allowAskUser": false, "loadedSkills": []},
                        "stagedEvents": [],
                        "messageCount": 0,
                        "createdAt": stamp,
                        "updatedAt": stamp
                    }
                }),
                json!({"id": "conv:c_eph:turn:turn_eph", "value": {"turnId": "turn_eph", "conversationId": "c_eph", "requestId": "req_e", "status": "running", "createdAt": stamp}}),
                json!({"id": "delegation:d_class1", "value": {"delegationRef": "d_class1", "kind": "spawn", "delegatorConversationId": "main", "delegatorTurnId": "turn_main", "targetConversationId": "c_eph", "targetTurnId": "turn_eph", "status": "running", "createdAt": stamp, "settledAt": null, "pauseReason": null, "outcome": null, "deliveredToDelegator": false, "observedByDelegator": false}}),
                json!({"id": "delegation:d_class2", "value": {"delegationRef": "d_class2", "kind": "delegate", "delegatorConversationId": "main", "delegatorTurnId": "turn_main", "targetConversationId": "c_eph", "targetTurnId": null, "status": "queued", "createdAt": stamp, "settledAt": null, "pauseReason": null, "outcome": null, "deliveredToDelegator": false, "observedByDelegator": false}}),
                // Class 4: orphaned `queued` delegation on idle `c_orphan` whose delegator `turn_main` dies during recovery!
                json!({"id": "delegation:d_class4", "value": {"delegationRef": "d_class4", "kind": "delegate", "delegatorConversationId": "main", "delegatorTurnId": "turn_main", "targetConversationId": "c_orphan", "targetTurnId": null, "status": "queued", "createdAt": stamp, "settledAt": null, "pauseReason": null, "outcome": null, "deliveredToDelegator": false, "observedByDelegator": false}}),
                json!({"id": "conv:c_orphan:pending-directive:deleg_d_class4", "value": {"conversationId": "c_orphan", "requestId": "deleg_d_class4", "control": "followUp", "kind": "delegation", "delegationRef": "d_class4", "prompt": "never launch", "fromConversationId": "main", "fromTurnId": "turn_main", "hasMessage": true, "behaviors": [], "status": "queued", "sequence": 1, "createdAt": stamp}}),
            ],
        );

        let s_rec = srv.open_session("rec-all").await.unwrap();
        s_rec.recover().await.unwrap();
        s_rec.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        // Verify 3 call recovery classifications!
        let facts = s_rec.tool_facts(Some("main"), None, None, 0).unwrap();
        let f_nd = facts.iter().find(|f| f["callRef"] == "cr_nodisp").unwrap();
        assert_eq!(f_nd["status"], json!("not-executed"));
        assert_eq!(f_nd["error"]["code"], json!("not-executed"));
        assert!(f_nd.get("effectUncertain").is_none());

        let f_sf = facts.iter().find(|f| f["callRef"] == "cr_safe").unwrap();
        assert_eq!(f_sf["status"], json!("failed"));
        assert_eq!(f_sf["error"]["code"], json!("interrupted-by-crash"));
        assert!(f_sf.get("effectUncertain").is_none());

        let f_us = facts.iter().find(|f| f["callRef"] == "cr_unsafe").unwrap();
        assert_eq!(f_us["status"], json!("failed"));
        assert_eq!(f_us["error"]["code"], json!("interrupted-unknown"));
        assert_eq!(f_us["effectUncertain"], json!(true));

        // Verify persistent `main` materialized `stagedEvents` & cleared `stagedEvents == []`!
        let m_rec = s_rec.conversation("main").unwrap().record().unwrap();
        assert_eq!(m_rec["lifecycle"], json!("idle"));
        assert_eq!(m_rec["stagedEvents"], json!([]));
        assert!(s_rec.messages(Some("main")).unwrap().iter().any(|m| {
            m["role"] == "event"
                && m["event"] == "conversation_consulted"
                && m["content"] == "recovered-staged"
        }));

        // Verify `c_orphan` launched ZERO phantom turns!
        assert!(s_rec.turns(Some("c_orphan")).unwrap().is_empty());

        // Inspect journal to verify attempt status == `failed` and delegation statuses (`failed`, `closed`, `cancelled`)!
        s_rec.close().await;
        let raw_after = fs::read_to_string(&jpath).unwrap();
        let mut latest_by_id = std::collections::HashMap::<String, Value>::new();
        for line in raw_after.lines() {
            if let Ok(v) = serde_json::from_str::<Value>(line) {
                for ch in v["changes"].as_array().into_iter().flatten() {
                    if let Some(id) = ch["id"].as_str() {
                        latest_by_id.insert(id.to_owned(), ch["value"].clone());
                    }
                }
            }
        }
        assert_eq!(latest_by_id["attempt:req_pend:1"]["status"], json!("failed"));
        assert_eq!(
            latest_by_id["attempt:req_pend:1"]["error"]["code"],
            json!("interrupted-by-crash")
        );
        assert_eq!(latest_by_id["delegation:d_class1"]["status"], json!("failed"));
        assert_eq!(latest_by_id["delegation:d_class2"]["status"], json!("closed"));
        assert_eq!(latest_by_id["delegation:d_class4"]["status"], json!("cancelled"));
        assert_eq!(
            latest_by_id["conv:c_orphan:pending-directive:deleg_d_class4"]["status"],
            json!("cancelled")
        );

        srv.close().await;
    }
}
