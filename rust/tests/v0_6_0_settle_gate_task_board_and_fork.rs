//! v0.6.0 integration & adversarial tests:
//! 1. Public `DefaultProtocol` decorator + 4-callback `conversation_metadata` parity + `[P1-1]` `resolve_spawn`
//! 2. Universal `CompletionGate` settle policy (`on_before_settle`, `settle_presets`, `max_settle_bounces`, `probe`, `[P1-3]`, `[P2-1]`, `[P2-R2-1]`)
//! 3. Optional per-conversation `TaskBoard` (`initial_tasks`, `[P2-2]`, Lane 1 co-dispatch, visibility, `require_clean_on_settle`, `rewind`, `[P0-1]` Anthropic thinking + Breakpoint 3)
//! 4. Storage-layer `AgentServer::fork_session` (quiescent & historical `point_id`, dead-branch stripping, `[P1-2]` open/closed `Paused` busy check & referenced-only artifacts)

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, ApprovalDecision, ApprovalPolicy, CompactionOptions, CompletionPolicy,
    ContextOptions, CreateConversationOptions, CreateSessionOptions, DefaultProtocol,
    DelegationOptions, DirectiveOptions, ForkSessionOptions, HumanInteractionOptions, ModelStream,
    ProfileOptions, Protocol, Result, RetentionPolicy, SettleDecision, SettleProbeOptions,
    SpawnResolution, SpawnResolveContext, TaskBoardConfig, TaskBoardVisibility, ToolOptions,
    ToolSchedulingOptions, TurnSettleContext, ValidationVerdict, create_agent_server,
    define_profile, define_tool,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

use common::{MockProtocol, default_provider, err_code, text_reply, tool_reply};

async fn spawn_mock_sse_server(
    handler: impl Fn(String, String) -> String + Send + Sync + 'static,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);
    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let h = Arc::clone(&handler);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 8192];
                let mut header_end = None;
                let mut content_len = 0usize;
                loop {
                    let Ok(n) = stream.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none()
                        && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        let end = pos + 4;
                        header_end = Some(end);
                        let hdr_str = String::from_utf8_lossy(&buf[..end]);
                        for line in hdr_str.lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.trim().eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse::<usize>().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(end) = header_end
                        && buf.len() >= end + content_len
                    {
                        break;
                    }
                }
                let Some(end) = header_end else {
                    return;
                };
                let headers = String::from_utf8_lossy(&buf[..end]).into_owned();
                let body = String::from_utf8_lossy(&buf[end..end + content_len]).into_owned();
                let sse = h(headers, body);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                    sse.len(),
                    sse
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    (format!("http://{addr}"), handle)
}

#[tokio::test]
async fn default_protocol_decorator_4_callback_metadata_and_p1_1_spawn_metadata_safety() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Live SSE mock server wrapped via `DefaultProtocol` decorator!
    let (base_url, sse_task) = spawn_mock_sse_server(|_hdrs, body| {
        let parsed: Value = serde_json::from_str(&body).unwrap();
        let non_sys = serde_json::to_string(
            parsed["messages"]
                .as_array()
                .map(|a| &a[1..])
                .unwrap_or(&[]),
        )
        .unwrap();
        if non_sys.contains("test-4-callbacks") && !non_sys.contains("\"role\":\"tool\"") {
            concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"tc_1\",\"type\":\"function\",\"function\":{\"name\":\"gated_op\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
                "data: [DONE]\n\n"
            )
            .to_owned()
        } else if !non_sys.contains("submit_turn_output") {
            concat!(
                "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"tc_out\",\"type\":\"function\",\"function\":{\"name\":\"submit_turn_output\",\"arguments\":\"{\\\"ok\\\":true}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n",
                "data: [DONE]\n\n"
            )
            .to_owned()
        } else {
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n".to_owned()
        }
    })
    .await;

    struct TracingProtocol {
        seen_models: Arc<Mutex<Vec<String>>>,
        inner: DefaultProtocol,
    }
    #[async_trait]
    impl Protocol for TracingProtocol {
        async fn stream(&self, request: Value) -> Result<ModelStream> {
            self.seen_models.lock().unwrap().push(
                request["payload"]["model"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
            );
            self.inner.stream(request).await
        }
    }

    let seen_models = Arc::new(Mutex::new(Vec::new()));
    let seen_callbacks: Arc<Mutex<Vec<(String, Option<Value>)>>> = Arc::new(Mutex::new(Vec::new()));

    let cb_tool = Arc::clone(&seen_callbacks);
    let cb_appr = Arc::clone(&seen_callbacks);
    let cb_val = Arc::clone(&seen_callbacks);
    let cb_settle = Arc::clone(&seen_callbacks);

    let mut t_opts = ToolOptions::new(
        "gated_op",
        "Tool with dynamic approval",
        json!({"type": "object"}),
        Arc::new(move |_, ctx| {
            let cb = Arc::clone(&cb_tool);
            Box::pin(async move {
                cb.lock()
                    .unwrap()
                    .push(("tool".into(), ctx.conversation_metadata));
                Ok(json!({"ran": true}))
            })
        }),
    );
    t_opts.approval_policy = Some(ApprovalPolicy::Dynamic(Arc::new(move |_, ctx| {
        let cb = Arc::clone(&cb_appr);
        Box::pin(async move {
            cb.lock()
                .unwrap()
                .push(("approval".into(), ctx.conversation_metadata));
            ApprovalDecision::Allow
        })
    })));
    let gated_tool = define_tool(t_opts).unwrap();

    let mut p_main = ProfileOptions::new("main", "4-callback parity", "live/fast");
    p_main.tools = vec!["gated_op".into()];
    p_main.completion = CompletionPolicy::Strict {
        output_schema: json!({"type": "object", "required": ["ok"], "properties": {"ok": {"type": "boolean"}}}),
        validate: Some(Arc::new(move |cand, ctx| {
            let cb = Arc::clone(&cb_val);
            Box::pin(async move {
                cb.lock()
                    .unwrap()
                    .push(("validate".into(), ctx.conversation_metadata));
                ValidationVerdict::Accepted {
                    normalized_output: Some(cand),
                }
            })
        })),
    };
    p_main.on_before_settle = Some(Arc::new(move |ctx| {
        let cb = Arc::clone(&cb_settle);
        Box::pin(async move {
            cb.lock()
                .unwrap()
                .push(("settle".into(), ctx.conversation_metadata));
            Ok(SettleDecision::Settle {
                normalized_output: None,
            })
        })
    }));

    let live_prov = json!({
        "id": "live",
        "type": "chat-completions",
        "baseUrl": format!("{base_url}/v1"),
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_000}],
    });

    let mut srv_opts = AgentServerOptions::new(
        dir.path().join("d1"),
        vec![define_profile(p_main).unwrap()],
        vec![live_prov],
    );
    srv_opts.registered_tools = vec![gated_tool];
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-test".into()) })));
    srv_opts.protocol = Some(Arc::new(TracingProtocol {
        seen_models: Arc::clone(&seen_models),
        inner: DefaultProtocol::new(),
    }));

    let srv = create_agent_server(srv_opts).unwrap();
    let expected_meta = json!({"tenant": "acme", "sandboxId": "sbx-42"});
    let mut cs = CreateSessionOptions::new("main");
    cs.metadata = Some(expected_meta.clone());
    let sess = srv.create_session(cs).await.unwrap();

    sess.submit("test-4-callbacks", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert_eq!(seen_models.lock().unwrap().as_slice(), &["fast", "fast"]);
    let callbacks = seen_callbacks.lock().unwrap().clone();
    assert_eq!(
        callbacks,
        vec![
            ("approval".to_owned(), Some(expected_meta.clone())),
            ("tool".to_owned(), Some(expected_meta.clone())),
            ("validate".to_owned(), Some(expected_meta.clone())),
            ("settle".to_owned(), Some(expected_meta)),
        ]
    );
    sess.close().await;
    srv.close().await;
    sse_task.abort();

    // 2. `[P1-1]` Two-phase short-lock `resolve_spawn` reservation, non-blocking reads, & cancel cleanup!
    let hook_entered = Arc::new(Notify::new());
    let hook_release = Arc::new(Notify::new());
    let he_c = Arc::clone(&hook_entered);
    let hr_c = Arc::clone(&hook_release);
    let hook_calls = Arc::new(AtomicUsize::new(0));
    let hc_c = Arc::clone(&hook_calls);

    let mut p_root = ProfileOptions::new("root", "Root supervisor", "prov/fast");
    p_root.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 1,
        max_active_children: 1,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let p_worker = ProfileOptions::new("worker", "Child worker", "prov/fast");

    let step = Arc::new(AtomicUsize::new(0));
    let step_c = Arc::clone(&step);
    let proto2 = MockProtocol::from_fn(move |req| {
        let sys = req["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        if sys.contains("Child worker") {
            return Ok(text_reply("worker-ok"));
        }
        let n = step_c.fetch_add(1, Ordering::SeqCst);
        match n {
            // Turn 1: slow spawn that will be cancelled while `resolve_spawn` is parked!
            0 => Ok(tool_reply(vec![json!({
                "id": "sp_park",
                "name": "conversation_spawn",
                "arguments": "{\"profileId\":\"worker\",\"conversationId\":\"c_parked\",\"prompt\":\"work\"}"
            })])),
            // Turn 2: Confused Deputy model-supplied `metadata`, then valid `c_parked` (proving reservation released!), then `c_strip` (`None`)!
            1 => Ok(tool_reply(vec![json!({
                "id": "sp_forged",
                "name": "conversation_spawn",
                "arguments": "{\"profileId\":\"worker\",\"conversationId\":\"c_bad\",\"prompt\":\"work\",\"metadata\":{\"evil\":true}}"
            })])),
            2 => Ok(tool_reply(vec![json!({
                "id": "sp_custom",
                "name": "conversation_spawn",
                "arguments": "{\"profileId\":\"worker\",\"conversationId\":\"c_parked\",\"prompt\":\"work\"}"
            })])),
            _ => Ok(text_reply("root-done")),
        }
    });

    let mut srv2_opts = AgentServerOptions::new(
        dir.path().join("d2"),
        vec![
            define_profile(p_root).unwrap(),
            define_profile(p_worker).unwrap(),
        ],
        vec![default_provider()],
    );
    srv2_opts.protocol = Some(proto2);
    srv2_opts.resolve_spawn = Some(Arc::new(move |ctx: SpawnResolveContext| {
        let he = Arc::clone(&he_c);
        let hr = Arc::clone(&hr_c);
        let hc = Arc::clone(&hc_c);
        Box::pin(async move {
            let call_no = hc.fetch_add(1, Ordering::SeqCst);
            assert_eq!(ctx.parent_conversation_id, "main");
            assert_eq!(ctx.parent_metadata, Some(json!({"parentTag": "p1"})));
            if call_no == 0 {
                he.notify_waiters();
                hr.notified().await;
                return Ok(Some(
                    SpawnResolution::new().with_metadata(json!({"childTag": "never-committed"})),
                ));
            }
            // Second valid spawn explicitly clears inherited metadata!
            Ok(Some(SpawnResolution::new().clear_metadata()))
        })
    }));

    let srv2 = create_agent_server(srv2_opts).unwrap();
    let mut cs2 = CreateSessionOptions::new("root");
    cs2.metadata = Some(json!({"parentTag": "p1"}));
    let sess2 = srv2.create_session(cs2).await.unwrap();

    sess2.submit("turn 1", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), hook_entered.notified())
        .await
        .unwrap();

    // `[P1-1]`: While `resolve_spawn` is parked awaiting `hook_release`, `Session::with_state` MUST NOT be held!
    let view_now = tokio::time::timeout(Duration::from_millis(200), async { sess2.view() })
        .await
        .expect("Session::view() must not block while resolve_spawn is parked")
        .unwrap();
    assert_eq!(view_now["conversations"].as_array().unwrap().len(), 1);

    // Duplicate ID reservation (`c_parked`) -> `409 conversation-already-exists`!
    let mut dup_opts = CreateConversationOptions::new("worker");
    dup_opts.conversation_id = Some("c_parked".into());
    assert_eq!(
        err_code(sess2.conversations().create(dup_opts).await.unwrap_err()),
        "conversation-already-exists"
    );

    // Parent active-child slot reservation (`max_active_children = 1`) -> `409 max-active-children`!
    let mut slot_opts = CreateConversationOptions::new("worker");
    slot_opts.parent_id = Some("main".into());
    slot_opts.conversation_id = Some("c_other".into());
    assert_eq!(
        err_code(sess2.conversations().create(slot_opts).await.unwrap_err()),
        "max-active-children"
    );

    // Cancel parent while `resolve_spawn` is parked -> ZERO orphan child created AND slot released!
    sess2
        .cancel_conversation("main", true, None)
        .await
        .unwrap();
    hook_release.notify_waiters();
    assert!(sess2.conversations().get("c_parked").unwrap().is_none());

    // Turn 2: Confused Deputy rejected (`invalid-arguments`, hook NOT invoked for it), then `c_parked` succeeds with stripped metadata!
    sess2.submit("turn 2", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(hook_calls.load(Ordering::SeqCst), 2);
    let bad_fact = sess2
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["callId"] == "sp_forged" || f["error"]["code"] == "invalid-arguments");
    assert!(bad_fact.is_some());
    let child_rec = sess2.conversation("c_parked").unwrap().record().unwrap();
    assert!(child_rec.get("metadata").is_none());

    sess2.close().await;
    srv2.close().await;
}

#[tokio::test]
async fn completion_gate_settle_policy_probe_timeout_abort_host_pause_rehydrate_and_cancel_note() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Open mode: `Continue` bounce (synthetic pair, zero fake user, never wakes observe early) -> `probe()` -> `Settle { normalized_output }` + cold reopen!
    let probe_snapshots: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let ps_c = Arc::clone(&probe_snapshots);

    let mut p_worker = ProfileOptions::new("worker", "Worker with settle gate", "prov/fast");
    p_worker.max_settle_bounces = Some(2);
    p_worker.on_before_settle = Some(Arc::new(move |ctx: TurnSettleContext| {
        let ps = Arc::clone(&ps_c);
        Box::pin(async move {
            if ctx.bounce_count == 0 {
                return Ok(SettleDecision::Continue {
                    feedback: "Include explicit citation [1].".into(),
                    source: Some("citation-checker".into()),
                });
            }
            let mut pr_opts = SettleProbeOptions::new("Verify citation [1] in candidate");
            pr_opts.output_schema = Some(json!({
                "type": "object",
                "required": ["verified"],
                "properties": {"verified": {"type": "boolean"}},
            }));
            let pr = ctx.probe(pr_opts).await?;
            ps.lock().unwrap().push(pr.output.clone());
            assert_eq!(pr.output, json!({"verified": true}));
            Ok(SettleDecision::Settle {
                normalized_output: Some(json!("FINAL: draft v2 [1]")),
            })
        })
    }));

    let mut p_root = ProfileOptions::new("root", "Root observer", "prov/fast");
    p_root.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 1,
        max_active_children: 2,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let bounce_entered = Arc::new(Notify::new());
    let be_c = Arc::clone(&bounce_entered);
    let worker_step = Arc::new(AtomicUsize::new(0));
    let ws_c = Arc::clone(&worker_step);
    let root_step = Arc::new(AtomicUsize::new(0));
    let rs_c = Arc::clone(&root_step);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or_default();
        let last = msgs.last().unwrap();
        if last["content"]
            .as_str()
            .is_some_and(|s| s.contains("Verify citation [1]"))
        {
            // Verify 100% KV-cache parity on `ctx.probe()`: tools preserved with `toolChoice: "none"`
            // AND uncommitted/current candidate assistant message ("draft v2 [1]") is visible in prefix!
            let all_txt = serde_json::to_string(msgs).unwrap();
            assert!(all_txt.contains("draft v2 [1]"));
            return Ok(text_reply("{\"verified\":true}"));
        }
        if sys.contains("Worker with settle gate") {
            let n = ws_c.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                be_c.notify_waiters();
                return Ok(text_reply("draft v1 missing ref"));
            }
            // Must contain paired `synthetic: true` `completion_settle_feedback` and ZERO fake `role: "user"` after initial prompt!
            let user_count = msgs.iter().filter(|m| m["role"] == "user").count();
            assert_eq!(user_count, 1, "NEVER inject fake role: user on settle Continue!");
            let has_syn = msgs.iter().any(|m| {
                m["role"] == "assistant"
                    && m["synthetic"] == json!(true)
                    && m["toolCalls"][0]["name"] == "completion_settle_feedback"
            });
            assert!(has_syn);
            return Ok(text_reply("draft v2 [1]"));
        }
        let rn = rs_c.fetch_add(1, Ordering::SeqCst);
        if rn == 0 {
            return Ok(tool_reply(vec![json!({
                "id": "obs_w",
                "name": "conversation_observe",
                "arguments": "{\"conversationIds\":[\"w1\"],\"wait\":true,\"timeoutMs\":5000}"
            })]));
        }
        Ok(text_reply("root-observed-settled"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path().join("s1"),
        vec![
            define_profile(p_root.clone()).unwrap(),
            define_profile(p_worker.clone()).unwrap(),
        ],
        vec![default_provider()],
    );
    s_opts.protocol = Some(proto);
    let srv = create_agent_server(s_opts).unwrap();
    let mut cs = CreateSessionOptions::new("root");
    cs.session_id = Some("settle-s1".into());
    let sess = srv.create_session(cs).await.unwrap();

    let mut w_opts = CreateConversationOptions::new("worker");
    w_opts.parent_id = Some("main".into());
    w_opts.conversation_id = Some("w1".into());
    let w1 = sess.conversations().create(w_opts).await.unwrap();

    let mut watch_w1 = sess.watch(Some("w1")).unwrap();
    let _ = watch_w1.next().await;

    w1.submit("write report", None).await.unwrap();
    sess.submit("observe child", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let w_turns = w1.turns().unwrap();
    assert_eq!(w_turns.len(), 1);
    assert_eq!(w_turns[0]["output"], json!("FINAL: draft v2 [1]"));
    assert_eq!(w_turns[0]["outputKind"], json!("reply"));
    assert!(
        w_turns[0].get("responseRef").is_none(),
        "normalized_output != raw reply text MUST omit responseRef so cold reopen succeeds!"
    );

    // Parent `conversation_observe(wait=true)` MUST have woken ONLY after final settle ("FINAL: draft v2 [1]")!
    let obs_fact = &sess.tool_facts(Some("main"), None, None, 0).unwrap()[0];
    let obs_val = sess
        .tool_value(obs_fact["callRef"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(
        obs_val["conversations"][0]["lastOutput"],
        json!("FINAL: draft v2 [1]")
    );

    // Exactly ONE `turn_completed` event emitted on `w1`!
    let mut completed_events = Vec::new();
    while let Ok(Some(Ok(ev))) =
        tokio::time::timeout(Duration::from_millis(50), watch_w1.next()).await
    {
        if ev["type"] == "turn_completed" {
            completed_events.push(ev);
        }
    }
    assert_eq!(completed_events.len(), 1);
    assert_eq!(completed_events[0]["outputKind"], json!("reply"));

    // Cold reopen must succeed cleanly without `corrupt-session`!
    sess.close().await;
    let reopened = srv.open_session("settle-s1").await.unwrap();
    assert_eq!(
        reopened
            .conversation("w1")
            .unwrap()
            .turns()
            .unwrap()[0]["output"],
        json!("FINAL: draft v2 [1]")
    );
    reopened.close().await;
    srv.close().await;

    // 2. `[P2-1]` + `[P2-R2-1]`: Strict mode `submit_turn_output` -> `Pause { reason }` -> `settlePolicy: null` steer rehydrates in 0 model calls!
    //    AND cancelling an already-`Paused(host_pause)` conversation clears `pauseNote` on record & WatchStream!
    let mut presets: BTreeMap<String, solaris_agent::SettlePolicyFn> = BTreeMap::new();
    presets.insert(
        "gate_hold".to_owned(),
        Arc::new(|_ctx: TurnSettleContext| {
            Box::pin(async {
                Ok(SettleDecision::Pause {
                    reason: Some("Awaiting human sign-off".into()),
                })
            })
        }),
    );
    let mut p_strict = ProfileOptions::new("strict_p", "Strict with presets", "prov/fast");
    p_strict.completion = CompletionPolicy::Strict {
        output_schema: json!({
            "type": "object",
            "required": ["verdict"],
            "properties": {"verdict": {"type": "string"}},
        }),
        validate: None,
    };
    p_strict.on_before_settle = presets.get("gate_hold").cloned();
    p_strict.settle_presets = presets;

    let strict_proto = MockProtocol::from_fn(|_req| {
        Ok(tool_reply(vec![json!({
            "id": "sub_1",
            "name": "submit_turn_output",
            "arguments": "{\"verdict\":\"APPROVED\"}"
        })]))
    });
    let mut s2_opts = AgentServerOptions::new(
        dir.path().join("s2"),
        vec![define_profile(p_strict).unwrap()],
        vec![default_provider()],
    );
    s2_opts.protocol = Some(Arc::clone(&strict_proto) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(s2_opts).unwrap();
    let sess2 = srv2
        .create_session(CreateSessionOptions::new("strict_p"))
        .await
        .unwrap();

    // Unknown preset rejected at Stage 2 preflight (`400 invalid-settle-preset`)!
    let bad_dir = sess2
        .directive(
            "steer",
            vec![json!({"type": "settlePolicy", "preset": "nonexistent"})],
            DirectiveOptions::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(bad_dir.code, "invalid-settle-preset");

    let mut watch2 = sess2.watch(Some("main")).unwrap();
    let _ = watch2.next().await;

    sess2.submit("produce verdict", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(strict_proto.call_count(), 1);
    let act_paused = sess2.activity(None).unwrap();
    assert_eq!(act_paused["lifecycle"], json!("paused"));
    assert_eq!(act_paused["pauseReason"], json!("host_pause"));
    assert_eq!(act_paused["pauseNote"], json!("Awaiting human sign-off"));

    // `[P2-1]`: Switch `settlePolicy` to `null` via `steer` (no user message) -> rehydrates `submit_turn_output` and settles in ZERO extra model calls!
    sess2
        .directive(
            "steer",
            vec![json!({"type": "settlePolicy", "preset": Value::Null})],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        strict_proto.call_count(),
        1,
        "[P2-1]: Resume after accepted submit_turn_output MUST NOT re-sample model!"
    );
    let t_done = sess2.turns(None).unwrap();
    assert_eq!(t_done[0]["status"], json!("completed"));
    assert_eq!(t_done[0]["output"], json!({"verdict": "APPROVED"}));
    assert_eq!(t_done[0]["outputKind"], json!("contract"));
    assert!(sess2.activity(None).unwrap().get("pauseNote").is_none());

    // `[P2-R2-1]`: Re-enable `"gate_hold"`, pause again, then `cancel` while `Paused(host_pause)` -> `pauseNote` MUST be cleared!
    sess2
        .directive(
            "followUp",
            vec![
                json!({"type": "settlePolicy", "preset": "gate_hold"}),
                json!({"type": "message", "content": "second verdict"}),
            ],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess2.conversation("main").unwrap().record().unwrap()["pauseNote"],
        json!("Awaiting human sign-off")
    );

    sess2
        .cancel_conversation("main", true, None)
        .await
        .unwrap();
    let rec_after_cancel = sess2.conversation("main").unwrap().record().unwrap();
    assert_eq!(rec_after_cancel["lifecycle"], json!("idle"));
    assert!(rec_after_cancel.get("pauseReason").is_none());
    assert!(
        rec_after_cancel.get("pauseNote").is_none(),
        "[P2-R2-1]: cancel on Paused(host_pause) MUST clear pauseNote!"
    );

    let mut saw_paused_with_note = false;
    let mut last_state_ev = Value::Null;
    while let Ok(Some(Ok(ev))) =
        tokio::time::timeout(Duration::from_millis(50), watch2.next()).await
    {
        if ev["type"] == "conversation_state" {
            if ev.get("pauseNote") == Some(&json!("Awaiting human sign-off")) {
                saw_paused_with_note = true;
            }
            last_state_ev = ev;
        }
    }
    assert!(saw_paused_with_note);
    assert_eq!(last_state_ev["lifecycle"], json!("idle"));
    assert!(last_state_ev.get("pauseNote").is_none());

    sess2.close().await;
    srv2.close().await;

    // 3. `[P1-3]`: `turnDurationMs` expiry during `on_before_settle` immediately cancels an in-flight `ctx.probe()`!
    let probe_cancelled = Arc::new(Notify::new());

    struct HangingProbeProtocol {
        probe_cancelled: Arc<Notify>,
    }
    #[async_trait]
    impl Protocol for HangingProbeProtocol {
        async fn stream(&self, req: Value) -> Result<ModelStream> {
            let last_txt = req["payload"]["messages"]
                .as_array()
                .and_then(|a| a.last())
                .and_then(|m| m["content"].as_str())
                .unwrap_or_default()
                .to_owned();
            if last_txt.contains("SLOW_PROBE") {
                let pc = Arc::clone(&self.probe_cancelled);
                struct DropSignal(Arc<Notify>);
                impl Drop for DropSignal {
                    fn drop(&mut self) {
                        self.0.notify_waiters();
                    }
                }
                let guard = DropSignal(pc);
                return Ok(Box::pin(async_stream::stream! {
                    let _keep = guard;
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    yield Ok(json!({"type": "result", "text": "never", "stop": "stop"}));
                }));
            }
            Ok(Box::pin(futures_util::stream::once(async {
                Ok(json!({"type": "result", "text": "candidate", "stop": "stop", "usage": {"input": 5, "output": 5}}))
            })))
        }
    }

    let mut p_timeout = ProfileOptions::new("tp", "Timeout probe", "prov/fast");
    p_timeout.limits.turn_duration_ms = Some(120);
    p_timeout.on_before_settle = Some(Arc::new(|ctx: TurnSettleContext| {
        Box::pin(async move {
            let _ = ctx.probe(SettleProbeOptions::new("SLOW_PROBE")).await?;
            Ok(SettleDecision::Settle {
                normalized_output: None,
            })
        })
    }));

    let mut s3_opts = AgentServerOptions::new(
        dir.path().join("s3"),
        vec![define_profile(p_timeout).unwrap()],
        vec![default_provider()],
    );
    s3_opts.protocol = Some(Arc::new(HangingProbeProtocol {
        probe_cancelled: Arc::clone(&probe_cancelled),
    }));
    let srv3 = create_agent_server(s3_opts).unwrap();
    let sess3 = srv3
        .create_session(CreateSessionOptions::new("tp"))
        .await
        .unwrap();
    sess3.submit("trigger timeout", None, None).await.unwrap();

    // Probe stream MUST be dropped immediately on `turnDurationMs` expiry (well under 2s, not 60s)!
    tokio::time::timeout(Duration::from_secs(2), probe_cancelled.notified())
        .await
        .expect("[P1-3]: In-flight ctx.probe() MUST abort immediately when turnDurationMs expires!");
    sess3.when_idle(Some(Duration::from_secs(2))).await.unwrap();
    let failed_turn = &sess3.turns(None).unwrap()[0];
    assert_eq!(failed_turn["status"], json!("failed"));
    assert_eq!(failed_turn["code"], json!("turn-duration-exceeded"));

    sess3.close().await;
    srv3.close().await;
}

#[tokio::test]
async fn task_board_lifecycle_visibility_rewind_p2_2_and_p0_1_anthropic_thinking_cache() {
    let dir = tempfile::tempdir().unwrap();

    // 1. `[P2-2]`: Disabled `task_board` has ZERO system/tool overhead AND rejects non-empty `initial_tasks` (`400 invalid-input`)!
    let p_disabled = ProfileOptions::new("no_tb", "No task board", "prov/fast");
    let cap_disabled = MockProtocol::from_fn(|req| {
        let sys = req["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        assert!(!sys.contains("<task_board_guidance>"));
        let tools_str = req["payload"]
            .get("tools")
            .map(Value::to_string)
            .unwrap_or_default();
        assert!(!tools_str.contains("task_board"));
        Ok(text_reply("clean"))
    });
    let mut sd_opts = AgentServerOptions::new(
        dir.path().join("tb_off"),
        vec![define_profile(p_disabled).unwrap()],
        vec![default_provider()],
    );
    sd_opts.protocol = Some(cap_disabled);
    let srv_off = create_agent_server(sd_opts).unwrap();

    let mut bad_cs = CreateSessionOptions::new("no_tb");
    bad_cs.initial_tasks = Some(vec![json!({"title": "Not allowed"})]);
    assert_eq!(
        err_code(srv_off.create_session(bad_cs).await.unwrap_err()),
        "invalid-input"
    );
    let sess_off = srv_off
        .create_session(CreateSessionOptions::new("no_tb"))
        .await
        .unwrap();
    let mut bad_cc = CreateConversationOptions::new("no_tb");
    bad_cc.initial_tasks = Some(vec![json!({"title": "Not allowed"})]);
    assert_eq!(
        err_code(sess_off.conversations().create(bad_cc).await.unwrap_err()),
        "invalid-input"
    );
    sess_off.submit("hi", None, None).await.unwrap();
    sess_off
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    assert!(sess_off.task_board(None).unwrap().is_none());
    sess_off.close().await;
    srv_off.close().await;

    // 2. Full `TaskBoard`: `initial_tasks` + `[P2-2]` combined `initial` + `stale` notice, Lane 1 zero-slot co-dispatch,
    //    `require_clean_on_settle` once-per-`rev`, `WatchStream` `task_board` events, visibility (`SelfOnly` / `Ancestors`), and `rewind`!
    let noop_tool = define_tool(ToolOptions::new(
        "work_op",
        "Domain work tool",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    ))
    .unwrap();

    let mut p_root = ProfileOptions::new("root", "Root planner", "prov/fast");
    p_root.tools = vec!["work_op".into()];
    p_root.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(1),
        serial_tools: vec![],
    });
    p_root.task_board = Some(TaskBoardConfig {
        visibility: TaskBoardVisibility::Ancestors,
        stale_steps_reminder: 2,
        require_clean_on_settle: true,
        max_items: 10,
    });
    p_root.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["self_child".into()],
        max_depth: 1,
        max_active_children: 2,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_self_child = ProfileOptions::new("self_child", "Private board child", "prov/fast");
    p_self_child.task_board = Some(TaskBoardConfig {
        visibility: TaskBoardVisibility::SelfOnly,
        stale_steps_reminder: 4,
        require_clean_on_settle: false,
        max_items: 10,
    });
    p_self_child.delegation = Some(DelegationOptions {
        allowed_profiles: vec![],
        max_depth: 0,
        max_active_children: 0,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let step = Arc::new(AtomicUsize::new(0));
    let step_c = Arc::clone(&step);
    let saw_combined_init_stale = Arc::new(AtomicUsize::new(0));
    let sc_c = Arc::clone(&saw_combined_init_stale);

    let tb_proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or_default();
        // Static system prompt MUST NEVER contain dynamic task titles!
        assert!(!sys.contains("Seed task"));

        if sys.contains("Private board child") {
            let has_real_tool_receipt = msgs
                .iter()
                .any(|m| m["role"] == "tool" && m.get("synthetic") != Some(&json!(true)));
            if !has_real_tool_receipt {
                // Child tries to read ancestor `main`'s `Ancestors`-scoped board -> `403 board-access-denied`!
                return Ok(tool_reply(vec![json!({
                    "id": "rd_anc",
                    "name": "task_board",
                    "arguments": "{\"action\":\"read\",\"conversationId\":\"main\"}"
                })]));
            }
            return Ok(text_reply("child-finished"));
        }

        let n = step_c.fetch_add(1, Ordering::SeqCst);
        let tail_txt = msgs.last().unwrap()["content"].as_str().unwrap_or_default();
        match n {
            // Step 0: sees `initial` notice `<task_board rev="1" active="Seed task">`!
            0 => {
                assert!(tail_txt.contains("<task_board rev=\"1\" active=\"Seed task\">"));
                Ok(tool_reply(vec![json!({
                    "id": "w1",
                    "name": "work_op",
                    "arguments": "{}"
                })]))
            }
            // Step 1: 1 tool step elapsed (<2) -> still `initial` only
            1 => Ok(tool_reply(vec![json!({
                "id": "w2",
                "name": "work_op",
                "arguments": "{}"
            })])),
            // Step 2: 2 tool steps elapsed on `initial_tasks` (`lastUpdatedMsgIndex == -1`) -> `[P2-2]` COMBINED `initial` + `stale` XML!
            2 => {
                if tail_txt.contains("<task_board rev=\"1\"")
                    && tail_txt.contains("<task_board_notice reason=\"stale\" rev=\"1\" steps=\"2\"")
                {
                    sc_c.fetch_add(1, Ordering::SeqCst);
                }
                // Try plain reply while `t1` is still `in_progress` -> triggers `require_clean_on_settle` reminder!
                Ok(text_reply("premature finish"))
            }
            // Step 3: Sees `completion_gate_reminder` (`task-board-in-progress`), co-dispatches `task_board(update)` + `work_op` + `task_board(read self_child)`!
            3 => {
                let all_m = serde_json::to_string(msgs).unwrap();
                assert!(all_m.contains("task-board-in-progress"));
                Ok(tool_reply(vec![
                    json!({
                        "id": "tb_u",
                        "name": "task_board",
                        "arguments": "{\"action\":\"update\",\"items\":[{\"id\":\"t1\",\"title\":\"Seed task\",\"status\":\"done\",\"note\":\"verified\"}]}"
                    }),
                    json!({
                        "id": "w3",
                        "name": "work_op",
                        "arguments": "{}"
                    }),
                    json!({
                        "id": "tb_r_priv",
                        "name": "task_board",
                        "arguments": "{\"action\":\"read\",\"conversationId\":\"c_priv\"}"
                    }),
                ]))
            }
            _ => Ok(text_reply("all-clean-done")),
        }
    });

    let mut stb_opts = AgentServerOptions::new(
        dir.path().join("tb_on"),
        vec![
            define_profile(p_root).unwrap(),
            define_profile(p_self_child).unwrap(),
        ],
        vec![default_provider()],
    );
    stb_opts.registered_tools = vec![noop_tool];
    stb_opts.protocol = Some(tb_proto);
    let srv_tb = create_agent_server(stb_opts).unwrap();

    let mut cs_tb = CreateSessionOptions::new("root");
    cs_tb.initial_tasks = Some(vec![json!({
        "title": "Seed task",
        "status": "in_progress"
    })]);
    let sess_tb = srv_tb.create_session(cs_tb).await.unwrap();
    let p0 = sess_tb.safe_points(None).unwrap()[0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        sess_tb.activity(None).unwrap()["activeHeadline"],
        json!("Seed task")
    );

    let mut c_priv_opts = CreateConversationOptions::new("self_child");
    c_priv_opts.parent_id = Some("main".into());
    c_priv_opts.conversation_id = Some("c_priv".into());
    c_priv_opts.initial_tasks = Some(vec![
        json!({"id": "s1", "title": "Secret task", "status": "in_progress"}),
    ]);
    let c_priv = sess_tb.conversations().create(c_priv_opts).await.unwrap();

    let mut watch_tb = sess_tb.watch(Some("main")).unwrap();
    let init_snap = watch_tb.next().await.unwrap().unwrap();
    assert_eq!(init_snap["activeHeadline"], json!("Seed task"));
    assert_eq!(init_snap["taskBoard"]["inProgress"], json!(1));

    // Child tries to read `main` (`Ancestors` visibility) -> `board-access-denied`!
    c_priv.submit("check parent", None).await.unwrap();
    sess_tb.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let child_fact = &sess_tb.tool_facts(Some("c_priv"), None, None, 0).unwrap()[0];
    assert_eq!(child_fact["error"]["code"], json!("board-access-denied"));

    // Run `main` turn -> `[P2-2]` combined notice + `require_clean_on_settle` + `task_board(update)` + `c_priv` (`SelfOnly` -> `board-access-denied`)!
    sess_tb.submit("execute plan", None, None).await.unwrap();
    sess_tb.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(saw_combined_init_stale.load(Ordering::SeqCst), 1);

    let board_now = sess_tb.task_board(None).unwrap().unwrap();
    assert_eq!(board_now["rev"], json!(2));
    assert_eq!(board_now["activeHeadline"], Value::Null);
    assert_eq!(board_now["summary"]["done"], json!(1));

    let priv_read_fact = sess_tb
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["callId"] == "tb_r_priv" || f["error"]["code"] == "board-access-denied");
    assert!(priv_read_fact.is_some());

    let mut saw_board_event = false;
    while let Ok(Some(Ok(ev))) =
        tokio::time::timeout(Duration::from_millis(50), watch_tb.next()).await
    {
        if ev["type"] == "task_board" && ev["rev"] == json!(2) {
            saw_board_event = true;
        }
    }
    assert!(saw_board_event, "WatchStream MUST emit task_board event!");

    // Rewind back to `p0` -> `conv:main:board` MUST revert to `rev == 1` (`inProgress == 1`), and `c_priv`'s board tombstoned!
    sess_tb.rewind(&p0, None, None).await.unwrap();
    let board_rewound = sess_tb.task_board(None).unwrap().unwrap();
    assert_eq!(board_rewound["rev"], json!(1));
    assert_eq!(board_rewound["summary"]["inProgress"], json!(1));
    assert!(sess_tb.conversations().get("c_priv").unwrap().is_none());

    sess_tb.close().await;
    srv_tb.close().await;

    // 3. `[P0-1]` Adversarial Anthropic Extended Thinking + Breakpoint 3 preservation with `task_board_notice` + Compaction!
    let anth_wire_bodies: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let aw_c = Arc::clone(&anth_wire_bodies);
    let anth_call = Arc::new(AtomicUsize::new(0));
    let ac_c = Arc::clone(&anth_call);

    let (anth_url, anth_task) = spawn_mock_sse_server(move |_hdrs, body| {
        let parsed: Value = serde_json::from_str(&body).unwrap();
        aw_c.lock().unwrap().push(parsed);
        let idx = ac_c.fetch_add(1, Ordering::SeqCst);
        if idx == 0 {
            // Return signed `thinking` + `tool_use(ping)`!
            concat!(
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":40,\"output_tokens\":1}}}\n\n",
                "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n",
                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"plan step 1\"}}\n\n",
                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"sig_anth_v060\"}}\n\n",
                "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"id\":\"tu_p1\",\"name\":\"ping\",\"input\":{}}}\n\n",
                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{}\"}}\n\n",
                "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
                "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":15}}\n\n",
                "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
            )
            .to_owned()
        } else {
            concat!(
                "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":50,\"output_tokens\":1}}}\n\n",
                "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n",
                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"finishing\"}}\n\n",
                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"sig_anth_v060_2\"}}\n\n",
                "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"anthropic-done\"}}\n\n",
                "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":1}\n\n",
                "event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":10}}\n\n",
                "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
            )
            .to_owned()
        }
    })
    .await;

    let ping_tool = define_tool(ToolOptions::new(
        "ping",
        "Ping tool",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"pong": true})) })),
    ))
    .unwrap();

    let mut p_anth = ProfileOptions::new("anth", "Anthropic thinker", "anth/claude");
    p_anth.models.default_effort = Some("high".into());
    p_anth.tools = vec!["ping".into()];
    p_anth.task_board = Some(TaskBoardConfig {
        visibility: TaskBoardVisibility::Tree,
        stale_steps_reminder: 1,
        require_clean_on_settle: false,
        max_items: 10,
    });

    let anth_prov = json!({
        "id": "anth",
        "type": "anthropic-messages",
        "baseUrl": format!("{anth_url}/v1"),
        "auth": {"scheme": "x-api-key", "credentialRef": "ak"},
        "models": [{
            "id": "claude",
            "contextTokens": 64_000,
            "maxOutputTokens": 8_192,
            "reasoningEfforts": ["low", "medium", "high"],
        }],
    });

    let mut sa_opts = AgentServerOptions::new(
        dir.path().join("anth_p01"),
        vec![define_profile(p_anth).unwrap()],
        vec![anth_prov],
    );
    sa_opts.registered_tools = vec![ping_tool];
    sa_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-anth".into()) })));
    sa_opts.protocol = Some(Arc::new(DefaultProtocol::new()));
    let srv_anth = create_agent_server(sa_opts).unwrap();

    let mut cs_anth = CreateSessionOptions::new("anth");
    cs_anth.initial_tasks = Some(vec![json!({
        "id": "a1",
        "title": "Keep thinking enabled",
        "status": "in_progress"
    })]);
    let sess_anth = srv_anth.create_session(cs_anth).await.unwrap();
    sess_anth.submit("go anthropic", None, None).await.unwrap();
    sess_anth
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();

    let bodies = anth_wire_bodies.lock().unwrap().clone();
    assert_eq!(bodies.len(), 2);

    // Step 2 wire body MUST have:
    // 1. `thinking: { type: "enabled", budget_tokens: ... }` STILL ENABLED despite signed `assistant` + trailing `task_board_notice`!
    // 2. ZERO `task_board_notice` `tool_use` block on wire!
    // 3. Breakpoint 3 `cache_control: {"type": "ephemeral"}` on second-to-last durable message (`messages[len - 2]`)!
    // 4. Folded `<task_board` + `<task_board_notice` text on tail `user` message (`messages[len - 1]`)!
    let step2_body = &bodies[1];
    assert_eq!(step2_body["thinking"]["type"], json!("enabled"));
    let wire_str = step2_body.to_string();
    assert!(
        !wire_str.contains("\"name\":\"task_board_notice\""),
        "[P0-1]: task_board_notice synthetic tool_use MUST NOT appear as an Anthropic assistant message!"
    );
    let wire_msgs = step2_body["messages"].as_array().unwrap();
    assert!(wire_msgs.len() >= 3);
    let second_last = &wire_msgs[wire_msgs.len() - 2];
    assert!(
        second_last["content"]
            .as_array()
            .unwrap()
            .iter()
            .any(|b| b.get("cache_control").is_some()),
        "[P0-1]: Breakpoint 3 cache_control MUST remain on second-to-last durable message!"
    );
    let tail_user = wire_msgs.last().unwrap();
    assert_eq!(tail_user["role"], json!("user"));
    assert!(
        tail_user["content"]
            .to_string()
            .contains("Keep thinking enabled")
    );

    sess_anth.close().await;
    srv_anth.close().await;
    anth_task.abort();
}

#[tokio::test]
async fn fork_session_quiescence_p1_2_paused_historical_point_dead_branch_and_referenced_artifacts() {
    let dir = tempfile::tempdir().unwrap();

    let big_tool = define_tool(ToolOptions::new(
        "emit_blob",
        "Emit >16 KiB tool evidence artifact",
        json!({
            "type": "object",
            "required": ["tag"],
            "properties": {"tag": {"type": "string"}},
        }),
        Arc::new(|args, _| {
            let tag = args["tag"].as_str().unwrap_or("X").to_owned();
            Box::pin(async move { Ok(json!({"blob": format!("{tag}:{}", "B".repeat(20_000))})) })
        }),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Fork test", "prov/fast");
    p_main.tools = vec!["emit_blob".into()];
    p_main.settle_presets.insert(
        "hold".to_owned(),
        Arc::new(|_| {
            Box::pin(async {
                Ok(SettleDecision::Pause {
                    reason: Some("hold-before-fork".into()),
                })
            })
        }),
    );
    p_main.task_board = Some(TaskBoardConfig {
        visibility: TaskBoardVisibility::Tree,
        stale_steps_reminder: 4,
        require_clean_on_settle: false,
        max_items: 10,
    });
    p_main.context = Some(ContextOptions {
        headroom_tokens: Some(1024),
        compaction: Some(CompactionOptions::default()),
        recall_synthesis: None,
        ..Default::default()
    });

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let non_sys = serde_json::to_string(&msgs[1..]).unwrap();
        let last_u = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or_default();
        if last_u == "turn-1" && !non_sys.contains("BLOB_T1") {
            return Ok(tool_reply(vec![
                json!({
                    "id": "tb1",
                    "name": "task_board",
                    "arguments": "{\"action\":\"update\",\"items\":[{\"id\":\"t1\",\"title\":\"Turn 1 task\",\"status\":\"done\"}]}"
                }),
                json!({
                    "id": "b1",
                    "name": "emit_blob",
                    "arguments": "{\"tag\":\"BLOB_T1\"}"
                }),
            ]));
        }
        if last_u == "turn-2-dead" && !non_sys.contains("BLOB_DEAD") {
            return Ok(tool_reply(vec![json!({
                "id": "b_dead",
                "name": "emit_blob",
                "arguments": "{\"tag\":\"BLOB_DEAD\"}"
            })]));
        }
        if last_u == "turn-2-live" && !non_sys.contains("BLOB_LIVE") {
            return Ok(tool_reply(vec![
                json!({
                    "id": "tb2",
                    "name": "task_board",
                    "arguments": "{\"action\":\"update\",\"items\":[{\"id\":\"t1\",\"title\":\"Turn 1 task\",\"status\":\"done\"},{\"id\":\"t2\",\"title\":\"Turn 2 live\",\"status\":\"done\"}]}"
                }),
                json!({
                    "id": "b_live",
                    "name": "emit_blob",
                    "arguments": "{\"tag\":\"BLOB_LIVE\"}"
                }),
            ]));
        }
        Ok(text_reply(&format!("ack:{last_u}")))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![big_tool];
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();

    // Error codes: `session-not-found` (even when `new_session_id == source` `[P2-1]`), `invalid-session-id`
    assert_eq!(
        err_code(
            srv.fork_session("missing-sess", ForkSessionOptions::default())
                .await
                .unwrap_err()
        ),
        "session-not-found"
    );
    assert_eq!(
        err_code(
            srv.fork_session(
                "missing-sess",
                ForkSessionOptions {
                    point_id: None,
                    new_session_id: Some("missing-sess".into()),
                    metadata: None,
                },
            )
            .await
            .unwrap_err()
        ),
        "session-not-found",
        "[P2-1]: Missing source MUST return 404 session-not-found before destination collision!"
    );
    assert_eq!(
        err_code(
            srv.fork_session("../bad", ForkSessionOptions::default())
                .await
                .unwrap_err()
        ),
        "invalid-session-id"
    );

    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("src-sess".into());
    cs.metadata = Some(json!({"env": "prod"}));
    let src = srv.create_session(cs).await.unwrap();
    assert_eq!(
        err_code(
            srv.fork_session(
                "missing-sess",
                ForkSessionOptions {
                    point_id: None,
                    new_session_id: Some("src-sess".into()),
                    metadata: None,
                },
            )
            .await
            .unwrap_err()
        ),
        "session-not-found",
        "[P2-1]: Missing source with existing new_session_id MUST still return 404 session-not-found!"
    );

    // Turn 1 -> safe point `pt_t1` (produces artifact #1: `BLOB_T1`)
    src.submit("turn-1", None, None).await.unwrap();
    src.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let pt_t1 = src.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Turn 2A (dead branch!) -> produces artifact #2: `BLOB_DEAD`, then rewind to `pt_t1`!
    src.submit("turn-2-dead", None, None).await.unwrap();
    src.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let pt_dead = src.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    src.rewind(&pt_t1, None, None).await.unwrap();

    // Turn 2B (live branch!) -> produces artifact #3: `BLOB_LIVE`!
    src.submit("turn-2-live", None, None).await.unwrap();
    src.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let src_art_dir = dir.path().join("sessions").join("src-sess").join("artifacts");
    let src_art_count = fs::read_dir(&src_art_dir).unwrap().count();
    assert_eq!(src_art_count, 3, "Source session holds all 3 historical artifacts");

    // `[P1-2]`: Pause `src` via `settlePolicy: "hold"` -> MUST reject `fork_session(point_id: None)` with `409 session-busy`
    // BOTH when open AND when closed, while ALLOWING `fork_session(point_id: Some(pt_t1))`!
    src.directive(
        "followUp",
        vec![
            json!({"type": "settlePolicy", "preset": "hold"}),
            json!({"type": "message", "content": "after-pause"}),
        ],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    src.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(src.activity(None).unwrap()["lifecycle"], json!("paused"));

    assert_eq!(
        err_code(
            srv.fork_session("src-sess", ForkSessionOptions::default())
                .await
                .unwrap_err()
        ),
        "session-busy",
        "[P1-2]: Open Paused session without pointId MUST reject with 409 session-busy!"
    );

    // Explicit `point_id: Some(pt_t1)` succeeds EVEN WHILE `src` is Paused!
    let fork_t1 = srv
        .fork_session(
            "src-sess",
            ForkSessionOptions {
                point_id: Some(pt_t1.clone()),
                new_session_id: Some("fork-at-t1".into()),
                metadata: Some(json!({"env": "staging-fork"})),
            },
        )
        .await
        .unwrap();
    assert_eq!(fork_t1.session_id(), "fork-at-t1");
    let fork_t1_view = fork_t1.view().unwrap();
    assert_eq!(
        fork_t1_view["metadata"],
        json!({"env": "staging-fork"}),
        "v0.11.0: fork_session(metadata) overrides session:meta.metadata"
    );
    assert_eq!(
        fork_t1_view["conversations"][0]["metadata"],
        json!({"env": "prod"}),
        "v0.11.0: fork_session(metadata) MUST NOT overwrite conversation:main.metadata"
    );
    assert_eq!(fork_t1.turns(None).unwrap().len(), 1);
    assert_eq!(fork_t1.task_board(None).unwrap().unwrap()["rev"], json!(1));
    // `[P1-2]`: `fork-at-t1/artifacts` MUST contain ONLY `BLOB_T1` (1 file, NOT 3)!
    let fork_t1_art_dir = dir.path().join("sessions").join("fork-at-t1").join("artifacts");
    assert_eq!(
        fs::read_dir(&fork_t1_art_dir).unwrap().count(),
        1,
        "[P1-2]: Fork at pt_t1 MUST copy ONLY the 1 referenced artifact, excluding dead & post-point artifacts!"
    );
    let t1_fact = fork_t1
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["name"] == "emit_blob")
        .unwrap();
    let t1_val = fork_t1
        .tool_value(t1_fact["callRef"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert!(t1_val["blob"].as_str().unwrap().starts_with("BLOB_T1:"));

    // Close `src` while still `Paused` -> cold `fork_session(point_id: None)` MUST ALSO reject `409 session-busy`!
    src.close().await;
    assert_eq!(
        err_code(
            srv.fork_session("src-sess", ForkSessionOptions::default())
                .await
                .unwrap_err()
        ),
        "session-busy",
        "[P1-2]: Closed Paused session without pointId MUST reject with 409 session-busy!"
    );

    // Even a safe point on the rewound-away branch (`pt_dead`) can be forked cleanly!
    let fork_dead = srv
        .fork_session(
            "src-sess",
            ForkSessionOptions {
                point_id: Some(pt_dead),
                new_session_id: Some("fork-dead-branch".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(fork_dead.turns(None).unwrap().len(), 2);
    fork_dead.close().await;

    // `[P1-1]`: Reopen `src` after `close()` while `Paused(host_pause)`, clear `settlePolicy` preset ->
    // Turn 3 (`status == "running"` preserved across close!) settles in ZERO extra model calls (3 turns total)!
    let calls_before_cold_resume = proto.call_count();
    let src_reopened = srv.open_session("src-sess").await.unwrap();
    assert_eq!(
        src_reopened.turns(None).unwrap().last().unwrap()["status"],
        json!("running"),
        "[P1-1]: Session::close() MUST preserve parked running TurnRecord on Paused conversations!"
    );
    src_reopened
        .directive(
            "steer",
            vec![json!({"type": "settlePolicy", "preset": Value::Null})],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    src_reopened
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    assert_eq!(
        proto.call_count(),
        calls_before_cold_resume,
        "[P1-1]: Cold-reopened Paused(host_pause) MUST rehydrate candidate and settle in 0 extra model calls!"
    );

    // Unknown `point_id` -> `404 safe-point-not-found`; existing `new_session_id` -> `409 session-already-exists`
    assert_eq!(
        err_code(
            srv.fork_session(
                "src-sess",
                ForkSessionOptions {
                    point_id: Some("pt_nonexistent".into()),
                    new_session_id: None,
                    metadata: None,
                },
            )
            .await
            .unwrap_err()
        ),
        "safe-point-not-found"
    );
    assert_eq!(
        err_code(
            srv.fork_session(
                "src-sess",
                ForkSessionOptions {
                    point_id: None,
                    new_session_id: Some("fork-at-t1".into()),
                    metadata: None,
                },
            )
            .await
            .unwrap_err()
        ),
        "session-already-exists"
    );

    let fork_latest = srv
        .fork_session(
            "src-sess",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("fork-latest".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();
    // `fork-latest` has Turn 1 + Turn 2B + Turn 3 (3 turns total; dead Turn 2A stripped!),
    // `rev == 2`, and ONLY 2 artifacts (`BLOB_T1` + `BLOB_LIVE`)!
    assert_eq!(fork_latest.turns(None).unwrap().len(), 3);
    assert_eq!(
        fork_latest.turns(None).unwrap()[2]["output"],
        json!("ack:after-pause")
    );
    assert!(
        !fork_latest
            .messages(None)
            .unwrap()
            .iter()
            .any(|m| m["content"].as_str() == Some("turn-2-dead")),
        "Dead-branch Turn 2A MUST be stripped from forked session!"
    );
    assert_eq!(
        fork_latest.task_board(None).unwrap().unwrap()["rev"],
        json!(2)
    );
    let fork_latest_art_dir = dir.path().join("sessions").join("fork-latest").join("artifacts");
    assert_eq!(
        fs::read_dir(&fork_latest_art_dir).unwrap().count(),
        2,
        "[P1-2]: Fork of rewound session MUST exclude unreferenced dead-branch BLOB_DEAD artifact!"
    );

    // Independent continuation on `fork_t1` does NOT mutate `src_reopened` or `fork_latest`!
    fork_t1.submit("fork-only-turn", None, None).await.unwrap();
    fork_t1
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    assert_eq!(fork_t1.turns(None).unwrap().len(), 2);
    assert_eq!(src_reopened.turns(None).unwrap().len(), 3);

    fork_t1.close().await;
    fork_latest.close().await;
    src_reopened.close().await;
    srv.close().await;
}

#[tokio::test]
async fn carbon_cross_language_edge_cases_reply_rehydrate_rebind_limits_and_reparent_slot() {
    let dir = tempfile::tempdir().unwrap();

    // 1 & 2. `Open` mode `reply` candidate:
    //   - `Paused(host_pause)` resume (`steer` config-only `settlePolicy: null`) rehydrates committed `assistant` reply
    //     in ZERO extra model calls (never sampling on trailing `role: "assistant"`!)
    //   - In-flight `CompletionGate` preempted by config-only `interrupt([settlePolicy(null)])` preserves candidate
    //     and settles in ZERO extra model calls!
    //   - `compute_task_board_notice` emits ZERO `stale` reminder once `in_progress == 0`!
    let noop_tool = define_tool(ToolOptions::new(
        "ping_step",
        "No-op step tool",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    ))
    .unwrap();

    let gate_entered = Arc::new(Notify::new());
    let ge_c = Arc::clone(&gate_entered);
    let mut presets: BTreeMap<String, solaris_agent::SettlePolicyFn> = BTreeMap::new();
    presets.insert(
        "pause_reply".to_owned(),
        Arc::new(|_| {
            Box::pin(async {
                Ok(SettleDecision::Pause {
                    reason: Some("hold plain reply".into()),
                })
            })
        }),
    );
    presets.insert(
        "hang_gate".to_owned(),
        Arc::new(move |_| {
            let ge = Arc::clone(&ge_c);
            Box::pin(async move {
                ge.notify_waiters();
                std::future::pending::<Result<SettleDecision>>().await
            })
        }),
    );

    let mut p_open = ProfileOptions::new("open_p", "Open reply rehydrate", "prov/fast");
    p_open.tools = vec!["ping_step".into()];
    p_open.settle_presets = presets;
    p_open.task_board = Some(TaskBoardConfig {
        visibility: TaskBoardVisibility::Tree,
        stale_steps_reminder: 1,
        require_clean_on_settle: true,
        max_items: 10,
    });

    let call_idx = Arc::new(AtomicUsize::new(0));
    let ci_c = Arc::clone(&call_idx);
    let open_proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        // NEVER sample with a trailing non-synthetic `role: "assistant"` message!
        assert_ne!(
            msgs.last().unwrap()["role"],
            json!("assistant"),
            "Must never sample model on a trailing assistant message!"
        );
        let idx = ci_c.fetch_add(1, Ordering::SeqCst);
        match idx {
            // Turn 1: update board to `done` (`in_progress == 0`) -> subsequent steps must NOT emit `stale` notice!
            0 => Ok(tool_reply(vec![json!({
                "id": "tb_done",
                "name": "task_board",
                "arguments": "{\"action\":\"update\",\"items\":[{\"id\":\"t1\",\"title\":\"Done item\",\"status\":\"done\"}]}"
            })])),
            1 => Ok(tool_reply(vec![json!({
                "id": "ps_1",
                "name": "ping_step",
                "arguments": "{}"
            })])),
            2 => {
                // After `ping_step` with `stale_steps_reminder = 1` and `in_progress == 0`, NO `stale` notice may appear!
                let all_str = serde_json::to_string(msgs).unwrap();
                assert!(
                    !all_str.contains("reason=\"stale\""),
                    "Zero stale notice when in_progress == 0!"
                );
                Ok(text_reply("plain-reply-t1"))
            }
            // Turn 2: plain reply enters `hang_gate`, then config-only `interrupt([settlePolicy(null)])` preempts & settles!
            3 => Ok(text_reply("plain-reply-t2")),
            _ => panic!("Unexpected extra model call #{idx}!"),
        }
    });

    let mut s1_opts = AgentServerOptions::new(
        dir.path().join("c_edge1"),
        vec![define_profile(p_open).unwrap()],
        vec![default_provider()],
    );
    s1_opts.registered_tools = vec![noop_tool];
    s1_opts.protocol = Some(Arc::clone(&open_proto) as Arc<dyn Protocol>);
    let srv1 = create_agent_server(s1_opts).unwrap();
    let sess1 = srv1
        .create_session(CreateSessionOptions::new("open_p"))
        .await
        .unwrap();

    // Turn 1: pauses in `Paused(host_pause)` on plain reply (`call_count == 3`)
    sess1
        .directive(
            "followUp",
            vec![
                json!({"type": "settlePolicy", "preset": "pause_reply"}),
                json!({"type": "message", "content": "start t1"}),
            ],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    sess1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(sess1.activity(None).unwrap()["lifecycle"], json!("paused"));
    assert_eq!(open_proto.call_count(), 3);

    // Resume via config-only `steer(settlePolicy: null)` -> settles `plain-reply-t1` in ZERO extra model calls!
    sess1
        .directive(
            "steer",
            vec![json!({"type": "settlePolicy", "preset": Value::Null})],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    sess1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(open_proto.call_count(), 3);
    assert_eq!(
        sess1.turns(None).unwrap()[0]["output"],
        json!("plain-reply-t1")
    );
    assert_eq!(
        sess1.turns(None).unwrap()[0]["responseRef"].is_string(),
        true
    );

    // Turn 2: enters `hang_gate` (`call_count == 4`), preempted by config-only `interrupt([settlePolicy(null)])` -> settles in ZERO extra model calls!
    sess1
        .directive(
            "followUp",
            vec![
                json!({"type": "settlePolicy", "preset": "hang_gate"}),
                json!({"type": "message", "content": "start t2"}),
            ],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), gate_entered.notified())
        .await
        .unwrap();
    sess1
        .directive(
            "interrupt",
            vec![json!({"type": "settlePolicy", "preset": Value::Null})],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    sess1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(open_proto.call_count(), 4);
    assert_eq!(
        sess1.turns(None).unwrap()[1]["output"],
        json!("plain-reply-t2")
    );
    sess1.close().await;
    srv1.close().await;

    // 3. `fork_session`: preserves post-`rewind` `update_limits` (`limitOverrides`) AND standalone `rebind()` `binding`!
    let d_rebind = dir.path().join("c_rebind");
    let mut s_v1_opts = AgentServerOptions::new(
        &d_rebind,
        vec![define_profile(ProfileOptions::new("main", "v1 instructions", "prov/fast")).unwrap()],
        vec![default_provider()],
    );
    s_v1_opts.protocol = Some(MockProtocol::from_fn(|_| Ok(text_reply("ok"))));
    let srv_v1 = create_agent_server(s_v1_opts).unwrap();
    let mut cs_v1 = CreateSessionOptions::new("main");
    cs_v1.session_id = Some("reb-src".into());
    let s_v1 = srv_v1.create_session(cs_v1).await.unwrap();
    s_v1.submit("t1", None, None).await.unwrap();
    s_v1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let pt1 = s_v1.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    s_v1.submit("t2-dead", None, None).await.unwrap();
    s_v1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    s_v1.update_limits(json!({"maxSessionTokens": 77_777}))
        .await
        .unwrap();
    s_v1.rewind(&pt1, None, None).await.unwrap();
    s_v1.close().await;
    srv_v1.close().await;

    // Reopen under structurally upgraded v2 server, call standalone `rebind()`, then fork BOTH `point_id: None` AND `point_id: Some(pt1)`!
    let mut p_v2_rebind = ProfileOptions::new("main", "v2 instructions", "prov/fast");
    p_v2_rebind.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ..Default::default()
    });
    let mut s_v2_opts = AgentServerOptions::new(
        &d_rebind,
        vec![define_profile(p_v2_rebind).unwrap()],
        vec![default_provider()],
    );
    s_v2_opts.protocol = Some(MockProtocol::from_fn(|_| Ok(text_reply("ok-v2"))));
    let srv_v2 = create_agent_server(s_v2_opts).unwrap();
    let s_v2 = srv_v2.open_session("reb-src").await.unwrap();
    assert_eq!(s_v2.implementation_info().unwrap()["compatible"], json!(false));
    s_v2.rebind(None, None).await.unwrap();
    assert_eq!(s_v2.implementation_info().unwrap()["compatible"], json!(true));

    let f_head = srv_v2
        .fork_session(
            "reb-src",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("reb-fork-head".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(f_head.implementation_info().unwrap()["compatible"], json!(true));
    assert_eq!(
        f_head.update_limits(json!({})).await.unwrap()["maxSessionTokens"],
        json!(77_777),
        "Post-rewind limitOverrides MUST survive fork_session(point_id: None)!"
    );
    // Must be able to run a v2 turn immediately without implementation-incompatible!
    f_head.submit("after-rebind-fork", None, None).await.unwrap();
    f_head.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let f_pt1 = srv_v2
        .fork_session(
            "reb-src",
            ForkSessionOptions {
                point_id: Some(pt1),
                new_session_id: Some("reb-fork-pt1".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        f_pt1.implementation_info().unwrap()["compatible"],
        json!(true),
        "Forking a rebound compatible session at historical pointId MUST also reconcile binding!"
    );
    f_head.close().await;
    f_pt1.close().await;
    s_v2.close().await;
    srv_v2.close().await;

    // 4. `reparent`: includes `pending_spawn_counts_by_parent` in `new_parent`'s `maxActiveChildren` check!
    let mut p_sup2 = ProfileOptions::new("sup", "Supervisor", "prov/fast");
    p_sup2.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["sub".into(), "leaf".into()],
        max_depth: 2,
        max_active_children: 2,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut p_sub2 = ProfileOptions::new("sub", "Subsupervisor", "prov/fast");
    p_sub2.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["leaf".into()],
        max_depth: 1,
        max_active_children: 1,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let p_leaf2 = ProfileOptions::new("leaf", "Leaf", "prov/fast");
    let sp2 = Arc::new(Notify::new());
    let sr2 = Arc::new(Notify::new());
    let sp2_c = Arc::clone(&sp2);
    let sr2_c = Arc::clone(&sr2);
    let sc3 = Arc::new(AtomicUsize::new(0));
    let sc3_c = Arc::clone(&sc3);
    let mut s_rep2_opts = AgentServerOptions::new(
        dir.path().join("c_rep2"),
        vec![
            define_profile(p_sup2).unwrap(),
            define_profile(p_sub2).unwrap(),
            define_profile(p_leaf2).unwrap(),
        ],
        vec![default_provider()],
    );
    s_rep2_opts.protocol = Some(MockProtocol::from_fn(move |req| {
        let sys = req["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        if sys.contains("Subsupervisor") && sc3_c.fetch_add(1, Ordering::SeqCst) == 0 {
            return Ok(tool_reply(vec![json!({
                "id": "sp_l",
                "name": "conversation_spawn",
                "arguments": "{\"profileId\":\"leaf\",\"conversationId\":\"leaf_in_flight\"}"
            })]));
        }
        Ok(text_reply("done"))
    }));
    s_rep2_opts.resolve_spawn = Some(Arc::new(move |_| {
        let sp = Arc::clone(&sp2_c);
        let sr = Arc::clone(&sr2_c);
        Box::pin(async move {
            sp.notify_waiters();
            sr.notified().await;
            Ok(None)
        })
    }));
    let srv_rep2 = create_agent_server(s_rep2_opts).unwrap();
    let sess_rep2 = srv_rep2
        .create_session(CreateSessionOptions::new("sup"))
        .await
        .unwrap();
    let mut sub_o = CreateConversationOptions::new("sub");
    sub_o.parent_id = Some("main".into());
    sub_o.conversation_id = Some("sub_target".into());
    let sub_target = sess_rep2.conversations().create(sub_o).await.unwrap();

    let mut sib_o = CreateConversationOptions::new("leaf");
    sib_o.parent_id = Some("main".into());
    sib_o.conversation_id = Some("sib_leaf".into());
    let _sib_leaf = sess_rep2.conversations().create(sib_o).await.unwrap();

    // Park `sub_target` inside `resolve_spawn` (holding its 1 active-child reservation!)
    sub_target.submit("spawn leaf", None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), sp2.notified())
        .await
        .unwrap();

    // Reparenting `sib_leaf` under `sub_target` MUST fail with `409 max-active-children`!
    assert_eq!(
        err_code(
            sess_rep2
                .conversations()
                .reparent("sib_leaf", "sub_target")
                .await
                .unwrap_err()
        ),
        "max-active-children"
    );

    sr2.notify_waiters();
    sess_rep2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess_rep2.close().await;
    srv_rep2.close().await;
}

#[tokio::test]
async fn carbon_r1_rust_p1_2_child_drain_and_p1_3_multigen_fork_probe_accounting() {
    let dir = tempfile::tempdir().unwrap();

    // 1. `[P1-2]`: Parent calls `conversation_spawn(initialMessage)` and immediately replies WITHOUT
    //    calling `conversation_observe(wait=true)` -> parent MUST wait in `CompletionGate` Step ② until
    //    its direct active child settles BEFORE invoking `on_before_settle` and settling!
    let child_tool_entered = Arc::new(Notify::new());
    let child_tool_release = Arc::new(Notify::new());
    let cte_c = Arc::clone(&child_tool_entered);
    let ctr_c = Arc::clone(&child_tool_release);

    let slow_child_tool = define_tool(ToolOptions::new(
        "child_slow_op",
        "Slow child work",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let cte = Arc::clone(&cte_c);
            let ctr = Arc::clone(&ctr_c);
            Box::pin(async move {
                cte.notify_one();
                ctr.notified().await;
                Ok(json!({"done": true}))
            })
        }),
    ))
    .unwrap();

    let parent_replied = Arc::new(Notify::new());
    let pr_c = Arc::clone(&parent_replied);
    let settle_calls = Arc::new(AtomicUsize::new(0));
    let sc_settle = Arc::clone(&settle_calls);
    let child_settled = Arc::new(AtomicUsize::new(0));
    let cs_flag = Arc::clone(&child_settled);
    let cs_check = Arc::clone(&child_settled);

    let mut p_parent = ProfileOptions::new("parent_p", "Parent spawner", "prov/fast");
    p_parent.tools = vec!["child_slow_op".into()];
    p_parent.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["child_p".into()],
        max_depth: 1,
        max_active_children: 2,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    p_parent.on_before_settle = Some(Arc::new(move |_| {
        let sc = Arc::clone(&sc_settle);
        let cchk = Arc::clone(&cs_check);
        Box::pin(async move {
            assert_eq!(
                cchk.load(Ordering::SeqCst),
                1,
                "[P1-2]: Parent on_before_settle MUST NOT run before active child conversation settles!"
            );
            sc.fetch_add(1, Ordering::SeqCst);
            Ok(SettleDecision::Settle {
                normalized_output: None,
            })
        })
    }));

    let mut p_child = ProfileOptions::new("child_p", "Slow child worker", "prov/fast");
    p_child.tools = vec!["child_slow_op".into()];
    p_child.on_before_settle = Some(Arc::new(move |_| {
        let cf = Arc::clone(&cs_flag);
        Box::pin(async move {
            cf.store(1, Ordering::SeqCst);
            Ok(SettleDecision::Settle {
                normalized_output: None,
            })
        })
    }));

    let parent_step = Arc::new(AtomicUsize::new(0));
    let ps_c = Arc::clone(&parent_step);
    let child_step = Arc::new(AtomicUsize::new(0));
    let chs_c = Arc::clone(&child_step);
    let proto_p12 = MockProtocol::from_fn(move |req| {
        let sys = req["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        if sys.contains("Slow child worker") {
            if chs_c.fetch_add(1, Ordering::SeqCst) == 0 {
                return Ok(tool_reply(vec![json!({
                    "id": "cs_1",
                    "name": "child_slow_op",
                    "arguments": "{}"
                })]));
            }
            return Ok(text_reply("child-finished"));
        }
        if ps_c.fetch_add(1, Ordering::SeqCst) == 0 {
            return Ok(tool_reply(vec![json!({
                "id": "sp_c1",
                "name": "conversation_spawn",
                "arguments": "{\"profileId\":\"child_p\",\"conversationId\":\"c_bg\",\"initialMessage\":\"do slow work\"}"
            })]));
        }
        pr_c.notify_one();
        Ok(text_reply("parent-immediate-reply"))
    });

    let mut s_p12_opts = AgentServerOptions::new(
        dir.path().join("p12"),
        vec![
            define_profile(p_parent).unwrap(),
            define_profile(p_child).unwrap(),
        ],
        vec![default_provider()],
    );
    s_p12_opts.registered_tools = vec![slow_child_tool];
    s_p12_opts.protocol = Some(proto_p12);
    let srv_p12 = create_agent_server(s_p12_opts).unwrap();
    let sess_p12 = srv_p12
        .create_session(CreateSessionOptions::new("parent_p"))
        .await
        .unwrap();

    sess_p12
        .submit("spawn without observe", None, None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), child_tool_entered.notified())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), parent_replied.notified())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;

    // While `c_bg` is still `active`, `main` MUST remain `active` (waiting in CompletionGate Step ②)
    // and `on_before_settle` MUST NOT have fired!
    assert_eq!(sess_p12.activity(None).unwrap()["lifecycle"], json!("active"));
    assert_eq!(settle_calls.load(Ordering::SeqCst), 0);

    // Release `c_bg` -> `c_bg` settles first, THEN `main` invokes `on_before_settle` and settles!
    child_tool_release.notify_waiters();
    sess_p12.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(settle_calls.load(Ordering::SeqCst), 1);
    assert_eq!(sess_p12.activity(None).unwrap()["lifecycle"], json!("idle"));
    assert_eq!(
        sess_p12
            .conversation("c_bg")
            .unwrap()
            .turns()
            .unwrap()[0]["output"],
        json!("child-finished")
    );
    sess_p12.close().await;
    srv_p12.close().await;

    // 2. `[P1-3]`: `update_limits` -> DeadBranch turn + dead `probe()` -> `rewind()` -> 2 consecutive live `probe()`s
    //    -> `fork_session` `S1 -> S2` -> `fork_session` `S2 -> S3`:
    //    BOTH `S2` and `S3` MUST preserve both live probes' usage (`byPurpose` `"probe"` `attempts == 2`),
    //    exclude the dead probe, and preserve `limitOverrides` without contaminating trailing accounting batches!
    let mut s_p13_opts = AgentServerOptions::new(
        dir.path().join("p13"),
        vec![define_profile(ProfileOptions::new("main", "Probe fork test", "prov/fast")).unwrap()],
        vec![default_provider()],
    );
    s_p13_opts.protocol = Some(MockProtocol::from_fn(|req| {
        let last = req["payload"]["messages"]
            .as_array()
            .and_then(|a| a.last())
            .and_then(|m| m["content"].as_str())
            .unwrap_or_default();
        Ok(text_reply(&format!("echo:{last}")))
    }));
    let srv_p13 = create_agent_server(s_p13_opts).unwrap();
    let mut cs_s1 = CreateSessionOptions::new("main");
    cs_s1.session_id = Some("S1".into());
    let s1 = srv_p13.create_session(cs_s1).await.unwrap();

    s1.submit("turn-1", None, None).await.unwrap();
    s1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let pt1 = s1.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    s1.update_limits(json!({"maxSessionTokens": 88_888}))
        .await
        .unwrap();

    // Dead branch turn + dead `probe()`
    s1.submit("dead-turn", None, None).await.unwrap();
    s1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    s1.conversation("main")
        .unwrap()
        .probe("dead-probe", None, None, None)
        .await
        .unwrap();

    // Rewind back to `pt1`, then run 2 consecutive live `probe()`s (trailing accounting-only batches!)
    s1.rewind(&pt1, None, None).await.unwrap();
    s1.conversation("main")
        .unwrap()
        .probe("live-probe-1", None, None, None)
        .await
        .unwrap();
    s1.conversation("main")
        .unwrap()
        .probe("live-probe-2", None, None, None)
        .await
        .unwrap();

    let s2 = srv_p13
        .fork_session(
            "S1",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("S2".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();
    let s3 = srv_p13
        .fork_session(
            "S2",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("S3".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();

    let probe_attempts = |sess: &solaris_agent::Session| -> u64 {
        sess.usage(None, None).unwrap()["byPurpose"]
            .as_array()
            .unwrap()
            .iter()
            .find(|b| b["purpose"] == json!("probe"))
            .and_then(|b| b["usage"]["attempts"].as_u64())
            .unwrap_or(0)
    };
    assert_eq!(
        probe_attempts(&s2),
        2,
        "[P1-3]: S2 MUST retain both post-rewind live probes (2) and exclude the dead probe!"
    );
    assert_eq!(
        probe_attempts(&s3),
        2,
        "[P1-3]: Multi-generation fork S2 -> S3 MUST retain both trailing probe accounting batches!"
    );
    assert_eq!(
        s2.update_limits(json!({})).await.unwrap()["maxSessionTokens"],
        json!(88_888)
    );
    assert_eq!(
        s3.update_limits(json!({})).await.unwrap()["maxSessionTokens"],
        json!(88_888)
    );

    s3.close().await;
    s2.close().await;
    s1.close().await;
    srv_p13.close().await;
}
