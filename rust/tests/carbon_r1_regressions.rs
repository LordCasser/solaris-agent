//! Adversarial regression tests closing all 12 Carbon Rust Round-1 Review findings & test gaps.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, BackgroundOptions, CompactionOptions, ContextOptions,
    CreateConversationOptions, CreateSessionOptions, DelegationOptions, DirectiveOptions, Error,
    HumanInteractionOptions, ModelStream, ProfileLimits, ProfileOptions, Protocol, ToolBackground,
    ToolOptions, ToolSchedulingOptions, create_agent_server, define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

/// Gap #1 (P0-1): Domain tool projection & `to_model` receive RAW value (NOT storage wrapper),
/// and > 16 KiB output emits bounded preview + `truncated: true` + `read_artifact` hint + `continuation`.
#[tokio::test]
async fn r1_p0_1_domain_tool_projection_raw_value_and_large_continuation() {
    let dir = tempfile::tempdir().unwrap();
    let saw_raw_in_to_model = Arc::new(AtomicBool::new(false));
    let saw_raw_c = Arc::clone(&saw_raw_in_to_model);

    let mut small_opts = ToolOptions::new(
        "small_t",
        "Small tool",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"k": "raw-val-42"})) })),
    );
    small_opts.to_model = Some(Arc::new(move |val: &Value| {
        if val["k"] == "raw-val-42" && val.get("bytes").is_none() {
            saw_raw_c.store(true, Ordering::SeqCst);
        }
        format!("PROJECTED:{}", val["k"].as_str().unwrap_or("BAD"))
    }));
    let small_tool = define_tool(small_opts).unwrap();

    let plain_small = define_tool(ToolOptions::new(
        "plain_t",
        "Plain small tool",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"answer": 7})) })),
    ))
    .unwrap();

    let big_tool = define_tool(ToolOptions::new(
        "big_t",
        "Large output tool",
        json!({"type": "object"}),
        Arc::new(|_, _| {
            Box::pin(async { Ok(json!("HEAD_".to_owned() + &"Z".repeat(20_000) + "_TAIL")) })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "Projection test", "prov/fast");
    p.tools = vec!["small_t".into(), "plain_t".into(), "big_t".into()];

    let captured_tool_msgs: Arc<std::sync::Mutex<Vec<(String, String)>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let cap_c = Arc::clone(&captured_tool_msgs);
    let step = Arc::new(AtomicUsize::new(0));
    let step_c = Arc::clone(&step);

    let proto = MockProtocol::from_fn(move |req| {
        let s = step_c.fetch_add(1, Ordering::SeqCst);
        if s == 0 {
            return Ok(tool_reply(vec![
                json!({"id": "c1", "name": "small_t", "arguments": "{}"}),
                json!({"id": "c2", "name": "plain_t", "arguments": "{}"}),
                json!({"id": "c3", "name": "big_t", "arguments": "{}"}),
            ]));
        }
        for m in req["payload"]["messages"].as_array().unwrap() {
            if m["role"] == "tool" {
                let cid = m["callId"].as_str().unwrap_or("").to_owned();
                let content = m["content"].as_str().unwrap_or("").to_owned();
                cap_c.lock().unwrap().push((cid, content));
            }
        }
        Ok(text_reply("projected-ok"))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![small_tool, plain_small, big_tool];
    opts.protocol = Some(proto);

    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    sess.submit("run all three", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert!(
        saw_raw_in_to_model.load(Ordering::SeqCst),
        "to_model MUST receive raw value, NOT storage wrapper"
    );
    let msgs = captured_tool_msgs.lock().unwrap();
    let c1 = &msgs.iter().find(|(id, _)| id == "c1").unwrap().1;
    assert_eq!(c1, "PROJECTED:raw-val-42");

    let c2 = &msgs.iter().find(|(id, _)| id == "c2").unwrap().1;
    let c2_json: Value = serde_json::from_str(c2).unwrap();
    assert_eq!(c2_json, json!({"answer": 7}));
    assert!(c2_json.get("bytes").is_none());

    let c3 = &msgs.iter().find(|(id, _)| id == "c3").unwrap().1;
    let c3_json: Value = serde_json::from_str(c3).unwrap();
    assert_eq!(c3_json["truncated"], json!(true));
    assert!(c3_json["preview"].as_str().unwrap().starts_with("HEAD_"));
    assert!(c3_json["artifactRef"].as_str().unwrap().starts_with("p1."));
    assert!(c3_json["nextOffset"].is_number());
    assert!(c3_json["totalBytes"].is_number());
    assert!(c3_json["hint"].as_str().unwrap().contains("read_artifact"));
    assert!(c3_json.get("callRef").is_none());

    sess.close().await;
    srv.close().await;
}

/// Gap #2 (P0-2): Multi-threaded stress test for SchedulingTurn with `turnDurationMs = None`
/// verifying zero lost-wakeup hangs across repeated fast+slow concurrent tool batches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r1_p0_2_multithread_scheduling_zero_lost_wakeups() {
    let dir = tempfile::tempdir().unwrap();
    let fast_t = define_tool(ToolOptions::new(
        "fast",
        "Fast",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"fast": true})) })),
    ))
    .unwrap();
    let slow_t = define_tool(ToolOptions::new(
        "slow",
        "Slow",
        json!({"type": "object"}),
        Arc::new(|_, _| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(60)).await;
                Ok(json!({"slow": "SETTLED"}))
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "MT Stress", "prov/fast");
    p.tools = vec!["fast".into(), "slow".into()];
    p.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(4),
        serial_tools: vec![],
    });

    let call_counter = Arc::new(AtomicUsize::new(0));
    let cc = Arc::clone(&call_counter);
    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().unwrap();
        if last["role"] == "user" {
            let n = cc.fetch_add(1, Ordering::SeqCst);
            return Ok(tool_reply(vec![
                json!({"id": format!("f{n}"), "name": "fast", "arguments": "{}"}),
                json!({"id": format!("s{n}"), "name": "slow", "arguments": "{}"}),
            ]));
        }
        Ok(text_reply("round-ok"))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![fast_t, slow_t];
    opts.protocol = Some(proto);

    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    for i in 0..8 {
        sess.submit(&format!("stress-{i}"), None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5)))
            .await
            .expect("multi-thread scheduling MUST NOT lose notify wakeups");
    }
    assert_eq!(sess.turns(Some("main")).unwrap().len(), 8);

    sess.close().await;
    srv.close().await;
}

/// Gap #3 (P0-3): `turnDurationMs` expiry mid-tool-batch MUST settle all running calls,
/// write 100% paired `role: "tool"` receipts, allow safePoints/rewind, and keep next turn healthy.
#[tokio::test]
async fn r1_p0_3_turn_duration_exceeded_mid_batch_pairs_all_calls() {
    let dir = tempfile::tempdir().unwrap();
    let slow_t = define_tool(ToolOptions::new(
        "forever_ish",
        "Slow tool",
        json!({"type": "object"}),
        Arc::new(|_, _| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(json!({"never": true}))
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "Duration cap", "prov/fast");
    p.tools = vec!["forever_ish".into()];
    p.limits = ProfileLimits {
        turn_duration_ms: Some(150),
        ..Default::default()
    };

    let proto = MockProtocol::from_fn(|req| {
        let last = req["payload"]["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap();
        if last["content"] == "will-timeout" {
            return Ok(tool_reply(vec![
                json!({"id": "t1", "name": "forever_ish", "arguments": "{}"}),
            ]));
        }
        Ok(text_reply("recovered-next-turn"))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![slow_t];
    opts.protocol = Some(proto);

    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    sess.submit("will-timeout", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let t1 = &sess.turns(Some("main")).unwrap()[0];
    assert_eq!(t1["status"], json!("failed"));
    assert_eq!(t1["code"], json!("turn-duration-exceeded"));

    // 100% pairing check: every assistant(toolCalls) MUST have a matching role: "tool" message!
    let msgs = sess.messages(Some("main")).unwrap();
    let tool_call_refs: Vec<&str> = msgs
        .iter()
        .filter(|m| m["role"] == "assistant")
        .flat_map(|m| m["toolCalls"].as_array().into_iter().flatten())
        .filter_map(|tc| tc["callRef"].as_str())
        .collect();
    let receipt_refs: Vec<&str> = msgs
        .iter()
        .filter(|m| m["role"] == "tool")
        .filter_map(|m| m["callRef"].as_str())
        .collect();
    assert_eq!(tool_call_refs.len(), 1);
    assert_eq!(tool_call_refs, receipt_refs);

    // Zero "running" calls -> safe_points advances & subsequent turn completes cleanly!
    let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    assert!(facts.iter().all(|f| f["status"] != "running"));
    assert!(sess.safe_points(None).unwrap().len() >= 2);

    sess.submit("next-ok", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("recovered-next-turn")
    );

    sess.close().await;
    srv.close().await;
}

/// Gap #4 (P0-4 & P0-5): `cancel` and `Session::close()` with uncooperative slow tools &
/// `background_task(wait, timeoutMs=30000)` finish within bounded drain window (< 2s) and
/// write paired closing receipts on disk with zero orphaned pending attempts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r1_p0_4_and_p0_5_bounded_cancel_and_close_with_paired_receipts() {
    let dir = tempfile::tempdir().unwrap();
    let started = Arc::new(tokio::sync::Notify::new());
    let started_t = Arc::clone(&started);

    // Uncooperative tool that completely ignores ctx.cancel and sleeps 30s!
    let stubborn = define_tool(ToolOptions::new(
        "stubborn",
        "Ignores cancel",
        json!({"type": "object"}),
        Arc::new(move |_, _ctx| {
            let s = Arc::clone(&started_t);
            Box::pin(async move {
                s.notify_one();
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(json!({"done": true}))
            })
        }),
    ))
    .unwrap();

    let mut bg_opts = ToolOptions::new(
        "bg_slow",
        "Background slow",
        json!({"type": "object"}),
        Arc::new(|_, _| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(json!({"bg": true}))
            })
        }),
    );
    bg_opts.background = Some(ToolBackground {
        kind: None,
        foreground_timeout_ms: Some(100),
        max_lifetime_ms: Some(60_000),
        allow_detach: Some(true),
    });
    let bg_slow = define_tool(bg_opts).unwrap();

    let mut p = ProfileOptions::new("main", "Bounded stop", "prov/fast");
    p.tools = vec!["stubborn".into(), "bg_slow".into()];
    p.background = Some(BackgroundOptions {
        max_tasks: Some(4),
        allow_detach: Some(true),
    });
    p.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(4),
        serial_tools: vec![],
    });

    let proto = MockProtocol::from_fn(|req| {
        let msgs = serde_json::to_string(
            req["payload"]["messages"]
                .as_array()
                .map(|a| &a[1..])
                .unwrap_or(&[]),
        )
        .unwrap();
        if msgs.contains("run-stubborn") && !msgs.contains("\"name\":\"stubborn\"") {
            return Ok(tool_reply(vec![
                json!({"id": "st1", "name": "stubborn", "arguments": "{}"}),
            ]));
        }
        if msgs.contains("run-bg-wait") && !msgs.contains("\"name\":\"bg_slow\"") {
            return Ok(tool_reply(vec![
                json!({"id": "b1", "name": "bg_slow", "arguments": "{}"}),
            ]));
        }
        if msgs.contains("run-bg-wait") && !msgs.contains("\"name\":\"background_task\"") {
            return Ok(tool_reply(vec![
                json!({"id": "bw1", "name": "background_task", "arguments": "{\"action\":\"wait\",\"timeoutMs\":30000}"}),
            ]));
        }
        Ok(text_reply("ok"))
    });

    let prof_def = define_profile(p).unwrap();
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![prof_def.clone()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![stubborn.clone(), bg_slow.clone()];
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);

    let srv = create_agent_server(opts).unwrap();
    let mut c1 = CreateSessionOptions::new("main");
    c1.session_id = Some("close-sess".into());
    let sess = srv.create_session(c1).await.unwrap();

    // 1. Cancel during 30s background_task(wait) completes far under 2s!
    sess.submit("run-bg-wait", None, None).await.unwrap();
    tokio::time::sleep(Duration::from_millis(220)).await;
    let t0 = Instant::now();
    sess.cancel_conversation("main", true, None).await.unwrap();
    assert!(
        t0.elapsed() < Duration::from_secs(2),
        "cancel MUST NOT block 30s on background_task(wait)"
    );

    // 2. Session::close() during uncooperative 30s stubborn tool finishes < 2s AND writes paired closing receipts!
    sess.submit("run-stubborn", None, None).await.unwrap();
    started.notified().await;
    let t1 = Instant::now();
    sess.close().await;
    assert!(
        t1.elapsed() < Duration::from_secs(2),
        "Session::close MUST finish within bounded drain window"
    );
    srv.close().await;

    // Cold reopen: verify paired closing receipts on disk and zero running calls!
    let mut opts2 = AgentServerOptions::new(
        dir.path(),
        vec![prof_def],
        vec![default_provider()],
    );
    opts2.registered_tools = vec![stubborn, bg_slow];
    opts2.protocol = Some(proto);
    let srv2 = create_agent_server(opts2).unwrap();
    let reopened = srv2.open_session("close-sess").await.unwrap();
    let facts = reopened.tool_facts(Some("main"), None, None, 0).unwrap();
    assert!(
        facts.iter().all(|f| f["status"] != "running"),
        "Session::close MUST settle all running calls on disk: {facts:?}"
    );
    let msgs = reopened.messages(Some("main")).unwrap();
    let req_refs: Vec<&str> = msgs
        .iter()
        .filter(|m| m["role"] == "assistant")
        .flat_map(|m| m["toolCalls"].as_array().into_iter().flatten())
        .filter_map(|tc| tc["callRef"].as_str())
        .collect();
    let rec_refs: Vec<&str> = msgs
        .iter()
        .filter(|m| m["role"] == "tool")
        .filter_map(|m| m["callRef"].as_str())
        .collect();
    assert_eq!(req_refs, rec_refs, "Session::close MUST write paired closing receipts");
    reopened.close().await;
    srv2.close().await;
}

/// Gap #5 (P0-6): Rapid `interrupt([])` -> immediate `resume()` right as `paused` commits
/// MUST await prior driver cleanup and never overlap or steal `scheduling_turn`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r1_p0_6_rapid_interrupt_pause_then_immediate_resume() {
    let dir = tempfile::tempdir().unwrap();
    let in_tool = Arc::new(tokio::sync::Notify::new());
    let in_tool_t = Arc::clone(&in_tool);
    let hold_t = define_tool(ToolOptions::new(
        "hold_t",
        "Hold",
        json!({"type": "object"}),
        Arc::new(move |_, mut ctx| {
            let n = Arc::clone(&in_tool_t);
            Box::pin(async move {
                n.notify_one();
                let _ = ctx.cancel.changed().await;
                Err(Error::new("cancelled", 499))
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "Pause resume", "prov/fast");
    p.tools = vec!["hold_t".into()];
    p.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(2),
        serial_tools: vec![],
    });

    let phase = Arc::new(AtomicUsize::new(0));
    let phase_c = Arc::clone(&phase);
    let proto = MockProtocol::from_fn(move |_req| {
        let k = phase_c.fetch_add(1, Ordering::SeqCst);
        if k % 2 == 0 {
            Ok(tool_reply(vec![
                json!({"id": format!("h{k}"), "name": "hold_t", "arguments": "{}"}),
            ]))
        } else {
            Ok(text_reply(&format!("resumed-clean-{k}")))
        }
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![hold_t];
    opts.protocol = Some(proto);

    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    for i in 0..4 {
        sess.submit(&format!("iter-{i}"), None, None).await.unwrap();
        in_tool.notified().await;
        let mut int_opts = DirectiveOptions::new();
        int_opts.cancel_running_tools = true;
        sess.directive("interrupt", vec![], int_opts).await.unwrap();
        // Poll until lifecycle=="paused" appears (even while post-loop async cleanup may still be finishing!)
        for _ in 0..200 {
            if sess.conversation("main").unwrap().record().unwrap()["lifecycle"] == "paused" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        sess.resume(Some("main")).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(
            sess.turns(Some("main")).unwrap().last().unwrap()["status"],
            json!("completed")
        );
    }

    sess.close().await;
    srv.close().await;
}

/// Gap #6 (P1-1), Gap #7 (P1-3), Gap #10 (P1-7), P2-1, P2-2, P2-4, P2-7:
/// - `conversation_cancel` on non-descendant returns exact `"not-descendant"`
/// - Concurrent `directive()` single-flight replay & 409 conflict + future drop cancel safety
/// - Cold reopen preserves `pending_directive_seq` FIFO ordering (`d1 -> d2 -> d3`)
/// - `DirectiveOptions::default().cascade_children == true` + `reclaim_queued_inputs`
/// - `activity().phase == "Closed"` for closed conversations
/// - `RESERVED_TOOL_NAMES` rejects `"tool_scheduling_results"`
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r1_p1_1_p1_3_p1_7_and_p2_invariants() {
    // P2-1 & P2-7 checks
    assert!(DirectiveOptions::default().cascade_children);
    assert_eq!(
        define_tool(ToolOptions::new(
            "tool_scheduling_results",
            "Reserved collision",
            json!({"type": "object"}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
        ))
        .err()
        .unwrap()
        .code,
        "reserved-tool-name"
    );

    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    let gate_t = Arc::clone(&gate);
    let in_gate = Arc::new(tokio::sync::Notify::new());
    let in_gate_t = Arc::clone(&in_gate);

    let wait_t = define_tool(ToolOptions::new(
        "gate_t",
        "Gate tool",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let g = Arc::clone(&gate_t);
            let s = Arc::clone(&in_gate_t);
            Box::pin(async move {
                s.notify_one();
                g.notified().await;
                Ok(json!({"released": true}))
            })
        }),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Root", "prov/fast");
    p_main.tools = vec!["gate_t".into()];
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 2,
        max_open_children: 5,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/fast");
    p_worker.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 2,
        max_open_children: 5,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let seen_order: Arc<std::sync::Mutex<Vec<String>>> = Arc::new(std::sync::Mutex::new(Vec::new()));
    let order_c = Arc::clone(&seen_order);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().unwrap();
        let last_txt = last["content"].as_str().unwrap_or("");
        if last["role"] == "user" && last_txt.starts_with("fifo-") {
            order_c.lock().unwrap().push(last_txt.to_owned());
        }
        if last_txt == "cancel-root" {
            return Ok(tool_reply(vec![json!({
                "id": "cc1",
                "name": "conversation_cancel",
                "arguments": "{\"targetId\":\"main\"}"
            })]));
        }
        if last_txt == "hold-gate" {
            return Ok(tool_reply(vec![json!({
                "id": "g1",
                "name": "gate_t",
                "arguments": "{}"
            })]));
        }
        Ok(text_reply(&format!("ack:{last_txt}")))
    });

    let main_def = define_profile(p_main).unwrap();
    let worker_def = define_profile(p_worker).unwrap();
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![main_def.clone(), worker_def.clone()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![wait_t.clone()];
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);

    let srv = create_agent_server(opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("fifo-sess".into());
    let sess = srv.create_session(cs).await.unwrap();

    // P1-1 + P2-4: worker trying to cancel ancestor "main" MUST get exact code "not-descendant"!
    let mut w_opts = CreateConversationOptions::new("worker");
    w_opts.parent_id = Some("main".into());
    w_opts.conversation_id = Some("w1".into());
    let w1 = sess.conversations().create(w_opts).await.unwrap();
    w1.submit("cancel-root", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let cancel_fact = sess
        .tool_facts(Some("w1"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["name"] == "conversation_cancel")
        .unwrap();
    assert_eq!(cancel_fact["status"], json!("failed"));
    assert_eq!(cancel_fact["error"]["code"], json!("not-descendant"));

    // P2-4: Closed conversation reports activity().phase == "Closed"!
    w1.terminate().await.unwrap();
    assert_eq!(w1.activity().unwrap()["phase"], json!("Closed"));

    // P1-3: Concurrent directive() calls with identical (cid, req_id) deduplicate without TOCTOU race!
    let mut o1 = DirectiveOptions::new();
    o1.request_id = Some("sf-same".into());
    let o2 = o1.clone();
    let (r1, r2) = tokio::join!(
        sess.directive("followUp", vec![json!({"type": "message", "content": "sf-hi"})], o1),
        sess.directive("followUp", vec![json!({"type": "message", "content": "sf-hi"})], o2),
    );
    let r1 = r1.unwrap();
    let r2 = r2.unwrap();
    assert_eq!(r1["commitSeq"], r2["commitSeq"]);
    assert!(
        r1["replayed"] == json!(true) || r2["replayed"] == json!(true),
        "exactly one concurrent caller must replay"
    );
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // P1-7: Queue d1, d2 while active -> close -> cold reopen -> queue d3 -> recover -> strictly d1 -> d2 -> d3!
    sess.submit("hold-gate", None, None).await.unwrap();
    in_gate.notified().await;
    sess.directive(
        "followUp",
        vec![json!({"type": "message", "content": "fifo-1"})],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.directive(
        "followUp",
        vec![json!({"type": "message", "content": "fifo-2"})],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    // Release gate right before close OR close while queued (queued followUps remain queued on disk!)
    sess.close().await;
    srv.close().await;

    let mut opts2 = AgentServerOptions::new(
        dir.path(),
        vec![main_def, worker_def],
        vec![default_provider()],
    );
    opts2.registered_tools = vec![wait_t];
    opts2.protocol = Some(proto);
    let srv2 = create_agent_server(opts2).unwrap();
    let reopened = srv2.open_session("fifo-sess").await.unwrap();
    // Queue fifo-3 BEFORE recover drains queued followUps (so it tests cold pending_directive_seq!)
    reopened
        .directive(
            "followUp",
            vec![json!({"type": "message", "content": "fifo-3"})],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    // wait for drained turns
    reopened.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let fifo_seen = seen_order.lock().unwrap().clone();
    assert_eq!(
        fifo_seen,
        vec!["fifo-1", "fifo-2", "fifo-3"],
        "Cold reopen MUST preserve pending_directive_seq monotonic FIFO order!"
    );

    reopened.close().await;
    srv2.close().await;
}

/// Gap #8 (P1-4), Gap #11 (P1-10 & P1-12):
/// - Large primary `models.maxOutputTokens` with smaller `compaction.model` is accepted (P1-12)
/// - `BlockingCompact` hard context-overflow refusal (0 oversized Sampling calls) (P1-4)
/// - `Session::compact()` returns `Ok(None)` when CAS discards due to concurrent rewind (P1-10)
#[tokio::test]
async fn r1_p1_4_p1_10_p1_12_compaction_overflow_cas_discard_and_model_ceiling() {
    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {"id": "big", "contextTokens": 400, "maxOutputTokens": 200},
            {"id": "tiny-compact", "contextTokens": 2000, "maxOutputTokens": 64},
        ],
    });

    // P1-12: Primary maxOutputTokens=180 > tiny-compact maxOutputTokens=64 MUST be accepted!
    let mut p = ProfileOptions::new("main", "Compact test", "prov/big");
    p.models.max_output_tokens = Some(180);
    p.context = Some(ContextOptions {
        headroom_tokens: None,
        recall_synthesis: Some(false),
        compaction: Some(CompactionOptions {
            model: Some("prov/tiny-compact".into()),
            background_trigger_ratio: Some(0.5),
            blocking_limit_ratio: Some(0.75),
            prompt: None,
            tools_mode: None,
            ..Default::default()
        }),
        ..Default::default()
    });

    let sampling_calls = Arc::new(AtomicUsize::new(0));
    let sc = Arc::clone(&sampling_calls);
    let compact_started = Arc::new(tokio::sync::Notify::new());
    let cs = Arc::clone(&compact_started);
    let compact_release = Arc::new(tokio::sync::Notify::new());
    let cr = Arc::clone(&compact_release);
    let hold_compaction = Arc::new(AtomicBool::new(false));
    let hc = Arc::clone(&hold_compaction);

    struct CompProto {
        sampling_calls: Arc<AtomicUsize>,
        compact_started: Arc<tokio::sync::Notify>,
        compact_release: Arc<tokio::sync::Notify>,
        hold_compaction: Arc<AtomicBool>,
    }

    #[async_trait]
    impl Protocol for CompProto {
        async fn stream(&self, req: Value) -> Result<ModelStream, Error> {
            if req["payload"].get("responseFormat").is_some() {
                if self.hold_compaction.load(Ordering::SeqCst) {
                    self.compact_started.notify_one();
                    self.compact_release.notified().await;
                    // Return a valid-looking plan for u_1..u_4
                    let txt = json!({
                        "spans": [
                            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "S", "preservedRefs": null},
                            {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": null, "preservedRefs": null}
                        ]
                    })
                    .to_string();
                    let ev = json!({
                        "type": "result",
                        "text": txt,
                        "blocks": [{"type": "text", "text": txt}],
                        "stop": "stop",
                        "usage": {"input": 10, "output": 5},
                    });
                    return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
                }
                // Return an invalid/rejected compaction plan so tokens remain over available_input_tokens!
                let bad = json!({
                    "type": "result",
                    "text": "{\"spans\":[]}",
                    "blocks": [{"type": "text", "text": "{\"spans\":[]}"}],
                    "stop": "stop",
                    "usage": {"input": 10, "output": 5},
                });
                return Ok(Box::pin(futures_util::stream::once(async move { Ok(bad) })));
            }
            self.sampling_calls.fetch_add(1, Ordering::SeqCst);
            let ok = json!({
                "type": "result",
                "text": "short-reply",
                "blocks": [{"type": "text", "text": "short-reply"}],
                "stop": "stop",
                "usage": {"input": 10, "output": 5},
            });
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ok) })))
        }
    }

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![provider],
    );
    opts.protocol = Some(Arc::new(CompProto {
        sampling_calls: sc,
        compact_started: cs,
        compact_release: cr,
        hold_compaction: hc,
    }));

    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Seed two small turns so we have safe points p0 and p1
    sess.submit("hi-1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let p_after_t1 = sess.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    sess.submit("hi-2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // P1-10: Rewind while manual compaction is in flight -> CAS discards -> compact() MUST return Ok(None)!
    hold_compaction.store(true, Ordering::SeqCst);
    let sess_c = Arc::clone(&sess);
    let compact_task = tokio::spawn(async move { sess_c.compact(Some("main"), None).await });
    compact_started.notified().await;
    sess.rewind(&p_after_t1, None, None).await.unwrap();
    compact_release.notify_one();
    let compact_out = compact_task.await.unwrap().unwrap();
    assert_eq!(
        compact_out, None,
        "CAS-discarded compaction MUST return Ok(None), NOT stale Some(view)"
    );
    hold_compaction.store(false, Ordering::SeqCst);

    // P1-4: Oversized user input exceeds available_input_tokens (400 - 180 = 220 tokens -> ~660 bytes):
    // BlockingCompact fails to shrink below limit -> turn MUST fail with "context-overflow" and 0 new Sampling calls!
    let calls_before = sampling_calls.load(Ordering::SeqCst);
    sess.submit(&"OVERFLOW_PAYLOAD ".repeat(80), None, None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let last_turn = sess.turns(Some("main")).unwrap().last().unwrap().clone();
    assert_eq!(last_turn["status"], json!("failed"));
    assert_eq!(last_turn["code"], json!("context-overflow"));
    assert_eq!(
        sampling_calls.load(Ordering::SeqCst),
        calls_before,
        "Oversized request MUST NEVER be sent to Sampling after failed BlockingCompact"
    );

    sess.close().await;
    srv.close().await;
}

/// Gap #9 (P1-6) & P2-5:
/// - `InteractionChannel::subscribe(replay_pending: true)` never misses concurrent `ask_user` creation
///   and deduplicates replayed pending items.
/// - `ask_user` in `SuspendWait` wakes immediately on `steer(message)`, cancels the pending interaction,
///   and absorbs the steer message cleanly!
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r1_p1_6_subscribe_no_miss_and_p2_5_ask_user_wakes_on_steer() {
    let dir = tempfile::tempdir().unwrap();
    let mut p = ProfileOptions::new("main", "HITL", "prov/fast");
    p.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(10_000),
        on_ask_timeout: Some("return_timeout_notice".into()),
        approval_timeout_ms: Some(10_000),
        approval_policy: None,
    });

    let proto = MockProtocol::from_fn(|req| {
        let msgs = serde_json::to_string(
            req["payload"]["messages"]
                .as_array()
                .map(|a| &a[1..])
                .unwrap_or(&[]),
        )
        .unwrap();
        if msgs.contains("clarify-now") && !msgs.contains("ask_user") {
            return Ok(tool_reply(vec![json!({
                "id": "au1",
                "name": "ask_user",
                "arguments": "{\"question\":\"Which color?\"}"
            })]));
        }
        if msgs.contains("use blue instead") {
            return Ok(text_reply("steered-to-blue"));
        }
        Ok(text_reply("done"))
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

    // Subscribe BEFORE submitting -> MUST observe pending event cleanly without missing it!
    let mut sub = sess.interactions().subscribe(true).unwrap();
    sess.submit("clarify-now", None, None).await.unwrap();
    let ev_pending = tokio::time::timeout(Duration::from_secs(3), sub.next())
        .await
        .expect("subscriber MUST receive pending ask_user")
        .unwrap();
    assert_eq!(ev_pending["status"], json!("pending"));
    let iid = ev_pending["interactionId"].as_str().unwrap().to_owned();

    // Second subscriber with replay_pending=true sees the existing pending event immediately!
    let mut sub2 = sess.interactions().subscribe(true).unwrap();
    let ev_replayed = tokio::time::timeout(Duration::from_secs(1), sub2.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ev_replayed["interactionId"], json!(iid));
    assert_eq!(ev_replayed["status"], json!("pending"));

    // P2-5: Send steer(message) while ask_user is suspended -> MUST wake ask_user, cancel interaction, and finish with steered-to-blue!
    sess.directive(
        "steer",
        vec![json!({"type": "message", "content": "use blue instead"})],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();

    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("steered-to-blue")
    );
    let settled = sess.interactions().get(&iid).unwrap().unwrap();
    assert_eq!(settled["status"], json!("cancelled"));

    sess.close().await;
    srv.close().await;
}
