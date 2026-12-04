//! Layer 2 integration tests: 5-lane TurnScheduler, coalescing, CompletionGate, Directives, 3-tier quotas, BackgroundTask.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::json;
use solaris_agent::{
    AgentServerOptions, BackgroundOptions, CreateSessionOptions, DirectiveOptions, ProfileLimits,
    ProfileOptions, ToolBackground, ToolOptions, ToolSchedulingOptions, create_agent_server,
    define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

#[tokio::test]
async fn layer_2_async_scheduling_coalescing_late_results_and_completion_gate() {
    let dir = tempfile::tempdir().unwrap();
    let fast_tool = define_tool(ToolOptions::new(
        "fast_t",
        "Fast",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"v": "fast-ok"})) })),
    ))
    .unwrap();
    let slow_tool = define_tool(ToolOptions::new(
        "slow_t",
        "Slow",
        json!({"type": "object"}),
        Arc::new(|_, _| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(450)).await;
                Ok(json!({"v": "LATE_SUCCEEDED_VALUE"}))
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("sched", "Scheduler", "prov/fast");
    p.tools = vec!["fast_t".into(), "slow_t".into()];
    p.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(4),
        serial_tools: vec![],
    });

    let step = Arc::new(AtomicUsize::new(0));
    let step_c = Arc::clone(&step);
    let saw_late = Arc::new(AtomicUsize::new(0));
    let saw_late_c = Arc::clone(&saw_late);

    let proto = MockProtocol::from_fn(move |req| {
        let s = step_c.fetch_add(1, Ordering::SeqCst);
        let msgs_str = serde_json::to_string(&req["payload"]["messages"]).unwrap();
        if msgs_str.contains("LATE_SUCCEEDED_VALUE") {
            saw_late_c.fetch_add(1, Ordering::SeqCst);
        }
        match s {
            0 => Ok(tool_reply(vec![
                json!({"id": "f1", "name": "fast_t", "arguments": "{}"}),
                json!({"id": "s1", "name": "slow_t", "arguments": "{}"}),
            ])),
            // Step 1: fast_t finished & slow_t got ACK {"status":"running"}; model tries to finish early ->
            // CompletionGate MUST drain slow_t AND bounce back so Step 2 sees LATE_SUCCEEDED_VALUE!
            1 => Ok(text_reply("premature-final")),
            _ => Ok(text_reply("final-with-late-result")),
        }
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![fast_tool, slow_tool];
    s_opts.protocol = Some(proto);

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("sched"))
        .await
        .unwrap();
    sess.submit("run fast and slow", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert!(saw_late.load(Ordering::SeqCst) >= 1, "model MUST see late-settled result");
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("final-with-late-result")
    );
    // P1-3: Late result was durably materialized into conv:main:msg:*!
    let msgs = sess.messages(Some("main")).unwrap();
    assert!(
        msgs.iter()
            .any(|m| m["role"] == "event"
                && m["event"] == "tool_scheduling_results"
                && m["content"].as_str().unwrap_or("").contains("LATE_SUCCEEDED_VALUE"))
    );

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn layer_2_directives_idempotency_conflict_interrupt_pause_and_resume() {
    let dir = tempfile::tempdir().unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    let started = Arc::new(tokio::sync::Notify::new());
    let gate_t = Arc::clone(&gate);
    let started_t = Arc::clone(&started);

    let slow = define_tool(ToolOptions::new(
        "hold",
        "Hold",
        json!({"type": "object"}),
        Arc::new(move |_, mut ctx| {
            let g = Arc::clone(&gate_t);
            let s = Arc::clone(&started_t);
            Box::pin(async move {
                s.notify_waiters();
                tokio::select! {
                    _ = g.notified() => Ok(json!({"ok": true})),
                    _ = ctx.cancel.changed() => Err(solaris_agent::Error::new("cancelled", 499)),
                }
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "M", "prov/fast");
    p.tools = vec!["hold".into()];
    p.models.allowed = Some(vec!["prov/fast".into(), "prov/smart".into()]);
    p.models.default_effort = Some("low".into());

    let proto = MockProtocol::from_fn(|req| {
        let msgs = serde_json::to_string(
            req["payload"]["messages"]
                .as_array()
                .map(|a| &a[1..])
                .unwrap_or(&[]),
        )
        .unwrap();
        if msgs.contains("run hold") && !msgs.contains("\"name\":\"hold\"") {
            return Ok(tool_reply(vec![
                json!({"id": "h1", "name": "hold", "arguments": "{}"}),
            ]));
        }
        Ok(text_reply(&format!(
            "model={}",
            req["payload"]["model"].as_str().unwrap_or("")
        )))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![slow];
    s_opts.protocol = Some(proto);

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Commutative fingerprint idempotency (P1-4): different config slot order with same requestId replays!
    let mut o1 = DirectiveOptions::new();
    o1.request_id = Some("cfg-1".into());
    let r1 = sess
        .directive(
            "followUp",
            vec![
                json!({"type": "model", "model": "prov/smart"}),
                json!({"type": "effort", "effort": null}),
            ],
            o1.clone(),
        )
        .await
        .unwrap();
    let r2 = sess
        .directive(
            "followUp",
            vec![
                json!({"type": "effort", "effort": null}),
                json!({"type": "model", "model": "prov/smart"}),
            ],
            o1,
        )
        .await
        .unwrap();
    assert_eq!(r2["replayed"], json!(true));
    assert_eq!(r1["commitSeq"], r2["commitSeq"]);
    // Explicit effort: null preserved (NOT reverted to default_effort "low")!
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["activeBinding"]["effort"],
        json!(null)
    );

    // Start active turn holding in tool -> send interrupt([]) with cancel_running_tools=true -> pauses!
    sess.submit("run hold", None, None).await.unwrap();
    started.notified().await;

    let mut int_opts = DirectiveOptions::new();
    int_opts.cancel_running_tools = true;
    sess.directive("interrupt", vec![], int_opts).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let rec = sess.conversation("main").unwrap().record().unwrap();
    assert_eq!(rec["lifecycle"], json!("paused"));
    assert_eq!(rec["pauseReason"], json!("user_interrupt"));

    // Resume completes using prov/smart!
    sess.resume(Some("main")).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("model=smart")
    );

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn layer_2_three_tier_quotas_heartbeat_and_background_tasks() {
    let dir = tempfile::tempdir().unwrap();
    let hb_tool = define_tool(ToolOptions::new(
        "hb_work",
        "Heartbeat work",
        json!({"type": "object"}),
        Arc::new(|_, ctx| {
            Box::pin(async move {
                // Exceeds 120ms timeout if no heartbeat, succeeds because heartbeat resets timer!
                for _ in 0..4 {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    if let Some(ref hb) = ctx.heartbeat {
                        hb();
                    }
                }
                Ok(json!({"beat": "ok"}))
            })
        }),
    ))
    .unwrap();

    let mut bg_opts = ToolOptions::new(
        "long_job",
        "Long background job",
        json!({"type": "object"}),
        Arc::new(|_, _| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(300)).await;
                Ok(json!({"finished": 123}))
            })
        }),
    );
    bg_opts.background = Some(ToolBackground {
        kind: None,
        foreground_timeout_ms: Some(100),
        max_lifetime_ms: Some(5_000),
        allow_detach: Some(true),
    });
    let bg_tool = define_tool(bg_opts).unwrap();

    let mut p = ProfileOptions::new("main", "Quotas", "prov/fast");
    p.tools = vec!["hb_work".into(), "long_job".into()];
    p.background = Some(BackgroundOptions {
        max_tasks: Some(4),
        allow_detach: Some(true),
    });
    p.limits = ProfileLimits {
        tool_execution_timeout_ms: Some(120),
        max_session_tokens: Some(25), // Triggers quota_paused after 2 attempts (15+15=30 >= 25)!
        ..Default::default()
    };

    let proto = MockProtocol::from_fn(|req| {
        let msgs = serde_json::to_string(
            req["payload"]["messages"]
                .as_array()
                .map(|a| &a[1..])
                .unwrap_or(&[]),
        )
        .unwrap();
        if !msgs.contains("hb_work") {
            return Ok(tool_reply(vec![
                json!({"id": "hb1", "name": "hb_work", "arguments": "{}"}),
            ]));
        }
        if !msgs.contains("long_job") {
            return Ok(tool_reply(vec![
                json!({"id": "bg1", "name": "long_job", "arguments": "{}"}),
            ]));
        }
        if !msgs.contains("background_task") {
            return Ok(tool_reply(vec![
                json!({"id": "bw1", "name": "background_task", "arguments": "{\"action\":\"wait\",\"timeoutMs\":3000}"}),
            ]));
        }
        Ok(text_reply("all-quotas-and-bg-ok"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![hb_tool, bg_tool];
    s_opts.protocol = Some(proto);

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    sess.submit("run quotas", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Should be paused on Tier 3 maxSessionTokens!
    let rec = sess.conversation("main").unwrap().record().unwrap();
    assert_eq!(rec["lifecycle"], json!("paused"));
    assert_eq!(rec["pauseReason"], json!("quota_paused"));

    // Raise maxSessionTokens & resume -> completes background_task wait!
    sess.update_limits(json!({"maxSessionTokens": 10_000}))
        .await
        .unwrap();
    sess.resume(Some("main")).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("all-quotas-and-bg-ok")
    );

    sess.close().await;
    srv.close().await;
}
