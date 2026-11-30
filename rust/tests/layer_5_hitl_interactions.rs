//! Layer 5 integration tests: ask_user, tool_approval (Tool>Profile>Never, dynamic, slot release, fail-closed timeout), InteractionChannel.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::json;
use solaris_agent::{
    AgentServerOptions, ApprovalDecision, ApprovalPolicy, CreateSessionOptions,
    HumanInteractionOptions, ProfileOptions, ToolOptions, ToolSchedulingOptions,
    create_agent_server, define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

#[tokio::test]
async fn layer_5_ask_user_and_tool_approval_slot_release_and_idempotency() {
    let dir = tempfile::tempdir().unwrap();
    let risky_ran = Arc::new(AtomicUsize::new(0));
    let safe_ran = Arc::new(AtomicUsize::new(0));
    let risky_c = Arc::clone(&risky_ran);
    let safe_c = Arc::clone(&safe_ran);

    let mut risky_opts = ToolOptions::new(
        "risky_op",
        "Risky op",
        json!({"type": "object", "properties": {"mode": {"type": "string"}}}),
        Arc::new(move |args, _| {
            let r = Arc::clone(&risky_c);
            Box::pin(async move {
                r.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"executed": args["mode"]}))
            })
        }),
    );
    risky_opts.approval_policy = Some(ApprovalPolicy::Dynamic(Arc::new(|args, _ctx| {
        Box::pin(async move {
            if args["mode"] == "danger" {
                ApprovalDecision::RequireApproval {
                    summary: Some("Confirm dangerous mode".into()),
                    metadata: Some(json!({"level": "high"})),
                }
            } else {
                ApprovalDecision::Allow
            }
        })
    })));
    let risky_tool = define_tool(risky_opts).unwrap();

    let safe_done = Arc::new(tokio::sync::Notify::new());
    let safe_done_t = Arc::clone(&safe_done);
    let safe_tool = define_tool(ToolOptions::new(
        "safe_op",
        "Safe op",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let s = Arc::clone(&safe_c);
            let n = Arc::clone(&safe_done_t);
            Box::pin(async move {
                s.fetch_add(1, Ordering::SeqCst);
                n.notify_one();
                Ok(json!({"safe": true}))
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "HITL", "prov/fast");
    p.tools = vec!["risky_op".into(), "safe_op".into()];
    // max_concurrent_tools = 1 proves risky_op MUST release its concurrency slot while awaiting approval so safe_op runs!
    p.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(1),
        serial_tools: vec![],
    });
    p.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(10_000),
        on_ask_timeout: Some("return_timeout_notice".into()),
        approval_timeout_ms: Some(10_000),
        approval_policy: Some(ApprovalPolicy::Never),
    });

    let proto = MockProtocol::from_fn(|req| {
        let msgs = serde_json::to_string(
            req["payload"]["messages"]
                .as_array()
                .map(|a| &a[1..])
                .unwrap_or(&[]),
        )
        .unwrap();
        if msgs.contains("ask first") && !msgs.contains("ask_user") {
            return Ok(tool_reply(vec![json!({
                "id": "au1",
                "name": "ask_user",
                "arguments": "{\"question\":\"Which env?\",\"options\":[\"staging\",\"prod\"]}"
            })]));
        }
        if msgs.contains("run risky and safe") && !msgs.contains("risky_op") {
            return Ok(tool_reply(vec![
                json!({"id": "r1", "name": "risky_op", "arguments": "{\"mode\":\"danger\"}"}),
                json!({"id": "s1", "name": "safe_op", "arguments": "{}"}),
            ]));
        }
        Ok(text_reply("hitl-complete"))
    });

    let pending_notify = Arc::new(tokio::sync::Notify::new());
    let pn_c = Arc::clone(&pending_notify);
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![risky_tool, safe_tool];
    s_opts.protocol = Some(proto);
    s_opts.on_interaction = Some(Arc::new(move |_| pn_c.notify_waiters()));

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // 1. ask_user + idempotent resolve + 409 conflict!
    sess.submit("ask first", None, None).await.unwrap();
    pending_notify.notified().await;
    let pending = sess.interactions().list_pending(Some("main")).unwrap();
    assert_eq!(pending.len(), 1);
    let iid = pending[0]["interactionId"].as_str().unwrap().to_owned();

    // Subscribe with replay_pending=true sees pending immediately
    let mut sub = sess.interactions().subscribe(true).unwrap();
    let replayed = sub.next().await.unwrap();
    assert_eq!(replayed["status"], json!("pending"));

    let res1 = sess
        .interactions()
        .resolve(&iid, json!({"selected": ["staging"]}))
        .await
        .unwrap();
    assert_eq!(res1["status"], json!("resolved"));
    // Exact replay is idempotent
    let res2 = sess
        .interactions()
        .resolve(&iid, json!({"selected": ["staging"]}))
        .await
        .unwrap();
    assert_eq!(res2["status"], json!("resolved"));
    // Conflicting resolution returns 409 interaction-already-settled
    assert_eq!(
        sess.interactions()
            .resolve(&iid, json!({"selected": ["prod"]}))
            .await
            .unwrap_err()
            .code,
        "interaction-already-settled"
    );
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // 2. tool_approval with max_concurrent_tools=1: safe_op MUST execute while risky_op is suspended for approval!
    sess.submit("run risky and safe", None, None).await.unwrap();
    pending_notify.notified().await;
    // Wait for safe_op to execute BEFORE approving risky_op!
    if safe_ran.load(Ordering::SeqCst) == 0 {
        tokio::time::timeout(Duration::from_secs(2), safe_done.notified())
            .await
            .expect("safe_op MUST run while risky_op awaits approval");
    }
    assert_eq!(safe_ran.load(Ordering::SeqCst), 1);
    assert_eq!(risky_ran.load(Ordering::SeqCst), 0);

    // Wait > 350ms to verify HITL wait time does NOT burn freshly-approved risky_op's quiet window (P0-4)!
    tokio::time::sleep(Duration::from_millis(350)).await;
    let app_pending = sess.interactions().list_pending(Some("main")).unwrap();
    assert_eq!(app_pending.len(), 1);
    let app_id = app_pending[0]["interactionId"].as_str().unwrap().to_owned();
    sess.interactions()
        .resolve(&app_id, json!({"approved": true}))
        .await
        .unwrap();

    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(risky_ran.load(Ordering::SeqCst), 1);

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn layer_5_approval_fail_closed_timeout_and_ask_user_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let nuked = Arc::new(AtomicUsize::new(0));
    let nuked_c = Arc::clone(&nuked);

    let mut nuke_opts = ToolOptions::new(
        "nuke",
        "Nuke",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let n = Arc::clone(&nuked_c);
            Box::pin(async move {
                n.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"boom": true}))
            })
        }),
    );
    nuke_opts.approval_policy = Some(ApprovalPolicy::Always);
    let nuke_tool = define_tool(nuke_opts).unwrap();

    let mut p = ProfileOptions::new("main", "Timeout", "prov/fast");
    p.tools = vec!["nuke".into()];
    p.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(80),
        on_ask_timeout: Some("return_timeout_notice".into()),
        approval_timeout_ms: Some(80),
        approval_policy: None,
    });

    let proto = MockProtocol::from_responses(vec![
        tool_reply(vec![
            json!({"id": "n1", "name": "nuke", "arguments": "{}"}),
        ]),
        tool_reply(vec![
            json!({"id": "a1", "name": "ask_user", "arguments": "{\"question\":\"Anyone there?\"}"}),
        ]),
        text_reply("timed-out-gracefully"),
    ]);

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![nuke_tool];
    s_opts.protocol = Some(proto);

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    sess.submit("try timeouts", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert_eq!(nuked.load(Ordering::SeqCst), 0, "fail-closed approval MUST NOT execute tool!");
    let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(facts[0]["error"]["code"], json!("approval-timed-out"));
    assert_eq!(facts[1]["status"], json!("succeeded"));
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("timed-out-gracefully")
    );

    sess.close().await;
    srv.close().await;
}
