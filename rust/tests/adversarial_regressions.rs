//! Adversarial regression tests mirroring EVERY Carbon Round 1, Round 2, and Round 3 finding.

mod common;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, ApprovalPolicy, CompactionOptions, ContextOptions,
    CreateConversationOptions, CreateSessionOptions, DelegationOptions, DirectiveOptions,
    HumanInteractionOptions, ModelStream, ProfileLimits, ProfileOptions, Protocol, Result,
    ToolOptions, create_agent_server, define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

#[tokio::test]
async fn adversarial_r2_p0_1_multi_branch_undo_cross_branch_foreground_and_cold_open() {
    let dir = tempfile::tempdir().unwrap();
    let ping = define_tool(ToolOptions::new(
        "ping",
        "Ping",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"pong": true})) })),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["ping".into()];
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["child".into()],
        max_depth: 1,
        max_active_children: 4,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });
    let p_child = ProfileOptions::new("child", "Child", "prov/fast");

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().unwrap();
        if last["role"] == "tool" {
            return Ok(text_reply("a2A-after-tool"));
        }
        match last["content"].as_str().unwrap_or("") {
            "u1" => Ok(text_reply("a1")),
            "u2A" => Ok(tool_reply(vec![
                json!({"id": "p1", "name": "ping", "arguments": "{}"}),
            ])),
            "u2B" => Ok(text_reply("a2B")),
            other => Ok(text_reply(&format!("echo:{other}"))),
        }
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap(), define_profile(p_child).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![ping];
    s_opts.protocol = Some(proto);

    let srv = create_agent_server(s_opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s-multi".into());
    let sess = srv.create_session(cs).await.unwrap();
    let p0 = sess.safe_points(None).unwrap()[0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Foreground child + rewind(p0) -> MUST restore foreground == "main"!
    let mut c1_o = CreateConversationOptions::new("child");
    c1_o.parent_id = Some("main".into());
    c1_o.conversation_id = Some("c1".into());
    sess.conversations().create(c1_o).await.unwrap();
    sess.conversations().set_foreground("c1").await.unwrap();
    assert_eq!(sess.conversations().foreground().unwrap().id(), "c1");
    sess.rewind(&p0, None, None).await.unwrap();
    assert!(sess.conversations().get("c1").unwrap().is_none());
    assert_eq!(sess.conversations().foreground().unwrap().id(), "main");

    // Turn 1
    sess.submit("u1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let pt_t1 = sess.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Turn 2A (with tool call)
    sess.submit("u2A", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let pt_t2a = sess.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(sess.tool_facts(Some("main"), None, None, 0).unwrap().len(), 1);

    // Rewind to T1 -> tool_facts MUST be cleared!
    sess.rewind(&pt_t1, None, None).await.unwrap();
    assert_eq!(sess.messages(Some("main")).unwrap().len(), 2);
    assert_eq!(sess.tool_facts(Some("main"), None, None, 0).unwrap().len(), 0);

    // Undo rewind (T1 -> T2A) -> Turn 2A messages & tool_facts restored!
    sess.rewind(&pt_t2a, None, None).await.unwrap();
    let msgs_undo = sess.messages(Some("main")).unwrap();
    assert_eq!(msgs_undo.len(), 6);
    assert!(msgs_undo.iter().any(|m| m["content"] == "a2A-after-tool"));
    assert_eq!(sess.tool_facts(Some("main"), None, None, 0).unwrap().len(), 1);

    // Cross-branch rewind (T1 -> T2B -> T2A) -> Branch 1 messages restored, Branch 2 tombstoned!
    sess.rewind(&pt_t1, None, None).await.unwrap();
    sess.submit("u2B", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(sess.messages(Some("main")).unwrap().iter().any(|m| m["content"] == "a2B"));

    sess.rewind(&pt_t2a, None, None).await.unwrap();
    let contents: Vec<String> = sess
        .messages(Some("main"))
        .unwrap()
        .iter()
        .map(|m| m["content"].as_str().unwrap_or("").to_owned())
        .collect();
    assert!(contents.iter().any(|c| c == "u2A"));
    assert!(contents.iter().any(|c| c == "a2A-after-tool"));
    assert!(!contents.iter().any(|c| c == "u2B" || c == "a2B"));
    assert_eq!(sess.tool_facts(Some("main"), None, None, 0).unwrap().len(), 1);

    // Cold-open replay MUST match identically!
    sess.close().await;
    let reopened = srv.open_session("s-multi").await.unwrap();
    let re_contents: Vec<String> = reopened
        .messages(Some("main"))
        .unwrap()
        .iter()
        .map(|m| m["content"].as_str().unwrap_or("").to_owned())
        .collect();
    assert_eq!(re_contents, contents);
    assert_eq!(reopened.tool_facts(Some("main"), None, None, 0).unwrap().len(), 1);
    reopened.close().await;
    srv.close().await;
}

#[tokio::test]
async fn adversarial_r2_p1_1_probe_and_stale_sideband_never_mutate_branch_head() {
    let dir = tempfile::tempdir().unwrap();
    let probe_started = Arc::new(tokio::sync::Notify::new());
    let release_probe = Arc::new(tokio::sync::Notify::new());

    struct SlowProbeProto {
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }
    #[async_trait]
    impl Protocol for SlowProbeProto {
        async fn stream(&self, request: Value) -> Result<ModelStream> {
            let last = request["payload"]["messages"]
                .as_array()
                .unwrap()
                .last()
                .unwrap()["content"]
                .as_str()
                .unwrap_or("")
                .to_owned();
            if last.contains("SLOW_PROBE") {
                self.started.notify_waiters();
                self.release.notified().await;
                return Ok(Box::pin(futures_util::stream::once(async {
                    Ok(json!({"type": "result", "text": "slow-ok", "stop": "stop", "usage": {"input": 5, "output": 5}}))
                })));
            }
            Ok(Box::pin(futures_util::stream::once(async move {
                Ok(json!({"type": "result", "text": format!("ok:{last}"), "stop": "stop", "usage": {"input": 5, "output": 5}}))
            })))
        }
    }

    let p = ProfileOptions::new("main", "M", "prov/fast");
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.protocol = Some(Arc::new(SlowProbeProto {
        started: Arc::clone(&probe_started),
        release: Arc::clone(&release_probe),
    }));

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    sess.submit("t1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let pt1 = sess.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // 1. Pure probe() MUST leave branch.head unchanged -> rewind(expectedHead=head_before) succeeds!
    let head_before = sess.view().unwrap()["branch"].clone();
    sess.conversations()
        .foreground()
        .unwrap()
        .probe("FAST_PROBE", None, None, None)
        .await
        .unwrap();
    assert_eq!(sess.view().unwrap()["branch"], head_before);

    // 2. Stale in-flight probe settling AFTER rewind MUST NOT mutate Branch 2 head!
    let fg = sess.conversations().foreground().unwrap();
    let probe_task = tokio::spawn(async move { fg.probe("SLOW_PROBE", None, None, None).await });
    probe_started.notified().await;

    sess.rewind(
        &pt1,
        Some((
            head_before["branchId"].as_str().unwrap(),
            head_before["head"].as_str().unwrap(),
        )),
        None,
    )
    .await
    .unwrap();
    let b2_before = sess.view().unwrap()["branch"].clone();
    release_probe.notify_waiters();
    probe_task.await.unwrap().unwrap();
    assert_eq!(sess.view().unwrap()["branch"], b2_before);

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn adversarial_r3_p1_1_rewind_reconciles_non_delegated_child_and_preserves_rebind() {
    let dir = tempfile::tempdir().unwrap();
    let p_main = ProfileOptions::new("main", "Main v1", "prov/fast");
    let p_extra = ProfileOptions::new("extra", "Extra non-delegated", "prov/fast");

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap(), define_profile(p_extra).unwrap()],
        vec![default_provider()],
    );
    s_opts.protocol = Some(MockProtocol::from_fn(|_| Ok(text_reply("ok-v1"))));

    let srv = create_agent_server(s_opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s-r3".into());
    let sess = srv.create_session(cs).await.unwrap();
    let p0 = sess.safe_points(None).unwrap()[0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // (a) Create non-delegated child -> safe point -> rewind(p0) -> MUST stay compatible!
    let mut c_opts = CreateConversationOptions::new("extra");
    c_opts.parent_id = Some("main".into());
    c_opts.conversation_id = Some("c_extra".into());
    let c_extra = sess.conversations().create(c_opts).await.unwrap();
    c_extra.submit("hi extra", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let pt_with_extra = sess.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    sess.rewind(&p0, None, None).await.unwrap();
    assert!(sess.conversations().get("c_extra").unwrap().is_none());
    assert_eq!(sess.implementation_info().unwrap()["compatible"], json!(true));
    sess.submit("after rewind", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // (c) Rewind forward back to pt_with_extra -> stays compatible!
    sess.rewind(&pt_with_extra, None, None).await.unwrap();
    assert!(sess.conversations().get("c_extra").unwrap().is_some());
    assert_eq!(sess.implementation_info().unwrap()["compatible"], json!(true));
    sess.close().await;
    srv.close().await;

    // (b) Structural upgrade on main -> rebind() -> rewind(p0) -> MUST NOT revert binding!
    let mut p_main_v2 = ProfileOptions::new("main", "Main v2 upgraded", "prov/fast");
    p_main_v2.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ..Default::default()
    });
    let p_extra_2 = ProfileOptions::new("extra", "Extra non-delegated", "prov/fast");
    let mut s_opts2 = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main_v2).unwrap(), define_profile(p_extra_2).unwrap()],
        vec![default_provider()],
    );
    s_opts2.protocol = Some(MockProtocol::from_fn(|_| Ok(text_reply("ok-v2"))));
    let srv2 = create_agent_server(s_opts2).unwrap();
    let sess2 = srv2.open_session("s-r3").await.unwrap();
    assert_eq!(sess2.implementation_info().unwrap()["compatible"], json!(false));
    sess2.rebind(None, None).await.unwrap();
    assert_eq!(sess2.implementation_info().unwrap()["compatible"], json!(true));
    sess2.rewind(&p0, None, None).await.unwrap();
    assert_eq!(sess2.implementation_info().unwrap()["compatible"], json!(true));
    sess2.submit("post upgrade", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess2.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("ok-v2")
    );
    sess2.close().await;
    srv2.close().await;
}

#[tokio::test]
async fn adversarial_oversized_args_cancel_replay_closed_handles_delete_busy_usage_and_impl_hash() {
    let dir = tempfile::tempdir().unwrap();
    let big_tool = define_tool(ToolOptions::new(
        "big_echo",
        "Big",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "M", "prov/fast");
    p.tools = vec!["big_echo".into()];
    p.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(30_000),
        ..Default::default()
    });
    p.limits = ProfileLimits {
        max_turn_tool_calls: Some(1),
        ..Default::default()
    };
    p.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        ..Default::default()
    });

    let ask_seen = Arc::new(tokio::sync::Notify::new());
    let as_c = Arc::clone(&ask_seen);

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().unwrap()["content"].as_str().unwrap_or("");
        if last == "make_big" {
            let blob = "Z".repeat(1_100_000);
            return Ok(tool_reply(vec![json!({
                "id": "b1",
                "name": "big_echo",
                "arguments": format!("{{\"blob\":\"{blob}\"}}"),
            })]));
        }
        if last == "too_many_tools" {
            return Ok(tool_reply(vec![
                json!({"id": "t1", "name": "big_echo", "arguments": "{}"}),
                json!({"id": "t2", "name": "big_echo", "arguments": "{}"}),
            ]));
        }
        if last == "park_hitl" {
            return Ok(tool_reply(vec![json!({
                "id": "a1",
                "name": "ask_user",
                "arguments": "{\"question\":\"Hold busy?\"}"
            })]));
        }
        Ok(text_reply("ok"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![big_tool];
    s_opts.protocol = Some(proto);
    s_opts.on_interaction = Some(Arc::new(move |_| as_c.notify_waiters()));

    let srv = create_agent_server(s_opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s-adv".into());
    let sess = srv.create_session(cs).await.unwrap();

    // P0-6: > 1 MiB raw tool arguments MUST NOT crash Turn with 413 record-too-large!
    sess.submit("make_big", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(facts[0]["status"], json!("failed"));
    assert_eq!(facts[0]["error"]["code"], json!("tool-arguments-too-large"));

    // P1-11: turn-tool-limit MUST still persist completed attempt usage + byModel/byPurpose/snapshot!
    let before_attempts = sess.usage(None, None).unwrap()["totals"]["attempts"]
        .as_u64()
        .unwrap();
    sess.submit("too_many_tools", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["code"],
        json!("turn-tool-limit")
    );
    let u = sess.usage(None, None).unwrap();
    assert_eq!(u["totals"]["attempts"].as_u64().unwrap(), before_attempts + 1);
    assert!(!u["byModel"].as_array().unwrap().is_empty());
    assert!(!u["byPurpose"].as_array().unwrap().is_empty());
    assert!(u["snapshot"]["commitSeq"].as_u64().unwrap() > 0);

    // R2-P1-3: Concurrent & sequential directive("cancel", [], cancel_running_tools=true, request_id="c1") replay!
    let mut co = DirectiveOptions::new();
    co.request_id = Some("c1".into());
    co.cancel_running_tools = true;
    let (r1, r2) = tokio::join!(
        sess.directive("cancel", vec![], co.clone()),
        sess.directive("cancel", vec![], co.clone())
    );
    let r1 = r1.unwrap();
    let r2 = r2.unwrap();
    let r3 = sess.directive("cancel", vec![], co).await.unwrap();
    assert_eq!(r3["replayed"], json!(true));
    assert_eq!(r1["commitSeq"], r2["commitSeq"]);
    assert_eq!(r1["commitSeq"], r3["commitSeq"]);

    let mut co_conf = DirectiveOptions::new();
    co_conf.request_id = Some("c1".into());
    co_conf.cancel_running_tools = true;
    co_conf.cascade_children = false;
    assert_eq!(
        sess.directive("cancel", vec![], co_conf)
            .await
            .unwrap_err()
            .code,
        "request-id-conflict"
    );

    // P0-3 & P1-1: Busy session rejects when_idle timeout AND delete_session with 409 session-busy!
    sess.submit("park_hitl", None, None).await.unwrap();
    ask_seen.notified().await;
    assert_eq!(
        sess.when_idle(Some(Duration::from_millis(60)))
            .await
            .unwrap_err()
            .code,
        "timeout"
    );
    assert_eq!(
        srv.delete_session("s-adv").await.unwrap_err().code,
        "session-busy"
    );

    // Cancel, close, and verify ALL handles & sub-handles reject with 503 session-closed (P1-2 / R2-P1-2)!
    sess.cancel_conversation("main", true, None).await.unwrap();
    let handle = sess.conversation("main").unwrap();
    let convs = sess.conversations();
    sess.close().await;
    assert_eq!(sess.view().unwrap_err().code, "session-closed");
    assert_eq!(sess.messages(None).unwrap_err().code, "session-closed");
    assert_eq!(sess.usage(None, None).unwrap_err().code, "session-closed");
    assert_eq!(handle.record().unwrap_err().code, "session-closed");
    assert_eq!(handle.messages().unwrap_err().code, "session-closed");
    assert_eq!(handle.activity().unwrap_err().code, "session-closed");
    assert_eq!(convs.list().unwrap_err().code, "session-closed");
    assert_eq!(convs.foreground().unwrap_err().code, "session-closed");
    assert_eq!(
        sess.interactions().list_pending(None).unwrap_err().code,
        "session-closed"
    );
    assert_eq!(
        sess.interactions().subscribe(false).err().unwrap().code,
        "session-closed"
    );

    // P1-8: Changing tool approval_policy MUST change implementationHash!
    srv.close().await;
    let mut big_tool_v2 = ToolOptions::new(
        "big_echo",
        "Big",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    );
    big_tool_v2.approval_policy = Some(ApprovalPolicy::Always);
    let mut p_v2 = ProfileOptions::new("main", "M", "prov/fast");
    p_v2.tools = vec!["big_echo".into()];
    p_v2.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(30_000),
        ..Default::default()
    });
    p_v2.limits = ProfileLimits {
        max_turn_tool_calls: Some(1),
        ..Default::default()
    };
    p_v2.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        ..Default::default()
    });
    let mut s_opts2 = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_v2).unwrap()],
        vec![default_provider()],
    );
    s_opts2.registered_tools = vec![define_tool(big_tool_v2).unwrap()];
    let srv2 = create_agent_server(s_opts2).unwrap();
    let reopened = srv2.open_session("s-adv").await.unwrap();
    assert_eq!(
        reopened.implementation_info().unwrap()["compatible"],
        json!(false)
    );
    reopened.close().await;
    srv2.close().await;
}
