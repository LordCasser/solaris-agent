//! Adversarial regression tests closing all Carbon Rust Round-2 Review findings & test gaps
//! (`R2-P1-1` through `R2-P1-6`, `R2-P2-1`, `R2-P2-2`). (`R2-P0-1` stdio MCP cancellation &
//! bounded close is verified directly in `runtime::tools::mcp::stdio::tests` under `--features mcp`.)

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CompactionOptions, ContextOptions, CreateSessionOptions, DirectiveOptions,
    Error, HumanInteractionOptions, ModelStream, ProfileOptions, Protocol, ToolOptions,
    ToolSchedulingOptions, create_agent_server, define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

/// R2-P1-1 & R2-P2-2:
/// - Cancelling a conversation with a dispatched non-idempotent (`idempotent: Some(false)`) running
///   tool MUST write `"result-unknown"` + `effectUncertain: true` to BOTH `tool_facts` AND the
///   paired `role: "tool"` message receipt (NEVER generic `"cancelled"`).
/// - Closing a session with a dispatched non-idempotent running tool MUST classify BOTH `tool_facts`
///   and the paired `role: "tool"` message receipt as `"result-unknown"` + `effectUncertain: true`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2_p1_1_and_p2_2_cancel_and_close_dispatched_non_idempotent_tool_result_unknown() {
    // Part A: conversation cancel
    {
        let dir = tempfile::tempdir().unwrap();
        let started = Arc::new(tokio::sync::Notify::new());
        let started_c = Arc::clone(&started);

        let mut side_effect_opts = ToolOptions::new(
            "wire_transfer",
            "Non-idempotent external transfer",
            json!({"type": "object"}),
            Arc::new(move |_, _| {
                let st = Arc::clone(&started_c);
                Box::pin(async move {
                    st.notify_one();
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    Ok(json!({"transferred": true}))
                })
            }),
        );
        side_effect_opts.idempotent = Some(false);
        let side_effect_tool = define_tool(side_effect_opts).unwrap();

        let mut p = ProfileOptions::new("main", "Cancel non-idempotent test", "prov/fast");
        p.tools = vec!["wire_transfer".into()];

        let step = Arc::new(AtomicUsize::new(0));
        let step_c = Arc::clone(&step);
        let proto = MockProtocol::from_fn(move |_| {
            if step_c.fetch_add(1, Ordering::SeqCst) == 0 {
                return Ok(tool_reply(vec![json!({
                    "id": "tx-1",
                    "name": "wire_transfer",
                    "arguments": "{}"
                })]));
            }
            Ok(text_reply("after-cancel"))
        });

        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.registered_tools = vec![side_effect_tool];
        opts.protocol = Some(proto);

        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("main"))
            .await
            .unwrap();
        sess.submit("transfer funds", None, None).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), started.notified())
            .await
            .expect("wire_transfer must start executing");
        tokio::time::sleep(Duration::from_millis(30)).await;

        sess.cancel_conversation("main", true, None).await.unwrap();

        let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0]["status"], json!("failed"));
        assert_eq!(facts[0]["error"]["code"], json!("result-unknown"));
        assert_eq!(facts[0]["error"]["effectUncertain"], json!(true));
        assert_eq!(facts[0]["effectUncertain"], json!(true));

        let msgs = sess.messages(Some("main")).unwrap();
        let tool_msg = msgs
            .iter()
            .find(|m| m["role"] == "tool" && m["callId"] == "tx-1")
            .expect("paired tool message MUST exist after cancel");
        assert_eq!(tool_msg["isError"], json!(true));
        let content_str = tool_msg["content"].as_str().unwrap();
        assert!(
            content_str.contains("result-unknown"),
            "paired tool message content MUST carry result-unknown (not generic cancelled), got: {content_str}"
        );
        assert!(
            !content_str.contains("\"code\":\"cancelled\""),
            "paired tool message MUST NOT fall back to generic cancelled: {content_str}"
        );

        sess.close().await;
        srv.close().await;
    }

    // Part B (R2-P2-2): Session::close() with dispatched non-idempotent running tool
    {
        let dir = tempfile::tempdir().unwrap();
        let started = Arc::new(tokio::sync::Notify::new());
        let started_c = Arc::clone(&started);

        let mut side_effect_opts = ToolOptions::new(
            "wire_transfer",
            "Non-idempotent external transfer",
            json!({"type": "object"}),
            Arc::new(move |_, _| {
                let st = Arc::clone(&started_c);
                Box::pin(async move {
                    st.notify_one();
                    tokio::time::sleep(Duration::from_secs(30)).await;
                    Ok(json!({"transferred": true}))
                })
            }),
        );
        side_effect_opts.idempotent = Some(false);
        let side_effect_tool = define_tool(side_effect_opts).unwrap();

        let mut p = ProfileOptions::new("main", "Close non-idempotent test", "prov/fast");
        p.tools = vec!["wire_transfer".into()];
        let prof_def = define_profile(p).unwrap();

        let proto = MockProtocol::from_fn(move |_| {
            Ok(tool_reply(vec![json!({
                "id": "tx-close-1",
                "name": "wire_transfer",
                "arguments": "{}"
            })]))
        });

        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![prof_def.clone()],
            vec![default_provider()],
        );
        opts.registered_tools = vec![side_effect_tool.clone()];
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);

        let srv = create_agent_server(opts).unwrap();
        let mut create = CreateSessionOptions::new("main");
        create.session_id = Some("close-non-idempotent".into());
        let sess = srv.create_session(create).await.unwrap();
        sess.submit("transfer before close", None, None).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), started.notified())
            .await
            .expect("wire_transfer must start before close");
        tokio::time::sleep(Duration::from_millis(30)).await;

        sess.close().await;
        srv.close().await;

        // Reopen from disk and verify persisted closing receipts preserve result-unknown!
        let mut opts2 = AgentServerOptions::new(
            dir.path(),
            vec![prof_def],
            vec![default_provider()],
        );
        opts2.registered_tools = vec![side_effect_tool];
        opts2.protocol = Some(proto);
        let srv2 = create_agent_server(opts2).unwrap();
        let reopened = srv2.open_session("close-non-idempotent").await.unwrap();

        let facts = reopened.tool_facts(Some("main"), None, None, 0).unwrap();
        assert_eq!(facts.len(), 1);
        assert_eq!(facts[0]["status"], json!("failed"));
        assert_eq!(facts[0]["error"]["code"], json!("result-unknown"));
        assert_eq!(facts[0]["error"]["effectUncertain"], json!(true));
        assert_eq!(facts[0]["effectUncertain"], json!(true));

        let msgs = reopened.messages(Some("main")).unwrap();
        let tool_msg = msgs
            .iter()
            .find(|m| m["role"] == "tool" && m["callId"] == "tx-close-1")
            .expect("paired tool message MUST exist after close");
        let content_str = tool_msg["content"].as_str().unwrap();
        assert!(
            content_str.contains("result-unknown"),
            "close() paired tool message MUST carry result-unknown, got: {content_str}"
        );

        reopened.close().await;
        srv2.close().await;
    }
}

/// R2-P1-2:
/// 1. `reclaim_queued_inputs` participates in directive fingerprint: replaying same `requestId`
///    with `Some(false)` vs `Some(true)` returns `409 request-id-conflict` on both `cancel` and `interrupt`.
/// 2. `cancel` with `reclaim_queued_inputs: Some(false)` automatically drains preserved queued
///    `followUp`s without calling `resume()` or `when_idle()`.
/// 3. `interrupt` with `reclaim_queued_inputs: Some(true)` cancels queued `followUp`s in Case 2 (`paused`)
///    and Case 1 (`idle`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2_p1_2_reclaim_queued_inputs_fingerprint_conflict_interrupt_reclaim_and_cancel_drain() {
    let dir = tempfile::tempdir().unwrap();
    let slow_started = Arc::new(tokio::sync::Notify::new());
    let slow_started_c = Arc::clone(&slow_started);

    let slow_tool = define_tool(ToolOptions::new(
        "slow_work",
        "Slow tool",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let st = Arc::clone(&slow_started_c);
            Box::pin(async move {
                st.notify_one();
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(json!({"ok": true}))
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "Reclaim test", "prov/fast");
    p.tools = vec!["slow_work".into()];

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        let has_tool = msgs
            .iter()
            .rev()
            .take_while(|m| m["role"] != "user")
            .any(|m| m["role"] == "tool");
        if last_user == "start-slow" && !has_tool {
            return Ok(tool_reply(vec![json!({
                "id": "sw1",
                "name": "slow_work",
                "arguments": "{}"
            })]));
        }
        Ok(text_reply(&format!("replied:{last_user}")))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![slow_tool];
    opts.protocol = Some(proto);

    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Start slow turn and queue a followUp
    sess.submit("start-slow", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), slow_started.notified())
        .await
        .expect("slow_work must start");
    tokio::time::sleep(Duration::from_millis(20)).await;

    sess.directive(
        "followUp",
        vec![json!({"type": "message", "content": "preserved-followup"})],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();

    // Cancel with reclaim_queued_inputs = Some(false) and explicit requestId
    let mut cancel_opts = DirectiveOptions::new();
    cancel_opts.request_id = Some("req-cancel-keep".into());
    cancel_opts.reclaim_queued_inputs = Some(false);
    sess.directive("cancel", vec![], cancel_opts.clone())
        .await
        .unwrap();

    // Exact replay succeeds with replayed=true
    let replay_ok = sess.directive("cancel", vec![], cancel_opts).await.unwrap();
    assert_eq!(replay_ok["replayed"], json!(true));

    // Same requestId with reclaim_queued_inputs = Some(true) MUST return 409 request-id-conflict!
    let mut conflict_opts = DirectiveOptions::new();
    conflict_opts.request_id = Some("req-cancel-keep".into());
    conflict_opts.reclaim_queued_inputs = Some(true);
    let err = sess
        .directive("cancel", vec![], conflict_opts)
        .await
        .unwrap_err();
    assert_eq!(err.code, "request-id-conflict");
    assert_eq!(err.status, 409);

    // WITHOUT calling resume() or when_idle(), the preserved followUp MUST drain and finish on its own!
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        let turns = sess.turns(Some("main")).unwrap();
        if turns
            .iter()
            .any(|t| t["status"] == "completed" && t["output"] == "replied:preserved-followup")
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "preserved followUp MUST auto-drain after cancel(reclaim_queued_inputs=false) without resume/when_idle; turns={turns:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    // Verify interrupt reclaim_queued_inputs fingerprint conflict + Case 2 (paused) reclaim!
    let mut int_opts_false = DirectiveOptions::new();
    int_opts_false.request_id = Some("req-int-fp".into());
    int_opts_false.reclaim_queued_inputs = Some(false);
    sess.directive("interrupt", vec![], int_opts_false)
        .await
        .unwrap();
    let mut int_opts_true = DirectiveOptions::new();
    int_opts_true.request_id = Some("req-int-fp".into());
    int_opts_true.reclaim_queued_inputs = Some(true);
    let int_err = sess
        .directive("interrupt", vec![], int_opts_true)
        .await
        .unwrap_err();
    assert_eq!(int_err.code, "request-id-conflict");
    assert_eq!(int_err.status, 409);

    // Case 2 (paused): start turn -> queue followUp -> pause with empty interrupt([]) ->
    // send interrupt([], reclaim_queued_inputs=Some(true)) on PAUSED conv -> queued followUp cancelled!
    sess.submit("start-slow", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), slow_started.notified())
        .await
        .expect("second slow_work must start");
    sess.directive(
        "followUp",
        vec![json!({"type": "message", "content": "should-be-reclaimed-on-paused"})],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    let mut pause_opts = DirectiveOptions::new();
    pause_opts.cancel_running_tools = true;
    pause_opts.reclaim_queued_inputs = Some(false);
    sess.directive("interrupt", vec![], pause_opts)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(4))).await.unwrap();
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["lifecycle"],
        json!("paused")
    );

    // Now on PAUSED conversation, issue interrupt([], reclaim_queued_inputs=Some(true))
    let mut reclaim_paused = DirectiveOptions::new();
    reclaim_paused.reclaim_queued_inputs = Some(true);
    sess.directive("interrupt", vec![], reclaim_paused)
        .await
        .unwrap();

    // Resume the paused turn and finish; "should-be-reclaimed-on-paused" must NEVER appear!
    sess.resume(Some("main")).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(4))).await.unwrap();
    let msgs = sess.messages(Some("main")).unwrap();
    assert!(
        !msgs
            .iter()
            .any(|m| m["content"] == "should-be-reclaimed-on-paused"),
        "queued followUp MUST be cancelled by interrupt(reclaim_queued_inputs=true) on paused conv"
    );

    sess.close().await;
    srv.close().await;
}

/// R2-P1-3:
/// - Once `Session::close()` begins async drain, concurrent `submit()` / `directive()` MUST be
///   rejected immediately with `503 session-closed` (NEVER admitted mid-drain).
/// - A caller already parked in `when_idle(None)` MUST wake promptly with `503 session-closed`
///   instead of hanging forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r2_p1_3_close_rejects_concurrent_mutators_during_drain_and_wakes_when_idle() {
    let dir = tempfile::tempdir().unwrap();
    let tool_started = Arc::new(tokio::sync::Notify::new());
    let tool_started_c = Arc::clone(&tool_started);

    // Non-cooperative tool takes 250ms to wind down so Session::close() stays in async drain long enough
    // for concurrent mutators and parked when_idle(None) to race against it!
    let slow_t = define_tool(ToolOptions::new(
        "drain_tool",
        "Holds turn active during close drain",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let st = Arc::clone(&tool_started_c);
            Box::pin(async move {
                st.notify_one();
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(json!({"done": true}))
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "Close drain test", "prov/fast");
    p.tools = vec!["drain_tool".into()];

    let proto = MockProtocol::from_fn(|_| {
        Ok(tool_reply(vec![json!({
            "id": "dt1",
            "name": "drain_tool",
            "arguments": "{}"
        })]))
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
    sess.submit("run drain tool", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), tool_started.notified())
        .await
        .expect("drain_tool must start");

    // Park a waiter in when_idle(None) BEFORE close() starts!
    let sess_idle = Arc::clone(&sess);
    let idle_waiter = tokio::spawn(async move { sess_idle.when_idle(None).await });
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Start close() concurrently while attempting submit() and directive() during drain!
    let sess_close = Arc::clone(&sess);
    let close_task = tokio::spawn(async move { sess_close.close().await });
    // Yield briefly so close() flips resources_closed = true and enters async drain
    tokio::time::sleep(Duration::from_millis(10)).await;

    let sub_err = sess
        .submit("must-reject-during-close", None, None)
        .await
        .unwrap_err();
    assert_eq!(sub_err.code, "session-closed");
    assert_eq!(sub_err.status, 503);

    let dir_err = sess
        .directive(
            "followUp",
            vec![json!({"type": "message", "content": "also-reject"})],
            DirectiveOptions::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(dir_err.code, "session-closed");
    assert_eq!(dir_err.status, 503);

    // Parked when_idle(None) MUST wake promptly with 503 session-closed!
    let idle_res = tokio::time::timeout(Duration::from_secs(2), idle_waiter)
        .await
        .expect("when_idle(None) MUST wake promptly on Session::close(), not hang!")
        .expect("idle_waiter must not panic");
    let idle_err = idle_res.expect_err("when_idle(None) MUST return session-closed error");
    assert_eq!(idle_err.code, "session-closed");
    assert_eq!(idle_err.status, 503);

    tokio::time::timeout(Duration::from_secs(3), close_task)
        .await
        .expect("close() must finish cleanly")
        .unwrap();
    srv.close().await;
}

/// R2-P1-4: Rapid `interrupt([])` -> immediate `directive("steer" | "interrupt", [message])`
/// fired the instant `lifecycle == "paused"` commits (racing post-pause driver cleanup across
/// multi-threaded workers) MUST NEVER strand the directive in Case 3!
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r2_p1_4_rapid_interrupt_pause_then_immediate_steer_or_interrupt_never_strands() {
    let dir = tempfile::tempdir().unwrap();
    let fast_tool = define_tool(ToolOptions::new(
        "quick_t",
        "Quick tool",
        json!({"type": "object"}),
        Arc::new(|_, _| {
            Box::pin(async {
                tokio::time::sleep(Duration::from_millis(15)).await;
                Ok(json!({"ok": true}))
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "Rapid pause directive race", "prov/fast");
    p.tools = vec!["quick_t".into()];

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_user.starts_with("start-round-")
            && !msgs
                .iter()
                .rev()
                .take_while(|m| m["role"] != "user")
                .any(|m| m["role"] == "tool")
        {
            return Ok(tool_reply(vec![json!({
                "id": format!("qt-{last_user}"),
                "name": "quick_t",
                "arguments": "{}"
            })]));
        }
        Ok(text_reply(&format!("resumed-ok:{last_user}")))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![fast_tool];
    opts.protocol = Some(proto);

    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    for round in 0..10 {
        let start_msg = format!("start-round-{round}");
        let resume_msg = format!("resume-msg-{round}");
        let control = if round % 2 == 0 { "steer" } else { "interrupt" };

        sess.submit(&start_msg, None, None).await.unwrap();
        // Issue empty interrupt([]) immediately so boundary_commit pauses the turn after quick_t
        sess.directive("interrupt", vec![], DirectiveOptions::new())
            .await
            .unwrap();

        // Spin tightly until journal commits lifecycle == "paused" (catching the exact window
        // while turn_driver is STILL running post-loop cleanup before running.store(false)!)
        let wait_deadline = Instant::now() + Duration::from_secs(3);
        while sess.conversation("main").unwrap().record().unwrap()["lifecycle"] != json!("paused") {
            assert!(
                Instant::now() < wait_deadline,
                "round {round}: conversation never reached paused"
            );
            tokio::task::yield_now().await;
        }

        // IMMEDIATELY send steer/interrupt with a message — MUST NOT strand on paused conv!
        sess.directive(
            control,
            vec![json!({"type": "message", "content": resume_msg})],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();

        sess.when_idle(Some(Duration::from_secs(4))).await.unwrap();
        let conv = sess.conversation("main").unwrap().record().unwrap();
        assert_eq!(
            conv["lifecycle"],
            json!("idle"),
            "round {round} ({control}): directive MUST resume paused turn and finish idle, not strand!"
        );
        let turns = sess.turns(Some("main")).unwrap();
        let last_out = turns.last().unwrap()["output"].as_str().unwrap_or("");
        assert_eq!(
            last_out,
            format!("resumed-ok:{resume_msg}"),
            "round {round} ({control}): resumed message MUST be processed!"
        );
    }

    sess.close().await;
    srv.close().await;
}

/// R2-P1-5: When `BlockingCompact` joins an older in-flight background compaction that does NOT
/// reduce tokens below `blocking_trigger_tokens`, its follow-up `run_blocking` pass MUST launch a
/// fresh second compaction sideband call and NEVER join the stale completed `in_flight` entry!
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r2_p1_5_blocking_compaction_second_pass_never_joins_stale_completed_entry() {
    let dir = tempfile::tempdir().unwrap();
    // contextTokens=1200, maxOutputTokens=200 => available_input_tokens=1000
    // soft_trigger_tokens=300 (0.30), blocking_trigger_tokens=600 (0.60)
    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {"id": "ctx", "contextTokens": 1200, "maxOutputTokens": 200},
        ],
    });

    let mut p = ProfileOptions::new("main", "Compaction race test", "prov/ctx");
    p.context = Some(ContextOptions {
        headroom_tokens: None,
        recall_synthesis: Some(false),
        compaction: Some(CompactionOptions {
            model: None,
            background_trigger_ratio: Some(0.30),
            blocking_limit_ratio: Some(0.60),
            prompt: None,
            tools_mode: None,
            ..Default::default()
        }),
        ..Default::default()
    });

    let compact_calls = Arc::new(AtomicUsize::new(0));
    let pass1_started = Arc::new(tokio::sync::Notify::new());
    let pass1_release = Arc::new(tokio::sync::Notify::new());

    struct TwoPassCompProto {
        compact_calls: Arc<AtomicUsize>,
        pass1_started: Arc<tokio::sync::Notify>,
        pass1_release: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl Protocol for TwoPassCompProto {
        async fn stream(&self, req: Value) -> Result<ModelStream, Error> {
            if req["payload"].get("responseFormat").is_some() {
                let n = self.compact_calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // Pass 1 (background): pause until Turn 3 enters BlockingCompact & joins us!
                    self.pass1_started.notify_one();
                    self.pass1_release.notified().await;
                    // Return invalid/empty plan so tokens stay >= blocking_trigger_tokens,
                    // forcing BlockingCompact to immediately trigger Pass 2!
                    let txt = "{\"spans\":[]}";
                    let ev = json!({
                        "type": "result",
                        "text": txt,
                        "blocks": [{"type": "text", "text": txt}],
                        "stop": "stop",
                        "usage": {"input": 10, "output": 5},
                    });
                    return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
                }
                // Pass 2 (fresh BlockingCompact retry): compact u_1..u_2 cleanly so tokens drop below limit!
                let txt = json!({
                    "spans": [
                        {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "brief"},
                        {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_3"}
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

            let ev = json!({
                "type": "result",
                "text": "ok-reply",
                "blocks": [{"type": "text", "text": "ok-reply"}],
                "stop": "stop",
                "usage": {"input": 10, "output": 5},
            });
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![provider],
    );
    opts.protocol = Some(Arc::new(TwoPassCompProto {
        compact_calls: Arc::clone(&compact_calls),
        pass1_started: Arc::clone(&pass1_started),
        pass1_release: Arc::clone(&pass1_release),
    }));

    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Turn 1: ~140 tokens (strictly below soft trigger 300 even under v0.18.0 1-unit threshold)
    sess.submit(&"ALPHA ".repeat(50), None, None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(4))).await.unwrap();
    assert_eq!(compact_calls.load(Ordering::SeqCst), 0);

    // Turn 2: adds ~260 tokens -> total ~400 tokens (>= soft trigger 300, < blocking 600)
    // => launches background compaction (Pass 1) which blocks on pass1_release!
    sess.submit(&"BETA ".repeat(140), None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), pass1_started.notified())
        .await
        .expect("background compaction Pass 1 must start");
    // Wait for Turn 2 to finish while Pass 1 stays blocked (`when_idle()` waits for in-flight
    // compaction per v0.20.0, so poll Turn 2 completion instead).
    let t2_deadline = Instant::now() + Duration::from_secs(4);
    while sess.conversation("main").unwrap().record().unwrap()["lifecycle"] != json!("idle")
        || sess.turns(Some("main")).unwrap().len() < 2
    {
        assert!(Instant::now() < t2_deadline, "Turn 2 must finish while Pass 1 stays blocked");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(compact_calls.load(Ordering::SeqCst), 1);

    // Turn 3: adds ~300 tokens -> total ~700 tokens (>= blocking 600, < available 1000)
    // => enters BlockingCompact, sees was_already_running == true, joins Pass 1!
    sess.submit(&"GAMMA ".repeat(160), None, None)
        .await
        .unwrap();
    // Wait until Turn 3 is inside BlockingCompact waiting on Pass 1
    let deadline = Instant::now() + Duration::from_secs(3);
    while sess.conversation("main").unwrap().activity().unwrap()["phase"] != json!("BlockingCompact") {
        assert!(Instant::now() < deadline, "Turn 3 must enter BlockingCompact");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Release Pass 1 -> Turn 3 sees tokens STILL >= blocking_trigger_tokens -> MUST launch fresh Pass 2!
    pass1_release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert_eq!(
        compact_calls.load(Ordering::SeqCst),
        2,
        "BlockingCompact follow-up pass MUST launch a fresh 2nd compaction instead of joining stale Pass 1!"
    );
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["status"],
        json!("completed")
    );

    sess.close().await;
    srv.close().await;
}

/// R2-P1-6 & R2-P2-1:
/// Simultaneous `resolve_interaction()` (`200 OK`) and `steer(message)` while `ask_user` is
/// suspended MUST NEVER overwrite a `200 OK` human answer with `"interrupted"`; whenever
/// `resolve_interaction` succeeds, the authoritative human answer MUST appear in history & model input.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn r2_p1_6_and_p2_1_ask_user_concurrent_resolve_and_steer_preserves_human_answer() {
    let dir = tempfile::tempdir().unwrap();
    let mut p = ProfileOptions::new("main", "HITL race test", "prov/fast");
    p.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(10_000),
        on_ask_timeout: Some("return_timeout_notice".into()),
        approval_timeout_ms: Some(10_000),
        approval_policy: None,
    });

    let ask_seen = Arc::new(AtomicBool::new(false));
    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if let Some(round_suffix) = last_user.strip_prefix("ask-race-") {
            let call_id = format!("au-race-{round_suffix}");
            let already_asked = msgs.iter().any(|m| {
                m["role"] == "tool" && m["callId"].as_str() == Some(call_id.as_str())
            });
            if !already_asked {
                ask_seen.store(true, Ordering::SeqCst);
                return Ok(tool_reply(vec![json!({
                    "id": call_id,
                    "name": "ask_user",
                    "arguments": "{\"question\":\"Approve choice?\"}"
                })]));
            }
        }
        Ok(text_reply("race-finished"))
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

    let mut resolved_wins = 0usize;
    for round in 0..8 {
        let mut sub = sess.interactions().subscribe(true).unwrap();
        sess.submit(&format!("ask-race-{round}"), None, None)
            .await
            .unwrap();
        let ev = loop {
            let next = tokio::time::timeout(Duration::from_secs(3), sub.next())
                .await
                .expect("must receive pending ask_user")
                .unwrap();
            if next["status"] == "pending" {
                break next;
            }
        };
        let iid = ev["interactionId"].as_str().unwrap().to_owned();
        let answer_text = format!("human-answer-{round}");

        // Race resolve_interaction AND steer(message) concurrently!
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);
        let s1 = Arc::clone(&sess);
        let s2 = Arc::clone(&sess);
        let iid_c = iid.clone();
        let ans_c = answer_text.clone();

        let t_resolve = tokio::spawn(async move {
            b1.wait().await;
            s1.interactions()
                .resolve(&iid_c, json!({"answer": ans_c}))
                .await
        });
        let t_steer = tokio::spawn(async move {
            b2.wait().await;
            s2.directive(
                "steer",
                vec![json!({"type": "message", "content": format!("steer-note-{round}")})],
                DirectiveOptions::new(),
            )
            .await
        });

        let (res_r, res_s) = tokio::join!(t_resolve, t_steer);
        let resolve_out = res_r.unwrap();
        res_s.unwrap().unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let call_id = format!("au-race-{round}");
        let msgs = sess.messages(Some("main")).unwrap();
        let tool_msg = msgs
            .iter()
            .find(|m| m["role"] == "tool" && m["callId"] == call_id)
            .expect("ask_user tool receipt MUST exist");
        let content_str = tool_msg["content"].as_str().unwrap();

        if resolve_out.is_ok() {
            resolved_wins += 1;
            // Whenever resolve returned 200 OK, the authoritative human answer MUST be preserved!
            assert!(
                content_str.contains(&answer_text),
                "round {round}: resolve_interaction returned 200 OK, so tool receipt MUST preserve '{answer_text}' instead of overwriting with interrupted; got: {content_str}"
            );
            assert_eq!(tool_msg["isError"], json!(false));
            assert_eq!(
                sess.interactions().get(&iid).unwrap().unwrap()["status"],
                json!("resolved")
            );
        } else {
            // If steer won the race before resolve committed, interaction is cancelled & resolve returned 409!
            let err = resolve_out.unwrap_err();
            assert_eq!(err.status, 409);
            assert_eq!(tool_msg["isError"], json!(true));
            assert!(
                content_str.contains("cancelled") || content_str.contains("interrupted"),
                "round {round}: when steer won, tool receipt should reflect cancellation/interruption; got: {content_str}"
            );
            assert_eq!(
                sess.interactions().get(&iid).unwrap().unwrap()["status"],
                json!("cancelled")
            );
        }
    }

    // Sanity: at least one round had resolve win (or force one deterministic resolve-before-steer round)
    if resolved_wins == 0 {
        let mut sub = sess.interactions().subscribe(true).unwrap();
        sess.submit("ask-race-det", None, None).await.unwrap();
        let ev = loop {
            let next = tokio::time::timeout(Duration::from_secs(3), sub.next())
                .await
                .unwrap()
                .unwrap();
            if next["status"] == "pending" {
                break next;
            }
        };
        let iid = ev["interactionId"].as_str().unwrap().to_owned();
        sess.interactions()
            .resolve(&iid, json!({"answer": "det-human-answer"}))
            .await
            .unwrap();
        sess.directive(
            "steer",
            vec![json!({"type": "message", "content": "steer-after-resolve"})],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let msgs = sess.messages(Some("main")).unwrap();
        let tool_msg = msgs
            .iter()
            .find(|m| m["role"] == "tool" && m["callId"] == "au-race-det")
            .unwrap();
        assert!(
            tool_msg["content"]
                .as_str()
                .unwrap()
                .contains("det-human-answer")
        );
    }

    sess.close().await;
    srv.close().await;
}

/// R3-P0-1: Layer 2 `maxConcurrentTools: 2` with a batch of 4 slow tools (2 running, 2 queued in
/// `TurnScheduler.queue`) followed by `directive("interrupt", [message], {cancel_running_tools: true})`
/// MUST NOT self-deadlock on `Session.state`; queued calls MUST be recorded `"not-executed"` with 0
/// invocations and the redirected turn MUST complete cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r3_p0_1_interrupt_cancel_running_tools_with_queued_scheduler_calls_no_deadlock() {
    let dir = tempfile::tempdir().unwrap();
    let invocations = Arc::new(AtomicUsize::new(0));
    let inv_c = Arc::clone(&invocations);
    let two_running = Arc::new(tokio::sync::Notify::new());
    let two_c = Arc::clone(&two_running);

    let slot_tool = define_tool(ToolOptions::new(
        "slot_work",
        "Slow tool respecting cancel signal",
        json!({"type": "object", "properties": {"idx": {"type": "integer"}}}),
        Arc::new(move |_, mut ctx| {
            let inv = Arc::clone(&inv_c);
            let notify = Arc::clone(&two_c);
            Box::pin(async move {
                let n = inv.fetch_add(1, Ordering::SeqCst) + 1;
                if n == 2 {
                    notify.notify_one();
                }
                loop {
                    if *ctx.cancel.borrow() {
                        return Err(Error::new("cancelled", 499));
                    }
                    tokio::select! {
                        _ = ctx.cancel.changed() => {}
                        _ = tokio::time::sleep(Duration::from_secs(10)) => return Ok(json!({"slow": true})),
                    }
                }
            })
        }),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "Queued interrupt test", "prov/fast");
    p.tools = vec!["slot_work".into()];
    p.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(2),
        serial_tools: Vec::new(),
    });

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_user == "launch-four"
            && !msgs
                .iter()
                .rev()
                .take_while(|m| m["role"] != "user")
                .any(|m| m["role"] == "tool")
        {
            return Ok(tool_reply(vec![
                json!({"id": "q1", "name": "slot_work", "arguments": "{\"idx\":1}"}),
                json!({"id": "q2", "name": "slot_work", "arguments": "{\"idx\":2}"}),
                json!({"id": "q3", "name": "slot_work", "arguments": "{\"idx\":3}"}),
                json!({"id": "q4", "name": "slot_work", "arguments": "{\"idx\":4}"}),
            ]));
        }
        Ok(text_reply(&format!("redirected:{last_user}")))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![slot_tool];
    opts.protocol = Some(proto);

    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    sess.submit("launch-four", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), two_running.notified())
        .await
        .expect("2 running calls must start while 2 remain queued in TurnScheduler");
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        invocations.load(Ordering::SeqCst),
        2,
        "only 2 of 4 calls may run concurrently under maxConcurrentTools=2"
    );

    // Issue interrupt(cancel_running_tools=true) while q3 & q4 are queued — MUST NOT deadlock!
    let mut int_opts = DirectiveOptions::new();
    int_opts.cancel_running_tools = true;
    tokio::time::timeout(
        Duration::from_secs(3),
        sess.directive(
            "interrupt",
            vec![json!({"type": "message", "content": "pivot-now"})],
            int_opts,
        ),
    )
    .await
    .expect("interrupt(cancel_running_tools=true) with queued tools MUST NOT deadlock")
    .unwrap();

    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Verify queued calls NEVER executed and were recorded as "not-executed"
    assert_eq!(
        invocations.load(Ordering::SeqCst),
        2,
        "queued calls q3 & q4 MUST have 0 invocations after interrupt(cancel_running_tools=true)"
    );
    let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(facts.len(), 4);
    let not_exec_count = facts
        .iter()
        .filter(|f| f["status"] == "not-executed" && f["dispatchStarted"] == json!(false))
        .count();
    assert_eq!(
        not_exec_count, 2,
        "exactly 2 queued calls must be recorded not-executed; facts={facts:?}"
    );

    let turns = sess.turns(Some("main")).unwrap();
    assert_eq!(turns.last().unwrap()["status"], json!("completed"));
    assert_eq!(
        turns.last().unwrap()["output"],
        json!("redirected:pivot-now")
    );

    sess.close().await;
    srv.close().await;
}

/// R3-P1-1: Deleting an already-open session MUST cleanly tear down `watch_hub`, `interactions`,
/// `Journal` FD, and `open_sessions` entry so:
/// (a) active `watch()` subscriber terminates with `None`,
/// (b) `open_session(&sid)` returns `404 session-not-found`,
/// (c) a second `delete_session(&sid)` returns `404 session-not-found`, and
/// (d) `create_session(session_id: Some(sid))` succeeds cleanly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn r3_p1_1_delete_open_session_tears_down_watch_open_sessions_and_allows_recreate() {
    let dir = tempfile::tempdir().unwrap();
    let p = ProfileOptions::new("main", "Delete open session test", "prov/fast");
    let proto = MockProtocol::from_fn(|_| Ok(text_reply("ok-after-recreate")));

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();

    let sid = "delete-open-r3";
    let mut create = CreateSessionOptions::new("main");
    create.session_id = Some(sid.into());
    let sess = srv.create_session(create).await.unwrap();

    // Keep an active watch subscriber open while deleting the session!
    let mut watch = sess.watch(None).unwrap();

    srv.delete_session(sid).await.unwrap();

    // (a) Active watch subscriber terminates promptly with None
    let watch_ev = tokio::time::timeout(Duration::from_secs(2), watch.next())
        .await
        .expect("watch.next() MUST terminate after delete_session(), not hang");
    assert!(
        watch_ev.is_none(),
        "watch.next() MUST return None once watch_hub closes on delete_session(), got: {watch_ev:?}"
    );

    // (b) open_session returns 404 session-not-found (NOT dead cached Arc<Session>)
    let open_err = match srv.open_session(sid).await {
        Ok(_) => panic!("open_session MUST return 404 session-not-found after delete_session"),
        Err(e) => e,
    };
    assert_eq!(open_err.status, 404);
    assert_eq!(open_err.code, "session-not-found");

    // (c) Second delete_session returns 404 session-not-found (NOT 503 session-closed)
    let del2_err = srv.delete_session(sid).await.unwrap_err();
    assert_eq!(del2_err.status, 404);
    assert_eq!(del2_err.code, "session-not-found");

    // (d) Recreating with the same session_id succeeds and runs turns cleanly!
    let mut recreate = CreateSessionOptions::new("main");
    recreate.session_id = Some(sid.into());
    let sess2 = srv.create_session(recreate).await.unwrap();
    sess2.submit("hello again", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(4))).await.unwrap();
    assert_eq!(
        sess2.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("ok-after-recreate")
    );

    sess2.close().await;
    srv.close().await;
}
