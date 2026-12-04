//! REAL OS SIGKILL (`kill -9`) subprocess crash & recovery tests for Rust Layers 1–5.

mod common;

use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::json;
use solaris_agent::{
    AgentServerOptions, ApprovalPolicy, CreateSessionOptions, HumanInteractionOptions,
    ProfileOptions, ToolOptions, create_agent_server, define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

#[cfg(unix)]
unsafe extern "C" {
    fn getpid() -> i32;
    fn kill(pid: i32, sig: i32) -> i32;
}

#[cfg(unix)]
fn self_sigkill() -> ! {
    unsafe {
        kill(getpid(), 9);
    }
    std::process::abort()
}

/// Child helper entry point invoked by the parent tests via `SOLARIS_SIGKILL_SCENARIO`.
#[tokio::test]
async fn sigkill_child_helper() {
    let Ok(scenario) = std::env::var("SOLARIS_SIGKILL_SCENARIO") else {
        return;
    };
    let data_dir = PathBuf::from(std::env::var("SOLARIS_SIGKILL_DIR").unwrap());
    let sid = std::env::var("SOLARIS_SIGKILL_SID").unwrap();

    match scenario.as_str() {
        "mid_tool" => {
            let killer = define_tool(ToolOptions::new(
                "crash_tool",
                "Crash mid-tool",
                json!({"type": "object"}),
                Arc::new(|_, _| {
                    Box::pin(async {
                        #[cfg(unix)]
                        self_sigkill();
                        #[cfg(not(unix))]
                        std::process::exit(137);
                    })
                }),
            ))
            .unwrap();
            let mut p = ProfileOptions::new("main", "M", "prov/fast");
            p.tools = vec!["crash_tool".into()];
            let mut s_opts = AgentServerOptions::new(
                &data_dir,
                vec![define_profile(p).unwrap()],
                vec![default_provider()],
            );
            s_opts.registered_tools = vec![killer];
            s_opts.protocol = Some(MockProtocol::from_responses(vec![tool_reply(vec![json!({
                "id": "ct1",
                "name": "crash_tool",
                "arguments": "{}"
            })])]));
            let srv = create_agent_server(s_opts).unwrap();
            let mut cs = CreateSessionOptions::new("main");
            cs.session_id = Some(sid);
            let sess = srv.create_session(cs).await.unwrap();
            sess.submit("crash now", None, None).await.unwrap();
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        "ask_user_expired" | "ask_user_unexpired" => {
            let timeout_ms = if scenario == "ask_user_expired" {
                120
            } else {
                60_000
            };
            let mut p = ProfileOptions::new("main", "M", "prov/fast");
            p.human_interaction = Some(HumanInteractionOptions {
                allow_ask_user: true,
                ask_timeout_ms: Some(timeout_ms),
                on_ask_timeout: Some("return_timeout_notice".into()),
                ..Default::default()
            });
            let mut s_opts = AgentServerOptions::new(
                &data_dir,
                vec![define_profile(p).unwrap()],
                vec![default_provider()],
            );
            s_opts.protocol = Some(MockProtocol::from_responses(vec![tool_reply(vec![json!({
                "id": "au1",
                "name": "ask_user",
                "arguments": "{\"question\":\"Continue?\"}"
            })])]));
            s_opts.on_interaction = Some(Arc::new(|_| {
                #[cfg(unix)]
                self_sigkill();
                #[cfg(not(unix))]
                std::process::exit(137);
            }));
            let srv = create_agent_server(s_opts).unwrap();
            let mut cs = CreateSessionOptions::new("main");
            cs.session_id = Some(sid);
            let sess = srv.create_session(cs).await.unwrap();
            sess.submit("ask and die", None, None).await.unwrap();
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        "approval_unexpired" => {
            let mut risky_o = ToolOptions::new(
                "risky",
                "Risky",
                json!({"type": "object"}),
                Arc::new(|_, _| Box::pin(async { Ok(json!({"ran": "recovered"})) })),
            );
            risky_o.approval_policy = Some(ApprovalPolicy::Always);
            let mut p = ProfileOptions::new("main", "M", "prov/fast");
            p.tools = vec!["risky".into()];
            p.human_interaction = Some(HumanInteractionOptions {
                approval_timeout_ms: Some(60_000),
                ..Default::default()
            });
            let mut s_opts = AgentServerOptions::new(
                &data_dir,
                vec![define_profile(p).unwrap()],
                vec![default_provider()],
            );
            s_opts.registered_tools = vec![define_tool(risky_o).unwrap()];
            s_opts.protocol = Some(MockProtocol::from_responses(vec![tool_reply(vec![json!({
                "id": "rk1",
                "name": "risky",
                "arguments": "{}"
            })])]));
            s_opts.on_interaction = Some(Arc::new(|_| {
                #[cfg(unix)]
                self_sigkill();
                #[cfg(not(unix))]
                std::process::exit(137);
            }));
            let srv = create_agent_server(s_opts).unwrap();
            let mut cs = CreateSessionOptions::new("main");
            cs.session_id = Some(sid);
            let sess = srv.create_session(cs).await.unwrap();
            sess.submit("approve and die", None, None).await.unwrap();
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
        "queued_followup" => {
            let holder = define_tool(ToolOptions::new(
                "hold_kill",
                "Hold",
                json!({"type": "object"}),
                Arc::new(|_, _| {
                    Box::pin(async {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                        Ok(json!({}))
                    })
                }),
            ))
            .unwrap();
            let mut p = ProfileOptions::new("main", "M", "prov/fast");
            p.tools = vec!["hold_kill".into()];
            let mut s_opts = AgentServerOptions::new(
                &data_dir,
                vec![define_profile(p).unwrap()],
                vec![default_provider()],
            );
            s_opts.registered_tools = vec![holder];
            s_opts.protocol = Some(MockProtocol::from_responses(vec![tool_reply(vec![json!({
                "id": "hk1",
                "name": "hold_kill",
                "arguments": "{}"
            })])]));
            let srv = create_agent_server(s_opts).unwrap();
            let mut cs = CreateSessionOptions::new("main");
            cs.session_id = Some(sid);
            let sess = srv.create_session(cs).await.unwrap();
            sess.submit("turn 1", None, None).await.unwrap();
            tokio::time::sleep(Duration::from_millis(80)).await;
            sess.submit("queued turn 2", None, Some("q-2")).await.unwrap();
            #[cfg(unix)]
            self_sigkill();
            #[cfg(not(unix))]
            std::process::exit(137);
        }
        _ => panic!("unknown scenario {scenario}"),
    }
}

fn spawn_sigkill_child(scenario: &str, data_dir: &std::path::Path, sid: &str) {
    let exe = std::env::current_exe().unwrap();
    let status = Command::new(exe)
        .arg("--exact")
        .arg("sigkill_child_helper")
        .arg("--nocapture")
        .env("SOLARIS_SIGKILL_SCENARIO", scenario)
        .env("SOLARIS_SIGKILL_DIR", data_dir)
        .env("SOLARIS_SIGKILL_SID", sid)
        .status()
        .unwrap();
    assert!(!status.success(), "child {scenario} must terminate by SIGKILL");
}

#[tokio::test]
async fn sigkill_mid_tool_recovers_cleanly_and_pairs_crash_receipt() {
    let dir = tempfile::tempdir().unwrap();
    spawn_sigkill_child("mid_tool", dir.path(), "s-mid");

    let t = define_tool(ToolOptions::new(
        "crash_tool",
        "Crash mid-tool",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
    ))
    .unwrap();
    let mut p = ProfileOptions::new("main", "M", "prov/fast");
    p.tools = vec!["crash_tool".into()];
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![t];
    s_opts.protocol = Some(MockProtocol::from_fn(|_| Ok(text_reply("after-crash"))));

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv.open_session("s-mid").await.unwrap();
    let rec = sess.recover().await.unwrap();
    assert!(rec["recoveredConversations"]
        .as_array()
        .unwrap()
        .contains(&json!("main")));

    let conv = sess.conversation("main").unwrap().record().unwrap();
    assert_eq!(conv["lifecycle"], json!("idle"));
    let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(facts[0]["status"], json!("failed"));
    assert_eq!(facts[0]["error"]["code"], json!("interrupted-unknown"));
    assert_eq!(facts[0]["effectUncertain"], json!(true));
    let turns = sess.turns(Some("main")).unwrap();
    assert_eq!(turns[0]["status"], json!("failed"));
    assert_eq!(turns[0]["code"], json!("interrupted-by-crash"));

    // Subsequent submit works cleanly with paired tool receipt!
    sess.submit("next turn", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("after-crash")
    );
    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn sigkill_offline_expired_ask_user_resumes_turn_with_timeout_notice() {
    let dir = tempfile::tempdir().unwrap();
    spawn_sigkill_child("ask_user_expired", dir.path(), "s-exp");
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut p = ProfileOptions::new("main", "M", "prov/fast");
    p.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(120),
        on_ask_timeout: Some("return_timeout_notice".into()),
        ..Default::default()
    });
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.protocol = Some(MockProtocol::from_fn(|req| {
        let msgs = serde_json::to_string(&req["payload"]["messages"]).unwrap();
        assert!(msgs.contains("timed_out"));
        Ok(text_reply("resumed-after-offline-timeout"))
    }));

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv.open_session("s-exp").await.unwrap();
    let rec = sess.recover().await.unwrap();
    assert_eq!(rec["expiredInteractions"].as_array().unwrap().len(), 1);
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("resumed-after-offline-timeout")
    );
    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn sigkill_unexpired_ask_user_and_tool_approval_plus_drift_and_queued_followup() {
    // 1. Unexpired ask_user + double recover idempotency!
    let dir1 = tempfile::tempdir().unwrap();
    spawn_sigkill_child("ask_user_unexpired", dir1.path(), "s-ask");
    let mut p1 = ProfileOptions::new("main", "M", "prov/fast");
    p1.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(60_000),
        on_ask_timeout: Some("return_timeout_notice".into()),
        ..Default::default()
    });
    let mut o1 = AgentServerOptions::new(
        dir1.path(),
        vec![define_profile(p1).unwrap()],
        vec![default_provider()],
    );
    o1.protocol = Some(MockProtocol::from_fn(|req| {
        let msgs = serde_json::to_string(&req["payload"]["messages"]).unwrap();
        assert!(msgs.contains("YES_FROM_HUMAN"));
        Ok(text_reply("got-human-answer"))
    }));
    let srv1 = create_agent_server(o1).unwrap();
    let sess1 = srv1.open_session("s-ask").await.unwrap();
    let r1 = sess1.recover().await.unwrap();
    assert_eq!(r1["resumedInteractions"].as_array().unwrap().len(), 1);
    // P1-10: Double recover MUST skip already-running live driver!
    let r1_again = sess1.recover().await.unwrap();
    assert!(r1_again["recoveredConversations"].as_array().unwrap().is_empty());

    let iid = r1["resumedInteractions"][0].as_str().unwrap().to_owned();
    sess1
        .interactions()
        .resolve(&iid, json!({"answer": "YES_FROM_HUMAN"}))
        .await
        .unwrap();
    sess1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess1.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("got-human-answer")
    );
    sess1.close().await;
    srv1.close().await;

    // 2. Unexpired tool_approval after SIGKILL -> approve -> executes with heartbeat()!
    let dir2 = tempfile::tempdir().unwrap();
    spawn_sigkill_child("approval_unexpired", dir2.path(), "s-app");
    let ran = Arc::new(AtomicUsize::new(0));
    let ran_c = Arc::clone(&ran);
    let mut risky_o = ToolOptions::new(
        "risky",
        "Risky",
        json!({"type": "object"}),
        Arc::new(move |_, ctx| {
            let r = Arc::clone(&ran_c);
            Box::pin(async move {
                assert!(ctx.heartbeat.is_some());
                assert_eq!(ctx.call_id, "rk1");
                r.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"ran": "recovered-ok"}))
            })
        }),
    );
    risky_o.approval_policy = Some(ApprovalPolicy::Always);
    let mut p2 = ProfileOptions::new("main", "M", "prov/fast");
    p2.tools = vec!["risky".into()];
    p2.human_interaction = Some(HumanInteractionOptions {
        approval_timeout_ms: Some(60_000),
        ..Default::default()
    });
    let mut o2 = AgentServerOptions::new(
        dir2.path(),
        vec![define_profile(p2).unwrap()],
        vec![default_provider()],
    );
    o2.registered_tools = vec![define_tool(risky_o).unwrap()];
    o2.protocol = Some(MockProtocol::from_fn(|_| Ok(text_reply("approved-after-crash"))));
    let srv2 = create_agent_server(o2).unwrap();
    let sess2 = srv2.open_session("s-app").await.unwrap();
    let r2 = sess2.recover().await.unwrap();
    let aid = r2["resumedInteractions"][0].as_str().unwrap().to_owned();
    sess2
        .interactions()
        .resolve(&aid, json!({"approved": true}))
        .await
        .unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(ran.load(Ordering::SeqCst), 1);
    assert_eq!(
        sess2.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("approved-after-crash")
    );
    sess2.close().await;
    srv2.close().await;

    // 3. Drifted session with live pending HITL parks in paused(implementation-drift) without split-brain (P1-10)!
    let dir3 = tempfile::tempdir().unwrap();
    spawn_sigkill_child("ask_user_unexpired", dir3.path(), "s-drift");
    let mut p3 = ProfileOptions::new("main", "DRIFTED_INSTRUCTIONS", "prov/fast");
    p3.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(60_000),
        on_ask_timeout: Some("return_timeout_notice".into()),
        ..Default::default()
    });
    let mut prov3 = default_provider();
    prov3["baseUrl"] = json!("https://drifted.example.test");
    let o3 = AgentServerOptions::new(
        dir3.path(),
        vec![define_profile(p3).unwrap()],
        vec![prov3],
    );
    let srv3 = create_agent_server(o3).unwrap();
    let sess3 = srv3.open_session("s-drift").await.unwrap();
    sess3.recover().await.unwrap();
    let rec3 = sess3.conversation("main").unwrap().record().unwrap();
    assert_eq!(rec3["lifecycle"], json!("paused"));
    assert_eq!(rec3["pauseReason"], json!("implementation-drift"));
    assert_eq!(sess3.interactions().list_pending(Some("main")).unwrap().len(), 1);
    sess3.cancel_conversation("main", true, None).await.unwrap();
    assert_eq!(sess3.interactions().list_pending(Some("main")).unwrap().len(), 0);
    sess3.rebind(None, None).await.unwrap();
    assert_eq!(sess3.implementation_info().unwrap()["compatible"], json!(true));
    sess3.close().await;
    srv3.close().await;

    // 4. SIGKILL with queued followUp directive -> recover() drains queued turn 2!
    let dir4 = tempfile::tempdir().unwrap();
    spawn_sigkill_child("queued_followup", dir4.path(), "s-q");
    let holder = define_tool(ToolOptions::new(
        "hold_kill",
        "Hold",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
    ))
    .unwrap();
    let mut p4 = ProfileOptions::new("main", "M", "prov/fast");
    p4.tools = vec!["hold_kill".into()];
    let mut o4 = AgentServerOptions::new(
        dir4.path(),
        vec![define_profile(p4).unwrap()],
        vec![default_provider()],
    );
    o4.registered_tools = vec![holder];
    o4.protocol = Some(MockProtocol::from_fn(|req| {
        let msgs = serde_json::to_string(&req["payload"]["messages"]).unwrap();
        assert!(msgs.contains("queued turn 2"));
        Ok(text_reply("drained-queued-followup"))
    }));
    let srv4 = create_agent_server(o4).unwrap();
    let sess4 = srv4.open_session("s-q").await.unwrap();
    sess4.recover().await.unwrap();
    sess4.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess4.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("drained-queued-followup")
    );
    sess4.close().await;
    srv4.close().await;
}
