//! Unit tests for directive drain, closing barriers, and strict persisted FIFO on `idle`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::definitions::{ProfileOptions, ToolOptions, define_profile, define_tool};
use crate::llm::{ModelStream, Protocol};
use crate::records::conversation::pending_directive_change;
use crate::runtime::execution::turn_driver::{InterruptEntry, SteerEntry};
use crate::server::{AgentServerOptions, CreateSessionOptions, create_agent_server};
use crate::session::directive::{DirectiveBehavior, DirectiveOptions};

#[tokio::test]
async fn drain_prunes_raced_driver_queues_and_replays_idle_strict_fifo() {
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let ent_c = Arc::clone(&entered);
    let rel_c = Arc::clone(&release);
    let gate_tool = define_tool(ToolOptions::new(
        "gate",
        "Gate tool",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let e = Arc::clone(&ent_c);
            let r = Arc::clone(&rel_c);
            Box::pin(async move {
                e.notify_waiters();
                r.notified().await;
                Ok(json!({"ok": true}))
            })
        }),
    ))
    .unwrap();

    struct TwoStepProto(AtomicUsize);
    #[async_trait]
    impl Protocol for TwoStepProto {
        async fn stream(&self, _req: Value) -> crate::Result<ModelStream> {
            let n = self.0.fetch_add(1, Ordering::SeqCst);
            let ev = if n == 0 {
                json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "g1", "name": "gate", "arguments": "{}"}],
                    "usage": {"input": 10, "output": 5}
                })
            } else {
                json!({
                    "type": "result",
                    "text": format!("turn2-done-{n}"),
                    "stop": "stop",
                    "usage": {"input": 10, "output": 5}
                })
            };
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let prov = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {"id": "compact", "contextTokens": 32_000, "maxOutputTokens": 2048},
            {"id": "smart", "contextTokens": 128_000, "maxOutputTokens": 8192, "reasoningEfforts": ["low", "medium", "high"]},
        ],
    });
    let mut prof = ProfileOptions::new("main", "P1-1 test", "prov/compact");
    prof.models.allowed = Some(vec!["prov/compact".into(), "prov/smart".into()]);
    prof.tools = vec!["gate".into()];

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![prov],
    );
    opts.registered_tools = vec![gate_tool];
    opts.protocol = Some(Arc::new(TwoStepProto(AtomicUsize::new(0))) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Simulate raced durable + in-memory driver queues arriving right as Turn 1 finishes:
    // - `fu-first` (seq 1): switches model -> `prov/compact`
    // - `steer-raced` (seq 2): switches model -> `prov/smart` (MUST win over seq 1 in strict persisted FIFO!)
    // - `int-raced` (seq 3): empty `interrupt([])` (pruned cleanly)
    // - `fu-effort` (seq 4): sets `effort: "high"` (valid on `prov/smart`!)
    let drv = sess.driver_for("main");
    sess.with_state(|st| {
        st.commit_changes(&[
            pending_directive_change(json!({
                "conversationId": "main",
                "requestId": "fu-first",
                "control": "followUp",
                "behaviors": [{"type": "model", "model": "prov/compact"}],
                "hasMessage": false,
                "status": "queued",
                "sequence": 1,
                "createdAt": "2026-12-03T00:00:00.000Z"
            })),
            pending_directive_change(json!({
                "conversationId": "main",
                "requestId": "steer-raced",
                "control": "steer",
                "behaviors": [{"type": "model", "model": "prov/smart"}],
                "hasMessage": false,
                "status": "queued",
                "sequence": 2,
                "createdAt": "2026-12-03T00:00:00.001Z"
            })),
            pending_directive_change(json!({
                "conversationId": "main",
                "requestId": "int-raced",
                "control": "interrupt",
                "behaviors": [],
                "hasMessage": false,
                "status": "queued",
                "sequence": 3,
                "createdAt": "2026-12-03T00:00:00.002Z"
            })),
            pending_directive_change(json!({
                "conversationId": "main",
                "requestId": "fu-effort",
                "control": "followUp",
                "behaviors": [{"type": "effort", "effort": "high"}],
                "hasMessage": false,
                "status": "queued",
                "sequence": 4,
                "createdAt": "2026-12-03T00:00:00.003Z"
            })),
        ])?;
        drv.stage_steer_locked(SteerEntry {
            request_id: "steer-raced".into(),
            behaviors: vec![json!({"type": "model", "model": "prov/smart"})],
            has_message: false,
        });
        let _ = drv.stage_interrupt_locked(InterruptEntry {
            request_id: "int-raced".into(),
            behaviors: vec![],
            cancel_running_tools: false,
        });
        Ok(())
    })
    .unwrap();
    assert_eq!(drv.debug_pending_queues(), (1, 1, true));

    // Drain while idle -> MUST absorb all 4 in strict persisted FIFO order AND prune driver queues!
    sess.drain_one_follow_up("main").await;
    assert_eq!(
        drv.debug_pending_queues(),
        (0, 0, false),
        "absorbed raced steer/interrupt MUST be pruned from driver queues and clear interrupt_tx"
    );
    let rec = sess.conversation("main").unwrap().record().unwrap();
    assert_eq!(rec["lifecycle"], json!("idle"));
    assert_eq!(rec["activeBinding"]["model"], json!("prov/smart"));
    assert_eq!(rec["activeBinding"]["effort"], json!("high"));

    // Launch Turn 2 and issue a mid-turn `steer` -> MUST NOT be paused by absorbed `int-raced` or clobbered by `steer-raced`!
    sess.submit("turn 2 after pruned race", None, None)
        .await
        .unwrap();
    entered.notified().await;
    sess.directive(
        "steer",
        vec![DirectiveBehavior::Effort(Some("low".into())).to_json()],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    release.notify_waiters();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let rec2 = sess.conversation("main").unwrap().record().unwrap();
    assert_eq!(rec2["lifecycle"], json!("idle"));
    assert_eq!(rec2["activeBinding"]["effort"], json!("low"));
    assert_eq!(sess.turns(Some("main")).unwrap().len(), 1);
    assert_eq!(
        sess.turns(Some("main")).unwrap()[0]["status"],
        json!("completed")
    );

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn v0_17_0_closing_conversations_ref_counted_barrier_enforces_all_contracts() {
    let dir = tempfile::tempdir().unwrap();
    struct OkProto;
    #[async_trait]
    impl Protocol for OkProto {
        async fn stream(&self, _req: Value) -> crate::Result<ModelStream> {
            let ev = json!({
                "type": "result",
                "text": "ok",
                "stop": "stop",
                "usage": {"input": 5, "output": 2}
            });
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }
    let prov = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 2048}],
    });
    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.delegation = Some(crate::definitions::DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 2,
        max_open_children: 4,
        allow_communication: Some(true),
        ..Default::default()
    });
    let p_worker = ProfileOptions::new("worker", "Worker", "prov/fast");
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main).unwrap(),
            define_profile(p_worker).unwrap(),
        ],
        vec![prov],
    );
    s_opts.protocol = Some(Arc::new(OkProto) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let start_pt = sess.safe_points(None).unwrap()[0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    for cid in ["target_c", "other_c"] {
        let mut o = crate::session::CreateConversationOptions::new("worker");
        o.parent_id = Some("main".into());
        o.conversation_id = Some(cid.into());
        sess.conversations().create(o).await.unwrap();
    }

    // Simulate ref-count = 2 (overlapping terminate(parent) + terminate(target_c)), then decrement once
    // -> ref-count = 1 MUST keep barrier active!
    sess.with_state(|st| {
        st.closing_conversations.insert("target_c".to_owned(), 2);
        if let Some(cnt) = st.closing_conversations.get_mut("target_c") {
            *cnt -= 1;
        }
        assert!(st.is_conversation_closing("target_c"));
        assert!(st.has_any_closing_conversations());
        Ok(())
    })
    .unwrap();

    // 1. All mutation endpoints reject with exact codes while count == 1!
    assert_eq!(
        sess.submit("hi", Some("target_c"), None)
            .await
            .unwrap_err()
            .code,
        "conversation-closed"
    );
    assert_eq!(
        sess.resume(Some("target_c")).await.unwrap_err().code,
        "conversation-closed"
    );
    assert_eq!(
        sess.compact(Some("target_c"), None)
            .await
            .unwrap_err()
            .code,
        "conversation-closed"
    );
    assert_eq!(
        sess.conversations()
            .set_foreground("target_c")
            .await
            .unwrap_err()
            .code,
        "conversation-closed"
    );
    let mut child_o = crate::session::CreateConversationOptions::new("worker");
    child_o.parent_id = Some("target_c".into());
    assert_eq!(
        sess.conversations().create(child_o).await.unwrap_err().code,
        "conversation-closed"
    );
    assert_eq!(
        sess.conversations()
            .reparent("target_c", "other_c")
            .await
            .unwrap_err()
            .code,
        "conversation-closed"
    );
    assert_eq!(
        sess.conversations()
            .reparent("other_c", "target_c")
            .await
            .unwrap_err()
            .code,
        "conversation-closed"
    );
    let mut ev_o = crate::session::PostToInboxOptions::new("src", "body");
    ev_o.conversation_id = Some("target_c".into());
    let ev_err = sess.post_to_inbox(ev_o).await.unwrap_err();
    assert_eq!(ev_err.code, "target-closed");
    assert_eq!(ev_err.details, Some(json!({"conversationId": "target_c"})));
    assert_eq!(
        sess.rewind(&start_pt, None, None).await.unwrap_err().code,
        "rewind-busy"
    );
    assert_eq!(
        sess.rebind(None, None).await.unwrap_err().code,
        "session-busy"
    );
    // `conversation_send` -> `409 target-closed` with pure structured details (no hint)
    sess.with_state(|st| {
        let err = crate::runtime::collaboration::send::prepare_conversation_send_locked(
            &json!({"targetId": "target_c", "content": "msg"}),
            "main",
            "cref1",
            &st.journal,
            st.is_conversation_closing("target_c"),
        )
        .unwrap_err();
        assert_eq!(err.code, "target-closed");
        assert_eq!(err.status, 409);
        let d = err.details.unwrap();
        assert_eq!(d["conversationId"], json!("target_c"));
        assert_eq!(d["canAsk"], json!(true));
        assert!(d.get("hint").is_none());
        // `start_turn_locked` refuses to launch a driver while closing!
        let drv = sess.driver_for("target_c");
        assert!(!drv.start_turn_locked(st, "t1".into(), "r1".into(), true, None));
        Ok(())
    })
    .unwrap();
    // `when_idle` waits while closing barrier is held!
    assert_eq!(
        sess.when_idle(Some(Duration::from_millis(60)))
            .await
            .unwrap_err()
            .code,
        "timeout"
    );
    // Release last ref-count -> `when_idle` & `rewind` succeed immediately!
    sess.with_state(|st| {
        st.closing_conversations.remove("target_c");
        Ok(())
    })
    .unwrap();
    sess.notify_state_change();
    sess.when_idle(Some(Duration::from_secs(2))).await.unwrap();
    sess.rewind(&start_pt, None, None).await.unwrap();

    sess.close().await;
    srv.close().await;
}

/// Surgical deterministic verification of:
/// - P1-1: post-Commit-1 `conversation_send` in `collaboration.rs` MUST check
///   `st.is_conversation_closed_or_closing(&drv_s.cid)` inside `with_state` even when
///   `cancel_rx` has not yet been signalled, writing ZERO inbox records and waking ZERO peers.
/// - P1-2: `InteractionChannel::resolve()` rejects with `409 conversation-closed` and
///   `expire_interaction()` is a no-op while the interaction's conversation is in
///   `closing_conversations`.
#[tokio::test]
async fn v0_17_0_p1_1_post_commit1_conversation_send_and_p1_2_expire_blocked_by_closing_barrier() {
    use crate::Session;
    use crate::definitions::{
        DelegationOptions, HumanInteractionOptions, ProfileOptions, RetentionPolicy, ToolOptions,
        define_profile, define_tool,
    };
    use crate::errors::Result as SolarisResult;
    use crate::llm::{ModelStream, Protocol};
    use crate::server::{AgentServerOptions, CreateSessionOptions, create_agent_server};
    use crate::session::CreateConversationOptions;
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::Duration;

    struct SendAndAskProto {
        peer_called: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl Protocol for SendAndAskProto {
        async fn stream(&self, req: Value) -> SolarisResult<ModelStream> {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let last = msgs
                .last()
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            let ev = if last == "batch-send" {
                json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "p1", "name": "barrier_trip_tool", "arguments": "{}"},
                        {
                            "id": "s1",
                            "name": "conversation_send",
                            "arguments": r#"{"targetId":"peer_u","content":"leaked-after-commit1","autoWake":true}"#
                        }
                    ],
                    "usage": {"input": 5, "output": 3},
                })
            } else if last == "ask-expire" {
                json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "a1", "name": "ask_user", "arguments": r#"{"question":"exp?","timeoutMs":50}"#}
                    ],
                    "usage": {"input": 5, "output": 3},
                })
            } else {
                self.peer_called
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                json!({
                    "type": "result",
                    "text": "ok",
                    "stop": "stop",
                    "usage": {"input": 4, "output": 2},
                })
            };
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let sess_slot: Arc<StdMutex<Option<Arc<Session>>>> = Arc::new(StdMutex::new(None));
    let slot_parse = Arc::clone(&sess_slot);
    let barrier_tripped = Arc::new(tokio::sync::Notify::new());
    let bt_c = Arc::clone(&barrier_tripped);

    // `parse` runs synchronously in `BatchAdmit` AFTER Commit 1 succeeds and BEFORE
    // `schedule_batch` launches `conversation_send` — with `cancel_rx` still `false`!
    let mut t_opts = ToolOptions::new(
        "barrier_trip_tool",
        "Trips closing_conversations on caller right after Commit 1",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    );
    t_opts.parse = Some(Arc::new(move |args| {
        if let Some(sess) = slot_parse.lock().unwrap().clone() {
            sess.with_state(|st| {
                st.closing_conversations.insert("caller_u".into(), 1);
                Ok(())
            })?;
            bt_c.notify_one();
        }
        Ok(args)
    }));
    let trip_tool = define_tool(t_opts).unwrap();

    let prov = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "http://127.0.0.1:9/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_000}],
    });

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["barrier_trip_tool".into()];
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["sender".into(), "hitl".into()],
        max_depth: 2,
        max_open_children: 6,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut p_sender = ProfileOptions::new("sender", "Sender", "prov/fast");
    p_sender.tools = vec!["barrier_trip_tool".into()];
    p_sender.delegation = Some(DelegationOptions {
        allowed_profiles: vec![],
        max_depth: 0,
        max_open_children: 0,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut p_hitl = ProfileOptions::new("hitl", "HITL", "prov/fast");
    p_hitl.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(50),
        on_ask_timeout: Some("return_timeout_notice".into()),
        approval_timeout_ms: Some(50),
        approval_policy: None,
    });

    let peer_called = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main).unwrap(),
            define_profile(p_sender).unwrap(),
            define_profile(p_hitl).unwrap(),
        ],
        vec![prov],
    );
    s_opts.registered_tools = vec![trip_tool];
    s_opts.protocol = Some(Arc::new(SendAndAskProto {
        peer_called: Arc::clone(&peer_called),
    }) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    *sess_slot.lock().unwrap() = Some(Arc::clone(&sess));

    for (cid, prof) in [
        ("caller_u", "sender"),
        ("peer_u", "sender"),
        ("hitl_u", "hitl"),
    ] {
        let mut o = CreateConversationOptions::new(prof);
        o.parent_id = Some("main".into());
        o.conversation_id = Some(cid.into());
        sess.conversations().create(o).await.unwrap();
    }

    // 1. Trigger post-Commit-1 `conversation_send` while `caller_u` is in `closing_conversations`
    // with `cancel_rx == false`!
    sess.submit("batch-send", Some("caller_u"), None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), barrier_tripped.notified())
        .await
        .expect("barrier_trip_tool.parse must fire right after Commit 1");
    // Give `schedule_batch` time to run `conversation_send` directly against the barrier!
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Assert ZERO inbox records written to `peer_u` and ZERO wakes/model calls on `peer_u`!
    sess.with_state(|st| {
        let peer_inbox_count = st
            .journal
            .working_set()
            .keys()
            .filter(|k| k.starts_with("conv:peer_u:inbox:"))
            .count();
        assert_eq!(
            peer_inbox_count, 0,
            "post-Commit-1 conversation_send MUST NOT write inbox records when caller is closing"
        );
        Ok(())
    })
    .unwrap();
    assert_eq!(
        peer_called.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "post-Commit-1 conversation_send MUST NOT wake peer_u when caller is closing"
    );
    assert!(sess.turns(Some("peer_u")).unwrap().is_empty());

    // Release caller_u's synthetic barrier and terminate cleanly.
    sess.with_state(|st| {
        st.closing_conversations.remove("caller_u");
        Ok(())
    })
    .unwrap();
    sess.conversations().terminate("caller_u").await.unwrap();

    // 2. P1-2: Verify `expire_interaction()` is a no-op and `resolve()` returns
    // `409 conversation-closed` while `hitl_u` is in `closing_conversations`.
    sess.submit("ask-expire", Some("hitl_u"), None)
        .await
        .unwrap();
    let iid = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let list = sess.interactions().list_pending(Some("hitl_u")).unwrap();
            if let Some(rec) = list.first() {
                break rec["interactionId"].as_str().unwrap().to_owned();
            }
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    sess.with_state(|st| {
        st.closing_conversations.insert("hitl_u".into(), 1);
        Ok(())
    })
    .unwrap();
    // Wait past the 50ms timeout and invoke `expire_interaction()` explicitly.
    tokio::time::sleep(Duration::from_millis(80)).await;
    sess.interactions().expire_interaction(&iid).await;
    // Must STILL be pending (NOT mutated to `expired` while behind barrier)!
    assert_eq!(
        sess.interactions().get(&iid).unwrap().unwrap()["status"],
        json!("pending")
    );
    // `resolve()` MUST reject with 409 `conversation-closed` (even though `expiresAt` passed!).
    let r_err = sess
        .interactions()
        .resolve(&iid, json!({"answer": "late"}))
        .await
        .unwrap_err();
    assert_eq!(r_err.status, 409);
    assert_eq!(r_err.code, "conversation-closed");
    assert_eq!(
        r_err.details,
        Some(json!({"conversationId": "hitl_u", "interactionId": iid}))
    );

    sess.with_state(|st| {
        st.closing_conversations.remove("hitl_u");
        Ok(())
    })
    .unwrap();
    sess.conversations().terminate("hitl_u").await.unwrap();
    assert_eq!(
        sess.interactions().get(&iid).unwrap().unwrap()["status"],
        json!("cancelled")
    );

    sess.close().await;
    srv.close().await;
}
