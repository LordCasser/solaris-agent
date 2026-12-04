//! v0.16.2 integration tests: `conversation_close` (convergent subtree closure, paused HITL/unpaired-call
//! settlement, detached background task cleanup, foreground reset, slot reclamation, idempotency, strict args,
//! 404/403, leaf isolation), enriched `target-closed` & `max-active-children` receipts, `acceptsSend`/`closedAt`,
//! and `public_diagnostics` sanitization on `conversation_ask` model errors.

mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, BackgroundOptions, CreateConversationOptions, CreateSessionOptions,
    DelegationOptions, DirectiveOptions, Error, HumanInteractionOptions, ProfileOptions,
    RetentionPolicy, SettleDecision, ToolBackground, ToolFactsByRefsOptions, ToolOptions,
    create_agent_server, define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

async fn wait_until_idle_or_closed(session: &Arc<solaris_agent::Session>, cid: &str) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let rec = session.conversation(cid).unwrap().record().unwrap();
        let lc = rec["lifecycle"].as_str().unwrap_or("");
        if matches!(lc, "idle" | "closed" | "paused") {
            let turns = session.turns(Some(cid)).unwrap();
            let any_running = turns.iter().any(|t| t["status"].as_str() == Some("running"));
            if !any_running || lc == "paused" {
                return rec;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for '{cid}' to settle; last record: {rec}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

#[tokio::test]
async fn target_closed_receipts_and_observe_sendability_cover_ephemeral_and_persistent() {
    let dir = tempfile::tempdir().unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["ephem".into(), "persist".into()],
        max_depth: 1,
        max_active_children: 1,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_ephem = ProfileOptions::new("ephem", "Ephem", "prov/fast");
    p_ephem.retention = RetentionPolicy::Ephemeral;
    p_ephem.delegation = Some(DelegationOptions {
        allowed_profiles: vec![],
        max_depth: 0,
        max_active_children: 0,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_persist = ProfileOptions::new("persist", "Persist", "prov/fast");
    p_persist.retention = RetentionPolicy::Persistent;

    let step = Arc::new(AtomicUsize::new(0));
    let step_c = Arc::clone(&step);
    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or("");
        if sys.contains("Ephem") {
            return Ok(text_reply("ephem-answer"));
        }
        if sys.contains("Persist") {
            return Ok(text_reply("persist-answer"));
        }
        let last_role = msgs.last().and_then(|m| m["role"].as_str()).unwrap_or("");
        let last_content = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
        if last_content.contains("consultation") {
            return Ok(text_reply("read-only-closed-answer"));
        }
        if last_role == "user" && last_content.contains("run-flow") {
            let n = step_c.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                return Ok(tool_reply(vec![json!({
                    "id": "sp_ephem",
                    "name": "conversation_spawn",
                    "arguments": "{\"profileId\":\"ephem\",\"conversationId\":\"c_ephem\",\"initialMessage\":\"go\"}"
                })]));
            }
        }
        if last_role == "tool" {
            let n = step_c.fetch_add(1, Ordering::SeqCst);
            return match n {
                // 1. Wait for c_ephem to auto-close
                1 => Ok(tool_reply(vec![json!({
                    "id": "obs_1",
                    "name": "conversation_observe",
                    "arguments": "{\"conversationIds\":[\"c_ephem\"],\"wait\":true,\"timeoutMs\":3000}"
                })])),
                // 2. Send to closed ephemeral child -> expect enriched target-closed
                2 => Ok(tool_reply(vec![json!({
                    "id": "send_ephem",
                    "name": "conversation_send",
                    "arguments": "{\"targetId\":\"c_ephem\",\"content\":\"follow up\"}"
                })])),
                // 3. Spawn persistent child p_1 (fills max_active_children = 1)
                3 => Ok(tool_reply(vec![json!({
                    "id": "sp_p1",
                    "name": "conversation_spawn",
                    "arguments": "{\"profileId\":\"persist\",\"conversationId\":\"c_p1\",\"initialMessage\":\"hi\"}"
                })])),
                // 4. Wait for c_p1 to finish (idle)
                4 => Ok(tool_reply(vec![json!({
                    "id": "obs_p1",
                    "name": "conversation_observe",
                    "arguments": "{\"conversationIds\":[\"c_p1\"],\"wait\":true,\"timeoutMs\":3000}"
                })])),
                // 5. Try spawning c_p2 while c_p1 is still idle -> expect max-active-children with hint
                5 => Ok(tool_reply(vec![json!({
                    "id": "sp_p2_blocked",
                    "name": "conversation_spawn",
                    "arguments": "{\"profileId\":\"persist\",\"conversationId\":\"c_p2\",\"initialMessage\":\"hi\"}"
                })])),
                // 6. Close c_p1 via conversation_close
                6 => Ok(tool_reply(vec![json!({
                    "id": "close_p1",
                    "name": "conversation_close",
                    "arguments": "{\"targetId\":\"c_p1\"}"
                })])),
                // 7. Idempotent second close of c_p1
                7 => Ok(tool_reply(vec![json!({
                    "id": "close_p1_again",
                    "name": "conversation_close",
                    "arguments": "{\"targetId\":\"c_p1\"}"
                })])),
                // 8. Send to closed persistent child -> expect persistent target-closed hint
                8 => Ok(tool_reply(vec![json!({
                    "id": "send_p1",
                    "name": "conversation_send",
                    "arguments": "{\"targetId\":\"c_p1\",\"content\":\"too late\"}"
                })])),
                // 9. Observe c_p1 -> acceptsSend == false and closedAt present
                9 => Ok(tool_reply(vec![json!({
                    "id": "obs_p1_closed",
                    "name": "conversation_observe",
                    "arguments": "{\"conversationIds\":[\"c_p1\"],\"wait\":false}"
                })])),
                // 10. Spawn c_p2 now succeeds because c_p1's slot was reclaimed!
                10 => Ok(tool_reply(vec![json!({
                    "id": "sp_p2_ok",
                    "name": "conversation_spawn",
                    "arguments": "{\"profileId\":\"persist\",\"conversationId\":\"c_p2\",\"initialMessage\":\"slot freed\"}"
                })])),
                _ => Ok(text_reply("flow-done")),
            };
        }
        Ok(text_reply("flow-done"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main).unwrap(),
            define_profile(p_ephem).unwrap(),
            define_profile(p_persist).unwrap(),
        ],
        vec![default_provider()],
    );
    s_opts.protocol = Some(proto);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Verify leaf profile `persist` does NOT mount `conversation_close` (P1-9), while `main` DOES.
    let main_tools = sess.list_tools(Some("main"), None).unwrap();
    assert!(main_tools.iter().any(|t| t.name == "conversation_close"));

    sess.submit("run-flow", Some("main"), None).await.unwrap();
    wait_until_idle_or_closed(&sess, "main").await;
    wait_until_idle_or_closed(&sess, "c_p2").await;

    let leaf_tools = sess.list_tools(Some("c_p2"), None).unwrap();
    assert!(
        !leaf_tools.iter().any(|t| t.name == "conversation_close"),
        "leaf profile without spawn authority must not mount conversation_close"
    );

    let msgs = sess.messages(Some("main")).unwrap();
    let tool_msg = |call_id: &str| -> Value {
        let m = msgs
            .iter()
            .find(|m| m["role"].as_str() == Some("tool") && m["callId"].as_str() == Some(call_id))
            .unwrap_or_else(|| panic!("missing tool message for callId={call_id}"));
        serde_json::from_str(m["content"].as_str().unwrap()).unwrap()
    };

    // Spawn returns acceptsSend: true
    let sp_p1 = tool_msg("sp_p1");
    assert_eq!(sp_p1["acceptsSend"], json!(true));

    // Ephemeral target-closed receipt AND persisted CallRecord.error contain structured recovery hint & metadata
    let send_ephem = tool_msg("send_ephem");
    assert_eq!(send_ephem["error"]["code"], json!("target-closed"));
    assert_eq!(send_ephem["error"]["details"]["retention"], json!("ephemeral"));
    assert_eq!(send_ephem["error"]["details"]["canAsk"], json!(true));
    assert!(send_ephem["error"]["details"]["closedAt"].is_string());
    let ephem_hint = send_ephem["error"]["details"]["hint"].as_str().unwrap();
    assert!(ephem_hint.contains("ephemeral"));
    assert!(ephem_hint.contains("conversation_ask"));
    assert!(ephem_hint.contains("conversation_spawn"));
    assert_eq!(send_ephem["error"]["message"], json!(ephem_hint));
    let send_ephem_ref = msgs
        .iter()
        .find(|m| m["role"].as_str() == Some("tool") && m["callId"].as_str() == Some("send_ephem"))
        .and_then(|m| m["callRef"].as_str())
        .unwrap();
    let send_ephem_fact = sess
        .conversation("main")
        .unwrap()
        .tool_facts_by_refs(&[send_ephem_ref], ToolFactsByRefsOptions::default())
        .unwrap();
    let call_err = &send_ephem_fact.items[0]["error"];
    assert_eq!(call_err["code"], json!("target-closed"));
    assert_eq!(call_err["message"], json!(ephem_hint));
    assert_eq!(call_err["details"]["retention"], json!("ephemeral"));
    assert_eq!(call_err["details"]["canAsk"], json!(true));

    // max-active-children surfaces conversation_close hint
    let sp_blocked = tool_msg("sp_p2_blocked");
    assert_eq!(sp_blocked["error"]["code"], json!("max-active-children"));
    assert!(
        sp_blocked["error"]["message"]
            .as_str()
            .unwrap()
            .contains("conversation_close")
    );

    // conversation_close succeeded then idempotently succeeded
    let close_1 = tool_msg("close_p1");
    assert_eq!(close_1["conversationId"], json!("c_p1"));
    assert_eq!(close_1["lifecycle"], json!("closed"));
    assert_eq!(close_1["closedSubtreeCount"], json!(1));
    assert_eq!(close_1["alreadyClosed"], json!(false));
    assert!(close_1["closedAt"].is_string());

    let close_2 = tool_msg("close_p1_again");
    assert_eq!(close_2["alreadyClosed"], json!(true));
    assert_eq!(close_2["closedSubtreeCount"], json!(0));

    // Persistent target-closed receipt has persistent hint
    let send_p1 = tool_msg("send_p1");
    assert_eq!(send_p1["error"]["code"], json!("target-closed"));
    assert_eq!(send_p1["error"]["details"]["retention"], json!("persistent"));
    assert_eq!(send_p1["error"]["details"]["canAsk"], json!(true));
    assert!(send_p1["error"]["details"]["closedAt"].is_string());
    let p1_hint = send_p1["error"]["details"]["hint"].as_str().unwrap();
    assert!(p1_hint.contains("permanently closed"));
    assert!(p1_hint.contains("conversation_ask"));

    // conversation_observe reports acceptsSend == false and closedAt for closed child
    let obs_closed = tool_msg("obs_p1_closed");
    let item = &obs_closed["conversations"][0];
    assert_eq!(item["conversationId"], json!("c_p1"));
    assert_eq!(item["acceptsSend"], json!(false));
    assert!(item["closedAt"].is_string());

    // Re-spawn after close succeeded
    let sp_p2 = tool_msg("sp_p2_ok");
    assert_eq!(sp_p2["conversationId"], json!("c_p2"));
    assert_eq!(sp_p2["acceptsSend"], json!(true));

    server.close().await;
}

#[tokio::test]
async fn conversation_close_enforces_strict_args_404_403_and_closes_subtree_with_detached_bg_tasks() {
    let dir = tempfile::tempdir().unwrap();
    let bg_cancelled = Arc::new(AtomicBool::new(false));
    let bg_started = Arc::new(tokio::sync::Notify::new());
    let bg_cancelled_c = Arc::clone(&bg_cancelled);
    let bg_started_c = Arc::clone(&bg_started);

    let mut t_bg_opts = ToolOptions::new(
        "long_bg",
        "Long background tool",
        json!({"type": "object"}),
        Arc::new(move |_, ctx| {
            let cancelled = Arc::clone(&bg_cancelled_c);
            let started = Arc::clone(&bg_started_c);
            Box::pin(async move {
                struct DropFlag(Arc<AtomicBool>);
                impl Drop for DropFlag {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::SeqCst);
                    }
                }
                let _drop_flag = DropFlag(cancelled);
                started.notify_one();
                let mut sig = ctx.cancel;
                loop {
                    if *sig.borrow() {
                        return Err(Error::new("cancelled", 499));
                    }
                    if sig.changed().await.is_err() {
                        return Err(Error::new("cancelled", 499));
                    }
                }
            })
        }),
    );
    t_bg_opts.background = Some(ToolBackground {
        foreground_timeout_ms: Some(120),
        max_lifetime_ms: Some(60_000),
        allow_detach: Some(true),
        kind: Some("service".into()),
    });
    let t_bg = define_tool(t_bg_opts).unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["long_bg".into()];
    p_main.background = Some(BackgroundOptions {
        max_tasks: Some(1),
        allow_detach: Some(true),
    });
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["mid".into(), "leaf".into()],
        max_depth: 2,
        max_active_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_mid = ProfileOptions::new("mid", "Mid", "prov/fast");
    p_mid.tools = vec!["long_bg".into()];
    p_mid.background = Some(BackgroundOptions {
        max_tasks: Some(1),
        allow_detach: Some(true),
    });
    p_mid.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["leaf".into()],
        max_depth: 1,
        max_active_children: 2,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_leaf = ProfileOptions::new("leaf", "Leaf", "prov/fast");
    p_leaf.retention = RetentionPolicy::Persistent;

    let main_step = Arc::new(AtomicUsize::new(0));
    let main_step_c = Arc::clone(&main_step);
    let mid_step = Arc::new(AtomicUsize::new(0));
    let mid_step_c = Arc::clone(&mid_step);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or("");
        let last = msgs.last().unwrap();
        if sys.contains("Mid") {
            let n = mid_step_c.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                return Ok(tool_reply(vec![json!({
                    "id": "bg_1",
                    "name": "long_bg",
                    "arguments": "{}"
                })]));
            }
            if n == 1 {
                // Detach the newly backgrounded task so it survives mid_1's turn completion!
                let content = last["content"].as_str().unwrap_or("{}");
                let parsed: Value = serde_json::from_str(content).unwrap_or_default();
                let task_id = parsed["taskId"].as_str().unwrap_or_default();
                return Ok(tool_reply(vec![json!({
                    "id": "bg_detach",
                    "name": "background_task",
                    "arguments": json!({"action": "detach", "taskId": task_id}).to_string()
                })]));
            }
            return Ok(text_reply("mid-detached-running"));
        }
        if sys.contains("Leaf") {
            return Ok(text_reply("leaf-ready"));
        }
        if last["role"].as_str() == Some("user")
            && last["content"].as_str().unwrap_or("").contains("test-close-guards")
        {
            return Ok(tool_reply(vec![
                json!({
                    "id": "bad_extra",
                    "name": "conversation_close",
                    "arguments": "{\"targetId\":\"mid_1\",\"extra\":true}"
                }),
                json!({
                    "id": "missing_tgt",
                    "name": "conversation_close",
                    "arguments": "{\"targetId\":\"does_not_exist\"}"
                }),
                json!({
                    "id": "self_tgt",
                    "name": "conversation_close",
                    "arguments": "{\"targetId\":\"main\"}"
                }),
            ]));
        }
        if last["role"].as_str() == Some("user")
            && last["content"].as_str().unwrap_or("").contains("close-mid-tree")
        {
            return Ok(tool_reply(vec![json!({
                "id": "close_mid",
                "name": "conversation_close",
                "arguments": "{\"targetId\":\"mid_1\"}"
            })]));
        }
        if last["role"].as_str() == Some("tool") && main_step_c.fetch_add(1, Ordering::SeqCst) < 10 {
            return Ok(text_reply("done"));
        }
        Ok(text_reply("done"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main).unwrap(),
            define_profile(p_mid).unwrap(),
            define_profile(p_leaf).unwrap(),
        ],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![t_bg];
    s_opts.protocol = Some(proto);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Create mid_1 -> grand_1 persistent subtree
    let mut mid_opts = CreateConversationOptions::new("mid");
    mid_opts.parent_id = Some("main".into());
    mid_opts.conversation_id = Some("mid_1".into());
    sess.conversations().create(mid_opts).await.unwrap();

    let mut grand_opts = CreateConversationOptions::new("leaf");
    grand_opts.parent_id = Some("mid_1".into());
    grand_opts.conversation_id = Some("grand_1".into());
    sess.conversations().create(grand_opts).await.unwrap();

    // Set foreground to grand_1 so we verify closing mid_1 resets foregroundConversationId -> "main".
    sess.conversations().set_foreground("grand_1").await.unwrap();
    assert_eq!(sess.conversations().foreground().unwrap().id(), "grand_1");

    // Run mid_1 so it spawns a detached background task (filling the single session-wide slot max_tasks = 1)
    sess.submit("launch bg", Some("mid_1"), None).await.unwrap();
    bg_started.notified().await;
    wait_until_idle_or_closed(&sess, "mid_1").await;
    assert!(
        !bg_cancelled.load(Ordering::SeqCst),
        "detached background task must stay alive after mid_1 turn finishes"
    );

    // Test strict argument validation, 404, and 403 non-descendant (self)
    sess.submit("test-close-guards", Some("main"), None).await.unwrap();
    wait_until_idle_or_closed(&sess, "main").await;

    // Close mid_1 via tool -> should close BOTH mid_1 and grand_1, stop detached bg task, reset foreground
    sess.submit("close-mid-tree", Some("main"), None).await.unwrap();
    wait_until_idle_or_closed(&sess, "main").await;

    let msgs = sess.messages(Some("main")).unwrap();
    let tool_msg = |call_id: &str| -> Value {
        let m = msgs
            .iter()
            .find(|m| m["role"].as_str() == Some("tool") && m["callId"].as_str() == Some(call_id))
            .unwrap();
        serde_json::from_str(m["content"].as_str().unwrap()).unwrap()
    };

    assert_eq!(tool_msg("bad_extra")["error"]["code"], json!("invalid-tool-arguments"));
    assert_eq!(tool_msg("missing_tgt")["error"]["code"], json!("conversation-not-found"));
    assert_eq!(tool_msg("self_tgt")["error"]["code"], json!("not-descendant"));

    let close_mid = tool_msg("close_mid");
    assert_eq!(close_mid["conversationId"], json!("mid_1"));
    assert_eq!(close_mid["lifecycle"], json!("closed"));
    assert_eq!(close_mid["closedSubtreeCount"], json!(2));
    assert_eq!(close_mid["alreadyClosed"], json!(false));

    assert_eq!(
        sess.conversation("mid_1").unwrap().record().unwrap()["lifecycle"],
        json!("closed")
    );
    assert_eq!(
        sess.conversation("grand_1").unwrap().record().unwrap()["lifecycle"],
        json!("closed")
    );
    assert_eq!(
        sess.conversations().foreground().unwrap().id(),
        "main",
        "closing subtree containing foregroundConversationId must reset foreground to main"
    );
    assert!(
        bg_cancelled.load(Ordering::SeqCst),
        "detached background task owned by closed child must be cancelled and stopped"
    );

    server.close().await;
}

#[tokio::test]
async fn closing_paused_child_with_pending_hitl_and_unpaired_call_settles_cleanly_for_sideband_ask() {
    let dir = tempfile::tempdir().unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 1,
        max_active_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/fast");
    p_worker.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ..Default::default()
    });

    let worker_asked = Arc::new(AtomicBool::new(false));
    let worker_asked_c = Arc::clone(&worker_asked);
    let sideband_seen_messages: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let sideband_seen_c = Arc::clone(&sideband_seen_messages);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_content = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
        if last_content.contains("consultation") {
            *sideband_seen_c.lock().unwrap() = msgs.clone();
            return Ok(text_reply("clean-history-answer"));
        }
        let sys = msgs[0]["content"].as_str().unwrap_or("");
        if sys.contains("Worker") && !worker_asked_c.swap(true, Ordering::SeqCst) {
            return Ok(tool_reply(vec![json!({
                "id": "ask_1",
                "name": "ask_user",
                "arguments": "{\"question\":\"approve?\"}"
            })]));
        }
        if last_content.contains("ask-closed-worker") {
            return Ok(tool_reply(vec![json!({
                "id": "ask_w1",
                "name": "conversation_ask",
                "arguments": "{\"targetId\":\"w1\",\"question\":\"what were you doing?\"}"
            })]));
        }
        Ok(text_reply("ok"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap(), define_profile(p_worker).unwrap()],
        vec![default_provider()],
    );
    s_opts.protocol = Some(proto);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut w_opts = CreateConversationOptions::new("worker");
    w_opts.parent_id = Some("main".into());
    w_opts.conversation_id = Some("w1".into());
    sess.conversations().create(w_opts).await.unwrap();

    // Start w1 -> it blocks on ask_user (unpaired assistant toolCall + pending HITL interaction)
    sess.submit("do work", Some("w1"), None).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while sess.interactions().list_pending(Some("w1")).unwrap().is_empty() {
        assert!(tokio::time::Instant::now() < deadline, "w1 never emitted ask_user");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Close w1 directly while active/pending HITL -> settles HITL, cancels running turn/call,
    // pairs assistant(toolCalls) with cancelled tool receipt, and closes atomically!
    let closed = sess.conversations().close("w1").await.unwrap();
    assert_eq!(closed["lifecycle"], json!("closed"));
    assert!(
        sess.interactions().list_pending(Some("w1")).unwrap().is_empty(),
        "closing conversation must settle all pending HITL interactions"
    );
    assert!(
        sess.turns(Some("w1"))
            .unwrap()
            .iter()
            .all(|t| t["status"].as_str() != Some("running")),
        "no turn may remain running on a closed conversation"
    );

    // Sideband `conversation_ask` against the closed worker MUST succeed with balanced tool history!
    sess.submit("ask-closed-worker", Some("main"), None).await.unwrap();
    wait_until_idle_or_closed(&sess, "main").await;

    let sb_msgs = sideband_seen_messages.lock().unwrap().clone();
    assert!(!sb_msgs.is_empty(), "sideband consultation must have run");
    // Verify the ask_user assistant tool_call was paired with a tool receipt before the sideband directive!
    assert!(
        sb_msgs
            .iter()
            .any(|m| m["role"].as_str() == Some("tool") && m["callId"].as_str() == Some("ask_1")),
        "sideband history must pair the cancelled ask_user tool call: {sb_msgs:?}"
    );

    server.close().await;
}

#[tokio::test]
async fn closing_paused_child_settles_parked_turn_and_queued_directives_atomically() {
    let dir = tempfile::tempdir().unwrap();
    let tool_entered = Arc::new(tokio::sync::Notify::new());
    let release_tool = Arc::new(tokio::sync::Notify::new());
    let te_c = Arc::clone(&tool_entered);
    let rt_c = Arc::clone(&release_tool);
    let t_gate = define_tool(ToolOptions::new(
        "gate_tool",
        "Gate tool",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let te = Arc::clone(&te_c);
            let rt = Arc::clone(&rt_c);
            Box::pin(async move {
                te.notify_one();
                rt.notified().await;
                Ok(json!({"ok": true}))
            })
        }),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["gate_tool".into()];
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 1,
        max_active_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/fast");
    p_worker.tools = vec!["gate_tool".into()];
    p_worker.on_before_settle = Some(Arc::new(|_| {
        Box::pin(async {
            Ok(SettleDecision::Pause {
                reason: Some("waiting for host review".into()),
            })
        })
    }));

    let worker_called_gate = Arc::new(AtomicBool::new(false));
    let wcg_c = Arc::clone(&worker_called_gate);
    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or("");
        let last = msgs.last().unwrap();
        if sys.contains("Worker") {
            if !wcg_c.swap(true, Ordering::SeqCst) {
                return Ok(tool_reply(vec![json!({
                    "id": "g1",
                    "name": "gate_tool",
                    "arguments": "{}"
                })]));
            }
            return Ok(text_reply("worker-draft-ready"));
        }
        if last["role"].as_str() == Some("user")
            && last["content"].as_str().unwrap_or("").contains("observe-paused")
        {
            return Ok(tool_reply(vec![json!({
                "id": "obs_paused",
                "name": "conversation_observe",
                "arguments": "{\"conversationIds\":[\"w_paused\"],\"wait\":false}"
            })]));
        }
        Ok(text_reply("ok"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap(), define_profile(p_worker).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![t_gate];
    s_opts.protocol = Some(proto);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut w_opts = CreateConversationOptions::new("worker");
    w_opts.parent_id = Some("main".into());
    w_opts.conversation_id = Some("w_paused".into());
    sess.conversations().create(w_opts).await.unwrap();

    // Start w_paused; while it is blocked inside `gate_tool`, queue a `followUp` directive,
    // then release `gate_tool` so `on_before_settle` parks w_paused in `lifecycle = "paused"`.
    sess.submit("trigger host pause", Some("w_paused"), None)
        .await
        .unwrap();
    tool_entered.notified().await;
    let mut dir_opts = DirectiveOptions::default();
    dir_opts.conversation_id = Some("w_paused".into());
    sess.directive(
        "followUp",
        vec![json!({"type": "message", "content": "queued follow-up"})],
        dir_opts,
    )
    .await
    .unwrap();
    release_tool.notify_one();

    let rec = wait_until_idle_or_closed(&sess, "w_paused").await;
    assert_eq!(rec["lifecycle"], json!("paused"));
    assert!(
        sess.turns(Some("w_paused"))
            .unwrap()
            .iter()
            .any(|t| t["status"].as_str() == Some("running")),
        "paused child should hold a parked running turn before close"
    );

    // Observe paused child -> acceptsSend MUST be true (paused accepts durable inbox messages)
    sess.submit("observe-paused", Some("main"), None)
        .await
        .unwrap();
    wait_until_idle_or_closed(&sess, "main").await;
    let main_msgs = sess.messages(Some("main")).unwrap();
    let obs_m = main_msgs
        .iter()
        .find(|m| m["role"].as_str() == Some("tool") && m["callId"].as_str() == Some("obs_paused"))
        .unwrap();
    let obs_val: Value = serde_json::from_str(obs_m["content"].as_str().unwrap()).unwrap();
    assert_eq!(obs_val["conversations"][0]["lifecycle"], json!("paused"));
    assert_eq!(obs_val["conversations"][0]["acceptsSend"], json!(true));

    // Close the paused child -> parked running turn AND queued followUp directive MUST be cancelled
    // and pauseReason/pauseNote stripped!
    let closed = sess.conversations().close("w_paused").await.unwrap();
    assert_eq!(closed["lifecycle"], json!("closed"));
    assert!(closed.get("pauseReason").is_none());
    assert!(closed.get("pauseNote").is_none());
    assert!(
        sess.turns(Some("w_paused"))
            .unwrap()
            .iter()
            .all(|t| t["status"].as_str() != Some("running")),
        "closing a paused child must cancel its parked running turn"
    );
    // Verify queued follow-up never executes on closed child (only original user prompt exists).
    let w_msgs = sess.messages(Some("w_paused")).unwrap();
    assert!(
        !w_msgs
            .iter()
            .any(|m| m["content"].as_str() == Some("queued follow-up")),
        "queued followUp directive must be cancelled when paused child closes"
    );

    server.close().await;
}

#[tokio::test]
async fn conversation_ask_model_error_is_sanitized_through_public_diagnostics() {
    let dir = tempfile::tempdir().unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["peer".into()],
        max_depth: 1,
        max_active_children: 2,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let p_peer = ProfileOptions::new("peer", "Peer", "prov/fast");

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().unwrap();
        if last["content"].as_str().unwrap_or("").contains("consultation") {
            let mut err = Error::new("model-error", 502).with_details(json!({
                "upstream": {
                    "type": "invalid_request_error",
                    "rawMessage": "internal stack trace should never leak",
                },
                "secretHeader": "Bearer SUPER_SECRET_TOKEN",
                "rawProse": "internal stack trace should never leak",
            }));
            err.is_model_error = true;
            return Err(err);
        }
        if last["role"].as_str() == Some("user")
            && last["content"].as_str().unwrap_or("").contains("ask-broken")
        {
            return Ok(tool_reply(vec![json!({
                "id": "ask_err",
                "name": "conversation_ask",
                "arguments": "{\"targetId\":\"p1\",\"question\":\"hello?\"}"
            })]));
        }
        Ok(text_reply("handled"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap(), define_profile(p_peer).unwrap()],
        vec![default_provider()],
    );
    s_opts.protocol = Some(proto);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut p_opts = CreateConversationOptions::new("peer");
    p_opts.parent_id = Some("main".into());
    p_opts.conversation_id = Some("p1".into());
    sess.conversations().create(p_opts).await.unwrap();

    sess.submit("ask-broken", Some("main"), None).await.unwrap();
    wait_until_idle_or_closed(&sess, "main").await;

    let msgs = sess.messages(Some("main")).unwrap();
    let tool_m = msgs
        .iter()
        .find(|m| m["role"].as_str() == Some("tool") && m["callId"].as_str() == Some("ask_err"))
        .unwrap();
    let raw_content = tool_m["content"].as_str().unwrap();
    assert!(
        !raw_content.contains("SUPER_SECRET_TOKEN") && !raw_content.contains("internal stack trace"),
        "raw model error details must be stripped by public_diagnostics: {raw_content}"
    );
    let parsed: Value = serde_json::from_str(raw_content).unwrap();
    assert_eq!(parsed["error"]["code"], json!("model-error"));
    assert_eq!(
        parsed["error"]["details"]["upstream"]["type"],
        json!("invalid_request_error")
    );
    assert!(parsed["error"]["details"]["upstream"].get("rawMessage").is_none());

    // Persisted CallRecord.error must also be sanitized through public_diagnostics!
    let ask_ref = tool_m["callRef"].as_str().unwrap();
    let fact = sess
        .conversation("main")
        .unwrap()
        .tool_facts_by_refs(&[ask_ref], ToolFactsByRefsOptions::default())
        .unwrap();
    let persisted_err_str = fact.items[0]["error"].to_string();
    assert!(
        !persisted_err_str.contains("SUPER_SECRET_TOKEN")
            && !persisted_err_str.contains("internal stack trace"),
        "CallRecord.error must not leak raw upstream diagnostics: {persisted_err_str}"
    );
    assert_eq!(
        fact.items[0]["error"]["details"]["upstream"]["type"],
        json!("invalid_request_error")
    );

    server.close().await;
}

#[tokio::test]
async fn concurrent_cancel_and_close_never_resurrect_active_subtree_and_enforce_sibling_parent_403() {
    let dir = tempfile::tempdir().unwrap();
    let mid_started = Arc::new(tokio::sync::Notify::new());
    let grand_started = Arc::new(tokio::sync::Notify::new());
    let ms_c = Arc::clone(&mid_started);
    let gs_c = Arc::clone(&grand_started);

    let t_slow = define_tool(ToolOptions::new(
        "slow_work",
        "Slow cancellable work",
        json!({"type": "object"}),
        Arc::new(move |_, ctx| {
            let ms = Arc::clone(&ms_c);
            let gs = Arc::clone(&gs_c);
            Box::pin(async move {
                if ctx.conversation_id == "mid_live" {
                    ms.notify_one();
                } else if ctx.conversation_id == "grand_live" {
                    gs.notify_one();
                }
                let mut sig = ctx.cancel;
                // Deliberately take a short grace delay after cancel before finishing to stress
                // concurrent `abort_for_cancel()` callers (B1 regression test).
                loop {
                    if *sig.borrow() {
                        tokio::time::sleep(Duration::from_millis(60)).await;
                        return Ok(json!({"late": true}));
                    }
                    if sig.changed().await.is_err() {
                        return Err(Error::new("cancelled", 499));
                    }
                }
            })
        }),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["slow_work".into()];
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["mid".into(), "leaf".into()],
        max_depth: 2,
        max_active_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_mid = ProfileOptions::new("mid", "Mid", "prov/fast");
    p_mid.tools = vec!["slow_work".into()];
    p_mid.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["leaf".into()],
        max_depth: 1,
        max_active_children: 2,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_leaf = ProfileOptions::new("leaf", "Leaf", "prov/fast");
    p_leaf.tools = vec!["slow_work".into()];

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().unwrap();
        let last_content = last["content"].as_str().unwrap_or("");
        if last["role"].as_str() == Some("user") && last_content == "run-slow" {
            return Ok(tool_reply(vec![json!({
                "id": "sw1",
                "name": "slow_work",
                "arguments": "{}"
            })]));
        }
        if last["role"].as_str() == Some("user") && last_content == "try-close-non-descendants" {
            return Ok(tool_reply(vec![
                json!({
                    "id": "close_parent",
                    "name": "conversation_close",
                    "arguments": "{\"targetId\":\"main\"}"
                }),
                json!({
                    "id": "close_sibling",
                    "name": "conversation_close",
                    "arguments": "{\"targetId\":\"mid_live\"}"
                }),
            ]));
        }
        if last["role"].as_str() == Some("user") && last_content == "concurrent-cancel-and-close" {
            return Ok(tool_reply(vec![
                json!({
                    "id": "cc_cancel",
                    "name": "conversation_cancel",
                    "arguments": "{\"targetId\":\"mid_live\"}"
                }),
                json!({
                    "id": "cc_close_1",
                    "name": "conversation_close",
                    "arguments": "{\"targetId\":\"mid_live\"}"
                }),
                json!({
                    "id": "cc_close_2",
                    "name": "conversation_close",
                    "arguments": "{\"targetId\":\"mid_live\"}"
                }),
            ]));
        }
        Ok(text_reply("settled"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main).unwrap(),
            define_profile(p_mid).unwrap(),
            define_profile(p_leaf).unwrap(),
        ],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![t_slow];
    s_opts.protocol = Some(proto);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Create mid_live -> grand_live AND sibling mid_other
    for (cid, parent, prof) in [
        ("mid_live", "main", "mid"),
        ("grand_live", "mid_live", "leaf"),
        ("mid_other", "main", "mid"),
    ] {
        let mut opts = CreateConversationOptions::new(prof);
        opts.parent_id = Some(parent.into());
        opts.conversation_id = Some(cid.into());
        sess.conversations().create(opts).await.unwrap();
    }

    // Sibling / parent 403 not-descendant check (mid_other cannot close main or sibling mid_live)
    sess.submit("try-close-non-descendants", Some("mid_other"), None)
        .await
        .unwrap();
    wait_until_idle_or_closed(&sess, "mid_other").await;
    let other_msgs = sess.messages(Some("mid_other")).unwrap();
    for call_id in ["close_parent", "close_sibling"] {
        let m = other_msgs
            .iter()
            .find(|m| m["role"].as_str() == Some("tool") && m["callId"].as_str() == Some(call_id))
            .unwrap();
        let v: Value = serde_json::from_str(m["content"].as_str().unwrap()).unwrap();
        assert_eq!(
            v["error"]["code"],
            json!("not-descendant"),
            "call_id={call_id} must be rejected with 403 not-descendant"
        );
    }

    // Start BOTH mid_live and grand_live concurrently
    sess.submit("run-slow", Some("mid_live"), None).await.unwrap();
    sess.submit("run-slow", Some("grand_live"), None).await.unwrap();
    mid_started.notified().await;
    grand_started.notified().await;

    // Fire concurrent [conversation_cancel, conversation_close, conversation_close] in ONE batch!
    sess.submit("concurrent-cancel-and-close", Some("main"), None)
        .await
        .unwrap();
    wait_until_idle_or_closed(&sess, "main").await;
    // Allow any lingering async cleanup to finish, then confirm NEITHER resurrected to "idle"!
    tokio::time::sleep(Duration::from_millis(120)).await;

    for cid in ["mid_live", "grand_live"] {
        let rec = sess.conversation(cid).unwrap().record().unwrap();
        assert_eq!(
            rec["lifecycle"],
            json!("closed"),
            "{cid} must remain permanently closed after concurrent cancel+close"
        );
        assert!(
            sess.turns(Some(cid))
                .unwrap()
                .iter()
                .all(|t| t["status"].as_str() != Some("running")),
            "{cid} must have zero running turns after close"
        );
    }

    server.close().await;
}

#[tokio::test]
async fn already_closed_ephemeral_detached_bg_task_is_swept_on_close() {
    let dir = tempfile::tempdir().unwrap();
    let bg_dropped = Arc::new(AtomicBool::new(false));
    let bg_started = Arc::new(tokio::sync::Notify::new());
    let bd_c = Arc::clone(&bg_dropped);
    let bs_c = Arc::clone(&bg_started);

    let mut t_bg_opts = ToolOptions::new(
        "ephem_bg",
        "Background tool for ephemeral child",
        json!({"type": "object"}),
        Arc::new(move |_, ctx| {
            let dropped = Arc::clone(&bd_c);
            let started = Arc::clone(&bs_c);
            Box::pin(async move {
                struct DropFlag(Arc<AtomicBool>);
                impl Drop for DropFlag {
                    fn drop(&mut self) {
                        self.0.store(true, Ordering::SeqCst);
                    }
                }
                let _flag = DropFlag(dropped);
                started.notify_one();
                let mut sig = ctx.cancel;
                loop {
                    if *sig.borrow() {
                        return Err(Error::new("cancelled", 499));
                    }
                    if sig.changed().await.is_err() {
                        return Err(Error::new("cancelled", 499));
                    }
                }
            })
        }),
    );
    t_bg_opts.background = Some(ToolBackground {
        foreground_timeout_ms: Some(120),
        max_lifetime_ms: Some(60_000),
        allow_detach: Some(true),
        kind: Some("service".into()),
    });
    let t_bg = define_tool(t_bg_opts).unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["ephem_bg".into()];
    p_main.background = Some(BackgroundOptions {
        max_tasks: Some(1),
        allow_detach: Some(true),
    });
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["ephem".into()],
        max_depth: 1,
        max_active_children: 2,
        default_retention: Some(RetentionPolicy::Ephemeral),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_ephem = ProfileOptions::new("ephem", "Ephem", "prov/fast");
    p_ephem.retention = RetentionPolicy::Ephemeral;
    p_ephem.tools = vec!["ephem_bg".into()];
    p_ephem.background = Some(BackgroundOptions {
        max_tasks: Some(1),
        allow_detach: Some(true),
    });

    let ephem_step = Arc::new(AtomicUsize::new(0));
    let es_c = Arc::clone(&ephem_step);
    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or("");
        let last = msgs.last().unwrap();
        if sys.contains("Ephem") {
            let n = es_c.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                return Ok(tool_reply(vec![json!({
                    "id": "ebg_1",
                    "name": "ephem_bg",
                    "arguments": "{}"
                })]));
            }
            if n == 1 {
                let parsed: Value =
                    serde_json::from_str(last["content"].as_str().unwrap_or("{}")).unwrap_or_default();
                let task_id = parsed["taskId"].as_str().unwrap_or_default();
                return Ok(tool_reply(vec![json!({
                    "id": "ebg_detach",
                    "name": "background_task",
                    "arguments": json!({"action": "detach", "taskId": task_id}).to_string()
                })]));
            }
            return Ok(text_reply("ephem-done"));
        }
        Ok(text_reply("main-done"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap(), define_profile(p_ephem).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![t_bg];
    s_opts.protocol = Some(proto);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut e_opts = CreateConversationOptions::new("ephem");
    e_opts.parent_id = Some("main".into());
    e_opts.conversation_id = Some("e_bg".into());
    sess.conversations().create(e_opts).await.unwrap();

    // Ephemeral child detaches background task and auto-closes at turn end
    sess.submit("launch detached", Some("e_bg"), None).await.unwrap();
    bg_started.notified().await;
    let rec = wait_until_idle_or_closed(&sess, "e_bg").await;
    assert_eq!(rec["lifecycle"], json!("closed"));
    assert!(
        !bg_dropped.load(Ordering::SeqCst),
        "detached bg task survives ephemeral turn completion until explicitly swept"
    );

    // Calling close on the already-closed ephemeral child MUST still sweep its detached bg task (I2)!
    let _ = sess.conversations().close("e_bg").await.unwrap();
    assert!(
        bg_dropped.load(Ordering::SeqCst),
        "close() must stop detached background tasks even on already-closed nodes"
    );

    server.close().await;
}
