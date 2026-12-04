//! v0.17.0 integration and adversarial tests for conversation close, root survival invariant,
//! ref-counted `closing_conversations` barrier, ephemeral auto-close completeness, monotonic
//! sticky mounting + 3-tier Layer 4a collaboration prompts, pure structured error details &
//! capability-aware bounded receipts, and `conversation_cancel` parity.

mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, ApprovalPolicy, BackgroundOptions, CompletionPolicy,
    CreateConversationOptions, CreateSessionOptions, DelegationOptions, DirectiveOptions, Error,
    HumanInteractionOptions, ModelStream, PostToInboxOptions, ProfileOptions, Protocol,
    RetentionPolicy, SettleDecision, ToolBackground, ToolFactsByRefsOptions, ToolOptions,
    UpdateMetadataOptions, create_agent_server, define_profile, define_tool,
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
        max_open_children: 1,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_ephem = ProfileOptions::new("ephem", "Ephem", "prov/fast");
    p_ephem.retention = RetentionPolicy::Ephemeral;
    p_ephem.delegation = Some(DelegationOptions {
        allowed_profiles: vec![],
        max_depth: 0,
        max_open_children: 0,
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
                    "arguments": "{\"profileId\":\"ephem\",\"conversationId\":\"c_ephem\",\"prompt\":\"go\"}"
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
                // 2. Send to closed ephemeral child -> pure structured details + capability-aware message
                2 => Ok(tool_reply(vec![json!({
                    "id": "send_ephem",
                    "name": "conversation_send",
                    "arguments": "{\"targetId\":\"c_ephem\",\"content\":\"follow up\"}"
                })])),
                // 3. Spawn persistent child p_1 (fills max_open_children = 1)
                3 => Ok(tool_reply(vec![json!({
                    "id": "sp_p1",
                    "name": "conversation_spawn",
                    "arguments": "{\"profileId\":\"persist\",\"conversationId\":\"c_p1\",\"prompt\":\"hi\"}"
                })])),
                // 4. Wait for c_p1 to finish (idle)
                4 => Ok(tool_reply(vec![json!({
                    "id": "obs_p1",
                    "name": "conversation_observe",
                    "arguments": "{\"conversationIds\":[\"c_p1\"],\"wait\":true,\"timeoutMs\":3000}"
                })])),
                // 5. Try spawning c_p2 while c_p1 is still idle -> max-active-children (pure details, model msg recommends conversation_close)
                5 => Ok(tool_reply(vec![json!({
                    "id": "sp_p2_blocked",
                    "name": "conversation_spawn",
                    "arguments": "{\"profileId\":\"persist\",\"conversationId\":\"c_p2\",\"prompt\":\"hi\"}"
                })])),
                // 6. Close c_p1 via conversation_close
                6 => Ok(tool_reply(vec![json!({
                    "id": "close_p1",
                    "name": "conversation_terminate",
                    "arguments": "{\"targetId\":\"c_p1\"}"
                })])),
                // 7. Idempotent second close of c_p1
                7 => Ok(tool_reply(vec![json!({
                    "id": "close_p1_again",
                    "name": "conversation_terminate",
                    "arguments": "{\"targetId\":\"c_p1\"}"
                })])),
                // 8. Send to closed persistent child -> pure structured details + persistent message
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
                    "arguments": "{\"profileId\":\"persist\",\"conversationId\":\"c_p2\",\"prompt\":\"slot freed\"}"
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

    let main_tools = sess.list_tools(Some("main"), None).unwrap();
    assert!(main_tools.iter().any(|t| t.name == "conversation_terminate"));

    sess.submit("run-flow", Some("main"), None).await.unwrap();
    wait_until_idle_or_closed(&sess, "main").await;
    wait_until_idle_or_closed(&sess, "c_p2").await;

    // Host `conversations().create()` hitting `max-active-children` MUST NOT leak model tool names or `details.hint`!
    let mut host_over = CreateConversationOptions::new("persist");
    host_over.parent_id = Some("main".into());
    host_over.conversation_id = Some("c_p3_host".into());
    let host_err = sess.conversations().create(host_over).await.unwrap_err();
    assert_eq!(host_err.code, "max-open-children");
    assert_eq!(host_err.status, 409);
    let host_details = host_err.details.as_ref().unwrap();
    assert_eq!(host_details["parentId"], json!("main"));
    assert_eq!(host_details["limit"], json!(1));
    assert!(
        host_details.get("hint").is_none(),
        "host max-active-children details must not contain prose hint: {host_details}"
    );
    assert!(
        !host_err.to_string().contains("conversation_terminate"),
        "host API error must not leak model tool names"
    );

    let leaf_tools = sess.list_tools(Some("c_p2"), None).unwrap();
    assert!(!leaf_tools.iter().any(|t| t.name == "conversation_terminate"));

    let msgs = sess.messages(Some("main")).unwrap();
    let tool_msg = |call_id: &str| -> Value {
        let m = msgs
            .iter()
            .find(|m| m["role"].as_str() == Some("tool") && m["callId"].as_str() == Some(call_id))
            .unwrap_or_else(|| panic!("missing tool message for callId={call_id}"));
        serde_json::from_str(m["content"].as_str().unwrap()).unwrap()
    };

    // Spawn returns acceptsSend: true
    assert_eq!(tool_msg("sp_p1")["acceptsSend"], json!(true));

    // Ephemeral target-closed receipt: pure structured `details` (ZERO `hint`), capability-aware `message`
    let send_ephem = tool_msg("send_ephem");
    assert_eq!(send_ephem["error"]["code"], json!("target-closed"));
    assert_eq!(send_ephem["error"]["details"]["conversationId"], json!("c_ephem"));
    assert_eq!(send_ephem["error"]["details"]["retention"], json!("ephemeral"));
    assert_eq!(send_ephem["error"]["details"]["canAsk"], json!(true));
    assert!(send_ephem["error"]["details"]["closedAt"].is_string());
    assert!(
        send_ephem["error"]["details"].get("hint").is_none(),
        "v0.17.0 target-closed details must be pure structured (zero details.hint): {send_ephem}"
    );
    let ephem_msg = send_ephem["error"]["message"].as_str().unwrap();
    assert!(ephem_msg.contains("ephemeral"));
    assert!(ephem_msg.contains("conversation_ask"));
    assert!(ephem_msg.contains("conversation_spawn"));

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
    assert_eq!(call_err["message"], json!(ephem_msg));
    assert!(call_err["details"].get("hint").is_none());
    assert_eq!(call_err["details"]["canAsk"], json!(true));

    // Model `conversation_spawn` max-active-children: pure details (NO hint), message recommends conversation_close
    let sp_blocked = tool_msg("sp_p2_blocked");
    assert_eq!(sp_blocked["error"]["code"], json!("max-open-children"));
    assert!(sp_blocked["error"]["details"].get("hint").is_none());
    assert!(
        sp_blocked["error"]["message"]
            .as_str()
            .unwrap()
            .contains("conversation_terminate")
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

    // Persistent target-closed receipt: pure details (NO hint), persistent message
    let send_p1 = tool_msg("send_p1");
    assert_eq!(send_p1["error"]["code"], json!("target-closed"));
    assert_eq!(send_p1["error"]["details"]["retention"], json!("persistent"));
    assert_eq!(send_p1["error"]["details"]["canAsk"], json!(true));
    assert!(send_p1["error"]["details"]["closedAt"].is_string());
    assert!(send_p1["error"]["details"].get("hint").is_none());
    let p1_msg = send_p1["error"]["message"].as_str().unwrap();
    assert!(p1_msg.contains("permanently closed"));
    assert!(p1_msg.contains("conversation_ask"));

    // conversation_observe reports acceptsSend == false and closedAt for closed child
    let obs_closed = tool_msg("obs_p1_closed");
    let item = &obs_closed["conversations"][0];
    assert_eq!(item["conversationId"], json!("c_p1"));
    assert_eq!(item["acceptsSend"], json!(false));
    assert!(item["closedAt"].is_string());

    // Re-spawn after close succeeded
    assert_eq!(tool_msg("sp_p2_ok")["acceptsSend"], json!(true));

    server.close().await;
}

#[tokio::test]
async fn root_survival_invariant_legacy_fallback_and_foreground_reset_across_all_close_paths() {
    let dir = tempfile::tempdir().unwrap();

    let mut p_eph_root = ProfileOptions::new("eph_root", "Ephemeral root", "prov/fast");
    p_eph_root.retention = RetentionPolicy::Ephemeral;

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into(), "ephem".into()],
        max_depth: 1,
        max_open_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let p_worker = ProfileOptions::new("worker", "Worker", "prov/fast");
    let mut p_ephem = ProfileOptions::new("ephem", "Ephem", "prov/fast");
    p_ephem.retention = RetentionPolicy::Ephemeral;

    let fail_next = Arc::new(AtomicBool::new(false));
    let fn_c = Arc::clone(&fail_next);
    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
        if last.contains("fail-me") || fn_c.load(Ordering::SeqCst) {
            return Err(Error::new("model-error", 502));
        }
        Ok(text_reply("ok"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_eph_root).unwrap(),
            define_profile(p_main).unwrap(),
            define_profile(p_worker).unwrap(),
            define_profile(p_ephem).unwrap(),
        ],
        vec![default_provider()],
    );
    s_opts.protocol = Some(proto);
    let server = create_agent_server(s_opts).unwrap();

    // 1. `create_session` MUST reject ephemeral root profile with `400 invalid-input` (`root-must-be-persistent`).
    let eph_err = server
        .create_session(CreateSessionOptions::new("eph_root"))
        .await
        .unwrap_err();
    assert_eq!(eph_err.code, "invalid-input");
    assert_eq!(eph_err.status, 400);
    assert_eq!(
        eph_err.details,
        Some(json!({"field": "profile", "reason": "root-must-be-persistent"}))
    );

    // 2. Persistent root persists `rootConversationId: "main"` and rejects close on BOTH registry & handle.
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("root-surv".into());
    let sess = server.create_session(cs).await.unwrap();

    let err_reg = sess.conversations().terminate("main").await.unwrap_err();
    assert_eq!(err_reg.code, "cannot-close-root");
    assert_eq!(err_reg.status, 409);
    assert_eq!(err_reg.details, Some(json!({"conversationId": "main"})));

    let err_hdl = sess.conversation("main").unwrap().terminate().await.unwrap_err();
    assert_eq!(err_hdl.code, "cannot-close-root");
    assert_eq!(err_hdl.status, 409);
    assert_eq!(err_hdl.details, Some(json!({"conversationId": "main"})));

    // Verify `rootConversationId: "main"` survives update_metadata, set_foreground, and rewind!
    let start_pts = sess.safe_points(None).unwrap();
    let start_pt = start_pts[0]["pointId"].as_str().unwrap().to_owned();
    let _ = sess
        .update_metadata(json!({"tag": "v17"}), UpdateMetadataOptions::default())
        .await
        .unwrap();
    let mut w_opts = CreateConversationOptions::new("worker");
    w_opts.parent_id = Some("main".into());
    w_opts.conversation_id = Some("w1".into());
    sess.conversations().create(w_opts).await.unwrap();
    sess.conversations().set_foreground("w1").await.unwrap();
    assert_eq!(sess.conversations().foreground().unwrap().id(), "w1");

    // Host close resets foreground -> rootConversationId
    let _ = sess.conversations().terminate("w1").await.unwrap();
    assert_eq!(sess.conversations().foreground().unwrap().id(), "main");

    // Rewind back to start point and confirm root is still protected!
    sess.rewind(&start_pt, None, None).await.unwrap();
    assert_eq!(
        sess.conversations().terminate("main").await.unwrap_err().code,
        "cannot-close-root"
    );

    // 3. Ephemeral auto-close on `complete_turn` resets foreground -> main!
    let mut e1_opts = CreateConversationOptions::new("ephem");
    e1_opts.parent_id = Some("main".into());
    e1_opts.conversation_id = Some("e_complete".into());
    sess.conversations().create(e1_opts).await.unwrap();
    sess.conversations().set_foreground("e_complete").await.unwrap();
    sess.submit("finish normally", Some("e_complete"), None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.conversation("e_complete").unwrap().record().unwrap()["lifecycle"],
        json!("closed")
    );
    assert_eq!(
        sess.conversations().foreground().unwrap().id(),
        "main",
        "ephemeral auto-close via complete_turn MUST reset foreground to rootConversationId"
    );

    // 4. Ephemeral auto-close on `fail_turn` resets foreground -> main!
    let mut e2_opts = CreateConversationOptions::new("ephem");
    e2_opts.parent_id = Some("main".into());
    e2_opts.conversation_id = Some("e_fail".into());
    sess.conversations().create(e2_opts).await.unwrap();
    sess.conversations().set_foreground("e_fail").await.unwrap();
    sess.submit("fail-me", Some("e_fail"), None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.conversation("e_fail").unwrap().record().unwrap()["lifecycle"],
        json!("closed")
    );
    assert_eq!(
        sess.conversations().foreground().unwrap().id(),
        "main",
        "ephemeral auto-close via fail_turn MUST reset foreground to rootConversationId"
    );

    // 5. Ephemeral auto-close on `cancel_conversation` resets foreground -> main!
    let mut e3_opts = CreateConversationOptions::new("ephem");
    e3_opts.parent_id = Some("main".into());
    e3_opts.conversation_id = Some("e_cancel".into());
    sess.conversations().create(e3_opts).await.unwrap();
    sess.conversations().set_foreground("e_cancel").await.unwrap();
    sess.cancel_conversation("e_cancel", true, None).await.unwrap();
    assert_eq!(
        sess.conversation("e_cancel").unwrap().record().unwrap()["lifecycle"],
        json!("closed")
    );
    assert_eq!(
        sess.conversations().foreground().unwrap().id(),
        "main",
        "ephemeral auto-close via cancel_conversation MUST reset foreground to rootConversationId"
    );

    sess.close().await;

    // 6. Legacy pre-v0.17.0 v6 journal on disk WITHOUT `rootConversationId` in `session:meta`
    //    must cleanly fall back to `"main"` on reopen!
    let jpath = dir.path().join("sessions/root-surv/journal.jsonl");
    let raw = std::fs::read_to_string(&jpath).unwrap();
    assert!(
        raw.contains("\"rootConversationId\":\"main\""),
        "new v0.17.0 sessions must persist rootConversationId in session:meta"
    );
    let legacy_lines: Vec<String> = raw
        .lines()
        .map(|line| {
            let mut row: Value = serde_json::from_str(line).unwrap();
            if let Some(changes) = row["changes"].as_array_mut() {
                for ch in changes {
                    if ch["id"].as_str() == Some("session:meta")
                        && let Some(obj) = ch["value"].as_object_mut()
                    {
                        obj.remove("rootConversationId");
                    }
                }
            }
            // Recompute row sha256 to simulate a valid pre-v0.17.0 journal file on disk.
            if let Some(obj) = row.as_object_mut() {
                obj.remove("sha256");
            }
            // Note: Journal accepts legacy rows without `sha256` field or we strip index so cold open replays cleanly.
            serde_json::to_string(&row).unwrap()
        })
        .collect();
    std::fs::write(&jpath, format!("{}\n", legacy_lines.join("\n"))).unwrap();
    let idx_dir = dir.path().join("sessions/root-surv/index");
    if idx_dir.exists() {
        let _ = std::fs::remove_dir_all(&idx_dir);
    }

    let reopened = server.open_session("root-surv").await.unwrap();
    let legacy_err = reopened.conversations().terminate("main").await.unwrap_err();
    assert_eq!(legacy_err.code, "cannot-close-root");
    assert_eq!(legacy_err.status, 409);

    let mut lw_opts = CreateConversationOptions::new("worker");
    lw_opts.parent_id = Some("main".into());
    lw_opts.conversation_id = Some("legacy_fg".into());
    reopened.conversations().create(lw_opts).await.unwrap();
    reopened
        .conversations()
        .set_foreground("legacy_fg")
        .await
        .unwrap();
    reopened.conversations().terminate("legacy_fg").await.unwrap();
    assert_eq!(reopened.conversations().foreground().unwrap().id(), "main");

    reopened.close().await;
    server.close().await;
}

#[tokio::test]
async fn ephemeral_auto_close_cleans_directives_inbox_detached_bg_and_keeps_rewind_clean() {
    let dir = tempfile::tempdir().unwrap();
    let bg_dropped = Arc::new(AtomicBool::new(false));
    let bg_started = Arc::new(tokio::sync::Notify::new());
    let release_gate = Arc::new(tokio::sync::Notify::new());
    let gate_entered = Arc::new(tokio::sync::Notify::new());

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

    let ge_c = Arc::clone(&gate_entered);
    let rg_c = Arc::clone(&release_gate);
    let t_gate = define_tool(ToolOptions::new(
        "pause_gate",
        "Pause briefly so host can queue followUp + inbox",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let ge = Arc::clone(&ge_c);
            let rg = Arc::clone(&rg_c);
            Box::pin(async move {
                ge.notify_one();
                rg.notified().await;
                Ok(json!({"ok": true}))
            })
        }),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["ephem_bg".into(), "pause_gate".into()];
    p_main.background = Some(BackgroundOptions {
        max_tasks: Some(1),
        allow_detach: Some(true),
    });
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["ephem".into()],
        max_depth: 1,
        max_open_children: 2,
        default_retention: Some(RetentionPolicy::Ephemeral),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_ephem = ProfileOptions::new("ephem", "Ephem", "prov/fast");
    p_ephem.retention = RetentionPolicy::Ephemeral;
    p_ephem.tools = vec!["ephem_bg".into(), "pause_gate".into()];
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
            return match n {
                0 => Ok(tool_reply(vec![json!({
                    "id": "ebg_1",
                    "name": "ephem_bg",
                    "arguments": "{}"
                })])),
                1 => {
                    let parsed: Value = serde_json::from_str(
                        last["content"].as_str().unwrap_or("{}"),
                    )
                    .unwrap_or_default();
                    let task_id = parsed["taskId"].as_str().unwrap_or_default();
                    Ok(tool_reply(vec![json!({
                        "id": "ebg_detach",
                        "name": "background_task",
                        "arguments": json!({"action": "detach", "taskId": task_id}).to_string()
                    })]))
                }
                2 => Ok(tool_reply(vec![json!({
                    "id": "egate",
                    "name": "pause_gate",
                    "arguments": "{}"
                })])),
                _ => Ok(text_reply("ephem-done")),
            };
        }
        Ok(text_reply("main-done"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap(), define_profile(p_ephem).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![t_bg, t_gate];
    s_opts.protocol = Some(proto);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let start_pt = sess.safe_points(None).unwrap()[0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    let mut e_opts = CreateConversationOptions::new("ephem");
    e_opts.parent_id = Some("main".into());
    e_opts.conversation_id = Some("e_bg".into());
    sess.conversations().create(e_opts).await.unwrap();
    sess.conversations().set_foreground("e_bg").await.unwrap();

    // Ephemeral child spawns + detaches background task, then enters pause_gate
    sess.submit("launch detached", Some("e_bg"), None)
        .await
        .unwrap();
    bg_started.notified().await;
    gate_entered.notified().await;

    // While `e_bg` is active, queue BOTH a `followUp` directive AND a `wake: "never"` inbox event!
    let mut fu_opts = DirectiveOptions::default();
    fu_opts.conversation_id = Some("e_bg".into());
    sess.directive(
        "followUp",
        vec![json!({"type": "message", "content": "orphaned follow-up"})],
        fu_opts,
    )
    .await
    .unwrap();
    let mut ev_opts = PostToInboxOptions::new("cron", "orphaned inbox");
    ev_opts.conversation_id = Some("e_bg".into());
    ev_opts.wake = Some("never".into());
    sess.post_to_inbox(ev_opts).await.unwrap();

    // Release gate -> ephemeral turn completes and auto-closes!
    release_gate.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let rec = sess.conversation("e_bg").unwrap().record().unwrap();
    assert_eq!(rec["lifecycle"], json!("closed"));
    assert!(rec["closedAt"].is_string());
    assert_eq!(rec["stagedEvents"], json!([]));
    assert_eq!(
        sess.conversations().foreground().unwrap().id(),
        "main",
        "ephemeral auto-close must reset foreground to main"
    );
    // v0.17.0: ephemeral auto-close MUST stop detached background tasks IMMEDIATELY on turn teardown!
    assert!(
        bg_dropped.load(Ordering::SeqCst),
        "ephemeral auto-close must immediately stop detached background tasks without waiting for explicit close()"
    );
    // Rewind MUST succeed cleanly (proves queued pending-directive & inbox were cancelled and did NOT poison is_point_ready())!
    sess.rewind(&start_pt, None, None).await.unwrap();

    server.close().await;
}

#[tokio::test]
async fn conversation_close_enforces_strict_args_no_trim_404_403_and_closes_subtree_with_detached_bg_tasks() {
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
        max_open_children: 4,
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
        max_open_children: 2,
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
                    "name": "conversation_terminate",
                    "arguments": "{\"targetId\":\"mid_1\",\"extra\":true}"
                }),
                json!({
                    "id": "bad_empty",
                    "name": "conversation_terminate",
                    "arguments": "{\"targetId\":\"\"}"
                }),
                json!({
                    "id": "padded_no_trim",
                    "name": "conversation_terminate",
                    "arguments": "{\"targetId\":\" mid_1 \"}"
                }),
                json!({
                    "id": "missing_tgt",
                    "name": "conversation_terminate",
                    "arguments": "{\"targetId\":\"does_not_exist\"}"
                }),
                json!({
                    "id": "self_tgt",
                    "name": "conversation_terminate",
                    "arguments": "{\"targetId\":\"main\"}"
                }),
            ]));
        }
        if last["role"].as_str() == Some("user")
            && last["content"].as_str().unwrap_or("").contains("close-mid-tree")
        {
            return Ok(tool_reply(vec![json!({
                "id": "close_mid",
                "name": "conversation_terminate",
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

    let mut mid_opts = CreateConversationOptions::new("mid");
    mid_opts.parent_id = Some("main".into());
    mid_opts.conversation_id = Some("mid_1".into());
    sess.conversations().create(mid_opts).await.unwrap();

    let mut grand_opts = CreateConversationOptions::new("leaf");
    grand_opts.parent_id = Some("mid_1".into());
    grand_opts.conversation_id = Some("grand_1".into());
    sess.conversations().create(grand_opts).await.unwrap();

    sess.conversations().set_foreground("grand_1").await.unwrap();
    assert_eq!(sess.conversations().foreground().unwrap().id(), "grand_1");

    sess.submit("launch bg", Some("mid_1"), None).await.unwrap();
    bg_started.notified().await;
    wait_until_idle_or_closed(&sess, "mid_1").await;
    assert!(!bg_cancelled.load(Ordering::SeqCst));

    sess.submit("test-close-guards", Some("main"), None)
        .await
        .unwrap();
    wait_until_idle_or_closed(&sess, "main").await;

    // `padded_no_trim` (" mid_1 ") MUST NOT have trimmed and closed `mid_1`!
    assert_eq!(
        sess.conversation("mid_1").unwrap().record().unwrap()["lifecycle"],
        json!("idle")
    );

    sess.submit("close-mid-tree", Some("main"), None)
        .await
        .unwrap();
    wait_until_idle_or_closed(&sess, "main").await;

    let msgs = sess.messages(Some("main")).unwrap();
    let tool_msg = |call_id: &str| -> Value {
        let m = msgs
            .iter()
            .find(|m| m["role"].as_str() == Some("tool") && m["callId"].as_str() == Some(call_id))
            .unwrap();
        serde_json::from_str(m["content"].as_str().unwrap()).unwrap()
    };

    // v0.17.0 P0-4 fix: strict `invalid-arguments` (NOT `invalid-tool-arguments`), no `.trim()`!
    assert_eq!(tool_msg("bad_extra")["error"]["code"], json!("invalid-arguments"));
    assert_eq!(tool_msg("bad_empty")["error"]["code"], json!("invalid-arguments"));
    assert_eq!(
        tool_msg("padded_no_trim")["error"]["code"],
        json!("conversation-not-found")
    );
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
    assert_eq!(sess.conversations().foreground().unwrap().id(), "main");
    assert!(bg_cancelled.load(Ordering::SeqCst));

    server.close().await;
}

#[tokio::test]
async fn closed_intermediate_node_penetration_for_both_cancel_and_close() {
    let dir = tempfile::tempdir().unwrap();
    let grand_entered = Arc::new(tokio::sync::Notify::new());
    let ge_c = Arc::clone(&grand_entered);
    let t_hold = define_tool(ToolOptions::new(
        "hold_tool",
        "Hold until cancelled",
        json!({"type": "object"}),
        Arc::new(move |_, ctx| {
            let ge = Arc::clone(&ge_c);
            Box::pin(async move {
                ge.notify_one();
                let mut sig = ctx.cancel;
                while !*sig.borrow() {
                    if sig.changed().await.is_err() {
                        break;
                    }
                }
                Err(Error::new("cancelled", 499))
            })
        }),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["hold_tool".into()];
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["mid_eph".into(), "leaf_persist".into()],
        max_depth: 2,
        max_open_children: 4,
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_mid = ProfileOptions::new("mid_eph", "MidEphemeral", "prov/fast");
    p_mid.retention = RetentionPolicy::Ephemeral;
    p_mid.tools = vec!["hold_tool".into()];
    p_mid.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["leaf_persist".into()],
        max_depth: 1,
        max_open_children: 2,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_leaf = ProfileOptions::new("leaf_persist", "LeafPersist", "prov/fast");
    p_leaf.retention = RetentionPolicy::Persistent;
    p_leaf.tools = vec!["hold_tool".into()];

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
        if last == "run-grand" {
            return Ok(tool_reply(vec![json!({
                "id": "h1",
                "name": "hold_tool",
                "arguments": "{}"
            })]));
        }
        if last == "cancel-mid" {
            return Ok(tool_reply(vec![json!({
                "id": "can_mid",
                "name": "conversation_cancel",
                "arguments": "{\"targetId\":\"mid_c\"}"
            })]));
        }
        if last == "close-mid" {
            return Ok(tool_reply(vec![json!({
                "id": "cls_mid",
                "name": "conversation_terminate",
                "arguments": "{\"targetId\":\"mid_c\"}"
            })]));
        }
        if last == "close-mid-again" {
            return Ok(tool_reply(vec![json!({
                "id": "cls_mid_2",
                "name": "conversation_terminate",
                "arguments": "{\"targetId\":\"mid_c\"}"
            })]));
        }
        Ok(text_reply("ok"))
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
    s_opts.registered_tools = vec![t_hold];
    s_opts.protocol = Some(proto);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Create mid_c (ephemeral) -> grand_p (persistent), then let mid_c auto-close!
    let mut mid_o = CreateConversationOptions::new("mid_eph");
    mid_o.parent_id = Some("main".into());
    mid_o.conversation_id = Some("mid_c".into());
    sess.conversations().create(mid_o).await.unwrap();

    let mut grand_o = CreateConversationOptions::new("leaf_persist");
    grand_o.parent_id = Some("mid_c".into());
    grand_o.conversation_id = Some("grand_p".into());
    sess.conversations().create(grand_o).await.unwrap();

    sess.submit("finish mid", Some("mid_c"), None).await.unwrap();
    wait_until_idle_or_closed(&sess, "mid_c").await;
    assert_eq!(
        sess.conversation("mid_c").unwrap().record().unwrap()["lifecycle"],
        json!("closed")
    );

    // Activate grand_p beneath ALREADY-CLOSED mid_c
    sess.submit("run-grand", Some("grand_p"), None).await.unwrap();
    grand_entered.notified().await;

    // 1. `conversation_cancel(mid_c)` MUST penetrate closed `mid_c` to cancel active `grand_p`
    //    AND keep persistent `grand_p` in `"idle"` (never closing persistent target)!
    sess.submit("cancel-mid", Some("main"), None).await.unwrap();
    wait_until_idle_or_closed(&sess, "main").await;
    let grand_after_cancel = sess.conversation("grand_p").unwrap().record().unwrap();
    assert_eq!(
        grand_after_cancel["lifecycle"],
        json!("idle"),
        "conversation_cancel must penetrate closed mid_c and return persistent grand_p to idle"
    );

    // 2. `conversation_close(mid_c)` MUST penetrate closed `mid_c` to close live `grand_p`
    //    and report `closedSubtreeCount == 1, alreadyClosed == false`!
    sess.submit("close-mid", Some("main"), None).await.unwrap();
    wait_until_idle_or_closed(&sess, "main").await;
    assert_eq!(
        sess.conversation("grand_p").unwrap().record().unwrap()["lifecycle"],
        json!("closed")
    );

    // 3. Second `conversation_close(mid_c)` reports `closedSubtreeCount == 0, alreadyClosed == true`!
    sess.submit("close-mid-again", Some("main"), None)
        .await
        .unwrap();
    wait_until_idle_or_closed(&sess, "main").await;

    let msgs = sess.messages(Some("main")).unwrap();
    let tool_msg = |cid: &str| -> Value {
        let m = msgs
            .iter()
            .find(|m| m["role"] == "tool" && m["callId"] == cid)
            .unwrap();
        serde_json::from_str(m["content"].as_str().unwrap()).unwrap()
    };
    let c1 = tool_msg("cls_mid");
    assert_eq!(c1["closedSubtreeCount"], json!(1));
    assert_eq!(c1["alreadyClosed"], json!(false));
    let c2 = tool_msg("cls_mid_2");
    assert_eq!(c2["closedSubtreeCount"], json!(0));
    assert_eq!(c2["alreadyClosed"], json!(true));

    server.close().await;
}

#[tokio::test]
async fn monotonic_sticky_mounting_three_tier_layer4a_prompts_and_leaf_target_closed() {
    let dir = tempfile::tempdir().unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["mid".into(), "comm_leaf".into(), "no_deleg".into()],
        max_depth: 3,
        max_open_children: 8,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_mid = ProfileOptions::new("mid", "Mid", "prov/fast");
    p_mid.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["comm_leaf".into()],
        max_depth: 2,
        max_open_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_comm_leaf = ProfileOptions::new("comm_leaf", "CommLeaf", "prov/fast");
    p_comm_leaf.delegation = Some(DelegationOptions {
        allowed_profiles: vec![],
        max_depth: 0,
        max_open_children: 0,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let p_no_deleg = ProfileOptions::new("no_deleg", "NoDeleg", "prov/fast");

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
        if last == "leaf-send-closed" {
            return Ok(tool_reply(vec![json!({
                "id": "ls1",
                "name": "conversation_send",
                "arguments": "{\"targetId\":\"closed_peer\",\"content\":\"hi\"}"
            })]));
        }
        if last == "mid-close-child" {
            return Ok(tool_reply(vec![json!({
                "id": "mc1",
                "name": "conversation_terminate",
                "arguments": "{\"targetId\":\"child_of_mid\"}"
            })]));
        }
        Ok(text_reply("ok"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main).unwrap(),
            define_profile(p_mid).unwrap(),
            define_profile(p_comm_leaf).unwrap(),
            define_profile(p_no_deleg).unwrap(),
        ],
        vec![default_provider()],
    );
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Create:
    // - `comm_only` (Tier 3 leaf: !canSpawn, !canManageChildren, canComm)
    // - `closed_peer` (closed target for leaf send test)
    // - `holder` (remainingDepth = 1)
    // - `mid_parent` (canSpawn -> spawns/owns `child_of_mid`, then reparented under `holder` so remainingDepth drops to 0!)
    // - `no_deleg_node` (profile.delegation == None) with host-created child `host_child`
    let create_conv = |cid: &str, parent: &str, prof: &str| {
        let mut o = CreateConversationOptions::new(prof);
        o.parent_id = Some(parent.into());
        o.conversation_id = Some(cid.into());
        o
    };
    sess.conversations()
        .create(create_conv("comm_only", "main", "comm_leaf"))
        .await
        .unwrap();
    sess.conversations()
        .create(create_conv("closed_peer", "main", "comm_leaf"))
        .await
        .unwrap();
    sess.conversations().terminate("closed_peer").await.unwrap();
    sess.conversations()
        .create(create_conv("holder", "main", "mid"))
        .await
        .unwrap();
    // Create a depth-2 node `deep_holder` (`remainingDepth = 1`) so reparenting `mid_parent` (with 1 child)
    // Wait: reparent checks `np_rem >= 1 + max_rel_depth` -> for `mid_parent` with child `child_of_mid`, `max_rel_depth = 1`,
    // so if `mid_parent` is reparented to a node with `remainingDepth = 2`, `mid_parent` gets `remainingDepth = 1`.
    // Instead, let's test `remainingDepth == 0` via reparenting `mid_parent` AFTER closing/or via `max_depth = 1`:
    // Even simpler: create `mid_parent` under `holder` (depth 2, remainingDepth = 1), create `child_of_mid` under `mid_parent`
    // (depth 3, remainingDepth = 0), AND test `update_surface` clearing `allowedProfiles` on a separate profile OR
    // reparent a childless node? Wait: `mid_parent` has `remainingDepth = 1` under `holder`, and `holder` has `remainingDepth = 2`.
    // Let's also check: with `max_depth = 3` on main, `holder` has `remainingDepth = 2` (min(3-1, 2) = 2).
    // If we create `mid_parent` under `holder`, `mid_parent` has `remainingDepth = 1` (canSpawn = true).
    // Create `child_of_mid` under `mid_parent`, then `reparent("mid_parent", "holder")` keeps `rem = 1`,
    // whereas if we clear `mid`'s `allowed_profiles = []` via `update_surface`, `mid_parent` drops `canSpawn` to `false`
    // while retaining `hasAnyDescendants == true` -> Tier 2 (`!canSpawn && canManageChildren`)!
    sess.conversations()
        .create(create_conv("mid_parent", "holder", "mid"))
        .await
        .unwrap();
    sess.conversations()
        .create(create_conv("child_of_mid", "mid_parent", "comm_leaf"))
        .await
        .unwrap();
    sess.conversations()
        .create(create_conv("no_deleg_node", "main", "no_deleg"))
        .await
        .unwrap();
    sess.conversations()
        .create(create_conv("host_child", "no_deleg_node", "no_deleg"))
        .await
        .unwrap();

    // === Case A: Tier 3 Pure communication leaf (`comm_only`) ===
    let leaf_tools: Vec<String> = sess
        .list_tools(Some("comm_only"), None)
        .unwrap()
        .into_iter()
        .map(|t| t.name)
        .collect();
    assert!(leaf_tools.contains(&"conversation_observe".to_owned()));
    assert!(leaf_tools.contains(&"conversation_ask".to_owned()));
    assert!(leaf_tools.contains(&"conversation_send".to_owned()));
    assert!(!leaf_tools.contains(&"conversation_spawn".to_owned()));
    assert!(!leaf_tools.contains(&"conversation_cancel".to_owned()));
    assert!(!leaf_tools.contains(&"conversation_terminate".to_owned()));

    // Leaf `conversation_send` -> `target-closed`: pure details (NO hint), message NEVER mentions `conversation_spawn`!
    // Also inspect the ACTUAL outbound request payload (system prompt & mounted tool descriptions) sent for `comm_only`!
    let req_idx_before_leaf = proto.requests.lock().unwrap().len();
    sess.submit("leaf-send-closed", Some("comm_only"), None)
        .await
        .unwrap();
    wait_until_idle_or_closed(&sess, "comm_only").await;

    {
        let reqs = proto.requests.lock().unwrap();
        let leaf_req = &reqs[req_idx_before_leaf]["payload"];
        let leaf_sys = leaf_req["messages"][0]["content"].as_str().unwrap();
        assert!(leaf_sys.contains("conversation_observe"));
        assert!(leaf_sys.contains("conversation_ask"));
        assert!(leaf_sys.contains("conversation_send"));
        assert!(leaf_sys.contains("acceptsSend"));
        assert!(leaf_sys.contains("closedAt"));
        assert!(!leaf_sys.contains("conversation_spawn"));
        assert!(!leaf_sys.contains("conversation_cancel"));
        assert!(!leaf_sys.contains("conversation_terminate"));
        let send_tool_desc = leaf_req["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "conversation_send")
            .unwrap()["description"]
            .as_str()
            .unwrap();
        assert!(!send_tool_desc.contains("conversation_spawn"));
    }

    let leaf_msgs = sess.messages(Some("comm_only")).unwrap();
    let ls_m = leaf_msgs
        .iter()
        .find(|m| m["role"] == "tool" && m["callId"] == "ls1")
        .unwrap();
    let ls_val: Value = serde_json::from_str(ls_m["content"].as_str().unwrap()).unwrap();
    assert_eq!(ls_val["error"]["code"], json!("target-closed"));
    assert_eq!(ls_val["error"]["details"]["canAsk"], json!(true));
    assert!(ls_val["error"]["details"].get("hint").is_none());
    let ls_msg = ls_val["error"]["message"].as_str().unwrap();
    assert!(ls_msg.contains("conversation_ask"));
    assert!(
        !ls_msg.contains("conversation_spawn"),
        "leaf target-closed message must NEVER recommend unmounted conversation_spawn: {ls_msg}"
    );

    // === Case C: Profile WITHOUT `delegation` (`no_deleg_node`) even with host-created child ===
    let no_deleg_tools: Vec<String> = sess
        .list_tools(Some("no_deleg_node"), None)
        .unwrap()
        .into_iter()
        .map(|t| t.name)
        .collect();
    assert!(
        !no_deleg_tools.iter().any(|n| n.starts_with("conversation_")),
        "profile without delegation must mount ZERO conversation_* tools even with host-created child: {no_deleg_tools:?}"
    );

    // === Case B: Tier 2 (`!canSpawn && canManageChildren`) via monotonic sticky mounting ===
    // Disable spawning on `mid` by emptying `allowed_profiles` (same as `update_surface` tightening or reparenting to depth limit).
    let mut p_mid_no_spawn = ProfileOptions::new("mid", "Mid", "prov/fast");
    p_mid_no_spawn.delegation = Some(DelegationOptions {
        allowed_profiles: vec![],
        max_depth: 2,
        max_open_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut p_main_2 = ProfileOptions::new("main", "Main", "prov/fast");
    p_main_2.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["mid".into(), "comm_leaf".into(), "no_deleg".into()],
        max_depth: 3,
        max_open_children: 8,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut p_comm_leaf_2 = ProfileOptions::new("comm_leaf", "CommLeaf", "prov/fast");
    p_comm_leaf_2.delegation = Some(DelegationOptions {
        allowed_profiles: vec![],
        max_depth: 0,
        max_open_children: 0,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });
    let p_no_deleg_2 = ProfileOptions::new("no_deleg", "NoDeleg", "prov/fast");
    server
        .update_surface(solaris_agent::UpdateSurfacePatch::new().with_profiles(vec![
            define_profile(p_main_2).unwrap(),
            define_profile(p_mid_no_spawn).unwrap(),
            define_profile(p_comm_leaf_2).unwrap(),
            define_profile(p_no_deleg_2).unwrap(),
        ]))
        .await
        .unwrap();
    sess.rebind(None, None).await.unwrap();

    let mid_tools_before: Vec<String> = sess
        .list_tools(Some("mid_parent"), None)
        .unwrap()
        .into_iter()
        .map(|t| t.name)
        .collect();
    assert!(!mid_tools_before.contains(&"conversation_spawn".to_owned()));
    assert!(mid_tools_before.contains(&"conversation_cancel".to_owned()));
    assert!(mid_tools_before.contains(&"conversation_terminate".to_owned()));
    assert!(mid_tools_before.contains(&"conversation_observe".to_owned()));
    assert!(mid_tools_before.contains(&"conversation_ask".to_owned()));
    assert!(mid_tools_before.contains(&"conversation_send".to_owned()));

    // `mid_parent` successfully closes `child_of_mid` via `conversation_close`!
    // Also inspect ACTUAL outbound system prompt sent for `mid_parent` (Tier 2 Layer 4a)!
    let req_idx_before_mid = proto.requests.lock().unwrap().len();
    sess.submit("mid-close-child", Some("mid_parent"), None)
        .await
        .unwrap();
    wait_until_idle_or_closed(&sess, "mid_parent").await;
    {
        let reqs = proto.requests.lock().unwrap();
        let mid_sys = reqs[req_idx_before_mid]["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap();
        assert!(mid_sys.contains("conversation_cancel"));
        assert!(mid_sys.contains("conversation_terminate"));
        assert!(
            !mid_sys.contains("conversation_spawn"),
            "Tier 2 prompt must NEVER mention unmounted conversation_spawn: {mid_sys}"
        );
    }
    assert_eq!(
        sess.conversation("child_of_mid").unwrap().record().unwrap()["lifecycle"],
        json!("closed")
    );

    // Monotonic sticky KV-cache invariant: closing `child_of_mid` MUST NOT shrink `mid_parent`'s `tools[]`!
    let mid_tools_after: Vec<String> = sess
        .list_tools(Some("mid_parent"), None)
        .unwrap()
        .into_iter()
        .map(|t| t.name)
        .collect();
    assert_eq!(
        mid_tools_after, mid_tools_before,
        "closing child must keep tools[] identical (monotonic sticky KV cache preservation)"
    );

    server.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_conversations_ref_counted_barrier_blocks_concurrent_mutations_and_overlapping_closes() {
    let dir = tempfile::tempdir().unwrap();
    let mid_entered = Arc::new(tokio::sync::Notify::new());
    let cancel_observed = Arc::new(tokio::sync::Notify::new());
    let (rel_tx, rel_rx) = std::sync::mpsc::channel::<()>();
    let rel_rx = Arc::new(std::sync::Mutex::new(Some(rel_rx)));
    let me_c = Arc::clone(&mid_entered);
    let co_c = Arc::clone(&cancel_observed);
    let mr_c = Arc::clone(&rel_rx);

    struct HoldOnDrop {
        cancel_observed: Arc<tokio::sync::Notify>,
        rel_rx: Option<std::sync::mpsc::Receiver<()>>,
    }
    impl Drop for HoldOnDrop {
        fn drop(&mut self) {
            if let Some(rx) = self.rel_rx.take() {
                // Signal test deterministically: `mid_b` and `child_b` are guaranteed in
                // `closing_conversations` while `abort_for_cancel()` waits in `TurnScheduler::stop()`.
                self.cancel_observed.notify_one();
                let _ = rx.recv_timeout(Duration::from_millis(200));
            }
        }
    }

    let t_slow = define_tool(ToolOptions::new(
        "slow_barrier_tool",
        "Holds abort window open to test closing_conversations barrier deterministically",
        json!({"type": "object"}),
        Arc::new(move |_, _ctx| {
            let me = Arc::clone(&me_c);
            let co = Arc::clone(&co_c);
            let rx = mr_c.lock().unwrap().take();
            Box::pin(async move {
                let _hold = HoldOnDrop {
                    cancel_observed: co,
                    rel_rx: rx,
                };
                me.notify_one();
                std::future::pending::<solaris_agent::Result<Value>>().await
            })
        }),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["slow_barrier_tool".into()];
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["mid".into(), "leaf".into()],
        max_depth: 2,
        max_open_children: 6,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut p_mid = ProfileOptions::new("mid", "Mid", "prov/fast");
    p_mid.tools = vec!["slow_barrier_tool".into()];
    p_mid.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["leaf".into()],
        max_depth: 1,
        max_open_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let p_leaf = ProfileOptions::new("leaf", "Leaf", "prov/fast");

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
        if last == "hold" {
            return Ok(tool_reply(vec![json!({
                "id": "sb1",
                "name": "slow_barrier_tool",
                "arguments": "{}"
            })]));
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
    s_opts.registered_tools = vec![t_slow];
    s_opts.protocol = Some(proto);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let start_pt = sess.safe_points(None).unwrap()[0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    for (cid, parent, prof) in [
        ("mid_b", "main", "mid"),
        ("child_b", "mid_b", "leaf"),
        ("other_b", "main", "mid"),
    ] {
        let mut o = CreateConversationOptions::new(prof);
        o.parent_id = Some(parent.into());
        o.conversation_id = Some(cid.into());
        sess.conversations().create(o).await.unwrap();
    }

    // Start `mid_b` into `slow_barrier_tool` while `child_b` remains persisted as `idle`.
    sess.submit("hold", Some("mid_b"), None).await.unwrap();
    mid_entered.notified().await;

    // Launch `close("mid_b")` and wait deterministically until `slow_barrier_tool` observes cancel,
    // guaranteeing BOTH `mid_b` and `child_b` are registered in `closing_conversations` while
    // `child_b` is still `lifecycle == "idle"` in the journal.
    let sess_mid = Arc::clone(&sess);
    let close_mid_task = tokio::spawn(async move { sess_mid.conversations().terminate("mid_b").await });
    tokio::time::timeout(Duration::from_secs(2), cancel_observed.notified())
        .await
        .expect("close(mid_b) must cancel slow_barrier_tool and enter closing_conversations");

    // Verify `child_b` is NOT yet committed as `closed` — every rejection below proves the
    // in-flight `closing_conversations` barrier directly!
    assert_eq!(
        sess.conversation("child_b").unwrap().record().unwrap()["lifecycle"],
        json!("idle")
    );

    // 1. Session-wide `rewind` and `rebind` reject while any close is in-flight.
    let rewind_err = sess.rewind(&start_pt, None, None).await.unwrap_err();
    assert_eq!(rewind_err.status, 409);
    assert_eq!(rewind_err.code, "rewind-busy");

    let rebind_err = sess.rebind(None, None).await.unwrap_err();
    assert_eq!(rebind_err.status, 409);
    assert_eq!(rebind_err.code, "session-busy");

    // 2. Every mutation endpoint against BOTH `mid_b` AND still-idle `child_b` rejects with exact status/code.
    for target in ["mid_b", "child_b"] {
        let sub_err = sess.submit("raced", Some(target), None).await.unwrap_err();
        assert_eq!(sub_err.status, 409);
        assert_eq!(sub_err.code, "conversation-closed");

        let res_err = sess.resume(Some(target)).await.unwrap_err();
        assert_eq!(res_err.status, 409);
        assert_eq!(res_err.code, "conversation-closed");

        let cmp_err = sess.compact(Some(target), None).await.unwrap_err();
        assert_eq!(cmp_err.status, 409);
        assert_eq!(cmp_err.code, "conversation-closed");

        let fg_err = sess
            .conversations()
            .set_foreground(target)
            .await
            .unwrap_err();
        assert_eq!(fg_err.status, 409);
        assert_eq!(fg_err.code, "conversation-closed");

        let mut new_child = CreateConversationOptions::new("leaf");
        new_child.parent_id = Some(target.into());
        let create_err = sess.conversations().create(new_child).await.unwrap_err();
        assert_eq!(create_err.status, 409);
        assert_eq!(create_err.code, "conversation-closed");

        let rep_src_err = sess
            .conversations()
            .reparent(target, "other_b")
            .await
            .unwrap_err();
        assert_eq!(rep_src_err.status, 409);
        assert_eq!(rep_src_err.code, "conversation-closed");

        let rep_dst_err = sess
            .conversations()
            .reparent("other_b", target)
            .await
            .unwrap_err();
        assert_eq!(rep_dst_err.status, 409);
        assert_eq!(rep_dst_err.code, "conversation-closed");

        let mut ev_o = PostToInboxOptions::new("webhook", "raced");
        ev_o.conversation_id = Some(target.into());
        let ev_err = sess.post_to_inbox(ev_o).await.unwrap_err();
        assert_eq!(ev_err.status, 409);
        assert_eq!(ev_err.code, "target-closed");
        assert_eq!(ev_err.details, Some(json!({"conversationId": target})));
    }

    // 3. `when_idle` MUST wait (times out) while the closing barrier is held.
    let idle_err = sess
        .when_idle(Some(Duration::from_millis(30)))
        .await
        .unwrap_err();
    assert_eq!(idle_err.status, 408);
    assert_eq!(idle_err.code, "timeout");

    // 4. Overlapping `close("child_b")` completes immediately (ref-count 1 -> 2 -> 1) WITHOUT
    // clearing `close("mid_b")`'s ref-count for `child_b` or `mid_b`.
    let closed_child = sess.conversations().terminate("child_b").await.unwrap();
    assert_eq!(closed_child["lifecycle"], json!("closed"));
    // `close("mid_b")` is STILL holding the barrier!
    assert_eq!(
        sess.rewind(&start_pt, None, None).await.unwrap_err().code,
        "rewind-busy"
    );
    assert_eq!(
        sess.rebind(None, None).await.unwrap_err().code,
        "session-busy"
    );
    assert_eq!(
        sess.submit("still-held", Some("mid_b"), None)
            .await
            .unwrap_err()
            .code,
        "conversation-closed"
    );

    // 5. Release `mid_b` -> clean convergence and `when_idle` succeeds!
    let _ = rel_tx.send(());
    let closed_mid = close_mid_task.await.unwrap().unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert_eq!(closed_mid["lifecycle"], json!("closed"));
    assert_eq!(closed_child["lifecycle"], json!("closed"));

    // After overlapping closes settle, NEITHER node may resurrect and every post-close mutation rejects cleanly!
    for cid in ["mid_b", "child_b"] {
        assert_eq!(
            sess.conversation(cid).unwrap().record().unwrap()["lifecycle"],
            json!("closed")
        );
    }
    assert_eq!(
        sess.submit("after", Some("mid_b"), None).await.unwrap_err().code,
        "conversation-closed"
    );
    assert_eq!(
        sess.resume(Some("mid_b")).await.unwrap_err().code,
        "conversation-closed"
    );
    assert_eq!(
        sess.compact(Some("mid_b"), None).await.unwrap_err().code,
        "conversation-closed"
    );
    assert_eq!(
        sess.conversations()
            .set_foreground("mid_b")
            .await
            .unwrap_err()
            .code,
        "conversation-closed"
    );
    let mut child_new = CreateConversationOptions::new("leaf");
    child_new.parent_id = Some("mid_b".into());
    assert_eq!(
        sess.conversations().create(child_new).await.unwrap_err().code,
        "conversation-closed"
    );
    assert_eq!(
        sess.conversations()
            .reparent("mid_b", "other_b")
            .await
            .unwrap_err()
            .code,
        "invalid-reparent"
    );
    assert_eq!(
        sess.conversations()
            .reparent("other_b", "mid_b")
            .await
            .unwrap_err()
            .code,
        "invalid-reparent"
    );
    let mut ev_after = PostToInboxOptions::new("webhook", "too late");
    ev_after.conversation_id = Some("mid_b".into());
    let ev_err = sess.post_to_inbox(ev_after).await.unwrap_err();
    assert_eq!(ev_err.code, "target-closed");
    assert_eq!(ev_err.status, 409);
    assert_eq!(ev_err.details, Some(json!({"conversationId": "mid_b"})));
    // Rewind succeeds cleanly once closes finish!
    sess.rewind(&start_pt, None, None).await.unwrap();

    server.close().await;
}

#[tokio::test]
async fn close_enforces_ensure_compatible_preserves_sideband_attempts_and_is_future_cancel_safe() {
    let dir = tempfile::tempdir().unwrap();
    let turn_started = Arc::new(tokio::sync::Notify::new());
    let sideband_started = Arc::new(tokio::sync::Notify::new());
    let release_sideband = Arc::new(tokio::sync::Notify::new());
    let ts_c = Arc::clone(&turn_started);
    let ss_c = Arc::clone(&sideband_started);
    let rs_c = Arc::clone(&release_sideband);

    struct BlockingSidebandProto {
        turn_started: Arc<tokio::sync::Notify>,
        sideband_started: Arc<tokio::sync::Notify>,
        release_sideband: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl Protocol for BlockingSidebandProto {
        async fn stream(&self, req: Value) -> solaris_agent::Result<ModelStream> {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let last = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
            if last.contains("consultation") {
                self.sideband_started.notify_one();
                self.release_sideband.notified().await;
                let ev = json!({"type": "result", "text": "read-only-sideband-ok", "stop": "stop", "usage": {"input": 10, "output": 5}});
                return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
            }
            if last.contains("block-model") {
                self.turn_started.notify_one();
                // Hang until aborted by close!
                tokio::time::sleep(Duration::from_secs(30)).await;
                let ev = json!({"type": "result", "text": "never", "stop": "stop", "usage": {"input": 10, "output": 5}});
                return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
            }
            let ev = json!({"type": "result", "text": "ok", "stop": "stop", "usage": {"input": 10, "output": 5}});
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 1,
        max_open_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let p_worker = ProfileOptions::new("worker", "Worker", "prov/fast");

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap(), define_profile(p_worker).unwrap()],
        vec![default_provider()],
    );
    s_opts.protocol = Some(Arc::new(BlockingSidebandProto {
        turn_started: ts_c,
        sideband_started: ss_c,
        release_sideband: rs_c,
    }) as Arc<dyn Protocol>);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut w_opts = CreateConversationOptions::new("worker");
    w_opts.parent_id = Some("main".into());
    w_opts.conversation_id = Some("w_sb".into());
    sess.conversations().create(w_opts).await.unwrap();

    // Seed one completed turn on `w_sb` so closed context exists for sideband probe
    sess.submit("seed", Some("w_sb"), None).await.unwrap();
    wait_until_idle_or_closed(&sess, "w_sb").await;

    // 1. Start a blocking `purpose == "turn"` model attempt on `w_sb` AND a concurrent read-only
    //    `purpose == "sideband"` probe (`w_sb.probe(...)`)!
    sess.submit("block-model", Some("w_sb"), None).await.unwrap();
    turn_started.notified().await;

    let w_handle = sess.conversation("w_sb").unwrap();
    let probe_task = tokio::spawn(async move {
        w_handle
            .probe("consultation check", None, None, None)
            .await
    });
    sideband_started.notified().await;

    // Close `w_sb` while BOTH turn attempt and sideband probe are in flight!
    // Also exercise cancelling a close future cleanly via RAII drop on a second child below.
    let closed = sess.conversations().terminate("w_sb").await.unwrap();
    assert_eq!(closed["lifecycle"], json!("closed"));

    // Release the concurrent read-only sideband probe -> it MUST still complete cleanly AND
    // MUST NOT write orphan `stagedBackfills` onto the closed target!
    release_sideband.notify_one();
    let probe_res = probe_task.await.unwrap().unwrap().unwrap();
    assert_eq!(probe_res["text"], json!("read-only-sideband-ok"));
    let w_after = sess.conversation("w_sb").unwrap().record().unwrap();
    assert_eq!(w_after["lifecycle"], json!("closed"));
    assert_eq!(w_after["stagedEvents"], json!([]));

    // 2. Cancel a `close()` future mid-flight and confirm RAII barrier guard cleans up with zero deadlock!
    let mut w3_opts = CreateConversationOptions::new("worker");
    w3_opts.parent_id = Some("main".into());
    w3_opts.conversation_id = Some("w_cancel_fut".into());
    sess.conversations().create(w3_opts).await.unwrap();
    sess.submit("block-model", Some("w_cancel_fut"), None)
        .await
        .unwrap();
    turn_started.notified().await;
    let _ = tokio::time::timeout(
        Duration::from_nanos(1),
        sess.conversations().terminate("w_cancel_fut"),
    )
    .await;
    let closed3 = sess.conversations().terminate("w_cancel_fut").await.unwrap();
    assert_eq!(closed3["lifecycle"], json!("closed"));
    sess.when_idle(Some(Duration::from_secs(3))).await.unwrap();

    // 3. Test `ensure_compatible()` enforcement (P1-3) on cold-reopened drifted session:
    //    close session + server, reopen with structurally drifted `main` profile,
    //    then `conversations().terminate("w_drift")` MUST fail with `409 implementation-incompatible`!
    let mut w2_opts = CreateConversationOptions::new("worker");
    w2_opts.parent_id = Some("main".into());
    w2_opts.conversation_id = Some("w_drift".into());
    sess.conversations().create(w2_opts).await.unwrap();
    let sid = sess.session_id().to_owned();
    sess.close().await;
    server.close().await;

    let mut drifted_main = ProfileOptions::new("main", "Main", "prov/fast");
    drifted_main.completion = CompletionPolicy::Strict {
        output_schema: json!({"type": "object", "required": ["ok"], "properties": {"ok": {"type": "boolean"}}}),
        validate: None,
    };
    drifted_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 1,
        max_open_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let drifted_worker = ProfileOptions::new("worker", "Worker", "prov/fast");
    let mut s_opts2 = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(drifted_main).unwrap(),
            define_profile(drifted_worker).unwrap(),
        ],
        vec![default_provider()],
    );
    s_opts2.protocol = Some(MockProtocol::from_responses(vec![text_reply("ok")]));
    let server2 = create_agent_server(s_opts2).unwrap();
    let reopened = server2.open_session(&sid).await.unwrap();

    let drift_err = reopened.conversations().terminate("w_drift").await.unwrap_err();
    assert_eq!(drift_err.code, "implementation-incompatible");
    assert_eq!(drift_err.status, 409);

    // Rebind makes session compatible again, then close succeeds!
    reopened.rebind(None, None).await.unwrap();
    let closed2 = reopened.conversations().terminate("w_drift").await.unwrap();
    assert_eq!(closed2["lifecycle"], json!("closed"));

    reopened.close().await;
    server2.close().await;
}

#[tokio::test]
async fn closing_paused_child_with_pending_hitl_and_unpaired_call_settles_cleanly_for_sideband_ask() {
    let dir = tempfile::tempdir().unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 1,
        max_open_children: 4,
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

    sess.submit("do work", Some("w1"), None).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while sess.interactions().list_pending(Some("w1")).unwrap().is_empty() {
        assert!(tokio::time::Instant::now() < deadline, "w1 never emitted ask_user");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    let closed = sess.conversations().terminate("w1").await.unwrap();
    assert_eq!(closed["lifecycle"], json!("closed"));
    assert!(sess.interactions().list_pending(Some("w1")).unwrap().is_empty());
    assert!(
        sess.turns(Some("w1"))
            .unwrap()
            .iter()
            .all(|t| t["status"].as_str() != Some("running"))
    );

    sess.submit("ask-closed-worker", Some("main"), None)
        .await
        .unwrap();
    wait_until_idle_or_closed(&sess, "main").await;

    let sb_msgs = sideband_seen_messages.lock().unwrap().clone();
    assert!(!sb_msgs.is_empty());
    assert!(
        sb_msgs
            .iter()
            .any(|m| m["role"].as_str() == Some("tool") && m["callId"].as_str() == Some("ask_1"))
    );

    server.close().await;
}

#[tokio::test]
async fn closing_child_with_pending_tool_approval_aborts_approval_monitor_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let executed = Arc::new(AtomicBool::new(false));
    let exec_c = Arc::clone(&executed);
    let mut risky_opts = ToolOptions::new(
        "risky_op",
        "Requires approval",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            exec_c.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(json!({"ran": true})) })
        }),
    );
    risky_opts.approval_policy = Some(ApprovalPolicy::Always);
    let risky_tool = define_tool(risky_opts).unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["risky_op".into()];
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 1,
        max_open_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/fast");
    p_worker.tools = vec!["risky_op".into()];
    p_worker.human_interaction = Some(HumanInteractionOptions {
        approval_timeout_ms: Some(60_000),
        ..Default::default()
    });

    let called = Arc::new(AtomicBool::new(false));
    let called_c = Arc::clone(&called);
    let proto = MockProtocol::from_fn(move |_| {
        if !called_c.swap(true, Ordering::SeqCst) {
            return Ok(tool_reply(vec![json!({
                "id": "rk1",
                "name": "risky_op",
                "arguments": "{}"
            })]));
        }
        Ok(text_reply("after"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap(), define_profile(p_worker).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![risky_tool];
    s_opts.protocol = Some(proto);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut w_opts = CreateConversationOptions::new("worker");
    w_opts.parent_id = Some("main".into());
    w_opts.conversation_id = Some("w_app".into());
    sess.conversations().create(w_opts).await.unwrap();

    sess.submit("run risky", Some("w_app"), None).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let iid = loop {
        let pend = sess.interactions().list_pending(Some("w_app")).unwrap();
        if let Some(first) = pend.first() {
            break first["interactionId"].as_str().unwrap().to_owned();
        }
        assert!(tokio::time::Instant::now() < deadline, "never entered approval wait");
        tokio::time::sleep(Duration::from_millis(15)).await;
    };

    // Close `w_app` while approval monitor is suspended!
    let closed = sess.conversations().terminate("w_app").await.unwrap();
    assert_eq!(closed["lifecycle"], json!("closed"));
    assert!(sess.interactions().list_pending(Some("w_app")).unwrap().is_empty());
    // Attempting late resolve on the cancelled interaction MUST fail and NEVER execute `risky_op`!
    assert!(
        sess.interactions()
            .resolve(&iid, json!({"approved": true}))
            .await
            .is_err()
    );
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert!(
        !executed.load(Ordering::SeqCst),
        "closed conversation's tool approval monitor must be aborted and never execute the tool"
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
        max_open_children: 4,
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
            .any(|t| t["status"].as_str() == Some("running"))
    );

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

    let closed = sess.conversations().terminate("w_paused").await.unwrap();
    assert_eq!(closed["lifecycle"], json!("closed"));
    assert!(closed.get("pauseReason").is_none());
    assert!(closed.get("pauseNote").is_none());
    assert!(
        sess.turns(Some("w_paused"))
            .unwrap()
            .iter()
            .all(|t| t["status"].as_str() != Some("running"))
    );
    let w_msgs = sess.messages(Some("w_paused")).unwrap();
    assert!(
        !w_msgs
            .iter()
            .any(|m| m["content"].as_str() == Some("queued follow-up"))
    );
    // Resume on closed conversation MUST return `409 conversation-closed`!
    assert_eq!(
        sess.resume(Some("w_paused")).await.unwrap_err().code,
        "conversation-closed"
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
        max_open_children: 2,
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
        !raw_content.contains("SUPER_SECRET_TOKEN") && !raw_content.contains("internal stack trace")
    );
    let parsed: Value = serde_json::from_str(raw_content).unwrap();
    assert_eq!(parsed["error"]["code"], json!("model-error"));
    assert_eq!(
        parsed["error"]["details"]["upstream"]["type"],
        json!("invalid_request_error")
    );
    assert!(parsed["error"]["details"]["upstream"].get("rawMessage").is_none());

    let ask_ref = tool_m["callRef"].as_str().unwrap();
    let fact = sess
        .conversation("main")
        .unwrap()
        .tool_facts_by_refs(&[ask_ref], ToolFactsByRefsOptions::default())
        .unwrap();
    let persisted_err_str = fact.items[0]["error"].to_string();
    assert!(
        !persisted_err_str.contains("SUPER_SECRET_TOKEN")
            && !persisted_err_str.contains("internal stack trace")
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
        max_open_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_mid = ProfileOptions::new("mid", "Mid", "prov/fast");
    p_mid.tools = vec!["slow_work".into()];
    p_mid.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["leaf".into()],
        max_depth: 1,
        max_open_children: 2,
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
                    "name": "conversation_terminate",
                    "arguments": "{\"targetId\":\"main\"}"
                }),
                json!({
                    "id": "close_sibling",
                    "name": "conversation_terminate",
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
                    "name": "conversation_terminate",
                    "arguments": "{\"targetId\":\"mid_live\"}"
                }),
                json!({
                    "id": "cc_close_2",
                    "name": "conversation_terminate",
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
        assert_eq!(v["error"]["code"], json!("not-descendant"));
    }

    sess.submit("run-slow", Some("mid_live"), None)
        .await
        .unwrap();
    sess.submit("run-slow", Some("grand_live"), None)
        .await
        .unwrap();
    mid_started.notified().await;
    grand_started.notified().await;

    sess.submit("concurrent-cancel-and-close", Some("main"), None)
        .await
        .unwrap();
    wait_until_idle_or_closed(&sess, "main").await;
    tokio::time::sleep(Duration::from_millis(120)).await;

    for cid in ["mid_live", "grand_live"] {
        let rec = sess.conversation(cid).unwrap().record().unwrap();
        assert_eq!(rec["lifecycle"], json!("closed"));
        assert!(
            sess.turns(Some(cid))
                .unwrap()
                .iter()
                .all(|t| t["status"].as_str() != Some("running"))
        );
    }

    server.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_conversations_barrier_rejects_interaction_resolve_deterministically() {
    let dir = tempfile::tempdir().unwrap();
    let mid_entered = Arc::new(tokio::sync::Notify::new());
    let cancel_observed = Arc::new(tokio::sync::Notify::new());
    let (rel_tx, rel_rx) = std::sync::mpsc::channel::<()>();
    let rel_rx = Arc::new(std::sync::Mutex::new(Some(rel_rx)));
    let me_c = Arc::clone(&mid_entered);
    let co_c = Arc::clone(&cancel_observed);
    let mr_c = Arc::clone(&rel_rx);

    struct HoldOnDrop {
        cancel_observed: Arc<tokio::sync::Notify>,
        rel_rx: Option<std::sync::mpsc::Receiver<()>>,
    }
    impl Drop for HoldOnDrop {
        fn drop(&mut self) {
            if let Some(rx) = self.rel_rx.take() {
                self.cancel_observed.notify_one();
                let _ = rx.recv_timeout(Duration::from_millis(200));
            }
        }
    }

    let t_slow = define_tool(ToolOptions::new(
        "slow_hitl_barrier",
        "Holds abort_for_cancel open while child_hitl is behind closing_conversations",
        json!({"type": "object"}),
        Arc::new(move |_, _ctx| {
            let me = Arc::clone(&me_c);
            let co = Arc::clone(&co_c);
            let rx = mr_c.lock().unwrap().take();
            Box::pin(async move {
                let _hold = HoldOnDrop {
                    cancel_observed: co,
                    rel_rx: rx,
                };
                me.notify_one();
                std::future::pending::<solaris_agent::Result<Value>>().await
            })
        }),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["slow_hitl_barrier".into()];
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["mid".into(), "hitl_leaf".into()],
        max_depth: 2,
        max_open_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut p_mid = ProfileOptions::new("mid", "Mid", "prov/fast");
    p_mid.tools = vec!["slow_hitl_barrier".into()];
    p_mid.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["hitl_leaf".into()],
        max_depth: 1,
        max_open_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut p_hitl = ProfileOptions::new("hitl_leaf", "HITL Leaf", "prov/fast");
    p_hitl.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(30_000),
        on_ask_timeout: Some("return_timeout_notice".into()),
        approval_timeout_ms: Some(30_000),
        approval_policy: None,
    });

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
        if last == "hold-mid" {
            return Ok(tool_reply(vec![json!({
                "id": "sh1",
                "name": "slow_hitl_barrier",
                "arguments": "{}"
            })]));
        }
        if last == "ask-child" {
            return Ok(tool_reply(vec![json!({
                "id": "ask1",
                "name": "ask_user",
                "arguments": r#"{"question":"Proceed?"}"#
            })]));
        }
        Ok(text_reply("ok"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main).unwrap(),
            define_profile(p_mid).unwrap(),
            define_profile(p_hitl).unwrap(),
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

    for (cid, parent, prof) in [
        ("mid_hitl", "main", "mid"),
        ("child_hitl", "mid_hitl", "hitl_leaf"),
    ] {
        let mut o = CreateConversationOptions::new(prof);
        o.parent_id = Some(parent.into());
        o.conversation_id = Some(cid.into());
        sess.conversations().create(o).await.unwrap();
    }

    // 1. Park `child_hitl` on a pending `ask_user` interaction.
    sess.submit("ask-child", Some("child_hitl"), None)
        .await
        .unwrap();
    let iid = {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let list = sess.interactions().list_pending(Some("child_hitl")).unwrap();
            if let Some(rec) = list.first() {
                break rec["interactionId"].as_str().unwrap().to_owned();
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for child_hitl pending ask_user"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };

    // 2. Enter `slow_hitl_barrier` on `mid_hitl`, then launch `close("mid_hitl")`.
    sess.submit("hold-mid", Some("mid_hitl"), None)
        .await
        .unwrap();
    mid_entered.notified().await;

    let sess_close = Arc::clone(&sess);
    let close_task =
        tokio::spawn(async move { sess_close.conversations().terminate("mid_hitl").await });
    tokio::time::timeout(Duration::from_secs(2), cancel_observed.notified())
        .await
        .expect("close(mid_hitl) must enter closing_conversations for mid_hitl + child_hitl");

    // 3. While `mid_hitl` is still quiescing in Phase 2, `child_hitl`'s interaction is still
    // persisted as `pending`, yet `interactions().resolve()` MUST reject with 409 `conversation-closed`!
    let resolve_err = sess
        .interactions()
        .resolve(&iid, json!({"answer": "late-resolve"}))
        .await
        .unwrap_err();
    assert_eq!(resolve_err.status, 409);
    assert_eq!(resolve_err.code, "conversation-closed");
    assert_eq!(
        resolve_err.details,
        Some(json!({"conversationId": "child_hitl", "interactionId": iid}))
    );

    // Release close and confirm the interaction settles cleanly as `cancelled` (never `resolved`).
    let _ = rel_tx.send(());
    let closed_mid = close_task.await.unwrap().unwrap();
    assert_eq!(closed_mid["lifecycle"], json!("closed"));
    assert_eq!(
        sess.conversation("child_hitl").unwrap().record().unwrap()["lifecycle"],
        json!("closed")
    );
    let settled = sess.interactions().get(&iid).unwrap().unwrap();
    assert_eq!(settled["status"], json!("cancelled"));

    server.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_caller_cannot_commit_conversation_send_or_wake_non_subtree_peer() {
    let dir = tempfile::tempdir().unwrap();
    let mid_entered = Arc::new(tokio::sync::Notify::new());
    let mid_cancel_observed = Arc::new(tokio::sync::Notify::new());
    let (rel_tx, rel_rx) = std::sync::mpsc::channel::<()>();
    let rel_rx = Arc::new(std::sync::Mutex::new(Some(rel_rx)));
    let sender_stream_entered = Arc::new(tokio::sync::Notify::new());
    let release_sender_stream = Arc::new(tokio::sync::Notify::new());

    let me_c = Arc::clone(&mid_entered);
    let mco_c = Arc::clone(&mid_cancel_observed);
    let mr_c = Arc::clone(&rel_rx);

    struct HoldOnDrop {
        cancel_observed: Arc<tokio::sync::Notify>,
        rel_rx: Option<std::sync::mpsc::Receiver<()>>,
    }
    impl Drop for HoldOnDrop {
        fn drop(&mut self) {
            if let Some(rx) = self.rel_rx.take() {
                self.cancel_observed.notify_one();
                let _ = rx.recv_timeout(Duration::from_millis(200));
            }
        }
    }

    let t_slow = define_tool(ToolOptions::new(
        "slow_parent_hold",
        "Holds mid_parent abort window open while child_sender is behind closing_conversations",
        json!({"type": "object"}),
        Arc::new(move |_, _ctx| {
            let me = Arc::clone(&me_c);
            let mco = Arc::clone(&mco_c);
            let rx = mr_c.lock().unwrap().take();
            Box::pin(async move {
                let _hold = HoldOnDrop {
                    cancel_observed: mco,
                    rel_rx: rx,
                };
                me.notify_one();
                std::future::pending::<solaris_agent::Result<Value>>().await
            })
        }),
    ))
    .unwrap();

    struct GatedSendProto {
        sender_stream_entered: Arc<tokio::sync::Notify>,
        release_sender_stream: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl Protocol for GatedSendProto {
        async fn stream(&self, req: Value) -> solaris_agent::Result<ModelStream> {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let last = msgs
                .last()
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            if last == "hold-parent" {
                let mut ev = tool_reply(vec![json!({
                    "id": "sp1",
                    "name": "slow_parent_hold",
                    "arguments": "{}"
                })]);
                ev["type"] = json!("result");
                ev["usage"] = json!({"input": 8, "output": 4});
                return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
            }
            if last == "try-send-peer" {
                self.sender_stream_entered.notify_one();
                self.release_sender_stream.notified().await;
                let mut ev = tool_reply(vec![json!({
                    "id": "send1",
                    "name": "conversation_send",
                    "arguments": r#"{"targetId":"peer_target","content":"MUST NOT LEAK","autoWake":true}"#
                })]);
                ev["type"] = json!("result");
                ev["usage"] = json!({"input": 8, "output": 4});
                return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
            }
            let ev = json!({
                "type": "result",
                "text": "peer-woken",
                "stop": "stop",
                "usage": {"input": 5, "output": 2},
            });
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["slow_parent_hold".into()];
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["mid".into(), "comm_leaf".into()],
        max_depth: 2,
        max_open_children: 6,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut p_mid = ProfileOptions::new("mid", "Mid", "prov/fast");
    p_mid.tools = vec!["slow_parent_hold".into()];
    p_mid.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["comm_leaf".into()],
        max_depth: 1,
        max_open_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut p_comm = ProfileOptions::new("comm_leaf", "Comm Leaf", "prov/fast");
    p_comm.delegation = Some(DelegationOptions {
        allowed_profiles: vec![],
        max_depth: 0,
        max_open_children: 0,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main).unwrap(),
            define_profile(p_mid).unwrap(),
            define_profile(p_comm).unwrap(),
        ],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![t_slow];
    s_opts.protocol = Some(Arc::new(GatedSendProto {
        sender_stream_entered: Arc::clone(&sender_stream_entered),
        release_sender_stream: Arc::clone(&release_sender_stream),
    }) as Arc<dyn Protocol>);
    let server = create_agent_server(s_opts).unwrap();
    let sess = server
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    for (cid, parent, prof) in [
        ("mid_hold", "main", "mid"),
        ("child_sender", "mid_hold", "comm_leaf"),
        ("peer_target", "main", "comm_leaf"),
    ] {
        let mut o = CreateConversationOptions::new(prof);
        o.parent_id = Some(parent.into());
        o.conversation_id = Some(cid.into());
        sess.conversations().create(o).await.unwrap();
    }

    // 1. Start `mid_hold` (holds abort) and `child_sender` (parked in model stream ready to call `conversation_send`).
    sess.submit("hold-parent", Some("mid_hold"), None)
        .await
        .unwrap();
    mid_entered.notified().await;
    sess.submit("try-send-peer", Some("child_sender"), None)
        .await
        .unwrap();
    sender_stream_entered.notified().await;

    // 2. Start `close("mid_hold")` -> registers BOTH `mid_hold` and `child_sender` in
    // `closing_conversations`, then parks on `mid_hold`'s `abort_for_cancel()` BEFORE
    // `child_sender`'s `cancel_tx` is even fired.
    let sess_close = Arc::clone(&sess);
    let close_task =
        tokio::spawn(async move { sess_close.conversations().terminate("mid_hold").await });
    tokio::time::timeout(Duration::from_secs(2), mid_cancel_observed.notified())
        .await
        .expect("close(mid_hold) must enter closing_conversations");

    // 3. Release `child_sender`'s stream returning `conversation_send("peer_target", autoWake=true)`
    // while `child_sender` is behind `closing_conversations`!
    release_sender_stream.notify_one();
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Release `mid_hold` and wait for full convergence.
    let _ = rel_tx.send(());
    close_task.await.unwrap().unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // `peer_target` MUST remain completely untouched: zero turns, zero messages, lifecycle idle!
    assert_eq!(
        sess.conversation("peer_target").unwrap().record().unwrap()["lifecycle"],
        json!("idle")
    );
    assert!(
        sess.turns(Some("peer_target")).unwrap().is_empty(),
        "closing caller must NEVER wake a non-subtree peer via conversation_send"
    );
    assert!(
        sess.messages(Some("peer_target")).unwrap().is_empty(),
        "closing caller must NEVER write inbox messages to a non-subtree peer"
    );

    server.close().await;
}
