//! `v0.20.0` Pre-1.0 Public API Freeze, Cross-Language Boundary Closure & Structural Refactor tests.
//!
//! Covers:
//! - Golden Freeze Tests G1, G2, G3
//! - Pillar 1: `terminate()` vs `close()`, `post_to_inbox()` & `PostToInboxOptions`,
//!   `Session::resume(Option<&str>)` foreground default + atomic single-lock `Session::resume_all()`,
//!   `max_open_children` & `409 max-open-children` (including `reparent` `details.limit`),
//!   `ConversationHandle` unified 5 verbs (`submit`/`steer`/`steer_message`/`interrupt`/`directive`/`cancel`)
//!   + `EffortOverride::Unspecified` / `MaxOutputTokensOverride::Unspecified`
//! - Pillar 2: Host `configure()` receipt (`applied`/`model`/`effort?`/`maxOutputTokens?` omit-on-none),
//!   strict persisted FIFO on `idle` across `Joint Preflight` / `configure()` / `drain`,
//!   per-`cid` in-flight `sideband`/`probe` (with RAII `Drop` cancel safety) + `compactor` in `when_idle()`,
//!   `REASONING_EFFORTS`, `AgentServer::profiles()` (sorted ascending) & `is_closed()`, compile-time `Send`
//! - Pillar 3: Protocol-aware `estimate_input_tokens` (`openai-responses` `reasoningSummary` growth),
//!   O(turn delegations) `CompletionGate` index across append / `rewind` / reopen.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use tokio::sync::Notify;

use solaris_agent::{
    AgentServerOptions, BindingFallbackPolicy, ConversationConfigurePatch, ConversationHandle,
    CreateConversationOptions, CreateSessionOptions, DelegationOptions, DirectiveOptions,
    EffortOverride, MaxOutputTokensOverride, ModelStream, PostToInboxOptions, ProfileOptions,
    Protocol, REASONING_EFFORTS, RetentionPolicy, Session, ToolOptions,
    create_agent_server, define_profile, define_tool, is_reserved_tool_name,
};

fn assert_send<F: std::future::Future + Send>(_: &F) {}

// ==================== Golden Freeze Test G1 ====================

#[tokio::test]
async fn g1_single_effort_without_default_omits_outbound_effort_and_reports_fallback() {
    let dir = tempfile::tempdir().unwrap();
    let captured_payloads: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured_payloads);

    struct CaptureProto(Arc<Mutex<Vec<Value>>>);
    #[async_trait]
    impl Protocol for CaptureProto {
        async fn stream(&self, req: Value) -> solaris_agent::Result<ModelStream> {
            self.0.lock().unwrap().push(req["payload"].clone());
            let ev = json!({
                "type": "result",
                "text": "g1-ok",
                "stop": "stop",
                "usage": {"input": 10, "output": 4}
            });
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {
                "id": "single-tier",
                "contextTokens": 32_000,
                "maxOutputTokens": 4_096,
                "reasoningEfforts": ["medium"]
            }
        ],
    });
    let prof = ProfileOptions::new("main", "G1 single-effort test", "prov/single-tier");
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof.clone()).unwrap()],
        vec![provider.clone()],
    );
    opts.protocol = Some(Arc::new(CaptureProto(Arc::clone(&cap_clone))) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();

    let md = srv.model_defaults();
    let main_md = md.profiles.get("main").unwrap();
    assert_eq!(main_md.default_effort, None);
    assert_eq!(main_md.fallback_effort.as_deref(), Some("medium"));

    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let sid = sess.session_id().to_owned();
    let rec = sess.conversation("main").unwrap().record().unwrap();
    assert!(
        rec["activeBinding"].get("effort").is_none(),
        "fresh birth without defaultEffort MUST omit activeBinding.effort"
    );

    sess.submit("hello g1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    {
        let payloads = captured_payloads.lock().unwrap();
        assert_eq!(payloads.len(), 1);
        assert!(
            payloads[0].get("reasoningEffort").is_none(),
            "outbound wire payload MUST omit reasoningEffort for single-tier model without defaultEffort: {}",
            payloads[0]
        );
        assert!(
            payloads[0].get("effort").is_none(),
            "outbound wire payload MUST omit effort for single-tier model without defaultEffort: {}",
            payloads[0]
        );
    }

    sess.close().await;
    srv.close().await;

    // Cold reopen + Turn 2: persisted activeBinding.effort and outbound reasoningEffort MUST remain omitted!
    let mut opts2 = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![provider],
    );
    opts2.protocol = Some(Arc::new(CaptureProto(cap_clone)) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(opts2).unwrap();
    let sess2 = srv2.open_session(&sid).await.unwrap();
    let rec2 = sess2.conversation("main").unwrap().record().unwrap();
    assert!(
        rec2["activeBinding"].get("effort").is_none(),
        "cold reopen MUST NOT auto-inject activeBinding.effort"
    );
    sess2.submit("hello g1 turn 2", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    {
        let payloads = captured_payloads.lock().unwrap();
        assert_eq!(payloads.len(), 2);
        assert!(
            payloads[1].get("reasoningEffort").is_none(),
            "Turn 2 after cold reopen MUST omit reasoningEffort: {}",
            payloads[1]
        );
        assert!(
            payloads[1].get("effort").is_none(),
            "Turn 2 after cold reopen MUST omit effort: {}",
            payloads[1]
        );
    }

    sess2.close().await;
    srv2.close().await;
}

// ==================== Golden Freeze Test G2 ====================

#[tokio::test]
async fn g2_resume_foreground_default_and_atomic_resume_all_with_quota_and_fallback_preflight() {
    let dir = tempfile::tempdir().unwrap();
    let e1_entered = Arc::new(Notify::new());
    let e1_release = Arc::new(Notify::new());
    let ent1 = Arc::clone(&e1_entered);
    let rel1 = Arc::clone(&e1_release);

    let pause_tool = define_tool(ToolOptions::new(
        "pause_gate",
        "Waits until released",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let e = Arc::clone(&ent1);
            let r = Arc::clone(&rel1);
            Box::pin(async move {
                e.notify_waiters();
                r.notified().await;
                Ok(json!({"done": true}))
            })
        }),
    ))
    .unwrap();
    let fast_tool = define_tool(ToolOptions::new(
        "fast_step",
        "Returns immediately",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"step": 1})) })),
    ))
    .unwrap();

    struct G2Proto {
        e1_calls: AtomicUsize,
        e2_calls: AtomicUsize,
    }
    #[async_trait]
    impl Protocol for G2Proto {
        async fn stream(&self, req: Value) -> solaris_agent::Result<ModelStream> {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let first_user = msgs
                .iter()
                .find(|m| m["role"] == "user")
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            let ev = if first_user == "RUN_E1" {
                let n = self.e1_calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "c1", "name": "pause_gate", "arguments": "{}"}],
                        "usage": {"input": 50, "output": 20}
                    })
                } else {
                    json!({
                        "type": "result",
                        "text": "e1-resumed-done",
                        "stop": "stop",
                        "usage": {"input": 20, "output": 10}
                    })
                }
            } else if first_user == "RUN_E2" {
                let n = self.e2_calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // Exceeds e2 profile quota (1000) so step 2 pauses with `quota_paused`!
                    json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "c2", "name": "fast_step", "arguments": "{}"}],
                        "usage": {"input": 900, "output": 300},
                        "finalFields": ["input", "output"]
                    })
                } else {
                    json!({
                        "type": "result",
                        "text": "e2-resumed-done",
                        "stop": "stop",
                        "usage": {"input": 30, "output": 10}
                    })
                }
            } else {
                json!({
                    "type": "result",
                    "text": "ok",
                    "stop": "stop",
                    "usage": {"input": 10, "output": 5}
                })
            };
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096},
            {"id": "alt", "contextTokens": 32_000, "maxOutputTokens": 4_096}
        ],
    });
    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["pause_gate".into(), "fast_step".into()];
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker_host".into(), "worker_quota".into()],
        max_depth: 2,
        max_open_children: 4,
        ..Default::default()
    });
    let mut p_host = ProfileOptions::new("worker_host", "Worker Host Pause", "prov/fast");
    p_host.tools = vec!["pause_gate".into()];
    p_host.models.allowed = Some(vec!["prov/fast".into(), "prov/alt".into()]);

    let mut p_quota = ProfileOptions::new("worker_quota", "Worker Quota Pause", "prov/fast");
    p_quota.tools = vec!["fast_step".into()];
    p_quota.limits.max_session_tokens = Some(1_000);

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main.clone()).unwrap(),
            define_profile(p_host.clone()).unwrap(),
            define_profile(p_quota.clone()).unwrap(),
        ],
        vec![provider.clone()],
    );
    s_opts.registered_tools = vec![pause_tool, fast_tool];
    s_opts.protocol = Some(Arc::new(G2Proto {
        e1_calls: AtomicUsize::new(0),
        e2_calls: AtomicUsize::new(0),
    }) as Arc<dyn Protocol>);
    s_opts.binding_fallback = BindingFallbackPolicy::Strict;
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Create background specialists `e1` and `e2` while foreground `main` remains `idle`.
    let mut o1 = CreateConversationOptions::new("worker_host");
    o1.parent_id = Some("main".into());
    o1.conversation_id = Some("e1".into());
    let e1 = sess.conversations().create(o1).await.unwrap();

    let mut o2 = CreateConversationOptions::new("worker_quota");
    o2.parent_id = Some("main".into());
    o2.conversation_id = Some("e2".into());
    let e2 = sess.conversations().create(o2).await.unwrap();

    // Pause `e1` via empty interrupt (`user_interrupt`)
    e1.submit("RUN_E1", None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), e1_entered.notified())
        .await
        .unwrap();
    e1.interrupt(vec![], DirectiveOptions::new()).await.unwrap();
    e1_release.notify_one();
    e1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(e1.record().unwrap()["lifecycle"], json!("paused"));

    // Pause `e2` via `quota_paused`
    e2.submit("RUN_E2", None).await.unwrap();
    e2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(e2.record().unwrap()["lifecycle"], json!("paused"));
    assert_eq!(e2.record().unwrap()["pauseReason"], json!("quota_paused"));
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["lifecycle"],
        json!("idle")
    );

    // 1. `session.resume(None)` targets foreground (`main`) ONLY -> `409 not-paused`!
    let fg_err = sess.resume(None).await.unwrap_err();
    assert_eq!(fg_err.status, 409);
    assert_eq!(fg_err.code, "not-paused");
    assert_eq!(
        fg_err.details,
        Some(json!({"conversationId": "main", "lifecycle": "idle"}))
    );

    // 2. `session.resume_all()` atomically rejects WHOLE batch due to `e2`'s quota, leaving `e1` paused!
    let batch_err = sess.resume_all().await.unwrap_err();
    assert_eq!(batch_err.status, 429);
    assert_eq!(batch_err.code, "session-token-quota-reached");
    assert_eq!(
        e1.record().unwrap()["lifecycle"],
        json!("paused"),
        "atomic resume_all preflight failure MUST leave e1 paused (zero half-resumed state)"
    );
    assert_eq!(e2.record().unwrap()["lifecycle"], json!("paused"));

    // 3. Raise session token quota -> `resume(Some("e1"))` resumes ONLY `e1`!
    sess.update_limits(json!({"maxSessionTokens": 100_000}))
        .await
        .unwrap();
    let r1 = sess.resume(Some("e1")).await.unwrap();
    assert_eq!(r1["conversationId"], json!("e1"));
    assert_eq!(r1["status"], json!("resumed"));
    assert!(r1["turnId"].as_str().is_some());
    e1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(e1.record().unwrap()["lifecycle"], json!("idle"));
    assert_eq!(e1.response().unwrap().unwrap()["output"], json!("e1-resumed-done"));
    assert_eq!(e2.record().unwrap()["lifecycle"], json!("paused"));

    // 4. `resume_all()` now resumes `e2` (in ASCII order) and second call returns `[]`!
    let r_all = sess.resume_all().await.unwrap();
    assert_eq!(r_all.len(), 1);
    assert_eq!(r_all[0]["conversationId"], json!("e2"));
    assert_eq!(r_all[0]["status"], json!("resumed"));
    assert!(r_all[0]["turnId"].as_str().is_some());
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(e2.response().unwrap().unwrap()["output"], json!("e2-resumed-done"));

    let r_empty = sess.resume_all().await.unwrap();
    assert!(r_empty.is_empty(), "second resume_all with 0 targets must return []");

    // 5. Even when 0 targets exist, `compatible == false` MUST fail `resume_all()` with `409 implementation-incompatible`!
    // Close the session/server and cold-open against a structurally drifted surface (`delegation.max_depth` changed).
    let sid = sess.session_id().to_owned();
    sess.close().await;
    srv.close().await;

    let mut p_main_drifted = p_main.clone();
    p_main_drifted.delegation.as_mut().unwrap().max_depth = 5;
    let mut s_opts2 = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main_drifted).unwrap(),
            define_profile(p_host).unwrap(),
            define_profile(p_quota).unwrap(),
        ],
        vec![provider],
    );
    s_opts2.registered_tools = vec![
        define_tool(ToolOptions::new(
            "pause_gate",
            "Holds until released",
            json!({"type": "object", "properties": {}}),
            Arc::new(|_, _| Box::pin(async move { Ok(json!({"ok": true})) })),
        ))
        .unwrap(),
        define_tool(ToolOptions::new(
            "fast_step",
            "Returns immediately",
            json!({"type": "object", "properties": {}}),
            Arc::new(|_, _| Box::pin(async move { Ok(json!({"ok": true})) })),
        ))
        .unwrap(),
    ];
    s_opts2.binding_fallback = BindingFallbackPolicy::Strict;
    let srv2 = create_agent_server(s_opts2).unwrap();
    let sess2 = srv2.open_session(&sid).await.unwrap();
    assert_eq!(sess2.implementation_info().unwrap()["compatible"], json!(false));
    let drift_err = sess2.resume_all().await.unwrap_err();
    assert_eq!(drift_err.status, 409);
    assert_eq!(drift_err.code, "implementation-incompatible");

    sess2.close().await;
    srv2.close().await;
}

// ==================== Golden Freeze Test G3 ====================

#[tokio::test]
async fn g3_cancel_preserves_persistent_child_while_terminate_frees_max_open_children_and_reparent_details()
{
    let dir = tempfile::tempdir().unwrap();
    struct OkProto;
    #[async_trait]
    impl Protocol for OkProto {
        async fn stream(&self, req: Value) -> solaris_agent::Result<ModelStream> {
            let last = req["payload"]["messages"]
                .as_array()
                .and_then(|a| a.last())
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            let ev = json!({
                "type": "result",
                "text": format!("reply:{last}"),
                "stop": "stop",
                "usage": {"input": 10, "output": 5}
            });
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}],
    });
    let mut p_main = ProfileOptions::new("main", "Root", "prov/fast");
    p_main.delegation = Some(
        DelegationOptions {
            allowed_profiles: vec!["parent".into(), "worker".into()],
            max_depth: 3,
            ..Default::default()
        }
        .with_max_open_children(2),
    );
    let mut p_parent = ProfileOptions::new("parent", "Parent", "prov/fast");
    p_parent.delegation = Some(
        DelegationOptions {
            allowed_profiles: vec!["worker".into()],
            max_depth: 2,
            ..Default::default()
        }
        .with_max_open_children(1),
    );
    let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/fast");
    p_worker.retention = RetentionPolicy::Persistent;

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main).unwrap(),
            define_profile(p_parent).unwrap(),
            define_profile(p_worker).unwrap(),
        ],
        vec![provider],
    );
    s_opts.protocol = Some(Arc::new(OkProto) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Verify reserved tool names: both `conversation_terminate` AND historical `conversation_close` are reserved!
    assert!(is_reserved_tool_name("conversation_terminate"));
    assert!(is_reserved_tool_name("conversation_close"));

    // Verify built-in tool list mounts `conversation_terminate` right after `conversation_cancel` (NOT `conversation_close`)!
    let main_tools = sess.list_tools(Some("main"), None).unwrap();
    let tool_names: Vec<&str> = main_tools.iter().map(|t| t.name.as_str()).collect();
    assert!(!tool_names.contains(&"conversation_close"));
    let cancel_idx = tool_names
        .iter()
        .position(|&n| n == "conversation_cancel")
        .unwrap();
    assert_eq!(tool_names.get(cancel_idx + 1), Some(&"conversation_terminate"));

    // Create two parents `par_a` and `par_b` (each with `max_open_children = 1`)
    let mut oa = CreateConversationOptions::new("parent");
    oa.parent_id = Some("main".into());
    oa.conversation_id = Some("par_a".into());
    sess.conversations().create(oa).await.unwrap();

    let mut ob = CreateConversationOptions::new("parent");
    ob.parent_id = Some("main".into());
    ob.conversation_id = Some("par_b".into());
    sess.conversations().create(ob).await.unwrap();

    // Create persistent child `c1` under `par_a` and `b1` under `par_b`
    let mut oc1 = CreateConversationOptions::new("worker");
    oc1.parent_id = Some("par_a".into());
    oc1.conversation_id = Some("c1".into());
    let c1 = sess.conversations().create(oc1).await.unwrap();

    let mut ob1 = CreateConversationOptions::new("worker");
    ob1.parent_id = Some("par_b".into());
    ob1.conversation_id = Some("b1".into());
    sess.conversations().create(ob1).await.unwrap();

    // Creating second child under `par_a` -> `409 max-open-children { parentId, limit }`
    let mut oc2 = CreateConversationOptions::new("worker");
    oc2.parent_id = Some("par_a".into());
    oc2.conversation_id = Some("c2".into());
    let create_err = sess.conversations().create(oc2.clone()).await.unwrap_err();
    assert_eq!(create_err.status, 409);
    assert_eq!(create_err.code, "max-open-children");
    assert_eq!(
        create_err.details,
        Some(json!({"parentId": "par_a", "limit": 1}))
    );

    // Reparenting `c1` under `par_b` (already at limit 1) -> `409 max-open-children` WITH `limit: 1`!
    let rep_err = sess
        .conversations()
        .reparent("c1", "par_b")
        .await
        .unwrap_err();
    assert_eq!(rep_err.status, 409);
    assert_eq!(rep_err.code, "max-open-children");
    assert_eq!(
        rep_err.details,
        Some(json!({"parentId": "par_b", "limit": 1}))
    );

    // Root cannot be terminated (`409 cannot-close-root`)
    let root_err = sess.conversation("main").unwrap().terminate().await.unwrap_err();
    assert_eq!(root_err.status, 409);
    assert_eq!(root_err.code, "cannot-close-root");

    // `c1.cancel()` stops work but keeps persistent `c1` open; subsequent `submit()` succeeds!
    c1.cancel(true, None).await.unwrap();
    assert_eq!(c1.record().unwrap()["lifecycle"], json!("idle"));
    c1.submit("continue after cancel", None).await.unwrap();
    c1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        c1.response().unwrap().unwrap()["output"],
        json!("reply:continue after cancel")
    );

    // `c1.terminate()` permanently closes `c1`, frees `max_open_children` slot, and rejects future `submit()`!
    let term_rec = c1.terminate().await.unwrap();
    assert_eq!(term_rec["lifecycle"], json!("closed"));
    assert!(term_rec["closedAt"].as_str().is_some());
    let after_err = c1.submit("after terminate", None).await.unwrap_err();
    assert_eq!(after_err.status, 409);
    assert_eq!(after_err.code, "conversation-closed");

    // Slot is now free -> `c2` creates cleanly!
    let c2 = sess.conversations().create(oc2).await.unwrap();
    assert_eq!(c2.id(), "c2");

    sess.close().await;
    srv.close().await;
}

// ==================== Pillar 1: 5 Verbs + post_to_inbox + Unspecified ====================

#[tokio::test]
async fn p1_conversation_handle_5_verbs_post_to_inbox_and_unspecified() {
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let ent = Arc::clone(&entered);
    let rel = Arc::clone(&release);

    let hold_tool = define_tool(ToolOptions::new(
        "hold",
        "Holds turn open",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let e = Arc::clone(&ent);
            let r = Arc::clone(&rel);
            Box::pin(async move {
                e.notify_waiters();
                r.notified().await;
                Ok(json!({"ok": true}))
            })
        }),
    ))
    .unwrap();

    struct VerbProto(AtomicUsize);
    #[async_trait]
    impl Protocol for VerbProto {
        async fn stream(&self, req: Value) -> solaris_agent::Result<ModelStream> {
            let n = self.0.fetch_add(1, Ordering::SeqCst);
            let ev = if n == 0 {
                json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "h1", "name": "hold", "arguments": "{}"}],
                    "usage": {"input": 10, "output": 5}
                })
            } else {
                let last_text = req["payload"]["messages"]
                    .as_array()
                    .and_then(|a| a.last())
                    .and_then(|m| m["content"].as_str())
                    .unwrap_or("none");
                json!({
                    "type": "result",
                    "text": format!("saw:{last_text}"),
                    "stop": "stop",
                    "usage": {"input": 10, "output": 5}
                })
            };
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096, "reasoningEfforts": ["low", "high"]}],
    });
    let mut prof = ProfileOptions::new("main", "5-verb test", "prov/fast");
    prof.tools = vec!["hold".into()];
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![provider],
    );
    s_opts.registered_tools = vec![hold_tool];
    s_opts.protocol = Some(Arc::new(VerbProto(AtomicUsize::new(0))) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();

    // Verify Default variants are `Unspecified`!
    assert_eq!(EffortOverride::default(), EffortOverride::Unspecified);
    assert_eq!(
        MaxOutputTokensOverride::default(),
        MaxOutputTokensOverride::Unspecified
    );

    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let main_h = sess.conversation("main").unwrap();

    // Active turn + `steer_message` + `steer` via ConversationHandle!
    main_h.submit("start", None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .unwrap();
    let steer_res = main_h
        .steer_message("focus on delta", Some("st-1"))
        .await
        .unwrap();
    assert_eq!(steer_res["control"], json!("steer"));
    let steer_cfg = main_h
        .steer(vec![json!({"type": "effort", "effort": "low"})], Some("st-2"))
        .await
        .unwrap();
    assert_eq!(steer_cfg["control"], json!("steer"));
    release.notify_one();
    main_h.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        main_h.record().unwrap()["activeBinding"]["effort"],
        json!("low")
    );
    assert_eq!(
        main_h.response().unwrap().unwrap()["output"],
        json!("saw:focus on delta")
    );

    // `post_to_inbox` idempotency on ConversationHandle!
    let mut inbox_opts = PostToInboxOptions::new("webhook", "deploy ready");
    inbox_opts.request_id = Some("inb-1".into());
    inbox_opts.wake = Some("never".into());
    let p1 = main_h.post_to_inbox(inbox_opts.clone()).await.unwrap();
    let p2 = main_h.post_to_inbox(inbox_opts).await.unwrap();
    assert_eq!(p1["status"], json!("queued"));
    assert_eq!(p1["replayed"], json!(false));
    assert_eq!(p2["replayed"], json!(true));
    assert_eq!(p1["messageId"], p2["messageId"]);

    // `interrupt` on idle (empty behaviors -> clean no-op receipt)
    let int_res = main_h
        .interrupt(vec![], DirectiveOptions::new())
        .await
        .unwrap();
    assert_eq!(int_res["control"], json!("interrupt"));

    sess.close().await;
    srv.close().await;
}

// ==================== Pillar 2: Host configure() Receipt & Idle Pure-FIFO Parity ====================

#[tokio::test]
async fn p2_host_configure_receipt_and_idle_strict_fifo_parity() {
    let dir = tempfile::tempdir().unwrap();
    struct DummyProto;
    #[async_trait]
    impl Protocol for DummyProto {
        async fn stream(&self, _req: Value) -> solaris_agent::Result<ModelStream> {
            let ev = json!({
                "type": "result",
                "text": "ok",
                "stop": "stop",
                "usage": {"input": 5, "output": 2}
            });
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {"id": "a", "contextTokens": 32_000, "maxOutputTokens": 4_096, "reasoningEfforts": ["low"]},
            {"id": "b", "contextTokens": 32_000, "maxOutputTokens": 2_048, "reasoningEfforts": ["low", "high"]}
        ],
    });
    // Profile WITHOUT max_output_tokens
    let mut p_no_max = ProfileOptions::new("no_max", "No max", "prov/a");
    p_no_max.models.allowed = Some(vec!["prov/a".into(), "prov/b".into()]);
    p_no_max.models.default_effort = Some("low".into());

    // Profile WITH max_output_tokens = 4096 (default prov/a allows 4096; switching to prov/b clamps to 2048!)
    let mut p_with_max = ProfileOptions::new("with_max", "With max", "prov/a");
    p_with_max.models.allowed = Some(vec!["prov/a".into(), "prov/b".into()]);
    p_with_max.models.max_output_tokens = Some(4_096);

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_no_max).unwrap(),
            define_profile(p_with_max).unwrap(),
        ],
        vec![provider],
    );
    s_opts.protocol = Some(Arc::new(DummyProto) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();

    // 1. Host `configure()` omit-on-none vs clamped integer rules
    let s1 = srv
        .create_session(CreateSessionOptions::new("no_max"))
        .await
        .unwrap();
    let cfg_set = s1
        .conversation("main")
        .unwrap()
        .configure(
            ConversationConfigurePatch::new()
                .with_max_output_tokens(1_024),
        )
        .await
        .unwrap();
    assert_eq!(cfg_set["applied"], json!("immediate"));
    assert_eq!(cfg_set["model"], json!("prov/a"));
    assert_eq!(cfg_set["effort"], json!("low"));
    assert_eq!(cfg_set["maxOutputTokens"], json!(1_024));
    assert_eq!(
        cfg_set["conversation"]["activeBinding"]["maxOutputTokens"],
        json!(1_024)
    );

    let cfg_clear = s1
        .conversations()
        .configure(
            "main",
            ConversationConfigurePatch::new()
                .clear_effort()
                .clear_max_output_tokens(),
        )
        .await
        .unwrap();
    assert_eq!(cfg_clear["applied"], json!("immediate"));
    assert_eq!(cfg_clear["model"], json!("prov/a"));
    assert!(
        cfg_clear.get("effort").is_none(),
        "cleared effort MUST be omitted (never null): {cfg_clear}"
    );
    assert!(
        cfg_clear.get("maxOutputTokens").is_none(),
        "cleared maxOutputTokens without profile default MUST be omitted (never null): {cfg_clear}"
    );

    // Profile WITH `max_output_tokens = 4096` switched to `prov/b` (entry max 2048): Clear MUST return clamped 2048!
    let s2 = srv
        .create_session(CreateSessionOptions::new("with_max"))
        .await
        .unwrap();
    let _ = s2
        .conversation("main")
        .unwrap()
        .configure(
            ConversationConfigurePatch::new()
                .with_model("prov/b")
                .with_max_output_tokens(512),
        )
        .await
        .unwrap();
    let cfg_clamped = s2
        .conversation("main")
        .unwrap()
        .configure(ConversationConfigurePatch::new().clear_max_output_tokens())
        .await
        .unwrap();
    assert_eq!(cfg_clamped["applied"], json!("immediate"));
    assert_eq!(cfg_clamped["maxOutputTokens"], json!(2_048));
    assert!(cfg_clamped.get("effort").is_none());

    // 2. Strict persisted FIFO on `idle` across Joint Preflight, `configure()` folding, and `drain`!
    // Create a paused-then-idle-like persisted queue `[1: followUp(model=prov/a), 2: steer(model=prov/b)]`
    // by queueing on an active turn or directly verifying persisted FIFO order!
    // We can trigger an active turn with a quick tool, queue `followUp(model=prov/a)` BEFORE `steer(model=prov/b)`?
    // Even cleaner: verify with a real tool turn where a queued `followUp(model=prov/a)` and a raced/persisted
    // `steer(model=prov/b)` (sequence 2 > sequence 1) sit in the idle queue before `configure()` / `followUp`!
    // Let's test via real `s1` journal append (simulating persisted FIFO queue `[1: followUp(model=prov/a), 2: steer(model=prov/b)]`
    // right after a crash/reopen before drain!).
    let sid_fifo = "s-fifo-idle";
    let mut cf = CreateSessionOptions::new("no_max");
    cf.session_id = Some(sid_fifo.into());
    let sf = srv.create_session(cf).await.unwrap();
    sf.close().await;

    // Append persisted queued directives `[1: followUp(model=prov/a), 2: steer(model=prov/b)]` cleanly
    // at next seq on disk, then reopen cold!
    let jpath = dir.path().join(format!("sessions/{sid_fifo}/journal.jsonl"));
    let idx_dir = dir.path().join(format!("sessions/{sid_fifo}/index"));
    if idx_dir.exists() {
        std::fs::remove_dir_all(&idx_dir).unwrap();
    }
    let existing = std::fs::read_to_string(&jpath).unwrap();
    let last_seq: u64 = existing
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<Value>(l).unwrap()["seq"].as_u64().unwrap())
        .max()
        .unwrap();
    let row = json!({
        "version": 1,
        "seq": last_seq + 1,
        "changes": [
            {
                "id": "conv:main:pending-directive:pd1",
                "value": {
                    "conversationId": "main",
                    "requestId": "pd1",
                    "control": "followUp",
                    "behaviors": [{"type": "model", "model": "prov/a"}],
                    "hasMessage": false,
                    "status": "queued",
                    "sequence": 1,
                    "createdAt": "2026-12-04T00:00:00.000Z"
                }
            },
            {
                "id": "conv:main:pending-directive:pd2",
                "value": {
                    "conversationId": "main",
                    "requestId": "pd2",
                    "control": "steer",
                    "behaviors": [{"type": "model", "model": "prov/b"}],
                    "hasMessage": false,
                    "status": "queued",
                    "sequence": 2,
                    "createdAt": "2026-12-04T00:00:00.001Z"
                }
            }
        ]
    });
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new().append(true).open(&jpath).unwrap();
    writeln!(f, "{}", serde_json::to_string(&row).unwrap()).unwrap();
    drop(f);

    let sf_reopen = srv.open_session(sid_fifo).await.unwrap();
    // 2a. On `idle`, a `steer` directive MUST NOT project queued `pending-directive`s (it applies directly
    // onto `activeBinding = prov/a`), so `steer(effort: "high")` MUST fail `400 effort-not-allowed`!
    let idle_steer_err = sf_reopen
        .conversation("main")
        .unwrap()
        .steer(vec![json!({"type": "effort", "effort": "high"})], Some("idle-st-1"))
        .await
        .unwrap_err();
    assert_eq!(idle_steer_err.status, 400);
    assert_eq!(idle_steer_err.code, "effort-not-allowed");

    // 2b. Under strict persisted FIFO on `idle`, `[1: followUp(prov/a), 2: steer(prov/b)]` resolves to `prov/b`!
    // `effort: "high"` is ONLY valid on `prov/b` (NOT `prov/a`), so `configure(effort: "high")` MUST SUCCEED
    // and fold to `model: "prov/b", effort: "high"` (whereas old interrupt>steer>followUp re-sort would end on `prov/a` and fail 400)!
    let folded = sf_reopen
        .conversations()
        .configure("main", ConversationConfigurePatch::new().with_effort("high"))
        .await
        .unwrap();
    assert_eq!(folded["applied"], json!("immediate"));
    assert_eq!(folded["model"], json!("prov/b"));
    assert_eq!(folded["effort"], json!("high"));
    assert_eq!(
        folded["conversation"]["activeBinding"]["model"],
        json!("prov/b")
    );
    assert_eq!(
        folded["conversation"]["activeBinding"]["effort"],
        json!("high")
    );

    // 2c. On `paused`, queued `steer(model=prov/b)` MUST NOT leak into Joint Preflight when validating
    // `steer(effort: "high")` against `activeBinding = prov/a` (which does NOT support `"high"`).
    let sid_paused_iso = "s-paused-preflight-iso";
    let mut cp = CreateSessionOptions::new("no_max");
    cp.session_id = Some(sid_paused_iso.into());
    let sp = srv.create_session(cp).await.unwrap();
    let orig_main_rec = sp.conversation("main").unwrap().record().unwrap();
    sp.close().await;

    let jpath_p = dir
        .path()
        .join(format!("sessions/{sid_paused_iso}/journal.jsonl"));
    let idx_dir_p = dir.path().join(format!("sessions/{sid_paused_iso}/index"));
    if idx_dir_p.exists() {
        std::fs::remove_dir_all(&idx_dir_p).unwrap();
    }
    let existing_p = std::fs::read_to_string(&jpath_p).unwrap();
    let last_seq_p: u64 = existing_p
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<Value>(l).unwrap()["seq"].as_u64().unwrap())
        .max()
        .unwrap();
    let mut paused_main = orig_main_rec;
    paused_main["lifecycle"] = json!("paused");
    paused_main["pauseReason"] = json!("user_interrupt");
    let row_p = json!({
        "version": 1,
        "seq": last_seq_p + 1,
        "changes": [
            {"id": "conversation:main", "value": paused_main},
            {
                "id": "conv:main:pending-directive:ps1",
                "value": {
                    "conversationId": "main",
                    "requestId": "ps1",
                    "control": "steer",
                    "behaviors": [{"type": "model", "model": "prov/b"}],
                    "hasMessage": false,
                    "status": "queued",
                    "sequence": 1,
                    "createdAt": "2026-12-04T00:00:00.000Z"
                }
            }
        ]
    });
    let mut fp = std::fs::OpenOptions::new().append(true).open(&jpath_p).unwrap();
    writeln!(fp, "{}", serde_json::to_string(&row_p).unwrap()).unwrap();
    drop(fp);

    let sp_reopen = srv.open_session(sid_paused_iso).await.unwrap();
    assert_eq!(
        sp_reopen.conversation("main").unwrap().record().unwrap()["lifecycle"],
        json!("paused")
    );
    let paused_steer_err = sp_reopen
        .conversation("main")
        .unwrap()
        .steer(vec![json!({"type": "effort", "effort": "high"})], Some("paused-st-1"))
        .await
        .unwrap_err();
    assert_eq!(paused_steer_err.status, 400);
    assert_eq!(paused_steer_err.code, "effort-not-allowed");
    assert_eq!(
        sp_reopen.conversation("main").unwrap().record().unwrap()["activeBinding"]["model"],
        json!("prov/a")
    );
    assert_eq!(
        sp_reopen.conversation("main").unwrap().record().unwrap()["activeBinding"]["effort"],
        json!("low")
    );
    sp_reopen.close().await;

    sf_reopen.close().await;
    s1.close().await;
    s2.close().await;
    srv.close().await;
}

// ==================== Pillar 2: when_idle() Per-cid Sideband/Probe + RAII Drop + Compactor ====================

#[tokio::test]
async fn p2_when_idle_tracks_per_cid_sideband_compactor_and_drop_guard() {
    let dir = tempfile::tempdir().unwrap();
    let probe_entered = Arc::new(Notify::new());
    let probe_release = Arc::new(Notify::new());
    let tool_entered = Arc::new(Notify::new());
    let tool_release = Arc::new(Notify::new());
    let compact_entered = Arc::new(Notify::new());
    let compact_release = Arc::new(Notify::new());

    let te = Arc::clone(&tool_entered);
    let tr = Arc::clone(&tool_release);
    let slow_tool = define_tool(ToolOptions::new(
        "slow_b",
        "Slow tool on B",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let e = Arc::clone(&te);
            let r = Arc::clone(&tr);
            Box::pin(async move {
                e.notify_waiters();
                r.notified().await;
                Ok(json!({"ok": true}))
            })
        }),
    ))
    .unwrap();

    struct GateProto {
        probe_entered: Arc<Notify>,
        probe_release: Arc<Notify>,
        compact_entered: Arc<Notify>,
        compact_release: Arc<Notify>,
        b_step: AtomicUsize,
        block_probe: AtomicBool,
    }
    #[async_trait]
    impl Protocol for GateProto {
        async fn stream(&self, req: Value) -> solaris_agent::Result<ModelStream> {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let last = msgs
                .last()
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            if last.contains("PROBE_BLOCK") {
                if self.block_probe.load(Ordering::SeqCst) {
                    let pe = Arc::clone(&self.probe_entered);
                    let pr = Arc::clone(&self.probe_release);
                    let s = async_stream::try_stream! {
                        pe.notify_waiters();
                        pr.notified().await;
                        yield json!({
                            "type": "result",
                            "text": "probe-finished",
                            "stop": "stop",
                            "usage": {"input": 5, "output": 3}
                        });
                    };
                    return Ok(Box::pin(s));
                }
            }
            if req["payload"].get("responseFormat").is_some() {
                let ce = Arc::clone(&self.compact_entered);
                let cr = Arc::clone(&self.compact_release);
                let s = async_stream::try_stream! {
                    ce.notify_waiters();
                    cr.notified().await;
                    yield json!({
                        "type": "result",
                        "text": r#"{"spans":[]}"#,
                        "stop": "stop",
                        "usage": {"input": 10, "output": 5}
                    });
                };
                return Ok(Box::pin(s));
            }
            if last == "RUN_B" {
                let n = self.b_step.fetch_add(1, Ordering::SeqCst);
                let ev = if n == 0 {
                    json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "b1", "name": "slow_b", "arguments": "{}"}],
                        "usage": {"input": 10, "output": 5}
                    })
                } else {
                    json!({
                        "type": "result",
                        "text": "b-done",
                        "stop": "stop",
                        "usage": {"input": 10, "output": 5}
                    })
                };
                return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
            }
            let ev = json!({
                "type": "result",
                "text": "ok",
                "stop": "stop",
                "usage": {"input": 10, "output": 5}
            });
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096},
            {"id": "small", "contextTokens": 1_200, "maxOutputTokens": 200},
        ],
    });
    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["slow_b".into()];
    p_main.delegation = Some(
        DelegationOptions {
            allowed_profiles: vec!["worker_a".into(), "worker_b".into()],
            max_depth: 2,
            ..Default::default()
        }
        .with_max_open_children(4),
    );
    let mut p_worker_a = ProfileOptions::new("worker_a", "Worker A (compacting)", "prov/small");
    p_worker_a.context = Some(solaris_agent::ContextOptions {
        recall_synthesis: Some(false),
        compaction: Some(solaris_agent::CompactionOptions {
            background_trigger_ratio: Some(0.30),
            blocking_limit_ratio: Some(0.60),
            ..Default::default()
        }),
        ..Default::default()
    });
    let mut p_worker_b = ProfileOptions::new("worker_b", "Worker B (no compact)", "prov/fast");
    p_worker_b.tools = vec!["slow_b".into()];

    let proto = Arc::new(GateProto {
        probe_entered: Arc::clone(&probe_entered),
        probe_release: Arc::clone(&probe_release),
        compact_entered: Arc::clone(&compact_entered),
        compact_release: Arc::clone(&compact_release),
        b_step: AtomicUsize::new(0),
        block_probe: AtomicBool::new(true),
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main).unwrap(),
            define_profile(p_worker_a).unwrap(),
            define_profile(p_worker_b).unwrap(),
        ],
        vec![provider],
    );
    s_opts.registered_tools = vec![slow_tool];
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut oa = CreateConversationOptions::new("worker_a");
    oa.parent_id = Some("main".into());
    oa.conversation_id = Some("conv_a".into());
    let conv_a = sess.conversations().create(oa).await.unwrap();

    let mut ob = CreateConversationOptions::new("worker_b");
    ob.parent_id = Some("main".into());
    ob.conversation_id = Some("conv_b".into());
    let conv_b = sess.conversations().create(ob).await.unwrap();

    // 1. Start busy main turn on `conv_b` AND concurrent read-only `probe()` on `conv_a` (no active turn on A)!
    conv_b.submit("RUN_B", None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), tool_entered.notified())
        .await
        .unwrap();

    let conv_a_task = conv_a.clone();
    let probe_task = tokio::spawn(async move {
        conv_a_task
            .probe("PROBE_BLOCK", None, None, None)
            .await
            .unwrap()
    });
    tokio::time::timeout(Duration::from_secs(5), probe_entered.notified())
        .await
        .unwrap();

    // While A's probe is in flight: A.when_idle() MUST wait (timeout at 60ms) AND session.when_idle() MUST wait!
    assert_eq!(
        conv_a
            .when_idle(Some(Duration::from_millis(60)))
            .await
            .unwrap_err()
            .code,
        "timeout"
    );
    assert_eq!(
        sess.when_idle(Some(Duration::from_millis(60)))
            .await
            .unwrap_err()
            .code,
        "timeout"
    );

    // Release A's probe while B is STILL busy -> A.when_idle() MUST return immediately (NOT blocked by B)!
    probe_release.notify_one();
    let probe_out = probe_task.await.unwrap().unwrap();
    assert_eq!(probe_out["text"], json!("probe-finished"));
    conv_a
        .when_idle(Some(Duration::from_secs(2)))
        .await
        .expect("conv_a.when_idle MUST return once A's probe completes even while B is busy");

    // session.when_idle() STILL waits for B, then returns once B finishes!
    assert_eq!(
        sess.when_idle(Some(Duration::from_millis(60)))
            .await
            .unwrap_err()
            .code,
        "timeout"
    );
    tool_release.notify_one();
    conv_b.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // 2. RAII Drop guard cancel-safety: aborting an in-flight `probe()` MUST NEVER hang `when_idle()`!
    let conv_a_drop = conv_a.clone();
    let aborted_probe = tokio::spawn(async move {
        let _ = conv_a_drop.probe("PROBE_BLOCK", None, None, None).await;
    });
    tokio::time::timeout(Duration::from_secs(5), probe_entered.notified())
        .await
        .unwrap();
    aborted_probe.abort();
    let _ = aborted_probe.await;
    conv_a
        .when_idle(Some(Duration::from_secs(2)))
        .await
        .expect("RAII Drop guard MUST clear in_flight_sidebands on aborted probe future");
    sess.when_idle(Some(Duration::from_secs(2)))
        .await
        .expect("session.when_idle MUST NOT hang after aborted probe future");

    // 3. Background compactor on `conv_a`: blocks `conv_a.when_idle()` and `sess.when_idle()` while `conv_b.when_idle()` returns immediately!
    conv_a.submit(&"ALPHA ".repeat(50), None).await.unwrap();
    conv_a.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    conv_a.submit(&"BETA ".repeat(140), None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), compact_entered.notified())
        .await
        .expect("background compaction must start on conv_a");
    // Wait until conv_a's Turn 2 finishes (`lifecycle == "idle"`) while compactor stays blocked!
    let turn_deadline = std::time::Instant::now() + Duration::from_secs(5);
    while conv_a.record().unwrap()["lifecycle"] != json!("idle")
        || sess.turns(Some("conv_a")).unwrap().len() < 2
    {
        assert!(std::time::Instant::now() < turn_deadline);
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        conv_a
            .when_idle(Some(Duration::from_millis(60)))
            .await
            .unwrap_err()
            .code,
        "timeout",
        "conv_a.when_idle MUST wait for in-flight background compactor"
    );
    assert_eq!(
        sess.when_idle(Some(Duration::from_millis(60)))
            .await
            .unwrap_err()
            .code,
        "timeout",
        "session.when_idle MUST wait for in-flight background compactor"
    );
    conv_b
        .when_idle(Some(Duration::from_secs(2)))
        .await
        .expect("conv_b.when_idle MUST NOT be blocked by conv_a's background compactor");

    compact_release.notify_one();
    conv_a
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .expect("conv_a.when_idle MUST wake promptly when compactor completes");
    sess.when_idle(Some(Duration::from_secs(5)))
        .await
        .expect("session.when_idle MUST wake promptly when compactor completes");

    // 4. Concurrent `Session::close()` while `conv_a.when_idle(None)` is parked on an in-flight probe
    // MUST wake the parked waiter promptly with `503 session-closed` (never hanging)!
    let conv_a_close_probe = conv_a.clone();
    let probe_close_task = tokio::spawn(async move {
        let _ = conv_a_close_probe.probe("PROBE_BLOCK", None, None, None).await;
    });
    tokio::time::timeout(Duration::from_secs(5), probe_entered.notified())
        .await
        .unwrap();
    let conv_a_waiter = conv_a.clone();
    let parked_waiter = tokio::spawn(async move { conv_a_waiter.when_idle(None).await });
    tokio::time::sleep(Duration::from_millis(30)).await;
    sess.close().await;
    let parked_err = tokio::time::timeout(Duration::from_secs(5), parked_waiter)
        .await
        .expect("conv_a.when_idle(None) MUST wake promptly on concurrent Session::close()")
        .unwrap()
        .expect_err("conv_a.when_idle(None) MUST return 503 session-closed on close");
    assert_eq!(parked_err.status, 503);
    assert_eq!(parked_err.code, "session-closed");
    probe_close_task.abort();
    let _ = probe_close_task.await;

    srv.close().await;
}

// ==================== Pillar 2: Exports, Server Parity & Send Guards ====================

#[tokio::test]
async fn p2_public_exports_server_profiles_is_closed_and_send_guards() {
    assert_eq!(
        REASONING_EFFORTS,
        ["none", "minimal", "low", "medium", "high", "xhigh", "max"]
    );

    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}],
    });
    // Pass profiles out of alphabetical order -> `srv.profiles()` MUST return sorted ascending by `id`!
    let srv = create_agent_server(AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(ProfileOptions::new("zeta", "Zeta", "prov/fast")).unwrap(),
            define_profile(ProfileOptions::new("alpha", "Alpha", "prov/fast")).unwrap(),
            define_profile(ProfileOptions::new("mid", "Mid", "prov/fast")).unwrap(),
        ],
        vec![provider],
    ))
    .unwrap();

    assert!(!srv.is_closed());
    let ids: Vec<String> = srv.profiles().into_iter().map(|p| p.id).collect();
    assert_eq!(ids, vec!["alpha", "mid", "zeta"]);

    // Compile-time `Send` assertions for ALL v0.20.0 new/renamed public async methods!
    let sess = srv
        .create_session(CreateSessionOptions::new("alpha"))
        .await
        .unwrap();
    {
        let sess_ref: &Arc<Session> = &sess;
        let reg = sess_ref.conversations();
        let handle: ConversationHandle = sess_ref.conversation("main").unwrap();
        let _ = || {
            assert_send(&sess_ref.resume(None));
            assert_send(&sess_ref.resume_all());
            assert_send(&sess_ref.post_to_inbox(PostToInboxOptions::new("s", "c")));
            assert_send(&sess_ref.when_idle(None));
            assert_send(&reg.terminate("c1"));
            assert_send(&reg.configure("c1", ConversationConfigurePatch::new()));
            assert_send(&handle.terminate());
            assert_send(&handle.post_to_inbox(PostToInboxOptions::new("s", "c")));
            assert_send(&handle.steer(vec![], None));
            assert_send(&handle.steer_message("hi", None));
            assert_send(&handle.interrupt(vec![], DirectiveOptions::new()));
            assert_send(&handle.configure(ConversationConfigurePatch::new()));
            assert_send(&handle.when_idle(None));
        };
    }

    sess.close().await;
    srv.close().await;
    assert!(srv.is_closed());
}

// ==================== Pillar 3: Protocol-Aware Estimator & Delegation Index Rewind ====================

#[tokio::test]
async fn p3_protocol_aware_estimator_counts_openai_responses_reasoning_summary() {
    let dir = tempfile::tempdir().unwrap();
    let long_summary = "Reasoning step detail. ".repeat(120);
    let summary_clone = long_summary.clone();

    struct ReasoningProto(String);
    #[async_trait]
    impl Protocol for ReasoningProto {
        async fn stream(&self, _req: Value) -> solaris_agent::Result<ModelStream> {
            let ev = json!({
                "type": "result",
                "text": "final answer",
                "blocks": [
                    {
                        "type": "reasoning",
                        "text": self.0,
                        "reasoningSummary": self.0,
                        "reasoningFormat": "summary",
                        "reasoningId": "rs_est_1",
                        "encryptedContent": "enc_payload_abc"
                    },
                    {"type": "text", "text": "final answer"}
                ],
                "stop": "stop",
                "usage": {"input": 50, "output": 20}
            });
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let provider = json!({
        "id": "gw",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {
                "id": "resp",
                "type": "openai-responses",
                "contextTokens": 64_000,
                "maxOutputTokens": 4_096,
                "reasoningEfforts": ["low", "high"]
            },
            {
                "id": "chat",
                "type": "chat-completions",
                "contextTokens": 64_000,
                "maxOutputTokens": 4_096
            }
        ],
    });
    let mut prof = ProfileOptions::new("main", "Estimator test", "gw/resp");
    prof.models.allowed = Some(vec!["gw/resp".into(), "gw/chat".into()]);

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![provider],
    );
    s_opts.protocol = Some(Arc::new(ReasoningProto(summary_clone)) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Run Turn 1 on `gw/resp` so assistant message persists a large `reasoningSummary`!
    sess.submit("think deeply", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let budget_resp = sess.context_budget(Some("main")).unwrap();
    let est_resp = budget_resp["estimatedInputTokens"].as_u64().unwrap();

    // Switch binding to `gw/chat` (which strips `reasoningSummary` on outbound wire):
    // `estimatedInputTokens` MUST drop significantly because protocol-aware estimator projects
    // `openai-responses` wire body vs `chat-completions` wire body!
    sess.conversations()
        .configure("main", ConversationConfigurePatch::new().with_model("gw/chat"))
        .await
        .unwrap();
    let budget_chat = sess.context_budget(Some("main")).unwrap();
    let est_chat = budget_chat["estimatedInputTokens"].as_u64().unwrap();

    assert!(
        est_resp > est_chat + 200,
        "protocol-aware estimate_input_tokens MUST reflect openai-responses reasoningSummary (resp={est_resp}, chat={est_chat})"
    );

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn p3_delegation_index_survives_append_rewind_and_warm_reopen() {
    let dir = tempfile::tempdir().unwrap();
    struct DelegProto(AtomicUsize);
    #[async_trait]
    impl Protocol for DelegProto {
        async fn stream(&self, req: Value) -> solaris_agent::Result<ModelStream> {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let first_user = msgs
                .iter()
                .find(|m| m["role"] == "user")
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            let ev = if first_user == "DELEGATE_NOW" {
                let n = self.0.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "d1",
                            "name": "conversation_spawn",
                            "arguments": r#"{"profileId":"worker","prompt":"subtask"}"#
                        }],
                        "usage": {"input": 10, "output": 5}
                    })
                } else {
                    json!({
                        "type": "result",
                        "text": "parent-finished",
                        "stop": "stop",
                        "usage": {"input": 20, "output": 10}
                    })
                }
            } else {
                json!({
                    "type": "result",
                    "text": "worker-result",
                    "stop": "stop",
                    "usage": {"input": 10, "output": 5}
                })
            };
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_096}],
    });
    let mut p_main = ProfileOptions::new("main", "Coordinator", "prov/fast");
    p_main.delegation = Some(
        DelegationOptions {
            allowed_profiles: vec!["worker".into()],
            max_depth: 2,
            ..Default::default()
        }
        .with_max_open_children(4),
    );
    let p_worker = ProfileOptions::new("worker", "Worker", "prov/fast");

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main).unwrap(),
            define_profile(p_worker).unwrap(),
        ],
        vec![provider],
    );
    s_opts.protocol = Some(Arc::new(DelegProto(AtomicUsize::new(0))) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s-deleg-idx".into());
    let sess = srv.create_session(cs).await.unwrap();
    let start_pt = sess.safe_points(None).unwrap()[0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    sess.submit("DELEGATE_NOW", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.conversation("main").unwrap().response().unwrap().unwrap()["output"],
        json!("parent-finished")
    );

    // Rewind back to start safePoint (tombstoning delegations & child) -> warm reopen -> submit again!
    sess.rewind(&start_pt, None, None).await.unwrap();
    sess.close().await;

    let reopened = srv.open_session("s-deleg-idx").await.unwrap();
    assert!(reopened.turns(Some("main")).unwrap().is_empty());
    reopened.submit("simple post-rewind", None, None).await.unwrap();
    reopened.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        reopened.turns(Some("main")).unwrap().last().unwrap()["status"],
        json!("completed")
    );

    reopened.close().await;
    srv.close().await;
}
