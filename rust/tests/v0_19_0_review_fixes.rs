//! Adversarial regression tests for all 15 Round 1 review findings (4 P0 / 7 P1 / 4 P2) and
//! 3 Round 2 review findings (R2-P0-1 / R2-P0-2 / R2-P1-1) on Solaris Agent Rust SDK `v0.19.0`.

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::future::Future;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, ApprovalPolicy, BindingFallbackDecision, BindingFallbackPhase,
    BindingFallbackPolicy, ConversationConfigurePatch, ConversationToolPool,
    CreateConversationOptions, CreateSessionOptions, DelegationOptions, DirectiveBehavior,
    DirectiveOptions, Error, ForkSessionOptions, HumanInteractionOptions, ModelStream,
    OverrideScope, PERSISTENT_RUNTIME_EVENT_KINDS, PostToInboxOptions, ProfileLimits, ProfileOptions,
    Protocol, RetentionPolicy, SessionOverridesPatch, SettleDecision, SidebandOptions,
    TRANSIENT_RUNTIME_EVENT_KINDS, ToolOptions, ToolOverrideState, UpdateSurfacePatch,
    create_agent_server, define_profile, define_tool, is_reserved_tool_name,
};
use tempfile::TempDir;
use tokio::sync::Notify;

fn make_provider_two_models() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.test/v1",
        "auth": { "scheme": "bearer", "credentialRef": "key" },
        "models": [
            {
                "id": "m1",
                "wireModelId": "m1-wire",
                "contextTokens": 32768,
                "maxOutputTokens": 4096,
                "reasoningEfforts": ["low", "high"]
            },
            {
                "id": "m2",
                "wireModelId": "m2-wire",
                "contextTokens": 32768,
                "maxOutputTokens": 2048,
                "reasoningEfforts": ["low"]
            },
            {
                "id": "no_effort",
                "wireModelId": "ne-wire",
                "contextTokens": 32768,
                "maxOutputTokens": 2048
            }
        ]
    })
}

fn make_provider_m2_only() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.test/v1",
        "auth": { "scheme": "bearer", "credentialRef": "key" },
        "models": [
            {
                "id": "m2",
                "wireModelId": "m2-wire",
                "contextTokens": 32768,
                "maxOutputTokens": 2048,
                "reasoningEfforts": ["low"]
            },
            {
                "id": "no_effort",
                "wireModelId": "ne-wire",
                "contextTokens": 32768,
                "maxOutputTokens": 2048
            }
        ]
    })
}

fn dir_opts(cid: &str) -> DirectiveOptions {
    let mut o = DirectiveOptions::new();
    o.conversation_id = Some(cid.to_owned());
    o
}

fn deleg_opts(allowed: Vec<&str>, max_depth: u32, max_children: u32) -> DelegationOptions {
    DelegationOptions {
        allowed_profiles: allowed.into_iter().map(str::to_owned).collect(),
        max_depth,
        max_open_children: max_children,
        default_retention: None,
        allow_communication: Some(true),
        allow_configure: None,
        inherit_skills: Default::default(),
    }
}

fn hitl_ask_opts(ask_timeout_ms: u64) -> HumanInteractionOptions {
    HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(ask_timeout_ms),
        on_ask_timeout: Some("return_timeout_notice".into()),
        approval_timeout_ms: None,
        approval_policy: None,
    }
}

fn server_opts(
    dir: &Path,
    profiles: Vec<solaris_agent::ProfileDefinition>,
    providers: Vec<Value>,
) -> AgentServerOptions {
    let mut o = AgentServerOptions::new(dir, profiles, providers);
    o.resolve_credential = Some(Arc::new(|_ref_name| {
        Box::pin(async { Ok("test-secret".to_owned()) })
    }));
    o
}

fn req_sys(req: &Value) -> String {
    req["payload"]["messages"]
        .as_array()
        .and_then(|arr| arr.iter().find(|m| m["role"] == "system"))
        .and_then(|m| m["content"].as_str())
        .unwrap_or_default()
        .to_owned()
}

fn read_journal_lines(dir: &Path, session_id: &str) -> Vec<String> {
    let p = dir.join("sessions").join(session_id).join("journal.jsonl");
    fs::read_to_string(&p)
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(str::to_owned)
        .collect()
}

struct FnProtocol<F>(F);

#[async_trait]
impl<F, Fut> Protocol for FnProtocol<F>
where
    F: Fn(Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<ModelStream, Error>> + Send + 'static,
{
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        (self.0)(request).await
    }
}

fn stream_events(events: Vec<Value>) -> ModelStream {
    Box::pin(futures_util::stream::iter(events.into_iter().map(Ok)))
}

fn simple_reply_protocol(reply: &'static str) -> Arc<dyn Protocol> {
    Arc::new(FnProtocol(move |_req: Value| async move {
        Ok(stream_events(vec![json!({
            "type": "result",
            "text": reply,
            "stop": "stop",
            "usage": { "input": 10, "output": 5 },
            "finalFields": ["input", "output"]
        })]))
    }))
}

// ============================================================================
// [P0-1] `Session::rebind()` materializing `conversation:<cid>` advances branch head
// so subsequent `fork_session()` and `rewind()` preserve materialized `activeBinding`.
// ============================================================================

#[tokio::test]
async fn r_p0_1_rebind_fallback_advances_branch_head_for_fork_and_rewind() {
    let dir = TempDir::new().unwrap();

    // 1. Create session on `prov/m1` + `effort: "high"`, complete turn 1 to establish a safe point.
    {
        let mut p1 = ProfileOptions::new("main", "Main", "prov/m1");
        p1.models.allowed = Some(vec!["prov/m1".into(), "prov/m2".into()]);
        p1.models.default_effort = Some("high".into());
        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p1).unwrap()],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(simple_reply_protocol("turn-1-ok"));
        let srv = create_agent_server(opts).unwrap();
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("s-p0-1".into());
        let sess = srv.create_session(cs).await.unwrap();
        sess.submit("hello", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(
            sess.conversation("main").unwrap().record().unwrap()["activeBinding"]["model"],
            json!("prov/m1")
        );
        sess.close().await;
        srv.close().await;
    }

    // 2. Reopen with `prov/m1` retired (only `prov/m2` remains, effort `["low"]`),
    //    default `BindingFallbackPolicy::Fallback`. Call `rebind()`, then `fork_session()` at HEAD!
    {
        let mut p2 = ProfileOptions::new("main", "Main", "prov/m2");
        p2.models.allowed = Some(vec!["prov/m2".into()]);
        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p2).unwrap()],
            vec![make_provider_m2_only()],
        );
        opts.protocol = Some(simple_reply_protocol("turn-2-ok"));
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.open_session("s-p0-1").await.unwrap();

        let sp_before = sess.safe_points(None).unwrap();
        let sp1 = sp_before.last().unwrap()["pointId"]
            .as_str()
            .unwrap()
            .to_owned();

        // Rebind materializes `prov/m2` + `"low"` AND MUST advance active branch head!
        let info = sess.rebind(None, None).await.unwrap();
        assert_eq!(info["compatible"], json!(true));
        assert_eq!(
            sess.conversation("main").unwrap().record().unwrap()["activeBinding"]["model"],
            json!("prov/m2")
        );
        assert_eq!(
            sess.conversation("main").unwrap().record().unwrap()["activeBinding"]["effort"],
            json!("low")
        );

        // Fork at HEAD: MUST preserve the rebound `prov/m2` binding (would be lost if rebind used
        // `commit_accounting_changes` without advancing branch head!).
        srv.fork_session(
            "s-p0-1",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("s-p0-1-fork".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();
        let forked = srv.open_session("s-p0-1-fork").await.unwrap();
        assert_eq!(
            forked.conversation("main").unwrap().record().unwrap()["activeBinding"]["model"],
            json!("prov/m2"),
            "P0-1: fork_session at HEAD MUST preserve rebind-materialized activeBinding"
        );
        assert_eq!(
            forked.conversation("main").unwrap().record().unwrap()["activeBinding"]["effort"],
            json!("low")
        );
        assert_eq!(
            forked.implementation_info().unwrap()["compatible"],
            json!(true)
        );
        forked.close().await;

        // Also run turn 2 and rewind back to `sp1` (where disk had `prov/m1`) -> rewind fallback cleanly yields `prov/m2`!
        sess.submit("turn-2", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        sess.rewind(&sp1, None, None).await.unwrap();
        assert_eq!(
            sess.conversation("main").unwrap().record().unwrap()["activeBinding"]["model"],
            json!("prov/m2")
        );
        sess.close().await;
        srv.close().await;
    }
}
// ============================================================================
// [P0-2] `DependencyWaitGraph`: pause removes outbound delegation edges (no false deadlock),
// and `resume()` / `directive` Case 2 re-inject active outbound edges (warm AND cold).
// ============================================================================

#[tokio::test]
async fn r_p0_2_wait_graph_pause_removes_and_resume_reinjects_warm_and_cold() {
    // --- Part A (Warm): P delegates to C -> P pauses (outbound edge removed) -> C observes P (NO false deadlock)
    //     -> P resumes (outbound edge re-injected) -> C delegates back to P (REAL `409 deadlock-detected`!) ---
    {
        let dir = TempDir::new().unwrap();
        let c_started = Arc::new(Notify::new());
        let c_phase = Arc::new(AtomicUsize::new(0));
        let c_release_step1 = Arc::new(Notify::new());
        let c_release_step2 = Arc::new(Notify::new());
        let c_obs_result = Arc::new(Mutex::new(None::<String>));
        let c_del_result = Arc::new(Mutex::new(None::<String>));

        let c_started_p = Arc::clone(&c_started);
        let c_phase_p = Arc::clone(&c_phase);
        let c_rel1 = Arc::clone(&c_release_step1);
        let c_rel2 = Arc::clone(&c_release_step2);
        let c_obs_res = Arc::clone(&c_obs_result);
        let c_del_res = Arc::clone(&c_del_result);

        let p_step = Arc::new(AtomicUsize::new(0));
        let p_step_p = Arc::clone(&p_step);
        let p_in_step2 = Arc::new(Notify::new());
        let p_in_step2_p = Arc::clone(&p_in_step2);
        let p_release_step2 = Arc::new(Notify::new());
        let p_rel2 = Arc::clone(&p_release_step2);

        let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| {
            let msgs = req["payload"]["messages"].as_array().cloned().unwrap_or_default();
            let sys = req_sys(&req);
            let is_main = sys.contains("ROLE_MAIN");
            let c_started = Arc::clone(&c_started_p);
            let c_phase = Arc::clone(&c_phase_p);
            let c_rel1 = Arc::clone(&c_rel1);
            let c_rel2 = Arc::clone(&c_rel2);
            let c_obs_res = Arc::clone(&c_obs_res);
            let c_del_res = Arc::clone(&c_del_res);
            let p_step = Arc::clone(&p_step_p);
            let p_in_step2 = Arc::clone(&p_in_step2_p);
            let p_rel2 = Arc::clone(&p_rel2);

            async move {
                if is_main {
                    let s = p_step.fetch_add(1, Ordering::SeqCst);
                    if s == 0 {
                        return Ok(stream_events(vec![json!({
                            "type": "result",
                            "text": "",
                            "stop": "tools",
                            "toolCalls": [{
                                "id": "tc_del_c",
                                "name": "conversation_delegate",
                                "arguments": r#"{"targetId":"worker_c","prompt":"do-work"}"#
                            }]
                        })]));
                    }
                    if s == 1 {
                        p_in_step2.notify_one();
                        p_rel2.notified().await;
                        return Ok(stream_events(vec![json!({
                            "type": "result",
                            "text": "main-done",
                            "stop": "stop"
                        })]));
                    }
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "main-done-final",
                        "stop": "stop"
                    })]));
                }

                let cp = c_phase.fetch_add(1, Ordering::SeqCst);
                if cp == 0 {
                    c_started.notify_one();
                    c_rel1.notified().await;
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "tc_obs_main",
                            "name": "conversation_observe",
                            "arguments": r#"{"conversationIds":["main"],"wait":true,"timeoutMs":100}"#
                        }]
                    })]));
                }
                if cp == 1 {
                    if let Some(last_tool) = msgs.iter().rev().find(|m| m["role"] == "tool") {
                        *c_obs_res.lock().unwrap() =
                            last_tool["content"].as_str().map(str::to_owned);
                    }
                    c_rel2.notified().await;
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "tc_cyc_main",
                            "name": "conversation_delegate",
                            "arguments": r#"{"targetId":"main","prompt":"cycle"}"#
                        }]
                    })]));
                }
                if let Some(last_tool) = msgs.iter().rev().find(|m| m["role"] == "tool") {
                    *c_del_res.lock().unwrap() = last_tool["content"].as_str().map(str::to_owned);
                }
                Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "worker-c-finished",
                    "stop": "stop"
                })]))
            }
        }));

        let mut p_main = ProfileOptions::new("main", "ROLE_MAIN", "prov/m1");
        p_main.delegation = Some(deleg_opts(vec!["worker"], 3, 4));
        let mut p_worker = ProfileOptions::new("worker", "ROLE_WORKER", "prov/m1");
        p_worker.delegation = Some(deleg_opts(vec![], 1, 2));

        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p_main).unwrap(), define_profile(p_worker).unwrap()],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("s-p0-2-warm".into());
        let sess = srv.create_session(cs).await.unwrap();
        let mut c_opts = CreateConversationOptions::new("worker");
        c_opts.conversation_id = Some("worker_c".into());
        c_opts.parent_id = Some("main".into());
        sess.conversations().create(c_opts).await.unwrap();

        sess.submit("kick-off", Some("main"), None).await.unwrap();
        c_started.notified().await;
        p_in_step2.notified().await;

        // Pause P -> removes P's outbound `P -> worker_c` edge from `wait_graph`!
        sess.directive("interrupt", vec![], dir_opts("main")).await.unwrap();
        p_release_step2.notify_one();
        for _ in 0..100 {
            if sess.conversation("main").unwrap().record().unwrap()["lifecycle"] == "paused" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(
            sess.conversation("main").unwrap().record().unwrap()["lifecycle"],
            json!("paused")
        );

        // C observes P while P is paused -> MUST NOT trigger false `deadlock-detected`!
        c_release_step1.notify_one();
        for _ in 0..150 {
            if c_obs_result.lock().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let obs_text = c_obs_result.lock().unwrap().clone().unwrap();
        assert!(
            !obs_text.contains("deadlock-detected"),
            "P0-2: Paused delegator MUST NOT cause false deadlock-detected: {obs_text}"
        );

        // Resume P -> MUST re-inject `P -> worker_c` edge -> C delegating back to P MUST hit `deadlock-detected`!
        sess.resume(Some("main")).await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        c_release_step2.notify_one();
        for _ in 0..150 {
            if c_del_result.lock().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let del_text = c_del_result.lock().unwrap().clone().unwrap();
        assert!(
            del_text.contains("deadlock-detected"),
            "P0-2 (warm): Resumed delegator MUST re-inject outbound edge and detect real cycle: {del_text}"
        );

        p_release_step2.notify_one();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        sess.close().await;
        srv.close().await;
    }

    // --- Part B (Cold Reopen): `main` is paused on disk with unsettled `delegation:del_cold` -> `worker_c`.
    //     Reopen cold (so `wait_graph` starts with 0 edges for paused `main`), then resume `main` via
    //     Case 2 `directive("steer", [msg])` (or `resume()`) -> `wait_graph` MUST re-inject `main -> worker_c`,
    //     so `worker_c` delegating back to `main` MUST hit `409 deadlock-detected`! ---
    {
        let dir = TempDir::new().unwrap();
        let mut p_main = ProfileOptions::new("main", "ROLE_MAIN", "prov/m1");
        p_main.delegation = Some(deleg_opts(vec!["worker"], 3, 4));
        let mut p_worker = ProfileOptions::new("worker", "ROLE_WORKER", "prov/m1");
        p_worker.delegation = Some(deleg_opts(vec![], 1, 2));

        {
            let srv = create_agent_server(server_opts(
                dir.path(),
                vec![define_profile(p_main.clone()).unwrap(), define_profile(p_worker.clone()).unwrap()],
                vec![make_provider_two_models()],
            ))
            .unwrap();
            let mut cs = CreateSessionOptions::new("main");
            cs.session_id = Some("s-p0-2-cold".into());
            let sess = srv.create_session(cs).await.unwrap();
            let mut co = CreateConversationOptions::new("worker");
            co.conversation_id = Some("worker_c".into());
            co.parent_id = Some("main".into());
            sess.conversations().create(co).await.unwrap();
            sess.close().await;
            srv.close().await;
        }

        // Append paused `main` + unsettled `delegation:del_cold` (`main -> worker_c`) to journal
        let jpath = dir.path().join("sessions").join("s-p0-2-cold").join("journal.jsonl");
        let existing = fs::read_to_string(&jpath).unwrap();
        let last_line: Value = serde_json::from_str(existing.lines().last().unwrap()).unwrap();
        let next_seq = last_line["seq"].as_u64().unwrap() + 1;
        let mut cur_branch = String::new();
        let mut cur_head = String::new();
        let mut conv_main = Value::Null;
        for l in existing.lines() {
            let row: Value = serde_json::from_str(l).unwrap();
            for ch in row["changes"].as_array().unwrap() {
                match ch["id"].as_str().unwrap_or_default() {
                    "timeline:current" => {
                        cur_branch = ch["value"]["branchId"].as_str().unwrap().to_owned();
                    }
                    id if id == format!("timeline:branch:{cur_branch}") => {
                        cur_head = ch["value"]["head"].as_str().unwrap().to_owned();
                    }
                    "conversation:main" => conv_main = ch["value"].clone(),
                    _ => {}
                }
            }
        }
        conv_main["lifecycle"] = json!("paused");
        conv_main["pauseReason"] = json!("user_interrupt");
        conv_main["activeTurnId"] = json!("t_main_cold");
        let stamp = "2026-12-04T00:00:00.000Z";
        let node_id = "n_cold_p0_2";
        let row = json!({
            "version": 1,
            "seq": next_seq,
            "timestamp": stamp,
            "changes": [
                {"id": "conversation:main", "value": conv_main},
                {
                    "id": "conv:main:turn:t_main_cold",
                    "value": {
                        "turnId": "t_main_cold",
                        "conversationId": "main",
                        "requestId": "req_main_cold",
                        "status": "running",
                        "createdAt": stamp
                    }
                },
                {
                    "id": "delegation:del_cold",
                    "value": {
                        "delegationRef": "del_cold",
                        "delegatorConversationId": "main",
                        "delegatorTurnId": "t_main_cold",
                        "targetConversationId": "worker_c",
                        "prompt": "pending-work",
                        "status": "running",
                        "createdAt": stamp
                    }
                },
                {
                    "id": format!("timeline:node:{node_id}"),
                    "value": {"nodeId": node_id, "parent": cur_head, "seq": next_seq, "createdAt": stamp}
                },
                {
                    "id": format!("timeline:branch:{cur_branch}"),
                    "value": {"branchId": cur_branch, "head": node_id, "headSeq": next_seq, "createdAt": stamp}
                }
            ]
        });
        let _ = fs::remove_dir_all(dir.path().join("sessions").join("s-p0-2-cold").join("index"));
        let mut body = existing;
        if !body.ends_with('\n') {
            body.push('\n');
        }
        body.push_str(&serde_json::to_string(&row).unwrap());
        body.push('\n');
        fs::write(&jpath, body).unwrap();

        let main_resumed = Arc::new(Notify::new());
        let main_resumed_p = Arc::clone(&main_resumed);
        let main_release = Arc::new(Notify::new());
        let main_release_p = Arc::clone(&main_release);
        let cold_del_res = Arc::new(Mutex::new(None::<String>));
        let cold_del_res_p = Arc::clone(&cold_del_res);

        let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| {
            let sys = req_sys(&req);
            let msgs = req["payload"]["messages"].as_array().cloned().unwrap_or_default();
            let mr = Arc::clone(&main_resumed_p);
            let mrel = Arc::clone(&main_release_p);
            let cdr = Arc::clone(&cold_del_res_p);
            async move {
                if sys.contains("ROLE_MAIN") {
                    mr.notify_one();
                    mrel.notified().await;
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "main-cold-done",
                        "stop": "stop"
                    })]));
                }
                let has_tool = msgs.iter().any(|m| m["role"] == "tool");
                if !has_tool {
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "tc_cold_cyc",
                            "name": "conversation_delegate",
                            "arguments": r#"{"targetId":"main","prompt":"cold-cycle"}"#
                        }]
                    })]));
                }
                if let Some(t) = msgs.iter().rev().find(|m| m["role"] == "tool") {
                    *cdr.lock().unwrap() = t["content"].as_str().map(str::to_owned);
                }
                Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "worker-cold-done",
                    "stop": "stop"
                })]))
            }
        }));

        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p_main).unwrap(), define_profile(p_worker).unwrap()],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.open_session("s-p0-2-cold").await.unwrap();

        // Resume `main` from cold paused via Case 2 `directive("steer", [msg])` -> MUST re-inject `main -> worker_c`!
        sess.directive(
            "steer",
            vec![DirectiveBehavior::Message("resume-cold".into()).to_json()],
            dir_opts("main"),
        )
        .await
        .unwrap();
        main_resumed.notified().await;

        // Now run `worker_c` calling `conversation_delegate("main")` -> MUST detect `deadlock-detected`!
        sess.submit("try-cycle", Some("worker_c"), None).await.unwrap();
        for _ in 0..150 {
            if cold_del_res.lock().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        let cold_txt = cold_del_res.lock().unwrap().clone().unwrap();
        assert!(
            cold_txt.contains("deadlock-detected"),
            "P0-2 (cold): Case 2 resume after cold open MUST re-inject outbound edge and detect cycle: {cold_txt}"
        );
        main_release.notify_one();
        // Cancel main cleanly since `del_cold` has no real worker turn to settle it
        sess.directive("cancel", vec![], dir_opts("main")).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        sess.close().await;
        srv.close().await;
    }
}
// ============================================================================
// [P0-3] `recover()` Class 4 retains `queued` delegations whose delegator is `paused`
// (with `activeTurnId == del_tid` and `turn.status == "running"`), while still cancelling
// queued delegations whose delegator turn crashed/failed.
// ============================================================================

#[tokio::test]
async fn r_p0_3_recover_class4_preserves_queued_delegation_for_paused_delegator() {
    let dir = TempDir::new().unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/m1");
    p_main.delegation = Some(deleg_opts(vec!["worker"], 3, 5));
    let p_worker = ProfileOptions::new("worker", "Worker", "prov/m1");

    {
        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p_main.clone()).unwrap(), define_profile(p_worker.clone()).unwrap()],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(simple_reply_protocol("ok"));
        let srv = create_agent_server(opts).unwrap();
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("s-p0-3".into());
        let sess = srv.create_session(cs).await.unwrap();

        for cid in ["c_paused", "c_crashed", "target"] {
            let mut co = CreateConversationOptions::new("worker");
            co.conversation_id = Some(cid.into());
            co.parent_id = Some("main".into());
            sess.conversations().create(co).await.unwrap();
        }
        sess.close().await;
        srv.close().await;
    }

    let jpath = dir.path().join("sessions").join("s-p0-3").join("journal.jsonl");
    let existing = fs::read_to_string(&jpath).unwrap();
    let last_line: Value = serde_json::from_str(existing.lines().last().unwrap()).unwrap();
    let next_seq = last_line["seq"].as_u64().unwrap() + 1;
    let mut cur_branch = String::new();
    let mut cur_head = String::new();
    let mut conv_paused = Value::Null;
    let mut conv_crashed = Value::Null;
    for l in existing.lines() {
        let row: Value = serde_json::from_str(l).unwrap();
        for ch in row["changes"].as_array().unwrap() {
            match ch["id"].as_str().unwrap_or_default() {
                "timeline:current" => {
                    cur_branch = ch["value"]["branchId"].as_str().unwrap().to_owned();
                }
                id if id == format!("timeline:branch:{cur_branch}") => {
                    cur_head = ch["value"]["head"].as_str().unwrap().to_owned();
                }
                "conversation:c_paused" => conv_paused = ch["value"].clone(),
                "conversation:c_crashed" => conv_crashed = ch["value"].clone(),
                _ => {}
            }
        }
    }
    conv_paused["lifecycle"] = json!("paused");
    conv_paused["pauseReason"] = json!("user_interrupt");
    conv_paused["activeTurnId"] = json!("t_paused");
    conv_crashed["lifecycle"] = json!("active");
    conv_crashed["activeTurnId"] = json!("t_crashed");

    let node_id = "n_synth_p0_3";
    let stamp = "2026-12-04T00:00:00.000Z";
    let row = json!({
        "version": 1,
        "seq": next_seq,
        "timestamp": stamp,
        "changes": [
            {"id": "conversation:c_paused", "value": conv_paused},
            {"id": "conversation:c_crashed", "value": conv_crashed},
            {
                "id": "conv:c_paused:turn:t_paused",
                "value": {
                    "turnId": "t_paused",
                    "conversationId": "c_paused",
                    "requestId": "req_paused",
                    "status": "running",
                    "createdAt": stamp
                }
            },
            {
                "id": "conv:c_crashed:turn:t_crashed",
                "value": {
                    "turnId": "t_crashed",
                    "conversationId": "c_crashed",
                    "requestId": "req_crashed",
                    "status": "running",
                    "createdAt": stamp
                }
            },
            {
                "id": "delegation:del_keep",
                "value": {
                    "delegationRef": "del_keep",
                    "delegatorConversationId": "c_paused",
                    "delegatorTurnId": "t_paused",
                    "targetConversationId": "target",
                    "prompt": "keep-me",
                    "status": "queued",
                    "createdAt": stamp
                }
            },
            {
                "id": "delegation:del_orphan",
                "value": {
                    "delegationRef": "del_orphan",
                    "delegatorConversationId": "c_crashed",
                    "delegatorTurnId": "t_crashed",
                    "targetConversationId": "target",
                    "prompt": "cancel-me",
                    "status": "queued",
                    "createdAt": stamp
                }
            },
            {
                "id": "conv:target:pending-directive:pd_keep",
                "value": {
                    "conversationId": "target",
                    "requestId": "pd_keep",
                    "control": "followUp",
                    "delegationRef": "del_keep",
                    "behaviors": [{"type": "message", "content": "keep-me"}],
                    "hasMessage": true,
                    "status": "queued",
                    "sequence": 1,
                    "createdAt": stamp
                }
            },
            {
                "id": "conv:target:pending-directive:pd_orphan",
                "value": {
                    "conversationId": "target",
                    "requestId": "pd_orphan",
                    "control": "followUp",
                    "delegationRef": "del_orphan",
                    "behaviors": [{"type": "message", "content": "cancel-me"}],
                    "hasMessage": true,
                    "status": "queued",
                    "sequence": 2,
                    "createdAt": stamp
                }
            },
            {
                "id": format!("timeline:node:{node_id}"),
                "value": {"nodeId": node_id, "parent": cur_head, "seq": next_seq, "createdAt": stamp}
            },
            {
                "id": format!("timeline:branch:{cur_branch}"),
                "value": {"branchId": cur_branch, "head": node_id, "headSeq": next_seq, "createdAt": stamp}
            }
        ]
    });
    let _ = fs::remove_dir_all(dir.path().join("sessions").join("s-p0-3").join("index"));
    let mut file_body = existing;
    if !file_body.ends_with('\n') {
        file_body.push('\n');
    }
    file_body.push_str(&serde_json::to_string(&row).unwrap());
    file_body.push('\n');
    fs::write(&jpath, file_body).unwrap();

    let mut opts = server_opts(
        dir.path(),
        vec![define_profile(p_main).unwrap(), define_profile(p_worker).unwrap()],
        vec![make_provider_two_models()],
    );
    opts.protocol = Some(simple_reply_protocol("target-ran-del-keep"));
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.open_session("s-p0-3").await.unwrap();
    sess.recover().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let lines = read_journal_lines(dir.path(), "s-p0-3");
    let mut del_keep_statuses: Vec<String> = Vec::new();
    let mut del_orphan_statuses: Vec<String> = Vec::new();
    for l in &lines {
        let v: Value = serde_json::from_str(l).unwrap();
        for ch in v["changes"].as_array().unwrap() {
            if ch["id"] == "delegation:del_keep" {
                del_keep_statuses.push(ch["value"]["status"].as_str().unwrap().to_owned());
            }
            if ch["id"] == "delegation:del_orphan" {
                del_orphan_statuses.push(ch["value"]["status"].as_str().unwrap().to_owned());
            }
        }
    }
    assert!(
        !del_keep_statuses.contains(&"cancelled".to_owned()),
        "P0-3: recover() Class 4 MUST NOT cancel queued delegation of paused delegator: {del_keep_statuses:?}"
    );
    assert!(
        del_keep_statuses.contains(&"completed".to_owned())
            || del_keep_statuses.contains(&"running".to_owned()),
        "P0-3: preserved queued delegation should run and complete on target: {del_keep_statuses:?}"
    );
    assert_eq!(
        del_orphan_statuses.last().map(String::as_str),
        Some("cancelled"),
        "P0-3: crashed active delegator's queued delegation MUST still be cancelled: {del_orphan_statuses:?}"
    );

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// [P0-4] `paused(implementation-drift)` carrying pending HITL (unexpired or offline-expired)
// closes cleanly across ALL paths: `recover()`, `resume()`, `submit()`, and
// `interrupt([msg] | [], cancel_running_tools=true)` without writing `user` after unpaired `toolCalls`!
// ============================================================================

async fn create_drifted_paused_ask_user_session(
    dir: &Path,
    sid: &str,
    ask_timeout_ms: u64,
) -> String {
    let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |_req: Value| async move {
        Ok(stream_events(vec![json!({
            "type": "result",
            "text": "",
            "stop": "tools",
            "toolCalls": [{
                "id": "tc_ask_1",
                "name": "ask_user",
                "arguments": r#"{"question":"Approve?"}"#
            }]
        })]))
    }));
    let mut p = ProfileOptions::new("main", "Main", "prov/m1");
    p.human_interaction = Some(hitl_ask_opts(ask_timeout_ms));
    let mut opts = server_opts(
        dir,
        vec![define_profile(p).unwrap()],
        vec![make_provider_two_models()],
    );
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some(sid.into());
    let sess = srv.create_session(cs).await.unwrap();
    sess.submit("trigger-ask", None, None).await.unwrap();

    let mut iid = String::new();
    for _ in 0..100 {
        let pend = sess.interactions().list_pending(Some("main")).unwrap();
        if let Some(first) = pend.first() {
            iid = first["interactionId"].as_str().unwrap().to_owned();
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(!iid.is_empty(), "ask_user pending interaction should exist");

    // Snapshot pre-close crashed journal while pending HITL is durably on disk!
    let src_dir = dir.join("sessions").join(sid);
    let backup_dir = dir.join(format!("backup-{sid}"));
    fs::create_dir_all(&backup_dir).unwrap();
    fs::copy(src_dir.join("journal.jsonl"), backup_dir.join("journal.jsonl")).unwrap();
    sess.close().await;
    srv.close().await;
    let _ = fs::remove_dir_all(src_dir.join("index"));
    fs::copy(backup_dir.join("journal.jsonl"), src_dir.join("journal.jsonl")).unwrap();

    // Open with drifted surface & `recover()` -> parks in `paused(implementation-drift)` with live HITL!
    let mut drifted_prov = make_provider_two_models();
    drifted_prov["baseUrl"] = json!("https://drifted.example.test/v1");
    let mut p_d = ProfileOptions::new("main", "Main", "prov/m1");
    p_d.human_interaction = Some(hitl_ask_opts(ask_timeout_ms));
    let srv_d = create_agent_server(server_opts(
        dir,
        vec![define_profile(p_d).unwrap()],
        vec![drifted_prov],
    ))
    .unwrap();
    let sess_d = srv_d.open_session(sid).await.unwrap();
    assert_eq!(sess_d.implementation_info().unwrap()["compatible"], json!(false));
    sess_d.recover().await.unwrap();
    let rec = sess_d.conversation("main").unwrap().record().unwrap();
    assert_eq!(rec["lifecycle"], json!("paused"));
    assert_eq!(rec["pauseReason"], json!("implementation-drift"));
    assert_eq!(sess_d.interactions().list_pending(Some("main")).unwrap().len(), 1);
    sess_d.close().await;
    srv_d.close().await;
    iid
}

fn assert_strict_tool_pairing(messages: &[Value]) {
    for (i, m) in messages.iter().enumerate() {
        if m["role"] == "assistant"
            && let Some(tcs) = m["toolCalls"].as_array()
            && !tcs.is_empty()
        {
            let expected: Vec<&str> = tcs
                .iter()
                .filter_map(|tc| tc["callRef"].as_str())
                .collect();
            let mut seen = Vec::new();
            for next in &messages[i + 1..] {
                if next["role"] == "tool" {
                    if let Some(cr) = next["callRef"].as_str() {
                        seen.push(cr);
                    }
                    if seen.len() == expected.len() {
                        break;
                    }
                } else {
                    panic!(
                        "P0-4 VIOLATION: found role={:?} immediately after unpaired assistant(toolCalls) at idx {}: {:?}",
                        next["role"], i, messages
                    );
                }
            }
            assert_eq!(
                seen.len(),
                expected.len(),
                "unpaired assistant(toolCalls) at idx {i}: {messages:?}"
            );
        }
    }
}

#[tokio::test]
async fn r_p0_4_drifted_paused_hitl_all_recovery_and_directive_paths() {
    // --- Path A: `recover()` with UNEXPIRED HITL on `paused(implementation-drift)` ---
    {
        let dir = TempDir::new().unwrap();
        let iid = create_drifted_paused_ask_user_session(dir.path(), "s-p0-4-a", 60_000).await;
        let mut p = ProfileOptions::new("main", "Main", "prov/m1");
        p.human_interaction = Some(hitl_ask_opts(60_000));
        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(simple_reply_protocol("recovered-live-ok"));
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.open_session("s-p0-4-a").await.unwrap();
        assert_eq!(sess.implementation_info().unwrap()["compatible"], json!(true));
        sess.recover().await.unwrap();
        let rec_active = sess.conversation("main").unwrap().record().unwrap();
        assert_eq!(
            rec_active["lifecycle"],
            json!("active"),
            "Path A MUST thaw to active"
        );
        assert!(rec_active.get("pauseReason").is_none());
        sess.interactions()
            .resolve(&iid, json!({"answer": "yes-go"}))
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let msgs = sess.messages(Some("main")).unwrap();
        assert_strict_tool_pairing(&msgs);
        assert_eq!(msgs.last().unwrap()["content"], json!("recovered-live-ok"));
        sess.close().await;
        srv.close().await;
    }

    // --- Path B: `recover()` with OFFLINE-EXPIRED HITL on `paused(implementation-drift)` ---
    {
        let dir = TempDir::new().unwrap();
        let _iid = create_drifted_paused_ask_user_session(dir.path(), "s-p0-4-b", 600).await;
        tokio::time::sleep(Duration::from_millis(750)).await;
        let mut p = ProfileOptions::new("main", "Main", "prov/m1");
        p.human_interaction = Some(hitl_ask_opts(600));
        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(simple_reply_protocol("recovered-expired-ok"));
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.open_session("s-p0-4-b").await.unwrap();
        sess.recover().await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let msgs = sess.messages(Some("main")).unwrap();
        assert_strict_tool_pairing(&msgs);
        assert_eq!(msgs.last().unwrap()["content"], json!("recovered-expired-ok"));
        assert!(sess.interactions().list_pending(Some("main")).unwrap().is_empty());
        sess.close().await;
        srv.close().await;
    }

    // --- Path C: `Session::resume()` directly (unexpired HITL) without calling `recover()` ---
    {
        let dir = TempDir::new().unwrap();
        let iid = create_drifted_paused_ask_user_session(dir.path(), "s-p0-4-c", 60_000).await;
        let mut p = ProfileOptions::new("main", "Main", "prov/m1");
        p.human_interaction = Some(hitl_ask_opts(60_000));
        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(simple_reply_protocol("resumed-live-ok"));
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.open_session("s-p0-4-c").await.unwrap();
        sess.resume(Some("main")).await.unwrap();
        sess.interactions()
            .resolve(&iid, json!({"answer": "approved"}))
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let msgs = sess.messages(Some("main")).unwrap();
        assert_strict_tool_pairing(&msgs);
        assert_eq!(msgs.last().unwrap()["content"], json!("resumed-live-ok"));
        sess.close().await;
        srv.close().await;
    }

    // --- Path D1: `submit("after-hitl")` directly on `paused(implementation-drift)` with live HITL ---
    {
        let dir = TempDir::new().unwrap();
        let iid = create_drifted_paused_ask_user_session(dir.path(), "s-p0-4-d1", 60_000).await;
        let mut p = ProfileOptions::new("main", "Main", "prov/m1");
        p.human_interaction = Some(hitl_ask_opts(60_000));
        let call_n = Arc::new(AtomicUsize::new(0));
        let call_n_p = Arc::clone(&call_n);
        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(Arc::new(FnProtocol(move |_req: Value| {
            let n = call_n_p.fetch_add(1, Ordering::SeqCst);
            async move {
                Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": format!("reply-{n}"),
                    "stop": "stop"
                })]))
            }
        })));
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.open_session("s-p0-4-d1").await.unwrap();
        sess.submit("after-hitl", Some("main"), None).await.unwrap();
        // MUST NOT have written `user` right after unpaired `assistant(toolCalls)`!
        let msgs_mid = sess.messages(Some("main")).unwrap();
        assert_eq!(
            msgs_mid.last().unwrap()["role"],
            json!("assistant"),
            "submit() on paused live HITL MUST queue pending-directive instead of appending user after unpaired toolCall: {msgs_mid:?}"
        );
        sess.interactions()
            .resolve(&iid, json!({"answer": "ok"}))
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let msgs_end = sess.messages(Some("main")).unwrap();
        assert_strict_tool_pairing(&msgs_end);
        assert!(
            msgs_end
                .iter()
                .any(|m| m["role"] == "user" && m["content"] == "after-hitl")
        );
        assert_eq!(msgs_end.last().unwrap()["content"], json!("reply-1"));
        sess.close().await;
        srv.close().await;
    }

    // --- Path D2: `interrupt([msg], cancel_running_tools=true)` on `paused(implementation-drift)` with live HITL ---
    {
        let dir = TempDir::new().unwrap();
        let _iid = create_drifted_paused_ask_user_session(dir.path(), "s-p0-4-d2", 60_000).await;
        let mut p = ProfileOptions::new("main", "Main", "prov/m1");
        p.human_interaction = Some(hitl_ask_opts(60_000));
        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(simple_reply_protocol("override-done"));
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.open_session("s-p0-4-d2").await.unwrap();
        let mut dopts = dir_opts("main");
        dopts.cancel_running_tools = true;
        sess.directive(
            "interrupt",
            vec![DirectiveBehavior::Message("override-msg".into()).to_json()],
            dopts,
        )
        .await
        .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert!(
            sess.interactions().list_pending(Some("main")).unwrap().is_empty(),
            "cancel_running_tools=true MUST cancel pending HITL with zero orphans"
        );
        let msgs = sess.messages(Some("main")).unwrap();
        assert_strict_tool_pairing(&msgs);
        assert_eq!(msgs.last().unwrap()["content"], json!("override-done"));
        sess.close().await;
        srv.close().await;
    }

    // --- Path D3: empty `interrupt([], cancel_running_tools=true)` on `paused(implementation-drift)` ---
    {
        let dir = TempDir::new().unwrap();
        let _iid = create_drifted_paused_ask_user_session(dir.path(), "s-p0-4-d3", 60_000).await;
        let mut p = ProfileOptions::new("main", "Main", "prov/m1");
        p.human_interaction = Some(hitl_ask_opts(60_000));
        let srv = create_agent_server(server_opts(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![make_provider_two_models()],
        ))
        .unwrap();
        let sess = srv.open_session("s-p0-4-d3").await.unwrap();
        let mut dopts = dir_opts("main");
        dopts.cancel_running_tools = true;
        sess.directive("interrupt", vec![], dopts).await.unwrap();
        let rec_d3 = sess.conversation("main").unwrap().record().unwrap();
        assert_eq!(rec_d3["lifecycle"], json!("paused"));
        assert_eq!(
            rec_d3["pauseReason"],
            json!("user_interrupt"),
            "R2-P1-1: empty interrupt([]) on paused(implementation-drift) MUST convert pauseReason to user_interrupt"
        );
        assert!(rec_d3.get("pauseNote").is_none());
        assert!(
            sess.interactions().list_pending(Some("main")).unwrap().is_empty(),
            "empty interrupt(cancel_running_tools=true) MUST cancel pending HITL"
        );
        let msgs = sess.messages(Some("main")).unwrap();
        assert_strict_tool_pairing(&msgs);
        sess.close().await;
        srv.close().await;
    }
}
// ============================================================================
// [P1-1, P1-2, P1-3, P1-4, P1-5, P1-6, P1-7, P2-1, P2-2] Comprehensive Regressions
// ============================================================================

#[tokio::test]
async fn r_p1_1_reclaim_steer_and_memory_queue() {
    // --- [P1-1] `interrupt(reclaimQueuedInputs: true)` reclaims queued `steer` & clears memory `steer_queue` ---
    {
        let dir = TempDir::new().unwrap();
        let tool_entered = Arc::new(Notify::new());
        let tool_entered_t = Arc::clone(&tool_entered);
        let slow_tool = define_tool(ToolOptions::new(
            "slow_t",
            "slow",
            json!({"type": "object", "properties": {}}),
            Arc::new(move |_args, mut ctx| {
                let te = Arc::clone(&tool_entered_t);
                Box::pin(async move {
                    te.notify_one();
                    let _ = ctx.cancel.changed().await;
                    Ok(json!({"cancelled": true}))
                })
            }),
        ))
        .unwrap();

        let seen_msgs = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_msgs_p = Arc::clone(&seen_msgs);
        let step = Arc::new(AtomicUsize::new(0));
        let step_p = Arc::clone(&step);
        let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| {
            let s = step_p.fetch_add(1, Ordering::SeqCst);
            let seen = Arc::clone(&seen_msgs_p);
            async move {
                if s == 0 {
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "tc1", "name": "slow_t", "arguments": "{}"}]
                    })]));
                }
                for m in req["payload"]["messages"].as_array().unwrap() {
                    if m["role"] == "user"
                        && let Some(c) = m["content"].as_str()
                    {
                        seen.lock().unwrap().push(c.to_owned());
                    }
                }
                Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "final-winner",
                    "stop": "stop"
                })]))
            }
        }));

        let mut p = ProfileOptions::new("main", "Main", "prov/m1");
        p.tools = vec!["slow_t".into()];
        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![make_provider_two_models()],
        );
        opts.registered_tools = vec![slow_tool];
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("initial", None, None).await.unwrap();
        tool_entered.notified().await;

        sess.directive(
            "steer",
            vec![DirectiveBehavior::Message("stale-steer".into()).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
        sess.directive(
            "followUp",
            vec![DirectiveBehavior::Message("stale-followup".into()).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();

        let mut iopts = DirectiveOptions::new();
        iopts.cancel_running_tools = true;
        iopts.reclaim_queued_inputs = Some(true);
        sess.directive(
            "interrupt",
            vec![DirectiveBehavior::Message("winner-msg".into()).to_json()],
            iopts,
        )
        .await
        .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let delivered = seen_msgs.lock().unwrap().clone();
        assert!(delivered.contains(&"winner-msg".to_owned()), "winner must run: {delivered:?}");
        assert!(
            !delivered.contains(&"stale-steer".to_owned()),
            "P1-1: stale steer MUST be reclaimed from disk AND driver memory queue: {delivered:?}"
        );
        assert!(
            !delivered.contains(&"stale-followup".to_owned()),
            "P1-1: stale followUp MUST be reclaimed: {delivered:?}"
        );
        sess.close().await;
        srv.close().await;
    }
}
#[tokio::test]
async fn r_p1_2_sideband_explicit_model_and_effort_overrides() {
    // --- [P1-2] `sideband` explicit `model` / `effort` override & inheritance ---
    {
        let dir = TempDir::new().unwrap();
        let captured_efforts = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
        let captured_efforts_p = Arc::clone(&captured_efforts);
        let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| {
            let eff = req["payload"]
                .get("reasoningEffort")
                .and_then(Value::as_str)
                .map(str::to_owned);
            captured_efforts_p.lock().unwrap().push(eff);
            async move {
                Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "sideband-ok",
                    "stop": "stop"
                })]))
            }
        }));

        let fallback_calls = Arc::new(AtomicUsize::new(0));
        let fallback_calls_cb = Arc::clone(&fallback_calls);
        {
            let mut p = ProfileOptions::new("main", "Main", "prov/m1");
            p.models.allowed = Some(vec![
                "prov/m1".into(),
                "prov/m2".into(),
                "prov/no_effort".into(),
            ]);
            p.models.default_effort = Some("high".into());
            let mut opts = server_opts(
                dir.path(),
                vec![define_profile(p.clone()).unwrap()],
                vec![make_provider_two_models()],
            )
            .with_binding_fallback(BindingFallbackPolicy::custom(move |ctx| {
                if ctx.phase == solaris_agent::BindingFallbackPhase::Execution {
                    fallback_calls_cb.fetch_add(1, Ordering::SeqCst);
                }
                BindingFallbackDecision::fallback()
            }));
            opts.protocol = Some(Arc::clone(&proto));
            let srv = create_agent_server(opts).unwrap();
            let mut cs = CreateSessionOptions::new("main");
            cs.session_id = Some("s-p1-2".into());
            let sess = srv.create_session(cs).await.unwrap();
            sess.submit("hi", None, None).await.unwrap();
            sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

            // Shrink `prov/m1`'s `reasoningEfforts` from `["low", "high"]` to `["low"]` via `update_surface`.
            // Note: `update_surface` succeeds under our policy and leaves persisted `activeBinding.effort = "high"`
            // on disk (zero disk mutation until next write boundary), keeping `compatible == true`!
            let mut prov_shrunk = make_provider_two_models();
            prov_shrunk["models"][0]["reasoningEfforts"] = json!(["low"]);
            let mut p_next = p.clone();
            p_next.models.default_effort = Some("low".into());
            let mut patch = UpdateSurfacePatch::new();
            patch.providers = Some(vec![prov_shrunk]);
            patch.profiles = Some(vec![define_profile(p_next).unwrap()]);
            srv.update_surface(patch).await.unwrap();

            // Baseline: `implementation_info()` on a live handle evaluates in `Execution` phase
            // (P1-2 live-vs-cold fidelity), invoking fallback once for persisted stale `"high"`.
            let base_impl_calls = {
                fallback_calls.store(0, Ordering::SeqCst);
                let info = sess.implementation_info().unwrap();
                assert_eq!(info["compatible"], json!(true));
                fallback_calls.load(Ordering::SeqCst)
            };
            assert_eq!(base_impl_calls, 1, "live handle compatibility check runs in Execution phase");

            captured_efforts.lock().unwrap().clear();
            fallback_calls.store(0, Ordering::SeqCst);

            // 1) Explicit `model: Some("prov/no_effort")`, `effort: None` -> MUST skip fallback on stale `"high"`
            //    inside `run_sideband` (0 extra fallback calls beyond `ensure_compatible()`!) and
            //    silently clear incompatible inherited `"high"` to `None`!
            let mut sb1 = SidebandOptions::new("probe-explicit-model");
            sb1.model = Some("prov/no_effort".into());
            let r1 = sess
                .conversation("main")
                .unwrap()
                .sideband(sb1)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(r1["text"], json!("sideband-ok"));
            assert_eq!(captured_efforts.lock().unwrap().last().cloned().flatten(), None);
            assert_eq!(
                fallback_calls.load(Ordering::SeqCst),
                base_impl_calls,
                "P1-2: explicit opts.model MUST skip resolve_binding_with_fallback inside run_sideband"
            );

            // 2) `model: None`, explicit `effort: Some("low")` -> MUST NOT trigger EffortUnsupported on stale `"high"`!
            fallback_calls.store(0, Ordering::SeqCst);
            let mut sb2 = SidebandOptions::new("probe-explicit-effort");
            sb2.effort = Some("low".into());
            let r2 = sess
                .conversation("main")
                .unwrap()
                .sideband(sb2)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(r2["text"], json!("sideband-ok"));
            assert_eq!(
                captured_efforts.lock().unwrap().last().cloned().flatten(),
                Some("low".into())
            );
            assert_eq!(
                fallback_calls.load(Ordering::SeqCst),
                base_impl_calls,
                "P1-2: explicit opts.effort MUST NOT trigger EffortUnsupported fallback on overridden old effort"
            );

            // 3) `model: None`, explicit invalid `effort: Some("high")` -> MUST fail strictly `400 effort-not-allowed`!
            let mut sb3 = SidebandOptions::new("probe-bad-effort");
            sb3.effort = Some("high".into());
            let err3 = sess
                .conversation("main")
                .unwrap()
                .sideband(sb3)
                .await
                .unwrap_err();
            assert_eq!(err3.status, 400);
            assert_eq!(err3.code, "effort-not-allowed");

            // 4) `model: None`, `effort: None` -> DOES invoke fallback cleanly inside run_sideband -> resolves `"low"`!
            fallback_calls.store(0, Ordering::SeqCst);
            let sb4 = SidebandOptions::new("probe-inherited-fallback");
            let r4 = sess
                .conversation("main")
                .unwrap()
                .sideband(sb4)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(r4["text"], json!("sideband-ok"));
            assert_eq!(
                captured_efforts.lock().unwrap().last().cloned().flatten(),
                Some("low".into())
            );
            assert_eq!(
                fallback_calls.load(Ordering::SeqCst),
                base_impl_calls + 1,
                "omitted model & effort SHOULD invoke binding_fallback inside run_sideband (+1 over ensure_compatible)"
            );

            sess.close().await;
            srv.close().await;
        }
    }
}

#[tokio::test]
async fn r_p1_3_cold_drift_invalid_custom_fails_closed() {
    // --- [P1-3] Cold-drifted session + invalid `Custom` fallback callback ALWAYS fails closed on `update_surface` ---
    {
        let dir = TempDir::new().unwrap();
        {
            let mut p = ProfileOptions::new("main", "Main", "prov/m1");
            p.models.allowed = Some(vec!["prov/m1".into(), "prov/m2".into()]);
            let srv = create_agent_server(server_opts(
                dir.path(),
                vec![define_profile(p).unwrap()],
                vec![make_provider_two_models()],
            ))
            .unwrap();
            let mut cs = CreateSessionOptions::new("main");
            cs.session_id = Some("s-p1-3".into());
            let sess = srv.create_session(cs).await.unwrap();
            sess.close().await;
            srv.close().await;
        }
        {
            let mut p = ProfileOptions::new("main", "Main", "prov/m2");
            p.models.allowed = Some(vec!["prov/m2".into(), "prov/no_effort".into()]);
            let srv = create_agent_server(
                server_opts(
                    dir.path(),
                    vec![define_profile(p).unwrap()],
                    vec![make_provider_m2_only()],
                )
                .with_binding_fallback(BindingFallbackPolicy::custom(|_ctx| {
                    BindingFallbackDecision::fallback().with_model("prov/does-not-exist")
                })),
            )
            .unwrap();
            let sess = srv.open_session("s-p1-3").await.unwrap();
            assert_eq!(sess.implementation_info().unwrap()["compatible"], json!(false));

            let mut p_shrunk = ProfileOptions::new("main", "Main", "prov/m2");
            p_shrunk.models.allowed = Some(vec!["prov/m2".into()]);
            let mut patch = UpdateSurfacePatch::new();
            patch.profiles = Some(vec![define_profile(p_shrunk).unwrap()]);
            let err = srv.update_surface(patch).await.err().unwrap();
            assert_eq!(err.status, 400);
            assert_eq!(
                err.code, "invalid-fallback-binding",
                "P1-3: cold-drifted session MUST fail closed on invalid Custom callback"
            );
            sess.close().await;
            srv.close().await;
        }
    }
}

#[tokio::test]
async fn r_p1_4_delegate_validation_order() {
    // --- [P1-4] `conversation_delegate` validation order: `target-paused` > `invalid-input` > `deadlock-detected` ---
    {
        let dir = TempDir::new().unwrap();
        let results = Arc::new(Mutex::new(Vec::<String>::new()));
        let results_p = Arc::clone(&results);
        let p_step = Arc::new(AtomicUsize::new(0));
        let p_step_p = Arc::clone(&p_step);
        let worker_paused_ready = Arc::new(Notify::new());
        let worker_paused_ready_p = Arc::clone(&worker_paused_ready);
        let worker_cycle_ready = Arc::new(Notify::new());
        let worker_cycle_ready_p = Arc::clone(&worker_cycle_ready);
        let release_cycle = Arc::new(Notify::new());
        let release_cycle_p = Arc::clone(&release_cycle);
        let cycle_tool_res = Arc::new(Mutex::new(None::<String>));
        let cycle_tool_res_p = Arc::clone(&cycle_tool_res);

        let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| {
            let sys = req_sys(&req);
            let msgs = req["payload"]["messages"].as_array().cloned().unwrap_or_default();
            let results = Arc::clone(&results_p);
            let p_step = Arc::clone(&p_step_p);
            let wp = Arc::clone(&worker_paused_ready_p);
            let wc = Arc::clone(&worker_cycle_ready_p);
            let rc = Arc::clone(&release_cycle_p);
            let ctr = Arc::clone(&cycle_tool_res_p);
            async move {
                if sys.contains("ROLE_MAIN") {
                    let s = p_step.fetch_add(1, Ordering::SeqCst);
                    if s == 0 {
                        return Ok(stream_events(vec![json!({
                            "type": "result",
                            "text": "",
                            "stop": "tools",
                            "toolCalls": [
                                {
                                    "id": "tc_p1",
                                    "name": "conversation_delegate",
                                    "arguments": r#"{"targetId":"w_paused","prompt":"go","artifactRefs":["bad-ref"]}"#
                                },
                                {
                                    "id": "tc_p2",
                                    "name": "conversation_delegate",
                                    "arguments": r#"{"targetId":"w_paused","prompt":"go","artifactRefs":[123]}"#
                                },
                                {
                                    "id": "tc_p3",
                                    "name": "conversation_delegate",
                                    "arguments": r#"{"targetId":"w_cycle","prompt":"start-cycle"}"#
                                }
                            ]
                        })]));
                    }
                    for m in &msgs {
                        if m["role"] == "tool"
                            && let Some(c) = m["content"].as_str()
                        {
                            results.lock().unwrap().push(c.to_owned());
                        }
                    }
                    rc.notified().await;
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "main-done",
                        "stop": "stop"
                    })]));
                }
                if sys.contains("ROLE_PAUSED") {
                    wp.notify_one();
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "pausing-now",
                        "stop": "stop"
                    })]));
                }
                let has_tool = msgs.iter().any(|m| m["role"] == "tool");
                if !has_tool {
                    wc.notify_one();
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "tc_c1",
                            "name": "conversation_delegate",
                            "arguments": r#"{"targetId":"main","prompt":"back","artifactRefs":["bad-ref"]}"#
                        }]
                    })]));
                }
                if let Some(t) = msgs.iter().rev().find(|m| m["role"] == "tool") {
                    *ctr.lock().unwrap() = t["content"].as_str().map(str::to_owned);
                }
                rc.notify_one();
                Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "cycle-worker-done",
                    "stop": "stop"
                })]))
            }
        }));

        let mut p_main = ProfileOptions::new("main", "ROLE_MAIN", "prov/m1");
        p_main.delegation = Some(deleg_opts(vec!["w_paused", "w_cycle"], 3, 4));
        let mut p_wp = ProfileOptions::new("w_paused", "ROLE_PAUSED", "prov/m1");
        p_wp.on_before_settle = Some(Arc::new(|_ctx| {
            Box::pin(async { Ok(SettleDecision::Pause { reason: Some("hold".into()) }) })
        }));
        let mut p_wc = ProfileOptions::new("w_cycle", "ROLE_CYCLE", "prov/m1");
        p_wc.delegation = Some(deleg_opts(vec![], 1, 2));
        let mut opts = server_opts(
            dir.path(),
            vec![
                define_profile(p_main).unwrap(),
                define_profile(p_wp).unwrap(),
                define_profile(p_wc).unwrap(),
            ],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        let mut c1 = CreateConversationOptions::new("w_paused");
        c1.conversation_id = Some("w_paused".into());
        c1.parent_id = Some("main".into());
        sess.conversations().create(c1).await.unwrap();
        let mut c2 = CreateConversationOptions::new("w_cycle");
        c2.conversation_id = Some("w_cycle".into());
        c2.parent_id = Some("main".into());
        sess.conversations().create(c2).await.unwrap();

        sess.submit("pause-me", Some("w_paused"), None).await.unwrap();
        worker_paused_ready.notified().await;
        for _ in 0..100 {
            if sess.conversation("w_paused").unwrap().record().unwrap()["lifecycle"] == "paused" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(
            sess.conversation("w_paused").unwrap().record().unwrap()["lifecycle"],
            json!("paused")
        );

        sess.submit("test-order", Some("main"), None).await.unwrap();
        worker_cycle_ready.notified().await;
        for _ in 0..200 {
            if cycle_tool_res.lock().unwrap().is_some()
                && sess.conversation("main").unwrap().record().unwrap()["lifecycle"] == "idle"
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        let rlist = results.lock().unwrap().clone();
        assert!(
            rlist.iter().any(|s| s.contains("target-paused")),
            "P1-4: paused target + invalid artifactRef MUST report `target-paused` before `invalid-input`: {rlist:?}"
        );
        assert!(
            rlist.iter().any(|s| s.contains("invalid-arguments")),
            "P1-4: non-string artifactRefs element MUST report `invalid-arguments`: {rlist:?}"
        );
        let cyc_res = cycle_tool_res.lock().unwrap().clone().unwrap();
        assert!(
            cyc_res.contains("invalid-input") && !cyc_res.contains("deadlock-detected"),
            "P1-4: invalid artifactRef format MUST report `invalid-input` BEFORE `deadlock-detected`: {cyc_res}"
        );

        sess.close().await;
        srv.close().await;
    }
}
#[tokio::test]
async fn r_p1_5_6_7_reparent_chunked_budget_and_reserved_namespace() {
    // --- [P1-5] `reparent()` returns `409 invalid-reparent` on already-closed target/new_parent ---
    // --- [P1-7] `is_reserved_tool_name` blocks `conversation_*` across all entry points ---
    // --- [P1-6] Every chunked close JSONL row strictly `<= 524_288` B & Batch 1 resets foreground ---
    {
        assert!(is_reserved_tool_name("conversation_custom_future"));
        assert!(is_reserved_tool_name("conversation_delegate"));
        assert!(!is_reserved_tool_name("custom_tool"));

        let err_dt = define_tool(ToolOptions::new(
            "conversation_custom_x",
            "desc",
            json!({"type": "object", "properties": {}}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
        ))
        .err()
        .unwrap();
        assert_eq!(err_dt.code, "reserved-tool-name");

        let mut bad_prof = ProfileOptions::new("bad", "Bad", "prov/m1");
        bad_prof.tools = vec!["conversation_custom_x".into()];
        assert_eq!(define_profile(bad_prof).err().unwrap().code, "invalid-profile");

        let dir = TempDir::new().unwrap();
        let mut p_main = ProfileOptions::new("main", "Main", "prov/m1");
        p_main.delegation = Some(deleg_opts(vec!["worker"], 4, 300));
        let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/m1");
        p_worker.delegation = Some(deleg_opts(vec!["worker"], 3, 300));
        let srv = create_agent_server(server_opts(
            dir.path(),
            vec![define_profile(p_main).unwrap(), define_profile(p_worker).unwrap()],
            vec![make_provider_two_models()],
        ))
        .unwrap();
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("s-p1-567".into());
        let sess = srv.create_session(cs).await.unwrap();

        let err_ov = sess
            .set_overrides(
                SessionOverridesPatch::new()
                    .with_tool("conversation_custom_x", ToolOverrideState::Disabled),
                OverrideScope::Memory,
            )
            .await
            .unwrap_err();
        assert_eq!(err_ov.code, "invalid-override");

        let mut bad_tp = CreateConversationOptions::new("worker");
        bad_tp.parent_id = Some("main".into());
        bad_tp.tool_pool = Some(ConversationToolPool::Locked {
            tools: vec!["conversation_custom_x".into()],
        });
        assert_eq!(
            sess.conversations().create(bad_tp).await.unwrap_err().code,
            "invalid-profile"
        );

        let mut c_a = CreateConversationOptions::new("worker");
        c_a.conversation_id = Some("c_a".into());
        c_a.parent_id = Some("main".into());
        sess.conversations().create(c_a).await.unwrap();
        let mut c_b = CreateConversationOptions::new("worker");
        c_b.conversation_id = Some("c_b".into());
        c_b.parent_id = Some("main".into());
        sess.conversations().create(c_b).await.unwrap();
        sess.conversations().terminate("c_a").await.unwrap();

        let e_src = sess.conversations().reparent("c_a", "c_b").await.unwrap_err();
        assert_eq!(e_src.status, 409);
        assert_eq!(e_src.code, "invalid-reparent");
        let e_dst = sess.conversations().reparent("c_b", "c_a").await.unwrap_err();
        assert_eq!(e_dst.status, 409);
        assert_eq!(e_dst.code, "invalid-reparent");

        // P1-6: Wide subtree (> 600 KiB of Phase 1 close seals) with foreground on a leaf!
        let mut c_wide = CreateConversationOptions::new("worker");
        c_wide.conversation_id = Some("wide_root".into());
        c_wide.parent_id = Some("main".into());
        sess.conversations().create(c_wide).await.unwrap();
        let pad = "m".repeat(5_000);
        for i in 0..120 {
            let mut ch = CreateConversationOptions::new("worker");
            ch.conversation_id = Some(format!("wide_leaf_{i:03}"));
            ch.parent_id = Some("wide_root".into());
            ch.metadata = Some(json!({"pad": pad}));
            sess.conversations().create(ch).await.unwrap();
        }
        sess.conversations().set_foreground("wide_leaf_119").await.unwrap();
        let lines_before = read_journal_lines(dir.path(), "s-p1-567").len();
        sess.conversations().terminate("wide_root").await.unwrap();
        let lines_after = read_journal_lines(dir.path(), "s-p1-567");
        let close_rows = &lines_after[lines_before..];
        assert!(
            close_rows.len() >= 2,
            "wide subtree > 512 KiB MUST span multiple chunks, got {}",
            close_rows.len()
        );
        for (idx, row_str) in close_rows.iter().enumerate() {
            assert!(
                row_str.len() <= 524_288,
                "P1-6: chunk {idx} exceeded 524_288 bytes (got {} bytes)",
                row_str.len()
            );
        }
        let batch1: Value = serde_json::from_str(&close_rows[0]).unwrap();
        let b1_changes = batch1["changes"].as_array().unwrap();
        assert!(
            b1_changes
                .iter()
                .any(|c| c["id"] == "conversation:wide_root" && c["value"]["lifecycle"] == "closed"),
            "P1-6: Batch 1 MUST seal target root"
        );
        assert!(
            b1_changes.iter().any(|c| c["id"] == "session:meta"
                && c["value"]["foregroundConversationId"] == "main"),
            "P1-6: Batch 1 MUST reset foregroundConversationId to root even on wide subtrees"
        );
        sess.close().await;
        srv.close().await;
    }
}
#[tokio::test]
async fn r_p2_1_2_send_if_active_and_cancel_clears_memory_queues() {
    // --- [P2-1] `conversation_send(autoWake: false)` wakes active peer (`woke: true`) without waking `idle` (`woke: false`) ---
    {
        let dir = TempDir::new().unwrap();
        let active_peer_in_tool = Arc::new(Notify::new());
        let active_peer_in_tool_t = Arc::clone(&active_peer_in_tool);
        let release_peer_tool = Arc::new(Notify::new());
        let release_peer_tool_t = Arc::clone(&release_peer_tool);
        let hold_tool = define_tool(ToolOptions::new(
            "hold_peer",
            "hold",
            json!({"type": "object", "properties": {}}),
            Arc::new(move |_a, _c| {
                let n = Arc::clone(&active_peer_in_tool_t);
                let r = Arc::clone(&release_peer_tool_t);
                Box::pin(async move {
                    n.notify_one();
                    r.notified().await;
                    Ok(json!({"held": true}))
                })
            }),
        ))
        .unwrap();

        let send_receipts = Arc::new(Mutex::new(BTreeMap::<String, Value>::new()));
        let send_receipts_p = Arc::clone(&send_receipts);
        let active_saw_inbox = Arc::new(AtomicBool::new(false));
        let active_saw_inbox_p = Arc::clone(&active_saw_inbox);
        let rel_peer_p = Arc::clone(&release_peer_tool);

        let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| {
            let sys = req_sys(&req);
            let msgs = req["payload"]["messages"].as_array().cloned().unwrap_or_default();
            let send_receipts = Arc::clone(&send_receipts_p);
            let active_saw_inbox = Arc::clone(&active_saw_inbox_p);
            let rel_peer = Arc::clone(&rel_peer_p);
            async move {
                if sys.contains("ROLE_ACTIVE_PEER") {
                    let has_tool = msgs.iter().any(|m| m["role"] == "tool");
                    if !has_tool {
                        return Ok(stream_events(vec![json!({
                            "type": "result",
                            "text": "",
                            "stop": "tools",
                            "toolCalls": [{"id": "tc_h", "name": "hold_peer", "arguments": "{}"}]
                        })]));
                    }
                    if msgs.iter().any(|m| {
                        m["role"] == "event"
                            && m["event"] == "conversation_inbox_delivery"
                            && m["content"].as_str().is_some_and(|s| s.contains("ping-active"))
                    }) {
                        active_saw_inbox.store(true, Ordering::SeqCst);
                    }
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "active-peer-done",
                        "stop": "stop"
                    })]));
                }
                if sys.contains("ROLE_SENDER") {
                    let has_tool = msgs.iter().any(|m| m["role"] == "tool");
                    if !has_tool {
                        return Ok(stream_events(vec![json!({
                            "type": "result",
                            "text": "",
                            "stop": "tools",
                            "toolCalls": [
                                {
                                    "id": "tc_s_act",
                                    "name": "conversation_send",
                                    "arguments": r#"{"targetId":"peer_active","content":"ping-active","autoWake":false}"#
                                },
                                {
                                    "id": "tc_s_idle",
                                    "name": "conversation_send",
                                    "arguments": r#"{"targetId":"peer_idle","content":"ping-idle","autoWake":false}"#
                                }
                            ]
                        })]));
                    }
                    for m in &msgs {
                        if m["role"] == "tool"
                            && let Some(c) = m["content"].as_str()
                            && let Ok(v) = serde_json::from_str::<Value>(c)
                            && let Some(tid) = v["targetId"].as_str()
                        {
                            send_receipts.lock().unwrap().insert(tid.to_owned(), v);
                        }
                    }
                    rel_peer.notify_one();
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "sender-done",
                        "stop": "stop"
                    })]));
                }
                Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "idle-peer-should-not-run",
                    "stop": "stop"
                })]))
            }
        }));

        let mut p_sender = ProfileOptions::new("main", "ROLE_SENDER", "prov/m1");
        p_sender.tools = vec!["hold_peer".into()];
        p_sender.delegation = Some(deleg_opts(vec!["active_peer", "idle_peer"], 3, 4));
        let mut p_ap = ProfileOptions::new("active_peer", "ROLE_ACTIVE_PEER", "prov/m1");
        p_ap.tools = vec!["hold_peer".into()];
        let p_ip = ProfileOptions::new("idle_peer", "ROLE_IDLE_PEER", "prov/m1");
        let mut opts = server_opts(
            dir.path(),
            vec![
                define_profile(p_sender).unwrap(),
                define_profile(p_ap).unwrap(),
                define_profile(p_ip).unwrap(),
            ],
            vec![make_provider_two_models()],
        );
        opts.registered_tools = vec![hold_tool];
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();

        let mut ca = CreateConversationOptions::new("active_peer");
        ca.conversation_id = Some("peer_active".into());
        ca.parent_id = Some("main".into());
        sess.conversations().create(ca).await.unwrap();
        let mut ci = CreateConversationOptions::new("idle_peer");
        ci.conversation_id = Some("peer_idle".into());
        ci.parent_id = Some("main".into());
        sess.conversations().create(ci).await.unwrap();

        sess.submit("hold-now", Some("peer_active"), None).await.unwrap();
        active_peer_in_tool.notified().await;

        sess.submit("send-both", Some("main"), None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let recs = send_receipts.lock().unwrap().clone();
        assert_eq!(
            recs["peer_active"]["woke"],
            json!(true),
            "P2-1: autoWake=false MUST wake active peer via notify_boundary -> woke: true"
        );
        assert_eq!(
            recs["peer_idle"]["woke"],
            json!(false),
            "P2-1: autoWake=false MUST NOT wake idle peer -> woke: false"
        );
        assert!(
            active_saw_inbox.load(Ordering::SeqCst),
            "P2-1: active peer MUST absorb if_active inbox message in its active turn"
        );
        assert!(
            sess.messages(Some("peer_idle")).unwrap().is_empty(),
            "P2-1: idle peer MUST remain untouched"
        );
        sess.close().await;
        srv.close().await;
    }

    // --- [P2-2] `cancel` on `!is_running()` `paused` conversation clears driver memory queues ---
    {
        let dir = TempDir::new().unwrap();
        let seen_after_cancel = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_after_cancel_p = Arc::clone(&seen_after_cancel);
        let p_in_turn = Arc::new(Notify::new());
        let p_in_turn_p = Arc::clone(&p_in_turn);
        let p_rel = Arc::new(Notify::new());
        let p_rel_p = Arc::clone(&p_rel);
        let first_turn = Arc::new(AtomicBool::new(true));
        let first_turn_p = Arc::clone(&first_turn);
        let pause_once = Arc::new(AtomicBool::new(true));
        let pause_once_cb = Arc::clone(&pause_once);

        let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| {
            let n = Arc::clone(&p_in_turn_p);
            let r = Arc::clone(&p_rel_p);
            let ft = Arc::clone(&first_turn_p);
            let seen = Arc::clone(&seen_after_cancel_p);
            async move {
                if ft.swap(false, Ordering::SeqCst) {
                    n.notify_one();
                    r.notified().await;
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "t1",
                        "stop": "stop"
                    })]));
                }
                for m in req["payload"]["messages"].as_array().unwrap() {
                    if m["role"] == "user"
                        && let Some(c) = m["content"].as_str()
                    {
                        seen.lock().unwrap().push(c.to_owned());
                    }
                }
                Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "t2-clean",
                    "stop": "stop"
                })]))
            }
        }));

        let mut p = ProfileOptions::new("main", "Main", "prov/m1");
        p.on_before_settle = Some(Arc::new(move |_ctx| {
            let should_pause = pause_once_cb.swap(false, Ordering::SeqCst);
            Box::pin(async move {
                if should_pause {
                    Ok(SettleDecision::Pause { reason: Some("pause-me".into()) })
                } else {
                    Ok(SettleDecision::Settle { normalized_output: None })
                }
            })
        }));
        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();

        sess.submit("start-t1", None, None).await.unwrap();
        p_in_turn.notified().await;
        p_rel.notify_one();
        for _ in 0..100 {
            if sess.conversation("main").unwrap().record().unwrap()["lifecycle"] == "paused" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(
            sess.conversation("main").unwrap().record().unwrap()["lifecycle"],
            json!("paused")
        );
        sess.directive("cancel", vec![], DirectiveOptions::new())
            .await
            .unwrap();
        assert_eq!(
            sess.conversation("main").unwrap().record().unwrap()["lifecycle"],
            json!("idle")
        );
        sess.submit("fresh-after-cancel", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let seen = seen_after_cancel.lock().unwrap().clone();
        assert!(seen.contains(&"fresh-after-cancel".to_owned()));
        sess.close().await;
        srv.close().await;
    }
}
// ============================================================================
// Round 2 Adversarial Regressions: [R2-P0-1], [R2-P0-2], [R2-P1-1]
// Non-drift `paused` + pending / resolved-while-paused HITL across `interrupt([])`,
// `recover()`, `interactions.resolve()`, `resume()`, `submit()`, `directive("steer")`,
// `interrupt(cancel_running_tools=true)`, and drifted `paused(implementation-drift)`.
// ============================================================================

fn latest_journal_record(dir: &Path, session_id: &str, record_id: &str) -> Option<Value> {
    let mut found = None;
    for line in read_journal_lines(dir, session_id) {
        let row: Value = serde_json::from_str(&line).unwrap();
        for ch in row["changes"].as_array().unwrap() {
            if ch["id"].as_str() == Some(record_id) {
                found = Some(ch["value"].clone());
            }
        }
    }
    found
}

fn find_call_record_for_interaction(dir: &Path, session_id: &str, iid: &str) -> Option<Value> {
    let mut calls: BTreeMap<String, Value> = BTreeMap::new();
    for line in read_journal_lines(dir, session_id) {
        let row: Value = serde_json::from_str(&line).unwrap();
        for ch in row["changes"].as_array().unwrap() {
            let id = ch["id"].as_str().unwrap_or_default();
            if id.starts_with("call:") {
                calls.insert(id.to_owned(), ch["value"].clone());
            }
        }
    }
    calls
        .into_values()
        .find(|c| c["interactionId"].as_str() == Some(iid))
}

async fn create_drifted_paused_tool_approval_session(
    dir: &Path,
    sid: &str,
    approval_timeout_ms: u64,
) -> String {
    let make_risky = || {
        let mut to = ToolOptions::new(
            "risky_op",
            "Risky operation requiring approval",
            json!({"type": "object", "properties": {"x": {"type": "string"}}}),
            Arc::new(|args, _ctx| {
                Box::pin(async move { Ok(json!({"executed": true, "x": args["x"]})) })
            }),
        );
        to.approval_policy = Some(ApprovalPolicy::Always);
        define_tool(to).unwrap()
    };

    let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |_req: Value| async move {
        Ok(stream_events(vec![json!({
            "type": "result",
            "text": "",
            "stop": "tools",
            "toolCalls": [{
                "id": "tc_risky_1",
                "name": "risky_op",
                "arguments": r#"{"x":"hello-risky"}"#
            }]
        })]))
    }));
    let mut p = ProfileOptions::new("main", "Main", "prov/m1");
    p.tools = vec!["risky_op".into()];
    p.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: false,
        ask_timeout_ms: None,
        on_ask_timeout: None,
        approval_timeout_ms: Some(approval_timeout_ms),
        approval_policy: None,
    });
    let mut opts = server_opts(
        dir,
        vec![define_profile(p).unwrap()],
        vec![make_provider_two_models()],
    );
    opts.registered_tools = vec![make_risky()];
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some(sid.into());
    let sess = srv.create_session(cs).await.unwrap();
    sess.submit("run-risky", None, None).await.unwrap();

    let mut aid = String::new();
    for _ in 0..100 {
        let pend = sess.interactions().list_pending(Some("main")).unwrap();
        if let Some(first) = pend.first() {
            aid = first["interactionId"].as_str().unwrap().to_owned();
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(!aid.is_empty(), "tool_approval pending interaction should exist");

    // Snapshot pre-close crashed journal while pending `tool_approval` is durably on disk!
    let src_dir = dir.join("sessions").join(sid);
    let backup_dir = dir.join(format!("backup-{sid}"));
    fs::create_dir_all(&backup_dir).unwrap();
    fs::copy(src_dir.join("journal.jsonl"), backup_dir.join("journal.jsonl")).unwrap();
    sess.close().await;
    srv.close().await;
    let _ = fs::remove_dir_all(src_dir.join("index"));
    fs::copy(backup_dir.join("journal.jsonl"), src_dir.join("journal.jsonl")).unwrap();

    // Open with drifted surface & `recover()` -> parks in `paused(implementation-drift)`!
    let mut drifted_prov = make_provider_two_models();
    drifted_prov["baseUrl"] = json!("https://drifted.example.test/v1");
    let mut p_d = ProfileOptions::new("main", "Main", "prov/m1");
    p_d.tools = vec!["risky_op".into()];
    p_d.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: false,
        ask_timeout_ms: None,
        on_ask_timeout: None,
        approval_timeout_ms: Some(approval_timeout_ms),
        approval_policy: None,
    });
    let mut opts_d = server_opts(
        dir,
        vec![define_profile(p_d).unwrap()],
        vec![drifted_prov],
    );
    opts_d.registered_tools = vec![make_risky()];
    let srv_d = create_agent_server(opts_d).unwrap();
    let sess_d = srv_d.open_session(sid).await.unwrap();
    assert_eq!(sess_d.implementation_info().unwrap()["compatible"], json!(false));
    sess_d.recover().await.unwrap();
    let rec = sess_d.conversation("main").unwrap().record().unwrap();
    assert_eq!(rec["lifecycle"], json!("paused"));
    assert_eq!(rec["pauseReason"], json!("implementation-drift"));
    assert_eq!(sess_d.interactions().list_pending(Some("main")).unwrap().len(), 1);
    sess_d.close().await;
    srv_d.close().await;
    aid
}

#[tokio::test]
async fn r2_p0_1_p0_2_p1_1_non_drift_paused_pending_and_resolved_ask_user_lifecycle() {
    // --- Subtest A: Full chain:
    // `paused(implementation-drift)` + pending `ask_user` + queued outbound delegation
    // -> compatible surface -> empty `interrupt([])` converts to `paused(user_interrupt)` [R2-P1-1]
    // -> `recover()` keeps `paused(user_interrupt)`, 0 sampling, excludes `iid` from `resumedInteractions`,
    //    preserves queued outbound delegation [R2-P0-1]
    // -> `interactions.resolve(iid)` while paused (0 auto-sampling)
    // -> `recover()` again keeps `paused(user_interrupt)`, does NOT overwrite resolved `call:*` [R2-P0-1 & R2-P0-2]
    // -> `resume()` safely pairs exact human answer and completes turn [R2-P0-2]!
    {
        let dir = TempDir::new().unwrap();
        let sid = "s-r2-chain-resume";
        let iid = create_drifted_paused_ask_user_session(dir.path(), sid, 60_000).await;

        // Inject a paused child `worker_r2` + queued outbound delegation from `main`'s activeTurnId
        // onto disk so we verify Class 4 preserves it across both `recover()` calls.
        let jpath = dir.path().join("sessions").join(sid).join("journal.jsonl");
        let existing = fs::read_to_string(&jpath).unwrap();
        let last_line: Value = serde_json::from_str(existing.lines().last().unwrap()).unwrap();
        let next_seq = last_line["seq"].as_u64().unwrap() + 1;
        let mut cur_branch = String::new();
        let mut cur_head = String::new();
        let mut conv_main = Value::Null;
        for l in existing.lines() {
            let row: Value = serde_json::from_str(l).unwrap();
            for ch in row["changes"].as_array().unwrap() {
                match ch["id"].as_str().unwrap_or_default() {
                    "timeline:current" => {
                        cur_branch = ch["value"]["branchId"].as_str().unwrap().to_owned();
                    }
                    id if id == format!("timeline:branch:{cur_branch}") => {
                        cur_head = ch["value"]["head"].as_str().unwrap().to_owned();
                    }
                    "conversation:main" => conv_main = ch["value"].clone(),
                    _ => {}
                }
            }
        }
        let main_tid = conv_main["activeTurnId"].as_str().unwrap().to_owned();
        let stamp = "2026-12-04T00:00:00.000Z";
        let node_id = "n_r2_deleg";
        let mut worker_conv = conv_main.clone();
        worker_conv["conversationId"] = json!("worker_r2");
        worker_conv["parentId"] = json!("main");
        worker_conv["depth"] = json!(1);
        worker_conv["lifecycle"] = json!("paused");
        worker_conv["pauseReason"] = json!("user_interrupt");
        worker_conv["activeTurnId"] = json!("t_worker_paused");
        worker_conv["messageCount"] = json!(0);
        let extra_row = json!({
            "version": 1,
            "seq": next_seq,
            "timestamp": stamp,
            "changes": [
                {"id": "conversation:worker_r2", "value": worker_conv},
                {
                    "id": "conv:worker_r2:turn:t_worker_paused",
                    "value": {
                        "turnId": "t_worker_paused",
                        "conversationId": "worker_r2",
                        "requestId": "req_worker_paused",
                        "status": "running",
                        "createdAt": stamp
                    }
                },
                {
                    "id": "delegation:del_r2_keep",
                    "value": {
                        "delegationRef": "del_r2_keep",
                        "delegatorConversationId": "main",
                        "delegatorTurnId": main_tid,
                        "targetConversationId": "worker_r2",
                        "prompt": "keep-queued",
                        "status": "queued",
                        "createdAt": stamp
                    }
                },
                {
                    "id": "conv:worker_r2:pending-directive:pd_r2_keep",
                    "value": {
                        "conversationId": "worker_r2",
                        "requestId": "pd_r2_keep",
                        "control": "followUp",
                        "delegationRef": "del_r2_keep",
                        "behaviors": [{"type": "message", "content": "keep-queued"}],
                        "hasMessage": true,
                        "status": "queued",
                        "sequence": 1,
                        "createdAt": stamp
                    }
                },
                {
                    "id": format!("timeline:node:{node_id}"),
                    "value": {"nodeId": node_id, "parent": cur_head, "seq": next_seq, "createdAt": stamp}
                },
                {
                    "id": format!("timeline:branch:{cur_branch}"),
                    "value": {"branchId": cur_branch, "head": node_id, "headSeq": next_seq, "createdAt": stamp}
                }
            ]
        });
        let _ = fs::remove_dir_all(dir.path().join("sessions").join(sid).join("index"));
        let mut body = existing;
        if !body.ends_with('\n') {
            body.push('\n');
        }
        body.push_str(&serde_json::to_string(&extra_row).unwrap());
        body.push('\n');
        fs::write(&jpath, body).unwrap();

        let model_calls = Arc::new(AtomicUsize::new(0));
        let model_calls_p = Arc::clone(&model_calls);
        let observed_tool_receipt = Arc::new(Mutex::new(None::<String>));
        let observed_tool_receipt_p = Arc::clone(&observed_tool_receipt);

        let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| {
            let mc = Arc::clone(&model_calls_p);
            let obs = Arc::clone(&observed_tool_receipt_p);
            async move {
                mc.fetch_add(1, Ordering::SeqCst);
                if let Some(t) = req["payload"]["messages"]
                    .as_array()
                    .and_then(|a| a.iter().rev().find(|m| m["role"] == "tool"))
                {
                    *obs.lock().unwrap() = t["content"].as_str().map(str::to_owned);
                }
                Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "final-after-paused-resolve",
                    "stop": "stop"
                })]))
            }
        }));

        let mut p = ProfileOptions::new("main", "Main", "prov/m1");
        p.human_interaction = Some(hitl_ask_opts(60_000));
        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.open_session(sid).await.unwrap();
        assert_eq!(sess.implementation_info().unwrap()["compatible"], json!(true));

        // Step 1 [R2-P1-1]: Empty `interrupt([])` (cancel_running_tools=false) on `paused(implementation-drift)`
        // converts pauseReason -> `"user_interrupt"` and clears `pauseNote`, keeping HITL pending!
        sess.directive("interrupt", vec![], dir_opts("main"))
            .await
            .unwrap();
        let rec1 = sess.conversation("main").unwrap().record().unwrap();
        assert_eq!(rec1["lifecycle"], json!("paused"));
        assert_eq!(
            rec1["pauseReason"],
            json!("user_interrupt"),
            "R2-P1-1: empty interrupt([]) must switch implementation-drift -> user_interrupt"
        );
        assert!(rec1.get("pauseNote").is_none());
        assert_eq!(model_calls.load(Ordering::SeqCst), 0);

        // Step 2 [R2-P0-1]: `recover()` MUST keep `paused(user_interrupt)`, 0 sampling, exclude `iid`
        // from `resumedInteractions`, and retain `delegation:del_r2_keep` as `queued`!
        let r1 = sess.recover().await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(
            model_calls.load(Ordering::SeqCst),
            0,
            "R2-P0-1: recover() MUST NOT sample a paused(user_interrupt) conversation"
        );
        assert!(
            r1["resumedInteractions"].as_array().unwrap().is_empty(),
            "R2-P0-1: recover() MUST exclude non-drift paused HITL from resumedInteractions: {r1}"
        );
        let rec2 = sess.conversation("main").unwrap().record().unwrap();
        assert_eq!(rec2["lifecycle"], json!("paused"));
        assert_eq!(rec2["pauseReason"], json!("user_interrupt"));
        assert_eq!(
            latest_journal_record(dir.path(), sid, "delegation:del_r2_keep").unwrap()["status"],
            json!("queued"),
            "R2-P0-1: Class 4 MUST retain queued delegation of paused(user_interrupt) delegator"
        );

        // Step 3: Resolve HITL while paused -> 0 auto-sampling, still `paused(user_interrupt)`!
        let resolved = sess
            .interactions()
            .resolve(&iid, json!({"answer": "REAL_HUMAN_42"}))
            .await
            .unwrap();
        assert_eq!(resolved["status"], json!("resolved"));
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(
            model_calls.load(Ordering::SeqCst),
            0,
            "resolve() on paused(user_interrupt) MUST NOT trigger auto-sampling"
        );
        let rec3 = sess.conversation("main").unwrap().record().unwrap();
        assert_eq!(rec3["lifecycle"], json!("paused"));
        assert_eq!(rec3["pauseReason"], json!("user_interrupt"));

        // Step 4 [R2-P0-1 & R2-P0-2]: Calling `recover()` AFTER `resolve()` while paused MUST
        // STILL keep `paused(user_interrupt)`, 0 sampling, and MUST NOT overwrite `call:*`!
        let r2 = sess.recover().await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(model_calls.load(Ordering::SeqCst), 0);
        assert!(r2["resumedInteractions"].as_array().unwrap().is_empty());
        let rec4 = sess.conversation("main").unwrap().record().unwrap();
        assert_eq!(rec4["lifecycle"], json!("paused"));
        assert_eq!(rec4["pauseReason"], json!("user_interrupt"));
        let call_after_r2 = find_call_record_for_interaction(dir.path(), sid, &iid).unwrap();
        assert_eq!(
            call_after_r2["status"],
            json!("running"),
            "R2-P0-2: recover() MUST NOT overwrite resolved-while-paused call:* record: {call_after_r2}"
        );
        assert_eq!(
            latest_journal_record(dir.path(), sid, "delegation:del_r2_keep").unwrap()["status"],
            json!("queued"),
            "R2-P0-1: queued outbound delegation MUST stay queued after second recover()"
        );

        // Settle `worker_r2` so `main` can pass the delegation gate once resumed.
        sess.directive("cancel", vec![], dir_opts("worker_r2"))
            .await
            .unwrap();

        // Step 5 [R2-P0-2]: `resume()` consumes the real human answer and completes cleanly!
        sess.resume(Some("main")).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let msgs = sess.messages(Some("main")).unwrap();
        assert_strict_tool_pairing(&msgs);
        let tool_msg = msgs.iter().find(|m| m["role"] == "tool").unwrap();
        assert_eq!(tool_msg["isError"], json!(false));
        assert!(
            tool_msg["content"]
                .as_str()
                .unwrap()
                .contains("REAL_HUMAN_42"),
            "R2-P0-2: resume() MUST pair authoritative human answer, got: {tool_msg}"
        );
        assert!(
            observed_tool_receipt
                .lock()
                .unwrap()
                .as_deref()
                .unwrap_or_default()
                .contains("REAL_HUMAN_42"),
            "LLM MUST receive authoritative human answer in tool receipt"
        );
        assert_eq!(
            msgs.last().unwrap()["content"],
            json!("final-after-paused-resolve")
        );
        sess.close().await;
        srv.close().await;
    }

    // --- Subtest B: `submit()` (`followUp`) AND `directive("steer", [msg])` on `paused(user_interrupt)`
    // with already-`resolved` `ask_user` (even after `recover()`) BOTH pair real human answer cleanly
    // before appending the new user message! ---
    for (mode, sid) in [("submit", "s-r2-submit"), ("steer", "s-r2-steer")] {
        let dir = TempDir::new().unwrap();
        let iid = create_drifted_paused_ask_user_session(dir.path(), sid, 60_000).await;

        let model_calls = Arc::new(AtomicUsize::new(0));
        let model_calls_p = Arc::clone(&model_calls);
        let observed_tool = Arc::new(Mutex::new(None::<String>));
        let observed_tool_p = Arc::clone(&observed_tool);
        let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| {
            let mc = Arc::clone(&model_calls_p);
            let ot = Arc::clone(&observed_tool_p);
            async move {
                let n = mc.fetch_add(1, Ordering::SeqCst);
                if let Some(t) = req["payload"]["messages"]
                    .as_array()
                    .and_then(|a| a.iter().find(|m| m["role"] == "tool"))
                {
                    *ot.lock().unwrap() = t["content"].as_str().map(str::to_owned);
                }
                Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": format!("{mode}-done-{n}"),
                    "stop": "stop"
                })]))
            }
        }));

        let mut p = ProfileOptions::new("main", "Main", "prov/m1");
        p.human_interaction = Some(hitl_ask_opts(60_000));
        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.open_session(sid).await.unwrap();

        // Convert to `paused(user_interrupt)`, resolve while paused, run `recover()` -> 0 sampling!
        sess.directive("interrupt", vec![], dir_opts("main"))
            .await
            .unwrap();
        sess.interactions()
            .resolve(&iid, json!({"answer": "HUMAN_ANSWER_FOR_DIR"}))
            .await
            .unwrap();
        sess.recover().await.unwrap();
        assert_eq!(model_calls.load(Ordering::SeqCst), 0);

        if mode == "submit" {
            sess.submit("follow-up-msg", Some("main"), None)
                .await
                .unwrap();
        } else {
            sess.directive(
                "steer",
                vec![DirectiveBehavior::Message("steer-msg".into()).to_json()],
                dir_opts("main"),
            )
            .await
            .unwrap();
        }
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let msgs = sess.messages(Some("main")).unwrap();
        assert_strict_tool_pairing(&msgs);
        let tool_msg = msgs.iter().find(|m| m["role"] == "tool").unwrap();
        assert_eq!(tool_msg["isError"], json!(false));
        assert!(
            tool_msg["content"]
                .as_str()
                .unwrap()
                .contains("HUMAN_ANSWER_FOR_DIR"),
            "R2-P0-2 ({mode}): MUST preserve resolved ask_user answer, got: {tool_msg}"
        );
        assert!(
            observed_tool
                .lock()
                .unwrap()
                .as_deref()
                .unwrap_or_default()
                .contains("HUMAN_ANSWER_FOR_DIR")
        );
        let expected_user = if mode == "submit" {
            "follow-up-msg"
        } else {
            "steer-msg"
        };
        assert!(
            msgs.iter()
                .any(|m| m["role"] == "user" && m["content"] == expected_user),
            "R2-P0-2 ({mode}): user directive must also be delivered cleanly: {msgs:?}"
        );
        sess.close().await;
        srv.close().await;
    }

    // --- Subtest C: `interrupt([msg], cancel_running_tools=true)` on `paused(user_interrupt)`
    // carrying BOTH an already-`resolved` `ask_user` AND an already-`resolved(approved=true)`
    // undispatched `tool_approval`: preserves authoritative human answer for `ask_user` while
    // cancelling the undispatched `tool_approval` (0 tool executions)! ---
    {
        let dir = TempDir::new().unwrap();
        let sid = "s-r2-cancel-resolved-mixed";
        let risky_runs = Arc::new(AtomicUsize::new(0));
        let make_risky = |counter: Arc<AtomicUsize>| {
            let mut to = ToolOptions::new(
                "risky_mix",
                "Risky mix tool",
                json!({"type": "object", "properties": {}}),
                Arc::new(move |_args, _ctx| {
                    let c = Arc::clone(&counter);
                    Box::pin(async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        Ok(json!({"ran": true}))
                    })
                }),
            );
            to.approval_policy = Some(ApprovalPolicy::Always);
            define_tool(to).unwrap()
        };

        // Step 1: produce a batch with BOTH `ask_user` and `risky_mix` (`tool_approval`)!
        let proto1: Arc<dyn Protocol> = Arc::new(FnProtocol(move |_req: Value| async move {
            Ok(stream_events(vec![json!({
                "type": "result",
                "text": "",
                "stop": "tools",
                "toolCalls": [
                    {"id": "tc_ask_mix", "name": "ask_user", "arguments": r#"{"question":"Pick?"}"#},
                    {"id": "tc_risky_mix", "name": "risky_mix", "arguments": "{}"}
                ]
            })]))
        }));
        let mut p1 = ProfileOptions::new("main", "Main", "prov/m1");
        p1.tools = vec!["risky_mix".into()];
        p1.human_interaction = Some(HumanInteractionOptions {
            allow_ask_user: true,
            ask_timeout_ms: Some(60_000),
            on_ask_timeout: Some("return_timeout_notice".into()),
            approval_timeout_ms: Some(60_000),
            approval_policy: None,
        });
        let mut o1 = server_opts(
            dir.path(),
            vec![define_profile(p1).unwrap()],
            vec![make_provider_two_models()],
        );
        o1.registered_tools = vec![make_risky(Arc::clone(&risky_runs))];
        o1.protocol = Some(proto1);
        let srv1 = create_agent_server(o1).unwrap();
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some(sid.into());
        let sess1 = srv1.create_session(cs).await.unwrap();
        sess1.submit("start-mixed", None, None).await.unwrap();

        let mut ask_iid = String::new();
        let mut app_iid = String::new();
        for _ in 0..150 {
            let pend = sess1.interactions().list_pending(Some("main")).unwrap();
            if pend.len() == 2 {
                for r in pend {
                    match r["kind"].as_str() {
                        Some("ask_user") => ask_iid = r["interactionId"].as_str().unwrap().to_owned(),
                        Some("tool_approval") => {
                            app_iid = r["interactionId"].as_str().unwrap().to_owned()
                        }
                        _ => {}
                    }
                }
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(!ask_iid.is_empty() && !app_iid.is_empty());

        let src_dir = dir.path().join("sessions").join(sid);
        let bak_dir = dir.path().join("bak-mixed");
        fs::create_dir_all(&bak_dir).unwrap();
        fs::copy(src_dir.join("journal.jsonl"), bak_dir.join("journal.jsonl")).unwrap();
        sess1.close().await;
        srv1.close().await;
        let _ = fs::remove_dir_all(src_dir.join("index"));
        fs::copy(bak_dir.join("journal.jsonl"), src_dir.join("journal.jsonl")).unwrap();

        // Drift -> recover -> parks in paused(implementation-drift)
        let mut dprov = make_provider_two_models();
        dprov["baseUrl"] = json!("https://drifted.example.test/v1");
        let mut pd = ProfileOptions::new("main", "Main", "prov/m1");
        pd.tools = vec!["risky_mix".into()];
        pd.human_interaction = Some(HumanInteractionOptions {
            allow_ask_user: true,
            ask_timeout_ms: Some(60_000),
            on_ask_timeout: Some("return_timeout_notice".into()),
            approval_timeout_ms: Some(60_000),
            approval_policy: None,
        });
        let mut od = server_opts(dir.path(), vec![define_profile(pd).unwrap()], vec![dprov]);
        od.registered_tools = vec![make_risky(Arc::clone(&risky_runs))];
        let srv_d = create_agent_server(od).unwrap();
        let sess_d = srv_d.open_session(sid).await.unwrap();
        sess_d.recover().await.unwrap();
        sess_d.close().await;
        srv_d.close().await;

        // Restore compatible surface, convert to `paused(user_interrupt)`, resolve BOTH while paused,
        // then call `interrupt([msg], cancel_running_tools=true)`!
        let mut p2 = ProfileOptions::new("main", "Main", "prov/m1");
        p2.tools = vec!["risky_mix".into()];
        p2.human_interaction = Some(HumanInteractionOptions {
            allow_ask_user: true,
            ask_timeout_ms: Some(60_000),
            on_ask_timeout: Some("return_timeout_notice".into()),
            approval_timeout_ms: Some(60_000),
            approval_policy: None,
        });
        let mut o2 = server_opts(
            dir.path(),
            vec![define_profile(p2).unwrap()],
            vec![make_provider_two_models()],
        );
        o2.registered_tools = vec![make_risky(Arc::clone(&risky_runs))];
        o2.protocol = Some(simple_reply_protocol("cancel-mixed-done"));
        let srv2 = create_agent_server(o2).unwrap();
        let sess2 = srv2.open_session(sid).await.unwrap();

        sess2
            .directive("interrupt", vec![], dir_opts("main"))
            .await
            .unwrap();
        sess2
            .interactions()
            .resolve(&ask_iid, json!({"answer": "AUTHORITATIVE_ANSWER"}))
            .await
            .unwrap();
        sess2
            .interactions()
            .resolve(&app_iid, json!({"approved": true}))
            .await
            .unwrap();

        let mut dopts = dir_opts("main");
        dopts.cancel_running_tools = true;
        sess2
            .directive(
                "interrupt",
                vec![DirectiveBehavior::Message("override-after-resolve".into()).to_json()],
                dopts,
            )
            .await
            .unwrap();
        sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        assert_eq!(
            risky_runs.load(Ordering::SeqCst),
            0,
            "R2-P0-2: interrupt(cancel_running_tools=true) MUST NOT execute undispatched tool_approval"
        );
        let msgs = sess2.messages(Some("main")).unwrap();
        assert_strict_tool_pairing(&msgs);
        let ask_tool = msgs
            .iter()
            .find(|m| m["role"] == "tool" && m["name"] == "ask_user")
            .unwrap();
        assert_eq!(
            ask_tool["isError"],
            json!(false),
            "R2-P0-2: resolved ask_user MUST preserve authoritative non-error answer under cancel_all"
        );
        assert!(
            ask_tool["content"]
                .as_str()
                .unwrap()
                .contains("AUTHORITATIVE_ANSWER")
        );
        let risky_tool = msgs
            .iter()
            .find(|m| m["role"] == "tool" && m["name"] == "risky_mix")
            .unwrap();
        assert_eq!(risky_tool["isError"], json!(true));
        assert!(
            risky_tool["content"]
                .as_str()
                .unwrap()
                .contains("cancelled"),
            "R2-P0-2: undispatched tool_approval MUST settle as cancelled under cancel_all: {risky_tool}"
        );
        sess2.close().await;
        srv2.close().await;
    }
}

#[tokio::test]
async fn r2_p0_2_paused_resolved_tool_approval_executes_real_tool_on_resume() {
    let dir = TempDir::new().unwrap();
    let sid = "s-r2-approval-resume";
    let aid = create_drifted_paused_tool_approval_session(dir.path(), sid, 60_000).await;

    let exec_count = Arc::new(AtomicUsize::new(0));
    let exec_count_t = Arc::clone(&exec_count);
    let mut to = ToolOptions::new(
        "risky_op",
        "Risky operation requiring approval",
        json!({"type": "object", "properties": {"x": {"type": "string"}}}),
        Arc::new(move |args, _ctx| {
            let c = Arc::clone(&exec_count_t);
            Box::pin(async move {
                c.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"executed": true, "echo": args["x"]}))
            })
        }),
    );
    to.approval_policy = Some(ApprovalPolicy::Always);
    let risky_tool = define_tool(to).unwrap();

    let model_calls = Arc::new(AtomicUsize::new(0));
    let model_calls_p = Arc::clone(&model_calls);
    let observed_receipt = Arc::new(Mutex::new(None::<String>));
    let observed_receipt_p = Arc::clone(&observed_receipt);
    let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| {
        let mc = Arc::clone(&model_calls_p);
        let obs = Arc::clone(&observed_receipt_p);
        async move {
            mc.fetch_add(1, Ordering::SeqCst);
            if let Some(t) = req["payload"]["messages"]
                .as_array()
                .and_then(|a| a.iter().rev().find(|m| m["role"] == "tool"))
            {
                *obs.lock().unwrap() = t["content"].as_str().map(str::to_owned);
            }
            Ok(stream_events(vec![json!({
                "type": "result",
                "text": "approved-tool-finished",
                "stop": "stop"
            })]))
        }
    }));

    let mut p = ProfileOptions::new("main", "Main", "prov/m1");
    p.tools = vec!["risky_op".into()];
    p.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: false,
        ask_timeout_ms: None,
        on_ask_timeout: None,
        approval_timeout_ms: Some(60_000),
        approval_policy: None,
    });
    let mut opts = server_opts(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![make_provider_two_models()],
    );
    opts.registered_tools = vec![risky_tool];
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.open_session(sid).await.unwrap();

    // Convert to `paused(user_interrupt)`, `recover()` -> 0 execution & 0 sampling
    sess.directive("interrupt", vec![], dir_opts("main"))
        .await
        .unwrap();
    let r1 = sess.recover().await.unwrap();
    assert!(r1["resumedInteractions"].as_array().unwrap().is_empty());
    assert_eq!(exec_count.load(Ordering::SeqCst), 0);
    assert_eq!(model_calls.load(Ordering::SeqCst), 0);

    // Approve while paused -> STILL 0 execution & 0 sampling!
    sess.interactions()
        .resolve(&aid, json!({"approved": true}))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(exec_count.load(Ordering::SeqCst), 0);
    assert_eq!(model_calls.load(Ordering::SeqCst), 0);

    // `recover()` after approval while paused -> MUST stay paused, NOT overwrite call:*, 0 exec!
    let r2 = sess.recover().await.unwrap();
    assert!(r2["resumedInteractions"].as_array().unwrap().is_empty());
    assert_eq!(exec_count.load(Ordering::SeqCst), 0);
    assert_eq!(model_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        find_call_record_for_interaction(dir.path(), sid, &aid).unwrap()["status"],
        json!("running")
    );

    // `resume()` -> executes real `risky_op` handler and pairs its real receipt!
    sess.resume(Some("main")).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        exec_count.load(Ordering::SeqCst),
        1,
        "R2-P0-2: resume() MUST execute approved-while-paused tool exactly once"
    );
    let msgs = sess.messages(Some("main")).unwrap();
    assert_strict_tool_pairing(&msgs);
    let tool_msg = msgs.iter().find(|m| m["role"] == "tool").unwrap();
    assert_eq!(tool_msg["isError"], json!(false));
    assert!(tool_msg["content"].as_str().unwrap().contains("hello-risky"));
    assert!(
        observed_receipt
            .lock()
            .unwrap()
            .as_deref()
            .unwrap_or_default()
            .contains("hello-risky")
    );
    assert_eq!(
        msgs.last().unwrap()["content"],
        json!("approved-tool-finished")
    );
    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn r2_p0_2_drifted_paused_resolved_hitl_delivers_exact_answer_on_compatible_recover() {
    // --- Part 1: `ask_user` resolved while `paused(implementation-drift)` ---
    {
        let dir = TempDir::new().unwrap();
        let sid = "s-r2-drift-resolved-ask";
        let iid = create_drifted_paused_ask_user_session(dir.path(), sid, 60_000).await;

        // Open on DRIFTED surface: resolve `ask_user` while still drifted, then call `recover()`
        // while STILL drifted -> MUST stay `paused(implementation-drift)` & NOT overwrite `call:*`!
        let drift_calls = Arc::new(AtomicUsize::new(0));
        let drift_calls_p = Arc::clone(&drift_calls);
        let mut drifted_prov = make_provider_two_models();
        drifted_prov["baseUrl"] = json!("https://drifted.example.test/v1");
        let mut p_d = ProfileOptions::new("main", "Main", "prov/m1");
        p_d.human_interaction = Some(hitl_ask_opts(60_000));
        let mut opts_d = server_opts(
            dir.path(),
            vec![define_profile(p_d).unwrap()],
            vec![drifted_prov],
        );
        opts_d.protocol = Some(Arc::new(FnProtocol(move |_req: Value| {
            let dc = Arc::clone(&drift_calls_p);
            async move {
                dc.fetch_add(1, Ordering::SeqCst);
                Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "should-never-run",
                    "stop": "stop"
                })]))
            }
        })));
        let srv_d = create_agent_server(opts_d).unwrap();
        let sess_d = srv_d.open_session(sid).await.unwrap();
        assert_eq!(sess_d.implementation_info().unwrap()["compatible"], json!(false));

        let res = sess_d
            .interactions()
            .resolve(&iid, json!({"answer": "DRIFT_WINDOW_ANSWER"}))
            .await
            .unwrap();
        assert_eq!(res["status"], json!("resolved"));
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(drift_calls.load(Ordering::SeqCst), 0);

        let r_drift = sess_d.recover().await.unwrap();
        assert!(r_drift["resumedInteractions"].as_array().unwrap().is_empty());
        assert_eq!(drift_calls.load(Ordering::SeqCst), 0);
        let rec_d = sess_d.conversation("main").unwrap().record().unwrap();
        assert_eq!(rec_d["lifecycle"], json!("paused"));
        assert_eq!(rec_d["pauseReason"], json!("implementation-drift"));
        assert_eq!(
            find_call_record_for_interaction(dir.path(), sid, &iid).unwrap()["status"],
            json!("running"),
            "R2-P0-2: drifted recover() MUST NOT overwrite resolved call:*"
        );
        sess_d.close().await;
        srv_d.close().await;

        // Now reopen on COMPATIBLE surface and call `recover()` -> thaws to `active` and delivers
        // `"DRIFT_WINDOW_ANSWER"` cleanly!
        let observed = Arc::new(Mutex::new(None::<String>));
        let observed_p = Arc::clone(&observed);
        let mut p_ok = ProfileOptions::new("main", "Main", "prov/m1");
        p_ok.human_interaction = Some(hitl_ask_opts(60_000));
        let mut opts_ok = server_opts(
            dir.path(),
            vec![define_profile(p_ok).unwrap()],
            vec![make_provider_two_models()],
        );
        opts_ok.protocol = Some(Arc::new(FnProtocol(move |req: Value| {
            let obs = Arc::clone(&observed_p);
            async move {
                if let Some(t) = req["payload"]["messages"]
                    .as_array()
                    .and_then(|a| a.iter().rev().find(|m| m["role"] == "tool"))
                {
                    *obs.lock().unwrap() = t["content"].as_str().map(str::to_owned);
                }
                Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "thawed-drift-answer-ok",
                    "stop": "stop"
                })]))
            }
        })));
        let srv_ok = create_agent_server(opts_ok).unwrap();
        let sess_ok = srv_ok.open_session(sid).await.unwrap();
        assert_eq!(sess_ok.implementation_info().unwrap()["compatible"], json!(true));
        sess_ok.recover().await.unwrap();
        sess_ok.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let msgs = sess_ok.messages(Some("main")).unwrap();
        assert_strict_tool_pairing(&msgs);
        let tool_msg = msgs.iter().find(|m| m["role"] == "tool").unwrap();
        assert_eq!(tool_msg["isError"], json!(false));
        assert!(
            tool_msg["content"]
                .as_str()
                .unwrap()
                .contains("DRIFT_WINDOW_ANSWER"),
            "R2-P0-2: compatible recover() MUST deliver exact drift-window answer: {tool_msg}"
        );
        assert!(
            observed
                .lock()
                .unwrap()
                .as_deref()
                .unwrap_or_default()
                .contains("DRIFT_WINDOW_ANSWER")
        );
        assert_eq!(
            msgs.last().unwrap()["content"],
            json!("thawed-drift-answer-ok")
        );
        sess_ok.close().await;
        srv_ok.close().await;
    }

    // --- Part 2: `tool_approval(approved=true)` resolved while `paused(implementation-drift)`
    // -> compatible `recover()` thaws and executes real tool! ---
    {
        let dir = TempDir::new().unwrap();
        let sid = "s-r2-drift-resolved-approval";
        let aid = create_drifted_paused_tool_approval_session(dir.path(), sid, 60_000).await;

        let exec_count = Arc::new(AtomicUsize::new(0));
        let make_risky = |counter: Arc<AtomicUsize>| {
            let mut to = ToolOptions::new(
                "risky_op",
                "Risky operation requiring approval",
                json!({"type": "object", "properties": {"x": {"type": "string"}}}),
                Arc::new(move |args, _ctx| {
                    let c = Arc::clone(&counter);
                    Box::pin(async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        Ok(json!({"executed": true, "echo": args["x"]}))
                    })
                }),
            );
            to.approval_policy = Some(ApprovalPolicy::Always);
            define_tool(to).unwrap()
        };

        // Resolve while still drifted -> 0 execution
        let mut drifted_prov = make_provider_two_models();
        drifted_prov["baseUrl"] = json!("https://drifted.example.test/v1");
        let mut p_d = ProfileOptions::new("main", "Main", "prov/m1");
        p_d.tools = vec!["risky_op".into()];
        p_d.human_interaction = Some(HumanInteractionOptions {
            allow_ask_user: false,
            ask_timeout_ms: None,
            on_ask_timeout: None,
            approval_timeout_ms: Some(60_000),
            approval_policy: None,
        });
        let mut opts_d = server_opts(
            dir.path(),
            vec![define_profile(p_d).unwrap()],
            vec![drifted_prov],
        );
        opts_d.registered_tools = vec![make_risky(Arc::clone(&exec_count))];
        let srv_d = create_agent_server(opts_d).unwrap();
        let sess_d = srv_d.open_session(sid).await.unwrap();
        sess_d
            .interactions()
            .resolve(&aid, json!({"approved": true}))
            .await
            .unwrap();
        sess_d.recover().await.unwrap();
        assert_eq!(exec_count.load(Ordering::SeqCst), 0);
        sess_d.close().await;
        srv_d.close().await;

        // Reopen on compatible surface -> `recover()` thaws and executes `risky_op`!
        let mut p_ok = ProfileOptions::new("main", "Main", "prov/m1");
        p_ok.tools = vec!["risky_op".into()];
        p_ok.human_interaction = Some(HumanInteractionOptions {
            allow_ask_user: false,
            ask_timeout_ms: None,
            on_ask_timeout: None,
            approval_timeout_ms: Some(60_000),
            approval_policy: None,
        });
        let mut opts_ok = server_opts(
            dir.path(),
            vec![define_profile(p_ok).unwrap()],
            vec![make_provider_two_models()],
        );
        opts_ok.registered_tools = vec![make_risky(Arc::clone(&exec_count))];
        opts_ok.protocol = Some(simple_reply_protocol("thawed-drift-approval-ok"));
        let srv_ok = create_agent_server(opts_ok).unwrap();
        let sess_ok = srv_ok.open_session(sid).await.unwrap();
        sess_ok.recover().await.unwrap();
        sess_ok.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        assert_eq!(
            exec_count.load(Ordering::SeqCst),
            1,
            "R2-P0-2: compatible recover() MUST execute tool_approval resolved during drift pause"
        );
        let msgs = sess_ok.messages(Some("main")).unwrap();
        assert_strict_tool_pairing(&msgs);
        let tool_msg = msgs.iter().find(|m| m["role"] == "tool").unwrap();
        assert_eq!(tool_msg["isError"], json!(false));
        assert!(tool_msg["content"].as_str().unwrap().contains("hello-risky"));
        assert_eq!(
            msgs.last().unwrap()["content"],
            json!("thawed-drift-approval-ok")
        );
        sess_ok.close().await;
        srv_ok.close().await;
    }
}

// ============================================================================
// Pre-release Closure Adversarial Regressions:
// [P1-1] Durable `subtree-close:<targetId>` intent across multi-batch Phase 1 crash & recovery
// [P1-2] Live hot-update (`SurfaceUpdate`/`Execution`) vs true cold-open (`Open`) phase fidelity
// [P2-1] Backtracking `visited` in `is_delegation_hitl_blocked` for duplicate sibling target
// [P2-5 + Hygiene + fallback_effort] True O(1) `model_defaults()` Arc cache, `fallback_effort`
//        birth non-leak, `update_limits({"maxSessionTokens": null})`, `ConversationHandle::when_idle`,
//        crate-root exports, and `acceptsSend` under closing barrier.
// ============================================================================

#[tokio::test]
async fn r3_p1_1_wide_subtree_close_durable_intent_crash_recovery() {
    let dir = TempDir::new().unwrap();
    let sid = "s-r3-p1-1-wide";

    let mut p_main = ProfileOptions::new("main", "Main", "prov/m1");
    p_main.delegation = Some(deleg_opts(vec!["worker", "eph"], 4, 80));
    let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/m1");
    p_worker.delegation = Some(deleg_opts(vec!["worker"], 4, 80));
    let mut p_eph = ProfileOptions::new("eph", "Eph", "prov/m1");
    p_eph.retention = RetentionPolicy::Ephemeral;
    p_eph.delegation = Some(deleg_opts(vec!["worker"], 4, 80));

    let make_opts = |root: &Path| {
        let mut o = server_opts(
            root,
            vec![
                define_profile(p_main.clone()).unwrap(),
                define_profile(p_worker.clone()).unwrap(),
                define_profile(p_eph.clone()).unwrap(),
            ],
            vec![make_provider_two_models()],
        );
        o.protocol = Some(simple_reply_protocol("ok"));
        o
    };

    let srv = create_agent_server(make_opts(dir.path())).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some(sid.into());
    let sess = srv.create_session(cs).await.unwrap();

    // 1. Create `parent_c` + 55 wide `persistent` children each carrying ~12 KiB metadata
    // (~660 KiB > 512 KiB so Phase 1 close seals themselves MUST span >= 2 batches!).
    let mut co_p = CreateConversationOptions::new("worker");
    co_p.conversation_id = Some("parent_c".into());
    co_p.parent_id = Some("main".into());
    sess.conversations().create(co_p).await.unwrap();

    let big_meta = json!({"pad": "X".repeat(12_000)});
    let child_count = 55usize;
    for i in 0..child_count {
        let mut co = CreateConversationOptions::new("worker");
        co.conversation_id = Some(format!("child_{i:03}"));
        co.parent_id = Some("parent_c".into());
        co.metadata = Some(big_meta.clone());
        sess.conversations().create(co).await.unwrap();
    }

    // 2. Also create an `ephemeral` parent `eph_p` with a `persistent` child `pers_keep`
    // and let `eph_p` auto-close naturally (NO `subtree-close:eph_p` record!), so we prove
    // `recover()` ONLY closes subtrees driven by `subtree-close:<root>` and NEVER closes `pers_keep`!
    let mut co_eph = CreateConversationOptions::new("eph");
    co_eph.conversation_id = Some("eph_p".into());
    co_eph.parent_id = Some("main".into());
    sess.conversations().create(co_eph).await.unwrap();
    let mut co_keep = CreateConversationOptions::new("worker");
    co_keep.conversation_id = Some("pers_keep".into());
    co_keep.parent_id = Some("eph_p".into());
    sess.conversations().create(co_keep).await.unwrap();
    sess.submit("finish-eph", Some("eph_p"), None).await.unwrap();
    sess.conversation("eph_p")
        .unwrap()
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    assert_eq!(
        sess.conversation("eph_p").unwrap().record().unwrap()["lifecycle"],
        json!("closed")
    );
    assert_eq!(
        sess.conversation("pers_keep").unwrap().record().unwrap()["lifecycle"],
        json!("idle")
    );

    // Move foreground to a descendant inside `parent_c` to verify Batch 1 resets foreground to `main`.
    sess.conversations().set_foreground("child_000").await.unwrap();

    // Perform full wide subtree close on `parent_c`.
    sess.conversations().terminate("parent_c").await.unwrap();
    // Session is quiescent & pointReady (rebind succeeds).
    sess.rebind(None, None).await.unwrap();
    sess.close().await;
    srv.close().await;

    // Inspect the journal rows to locate Batch 1 (`subtree-close:parent_c` status == "closing")
    // and verify Phase 1 indeed spanned >= 2 batches leaving unsealed descendants after Batch 1!
    let lines = read_journal_lines(dir.path(), sid);
    let mut batch1_idx: Option<usize> = None;
    let mut completed_idx: Option<usize> = None;
    for (idx, l) in lines.iter().enumerate() {
        let row: Value = serde_json::from_str(l).unwrap();
        for ch in row["changes"].as_array().unwrap() {
            if ch["id"] == "subtree-close:parent_c" {
                match ch["value"]["status"].as_str() {
                    Some("closing") => batch1_idx = Some(idx),
                    Some("completed") => completed_idx = Some(idx),
                    _ => {}
                }
            }
        }
    }
    let b1 = batch1_idx.expect("wide > 512 KiB close MUST emit Batch 1 subtree-close:parent_c (closing)");
    let b_end = completed_idx.expect("final batch MUST mark subtree-close:parent_c completed");
    assert!(b_end > b1, "Phase 1+ closure MUST span multiple batches: b1={b1}, b_end={b_end}");

    // Verify Batch 1 sealed `parent_c` + reset foreground to `main`, and left at least one child unclosed!
    let b1_row: Value = serde_json::from_str(&lines[b1]).unwrap();
    let b1_changes = b1_row["changes"].as_array().unwrap();
    assert!(
        b1_changes
            .iter()
            .any(|c| c["id"] == "conversation:parent_c" && c["value"]["lifecycle"] == "closed"),
        "Batch 1 MUST seal target root parent_c"
    );
    assert!(
        b1_changes
            .iter()
            .any(|c| c["id"] == "session:meta" && c["value"]["foregroundConversationId"] == "main"),
        "Batch 1 MUST reset unfocused foreground back to main"
    );
    let mut closed_in_b1 = 0usize;
    for ch in b1_changes {
        if let Some(id) = ch["id"].as_str()
            && id.starts_with("conversation:child_")
            && ch["value"]["lifecycle"] == "closed"
        {
            closed_in_b1 += 1;
        }
    }
    assert!(
        closed_in_b1 < child_count,
        "Test setup requires Phase 1 to span >= 2 batches (closed_in_b1={closed_in_b1}, total={child_count})"
    );

    // Copy ONLY prefix `0..=b1` (real crash right after Batch 1!) into an isolated volume directory!
    let crash_dir = TempDir::new().unwrap();
    let crash_sess_dir = crash_dir.path().join("sessions").join(sid);
    fs::create_dir_all(&crash_sess_dir).unwrap();
    let mut truncated = String::new();
    for l in &lines[..=b1] {
        truncated.push_str(l);
        truncated.push('\n');
    }
    fs::write(crash_sess_dir.join("journal.jsonl"), truncated).unwrap();

    // Reopen crashed volume!
    let srv_c = create_agent_server(make_opts(crash_dir.path())).unwrap();
    let sess_c = srv_c.open_session(sid).await.unwrap();

    // Find an unsealed descendant (still `lifecycle == "idle"` on disk after Batch 1 crash).
    let unsealed_cid = (0..child_count)
        .map(|i| format!("child_{i:03}"))
        .find(|id| {
            sess_c.conversation(id).unwrap().record().unwrap()["lifecycle"] == json!("idle")
        })
        .expect("at least one descendant must remain unsealed after Batch 1 crash");

    // BEFORE recover():
    // 0. [P1-1] `session.when_idle()` and `unsealed_child.when_idle()` MUST return `Ok(())`
    // promptly (NOT hang forever on a crashed unrecovered durable `subtree-close:*` intent!).
    sess_c
        .when_idle(Some(Duration::from_secs(1)))
        .await
        .expect("P1-1: session.when_idle() MUST NOT hang on crashed durable subtree-close:*");
    sess_c
        .conversation(&unsealed_cid)
        .unwrap()
        .when_idle(Some(Duration::from_secs(1)))
        .await
        .expect("P1-1: unsealed_child.when_idle() MUST NOT hang on crashed durable subtree-close:*");

    // 1. `is_point_ready` MUST be false -> `rebind()` and `fork_session()` reject with `409 session-busy`!
    assert_eq!(
        sess_c.rebind(None, None).await.unwrap_err().code,
        "session-busy",
        "P1-1: active subtree-close:<root> MUST mark pointReady == false"
    );
    assert_eq!(
        srv_c
            .fork_session(sid, ForkSessionOptions::default())
            .await
            .err()
            .unwrap()
            .code,
        "session-busy",
        "P1-1: active subtree-close:<root> MUST block fork_session until recovered"
    );
    // 2. ALL admission entry points against the unsealed descendant MUST reject!
    assert_eq!(
        sess_c
            .submit("late-work", Some(&unsealed_cid), None)
            .await
            .unwrap_err()
            .code,
        "conversation-closed"
    );
    assert_eq!(
        sess_c
            .conversations()
            .configure(&unsealed_cid, ConversationConfigurePatch::new().with_model("prov/m2"))
            .await
            .unwrap_err()
            .code,
        "conversation-closed"
    );
    assert_eq!(
        sess_c
            .resume(Some(&unsealed_cid))
            .await
            .unwrap_err()
            .code,
        "conversation-closed"
    );
    assert_eq!(
        sess_c
            .conversations()
            .set_foreground(&unsealed_cid)
            .await
            .unwrap_err()
            .code,
        "conversation-closed"
    );
    let mut co_new = CreateConversationOptions::new("worker");
    co_new.parent_id = Some(unsealed_cid.clone());
    assert_eq!(
        sess_c
            .conversations()
            .create(co_new)
            .await
            .err()
            .unwrap()
            .code,
        "conversation-closed"
    );
    assert_eq!(
        sess_c
            .conversations()
            .reparent(&unsealed_cid, "main")
            .await
            .unwrap_err()
            .code,
        "conversation-closed"
    );
    let mut pe = PostToInboxOptions::new("host", "ping");
    pe.conversation_id = Some(unsealed_cid.clone());
    assert_eq!(sess_c.post_to_inbox(pe).await.unwrap_err().code, "target-closed");
    assert_eq!(
        sess_c
            .compact(Some(&unsealed_cid), None)
            .await
            .unwrap_err()
            .code,
        "conversation-closed"
    );

    // 3. `conversation_observe` MUST report `acceptsSend == false` for the unsealed descendant!
    let obs_seen = Arc::new(Mutex::new(None::<Value>));
    let obs_seen_p = Arc::clone(&obs_seen);
    let obs_cid = unsealed_cid.clone();
    let obs_step = Arc::new(AtomicUsize::new(0));
    let obs_step_p = Arc::clone(&obs_step);
    let obs_proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| {
        let s = obs_step_p.fetch_add(1, Ordering::SeqCst);
        let oc = obs_cid.clone();
        let os = Arc::clone(&obs_seen_p);
        async move {
            if s == 0 {
                return Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{
                        "id": "tc_obs_unsealed",
                        "name": "conversation_observe",
                        "arguments": json!({"conversationIds": [oc], "wait": false}).to_string()
                    }]
                })]));
            }
            if let Some(t) = req["payload"]["messages"]
                .as_array()
                .and_then(|a| a.iter().rev().find(|m| m["role"] == "tool"))
            {
                *os.lock().unwrap() = serde_json::from_str(t["content"].as_str().unwrap_or("{}")).ok();
            }
            Ok(stream_events(vec![json!({
                "type": "result",
                "text": "obs-done",
                "stop": "stop"
            })]))
        }
    }));
    // Close and reopen crashed volume with observe protocol to inspect `acceptsSend` BEFORE recover()
    sess_c.close().await;
    srv_c.close().await;

    let mut obs_opts = make_opts(crash_dir.path());
    obs_opts.protocol = Some(obs_proto);
    let srv_c2 = create_agent_server(obs_opts).unwrap();
    let sess_c2 = srv_c2.open_session(sid).await.unwrap();
    sess_c2.submit("observe-unsealed", Some("main"), None).await.unwrap();
    sess_c2
        .conversation("main")
        .unwrap()
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    let obs_val = obs_seen.lock().unwrap().clone().unwrap();
    assert_eq!(
        obs_val["conversations"][0]["acceptsSend"],
        json!(false),
        "acceptsSend MUST be false for unsealed descendant under active subtree-close: {obs_val}"
    );

    // 4. Now run `recover()` -> seals ALL remaining descendants of `parent_c`, clears
    // `subtree-close:parent_c`, restores `pointReady == true`, and NEVER closes `pers_keep`!
    sess_c2.recover().await.unwrap();
    for i in 0..child_count {
        let cid = format!("child_{i:03}");
        assert_eq!(
            sess_c2.conversation(&cid).unwrap().record().unwrap()["lifecycle"],
            json!("closed"),
            "P1-1: recover() MUST seal remaining descendant {cid}"
        );
    }
    assert_eq!(
        sess_c2.conversation("pers_keep").unwrap().record().unwrap()["lifecycle"],
        json!("idle"),
        "P1-1: recover() MUST NOT close legitimate persistent child of auto-closed ephemeral parent!"
    );
    assert_eq!(
        latest_journal_record(crash_dir.path(), sid, "subtree-close:parent_c").unwrap()["status"],
        json!("completed")
    );
    // Verify `rebind()` and `fork_session()` succeed (session quiescent & `pointReady == true`)!
    sess_c2.rebind(None, None).await.unwrap();
    let forked = srv_c2
        .fork_session(sid, ForkSessionOptions::default())
        .await
        .unwrap();
    forked.close().await;

    sess_c2.close().await;
    srv_c2.close().await;
}

#[tokio::test]
async fn r3_p1_2_binding_fallback_phase_fidelity_live_vs_cold_open() {
    let dir = TempDir::new().unwrap();
    let observed_phases = Arc::new(Mutex::new(Vec::<BindingFallbackPhase>::new()));
    let observed_phases_cb = Arc::clone(&observed_phases);

    let policy = BindingFallbackPolicy::custom(move |ctx| {
        observed_phases_cb.lock().unwrap().push(ctx.phase);
        match ctx.phase {
            BindingFallbackPhase::SurfaceUpdate
            | BindingFallbackPhase::Execution
            | BindingFallbackPhase::Rebind => BindingFallbackDecision::fallback(),
            BindingFallbackPhase::Open | BindingFallbackPhase::Rewind => {
                BindingFallbackDecision::reject()
            }
        }
    });

    let p_initial = || {
        let mut p = ProfileOptions::new("main", "Main", "prov/m1");
        p.models.allowed = Some(vec!["prov/m1".into(), "prov/m2".into()]);
        define_profile(p).unwrap()
    };
    let p_m2_only = || {
        let mut p = ProfileOptions::new("main", "Main", "prov/m2");
        p.models.allowed = Some(vec!["prov/m2".into()]);
        define_profile(p).unwrap()
    };

    let mut opts = server_opts(
        dir.path(),
        vec![p_initial()],
        vec![make_provider_two_models()],
    );
    opts.binding_fallback = policy.clone();
    opts.protocol = Some(simple_reply_protocol("fallback-live-ok"));
    let srv = create_agent_server(opts).unwrap();

    // Create TWO live sessions bound to `prov/m1`:
    // - `s-live`: will run `submit()` while open after `update_surface` retires `prov/m1`.
    // - `s-cold`: will `close()` WITHOUT materializing and then truly cold-open via `open_session()`.
    let mut cs1 = CreateSessionOptions::new("main");
    cs1.session_id = Some("s-live".into());
    let sess_live = srv.create_session(cs1).await.unwrap();

    let mut cs2 = CreateSessionOptions::new("main");
    cs2.session_id = Some("s-cold".into());
    let sess_cold = srv.create_session(cs2).await.unwrap();

    // Retire `prov/m1` via `update_surface`: MUST succeed under `SurfaceUpdate` phase!
    observed_phases.lock().unwrap().clear();
    srv.update_surface(
        UpdateSurfacePatch::new()
            .with_providers(vec![make_provider_m2_only()])
            .with_profiles(vec![p_m2_only()]),
    )
    .await
    .unwrap();

    {
        let phases = observed_phases.lock().unwrap().clone();
        assert!(
            phases.contains(&BindingFallbackPhase::SurfaceUpdate),
            "update_surface MUST evaluate with SurfaceUpdate: {phases:?}"
        );
        assert!(
            !phases.contains(&BindingFallbackPhase::Open),
            "P1-2: update_surface on live sessions MUST NOT use Open phase: {phases:?}"
        );
    }

    // Live handle MUST report `compatible == true` (evaluated via `Execution`, NEVER `Open`)!
    observed_phases.lock().unwrap().clear();
    let info_live = sess_live.implementation_info().unwrap();
    assert_eq!(
        info_live["compatible"],
        json!(true),
        "P1-2: live handle MUST stay compatible after update_surface when Execution allows fallback: {info_live}"
    );
    assert!(
        !observed_phases.lock().unwrap().contains(&BindingFallbackPhase::Open),
        "P1-2: live implementation_info() MUST NOT invoke Open phase"
    );

    // [P1-3] `fork_session("s-live")` on a live open handle (still holding `prov/m1` on disk!)
    // MUST evaluate `rewrite_fork_journal` and build the forked session with `Execution` /
    // `is_cold_open = false` — ZERO `Open` phase invocations and `compatible == true`!
    observed_phases.lock().unwrap().clear();
    let forked_live = srv
        .fork_session("s-live", ForkSessionOptions::default())
        .await
        .unwrap();
    {
        let phases = observed_phases.lock().unwrap().clone();
        assert!(
            !phases.contains(&BindingFallbackPhase::Open),
            "P1-3: fork_session() on live compatible handle MUST NOT invoke Open phase: {phases:?}"
        );
    }
    assert_eq!(
        forked_live.implementation_info().unwrap()["compatible"],
        json!(true),
        "P1-3: forked handle from live compatible source MUST be compatible == true"
    );
    assert!(
        !observed_phases.lock().unwrap().contains(&BindingFallbackPhase::Open),
        "P1-3: implementation_info() on live-forked handle MUST NOT invoke Open phase"
    );
    forked_live.submit("run-on-forked-live", None, None).await.unwrap();
    forked_live.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        forked_live.conversation("main").unwrap().record().unwrap()["activeBinding"]["model"],
        json!("prov/m2")
    );
    forked_live.close().await;

    // Next turn `submit()` on live handle succeeds cleanly and materializes `prov/m2`!
    sess_live.submit("run-with-fallback", None, None).await.unwrap();
    sess_live.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess_live.conversation("main").unwrap().record().unwrap()["activeBinding"]["model"],
        json!("prov/m2")
    );

    // Close `s-cold` WITHOUT materializing `activeBinding` (stays `prov/m1` on disk), then cold open!
    assert_eq!(
        sess_cold.conversation("main").unwrap().record().unwrap()["activeBinding"]["model"],
        json!("prov/m1")
    );
    sess_cold.close().await;

    observed_phases.lock().unwrap().clear();
    let sess_reopened = srv.open_session("s-cold").await.unwrap();
    let info_cold = sess_reopened.implementation_info().unwrap();
    assert_eq!(
        info_cold["compatible"],
        json!(false),
        "P1-2: true cold open MUST evaluate with Open phase and mark compatible == false: {info_cold}"
    );
    assert!(
        observed_phases.lock().unwrap().contains(&BindingFallbackPhase::Open),
        "P1-2: cold open MUST invoke Open phase"
    );
    assert_eq!(
        sess_reopened
            .submit("should-reject-cold", None, None)
            .await
            .unwrap_err()
            .code,
        "implementation-incompatible"
    );

    // `rebind()` clears `cold_open_drifted`, materializes `prov/m2`, and restores `compatible == true`!
    let info_rebound = sess_reopened.rebind(None, None).await.unwrap();
    assert_eq!(info_rebound["compatible"], json!(true));
    sess_reopened.submit("works-after-rebind", None, None).await.unwrap();
    sess_reopened.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    sess_live.close().await;
    sess_reopened.close().await;
    srv.close().await;
}

#[tokio::test]
async fn r3_p2_1_duplicate_target_delegation_hitl_freeze() {
    // P (`main`, turnDurationMs = 1500ms) delegates to A (`mid`),
    // A sends TWO delegations (`d1` running + `d2` queued) to the SAME target B (`leaf`),
    // and B blocks on `ask_user` for 1750ms (> P & A's 1500ms turnDurationMs!).
    // With backtracking `visited.remove(target_cid)` in `is_delegation_hitl_blocked`,
    // P's clock MUST stay frozen and P MUST complete cleanly without `408 turn-duration-exceeded`!
    let dir = TempDir::new().unwrap();

    let mut p_main = ProfileOptions::new("main", "ROLE_P", "prov/m1");
    p_main.delegation = Some(deleg_opts(vec!["mid", "leaf"], 3, 5));
    p_main.limits = ProfileLimits {
        turn_duration_ms: Some(1500),
        ..Default::default()
    };

    let mut p_mid = ProfileOptions::new("mid", "ROLE_A", "prov/m1");
    p_mid.delegation = Some(deleg_opts(vec!["leaf"], 2, 5));
    p_mid.limits = ProfileLimits {
        turn_duration_ms: Some(1500),
        ..Default::default()
    };

    let mut p_leaf = ProfileOptions::new("leaf", "ROLE_B", "prov/m1");
    p_leaf.human_interaction = Some(hitl_ask_opts(60_000));

    let b_turns = Arc::new(AtomicUsize::new(0));
    let b_turns_p = Arc::clone(&b_turns);
    let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| {
        let sys = req_sys(&req);
        let msgs = req["payload"]["messages"].as_array().cloned().unwrap_or_default();
        let bt = Arc::clone(&b_turns_p);
        async move {
            let has_tool = msgs.iter().any(|m| m["role"] == "tool");
            let has_settled = msgs
                .iter()
                .any(|m| m["role"] == "event" && m["event"] == "delegation_settled");
            if sys.contains("ROLE_P") {
                if !has_tool && !has_settled {
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "tc_p_del_a",
                            "name": "conversation_delegate",
                            "arguments": r#"{"targetId":"conv_a","prompt":"run-a"}"#
                        }]
                    })]));
                }
                return Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "p-finished-cleanly",
                    "stop": "stop"
                })]));
            }
            if sys.contains("ROLE_A") {
                if !has_tool {
                    return Ok(stream_events(vec![json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [
                            {
                                "id": "tc_a_del_b1",
                                "name": "conversation_delegate",
                                "arguments": r#"{"targetId":"conv_b","prompt":"b-first"}"#
                            },
                            {
                                "id": "tc_a_del_b2",
                                "name": "conversation_delegate",
                                "arguments": r#"{"targetId":"conv_b","prompt":"b-second"}"#
                            }
                        ]
                    })]));
                }
                return Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "a-finished-cleanly",
                    "stop": "stop"
                })]));
            }
            // ROLE_B: first delegated turn calls `ask_user`, second completes immediately
            if !has_tool && bt.fetch_add(1, Ordering::SeqCst) == 0 {
                return Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{
                        "id": "tc_b_ask",
                        "name": "ask_user",
                        "arguments": r#"{"question":"Hold B?"}"#
                    }]
                })]));
            }
            Ok(stream_events(vec![json!({
                "type": "result",
                "text": "b-finished-cleanly",
                "stop": "stop"
            })]))
        }
    }));

    let mut opts = server_opts(
        dir.path(),
        vec![
            define_profile(p_main).unwrap(),
            define_profile(p_mid).unwrap(),
            define_profile(p_leaf).unwrap(),
        ],
        vec![make_provider_two_models()],
    );
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();

    let mut co_a = CreateConversationOptions::new("mid");
    co_a.conversation_id = Some("conv_a".into());
    co_a.parent_id = Some("main".into());
    sess.conversations().create(co_a).await.unwrap();

    let mut co_b = CreateConversationOptions::new("leaf");
    co_b.conversation_id = Some("conv_b".into());
    co_b.parent_id = Some("conv_a".into());
    sess.conversations().create(co_b).await.unwrap();

    sess.submit("kick-p", Some("main"), None).await.unwrap();

    // Wait for B's pending `ask_user` to appear.
    let mut ask_iid = String::new();
    for _ in 0..150 {
        let pend = sess.interactions().list_pending(Some("conv_b")).unwrap();
        if let Some(first) = pend.first() {
            ask_iid = first["interactionId"].as_str().unwrap().to_owned();
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        !ask_iid.is_empty(),
        "conv_b should enter pending ask_user; main_turns={:?} conv_a_turns={:?} conv_b_turns={:?} main_msgs={:?} conv_a_msgs={:?} conv_b_msgs={:?}",
        sess.turns(Some("main")),
        sess.turns(Some("conv_a")),
        sess.turns(Some("conv_b")),
        sess.messages(Some("main")),
        sess.messages(Some("conv_a")),
        sess.messages(Some("conv_b")),
    );

    // Hold for 1750ms (> P and A's 1500ms turnDurationMs!) — both P and A clocks MUST stay frozen!
    tokio::time::sleep(Duration::from_millis(1750)).await;
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["lifecycle"],
        json!("active"),
        "P2-1: P MUST stay frozen (not timed out!) while A holds 2 delegations to HITL-blocked B; p_turns={:?} a_turns={:?} b_turns={:?} a_rec={:?} b_rec={:?}",
        sess.turns(Some("main")),
        sess.turns(Some("conv_a")),
        sess.turns(Some("conv_b")),
        sess.conversation("conv_a").unwrap().record(),
        sess.conversation("conv_b").unwrap().record(),
    );

    sess.interactions()
        .resolve(&ask_iid, json!({"answer": "proceed"}))
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let p_turns = sess.turns(Some("main")).unwrap();
    assert_eq!(
        p_turns.last().unwrap()["status"],
        json!("completed"),
        "P2-1: P turn MUST complete cleanly without 408 turn-duration-exceeded: {p_turns:?}"
    );
    assert_eq!(p_turns.last().unwrap()["output"], json!("p-finished-cleanly"));

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn r3_p2_5_and_hygiene_model_defaults_cache_update_limits_null_conv_when_idle_exports() {
    // 1. Crate-root exports & `is_reserved_tool_name`
    assert_eq!(PERSISTENT_RUNTIME_EVENT_KINDS.len(), 9);
    assert_eq!(TRANSIENT_RUNTIME_EVENT_KINDS.len(), 3);
    assert!(is_reserved_tool_name("conversation_delegate"));
    assert!(is_reserved_tool_name("conversation_anything_new"));
    assert!(!is_reserved_tool_name("domain_tool"));

    // 2. [P2-5] True O(1) generation-cached `Arc<ModelDefaultsSnapshot>` + `fallback_effort`
    // birth non-leak: profile without `default_effort` on a 1-tier model reports
    // `default_effort: None, fallback_effort: Some("medium")`, yet newly created session
    // does NOT set or send `effort`!
    {
        let dir = TempDir::new().unwrap();
        let prov_single = json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.test/v1",
            "auth": { "scheme": "bearer", "credentialRef": "key" },
            "models": [{
                "id": "single",
                "wireModelId": "single-wire",
                "contextTokens": 32768,
                "maxOutputTokens": 4096,
                "reasoningEfforts": ["medium"]
            }]
        });
        let seen_req_effort = Arc::new(Mutex::new(None::<Value>));
        let seen_req_effort_p = Arc::clone(&seen_req_effort);
        let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| {
            let se = Arc::clone(&seen_req_effort_p);
            async move {
                *se.lock().unwrap() = req["payload"].get("reasoningEffort").cloned();
                Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "single-tier-birth-ok",
                    "stop": "stop",
                    "usage": { "input": 80, "output": 40 },
                    "finalFields": ["input", "output"]
                })]))
            }
        }));

        let mut p_single = ProfileOptions::new("main", "Main", "prov/single");
        p_single.limits = ProfileLimits {
            max_session_tokens: Some(100), // Triggers `quota_paused` after Turn 1 (80 + 40 = 120 >= 100)!
            ..Default::default()
        };
        let mut opts = server_opts(
            dir.path(),
            vec![define_profile(p_single).unwrap()],
            vec![prov_single.clone()],
        );
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();

        let md1 = srv.model_defaults();
        let md2 = srv.model_defaults();
        assert!(
            Arc::ptr_eq(&md1, &md2),
            "P2-5: model_defaults() MUST return the exact cached Arc within the same generation"
        );
        assert_eq!(md1.profiles["main"].default_effort, None);
        assert_eq!(md1.profiles["main"].fallback_effort.as_deref(), Some("medium"));
        let md_json = md1.to_json();
        assert_eq!(md_json["profiles"]["main"]["fallbackEffort"], json!("medium"));
        assert!(md_json["profiles"]["main"].get("effectiveDefaultEffort").is_none());

        // Create session without specifying `effort` -> MUST NOT set or send `effort`!
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("s-limits-null".into());
        let sess = srv.create_session(cs).await.unwrap();
        let conv_rec = sess.conversation("main").unwrap().record().unwrap();
        assert!(
            conv_rec["activeBinding"].get("effort").is_none_or(Value::is_null),
            "Birth on 1-tier model without default_effort MUST NOT auto-bind effort: {conv_rec}"
        );

        // Turn 1 consumes 120 tokens (>= 100 Profile limit); Turn 2 pauses with `quota_paused`!
        sess.submit("turn-1", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert!(
            seen_req_effort.lock().unwrap().is_none(),
            "Birth on 1-tier model without default_effort MUST NOT send reasoningEffort on wire"
        );
        sess.submit("turn-2", None, None).await.unwrap();
        for _ in 0..100 {
            if sess.conversation("main").unwrap().record().unwrap()["lifecycle"] == "paused" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert_eq!(
            sess.conversation("main").unwrap().record().unwrap()["pauseReason"],
            json!("quota_paused")
        );
        assert_eq!(
            sess.resume(Some("main")).await.unwrap_err().code,
            "session-token-quota-reached"
        );

        // Non-maxSessionTokens `null` is still rejected with `400 invalid-limits`:
        assert_eq!(
            sess.update_limits(json!({"maxTurnSteps": null}))
                .await
                .unwrap_err()
                .code,
            "invalid-limits"
        );

        // `update_limits({"maxSessionTokens": null})` clears even the Profile limit!
        let ov = sess
            .update_limits(json!({"maxSessionTokens": null}))
            .await
            .unwrap();
        assert_eq!(ov["maxSessionTokens"], Value::Null);

        // Verify persistence across cold reopen too!
        sess.close().await;
        let sess_reopen = srv.open_session("s-limits-null").await.unwrap();
        sess_reopen.resume(Some("main")).await.unwrap();
        sess_reopen.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(
            sess_reopen.conversation("main").unwrap().record().unwrap()["lifecycle"],
            json!("idle")
        );

        // Update surface -> cached Arc refreshes to a new pointer with bumped generation!
        srv.update_surface(UpdateSurfacePatch::new().with_workspace_instructions(Some("v2".into())))
            .await
            .unwrap();
        let md3 = srv.model_defaults();
        assert!(!Arc::ptr_eq(&md1, &md3));
        assert_eq!(md3.generation, md1.generation + 1);

        sess_reopen.close().await;
        srv.close().await;
    }

    // 3. `ConversationHandle::when_idle`: waits ONLY for its own conversation while sibling is busy!
    {
        let dir = TempDir::new().unwrap();
        let slow_entered = Arc::new(Notify::new());
        let slow_entered_t = Arc::clone(&slow_entered);
        let slow_release = Arc::new(Notify::new());
        let slow_release_t = Arc::clone(&slow_release);

        let hold_tool = define_tool(ToolOptions::new(
            "hold_sibling",
            "holds until released",
            json!({"type": "object", "properties": {}}),
            Arc::new(move |_args, _ctx| {
                let e = Arc::clone(&slow_entered_t);
                let r = Arc::clone(&slow_release_t);
                Box::pin(async move {
                    e.notify_one();
                    r.notified().await;
                    Ok(json!({"done": true}))
                })
            }),
        ))
        .unwrap();

        let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| async move {
            let sys = req_sys(&req);
            let msgs = req["payload"]["messages"].as_array().cloned().unwrap_or_default();
            if sys.contains("ROLE_SLOW") && !msgs.iter().any(|m| m["role"] == "tool") {
                return Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "tc_hold", "name": "hold_sibling", "arguments": "{}"}]
                })]));
            }
            Ok(stream_events(vec![json!({
                "type": "result",
                "text": "sibling-done",
                "stop": "stop"
            })]))
        }));

        let mut p_main = ProfileOptions::new("main", "ROLE_MAIN", "prov/m1");
        p_main.tools = vec!["hold_sibling".into()];
        p_main.delegation = Some(deleg_opts(vec!["slow", "fast"], 2, 5));
        let mut p_slow = ProfileOptions::new("slow", "ROLE_SLOW", "prov/m1");
        p_slow.tools = vec!["hold_sibling".into()];
        let p_fast = ProfileOptions::new("fast", "ROLE_FAST", "prov/m1");

        let mut opts = server_opts(
            dir.path(),
            vec![
                define_profile(p_main).unwrap(),
                define_profile(p_slow).unwrap(),
                define_profile(p_fast).unwrap(),
            ],
            vec![make_provider_two_models()],
        );
        opts.registered_tools = vec![hold_tool];
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();

        let mut co_slow = CreateConversationOptions::new("slow");
        co_slow.conversation_id = Some("c_slow".into());
        co_slow.parent_id = Some("main".into());
        let h_slow = sess.conversations().create(co_slow).await.unwrap();

        let mut co_fast = CreateConversationOptions::new("fast");
        co_fast.conversation_id = Some("c_fast".into());
        co_fast.parent_id = Some("main".into());
        let h_fast = sess.conversations().create(co_fast).await.unwrap();

        h_slow.submit("block-slow", None).await.unwrap();
        tokio::time::timeout(Duration::from_secs(3), slow_entered.notified())
            .await
            .expect("c_slow should enter hold_sibling tool");
        assert_eq!(h_slow.record().unwrap()["lifecycle"], json!("active"));

        fn assert_send<F: Future + Send>(f: F) -> F {
            f
        }
        h_fast.submit("run-fast", None).await.unwrap();
        // `h_fast.when_idle(...)` MUST be `Send` and return immediately once `c_fast` settles,
        // EVEN WHILE `c_slow` is still active!
        assert_send(h_fast.when_idle(Some(Duration::from_secs(3))))
            .await
            .unwrap();
        assert_eq!(h_fast.record().unwrap()["lifecycle"], json!("idle"));
        assert_eq!(
            h_slow.record().unwrap()["lifecycle"],
            json!("active"),
            "c_slow must still be active when c_fast.when_idle() returns!"
        );

        slow_release.notify_one();
        h_slow.when_idle(Some(Duration::from_secs(3))).await.unwrap();
        assert_eq!(h_slow.record().unwrap()["lifecycle"], json!("idle"));

        sess.close().await;
        srv.close().await;
    }
}

#[tokio::test]
async fn r4_p0_1_close_retry_after_batch1_crash_and_nested_descendant_intent() {
    let make_hitl_opts = |dir: &Path| {
        let mut p_main = ProfileOptions::new("main", "Main", "prov/m1");
        p_main.delegation = Some(deleg_opts(vec!["worker", "hitl_node"], 4, 100));
        let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/m1");
        p_worker.delegation = Some(deleg_opts(vec!["worker", "hitl_node"], 4, 100));
        let mut p_hitl = ProfileOptions::new("hitl_node", "ROLE_HITL", "prov/m1");
        p_hitl.delegation = Some(deleg_opts(vec!["worker"], 4, 100));
        p_hitl.human_interaction = Some(hitl_ask_opts(60_000));

        let proto: Arc<dyn Protocol> = Arc::new(FnProtocol(move |req: Value| async move {
            let sys = req_sys(&req);
            let msgs = req["payload"]["messages"].as_array().cloned().unwrap_or_default();
            if sys.contains("ROLE_HITL") && !msgs.iter().any(|m| m["role"] == "tool") {
                return Ok(stream_events(vec![json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{
                        "id": "tc_hitl_ask",
                        "name": "ask_user",
                        "arguments": r#"{"question":"Pending before Batch-1 crash?"}"#
                    }]
                })]));
            }
            Ok(stream_events(vec![json!({
                "type": "result",
                "text": "ok",
                "stop": "stop"
            })]))
        }));

        let mut opts = server_opts(
            dir,
            vec![
                define_profile(p_main).unwrap(),
                define_profile(p_worker).unwrap(),
                define_profile(p_hitl).unwrap(),
            ],
            vec![make_provider_two_models()],
        );
        opts.protocol = Some(proto);
        opts
    };

    let big_meta = json!({"pad": "Y".repeat(12_000)});
    let child_count = 55usize;

    // ------------------------------------------------------------------------
    // Case A: Retry `conversations().terminate("conv_a")` directly after a Batch-1 crash
    // where `conv_a` was ALREADY sealed `"closed"` in Batch 1 while its Phase 2/3 records
    // (running turn, running call, unpaired assistant(toolCalls), pending ask_user HITL,
    // queued inbox, queued followUp directive) were NOT yet committed!
    // ------------------------------------------------------------------------
    {
        let dir = TempDir::new().unwrap();
        let sid = "s-r4-p0-1-case-a";
        let srv = create_agent_server(make_hitl_opts(dir.path())).unwrap();
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some(sid.into());
        let sess = srv.create_session(cs).await.unwrap();

        let mut co_a = CreateConversationOptions::new("hitl_node");
        co_a.conversation_id = Some("conv_a".into());
        co_a.parent_id = Some("main".into());
        sess.conversations().create(co_a).await.unwrap();

        for i in 0..child_count {
            let mut co = CreateConversationOptions::new("worker");
            co.conversation_id = Some(format!("a_child_{i:03}"));
            co.parent_id = Some("conv_a".into());
            co.metadata = Some(big_meta.clone());
            sess.conversations().create(co).await.unwrap();
        }

        // Put `conv_a` into pending `ask_user` (running turn + running call + unpaired assistant
        // toolCalls + pending interaction), PLUS queue an inbox event and a followUp directive!
        sess.submit("trigger-hitl-a", Some("conv_a"), None).await.unwrap();
        let mut ask_iid = String::new();
        for _ in 0..100 {
            let pend = sess.interactions().list_pending(Some("conv_a")).unwrap();
            if let Some(first) = pend.first() {
                ask_iid = first["interactionId"].as_str().unwrap().to_owned();
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(!ask_iid.is_empty(), "conv_a must have pending ask_user");

        let mut pe = PostToInboxOptions::new("host", "queued-inbox-for-a");
        pe.conversation_id = Some("conv_a".into());
        sess.post_to_inbox(pe).await.unwrap();
        sess.directive(
            "followUp",
            vec![DirectiveBehavior::Message("queued-followup-for-a".into()).to_json()],
            dir_opts("conv_a"),
        )
        .await
        .unwrap();

        // Snapshot the live journal right while `conv_a` is blocked on `ask_user` (exact SIGKILL
        // crash state with running turn, running call, unpaired assistant(toolCalls), pending
        // `ask_user`, queued inbox, and queued followUp directive), then close the live server.
        let sigkill_bytes =
            fs::read(dir.path().join("sessions").join(sid).join("journal.jsonl")).unwrap();
        sess.close().await;
        srv.close().await;

        // Reopen the SIGKILL snapshot (ZERO live drivers!) and execute wide `close("conv_a")`
        // (> 512 KiB) so Batch 1 seals `conv_a` + `subtree-close:conv_a (closing)` while ALL of
        // `conv_a`'s Phase 2/3 settlements land in Batch 2+!
        let mid_dir = TempDir::new().unwrap();
        let mid_sess_dir = mid_dir.path().join("sessions").join(sid);
        fs::create_dir_all(&mid_sess_dir).unwrap();
        fs::write(mid_sess_dir.join("journal.jsonl"), &sigkill_bytes).unwrap();
        let srv_mid = create_agent_server(make_hitl_opts(mid_dir.path())).unwrap();
        let sess_mid = srv_mid.open_session(sid).await.unwrap();
        sess_mid.conversations().terminate("conv_a").await.unwrap();
        sess_mid.close().await;
        srv_mid.close().await;

        let lines = read_journal_lines(mid_dir.path(), sid);
        let b1 = lines
            .iter()
            .position(|l| {
                let row: Value = serde_json::from_str(l).unwrap();
                row["changes"].as_array().unwrap().iter().any(|c| {
                    c["id"] == "subtree-close:conv_a" && c["value"]["status"] == "closing"
                })
            })
            .expect("Batch 1 must write subtree-close:conv_a (closing)");

        // Truncate right after Batch 1 to simulate crash!
        let crash_dir = TempDir::new().unwrap();
        let crash_sess_dir = crash_dir.path().join("sessions").join(sid);
        fs::create_dir_all(&crash_sess_dir).unwrap();
        let truncated = lines[..=b1].join("\n") + "\n";
        fs::write(crash_sess_dir.join("journal.jsonl"), truncated).unwrap();

        let srv_c = create_agent_server(make_hitl_opts(crash_dir.path())).unwrap();
        let sess_c = srv_c.open_session(sid).await.unwrap();

        let orig_a = sess_c.conversation("conv_a").unwrap().record().unwrap();
        assert_eq!(orig_a["lifecycle"], json!("closed"));
        let orig_closed_at = orig_a["closedAt"].clone();
        let orig_msg_count = orig_a["messageCount"].as_u64().unwrap();
        assert!(
            !sess_c.interactions().list_pending(Some("conv_a")).unwrap().is_empty(),
            "sanity: Batch-1 crash MUST leave conv_a's pending ask_user unsettled"
        );
        assert!(
            sess_c
                .turns(Some("conv_a"))
                .unwrap()
                .iter()
                .any(|t| t["status"] == "running"),
            "sanity: Batch-1 crash MUST leave conv_a's running turn unsettled"
        );

        // Retry `conversations().terminate("conv_a")` directly (WITHOUT calling `recover()`)!
        let close_res = sess_c.conversations().terminate("conv_a").await.unwrap();
        assert_eq!(close_res["lifecycle"], json!("closed"));
        assert_eq!(
            close_res["closedAt"], orig_closed_at,
            "P0-1 Case A: already-closed node MUST preserve its original closedAt"
        );

        // ALL Phase 2/3 residuals on already-closed `conv_a` MUST be settled!
        assert!(
            sess_c.interactions().list_pending(Some("conv_a")).unwrap().is_empty(),
            "P0-1 Case A: conv_a pending ask_user MUST be cancelled"
        );
        assert!(
            sess_c
                .turns(Some("conv_a"))
                .unwrap()
                .iter()
                .all(|t| t["status"] == "cancelled"),
            "P0-1 Case A: conv_a running turn MUST be cancelled"
        );
        let a_msgs = sess_c.messages(Some("conv_a")).unwrap();
        assert!(
            a_msgs.iter().any(|m| m["role"] == "tool" && m["isError"] == json!(true)),
            "P0-1 Case A: conv_a unpaired ask_user MUST have paired tool cancel receipt: {a_msgs:?}"
        );
        let post_a = sess_c.conversation("conv_a").unwrap().record().unwrap();
        assert!(
            post_a["messageCount"].as_u64().unwrap() > orig_msg_count,
            "P0-1 Case A: conv_a messageCount MUST advance for paired cancel receipt"
        );
        for i in 0..child_count {
            let cid = format!("a_child_{i:03}");
            assert_eq!(
                sess_c.conversation(&cid).unwrap().record().unwrap()["lifecycle"],
                json!("closed")
            );
        }
        assert_eq!(
            latest_journal_record(crash_dir.path(), sid, "subtree-close:conv_a").unwrap()["status"],
            json!("completed")
        );

        // Session MUST now be `pointReady == true` (`rebind` and `fork_session` succeed)!
        sess_c.rebind(None, None).await.unwrap();
        let forked = srv_c
            .fork_session(sid, ForkSessionOptions::default())
            .await
            .unwrap();
        forked.close().await;

        // Subsequent idempotent `close("conv_a")` stays clean and preserves `closedAt`.
        let idem = sess_c.conversations().terminate("conv_a").await.unwrap();
        assert_eq!(idem["closedAt"], orig_closed_at);

        sess_c.close().await;
        srv_c.close().await;
    }

    // ------------------------------------------------------------------------
    // Case B: Ancestor `conversations().terminate("anc_a")` over a crashed descendant
    // `subtree-close:mid_b` (`anc_a -> mid_b -> g_000..g_054`), where `mid_b` was sealed
    // in Batch 1 with active Phase 2/3 residuals and some `g_i` remain unclosed!
    // ------------------------------------------------------------------------
    {
        let dir = TempDir::new().unwrap();
        let sid = "s-r4-p0-1-case-b";
        let srv = create_agent_server(make_hitl_opts(dir.path())).unwrap();
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some(sid.into());
        let sess = srv.create_session(cs).await.unwrap();

        let mut co_a = CreateConversationOptions::new("worker");
        co_a.conversation_id = Some("anc_a".into());
        co_a.parent_id = Some("main".into());
        sess.conversations().create(co_a).await.unwrap();

        let mut co_b = CreateConversationOptions::new("hitl_node");
        co_b.conversation_id = Some("mid_b".into());
        co_b.parent_id = Some("anc_a".into());
        sess.conversations().create(co_b).await.unwrap();

        for i in 0..child_count {
            let mut co = CreateConversationOptions::new("worker");
            co.conversation_id = Some(format!("g_{i:03}"));
            co.parent_id = Some("mid_b".into());
            co.metadata = Some(big_meta.clone());
            sess.conversations().create(co).await.unwrap();
        }

        // Give `mid_b` active residuals (pending ask_user + queued inbox + queued followUp).
        sess.submit("trigger-hitl-b", Some("mid_b"), None).await.unwrap();
        let mut ask_iid = String::new();
        for _ in 0..100 {
            let pend = sess.interactions().list_pending(Some("mid_b")).unwrap();
            if let Some(first) = pend.first() {
                ask_iid = first["interactionId"].as_str().unwrap().to_owned();
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(!ask_iid.is_empty(), "mid_b must have pending ask_user");

        let mut pe = PostToInboxOptions::new("host", "queued-inbox-for-b");
        pe.conversation_id = Some("mid_b".into());
        sess.post_to_inbox(pe).await.unwrap();
        sess.directive(
            "followUp",
            vec![DirectiveBehavior::Message("queued-followup-for-b".into()).to_json()],
            dir_opts("mid_b"),
        )
        .await
        .unwrap();

        // Snapshot live journal right while `mid_b` is blocked on `ask_user` (SIGKILL state),
        // reopen with zero live drivers, run wide `close("mid_b")`, and truncate after Batch 1!
        let sigkill_bytes =
            fs::read(dir.path().join("sessions").join(sid).join("journal.jsonl")).unwrap();
        sess.close().await;
        srv.close().await;

        let mid_dir = TempDir::new().unwrap();
        let mid_sess_dir = mid_dir.path().join("sessions").join(sid);
        fs::create_dir_all(&mid_sess_dir).unwrap();
        fs::write(mid_sess_dir.join("journal.jsonl"), &sigkill_bytes).unwrap();
        let srv_mid = create_agent_server(make_hitl_opts(mid_dir.path())).unwrap();
        let sess_mid = srv_mid.open_session(sid).await.unwrap();
        sess_mid.conversations().terminate("mid_b").await.unwrap();
        sess_mid.close().await;
        srv_mid.close().await;

        let lines = read_journal_lines(mid_dir.path(), sid);
        let b1 = lines
            .iter()
            .position(|l| {
                let row: Value = serde_json::from_str(l).unwrap();
                row["changes"].as_array().unwrap().iter().any(|c| {
                    c["id"] == "subtree-close:mid_b" && c["value"]["status"] == "closing"
                })
            })
            .expect("Batch 1 must write subtree-close:mid_b (closing)");

        let crash_dir = TempDir::new().unwrap();
        let crash_sess_dir = crash_dir.path().join("sessions").join(sid);
        fs::create_dir_all(&crash_sess_dir).unwrap();
        let truncated = lines[..=b1].join("\n") + "\n";
        fs::write(crash_sess_dir.join("journal.jsonl"), truncated).unwrap();

        let srv_c = create_agent_server(make_hitl_opts(crash_dir.path())).unwrap();
        let sess_c = srv_c.open_session(sid).await.unwrap();
        let orig_b_closed_at = sess_c.conversation("mid_b").unwrap().record().unwrap()["closedAt"]
            .clone();
        assert_eq!(
            sess_c.conversation("anc_a").unwrap().record().unwrap()["lifecycle"],
            json!("idle")
        );

        // Close ancestor `anc_a` directly over crashed descendant `subtree-close:mid_b`!
        sess_c.conversations().terminate("anc_a").await.unwrap();

        assert_eq!(
            sess_c.conversation("anc_a").unwrap().record().unwrap()["lifecycle"],
            json!("closed")
        );
        let post_b = sess_c.conversation("mid_b").unwrap().record().unwrap();
        assert_eq!(post_b["lifecycle"], json!("closed"));
        assert_eq!(
            post_b["closedAt"], orig_b_closed_at,
            "P0-1 Case B: mid_b MUST preserve original closedAt"
        );
        assert!(
            sess_c.interactions().list_pending(Some("mid_b")).unwrap().is_empty(),
            "P0-1 Case B: mid_b pending ask_user MUST be cancelled"
        );
        assert!(
            sess_c
                .turns(Some("mid_b"))
                .unwrap()
                .iter()
                .all(|t| t["status"] == "cancelled"),
            "P0-1 Case B: mid_b running turn MUST be cancelled"
        );
        assert!(
            sess_c
                .messages(Some("mid_b"))
                .unwrap()
                .iter()
                .any(|m| m["role"] == "tool" && m["isError"] == json!(true)),
            "P0-1 Case B: mid_b unpaired ask_user MUST be paired"
        );
        for i in 0..child_count {
            let cid = format!("g_{i:03}");
            assert_eq!(
                sess_c.conversation(&cid).unwrap().record().unwrap()["lifecycle"],
                json!("closed"),
                "P0-1 Case B: descendant {cid} MUST be closed"
            );
        }
        assert_eq!(
            latest_journal_record(crash_dir.path(), sid, "subtree-close:mid_b").unwrap()["status"],
            json!("completed"),
            "P0-1 Case B: nested descendant subtree-close:mid_b MUST be completed (NOT orphaned!)"
        );

        // Session MUST be `pointReady == true` -> `rebind()` and `fork_session()` succeed!
        sess_c.rebind(None, None).await.unwrap();
        let forked = srv_c
            .fork_session(sid, ForkSessionOptions::default())
            .await
            .unwrap();
        forked.close().await;

        sess_c.close().await;
        srv_c.close().await;
    }
}

#[tokio::test]
async fn r4_p1_2_rewind_clears_and_restores_subtree_close_intent() {
    let dir = TempDir::new().unwrap();
    let sid = "s-r4-p1-2-rewind-intent";

    let mut p_main = ProfileOptions::new("main", "Main", "prov/m1");
    p_main.delegation = Some(deleg_opts(vec!["worker"], 3, 100));
    let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/m1");
    p_worker.delegation = Some(deleg_opts(vec!["worker"], 3, 100));
    let mut opts = server_opts(
        dir.path(),
        vec![define_profile(p_main).unwrap(), define_profile(p_worker).unwrap()],
        vec![make_provider_two_models()],
    );
    opts.protocol = Some(simple_reply_protocol("rewind-ok"));
    let srv = create_agent_server(opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some(sid.into());
    let sess = srv.create_session(cs).await.unwrap();

    // Create `parent_c` + 55 wide children (> 512 KiB so closing emits `subtree-close:parent_c`).
    let mut co_p = CreateConversationOptions::new("worker");
    co_p.conversation_id = Some("parent_c".into());
    co_p.parent_id = Some("main".into());
    sess.conversations().create(co_p).await.unwrap();

    let big_meta = json!({"pad": "Z".repeat(12_000)});
    let child_count = 55usize;
    for i in 0..child_count {
        let mut co = CreateConversationOptions::new("worker");
        co.conversation_id = Some(format!("rw_child_{i:03}"));
        co.parent_id = Some("parent_c".into());
        co.metadata = Some(big_meta.clone());
        sess.conversations().create(co).await.unwrap();
    }

    // Complete a turn to establish a safePoint BEFORE the wide subtree close.
    sess.submit("before-wide-close", Some("main"), None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let sp_before = sess
        .safe_points(None)
        .unwrap()
        .last()
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Run wide close (`> 512 KiB`) which creates `subtree-close:parent_c` (closing -> completed)
    // and then complete another turn to create a safePoint AFTER the wide close.
    sess.conversations().terminate("parent_c").await.unwrap();
    assert_eq!(
        latest_journal_record(dir.path(), sid, "subtree-close:parent_c").unwrap()["status"],
        json!("completed")
    );
    sess.submit("after-wide-close", Some("main"), None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let sp_after = sess
        .safe_points(None)
        .unwrap()
        .last()
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // 1. Rewind back to `sp_before`: MUST tombstone `subtree-close:parent_c` to `null`!
    sess.rewind(&sp_before, None, None).await.unwrap();
    assert_eq!(
        latest_journal_record(dir.path(), sid, "subtree-close:parent_c"),
        Some(Value::Null),
        "P1-2: rewind to pre-close safePoint MUST tombstone branch-scoped subtree-close:<cid> to null"
    );
    assert_eq!(
        sess.conversation("parent_c").unwrap().record().unwrap()["lifecycle"],
        json!("idle")
    );
    assert_eq!(
        sess.conversation("rw_child_000").unwrap().record().unwrap()["lifecycle"],
        json!("idle")
    );
    sess.rebind(None, None).await.unwrap();

    // 2. Rewind back to `sp_after`: MUST restore `subtree-close:parent_c` (`completed`) and closed subtree!
    sess.rewind(&sp_after, None, None).await.unwrap();
    assert_eq!(
        latest_journal_record(dir.path(), sid, "subtree-close:parent_c").unwrap()["status"],
        json!("completed"),
        "P1-2: rewind to post-close safePoint MUST restore branch-scoped subtree-close:<cid>"
    );
    assert_eq!(
        sess.conversation("parent_c").unwrap().record().unwrap()["lifecycle"],
        json!("closed")
    );
    let forked = srv
        .fork_session(sid, ForkSessionOptions::default())
        .await
        .unwrap();
    forked.close().await;

    sess.close().await;
    srv.close().await;
}
