//! v1.1.0 pre-release review adversarial regression suite covering all 9 verified Rust defects:
//! 1. Persisted `call.replay: "safe" | "unsafe"` at admission/dispatch; recovery/cancel/close NEVER
//!    re-read post-restart host tool definitions (and legacy records default conservatively to unsafe
//!    except built-in system tools).
//! 2. Crash recovery preserves confirmed `resolved` HITL interactions (`ask_user` answered &
//!    `tool_approval` denied; approved `tool_approval` falls through to `dispatchStarted` + `replay`)
//!    on crashed `active` conversations.
//! 3. Cancel-safe `AgentServer::close()`: dropping the first `close().await` future mid-teardown
//!    never aborts teardown or broadcasts premature completion; subsequent `close().await` waits
//!    until teardown and volume lock release actually finish.
//! 4. `delete_session()` propagates filesystem deletion errors (`503 storage-failed`) while still
//!    releasing locks cleanly (both cold and open-session flat delete in read-only directory).
//! 5. Wire overflow classification accepts integer-valued JSON float/exponent numeric `code`
//!    (`400.0`, `4e2`, `413.0`) while rejecting `400.5`, `404.0`, `422.0`.
//! 6. Non-2xx error body read cap raised to `64 KiB` (`65,536` B) and NEVER falls back to plain-text
//!    matching or `upstream.message` on truncated (`> 64 KiB`) or malformed JSON-like bodies.
//! 7. Pure-syntax directive normalization + canonical fingerprint decoupled from live-surface
//!    validation so hot-removing a skill/tool/preset never breaks idempotent replay.
//! 8. Leaf `reparent()` always commits in ONE atomic batch (zero `subtree-reparent:*` barrier even
//!    for `650 KiB` / `~950 KiB` leaf conversations); large non-leaf root splits Batch 0 (`[intent]`)
//!    from Batch 1 (`[root_change]`) and recovers cleanly even after a Batch 0 crash.
//! 9. `conversations.create()` and `conversation_spawn` reject with `409 invalid-reparent`
//!    (`reason: "reparent-recovery-pending"`) while an active `subtree-reparent:*` barrier exists.

mod common;

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, ApprovalPolicy, BackgroundOptions, CreateConversationOptions,
    CreateSessionOptions, DefaultProtocol, DelegationOptions, DirectiveBehavior, DirectiveOptions,
    HumanInteractionOptions, KnowledgeOptions, ProfileOptions, Protocol, SettleDecision,
    SettlePolicyFn, SkillDefinition, StorageLayout, StorageOptions, ToolBackground, ToolDelivery,
    ToolDiscoveryMode, ToolGroupUpdate, ToolOptions, ToolPoolConfig, ToolPoolMode,
    UpdateSurfacePatch, create_agent_server, define_profile, define_tool,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

use common::{MockProtocol, default_provider, text_reply, tool_reply};

// ==================== Helpers ====================

fn journal_path_per_dir(root: &Path, sid: &str) -> std::path::PathBuf {
    root.join("sessions").join(sid).join("journal.jsonl")
}

fn read_journal_rows(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .collect()
}

fn write_journal_rows(path: &Path, rows: &[Value]) {
    let mut out = String::new();
    for r in rows {
        out.push_str(&serde_json::to_string(r).unwrap());
        out.push('\n');
    }
    fs::write(path, out).unwrap();
}

struct RawHttpReply {
    status: u16,
    content_type: &'static str,
    body: Vec<u8>,
}

impl RawHttpReply {
    fn new(status: u16, content_type: &'static str, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            content_type,
            body: body.into(),
        }
    }
}

async fn spawn_scripted_http(replies: Vec<RawHttpReply>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let queue = Arc::new(Mutex::new(VecDeque::from(replies)));
    let q_bg = Arc::clone(&queue);
    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let Some(reply) = q_bg.lock().unwrap().pop_front() else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut content_length: usize = 0;
                let mut header_end: Option<usize> = None;
                loop {
                    match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            buf.extend_from_slice(&tmp[..n]);
                            if header_end.is_none()
                                && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                            {
                                header_end = Some(pos + 4);
                                let hdr_str = String::from_utf8_lossy(&buf[..pos]);
                                for line in hdr_str.lines() {
                                    if let Some((k, v)) = line.split_once(':')
                                        && k.trim().eq_ignore_ascii_case("content-length")
                                    {
                                        content_length = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                            if let Some(hend) = header_end
                                && buf.len() >= hend + content_length
                            {
                                break;
                            }
                        }
                    }
                }
                let head = format!(
                    "HTTP/1.1 {} Test\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    reply.status,
                    reply.content_type,
                    reply.body.len()
                );
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(&reply.body).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    (format!("http://{addr}/v1"), handle)
}

fn chat_provider(base_url: &str) -> Value {
    json!({
        "id": "live",
        "type": "chat-completions",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "m1", "contextTokens": 32768, "maxOutputTokens": 4096}],
    })
}

// ==================== Fix 1: Persisted call.replay ====================

#[tokio::test]
async fn fix1_persisted_call_replay_immune_to_post_restart_redefinition_and_legacy_records() {
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());

    let entered_c = Arc::clone(&entered);
    let release_c = Arc::clone(&release);
    let mut unsafe_opts = ToolOptions::new(
        "mutate_ext",
        "Non-idempotent external write",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_args, _ctx| {
            let e = Arc::clone(&entered_c);
            let r = Arc::clone(&release_c);
            Box::pin(async move {
                e.notify_one();
                r.notified().await;
                Ok(json!({"ok": true}))
            })
        }),
    );
    unsafe_opts.idempotent = Some(false);
    let unsafe_tool = define_tool(unsafe_opts).unwrap();

    let mut safe_opts = ToolOptions::new(
        "read_ext",
        "Idempotent external read",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_args, _ctx| Box::pin(async { Ok(json!({"ok": true})) })),
    );
    safe_opts.idempotent = Some(true);
    let safe_tool = define_tool(safe_opts).unwrap();

    let mut prof_opts = ProfileOptions::new("main", "test", "prov/fast");
    prof_opts.tools = vec!["mutate_ext".into(), "read_ext".into()];
    let profile = define_profile(prof_opts).unwrap();

    let proto = MockProtocol::from_responses(vec![
        tool_reply(vec![json!({"id": "c_unsafe", "name": "mutate_ext", "arguments": "{}"})]),
        text_reply("done"),
    ]);

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![profile.clone()], vec![default_provider()]);
    srv_opts.registered_tools = vec![unsafe_tool, safe_tool];
    srv_opts.protocol = Some(proto);
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
    let srv = create_agent_server(srv_opts).unwrap();

    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s_replay".into());
    let sess = srv.create_session(cs).await.unwrap();
    sess.submit("call mutate", None, None).await.unwrap();

    // Wait until mutate_ext has crossed dispatchStarted = true and entered execute().
    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .expect("mutate_ext must start executing");

    // Snapshot crashed journal right here (while mutate_ext is running & dispatched).
    let live_jpath = journal_path_per_dir(dir.path(), "s_replay");
    let rows = read_journal_rows(&live_jpath);

    // Verify `"replay": "unsafe"` was durably persisted onto `call:<ref>`!
    let mut persisted_replay = None;
    let mut call_ref_found = None;
    for r in &rows {
        for ch in r["changes"].as_array().into_iter().flatten() {
            if let Some(id) = ch["id"].as_str()
                && id.starts_with("call:")
                && ch["value"]["name"] == json!("mutate_ext")
                && ch["value"]["dispatchStarted"] == json!(true)
            {
                persisted_replay = ch["value"]["replay"].as_str().map(str::to_owned);
                call_ref_found = ch["value"]["callRef"].as_str().map(str::to_owned);
            }
        }
    }
    assert_eq!(
        persisted_replay.as_deref(),
        Some("unsafe"),
        "call:* MUST persist replay: 'unsafe' at dispatch"
    );
    let call_ref = call_ref_found.unwrap();

    // Part A: Live cancel while mutate_ext is dispatched -> result-unknown + effectUncertain: true
    sess.cancel_conversation("main", true, None).await.unwrap();
    release.notify_waiters();
    sess.when_idle(Some(Duration::from_secs(3))).await.unwrap();
    let live_facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    let f_live = live_facts
        .iter()
        .find(|f| f["callRef"] == json!(call_ref))
        .unwrap();
    assert_eq!(f_live["status"], json!("failed"));
    assert_eq!(f_live["error"]["code"], json!("result-unknown"));
    assert_eq!(f_live["effectUncertain"], json!(true));
    sess.close().await;
    srv.close().await;

    // Part B: Crash recovery where post-restart server RE-REGISTERS `mutate_ext` as idempotent=true!
    // Persisted `call.replay: "unsafe"` MUST still yield `interrupted-unknown` + `effectUncertain: true`!
    let crash_dir = tempfile::tempdir().unwrap();
    let crash_jpath = journal_path_per_dir(crash_dir.path(), "s_replay");
    fs::create_dir_all(crash_jpath.parent().unwrap()).unwrap();
    write_journal_rows(&crash_jpath, &rows);

    let mut redef_safe_opts = ToolOptions::new(
        "mutate_ext",
        "Now declared idempotent after restart",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_args, _ctx| Box::pin(async { Ok(json!({"ok": true})) })),
    );
    redef_safe_opts.idempotent = Some(true);
    let redef_safe_tool = define_tool(redef_safe_opts).unwrap();

    let mut read_opts2 = ToolOptions::new(
        "read_ext",
        "Idempotent external read",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_args, _ctx| Box::pin(async { Ok(json!({"ok": true})) })),
    );
    read_opts2.idempotent = Some(true);
    let read_tool2 = define_tool(read_opts2).unwrap();

    let mut srv2_opts = AgentServerOptions::new(
        crash_dir.path(),
        vec![profile.clone()],
        vec![default_provider()],
    );
    srv2_opts.registered_tools = vec![redef_safe_tool.clone(), read_tool2.clone()];
    srv2_opts.protocol = Some(MockProtocol::from_responses(vec![text_reply("after")]));
    srv2_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
    let srv2 = create_agent_server(srv2_opts).unwrap();

    let sess2 = srv2.open_session("s_replay").await.unwrap();
    sess2.recover().await.unwrap();
    let facts2 = sess2.tool_facts(Some("main"), None, None, 0).unwrap();
    let f2 = facts2
        .iter()
        .find(|f| f["callRef"] == json!(call_ref))
        .unwrap();
    assert_eq!(f2["status"], json!("failed"));
    assert_eq!(
        f2["error"]["code"],
        json!("interrupted-unknown"),
        "post-restart re-registration as idempotent MUST NOT relax persisted replay: unsafe"
    );
    assert_eq!(f2["effectUncertain"], json!(true));
    sess2.close().await;
    srv2.close().await;

    // Part C: Legacy v1.0.0 record (missing `"replay"` field) on a host tool currently registered as
    // `idempotent = true` MUST conservatively classify as `interrupted-unknown` + `effectUncertain: true`
    // (NEVER fall back to live host tool definition), whereas a legacy built-in system tool without
    // `"replay"` classifies as `interrupted-by-crash` without `effectUncertain`!
    let legacy_dir = tempfile::tempdir().unwrap();
    let legacy_jpath = journal_path_per_dir(legacy_dir.path(), "s_replay");
    fs::create_dir_all(legacy_jpath.parent().unwrap()).unwrap();
    let mut legacy_rows = rows.clone();
    for r in &mut legacy_rows {
        for ch in r["changes"].as_array_mut().into_iter().flatten() {
            if ch["id"].as_str().is_some_and(|s| s.starts_with("call:"))
                && let Some(obj) = ch["value"].as_object_mut()
            {
                obj.remove("replay");
                obj.insert("name".into(), json!("read_ext"));
            }
        }
    }
    write_journal_rows(&legacy_jpath, &legacy_rows);

    let mut srv3_opts = AgentServerOptions::new(
        legacy_dir.path(),
        vec![profile.clone()],
        vec![default_provider()],
    );
    srv3_opts.registered_tools = vec![redef_safe_tool.clone(), read_tool2.clone()];
    srv3_opts.protocol = Some(MockProtocol::from_responses(vec![text_reply("after")]));
    srv3_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
    let srv3 = create_agent_server(srv3_opts).unwrap();
    let sess3 = srv3.open_session("s_replay").await.unwrap();
    sess3.recover().await.unwrap();
    let facts3 = sess3.tool_facts(Some("main"), None, None, 0).unwrap();
    let f3 = facts3
        .iter()
        .find(|f| f["callRef"] == json!(call_ref))
        .unwrap();
    assert_eq!(
        f3["error"]["code"],
        json!("interrupted-unknown"),
        "legacy v1.0.0 host call missing replay MUST conservatively default to unsafe"
    );
    assert_eq!(f3["effectUncertain"], json!(true));
    sess3.close().await;
    srv3.close().await;

    // Built-in system tool without `"replay"` (legacy) -> `interrupted-by-crash`, NO `effectUncertain`.
    let sys_dir = tempfile::tempdir().unwrap();
    let sys_jpath = journal_path_per_dir(sys_dir.path(), "s_replay");
    fs::create_dir_all(sys_jpath.parent().unwrap()).unwrap();
    let mut sys_rows = rows;
    for r in &mut sys_rows {
        for ch in r["changes"].as_array_mut().into_iter().flatten() {
            if ch["id"].as_str().is_some_and(|s| s.starts_with("call:"))
                && let Some(obj) = ch["value"].as_object_mut()
            {
                obj.remove("replay");
                obj.insert("name".into(), json!("read_artifact"));
            }
        }
    }
    write_journal_rows(&sys_jpath, &sys_rows);

    let mut srv4_opts =
        AgentServerOptions::new(sys_dir.path(), vec![profile], vec![default_provider()]);
    srv4_opts.registered_tools = vec![redef_safe_tool, read_tool2];
    srv4_opts.protocol = Some(MockProtocol::from_responses(vec![text_reply("after")]));
    srv4_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
    let srv4 = create_agent_server(srv4_opts).unwrap();
    let sess4 = srv4.open_session("s_replay").await.unwrap();
    sess4.recover().await.unwrap();
    let facts4 = sess4.tool_facts(Some("main"), None, None, 0).unwrap();
    let f4 = facts4
        .iter()
        .find(|f| f["callRef"] == json!(call_ref))
        .unwrap();
    assert_eq!(f4["error"]["code"], json!("interrupted-by-crash"));
    assert!(f4.get("effectUncertain").is_none());
    sess4.close().await;
    srv4.close().await;
}

// ==================== Fix 2: Active Conversation Resolved HITL Recovery ====================

#[tokio::test]
async fn fix2_active_conversation_crash_recovery_preserves_resolved_hitl() {
    // Part A: `ask_user` resolved on disk before crash on an `active` conversation!
    let dir_a = tempfile::tempdir().unwrap();
    let mut prof_a = ProfileOptions::new("main", "hitl", "prov/fast");
    prof_a.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(30_000),
        on_ask_timeout: None,
        approval_policy: Some(ApprovalPolicy::Always),
        approval_timeout_ms: Some(30_000),
    });
    let mut tool_opts = ToolOptions::new(
        "danger_op",
        "Requires approval",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_args, _ctx| Box::pin(async { Ok(json!({"executed": true})) })),
    );
    tool_opts.idempotent = Some(false);
    let danger_tool = define_tool(tool_opts).unwrap();
    prof_a.tools = vec!["danger_op".into()];
    let profile = define_profile(prof_a).unwrap();

    let proto_a = MockProtocol::from_responses(vec![
        tool_reply(vec![json!({
            "id": "ask_1",
            "name": "ask_user",
            "arguments": r#"{"question":"Proceed to deploy?"}"#
        })]),
        text_reply("deployed"),
    ]);

    let mut srv_opts =
        AgentServerOptions::new(dir_a.path(), vec![profile.clone()], vec![default_provider()]);
    srv_opts.registered_tools = vec![danger_tool.clone()];
    srv_opts.protocol = Some(proto_a);
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
    let srv_a = create_agent_server(srv_opts).unwrap();

    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s_ask".into());
    let sess_a = srv_a.create_session(cs).await.unwrap();
    let mut sub = sess_a.interactions().subscribe(true).unwrap();

    sess_a.submit("ask human", None, None).await.unwrap();
    let pending_ev = tokio::time::timeout(Duration::from_secs(3), sub.next())
        .await
        .unwrap()
        .unwrap();
    let iid = pending_ev["interactionId"].as_str().unwrap().to_owned();
    sess_a
        .interactions()
        .resolve(&iid, json!({"answer": "YES_SHIP_IT"}))
        .await
        .unwrap();
    sess_a.when_idle(Some(Duration::from_secs(3))).await.unwrap();
    sess_a.close().await;
    srv_a.close().await;

    // Truncate journal RIGHT AFTER the row that committed `interaction:<iid>` with `status: "resolved"`
    // (simulating crash after human resolve was durably committed, before call settlement & pairing!).
    let all_rows = read_journal_rows(&journal_path_per_dir(dir_a.path(), "s_ask"));
    let resolved_row_idx = all_rows
        .iter()
        .position(|r| {
            r["changes"].as_array().into_iter().flatten().any(|ch| {
                ch["id"] == json!(format!("interaction:{iid}"))
                    && ch["value"]["status"] == json!("resolved")
            })
        })
        .expect("journal must contain resolved interaction row");

    let crash_a = tempfile::tempdir().unwrap();
    let crash_a_jpath = journal_path_per_dir(crash_a.path(), "s_ask");
    fs::create_dir_all(crash_a_jpath.parent().unwrap()).unwrap();
    write_journal_rows(&crash_a_jpath, &all_rows[..=resolved_row_idx]);

    let mut srv_rec_opts =
        AgentServerOptions::new(crash_a.path(), vec![profile.clone()], vec![default_provider()]);
    srv_rec_opts.registered_tools = vec![danger_tool.clone()];
    srv_rec_opts.protocol = Some(MockProtocol::from_responses(vec![text_reply("ok")]));
    srv_rec_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
    let srv_rec = create_agent_server(srv_rec_opts).unwrap();
    let sess_rec = srv_rec.open_session("s_ask").await.unwrap();
    sess_rec.recover().await.unwrap();

    let facts = sess_rec.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(facts.len(), 1);
    assert_eq!(
        facts[0]["status"],
        json!("succeeded"),
        "confirmed resolved ask_user on crashed active conv MUST settle as succeeded"
    );
    let msgs = sess_rec.messages(Some("main")).unwrap();
    let tool_msg = msgs.iter().find(|m| m["role"] == json!("tool")).unwrap();
    assert_eq!(tool_msg["isError"], json!(false));
    let receipt_json: Value = serde_json::from_str(tool_msg["content"].as_str().unwrap()).unwrap();
    assert_eq!(receipt_json["status"], json!("answered"));
    assert_eq!(receipt_json["interactionId"], json!(iid));
    assert_eq!(receipt_json["answer"], json!("YES_SHIP_IT"));
    sess_rec.close().await;
    srv_rec.close().await;

    // Part B: `tool_approval` resolved with `approved: false` before crash on `active` conversation!
    let dir_b = tempfile::tempdir().unwrap();
    let proto_b = MockProtocol::from_responses(vec![
        tool_reply(vec![json!({"id": "da_1", "name": "danger_op", "arguments": "{}"})]),
        text_reply("denied-ok"),
    ]);
    let mut srv_b_opts =
        AgentServerOptions::new(dir_b.path(), vec![profile.clone()], vec![default_provider()]);
    srv_b_opts.registered_tools = vec![danger_tool.clone()];
    srv_b_opts.protocol = Some(proto_b);
    srv_b_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
    let srv_b = create_agent_server(srv_b_opts).unwrap();

    let mut cs_b = CreateSessionOptions::new("main");
    cs_b.session_id = Some("s_deny".into());
    let sess_b = srv_b.create_session(cs_b).await.unwrap();
    let mut sub_b = sess_b.interactions().subscribe(true).unwrap();

    sess_b.submit("run danger", None, None).await.unwrap();
    let pend_b = tokio::time::timeout(Duration::from_secs(3), sub_b.next())
        .await
        .unwrap()
        .unwrap();
    let iid_b = pend_b["interactionId"].as_str().unwrap().to_owned();
    sess_b
        .interactions()
        .resolve(
            &iid_b,
            json!({"approved": false, "reason": "policy forbids prod write"}),
        )
        .await
        .unwrap();
    sess_b.when_idle(Some(Duration::from_secs(3))).await.unwrap();
    sess_b.close().await;
    srv_b.close().await;

    let rows_b = read_journal_rows(&journal_path_per_dir(dir_b.path(), "s_deny"));
    let res_idx_b = rows_b
        .iter()
        .position(|r| {
            r["changes"].as_array().into_iter().flatten().any(|ch| {
                ch["id"] == json!(format!("interaction:{iid_b}"))
                    && ch["value"]["status"] == json!("resolved")
            })
        })
        .unwrap();

    let crash_b = tempfile::tempdir().unwrap();
    let crash_b_jpath = journal_path_per_dir(crash_b.path(), "s_deny");
    fs::create_dir_all(crash_b_jpath.parent().unwrap()).unwrap();
    write_journal_rows(&crash_b_jpath, &rows_b[..=res_idx_b]);

    let mut srv_b_rec_opts =
        AgentServerOptions::new(crash_b.path(), vec![profile.clone()], vec![default_provider()]);
    srv_b_rec_opts.registered_tools = vec![danger_tool.clone()];
    srv_b_rec_opts.protocol = Some(MockProtocol::from_responses(vec![text_reply("ok")]));
    srv_b_rec_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
    let srv_b_rec = create_agent_server(srv_b_rec_opts).unwrap();
    let sess_b_rec = srv_b_rec.open_session("s_deny").await.unwrap();
    sess_b_rec.recover().await.unwrap();

    let facts_b = sess_b_rec.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(facts_b[0]["status"], json!("failed"));
    assert_eq!(facts_b[0]["error"]["code"], json!("approval-denied"));
    let msgs_b = sess_b_rec.messages(Some("main")).unwrap();
    let tmsg_b = msgs_b.iter().find(|m| m["role"] == json!("tool")).unwrap();
    assert_eq!(tmsg_b["isError"], json!(true));
    let rc_b: Value = serde_json::from_str(tmsg_b["content"].as_str().unwrap()).unwrap();
    assert_eq!(rc_b["error"]["code"], json!("approval-denied"));
    assert_eq!(rc_b["error"]["message"], json!("policy forbids prod write"));
    sess_b_rec.close().await;
    srv_b_rec.close().await;

    // Part C: `tool_approval` resolved with `approved: true` on `active` conversation:
    // - Before `dispatchStarted`: settles as `not-executed` (NO `effectUncertain`).
    // - After `dispatchStarted` (non-idempotent): settles as `interrupted-unknown` + `effectUncertain: true`.
    let dir_c = tempfile::tempdir().unwrap();
    let proto_c = MockProtocol::from_responses(vec![
        tool_reply(vec![json!({"id": "ap_1", "name": "danger_op", "arguments": "{}"})]),
        text_reply("approved-ok"),
    ]);
    let mut srv_c_opts =
        AgentServerOptions::new(dir_c.path(), vec![profile.clone()], vec![default_provider()]);
    srv_c_opts.registered_tools = vec![danger_tool.clone()];
    srv_c_opts.protocol = Some(proto_c);
    srv_c_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
    let srv_c = create_agent_server(srv_c_opts).unwrap();

    let mut cs_c = CreateSessionOptions::new("main");
    cs_c.session_id = Some("s_app".into());
    let sess_c = srv_c.create_session(cs_c).await.unwrap();
    let mut sub_c = sess_c.interactions().subscribe(true).unwrap();

    sess_c.submit("run approved", None, None).await.unwrap();
    let pend_c = tokio::time::timeout(Duration::from_secs(3), sub_c.next())
        .await
        .unwrap()
        .unwrap();
    let iid_c = pend_c["interactionId"].as_str().unwrap().to_owned();
    sess_c
        .interactions()
        .resolve(&iid_c, json!({"approved": true}))
        .await
        .unwrap();
    sess_c.when_idle(Some(Duration::from_secs(3))).await.unwrap();
    sess_c.close().await;
    srv_c.close().await;

    let rows_c = read_journal_rows(&journal_path_per_dir(dir_c.path(), "s_app"));
    let res_idx_c = rows_c
        .iter()
        .position(|r| {
            r["changes"].as_array().into_iter().flatten().any(|ch| {
                ch["id"] == json!(format!("interaction:{iid_c}"))
                    && ch["value"]["status"] == json!("resolved")
            })
        })
        .unwrap();
    let disp_idx_c = rows_c
        .iter()
        .position(|r| {
            r["changes"].as_array().into_iter().flatten().any(|ch| {
                ch["id"].as_str().is_some_and(|s| s.starts_with("call:"))
                    && ch["value"]["dispatchStarted"] == json!(true)
                    && ch["value"]["status"] == json!("running")
            })
        })
        .unwrap();

    // C1: Crash right after `approved: true`, BEFORE `dispatchStarted = true` -> `not-executed`
    let crash_c1 = tempfile::tempdir().unwrap();
    let j_c1 = journal_path_per_dir(crash_c1.path(), "s_app");
    fs::create_dir_all(j_c1.parent().unwrap()).unwrap();
    write_journal_rows(&j_c1, &rows_c[..=res_idx_c]);
    let mut opts_c1 = AgentServerOptions::new(
        crash_c1.path(),
        vec![profile.clone()],
        vec![default_provider()],
    );
    opts_c1.registered_tools = vec![danger_tool.clone()];
    opts_c1.protocol = Some(MockProtocol::from_responses(vec![text_reply("ok")]));
    opts_c1.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
    let srv_c1 = create_agent_server(opts_c1).unwrap();
    let sess_c1 = srv_c1.open_session("s_app").await.unwrap();
    sess_c1.recover().await.unwrap();
    let facts_c1 = sess_c1.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(facts_c1[0]["status"], json!("not-executed"));
    assert_eq!(facts_c1[0]["error"]["code"], json!("not-executed"));
    assert!(facts_c1[0].get("effectUncertain").is_none());
    sess_c1.close().await;
    srv_c1.close().await;

    // C2: Crash right after `dispatchStarted = true` -> `interrupted-unknown` + `effectUncertain: true`
    let crash_c2 = tempfile::tempdir().unwrap();
    let j_c2 = journal_path_per_dir(crash_c2.path(), "s_app");
    fs::create_dir_all(j_c2.parent().unwrap()).unwrap();
    write_journal_rows(&j_c2, &rows_c[..=disp_idx_c]);
    let mut opts_c2 =
        AgentServerOptions::new(crash_c2.path(), vec![profile], vec![default_provider()]);
    opts_c2.registered_tools = vec![danger_tool];
    opts_c2.protocol = Some(MockProtocol::from_responses(vec![text_reply("ok")]));
    opts_c2.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
    let srv_c2 = create_agent_server(opts_c2).unwrap();
    let sess_c2 = srv_c2.open_session("s_app").await.unwrap();
    sess_c2.recover().await.unwrap();
    let facts_c2 = sess_c2.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(facts_c2[0]["status"], json!("failed"));
    assert_eq!(facts_c2[0]["error"]["code"], json!("interrupted-unknown"));
    assert_eq!(facts_c2[0]["effectUncertain"], json!(true));
    sess_c2.close().await;
    srv_c2.close().await;
}

// ==================== Fix 3: Cancel-safe AgentServer::close() ====================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fix3_cancel_safe_agent_server_close_never_broadcasts_premature_completion() {
    let dir = tempfile::tempdir().unwrap();
    let (drop_entered_tx, drop_entered_rx) = tokio::sync::oneshot::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let drop_entered_slot = Arc::new(Mutex::new(Some(drop_entered_tx)));
    let release_rx_slot = Arc::new(Mutex::new(Some(release_rx)));

    // Deterministic barrier right inside `BackgroundTaskManager::close()` during `Session::close()`!
    struct CancelGatedDrop {
        entered: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
        release: Arc<Mutex<Option<std::sync::mpsc::Receiver<()>>>>,
    }
    impl Drop for CancelGatedDrop {
        fn drop(&mut self) {
            if let Some(tx) = self.entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_secs(5));
            }
        }
    }

    let mut slow_bg = ToolOptions::new(
        "slow_teardown",
        "Holds session close deterministically via CancelGatedDrop",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_args, _ctx| {
            let entered = Arc::clone(&drop_entered_slot);
            let release = Arc::clone(&release_rx_slot);
            Box::pin(async move {
                let _guard = CancelGatedDrop { entered, release };
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(json!({"done": true}))
            })
        }),
    );
    slow_bg.background = Some(ToolBackground {
        foreground_timeout_ms: Some(100),
        max_lifetime_ms: Some(30_000),
        allow_detach: Some(true),
        kind: None,
    });
    let slow_tool = define_tool(slow_bg).unwrap();

    let mut prof_opts = ProfileOptions::new("main", "close-test", "prov/fast");
    prof_opts.tools = vec!["slow_teardown".into()];
    prof_opts.background = Some(BackgroundOptions {
        max_tasks: Some(4),
        allow_detach: Some(true),
    });
    let profile = define_profile(prof_opts).unwrap();

    let step = Arc::new(AtomicUsize::new(0));
    let step_c = Arc::clone(&step);
    let proto: Arc<dyn Protocol> = MockProtocol::from_fn(move |req| {
        let cur = step_c.fetch_add(1, Ordering::SeqCst);
        if cur == 0 {
            return Ok(tool_reply(vec![json!({
                "id": "bg1",
                "name": "slow_teardown",
                "arguments": "{}",
            })]));
        }
        if cur == 1 {
            let msgs = req["payload"]["messages"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            let task_id = msgs
                .iter()
                .rev()
                .find(|m| m["role"] == "tool")
                .and_then(|m| m["content"].as_str())
                .and_then(|s| serde_json::from_str::<Value>(s).ok())
                .and_then(|v| v["taskId"].as_str().map(str::to_owned))
                .expect("slow_teardown receipt must contain taskId");
            return Ok(tool_reply(vec![json!({
                "id": "dt1",
                "name": "background_task",
                "arguments": json!({"action": "detach", "taskId": task_id}).to_string(),
            })]));
        }
        Ok(text_reply("detached"))
    });

    let make_opts = |p: Arc<dyn Protocol>| {
        let mut o =
            AgentServerOptions::new(dir.path(), vec![profile.clone()], vec![default_provider()]);
        o.registered_tools = vec![slow_tool.clone()];
        o.protocol = Some(p);
        o.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
        o
    };

    // Part A: Cancelled `close()` while background teardown is deterministically blocked inside `s.close()`.
    let srv = Arc::new(create_agent_server(make_opts(Arc::clone(&proto))).unwrap());
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    sess.submit("launch slow bg", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let srv_c1 = Arc::clone(&srv);
    let close1 = tokio::spawn(async move { srv_c1.close().await });
    tokio::time::timeout(Duration::from_secs(5), drop_entered_rx)
        .await
        .expect("background close task MUST enter Session::close() teardown")
        .unwrap();

    // Cancel/drop the FIRST `close().await` future mid-teardown!
    close1.abort();
    let _ = close1.await;

    // Second `close().await` MUST STILL WAIT while teardown is blocked (never returns prematurely!).
    let srv_c2 = Arc::clone(&srv);
    let mut close2 = tokio::spawn(async move { srv_c2.close().await });
    assert!(
        tokio::time::timeout(Duration::from_millis(80), &mut close2)
            .await
            .is_err(),
        "second close() MUST NOT return prematurely after first close() was cancelled mid-teardown"
    );

    // Release teardown -> background close task completes & releases volume lock -> close2 resolves!
    let _ = release_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), close2)
        .await
        .expect("second close() MUST complete once teardown finishes")
        .unwrap();

    // Immediately opening a brand-new AgentServer on the SAME volume MUST succeed (volume lock released!).
    let srv2 = create_agent_server(make_opts(MockProtocol::from_responses(vec![text_reply("ok")])))
        .expect("volume lock MUST be released after close()");

    // Part B: Also exercise cancelled `close()` racing a cold `open_session()` on a large journal!
    let sid_cold = "s_cold_close";
    let mut cs_cold = CreateSessionOptions::new("main");
    cs_cold.session_id = Some(sid_cold.into());
    let s_cold = srv2.create_session(cs_cold).await.unwrap();
    let pad = "x".repeat(4096);
    for i in 0..80 {
        s_cold
            .submit(&format!("msg {i} {pad}"), None, None)
            .await
            .unwrap();
        s_cold.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    }
    s_cold.close().await;
    srv2.close().await;
    // Remove derived index so `open_session` executes full cold dense replay inside `spawn_blocking`.
    let idx_dir = dir.path().join("sessions").join(sid_cold).join("index");
    let _ = fs::remove_dir_all(&idx_dir);

    let srv3 = Arc::new(
        create_agent_server(make_opts(MockProtocol::from_responses(vec![text_reply("ok")]))).unwrap(),
    );
    let srv3_open = Arc::clone(&srv3);
    let open_task = tokio::spawn(async move { srv3_open.open_session(sid_cold).await });
    tokio::task::yield_now().await;
    // Drop first `close()` future after 1ms while `open_session` is in flight!
    let _ = tokio::time::timeout(Duration::from_millis(1), srv3.close()).await;
    // Second `close().await` waits until in-flight `open_session` drains and releases the volume lock!
    srv3.close().await;
    let _ = open_task.await;

    let srv4 = create_agent_server(make_opts(MockProtocol::from_responses(vec![text_reply("ok")])))
        .expect("new AgentServer MUST open cleanly after cancel-safe close() during cold open_session");
    srv4.close().await;
}

// ==================== Fix 4: delete_session() propagates filesystem errors ====================

#[cfg(unix)]
#[tokio::test]
async fn fix4_delete_session_propagates_filesystem_errors_in_readonly_flat_dir() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempfile::tempdir().unwrap();
    let prof = define_profile(ProfileOptions::new("main", "flat", "prov/fast")).unwrap();
    let mut opts = AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()]);
    opts.storage = StorageOptions::new().with_layout(StorageLayout::Flat);
    opts.protocol = Some(MockProtocol::from_responses(vec![text_reply("hi")]));
    opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
    let srv = create_agent_server(opts).unwrap();

    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("flat_ro".into());
    let sess = srv.create_session(cs).await.unwrap();
    sess.close().await;

    let sessions_dir = dir.path().join("sessions");
    let journal_file = sessions_dir.join("flat_ro.jsonl");
    assert!(journal_file.exists());

    // RAII guard ensures permissions are always restored so TempDir cleans up cleanly.
    struct RestorePerms(std::path::PathBuf);
    impl Drop for RestorePerms {
        fn drop(&mut self) {
            let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o755));
        }
    }
    let _restore = RestorePerms(sessions_dir.clone());

    fs::set_permissions(&sessions_dir, fs::Permissions::from_mode(0o555)).unwrap();

    // Probe whether OS actually enforces read-only directory (skip if running as root).
    let probe_path = sessions_dir.join(".perm_probe");
    if fs::write(&probe_path, b"x").is_ok() {
        let _ = fs::remove_file(&probe_path);
        return;
    }

    // 1. Cold `delete_session()` on flat session in read-only directory MUST return 503 storage-failed!
    let cold_err = srv
        .delete_session("flat_ro")
        .await
        .expect_err("cold delete_session in read-only dir MUST fail with storage-failed");
    assert_eq!(cold_err.code, "storage-failed");
    assert_eq!(cold_err.status, 503);
    assert!(
        journal_file.exists(),
        "journal MUST remain intact after failed delete"
    );

    // 2. Open-session `delete_session()` on flat session in read-only directory MUST also return 503 storage-failed!
    fs::set_permissions(&sessions_dir, fs::Permissions::from_mode(0o755)).unwrap();
    let _opened = srv.open_session("flat_ro").await.unwrap();
    fs::set_permissions(&sessions_dir, fs::Permissions::from_mode(0o555)).unwrap();

    let open_err = srv
        .delete_session("flat_ro")
        .await
        .expect_err("open delete_session in read-only dir MUST fail with storage-failed");
    assert_eq!(open_err.code, "storage-failed");
    assert_eq!(open_err.status, 503);
    assert!(journal_file.exists());

    // 3. Restoring write permission allows delete_session() to succeed cleanly (no leaked exclusive_ops or locks!).
    fs::set_permissions(&sessions_dir, fs::Permissions::from_mode(0o755)).unwrap();
    srv.delete_session("flat_ro")
        .await
        .expect("delete_session MUST succeed once directory is writable again");
    assert!(!journal_file.exists());

    srv.close().await;
}

// ==================== Fix 5: Wire integer-valued JSON float/exp code (400.0 / 4e2 / 413.0) ====================

#[tokio::test]
async fn fix5_wire_integer_valued_float_and_exp_numeric_codes_for_context_overflow() {
    let (base_url, srv_h) = spawn_scripted_http(vec![
        // 0: 400.0 -> context-overflow
        RawHttpReply::new(
            400,
            "application/json",
            r#"{"error":{"code":400.0,"message":"prompt is too long: 200000 tokens > 128000 maximum"}}"#,
        ),
        // 1: 4e2 -> context-overflow
        RawHttpReply::new(
            400,
            "application/json",
            r#"{"error":{"code":4e2,"message":"maximum context length exceeded"}}"#,
        ),
        // 2: 413.0 -> context-overflow
        RawHttpReply::new(
            413,
            "application/json",
            r#"{"error":{"code":413.0,"message":"Request too large"}}"#,
        ),
        // 3: 400.5 -> rejected (invalid-request, NOT context-overflow)
        RawHttpReply::new(
            400,
            "application/json",
            r#"{"error":{"code":400.5,"message":"prompt is too long: 200000 tokens > 128000 maximum"}}"#,
        ),
        // 4: 404.0 -> rejected (invalid-request)
        RawHttpReply::new(
            400,
            "application/json",
            r#"{"error":{"code":404.0,"message":"prompt is too long: 200000 tokens > 128000 maximum"}}"#,
        ),
        // 5: 422.0 -> rejected (invalid-request)
        RawHttpReply::new(
            400,
            "application/json",
            r#"{"error":{"code":422.0,"message":"prompt is too long: 200000 tokens > 128000 maximum"}}"#,
        ),
        // 6: 2xx non-SSE with code: 4e2 -> context-overflow
        RawHttpReply::new(
            200,
            "application/json",
            r#"{"error":{"code":4e2,"message":"prompt is too long: 200000 tokens > 128000 maximum"}}"#,
        ),
        // 7: SSE error frame with code: 400.0 -> context-overflow
        RawHttpReply::new(
            200,
            "text/event-stream",
            "data: {\"error\":{\"code\":400.0,\"message\":\"prompt is too long: 200000 tokens > 128000 maximum\"}}\n\n",
        ),
    ])
    .await;

    let proto = DefaultProtocol::new();
    let prov = chat_provider(&base_url);
    let make_req = || {
        json!({
            "provider": prov,
            "payload": {"model": "m1", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
            "secret": "sk",
        })
    };

    assert_eq!(proto.stream(make_req()).await.err().unwrap().code, "context-overflow");
    assert_eq!(proto.stream(make_req()).await.err().unwrap().code, "context-overflow");
    assert_eq!(proto.stream(make_req()).await.err().unwrap().code, "context-overflow");
    assert_eq!(proto.stream(make_req()).await.err().unwrap().code, "invalid-request");
    assert_eq!(proto.stream(make_req()).await.err().unwrap().code, "invalid-request");
    assert_eq!(proto.stream(make_req()).await.err().unwrap().code, "invalid-request");
    assert_eq!(proto.stream(make_req()).await.err().unwrap().code, "context-overflow");

    // Consume SSE stream for reply #7
    let mut stream = proto.stream(make_req()).await.unwrap();
    let ev = futures_util::StreamExt::next(&mut stream).await.unwrap();
    assert_eq!(ev.unwrap_err().code, "context-overflow");

    srv_h.abort();
}

// ==================== Fix 6: 64 KiB non-2xx body cap & no JSON plain-text fallback ====================

#[tokio::test]
async fn fix6_wire_64kib_non_2xx_cap_and_never_fallback_truncated_or_malformed_json() {
    // 0: 20 KiB (> 8 KiB, <= 64 KiB) valid JSON overflow error -> parsed cleanly as context-overflow!
    let json_20k = json!({
        "error": {
            "type": "invalid_request",
            "message": "prompt is too long: 150000 tokens > 128000 maximum",
            "debug_pad": "a".repeat(20_000),
        }
    })
    .to_string();
    assert!(json_20k.len() > 8192 && json_20k.len() < 65536);

    // 1: 72 KiB (> 64 KiB) JSON whose echoed request contains overflow phrase -> MUST NOT match
    //    context-overflow and MUST NOT leak truncated JSON into upstream.message!
    let json_72k = json!({
        "error": {
            "type": "invalid_request_error",
            "message": "schema mismatch",
            "echo": format!("prompt is too long: 150000 tokens > 128000 maximum {}", "z".repeat(72_000)),
        }
    })
    .to_string();
    assert!(json_72k.len() > 65536);

    // 2: Malformed JSON with application/json Content-Type containing overflow phrase
    let malformed_ct_json =
        r#"{"error":{"message":"prompt is too long: 150000 tokens > 128000 maximum""#;

    // 3: Malformed JSON-like body (starts with `{`) even with text/plain Content-Type
    let malformed_text_json =
        r#"  {"echo":"prompt is too long: 150000 tokens > 128000 maximum""#;

    // 4: application/problem+json non-JSON text -> treated as JSON-like, zero plain-text fallback
    let problem_json_bad = "Request too large (broken problem+json)";

    // 5: Genuine non-JSON plain text <= 64 KiB -> still matches plain-text overflow + upstream.message
    let plain_overflow = "Request too large";

    let (base_url, srv_h) = spawn_scripted_http(vec![
        RawHttpReply::new(400, "application/json", json_20k),
        RawHttpReply::new(400, "application/json", json_72k),
        RawHttpReply::new(400, "application/json; charset=utf-8", malformed_ct_json),
        RawHttpReply::new(400, "text/plain", malformed_text_json),
        RawHttpReply::new(400, "application/problem+json", problem_json_bad),
        RawHttpReply::new(413, "text/plain", plain_overflow),
    ])
    .await;

    let proto = DefaultProtocol::new();
    let prov = chat_provider(&base_url);
    let make_req = || {
        json!({
            "provider": prov,
            "payload": {"model": "m1", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
            "secret": "sk",
        })
    };

    // 0: 20 KiB valid JSON -> context-overflow with parsed upstream!
    let e0 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e0.code, "context-overflow");
    assert_eq!(
        e0.details,
        Some(json!({
            "status": 400,
            "upstream": {
                "type": "invalid_request",
                "message": "prompt is too long: 150000 tokens > 128000 maximum",
            }
        }))
    );

    // 1: 72 KiB truncated JSON -> invalid-request, status ONLY (NO context-overflow, NO upstream)!
    let e1 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e1.code, "invalid-request");
    assert_eq!(e1.details, Some(json!({"status": 400})));

    // 2: Malformed JSON with application/json -> invalid-request, status ONLY!
    let e2 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e2.code, "invalid-request");
    assert_eq!(e2.details, Some(json!({"status": 400})));

    // 3: Malformed JSON-like with text/plain -> invalid-request, status ONLY!
    let e3 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e3.code, "invalid-request");
    assert_eq!(e3.details, Some(json!({"status": 400})));

    // 4: Malformed application/problem+json -> invalid-request, status ONLY!
    let e4 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e4.code, "invalid-request");
    assert_eq!(e4.details, Some(json!({"status": 400})));

    // 5: Genuine plain text -> context-overflow + upstream.message!
    let e5 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e5.code, "context-overflow");
    assert_eq!(
        e5.details,
        Some(json!({
            "status": 413,
            "upstream": {"message": "Request too large"}
        }))
    );

    srv_h.abort();
}

// ==================== Fix 7: Directive replay decoupled from live surface ====================

#[tokio::test]
async fn fix7_directive_idempotent_replay_survives_hot_removed_skill_tool_and_preset() {
    let dir = tempfile::tempdir().unwrap();

    let mut dyn_tool_opts = ToolOptions::new(
        "dyn_tool",
        "Dynamic group tool",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_args, _ctx| Box::pin(async { Ok(json!({"ok": true})) })),
    );
    dyn_tool_opts.group = Some("dyn".into());
    let dyn_tool = define_tool(dyn_tool_opts).unwrap();

    let mut prof_opts = ProfileOptions::new("main", "base instructions", "prov/fast");
    prof_opts.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Dynamic,
        groups: vec!["dyn".into()],
        dynamic_delivery: ToolDelivery::Eager,
        discovery: ToolDiscoveryMode::Auto,
    });
    prof_opts.instruction_presets =
        BTreeMap::from([("strict_p".into(), "Strict instructions".into())]);
    prof_opts.settle_presets = BTreeMap::from([(
        "gate_p".into(),
        Arc::new(|_ctx| {
            Box::pin(async {
                Ok(SettleDecision::Settle {
                    normalized_output: None,
                })
            }) as solaris_agent::BoxFuture<_>
        }) as SettlePolicyFn,
    )]);
    prof_opts.knowledge = Some(KnowledgeOptions {
        allowed_skills: vec!["core/*".into()],
        ..Default::default()
    });
    let profile_v1 = define_profile(prof_opts).unwrap();

    let skill_v1 = SkillDefinition::new(
        "core/temp-skill",
        "Temporary skill",
        "Use this skill carefully.",
    )
    .with_name("temp-skill");

    let proto = MockProtocol::from_responses(vec![
        text_reply("r1"),
        text_reply("r2"),
        text_reply("r3"),
    ]);

    let mut srv_opts =
        AgentServerOptions::new(dir.path(), vec![profile_v1], vec![default_provider()]);
    srv_opts.tool_groups = BTreeMap::from([(
        "dyn".into(),
        ToolGroupUpdate {
            tools: vec![dyn_tool],
            kind: None,
            delivery: Some(ToolDelivery::Eager),
            enabled: Some(true),
        },
    )]);
    srv_opts = srv_opts.with_skills(vec![skill_v1]);
    srv_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    srv_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
    let srv = create_agent_server(srv_opts).unwrap();

    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Commit 3 directives referencing skill, dynamic tool, and instruction/settle presets.
    let mut opt1 = DirectiveOptions::new();
    opt1.request_id = Some("req-skill".into());
    let b1 = vec![
        DirectiveBehavior::Skills(vec!["core/temp-skill".into()]).to_json(),
        DirectiveBehavior::Message("m1".into()).to_json(),
    ];
    let r1 = sess
        .directive("followUp", b1.clone(), opt1.clone())
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(3))).await.unwrap();

    let mut opt2 = DirectiveOptions::new();
    opt2.request_id = Some("req-tool".into());
    let b2 = vec![
        DirectiveBehavior::Tools(Some(vec!["dyn_tool".into()])).to_json(),
        DirectiveBehavior::Message("m2".into()).to_json(),
    ];
    let r2 = sess
        .directive("followUp", b2.clone(), opt2.clone())
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(3))).await.unwrap();

    let mut opt3 = DirectiveOptions::new();
    opt3.request_id = Some("req-preset".into());
    let b3 = vec![
        DirectiveBehavior::InstructionsPreset(Some("strict_p".into())).to_json(),
        DirectiveBehavior::SettlePolicy(Some("gate_p".into())).to_json(),
        DirectiveBehavior::Message("m3".into()).to_json(),
    ];
    let r3 = sess
        .directive("followUp", b3.clone(), opt3.clone())
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(3))).await.unwrap();
    assert_eq!(proto.call_count(), 3);

    // Clear active presets on the conversation so `update_surface` can hot-remove them cleanly
    // without violating `409 surface-in-use`, while `req-preset` remains committed in the journal!
    sess.directive(
        "followUp",
        vec![
            DirectiveBehavior::InstructionsPreset(None).to_json(),
            DirectiveBehavior::SettlePolicy(None).to_json(),
        ],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(3))).await.unwrap();

    // Hot-remove the skill, dynamic tool group, instruction preset, and settle preset!
    let mut prof_v2_opts = ProfileOptions::new("main", "base instructions", "prov/fast");
    prof_v2_opts.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Dynamic,
        groups: vec!["dyn".into()],
        dynamic_delivery: ToolDelivery::Eager,
        discovery: ToolDiscoveryMode::Auto,
    });
    prof_v2_opts.knowledge = Some(KnowledgeOptions {
        allowed_skills: vec!["core/*".into()],
        ..Default::default()
    });
    let profile_v2 = define_profile(prof_v2_opts).unwrap();

    let mut patch = UpdateSurfacePatch::default();
    patch.profiles = Some(vec![profile_v2]);
    patch.skills = Some(vec![]);
    patch.tool_groups = Some(BTreeMap::from([("dyn".into(), None)]));
    srv.update_surface(patch).await.unwrap();

    // Exact idempotent replay of ALL THREE persisted directives MUST succeed (zero surface errors)!
    let rep1 = sess.directive("followUp", b1, opt1.clone()).await.unwrap();
    assert_eq!(rep1["replayed"], json!(true));
    assert_eq!(rep1["commitSeq"], r1["commitSeq"]);

    let rep2 = sess.directive("followUp", b2, opt2).await.unwrap();
    assert_eq!(rep2["replayed"], json!(true));
    assert_eq!(rep2["commitSeq"], r2["commitSeq"]);

    let rep3 = sess.directive("followUp", b3, opt3).await.unwrap();
    assert_eq!(rep3["replayed"], json!(true));
    assert_eq!(rep3["commitSeq"], r3["commitSeq"]);
    assert_eq!(
        proto.call_count(),
        3,
        "replays must not trigger new model calls"
    );

    // Different payload with already-persisted request_id MUST still return 409 request-id-conflict!
    let conflict = sess
        .directive(
            "followUp",
            vec![
                DirectiveBehavior::Skills(vec!["core/other-missing".into()]).to_json(),
                DirectiveBehavior::Message("different".into()).to_json(),
            ],
            opt1,
        )
        .await
        .unwrap_err();
    assert_eq!(conflict.code, "request-id-conflict");
    assert_eq!(conflict.status, 409);

    // Brand-new request_id referencing the hot-removed skill MUST still fail live-surface validation!
    let mut opt_new = DirectiveOptions::new();
    opt_new.request_id = Some("req-skill-new".into());
    let new_err = sess
        .directive(
            "followUp",
            vec![
                DirectiveBehavior::Skills(vec!["core/temp-skill".into()]).to_json(),
                DirectiveBehavior::Message("new".into()).to_json(),
            ],
            opt_new,
        )
        .await
        .unwrap_err();
    assert_eq!(new_err.code, "skill-not-registered");
    assert_eq!(new_err.status, 400);

    sess.close().await;
    srv.close().await;
}

// ==================== Fix 8: Leaf reparent single-batch & large non-leaf Batch 0 split ====================

#[tokio::test]
async fn fix8_leaf_reparent_single_batch_and_large_non_leaf_batch0_split_with_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let mut root_prof = ProfileOptions::new("main", "root", "prov/fast");
    root_prof.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 5,
        max_open_children: 32,
        default_retention: None,
        allow_communication: Some(true),
        allow_configure: Some(false),
        inherit_skills: Default::default(),
    });
    let mut worker_prof = ProfileOptions::new("worker", "worker", "prov/fast");
    worker_prof.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 4,
        max_open_children: 32,
        default_retention: None,
        allow_communication: Some(true),
        allow_configure: Some(false),
        inherit_skills: Default::default(),
    });
    let profiles = vec![
        define_profile(root_prof).unwrap(),
        define_profile(worker_prof).unwrap(),
    ];

    let make_opts = |path: &Path| {
        let mut o = AgentServerOptions::new(path, profiles.clone(), vec![default_provider()]);
        o.protocol = Some(MockProtocol::from_responses(vec![text_reply("ok")]));
        o.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
        o
    };

    let srv = create_agent_server(make_opts(dir.path())).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s_rep".into());
    let sess = srv.create_session(cs).await.unwrap();

    // Destination parent under main (depth 1).
    let mut dest_opts = CreateConversationOptions::new("worker");
    dest_opts.conversation_id = Some("dest_p".into());
    dest_opts.parent_id = Some("main".into());
    sess.conversations().create(dest_opts).await.unwrap();

    // 1. Leaf with 650 KiB instructions (> 512 KiB, < 1 MiB) -> ONE atomic batch, ZERO subtree-reparent!
    let mut leaf650 = CreateConversationOptions::new("worker");
    leaf650.conversation_id = Some("leaf_650k".into());
    leaf650.parent_id = Some("main".into());
    leaf650.instructions = Some("A".repeat(650 * 1024));
    sess.conversations().create(leaf650).await.unwrap();

    let rep_650 = sess
        .conversations()
        .reparent("leaf_650k", "dest_p")
        .await
        .expect("650 KiB leaf reparent MUST succeed in one atomic batch");
    assert_eq!(rep_650["parentId"], json!("dest_p"));
    assert_eq!(rep_650["depth"], json!(2));

    // 2. Leaf with ~950 KiB instructions -> ONE atomic batch, ZERO subtree-reparent!
    let mut leaf950 = CreateConversationOptions::new("worker");
    leaf950.conversation_id = Some("leaf_950k".into());
    leaf950.parent_id = Some("main".into());
    leaf950.instructions = Some("B".repeat(950 * 1024));
    sess.conversations().create(leaf950).await.unwrap();

    let rep_950 = sess
        .conversations()
        .reparent("leaf_950k", "dest_p")
        .await
        .expect("950 KiB leaf reparent MUST succeed in one atomic batch");
    assert_eq!(rep_950["parentId"], json!("dest_p"));
    assert_eq!(rep_950["depth"], json!(2));

    let jpath = journal_path_per_dir(dir.path(), "s_rep");
    let rows_after_leaves = read_journal_rows(&jpath);
    for r in &rows_after_leaves {
        for ch in r["changes"].as_array().into_iter().flatten() {
            let id = ch["id"].as_str().unwrap_or_default();
            assert!(
                !id.starts_with("subtree-reparent:leaf_"),
                "leaf reparent MUST NEVER write subtree-reparent:* intent, found {id}"
            );
        }
    }

    // 3. Large non-leaf root whose `[intent, root_change]` exceeds `MAX_RECORD_BYTES - 4096` (1_044_480 B)
    //    with a 650 KiB descendant AND a small descendant!
    let mut huge_root = CreateConversationOptions::new("worker");
    huge_root.conversation_id = Some("huge_root".into());
    huge_root.parent_id = Some("main".into());
    huge_root.instructions = Some("R".repeat(1_043_900));
    sess.conversations().create(huge_root).await.unwrap();

    let mut big_child = CreateConversationOptions::new("worker");
    big_child.conversation_id = Some("big_child".into());
    big_child.parent_id = Some("huge_root".into());
    big_child.instructions = Some("C".repeat(650 * 1024));
    sess.conversations().create(big_child).await.unwrap();

    let mut small_child = CreateConversationOptions::new("worker");
    small_child.conversation_id = Some("small_child".into());
    small_child.parent_id = Some("huge_root".into());
    sess.conversations().create(small_child).await.unwrap();

    let rep_huge = sess
        .conversations()
        .reparent("huge_root", "dest_p")
        .await
        .expect("large non-leaf reparent MUST split Batch 0 intent from Batch 1 root_change");
    assert_eq!(rep_huge["parentId"], json!("dest_p"));
    assert_eq!(rep_huge["depth"], json!(2));
    assert_eq!(
        sess.conversation("big_child").unwrap().record().unwrap()["depth"],
        json!(3)
    );
    assert_eq!(
        sess.conversation("small_child").unwrap().record().unwrap()["depth"],
        json!(3)
    );
    sess.close().await;
    srv.close().await;

    // Inspect journal rows for `huge_root` reparent:
    // Batch 0 MUST contain `subtree-reparent:huge_root` WITHOUT `conversation:huge_root`,
    // Batch 1 MUST contain `conversation:huge_root`, and final batch MUST tombstone `subtree-reparent:huge_root`.
    let rows_all = read_journal_rows(&jpath);
    let b0_idx = rows_all
        .iter()
        .position(|r| {
            r["changes"].as_array().into_iter().flatten().any(|ch| {
                ch["id"] == json!("subtree-reparent:huge_root")
                    && ch["value"]["status"] == json!("reparenting")
            })
        })
        .expect("must write Batch 0 subtree-reparent:huge_root");
    let b0_has_root = rows_all[b0_idx]["changes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|ch| ch["id"] == json!("conversation:huge_root"));
    assert!(
        !b0_has_root,
        "Batch 0 MUST isolate intent from ~1 MiB root_change"
    );
    let b1_has_root = rows_all[b0_idx + 1]["changes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|ch| ch["id"] == json!("conversation:huge_root"));
    assert!(
        b1_has_root,
        "Batch 1 MUST immediately commit conversation:huge_root"
    );

    // Simulate crash RIGHT AFTER Batch 0 (before Batch 1 root_change was written) -> recover()
    // MUST converge huge_root's parentId/depth/remainingDepth AND both descendants AND tombstone barrier!
    let crash_dir = tempfile::tempdir().unwrap();
    let crash_j = journal_path_per_dir(crash_dir.path(), "s_rep");
    fs::create_dir_all(crash_j.parent().unwrap()).unwrap();
    write_journal_rows(&crash_j, &rows_all[..=b0_idx]);

    let srv_c = create_agent_server(make_opts(crash_dir.path())).unwrap();
    let sess_c = srv_c.open_session("s_rep").await.unwrap();
    assert_eq!(
        sess_c.conversation("huge_root").unwrap().record().unwrap()["parentId"],
        json!("main"),
        "before recover(), Batch 0 crash left huge_root still attached to old parent"
    );
    sess_c.recover().await.unwrap();
    assert_eq!(
        sess_c.conversation("huge_root").unwrap().record().unwrap()["parentId"],
        json!("dest_p")
    );
    assert_eq!(
        sess_c.conversation("huge_root").unwrap().record().unwrap()["depth"],
        json!(2)
    );
    assert_eq!(
        sess_c.conversation("big_child").unwrap().record().unwrap()["depth"],
        json!(3)
    );
    assert_eq!(
        sess_c.conversation("small_child").unwrap().record().unwrap()["depth"],
        json!(3)
    );
    sess_c.close().await;
    srv_c.close().await;
}

// ==================== Fix 9: Reject create & spawn while subtree-reparent pending ====================

#[tokio::test]
async fn fix9_create_and_spawn_rejected_while_subtree_reparent_pending_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let mut root_prof = ProfileOptions::new("main", "root", "prov/fast");
    root_prof.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 6,
        max_open_children: 100,
        default_retention: None,
        allow_communication: Some(true),
        allow_configure: Some(false),
        inherit_skills: Default::default(),
    });
    let mut worker_prof = ProfileOptions::new("worker", "worker", "prov/fast");
    worker_prof.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 5,
        max_open_children: 100,
        default_retention: None,
        allow_communication: Some(true),
        allow_configure: Some(false),
        inherit_skills: Default::default(),
    });
    let profiles = vec![
        define_profile(root_prof).unwrap(),
        define_profile(worker_prof).unwrap(),
    ];

    let spawn_calls = Arc::new(AtomicUsize::new(0));
    let spawn_calls_c = Arc::clone(&spawn_calls);
    let make_opts = |path: &Path, proto: Arc<dyn Protocol>| {
        let mut o = AgentServerOptions::new(path, profiles.clone(), vec![default_provider()]);
        o.protocol = Some(proto);
        o.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk".into()) })));
        o
    };

    let srv = create_agent_server(make_opts(
        dir.path(),
        MockProtocol::from_responses(vec![text_reply("ok")]),
    ))
    .unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s_bar".into());
    let sess = srv.create_session(cs).await.unwrap();

    // Build wide subtree (> 512 KiB) so reparent uses durable `subtree-reparent:wide_r` chunks.
    let mut dest = CreateConversationOptions::new("worker");
    dest.conversation_id = Some("dest_p".into());
    dest.parent_id = Some("main".into());
    sess.conversations().create(dest).await.unwrap();

    let mut wide_r = CreateConversationOptions::new("worker");
    wide_r.conversation_id = Some("wide_r".into());
    wide_r.parent_id = Some("main".into());
    sess.conversations().create(wide_r).await.unwrap();

    let pad = "p".repeat(16 * 1024);
    for i in 0..40 {
        let mut ch = CreateConversationOptions::new("worker");
        ch.conversation_id = Some(format!("ch_{i:02}"));
        ch.parent_id = Some("wide_r".into());
        ch.instructions = Some(pad.clone());
        sess.conversations().create(ch).await.unwrap();
    }

    sess.conversations().reparent("wide_r", "dest_p").await.unwrap();
    sess.close().await;
    srv.close().await;

    // Truncate journal right after Batch 1 (`subtree-reparent:wide_r` active with status="reparenting").
    let rows = read_journal_rows(&journal_path_per_dir(dir.path(), "s_bar"));
    let b1_idx = rows
        .iter()
        .position(|r| {
            r["changes"].as_array().into_iter().flatten().any(|ch| {
                ch["id"] == json!("subtree-reparent:wide_r")
                    && ch["value"]["status"] == json!("reparenting")
            })
        })
        .expect("wide reparent must write subtree-reparent:wide_r");

    let crash_dir = tempfile::tempdir().unwrap();
    let crash_j = journal_path_per_dir(crash_dir.path(), "s_bar");
    fs::create_dir_all(crash_j.parent().unwrap()).unwrap();
    write_journal_rows(&crash_j, &rows[..=b1_idx]);

    let spawn_proto = MockProtocol::from_fn(move |_req| {
        let n = spawn_calls_c.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            Ok(tool_reply(vec![json!({
                "id": "sp1",
                "name": "conversation_spawn",
                "arguments": r#"{"profileId":"worker","conversationId":"spawned_during_barrier"}"#,
            })]))
        } else {
            Ok(text_reply("spawn-handled"))
        }
    });

    let srv_c = create_agent_server(make_opts(crash_dir.path(), spawn_proto)).unwrap();
    let sess_c = srv_c.open_session("s_bar").await.unwrap();

    // 1. Host `conversations().create()` MUST reject with 409 invalid-reparent (reparent-recovery-pending)!
    let mut create_opts = CreateConversationOptions::new("worker");
    create_opts.conversation_id = Some("blocked_child".into());
    create_opts.parent_id = Some("ch_00".into());
    let err = sess_c
        .conversations()
        .create(create_opts.clone())
        .await
        .err()
        .expect("conversations.create() MUST fail while subtree-reparent:* is active");
    assert_eq!(err.code, "invalid-reparent");
    assert_eq!(err.status, 409);
    assert_eq!(
        err.details,
        Some(json!({
            "conversationId": "ch_00",
            "reason": "reparent-recovery-pending",
        }))
    );

    // 2. Built-in `conversation_spawn` tool MUST ALSO reject with `invalid-reparent` while barrier is active!
    sess_c.submit("try spawn", None, None).await.unwrap();
    sess_c.when_idle(Some(Duration::from_secs(3))).await.unwrap();
    assert!(
        sess_c
            .conversations()
            .get("spawned_during_barrier")
            .unwrap()
            .is_none(),
        "conversation_spawn MUST NOT create a child while subtree-reparent:* is pending"
    );
    let facts = sess_c.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(facts[0]["status"], json!("failed"));
    assert_eq!(facts[0]["error"]["code"], json!("invalid-reparent"));

    // 3. After explicit `recover()`, barrier is tombstoned & depths converge -> `create()` succeeds!
    sess_c.recover().await.unwrap();
    let created = sess_c
        .conversations()
        .create(create_opts)
        .await
        .expect("create() MUST succeed after recover() clears subtree-reparent barrier");
    let rec = created.record().unwrap();
    assert_eq!(rec["parentId"], json!("ch_00"));
    assert_eq!(
        rec["depth"],
        json!(4),
        "new child under converged ch_00 (depth 3) MUST get depth 4"
    );

    sess_c.close().await;
    srv_c.close().await;
}
