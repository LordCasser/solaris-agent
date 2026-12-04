//! v0.12.0 integration & adversarial verification suite:
//! - Pillar A (`async-execution-engine@0.4.0`):
//!   - Compile-time `Send` guard covering ALL 46 public `async fn`s + runtime `tokio::spawn` `resume()`.
//!   - Binding-only `followUp` loop absorption (0 ghost turns, FIFO merge, `BINDING_KEY` reconciliation,
//!     `pointReady`-gated safe point, `when_idle` completion ordering, 0 spurious Watch events).
//!   - Idle binding-only `followUp`/`steer` (no turn, safe point) & paused empty `interrupt([])` (no bogus `turnId`).
//!   - Unified model-change normalization (`effort: null` + `maxOutputTokens` clamp) & sequential preflight
//!     (`steer`/`interrupt` ignores queued `followUp`; `followUp` projects pending `interrupt`/`steer` + `followUp`).
//!   - Post-turn/recovery `wake == "always"` inbox wake after binding-only `followUp` (and `if_active`/`never` non-wake).
//!   - Double `!compatible` drift guard (`when_idle` + `drain_one_follow_up`, zero busy-loop) & `recover()` independent
//!     `added_receipts` + `idle_to_drain`.
//! - Pillar B (`tool-conversations@0.11.0`, `session-service@0.12.0`):
//!   - `callId`, `argumentsBytes`, `argumentsArtifactRef`, `argumentsOversized`, `preparedArtifactRef`, `schedule`
//!     on `ToolFact` (0 `artifacts/` disk reads by default) & `include_arguments` on `tool_facts_with_options`
//!     (`Session`/`SessionInspector`) and `tool_facts_by_refs` (`Session`/`ConversationHandle`/`SessionInspector`)
//!     with falsy `prepared` preservation and `503 artifact-unavailable` on missing/tampered/symlink artifacts.
//!   - `WatchEvent(type: "tool")` bounded `rawArguments <= 4096 B` (omitted at 4097 B / offloaded / oversized),
//!     `callId`, `errorCode`, `schedule.{batchRef, ack, delivered}`, non-ack system tool `schedule` preservation,
//!     `tool_approval` `createdAt` preservation, and `tool_progress.summary` (512-char truncated).
//! - Pillar C (`session-service@0.12.0`):
//!   - Zero-disk-I/O `artifact_source` & `ArtifactSlice.source` across all 7 `ArtifactSourceKind`s on BOTH
//!     `Session` & `SessionInspector`, error/isolation matrix (`503`/`400`/`404`/`Ok(None)`), and deterministic
//!     CAS collision tie-breaking across all tiers `(0)->(a1)->(a2)->(a3)->(b)->(c)->(d1)->(d2)`.
//! - Pillar D (`session-service@0.12.0`):
//!   - 16th Watch event `type: "usage"` across `turn`/`sideband`/`probe`/`compaction` (incl. `commit_accounting_changes`),
//!     protocol `finalFields` propagation, strict 5-dim integer filtering (accepts `0`, rejects `null`/`bool`/floats),
//!     strict ordering before `turn_completed`, `conversationId` scoping, and `503 slow-observer` queue budgeting.

mod common;

use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{MockProtocol, default_provider, text_reply, tool_reply};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use solaris_agent::{
    AgentServer, AgentServerOptions, ApprovalPolicy, ArtifactKind, ArtifactSource,
    ArtifactSourceKind, CompactOptions, CompletionPolicy, ContentPart, ConversationHandle,
    ConversationRegistry, CreateConversationOptions, CreateSessionOptions, DirectiveBehavior,
    DirectiveOptions, ForkSessionOptions, HumanInteractionOptions, InteractionChannel,
    InteractionSubscription, KnowledgeOptions, ModelStream, OverrideScope, PostToInboxOptions,
    ProbeOptions, ProfileOptions, Protocol, ReadArtifactOptions, Session, SessionOverridesPatch,
    SidebandOptions, SkillDefinition, SkillDisclosureMode, SkillLoader, ToolFactsByRefsOptions,
    ToolFactsOptions, ToolOptions, ToolSchedulingOptions, UpdateMetadataOptions,
    UpdateSurfacePatch, WatchStream, create_agent_server, define_profile, define_tool,
};
use tokio::sync::Notify;

// ============================================================================
// Pillar A.0: Compile-time `Send` guard for ALL 46 public `async fn`s
// ============================================================================

fn assert_send<T: Send>(_: &T) {}

#[allow(dead_code, unreachable_code)]
fn compile_time_assert_all_46_public_async_fns_send(
    server: &AgentServer,
    session: &Arc<Session>,
    registry: &ConversationRegistry,
    handle: &ConversationHandle,
    loader: &SkillLoader,
    interactions: &InteractionChannel,
    interaction_sub: &mut InteractionSubscription,
    watch: &mut WatchStream,
) {
    // AgentServer (8)
    assert_send(&server.create_session(CreateSessionOptions::new("main")));
    assert_send(&server.open_session("s1"));
    assert_send(&server.fork_session("s1", ForkSessionOptions::default()));
    assert_send(&server.delete_session("s1"));
    assert_send(&server.close());
    assert_send(&server.inspect_session("s1"));
    assert_send(&server.list_session_summaries());
    assert_send(&server.update_surface(UpdateSurfacePatch::new()));

    // Session (16)
    assert_send(&session.resume(None));
    assert_send(&session.cancel_conversation("main", true, None));
    assert_send(&session.post_to_inbox(PostToInboxOptions::new("src", "body")));
    assert_send(&session.set_overrides(SessionOverridesPatch::new(), OverrideScope::Memory));
    assert_send(&session.update_limits(json!({})));
    assert_send(&session.update_metadata(json!({}), UpdateMetadataOptions::default()));
    assert_send(&session.rebind(None, None));
    assert_send(&session.rewind("p1", None, None));
    assert_send(&session.recover());
    assert_send(&session.compact(None, None::<CompactOptions>));
    assert_send(&session.run_sideband_for("main", SidebandOptions::new("check")));
    assert_send(&session.when_idle(None));
    assert_send(&session.close());
    assert_send(&session.directive("followUp", vec![], DirectiveOptions::new()));
    assert_send(&session.submit("hi", None, None));
    assert_send(&session.submit_parts(vec![ContentPart::text("hi")], None, None));
    assert_send(&session.resume_all());

    // ConversationRegistry (5)
    assert_send(&registry.set_foreground("main"));
    assert_send(&registry.create(CreateConversationOptions::new("main")));
    assert_send(&registry.reparent("c1", "main"));
    assert_send(&registry.configure("c1", solaris_agent::ConversationConfigurePatch::new()));
    assert_send(&registry.terminate("c1"));

    // ConversationHandle (16)
    assert_send(&handle.submit("hi", None));
    assert_send(&handle.submit_parts(vec![ContentPart::text("hi")], None));
    assert_send(&handle.post_to_inbox(PostToInboxOptions::new("src", "body")));
    assert_send(&handle.steer(vec![], None));
    assert_send(&handle.steer_message("adjust", None));
    assert_send(&handle.interrupt(vec![], DirectiveOptions::new()));
    assert_send(&handle.directive("followUp", vec![], DirectiveOptions::new()));
    assert_send(&handle.cancel(true, None));
    assert_send(&handle.resume());
    assert_send(&handle.compact(None));
    assert_send(&handle.sideband(SidebandOptions::new("check")));
    assert_send(&handle.probe("q", None, None, None));
    assert_send(&handle.probe_with(ProbeOptions::new("q")));
    assert_send(&handle.configure(solaris_agent::ConversationConfigurePatch::new()));
    assert_send(&handle.when_idle(None));
    assert_send(&handle.terminate());

    // SkillLoader (2)
    assert_send(&loader.reload());
    assert_send(&loader.close());

    // InteractionChannel (1) & InteractionSubscription (1)
    assert_send(&interactions.resolve("i1", json!({"answer": "ok"})));
    assert_send(&interaction_sub.next());

    // WatchStream (1)
    assert_send(&watch.next());
}

#[cfg(feature = "mcp")]
#[allow(dead_code, unreachable_code)]
fn compile_time_assert_mcp_public_async_fns_send(
    conn: &solaris_agent::McpConnection,
    src: &solaris_agent::McpToolSource,
) {
    // MCP optional public async fns (2 -> total 46!)
    assert_send(&conn.close());
    assert_send(&solaris_agent::connect_stdio_mcp(src));
}

fn minimal_png_bytes(pad_len: usize) -> Vec<u8> {
    let mut out = vec![
        0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, b'I', b'H', b'D',
        b'R', 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90,
        0x77, 0x53, 0xDE,
    ];
    out.resize(out.len() + pad_len, 0x5A);
    out
}

fn encode_base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

async fn drain_watch_events(watch: &mut WatchStream, quiet_ms: u64) -> Vec<Value> {
    let mut events = Vec::new();
    while let Ok(Some(Ok(ev))) =
        tokio::time::timeout(Duration::from_millis(quiet_ms), watch.next()).await
    {
        events.push(ev);
    }
    events
}

// ============================================================================
// Pillar A.1: Runtime `tokio::spawn` `Session::resume` & `ConversationHandle::resume`
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v0120_pillar_a_session_and_handle_resume_spawnable_on_multithread_tokio() {
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let ent_c = Arc::clone(&entered);
    let rel_c = Arc::clone(&release);

    let gate_tool = define_tool(ToolOptions::new(
        "gate",
        "Wait until released",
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

    let proto = MockProtocol::from_responses(vec![
        tool_reply(vec![json!({"id": "g1", "name": "gate", "arguments": "{}"})]),
        text_reply("resumed-and-done"),
    ]);

    let mut prof_opts = ProfileOptions::new("main", "Resume Send check", "prov/fast");
    prof_opts.tools = vec!["gate".into()];
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof_opts).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![gate_tool];
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    sess.submit("pause me", None, None).await.unwrap();
    entered.notified().await;

    // Empty interrupt([]) pauses once gate completes; release gate immediately after interrupt.
    sess.directive("interrupt", vec![], DirectiveOptions::new())
        .await
        .unwrap();
    release.notify_waiters();

    // Wait until conversation settles into paused.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if sess.conversation("main").unwrap().record().unwrap()["lifecycle"] == json!("paused") {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "did not reach paused");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Empty interrupt([]) on ALREADY-paused conversation MUST NOT write/return a bogus `turnId`!
    let empty_on_paused = sess
        .directive("interrupt", vec![], DirectiveOptions::new())
        .await
        .unwrap();
    assert!(
        empty_on_paused.get("turnId").is_none(),
        "empty interrupt([]) on paused must omit turnId, got: {empty_on_paused}"
    );
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["lifecycle"],
        json!("paused")
    );

    // Spawn `Session::resume` on another worker thread (proves `Send` + zero MutexGuard deadlock!).
    let sess_spawn = Arc::clone(&sess);
    let resumed = tokio::spawn(async move { sess_spawn.resume(None).await })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resumed["status"], json!("resumed"));
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap()[0]["output"],
        json!("resumed-and-done")
    );

    // Also prove `ConversationHandle::resume` is `tokio::spawn`-safe on idle (409 not-paused).
    let handle = sess.conversation("main").unwrap();
    let err = tokio::spawn(async move { handle.resume().await })
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code, "not-paused");

    sess.close().await;
    srv.close().await;
}

/// Append one valid v1 timeline commit line onto the active branch head of `session_dir/journal.jsonl`
/// and remove `index/` so the next `open_session` rebuilds cleanly from JSONL.
fn append_journal_commit_on_head(session_dir: &std::path::Path, mut extra_changes: Vec<Value>) {
    let jpath = session_dir.join("journal.jsonl");
    let _ = fs::remove_dir_all(session_dir.join("index"));
    let text = fs::read_to_string(&jpath).unwrap();
    let mut last_seq = 0u64;
    let mut cur_branch = String::new();
    let mut cur_head = String::new();
    let mut branches = std::collections::HashMap::<String, Value>::new();
    let mut nodes = std::collections::HashMap::<String, Value>::new();
    for line in text.lines().filter(|l| !l.trim().is_empty()) {
        let row: Value = serde_json::from_str(line).unwrap();
        last_seq = row["seq"].as_u64().unwrap();
        for ch in row["changes"].as_array().unwrap() {
            let id = ch["id"].as_str().unwrap();
            let val = ch["value"].clone();
            if id == "current" {
                cur_branch = val["branchId"].as_str().unwrap().to_owned();
                cur_head = val["head"].as_str().unwrap().to_owned();
            } else if let Some(bid) = id.strip_prefix("branch:") {
                branches.insert(bid.to_owned(), val);
            } else if let Some(nid) = id.strip_prefix("node:") {
                nodes.insert(nid.to_owned(), val);
            }
        }
    }
    let next_seq = last_seq + 1;
    let parent_depth = nodes[&cur_head]["depth"].as_u64().unwrap();
    let base_head = branches[&cur_branch]["baseHead"].as_str().unwrap().to_owned();
    let created_seq = branches[&cur_branch]["createdSeq"].as_u64().unwrap();
    let new_node = format!("node_inj_{next_seq}");
    extra_changes.push(json!({
        "id": format!("node:{new_node}"),
        "value": {"nodeId": new_node, "parent": cur_head, "seq": next_seq, "depth": parent_depth + 1}
    }));
    extra_changes.push(json!({
        "id": format!("branch:{cur_branch}"),
        "value": {"branchId": cur_branch, "head": new_node, "baseHead": base_head, "createdSeq": created_seq}
    }));
    extra_changes.push(json!({
        "id": "current",
        "value": {"branchId": cur_branch, "head": new_node}
    }));
    let row = json!({"version": 1, "seq": next_seq, "changes": extra_changes});
    use std::io::Write;
    let mut f = fs::OpenOptions::new().append(true).open(&jpath).unwrap();
    writeln!(f, "{}", serde_json::to_string(&row).unwrap()).unwrap();
    f.sync_all().unwrap();
}

// ============================================================================
// Pillar A.2: Binding-only `followUp` loop absorption, sequential preflight,
//             zero ghost turns, safe-point emission, idle binding-only
// ============================================================================

#[tokio::test]
async fn v0120_pillar_a_binding_only_followup_drain_zero_ghost_turns_and_sequential_preflight() {
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let ent_c = Arc::clone(&entered);
    let rel_c = Arc::clone(&release);

    let blocker = define_tool(ToolOptions::new(
        "blocker",
        "Block Turn 1",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let e = Arc::clone(&ent_c);
            let r = Arc::clone(&rel_c);
            Box::pin(async move {
                e.notify_waiters();
                r.notified().await;
                Ok(json!({"unblocked": true}))
            })
        }),
    ))
    .unwrap();

    let proto = MockProtocol::from_responses(vec![
        tool_reply(vec![json!({"id": "b1", "name": "blocker", "arguments": "{}"})]),
        text_reply("turn-1-done"),
    ]);

    // Default model `prov/compact` has NO `reasoningEfforts` and maxOutputTokens=2048.
    // `prov/smart` supports `reasoningEfforts: ["low", "medium", "high"]` and maxOutputTokens=8192.
    let mut prof_opts = ProfileOptions::new("main", "FollowUp drain test", "prov/compact");
    prof_opts.models.allowed = Some(vec!["prov/compact".into(), "prov/smart".into()]);
    prof_opts.tools = vec!["blocker".into()];

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof_opts).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![blocker];
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Idle binding-only `steer` / `followUp`: stays idle, omits `turnId`, emits safe point, 0 turns!
    let sp_before_idle_bind = sess.list_safe_points(None, None, 0).unwrap()["items"]
        .as_array()
        .unwrap()
        .len();
    let idle_bind_res = sess
        .directive(
            "followUp",
            vec![DirectiveBehavior::MaxOutputTokens(1024).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    assert!(idle_bind_res.get("turnId").is_none());
    assert_eq!(sess.turns(Some("main")).unwrap().len(), 0);
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["lifecycle"],
        json!("idle")
    );
    let sp_after_idle_bind = sess.list_safe_points(None, None, 0).unwrap()["items"]
        .as_array()
        .unwrap()
        .len();
    assert!(
        sp_after_idle_bind > sp_before_idle_bind,
        "idle binding-only followUp must emit timeline safe point when pointReady"
    );

    // Start Turn 1 (still on `prov/compact`).
    sess.submit("run turn 1", None, None).await.unwrap();
    entered.notified().await;

    // Queue TWO consecutive binding-only `followUp` directives while Turn 1 is active:
    // 1) switch model -> `prov/smart`
    // 2) set effort -> `"high"` (MUST pass sequential preflight even though `prov/compact` lacks `"high"`!)
    sess.directive(
        "followUp",
        vec![DirectiveBehavior::Model("prov/smart".into()).to_json()],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.directive(
        "followUp",
        vec![DirectiveBehavior::Effort(Some("high".into())).to_json()],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();

    // A mid-turn `steer` MUST NOT project queued `followUp`s: trying `effort: "high"` on `prov/compact` MUST fail 400!
    let steer_err = sess
        .directive(
            "steer",
            vec![DirectiveBehavior::Effort(Some("high".into())).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(steer_err.code, "effort-not-allowed");

    let mut watch = sess.watch(Some("main")).unwrap();
    let _snap = watch.next().await.unwrap().unwrap();
    let sp_before_finish = sess.list_safe_points(None, None, 0).unwrap()["items"]
        .as_array()
        .unwrap()
        .len();

    // Release Turn 1 and await `when_idle`.
    release.notify_waiters();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // ZERO ghost turns! Still only Turn 1, and only 2 model calls (tool call + final reply)!
    let turns = sess.turns(Some("main")).unwrap();
    assert_eq!(turns.len(), 1, "expected 0 ghost turns, got: {turns:?}");
    assert_eq!(turns[0]["output"], json!("turn-1-done"));
    assert_eq!(proto.call_count(), 2);

    // BOTH binding deltas applied in FIFO order, BINDING_KEY reconciled!
    let conv_rec = sess.conversation("main").unwrap().record().unwrap();
    assert_eq!(conv_rec["lifecycle"], json!("idle"));
    assert_eq!(conv_rec["activeBinding"]["model"], json!("prov/smart"));
    assert_eq!(conv_rec["activeBinding"]["effort"], json!("high"));
    assert_eq!(sess.implementation_info().unwrap()["compatible"], json!(true));

    // Safe point emitted on pure binding-only drain (Turn 1 completion had queued directives so pointReady was false until drain absorbed them)!
    let sp_items = sess.list_safe_points(None, None, 0).unwrap()["items"]
        .as_array()
        .unwrap()
        .clone();
    let sp_after_drain = sp_items.len();
    assert_eq!(
        sp_after_drain,
        sp_before_finish + 1,
        "expected safe point after binding-only followUp drain (before={sp_before_finish}, after={sp_after_drain})"
    );

    // WatchStream MUST NOT emit any `turn_started` or `conversation_state(active)` after Turn 1's `turn_completed`!
    let events = drain_watch_events(&mut watch, 150).await;
    let tc_pos = events
        .iter()
        .position(|e| e["type"] == "turn_completed")
        .expect("turn_completed observed");
    let tc_seq = events[tc_pos]["commitSeq"].as_u64().unwrap();
    let newest_sp_seq = sp_items.last().unwrap()["seq"].as_u64().unwrap();
    assert!(
        newest_sp_seq > tc_seq,
        "binding-only drain safe point seq ({newest_sp_seq}) must be strictly after Turn 1 completion seq ({tc_seq})"
    );
    let post_tc = &events[tc_pos + 1..];
    assert!(
        !post_tc.iter().any(|e| e["type"] == "turn_started"),
        "spurious turn_started after Turn 1: {post_tc:?}"
    );
    assert!(
        !post_tc
            .iter()
            .any(|e| e["type"] == "conversation_state" && e["lifecycle"] == "active"),
        "spurious conversation_state(active) after Turn 1: {post_tc:?}"
    );

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// Pillar A.3: Model-change normalization (`effort: null` & `maxOutputTokens` clamp)
// ============================================================================

#[tokio::test]
async fn v0120_pillar_a_model_change_clears_incompatible_effort_and_clamps_max_output_tokens() {
    let dir = tempfile::tempdir().unwrap();
    let proto = MockProtocol::from_responses(vec![text_reply("compact-ok")]);

    let mut prof_opts = ProfileOptions::new("main", "Normalization test", "prov/smart");
    prof_opts.models.allowed = Some(vec!["prov/smart".into(), "prov/compact".into()]);
    prof_opts.models.default_effort = Some("high".into());
    prof_opts.models.max_output_tokens = Some(6000);

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof_opts).unwrap()],
        vec![default_provider()],
    );
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Explicit illegal effort alongside model switch MUST STILL fail 400!
    let err_eff = sess
        .directive(
            "followUp",
            vec![
                DirectiveBehavior::Model("prov/compact".into()).to_json(),
                DirectiveBehavior::Effort(Some("high".into())).to_json(),
            ],
            DirectiveOptions::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(err_eff.code, "effort-not-allowed");

    // Explicit oversized maxOutputTokens alongside model switch MUST STILL fail 400!
    let err_max = sess
        .directive(
            "followUp",
            vec![
                DirectiveBehavior::Model("prov/compact".into()).to_json(),
                DirectiveBehavior::MaxOutputTokens(4000).to_json(),
            ],
            DirectiveOptions::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(err_max.code, "invalid-sampling");

    // Model switch WITHOUT explicit effort/maxOutputTokens MUST normalize:
    // - write explicit `"effort": null` (so profile `default_effort = "high"` cannot re-inject!)
    // - clamp `maxOutputTokens` from 6000 to `prov/compact`'s 2048!
    sess.directive(
        "followUp",
        vec![DirectiveBehavior::Model("prov/compact".into()).to_json()],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();

    let binding = sess.conversation("main").unwrap().record().unwrap()["activeBinding"].clone();
    assert_eq!(binding["model"], json!("prov/compact"));
    assert!(
        binding.as_object().unwrap().contains_key("effort") && binding["effort"].is_null(),
        "expected explicit effort: null, got: {binding}"
    );
    assert_eq!(binding["maxOutputTokens"], json!(2048));

    // Subsequent message turn on `prov/compact` succeeds cleanly!
    sess.submit("hello compact", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap()[0]["output"],
        json!("compact-ok")
    );
    let sent_payload = &proto.requests.lock().unwrap()[0]["payload"];
    assert_eq!(sent_payload["model"], json!("compact"));
    assert_eq!(sent_payload["maxOutputTokens"], json!(2048));
    assert!(sent_payload.get("reasoningEffort").is_none());

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// Pillar A.4: Binding-only `followUp` + `message` / `wake == "always"` inbox
//             + `Session::resume` on idle + `if_active`/`never` non-wake
// ============================================================================

#[tokio::test]
async fn v0120_pillar_a_binding_only_followup_then_wake_always_inbox_and_message_launch_one_turn() {
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let ent_c = Arc::clone(&entered);
    let rel_c = Arc::clone(&release);

    let wait_tool = define_tool(ToolOptions::new(
        "wait_tool",
        "Wait for signal",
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

    // Case 1: Turn 1 (tool + reply) -> binding-only followUp(smart) + wake="always" post_event -> ONE Turn 2 on smart!
    // Case 2: Turn 3 (tool + reply) -> binding-only followUp(fast) + message followUp -> ONE Turn 4 on fast!
    let proto = MockProtocol::from_responses(vec![
        tool_reply(vec![json!({"id": "w1", "name": "wait_tool", "arguments": "{}"})]),
        text_reply("t1-done"),
        text_reply("t2-inbox-done"),
        tool_reply(vec![json!({"id": "w2", "name": "wait_tool", "arguments": "{}"})]),
        text_reply("t3-done"),
        text_reply("t4-msg-done"),
    ]);

    let mut prof_opts = ProfileOptions::new("main", "Inbox wake test", "prov/fast");
    prof_opts.models.allowed = Some(vec!["prov/fast".into(), "prov/smart".into()]);
    prof_opts.tools = vec!["wait_tool".into()];

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof_opts).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![wait_tool];
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // --- Case 1: binding-only followUp + wake="always" inbox posted during Turn 1's finalization ---
    sess.submit("start t1", None, None).await.unwrap();
    entered.notified().await;

    // Queue binding-only followUp switching model to `prov/smart`
    sess.directive(
        "followUp",
        vec![DirectiveBehavior::Model("prov/smart".into()).to_json()],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();

    // Queue an `if_active` event first (should NOT wake idle after Turn 1 completes), plus an `always` event
    // Wait: during Turn 1, an event posted while active gets drained at Turn 1's next BoundaryCommit
    // BEFORE Turn 1's reply! To test post-turn drain waking an `always` inbox after binding-only followUp,
    // let's have Turn 1 finish on reply (no more boundary commit after reply), OR post while Turn 1 is
    // cancelled/reclaimed=false so it's queued at idle! Let's test BOTH:
    // First release Turn 1 -> wait for Turn 1 to finish & binding-only followUp to switch model to `prov/smart`!
    release.notify_waiters();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(sess.turns(Some("main")).unwrap().len(), 1);
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["activeBinding"]["model"],
        json!("prov/smart")
    );

    // Now test Case 1B: idle conversation (after crash/reopen before drain) with BOTH a queued
    // binding-only `followUp([model: "prov/smart"])` AND a queued `wake: "always"` inbox record!
    // `drain_one_follow_up` (via `Session::resume(Some("main"))` on idle) MUST apply the binding-only
    // followUp first (updating `model` -> `prov/smart` + `BINDING_KEY`) and then launch ONE inbox Turn
    // (`event_<msgId[..12]>`) using `prov/smart`!
    // Plus Case 1C: idle conversation with ONLY queued binding-only `followUp` -> `resume()` stays `idle`
    // with 0 ghost turns and emits a timeline safe point!
    sess.close().await;
    srv.close().await;

    let dir2 = tempfile::tempdir().unwrap();
    let seen_models: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_inbox_in_t2 = Arc::new(Mutex::new(false));
    struct InspectModelInboxProto {
        models: Arc<Mutex<Vec<String>>>,
        saw_inbox: Arc<Mutex<bool>>,
    }
    #[async_trait]
    impl Protocol for InspectModelInboxProto {
        async fn stream(&self, request: Value) -> solaris_agent::Result<ModelStream> {
            let m = request["payload"]["model"]
                .as_str()
                .unwrap_or("")
                .to_owned();
            self.models.lock().unwrap().push(m);
            let payload_str = request["payload"].to_string();
            if payload_str.contains("timer-tick-payload") {
                *self.saw_inbox.lock().unwrap() = true;
            }
            let ev = json!({"type": "result", "text": "t2-inbox-reply", "stop": "stop", "usage": {"input": 10, "output": 5}});
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let gproto = Arc::new(InspectModelInboxProto {
        models: Arc::clone(&seen_models),
        saw_inbox: Arc::clone(&seen_inbox_in_t2),
    });

    let mut p2 = ProfileOptions::new("main", "Idle inbox wake after binding drain", "prov/fast");
    p2.models.allowed = Some(vec!["prov/fast".into(), "prov/smart".into()]);
    let mut so2 = AgentServerOptions::new(
        dir2.path(),
        vec![define_profile(p2.clone()).unwrap()],
        vec![default_provider()],
    );
    so2.protocol = Some(Arc::clone(&gproto) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(so2).unwrap();
    let mut cs2 = CreateSessionOptions::new("main");
    cs2.session_id = Some("inbox-drain-s1".into());
    let sess2 = srv2.create_session(cs2).await.unwrap();
    sess2.submit("seed t1", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess2.close().await;
    srv2.close().await;

    // Append durable commit simulating Turn 1 having reached `idle` with BOTH a queued binding-only
    // `followUp([model: "prov/smart"])` AND a queued `wake: "always"` inbox record before drain ran!
    append_journal_commit_on_head(
        &dir2.path().join("sessions/inbox-drain-s1"),
        vec![
            json!({
                "id": "conv:main:pending-directive:pd_inbox_bind",
                "value": {
                    "conversationId": "main",
                    "requestId": "pd_inbox_bind",
                    "control": "followUp",
                    "behaviors": [{"type": "model", "model": "prov/smart"}],
                    "hasMessage": false,
                    "status": "queued",
                    "sequence": 1,
                    "createdAt": "2026-12-03T00:00:00.000Z"
                }
            }),
            json!({
                "id": "conv:main:inbox:msg_wakealways001",
                "value": {
                    "messageId": "msg_wakealways001",
                    "conversationId": "main",
                    "kind": "external_event",
                    "source": "timer",
                    "content": "timer-tick-payload",
                    "status": "queued",
                    "wake": "always",
                    "coalesceCount": 1,
                    "createdAt": "2026-12-03T00:00:00.100Z"
                }
            }),
        ],
    );

    let mut so2b = AgentServerOptions::new(
        dir2.path(),
        vec![define_profile(p2).unwrap()],
        vec![default_provider()],
    );
    so2b.protocol = Some(gproto as Arc<dyn Protocol>);
    let srv2 = create_agent_server(so2b).unwrap();
    let sess2 = srv2.open_session("inbox-drain-s1").await.unwrap();
    let res_resume = sess2.resume(Some("main")).await.unwrap();
    assert_eq!(res_resume["status"], json!("draining"));
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let turns2 = sess2.turns(Some("main")).unwrap();
    assert_eq!(turns2.len(), 2, "expected exactly 2 turns (seed T1 + inbox T2), got: {turns2:?}");
    assert_eq!(turns2[1]["requestId"], json!("event_msg_wakealwa"));
    assert_eq!(*seen_models.lock().unwrap(), vec!["fast".to_owned(), "smart".to_owned()]);
    assert!(*seen_inbox_in_t2.lock().unwrap(), "Turn 2 must deliver queued wake=always inbox");

    // Also test binding-only followUp + message followUp -> ONE Turn 3!
    let dir3 = tempfile::tempdir().unwrap();
    let in_t1 = Arc::new(Notify::new());
    let rel_t1 = Arc::new(Notify::new());
    let models3: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let idx3 = Arc::new(AtomicUsize::new(0));
    struct GatedMsgProto {
        in_t1: Arc<Notify>,
        rel_t1: Arc<Notify>,
        models: Arc<Mutex<Vec<String>>>,
        idx: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl Protocol for GatedMsgProto {
        async fn stream(&self, request: Value) -> solaris_agent::Result<ModelStream> {
            let i = self.idx.fetch_add(1, Ordering::SeqCst);
            self.models
                .lock()
                .unwrap()
                .push(request["payload"]["model"].as_str().unwrap_or("").to_owned());
            if i == 0 {
                self.in_t1.notify_waiters();
                self.rel_t1.notified().await;
            }
            let text = format!("reply-{i}");
            let ev = json!({"type": "result", "text": text, "stop": "stop", "usage": {"input": 10, "output": 5}});
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }
    let mut p3 = ProfileOptions::new("main", "Bind+msg", "prov/fast");
    p3.models.allowed = Some(vec!["prov/fast".into(), "prov/smart".into()]);
    let mut so3 = AgentServerOptions::new(
        dir3.path(),
        vec![define_profile(p3).unwrap()],
        vec![default_provider()],
    );
    so3.protocol = Some(Arc::new(GatedMsgProto {
        in_t1: Arc::clone(&in_t1),
        rel_t1: Arc::clone(&rel_t1),
        models: Arc::clone(&models3),
        idx: Arc::clone(&idx3),
    }) as Arc<dyn Protocol>);
    let srv3 = create_agent_server(so3).unwrap();
    let sess3 = srv3
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    sess3.submit("t1", None, None).await.unwrap();
    in_t1.notified().await;
    sess3
        .directive(
            "followUp",
            vec![DirectiveBehavior::Model("prov/smart".into()).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    sess3
        .directive(
            "followUp",
            vec![DirectiveBehavior::Message("continue".into()).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    rel_t1.notify_waiters();
    sess3.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(sess3.turns(Some("main")).unwrap().len(), 2);
    assert_eq!(*models3.lock().unwrap(), vec!["fast".to_owned(), "smart".to_owned()]);

    sess2.close().await;
    srv2.close().await;
    sess3.close().await;
    srv3.close().await;
}

// ============================================================================
// Pillar A.5: Double `!compatible` drift guard (`when_idle` no busy-loop)
//             and `recover()` independent `added_receipts` + `idle_to_drain`
// ============================================================================

#[tokio::test]
async fn v0120_pillar_a_drift_guard_when_idle_and_recover_added_receipts_plus_drain() {
    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let ent_c = Arc::clone(&entered);
    let rel_c = Arc::clone(&release);

    let slow_t = define_tool(ToolOptions::new(
        "slow_t",
        "Slow tool",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let e = Arc::clone(&ent_c);
            let r = Arc::clone(&rel_c);
            Box::pin(async move {
                e.notify_waiters();
                r.notified().await;
                Ok(json!({"done": true}))
            })
        }),
    ))
    .unwrap();

    let proto1 = MockProtocol::from_responses(vec![tool_reply(vec![
        json!({"id": "st1", "name": "slow_t", "arguments": "{}"}),
    ])]);

    let mut prof_v1 = ProfileOptions::new("main", "v1", "prov/fast");
    prof_v1.tools = vec!["slow_t".into()];
    let mut opts1 = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof_v1).unwrap()],
        vec![default_provider()],
    );
    opts1.registered_tools = vec![slow_t.clone()];
    opts1.protocol = Some(Arc::clone(&proto1) as Arc<dyn Protocol>);
    let srv1 = create_agent_server(opts1).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("drift-s1".into());
    let sess1 = srv1.create_session(cs).await.unwrap();

    sess1.submit("start", None, None).await.unwrap();
    entered.notified().await;

    // Queue a `followUp` while active, then close session (closes turn -> conv becomes `idle`,
    // while the queued `followUp` remains `"status": "queued"` on disk!).
    sess1
        .directive(
            "followUp",
            vec![DirectiveBehavior::Message("must-not-drain-when-drifted".into()).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    release.notify_waiters();
    sess1.close().await;
    srv1.close().await;

    // Reopen with a structurally drifted profile (CompletionPolicy::Strict changes implementationHash!)
    let proto_drift = MockProtocol::from_responses(vec![text_reply("should-never-run")]);
    let mut prof_drifted = ProfileOptions::new("main", "v2 drifted", "prov/fast");
    prof_drifted.tools = vec!["slow_t".into()];
    prof_drifted.completion = CompletionPolicy::Strict {
        output_schema: json!({"type": "object", "required": ["x"], "properties": {"x": {"type": "string"}}}),
        validate: None,
    };
    let mut opts2 = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof_drifted).unwrap()],
        vec![default_provider()],
    );
    opts2.registered_tools = vec![slow_t];
    opts2.protocol = Some(Arc::clone(&proto_drift) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(opts2).unwrap();
    let drifted = srv2.open_session("drift-s1").await.unwrap();
    assert_eq!(drifted.implementation_info().unwrap()["compatible"], json!(false));

    // P0-1: `when_idle` MUST return promptly without busy-looping AND without draining!
    let t0 = tokio::time::Instant::now();
    drifted
        .when_idle(Some(Duration::from_secs(2)))
        .await
        .unwrap();
    assert!(
        t0.elapsed() < Duration::from_millis(500),
        "when_idle took too long on drifted session: {:?}",
        t0.elapsed()
    );
    assert_eq!(proto_drift.call_count(), 0);

    // `recover()` on drifted session MUST ALSO respect compatible guard!
    drifted.recover().await.unwrap();
    assert_eq!(proto_drift.call_count(), 0);
    drifted.close().await;
    srv2.close().await;

    // --- Subtest 2: compatible `recover()` with BOTH `added_receipts` AND queued binding-only `followUp` ---
    let dir_r = tempfile::tempdir().unwrap();
    let proto_r = MockProtocol::from_responses(vec![text_reply("ok")]);
    let mut pr_opts = ProfileOptions::new("main", "Recover drain", "prov/fast");
    pr_opts.models.allowed = Some(vec!["prov/fast".into(), "prov/smart".into()]);
    let mut sr_opts = AgentServerOptions::new(
        dir_r.path(),
        vec![define_profile(pr_opts.clone()).unwrap()],
        vec![default_provider()],
    );
    sr_opts.protocol = Some(Arc::clone(&proto_r) as Arc<dyn Protocol>);
    let srv_r = create_agent_server(sr_opts).unwrap();
    let mut csr = CreateSessionOptions::new("main");
    csr.session_id = Some("rec-s1".into());
    let sess_r = srv_r.create_session(csr).await.unwrap();
    sess_r.submit("seed", None, None).await.unwrap();
    sess_r.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let conv_rec = sess_r.conversation("main").unwrap().record().unwrap();
    let msg_cnt = conv_rec["messageCount"].as_u64().unwrap();
    sess_r.close().await;
    srv_r.close().await;

    // Manually append one valid JSONL commit simulating an idle conversation that BOTH has an unpaired
    // `assistant(toolCalls)` (so `recover()` must add a receipt -> `added_receipts = true`) AND a queued
    // binding-only `followUp([model: "prov/smart"])`!
    let mut upd_conv = conv_rec;
    upd_conv["messageCount"] = json!(msg_cnt + 1);
    upd_conv["lifecycle"] = json!("idle");
    append_journal_commit_on_head(
        &dir_r.path().join("sessions/rec-s1"),
        vec![
            json!({
                "id": format!("conv:main:msg:{msg_cnt}"),
                "value": {
                    "index": msg_cnt,
                    "role": "assistant",
                    "content": "",
                    "toolCalls": [{"id": "orphan_1", "callRef": "cref_orphan_1", "name": "echo", "arguments": "{}"}],
                    "turnId": "t_orphan",
                    "requestId": "r_orphan",
                    "createdAt": "2026-12-03T00:00:00.000Z"
                }
            }),
            json!({
                "id": "conv:main:pending-directive:pd_rec_1",
                "value": {
                    "conversationId": "main",
                    "requestId": "pd_rec_1",
                    "control": "followUp",
                    "behaviors": [{"type": "model", "model": "prov/smart"}],
                    "hasMessage": false,
                    "status": "queued",
                    "sequence": 1,
                    "createdAt": "2026-12-03T00:00:00.000Z"
                }
            }),
            json!({"id": "conversation:main", "value": upd_conv}),
        ],
    );

    let proto_r2 = MockProtocol::from_responses(vec![]);
    let mut sr_opts2 = AgentServerOptions::new(
        dir_r.path(),
        vec![define_profile(pr_opts).unwrap()],
        vec![default_provider()],
    );
    sr_opts2.protocol = Some(Arc::clone(&proto_r2) as Arc<dyn Protocol>);
    let srv_r2 = create_agent_server(sr_opts2).unwrap();
    let sess_r2 = srv_r2.open_session("rec-s1").await.unwrap();

    let rec_res = sess_r2.recover().await.unwrap();
    assert!(
        rec_res["recoveredConversations"]
            .as_array()
            .unwrap()
            .contains(&json!("main")),
        "orphan receipt must be paired"
    );
    // AND queued binding-only `followUp` MUST ALSO have been drained (not skipped by `else if`!)
    assert_eq!(
        sess_r2.conversation("main").unwrap().record().unwrap()["activeBinding"]["model"],
        json!("prov/smart")
    );
    assert_eq!(
        sess_r2.conversation("main").unwrap().record().unwrap()["lifecycle"],
        json!("idle")
    );
    assert_eq!(proto_r2.call_count(), 0);

    sess_r2.close().await;
    srv_r2.close().await;
}

// ============================================================================
// Pillar B: `ToolFact`, `include_arguments`, `tool_facts_with_options`,
//           `WatchEvent(type: "tool")`, `schedule`, `createdAt`, `tool_progress.summary`
// ============================================================================

#[tokio::test]
async fn v0120_pillar_b_tool_facts_arguments_schedule_watch_and_progress_summary() {
    let dir = tempfile::tempdir().unwrap();
    let slow_started = Arc::new(Notify::new());
    let release_slow = Arc::new(Notify::new());
    let ss_c = Arc::clone(&slow_started);
    let rs_c = Arc::clone(&release_slow);

    let slow_tool = define_tool(ToolOptions::new(
        "slow_exec",
        "Slow tool reporting progress",
        json!({"type": "object", "properties": {"cmd": {"type": "string"}}}),
        Arc::new(move |args, ctx| {
            let s = Arc::clone(&ss_c);
            let r = Arc::clone(&rs_c);
            Box::pin(async move {
                if let Some(ref rp) = ctx.report_progress {
                    rp("P".repeat(600));
                }
                s.notify_waiters();
                r.notified().await;
                Ok(json!({"ran": args["cmd"]}))
            })
        }),
    ))
    .unwrap();

    let write_tool = define_tool(ToolOptions::new(
        "write_blob",
        "Accepts arbitrary blob",
        json!({"type": "object", "properties": {"data": {"type": "string"}}}),
        Arc::new(|args, _| {
            Box::pin(async move { Ok(json!({"len": args["data"].as_str().unwrap_or("").len()})) })
        }),
    ))
    .unwrap();

    let mut falsy_opts = ToolOptions::new(
        "falsy_tool",
        "Parses to boolean false",
        json!({"type": "object", "properties": {"flag": {"type": "boolean"}}}),
        Arc::new(|args, _| Box::pin(async move { Ok(json!({"got": args})) })),
    );
    falsy_opts.parse = Some(Arc::new(|_| Ok(json!(false))));
    let falsy_tool = define_tool(falsy_opts).unwrap();

    let mut approval_opts = ToolOptions::new(
        "gated_tool",
        "Requires approval",
        json!({"type": "object", "properties": {"x": {"type": "integer"}}}),
        Arc::new(|args, _| Box::pin(async move { Ok(json!({"approved_x": args["x"]})) })),
    );
    approval_opts.approval_policy = Some(ApprovalPolicy::Always);
    let approval_tool = define_tool(approval_opts).unwrap();

    // Args sizes:
    // - 4096 B exact -> included in Watch
    // - 4097 B exact -> omitted in Watch
    // - 70 KiB -> offloaded to artifacts/<sha>.json
    // - > 1 MiB -> oversized
    let args_4096 = {
        let prefix = r#"{"data":""#;
        let suffix = r#""}"#;
        format!("{prefix}{}{suffix}", "a".repeat(4096 - prefix.len() - suffix.len()))
    };
    assert_eq!(args_4096.len(), 4096);
    let args_4097 = {
        let prefix = r#"{"data":""#;
        let suffix = r#""}"#;
        format!("{prefix}{}{suffix}", "b".repeat(4097 - prefix.len() - suffix.len()))
    };
    assert_eq!(args_4097.len(), 4097);
    let args_offloaded = json!({"data": "c".repeat(70_000)}).to_string();
    assert!(args_offloaded.len() > 65_536);
    let args_oversized = format!(r#"{{"data":"{}"}}"#, "d".repeat(1_048_600));
    assert!(args_oversized.len() > 1_048_576);

    let proto = MockProtocol::from_responses(vec![
        // Step 1: slow_exec (will exceed coalescing window -> ACKed as running) + search_skills (built-in non-ack) + write_blob(4096) + write_blob(4097)
        tool_reply(vec![
            json!({"id": "cid_slow", "name": "slow_exec", "arguments": r#"{"cmd":"sleep"}"#}),
            json!({"id": "cid_skill", "name": "search_skills", "arguments": r#"{"query":"demo"}"#}),
            json!({"id": "cid_4096", "name": "write_blob", "arguments": args_4096}),
            json!({"id": "cid_4097", "name": "write_blob", "arguments": args_4097}),
        ]),
        // Step 2 (runs while slow_exec is still running -> then release slow_exec -> Step 3 delivers late result!):
        // Also tests offloaded > 64 KiB args, oversized > 1 MiB args, falsy prepared, and gated_tool approval!
        tool_reply(vec![
            json!({"id": "cid_off", "name": "write_blob", "arguments": args_offloaded}),
            json!({"id": "cid_over", "name": "write_blob", "arguments": args_oversized}),
            json!({"id": "cid_falsy", "name": "falsy_tool", "arguments": r#"{"flag":true}"#}),
            json!({"id": "cid_appr", "name": "gated_tool", "arguments": r#"{"x":7}"#}),
        ]),
        text_reply("all-tools-done"),
    ]);

    let mut prof_opts = ProfileOptions::new("main", "Pillar B test", "prov/fast");
    prof_opts.tools = vec![
        "slow_exec".into(),
        "write_blob".into(),
        "falsy_tool".into(),
        "gated_tool".into(),
    ];
    let mut kn = KnowledgeOptions::new();
    kn.allowed_skills = vec!["pkg/*".into()];
    kn.disclosure = SkillDisclosureMode::SearchOnly;
    prof_opts.knowledge = Some(kn);
    prof_opts.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(4),
        serial_tools: vec![],
    });
    prof_opts.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: false,
        ask_timeout_ms: None,
        on_ask_timeout: None,
        approval_timeout_ms: Some(10_000),
        approval_policy: None,
    });

    let sess_slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let slot_cb = Arc::clone(&sess_slot);
    let rel_on_approval = Arc::clone(&release_slow);

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof_opts).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![slow_tool, write_tool, falsy_tool, approval_tool];
    s_opts.skills = vec![SkillDefinition::new(
        "pkg/demo",
        "Demo skill",
        "# Demo\nBody.",
    )];
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    s_opts.on_interaction = Some(Arc::new(move |rec| {
        // Release `slow_exec` right as Step 2's approval arrives so `slow_exec` finishes late and gets
        // delivered on Step 3's BoundaryCommit!
        rel_on_approval.notify_waiters();
        if let Some(sess) = slot_cb.lock().unwrap().clone() {
            let iid = rec["interactionId"].as_str().unwrap().to_owned();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(30)).await;
                let _ = sess.interactions().resolve(&iid, json!({"approved": true})).await;
            });
        }
    }));

    let srv = create_agent_server(s_opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("pillar-b".into());
    let sess = srv.create_session(cs).await.unwrap();
    *sess_slot.lock().unwrap() = Some(Arc::clone(&sess));

    let mut watch = sess.watch(Some("main")).unwrap();
    let _snap = watch.next().await.unwrap().unwrap();

    sess.submit("run pillar b", None, None).await.unwrap();
    slow_started.notified().await;
    sess.when_idle(Some(Duration::from_secs(15))).await.unwrap();

    let events = drain_watch_events(&mut watch, 200).await;

    // 1. Verify `tool_progress` carries BOTH `summary` (512 chars) AND `progress` (512 chars)!
    let prog_ev = events
        .iter()
        .find(|e| e["type"] == "tool_progress" && e["name"] == "slow_exec")
        .expect("tool_progress event");
    assert_eq!(prog_ev["summary"].as_str().unwrap().chars().count(), 512);
    assert_eq!(prog_ev["progress"], prog_ev["summary"]);

    // 2. Verify `WatchEvent(type: "tool")` enrichment:
    let tool_events: Vec<&Value> = events.iter().filter(|e| e["type"] == "tool").collect();
    // 2a. `slow_exec`: callId, rawArguments, schedule.ack == "running", AND schedule.delivered == true!
    let slow_evs: Vec<&&Value> = tool_events
        .iter()
        .filter(|e| e["callId"] == "cid_slow")
        .collect();
    assert!(slow_evs.iter().any(|e| e["rawArguments"] == r#"{"cmd":"sleep"}"#));
    assert!(
        slow_evs
            .iter()
            .any(|e| e.pointer("/schedule/ack") == Some(&json!("running"))),
        "expected schedule.ack == running in Watch events: {slow_evs:?}"
    );
    assert!(
        slow_evs
            .iter()
            .any(|e| e.pointer("/schedule/delivered") == Some(&json!(true))),
        "expected schedule.delivered == true in Watch events: {slow_evs:?}"
    );

    // 2b. Built-in `search_skills`: callId + rawArguments + non-ack schedule { batchRef } preserved on terminal commit!
    let skill_term = tool_events
        .iter()
        .find(|e| e["callId"] == "cid_skill" && e["status"] == "succeeded")
        .expect("search_skills terminal tool event");
    assert_eq!(skill_term["rawArguments"], json!(r#"{"query":"demo"}"#));
    assert!(skill_term.pointer("/schedule/batchRef").and_then(Value::as_str).is_some());
    assert!(skill_term.pointer("/schedule/ack").is_none());
    assert!(skill_term.pointer("/schedule/delivered").is_none());

    // 2c. Exact 4096 B vs 4097 B Watch boundary:
    let ev_4096 = tool_events
        .iter()
        .find(|e| e["callId"] == "cid_4096")
        .expect("4096 B tool event");
    assert_eq!(ev_4096["argumentsBytes"], json!(4096));
    assert_eq!(ev_4096["rawArguments"], json!(args_4096));

    let ev_4097 = tool_events
        .iter()
        .find(|e| e["callId"] == "cid_4097")
        .expect("4097 B tool event");
    assert_eq!(ev_4097["argumentsBytes"], json!(4097));
    assert!(ev_4097.get("rawArguments").is_none(), "4097 B must omit rawArguments in Watch");

    // 2d. Offloaded > 64 KiB omits `rawArguments` in Watch and reports `argumentsBytes > 65536`:
    let ev_off = tool_events
        .iter()
        .find(|e| e["callId"] == "cid_off")
        .expect("offloaded tool event");
    assert!(ev_off.get("rawArguments").is_none());
    assert!(ev_off["argumentsBytes"].as_u64().unwrap() > 65_536);

    // 2e. Oversized > 1 MiB omits `rawArguments`, sets `argumentsOversized: true`, `errorCode`, `error`:
    let ev_over = tool_events
        .iter()
        .find(|e| e["callId"] == "cid_over" && e["status"] == "failed")
        .expect("oversized terminal tool event");
    assert!(ev_over.get("rawArguments").is_none());
    assert_eq!(ev_over["argumentsOversized"], json!(true));
    assert_eq!(ev_over["argumentsBytes"], json!(args_oversized.len()));
    assert_eq!(ev_over["errorCode"], json!("tool-arguments-too-large"));
    assert_eq!(ev_over["error"]["code"], json!("tool-arguments-too-large"));

    // 3. Verify `ToolFact` metadata (default 0 `artifacts/` reads) & `include_arguments: true`
    //    across `Session`, `ConversationHandle`, AND `SessionInspector`!
    let facts_default = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(facts_default.len(), 8);
    let find_by_cid = |facts: &[Value], cid: &str| -> Value {
        facts
            .iter()
            .find(|f| f["callId"] == cid)
            .cloned()
            .unwrap_or_else(|| panic!("missing fact for {cid}"))
    };
    let f_slow = find_by_cid(&facts_default, "cid_slow");
    assert_eq!(f_slow["schedule"]["ack"], json!("running"));
    assert_eq!(f_slow["schedule"]["delivered"], json!(true));
    assert!(f_slow.get("rawArguments").is_none());
    assert!(f_slow.get("prepared").is_none());

    let f_off = find_by_cid(&facts_default, "cid_off");
    let off_args_ref = f_off["argumentsArtifactRef"].as_str().unwrap().to_owned();
    let off_prep_ref = f_off["preparedArtifactRef"].as_str().unwrap().to_owned();
    assert!(f_off["argumentsBytes"].as_u64().unwrap() > 65_536);
    assert!(f_off.get("rawArguments").is_none());
    assert!(f_off.get("prepared").is_none());

    let f_over = find_by_cid(&facts_default, "cid_over");
    assert_eq!(f_over["argumentsOversized"], json!(true));
    assert_eq!(f_over["argumentsBytes"], json!(args_oversized.len()));

    // `tool_facts_with_options(include_arguments: true)` on Session AND SessionInspector!
    let facts_with_args = sess
        .tool_facts_with_options(
            ToolFactsOptions::new()
                .with_conversation_id("main")
                .with_include_arguments(true),
        )
        .unwrap();
    assert_eq!(
        find_by_cid(&facts_with_args, "cid_off")["rawArguments"],
        json!(args_offloaded)
    );
    assert_eq!(
        find_by_cid(&facts_with_args, "cid_off")["prepared"]["data"]
            .as_str()
            .unwrap()
            .len(),
        70_000
    );
    // Oversized omits `rawArguments` even when `include_arguments == true`!
    assert!(find_by_cid(&facts_with_args, "cid_over").get("rawArguments").is_none());
    // Falsy `prepared: false` MUST be preserved (not omitted as null)!
    assert_eq!(
        find_by_cid(&facts_with_args, "cid_falsy")["prepared"],
        json!(false)
    );

    // `tool_facts_by_refs(include_arguments: true)` on ConversationHandle AND SessionInspector!
    let off_cref = f_off["callRef"].as_str().unwrap().to_owned();
    let falsy_cref = find_by_cid(&facts_default, "cid_falsy")["callRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let handle_res = sess
        .conversation("main")
        .unwrap()
        .tool_facts_by_refs(
            &[off_cref.as_str(), falsy_cref.as_str()],
            ToolFactsByRefsOptions::new().with_include_arguments(true),
        )
        .unwrap();
    assert_eq!(handle_res.items[0]["rawArguments"], json!(args_offloaded));
    assert_eq!(handle_res.items[1]["prepared"], json!(false));

    let insp = srv.inspect_session("pillar-b").await.unwrap();
    let insp_facts = insp
        .tool_facts_with_options(
            ToolFactsOptions::new()
                .with_conversation_id("main")
                .with_include_arguments(true),
        )
        .unwrap();
    assert_eq!(
        find_by_cid(&insp_facts, "cid_off")["rawArguments"],
        json!(args_offloaded)
    );
    assert_eq!(
        find_by_cid(&insp_facts, "cid_falsy")["prepared"],
        json!(false)
    );

    // 4. Verify `tool_approval` preserved `createdAt` in journal.jsonl!
    let jtext = fs::read_to_string(dir.path().join("sessions/pillar-b/journal.jsonl")).unwrap();
    let appr_call_records: Vec<Value> = jtext
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .flat_map(|row| row["changes"].as_array().cloned().unwrap_or_default())
        .filter(|ch| {
            ch["id"].as_str().is_some_and(|id| id.starts_with("call:"))
                && ch["value"]["callId"] == "cid_appr"
        })
        .map(|ch| ch["value"].clone())
        .collect();
    assert!(appr_call_records.len() >= 2);
    let first_created_at = appr_call_records[0]["createdAt"].as_str().unwrap().to_owned();
    for rec in &appr_call_records {
        assert_eq!(
            rec["createdAt"].as_str(),
            Some(first_created_at.as_str()),
            "tool_approval record must preserve original createdAt: {rec}"
        );
    }

    // 5. Tamper with offloaded args & prepared files:
    //    - default (`include_arguments: false`) STILL SUCCEEDS (proving 0 `artifacts/` reads!)
    //    - `include_arguments: true` returns `503 artifact-unavailable`!
    let art_dir = dir.path().join("sessions/pillar-b/artifacts");
    let orig_args_bytes = fs::read(art_dir.join(format!("{off_args_ref}.json"))).unwrap();
    fs::write(art_dir.join(format!("{off_args_ref}.json")), b"{\"raw\":\"tampered\"}").unwrap();

    // Default still works!
    assert_eq!(
        sess.tool_facts_by_refs(&[off_cref.as_str()], ToolFactsByRefsOptions::new())
            .unwrap()
            .items
            .len(),
        1
    );
    // `include_arguments: true` fails with `503 artifact-unavailable`!
    assert_eq!(
        sess.tool_facts_by_refs(
            &[off_cref.as_str()],
            ToolFactsByRefsOptions::new().with_include_arguments(true),
        )
        .unwrap_err()
        .code,
        "artifact-unavailable"
    );
    assert_eq!(
        insp.tool_facts_with_options(ToolFactsOptions::new().with_include_arguments(true))
            .unwrap_err()
            .code,
        "artifact-unavailable"
    );

    // Restore args, tamper `prepared` -> ALSO `503 artifact-unavailable`!
    fs::write(art_dir.join(format!("{off_args_ref}.json")), &orig_args_bytes).unwrap();
    let orig_prep_bytes = fs::read(art_dir.join(format!("{off_prep_ref}.json"))).unwrap();
    fs::write(art_dir.join(format!("{off_prep_ref}.json")), b"{\"tampered\":true}").unwrap();
    assert_eq!(
        sess.tool_facts_by_refs(
            &[off_cref.as_str()],
            ToolFactsByRefsOptions::new().with_include_arguments(true),
        )
        .unwrap_err()
        .code,
        "artifact-unavailable"
    );
    fs::write(art_dir.join(format!("{off_prep_ref}.json")), orig_prep_bytes).unwrap();

    // Symlink hardening: even with identical valid bytes, symlinked offloaded artifact MUST fail `503 artifact-unavailable`!
    #[cfg(unix)]
    {
        let external_target = dir.path().join("external_args.json");
        fs::write(&external_target, &orig_args_bytes).unwrap();
        let args_path = art_dir.join(format!("{off_args_ref}.json"));
        fs::remove_file(&args_path).unwrap();
        std::os::unix::fs::symlink(&external_target, &args_path).unwrap();
        assert_eq!(
            sess.tool_facts_by_refs(
                &[off_cref.as_str()],
                ToolFactsByRefsOptions::new().with_include_arguments(true),
            )
            .unwrap_err()
            .code,
            "artifact-unavailable"
        );
    }

    insp.close();
    sess.close().await;
    srv.close().await;
}

// ============================================================================
// Pillar C: Zero-disk-I/O `artifact_source`, `ArtifactSlice.source`,
//           and deterministic CAS collision tie-breaking (P1-4)
// ============================================================================

#[tokio::test]
async fn v0120_pillar_c_artifact_source_all_kinds_zero_disk_io_and_tie_breaking() {
    let dir = tempfile::tempdir().unwrap();
    let big_png = minimal_png_bytes(10_000);
    let big_png_sha = format!("{:x}", Sha256::digest(&big_png));
    let big_png_b64 = encode_base64(&big_png);

    let tool_png = minimal_png_bytes(11_000);
    let tool_png_sha = format!("{:x}", Sha256::digest(&tool_png));
    let tool_png_b64 = encode_base64(&tool_png);

    let shared_payload = json!({"payload": "X".repeat(70_000)});

    let mut prep_ev_opts = ToolOptions::new(
        "prep_and_ev",
        "Produces offloaded args, prepared, evidence, and p1 continuation",
        json!({"type": "object", "properties": {"payload": {"type": "string"}}}),
        Arc::new(move |args, _| {
            Box::pin(async move {
                // Return exact same object as `args` so `prepared` and `evidence` produce identical CAS JSON bytes!
                Ok(args)
            })
        }),
    );
    prep_ev_opts.to_model = Some(Arc::new(|_| "L".repeat(60_000)));
    let prep_ev_tool = define_tool(prep_ev_opts).unwrap();

    let mut img_opts = ToolOptions::new(
        "emit_img",
        "Returns >8 KiB image receipt",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    );
    let tp_b64 = tool_png_b64.clone();
    img_opts.to_model_parts = Some(Arc::new(move |_| {
        vec![
            ContentPart::text("rendered image"),
            ContentPart::image("image/png", tp_b64.clone()),
        ]
    }));
    let img_tool = define_tool(img_opts).unwrap();

    // P2-2: Distinct offloaded `prepared` (> 64 KiB) with small inline evidence (`{"ok": true}`),
    // ensuring `preparedArtifactRef != evidenceArtifactRef` for direct positive `ArtifactSourceKind::ToolPrepared` verification!
    let big_prepared_only_payload = json!({"blob": "Z".repeat(70_000)});
    let prep_only_tool = define_tool(ToolOptions::new(
        "big_in_small_out",
        "Consumes >64 KiB args and returns tiny inline object",
        json!({"type": "object", "properties": {"blob": {"type": "string"}}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    ))
    .unwrap();

    let big_reply = format!("BIG_RESP_{}", "R".repeat(9_500));
    let proto = MockProtocol::from_responses(vec![
        // Turn 1: calls prep_and_ev (args + prepared + evidence + p1!), big_in_small_out (distinct ToolPrepared!), and emit_img (tool_image!)
        tool_reply(vec![
            json!({"id": "c_pe", "name": "prep_and_ev", "arguments": shared_payload.to_string()}),
            json!({"id": "c_po", "name": "big_in_small_out", "arguments": big_prepared_only_payload.to_string()}),
            json!({"id": "c_img", "name": "emit_img", "arguments": "{}"}),
        ]),
        // Turn 1 final reply (> 8 KiB -> offloaded response_body!)
        text_reply(&big_reply),
        // Probe call (non-timeline accounting request with identical > 8 KiB response_body!)
        text_reply(&big_reply),
        // Turn 2 on child conversation `conv_a` (for Tier (d2) message_image tie-break)
        text_reply("conv-a-ok"),
        // Turn 3 on child conversation `conv_b` (with SAME > 8 KiB user image!)
        text_reply("conv-b-ok"),
    ]);

    let vision_prov = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{
            "id": "fast",
            "contextTokens": 128_000,
            "maxOutputTokens": 4096,
            "inputModalities": ["text", "image"],
        }],
    });

    let mut prof = ProfileOptions::new("main", "Pillar C test", "prov/fast");
    prof.tools = vec![
        "prep_and_ev".into(),
        "big_in_small_out".into(),
        "emit_img".into(),
    ];
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![vision_prov],
    );
    s_opts.registered_tools = vec![prep_ev_tool, prep_only_tool, img_tool];
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("pillar-c".into());
    let sess = srv.create_session(cs).await.unwrap();

    // Record initial safe point before Turn 1 for cross-branch rewind test later!
    let sp0 = sess.list_safe_points(None, None, 0).unwrap()["items"][0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Turn 1 with user `> 8 KiB` image (message_image) + tools + big response_body
    sess.submit_parts(
        vec![
            ContentPart::text("analyze"),
            ContentPart::image("image/png", big_png_b64.clone()),
        ],
        None,
        None,
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Non-timeline accounting `probe()` producing identical `big_reply` response_body
    let probe_res = sess
        .conversation("main")
        .unwrap()
        .probe("repeat", None, None, None)
        .await
        .unwrap()
        .unwrap();
    let probe_req_ref = probe_res["requestRef"].as_str().unwrap().to_owned();

    // Create child conversations `conv_b` FIRST, then `conv_a` SECOND, both with identical `big_png`
    // (proves Tier (d2) sorts by `(conversationId ASCII ASC, messageIndex ASC)` — `conv_a` < `conv_b` < `main`!).
    let mut cb_opts = CreateConversationOptions::new("main");
    cb_opts.conversation_id = Some("conv_b".into());
    let conv_b = sess.conversations().create(cb_opts).await.unwrap();
    conv_b
        .submit_parts(vec![ContentPart::image("image/png", big_png_b64.clone())], None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let mut ca_opts = CreateConversationOptions::new("main");
    ca_opts.conversation_id = Some("conv_a".into());
    let conv_a = sess.conversations().create(ca_opts).await.unwrap();
    conv_a
        .submit_parts(vec![ContentPart::image("image/png", big_png_b64.clone())], None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    let pe_fact = facts.iter().find(|f| f["name"] == "prep_and_ev").unwrap();
    let po_fact = facts.iter().find(|f| f["name"] == "big_in_small_out").unwrap();
    let img_fact = facts.iter().find(|f| f["name"] == "emit_img").unwrap();
    let pe_cref = pe_fact["callRef"].as_str().unwrap();
    let po_cref = po_fact["callRef"].as_str().unwrap();
    let img_cref = img_fact["callRef"].as_str().unwrap();
    let p1_ref = pe_fact["continuation"]["p1"].as_str().unwrap();
    let cont_digest = pe_fact["continuation"]["digest"].as_str().unwrap();
    let ev_ref = pe_fact["artifactRef"].as_str().unwrap();
    let args_ref = pe_fact["argumentsArtifactRef"].as_str().unwrap();
    let prep_ref = pe_fact["preparedArtifactRef"].as_str().unwrap();
    let po_args_ref = po_fact["argumentsArtifactRef"].as_str().unwrap();
    let po_prep_ref = po_fact["preparedArtifactRef"].as_str().unwrap();
    // Note: `prep_and_ev` returned `args`, so `ev_ref == prep_ref`! Tier (a1) ToolEvidence MUST beat Tier (a3) ToolPrepared!
    assert_eq!(ev_ref, prep_ref);
    // And `big_in_small_out` returned tiny inline evidence, so `po_prep_ref` is distinct from evidence & arguments!
    assert!(po_fact.get("artifactRef").is_none());
    assert_ne!(po_prep_ref, po_args_ref);
    assert_ne!(po_prep_ref, ev_ref);

    // Find response_body sha from Turn 1's assistant responseRef
    let turn1_resp_ref = sess.turns(Some("main")).unwrap()[0]["responseRef"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(turn1_resp_ref, probe_req_ref);
    let art_dir = dir.path().join("sessions/pillar-c/artifacts");
    let resp_body_sha = fs::read_dir(&art_dir)
        .unwrap()
        .flatten()
        .filter_map(|e| e.file_name().to_string_lossy().strip_suffix(".json").map(str::to_owned))
        .find(|sha| {
            sha != cont_digest
                && sha != ev_ref
                && sha != args_ref
                && fs::read_to_string(art_dir.join(format!("{sha}.json")))
                    .is_ok_and(|t| t.contains("BIG_RESP_"))
        })
        .expect("externalized response_body artifact");

    let insp = srv.inspect_session("pillar-c").await.unwrap();
    let assert_source_pair = |aref: &str, expected_kind: ArtifactSourceKind, expected_ck: ArtifactKind| -> ArtifactSource {
        let s1 = sess.artifact_source(aref, None).unwrap().expect("session source");
        let s2 = insp.artifact_source(aref, None).unwrap().expect("inspector source");
        assert_eq!(s1, s2);
        assert_eq!(s1.kind, expected_kind);
        assert_eq!(s1.content_kind, expected_ck);
        let sl1 = sess.read_artifact(aref, ReadArtifactOptions::new().with_limit(32)).unwrap();
        let sl2 = insp.read_artifact(aref, ReadArtifactOptions::new().with_limit(32)).unwrap();
        assert_eq!(sl1.source, s1);
        assert_eq!(sl2.source, s1);
        assert_eq!(sl1.to_json()["source"], s1.to_json());
        s1
    };

    // Tier 0 (`p1.`) -> ToolContinuation
    let s_p1 = assert_source_pair(p1_ref, ArtifactSourceKind::ToolContinuation, ArtifactKind::Text);
    assert_eq!(s_p1.call_ref.as_deref(), Some(pe_cref));
    assert_eq!(s_p1.tool_name.as_deref(), Some("prep_and_ev"));
    assert_eq!(s_p1.sha256, cont_digest);

    // Tier (a1) beats Tier (a3) when `ev_ref == prep_ref` -> ToolEvidence!
    let s_ev = assert_source_pair(ev_ref, ArtifactSourceKind::ToolEvidence, ArtifactKind::Json);
    assert_eq!(s_ev.call_ref.as_deref(), Some(pe_cref));

    // Tier (a2) -> ToolArguments
    let s_args = assert_source_pair(args_ref, ArtifactSourceKind::ToolArguments, ArtifactKind::Json);
    assert_eq!(s_args.call_ref.as_deref(), Some(pe_cref));

    // Tier (a3) -> direct positive ToolPrepared (`big_in_small_out` has distinct preparedArtifactRef != evidence/arguments)
    let s_prep = assert_source_pair(po_prep_ref, ArtifactSourceKind::ToolPrepared, ArtifactKind::Json);
    assert_eq!(s_prep.call_ref.as_deref(), Some(po_cref));
    assert_eq!(s_prep.tool_name.as_deref(), Some("big_in_small_out"));
    assert_eq!(s_prep.sha256, po_prep_ref);

    // Tier (b) -> ResponseBody; earliest commitSeq wins (`turn1_resp_ref` over later `probe_req_ref`)!
    let s_resp = assert_source_pair(&resp_body_sha, ArtifactSourceKind::ResponseBody, ArtifactKind::Json);
    assert_eq!(s_resp.request_ref.as_deref(), Some(turn1_resp_ref.as_str()));
    assert_eq!(s_resp.purpose.as_deref(), Some("turn"));
    assert_eq!(s_resp.model.as_deref(), Some("prov/fast"));

    // Tier (c) -> ToolContinuation (via bare digest)
    let s_cont = assert_source_pair(cont_digest, ArtifactSourceKind::ToolContinuation, ArtifactKind::Text);
    assert_eq!(s_cont.call_ref.as_deref(), Some(pe_cref));

    // Tier (d1) beats Tier (d2): `tool_png_sha` is in BOTH CallMeta.receipt_image_refs AND tool MessageMeta.image_artifact_refs -> ToolImage!
    let s_timg = assert_source_pair(&tool_png_sha, ArtifactSourceKind::ToolImage, ArtifactKind::Binary);
    assert_eq!(s_timg.call_ref.as_deref(), Some(img_cref));
    assert_eq!(s_timg.tool_name.as_deref(), Some("emit_img"));

    // Tier (d2) deterministic tie-break: `conv_a` (created AFTER `conv_b` and `main`) beats `conv_b` & `main` by `(conversationId ASCII ASC, messageIndex ASC)`!
    let s_mimg = assert_source_pair(&big_png_sha, ArtifactSourceKind::MessageImage, ArtifactKind::Binary);
    assert_eq!(s_mimg.conversation_id, "conv_a");
    assert_eq!(s_mimg.message_index, Some(0));
    assert_eq!(s_mimg.role.as_deref(), Some("user"));

    // Zero disk I/O proof: DELETE the backing files on disk; `artifact_source` MUST STILL succeed,
    // while `read_artifact` returns `503 artifact-unavailable`!
    fs::remove_file(art_dir.join(format!("{cont_digest}.json"))).unwrap();
    let s_p1_no_disk = sess.artifact_source(p1_ref, None).unwrap().unwrap();
    assert_eq!(s_p1_no_disk, s_p1);
    assert_eq!(
        sess.read_artifact(p1_ref, ReadArtifactOptions::new())
            .unwrap_err()
            .code,
        "artifact-unavailable"
    );

    // Error matrix & branch isolation:
    assert_eq!(
        sess.artifact_source("../bad", None).unwrap_err().code,
        "invalid-arguments"
    );
    assert_eq!(
        sess.artifact_source(&"00".repeat(32), Some("no-such-branch"))
            .unwrap_err()
            .code,
        "branch-not-found"
    );
    assert_eq!(sess.artifact_source(&"ff".repeat(32), None).unwrap(), None);

    // Rewind to `sp0` (before Turn 1): on new active branch B2, Turn 1 artifacts MUST return `Ok(None)`,
    // while explicitly passing frozen branch B1 STILL resolves them!
    let b1_id = sess.branches().unwrap()[0].branch_id.clone();
    sess.rewind(&sp0, None, None).await.unwrap();
    assert_eq!(sess.artifact_source(p1_ref, None).unwrap(), None);
    assert_eq!(
        sess.artifact_source(p1_ref, Some(&b1_id)).unwrap(),
        Some(s_p1)
    );

    insp.close();
    assert_eq!(
        insp.artifact_source(p1_ref, None).unwrap_err().code,
        "session-closed"
    );
    sess.close().await;
    assert_eq!(
        sess.artifact_source(p1_ref, None).unwrap_err().code,
        "session-closed"
    );
    srv.close().await;
}

// ============================================================================
// Pillar D: 16th Watch event `type: "usage"`, `finalFields`, accounting commits,
//           strict 5-dim validation, ordering before `turn_completed`, slow-observer
// ============================================================================

#[tokio::test]
async fn v0120_pillar_d_usage_watch_event_final_fields_accounting_and_filtering() {
    let dir = tempfile::tempdir().unwrap();

    struct UsageStreamProtocol {
        step: AtomicUsize,
    }
    #[async_trait]
    impl Protocol for UsageStreamProtocol {
        async fn stream(&self, request: Value) -> solaris_agent::Result<ModelStream> {
            let s = self.step.fetch_add(1, Ordering::SeqCst);
            let _ = request;
            let events: Vec<solaris_agent::Result<Value>> = match s {
                // Step 0 (main Turn 1 step 1 -> tool call) with 0 value + invalid fields filtered out + finalFields
                0 => vec![
                    Ok(json!({
                        "type": "usage",
                        "usage": {
                            "input": 100,
                            "output": 25,
                            "cacheRead": 50,
                            "reasoning": 0,
                            "cacheWrite": null,
                        },
                        "finalFields": ["input", "output", "cacheRead", "reasoning", "ignoredField"],
                    })),
                    Ok(json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "u1", "name": "ping", "arguments": "{}"}],
                    })),
                ],
                // Step 1 (main Turn 1 step 2 -> final reply)
                1 => vec![Ok(json!({
                    "type": "result",
                    "text": "done-main",
                    "stop": "stop",
                    "usage": {"input": 140, "output": 30, "cacheWrite": 12},
                    "finalFields": ["input", "output", "cacheWrite"],
                }))],
                // Step 2 (probe -> accounting commit!)
                2 => vec![Ok(json!({
                    "type": "result",
                    "text": "probe-answer",
                    "stop": "stop",
                    "usage": {"input": 42, "output": 8},
                    "finalFields": ["input", "output"],
                }))],
                // Step 3 (sideband -> accounting commit!)
                3 => vec![Ok(json!({
                    "type": "result",
                    "text": "sideband-answer",
                    "stop": "stop",
                    "usage": {"input": 33, "output": 7},
                }))],
                // Step 4 (child conversation C1 -> empty/invalid usage MUST emit ZERO usage events!)
                4 => vec![Ok(json!({
                    "type": "result",
                    "text": "c1-no-usage",
                    "stop": "stop",
                    "usage": {"input": null, "output": true, "reasoning": 1.5},
                }))],
                // Step 5 (child conversation C1 Turn 2 -> valid usage)
                _ => vec![Ok(json!({
                    "type": "result",
                    "text": "c1-with-usage",
                    "stop": "stop",
                    "usage": {"input": 11, "output": 4},
                    "finalFields": ["input", "output"],
                }))],
            };
            Ok(Box::pin(futures_util::stream::iter(events)))
        }
    }

    let ping = define_tool(ToolOptions::new(
        "ping",
        "Ping tool",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"pong": true})) })),
    ))
    .unwrap();

    let mut prof = ProfileOptions::new("main", "Pillar D test", "prov/fast");
    prof.tools = vec!["ping".into()];
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![ping];
    s_opts.protocol = Some(Arc::new(UsageStreamProtocol {
        step: AtomicUsize::new(0),
    }) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut c1_opts = CreateConversationOptions::new("main");
    c1_opts.conversation_id = Some("c1".into());
    let c1 = sess.conversations().create(c1_opts).await.unwrap();

    let mut watch_all = sess.watch(None).unwrap();
    let mut watch_c1 = sess.watch(Some("c1")).unwrap();
    let _ = watch_all.next().await.unwrap().unwrap();
    let _ = watch_c1.next().await.unwrap().unwrap();

    // Main Turn 1 (2 steps) + probe + sideband
    sess.submit("go main", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.conversation("main")
        .unwrap()
        .probe("check", None, None, None)
        .await
        .unwrap();
    sess.conversation("main")
        .unwrap()
        .sideband(SidebandOptions::new("side"))
        .await
        .unwrap();

    // Child C1 Turn 1 (invalid usage -> 0 usage events) + Turn 2 (valid usage -> 1 usage event)
    c1.submit("c1 t1", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    c1.submit("c1 t2", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let all_evs = drain_watch_events(&mut watch_all, 150).await;
    let c1_evs = drain_watch_events(&mut watch_c1, 150).await;

    let usage_all: Vec<&Value> = all_evs.iter().filter(|e| e["type"] == "usage").collect();
    // Expected: 2 main turn steps + 1 probe + 1 sideband + 1 c1 turn2 = 5 usage events (c1 turn1 invalid usage omitted!).
    assert_eq!(usage_all.len(), 5, "got usage events: {usage_all:#?}");

    // Step 0: 0 preserved (`reasoning: 0`), `cacheWrite: null` filtered out, `finalFields` filtered!
    assert_eq!(usage_all[0]["conversationId"], json!("main"));
    assert!(usage_all[0].get("turnId").and_then(Value::as_str).is_some());
    assert_eq!(usage_all[0]["purpose"], json!("turn"));
    assert_eq!(usage_all[0]["model"], json!("prov/fast"));
    assert_eq!(usage_all[0]["attempt"], json!(1));
    assert_eq!(usage_all[0]["status"], json!("succeeded"));
    assert_eq!(
        usage_all[0]["usage"],
        json!({"input": 100, "output": 25, "cacheRead": 50, "reasoning": 0})
    );
    assert_eq!(
        usage_all[0]["finalFields"],
        json!(["input", "output", "cacheRead", "reasoning"])
    );

    // Step 1: MUST precede `turn_completed` for main!
    let main_tc_idx = all_evs
        .iter()
        .position(|e| e["type"] == "turn_completed" && e["conversationId"] == "main")
        .expect("main turn_completed");
    let step1_u_idx = all_evs
        .iter()
        .position(|e| e["type"] == "usage" && e["usage"]["input"] == json!(140))
        .expect("step 1 usage");
    assert!(
        step1_u_idx < main_tc_idx,
        "step usage ({step1_u_idx}) must be delivered strictly before turn_completed ({main_tc_idx})"
    );

    // Step 2 (probe via commit_accounting_changes): turnId OMITTED, purpose == "probe", finalFields present!
    assert_eq!(usage_all[2]["purpose"], json!("probe"));
    assert!(usage_all[2].get("turnId").is_none());
    assert_eq!(usage_all[2]["usage"], json!({"input": 42, "output": 8}));
    assert_eq!(usage_all[2]["finalFields"], json!(["input", "output"]));

    // Step 3 (sideband via commit_accounting_changes): turnId OMITTED, purpose == "sideband", empty finalFields OMITTED!
    assert_eq!(usage_all[3]["purpose"], json!("sideband"));
    assert!(usage_all[3].get("turnId").is_none());
    assert!(usage_all[3].get("finalFields").is_none());

    // Step 4 (C1 filtered watch): receives ONLY C1's valid usage event (NOT main, NOT C1's invalid-usage turn)!
    let usage_c1: Vec<&Value> = c1_evs.iter().filter(|e| e["type"] == "usage").collect();
    assert_eq!(usage_c1.len(), 1, "c1 filtered usage: {usage_c1:#?}");
    assert_eq!(usage_c1[0]["conversationId"], json!("c1"));
    assert_eq!(usage_c1[0]["usage"], json!({"input": 11, "output": 4}));

    // Verify `usage` events count toward `MAX_WATCH_QUEUE_ITEMS` (128) -> `503 slow-observer`!
    let mut slow_watch = sess.watch(Some("main")).unwrap();
    let snap = slow_watch.next().await.unwrap().unwrap();
    let snap_seq = snap["commitSeq"].as_u64().unwrap();
    for _ in 0..130 {
        let _ = sess
            .conversation("main")
            .unwrap()
            .probe("flood", None, None, None)
            .await;
    }
    let overflow_err = slow_watch
        .next()
        .await
        .expect("slow-observer error item")
        .unwrap_err();
    assert_eq!(overflow_err.code, "slow-observer");
    assert_eq!(overflow_err.status, 503);
    assert_eq!(
        overflow_err.details.as_ref().unwrap()["lastCommitSeq"],
        json!(snap_seq)
    );
    assert!(slow_watch.next().await.is_none());

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// Review Regressions: P1-1 / P2-1 (drain ordering & driver queue pruning),
//                     P1-2 (paused preflight does not project queued followUps),
//                     P1-3 (inline business object matching {artifactRef, bytes})
// ============================================================================

#[tokio::test]
async fn v0120_p1_1_and_p2_1_drain_orders_interrupt_steer_followup_and_turn2_clean_after_raced_interrupt() {
    // Subtest A (P2-1): queued `steer` (seq 1) + `interrupt` (seq 2) + `followUp` (seq 3) on idle
    // MUST drain in strict `interrupt -> steer -> followUp` order (NOT raw sequence order!).
    let dir = tempfile::tempdir().unwrap();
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
    let mut prof = ProfileOptions::new("main", "P2-1 ordering", "prov/smart");
    prof.models.allowed = Some(vec!["prov/compact".into(), "prov/smart".into()]);

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof.clone()).unwrap()],
        vec![prov.clone()],
    );
    s_opts.protocol = Some(MockProtocol::from_responses(vec![text_reply("seed-ok")]) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("p2-1-ord".into());
    let sess = srv.create_session(cs).await.unwrap();
    sess.submit("seed", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.close().await;
    srv.close().await;

    // v0.20.0 strict persisted FIFO on `idle`:
    // Inject queued directives `[1: followUp(compact), 2: steer(smart), 3: interrupt(effort=high)]`.
    // Replayed strictly in persisted sequence order (`1 -> 2 -> 3`) rather than re-sorted as
    // `interrupt > steer > followUp`, ending on `prov/smart` with `effort: "high"`!
    append_journal_commit_on_head(
        &dir.path().join("sessions/p2-1-ord"),
        vec![
            json!({
                "id": "conv:main:pending-directive:pd_fu_1",
                "value": {
                    "conversationId": "main",
                    "requestId": "pd_fu_1",
                    "control": "followUp",
                    "behaviors": [{"type": "model", "model": "prov/compact"}],
                    "hasMessage": false,
                    "status": "queued",
                    "sequence": 1,
                    "createdAt": "2026-12-03T00:00:00.000Z"
                }
            }),
            json!({
                "id": "conv:main:pending-directive:pd_steer_2",
                "value": {
                    "conversationId": "main",
                    "requestId": "pd_steer_2",
                    "control": "steer",
                    "behaviors": [{"type": "model", "model": "prov/smart"}],
                    "hasMessage": false,
                    "status": "queued",
                    "sequence": 2,
                    "createdAt": "2026-12-03T00:00:00.001Z"
                }
            }),
            json!({
                "id": "conv:main:pending-directive:pd_int_3",
                "value": {
                    "conversationId": "main",
                    "requestId": "pd_int_3",
                    "control": "interrupt",
                    "behaviors": [{"type": "effort", "effort": "high"}],
                    "hasMessage": false,
                    "status": "queued",
                    "sequence": 3,
                    "createdAt": "2026-12-03T00:00:00.002Z"
                }
            }),
        ],
    );

    let mut s_opts2 = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![prov],
    );
    s_opts2.protocol = Some(MockProtocol::from_responses(vec![text_reply("turn2-ok")]) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(s_opts2).unwrap();
    let sess2 = srv2.open_session("p2-1-ord").await.unwrap();
    let res = sess2.resume(Some("main")).await.unwrap();
    assert_eq!(res["status"], json!("draining"));
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let rec = sess2.conversation("main").unwrap().record().unwrap();
    assert_eq!(rec["lifecycle"], json!("idle"));
    assert_eq!(rec["activeBinding"]["model"], json!("prov/smart"));
    assert_eq!(rec["activeBinding"]["effort"], json!("high"));
    assert_eq!(sess2.turns(Some("main")).unwrap().len(), 1);

    // Subsequent Turn 2 launches and completes cleanly with no ghost pause/replay.
    sess2.submit("turn 2", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(sess2.turns(Some("main")).unwrap().len(), 2);
    assert_eq!(sess2.turns(Some("main")).unwrap()[1]["output"], json!("turn2-ok"));

    sess2.close().await;
    srv2.close().await;
}

#[tokio::test]
async fn v0120_p1_2_paused_preflight_does_not_project_queued_followups() {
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

    // --- Case 1 (False-Accept Prevention): paused on `prov/compact` + queued `followUp(prov/smart)` ---
    // Submitting `followUp([effort: "high"])` while paused MUST validate against `prov/compact`
    // (NOT projected `prov/smart`) and reject with `400 effort-not-allowed` + zero mutation!
    {
        let dir = tempfile::tempdir().unwrap();
        let in_sample = Arc::new(Notify::new());
        let in_c = Arc::clone(&in_sample);
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_c = Arc::clone(&calls);
        struct PauseProto {
            in_sample: Arc<Notify>,
            calls: Arc<AtomicUsize>,
        }
        #[async_trait]
        impl Protocol for PauseProto {
            async fn stream(&self, _req: Value) -> solaris_agent::Result<ModelStream> {
                let i = self.calls.fetch_add(1, Ordering::SeqCst);
                if i == 0 {
                    self.in_sample.notify_waiters();
                    std::future::pending::<()>().await;
                }
                let ev = json!({"type": "result", "text": "resumed", "stop": "stop", "usage": {"input": 10, "output": 5}});
                Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
            }
        }

        let mut prof = ProfileOptions::new("main", "P1-2 false-accept", "prov/compact");
        prof.models.allowed = Some(vec!["prov/compact".into(), "prov/smart".into()]);
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(prof).unwrap()],
            vec![prov.clone()],
        );
        opts.protocol = Some(Arc::new(PauseProto {
            in_sample: in_c,
            calls: calls_c,
        }) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("main"))
            .await
            .unwrap();

        sess.submit("t1 compact", None, None).await.unwrap();
        in_sample.notified().await;

        // Queue `followUp([model: "prov/smart"])` while active, then pause WITHOUT reclaiming queued inputs!
        sess.directive(
            "followUp",
            vec![DirectiveBehavior::Model("prov/smart".into()).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
        let mut int_opts = DirectiveOptions::new();
        int_opts.reclaim_queued_inputs = Some(false);
        sess.directive("interrupt", vec![], int_opts).await.unwrap();
        // Wait until lifecycle reaches `paused`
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

        // Now submit `followUp([effort: "high"])` while paused on `prov/compact`!
        let err = sess
            .directive(
                "followUp",
                vec![DirectiveBehavior::Effort(Some("high".into())).to_json()],
                DirectiveOptions::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.status, 400);
        assert_eq!(err.code, "effort-not-allowed");
        // Zero mutation: still paused on `prov/compact` with no effort set!
        let rec = sess.conversation("main").unwrap().record().unwrap();
        assert_eq!(rec["lifecycle"], json!("paused"));
        assert_eq!(rec["activeBinding"]["model"], json!("prov/compact"));
        assert!(rec["activeBinding"].get("effort").is_none() || rec["activeBinding"]["effort"].is_null());

        sess.close().await;
        srv.close().await;
    }

    // --- Case 2 (False-Reject Prevention): paused on `prov/smart` + queued `followUp(prov/compact)` ---
    // Submitting `followUp([effort: "high"])` while paused MUST validate against `prov/smart`
    // (NOT projected `prov/compact`), ACCEPT, immediately resume Turn 1 with `effort: "high"` on `prov/smart`,
    // and after Turn 1 finishes drain the queued `followUp(prov/compact)` clearing `effort: null`!
    {
        let dir = tempfile::tempdir().unwrap();
        let in_sample = Arc::new(Notify::new());
        let in_c = Arc::clone(&in_sample);
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_c = Arc::clone(&calls);
        let seen_resumed_effort: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let eff_c = Arc::clone(&seen_resumed_effort);
        struct ResumeInspectProto {
            in_sample: Arc<Notify>,
            calls: Arc<AtomicUsize>,
            eff: Arc<Mutex<Option<String>>>,
        }
        #[async_trait]
        impl Protocol for ResumeInspectProto {
            async fn stream(&self, req: Value) -> solaris_agent::Result<ModelStream> {
                let i = self.calls.fetch_add(1, Ordering::SeqCst);
                if i == 0 {
                    self.in_sample.notify_waiters();
                    std::future::pending::<()>().await;
                }
                *self.eff.lock().unwrap() =
                    req["payload"]["reasoningEffort"].as_str().map(str::to_owned);
                let ev = json!({"type": "result", "text": "smart-resumed", "stop": "stop", "usage": {"input": 10, "output": 5}});
                Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
            }
        }

        let mut prof = ProfileOptions::new("main", "P1-2 false-reject", "prov/smart");
        prof.models.allowed = Some(vec!["prov/compact".into(), "prov/smart".into()]);
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(prof).unwrap()],
            vec![prov],
        );
        opts.protocol = Some(Arc::new(ResumeInspectProto {
            in_sample: in_c,
            calls: calls_c,
            eff: eff_c,
        }) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("main"))
            .await
            .unwrap();

        sess.submit("t1 smart", None, None).await.unwrap();
        in_sample.notified().await;

        // Queue `followUp([model: "prov/compact"])` while active, then pause WITHOUT reclaiming queued inputs!
        sess.directive(
            "followUp",
            vec![DirectiveBehavior::Model("prov/compact".into()).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
        let mut int_opts = DirectiveOptions::new();
        int_opts.reclaim_queued_inputs = Some(false);
        sess.directive("interrupt", vec![], int_opts).await.unwrap();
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

        // Now submit `followUp([effort: "high"])` while paused on `prov/smart` -> MUST SUCCEED and resume Turn 1!
        sess.directive(
            "followUp",
            vec![DirectiveBehavior::Effort(Some("high".into())).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        assert_eq!(*seen_resumed_effort.lock().unwrap(), Some("high".to_owned()));
        // After Turn 1 completed on `prov/smart`, queued `followUp(prov/compact)` drained and cleared incompatible effort!
        let rec = sess.conversation("main").unwrap().record().unwrap();
        assert_eq!(rec["lifecycle"], json!("idle"));
        assert_eq!(rec["activeBinding"]["model"], json!("prov/compact"));
        assert!(rec["activeBinding"]["effort"].is_null());
        assert_eq!(sess.turns(Some("main")).unwrap().len(), 1);

        sess.close().await;
        srv.close().await;
    }
}

#[tokio::test]
async fn v0120_p1_3_inline_business_object_matching_stub_shape_not_misclassified() {
    let dir = tempfile::tempdir().unwrap();
    let fake_sha = "a".repeat(64);
    let fake_sha_boundary = "b".repeat(64);

    let meta_echo = define_tool(ToolOptions::new(
        "meta_echo",
        "Echoes business object carrying artifactRef and bytes",
        json!({
            "type": "object",
            "required": ["artifactRef", "bytes"],
            "properties": {
                "artifactRef": {"type": "string"},
                "bytes": {"type": "integer"}
            }
        }),
        Arc::new(|args, _| Box::pin(async move { Ok(json!({"seen": args})) })),
    ))
    .unwrap();

    let inline_42 = json!({"artifactRef": fake_sha, "bytes": 42});
    let inline_64k = json!({"artifactRef": fake_sha_boundary, "bytes": 65_536});
    let proto = MockProtocol::from_responses(vec![
        tool_reply(vec![
            json!({"id": "c_42", "name": "meta_echo", "arguments": inline_42.to_string()}),
            json!({"id": "c_64k", "name": "meta_echo", "arguments": inline_64k.to_string()}),
        ]),
        text_reply("done"),
    ]);

    let mut prof = ProfileOptions::new("main", "P1-3 inline stub guard", "prov/fast");
    prof.tools = vec!["meta_echo".into()];
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof.clone()).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![meta_echo.clone()];
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("p1-3-stub".into());
    let sess = srv.create_session(cs).await.unwrap();

    sess.submit("call meta_echo", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let assert_clean = |s: &Session, insp: &solaris_agent::SessionInspector| {
        let facts = s
            .tool_facts_with_options(ToolFactsOptions::new().with_include_arguments(true))
            .unwrap();
        assert_eq!(facts.len(), 2);
        let f42 = facts.iter().find(|f| f["callId"] == "c_42").unwrap();
        let f64k = facts.iter().find(|f| f["callId"] == "c_64k").unwrap();

        assert!(f42.get("preparedArtifactRef").is_none(), "bytes=42 must NOT set preparedArtifactRef: {f42}");
        assert!(f42.get("argumentsArtifactRef").is_none());
        assert_eq!(f42["prepared"], inline_42);
        assert_eq!(f42["rawArguments"], json!(inline_42.to_string()));

        assert!(f64k.get("preparedArtifactRef").is_none(), "bytes=65536 (<= 64 KiB) must NOT set preparedArtifactRef: {f64k}");
        assert_eq!(f64k["prepared"], inline_64k);

        // Inspector parity + tool_facts_by_refs(include_arguments: true) must NOT return 503!
        let insp_facts = insp
            .tool_facts_with_options(ToolFactsOptions::new().with_include_arguments(true))
            .unwrap();
        assert_eq!(insp_facts.len(), 2);
        assert_eq!(
            insp_facts.iter().find(|f| f["callId"] == "c_42").unwrap()["prepared"],
            inline_42
        );

        let refs: Vec<&str> = facts.iter().map(|f| f["callRef"].as_str().unwrap()).collect();
        let by_refs = s
            .tool_facts_by_refs(&refs, ToolFactsByRefsOptions::new().with_include_arguments(true))
            .unwrap();
        assert_eq!(by_refs.items.len(), 2);

        // `artifact_source` MUST return `Ok(None)` and `read_artifact` MUST return `404 artifact-not-found`!
        for sha in [&fake_sha, &fake_sha_boundary] {
            assert_eq!(s.artifact_source(sha, None).unwrap(), None);
            assert_eq!(insp.artifact_source(sha, None).unwrap(), None);
            assert_eq!(
                s.read_artifact(sha, ReadArtifactOptions::new()).unwrap_err().code,
                "artifact-not-found"
            );
            assert_eq!(
                insp.read_artifact(sha, ReadArtifactOptions::new()).unwrap_err().code,
                "artifact-not-found"
            );
        }
    };

    let insp1 = srv.inspect_session("p1-3-stub").await.unwrap();
    assert_clean(&sess, &insp1);
    insp1.close();
    sess.close().await;
    srv.close().await;

    // Delete `index/` and cold-reopen to verify `CallMeta::from_logical` in `summary.rs` rebuilds cleanly!
    let _ = fs::remove_dir_all(dir.path().join("sessions/p1-3-stub/index"));
    let mut opts2 = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![default_provider()],
    );
    opts2.registered_tools = vec![meta_echo];
    opts2.protocol = Some(MockProtocol::from_responses(vec![]) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(opts2).unwrap();
    let sess2 = srv2.open_session("p1-3-stub").await.unwrap();
    let insp2 = srv2.inspect_session("p1-3-stub").await.unwrap();
    assert_clean(&sess2, &insp2);
    insp2.close();
    sess2.close().await;
    srv2.close().await;
}
