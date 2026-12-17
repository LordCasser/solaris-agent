//! v1.5.0 (`async-execution-engine@1.2.0` / `session-service@1.4.0`) cancelled-turn
//! bounded display-only partial output (`TurnRecord.partialOutput`) integration &
//! adversarial verification suite:
//!
//! 1. Public exports, constants, DTO JSON round-trip (`afterMessageIndex: null` always present),
//!    compile-time `Send + Sync` guards, and multi-threaded `tokio::spawn` `Send` proof.
//! 2. Single-step `reasoning` + `text` cancel (both with and without `WatchStream` subscribers):
//!    warm `Session::turns()`, `ConversationHandle::turns()`, cold `open_session().turns()`,
//!    and lock-free `SessionInspector::turns()` parity; lightweight `WatchEvent(turn_cancelled)`;
//!    zero pollution of `messages()`, next-turn LLM wire payload, or `CompactionView`.
//! 3. Reasoning-only cancel (`text == ""`), independent `64 KiB` text / `32 KiB` reasoning budgets
//!    (long thinking never starves text), strict UTF-8 prefix monotonicity, `\u{0000}` 6x JSON
//!    escape worst-case bounded size (zero `413 record-too-large`), and 64-block cap.
//! 4. Multi-step tool loop: Step 1 committed (`assistant(toolCalls)` + `role: "tool"`) intact,
//!    Step 2 cancelled -> `partialOutput` captures ONLY Step 2 with exact `afterMessageIndex`
//!    matching `messages_page` anchor.
//! 5. Complete exclusion matrix:
//!    - `attempt:1` emits deltas -> transport error -> cancelled in backoff sleep -> no `partialOutput`;
//!    - `attempt:1` emits deltas -> transport error -> cancelled in `attempt:2` pre-delta -> no `partialOutput`;
//!    - `attempt:1` emits deltas -> transport error -> `attempt:2` streams -> cancelled -> ONLY `attempt:2`;
//!    - Real HTTP SSE `tool_calls`-only stream cancelled -> no `partialOutput`;
//!    - Real HTTP SSE Anthropic `thinking_delta` + `signature_delta` + `text_delta` cancelled ->
//!      `partialOutput` strips `signature` completely;
//!    - `interrupt([])` -> `Paused` -> `cancel` -> no `partialOutput`;
//!    - `interrupt([message])` -> no stale `partialOutput`;
//!    - 0-delta cancel -> no `partialOutput`;
//!    - Crash recovery `recover()` -> no `partialOutput`;
//!    - Sideband / probe abort -> no `partialOutput` on any `TurnRecord`.
//! 6. `conversations().terminate(...)` on active streaming child (plus `ephemeral` child cancel)
//!    preserves `partialOutput` on closed child's cancelled `TurnRecord`.
//! 7. `stagedEvents` materialized on cancel advancing `afterMessageIndex`, `fork_session()`
//!    inline lossless inheritance, `rewind()` active vs frozen branch `turns_in_branch()` parity,
//!    and `SESSION_SCHEMA_VERSION == 7` / `implementationHash` v7 invariance.
//! 8. Adversarial review regressions: P2-5a 5 oversized streaming children cascade cancel
//!    (`> 800 KiB` chunked without `413` + no-`idle`-before-`turn:cancelled` ordering), P2-5b
//!    2-level oversized subtree `terminate()` (`> 600 KiB` chunked without `413`), P2-5c active
//!    streaming `session.close()` + reopen + `recover()` persisting zero `partialOutput`, P2-3
//!    `terminate()` racing Commit 1 preserving both `partialOutput` and confirmed `usage`
//!    (`41`, `19`), and P2-B multi-batch non-closing cancel with `8 x 70 KiB` `stagedEvents` +
//!    full `~164 KiB` `partialOutput` preserving monotonic `stagedEvents` trimming,
//!    `idle => stagedEvents == []`, no-`idle`-before-`turn:cancelled`, and mid-cancel crash
//!    recovery parity.

mod common;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{default_provider, text_reply, tool_reply};
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CompactionOptions, ContextOptions, CreateConversationOptions,
    CreateSessionOptions, DelegationOptions, DirectiveOptions, Error, ForkSessionOptions,
    MAX_PARTIAL_OUTPUT_BLOCKS, MAX_PARTIAL_OUTPUT_REASONING_BYTES, MAX_PARTIAL_OUTPUT_TEXT_BYTES,
    MessagesPageOptions, ModelRetryOptions, ModelStream, PartialOutputBlock, ProfileLimits,
    ProfileOptions, Protocol, Result, RetentionPolicy, RuntimeEventSpec, SESSION_SCHEMA_VERSION,
    SidebandOptions, ToolOptions, TurnPartialOutput, UsageQuery, WatchStream, create_agent_server,
    define_profile, define_tool,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

// ============================================================================
// Helpers & scripted streaming protocol
// ============================================================================

fn assert_send_sync<T: Send + Sync>() {}
fn assert_future_send<F: Future + Send>(_: &F) {}

type StreamFn = Arc<dyn Fn(usize, Value) -> Result<ModelStream> + Send + Sync>;

struct ScriptedStreamProtocol {
    calls: AtomicUsize,
    requests: Mutex<Vec<Value>>,
    handler: StreamFn,
}

impl ScriptedStreamProtocol {
    fn new(handler: impl Fn(usize, Value) -> Result<ModelStream> + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            handler: Arc::new(handler),
        })
    }

    #[allow(dead_code)]
    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl Protocol for ScriptedStreamProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        let idx = self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request.clone());
        (self.handler)(idx, request)
    }
}

fn ok_stream(events: Vec<Value>) -> ModelStream {
    let normalized = events.into_iter().map(|mut ev| {
        if ev.get("type").is_none() {
            ev["type"] = json!("result");
        }
        Ok(ev)
    });
    Box::pin(futures_util::stream::iter(normalized))
}

fn simple_reply_stream(text: &str) -> ModelStream {
    ok_stream(vec![
        json!({"type": "delta", "kind": "text", "text": text}),
        text_reply(text),
    ])
}

async fn drain_watch_until_quiet(watch: &mut WatchStream, quiet_ms: u64) -> Vec<Value> {
    let mut out = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_millis(quiet_ms), watch.next()).await {
            Ok(Some(Ok(ev))) => out.push(ev),
            Ok(Some(Err(e))) => panic!("unexpected watch error: {e:?}"),
            Ok(None) | Err(_) => break,
        }
    }
    out
}

fn basic_server_opts(
    data_dir: &std::path::Path,
    protocol: Arc<dyn Protocol>,
    profiles: Vec<solaris_agent::ProfileDefinition>,
    tools: Vec<solaris_agent::ToolDefinition>,
) -> AgentServerOptions {
    let mut opts = AgentServerOptions::new(data_dir, profiles, vec![default_provider()]);
    opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("test-key".to_owned()) })));
    opts.protocol = Some(protocol);
    opts.registered_tools = tools;
    opts
}

fn main_profile() -> solaris_agent::ProfileDefinition {
    define_profile(ProfileOptions::new("main", "You are helpful.", "prov/fast")).unwrap()
}

// ============================================================================
// 1. Public exports, DTO serialization, Send + Sync & tokio::spawn guards
// ============================================================================

#[test]
fn s01_public_exports_constants_dto_json_and_send_sync_guards() {
    assert_send_sync::<PartialOutputBlock>();
    assert_send_sync::<TurnPartialOutput>();

    assert_eq!(MAX_PARTIAL_OUTPUT_TEXT_BYTES, 65_536);
    assert_eq!(MAX_PARTIAL_OUTPUT_REASONING_BYTES, 32_768);
    assert_eq!(MAX_PARTIAL_OUTPUT_BLOCKS, 64);
    assert_eq!(SESSION_SCHEMA_VERSION, 7);

    let out_null = TurnPartialOutput {
        text: String::new(),
        blocks: vec![PartialOutputBlock::Reasoning {
            text: "thinking".into(),
        }],
        request_ref: "req_1".into(),
        attempt: 1,
        after_message_index: None,
        truncated: false,
    };
    let j_null = out_null.to_json();
    assert!(j_null.as_object().unwrap().contains_key("afterMessageIndex"));
    assert_eq!(j_null["afterMessageIndex"], Value::Null);
    assert_eq!(j_null["text"], json!(""));
    assert_eq!(
        j_null["blocks"],
        json!([{"type": "reasoning", "text": "thinking"}])
    );
    assert_eq!(TurnPartialOutput::from_json(&j_null), Some(out_null));

    // Reject blocks carrying leaked wire metadata or empty text.
    assert!(
        PartialOutputBlock::from_json(&json!({
            "type": "reasoning",
            "text": "ok",
            "signature": "sig_leaked",
        }))
        .is_none()
    );
    assert!(PartialOutputBlock::from_json(&json!({"type": "text", "text": ""})).is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s01b_tokio_spawn_send_proof_for_cancel_and_terminate_paths() {
    let dir = tempfile::tempdir().unwrap();
    let started = Arc::new(Notify::new());
    let started_cb = Arc::clone(&started);
    let proto = ScriptedStreamProtocol::new(move |_idx, _req| {
        let notify = Arc::clone(&started_cb);
        let s = async_stream::try_stream! {
            yield json!({"type": "delta", "kind": "text", "text": "spawn-send-partial"});
            notify.notify_waiters();
            std::future::pending::<()>().await;
        };
        Ok(Box::pin(s))
    });

    let srv = create_agent_server(basic_server_opts(dir.path(), proto, vec![main_profile()], vec![]))
        .unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    sess.submit("hello", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), started.notified())
        .await
        .expect("started timeout");

    let sess_spawn = Arc::clone(&sess);
    let handle = tokio::spawn(async move {
        let cancel_fut = sess_spawn.cancel_conversation("main", false, None);
        assert_future_send(&cancel_fut);
        cancel_fut.await.unwrap();
        sess_spawn.turns(None).unwrap()
    });
    let turns = handle.await.unwrap();
    assert_eq!(turns[0]["status"], json!("cancelled"));
    assert_eq!(turns[0]["partialOutput"]["text"], json!("spawn-send-partial"));

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// 2. Single-step reasoning + text cancel: warm/cold/inspector parity,
//    no-subscriber capture, lightweight watch event, zero LLM/compaction leakage
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s02_single_step_reasoning_and_text_cancel_parity_and_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let streamed = Arc::new(Notify::new());
    let streamed_cb = Arc::clone(&streamed);

    let proto = ScriptedStreamProtocol::new(move |idx, req| {
        let notify = Arc::clone(&streamed_cb);
        if idx == 0 {
            let s = async_stream::try_stream! {
                yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "Let me "});
                yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "think carefully."});
                yield json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": "Line 1\n"});
                yield json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": "Line 2 partial"});
                // Wait a moment for delta callback to complete, then notify and hang until cancelled.
                tokio::task::yield_now().await;
                notify.notify_waiters();
                std::future::pending::<()>().await;
            };
            Ok(Box::pin(s))
        } else if req["payload"].get("responseFormat").is_some() {
            // Compaction call: check prompt never contains cancelled draft, and return valid selective plan.
            let wire = req["payload"].to_string();
            assert!(
                !wire.contains("Line 2 partial") && !wire.contains("think carefully"),
                "compaction prompt MUST NOT include cancelled partialOutput: {wire}"
            );
            let plan = json!({
                "spans": [
                    {
                        "action": "compact",
                        "startUnitId": "u_1",
                        "endUnitId": "u_2",
                        "summary": "Compacted summary without cancelled draft",
                        "preservedRefs": null
                    }
                ]
            });
            Ok(simple_reply_stream(&plan.to_string()))
        } else {
            Ok(simple_reply_stream("fresh-turn-answer"))
        }
    });

    let mut p_opts = ProfileOptions::new("main", "You are helpful.", "prov/fast");
    p_opts.context = Some(ContextOptions {
        compaction: Some(CompactionOptions {
            model: Some("prov/compact".into()),
            ..Default::default()
        }),
        ..Default::default()
    });
    let profile = define_profile(p_opts).unwrap();

    let srv = create_agent_server(basic_server_opts(
        dir.path(),
        Arc::clone(&proto) as Arc<dyn Protocol>,
        vec![profile.clone()],
        vec![],
    ))
    .unwrap();

    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let sid = sess.session_id().to_owned();
    let mut watch = sess.watch(Some("main")).unwrap();
    let _snap = watch.next().await.unwrap().unwrap();

    sess.submit("Write an essay", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), streamed.notified())
        .await
        .expect("streamed timeout");
    // Small settle so all yielded deltas are processed by `on_event` before abort.
    tokio::time::sleep(Duration::from_millis(20)).await;

    sess.directive("cancel", vec![], DirectiveOptions::new())
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let watch_evs = drain_watch_until_quiet(&mut watch, 100).await;
    let cancel_ev = watch_evs
        .iter()
        .find(|e| e["type"] == json!("turn_cancelled"))
        .expect("must emit turn_cancelled");
    assert!(
        cancel_ev.get("partialOutput").is_none(),
        "WatchEvent(turn_cancelled) MUST stay lightweight without partialOutput: {cancel_ev}"
    );
    assert_eq!(cancel_ev.as_object().unwrap().len(), 5);

    // Warm reads: Session::turns() & ConversationHandle::turns()
    let warm_turns = sess.turns(None).unwrap();
    let conv_turns = sess.conversation("main").unwrap().turns().unwrap();
    assert_eq!(warm_turns, conv_turns);
    assert_eq!(warm_turns.len(), 1);
    let t0 = &warm_turns[0];
    assert_eq!(t0["status"], json!("cancelled"));
    let po = t0.get("partialOutput").expect("partialOutput must exist");
    assert_eq!(po["text"], json!("Line 1\nLine 2 partial"));
    assert_eq!(
        po["blocks"],
        json!([
            {"type": "reasoning", "text": "Let me think carefully."},
            {"type": "text", "text": "Line 1\nLine 2 partial"},
        ])
    );
    assert_eq!(po["attempt"], json!(1));
    assert_eq!(po["afterMessageIndex"], json!(0));
    assert_eq!(po["truncated"], json!(false));
    assert!(!po["requestRef"].as_str().unwrap().is_empty());
    // Ensure requestRef matches the delta watch event's requestRef.
    let delta_req_ref = watch_evs
        .iter()
        .find(|e| e["type"] == json!("delta"))
        .and_then(|e| e["requestRef"].as_str())
        .expect("delta event");
    assert_eq!(po["requestRef"].as_str(), Some(delta_req_ref));

    // Zero wire metadata fields on blocks.
    for b in po["blocks"].as_array().unwrap() {
        let keys: Vec<&String> = b.as_object().unwrap().keys().collect();
        assert_eq!(keys.len(), 2, "block must only contain type & text: {b}");
    }

    // Messages remain strictly model-visible canonical history (ONLY the user message!).
    let msgs = sess.messages(None).unwrap();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0]["role"], json!("user"));

    // Lock-free SessionInspector::turns() parity while session is still open.
    let insp_live = srv.inspect_session(&sid).await.unwrap();
    let insp_turns = insp_live.turns(None, None).unwrap();
    assert_eq!(insp_turns, warm_turns);
    insp_live.close();

    // Mutating a returned clone does not pollute internal state.
    let mut mutated = warm_turns.clone();
    mutated[0]["partialOutput"]["text"] = json!("MUTATED");
    assert_eq!(
        sess.turns(None).unwrap()[0]["partialOutput"]["text"],
        json!("Line 1\nLine 2 partial")
    );

    // Cold reopen parity.
    let expected_po = po.clone();
    sess.close().await;
    let reopened = srv.open_session(&sid).await.unwrap();
    let cold_turns = reopened.turns(None).unwrap();
    assert_eq!(cold_turns[0]["partialOutput"], expected_po);

    // Submit Turn 2 after cold reopen -> verify next-turn LLM payload excludes cancelled draft!
    reopened.submit("Now answer briefly", None, None).await.unwrap();
    reopened.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let all_reqs = proto.requests();
    let turn2_req = &all_reqs[1];
    let turn2_wire = turn2_req["payload"].to_string();
    assert!(
        !turn2_wire.contains("Line 2 partial") && !turn2_wire.contains("think carefully"),
        "next turn LLM payload MUST NOT include cancelled partialOutput: {turn2_wire}"
    );

    // Trigger compaction -> verify CompactionView & compaction prompt exclude cancelled draft!
    let _ = reopened.compact(Some("main"), None).await.unwrap();
    let ctx = reopened.context(Some("main")).unwrap();
    let ctx_str = ctx.to_string();
    assert!(
        !ctx_str.contains("Line 2 partial") && !ctx_str.contains("think carefully"),
        "CompactionView / context MUST NOT include cancelled partialOutput: {ctx_str}"
    );

    reopened.close().await;
    srv.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s02b_captures_partial_output_with_zero_watch_subscribers() {
    let dir = tempfile::tempdir().unwrap();
    let streamed = Arc::new(Notify::new());
    let streamed_cb = Arc::clone(&streamed);
    let proto = ScriptedStreamProtocol::new(move |_idx, _req| {
        let notify = Arc::clone(&streamed_cb);
        let s = async_stream::try_stream! {
            yield json!({"type": "delta", "kind": "text", "text": "no-watcher-chunk"});
            tokio::task::yield_now().await;
            notify.notify_waiters();
            std::future::pending::<()>().await;
        };
        Ok(Box::pin(s))
    });

    let srv = create_agent_server(basic_server_opts(dir.path(), proto, vec![main_profile()], vec![]))
        .unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    // Deliberately NO `sess.watch(...)` subscriber!
    sess.submit("hello", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), streamed.notified())
        .await
        .expect("streamed timeout");
    tokio::time::sleep(Duration::from_millis(20)).await;

    sess.cancel_conversation("main", false, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let turns = sess.turns(None).unwrap();
    assert_eq!(turns[0]["status"], json!("cancelled"));
    assert_eq!(
        turns[0]["partialOutput"]["text"],
        json!("no-watcher-chunk")
    );
    sess.close().await;
    srv.close().await;
}

// ============================================================================
// 3. Reasoning-only cancel & independent 64 KiB / 32 KiB bounding (no 413)
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s03_reasoning_only_and_independent_budget_truncation_without_413() {
    let dir = tempfile::tempdir().unwrap();
    let streamed_1 = Arc::new(Notify::new());
    let streamed_1_cb = Arc::clone(&streamed_1);
    let streamed_2 = Arc::new(Notify::new());
    let streamed_2_cb = Arc::clone(&streamed_2);

    let proto = ScriptedStreamProtocol::new(move |idx, _req| {
        let n1 = Arc::clone(&streamed_1_cb);
        let n2 = Arc::clone(&streamed_2_cb);
        if idx == 0 {
            // Turn 1: reasoning-only cancel.
            let s = async_stream::try_stream! {
                yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "pure reasoning only"});
                tokio::task::yield_now().await;
                n1.notify_waiters();
                std::future::pending::<()>().await;
            };
            Ok(Box::pin(s))
        } else {
            // Turn 2: > 32 KiB reasoning (including `\u{0000}` & emoji) + intact text + > 64 KiB text check.
            let s = async_stream::try_stream! {
                let big_reasoning = format!("{}{}", "思".repeat(12_000), "\u{0000}".repeat(2_000));
                yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": big_reasoning});
                yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "dropped_reasoning"});
                let visible_text = format!("ANSWER_START:{}ANSWER_END", "正".repeat(2_000));
                yield json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": visible_text});
                tokio::task::yield_now().await;
                n2.notify_waiters();
                std::future::pending::<()>().await;
            };
            Ok(Box::pin(s))
        }
    });

    let srv = create_agent_server(basic_server_opts(dir.path(), proto, vec![main_profile()], vec![]))
        .unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let sid = sess.session_id().to_owned();

    // Turn 1: reasoning-only
    sess.submit("think only", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), streamed_1.notified())
        .await
        .expect("streamed_1 timeout");
    tokio::time::sleep(Duration::from_millis(20)).await;
    sess.cancel_conversation("main", false, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let t0 = &sess.turns(None).unwrap()[0];
    assert_eq!(t0["partialOutput"]["text"], json!(""));
    assert_eq!(
        t0["partialOutput"]["blocks"],
        json!([{"type": "reasoning", "text": "pure reasoning only"}])
    );
    assert_eq!(t0["partialOutput"]["truncated"], json!(false));
    assert_eq!(t0["partialOutput"]["afterMessageIndex"], json!(0));

    // Turn 2: huge reasoning + intact text (zero 413!)
    sess.submit("think huge then answer", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), streamed_2.notified())
        .await
        .expect("streamed_2 timeout");
    tokio::time::sleep(Duration::from_millis(20)).await;
    sess.cancel_conversation("main", false, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let turns = sess.turns(None).unwrap();
    let po2 = &turns[1]["partialOutput"];
    assert_eq!(po2["truncated"], json!(true));
    let blocks2 = po2["blocks"].as_array().unwrap();
    assert_eq!(blocks2.len(), 2);
    assert_eq!(blocks2[0]["type"], json!("reasoning"));
    let r_ser_len = serde_json::to_string(blocks2[0]["text"].as_str().unwrap())
        .unwrap()
        .len()
        - 2;
    assert!(
        r_ser_len <= MAX_PARTIAL_OUTPUT_REASONING_BYTES,
        "reasoning serialized bytes {r_ser_len} must be <= {MAX_PARTIAL_OUTPUT_REASONING_BYTES}"
    );
    assert!(!blocks2[0]["text"].as_str().unwrap().contains("dropped_reasoning"));

    // Text block MUST NOT be starved by truncated reasoning!
    assert_eq!(blocks2[1]["type"], json!("text"));
    let expected_text = format!("ANSWER_START:{}ANSWER_END", "正".repeat(2_000));
    assert_eq!(blocks2[1]["text"], json!(expected_text));
    assert_eq!(po2["text"], json!(expected_text));
    assert_eq!(po2["afterMessageIndex"], json!(1));

    // Cold reopen verifies clean JSONL persistence without 413 or corruption.
    sess.close().await;
    let reopened = srv.open_session(&sid).await.unwrap();
    assert_eq!(reopened.turns(None).unwrap()[1]["partialOutput"], *po2);
    reopened.close().await;
    srv.close().await;
}

// ============================================================================
// 4. Multi-step tool loop: Step 1 committed + Step 2 cancelled
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s04_multi_step_tool_loop_preserves_step1_and_anchors_step2_partial_output() {
    let dir = tempfile::tempdir().unwrap();
    let step2_streamed = Arc::new(Notify::new());
    let step2_cb = Arc::clone(&step2_streamed);

    let proto = ScriptedStreamProtocol::new(move |idx, _req| {
        let n2 = Arc::clone(&step2_cb);
        if idx == 0 {
            Ok(ok_stream(vec![
                json!({"type": "delta", "kind": "text", "text": "Calling echo tool..."}),
                tool_reply(vec![json!({
                    "id": "call_1",
                    "name": "echo",
                    "arguments": "{\"msg\":\"hi\"}",
                })]),
            ]))
        } else {
            let s = async_stream::try_stream! {
                yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "Synthesizing tool output"});
                yield json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": "Step 2 partial summary"});
                tokio::task::yield_now().await;
                n2.notify_waiters();
                std::future::pending::<()>().await;
            };
            Ok(Box::pin(s))
        }
    });

    let echo_tool = define_tool(ToolOptions::new(
        "echo",
        "Echo input",
        json!({"type": "object", "properties": {"msg": {"type": "string"}}}),
        Arc::new(|args, _ctx| Box::pin(async move { Ok(json!({"echoed": args["msg"]})) })),
    ))
    .unwrap();
    let mut p_opts = ProfileOptions::new("main", "You are helpful.", "prov/fast");
    p_opts.tools = vec!["echo".into()];
    let profile = define_profile(p_opts).unwrap();

    let srv = create_agent_server(basic_server_opts(
        dir.path(),
        proto,
        vec![profile],
        vec![echo_tool],
    ))
    .unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();

    sess.submit("Run echo then summarize", None, None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), step2_streamed.notified())
        .await
        .expect("step2_streamed timeout");
    tokio::time::sleep(Duration::from_millis(20)).await;

    sess.cancel_conversation("main", false, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Step 1 messages MUST remain 100% intact: 0=user, 1=assistant(toolCalls), 2=tool receipt.
    let msgs = sess.messages(None).unwrap();
    assert_eq!(msgs.len(), 3);
    assert_eq!(msgs[0]["role"], json!("user"));
    assert_eq!(msgs[1]["role"], json!("assistant"));
    assert_eq!(msgs[2]["role"], json!("tool"));
    assert_eq!(msgs[2]["index"], json!(2));

    let turns = sess.turns(None).unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0]["status"], json!("cancelled"));
    let po = &turns[0]["partialOutput"];
    assert_eq!(po["text"], json!("Step 2 partial summary"));
    assert_eq!(
        po["blocks"],
        json!([
            {"type": "reasoning", "text": "Synthesizing tool output"},
            {"type": "text", "text": "Step 2 partial summary"},
        ])
    );
    assert_eq!(po["attempt"], json!(1));
    assert_eq!(po["afterMessageIndex"], json!(2));
    // Verify Step 2 requestRef differs from Step 1's responseRef!
    assert_ne!(po["requestRef"], msgs[1]["responseRef"]);

    // O(1) messages_page anchor alignment check.
    let page = sess
        .messages_page(MessagesPageOptions::latest(2))
        .unwrap();
    let anchor_idx = po["afterMessageIndex"].as_u64().unwrap();
    assert!(
        page.items.iter().any(|m| m["index"].as_u64() == Some(anchor_idx)),
        "afterMessageIndex {anchor_idx} must align directly with paged StoredMessage.index"
    );

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// 5. Complete exclusion matrix
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s05a_retry_discard_backoff_cancel_and_attempt2_only() {
    // Sub-case 1: attempt:1 emits delta -> fails -> cancel during backoff sleep -> NO partialOutput.
    {
        let dir = tempfile::tempdir().unwrap();
        let proto = ScriptedStreamProtocol::new(move |_idx, _req| {
            let s = async_stream::try_stream! {
                yield json!({"type": "delta", "kind": "text", "text": "stale-attempt-1"});
                Err(Error::model("transport", true))?;
            };
            Ok(Box::pin(s))
        });

        let mut p_opts = ProfileOptions::new("main", "You are helpful.", "prov/fast");
        p_opts.limits = ProfileLimits {
            model_retry: Some(ModelRetryOptions {
                max_attempts: Some(3),
                initial_delay_ms: Some(2_000),
                max_delay_ms: Some(2_000),
                retry_on_mid_stream: Some(true),
            }),
            ..Default::default()
        };
        let srv = create_agent_server(basic_server_opts(
            dir.path(),
            proto,
            vec![define_profile(p_opts).unwrap()],
            vec![],
        ))
        .unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        let mut watch = sess.watch(Some("main")).unwrap();
        let _ = watch.next().await;

        sess.submit("retry backoff", None, None).await.unwrap();
        // Wait for attempt_retry watch event so we know we are inside backoff sleep!
        loop {
            let ev = tokio::time::timeout(Duration::from_secs(5), watch.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            if ev["type"] == json!("attempt_retry") {
                assert_eq!(ev["hadDelta"], json!(true));
                break;
            }
        }

        sess.cancel_conversation("main", false, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let t0 = &sess.turns(None).unwrap()[0];
        assert_eq!(t0["status"], json!("cancelled"));
        assert!(
            t0.get("partialOutput").is_none(),
            "backoff cancel MUST omit stale attempt:1 draft: {t0}"
        );
        sess.close().await;
        srv.close().await;
    }

    // Sub-case 2: attempt:1 emits delta -> fails -> attempt:2 starts and stalls with 0 deltas -> cancel -> NO partialOutput.
    {
        let dir = tempfile::tempdir().unwrap();
        let att2_entered = Arc::new(Notify::new());
        let att2_cb = Arc::clone(&att2_entered);
        let proto = ScriptedStreamProtocol::new(move |idx, _req| {
            let n2 = Arc::clone(&att2_cb);
            if idx == 0 {
                let s = async_stream::try_stream! {
                    yield json!({"type": "delta", "kind": "text", "text": "stale-attempt-1"});
                    Err(Error::model("transport", true))?;
                };
                Ok(Box::pin(s))
            } else {
                let s = async_stream::try_stream! {
                    n2.notify_waiters();
                    std::future::pending::<()>().await;
                    #[allow(unreachable_code)]
                    {
                        yield json!({});
                    }
                };
                Ok(Box::pin(s))
            }
        });

        let mut p_opts = ProfileOptions::new("main", "You are helpful.", "prov/fast");
        p_opts.limits = ProfileLimits {
            model_retry: Some(ModelRetryOptions {
                max_attempts: Some(3),
                initial_delay_ms: Some(10),
                max_delay_ms: Some(10),
                retry_on_mid_stream: Some(true),
            }),
            ..Default::default()
        };
        let srv = create_agent_server(basic_server_opts(
            dir.path(),
            proto,
            vec![define_profile(p_opts).unwrap()],
            vec![],
        ))
        .unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("retry att2 zero delta", None, None)
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(10), att2_entered.notified())
            .await
            .expect("att2_entered timeout");
        tokio::time::sleep(Duration::from_millis(15)).await;

        sess.cancel_conversation("main", false, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let t0 = &sess.turns(None).unwrap()[0];
        assert_eq!(t0["status"], json!("cancelled"));
        assert!(
            t0.get("partialOutput").is_none(),
            "attempt:2 pre-delta cancel MUST omit stale attempt:1 draft: {t0}"
        );
        sess.close().await;
        srv.close().await;
    }

    // Sub-case 3: attempt:1 emits delta -> fails -> attempt:2 emits fresh delta -> cancel -> ONLY attempt:2!
    {
        let dir = tempfile::tempdir().unwrap();
        let att2_streamed = Arc::new(Notify::new());
        let att2_cb = Arc::clone(&att2_streamed);
        let proto = ScriptedStreamProtocol::new(move |idx, _req| {
            let n2 = Arc::clone(&att2_cb);
            if idx == 0 {
                let s = async_stream::try_stream! {
                    yield json!({"type": "delta", "kind": "text", "text": "stale-attempt-1"});
                    Err(Error::model("transport", true))?;
                };
                Ok(Box::pin(s))
            } else {
                let s = async_stream::try_stream! {
                    yield json!({"type": "delta", "kind": "text", "text": "fresh-attempt-2"});
                    tokio::task::yield_now().await;
                    n2.notify_waiters();
                    std::future::pending::<()>().await;
                };
                Ok(Box::pin(s))
            }
        });

        let mut p_opts = ProfileOptions::new("main", "You are helpful.", "prov/fast");
        p_opts.limits = ProfileLimits {
            model_retry: Some(ModelRetryOptions {
                max_attempts: Some(3),
                initial_delay_ms: Some(10),
                max_delay_ms: Some(10),
                retry_on_mid_stream: Some(true),
            }),
            ..Default::default()
        };
        let srv = create_agent_server(basic_server_opts(
            dir.path(),
            proto,
            vec![define_profile(p_opts).unwrap()],
            vec![],
        ))
        .unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("retry att2 stream", None, None).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), att2_streamed.notified())
            .await
            .expect("att2_streamed timeout");
        tokio::time::sleep(Duration::from_millis(20)).await;

        sess.cancel_conversation("main", false, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let t0 = &sess.turns(None).unwrap()[0];
        assert_eq!(t0["status"], json!("cancelled"));
        assert_eq!(t0["partialOutput"]["attempt"], json!(2));
        assert_eq!(t0["partialOutput"]["text"], json!("fresh-attempt-2"));
        assert_eq!(
            t0["partialOutput"]["blocks"],
            json!([{"type": "text", "text": "fresh-attempt-2"}])
        );
        sess.close().await;
        srv.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s05b_interrupt_pause_redirect_zero_delta_sideband_and_crash_recover_exclusions() {
    // 1) interrupt([]) -> Paused -> cancel -> NO partialOutput
    // 2) interrupt([message]) -> redirect -> 0-delta cancel -> NO stale partialOutput
    // 3) 0-delta cancel -> NO partialOutput
    // 4) sideband abort -> NO partialOutput on any turn
    let dir = tempfile::tempdir().unwrap();
    let streamed_pause = Arc::new(Notify::new());
    let streamed_pause_cb = Arc::clone(&streamed_pause);
    let streamed_redir = Arc::new(Notify::new());
    let streamed_redir_cb = Arc::clone(&streamed_redir);
    let redir_step2_entered = Arc::new(Notify::new());
    let redir_step2_cb = Arc::clone(&redir_step2_entered);
    let zero_delta_entered = Arc::new(Notify::new());
    let zero_delta_cb = Arc::clone(&zero_delta_entered);

    let proto = ScriptedStreamProtocol::new(move |idx, req| {
        let last_user_text = req["payload"]["messages"]
            .as_array()
            .and_then(|arr| arr.last())
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_user_text.contains("quick probe") {
            let s = async_stream::try_stream! {
                yield json!({"type": "delta", "kind": "text", "text": "probe-ephemeral-text"});
                std::future::pending::<()>().await;
            };
            return Ok(Box::pin(s));
        }
        let n_pause = Arc::clone(&streamed_pause_cb);
        let n_redir = Arc::clone(&streamed_redir_cb);
        let n_redir2 = Arc::clone(&redir_step2_cb);
        let n_zero = Arc::clone(&zero_delta_cb);
        match idx {
            0 => {
                // Turn 1: stream then interrupt([]) -> Paused -> cancel
                let s = async_stream::try_stream! {
                    yield json!({"type": "delta", "kind": "text", "text": "before-pause-interrupt"});
                    tokio::task::yield_now().await;
                    n_pause.notify_waiters();
                    std::future::pending::<()>().await;
                };
                Ok(Box::pin(s))
            }
            1 => {
                // Turn 2 Step 1: stream then interrupt([message])
                let s = async_stream::try_stream! {
                    yield json!({"type": "delta", "kind": "text", "text": "before-redirect-interrupt"});
                    tokio::task::yield_now().await;
                    n_redir.notify_waiters();
                    std::future::pending::<()>().await;
                };
                Ok(Box::pin(s))
            }
            2 => {
                // Turn 2 Step 2 (after redirect): stall with 0 deltas, then cancel!
                let s = async_stream::try_stream! {
                    n_redir2.notify_waiters();
                    std::future::pending::<()>().await;
                    #[allow(unreachable_code)]
                    {
                        yield json!({});
                    }
                };
                Ok(Box::pin(s))
            }
            _ => {
                // Turn 3: 0-delta cancel
                let s = async_stream::try_stream! {
                    n_zero.notify_waiters();
                    std::future::pending::<()>().await;
                    #[allow(unreachable_code)]
                    {
                        yield json!({});
                    }
                };
                Ok(Box::pin(s))
            }
        }
    });

    let srv = create_agent_server(basic_server_opts(dir.path(), proto, vec![main_profile()], vec![]))
        .unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();

    // Case 1: interrupt([]) -> Paused -> cancel
    sess.submit("pause me", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), streamed_pause.notified())
        .await
        .expect("streamed_pause timeout");
    tokio::time::sleep(Duration::from_millis(20)).await;
    sess.directive("interrupt", vec![], DirectiveOptions::new())
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["lifecycle"],
        json!("paused")
    );
    sess.cancel_conversation("main", false, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let turns1 = sess.turns(None).unwrap();
    assert_eq!(turns1[0]["status"], json!("cancelled"));
    assert!(
        turns1[0].get("partialOutput").is_none(),
        "interrupt([]) -> Paused -> cancel MUST NOT retain partialOutput: {}",
        turns1[0]
    );

    // Case 2: interrupt([message]) -> Step 2 (0 deltas) -> cancel -> NO stale Step 1 draft!
    sess.submit("redirect me", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), streamed_redir.notified())
        .await
        .expect("streamed_redir timeout");
    tokio::time::sleep(Duration::from_millis(20)).await;
    sess.directive(
        "interrupt",
        vec![json!({"type": "message", "content": "actually do something else"})],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), redir_step2_entered.notified())
        .await
        .expect("redir_step2_entered timeout");
    tokio::time::sleep(Duration::from_millis(15)).await;
    sess.cancel_conversation("main", false, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let turns2 = sess.turns(None).unwrap();
    assert_eq!(turns2[1]["status"], json!("cancelled"));
    assert!(
        turns2[1].get("partialOutput").is_none(),
        "interrupt([message]) followed by 0-delta cancel MUST NOT leak pre-interrupt draft: {}",
        turns2[1]
    );

    // Case 3: 0-delta cancel
    sess.submit("stall zero delta", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), zero_delta_entered.notified())
        .await
        .expect("zero_delta_entered timeout");
    tokio::time::sleep(Duration::from_millis(15)).await;
    sess.cancel_conversation("main", false, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let turns3 = sess.turns(None).unwrap();
    assert_eq!(turns3[2]["status"], json!("cancelled"));
    assert!(turns3[2].get("partialOutput").is_none());

    // Case 4: aborted sideband/probe does NOT attach partialOutput to any TurnRecord.
    let mut sb_opts = SidebandOptions::new("quick probe");
    sb_opts.purpose = "probe".into();
    let sb_sess = Arc::clone(&sess);
    let sb_task = tokio::spawn(async move { sb_sess.conversation("main").unwrap().sideband(sb_opts).await });
    tokio::time::sleep(Duration::from_millis(30)).await;
    sb_task.abort();
    let _ = sb_task.await;
    for t in sess.turns(None).unwrap() {
        assert!(t.get("partialOutput").is_none());
    }

    sess.close().await;
    srv.close().await;

    // Case 5: Crash recovery `recover()` on a journal with an orphaned running turn -> NO partialOutput!
    let crash_dir = tempfile::tempdir().unwrap();
    let proto_crash = ScriptedStreamProtocol::new(|_idx, _req| Ok(simple_reply_stream("unused")));
    let srv_c = create_agent_server(basic_server_opts(
        crash_dir.path(),
        Arc::clone(&proto_crash) as Arc<dyn Protocol>,
        vec![main_profile()],
        vec![],
    ))
    .unwrap();
    let sess_c = srv_c
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let csid = sess_c.session_id().to_owned();
    sess_c.close().await;
    srv_c.close().await;

    // Simulate process crash mid-turn by appending an active conversation + running turn row directly.
    let jpath = crash_dir
        .path()
        .join("sessions")
        .join(&csid)
        .join("journal.jsonl");
    let raw = std::fs::read_to_string(&jpath).unwrap();
    let last_row: Value = serde_json::from_str(raw.lines().last().unwrap()).unwrap();
    let last_seq = last_row["seq"].as_u64().unwrap();
    let mut conv_val = Value::Null;
    let mut branch_id = String::new();
    let mut head_id = String::new();
    let mut node_depths: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    let mut branch_base_head = String::new();
    for line in raw.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        for ch in row["changes"].as_array().unwrap() {
            let id = ch["id"].as_str().unwrap_or("");
            if id == "conversation:main" {
                conv_val = ch["value"].clone();
            } else if id == "current" {
                branch_id = ch["value"]["branchId"].as_str().unwrap().to_owned();
                head_id = ch["value"]["head"].as_str().unwrap().to_owned();
            } else if let Some(nid) = id.strip_prefix("node:") {
                node_depths.insert(nid.to_owned(), ch["value"]["depth"].as_u64().unwrap_or(1));
            } else if id.starts_with("branch:") {
                branch_base_head = ch["value"]["baseHead"].as_str().unwrap().to_owned();
            }
        }
    }
    let head_depth = node_depths.get(&head_id).copied().unwrap_or(1);
    conv_val["lifecycle"] = json!("active");
    conv_val["activeTurnId"] = json!("turn_crashed");
    let next_seq = last_seq + 1;
    let new_node_id = "node_crashed_1";
    let crash_row = json!({
        "version": 1,
        "seq": next_seq,
        "changes": [
            {
                "id": "conv:main:turn:turn_crashed",
                "value": {
                    "turnId": "turn_crashed",
                    "conversationId": "main",
                    "requestId": "req_crashed",
                    "status": "running",
                    "createdAt": "2026-01-01T00:00:01Z"
                }
            },
            {"id": "conversation:main", "value": conv_val},
            {
                "id": format!("node:{new_node_id}"),
                "value": {
                    "nodeId": new_node_id,
                    "parent": head_id,
                    "seq": next_seq,
                    "depth": head_depth + 1
                }
            },
            {
                "id": format!("branch:{branch_id}"),
                "value": {
                    "branchId": branch_id,
                    "head": new_node_id,
                    "baseHead": branch_base_head,
                    "createdSeq": 1
                }
            },
            {
                "id": "current",
                "value": {
                    "branchId": branch_id,
                    "head": new_node_id
                }
            }
        ]
    });
    let mut updated_raw = raw;
    updated_raw.push_str(&crash_row.to_string());
    updated_raw.push('\n');
    std::fs::write(&jpath, updated_raw).unwrap();
    // Remove derived index so cold open replays cleanly from journal.
    let _ = std::fs::remove_dir_all(crash_dir.path().join("sessions").join(&csid).join("index"));

    let srv_c2 = create_agent_server(basic_server_opts(
        crash_dir.path(),
        proto_crash,
        vec![main_profile()],
        vec![],
    ))
    .unwrap();
    let rec_sess = srv_c2.open_session(&csid).await.unwrap();
    rec_sess.recover().await.unwrap();
    let rec_turns = rec_sess.turns(None).unwrap();
    assert_eq!(rec_turns.len(), 1);
    assert!(
        rec_turns[0].get("partialOutput").is_none(),
        "crash recover() MUST NOT synthesize partialOutput: {}",
        rec_turns[0]
    );
    rec_sess.close().await;
    srv_c2.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn s05c_real_http_sse_tool_call_only_omits_partial_and_anthropic_strips_signature() {
    // Spawn a real local TCP HTTP SSE server that holds connections open after emitting chunks.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let chunk_sent_tool = Arc::new(Notify::new());
    let chunk_sent_tool_bg = Arc::clone(&chunk_sent_tool);
    let chunk_sent_anth = Arc::new(Notify::new());
    let chunk_sent_anth_bg = Arc::clone(&chunk_sent_anth);

    let server_task = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let n_tool = Arc::clone(&chunk_sent_tool_bg);
            let n_anth = Arc::clone(&chunk_sent_anth_bg);
            tokio::spawn(async move {
                let mut buf = [0u8; 4096];
                let n = socket.read(&mut buf).await.unwrap_or(0);
                let req_str = String::from_utf8_lossy(&buf[..n]).into_owned();
                let headers = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
                let _ = socket.write_all(headers.as_bytes()).await;

                if req_str.contains("/chat/completions") {
                    // Chat Completions tool_calls argument-only SSE chunks (zero text/reasoning!).
                    let sse = concat!(
                        "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"tc_1\",\"type\":\"function\",\"function\":{\"name\":\"echo\",\"arguments\":\"{\\\"k\\\":\"}}]},\"finish_reason\":null}]}\n\n",
                        "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"val\\\"\"}}]},\"finish_reason\":null}]}\n\n"
                    );
                    let chunk = format!("{:x}\r\n{}\r\n", sse.len(), sse);
                    let _ = socket.write_all(chunk.as_bytes()).await;
                    let _ = socket.flush().await;
                    n_tool.notify_waiters();
                    tokio::time::sleep(Duration::from_secs(30)).await;
                } else {
                    // Anthropic Messages SSE: thinking_delta + signature_delta + text_delta, then stall!
                    let sse = concat!(
                        "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"type\":\"message\",\"role\":\"assistant\",\"content\":[],\"model\":\"claude-x\",\"usage\":{\"input_tokens\":10,\"output_tokens\":0}}}\n\n",
                        "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\",\"thinking\":\"\"}}\n\n",
                        "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"secret thought\"}}\n\n",
                        "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"signature_delta\",\"signature\":\"sig_MUST_BE_STRIPPED\"}}\n\n",
                        "event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n",
                        "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n",
                        "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"visible answer\"}}\n\n"
                    );
                    let chunk = format!("{:x}\r\n{}\r\n", sse.len(), sse);
                    let _ = socket.write_all(chunk.as_bytes()).await;
                    let _ = socket.flush().await;
                    n_anth.notify_waiters();
                    tokio::time::sleep(Duration::from_secs(30)).await;
                }
            });
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let base_url = format!("http://{addr}/v1");
    let providers = vec![
        json!({
            "id": "chatprov",
            "type": "chat-completions",
            "baseUrl": base_url,
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "m1", "contextTokens": 32768, "maxOutputTokens": 4096}],
        }),
        json!({
            "id": "anthprov",
            "type": "anthropic-messages",
            "baseUrl": base_url,
            "auth": {"scheme": "x-api-key", "credentialRef": "key"},
            "models": [{"id": "m1", "contextTokens": 32768, "maxOutputTokens": 4096, "reasoningEfforts": ["low", "medium", "high"]}],
        }),
    ];

    let echo_tool = define_tool(ToolOptions::new(
        "echo",
        "Echo",
        json!({"type": "object", "properties": {"k": {"type": "string"}}}),
        Arc::new(|args, _| Box::pin(async move { Ok(args) })),
    ))
    .unwrap();
    let mut p_chat = ProfileOptions::new("chat", "You are helpful.", "chatprov/m1");
    p_chat.tools = vec!["echo".into()];
    let p_anth = ProfileOptions::new("anth", "You are helpful.", "anthprov/m1");

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_chat).unwrap(), define_profile(p_anth).unwrap()],
        providers,
    );
    opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("test-key".to_owned()) })));
    opts.registered_tools = vec![echo_tool];
    let srv = create_agent_server(opts).unwrap();

    // 1) Chat Completions tool_call-only SSE cancelled -> NO partialOutput!
    let sess_chat = srv.create_session(CreateSessionOptions::new("chat")).await.unwrap();
    sess_chat.submit("call echo", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), chunk_sent_tool.notified())
        .await
        .expect("chunk_sent_tool timeout");
    tokio::time::sleep(Duration::from_millis(50)).await;
    sess_chat.cancel_conversation("main", false, None).await.unwrap();
    sess_chat.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let chat_turns = sess_chat.turns(None).unwrap();
    assert_eq!(chat_turns[0]["status"], json!("cancelled"));
    assert!(
        chat_turns[0].get("partialOutput").is_none(),
        "tool_call-only SSE stream MUST omit partialOutput: {}",
        chat_turns[0]
    );
    sess_chat.close().await;

    // 2) Anthropic thinking+signature+text SSE cancelled -> partialOutput strips `signature`!
    let sess_anth = srv.create_session(CreateSessionOptions::new("anth")).await.unwrap();
    sess_anth.submit("think and answer", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), chunk_sent_anth.notified())
        .await
        .expect("chunk_sent_anth timeout");
    tokio::time::sleep(Duration::from_millis(50)).await;
    sess_anth.cancel_conversation("main", false, None).await.unwrap();
    sess_anth.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let anth_turns = sess_anth.turns(None).unwrap();
    assert_eq!(anth_turns[0]["status"], json!("cancelled"));
    let po = &anth_turns[0]["partialOutput"];
    assert_eq!(po["text"], json!("visible answer"));
    assert_eq!(
        po["blocks"],
        json!([
            {"type": "reasoning", "text": "secret thought"},
            {"type": "text", "text": "visible answer"},
        ])
    );
    assert!(
        !po.to_string().contains("sig_MUST_BE_STRIPPED") && !po.to_string().contains("signature"),
        "wire signature MUST be stripped from partialOutput: {po}"
    );
    sess_anth.close().await;

    srv.close().await;
    server_task.abort();
}

// ============================================================================
// 6. conversations().terminate(...) on active streaming child & ephemeral cancel
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s06_terminate_streaming_child_and_ephemeral_cancel_preserve_partial_output() {
    let dir = tempfile::tempdir().unwrap();
    let child_streamed = Arc::new(Notify::new());
    let child_cb = Arc::clone(&child_streamed);
    let eph_streamed = Arc::new(Notify::new());
    let eph_cb = Arc::clone(&eph_streamed);

    let proto = ScriptedStreamProtocol::new(move |idx, _req| {
        let nc = Arc::clone(&child_cb);
        let ne = Arc::clone(&eph_cb);
        if idx == 0 {
            let s = async_stream::try_stream! {
                yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "child thinking"});
                yield json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": "child streaming text"});
                tokio::task::yield_now().await;
                nc.notify_waiters();
                std::future::pending::<()>().await;
            };
            Ok(Box::pin(s))
        } else {
            let s = async_stream::try_stream! {
                yield json!({"type": "delta", "kind": "text", "blockIndex": 0, "text": "ephemeral partial"});
                tokio::task::yield_now().await;
                ne.notify_waiters();
                std::future::pending::<()>().await;
            };
            Ok(Box::pin(s))
        }
    });

    let mut parent_p = ProfileOptions::new("main", "You are helpful.", "prov/fast");
    parent_p.delegation = Some(DelegationOptions {
        max_depth: 2,
        max_open_children: 4,
        allowed_profiles: vec!["worker".into(), "eph".into()],
        ..Default::default()
    });
    let worker_p = ProfileOptions::new("worker", "You are helpful.", "prov/fast");
    let mut eph_p = ProfileOptions::new("eph", "You are helpful.", "prov/fast");
    eph_p.retention = RetentionPolicy::Ephemeral;

    let srv = create_agent_server(basic_server_opts(
        dir.path(),
        proto,
        vec![
            define_profile(parent_p).unwrap(),
            define_profile(worker_p).unwrap(),
            define_profile(eph_p).unwrap(),
        ],
        vec![],
    ))
    .unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let sid = sess.session_id().to_owned();

    // 1) Persistent child terminated via `conversations().terminate("child_1")` while streaming.
    let mut child_opts = CreateConversationOptions::new("worker");
    child_opts.parent_id = Some("main".into());
    child_opts.conversation_id = Some("child_1".into());
    let child = sess.conversations().create(child_opts).await.unwrap();
    child.submit("work on task", None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), child_streamed.notified())
        .await
        .expect("child_streamed timeout");
    tokio::time::sleep(Duration::from_millis(20)).await;

    let term_rec = sess.conversations().terminate("child_1").await.unwrap();
    assert_eq!(term_rec["lifecycle"], json!("closed"));

    let child_turns_warm = sess.turns(Some("child_1")).unwrap();
    assert_eq!(child_turns_warm.len(), 1);
    assert_eq!(child_turns_warm[0]["status"], json!("cancelled"));
    assert_eq!(
        child_turns_warm[0]["partialOutput"]["text"],
        json!("child streaming text")
    );
    assert_eq!(
        child_turns_warm[0]["partialOutput"]["blocks"],
        json!([
            {"type": "reasoning", "text": "child thinking"},
            {"type": "text", "text": "child streaming text"},
        ])
    );
    assert_eq!(
        child_turns_warm[0]["partialOutput"]["afterMessageIndex"],
        json!(0)
    );

    // 2) Ephemeral child cancelled via `cancel` (auto-closes ephemeral conversation) preserves partialOutput!
    let mut eph_opts = CreateConversationOptions::new("eph");
    eph_opts.parent_id = Some("main".into());
    eph_opts.conversation_id = Some("child_eph".into());
    let eph = sess.conversations().create(eph_opts).await.unwrap();
    eph.submit("ephemeral work", None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), eph_streamed.notified())
        .await
        .expect("eph_streamed timeout");
    tokio::time::sleep(Duration::from_millis(20)).await;
    eph.cancel(false, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert_eq!(eph.record().unwrap()["lifecycle"], json!("closed"));
    let eph_turns = sess.turns(Some("child_eph")).unwrap();
    assert_eq!(eph_turns[0]["status"], json!("cancelled"));
    assert_eq!(
        eph_turns[0]["partialOutput"]["text"],
        json!("ephemeral partial")
    );

    // Cold reopen + lock-free inspector parity for closed child turns!
    let insp = srv.inspect_session(&sid).await.unwrap();
    assert_eq!(insp.turns(Some("child_1"), None).unwrap(), child_turns_warm);
    assert_eq!(insp.turns(Some("child_eph"), None).unwrap(), eph_turns);
    insp.close();

    sess.close().await;
    let reopened = srv.open_session(&sid).await.unwrap();
    assert_eq!(reopened.turns(Some("child_1")).unwrap(), child_turns_warm);
    assert_eq!(reopened.turns(Some("child_eph")).unwrap(), eph_turns);
    reopened.close().await;
    srv.close().await;
}

// ============================================================================
// 7. stagedEvents advancing afterMessageIndex, fork_session(), rewind()
//    active vs frozen branch parity, and implementationHash v7 invariance
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s07_staged_events_fork_rewind_and_implementation_hash_v7_invariance() {
    let dir = tempfile::tempdir().unwrap();
    let t2_streamed = Arc::new(Notify::new());
    let t2_cb = Arc::clone(&t2_streamed);

    let proto = ScriptedStreamProtocol::new(move |idx, req| {
        let last_user_text = req["payload"]["messages"]
            .as_array()
            .and_then(|arr| arr.last())
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_user_text.contains("consult") {
            return Ok(simple_reply_stream("sideband-consulted"));
        }
        let n2 = Arc::clone(&t2_cb);
        if idx == 0 {
            Ok(simple_reply_stream("Turn 1 complete"))
        } else if idx == 1 {
            let s = async_stream::try_stream! {
                yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "T2 reasoning"});
                yield json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": "T2 cancelled draft"});
                tokio::task::yield_now().await;
                n2.notify_waiters();
                std::future::pending::<()>().await;
            };
            Ok(Box::pin(s))
        } else {
            Ok(simple_reply_stream("unexpected-fallback"))
        }
    });

    let srv = create_agent_server(basic_server_opts(dir.path(), proto, vec![main_profile()], vec![]))
        .unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let sid = sess.session_id().to_owned();
    let initial_impl_hash = sess.implementation_info().unwrap()["availableHash"]
        .as_str()
        .unwrap()
        .to_owned();

    // Turn 1: completes normally -> safe point P1.
    sess.submit("Turn 1 prompt", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let points_after_t1 = sess.safe_points(None).unwrap();
    let p1 = points_after_t1
        .last()
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(sess.messages(None).unwrap().len(), 2); // 0=user, 1=assistant

    // Turn 2: starts streaming (msg 2=user), then a sideband commits a durable `stagedEvent`
    // while active, then Turn 2 is cancelled -> `stagedEvent` materializes as msg 3!
    sess.submit("Turn 2 prompt", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), t2_streamed.notified())
        .await
        .expect("t2_streamed timeout");
    tokio::time::sleep(Duration::from_millis(20)).await;

    let mut sb_opts = SidebandOptions::new("consult");
    sb_opts.on_complete = Some(Arc::new(|_res, commit| {
        Box::pin(async move {
            commit.record_event(RuntimeEventSpec::new(
                "conversation_consulted",
                "Consulted during Turn 2",
            ))?;
            Ok(())
        })
    }));
    tokio::time::timeout(
        Duration::from_secs(10),
        sess.conversation("main").unwrap().sideband(sb_opts),
    )
    .await
    .expect("sideband timeout")
    .unwrap();
    // Confirm the event is staged (not yet materialized while active).
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["stagedEvents"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    sess.cancel_conversation("main", false, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // After cancel: msgs are 0=user(T1), 1=assistant(T1), 2=user(T2), 3=event(materialized stagedEvent)!
    let msgs_after_cancel = sess.messages(None).unwrap();
    assert_eq!(msgs_after_cancel.len(), 4);
    assert_eq!(msgs_after_cancel[3]["role"], json!("event"));
    assert_eq!(msgs_after_cancel[3]["event"], json!("conversation_consulted"));
    assert_eq!(msgs_after_cancel[3]["index"], json!(3));

    let turns_before_rewind = sess.turns(None).unwrap();
    assert_eq!(turns_before_rewind.len(), 2);
    let t2_po = turns_before_rewind[1]
        .get("partialOutput")
        .expect("Turn 2 must carry partialOutput")
        .clone();
    assert_eq!(t2_po["text"], json!("T2 cancelled draft"));
    assert_eq!(
        t2_po["blocks"],
        json!([
            {"type": "reasoning", "text": "T2 reasoning"},
            {"type": "text", "text": "T2 cancelled draft"},
        ])
    );
    assert_eq!(
        t2_po["afterMessageIndex"],
        json!(3),
        "afterMessageIndex MUST advance past materialized stagedEvents!"
    );

    // implementationHash v7 invariance check.
    let impl_after = sess.implementation_info().unwrap();
    assert_eq!(impl_after["compatible"], json!(true));
    assert_eq!(impl_after["availableHash"], json!(initial_impl_hash));
    assert_eq!(impl_after["boundHash"], json!(initial_impl_hash));

    // Fork session at head -> forked session MUST inherit Turn 2's partialOutput inline!
    let forked = srv
        .fork_session(&sid, ForkSessionOptions::default())
        .await
        .unwrap();
    let forked_sid = forked.session_id().to_owned();
    assert_eq!(forked.turns(None).unwrap()[1]["partialOutput"], t2_po);
    let forked_insp = srv.inspect_session(&forked_sid).await.unwrap();
    assert_eq!(forked_insp.turns(None, None).unwrap()[1]["partialOutput"], t2_po);
    forked_insp.close();
    forked.close().await;

    // Record active branch ID before rewinding to P1.
    let old_branch_id = sess.view().unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    sess.rewind(&p1, None, None).await.unwrap();

    // Active branch after rewind: ONLY Turn 1 (NO Turn 2 / NO partialOutput!).
    let active_turns = sess.turns(None).unwrap();
    assert_eq!(active_turns.len(), 1);
    assert_eq!(active_turns[0]["status"], json!("completed"));
    assert!(active_turns[0].get("partialOutput").is_none());

    // Frozen old branch via `turns_in_branch` & `SessionInspector::turns`: STILL has Turn 2 + partialOutput!
    let old_turns_sess = sess.turns_in_branch(None, Some(&old_branch_id)).unwrap();
    assert_eq!(old_turns_sess.len(), 2);
    assert_eq!(old_turns_sess[1]["partialOutput"], t2_po);

    let insp = srv.inspect_session(&sid).await.unwrap();
    assert_eq!(insp.turns(None, None).unwrap().len(), 1);
    let old_turns_insp = insp.turns(None, Some(&old_branch_id)).unwrap();
    assert_eq!(old_turns_insp, old_turns_sess);
    insp.close();

    // Cold reopen confirms v7 implementationHash compatibility and branch parity.
    sess.close().await;
    let cold = srv.open_session(&sid).await.unwrap();
    assert_eq!(cold.implementation_info().unwrap()["compatible"], json!(true));
    assert_eq!(
        cold.implementation_info().unwrap()["availableHash"],
        json!(initial_impl_hash)
    );
    assert_eq!(cold.turns(None).unwrap().len(), 1);
    assert_eq!(
        cold.turns_in_branch(None, Some(&old_branch_id)).unwrap()[1]["partialOutput"],
        t2_po
    );
    cold.close().await;
    srv.close().await;
}

// Sanity check that BTreeMap import isn't unused if needed or verify empty unused imports cleanly.
#[test]
fn s08_partial_output_from_impls_and_equality() {
    let block = PartialOutputBlock::Text { text: "hi".into() };
    let v1: Value = (&block).into();
    let v2: Value = block.clone().into();
    assert_eq!(v1, v2);
    assert_eq!(v1, json!({"type": "text", "text": "hi"}));

    let po = TurnPartialOutput {
        text: "hi".into(),
        blocks: vec![block],
        request_ref: "r1".into(),
        attempt: 1,
        after_message_index: Some(0),
        truncated: false,
    };
    let pv1: Value = (&po).into();
    let pv2: Value = po.clone().into();
    assert_eq!(pv1, pv2);
    let keys: BTreeMap<String, Value> = pv1.as_object().unwrap().clone().into_iter().collect();
    assert_eq!(keys.len(), 6);
}

// ============================================================================
// 8. Adversarial review regressions (P2-5a, P2-5b, P2-5c, P2-3)
// ============================================================================

async fn wait_atomic_count(counter: &AtomicUsize, notify: &Notify, target: usize, label: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let notified = notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if counter.load(Ordering::SeqCst) >= target {
                return;
            }
            notified.await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{label} timeout (got {}/{target})", counter.load(Ordering::SeqCst)));
}

fn journal_lines(data_dir: &std::path::Path, sid: &str) -> Vec<String> {
    let jpath = data_dir.join("sessions").join(sid).join("journal.jsonl");
    std::fs::read_to_string(&jpath)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s09_p2_5a_cascade_cancel_five_oversized_children_chunks_without_413() {
    let dir = tempfile::tempdir().unwrap();
    let ready_count = Arc::new(AtomicUsize::new(0));
    let ready_notify = Arc::new(Notify::new());
    let ready_count_cb = Arc::clone(&ready_count);
    let ready_notify_cb = Arc::clone(&ready_notify);

    let proto = ScriptedStreamProtocol::new(move |_idx, req| {
        let prompt = req["payload"]["messages"]
            .as_array()
            .and_then(|arr| arr.last())
            .and_then(|m| m["content"].as_str())
            .unwrap_or("")
            .to_owned();
        let tag = prompt
            .strip_prefix("stream:")
            .unwrap_or("unknown")
            .to_owned();
        let rc = Arc::clone(&ready_count_cb);
        let rn = Arc::clone(&ready_notify_cb);
        let s = async_stream::try_stream! {
            // > 32 KiB reasoning + > 64 KiB text per child (~160 KiB serialized each, > 800 KiB total > 512 KiB batch limit)
            let big_reasoning = format!("R_{tag}:{}", "r".repeat(36_000));
            let big_text = format!("T_{tag}:{}", "t".repeat(70_000));
            yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": big_reasoning});
            yield json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": big_text});
            // Runs strictly AFTER `run_model_attempt` has synchronously pushed both deltas into `PartialOutputBuffer`.
            rc.fetch_add(1, Ordering::SeqCst);
            rn.notify_waiters();
            std::future::pending::<()>().await;
        };
        Ok(Box::pin(s))
    });

    let mut parent_p = ProfileOptions::new("main", "You are helpful.", "prov/fast");
    parent_p.delegation = Some(DelegationOptions {
        max_depth: 2,
        max_open_children: 8,
        allowed_profiles: vec!["worker".into()],
        ..Default::default()
    });
    let worker_p = ProfileOptions::new("worker", "You are helpful.", "prov/fast");

    let srv = create_agent_server(basic_server_opts(
        dir.path(),
        proto,
        vec![
            define_profile(parent_p).unwrap(),
            define_profile(worker_p).unwrap(),
        ],
        vec![],
    ))
    .unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let sid = sess.session_id().to_owned();

    let child_ids: Vec<String> = (0..5).map(|i| format!("child_{i}")).collect();
    for cid in &child_ids {
        let mut opts = CreateConversationOptions::new("worker");
        opts.parent_id = Some("main".into());
        opts.conversation_id = Some(cid.clone());
        let child = sess.conversations().create(opts).await.unwrap();
        child.submit(&format!("stream:{cid}"), None).await.unwrap();
    }

    wait_atomic_count(&ready_count, &ready_notify, 5, "5 oversized children ready").await;
    let lines_before = journal_lines(dir.path(), &sid).len();

    // Cascade cancel > 800 KiB of partialOutput across 5 children -> zero 413, chunks cleanly!
    sess.cancel_conversation("main", true, None)
        .await
        .expect("cascade cancel across 5 oversized children must not fail with 413");
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let lines_after = journal_lines(dir.path(), &sid);
    assert!(
        lines_after.len() >= lines_before + 2,
        "expected chunked cancel to commit >= 2 JSONL batches, got {} -> {}",
        lines_before,
        lines_after.len()
    );
    for (idx, line) in lines_after.iter().enumerate() {
        assert!(
            line.len() <= 524_288,
            "journal line {idx} exceeded 512 KiB chunk bound: {} bytes",
            line.len()
        );
    }

    // P2-B batch-order invariant: across all cancel chunks, NO conversation transitions to
    // `lifecycle: "idle"` before its own `turn` commits `status: "cancelled"`, and NO batch
    // commits `lifecycle: "idle"` with non-empty `stagedEvents`.
    let mut turn_cancelled_seq: BTreeMap<String, u64> = BTreeMap::new();
    let mut conv_idle_seq: BTreeMap<String, u64> = BTreeMap::new();
    for line in &lines_after[lines_before..] {
        let row: Value = serde_json::from_str(line).unwrap();
        let seq = row["seq"].as_u64().unwrap();
        for ch in row["changes"].as_array().unwrap() {
            let id = ch["id"].as_str().unwrap_or("");
            if let Some(cid) = id.strip_prefix("conversation:") {
                let lc = ch["value"]["lifecycle"].as_str().unwrap_or("");
                let staged_len = ch["value"]
                    .get("stagedEvents")
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len);
                assert!(
                    !(lc == "idle" && staged_len > 0),
                    "seq={seq} violated idle => stagedEvents == [] on {cid} (len={staged_len})"
                );
                if lc == "idle" {
                    conv_idle_seq.entry(cid.to_owned()).or_insert(seq);
                }
            } else if let Some(rest) = id.strip_prefix("conv:")
                && let Some((cid, _)) = rest.split_once(":turn:")
                && ch["value"]["status"].as_str() == Some("cancelled")
            {
                turn_cancelled_seq.entry(cid.to_owned()).or_insert(seq);
            }
        }
    }
    for cid in &child_ids {
        let t_seq = *turn_cancelled_seq
            .get(cid)
            .unwrap_or_else(|| panic!("missing cancelled turn commit for {cid}"));
        let i_seq = *conv_idle_seq
            .get(cid)
            .unwrap_or_else(|| panic!("missing idle conversation commit for {cid}"));
        assert!(
            i_seq >= t_seq,
            "P2-B violated on {cid}: conversation committed idle at seq={i_seq} BEFORE turn committed cancelled at seq={t_seq}"
        );
    }

    // Verify all 5 children preserve bounded partialOutput on live session, inspector, and cold reopen.
    let insp = srv.inspect_session(&sid).await.unwrap();
    let mut live_partials: BTreeMap<String, Value> = BTreeMap::new();
    for cid in &child_ids {
        let turns = sess.turns(Some(cid)).unwrap();
        assert_eq!(turns, sess.conversation(cid).unwrap().turns().unwrap());
        assert_eq!(turns, insp.turns(Some(cid), None).unwrap());
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0]["status"], json!("cancelled"));

        let po = turns[0]
            .get("partialOutput")
            .unwrap_or_else(|| panic!("missing partialOutput on {cid}: {}", turns[0]));
        assert_eq!(po["truncated"], json!(true));
        assert_eq!(po["attempt"], json!(1));
        assert_eq!(po["afterMessageIndex"], json!(0));

        let blocks = po["blocks"].as_array().unwrap();
        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[0]["type"], json!("reasoning"));
        assert_eq!(blocks[1]["type"], json!("text"));
        let r_text = blocks[0]["text"].as_str().unwrap();
        let t_text = blocks[1]["text"].as_str().unwrap();
        assert!(r_text.starts_with(&format!("R_{cid}:")));
        assert!(t_text.starts_with(&format!("T_{cid}:")));
        assert_eq!(r_text.len(), MAX_PARTIAL_OUTPUT_REASONING_BYTES);
        assert_eq!(t_text.len(), MAX_PARTIAL_OUTPUT_TEXT_BYTES);
        assert_eq!(po["text"].as_str(), Some(t_text));

        // Canonical history untouched (only the user message).
        assert_eq!(sess.messages(Some(cid)).unwrap().len(), 1);
        live_partials.insert(cid.clone(), po.clone());
    }
    insp.close();

    sess.close().await;
    let reopened = srv.open_session(&sid).await.unwrap();
    for cid in &child_ids {
        let cold_turns = reopened.turns(Some(cid)).unwrap();
        assert_eq!(cold_turns.len(), 1);
        assert_eq!(cold_turns[0]["status"], json!("cancelled"));
        assert_eq!(cold_turns[0]["partialOutput"], live_partials[cid]);
    }
    reopened.close().await;
    srv.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s10_p2_5b_terminate_two_level_oversized_subtree_chunks_without_413() {
    let dir = tempfile::tempdir().unwrap();
    let ready_count = Arc::new(AtomicUsize::new(0));
    let ready_notify = Arc::new(Notify::new());
    let ready_count_cb = Arc::clone(&ready_count);
    let ready_notify_cb = Arc::clone(&ready_notify);

    let proto = ScriptedStreamProtocol::new(move |_idx, req| {
        let prompt = req["payload"]["messages"]
            .as_array()
            .and_then(|arr| arr.last())
            .and_then(|m| m["content"].as_str())
            .unwrap_or("")
            .to_owned();
        let tag = prompt
            .strip_prefix("subtree:")
            .unwrap_or("unknown")
            .to_owned();
        let rc = Arc::clone(&ready_count_cb);
        let rn = Arc::clone(&ready_notify_cb);
        let s = async_stream::try_stream! {
            // > 32 KiB reasoning + > 64 KiB text per node (~160 KiB each; 5 nodes > 800 KiB > 600 KiB > 512 KiB)
            let big_reasoning = format!("R_{tag}:{}", "r".repeat(36_000));
            let big_text = format!("T_{tag}:{}", "t".repeat(70_000));
            yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": big_reasoning});
            yield json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": big_text});
            rc.fetch_add(1, Ordering::SeqCst);
            rn.notify_waiters();
            std::future::pending::<()>().await;
        };
        Ok(Box::pin(s))
    });

    let mut parent_p = ProfileOptions::new("main", "You are helpful.", "prov/fast");
    parent_p.delegation = Some(DelegationOptions {
        max_depth: 3,
        max_open_children: 8,
        allowed_profiles: vec!["worker".into()],
        ..Default::default()
    });
    let mut worker_p = ProfileOptions::new("worker", "You are helpful.", "prov/fast");
    worker_p.delegation = Some(DelegationOptions {
        max_depth: 2,
        max_open_children: 8,
        allowed_profiles: vec!["worker".into()],
        ..Default::default()
    });

    let srv = create_agent_server(basic_server_opts(
        dir.path(),
        proto,
        vec![
            define_profile(parent_p).unwrap(),
            define_profile(worker_p).unwrap(),
        ],
        vec![],
    ))
    .unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let sid = sess.session_id().to_owned();

    // Level 1: `child` under `main`
    let mut child_opts = CreateConversationOptions::new("worker");
    child_opts.parent_id = Some("main".into());
    child_opts.conversation_id = Some("child".into());
    let child = sess.conversations().create(child_opts).await.unwrap();

    // Level 2: 4 grandchildren (`gc_0..gc_3`) under `child`
    let subtree_ids = vec![
        "child".to_owned(),
        "gc_0".to_owned(),
        "gc_1".to_owned(),
        "gc_2".to_owned(),
        "gc_3".to_owned(),
    ];
    for gc_id in &subtree_ids[1..] {
        let mut gc_opts = CreateConversationOptions::new("worker");
        gc_opts.parent_id = Some("child".into());
        gc_opts.conversation_id = Some(gc_id.clone());
        let gc = sess.conversations().create(gc_opts).await.unwrap();
        gc.submit(&format!("subtree:{gc_id}"), None).await.unwrap();
    }
    child.submit("subtree:child", None).await.unwrap();

    wait_atomic_count(&ready_count, &ready_notify, 5, "2-level subtree ready").await;
    let lines_before = journal_lines(dir.path(), &sid).len();

    let term_rec = sess
        .conversations()
        .terminate("child")
        .await
        .expect("terminate 2-level oversized subtree must chunk cleanly without 413");
    assert_eq!(term_rec["lifecycle"], json!("closed"));
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(
        !sess.safe_points(None).unwrap().is_empty(),
        "chunked subtree terminate MUST emit final safePoint after completing subtree-close intent"
    );

    let lines_after = journal_lines(dir.path(), &sid);
    assert!(
        lines_after.len() >= lines_before + 2,
        "expected chunked terminate to commit >= 2 JSONL batches, got {} -> {}",
        lines_before,
        lines_after.len()
    );
    for (idx, line) in lines_after.iter().enumerate() {
        assert!(
            line.len() <= 524_288,
            "journal line {idx} exceeded 512 KiB chunk bound: {} bytes",
            line.len()
        );
    }

    let insp = srv.inspect_session(&sid).await.unwrap();
    let mut live_partials: BTreeMap<String, Value> = BTreeMap::new();
    for nid in &subtree_ids {
        assert_eq!(
            sess.conversation(nid).unwrap().record().unwrap()["lifecycle"],
            json!("closed")
        );
        let turns = sess.turns(Some(nid)).unwrap();
        assert_eq!(turns, insp.turns(Some(nid), None).unwrap());
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0]["status"], json!("cancelled"));

        let po = turns[0]
            .get("partialOutput")
            .unwrap_or_else(|| panic!("missing partialOutput on terminated {nid}: {}", turns[0]));
        assert_eq!(po["truncated"], json!(true));
        assert_eq!(po["attempt"], json!(1));
        assert_eq!(po["afterMessageIndex"], json!(0));
        let blocks = po["blocks"].as_array().unwrap();
        assert_eq!(blocks.len(), 2);
        assert!(blocks[0]["text"].as_str().unwrap().starts_with(&format!("R_{nid}:")));
        assert!(blocks[1]["text"].as_str().unwrap().starts_with(&format!("T_{nid}:")));
        assert_eq!(blocks[0]["text"].as_str().unwrap().len(), MAX_PARTIAL_OUTPUT_REASONING_BYTES);
        assert_eq!(blocks[1]["text"].as_str().unwrap().len(), MAX_PARTIAL_OUTPUT_TEXT_BYTES);
        live_partials.insert(nid.clone(), po.clone());
    }
    insp.close();

    sess.close().await;
    let reopened = srv.open_session(&sid).await.unwrap();
    reopened
        .rebind(None, None)
        .await
        .expect("session MUST be pointReady after chunked subtree terminate");
    for nid in &subtree_ids {
        assert_eq!(
            reopened.conversation(nid).unwrap().record().unwrap()["lifecycle"],
            json!("closed")
        );
        let cold_turns = reopened.turns(Some(nid)).unwrap();
        assert_eq!(cold_turns.len(), 1);
        assert_eq!(cold_turns[0]["status"], json!("cancelled"));
        assert_eq!(cold_turns[0]["partialOutput"], live_partials[nid]);
    }
    reopened.close().await;
    srv.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s11_p2_5c_session_close_while_streaming_and_recover_persists_zero_partial_output() {
    let dir = tempfile::tempdir().unwrap();
    let ready_count = Arc::new(AtomicUsize::new(0));
    let ready_notify = Arc::new(Notify::new());
    let ready_count_cb = Arc::clone(&ready_count);
    let ready_notify_cb = Arc::clone(&ready_notify);

    let proto = ScriptedStreamProtocol::new(move |_idx, _req| {
        let rc = Arc::clone(&ready_count_cb);
        let rn = Arc::clone(&ready_notify_cb);
        let s = async_stream::try_stream! {
            yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "in-flight reasoning before session.close"});
            yield json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": "in-flight text before session.close"});
            rc.fetch_add(1, Ordering::SeqCst);
            rn.notify_waiters();
            std::future::pending::<()>().await;
        };
        Ok(Box::pin(s))
    });

    let mut parent_p = ProfileOptions::new("main", "You are helpful.", "prov/fast");
    parent_p.delegation = Some(DelegationOptions {
        max_depth: 2,
        max_open_children: 4,
        allowed_profiles: vec!["worker".into()],
        ..Default::default()
    });
    let worker_p = ProfileOptions::new("worker", "You are helpful.", "prov/fast");

    let srv = create_agent_server(basic_server_opts(
        dir.path(),
        proto,
        vec![
            define_profile(parent_p).unwrap(),
            define_profile(worker_p).unwrap(),
        ],
        vec![],
    ))
    .unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let sid = sess.session_id().to_owned();

    let mut child_opts = CreateConversationOptions::new("worker");
    child_opts.parent_id = Some("main".into());
    child_opts.conversation_id = Some("child_live".into());
    let child = sess.conversations().create(child_opts).await.unwrap();

    sess.submit("stream on main", None, None).await.unwrap();
    child.submit("stream on child", None).await.unwrap();
    wait_atomic_count(&ready_count, &ready_notify, 2, "main + child streaming").await;

    // Close the session directly while turns are actively streaming (NOT cancel/terminate).
    sess.close().await;

    let reopened = srv.open_session(&sid).await.unwrap();
    reopened.recover().await.unwrap();

    let insp = srv.inspect_session(&sid).await.unwrap();
    for cid in ["main", "child_live"] {
        let turns = reopened.turns(Some(cid)).unwrap();
        assert_eq!(turns, insp.turns(Some(cid), None).unwrap());
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0]["status"], json!("cancelled"));
        assert!(
            turns[0].get("partialOutput").is_none(),
            "session.close() while streaming + recover() MUST persist ZERO partialOutput on {cid}: {}",
            turns[0]
        );
    }
    insp.close();
    reopened.close().await;
    srv.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s12_p2_3_terminate_racing_commit1_preserves_partial_output_and_confirmed_usage() {
    let dir = tempfile::tempdir().unwrap();
    let delta_sent = Arc::new(Notify::new());
    let delta_sent_cb = Arc::clone(&delta_sent);
    let release_result = Arc::new(Notify::new());
    let release_result_cb = Arc::clone(&release_result);
    let echo_calls = Arc::new(AtomicUsize::new(0));
    let echo_calls_cb = Arc::clone(&echo_calls);

    let proto = ScriptedStreamProtocol::new(move |_idx, _req| {
        let ds = Arc::clone(&delta_sent_cb);
        let rr = Arc::clone(&release_result_cb);
        let s = async_stream::try_stream! {
            yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": "Pre-commit reasoning."});
            yield json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": "Commit1 terminate race draft."});
            ds.notify_one();
            rr.notified().await;
            // 12 tool calls each > 64 KiB arguments force `sampling.rs` to persist 12 CAS
            // artifacts via `persist_raw_arguments` strictly AFTER `break 'overflow_retry`
            // and strictly BEFORE Commit 1's `with_state(...)` — giving a deterministic
            // black-box rendez-vous point right between post-stream and Commit 1!
            let tool_calls: Vec<Value> = (0..12)
                .map(|i| {
                    let args = format!("{{\"idx\":{i},\"pad\":\"{}\"}}", "a".repeat(200_000));
                    json!({
                        "id": format!("tc_{i}"),
                        "name": "echo",
                        "arguments": args,
                    })
                })
                .collect();
            let blocks = vec![
                json!({"type": "reasoning", "text": "Pre-commit reasoning."}),
                json!({"type": "text", "text": "Commit1 terminate race draft."}),
            ];
            yield json!({
                "type": "result",
                "text": "Commit1 terminate race draft.",
                "blocks": blocks,
                "toolCalls": tool_calls,
                "stop": "tools",
                "usage": {"input": 41, "output": 19},
                "finalFields": ["input", "output"]
            });
        };
        Ok(Box::pin(s))
    });

    let echo_tool = define_tool(ToolOptions::new(
        "echo",
        "Echo input",
        json!({"type": "object"}),
        Arc::new(move |args, _ctx| {
            echo_calls_cb.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move { Ok(args) })
        }),
    ))
    .unwrap();

    let mut parent_p = ProfileOptions::new("main", "You are helpful.", "prov/fast");
    parent_p.delegation = Some(DelegationOptions {
        max_depth: 2,
        max_open_children: 4,
        allowed_profiles: vec!["worker".into()],
        ..Default::default()
    });
    let mut worker_p = ProfileOptions::new("worker", "You are helpful.", "prov/fast");
    worker_p.tools = vec!["echo".into()];

    let srv = create_agent_server(basic_server_opts(
        dir.path(),
        proto,
        vec![
            define_profile(parent_p).unwrap(),
            define_profile(worker_p).unwrap(),
        ],
        vec![echo_tool],
    ))
    .unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let sid = sess.session_id().to_owned();

    let mut child_opts = CreateConversationOptions::new("worker");
    child_opts.parent_id = Some("main".into());
    child_opts.conversation_id = Some("child".into());
    let child = sess.conversations().create(child_opts).await.unwrap();

    child
        .submit("Trigger Commit 1 terminate race", None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), delta_sent.notified())
        .await
        .expect("delta_sent timeout");

    let artifacts_dir = dir.path().join("sessions").join(&sid).join("artifacts");
    release_result.notify_one();

    // Wait until the VERY FIRST offloaded raw-argument artifact appears on disk, proving
    // `sampling.rs` has strictly exited `'overflow_retry` and is inside `persist_raw_arguments`
    // immediately before Commit 1's `with_state(...)`.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let has_json = std::fs::read_dir(&artifacts_dir)
                .ok()
                .into_iter()
                .flatten()
                .flatten()
                .any(|e| {
                    e.file_name()
                        .to_str()
                        .is_some_and(|n| n.ends_with(".json"))
                });
            if has_json {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("timed out waiting for first Commit-1 pre-write artifact");

    let term_rec = sess.conversations().terminate("child").await.unwrap();
    assert_eq!(term_rec["lifecycle"], json!("closed"));

    // Commit 1 MUST NOT have committed the assistant(toolCalls) message or dispatched any tool.
    assert_eq!(echo_calls.load(Ordering::SeqCst), 0);
    let msgs = sess.messages(Some("child")).unwrap();
    assert_eq!(
        msgs.len(),
        1,
        "Commit 1 MUST be aborted by terminate(); expected only user message, got {msgs:?}"
    );
    assert_eq!(msgs[0]["role"], json!("user"));

    // BOTH partialOutput AND confirmed usage (41, 19) MUST be preserved on warm & cold reads!
    let turns = sess.turns(Some("child")).unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0]["status"], json!("cancelled"));
    let po = &turns[0]["partialOutput"];
    assert_eq!(
        po["text"],
        json!("Commit1 terminate race draft."),
        "turn={:?}",
        turns[0]
    );
    assert_eq!(
        po["blocks"],
        json!([
            {"type": "reasoning", "text": "Pre-commit reasoning."},
            {"type": "text", "text": "Commit1 terminate race draft."},
        ])
    );
    assert_eq!(po["afterMessageIndex"], json!(0));
    assert_eq!(po["attempt"], json!(1));
    assert_eq!(po["truncated"], json!(false));

    let usage = sess.usage_query(UsageQuery::default()).unwrap();
    assert_eq!(
        usage["totals"]["tokens"]["input"]["observed"],
        json!(41),
        "usage={usage}"
    );
    assert_eq!(usage["totals"]["tokens"]["input"]["finalAttempts"], json!(1));
    assert_eq!(
        usage["totals"]["tokens"]["output"]["observed"],
        json!(19),
        "usage={usage}"
    );
    assert_eq!(
        usage["totals"]["tokens"]["output"]["finalAttempts"],
        json!(1)
    );

    let expected_po = po.clone();
    sess.close().await;
    let reopened = srv.open_session(&sid).await.unwrap();
    assert_eq!(
        reopened.turns(Some("child")).unwrap()[0]["partialOutput"],
        expected_po
    );
    let cold_usage = reopened.usage_query(UsageQuery::default()).unwrap();
    assert_eq!(
        cold_usage["totals"]["tokens"]["input"]["observed"],
        json!(41)
    );
    assert_eq!(
        cold_usage["totals"]["tokens"]["output"]["observed"],
        json!(19)
    );
    reopened.close().await;
    srv.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s13_p2_b_large_staged_events_and_partial_output_multi_batch_cancel_invariant() {
    let dir = tempfile::tempdir().unwrap();
    let streamed = Arc::new(Notify::new());
    let streamed_cb = Arc::clone(&streamed);

    let proto = ScriptedStreamProtocol::new(move |_idx, req| {
        let last_user_text = req["payload"]["messages"]
            .as_array()
            .and_then(|arr| arr.last())
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_user_text.contains("stage large runtime events") {
            return Ok(simple_reply_stream("sideband ok"));
        }
        let notify = Arc::clone(&streamed_cb);
        let s = async_stream::try_stream! {
            // Fill both reasoning (32 KiB) & text (64 KiB) partialOutput caps (~164 KiB serialized).
            let huge_reasoning = format!("R-MAIN-{}", "r".repeat(40_000));
            let huge_text = format!("T-MAIN-{}", "t".repeat(70_000));
            yield json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": huge_reasoning});
            yield json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": huge_text});
            // Runs strictly AFTER both deltas have been pushed into `PartialOutputBuffer`.
            notify.notify_waiters();
            std::future::pending::<()>().await;
        };
        Ok(Box::pin(s))
    });

    let srv = create_agent_server(basic_server_opts(
        dir.path(),
        Arc::clone(&proto) as Arc<dyn Protocol>,
        vec![main_profile()],
        vec![],
    ))
    .unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let sid = sess.session_id().to_owned();

    sess.submit("stream large partial output", None, None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), streamed.notified())
        .await
        .expect("streamed timeout");

    // Stage 8 x 70 KiB (~560 KiB) runtime events while active so Phase 2 splits across
    // multiple chunks AND total cancel settlement (~560 KiB + ~164 KiB > 512 KiB) takes
    // `commit_bounded_settlement`'s chunked recoverable path.
    const STAGED_COUNT: usize = 8;
    let mut sb_opts = SidebandOptions::new("stage large runtime events");
    sb_opts.on_complete = Some(Arc::new(|_res, commit| {
        Box::pin(async move {
            for i in 0..STAGED_COUNT {
                let payload = format!("STAGED-EVENT-{i}-{}", "e".repeat(70_000));
                commit.record_event(RuntimeEventSpec::new(
                    "conversation_consulted",
                    payload,
                ))?;
            }
            Ok(())
        })
    }));
    tokio::time::timeout(
        Duration::from_secs(10),
        sess.conversation("main").unwrap().sideband(sb_opts),
    )
    .await
    .expect("sideband timeout")
    .unwrap();
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["stagedEvents"]
            .as_array()
            .unwrap()
            .len(),
        STAGED_COUNT
    );

    let before_lines = journal_lines(dir.path(), &sid);
    let seq_before_cancel = before_lines
        .last()
        .and_then(|l| serde_json::from_str::<Value>(l).ok())
        .and_then(|v| v["seq"].as_u64())
        .unwrap_or(0);

    const CANCEL_REQ_ID: &str = "req-large-staged-cancel-1";
    let cancel_res = sess
        .cancel_conversation("main", false, Some(CANCEL_REQ_ID))
        .await
        .expect("cancel with >512 KiB stagedEvents + partialOutput must not fail with 413");
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Inspect EVERY row in `journal.jsonl`!
    let all_lines = journal_lines(dir.path(), &sid);
    let mut cancel_timeline_seqs: Vec<u64> = Vec::new();
    let mut first_intermediate_active_seq: Option<u64> = None;
    let mut turn_cancelled_seq: Option<u64> = None;
    let mut idle_after_cancel_seq: Option<u64> = None;
    let mut directive_seq: Option<u64> = None;

    for line in &all_lines {
        assert!(
            line.len() < 1_048_576,
            "journal line exceeded MAX_RECORD_BYTES (1 MiB): {} bytes",
            line.len()
        );
        let row: Value = serde_json::from_str(line).unwrap();
        let seq = row["seq"].as_u64().unwrap();
        let changes = row["changes"].as_array().unwrap();
        let has_timeline_node = changes
            .iter()
            .any(|ch| ch["id"].as_str().is_some_and(|id| id.starts_with("node:")));
        if seq > seq_before_cancel && has_timeline_node {
            cancel_timeline_seqs.push(seq);
        }
        for ch in changes {
            let id = ch["id"].as_str().unwrap_or("");
            if id == "conversation:main" {
                let lc = ch["value"]["lifecycle"].as_str().unwrap_or("");
                let staged_len = ch["value"]
                    .get("stagedEvents")
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len);
                assert!(
                    !(lc == "idle" && staged_len > 0),
                    "P2-B violated at seq={seq}: conversation:main committed lifecycle=idle with len(stagedEvents)={staged_len}"
                );
                if seq > seq_before_cancel {
                    if lc == "active" && staged_len > 0 {
                        assert!(
                            ch["value"].get("activeTurnId").and_then(Value::as_str).is_some(),
                            "intermediate active batch at seq={seq} MUST preserve activeTurnId"
                        );
                        if first_intermediate_active_seq.is_none() {
                            first_intermediate_active_seq = Some(seq);
                        }
                    }
                    if lc == "idle" && idle_after_cancel_seq.is_none() {
                        idle_after_cancel_seq = Some(seq);
                    }
                }
            } else if seq > seq_before_cancel
                && id.starts_with("conv:main:turn:")
                && ch["value"]["status"].as_str() == Some("cancelled")
                && turn_cancelled_seq.is_none()
            {
                turn_cancelled_seq = Some(seq);
            } else if id == format!("directive:main:{CANCEL_REQ_ID}") {
                let cseq = ch["value"]["commitSeq"].as_u64().unwrap();
                assert_eq!(cseq, seq, "directive commitSeq must match its final batch seq");
                directive_seq = Some(cseq);
            }
        }
        // Note: Phase 2 Chunk 0 necessarily carries `msg:1 (~70 KiB) + remaining stagedEvents[1..8] (~490 KiB)`
        // (~560 KiB < 1 MiB); every subsequent cancel chunk MUST stay <= 512 KiB!
        if let Some(inter_seq) = first_intermediate_active_seq
            && seq > inter_seq
        {
            assert!(
                line.len() <= 524_288,
                "post-initial cancel chunk seq={seq} exceeded 512 KiB bound: {} bytes",
                line.len()
            );
        }
    }

    let first_cancel_phase2_seq = first_intermediate_active_seq
        .expect("expected intermediate active+stagedEvents Phase 2 batch");
    assert!(
        cancel_timeline_seqs.len() >= 3,
        "expected >= 3 chunked cancel timeline batches, got seqs={cancel_timeline_seqs:?}"
    );
    let t_seq = turn_cancelled_seq.expect("expected cancelled turn commit");
    let i_seq = idle_after_cancel_seq.expect("expected idle conversation commit");
    assert!(
        i_seq >= t_seq,
        "P2-B violated: conversation:main committed idle at seq={i_seq} BEFORE turn committed cancelled at seq={t_seq}"
    );
    let max_cancel_seq = *cancel_timeline_seqs.last().unwrap();
    assert_eq!(directive_seq, Some(max_cancel_seq));
    assert_eq!(cancel_res["commitSeq"].as_u64(), Some(max_cancel_seq));

    // Idempotent replay MUST return exact final commitSeq.
    let replay_res = sess
        .cancel_conversation("main", false, Some(CANCEL_REQ_ID))
        .await
        .unwrap();
    assert_eq!(replay_res["commitSeq"], cancel_res["commitSeq"]);

    // Verify all 9 messages (1 user + 8 materialized stagedEvents) and TurnRecord.partialOutput.
    let msgs = sess.messages(None).unwrap();
    assert_eq!(msgs.len(), 1 + STAGED_COUNT);
    for i in 0..STAGED_COUNT {
        let m = &msgs[1 + i];
        assert_eq!(m["role"], json!("event"));
        assert_eq!(m["event"], json!("conversation_consulted"));
        assert!(
            m["content"]
                .as_str()
                .unwrap()
                .starts_with(&format!("STAGED-EVENT-{i}-"))
        );
    }

    let warm_turns = sess.turns(None).unwrap();
    assert_eq!(warm_turns, sess.conversation("main").unwrap().turns().unwrap());
    assert_eq!(warm_turns.len(), 1);
    assert_eq!(warm_turns[0]["status"], json!("cancelled"));
    let po = warm_turns[0]
        .get("partialOutput")
        .expect("partialOutput must exist")
        .clone();
    assert_eq!(po["afterMessageIndex"], json!(STAGED_COUNT));
    assert_eq!(po["truncated"], json!(true));
    assert_eq!(po["attempt"], json!(1));
    let blocks = po["blocks"].as_array().unwrap();
    assert_eq!(blocks.len(), 2);
    assert_eq!(blocks[0]["type"], json!("reasoning"));
    assert_eq!(blocks[1]["type"], json!("text"));
    let r_text = blocks[0]["text"].as_str().unwrap();
    let t_text = blocks[1]["text"].as_str().unwrap();
    assert!(r_text.starts_with("R-MAIN-"));
    assert!(t_text.starts_with("T-MAIN-"));
    assert_eq!(r_text.len(), MAX_PARTIAL_OUTPUT_REASONING_BYTES);
    assert_eq!(t_text.len(), MAX_PARTIAL_OUTPUT_TEXT_BYTES);
    assert_eq!(po["text"].as_str(), Some(t_text));

    // Lock-free SessionInspector & cold reopen parity.
    let insp = srv.inspect_session(&sid).await.unwrap();
    assert_eq!(insp.turns(None, None).unwrap(), warm_turns);
    insp.close();

    sess.close().await;
    let reopened = srv.open_session(&sid).await.unwrap();
    assert_eq!(reopened.turns(None).unwrap()[0]["partialOutput"], po);
    reopened.close().await;
    srv.close().await;

    // Simulated crash-truncation immediately after Phase 2 Chunk 0 (`first_cancel_phase2_seq`):
    // `msg:1` is committed, `conversation:main` is STILL `lifecycle: "active"` with remaining
    // trimmed `stagedEvents[1..8]`, and `turn` is still `running`, so cold `open_session` +
    // `recover()` MUST leave ZERO stranded running turns and materialize all remaining
    // `stagedEvents` without loss or duplication!
    let jpath = dir.path().join("sessions").join(&sid).join("journal.jsonl");
    let mut truncated_journal = String::new();
    for line in &all_lines {
        let row: Value = serde_json::from_str(line).unwrap();
        if row["seq"].as_u64().unwrap() <= first_cancel_phase2_seq {
            truncated_journal.push_str(line);
            truncated_journal.push('\n');
        }
    }
    std::fs::write(&jpath, truncated_journal).unwrap();
    let _ = std::fs::remove_dir_all(dir.path().join("sessions").join(&sid).join("index"));

    let srv_crash = create_agent_server(basic_server_opts(
        dir.path(),
        proto,
        vec![main_profile()],
        vec![],
    ))
    .unwrap();
    let crash_sess = srv_crash.open_session(&sid).await.unwrap();
    // Before recover(): conversation is still active with remaining stagedEvents and running turn.
    let pre_conv = crash_sess.conversation("main").unwrap().record().unwrap();
    assert_eq!(pre_conv["lifecycle"], json!("active"));
    let pre_staged_len = pre_conv["stagedEvents"].as_array().unwrap().len();
    assert!(
        pre_staged_len > 0 && pre_staged_len < STAGED_COUNT,
        "expected trimmed remaining stagedEvents after Batch 0, got {pre_staged_len}"
    );
    assert_eq!(crash_sess.turns(None).unwrap()[0]["status"], json!("running"));

    crash_sess.recover().await.unwrap();
    crash_sess
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();

    // After recover(): ZERO stranded running turns, lifecycle == idle, stagedEvents == [],
    // and ALL 8 staged events present in exact order with zero loss and zero duplication!
    let post_conv = crash_sess.conversation("main").unwrap().record().unwrap();
    assert_eq!(post_conv["lifecycle"], json!("idle"));
    assert_eq!(post_conv["stagedEvents"], json!([]));
    let post_turns = crash_sess.turns(None).unwrap();
    assert_eq!(post_turns.len(), 1);
    assert_eq!(post_turns[0]["status"], json!("failed"));
    assert_eq!(post_turns[0]["code"], json!("interrupted-by-crash"));
    assert!(post_turns[0].get("partialOutput").is_none());

    let post_msgs = crash_sess.messages(None).unwrap();
    assert_eq!(post_msgs.len(), 1 + STAGED_COUNT);
    for i in 0..STAGED_COUNT {
        let m = &post_msgs[1 + i];
        assert_eq!(m["role"], json!("event"));
        assert_eq!(m["event"], json!("conversation_consulted"));
        assert!(
            m["content"]
                .as_str()
                .unwrap()
                .starts_with(&format!("STAGED-EVENT-{i}-")),
            "recovered msg[{}] corrupted or duplicated",
            1 + i
        );
    }

    crash_sess.close().await;
    srv_crash.close().await;
}
