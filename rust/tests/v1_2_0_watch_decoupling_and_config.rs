//! v1.2.0 (`session-service@1.2.0`) WatchStream Decoupling & Bounded Configuration
//! end-to-end integration and adversarial verification suite (14 scenarios):
//!
//! 1. Public exports, constants, fluent builders, and compile-time `Send + Sync` guards
//! 2. `AgentServerOptions.watch` validation (`400 invalid-server-config`) with zero disk/lock/`SkillLoader` side effects
//! 3. `WatchOptions` validation matrix (`400 invalid-input`) and `503 session-closed` precedence
//! 4. Uniform `snapshot` filtering + `404 conversation-not-found` invariant
//! 5. Multi-agent burst with `excludeTypes: ["delta"]` (0 delta, 0 `slow-observer`, `hadDelta: true` preserved) + zero-subscriber `retryOnMidStream: false`
//! 6. Two-level configuration precedence (`subscription ?? serverDefault ?? sdkDefault`) & explicit `false` override
//! 7. `ConversationHandle::watch` & `ConversationHandle::watch_with` scoping
//! 8. 4-conversation interleaved streaming with `coalesceDeltas: true` (lossless text, monotonic `sequence`, strict per-conversation causal order across `reasoning -> text` & `attempt_retry`)
//! 9. Pre-mutation UTF-8 JSON byte overflow under `coalesceDeltas: true` with exact `lastCommitSeq`
//! 10. Frame-0 oversized `snapshot` unconditional enqueue + strict subsequent `maxQueueBytes`
//! 11. Uniform `lastCommitSeq` invariance (unread frames & filtered-out committed events never advance `lastCommitSeq`) + reconnect recovery
//! 12. Coalescing evaluated before `maxQueueItems` (`maxQueueItems: 1`) + independent subscriber overflow/drop refcount isolation
//! 13. Zero persistence / `implementationHash` v7 / `update_surface` invariance across `AgentServerOptions.watch` changes
//! 14. Full canonical 19-type filter parity (`activity`, `tools_changed`, `skills_changed`, `conversation_binding`)

mod common;

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, ConversationConfigurePatch, CreateConversationOptions,
    CreateSessionOptions, DEFAULT_WATCH_QUEUE_BYTES, DEFAULT_WATCH_QUEUE_ITEMS, Error,
    KnowledgeOptions, MAX_CONFIGURED_WATCH_QUEUE_BYTES, MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
    MAX_WATCH_QUEUE_BYTES, MAX_WATCH_QUEUE_ITEMS, MIN_WATCH_QUEUE_BYTES, MIN_WATCH_QUEUE_ITEMS,
    ModelRetryOptions, ModelStream, ProfileOptions, Protocol, Result, SESSION_SCHEMA_VERSION,
    SkillDefinition, SkillLoader, SkillLoaderOptions, ToolDelivery, ToolDiscoveryMode,
    ToolGroupUpdate, ToolOptions, ToolPoolConfig, ToolPoolMode, UpdateSurfacePatch,
    WATCH_EVENT_TYPES, WatchOptions, WatchServerOptions, WatchStream, create_agent_server,
    define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply};

fn assert_send_sync<T: Send + Sync>() {}
fn assert_future_send<F: Future + Send>(_: &F) {}

type StreamHandler = Arc<dyn Fn(usize, Value) -> Result<ModelStream> + Send + Sync>;

struct CustomStreamProtocol {
    calls: AtomicUsize,
    handler: StreamHandler,
}

impl CustomStreamProtocol {
    fn new(handler: impl Fn(usize, Value) -> Result<ModelStream> + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            handler: Arc::new(handler),
        })
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for CustomStreamProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        let idx = self.calls.fetch_add(1, Ordering::SeqCst);
        (self.handler)(idx, request)
    }
}

async fn drain_watch_until_quiet(watch: &mut WatchStream, quiet_ms: u64) -> Vec<Result<Value>> {
    let mut out = Vec::new();
    loop {
        match tokio::time::timeout(Duration::from_millis(quiet_ms), watch.next()).await {
            Ok(Some(item)) => {
                let is_err = item.is_err();
                out.push(item);
                if is_err {
                    break;
                }
            }
            Ok(None) | Err(_) => break,
        }
    }
    out
}

fn user_prompt_from_request(request: &Value) -> String {
    request["payload"]["messages"]
        .as_array()
        .and_then(|arr| {
            arr.iter()
                .rev()
                .find(|m| m["role"].as_str() == Some("user"))
                .and_then(|m| m["content"].as_str())
        })
        .unwrap_or("")
        .to_owned()
}

// ============================================================================
// Scenario 1: Public exports, constants, fluent builders, and Send/Sync guards
// ============================================================================
#[test]
fn s01_public_exports_constants_builders_and_send_sync_guards() {
    assert_eq!(WATCH_EVENT_TYPES.len(), 19);
    assert_eq!(
        WATCH_EVENT_TYPES,
        [
            "snapshot",
            "activity",
            "delta",
            "turn_started",
            "turn_completed",
            "turn_failed",
            "turn_cancelled",
            "conversation_state",
            "conversation_binding",
            "tool",
            "usage",
            "attempt_retry",
            "tool_progress",
            "interaction",
            "task_board",
            "compaction_started",
            "compaction_settled",
            "tools_changed",
            "skills_changed",
        ]
    );

    // Verify all constants across crate root, session, session::watch, and server re-export paths.
    assert_eq!(DEFAULT_WATCH_QUEUE_ITEMS, 128);
    assert_eq!(MIN_WATCH_QUEUE_ITEMS, 1);
    assert_eq!(MAX_CONFIGURED_WATCH_QUEUE_ITEMS, 16_384);
    assert_eq!(DEFAULT_WATCH_QUEUE_BYTES, 1_048_576);
    assert_eq!(MIN_WATCH_QUEUE_BYTES, 1_024);
    assert_eq!(MAX_CONFIGURED_WATCH_QUEUE_BYTES, 67_108_864);
    assert_eq!(MAX_WATCH_QUEUE_ITEMS, 128);
    assert_eq!(MAX_WATCH_QUEUE_BYTES, 1_048_576);

    assert_eq!(solaris_agent::session::WATCH_EVENT_TYPES, WATCH_EVENT_TYPES);
    assert_eq!(
        solaris_agent::session::watch::WATCH_EVENT_TYPES,
        WATCH_EVENT_TYPES
    );
    assert_eq!(solaris_agent::server::WATCH_EVENT_TYPES, WATCH_EVENT_TYPES);
    assert_eq!(
        solaris_agent::server::DEFAULT_WATCH_QUEUE_ITEMS,
        DEFAULT_WATCH_QUEUE_ITEMS
    );
    assert_eq!(
        solaris_agent::session::watch::MAX_CONFIGURED_WATCH_QUEUE_BYTES,
        MAX_CONFIGURED_WATCH_QUEUE_BYTES
    );

    let srv_default = WatchServerOptions::default();
    assert_eq!(srv_default, WatchServerOptions::new());
    assert_eq!(srv_default.max_queue_items, 128);
    assert_eq!(srv_default.max_queue_bytes, 1_048_576);
    assert!(!srv_default.coalesce_deltas);

    let srv_custom = WatchServerOptions::new()
        .with_max_queue_items(512)
        .with_max_queue_bytes(4_194_304)
        .with_coalesce_deltas(true);
    assert_eq!(srv_custom.max_queue_items, 512);
    assert_eq!(srv_custom.max_queue_bytes, 4_194_304);
    assert!(srv_custom.coalesce_deltas);

    let sub_opts = WatchOptions::new()
        .with_conversation_id("c1")
        .with_exclude_types(["delta", "activity"])
        .with_max_queue_items(64)
        .with_max_queue_bytes(65_536)
        .with_coalesce_deltas(true);
    assert_eq!(sub_opts.conversation_id.as_deref(), Some("c1"));
    assert_eq!(
        sub_opts.exclude_types,
        Some(vec!["delta".to_owned(), "activity".to_owned()])
    );
    assert_eq!(sub_opts.max_queue_items, Some(64));
    assert_eq!(sub_opts.max_queue_bytes, Some(65_536));
    assert_eq!(sub_opts.coalesce_deltas, Some(true));

    // Compile-time Send + Sync checks (and Send future check on WatchStream::next).
    assert_send_sync::<WatchServerOptions>();
    assert_send_sync::<WatchOptions>();
    assert_send_sync::<WatchStream>();
    #[allow(dead_code)]
    fn check_next_send(w: &mut WatchStream) {
        assert_future_send(&w.next());
    }
}

// ============================================================================
// Scenario 2: AgentServerOptions.watch validation with zero side effects
// ============================================================================
#[tokio::test]
async fn s02_server_watch_config_validation_zero_disk_lock_and_skill_loader_side_effects() {
    let base = tempfile::tempdir().unwrap();
    let skills_dir = base.path().join("skills");
    std::fs::create_dir_all(skills_dir.join("demo/hello")).unwrap();
    std::fs::write(
        skills_dir.join("demo/hello/SKILL.md"),
        "---\nname: hello\ndescription: Demo skill\n---\nBody.\n",
    )
    .unwrap();
    let loader = SkillLoader::new(SkillLoaderOptions::new([skills_dir])).unwrap();
    let prof = define_profile(ProfileOptions::new("main", "Test", "prov/fast")).unwrap();

    // 4 invalid server watch configurations: below min / above max for items & bytes.
    let invalid_cases = [
        (
            WatchServerOptions::new().with_max_queue_items(0),
            json!({"field": "watch.maxQueueItems", "min": 1, "max": 16_384}),
        ),
        (
            WatchServerOptions::new().with_max_queue_items(MAX_CONFIGURED_WATCH_QUEUE_ITEMS + 1),
            json!({"field": "watch.maxQueueItems", "min": 1, "max": 16_384}),
        ),
        (
            WatchServerOptions::new().with_max_queue_bytes(MIN_WATCH_QUEUE_BYTES - 1),
            json!({"field": "watch.maxQueueBytes", "min": 1_024, "max": 67_108_864}),
        ),
        (
            WatchServerOptions::new().with_max_queue_bytes(MAX_CONFIGURED_WATCH_QUEUE_BYTES + 1),
            json!({"field": "watch.maxQueueBytes", "min": 1_024, "max": 67_108_864}),
        ),
    ];

    for (idx, (bad_watch, expected_details)) in invalid_cases.into_iter().enumerate() {
        let data_dir = base.path().join(format!("never-created-{idx}"));
        let opts = AgentServerOptions::new(&data_dir, vec![prof.clone()], vec![default_provider()])
            .with_skill_loader(Arc::clone(&loader))
            .with_watch(bad_watch);
        let err = create_agent_server(opts).err().expect("must fail validation");
        assert_eq!(err.status, 400);
        assert_eq!(err.code, "invalid-server-config");
        assert_eq!(err.details, Some(expected_details));
        assert!(
            !data_dir.exists(),
            "invalid watch config MUST NOT create data_dir or lock file"
        );
    }

    // SkillLoader MUST remain unbound after failed create_agent_server calls -> binds cleanly now!
    let min_dir = base.path().join("valid-min");
    let srv_min = create_agent_server(
        AgentServerOptions::new(&min_dir, vec![prof.clone()], vec![default_provider()])
            .with_skill_loader(Arc::clone(&loader))
            .with_watch(
                WatchServerOptions::new()
                    .with_max_queue_items(MIN_WATCH_QUEUE_ITEMS)
                    .with_max_queue_bytes(MIN_WATCH_QUEUE_BYTES)
                    .with_coalesce_deltas(false),
            ),
    )
    .unwrap();
    srv_min.close().await;
    loader.close().await;

    let max_dir = base.path().join("valid-max");
    let srv_max = create_agent_server(
        AgentServerOptions::new(&max_dir, vec![prof], vec![default_provider()]).with_watch(
            WatchServerOptions::new()
                .with_max_queue_items(MAX_CONFIGURED_WATCH_QUEUE_ITEMS)
                .with_max_queue_bytes(MAX_CONFIGURED_WATCH_QUEUE_BYTES)
                .with_coalesce_deltas(true),
        ),
    )
    .unwrap();
    srv_max.close().await;
}

// ============================================================================
// Scenario 3: WatchOptions validation matrix & 503 session-closed precedence
// ============================================================================
#[tokio::test]
async fn s03_watch_options_validation_matrix_and_session_closed_precedence() {
    let dir = tempfile::tempdir().unwrap();
    let prof = define_profile(ProfileOptions::new("main", "Test", "prov/fast")).unwrap();
    let srv = create_agent_server(AgentServerOptions::new(
        dir.path(),
        vec![prof],
        vec![default_provider()],
    ))
    .unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Every invalid WatchOptions MUST fail with 400 invalid-input BEFORE 404 conversation-not-found!
    let mut all_19_with_dup: Vec<String> = WATCH_EVENT_TYPES.iter().map(|s| (*s).to_owned()).collect();
    all_19_with_dup.push("delta".to_owned());

    let bad_cases = [
        (
            WatchOptions::new()
                .with_conversation_id("nonexistent-cid")
                .with_max_queue_items(0),
            json!({"field": "maxQueueItems", "min": 1, "max": 16_384}),
        ),
        (
            WatchOptions::new().with_max_queue_items(MAX_CONFIGURED_WATCH_QUEUE_ITEMS + 1),
            json!({"field": "maxQueueItems", "min": 1, "max": 16_384}),
        ),
        (
            WatchOptions::new().with_max_queue_bytes(MIN_WATCH_QUEUE_BYTES - 1),
            json!({"field": "maxQueueBytes", "min": 1_024, "max": 67_108_864}),
        ),
        (
            WatchOptions::new().with_max_queue_bytes(MAX_CONFIGURED_WATCH_QUEUE_BYTES + 1),
            json!({"field": "maxQueueBytes", "min": 1_024, "max": 67_108_864}),
        ),
        (
            WatchOptions::new()
                .with_include_types(["delta"])
                .with_exclude_types([] as [&str; 0]),
            json!({"field": "includeTypes", "reason": "mutually-exclusive-with-excludeTypes"}),
        ),
        (
            WatchOptions::new().with_include_types([] as [&str; 0]),
            json!({"field": "includeTypes", "reason": "empty"}),
        ),
        (
            WatchOptions::new().with_include_types(["delta", "bogus_event"]),
            json!({"field": "includeTypes", "eventType": "bogus_event"}),
        ),
        (
            WatchOptions::new().with_include_types(["DELTA"]),
            json!({"field": "includeTypes", "eventType": "DELTA"}),
        ),
        (
            WatchOptions::new().with_include_types(["delta "]),
            json!({"field": "includeTypes", "eventType": "delta "}),
        ),
        (
            WatchOptions::new().with_exclude_types(["unknown_kind"]),
            json!({"field": "excludeTypes", "eventType": "unknown_kind"}),
        ),
        (
            WatchOptions::new().with_exclude_types(all_19_with_dup),
            json!({"field": "excludeTypes", "reason": "excludes-all-types"}),
        ),
    ];

    for (bad_opts, expected_details) in bad_cases {
        let err = sess.watch_with(bad_opts).err().expect("must fail");
        assert_eq!(err.status, 400);
        assert_eq!(err.code, "invalid-input");
        assert_eq!(err.details, Some(expected_details));
    }

    // Valid edge options: "activity", duplicates, and empty exclude_types (without include_types).
    let w_act = sess
        .watch_with(WatchOptions::new().with_include_types(["activity", "activity", "snapshot"]))
        .unwrap();
    drop(w_act);
    let w_empty_exc = sess
        .watch_with(WatchOptions::new().with_exclude_types([] as [&str; 0]))
        .unwrap();
    drop(w_empty_exc);

    // Closed session MUST return 503 session-closed BEFORE 400 invalid-input!
    sess.close().await;
    let closed_err = sess
        .watch_with(WatchOptions::new().with_max_queue_items(0))
        .err()
        .expect("closed session must fail");
    assert_eq!(closed_err.status, 503);
    assert_eq!(closed_err.code, "session-closed");

    srv.close().await;
}

// ============================================================================
// Scenario 4: Uniform snapshot filtering + 404 conversation-not-found invariant
// ============================================================================
#[tokio::test]
async fn s04_uniform_snapshot_filtering_and_404_conversation_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let prof = define_profile(ProfileOptions::new("main", "Test", "prov/fast")).unwrap();
    let proto = MockProtocol::from_responses(vec![text_reply("hello-world")]);
    let mut opts = AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()]);
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Even when `snapshot` is excluded or omitted, unknown `conversation_id` MUST return 404!
    for bad_scope in [
        WatchOptions::new()
            .with_conversation_id("missing-conv")
            .with_exclude_types(["snapshot"]),
        WatchOptions::new()
            .with_conversation_id("missing-conv")
            .with_include_types(["turn_completed"]),
    ] {
        let err = sess.watch_with(bad_scope).err().expect("must return 404");
        assert_eq!(err.status, 404);
        assert_eq!(err.code, "conversation-not-found");
        assert_eq!(err.details, Some(json!({"conversationId": "missing-conv"})));
    }

    let mut w_default = sess.watch(None).unwrap();
    let mut w_no_snap = sess
        .watch_with(WatchOptions::new().with_exclude_types(["snapshot"]))
        .unwrap();
    let mut w_only_done = sess
        .watch_with(WatchOptions::new().with_include_types(["turn_completed"]))
        .unwrap();
    let mut w_only_snap = sess
        .watch_with(WatchOptions::new().with_include_types(["snapshot"]))
        .unwrap();

    // Frame-0 check BEFORE turn runs: w_default & w_only_snap have snapshot; w_no_snap & w_only_done have none.
    let snap_def = w_default.next().await.unwrap().unwrap();
    assert_eq!(snap_def["type"], json!("snapshot"));
    let snap_only = w_only_snap.next().await.unwrap().unwrap();
    assert_eq!(snap_only["type"], json!("snapshot"));
    assert!(
        tokio::time::timeout(Duration::from_millis(30), w_no_snap.next())
            .await
            .is_err(),
        "exclude_types: [snapshot] MUST NOT enqueue frame-0 snapshot"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(30), w_only_done.next())
            .await
            .is_err(),
        "include_types: [turn_completed] MUST NOT enqueue frame-0 snapshot"
    );

    sess.submit("hi", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let evs_no_snap: Vec<Value> = drain_watch_until_quiet(&mut w_no_snap, 80)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    assert!(!evs_no_snap.is_empty());
    assert!(evs_no_snap.iter().all(|e| e["type"] != json!("snapshot")));
    assert!(evs_no_snap.iter().any(|e| e["type"] == json!("turn_completed")));

    let evs_only_done: Vec<Value> = drain_watch_until_quiet(&mut w_only_done, 80)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(evs_only_done.len(), 1);
    assert_eq!(evs_only_done[0]["type"], json!("turn_completed"));
    assert_eq!(evs_only_done[0]["output"], json!("hello-world"));

    // w_only_snap receives zero events after snapshot.
    assert!(
        drain_watch_until_quiet(&mut w_only_snap, 50)
            .await
            .is_empty()
    );

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// Scenario 5: Multi-agent delta storm with exclude_types: ["delta"] + hadDelta preserved
// ============================================================================
#[tokio::test]
async fn s05_exclude_delta_multi_agent_burst_zero_slow_observer_and_had_delta_preserved() {
    let dir = tempfile::tempdir().unwrap();
    let mut prof_opts = ProfileOptions::new("main", "Fast streamer", "prov/fast");
    prof_opts.limits.model_retry = Some(
        ModelRetryOptions::new()
            .with_max_attempts(2)
            .with_initial_delay_ms(5)
            .with_max_delay_ms(20)
            .with_retry_on_mid_stream(true),
    );
    let prof = define_profile(prof_opts).unwrap();

    let failed_once = Arc::new(AtomicUsize::new(0));
    let failed_once_cb = Arc::clone(&failed_once);
    let proto = CustomStreamProtocol::new(move |_idx, req| {
        let prompt = user_prompt_from_request(&req);
        if prompt == "agent-retry" && failed_once_cb.fetch_add(1, Ordering::SeqCst) == 0 {
            let mut items: Vec<Result<Value>> = Vec::new();
            for i in 0..50 {
                items.push(Ok(json!({
                    "type": "delta",
                    "kind": "text",
                    "text": format!("part-{i}-"),
                })));
            }
            items.push(Ok(json!({
                "type": "usage",
                "usage": {"input": 25, "output": 12},
                "finalFields": ["input"],
            })));
            items.push(Err(Error::model("transport", true)
                .with_details(json!({"transport": {"source": "stream-read-exception"}}))));
            return Ok(Box::pin(futures_util::stream::iter(items)));
        }

        let mut items: Vec<Result<Value>> = Vec::new();
        for i in 0..320 {
            items.push(Ok(json!({
                "type": "delta",
                "kind": "text",
                "text": format!("tok{i} "),
            })));
        }
        items.push(Ok(json!({
            "type": "result",
            "text": format!("done:{prompt}"),
            "stop": "stop",
            "usage": {"input": 30, "output": 20},
            "finalFields": ["input", "output"],
        })));
        Ok(Box::pin(futures_util::stream::iter(items)))
    });

    let mut opts = AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()]);
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Create 3 child conversations (total 4 concurrent conversations -> > 1,300 delta chunks!).
    for cid in ["c1", "c2", "c3"] {
        let mut co = CreateConversationOptions::new("main");
        co.parent_id = Some("main".into());
        co.conversation_id = Some(cid.into());
        sess.conversations().create(co).await.unwrap();
    }

    // Background orchestrator subscribes with `exclude_types: ["delta"]` and tight `max_queue_items: 64`.
    let mut watch = sess
        .watch_with(
            WatchOptions::new()
                .with_exclude_types(["delta"])
                .with_max_queue_items(64),
        )
        .unwrap();

    // Launch all 4 conversations concurrently BEFORE reading watch (simulating slow consumer).
    sess.submit("agent-main", Some("main"), None).await.unwrap();
    sess.submit("agent-retry", Some("c1"), None).await.unwrap();
    sess.submit("agent-c2", Some("c2"), None).await.unwrap();
    sess.submit("agent-c3", Some("c3"), None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();

    let raw = drain_watch_until_quiet(&mut watch, 100).await;
    let events: Vec<Value> = raw
        .into_iter()
        .map(|r| r.expect("MUST NOT trigger 503 slow-observer when delta is excluded"))
        .collect();

    assert_eq!(events[0]["type"], json!("snapshot"));
    assert!(
        events.iter().all(|e| e["type"] != json!("delta")),
        "zero delta events allowed"
    );

    let retries: Vec<&Value> = events
        .iter()
        .filter(|e| e["type"] == json!("attempt_retry"))
        .collect();
    assert_eq!(retries.len(), 1);
    assert_eq!(retries[0]["conversationId"], json!("c1"));
    assert_eq!(retries[0]["failedAttempt"], json!(1));
    assert_eq!(retries[0]["nextAttempt"], json!(2));
    assert_eq!(
        retries[0]["hadDelta"],
        json!(true),
        "sampling.rs MUST preserve hadDelta=true even when zero observers subscribe to delta!"
    );

    let completed: Vec<&Value> = events
        .iter()
        .filter(|e| e["type"] == json!("turn_completed"))
        .collect();
    assert_eq!(completed.len(), 4);

    drop(watch);
    sess.close().await;
    srv.close().await;

    // Part B: ZERO observers at all + `retry_on_mid_stream = false` -> mid-stream error MUST NOT retry!
    let dir2 = tempfile::tempdir().unwrap();
    let mut prof2 = ProfileOptions::new("main", "No midstream retry", "prov/fast");
    prof2.limits.model_retry = Some(
        ModelRetryOptions::new()
            .with_max_attempts(3)
            .with_initial_delay_ms(5)
            .with_max_delay_ms(20)
            .with_retry_on_mid_stream(false),
    );
    let proto2 = CustomStreamProtocol::new(|_idx, _req| {
        let items: Vec<Result<Value>> = vec![
            Ok(json!({"type": "delta", "kind": "text", "text": "partial"})),
            Err(Error::model("transport", true)),
        ];
        Ok(Box::pin(futures_util::stream::iter(items)))
    });
    let mut opts2 = AgentServerOptions::new(
        dir2.path(),
        vec![define_profile(prof2).unwrap()],
        vec![default_provider()],
    );
    opts2.protocol = Some(Arc::clone(&proto2) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(opts2).unwrap();
    let sess2 = srv2
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    sess2.submit("fail-mid", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        proto2.call_count(),
        1,
        "retry_on_mid_stream=false MUST block retry even with 0 WatchStream subscribers"
    );
    assert_eq!(sess2.turns(None).unwrap()[0]["status"], json!("failed"));
    sess2.close().await;
    srv2.close().await;
}

// ============================================================================
// Scenario 6: Two-level config precedence & explicit `false` override
// ============================================================================
#[tokio::test]
async fn s06_two_level_config_precedence_and_explicit_false_override() {
    let dir = tempfile::tempdir().unwrap();
    let prof = define_profile(ProfileOptions::new("main", "Test", "prov/fast")).unwrap();
    let proto = CustomStreamProtocol::new(|_idx, _req| {
        let mut items: Vec<Result<Value>> = (0..200)
            .map(|i| Ok(json!({"type": "delta", "kind": "text", "text": format!("x{i};")})))
            .collect();
        items.push(Ok(json!({
            "type": "result",
            "text": "final",
            "stop": "stop",
            "usage": {"input": 10, "output": 5},
            "finalFields": ["input", "output"],
        })));
        Ok(Box::pin(futures_util::stream::iter(items)))
    });

    let mut opts = AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()])
        .with_watch(
            WatchServerOptions::new()
                .with_max_queue_items(256)
                .with_max_queue_bytes(2_097_152)
                .with_coalesce_deltas(true),
        );
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // 1. Default `session.watch(None)` inherits server defaults (`coalesce_deltas = true`, `256` items).
    let mut sub_default = sess.watch(None).unwrap();
    // 2. Explicit `coalesce_deltas = false` overrides server `true` (and small `max_queue_items = 10` forces overflow).
    let mut sub_false = sess
        .watch_with(
            WatchOptions::new()
                .with_coalesce_deltas(false)
                .with_max_queue_items(10),
        )
        .unwrap();
    // 3. Partial override (`max_queue_items = 20`, omitting `coalesce_deltas`) inherits server `coalesce_deltas = true`.
    let mut sub_inherit = sess
        .watch_with(WatchOptions::new().with_max_queue_items(20))
        .unwrap();

    // Read snapshots first so lastCommitSeq is deterministic.
    let snap_seq = sub_default.next().await.unwrap().unwrap()["commitSeq"]
        .as_u64()
        .unwrap();
    assert_eq!(
        sub_false.next().await.unwrap().unwrap()["commitSeq"].as_u64(),
        Some(snap_seq)
    );
    assert_eq!(
        sub_inherit.next().await.unwrap().unwrap()["commitSeq"].as_u64(),
        Some(snap_seq)
    );

    sess.submit("burst", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let expected_text: String = (0..200).map(|i| format!("x{i};")).collect();

    // sub_default: coalesced, zero overflow, lossless text!
    let evs_def: Vec<Value> = drain_watch_until_quiet(&mut sub_default, 80)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    let deltas_def: Vec<&Value> = evs_def
        .iter()
        .filter(|e| e["type"] == json!("delta"))
        .collect();
    assert_eq!(deltas_def.len(), 1, "200 deltas must coalesce into 1 slot");
    assert_eq!(deltas_def[0]["text"], json!(expected_text));
    assert_eq!(deltas_def[0]["sequence"], json!(200));

    // sub_false: explicit false overrides server true -> overflows!
    let err_false = sub_false
        .next()
        .await
        .unwrap()
        .expect_err("explicit coalesce_deltas=false with max_queue_items=10 MUST overflow");
    assert_eq!(err_false.code, "slow-observer");
    assert_eq!(err_false.status, 503);
    assert_eq!(err_false.details.unwrap()["lastCommitSeq"], json!(snap_seq));
    assert!(sub_false.next().await.is_none());

    // sub_inherit: inherited server coalesce_deltas=true despite max_queue_items=20 -> zero overflow!
    let evs_inh: Vec<Value> = drain_watch_until_quiet(&mut sub_inherit, 80)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    let deltas_inh: Vec<&Value> = evs_inh
        .iter()
        .filter(|e| e["type"] == json!("delta"))
        .collect();
    assert_eq!(deltas_inh.len(), 1);
    assert_eq!(deltas_inh[0]["text"], json!(expected_text));

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// Scenario 7: ConversationHandle::watch & ConversationHandle::watch_with scoping
// ============================================================================
#[tokio::test]
async fn s07_conversation_handle_watch_and_watch_with_scoping() {
    let dir = tempfile::tempdir().unwrap();
    let prof = define_profile(ProfileOptions::new("main", "Test", "prov/fast")).unwrap();
    let proto = MockProtocol::from_fn(|req| {
        let p = user_prompt_from_request(&req);
        Ok(text_reply(&format!("reply:{p}")))
    });
    let mut opts = AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()]);
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut co = CreateConversationOptions::new("main");
    co.parent_id = Some("main".into());
    co.conversation_id = Some("child-1".into());
    let child = sess.conversations().create(co).await.unwrap();

    let mut w_child_default = child.watch().unwrap();
    // Passing a different conversation_id ("main") to ConversationHandle::watch_with MUST still lock scope to child-1!
    let mut w_child_filtered = child
        .watch_with(
            WatchOptions::new()
                .with_conversation_id("main")
                .with_exclude_types(["delta"]),
        )
        .unwrap();

    let snap = w_child_default.next().await.unwrap().unwrap();
    assert_eq!(snap["type"], json!("snapshot"));
    let snap_cids: Vec<&str> = snap["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|c| c["conversationId"].as_str())
        .collect();
    assert_eq!(snap_cids, vec!["child-1"]);

    sess.submit("for-root", Some("main"), None).await.unwrap();
    child.submit("for-child", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let evs_default: Vec<Value> = drain_watch_until_quiet(&mut w_child_default, 80)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    assert!(!evs_default.is_empty());
    assert!(
        evs_default
            .iter()
            .all(|e| e["conversationId"].as_str() == Some("child-1")),
        "ConversationHandle::watch MUST deliver ONLY child-1 events: {evs_default:?}"
    );
    assert!(evs_default.iter().any(|e| e["type"] == json!("delta")));

    let evs_filtered: Vec<Value> = drain_watch_until_quiet(&mut w_child_filtered, 80)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    assert_eq!(evs_filtered[0]["type"], json!("snapshot"));
    assert!(
        evs_filtered[1..]
            .iter()
            .all(|e| e["conversationId"].as_str() == Some("child-1") && e["type"] != json!("delta")),
        "ConversationHandle::watch_with MUST stay scoped to child-1 and exclude delta"
    );
    assert!(
        evs_filtered
            .iter()
            .any(|e| e["type"] == json!("turn_completed") && e["output"] == json!("reply:for-child"))
    );

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// Scenario 8: 4-conversation interleaved coalesceDeltas lossless & causal order
// ============================================================================
#[tokio::test]
async fn s08_interleaved_4_conversations_coalesce_deltas_lossless_and_causal_order() {
    let dir = tempfile::tempdir().unwrap();
    let mut prof_opts = ProfileOptions::new("main", "Interleaved", "prov/fast");
    prof_opts.limits.model_retry = Some(
        ModelRetryOptions::new()
            .with_max_attempts(2)
            .with_initial_delay_ms(5)
            .with_max_delay_ms(20)
            .with_retry_on_mid_stream(true),
    );
    let prof = define_profile(prof_opts).unwrap();

    let retry_attempt = Arc::new(AtomicUsize::new(0));
    let retry_cb = Arc::clone(&retry_attempt);
    let expected_reasoning: Arc<Mutex<HashMap<(String, u64), String>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let expected_text: Arc<Mutex<HashMap<(String, u64), String>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let exp_r = Arc::clone(&expected_reasoning);
    let exp_t = Arc::clone(&expected_text);

    let proto = CustomStreamProtocol::new(move |_idx, req| {
        let tag = user_prompt_from_request(&req);
        if tag == "c1" && retry_cb.fetch_add(1, Ordering::SeqCst) == 0 {
            let mut items: Vec<Result<Value>> = Vec::new();
            let mut r_acc = String::new();
            let mut t_acc = String::new();
            for i in 0..25 {
                let s = format!("r1-{i} ");
                r_acc.push_str(&s);
                items.push(Ok(json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": s})));
            }
            for i in 0..25 {
                let s = format!("t1-\"{i}\"\\n");
                t_acc.push_str(&s);
                items.push(Ok(json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": s})));
            }
            exp_r.lock().unwrap().insert((tag.clone(), 1), r_acc);
            exp_t.lock().unwrap().insert((tag.clone(), 1), t_acc);
            items.push(Ok(json!({
                "type": "usage",
                "usage": {"input": 15, "output": 8},
                "finalFields": ["input"],
            })));
            items.push(Err(Error::model("transport", true)));
            return Ok(Box::pin(futures_util::stream::iter(items)));
        }

        let attempt = if tag == "c1" { 2u64 } else { 1u64 };
        let mut items: Vec<Result<Value>> = Vec::new();
        let mut r_acc = String::new();
        let mut t_acc = String::new();
        for i in 0..60 {
            let s = format!("{tag}-think-{i}-中文");
            r_acc.push_str(&s);
            items.push(Ok(json!({"type": "delta", "kind": "reasoning", "blockIndex": 0, "text": s})));
        }
        for i in 0..60 {
            let s = format!("{tag}-ans-{i}-\"ok\"\\🎉\n");
            t_acc.push_str(&s);
            items.push(Ok(json!({"type": "delta", "kind": "text", "blockIndex": 1, "text": s})));
        }
        exp_r.lock().unwrap().insert((tag.clone(), attempt), r_acc);
        exp_t.lock().unwrap().insert((tag.clone(), attempt), t_acc.clone());
        items.push(Ok(json!({
            "type": "result",
            "text": t_acc,
            "stop": "stop",
            "usage": {"input": 40, "output": 30},
            "finalFields": ["input", "output"],
        })));
        Ok(Box::pin(futures_util::stream::iter(items)))
    });

    let mut opts = AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()]);
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    for cid in ["c1", "c2", "c3"] {
        let mut co = CreateConversationOptions::new("main");
        co.parent_id = Some("main".into());
        co.conversation_id = Some(cid.into());
        sess.conversations().create(co).await.unwrap();
    }

    // 4 conversations produce > 530 uncoalesced delta chunks total, yet coalesced queue stays well under 48 items!
    let mut watch = sess
        .watch_with(
            WatchOptions::new()
                .with_max_queue_items(48)
                .with_coalesce_deltas(true),
        )
        .unwrap();

    for cid in ["main", "c1", "c2", "c3"] {
        sess.submit(cid, Some(cid), None).await.unwrap();
    }
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();

    let events: Vec<Value> = drain_watch_until_quiet(&mut watch, 100)
        .await
        .into_iter()
        .map(|r| r.expect("4-conversation coalesced burst MUST NOT overflow"))
        .collect();

    // Group events by conversationId and verify lossless text & causal ordering!
    let mut got_reasoning: BTreeMap<(String, u64), String> = BTreeMap::new();
    let mut got_text: BTreeMap<(String, u64), String> = BTreeMap::new();
    let mut last_seq: HashMap<(String, u64), u64> = HashMap::new();
    let mut c1_timeline: Vec<String> = Vec::new();

    for ev in &events {
        let ty = ev["type"].as_str().unwrap();
        let cid = ev["conversationId"].as_str().unwrap_or("");
        if ty == "delta" {
            let att = ev["attempt"].as_u64().unwrap();
            let kind = ev["kind"].as_str().unwrap();
            let seq = ev["sequence"].as_u64().unwrap();
            let prev = last_seq.insert((cid.to_owned(), att), seq).unwrap_or(0);
            assert!(seq > prev, "delta sequence must strictly advance for {cid} att={att}");
            match kind {
                "reasoning" => {
                    assert_eq!(ev["blockIndex"], json!(0));
                    got_reasoning
                        .entry((cid.to_owned(), att))
                        .or_default()
                        .push_str(ev["text"].as_str().unwrap());
                }
                "text" => {
                    assert_eq!(ev["blockIndex"], json!(1));
                    got_text
                        .entry((cid.to_owned(), att))
                        .or_default()
                        .push_str(ev["text"].as_str().unwrap());
                }
                other => panic!("unexpected delta kind {other}"),
            }
            if cid == "c1" {
                c1_timeline.push(format!("delta:{att}:{kind}"));
            }
        } else if cid == "c1" {
            match ty {
                "usage" => c1_timeline.push(format!(
                    "usage:{}:{}",
                    ev["attempt"].as_u64().unwrap(),
                    ev["status"].as_str().unwrap()
                )),
                "attempt_retry" => c1_timeline.push("attempt_retry".to_owned()),
                "turn_completed" => c1_timeline.push("turn_completed".to_owned()),
                _ => {}
            }
        }
    }

    // Verify byte-for-byte lossless reassembly for ALL conversations & attempts!
    for (k, exp) in expected_reasoning.lock().unwrap().iter() {
        assert_eq!(
            got_reasoning.get(k),
            Some(exp),
            "reasoning mismatch for {k:?}"
        );
    }
    for (k, exp) in expected_text.lock().unwrap().iter() {
        assert_eq!(got_text.get(k), Some(exp), "text mismatch for {k:?}");
    }

    // Verify strict causal order on c1:
    // delta(1,reasoning) < delta(1,text) < usage(1,failed) < attempt_retry < delta(2,reasoning) < delta(2,text) < usage(2,succeeded) < turn_completed
    let pos = |label: &str| {
        c1_timeline
            .iter()
            .position(|x| x == label)
            .unwrap_or_else(|| panic!("missing {label} in {c1_timeline:?}"))
    };
    assert!(pos("delta:1:reasoning") < pos("delta:1:text"));
    assert!(pos("delta:1:text") < pos("usage:1:failed"));
    assert!(pos("usage:1:failed") < pos("attempt_retry"));
    assert!(pos("attempt_retry") < pos("delta:2:reasoning"));
    assert!(pos("delta:2:reasoning") < pos("delta:2:text"));
    assert!(pos("delta:2:text") < pos("usage:2:succeeded"));
    assert!(pos("usage:2:succeeded") < pos("turn_completed"));

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// Scenario 9: Coalesced delta byte overflow with exact lastCommitSeq
// ============================================================================
#[tokio::test]
async fn s09_coalesce_deltas_byte_overflow_pre_mutation_and_exact_last_commit_seq() {
    let dir = tempfile::tempdir().unwrap();
    let prof = define_profile(ProfileOptions::new("main", "Test", "prov/fast")).unwrap();
    let proto = CustomStreamProtocol::new(|_idx, _req| {
        let mut items: Vec<Result<Value>> = (0..30)
            .map(|_| {
                Ok(json!({
                    "type": "delta",
                    "kind": "text",
                    "text": format!("中文\"{}\"\n", "a".repeat(80)),
                }))
            })
            .collect();
        items.push(Ok(json!({
            "type": "result",
            "text": "done",
            "stop": "stop",
            "usage": {"input": 10, "output": 5},
            "finalFields": ["input", "output"],
        })));
        Ok(Box::pin(futures_util::stream::iter(items)))
    });

    let mut opts = AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()]);
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut watch = sess
        .watch_with(
            WatchOptions::new()
                .with_max_queue_items(64)
                .with_max_queue_bytes(MIN_WATCH_QUEUE_BYTES)
                .with_coalesce_deltas(true),
        )
        .unwrap();

    // Read snapshot first so lastCommitSeq advances to snap_seq and queued_bytes resets to 0.
    let snap = watch.next().await.unwrap().unwrap();
    assert_eq!(snap["type"], json!("snapshot"));
    let snap_seq = snap["commitSeq"].as_u64().unwrap();
    assert!(snap_seq >= 1);

    sess.submit("trigger byte cap", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let err = watch
        .next()
        .await
        .unwrap()
        .expect_err("coalesced deltas exceeding 1024 B MUST trip slow-observer");
    assert_eq!(err.code, "slow-observer");
    assert_eq!(err.status, 503);
    assert_eq!(
        err.details,
        Some(json!({"constraint": "observation", "lastCommitSeq": snap_seq}))
    );
    assert!(watch.next().await.is_none());

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// Scenario 10: Frame-0 oversized snapshot unconditional enqueue + strict bytes
// ============================================================================
#[tokio::test]
async fn s10_frame0_oversized_snapshot_unconditional_enqueue_and_strict_subsequent_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let prof = define_profile(ProfileOptions::new("main", "Test", "prov/fast")).unwrap();
    let proto = MockProtocol::from_responses(vec![text_reply("ok")]);
    let mut opts = AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()]);
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Create 10 child conversations so frame-0 snapshot JSON strictly exceeds 1_024 bytes.
    for i in 0..10 {
        let mut co = CreateConversationOptions::new("main");
        co.parent_id = Some("main".into());
        co.conversation_id = Some(format!("conversation-padding-{i:02}-long-identifier"));
        sess.conversations().create(co).await.unwrap();
    }

    // Sub A: reads oversized snapshot immediately -> succeeds, then subsequent small events succeed!
    let mut sub_a = sess
        .watch_with(
            WatchOptions::new()
                .with_include_types(["snapshot", "turn_completed"])
                .with_max_queue_bytes(MIN_WATCH_QUEUE_BYTES),
        )
        .unwrap();
    // Sub B: does NOT read oversized snapshot before turn -> overflows on first post-snapshot event with lastCommitSeq == 0!
    let mut sub_b = sess
        .watch_with(
            WatchOptions::new()
                .with_include_types(["snapshot", "turn_completed"])
                .with_max_queue_bytes(MIN_WATCH_QUEUE_BYTES),
        )
        .unwrap();

    let snap_a = sub_a.next().await.unwrap().unwrap();
    assert_eq!(snap_a["type"], json!("snapshot"));
    assert!(
        snap_a.to_string().len() > MIN_WATCH_QUEUE_BYTES,
        "snapshot must exceed 1024 B to exercise oversized frame-0 rule"
    );

    sess.submit("small turn", Some("main"), None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Sub A receives turn_completed cleanly because snapshot was already popped!
    let done_a = sub_a.next().await.unwrap().unwrap();
    assert_eq!(done_a["type"], json!("turn_completed"));
    assert_eq!(done_a["output"], json!("ok"));

    // Sub B still had oversized snapshot in queue -> turn_completed pushed queued_bytes > 1024 -> slow-observer(lastCommitSeq: 0)!
    let err_b = sub_b
        .next()
        .await
        .unwrap()
        .expect_err("unread oversized snapshot + next event MUST trip slow-observer");
    assert_eq!(err_b.code, "slow-observer");
    assert_eq!(err_b.status, 503);
    assert_eq!(
        err_b.details,
        Some(json!({"constraint": "observation", "lastCommitSeq": 0}))
    );
    assert!(sub_b.next().await.is_none());

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// Scenario 11: Uniform lastCommitSeq invariance + reconnect recovery
// ============================================================================
#[tokio::test]
async fn s11_uniform_last_commit_seq_unread_and_filtered_events_never_advance() {
    let dir = tempfile::tempdir().unwrap();
    let prof = define_profile(ProfileOptions::new("main", "Test", "prov/fast")).unwrap();
    let proto = CustomStreamProtocol::new(|_idx, _req| {
        let mut items: Vec<Result<Value>> = (0..6)
            .map(|i| Ok(json!({"type": "delta", "kind": "text", "text": format!("c{i}")})))
            .collect();
        items.push(Ok(json!({
            "type": "result",
            "text": "ok",
            "stop": "stop",
            "usage": {"input": 10, "output": 5},
            "finalFields": ["input", "output"],
        })));
        Ok(Box::pin(futures_util::stream::iter(items)))
    });
    let mut opts = AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()]);
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Sub A reads snapshot (S0), then leaves turn_started (S1) UNREAD and filters out usage/turn_completed.
    let mut sub_a = sess
        .watch_with(
            WatchOptions::new()
                .with_include_types(["snapshot", "turn_started", "delta"])
                .with_max_queue_items(2)
                .with_coalesce_deltas(false),
        )
        .unwrap();
    let s0 = sub_a.next().await.unwrap().unwrap()["commitSeq"]
        .as_u64()
        .unwrap();

    // Sub B subscribes ONLY to delta (no snapshot, no commitSeq-bearing events ever delivered).
    let mut sub_b = sess
        .watch_with(
            WatchOptions::new()
                .with_include_types(["delta"])
                .with_max_queue_items(2)
                .with_coalesce_deltas(false),
        )
        .unwrap();

    sess.submit("go", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let err_a = sub_a.next().await.unwrap().unwrap_err();
    assert_eq!(err_a.code, "slow-observer");
    assert_eq!(
        err_a.details,
        Some(json!({"constraint": "observation", "lastCommitSeq": s0})),
        "unread turn_started and filtered committed events MUST NOT advance lastCommitSeq"
    );

    let err_b = sub_b.next().await.unwrap().unwrap_err();
    assert_eq!(err_b.code, "slow-observer");
    assert_eq!(
        err_b.details,
        Some(json!({"constraint": "observation", "lastCommitSeq": 0})),
        "delta-only stream MUST keep lastCommitSeq == 0"
    );

    // Reconnecting after slow-observer immediately receives up-to-date snapshot (> s0).
    let mut reconnected = sess.watch(None).unwrap();
    let fresh_snap = reconnected.next().await.unwrap().unwrap();
    assert_eq!(fresh_snap["type"], json!("snapshot"));
    assert!(fresh_snap["commitSeq"].as_u64().unwrap() > s0);

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// Scenario 12: Coalescing before maxQueueItems=1 + subscriber isolation
// ============================================================================
#[tokio::test]
async fn s12_coalesce_item_limit_one_and_dynamic_subscribe_drop_refcount_isolation() {
    let dir = tempfile::tempdir().unwrap();
    let prof = define_profile(ProfileOptions::new("main", "Test", "prov/fast")).unwrap();
    let proto = CustomStreamProtocol::new(|_idx, _req| {
        let mut items: Vec<Result<Value>> = (0..50)
            .map(|i| Ok(json!({"type": "delta", "kind": "text", "text": format!("{i},")})))
            .collect();
        items.push(Ok(json!({
            "type": "result",
            "text": "ok",
            "stop": "stop",
            "usage": {"input": 10, "output": 5},
            "finalFields": ["input", "output"],
        })));
        Ok(Box::pin(futures_util::stream::iter(items)))
    });
    let mut opts = AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()]);
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Sub A: max_queue_items == 1, coalesce_deltas == true -> 50 matching deltas MUST fit in 1 slot!
    let mut sub_a = sess
        .watch_with(
            WatchOptions::new()
                .with_include_types(["delta"])
                .with_max_queue_items(1)
                .with_coalesce_deltas(true),
        )
        .unwrap();
    // Sub B: max_queue_items == 1, coalesce_deltas == false -> overflows on chunk 2!
    let mut sub_b = sess
        .watch_with(
            WatchOptions::new()
                .with_include_types(["delta"])
                .with_max_queue_items(1)
                .with_coalesce_deltas(false),
        )
        .unwrap();

    sess.submit("turn 1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let err_b = sub_b.next().await.unwrap().unwrap_err();
    assert_eq!(err_b.code, "slow-observer");
    drop(sub_b);

    // Sub A survived cleanly and receives all 50 chunks coalesced into 1 item!
    let expected: String = (0..50).map(|i| format!("{i},")).collect();
    let ev_a = sub_a.next().await.unwrap().unwrap();
    assert_eq!(ev_a["type"], json!("delta"));
    assert_eq!(ev_a["text"], json!(expected));
    assert_eq!(ev_a["sequence"], json!(50));

    // Dropping overflowed Sub B MUST NOT break active_type_mask for Sub A on Turn 2!
    sess.submit("turn 2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let ev_a2 = sub_a.next().await.unwrap().unwrap();
    assert_eq!(ev_a2["type"], json!("delta"));
    assert_eq!(ev_a2["text"], json!(expected));

    // Session close terminates Sub A cleanly with None.
    sess.close().await;
    assert!(sub_a.next().await.is_none());
    srv.close().await;
}

// ============================================================================
// Scenario 13: Zero persistence, implementationHash v7 & update_surface invariance
// ============================================================================
#[tokio::test]
async fn s13_zero_persistence_implementation_hash_v7_and_update_surface_invariance() {
    assert_eq!(SESSION_SCHEMA_VERSION, 7);
    let dir = tempfile::tempdir().unwrap();
    let prof = define_profile(ProfileOptions::new("main", "Test", "prov/fast")).unwrap();

    let mut opts1 = AgentServerOptions::new(dir.path(), vec![prof.clone()], vec![default_provider()]);
    opts1.protocol = Some(MockProtocol::from_responses(vec![text_reply("turn-1")]));
    let srv1 = create_agent_server(opts1).unwrap();
    let mut create_opts = CreateSessionOptions::new("main");
    create_opts.session_id = Some("s-v12-hash".into());
    let sess1 = srv1.create_session(create_opts).await.unwrap();
    sess1.submit("hello", None, None).await.unwrap();
    sess1.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let info1 = sess1.implementation_info().unwrap();
    assert_eq!(info1["compatible"], json!(true));
    let bound1 = info1["boundHash"].as_str().unwrap().to_owned();
    let avail1 = info1["availableHash"].as_str().unwrap().to_owned();
    sess1.close().await;
    srv1.close().await;

    // Reopen under Server 2 with completely different WatchServerOptions.
    let proto2 = CustomStreamProtocol::new(|_idx, _req| {
        let mut items: Vec<Result<Value>> = (0..20)
            .map(|i| Ok(json!({"type": "delta", "kind": "text", "text": format!("w{i} ")})))
            .collect();
        items.push(Ok(json!({
            "type": "result",
            "text": "turn-2",
            "stop": "stop",
            "usage": {"input": 10, "output": 5},
            "finalFields": ["input", "output"],
        })));
        Ok(Box::pin(futures_util::stream::iter(items)))
    });
    let mut opts2 = AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()])
        .with_watch(
            WatchServerOptions::new()
                .with_max_queue_items(4_096)
                .with_max_queue_bytes(16_777_216)
                .with_coalesce_deltas(true),
        );
    opts2.protocol = Some(proto2);
    let srv2 = create_agent_server(opts2).unwrap();
    let sess2 = srv2.open_session("s-v12-hash").await.unwrap();

    let info2 = sess2.implementation_info().unwrap();
    assert_eq!(info2["compatible"], json!(true));
    assert_eq!(info2["boundHash"].as_str(), Some(bound1.as_str()));
    assert_eq!(info2["availableHash"].as_str(), Some(avail1.as_str()));

    // Verify journal.jsonl contains zero watch config persistence keys.
    let journal_text =
        std::fs::read_to_string(dir.path().join("sessions/s-v12-hash/journal.jsonl")).unwrap();
    assert!(!journal_text.contains("coalesceDeltas"));
    assert!(!journal_text.contains("maxQueueItems"));
    assert!(!journal_text.contains("maxQueueBytes"));

    // update_surface MUST NOT alter Server 2's watch defaults.
    let upd = srv2
        .update_surface(UpdateSurfacePatch::new().with_workspace_instructions(Some("updated".into())))
        .await
        .unwrap();
    assert!(upd.changed);
    upd.retired.await;

    // Newly opened default watch still inherits Server 2's `coalesce_deltas: true`!
    let mut w = sess2.watch(None).unwrap();
    let _snap = w.next().await.unwrap().unwrap();
    sess2.submit("check-watch-after-surface", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let evs: Vec<Value> = drain_watch_until_quiet(&mut w, 80)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    let deltas: Vec<&Value> = evs.iter().filter(|e| e["type"] == json!("delta")).collect();
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0]["sequence"], json!(20));

    sess2.close().await;
    srv2.close().await;
}

// ============================================================================
// Scenario 14: Canonical 19-type filter parity (activity, tools_changed, skills_changed, conversation_binding)
// ============================================================================
#[tokio::test]
async fn s14_activity_and_canonical_types_filter_parity_tools_skills_binding() {
    let dir = tempfile::tempdir().unwrap();
    let mut prof_opts = ProfileOptions::new("main", "Dynamic", "prov/fast");
    prof_opts.models.allowed = Some(vec!["prov/fast".into(), "prov/smart".into()]);
    let mut kn = KnowledgeOptions::new();
    kn.allowed_skills = vec!["ops/*".into()];
    prof_opts.knowledge = Some(kn);
    prof_opts.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Dynamic,
        groups: vec!["mcp:*".into()],
        dynamic_delivery: ToolDelivery::Deferred,
        discovery: ToolDiscoveryMode::Always,
    });
    let prof = define_profile(prof_opts).unwrap();

    let mut opts = AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()]);
    opts.protocol = Some(MockProtocol::from_responses(vec![text_reply("ok")]));
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    let mut w = sess
        .watch_with(WatchOptions::new().with_include_types([
            "activity",
            "tools_changed",
            "skills_changed",
            "conversation_binding",
        ]))
        .unwrap();

    // 1. Trigger `tools_changed` + `skills_changed` via update_surface
    let ping_tool = define_tool(
        ToolOptions::new(
            "gh_ping",
            "Ping",
            json!({"type": "object", "properties": {}}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
        )
        .with_kind("mcp"),
    )
    .unwrap();
    let upd = srv
        .update_surface(
            UpdateSurfacePatch::new()
                .with_tool_group("mcp:github", ToolGroupUpdate::new(vec![ping_tool]))
                .with_skills(vec![SkillDefinition::new(
                    "ops/triage",
                    "Triage skill",
                    "Check logs.",
                )]),
        )
        .await
        .unwrap();
    assert!(upd.changed);
    upd.retired.await;

    // 2. Trigger `conversation_binding` via configure()
    sess.conversations()
        .configure(
            "main",
            ConversationConfigurePatch::new()
                .with_model("prov/smart")
                .with_effort("high"),
        )
        .await
        .unwrap();

    // 3. Run a turn whose `turn_started`/`delta`/`usage`/`turn_completed` MUST be filtered out!
    sess.submit("filtered turn", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let evs: Vec<Value> = drain_watch_until_quiet(&mut w, 80)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect();
    let types: Vec<&str> = evs.iter().filter_map(|e| e["type"].as_str()).collect();
    assert!(types.contains(&"tools_changed"), "expected tools_changed in {types:?}");
    assert!(types.contains(&"skills_changed"), "expected skills_changed in {types:?}");
    assert!(
        types.contains(&"conversation_binding"),
        "expected conversation_binding in {types:?}"
    );
    assert!(
        types.iter().all(|t| matches!(
            *t,
            "activity" | "tools_changed" | "skills_changed" | "conversation_binding"
        )),
        "unexpected unsubscribed event type leaked: {types:?}"
    );

    sess.close().await;
    srv.close().await;
}
