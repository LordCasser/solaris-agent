#!/usr/bin/env python3
"""Verify that the packaged ``solaris-agent`` Rust crate is self-contained and consumable out-of-tree.

Runs ``cargo package --locked --allow-dirty`` into an isolated temporary ``CARGO_TARGET_DIR``,
checks the ``Cargo.toml`` include whitelist (including all 8 embedded prompt markdown files),
validates Cargo metadata and LICENSE byte equality, and builds + runs an out-of-tree consumer
crate exercising Layers 1–5 strictly through the public ``solaris_agent`` crate root exports.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path, PurePosixPath

CRATE_ROOT = Path(__file__).resolve().parent.parent
EXPECTED_REPOSITORY = "https://github.com/LordCasser/solaris-agent"
CARGO_ADDED = {".cargo_vcs_info.json", "Cargo.toml.orig"}
ALLOWED_TOP = {"src", "tests", "README.md", "Cargo.toml", "Cargo.lock", "LICENSE"} | CARGO_ADDED
REQUIRED_ENTRIES = (
    "Cargo.toml",
    "Cargo.lock",
    "README.md",
    "LICENSE",
    "src/lib.rs",
    "src/llm/estimate.rs",
    "src/llm/projection.rs",
    "src/llm/proxy.rs",
    "src/llm/sse.rs",
    "src/llm/usage.rs",
    "src/llm/wire.rs",
    "src/util/json.rs",
    "src/definitions/skill.rs",
    "src/records/delegation.rs",
    "src/records/runtime_event.rs",
    "src/records/summary.rs",
    "src/runtime/collaboration/configure.rs",
    "src/runtime/collaboration/delegate.rs",
    "src/runtime/collaboration/settlement.rs",
    "src/runtime/execution/recovery/mod.rs",
    "src/runtime/model_error_policy.rs",
    "src/observation/indexed/mod.rs",
    "src/server/options.rs",
    "src/server/readonly.rs",
    "src/session/directive/resume.rs",
    "src/session/inspector.rs",
    "src/session/registry/mod.rs",
    "src/storage/journal/meta_index.rs",
    "src/storage/journal/queries.rs",
    "src/surface/binding_fallback.rs",
    "src/surface/skill_loader.rs",
    "src/surface/skill_parser.rs",
    "src/surface/snapshot.rs",
    "src/storage/layout.rs",
    "src/runtime/prompts/compaction/selective-plan.md",
    "src/runtime/prompts/foundation/baseline.md",
    "src/runtime/prompts/foundation/guard.md",
    "src/runtime/prompts/interaction/ask-user.md",
    "src/runtime/prompts/runtime/delegation.md",
    "src/runtime/prompts/runtime/submit-output.md",
    "src/runtime/prompts/runtime/task-board.md",
    "src/runtime/prompts/scheduling/base.md",
    "tests/layer_1_conversation_core.rs",
    "tests/crash_recovery_sigkill.rs",
    "tests/v0_6_0_settle_gate_task_board_and_fork.rs",
    "tests/v0_7_0_storage_layout_and_session_locks.rs",
    "tests/v0_8_0_dynamic_host_surface_and_tool_pool.rs",
    "tests/v0_9_0_agent_skills_and_spawn_resolution.rs",
    "tests/v0_10_0_lazy_open_and_indexed_reads.rs",
    "tests/v0_11_0_live_skill_loader_metadata_and_trajectory_reads.rs",
    "tests/v0_11_1_openai_responses_reasoning_and_synthetic.rs",
    "tests/v0_12_0_observation_watch_and_followup.rs",
    "tests/v0_13_0_model_retry_and_transport_diagnostics.rs",
    "tests/v0_14_0_multi_protocol_provider_overrides.rs",
    "tests/v0_15_0_tool_args_and_context_output_limits.rs",
    "tests/v0_16_0_tolerant_sse_streaming_and_diagnostics.rs",
    "tests/v0_17_0_wire_projection.rs",
    "tests/v0_17_0_conversation_close_and_collaboration.rs",
    "tests/v0_18_0_model_lifecycle_and_configure.rs",
    "tests/v0_18_0_cross_protocol_and_route_handoff.rs",
    "tests/v0_18_0_compaction_calibration_and_surface_gate.rs",
    "tests/v0_19_0_schema_v7_events_and_delegated_turns.rs",
    "tests/v0_19_0_pillar4_model_defaults_fallback_and_hardening.rs",
    "tests/v0_19_0_review_fixes.rs",
    "tests/v0_20_0_pre_1_0_api_freeze.rs",
    "tests/v1_0_0_review_regressions.rs",
    "tests/v1_1_0_upstream_error_diagnostics.rs",
    "tests/v1_2_0_watch_decoupling_and_config.rs",
    "tests/v1_4_0_unified_model_error_handling.rs",
    "tests/v1_5_0_cancelled_turn_partial_output.rs",
    "tests/v2_0_0_recall_spine_and_pagination.rs",
)
FORBIDDEN_TOP = {
    "target": "build artifacts",
    "AGENTS.md": "repository root instructions",
    "docs": "repository docs",
    "openspec": "repository specs",
    "examples": "reference HTTP delivery layer",
    "scripts": "packaging script",
    "python": "other language package",
    "typescript": "other language package",
}
FORBIDDEN_COMPONENTS = {"target", "node_modules", ".git", ".DS_Store"}
TIMEOUT_SECONDS = 1800

CONSUMER_MANIFEST = """\
[package]
name = "solaris-package-consumer"
version = "0.0.0"
edition = "2024"

[workspace]

[dependencies]
solaris-agent = {{ path = "{crate}" }}
{extra_deps}
[dev-dependencies]
async-trait = "0.1"
futures-util = "0.3"
serde_json = {serde_json_spec}
tempfile = "3"
tokio = {{ version = "1", features = ["macros", "rt-multi-thread", "time"] }}

[profile.dev]
debug = 0
"""

CONSUMER_LIBRS = "//! Out-of-tree package consumer crate.\n"

CONSUMER_TEST = r'''
//! Out-of-tree package consumer verification using ONLY public `solaris_agent` crate root exports.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, ArtifactKind, ArtifactSlice, ArtifactSource, ArtifactSourceKind,
    BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES, BindingFallbackContext, BindingFallbackDecision,
    BindingFallbackFn, BindingFallbackPhase, BindingFallbackPolicy, BindingFallbackReason,
    BranchSummary, CompactOptions, CompactionOptions, CompletionPolicy, ContextOptions,
    ConversationConfigurePatch, EffortOverride, MaxOutputTokensOverride,
    CreateConversationOptions, CreateSessionOptions, CustomProxyConfig,
    DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES, DEFAULT_JOURNAL_FILE, DEFAULT_LOCK_FILE,
    DEFAULT_MAX_SETTLE_BOUNCES, DEFAULT_RECALL_MAX_PAGE_BYTES, DEFAULT_RECALL_SPINE_MAX_BYTES,
    DEFAULT_SESSIONS_DIR, DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO,
    DEFAULT_WATCH_QUEUE_BYTES, DEFAULT_WATCH_QUEUE_ITEMS,
    DefaultModelErrorDecision, DefaultProtocol, DelegationOptions, DirectiveBehavior, DirectiveOptions,
    DiscoverSkillsOptions, ERROR_CONTENT_MAX_BYTES, EffectiveOverrideScope, Error,
    ForkSessionOptions, HumanInteractionOptions, InheritSkillsMode, InspectorSessionView,
    KnowledgeOptions, MAX_CONFIGURED_WATCH_QUEUE_BYTES, MAX_CONFIGURED_WATCH_QUEUE_ITEMS,
    MAX_PARTIAL_OUTPUT_BLOCKS, MAX_PARTIAL_OUTPUT_REASONING_BYTES, MAX_PARTIAL_OUTPUT_TEXT_BYTES,
    MAX_RECALL_MAX_PAGE_BYTES, MAX_RECALL_SPINE_MAX_BYTES, MAX_TOOL_OUTPUT_BYTES,
    MAX_TOOL_OUTPUT_CONTEXT_RATIO, MAX_WATCH_QUEUE_BYTES, MAX_WATCH_QUEUE_ITEMS,
    MIN_BATCH_PER_CALL_OUTPUT_BYTES, MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES,
    MIN_RECALL_MAX_PAGE_BYTES, MIN_TOOL_OUTPUT_BYTES, MIN_WATCH_QUEUE_BYTES,
    MIN_WATCH_QUEUE_ITEMS,
    MessageSummariesOptions, MessageSummary, MessageSummaryPage, MessagesPage,
    MessagesPageOptions, MessagesPageQuery, MetadataOverride, ModelCapabilitySummary,
    ModelDefaultsSnapshot, ModelErrorContext, ModelErrorDecision, ModelErrorPolicy,
    ModelErrorPolicyFn, ModelErrorPurpose, ModelErrorSnapshot, ModelProtocol, ModelRetryOptions,
    ModelStream, OverrideScope,
    PERSISTENT_RUNTIME_EVENT_KINDS, ParseSkillOptions, PartialOutputBlock, PostToInboxOptions, ProbeOptions,
    ProfileModelDefaults, ProfileOptions, Protocol, ProxyConfig, REASONING_EFFORTS,
    RUNTIME_EVENT_KINDS, ReadArtifactOptions, RecallOptions, ResolveSpawnFn, RetentionPolicy,
    RuntimeEventSpec, SESSION_SCHEMA_VERSION,
    SKILL_INLINE_RECEIPT_BYTES, Session, SessionInspector, SessionOverridesPatch, SessionSummary,
    SessionSummaryStatus, SettleCandidate, SettleDecision, SettleProbeOptions, SidebandToolsMode,
    SkillDefinition, SkillDisclosureMode, SkillLoader, SkillLoaderOptions, SkillReloadCallbackFn,
    SkillReloadEvent, SkillReloadResult, SkillTransformFn, SkillWatchOptions, SpawnResolution,
    SpawnResolveContext, StorageLayout, StorageLockScope, StorageOptions,
    TOOL_OUTPUT_BYTES_PER_TOKEN, TRANSIENT_RUNTIME_EVENT_KINDS, TaskBoardConfig,
    TaskBoardVisibility, ToolDelivery, ToolDiscoveryMode, ToolFactsByRefsOptions,
    ToolFactsByRefsResult, ToolFactsOptions, ToolGroupUpdate, ToolListFilter, ToolOptions,
    ToolOverrideState, ToolOwner, ToolPoolConfig, ToolPoolMode, ToolSchedulingOptions, ToolStatus,
    TurnPartialOutput, TurnSettleContext, UpdateMetadataOptions, UpdateSurfacePatch, UpstreamRawError, UsageQuery,
    WATCH_EVENT_TYPES,
    WatchOptions, WatchServerOptions, WatchStream, create_agent_server,
    define_profile, define_tool, discover_skills, is_reserved_tool_name, parse_skill_dir,
    parse_skill_markdown, resolve_single_tool_output_limit, resolve_tool_output_limit,
};

struct ScriptedProtocol {
    script: Vec<Value>,
    idx: AtomicUsize,
}

#[async_trait]
impl Protocol for ScriptedProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        let i = self.idx.fetch_add(1, Ordering::SeqCst);
        let ev = self
            .script
            .get(i)
            .cloned()
            .unwrap_or_else(|| json!({"type": "result", "text": "fallback", "stop": "stop"}));
        Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
    }
}

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_000}],
    })
}

#[tokio::test]
async fn packaged_crate_layers_1_to_5_and_cold_reopen_idempotency() {
    let dir = tempfile::tempdir().unwrap();
    let echo = define_tool(ToolOptions::new(
        "echo",
        "Echo back text",
        json!({"type": "object", "required": ["v"], "properties": {"v": {"type": "string"}}}),
        Arc::new(|args, _| Box::pin(async move { Ok(json!({"echoed": args["v"]})) })),
    ))
    .unwrap();

    let mut prof = ProfileOptions::new("main", "Consumer check", "prov/fast");
    prof.tools = vec!["echo".into()];
    prof.completion = CompletionPolicy::Strict {
        output_schema: json!({
            "type": "object",
            "required": ["result"],
            "properties": {"result": {"type": "string"}},
        }),
        validate: None,
    };
    prof.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(2),
        serial_tools: vec![],
    });
    prof.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(5_000),
        on_ask_timeout: Some("return_timeout_notice".into()),
        approval_timeout_ms: Some(5_000),
        approval_policy: None,
    });
    let mut tb = TaskBoardConfig::enabled();
    tb.visibility = TaskBoardVisibility::Tree;
    tb.require_clean_on_settle = false;
    prof.task_board = Some(tb);
    prof.on_before_settle = Some(Arc::new(|ctx: TurnSettleContext| {
        Box::pin(async move {
            assert_eq!(ctx.max_settle_bounces, DEFAULT_MAX_SETTLE_BOUNCES);
            let _ = SettleProbeOptions::new("unused");
            match ctx.candidate {
                SettleCandidate::Contract { .. } | SettleCandidate::Reply { .. } => {
                    Ok(SettleDecision::Settle {
                        normalized_output: None,
                    })
                }
            }
        })
    }));
    assert_eq!(MAX_PARTIAL_OUTPUT_TEXT_BYTES, 65_536);
    assert_eq!(MAX_PARTIAL_OUTPUT_REASONING_BYTES, 32_768);
    assert_eq!(MAX_PARTIAL_OUTPUT_BLOCKS, 64);
    let po_sample = TurnPartialOutput {
        text: "partial".into(),
        blocks: vec![PartialOutputBlock::Text { text: "partial".into() }],
        request_ref: "req-1".into(),
        attempt: 1,
        after_message_index: None,
        truncated: false,
    };
    let po_json = po_sample.to_json();
    assert_eq!(po_json.get("afterMessageIndex"), Some(&Value::Null));
    assert_eq!(TurnPartialOutput::from_json(&po_json), Some(po_sample));
    let _default_proto = DefaultProtocol::new();
    let _env_proto = DefaultProtocol::from_env_proxy().unwrap();
    assert_eq!(_env_proto.proxy_config(), &ProxyConfig::env());
    let _custom_proto = DefaultProtocol::with_proxy(ProxyConfig::custom(
        CustomProxyConfig::new()
            .with_url("http://127.0.0.1:8080")
            .with_no_proxy(["localhost", "127.0.0.0/8"]),
    ))
    .unwrap();
    let bad_proxy_err = DefaultProtocol::with_proxy(ProxyConfig::url("socks5://127.0.0.1:1080"))
        .unwrap_err();
    assert_eq!(bad_proxy_err.code, "invalid-proxy");
    assert_eq!(bad_proxy_err.status, 400);
    let _retry_opts = ModelRetryOptions::new()
        .with_max_attempts(2)
        .with_initial_delay_ms(100)
        .with_max_delay_ms(500)
        .with_retry_on_mid_stream(false);
    let _spawn_hook: ResolveSpawnFn = Arc::new(|_ctx: SpawnResolveContext| {
        Box::pin(async {
            let mut r = SpawnResolution::new();
            r.metadata = MetadataOverride::Inherit;
            Ok(Some(r))
        })
    });
    let _ = InheritSkillsMode::Intersect;
    let empty_roots: [&str; 0] = [];
    assert!(discover_skills(&empty_roots, &DiscoverSkillsOptions::default()).unwrap().skills.is_empty());
    assert!(parse_skill_dir(dir.path().join("nonexistent-skill"), &ParseSkillOptions::default()).is_err());
    let parsed = parse_skill_markdown(
        "---\nname: pkg-check\ndescription: Packaged skill check\n---\nBody text.\n",
        &ParseSkillOptions::default(),
    );
    assert!(parsed.skill.is_some());
    let profile = define_profile(prof).unwrap();

    let proto = Arc::new(ScriptedProtocol {
        script: vec![
            json!({
                "type": "result", "text": "", "stop": "tools",
                "toolCalls": [{"id": "e1", "name": "echo", "arguments": r#"{"v":"hi"}"#}],
                "usage": {"input": 10, "output": 5},
            }),
            json!({
                "type": "result", "text": "", "stop": "tools",
                "toolCalls": [{"id": "a1", "name": "ask_user", "arguments": r#"{"question":"ok?"}"#}],
                "usage": {"input": 10, "output": 5},
            }),
            json!({
                "type": "result", "text": "", "stop": "tools",
                "toolCalls": [{"id": "s1", "name": "submit_turn_output", "arguments": r#"{"result":"PASS"}"#}],
                "usage": {"input": 10, "output": 5},
            }),
            json!({
                "type": "result", "text": "probe-ok", "stop": "stop",
                "usage": {"input": 8, "output": 4},
            }),
        ],
        idx: AtomicUsize::new(0),
    });

    let sess_slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let slot_cb = Arc::clone(&sess_slot);

    let mut s_opts = AgentServerOptions::new(dir.path(), vec![profile.clone()], vec![provider()]);
    s_opts.registered_tools = vec![echo.clone()];
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    s_opts.on_interaction = Some(Arc::new(move |rec| {
        if let Some(sess) = slot_cb.lock().unwrap().clone() {
            let iid = rec["interactionId"].as_str().unwrap().to_owned();
            tokio::spawn(async move {
                let _ = sess.interactions().resolve(&iid, json!({"answer": "yes"})).await;
            });
        }
    }));

    let srv = create_agent_server(s_opts).unwrap();
    assert_eq!(DEFAULT_LOCK_FILE, ".lock");
    assert_eq!(DEFAULT_SESSIONS_DIR, "sessions");
    assert_eq!(DEFAULT_JOURNAL_FILE, "journal.jsonl");
    assert!(dir.path().join(".lock").is_file());
    assert!(!dir.path().join(".solaris-agent.lock").exists());
    let mut create_opts = CreateSessionOptions::new("main");
    create_opts.session_id = Some("pkg-s1".into());
    create_opts.initial_tasks = Some(vec![json!({"id": "t1", "title": "Check package", "status": "done"})]);
    let sess = srv.create_session(create_opts).await.unwrap();
    assert!(dir.path().join("sessions/pkg-s1/journal.jsonl").is_file());
    assert_eq!(sess.task_board(None).unwrap().unwrap()["rev"], json!(1));
    *sess_slot.lock().unwrap() = Some(Arc::clone(&sess));

    sess.submit("run end-to-end", None, Some("req-1")).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(sess.turns(Some("main")).unwrap().last().unwrap()["output"], json!({"result": "PASS"}));
    // Active-session indexed read immediately after Turn 1 (exercises responseRef hydration + value_digest)
    let live_page: MessagesPage = sess
        .messages_page(MessagesPageOptions::latest(20))
        .unwrap();
    assert!(live_page.items.len() >= 2);

    let pr = sess
        .conversations()
        .foreground()
        .unwrap()
        .probe("status?", None, None, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pr["text"], json!("probe-ok"));
    let calls_before_reopen = proto.idx.load(Ordering::SeqCst);
    assert_eq!(calls_before_reopen, 4);
    sess.close().await;
    srv.close().await;

    // Cold reopen from same data_dir + idempotent replay of req-1 (0 additional model calls!)
    let replay_proto = Arc::new(ScriptedProtocol {
        script: vec![],
        idx: AtomicUsize::new(0),
    });
    let mut s_opts2 = AgentServerOptions::new(dir.path(), vec![profile], vec![provider()]);
    s_opts2.registered_tools = vec![echo];
    s_opts2.protocol = Some(Arc::clone(&replay_proto) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(s_opts2).unwrap();
    let reopened = srv2.open_session("pkg-s1").await.unwrap();
    assert_eq!(
        reopened.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!({"result": "PASS"})
    );
    let replay = reopened.submit("run end-to-end", None, Some("req-1")).await.unwrap();
    assert_eq!(replay["replayed"], json!(true));
    assert_eq!(replay_proto.idx.load(Ordering::SeqCst), 0);
    let mut fork_opts = ForkSessionOptions::default();
    fork_opts.new_session_id = Some("pkg-s1-fork".into());
    let forked = srv2.fork_session("pkg-s1", fork_opts).await.unwrap();
    assert_eq!(
        forked.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!({"result": "PASS"})
    );
    forked.close().await;

    // v0.10.0 crate-root indexed reads, lock-free SessionInspector, and list_session_summaries
    let page: MessagesPage = reopened
        .messages_page(
            MessagesPageOptions::new().with_query(MessagesPageQuery::Latest { limit: 10 }),
        )
        .unwrap();
    assert!(!page.items.is_empty());
    let summary_page: MessageSummaryPage = reopened
        .message_summaries(MessageSummariesOptions::new().with_limit(20))
        .unwrap();
    let first_summary: &MessageSummary = &summary_page.items[0];
    assert_eq!(first_summary.role, "user");
    let first_call_ref = reopened
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()[0]["callRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let by_refs: ToolFactsByRefsResult = reopened
        .tool_facts_by_refs(
            &[first_call_ref.as_str(), "missing-ref"],
            ToolFactsByRefsOptions::new()
                .with_include_values(true)
                .with_include_arguments(true),
        )
        .unwrap();
    assert_eq!(by_refs.items.len(), 1);
    assert_eq!(by_refs.missing, vec!["missing-ref".to_owned()]);
    assert!(by_refs.items[0].get("callId").and_then(Value::as_str).is_some());
    assert!(by_refs.items[0].get("rawArguments").and_then(Value::as_str).is_some());

    let tf_opts_items = reopened
        .tool_facts_with_options(
            ToolFactsOptions::new()
                .with_conversation_id("main")
                .with_include_arguments(true),
        )
        .unwrap();
    assert!(!tf_opts_items.is_empty());
    assert!(tf_opts_items[0].get("rawArguments").and_then(Value::as_str).is_some());

    // v0.12.0 Pillar A: Session::resume is Send (spawnable on multi-thread tokio) + idle binding-only followUp
    let reopened_for_spawn = Arc::clone(&reopened);
    let resume_err = tokio::spawn(async move { reopened_for_spawn.resume(Some("main")).await })
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(resume_err.code, "not-paused");
    let idle_bind = reopened
        .directive(
            "followUp",
            vec![DirectiveBehavior::MaxOutputTokens(2048).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    assert!(idle_bind.get("turnId").is_none());

    let summaries: Vec<SessionSummary> = srv2.list_session_summaries().await.unwrap();
    let pkg_summary = summaries
        .iter()
        .find(|s| s.session_id == "pkg-s1")
        .unwrap();
    assert_eq!(pkg_summary.status, SessionSummaryStatus::Ok);
    assert!(pkg_summary.is_open);

    let inspector: SessionInspector = srv2.inspect_session("pkg-s1").await.unwrap();
    let insp_view: InspectorSessionView = inspector.view().unwrap();
    assert_eq!(insp_view.session_id, "pkg-s1");
    assert_eq!(
        inspector
            .messages_page(MessagesPageOptions::latest(10))
            .unwrap()
            .total_messages,
        page.total_messages
    );
    assert_eq!(
        inspector
            .message_summaries(MessageSummariesOptions::new())
            .unwrap()
            .total_messages,
        summary_page.total_messages
    );
    assert_eq!(
        inspector
            .tool_facts_with_options(
                ToolFactsOptions::new()
                    .with_conversation_id("main")
                    .with_include_arguments(true),
            )
            .unwrap()
            .len(),
        tf_opts_items.len()
    );
    inspector.close();
    assert_eq!(inspector.view().unwrap_err().code, "session-closed");

    reopened.close().await;
    srv2.close().await;

    // v0.7.0 declarative StorageOptions + StorageLockScope::Session from unpacked crate
    let sess_dir = tempfile::tempdir().unwrap();
    let shared_storage = StorageOptions::new()
        .with_lock_scope(StorageLockScope::Session)
        .with_layout(StorageLayout::PerSessionDir)
        .with_sessions_dir("")
        .with_lock_file(".app.lock")
        .with_journal_file("events.jsonl");
    let p_simple = define_profile(ProfileOptions::new("main", "Session lock check", "prov/fast")).unwrap();
    let srv_a = create_agent_server(
        AgentServerOptions::new(sess_dir.path(), vec![p_simple.clone()], vec![provider()])
            .with_storage(shared_storage.clone()),
    )
    .unwrap();
    let srv_b = create_agent_server(
        AgentServerOptions::new(sess_dir.path(), vec![p_simple], vec![provider()])
            .with_storage(shared_storage),
    )
    .unwrap();
    let mut ca = CreateSessionOptions::new("main");
    ca.session_id = Some("sa".into());
    let sa = srv_a.create_session(ca).await.unwrap();
    let mut cb = CreateSessionOptions::new("main");
    cb.session_id = Some("sb".into());
    let sb = srv_b.create_session(cb).await.unwrap();
    assert!(sess_dir.path().join("sa/events.jsonl").is_file());
    assert!(sess_dir.path().join("sa/.app.lock").is_file());
    assert!(sess_dir.path().join("sb/events.jsonl").is_file());
    assert_eq!(srv_b.open_session("sa").await.unwrap_err().code, "session-already-open");
    sa.close().await;
    sb.close().await;
    srv_a.close().await;
    srv_b.close().await;

    // v0.8.0 + v0.9.0 + v0.19.0 + v2.0.0 dynamic host surface, ToolPool, skills, recall options & Schema v8
    assert_eq!(SESSION_SCHEMA_VERSION, 8);
    assert_eq!(DEFAULT_RECALL_MAX_PAGE_BYTES, 16_384);
    assert_eq!(MIN_RECALL_MAX_PAGE_BYTES, 2_048);
    assert_eq!(MAX_RECALL_MAX_PAGE_BYTES, 65_536);
    assert_eq!(DEFAULT_RECALL_SPINE_MAX_BYTES, 2_048);
    assert_eq!(MAX_RECALL_SPINE_MAX_BYTES, 8_192);
    let _recall_ctx = ContextOptions::new().with_recall(
        RecallOptions::new()
            .with_max_page_bytes(8_192)
            .with_spine_max_bytes(1_024),
    );
    let dyn_dir = tempfile::tempdir().unwrap();
    let mut p_dyn = ProfileOptions::new("dyn", "Dynamic consumer", "prov/fast");
    let mut kn = KnowledgeOptions::new();
    kn.allowed_skills = vec!["pkg/*".into()];
    kn.disclosure = SkillDisclosureMode::Auto;
    p_dyn.knowledge = Some(kn);
    p_dyn.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Dynamic,
        groups: vec!["mcp:*".into()],
        dynamic_delivery: ToolDelivery::Deferred,
        discovery: ToolDiscoveryMode::Always,
    });
    let mut dyn_opts = AgentServerOptions::new(
        dyn_dir.path(),
        vec![define_profile(p_dyn).unwrap()],
        vec![provider()],
    );
    dyn_opts.skills = vec![SkillDefinition::new(
        "pkg/demo",
        "Package demo skill",
        "# Demo\nUse demo rules.",
    )];
    let dyn_srv = create_agent_server(dyn_opts).unwrap();
    assert_eq!(dyn_srv.list_skills(Some("pkg/")).unwrap().len(), 1);
    let dyn_sess = dyn_srv
        .create_session(CreateSessionOptions::new("dyn"))
        .await
        .unwrap();
    let mcp_tool = define_tool(
        ToolOptions::new(
            "gh_ping",
            "Ping GitHub",
            json!({"type": "object", "properties": {}}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({"pong": true})) })),
        )
        .with_kind("mcp"),
    )
    .unwrap();
    let upd = dyn_srv
        .update_surface(UpdateSurfacePatch::new().with_tool_group(
            "mcp:github",
            ToolGroupUpdate::new(vec![mcp_tool]),
        ))
        .await
        .unwrap();
    assert!(upd.changed);
    upd.retired.await;
    assert_eq!(
        dyn_srv
            .list_tools(Some(ToolListFilter {
                owner: Some(ToolOwner::System),
                ..Default::default()
            }))
            .unwrap()
            .len(),
        0
    );
    let _ = DirectiveBehavior::Tools(None).to_json();
    let _ = ProbeOptions::new("check").with_tools_mode(SidebandToolsMode::Disabled);
    dyn_sess
        .set_overrides(
            SessionOverridesPatch::new().with_group("mcp:github", ToolOverrideState::Disabled),
            OverrideScope::Memory,
        )
        .await
        .unwrap();
    let entries = dyn_sess.list_tools(None, None).unwrap();
    let gh = entries.iter().find(|e| e.name == "gh_ping").unwrap();
    assert_eq!(gh.status, ToolStatus::DisabledBySession);
    assert_eq!(gh.override_scope, EffectiveOverrideScope::Memory);
    dyn_sess.close().await;
    dyn_srv.close().await;

    // v0.10.1 multi-turn open reply (responseRef) + live messages_page + Turn 2 BoundaryCommit + post_to_inbox key-order idempotency
    // Critically catches Cargo workspace feature unification of `serde_json/preserve_order`.
    let mt_dir = tempfile::tempdir().unwrap();
    let mt_proto = Arc::new(ScriptedProtocol {
        script: vec![
            json!({
                "type": "result",
                "text": "assistant turn one reply",
                "stop": "stop",
                "usage": {"input": 12, "output": 8},
            }),
            json!({
                "type": "result",
                "text": "assistant turn two reply",
                "stop": "stop",
                "usage": {"input": 20, "output": 9},
            }),
        ],
        idx: AtomicUsize::new(0),
    });
    let mt_prof = define_profile(ProfileOptions::new("chat", "Open chat", "prov/fast")).unwrap();
    let mut mt_opts = AgentServerOptions::new(mt_dir.path(), vec![mt_prof], vec![provider()]);
    mt_opts.protocol = Some(Arc::clone(&mt_proto) as Arc<dyn Protocol>);
    let mt_srv = create_agent_server(mt_opts).unwrap();
    let mut mt_create = CreateSessionOptions::new("chat");
    mt_create.session_id = Some("mt-s1".into());
    let mt_sess = mt_srv.create_session(mt_create).await.unwrap();
    mt_sess.submit("hello turn 1", None, Some("mt-req-1")).await.unwrap();
    mt_sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    // Turn 1 active-session messages_page MUST read msg:1 (with responseRef) without 503 corrupt-session
    let mt_page_1 = mt_sess.messages_page(MessagesPageOptions::latest(10)).unwrap();
    assert_eq!(mt_page_1.items.len(), 2);
    assert_eq!(mt_page_1.items[1]["role"], json!("assistant"));
    assert_eq!(mt_page_1.items[1]["content"], json!("assistant turn one reply"));
    // Turn 2 BoundaryCommit loads msg:1 into active window (MUST NOT fail with corrupt-session)
    mt_sess.submit("hello turn 2", None, Some("mt-req-2")).await.unwrap();
    mt_sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let mt_turns = mt_sess.turns(Some("main")).unwrap();
    assert_eq!(mt_turns.len(), 2);
    assert_eq!(mt_turns[1]["status"], json!("completed"));
    assert_eq!(mt_turns[1]["output"], json!("assistant turn two reply"));
    let mt_page_2 = mt_sess.messages_page(MessagesPageOptions::latest(10)).unwrap();
    assert_eq!(mt_page_2.items.len(), 4);
    assert_eq!(mt_page_2.items[3]["content"], json!("assistant turn two reply"));
    // post_to_inbox idempotency with reversed JSON object key insertion order
    let mut inner_a = serde_json::Map::new();
    inner_a.insert("b".into(), json!(2));
    inner_a.insert("a".into(), json!(1));
    let mut data_a = serde_json::Map::new();
    data_a.insert("z".into(), json!("end"));
    data_a.insert("nested".into(), serde_json::Value::Object(inner_a));
    let mut inner_b = serde_json::Map::new();
    inner_b.insert("a".into(), json!(1));
    inner_b.insert("b".into(), json!(2));
    let mut data_b = serde_json::Map::new();
    data_b.insert("nested".into(), serde_json::Value::Object(inner_b));
    data_b.insert("z".into(), json!("end"));
    let mut ev1 = PostToInboxOptions::new("ci", "check");
    ev1.request_id = Some("ev-order-1".into());
    ev1.wake = Some("never".into());
    ev1.data = Some(serde_json::Value::Object(data_a));
    let mut ev2 = PostToInboxOptions::new("ci", "check");
    ev2.request_id = Some("ev-order-1".into());
    ev2.wake = Some("never".into());
    ev2.data = Some(serde_json::Value::Object(data_b));
    let r1 = mt_sess.post_to_inbox(ev1).await.unwrap();
    let r2 = mt_sess.post_to_inbox(ev2).await.unwrap();
    assert_eq!(r1["replayed"], json!(false));
    assert_eq!(r2["replayed"], json!(true));
    mt_sess.close().await;
    // Warm reopen + lock-free inspect_session after index publish
    let mt_reopened = mt_srv.open_session("mt-s1").await.unwrap();
    assert_eq!(mt_reopened.messages_page(MessagesPageOptions::latest(10)).unwrap().items.len(), 4);
    let mt_insp = mt_srv.inspect_session("mt-s1").await.unwrap();
    assert_eq!(mt_insp.messages_page(MessagesPageOptions::latest(10)).unwrap().items.len(), 4);
    mt_insp.close();
    mt_reopened.close().await;
    mt_srv.close().await;

    // v0.11.0 SkillLoader + Session::update_metadata (key-order canonical no-op) + complete trajectory reads
    let v11_dir = tempfile::tempdir().unwrap();
    let v11_skills = v11_dir.path().join("skills");
    std::fs::create_dir_all(v11_skills.join("pkg/demo")).unwrap();
    std::fs::write(
        v11_skills.join("pkg/demo/SKILL.md"),
        "---\nname: demo\ndescription: Demo v1\n---\nDemo body.\n",
    )
    .unwrap();
    let _xform_type_check: Option<SkillTransformFn> = None;
    let _reload_cb_check: Option<SkillReloadCallbackFn> = None;
    let v11_loader = SkillLoader::new(
        SkillLoaderOptions::new([v11_skills.clone()])
            .with_watch(SkillWatchOptions::default())
            .with_on_reload(Arc::new(|_ev: SkillReloadEvent| {})),
    )
    .unwrap();
    assert_eq!(v11_loader.skills(Some("pkg/")).unwrap().len(), 1);

    let mut v11_prof_opts = ProfileOptions::new("main", "v11 consumer", "prov/fast");
    let mut v11_kn = KnowledgeOptions::new();
    v11_kn.default_skills = vec!["pkg/demo".into()];
    v11_kn.allowed_skills = vec!["pkg/*".into()];
    v11_prof_opts.knowledge = Some(v11_kn);
    let v11_prof = define_profile(v11_prof_opts).unwrap();
    let v11_proto = Arc::new(ScriptedProtocol {
        script: vec![json!({
            "type": "result",
            "text": format!("BIG_REPLY_{}", "X".repeat(9_000)),
            "stop": "stop",
            "usage": {"input": 10, "output": 5},
        })],
        idx: AtomicUsize::new(0),
    });
    let mut v11_srv_opts = AgentServerOptions::new(
        v11_dir.path().join("vol"),
        vec![v11_prof],
        vec![provider()],
    )
    .with_skill_loader(Arc::clone(&v11_loader));
    v11_srv_opts.protocol = Some(Arc::clone(&v11_proto) as Arc<dyn Protocol>);
    let v11_srv = create_agent_server(v11_srv_opts).unwrap();
    assert_eq!(
        v11_srv
            .update_surface(UpdateSurfacePatch::new().with_skills(vec![]))
            .await
            .err()
            .unwrap()
            .code,
        "skill-loader-managed"
    );
    let rel: SkillReloadResult = v11_loader.reload().await.unwrap();
    assert!(!rel.changed);

    let mut v11_cs = CreateSessionOptions::new("main");
    v11_cs.session_id = Some("v11-s1".into());
    let v11_sess = v11_srv.create_session(v11_cs).await.unwrap();
    let updated_meta = v11_sess
        .update_metadata(
            json!({"title": "v11", "nested": {"k": null, "a": 1, "b": 2}}),
            UpdateMetadataOptions::new().with_touch_updated_at(true),
        )
        .await
        .unwrap();
    assert!(updated_meta.is_some());
    // Key-order-rearranged identical patch MUST be zero-write no-op even under `preserve_order`!
    let mut m_reordered = serde_json::Map::new();
    let mut n_reordered = serde_json::Map::new();
    n_reordered.insert("b".into(), json!(2));
    n_reordered.insert("a".into(), json!(1));
    n_reordered.insert("k".into(), Value::Null);
    m_reordered.insert("nested".into(), Value::Object(n_reordered));
    m_reordered.insert("title".into(), json!("v11"));
    let jpath_v11 = v11_dir.path().join("vol/sessions/v11-s1/journal.jsonl");
    let sz_before = std::fs::metadata(&jpath_v11).unwrap().len();
    let _ = v11_sess
        .update_metadata(Value::Object(m_reordered), UpdateMetadataOptions::default())
        .await
        .unwrap();
    assert_eq!(std::fs::metadata(&jpath_v11).unwrap().len(), sz_before);
    assert_eq!(v11_sess.view().unwrap()["metadata"]["title"], json!("v11"));

    let mut v11_watch = v11_sess.watch(Some("main")).unwrap();
    let _v11_snap = v11_watch.next().await.unwrap().unwrap();
    v11_sess.submit("trigger externalized resultBody", None, None).await.unwrap();
    v11_sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let mut saw_usage_ev = false;
    let mut saw_turn_done = false;
    while let Ok(Some(Ok(ev))) = tokio::time::timeout(Duration::from_millis(80), v11_watch.next()).await {
        if ev["type"] == "usage" && ev["purpose"] == "turn" {
            assert!(!saw_turn_done, "usage watch event must emit before turn_completed");
            saw_usage_ev = true;
        } else if ev["type"] == "turn_completed" {
            saw_turn_done = true;
        }
    }
    assert!(saw_usage_ev && saw_turn_done);
    drop(v11_watch);
    let v11_branches: Vec<BranchSummary> = v11_sess.branches().unwrap();
    assert_eq!(v11_branches.len(), 1);
    assert_eq!(
        v11_sess
            .turns_in_branch(None, Some(&v11_branches[0].branch_id))
            .unwrap()
            .len(),
        1
    );
    assert!(
        v11_sess
            .tool_facts_in_branch(None, None, Some(&v11_branches[0].branch_id), None, 0)
            .unwrap()
            .is_empty()
    );
    // Find externalized request.resultBody artifactRef and read via BOTH Session & SessionInspector!
    let art_dir = v11_dir.path().join("vol/sessions/v11-s1/artifacts");
    let art_sha = std::fs::read_dir(&art_dir)
        .unwrap()
        .flatten()
        .find_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            name.strip_suffix(".json").map(str::to_owned)
        })
        .unwrap();
    let src_sess: ArtifactSource = v11_sess.artifact_source(&art_sha, None).unwrap().unwrap();
    assert_eq!(src_sess.kind, ArtifactSourceKind::ResponseBody);
    let sl_sess: ArtifactSlice = v11_sess
        .read_artifact(&art_sha, ReadArtifactOptions::new().with_limit(64))
        .unwrap();
    assert_eq!(sl_sess.kind, ArtifactKind::Json);
    assert_eq!(sl_sess.source, src_sess);
    assert_eq!(sl_sess.bytes.len(), 64);
    assert!(!sl_sess.done);

    let v11_insp = v11_srv.inspect_session("v11-s1").await.unwrap();
    assert_eq!(v11_insp.branches().unwrap().len(), 1);
    assert_eq!(v11_insp.turns(None, None).unwrap().len(), 1);
    assert!(v11_insp.tool_facts_in_branch(None, None, None, None, 0).unwrap().is_empty());
    let src_insp = v11_insp.artifact_source(&art_sha, None).unwrap().unwrap();
    assert_eq!(src_insp, src_sess);
    let sl_insp = v11_insp
        .read_artifact(&art_sha, ReadArtifactOptions::new())
        .unwrap();
    assert_eq!(sl_insp.kind, ArtifactKind::Json);
    assert_eq!(sl_insp.source, src_sess);
    assert!(sl_insp.done);
    v11_insp.close();

    v11_sess.close().await;
    v11_srv.close().await;
    v11_loader.close().await;

    // v0.14.0 multi-protocol provider per-model overrides smoke check (`model-catalog@0.6.0`)
    struct CaptureProto {
        captured: Arc<Mutex<Vec<Value>>>,
    }
    #[async_trait]
    impl Protocol for CaptureProto {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            self.captured.lock().unwrap().push(request);
            let ev = json!({"type": "result", "text": "v14-ok", "stop": "stop", "usage": {"input": 4, "output": 2}});
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }
    let v14_dir = tempfile::tempdir().unwrap();
    let v14_captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let v14_creds = Arc::new(Mutex::new(Vec::<String>::new()));
    let v14_creds_cb = Arc::clone(&v14_creds);
    let v14_router = json!({
        "id": "router",
        "type": "chat-completions",
        "baseUrl": "https://gw.example.invalid/v1",
        "outputLimitField": "max_completion_tokens",
        "auth": {"scheme": "bearer", "credentialRef": "cred-base"},
        "models": [
            {"id": "chat-base", "contextTokens": 32_000, "maxOutputTokens": 4_000},
            {
                "id": "gpt-resp",
                "wireModelId": "gpt-5",
                "contextTokens": 64_000,
                "maxOutputTokens": 4_000,
                "type": "openai-responses",
                "baseUrl": "https://resp.example.invalid/v1",
                "auth": {"scheme": "bearer", "credentialRef": "cred-openai"},
            },
            {
                "id": "claude-msg",
                "wireModelId": "claude-opus",
                "contextTokens": 64_000,
                "maxOutputTokens": 4_000,
                "type": "anthropic-messages",
                "auth": {"scheme": "x-api-key", "header": "X-Anthropic-Key", "credentialRef": "cred-anth"},
                "endpoint": {
                    "url": "https://anth.example.invalid/v1/messages",
                    "headers": {"X-Tenant": "acme"},
                },
            },
        ],
    });
    let mut v14_prof = ProfileOptions::new("main", "v14 multi-protocol check", "router/claude-msg");
    v14_prof.models.allowed = Some(vec![
        "router/chat-base".into(),
        "router/gpt-resp".into(),
        "router/claude-msg".into(),
    ]);
    let mut v14_opts = AgentServerOptions::new(
        v14_dir.path(),
        vec![define_profile(v14_prof).unwrap()],
        vec![v14_router.clone()],
    );
    v14_opts.protocol = Some(Arc::new(CaptureProto {
        captured: Arc::clone(&v14_captured),
    }) as Arc<dyn Protocol>);
    v14_opts.resolve_credential = Some(Arc::new(move |cred_ref: String| {
        let log = Arc::clone(&v14_creds_cb);
        Box::pin(async move {
            log.lock().unwrap().push(cred_ref.clone());
            Ok(format!("secret-for-{cred_ref}"))
        })
    }));
    let v14_srv = create_agent_server(v14_opts).unwrap();
    let v14_sess = v14_srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    v14_sess.submit("hello v14", None, None).await.unwrap();
    v14_sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let _ = v14_sess
        .conversations()
        .foreground()
        .unwrap()
        .probe("check resp", Some("router/gpt-resp".to_owned()), None, None)
        .await
        .unwrap();
    {
        let reqs = v14_captured.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        assert_eq!(reqs[0]["provider"]["id"], json!("router"));
        assert_eq!(reqs[0]["provider"]["type"], json!("anthropic-messages"));
        assert!(reqs[0]["provider"].get("outputLimitField").is_none());
        assert_eq!(reqs[0]["provider"]["endpoint"]["url"], json!("https://anth.example.invalid/v1/messages"));
        assert_eq!(reqs[0]["secret"], json!("secret-for-cred-anth"));
        assert_eq!(reqs[1]["provider"]["id"], json!("router"));
        assert_eq!(reqs[1]["provider"]["type"], json!("openai-responses"));
        assert!(reqs[1]["provider"].get("outputLimitField").is_none());
        assert_eq!(reqs[1]["provider"]["baseUrl"], json!("https://resp.example.invalid/v1"));
        assert_eq!(reqs[1]["secret"], json!("secret-for-cred-openai"));
    }
    assert_eq!(
        *v14_creds.lock().unwrap(),
        vec!["cred-anth".to_owned(), "cred-openai".to_owned()]
    );
    // Case-only re-registration of model.endpoint.headers / model.auth.header MUST return changed == false.
    let mut v14_router_case = v14_router;
    v14_router_case["models"][2]["auth"]["header"] = json!("x-anthropic-key");
    v14_router_case["models"][2]["endpoint"]["headers"] = json!({"x-tenant": "acme"});
    let v14_upd = v14_srv
        .update_surface(UpdateSurfacePatch::new().with_providers(vec![v14_router_case]))
        .await
        .unwrap();
    assert!(!v14_upd.changed);
    v14_sess.close().await;
    v14_srv.close().await;

    // v0.15.0 root exports & dynamic context-percentage tool output limit smoke check
    assert_eq!(TOOL_OUTPUT_BYTES_PER_TOKEN, 4);
    assert_eq!(DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO, 0.10);
    assert_eq!(MAX_TOOL_OUTPUT_CONTEXT_RATIO, 0.50);
    assert_eq!(MIN_TOOL_OUTPUT_BYTES, 8_192);
    assert_eq!(MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES, 4_096);
    assert_eq!(MAX_TOOL_OUTPUT_BYTES, 262_144);
    assert_eq!(DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES, 65_536);
    assert_eq!(BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES, 393_216);
    assert_eq!(MIN_BATCH_PER_CALL_OUTPUT_BYTES, 1_024);
    assert_eq!(ERROR_CONTENT_MAX_BYTES, 8_192);
    assert_eq!(SKILL_INLINE_RECEIPT_BYTES, 32_768);
    assert_eq!(resolve_single_tool_output_limit(Some(200_000), None), 80_000);
    assert_eq!(resolve_tool_output_limit(Some(200_000), None, 4), 40_000);
    assert_eq!(resolve_tool_output_limit(None, None, 1), 65_536);
    let custom_ctx = ContextOptions::new()
        .with_tool_output_context_ratio(0.20)
        .with_max_tool_output_bytes(131_072);
    assert_eq!(resolve_single_tool_output_limit(Some(200_000), Some(&custom_ctx)), 131_072);

    // v0.17.0 / v0.20.0 root survival + conversations().terminate() + 409 cannot-close-root smoke check
    let v17_dir = tempfile::tempdir().unwrap();
    let mut v17_root = ProfileOptions::new("root", "Root coordinator", "prov/fast");
    v17_root.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 2,
        max_open_children: 4,
        allow_communication: Some(true),
        allow_configure: Some(true),
        default_retention: None,
        inherit_skills: InheritSkillsMode::None,
    });
    let mut v17_worker = ProfileOptions::new("worker", "Worker", "prov/fast");
    v17_worker.retention = RetentionPolicy::Persistent;
    let mut v17_ephemeral = ProfileOptions::new("ephem", "Ephemeral", "prov/fast");
    v17_ephemeral.retention = RetentionPolicy::Ephemeral;
    let v17_srv = create_agent_server(AgentServerOptions::new(
        v17_dir.path(),
        vec![
            define_profile(v17_root).unwrap(),
            define_profile(v17_worker).unwrap(),
            define_profile(v17_ephemeral).unwrap(),
        ],
        vec![provider()],
    ))
    .unwrap();
    assert!(!v17_srv.is_closed());
    let profile_ids: Vec<String> = v17_srv.profiles().into_iter().map(|p| p.id).collect();
    assert_eq!(profile_ids, vec!["ephem", "root", "worker"]);
    let ephem_root_err = v17_srv
        .create_session(CreateSessionOptions::new("ephem"))
        .await
        .err()
        .unwrap();
    assert_eq!(ephem_root_err.status, 400);
    assert_eq!(ephem_root_err.code, "invalid-input");
    let v17_sess = v17_srv
        .create_session(CreateSessionOptions::new("root"))
        .await
        .unwrap();
    let root_close_err = v17_sess
        .conversations()
        .terminate("main")
        .await
        .unwrap_err();
    assert_eq!(root_close_err.status, 409);
    assert_eq!(root_close_err.code, "cannot-close-root");
    assert_eq!(root_close_err.details, Some(json!({"conversationId": "main"})));
    let mut child_opts = CreateConversationOptions::new("worker");
    child_opts.parent_id = Some("main".into());
    let child = v17_sess.conversations().create(child_opts).await.unwrap();
    let child_id = child.id().to_owned();
    v17_sess.conversations().set_foreground(&child_id).await.unwrap();
    assert_eq!(v17_sess.conversations().foreground().unwrap().id(), child_id);
    let closed_rec = child.terminate().await.unwrap();
    assert_eq!(closed_rec["lifecycle"], json!("closed"));
    assert!(closed_rec["closedAt"].as_str().is_some());
    assert_eq!(v17_sess.conversations().foreground().unwrap().id(), "main");
    // v0.18.0 / v0.20.0 root exports & configure() receipt / CompactOptions / CompactionOptions / Unspecified smoke check
    assert_eq!(REASONING_EFFORTS.len(), 7);
    let _ = (EffortOverride::Unspecified, MaxOutputTokensOverride::Unspecified, MaxOutputTokensOverride::Clear);
    let _ = CompactOptions::new().with_max_output_tokens(8_192);
    let _ = CompactionOptions::new().with_max_output_tokens(8_192);
    let cfg_res = v17_sess
        .conversations()
        .configure("main", ConversationConfigurePatch::new().with_max_output_tokens(2_048))
        .await
        .unwrap();
    assert_eq!(cfg_res["applied"], json!("immediate"));
    assert_eq!(cfg_res["model"], json!("prov/fast"));
    assert!(cfg_res.get("effort").is_none());
    assert_eq!(cfg_res["maxOutputTokens"], json!(2_048));
    assert_eq!(cfg_res["conversation"]["activeBinding"]["maxOutputTokens"], json!(2_048));
    let handle_cfg = v17_sess
        .conversation("main")
        .unwrap()
        .configure(ConversationConfigurePatch::new().clear_max_output_tokens())
        .await
        .unwrap();
    assert_eq!(handle_cfg["applied"], json!("immediate"));
    assert!(handle_cfg.get("maxOutputTokens").is_none());
    assert_eq!(handle_cfg["conversation"]["lifecycle"], json!("idle"));
    // v0.20.0 frozen API surface: resume_all() + ConversationHandle 5 verbs + reserved names
    assert!(v17_sess.resume_all().await.unwrap().is_empty());
    let main_hdl = v17_sess.conversation("main").unwrap();
    let _ = main_hdl.interrupt(vec![], DirectiveOptions::new()).await.unwrap();
    let _ = main_hdl.steer(vec![json!({"type": "maxOutputTokens", "maxOutputTokens": 1024})], None).await.unwrap();
    assert!(is_reserved_tool_name("conversation_terminate"));
    assert!(is_reserved_tool_name("conversation_close"));
    // v0.19.0 root exports: Schema v7 native event constants + UsageQuery (`usage-statistics@0.4.0`) + is_reserved_tool_name
    assert_eq!(RUNTIME_EVENT_KINDS.len(), 12);
    assert_eq!(PERSISTENT_RUNTIME_EVENT_KINDS.len(), 9);
    assert_eq!(TRANSIENT_RUNTIME_EVENT_KINDS.len(), 3);
    assert!(is_reserved_tool_name("conversation_delegate"));
    assert!(is_reserved_tool_name("conversation_custom"));
    let _ev_spec = RuntimeEventSpec::new("conversation_consulted", r#"{"ok":true}"#);
    let v19_usage = v17_sess
        .usage_query(UsageQuery::new().with_purpose("turn"))
        .unwrap();
    assert_eq!(v19_usage["scope"], json!({"purpose": "turn"}));
    assert!(v19_usage["totals"]["incompleteAttempts"].is_u64());
    assert!(v19_usage["totals"]["tokens"]["input"]["observed"].is_u64());
    assert!(v19_usage["totals"]["cache"]["attemptCoverage"].is_number() || v19_usage["totals"]["cache"]["attemptCoverage"].is_null());
    let _conv_usage = v17_sess
        .conversation("main")
        .unwrap()
        .usage_query(UsageQuery::new())
        .unwrap();
    v17_sess
        .conversation("main")
        .unwrap()
        .when_idle(Some(std::time::Duration::from_secs(2)))
        .await
        .unwrap();
    // v0.19.0 Pillar 4 root exports: cached true-O(1) model_defaults() + fallback_effort + open BindingFallbackPolicy
    let md: Arc<ModelDefaultsSnapshot> = v17_srv.model_defaults();
    assert!(Arc::ptr_eq(&md, &v17_srv.model_defaults()));
    assert_eq!(md.generation, 1);
    assert_eq!(md.default_profile_id, "root");
    let root_defaults: &ProfileModelDefaults = md.profiles.get("root").unwrap();
    assert_eq!(root_defaults.default_model, "prov/fast");
    let _fe = &root_defaults.fallback_effort;
    let cap: &ModelCapabilitySummary = md.models.get("prov/fast").unwrap();
    assert_eq!(cap.provider_id, "prov");
    let md_json = md.to_json();
    assert_eq!(md_json["defaultProfileId"], json!("root"));
    assert!(md_json["profiles"]["root"].get("fallbackEffort").is_some());
    assert!(md_json["profiles"]["root"].get("effectiveDefaultEffort").is_none());
    let _cb: BindingFallbackFn = Arc::new(|ctx: &BindingFallbackContext| {
        let _ = (ctx.reason, ctx.phase);
        if ctx.reason == BindingFallbackReason::ModelUnavailable
            && ctx.phase == BindingFallbackPhase::SurfaceUpdate
        {
            BindingFallbackDecision::fallback()
                .clear_effort()
                .clear_max_output_tokens()
        } else {
            BindingFallbackDecision::reject()
        }
    });
    let _fb_policies = (
        BindingFallbackPolicy::Fallback,
        BindingFallbackPolicy::Strict,
        BindingFallbackPolicy::custom(|_| BindingFallbackDecision::fallback()),
    );
    let _opts_with_fb = AgentServerOptions::new(v17_dir.path(), vec![], vec![])
        .with_binding_fallback(BindingFallbackPolicy::Strict)
        .with_model_error_policy(ModelErrorPolicy::custom(|ctx: &ModelErrorContext| {
            let _ = (
                ctx.purpose,
                ctx.protocol,
                ctx.default_decision,
                ctx.error.upstream_type(),
                ctx.error.http_status(),
            );
            match ctx.default_decision {
                DefaultModelErrorDecision::Retry { .. } => ModelErrorDecision::use_default(),
                DefaultModelErrorDecision::CompactAndRetry => ModelErrorDecision::compact_and_retry(),
                DefaultModelErrorDecision::Fail => ModelErrorDecision::retry_after(Duration::from_millis(10)),
            }
        }))
        .with_watch(
            WatchServerOptions::new()
                .with_max_queue_items(256)
                .with_max_queue_bytes(2_097_152)
                .with_coalesce_deltas(true),
        );
    let _raw_smoke = UpstreamRawError {
        http_status: Some(502),
        ..Default::default()
    };
    let _policy_types_smoke: (
        ModelErrorPurpose,
        ModelProtocol,
        Option<ModelErrorPolicyFn>,
        Option<ModelErrorSnapshot>,
    ) = (ModelErrorPurpose::Turn, ModelProtocol::ChatCompletions, None, None);
    // v1.2.0 (`session-service@1.2.0`) WatchStream decoupling & bounded configuration exports smoke check
    assert_eq!(WATCH_EVENT_TYPES.len(), 19);
    assert_eq!(DEFAULT_WATCH_QUEUE_ITEMS, 128);
    assert_eq!(MIN_WATCH_QUEUE_ITEMS, 1);
    assert_eq!(MAX_CONFIGURED_WATCH_QUEUE_ITEMS, 16_384);
    assert_eq!(DEFAULT_WATCH_QUEUE_BYTES, 1_048_576);
    assert_eq!(MIN_WATCH_QUEUE_BYTES, 1_024);
    assert_eq!(MAX_CONFIGURED_WATCH_QUEUE_BYTES, 67_108_864);
    assert_eq!(MAX_WATCH_QUEUE_ITEMS, 128);
    assert_eq!(MAX_WATCH_QUEUE_BYTES, 1_048_576);
    let mut w_filtered: WatchStream = v17_sess
        .watch_with(
            WatchOptions::new()
                .with_exclude_types(["delta"])
                .with_max_queue_items(32)
                .with_max_queue_bytes(65_536)
                .with_coalesce_deltas(true),
        )
        .unwrap();
    assert_eq!(w_filtered.next().await.unwrap().unwrap()["type"], json!("snapshot"));
    drop(w_filtered);
    let mut w_conv: WatchStream = v17_sess.conversation("main").unwrap().watch().unwrap();
    assert_eq!(w_conv.next().await.unwrap().unwrap()["type"], json!("snapshot"));
    drop(w_conv);
    let w_conv_no_snap = v17_sess
        .conversation("main")
        .unwrap()
        .watch_with(WatchOptions::new().with_exclude_types(["snapshot"]))
        .unwrap();
    drop(w_conv_no_snap);
    v17_sess.close().await;
    v17_srv.close().await;
    assert!(v17_srv.is_closed());

    println!("CONSUMER_OK calls={calls_before_reopen} replay_calls=0");
}
'''


class CheckFailed(Exception):
    pass


def require(cond: bool, msg: str) -> None:
    if not cond:
        raise CheckFailed(msg)


def run(cmd: list[str], cwd: Path, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd, cwd=str(cwd), env=env, capture_output=True, text=True,
        encoding="utf-8", errors="replace", timeout=TIMEOUT_SECONDS,
    )


def package_fields(manifest: Path) -> dict:
    res = run(
        ["cargo", "metadata", "--no-deps", "--offline", "--format-version", "1", "--manifest-path", str(manifest)],
        manifest.parent,
    )
    require(res.returncode == 0, f"cargo metadata failed:\n{res.stderr.strip()}")
    pkgs = json.loads(res.stdout)["packages"]
    require(len(pkgs) == 1, f"expected 1 package, got {len(pkgs)}")
    return pkgs[0]


def extract_rust_code_blocks(markdown_path: Path) -> list[str]:
    text = markdown_path.read_text(encoding="utf-8")
    return re.findall(r"```rust\r?\n(.*?)\r?\n```", text, flags=re.DOTALL)


def verify() -> int:
    manifest = CRATE_ROOT / "Cargo.toml"
    pkg = package_fields(manifest)
    name, version = pkg["name"], pkg["version"]
    top = f"{name}-{version}"

    workdir = Path(tempfile.mkdtemp(prefix="solaris-rust-pkg-"))
    try:
        pkg_target = workdir / "package-target"
        env = dict(os.environ)
        env["CARGO_TARGET_DIR"] = str(pkg_target)
        res = run(["cargo", "package", "--locked", "--allow-dirty"], CRATE_ROOT, env)
        require(res.returncode == 0, f"cargo package failed:\n{res.stderr.strip()}")

        crate_file = pkg_target / "package" / f"{top}.crate"
        require(crate_file.is_file() and crate_file.stat().st_size > 0, f"missing {crate_file}")

        unpacked = workdir / "unpacked"
        members: list[PurePosixPath] = []
        with tarfile.open(str(crate_file), "r:gz") as tar:
            for m in tar.getmembers():
                p = PurePosixPath(m.name)
                require(bool(p.parts) and not p.is_absolute() and ".." not in p.parts, f"unsafe path {m.name}")
                require(p.parts[0] == top, f"path outside {top}: {m.name}")
                if len(p.parts) > 1 and not m.isdir():
                    members.append(PurePosixPath(*p.parts[1:]))
            tar.extractall(str(unpacked), filter="data")

        crate_dir = unpacked / top
        top_levels = {p.parts[0] for p in members}
        require(top_levels <= ALLOWED_TOP, f"unexpected top-level entries: {sorted(top_levels - ALLOWED_TOP)}")
        for bad, reason in FORBIDDEN_TOP.items():
            require(bad not in top_levels, f"forbidden top-level {bad} ({reason})")
        for p in members:
            for part in p.parts:
                require(part not in FORBIDDEN_COMPONENTS, f"forbidden component {part} in {p}")
        present = {p.as_posix() for p in members}
        for req_entry in REQUIRED_ENTRIES:
            require(req_entry in present, f"missing required crate entry: {req_entry}")
        require((crate_dir / "LICENSE").read_bytes() == (CRATE_ROOT / "LICENSE").read_bytes(), "LICENSE mismatch")

        meta = package_fields(crate_dir / "Cargo.toml")
        require(meta["name"] == name and meta["version"] == version, "metadata name/version mismatch")
        require(meta.get("repository") == EXPECTED_REPOSITORY, f"unexpected repository: {meta.get('repository')}")
        require(meta.get("readme") == "README.md" and meta.get("license") == "Apache-2.0", "missing readme/license")
        require(meta.get("license_file") is None, "license-file must not be set alongside SPDX license")

        quickstart_count = 0
        for label, extra_deps, serde_json_spec in (
            ("default", "", '"1"'),
            (
                "preserve_order",
                'serde_json = { version = "1", features = ["preserve_order"] }\n',
                '{ version = "1", features = ["preserve_order"] }',
            ),
        ):
            consumer = workdir / f"consumer-{label}"
            (consumer / "src").mkdir(parents=True)
            (consumer / "tests").mkdir(parents=True)
            (consumer / "Cargo.toml").write_text(
                CONSUMER_MANIFEST.format(
                    crate=crate_dir.as_posix(),
                    extra_deps=extra_deps,
                    serde_json_spec=serde_json_spec,
                ),
                encoding="utf-8",
            )
            (consumer / "src" / "lib.rs").write_text(CONSUMER_LIBRS, encoding="utf-8")
            (consumer / "tests" / "consumer.rs").write_text(CONSUMER_TEST, encoding="utf-8")

            c_env = dict(os.environ)
            c_env["CARGO_TARGET_DIR"] = str(workdir / f"consumer-target-{label}")
            c_res = run(["cargo", "test", "--test", "consumer", "--", "--nocapture"], consumer, c_env)
            require(
                c_res.returncode == 0 and "CONSUMER_OK" in c_res.stdout,
                f"consumer ({label}) test failed:\n{c_res.stdout}\n{c_res.stderr}",
            )
            if label == "default":
                # Compile every Rust Quickstart fenced block from BOTH packaged README.md and README.zh-CN.md!
                (consumer / "examples").mkdir(parents=True, exist_ok=True)
                qs_env = dict(c_env)
                qs_env["RUSTFLAGS"] = "-D warnings"
                for lang, md_path in (
                    ("en", crate_dir / "README.md"),
                    ("zh", CRATE_ROOT / "README.zh-CN.md"),
                ):
                    require(md_path.is_file(), f"missing README for quickstart check: {md_path}")
                    blocks = extract_rust_code_blocks(md_path)
                    require(
                        len(blocks) >= 1,
                        f"expected at least 1 ```rust Quickstart block in {md_path}",
                    )
                    for idx, src in enumerate(blocks):
                        ex_name = f"quickstart_{lang}_{idx}"
                        ex_file = consumer / "examples" / f"{ex_name}.rs"
                        ex_file.write_text(src + "\n", encoding="utf-8")
                        qs_res = run(["cargo", "check", "--example", ex_name], consumer, qs_env)
                        require(
                            qs_res.returncode == 0,
                            f"README ({lang}) quickstart block #{idx} failed to compile against unpacked .crate:\n{qs_res.stderr}",
                        )
                        quickstart_count += 1

                # Negative freeze checks: ALL Pillar 1 removed/renamed APIs MUST NOT compile!
                for neg_name, neg_src, expected_err in (
                    (
                        "neg_conv_close",
                        "#[allow(dead_code)]\nasync fn bad(h: solaris_agent::ConversationHandle) { let _ = h.close().await; }\n",
                        "no method named `close`",
                    ),
                    (
                        "neg_registry_close",
                        "#[allow(dead_code)]\nasync fn bad(r: solaris_agent::ConversationRegistry) { let _ = r.close(\"x\").await; }\n",
                        "no method named `close`",
                    ),
                    (
                        "neg_session_post_event",
                        "#[allow(dead_code)]\nasync fn bad(s: std::sync::Arc<solaris_agent::Session>, o: solaris_agent::PostToInboxOptions) { let _ = s.post_event(o).await; }\n",
                        "no method named `post_event`",
                    ),
                    (
                        "neg_post_event_options",
                        "#[allow(unused_imports)]\nuse solaris_agent::PostEventOptions;\n",
                        "no `PostEventOptions`",
                    ),
                    (
                        "neg_max_active_children",
                        "#[allow(dead_code)]\nfn bad() { let _ = solaris_agent::DelegationOptions::default().with_max_active_children(2); }\n",
                        "no method named `with_max_active_children`",
                    ),
                    (
                        "neg_effort_inherit",
                        "#[allow(dead_code)]\nfn bad() -> solaris_agent::EffortOverride { solaris_agent::EffortOverride::Inherit }\n",
                        "named `Inherit` found for enum",
                    ),
                    (
                        "neg_max_output_inherit",
                        "#[allow(dead_code)]\nfn bad() -> solaris_agent::MaxOutputTokensOverride { solaris_agent::MaxOutputTokensOverride::Inherit }\n",
                        "named `Inherit` found for enum",
                    ),
                    (
                        "neg_recall_synthesis",
                        "#[allow(dead_code)]\nfn bad() -> solaris_agent::ContextOptions { solaris_agent::ContextOptions { recall_synthesis: Some(true), ..Default::default() } }\n",
                        "no field named `recall_synthesis`",
                    ),
                    (
                        "neg_model_error_purpose_recall",
                        "#[allow(dead_code)]\nfn bad() -> solaris_agent::ModelErrorPurpose { solaris_agent::ModelErrorPurpose::Recall }\n",
                        "named `Recall` found for enum",
                    ),
                ):
                    neg_file = consumer / "tests" / f"{neg_name}.rs"
                    neg_file.write_text(neg_src, encoding="utf-8")
                    neg_res = run(["cargo", "check", "--test", neg_name], consumer, c_env)
                    neg_file.unlink(missing_ok=True)
                    require(
                        neg_res.returncode != 0 and expected_err in neg_res.stderr,
                        f"negative freeze check {neg_name} unexpectedly passed or wrong error:\n{neg_res.stderr}",
                    )
        prompts = sum(
            1 for p in present
            if p.startswith("src/runtime/prompts/") and p.endswith(".md") and not p.endswith("/README.md")
        )
        print(
            f"package-check: OK {crate_file.name} version={version} "
            f"entries={len(members)} prompts={prompts} quickstarts={quickstart_count} "
            f"out-of-tree consumer (default + preserve_order) verified"
        )
        return 0
    finally:
        shutil.rmtree(str(workdir), ignore_errors=True)


if __name__ == "__main__":
    try:
        raise SystemExit(verify())
    except CheckFailed as exc:
        print(f"package-check: FAILED: {exc}", file=sys.stderr)
        raise SystemExit(1)
