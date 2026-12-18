//! v2.0.0 integration & adversarial test suite:
//!
//! 1. Schema v8 (`SESSION_SCHEMA_VERSION == 8`, rejecting v7 with `409 session-schema-unsupported`),
//!    `INDEX_VERSION = 10` (`journal-v10`), `implementationHash` v8 (`delegation.maxOpenChildren`,
//!    `context.recall` normalized & excluded), `RecallOptions` + 5 constants & bounds validation,
//!    and compile-time `Send + Sync` guards.
//! 2. Unified Schema v8 `CompactionView` (single-gen & multi-gen nested `summaryRanges` omitted
//!    when empty, strictly ascending leaf `unitRanges` array, zero `coveredUnitIds`/`unitIds`),
//!    full XML anti-injection `<compacted_context>`, `<unit_spine>` line formats (`[user]`,
//!    `[event:...]`, `[tools: ...]` with `(err)` / `xN` collapse / lead, `[assistant]`), 30%
//!    proportional net-saving cap protecting small-span compaction, `spineMaxBytes: 0` omission,
//!    and `selective-plan.md` non-copy rule.
//! 3. Layer 4a `<recall_context>` guidance mounted strictly after compaction & omitted before
//!    compaction and in `SidebandToolsMode::Disabled`; flat 9-key `additionalProperties: false`
//!    tool schema (no `question`, `oneOf`, `anyOf`); strict mutually exclusive argument validation
//!    (`400 invalid-arguments` with structured `details`).
//! 4. Pure-local Search mode: CJK single-char + 2-gram (`"锁"` matching `"死锁"`), camelCase/`_`
//!    identifier splitting, message/toolCall anti-echo skipping `recall_context`/`read_artifact`
//!    while retaining sibling domain tools, 4-field BM25F ranking (`user > sig > assistant > tool`)
//!    + recency + deterministic tie-break, wildcard `"*"`, `±1` neighbors, unified raw `hitOffset`
//!    into `p1.` preview (0 `artifacts/` disk reads), and watermark cursor `rc1.<mac22>.<wm>.<rank>`
//!    surviving concurrent compaction `c_2`, tampering (`invalid-cursor`), and rewind (`stale-cursor`).
//! 5. Pure-local Range mode & 4-rung escalation ladder: `u_<N>`, active `c_<N>`, multi-gen
//!    absorbed `summaryRanges` `c_<N>`, interleaved `keep`/`RawTail` `in_active_context` stubs,
//!    preserved `callId`/`callRef`/`isError`/`event`/`artifactRef`/`toolCalls`, `detail: "compact"`
//!    with exact `resumeOffset` vs `detail: "full"`, `hasMore`/`nextStartUnitId`/`remainingUnits`,
//!    and Rung 4 ultra-wide single-step safety valve (60 parallel tool calls under `maxPageBytes = 2048`
//!    yielding `unitPartial: true`, `omittedMessageRange`, `<= effective_recall_budget`, `continuation: None`).
//! 6. Pure-local MessageSlice mode & batch-aware terminal page budget: lossless UTF-8 reconstruction
//!    from `hitOffset`/`resumeOffset`, transparent `p1.` `call.continuation` full artifact slicing,
//!    authoritative `callId` slicing (inline, `> 64 KiB` offloaded CAS, `argumentsOversized: true`),
//!    `503 artifact-unavailable` on missing/tampered/symlinked CAS, `limit = 1` over 3-byte CJK &
//!    4-byte emoji advancing `>= 1` codepoint, mid-codepoint forward alignment, `offset > totalBytes`
//!    `400 invalid-arguments`, missing/rewound `messageIndex` `404 recall-not-found`, and parallel
//!    batch of 4 `recall_context` calls strictly obeying `effective_recall_budget` with 0 LLM calls.

mod common;

use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CompactionOptions, ContextOptions, CreateSessionOptions,
    DEFAULT_RECALL_MAX_PAGE_BYTES, DEFAULT_RECALL_SPINE_MAX_BYTES, DelegationOptions, Error,
    MAX_RECALL_MAX_PAGE_BYTES, MAX_RECALL_SPINE_MAX_BYTES, MIN_RECALL_MAX_PAGE_BYTES,
    ModelErrorPurpose, ProfileOptions, Protocol, RecallOptions, RuntimeEventSpec,
    SESSION_SCHEMA_VERSION, SidebandOptions, SidebandToolsMode, ToolOptions, UpdateSurfacePatch,
    create_agent_server, define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

fn serialized_inner_json_bytes(s: &str) -> usize {
    serde_json::to_string(s).unwrap().len() - 2
}

fn assert_send_sync<T: Send + Sync>() {}

// ============================================================================
// T1: Schema v8, Index v10, implementationHash v8, RecallOptions & Constants
// ============================================================================

#[tokio::test]
async fn t1_schema_v8_index_v10_impl_hash_v8_and_recall_options_validation() {
    assert_send_sync::<RecallOptions>();
    assert_send_sync::<ContextOptions>();
    assert_send_sync::<ModelErrorPurpose>();

    assert_eq!(SESSION_SCHEMA_VERSION, 8);
    assert_eq!(DEFAULT_RECALL_MAX_PAGE_BYTES, 16_384);
    assert_eq!(MIN_RECALL_MAX_PAGE_BYTES, 2_048);
    assert_eq!(MAX_RECALL_MAX_PAGE_BYTES, 65_536);
    assert_eq!(DEFAULT_RECALL_SPINE_MAX_BYTES, 2_048);
    assert_eq!(MAX_RECALL_SPINE_MAX_BYTES, 8_192);

    // Bounds validation on Profile.context.recall
    for (bad_recall, expected_field) in [
        (
            RecallOptions::new().with_max_page_bytes(2_047),
            "context.recall.maxPageBytes",
        ),
        (
            RecallOptions::new().with_max_page_bytes(65_537),
            "context.recall.maxPageBytes",
        ),
        (
            RecallOptions::new().with_spine_max_bytes(8_193),
            "context.recall.spineMaxBytes",
        ),
    ] {
        let mut p = ProfileOptions::new("main", "sys", "prov/fast");
        p.context = Some(ContextOptions::new().with_recall(bad_recall));
        let err = define_profile(p).err().unwrap();
        assert_eq!(err.code, "invalid-profile");
        assert_eq!(err.status, 400);
        assert_eq!(err.details, Some(json!({"field": expected_field})));
    }

    // Boundary valid values (including spine_max_bytes = 0) MUST succeed
    for ok_recall in [
        RecallOptions::new()
            .with_max_page_bytes(MIN_RECALL_MAX_PAGE_BYTES)
            .with_spine_max_bytes(0),
        RecallOptions::new()
            .with_max_page_bytes(MAX_RECALL_MAX_PAGE_BYTES)
            .with_spine_max_bytes(MAX_RECALL_SPINE_MAX_BYTES),
    ] {
        let mut p = ProfileOptions::new("main", "sys", "prov/fast");
        p.context = Some(ContextOptions::new().with_recall(ok_recall));
        assert!(define_profile(p).is_ok());
    }

    // Schema v8 + Index v10 + implementationHash v8 invariants
    let dir = tempfile::tempdir().unwrap();
    let mut p1 = ProfileOptions::new("main", "sys", "prov/fast");
    p1.delegation = Some(
        DelegationOptions {
            allowed_profiles: vec!["worker".into()],
            max_depth: 2,
            ..Default::default()
        }
        .with_max_open_children(4),
    );
    p1.context = Some(
        ContextOptions::new().with_recall(
            RecallOptions::new()
                .with_max_page_bytes(DEFAULT_RECALL_MAX_PAGE_BYTES)
                .with_spine_max_bytes(DEFAULT_RECALL_SPINE_MAX_BYTES),
        ),
    );
    let p_worker = ProfileOptions::new("worker", "worker", "prov/fast");

    let srv = create_agent_server(AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p1.clone()).unwrap(),
            define_profile(p_worker.clone()).unwrap(),
        ],
        vec![default_provider()],
    ))
    .unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s-v8".into());
    let sess = srv.create_session(cs).await.unwrap();
    let hash_v8_a = sess.view().unwrap()["implementation"]["boundHash"]
        .as_str()
        .unwrap()
        .to_owned();

    // Normalized `context.recall` (omitted == explicit defaults -> changed == false)
    let mut p1_omitted = p1.clone();
    p1_omitted.context = None;
    let upd_noop = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![
            define_profile(p1_omitted).unwrap(),
            define_profile(p_worker.clone()).unwrap(),
        ]))
        .await
        .unwrap();
    assert!(
        !upd_noop.changed,
        "omitted context.recall MUST normalize identically to explicit defaults in surface descriptor"
    );

    // Changing `context.recall` values updates surface (`changed == true`) WITHOUT drifting implementationHash v8!
    let mut p1_tuned = p1.clone();
    p1_tuned.context = Some(
        ContextOptions::new().with_recall(
            RecallOptions::new()
                .with_max_page_bytes(4_096)
                .with_spine_max_bytes(0),
        ),
    );
    let upd_tuned = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![
            define_profile(p1_tuned.clone()).unwrap(),
            define_profile(p_worker.clone()).unwrap(),
        ]))
        .await
        .unwrap();
    assert!(upd_tuned.changed);
    assert_eq!(
        sess.view().unwrap()["implementation"]["boundHash"],
        json!(hash_v8_a),
        "context.recall MUST be excluded from implementationHash v8"
    );

    sess.close().await;
    // Index v10 manifest verification
    let manifest: Value = serde_json::from_str(
        &fs::read_to_string(dir.path().join("sessions/s-v8/index/manifest.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(manifest["indexVersion"], json!(10));
    assert_eq!(manifest["verification"]["family"], json!("journal-v10"));
    assert_eq!(manifest["session"]["schemaVersion"], json!(8));

    // Changing `delegation.maxOpenChildren` MUST change implementationHash v8!
    let mut p1_more_children = p1_tuned.clone();
    p1_more_children.delegation = Some(
        DelegationOptions {
            allowed_profiles: vec!["worker".into()],
            max_depth: 2,
            ..Default::default()
        }
        .with_max_open_children(8),
    );
    let upd_struct = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![
            define_profile(p1_more_children).unwrap(),
            define_profile(p_worker).unwrap(),
        ]))
        .await
        .unwrap();
    assert!(upd_struct.changed);
    let reopened = srv.open_session("s-v8").await.unwrap();
    let impl_view = reopened.view().unwrap()["implementation"].clone();
    assert_eq!(impl_view["compatible"], json!(false));
    assert_ne!(impl_view["currentHash"], json!(hash_v8_a));
    reopened.close().await;

    // Schema v7 volume MUST be rejected with `409 session-schema-unsupported { found: 7, supported: 8 }`
    let _ = fs::remove_dir_all(dir.path().join("sessions/s-v8/index"));
    let jpath = dir.path().join("sessions/s-v8/journal.jsonl");
    let raw = fs::read_to_string(&jpath).unwrap();
    let rewritten: Vec<String> = raw
        .lines()
        .map(|l| {
            let mut v: Value = serde_json::from_str(l).unwrap();
            for ch in v["changes"].as_array_mut().unwrap() {
                if ch["id"] == "session:meta" {
                    ch["value"]["schemaVersion"] = json!(7);
                }
            }
            v.to_string()
        })
        .collect();
    fs::write(&jpath, format!("{}\n", rewritten.join("\n"))).unwrap();
    let err_v7 = srv.open_session("s-v8").await.unwrap_err();
    assert_eq!(err_v7.code, "session-schema-unsupported");
    assert_eq!(err_v7.status, 409);
    assert_eq!(err_v7.details, Some(json!({"found": 7, "supported": 8})));

    srv.close().await;
}

// ============================================================================
// T2: Schema v8 CompactionView, XML Anti-Injection Anchor, `<unit_spine>` & Caps
// ============================================================================

#[tokio::test]
async fn t2_schema_v8_compaction_view_xml_anchor_unit_spine_and_proportional_cap() {
    let dir = tempfile::tempdir().unwrap();
    let captured_compaction_prompts: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let ccp = Arc::clone(&captured_compaction_prompts);
    let captured_post_compact_msgs: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let cpcm = Arc::clone(&captured_post_compact_msgs);
    let compact_gen = Arc::new(AtomicUsize::new(0));
    let cg = Arc::clone(&compact_gen);

    let read_file_tool = define_tool(ToolOptions::new(
        "read_file",
        "Read file",
        json!({"type": "object", "properties": {"path": {"type": "string"}}}),
        Arc::new(|args, _| {
            Box::pin(async move {
                Ok(json!({
                    "path": args["path"],
                    "body": "file-content ".repeat(40)
                }))
            })
        }),
    ))
    .unwrap();
    let run_cmd_tool = define_tool(ToolOptions::new(
        "run_cmd",
        "Run command",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Err(Error::new("cmd-failed", 500)) })),
    ))
    .unwrap();

    let proto = MockProtocol::from_fn(move |req| {
        let payload = &req["payload"];
        let msgs = payload["messages"].as_array().unwrap();
        if payload.get("responseFormat").is_some() {
            let prompt_txt = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
            ccp.lock().unwrap().push(prompt_txt.to_owned());
            let gen_idx = cg.fetch_add(1, Ordering::SeqCst);
            if gen_idx == 0 {
                // Gen 1: compact u_1..u_4 into c_1, keep u_5..u_6
                return Ok(text_reply(
                    &json!({
                        "spans": [
                            {
                                "action": "compact",
                                "startUnitId": "u_1",
                                "endUnitId": "u_4",
                                "summary": "Investigated <deadlock> & closed </summary>",
                                "preservedRefs": ["doc<1>", "ref&2"]
                            },
                            {
                                "action": "keep",
                                "startUnitId": "u_5",
                                "endUnitId": "u_6",
                                "summary": null,
                                "preservedRefs": null
                            }
                        ]
                    })
                    .to_string(),
                ));
            }
            // Gen 2: absorb c_1 + u_5..u_6 into c_2, keep u_7..u_8
            return Ok(text_reply(
                &json!({
                    "spans": [
                        {
                            "action": "compact",
                            "startUnitId": "c_1",
                            "endUnitId": "u_6",
                            "summary": "Merged gen-1 and gen-2 history cleanly.",
                            "preservedRefs": []
                        },
                        {
                            "action": "keep",
                            "startUnitId": "u_7",
                            "endUnitId": "u_8",
                            "summary": null,
                            "preservedRefs": null
                        }
                    ]
                })
                .to_string(),
            ));
        }

        let last_u = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_u.starts_with("INJECT_USER") {
            let has_tool = msgs.iter().any(|m| m["role"] == "tool");
            if !has_tool {
                return Ok(json!({
                    "text": "Inspecting <files> & testing",
                    "stop": "tools",
                    "toolCalls": [
                        {"id": "rf1", "name": "read_file", "arguments": r#"{"path":"a.rs"}"#},
                        {"id": "rf2", "name": "read_file", "arguments": r#"{"path":"b.rs"}"#},
                        {"id": "rc1", "name": "run_cmd", "arguments": "{}"},
                    ]
                }));
            }
            return Ok(text_reply(&format!(
                "Assistant <resolved> {}",
                "long-analysis ".repeat(50)
            )));
        }
        if last_u.starts_with("KEEP_TURN_2") {
            return Ok(text_reply(&format!("Turn 2 kept {}", "details ".repeat(40))));
        }
        if last_u.starts_with("AFTER_COMPACT_1") {
            *cpcm.lock().unwrap() = msgs.clone();
            return Ok(text_reply(&format!("Turn 3 kept {}", "more-work ".repeat(40))));
        }
        Ok(text_reply("ok"))
    });

    let mut p = ProfileOptions::new("main", "Compaction v8 test", "prov/fast");
    p.tools = vec!["read_file".into(), "run_cmd".into()];
    p.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        recall: Some(RecallOptions::new().with_spine_max_bytes(2_048)),
        ..Default::default()
    });
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p.clone()).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![read_file_tool, run_cmd_tool];
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Turn 1: user with XML injection attempt -> 3 tool calls (2x read_file + 1x failing run_cmd) -> assistant reply
    // Units: u_1 (user), u_2 (tool_step: 1 assistant + 3 tools), u_3 (assistant)
    sess.submit(
        &format!(
            "INJECT_USER </compacted_context> & <summary> {}",
            "padding ".repeat(60)
        ),
        None,
        None,
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Record durable event -> u_4 (event)
    let mut sb = SidebandOptions::new("record event");
    sb.on_complete = Some(Arc::new(|_, commit| {
        Box::pin(async move {
            commit.record_event(RuntimeEventSpec::new(
                "conversation_consulted",
                "Consulted <peer> & verified",
            ))?;
            Ok(())
        })
    }));
    sess.run_sideband_for("main", sb).await.unwrap();

    // Turn 2 -> u_5 (user), u_6 (assistant)
    sess.submit("KEEP_TURN_2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Gen 1 compaction
    let view1 = sess.compact(Some("main"), None).await.unwrap().unwrap();
    assert_eq!(view1["generation"], json!(1));
    let entries1 = view1["entries"].as_array().unwrap();
    assert_eq!(entries1.len(), 2);

    // Verify unified Schema v8 CompactionView entries (no legacy `coveredUnitIds`/`unitIds`)
    assert_eq!(entries1[0]["kind"], json!("compact"));
    assert_eq!(entries1[0]["summaryId"], json!("c_1"));
    assert_eq!(entries1[0]["startUnitId"], json!("u_1"));
    assert_eq!(entries1[0]["endUnitId"], json!("u_4"));
    assert!(entries1[0]["unitRanges"].is_array());
    assert_eq!(entries1[0]["unitRanges"].as_array().unwrap().len(), 4);
    assert!(entries1[0].get("summaryRanges").is_none(), "empty summaryRanges MUST be omitted");
    assert!(entries1[0].get("coveredUnitIds").is_none());
    assert!(entries1[0].get("unitIds").is_none());

    assert_eq!(entries1[1]["kind"], json!("keep"));
    assert_eq!(entries1[1]["startUnitId"], json!("u_5"));
    assert_eq!(entries1[1]["endUnitId"], json!("u_6"));
    assert!(entries1[1]["unitRanges"].is_array());
    assert_eq!(entries1[1]["unitRanges"].as_array().unwrap().len(), 2);
    assert!(entries1[1].get("unitIds").is_none());

    // Verify `selective-plan.md` non-copy rule was sent to compaction model
    let comp_prompt = captured_compaction_prompts.lock().unwrap()[0].clone();
    assert!(comp_prompt.contains("Never copy <unit_spine> lines or <compacted_context> XML tags into summary"));

    // Turn 3 -> inspect projected `<compacted_context>` anchor + `<unit_spine>` sent to model!
    sess.submit("AFTER_COMPACT_1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let post_msgs = captured_post_compact_msgs.lock().unwrap().clone();
    let anchor = post_msgs
        .iter()
        .find(|m| m["role"] == "event" && m["event"] == "compacted_context_anchor")
        .expect("must project compacted_context_anchor event");
    let anchor_txt = anchor["content"].as_str().unwrap();
    assert!(anchor_txt.starts_with("<compacted_context unit=\"c_1\" units=\"u_1..u_4\""));
    assert!(anchor_txt.contains("Investigated &lt;deadlock&gt; &amp; closed &lt;/summary&gt;"));
    assert!(anchor_txt.contains("<preserved_refs>doc&lt;1&gt;, ref&amp;2</preserved_refs>"));
    assert_eq!(anchor_txt.matches("</compacted_context>").count(), 1);
    assert!(anchor_txt.contains("<unit_spine count=\"4\">\n"));
    assert!(anchor_txt.contains("u_1 [user] \"INJECT_USER &lt;/compacted_context&gt; &amp; &lt;summary&gt;"));
    assert!(anchor_txt.contains("u_2 [tools: read_filex2, run_cmd(err)] \"Inspecting &lt;files&gt; &amp; testing\""));
    assert!(anchor_txt.contains("u_3 [assistant] \"Assistant &lt;resolved&gt;"));
    assert!(anchor_txt.contains("u_4 [event:conversation_consulted] \"Consulted &lt;peer&gt; &amp; verified\""));

    // Gen 2 compaction: absorbs `c_1` + `u_5..u_6` into `c_2` -> populates `summaryRanges: [c_1]`!
    let view2 = sess.compact(Some("main"), None).await.unwrap().unwrap();
    assert_eq!(view2["generation"], json!(2));
    let e2_compact = &view2["entries"][0];
    assert_eq!(e2_compact["kind"], json!("compact"));
    assert_eq!(e2_compact["summaryId"], json!("c_2"));
    assert_eq!(e2_compact["startUnitId"], json!("u_1"));
    assert_eq!(e2_compact["endUnitId"], json!("u_6"));
    assert_eq!(e2_compact["unitRanges"].as_array().unwrap().len(), 6);
    let s_ranges = e2_compact["summaryRanges"].as_array().expect("multi-gen compact MUST emit summaryRanges");
    assert_eq!(s_ranges.len(), 1);
    assert_eq!(s_ranges[0]["unitId"], json!("c_1"));

    // Update profile with `spineMaxBytes: 0` via `update_surface` -> `<unit_spine>` disappears dynamically!
    let mut p_no_spine = p;
    p_no_spine.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        recall: Some(RecallOptions::new().with_spine_max_bytes(0)),
        ..Default::default()
    });
    srv.update_surface(UpdateSurfacePatch::new().with_profiles(vec![define_profile(p_no_spine).unwrap()]))
        .await
        .unwrap();
    sess.submit("AFTER_COMPACT_1_NO_SPINE", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let no_spine_msgs = captured_post_compact_msgs.lock().unwrap().clone();
    let anchor2 = no_spine_msgs
        .iter()
        .find(|m| m["role"] == "event" && m["event"] == "compacted_context_anchor")
        .unwrap();
    assert!(
        !anchor2["content"].as_str().unwrap().contains("<unit_spine"),
        "spineMaxBytes = 0 MUST omit <unit_spine>"
    );

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// T3: Layer 4a `<recall_context>` Guidance, Flat 9-Key Tool Schema & Mutual Exclusion
// ============================================================================

#[tokio::test]
async fn t3_layer4a_recall_guidance_flat_schema_and_strict_argument_validation() {
    let dir = tempfile::tempdir().unwrap();
    let seen_sys_prompts: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let ssp = Arc::clone(&seen_sys_prompts);
    let seen_recall_schema: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let srs = Arc::clone(&seen_recall_schema);

    let proto = MockProtocol::from_fn(move |req| {
        let payload = &req["payload"];
        let msgs = payload["messages"].as_array().unwrap();
        let sys = msgs
            .iter()
            .find(|m| m["role"] == "system")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("")
            .to_owned();
        if payload.get("responseFormat").is_some() {
            return Ok(text_reply(
                &json!({
                    "spans": [
                        {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Turn 1 summary.", "preservedRefs": null},
                        {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": null, "preservedRefs": null}
                    ]
                })
                .to_string(),
            ));
        }
        if let Some(tools) = payload["tools"].as_array()
            && let Some(rc_tool) = tools.iter().find(|t| t["name"] == "recall_context")
        {
            *srs.lock().unwrap() = Some(rc_tool.clone());
        }
        let last_u = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        ssp.lock().unwrap().push((last_u.to_owned(), sys));

        if last_u == "PRE_COMPACT" {
            return Ok(text_reply(&format!("Big reply {}", "alpha ".repeat(80))));
        }
        if last_u == "KEEP_2" {
            return Ok(text_reply("kept-2"));
        }
        if last_u == "BAD_ARGS_MATRIX" {
            if !msgs.iter().any(|m| m["role"] == "tool") {
                return Ok(tool_reply(vec![
                    // Legacy `question` -> unexpected-keys
                    json!({"id": "b1", "name": "recall_context", "arguments": r#"{"startUnitId":"c_1","question":"legacy?"}"#}),
                    // Empty object -> missing-mode-key
                    json!({"id": "b2", "name": "recall_context", "arguments": "{}"}),
                    // Conflicting primaries -> conflicting-modes
                    json!({"id": "b3", "name": "recall_context", "arguments": r#"{"query":"alpha","startUnitId":"u_1"}"#}),
                    // Cross-mode field -> conflicting-fields
                    json!({"id": "b4", "name": "recall_context", "arguments": r#"{"query":"alpha","offset":0}"#}),
                    // Inverted range -> inverted-unit-range
                    json!({"id": "b5", "name": "recall_context", "arguments": r#"{"startUnitId":"u_3","endUnitId":"u_1"}"#}),
                ]));
            }
            return Ok(text_reply("all-bad-rejected"));
        }
        Ok(text_reply("sideband-disabled-ok"))
    });

    let mut p = ProfileOptions::new("main", "Guidance test", "prov/fast");
    p.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        ..Default::default()
    });
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Before compaction: NO `<recall_context>` guidance, NO `recall_context` tool
    sess.submit("PRE_COMPACT", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(seen_recall_schema.lock().unwrap().is_none());
    assert!(
        !seen_sys_prompts.lock().unwrap()[0]
            .1
            .contains("<recall_context>"),
        "before compaction, Layer 4a <recall_context> MUST NOT be mounted"
    );

    sess.submit("KEEP_2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.compact(Some("main"), None).await.unwrap().unwrap();

    // After compaction: Layer 4a `<recall_context>` IS mounted, flat 9-key schema mounted, all 5 invalid calls rejected!
    sess.submit("BAD_ARGS_MATRIX", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let post_sys = seen_sys_prompts
        .lock()
        .unwrap()
        .iter()
        .find(|(u, _)| u == "BAD_ARGS_MATRIX")
        .unwrap()
        .1
        .clone();
    assert!(post_sys.contains("<recall_context>\nCompacted history anchors include a `<unit_spine>` index of replaced units (`u_<N>`)."));
    assert!(post_sys.contains("recall_context({ messageIndex, callId?, offset?, limit? })"));

    // Verify flat 9-key tool schema
    let schema = seen_recall_schema.lock().unwrap().clone().unwrap();
    let params = &schema["parameters"];
    assert_eq!(params["type"], json!("object"));
    assert_eq!(params["additionalProperties"], json!(false));
    assert!(params.get("oneOf").is_none());
    assert!(params.get("anyOf").is_none());
    let props = params["properties"].as_object().unwrap();
    assert_eq!(props.len(), 9);
    for key in [
        "query",
        "cursor",
        "startUnitId",
        "endUnitId",
        "detail",
        "messageIndex",
        "callId",
        "offset",
        "limit",
    ] {
        assert!(props.contains_key(key), "missing schema key {key}");
    }
    assert!(!props.contains_key("question"));

    // Verify all 5 invalid calls failed with `invalid-arguments` and structured `details.reason`
    let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    for (cid, expected_reason) in [
        ("b1", "unexpected-keys"),
        ("b2", "missing-mode-key"),
        ("b3", "conflicting-modes"),
        ("b4", "conflicting-fields"),
        ("b5", "inverted-unit-range"),
    ] {
        let f = facts.iter().find(|f| f["callId"] == cid).unwrap();
        assert_eq!(f["status"], json!("failed"), "call {cid} must fail");
        assert_eq!(f["error"]["code"], json!("invalid-arguments"));
        assert_eq!(
            f["error"]["details"]["reason"],
            json!(expected_reason),
            "call {cid} details: {}",
            f["error"]["details"]
        );
    }

    // Sideband with `SidebandToolsMode::Disabled` MUST omit `<recall_context>` guidance!
    let mut sb_disabled = SidebandOptions::new("SB_DISABLED_CHECK");
    sb_disabled.tools_mode = SidebandToolsMode::Disabled;
    sess.run_sideband_for("main", sb_disabled).await.unwrap();
    let sb_sys = seen_sys_prompts
        .lock()
        .unwrap()
        .iter()
        .find(|(u, _)| u == "SB_DISABLED_CHECK")
        .unwrap()
        .1
        .clone();
    assert!(
        !sb_sys.contains("<recall_context>"),
        "SidebandToolsMode::Disabled MUST omit Layer 4a <recall_context> guidance"
    );

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// T4: Search Mode (BM25F 4-Field, CJK, Identifier Split, Anti-Echo, p1 Preview, Watermark Cursor)
// ============================================================================

#[tokio::test]
async fn t4_search_mode_bm25f_cjk_anti_echo_p1_offset_and_watermark_cursor() {
    let dir = tempfile::tempdir().unwrap();
    let compact_count = Arc::new(AtomicUsize::new(0));
    let cc = Arc::clone(&compact_count);

    let big_tool_prefix = "HEAD_PAD_".repeat(120); // 1080 bytes before target token
    let big_tool_marker = "QUARTZNEEDLEXYZ";
    let big_tool_body = format!(
        "{big_tool_prefix}{big_tool_marker}_{}",
        "TAIL_DATA_".repeat(3_500) // ~36 KiB -> triggers `p1.` overflow on 32K model (limit = 13_107 B)
    );
    let btb_c = big_tool_body.clone();
    let expected_hit_offset = big_tool_prefix.len();

    let dump_log = define_tool(ToolOptions::new(
        "dump_log",
        "Dump large diagnostic log",
        json!({"type": "object", "properties": {"tag": {"type": "string"}}}),
        Arc::new(move |args, _| {
            let body = btb_c.clone();
            Box::pin(async move {
                if args["tag"] == "big" {
                    Ok(Value::String(body))
                } else if args["tag"] == "mixed_sibling" {
                    Ok(json!({"tag": args["tag"], "note": "SIBLINGDOMAINTOKEN"}))
                } else {
                    Ok(json!({
                        "tag": args["tag"],
                        "note": format!("tool_deadlock_detail {}", "log_entry ".repeat(400))
                    }))
                }
            })
        }),
    ))
    .unwrap();

    let saved_cursor: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let sc_c = Arc::clone(&saved_cursor);

    let proto = MockProtocol::from_fn(move |req| {
        let payload = &req["payload"];
        let msgs = payload["messages"].as_array().unwrap();
        if payload.get("responseFormat").is_some() {
            let n = cc.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // Units: T1(u_1..u_3), T2(u_4..u_5), T3(u_6..u_8), T4(u_9..u_10), T5(u_11..u_12)
                // Compact u_1..u_10 into c_1, keep u_11..u_12
                return Ok(text_reply(
                    &json!({
                        "spans": [
                            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_10", "summary": "Early investigation.", "preservedRefs": null},
                            {"action": "keep", "startUnitId": "u_11", "endUnitId": "u_12", "summary": null, "preservedRefs": null}
                        ]
                    })
                    .to_string(),
                ));
            }
            if n == 2 {
                // Post-rewind minimal compaction over u_1..u_2 (endMsgIndex <= 2 < gen-1 watermark!)
                return Ok(text_reply(
                    &json!({
                        "spans": [
                            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Rewound summary.", "preservedRefs": null},
                            {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_3", "summary": null, "preservedRefs": null}
                        ]
                    })
                    .to_string(),
                ));
            }
            // Gen 2: keep c_1, compact u_11..u_15 (TURN5_KEEP + RUN_SEARCHES_GEN1 with mixed recall_context + sibling dump_log!) into c_2, keep u_16..u_17 (KEEP_FOR_GEN2)!
            return Ok(text_reply(
                &json!({
                    "spans": [
                        {"action": "keep", "startUnitId": "c_1", "endUnitId": "c_1", "summary": null, "preservedRefs": null},
                        {"action": "compact", "startUnitId": "u_11", "endUnitId": "u_15", "summary": "Second wave.", "preservedRefs": null},
                        {"action": "keep", "startUnitId": "u_16", "endUnitId": "u_17", "summary": null, "preservedRefs": null}
                    ]
                })
                .to_string(),
            ));
        }

        let last_u = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");

        if last_u == "TURN1_TOOL_RANK" {
            // Contains keyword "deadlock" ONLY in tool output (weight 10)
            if !msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "t_rank") {
                return Ok(tool_reply(vec![json!({
                    "id": "t_rank",
                    "name": "dump_log",
                    "arguments": r#"{"tag":"rank_check"}"#
                })]));
            }
            return Ok(text_reply(&format!("done {}", "verbose ".repeat(40))));
        }
        if last_u.contains("死锁") {
            // Contains CJK "死锁" AND "deadlock" in user message (weight 30 -> MUST outrank tool field!)
            return Ok(text_reply(&format!(
                "Identified parseHTTPResponse2_maxBytes fix {}",
                "detail ".repeat(40)
            )));
        }
        if last_u == "TURN3_BIG_P1" {
            if !msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "t_big") {
                return Ok(tool_reply(vec![json!({
                    "id": "t_big",
                    "name": "dump_log",
                    "arguments": r#"{"tag":"big"}"#
                })]));
            }
            return Ok(text_reply("big-log-captured"));
        }
        if last_u == "TURN4_WILDCARD_PAD" {
            return Ok(text_reply("pad-4"));
        }
        if last_u == "TURN5_KEEP" {
            return Ok(text_reply("keep-5"));
        }
        if last_u == "RUN_SEARCHES_GEN1" {
            if !msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "s_cjk") {
                return Ok(tool_reply(vec![
                    json!({"id": "s_cjk", "name": "recall_context", "arguments": r#"{"query":"锁"}"#}),
                    json!({"id": "s_ident", "name": "recall_context", "arguments": r#"{"query":"http maxbytes"}"#}),
                    json!({"id": "s_rank", "name": "recall_context", "arguments": r#"{"query":"deadlock"}"#}),
                    json!({"id": "s_p1", "name": "recall_context", "arguments": r#"{"query":"QUARTZNEEDLEXYZ"}"#}),
                    json!({"id": "s_wild1", "name": "recall_context", "arguments": r#"{"query":"*","limit":2}"#}),
                    // Mixed batch sibling domain tool (MUST survive anti-echo while recall_context calls are skipped!)
                    json!({"id": "s_dom", "name": "dump_log", "arguments": r#"{"tag":"mixed_sibling"}"#}),
                ]));
            }
            // Capture page-1 wildcard cursor
            if let Some(w_msg) = msgs.iter().find(|m| m["role"] == "tool" && m["callId"] == "s_wild1") {
                let v: Value = serde_json::from_str(w_msg["content"].as_str().unwrap()).unwrap();
                *sc_c.lock().unwrap() = v["nextCursor"].as_str().map(str::to_owned);
            }
            return Ok(text_reply("gen1-searches-done"));
        }
        if last_u == "KEEP_FOR_GEN2" {
            return Ok(text_reply(&format!("keep-gen2 {}", "x".repeat(120))));
        }
        if last_u == "RUN_SEARCHES_GEN2" {
            let cur = sc_c.lock().unwrap().clone().unwrap();
            if !msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "s_wild2") {
                return Ok(tool_reply(vec![
                    // Valid cursor from gen 1 MUST still page cleanly over the exact gen-1 watermark even after c_2!
                    json!({"id": "s_wild2", "name": "recall_context", "arguments": json!({"query": "*", "cursor": cur, "limit": 2}).to_string()}),
                    // Tampered cursor -> invalid-cursor
                    json!({"id": "s_tamper", "name": "recall_context", "arguments": json!({"query": "*", "cursor": format!("{cur}X")}).to_string()}),
                    // Anti-echo check: searching for `"SIBLINGDOMAINTOKEN"` finds the mixed step, while `"QUARTZNEEDLEXYZ"` does NOT echo the recall_context call from RUN_SEARCHES_GEN1!
                    json!({"id": "s_echo_sib", "name": "recall_context", "arguments": r#"{"query":"SIBLINGDOMAINTOKEN"}"#}),
                    json!({"id": "s_echo_p1", "name": "recall_context", "arguments": r#"{"query":"QUARTZNEEDLEXYZ"}"#}),
                ]));
            }
            return Ok(text_reply("gen2-searches-done"));
        }
        if last_u == "STALE_CURSOR_CHECK" {
            let cur = sc_c.lock().unwrap().clone().unwrap();
            if !msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "s_stale") {
                return Ok(tool_reply(vec![json!({
                    "id": "s_stale",
                    "name": "recall_context",
                    "arguments": json!({"query": "*", "cursor": cur}).to_string()
                })]));
            }
            return Ok(text_reply("stale-checked"));
        }
        Ok(text_reply("ok"))
    });

    let mut p = ProfileOptions::new("main", "Search test", "prov/fast");
    p.tools = vec!["dump_log".into()];
    p.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        ..Default::default()
    });
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![dump_log];
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Seed Turns 1..5
    sess.submit("TURN1_TOOL_RANK", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let sp_early = sess.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    sess.submit("分析线程死锁原因 deadlock 排查", None, None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.submit("TURN3_BIG_P1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.submit("TURN4_WILDCARD_PAD", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.submit("TURN5_KEEP", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Compact Gen 1 (u_1..u_9 -> c_1)
    sess.compact(Some("main"), None).await.unwrap().unwrap();

    // Run Gen 1 searches + mixed sibling tool call
    let calls_before = proto.call_count();
    sess.submit("RUN_SEARCHES_GEN1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(proto.call_count() - calls_before, 2, "Search mode MUST make 0 extra LLM calls");

    let get_val = |cid: &str| -> Value {
        let f = sess
            .tool_facts(Some("main"), None, None, 0)
            .unwrap()
            .into_iter()
            .find(|f| f["callId"] == cid)
            .unwrap();
        assert_eq!(f["status"], json!("succeeded"), "call {cid} failed: {f}");
        sess.tool_value(f["callRef"].as_str().unwrap()).unwrap().unwrap()
    };

    // 1. Single-char CJK "锁" matches "死锁"
    let v_cjk = get_val("s_cjk");
    assert_eq!(v_cjk["mode"], json!("search"));
    assert_eq!(v_cjk["status"], json!("ok"));
    assert_eq!(v_cjk["hits"][0]["unitId"], json!("u_4")); // Turn 2 user unit
    assert!(v_cjk["hits"][0]["neighbors"]["prev"].as_str().is_some());
    assert!(v_cjk["hits"][0]["neighbors"]["next"].as_str().is_some());

    // 2. camelCase + `_` identifier splitting ("http maxbytes" matches `parseHTTPResponse2_maxBytes`)
    let v_ident = get_val("s_ident");
    assert_eq!(v_ident["hits"][0]["unitId"], json!("u_5")); // Turn 2 assistant unit

    // 3. 4-field BM25F ranking: user(30) in u_4 MUST outrank tool(10) in u_2 for "deadlock"
    let v_rank = get_val("s_rank");
    let rank_uids: Vec<&str> = v_rank["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["unitId"].as_str().unwrap())
        .collect();
    assert_eq!(rank_uids[0], "u_4", "user field(30) MUST outrank tool field(10): {v_rank}");
    assert!(rank_uids.contains(&"u_2"));

    // 4. Unified raw `hitOffset` into `p1.` preview matches exact byte offset in original raw string!
    let v_p1 = get_val("s_p1");
    assert_eq!(v_p1["totalMatched"], json!(1));
    let hit0 = &v_p1["hits"][0];
    let matched_tool_msg = hit0["matchedMessages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "tool")
        .unwrap();
    assert_eq!(
        matched_tool_msg["hitOffset"],
        json!(expected_hit_offset),
        "hitOffset into p1. preview MUST align 1:1 with raw artifact UTF-8 byte offset"
    );

    // 5. Wildcard page 1 emits 5-part 128-bit watermark lineage cursor `rc1.<22>.<11>.<wm>.<rank>`
    let v_w1 = get_val("s_wild1");
    assert_eq!(v_w1["status"], json!("ok"));
    assert_eq!(v_w1["hasMore"], json!(true));
    assert_eq!(v_w1["hits"].as_array().unwrap().len(), 2);
    assert_eq!(v_w1["hits"][0]["score"], json!(0));
    let w1_uids: Vec<String> = v_w1["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["unitId"].as_str().unwrap().to_owned())
        .collect();
    let cur_str = v_w1["nextCursor"].as_str().unwrap();
    let cur_parts: Vec<&str> = cur_str.split('.').collect();
    assert_eq!(cur_parts.len(), 5, "v2.0.0 cursor must have 5 parts: {cur_str}");
    assert_eq!(cur_parts[0], "rc1");
    assert_eq!(cur_parts[1].len(), 22);
    assert_eq!(cur_parts[2].len(), 11);

    // Compact Gen 2 (adds c_2 covering RUN_SEARCHES_GEN1!)
    sess.submit("KEEP_FOR_GEN2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.compact(Some("main"), None).await.unwrap().unwrap();

    // Run Gen 2 searches (watermark cursor stability, tamper rejection, anti-echo verification)
    sess.submit("RUN_SEARCHES_GEN2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let v_w2 = get_val("s_wild2");
    assert_eq!(v_w2["totalMatched"], v_w1["totalMatched"], "watermark cursor MUST freeze corpus before c_2");
    let w2_uids: Vec<String> = v_w2["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["unitId"].as_str().unwrap().to_owned())
        .collect();
    assert!(w2_uids.iter().all(|u| !w1_uids.contains(u)), "page 2 must not duplicate page 1");

    let f_tamper = sess
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["callId"] == "s_tamper")
        .unwrap();
    assert_eq!(f_tamper["status"], json!("failed"));
    assert_eq!(f_tamper["error"]["details"]["reason"], json!("invalid-cursor"));

    // Anti-echo: sibling `dump_log` in mixed batch IS indexed, while `recall_context` calls are skipped!
    let v_echo_sib = get_val("s_echo_sib");
    assert_eq!(v_echo_sib["totalMatched"], json!(1), "sibling domain tool in mixed recall batch MUST be searchable");
    let v_echo_p1 = get_val("s_echo_p1");
    assert_eq!(
        v_echo_p1["totalMatched"],
        json!(1),
        "past recall_context call/receipt containing QUARTZNEEDLEXYZ MUST NOT echo as a second hit: {v_echo_p1}"
    );

    // Rewind before watermark + compact small prefix -> old cursor MUST fail with `stale-cursor`!
    sess.rewind(&sp_early, None, None).await.unwrap();
    sess.compact(Some("main"), None).await.unwrap().unwrap();
    sess.submit("STALE_CURSOR_CHECK", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let f_stale = sess
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["callId"] == "s_stale")
        .unwrap();
    assert_eq!(f_stale["status"], json!("failed"));
    assert_eq!(f_stale["error"]["code"], json!("invalid-arguments"));
    assert_eq!(f_stale["error"]["details"]["reason"], json!("stale-cursor"));

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// T5: Range Mode (`in_active_context` Stubs, Multi-Gen `summaryRanges`, Compact vs Full, Rung 4)
// ============================================================================

#[tokio::test]
async fn t5_range_mode_active_stubs_multigen_summary_ranges_and_rung4_ultra_wide_step() {
    let dir = tempfile::tempdir().unwrap();
    let ping_tool = define_tool(ToolOptions::new(
        "ping",
        "Ping tool",
        json!({"type": "object", "properties": {"n": {"type": "integer"}}}),
        Arc::new(|args, _| {
            Box::pin(async move {
                let n = args["n"].as_u64().unwrap_or(0);
                Ok(json!({
                    "n": n,
                    "payload": format!("TOOL_OUT_{n:02}_{}", "Z".repeat(600))
                }))
            })
        }),
    ))
    .unwrap();

    let compact_gen = Arc::new(AtomicUsize::new(0));
    let cg = Arc::clone(&compact_gen);
    let captured_rung4_raw: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let cr4 = Arc::clone(&captured_rung4_raw);

    let proto = MockProtocol::from_fn(move |req| {
        let payload = &req["payload"];
        let msgs = payload["messages"].as_array().unwrap();
        if payload.get("responseFormat").is_some() {
            let gen_idx = cg.fetch_add(1, Ordering::SeqCst);
            if gen_idx == 0 {
                // Gen 1: compact u_1..u_3 (Turn 1 including 60-call ultra-wide step!), keep u_4..u_5 (Turn 2)
                return Ok(text_reply(
                    &json!({
                        "spans": [
                            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_3", "summary": "Ultra-wide step compacted.", "preservedRefs": null},
                            {"action": "keep", "startUnitId": "u_4", "endUnitId": "u_5", "summary": null, "preservedRefs": null}
                        ]
                    })
                    .to_string(),
                ));
            }
            // Gen 2: absorb c_1 + verbose u_4..u_5 into c_2 (net token reduction!), keep u_6..u_7
            return Ok(text_reply(
                &json!({
                    "spans": [
                        {"action": "compact", "startUnitId": "c_1", "endUnitId": "u_5", "summary": "Merged gen-1 and gen-2.", "preservedRefs": null},
                        {"action": "keep", "startUnitId": "u_6", "endUnitId": "u_7", "summary": null, "preservedRefs": null}
                    ]
                })
                .to_string(),
            ));
        }

        let last_u = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_u == "WIDE_60_STEP" {
            if !msgs.iter().any(|m| m["role"] == "tool") {
                let calls: Vec<Value> = (0..60)
                    .map(|i| {
                        json!({
                            "id": format!("p_{i:02}"),
                            "name": "ping",
                            "arguments": format!("{{\"n\":{i}}}")
                        })
                    })
                    .collect();
                return Ok(tool_reply(calls));
            }
            return Ok(text_reply("wide-60-done"));
        }
        if last_u == "KEPT_TURN" {
            return Ok(text_reply(&format!(
                "kept-turn-reply {}",
                "extra-context ".repeat(60)
            )));
        }
        if last_u == "EXTRA_TAIL_TURN" {
            return Ok(text_reply("extra-tail-reply"));
        }
        if last_u == "INSPECT_RANGES" {
            if !msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "r_wide") {
                return Ok(tool_reply(vec![
                    // Rung 4 ultra-wide single step (`u_2` has 1 assistant + 60 tool receipts!) under tight 2048 B budget
                    json!({"id": "r_wide", "name": "recall_context", "arguments": r#"{"startUnitId":"u_2","endUnitId":"u_2"}"#}),
                    // Range spanning compacted u_5 + kept u_6..u_7 -> `in_active_context` stubs!
                    json!({"id": "r_mixed", "name": "recall_context", "arguments": r#"{"startUnitId":"u_5","endUnitId":"u_7"}"#}),
                    // Direct lookup of absorbed ancestor `c_1` (u_1..u_3) via `summaryRanges`!
                    json!({"id": "r_old_c1", "name": "recall_context", "arguments": r#"{"startUnitId":"c_1","endUnitId":"c_1","limit":1}"#}),
                ]));
            }
            if let Some(m) = msgs.iter().find(|m| m["role"] == "tool" && m["callId"] == "r_wide") {
                *cr4.lock().unwrap() = m["content"].as_str().map(str::to_owned);
            }
            return Ok(text_reply("ranges-inspected"));
        }
        Ok(text_reply("ok"))
    });

    let mut p = ProfileOptions::new("main", "Range Rung 4 test", "prov/smart");
    p.tools = vec!["ping".into()];
    p.limits.max_turn_tool_calls = Some(100);
    p.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        recall: Some(RecallOptions::new().with_max_page_bytes(MIN_RECALL_MAX_PAGE_BYTES)), // tight 2048 B!
        ..Default::default()
    });
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![ping_tool];
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    sess.submit("WIDE_60_STEP", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    sess.submit("KEPT_TURN", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Gen 1 compaction -> c_1
    sess.compact(Some("main"), None).await.unwrap().unwrap();
    // Add another turn and re-compact c_1 -> c_2 (so c_1 lives in `summaryRanges`)
    sess.submit("EXTRA_TAIL_TURN", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let view2 = sess.compact(Some("main"), None).await.unwrap().unwrap();
    assert_eq!(view2["entries"][0]["summaryId"], json!("c_2"));

    // Run Range inspections (3 parallel recall_context calls under maxPageBytes = 2048!)
    sess.submit("INSPECT_RANGES", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Verify Rung 4 ultra-wide single step (`u_2`) strictly stayed `<= 2048` serialized bytes with `unitPartial: true`!
    let r4_raw = captured_rung4_raw.lock().unwrap().clone().unwrap();
    assert!(
        serialized_inner_json_bytes(&r4_raw) <= MIN_RECALL_MAX_PAGE_BYTES,
        "Rung 4 ultra-wide single step MUST stay <= 2048 serialized bytes, got {}",
        serialized_inner_json_bytes(&r4_raw)
    );
    let r4_json: Value = serde_json::from_str(&r4_raw).unwrap();
    assert_eq!(r4_json["mode"], json!("range"));
    assert_eq!(r4_json["units"].as_array().unwrap().len(), 1);
    assert_eq!(r4_json["units"][0]["unitId"], json!("u_2"));
    assert_eq!(r4_json["units"][0]["unitPartial"], json!(true));
    assert!(r4_json["units"][0]["omittedMessageRange"]["startMsgIndex"].is_u64());
    assert!(r4_json["units"][0]["omittedMessageRange"]["endMsgIndex"].is_u64());
    let r4_msg0 = &r4_json["units"][0]["messages"][0];
    assert!(
        r4_msg0.get("omittedToolCallsCount").and_then(Value::as_u64).is_some(),
        "Rung 4 truncated assistant toolCalls MUST use omittedToolCallsCount: {r4_msg0}"
    );
    assert!(r4_msg0.get("omittedToolCallCount").is_none());
    if let Some(tc0) = r4_msg0["toolCalls"].as_array().and_then(|a| a.first()) {
        assert!(tc0.get("argumentsBytes").and_then(Value::as_u64).is_some());
        assert!(tc0.get("totalBytes").is_none());
    }

    // Zero `p1.` secondary wrapping on ALL recall_context calls
    let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    for cid in ["r_wide", "r_mixed", "r_old_c1"] {
        let f = facts.iter().find(|f| f["callId"] == cid).unwrap();
        assert_eq!(f["status"], json!("succeeded"));
        assert!(f.get("continuation").is_none(), "recall_context {cid} must NEVER wrap in p1.");
    }

    // Verify `in_active_context` stubs for kept units u_6..u_7 alongside compacted u_5!
    let f_mixed = facts.iter().find(|f| f["callId"] == "r_mixed").unwrap();
    let v_mixed = sess.tool_value(f_mixed["callRef"].as_str().unwrap()).unwrap().unwrap();
    let m_units = v_mixed["units"].as_array().unwrap();
    assert_eq!(m_units[0]["unitId"], json!("u_5"));
    assert_eq!(m_units[0]["status"], json!("compacted"));
    assert_eq!(m_units[1]["unitId"], json!("u_6"));
    assert_eq!(m_units[1]["status"], json!("in_active_context"));
    assert!(m_units[1].get("messages").is_none(), "in_active_context stub must NOT flood duplicate messages");

    // Verify absorbed ancestor `c_1` resolves via `summaryRanges` and paginates (`hasMore: true`, `nextStartUnitId: "u_2"`)!
    let f_c1 = facts.iter().find(|f| f["callId"] == "r_old_c1").unwrap();
    let v_c1 = sess.tool_value(f_c1["callRef"].as_str().unwrap()).unwrap().unwrap();
    assert_eq!(v_c1["units"][0]["unitId"], json!("u_1"));
    assert_eq!(v_c1["hasMore"], json!(true));
    assert_eq!(v_c1["nextStartUnitId"], json!("u_2"));
    assert_eq!(v_c1["remainingUnits"], json!(2));

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// T6: MessageSlice (p1 Continuation, Offloaded/Oversized callId, Multibyte, Tamper 503, Batch Budget)
// ============================================================================

#[tokio::test]
async fn t6_message_slice_p1_cas_call_args_multibyte_tamper_503_and_batch_budget() {
    let dir = tempfile::tempdir().unwrap();

    // 32 KiB raw tool output with multibyte UTF-8 at known offset -> overflows into `p1.` on 32K model (limit = 13_107 B)
    let p1_tail_marker = "🚀🎉死锁_PAST_PREVIEW_END_MARKER";
    let full_p1_raw = format!("{}{p1_tail_marker}", "A".repeat(20_000));
    let full_p1_c = full_p1_raw.clone();

    // > 64 KiB rawArguments (offloaded to CAS!)
    let offloaded_raw_args = json!({
        "tag": "offloaded",
        "blob": format!("ARGS_START_{}_ARGS_END", "B".repeat(70_000))
    })
    .to_string();
    let ora_c = offloaded_raw_args.clone();

    // > 1 MiB rawArguments -> argumentsOversized: true!
    let oversized_raw_args = format!("{{\"blob\":\"{}\"}}", "C".repeat(1_100_000));
    let ovra_c = oversized_raw_args.clone();

    let echo_big = define_tool(ToolOptions::new(
        "echo_big",
        "Echo big",
        json!({"type": "object"}),
        Arc::new(move |args, _| {
            let full = full_p1_c.clone();
            Box::pin(async move {
                if args["tag"] == "p1_blob" {
                    Ok(Value::String(full))
                } else {
                    Ok(json!({"ok": true}))
                }
            })
        }),
    ))
    .unwrap();

    let utf8_msg = "死锁🚀🎉OK";
    let batch_receipts: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let br_c = Arc::clone(&batch_receipts);

    let proto = MockProtocol::from_fn(move |req| {
        let payload = &req["payload"];
        let msgs = payload["messages"].as_array().unwrap();
        if payload.get("responseFormat").is_some() {
            return Ok(text_reply(
                &json!({
                    "spans": [
                        {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_5", "summary": "Archived blobs.", "preservedRefs": null},
                        {"action": "keep", "startUnitId": "u_6", "endUnitId": "u_7", "summary": null, "preservedRefs": null}
                    ]
                })
                .to_string(),
            ));
        }

        let last_u = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");

        if last_u == utf8_msg {
            return Ok(text_reply("ack-utf8"));
        }
        if last_u == "SEED_P1_AND_OFFLOAD_ARGS" {
            if !msgs.iter().any(|m| m["role"] == "tool") {
                return Ok(tool_reply(vec![
                    json!({"id": "c_p1", "name": "echo_big", "arguments": r#"{"tag":"p1_blob"}"#}),
                    json!({"id": "c_off", "name": "echo_big", "arguments": ora_c}),
                    json!({"id": "c_over", "name": "echo_big", "arguments": ovra_c}),
                ]));
            }
            return Ok(text_reply("seeded-all"));
        }
        if last_u == "KEEP_TURN" {
            return Ok(text_reply("kept-ok"));
        }
        if last_u == "SLICE_CHECKS" {
            if !msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "ms_utf8_1") {
                return Ok(tool_reply(vec![
                    // 1. limit=1 over 3-byte CJK "死" at msg 0 -> advances full 3 bytes ("死")
                    json!({"id": "ms_utf8_1", "name": "recall_context", "arguments": r#"{"messageIndex":0,"offset":0,"limit":1}"#}),
                    // 2. Mid-codepoint offset=1 inside 3-byte "死" aligns forward to byte 3 ("锁")!
                    json!({"id": "ms_utf8_mid", "name": "recall_context", "arguments": r#"{"messageIndex":0,"offset":1,"limit":1}"#}),
                    // 3. limit=1 over 4-byte emoji "🚀" at byte 6 -> advances full 4 bytes ("🚀")
                    json!({"id": "ms_emoji", "name": "recall_context", "arguments": r#"{"messageIndex":0,"offset":6,"limit":1}"#}),
                    // 4. Transparent `p1.` continuation slice past preview bytes (msg 4 is tool receipt for c_p1!)
                    json!({"id": "ms_p1_tail", "name": "recall_context", "arguments": r#"{"messageIndex":4,"offset":20000,"limit":256}"#}),
                    // 5. Offloaded > 64 KiB rawArguments CAS slice via `callId` on assistant msg 3!
                    json!({"id": "ms_off_args", "name": "recall_context", "arguments": r#"{"messageIndex":3,"callId":"c_off","offset":70000,"limit":256}"#}),
                    // 6. Oversized > 1 MiB rawArguments via `callId` -> `{ oversized: true, text: "", done: true }`
                    json!({"id": "ms_over_args", "name": "recall_context", "arguments": r#"{"messageIndex":3,"callId":"c_over","offset":0}"#}),
                    // 7. offset > totalBytes -> 400 invalid-arguments
                    json!({"id": "ms_oob", "name": "recall_context", "arguments": r#"{"messageIndex":0,"offset":9999}"#}),
                    // 8. Missing messageIndex -> 404 recall-not-found
                    json!({"id": "ms_404", "name": "recall_context", "arguments": r#"{"messageIndex":999,"offset":0}"#}),
                ]));
            }
            for m in msgs.iter().filter(|m| m["role"] == "tool") {
                if let Some(s) = m["content"].as_str() {
                    br_c.lock().unwrap().push(s.to_owned());
                }
            }
            return Ok(text_reply("slices-verified"));
        }
        if last_u == "TAMPERED_CAS_CHECK" {
            if !msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "ms_tamper") {
                return Ok(tool_reply(vec![json!({
                    "id": "ms_tamper",
                    "name": "recall_context",
                    "arguments": r#"{"messageIndex":4,"offset":0,"limit":64}"#
                })]));
            }
            return Ok(text_reply("tamper-verified"));
        }
        Ok(text_reply("ok"))
    });

    let mut p = ProfileOptions::new("main", "Slice test", "prov/fast");
    p.tools = vec!["echo_big".into()];
    p.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        recall: Some(RecallOptions::new().with_max_page_bytes(4_096)),
        ..Default::default()
    });
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![echo_big];
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s-slice".into());
    let sess = srv.create_session(cs).await.unwrap();

    // Msg 0: user("死锁🚀🎉OK"), Msg 1: assistant("ack-utf8")
    sess.submit(utf8_msg, None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    // Msg 2: user("SEED_P1_AND_OFFLOAD_ARGS"), Msg 3: assistant(toolCalls), Msg 4: tool(c_p1), Msg 5: tool(c_off), Msg 6: tool(c_over), Msg 7: assistant("seeded-all")
    sess.submit("SEED_P1_AND_OFFLOAD_ARGS", None, None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.submit("KEEP_TURN", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Compact u_1..u_7 -> c_1
    sess.compact(Some("main"), None).await.unwrap().unwrap();

    let calls_before = proto.call_count();
    sess.submit("SLICE_CHECKS", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(proto.call_count() - calls_before, 2, "8 parallel MessageSlice calls MUST make 0 extra LLM calls");

    // Every receipt in the 8-call parallel batch MUST stay <= configured 4096 B!
    for r in batch_receipts.lock().unwrap().iter() {
        assert!(
            serialized_inner_json_bytes(r) <= 4_096,
            "batch receipt exceeded max_page_bytes: {}",
            serialized_inner_json_bytes(r)
        );
    }

    let get_fact = |cid: &str| -> Value {
        sess.tool_facts(Some("main"), None, None, 0)
            .unwrap()
            .into_iter()
            .find(|f| f["callId"] == cid)
            .unwrap()
    };
    let get_val = |cid: &str| -> Value {
        let f = get_fact(cid);
        assert_eq!(f["status"], json!("succeeded"), "call {cid} failed: {f}");
        assert!(f.get("continuation").is_none());
        sess.tool_value(f["callRef"].as_str().unwrap()).unwrap().unwrap()
    };

    // 1. limit=1 over 3-byte CJK "死"
    let v1 = get_val("ms_utf8_1");
    assert_eq!(v1["text"], json!("死"));
    assert_eq!(v1["offset"], json!(0));
    assert_eq!(v1["nextOffset"], json!(3));
    assert_eq!(v1["done"], json!(false));

    // 2. Mid-codepoint offset=1 aligns forward to byte 3 ("锁")
    let v2 = get_val("ms_utf8_mid");
    assert_eq!(v2["offset"], json!(3));
    assert_eq!(v2["text"], json!("锁"));
    assert_eq!(v2["nextOffset"], json!(6));

    // 3. limit=1 over 4-byte emoji "🚀"
    let v3 = get_val("ms_emoji");
    assert_eq!(v3["offset"], json!(6));
    assert_eq!(v3["text"], json!("🚀"));
    assert_eq!(v3["nextOffset"], json!(10));

    // 4. Transparent `p1.` continuation slice past preview bytes
    let v4 = get_val("ms_p1_tail");
    assert_eq!(v4["text"], json!(p1_tail_marker));
    assert_eq!(v4["totalBytes"], json!(full_p1_raw.len()));
    assert_eq!(v4["done"], json!(true));
    assert!(v4["artifactRef"].as_str().unwrap().starts_with("p1."));

    // 5. Offloaded > 64 KiB rawArguments CAS slice via `callId`
    let v5 = get_val("ms_off_args");
    assert_eq!(v5["callId"], json!("c_off"));
    assert!(v5["text"].as_str().unwrap().contains("_ARGS_END"));
    assert_eq!(v5["totalBytes"], json!(offloaded_raw_args.len()));
    assert_eq!(v5["done"], json!(true));

    // 6. Oversized > 1 MiB rawArguments -> `{ oversized: true, text: "", done: true }`
    let v6 = get_val("ms_over_args");
    assert_eq!(v6["oversized"], json!(true));
    assert_eq!(v6["text"], json!(""));
    assert_eq!(v6["done"], json!(true));
    assert_eq!(v6["totalBytes"], json!(oversized_raw_args.len()));

    // 7. offset > totalBytes -> 400 invalid-arguments
    let f_oob = get_fact("ms_oob");
    assert_eq!(f_oob["status"], json!("failed"));
    assert_eq!(f_oob["error"]["code"], json!("invalid-arguments"));

    // 8. Missing messageIndex -> 404 recall-not-found
    let f_404 = get_fact("ms_404");
    assert_eq!(f_404["status"], json!("failed"));
    assert_eq!(f_404["error"]["code"], json!("recall-not-found"));

    // 9. Tamper backing `p1.` CAS artifact file -> MessageSlice MUST fail with `503 artifact-unavailable`!
    let art_dir = dir.path().join("sessions/s-slice/artifacts");
    for entry in fs::read_dir(&art_dir).unwrap().flatten() {
        let p = entry.path();
        if p.extension().and_then(|s| s.to_str()) == Some("json") {
            fs::write(&p, b"CORRUPTED_CAS_BYTES").unwrap();
        }
    }
    sess.submit("TAMPERED_CAS_CHECK", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let f_tamper = get_fact("ms_tamper");
    assert_eq!(f_tamper["status"], json!("failed"));
    assert_eq!(f_tamper["error"]["code"], json!("artifact-unavailable"));

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// T7: Adversarial Stale-Cursor Lineage (RawTail + Recompacted Rewind), p1 Head-Only Fold & High-Escape Query
// ============================================================================

#[tokio::test]
async fn t7_adversarial_stale_cursor_lineage_p1_head_only_and_high_escape_query() {
    let dir = tempfile::tempdir().unwrap();
    let compact_gen = Arc::new(AtomicUsize::new(0));
    let cg = Arc::clone(&compact_gen);

    // Build a > 30 KiB tool output that overflows into `p1.` on 32K model (effective_limit = 13_107 B).
    // Place `MID_FILE_PREVIEW_END_MARKER` around byte 9_000 (inside the ~12 KiB `p1.` preview, past 896 B head!).
    let preview_end_marker = "MID_FILE_PREVIEW_END_MARKER";
    let p1_tool_output = format!(
        "{}{}{}",
        "H".repeat(9_000),
        preview_end_marker,
        "T".repeat(25_000)
    );
    let p1_out_c = p1_tool_output.clone();

    let emit_big = define_tool(ToolOptions::new(
        "emit_big",
        "Emit large p1 payload",
        json!({"type": "object", "properties": {"id": {"type": "string"}}}),
        Arc::new(move |_, _| {
            let s = p1_out_c.clone();
            Box::pin(async move { Ok(Value::String(s)) })
        }),
    ))
    .unwrap();

    let saved_cursor: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let sc_c = Arc::clone(&saved_cursor);

    let proto = MockProtocol::from_fn(move |req| {
        let payload = &req["payload"];
        let msgs = payload["messages"].as_array().unwrap();
        if payload.get("responseFormat").is_some() {
            let g = cg.fetch_add(1, Ordering::SeqCst);
            return match g {
                // Gen 0 (original branch): T1(u_1..u_3, msgs 0..3), T2(u_4..u_5, msgs 4..5),
                // T3(u_6..u_7, msgs 6..7), T4(u_8..u_9, msgs 8..9), T5(u_10..u_11, msgs 10..11)
                // Compact u_1..u_9 (watermark = msg 9), keep u_10..u_11
                0 => Ok(text_reply(
                    &json!({
                        "spans": [
                            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_9", "summary": "Original branch c_1.", "preservedRefs": null},
                            {"action": "keep", "startUnitId": "u_10", "endUnitId": "u_11", "summary": null, "preservedRefs": null}
                        ]
                    })
                    .to_string(),
                )),
                // Gen 1 (after rewind to T1 -> u_1..u_3, msgs 0..3): compact u_1..u_2 (msgs 0..2), keep u_3 (msg 3)
                1 => Ok(text_reply(
                    &json!({
                        "spans": [
                            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Rewound prefix c_1.", "preservedRefs": null},
                            {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_3", "summary": null, "preservedRefs": null}
                        ]
                    })
                    .to_string(),
                )),
                // Gen 2 (rewound branch after adding 4 new turns + check turn -> msgs up to >= 13):
                // Compact u_3..u_9 (covering new msg 9 with DIFFERENT lineage!), keep remaining units!
                _ => {
                    let plan_txt = msgs.last().and_then(|m| m["content"].as_str()).unwrap_or("");
                    let last_u_num = (1..=30u32)
                        .rev()
                        .find(|k| plan_txt.contains(&format!("u_{k}")))
                        .unwrap();
                    Ok(text_reply(
                        &json!({
                            "spans": [
                                {"action": "keep", "startUnitId": "c_1", "endUnitId": "c_1", "summary": null, "preservedRefs": null},
                                {"action": "compact", "startUnitId": "u_3", "endUnitId": "u_11", "summary": "Rewound new history past msg 9.", "preservedRefs": null},
                                {"action": "keep", "startUnitId": "u_12", "endUnitId": format!("u_{last_u_num}"), "summary": null, "preservedRefs": null}
                            ]
                        })
                        .to_string(),
                    ))
                }
            };
        }

        let last_u = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");

        if last_u == "T1_BIG_P1" {
            if !msgs.iter().any(|m| m["role"] == "tool") {
                return Ok(tool_reply(vec![json!({
                    "id": "call_big_1",
                    "name": "emit_big",
                    "arguments": r#"{"id":"orig"}"#
                })]));
            }
            return Ok(text_reply("t1-done"));
        }
        if last_u.starts_with("ORIG_FILL_") {
            return Ok(text_reply(&format!("orig-reply-{} {}", last_u, "x".repeat(120))));
        }
        if last_u.starts_with("REW_FILL_") {
            return Ok(text_reply(&format!("rewound-reply-{} {}", last_u, "y".repeat(120))));
        }
        if last_u == "CAPTURE_AND_P1_CHECK" {
            if !msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "w_p1") {
                return Ok(tool_reply(vec![
                    json!({"id": "w_p1", "name": "recall_context", "arguments": r#"{"query":"*","limit":1}"#}),
                    json!({"id": "r_p1_head", "name": "recall_context", "arguments": r#"{"startUnitId":"u_2","endUnitId":"u_2","detail":"compact"}"#}),
                    json!({"id": "q_high_esc", "name": "recall_context", "arguments": json!({"query": "\"".repeat(260)}).to_string()}),
                ]));
            }
            if let Some(m) = msgs.iter().find(|m| m["role"] == "tool" && m["callId"] == "w_p1") {
                let v: Value = serde_json::from_str(m["content"].as_str().unwrap()).unwrap();
                *sc_c.lock().unwrap() = v["nextCursor"].as_str().map(str::to_owned);
            }
            return Ok(text_reply("captured-orig"));
        }
        if last_u == "CHECK_STALE_RAWTAIL" {
            let cur = sc_c.lock().unwrap().clone().unwrap();
            let parts: Vec<&str> = cur.split('.').collect();
            let lz_cur = format!("{}.{}.{}.0{}.{}", parts[0], parts[1], parts[2], parts[3], parts[4]);
            if !msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "stale_rawtail") {
                return Ok(tool_reply(vec![
                    json!({"id": "stale_rawtail", "name": "recall_context", "arguments": json!({"query": "*", "cursor": cur}).to_string()}),
                    json!({"id": "bad_lz_cur", "name": "recall_context", "arguments": json!({"query": "*", "cursor": lz_cur}).to_string()}),
                ]));
            }
            return Ok(text_reply("checked-rawtail"));
        }
        if last_u == "CHECK_STALE_RECOMPACTED" {
            let cur = sc_c.lock().unwrap().clone().unwrap();
            if !msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "stale_recomp") {
                return Ok(tool_reply(vec![json!({
                    "id": "stale_recomp",
                    "name": "recall_context",
                    "arguments": json!({"query": "*", "cursor": cur}).to_string()
                })]));
            }
            return Ok(text_reply("checked-recompacted"));
        }
        Ok(text_reply("ok"))
    });

    let mut p = ProfileOptions::new("main", "Adversarial T7", "prov/fast");
    p.tools = vec!["emit_big".into()];
    p.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        ..Default::default()
    });
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![emit_big];
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Seed original branch Turns 1..5
    sess.submit("T1_BIG_P1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let sp_t1 = sess.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    for k in 2..=5 {
        sess.submit(&format!("ORIG_FILL_{k}"), None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    }

    // Gen 0 compact (u_1..u_9 -> c_1 with watermark = msg 9)
    sess.compact(Some("main"), None).await.unwrap().unwrap();

    // Capture cursor, check p1 head-only fold, and check high-escape query rejection
    sess.submit("CAPTURE_AND_P1_CHECK", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let facts0 = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    // 1. High-escape query `"\"".repeat(260)` -> 400 invalid-arguments { field: "query", reason: "invalid-query" }
    let f_esc = facts0.iter().find(|f| f["callId"] == "q_high_esc").unwrap();
    assert_eq!(f_esc["status"], json!("failed"));
    assert_eq!(f_esc["error"]["code"], json!("invalid-arguments"));
    assert_eq!(f_esc["error"]["details"]["field"], json!("query"));
    assert_eq!(f_esc["error"]["details"]["reason"], json!("invalid-query"));

    // 2. Range on `p1.` truncated tool preview folds HEAD-ONLY (no fake mid-file tail!) + `argumentsBytes` on toolCalls[]
    let f_p1 = facts0.iter().find(|f| f["callId"] == "r_p1_head").unwrap();
    assert_eq!(f_p1["status"], json!("succeeded"));
    let v_p1 = sess.tool_value(f_p1["callRef"].as_str().unwrap()).unwrap().unwrap();
    let u2_msgs = v_p1["units"][0]["messages"].as_array().unwrap();
    let tc0 = &u2_msgs[0]["toolCalls"][0];
    assert_eq!(tc0["argumentsBytes"], json!(r#"{"id":"orig"}"#.len()));
    assert!(tc0.get("totalBytes").is_none());
    let tool_msg = &u2_msgs[1];
    let folded_content = tool_msg["content"].as_str().unwrap();
    assert_eq!(tool_msg["truncated"], json!(true));
    assert_eq!(tool_msg["resumeOffset"], json!(896));
    assert!(folded_content.starts_with(&"H".repeat(896)));
    assert!(folded_content.contains("bytes omitted ...]"));
    assert!(
        !folded_content.contains(preview_end_marker),
        "p1. preview in Range MUST fold head-only and never append preview end bytes as a fake tail: {folded_content}"
    );

    // 3. Stale-cursor Case A: rewind before watermark (msg 9), compact tiny prefix (msgs 0..2),
    //    then add 4 new RawTail turns pushing `max_branch_msg_index = 11 >= 9`!
    sess.rewind(&sp_t1, None, None).await.unwrap();
    sess.compact(Some("main"), None).await.unwrap().unwrap();
    for k in 1..=4 {
        sess.submit(&format!("REW_FILL_{k}"), None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    }
    assert!(sess.messages(Some("main")).unwrap().len() >= 12);
    sess.submit("CHECK_STALE_RAWTAIL", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let facts_a = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    let f_rawtail = facts_a.iter().find(|f| f["callId"] == "stale_rawtail").unwrap();
    assert_eq!(f_rawtail["status"], json!("failed"));
    assert_eq!(f_rawtail["error"]["code"], json!("invalid-arguments"));
    assert_eq!(
        f_rawtail["error"]["details"]["reason"],
        json!("stale-cursor"),
        "RawTail messages >= watermark MUST NOT bypass stale-cursor check"
    );
    let f_lz = facts_a.iter().find(|f| f["callId"] == "bad_lz_cur").unwrap();
    assert_eq!(f_lz["status"], json!("failed"));
    assert_eq!(f_lz["error"]["details"]["reason"], json!("invalid-cursor"));

    // 4. Stale-cursor Case B: compact rewound branch past msg 9 (so msg 9 IS compacted, different wmTag11!)
    sess.submit("REW_FILL_5", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.compact(Some("main"), None).await.unwrap().unwrap();
    sess.submit("CHECK_STALE_RECOMPACTED", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let facts_b = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    let f_recomp = facts_b.iter().find(|f| f["callId"] == "stale_recomp").unwrap();
    assert_eq!(f_recomp["status"], json!("failed"));
    assert_eq!(f_recomp["error"]["code"], json!("invalid-arguments"));
    assert_eq!(
        f_recomp["error"]["details"]["reason"],
        json!("stale-cursor"),
        "recompacted rewound branch past watermark with different msg 9 lineage MUST return stale-cursor"
    );

    sess.close().await;
    srv.close().await;
}
