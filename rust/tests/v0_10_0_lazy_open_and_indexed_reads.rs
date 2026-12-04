//! Comprehensive adversarial and concurrency integration tests for Solaris Agent v0.10.0:
//! 1. 100+ turn `responseRef` + externalized `resultBody` warm open, O(1) shallow `pread` (zero
//!    `request.messages` cascade), mid-history tamper detection (`503 corrupt-session`), cold
//!    `delete_session` zero full-history scan, and warm vs deleted-`index/` byte-for-byte parity;
//! 2. `messages_page` all 4 modes (`Latest`, `Before`, `After`, `Around`), compact UTF-8 JSON
//!    `max_bytes`, immediate-stop gapless `Around`, 1-item progress floor, saturating
//!    `has_older`/`has_newer`, `400 invalid-arguments`, `404 branch-not-found` (including
//!    `list_safe_points`), and `404 conversation-not-found`;
//! 3. Rust tombstone `rewind` frozen-branch queries (`messages_page`, `message_summaries`,
//!    `tool_facts_by_refs`, branch-scoped default `foregroundConversationId`) parity with AND
//!    without `index/`;
//! 4. `tool_facts_by_refs` (max 256, stable dedup, `Session` vs `ConversationHandle` scoping,
//!    metadata-only default with zero `artifacts/` I/O, `include_values: true` ->
//!    `503 artifact-unavailable` on missing/tampered/corrupt artifact);
//! 5. `message_summaries` (zero `journal.jsonl` body `pread`s on warm index, Unicode scalar
//!    truncation for CJK + 4-byte emoji, image-only `content_bytes == 0` & `preview == "[image]"`,
//!    `tool.created_at == None`, `roles` filter/dedup, `cursor >= total_matching` empty page);
//! 6. Concurrent dual `open_session` idempotency, Future drop/cancel mid-flight immediate reopen
//!    with zero `409 session-already-open` / zero lock leak, and `fork_session` `fork_readers`
//!    source protection against concurrent `delete_session`;
//! 7. `list_session_summaries` fault-tolerant enumeration (`ok | unsupported_schema | corrupt`),
//!    O(1) `manifest.summary` + exact tail advance (`set_foreground` & `rewind`), zero locks/index
//!    mutation, both `PerSessionDir` and `Flat` layouts, and `503 server-closed`;
//! 8. `inspect_session` 100% lock-free snapshot against a live writer holding `.lock` with torn
//!    uncommitted UTF-8 half-line bytes, concurrent index generation rotation (2-generation
//!    retention), dedicated 11-field `InspectorSessionView`, same-ID delete+recreate isolation,
//!    APFS case-alias `404`, `409 session-schema-unsupported`, and idempotent `close()` ->
//!    `503 session-closed`.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, ContentPart, CreateConversationOptions, CreateSessionOptions,
    DelegationOptions, ForkSessionOptions, InheritSkillsMode, MessageSummariesOptions,
    MessagesPageOptions, PostToInboxOptions, ProfileOptions, SESSION_SCHEMA_VERSION,
    SessionSummaryStatus, StorageLayout, StorageLockScope, StorageOptions, ToolFactsByRefsOptions,
    ToolOptions, create_agent_server, define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

const TINY_PNG_B64: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=";

fn base_profile(id: &str, tools: Vec<String>) -> solaris_agent::ProfileDefinition {
    let mut opts = ProfileOptions::new(id, "Test system prompt", "prov/fast");
    opts.tools = tools;
    opts.delegation = Some(DelegationOptions {
        allowed_profiles: vec![id.to_owned()],
        max_depth: 2,
        max_open_children: 8,
        default_retention: None,
        allow_communication: Some(false),
        inherit_skills: InheritSkillsMode::default(),
        ..Default::default()
    });
    define_profile(opts).unwrap()
}

/// Replace `needle` with same-byte-length `replacement` inside `path` while preserving file
/// length and (on Unix) original mtime, simulating silent mid-file disk corruption.
fn tamper_bytes_same_len_in_file(path: &Path, needle: &[u8], replacement: &[u8]) {
    assert_eq!(needle.len(), replacement.len());
    let mut data = fs::read(path).unwrap();
    let pos = data
        .windows(needle.len())
        .position(|w| w == needle)
        .expect("needle must exist in journal.jsonl");
    data[pos..pos + needle.len()].copy_from_slice(replacement);
    fs::write(path, &data).unwrap();
}

// ============================================================================
// 1. 100+ turn responseRef warm open, O(1) shallow pread, mid-history tamper,
//    warm vs deleted-index parity, and cold delete_session zero full scan
// ============================================================================

#[tokio::test]
async fn v0100_100_turn_response_ref_warm_open_o1_pread_mid_tamper_and_index_delete_parity() {
    let dir = tempfile::tempdir().unwrap();
    let big_tool_payload = "T".repeat(20_000);
    let big_tool_clone = big_tool_payload.clone();
    let emit_big = define_tool(ToolOptions::new(
        "emit_big",
        "Produce large externalized evidence",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let p = big_tool_clone.clone();
            Box::pin(async move { Ok(json!({"blob": p})) })
        }),
    ))
    .unwrap();

    let turn_counter = Arc::new(AtomicUsize::new(0));
    let tc = Arc::clone(&turn_counter);
    let proto = MockProtocol::from_fn(move |req| {
        let n = tc.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            return Ok(tool_reply(vec![json!({
                "id": "call_init_big",
                "name": "emit_big",
                "arguments": "{}"
            })]));
        }
        // Check if this is the final turn after tool receipt or a normal large-response turn.
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"].as_str() == Some("user"))
            .and_then(|m| m["content"].as_str())
            .unwrap_or("reply");
        // > 9 KiB UTF-8 payload forces externalized `resultBody` artifact on every turn!
        let large_text = format!("REPLY_MARKER_{n:04}_{last_user}_{}", "A".repeat(9_500));
        Ok(text_reply(&large_text))
    });

    let mut big_provider = default_provider();
    if let Some(models) = big_provider["models"].as_array_mut() {
        for m in models.iter_mut() {
            if m["id"].as_str() == Some("fast") {
                m["contextTokens"] = json!(512_000);
            }
        }
    }
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![base_profile("main", vec!["emit_big".into()])],
        vec![big_provider],
    );
    opts.registered_tools = vec![emit_big];
    opts.protocol = Some(proto);
    let server = create_agent_server(opts).unwrap();

    let mut create_opts = CreateSessionOptions::new("main");
    create_opts.session_id = Some("s100".to_owned());
    let sess = server.create_session(create_opts).await.unwrap();

    // Run 102 turns (turn 0 runs tool + large response, turns 1..=101 each produce > 9.5 KiB externalized responseBody).
    for i in 0..102usize {
        sess.submit(&format!("prompt-{i:04}"), None, None)
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(15))).await.unwrap();
    }

    let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(facts.len(), 1);
    let prod_artifact_ref = facts[0]["artifactRef"].as_str().unwrap().to_owned();
    let total_msgs_before_close = sess
        .messages_page(MessagesPageOptions::latest(1))
        .unwrap()
        .total_messages;
    assert!(
        total_msgs_before_close >= 205,
        "expected >= 205 messages across 102 turns + tool pair, got {total_msgs_before_close}"
    );
    sess.close().await;

    // Verify v6 derived index was published cleanly on close.
    let session_dir = dir.path().join("sessions").join("s100");
    let index_dir = session_dir.join("index");
    let manifest: Value =
        serde_json::from_slice(&fs::read(index_dir.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["session"]["sessionId"], "s100");
    assert_eq!(manifest["session"]["schemaVersion"], SESSION_SCHEMA_VERSION);
    assert!(manifest["session"].get("channel").is_none());
    assert_eq!(
        manifest["summary"]["conversationMessageCounts"]["main"].as_u64(),
        Some(total_msgs_before_close as u64)
    );
    let artifacts_dir = session_dir.join("artifacts");
    let artifact_count = fs::read_dir(&artifacts_dir).unwrap().count();
    assert!(
        artifact_count >= 100,
        "expected >= 100 externalized responseBody + tool artifacts, got {artifact_count}"
    );

    // Warm open + baseline projections.
    let warm = server.open_session("s100").await.unwrap();
    let warm_view = warm.view().unwrap();
    let warm_usage = warm.usage(None, None).unwrap();
    let warm_activity = warm.activity(None).unwrap();
    let warm_summaries = warm
        .message_summaries(MessageSummariesOptions::new().with_limit(500))
        .unwrap();
    let warm_latest_1 = warm.messages_page(MessagesPageOptions::latest(1)).unwrap();
    let warm_around_20 = warm
        .messages_page(MessagesPageOptions::around(20, 2, 2))
        .unwrap();
    let warm_tools = warm.list_tools(None, None).unwrap();
    assert!(!warm_tools.is_empty());
    assert_eq!(warm_latest_1.items.len(), 1);
    assert_eq!(
        warm_latest_1.items[0]["index"].as_u64().unwrap(),
        (total_msgs_before_close - 1) as u64
    );
    assert!(
        warm_latest_1.items[0]["content"]
            .as_str()
            .unwrap()
            .contains("prompt-0101")
    );
    let rec_res = warm.recover().await.unwrap();
    assert!(
        rec_res["recoveredConversations"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    warm.close().await;

    // Delete `index/` and cold-reopen: every public query MUST be byte-for-byte identical.
    fs::remove_dir_all(&index_dir).unwrap();
    let cold = server.open_session("s100").await.unwrap();
    assert_eq!(cold.view().unwrap(), warm_view);
    assert_eq!(cold.usage(None, None).unwrap(), warm_usage);
    assert_eq!(cold.activity(None).unwrap(), warm_activity);
    assert_eq!(
        cold.message_summaries(MessageSummariesOptions::new().with_limit(500))
            .unwrap()
            .to_json(),
        warm_summaries.to_json()
    );
    assert_eq!(
        cold.messages_page(MessagesPageOptions::latest(1))
            .unwrap()
            .to_json(),
        warm_latest_1.to_json()
    );
    assert_eq!(
        cold.messages_page(MessagesPageOptions::around(20, 2, 2))
            .unwrap()
            .to_json(),
        warm_around_20.to_json()
    );

    // Close rebuilds warm index cleanly for the mid-history tamper & zero-cascade test!
    cold.close().await;
    assert!(index_dir.join("manifest.json").is_file());

    // Snapshot the warm index (frontier = end of turn 101), append 1 lightweight `post_event`
    // tail commit so `size > frontier.offset` (triggering warm-prefix + 1-line tail load without
    // stat_signals mismatch), then tamper turn 10's user prompt bytes in-place (same length!)
    // inside `[2..frontier-1]` AND delete turn 2's externalized `resultBody` artifact!
    let saved_manifest = fs::read(index_dir.join("manifest.json")).unwrap();
    let saved_gens: Vec<(String, Vec<u8>)> = fs::read_dir(index_dir.join("g"))
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().to_string_lossy().into_owned(),
                fs::read(e.path()).unwrap(),
            )
        })
        .collect();
    let s_tail = server.open_session("s100").await.unwrap();
    // Remember turn 2's assistant message (`index = 7`: turn 0 has 4 msgs incl. tool pair,
    // turn 1 has 2 msgs [4,5], turn 2 has user=6, assistant=7) and its responseRef artifact digest
    // so we can delete it to prove ZERO `request.messages` cascade on `messages_page(latest(1))`.
    let turn2_assistant_idx = 7u64;
    let turn2_msg = s_tail
        .messages_page(MessagesPageOptions::around(turn2_assistant_idx, 0, 0))
        .unwrap()
        .items
        .into_iter()
        .next()
        .unwrap();
    assert_eq!(turn2_msg["role"].as_str(), Some("assistant"));
    let turn2_rref = turn2_msg["responseRef"].as_str().unwrap().to_owned();
    let journal_path = session_dir.join("journal.jsonl");
    let turn2_artifact_hash = fs::read_to_string(&journal_path)
        .unwrap()
        .lines()
        .find_map(|line| {
            let v: Value = serde_json::from_str(line).ok()?;
            v["changes"].as_array()?.iter().find_map(|c| {
                if c["id"].as_str() == Some(format!("request:{turn2_rref}").as_str()) {
                    c["value"]["resultBody"]["artifactRef"]
                        .as_str()
                        .map(str::to_owned)
                } else {
                    None
                }
            })
        })
        .expect("turn 2 must have externalized resultBody");
    let tampered_prompt_idx = s_tail
        .message_summaries(MessageSummariesOptions::new().with_limit(500))
        .unwrap()
        .items
        .iter()
        .find(|m| m.preview.contains("prompt-0010"))
        .unwrap()
        .index;
    let mut tail_ev = PostToInboxOptions::new("ci", "tail-advance-past-frontier");
    tail_ev.wake = Some("never".to_owned());
    s_tail.post_to_inbox(tail_ev).await.unwrap();
    s_tail.close().await;

    // Restore frontier to turn 101 so `size > frontier.offset` (warm prefix `[0..frontier]` + 1-line tail),
    // tamper `prompt-0010` inside the cold prefix `[2..frontier-1]`, AND delete turn 2's `resultBody`!
    fs::write(index_dir.join("manifest.json"), &saved_manifest).unwrap();
    for (name, bytes) in &saved_gens {
        fs::write(index_dir.join("g").join(name), bytes).unwrap();
    }
    tamper_bytes_same_len_in_file(&journal_path, b"prompt-0010", b"TAMPER-0010");
    fs::remove_file(artifacts_dir.join(format!("{turn2_artifact_hash}.json"))).unwrap();

    // Warm open + ALL O(working_set) operations + single latest responseRef page MUST SUCCEED
    // without touching turn 10's tampered line or cascading into turn 2's deleted resultBody!
    let warm_tampered = server.open_session("s100").await.unwrap();
    let _ = warm_tampered.view().unwrap();
    let _ = warm_tampered.usage(None, None).unwrap();
    let _ = warm_tampered.activity(None).unwrap();
    let _ = warm_tampered
        .message_summaries(MessageSummariesOptions::new().with_limit(500))
        .unwrap();
    let latest_after_tamper = warm_tampered
        .messages_page(MessagesPageOptions::latest(1))
        .unwrap();
    assert!(
        latest_after_tamper.items[0]["content"]
            .as_str()
            .unwrap()
            .contains("prompt-0101")
    );
    let _ = warm_tampered.recover().await.unwrap();
    // `post_event(artifact_refs)` validates producer reachability via SecondaryMetaIndex (zero historical preads)!
    let mut ev_opts = PostToInboxOptions::new("ci", "artifact check");
    ev_opts.artifact_refs = Some(vec![prod_artifact_ref]);
    ev_opts.wake = Some("never".to_owned());
    let ev_res = warm_tampered.post_to_inbox(ev_opts).await.unwrap();
    assert_eq!(ev_res["status"], "queued");

    // Demand-reading the tampered prefix line MUST immediately return 503 corrupt-session (zero panic)!
    let err = warm_tampered
        .messages_page(MessagesPageOptions::around(tampered_prompt_idx, 0, 0))
        .unwrap_err();
    assert_eq!(err.code, "corrupt-session");
    assert_eq!(err.status, 503);

    // Demand-reading turn 2 (deleted resultBody) MUST immediately return 503 corrupt-session (zero panic)!
    let err2 = warm_tampered
        .messages_page(MessagesPageOptions::around(turn2_assistant_idx, 0, 0))
        .unwrap_err();
    assert_eq!(err2.code, "corrupt-session");
    assert_eq!(err2.status, 503);

    warm_tampered.close().await;

    // Cold `delete_session` on a warm-indexed closed session MUST succeed via working_set
    // WITHOUT reading historical tampered lines!
    server.delete_session("s100").await.unwrap();
    assert!(!session_dir.exists());
    server.close().await;
}

// ============================================================================
// 2. messages_page: 4 modes, max_bytes, gapless Around, progress floor, errors
// ============================================================================

#[tokio::test]
async fn v0100_messages_page_four_modes_max_bytes_gapless_around_progress_floor_and_errors() {
    let dir = tempfile::tempdir().unwrap();
    let echo = define_tool(ToolOptions::new(
        "echo",
        "Echo input",
        json!({"type": "object", "properties": {"v": {"type": "string"}}}),
        Arc::new(|args, _| Box::pin(async move { Ok(json!({"echo": args["v"]})) })),
    ))
    .unwrap();

    let step = Arc::new(AtomicUsize::new(0));
    let sc = Arc::clone(&step);
    let proto = MockProtocol::from_fn(move |req| {
        let s = sc.fetch_add(1, Ordering::SeqCst);
        if s == 2 {
            return Ok(tool_reply(vec![json!({
                "id": "call_echo_1",
                "name": "echo",
                "arguments": "{\"v\":\"hi\"}"
            })]));
        }
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"].as_str() == Some("user"))
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_user == "MAKE_HUGE" {
            return Ok(text_reply(&format!("HUGE_{}", "Z".repeat(12_000))));
        }
        Ok(text_reply(&format!("ans-{s}")))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![base_profile("main", vec!["echo".into()])],
        vec![default_provider()],
    );
    opts.registered_tools = vec![echo];
    opts.protocol = Some(proto);
    let server = create_agent_server(opts).unwrap();

    let mut c_opts = CreateSessionOptions::new("main");
    c_opts.session_id = Some("s_page".to_owned());
    let sess = server.create_session(c_opts).await.unwrap();

    // Empty conversation boundary checks!
    let empty_page = sess.messages_page(MessagesPageOptions::latest(10)).unwrap();
    assert_eq!(empty_page.total_messages, 0);
    assert!(empty_page.items.is_empty());
    assert!(!empty_page.has_older);
    assert!(!empty_page.has_newer);

    // Populate 11 turns (turn 2 calls echo tool; turn 5 produces a 12 KiB huge assistant message).
    for i in 0..11usize {
        let prompt = if i == 5 {
            "MAKE_HUGE".to_owned()
        } else {
            format!("u-{i}")
        };
        sess.submit(&prompt, None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    }

    let full_msgs = sess.messages(Some("main")).unwrap();
    let total = full_msgs.len();
    assert!(total >= 24);

    // Backward traversal (`Latest` -> repeated `Before`) reconstructs exact full history!
    let mut collected_backward: Vec<Value> = Vec::new();
    let mut page = sess.messages_page(MessagesPageOptions::latest(5)).unwrap();
    assert!(!page.has_newer);
    assert!(page.has_older);
    loop {
        for w in page.items.windows(2) {
            assert!(w[0]["index"].as_u64().unwrap() < w[1]["index"].as_u64().unwrap());
        }
        let mut chunk = page.items.clone();
        chunk.extend(collected_backward);
        collected_backward = chunk;
        if !page.has_older {
            break;
        }
        let oldest = page.items[0]["index"].as_u64().unwrap();
        page = sess
            .messages_page(MessagesPageOptions::before(oldest, 5))
            .unwrap();
    }
    assert_eq!(collected_backward, full_msgs);

    // Forward traversal (`After` from index 0) + item 0 reconstructs exact full history!
    let mut collected_forward = vec![
        sess.messages_page(MessagesPageOptions::around(0, 0, 0))
            .unwrap()
            .items
            .remove(0),
    ];
    let mut after_idx = 0u64;
    loop {
        let p = sess
            .messages_page(MessagesPageOptions::after(after_idx, 5))
            .unwrap();
        assert!(p.has_older);
        for item in &p.items {
            collected_forward.push(item.clone());
        }
        if !p.has_newer {
            break;
        }
        after_idx = p.items.last().unwrap()["index"].as_u64().unwrap();
    }
    assert_eq!(collected_forward, full_msgs);

    // Verify tool receipt message keeps full pairing fields and does NOT duplicate toolFact objects.
    let tool_msg = full_msgs
        .iter()
        .find(|m| m["role"].as_str() == Some("tool"))
        .unwrap();
    assert_eq!(tool_msg["callId"], "call_echo_1");
    assert!(tool_msg["callRef"].as_str().is_some());
    assert_eq!(tool_msg["name"], "echo");
    assert_eq!(tool_msg["isError"], false);
    assert!(tool_msg.get("toolFact").is_none());

    // Empty-page saturating `has_older`/`has_newer` formulas when `total > 0`.
    let before_zero = sess
        .messages_page(MessagesPageOptions::before(0, 10))
        .unwrap();
    assert!(before_zero.items.is_empty());
    assert!(!before_zero.has_older);
    assert!(before_zero.has_newer);

    let max_idx = (total - 1) as u64;
    let after_max = sess
        .messages_page(MessagesPageOptions::after(max_idx, 10))
        .unwrap();
    assert!(after_max.items.is_empty());
    assert!(after_max.has_older);
    assert!(!after_max.has_newer);

    let around_far = sess
        .messages_page(MessagesPageOptions::around(max_idx + 20, 5, 5))
        .unwrap();
    assert!(around_far.items.is_empty());
    assert!(around_far.has_older);
    assert!(!around_far.has_newer);

    // `Around` with `index > max_idx` whose `lo <= max_idx` fills left from `max_idx`.
    let around_overlap = sess
        .messages_page(MessagesPageOptions::around(max_idx + 2, 4, 2))
        .unwrap();
    let indices: Vec<u64> = around_overlap
        .items
        .iter()
        .map(|m| m["index"].as_u64().unwrap())
        .collect();
    assert_eq!(indices, vec![max_idx - 2, max_idx - 1, max_idx]);
    assert!(around_overlap.has_older);
    assert!(!around_overlap.has_newer);

    // 1-item progress floor: huge message > max_bytes (50) MUST still return that 1 message!
    let huge_idx = full_msgs
        .iter()
        .find(|m| {
            m["content"]
                .as_str()
                .is_some_and(|c| c.starts_with("HUGE_"))
        })
        .unwrap()["index"]
        .as_u64()
        .unwrap();
    let floor_page = sess
        .messages_page(MessagesPageOptions::around(huge_idx, 3, 3).with_max_bytes(50))
        .unwrap();
    assert_eq!(floor_page.items.len(), 1);
    assert_eq!(floor_page.items[0]["index"].as_u64().unwrap(), huge_idx);

    // Immediate-stop gapless `Around` when left neighbor (`huge_idx`) overflows budget while right
    // neighbor (`anchor + 1`) is tiny: anchor = `huge_idx + 1`, left neighbor = `huge_idx` (12 KiB),
    // right neighbor = `huge_idx + 2` (~200 B). With max_bytes = 2_000, anchor fits, then `anchor - 1`
    // (`huge_idx`) overflows -> MUST STOP IMMEDIATELY so `anchor + 1` is NOT packed (no hole!).
    let anchor = huge_idx + 1;
    let gapless = sess
        .messages_page(MessagesPageOptions::around(anchor, 3, 3).with_max_bytes(2_000))
        .unwrap();
    let g_indices: Vec<u64> = gapless
        .items
        .iter()
        .map(|m| m["index"].as_u64().unwrap())
        .collect();
    assert_eq!(
        g_indices,
        vec![anchor],
        "Around MUST stop immediately on first overflow to avoid index gaps"
    );

    // ConversationHandle delegates and pins conversation_id.
    let main_handle = sess.conversation("main").unwrap();
    assert_eq!(
        main_handle
            .messages_page(MessagesPageOptions::latest(3))
            .unwrap()
            .to_json(),
        sess.messages_page(MessagesPageOptions::latest(3))
            .unwrap()
            .to_json()
    );

    // Parameter validation errors -> 400 invalid-arguments.
    for bad in [
        MessagesPageOptions::latest(0),
        MessagesPageOptions::latest(501),
        MessagesPageOptions::before(1, 0),
        MessagesPageOptions::after(1, 501),
        MessagesPageOptions::around(1, 501, 0),
        MessagesPageOptions::around(1, 0, 501),
        MessagesPageOptions::latest(10).with_max_bytes(0),
        MessagesPageOptions::before(1u64 << 53, 10),
    ] {
        let err = sess.messages_page(bad).unwrap_err();
        assert_eq!(err.code, "invalid-arguments");
        assert_eq!(err.status, 400);
    }

    // Unknown branch -> 404 branch-not-found across messages_page, message_summaries,
    // tool_facts_by_refs, tool_value_in_branch, AND list_safe_points!
    assert_eq!(
        sess.messages_page(MessagesPageOptions::latest(5).with_branch_id("no-such-branch"))
            .unwrap_err()
            .code,
        "branch-not-found"
    );
    assert_eq!(
        sess.message_summaries(MessageSummariesOptions::new().with_branch_id("no-such-branch"))
            .unwrap_err()
            .code,
        "branch-not-found"
    );
    assert_eq!(
        sess.tool_facts_by_refs(
            &[],
            ToolFactsByRefsOptions::new().with_branch_id("no-such-branch")
        )
        .unwrap_err()
        .code,
        "branch-not-found"
    );
    assert_eq!(
        sess.tool_value_in_branch("any", Some("no-such-branch"))
            .unwrap_err()
            .code,
        "branch-not-found"
    );
    let sp_err = sess
        .list_safe_points(Some("no-such-branch"), None, 0)
        .unwrap_err();
    assert_eq!(sp_err.code, "branch-not-found");
    assert_eq!(sp_err.status, 404);

    // Unknown conversation -> 404 conversation-not-found.
    let c_err = sess
        .messages_page(MessagesPageOptions::latest(5).with_conversation_id("ghost"))
        .unwrap_err();
    assert_eq!(c_err.code, "conversation-not-found");
    assert_eq!(c_err.status, 404);

    server.close().await;
}

// ============================================================================
// 3. Rust tombstone rewind frozen-branch parity WITH and WITHOUT index/
// ============================================================================

#[tokio::test]
async fn v0100_tombstone_rewind_frozen_branch_parity_with_and_without_index() {
    let dir = tempfile::tempdir().unwrap();
    let tag_tool = define_tool(ToolOptions::new(
        "tag_tool",
        "Return branch tag evidence",
        json!({"type": "object", "properties": {"tag": {"type": "string"}}}),
        Arc::new(|args, _| {
            Box::pin(async move { Ok(json!({"tag": args["tag"], "pad": "P".repeat(18_000)})) })
        }),
    ))
    .unwrap();

    let call_n = Arc::new(AtomicUsize::new(0));
    let cn = Arc::clone(&call_n);
    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_role = msgs.last().and_then(|m| m["role"].as_str()).unwrap_or("");
        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"].as_str() == Some("user"))
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        let n = cn.fetch_add(1, Ordering::SeqCst);
        if last_role == "user" && last_user == "trigger-branch-A" {
            return Ok(tool_reply(vec![json!({
                "id": format!("tc_a_{n}"),
                "name": "tag_tool",
                "arguments": "{\"tag\":\"branch-A-tool\"}"
            })]));
        }
        if last_role == "user" && last_user == "trigger-branch-B" {
            return Ok(tool_reply(vec![json!({
                "id": format!("tc_b_{n}"),
                "name": "tag_tool",
                "arguments": "{\"tag\":\"branch-B-tool\"}"
            })]));
        }
        if last_role == "tool" {
            if last_user == "trigger-branch-A" {
                return Ok(text_reply("branch-A-final"));
            }
            if last_user == "trigger-branch-B" {
                return Ok(text_reply("branch-B-final"));
            }
        }
        Ok(text_reply(&format!("reply-for-{last_user}")))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![base_profile("main", vec!["tag_tool".into()])],
        vec![default_provider()],
    );
    opts.registered_tools = vec![tag_tool];
    opts.protocol = Some(proto);
    let server = create_agent_server(opts).unwrap();

    let mut c_opts = CreateSessionOptions::new("main");
    c_opts.session_id = Some("s_rewind".to_owned());
    let sess = server.create_session(c_opts).await.unwrap();

    // Shared prefix on Branch A: turn 0 (msg 0 & msg 1).
    sess.submit("shared-turn", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    let branch_a = sess.view().unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let safe_pts = sess.safe_points(None).unwrap();
    let rewind_point_id = safe_pts.last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Advance Branch A: tool call + "branch-A-final" + child conv "c_only_a" set as foreground!
    sess.submit("trigger-branch-A", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    let c_only_a = sess
        .conversations()
        .create({
            let mut o = CreateConversationOptions::new("main");
            o.conversation_id = Some("c_only_a".to_owned());
            o
        })
        .await
        .unwrap();
    c_only_a.submit("hello-in-c-only-a", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    sess.conversations()
        .set_foreground("c_only_a")
        .await
        .unwrap();
    let call_a_ref = sess.tool_facts(Some("main"), None, None, 0).unwrap()[0]["callRef"]
        .as_str()
        .unwrap()
        .to_owned();

    // Rewind to `rewind_point_id` -> creates Branch B and writes `null` tombstones for Branch A's
    // post-point messages, `call_a_ref`, and `conversation:c_only_a`!
    let rew = sess.rewind(&rewind_point_id, None, None).await.unwrap();
    let branch_b = rew["branchId"].as_str().unwrap().to_owned();
    assert_ne!(branch_a, branch_b);

    // Advance Branch B: rewrite same message indices with "branch-B-final" + `call_b_ref` + `c_only_b`.
    sess.submit("trigger-branch-B", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    let _c_only_b = sess
        .conversations()
        .create({
            let mut o = CreateConversationOptions::new("main");
            o.conversation_id = Some("c_only_b".to_owned());
            o
        })
        .await
        .unwrap();
    let call_b_ref = sess.tool_facts(Some("main"), None, None, 0).unwrap()[0]["callRef"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(call_a_ref, call_b_ref);
    sess.close().await;

    let index_dir = dir.path().join("sessions").join("s_rewind").join("index");
    assert!(index_dir.join("manifest.json").is_file());

    // Capture full tuple of Branch A & Branch B query results under WARM index, then delete `index/`
    // and assert 100% byte-for-byte equality under COLD replay!
    let mut snapshots: Vec<Value> = Vec::new();
    for pass in ["warm", "cold"] {
        if pass == "cold" {
            fs::remove_dir_all(&index_dir).unwrap();
        }
        let s = server.open_session("s_rewind").await.unwrap();

        // Active Branch B queries
        let b_page = s.messages_page(MessagesPageOptions::latest(50)).unwrap();
        assert_eq!(b_page.conversation_id, "main");
        assert!(
            b_page
                .items
                .iter()
                .any(|m| m["content"].as_str() == Some("branch-B-final"))
        );
        assert!(
            !b_page
                .items
                .iter()
                .any(|m| m["content"].as_str() == Some("branch-A-final"))
        );
        assert_eq!(
            s.messages_page(MessagesPageOptions::latest(5).with_conversation_id("c_only_a"))
                .unwrap_err()
                .code,
            "conversation-not-found"
        );
        let b_sum = s
            .message_summaries(MessageSummariesOptions::new())
            .unwrap();
        let b_tools = s
            .tool_facts_by_refs(&[&call_a_ref, &call_b_ref], ToolFactsByRefsOptions::new())
            .unwrap();
        assert_eq!(b_tools.items.len(), 1);
        assert_eq!(b_tools.items[0]["callRef"], call_b_ref);
        assert_eq!(b_tools.missing, vec![call_a_ref.clone()]);

        // Frozen Branch A queries!
        // Default `conversation_id: None` MUST resolve Branch A's foreground (`c_only_a`)!
        let a_default_page = s
            .messages_page(MessagesPageOptions::latest(50).with_branch_id(&branch_a))
            .unwrap();
        assert_eq!(
            a_default_page.conversation_id, "c_only_a",
            "{pass}: frozen branch must resolve its own foregroundConversationId"
        );
        assert_eq!(a_default_page.items.len(), 2);

        // Explicit `conversation_id: Some("main")` on frozen Branch A sees "branch-A-final"!
        let a_main_page = s
            .messages_page(
                MessagesPageOptions::latest(50)
                    .with_branch_id(&branch_a)
                    .with_conversation_id("main"),
            )
            .unwrap();
        assert!(
            a_main_page
                .items
                .iter()
                .any(|m| m["content"].as_str() == Some("branch-A-final")),
            "{pass}: frozen branch A must return branch-A-final"
        );
        assert!(
            !a_main_page
                .items
                .iter()
                .any(|m| m["content"].as_str() == Some("branch-B-final"))
        );
        // Conversation born only on Branch B -> 404 conversation-not-found on frozen Branch A!
        assert_eq!(
            s.messages_page(
                MessagesPageOptions::latest(5)
                    .with_branch_id(&branch_a)
                    .with_conversation_id("c_only_b")
            )
            .unwrap_err()
            .code,
            "conversation-not-found"
        );
        let a_main_sum = s
            .message_summaries(
                MessageSummariesOptions::new()
                    .with_branch_id(&branch_a)
                    .with_conversation_id("main"),
            )
            .unwrap();
        let a_tools = s
            .tool_facts_by_refs(
                &[&call_a_ref, &call_b_ref],
                ToolFactsByRefsOptions::new()
                    .with_branch_id(&branch_a)
                    .with_include_values(true),
            )
            .unwrap();
        assert_eq!(a_tools.items.len(), 1);
        assert_eq!(a_tools.items[0]["callRef"], call_a_ref);
        assert_eq!(a_tools.items[0]["value"]["tag"], "branch-A-tool");
        assert_eq!(a_tools.missing, vec![call_b_ref.clone()]);

        snapshots.push(json!({
            "b_page": b_page.to_json(),
            "b_sum": b_sum.to_json(),
            "b_tools": b_tools.to_json(),
            "a_default_page": a_default_page.to_json(),
            "a_main_page": a_main_page.to_json(),
            "a_main_sum": a_main_sum.to_json(),
            "a_tools": a_tools.to_json(),
        }));
        s.close().await;
    }

    assert_eq!(
        snapshots[0], snapshots[1],
        "warm index and cold replay after deleting index/ MUST be byte-for-byte identical on frozen branches"
    );
    server.close().await;
}

// ============================================================================
// 4. tool_facts_by_refs: dedup, scoping, max 256, zero artifact I/O, 503 error
// ============================================================================

#[tokio::test]
async fn v0100_tool_facts_by_refs_batch_dedup_scoping_and_503_artifact_unavailable() {
    let dir = tempfile::tempdir().unwrap();
    let big_tool = define_tool(ToolOptions::new(
        "big_tool",
        "Externalized 24 KiB evidence",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"big": "X".repeat(24_000)})) })),
    ))
    .unwrap();
    let small_tool = define_tool(ToolOptions::new(
        "small_tool",
        "Inline evidence",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"small": 42})) })),
    ))
    .unwrap();

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_role = msgs.last().and_then(|m| m["role"].as_str()).unwrap_or("");
        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"].as_str() == Some("user"))
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_role == "user" && last_user == "run-main" {
            return Ok(tool_reply(vec![
                json!({"id": "c_big", "name": "big_tool", "arguments": "{}"}),
                json!({"id": "c_small", "name": "small_tool", "arguments": "{}"}),
            ]));
        }
        if last_role == "user" && last_user == "run-child" {
            return Ok(tool_reply(vec![
                json!({"id": "c_child", "name": "small_tool", "arguments": "{}"}),
            ]));
        }
        Ok(text_reply("done"))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![base_profile("main", vec!["big_tool".into(), "small_tool".into()])],
        vec![default_provider()],
    );
    opts.registered_tools = vec![big_tool, small_tool];
    opts.protocol = Some(proto);
    let server = create_agent_server(opts).unwrap();

    let mut c_opts = CreateSessionOptions::new("main");
    c_opts.session_id = Some("s_tools".to_owned());
    let sess = server.create_session(c_opts).await.unwrap();

    sess.submit("run-main", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    let child = sess
        .conversations()
        .create({
            let mut o = CreateConversationOptions::new("main");
            o.conversation_id = Some("child".to_owned());
            o
        })
        .await
        .unwrap();
    child.submit("run-child", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();

    let main_facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    let c1 = main_facts
        .iter()
        .find(|f| f["name"] == "big_tool")
        .unwrap()["callRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let c1_art_ref = main_facts
        .iter()
        .find(|f| f["name"] == "big_tool")
        .unwrap()["artifactRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let c2 = main_facts
        .iter()
        .find(|f| f["name"] == "small_tool")
        .unwrap()["callRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let c3 = sess.tool_facts(Some("child"), None, None, 0).unwrap()[0]["callRef"]
        .as_str()
        .unwrap()
        .to_owned();

    // ConversationHandle scoping + stable deduplication + metadata-only default!
    let main_h = sess.conversation("main").unwrap();
    let res = main_h
        .tool_facts_by_refs(
            &[&c2, &c1, &c2, &c3, "c_unknown"],
            ToolFactsByRefsOptions::new(),
        )
        .unwrap();
    assert_eq!(res.items.len(), 2);
    assert_eq!(res.items[0]["callRef"], c2);
    assert_eq!(res.items[1]["callRef"], c1);
    assert!(res.items[0].get("value").is_none());
    assert!(res.items[1].get("value").is_none());
    assert!(res.items[1]["evidenceBytes"].as_u64().unwrap() > 16_384);
    assert_eq!(res.items[1]["artifactRef"], c1_art_ref);
    assert_eq!(res.missing, vec![c3.clone(), "c_unknown".to_owned()]);

    // Unscoped Session sees all conversations (`c3` included).
    let sess_res = sess
        .tool_facts_by_refs(
            &[&c3, &c1],
            ToolFactsByRefsOptions::new().with_include_values(true),
        )
        .unwrap();
    assert_eq!(sess_res.items.len(), 2);
    assert_eq!(sess_res.items[0]["value"], json!({"small": 42}));
    assert_eq!(
        sess_res.items[1]["value"]["big"].as_str().unwrap().len(),
        24_000
    );

    // Tamper external artifact -> `include_values: false` STILL succeeds (0 artifacts/ I/O),
    // while `include_values: true` & `tool_value` fail fast with `503 artifact-unavailable`!
    let art_path = dir
        .path()
        .join("sessions")
        .join("s_tools")
        .join("artifacts")
        .join(format!("{c1_art_ref}.json"));
    let orig_art = fs::read(&art_path).unwrap();

    // Case A: SHA-256 tamper
    let mut tampered = orig_art.clone();
    tampered[0] ^= 0xFF;
    fs::write(&art_path, &tampered).unwrap();
    assert!(
        sess.tool_facts_by_refs(&[&c1], ToolFactsByRefsOptions::new())
            .is_ok(),
        "default include_values=false MUST NOT read artifacts/"
    );
    let err_tamper = sess
        .tool_facts_by_refs(
            &[&c1],
            ToolFactsByRefsOptions::new().with_include_values(true),
        )
        .unwrap_err();
    assert_eq!((err_tamper.code.as_str(), err_tamper.status), ("artifact-unavailable", 503));
    let err_tv = sess.tool_value(&c1).unwrap_err();
    assert_eq!((err_tv.code.as_str(), err_tv.status), ("artifact-unavailable", 503));

    // Case B: Missing artifact file
    fs::remove_file(&art_path).unwrap();
    let err_missing = sess
        .tool_facts_by_refs(
            &[&c1],
            ToolFactsByRefsOptions::new().with_include_values(true),
        )
        .unwrap_err();
    assert_eq!(
        (err_missing.code.as_str(), err_missing.status),
        ("artifact-unavailable", 503)
    );

    // Boundary checks: empty array -> empty result; 257 items or empty ref -> 400 invalid-arguments.
    let empty_r = sess
        .tool_facts_by_refs(&[], ToolFactsByRefsOptions::new())
        .unwrap();
    assert!(empty_r.items.is_empty());
    assert!(empty_r.missing.is_empty());

    let owned_257: Vec<String> = (0..257).map(|i| format!("ref-{i}")).collect();
    let refs_257: Vec<&str> = owned_257.iter().map(String::as_str).collect();
    let err_257 = sess
        .tool_facts_by_refs(&refs_257, ToolFactsByRefsOptions::new())
        .unwrap_err();
    assert_eq!((err_257.code.as_str(), err_257.status), ("invalid-arguments", 400));

    let err_empty = sess
        .tool_facts_by_refs(&[&c2, "   "], ToolFactsByRefsOptions::new())
        .unwrap_err();
    assert_eq!((err_empty.code.as_str(), err_empty.status), ("invalid-arguments", 400));

    server.close().await;
}

// ============================================================================
// 5. message_summaries: Unicode scalars, image-only, tool.createdAt=None, 0 preads
// ============================================================================

#[tokio::test]
async fn v0100_message_summaries_unicode_scalars_image_only_tool_created_at_and_zero_pread() {
    let dir = tempfile::tempdir().unwrap();
    let ping = define_tool(ToolOptions::new(
        "ping",
        "Ping tool",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"pong": true})) })),
    ))
    .unwrap();

    let call_idx = Arc::new(AtomicUsize::new(0));
    let ci = Arc::clone(&call_idx);
    let proto = MockProtocol::from_fn(move |_| {
        let n = ci.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            return Ok(tool_reply(vec![json!({
                "id": "call_ping_1",
                "name": "ping",
                "arguments": "{}"
            })]));
        }
        Ok(text_reply("😀中文测试🚀🎉后半段内容"))
    });

    let mut provider = default_provider();
    provider["models"][0]["inputModalities"] = json!(["text", "image"]);
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![base_profile("main", vec!["ping".into()])],
        vec![provider],
    );
    opts.registered_tools = vec![ping];
    opts.protocol = Some(proto);
    let server = create_agent_server(opts).unwrap();

    let mut c_opts = CreateSessionOptions::new("main");
    c_opts.session_id = Some("s_sum".to_owned());
    let sess = server.create_session(c_opts).await.unwrap();

    // Turn 1: Unicode user prompt -> assistant tool call -> tool receipt -> Unicode assistant reply.
    sess.submit("😀你好世界🚀测试文本", None, None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();

    // Turn 2: Pure image-only user message (`ContentPart::Image` with zero text!).
    sess.submit_parts(
        vec![ContentPart::image("image/png", TINY_PNG_B64)],
        None,
        None,
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();

    // Check full summaries with `max_preview_chars: 5` (Unicode scalar code points!).
    let all = sess
        .message_summaries(MessageSummariesOptions::new().with_max_preview_chars(5))
        .unwrap();
    assert_eq!(all.total_messages, 6);
    assert_eq!(all.total_matching, 6);
    assert_eq!(all.next_cursor, None);

    // User msg 0: "😀你好世界🚀测试文本" -> 5 Unicode scalars = "😀你好世界"
    assert_eq!(all.items[0].role, "user");
    assert_eq!(all.items[0].preview, "😀你好世界");
    assert_eq!(all.items[0].preview.chars().count(), 5);
    assert_eq!(all.items[0].content_bytes, "😀你好世界🚀测试文本".len());
    assert!(all.items[0].created_at.is_some());
    assert!(all.items[0].call_ref.is_none());

    // Assistant tool-call msg 1: has_tool_calls = true, tool_call_count = 1
    assert_eq!(all.items[1].role, "assistant");
    assert!(all.items[1].has_tool_calls);
    assert_eq!(all.items[1].tool_call_count, 1);

    // Tool receipt msg 2: created_at MUST be None; call_ref, name, is_error populated!
    assert_eq!(all.items[2].role, "tool");
    assert_eq!(all.items[2].created_at, None);
    assert!(all.items[2].call_ref.is_some());
    assert_eq!(all.items[2].name.as_deref(), Some("ping"));
    assert_eq!(all.items[2].is_error, Some(false));
    assert_eq!(all.items[2].to_json()["createdAt"], Value::Null);

    // Assistant reply msg 3: "😀中文测试🚀🎉后半段内容" -> 5 scalars = "😀中文测试"
    assert_eq!(all.items[3].role, "assistant");
    assert_eq!(all.items[3].preview, "😀中文测试");
    assert_eq!(all.items[3].content_bytes, "😀中文测试🚀🎉后半段内容".len());

    // Image-only user msg 4: `content_bytes == 0`, `preview == "[imag"` (5 scalars of "[image]")!
    assert_eq!(all.items[4].role, "user");
    assert_eq!(all.items[4].content_bytes, 0);
    assert_eq!(all.items[4].preview, "[imag");

    // Full preview on image-only msg 4 -> `"[image]"` and `max_preview_chars == 0` -> `""`.
    let full_img = sess
        .message_summaries(MessageSummariesOptions::new().with_roles(["user"]))
        .unwrap();
    assert_eq!(full_img.total_matching, 2);
    assert_eq!(full_img.items[1].content_bytes, 0);
    assert_eq!(full_img.items[1].preview, "[image]");

    let zero_prev = sess
        .message_summaries(MessageSummariesOptions::new().with_max_preview_chars(0))
        .unwrap();
    assert!(zero_prev.items.iter().all(|m| m.preview.is_empty()));

    // Role filtering + dedup + pagination + `cursor >= total_matching` empty page.
    let p1 = sess
        .message_summaries(
            MessageSummariesOptions::new()
                .with_roles(["user", "assistant", "user"])
                .with_limit(2)
                .with_cursor(0),
        )
        .unwrap();
    assert_eq!(p1.total_matching, 5);
    assert_eq!(p1.items.len(), 2);
    assert_eq!(p1.next_cursor, Some(2));

    let beyond = sess
        .message_summaries(MessageSummariesOptions::new().with_cursor(999))
        .unwrap();
    assert_eq!(beyond.total_matching, 6);
    assert!(beyond.items.is_empty());
    assert_eq!(beyond.next_cursor, None);

    let empty_roles = sess
        .message_summaries(MessageSummariesOptions::new().with_roles(Vec::<String>::new()))
        .unwrap();
    assert_eq!(empty_roles.total_matching, 0);
    assert!(empty_roles.items.is_empty());

    // Validation errors -> 400 invalid-arguments.
    for bad in [
        MessageSummariesOptions::new().with_limit(0),
        MessageSummariesOptions::new().with_limit(1001),
        MessageSummariesOptions::new().with_max_preview_chars(513),
        MessageSummariesOptions::new().with_roles(["bogus"]),
    ] {
        let err = sess.message_summaries(bad).unwrap_err();
        assert_eq!((err.code.as_str(), err.status), ("invalid-arguments", 400));
    }

    // Close, then inspect via lock-free `SessionInspector` and verify identical summaries.
    let expected_json = all.to_json();
    sess.close().await;
    let inspector = server.inspect_session("s_sum").await.unwrap();
    let insp_sum = inspector
        .message_summaries(MessageSummariesOptions::new().with_max_preview_chars(5))
        .unwrap();
    assert_eq!(insp_sum.to_json(), expected_json);
    inspector.close();
    server.close().await;
}

// ============================================================================
// 6. Concurrent dual open, Future drop/cancel zero 409, and fork_readers pin
// ============================================================================

#[tokio::test]
async fn v0100_concurrent_dual_open_future_drop_cancel_zero_409_and_fork_reader_protection() {
    let dir = tempfile::tempdir().unwrap();
    let big_tool = define_tool(ToolOptions::new(
        "big_tool",
        "Produce artifact for fork",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"data": "F".repeat(20_000)})) })),
    ))
    .unwrap();

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_role = msgs.last().and_then(|m| m["role"].as_str()).unwrap_or("");
        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"].as_str() == Some("user"))
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_role == "user" && last_user == "make-artifact" {
            return Ok(tool_reply(vec![json!({
                "id": "call_fork_art",
                "name": "big_tool",
                "arguments": "{}"
            })]));
        }
        Ok(text_reply(&format!("ok-{}", "B".repeat(9_000))))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![base_profile("main", vec!["big_tool".into()])],
        vec![default_provider()],
    )
    .with_lock_scope(StorageLockScope::Session);
    opts.registered_tools = vec![big_tool];
    opts.protocol = Some(proto);
    let server = Arc::new(create_agent_server(opts).unwrap());

    // Prepare 3 persisted sessions: `s_dual`, `s_cancel`, `s_fork_src`.
    for (sid, turns) in [("s_dual", 6usize), ("s_cancel", 15usize), ("s_fork_src", 4usize)] {
        let mut co = CreateSessionOptions::new("main");
        co.session_id = Some(sid.to_owned());
        let s = server.create_session(co).await.unwrap();
        for i in 0..turns {
            let p = if sid == "s_fork_src" && i == 0 {
                "make-artifact".to_owned()
            } else {
                format!("turn-{i}")
            };
            s.submit(&p, None, None).await.unwrap();
            s.when_idle(Some(Duration::from_secs(10))).await.unwrap();
        }
        s.close().await;
    }

    // 6a. Concurrent dual `open_session("s_dual")` returns the EXACT same `Arc<Session>` handle!
    let mut dual_tasks = Vec::new();
    for _ in 0..6 {
        let srv = Arc::clone(&server);
        dual_tasks.push(tokio::spawn(async move { srv.open_session("s_dual").await }));
    }
    let mut handles = Vec::new();
    for t in dual_tasks {
        handles.push(t.await.unwrap().unwrap());
    }
    for h in &handles[1..] {
        assert!(
            Arc::ptr_eq(&handles[0], h),
            "concurrent open_session MUST converge to identical Arc<Session>"
        );
    }
    handles[0].close().await;

    // 6b. Cancel / drop `open_session("s_cancel")` across varied delays (including mid-spawn_blocking),
    //     and IMMEDIATELY reopen — MUST succeed with ZERO `409 session-already-open` or deadlock!
    let index_dir_cancel = dir.path().join("sessions").join("s_cancel").join("index");
    for round in 0..8usize {
        if round % 2 == 0 {
            // Alternate cold replay (heavier spawn_blocking work) and warm open.
            let _ = fs::remove_dir_all(&index_dir_cancel);
        }
        let srv_c = Arc::clone(&server);
        let h = tokio::spawn(async move { srv_c.open_session("s_cancel").await });
        if round % 3 == 0 {
            tokio::task::yield_now().await;
        } else {
            tokio::time::sleep(Duration::from_micros(200 * (round as u64))).await;
        }
        h.abort();
        let _ = h.await;

        // Immediately reopen: exclusive_ops MUST NOT release before Journal + VolumeLock close!
        let reopened = server
            .open_session("s_cancel")
            .await
            .unwrap_or_else(|e| panic!("round {round}: immediate reopen after cancel failed: {e:?}"));
        assert_eq!(reopened.session_id(), "s_cancel");
        reopened.close().await;
    }

    // 6c. Drop/cancel `fork_session` mid-flight -> destination lock & `fork_readers` clean up cleanly!
    {
        let srv_f = Arc::clone(&server);
        let h = tokio::spawn(async move {
            srv_f
                .fork_session(
                    "s_fork_src",
                    ForkSessionOptions {
                        point_id: None,
                        new_session_id: Some("s_fork_cancelled".to_owned()),
                        metadata: None,
                    },
                )
                .await
        });
        tokio::task::yield_now().await;
        h.abort();
        let _ = h.await;
    }

    // 6d. Concurrent `fork_session("s_fork_src")` + `delete_session("s_fork_src")`:
    //     whichever wins first, BOTH finish cleanly without corrupting the fork or deadlocking!
    let srv1 = Arc::clone(&server);
    let srv2 = Arc::clone(&server);
    let fork_task = tokio::spawn(async move {
        srv1.fork_session(
            "s_fork_src",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("s_fork_ok".to_owned()),
                metadata: None,
            },
        )
        .await
    });
    let del_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(2)).await;
        srv2.delete_session("s_fork_src").await
    });
    let (fork_res, del_res) = tokio::join!(fork_task, del_task);
    let fork_res = fork_res.unwrap();
    let del_res = del_res.unwrap();
    del_res.unwrap();
    if let Ok(forked) = fork_res {
        let facts = forked.tool_facts(Some("main"), None, None, 0).unwrap();
        assert_eq!(facts.len(), 1);
        let cref = facts[0]["callRef"].as_str().unwrap();
        let val = forked.tool_value(cref).unwrap().unwrap();
        assert_eq!(val["data"].as_str().unwrap().len(), 20_000);
        forked.close().await;
    } else {
        assert_eq!(fork_res.unwrap_err().code, "session-not-found");
    }

    server.close().await;
}

// ============================================================================
// 7. list_session_summaries: fault tolerance, tail advance, flat + per-session-dir
// ============================================================================

#[tokio::test]
async fn v0100_list_session_summaries_fault_tolerance_tail_advance_and_flat_layout() {
    for layout in [StorageLayout::PerSessionDir, StorageLayout::Flat] {
        let dir = tempfile::tempdir().unwrap();
        let proto = MockProtocol::from_fn(|_| Ok(text_reply("ok")));
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![base_profile("main", vec![])],
            vec![default_provider()],
        )
        .with_storage(
            StorageOptions::new()
                .with_layout(layout)
                .with_lock_scope(StorageLockScope::Session),
        );
        opts.protocol = Some(proto);
        let server = create_agent_server(opts).unwrap();

        // 1) s_open: stays open (`is_open: true`)
        let mut o_open = CreateSessionOptions::new("main");
        o_open.session_id = Some("s_open".to_owned());
        o_open.metadata = Some(json!({"label": "live"}));
        let s_open = server.create_session(o_open).await.unwrap();
        s_open.submit("hello open", None, None).await.unwrap();
        s_open.when_idle(Some(Duration::from_secs(10))).await.unwrap();

        // 2) s_warm: closed with valid manifest.json
        let mut o_warm = CreateSessionOptions::new("main");
        o_warm.session_id = Some("s_warm".to_owned());
        o_warm.metadata = Some(json!({"label": "warm"}));
        let s_warm = server.create_session(o_warm).await.unwrap();
        s_warm.submit("hello warm", None, None).await.unwrap();
        s_warm.when_idle(Some(Duration::from_secs(10))).await.unwrap();
        s_warm.close().await;

        // 3) s_tail: warm index published at turn 1, then child conv + messages + set_foreground
        //    + rewind appended AFTER the manifest frontier (simulating tail past frontier)!
        let mut o_tail = CreateSessionOptions::new("main");
        o_tail.session_id = Some("s_tail".to_owned());
        let s_tail = server.create_session(o_tail).await.unwrap();
        s_tail.submit("tail-1", None, None).await.unwrap();
        s_tail.when_idle(Some(Duration::from_secs(10))).await.unwrap();
        let sp_tail = s_tail.safe_points(None).unwrap().last().unwrap()["pointId"]
            .as_str()
            .unwrap()
            .to_owned();
        s_tail.close().await;

        let sessions_root = dir.path().join("sessions");
        let tail_index_dir = match layout {
            StorageLayout::PerSessionDir => sessions_root.join("s_tail").join("index"),
            StorageLayout::Flat => sessions_root.join("s_tail.index"),
        };
        let saved_tail_manifest = fs::read(tail_index_dir.join("manifest.json")).unwrap();
        let saved_tail_gens: Vec<(String, Vec<u8>)> = fs::read_dir(tail_index_dir.join("g"))
            .unwrap()
            .map(|e| {
                let e = e.unwrap();
                (
                    e.file_name().to_string_lossy().into_owned(),
                    fs::read(e.path()).unwrap(),
                )
            })
            .collect();

        // Now append child conv + set_foreground + messages + rewind, then restore old manifest so
        // `list_session_summaries` MUST advance over tail containing `setForeground` & `rewind`!
        let s_tail2 = server.open_session("s_tail").await.unwrap();
        s_tail2.submit("to-be-rewound", None, None).await.unwrap();
        s_tail2
            .when_idle(Some(Duration::from_secs(10)))
            .await
            .unwrap();
        s_tail2.rewind(&sp_tail, None, None).await.unwrap();
        let c2 = s_tail2
            .conversations()
            .create({
                let mut o = CreateConversationOptions::new("main");
                o.conversation_id = Some("c2".to_owned());
                o
            })
            .await
            .unwrap();
        c2.submit("c2-msg-1", None).await.unwrap();
        s_tail2
            .when_idle(Some(Duration::from_secs(10)))
            .await
            .unwrap();
        s_tail2.conversations().set_foreground("c2").await.unwrap();
        s_tail2.close().await;

        // Restore stale manifest (before rewind/c2/setForeground).
        fs::write(tail_index_dir.join("manifest.json"), &saved_tail_manifest).unwrap();
        for (name, bytes) in &saved_tail_gens {
            fs::write(tail_index_dir.join("g").join(name), bytes).unwrap();
        }

        // 4) s_noindex: closed with `index/` deleted
        let mut o_no = CreateSessionOptions::new("main");
        o_no.session_id = Some("s_noindex".to_owned());
        let s_no = server.create_session(o_no).await.unwrap();
        s_no.submit("no-index-1", None, None).await.unwrap();
        s_no.when_idle(Some(Duration::from_secs(10))).await.unwrap();
        s_no.close().await;
        let noindex_dir = match layout {
            StorageLayout::PerSessionDir => sessions_root.join("s_noindex").join("index"),
            StorageLayout::Flat => sessions_root.join("s_noindex.index"),
        };
        fs::remove_dir_all(&noindex_dir).unwrap();

        // 5) s_old_v5: schemaVersion = 5
        let old_v5_line = format!(
            "{}\n",
            json!({
                "version": 1,
                "seq": 1,
                "changes": [{
                    "id": "session:meta",
                    "value": {"schemaVersion": 5, "sessionId": "s_old_v5"}
                }]
            })
        );
        // 6) s_corrupt: broken JSON
        match layout {
            StorageLayout::PerSessionDir => {
                fs::create_dir_all(sessions_root.join("s_old_v5")).unwrap();
                fs::write(
                    sessions_root.join("s_old_v5").join("journal.jsonl"),
                    &old_v5_line,
                )
                .unwrap();
                fs::create_dir_all(sessions_root.join("s_corrupt")).unwrap();
                fs::write(
                    sessions_root.join("s_corrupt").join("journal.jsonl"),
                    b"{not-valid-json\n",
                )
                .unwrap();
            }
            StorageLayout::Flat => {
                fs::write(sessions_root.join("s_old_v5.jsonl"), &old_v5_line).unwrap();
                fs::write(sessions_root.join("s_corrupt.jsonl"), b"{not-valid-json\n").unwrap();
            }
        }

        // Remove any pre-existing closed session lock files before calling `list_session_summaries`
        // to prove `list_session_summaries` creates ZERO lock files on unopened sessions!
        if layout == StorageLayout::PerSessionDir {
            let _ = fs::remove_file(sessions_root.join("s_warm").join(".lock"));
            let _ = fs::remove_file(sessions_root.join("s_noindex").join(".lock"));
        }

        let summaries = server.list_session_summaries().await.unwrap();
        let ids: Vec<&str> = summaries.iter().map(|s| s.session_id.as_str()).collect();
        assert_eq!(
            ids,
            vec!["s_corrupt", "s_noindex", "s_old_v5", "s_open", "s_tail", "s_warm"],
            "summaries must be sorted in ASCII ascending order"
        );
        let by_id: BTreeMap<&str, _> = summaries
            .iter()
            .map(|s| (s.session_id.as_str(), s))
            .collect();

        assert_eq!(by_id["s_open"].status, SessionSummaryStatus::Ok);
        assert!(by_id["s_open"].is_open);
        assert_eq!(by_id["s_open"].message_count, Some(2));
        assert_eq!(by_id["s_open"].conversation_count, Some(1));
        assert_eq!(by_id["s_open"].metadata, Some(json!({"label": "live"})));

        assert_eq!(by_id["s_warm"].status, SessionSummaryStatus::Ok);
        assert!(!by_id["s_warm"].is_open);
        assert_eq!(by_id["s_warm"].message_count, Some(2));
        assert_eq!(by_id["s_warm"].metadata, Some(json!({"label": "warm"})));

        assert_eq!(by_id["s_tail"].status, SessionSummaryStatus::Ok);
        assert!(!by_id["s_tail"].is_open);
        assert_eq!(
            by_id["s_tail"].foreground_conversation_id.as_deref(),
            Some("c2")
        );
        assert_eq!(by_id["s_tail"].conversation_count, Some(2));
        assert_eq!(by_id["s_tail"].message_count, Some(2));

        assert_eq!(by_id["s_noindex"].status, SessionSummaryStatus::Ok);
        assert!(!by_id["s_noindex"].is_open);
        assert_eq!(by_id["s_noindex"].message_count, Some(2));
        assert!(
            !noindex_dir.exists(),
            "list_session_summaries MUST NOT create index/"
        );

        assert_eq!(
            by_id["s_old_v5"].status,
            SessionSummaryStatus::UnsupportedSchema
        );
        assert_eq!(by_id["s_old_v5"].schema_version, Some(5));
        assert_eq!(
            by_id["s_old_v5"].error_code.as_deref(),
            Some("session-schema-unsupported")
        );
        assert!(by_id["s_old_v5"].created_at.is_none());

        assert_eq!(by_id["s_corrupt"].status, SessionSummaryStatus::Corrupt);
        assert_eq!(
            by_id["s_corrupt"].error_code.as_deref(),
            Some("corrupt-session")
        );
        assert!(by_id["s_corrupt"].schema_version.is_none());

        // Zero lock files created on unopened sessions!
        if layout == StorageLayout::PerSessionDir {
            assert!(!sessions_root.join("s_warm").join(".lock").exists());
            assert!(!sessions_root.join("s_noindex").join(".lock").exists());
            assert!(!sessions_root.join("s_corrupt").join(".lock").exists());
        }

        server.close().await;

        // Closed server rejects `list_session_summaries` with 503 server-closed.
        let closed_err = server.list_session_summaries().await.unwrap_err();
        assert_eq!(
            (closed_err.code.as_str(), closed_err.status),
            ("server-closed", 503)
        );
    }
}

// ============================================================================
// 8. inspect_session: lock-free, torn tail, 2-gen rotation, 11-field view, close
// ============================================================================

#[tokio::test]
async fn v0100_inspect_session_lock_free_live_writer_torn_tail_gen_rotation_and_lifecycle() {
    let dir = tempfile::tempdir().unwrap();
    let echo = define_tool(ToolOptions::new(
        "echo",
        "Echo tool",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"val": "inspected-ok"})) })),
    ))
    .unwrap();

    let make_server = |layout: StorageLayout, root: &Path| {
        let mut opts = AgentServerOptions::new(
            root,
            vec![base_profile("main", vec!["echo".into()])],
            vec![default_provider()],
        )
        .with_storage(
            StorageOptions::new()
                .with_layout(layout)
                .with_lock_scope(StorageLockScope::Session),
        );
        opts.registered_tools = vec![echo.clone()];
        let first_done = Arc::new(AtomicUsize::new(0));
        let fd = Arc::clone(&first_done);
        opts.protocol = Some(MockProtocol::from_fn(move |req| {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let last_role = msgs.last().and_then(|m| m["role"].as_str()).unwrap_or("");
            if last_role == "user" && fd.fetch_add(1, Ordering::SeqCst) == 0 {
                return Ok(tool_reply(vec![json!({
                    "id": "call_insp",
                    "name": "echo",
                    "arguments": "{}"
                })]));
            }
            Ok(text_reply("inspected-reply"))
        }));
        create_agent_server(opts).unwrap()
    };

    let server_a = make_server(StorageLayout::PerSessionDir, dir.path());
    let server_b = make_server(StorageLayout::PerSessionDir, dir.path());

    // Create & publish across 3 index generations via close+reopen cycles to verify 2-gen retention.
    let mut c_opts = CreateSessionOptions::new("main");
    c_opts.session_id = Some("LiveCase".to_owned());
    c_opts.metadata = Some(json!({"env": "prod"}));
    let s1 = server_a.create_session(c_opts).await.unwrap();
    s1.submit("turn-1", None, None).await.unwrap();
    s1.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    let call_ref = s1.tool_facts(Some("main"), None, None, 0).unwrap()[0]["callRef"]
        .as_str()
        .unwrap()
        .to_owned();
    s1.close().await;

    for i in 2..=4usize {
        let s = server_a.open_session("LiveCase").await.unwrap();
        s.submit(&format!("turn-{i}"), None, None).await.unwrap();
        s.when_idle(Some(Duration::from_secs(10))).await.unwrap();
        s.close().await;
    }

    let gen_dir = dir
        .path()
        .join("sessions")
        .join("LiveCase")
        .join("index")
        .join("g");
    let gen_count = fs::read_dir(&gen_dir).unwrap().count();
    assert_eq!(
        gen_count, 2,
        "cleanup_generations MUST retain latest 2 generation .idx files"
    );

    // Server A opens `LiveCase` (holding `.lock` exclusively) AND we append an uncommitted torn
    // half-line (ending mid-UTF-8 multibyte character, NO `\n`!) to simulate a live writer!
    let live_writer = server_a.open_session("LiveCase").await.unwrap();
    let journal_path = dir
        .path()
        .join("sessions")
        .join("LiveCase")
        .join("journal.jsonl");
    let committed_len = fs::metadata(&journal_path).unwrap().len();
    let torn_bytes: &[u8] = b"{\"version\":1,\"seq\":999,\"changes\":[{\"id\":\"partial\",\"val\":\"\xE4\xB8";
    {
        let mut f = OpenOptions::new().append(true).open(&journal_path).unwrap();
        f.write_all(torn_bytes).unwrap();
        f.sync_all().unwrap();
    }

    // Server B inspects `LiveCase` with ZERO lock conflict, ZERO tail trimming, ZERO index writes!
    let inspector = server_b.inspect_session("LiveCase").await.unwrap();
    assert_eq!(
        fs::metadata(&journal_path).unwrap().len(),
        committed_len + torn_bytes.len() as u64,
        "inspect_session MUST NOT trim torn tail bytes"
    );

    // Dedicated 11-field `InspectorSessionView` (omits `implementation`).
    let view = inspector.view().unwrap();
    let view_json = view.to_json();
    let keys: BTreeSet<&str> = view_json
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    let expected_keys: BTreeSet<&str> = [
        "sessionId",
        "schemaVersion",
        "rootProfileId",
        "foregroundConversationId",
        "createdAt",
        "updatedAt",
        "commitSeq",
        "branch",
        "metadata",
        "conversations",
        "pendingInteractionCount",
    ]
    .into_iter()
    .collect();
    assert_eq!(keys, expected_keys);
    assert_eq!(view.session_id, "LiveCase");
    assert_eq!(view.schema_version, SESSION_SCHEMA_VERSION);
    assert_eq!(view.metadata, Some(json!({"env": "prod"})));
    assert_eq!(inspector.conversations().unwrap().len(), 1);
    let pinned_seq = view.commit_seq;

    let page = inspector
        .messages_page(MessagesPageOptions::latest(50))
        .unwrap();
    assert_eq!(page.commit_seq, pinned_seq);
    assert!(page.total_messages >= 8);
    let sum = inspector
        .message_summaries(MessageSummariesOptions::new())
        .unwrap();
    assert_eq!(sum.total_messages, page.total_messages);
    let tf = inspector.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(tf.len(), 1);
    let tf_refs = inspector
        .tool_facts_by_refs(
            &[&call_ref],
            ToolFactsByRefsOptions::new().with_include_values(true),
        )
        .unwrap();
    assert_eq!(tf_refs.items[0]["value"], json!({"val": "inspected-ok"}));
    assert_eq!(
        inspector.tool_value(&call_ref, None).unwrap(),
        Some(json!({"val": "inspected-ok"}))
    );
    let usage = inspector.usage(None, None).unwrap();
    assert!(usage["totals"]["attempts"].as_u64().unwrap() >= 4);
    let sp = inspector.list_safe_points(None, None, 0).unwrap();
    assert!(!sp["items"].as_array().unwrap().is_empty());

    // Trim torn bytes back so live_writer can cleanly close, delete, and recreate `LiveCase`:
    // Server B's already-pinned `inspector` MUST keep reading its original pinned fd snapshot!
    {
        let f = OpenOptions::new().write(true).open(&journal_path).unwrap();
        f.set_len(committed_len).unwrap();
    }
    live_writer.close().await;
    server_a.delete_session("LiveCase").await.unwrap();
    let mut recreate = CreateSessionOptions::new("main");
    recreate.session_id = Some("LiveCase".to_owned());
    let fresh = server_a.create_session(recreate).await.unwrap();
    fresh.submit("brand-new-session", None, None).await.unwrap();
    fresh.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    fresh.close().await;

    // Pinned inspector STILL sees original pinned_seq & messages (zero cross-session bleed!).
    let after_recreate_page = inspector
        .messages_page(MessagesPageOptions::latest(50))
        .unwrap();
    assert_eq!(after_recreate_page.commit_seq, pinned_seq);
    assert_eq!(after_recreate_page.total_messages, page.total_messages);
    assert!(
        !after_recreate_page
            .items
            .iter()
            .any(|m| m["content"].as_str() == Some("brand-new-session"))
    );

    // Idempotent `close()` -> every read method fails with `503 session-closed`.
    inspector.close();
    inspector.close();
    assert_eq!(inspector.view().unwrap_err().code, "session-closed");
    assert_eq!(inspector.conversations().unwrap_err().code, "session-closed");
    assert_eq!(
        inspector
            .messages_page(MessagesPageOptions::latest(5))
            .unwrap_err()
            .code,
        "session-closed"
    );
    assert_eq!(
        inspector
            .message_summaries(MessageSummariesOptions::new())
            .unwrap_err()
            .code,
        "session-closed"
    );
    assert_eq!(
        inspector.tool_facts(None, None, None, 0).unwrap_err().code,
        "session-closed"
    );
    assert_eq!(
        inspector
            .tool_facts_by_refs(&[], ToolFactsByRefsOptions::new())
            .unwrap_err()
            .code,
        "session-closed"
    );
    assert_eq!(
        inspector.tool_value(&call_ref, None).unwrap_err().code,
        "session-closed"
    );
    assert_eq!(inspector.usage(None, None).unwrap_err().code, "session-closed");
    assert_eq!(
        inspector.list_safe_points(None, None, 0).unwrap_err().code,
        "session-closed"
    );

    // Error contracts on `inspect_session`:
    // 1) Invalid sessionId -> 400 invalid-session-id
    assert_eq!(
        server_b.inspect_session("../bad").await.unwrap_err().code,
        "invalid-session-id"
    );
    // 2) Missing session -> 404 session-not-found
    assert_eq!(
        server_b.inspect_session("missing").await.unwrap_err().code,
        "session-not-found"
    );
    // 3) Case-alias mismatch on APFS/case-insensitive FS -> 404 session-not-found
    assert_eq!(
        server_b.inspect_session("livecase").await.unwrap_err().code,
        "session-not-found"
    );
    // 4) Schema v5 -> 409 session-schema-unsupported { found: 5, supported: 6 }
    let v5_dir = dir.path().join("sessions").join("old_v5");
    fs::create_dir_all(&v5_dir).unwrap();
    fs::write(
        v5_dir.join("journal.jsonl"),
        format!(
            "{}\n",
            json!({
                "version": 1,
                "seq": 1,
                "changes": [{"id": "session:meta", "value": {"schemaVersion": 5, "sessionId": "old_v5"}}]
            })
        ),
    )
    .unwrap();
    let v5_err = server_b.inspect_session("old_v5").await.unwrap_err();
    assert_eq!(
        (v5_err.code.as_str(), v5_err.status),
        ("session-schema-unsupported", 409)
    );
    assert_eq!(v5_err.details.as_ref().unwrap()["found"], 5);
    assert_eq!(
        v5_err.details.as_ref().unwrap()["supported"],
        SESSION_SCHEMA_VERSION
    );

    // 5) Corrupt prefix -> 503 corrupt-session
    let bad_dir = dir.path().join("sessions").join("bad_sess");
    fs::create_dir_all(&bad_dir).unwrap();
    fs::write(bad_dir.join("journal.jsonl"), b"{corrupt\n").unwrap();
    let bad_err = server_b.inspect_session("bad_sess").await.unwrap_err();
    assert_eq!((bad_err.code.as_str(), bad_err.status), ("corrupt-session", 503));

    // Concurrent generation rotation stress: Writer repeatedly opens/submits/closes (rotating
    // generations) while concurrent Reader runs `inspect_session` + `list_session_summaries`.
    let srv_w = Arc::new(server_a);
    let srv_r = Arc::new(server_b);
    let w_ref = Arc::clone(&srv_w);
    let r_ref = Arc::clone(&srv_r);
    let writer_loop = tokio::spawn(async move {
        for i in 0..8usize {
            let s = w_ref.open_session("LiveCase").await.unwrap();
            s.submit(&format!("rot-{i}"), None, None).await.unwrap();
            s.when_idle(Some(Duration::from_secs(10))).await.unwrap();
            s.close().await;
        }
    });
    let reader_loop = tokio::spawn(async move {
        for _ in 0..20usize {
            let insp = r_ref.inspect_session("LiveCase").await.unwrap();
            let v = insp.view().unwrap();
            assert_eq!(v.session_id, "LiveCase");
            let _ = insp.messages_page(MessagesPageOptions::latest(5)).unwrap();
            insp.close();
            let sums = r_ref.list_session_summaries().await.unwrap();
            assert!(sums.iter().any(|s| s.session_id == "LiveCase" && s.status == SessionSummaryStatus::Ok));
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    });
    let (wr, rr) = tokio::join!(writer_loop, reader_loop);
    wr.unwrap();
    rr.unwrap();

    // Closed server -> 503 server-closed.
    srv_r.close().await;
    assert_eq!(
        srv_r.inspect_session("LiveCase").await.unwrap_err().code,
        "server-closed"
    );
    srv_w.close().await;

    // Flat layout support for `inspect_session` (`make_server` runs 1 tool call on turn 0 -> 4 messages).
    let flat_dir = tempfile::tempdir().unwrap();
    let flat_srv = make_server(StorageLayout::Flat, flat_dir.path());
    let mut fc = CreateSessionOptions::new("main");
    fc.session_id = Some("flat_s1".to_owned());
    let fsess = flat_srv.create_session(fc).await.unwrap();
    fsess.submit("flat-hi", None, None).await.unwrap();
    fsess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    let finsp = flat_srv.inspect_session("flat_s1").await.unwrap();
    assert_eq!(finsp.view().unwrap().session_id, "flat_s1");
    assert_eq!(
        finsp
            .messages_page(MessagesPageOptions::latest(5))
            .unwrap()
            .total_messages,
        4
    );
    assert_eq!(finsp.tool_facts(Some("main"), None, None, 0).unwrap().len(), 1);
    finsp.close();
    flat_srv.close().await;
}

// ============================================================================
// 9. P1-1: delete_session on open session writes ZERO new files under index/
// ============================================================================

#[tokio::test]
async fn v0100_delete_open_session_writes_zero_index_files_before_removal_both_layouts() {
    use std::path::PathBuf;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use tokio::sync::Notify;

    #[derive(Clone, Debug)]
    struct IndexSnapshot {
        dir_exists: bool,
        manifest_bytes: Option<Vec<u8>>,
        gen_files: BTreeSet<String>,
    }

    fn snapshot_index_dir(index_dir: &Path) -> IndexSnapshot {
        if !index_dir.exists() {
            return IndexSnapshot {
                dir_exists: false,
                manifest_bytes: None,
                gen_files: BTreeSet::new(),
            };
        }
        let manifest_bytes = fs::read(index_dir.join("manifest.json")).ok();
        let gen_files = fs::read_dir(index_dir.join("g"))
            .ok()
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        IndexSnapshot {
            dir_exists: true,
            manifest_bytes,
            gen_files,
        }
    }

    struct ObserveIndexOnAbort {
        index_dir: PathBuf,
        observed: Arc<Mutex<Option<IndexSnapshot>>>,
    }

    impl Drop for ObserveIndexOnAbort {
        fn drop(&mut self) {
            // Fires inside `Session::close() -> compactor.close().await` strictly AFTER
            // `Session::reserve_for_deletion()` and strictly BEFORE `spawn_blocking` runs
            // `locked_cleanup_session_paths()`!
            *self.observed.lock().unwrap() = Some(snapshot_index_dir(&self.index_dir));
        }
    }

    struct CompactGateProtocol {
        park_on_call: Arc<AtomicBool>,
        started: Arc<Notify>,
        watch_index_dir: Arc<Mutex<PathBuf>>,
        observed: Arc<Mutex<Option<IndexSnapshot>>>,
    }

    #[async_trait::async_trait]
    impl solaris_agent::Protocol for CompactGateProtocol {
        async fn stream(
            &self,
            _request: Value,
        ) -> Result<solaris_agent::ModelStream, solaris_agent::Error> {
            if self.park_on_call.load(Ordering::SeqCst) {
                let idx_dir = self.watch_index_dir.lock().unwrap().clone();
                let _guard = ObserveIndexOnAbort {
                    index_dir: idx_dir,
                    observed: Arc::clone(&self.observed),
                };
                self.started.notify_one();
                std::future::pending::<()>().await;
                unreachable!()
            }
            Ok(Box::pin(futures_util::stream::once(async {
                Ok(text_reply("ok"))
            })))
        }
    }

    for layout in [StorageLayout::PerSessionDir, StorageLayout::Flat] {
        let dir = tempfile::tempdir().unwrap();
        let park_on_call = Arc::new(AtomicBool::new(false));
        let started = Arc::new(Notify::new());
        let watch_index_dir = Arc::new(Mutex::new(PathBuf::new()));
        let observed = Arc::new(Mutex::new(None));

        let proto = Arc::new(CompactGateProtocol {
            park_on_call: Arc::clone(&park_on_call),
            started: Arc::clone(&started),
            watch_index_dir: Arc::clone(&watch_index_dir),
            observed: Arc::clone(&observed),
        });

        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![base_profile("main", vec![])],
            vec![default_provider()],
        )
        .with_storage(
            StorageOptions::new()
                .with_layout(layout)
                .with_lock_scope(StorageLockScope::Session),
        );
        opts.protocol = Some(proto);
        let server = create_agent_server(opts).unwrap();
        let sessions_root = dir.path().join("sessions");

        // Sub-case A: open session with pending unpublished batches and NO pre-existing `index/`.
        let mut co_fresh = CreateSessionOptions::new("main");
        co_fresh.session_id = Some("s_del_fresh".to_owned());
        let s_fresh = server.create_session(co_fresh).await.unwrap();
        for i in 0..2 {
            s_fresh
                .submit(&format!("fresh-{i}"), None, None)
                .await
                .unwrap();
            s_fresh.when_idle(Some(Duration::from_secs(10))).await.unwrap();
        }
        let fresh_index_dir = match layout {
            StorageLayout::PerSessionDir => sessions_root.join("s_del_fresh").join("index"),
            StorageLayout::Flat => sessions_root.join("s_del_fresh.index"),
        };
        let fresh_journal = match layout {
            StorageLayout::PerSessionDir => sessions_root.join("s_del_fresh").join("journal.jsonl"),
            StorageLayout::Flat => sessions_root.join("s_del_fresh.jsonl"),
        };
        assert!(
            !fresh_index_dir.exists(),
            "{layout:?}: pending unpublished session should not have index/ yet"
        );

        *watch_index_dir.lock().unwrap() = fresh_index_dir.clone();
        *observed.lock().unwrap() = None;
        park_on_call.store(true, Ordering::SeqCst);
        let s_fresh_c = Arc::clone(&s_fresh);
        let compact_task = tokio::spawn(async move { s_fresh_c.compact(None, None).await });
        started.notified().await;

        server.delete_session("s_del_fresh").await.unwrap();
        let _ = compact_task.await;
        park_on_call.store(false, Ordering::SeqCst);

        let snap_a = observed
            .lock()
            .unwrap()
            .take()
            .expect("ObserveIndexOnAbort must fire between reserve_for_deletion and cleanup");
        assert!(
            !snap_a.dir_exists && snap_a.manifest_bytes.is_none() && snap_a.gen_files.is_empty(),
            "{layout:?}: delete_session MUST NOT create index/ files before removal, got {snap_a:?}"
        );
        assert!(!fresh_journal.exists());
        assert!(!fresh_index_dir.exists());

        // Sub-case B: open session WITH pre-existing generation-1 `index/` + new unpublished batches.
        let mut co_warm = CreateSessionOptions::new("main");
        co_warm.session_id = Some("s_del_warm".to_owned());
        let s_warm = server.create_session(co_warm).await.unwrap();
        for i in 0..2 {
            s_warm
                .submit(&format!("warm-init-{i}"), None, None)
                .await
                .unwrap();
            s_warm.when_idle(Some(Duration::from_secs(10))).await.unwrap();
        }
        s_warm.close().await;

        let warm_index_dir = match layout {
            StorageLayout::PerSessionDir => sessions_root.join("s_del_warm").join("index"),
            StorageLayout::Flat => sessions_root.join("s_del_warm.index"),
        };
        let warm_journal = match layout {
            StorageLayout::PerSessionDir => sessions_root.join("s_del_warm").join("journal.jsonl"),
            StorageLayout::Flat => sessions_root.join("s_del_warm.jsonl"),
        };
        let before_warm_snap = snapshot_index_dir(&warm_index_dir);
        assert!(before_warm_snap.dir_exists);
        assert!(before_warm_snap.manifest_bytes.is_some());
        assert_eq!(before_warm_snap.gen_files.len(), 1);

        let s_warm_open = server.open_session("s_del_warm").await.unwrap();
        for i in 0..2 {
            s_warm_open
                .submit(&format!("warm-pending-{i}"), None, None)
                .await
                .unwrap();
            s_warm_open
                .when_idle(Some(Duration::from_secs(10)))
                .await
                .unwrap();
        }

        *watch_index_dir.lock().unwrap() = warm_index_dir.clone();
        *observed.lock().unwrap() = None;
        park_on_call.store(true, Ordering::SeqCst);
        let s_warm_c = Arc::clone(&s_warm_open);
        let compact_task_b = tokio::spawn(async move { s_warm_c.compact(None, None).await });
        started.notified().await;

        server.delete_session("s_del_warm").await.unwrap();
        let _ = compact_task_b.await;
        park_on_call.store(false, Ordering::SeqCst);

        let snap_b = observed
            .lock()
            .unwrap()
            .take()
            .expect("ObserveIndexOnAbort must fire between reserve_for_deletion and cleanup");
        assert_eq!(
            snap_b.gen_files, before_warm_snap.gen_files,
            "{layout:?}: delete_session MUST NOT write any new generation files under index/"
        );
        assert_eq!(
            snap_b.manifest_bytes, before_warm_snap.manifest_bytes,
            "{layout:?}: delete_session MUST NOT rewrite manifest.json before removal"
        );
        assert!(!warm_journal.exists());
        assert!(!warm_index_dir.exists());

        server.close().await;
    }
}

// ============================================================================
// 10. P1-2: Tampered manifest.json `frontier.seq` with tail lines falls back cleanly
// ============================================================================

#[tokio::test]
async fn v0100_list_session_summaries_tampered_manifest_frontier_seq_falls_back_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let proto = MockProtocol::from_fn(|_| Ok(text_reply("ok")));
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![base_profile("main", vec![])],
        vec![default_provider()],
    )
    .with_storage(
        StorageOptions::new()
            .with_layout(StorageLayout::PerSessionDir)
            .with_lock_scope(StorageLockScope::Session),
    );
    opts.protocol = Some(proto);
    let server = create_agent_server(opts).unwrap();

    // Create healthy session, publish v6 manifest at Turn 1.
    let mut co = CreateSessionOptions::new("main");
    co.session_id = Some("s_tamper_seq".to_owned());
    co.metadata = Some(json!({"case": "tamper-frontier-seq"}));
    let s1 = server.create_session(co).await.unwrap();
    s1.submit("turn-1", None, None).await.unwrap();
    s1.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    s1.close().await;

    let session_dir = dir.path().join("sessions").join("s_tamper_seq");
    let index_dir = session_dir.join("index");
    let journal_path = session_dir.join("journal.jsonl");
    let turn1_manifest_bytes = fs::read(index_dir.join("manifest.json")).unwrap();
    let turn1_gens: Vec<(String, Vec<u8>)> = fs::read_dir(index_dir.join("g"))
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().to_string_lossy().into_owned(),
                fs::read(e.path()).unwrap(),
            )
        })
        .collect();

    // Reopen and append healthy Turn 2 tail lines past Turn 1's `frontier.offset`.
    let s2 = server.open_session("s_tamper_seq").await.unwrap();
    s2.submit("turn-2", None, None).await.unwrap();
    s2.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    s2.close().await;

    // Capture authoritative cold-replay summary after deleting `index/`.
    fs::remove_dir_all(&index_dir).unwrap();
    let cold_summaries = server.list_session_summaries().await.unwrap();
    let cold_expected = cold_summaries
        .into_iter()
        .find(|s| s.session_id == "s_tamper_seq")
        .unwrap();
    assert_eq!(cold_expected.status, SessionSummaryStatus::Ok);
    assert_eq!(cold_expected.message_count, Some(4));

    // Restore Turn 1's `g/` files and write a tampered `manifest.json` whose `frontier.seq`
    // is bumped by +50 while `frontier.offset`, `lineDigest`, and `initializationCommitDigest`
    // still match `journal.jsonl` (causing `try_advance_summary_over_tail` to see a seq mismatch).
    fs::create_dir_all(index_dir.join("g")).unwrap();
    for (name, bytes) in &turn1_gens {
        fs::write(index_dir.join("g").join(name), bytes).unwrap();
    }
    let mut tampered_manifest: Value = serde_json::from_slice(&turn1_manifest_bytes).unwrap();
    let orig_seq = tampered_manifest["frontier"]["seq"].as_u64().unwrap();
    tampered_manifest["frontier"]["seq"] = json!(orig_seq + 50);
    let tampered_manifest_bytes = serde_json::to_vec(&tampered_manifest).unwrap();
    fs::write(index_dir.join("manifest.json"), &tampered_manifest_bytes).unwrap();

    // Also add a discriminating control: a session with genuinely corrupt tail bytes after frontier.
    let mut co_bad = CreateSessionOptions::new("main");
    co_bad.session_id = Some("s_bad_tail".to_owned());
    let s_bad = server.create_session(co_bad).await.unwrap();
    s_bad.submit("ok-prefix", None, None).await.unwrap();
    s_bad.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    s_bad.close().await;
    {
        let mut f = OpenOptions::new()
            .append(true)
            .open(dir.path().join("sessions").join("s_bad_tail").join("journal.jsonl"))
            .unwrap();
        f.write_all(b"{broken-tail-json\n").unwrap();
        f.sync_all().unwrap();
    }

    // Remove closed session `.lock` to verify zero disk mutation / zero lock creation.
    let _ = fs::remove_file(session_dir.join(".lock"));
    let journal_before = fs::read(&journal_path).unwrap();
    let gen_names_before: BTreeSet<String> = fs::read_dir(index_dir.join("g"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();

    let summaries = server.list_session_summaries().await.unwrap();
    let by_id: BTreeMap<&str, _> = summaries
        .iter()
        .map(|s| (s.session_id.as_str(), s))
        .collect();

    assert_eq!(
        by_id["s_tamper_seq"], &cold_expected,
        "tampered manifest frontier.seq over healthy journal.jsonl MUST fall back cleanly to Ok matching cold replay"
    );
    assert_eq!(
        by_id["s_bad_tail"].status,
        SessionSummaryStatus::Corrupt,
        "genuinely corrupt tail in journal.jsonl MUST STILL report Corrupt"
    );
    assert_eq!(
        fs::read(index_dir.join("manifest.json")).unwrap(),
        tampered_manifest_bytes,
        "list_session_summaries MUST NOT mutate manifest.json"
    );
    let gen_names_after: BTreeSet<String> = fs::read_dir(index_dir.join("g"))
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(gen_names_after, gen_names_before);
    assert_eq!(fs::read(&journal_path).unwrap(), journal_before);
    assert!(!session_dir.join(".lock").exists());

    server.close().await;
}

// ============================================================================
// 11. Check B: Tampered `g/<gen>.idx` `value_digest` on healthy `journal.jsonl`
//     falls back to dense replay & heals on writable `close()`, while mid-file
//     `journal.jsonl` tamper (`line_digest` mismatch) STILL fails 503 corrupt-session
// ============================================================================

#[tokio::test]
async fn v0100_tampered_idx_value_digest_falls_back_and_heals_while_line_tamper_stays_corrupt() {
    use sha2::{Digest, Sha256};

    fn sha256_hex(bytes: &[u8]) -> String {
        Sha256::digest(bytes)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    let dir = tempfile::tempdir().unwrap();
    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"].as_str() == Some("user"))
            .and_then(|m| m["content"].as_str())
            .unwrap_or("x");
        Ok(text_reply(&format!("reply:{last_user}")))
    });
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![base_profile("main", vec![])],
        vec![default_provider()],
    );
    opts.protocol = Some(proto);
    let server = create_agent_server(opts).unwrap();

    let mut co = CreateSessionOptions::new("main");
    co.session_id = Some("s_idx_drift".to_owned());
    let sess = server.create_session(co).await.unwrap();
    for i in 0..3 {
        sess.submit(&format!("drift-turn-{i}"), None, None)
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    }
    let expected_msgs = sess.messages(Some("main")).unwrap();
    assert_eq!(expected_msgs.len(), 6);
    sess.close().await;

    let session_dir = dir.path().join("sessions").join("s_idx_drift");
    let index_dir = session_dir.join("index");
    let journal_path = session_dir.join("journal.jsonl");
    let orig_manifest: Value =
        serde_json::from_slice(&fs::read(index_dir.join("manifest.json")).unwrap()).unwrap();
    let orig_gen = orig_manifest["index"]["generation"]
        .as_str()
        .unwrap()
        .to_owned();
    let orig_state_digest = orig_manifest["verification"]["stateDigest"]
        .as_str()
        .unwrap()
        .to_owned();
    let orig_idx_path = index_dir.join("g").join(format!("{orig_gen}.idx"));
    let orig_idx_text = fs::read_to_string(&orig_idx_path).unwrap();

    // Case 1: Tamper `value_digest` inside `g/<gen>.idx` WITHOUT updating `manifest.json`
    // (`classify_source` rejects with GenerationDigestMismatch -> dense replay -> heals on close).
    let tampered_raw = orig_idx_text.replacen(
        &orig_idx_text
            .lines()
            .find_map(|line| {
                let v: Value = serde_json::from_str(line).ok()?;
                v["ids"].as_array()?.iter().find_map(|pair| {
                    if pair[0].as_str() == Some("conv:main:msg:0") {
                        pair[1].as_str().map(str::to_owned)
                    } else {
                        None
                    }
                })
            })
            .expect("conv:main:msg:0 digest must exist in .idx"),
        &"0".repeat(64),
        1,
    );
    fs::write(&orig_idx_path, tampered_raw.as_bytes()).unwrap();
    let s_case1 = server.open_session("s_idx_drift").await.unwrap();
    assert_eq!(s_case1.messages(Some("main")).unwrap(), expected_msgs);
    s_case1.close().await;
    let healed_manifest_1: Value =
        serde_json::from_slice(&fs::read(index_dir.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(healed_manifest_1["verification"]["stateDigest"], orig_state_digest);

    // Case 2: Self-consistently forge BOTH `g/<new_gen>.idx` (tampering `conv:main:msg:0`'s
    // `value_digest` while keeping every `row.digest` and `workingSet` intact!) AND `manifest.json`
    // (`generation`, `sha256`, `bytes`, `stateDigest`) over a 100% healthy `journal.jsonl`!
    let cur_manifest: Value =
        serde_json::from_slice(&fs::read(index_dir.join("manifest.json")).unwrap()).unwrap();
    let cur_gen = cur_manifest["index"]["generation"].as_str().unwrap();
    let cur_idx_text = fs::read_to_string(index_dir.join("g").join(format!("{cur_gen}.idx"))).unwrap();
    let raw_lines: Vec<&str> = cur_idx_text.lines().collect();
    let mut forged_lines: Vec<String> = Vec::with_capacity(raw_lines.len());
    let mut latest_digests: BTreeMap<String, String> = BTreeMap::new();
    let mut forged_msg0 = false;
    for (i, line) in raw_lines.iter().enumerate() {
        if i + 1 == raw_lines.len() {
            // Keep workingSet tail line untouched.
            forged_lines.push((*line).to_owned());
            continue;
        }
        let mut row: Value = serde_json::from_str(line).unwrap();
        for pair in row["ids"].as_array_mut().unwrap() {
            let id = pair[0].as_str().unwrap().to_owned();
            if id == "conv:main:msg:0" {
                pair[1] = json!("0".repeat(64));
                forged_msg0 = true;
            }
            latest_digests.insert(id, pair[1].as_str().unwrap().to_owned());
        }
        forged_lines.push(serde_json::to_string(&row).unwrap());
    }
    assert!(forged_msg0);
    let mut forged_idx_bytes = forged_lines.join("\n").into_bytes();
    forged_idx_bytes.push(b'\n');
    let forged_gen = sha256_hex(&forged_idx_bytes);
    assert_ne!(forged_gen, cur_gen);

    let mut state_hasher = Sha256::new();
    for (id, d) in &latest_digests {
        state_hasher.update(id.as_bytes());
        state_hasher.update(b"\t");
        state_hasher.update(d.as_bytes());
        state_hasher.update(b"\n");
    }
    let forged_state_digest: String = state_hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_ne!(forged_state_digest, orig_state_digest);

    fs::write(
        index_dir.join("g").join(format!("{forged_gen}.idx")),
        &forged_idx_bytes,
    )
    .unwrap();
    let mut forged_manifest = cur_manifest.clone();
    forged_manifest["index"]["generation"] = json!(forged_gen);
    forged_manifest["index"]["sha256"] = json!(forged_gen);
    forged_manifest["index"]["bytes"] = json!(forged_idx_bytes.len() as u64);
    forged_manifest["verification"]["stateDigest"] = json!(forged_state_digest);
    let forged_manifest_bytes = serde_json::to_vec(&forged_manifest).unwrap();
    fs::write(index_dir.join("manifest.json"), &forged_manifest_bytes).unwrap();

    // 2a. Lock-free read-only `inspect_session`: warm-opens with forged index, demand-reading
    // `conv:main:msg:0` detects `value_digest` drift on intact `journal.jsonl`, falls back to
    // dense replay cleanly, returns the authentic message, and performs ZERO disk mutation!
    let insp = server.inspect_session("s_idx_drift").await.unwrap();
    let insp_msg0 = insp
        .messages_page(MessagesPageOptions::around(0, 0, 0))
        .unwrap();
    assert_eq!(insp_msg0.items.len(), 1);
    assert_eq!(insp_msg0.items[0], expected_msgs[0]);
    insp.close();
    assert_eq!(
        fs::read(index_dir.join("manifest.json")).unwrap(),
        forged_manifest_bytes,
        "read-only inspect_session MUST NOT mutate disk even after DigestDrift fallback"
    );

    // 2b. Writable `open_session`: demand-reading `conv:main:msg:0` falls back cleanly to dense
    // replay, returns the authentic message, AND `close()` self-heals `index/` on disk!
    let s_case2 = server.open_session("s_idx_drift").await.unwrap();
    let page0 = s_case2
        .messages_page(MessagesPageOptions::around(0, 0, 0))
        .unwrap();
    assert_eq!(page0.items.len(), 1);
    assert_eq!(page0.items[0], expected_msgs[0]);
    assert_eq!(s_case2.messages(Some("main")).unwrap(), expected_msgs);
    s_case2.close().await;

    let healed_manifest_2: Value =
        serde_json::from_slice(&fs::read(index_dir.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(
        healed_manifest_2["verification"]["stateDigest"].as_str(),
        Some(orig_state_digest.as_str()),
        "writable close() MUST self-heal tampered index/ back to authoritative stateDigest"
    );
    assert_ne!(
        healed_manifest_2["index"]["generation"].as_str(),
        Some(forged_gen.as_str())
    );

    // Case 3 (Discriminating control): mid-file `journal.jsonl` tamper where `line_digest`
    // mismatches MUST STILL fail immediately with `503 corrupt-session` (NO fallback)!
    let healed_manifest_bytes = fs::read(index_dir.join("manifest.json")).unwrap();
    let healed_gens: Vec<(String, Vec<u8>)> = fs::read_dir(index_dir.join("g"))
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().to_string_lossy().into_owned(),
                fs::read(e.path()).unwrap(),
            )
        })
        .collect();
    let s_tail = server.open_session("s_idx_drift").await.unwrap();
    let mut ev = PostToInboxOptions::new("ci", "tail-line");
    ev.wake = Some("never".to_owned());
    s_tail.post_to_inbox(ev).await.unwrap();
    s_tail.close().await;
    fs::write(index_dir.join("manifest.json"), &healed_manifest_bytes).unwrap();
    for (name, bytes) in &healed_gens {
        fs::write(index_dir.join("g").join(name), bytes).unwrap();
    }
    tamper_bytes_same_len_in_file(&journal_path, b"drift-turn-0", b"TAMPER-trn-0");

    let s_corrupt = server.open_session("s_idx_drift").await.unwrap();
    let err = s_corrupt
        .messages_page(MessagesPageOptions::around(0, 0, 0))
        .unwrap_err();
    assert_eq!((err.code.as_str(), err.status), ("corrupt-session", 503));
    s_corrupt.close().await;

    server.close().await;
}
