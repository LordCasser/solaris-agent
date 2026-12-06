//! Regression tests for applicable v1.0.0 independent architecture & public API review items:
//! - Item #1: `ConversationHandle::cancel` and `Session::cancel_conversation` idempotent replay &
//!   `409 request-id-conflict` without cancelling a subsequent active turn.
//! - Item #9: `ConversationRegistry::reparent` rejects subtrees containing any closed descendant
//!   with `409 invalid-reparent` (`reason: "subtree-contains-closed"`) and zero state mutation.
//! - Item #10: Chunked resumable `subtree-reparent:<targetId>` barrier for wide open subtrees
//!   (`> 512 KiB`), `is_point_ready == false` gating before convergence, Batch-1 & mid-batch crash
//!   recovery idempotent convergence, and post-reparent head fork cleanliness.

mod common;

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use common::{MockProtocol, default_provider, text_reply, tool_reply};
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CreateConversationOptions, CreateSessionOptions, DelegationOptions,
    DirectiveOptions, ForkSessionOptions, ProfileOptions, Protocol, SESSION_SCHEMA_VERSION,
    ToolOptions, create_agent_server, define_profile, define_tool,
};
use tempfile::TempDir;
use tokio::sync::Notify;

fn read_journal_lines(data_dir: &Path, sid: &str) -> Vec<String> {
    let path = data_dir
        .join("sessions")
        .join(sid)
        .join("journal.jsonl");
    fs::read_to_string(path)
        .unwrap()
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(str::to_owned)
        .collect()
}

fn latest_journal_record(data_dir: &Path, sid: &str, key: &str) -> Option<Value> {
    let mut found = None;
    for line in read_journal_lines(data_dir, sid) {
        let row: Value = serde_json::from_str(&line).unwrap();
        if let Some(changes) = row["changes"].as_array() {
            for ch in changes {
                if ch["id"].as_str() == Some(key) {
                    found = Some(ch["value"].clone());
                }
            }
        }
    }
    found
}

/// Item #1: Replaying `handle.cancel(...)` or `session.cancel_conversation(...)` with a fixed
/// `requestId` after a new turn has started MUST return the original receipt (`replayed: true`,
/// identical `commitSeq`) without cancelling the new active turn, and replaying the same
/// `requestId` with different options MUST reject with `409 request-id-conflict`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn item1_handle_cancel_idempotency_and_conflict_without_cancelling_new_turn() {
    let dir = TempDir::new().unwrap();
    let tool_started = Arc::new(Notify::new());
    let tool_release = Arc::new(Notify::new());
    let started_c = Arc::clone(&tool_started);
    let release_c = Arc::clone(&tool_release);

    let hold_tool = define_tool(ToolOptions::new(
        "hold_work",
        "Wait until released while observing cancellation",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, mut ctx| {
            let st = Arc::clone(&started_c);
            let rel = Arc::clone(&release_c);
            Box::pin(async move {
                st.notify_one();
                tokio::select! {
                    _ = rel.notified() => Ok(json!({"completed": true})),
                    _ = ctx.cancel.changed() => Err(solaris_agent::Error::new("cancelled", 499)),
                }
            })
        }),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Cancel idempotency test", "prov/fast");
    p_main.tools = vec!["hold_work".into()];

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let has_tool = msgs.iter().any(|m| m["role"] == "tool");
        if !has_tool {
            return Ok(tool_reply(vec![json!({
                "id": "tc_hold_1",
                "name": "hold_work",
                "arguments": "{}"
            })]));
        }
        Ok(text_reply("turn-survived-replayed-cancel"))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![hold_tool];
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let main_handle = sess.conversations().foreground().unwrap();

    // 1. Call handle.cancel() and session.cancel_conversation() on an idle conversation with fixed requestIds.
    let first_handle = main_handle
        .cancel(true, Some("req-handle-cancel-1"))
        .await
        .unwrap();
    let first_handle_seq = first_handle["commitSeq"]
        .as_u64()
        .expect("first handle cancel must return commitSeq");
    assert_eq!(first_handle["requestId"], json!("req-handle-cancel-1"));

    let first_sess = sess
        .cancel_conversation("main", true, Some("req-sess-cancel-1"))
        .await
        .unwrap();
    let first_sess_seq = first_sess["commitSeq"]
        .as_u64()
        .expect("first session cancel must return commitSeq");
    assert_eq!(first_sess["requestId"], json!("req-sess-cancel-1"));

    // 2. Submit a brand-new turn and wait until it is actively executing `hold_work`.
    main_handle.submit("run-hold-turn", None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), tool_started.notified())
        .await
        .expect("new turn must start executing hold_work");
    assert_eq!(main_handle.record().unwrap()["lifecycle"], json!("active"));

    // 3. Replay BOTH original cancels with the exact same requestIds and options.
    let replay_handle = main_handle
        .cancel(true, Some("req-handle-cancel-1"))
        .await
        .unwrap();
    assert_eq!(replay_handle["replayed"], json!(true));
    assert_eq!(replay_handle["commitSeq"], json!(first_handle_seq));
    assert_eq!(replay_handle["requestId"], json!("req-handle-cancel-1"));

    let replay_sess = sess
        .cancel_conversation("main", true, Some("req-sess-cancel-1"))
        .await
        .unwrap();
    assert_eq!(replay_sess["replayed"], json!(true));
    assert_eq!(replay_sess["commitSeq"], json!(first_sess_seq));
    assert_eq!(replay_sess["requestId"], json!("req-sess-cancel-1"));

    // 4. Replaying the same requestId with different options MUST return `409 request-id-conflict`.
    let conflict_cascade = main_handle
        .cancel(false, Some("req-handle-cancel-1"))
        .await
        .unwrap_err();
    assert_eq!(conflict_cascade.status, 409);
    assert_eq!(conflict_cascade.code, "request-id-conflict");

    let mut conflict_reclaim_opts = DirectiveOptions::new();
    conflict_reclaim_opts.request_id = Some("req-handle-cancel-1".into());
    conflict_reclaim_opts.cascade_children = true;
    conflict_reclaim_opts.reclaim_queued_inputs = Some(false);
    let conflict_reclaim = main_handle
        .directive("cancel", vec![], conflict_reclaim_opts)
        .await
        .unwrap_err();
    assert_eq!(conflict_reclaim.status, 409);
    assert_eq!(conflict_reclaim.code, "request-id-conflict");

    // 5. The active turn MUST still be running and finish cleanly when released!
    assert_eq!(main_handle.record().unwrap()["lifecycle"], json!("active"));
    tool_release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let turns = main_handle.turns().unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0]["status"], json!("completed"));
    assert_eq!(turns[0]["output"], json!("turn-survived-replayed-cancel"));

    sess.close().await;
    srv.close().await;
}

/// Item #9: `reparent` on a subtree containing ANY closed descendant (direct child or deeper
/// grandchild) MUST reject with `409 invalid-reparent` (`reason: "subtree-contains-closed"`)
/// and leave the entire tree untouched.
#[tokio::test]
async fn item9_reparent_rejects_subtree_with_closed_descendant_and_zero_mutation() {
    let dir = TempDir::new().unwrap();
    let mut p_worker = ProfileOptions::new("worker", "Tree worker", "prov/fast");
    p_worker.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 5,
        max_open_children: 16,
        ..Default::default()
    });

    let opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_worker).unwrap()],
        vec![default_provider()],
    );
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("worker"))
        .await
        .unwrap();

    // Build `main -> P -> C` (and open sibling `S` under `P`) plus `target_parent` under `main`.
    for (cid, parent) in [
        ("parent_p", "main"),
        ("target_parent", "main"),
        ("child_c", "parent_p"),
        ("sibling_s", "parent_p"),
        ("branch_top", "main"),
        ("branch_mid", "branch_top"),
        ("branch_grand", "branch_mid"),
    ] {
        let mut co = CreateConversationOptions::new("worker");
        co.conversation_id = Some(cid.into());
        co.parent_id = Some(parent.into());
        sess.conversations().create(co).await.unwrap();
    }

    // Close direct child `child_c` and deep grandchild `branch_grand`.
    sess.conversations().terminate("child_c").await.unwrap();
    sess.conversations().terminate("branch_grand").await.unwrap();

    let p_before = sess.conversation("parent_p").unwrap().record().unwrap();
    let c_before = sess.conversation("child_c").unwrap().record().unwrap();
    let s_before = sess.conversation("sibling_s").unwrap().record().unwrap();
    assert_eq!(p_before["parentId"], json!("main"));
    assert_eq!(p_before["depth"], json!(1));
    assert_eq!(c_before["lifecycle"], json!("closed"));
    assert_eq!(c_before["depth"], json!(2));

    // Direct closed child rejects with `409 invalid-reparent` and details.
    let err_direct = sess
        .conversations()
        .reparent("parent_p", "target_parent")
        .await
        .unwrap_err();
    assert_eq!(err_direct.status, 409);
    assert_eq!(err_direct.code, "invalid-reparent");
    assert_eq!(
        err_direct.details,
        Some(json!({
            "conversationId": "parent_p",
            "closedDescendantId": "child_c",
            "reason": "subtree-contains-closed",
        }))
    );

    // Zero state mutation across P, C, and S!
    assert_eq!(
        sess.conversation("parent_p").unwrap().record().unwrap(),
        p_before
    );
    assert_eq!(
        sess.conversation("child_c").unwrap().record().unwrap(),
        c_before
    );
    assert_eq!(
        sess.conversation("sibling_s").unwrap().record().unwrap(),
        s_before
    );

    // Deep closed grandchild also rejects with `409 invalid-reparent` and zero mutation.
    let top_before = sess.conversation("branch_top").unwrap().record().unwrap();
    let mid_before = sess.conversation("branch_mid").unwrap().record().unwrap();
    let grand_before = sess.conversation("branch_grand").unwrap().record().unwrap();

    let err_deep = sess
        .conversations()
        .reparent("branch_top", "target_parent")
        .await
        .unwrap_err();
    assert_eq!(err_deep.status, 409);
    assert_eq!(err_deep.code, "invalid-reparent");
    assert_eq!(
        err_deep.details,
        Some(json!({
            "conversationId": "branch_top",
            "closedDescendantId": "branch_grand",
            "reason": "subtree-contains-closed",
        }))
    );
    assert_eq!(
        sess.conversation("branch_top").unwrap().record().unwrap(),
        top_before
    );
    assert_eq!(
        sess.conversation("branch_mid").unwrap().record().unwrap(),
        mid_before
    );
    assert_eq!(
        sess.conversation("branch_grand").unwrap().record().unwrap(),
        grand_before
    );

    sess.close().await;
    srv.close().await;
}

/// Item #10: Wide open subtree (`75` children × `15 KiB` metadata = `~1.15 MiB > 512 KiB`)
/// reparents cleanly via chunked resumable `subtree-reparent:<targetId>` barrier (no
/// `413 record-too-large`), preserves `SESSION_SCHEMA_VERSION = 7` & single-batch atomic commits
/// for `<= 512 KiB` reparents, and both Batch-1 and mid-batch crash recoveries converge every
/// descendant's `depth`/`remainingDepth` identically and restore `is_point_ready == true`.
#[tokio::test]
async fn item10_wide_reparent_chunked_barrier_and_crash_recovery_convergence() {
    assert_eq!(SESSION_SCHEMA_VERSION, 7);

    let dir = TempDir::new().unwrap();
    let mut p_worker = ProfileOptions::new("worker", "Wide tree worker", "prov/fast");
    p_worker.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 6,
        max_open_children: 100,
        ..Default::default()
    });
    let worker_def = define_profile(p_worker).unwrap();

    let make_opts = |path: &Path| {
        let mut opts = AgentServerOptions::new(
            path,
            vec![worker_def.clone()],
            vec![default_provider()],
        );
        opts.protocol = Some(MockProtocol::from_fn(|_| Ok(text_reply("ok"))) as Arc<dyn Protocol>);
        opts
    };

    let srv = create_agent_server(make_opts(dir.path())).unwrap();
    let sid = "s-wide-reparent";
    let mut cso = CreateSessionOptions::new("worker");
    cso.session_id = Some(sid.into());
    let sess = srv.create_session(cso).await.unwrap();

    // 1. Small <= 512 KiB reparent stays ONE atomic commit with ZERO `subtree-reparent:*` records.
    for (cid, parent) in [
        ("small_a", "main"),
        ("small_b", "main"),
        ("small_child", "small_a"),
    ] {
        let mut co = CreateConversationOptions::new("worker");
        co.conversation_id = Some(cid.into());
        co.parent_id = Some(parent.into());
        sess.conversations().create(co).await.unwrap();
    }
    let lines_before_small = read_journal_lines(dir.path(), sid).len();
    sess.conversations()
        .reparent("small_a", "small_b")
        .await
        .unwrap();
    let lines_after_small = read_journal_lines(dir.path(), sid).len();
    assert_eq!(
        lines_after_small - lines_before_small,
        1,
        "normal <= 512 KiB reparent MUST remain a single atomic commit"
    );
    assert!(
        latest_journal_record(dir.path(), sid, "subtree-reparent:small_a").is_none(),
        "normal <= 512 KiB reparent MUST NOT emit subtree-reparent:* barrier"
    );

    // Emit a safe point before wide reparent so we can verify rewind blocking during Batch-1 crash.
    sess.submit("baseline-point", Some("main"), None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let pre_point_id = sess
        .safe_points(None)
        .unwrap()
        .last()
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // 2. Build wide open subtree: `main -> wide_root` + 75 children × 15 KiB metadata + depth-3 grandchild `grand_000`.
    let child_count = 75usize;
    for (cid, parent) in [("dest_p", "main"), ("wide_root", "main")] {
        let mut co = CreateConversationOptions::new("worker");
        co.conversation_id = Some(cid.into());
        co.parent_id = Some(parent.into());
        sess.conversations().create(co).await.unwrap();
    }
    let big_blob = "m".repeat(15_000);
    for i in 0..child_count {
        let mut co = CreateConversationOptions::new("worker");
        co.conversation_id = Some(format!("w_{i:03}"));
        co.parent_id = Some("wide_root".into());
        co.metadata = Some(json!({"idx": i, "blob": big_blob}));
        sess.conversations().create(co).await.unwrap();
    }
    let mut co_grand = CreateConversationOptions::new("worker");
    co_grand.conversation_id = Some("grand_000".into());
    co_grand.parent_id = Some("w_000".into());
    sess.conversations().create(co_grand).await.unwrap();

    // Sanity check initial depths before reparent:
    // main(0, rem=6) -> wide_root(1, rem=5) -> w_i(2, rem=4) -> grand_000(3, rem=3)
    // main(0, rem=6) -> dest_p(1, rem=5)
    assert_eq!(
        sess.conversation("wide_root").unwrap().record().unwrap()["depth"],
        json!(1)
    );
    assert_eq!(
        sess.conversation("w_000").unwrap().record().unwrap()["depth"],
        json!(2)
    );
    assert_eq!(
        sess.conversation("grand_000").unwrap().record().unwrap()["depth"],
        json!(3)
    );

    // 3. Reparent `wide_root` under `dest_p` -> total payload > 1.12 MiB; MUST succeed cleanly!
    let rep_root = sess
        .conversations()
        .reparent("wide_root", "dest_p")
        .await
        .expect("wide 75x15KiB open subtree reparent MUST succeed without 413 record-too-large");
    assert_eq!(rep_root["parentId"], json!("dest_p"));
    assert_eq!(rep_root["depth"], json!(2));
    assert_eq!(rep_root["remainingDepth"], json!(4));

    for i in 0..child_count {
        let cid = format!("w_{i:03}");
        let rec = sess.conversation(&cid).unwrap().record().unwrap();
        assert_eq!(rec["depth"], json!(3), "{cid} depth mismatch");
        assert_eq!(rec["remainingDepth"], json!(3), "{cid} remainingDepth mismatch");
    }
    let grand_after = sess.conversation("grand_000").unwrap().record().unwrap();
    assert_eq!(grand_after["depth"], json!(4));
    assert_eq!(grand_after["remainingDepth"], json!(2));

    // Completed live wide reparent MUST leave `is_point_ready == true` (rebind & head fork succeed).
    sess.rebind(None, None).await.unwrap();
    let forked = srv
        .fork_session(sid, ForkSessionOptions::default())
        .await
        .expect("head fork_session after wide reparent MUST succeed");
    forked
        .rebind(None, None)
        .await
        .expect("forked session MUST NOT inherit active subtree-reparent barrier");
    assert_eq!(
        forked.conversation("w_074").unwrap().record().unwrap()["depth"],
        json!(3)
    );
    forked.close().await;

    sess.close().await;
    srv.close().await;

    // 4. Inspect physical journal rows: verify Batch 1, chunk bounds (<= 512 KiB), and Final Batch tombstone.
    let lines = read_journal_lines(dir.path(), sid);
    let mut batch1_idx: Option<usize> = None;
    let mut final_idx: Option<usize> = None;
    for (idx, line) in lines.iter().enumerate() {
        assert!(
            line.len() + 1 <= 512 * 1024,
            "every journal row must stay <= 512 KiB, row {idx} was {} B",
            line.len() + 1
        );
        let row: Value = serde_json::from_str(line).unwrap();
        for ch in row["changes"].as_array().unwrap() {
            if ch["id"] == "subtree-reparent:wide_root" {
                if ch["value"].is_null() {
                    final_idx = Some(idx);
                } else if ch["value"]["status"] == "reparenting" {
                    assert_eq!(ch["value"]["targetId"], json!("wide_root"));
                    assert_eq!(ch["value"]["newParentId"], json!("dest_p"));
                    assert_eq!(ch["value"]["newDepth"], json!(2));
                    assert_eq!(ch["value"]["newRemainingDepth"], json!(4));
                    batch1_idx = Some(idx);
                }
            }
        }
    }
    let b1 = batch1_idx.expect("wide reparent MUST write Batch 1 subtree-reparent:wide_root");
    let b_end = final_idx.expect("wide reparent MUST tombstone subtree-reparent:wide_root in Final Batch");
    assert!(
        b_end >= b1 + 2,
        "75x15KiB reparent MUST span Batch 1 + >=2 descendant batches (b1={b1}, b_end={b_end})"
    );
    let b1_row: Value = serde_json::from_str(&lines[b1]).unwrap();
    let b1_changes = b1_row["changes"].as_array().unwrap();
    assert!(
        b1_changes.iter().any(|c| {
            c["id"] == "conversation:wide_root"
                && c["value"]["parentId"] == "dest_p"
                && c["value"]["depth"] == 2
                && c["value"]["remainingDepth"] == 4
        }),
        "Batch 1 MUST atomically update conversation:wide_root alongside subtree-reparent:wide_root"
    );
    assert!(
        !b1_changes
            .iter()
            .any(|c| c["id"].as_str().is_some_and(|id| id.starts_with("conversation:w_"))),
        "Batch 1 MUST contain only barrier + target root, deferring descendants to Batch 2..N"
    );

    // 5. Simulate hard crash RIGHT AFTER Batch 1 (`0..=b1`) -> reopen -> verify gates & recover()!
    let crash_dir = TempDir::new().unwrap();
    let crash_sess_dir = crash_dir.path().join("sessions").join(sid);
    fs::create_dir_all(&crash_sess_dir).unwrap();
    let mut truncated_b1 = String::new();
    for l in &lines[..=b1] {
        truncated_b1.push_str(l);
        truncated_b1.push('\n');
    }
    fs::write(crash_sess_dir.join("journal.jsonl"), &truncated_b1).unwrap();

    // Cold `delete_session` MUST reject with `409 session-busy` while `subtree-reparent:*` is active!
    let srv_cold = create_agent_server(make_opts(crash_dir.path())).unwrap();
    assert_eq!(
        srv_cold.delete_session(sid).await.unwrap_err().code,
        "session-busy",
        "cold delete_session MUST reject while subtree-reparent:* is active"
    );

    let sess_c = srv_cold.open_session(sid).await.unwrap();
    // Before recover(): target root has new parent/depth, descendants still have pre-reparent depth.
    assert_eq!(
        sess_c.conversation("wide_root").unwrap().record().unwrap()["parentId"],
        json!("dest_p")
    );
    assert_eq!(
        sess_c.conversation("wide_root").unwrap().record().unwrap()["depth"],
        json!(2)
    );
    assert_eq!(
        sess_c.conversation("w_000").unwrap().record().unwrap()["depth"],
        json!(2)
    );
    assert_eq!(
        sess_c.conversation("grand_000").unwrap().record().unwrap()["depth"],
        json!(3)
    );

    // Before recover(): `is_point_ready == false` blocks rebind, rewind, head fork, open delete, and nested reparent!
    assert_eq!(
        sess_c.rebind(None, None).await.unwrap_err().code,
        "session-busy"
    );
    assert_eq!(
        sess_c.rewind(&pre_point_id, None, None).await.unwrap_err().code,
        "rewind-busy"
    );
    assert_eq!(
        srv_cold
            .fork_session(sid, ForkSessionOptions::default())
            .await
            .err()
            .unwrap()
            .code,
        "session-busy"
    );
    assert_eq!(
        srv_cold.delete_session(sid).await.unwrap_err().code,
        "session-busy"
    );
    assert_eq!(
        sess_c
            .conversations()
            .reparent("small_b", "dest_p")
            .await
            .unwrap_err()
            .code,
        "session-busy"
    );

    // Run `recover()` -> converges EVERY descendant in <= 512 KiB chunks & tombstones barrier!
    let points_before_rec = sess_c.safe_points(None).unwrap().len();
    sess_c.recover().await.unwrap();

    for i in 0..child_count {
        let cid = format!("w_{i:03}");
        let rec = sess_c.conversation(&cid).unwrap().record().unwrap();
        assert_eq!(
            rec["depth"],
            json!(3),
            "recover() MUST converge {cid} depth to 3"
        );
        assert_eq!(
            rec["remainingDepth"],
            json!(3),
            "recover() MUST converge {cid} remainingDepth to 3"
        );
    }
    let rec_grand = sess_c.conversation("grand_000").unwrap().record().unwrap();
    assert_eq!(rec_grand["depth"], json!(4));
    assert_eq!(rec_grand["remainingDepth"], json!(2));

    assert_eq!(
        latest_journal_record(crash_dir.path(), sid, "subtree-reparent:wide_root"),
        Some(Value::Null),
        "recover() MUST tombstone subtree-reparent:wide_root to null"
    );
    for (idx, line) in read_journal_lines(crash_dir.path(), sid).iter().enumerate() {
        assert!(
            line.len() + 1 <= 512 * 1024,
            "recovered journal row {idx} exceeded 512 KiB ({} B)",
            line.len() + 1
        );
    }

    // `is_point_ready == true` is restored: new safePoint emitted, rebind & head fork succeed!
    assert!(
        sess_c.safe_points(None).unwrap().len() > points_before_rec,
        "final recovery batch MUST emit safePoint once subtree-reparent barrier is tombstoned"
    );
    sess_c.rebind(None, None).await.unwrap();
    let rec_fork = srv_cold
        .fork_session(sid, ForkSessionOptions::default())
        .await
        .expect("head fork_session MUST succeed after recover() converges subtree-reparent");
    assert_eq!(
        rec_fork.conversation("grand_000").unwrap().record().unwrap()["depth"],
        json!(4)
    );
    rec_fork.close().await;

    // Second `recover()` is a zero-write idempotent no-op.
    let lines_before_second_rec = read_journal_lines(crash_dir.path(), sid).len();
    sess_c.recover().await.unwrap();
    assert_eq!(
        read_journal_lines(crash_dir.path(), sid).len(),
        lines_before_second_rec,
        "second recover() MUST be a zero-write no-op"
    );

    sess_c.close().await;
    srv_cold.close().await;

    // 6. Simulate mid-batch crash RIGHT AFTER Batch 2 (`0..=(b1 + 1)`) -> idempotent skip of already-matching nodes!
    let crash_mid_dir = TempDir::new().unwrap();
    let crash_mid_sess_dir = crash_mid_dir.path().join("sessions").join(sid);
    fs::create_dir_all(&crash_mid_sess_dir).unwrap();
    let mut truncated_b2 = String::new();
    for l in &lines[..=(b1 + 1)] {
        truncated_b2.push_str(l);
        truncated_b2.push('\n');
    }
    fs::write(crash_mid_sess_dir.join("journal.jsonl"), &truncated_b2).unwrap();

    let srv_mid = create_agent_server(make_opts(crash_mid_dir.path())).unwrap();
    let sess_mid = srv_mid.open_session(sid).await.unwrap();
    let mid_lines_before = read_journal_lines(crash_mid_dir.path(), sid).len();
    sess_mid.recover().await.unwrap();

    let mid_lines_after = read_journal_lines(crash_mid_dir.path(), sid);
    let mut rewritten_children = 0usize;
    for line in &mid_lines_after[mid_lines_before..] {
        let row: Value = serde_json::from_str(line).unwrap();
        for ch in row["changes"].as_array().unwrap() {
            if ch["id"].as_str().is_some_and(|id| id.starts_with("conversation:w_")) {
                rewritten_children += 1;
            }
        }
    }
    assert!(
        rewritten_children > 0 && rewritten_children < child_count,
        "mid-batch recover() MUST skip already-matching Batch-2 children (rewrote {rewritten_children} of {child_count})"
    );
    for i in 0..child_count {
        let cid = format!("w_{i:03}");
        let rec = sess_mid.conversation(&cid).unwrap().record().unwrap();
        assert_eq!(rec["depth"], json!(3));
        assert_eq!(rec["remainingDepth"], json!(3));
    }
    assert_eq!(
        sess_mid.conversation("grand_000").unwrap().record().unwrap()["depth"],
        json!(4)
    );
    sess_mid.rebind(None, None).await.unwrap();
    sess_mid.close().await;
    srv_mid.close().await;
}
