//! v0.7.0 acceptance & adversarial regression tests:
//! - Neutral `.lock` default & cohesive `PerSessionDir` layout with explicit manifest `sessionId`
//! - Custom `sessions_dir` (`""` and nested), `lock_file`, `journal_file`, and `Flat` compatibility layout
//! - Full invalid `StorageOptions` validation matrix (400 `invalid-server-config`, zero disk touch)
//! - Real multi-process `StorageLockScope::Session` concurrency, same-session 409 contention,
//!   live cross-process historical `point_id` `fork_session` (zero source lock, torn tail untouched),
//!   atomic `delete_session` + same-ID recreate, and `SIGKILL` lock reclamation
//! - Adversarial regressions: single-flight `Session::close()`/`AgentServer::close()`, missing-artifact
//!   `fork_session` locked rollback, zero directory/lock resurrection on 404, and zero volume-lock leak on init error

mod common;

use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, BackgroundOptions, CreateSessionOptions, ForkSessionOptions,
    ProfileOptions, StorageLayout, StorageLockScope, StorageOptions, ToolBackground,
    ToolDefinition, ToolOptions, create_agent_server, define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

fn make_large_tool() -> ToolDefinition {
    define_tool(ToolOptions::new(
        "emit_large",
        "Emit >16 KiB tool output to exercise unified content-addressed artifacts storage.",
        json!({
            "type": "object",
            "required": ["tag"],
            "properties": {"tag": {"type": "string"}}
        }),
        Arc::new(|args, _| {
            Box::pin(async move {
                let tag = args["tag"].as_str().unwrap_or("x").to_owned();
                Ok(json!({
                    "tag": tag,
                    "payload": format!("LARGE_{tag}_{}", "Z".repeat(17_000)),
                }))
            })
        }),
    ))
    .unwrap()
}

fn make_profile_with_tools(tools: Vec<&str>) -> solaris_agent::ProfileDefinition {
    let mut p = ProfileOptions::new("main", "v0.7.0 test profile", "prov/fast");
    p.tools = tools.into_iter().map(str::to_owned).collect();
    define_profile(p).unwrap()
}

#[tokio::test]
async fn v070_default_storage_neutral_lock_cohesive_per_session_dir_and_manifest_identity() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("vol");
    let big_reply = "R".repeat(10_500);

    let proto = MockProtocol::from_responses(vec![
        tool_reply(vec![json!({
            "id": "c1",
            "name": "emit_large",
            "arguments": r#"{"tag":"t1"}"#,
        })]),
        text_reply(&big_reply),
    ]);

    let profile = make_profile_with_tools(vec!["emit_large"]);
    let mut opts = AgentServerOptions::new(&data_dir, vec![profile.clone()], vec![default_provider()]);
    opts.registered_tools = vec![make_large_tool()];
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();

    // Neutral `.lock` MUST exist; branded `.solaris-agent.lock` MUST NOT exist.
    assert!(data_dir.join(".lock").is_file());
    assert!(!data_dir.join(".solaris-agent.lock").exists());

    // Same-process direct & symlink alias re-acquisition MUST fail with 409 volume-already-open.
    let mut direct_opts =
        AgentServerOptions::new(&data_dir, vec![profile.clone()], vec![default_provider()]);
    direct_opts.registered_tools = vec![make_large_tool()];
    let direct_err = create_agent_server(direct_opts)
        .err()
        .expect("same-process volume re-acquire must fail");
    assert_eq!(direct_err.code, "volume-already-open");
    assert_eq!(direct_err.status, 409);
    assert_eq!(
        direct_err.details.unwrap()["constraint"],
        json!("storage-owner")
    );

    #[cfg(unix)]
    {
        let alias_dir = dir.path().join("alias_link");
        std::os::unix::fs::symlink(&data_dir, &alias_dir).unwrap();
        let mut alias_opts =
            AgentServerOptions::new(&alias_dir, vec![profile.clone()], vec![default_provider()]);
        alias_opts.registered_tools = vec![make_large_tool()];
        let alias_err = create_agent_server(alias_opts)
            .err()
            .expect("symlink alias volume re-acquire must fail");
        assert_eq!(alias_err.code, "volume-already-open");
        assert_eq!(alias_err.status, 409);
        assert_eq!(
            alias_err.details.unwrap()["constraint"],
            json!("storage-owner")
        );
    }

    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("S_DEFAULT".into());
    let sess = srv.create_session(cs).await.unwrap();
    sess.submit("produce large evidence and large reply", None, None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert_eq!(srv.list_sessions().unwrap(), vec!["S_DEFAULT".to_owned()]);

    let session_dir = data_dir.join("sessions").join("S_DEFAULT");
    assert!(session_dir.join("journal.jsonl").is_file());
    assert!(session_dir.join("artifacts").is_dir());
    // No scattered legacy flat files.
    assert!(!data_dir.join("sessions").join("S_DEFAULT.jsonl").exists());
    assert!(!data_dir.join("sessions").join("S_DEFAULT.artifacts").exists());

    // Unified artifacts/ directory MUST hold both tool evidence (>16 KiB) and large response body (>8 KiB).
    let json_artifacts: Vec<_> = fs::read_dir(session_dir.join("artifacts"))
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().ends_with(".json"))
        .collect();
    assert!(
        json_artifacts.len() >= 2,
        "expected >= 2 unified artifacts (evidence + response body), got {}",
        json_artifacts.len()
    );

    srv.close().await;

    // Derived index published on close MUST live at `<sessionDir>/index/manifest.json` with exact sessionId (NOT "journal").
    let manifest_path = session_dir.join("index").join("manifest.json");
    assert!(manifest_path.is_file());
    let manifest: Value =
        serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
    assert_eq!(manifest["session"]["sessionId"], json!("S_DEFAULT"));

    // Cold reopen verifies full large reply and tool fact readability.
    let mut opts2 = AgentServerOptions::new(&data_dir, vec![profile], vec![default_provider()]);
    opts2.registered_tools = vec![make_large_tool()];
    opts2.protocol = Some(MockProtocol::from_responses(vec![]));
    let srv2 = create_agent_server(opts2).unwrap();
    let reopened = srv2.open_session("S_DEFAULT").await.unwrap();
    let msgs = reopened.messages(Some("main")).unwrap();
    assert!(
        msgs.iter()
            .any(|m| m["role"] == "assistant" && m["content"] == json!(big_reply))
    );
    let facts = reopened.tool_facts(Some("main"), None, None, 0).unwrap();
    assert_eq!(facts.len(), 1);
    let val = reopened
        .tool_value(facts[0]["callRef"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(val["tag"], json!("t1"));
    srv2.close().await;
}

#[tokio::test]
async fn v070_custom_sessions_dir_empty_and_nested_custom_lock_and_journal_and_flat_compat() {
    let profile = make_profile_with_tools(vec!["emit_large"]);

    // 1) Root-level per-session-dir (sessions_dir = "") + custom lock_file + custom journal_file
    let root_dir = tempfile::tempdir().unwrap();
    let mut root_opts = AgentServerOptions::new(
        root_dir.path(),
        vec![profile.clone()],
        vec![default_provider()],
    )
    .with_storage(
        StorageOptions::new()
            .with_lock_scope(StorageLockScope::Volume)
            .with_lock_file(".grow.lock")
            .with_layout(StorageLayout::PerSessionDir)
            .with_sessions_dir("")
            .with_journal_file("events.jsonl"),
    );
    root_opts.registered_tools = vec![make_large_tool()];
    root_opts.protocol = Some(MockProtocol::from_responses(vec![
        tool_reply(vec![json!({
            "id": "c1",
            "name": "emit_large",
            "arguments": r#"{"tag":"root"}"#,
        })]),
        text_reply("done-root"),
    ]));
    let srv_root = create_agent_server(root_opts).unwrap();
    assert!(root_dir.path().join(".grow.lock").is_file());
    assert!(!root_dir.path().join(".lock").exists());

    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("S_ROOT".into());
    let s1 = srv_root.create_session(cs).await.unwrap();
    s1.submit("go", None, None).await.unwrap();
    s1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(root_dir.path().join("S_ROOT").join("events.jsonl").is_file());
    assert!(!root_dir.path().join("sessions").exists());
    assert_eq!(srv_root.list_sessions().unwrap(), vec!["S_ROOT".to_owned()]);

    let forked = srv_root
        .fork_session(
            "S_ROOT",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("S_ROOT_FORK".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();
    assert!(
        root_dir
            .path()
            .join("S_ROOT_FORK")
            .join("events.jsonl")
            .is_file()
    );
    assert_eq!(
        srv_root.list_sessions().unwrap(),
        vec!["S_ROOT".to_owned(), "S_ROOT_FORK".to_owned()]
    );
    let fork_fact = &forked.tool_facts(Some("main"), None, None, 0).unwrap()[0];
    let fork_val = forked
        .tool_value(fork_fact["callRef"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(fork_val["tag"], json!("root"));
    srv_root.close().await;

    // 2) Nested sessions_dir ("nested/runs") using AgentServerOptions builder helpers
    let nested_dir = tempfile::tempdir().unwrap();
    let mut nested_opts = AgentServerOptions::new(
        nested_dir.path(),
        vec![profile.clone()],
        vec![default_provider()],
    )
    .with_sessions_dir("nested/runs")
    .with_lock_file("custom.lock");
    nested_opts.registered_tools = vec![make_large_tool()];
    let srv_nested = create_agent_server(nested_opts).unwrap();
    let mut cs_n = CreateSessionOptions::new("main");
    cs_n.session_id = Some("S_NESTED".into());
    srv_nested.create_session(cs_n).await.unwrap();
    assert!(nested_dir.path().join("custom.lock").is_file());
    assert!(
        nested_dir
            .path()
            .join("nested")
            .join("runs")
            .join("S_NESTED")
            .join("journal.jsonl")
            .is_file()
    );
    assert_eq!(
        srv_nested.list_sessions().unwrap(),
        vec!["S_NESTED".to_owned()]
    );
    srv_nested.close().await;

    // 3) Flat compatibility layout with StorageLockScope::Session (both dot-prefixed and non-dot lock files)
    let flat_dir = tempfile::tempdir().unwrap();
    let mut flat_opts = AgentServerOptions::new(
        flat_dir.path(),
        vec![profile.clone()],
        vec![default_provider()],
    )
    .with_lock_scope(StorageLockScope::Session)
    .with_layout(StorageLayout::Flat)
    .with_sessions_dir("runs")
    .with_lock_file(".app.lock");
    flat_opts.registered_tools = vec![make_large_tool()];
    flat_opts.protocol = Some(MockProtocol::from_responses(vec![
        tool_reply(vec![json!({
            "id": "c1",
            "name": "emit_large",
            "arguments": r#"{"tag":"flat"}"#,
        })]),
        text_reply(&"F".repeat(10_000)),
    ]));
    let srv_flat = create_agent_server(flat_opts).unwrap();
    let mut cs_f = CreateSessionOptions::new("main");
    cs_f.session_id = Some("S_FLAT".into());
    let flat_sess = srv_flat.create_session(cs_f).await.unwrap();
    flat_sess.submit("go flat", None, None).await.unwrap();
    flat_sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert!(flat_dir.path().join("runs").join("S_FLAT.jsonl").is_file());
    assert!(flat_dir.path().join("runs").join("S_FLAT.app.lock").is_file());
    assert!(flat_dir.path().join("runs").join("S_FLAT.artifacts").is_dir());
    assert_eq!(srv_flat.list_sessions().unwrap(), vec!["S_FLAT".to_owned()]);

    // Place an unrelated sibling file `runs/S_FLAT` to verify [P0-2]: Flat delete NEVER deletes `sessions_root.join(sid)`!
    let unrelated_sibling = flat_dir.path().join("runs").join("S_FLAT");
    fs::write(&unrelated_sibling, b"keep-me").unwrap();

    let flat_fork = srv_flat
        .fork_session(
            "S_FLAT",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("S_FLAT_2".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();
    assert!(flat_dir.path().join("runs").join("S_FLAT_2.jsonl").is_file());
    assert!(flat_dir.path().join("runs").join("S_FLAT_2.app.lock").is_file());
    let flat_fact = &flat_fork.tool_facts(Some("main"), None, None, 0).unwrap()[0];
    let flat_val = flat_fork
        .tool_value(flat_fact["callRef"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(flat_val["tag"], json!("flat"));

    srv_flat.delete_session("S_FLAT").await.unwrap();
    assert!(!flat_dir.path().join("runs").join("S_FLAT.jsonl").exists());
    assert!(!flat_dir.path().join("runs").join("S_FLAT.app.lock").exists());
    assert!(!flat_dir.path().join("runs").join("S_FLAT.artifacts").exists());
    assert!(
        unrelated_sibling.is_file(),
        "[P0-2]: Flat delete must NEVER remove unrelated sessions_root.join(sid) entry"
    );
    assert_eq!(
        srv_flat.list_sessions().unwrap(),
        vec!["S_FLAT_2".to_owned()]
    );
    srv_flat.close().await;

    // Non-dot lock_file in Flat + Session -> `<sid>.<lock_file>`
    let flat_nd_dir = tempfile::tempdir().unwrap();
    let mut flat_nd_opts =
        AgentServerOptions::new(flat_nd_dir.path(), vec![profile], vec![default_provider()])
            .with_storage(
                StorageOptions::new()
                    .with_lock_scope(StorageLockScope::Session)
                    .with_layout(StorageLayout::Flat)
                    .with_lock_file("owner.lock"),
            );
    flat_nd_opts.registered_tools = vec![make_large_tool()];
    let srv_flat_nd = create_agent_server(flat_nd_opts).unwrap();
    let mut cs_nd = CreateSessionOptions::new("main");
    cs_nd.session_id = Some("S_ND".into());
    srv_flat_nd.create_session(cs_nd).await.unwrap();
    assert!(
        flat_nd_dir
            .path()
            .join("sessions")
            .join("S_ND.owner.lock")
            .is_file()
    );
    srv_flat_nd.close().await;
}

#[test]
fn v070_rejects_invalid_storage_options_matrix_before_touching_disk() {
    let base_dir = tempfile::tempdir().unwrap();
    let profile = make_profile_with_tools(vec![]);

    // Empty / whitespace data_dir
    for bad_dir in ["", "   "] {
        let err = create_agent_server(AgentServerOptions::new(
            bad_dir,
            vec![profile.clone()],
            vec![default_provider()],
        ))
        .err()
        .unwrap();
        assert_eq!(err.code, "invalid-server-config");
        assert_eq!(err.status, 400);
    }

    let invalid_cases: Vec<(&str, StorageOptions)> = vec![
        ("empty lock_file", StorageOptions::new().with_lock_file("")),
        ("whitespace lock_file", StorageOptions::new().with_lock_file("   ")),
        ("leading space lock_file", StorageOptions::new().with_lock_file(" .lock")),
        ("trailing space lock_file", StorageOptions::new().with_lock_file(".lock ")),
        ("dot lock_file", StorageOptions::new().with_lock_file(".")),
        ("dotdot lock_file", StorageOptions::new().with_lock_file("..")),
        ("trailing dot lock_file", StorageOptions::new().with_lock_file("foo.")),
        ("slash in lock_file", StorageOptions::new().with_lock_file("sub/.lock")),
        ("backslash in lock_file", StorageOptions::new().with_lock_file(r"sub\.lock")),
        ("nul in lock_file", StorageOptions::new().with_lock_file("bad\0.lock")),
        ("c0 ctrl in lock_file", StorageOptions::new().with_lock_file("bad\x1f.lock")),
        ("del ctrl in lock_file", StorageOptions::new().with_lock_file("bad\x7f.lock")),
        ("c1 ctrl in lock_file", StorageOptions::new().with_lock_file("bad\u{0085}.lock")),
        ("windows char in lock_file", StorageOptions::new().with_lock_file("bad:lock")),
        ("windows wildcard in lock_file", StorageOptions::new().with_lock_file("bad*.lock")),
        ("windows reserved CON", StorageOptions::new().with_lock_file("CON")),
        ("windows reserved con.lock", StorageOptions::new().with_lock_file("con.lock")),
        ("windows reserved CON space", StorageOptions::new().with_lock_file("CON .lock")),
        ("windows reserved NUL", StorageOptions::new().with_lock_file("NUL")),
        ("windows reserved COM1.lock", StorageOptions::new().with_lock_file("COM1.lock")),
        ("windows reserved LPT9", StorageOptions::new().with_lock_file("LPT9")),
        ("overlong lock_file", StorageOptions::new().with_lock_file("a".repeat(129))),
        // PerSessionDir + Session reserved collisions (case-insensitive)
        (
            "per-session lock=artifacts",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_lock_file("artifacts"),
        ),
        (
            "per-session lock=ARTIFACTS",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_lock_file("ARTIFACTS"),
        ),
        (
            "per-session lock=index",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_lock_file("index"),
        ),
        (
            "per-session lock=Index",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_lock_file("Index"),
        ),
        (
            "per-session lock=skills.json",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_lock_file("skills.json"),
        ),
        (
            "per-session lock=SKILLS.JSON",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_lock_file("SKILLS.JSON"),
        ),
        (
            "per-session lock=journal.jsonl",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_lock_file("journal.jsonl"),
        ),
        (
            "per-session lock=JOURNAL.JSONL",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_lock_file("JOURNAL.JSONL"),
        ),
        (
            "per-session lock matches custom journal case-insensitively",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_journal_file("events.jsonl")
                .with_lock_file("Events.jsonl"),
        ),
        // Flat + Session reserved suffix collisions (case-insensitive & suffix match [P0-3])
        (
            "flat session lock=.jsonl",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_layout(StorageLayout::Flat)
                .with_lock_file(".jsonl"),
        ),
        (
            "flat session lock=app.jsonl (phantom session)",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_layout(StorageLayout::Flat)
                .with_lock_file("app.jsonl"),
        ),
        (
            "flat session lock=.app.JSONL (case-insensitive suffix)",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_layout(StorageLayout::Flat)
                .with_lock_file(".app.JSONL"),
        ),
        (
            "flat session lock=artifacts",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_layout(StorageLayout::Flat)
                .with_lock_file("artifacts"),
        ),
        (
            "flat session lock=foo.ARTIFACTS",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_layout(StorageLayout::Flat)
                .with_lock_file("foo.ARTIFACTS"),
        ),
        (
            "flat session lock=foo.index",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_layout(StorageLayout::Flat)
                .with_lock_file("foo.index"),
        ),
        (
            "flat session lock=foo.skills.json",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Session)
                .with_layout(StorageLayout::Flat)
                .with_lock_file("foo.skills.json"),
        ),
        // Volume lock vs sessions_dir collisions (case-insensitive + [P0-2] empty sessions_dir)
        (
            "volume lock equals sessions_dir",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Volume)
                .with_sessions_dir("sessions")
                .with_lock_file("sessions"),
        ),
        (
            "volume lock equals sessions_dir case-insensitively",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Volume)
                .with_sessions_dir("sessions/sub")
                .with_lock_file("SESSIONS"),
        ),
        (
            "volume lock -wal sidecar conflicts with sessions_dir",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Volume)
                .with_sessions_dir(".lock-wal/sub")
                .with_lock_file(".lock"),
        ),
        (
            "volume lock -journal sidecar conflicts with sessions_dir",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Volume)
                .with_sessions_dir(".lock-journal")
                .with_lock_file(".lock"),
        ),
        (
            "volume lock -shm sidecar conflicts with sessions_dir",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Volume)
                .with_sessions_dir(".lock-shm")
                .with_lock_file(".lock"),
        ),
        (
            "volume lock flat root ends with .jsonl",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Volume)
                .with_layout(StorageLayout::Flat)
                .with_sessions_dir("")
                .with_lock_file("main.jsonl"),
        ),
        (
            "volume lock root alnum collides with sessionId [P0-2]",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Volume)
                .with_sessions_dir("")
                .with_lock_file("app.lock"),
        ),
        (
            "volume lock root dot-prefixed .jsonl suffix [P0-2]",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Volume)
                .with_sessions_dir("")
                .with_lock_file(".meta.jsonl"),
        ),
        (
            "volume lock root dot-prefixed .artifacts suffix [P0-2]",
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Volume)
                .with_sessions_dir("")
                .with_lock_file(".meta.ARTIFACTS"),
        ),
        // sessions_dir validation
        ("abs sessions_dir", StorageOptions::new().with_sessions_dir("/abs/path")),
        ("escape sessions_dir", StorageOptions::new().with_sessions_dir("../escape")),
        ("inner dotdot sessions_dir", StorageOptions::new().with_sessions_dir("a/../b")),
        ("inner dot sessions_dir", StorageOptions::new().with_sessions_dir("a/./b")),
        ("backslash sessions_dir", StorageOptions::new().with_sessions_dir(r"a\b")),
        ("colon sessions_dir", StorageOptions::new().with_sessions_dir("C:drive")),
        ("double slash sessions_dir", StorageOptions::new().with_sessions_dir("a//b")),
        ("trailing slash sessions_dir", StorageOptions::new().with_sessions_dir("trailing/")),
        ("leading space segment", StorageOptions::new().with_sessions_dir("a/ b")),
        ("trailing dot segment", StorageOptions::new().with_sessions_dir("a/b.")),
        ("windows reserved segment", StorageOptions::new().with_sessions_dir("a/CON/b")),
        ("c1 ctrl in sessions_dir", StorageOptions::new().with_sessions_dir("a/b\u{0090}")),
        ("overlong sessions_dir", StorageOptions::new().with_sessions_dir("a".repeat(257))),
        // journal_file validation
        ("journal no ext", StorageOptions::new().with_journal_file("no-extension")),
        ("journal bare .jsonl", StorageOptions::new().with_journal_file(".jsonl")),
        ("journal dot-prefixed", StorageOptions::new().with_journal_file(".hidden.jsonl")),
        ("journal path sep", StorageOptions::new().with_journal_file("dir/journal.jsonl")),
        ("journal uppercase ext", StorageOptions::new().with_journal_file("events.JSONL")),
        ("journal windows reserved", StorageOptions::new().with_journal_file("CON.jsonl")),
        (
            "flat rejects custom journal_file",
            StorageOptions::new()
                .with_layout(StorageLayout::Flat)
                .with_journal_file("events.jsonl"),
        ),
    ];

    for (idx, (label, storage)) in invalid_cases.into_iter().enumerate() {
        let untouched = base_dir.path().join(format!("never-created-{idx}"));
        let err = create_agent_server(
            AgentServerOptions::new(&untouched, vec![profile.clone()], vec![default_provider()])
                .with_storage(storage),
        )
        .err()
        .unwrap_or_else(|| panic!("case #{idx} ({label}) MUST be rejected"));
        assert_eq!(
            err.code, "invalid-server-config",
            "case #{idx} ({label}) wrong code"
        );
        assert_eq!(err.status, 400, "case #{idx} ({label}) wrong status");
        assert!(
            !untouched.exists(),
            "case #{idx} ({label}) MUST NOT touch disk before failing validation"
        );
    }
}

/// Subprocess worker entry point invoked by `v070_session_lock_scope_multiprocess_concurrency_live_fork_atomic_delete_and_sigkill`.
#[tokio::test]
async fn v070_multiproc_child_helper() {
    let Ok(mode) = std::env::var("SOLARIS_V070_CHILD_MODE") else {
        return;
    };
    let data_dir = PathBuf::from(std::env::var("SOLARIS_V070_DATA_DIR").unwrap());
    let storage = StorageOptions::new()
        .with_lock_scope(StorageLockScope::Session)
        .with_layout(StorageLayout::PerSessionDir)
        .with_sessions_dir("")
        .with_lock_file(".grow.lock")
        .with_journal_file("events.jsonl");

    let hold_tool = define_tool(ToolOptions::new(
        "hold_turn",
        "Hold turn 2 open while parent process forks P1.",
        json!({"type": "object"}),
        Arc::new(|_, _| {
            Box::pin(async {
                println!("TURN2_ACTIVE");
                let _ = std::io::stdout().flush();
                // Wait for parent to write "FINISH\n" on stdin on a blocking thread.
                tokio::task::spawn_blocking(|| {
                    let stdin = std::io::stdin();
                    let mut line = String::new();
                    let mut reader = BufReader::new(stdin.lock());
                    loop {
                        line.clear();
                        match reader.read_line(&mut line) {
                            Ok(0) => break,
                            Ok(_) if line.contains("FINISH") => break,
                            Ok(_) => {}
                            Err(_) => break,
                        }
                    }
                })
                .await
                .unwrap();
                Ok(json!({"held": true}))
            })
        }),
    ))
    .unwrap();

    let profile = make_profile_with_tools(vec!["emit_large", "hold_turn"]);
    let mut opts = AgentServerOptions::new(&data_dir, vec![profile], vec![default_provider()])
        .with_storage(if mode == "sigkill_active" {
            StorageOptions::default()
        } else {
            storage
        });
    opts.registered_tools = vec![make_large_tool(), hold_tool];
    opts.protocol = Some(if mode == "sigkill_active" {
        MockProtocol::from_responses(vec![
            tool_reply(vec![json!({
                "id": "crash_c1",
                "name": "hold_turn",
                "arguments": "{}",
            })]),
            text_reply("never-reached-before-sigkill"),
        ])
    } else {
        MockProtocol::from_responses(vec![
            tool_reply(vec![json!({
                "id": "c1",
                "name": "emit_large",
                "arguments": r#"{"tag":"peer1"}"#,
            })]),
            text_reply("peer-turn-1-done"),
            tool_reply(vec![json!({
                "id": "c2",
                "name": "hold_turn",
                "arguments": "{}",
            })]),
            text_reply("peer-turn-2-done"),
        ])
    });

    let srv = create_agent_server(opts).unwrap();
    if mode == "sigkill" {
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("S_KILL".into());
        let _sess = srv.create_session(cs).await.unwrap();
        println!("KILL_READY");
        let _ = std::io::stdout().flush();
        tokio::time::sleep(Duration::from_secs(30)).await;
    } else if mode == "sigkill_active" {
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("S_CRASH".into());
        let sess = srv.create_session(cs).await.unwrap();
        sess.submit("crash mid-turn", None, None).await.unwrap();
        tokio::time::sleep(Duration::from_secs(30)).await;
    } else {
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("S1".into());
        let s1 = srv.create_session(cs).await.unwrap();
        s1.submit("turn 1", None, None).await.unwrap();
        s1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let sp = s1
            .list_safe_points(None, None, 0)
            .unwrap()["items"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["pointId"]
            .as_str()
            .unwrap()
            .to_owned();
        println!("P1:{sp}");
        let _ = std::io::stdout().flush();
        s1.submit("turn 2", None, None).await.unwrap();
        s1.when_idle(Some(Duration::from_secs(15))).await.unwrap();
        s1.close().await;
        srv.close().await;
        println!("PEER_CLOSED");
        let _ = std::io::stdout().flush();
    }
}

#[tokio::test]
async fn v070_session_lock_scope_multiprocess_concurrency_live_fork_atomic_delete_and_sigkill() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path();
    let storage = StorageOptions::new()
        .with_lock_scope(StorageLockScope::Session)
        .with_layout(StorageLayout::PerSessionDir)
        .with_sessions_dir("")
        .with_lock_file(".grow.lock")
        .with_journal_file("events.jsonl");

    let exe = std::env::current_exe().unwrap();
    let mut child = Command::new(&exe)
        .args(["--exact", "v070_multiproc_child_helper", "--nocapture"])
        .env("SOLARIS_V070_CHILD_MODE", "live")
        .env("SOLARIS_V070_DATA_DIR", data_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn child test process");

    let mut child_stdin = child.stdin.take().unwrap();
    let child_stdout = child.stdout.take().unwrap();
    let (line_tx, mut line_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    std::thread::spawn(move || {
        let reader = BufReader::new(child_stdout);
        for line in reader.lines().map_while(Result::ok) {
            let _ = line_tx.send(line);
        }
    });

    async fn wait_for_prefix(
        rx: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
        prefix: &str,
    ) -> String {
        tokio::time::timeout(Duration::from_secs(15), async {
            while let Some(line) = rx.recv().await {
                let trimmed = line.trim();
                if trimmed.starts_with(prefix) {
                    return trimmed.to_owned();
                }
            }
            panic!("child exited before printing prefix {prefix}");
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for child prefix {prefix}"))
    }

    let p1_line = wait_for_prefix(&mut line_rx, "P1:").await;
    let p1_id = p1_line.strip_prefix("P1:").unwrap().to_owned();
    let _ = wait_for_prefix(&mut line_rx, "TURN2_ACTIVE").await;

    // Parent opens a second AgentServer on the EXACT same data_dir with the same profile & tools!
    let hold_tool_parent = define_tool(ToolOptions::new(
        "hold_turn",
        "Hold turn 2 open while parent process forks P1.",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"held": true})) })),
    ))
    .unwrap();
    let profile = make_profile_with_tools(vec!["emit_large", "hold_turn"]);
    let mut parent_opts =
        AgentServerOptions::new(data_dir, vec![profile], vec![default_provider()])
            .with_storage(storage.clone());
    parent_opts.registered_tools = vec![make_large_tool(), hold_tool_parent];
    parent_opts.protocol = Some(MockProtocol::from_responses(vec![
        text_reply("s2-reply"),
        text_reply("s3-forked-reply"),
    ]));
    let parent_srv = create_agent_server(parent_opts).unwrap();

    // 1) Parent creates & runs S2 concurrently while child holds S1 -> zero lock conflict!
    let mut cs2 = CreateSessionOptions::new("main");
    cs2.session_id = Some("S2".into());
    let s2 = parent_srv.create_session(cs2).await.unwrap();
    s2.submit("hello s2", None, None).await.unwrap();
    s2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(s2.turns(Some("main")).unwrap()[0]["output"], json!("s2-reply"));
    assert_eq!(
        parent_srv.list_sessions().unwrap(),
        vec!["S1".to_owned(), "S2".to_owned()]
    );

    // 2) Opening non-existent session returns 404 and MUST NOT create empty dir or orphan lock.
    let err_404 = parent_srv.open_session("NO_SUCH").await.unwrap_err();
    assert_eq!(err_404.code, "session-not-found");
    assert_eq!(err_404.status, 404);
    assert!(!data_dir.join("NO_SUCH").exists());

    // 3) Opening S1 while child holds S1 -> 409 session-already-open.
    let err_open = parent_srv.open_session("S1").await.unwrap_err();
    assert_eq!(err_open.code, "session-already-open");
    assert_eq!(err_open.status, 409);
    let open_details = err_open.details.unwrap();
    assert_eq!(open_details["constraint"], json!("storage-owner"));
    assert_eq!(open_details["sessionId"], json!("S1"));

    // 4) Deleting S1 while child holds S1 -> 409 session-already-open & S1 remains intact!
    let err_del = parent_srv.delete_session("S1").await.unwrap_err();
    assert_eq!(err_del.code, "session-already-open");
    assert_eq!(err_del.status, 409);
    assert!(data_dir.join("S1").join("events.jsonl").is_file());

    // 5) Head fork (no point_id) of S1 while child holds S1 -> 409 session-already-open & zero orphan dir!
    let err_head_fork = parent_srv
        .fork_session(
            "S1",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("S_HEAD_FAIL".into()),
                metadata: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err_head_fork.code, "session-already-open");
    assert_eq!(err_head_fork.status, 409);
    assert!(!data_dir.join("S_HEAD_FAIL").exists());

    // 6) Historical safePoint fork of S1 WHILE child is actively running Turn 2 -> SUCCEEDS lock-free!
    let s1_path = data_dir.join("S1").join("events.jsonl");
    let s1_size_before = fs::metadata(&s1_path).unwrap().len();
    let s3 = parent_srv
        .fork_session(
            "S1",
            ForkSessionOptions {
                point_id: Some(p1_id.clone()),
                new_session_id: Some("S3".into()),
                metadata: Some(json!({"forkedLive": true})),
            },
        )
        .await
        .unwrap();
    assert_eq!(s3.session_id(), "S3");
    assert_eq!(
        s3.view().unwrap()["conversations"][0]["metadata"],
        json!({"forkedLive": true})
    );
    let s3_fact = &s3.tool_facts(Some("main"), None, None, 0).unwrap()[0];
    let s3_val = s3
        .tool_value(s3_fact["callRef"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(s3_val["tag"], json!("peer1"));
    assert!(fs::metadata(&s1_path).unwrap().len() >= s1_size_before);

    // S3 owns its own session lock and advances independently.
    s3.submit("branch work", None, None).await.unwrap();
    s3.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        s3.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("s3-forked-reply")
    );

    // 7) Release child turn 2 & wait for clean exit -> parent immediately takes over S1!
    child_stdin.write_all(b"FINISH\n").unwrap();
    child_stdin.flush().unwrap();
    drop(child_stdin);
    let _ = wait_for_prefix(&mut line_rx, "PEER_CLOSED").await;
    let status = child.wait().unwrap();
    assert!(status.success(), "child process failed: {status:?}");

    let s1_taken = parent_srv.open_session("S1").await.unwrap();
    let s1_turns = s1_taken.turns(Some("main")).unwrap();
    assert_eq!(s1_turns.len(), 2);
    assert_eq!(s1_turns[1]["status"], json!("completed"));
    assert_eq!(s1_turns[1]["output"], json!("peer-turn-2-done"));
    s1_taken.close().await;

    // 8) Read-only fork_session(point_id) ignores uncommitted torn tail (even split UTF-8!) WITHOUT truncating!
    {
        let mut f = OpenOptions::new().append(true).open(&s1_path).unwrap();
        f.write_all(b"{\"version\":1,\"seq\":999,\"changes\":[{\"id\":\"partial")
            .unwrap();
        // Incomplete 3-byte UTF-8 sequence to ensure byte-slicing happens BEFORE UTF-8 decoding!
        f.write_all(&[0xe4, 0xb8]).unwrap();
        f.sync_all().unwrap();
    }
    let torn_size = fs::metadata(&s1_path).unwrap().len();
    let s4 = parent_srv
        .fork_session(
            "S1",
            ForkSessionOptions {
                point_id: Some(p1_id),
                new_session_id: Some("S4_TORN_SAFE".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(s4.session_id(), "S4_TORN_SAFE");
    assert_eq!(
        fs::metadata(&s1_path).unwrap().len(),
        torn_size,
        "read-only pointId fork MUST NOT truncate source torn tail"
    );

    // 9) Atomic delete_session of open quiescent session S2 + immediate same-ID recreate!
    parent_srv.delete_session("S2").await.unwrap();
    assert!(!data_dir.join("S2").exists());
    assert!(!parent_srv.list_sessions().unwrap().contains(&"S2".to_owned()));
    // No leftover `.delete-*` staging directories.
    let leftover_delete = fs::read_dir(data_dir)
        .unwrap()
        .flatten()
        .any(|e| e.file_name().to_string_lossy().starts_with(".delete-"));
    assert!(!leftover_delete, "no leftover .delete-* staging dir");

    let mut cs2_re = CreateSessionOptions::new("main");
    cs2_re.session_id = Some("S2".into());
    let s2_recreated = parent_srv.create_session(cs2_re).await.unwrap();
    assert_eq!(s2_recreated.session_id(), "S2");

    // 10) SIGKILL child holding session lock S_KILL -> OS reclaims lock -> parent opens S_KILL immediately!
    let mut kill_child = Command::new(&exe)
        .args(["--exact", "v070_multiproc_child_helper", "--nocapture"])
        .env("SOLARIS_V070_CHILD_MODE", "sigkill")
        .env("SOLARIS_V070_DATA_DIR", data_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn sigkill child");
    let kill_stdout = kill_child.stdout.take().unwrap();
    let (ktx, mut krx) = tokio::sync::mpsc::unbounded_channel::<String>();
    std::thread::spawn(move || {
        let reader = BufReader::new(kill_stdout);
        for line in reader.lines().map_while(Result::ok) {
            let _ = ktx.send(line);
        }
    });
    let _ = wait_for_prefix(&mut krx, "KILL_READY").await;
    // Verify lock is genuinely held while child is alive.
    let busy_err = parent_srv.open_session("S_KILL").await.unwrap_err();
    assert_eq!(busy_err.code, "session-already-open");
    assert_eq!(busy_err.status, 409);

    kill_child.kill().unwrap();
    let _ = kill_child.wait().unwrap();

    let reclaimed = parent_srv.open_session("S_KILL").await.unwrap();
    assert_eq!(reclaimed.session_id(), "S_KILL");
    parent_srv.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn v070_adversarial_single_flight_close_missing_artifact_rollback_and_error_cleanup() {
    // 1) [P1-1]: Single-flight Session::close() — concurrent callers MUST BOTH wait for full drain & lock release!
    let dir1 = tempfile::tempdir().unwrap();
    let storage_sess = StorageOptions::new().with_lock_scope(StorageLockScope::Session);
    let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
    let started_slot = Arc::new(std::sync::Mutex::new(Some(started_tx)));
    let (drop_entered_tx, drop_entered_rx) = tokio::sync::oneshot::channel::<()>();
    let drop_entered_slot = Arc::new(std::sync::Mutex::new(Some(drop_entered_tx)));
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx_slot = Arc::new(std::sync::Mutex::new(Some(release_rx)));

    struct GatedDrop {
        entered: Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
        release: Arc<std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>>,
    }
    impl Drop for GatedDrop {
        fn drop(&mut self) {
            if let Some(tx) = self.entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_millis(250));
            }
        }
    }

    let slow_cancel_tool = define_tool(ToolOptions::new(
        "slow_cancel",
        "Deterministically pauses turn_task during Session::close() drain",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let started = Arc::clone(&started_slot);
            let entered = Arc::clone(&drop_entered_slot);
            let release = Arc::clone(&release_rx_slot);
            Box::pin(async move {
                let _guard = GatedDrop { entered, release };
                if let Some(tx) = started.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(json!({"stopped": true}))
            })
        }),
    ))
    .unwrap();
    let mut prof1_opts = ProfileOptions::new("main", "v0.7.0 single-flight close", "prov/fast");
    prof1_opts.tools = vec!["slow_cancel".into()];
    let prof1 = define_profile(prof1_opts).unwrap();
    let mut opts1 = AgentServerOptions::new(dir1.path(), vec![prof1.clone()], vec![default_provider()])
        .with_storage(storage_sess.clone());
    opts1.registered_tools = vec![slow_cancel_tool];
    opts1.protocol = Some(MockProtocol::from_responses(vec![tool_reply(vec![json!({
        "id": "sc1",
        "name": "slow_cancel",
        "arguments": "{}",
    })])]));
    let srv1 = Arc::new(create_agent_server(opts1).unwrap());
    let mut cs1 = CreateSessionOptions::new("main");
    cs1.session_id = Some("S_SF".into());
    let s1 = srv1.create_session(cs1).await.unwrap();
    s1.submit("start slow tool", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), started_rx)
        .await
        .unwrap()
        .unwrap();

    // Fire close_a -> deterministically wait until close_a is paused inside abort_for_cancel() drain!
    let s1_a = Arc::clone(&s1);
    let s1_b = Arc::clone(&s1);
    let srv1_c = Arc::clone(&srv1);
    let close_a = tokio::spawn(async move { s1_a.close().await });
    tokio::time::timeout(Duration::from_secs(5), drop_entered_rx)
        .await
        .unwrap()
        .unwrap();

    // While close_a is mid-drain, open_session MUST NOT return the closing handle!
    let mid_open_err = srv1_c.open_session("S_SF").await.unwrap_err();
    assert_eq!(mid_open_err.code, "session-already-open");
    assert_eq!(mid_open_err.status, 409);

    // Concurrent close_b MUST NOT return early while close_a is still draining!
    let mut close_b = tokio::spawn(async move { s1_b.close().await });
    assert!(
        tokio::time::timeout(Duration::from_millis(60), &mut close_b)
            .await
            .is_err(),
        "concurrent Session::close() MUST wait for full drain instead of returning early"
    );

    // Release drain -> close_b MUST return ONLY after journal close & session lock release complete!
    let _ = release_tx.send(());
    close_b.await.unwrap();
    let mut peer_opts = AgentServerOptions::new(dir1.path(), vec![prof1], vec![default_provider()])
        .with_storage(storage_sess);
    peer_opts.registered_tools = vec![
        define_tool(ToolOptions::new(
            "slow_cancel",
            "stub",
            json!({"type": "object"}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
        ))
        .unwrap(),
    ];
    let peer_srv = create_agent_server(peer_opts).unwrap();
    let reopened = peer_srv
        .open_session("S_SF")
        .await
        .expect("single-flight close_b MUST wait until session lock is released");
    assert_eq!(reopened.session_id(), "S_SF");
    close_a.await.unwrap();
    // Concurrent AND sequential double close() checks (verifies send_replace(true) never hangs!)
    reopened.close().await;
    reopened.close().await;
    peer_srv.close().await;
    peer_srv.close().await;

    let srv1_a = Arc::clone(&srv1);
    let srv1_b = Arc::clone(&srv1);
    let ((), ()) = tokio::join!(srv1_a.close(), srv1_b.close());
    srv1.close().await;

    // 2) [P1-2]: fork_session verifies required source artifacts and executes full locked rollback if missing!
    let dir2 = tempfile::tempdir().unwrap();
    let prof2 = make_profile_with_tools(vec!["emit_large"]);
    let mut opts2 = AgentServerOptions::new(dir2.path(), vec![prof2], vec![default_provider()])
        .with_lock_scope(StorageLockScope::Session);
    opts2.registered_tools = vec![make_large_tool()];
    opts2.protocol = Some(MockProtocol::from_responses(vec![
        tool_reply(vec![json!({
            "id": "e1",
            "name": "emit_large",
            "arguments": r#"{"tag":"must_exist"}"#,
        })]),
        text_reply("ok"),
    ]));
    let srv2 = create_agent_server(opts2).unwrap();
    let mut cs2 = CreateSessionOptions::new("main");
    cs2.session_id = Some("S_ART".into());
    let s_art = srv2.create_session(cs2).await.unwrap();
    s_art.submit("emit artifact", None, None).await.unwrap();
    s_art.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    s_art.close().await;

    // Delete the required evidence artifact from S_ART/artifacts/
    let art_dir = dir2.path().join("sessions").join("S_ART").join("artifacts");
    for entry in fs::read_dir(&art_dir).unwrap().flatten() {
        fs::remove_file(entry.path()).unwrap();
    }
    let fork_err = srv2
        .fork_session(
            "S_ART",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("S_ART_BROKEN".into()),
                metadata: None,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(fork_err.code, "artifact-unavailable");
    assert_eq!(fork_err.status, 503);
    assert!(
        !dir2.path().join("sessions").join("S_ART_BROKEN").exists(),
        "failed fork rollback MUST leave zero destination dir or orphan lock"
    );
    // Destination lock MUST have been released cleanly so same ID can be created immediately!
    let mut cs_reuse = CreateSessionOptions::new("main");
    cs_reuse.session_id = Some("S_ART_BROKEN".into());
    let reused = srv2.create_session(cs_reuse).await.unwrap();
    assert_eq!(reused.session_id(), "S_ART_BROKEN");
    srv2.close().await;

    // 3) [P1-3]: Zero directory resurrection / zero orphan lock on 404 in BOTH PerSessionDir and Flat!
    for layout in [StorageLayout::PerSessionDir, StorageLayout::Flat] {
        let dir3 = tempfile::tempdir().unwrap();
        let srv3 = create_agent_server(
            AgentServerOptions::new(
                dir3.path(),
                vec![make_profile_with_tools(vec![])],
                vec![default_provider()],
            )
            .with_lock_scope(StorageLockScope::Session)
            .with_layout(layout),
        )
        .unwrap();
        assert_eq!(
            srv3.open_session("GHOST").await.unwrap_err().code,
            "session-not-found"
        );
        assert_eq!(
            srv3.delete_session("GHOST").await.unwrap_err().code,
            "session-not-found"
        );
        assert_eq!(
            srv3.fork_session("GHOST", ForkSessionOptions::default())
                .await
                .unwrap_err()
                .code,
            "session-not-found"
        );
        let entries: Vec<_> = fs::read_dir(dir3.path().join("sessions"))
            .unwrap()
            .flatten()
            .collect();
        assert!(
            entries.is_empty(),
            "404 calls in {layout:?} MUST leave zero orphan dirs or lock files, found {entries:?}"
        );
        srv3.close().await;
    }

    // 4) [P1-4]: Zero volume-lock leak when post-lock `sessions_root` creation fails!
    let dir4 = tempfile::tempdir().unwrap();
    let blocker = dir4.path().join("blocked_sessions");
    fs::write(&blocker, b"not a directory").unwrap();
    let init_err = create_agent_server(
        AgentServerOptions::new(
            dir4.path(),
            vec![make_profile_with_tools(vec![])],
            vec![default_provider()],
        )
        .with_sessions_dir("blocked_sessions"),
    )
    .err()
    .expect("blocked sessions_root must fail");
    assert_eq!(init_err.code, "storage-failed");
    assert_eq!(init_err.status, 503);

    // Removing blocker allows immediate create_agent_server on the SAME data_dir (zero leaked volume lock!).
    fs::remove_file(&blocker).unwrap();
    let srv4 = create_agent_server(
        AgentServerOptions::new(
            dir4.path(),
            vec![make_profile_with_tools(vec![])],
            vec![default_provider()],
        )
        .with_sessions_dir("blocked_sessions"),
    )
    .expect("volume lock MUST NOT leak on post-lock init error");
    srv4.close().await;

    // 5) Opaque business payloads (metadata, inline tool output, AND terminal call inline `prepared`
    // parameters containing `{artifactRef: <64hex>, bytes: 99999}`) MUST NOT falsely fail `fork_session`!
    let dir5 = tempfile::tempdir().unwrap();
    let fake_hash = "a".repeat(64);
    let fake_hash_tool = fake_hash.clone();
    let business_tool = define_tool(ToolOptions::new(
        "return_ref_like",
        "Accepts and returns an inline JSON object that looks like an artifact descriptor",
        json!({
            "type": "object",
            "properties": {
                "artifactRef": {"type": "string"},
                "bytes": {"type": "integer"}
            }
        }),
        Arc::new(move |_, _| {
            let h = fake_hash_tool.clone();
            Box::pin(async move { Ok(json!({"artifactRef": h, "bytes": 42})) })
        }),
    ))
    .unwrap();
    let prof5 = make_profile_with_tools(vec!["return_ref_like"]);
    let mut opts5 = AgentServerOptions::new(dir5.path(), vec![prof5], vec![default_provider()])
        .with_lock_scope(StorageLockScope::Session);
    opts5.registered_tools = vec![business_tool];
    opts5.protocol = Some(MockProtocol::from_responses(vec![
        tool_reply(vec![json!({
            "id": "b1",
            "name": "return_ref_like",
            "arguments": format!(r#"{{"artifactRef":"{fake_hash}","bytes":99999}}"#),
        })]),
        text_reply("inline-ok"),
    ]));
    let srv5 = create_agent_server(opts5).unwrap();
    let mut cs5 = CreateSessionOptions::new("main");
    cs5.session_id = Some("S_BIZ".into());
    cs5.metadata = Some(json!({"artifactRef": fake_hash, "bytes": 42}));
    let s_biz = srv5.create_session(cs5).await.unwrap();
    s_biz.submit("run biz tool", None, None).await.unwrap();
    s_biz.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let forked_biz = srv5
        .fork_session(
            "S_BIZ",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("S_BIZ_FORK".into()),
                metadata: None,
            },
        )
        .await
        .expect("opaque business metadata/inline tool output with artifactRef-shaped JSON MUST fork cleanly");
    assert_eq!(forked_biz.session_id(), "S_BIZ_FORK");
    srv5.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn v070_p0_1_delete_session_vs_concurrent_close_race_and_cancel_drop_safety() {
    // Part A: Multi-threaded barrier-synchronized stress loop racing `delete_session(sid)`
    // against `session.close()` in BOTH `Session` and `Volume` lock scopes.
    for scope in [StorageLockScope::Session, StorageLockScope::Volume] {
        let dir = tempfile::tempdir().unwrap();
        let storage = StorageOptions::new().with_lock_scope(scope);
        let profile = make_profile_with_tools(vec![]);
        let srv = Arc::new(
            create_agent_server(
                AgentServerOptions::new(dir.path(), vec![profile.clone()], vec![default_provider()])
                    .with_storage(storage.clone()),
            )
            .unwrap(),
        );

        for round in 0..20 {
            let sid = format!("S_DC_{round}");
            let mut cs = CreateSessionOptions::new("main");
            cs.session_id = Some(sid.clone());
            let sess = srv.create_session(cs).await.unwrap();

            let barrier = Arc::new(tokio::sync::Barrier::new(2));
            let b_del = Arc::clone(&barrier);
            let b_cls = Arc::clone(&barrier);
            let srv_del = Arc::clone(&srv);
            let sid_del = sid.clone();
            let sess_cls = Arc::clone(&sess);

            let del_task = tokio::spawn(async move {
                b_del.wait().await;
                srv_del.delete_session(&sid_del).await
            });
            let cls_task = tokio::spawn(async move {
                b_cls.wait().await;
                sess_cls.close().await;
            });

            let (del_res, cls_res) = tokio::join!(del_task, cls_task);
            cls_res.unwrap();
            let del_res = del_res.unwrap();

            let sdir = dir.path().join("sessions").join(&sid);
            match del_res {
                Ok(()) => {
                    assert!(
                        !sdir.exists(),
                        "round {round} ({scope:?}): deleted session dir must be completely removed"
                    );
                    assert!(!srv.list_sessions().unwrap().contains(&sid));
                    // Zero lock leak: in Session scope a peer server can immediately recreate same ID.
                    if scope == StorageLockScope::Session {
                        let peer = create_agent_server(
                            AgentServerOptions::new(
                                dir.path(),
                                vec![profile.clone()],
                                vec![default_provider()],
                            )
                            .with_storage(storage.clone()),
                        )
                        .unwrap();
                        let mut re_cs = CreateSessionOptions::new("main");
                        re_cs.session_id = Some(sid.clone());
                        let re = peer.create_session(re_cs).await.expect(
                            "zero lock leak after delete/close race: peer must recreate immediately",
                        );
                        re.close().await;
                        peer.delete_session(&sid).await.unwrap();
                        peer.close().await;
                    }
                }
                Err(err) => {
                    assert!(
                        matches!(
                            err.code.as_str(),
                            "session-already-open" | "session-busy" | "session-not-found"
                        ),
                        "round {round} ({scope:?}): unexpected error code {:?}",
                        err.code
                    );
                    // Because `sess.close()` won, `delete_session` MUST NOT have deleted disk!
                    assert!(
                        sdir.join("journal.jsonl").is_file(),
                        "round {round} ({scope:?}): failed delete MUST leave journal intact on disk"
                    );
                    // Zero lock leak: peer (Session scope) or same srv (Volume scope) can reopen cleanly!
                    if scope == StorageLockScope::Session {
                        let peer = create_agent_server(
                            AgentServerOptions::new(
                                dir.path(),
                                vec![profile.clone()],
                                vec![default_provider()],
                            )
                            .with_storage(storage.clone()),
                        )
                        .unwrap();
                        let reopened = peer.open_session(&sid).await.expect(
                            "zero lock leak after sess.close() won race: peer must open intact session",
                        );
                        assert_eq!(reopened.session_id(), sid);
                        reopened.close().await;
                        peer.close().await;
                    } else {
                        let reopened = srv.open_session(&sid).await.unwrap();
                        assert_eq!(reopened.session_id(), sid);
                        reopened.close().await;
                    }
                }
            }
        }
        srv.close().await;
    }

    // Part B: Cancel/drop `delete_session(sid)` future deterministically mid-await during slow
    // `sess.close().await` drain (detached background task holding `GatedDrop`) -> asserts ZERO
    // lock leak (peer opens immediately) and ZERO unlocked disk deletion!
    let dir_cancel = tempfile::tempdir().unwrap();
    let storage_sess = StorageOptions::new().with_lock_scope(StorageLockScope::Session);
    let (drop_entered_tx, drop_entered_rx) = tokio::sync::oneshot::channel::<()>();
    let drop_entered_slot = Arc::new(std::sync::Mutex::new(Some(drop_entered_tx)));
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx_slot = Arc::new(std::sync::Mutex::new(Some(release_rx)));

    struct CancelGatedDrop {
        entered: Arc<std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
        release: Arc<std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>>,
    }
    impl Drop for CancelGatedDrop {
        fn drop(&mut self) {
            if let Some(tx) = self.entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = self.release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_millis(400));
            }
        }
    }

    let mut bg_opts = ToolOptions::new(
        "bg_hold",
        "Detached background task pausing Session::close() via BackgroundTaskManager::close()",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let entered = Arc::clone(&drop_entered_slot);
            let release = Arc::clone(&release_rx_slot);
            Box::pin(async move {
                let _guard = CancelGatedDrop { entered, release };
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(json!({"done": true}))
            })
        }),
    );
    bg_opts.background = Some(ToolBackground {
        kind: None,
        foreground_timeout_ms: Some(100),
        max_lifetime_ms: Some(30_000),
        allow_detach: Some(true),
    });
    let bg_tool = define_tool(bg_opts).unwrap();

    let mut p_cancel = ProfileOptions::new("main", "delete cancel safety", "prov/fast");
    p_cancel.tools = vec!["bg_hold".into()];
    p_cancel.background = Some(BackgroundOptions {
        max_tasks: Some(4),
        allow_detach: Some(true),
    });
    let prof_cancel = define_profile(p_cancel).unwrap();

    let step = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let step_c = Arc::clone(&step);
    let proto = MockProtocol::from_fn(move |req| {
        let cur = step_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if cur == 0 {
            return Ok(tool_reply(vec![json!({
                "id": "bg1",
                "name": "bg_hold",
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
                .expect("bg_hold tool receipt must contain taskId");
            return Ok(tool_reply(vec![json!({
                "id": "dt1",
                "name": "background_task",
                "arguments": json!({"action": "detach", "taskId": task_id}).to_string(),
            })]));
        }
        Ok(text_reply("detached-and-quiescent"))
    });

    let mut srv_opts = AgentServerOptions::new(
        dir_cancel.path(),
        vec![prof_cancel.clone()],
        vec![default_provider()],
    )
    .with_storage(storage_sess.clone());
    srv_opts.registered_tools = vec![bg_tool];
    srv_opts.protocol = Some(proto);
    let srv = Arc::new(create_agent_server(srv_opts).unwrap());

    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("S_CANCEL".into());
    let sess = srv.create_session(cs).await.unwrap();
    sess.submit("launch detached service", None, None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap()[0]["output"],
        json!("detached-and-quiescent")
    );

    // Start `delete_session("S_CANCEL")` and deterministically pause inside `sess.close().await`!
    let srv_del = Arc::clone(&srv);
    let del_handle = tokio::spawn(async move { srv_del.delete_session("S_CANCEL").await });
    tokio::time::timeout(Duration::from_secs(5), drop_entered_rx)
        .await
        .expect("delete_session must enter BackgroundTaskManager::close() drain")
        .unwrap();

    // Cancel/drop the `delete_session` future mid-await!
    del_handle.abort();
    let _ = del_handle.await;
    let _ = release_tx.send(());

    // 1) Disk directory MUST still exist (delete_session was cancelled before cleanup and never deletes unlocked).
    assert!(
        dir_cancel
            .path()
            .join("sessions")
            .join("S_CANCEL")
            .join("journal.jsonl")
            .is_file(),
        "cancelled delete_session MUST NOT delete disk directory"
    );

    // 2) ZERO lock leak: a peer AgentServer can IMMEDIATELY open `S_CANCEL` and read intact state!
    let mut peer_opts = AgentServerOptions::new(
        dir_cancel.path(),
        vec![prof_cancel],
        vec![default_provider()],
    )
    .with_storage(storage_sess);
    let mut stub_bg_opts = ToolOptions::new(
        "bg_hold",
        "stub",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
    );
    stub_bg_opts.background = Some(ToolBackground {
        kind: None,
        foreground_timeout_ms: Some(100),
        max_lifetime_ms: Some(30_000),
        allow_detach: Some(true),
    });
    peer_opts.registered_tools = vec![define_tool(stub_bg_opts).unwrap()];
    let peer = create_agent_server(peer_opts).unwrap();
    let peer_sess = peer
        .open_session("S_CANCEL")
        .await
        .expect("HeldSessionLockGuard::drop MUST release session lock on future cancellation");
    assert_eq!(
        peer_sess.turns(Some("main")).unwrap()[0]["output"],
        json!("detached-and-quiescent")
    );
    peer_sess.close().await;
    peer.close().await;

    // 3) Original server's `exclusive_ops`/`active_ops` MUST be clean so it can delete & close cleanly!
    srv.delete_session("S_CANCEL").await.unwrap();
    assert!(!dir_cancel.path().join("sessions").join("S_CANCEL").exists());
    srv.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn v070_p0_2_multithreaded_lifecycle_serialization_and_server_close_drain() {
    let profile = make_profile_with_tools(vec![]);

    // Part A: Multi-threaded concurrent 4-way `create_session("S_CR_{i}")` in `Volume` scope ->
    // strictly 1 winner + 3 `409 session-already-exists`, winner's directory & journal remain intact!
    let dir_cr = tempfile::tempdir().unwrap();
    let srv_cr = Arc::new(
        create_agent_server(AgentServerOptions::new(
            dir_cr.path(),
            vec![profile.clone()],
            vec![default_provider()],
        ))
        .unwrap(),
    );
    for round in 0..16 {
        let sid = format!("S_CR_{round}");
        let barrier = Arc::new(tokio::sync::Barrier::new(4));
        let mut tasks = Vec::new();
        for _ in 0..4 {
            let b = Arc::clone(&barrier);
            let s = Arc::clone(&srv_cr);
            let id = sid.clone();
            tasks.push(tokio::spawn(async move {
                b.wait().await;
                let mut cs = CreateSessionOptions::new("main");
                cs.session_id = Some(id);
                s.create_session(cs).await
            }));
        }
        let mut winners = Vec::new();
        let mut errors = Vec::new();
        for t in tasks {
            match t.await.unwrap() {
                Ok(sess) => winners.push(sess),
                Err(e) => errors.push(e),
            }
        }
        assert_eq!(winners.len(), 1, "round {round}: strictly 1 create_session winner");
        assert_eq!(errors.len(), 3, "round {round}: strictly 3 losers");
        for e in &errors {
            assert_eq!(e.code, "session-already-exists");
            assert_eq!(e.status, 409);
        }
        // Winner's directory, journal, and live handle MUST be intact (losers MUST NOT touch winner dir or open_sessions!).
        assert!(
            dir_cr
                .path()
                .join("sessions")
                .join(&sid)
                .join("journal.jsonl")
                .is_file()
        );
        assert_eq!(winners[0].session_id(), sid);
        assert!(winners[0].view().is_ok());
        // Idempotent open returns the exact same live winner handle!
        let opened = srv_cr.open_session(&sid).await.unwrap();
        assert!(Arc::ptr_eq(&winners[0], &opened));
        winners[0].close().await;
    }
    srv_cr.close().await;

    // Part B: Multi-threaded concurrent 4-way `open_session("S_OPEN_{i}")` in `Volume` scope ->
    // ALL 4 return the EXACT same live `Arc<Session>` idempotently (zero `409 session-already-exists`!).
    let dir_op = tempfile::tempdir().unwrap();
    let srv_op = Arc::new(
        create_agent_server(AgentServerOptions::new(
            dir_op.path(),
            vec![profile.clone()],
            vec![default_provider()],
        ))
        .unwrap(),
    );
    for round in 0..16 {
        let sid = format!("S_OPEN_{round}");
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some(sid.clone());
        let s = srv_op.create_session(cs).await.unwrap();
        s.close().await;

        let barrier = Arc::new(tokio::sync::Barrier::new(4));
        let mut tasks = Vec::new();
        for _ in 0..4 {
            let b = Arc::clone(&barrier);
            let srv_c = Arc::clone(&srv_op);
            let id = sid.clone();
            tasks.push(tokio::spawn(async move {
                b.wait().await;
                srv_c.open_session(&id).await
            }));
        }
        let mut handles = Vec::new();
        for t in tasks {
            handles.push(
                t.await
                    .unwrap()
                    .expect("concurrent open_session MUST succeed idempotently without 409"),
            );
        }
        for h in &handles[1..] {
            assert!(Arc::ptr_eq(&handles[0], h));
        }
        handles[0].close().await;
    }
    srv_op.close().await;

    // Part C: Multi-threaded concurrent `open_session("S_OD_{i}")` vs `delete_session("S_OD_{i}")`
    // in `Volume` scope -> NEVER resurrects a zombie empty `journal.jsonl`!
    let dir_od = tempfile::tempdir().unwrap();
    let srv_od = Arc::new(
        create_agent_server(AgentServerOptions::new(
            dir_od.path(),
            vec![profile.clone()],
            vec![default_provider()],
        ))
        .unwrap(),
    );
    for round in 0..20 {
        let sid = format!("S_OD_{round}");
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some(sid.clone());
        let s = srv_od.create_session(cs).await.unwrap();
        s.close().await;

        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let b_open = Arc::clone(&barrier);
        let b_del = Arc::clone(&barrier);
        let srv_o = Arc::clone(&srv_od);
        let srv_d = Arc::clone(&srv_od);
        let sid_o = sid.clone();
        let sid_d = sid.clone();

        let open_task = tokio::spawn(async move {
            b_open.wait().await;
            srv_o.open_session(&sid_o).await
        });
        let del_task = tokio::spawn(async move {
            b_del.wait().await;
            srv_d.delete_session(&sid_d).await
        });

        let (open_res, del_res) = tokio::join!(open_task, del_task);
        let open_res = open_res.unwrap();
        let del_res = del_res.unwrap();

        // Both linearizations are valid:
        // (1) delete wins -> del=Ok, open=Err(404 session-not-found)
        // (2) open wins -> open=Ok(sess), then delete waits on exclusive_ops and deletes sess -> del=Ok
        assert!(
            del_res.is_ok(),
            "round {round}: delete_session on quiescent session must succeed, got {del_res:?}"
        );
        match open_res {
            Ok(sess) => {
                // Open won first, then delete closed and removed it.
                assert_eq!(sess.view().unwrap_err().code, "session-closed");
            }
            Err(err) => {
                assert_eq!(err.code, "session-not-found");
                assert_eq!(err.status, 404);
            }
        }
        // CRITICAL INVARIANT: ZERO zombie empty `journal.jsonl` or session directory on disk!
        let sdir = dir_od.path().join("sessions").join(&sid);
        assert!(
            !sdir.exists(),
            "round {round}: open+delete race MUST NOT resurrect zombie dir or empty journal.jsonl"
        );
        assert!(!srv_od.list_sessions().unwrap().contains(&sid));
    }
    srv_od.close().await;

    // Part D: Concurrent `create_session` + `fork_session` racing with `AgentServer::close()`
    // in BOTH `Volume` and `Session` scopes -> once `close().await` returns, ZERO residual writes
    // or newly created directories appear afterwards!
    for scope in [StorageLockScope::Volume, StorageLockScope::Session] {
        for round in 0..8 {
            let dir_cl = tempfile::tempdir().unwrap();
            let storage = StorageOptions::new().with_lock_scope(scope);
            let srv = Arc::new(
                create_agent_server(
                    AgentServerOptions::new(
                        dir_cl.path(),
                        vec![profile.clone()],
                        vec![default_provider()],
                    )
                    .with_storage(storage.clone()),
                )
                .unwrap(),
            );
            let mut cs_src = CreateSessionOptions::new("main");
            cs_src.session_id = Some("S_SRC".into());
            let src_s = srv.create_session(cs_src).await.unwrap();
            src_s.close().await;

            let barrier = Arc::new(tokio::sync::Barrier::new(5));
            let mut op_tasks = Vec::new();
            for k in 0..2 {
                let b = Arc::clone(&barrier);
                let s = Arc::clone(&srv);
                let sid = format!("S_NEW_{k}");
                op_tasks.push(tokio::spawn(async move {
                    b.wait().await;
                    let mut cs = CreateSessionOptions::new("main");
                    cs.session_id = Some(sid.clone());
                    (sid, s.create_session(cs).await)
                }));
            }
            for k in 0..2 {
                let b = Arc::clone(&barrier);
                let s = Arc::clone(&srv);
                let sid = format!("S_FORK_{k}");
                op_tasks.push(tokio::spawn(async move {
                    b.wait().await;
                    let res = s
                        .fork_session(
                            "S_SRC",
                            ForkSessionOptions {
                                point_id: None,
                                new_session_id: Some(sid.clone()),
                                metadata: None,
                            },
                        )
                        .await;
                    (sid, res)
                }));
            }

            let b_close = Arc::clone(&barrier);
            let srv_close = Arc::clone(&srv);
            let close_task = tokio::spawn(async move {
                b_close.wait().await;
                srv_close.close().await;
            });

            close_task.await.unwrap();

            // Immediately snapshot `sessions/` the instant `srv.close().await` returns!
            let list_entries = |root: &std::path::Path| -> Vec<String> {
                let mut v: Vec<String> = fs::read_dir(root)
                    .unwrap()
                    .flatten()
                    .map(|e| e.file_name().to_string_lossy().into_owned())
                    .collect();
                v.sort();
                v
            };
            let sessions_dir = dir_cl.path().join("sessions");
            let snap_at_close = list_entries(&sessions_dir);

            // Join all concurrent tasks; every Ok session must already be closed, every Err must be 503 server-closed (or 409) with no orphan dir.
            for t in op_tasks {
                let (sid, res) = t.await.unwrap();
                match res {
                    Ok(sess) => {
                        assert_eq!(sess.view().unwrap_err().code, "session-closed");
                    }
                    Err(err) => {
                        assert!(
                            matches!(
                                err.code.as_str(),
                                "server-closed" | "session-already-open" | "session-busy"
                            ),
                            "round {round} ({scope:?}): unexpected error {:?}",
                            err.code
                        );
                        assert!(
                            !sessions_dir.join(&sid).exists(),
                            "round {round} ({scope:?}): rolled-back op {sid} must leave zero orphan dir"
                        );
                    }
                }
            }

            // ZERO post-close disk writes or newly appeared directories!
            let snap_after_join = list_entries(&sessions_dir);
            assert_eq!(
                snap_at_close, snap_after_join,
                "round {round} ({scope:?}): AgentServer::close() MUST wait for all active_ops before returning"
            );

            // A fresh server immediately acquires lock cleanly after close!
            let srv2 = create_agent_server(
                AgentServerOptions::new(
                    dir_cl.path(),
                    vec![profile.clone()],
                    vec![default_provider()],
                )
                .with_storage(storage),
            )
            .expect("fresh server must acquire lock immediately after close()");
            srv2.close().await;
        }
    }
}

#[tokio::test]
async fn v070_p1_1_volume_root_lock_file_matches_session_id_shape() {
    let dir = tempfile::tempdir().unwrap();
    let profile = make_profile_with_tools(vec![]);

    // `"app@host.lock"` contains `@` (NOT a valid session ID shape) -> MUST be accepted in Volume + sessions_dir("").
    let srv = create_agent_server(
        AgentServerOptions::new(dir.path(), vec![profile.clone()], vec![default_provider()])
            .with_storage(
                StorageOptions::new()
                    .with_lock_scope(StorageLockScope::Volume)
                    .with_sessions_dir("")
                    .with_lock_file("app@host.lock"),
            ),
    )
    .expect("non-session-ID-shaped lock_file 'app@host.lock' MUST be accepted");
    assert!(dir.path().join("app@host.lock").is_file());

    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("S_OK".into());
    let s = srv.create_session(cs).await.unwrap();
    assert_eq!(srv.list_sessions().unwrap(), vec!["S_OK".to_owned()]);
    s.close().await;
    srv.close().await;

    // `"app.lock"` IS a valid session ID shape -> MUST STILL be rejected before touching disk!
    let untouched = dir.path().join("must-not-create");
    let err = create_agent_server(
        AgentServerOptions::new(&untouched, vec![profile], vec![default_provider()]).with_storage(
            StorageOptions::new()
                .with_lock_scope(StorageLockScope::Volume)
                .with_sessions_dir("")
                .with_lock_file("app.lock"),
        ),
    )
    .err()
    .expect("session-ID-shaped lock_file 'app.lock' MUST be rejected in Volume + sessions_dir(\"\")");
    assert_eq!(err.code, "invalid-server-config");
    assert_eq!(err.status, 400);
    assert!(!untouched.exists());
}

#[tokio::test]
async fn v070_p1_2_unopened_crashed_active_session_rejects_delete_until_recovered() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path();

    let exe = std::env::current_exe().unwrap();
    let mut child = Command::new(&exe)
        .args(["--exact", "v070_multiproc_child_helper", "--nocapture"])
        .env("SOLARIS_V070_CHILD_MODE", "sigkill_active")
        .env("SOLARIS_V070_DATA_DIR", data_dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn sigkill_active child");

    let child_stdout = child.stdout.take().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    std::thread::spawn(move || {
        let reader = BufReader::new(child_stdout);
        for line in reader.lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });

    tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(line) = rx.recv().await {
            if line.trim().starts_with("TURN2_ACTIVE") {
                return;
            }
        }
        panic!("sigkill_active child exited before TURN2_ACTIVE");
    })
    .await
    .expect("timed out waiting for TURN2_ACTIVE");

    // SIGKILL child mid-turn -> S_CRASH is left unopened on disk with an active running turn/call.
    child.kill().unwrap();
    let _ = child.wait().unwrap();

    let hold_stub = define_tool(ToolOptions::new(
        "hold_turn",
        "Stub hold_turn for post-crash recovery",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"recovered": true})) })),
    ))
    .unwrap();
    let profile = make_profile_with_tools(vec!["emit_large", "hold_turn"]);
    let mut opts = AgentServerOptions::new(data_dir, vec![profile], vec![default_provider()]);
    opts.registered_tools = vec![make_large_tool(), hold_stub];
    opts.protocol = Some(MockProtocol::from_responses(vec![text_reply(
        "recovered-after-crash",
    )]));
    let srv = create_agent_server(opts).unwrap();

    let journal_path = data_dir.join("sessions").join("S_CRASH").join("journal.jsonl");
    assert!(journal_path.is_file());

    // Direct delete_session on unopened crashed/active session MUST fail with 409 session-busy!
    let busy_err = srv.delete_session("S_CRASH").await.unwrap_err();
    assert_eq!(busy_err.code, "session-busy");
    assert_eq!(busy_err.status, 409);
    assert_eq!(busy_err.details.unwrap()["sessionId"], json!("S_CRASH"));
    assert!(
        journal_path.is_file(),
        "rejected delete_session MUST leave crashed session journal intact on disk"
    );

    // Explicit open_session -> recover() -> when_idle() -> close() restores quiescence.
    let sess = srv.open_session("S_CRASH").await.unwrap();
    sess.recover().await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.close().await;

    // Now delete_session MUST succeed and completely remove S_CRASH.
    srv.delete_session("S_CRASH").await.unwrap();
    assert!(!data_dir.join("sessions").join("S_CRASH").exists());
    assert!(!srv.list_sessions().unwrap().contains(&"S_CRASH".to_owned()));
    srv.close().await;
}

#[tokio::test]
async fn v070_p1_3_case_insensitive_fs_alias_guard_open_delete_and_cold_meta() {
    let probe_dir = tempfile::tempdir().unwrap();
    fs::write(probe_dir.path().join("case_probe_abc"), b"1").unwrap();
    let case_insensitive = probe_dir.path().join("CASE_PROBE_ABC").exists();
    if !case_insensitive {
        // Only case-insensitive filesystems (macOS APFS / Windows NTFS) alias "abc" <-> "ABC".
        return;
    }

    let profile = make_profile_with_tools(vec![]);
    for layout in [StorageLayout::PerSessionDir, StorageLayout::Flat] {
        let dir = tempfile::tempdir().unwrap();
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![profile.clone()],
            vec![default_provider()],
        )
        .with_lock_scope(StorageLockScope::Volume)
        .with_layout(layout);
        opts.protocol = Some(MockProtocol::from_responses(vec![text_reply("reply-abc")]));
        let srv = create_agent_server(opts).unwrap();

        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("abc".into());
        let abc = srv.create_session(cs).await.unwrap();
        abc.submit("hello abc", None, None).await.unwrap();
        abc.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        // While "abc" is OPEN:
        // - open_session("ABC") MUST return 409 session-already-open.
        let open_alias_err = srv.open_session("ABC").await.unwrap_err();
        assert_eq!(open_alias_err.status, 409, "layout={layout:?}");
        assert_eq!(open_alias_err.code, "session-already-open");
        assert_eq!(
            open_alias_err.details.unwrap(),
            json!({"constraint": "storage-owner", "sessionId": "ABC"})
        );

        // - delete_session("ABC") MUST return 409 session-already-open and NEVER delete live "abc"!
        let del_alias_err = srv.delete_session("ABC").await.unwrap_err();
        assert_eq!(del_alias_err.status, 409, "layout={layout:?}");
        assert_eq!(del_alias_err.code, "session-already-open");
        assert_eq!(
            del_alias_err.details.unwrap(),
            json!({"constraint": "storage-owner", "sessionId": "ABC"})
        );

        // - fork_session("ABC") MUST return 404 session-not-found!
        let fork_live_alias_err = srv
            .fork_session(
                "ABC",
                ForkSessionOptions {
                    point_id: None,
                    new_session_id: Some("S_ALIAS_FORK".into()),
                    metadata: None,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(fork_live_alias_err.status, 404, "layout={layout:?}");
        assert_eq!(fork_live_alias_err.code, "session-not-found");

        // Verify live "abc" handle and on-disk journal remain completely intact.
        assert_eq!(
            abc.turns(Some("main")).unwrap()[0]["output"],
            json!("reply-abc")
        );
        let journal_path = match layout {
            StorageLayout::PerSessionDir => dir.path().join("sessions").join("abc").join("journal.jsonl"),
            StorageLayout::Flat => dir.path().join("sessions").join("abc.jsonl"),
        };
        assert!(journal_path.is_file());

        // Close "abc" -> now test cold alias guards!
        abc.close().await;

        let cold_open_err = srv.open_session("ABC").await.unwrap_err();
        assert_eq!(cold_open_err.status, 404, "layout={layout:?}");
        assert_eq!(cold_open_err.code, "session-not-found");

        let cold_del_err = srv.delete_session("ABC").await.unwrap_err();
        assert_eq!(cold_del_err.status, 404, "layout={layout:?}");
        assert_eq!(cold_del_err.code, "session-not-found");

        let cold_fork_err = srv
            .fork_session(
                "ABC",
                ForkSessionOptions {
                    point_id: None,
                    new_session_id: Some("S_COLD_ALIAS_FORK".into()),
                    metadata: None,
                },
            )
            .await
            .unwrap_err();
        assert_eq!(cold_fork_err.status, 404, "layout={layout:?}");
        assert_eq!(cold_fork_err.code, "session-not-found");

        // Verify canonical manifest was NOT overwritten with "ABC" and "abc" reopens intact!
        let manifest_path = match layout {
            StorageLayout::PerSessionDir => dir
                .path()
                .join("sessions")
                .join("abc")
                .join("index")
                .join("manifest.json"),
            StorageLayout::Flat => dir
                .path()
                .join("sessions")
                .join("abc.index")
                .join("manifest.json"),
        };
        if manifest_path.is_file() {
            let manifest: Value =
                serde_json::from_slice(&fs::read(&manifest_path).unwrap()).unwrap();
            assert_eq!(manifest["session"]["sessionId"], json!("abc"));
        }
        assert!(journal_path.is_file());
        let reopened = srv.open_session("abc").await.unwrap();
        assert_eq!(
            reopened.turns(Some("main")).unwrap()[0]["output"],
            json!("reply-abc")
        );
        reopened.close().await;
        srv.close().await;
    }
}

#[tokio::test]
async fn v070_p1_4_startup_storage_layout_mismatch_rejects_and_releases_lock() {
    let profile = make_profile_with_tools(vec![]);

    // 1) Flat on disk -> startup with default PerSessionDir MUST fail with 409 storage-layout-mismatch
    //    and release VolumeLock immediately so Flat can reopen!
    let flat_dir = tempfile::tempdir().unwrap();
    let srv_flat = create_agent_server(
        AgentServerOptions::new(
            flat_dir.path(),
            vec![profile.clone()],
            vec![default_provider()],
        )
        .with_layout(StorageLayout::Flat),
    )
    .unwrap();
    let mut cs1 = CreateSessionOptions::new("main");
    cs1.session_id = Some("S_LEGACY_FLAT".into());
    let s1 = srv_flat.create_session(cs1).await.unwrap();
    s1.close().await;
    srv_flat.close().await;

    let mismatch_to_dir = create_agent_server(AgentServerOptions::new(
        flat_dir.path(),
        vec![profile.clone()],
        vec![default_provider()],
    ))
    .err()
    .expect("PerSessionDir over Flat sessions MUST fail with 409 storage-layout-mismatch");
    assert_eq!(mismatch_to_dir.code, "storage-layout-mismatch");
    assert_eq!(mismatch_to_dir.status, 409);
    assert_eq!(
        mismatch_to_dir.details.unwrap(),
        json!({
            "constraint": "storage-layout",
            "expectedLayout": "per-session-dir",
            "detectedLayout": "flat",
        })
    );

    // VolumeLock MUST have been released cleanly -> reopening with Flat succeeds immediately!
    let srv_flat_re = create_agent_server(
        AgentServerOptions::new(
            flat_dir.path(),
            vec![profile.clone()],
            vec![default_provider()],
        )
        .with_layout(StorageLayout::Flat),
    )
    .expect("VolumeLock MUST be released after storage-layout-mismatch");
    let re1 = srv_flat_re.open_session("S_LEGACY_FLAT").await.unwrap();
    assert_eq!(re1.session_id(), "S_LEGACY_FLAT");
    re1.close().await;
    srv_flat_re.close().await;

    // 2) PerSessionDir on disk -> startup with Flat MUST fail with 409 storage-layout-mismatch
    //    and release VolumeLock immediately so PerSessionDir can reopen!
    let dir_dir = tempfile::tempdir().unwrap();
    let srv_dir = create_agent_server(AgentServerOptions::new(
        dir_dir.path(),
        vec![profile.clone()],
        vec![default_provider()],
    ))
    .unwrap();
    let mut cs2 = CreateSessionOptions::new("main");
    cs2.session_id = Some("S_NEW_DIR".into());
    let s2 = srv_dir.create_session(cs2).await.unwrap();
    s2.close().await;
    srv_dir.close().await;

    let mismatch_to_flat = create_agent_server(
        AgentServerOptions::new(
            dir_dir.path(),
            vec![profile.clone()],
            vec![default_provider()],
        )
        .with_layout(StorageLayout::Flat),
    )
    .err()
    .expect("Flat over PerSessionDir sessions MUST fail with 409 storage-layout-mismatch");
    assert_eq!(mismatch_to_flat.code, "storage-layout-mismatch");
    assert_eq!(mismatch_to_flat.status, 409);
    assert_eq!(
        mismatch_to_flat.details.unwrap(),
        json!({
            "constraint": "storage-layout",
            "expectedLayout": "flat",
            "detectedLayout": "per-session-dir",
        })
    );

    // VolumeLock MUST have been released cleanly -> reopening with PerSessionDir succeeds immediately!
    let srv_dir_re = create_agent_server(AgentServerOptions::new(
        dir_dir.path(),
        vec![profile],
        vec![default_provider()],
    ))
    .expect("VolumeLock MUST be released after storage-layout-mismatch");
    let re2 = srv_dir_re.open_session("S_NEW_DIR").await.unwrap();
    assert_eq!(re2.session_id(), "S_NEW_DIR");
    re2.close().await;
    srv_dir_re.close().await;
}

#[test]
fn v070_p2_3_utf8_byte_length_and_reserved_device_name_reason() {
    let dir = tempfile::tempdir().unwrap();
    let profile = make_profile_with_tools(vec![]);

    // 50 Chinese characters = 150 UTF-8 bytes (> 128 byte limit, even though 50 chars <= 128).
    let long_utf8_lock = "锁".repeat(50);
    assert_eq!(long_utf8_lock.chars().count(), 50);
    assert_eq!(long_utf8_lock.len(), 150);
    let untouched_utf8 = dir.path().join("untouched-utf8");
    let err_utf8 = create_agent_server(
        AgentServerOptions::new(
            &untouched_utf8,
            vec![profile.clone()],
            vec![default_provider()],
        )
        .with_lock_file(long_utf8_lock),
    )
    .err()
    .expect("150-byte UTF-8 lock_file MUST be rejected");
    assert_eq!(err_utf8.code, "invalid-server-config");
    assert_eq!(err_utf8.status, 400);
    assert_eq!(err_utf8.details.unwrap()["field"], json!("storage.lockFile"));
    assert!(!untouched_utf8.exists());

    // Windows reserved device names MUST consistently report `reason: "reserved-device-name"`.
    let device_cases = [
        (
            "storage.lockFile",
            StorageOptions::new().with_lock_file("CON .lock"),
        ),
        (
            "storage.lockFile",
            StorageOptions::new().with_lock_file("con.lock"),
        ),
        (
            "storage.lockFile",
            StorageOptions::new().with_lock_file("NUL"),
        ),
        (
            "storage.lockFile",
            StorageOptions::new().with_lock_file("COM1.lock"),
        ),
        (
            "storage.lockFile",
            StorageOptions::new().with_lock_file("LPT9"),
        ),
        (
            "storage.sessionsDir",
            StorageOptions::new().with_sessions_dir("a/CON/b"),
        ),
        (
            "storage.journalFile",
            StorageOptions::new().with_journal_file("CON.jsonl"),
        ),
    ];
    for (idx, (expected_field, storage)) in device_cases.into_iter().enumerate() {
        let untouched = dir.path().join(format!("untouched-dev-{idx}"));
        let err = create_agent_server(
            AgentServerOptions::new(&untouched, vec![profile.clone()], vec![default_provider()])
                .with_storage(storage),
        )
        .err()
        .unwrap_or_else(|| panic!("device case #{idx} MUST be rejected"));
        assert_eq!(err.code, "invalid-server-config");
        assert_eq!(err.status, 400);
        let details = err.details.unwrap();
        assert_eq!(details["field"], json!(expected_field));
        assert_eq!(details["reason"], json!("reserved-device-name"));
        assert!(!untouched.exists());
    }
}
