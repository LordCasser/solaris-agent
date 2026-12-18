//! v0.11.0 integration & adversarial verification suite:
//! 1. Standalone & server-bound `SkillLoader`: multi-root merge order, `transform`,
//!    `Lenient` vs `Strict`, outside-Tokio guard, zero-dep debounced `lstat` watcher
//!    (including bundled resource edits & broken-YAML resilience), coalescing single-flight
//!    `reload()`, reentrant `on_reload`, 1-to-1 binding, `409 skill-loader-managed`,
//!    `503 loader-closed`, `skills_changed` (15th WatchStream event), zero `.skill-blobs/`
//!    & zero `skills.json`, legacy `skills.json` ignore + unlink, explicit skill error codes,
//!    strict `load_skill` intersection, and queued directive drain after deletion.
//! 2. `Session::update_metadata`, `Session::view()` (`metadata` + `updatedAt`), standardized
//!    `rewind(point_id)` `forkNode` metadata/limitOverrides preservation, and `fork_session`
//!    metadata isolation (`session:meta.metadata` ONLY, never `conversation:main.metadata`).
//! 3. Complete read-only trajectory APIs (`branches()`, `turns_in_branch()` / `turns()`,
//!    `tool_facts_in_branch()`, `read_artifact()`) on BOTH `Session` & `SessionInspector`,
//!    `INDEX_VERSION = 7` (`journal-v7`) cold rebuild, all 6 artifact categories (incl.
//!    `prepared`, non-timeline accounting `request.resultBody` branch-interval isolation,
//!    `p1.`, `continuationDigest`, `> 8 KiB` `.bin` image), inline `<= 8 KiB` image `404`,
//!    queued `pending-directive` image `404`, cross-branch `404`, chunked paging, and
//!    symlink/tampered `503 artifact-unavailable` even when `offset >= total_bytes`.

mod common;

use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{MockProtocol, default_provider, text_reply, tool_reply};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use solaris_agent::{
    AgentServer, AgentServerOptions, ArtifactKind, BranchSummary, CreateConversationOptions,
    CreateSessionOptions, DelegationOptions, DirectiveOptions, ForkSessionOptions,
    InheritSkillsMode, KnowledgeOptions, ModelStream, ProfileOptions, Protocol,
    ReadArtifactOptions, RetentionPolicy, SESSION_SCHEMA_VERSION, SkillDefinition,
    SkillDiagnosticSeverity, SkillDuplicatePolicy, SkillLoader, SkillLoaderOptions,
    SkillReloadEvent, SkillValidationMode, SkillWatchOptions, SpawnResolution, StorageLayout,
    StorageOptions, ToolOptions, UpdateMetadataOptions, UpdateSurfacePatch, create_agent_server,
    define_profile, define_tool,
};
use tokio::sync::Notify;

fn write_skill_file(root: &Path, rel_dir: &str, name: &str, desc: &str, body: &str) {
    let dir = root.join(rel_dir);
    fs::create_dir_all(&dir).unwrap();
    let content = format!("---\nname: {name}\ndescription: {desc}\n---\n{body}\n");
    fs::write(dir.join("SKILL.md"), content).unwrap();
}

fn minimal_png_bytes(pad_len: usize) -> Vec<u8> {
    // Valid PNG magic header + IHDR chunk shape + deterministic trailing padding.
    let mut out = vec![
        0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, b'I', b'H', b'D',
        b'R', 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x02, 0x00, 0x00, 0x00, 0x90,
        0x77, 0x53, 0xDE,
    ];
    out.resize(out.len() + pad_len, 0x42);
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
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 63) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn vision_provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {
                "id": "fast",
                "contextTokens": 128000,
                "maxOutputTokens": 4096,
                "inputModalities": ["text", "image"],
            }
        ],
    })
}

async fn wait_until<F: Fn() -> bool>(timeout: Duration, pred: F) {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if pred() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(pred(), "condition not satisfied within {timeout:?}");
}

// ============================================================================
// 1. Standalone SkillLoader: validation, merge, watch, debounce, resilience, close
// ============================================================================

#[tokio::test]
async fn v0110_skill_loader_standalone_merge_validation_watch_debounce_and_close() {
    let dir = tempfile::tempdir().unwrap();
    let root_a = dir.path().join("root_a");
    let root_b = dir.path().join("root_b");
    let missing_root = dir.path().join("does_not_exist");
    fs::create_dir_all(&root_a).unwrap();
    fs::create_dir_all(&root_b).unwrap();

    // 1a. `watch.enabled = true` outside Tokio runtime -> `400 invalid-server-config { reason: "tokio-runtime-required" }` (NO panic!)
    {
        let r = root_a.clone();
        let res = std::thread::spawn(move || {
            let mut opts = SkillLoaderOptions::new([r]);
            opts.watch = SkillWatchOptions::enabled();
            SkillLoader::new(opts)
        })
        .join()
        .expect("SkillLoader::new outside Tokio runtime MUST NOT panic");
        let err = res.err().unwrap();
        assert_eq!(err.code, "invalid-server-config");
        assert_eq!(err.status, 400);
        assert_eq!(
            err.details.as_ref().unwrap()["reason"],
            json!("tokio-runtime-required")
        );
    }

    // 1b. Invalid watch poll interval `< 50` -> `400 invalid-server-config`
    {
        let mut opts = SkillLoaderOptions::default();
        opts.watch = SkillWatchOptions::enabled().with_poll_interval_ms(49);
        let err = SkillLoader::new(opts).err().unwrap();
        assert_eq!(err.code, "invalid-server-config");
        assert_eq!(err.status, 400);
    }

    // 1c. Merge order `[...transformed_discovered, ...static_skills]` + `FirstWins` / `LastWins` / `Error`
    write_skill_file(&root_a, "ops/deploy", "deploy", "Discovered deploy", "DISK_BODY");
    write_skill_file(&root_b, "ops/extra", "extra", "Extra skill", "EXTRA_BODY");
    // Missing root produces non-fatal `root-not-found` warning.
    {
        let mut opts = SkillLoaderOptions::new([
            root_a.clone(),
            missing_root.clone(),
            root_b.clone(),
        ]);
        opts.static_skills = vec![
            SkillDefinition::new("ops/deploy", "Static deploy", "STATIC_BODY"),
            SkillDefinition::new("ops/static-only", "Static only", "STATIC_ONLY"),
        ];
        opts.transform = Some(Arc::new(|skills, _diags| {
            Ok(skills
                .into_iter()
                .map(|s| {
                    let mut def: SkillDefinition = s.into();
                    if def.id == "ops/deploy" {
                        def.description = format!("{} [xform]", def.description);
                    }
                    def
                })
                .collect())
        }));
        let loader = SkillLoader::new(opts).unwrap();
        assert!(
            loader
                .diagnostics()
                .iter()
                .any(|d| d.code == "root-not-found" && d.severity == SkillDiagnosticSeverity::Warning)
        );
        // Default `FirstWins`: transformed discovered `ops/deploy` wins over static `ops/deploy`
        let dep = loader.get("ops/deploy").unwrap();
        assert_eq!(dep.description, "Discovered deploy [xform]");
        assert_eq!(dep.body, "DISK_BODY");
        assert!(loader.get("ops/static-only").is_some());
        assert!(loader.get("ops/extra").is_some());
        assert!(loader.get("../bad").is_none());

        // `skills(prefix)` validation + ASCII sorting
        let ops_list = loader.skills(Some("ops/")).unwrap();
        let ops_ids: Vec<&str> = ops_list.iter().map(|s| s.id.as_str()).collect();
        assert_eq!(ops_ids, vec!["ops/deploy", "ops/extra", "ops/static-only"]);
        for bad in ["../x", "ops/*", "/ops", "ops\\a", "bad id"] {
            let err = loader.skills(Some(bad)).unwrap_err();
            assert_eq!(err.code, "invalid-skill-id", "prefix={bad}");
            assert_eq!(err.status, 400);
        }
        loader.close().await;
    }

    // `LastWins`: static skill overrides discovered skill
    {
        let mut opts = SkillLoaderOptions::new([root_a.clone()]);
        opts.static_skills = vec![SkillDefinition::new("ops/deploy", "Static wins", "STATIC_WIN")];
        opts.discover_options.on_duplicate = SkillDuplicatePolicy::LastWins;
        let loader = SkillLoader::new(opts).unwrap();
        assert_eq!(loader.get("ops/deploy").unwrap().body, "STATIC_WIN");
        loader.close().await;
    }

    // `Error` duplicate policy -> `400 invalid-skill`
    {
        let mut opts = SkillLoaderOptions::new([root_a.clone()]);
        opts.static_skills = vec![SkillDefinition::new("ops/deploy", "Dup", "DUP")];
        opts.discover_options.on_duplicate = SkillDuplicatePolicy::Error;
        let err = SkillLoader::new(opts).err().unwrap();
        assert_eq!(err.code, "invalid-skill");
        assert_eq!(err.status, 400);
    }

    // 1d. `Lenient` vs `Strict` error semantics + snapshot preservation on failed `reload()`
    let strict_root = dir.path().join("strict_root");
    write_skill_file(&strict_root, "good/a", "a", "Good skill", "GOOD_V1");
    {
        let mut opts = SkillLoaderOptions::new([strict_root.clone()]);
        opts.discover_options.validation = SkillValidationMode::Strict;
        let loader = SkillLoader::new(opts).unwrap();
        assert_eq!(loader.snapshot().len(), 1);

        // Introduce invalid SKILL.md (missing required description)
        let bad_dir = strict_root.join("bad/broken");
        fs::create_dir_all(&bad_dir).unwrap();
        fs::write(bad_dir.join("SKILL.md"), "---\nname: broken\n---\nNo description!\n").unwrap();

        // Strict reload MUST fail AND preserve previous valid snapshot!
        let err = loader.reload().await.unwrap_err();
        assert_eq!(err.code, "invalid-skill");
        assert_eq!(loader.snapshot().len(), 1);
        assert_eq!(loader.get("good/a").unwrap().body, "GOOD_V1");

        // Lenient loader skips broken SKILL.md with diagnostic and keeps valid skill
        let lenient_opts = SkillLoaderOptions::new([strict_root.clone()]);
        let lenient_loader = SkillLoader::new(lenient_opts).unwrap();
        assert_eq!(lenient_loader.snapshot().len(), 1);
        assert!(
            lenient_loader
                .diagnostics()
                .iter()
                .any(|d| d.severity == SkillDiagnosticSeverity::Error)
        );
        lenient_loader.close().await;
        loader.close().await;
    }

    // 1e. Standalone debounced `lstat` watcher: create, edit SKILL.md, edit bundled resource,
    //     broken YAML resilience (preserves snapshot + error callback + recovers), delete,
    //     reentrant `on_reload`, coalescing `reload()`, and `close()` -> `503 loader-closed`!
    let watch_root = dir.path().join("watch_root");
    write_skill_file(&watch_root, "team/alpha", "alpha", "Alpha V1", "ALPHA_BODY_V1");

    let events: Arc<Mutex<Vec<SkillReloadEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let events_cb = Arc::clone(&events);
    let loader_slot: Arc<Mutex<Option<Arc<SkillLoader>>>> = Arc::new(Mutex::new(None));
    let slot_cb = Arc::clone(&loader_slot);

    let mut w_opts = SkillLoaderOptions::new([watch_root.clone()]);
    w_opts.discover_options.validation = SkillValidationMode::Strict;
    w_opts.watch = SkillWatchOptions::enabled()
        .with_poll_interval_ms(60)
        .with_debounce_ms(40);
    w_opts.on_reload = Some(Arc::new(move |ev: SkillReloadEvent| {
        // Reentrant read inside `on_reload` MUST NEVER deadlock!
        if let Some(ref l) = *slot_cb.lock().unwrap() {
            let _ = l.skills(None).unwrap();
        }
        events_cb.lock().unwrap().push(ev);
    }));

    let w_loader = SkillLoader::new(w_opts).unwrap();
    *loader_slot.lock().unwrap() = Some(Arc::clone(&w_loader));

    // Add bundled resource file `references/guide.md` -> watcher detects resource addition!
    let refs_dir = watch_root.join("team/alpha/references");
    fs::create_dir_all(&refs_dir).unwrap();
    fs::write(refs_dir.join("guide.md"), "Guide v1").unwrap();
    wait_until(Duration::from_secs(4), || {
        w_loader
            .get("team/alpha")
            .is_some_and(|s| s.resources.iter().any(|r| r.path == "references/guide.md" && r.bytes == 8))
    })
    .await;
    {
        let evs = events.lock().unwrap();
        let last = evs.last().unwrap();
        assert!(last.changed);
        assert_eq!(last.updated, vec!["team/alpha"]);
        assert_eq!(last.generation, None, "standalone loader MUST have generation = None");
        assert!(last.error.is_none());
    }

    // Modify ONLY the bundled resource file (NOT SKILL.md!) -> watcher MUST detect byte-size/mtime change!
    fs::write(refs_dir.join("guide.md"), "Guide v2 with much longer content!").unwrap();
    wait_until(Duration::from_secs(4), || {
        w_loader
            .get("team/alpha")
            .is_some_and(|s| s.resources.iter().any(|r| r.path == "references/guide.md" && r.bytes == 34))
    })
    .await;

    // Write broken YAML under Strict mode -> watcher catches error, preserves snapshot, fires error callback & stays alive!
    let err_count_before = events.lock().unwrap().iter().filter(|e| e.error.is_some()).count();
    let broken_dir = watch_root.join("team/broken");
    fs::create_dir_all(&broken_dir).unwrap();
    fs::write(broken_dir.join("SKILL.md"), "---\nname: broken\n---\nmissing desc\n").unwrap();
    wait_until(Duration::from_secs(4), || {
        events.lock().unwrap().iter().filter(|e| e.error.is_some()).count() > err_count_before
    })
    .await;
    assert_eq!(
        w_loader.get("team/alpha").unwrap().body,
        "ALPHA_BODY_V1",
        "failed watcher reload MUST preserve previous valid snapshot"
    );

    // Fix broken YAML -> watcher recovers and adds `team/broken`!
    write_skill_file(&watch_root, "team/broken", "broken", "Fixed!", "FIXED_BODY");
    wait_until(Duration::from_secs(4), || w_loader.get("team/broken").is_some()).await;

    // Delete `team/broken` -> watcher removes it cleanly!
    fs::remove_dir_all(&broken_dir).unwrap();
    wait_until(Duration::from_secs(4), || w_loader.get("team/broken").is_none()).await;

    // Concurrent coalescing `reload()` calls all resolve cleanly
    let (r1, r2, r3) = tokio::join!(w_loader.reload(), w_loader.reload(), w_loader.reload());
    assert!(r1.is_ok() && r2.is_ok() && r3.is_ok());

    // `close()` stops watcher, subsequent `reload()` -> `503 loader-closed`, read APIs return frozen snapshot!
    w_loader.close().await;
    let err_closed = w_loader.reload().await.unwrap_err();
    assert_eq!(err_closed.code, "loader-closed");
    assert_eq!(err_closed.status, 503);
    assert_eq!(w_loader.get("team/alpha").unwrap().body, "ALPHA_BODY_V1");
    assert_eq!(w_loader.skills(None).unwrap().len(), 1);
}

// ============================================================================
// 2. Server-bound SkillLoader: 1-to-1 binding, 409 skill-loader-managed,
//    skills_changed (15th WatchStream event), strict error codes, load_skill
//    intersection, queued directive drain, legacy cleanup & server.close()
// ============================================================================

#[tokio::test]
async fn v0110_skill_loader_server_binding_skills_changed_live_lifecycle_and_legacy_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let skills_root = dir.path().join("skills_root");
    write_skill_file(&skills_root, "core/a", "a", "Core A v1", "CORE_A_V1");
    write_skill_file(&skills_root, "core/b", "b", "Core B v1", "CORE_B_V1");
    write_skill_file(&skills_root, "secret/z", "z", "Secret Z", "SECRET_Z");

    let make_prof = |id: &str, defaults: Vec<&str>, allowed: Vec<&str>| {
        let mut p = ProfileOptions::new(id, "System prompt", "prov/fast");
        let mut kn = KnowledgeOptions::new();
        kn.default_skills = defaults.into_iter().map(str::to_owned).collect();
        kn.allowed_skills = allowed.into_iter().map(str::to_owned).collect();
        p.knowledge = Some(kn);
        define_profile(p).unwrap()
    };

    let events: Arc<Mutex<Vec<SkillReloadEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let events_cb = Arc::clone(&events);
    let srv_slot: Arc<Mutex<Option<Arc<AgentServer>>>> = Arc::new(Mutex::new(None));
    let srv_cb = Arc::clone(&srv_slot);
    let reentrant_done = Arc::new(AtomicUsize::new(0));
    let reentrant_cb = Arc::clone(&reentrant_done);

    let mut l_opts = SkillLoaderOptions::new([skills_root.clone()]);
    l_opts.watch = SkillWatchOptions::enabled()
        .with_poll_interval_ms(60)
        .with_debounce_ms(30);
    l_opts.on_reload = Some(Arc::new(move |ev: SkillReloadEvent| {
        events_cb.lock().unwrap().push(ev);
        // Verify non-blocking/reentrant server access from `on_reload` callback (lock-free dispatch!)
        if let Some(srv) = srv_cb.lock().unwrap().clone() {
            let cnt = Arc::clone(&reentrant_cb);
            tokio::spawn(async move {
                let _ = srv.list_skills(None);
                cnt.fetch_add(1, Ordering::SeqCst);
            });
        }
    }));
    let loader = SkillLoader::new(l_opts).unwrap();

    // 2a. Mutual exclusion: `skills` AND `skill_loader` together -> `400 invalid-server-config`, loader stays unbound!
    {
        let mut bad_opts = AgentServerOptions::new(
            dir.path().join("vol_bad1"),
            vec![make_prof("main", vec!["core/a"], vec!["core/*"])],
            vec![default_provider()],
        )
        .with_skill_loader(Arc::clone(&loader));
        bad_opts.skills = vec![SkillDefinition::new("x", "x", "x")];
        let err = create_agent_server(bad_opts).err().unwrap();
        assert_eq!(err.code, "invalid-server-config");
        assert_eq!(err.status, 400);
    }

    // 2b. Failed startup (bad storage config) leaves loader unbound!
    {
        let bad_opts = AgentServerOptions::new(
            dir.path().join("vol_bad2"),
            vec![make_prof("main", vec!["core/a"], vec!["core/*"])],
            vec![default_provider()],
        )
        .with_skill_loader(Arc::clone(&loader))
        .with_storage(StorageOptions::new().with_lock_file("sessions"));
        let err = create_agent_server(bad_opts).err().unwrap();
        assert_eq!(err.code, "invalid-server-config");
    }

    // 2c. Closed loader cannot bind to a new server -> `400 invalid-server-config`
    {
        let dead_loader = SkillLoader::new(SkillLoaderOptions::default()).unwrap();
        dead_loader.close().await;
        let bad_opts = AgentServerOptions::new(
            dir.path().join("vol_bad3"),
            vec![make_prof("main", vec![], vec![])],
            vec![default_provider()],
        )
        .with_skill_loader(dead_loader);
        let err = create_agent_server(bad_opts).err().unwrap();
        assert_eq!(err.code, "invalid-server-config");
        assert_eq!(err.status, 400);
    }

    // 2d. Valid server binds `loader` (1-to-1); second server attempting to bind SAME loader -> `400 invalid-server-config`
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let captured_sys = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured_tool_results = Arc::new(Mutex::new(Vec::<Value>::new()));

    struct CustomProto {
        entered: Arc<Notify>,
        release: Arc<Notify>,
        captured_sys: Arc<Mutex<Vec<String>>>,
        captured_tool_results: Arc<Mutex<Vec<Value>>>,
    }

    #[async_trait]
    impl Protocol for CustomProto {
        async fn stream(&self, request: Value) -> solaris_agent::Result<ModelStream> {
            let msgs = request["payload"]["messages"].as_array().unwrap();
            let sys = msgs[0]["content"].as_str().unwrap_or("").to_owned();
            self.captured_sys.lock().unwrap().push(sys);
            for m in msgs {
                if m["role"].as_str() == Some("tool") {
                    self.captured_tool_results.lock().unwrap().push(m.clone());
                }
            }
            let last_user = msgs
                .iter()
                .rev()
                .find(|m| m["role"].as_str() == Some("user"))
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            let has_tool_result = msgs.iter().any(|m| m["role"].as_str() == Some("tool"));
            let ev = if last_user.contains("HOLD_MID_TURN") {
                self.entered.notify_one();
                self.release.notified().await;
                text_reply("mid-turn-done")
            } else if last_user.contains("LOAD_REVOKED") && !has_tool_result {
                tool_reply(vec![json!({
                    "id": "call_ls_1",
                    "name": "load_skill",
                    "arguments": r#"{"id":"core/a"}"#
                })])
            } else {
                text_reply("ok")
            };
            let mut full = ev;
            full["type"] = json!("result");
            Ok(Box::pin(futures_util::stream::once(async move { Ok(full) })))
        }
    }

    let proto: Arc<dyn Protocol> = Arc::new(CustomProto {
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
        captured_sys: Arc::clone(&captured_sys),
        captured_tool_results: Arc::clone(&captured_tool_results),
    });

    let vol_main = dir.path().join("vol_main");
    let mut s_opts = AgentServerOptions::new(
        &vol_main,
        vec![
            make_prof("main", vec!["core/a"], vec!["core/*"]),
            make_prof("other", vec![], vec!["secret/*"]),
        ],
        vec![default_provider()],
    )
    .with_skill_loader(Arc::clone(&loader));
    s_opts.protocol = Some(Arc::clone(&proto));
    let srv = Arc::new(create_agent_server(s_opts).unwrap());
    *srv_slot.lock().unwrap() = Some(Arc::clone(&srv));

    // Reusing already-bound loader -> `400 invalid-server-config`
    {
        let dup_opts = AgentServerOptions::new(
            dir.path().join("vol_dup"),
            vec![make_prof("main", vec![], vec![])],
            vec![default_provider()],
        )
        .with_skill_loader(Arc::clone(&loader));
        let err = create_agent_server(dup_opts).err().unwrap();
        assert_eq!(err.code, "invalid-server-config");
        assert_eq!(err.status, 400);
    }

    // 2e. Single-writer ownership: direct `update_surface({ skills: Some(...) })` -> `409 skill-loader-managed`,
    //     while non-skill `update_surface({ workspace_instructions })` succeeds!
    {
        let err = srv
            .update_surface(UpdateSurfacePatch::new().with_skills(vec![]))
            .await
            .err()
            .unwrap();
        assert_eq!(err.code, "skill-loader-managed");
        assert_eq!(err.status, 409);

        let ok_non_skill = srv
            .update_surface(UpdateSurfacePatch::new().with_workspace_instructions(Some("WS1".into())))
            .await
            .unwrap();
        assert!(ok_non_skill.changed);
    }

    // 2f. Explicit skill error discrimination across `create_session`, `conversations.create`, `Directive`
    {
        let mut cs_bad_id = CreateSessionOptions::new("main");
        cs_bad_id.skills = Some(vec!["../evil".into()]);
        assert_eq!(
            srv.create_session(cs_bad_id).await.err().unwrap().code,
            "invalid-skill-id"
        );

        let mut cs_unreg = CreateSessionOptions::new("main");
        cs_unreg.skills = Some(vec!["core/missing".into()]);
        assert_eq!(
            srv.create_session(cs_unreg).await.err().unwrap().code,
            "skill-not-registered"
        );

        let mut cs_disallowed = CreateSessionOptions::new("main");
        cs_disallowed.skills = Some(vec!["secret/z".into()]);
        assert_eq!(
            srv.create_session(cs_disallowed).await.err().unwrap().code,
            "skill-not-allowed"
        );
    }

    // Create session S1 with `main` (core/*), child `ephem` (ephemeral, core/*), child `other_c` (secret/*),
    // and closed child `closed_c` (core/*) to test `skills_changed` fan-out!
    let mut cs1 = CreateSessionOptions::new("main");
    cs1.session_id = Some("s1".into());
    let sess = srv.create_session(cs1).await.unwrap();

    // Zero `.skill-blobs/` and zero `skills.json`!
    assert!(!vol_main.join(".skill-blobs").exists());
    assert!(!vol_main.join("sessions/s1/skills.json").exists());

    // `conversations.create` explicit skill error codes
    {
        let mut c_bad = CreateConversationOptions::new("main");
        c_bad.parent_id = Some("main".into());
        c_bad.skills = Some(vec!["../bad".into()]);
        assert_eq!(
            sess.conversations().create(c_bad).await.err().unwrap().code,
            "invalid-skill-id"
        );
        let mut c_unreg = CreateConversationOptions::new("main");
        c_unreg.parent_id = Some("main".into());
        c_unreg.skills = Some(vec!["core/none".into()]);
        assert_eq!(
            sess.conversations().create(c_unreg).await.err().unwrap().code,
            "skill-not-registered"
        );
        let mut c_dis = CreateConversationOptions::new("main");
        c_dis.parent_id = Some("main".into());
        c_dis.skills = Some(vec!["secret/z".into()]);
        assert_eq!(
            sess.conversations().create(c_dis).await.err().unwrap().code,
            "skill-not-allowed"
        );
    }

    // `Directive({ type: 'skills' })` error codes
    {
        let mut d_opt = DirectiveOptions::new();
        d_opt.conversation_id = Some("main".into());
        assert_eq!(
            sess.directive("followUp", vec![json!({"type": "skills", "skills": "not-arr"})], d_opt.clone())
                .await
                .unwrap_err()
                .code,
            "invalid-input"
        );
        assert_eq!(
            sess.directive("followUp", vec![json!({"type": "skills", "skills": [123]})], d_opt.clone())
                .await
                .unwrap_err()
                .code,
            "invalid-skill-id"
        );
        assert_eq!(
            sess.directive("followUp", vec![json!({"type": "skills", "skills": ["../bad"]})], d_opt.clone())
                .await
                .unwrap_err()
                .code,
            "invalid-skill-id"
        );
        assert_eq!(
            sess.directive("followUp", vec![json!({"type": "skills", "skills": ["core/nope"]})], d_opt.clone())
                .await
                .unwrap_err()
                .code,
            "skill-not-registered"
        );
        assert_eq!(
            sess.directive("followUp", vec![json!({"type": "skills", "skills": ["secret/z"]})], d_opt)
                .await
                .unwrap_err()
                .code,
            "skill-not-allowed"
        );
    }

    // Spawn child conversations for `skills_changed` fan-out verification
    let mut co_eph = CreateConversationOptions::new("main");
    co_eph.parent_id = Some("main".into());
    co_eph.conversation_id = Some("ephem".into());
    co_eph.retention = Some("ephemeral".into());
    sess.conversations().create(co_eph).await.unwrap();

    let mut co_other = CreateConversationOptions::new("other");
    co_other.parent_id = Some("main".into());
    co_other.conversation_id = Some("other_c".into());
    sess.conversations().create(co_other).await.unwrap();

    let mut co_closed = CreateConversationOptions::new("main");
    co_closed.parent_id = Some("main".into());
    co_closed.conversation_id = Some("closed_c".into());
    sess.conversations().create(co_closed).await.unwrap();
    sess.conversations().terminate("closed_c").await.unwrap();

    // Subscribe to WatchStream
    let mut watch = sess.watch(None).unwrap();
    let snap_ev = watch.next().await.unwrap().unwrap();
    assert_eq!(snap_ev["type"], json!("snapshot"));

    // 2g. `skills_changed` on metadata-only skill update (description change!) + new skill addition
    write_skill_file(&skills_root, "core/a", "a", "Core A v2 DESC ONLY", "CORE_A_V1");
    write_skill_file(&skills_root, "core/c", "c", "Core C new", "CORE_C_V1");
    let rel1 = loader.reload().await.unwrap();
    assert!(rel1.changed);
    assert!(rel1.generation.is_some());
    assert_eq!(rel1.added, vec!["core/c"]);
    assert_eq!(rel1.updated, vec!["core/a"]);
    let expected_gen = rel1.generation.unwrap();

    // Collect `skills_changed` events: MUST fire for `main` and `ephem`, NOT for `other_c` or `closed_c`!
    let mut got_cids = Vec::new();
    for _ in 0..2 {
        let ev = tokio::time::timeout(Duration::from_secs(2), watch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(ev["type"], json!("skills_changed"));
        assert_eq!(ev["generation"], json!(expected_gen));
        assert_eq!(ev["addedSkills"], json!(["core/c"]));
        assert_eq!(ev["updatedSkills"], json!(["core/a"]));
        assert_eq!(ev["removedSkills"], json!([]));
        got_cids.push(ev["conversationId"].as_str().unwrap().to_owned());
    }
    got_cids.sort();
    assert_eq!(got_cids, vec!["ephem", "main"]);
    // Zero spurious event for `other_c` or `closed_c`!
    assert!(
        tokio::time::timeout(Duration::from_millis(120), watch.next())
            .await
            .is_err()
    );

    // 2h. `skills_changed` ALSO fires on `update_surface({ profiles })` changing `allowed_skills`!
    // Revoke `core/a` from `main`'s `allowed_skills` (leaving only `core/b` & `core/c`)!
    let upd_prof = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![
            make_prof("main", vec![], vec!["core/b", "core/c"]),
            make_prof("other", vec![], vec!["secret/*"]),
        ]))
        .await
        .unwrap();
    assert!(upd_prof.changed);
    let mut prof_ev_cids = Vec::new();
    for _ in 0..2 {
        let ev = tokio::time::timeout(Duration::from_secs(2), watch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(ev["type"], json!("skills_changed"));
        assert_eq!(ev["generation"], json!(upd_prof.generation));
        assert_eq!(ev["removedSkills"], json!(["core/a"]));
        assert_eq!(ev["addedSkills"], json!([]));
        assert_eq!(ev["updatedSkills"], json!([]));
        prof_ev_cids.push(ev["conversationId"].as_str().unwrap().to_owned());
    }
    prof_ev_cids.sort();
    assert_eq!(prof_ev_cids, vec!["ephem", "main"]);

    // 2i. Strict Layer 3 + `load_skill` intersection (`pinnedSurface.skills ∩ effectiveAllowed`):
    //     `main` STILL has `"core/a"` persisted in `activeBinding.loadedSkills`, yet `main`'s profile
    //     revoked `core/a` -> Layer 3 MUST smoothly omit `CORE_A_V1` AND `load_skill("core/a")` MUST
    //     return `404 skill-not-found` (NEVER union with `loadedSkills`!), without rewriting `journal.jsonl`!
    captured_sys.lock().unwrap().clear();
    captured_tool_results.lock().unwrap().clear();
    sess.submit("LOAD_REVOKED", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(!captured_sys.lock().unwrap()[0].contains("CORE_A_V1"));
    let tr_str = captured_tool_results.lock().unwrap()[0]["content"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        tr_str.contains("skill-not-found"),
        "load_skill MUST reject revoked skill even when still in loadedSkills; got: {tr_str}"
    );
    // `activeBinding.loadedSkills` was NOT mutated/rewritten!
    assert_eq!(
        sess.conversations()
            .get("main")
            .unwrap()
            .unwrap()
            .record()
            .unwrap()["activeBinding"]["loadedSkills"],
        json!(["core/a"])
    );

    // Restore `core/*` to `main` -> `core/a` automatically reappears in Layer 3!
    srv.update_surface(UpdateSurfacePatch::new().with_profiles(vec![
        make_prof("main", vec!["core/a"], vec!["core/*"]),
        make_prof("other", vec![], vec!["secret/*"]),
    ]))
    .await
    .unwrap();
    captured_sys.lock().unwrap().clear();
    sess.submit("after-restore", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(captured_sys.lock().unwrap()[0].contains("CORE_A_V1"));

    // 2j. Deleting `core/a` on disk while session is active + queued `followUp` referencing `core/b`
    //     deleted before drain: reload succeeds, queued directive drains without error, and Layer 3 omits deleted ID!
    sess.submit("HOLD_MID_TURN", None, None).await.unwrap();
    entered.notified().await;

    // Queue a `followUp` setting `skills: ["core/b"]` + message while `core/b` still exists
    let mut d_fu = DirectiveOptions::new();
    d_fu.conversation_id = Some("main".into());
    sess.directive(
        "followUp",
        vec![
            json!({"type": "skills", "skills": ["core/b"]}),
            json!({"type": "message", "content": "after-delete-drain"}),
        ],
        d_fu,
    )
    .await
    .unwrap();

    // Delete `core/b` from disk and reload WHILE `HOLD_MID_TURN` is still running!
    fs::remove_dir_all(skills_root.join("core/b")).unwrap();
    let rel_del = loader.reload().await.unwrap();
    assert_eq!(rel_del.removed, vec!["core/b"]);

    // Release active turn -> queued `followUp` drains cleanly (persisting `["core/b"]`) and runs turn omitting missing `CORE_B_V1`!
    captured_sys.lock().unwrap().clear();
    release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(!captured_sys.lock().unwrap().last().unwrap().contains("CORE_B_V1"));
    assert_eq!(
        sess.conversations()
            .get("main")
            .unwrap()
            .unwrap()
            .record()
            .unwrap()["activeBinding"]["loadedSkills"],
        json!(["core/b"])
    );

    // 2k. Legacy `skills.json` cleanup on `delete_session` for BOTH `PerSessionDir` & `Flat`
    sess.close().await;
    fs::write(vol_main.join("sessions/s1/skills.json"), b"legacy-junk").unwrap();
    srv.delete_session("s1").await.unwrap();
    assert!(!vol_main.join("sessions/s1").exists());

    // Test Flat layout legacy `<sid>.skills.json` best-effort unlink too!
    {
        let flat_dir = dir.path().join("flat_vol");
        let flat_opts = AgentServerOptions::new(
            &flat_dir,
            vec![make_prof("main", vec![], vec![])],
            vec![default_provider()],
        )
        .with_storage(StorageOptions::new().with_layout(StorageLayout::Flat));
        let flat_srv = create_agent_server(flat_opts).unwrap();
        let mut fcs = CreateSessionOptions::new("main");
        fcs.session_id = Some("fs1".into());
        let fsess = flat_srv.create_session(fcs).await.unwrap();
        fsess.close().await;
        let legacy_flat = flat_dir.join("sessions/fs1.skills.json");
        fs::write(&legacy_flat, b"legacy-flat-junk").unwrap();
        assert!(legacy_flat.is_file());
        flat_srv.delete_session("fs1").await.unwrap();
        assert!(!legacy_flat.exists(), "Flat delete_session MUST unlink legacy <sid>.skills.json");
        flat_srv.close().await;
    }

    // 2l. `server.close().await` unbinds loader, stops watcher, drains in-flight reloads,
    //     and leaves `loader` usable standalone (`generation: None`)!
    srv.close().await;
    write_skill_file(&skills_root, "core/post", "post", "Post close", "POST_BODY");
    let post_rel = loader.reload().await.unwrap();
    assert!(post_rel.changed);
    assert_eq!(post_rel.added, vec!["core/post"]);
    assert_eq!(
        post_rel.generation, None,
        "after server.close() unbinds loader, standalone reload MUST report generation = None"
    );
    assert!(reentrant_done.load(Ordering::SeqCst) >= 1);
    loader.close().await;
}

// ============================================================================
// 3. `Session::update_metadata`, `Session::view()`, standardized `rewind`
//    `forkNode` preservation, and `fork_session` metadata isolation
// ============================================================================

#[tokio::test]
async fn v0110_session_update_metadata_view_rewind_fork_node_and_fork_isolation() {
    let dir = tempfile::tempdir().unwrap();

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());

    struct HoldProto {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }
    #[async_trait]
    impl Protocol for HoldProto {
        async fn stream(&self, request: Value) -> solaris_agent::Result<ModelStream> {
            let last = request["payload"]["messages"]
                .as_array()
                .unwrap()
                .last()
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            if last.contains("HOLD_META") {
                self.entered.notify_one();
                self.release.notified().await;
            }
            let mut ev = text_reply(&format!("reply:{last}"));
            ev["type"] = json!("result");
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let p_main = define_profile(ProfileOptions::new("main", "sys", "prov/fast")).unwrap();
    let p_worker = define_profile(ProfileOptions::new("worker", "worker sys", "prov/fast")).unwrap();

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![p_main.clone(), p_worker.clone()],
        vec![default_provider()],
    );
    opts.protocol = Some(Arc::new(HoldProto {
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    }));
    let srv = create_agent_server(opts).unwrap();

    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s-meta".into());
    cs.metadata = Some(json!({"env": "prod", "owner": "alice"}));
    let sess = srv.create_session(cs).await.unwrap();

    // `Session::view()` includes `metadata` and `updatedAt` matching `SessionInspector::view()` & `list_session_summaries()`!
    let v0 = sess.view().unwrap();
    assert_eq!(v0["metadata"], json!({"env": "prod", "owner": "alice"}));
    assert!(v0["updatedAt"].as_str().is_some());
    assert_eq!(
        v0["conversations"][0]["metadata"],
        json!({"env": "prod", "owner": "alice"})
    );

    // Reject non-object patches -> `400 invalid-input`
    for bad in [json!(null), json!([]), json!("str"), json!(42), json!(true)] {
        let err = sess
            .update_metadata(bad, UpdateMetadataOptions::default())
            .await
            .unwrap_err();
        assert_eq!(err.code, "invalid-input");
        assert_eq!(err.status, 400);
    }

    // Reject > 16_384 UTF-8 bytes -> `400 invalid-input { field: "metadata", maxBytes: 16384 }`
    {
        let huge = "x".repeat(16_400);
        let err = sess
            .update_metadata(json!({"huge": huge}), UpdateMetadataOptions::default())
            .await
            .unwrap_err();
        assert_eq!(err.code, "invalid-input");
        assert_eq!(err.status, 400);
        assert_eq!(err.details.as_ref().unwrap()["field"], json!("metadata"));
        assert_eq!(err.details.as_ref().unwrap()["maxBytes"], json!(16_384));
    }

    // Subscribe to WatchStream to prove `update_metadata` emits ZERO WatchStream events & ZERO safe points!
    let mut watch = sess.watch(None).unwrap();
    let _ = watch.next().await.unwrap().unwrap(); // snapshot
    let sp_before = sess.safe_points(None).unwrap().len();

    // Top-level merge-patch: delete `owner` with top-level `null`, PRESERVE nested `null` inside `nested`!
    let merged = sess
        .update_metadata(
            json!({
                "owner": null,
                "title": "Alpha Run",
                "nested": {"keepNull": null, "v": 1}
            }),
            UpdateMetadataOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        merged,
        Some(json!({
            "env": "prod",
            "title": "Alpha Run",
            "nested": {"keepNull": null, "v": 1}
        }))
    );
    assert_eq!(sess.safe_points(None).unwrap().len(), sp_before);
    assert!(
        tokio::time::timeout(Duration::from_millis(80), watch.next())
            .await
            .is_err(),
        "update_metadata MUST NOT emit any WatchStream event"
    );

    // NEVER touches `conversation:main.metadata`!
    let v1 = sess.view().unwrap();
    assert_eq!(v1["metadata"], merged.clone().unwrap());
    assert_eq!(
        v1["conversations"][0]["metadata"],
        json!({"env": "prod", "owner": "alice"}),
        "update_metadata MUST NOT touch conversation:main.metadata"
    );

    // Zero-write no-op when canonically unchanged (different key order!) & `touch_updated_at == false`
    let jpath = dir.path().join("sessions/s-meta/journal.jsonl");
    let size_before_noop = fs::metadata(&jpath).unwrap().len();
    let updated_at_before_noop = v1["updatedAt"].as_str().unwrap().to_owned();
    tokio::time::sleep(Duration::from_millis(15)).await;
    let noop_res = sess
        .update_metadata(
            json!({"nested": {"v": 1, "keepNull": null}, "title": "Alpha Run"}),
            UpdateMetadataOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(noop_res, merged);
    assert_eq!(
        fs::metadata(&jpath).unwrap().len(),
        size_before_noop,
        "canonically identical patch with touch_updated_at=false MUST be zero-write no-op"
    );
    assert_eq!(
        sess.view().unwrap()["updatedAt"].as_str().unwrap(),
        updated_at_before_noop
    );

    // `touch_updated_at: true` with empty `{}` DOES commit and advances `updatedAt`!
    tokio::time::sleep(Duration::from_millis(15)).await;
    let touched = sess
        .update_metadata(json!({}), UpdateMetadataOptions::new().with_touch_updated_at(true))
        .await
        .unwrap();
    assert_eq!(touched, merged);
    assert!(fs::metadata(&jpath).unwrap().len() > size_before_noop);
    assert!(
        sess.view().unwrap()["updatedAt"].as_str().unwrap() > updated_at_before_noop.as_str(),
        "touch_updated_at=true MUST advance updatedAt"
    );

    // Clearing all keys omits `metadata` (returns `Ok(None)`) and matches `view()` / `inspector.view()` / `list_session_summaries()`!
    let cleared = sess
        .update_metadata(
            json!({"env": null, "title": null, "nested": null}),
            UpdateMetadataOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(cleared, None);
    assert!(sess.view().unwrap().get("metadata").is_none());
    let insp0 = srv.inspect_session("s-meta").await.unwrap();
    assert!(insp0.view().unwrap().metadata.is_none());
    insp0.close();
    let summaries0 = srv.list_session_summaries().await.unwrap();
    let sum0 = summaries0.iter().find(|s| s.session_id == "s-meta").unwrap();
    assert!(sum0.metadata.is_none());

    // Allowed during an active turn!
    sess.submit("HOLD_META", None, None).await.unwrap();
    entered.notified().await;
    let during_turn = sess
        .update_metadata(json!({"stage": "turn1"}), UpdateMetadataOptions::default())
        .await
        .unwrap();
    assert_eq!(during_turn, Some(json!({"stage": "turn1"})));
    release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let p1 = sess.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Create child `c_fg`, set it as foreground, run Turn 2, update metadata & limits
    let mut co = CreateConversationOptions::new("worker");
    co.parent_id = Some("main".into());
    co.conversation_id = Some("c_fg".into());
    sess.conversations().create(co).await.unwrap();
    sess.conversations().set_foreground("c_fg").await.unwrap();
    sess.submit("turn-on-child", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    sess.update_limits(json!({"maxTurnSteps": 9})).await.unwrap();
    tokio::time::sleep(Duration::from_millis(15)).await;
    let post_t2_meta = sess
        .update_metadata(
            json!({"stage": "post-t2", "pinned": true}),
            UpdateMetadataOptions::new().with_touch_updated_at(true),
        )
        .await
        .unwrap();
    assert_eq!(post_t2_meta, Some(json!({"stage": "post-t2", "pinned": true})));
    let post_t2_updated_at = sess.view().unwrap()["updatedAt"].as_str().unwrap().to_owned();

    // Standardized `rewind(p1)`: creates `forkNode` at `next_seq`, NO new safe point,
    // preserves live `session:meta.{metadata, updatedAt, limitOverrides}`, restores `foregroundConversationId == "main"`!
    let rw = sess.rewind(&p1, None, None).await.unwrap();
    let sp_after_rw = sess.safe_points(None).unwrap();
    assert_eq!(sp_after_rw.len(), 2, "rewind to P1 MUST inherit [init, P1] and create NO new safe point");
    assert_eq!(sp_after_rw.last().unwrap()["pointId"], json!(p1));
    let branches = sess.branches().unwrap();
    assert_eq!(branches.len(), 2);
    let active_b = branches.iter().find(|b| b.is_current).unwrap();
    assert_eq!(rw["head"].as_str().unwrap(), active_b.head.as_str());
    assert_ne!(
        active_b.head,
        active_b.base_head,
        "standardized rewind MUST create a distinct forkNode (head != base_head)"
    );
    assert_eq!(active_b.head_seq, active_b.created_seq);
    assert!(active_b.created_seq > active_b.base_seq);

    let v_after_rw = sess.view().unwrap();
    assert_eq!(v_after_rw["foregroundConversationId"], json!("main"));
    assert_eq!(v_after_rw["metadata"], json!({"stage": "post-t2", "pinned": true}));
    assert!(
        v_after_rw["updatedAt"].as_str().unwrap() >= post_t2_updated_at.as_str(),
        "post-rewind derived updatedAt MUST NOT regress below preserved session:meta.updatedAt"
    );

    // Head `fork_session` immediately after `rewind(p1)` MUST preserve post-rewind `metadata`,
    // `session:meta.updatedAt`, AND `limitOverrides`!
    let fork_head = srv
        .fork_session(
            "s-meta",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("s-meta-head-fork".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();
    let fh_view = fork_head.view().unwrap();
    assert_eq!(fh_view["metadata"], json!({"stage": "post-t2", "pinned": true}));
    assert!(
        fh_view["updatedAt"].as_str().unwrap() >= post_t2_updated_at.as_str(),
        "head fork_session after rewind MUST preserve session:meta.updatedAt (not regress to P1)"
    );
    // Inspect forked journal directly to confirm preserved `session:meta.updatedAt == post_t2_updated_at`!
    let fh_jtext = fs::read_to_string(dir.path().join("sessions/s-meta-head-fork/journal.jsonl")).unwrap();
    let mut fh_meta_updated_at = None;
    for line in fh_jtext.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        for ch in row["changes"].as_array().unwrap() {
            if ch["id"].as_str() == Some("session:meta") && ch["value"].is_object() {
                fh_meta_updated_at = ch["value"]["updatedAt"].as_str().map(str::to_owned);
            }
        }
    }
    assert_eq!(
        fh_meta_updated_at.as_deref(),
        Some(post_t2_updated_at.as_str()),
        "forkNode + head fork_session MUST preserve exact session:meta.updatedAt across rewind"
    );
    assert_eq!(fork_head.update_limits(json!({})).await.unwrap()["maxTurnSteps"], json!(9));
    fork_head.close().await;
    assert_eq!(sess.update_limits(json!({})).await.unwrap()["maxTurnSteps"], json!(9));

    // Historical `fork_session(point_id: Some(p1))` truncates at P1 (has P1 metadata, NOT post-T2 metadata)
    let fork_p1 = srv
        .fork_session(
            "s-meta",
            ForkSessionOptions {
                point_id: Some(p1.clone()),
                new_session_id: Some("s-meta-p1-fork".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(fork_p1.view().unwrap()["metadata"], json!({"stage": "turn1"}));
    fork_p1.close().await;

    // `fork_session` with explicit `metadata` overrides ONLY `session:meta.metadata`, NEVER `conversation:main.metadata`!
    let fork_custom = srv
        .fork_session(
            "s-meta",
            ForkSessionOptions {
                point_id: Some(p1),
                new_session_id: Some("s-meta-custom-fork".into()),
                metadata: Some(json!({"forkTag": "v11"})),
            },
        )
        .await
        .unwrap();
    let fc_view = fork_custom.view().unwrap();
    assert_eq!(fc_view["metadata"], json!({"forkTag": "v11"}));
    assert_eq!(
        fc_view["conversations"][0]["metadata"],
        json!({"env": "prod", "owner": "alice"})
    );
    fork_custom.close().await;

    // Closed session `update_metadata` -> `503 session-closed`
    sess.close().await;
    assert_eq!(
        sess.update_metadata(json!({"x": 1}), UpdateMetadataOptions::default())
            .await
            .unwrap_err()
            .code,
        "session-closed"
    );
    srv.close().await;

    // Drifted (`implementationIncompatible`) cold reopen MUST still allow `update_metadata`!
    let mut opts_drift = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(ProfileOptions::new("main", "sys", "prov/smart")).unwrap(), p_worker],
        vec![default_provider()],
    );
    opts_drift.protocol = Some(MockProtocol::from_fn(|_| Ok(text_reply("ok"))));
    let srv_drift = create_agent_server(opts_drift).unwrap();
    let s_drift = srv_drift.open_session("s-meta").await.unwrap();
    assert_eq!(s_drift.implementation_info().unwrap()["compatible"], json!(false));
    let drifted_res = s_drift
        .update_metadata(json!({"archivedReason": "drifted-ok"}), UpdateMetadataOptions::default())
        .await
        .unwrap();
    assert_eq!(
        drifted_res,
        Some(json!({"stage": "post-t2", "pinned": true, "archivedReason": "drifted-ok"}))
    );
    s_drift.close().await;
    srv_drift.close().await;
}

// ============================================================================
// 4. Complete Read-Only Trajectory APIs (`branches`, `turns_in_branch`/`turns`,
//    `tool_facts_in_branch`, `read_artifact`) & `INDEX_VERSION = 7`
// ============================================================================

#[tokio::test]
async fn v0110_complete_trajectory_reads_branches_turns_tool_facts_read_artifact_and_v7_index() {
    assert_eq!(SESSION_SCHEMA_VERSION, 8);
    let dir = tempfile::tempdir().unwrap();

    // Domain tool returning > 16 KiB JSON -> creates BOTH `evidence` (.json) AND `continuation.{p1, digest}` (.json)!
    // Its `parse` hook adds a marker so `prepared` has a distinct SHA-256 from `rawArguments` when > 64 KiB!
    let mut big_tool_opts = ToolOptions::new(
        "big_op",
        "Produce large evidence & accept large args",
        json!({
            "type": "object",
            "required": ["tag", "pad"],
            "properties": {
                "tag": {"type": "string"},
                "pad": {"type": "string"},
            }
        }),
        Arc::new(|args, _| {
            Box::pin(async move {
                let tag = args["tag"].as_str().unwrap_or("x").to_owned();
                Ok(json!({
                    "tag": tag,
                    "payload": format!("EVIDENCE_{tag}_{}", "E".repeat(20_000)),
                }))
            })
        }),
    );
    big_tool_opts.parse = Some(Arc::new(|mut raw| {
        if let Some(obj) = raw.as_object_mut() {
            obj.insert("parsedByHook".into(), json!(true));
        }
        Ok(raw)
    }));
    big_tool_opts.to_model = Some(Arc::new(|val| {
        let tag = val["tag"].as_str().unwrap_or("x");
        format!("MODEL_TEXT_{tag}_{}", "M".repeat(60_000))
    }));
    let big_tool = define_tool(big_tool_opts).unwrap();

    let mut p_main = ProfileOptions::new("main", "sys", "prov/fast");
    p_main.tools = vec!["big_op".into()];
    let mut p_child = ProfileOptions::new("child", "child sys", "prov/fast");
    p_child.tools = vec!["big_op".into()];

    let large_arg_b1 = json!({"tag": "b1", "pad": "A".repeat(70_000)}).to_string();
    let large_arg_b2 = json!({"tag": "b2", "pad": "B".repeat(70_000)}).to_string();
    let large_arg_child = json!({"tag": "child", "pad": "C".repeat(70_000)}).to_string();

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_user_idx = msgs
            .iter()
            .rposition(|m| m["role"].as_str() == Some("user"))
            .unwrap_or(0);
        let has_tool = msgs[last_user_idx..]
            .iter()
            .any(|m| m["role"].as_str() == Some("tool"));
        let last_user_text = msgs
            .get(last_user_idx)
            .map(|m| {
                if let Some(s) = m["content"].as_str() {
                    s.to_owned()
                } else if let Some(arr) = m["content"].as_array() {
                    arr.iter()
                        .filter_map(|p| p["text"].as_str())
                        .collect::<Vec<_>>()
                        .join(" ")
                } else {
                    String::new()
                }
            })
            .unwrap_or_default();

        if last_user_text.contains("PROBE_PRE_P1") {
            return Ok(text_reply(&format!("PROBE_PRE_P1_BODY_{}", "O".repeat(10_000))));
        }
        if last_user_text.contains("PROBE_POST_P1") {
            return Ok(text_reply(&format!("PROBE_POST_P1_BODY_{}", "P".repeat(10_000))));
        }
        if last_user_text.contains("PROBE_B2") {
            return Ok(text_reply(&format!("PROBE_B2_BODY_{}", "Q".repeat(10_000))));
        }
        if last_user_text.contains("TURN_PRE_P1") {
            return Ok(text_reply("TURN_PRE_P1_OK"));
        }
        if last_user_text.contains("TURN_B1") && !has_tool {
            return Ok(tool_reply(vec![json!({
                "id": "tc_b1",
                "name": "big_op",
                "arguments": large_arg_b1.clone(),
            })]));
        }
        if last_user_text.contains("TURN_B1") {
            return Ok(text_reply(&format!("ASSISTANT_B1_{}", "R".repeat(10_000))));
        }
        if last_user_text.contains("TURN_CHILD") && !has_tool {
            return Ok(tool_reply(vec![json!({
                "id": "tc_child",
                "name": "big_op",
                "arguments": large_arg_child.clone(),
            })]));
        }
        if last_user_text.contains("TURN_CHILD") {
            return Ok(text_reply("CHILD_DONE"));
        }
        if last_user_text.contains("TURN_B2") && !has_tool {
            return Ok(tool_reply(vec![json!({
                "id": "tc_b2",
                "name": "big_op",
                "arguments": large_arg_b2.clone(),
            })]));
        }
        if last_user_text.contains("TURN_B2") {
            return Ok(text_reply(&format!("ASSISTANT_B2_{}", "S".repeat(10_000))));
        }
        Ok(text_reply(&format!("FINAL_B3_{}", "T".repeat(10_000))))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap(), define_profile(p_child).unwrap()],
        vec![vision_provider()],
    );
    opts.registered_tools = vec![big_tool];
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();

    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s-traj".into());
    let sess = srv.create_session(cs).await.unwrap();

    // Turn 1 on Branch 1 (`b_root`):
    // Attach BOTH inline `<= 8 KiB` PNG (100 bytes -> `sha256` ONLY) AND externalized `> 8 KiB` PNG (10_000 bytes -> `artifactRef`)!
    let small_png = minimal_png_bytes(100);
    let small_png_sha = format!("{:x}", Sha256::digest(&small_png));
    let big_png = minimal_png_bytes(10_000);
    let big_png_sha = format!("{:x}", Sha256::digest(&big_png));

    let mut d_t1 = DirectiveOptions::new();
    d_t1.conversation_id = Some("main".into());
    sess.directive(
        "followUp",
        vec![json!({
            "type": "message",
            "parts": [
                {"type": "text", "text": "TURN_B1"},
                {"type": "image", "mediaType": "image/png", "data": encode_base64(&small_png)},
                {"type": "image", "mediaType": "image/png", "data": encode_base64(&big_png)},
            ]
        })],
        d_t1,
    )
    .await
    .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Non-timeline accounting sideband `probe()` BEFORE `P1` -> MUST be visible on `b1`, `b2`, AND `b3`!
    let probe_pre_p1 = sess
        .conversation("main")
        .unwrap()
        .probe("PROBE_PRE_P1", None, None, None)
        .await
        .unwrap()
        .unwrap();
    assert!(probe_pre_p1["text"].as_str().unwrap().starts_with("PROBE_PRE_P1_BODY_"));

    // Run a short Turn 1b to advance safe point `P1` PAST `probe_pre_p1`!
    sess.submit("TURN_PRE_P1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Capture P1 safe point (seq > probe_pre_p1.seq)
    let p1 = sess.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Non-timeline accounting sideband `probe()` AFTER `P1` on `b1` -> visible ONLY on `b1`, NOT `b2` or `b3`!
    let probe_post_p1 = sess
        .conversation("main")
        .unwrap()
        .probe("PROBE_POST_P1", None, None, None)
        .await
        .unwrap()
        .unwrap();
    assert!(probe_post_p1["text"].as_str().unwrap().starts_with("PROBE_POST_P1_BODY_"));

    // Add child `child_a` on Branch 1, make it foreground, run Turn on `child_a`
    let mut co_c = CreateConversationOptions::new("child");
    co_c.parent_id = Some("main".into());
    co_c.conversation_id = Some("child_a".into());
    sess.conversations().create(co_c).await.unwrap();
    sess.conversations().set_foreground("child_a").await.unwrap();
    sess.submit("TURN_CHILD", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Rewind to P1 -> creates Branch 2 (`b_2`), run Turn 2 + non-timeline `probe()` on Branch 2!
    sess.rewind(&p1, None, None).await.unwrap();
    sess.submit("TURN_B2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let probe_b2 = sess
        .conversation("main")
        .unwrap()
        .probe("PROBE_B2", None, None, None)
        .await
        .unwrap()
        .unwrap();
    assert!(probe_b2["text"].as_str().unwrap().starts_with("PROBE_B2_BODY_"));

    // Rewind to P1 again -> creates Branch 3 (`b_3`), run Turn 3!
    sess.rewind(&p1, None, None).await.unwrap();
    sess.submit("TURN_B3", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Now inspect journal lines directly ONLY to extract the exact artifact refs produced for each category!
    let jtext = fs::read_to_string(dir.path().join("sessions/s-traj/journal.jsonl")).unwrap();
    let mut b1_raw_args_ref = String::new();
    let mut b1_prepared_ref = String::new();
    let mut b1_evidence_ref = String::new();
    let mut b1_p1_ref = String::new();
    let mut b1_cont_digest = String::new();
    let mut b1_turn_res_body_ref = String::new();
    let mut b1_probe_pre_p1_ref = String::new();
    let mut b1_probe_post_p1_ref = String::new();
    let mut b2_evidence_ref = String::new();
    let mut b2_probe_res_body_ref = String::new();
    let mut child_evidence_ref = String::new();

    for line in jtext.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        for ch in row["changes"].as_array().unwrap() {
            let id = ch["id"].as_str().unwrap_or("");
            let val = &ch["value"];
            if id.starts_with("call:") && val.is_object() {
                if val["callId"].as_str() == Some("tc_b1") {
                    if let Some(r) = val.pointer("/rawArguments/artifactRef").and_then(Value::as_str) {
                        b1_raw_args_ref = r.to_owned();
                    }
                    if let Some(r) = val.pointer("/prepared/artifactRef").and_then(Value::as_str) {
                        b1_prepared_ref = r.to_owned();
                    }
                    if let Some(r) = val.pointer("/evidence/artifactRef").and_then(Value::as_str) {
                        b1_evidence_ref = r.to_owned();
                    }
                    if let Some(r) = val.pointer("/continuation/p1").and_then(Value::as_str) {
                        b1_p1_ref = r.to_owned();
                    }
                    if let Some(r) = val.pointer("/continuation/digest").and_then(Value::as_str) {
                        b1_cont_digest = r.to_owned();
                    }
                } else if val["callId"].as_str() == Some("tc_b2") {
                    if let Some(r) = val.pointer("/evidence/artifactRef").and_then(Value::as_str) {
                        b2_evidence_ref = r.to_owned();
                    }
                } else if val["callId"].as_str() == Some("tc_child") {
                    if let Some(r) = val.pointer("/evidence/artifactRef").and_then(Value::as_str) {
                        child_evidence_ref = r.to_owned();
                    }
                }
            } else if id.starts_with("request:") && val.is_object() {
                if let Some(rb) = val.pointer("/resultBody/artifactRef").and_then(Value::as_str) {
                    let raw = fs::read_to_string(
                        dir.path()
                            .join("sessions/s-traj/artifacts")
                            .join(format!("{rb}.json")),
                    )
                    .unwrap();
                    if raw.contains("ASSISTANT_B1_") {
                        b1_turn_res_body_ref = rb.to_owned();
                    } else if raw.contains("PROBE_PRE_P1_BODY_") {
                        b1_probe_pre_p1_ref = rb.to_owned();
                    } else if raw.contains("PROBE_POST_P1_BODY_") {
                        b1_probe_post_p1_ref = rb.to_owned();
                    } else if raw.contains("PROBE_B2_BODY_") {
                        b2_probe_res_body_ref = rb.to_owned();
                    }
                }
            }
        }
    }
    assert!(!b1_raw_args_ref.is_empty());
    assert!(!b1_prepared_ref.is_empty());
    assert_ne!(b1_raw_args_ref, b1_prepared_ref, "parse hook made prepared distinct from rawArguments");
    assert!(!b1_evidence_ref.is_empty());
    assert!(!b1_p1_ref.is_empty());
    assert!(!b1_cont_digest.is_empty());
    assert_ne!(b1_evidence_ref, b1_cont_digest, "to_model made continuationDigest distinct from evidence");
    assert!(!b1_turn_res_body_ref.is_empty());
    assert!(!b1_probe_pre_p1_ref.is_empty());
    assert!(!b1_probe_post_p1_ref.is_empty());
    assert!(!b2_evidence_ref.is_empty());
    assert!(!b2_probe_res_body_ref.is_empty());
    assert!(!child_evidence_ref.is_empty());

    // Helper closure to assert IDENTICAL trajectory read results across Session & SessionInspector!
    let verify_all_reads = |branches: Vec<BranchSummary>,
                            turns_fn: &dyn Fn(Option<&str>, Option<&str>) -> solaris_agent::Result<Vec<Value>>,
                            facts_fn: &dyn Fn(Option<&str>, Option<&str>, Option<&str>, Option<usize>, usize) -> solaris_agent::Result<Vec<Value>>,
                            read_art_fn: &dyn Fn(&str, ReadArtifactOptions) -> solaris_agent::Result<solaris_agent::ArtifactSlice>| {
        // 1. `branches()` sorted by `(created_seq ASC, branch_id ASCII ASC)` + invariants
        assert_eq!(branches.len(), 3);
        for w in branches.windows(2) {
            assert!(
                (w[0].created_seq, w[0].branch_id.as_str())
                    < (w[1].created_seq, w[1].branch_id.as_str())
            );
        }
        let b1_id = branches[0].branch_id.as_str();
        let b2_id = branches[1].branch_id.as_str();
        let b3_id = branches[2].branch_id.as_str();
        assert!(!branches[0].is_current && branches[0].frozen);
        assert!(!branches[1].is_current && branches[1].frozen);
        assert!(branches[2].is_current && !branches[2].frozen);
        for b in &branches[1..] {
            assert_ne!(b.head, b.base_head);
            assert!(b.head_seq >= b.created_seq && b.created_seq > b.base_seq);
        }

        // 2. `turns` across active & frozen branches + foreground resolution + 404 errors
        // On `b1`, foreground was `child_a` (1 turn); `main` has 2 turns (B1 + PRE_P1).
        assert_eq!(turns_fn(None, Some(b1_id)).unwrap().len(), 1);
        assert_eq!(
            turns_fn(None, Some(b1_id)).unwrap()[0]["conversationId"],
            json!("child_a")
        );
        assert_eq!(turns_fn(Some("main"), Some(b1_id)).unwrap().len(), 2);
        // On `b2`, foreground is `main` (3 turns: B1 + PRE_P1 + B2); `child_a` does NOT exist -> `404 conversation-not-found`!
        assert_eq!(turns_fn(None, Some(b2_id)).unwrap().len(), 3);
        assert_eq!(
            turns_fn(Some("child_a"), Some(b2_id)).unwrap_err().code,
            "conversation-not-found"
        );
        // On active `b3`, `main` has 3 turns (B1 + PRE_P1 + B3).
        assert_eq!(turns_fn(None, None).unwrap().len(), 3);
        assert_eq!(turns_fn(None, Some(b3_id)).unwrap().len(), 3);
        assert_eq!(
            turns_fn(None, Some("no-such-branch")).unwrap_err().code,
            "branch-not-found"
        );

        // 3. `tool_facts` across active & frozen branches + omitted `conversation_id` = all convs on branch
        // On `b1`: `main` has 1 call + `child_a` has 1 call -> omitted `conversation_id` returns 2!
        assert_eq!(facts_fn(None, None, Some(b1_id), None, 0).unwrap().len(), 2);
        assert_eq!(facts_fn(Some("main"), None, Some(b1_id), None, 0).unwrap().len(), 1);
        assert_eq!(facts_fn(Some("child_a"), None, Some(b1_id), None, 0).unwrap().len(), 1);
        assert_eq!(facts_fn(None, None, Some(b1_id), Some(1), 1).unwrap().len(), 1);
        // On `b2`: `main` has 2 calls (tc_b1 + tc_b2)
        assert_eq!(facts_fn(None, None, Some(b2_id), None, 0).unwrap().len(), 2);
        // On `b3`: `main` has 1 call (tc_b1 only)
        assert_eq!(facts_fn(None, None, None, None, 0).unwrap().len(), 1);
        assert_eq!(
            facts_fn(None, None, Some("no-such-branch"), None, 0).unwrap_err().code,
            "branch-not-found"
        );

        // 4. `read_artifact` input validation
        for bad_ref in ["../etc/passwd", "not-hex", "p1.UPPER", "550e8400-e29b-41d4-a716-446655440000"] {
            assert_eq!(
                read_art_fn(bad_ref, ReadArtifactOptions::new()).unwrap_err().code,
                "invalid-arguments",
                "bad_ref={bad_ref}"
            );
        }
        assert_eq!(
            read_art_fn(&b1_evidence_ref, ReadArtifactOptions::new().with_limit(0))
                .unwrap_err()
                .code,
            "invalid-arguments"
        );
        assert_eq!(
            read_art_fn(&b1_evidence_ref, ReadArtifactOptions::new().with_limit(20_971_521))
                .unwrap_err()
                .code,
            "invalid-arguments"
        );
        assert_eq!(
            read_art_fn(&b1_evidence_ref, ReadArtifactOptions::new().with_branch_id("ghost"))
                .unwrap_err()
                .code,
            "branch-not-found"
        );

        // 5. All 6 artifact categories on active branch (`b3` inherits P1 from `b1`!)
        let sl_p1 = read_art_fn(&b1_p1_ref, ReadArtifactOptions::new()).unwrap();
        assert_eq!(sl_p1.kind, ArtifactKind::Text);
        assert_eq!(sl_p1.sha256, b1_cont_digest);
        assert!(sl_p1.done && sl_p1.total_bytes > 16_000);

        let sl_cont = read_art_fn(&b1_cont_digest, ReadArtifactOptions::new()).unwrap();
        assert_eq!(sl_cont.kind, ArtifactKind::Text);
        assert_eq!(sl_cont.bytes, sl_p1.bytes);

        let sl_ev = read_art_fn(&b1_evidence_ref, ReadArtifactOptions::new()).unwrap();
        assert_eq!(sl_ev.kind, ArtifactKind::Json);
        let parsed_ev: Value = serde_json::from_slice(&sl_ev.bytes).unwrap();
        assert_eq!(parsed_ev["tag"], json!("b1"));

        let sl_args = read_art_fn(&b1_raw_args_ref, ReadArtifactOptions::new()).unwrap();
        assert_eq!(sl_args.kind, ArtifactKind::Json);
        assert!(String::from_utf8(sl_args.bytes).unwrap().contains("AAAA"));

        let sl_prep = read_art_fn(&b1_prepared_ref, ReadArtifactOptions::new()).unwrap();
        assert_eq!(sl_prep.kind, ArtifactKind::Json);
        let parsed_prep: Value = serde_json::from_slice(&sl_prep.bytes).unwrap();
        assert_eq!(parsed_prep["parsedByHook"], json!(true));

        let sl_req = read_art_fn(&b1_turn_res_body_ref, ReadArtifactOptions::new()).unwrap();
        assert_eq!(sl_req.kind, ArtifactKind::Json);
        assert!(String::from_utf8(sl_req.bytes).unwrap().contains("ASSISTANT_B1_"));

        // Non-timeline accounting `probe()` on `b1` BEFORE `P1` IS visible on `b1`, `b2`, AND `b3`!
        for bid_opt in [None, Some(b1_id), Some(b2_id), Some(b3_id)] {
            let mut ro = ReadArtifactOptions::new();
            if let Some(b) = bid_opt {
                ro = ro.with_branch_id(b);
            }
            let sl_pre = read_art_fn(&b1_probe_pre_p1_ref, ro).unwrap();
            assert_eq!(sl_pre.kind, ArtifactKind::Json);
            assert!(String::from_utf8(sl_pre.bytes).unwrap().contains("PROBE_PRE_P1_BODY_"));
        }

        // Non-timeline accounting `probe()` on `b1` AFTER `P1` is visible ONLY on `b1`, NOT on `b2` or `b3`!
        let sl_post = read_art_fn(
            &b1_probe_post_p1_ref,
            ReadArtifactOptions::new().with_branch_id(b1_id),
        )
        .unwrap();
        assert_eq!(sl_post.kind, ArtifactKind::Json);
        assert!(String::from_utf8(sl_post.bytes).unwrap().contains("PROBE_POST_P1_BODY_"));
        assert_eq!(
            read_art_fn(
                &b1_probe_post_p1_ref,
                ReadArtifactOptions::new().with_branch_id(b2_id),
            )
            .unwrap_err()
            .code,
            "artifact-not-found"
        );
        assert_eq!(
            read_art_fn(&b1_probe_post_p1_ref, ReadArtifactOptions::new())
                .unwrap_err()
                .code,
            "artifact-not-found"
        );

        // Externalized `> 8 KiB` image -> `ArtifactKind::Binary` exact bytes!
        let sl_img = read_art_fn(&big_png_sha, ReadArtifactOptions::new()).unwrap();
        assert_eq!(sl_img.kind, ArtifactKind::Binary);
        assert_eq!(sl_img.bytes, big_png);

        // Inline `<= 8 KiB` image `sha256` MUST return `404 artifact-not-found` (zero pollution)!
        assert_eq!(
            read_art_fn(&small_png_sha, ReadArtifactOptions::new()).unwrap_err().code,
            "artifact-not-found"
        );

        // Cross-branch isolation:
        // - `child_evidence_ref` exists ONLY on `b1` (after P1), NOT on `b2` or `b3`!
        assert_eq!(
            read_art_fn(&child_evidence_ref, ReadArtifactOptions::new().with_branch_id(b1_id))
                .unwrap()
                .kind,
            ArtifactKind::Json
        );
        assert_eq!(
            read_art_fn(&child_evidence_ref, ReadArtifactOptions::new().with_branch_id(b2_id))
                .unwrap_err()
                .code,
            "artifact-not-found"
        );
        assert_eq!(
            read_art_fn(&child_evidence_ref, ReadArtifactOptions::new()).unwrap_err().code,
            "artifact-not-found"
        );
        // - `b2_evidence_ref` and non-timeline `b2_probe_res_body_ref` exist ONLY on `b2`, NOT on `b1` or `b3`!
        assert_eq!(
            read_art_fn(&b2_evidence_ref, ReadArtifactOptions::new().with_branch_id(b2_id))
                .unwrap()
                .kind,
            ArtifactKind::Json
        );
        assert_eq!(
            read_art_fn(&b2_probe_res_body_ref, ReadArtifactOptions::new().with_branch_id(b2_id))
                .unwrap()
                .kind,
            ArtifactKind::Json
        );
        assert_eq!(
            read_art_fn(&b2_evidence_ref, ReadArtifactOptions::new()).unwrap_err().code,
            "artifact-not-found"
        );
        assert_eq!(
            read_art_fn(&b2_probe_res_body_ref, ReadArtifactOptions::new()).unwrap_err().code,
            "artifact-not-found"
        );
        assert_eq!(
            read_art_fn(&b2_probe_res_body_ref, ReadArtifactOptions::new().with_branch_id(b1_id))
                .unwrap_err()
                .code,
            "artifact-not-found"
        );

        // 6. Chunked paging + `offset >= total_bytes` on valid artifact
        let mut assembled = Vec::new();
        let mut off = 0u64;
        loop {
            let chunk = read_art_fn(
                &big_png_sha,
                ReadArtifactOptions::new().with_offset(off).with_limit(2048),
            )
            .unwrap();
            assembled.extend_from_slice(&chunk.bytes);
            off += chunk.bytes.len() as u64;
            if chunk.done {
                break;
            }
        }
        assert_eq!(assembled, big_png);
        let past_end = read_art_fn(
            &big_png_sha,
            ReadArtifactOptions::new().with_offset(big_png.len() as u64 + 100),
        )
        .unwrap();
        assert!(past_end.bytes.is_empty());
        assert!(past_end.done);
        assert_eq!(past_end.total_bytes, big_png.len() as u64);
    };

    // Run full matrix on LIVE `Session`!
    verify_all_reads(
        sess.branches().unwrap(),
        &|c, b| sess.turns_in_branch(c, b),
        &|c, t, b, l, cur| sess.tool_facts_in_branch(c, t, b, l, cur),
        &|r, o| sess.read_artifact(r, o),
    );

    // Run full matrix on lock-free `SessionInspector` while session is open!
    let insp_live = srv.inspect_session("s-traj").await.unwrap();
    verify_all_reads(
        insp_live.branches().unwrap(),
        &|c, b| insp_live.turns(c, b),
        &|c, t, b, l, cur| insp_live.tool_facts_in_branch(c, t, b, l, cur),
        &|r, o| insp_live.read_artifact(r, o),
    );
    insp_live.close();

    // Close session -> writes v10 `index/manifest.json` (`indexVersion: 10`, `verification.family: "journal-v10"`)!
    sess.close().await;
    let manifest_path = dir.path().join("sessions/s-traj/index/manifest.json");
    let manifest: Value = serde_json::from_str(&fs::read_to_string(&manifest_path).unwrap()).unwrap();
    assert_eq!(manifest["indexVersion"], json!(10));
    assert_eq!(manifest["verification"]["family"], json!("journal-v10"));

    // Warm reopen using v10 index -> full matrix still passes identically!
    let s_warm = srv.open_session("s-traj").await.unwrap();
    verify_all_reads(
        s_warm.branches().unwrap(),
        &|c, b| s_warm.turns_in_branch(c, b),
        &|c, t, b, l, cur| s_warm.tool_facts_in_branch(c, t, b, l, cur),
        &|r, o| s_warm.read_artifact(r, o),
    );
    s_warm.close().await;

    // Cold v9 index upgrade: downgrade `manifest.json` to v9 -> reopen invalidates & rebuilds v10 cleanly!
    let mut fake_v9 = manifest.clone();
    fake_v9["indexVersion"] = json!(9);
    fake_v9["verification"]["family"] = json!("journal-v9");
    fs::write(&manifest_path, serde_json::to_vec(&fake_v9).unwrap()).unwrap();

    let s_upgraded = srv.open_session("s-traj").await.unwrap();
    verify_all_reads(
        s_upgraded.branches().unwrap(),
        &|c, b| s_upgraded.turns_in_branch(c, b),
        &|c, t, b, l, cur| s_upgraded.tool_facts_in_branch(c, t, b, l, cur),
        &|r, o| s_upgraded.read_artifact(r, o),
    );
    s_upgraded.close().await;
    let rebuilt_manifest: Value =
        serde_json::from_str(&fs::read_to_string(&manifest_path).unwrap()).unwrap();
    assert_eq!(rebuilt_manifest["indexVersion"], json!(10));
    assert_eq!(rebuilt_manifest["verification"]["family"], json!("journal-v10"));

    // Queued `pending-directive` > 8 KiB image MUST NOT be readable via `read_artifact` (`404 artifact-not-found`)!
    {
        let entered_q = Arc::new(Notify::new());
        let release_q = Arc::new(Notify::new());
        let eq = Arc::clone(&entered_q);
        let rq = Arc::clone(&release_q);
        struct SlowProto {
            entered: Arc<Notify>,
            release: Arc<Notify>,
        }
        #[async_trait]
        impl Protocol for SlowProto {
            async fn stream(&self, request: Value) -> solaris_agent::Result<ModelStream> {
                let last = request["payload"]["messages"]
                    .as_array()
                    .and_then(|a| a.last())
                    .and_then(|m| m["content"].as_str())
                    .unwrap_or("");
                if last == "hold" {
                    self.entered.notify_one();
                    self.release.notified().await;
                }
                let mut ev = text_reply("done");
                ev["type"] = json!("result");
                Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
            }
        }
        let mut q_opts = AgentServerOptions::new(
            dir.path().join("queued_vol"),
            vec![define_profile(ProfileOptions::new("main", "sys", "prov/fast")).unwrap()],
            vec![vision_provider()],
        );
        q_opts.protocol = Some(Arc::new(SlowProto { entered: eq, release: rq }));
        let q_srv = create_agent_server(q_opts).unwrap();
        let q_sess = q_srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        q_sess.submit("hold", None, None).await.unwrap();
        entered_q.notified().await;

        let pending_png = minimal_png_bytes(11_000);
        let pending_sha = format!("{:x}", Sha256::digest(&pending_png));
        let mut dq = DirectiveOptions::new();
        dq.conversation_id = Some("main".into());
        q_sess
            .directive(
                "followUp",
                vec![json!({
                    "type": "message",
                    "parts": [
                        {"type": "text", "text": "queued-img"},
                        {"type": "image", "mediaType": "image/png", "data": encode_base64(&pending_png)},
                    ]
                })],
                dq,
            )
            .await
            .unwrap();
        // While still ONLY in `pending-directive` (not committed to a message!), `read_artifact` MUST return `404 artifact-not-found`!
        assert_eq!(
            q_sess
                .read_artifact(&pending_sha, ReadArtifactOptions::new())
                .unwrap_err()
                .code,
            "artifact-not-found"
        );
        release_q.notify_waiters();
        q_sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        // Once committed into Turn 2's user message, it becomes readable as `ArtifactKind::Binary`!
        let committed_slice = q_sess
            .read_artifact(&pending_sha, ReadArtifactOptions::new())
            .unwrap();
        assert_eq!(committed_slice.kind, ArtifactKind::Binary);
        assert_eq!(committed_slice.bytes, pending_png);
        q_sess.close().await;
        q_srv.close().await;
    }

    // Tampered / missing / symlink artifact -> `503 artifact-unavailable` EVEN when `offset >= total_bytes`!
    let art_path = dir
        .path()
        .join("sessions/s-traj/artifacts")
        .join(format!("{big_png_sha}.bin"));
    let orig_bytes = fs::read(&art_path).unwrap();

    // Tamper bytes on disk
    fs::write(&art_path, b"CORRUPTED_BYTES").unwrap();
    let insp_bad = srv.inspect_session("s-traj").await.unwrap();
    let err_tamper = insp_bad
        .read_artifact(
            &big_png_sha,
            ReadArtifactOptions::new().with_offset(999_999),
        )
        .unwrap_err();
    assert_eq!(err_tamper.code, "artifact-unavailable");
    assert_eq!(err_tamper.status, 503);

    // Delete file
    fs::remove_file(&art_path).unwrap();
    let err_missing = insp_bad
        .read_artifact(
            &big_png_sha,
            ReadArtifactOptions::new().with_offset(999_999),
        )
        .unwrap_err();
    assert_eq!(err_missing.code, "artifact-unavailable");
    assert_eq!(err_missing.status, 503);

    // Replace with symlink pointing to genuine content -> STILL `503 artifact-unavailable`!
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let decoy = dir.path().join("decoy.bin");
        fs::write(&decoy, &orig_bytes).unwrap();
        symlink(&decoy, &art_path).unwrap();
        let err_sym = insp_bad
            .read_artifact(&big_png_sha, ReadArtifactOptions::new())
            .unwrap_err();
        assert_eq!(err_sym.code, "artifact-unavailable");
        assert_eq!(err_sym.status, 503);
        fs::remove_file(&art_path).unwrap();
    }

    fs::write(&art_path, &orig_bytes).unwrap();
    insp_bad.close();
    assert_eq!(
        insp_bad.branches().unwrap_err().code,
        "session-closed"
    );
    srv.close().await;
}

// ============================================================================
// 5. `conversation_spawn` / `resolve_spawn` explicit skill error discrimination
// ============================================================================

#[tokio::test]
async fn v0110_spawn_and_resolve_spawn_explicit_skill_errors_and_intersect() {
    let dir = tempfile::tempdir().unwrap();
    let skills_root = dir.path().join("skills");
    write_skill_file(&skills_root, "pub/a", "a", "Pub A", "PUB_A");
    write_skill_file(&skills_root, "priv/b", "b", "Priv B", "PRIV_B");

    let loader = SkillLoader::new(SkillLoaderOptions::new([skills_root])).unwrap();

    let mut p_root = ProfileOptions::new("root", "root sys", "prov/fast");
    let mut kn_r = KnowledgeOptions::new();
    kn_r.default_skills = vec!["pub/a".into()];
    kn_r.allowed_skills = vec!["pub/*".into(), "priv/*".into()];
    p_root.knowledge = Some(kn_r);
    p_root.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 2,
        max_open_children: 8,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        inherit_skills: InheritSkillsMode::Intersect,
        ..Default::default()
    });

    let mut p_worker = ProfileOptions::new("worker", "worker sys", "prov/fast");
    let mut kn_w = KnowledgeOptions::new();
    kn_w.allowed_skills = vec!["pub/*".into()];
    p_worker.knowledge = Some(kn_w);

    let step = Arc::new(AtomicUsize::new(0));
    let step_p = Arc::clone(&step);
    let tool_receipts: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let receipts_p = Arc::clone(&tool_receipts);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        for m in msgs {
            if m["role"].as_str() == Some("tool")
                && let Some(c) = m["content"].as_str()
            {
                receipts_p.lock().unwrap().push(c.to_owned());
            }
        }
        let n = step_p.fetch_add(1, Ordering::SeqCst);
        match n {
            0 => Ok(tool_reply(vec![
                json!({
                    "id": "sp_bad_id",
                    "name": "conversation_spawn",
                    "arguments": json!({"profileId": "worker", "prompt": "p", "skills": ["../evil"]}).to_string()
                }),
                json!({
                    "id": "sp_unreg",
                    "name": "conversation_spawn",
                    "arguments": json!({"profileId": "worker", "prompt": "p", "skills": ["pub/missing"]}).to_string()
                }),
                json!({
                    "id": "sp_disallowed",
                    "name": "conversation_spawn",
                    "arguments": json!({"profileId": "worker", "prompt": "p", "skills": ["priv/b"]}).to_string()
                }),
                json!({
                    "id": "sp_res_unreg",
                    "name": "conversation_spawn",
                    "arguments": json!({"profileId": "worker", "conversationId": "c_res_unreg", "prompt": "p"}).to_string()
                }),
                json!({
                    "id": "sp_res_disallowed",
                    "name": "conversation_spawn",
                    "arguments": json!({"profileId": "worker", "conversationId": "c_res_dis", "prompt": "p"}).to_string()
                }),
            ])),
            _ => Ok(text_reply("done")),
        }
    });

    let mut opts = AgentServerOptions::new(
        dir.path().join("vol"),
        vec![define_profile(p_root).unwrap(), define_profile(p_worker).unwrap()],
        vec![default_provider()],
    )
    .with_skill_loader(Arc::clone(&loader));
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    opts.resolve_spawn = Some(Arc::new(|ctx| {
        Box::pin(async move {
            match ctx.child_conversation_id.as_str() {
                "c_res_unreg" => {
                    Ok(Some(SpawnResolution::new().with_skills(vec!["pub/ghost".into()])))
                }
                "c_res_dis" => {
                    Ok(Some(SpawnResolution::new().with_skills(vec!["priv/b".into()])))
                }
                _ => Ok(None),
            }
        })
    }));

    let srv = create_agent_server(opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("root")).await.unwrap();
    sess.submit("test spawn errors", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let joined = tool_receipts.lock().unwrap().join("\n");
    assert!(joined.contains("invalid-arguments"), "bad SKILL_ID in conversation_spawn -> invalid-arguments: {joined}");
    assert!(joined.contains("skill-not-registered"), "missing skill -> skill-not-registered: {joined}");
    assert!(joined.contains("skill-not-allowed"), "disallowed skill -> skill-not-allowed: {joined}");

    sess.close().await;
    srv.close().await;
    loader.close().await;
}

// ============================================================================
// 6. Round 2 Review Regressions: P1-1 stray root/SKILL.md, P2-1 watcher
//    budgets & nested references/SKILL.md, and P2-2 close() racing reload()
// ============================================================================

#[tokio::test]
async fn v0110_round2_stray_root_skill_md_max_directories_nested_skill_md_and_bound_close_race() {
    let dir = tempfile::tempdir().unwrap();

    // P1-1: Stray `root/SKILL.md` alongside `root/team/alpha/SKILL.md` MUST NOT blind watcher!
    {
        let root = dir.path().join("p1_stray_root");
        fs::create_dir_all(&root).unwrap();
        fs::write(
            root.join("SKILL.md"),
            "---\nname: stray\ndescription: Stray root\n---\nIGNORED\n",
        )
        .unwrap();
        write_skill_file(&root, "team/alpha", "alpha", "Alpha V1", "STRAY_ALPHA_V1");

        let mut opts = SkillLoaderOptions::new([root.clone()]);
        opts.watch = SkillWatchOptions::enabled()
            .with_poll_interval_ms(55)
            .with_debounce_ms(30);
        let loader = SkillLoader::new(opts).unwrap();
        assert_eq!(loader.get("team/alpha").unwrap().body, "STRAY_ALPHA_V1");

        write_skill_file(&root, "team/alpha", "alpha", "Alpha V2", "STRAY_ALPHA_V2");
        wait_until(Duration::from_secs(4), || {
            loader
                .get("team/alpha")
                .is_some_and(|s| s.body == "STRAY_ALPHA_V2")
        })
        .await;
        loader.close().await;
    }

    // P2-1(a): `max_directories = 1` with `root/alpha/SKILL.md` MUST reload on edit!
    {
        let root = dir.path().join("p2_max_dirs_1");
        write_skill_file(&root, "alpha", "alpha", "MaxDirs V1", "MAXDIRS_V1");

        let mut opts = SkillLoaderOptions::new([root.clone()]);
        opts.discover_options.max_directories = 1;
        opts.watch = SkillWatchOptions::enabled()
            .with_poll_interval_ms(55)
            .with_debounce_ms(30);
        let loader = SkillLoader::new(opts).unwrap();
        assert_eq!(loader.get("alpha").unwrap().body, "MAXDIRS_V1");

        write_skill_file(&root, "alpha", "alpha", "MaxDirs V2", "MAXDIRS_V2");
        wait_until(Duration::from_secs(4), || {
            loader
                .get("alpha")
                .is_some_and(|s| s.body == "MAXDIRS_V2")
        })
        .await;
        loader.close().await;
    }

    // P2-1(b) & (c): Editing `root/alpha/references/SKILL.md` MUST trigger watcher reload,
    // AND deeply nested empty resource subdirs stay bounded while edits still reload cleanly!
    {
        let root = dir.path().join("p2_nested_res_skill_md");
        write_skill_file(&root, "alpha", "alpha", "Nested Res", "NESTED_BODY_V1");
        let refs_dir = root.join("alpha/references");
        fs::create_dir_all(&refs_dir).unwrap();
        fs::write(refs_dir.join("SKILL.md"), "ref v1").unwrap();

        // Add 20-level deep empty resource chain alongside `references/`
        let mut deep = root.join("alpha/zz_empty");
        for i in 0..20 {
            deep = deep.join(format!("d{i:02}"));
        }
        fs::create_dir_all(&deep).unwrap();

        let mut opts = SkillLoaderOptions::new([root.clone()]);
        opts.discover_options.max_depth = 6;
        opts.discover_options.max_directories = 16;
        opts.watch = SkillWatchOptions::enabled()
            .with_poll_interval_ms(55)
            .with_debounce_ms(30);
        let loader = SkillLoader::new(opts).unwrap();
        assert!(
            loader
                .get("alpha")
                .unwrap()
                .resources
                .iter()
                .any(|r| r.path == "references/SKILL.md" && r.bytes == 6)
        );

        // Edit ONLY `references/SKILL.md` -> watcher MUST detect and update resource bytes!
        fs::write(refs_dir.join("SKILL.md"), "ref v2 updated nested SKILL.md!").unwrap();
        wait_until(Duration::from_secs(4), || {
            loader.get("alpha").is_some_and(|s| {
                s.resources
                    .iter()
                    .any(|r| r.path == "references/SKILL.md" && r.bytes == 31)
            })
        })
        .await;
        loader.close().await;
    }

    // P2-2 (end-to-end with real `AgentServer`): `loader.close().await` racing `loader.reload().await`
    // keeps loader's post-close frozen snapshot consistent with `AgentServer`!
    {
        let root = dir.path().join("p2_bound_close_race");
        write_skill_file(&root, "ops/a", "a", "Ops A V1", "OPS_V1");
        let loader = SkillLoader::new(SkillLoaderOptions::new([root.clone()])).unwrap();

        let mut p = ProfileOptions::new("main", "sys", "prov/fast");
        let mut kn = KnowledgeOptions::new();
        kn.default_skills = vec!["ops/a".into()];
        kn.allowed_skills = vec!["ops/*".into()];
        p.knowledge = Some(kn);

        let srv = create_agent_server(
            AgentServerOptions::new(
                dir.path().join("p2_vol"),
                vec![define_profile(p).unwrap()],
                vec![default_provider()],
            )
            .with_skill_loader(Arc::clone(&loader)),
        )
        .unwrap();

        write_skill_file(&root, "ops/a", "a", "Ops A V2", "OPS_V2");
        let (rel_res, _) = tokio::join!(loader.reload(), loader.close());
        // Either reload ran before close (both server & loader have V2) OR close ran before sink apply
        // (both server & loader still have V1) — NEVER split-brain!
        let srv_sha = srv.list_skills(None).unwrap()[0].sha256.clone();
        let loader_sha = loader.skills(None).unwrap()[0].sha256.clone();
        assert_eq!(
            loader_sha, srv_sha,
            "post-close frozen SkillLoader snapshot MUST match AgentServer (no split-brain); reload={rel_res:?}"
        );
        srv.close().await;
    }
}
