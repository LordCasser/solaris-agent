//! Comprehensive adversarial integration tests for Solaris Agent v0.9.0:
//! 1. Standalone `agentskills.io` parser & bounded symlink-safe disk discovery
//! 2. Volume CAS `.skill-blobs/`, `skills.json` v2, layout guards, corruption checks & `list_skills`
//! 3. KV-cache-safe `load_skill({ id })`, non-silent two-stage progressive disclosure & Turn-Start pinning
//! 4. Unified `read_artifact({ artifactRef })`, UTF-8 byte-budget paging, multi-hop handoff & `fork_session`
//! 5. Unified `resolve_spawn`, `inherit_skills: Intersect`, symmetric birth entrypoints & canonical `ActiveBinding`
//! 6. Structural `implementation_hash` v6, `SESSION_SCHEMA_VERSION = 6`, `rebind`, `rewind` & all-branch guards

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, ContentPart, ContextOptions, CreateConversationOptions,
    CreateSessionOptions, DelegationOptions, DirectiveOptions, DiscoverSkillsOptions,
    ForkSessionOptions, HumanInteractionOptions, InheritSkillsMode, KnowledgeOptions,
    MetadataOverride, ParseSkillOptions, PostEventOptions, ProfileLimits, ProfileOptions,
    RetentionPolicy, SESSION_SCHEMA_VERSION, SettleDecision, SkillDefinition,
    SkillDisclosureMode, SkillDuplicatePolicy, SkillIdStrategy, SkillResourceEntry,
    SkillResourceKind, SkillValidationMode, SpawnResolution, StorageLockScope, StorageOptions,
    TaskBoardConfig, ToolGroupUpdate, ToolOptions, ToolSchedulingOptions, UpdateSurfacePatch,
    create_agent_server, define_profile, define_tool, discover_skills, parse_skill_dir,
    parse_skill_markdown,
};
use tokio::sync::Notify;

use common::{MockProtocol, default_provider, text_reply, tool_reply};

fn two_model_provider(base_url: &str) -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "test-key"},
        "models": [
            {"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_000},
            {"id": "alt", "contextTokens": 64_000, "maxOutputTokens": 8_000},
        ],
    })
}

fn sha256_via_server(body: &str) -> String {
    let dir = tempfile::tempdir().unwrap();
    let p = define_profile(ProfileOptions::new("main", "sys", "prov/fast")).unwrap();
    let mut opts = AgentServerOptions::new(dir.path(), vec![p], vec![default_provider()]);
    opts.skills = vec![SkillDefinition::new("probe", "probe desc", body)];
    let srv = create_agent_server(opts).unwrap();
    srv.list_skills(None).unwrap()[0].sha256.clone()
}

// ============================================================================
// 1. Standalone `agentskills.io` parser, dir loader & multi-root discovery
// ============================================================================

#[tokio::test]
async fn v090_agentskills_parser_dir_and_multiroot_discovery() {
    // 1a. `parse_skill_markdown`: BOM, CRLF, block scalar with indented `---`, unquoted colons,
    //     1-level `metadata`, paren-depth `allowed-tools`, lenient vs strict, Unicode name, empty body.
    let raw_complex = concat!(
        "\u{FEFF}---\r\n",
        "name: jvm-tuner\r\n",
        "description: |\r\n",
        "  Tune JVM flags:\r\n",
        "  ---\r\n",
        "  Never truncate indented delimiter.\r\n",
        "license: Apache-2.0\r\n",
        "compatibility: Java 17+: Linux & macOS\r\n",
        "allowed-tools: Bash(git status) Read Bash(cargo test --lib)\r\n",
        "metadata:\r\n",
        "  tier: prod\r\n",
        "  owner: platform:core\r\n",
        "---\r\n",
        "# JVM Tuning\r\n",
        "Use G1GC carefully.\r\n",
    );
    let res = parse_skill_markdown(raw_complex, &ParseSkillOptions::default());
    let sk = res.skill.expect("complex valid skill must parse");
    assert!(res.diagnostics.is_empty(), "unexpected diagnostics: {:?}", res.diagnostics);
    assert_eq!(sk.name.as_deref(), Some("jvm-tuner"));
    assert!(sk.description.contains("Tune JVM flags:"));
    assert!(sk.description.contains("---"));
    assert!(sk.description.contains("Never truncate indented delimiter."));
    assert_eq!(sk.license.as_deref(), Some("Apache-2.0"));
    assert_eq!(sk.compatibility.as_deref(), Some("Java 17+: Linux & macOS"));
    assert_eq!(
        sk.allowed_tools,
        vec!["Bash(git status)", "Read", "Bash(cargo test --lib)"]
    );
    assert_eq!(sk.metadata.get("tier").map(String::as_str), Some("prod"));
    assert_eq!(
        sk.metadata.get("owner").map(String::as_str),
        Some("platform:core")
    );
    assert_eq!(sk.body, "# JVM Tuning\nUse G1GC carefully.");

    // Non-scalar metadata rejected with `invalid-metadata`
    let bad_meta = "---\nname: bad-meta\ndescription: Has nested metadata\nmetadata:\n  nested:\n    a: b\n---\nBody\n";
    let res_bm = parse_skill_markdown(bad_meta, &ParseSkillOptions::default());
    assert!(
        res_bm
            .diagnostics
            .iter()
            .any(|d| d.code == "invalid-metadata")
    );

    // Missing/blank description -> error & `skill: None` in BOTH lenient & strict
    for mode in [SkillValidationMode::Lenient, SkillValidationMode::Strict] {
        let mut o = ParseSkillOptions::default();
        o.validation = mode;
        let r_missing = parse_skill_markdown("---\nname: no-desc\n---\nBody\n", &o);
        assert!(r_missing.skill.is_none());
        assert!(r_missing.diagnostics.iter().any(|d| d.code == "missing-description"));

        let r_blank = parse_skill_markdown("---\nname: blank-desc\ndescription: \"   \"\n---\nBody\n", &o);
        assert!(r_blank.skill.is_none());
        assert!(r_blank.diagnostics.iter().any(|d| d.code == "missing-description"));
    }

    // Unicode lowercase name -> valid per agentskills.io, emits `non-ascii-skill-name` warning;
    // uppercase/invalid name (`BadName`) emits warning in lenient and fails (`skill: None`) in strict!
    let unicode_raw = "---\nname: café\ndescription: Espresso rules\n---\nBrew hot.\n";
    let r_uni_lenient = parse_skill_markdown(unicode_raw, &ParseSkillOptions::default());
    assert!(r_uni_lenient.skill.is_some());
    assert!(
        r_uni_lenient
            .diagnostics
            .iter()
            .any(|d| d.code == "non-ascii-skill-name")
    );
    let upper_raw = "---\nname: BadName\ndescription: Uppercase violates agentskills.io\n---\nBody.\n";
    let r_up_lenient = parse_skill_markdown(upper_raw, &ParseSkillOptions::default());
    assert!(r_up_lenient.skill.is_some());
    assert!(r_up_lenient.diagnostics.iter().any(|d| d.code == "invalid-skill-name"));
    let mut strict_opts = ParseSkillOptions::default();
    strict_opts.validation = SkillValidationMode::Strict;
    let r_up_strict = parse_skill_markdown(upper_raw, &strict_opts);
    assert!(r_up_strict.skill.is_none());

    // Empty body -> `empty-skill-body` diagnostic
    let empty_body_raw = "---\nname: empty-one\ndescription: Valid desc\n---\n   \n";
    let r_empty = parse_skill_markdown(empty_body_raw, &ParseSkillOptions::default());
    assert!(
        r_empty
            .diagnostics
            .iter()
            .any(|d| d.code == "empty-skill-body")
    );

    // 1b. `parse_skill_dir`: missing/file/symlink error, exact case-sensitive `SKILL.md`,
    //     resource classification + truncation without reading file contents!
    let tmp = tempfile::tempdir().unwrap();
    let missing_err = parse_skill_dir(tmp.path().join("does-not-exist"), &ParseSkillOptions::default())
        .unwrap_err();
    assert_eq!(missing_err.code, "invalid-skill");
    assert_eq!(missing_err.status, 400);

    let reg_file = tmp.path().join("plain.txt");
    fs::write(&reg_file, "hello").unwrap();
    assert_eq!(
        parse_skill_dir(&reg_file, &ParseSkillOptions::default())
            .unwrap_err()
            .code,
        "invalid-skill"
    );

    // Lowercase `skill.md` MUST fail exact `"SKILL.md"` lookup even on case-insensitive macOS APFS!
    let lower_dir = tmp.path().join("lower-case-skill");
    fs::create_dir_all(&lower_dir).unwrap();
    fs::write(
        lower_dir.join("skill.md"),
        "---\nname: lower-case-skill\ndescription: Wrong filename case\n---\nBody\n",
    )
    .unwrap();
    let r_lower = parse_skill_dir(&lower_dir, &ParseSkillOptions::default()).unwrap();
    assert!(
        r_lower.skill.is_none(),
        "lowercase skill.md MUST NOT match exact SKILL.md on APFS"
    );
    assert!(
        r_lower
            .diagnostics
            .iter()
            .any(|d| d.code == "missing-skill-md")
    );

    // Valid skill dir with resources of all 4 kinds + binary non-UTF8 script (never read!) + symlink skipped
    let rich_dir = tmp.path().join("rich-skill");
    fs::create_dir_all(rich_dir.join("scripts")).unwrap();
    fs::create_dir_all(rich_dir.join("references")).unwrap();
    fs::create_dir_all(rich_dir.join("assets")).unwrap();
    fs::create_dir_all(rich_dir.join("notes")).unwrap();
    fs::write(
        rich_dir.join("SKILL.md"),
        "---\nname: rich-skill\ndescription: Rich skill\n---\n# Rich\nBody line.\n",
    )
    .unwrap();
    // Invalid UTF-8 bytes in script to prove `parse_skill_dir` NEVER reads resource contents!
    fs::write(rich_dir.join("scripts/bin.dat"), [0xFFu8, 0xFE, 0x00, 0x80]).unwrap();
    fs::write(rich_dir.join("references/guide.md"), "Guide").unwrap();
    fs::write(rich_dir.join("assets/logo.svg"), "<svg/>").unwrap();
    fs::write(rich_dir.join("notes/extra.txt"), "Extra").unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        symlink(&rich_dir, tmp.path().join("symlink-skill-dir")).unwrap();
        assert_eq!(
            parse_skill_dir(tmp.path().join("symlink-skill-dir"), &ParseSkillOptions::default())
                .unwrap_err()
                .code,
            "invalid-skill"
        );
        symlink(&reg_file, rich_dir.join("scripts/linked.sh")).unwrap();
    }

    let r_rich = parse_skill_dir(&rich_dir, &ParseSkillOptions::default()).unwrap();
    let d_rich = r_rich.skill.expect("rich skill must parse");
    assert!(!d_rich.resources_truncated);
    assert_eq!(d_rich.resources.len(), 4);
    let by_path: BTreeMap<&str, SkillResourceKind> = d_rich
        .resources
        .iter()
        .map(|r| (r.path.as_str(), r.kind))
        .collect();
    assert_eq!(by_path.get("scripts/bin.dat"), Some(&SkillResourceKind::Script));
    assert_eq!(by_path.get("references/guide.md"), Some(&SkillResourceKind::Reference));
    assert_eq!(by_path.get("assets/logo.svg"), Some(&SkillResourceKind::Asset));
    assert_eq!(by_path.get("notes/extra.txt"), Some(&SkillResourceKind::Other));
    #[cfg(unix)]
    assert!(
        r_rich
            .diagnostics
            .iter()
            .any(|d| d.code == "symlink-skipped")
    );

    // Truncation at `max_resources_per_skill = 2`
    let mut trunc_opts = ParseSkillOptions::default();
    trunc_opts.max_resources_per_skill = 2;
    let r_trunc = parse_skill_dir(&rich_dir, &trunc_opts).unwrap();
    let d_trunc = r_trunc.skill.unwrap();
    assert!(d_trunc.resources_truncated);
    assert_eq!(d_trunc.resources.len(), 2);

    // 1c. `discover_skills`: multi-root, prefix validation, root-not-found, root-skill-ignored,
    //     ignored dirs, stop descending at SKILL.md, symlink skip, duplicate policies, host filter -> server.
    let mut bad_prefix = DiscoverSkillsOptions::default();
    bad_prefix.id_prefix = Some("../escape".into());
    assert_eq!(
        discover_skills(&[tmp.path()], &bad_prefix).unwrap_err().code,
        "invalid-skill-id"
    );

    let root_a = tmp.path().join("root_a");
    let root_b = tmp.path().join("root_b");
    let root_missing = tmp.path().join("root_missing");
    fs::create_dir_all(root_a.join("domain/jvm/scripts")).unwrap();
    fs::create_dir_all(root_a.join("domain/jvm/nested-ignored")).unwrap();
    fs::create_dir_all(root_a.join("draft-only")).unwrap();
    fs::create_dir_all(root_a.join(".git/hidden-skill")).unwrap();
    fs::create_dir_all(root_a.join("node_modules/nm-skill")).unwrap();
    fs::create_dir_all(root_b.join("domain/jvm")).unwrap();
    fs::create_dir_all(root_b.join("pdf-processing")).unwrap();
    fs::create_dir_all(root_b.join("broken-skill")).unwrap();
    fs::create_dir_all(root_b.join("empty-body")).unwrap();

    // Root-level SKILL.md -> `root-skill-ignored`
    fs::write(
        root_a.join("SKILL.md"),
        "---\nname: root-level\ndescription: Should be ignored\n---\nRoot body\n",
    )
    .unwrap();
    // Primary skill in root_a with nested child SKILL.md (must NOT be discovered!)
    fs::write(
        root_a.join("domain/jvm/SKILL.md"),
        "---\nname: jvm\ndescription: Root A JVM\nallowed-tools: Bash(jstat) Read\nmetadata:\n  tier: prod\n---\nRoot A JVM Body\n",
    )
    .unwrap();
    fs::write(root_a.join("domain/jvm/scripts/check.py"), "print('ok')").unwrap();
    fs::write(
        root_a.join("domain/jvm/nested-ignored/SKILL.md"),
        "---\nname: nested-ignored\ndescription: Must not descend\n---\nNested\n",
    )
    .unwrap();
    // Draft skill to be filtered out by host
    fs::write(
        root_a.join("draft-only/SKILL.md"),
        "---\nname: draft-only\ndescription: Draft\nmetadata:\n  tier: draft\n---\nDraft body\n",
    )
    .unwrap();
    // Ignored directories
    fs::write(
        root_a.join(".git/hidden-skill/SKILL.md"),
        "---\nname: hidden\ndescription: Ignored\n---\nHidden\n",
    )
    .unwrap();
    fs::write(
        root_a.join("node_modules/nm-skill/SKILL.md"),
        "---\nname: nm\ndescription: Ignored\n---\nNM\n",
    )
    .unwrap();
    // Duplicate in root_b + unique pdf-processing + broken + empty-body
    fs::write(
        root_b.join("domain/jvm/SKILL.md"),
        "---\nname: jvm\ndescription: Root B JVM\n---\nRoot B JVM Body\n",
    )
    .unwrap();
    fs::write(
        root_b.join("pdf-processing/SKILL.md"),
        "---\nname: pdf-processing\ndescription: Handle PDFs\n---\nPDF rules\n",
    )
    .unwrap();
    fs::write(
        root_b.join("broken-skill/SKILL.md"),
        "---\nname: broken-skill\n---\nMissing description\n",
    )
    .unwrap();
    fs::write(
        root_b.join("empty-body/SKILL.md"),
        "---\nname: empty-body\ndescription: No body\n---\n   \n",
    )
    .unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        symlink(&rich_dir, root_a.join("linked-external")).unwrap();
    }

    // FirstWins (default)
    let disc_first = discover_skills(&[&root_a, &root_b, &root_missing], &DiscoverSkillsOptions::default()).unwrap();
    assert!(disc_first.diagnostics.iter().any(|d| d.code == "root-not-found"));
    assert!(disc_first.diagnostics.iter().any(|d| d.code == "root-skill-ignored"));
    assert!(disc_first.diagnostics.iter().any(|d| d.code == "duplicate-skill-id"));
    assert!(disc_first.diagnostics.iter().any(|d| d.code == "missing-description"));
    assert!(disc_first.diagnostics.iter().any(|d| d.code == "empty-skill-body"));
    let ids_first: Vec<&str> = disc_first.skills.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(ids_first, vec!["domain/jvm", "draft-only", "pdf-processing"]);
    assert_eq!(
        disc_first
            .skills
            .iter()
            .find(|s| s.id == "domain/jvm")
            .unwrap()
            .body
            .trim(),
        "Root A JVM Body"
    );

    // LastWins + id_prefix + Name strategy
    let mut last_opts = DiscoverSkillsOptions::default();
    last_opts.on_duplicate = SkillDuplicatePolicy::LastWins;
    last_opts.id_prefix = Some("org".into());
    let disc_last = discover_skills(&[&root_a, &root_b], &last_opts).unwrap();
    assert_eq!(
        disc_last
            .skills
            .iter()
            .find(|s| s.id == "org/domain/jvm")
            .unwrap()
            .body
            .trim(),
        "Root B JVM Body"
    );

    let mut name_opts = DiscoverSkillsOptions::default();
    name_opts.id_strategy = SkillIdStrategy::Name;
    name_opts.on_duplicate = SkillDuplicatePolicy::Error;
    let disc_err = discover_skills(&[&root_a, &root_b], &name_opts).unwrap();
    assert!(
        disc_err
            .diagnostics
            .iter()
            .any(|d| d.code == "duplicate-skill-id")
    );

    // Host filters out `tier == draft`, converts via `SkillDefinition::from` (strips host paths!), injects into server
    let registered: Vec<SkillDefinition> = disc_first
        .skills
        .into_iter()
        .filter(|s| s.metadata.get("tier").map(String::as_str) != Some("draft"))
        .map(SkillDefinition::from)
        .collect();
    assert_eq!(registered.len(), 2);

    let srv_dir = tempfile::tempdir().unwrap();
    let mut p = ProfileOptions::new("main", "Sys", "prov/fast");
    let mut kn = KnowledgeOptions::new();
    kn.allowed_skills = vec!["domain/*".into(), "pdf-processing".into()];
    p.knowledge = Some(kn);
    let mut s_opts = AgentServerOptions::new(
        srv_dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.skills = registered;
    let srv = create_agent_server(s_opts).unwrap();
    let listed = srv.list_skills(Some("domain/")).unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, "domain/jvm");
    assert_eq!(listed[0].allowed_tools, vec!["Bash(jstat)", "Read"]);
    assert!(
        listed[0]
            .resources
            .iter()
            .any(|r| r.path == "scripts/check.py" && r.kind == SkillResourceKind::Script)
    );
    srv.close().await;
}

// ============================================================================
// 2. Volume CAS `.skill-blobs/`, layout guards, corruption & `list_skills`
// ============================================================================

#[tokio::test]
async fn v090_cas_skill_blobs_layout_guards_corruption_and_server_list_skills() {
    let dir = tempfile::tempdir().unwrap();

    // 2a. Storage layout `.skill-blobs` collision guards (both Volume & Session lock scopes!)
    let p_plain = define_profile(ProfileOptions::new("main", "sys", "prov/fast")).unwrap();
    for bad_sessions_dir in [".skill-blobs", ".SKILL-BLOBS", ".skill-blobs/nested"] {
        let mut opts = AgentServerOptions::new(
            dir.path().join("bad-sd"),
            vec![p_plain.clone()],
            vec![default_provider()],
        );
        opts.storage = StorageOptions::new().with_sessions_dir(bad_sessions_dir);
        let err = create_agent_server(opts).err().unwrap();
        assert_eq!(err.code, "invalid-server-config", "sessions_dir={bad_sessions_dir}");
        assert_eq!(err.status, 400);
    }
    for scope in [StorageLockScope::Volume, StorageLockScope::Session] {
        for bad_lock in [
            ".skill-blobs",
            ".SKILL-BLOBS",
            ".skill-blobs-wal",
            ".skill-blobs-journal",
            ".skill-blobs-shm",
        ] {
            let mut opts = AgentServerOptions::new(
                dir.path().join("bad-lock"),
                vec![p_plain.clone()],
                vec![default_provider()],
            );
            opts.storage = StorageOptions::new()
                .with_lock_scope(scope)
                .with_lock_file(bad_lock);
            let err = create_agent_server(opts).err().unwrap();
            assert_eq!(err.code, "invalid-server-config", "scope={scope:?} lock={bad_lock}");
            assert_eq!(err.status, 400);
        }
    }

    // 2b. `400 skill-not-registered` for unknown exact `default_skills` / `allowed_skills`,
    //     while wildcard `allowed_skills` matching 0 skills is ALLOWED.
    {
        let mut p_bad = ProfileOptions::new("main", "sys", "prov/fast");
        let mut kn = KnowledgeOptions::new();
        kn.default_skills = vec!["unregistered".into()];
        p_bad.knowledge = Some(kn);
        let opts = AgentServerOptions::new(
            dir.path().join("unreg1"),
            vec![define_profile(p_bad).unwrap()],
            vec![default_provider()],
        );
        let err = create_agent_server(opts).err().unwrap();
        assert_eq!(err.code, "skill-not-registered");
        assert_eq!(err.status, 400);
    }
    {
        let mut p_wild = ProfileOptions::new("main", "sys", "prov/fast");
        let mut kn = KnowledgeOptions::new();
        kn.allowed_skills = vec!["future-domain/*".into()];
        p_wild.knowledge = Some(kn);
        let opts = AgentServerOptions::new(
            dir.path().join("wild-ok"),
            vec![define_profile(p_wild).unwrap()],
            vec![default_provider()],
        );
        let srv = create_agent_server(opts).unwrap();
        // Zero skills matched -> `skills.json` omitted (0 bytes on disk)!
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("zero-skills".into());
        let s = srv.create_session(cs).await.unwrap();
        assert!(!dir.path().join("wild-ok/sessions/zero-skills/skills.json").exists());
        s.close().await;
        srv.close().await;
    }

    // 2c. Multi-session CAS dedup, `delete_session` preserves shared blob, `sessionsDir=""` + Session lock ignores `.skill-blobs`,
    //     and corrupt `skills.json` / missing / tampered / symlink blob -> `503 corrupt-session`.
    let cas_root = dir.path().join("cas-vol");
    let make_cas_srv = |body: &str| {
        let mut p = ProfileOptions::new("main", "sys", "prov/fast");
        let mut kn = KnowledgeOptions::new();
        kn.default_skills = vec!["shared/guide".into()];
        p.knowledge = Some(kn);
        let mut opts = AgentServerOptions::new(
            &cas_root,
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.storage = StorageOptions::new()
            .with_lock_scope(StorageLockScope::Session)
            .with_sessions_dir("");
        opts.skills = vec![SkillDefinition::new("shared/guide", "Shared guide", body)];
        opts.protocol = Some(MockProtocol::from_fn(|_| Ok(text_reply("ok"))));
        create_agent_server(opts).unwrap()
    };

    let srv1 = make_cas_srv("SHARED CAS BODY V1");
    let expected_sha = srv1.list_skills(Some("shared/")).unwrap()[0].sha256.clone();

    let mut cs1 = CreateSessionOptions::new("main");
    cs1.session_id = Some("s1".into());
    let s1 = srv1.create_session(cs1).await.unwrap();

    let mut cs2 = CreateSessionOptions::new("main");
    cs2.session_id = Some("s2".into());
    let s2 = srv1.create_session(cs2).await.unwrap();

    // Exactly 1 deduplicated blob in `<dataDir>/.skill-blobs/`
    let blobs_dir = cas_root.join(".skill-blobs");
    let blob_files: Vec<String> = fs::read_dir(&blobs_dir)
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(blob_files, vec![format!("{expected_sha}.md")]);

    // `list_sessions` under `sessionsDir = ""` MUST NOT include `.skill-blobs`!
    let mut listed_ids = srv1.list_sessions().unwrap();
    listed_ids.sort();
    assert_eq!(listed_ids, vec!["s1", "s2"]);

    // Updating skill body increments `generation` and reports `changed: true`!
    let gen_before = srv1.generation();
    let upd = srv1
        .update_surface(UpdateSurfacePatch::new().with_skills(vec![SkillDefinition::new(
            "shared/guide",
            "Shared guide",
            "SHARED CAS BODY V2",
        )]))
        .await
        .unwrap();
    assert!(upd.changed);
    assert_eq!(srv1.generation(), gen_before + 1);

    // Delete `s1`: shared V1 blob MUST NOT be deleted so `s2` still works!
    s1.close().await;
    srv1.delete_session("s1").await.unwrap();
    assert!(blobs_dir.join(format!("{expected_sha}.md")).is_file());
    s2.close().await;
    srv1.close().await;

    // Cold reopen `s2` with fresh server under `sessionsDir=""` -> succeeds cleanly!
    let srv2 = make_cas_srv("SHARED CAS BODY V1");
    let s2_reopened = srv2.open_session("s2").await.unwrap();
    s2_reopened.close().await;

    // Corrupt `skills.json` -> `503 corrupt-session`
    let s2_skills_path = cas_root.join("s2/skills.json");
    let orig_skills_bytes = fs::read(&s2_skills_path).unwrap();
    fs::write(&s2_skills_path, b"{not valid json").unwrap();
    let e_bad_json = srv2.open_session("s2").await.err().unwrap();
    assert_eq!(e_bad_json.code, "corrupt-session");
    assert_eq!(e_bad_json.status, 503);

    // Non-v2 `skills.json` -> `503 corrupt-session`
    fs::write(&s2_skills_path, r#"{"version":1,"skills":{},"profiles":{}}"#).unwrap();
    let e_v1 = srv2.open_session("s2").await.err().unwrap();
    assert_eq!(e_v1.code, "corrupt-session");
    assert_eq!(e_v1.status, 503);
    fs::write(&s2_skills_path, &orig_skills_bytes).unwrap();

    // Tampered blob bytes (`sha256` mismatch) -> `503 corrupt-session`
    let blob_path = blobs_dir.join(format!("{expected_sha}.md"));
    let orig_blob = fs::read(&blob_path).unwrap();
    fs::write(&blob_path, b"TAMPERED BYTES!!!!").unwrap();
    let e_tamper = srv2.open_session("s2").await.err().unwrap();
    assert_eq!(e_tamper.code, "corrupt-session");
    assert_eq!(e_tamper.status, 503);

    // Missing blob -> `503 corrupt-session`
    fs::remove_file(&blob_path).unwrap();
    let e_missing = srv2.open_session("s2").await.err().unwrap();
    assert_eq!(e_missing.code, "corrupt-session");
    assert_eq!(e_missing.status, 503);

    // Symlink blob -> `503 corrupt-session`
    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let decoy = dir.path().join("decoy.md");
        fs::write(&decoy, &orig_blob).unwrap();
        symlink(&decoy, &blob_path).unwrap();
        let e_sym = srv2.open_session("s2").await.err().unwrap();
        assert_eq!(e_sym.code, "corrupt-session");
        assert_eq!(e_sym.status, 503);
        fs::remove_file(&blob_path).unwrap();
    }

    fs::write(&blob_path, &orig_blob).unwrap();
    srv2.close().await;
}

// ============================================================================
// 3. KV-cache-safe `load_skill({ id })`, progressive disclosure & Turn-Start pin
// ============================================================================

#[tokio::test]
async fn v090_kv_cache_safe_load_skill_progressive_disclosure_and_turn_pinning() {
    let dir = tempfile::tempdir().unwrap();

    // 3a. Inline 20 KiB `load_skill({ id })` with `toolScheduling` + Overflow 48 KiB + huge resources truncation
    let body_20k = format!("# Medium Skill\n{}", "M".repeat(20_000));
    let body_48k = format!("BIG_HEAD_{}_BIG_TAIL", "你".repeat(16_000)); // ~48,018 UTF-8 bytes!

    let mut sk_med = SkillDefinition::new("med/skill", "Medium 20 KiB skill", &body_20k);
    sk_med.compatibility = Some("rust-2024".into());

    let mut sk_big = SkillDefinition::new("big/skill", "Large 48 KiB skill", &body_48k);
    sk_big.resources = (0..180)
        .map(|i| SkillResourceEntry {
            path: format!("references/very-long-resource-name-{i:03}-documentation.md"),
            kind: SkillResourceKind::Reference,
            bytes: 1024,
        })
        .collect();

    let sk_secret = SkillDefinition::new("secret/hidden", "Unauthorized skill", "TOP SECRET");

    // Slow tool to test Turn-Start `pinned_skill_snapshot` isolation during mid-turn refresh!
    let pin_entered = Arc::new(Notify::new());
    let pin_release = Arc::new(Notify::new());
    let pe = Arc::clone(&pin_entered);
    let pr = Arc::clone(&pin_release);
    let slow_tool = define_tool(ToolOptions::new(
        "pause_turn",
        "Pause turn",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let pe = Arc::clone(&pe);
            let pr = Arc::clone(&pr);
            Box::pin(async move {
                pe.notify_one();
                pr.notified().await;
                Ok(json!({"resumed": true}))
            })
        }),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Base instructions", "prov/fast");
    p_main.tools = vec!["pause_turn".into()];
    p_main.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(4),
        serial_tools: vec![],
    });
    let mut kn = KnowledgeOptions::new();
    kn.default_skills = vec!["pinned/one".into()];
    kn.allowed_skills = vec!["med/*".into(), "big/*".into()];
    p_main.knowledge = Some(kn);

    let sk_pinned_v1 = SkillDefinition::new("pinned/one", "Pinned V1", "PINNED_BODY_V1");
    let sk_pinned_v2 = SkillDefinition::new("pinned/one", "Pinned V2", "PINNED_BODY_V2");

    let captured_sys: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_receipts: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let overflow_ref: Arc<Mutex<Option<(String, usize)>>> = Arc::new(Mutex::new(None));
    let reconstructed_big: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));

    let cs_c = Arc::clone(&captured_sys);
    let cr_c = Arc::clone(&captured_receipts);
    let or_c = Arc::clone(&overflow_ref);
    let rb_c = Arc::clone(&reconstructed_big);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or("").to_owned();
        cs_c.lock().unwrap().push(sys);
        let tools: Vec<&str> = req["payload"]["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|t| t["name"].as_str())
            .collect();
        let non_sys = serde_json::to_string(&msgs[1..]).unwrap();

        for m in msgs.iter().filter(|m| m["role"] == "tool") {
            let cid = m["callId"].as_str().unwrap_or("").to_owned();
            let content = m["content"].as_str().unwrap_or("").to_owned();
            let mut list = cr_c.lock().unwrap();
            if !list.iter().any(|(id, _)| id == &cid) {
                list.push((cid, content));
            }
        }

        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");

        if last_user == "TURN_LOAD_SKILLS" {
            if !non_sys.contains("ls_med") {
                assert!(tools.contains(&"load_skill"));
                return Ok(tool_reply(vec![
                    json!({"id": "ls_med", "name": "load_skill", "arguments": r#"{"id":"med/skill"}"#}),
                    json!({"id": "ls_big", "name": "load_skill", "arguments": r#"{"id":"big/skill"}"#}),
                    json!({"id": "ls_unauth", "name": "load_skill", "arguments": r#"{"id":"secret/hidden"}"#}),
                    json!({"id": "ls_trav", "name": "load_skill", "arguments": r#"{"id":"../secret"}"#}),
                    json!({"id": "ls_legacy", "name": "load_skill", "arguments": r#"{"skillId":"med/skill"}"#}),
                ]));
            }
            // Check overflow receipt from `ls_big` and paginate via `read_artifact` to reconstruct full 48 KiB body!
            let big_receipt = msgs
                .iter()
                .find(|m| m["role"] == "tool" && m["callId"] == "ls_big")
                .unwrap()["content"]
                .as_str()
                .unwrap();
            let big_json: Value = serde_json::from_str(big_receipt).unwrap();
            assert!(
                big_receipt.len() <= 8192,
                "overflow skill receipt MUST be <= 8192 UTF-8 bytes, got {}",
                big_receipt.len()
            );
            assert_eq!(big_json["truncated"], json!(true));
            assert_eq!(big_json["resourcesTruncated"], json!(true));
            let art_ref = big_json["artifactRef"].as_str().unwrap().to_owned();
            assert!(art_ref.starts_with("p1."));
            let preview = big_json["preview"].as_str().unwrap();
            let next_off = big_json["nextOffset"].as_u64().unwrap() as usize;
            assert_eq!(next_off, preview.len());

            // Check if we already started reading pages
            let ra_msgs: Vec<&Value> = msgs
                .iter()
                .filter(|m| m["role"] == "tool" && m["callId"].as_str().unwrap_or("").starts_with("ra_p"))
                .collect();
            if ra_msgs.is_empty() {
                *rb_c.lock().unwrap() = preview.to_owned();
                *or_c.lock().unwrap() = Some((art_ref.clone(), next_off));
                assert!(tools.contains(&"read_artifact"));
                return Ok(tool_reply(vec![json!({
                    "id": "ra_p1",
                    "name": "read_artifact",
                    "arguments": json!({"artifactRef": art_ref, "offset": next_off, "limit": 8192}).to_string()
                })]));
            }
            let last_ra: Value =
                serde_json::from_str(ra_msgs.last().unwrap()["content"].as_str().unwrap()).unwrap();
            rb_c.lock()
                .unwrap()
                .push_str(last_ra["text"].as_str().unwrap());
            if !last_ra["done"].as_bool().unwrap() {
                let next_page = ra_msgs.len() + 1;
                let off = last_ra["nextOffset"].as_u64().unwrap();
                return Ok(tool_reply(vec![json!({
                    "id": format!("ra_p{next_page}"),
                    "name": "read_artifact",
                    "arguments": json!({"artifactRef": art_ref, "offset": off, "limit": 8192}).to_string()
                })]));
            }
            return Ok(text_reply("loaded-and-reconstructed"));
        }

        if last_user == "TURN_MID_PIN" {
            if !non_sys.contains("pt_1") {
                return Ok(tool_reply(vec![json!({
                    "id": "pt_1",
                    "name": "pause_turn",
                    "arguments": "{}"
                })]));
            }
            if !non_sys.contains("ls_mid") {
                // Mid-turn load_skill after refresh MUST still serve pinned snapshot V1!
                return Ok(tool_reply(vec![json!({
                    "id": "ls_mid",
                    "name": "load_skill",
                    "arguments": r#"{"id":"med/skill"}"#
                })]));
            }
            return Ok(text_reply("mid-pin-done"));
        }

        Ok(text_reply("plain-done"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![slow_tool];
    s_opts.skills = vec![sk_pinned_v1, sk_med.clone(), sk_big, sk_secret];
    s_opts.protocol = Some(proto);

    let srv = create_agent_server(s_opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s-skills".into());
    let sess = srv.create_session(cs).await.unwrap();

    // Run Turn 1: inline 20 KiB + overflow 48 KiB + error checks
    sess.submit("TURN_LOAD_SKILLS", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("loaded-and-reconstructed")
    );

    // Verify byte-identical `system[0]` across EVERY step of Turn 1 (zero KV cache invalidation!)
    {
        let sys_list = captured_sys.lock().unwrap();
        assert!(sys_list.len() >= 3);
        for s in sys_list.iter() {
            assert_eq!(s, &sys_list[0], "system[0] MUST remain byte-identical across load_skill steps!");
        }
        assert!(sys_list[0].contains("PINNED_BODY_V1"));
        assert!(!sys_list[0].contains("Medium Skill"));
    }
    // Verify `activeBinding.loadedSkills` was NOT mutated by `load_skill`!
    let rec = sess.conversation("main").unwrap().record().unwrap();
    assert_eq!(rec["activeBinding"]["loadedSkills"], json!(["pinned/one"]));

    // Verify inline 20 KiB receipt contained full body & metadata
    {
        let receipts = captured_receipts.lock().unwrap();
        let med_raw = &receipts.iter().find(|(id, _)| id == "ls_med").unwrap().1;
        let med_json: Value = serde_json::from_str(med_raw).unwrap();
        assert_eq!(med_json["id"], json!("med/skill"));
        assert_eq!(med_json["content"], json!(body_20k));
        assert_eq!(med_json["compatibility"], json!("rust-2024"));

        // Verify error codes on unauthorized, traversal, and legacy `skillId`
        let unauth_json: Value =
            serde_json::from_str(&receipts.iter().find(|(id, _)| id == "ls_unauth").unwrap().1)
                .unwrap();
        assert_eq!(unauth_json["error"]["code"], json!("skill-not-found"));
        let trav_json: Value =
            serde_json::from_str(&receipts.iter().find(|(id, _)| id == "ls_trav").unwrap().1)
                .unwrap();
        assert_eq!(trav_json["error"]["code"], json!("invalid-arguments"));
        let leg_json: Value =
            serde_json::from_str(&receipts.iter().find(|(id, _)| id == "ls_legacy").unwrap().1)
                .unwrap();
        assert_eq!(leg_json["error"]["code"], json!("invalid-arguments"));
    }

    // Verify 48 KiB overflow skill reconstructed byte-for-byte via `preview + read_artifact`!
    assert_eq!(*reconstructed_big.lock().unwrap(), body_48k);

    // Verify journal does NOT bloat `call.schedule.content` with 20 KiB body (no corrupt-session on reopen!)
    let journal_raw = fs::read_to_string(dir.path().join("sessions/s-skills/journal.jsonl")).unwrap();
    for line in journal_raw.lines() {
        let entry: Value = serde_json::from_str(line).unwrap();
        if let Some(changes) = entry["changes"].as_array() {
            for ch in changes {
                if ch["id"].as_str().unwrap_or("").starts_with("call:")
                    && ch["value"]["name"] == "load_skill"
                    && let Some(sched) = ch["value"].get("schedule").and_then(Value::as_object)
                {
                    assert!(
                        sched.get("content").is_none(),
                        "20 KiB inline load_skill receipt MUST NOT write call.schedule.content!"
                    );
                }
            }
        }
    }

    // 3b. Turn-Start `pinned_skill_snapshot` isolation during mid-turn `update_surface(refresh_open_session_skills: true)`!
    captured_sys.lock().unwrap().clear();
    sess.submit("TURN_MID_PIN", None, None).await.unwrap();
    pin_entered.notified().await;
    let sk_med_v2 = SkillDefinition::new("med/skill", "Medium V2", "MED_BODY_V2_REFRESHED");
    srv.update_surface(
        UpdateSurfacePatch::new()
            .with_skills(vec![
                sk_pinned_v2,
                sk_med_v2,
                SkillDefinition::new("big/skill", "Big", "BIG_V2"),
                SkillDefinition::new("secret/hidden", "Sec", "SEC"),
            ])
            .with_refresh_open_session_skills(true),
    )
    .await
    .unwrap();
    pin_release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // All steps of `TURN_MID_PIN` MUST still see V1 (both Layer 3 & `load_skill`)!
    {
        let sys_list = captured_sys.lock().unwrap();
        assert_eq!(sys_list.len(), 3);
        for s in sys_list.iter() {
            assert!(s.contains("PINNED_BODY_V1"));
            assert!(!s.contains("PINNED_BODY_V2"));
        }
        let receipts = captured_receipts.lock().unwrap();
        let mid_raw = &receipts.iter().find(|(id, _)| id == "ls_mid").unwrap().1;
        assert!(mid_raw.contains("Medium Skill"));
        assert!(!mid_raw.contains("MED_BODY_V2_REFRESHED"));
    }

    // Next turn picks up V2 cleanly!
    captured_sys.lock().unwrap().clear();
    sess.submit("TURN_POST_REFRESH", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(captured_sys.lock().unwrap()[0].contains("PINNED_BODY_V2"));

    sess.close().await;
    srv.close().await;

    // 3c. Non-silent two-stage progressive disclosure (`Auto` budget overflow, `SearchOnly`, `Inline` unlimited, `search_skills`)
    let dir2 = tempfile::tempdir().unwrap();
    let mut many_skills = vec![
        SkillDefinition::new("pinned-flat", "Already pinned flat", "PINNED"),
        SkillDefinition::new("flat-a", "Flat alpha helper", "FLAT_A"),
        SkillDefinition::new("domain/alpha", "Domain alpha JVM guide", "DOM_A"),
        SkillDefinition::new("domain/beta", "Domain beta SQL guide", "DOM_B"),
    ];
    for i in 0..60 {
        many_skills.push(SkillDefinition::new(
            format!("bulk/item-{i:02}"),
            format!("Bulk catalog entry number {i} for query match"),
            format!("BULK BODY {i}"),
        ));
    }

    let mut p_auto_ovf = ProfileOptions::new("auto_ovf", "Auto overflow", "prov/fast");
    let mut kn1 = KnowledgeOptions::new();
    kn1.default_skills = vec!["pinned-flat".into()];
    kn1.allowed_skills = vec!["*".into()];
    kn1.disclosure = SkillDisclosureMode::Auto;
    kn1.catalog_budget_tokens = Some(10); // Force search fallback!
    p_auto_ovf.knowledge = Some(kn1);

    let mut p_search_only = ProfileOptions::new("search_only", "Search only", "prov/fast");
    let mut kn2 = KnowledgeOptions::new();
    kn2.allowed_skills = vec!["domain/*".into(), "flat-a".into()];
    kn2.disclosure = SkillDisclosureMode::SearchOnly;
    p_search_only.knowledge = Some(kn2);

    let mut p_inline_unlim = ProfileOptions::new("inline_unlim", "Inline unlimited", "prov/fast");
    let mut kn3 = KnowledgeOptions::new();
    kn3.allowed_skills = vec!["*".into()];
    kn3.disclosure = SkillDisclosureMode::Inline;
    kn3.catalog_budget_tokens = None; // Unlimited
    p_inline_unlim.knowledge = Some(kn3);

    let disc_sys: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let disc_tools: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let search_results: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let ds_c = Arc::clone(&disc_sys);
    let dt_c = Arc::clone(&disc_tools);
    let sr_c = Arc::clone(&search_results);

    let proto2 = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or("").to_owned();
        let tools: Vec<String> = req["payload"]["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|t| t["name"].as_str().map(str::to_owned))
            .collect();
        ds_c.lock().unwrap().push(sys);
        dt_c.lock().unwrap().push(tools);

        for m in msgs.iter().filter(|m| m["role"] == "tool") {
            let cid = m["callId"].as_str().unwrap_or("").to_owned();
            let v: Value = serde_json::from_str(m["content"].as_str().unwrap_or("{}")).unwrap();
            let mut list = sr_c.lock().unwrap();
            if !list.iter().any(|(id, _)| id == &cid) {
                list.push((cid, v));
            }
        }

        let non_sys = serde_json::to_string(&msgs[1..]).unwrap();
        if non_sys.contains("RUN_SEARCH") && !non_sys.contains("ss_bulk") {
            return Ok(tool_reply(vec![
                // limit > 50 clamped to 50
                json!({"id": "ss_bulk", "name": "search_skills", "arguments": r#"{"query":"Bulk","prefix":"bulk/","limit":99}"#}),
                // Already-pinned skill MUST NOT appear in on-demand search!
                json!({"id": "ss_pinned", "name": "search_skills", "arguments": r#"{"query":"pinned"}"#}),
                // Blank query rejected (`400 invalid-arguments`)
                json!({"id": "ss_blank", "name": "search_skills", "arguments": r#"{"query":"   "}"#}),
                // Invalid prefix rejected (`400 invalid-arguments`)
                json!({"id": "ss_badpfx", "name": "search_skills", "arguments": r#"{"query":"Bulk","prefix":"../bad"}"#}),
            ]));
        }
        Ok(text_reply("ok"))
    });

    let mut opts2 = AgentServerOptions::new(
        dir2.path(),
        vec![
            define_profile(p_auto_ovf).unwrap(),
            define_profile(p_search_only).unwrap(),
            define_profile(p_inline_unlim).unwrap(),
        ],
        vec![default_provider()],
    );
    opts2.skills = many_skills;
    opts2.protocol = Some(proto2);
    let srv2 = create_agent_server(opts2).unwrap();

    // Auto overflow: `<available_skills mode="search" total="63">` with namespace counts (`bulk/*`, `domain/*`, `(root)`) & BOTH tools mounted!
    let s_auto = srv2.create_session(CreateSessionOptions::new("auto_ovf")).await.unwrap();
    s_auto.submit("RUN_SEARCH", None, None).await.unwrap();
    s_auto.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    {
        let sys0 = &disc_sys.lock().unwrap()[0];
        let tools0 = &disc_tools.lock().unwrap()[0];
        assert!(sys0.contains(r#"<available_skills mode="search" total="63">"#), "got sys0={sys0}");
        assert!(sys0.contains("bulk/* (60)"));
        assert!(sys0.contains("domain/* (2)"));
        assert!(sys0.contains("(root) (1)"));
        assert!(tools0.contains(&"search_skills".to_owned()));
        assert!(tools0.contains(&"load_skill".to_owned()));

        let sres = search_results.lock().unwrap();
        let bulk_r = &sres.iter().find(|(id, _)| id == "ss_bulk").unwrap().1;
        assert_eq!(bulk_r["query"], json!("Bulk"));
        assert_eq!(bulk_r["prefix"], json!("bulk/"));
        assert_eq!(bulk_r["matches"].as_array().unwrap().len(), 50, "limit > 50 MUST clamp to 50");
        assert_eq!(bulk_r["totalMatched"], json!(60));

        let pinned_r = &sres.iter().find(|(id, _)| id == "ss_pinned").unwrap().1;
        assert_eq!(pinned_r["matches"].as_array().unwrap().len(), 0, "already pinned skill excluded from on-demand search");

        let blank_r = &sres.iter().find(|(id, _)| id == "ss_blank").unwrap().1;
        assert_eq!(blank_r["error"]["code"], json!("invalid-arguments"));

        let badpfx_r = &sres.iter().find(|(id, _)| id == "ss_badpfx").unwrap().1;
        assert_eq!(badpfx_r["error"]["code"], json!("invalid-arguments"));
    }
    s_auto.close().await;

    // SearchOnly: always search mode even with only 3 skills
    disc_sys.lock().unwrap().clear();
    disc_tools.lock().unwrap().clear();
    let s_so = srv2.create_session(CreateSessionOptions::new("search_only")).await.unwrap();
    s_so.submit("hi", None, None).await.unwrap();
    s_so.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(disc_sys.lock().unwrap()[0].contains(r#"<available_skills mode="search" total="3">"#));
    assert!(disc_tools.lock().unwrap()[0].contains(&"search_skills".to_owned()));
    assert!(disc_tools.lock().unwrap()[0].contains(&"load_skill".to_owned()));
    s_so.close().await;

    // Inline unlimited: forces full inline catalog, `search_skills` NOT mounted!
    disc_sys.lock().unwrap().clear();
    disc_tools.lock().unwrap().clear();
    let s_in = srv2.create_session(CreateSessionOptions::new("inline_unlim")).await.unwrap();
    s_in.submit("hi", None, None).await.unwrap();
    s_in.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(disc_sys.lock().unwrap()[0].contains("<available_skills>"));
    assert!(disc_sys.lock().unwrap()[0].contains("bulk/item-59"));
    assert!(!disc_tools.lock().unwrap()[0].contains(&"search_skills".to_owned()));
    assert!(disc_tools.lock().unwrap()[0].contains(&"load_skill".to_owned()));
    s_in.close().await;
    srv2.close().await;
}

// ============================================================================
// 4. Unified `read_artifact`, UTF-8 byte-budget paging, multi-hop & `fork_session`
// ============================================================================

#[tokio::test]
async fn v090_unified_read_artifact_projection_multihop_and_fork() {
    let dir = tempfile::tempdir().unwrap();

    // High-escape + multibyte CJK/emoji string > 16 KiB to stress JSON-escaped UTF-8 <= 8192 byte cap!
    let tricky_chunk = "\"\\\n\u{0000}你好世界🚀";
    let full_text = tricky_chunk.repeat(800); // > 16 KiB raw, > 24 KiB JSON-escaped!
    let full_text_c = full_text.clone();

    let emit_tricky = define_tool(ToolOptions::new(
        "emit_tricky",
        "Emit high-escape multibyte text",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let t = full_text_c.clone();
            Box::pin(async move { Ok(json!(t)) })
        }),
    ))
    .unwrap();

    // Multi-part tool (`to_model_parts`) joining multiple text segments with `\n` and preserving images
    let mut parts_opts = ToolOptions::new(
        "multi_parts",
        "Produce text+image parts",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    );
    parts_opts.to_model_parts = Some(Arc::new(|_| {
        vec![
            ContentPart::text("LINE_A"),
            ContentPart::image(
                "image/png",
                "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=",
            ),
            ContentPart::text("LINE_B"),
        ]
    }));
    let multi_parts = define_tool(parts_opts).unwrap();

    let mut p_root = ProfileOptions::new("root", "Root", "prov/fast");
    p_root.tools = vec!["emit_tricky".into(), "multi_parts".into()];
    p_root.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["hop".into()],
        max_depth: 2,
        max_active_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });
    let mut p_hop = ProfileOptions::new("hop", "Hop", "prov/fast");
    p_hop.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["hop".into()],
        max_depth: 1,
        max_active_children: 2,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let p1_slot: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let call_ref_slot: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let paged_text: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let saw_parts_msg: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let edge_receipts: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));

    let p1_c = Arc::clone(&p1_slot);
    let cr_c = Arc::clone(&call_ref_slot);
    let pt_c = Arc::clone(&paged_text);
    let sp_c = Arc::clone(&saw_parts_msg);
    let er_c = Arc::clone(&edge_receipts);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let tools: Vec<&str> = req["payload"]["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|t| t["name"].as_str())
            .collect();
        let non_sys = serde_json::to_string(&msgs[1..]).unwrap();

        for m in msgs.iter().filter(|m| m["role"] == "tool") {
            let cid = m["callId"].as_str().unwrap_or("");
            if cid == "mp1" && sp_c.lock().unwrap().is_none() {
                *sp_c.lock().unwrap() = Some(m.clone());
            }
            if cid.starts_with("edge_") {
                let raw = m["content"].as_str().unwrap_or("{}");
                assert!(raw.len() <= 8192, "read_artifact JSON page MUST be <= 8192 bytes");
                let v: Value = serde_json::from_str(raw).unwrap();
                let mut list = er_c.lock().unwrap();
                if !list.iter().any(|(id, _)| id == cid) {
                    list.push((cid.to_owned(), v));
                }
            }
        }

        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");

        if last_user == "DO_PRODUCE" {
            if !non_sys.contains("et1") {
                return Ok(tool_reply(vec![
                    json!({"id": "et1", "name": "emit_tricky", "arguments": "{}"}),
                    json!({"id": "mp1", "name": "multi_parts", "arguments": "{}"}),
                ]));
            }
            return Ok(text_reply("produced"));
        }

        if last_user == "DO_PAGINATE" {
            assert!(tools.contains(&"read_artifact"));
            let art_ref = p1_c.lock().unwrap().clone();
            let ra_pages: Vec<&Value> = msgs
                .iter()
                .filter(|m| m["role"] == "tool" && m["callId"].as_str().unwrap_or("").starts_with("pg_"))
                .collect();
            if ra_pages.is_empty() {
                // Start from offset 0 with limit=99999 (clamped to 8192) AND test edge cases in parallel!
                return Ok(tool_reply(vec![
                    json!({"id": "pg_0", "name": "read_artifact", "arguments": json!({"artifactRef": art_ref, "offset": 0, "limit": 99_999}).to_string()}),
                    // limit=1 on 4-byte emoji / multibyte char (offset at emoji inside first chunk)
                    json!({"id": "edge_lim1", "name": "read_artifact", "arguments": json!({"artifactRef": art_ref, "offset": 4, "limit": 1}).to_string()}),
                    // legacy `callRef` param -> 400 invalid-arguments
                    json!({"id": "edge_legacy", "name": "read_artifact", "arguments": json!({"callRef": art_ref, "offset": 0, "limit": 64}).to_string()}),
                    // unreachable artifactRef -> 404 artifact-not-found
                    json!({"id": "edge_unreach", "name": "read_artifact", "arguments": json!({"artifactRef": format!("p1.{}", "a".repeat(64)), "offset": 0, "limit": 64}).to_string()}),
                    // offset > totalBytes -> 400 invalid-arguments
                    json!({"id": "edge_oob", "name": "read_artifact", "arguments": json!({"artifactRef": art_ref, "offset": 999_999, "limit": 64}).to_string()}),
                ]));
            }
            // If we already ran `edge_eof`, we are completely done (don't re-push last page!).
            if non_sys.contains("edge_eof") {
                return Ok(text_reply("paginated-all"));
            }
            let last_raw = ra_pages.last().unwrap()["content"].as_str().unwrap();
            assert!(
                last_raw.len() <= 8192,
                "EVERY read_artifact JSON page MUST be <= 8192 UTF-8 bytes (got {})",
                last_raw.len()
            );
            let last_json: Value = serde_json::from_str(last_raw).unwrap();
            pt_c.lock()
                .unwrap()
                .push_str(last_json["text"].as_str().unwrap());
            if !last_json["done"].as_bool().unwrap() {
                let next_idx = ra_pages.len();
                let next_off = last_json["nextOffset"].as_u64().unwrap();
                return Ok(tool_reply(vec![json!({
                    "id": format!("pg_{next_idx}"),
                    "name": "read_artifact",
                    "arguments": json!({"artifactRef": art_ref, "offset": next_off, "limit": 99_999}).to_string()
                })]));
            }
            // Test exact EOF (`offset == totalBytes`)
            let total = last_json["totalBytes"].as_u64().unwrap();
            return Ok(tool_reply(vec![json!({
                "id": "edge_eof",
                "name": "read_artifact",
                "arguments": json!({"artifactRef": art_ref, "offset": total, "limit": 64}).to_string()
            })]));
        }

        if last_user == "SEND_BARE_UUID" && !non_sys.contains("sb1") {
            let bare = cr_c.lock().unwrap().clone();
            return Ok(tool_reply(vec![json!({
                "id": "sb1",
                "name": "conversation_send",
                "arguments": json!({"targetId": "c1", "content": "bad", "autoWake": false, "artifactRefs": [bare]}).to_string()
            })]));
        }

        if last_user == "HANDOFF_TO_C1" && !non_sys.contains("h1") {
            let art = p1_c.lock().unwrap().clone();
            return Ok(tool_reply(vec![json!({
                "id": "h1",
                "name": "conversation_send",
                "arguments": json!({"targetId": "c1", "content": "pass to c1", "autoWake": false, "artifactRefs": [art]}).to_string()
            })]));
        }

        if last_user == "FORWARD_TO_C2" && !non_sys.contains("h2") {
            let art = p1_c.lock().unwrap().clone();
            return Ok(tool_reply(vec![json!({
                "id": "h2",
                "name": "conversation_send",
                "arguments": json!({"targetId": "c2", "content": "pass to c2", "autoWake": false, "artifactRefs": [art]}).to_string()
            })]));
        }

        if last_user == "READ_ON_C2" {
            assert!(tools.contains(&"read_artifact"), "c2 MUST mount read_artifact after multi-hop handoff!");
            let c2_reads = msgs
                .iter()
                .filter(|m| m["role"] == "tool" && m["callId"].as_str().unwrap_or("").starts_with("c2_ra"))
                .count();
            let user_reads = msgs
                .iter()
                .filter(|m| m["role"] == "user" && m["content"] == "READ_ON_C2")
                .count();
            if c2_reads < user_reads {
                let art = p1_c.lock().unwrap().clone();
                return Ok(tool_reply(vec![json!({
                    "id": format!("c2_ra_{user_reads}"),
                    "name": "read_artifact",
                    "arguments": json!({"artifactRef": art, "offset": 0, "limit": 64}).to_string()
                })]));
            }
        }

        Ok(text_reply("done"))
    });

    let mut mm_prov = default_provider();
    mm_prov["models"][0]["inputModalities"] = json!(["text", "image"]);
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_root).unwrap(), define_profile(p_hop).unwrap()],
        vec![mm_prov],
    );
    s_opts.registered_tools = vec![emit_tricky, multi_parts];
    s_opts.protocol = Some(proto);
    let srv = create_agent_server(s_opts).unwrap();
    let mut cs = CreateSessionOptions::new("root");
    cs.session_id = Some("s-art".into());
    let sess = srv.create_session(cs).await.unwrap();

    // 4a. Produce tricky artifact + verify `to_model_parts` text `\n` join preserving image
    sess.submit("DO_PRODUCE", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    let et_fact = facts.iter().find(|f| f["name"] == "emit_tricky").unwrap();
    let p1_ref = et_fact["continuation"]["p1"].as_str().unwrap().to_owned();
    let p1_digest = et_fact["continuation"]["digest"].as_str().unwrap().to_owned();
    let et_call_ref = et_fact["callRef"].as_str().unwrap().to_owned();
    assert!(p1_ref.starts_with("p1."));
    *p1_slot.lock().unwrap() = p1_ref.clone();
    *call_ref_slot.lock().unwrap() = et_call_ref;

    let parts_msg = saw_parts_msg.lock().unwrap().clone().unwrap();
    let parts_arr = parts_msg["parts"].as_array().unwrap();
    assert!(parts_arr.iter().any(|p| p["type"] == "image"));
    assert_eq!(parts_msg["content"], json!("LINE_A\nLINE_B"));

    // 4b. Paginate ALL of `emit_tricky` and verify byte-for-byte equality + edge cases + terminal bypass!
    sess.submit("DO_PAGINATE", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    // `emit_tricky` returned JSON string `full_text`, so display projection is `full_text` itself!
    assert_eq!(*paged_text.lock().unwrap(), full_text);

    // Terminal bypass: ZERO `read_artifact` facts have `continuation`!
    for f in sess.tool_facts(Some("main"), None, None, 0).unwrap() {
        if f["name"] == "read_artifact" {
            assert!(
                f.get("continuation").is_none() || f["continuation"].is_null(),
                "read_artifact MUST bypass secondary continuation artifact!"
            );
        }
    }

    {
        let edges = edge_receipts.lock().unwrap();
        let lim1 = &edges.iter().find(|(id, _)| id == "edge_lim1").unwrap().1;
        assert!(
            lim1["nextOffset"].as_u64().unwrap() > 4,
            "limit=1 on multibyte char MUST advance at least 1 complete UTF-8 code point"
        );
        assert_eq!(
            edges.iter().find(|(id, _)| id == "edge_legacy").unwrap().1["error"]["code"],
            json!("invalid-arguments")
        );
        assert_eq!(
            edges.iter().find(|(id, _)| id == "edge_unreach").unwrap().1["error"]["code"],
            json!("artifact-not-found")
        );
        assert_eq!(
            edges.iter().find(|(id, _)| id == "edge_oob").unwrap().1["error"]["code"],
            json!("invalid-arguments")
        );
        let eof = &edges.iter().find(|(id, _)| id == "edge_eof").unwrap().1;
        assert_eq!(eof["text"], json!(""));
        assert_eq!(eof["done"], json!(true));
    }

    // 4c. Multi-hop cross-conversation handoff (`main -> c1 -> c2`) + bare UUID rejected (`400 invalid-input`)
    let mut c1_o = CreateConversationOptions::new("hop");
    c1_o.parent_id = Some("main".into());
    c1_o.conversation_id = Some("c1".into());
    let c1 = sess.conversations().create(c1_o).await.unwrap();

    let mut c2_o = CreateConversationOptions::new("hop");
    c2_o.parent_id = Some("c1".into());
    c2_o.conversation_id = Some("c2".into());
    let c2 = sess.conversations().create(c2_o).await.unwrap();

    sess.submit("SEND_BARE_UUID", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let sb_fact = sess
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["name"] == "conversation_send" && f["status"] == "failed")
        .unwrap();
    assert_eq!(sb_fact["error"]["code"], json!("invalid-input"));

    sess.submit("HANDOFF_TO_C1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    c1.submit("FORWARD_TO_C2", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    c2.submit("READ_ON_C2", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let c2_ra = sess
        .tool_facts(Some("c2"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["name"] == "read_artifact")
        .unwrap();
    assert_eq!(c2_ra["status"], json!("succeeded"));
    let c2_val = sess
        .tool_value(c2_ra["callRef"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert!(c2_val["text"].as_str().unwrap().contains("你好世界🚀"));

    // 4d. `fork_session`: preserves `p1.` literal match; missing `continuation.digest + ".json"` -> `503 artifact-unavailable`!
    sess.close().await;
    let forked = srv
        .fork_session(
            "s-art",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("s-art-fork".into()),
                metadata: None,
            },
        )
        .await
        .unwrap();
    forked
        .conversation("c2")
        .unwrap()
        .submit("READ_ON_C2", None)
        .await
        .unwrap();
    forked.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let f_c2_ra = forked
        .tool_facts(Some("c2"), None, None, 0)
        .unwrap()
        .into_iter()
        .filter(|f| f["name"] == "read_artifact")
        .last()
        .unwrap();
    assert_eq!(f_c2_ra["status"], json!("succeeded"));

    // Corrupt/delete the projection blob on `s-art-fork` -> `read_artifact` returns `503 artifact-unavailable`!
    let fork_p1_path = dir
        .path()
        .join("sessions/s-art-fork/artifacts")
        .join(format!("{p1_digest}.json"));
    assert!(fork_p1_path.is_file());
    fs::remove_file(&fork_p1_path).unwrap();
    forked
        .conversation("c2")
        .unwrap()
        .submit("READ_ON_C2", None)
        .await
        .unwrap();
    forked.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let f_c2_missing = forked
        .tool_facts(Some("c2"), None, None, 0)
        .unwrap()
        .into_iter()
        .filter(|f| f["name"] == "read_artifact")
        .last()
        .unwrap();
    assert_eq!(f_c2_missing["status"], json!("failed"));
    assert_eq!(f_c2_missing["error"]["code"], json!("artifact-unavailable"));
    forked.close().await;

    // Delete `continuation.digest + ".json"` on source `s-art` -> `fork_session` fails `503 artifact-unavailable`!
    let src_p1_path = dir
        .path()
        .join("sessions/s-art/artifacts")
        .join(format!("{p1_digest}.json"));
    fs::remove_file(&src_p1_path).unwrap();
    let fork_err = srv
        .fork_session(
            "s-art",
            ForkSessionOptions {
                point_id: None,
                new_session_id: Some("s-art-broken-fork".into()),
                metadata: None,
            },
        )
        .await
        .err()
        .unwrap();
    assert_eq!(fork_err.code, "artifact-unavailable");
    assert_eq!(fork_err.status, 503);

    srv.close().await;
}

// ============================================================================
// 5. Unified `resolve_spawn`, `inherit_skills`, symmetric birth & `ActiveBinding`
// ============================================================================

#[tokio::test]
async fn v090_unified_resolve_spawn_inherit_skills_symmetric_birth_and_active_binding() {
    let dir = tempfile::tempdir().unwrap();

    let skills_v1 = vec![
        SkillDefinition::new("a", "Skill A", "BODY_A"),
        SkillDefinition::new("b", "Skill B", "BODY_B"),
        SkillDefinition::new("c", "Skill C", "BODY_C"),
        SkillDefinition::new("d", "Skill D", "BODY_D"),
    ];

    let mut p_root = ProfileOptions::new("root", "ROOT_BASE_V1", "prov/fast");
    p_root.instruction_presets.insert("strict".into(), "ROOT_STRICT_V1".into());
    let mut kn_root = KnowledgeOptions::new();
    kn_root.default_skills = vec!["a".into(), "b".into()];
    p_root.knowledge = Some(kn_root);
    p_root.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 2,
        max_active_children: 8,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        inherit_skills: InheritSkillsMode::Intersect,
    });

    let mut p_worker = ProfileOptions::new("worker", "WORKER_BASE", "prov/fast");
    p_worker.instruction_presets.insert("focused".into(), "WORKER_FOCUSED".into());
    p_worker.task_board = Some(TaskBoardConfig::enabled());
    let mut kn_w = KnowledgeOptions::new();
    kn_w.default_skills = vec!["c".into()];
    kn_w.allowed_skills = vec!["b".into(), "c".into(), "d".into()];
    p_worker.knowledge = Some(kn_w);

    let hook_calls = Arc::new(AtomicUsize::new(0));
    let srv_holder: Arc<Mutex<Option<Arc<solaris_agent::AgentServer>>>> = Arc::new(Mutex::new(None));
    let cancel_entered = Arc::new(Notify::new());
    let cancel_release = Arc::new(Notify::new());

    let hc_c = Arc::clone(&hook_calls);
    let sh_c = Arc::clone(&srv_holder);
    let ce_c = Arc::clone(&cancel_entered);
    let cr_c = Arc::clone(&cancel_release);

    let captured_sys_by_cid: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let csys_c = Arc::clone(&captured_sys_by_cid);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or("").to_owned();
        let last = msgs.last().unwrap()["content"].as_str().unwrap_or("");
        csys_c.lock().unwrap().push((last.to_owned(), sys));

        let non_sys = serde_json::to_string(&msgs[1..]).unwrap();
        if non_sys.contains("SPAWN_INTERSECT_DEFAULT") && !non_sys.contains("sp_def") {
            return Ok(tool_reply(vec![json!({
                "id": "sp_def",
                "name": "conversation_spawn",
                "arguments": r#"{"profileId":"worker","conversationId":"c_def"}"#
            })]));
        }
        if non_sys.contains("SPAWN_MODEL_SKILLS_AND_GUARDS") && !non_sys.contains("sp_empty") {
            return Ok(tool_reply(vec![
                // Valid explicit `skills: []`
                json!({"id": "sp_empty", "name": "conversation_spawn", "arguments": r#"{"profileId":"worker","conversationId":"c_empty","skills":[]}"#}),
                // Disallowed skill `"d"` (allowed by worker, NOT visible to parent) -> 400 skill-not-allowed BEFORE hook!
                json!({"id": "sp_bad_sk", "name": "conversation_spawn", "arguments": r#"{"profileId":"worker","conversationId":"c_bad_sk","skills":["d"]}"#}),
                // Forbidden `metadata` -> 400 invalid-arguments BEFORE hook!
                json!({"id": "sp_bad_meta", "name": "conversation_spawn", "arguments": r#"{"profileId":"worker","conversationId":"c_bad_meta","metadata":{"x":1}}"#}),
            ]));
        }
        if non_sys.contains("SPAWN_HOOK_FULL") && !non_sys.contains("sp_full") {
            return Ok(tool_reply(vec![json!({
                "id": "sp_full",
                "name": "conversation_spawn",
                "arguments": r#"{"profileId":"worker","conversationId":"c_full"}"#
            })]));
        }
        if non_sys.contains("SPAWN_LIVE_SURFACE_UPDATE") && !non_sys.contains("sp_hot") {
            return Ok(tool_reply(vec![json!({
                "id": "sp_hot",
                "name": "conversation_spawn",
                "arguments": r#"{"profileId":"worker","conversationId":"c_hot"}"#
            })]));
        }
        if non_sys.contains("SPAWN_BAD_RESOLUTION") && !non_sys.contains("sp_badres") {
            return Ok(tool_reply(vec![json!({
                "id": "sp_badres",
                "name": "conversation_spawn",
                "arguments": r#"{"profileId":"worker","conversationId":"c_badres"}"#
            })]));
        }
        if non_sys.contains("SPAWN_CANCEL_RACE") && !non_sys.contains("sp_cancel") {
            return Ok(tool_reply(vec![json!({
                "id": "sp_cancel",
                "name": "conversation_spawn",
                "arguments": r#"{"profileId":"worker","conversationId":"c_cancel"}"#
            })]));
        }
        Ok(text_reply("ok"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_root.clone()).unwrap(), define_profile(p_worker.clone()).unwrap()],
        vec![default_provider()],
    );
    s_opts.skills = skills_v1.clone();
    s_opts.protocol = Some(proto);
    s_opts.resolve_spawn = Some(Arc::new(move |ctx| {
        let hc = Arc::clone(&hc_c);
        let sh = Arc::clone(&sh_c);
        let ce = Arc::clone(&ce_c);
        let cr = Arc::clone(&cr_c);
        Box::pin(async move {
            hc.fetch_add(1, Ordering::SeqCst);
            match ctx.child_conversation_id.as_str() {
                "c_def" => {
                    // Verify context snapshot fields & return `Ok(None)` -> all defaults!
                    assert_eq!(ctx.parent_pinned_skills, vec!["a", "b"]);
                    assert_eq!(ctx.parent_instruction_preset.as_deref(), Some("strict"));
                    Ok(None)
                }
                "c_empty" => {
                    // Model passed `skills: []` (additive no-op); host authoritatively strips default_skills via `with_skills(vec![])`!
                    assert_eq!(ctx.requested_skills, Some(vec![]));
                    Ok(Some(
                        SpawnResolution::new()
                            .clear_metadata()
                            .with_skills(vec![]),
                    ))
                }
                "c_full" => {
                    let mut r = SpawnResolution::new()
                        .with_metadata(json!({"role": "specialist"}))
                        .with_skills(vec!["d".into()])
                        .with_instruction_preset("focused")
                        .with_initial_tasks(vec![json!({"id": "t1", "title": "Inspect", "status": "pending"})]);
                    assert!(matches!(r.metadata, MetadataOverride::Set(_)));
                    r.metadata = MetadataOverride::Set(json!({"role": "specialist"}));
                    Ok(Some(r))
                }
                "c_hot" => {
                    // Lock-free `update_surface({ refresh_open_session_skills: true })` INSIDE `resolve_spawn`!
                    // Adds brand-new skill `"hot_skill"` and updates worker's allowed skills!
                    let srv = sh.lock().unwrap().clone().unwrap();
                    let mut new_skills = vec![
                        SkillDefinition::new("a", "Skill A", "BODY_A"),
                        SkillDefinition::new("b", "Skill B", "BODY_B"),
                        SkillDefinition::new("c", "Skill C", "BODY_C"),
                        SkillDefinition::new("d", "Skill D", "BODY_D"),
                        SkillDefinition::new("hot_skill", "Hot skill", "HOT_BODY"),
                    ];
                    let mut p_w2 = ProfileOptions::new("worker", "WORKER_BASE", "prov/fast");
                    p_w2.instruction_presets.insert("focused".into(), "WORKER_FOCUSED".into());
                    p_w2.task_board = Some(TaskBoardConfig::enabled());
                    let mut kn_w2 = KnowledgeOptions::new();
                    kn_w2.default_skills = vec!["c".into()];
                    kn_w2.allowed_skills = vec!["b".into(), "c".into(), "d".into(), "hot_skill".into()];
                    p_w2.knowledge = Some(kn_w2);

                    let mut p_r2 = ProfileOptions::new("root", "ROOT_BASE_V2", "prov/fast");
                    p_r2.instruction_presets.insert("strict".into(), "ROOT_STRICT_V2".into());
                    let mut kn_r2 = KnowledgeOptions::new();
                    kn_r2.default_skills = vec!["a".into(), "b".into()];
                    p_r2.knowledge = Some(kn_r2);
                    p_r2.delegation = Some(DelegationOptions {
                        allowed_profiles: vec!["worker".into()],
                        max_depth: 2,
                        max_active_children: 8,
                        default_retention: Some(RetentionPolicy::Persistent),
                        allow_communication: Some(true),
                        inherit_skills: InheritSkillsMode::Intersect,
                    });

                    srv.update_surface(
                        UpdateSurfacePatch::new()
                            .with_skills(std::mem::take(&mut new_skills))
                            .with_profiles(vec![
                                define_profile(p_r2).unwrap(),
                                define_profile(p_w2).unwrap(),
                            ])
                            .with_refresh_open_session_skills(true),
                    )
                    .await
                    .unwrap();
                    // Return the brand-new `"hot_skill"` -> Phase 2 MUST re-read live snapshot & accept it!
                    Ok(Some(SpawnResolution::new().with_skills(vec!["hot_skill".into()])))
                }
                "c_badres" => {
                    // Non-object metadata -> `400 invalid-spawn-resolution`
                    Ok(Some(SpawnResolution::new().with_metadata(json!(123))))
                }
                "c_cancel" => {
                    ce.notify_one();
                    cr.notified().await;
                    Ok(None)
                }
                _ => Ok(None),
            }
        })
    }));

    let srv = Arc::new(create_agent_server(s_opts).unwrap());
    *srv_holder.lock().unwrap() = Some(Arc::clone(&srv));

    // Symmetric birth validation errors on `CreateSessionOptions`
    let mut bad_cs_sk = CreateSessionOptions::new("root");
    bad_cs_sk.skills = Some(vec!["d".into()]);
    assert_eq!(srv.create_session(bad_cs_sk).await.err().unwrap().code, "skill-not-allowed");

    let mut bad_cs_pr = CreateSessionOptions::new("root");
    bad_cs_pr.instruction_preset = Some("nope".into());
    assert_eq!(
        srv.create_session(bad_cs_pr).await.err().unwrap().code,
        "invalid-instruction-preset"
    );

    // Create session with `instruction_preset: Some("strict")` & `metadata`
    let mut cs = CreateSessionOptions::new("root");
    cs.session_id = Some("s-spawn".into());
    cs.metadata = Some(json!({"tenant": "t1"}));
    cs.instruction_preset = Some("strict".into());
    let sess = srv.create_session(cs).await.unwrap();

    // Canonical `ActiveBinding`: MUST NOT copy `profile.instructions` into `activeBinding.instructions`!
    let root_rec = sess.conversation("main").unwrap().record().unwrap();
    assert!(root_rec["activeBinding"].get("instructions").is_none());
    assert_eq!(root_rec["activeBinding"]["instructionPreset"], json!("strict"));
    assert_eq!(root_rec["activeBinding"]["loadedSkills"], json!(["a", "b"]));

    // 5a. `inherit_skills: Intersect` + `resolve_spawn` returning `Ok(None)`:
    //     child base = `default_skills [c] ∪ (parentPinned [a, b] ∩ childAllowed [b, c, d])` = `["c", "b"]`!
    //     and inherits `parent_metadata`!
    sess.submit("SPAWN_INTERSECT_DEFAULT", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let c_def_rec = sess.conversation("c_def").unwrap().record().unwrap();
    assert_eq!(c_def_rec["activeBinding"]["loadedSkills"], json!(["c", "b"]));
    assert_eq!(c_def_rec["metadata"], json!({"tenant": "t1"}));

    // 5b. Model `skills: []`, disallowed `"d"` (`400 skill-not-allowed` BEFORE hook), forbidden `metadata` (`400 invalid-arguments` BEFORE hook)!
    let calls_before = hook_calls.load(Ordering::SeqCst);
    sess.submit("SPAWN_MODEL_SKILLS_AND_GUARDS", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        hook_calls.load(Ordering::SeqCst),
        calls_before + 1,
        "hook MUST only be invoked for valid `c_empty`, NOT rejected `c_bad_sk`/`c_bad_meta`!"
    );
    let c_empty_rec = sess.conversation("c_empty").unwrap().record().unwrap();
    assert_eq!(c_empty_rec["activeBinding"]["loadedSkills"], json!([]));
    assert!(c_empty_rec.get("metadata").is_none());
    // Verify Layer 3 does NOT silently concatenate `worker.default_skills` (`"c"`) when `loadedSkills: []`!
    sess.conversation("c_empty").unwrap().submit("CHECK_EMPTY_L3", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    {
        let sys_empty = captured_sys_by_cid
            .lock()
            .unwrap()
            .iter()
            .find(|(u, _)| u == "CHECK_EMPTY_L3")
            .unwrap()
            .1
            .clone();
        assert!(!sys_empty.contains("BODY_C"), "Layer 3 MUST render solely activeBinding.loadedSkills!");
    }
    let main_facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    assert!(
        main_facts
            .iter()
            .any(|f| f["name"] == "conversation_spawn" && f["error"]["code"] == "skill-not-allowed"),
        "expected skill-not-allowed fact, got {main_facts:?}"
    );
    assert!(
        main_facts
            .iter()
            .any(|f| f["name"] == "conversation_spawn" && f["error"]["code"] == "invalid-arguments"),
        "expected invalid-arguments fact, got {main_facts:?}"
    );

    // 5c. `resolve_spawn` setting `metadata`, `skills: ["d"]`, `instruction_preset: "focused"`, `initial_tasks`
    sess.submit("SPAWN_HOOK_FULL", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let c_full_rec = sess.conversation("c_full").unwrap().record().unwrap();
    assert_eq!(c_full_rec["metadata"], json!({"role": "specialist"}));
    assert_eq!(c_full_rec["activeBinding"]["loadedSkills"], json!(["d"]));
    assert_eq!(c_full_rec["activeBinding"]["instructionPreset"], json!("focused"));
    assert_eq!(sess.task_board(Some("c_full")).unwrap().unwrap()["items"].as_array().unwrap().len(), 1);

    // 5d. Lock-free `update_surface({ refresh_open_session_skills: true })` INSIDE `resolve_spawn`!
    //     Also updates `ROOT_BASE_V2` & `ROOT_STRICT_V2` -> live Layer 2 hot update verified!
    sess.submit("SPAWN_LIVE_SURFACE_UPDATE", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let c_hot_rec = sess.conversation("c_hot").unwrap().record().unwrap();
    assert_eq!(c_hot_rec["activeBinding"]["loadedSkills"], json!(["hot_skill"]));

    // Verify Layer 2 live resolution of `ROOT_STRICT_V2` -> custom text directive -> `preset: null` reverts to `ROOT_BASE_V2`!
    sess.submit("CHECK_STRICT_V2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(
        captured_sys_by_cid
            .lock()
            .unwrap()
            .iter()
            .find(|(u, _)| u == "CHECK_STRICT_V2")
            .unwrap()
            .1
            .contains("ROOT_STRICT_V2")
    );

    sess.directive(
        "steer",
        vec![json!({"type": "instructions", "instructions": "CUSTOM_OVERRIDE_TEXT"})],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.submit("CHECK_CUSTOM_L2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(
        captured_sys_by_cid
            .lock()
            .unwrap()
            .iter()
            .find(|(u, _)| u == "CHECK_CUSTOM_L2")
            .unwrap()
            .1
            .contains("CUSTOM_OVERRIDE_TEXT")
    );

    // `preset: null` clears BOTH custom text AND preset, reverting live to `ROOT_BASE_V2`!
    sess.directive(
        "steer",
        vec![json!({"type": "instructions", "preset": null})],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    sess.submit("CHECK_REVERT_BASE_V2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let rev_sys = captured_sys_by_cid
        .lock()
        .unwrap()
        .iter()
        .find(|(u, _)| u == "CHECK_REVERT_BASE_V2")
        .unwrap()
        .1
        .clone();
    assert!(rev_sys.contains("ROOT_BASE_V2"));
    assert!(!rev_sys.contains("CUSTOM_OVERRIDE_TEXT"));
    assert!(!rev_sys.contains("ROOT_STRICT_V2"));

    // 5e. Malformed `SpawnResolution` -> `400 invalid-spawn-resolution`
    sess.submit("SPAWN_BAD_RESOLUTION", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let badres_fact = sess
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["name"] == "conversation_spawn" && f["error"]["code"] == "invalid-spawn-resolution")
        .unwrap();
    assert_eq!(badres_fact["error"]["code"], json!("invalid-spawn-resolution"));

    // 5f. Cancel parent while `resolve_spawn` is parked -> aborts & releases slot cleanly!
    sess.submit("SPAWN_CANCEL_RACE", None, None).await.unwrap();
    cancel_entered.notified().await;
    sess.cancel_conversation("main", true, None).await.unwrap();
    cancel_release.notify_one();
    assert!(sess.conversations().get("c_cancel").unwrap().is_none());

    // 5g. Hot-add a brand-new profile `late_prof` & create conversation via `conversations.create`:
    //     incremental materialization adds `late_prof` into `skills.json`!
    let mut p_late = ProfileOptions::new("late_prof", "Late prof", "prov/fast");
    let mut kn_late = KnowledgeOptions::new();
    kn_late.default_skills = vec!["hot_skill".into()];
    p_late.knowledge = Some(kn_late);
    // Rebuild profiles with `late_prof` added
    let mut p_r3 = ProfileOptions::new("root", "ROOT_BASE_V2", "prov/fast");
    p_r3.instruction_presets.insert("strict".into(), "ROOT_STRICT_V2".into());
    let mut kn_r3 = KnowledgeOptions::new();
    kn_r3.default_skills = vec!["a".into(), "b".into()];
    p_r3.knowledge = Some(kn_r3);
    p_r3.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 2,
        max_active_children: 8,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        inherit_skills: InheritSkillsMode::Intersect,
    });
    let mut p_w3 = ProfileOptions::new("worker", "WORKER_BASE", "prov/fast");
    p_w3.instruction_presets.insert("focused".into(), "WORKER_FOCUSED".into());
    p_w3.task_board = Some(TaskBoardConfig::enabled());
    let mut kn_w3 = KnowledgeOptions::new();
    kn_w3.default_skills = vec!["c".into()];
    kn_w3.allowed_skills = vec!["b".into(), "c".into(), "d".into(), "hot_skill".into()];
    p_w3.knowledge = Some(kn_w3);

    srv.update_surface(UpdateSurfacePatch::new().with_profiles(vec![
        define_profile(p_r3).unwrap(),
        define_profile(p_w3).unwrap(),
        define_profile(p_late).unwrap(),
    ]))
    .await
    .unwrap();

    let mut late_co = CreateConversationOptions::new("late_prof");
    late_co.parent_id = Some("main".into());
    late_co.conversation_id = Some("c_late".into());
    let _c_late = sess.conversations().create(late_co).await.unwrap();
    let skills_json_after: Value = serde_json::from_str(
        &fs::read_to_string(dir.path().join("sessions/s-spawn/skills.json")).unwrap(),
    )
    .unwrap();
    assert!(
        skills_json_after["profiles"].get("late_prof").is_some(),
        "conversations.create MUST incrementally materialize newly introduced profile into skills.json"
    );

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// 6. Structural `implementation_hash` v6, `rebind`, `rewind` & all-branch guards
// ============================================================================

#[tokio::test]
async fn v090_structural_implementation_hash_v6_rebind_rewind_and_all_branch_guards() {
    assert_eq!(SESSION_SCHEMA_VERSION, 6);
    let dir = tempfile::tempdir().unwrap();

    let make_core_tool = |desc: &str, params: Value| {
        let mut to = ToolOptions::new(
            "core_op",
            desc,
            params,
            Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
        );
        to.usage_prompt = Some(format!("Usage: {desc}"));
        define_tool(to).unwrap()
    };

    let make_srv = |root_inst: &str,
                    preset_body: &str,
                    include_preset: bool,
                    include_settle_preset: bool,
                    include_alt_model: bool,
                    include_worker: bool,
                    worker_ask: bool,
                    tool_desc: &str,
                    tool_params: Value,
                    base_url: &str| {
        let mut p_main = ProfileOptions::new("main", root_inst, "prov/fast");
        p_main.tools = vec!["core_op".into()];
        if include_alt_model {
            p_main.models.allowed = Some(vec!["prov/fast".into(), "prov/alt".into()]);
        } else {
            p_main.models.allowed = Some(vec!["prov/fast".into()]);
        }
        if include_preset {
            p_main.instruction_presets.insert("p1".into(), preset_body.into());
        }
        if include_settle_preset {
            p_main.settle_presets.insert(
                "gate1".into(),
                Arc::new(|_| {
                    Box::pin(async {
                        Ok(SettleDecision::Settle {
                            normalized_output: None,
                        })
                    })
                }),
            );
        }
        p_main.limits = ProfileLimits {
            max_turn_steps: Some(if root_inst.contains("SOFT") { 20 } else { 10 }),
            ..Default::default()
        };
        p_main.context = Some(ContextOptions {
            headroom_tokens: Some(if root_inst.contains("SOFT") { 2048 } else { 1024 }),
            ..Default::default()
        });
        let mut kn = KnowledgeOptions::new();
        kn.default_skills = vec!["s_main".into()];
        p_main.knowledge = Some(kn);

        let mut profs = vec![define_profile(p_main).unwrap()];
        if include_worker {
            let mut p_w = ProfileOptions::new("worker", "Worker inst", "prov/fast");
            if worker_ask {
                p_w.human_interaction = Some(HumanInteractionOptions {
                    allow_ask_user: true,
                    ..Default::default()
                });
            }
            profs.push(define_profile(p_w).unwrap());
        }

        let prov = if include_alt_model {
            two_model_provider(base_url)
        } else {
            json!({
                "id": "prov",
                "type": "chat-completions",
                "baseUrl": base_url,
                "auth": {"scheme": "bearer", "credentialRef": "test-key"},
                "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_000}],
            })
        };

        let mut opts = AgentServerOptions::new(dir.path(), profs, vec![prov]);
        opts.registered_tools = vec![make_core_tool(tool_desc, tool_params)];
        opts.skills = vec![SkillDefinition::new(
            "s_main",
            "Main skill",
            if root_inst.contains("SOFT") { "BODY_V2" } else { "BODY_V1" },
        )];
        opts.workspace_instructions = Some(if root_inst.contains("SOFT") {
            "WS_SOFT".into()
        } else {
            "WS_ORIG".into()
        });
        opts.protocol = Some(MockProtocol::from_fn(|_| Ok(text_reply("ok"))));
        create_agent_server(opts).unwrap()
    };

    let params_v1 = json!({"type": "object", "properties": {"a": {"type": "string"}}});
    let params_v2 = json!({"type": "object", "properties": {"a": {"type": "number"}}});

    // 6a. Create session on v1 surface
    let srv1 = make_srv(
        "ORIG_INST",
        "PRESET_V1",
        true,
        true,
        true,
        true,
        false,
        "Desc v1",
        params_v1.clone(),
        "https://api.v1.test",
    );
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s-v6".into());
    cs.instruction_preset = Some("p1".into());
    let sess = srv1.create_session(cs).await.unwrap();
    let p0 = sess.safe_points(None).unwrap()[0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Soft live `update_surface` MUST write ZERO new `BINDING_KEY` commits!
    let jpath = dir.path().join("sessions/s-v6/journal.jsonl");
    let lines_before_soft = fs::read_to_string(&jpath).unwrap().lines().count();
    let hash_before_soft = sess.implementation_info().unwrap()["boundHash"]
        .as_str()
        .unwrap()
        .to_owned();
    srv1.update_surface(UpdateSurfacePatch::new().with_workspace_instructions(Some("WS_LIVE_SOFT".into())))
        .await
        .unwrap();
    assert_eq!(
        fs::read_to_string(&jpath).unwrap().lines().count(),
        lines_before_soft,
        "soft surface edit MUST NOT append BINDING_KEY commit!"
    );
    assert_eq!(
        sess.implementation_info().unwrap()["boundHash"].as_str().unwrap(),
        hash_before_soft
    );

    // 6b. Switch model `fast -> alt -> fast` reconciles `BINDING_KEY` each time!
    sess.directive(
        "steer",
        vec![json!({"type": "model", "model": "prov/alt"})],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    let hash_after_alt = sess.implementation_info().unwrap()["boundHash"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(hash_after_alt, hash_before_soft, "model switch M1->M2 MUST reconcile BINDING_KEY");

    sess.directive(
        "steer",
        vec![json!({"type": "model", "model": "prov/fast"})],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    let hash_after_back = sess.implementation_info().unwrap()["boundHash"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(hash_after_back, hash_before_soft, "model switch M2->M1 MUST reconcile BINDING_KEY back to M1 hash");

    // 6c. Add settle preset + spawn `worker` conversation on branch -> record safe point `pt_worker`, then rewind back to `p0`!
    sess.directive(
        "steer",
        vec![json!({"type": "settlePolicy", "preset": "gate1"})],
        DirectiveOptions::new(),
    )
    .await
    .unwrap();
    let mut co_w = CreateConversationOptions::new("worker");
    co_w.parent_id = Some("main".into());
    co_w.conversation_id = Some("c_w".into());
    let c_w = sess.conversations().create(co_w).await.unwrap();
    c_w.submit("hi worker", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let pt_worker = sess.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Rewind back to `p0` (active branch has only `main` with `p1`, NO `gate1` and NO `worker`,
    // while frozen historical branch `pt_worker` STILL has `gate1` and `worker`!).
    sess.rewind(&p0, None, None).await.unwrap();
    assert_eq!(sess.implementation_info().unwrap()["compatible"], json!(true));

    // All-branch `update_surface` guards: deleting `gate1` (only on rewound branch!) -> `409 surface-in-use`!
    {
        let mut p_no_gate = ProfileOptions::new("main", "ORIG_INST", "prov/fast");
        p_no_gate.tools = vec!["core_op".into()];
        p_no_gate.models.allowed = Some(vec!["prov/fast".into(), "prov/alt".into()]);
        p_no_gate.instruction_presets.insert("p1".into(), "PRESET_V1".into());
        let mut kn = KnowledgeOptions::new();
        kn.default_skills = vec!["s_main".into()];
        p_no_gate.knowledge = Some(kn);
        let p_w = ProfileOptions::new("worker", "Worker inst", "prov/fast");
        let err_gate = srv1
            .update_surface(UpdateSurfacePatch::new().with_profiles(vec![
                define_profile(p_no_gate).unwrap(),
                define_profile(p_w).unwrap(),
            ]))
            .await
            .err()
            .unwrap();
        assert_eq!(err_gate.code, "surface-in-use");
        assert_eq!(err_gate.status, 409);
    }

    sess.close().await;
    srv1.close().await;

    // 6d. Cold reopen with ALL soft edits changed (instructions, preset body, workspace_instructions,
    //     limits, context, skills, core tool description/usage_prompt) AND `prov/alt` + `worker` removed
    //     (since active branch is at `p0` with only `main` on `prov/fast`) -> `compatible: true`!
    let srv_soft = make_srv(
        "SOFT_EDITED_INST",
        "PRESET_SOFT_V2",
        true,
        false,
        false,
        false,
        false,
        "Desc SOFT v2",
        params_v1.clone(),
        "https://api.v1.test",
    );
    let s_soft = srv_soft.open_session("s-v6").await.unwrap();
    assert_eq!(
        s_soft.implementation_info().unwrap()["compatible"],
        json!(true),
        "soft edits & unused model/profile removal MUST stay compatible: true under v6 structural hash!"
    );
    // Attempting to rewind forward to `pt_worker` (whose branch needs missing `worker`!) MUST fail cleanly!
    let err_rw_missing = s_soft.rewind(&pt_worker, None, None).await.unwrap_err();
    assert_eq!(err_rw_missing.code, "profile-not-found");
    assert_eq!(err_rw_missing.status, 404);
    s_soft.close().await;
    srv_soft.close().await;

    // 6e. Offline structural drift on rewound branch (`worker_ask = true` changes `worker` structurally while `main` is unchanged!):
    //     `open_session` at `p0` is `compatible: true`, and `rewind(pt_worker)` detects frozen branch drift (`409 implementation-incompatible`)!
    let srv_wdrift = make_srv(
        "ORIG_INST",
        "PRESET_V1",
        true,
        true,
        true,
        true,
        true, // structural change on `worker` ONLY!
        "Desc v1",
        params_v1.clone(),
        "https://api.v1.test",
    );
    let s_wdrift = srv_wdrift.open_session("s-v6").await.unwrap();
    assert_eq!(s_wdrift.implementation_info().unwrap()["compatible"], json!(true));
    let err_rw_drift = s_wdrift.rewind(&pt_worker, None, None).await.unwrap_err();
    assert_eq!(err_rw_drift.code, "implementation-incompatible");
    assert_eq!(err_rw_drift.status, 409);
    s_wdrift.close().await;
    srv_wdrift.close().await;

    // 6f. Structural change on `main` (core tool `parameters` changed) -> `compatible: false` + non-empty `diagnostics`, then `rebind()` succeeds!
    let srv_struct = make_srv(
        "ORIG_INST",
        "PRESET_V1",
        true,
        true,
        true,
        true,
        false,
        "Desc v1",
        params_v2,
        "https://api.v1.test",
    );
    let s_struct = srv_struct.open_session("s-v6").await.unwrap();
    let info_struct = s_struct.implementation_info().unwrap();
    assert_eq!(info_struct["compatible"], json!(false));
    assert_ne!(info_struct["boundHash"], info_struct["availableHash"]);
    s_struct.rebind(None, None).await.unwrap();
    assert_eq!(s_struct.implementation_info().unwrap()["compatible"], json!(true));
    s_struct.close().await;
    srv_struct.close().await;

    // 6g. Deleted in-use `instruction_preset` `p1` -> `compatible: false`, `missingInstructionPresets` populated, AND `rebind()` returns exact `400 invalid-instruction-preset`!
    let srv_nopreset = make_srv(
        "ORIG_INST",
        "PRESET_V1",
        false, // deleted `p1`!
        true,
        true,
        true,
        false,
        "Desc v1",
        params_v1,
        "https://api.v1.test",
    );
    let s_np = srv_nopreset.open_session("s-v6").await.unwrap();
    let info_np = s_np.implementation_info().unwrap();
    assert_eq!(info_np["compatible"], json!(false));
    assert!(!info_np["missingInstructionPresets"].as_array().unwrap().is_empty());
    let err_np = s_np.rebind(None, None).await.unwrap_err();
    assert_eq!(err_np.code, "invalid-instruction-preset");
    assert_eq!(err_np.status, 400);
    s_np.close().await;
    srv_nopreset.close().await;

    // Smoke-check helper used for deterministic sha256
    assert_eq!(sha256_via_server("abc").len(), 64);
    let _ = AtomicBool::new(false);
}

// ============================================================================
// 7. Round-1 Review Regressions (P1-3, P1-4, P1-5, P2-2)
// ============================================================================

#[tokio::test]
async fn v090_round1_review_regressions_steer_intersect_fork_rewind_and_post_event_origins() {
    let dir = tempfile::tempdir().unwrap();

    // ------------------------------------------------------------------------
    // P1-3: Mid-turn `steer`/`interrupt` `{ type: "skills" }` MUST validate against
    // `pinned_skill_snapshot ∩ live_snapshot` so a mid-turn removal via `update_surface`
    // cannot be activated into `activeBinding.loadedSkills` and leave a dangling skill ID.
    // ------------------------------------------------------------------------
    {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let ent_c = Arc::clone(&entered);
        let rel_c = Arc::clone(&release);

        let pause_tool = define_tool(ToolOptions::new(
            "pause_mid",
            "Pause mid turn",
            json!({"type": "object", "properties": {}, "additionalProperties": false}),
            Arc::new(move |_args, _ctx| {
                let ent = Arc::clone(&ent_c);
                let rel = Arc::clone(&rel_c);
                Box::pin(async move {
                    ent.notify_waiters();
                    rel.notified().await;
                    Ok(json!({"resumed": true}))
                })
            }),
        ))
        .unwrap();

        let step = Arc::new(AtomicUsize::new(0));
        let step_c = Arc::clone(&step);
        let proto = MockProtocol::from_fn(move |_req| {
            if step_c.fetch_add(1, Ordering::SeqCst) == 0 {
                Ok(tool_reply(vec![json!({
                    "id": "call_pause",
                    "name": "pause_mid",
                    "arguments": "{}"
                })]))
            } else {
                Ok(text_reply("turn-done"))
            }
        });

        let sk_keep = SkillDefinition::new("s/keep", "Keep skill", "Keep body");
        let sk_rm = SkillDefinition::new("s/removable", "Removable skill", "Removable body");

        let mut p_main = ProfileOptions::new("main", "sys", "prov/fast");
        p_main.tools = vec!["pause_mid".into()];
        p_main.knowledge = Some(KnowledgeOptions {
            default_skills: vec!["s/keep".into()],
            allowed_skills: vec!["s/keep".into(), "s/removable".into()],
            ..Default::default()
        });

        let mut opts = AgentServerOptions::new(
            dir.path().join("p1_3"),
            vec![define_profile(p_main.clone()).unwrap()],
            vec![default_provider()],
        );
        opts.registered_tools = vec![pause_tool];
        opts.skills = vec![sk_keep.clone(), sk_rm];
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();

        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        let main_h = sess.conversation("main").unwrap();
        main_h.submit("start turn", None).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), entered.notified())
            .await
            .unwrap();

        // Mid-turn `update_surface({ refresh_open_session_skills: true })` removes unpinned `s/removable`!
        let mut p_main_v2 = p_main;
        p_main_v2.knowledge = Some(KnowledgeOptions {
            default_skills: vec!["s/keep".into()],
            allowed_skills: vec!["s/keep".into()],
            ..Default::default()
        });
        let upd = srv
            .update_surface(
                UpdateSurfacePatch::new()
                    .with_profiles(vec![define_profile(p_main_v2).unwrap()])
                    .with_skills(vec![sk_keep])
                    .with_refresh_open_session_skills(true),
            )
            .await
            .unwrap();
        assert!(upd.skills_refreshed);

        // Mid-turn `steer` requesting removed `s/removable` MUST fail `400 skill-not-allowed`!
        let mut d_main = DirectiveOptions::new();
        d_main.conversation_id = Some("main".into());
        let err_steer = sess
            .directive(
                "steer",
                vec![json!({"type": "skills", "skills": ["s/keep", "s/removable"]})],
                d_main.clone(),
            )
            .await
            .unwrap_err();
        assert_eq!(err_steer.code, "skill-not-allowed");
        assert_eq!(err_steer.status, 400);

        // Mid-turn `interrupt` requesting removed `s/removable` MUST ALSO fail `400 skill-not-allowed`!
        let err_int = sess
            .directive(
                "interrupt",
                vec![json!({"type": "skills", "skills": ["s/removable"]})],
                d_main.clone(),
            )
            .await
            .unwrap_err();
        assert_eq!(err_int.code, "skill-not-allowed");
        assert_eq!(err_int.status, 400);

        // Mid-turn `steer` requesting `s/keep` (present in pinned ∩ live) succeeds cleanly!
        sess.directive(
            "steer",
            vec![json!({"type": "skills", "skills": ["s/keep"]})],
            d_main,
        )
        .await
        .unwrap();

        release.notify_waiters();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        sess.close().await;
        srv.close().await;
    }

    // ------------------------------------------------------------------------
    // P1-4 & P1-5: Frozen-branch offline structural drift MUST NOT be laundered by:
    //   - `fork_session(source_id, Some(pt_worker))` (neither closed nor open source!)
    //   - `rewind(pt_worker)` after unrelated soft `update_surface` pushes `generation >= 2`!
    // ------------------------------------------------------------------------
    {
        let data_dir = dir.path().join("p1_4_5");
        let make_srv = |worker_inst: &str, worker_allow_ask: bool| {
            let mut p_root = ProfileOptions::new("root", "Root sys", "prov/fast");
            p_root.delegation = Some(DelegationOptions {
                allowed_profiles: vec!["worker".into()],
                max_depth: 1,
                max_active_children: 2,
                default_retention: Some(RetentionPolicy::Persistent),
                allow_communication: Some(true),
                ..Default::default()
            });
            let mut p_worker = ProfileOptions::new("worker", worker_inst, "prov/fast");
            if worker_allow_ask {
                p_worker.human_interaction = Some(HumanInteractionOptions {
                    allow_ask_user: true,
                    ..Default::default()
                });
            }
            let mut opts = AgentServerOptions::new(
                &data_dir,
                vec![
                    define_profile(p_root).unwrap(),
                    define_profile(p_worker).unwrap(),
                ],
                vec![default_provider()],
            );
            opts.protocol = Some(MockProtocol::from_fn(|_| Ok(text_reply("ok"))));
            create_agent_server(opts).unwrap()
        };

        let srv1 = make_srv("Worker v1", false);
        let mut cs = CreateSessionOptions::new("root");
        cs.session_id = Some("s-drift".into());
        let s1 = srv1.create_session(cs).await.unwrap();
        let p0 = s1.safe_points(None).unwrap()[0]["pointId"]
            .as_str()
            .unwrap()
            .to_owned();

        // Spawn `worker` on branch & run a turn -> record `pt_worker` -> rewind back to `p0` ({root} only!).
        let mut wc = CreateConversationOptions::new("worker");
        wc.conversation_id = Some("w1".into());
        wc.retention = Some("persistent".into());
        let w_h = s1.conversations().create(wc).await.unwrap();
        w_h.submit("run worker turn", None).await.unwrap();
        s1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let pt_worker = s1.safe_points(None).unwrap().last().unwrap()["pointId"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_ne!(pt_worker, p0);

        s1.rewind(&p0, None, None).await.unwrap();
        s1.close().await;
        srv1.close().await;

        // Cold restart with structural drift on frozen `worker` (`allow_ask_user: true`) while `root` is unchanged.
        let srv_drift = make_srv("Worker v1", true);

        // P1-4a: Closed source `fork_session(Some(pt_worker))` MUST preserve drift (`compatible: false`)!
        let mut fk_closed = ForkSessionOptions::default();
        fk_closed.point_id = Some(pt_worker.clone());
        fk_closed.new_session_id = Some("fork-closed-drift".into());
        let s_fk_closed = srv_drift.fork_session("s-drift", fk_closed).await.unwrap();
        let info_fk_closed = s_fk_closed.implementation_info().unwrap();
        assert_eq!(
            info_fk_closed["compatible"],
            json!(false),
            "closed-source fork at drifted frozen point MUST NOT launder drift: {info_fk_closed}"
        );
        assert_ne!(info_fk_closed["boundHash"], info_fk_closed["availableHash"]);
        s_fk_closed.close().await;

        // P1-4b: Open source at `p0` (`compatible: true`) `fork_session(Some(pt_worker))` MUST ALSO preserve drift!
        let s_open = srv_drift.open_session("s-drift").await.unwrap();
        assert_eq!(s_open.implementation_info().unwrap()["compatible"], json!(true));
        let mut fk_open = ForkSessionOptions::default();
        fk_open.point_id = Some(pt_worker.clone());
        fk_open.new_session_id = Some("fork-open-drift".into());
        let s_fk_open = srv_drift.fork_session("s-drift", fk_open).await.unwrap();
        let info_fk_open = s_fk_open.implementation_info().unwrap();
        assert_eq!(
            info_fk_open["compatible"],
            json!(false),
            "open-source fork at drifted frozen point MUST NOT launder drift: {info_fk_open}"
        );
        assert_ne!(info_fk_open["boundHash"], info_fk_open["availableHash"]);
        s_fk_open.close().await;

        // P1-5: Perform unrelated soft `update_surface` (workspace_instructions + skill + dynamic tool group)
        // pushing `generation` >= 2 -> `rewind(pt_worker)` MUST STILL reject with `409 implementation-incompatible`!
        let dyn_tool = define_tool(ToolOptions::new(
            "dyn_ping",
            "Dynamic ping",
            json!({"type": "object", "properties": {}, "additionalProperties": false}),
            Arc::new(|_a, _c| Box::pin(async { Ok(json!({"pong": true})) })),
        ))
        .unwrap();
        let upd_soft = srv_drift
            .update_surface(
                UpdateSurfacePatch::new()
                    .with_workspace_instructions(Some("Soft workspace edit".into()))
                    .with_skills(vec![SkillDefinition::new("soft/sk", "desc", "body")])
                    .with_tool_group("mcp:extra", ToolGroupUpdate::new(vec![dyn_tool])),
            )
            .await
            .unwrap();
        assert!(upd_soft.generation >= 2, "generation must advance past 1");

        let err_rw = s_open.rewind(&pt_worker, None, None).await.unwrap_err();
        assert_eq!(
            err_rw.code, "implementation-incompatible",
            "soft update_surface MUST NOT bypass offline frozen-branch drift guard on rewind!"
        );
        assert_eq!(err_rw.status, 409);
        s_open.close().await;
        srv_drift.close().await;

        // Positive control: cold restart with ONLY soft change on `worker` -> `fork_session(Some(pt_worker))` is `compatible: true`!
        let srv_soft = make_srv("Worker soft instructions v2", false);
        let mut fk_soft = ForkSessionOptions::default();
        fk_soft.point_id = Some(pt_worker);
        fk_soft.new_session_id = Some("fork-soft-ok".into());
        let s_fk_soft = srv_soft.fork_session("s-drift", fk_soft).await.unwrap();
        assert_eq!(s_fk_soft.implementation_info().unwrap()["compatible"], json!(true));
        s_fk_soft.close().await;
        srv_soft.close().await;
    }

    // ------------------------------------------------------------------------
    // P2-2: `post_event` MUST persist original producer `sourceCallRef` and `artifactOrigins`
    // and preserve/merge them across coalescing!
    // ------------------------------------------------------------------------
    {
        let data_dir = dir.path().join("p2_2");
        let emit_a = define_tool(ToolOptions::new(
            "emit_a",
            "Emit large output A",
            json!({"type": "object", "properties": {}, "additionalProperties": false}),
            Arc::new(|_a, _c| Box::pin(async { Ok(json!("A".repeat(12_000))) })),
        ))
        .unwrap();
        let emit_b = define_tool(ToolOptions::new(
            "emit_b",
            "Emit large output B",
            json!({"type": "object", "properties": {}, "additionalProperties": false}),
            Arc::new(|_a, _c| Box::pin(async { Ok(json!("B".repeat(12_000))) })),
        ))
        .unwrap();

        let step = Arc::new(AtomicUsize::new(0));
        let step_c = Arc::clone(&step);
        let proto = MockProtocol::from_fn(move |_req| {
            let n = step_c.fetch_add(1, Ordering::SeqCst);
            match n {
                0 => Ok(tool_reply(vec![
                    json!({"id": "c_a", "name": "emit_a", "arguments": "{}"}),
                    json!({"id": "c_b", "name": "emit_b", "arguments": "{}"}),
                ])),
                _ => Ok(text_reply("done")),
            }
        });

        let mut p_main = ProfileOptions::new("main", "sys", "prov/fast");
        p_main.tools = vec!["emit_a".into(), "emit_b".into()];
        let p_target = ProfileOptions::new("target", "target sys", "prov/fast");

        let mut opts = AgentServerOptions::new(
            &data_dir,
            vec![define_profile(p_main).unwrap(), define_profile(p_target).unwrap()],
            vec![default_provider()],
        );
        opts.registered_tools = vec![emit_a, emit_b];
        opts.protocol = Some(proto);
        let srv = create_agent_server(opts).unwrap();

        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("s-ev".into());
        let sess = srv.create_session(cs).await.unwrap();
        sess.conversation("main").unwrap().submit("emit both", None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
        let fact_a = facts.iter().find(|f| f["name"] == json!("emit_a")).unwrap();
        let fact_b = facts.iter().find(|f| f["name"] == json!("emit_b")).unwrap();
        let call_ref_a = fact_a["callRef"].as_str().unwrap().to_owned();
        let call_ref_b = fact_b["callRef"].as_str().unwrap().to_owned();
        let p1_a = fact_a["continuation"]["p1"].as_str().unwrap().to_owned();
        let p1_b = fact_b["continuation"]["p1"].as_str().unwrap().to_owned();

        // Create target conversation and post two coalesced events (`wake: "never"` so they stay queued & coalesce!).
        let mut tc = CreateConversationOptions::new("target");
        tc.conversation_id = Some("target_conv".into());
        sess.conversations().create(tc).await.unwrap();

        let mut ev1 = PostEventOptions::new("ci", "event 1 with A");
        ev1.conversation_id = Some("target_conv".into());
        ev1.artifact_refs = Some(vec![p1_a.clone()]);
        ev1.coalesce_key = Some("build-1".into());
        ev1.wake = Some("never".into());
        let r1 = sess.post_event(ev1).await.unwrap();
        assert_eq!(r1["coalesced"], json!(false));

        let mut ev2 = PostEventOptions::new("ci", "event 2 with B");
        ev2.conversation_id = Some("target_conv".into());
        ev2.artifact_refs = Some(vec![p1_b.clone()]);
        ev2.coalesce_key = Some("build-1".into());
        ev2.wake = Some("never".into());
        let r2 = sess.post_event(ev2).await.unwrap();
        assert_eq!(r2["coalesced"], json!(true));
        assert_eq!(r2["coalesceCount"], json!(2));

        // Also test coalescing when event 1 had NO artifacts and event 2 attaches artifact B.
        let mut ev3 = PostEventOptions::new("ci", "plain first");
        ev3.conversation_id = Some("target_conv".into());
        ev3.coalesce_key = Some("build-2".into());
        ev3.wake = Some("never".into());
        sess.post_event(ev3).await.unwrap();

        let mut ev4 = PostEventOptions::new("ci", "second adds B");
        ev4.conversation_id = Some("target_conv".into());
        ev4.artifact_refs = Some(vec![p1_b.clone()]);
        ev4.coalesce_key = Some("build-2".into());
        ev4.wake = Some("never".into());
        sess.post_event(ev4).await.unwrap();

        // Inspect persisted JSONL inbox records directly!
        let journal_raw = fs::read_to_string(data_dir.join("sessions/s-ev/journal.jsonl")).unwrap();
        let mut latest_inbox: BTreeMap<String, Value> = BTreeMap::new();
        for line in journal_raw.lines() {
            let batch: Value = serde_json::from_str(line).unwrap();
            for ch in batch["changes"].as_array().unwrap() {
                if let Some(id) = ch["id"].as_str()
                    && id.starts_with("conv:target_conv:inbox:")
                {
                    latest_inbox.insert(id.to_owned(), ch["value"].clone());
                }
            }
        }
        let rec_b1 = latest_inbox
            .values()
            .find(|v| v["coalesceKey"] == json!("build-1"))
            .expect("coalesced build-1 inbox record");
        assert_eq!(rec_b1["sourceCallRef"], json!(call_ref_a));
        assert_eq!(rec_b1["artifactOrigins"][&p1_a], json!(call_ref_a));
        assert_eq!(rec_b1["artifactOrigins"][&p1_b], json!(call_ref_b));

        let rec_b2 = latest_inbox
            .values()
            .find(|v| v["coalesceKey"] == json!("build-2"))
            .expect("coalesced build-2 inbox record");
        assert_eq!(rec_b2["sourceCallRef"], json!(call_ref_b));
        assert_eq!(rec_b2["artifactOrigins"][&p1_b], json!(call_ref_b));

        sess.close().await;
        srv.close().await;
    }
}
