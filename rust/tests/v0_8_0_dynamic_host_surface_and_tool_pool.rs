//! Comprehensive adversarial integration tests for Solaris Agent v0.8.0:
//! Dynamic Host Surface (`update_surface`), Neutral `ToolPool`, Schema v5,
//! 3-Layer Override Stack, Layer 7 `<tool_changes>`, 3-Point Pre-Dispatch Re-Check,
//! `WatchStream` `tools_changed`, and `sideband` `tools_mode` (`Inherit` vs `Disabled`).

mod common;

use std::fs;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, ApprovalDecision, ApprovalPolicy, CompactionOptions, ContextOptions,
    CreateConversationOptions, CreateSessionOptions, DelegationOptions, DirectiveBehavior,
    DirectiveOptions, EffectiveOverrideScope, Error, ForkSessionOptions, HumanInteractionOptions,
    KnowledgeOptions, ModelStream, OverrideScope, ProbeOptions, ProfileOptions, Protocol, Result,
    RetentionPolicy, SESSION_SCHEMA_VERSION, SessionOverridesPatch, SidebandOptions,
    SidebandToolsMode, SkillDefinition, SpawnResolution, TaskBoardConfig, ToolBackground,
    ToolDelivery, ToolDiscoveryMode, ToolGroupUpdate, ToolListFilter, ToolOptions,
    ToolOverrideState, ToolOwner, ToolPoolConfig, ToolPoolMode, ToolSchedulingOptions, ToolStatus,
    UpdateSurfacePatch, create_agent_server, define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

fn make_tool(name: &str, result_val: Value) -> solaris_agent::ToolDefinition {
    let rv = result_val.clone();
    define_tool(ToolOptions::new(
        name,
        format!("Tool {name}"),
        json!({"type": "object", "properties": {"q": {"type": "string"}}}),
        Arc::new(move |_, _| {
            let out = rv.clone();
            Box::pin(async move { Ok(out) })
        }),
    ))
    .unwrap()
}

fn make_tool_with_opts(
    name: &str,
    kind: Option<&str>,
    group: Option<&str>,
    delivery: Option<ToolDelivery>,
    result_val: Value,
) -> solaris_agent::ToolDefinition {
    let mut opts = ToolOptions::new(
        name,
        format!("Tool {name}"),
        json!({"type": "object", "properties": {"q": {"type": "string"}}}),
        Arc::new(move |_, _| {
            let out = result_val.clone();
            Box::pin(async move { Ok(out) })
        }),
    );
    if let Some(k) = kind {
        opts = opts.with_kind(k);
    }
    if let Some(g) = group {
        opts = opts.with_group(g);
    }
    if let Some(d) = delivery {
        opts = opts.with_delivery(d);
    }
    define_tool(opts).unwrap()
}

/// Locate the Layer 7 `tool_changes_notice` synthetic pair (`assistant.toolCalls[0].name == "tool_changes_notice"`
/// followed by its paired `synthetic: true` `role == "tool"` receipt) and return its text content.
fn find_tool_changes_notice(msgs: &[Value]) -> Option<&str> {
    for pair in msgs.windows(2) {
        let a = &pair[0];
        let t = &pair[1];
        if a["role"] == "assistant"
            && a["synthetic"] == json!(true)
            && t["role"] == "tool"
            && t["synthetic"] == json!(true)
            && a["toolCalls"]
                .as_array()
                .and_then(|arr| arr.first())
                .and_then(|tc| tc["name"].as_str())
                == Some("tool_changes_notice")
        {
            return t["content"].as_str();
        }
    }
    None
}

/// Find the last non-synthetic `role == "tool"` receipt content in wire `messages`.
fn last_domain_tool_receipt(msgs: &[Value]) -> Option<&str> {
    msgs.iter()
        .rfind(|m| m["role"] == "tool" && m["synthetic"] != json!(true))
        .and_then(|m| m["content"].as_str())
}

#[tokio::test]
async fn v080_taxonomy_validation_group_partition_kind_inference_and_conflicts() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Reserved name `tool_changes_notice` -> 400 reserved-tool-name.
    let err = define_tool(ToolOptions::new(
        "tool_changes_notice",
        "bad",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
    ))
    .err()
    .unwrap();
    assert_eq!(err.code, "reserved-tool-name");
    assert_eq!(err.status, 400);

    // 2. Invalid kind & group regexes -> 400 invalid-tool.
    let bad_kind = define_tool(
        ToolOptions::new(
            "ok_name",
            "bad kind",
            json!({"type": "object"}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
        )
        .with_kind("UPPER_BAD"),
    )
    .err()
    .unwrap();
    assert_eq!(bad_kind.code, "invalid-tool");
    assert_eq!(bad_kind.status, 400);

    let bad_group = define_tool(
        ToolOptions::new(
            "ok_name",
            "bad group",
            json!({"type": "object"}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
        )
        .with_group("-bad-leading-dash"),
    )
    .err()
    .unwrap();
    assert_eq!(bad_group.code, "invalid-tool");

    // 3. Invalid `Profile.tool_pool.groups` wildcard -> 400 invalid-profile.
    let mut bad_prof = ProfileOptions::new("main", "sys", "prov/fast");
    bad_prof.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Dynamic,
        groups: vec!["mcp:*:nested".into()],
        ..Default::default()
    });
    let err = define_profile(bad_prof).err().unwrap();
    assert_eq!(err.code, "invalid-profile");
    assert_eq!(err.status, 400);

    // 4. Core `registered_tools` with `group != "default"` -> 400 invalid-tool.
    let prof_ok = define_profile(ProfileOptions::new("main", "sys", "prov/fast")).unwrap();
    let mut opts = AgentServerOptions::new(
        dir.path().join("s1"),
        vec![prof_ok.clone()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![make_tool_with_opts(
        "t_non_default",
        None,
        Some("mcp:gh"),
        None,
        json!({}),
    )];
    let err = create_agent_server(opts).err().unwrap();
    assert_eq!(err.code, "invalid-tool");

    // 5. Dynamic `tool_groups` key `"default"` or invalid regex -> 400 invalid-tool.
    let mut opts = AgentServerOptions::new(
        dir.path().join("s2"),
        vec![prof_ok.clone()],
        vec![default_provider()],
    );
    opts.tool_groups.insert(
        "default".into(),
        ToolGroupUpdate::new(vec![make_tool("g1", json!({}))]),
    );
    assert_eq!(create_agent_server(opts).err().unwrap().code, "invalid-tool");

    let mut opts = AgentServerOptions::new(
        dir.path().join("s3"),
        vec![prof_ok.clone()],
        vec![default_provider()],
    );
    opts.tool_groups.insert(
        "bad group!".into(),
        ToolGroupUpdate::new(vec![make_tool("g1", json!({}))]),
    );
    assert_eq!(create_agent_server(opts).err().unwrap().code, "invalid-tool");

    // 6. Group kind inference: mixed tool kinds without explicit group.kind -> 400 invalid-tool.
    let mut opts = AgentServerOptions::new(
        dir.path().join("s4"),
        vec![prof_ok.clone()],
        vec![default_provider()],
    );
    opts.tool_groups.insert(
        "mcp:mix".into(),
        ToolGroupUpdate::new(vec![
            make_tool_with_opts("tm1", Some("mcp"), None, None, json!({})),
            make_tool_with_opts("tm2", Some("plugin"), None, None, json!({})),
        ]),
    );
    assert_eq!(create_agent_server(opts).err().unwrap().code, "invalid-tool");

    // 7. Cross-group duplicate tool name -> 409 tool-name-conflict with details.
    let mut opts = AgentServerOptions::new(
        dir.path().join("s5"),
        vec![prof_ok.clone()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![make_tool("dup_t", json!({}))];
    opts.tool_groups.insert(
        "mcp:dup".into(),
        ToolGroupUpdate::new(vec![make_tool("dup_t", json!({}))]),
    );
    let err = create_agent_server(opts).err().unwrap();
    assert_eq!(err.code, "tool-name-conflict");
    assert_eq!(err.status, 409);
    let details = err.details.unwrap();
    assert_eq!(details["tool"], json!("dup_t"));
    assert_eq!(details["existingGroup"], json!("default"));
    assert_eq!(details["incomingGroup"], json!("mcp:dup"));

    // 8. Profile.tools / deferred_tools / serial_tools referencing dynamic group tool -> 400 tool-not-registered.
    for case in ["tools", "deferred", "serial"] {
        let mut p = ProfileOptions::new("main", "sys", "prov/fast");
        p.tools = vec!["core_t".into(), "dyn_t".into()];
        if case == "deferred" {
            p.deferred_tools = vec!["dyn_t".into()];
        } else if case == "serial" {
            p.tool_scheduling = Some(ToolSchedulingOptions {
                max_concurrent_tools: None,
                serial_tools: vec!["dyn_t".into()],
            });
        }
        let mut opts = AgentServerOptions::new(
            dir.path().join(format!("s_ref_{case}")),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.registered_tools = vec![make_tool("core_t", json!({}))];
        opts.tool_groups.insert(
            "mcp:dyn".into(),
            ToolGroupUpdate::new(vec![make_tool("dyn_t", json!({}))]),
        );
        let err = create_agent_server(opts).err().unwrap();
        assert_eq!(err.code, "tool-not-registered", "failed for case={case}");
        assert_eq!(err.status, 400);
    }

    // 9. Successful startup with inferred group kinds ("mcp" vs default "custom") + `server.list_tools`.
    let mut p = ProfileOptions::new("main", "sys", "prov/fast");
    p.tools = vec!["core_t".into()];
    let mut opts = AgentServerOptions::new(
        dir.path().join("s_ok"),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![make_tool("core_t", json!({}))];
    opts.tool_groups.insert(
        "mcp:gh".into(),
        ToolGroupUpdate::new(vec![make_tool_with_opts(
            "gh_pr",
            Some("mcp"),
            None,
            None,
            json!({}),
        )]),
    );
    opts.tool_groups.insert(
        "ext:plain".into(),
        ToolGroupUpdate::new(vec![make_tool("plain_op", json!({}))]).with_enabled(false),
    );
    let srv = create_agent_server(opts).unwrap();
    assert_eq!(srv.generation(), 1);

    // `owner: System` MUST return empty vec on server.list_tools!
    let sys_only = srv
        .list_tools(Some(ToolListFilter {
            owner: Some(ToolOwner::System),
            ..Default::default()
        }))
        .unwrap();
    assert!(sys_only.is_empty());

    let all = srv.list_tools(None).unwrap();
    assert_eq!(all.len(), 3);
    let core_entry = all.iter().find(|e| e.name == "core_t").unwrap();
    assert_eq!(core_entry.group, "default");
    assert_eq!(core_entry.kind, "custom");
    assert_eq!(core_entry.delivery, ToolDelivery::Eager);
    assert!(core_entry.enabled);

    let gh_entry = all.iter().find(|e| e.name == "gh_pr").unwrap();
    assert_eq!(gh_entry.group, "mcp:gh");
    assert_eq!(gh_entry.kind, "mcp");
    assert_eq!(gh_entry.delivery, ToolDelivery::Deferred);
    assert!(gh_entry.enabled);

    let plain_entry = all.iter().find(|e| e.name == "plain_op").unwrap();
    assert_eq!(plain_entry.group, "ext:plain");
    assert_eq!(plain_entry.kind, "custom");
    assert!(!plain_entry.enabled);

    let mcp_filtered = srv
        .list_tools(Some(ToolListFilter {
            kind: Some("mcp".into()),
            ..Default::default()
        }))
        .unwrap();
    assert_eq!(mcp_filtered.len(), 1);
    assert_eq!(mcp_filtered[0].name, "gh_pr");

    srv.close().await;
}

#[tokio::test]
async fn v080_schema_v5_rejection_before_conversation_parsing() {
    assert_eq!(SESSION_SCHEMA_VERSION, 6);
    let dir = tempfile::tempdir().unwrap();
    let prof = define_profile(ProfileOptions::new("main", "sys", "prov/fast")).unwrap();
    let opts = AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()]);
    let srv = create_agent_server(opts).unwrap();

    for (sid, found_ver) in [("legacy-v4", 4u64), ("legacy-v5", 5u64), ("future-v99", 99u64)] {
        // Create an authentic journal, close it, then rewrite `schemaVersion` & replace `toolPool` with legacy `birthTools`!
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some(sid.into());
        let s = srv.create_session(cs).await.unwrap();
        s.close().await;

        let sess_dir = dir.path().join("sessions").join(sid);
        let idx_dir = sess_dir.join("index");
        if idx_dir.exists() {
            fs::remove_dir_all(&idx_dir).unwrap();
        }
        let jpath = sess_dir.join("journal.jsonl");
        let raw = fs::read_to_string(&jpath).unwrap();
        let mut rewritten_lines = Vec::new();
        for line in raw.lines() {
            let mut obj: Value = serde_json::from_str(line).unwrap();
            if let Some(changes) = obj.get_mut("changes").and_then(Value::as_array_mut) {
                for ch in changes {
                    if ch["id"] == "session:meta" {
                        ch["value"]["schemaVersion"] = json!(found_ver);
                    } else if ch["id"] == "conversation:main" {
                        if let Some(m) = ch["value"].as_object_mut() {
                            m.remove("toolPool");
                            m.insert("birthTools".into(), json!(["legacy_tool"]));
                        }
                    }
                }
            }
            rewritten_lines.push(obj.to_string());
        }
        fs::write(&jpath, format!("{}\n", rewritten_lines.join("\n"))).unwrap();

        let err_open = srv.open_session(sid).await.err().unwrap();
        assert_eq!(err_open.code, "session-schema-unsupported");
        assert_eq!(err_open.status, 409);
        assert_eq!(
            err_open.details.unwrap(),
            json!({"found": found_ver, "supported": 6})
        );

        let err_fork = srv
            .fork_session(sid, ForkSessionOptions::default())
            .await
            .err()
            .unwrap();
        assert_eq!(err_fork.code, "session-schema-unsupported");
        assert_eq!(err_fork.status, 409);
        assert_eq!(
            err_fork.details.unwrap(),
            json!({"found": found_ver, "supported": 6})
        );

        let err_del = srv.delete_session(sid).await.err().unwrap();
        assert_eq!(err_del.code, "session-schema-unsupported");
        assert_eq!(err_del.status, 409);
        assert_eq!(
            err_del.details.unwrap(),
            json!({"found": found_ver, "supported": 6})
        );
    }

    srv.close().await;
}

#[tokio::test]
async fn v080_neutral_tool_pool_directive_narrowing_and_delegation_algebra() {
    let dir = tempfile::tempdir().unwrap();

    let mut p_dyn = ProfileOptions::new("dyn_root", "Dynamic root", "prov/fast");
    p_dyn.tools = vec!["core_a".into(), "core_b".into()];
    p_dyn.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Dynamic,
        groups: vec!["mcp:*".into()],
        dynamic_delivery: ToolDelivery::Eager,
        discovery: ToolDiscoveryMode::Auto,
    });
    p_dyn.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["dyn_child".into(), "locked_child".into()],
        max_depth: 3,
        max_active_children: 8,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_dyn_child = ProfileOptions::new("dyn_child", "Dynamic child", "prov/fast");
    p_dyn_child.tools = vec!["core_a".into(), "core_c".into()];
    p_dyn_child.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Dynamic,
        groups: vec!["mcp:github*".into(), "db:*".into()],
        dynamic_delivery: ToolDelivery::Eager,
        discovery: ToolDiscoveryMode::Auto,
    });
    p_dyn_child.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["dyn_child".into(), "locked_child".into()],
        max_depth: 2,
        max_active_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_locked = ProfileOptions::new("locked_child", "Locked sandbox", "prov/fast");
    p_locked.tools = vec!["core_a".into()];
    // Default tool_pool mode is Locked!

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().unwrap()["content"].as_str().unwrap_or("");
        if last == "SPAWN_DYN" {
            return Ok(tool_reply(vec![json!({
                "id": "sp1",
                "name": "conversation_spawn",
                "arguments": {"profileId": "dyn_child", "prompt": "hi child"},
            })]));
        }
        if last == "SPAWN_DYN_NARROW" {
            return Ok(tool_reply(vec![json!({
                "id": "sp2",
                "name": "conversation_spawn",
                "arguments": {"profileId": "dyn_child", "prompt": "hi narrow", "tools": ["core_a"]},
            })]));
        }
        if last == "SPAWN_LOCKED" {
            return Ok(tool_reply(vec![json!({
                "id": "sp3",
                "name": "conversation_spawn",
                "arguments": {"profileId": "locked_child", "prompt": "hi locked"},
            })]));
        }
        Ok(text_reply("ok"))
    });

    let mut srv_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_dyn).unwrap(),
            define_profile(p_dyn_child).unwrap(),
            define_profile(p_locked).unwrap(),
        ],
        vec![default_provider()],
    );
    srv_opts.registered_tools = vec![
        make_tool("core_a", json!({"ok": 1})),
        make_tool("core_b", json!({"ok": 2})),
        make_tool("core_c", json!({"ok": 3})),
    ];
    srv_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);

    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("dyn_root"))
        .await
        .unwrap();

    // Root dynamic omits `allowedTools` and `allowedGroups`, and omits `activeBinding.tools`.
    let main_rec = sess.conversation("main").unwrap().record().unwrap();
    assert_eq!(main_rec["toolPool"], json!({"mode": "dynamic"}));
    assert!(main_rec["activeBinding"].get("tools").is_none());

    // Create a locked sandbox sibling from host.
    let mut sb_opts = CreateConversationOptions::new("locked_child");
    sb_opts.conversation_id = Some("sandbox".into());
    sb_opts.retention = Some("persistent".into());
    let sb = sess.conversations().create(sb_opts).await.unwrap();
    assert_eq!(
        sb.record().unwrap()["toolPool"],
        json!({"mode": "locked", "tools": ["core_a"]})
    );

    // Hot-inject `mcp:github` (matches `mcp:*`), standby `mcp:standby` (`enabled: false`), and `db:pg` (outside `mcp:*`).
    let upd = srv
        .update_surface(
            UpdateSurfacePatch::new()
                .with_tool_group(
                    "mcp:github",
                    ToolGroupUpdate::new(vec![make_tool_with_opts(
                        "gh_pr",
                        Some("mcp"),
                        None,
                        None,
                        json!({"pr": 1}),
                    )]),
                )
                .with_tool_group(
                    "mcp:standby",
                    ToolGroupUpdate::new(vec![make_tool_with_opts(
                        "sb_tool",
                        Some("mcp"),
                        None,
                        None,
                        json!({}),
                    )])
                    .with_enabled(false),
                )
                .with_tool_group(
                    "db:pg",
                    ToolGroupUpdate::new(vec![make_tool("pg_query", json!({}))]),
                ),
        )
        .await
        .unwrap();
    assert!(upd.changed);

    // `main` gets `gh_pr` (not `pg_query`); `sandbox` remains strictly locked to `core_a` even if memory tries Enabled!
    sess.set_overrides(
        SessionOverridesPatch::new().with_group("mcp:standby", ToolOverrideState::Enabled),
        OverrideScope::Memory,
    )
    .await
    .unwrap();
    let main_tools = sess.list_tools(Some("main"), None).unwrap();
    assert_eq!(
        main_tools.iter().find(|t| t.name == "gh_pr").unwrap().status,
        ToolStatus::Active
    );
    assert_eq!(
        main_tools.iter().find(|t| t.name == "sb_tool").unwrap().status,
        ToolStatus::Active
    );
    assert_eq!(
        main_tools.iter().find(|t| t.name == "pg_query").unwrap().status,
        ToolStatus::OutsidePool
    );
    let sb_tools = sess.list_tools(Some("sandbox"), None).unwrap();
    assert_eq!(
        sb_tools.iter().find(|t| t.name == "gh_pr").unwrap().status,
        ToolStatus::OutsidePool
    );
    assert_eq!(
        sb_tools.iter().find(|t| t.name == "sb_tool").unwrap().status,
        ToolStatus::OutsidePool
    );
    sess.set_overrides(
        SessionOverridesPatch::new().with_group("mcp:standby", ToolOverrideState::Inherit),
        OverrideScope::Memory,
    )
    .await
    .unwrap();

    // Directive narrowing: valid subset succeeds, out-of-pool fails with 403 tool-outside-pool!
    let main_h = sess.conversation("main").unwrap();
    let err = main_h
        .directive(
            "steer",
            vec![DirectiveBehavior::Tools(Some(vec!["core_a".into(), "pg_query".into()])).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(err.code, "tool-outside-pool");
    assert_eq!(err.status, 403);

    main_h
        .directive(
            "steer",
            vec![DirectiveBehavior::Tools(Some(vec!["core_a".into(), "gh_pr".into()])).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        main_h.record().unwrap()["activeBinding"]["tools"],
        json!(["core_a", "gh_pr"])
    );
    let narrowed_list = sess.list_tools(Some("main"), None).unwrap();
    assert_eq!(
        narrowed_list.iter().find(|t| t.name == "core_b").unwrap().status,
        ToolStatus::NarrowedByBinding
    );

    // Clearing narrowing with `Tools(None)` (`tools: null`) restores full toolPool!
    main_h
        .directive(
            "steer",
            vec![DirectiveBehavior::Tools(None).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(main_h.record().unwrap()["activeBinding"].get("tools").is_none());
    let restored_list = sess.list_tools(Some("main"), None).unwrap();
    assert_eq!(
        restored_list.iter().find(|t| t.name == "core_b").unwrap().status,
        ToolStatus::Active
    );

    // Delegation algebra via `conversation_spawn`:
    // Even if `main` has memory overrides disabled, delegation uses ONLY `parentBoundary`!
    sess.set_overrides(
        SessionOverridesPatch::new().with_group("mcp:github", ToolOverrideState::Disabled),
        OverrideScope::Memory,
    )
    .await
    .unwrap();
    main_h.submit("SPAWN_DYN", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    main_h.submit("SPAWN_DYN_NARROW", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    main_h.submit("SPAWN_LOCKED", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let convs = sess.conversations().list().unwrap();
    let mut dyn_children: Vec<Value> = convs
        .iter()
        .filter(|c| c["parentId"] == json!("main") && c["profileKey"] == json!("dyn_child"))
        .cloned()
        .collect();
    assert_eq!(dyn_children.len(), 2);
    dyn_children.sort_by_key(|c| c["toolPool"]["mode"].as_str().unwrap_or("").to_owned());
    let c_dyn = &dyn_children[0];
    assert_eq!(
        c_dyn["toolPool"],
        json!({
            "mode": "dynamic",
            "allowedTools": ["core_a"],
            "allowedGroups": ["mcp:github*"],
        })
    );
    let c_narrow = &dyn_children[1];
    assert_eq!(
        c_narrow["toolPool"],
        json!({"mode": "locked", "tools": ["core_a"]})
    );

    let c_locked = convs
        .iter()
        .find(|c| c["parentId"] == json!("main") && c["profileKey"] == json!("locked_child"))
        .unwrap();
    assert_eq!(
        c_locked["toolPool"],
        json!({"mode": "locked", "tools": ["core_a"]})
    );

    // Reparent locked child under dynamic child -> NEVER widens or converts locked -> dynamic!
    let c_locked_id = c_locked["conversationId"].as_str().unwrap();
    let c_dyn_id = c_dyn["conversationId"].as_str().unwrap();
    let rep = sess
        .conversations()
        .reparent(c_locked_id, c_dyn_id)
        .await
        .unwrap();
    assert_eq!(rep["toolPool"], json!({"mode": "locked", "tools": ["core_a"]}));

    srv.close().await;
}

#[tokio::test]
async fn v080_update_surface_concurrency_closure_refresh_retired_drain_and_referential_integrity() {
    let dir = tempfile::tempdir().unwrap();

    let mut p_root = ProfileOptions::new("root", "Root", "prov/fast");
    p_root.models.allowed = Some(vec!["prov/fast".into(), "prov/smart".into()]);
    p_root.tools = vec!["core_t".into()];
    p_root.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Dynamic,
        groups: vec!["mcp:*".into()],
        dynamic_delivery: ToolDelivery::Eager,
        discovery: ToolDiscoveryMode::Auto,
    });
    p_root.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker_old".into(), "worker_spawn".into()],
        max_depth: 2,
        max_active_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        allow_communication: Some(true),
        ..Default::default()
    });

    let p_worker_old = ProfileOptions::new("worker_old", "Old worker", "prov/fast");
    let p_worker_spawn = ProfileOptions::new("worker_spawn", "Spawn worker", "prov/fast");

    // Gate for old closure call so we can test `retired.await` deterministically.
    let old_entered = Arc::new(tokio::sync::Notify::new());
    let old_release = Arc::new(tokio::sync::Notify::new());
    let old_calls = Arc::new(AtomicUsize::new(0));
    let new_calls = Arc::new(AtomicUsize::new(0));

    let oe = Arc::clone(&old_entered);
    let or = Arc::clone(&old_release);
    let oc = Arc::clone(&old_calls);
    let gh_v1 = define_tool(
        ToolOptions::new(
            "gh_op",
            "GitHub op",
            json!({"type": "object", "properties": {}}),
            Arc::new(move |_, _| {
                let oe = Arc::clone(&oe);
                let or = Arc::clone(&or);
                let oc = Arc::clone(&oc);
                Box::pin(async move {
                    oc.fetch_add(1, Ordering::SeqCst);
                    oe.notify_one();
                    or.notified().await;
                    Ok(json!({"impl": "v1"}))
                })
            }),
        )
        .with_kind("mcp"),
    )
    .unwrap();

    let nc = Arc::clone(&new_calls);
    let gh_v2 = define_tool(
        ToolOptions::new(
            "gh_op",
            "GitHub op",
            json!({"type": "object", "properties": {}}),
            Arc::new(move |_, _| {
                let nc = Arc::clone(&nc);
                Box::pin(async move {
                    nc.fetch_add(1, Ordering::SeqCst);
                    Ok(json!({"impl": "v2"}))
                })
            }),
        )
        .with_kind("mcp"),
    )
    .unwrap();

    let spawn_entered = Arc::new(tokio::sync::Notify::new());
    let spawn_release = Arc::new(tokio::sync::Notify::new());
    let se = Arc::clone(&spawn_entered);
    let sr = Arc::clone(&spawn_release);

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_user_idx = msgs
            .iter()
            .rposition(|m| m["role"] == "user")
            .unwrap_or(0);
        let has_tool_reply = msgs[last_user_idx..]
            .iter()
            .any(|m| m["role"] == "tool" && m["synthetic"] != json!(true));
        if has_tool_reply {
            return Ok(text_reply("after-tool"));
        }
        let last = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last == "CALL_GH" {
            return Ok(tool_reply(vec![json!({
                "id": "call_gh",
                "name": "gh_op",
                "arguments": {},
            })]));
        }
        if last == "SPAWN_PENDING" {
            return Ok(tool_reply(vec![json!({
                "id": "call_sp",
                "name": "conversation_spawn",
                "arguments": {"profileId": "worker_spawn", "prompt": "go"},
            })]));
        }
        Ok(text_reply("done"))
    });

    let core_tool = make_tool("core_t", json!({"ok": true}));
    let mut srv_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_root.clone()).unwrap(),
            define_profile(p_worker_old.clone()).unwrap(),
            define_profile(p_worker_spawn.clone()).unwrap(),
        ],
        vec![default_provider()],
    );
    srv_opts.registered_tools = vec![core_tool];
    srv_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    srv_opts.resolve_spawn = Some(Arc::new(move |ctx| {
        let se = Arc::clone(&se);
        let sr = Arc::clone(&sr);
        Box::pin(async move {
            if ctx.profile_id == "worker_spawn" {
                se.notify_one();
                sr.notified().await;
            }
            Ok(Some(
                SpawnResolution::new().with_metadata(json!({"spawned": true})),
            ))
        })
    }));

    let srv = Arc::new(create_agent_server(srv_opts).unwrap());
    let sess = srv
        .create_session(CreateSessionOptions::new("root"))
        .await
        .unwrap();

    // 1. Concurrent multi-task `update_surface` injecting two distinct MCP groups -> zero lost updates!
    let srv_a = Arc::clone(&srv);
    let srv_b = Arc::clone(&srv);
    let (res_a, res_b) = tokio::join!(
        async move {
            srv_a
                .update_surface(UpdateSurfacePatch::new().with_tool_group(
                    "mcp:github",
                    ToolGroupUpdate::new(vec![gh_v1]),
                ))
                .await
                .unwrap()
        },
        async move {
            srv_b
                .update_surface(UpdateSurfacePatch::new().with_tool_group(
                    "mcp:slack",
                    ToolGroupUpdate::new(vec![make_tool_with_opts(
                        "slack_post",
                        Some("mcp"),
                        None,
                        None,
                        json!({"sent": true}),
                    )]),
                ))
                .await
                .unwrap()
        }
    );
    assert!(res_a.changed && res_b.changed);
    let all_names: Vec<String> = srv
        .list_tools(None)
        .unwrap()
        .into_iter()
        .map(|t| t.name)
        .collect();
    assert!(all_names.contains(&"gh_op".to_owned()));
    assert!(all_names.contains(&"slack_post".to_owned()));

    // 2. True no-op (identical descriptor & identical handler Arcs) -> changed: false, same generation.
    let gen_before = srv.generation();
    let noop = srv.update_surface(UpdateSurfacePatch::new()).await.unwrap();
    assert!(!noop.changed);
    assert_eq!(noop.generation, gen_before);

    // 3. Closure-refresh with IDENTICAL schema while old call is in-flight:
    //    - `changed == false`, same `generation`, ZERO `tools_changed` watch event,
    //    - `retired` stays pending while v1 runs, resolves once v1 finishes,
    //    - next call runs v2 closure!
    let mut watch = sess.watch(None).unwrap();
    let _snap = watch.next().await.unwrap().unwrap();

    let main_h = sess.conversation("main").unwrap();
    main_h.submit("CALL_GH", None).await.unwrap();
    old_entered.notified().await;
    assert_eq!(old_calls.load(Ordering::SeqCst), 1);

    // Also queue a followUp directive referencing `prov/smart` while active -> verify `409 model-in-use` on queued PendingDirective!
    main_h
        .directive(
            "followUp",
            vec![
                DirectiveBehavior::Model("prov/smart".into()).to_json(),
                DirectiveBehavior::Message("follow-up-msg".into()).to_json(),
            ],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
    let mut prov_no_smart_q = default_provider();
    prov_no_smart_q["models"] = json!([
        {"id": "fast", "contextTokens": 32768, "maxOutputTokens": 4096, "reasoningEfforts": ["low", "medium", "high"]}
    ]);
    let mut p_root_fast_only = p_root.clone();
    p_root_fast_only.models.allowed = Some(vec!["prov/fast".into()]);
    let err_queued_model = srv
        .update_surface(
            UpdateSurfacePatch::new()
                .with_providers(vec![prov_no_smart_q])
                .with_profiles(vec![
                    define_profile(p_root_fast_only).unwrap(),
                    define_profile(p_worker_old.clone()).unwrap(),
                    define_profile(p_worker_spawn.clone()).unwrap(),
                ]),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(err_queued_model.code, "model-in-use");
    assert_eq!(err_queued_model.status, 409);

    let swap_res = srv
        .update_surface(UpdateSurfacePatch::new().with_tool_group(
            "mcp:github",
            ToolGroupUpdate::new(vec![gh_v2]),
        ))
        .await
        .unwrap();
    assert!(!swap_res.changed, "same schema closure swap MUST report changed=false");
    assert_eq!(swap_res.generation, gen_before, "generation MUST NOT increment on closure-only swap");

    // `retired` MUST NOT resolve while v1 is still blocked!
    let mut retired_fut = swap_res.retired;
    let early = tokio::time::timeout(Duration::from_millis(60), &mut retired_fut).await;
    assert!(early.is_err(), "retired MUST stay pending while old closure is in-flight");

    // Release v1 -> `retired` resolves promptly!
    old_release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), retired_fut)
        .await
        .expect("retired MUST resolve once in-flight v1 completes");
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Call `gh_op` again -> executes v2 closure!
    main_h.submit("CALL_GH", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(new_calls.load(Ordering::SeqCst), 1);

    // Drain watch events and assert ZERO `tools_changed` was emitted by the closure-only swap!
    while let Ok(Some(Ok(ev))) =
        tokio::time::timeout(Duration::from_millis(30), watch.next()).await
    {
        assert_ne!(
            ev["type"],
            json!("tools_changed"),
            "closure-only swap MUST NOT emit tools_changed"
        );
    }

    // 4. Full-branch referential integrity (`409 surface-in-use` & `409 model-in-use`) on rewound dead branch!
    let pts0 = sess.safe_points(None).unwrap();
    let p0 = pts0.last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Switch main model back to `prov/fast`, create `worker_old` child, then rewind to `p0`
    // (remember `prov/smart` was active on the branch before `p0` and `worker_old` exists on the rewound branch!).
    let mut w_opts = CreateConversationOptions::new("worker_old");
    w_opts.conversation_id = Some("w1".into());
    w_opts.retention = Some("persistent".into());
    sess.conversations().create(w_opts).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.rewind(&p0, None, None).await.unwrap();

    // Deleting `worker_old` (only on rewound dead branch!) MUST fail with `409 surface-in-use`!
    let mut p_root_no_old = p_root.clone();
    p_root_no_old.delegation.as_mut().unwrap().allowed_profiles = vec!["worker_spawn".into()];
    let err_prof = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![
            define_profile(p_root_no_old).unwrap(),
            define_profile(p_worker_spawn.clone()).unwrap(),
        ]))
        .await
        .err()
        .unwrap();
    assert_eq!(err_prof.code, "surface-in-use");
    assert_eq!(err_prof.status, 409);

    // Tightening `root.models.allowed` to exclude `prov/smart` MUST fail with `409 model-in-use`!
    let mut p_root_tight = p_root.clone();
    p_root_tight.models.allowed = Some(vec!["prov/fast".into()]);
    let err_allowed = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![
            define_profile(p_root_tight).unwrap(),
            define_profile(p_worker_old.clone()).unwrap(),
            define_profile(p_worker_spawn.clone()).unwrap(),
        ]))
        .await
        .err()
        .unwrap();
    assert_eq!(err_allowed.code, "model-in-use");
    assert_eq!(err_allowed.status, 409);

    // 5. In-flight `pendingSpawn` barrier (`resolve_spawn` paused):
    //    `update_surface` trying to delete `worker_spawn` MUST fail with `409 surface-in-use`!
    main_h.submit("SPAWN_PENDING", None).await.unwrap();
    spawn_entered.notified().await;

    let mut p_root_no_sp = p_root.clone();
    p_root_no_sp.delegation.as_mut().unwrap().allowed_profiles = vec!["worker_old".into()];
    let err_sp = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![
            define_profile(p_root_no_sp).unwrap(),
            define_profile(p_worker_old.clone()).unwrap(),
        ]))
        .await
        .err()
        .unwrap();
    assert_eq!(err_sp.code, "surface-in-use");
    assert_eq!(err_sp.status, 409);

    spawn_release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    srv.close().await;
}

#[tokio::test]
async fn v080_two_phase_atomic_skill_refresh_and_cold_reopen_binding_advance() {
    let dir = tempfile::tempdir().unwrap();
    let alpha_v1 = SkillDefinition::new("alpha", "Alpha rules", "ALPHA V1 BODY");
    let alpha_v2 = SkillDefinition::new("alpha", "Alpha rules", "ALPHA V2 BODY");

    let make_prof = |id: &str, skills: Vec<String>, allow_ask: bool| {
        let mut p = ProfileOptions::new(id, format!("Inst {id}"), "prov/fast");
        p.tool_pool = Some(ToolPoolConfig {
            mode: ToolPoolMode::Dynamic,
            groups: vec!["mcp:*".into()],
            ..Default::default()
        });
        if allow_ask {
            p.human_interaction = Some(HumanInteractionOptions {
                allow_ask_user: true,
                ..Default::default()
            });
        }
        if !skills.is_empty() {
            let mut kn = KnowledgeOptions::new();
            kn.default_skills = skills;
            p.knowledge = Some(kn);
        }
        define_profile(p).unwrap()
    };

    // Create 3 sessions: `s_dyn` (uses mcp:github), `s_drift` (will drift structurally offline), `s_orphan` (profile deleted offline).
    let proto1 = MockProtocol::from_fn(|_| Ok(text_reply("ok")));
    let mut opts1 = AgentServerOptions::new(
        dir.path(),
        vec![
            make_prof("main", vec!["alpha".into()], false),
            make_prof("ephemeral_prof", vec![], false),
        ],
        vec![default_provider()],
    );
    opts1.skills = vec![alpha_v1.clone()];
    opts1.workspace_instructions = Some("WS_V1".into());
    opts1.tool_groups.insert(
        "mcp:github".into(),
        ToolGroupUpdate::new(vec![make_tool_with_opts(
            "gh_ls",
            Some("mcp"),
            None,
            None,
            json!([]),
        )]),
    );
    opts1.protocol = Some(Arc::clone(&proto1) as Arc<dyn Protocol>);

    let srv1 = create_agent_server(opts1).unwrap();
    let mut cs_dyn = CreateSessionOptions::new("main");
    cs_dyn.session_id = Some("s_dyn".into());
    let s_dyn = srv1.create_session(cs_dyn).await.unwrap();
    s_dyn.conversation("main").unwrap().submit("hi", None).await.unwrap();
    s_dyn.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let mut cs_drift = CreateSessionOptions::new("main");
    cs_drift.session_id = Some("s_drift".into());
    let _s_drift = srv1.create_session(cs_drift).await.unwrap();

    let mut cs_orphan = CreateSessionOptions::new("ephemeral_prof");
    cs_orphan.session_id = Some("s_orphan".into());
    let _s_orphan = srv1.create_session(cs_orphan).await.unwrap();
    srv1.close().await;

    // Cold restart #2 WITHOUT `mcp:github`, same structural surface -> `s_dyn` MUST remain `compatible: true`!
    let proto2 = MockProtocol::from_fn(|_| Ok(text_reply("ok2")));
    let mut opts2 = AgentServerOptions::new(
        dir.path(),
        vec![make_prof("main", vec!["alpha".into()], false)],
        vec![default_provider()],
    );
    opts2.skills = vec![alpha_v1.clone()];
    opts2.workspace_instructions = Some("WS_V1".into());
    opts2.protocol = Some(Arc::clone(&proto2) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(opts2).unwrap();

    let s_dyn2 = srv2.open_session("s_dyn").await.unwrap();
    assert_eq!(s_dyn2.implementation_info().unwrap()["compatible"], json!(true));
    srv2.close().await;

    // Cold restart #3 with structural drift (`allow_ask = true`) and without `ephemeral_prof`.
    let proto3 = MockProtocol::from_fn(|_| Ok(text_reply("ok3")));
    let mut opts3 = AgentServerOptions::new(
        dir.path(),
        vec![make_prof("main", vec!["alpha".into()], true)],
        vec![default_provider()],
    );
    opts3.skills = vec![alpha_v1.clone()];
    opts3.workspace_instructions = Some("WS_V2".into());
    opts3.protocol = Some(Arc::clone(&proto3) as Arc<dyn Protocol>);
    let srv3 = create_agent_server(opts3).unwrap();

    let s_drift = srv3.open_session("s_drift").await.unwrap();
    assert_eq!(s_drift.implementation_info().unwrap()["compatible"], json!(false));

    let s_orphan = srv3.open_session("s_orphan").await.unwrap();
    assert_eq!(s_orphan.implementation_info().unwrap()["compatible"], json!(false));
    assert!(s_orphan.conversation("main").unwrap().record().is_ok());
    // `rebind` on `s_orphan` (missing profile) MUST return `404 profile-not-found`!
    let imp_o = s_orphan.implementation_info().unwrap();
    let err_rebind = s_orphan
        .rebind(
            imp_o["commitSeq"].as_u64(),
            imp_o["availableHash"].as_str(),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(err_rebind.code, "profile-not-found");
    assert_eq!(err_rebind.status, 404);
    s_orphan.close().await;

    // Create fresh `s_live` that IS `compatible: true`.
    let mut cs_live = CreateSessionOptions::new("main");
    cs_live.session_id = Some("s_live".into());
    let s_live = srv3.create_session(cs_live).await.unwrap();
    assert_eq!(s_live.implementation_info().unwrap()["compatible"], json!(true));

    // Hot-update `workspace_instructions` to `WS_V3`:
    //   - `s_live` (was compatible: true) stays compatible!
    //   - `s_drift` (was compatible: false) is NEVER auto-rebound!
    let upd_ws = srv3
        .update_surface(UpdateSurfacePatch::new().with_workspace_instructions(Some("WS_V3".into())))
        .await
        .unwrap();
    assert!(upd_ws.changed);
    assert!(upd_ws.binding_failures.is_empty());
    assert_eq!(s_live.implementation_info().unwrap()["compatible"], json!(true));
    assert_eq!(
        s_drift.implementation_info().unwrap()["compatible"],
        json!(false),
        "cold-opened drifted session MUST NEVER be auto-rebound by update_surface"
    );

    s_live.conversation("main").unwrap().submit("check ws", None).await.unwrap();
    s_live.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let sys_text = proto3.requests.lock().unwrap().last().unwrap()["payload"]["messages"][0]["content"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(sys_text.contains("WS_V3"));
    assert!(sys_text.contains("ALPHA V1 BODY"));

    // Two-phase `refresh_open_session_skills`:
    // Phase 1 failure: removing registered `alpha` while profile references it -> abort atomically with zero mutation!
    let gen_before = srv3.generation();
    let err_sk = srv3
        .update_surface(
            UpdateSurfacePatch::new()
                .with_skills(vec![])
                .with_workspace_instructions(Some("WS_V4_ABORTED".into()))
                .with_refresh_open_session_skills(true),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(err_sk.code, "skill-not-registered");
    assert_eq!(srv3.generation(), gen_before);
    let live_dir = dir.path().join("sessions").join("s_live");
    for entry in fs::read_dir(&live_dir).unwrap() {
        let name = entry.unwrap().file_name().to_string_lossy().to_string();
        assert!(!name.contains(".tmp"), "leftover staging file: {name}");
    }

    // Update `alpha` body to V2 with `refresh_open_session_skills: true` -> `changed: true` & `skills_refreshed: true`!
    let upd_sk = srv3
        .update_surface(
            UpdateSurfacePatch::new()
                .with_skills(vec![alpha_v2.clone()])
                .with_refresh_open_session_skills(true),
        )
        .await
        .unwrap();
    assert!(upd_sk.changed, "updating skill body changes canonical surface descriptor");
    assert!(upd_sk.skills_refreshed);
    assert!(upd_sk.skill_refresh_failures.is_empty());

    // Pure `refresh_open_session_skills: true` with identical skills keeps surface generation unchanged!
    let upd_noop = srv3
        .update_surface(UpdateSurfacePatch::new().with_refresh_open_session_skills(true))
        .await
        .unwrap();
    assert!(!upd_noop.changed, "skill-only refresh keeps surface generation unchanged");
    assert!(upd_noop.skills_refreshed);

    // In-memory AND cold-reopened `s_live` MUST serve V2!
    s_live.conversation("main").unwrap().submit("check v2", None).await.unwrap();
    s_live.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let sys_v2 = proto3.requests.lock().unwrap().last().unwrap()["payload"]["messages"][0]["content"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(sys_v2.contains("ALPHA V2 BODY"));

    srv3.close().await;

    // Cold reopen #4 even when server registers V1 -> `s_live` loads V2 strictly from `skills.json` + `.skill-blobs/`!
    let proto4 = MockProtocol::from_fn(|_| Ok(text_reply("ok4")));
    let mut opts4 = AgentServerOptions::new(
        dir.path(),
        vec![make_prof("main", vec!["alpha".into()], true)],
        vec![default_provider()],
    );
    opts4.skills = vec![alpha_v1.clone()];
    opts4.workspace_instructions = Some("WS_V3".into());
    opts4.protocol = Some(Arc::clone(&proto4) as Arc<dyn Protocol>);
    let srv4 = create_agent_server(opts4).unwrap();
    let s_live4 = srv4.open_session("s_live").await.unwrap();
    assert_eq!(s_live4.implementation_info().unwrap()["compatible"], json!(true));
    s_live4.conversation("main").unwrap().submit("cold v2", None).await.unwrap();
    s_live4.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let sys_cold = proto4.requests.lock().unwrap().last().unwrap()["payload"]["messages"][0]["content"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(sys_cold.contains("ALPHA V2 BODY"));

    // Shrinking profile skills while `s_live4` still references `alpha` (including historical branch) MUST fail with `409 skill-in-use`!
    let err_in_use = srv4
        .update_surface(
            UpdateSurfacePatch::new()
                .with_profiles(vec![make_prof("main", vec![], true)])
                .with_refresh_open_session_skills(true),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(err_in_use.code, "skill-in-use");
    assert_eq!(err_in_use.status, 409);
    s_live4.close().await;

    // A session created with `skills: Some(vec![])` has `skills.json` materialized for `main` yet zero pinned refs:
    // emptying skills with `refresh_open_session_skills: true` succeeds and overwrites stale `skills.json`!
    let mut cs_od = CreateSessionOptions::new("main");
    cs_od.session_id = Some("s_od".into());
    cs_od.skills = Some(vec![]);
    let s_od = srv4.create_session(cs_od).await.unwrap();
    let od_dir = dir.path().join("sessions").join("s_od");
    assert!(od_dir.join("skills.json").is_file());
    let upd_empty = srv4
        .update_surface(
            UpdateSurfacePatch::new()
                .with_profiles(vec![make_prof("main", vec![], true)])
                .with_refresh_open_session_skills(true),
        )
        .await
        .unwrap();
    assert!(upd_empty.skills_refreshed);
    s_od.close().await;
    srv4.close().await;

    let proto5 = MockProtocol::from_fn(|_| Ok(text_reply("ok5")));
    let mut opts5 = AgentServerOptions::new(
        dir.path(),
        vec![make_prof("main", vec![], true)],
        vec![default_provider()],
    );
    opts5.workspace_instructions = Some("WS_V3".into());
    opts5.protocol = Some(Arc::clone(&proto5) as Arc<dyn Protocol>);
    let srv5 = create_agent_server(opts5).unwrap();
    let s_od5 = srv5.open_session("s_od").await.unwrap();
    let skills_json_val: Value =
        serde_json::from_str(&fs::read_to_string(od_dir.join("skills.json")).unwrap()).unwrap();
    assert_eq!(
        skills_json_val["skills"].as_object().unwrap().len(),
        0,
        "stale skills.json MUST be overwritten with empty skills map"
    );
    s_od5.close().await;
    srv5.close().await;
}

#[tokio::test]
async fn v080_three_layer_overrides_list_tools_rewind_fork_and_prefix_stability() {
    let dir = tempfile::tempdir().unwrap();

    let mut p_prefix = ProfileOptions::new("prefix_dyn", "Prefix test", "prov/fast");
    p_prefix.tools = vec!["core_b".into(), "core_a".into()];
    p_prefix.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Dynamic,
        groups: vec!["mcp:*".into()],
        dynamic_delivery: ToolDelivery::Deferred,
        discovery: ToolDiscoveryMode::Always,
    });

    let mut p_dyn = ProfileOptions::new("dyn", "Dynamic", "prov/fast");
    p_dyn.tools = vec![
        "core_b".into(),
        "core_a".into(),
        "core_def_z".into(),
        "core_def_a".into(),
    ];
    p_dyn.deferred_tools = vec!["core_def_z".into(), "core_def_a".into()];
    p_dyn.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Dynamic,
        groups: vec!["mcp:*".into()],
        dynamic_delivery: ToolDelivery::Deferred,
        discovery: ToolDiscoveryMode::Always,
    });

    // Background tool that stays running while its group is removed!
    let bg_started = Arc::new(tokio::sync::Notify::new());
    let bg_release = Arc::new(tokio::sync::Notify::new());
    let bgs = Arc::clone(&bg_started);
    let bgr = Arc::clone(&bg_release);
    let mut bg_tool_opts = ToolOptions::new(
        "dyn_bg_job",
        "Long bg job",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let bgs = Arc::clone(&bgs);
            let bgr = Arc::clone(&bgr);
            Box::pin(async move {
                bgs.notify_one();
                bgr.notified().await;
                Ok(json!({"finished": true}))
            })
        }),
    )
    .with_kind("mcp")
    .with_delivery(ToolDelivery::Eager);
    bg_tool_opts.background = Some(ToolBackground {
        foreground_timeout_ms: Some(100),
        max_lifetime_ms: Some(10_000),
        allow_detach: Some(true),
        kind: None,
    });
    let bg_tool = define_tool(bg_tool_opts).unwrap();

    let mut core_a_opts = ToolOptions::new(
        "core_a",
        "Core A",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"a": 1})) })),
    );
    core_a_opts.usage_prompt = Some("ALWAYS_USE_CORE_A_CAREFULLY".into());
    let core_a = define_tool(core_a_opts).unwrap();

    let search_step = Arc::new(AtomicUsize::new(0));
    let ss = Arc::clone(&search_step);
    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        let last_user_idx = msgs
            .iter()
            .rposition(|m| m["role"] == "user")
            .unwrap_or(0);
        let domain_tool_replies = msgs[last_user_idx..]
            .iter()
            .filter(|m| m["role"] == "tool" && m["synthetic"] != json!(true))
            .count();
        if last_user == "ADMIT_Z_THEN_A" {
            let step = ss.fetch_add(1, Ordering::SeqCst);
            if step == 0 {
                return Ok(tool_reply(vec![json!({
                    "id": "st_1",
                    "name": "search_tools",
                    "arguments": {"query": "core_def_z"},
                })]));
            }
            if step == 1 {
                return Ok(tool_reply(vec![json!({
                    "id": "st_2",
                    "name": "search_tools",
                    "arguments": {"query": "core_def_a"},
                })]));
            }
            return Ok(text_reply("admitted-both"));
        }
        if last_user == "RUN_BG" && domain_tool_replies == 0 {
            return Ok(tool_reply(vec![json!({
                "id": "bg_1",
                "name": "dyn_bg_job",
                "arguments": {},
            })]));
        }
        Ok(text_reply("ok"))
    });

    let mut srv_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_prefix).unwrap(), define_profile(p_dyn).unwrap()],
        vec![default_provider()],
    );
    srv_opts.registered_tools = vec![
        core_a,
        make_tool("core_b", json!({"b": 2})),
        make_tool("core_def_z", json!({"z": 1})),
        make_tool("core_def_a", json!({"a": 1})),
    ];
    srv_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);

    let srv = create_agent_server(srv_opts).unwrap();

    // 1. Prefix stability under `discovery: Always`:
    let s_pref = srv
        .create_session(CreateSessionOptions::new("prefix_dyn"))
        .await
        .unwrap();
    s_pref.conversation("main").unwrap().submit("t1", None).await.unwrap();
    s_pref.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let req1 = proto.requests.lock().unwrap().last().unwrap().clone();
    // Verify Layer 4b `usagePrompt` is retained in `system[0]`!
    assert!(
        req1["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("ALWAYS_USE_CORE_A_CAREFULLY")
    );

    // Inject deferred `mcp:gh` + standby `mcp:standby` (enabled: false) + outside `other:x`!
    srv.update_surface(
        UpdateSurfacePatch::new()
            .with_tool_group(
                "mcp:gh",
                ToolGroupUpdate::new(vec![
                    make_tool_with_opts("gh_issue", Some("mcp"), None, None, json!({})),
                    make_tool_with_opts("gh_pr", Some("mcp"), None, None, json!({})),
                ]),
            )
            .with_tool_group(
                "mcp:standby",
                ToolGroupUpdate::new(vec![make_tool_with_opts(
                    "sb_op",
                    Some("mcp"),
                    None,
                    Some(ToolDelivery::Eager),
                    json!({}),
                )])
                .with_enabled(false),
            )
            .with_tool_group(
                "other:x",
                ToolGroupUpdate::new(vec![make_tool("other_op", json!({}))]),
            ),
    )
    .await
    .unwrap();

    s_pref.conversation("main").unwrap().submit("t2", None).await.unwrap();
    s_pref.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let req2 = proto.requests.lock().unwrap().last().unwrap().clone();
    assert_eq!(
        req1["payload"]["tools"], req2["payload"]["tools"],
        "discovery: Always MUST keep outbound tools byte-identical when deferred MCP group arrives"
    );
    assert_eq!(
        req1["payload"]["messages"][0], req2["payload"]["messages"][0],
        "discovery: Always MUST keep system[0] byte-identical when deferred MCP group arrives"
    );
    // And verify `<tool_changes>` appeared as Layer 7 synthetic notice on Turn 2 with `search_tools` hint!
    let msgs2 = req2["payload"]["messages"].as_array().unwrap();
    let tc2_txt =
        find_tool_changes_notice(msgs2).expect("Turn 2 MUST carry <tool_changes>");
    assert!(tc2_txt.contains("Added groups: mcp:gh [mcp]"));
    assert!(!tc2_txt.contains("gh_issue"), "whole-group add MUST NOT expand tool names");
    assert!(
        tc2_txt.contains("Use search_tools"),
        "hint MUST appear when search_tools is mounted"
    );

    // 2. 3-Layer Overrides validation & precedence + `list_tools` 6 statuses!
    let err_sys = s_pref
        .set_overrides(
            SessionOverridesPatch::new().with_tool("search_tools", ToolOverrideState::Disabled),
            OverrideScope::Memory,
        )
        .await
        .err()
        .unwrap();
    assert_eq!(err_sys.code, "invalid-override");
    assert_eq!(err_sys.status, 400);

    let err_def = s_pref
        .set_overrides(
            SessionOverridesPatch::new().with_group("default", ToolOverrideState::Disabled),
            OverrideScope::Memory,
        )
        .await
        .err()
        .unwrap();
    assert_eq!(err_def.code, "invalid-override");

    // Pre-disable an unknown future group -> MUST succeed!
    s_pref
        .set_overrides(
            SessionOverridesPatch::new().with_group("mcp:future", ToolOverrideState::Disabled),
            OverrideScope::Memory,
        )
        .await
        .unwrap();

    // Session scope: disable `mcp:gh` and disable `core_b`.
    // Memory scope: try to enable `gh_pr` (MUST NOT bypass closed group `mcp:gh`!),
    //               enable `core_b` (DOES cancel session tool-level disable!),
    //               enable standby `mcp:standby` (DOES enable server standby group on dynamic!).
    s_pref
        .set_overrides(
            SessionOverridesPatch::new()
                .with_group("mcp:gh", ToolOverrideState::Disabled)
                .with_tool("core_b", ToolOverrideState::Disabled),
            OverrideScope::Session,
        )
        .await
        .unwrap();
    s_pref
        .set_overrides(
            SessionOverridesPatch::new()
                .with_tool("gh_pr", ToolOverrideState::Enabled)
                .with_tool("core_b", ToolOverrideState::Enabled)
                .with_group("mcp:standby", ToolOverrideState::Enabled),
            OverrideScope::Memory,
        )
        .await
        .unwrap();

    let entries = s_pref.list_tools(None, None).unwrap();
    let e_gh = entries.iter().find(|e| e.name == "gh_pr").unwrap();
    assert_eq!(e_gh.status, ToolStatus::DisabledBySession);
    assert_eq!(e_gh.override_scope, EffectiveOverrideScope::Session);
    let e_cb = entries.iter().find(|e| e.name == "core_b").unwrap();
    assert_eq!(e_cb.status, ToolStatus::Active);
    assert_eq!(e_cb.override_scope, EffectiveOverrideScope::Memory);
    let e_sb = entries.iter().find(|e| e.name == "sb_op").unwrap();
    assert_eq!(e_sb.status, ToolStatus::Active);
    assert_eq!(e_sb.override_scope, EffectiveOverrideScope::Memory);
    assert_eq!(
        entries.iter().find(|e| e.name == "other_op").unwrap().status,
        ToolStatus::OutsidePool
    );

    // Check `DisabledByServer` when standby override is cleared to Inherit!
    s_pref
        .set_overrides(
            SessionOverridesPatch::new().with_group("mcp:standby", ToolOverrideState::Inherit),
            OverrideScope::Memory,
        )
        .await
        .unwrap();
    let entries2 = s_pref.list_tools(None, None).unwrap();
    assert_eq!(
        entries2.iter().find(|e| e.name == "sb_op").unwrap().status,
        ToolStatus::DisabledByServer
    );

    // Global `update_surface` MUST preserve BOTH memory & session overrides!
    srv.update_surface(UpdateSurfacePatch::new().with_workspace_instructions(Some("KEEP_OV".into())))
        .await
        .unwrap();
    let ov_view = s_pref.overrides().unwrap();
    assert_eq!(
        ov_view.session.tool_groups.get("mcp:gh"),
        Some(&ToolOverrideState::Disabled)
    );
    assert_eq!(
        ov_view.memory.tools.get("core_b"),
        Some(&ToolOverrideState::Enabled)
    );

    // 3. `session` scope evolves with `rewind(point_id)` and is inherited by `fork_session(point_id)`;
    //    `memory` scope is unaffected by `rewind` and NOT inherited by `fork_session`!
    // Run a quick turn while `mcp:gh` is Disabled in session scope so a quiescent safe point P1 captures it!
    s_pref.conversation("main").unwrap().submit("capture p1", None).await.unwrap();
    s_pref.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let pts = s_pref.safe_points(None).unwrap();
    let p1 = pts.last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Reset `mcp:gh` to Inherit in session scope and run a turn so we move past P1.
    s_pref
        .set_overrides(
            SessionOverridesPatch::new().with_group("mcp:gh", ToolOverrideState::Inherit),
            OverrideScope::Session,
        )
        .await
        .unwrap();
    s_pref.conversation("main").unwrap().submit("after p1", None).await.unwrap();
    s_pref.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(s_pref.overrides().unwrap().session.tool_groups.is_empty());

    // Fork at P1 -> forked session inherits `mcp:gh: Disabled` in session scope, and empty memory scope!
    let mut fork_opts = ForkSessionOptions::default();
    fork_opts.point_id = Some(p1.clone());
    fork_opts.new_session_id = Some("forked-p1".into());
    let s_fork = srv.fork_session(s_pref.session_id(), fork_opts).await.unwrap();
    assert_eq!(
        s_fork.overrides().unwrap().session.tool_groups.get("mcp:gh"),
        Some(&ToolOverrideState::Disabled)
    );
    assert!(s_fork.overrides().unwrap().memory.tools.is_empty());
    // And verify `<tool_changes>` baseline on forked session aligns with P1:
    // At P1, `s_pref` had memory `core_b: Enabled` cancelling session `core_b: Disabled`;
    // `s_fork` inherits session overrides ONLY (not memory!), so Turn 1 on `s_fork` accurately reports `Removed tools: core_b`,
    // and Turn 2 on `s_fork` (unchanged) emits zero `<tool_changes>`!
    s_fork.conversation("main").unwrap().submit("fork check 1", None).await.unwrap();
    s_fork.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let fork_req1 = proto.requests.lock().unwrap().last().unwrap().clone();
    let fork_tc1 =
        find_tool_changes_notice(fork_req1["payload"]["messages"].as_array().unwrap())
            .expect("forked session drops memory core_b=Enabled so P1 diff reports Removed tools: core_b");
    assert!(fork_tc1.contains("Removed tools: core_b"));
    assert!(!fork_tc1.contains("mcp:gh"), "mcp:gh was already disabled at P1 so zero group diff");

    s_fork.conversation("main").unwrap().submit("fork check 2", None).await.unwrap();
    s_fork.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let fork_req2 = proto.requests.lock().unwrap().last().unwrap().clone();
    assert!(
        find_tool_changes_notice(fork_req2["payload"]["messages"].as_array().unwrap()).is_none(),
        "subsequent unchanged turn on forked session MUST emit zero <tool_changes>"
    );
    s_fork.close().await;

    // Rewind `s_pref` to P1 -> restores `mcp:gh: Disabled` in session scope while keeping memory `core_b: Enabled`!
    s_pref.rewind(&p1, None, None).await.unwrap();
    let ov_after_rw = s_pref.overrides().unwrap();
    assert_eq!(
        ov_after_rw.session.tool_groups.get("mcp:gh"),
        Some(&ToolOverrideState::Disabled)
    );
    assert_eq!(
        ov_after_rw.memory.tools.get("core_b"),
        Some(&ToolOverrideState::Enabled)
    );

    // 4. 4-segment outbound order + pure Journal `commit_seq` order for admitted deferred tools across cold reopen!
    let mut cs_ord = CreateSessionOptions::new("dyn");
    cs_ord.session_id = Some("s_order".into());
    let s_ord = srv.create_session(cs_ord).await.unwrap();
    srv.update_surface(
        UpdateSurfacePatch::new()
            .with_tool_group("mcp:bg", ToolGroupUpdate::new(vec![bg_tool]))
            .with_tool_group(
                "mcp:eager",
                ToolGroupUpdate::new(vec![
                    make_tool_with_opts("e_b", Some("mcp"), None, Some(ToolDelivery::Eager), json!({})),
                    make_tool_with_opts("e_a", Some("mcp"), None, Some(ToolDelivery::Eager), json!({})),
                ]),
            ),
    )
    .await
    .unwrap();

    // Admit `core_def_z` FIRST, then `core_def_a` SECOND!
    s_ord.conversation("main").unwrap().submit("ADMIT_Z_THEN_A", None).await.unwrap();
    s_ord.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Close & cold-reopen `s_order` and run another turn -> verify exact 4-segment order!
    s_ord.close().await;
    let s_ord2 = srv.open_session("s_order").await.unwrap();
    s_ord2.conversation("main").unwrap().submit("CHECK_ORDER", None).await.unwrap();
    s_ord2.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let ord_req = proto.requests.lock().unwrap().last().unwrap().clone();
    let wire_names: Vec<&str> = ord_req["payload"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        wire_names,
        vec![
            "core_b",
            "core_a",
            "read_artifact",
            "search_tools",
            "background_task",
            "dyn_bg_job",
            "e_a",
            "e_b",
            "core_def_z",
            "core_def_a",
        ]
    );
    let ord_entries = s_ord2.list_tools(None, None).unwrap();
    assert!(ord_entries.iter().find(|e| e.name == "core_def_z").unwrap().admitted);
    assert_eq!(
        ord_entries.iter().find(|e| e.name == "core_def_z").unwrap().status,
        ToolStatus::Active
    );

    // 5. `background_task` stays mounted while active background task exists even after `mcp:bg` is removed!
    s_ord2.conversation("main").unwrap().submit("RUN_BG", None).await.unwrap();
    bg_started.notified().await;
    srv.update_surface(UpdateSurfacePatch::new().remove_tool_group("mcp:bg"))
        .await
        .unwrap();
    let entries_during_bg = s_ord2.list_tools(None, None).unwrap();
    assert!(
        entries_during_bg
            .iter()
            .any(|e| e.name == "background_task" && e.owner == ToolOwner::System),
        "background_task MUST remain mounted while an active background task exists!"
    );
    bg_release.notify_one();
    s_ord2.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    srv.close().await;
}

#[tokio::test]
async fn v080_layer7_tool_changes_watch_events_turn_pinning_and_three_point_dispatch_recheck() {
    let dir = tempfile::tempdir().unwrap();

    let exec_count = Arc::new(AtomicUsize::new(0));
    let ec1 = Arc::clone(&exec_count);
    let make_gh_tool = |desc: &str, ec: Arc<AtomicUsize>| {
        define_tool(
            ToolOptions::new(
                "gh_write",
                desc,
                json!({"type": "object", "properties": {"id": {"type": "string"}}}),
                Arc::new(move |_, _| {
                    let ec = Arc::clone(&ec);
                    Box::pin(async move {
                        ec.fetch_add(1, Ordering::SeqCst);
                        Ok(json!({"wrote": true}))
                    })
                }),
            )
            .with_kind("mcp")
            .with_delivery(ToolDelivery::Eager),
        )
        .unwrap()
    };

    let approval_prompts = Arc::new(AtomicUsize::new(0));
    let ap_c = Arc::clone(&approval_prompts);

    let make_prof = |ap_c: Arc<AtomicUsize>| {
        let mut p = ProfileOptions::new("main", "Main", "prov/fast");
        p.tools = vec!["pin_tool".into()];
        p.tool_pool = Some(ToolPoolConfig {
            mode: ToolPoolMode::Dynamic,
            groups: vec!["mcp:*".into()],
            dynamic_delivery: ToolDelivery::Eager,
            discovery: ToolDiscoveryMode::Auto,
        });
        p.human_interaction = Some(HumanInteractionOptions {
            allow_ask_user: false,
            ask_timeout_ms: None,
            on_ask_timeout: None,
            approval_timeout_ms: Some(60_000),
            approval_policy: Some(ApprovalPolicy::Dynamic(Arc::new(move |_, ctx| {
                let ap_c = Arc::clone(&ap_c);
                Box::pin(async move {
                    ap_c.fetch_add(1, Ordering::SeqCst);
                    if ctx.name == "gh_write" {
                        ApprovalDecision::RequireApproval {
                            summary: Some("needs approval".into()),
                            metadata: None,
                        }
                    } else {
                        ApprovalDecision::Allow
                    }
                })
            }))),
        });
        p.task_board = Some(TaskBoardConfig::default());
        define_profile(p).unwrap()
    };

    let pin_entered = Arc::new(tokio::sync::Notify::new());
    let pin_release = Arc::new(tokio::sync::Notify::new());
    let pe = Arc::clone(&pin_entered);
    let pr = Arc::clone(&pin_release);
    let pin_tool = define_tool(ToolOptions::new(
        "pin_tool",
        "Pin test tool",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let pe = Arc::clone(&pe);
            let pr = Arc::clone(&pr);
            Box::pin(async move {
                pe.notify_one();
                pr.notified().await;
                Ok(json!({"pinned": true}))
            })
        }),
    ))
    .unwrap();

    let fail_once = Arc::new(AtomicBool::new(false));
    let p1_in_stream = Arc::new(tokio::sync::Notify::new());
    let p1_resume_stream = Arc::new(tokio::sync::Notify::new());
    let recorded_reqs: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));

    struct CustomProto {
        fail_once: Arc<AtomicBool>,
        p1_in_stream: Arc<tokio::sync::Notify>,
        p1_resume_stream: Arc<tokio::sync::Notify>,
        reqs: Arc<Mutex<Vec<Value>>>,
    }
    #[async_trait]
    impl Protocol for CustomProto {
        async fn stream(&self, request: Value) -> Result<ModelStream> {
            self.reqs.lock().unwrap().push(request.clone());
            let msgs = request["payload"]["messages"].as_array().unwrap();
            let last_user = msgs
                .iter()
                .rev()
                .find(|m| m["role"] == "user")
                .and_then(|m| m["content"].as_str())
                .unwrap_or("");
            let last_user_idx = msgs
                .iter()
                .rposition(|m| m["role"] == "user")
                .unwrap_or(0);
            let has_tool_in_this_turn = msgs[last_user_idx..]
                .iter()
                .any(|m| m["role"] == "tool" && m["synthetic"] != json!(true));

            if last_user == "RETRY_TEST" && self.fail_once.swap(false, Ordering::SeqCst) {
                return Err(Error::model("model-error", true));
            }
            if last_user == "PIN_TEST" && !has_tool_in_this_turn {
                let ev = json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "c_pin", "name": "pin_tool", "arguments": {}}],
                    "usage": {"input": 10, "output": 5},
                });
                return Ok(Box::pin(futures_util::stream::iter(vec![Ok(ev)])));
            }
            if last_user == "POINT1_DISABLE" && !has_tool_in_this_turn {
                self.p1_in_stream.notify_one();
                self.p1_resume_stream.notified().await;
                let ev = json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "c_p1", "name": "gh_write", "arguments": {"id": "1"}}],
                    "usage": {"input": 10, "output": 5},
                });
                return Ok(Box::pin(futures_util::stream::iter(vec![Ok(ev)])));
            }
            if (last_user == "POINT2_SCHEMA_CHANGE" || last_user == "POINT3_CRASH_RECOVERY")
                && !has_tool_in_this_turn
            {
                let ev = json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "c_p2", "name": "gh_write", "arguments": {"id": "2"}}],
                    "usage": {"input": 10, "output": 5},
                });
                return Ok(Box::pin(futures_util::stream::iter(vec![Ok(ev)])));
            }
            let ev = json!({
                "type": "result",
                "text": "final-reply",
                "stop": "stop",
                "usage": {"input": 10, "output": 5},
            });
            Ok(Box::pin(futures_util::stream::iter(vec![Ok(ev)])))
        }
    }

    let proto = Arc::new(CustomProto {
        fail_once: Arc::clone(&fail_once),
        p1_in_stream: Arc::clone(&p1_in_stream),
        p1_resume_stream: Arc::clone(&p1_resume_stream),
        reqs: Arc::clone(&recorded_reqs),
    });

    let mut srv_opts = AgentServerOptions::new(
        dir.path(),
        vec![make_prof(Arc::clone(&ap_c))],
        vec![default_provider()],
    );
    srv_opts.registered_tools = vec![pin_tool.clone()];
    srv_opts.workspace_instructions = Some("WS_PIN_OLD".into());
    srv_opts.tool_groups.insert(
        "mcp:gh".into(),
        ToolGroupUpdate::new(vec![
            make_gh_tool("GH write v1", Arc::clone(&ec1)),
            make_tool_with_opts("gh_read", Some("mcp"), None, Some(ToolDelivery::Eager), json!({})),
        ]),
    );
    srv_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);

    let srv = create_agent_server(srv_opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s_recheck".into());
    let sess = srv.create_session(cs).await.unwrap();

    // 1. Turn 1: MUST suppress `<tool_changes>`!
    let main_h = sess.conversation("main").unwrap();
    main_h.submit("turn 1", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let r1 = recorded_reqs.lock().unwrap().last().unwrap().clone();
    assert!(
        find_tool_changes_notice(r1["payload"]["messages"].as_array().unwrap()).is_none(),
        "Turn 1 MUST NOT emit <tool_changes>"
    );

    // 2. Turn-start core pin vs mid-turn dynamic `tool_groups` at next BoundaryCommit!
    main_h.submit("PIN_TEST", None).await.unwrap();
    pin_entered.notified().await;
    // Update BOTH core (`workspace_instructions`) AND dynamic (`mcp:midturn`) while `pin_tool` is running!
    srv.update_surface(
        UpdateSurfacePatch::new()
            .with_workspace_instructions(Some("WS_PIN_NEW".into()))
            .with_tool_group(
                "mcp:midturn",
                ToolGroupUpdate::new(vec![make_tool_with_opts(
                    "mid_op",
                    Some("mcp"),
                    None,
                    Some(ToolDelivery::Eager),
                    json!({}),
                )]),
            ),
    )
    .await
    .unwrap();
    pin_release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Step 2 of `PIN_TEST` MUST still see pinned `WS_PIN_OLD` (core pinned!) YET already see `mid_op` (dynamic live)!
    let r_pin_step2 = recorded_reqs.lock().unwrap().last().unwrap().clone();
    let pin_sys = r_pin_step2["payload"]["messages"][0]["content"]
        .as_str()
        .unwrap();
    assert!(pin_sys.contains("WS_PIN_OLD"), "core surface MUST stay pinned for running turn");
    assert!(!pin_sys.contains("WS_PIN_NEW"));
    assert!(
        r_pin_step2["payload"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "mid_op"),
        "dynamic tool group MUST take effect at next BoundaryCommit inside same turn"
    );

    // Next turn picks up `WS_PIN_NEW`!
    // Also test surviving-group internal diff (disable `gh_read` only) + 502 retry baseline preservation!
    let mut watch = sess.watch(None).unwrap();
    let _snap = watch.next().await.unwrap().unwrap();
    sess.set_overrides(
        SessionOverridesPatch::new().with_tool("gh_read", ToolOverrideState::Disabled),
        OverrideScope::Memory,
    )
    .await
    .unwrap();
    let tc_ev = tokio::time::timeout(Duration::from_secs(2), watch.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(tc_ev["type"], json!("tools_changed"));
    assert_eq!(tc_ev["removedTools"], json!(["gh_read"]));
    assert_eq!(tc_ev["disabledGroups"], json!([]));

    fail_once.store(true, Ordering::SeqCst);
    main_h.submit("RETRY_TEST", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let reqs = recorded_reqs.lock().unwrap();
    let attempt2 = &reqs[reqs.len() - 1];
    assert!(attempt2["payload"]["messages"][0]["content"]
        .as_str()
        .unwrap()
        .contains("WS_PIN_NEW"));
    let tc_txt = find_tool_changes_notice(attempt2["payload"]["messages"].as_array().unwrap())
        .expect("retried attempt MUST preserve <tool_changes>");
    assert!(tc_txt.contains("Removed tools: gh_read"));
    assert!(!tc_txt.contains("Use search_tools"), "no hint when search_tools unmounted");
    drop(reqs);

    // 3. Point 1 Pre-Dispatch Re-Check (before approval prompt!):
    let ap_before = approval_prompts.load(Ordering::SeqCst);
    main_h.submit("POINT1_DISABLE", None).await.unwrap();
    p1_in_stream.notified().await;
    sess.set_overrides(
        SessionOverridesPatch::new().with_tool("gh_write", ToolOverrideState::Disabled),
        OverrideScope::Memory,
    )
    .await
    .unwrap();
    p1_resume_stream.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        approval_prompts.load(Ordering::SeqCst),
        ap_before,
        "Point 1 MUST block BEFORE approval callback!"
    );
    assert_eq!(exec_count.load(Ordering::SeqCst), 0);
    let r_after_p1 = recorded_reqs.lock().unwrap().last().unwrap().clone();
    let p1_tool_msg =
        last_domain_tool_receipt(r_after_p1["payload"]["messages"].as_array().unwrap()).unwrap();
    assert!(p1_tool_msg.contains("tool-disabled"));

    // 4. Point 2 Pre-Dispatch Re-Check (inside `commit_mutex` after approval!):
    sess.set_overrides(
        SessionOverridesPatch::new().with_tool("gh_write", ToolOverrideState::Inherit),
        OverrideScope::Memory,
    )
    .await
    .unwrap();
    main_h.submit("POINT2_SCHEMA_CHANGE", None).await.unwrap();
    let iid = loop {
        let pending = sess.interactions().list_pending(None).unwrap();
        if let Some(item) = pending.first() {
            break item["interactionId"].as_str().unwrap().to_owned();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    srv.update_surface(UpdateSurfacePatch::new().with_tool_group(
        "mcp:gh",
        ToolGroupUpdate::new(vec![make_gh_tool("GH write v2 SCHEMA CHANGED", Arc::clone(&ec1))]),
    ))
    .await
    .unwrap();
    sess.interactions()
        .resolve(&iid, json!({"approved": true}))
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        exec_count.load(Ordering::SeqCst),
        0,
        "Point 2 MUST prevent host execution on tool-changed"
    );
    let r_after_p2 = recorded_reqs.lock().unwrap().last().unwrap().clone();
    let p2_tool_msg =
        last_domain_tool_receipt(r_after_p2["payload"]["messages"].as_array().unwrap()).unwrap();
    assert!(p2_tool_msg.contains("tool-changed"));

    // 5. Point 3 Pre-Dispatch Re-Check (crash recovery `recover()` resuming unexpired `tool_approval`!):
    main_h.submit("POINT3_CRASH_RECOVERY", None).await.unwrap();
    let iid3 = loop {
        let pending = sess.interactions().list_pending(None).unwrap();
        if let Some(item) = pending.first() {
            break item["interactionId"].as_str().unwrap().to_owned();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };

    // Snapshot raw journal.jsonl while pending `tool_approval` is live to simulate hard crash!
    let crash_dir = tempfile::tempdir().unwrap();
    let src_sess_dir = dir.path().join("sessions").join("s_recheck");
    let dst_sess_dir = crash_dir.path().join("sessions").join("s_recheck");
    fs::create_dir_all(&dst_sess_dir).unwrap();
    fs::copy(
        src_sess_dir.join("journal.jsonl"),
        dst_sess_dir.join("journal.jsonl"),
    )
    .unwrap();

    // Cleanly deny & close original server.
    sess.interactions()
        .resolve(&iid3, json!({"approved": false}))
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    srv.close().await;

    // Restart fresh server on `crash_dir` with `gh_write` schema CHANGED to v3!
    let ec3 = Arc::new(AtomicUsize::new(0));
    let ap3 = Arc::new(AtomicUsize::new(0));
    let reqs3: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let proto3 = Arc::new(CustomProto {
        fail_once: Arc::new(AtomicBool::new(false)),
        p1_in_stream: Arc::new(tokio::sync::Notify::new()),
        p1_resume_stream: Arc::new(tokio::sync::Notify::new()),
        reqs: Arc::clone(&reqs3),
    });
    let mut srv3_opts = AgentServerOptions::new(
        crash_dir.path(),
        vec![make_prof(ap3)],
        vec![default_provider()],
    );
    srv3_opts.registered_tools = vec![pin_tool];
    srv3_opts.workspace_instructions = Some("WS_PIN_NEW".into());
    srv3_opts.tool_groups.insert(
        "mcp:gh".into(),
        ToolGroupUpdate::new(vec![make_gh_tool("GH write v3 CRASH CHANGED", Arc::clone(&ec3))]),
    );
    srv3_opts.protocol = Some(proto3 as Arc<dyn Protocol>);
    let srv3 = create_agent_server(srv3_opts).unwrap();
    let sess3 = srv3.open_session("s_recheck").await.unwrap();
    sess3.recover().await.unwrap();

    // Approve recovered pending interaction -> Point 3 MUST block with `tool-changed`, zero host execution!
    sess3
        .interactions()
        .resolve(&iid3, json!({"approved": true}))
        .await
        .unwrap();
    sess3.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        ec3.load(Ordering::SeqCst),
        0,
        "Point 3 MUST prevent host execution after recovery!"
    );
    let r_after_p3 = reqs3.lock().unwrap().last().unwrap().clone();
    let p3_tool_msg =
        last_domain_tool_receipt(r_after_p3["payload"]["messages"].as_array().unwrap()).unwrap();
    assert!(p3_tool_msg.contains("tool-changed"));

    srv3.close().await;
}

#[tokio::test]
async fn v080_sideband_tools_mode_inherit_vs_disabled_and_on_complete_hot_update() {
    let dir = tempfile::tempdir().unwrap();

    let mut p = ProfileOptions::new("main", "Sideband test", "prov/fast");
    p.tools = vec!["echo_t".into()];
    p.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Dynamic,
        groups: vec!["mcp:*".into()],
        dynamic_delivery: ToolDelivery::Eager,
        discovery: ToolDiscoveryMode::Auto,
    });
    p.task_board = Some(TaskBoardConfig::default());
    p.context = Some(ContextOptions {
        headroom_tokens: Some(1024),
        compaction: Some(CompactionOptions {
            prompt: None,
            background_trigger_ratio: Some(0.95),
            blocking_limit_ratio: Some(0.99),
            model: None,
            tools_mode: Some(SidebandToolsMode::Disabled),
        }),
        recall_synthesis: Some(false),
    });

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().unwrap()["content"].as_str().unwrap_or("");
        if last == "RUN_TOOL" {
            return Ok(tool_reply(vec![json!({
                "id": "e1",
                "name": "echo_t",
                "arguments": {"q": "hello"},
            })]));
        }
        Ok(text_reply("sideband-or-final"))
    });

    let mut srv_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    srv_opts.registered_tools = vec![make_tool("echo_t", json!({"echoed": "hello"}))];
    srv_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);

    let srv = Arc::new(create_agent_server(srv_opts).unwrap());
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let main_h = sess.conversation("main").unwrap();

    // Run a turn with a real tool call so closed history contains `toolCalls` + `tool` receipt!
    main_h.submit("RUN_TOOL", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Inject a dynamic group AFTER Turn 1 so a pending `<tool_changes>` exists for Turn 2.
    srv.update_surface(UpdateSurfacePatch::new().with_tool_group(
        "mcp:newgrp",
        ToolGroupUpdate::new(vec![make_tool_with_opts(
            "new_op",
            Some("mcp"),
            None,
            Some(ToolDelivery::Eager),
            json!({}),
        )]),
    ))
    .await
    .unwrap();

    // 1. Sideband with `Inherit` (default): carries `tools` + `toolChoice: "none"`,
    //    NO Layer 7 `<tool_changes>` notice, and does NOT advance `<tool_changes>` baseline!
    let mut sb_inherit = SidebandOptions::new("INSPECT_INHERIT");
    sb_inherit.tools_mode = SidebandToolsMode::Inherit;
    main_h.sideband(sb_inherit).await.unwrap();
    let req_inh = proto.requests.lock().unwrap().last().unwrap().clone();
    assert!(req_inh["payload"]["tools"].as_array().unwrap().len() >= 2);
    assert_eq!(req_inh["payload"]["toolChoice"], json!("none"));
    assert!(
        find_tool_changes_notice(req_inh["payload"]["messages"].as_array().unwrap()).is_none(),
        "sideband MUST NEVER carry Layer 7 notices"
    );

    // 2. Sideband with `Disabled` (via `probe_with`): omits `tools` & `toolChoice` and folds tool history cleanly!
    let res_probe = main_h
        .probe_with(ProbeOptions::new("PROBE_DISABLED").with_tools_mode(SidebandToolsMode::Disabled))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(res_probe["text"], json!("sideband-or-final"));
    let req_dis = proto.requests.lock().unwrap().last().unwrap().clone();
    assert!(
        req_dis["payload"].get("tools").is_none(),
        "Disabled mode MUST omit tools"
    );
    assert!(
        req_dis["payload"].get("toolChoice").is_none(),
        "Disabled mode MUST omit toolChoice"
    );
    let dis_msgs = req_dis["payload"]["messages"].as_array().unwrap();
    assert!(
        !dis_msgs
            .iter()
            .any(|m| m["role"] == "tool" || m.get("toolCalls").is_some()),
        "Disabled mode MUST fold toolCalls & tool receipts into text blocks"
    );
    let folded_dump = serde_json::to_string(dis_msgs).unwrap();
    assert!(folded_dump.contains("[tool_call name=echo_t"));
    assert!(folded_dump.contains("[tool_result id=e1]"));

    // 3. `sideband.on_complete` safely calls `server.update_surface` & `session.set_overrides` OUTSIDE commit_mutex!
    let srv_cb = Arc::clone(&srv);
    let sess_cb = Arc::clone(&sess);
    let mut sb_cb = SidebandOptions::new("SIDEBAND_MUTATE");
    sb_cb.tools_mode = SidebandToolsMode::Disabled;
    sb_cb.on_complete = Some(Arc::new(move |_res, _commit| {
        let srv_cb = Arc::clone(&srv_cb);
        let sess_cb = Arc::clone(&sess_cb);
        Box::pin(async move {
            srv_cb
                .update_surface(UpdateSurfacePatch::new().with_tool_group(
                    "mcp:from_sideband",
                    ToolGroupUpdate::new(vec![make_tool_with_opts(
                        "sb_added",
                        Some("mcp"),
                        None,
                        Some(ToolDelivery::Eager),
                        json!({}),
                    )]),
                ))
                .await?;
            sess_cb
                .set_overrides(
                    SessionOverridesPatch::new().with_tool("new_op", ToolOverrideState::Disabled),
                    OverrideScope::Memory,
                )
                .await?;
            Ok(())
        })
    }));
    main_h.sideband(sb_cb).await.unwrap();

    // 4. Turn 2 STILL receives `<tool_changes>` covering `mcp:from_sideband` (sideband never advances baseline)!
    main_h.submit("TURN_2_AFTER_SIDEBAND", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let req_t2 = proto.requests.lock().unwrap().last().unwrap().clone();
    let tc_t2_txt =
        find_tool_changes_notice(req_t2["payload"]["messages"].as_array().unwrap())
            .expect("Turn 2 MUST see <tool_changes> because sideband never advances turn baseline");
    assert!(tc_t2_txt.contains("mcp:from_sideband [mcp]"));

    srv.close().await;
}

#[tokio::test]
async fn v080_review_p1_orphan_session_unblocked_and_preserves_skills_plus_v4_torn_v6_extended() {
    let dir = tempfile::tempdir().unwrap();
    let alpha_v1 = SkillDefinition::new("alpha", "Alpha desc", "ALPHA V1");
    let alpha_v2 = SkillDefinition::new("alpha", "Alpha desc", "ALPHA V2");
    let orphan_sk = SkillDefinition::new("orphan_sk", "Orphan desc", "ORPHAN V1 BODY");

    let make_prof = |id: &str, skills: Vec<String>| {
        let mut p = ProfileOptions::new(id, format!("Inst {id}"), "prov/fast");
        p.tool_pool = Some(ToolPoolConfig {
            mode: ToolPoolMode::Dynamic,
            groups: vec!["mcp:*".into()],
            ..Default::default()
        });
        if !skills.is_empty() {
            let mut kn = KnowledgeOptions::new();
            kn.default_skills = skills;
            p.knowledge = Some(kn);
        }
        define_profile(p).unwrap()
    };

    // 1. Create `s_orphan` (referencing `ephemeral_prof` + `orphan_sk`) and `s_live` (referencing `main` + `alpha`).
    let proto = MockProtocol::from_fn(|_| Ok(text_reply("ok")));
    let mut opts1 = AgentServerOptions::new(
        dir.path(),
        vec![
            make_prof("main", vec!["alpha".into()]),
            make_prof("ephemeral_prof", vec!["orphan_sk".into()]),
        ],
        vec![default_provider()],
    );
    opts1.skills = vec![alpha_v1, orphan_sk];
    opts1.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv1 = create_agent_server(opts1).unwrap();

    let mut cs_o = CreateSessionOptions::new("ephemeral_prof");
    cs_o.session_id = Some("s_orphan".into());
    let _so = srv1.create_session(cs_o).await.unwrap();

    let mut cs_l = CreateSessionOptions::new("main");
    cs_l.session_id = Some("s_live".into());
    let _sl = srv1.create_session(cs_l).await.unwrap();
    srv1.close().await;

    // 2. Restart server WITHOUT `ephemeral_prof` / `orphan_sk`, and update `alpha` to V2!
    let mut opts2 = AgentServerOptions::new(
        dir.path(),
        vec![make_prof("main", vec!["alpha".into()])],
        vec![default_provider()],
    );
    opts2.skills = vec![alpha_v2];
    opts2.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(opts2).unwrap();

    // Open BOTH `s_orphan` (read-only incompatible!) and `s_live` (compatible).
    let s_orphan = srv2.open_session("s_orphan").await.unwrap();
    assert_eq!(s_orphan.implementation_info().unwrap()["compatible"], json!(false));
    let s_live = srv2.open_session("s_live").await.unwrap();
    assert_eq!(s_live.implementation_info().unwrap()["compatible"], json!(true));

    // P1-1: Unrelated `update_surface({ tool_groups })` MUST succeed while `s_orphan` is open!
    let upd_unrelated = srv2
        .update_surface(UpdateSurfacePatch::new().with_tool_group(
            "mcp:extra",
            ToolGroupUpdate::new(vec![make_tool_with_opts(
                "extra_op",
                Some("mcp"),
                None,
                None,
                json!({}),
            )]),
        ))
        .await
        .expect("orphan read-only session MUST NOT block unrelated update_surface");
    assert!(upd_unrelated.changed);

    // P1-6a: `refresh_open_session_skills: true` MUST preserve `s_orphan`'s historical `skills.json` + CAS blob
    // while refreshing `s_live` to `ALPHA V2`!
    let upd_sk = srv2
        .update_surface(UpdateSurfacePatch::new().with_refresh_open_session_skills(true))
        .await
        .expect("refresh_open_session_skills MUST skip orphan session instead of failing or wiping it");
    assert!(upd_sk.skills_refreshed);
    assert!(upd_sk.skill_refresh_failures.is_empty());

    let orphan_skills: Value = serde_json::from_str(
        &fs::read_to_string(dir.path().join("sessions/s_orphan/skills.json")).unwrap(),
    )
    .unwrap();
    let orphan_sha = orphan_skills["skills"]["orphan_sk"]["sha256"]
        .as_str()
        .expect("orphan read-only session's historical skills.json MUST preserve orphan_sk");
    let orphan_blob = fs::read_to_string(
        dir.path()
            .join(".skill-blobs")
            .join(format!("{orphan_sha}.md")),
    )
    .unwrap();
    assert_eq!(orphan_blob, "ORPHAN V1 BODY");

    let live_skills: Value = serde_json::from_str(
        &fs::read_to_string(dir.path().join("sessions/s_live/skills.json")).unwrap(),
    )
    .unwrap();
    let live_sha = live_skills["skills"]["alpha"]["sha256"].as_str().unwrap();
    let live_blob = fs::read_to_string(
        dir.path()
            .join(".skill-blobs")
            .join(format!("{live_sha}.md")),
    )
    .unwrap();
    assert_eq!(live_blob, "ALPHA V2");

    // P1-6b: Unconditional Phase 1 validation across ALL profiles in `new_snap.profiles`,
    // even when open sessions exist that don't reference the broken profile!
    let err_unused_sk = srv2
        .update_surface(
            UpdateSurfacePatch::new()
                .with_profiles(vec![
                    make_prof("main", vec!["alpha".into()]),
                    make_prof("unused_broken", vec!["ghost_skill".into()]),
                ])
                .with_refresh_open_session_skills(true),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(err_unused_sk.code, "skill-not-registered");

    // 3. P1-2: v4 journal with torn tail -> `409 session-schema-unsupported` AND zero disk mutation!
    let mut cs_v4 = CreateSessionOptions::new("main");
    cs_v4.session_id = Some("v4-torn".into());
    let s_v4 = srv2.create_session(cs_v4).await.unwrap();
    s_v4.close().await;
    let v4_dir = dir.path().join("sessions/v4-torn");
    let _ = fs::remove_dir_all(v4_dir.join("index"));
    let v4_jpath = v4_dir.join("journal.jsonl");
    let raw_v4 = fs::read_to_string(&v4_jpath).unwrap();
    let mut v4_line1: Value = serde_json::from_str(raw_v4.lines().next().unwrap()).unwrap();
    for ch in v4_line1["changes"].as_array_mut().unwrap() {
        if ch["id"] == "session:meta" {
            ch["value"]["schemaVersion"] = json!(4);
        }
    }
    let torn_content = format!("{v4_line1}\n{{\"seq\":99,\"changes\":[");
    fs::write(&v4_jpath, &torn_content).unwrap();
    let bytes_before = fs::read(&v4_jpath).unwrap();

    for (op_name, err) in [
        ("open", srv2.open_session("v4-torn").await.err().unwrap()),
        (
            "fork",
            srv2.fork_session("v4-torn", ForkSessionOptions::default())
                .await
                .err()
                .unwrap(),
        ),
        ("delete", srv2.delete_session("v4-torn").await.err().unwrap()),
    ] {
        assert_eq!(err.code, "session-schema-unsupported", "v4-torn {op_name}");
        assert_eq!(err.status, 409);
        assert_eq!(err.details.unwrap(), json!({"found": 4, "supported": 6}));
    }
    assert_eq!(
        fs::read(&v4_jpath).unwrap(),
        bytes_before,
        "rejected v4 torn-tail journal MUST NOT be modified on disk!"
    );

    // 4. P1-2: v7 future journal with extended future line-2 envelope -> `409 session-schema-unsupported` (NEVER `503 corrupt-session`)!
    let mut cs_v7 = CreateSessionOptions::new("main");
    cs_v7.session_id = Some("v7-future".into());
    let s_v7 = srv2.create_session(cs_v7).await.unwrap();
    s_v7.close().await;
    let v7_dir = dir.path().join("sessions/v7-future");
    let _ = fs::remove_dir_all(v7_dir.join("index"));
    let v7_jpath = v7_dir.join("journal.jsonl");
    let raw_v7 = fs::read_to_string(&v7_jpath).unwrap();
    let mut v7_line1: Value = serde_json::from_str(raw_v7.lines().next().unwrap()).unwrap();
    for ch in v7_line1["changes"].as_array_mut().unwrap() {
        if ch["id"] == "session:meta" {
            ch["value"]["schemaVersion"] = json!(7);
        }
    }
    let v7_content = format!(
        "{v7_line1}\n{{\"version\":99,\"seq\":2,\"futureEnvelope\":true,\"payload\":[]}}\n"
    );
    fs::write(&v7_jpath, &v7_content).unwrap();

    for (op_name, err) in [
        ("open", srv2.open_session("v7-future").await.err().unwrap()),
        (
            "fork",
            srv2.fork_session("v7-future", ForkSessionOptions::default())
                .await
                .err()
                .unwrap(),
        ),
        ("delete", srv2.delete_session("v7-future").await.err().unwrap()),
    ] {
        assert_eq!(err.code, "session-schema-unsupported", "v7-future {op_name}");
        assert_eq!(err.status, 409);
        assert_eq!(err.details.unwrap(), json!({"found": 7, "supported": 6}));
    }

    srv2.close().await;
}

#[tokio::test]
async fn v080_review_p1_overrides_locked_scope_custom_tool_pool_and_bg_retired_drain() {
    let dir = tempfile::tempdir().unwrap();

    let bg_started = Arc::new(tokio::sync::Notify::new());
    let bg_release = Arc::new(tokio::sync::Notify::new());
    let bgs = Arc::clone(&bg_started);
    let bgr = Arc::clone(&bg_release);

    let mut bg_opts = ToolOptions::new(
        "bg_retire",
        "Background tool for retired drain check",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let bgs = Arc::clone(&bgs);
            let bgr = Arc::clone(&bgr);
            Box::pin(async move {
                bgs.notify_one();
                bgr.notified().await;
                Ok(json!({"bg_done": true}))
            })
        }),
    )
    .with_kind("mcp")
    .with_delivery(ToolDelivery::Eager);
    bg_opts.background = Some(ToolBackground {
        foreground_timeout_ms: Some(100),
        max_lifetime_ms: Some(10_000),
        allow_detach: Some(true),
        kind: None,
    });
    let bg_tool = define_tool(bg_opts).unwrap();

    let mut p_dyn = ProfileOptions::new("dyn", "Dyn", "prov/fast");
    p_dyn.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Dynamic,
        groups: vec!["mcp:*".into()],
        dynamic_delivery: ToolDelivery::Eager,
        discovery: ToolDiscoveryMode::Auto,
    });

    let mut p_locked = ProfileOptions::new("locked", "Locked", "prov/fast");
    p_locked.tool_pool = Some(ToolPoolConfig {
        mode: ToolPoolMode::Locked,
        groups: vec!["mcp:*".into()],
        dynamic_delivery: ToolDelivery::Eager,
        discovery: ToolDiscoveryMode::Auto,
    });

    let step2_entered = Arc::new(tokio::sync::Notify::new());
    let step2_release = Arc::new(tokio::sync::Notify::new());
    struct BgStep2Proto {
        step2_entered: Arc<tokio::sync::Notify>,
        step2_release: Arc<tokio::sync::Notify>,
    }
    #[async_trait]
    impl Protocol for BgStep2Proto {
        async fn stream(&self, req: Value) -> Result<ModelStream> {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            let last_user_idx = msgs
                .iter()
                .rposition(|m| m["role"] == "user")
                .unwrap_or(0);
            let has_tool = msgs[last_user_idx..]
                .iter()
                .any(|m| m["role"] == "tool" && m["synthetic"] != json!(true));
            let last_user = msgs[last_user_idx]["content"].as_str().unwrap_or("");
            if last_user == "START_BG" && !has_tool {
                let ev = json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{"id": "bg_c1", "name": "bg_retire", "arguments": {}}],
                    "usage": {"input": 10, "output": 5},
                });
                return Ok(Box::pin(futures_util::stream::iter(vec![Ok(ev)])));
            }
            if last_user == "START_BG" && has_tool {
                // Step 2 entered AFTER `run_domain_body` handed off and returned!
                self.step2_entered.notify_one();
                self.step2_release.notified().await;
            }
            let ev = json!({
                "type": "result",
                "text": "ok",
                "stop": "stop",
                "usage": {"input": 10, "output": 5},
            });
            Ok(Box::pin(futures_util::stream::iter(vec![Ok(ev)])))
        }
    }
    let proto = Arc::new(BgStep2Proto {
        step2_entered: Arc::clone(&step2_entered),
        step2_release: Arc::clone(&step2_release),
    });

    let mut srv_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_dyn).unwrap(), define_profile(p_locked).unwrap()],
        vec![default_provider()],
    );
    srv_opts.tool_groups.insert(
        "mcp:gh".into(),
        ToolGroupUpdate::new(vec![make_tool_with_opts(
            "gh_op",
            Some("mcp"),
            None,
            Some(ToolDelivery::Eager),
            json!({}),
        )]),
    );
    srv_opts.tool_groups.insert(
        "mcp:standby".into(),
        ToolGroupUpdate::new(vec![make_tool_with_opts(
            "sb_op",
            Some("mcp"),
            None,
            Some(ToolDelivery::Eager),
            json!({}),
        )])
        .with_enabled(false),
    );
    srv_opts.tool_groups.insert(
        "mcp:bg_retire".into(),
        ToolGroupUpdate::new(vec![bg_tool]),
    );
    srv_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);

    let srv = create_agent_server(srv_opts).unwrap();
    let mut cs = CreateSessionOptions::new("dyn");
    cs.session_id = Some("s_p1".into());
    let sess = srv.create_session(cs).await.unwrap();

    // P1-3: Malformed tool name in `set_overrides` -> `400 invalid-override`.
    let err_bad_tool = sess
        .set_overrides(
            SessionOverridesPatch::new().with_tool("bad tool!<xml>", ToolOverrideState::Disabled),
            OverrideScope::Memory,
        )
        .await
        .err()
        .unwrap();
    assert_eq!(err_bad_tool.code, "invalid-override");
    assert_eq!(err_bad_tool.status, 400);

    // P2-2: Custom host `CreateConversationOptions.tool_pool` with invalid or reserved tool name -> `400 invalid-profile`.
    for bad_name in ["bad tool!", "search_tools"] {
        let mut c_opts = CreateConversationOptions::new("locked");
        c_opts.conversation_id = Some(format!("bad_{}", bad_name.len()));
        c_opts.tool_pool = Some(solaris_agent::ConversationToolPool::Locked {
            tools: vec![bad_name.into()],
        });
        let err = sess.conversations().create(c_opts).await.err().unwrap();
        assert_eq!(err.code, "invalid-profile");
        assert_eq!(err.status, 400);
    }

    // P1-4: On a `locked` conversation whose tool belongs to server-enabled group `mcp:gh`,
    // L3 (`Memory`) `Enabled` canceling L2 (`Session`) `Disabled` MUST report `override_scope == Memory`!
    let mut locked_opts = CreateConversationOptions::new("locked");
    locked_opts.conversation_id = Some("locked_c".into());
    locked_opts.tool_pool = Some(solaris_agent::ConversationToolPool::Locked {
        tools: vec!["gh_op".into(), "sb_op".into()],
    });
    sess.conversations().create(locked_opts).await.unwrap();

    sess.set_overrides(
        SessionOverridesPatch::new().with_group("mcp:gh", ToolOverrideState::Disabled),
        OverrideScope::Session,
    )
    .await
    .unwrap();
    let e_dis = sess
        .list_tools(Some("locked_c"), None)
        .unwrap()
        .into_iter()
        .find(|e| e.name == "gh_op")
        .unwrap();
    assert_eq!(e_dis.status, ToolStatus::DisabledBySession);
    assert_eq!(e_dis.override_scope, EffectiveOverrideScope::Session);

    sess.set_overrides(
        SessionOverridesPatch::new()
            .with_group("mcp:gh", ToolOverrideState::Enabled)
            .with_group("mcp:standby", ToolOverrideState::Enabled),
        OverrideScope::Memory,
    )
    .await
    .unwrap();
    let list_after = sess.list_tools(Some("locked_c"), None).unwrap();
    let e_gh = list_after.iter().find(|e| e.name == "gh_op").unwrap();
    assert_eq!(e_gh.status, ToolStatus::Active);
    assert_eq!(
        e_gh.override_scope,
        EffectiveOverrideScope::Memory,
        "locked L3 Enabled canceling L2 Disabled while server_on=true MUST report Memory scope"
    );
    let e_sb = list_after.iter().find(|e| e.name == "sb_op").unwrap();
    assert_eq!(e_sb.status, ToolStatus::DisabledByServer);
    assert_eq!(
        e_sb.override_scope,
        EffectiveOverrideScope::None,
        "locked conversation MUST NOT enable server standby group"
    );

    // P1-7 & P2-1: Background tool hands off on foreground timeout (`run_domain_body` returns and
    // Step 2 begins!) -> `update_surface` removing `mcp:bg_retire` MUST keep `retired` pending
    // until backgrounded execution truly finishes, AND terminal `CallRecord` preserves `toolFingerprint`!
    sess.conversation("main")
        .unwrap()
        .submit("START_BG", None)
        .await
        .unwrap();
    bg_started.notified().await;
    // Wait until Step 2 starts — proving `run_domain_body` has ALREADY handed off & returned!
    step2_entered.notified().await;

    let rem_res = srv
        .update_surface(UpdateSurfacePatch::new().remove_tool_group("mcp:bg_retire"))
        .await
        .unwrap();
    let mut retired = rem_res.retired;
    let early = tokio::time::timeout(Duration::from_millis(80), &mut retired).await;
    assert!(
        early.is_err(),
        "retired MUST stay pending while backgrounded tool execution is still running after handoff!"
    );

    bg_release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), retired)
        .await
        .expect("retired MUST resolve once backgrounded execution completes!");

    step2_release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Verify P2-1: persisted terminal `CallRecord` in `journal.jsonl` preserves `toolFingerprint`!
    let jtxt = fs::read_to_string(dir.path().join("sessions/s_p1/journal.jsonl")).unwrap();
    let mut saw_terminal_with_fp = false;
    for line in jtxt.lines() {
        let obj: Value = serde_json::from_str(line).unwrap();
        if let Some(changes) = obj["changes"].as_array() {
            for ch in changes {
                if ch["id"].as_str().is_some_and(|id| id.starts_with("call:"))
                    && ch["value"]["name"] == "bg_retire"
                    && ch["value"]["finishedAt"].is_string()
                {
                    assert!(
                        ch["value"]["toolFingerprint"]
                            .as_str()
                            .is_some_and(|s| !s.is_empty()),
                        "terminal CallRecord MUST preserve toolFingerprint"
                    );
                    saw_terminal_with_fp = true;
                }
            }
        }
    }
    assert!(saw_terminal_with_fp);

    srv.close().await;
}

#[tokio::test]
async fn v080_review_mid_turn_pinning_core_tool_and_steer_hot_added_model() {
    let dir = tempfile::tempdir().unwrap();

    let step1_entered = Arc::new(tokio::sync::Notify::new());
    let step1_release = Arc::new(tokio::sync::Notify::new());
    let s1e = Arc::clone(&step1_entered);
    let s1r = Arc::clone(&step1_release);

    let step1_tool = define_tool(ToolOptions::new(
        "step1_gate",
        "Gate tool",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let s1e = Arc::clone(&s1e);
            let s1r = Arc::clone(&s1r);
            Box::pin(async move {
                s1e.notify_one();
                s1r.notified().await;
                Ok(json!({"gate": "passed"}))
            })
        }),
    ))
    .unwrap();

    let step2_v1_calls = Arc::new(AtomicUsize::new(0));
    let s2c = Arc::clone(&step2_v1_calls);
    let core_step2_v1 = define_tool(ToolOptions::new(
        "core_step2",
        "Core step2 v1",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let s2c = Arc::clone(&s2c);
            Box::pin(async move {
                s2c.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"step2": "v1"}))
            })
        }),
    ))
    .unwrap();
    let core_step2_v2 = define_tool(ToolOptions::new(
        "core_step2",
        "Core step2 v2 SCHEMA CHANGED",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"step2": "v2"})) })),
    ))
    .unwrap();

    let same_v2_calls = Arc::new(AtomicUsize::new(0));
    let svc = Arc::clone(&same_v2_calls);
    let core_same_v1 = define_tool(ToolOptions::new(
        "core_same",
        "Core same schema",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"same": "v1"})) })),
    ))
    .unwrap();
    let core_same_v2 = define_tool(ToolOptions::new(
        "core_same",
        "Core same schema",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let svc = Arc::clone(&svc);
            Box::pin(async move {
                svc.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"same": "v2"}))
            })
        }),
    ))
    .unwrap();

    let mut p_v1 = ProfileOptions::new("main", "Main", "prov/fast");
    p_v1.models.allowed = Some(vec!["prov/fast".into()]);
    p_v1.tools = vec!["step1_gate".into(), "core_step2".into(), "core_same".into()];

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_user_idx = msgs
            .iter()
            .rposition(|m| m["role"] == "user")
            .unwrap_or(0);
        let last_user = msgs[last_user_idx]["content"].as_str().unwrap_or("");
        let tool_replies_this_turn = msgs[last_user_idx..]
            .iter()
            .filter(|m| m["role"] == "tool" && m["synthetic"] != json!(true))
            .count();
        if last_user == "RUN_PIN_FLOW" {
            if tool_replies_this_turn == 0 {
                return Ok(tool_reply(vec![json!({
                    "id": "g1",
                    "name": "step1_gate",
                    "arguments": {},
                })]));
            }
            if tool_replies_this_turn == 1 {
                return Ok(tool_reply(vec![
                    json!({"id": "c2", "name": "core_step2", "arguments": {}}),
                    json!({"id": "cs", "name": "core_same", "arguments": {}}),
                ]));
            }
        }
        Ok(text_reply("done"))
    });

    let mut srv_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_v1.clone()).unwrap()],
        vec![default_provider()],
    );
    srv_opts.registered_tools = vec![step1_tool.clone(), core_step2_v1, core_same_v1];
    srv_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);

    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let main_h = sess.conversation("main").unwrap();

    // Start Turn 1 and pause inside `step1_gate`.
    main_h.submit("RUN_PIN_FLOW", None).await.unwrap();
    step1_entered.notified().await;

    // Mid-turn hot-update:
    // - Add `prov/v2` to providers & `main.models.allowed`
    // - Change `core_step2` schema (description)
    // - Refresh `core_same` closure with identical schema
    let mut prov_v2 = default_provider();
    prov_v2["models"].as_array_mut().unwrap().push(json!({
        "id": "v2",
        "contextTokens": 32768,
        "maxOutputTokens": 4096,
    }));
    let mut p_v2 = p_v1.clone();
    p_v2.models.allowed = Some(vec!["prov/fast".into(), "prov/v2".into()]);

    srv.update_surface(
        UpdateSurfacePatch::new()
            .with_providers(vec![prov_v2])
            .with_profiles(vec![define_profile(p_v2).unwrap()])
            .with_registered_tools(vec![step1_tool, core_step2_v2, core_same_v2]),
    )
    .await
    .unwrap();

    // Mid-turn `steer` with hot-added model `prov/v2` MUST fail fast against turn's `pinned_core`
    // (preventing async crash on the active turn's next step)!
    let err_steer = main_h
        .directive(
            "steer",
            vec![DirectiveBehavior::Model("prov/v2".into()).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(err_steer.code, "model-not-allowed");
    assert_eq!(err_steer.status, 400);

    // Meanwhile `followUp` (for the NEXT turn!) validates against live surface and SUCCEEDS!
    main_h
        .directive(
            "followUp",
            vec![
                DirectiveBehavior::Model("prov/v2".into()).to_json(),
                DirectiveBehavior::Message("NEXT_TURN_V2".into()).to_json(),
            ],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();

    // Release Step 1 -> Step 2 calls `core_step2` (succeeds on pinned v1 schema!) AND `core_same` (adopts live refreshed v2 closure!),
    // then queued `followUp` runs Turn 2 on `prov/v2`!
    step1_release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert_eq!(
        step2_v1_calls.load(Ordering::SeqCst),
        1,
        "mid-turn core schema change MUST NOT break pinned Turn 1 calls to core_step2"
    );
    assert_eq!(
        same_v2_calls.load(Ordering::SeqCst),
        1,
        "same-schema core closure refresh MUST be adopted for subsequent calls"
    );
    let last_req = proto.requests.lock().unwrap().last().unwrap().clone();
    assert_eq!(
        last_req["payload"]["model"],
        json!("v2"),
        "queued followUp MUST execute Turn 2 on hot-added prov/v2"
    );

    srv.close().await;
}
