//! Layer 1 integration tests: Profile/Tool/Server, Conversation tree, birthTools, reparent, completion, rewind, drift, skills, search_tools.

mod common;

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CompletionPolicy, CreateConversationOptions, CreateSessionOptions,
    DelegationOptions, KnowledgeOptions, ProfileOptions, RetentionPolicy, SkillDefinition,
    ToolOptions, ValidationVerdict, create_agent_server, define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

#[tokio::test]
async fn layer_1_conversation_tree_birth_tools_reparent_and_retention() {
    let dir = tempfile::tempdir().unwrap();
    let t_read = define_tool(ToolOptions::new(
        "read_data",
        "Read data",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    ))
    .unwrap();
    let t_write = define_tool(ToolOptions::new(
        "write_data",
        "Write data",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"written": true})) })),
    ))
    .unwrap();

    let mut p_root = ProfileOptions::new("root", "Root", "prov/fast");
    p_root.tools = vec!["read_data".into()];
    p_root.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 2,
        max_open_children: 2,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/fast");
    p_worker.tools = vec!["read_data".into(), "write_data".into()];
    p_worker.retention = RetentionPolicy::Ephemeral;
    p_worker.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 2,
        max_open_children: 2,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let proto = MockProtocol::from_fn(|_| Ok(text_reply("done")));
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_root).unwrap(), define_profile(p_worker).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![t_read, t_write];
    s_opts.protocol = Some(proto);

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("root"))
        .await
        .unwrap();

    // P0-1: Child locked toolPool strictly intersects parent boundary ∩ childProfile.tools!
    let mut c1_opts = CreateConversationOptions::new("worker");
    c1_opts.parent_id = Some("main".into());
    c1_opts.conversation_id = Some("c1".into());
    c1_opts.retention = Some("persistent".into());
    let c1 = sess.conversations().create(c1_opts).await.unwrap();
    let c1_rec = c1.record().unwrap();
    assert!(c1_rec.get("birthTools").is_none());
    assert_eq!(
        c1_rec["toolPool"],
        json!({"mode": "locked", "tools": ["read_data"]})
    );
    assert_eq!(c1_rec["depth"], json!(1));
    assert_eq!(c1_rec["remainingDepth"], json!(1));

    // P0-2: maxActiveChildren enforced on host create too!
    let mut c2_opts = CreateConversationOptions::new("worker");
    c2_opts.parent_id = Some("main".into());
    c2_opts.conversation_id = Some("c2".into());
    let c2 = sess.conversations().create(c2_opts).await.unwrap();

    let mut c3_opts = CreateConversationOptions::new("worker");
    c3_opts.parent_id = Some("main".into());
    c3_opts.conversation_id = Some("c3".into());
    let err = sess.conversations().create(c3_opts).await.err().unwrap();
    assert_eq!(err.code, "max-open-children");

    // Ephemeral child c2 closes automatically on turn completion, freeing parent slot!
    c2.submit("ephemeral run", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(c2.record().unwrap()["lifecycle"], json!("closed"));

    // Now c3 succeeds!
    let mut c3_opts2 = CreateConversationOptions::new("worker");
    c3_opts2.parent_id = Some("main".into());
    c3_opts2.conversation_id = Some("c3".into());
    c3_opts2.retention = Some("persistent".into());
    let c3 = sess.conversations().create(c3_opts2).await.unwrap();
    assert_eq!(c3.id(), "c3");

    // P2-2: Root cannot be reparented; cycle rejected; reparent monotonically tightens remainingDepth!
    assert_eq!(
        sess.conversations().reparent("main", "c1").await.unwrap_err().code,
        "invalid-reparent"
    );
    assert_eq!(
        sess.conversations().reparent("c1", "c1").await.unwrap_err().code,
        "reparent-cycle"
    );
    let rep = sess.conversations().reparent("c3", "c1").await.unwrap();
    assert_eq!(rep["parentId"], json!("c1"));
    assert_eq!(rep["depth"], json!(2));
    assert_eq!(rep["remainingDepth"], json!(0));
    assert_eq!(
        sess.conversations().reparent("c1", "c3").await.unwrap_err().code,
        "reparent-cycle"
    );

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn layer_1_strict_completion_validator_and_batch_exclusivity() {
    let dir = tempfile::tempdir().unwrap();
    let ping = define_tool(ToolOptions::new(
        "ping",
        "Ping",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"pong": true})) })),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("strict", "Strict worker", "prov/fast");
    p.tools = vec!["ping".into()];
    p.completion = CompletionPolicy::Strict {
        output_schema: json!({
            "type": "object",
            "required": ["score"],
            "properties": {"score": {"type": "integer", "minimum": 1}}
        }),
        validate: Some(Arc::new(|val, _ctx| {
            Box::pin(async move {
                if val["score"].as_u64().unwrap_or(0) < 10 {
                    ValidationVerdict::Rejected {
                        feedback: "score must be >= 10".into(),
                        code: Some("score-too-low".into()),
                    }
                } else {
                    ValidationVerdict::Accepted {
                        normalized_output: Some(json!({"score": val["score"], "verified": true})),
                    }
                }
            })
        })),
    };

    let proto = MockProtocol::from_responses(vec![
        // 1. Plain text in strict mode -> synthetic reminder (ZERO fake role: user!)
        text_reply("trying to skip submit"),
        // 2. Calling submit_turn_output with sibling tool -> invalid-tool-batch!
        tool_reply(vec![
            json!({"id": "c1", "name": "ping", "arguments": "{}"}),
            json!({"id": "c2", "name": "submit_turn_output", "arguments": "{\"score\":20}"}),
        ]),
        // 3. Validator rejects score < 10
        tool_reply(vec![
            json!({"id": "c3", "name": "submit_turn_output", "arguments": "{\"score\":5}"}),
        ]),
        // 4. Validator accepts & normalizes
        tool_reply(vec![
            json!({"id": "c4", "name": "submit_turn_output", "arguments": "{\"score\":42}"}),
        ]),
    ]);

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![ping];
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn solaris_agent::Protocol>);

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("strict"))
        .await
        .unwrap();
    sess.submit("compute score", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let turns = sess.turns(Some("main")).unwrap();
    assert_eq!(turns.last().unwrap()["status"], json!("completed"));
    assert_eq!(
        turns.last().unwrap()["output"],
        json!({"score": 42, "verified": true})
    );
    // Zero fake role: user messages injected for strict reminder!
    let msgs = sess.messages(Some("main")).unwrap();
    let user_msgs: Vec<&Value> = msgs.iter().filter(|m| m["role"] == "user").collect();
    assert_eq!(user_msgs.len(), 1);

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn layer_1_deferred_tools_skills_read_artifact_and_rewind_cas() {
    let dir = tempfile::tempdir().unwrap();

    let big_tool = define_tool(ToolOptions::new(
        "big_out",
        "Produce large output",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!("PREFIX_".to_owned() + &"X".repeat(20_000))) })),
    ))
    .unwrap();
    let hidden = define_tool(ToolOptions::new(
        "secret_calc",
        "Deferred calculator",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ans": 99})) })),
    ))
    .unwrap();

    let mut p = ProfileOptions::new("main", "Base", "prov/fast");
    p.tools = vec!["big_out".into(), "secret_calc".into()];
    p.deferred_tools = vec!["secret_calc".into()];
    let mut kn = KnowledgeOptions::new();
    kn.static_text = Some("Static guide".into());
    kn.allowed_skills = vec!["alpha".into()];
    kn.catalog_budget_tokens = Some(500);
    p.knowledge = Some(kn);

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let tools: Vec<&str> = req["payload"]["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|t| t["name"].as_str())
            .collect();
        let non_sys = serde_json::to_string(&msgs[1..]).unwrap();

        if non_sys.contains("discover") {
            if !non_sys.contains("search_tools") {
                assert!(!tools.contains(&"secret_calc"));
                assert!(tools.contains(&"search_tools"));
                let prompt = msgs[0]["content"].as_str().unwrap();
                assert!(prompt.contains("secret_calc: Deferred calculator"));
                return Ok(tool_reply(vec![
                    json!({"id": "st1", "name": "search_tools", "arguments": "{\"query\":\"calculator\"}"}),
                    json!({"id": "ls1", "name": "load_skill", "arguments": "{\"id\":\"alpha\"}"}),
                    json!({"id": "bo1", "name": "big_out", "arguments": "{}"}),
                ]));
            }
            if !non_sys.contains("select_calc") {
                assert!(
                    !tools.contains(&"secret_calc"),
                    "a description hit cannot admit"
                );
                let page = msgs
                    .iter()
                    .filter(|m| m["role"] == "tool")
                    .filter_map(|m| serde_json::from_str::<Value>(m["content"].as_str()?).ok())
                    .find(|v| v.get("admitted").is_some())
                    .unwrap();
                assert_eq!(page["tools"][0]["name"], "secret_calc");
                assert_eq!(page["admitted"], json!([]));
                return Ok(tool_reply(vec![json!({
                    "id": "select_calc", "name":"search_tools", "arguments": {"names":["secret_calc", "secret_calc"]}
                })]));
            }
            // Only explicit selection mounts the schema. Skill bodies stay in the tool receipt.
            assert!(tools.contains(&"secret_calc"));
            assert!(non_sys.contains("Alpha Skill"));
            assert!(!msgs[0]["content"].as_str().unwrap().contains("Alpha Skill"));
            if !non_sys.contains("sc1") {
                return Ok(tool_reply(vec![
                    json!({"id": "sc1", "name": "secret_calc", "arguments": "{}"}),
                ]));
            }
            return Ok(text_reply("discovered-and-ran"));
        }
        Ok(text_reply("plain"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path().join("data"),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![big_tool, hidden];
    let mut alpha_skill =
        SkillDefinition::new("alpha", "Alpha rules", "# Alpha Skill\nUse alpha rules.");
    alpha_skill.when_to_use = Some("When alpha needed".into());
    s_opts.skills = vec![alpha_skill];
    s_opts.protocol = Some(proto);

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let p0 = sess.safe_points(None).unwrap()[0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    sess.submit("discover", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("discovered-and-ran")
    );

    // Check artifact was offloaded & readable via tool_value
    let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    let big_fact = facts.iter().find(|f| f["name"] == "big_out").unwrap();
    assert!(big_fact["artifactRef"].is_string());
    let val = sess
        .tool_value(big_fact["callRef"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert!(val.as_str().unwrap().starts_with("PREFIX_"));

    // Test rewind expectedHead CAS + operationId idempotency
    let cur_branch = sess.view().unwrap()["branch"].clone();
    let stale_err = sess
        .rewind(&p0, Some(("wrong", "head")), None)
        .await
        .unwrap_err();
    assert_eq!(stale_err.code, "stale-branch");

    let exp_head = (
        cur_branch["branchId"].as_str().unwrap(),
        cur_branch["head"].as_str().unwrap(),
    );
    let r1 = sess
        .rewind(&p0, Some(exp_head), Some("op-1"))
        .await
        .unwrap();
    // Different expectedHead with same operationId MUST fail with 409 request-id-conflict!
    let conflict_err = sess
        .rewind(&p0, Some(("wrong", "head")), Some("op-1"))
        .await
        .unwrap_err();
    assert_eq!(conflict_err.code, "request-id-conflict");
    assert_eq!(conflict_err.status, 409);
    // Same (pointId, expectedHead) with same operationId replays idempotently!
    let r2 = sess
        .rewind(&p0, Some(exp_head), Some("op-1"))
        .await
        .unwrap();
    assert_eq!(r2["replayed"], json!(true));
    assert_eq!(r1["branchId"], r2["branchId"]);
    assert!(sess.messages(Some("main")).unwrap().is_empty());

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn discovery_scopes_before_ranking_and_commits_only_explicit_selections() {
    use solaris_agent::{SkillDisclosureMode, ToolGroupUpdate, ToolPoolConfig};

    let dir = tempfile::tempdir().unwrap();
    let mut profile = ProfileOptions::new("main", "Search", "prov/fast");
    profile.tool_pool = Some(ToolPoolConfig::dynamic(vec!["mcp:*".into()]));
    let mut knowledge = KnowledgeOptions::new();
    knowledge.allowed_skills = vec!["*".into()];
    knowledge.disclosure = SkillDisclosureMode::SearchOnly;
    profile.knowledge = Some(knowledge);
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(profile).unwrap()],
        vec![default_provider()],
    );
    let tool = |name: &str, description: &str| {
        define_tool(ToolOptions::new(
            name,
            description,
            json!({"type": "object"}),
            Arc::new(|_, _| panic!("discovery must not execute tools")),
        ))
        .unwrap()
    };
    for group in ["docs", "notes", "disabled"] {
        let id = format!("mcp__{group}__open");
        let tools = vec![
            tool(&id, "Open a note"),
            tool(&format!("{id}_file"), "Open a file"),
        ];
        opts.tool_groups.insert(
            format!("mcp:{group}"),
            ToolGroupUpdate::new(tools).with_enabled(group != "disabled"),
        );
    }
    let mut long_tools = vec![tool(
        "mcp__long__text",
        &format!("{}tail", "中".repeat(2100)),
    )];
    for idx in 0..26 {
        long_tools.push(tool(
            &format!("mcp__long__bulk_{idx:02}"),
            &"d".repeat(240),
        ));
    }
    opts.tool_groups
        .insert("mcp:long".into(), ToolGroupUpdate::new(long_tools));
    opts.skills = (0..17)
        .map(|n| format!("a{n}-notes"))
        .chain(std::iter::once("notes".into()))
        .map(|id| SkillDefinition::new(id, "Documents", "Instructions"))
        .collect();

    let proto = MockProtocol::from_fn(|req| {
        let messages = req["payload"]["messages"].as_array().unwrap();
        let tools: Vec<_> = req["payload"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|t| t["name"].as_str())
            .filter(|name| name.starts_with("mcp__"))
            .collect();
        let prompt = messages[0]["content"].as_str().unwrap();
        assert!(prompt.contains("<deferred_tools mode=\"search\" total=\"31\">"));
        assert!(
            prompt.contains("mcp:docs (2)")
                && prompt.contains("mcp:long (27)")
                && !prompt.contains("disabled__open")
        );
        assert!(!prompt.contains("Open a note"));
        let results: std::collections::HashMap<_, Value> = messages
            .iter()
            .filter(|m| m["role"] == "tool")
            .map(|m| {
                (
                    m["callId"].as_str().unwrap(),
                    serde_json::from_str(m["content"].as_str().unwrap()).unwrap(),
                )
            })
            .collect();
        if results.is_empty() {
            assert!(tools.is_empty());
            return Ok(tool_reply(vec![
                json!({"id":"amb","name":"search_tools","arguments":{"query":"open","limit":1}}),
                json!({"id":"desc","name":"search_tools","arguments":{"query":"tail"}}),
                json!({"id":"invalid","name":"search_tools","arguments":{"names":["mcp__docs__open_file","mcp__disabled__open"]}}),
                json!({"id":"mixed","name":"search_tools","arguments":{"query":"open","names":["mcp__docs__open"]}}),
                json!({"id":"skill","name":"search_skills","arguments":{"query":"notes"}}),
            ]));
        }
        if !results.contains_key("scoped") {
            assert!(tools.is_empty());
            assert_eq!(results["amb"]["totalMatched"], 4);
            assert_eq!(results["amb"]["tools"].as_array().unwrap().len(), 1);
            assert_eq!(results["amb"]["admitted"], json!([]));
            assert_eq!(
                results["desc"]["tools"][0]["description"]
                    .as_str()
                    .unwrap()
                    .len(),
                255
            );
            assert_eq!(results["desc"]["admitted"], json!([]));
            for id in ["mixed", "invalid"] {
                assert_eq!(results[id]["error"]["code"], "invalid-arguments");
            }
            assert_eq!(
                results["mixed"]["error"]["details"],
                json!({
                    "field": "names",
                    "reason": "mutually-exclusive",
                    "unexpectedKeys": ["query"]
                })
            );
            assert_eq!(
                results["invalid"]["error"]["details"],
                json!({
                    "field": "names",
                    "name": "mcp__disabled__open"
                })
            );
            assert_eq!(results["skill"]["totalMatched"], 18);
            assert_eq!(results["skill"]["matches"][0]["id"], "notes");
            return Ok(tool_reply(vec![
                json!({"id":"scoped","name":"search_tools","arguments":{"group":"mcp:notes","query":"open","limit":1}}),
                json!({"id":"batch","name":"search_tools","arguments":{"names":["mcp__docs__open_file","mcp__docs__open","mcp__docs__open_file"]}}),
            ]));
        }
        assert_eq!(results["scoped"]["admitted"], json!(["mcp__notes__open"]));
        assert_eq!(
            results["batch"]["admitted"],
            json!(["mcp__docs__open_file", "mcp__docs__open"])
        );
        assert_eq!(
            tools,
            [
                "mcp__notes__open",
                "mcp__docs__open_file",
                "mcp__docs__open"
            ]
        );
        Ok(text_reply("checked"))
    });
    opts.protocol = Some(proto);
    let srv = create_agent_server(opts).unwrap();
    let mut create = CreateSessionOptions::new("main");
    create.session_id = Some("discovery".into());
    let session = srv.create_session(create).await.unwrap();
    session.submit("find", None, None).await.unwrap();
    session
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    assert_eq!(
        session.turns(Some("main")).unwrap().last().unwrap()["output"],
        "checked"
    );
    session.close().await;
    let reopened = srv.open_session("discovery").await.unwrap();
    reopened.submit("verify", None, None).await.unwrap();
    reopened
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    assert_eq!(
        reopened.turns(Some("main")).unwrap().last().unwrap()["output"],
        "checked"
    );
    srv.close().await;
}
