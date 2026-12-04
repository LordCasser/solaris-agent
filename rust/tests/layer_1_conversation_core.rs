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
        max_active_children: 2,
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
        max_active_children: 2,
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
    assert_eq!(err.code, "max-active-children");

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
                return Ok(tool_reply(vec![
                    json!({"id": "st1", "name": "search_tools", "arguments": "{\"query\":\"calculator\"}"}),
                    json!({"id": "ls1", "name": "load_skill", "arguments": "{\"id\":\"alpha\"}"}),
                    json!({"id": "bo1", "name": "big_out", "arguments": "{}"}),
                ]));
            }
            // After search_tools & load_skill, secret_calc is now mounted & Alpha Skill is returned in the KV-cache-safe tool receipt (NOT mutated into system prompt)!
            assert!(tools.contains(&"secret_calc"));
            assert!(non_sys.contains("Alpha Skill"));
            assert!(!msgs[0]["content"].as_str().unwrap().contains("Alpha Skill"));
            if !non_sys.contains("secret_calc") {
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
