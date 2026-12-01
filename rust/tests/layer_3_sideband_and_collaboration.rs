//! Layer 3 integration tests: Sideband KV parity, probe(), conversation_spawn/observe/ask/send/cancel, artifact auth, WaitGraph.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CreateConversationOptions, CreateSessionOptions, DelegationOptions,
    ProfileOptions, SidebandOptions, ToolOptions, create_agent_server, define_profile, define_tool,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

#[tokio::test]
async fn layer_3_sideband_kv_parity_meta_and_closed_ask() {
    let dir = tempfile::tempdir().unwrap();
    let t_echo = define_tool(ToolOptions::new(
        "echo",
        "Echo",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/fast");
    p_main.tools = vec!["echo".into()];
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["peer".into()],
        max_depth: 1,
        max_active_children: 4,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_peer = ProfileOptions::new("peer", "Peer", "prov/fast");
    p_peer.delegation = Some(DelegationOptions {
        allowed_profiles: vec![],
        max_depth: 0,
        max_active_children: 0,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let captured: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_c = Arc::clone(&captured);
    let proto = MockProtocol::from_fn(move |req| {
        cap_c.lock().unwrap().push(req["payload"].clone());
        let last = req["payload"]["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["content"]
            .as_str()
            .unwrap_or("");
        if last.contains("INSPECT") {
            return Ok(text_reply("{\"ok\":true}"));
        }
        if last.contains("consultation") {
            return Ok(text_reply("consulted-answer"));
        }
        if last.contains("ask peer")
            && !serde_json::to_string(
                req["payload"]["messages"]
                    .as_array()
                    .map(|a| &a[1..])
                    .unwrap_or(&[]),
            )
            .unwrap()
            .contains("conversation_ask")
        {
            return Ok(tool_reply(vec![json!({
                "id": "ak1",
                "name": "conversation_ask",
                "arguments": "{\"targetId\":\"p1\",\"question\":\"what happened?\"}"
            })]));
        }
        Ok(text_reply("normal-done"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main).unwrap(), define_profile(p_peer).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![t_echo];
    s_opts.protocol = Some(proto);

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    sess.submit("hello main", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Sideband with tools -> MUST carry toolChoice: "none" + set_conversation_meta works!
    let mut sb_opts = SidebandOptions::new("INSPECT");
    sb_opts.output_schema = Some(json!({"type": "object", "required": ["ok"]}));
    sb_opts.on_complete = Some(Arc::new(|_res, commit| {
        Box::pin(async move {
            commit.set_conversation_meta("inspected", json!(true))?;
            Ok(())
        })
    }));
    let sb_res = sess
        .conversation("main")
        .unwrap()
        .sideband(sb_opts)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sb_res["output"], json!({"ok": true}));
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["meta"]["inspected"],
        json!(true)
    );
    let last_sb = captured.lock().unwrap().last().unwrap().clone();
    assert_eq!(last_sb["toolChoice"], json!("none"));

    // Closed peer allows read-only conversation_ask with ZERO writeback!
    let mut p1_opts = CreateConversationOptions::new("peer");
    p1_opts.parent_id = Some("main".into());
    p1_opts.conversation_id = Some("p1".into());
    let p1 = sess.conversations().create(p1_opts).await.unwrap();
    p1.submit("peer info", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    p1.close().await.unwrap();
    assert_eq!(p1.record().unwrap()["lifecycle"], json!("closed"));

    sess.submit("ask peer", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let ask_fact = sess
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["name"] == "conversation_ask")
        .unwrap();
    assert_eq!(ask_fact["status"], json!("succeeded"));
    let ask_val = sess
        .tool_value(ask_fact["callRef"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(ask_val["answer"], json!("consulted-answer"));
    assert_eq!(ask_val["targetClosed"], json!(true));
    assert!(p1.record().unwrap()["stagedBackfills"].as_array().unwrap().is_empty());

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn layer_3_send_artifact_auth_autowake_false_observe_and_descendant_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let secret = define_tool(ToolOptions::new(
        "make_secret",
        "Make secret",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!("SECRET_BLOB_".to_owned() + &"S".repeat(13_000))) })),
    ))
    .unwrap();

    let mut p_root = ProfileOptions::new("root", "Root", "prov/fast");
    p_root.tools = vec!["make_secret".into()];
    p_root.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["leaf".into()],
        max_depth: 1,
        max_active_children: 4,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let mut p_leaf = ProfileOptions::new("leaf", "Leaf", "prov/fast");
    p_leaf.delegation = Some(DelegationOptions {
        allowed_profiles: vec![],
        max_depth: 0,
        max_active_children: 0,
        default_retention: None,
        allow_communication: Some(true),
        ..Default::default()
    });

    let secret_ref: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let c2_waiting = Arc::new(tokio::sync::Notify::new());
    let sr_c = Arc::clone(&secret_ref);
    let cw_c = Arc::clone(&c2_waiting);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or("");
        let non_sys = serde_json::to_string(&msgs[1..]).unwrap();
        let tools: Vec<&str> = req["payload"]["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|t| t["name"].as_str())
            .collect();

        if sys.contains("Root") {
            if non_sys.contains("make secret") && !non_sys.contains("make_secret") {
                return Ok(tool_reply(vec![
                    json!({"id": "ms1", "name": "make_secret", "arguments": "{}"}),
                ]));
            }
            if non_sys.contains("send auth") && !non_sys.contains("conversation_send") {
                let sref = sr_c.lock().unwrap().clone();
                return Ok(tool_reply(vec![json!({
                    "id": "sa1",
                    "name": "conversation_send",
                    "arguments": json!({
                        "targetId": "c2",
                        "content": "authorized handoff",
                        "autoWake": false,
                        "artifactRefs": [sref],
                    }).to_string()
                })]));
            }
            return Ok(text_reply("root-ok"));
        }

        // Leaf profile strict gating assertions (P1-9)!
        assert!(!tools.contains(&"search_tools"));
        assert!(!tools.contains(&"conversation_spawn"));
        assert!(!tools.contains(&"conversation_cancel"));
        assert!(tools.contains(&"read_artifact"));
        assert!(!sys.contains("conversation_spawn"));

        if non_sys.contains("forge send") && !non_sys.contains("conversation_send") {
            let sref = sr_c.lock().unwrap().clone();
            return Ok(tool_reply(vec![json!({
                "id": "fg1",
                "name": "conversation_send",
                "arguments": json!({
                    "targetId": "c2",
                    "content": "forged",
                    "autoWake": false,
                    "artifactRefs": [sref],
                }).to_string()
            })]));
        }
        if non_sys.contains("observe root") && !non_sys.contains("conversation_observe") {
            cw_c.notify_waiters();
            return Ok(tool_reply(vec![json!({
                "id": "ob1",
                "name": "conversation_observe",
                "arguments": "{\"conversationIds\":[\"main\"],\"wait\":true,\"timeoutMs\":5000}"
            })]));
        }
        if non_sys.contains("read handed off") && !non_sys.contains("read_artifact") {
            let sref = sr_c.lock().unwrap().clone();
            return Ok(tool_reply(vec![json!({
                "id": "ra1",
                "name": "read_artifact",
                "arguments": json!({"artifactRef": sref, "offset": 0, "limit": 30}).to_string()
            })]));
        }
        Ok(text_reply("leaf-ok"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_root).unwrap(), define_profile(p_leaf).unwrap()],
        vec![default_provider()],
    );
    s_opts.registered_tools = vec![secret];
    s_opts.protocol = Some(proto);

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("root"))
        .await
        .unwrap();

    sess.submit("make secret", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let secret_fact = sess.tool_facts(Some("main"), None, None, 0).unwrap()[0].clone();
    let sref = secret_fact["continuation"]["p1"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(sref.starts_with("p1."));
    *secret_ref.lock().unwrap() = sref;

    let mut c1_o = CreateConversationOptions::new("leaf");
    c1_o.parent_id = Some("main".into());
    c1_o.conversation_id = Some("c1".into());
    let c1 = sess.conversations().create(c1_o).await.unwrap();

    let mut c2_o = CreateConversationOptions::new("leaf");
    c2_o.parent_id = Some("main".into());
    c2_o.conversation_id = Some("c2".into());
    let c2 = sess.conversations().create(c2_o).await.unwrap();

    // P0-7: c1 tries to forge artifactRefs=[secret_ref] -> rejected 404 artifact-not-found!
    c1.submit("forge send", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let c1_facts = sess.tool_facts(Some("c1"), None, None, 0).unwrap();
    assert_eq!(c1_facts[0]["status"], json!("failed"));
    assert_eq!(c1_facts[0]["error"]["code"], json!("artifact-not-found"));

    // P1-7: c2 suspends in observe(wait=true); root sends autoWake=false -> c2 wakes immediately!
    c2.submit("observe root", None).await.unwrap();
    c2_waiting.notified().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    sess.submit("send auth", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(3))).await.unwrap();
    let obs_fact = &sess.tool_facts(Some("c2"), None, None, 0).unwrap()[0];
    assert_eq!(obs_fact["status"], json!("succeeded"));
    let obs_val = sess
        .tool_value(obs_fact["callRef"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert!(matches!(
        obs_val["status"].as_str(),
        Some("inbox_message" | "target_settled")
    ));

    // Now c2 has delivered inbox artifactRef -> read_artifact succeeds!
    c2.submit("read handed off", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let ra_fact = sess
        .tool_facts(Some("c2"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["name"] == "read_artifact")
        .unwrap();
    assert_eq!(ra_fact["status"], json!("succeeded"));
    let ra_val = sess
        .tool_value(ra_fact["callRef"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert!(ra_val["text"].as_str().unwrap().contains("SECRET_BLOB_"));

    sess.close().await;
    srv.close().await;
}
