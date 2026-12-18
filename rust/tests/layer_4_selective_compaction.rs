//! Layer 4 integration tests: selective CompactionPlan, recall_context (verbatim + synthesized + inverted range), compaction.model outside allowed, rewind inheritance.

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CompactionOptions, ContextOptions, CreateSessionOptions, ProfileOptions,
    create_agent_server, define_profile,
};

use common::{MockProtocol, default_provider, text_reply, tool_reply};

#[tokio::test]
async fn layer_4_selective_compaction_recall_context_and_rewind_inheritance() {
    let dir = tempfile::tempdir().unwrap();
    let mut p = ProfileOptions::new("main", "Compactor", "prov/fast");
    p.models.allowed = Some(vec!["prov/fast".into()]);
    p.models.default_effort = Some("high".into());
    // P1-5: compaction.model ("prov/compact") is outside profile.models.allowed AND does not declare reasoningEfforts!
    p.context = Some(ContextOptions {
        headroom_tokens: Some(1024),
        compaction: Some(CompactionOptions {
            prompt: Some("Keep important facts.".into()),
            background_trigger_ratio: Some(0.75),
            blocking_limit_ratio: Some(0.95),
            model: Some("prov/compact".into()),
            tools_mode: None,
            ..Default::default()
        }),
        ..Default::default()
    });

    let comp_models: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let cm_c = Arc::clone(&comp_models);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().unwrap()["content"].as_str().unwrap_or("");
        let tools: Vec<&str> = req["payload"]["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|t| t["name"].as_str())
            .collect();

        if req["payload"].get("responseFormat").is_some() {
            cm_c.lock()
                .unwrap()
                .push(req["payload"]["model"].as_str().unwrap_or("").to_owned());
            // Selective plan: compact u_1..u_2 (Turn 1), keep u_3..u_4 (Turn 2)!
            return Ok(text_reply(
                &json!({
                    "spans": [
                        {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Short summary ALPHA-99.", "preservedRefs": null},
                        {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": null, "preservedRefs": null}
                    ]
                })
                .to_string(),
            ));
        }
        if last == "turn1" {
            // P1-9: Before any compaction exists, recall_context MUST NOT be mounted!
            assert!(!tools.contains(&"recall_context"));
            return Ok(text_reply(&format!(
                "reply-1-ALPHA-99 {}",
                "verbose-detail ".repeat(40)
            )));
        }
        if last == "turn2" {
            return Ok(text_reply("reply-2-kept"));
        }
        if last == "recall u1" {
            // After compaction, recall_context IS mounted!
            assert!(tools.contains(&"recall_context"));
            return Ok(tool_reply(vec![json!({
                "id": "rc1",
                "name": "recall_context",
                "arguments": "{\"startUnitId\":\"c_1\",\"endUnitId\":\"c_1\"}"
            })]));
        }
        if last == "bad range" {
            return Ok(tool_reply(vec![json!({
                "id": "rc2",
                "name": "recall_context",
                "arguments": "{\"startUnitId\":\"u_3\",\"endUnitId\":\"c_1\"}"
            })]));
        }
        Ok(text_reply("after-recall"))
    });

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    s_opts.protocol = Some(proto);

    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    sess.submit("turn1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let pt_t1 = sess.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    sess.submit("turn2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Run manual selective compaction using prov/compact (outside allowed, no incompatible effort inherited!)
    let view = sess.compact(Some("main"), None).await.unwrap().unwrap();
    assert_eq!(view["generation"], json!(1));
    assert_eq!(view["entries"][0]["kind"], json!("compact"));
    assert!(view["entries"][0]["unitRanges"].is_array());
    assert_eq!(comp_models.lock().unwrap().as_slice(), &["compact"]);

    // 0-LLM-call local range recall over compacted span c_1!
    sess.submit("recall u1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let rc_fact = sess
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["name"] == "recall_context")
        .unwrap();
    assert_eq!(rc_fact["status"], json!("succeeded"));
    let rc_val = sess
        .tool_value(rc_fact["callRef"].as_str().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(rc_val["mode"], json!("range"));
    assert_eq!(rc_val["units"][0]["status"], json!("compacted"));
    assert!(rc_val.to_string().contains("reply-1-ALPHA-99"));

    // Inverted physical range (u_2..c_1) MUST fail with invalid-arguments!
    sess.submit("bad range", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let bad_fact = sess
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .last()
        .unwrap();
    assert_eq!(bad_fact["status"], json!("failed"));
    assert_eq!(bad_fact["error"]["code"], json!("invalid-arguments"));

    // Rewind to pt_t1 (before compaction existed) -> CompactionView cleared cleanly!
    sess.rewind(&pt_t1, None, None).await.unwrap();
    let ctx = sess.conversation("main").unwrap().context().unwrap();
    assert_eq!(ctx["compaction"], Value::Null);
    assert_eq!(sess.messages(Some("main")).unwrap().len(), 2);

    sess.close().await;
    srv.close().await;
}
