//! Original channel versions are frozen only in the real initialization batch.
use std::{path::Path, sync::Arc};

use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Channel, Decision, GenerationChannel, InteractiveChannel, LoopChannel,
    ModelStream, Protocol, Replay, ServerOptions, ToolDefinition, WorkflowChannel,
    WorkflowConfiguration,
};

struct NoModel;
#[async_trait::async_trait]
impl Protocol for NoModel {
    async fn stream(&self, _: Value) -> Result<ModelStream, solaris_agent::Error> {
        panic!("protocol must not run");
    }
}

fn channels(version: &str) -> Vec<Channel> {
    let configurations = vec![WorkflowConfiguration {
        name: "sample".into(),
        model: "prov/text".into(),
        tools: Some(vec!["selected".into()]),
        ..Default::default()
    }];
    vec![
        GenerationChannel {
            name: "gen".into(),
            version: version.into(),
            model: "prov/text".into(),
            read_output: Some(Arc::new(|_, _| panic!("read_output must not run"))),
            ..Default::default()
        }
        .into(),
        InteractiveChannel {
            name: "chat".into(),
            version: version.into(),
            model: "prov/text".into(),
            tools: Some(vec!["selected".into()]),
            ..Default::default()
        }
        .into(),
        WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "flow".into(),
            version: version.into(),
            configurations: configurations.clone(),
            progress: None,
            initial: Arc::new(|_| panic!("initial must not run")),
            advance: Arc::new(|_, _| panic!("advance must not run")),
            read_output: Some(Arc::new(|_, _| panic!("read_output must not run"))),
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            delegation: None,
            timeout_ms: None,
        }
        .into(),
        LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "loop".into(),
            version: version.into(),
            configurations,
            interval_ms: 1000,
            progress: None,
            initial: Arc::new(|_| panic!("initial must not run")),
            advance: Arc::new(|_, _| panic!("advance must not run")),
            read_output: Some(Arc::new(|_, _| panic!("read_output must not run"))),
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            delegation: None,
        }
        .into(),
    ]
}

fn server(path: &Path, version: &str, source: &str) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(),
        channels: channels(version),
        providers: vec![
            json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},
            "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]}),
        ],
        authorize: Arc::new(|access| {
            assert_eq!(access["action"], "create");
            Decision::Allow
        }),
        resolve_credential: Arc::new(|_, _| panic!("credential must not run")),
        protocol: Some(Arc::new(NoModel)),
        mcp_sources: Vec::new(),
        registered_tools: vec![ToolDefinition {
            name: "selected".into(),
            description: "test".into(),
            parameters: json!({"type":"object"}),
            parse: Some(Arc::new(|_| panic!("parse must not run"))),
            execute: Arc::new(|_| panic!("execute must not run")),
            to_model: Some(Arc::new(|_| panic!("to_model must not run"))),
            sources: vec![source.into()],
            replay: Replay::Unsafe,
        }],
    })
    .unwrap()
}

fn saved(path: &Path, name: &str, id: &str) -> (Vec<u8>, Value) {
    let bytes = std::fs::read(path.join(name).join(format!("{id}.jsonl"))).unwrap();
    let rows: Vec<_> = bytes
        .split(|b| *b == b'\n')
        .filter(|line| !line.is_empty())
        .collect();
    assert_eq!(rows.len(), 1, "initialization is one real Journal append");
    let row: Value = serde_json::from_slice(rows[0]).unwrap();
    assert_eq!(row["seq"], 1);
    (bytes, row)
}

fn snapshot(row: &Value) -> &Value {
    &row["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == "session")
        .unwrap()["value"]
}

#[tokio::test]
async fn all_kinds_freeze_original_version_across_hot_and_redeployed_cold_opens() {
    let dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let principal = json!({"namespace":"test","id":"owner"});
    let owner = server(dir.path(), "original-A.01", "original-source");
    let mut originals = Vec::new();
    for (name, kind) in [
        ("gen", "generation"),
        ("chat", "interactive"),
        ("flow", "workflow"),
        ("loop", "loop"),
    ] {
        let first = owner
            .create_session(name, &id, principal.clone(), None)
            .await
            .unwrap();
        let (bytes, row) = saved(dir.path(), name, &id);
        let record = snapshot(&row);
        assert_eq!(record["contentVersion"], "original-A.01");
        assert_eq!(record["sessionId"], id);
        assert_eq!(record["channel"], name);
        assert_eq!(record["kind"], kind);
        assert_eq!(record["owner"], principal);
        assert!(record["toolSources"].is_object());
        if name != "gen" {
            assert_eq!(
                record["toolSources"]["selected"],
                json!(["original-source"])
            );
        }
        let hot = owner
            .create_session(name, &id, principal.clone(), None)
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, &hot));
        assert_eq!(saved(dir.path(), name, &id).0, bytes);
        originals.push((name, bytes));
    }
    owner.close().await;
    let owner = server(dir.path(), "deployed-B.02", "new-source");
    for (name, bytes) in originals {
        owner
            .create_session(name, &id, principal.clone(), None)
            .await
            .unwrap();
        assert_eq!(saved(dir.path(), name, &id).0, bytes);
        let fresh = uuid::Uuid::new_v4().to_string();
        owner
            .create_session(name, &fresh, principal.clone(), None)
            .await
            .unwrap();
        assert_eq!(
            snapshot(&saved(dir.path(), name, &fresh).1)["contentVersion"],
            "deployed-B.02"
        );
    }
    owner.close().await;
}

#[tokio::test]
async fn legacy_missing_versions_are_not_backfilled_for_any_kind() {
    let dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let principal = json!({"namespace":"test","id":"owner"});
    let owner = server(dir.path(), "old", "source");
    for name in ["gen", "chat", "flow", "loop"] {
        owner
            .create_session(name, &id, principal.clone(), None)
            .await
            .unwrap();
    }
    owner.close().await;
    let mut originals = Vec::new();
    for name in ["gen", "chat", "flow", "loop"] {
        let (_, mut row) = saved(dir.path(), name, &id);
        for change in row["changes"].as_array_mut().unwrap() {
            if change["id"] == "session" {
                change["value"]
                    .as_object_mut()
                    .unwrap()
                    .remove("contentVersion");
            }
        }
        let mut bytes = serde_json::to_vec(&row).unwrap();
        bytes.push(b'\n');
        std::fs::write(dir.path().join(name).join(format!("{id}.jsonl")), &bytes).unwrap();
        originals.push((name, bytes));
    }
    let owner = server(dir.path(), "new", "changed");
    for (name, bytes) in originals {
        owner
            .create_session(name, &id, principal.clone(), None)
            .await
            .unwrap();
        let (after, row) = saved(dir.path(), name, &id);
        assert_eq!(after, bytes);
        assert!(snapshot(&row).get("contentVersion").is_none());
    }
    owner.close().await;
}

#[tokio::test]
async fn rejected_initial_batch_adopts_nothing_and_retry_commits_version_identity_and_sources_together()
 {
    let dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let principal = json!({"namespace":"test","id":"owner"});
    let path = dir.path().join("chat").join(format!("{id}.jsonl"));
    let owner = server(dir.path(), "rejected-A", &"x".repeat(1024 * 1024));
    for _ in 0..2 {
        let error = owner
            .create_session("chat", &id, principal.clone(), None)
            .await
            .err()
            .unwrap();
        assert_eq!(
            (error.code.as_str(), error.status),
            ("record-too-large", 413)
        );
        assert!(
            std::fs::read(&path).unwrap().is_empty(),
            "no append and no hot registry adoption"
        );
    }
    owner.close().await;
    let owner = server(dir.path(), "retry-B", "small");
    owner
        .create_session("chat", &id, principal.clone(), None)
        .await
        .unwrap();
    let (_, row) = saved(dir.path(), "chat", &id);
    let record = snapshot(&row);
    assert_eq!(record["contentVersion"], "retry-B");
    assert_eq!(record["sessionId"], id);
    assert_eq!(record["channel"], "chat");
    assert_eq!(record["kind"], "interactive");
    assert_eq!(record["owner"], principal);
    assert_eq!(record["toolSources"]["selected"], json!(["small"]));
    owner.close().await;
}
