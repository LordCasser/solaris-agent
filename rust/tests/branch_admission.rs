//! S3 branch-aware ordinary input admission through the public Session API.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Error, GenerationChannel, LoopChannel, ModelStream,
    Protocol, ServerOptions, Session, WorkflowChannel, WorkflowConfiguration,
    define_generation_channel, define_loop_channel, define_workflow_channel,
};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Script {
    calls: AtomicUsize,
    responses: Mutex<Vec<Value>>,
}

impl Script {
    fn with_responses(responses: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            responses: Mutex::new(responses),
        })
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let response = self.responses.lock().unwrap().remove(0);
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(response) },
        )))
    }
}

fn result(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

fn server(path: &Path, channels: Vec<Channel>, protocol: Arc<Script>) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(),
        channels,
        mcp_sources: Vec::new(), registered_tools: Vec::new(),
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]})],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap()
}

async fn open(owner: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    owner
        .create_session(
            channel,
            id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap()
}

async fn settled(submission: &solaris_agent::Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}

fn rows(path: &Path, channel: &str, id: &str) -> Vec<Value> {
    std::fs::read_to_string(path.join(channel).join(format!("{id}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn records(rows: &[Value]) -> BTreeMap<String, Value> {
    let mut result = BTreeMap::new();
    for change in rows
        .iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
    {
        result.insert(
            change["id"].as_str().unwrap().to_owned(),
            change["value"].clone(),
        );
    }
    result
}

#[tokio::test]
async fn interactive_admission_binds_current_branch_and_replays_old_ids_before_branch_check() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Script::with_responses(vec![result("A answer"), result("B answer")]);
    let channel = solaris_agent::define_interactive_channel(solaris_agent::InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "chat".into(),
        ..Default::default()
    })
    .unwrap();
    let owner = server(directory.path(), vec![channel.into()], Arc::clone(&script));
    let session = open(&owner, "chat", &id).await;

    let original = session.submit("a1", "A question").unwrap();
    assert_eq!(settled(&original).await["status"], "completed");
    let a = session.safe_points(None, None, None).unwrap();
    let branch_a = a["branch"]["branchId"].as_str().unwrap().to_owned();
    let point = a["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap();
    let receipt = session
        .rewind(
            "rewind-b",
            point,
            &branch_a,
            a["branch"]["head"].as_str().unwrap(),
        )
        .unwrap();
    let branch_b = receipt["branch"]["branchId"].as_str().unwrap().to_owned();
    assert_ne!(branch_a, branch_b);

    let before_stale = rows(directory.path(), "chat", &id);
    let calls_before_stale = script.calls.load(Ordering::SeqCst);
    let error = session
        .submit_on_branch("stale", "must not be admitted", &branch_a)
        .err()
        .unwrap();
    assert_eq!(error.code, "stale-branch");
    assert_eq!(rows(directory.path(), "chat", &id), before_stale);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls_before_stale);

    let on_b = session
        .submit_on_branch("b1", "B question", &branch_b)
        .unwrap();
    assert_eq!(settled(&on_b).await["status"], "completed");
    assert_eq!(
        records(&rows(directory.path(), "chat", &id))["input:b1"]["branchId"],
        branch_b
    );

    let before_replay = rows(directory.path(), "chat", &id);
    let calls_before_replay = script.calls.load(Ordering::SeqCst);
    let replay = session
        .submit_on_branch("a1", "different retry body", &branch_a)
        .unwrap();
    assert!(Arc::ptr_eq(&original, &replay));
    assert_eq!(settled(&replay).await["status"], "completed");
    assert_eq!(rows(directory.path(), "chat", &id), before_replay);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls_before_replay);
    owner.close().await;
}

fn workflow_channel(initial_calls: Arc<AtomicUsize>) -> Channel {
    let advance: Advance = Arc::new(|_, context| {
        Box::pin(async move {
            context.finish(json!({"done": true}))?;
            Ok(())
        })
    });
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "probe".into(),
            ..Default::default()
        }],
        progress: None,
        initial: Arc::new(move |content| {
            initial_calls.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"body": content}))
        }),
        advance,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        read_output: None,
        delegation: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}

#[tokio::test]
async fn workflow_initial_is_once_and_rewind_branch_rejects_ordinary_content_before_initial() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let initial_calls = Arc::new(AtomicUsize::new(0));
    let owner = server(
        directory.path(),
        vec![workflow_channel(Arc::clone(&initial_calls))],
        Script::with_responses(vec![]),
    );
    let session = open(&owner, "flow", &id).await;
    let first = session.submit("w1", "initial body").unwrap();
    assert_eq!(settled(&first).await["status"], "completed");
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    let before_second = rows(directory.path(), "flow", &id);
    assert_eq!(
        session.submit("w2", "second initial").err().unwrap().code,
        "input-limit"
    );
    assert_eq!(rows(directory.path(), "flow", &id), before_second);

    let page = session.safe_points(None, None, None).unwrap();
    let branch_a = page["branch"]["branchId"].as_str().unwrap();
    let point = page["items"].as_array().unwrap()[0]["pointId"]
        .as_str()
        .unwrap();
    let receipt = session
        .rewind(
            "rewind-flow",
            point,
            branch_a,
            page["branch"]["head"].as_str().unwrap(),
        )
        .unwrap();
    let branch_b = receipt["branch"]["branchId"].as_str().unwrap();
    let before_fork_content = rows(directory.path(), "flow", &id);
    assert_eq!(
        session
            .submit_on_branch("w2", "must use continuation", branch_b)
            .err()
            .unwrap()
            .code,
        "invalid-input"
    );
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rows(directory.path(), "flow", &id), before_fork_content);
    assert_eq!(
        records(&before_fork_content)["input:w1"]["branchId"],
        branch_a
    );
    owner.close().await;
}

#[tokio::test]
async fn explicit_branch_target_is_unsupported_for_generation_and_loop() {
    let directory = tempfile::tempdir().unwrap();
    let generation = define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "generate".into(),
        ..Default::default()
    })
    .unwrap();
    let advance: Advance = Arc::new(|_, context| {
        Box::pin(async move {
            context.finish(json!({"done": true}))?;
            Ok(())
        })
    });
    let loop_channel = define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "loop".into(),
        version: "1".into(),
        interval_ms: 60_000,
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "probe".into(),
            ..Default::default()
        }],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|content| Ok(json!({"body": content}))),
        advance,
        read_output: None,
        delegation: None,
    })
    .unwrap();
    let owner = server(
        directory.path(),
        vec![generation.into(), loop_channel.into()],
        Script::with_responses(vec![]),
    );
    for channel in ["gen", "loop"] {
        let id = Uuid::new_v4().to_string();
        let session = open(&owner, channel, &id).await;
        let error = session
            .submit_on_branch("r1", "content", "b1")
            .err()
            .unwrap();
        assert_eq!(error.code, "unsupported-capability");
    }
    owner.close().await;
}
