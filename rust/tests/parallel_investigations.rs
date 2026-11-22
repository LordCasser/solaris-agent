//! S7 first increment: native future overlap and invocation-local key ownership.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Error, LoopChannel, ModelStream, Protocol,
    ServerOptions, Session, WorkflowChannel, WorkflowConfiguration, define_loop_channel,
    define_workflow_channel,
};
use tokio::sync::Semaphore;

const WAIT: Duration = Duration::from_secs(5);

struct Lane {
    started: Semaphore,
    release: Semaphore,
}

impl Default for Lane {
    fn default() -> Self {
        Self {
            started: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }
}

#[derive(Default)]
struct Held {
    lanes: Mutex<BTreeMap<String, Arc<Lane>>>,
    requests: Mutex<Vec<Value>>,
    answer: Mutex<Option<String>>,
}

impl Held {
    fn lane(&self, key: &str) -> Arc<Lane> {
        Arc::clone(self.lanes.lock().unwrap().entry(key.into()).or_default())
    }

    async fn started(&self, key: &str) {
        let lane = self.lane(key);
        tokio::time::timeout(WAIT, lane.started.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }

    fn release(&self, key: &str) {
        self.lane(key).release.add_permits(1);
    }

    fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

#[async_trait]
impl Protocol for Held {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let key = request["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .rev()
            .find(|message| message["role"] == "user")
            .unwrap()["content"]
            .as_str()
            .unwrap()
            .to_owned();
        self.requests.lock().unwrap().push(request);
        let lane = self.lane(&key);
        lane.started.add_permits(1);
        lane.release.acquire().await.unwrap().forget();
        let answer = self.answer.lock().unwrap().clone().unwrap_or(key);
        let result = json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
            {"id": "end-call", "name": "end", "arguments": json!({"answer": answer}).to_string()}
        ]});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

fn channel(advance: Advance, looping: bool, limited: bool) -> Channel {
    let configurations = vec![WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe".into(),
        end: Some(
            json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}),
        ),
        ..Default::default()
    }];
    // Each key needs its own budget: a shared budget would fail K2/K4.
    let ceiling = limited.then_some(1);
    if looping {
        define_loop_channel(LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "flow".into(),
            version: "1".into(),
            interval_ms: 3_600_000,
            configurations,
            progress: None,
            initial: Arc::new(|_| Ok(json!({}))),
            advance,
            timeout_ms: None,
            max_model_calls: ceiling,
            max_tool_calls: ceiling,
            max_concurrent_tools: None,
            read_output: None,
            delegation: None,
        })
        .unwrap()
        .into()
    } else {
        define_workflow_channel(WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "flow".into(),
            version: "1".into(),
            configurations,
            progress: None,
            initial: Arc::new(|_| Ok(json!({}))),
            advance,
            max_model_calls: ceiling,
            max_tool_calls: ceiling,
            max_concurrent_tools: None,
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
        .unwrap()
        .into()
    }
}

fn server(path: &Path, channel: Channel, protocol: Arc<Held>) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(), channels: vec![channel], mcp_sources: Vec::new(), registered_tools: vec![],
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]})],
        authorize: Arc::new(|_| Decision::Allow), resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    }).unwrap()
}

async fn open(owner: &AgentServer) -> Arc<Session> {
    owner
        .create_session(
            "flow",
            "00000000-0000-4000-8000-000000000007",
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap()
}

fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path.join("flow/00000000-0000-4000-8000-000000000007.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn records(path: &Path) -> BTreeMap<String, Value> {
    let mut held = BTreeMap::new();
    for row in rows(path) {
        for change in row["changes"].as_array().unwrap() {
            held.insert(
                change["id"].as_str().unwrap().into(),
                change["value"].clone(),
            );
        }
    }
    held
}

async fn settled(submission: &solaris_agent::Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}

async fn overlap(looping: bool, count: usize) {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let completed = Arc::new(Semaphore::new(0));
    let advance: Advance = {
        let completed = Arc::clone(&completed);
        Arc::new(move |_, context| {
            let completed = Arc::clone(&completed);
            Box::pin(async move {
                let run = |key: &'static str| {
                    let context = context.clone();
                    let completed = Arc::clone(&completed);
                    async move {
                        let result = context.investigate(key, "probe", Some(key)).await?;
                        completed.add_permits(1);
                        Ok::<_, Error>(result)
                    }
                };
                let results = if count == 2 {
                    let (a, b) = tokio::join!(run("a"), run("b"));
                    vec![a?, b?]
                } else {
                    let (a, b, c, d) = tokio::join!(run("a"), run("b"), run("c"), run("d"));
                    vec![a?, b?, c?, d?]
                };
                context.finish(json!(results))
            })
        })
    };
    let owner = server(
        directory.path(),
        channel(advance, looping, true),
        Arc::clone(&protocol),
    );
    let session = open(&owner).await;
    let submission = session.submit("r1", "question").unwrap();
    let keys = &["a", "b", "c", "d"][..count];
    for key in keys {
        protocol.started(key).await;
    }
    assert_eq!(
        protocol.calls(),
        count,
        "all native futures overlap before any release"
    );
    let held = records(directory.path());
    let turns: BTreeSet<_> = keys
        .iter()
        .map(|key| {
            let record_key = held["workflow"]["investigations"][key]["conversationKey"]
                .as_str()
                .unwrap();
            assert_eq!(
                record_key,
                if looping {
                    format!("conversation:investigation:r1:{key}")
                } else {
                    format!("conversation:investigation:{key}")
                }
            );
            held[record_key]["turnId"].as_str().unwrap().to_owned()
        })
        .collect();
    assert_eq!(turns.len(), count);
    for (index, key) in keys.iter().rev().enumerate() {
        protocol.release(key);
        tokio::time::timeout(WAIT, completed.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        let held = records(directory.path());
        for sibling in keys.iter().rev().take(index + 1) {
            assert_eq!(
                held["workflow"]["investigations"][sibling]["candidate"],
                json!({"answer": sibling})
            );
        }
    }
    let result = settled(&submission).await;
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(
        result["output"],
        json!(
            keys.iter()
                .map(|key| json!({"answer": key}))
                .collect::<Vec<_>>()
        )
    );
    assert_eq!(protocol.calls(), count);
    owner.close().await;
}

#[tokio::test]
async fn workflow_k2_overlap_reverse_completion() {
    overlap(false, 2).await;
}
#[tokio::test]
async fn workflow_k4_overlap_reverse_completion() {
    overlap(false, 4).await;
}
#[tokio::test]
async fn loop_k2_overlap_reverse_completion() {
    overlap(true, 2).await;
}
#[tokio::test]
async fn loop_k4_overlap_reverse_completion() {
    overlap(true, 4).await;
}

#[tokio::test]
async fn duplicate_inflight_is_rejected_and_completed_key_is_cached() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let advance: Advance = {
        let protocol = Arc::clone(&protocol);
        Arc::new(move |_, context| {
            let protocol = Arc::clone(&protocol);
            Box::pin(async move {
                let second_context = context.clone();
                let second = async {
                    protocol.started("same").await;
                    let duplicate = second_context
                        .investigate("same", "probe", Some("same"))
                        .now_or_never();
                    assert!(
                        matches!(duplicate, Some(Err(ref error)) if error.code == "invalid-workflow-call"),
                        "duplicate must reject synchronously before a second external wait: {duplicate:?}"
                    );
                    assert_eq!(protocol.calls(), 1);
                    protocol.release("same");
                };
                let (first, ()) =
                    tokio::join!(context.investigate("same", "probe", Some("same")), second);
                let first = first?;
                assert_eq!(
                    context.investigate("same", "probe", Some("same")).await?,
                    first
                );
                assert_eq!(protocol.calls(), 1);
                context.finish(first)
            })
        })
    };
    let owner = server(
        directory.path(),
        channel(advance, false, false),
        Arc::clone(&protocol),
    );
    let session = open(&owner).await;
    let result = settled(&session.submit("r1", "question").unwrap()).await;
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(protocol.calls(), 1);
    owner.close().await;
}

#[tokio::test]
async fn dropping_investigate_future_releases_key() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let advance: Advance = {
        let protocol = Arc::clone(&protocol);
        Arc::new(move |_, context| {
            let protocol = Arc::clone(&protocol);
            Box::pin(async move {
                let mut first = Box::pin(context.investigate("same", "probe", Some("same")));
                tokio::select! {
                    _ = protocol.started("same") => {},
                    result = &mut first => panic!("unexpected completion: {result:?}"),
                }
                drop(first);
                protocol.release("same");
                let candidate = context.investigate("same", "probe", Some("same")).await?;
                assert_eq!(protocol.calls(), 2);
                context.finish(candidate)
            })
        })
    };
    let owner = server(
        directory.path(),
        channel(advance, false, false),
        Arc::clone(&protocol),
    );
    let session = open(&owner).await;
    let result = settled(&session.submit("r1", "question").unwrap()).await;
    assert_eq!(result["status"], "completed", "{result}");
    let held = records(directory.path());
    assert_eq!(
        held.keys().filter(|key| key.starts_with("turn:")).count(),
        1,
        "retry restores the original carrier"
    );
    owner.close().await;
}

#[tokio::test]
async fn journal_rejects_candidate_without_adopting_its_completion() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    *protocol.answer.lock().unwrap() = Some("x".repeat(1_048_000));
    let advance: Advance = {
        let protocol = Arc::clone(&protocol);
        let path = directory.path().to_owned();
        Arc::new(move |_, context| {
            let protocol = Arc::clone(&protocol);
            let path = path.clone();
            Box::pin(async move {
                protocol.release("a");
                // Keep a successfully committed sibling before the oversized candidate.
                *protocol.answer.lock().unwrap() = None;
                let sibling = context.investigate("a", "probe", Some("a")).await?;
                *protocol.answer.lock().unwrap() = Some("x".repeat(1_048_000));
                protocol.release("b");
                let error = context
                    .investigate("b", "probe", Some("b"))
                    .await
                    .unwrap_err();
                assert_eq!(error.code, "record-too-large");
                let held = records(&path);
                assert_eq!(
                    held["workflow"]["investigations"]["a"]["candidate"],
                    sibling
                );
                assert_eq!(held["workflow"]["investigations"]["b"]["status"], "active");
                assert!(
                    held["workflow"]["investigations"]["b"]
                        .get("candidate")
                        .is_none()
                );
                let record = held["workflow"]["investigations"]["b"]["conversationKey"]
                    .as_str()
                    .unwrap();
                let turn = held[record]["turnId"].as_str().unwrap();
                assert_eq!(held[&format!("turn:{turn}")]["status"], "running");
                // End terminal, turn closure and candidate must not appear in any rejected batch.
                assert!(!held.iter().any(|(key, value)| key.starts_with("call:")
                    && value["turnId"] == turn
                    && value["status"] == "succeeded"));
                Err(error)
            })
        })
    };
    let owner = server(
        directory.path(),
        channel(advance, false, false),
        Arc::clone(&protocol),
    );
    let session = open(&owner).await;
    let result = settled(&session.submit("r1", "question").unwrap()).await;
    assert_eq!(result["status"], "failed", "{result}");
    assert_eq!(result["code"], "record-too-large");
    assert_eq!(protocol.calls(), 2);
    assert_eq!(
        records(directory.path())["workflow"]["investigations"]["a"]["status"],
        "completed"
    );
    owner.close().await;
}

#[tokio::test]
async fn journal_rejects_creation_without_publishing_carrier_and_key_can_retry() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let advance: Advance = {
        let protocol = Arc::clone(&protocol);
        let path = directory.path().to_owned();
        Arc::new(move |_, context| {
            let protocol = Arc::clone(&protocol);
            let path = path.clone();
            Box::pin(async move {
                let before = rows(&path);
                let error = context
                    .investigate("same", "probe", Some(&"x".repeat(1_048_576)))
                    .await
                    .unwrap_err();
                assert_eq!(error.code, "record-too-large");
                assert_eq!(rows(&path), before);
                assert!(
                    records(&path)["workflow"]["investigations"]
                        .as_object()
                        .unwrap()
                        .is_empty()
                );
                assert_eq!(protocol.calls(), 0);
                protocol.release("same");
                let candidate = context.investigate("same", "probe", Some("same")).await?;
                context.finish(candidate)
            })
        })
    };
    let owner = server(
        directory.path(),
        channel(advance, false, true),
        Arc::clone(&protocol),
    );
    let session = open(&owner).await;
    let result = settled(&session.submit("r1", "question").unwrap()).await;
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(protocol.calls(), 1);
    let held = records(directory.path());
    assert_eq!(
        held.keys().filter(|key| key.starts_with("turn:")).count(),
        1
    );
    owner.close().await;
}
