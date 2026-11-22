//! Same-key direct requests are unique in flight, independently of investigations.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Error, ModelStream, Protocol, ServerOptions, Session,
    WorkflowChannel, WorkflowConfiguration, define_workflow_channel,
};
use tokio::sync::Semaphore;

const WAIT: Duration = Duration::from_secs(5);
const ID: &str = "00000000-0000-4000-8000-000000000021";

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
    calls: AtomicUsize,
    lanes: Mutex<BTreeMap<String, Arc<Lane>>>,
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
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for Held {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        // The material is the last user message; it doubles as the lane key.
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
        self.calls.fetch_add(1, Ordering::SeqCst);
        let lane = self.lane(&key);
        lane.started.add_permits(1);
        lane.release.acquire().await.unwrap().forget();
        // Direct requests carry no tools: answer with the material itself.
        let result = json!({"type": "result", "stop": "stop", "text": key});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

fn channel(advance: Advance) -> Channel {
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
            instructions: "Answer".into(),
            ..Default::default()
        }],
        progress: None,
        initial: Arc::new(|_| Ok(json!({}))),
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

fn server(path: &Path, channel: Channel, protocol: Arc<Held>) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(),
        channels: vec![channel],
        mcp_sources: Vec::new(),
        registered_tools: vec![],
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]})],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap()
}

async fn open(owner: &AgentServer) -> Arc<Session> {
    owner
        .create_session(
            "flow",
            ID,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap()
}

fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path.join("flow").join(format!("{ID}.jsonl")))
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

#[tokio::test]
async fn duplicate_inflight_request_rejects_before_any_second_external_action() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let advance: Advance = {
        let protocol = Arc::clone(&protocol);
        let path = directory.path().to_owned();
        Arc::new(move |_, context| {
            let protocol = Arc::clone(&protocol);
            let path = path.clone();
            Box::pin(async move {
                let second_context = context.clone();
                let second = async {
                    protocol.started("same").await;
                    let duplicate = second_context
                        .request("same", "probe", Some("same"))
                        .now_or_never();
                    assert!(
                        matches!(&duplicate, Some(Err(error)) if error.code == "invalid-workflow-call"),
                        "duplicate must reject before a second dispatch: {duplicate:?}"
                    );
                    assert_eq!(protocol.calls(), 1);
                    // The rejected call froze no second request and logged no second attempt.
                    let held = records(&path);
                    assert_eq!(
                        held.keys().filter(|id| id.starts_with("request:")).count(),
                        1
                    );
                    assert_eq!(
                        held.keys().filter(|id| id.starts_with("attempt:")).count(),
                        1
                    );
                    protocol.release("same");
                };
                let (first, ()) =
                    tokio::join!(context.request("same", "probe", Some("same")), second);
                let first = first?;
                assert_eq!(first, "same");
                // Sequential third call reads the completed cache entry.
                assert_eq!(context.request("same", "probe", None).await?, first);
                assert_eq!(protocol.calls(), 1);
                context.finish(json!(first))
            })
        })
    };
    let owner = server(directory.path(), channel(advance), Arc::clone(&protocol));
    let session = open(&owner).await;
    let result = settled(&session.submit("r1", "question").unwrap()).await;
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(result["output"], json!("same"));
    assert_eq!(protocol.calls(), 1);
    let held = records(directory.path());
    assert_eq!(held["workflow"]["requests"]["same"]["status"], "completed");
    owner.close().await;
}

#[tokio::test]
async fn inflight_request_does_not_block_phase_save() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let advance: Advance = {
        let protocol = Arc::clone(&protocol);
        Arc::new(move |_, context| {
            let protocol = Arc::clone(&protocol);
            Box::pin(async move {
                let holder = context.clone();
                let request =
                    tokio::spawn(
                        async move { holder.request("direct", "probe", Some("direct")).await },
                    );
                protocol.started("direct").await;
                // S7: a waiting direct request is not part of the phase gate.
                context.save(json!({"phase": 1}))?;
                protocol.release("direct");
                let text = request.await.unwrap()?;
                assert_eq!(text, "direct");
                context.finish(json!(text))
            })
        })
    };
    let owner = server(directory.path(), channel(advance), Arc::clone(&protocol));
    let session = open(&owner).await;
    let result = settled(&session.submit("r1", "question").unwrap()).await;
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(result["output"], json!("direct"));
    let held = records(directory.path());
    assert_eq!(held["workflow"]["saved"]["1"], json!({"phase": 1}));
    assert_eq!(
        held["workflow"]["requests"]["direct"]["status"],
        "completed"
    );
    assert_eq!(protocol.calls(), 1);
    owner.close().await;
}

#[tokio::test]
async fn distinct_keys_overlap_with_independent_cache_entries() {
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
                        let text = context.request(key, "probe", Some(key)).await?;
                        completed.add_permits(1);
                        Ok::<_, Error>(text)
                    }
                };
                let (first, second) = tokio::join!(run("k1"), run("k2"));
                let (first, second) = (first?, second?);
                assert_eq!((first.as_str(), second.as_str()), ("k1", "k2"));
                // Each key keeps its own completed cache entry.
                assert_eq!(context.request("k1", "probe", None).await?, "k1");
                assert_eq!(context.request("k2", "probe", None).await?, "k2");
                context.finish(json!({"k1": first, "k2": second}))
            })
        })
    };
    let owner = server(directory.path(), channel(advance), Arc::clone(&protocol));
    let session = open(&owner).await;
    let submission = session.submit("r1", "question").unwrap();
    protocol.started("k1").await;
    protocol.started("k2").await;
    assert_eq!(
        protocol.calls(),
        2,
        "distinct keys overlap before any release"
    );
    protocol.release("k1");
    tokio::time::timeout(WAIT, completed.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let held = records(directory.path());
    assert_eq!(held["workflow"]["requests"]["k1"]["status"], "completed");
    assert!(held["workflow"]["requests"].get("k2").is_none());
    // The later committer keeps the earlier committer's checkpoint item.
    protocol.release("k2");
    tokio::time::timeout(WAIT, completed.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let held = records(directory.path());
    assert_eq!(held["workflow"]["requests"]["k1"]["status"], "completed");
    assert_eq!(held["workflow"]["requests"]["k2"]["status"], "completed");
    let result = settled(&submission).await;
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(result["output"], json!({"k1": "k1", "k2": "k2"}));
    assert_eq!(protocol.calls(), 2);
    owner.close().await;
}
