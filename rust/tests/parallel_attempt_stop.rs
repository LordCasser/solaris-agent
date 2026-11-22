//! S7 stop accounting: settle every pending investigation attempt owned by the stopped input.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Error, ModelStream, Protocol, ServerOptions, Session,
    WorkflowChannel, WorkflowConfiguration, define_workflow_channel,
};
use tokio::sync::Semaphore;

const WAIT: Duration = Duration::from_secs(5);
const SESSION_ID: &str = "00000000-0000-4000-8000-000000000007";

struct Held {
    started: Semaphore,
    requests: Mutex<Vec<Value>>,
}

impl Default for Held {
    fn default() -> Self {
        Self {
            started: Semaphore::new(0),
            requests: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl Protocol for Held {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        self.started.add_permits(1);
        std::future::pending::<()>().await;
        unreachable!()
    }
}

fn channel() -> Channel {
    let advance: Advance = Arc::new(|_, context| {
        Box::pin(async move {
            let (first, second) = tokio::join!(
                context.investigate("first", "probe", Some("first")),
                context.investigate("second", "probe", Some("second")),
            );
            context.finish(json!([first?, second?]))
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
            instructions: "Probe".into(),
            end: Some(json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})),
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

fn server(path: &Path, protocol: Arc<Held>) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(),
        channels: vec![channel()],
        mcp_sources: Vec::new(), registered_tools: vec![],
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
            SESSION_ID,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap()
}

fn records(path: &Path) -> BTreeMap<String, Value> {
    let journal = path.join("flow").join(format!("{SESSION_ID}.jsonl"));
    std::fs::read_to_string(journal)
        .unwrap()
        .lines()
        .flat_map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|change| {
                    (
                        change["id"].as_str().unwrap().to_owned(),
                        change["value"].clone(),
                    )
                })
                .collect::<Vec<_>>()
        })
        .collect()
}

#[tokio::test]
async fn close_settles_all_pending_investigations_and_cold_open_reads_the_results() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let owner = server(directory.path(), Arc::clone(&protocol));
    let session = open(&owner).await;
    let _submission = session.submit("original-input", "question").unwrap();
    for _ in 0..2 {
        tokio::time::timeout(WAIT, protocol.started.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    assert_eq!(protocol.requests.lock().unwrap().len(), 2);

    owner.close().await;
    let stopped = records(directory.path());
    assert_eq!(
        stopped
            .iter()
            .filter(|(id, value)| id.starts_with("attempt:")
                && value["error"]["code"] == "stop-unknown")
            .count(),
        2
    );

    let reopened_owner = server(directory.path(), Arc::new(Held::default()));
    let reopened = open(&reopened_owner).await;
    assert_eq!(reopened.view().unwrap()["status"], "accepted");
    let cold = records(directory.path());
    assert_eq!(
        cold.iter()
            .filter(|(id, value)| id.starts_with("attempt:")
                && value["error"]["code"] == "stop-unknown")
            .count(),
        2
    );
    reopened_owner.close().await;
}

#[tokio::test]
async fn cancel_settles_both_investigations_and_cold_open_reads_the_results() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let owner = server(directory.path(), Arc::clone(&protocol));
    let session = open(&owner).await;
    let submission = session.submit("original-input", "question").unwrap();
    for _ in 0..2 {
        tokio::time::timeout(WAIT, protocol.started.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    assert_eq!(protocol.requests.lock().unwrap().len(), 2);

    let stopped = tokio::time::timeout(WAIT, session.cancel(Default::default()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stopped["status"], "cancelled");
    assert_eq!(submission.wait().await, stopped);
    let current = records(directory.path());
    let attempts: Vec<_> = current
        .iter()
        .filter(|(id, _)| id.starts_with("attempt:"))
        .collect();
    assert_eq!(attempts.len(), 2);
    for (id, attempt) in attempts {
        assert_eq!(attempt["status"], "failed", "{id}");
        assert_eq!(attempt["error"]["code"], "stop-unknown", "{id}");
        let reference = id
            .strip_prefix("attempt:")
            .unwrap()
            .rsplit_once(':')
            .unwrap()
            .0;
        assert_eq!(
            current[&format!("request:{reference}")]["owner"]["submissionId"],
            "original-input"
        );
    }
    owner.close().await;

    let reopened_owner = server(directory.path(), Arc::new(Held::default()));
    let reopened = open(&reopened_owner).await;
    assert_eq!(reopened.view().unwrap()["status"], "cancelled");
    let cold = records(directory.path());
    assert_eq!(
        cold.iter()
            .filter(|(id, value)| id.starts_with("attempt:")
                && value["error"]["code"] == "stop-unknown")
            .count(),
        2
    );
    reopened_owner.close().await;
}
