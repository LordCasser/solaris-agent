use std::{
    future::Future,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use async_stream::stream;
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Handler, ModelStream, Protocol,
    Result, ServerOptions, define_generation_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const ANSWER: &str = "snapshot answer";
const OWNER: &str = r#"{"namespace":"snapshot-test","id":"owner","scope":"team"}"#;
const HASH: &str = "a";

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(3), future)
        .await
        .expect("read snapshot test timed out")
}

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-read-snapshot-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct ReadGate {
    armed: AtomicBool,
    denied: AtomicBool,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}
#[async_trait]
impl Authorizer for ReadGate {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "read" && self.armed.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if access["action"] == "read" && self.denied.load(Ordering::SeqCst) {
            Authorization::Denied
        } else {
            Authorization::Allowed
        }
    }
}
#[async_trait]
impl CredentialResolver for ReadGate {
    async fn resolve(&self, _principal: Value, _reference: &str) -> Result<String> {
        Ok("secret".into())
    }
}

struct HeldProtocol {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}
#[async_trait]
impl Protocol for HeldProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream> {
        let entered = self.entered.clone();
        let release = self.release.clone();
        Ok(Box::pin(
            stream! {entered.notify_one();release.notified().await;yield Ok(json!({"type":"result","text":ANSWER,"stop":"stop"}));},
        ) as ModelStream)
    }
}
struct OutputHandler;
#[async_trait]
impl Handler for OutputHandler {
    fn parse_input(&self, value: Value) -> Result<Value> {
        Ok(value)
    }
    fn render_input(&self, value: Value) -> Result<String> {
        Ok(value["prompt"].as_str().unwrap().to_owned())
    }
    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        Ok(json!({"text":text}))
    }
}

#[derive(Clone, Copy)]
enum Query {
    Find,
    View,
    List,
}
fn project(query: Query, value: &Value) -> (String, u64, Value) {
    match query {
        Query::Find => (
            value["status"].as_str().unwrap().to_owned(),
            value["commitSeq"].as_u64().unwrap(),
            value.get("output").cloned().unwrap_or(Value::Null),
        ),
        Query::View => (
            value["latestInput"]["status"].as_str().unwrap().to_owned(),
            value["commitSeq"].as_u64().unwrap(),
            value["latestInput"]
                .get("output")
                .cloned()
                .unwrap_or(Value::Null),
        ),
        Query::List => (
            value["items"][0]["status"].as_str().unwrap().to_owned(),
            value["items"][0]["commitSeq"].as_u64().unwrap(),
            value["items"][0]
                .get("output")
                .cloned()
                .unwrap_or(Value::Null),
        ),
    }
}

#[derive(Clone, Copy)]
enum Change {
    Complete,
    Cancel,
    Revoke,
}

async fn verify_snapshot(query: Query, change: Change) {
    let temp = TempDir::new();
    let model_entered = Arc::new(Notify::new());
    let model_release = Arc::new(Notify::new());
    let read_entered = Arc::new(Notify::new());
    let read_release = Arc::new(Notify::new());
    let authorizer = Arc::new(ReadGate {
        armed: AtomicBool::new(false),
        denied: AtomicBool::new(false),
        entered: read_entered.clone(),
        release: read_release.clone(),
    });
    let channel=define_generation_channel(json!({"name":"text","version":"1","knowledge":[{"source":"materials","text":"private"}],"generate":{"model":"model/text","instructions":"Answer.","sampling":{"maxOutputTokens":64}}}),Arc::new(OutputHandler)).unwrap();
    let provider = json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":4096,"maxOutputTokens":128}]});
    let mut options = ServerOptions::new(
        temp.0.clone(),
        vec![channel.clone()],
        vec![provider],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            HASH.repeat(64),
        )]),
        authorizer.clone(),
        authorizer.clone(),
    );
    options.protocol = Arc::new(HeldProtocol {
        entered: model_entered.clone(),
        release: model_release.clone(),
    });
    let server = within(AgentServer::create(options)).await.unwrap();
    let session_id = Uuid::new_v4().to_string();
    let principal = serde_json::from_str(OWNER).unwrap();
    let session = within(server.create_session("text", &session_id, principal, None))
        .await
        .unwrap();
    let receipt = within(
        session.submit(
            "q",
            json!({"prompt":"wait for model"}),
            solaris_agent::InputOptions {
                branch_id: session
                    .view()
                    .await
                    .ok()
                    .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap();
    within(model_entered.notified()).await;
    authorizer.armed.store(true, Ordering::SeqCst);
    let query_session = session.clone();
    let query_task = tokio::spawn(async move {
        match query {
            Query::Find => query_session.find_input("q").await.map(Option::unwrap),
            Query::View => query_session.view().await,
            Query::List => query_session.list_inputs(10, None).await,
        }
    });
    within(read_entered.notified()).await;
    if matches!(change, Change::Cancel) {
        assert_eq!(
            within(
                session.cancel(solaris_agent::CancelOptions {
                    branch_id: session
                        .view()
                        .await
                        .ok()
                        .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                    turn_id: None
                })
            )
            .await
            .unwrap()["status"],
            "cancelled"
        );
    }
    model_release.notify_one();
    let expected = if matches!(change, Change::Cancel) {
        json!({"status":"cancelled","code":"cancelled"})
    } else {
        json!({"status":"completed","output":{"text":ANSWER}})
    };
    assert_eq!(within(receipt.wait()).await.unwrap(), expected);
    let completed = match query {
        Query::Find => within(session.find_input("q")).await.unwrap().unwrap(),
        Query::View => within(session.view()).await.unwrap()["latestInput"].clone(),
        Query::List => within(session.list_inputs(10, None)).await.unwrap()["items"][0].clone(),
    };
    assert_eq!(completed["status"], expected["status"]);
    if matches!(change, Change::Revoke) {
        authorizer.denied.store(true, Ordering::SeqCst);
    }
    read_release.notify_one();
    let old = query_task.await.unwrap();
    if matches!(change, Change::Revoke) {
        assert_eq!(old.unwrap_err().code, "forbidden");
        authorizer.denied.store(false, Ordering::SeqCst);
    } else {
        let (status, old_seq, output) = project(query, &old.unwrap());
        assert_eq!(status, "working");
        assert_eq!(output, Value::Null);
        assert!(old_seq < completed["commitSeq"].as_u64().unwrap());
    }
    let fresh = match query {
        Query::Find => within(session.find_input("q")).await.unwrap().unwrap(),
        Query::View => within(session.view()).await.unwrap(),
        Query::List => within(session.list_inputs(10, None)).await.unwrap(),
    };
    let (status, fresh_seq, output) = project(query, &fresh);
    assert_eq!(status, expected["status"].as_str().unwrap());
    assert_eq!(fresh_seq, completed["commitSeq"].as_u64().unwrap());
    assert_eq!(
        output,
        expected.get("output").cloned().unwrap_or(Value::Null)
    );
    within(server.close()).await.unwrap();
}

#[tokio::test]
async fn find_input_returns_the_captured_working_snapshot() {
    verify_snapshot(Query::Find, Change::Complete).await;
}
#[tokio::test]
async fn view_returns_the_captured_working_snapshot() {
    verify_snapshot(Query::View, Change::Complete).await;
}
#[tokio::test]
async fn list_inputs_returns_the_captured_working_snapshot() {
    verify_snapshot(Query::List, Change::Complete).await;
}

#[tokio::test]
async fn captured_snapshot_does_not_adopt_a_later_cancelled_result() {
    verify_snapshot(Query::Find, Change::Cancel).await;
}

#[tokio::test]
async fn captured_snapshot_is_not_delivered_after_read_permission_is_revoked() {
    verify_snapshot(Query::Find, Change::Revoke).await;
}
