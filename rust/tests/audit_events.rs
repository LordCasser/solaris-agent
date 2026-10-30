use std::{
    future::Future,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_stream::stream;
use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Error, Handler, ModelStream,
    Protocol, Result, ServerOptions, Tool, ToolContext, ToolHandler, define_interactive_channel,
};
use tokio::sync::{Notify, mpsc};
use uuid::Uuid;

const OWNER: &str = r#"{"namespace":"events-audit","id":"owner","scope":"team"}"#;

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(3), future)
        .await
        .expect("event audit timed out")
}

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-events-audit-{}", Uuid::new_v4()));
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
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for ReadGate {
    async fn resolve(&self, _principal: Value, _reference: &str) -> Result<String> {
        Ok("secret".into())
    }
}

struct DefaultHandler;
#[async_trait]
impl Handler for DefaultHandler {
    fn parse_input(&self, value: Value) -> Result<Value> {
        Ok(value)
    }
    fn render_input(&self, value: Value) -> Result<String> {
        value["prompt"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| Error::new("invalid-input", 400))
    }
    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        Ok(json!(text))
    }
}

fn channel() -> solaris_agent::Channel {
    define_interactive_channel(
        json!({"name":"chat","version":"1","tools":["query"],"conversation":{
            "model":"model/text","instructions":"Answer the user.",
            "sampling":{"maxOutputTokens":64},"tools":["query"]
        }}),
        Arc::new(DefaultHandler),
    )
    .unwrap()
}

fn tool() -> Tool {
    Tool::new(
        json!({"name":"query","description":"Query records.","parameters":{
            "type":"object","properties":{"token":{"type":"string"}},"required":["token"]
        },"replay":"safe","sources":["records"]}),
        Arc::new(QueryTool),
    )
    .unwrap()
}

struct QueryTool;
#[async_trait]
impl ToolHandler for QueryTool {
    async fn execute(&self, _args: Value, _context: ToolContext) -> Result<Value> {
        Ok(json!({"ok":true}))
    }
}

async fn server(
    path: PathBuf,
    protocol: Arc<dyn Protocol>,
    authorizer: Arc<ReadGate>,
) -> AgentServer {
    let provider = json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1",
        "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":4096,"maxOutputTokens":128}]});
    let authorize: Arc<dyn Authorizer> = authorizer.clone();
    let resolver: Arc<dyn CredentialResolver> = authorizer;
    let mut options = ServerOptions::new(
        path,
        vec![channel()],
        vec![provider],
        std::collections::HashMap::from([(
            channel().config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        authorize,
        resolver,
    );
    options.protocol = protocol;
    options.registered_tools = vec![tool()];
    within(AgentServer::create(options)).await.unwrap()
}

struct RaceProtocol {
    calls: AtomicUsize,
    first: Arc<Notify>,
    release_first: Arc<Notify>,
    second: Arc<Notify>,
    release_delta: Arc<Notify>,
    delta_read: Arc<Notify>,
}
#[async_trait]
impl Protocol for RaceProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let first = self.first.clone();
        let release_first = self.release_first.clone();
        let second = self.second.clone();
        let release_delta = self.release_delta.clone();
        let delta_read = self.delta_read.clone();
        if call == 0 {
            Ok(Box::pin(stream! {
                first.notify_one();
                release_first.notified().await;
                yield Ok(json!({"type":"result","text":"","stop":"tools","toolCalls":[
                    {"id":"provider-call","name":"query","arguments":"{\"token\":\"raw-tool-parameter\"}"}
                ]}));
            }) as ModelStream)
        } else {
            Ok(Box::pin(stream! {
                second.notify_one();
                release_delta.notified().await;
                yield Ok(json!({"type":"delta","text":"temporary"}));
                delta_read.notified().await;
                yield Ok(json!({"type":"result","text":"final","stop":"stop"}));
            }) as ModelStream)
        }
    }
}

#[tokio::test]
async fn final_message_commit_survives_slow_read_authorization() {
    let temp = TempDir::new();
    let gate_entered = Arc::new(Notify::new());
    let gate_release = Arc::new(Notify::new());
    let authorizer = Arc::new(ReadGate {
        armed: AtomicBool::new(false),
        entered: gate_entered.clone(),
        release: gate_release.clone(),
    });
    let first = Arc::new(Notify::new());
    let release_first = Arc::new(Notify::new());
    let second = Arc::new(Notify::new());
    let release_delta = Arc::new(Notify::new());
    let delta_read = Arc::new(Notify::new());
    let protocol = Arc::new(RaceProtocol {
        calls: AtomicUsize::new(0),
        first: first.clone(),
        release_first: release_first.clone(),
        second: second.clone(),
        release_delta: release_delta.clone(),
        delta_read: delta_read.clone(),
    });
    let server = server(temp.0.clone(), protocol, authorizer.clone()).await;
    let session = within(server.create_session(
        "chat",
        &Uuid::new_v4().to_string(),
        serde_json::from_str(OWNER).unwrap(),
        None,
    ))
    .await
    .unwrap();
    let receipt = within(
        session.submit(
            "turn",
            json!("investigate"),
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
    within(first.notified()).await;

    let (tx, mut rx) = mpsc::unbounded_channel();
    let observed_session = session.clone();
    let observer = tokio::spawn(async move {
        let mut events = observed_session.watch("turn").await.unwrap();
        while let Some(event) = events.next().await {
            let event = event.unwrap();
            let done = event["type"] == "result";
            tx.send(event).unwrap();
            if done {
                break;
            }
        }
    });
    let snapshot = within(rx.recv()).await.unwrap();
    assert_eq!(snapshot["type"], "snapshot");
    release_first.notify_one();
    let mut events = vec![snapshot];
    loop {
        let event = within(rx.recv()).await.unwrap();
        let tool_message_seen =
            event["type"] == "message" && event["message"]["role"] == "assistant";
        events.push(event);
        if tool_message_seen {
            break;
        }
    }
    within(second.notified()).await;
    authorizer.armed.store(true, Ordering::SeqCst);
    release_delta.notify_one();
    within(gate_entered.notified()).await;
    delta_read.notify_one();
    assert_eq!(
        within(receipt.wait()).await.unwrap(),
        json!({"status":"completed","output":"final"})
    );
    gate_release.notify_one();
    while events.last().is_none_or(|event| event["type"] != "result") {
        events.push(within(rx.recv()).await.unwrap());
    }
    within(observer).await.unwrap();

    let final_index = events
        .iter()
        .position(|event| event["type"] == "message" && event["message"]["content"] == "final")
        .unwrap();
    let result_index = events
        .iter()
        .position(|event| event["type"] == "result")
        .unwrap();
    assert!(final_index < result_index);
    let final_event = &events[final_index];
    assert_eq!(
        final_event["message"]["turnId"],
        final_event["input"]["turnId"]
    );
    assert_eq!(
        final_event["input"]["commitSeq"],
        final_event["message"]["position"]["commitSeq"]
    );
    assert_eq!(
        events[result_index]["input"]["commitSeq"],
        final_event["message"]["position"]["commitSeq"]
    );
    assert!(
        !serde_json::to_string(&events)
            .unwrap()
            .contains("raw-tool-parameter")
    );
    within(server.close()).await.unwrap();
}

struct QueueProtocol {
    calls: AtomicUsize,
    first: Arc<Notify>,
    release_first: Arc<Notify>,
}
#[async_trait]
impl Protocol for QueueProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        let first = self.first.clone();
        let release = self.release_first.clone();
        if call == 0 {
            Ok(Box::pin(
                stream! {first.notify_one();release.notified().await;yield Ok(json!({"type":"result","text":"first answer","stop":"stop"}));},
            ) as ModelStream)
        } else {
            Ok(Box::pin(futures_util::stream::iter(vec![Ok(
                json!({"type":"result","text":"queued answer","stop":"stop"}),
            )])) as ModelStream)
        }
    }
}

#[tokio::test]
async fn queued_input_inclusion_publishes_its_user_message() {
    let temp = TempDir::new();
    let authorizer = Arc::new(ReadGate {
        armed: AtomicBool::new(false),
        entered: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
    });
    let first_entered = Arc::new(Notify::new());
    let release_first = Arc::new(Notify::new());
    let server = server(
        temp.0.clone(),
        Arc::new(QueueProtocol {
            calls: AtomicUsize::new(0),
            first: first_entered.clone(),
            release_first: release_first.clone(),
        }),
        authorizer,
    )
    .await;
    let session = within(server.create_session(
        "chat",
        &Uuid::new_v4().to_string(),
        serde_json::from_str(OWNER).unwrap(),
        None,
    ))
    .await
    .unwrap();
    let first = within(
        session.submit(
            "first",
            json!("first prompt"),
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
    within(first_entered.notified()).await;
    let queued = within(
        session.submit(
            "queued",
            json!("queued prompt"),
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
    assert_eq!(queued.input["delivery"], "queued");

    let (tx, mut rx) = mpsc::unbounded_channel();
    let observed_session = session.clone();
    let observer = tokio::spawn(async move {
        let mut events = observed_session.watch("queued").await.unwrap();
        while let Some(event) = events.next().await {
            let event = event.unwrap();
            let done = event["type"] == "result";
            tx.send(event).unwrap();
            if done {
                break;
            }
        }
    });
    let mut events = vec![within(rx.recv()).await.unwrap()];
    assert_eq!(events[0]["type"], "snapshot");
    release_first.notify_one();
    assert_eq!(within(first.wait()).await.unwrap()["status"], "completed");
    assert_eq!(within(queued.wait()).await.unwrap()["status"], "completed");
    while events.last().is_none_or(|event| event["type"] != "result") {
        events.push(within(rx.recv()).await.unwrap());
    }
    within(observer).await.unwrap();
    let user_event = events
        .iter()
        .position(|event| event["type"] == "message" && event["message"]["role"] == "user")
        .unwrap();
    assert_eq!(events[user_event]["message"]["content"], "queued prompt");
    assert_eq!(
        events[user_event]["input"]["commitSeq"],
        events[user_event]["message"]["position"]["commitSeq"]
    );
    assert!(
        user_event
            < events
                .iter()
                .position(|event| event["type"] == "result")
                .unwrap()
    );
    within(server.close()).await.unwrap();
}
