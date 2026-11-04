use std::{
    future::Future,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_stream::stream;
use async_trait::async_trait;
use futures_util::{StreamExt, stream as futures_stream};
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, Channel, CredentialResolver, Error, Handler,
    ModelStream, Protocol, Result, ServerOptions, Tool, ToolContext, ToolHandler, WorkflowContext,
    define_generation_channel, define_interactive_channel, define_loop_channel,
    define_workflow_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const PRINCIPAL: &str = r#"{"namespace":"runtime-test","id":"alice","scope":"team"}"#;
const HASH: &str = "a";
const TEST_TIMEOUT: Duration = Duration::from_secs(3);

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(TEST_TIMEOUT, future)
        .await
        .expect("runtime test timed out")
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-runtime-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

fn read_jsonl_changes(path: impl AsRef<std::path::Path>) -> Vec<(String, Value)> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .flat_map(|line| {
            serde_json::from_str::<Value>(line).unwrap()["changes"]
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

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn principal() -> Value {
    serde_json::from_str(PRINCIPAL).unwrap()
}

fn provider(context_tokens: u64) -> Value {
    json!({
        "id": "model",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "test-key"},
        "models": [{"id": "text", "contextTokens": context_tokens, "maxOutputTokens": 1024}]
    })
}

fn role() -> Value {
    json!({
        "model":"model/text",
        "instructions": "Use supplied evidence.",
        "sampling": {"maxOutputTokens": 256}
    })
}

struct MockProtocol {
    respond: Arc<dyn Fn(Value) -> ModelStream + Send + Sync>,
}

impl MockProtocol {
    fn new(respond: impl Fn(Value) -> ModelStream + Send + Sync + 'static) -> Self {
        Self {
            respond: Arc::new(respond),
        }
    }
}

#[async_trait]
impl Protocol for MockProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        Ok((self.respond)(request))
    }
}

fn immediate(text: &'static str) -> Arc<dyn Protocol> {
    Arc::new(MockProtocol::new(move |_request| {
        Box::pin(futures_stream::iter(vec![Ok(json!({
            "type": "result", "text": text, "stop": "stop"
        }))]))
    }))
}

struct Allow;

#[async_trait]
impl Authorizer for Allow {
    async fn authorize(&self, _access: Value) -> Authorization {
        Authorization::Allowed
    }
}

#[async_trait]
impl CredentialResolver for Allow {
    async fn resolve(&self, _principal: Value, _reference: &str) -> Result<String> {
        Ok("test-secret".into())
    }
}

struct MutableReadAuthorizer(AtomicBool);

#[async_trait]
impl Authorizer for MutableReadAuthorizer {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "read" && self.0.load(Ordering::SeqCst) {
            Authorization::Denied
        } else {
            Authorization::Allowed
        }
    }
}

#[async_trait]
impl CredentialResolver for MutableReadAuthorizer {
    async fn resolve(&self, _principal: Value, _reference: &str) -> Result<String> {
        Ok("test-secret".into())
    }
}

struct DynamicAuthorizer {
    state: Arc<AtomicU8>,
    unknown_seen: Arc<Notify>,
}

#[async_trait]
impl Authorizer for DynamicAuthorizer {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] != "execute" {
            return Authorization::Allowed;
        }
        match self.state.load(Ordering::SeqCst) {
            0 => Authorization::Allowed,
            1 => Authorization::Denied,
            _ => {
                self.unknown_seen.notify_one();
                Authorization::Unknown
            }
        }
    }
}

fn options(
    data_dir: PathBuf,
    channels: Vec<Channel>,
    protocol: Arc<dyn Protocol>,
    authorizer: Arc<dyn Authorizer>,
) -> ServerOptions {
    let resolver = Arc::new(Allow);
    let mut options = ServerOptions::new(
        data_dir,
        channels.clone(),
        vec![provider(8192)],
        channels
            .iter()
            .map(|channel| {
                (
                    channel.config["name"].as_str().unwrap().to_owned(),
                    HASH.repeat(64),
                )
            })
            .collect(),
        authorizer,
        resolver,
    );
    options.protocol = protocol;
    options
}

async fn create_server(
    data_dir: &PathBuf,
    channels: Vec<Channel>,
    protocol: Arc<dyn Protocol>,
    authorizer: Arc<dyn Authorizer>,
) -> AgentServer {
    within(AgentServer::create(options(
        data_dir.clone(),
        channels,
        protocol,
        authorizer,
    )))
    .await
    .unwrap()
}

async fn create_session(server: &AgentServer, channel: &str) -> solaris_agent::Session {
    let id = Uuid::new_v4().to_string();
    within(server.create_session(channel, &id, principal(), None))
        .await
        .unwrap()
}

struct GenerationHandler {
    invalid_output: bool,
}

struct DefaultHandler;

#[async_trait]
impl Handler for DefaultHandler {}

#[async_trait]
impl Handler for GenerationHandler {
    fn parse_input(&self, value: Value) -> Result<Value> {
        if value.get("prompt").and_then(Value::as_str).is_some() {
            Ok(value)
        } else {
            Err(Error::new("invalid-input", 400))
        }
    }

    fn render_input(&self, value: Value) -> Result<String> {
        value["prompt"]
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| Error::new("invalid-input", 400))
    }

    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        if self.invalid_output {
            Err(Error::new("invalid-output", 400))
        } else {
            Ok(json!({"text": text}))
        }
    }
}

fn generation_channel(invalid_output: bool) -> Channel {
    define_generation_channel(
        json!({
            "name": "generate", "version": "1",
            "generate": {"model": role()["model"], "instructions": "Generate.", "sampling": {"maxOutputTokens": 128}}
        }),
        Arc::new(GenerationHandler { invalid_output }),
    )
    .unwrap()
}

fn interactive_channel(limits: Value, tools: Vec<&str>) -> Channel {
    define_interactive_channel(
        json!({
            "name": "interactive", "version": "1", "tools": tools, "limits": limits,
            "conversation": role()
        }),
        Arc::new(DefaultHandler),
    )
    .unwrap()
}

#[tokio::test]
async fn generation_idempotency_conflict_and_output_validation() {
    let temp = TempDir::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let protocol = MockProtocol::new({
        let calls = calls.clone();
        move |_request| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(futures_stream::iter(vec![Ok(json!({
                "type": "result", "text": "candidate", "stop": "stop"
            }))]))
        }
    });
    let server = create_server(
        &temp.0,
        vec![generation_channel(true)],
        Arc::new(protocol),
        Arc::new(Allow),
    )
    .await;
    let session = create_session(&server, "generate").await;

    let first = within(
        session.submit(
            "same",
            json!({"prompt": "first"}),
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
    assert!(first.created);
    assert_eq!(
        within(first.wait()).await.unwrap(),
        json!({"status": "failed", "code": "invalid-output"})
    );

    let duplicate = within(
        session.submit(
            "same",
            json!({"prompt": "different"}),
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
    assert!(!duplicate.created);
    assert_eq!(duplicate.input["requestId"], "same");
    assert_eq!(
        within(session.find_input("same")).await.unwrap().unwrap()["error"]["code"],
        "invalid-output"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let error = within(
        session.submit(
            "new",
            json!({"prompt": "second"}),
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
    .err()
    .unwrap();
    assert_eq!(error.code, "input-limit");

    within(server.close()).await.unwrap();
}

#[tokio::test]
async fn context_reads_frozen_budget_while_request_is_running() {
    let temp = TempDir::new();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let protocol = MockProtocol::new({
        let entered = entered.clone();
        let release = release.clone();
        move |_request| {
            entered.notify_one();
            let release = release.clone();
            Box::pin(stream! {
                yield Ok(json!({"type":"usage","usage":{"input":1,"output":1},"finalFields":["input","output"]}));
                release.notified().await;
                yield Ok(json!({"type":"result","text":"candidate","stop":"stop"}));
            })
        }
    });
    let server = create_server(
        &temp.0,
        vec![generation_channel(false)],
        Arc::new(protocol),
        Arc::new(Allow),
    )
    .await;
    let session = create_session(&server, "generate").await;
    let receipt = session
        .submit(
            "context-budget",
            json!({"prompt":"estimate this request"}),
            solaris_agent::InputOptions {
                branch_id: session
                    .view()
                    .await
                    .ok()
                    .and_then(|view| view["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    within(entered.notified()).await;
    let request_ref = within(session.activity(None)).await.unwrap()["requests"]
        .as_array()
        .unwrap()
        .iter()
        .find(|request| request["purpose"] == "answer")
        .unwrap()["requestRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let context = within(session.context(&request_ref)).await.unwrap();
    assert_eq!(context["model"], "model/text");
    assert_eq!(context["contextTokens"], 8192);
    assert_eq!(context["reservedOutputTokens"], 128);
    assert_eq!(context["headroomTokens"], 1024);
    assert!(context["estimatedInputTokens"].as_u64().unwrap() > 1);
    assert_eq!(
        context["remainingInputTokens"],
        json!(
            8192_u64
                .saturating_sub(context["estimatedInputTokens"].as_u64().unwrap())
                .saturating_sub(128)
                .saturating_sub(1024)
        )
    );
    release.notify_one();
    assert_eq!(within(receipt.wait()).await.unwrap()["status"], "completed");
    assert_eq!(
        within(session.context(&request_ref)).await.unwrap()["estimatedInputTokens"],
        context["estimatedInputTokens"]
    );
    assert_eq!(
        within(session.context("")).await.unwrap_err().code,
        "invalid-context-scope"
    );
    server.close().await.unwrap();
}

#[tokio::test]
async fn request_reads_hide_known_and_unknown_refs_when_basic_read_is_denied() {
    let temp = TempDir::new();
    let auth = Arc::new(MutableReadAuthorizer(AtomicBool::new(false)));
    let server = create_server(
        &temp.0,
        vec![generation_channel(false)],
        immediate("answer"),
        auth.clone(),
    )
    .await;
    let session = create_session(&server, "generate").await;
    let receipt = session
        .submit(
            "read-order",
            json!({"prompt":"answer"}),
            solaris_agent::InputOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(within(receipt.wait()).await.unwrap()["status"], "completed");
    let known = within(session.activity(None)).await.unwrap()["requests"][0]["requestRef"]
        .as_str()
        .unwrap()
        .to_owned();
    auth.0.store(true, Ordering::SeqCst);
    for request_ref in [known.as_str(), "missing-request-ref"] {
        let response_error = within(session.response(request_ref)).await.unwrap_err();
        assert_eq!(
            (response_error.code.as_str(), response_error.status),
            ("forbidden", 403)
        );
        let context_error = within(session.context(request_ref)).await.unwrap_err();
        assert_eq!(
            (context_error.code.as_str(), context_error.status),
            ("forbidden", 403)
        );
    }
    server.close().await.unwrap();
}

#[tokio::test]
async fn model_output_byte_limit_counts_text_and_reasoning_together() {
    let temp = TempDir::new();
    let text = "a".repeat(512 * 1024);
    let reasoning = "b".repeat(512 * 1024 + 1);
    let events = vec![
        Ok(json!({"type":"delta","kind":"text","text":text})),
        Ok(json!({"type":"delta","kind":"reasoning","text":reasoning})),
        Ok(json!({"type":"result","text":text,"stop":"stop"})),
    ];
    let protocol =
        MockProtocol::new(move |_request| Box::pin(futures_stream::iter(events.clone())));
    let mut server_options = options(
        temp.0.clone(),
        vec![generation_channel(false)],
        Arc::new(protocol),
        Arc::new(Allow),
    );
    // This option caps tool output sent to the model, not model-generated text.
    server_options.max_model_output_bytes = 1;
    let server = AgentServer::create(server_options).await.unwrap();
    let session = create_session(&server, "generate").await;
    let mut activity_events = within(session.watch_activity(None)).await.unwrap();
    assert_eq!(
        activity_events.next().await.unwrap().unwrap()["type"],
        "snapshot"
    );
    let receipt = session
        .submit(
            "combined-output-budget",
            json!({"prompt":"answer"}),
            solaris_agent::InputOptions {
                branch_id: session
                    .view()
                    .await
                    .ok()
                    .and_then(|view| view["branch"]["branchId"].as_str().map(String::from)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let outcome = within(receipt.wait()).await.unwrap();
    assert_eq!(outcome["status"], "failed");
    assert_eq!(outcome["code"], "model-output-too-large");
    let activity = within(session.activity(None)).await.unwrap();
    assert!(
        !activity["partials"]
            .as_array()
            .is_some_and(|items| !items.is_empty())
    );
    let request_ref = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let event = activity_events.next().await.unwrap().unwrap();
            if event["type"] == "delta" {
                break event["delta"]["requestRef"].as_str().unwrap().to_owned();
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(
        within(session.response(&request_ref))
            .await
            .unwrap_err()
            .code,
        "response-not-found"
    );
    server.close().await.unwrap();
}

#[tokio::test]
async fn cumulative_usage_updates_one_attempt_without_filling_unknown_fields() {
    let temp = TempDir::new();
    let protocol = Arc::new(MockProtocol::new(|_| {
        Box::pin(futures_stream::iter(vec![
            Ok(json!({"type":"usage","usage":{"input":2},"finalFields":[]})),
            Ok(json!({"type":"usage","usage":{"input":5},"finalFields":["input"]})),
            Ok(json!({"type":"usage","usage":{"output":3},"finalFields":["output"]})),
            Ok(json!({"type":"result","text":"done","stop":"stop"})),
        ]))
    }));
    let server = create_server(
        &temp.0,
        vec![generation_channel(false)],
        protocol,
        Arc::new(Allow),
    )
    .await;
    let session = create_session(&server, "generate").await;
    let receipt = within(
        session.submit(
            "usage",
            json!({"prompt":"measure"}),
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
    assert_eq!(within(receipt.wait()).await.unwrap()["status"], "completed");
    within(server.close()).await.unwrap();
    let changes = read_jsonl_changes(
        temp.0
            .join("generate/sessions")
            .join(session.session_id())
            .join("main.jsonl"),
    );
    let attempts = changes
        .iter()
        .filter(|(key, _)| key.starts_with("attempt:"))
        .map(|(key, value)| (key, value))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(attempts.len(), 1);
    let (key, attempt) = attempts.into_iter().next().unwrap();
    assert_eq!(attempt["usage"], json!({"input":5,"output":3}));
    assert_eq!(attempt["finalFields"], json!(["input", "output"]));
    assert_eq!(attempt["outcome"], "result");
    let versions = changes
        .iter()
        .filter(|(change_key, _)| change_key == key)
        .map(|(_, value)| value.clone())
        .collect::<Vec<_>>();
    assert_eq!(versions.len(), 5);
    assert_eq!(versions[0]["usage"], json!({}));
    assert_eq!(versions[1]["usage"], json!({"input":2}));
    assert_eq!(versions[2]["finalFields"], json!(["input"]));
    assert!(versions[2]["usage"].get("output").is_none());
    assert!(
        versions
            .iter()
            .all(|value| value["recordedAt"] == attempt["recordedAt"])
    );
}

#[tokio::test]
async fn close_requires_explicit_resume_and_reuses_the_frozen_request() {
    let temp = TempDir::new();
    let started = Arc::new(Notify::new());
    let captured = Arc::new(Mutex::new(Vec::new()));
    let protocol = MockProtocol::new({
        let started = started.clone();
        let captured = captured.clone();
        move |request| {
            captured.lock().unwrap().push(request);
            let started = started.clone();
            Box::pin(stream! {
                started.notify_one();
                futures_util::future::pending::<()>().await;
                yield Ok(json!({"type":"result","text":"unreachable","stop":"stop"}));
            })
        }
    });
    let server = create_server(
        &temp.0,
        vec![generation_channel(false)],
        Arc::new(protocol),
        Arc::new(Allow),
    )
    .await;
    let session = create_session(&server, "generate").await;
    within(
        session.submit(
            "recover",
            json!({"prompt": "frozen prompt"}),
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
    within(started.notified()).await;
    let original_request = captured.lock().unwrap()[0].clone();
    let original_messages = original_request["payload"]["messages"].clone();

    within(server.close()).await.unwrap();
    let resumed_protocol = MockProtocol::new({
        let captured = captured.clone();
        move |request| {
            captured.lock().unwrap().push(request);
            Box::pin(futures_stream::iter(vec![Ok(json!({
                "type": "result", "text": "recovered", "stop": "stop"
            }))]))
        }
    });
    let reopened = create_server(
        &temp.0,
        vec![generation_channel(false)],
        Arc::new(resumed_protocol),
        Arc::new(Allow),
    )
    .await;
    let handle = within(reopened.open_session("generate", &session.session_id(), principal()))
        .await
        .unwrap();
    let blocked = within(handle.find_input("recover")).await.unwrap().unwrap();
    assert_eq!(blocked["status"], "blocked");

    within(handle.resume()).await.unwrap();
    assert_eq!(
        within(handle.submission("recover").wait()).await.unwrap(),
        json!({"status": "completed", "output": {"text": "recovered"}})
    );
    let requests = captured.lock().unwrap();
    let resumed_request = requests.last().unwrap();
    assert_eq!(resumed_request["payload"]["messages"], original_messages);
    assert_eq!(
        resumed_request["payload"]["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["content"],
        "frozen prompt"
    );
    within(reopened.close()).await.unwrap();
}

#[tokio::test]
async fn cancellation_discards_a_late_generation_result() {
    let temp = TempDir::new();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let protocol = MockProtocol::new({
        let started = started.clone();
        let release = release.clone();
        move |_request| {
            let started = started.clone();
            let release = release.clone();
            Box::pin(stream! {
                started.notify_one();
                release.notified().await;
                yield Ok(json!({"type":"result","text":"late result","stop":"stop"}));
            })
        }
    });
    let server = create_server(
        &temp.0,
        vec![generation_channel(false)],
        Arc::new(protocol),
        Arc::new(Allow),
    )
    .await;
    let session = create_session(&server, "generate").await;
    let receipt = within(
        session.submit(
            "cancel",
            json!({"prompt": "work"}),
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
    within(started.notified()).await;

    let canceled = within(
        session.cancel(solaris_agent::CancelOptions {
            branch_id: session
                .view()
                .await
                .ok()
                .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
            turn_id: None,
        }),
    )
    .await
    .unwrap();
    assert_eq!(canceled["status"], "cancelled");
    release.notify_one();
    assert_eq!(
        within(receipt.wait()).await.unwrap(),
        json!({"status": "cancelled", "code": "cancelled"})
    );
    let input = within(session.find_input("cancel")).await.unwrap().unwrap();
    assert_eq!(input["error"]["code"], "cancelled");
    assert_ne!(input.get("output"), Some(&json!("late result")));
    within(server.close()).await.unwrap();
}

#[tokio::test]
async fn unknown_authorization_blocks_until_explicit_resume() {
    let temp = TempDir::new();
    let state = Arc::new(AtomicU8::new(0));
    let unknown_seen = Arc::new(Notify::new());
    let authorizer = Arc::new(DynamicAuthorizer {
        state: state.clone(),
        unknown_seen: unknown_seen.clone(),
    });
    let calls = Arc::new(AtomicUsize::new(0));
    let protocol = MockProtocol::new({
        let state = state.clone();
        let calls = calls.clone();
        move |_request| {
            calls.fetch_add(1, Ordering::SeqCst);
            let state = state.clone();
            Box::pin(stream! {
                yield Ok(json!({"type":"result","text":"saved","stop":"stop"}));
                state.store(2, Ordering::SeqCst);
            })
        }
    });
    let server = create_server(
        &temp.0,
        vec![generation_channel(false)],
        Arc::new(protocol),
        authorizer,
    )
    .await;
    let session = create_session(&server, "generate").await;
    within(
        session.submit(
            "blocked",
            json!({"prompt": "task"}),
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
    within(unknown_seen.notified()).await;
    let blocked = within(async {
        loop {
            let view = session.find_input("blocked").await.unwrap().unwrap();
            if view["status"] == "blocked" {
                break view;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert_eq!(blocked["status"], "blocked");

    state.store(0, Ordering::SeqCst);
    let duplicate = within(
        session.submit(
            "blocked",
            json!({"prompt": "changed"}),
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
    assert!(!duplicate.created);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    within(session.resume()).await.unwrap();
    assert_eq!(
        within(session.submission("blocked").wait()).await.unwrap(),
        json!({"status": "completed", "output": {"text": "saved"}})
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    within(server.close()).await.unwrap();
}

struct PausedLookupTool {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl ToolHandler for PausedLookupTool {
    async fn execute(&self, args: Value, _context: ToolContext) -> Result<Value> {
        self.started.notify_one();
        self.release.notified().await;
        Ok(json!({"data":{"finding": args["key"].as_str().unwrap_or("none").repeat(16_384)}}))
    }
}

struct WorkflowHandler;

#[async_trait]
impl Handler for WorkflowHandler {
    fn parse_input(&self, value: Value) -> Result<Value> {
        if value.get("prompt").and_then(Value::as_str).is_some() {
            Ok(value)
        } else {
            Err(Error::new("invalid-input", 400))
        }
    }

    fn initial(&self, _input: Value) -> Result<Value> {
        Ok(json!({"phase": 0}))
    }

    async fn advance(&self, checkpoint: Value, context: WorkflowContext) -> Result<()> {
        if checkpoint["phase"] == 0 {
            let result = context
                .investigate("evidence", "analyst", "Investigate the record", None)
                .await?;
            if result["status"] == "completed" {
                context
                    .save(json!({"phase": 1, "evidence": result["candidate"]["value"]["text"]}))
                    .await?;
            }
        } else {
            let result = context
                .request(
                    "report",
                    "reporter",
                    &checkpoint["evidence"].as_str().unwrap_or_default(),
                )
                .await?;
            if result["status"] == "completed" {
                context
                    .finish(result["text"].as_str().unwrap_or_default())
                    .await?;
            }
        }
        Ok(())
    }

    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        Ok(json!({"report": text}))
    }
}

#[tokio::test]
async fn workflow_runs_investigation_tools_then_a_separate_report_request() {
    let temp = TempDir::new();
    let root_request_started = Arc::new(Notify::new());
    let release_root_request = Arc::new(Notify::new());
    let tool_started = Arc::new(Notify::new());
    let release_tool = Arc::new(Notify::new());
    let tool = Tool::new(
        json!({
            "name": "lookup", "description": "Look up evidence.",
            "parameters": {"type": "object", "properties": {"key": {"type": "string"}}, "required": ["key"]},
            "replay": "safe", "sources": ["records"], "maxModelOutputBytes": 512
        }),
        Arc::new(PausedLookupTool {
            started: tool_started.clone(),
            release: release_tool.clone(),
        }),
    )
    .unwrap();
    let mut analyst = role();
    analyst["tools"] = json!(["lookup"]);
    analyst["end"] =
        json!({"type":"object","properties":{"text":{"type":"string"}},"required":["text"]});
    let mut reporter = role();
    reporter["tools"] = json!([]);
    let workflow = define_workflow_channel(
        json!({
            "name": "workflow", "version": "1", "tools": ["lookup"],
            "configurations": {"analyst": analyst, "reporter": reporter}
        }),
        Arc::new(WorkflowHandler),
    )
    .unwrap();
    let requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let protocol = MockProtocol::new({
        let requests = requests.clone();
        let root_request_started = root_request_started.clone();
        let release_root_request = release_root_request.clone();
        move |request| {
            let payload = request["payload"].clone();
            requests.lock().unwrap().push(payload.clone());
            let has_tools = payload["tools"]
                .as_array()
                .is_some_and(|tools| !tools.is_empty());
            let has_tool_receipt = payload["messages"]
                .as_array()
                .is_some_and(|messages| messages.iter().any(|message| message["role"] == "tool"));
            let result = if has_tools && !has_tool_receipt {
                json!({
                    "type": "result", "text": "", "stop": "tools",
                    "toolCalls": [{"id": "provider-call", "name": "lookup", "arguments": "{\"key\":\"x\"}"}]
                })
            } else if has_tools {
                json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"end","name":"end","arguments":"{\"text\":\"finding confirmed\"}"}]})
            } else {
                json!({"type": "result", "text": "final report", "stop": "stop"})
            };
            if has_tools && !has_tool_receipt {
                let started = root_request_started.clone();
                let release = release_root_request.clone();
                Box::pin(stream! {
                    started.notify_one();
                    release.notified().await;
                    yield Ok(result);
                }) as ModelStream
            } else {
                Box::pin(futures_stream::iter(vec![Ok(result)]))
            }
        }
    });
    let mut options = options(
        temp.0.clone(),
        vec![workflow],
        Arc::new(protocol),
        Arc::new(Allow),
    );
    options.registered_tools = vec![tool];
    let server = within(AgentServer::create(options)).await.unwrap();
    let session = create_session(&server, "workflow").await;
    let mut activity_stream = within(session.watch_activity(None)).await.unwrap();
    let _initial = activity_stream.next().await.unwrap().unwrap();
    let receipt = within(
        session.submit(
            "run",
            json!({"prompt": "Investigate and report"}),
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
    within(root_request_started.notified()).await;
    let active = within(session.activity(None)).await.unwrap();
    let root = active["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|conversation| conversation["parentConversationId"].is_null())
        .unwrap();
    assert_eq!(root["status"], "working");
    assert_eq!(root["activity"], "model");
    assert!(
        active["requests"]
            .as_array()
            .unwrap()
            .iter()
            .any(|request| {
                request["conversationId"] == root["conversationId"]
                    && request["status"] == "running"
            })
    );
    release_root_request.notify_one();
    within(tool_started.notified()).await;
    let tool_activity = within(session.activity(None)).await.unwrap();
    let root = tool_activity["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|conversation| conversation["parentConversationId"].is_null())
        .unwrap();
    assert_eq!(root["status"], "working");
    assert_eq!(root["activity"], "tool");
    let tool_event = within(async {
        loop {
            let event = activity_stream.next().await.unwrap().unwrap();
            if event["type"] == "tool" && event["name"] == "lookup" {
                break event;
            }
        }
    })
    .await;
    assert_eq!(tool_event["status"], "running");
    release_tool.notify_one();
    assert_eq!(
        within(receipt.wait()).await.unwrap(),
        json!({"status": "completed", "output": {"report": "final report"}})
    );
    let requests = requests.lock().unwrap();
    assert!(requests.iter().any(|payload| {
        payload["tools"]
            .as_array()
            .is_some_and(|tools| !tools.is_empty())
    }));
    assert!(
        requests
            .iter()
            .any(|payload| payload["tools"].as_array().is_none_or(Vec::is_empty))
    );
    assert!(requests.iter().any(|payload| {
        payload["messages"]
            .as_array()
            .is_some_and(|messages| messages.iter().any(|m| m["role"] == "tool"))
    }));
    drop(requests);
    let folder = temp.0.join("workflow/sessions").join(session.session_id());
    let changes = read_jsonl_changes(folder.join("main.jsonl"));
    let call = changes
        .iter()
        .filter(|(key, value)| key.starts_with("call:") && value["name"] == "lookup")
        .map(|(_, value)| value)
        .last()
        .unwrap();
    assert_eq!(call["outcome"], "completed");
    let artifact = &call["evidence"]["artifact"];
    let bytes = std::fs::read(
        folder
            .join("artifacts")
            .join(format!("{}.json", artifact["ref"].as_str().unwrap())),
    )
    .unwrap();
    assert_eq!(bytes.len() as u64, artifact["bytes"].as_u64().unwrap());
    use sha2::{Digest, Sha256};
    assert_eq!(format!("{:x}", Sha256::digest(&bytes)), artifact["sha256"]);
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap()["finding"],
        "x".repeat(16_384)
    );
    assert!(
        call["message"]
            .as_str()
            .unwrap()
            .contains(artifact["ref"].as_str().unwrap())
    );
    within(server.close()).await.unwrap();
}

#[tokio::test]
async fn interactive_queue_has_fixed_page_boundary_and_old_turn_cancel_is_scoped() {
    let temp = TempDir::new();
    let first_started = Arc::new(Notify::new());
    let release_first = Arc::new(Notify::new());
    let second_started = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let protocol = MockProtocol::new({
        let first_started = first_started.clone();
        let release_first = release_first.clone();
        let second_started = second_started.clone();
        let calls = calls.clone();
        move |_request| {
            let number = calls.fetch_add(1, Ordering::SeqCst);
            if number == 0 {
                let first_started = first_started.clone();
                let release_first = release_first.clone();
                Box::pin(stream! {
                    first_started.notify_one();
                    release_first.notified().await;
                    yield Ok(json!({"type":"result","text":"first answer","stop":"stop"}));
                }) as ModelStream
            } else {
                let second_started = second_started.clone();
                Box::pin(stream! {
                    second_started.notify_one();
                    futures_util::future::pending::<()>().await;
                    yield Ok(json!({"type":"result","text":"unreachable","stop":"stop"}));
                }) as ModelStream
            }
        }
    });
    let server = create_server(
        &temp.0,
        vec![interactive_channel(json!({"maxQueuedInputs": 2}), vec![])],
        Arc::new(protocol),
        Arc::new(Allow),
    )
    .await;
    let session = create_session(&server, "interactive").await;
    let first = within(
        session.submit(
            "one",
            json!("first question"),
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
    within(first_started.notified()).await;
    let before = within(session.messages(solaris_agent::HistoryOptions {
        until_commit: None,
        limit: 100,
        cursor: None,
        ..Default::default()
    }))
    .await
    .unwrap();
    let second = within(
        session.submit(
            "two",
            json!("second question"),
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
    assert_eq!(second.input["delivery"], "queued");
    assert_eq!(
        within(session.view()).await.unwrap()["latestInput"]["requestId"],
        "one"
    );
    release_first.notify_one();
    within(second_started.notified()).await;

    let old_page = within(session.messages(solaris_agent::HistoryOptions {
        until_commit: Some(before["untilCommit"].as_u64().unwrap()),
        limit: 100,
        cursor: None,
        ..Default::default()
    }))
    .await
    .unwrap();
    assert_eq!(old_page["untilCommit"], before["untilCommit"]);
    assert!(
        !old_page["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["content"] == "second question")
    );
    let turn_id = first.input["turnId"].as_str().unwrap();
    let old_cancel = within(
        session.cancel(solaris_agent::CancelOptions {
            branch_id: session
                .view()
                .await
                .ok()
                .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
            turn_id: Some(turn_id.to_owned()),
        }),
    )
    .await
    .unwrap();
    assert_eq!(old_cancel["status"], "completed");
    assert_eq!(
        within(session.find_input("two")).await.unwrap().unwrap()["status"],
        "working"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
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
    within(server.close()).await.unwrap();
}

struct LoopHandler {
    rounds: Arc<AtomicUsize>,
    second_round: Arc<Notify>,
    release_second: Arc<Notify>,
}

#[async_trait]
impl Handler for LoopHandler {
    fn initial(&self, input: Value) -> Result<Value> {
        Ok(json!({"input": input}))
    }

    async fn advance(&self, _checkpoint: Value, context: WorkflowContext) -> Result<()> {
        if self.rounds.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
            self.second_round.notify_one();
            self.release_second.notified().await;
        }
        context.finish("round complete").await
    }

    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        Ok(json!({"text": text}))
    }
}

#[tokio::test]
async fn loop_rounds_are_independent_and_stop_prevents_another_round() {
    let temp = TempDir::new();
    let rounds = Arc::new(AtomicUsize::new(0));
    let second_round = Arc::new(Notify::new());
    let release_second = Arc::new(Notify::new());
    let channel = define_loop_channel(
        json!({"name":"ticker","version":"1","intervalMs":100,"configurations":{}}),
        Arc::new(LoopHandler {
            rounds: rounds.clone(),
            second_round: second_round.clone(),
            release_second: release_second.clone(),
        }),
    )
    .unwrap();
    let server = create_server(&temp.0, vec![channel], immediate("unused"), Arc::new(Allow)).await;
    let session = create_session(&server, "ticker").await;
    let first = within(
        session.submit(
            "start",
            json!("fixed input"),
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
    assert_eq!(within(first.wait()).await.unwrap()["status"], "completed");
    within(second_round.notified()).await;

    let view = within(session.view()).await.unwrap();
    assert_eq!(view["loop"]["status"], "working");
    let activity = within(session.activity(None)).await.unwrap();
    assert!(activity["requests"].as_array().unwrap().is_empty());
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
        "stopped"
    );
    release_second.notify_one();
    let page = within(session.list_inputs(10, None)).await.unwrap();
    let items = page["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert_eq!(items[0]["requestId"], "start");
    assert_eq!(items[0]["source"], "external");
    assert_eq!(items[1]["source"], "schedule");
    assert_ne!(items[0]["requestId"], items[1]["requestId"]);
    assert_eq!(
        within(session.view()).await.unwrap()["loop"]["status"],
        "stopped"
    );
    assert_eq!(rounds.load(Ordering::SeqCst), 2);
    within(server.close()).await.unwrap();
}

#[tokio::test]
async fn compaction_keeps_original_inputs_and_rejects_an_invalid_summary() {
    let temp = TempDir::new();
    let mut compact_provider = provider(2000);
    compact_provider["models"][0]["maxOutputTokens"] = json!(512);
    let mut conversation = role();
    conversation["context"] = json!({"headroomTokens": 0, "keepRecentTokens": 300});
    let channel = define_interactive_channel(
        json!({"name":"compact","version":"1","conversation":conversation,"limits":{"timeoutMs":10000}}),
        Arc::new(DefaultHandler),
    )
    .unwrap();
    let summary_requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let regular_requests = Arc::new(Mutex::new(Vec::<Value>::new()));
    let protocol = MockProtocol::new({
        let summary_requests = summary_requests.clone();
        let regular_requests = regular_requests.clone();
        move |request| {
            let payload = request["payload"].clone();
            let messages = payload["messages"].as_array().unwrap();
            if messages
                .first()
                .and_then(|m| m["content"].as_str())
                .is_some_and(|text| text.starts_with("Summarize only"))
            {
                summary_requests.lock().unwrap().push(payload);
                Box::pin(futures_stream::iter(vec![Ok(json!({
                    "type":"result", "text":"not a valid summary", "stop":"stop"
                }))])) as ModelStream
            } else {
                regular_requests.lock().unwrap().push(payload);
                Box::pin(futures_stream::iter(vec![Ok(json!({
                    "type":"result", "text":format!("answer {}", "x".repeat(100)), "stop":"stop"
                }))])) as ModelStream
            }
        }
    });
    let mut options = options(
        temp.0.clone(),
        vec![channel],
        Arc::new(protocol),
        Arc::new(Allow),
    );
    options.providers = vec![compact_provider];
    let server = within(AgentServer::create(options)).await.unwrap();
    let session = create_session(&server, "compact").await;
    for index in 0..4 {
        let receipt = within(
            session.submit(
                &format!("q{index}"),
                json!(format!("question {index}; preserve this exact text")),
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
        assert_eq!(within(receipt.wait()).await.unwrap()["status"], "completed");
    }
    let trigger = format!(
        "question with an exact retained constraint {}",
        "z".repeat(5000)
    );
    within(
        session.submit(
            "trigger",
            json!(trigger.clone()),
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
    let failure = within(session.submission("trigger").wait()).await.unwrap();
    assert_eq!(failure, json!({"status":"failed","code":"context-budget"}));
    assert_eq!(summary_requests.lock().unwrap().len(), 1);
    assert!(
        within(session.find_input("trigger"))
            .await
            .unwrap()
            .is_some()
    );
    let summary_requests = summary_requests.lock().unwrap();
    let summary_messages = &summary_requests[0]["messages"];
    assert!(summary_messages.as_array().unwrap().iter().any(|message| {
        message["content"]
            .as_str()
            .is_some_and(|text| text.contains("question 0; preserve this exact text"))
    }));
    assert!(!regular_requests.lock().unwrap().is_empty());
    within(server.close()).await.unwrap();
}

#[tokio::test]
async fn large_response_is_stored_once_and_hydrated_for_history_and_restart() {
    let temp = TempDir::new();
    let response = format!("{}{}", "\u{0001}".repeat(100_000), "x".repeat(400_000));
    let calls = Arc::new(AtomicUsize::new(0));
    let payloads = Arc::new(Mutex::new(Vec::<Value>::new()));
    let protocol = Arc::new(MockProtocol::new({
        let calls = calls.clone();
        let payloads = payloads.clone();
        let response = response.clone();
        move |request| {
            payloads.lock().unwrap().push(request["payload"].clone());
            let text = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                response.clone()
            } else {
                "next turn".to_owned()
            };
            Box::pin(futures_stream::iter(vec![Ok(
                json!({"type":"result","text":text,"stop":"stop"}),
            )]))
        }
    }));
    let mut server_options = options(
        temp.0.clone(),
        vec![interactive_channel(json!({}), vec![])],
        protocol.clone(),
        Arc::new(Allow),
    );
    server_options.providers = vec![provider(2_000_000)];
    server_options.max_model_output_bytes = 1_000_000;
    let server = within(AgentServer::create(server_options)).await.unwrap();
    let session = create_session(&server, "interactive").await;
    let sid = session.session_id();
    let branch_id = session.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    let first = within(session.submit(
        "large",
        json!("large response"),
        solaris_agent::InputOptions {
            branch_id,
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    assert_eq!(within(first.wait()).await.unwrap()["status"], "completed");
    let path = temp
        .0
        .join("interactive")
        .join("sessions")
        .join(&sid)
        .join("main.jsonl");
    let rows = read_jsonl_changes(&path);
    let response_request = rows
        .iter()
        .filter(|(id, value)| id.starts_with("request:") && value["resultBody"]["ref"].is_string())
        .last()
        .unwrap();
    let request_ref = response_request.1["requestRef"].as_str().unwrap();
    assert!(response_request.1["result"]["text"].is_null());
    assert!(response_request.1["result"]["blocks"].is_null());
    let message = rows
        .iter()
        .find(|(id, value)| id.starts_with("message:") && value["responseRef"] == request_ref)
        .unwrap();
    assert!(message.1.get("content").is_none());
    assert!(message.1.get("blocks").is_none());
    assert!(rows.iter().any(|(id, value)| {
        id.starts_with("timeline-node:")
            && value["conversation"]["turn"]["terminal"]["responseRef"] == request_ref
            && value["conversation"]["turn"]["terminal"]
                .get("text")
                .is_none()
    }));
    assert!(rows.iter().any(|(id, value)| {
        id.starts_with("safe-point:")
            && value["conversation"]["turn"]["terminal"]["responseRef"] == request_ref
            && value["conversation"]["turn"]["terminal"]
                .get("text")
                .is_none()
            && value["input"]["terminal"]["responseRef"] == request_ref
            && value["input"]["terminal"].get("output").is_none()
    }));
    assert_eq!(
        within(session.response(request_ref)).await.unwrap()["text"],
        response
    );
    let messages = within(session.messages(solaris_agent::HistoryOptions {
        limit: 10,
        ..Default::default()
    }))
    .await
    .unwrap();
    assert!(
        messages["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| { message["role"] == "assistant" && message["content"] == response })
    );
    within(server.close()).await.unwrap();

    let mut cold_options = options(
        temp.0.clone(),
        vec![interactive_channel(json!({}), vec![])],
        protocol,
        Arc::new(Allow),
    );
    cold_options.providers = vec![provider(2_000_000)];
    cold_options.max_model_output_bytes = 1_000_000;
    let cold = within(AgentServer::create(cold_options)).await.unwrap();
    let restored = within(cold.open_session("interactive", &sid, principal()))
        .await
        .unwrap();
    assert_eq!(
        within(restored.response(request_ref)).await.unwrap()["text"],
        response
    );
    let messages = within(restored.messages(solaris_agent::HistoryOptions {
        limit: 10,
        ..Default::default()
    }))
    .await
    .unwrap();
    assert!(
        messages["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| { message["role"] == "assistant" && message["content"] == response })
    );
    within(restored.resume()).await.unwrap();
    let branch_id = restored.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    let second = within(restored.submit(
        "next",
        json!("continue"),
        solaris_agent::InputOptions {
            branch_id,
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    assert_eq!(within(second.wait()).await.unwrap()["status"], "completed");
    assert!(payloads.lock().unwrap().iter().any(|payload| {
        payload["messages"].as_array().is_some_and(|messages| {
            messages
                .iter()
                .any(|message| message["content"] == response)
        })
    }));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    within(cold.close()).await.unwrap();
}

#[tokio::test]
async fn response_artifact_write_failure_is_terminal_and_does_not_resample() {
    let temp = TempDir::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let protocol = Arc::new(MockProtocol::new({
        let calls = calls.clone();
        move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(futures_stream::iter(vec![Ok(
                json!({"type":"result","text":"saved once","stop":"stop"}),
            )]))
        }
    }));
    let mut server_options = options(
        temp.0.clone(),
        vec![generation_channel(false)],
        protocol.clone(),
        Arc::new(Allow),
    );
    let server = within(AgentServer::create(server_options)).await.unwrap();
    let session = create_session(&server, "generate").await;
    let sid = session.session_id();
    let artifact_path = temp
        .0
        .join("generate")
        .join("sessions")
        .join(&sid)
        .join("artifacts");
    std::fs::write(&artifact_path, b"blocked").unwrap();
    let receipt = within(
        session.submit(
            "storage-failure",
            json!({"prompt":"answer"}),
            solaris_agent::InputOptions {
                branch_id: session.view().await.unwrap()["branch"]["branchId"]
                    .as_str()
                    .map(str::to_owned),
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap();
    assert_eq!(
        within(receipt.wait()).await.unwrap(),
        json!({"status":"failed","code":"storage-failed"})
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let rows = read_jsonl_changes(
        &temp
            .0
            .join("generate")
            .join("sessions")
            .join(&sid)
            .join("main.jsonl"),
    );
    let request = rows
        .iter()
        .find(|(key, value)| key.starts_with("request:") && value["result"].is_null())
        .unwrap();
    assert!(request.1["resultBody"].is_null());
    assert!(rows.iter().any(|(key, value)| {
        key.starts_with("attempt:")
            && value["outcome"] == "error"
            && value["code"] == "storage-failed"
            && value["retryable"] == false
    }));
    within(server.close()).await.unwrap();

    server_options = options(
        temp.0.clone(),
        vec![generation_channel(false)],
        protocol,
        Arc::new(Allow),
    );
    let cold = within(AgentServer::create(server_options)).await.unwrap();
    let restored = within(cold.open_session("generate", &sid, principal()))
        .await
        .unwrap();
    assert_eq!(
        restored
            .find_input("storage-failure")
            .await
            .unwrap()
            .unwrap()["error"]["code"],
        "storage-failed"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    within(cold.close()).await.unwrap();
}

#[tokio::test]
async fn completed_success_wins_over_a_later_generic_cancel() {
    let temp = TempDir::new();
    let server = create_server(
        &temp.0,
        vec![generation_channel(false)],
        immediate("success"),
        Arc::new(Allow),
    )
    .await;
    let session = create_session(&server, "generate").await;
    let receipt = within(
        session.submit(
            "done",
            json!({"prompt":"finished"}),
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
    let result = within(receipt.wait()).await.unwrap();
    assert_eq!(result["status"], "completed");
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
        "completed"
    );
    assert_eq!(
        within(session.find_input("done")).await.unwrap().unwrap()["output"],
        result["output"]
    );
    within(server.close()).await.unwrap();
}
