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
use futures_util::join;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, Channel, CredentialResolver, Error, Handler, Protocol,
    Result, ServerOptions, WorkflowContext, define_generation_channel, define_loop_channel,
    define_workflow_channel,
};
use tokio::sync::{Notify, Semaphore};
use uuid::Uuid;

const TEST_TIMEOUT: Duration = Duration::from_secs(3);

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(TEST_TIMEOUT, future)
        .await
        .expect("runtime audit timed out")
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-runtime-audit-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn principal() -> Value {
    json!({"namespace":"runtime-audit","id":"alice","scope":"team"})
}

fn role() -> Value {
    json!({"model":"model/text","instructions":"Use supplied evidence.","sampling":{"maxOutputTokens":256}})
}

fn provider() -> Value {
    json!({
        "id":"model", "type":"chat-completions", "baseUrl":"https://example.invalid/v1",
        "auth":{"scheme":"bearer","credentialRef":"test-key"},
        "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":1024}]
    })
}

struct MockProtocol {
    result: &'static str,
}

#[async_trait]
impl Protocol for MockProtocol {
    async fn stream(&self, _request: Value) -> Result<solaris_agent::ModelStream> {
        let result = self.result;
        Ok(Box::pin(futures_util::stream::iter(vec![Ok(json!({
            "type":"result","text":result,"stop":"stop"
        }))])))
    }
}

struct ScriptProtocol {
    respond: Arc<dyn Fn(Value) -> solaris_agent::ModelStream + Send + Sync>,
}

#[async_trait]
impl Protocol for ScriptProtocol {
    async fn stream(&self, request: Value) -> Result<solaris_agent::ModelStream> {
        Ok((self.respond)(request))
    }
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

fn options(
    data_dir: &PathBuf,
    channels: Vec<Channel>,
    authorizer: Arc<dyn Authorizer>,
) -> ServerOptions {
    let mut options = ServerOptions::new(
        data_dir.clone(),
        channels.clone(),
        vec![provider()],
        channels
            .iter()
            .map(|channel| {
                (
                    channel.config["name"].as_str().unwrap().to_owned(),
                    "a".repeat(64),
                )
            })
            .collect(),
        authorizer,
        Arc::new(Allow),
    );
    options.protocol = Arc::new(MockProtocol { result: "answer" });
    options
}

async fn create_server(
    data_dir: &PathBuf,
    channels: Vec<Channel>,
    authorizer: Arc<dyn Authorizer>,
) -> AgentServer {
    create_server_with_protocol(
        data_dir,
        channels,
        authorizer,
        Arc::new(MockProtocol { result: "answer" }),
    )
    .await
}

async fn create_server_with_protocol(
    data_dir: &PathBuf,
    channels: Vec<Channel>,
    authorizer: Arc<dyn Authorizer>,
    protocol: Arc<dyn Protocol>,
) -> AgentServer {
    let mut options = options(data_dir, channels, authorizer);
    options.protocol = protocol;
    within(AgentServer::create(options)).await.unwrap()
}

async fn create_session(server: &AgentServer, channel: &str) -> solaris_agent::Session {
    let id = Uuid::new_v4().to_string();
    within(server.create_session(channel, &id, principal(), None))
        .await
        .unwrap()
}

struct LoopFinish {}

#[async_trait]
impl Handler for LoopFinish {
    fn initial(&self, value: Value) -> Result<Value> {
        Ok(value)
    }

    async fn advance(&self, _checkpoint: Value, context: WorkflowContext) -> Result<()> {
        context.finish("done").await?;
        Ok(())
    }

    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        Ok(json!({"text":text}))
    }
}

struct ResumeGate {
    arm: Arc<AtomicBool>,
    calls: AtomicUsize,
    timer_started: Notify,
    release_timer: Semaphore,
}

#[async_trait]
impl Authorizer for ResumeGate {
    async fn authorize(&self, access: Value) -> Authorization {
        if self.arm.load(Ordering::SeqCst) && access["action"] == "execute" {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.timer_started.notify_one();
                let _permit = self.release_timer.acquire().await.unwrap();
            }
        }
        Authorization::Allowed
    }
}

#[tokio::test]
async fn ready_waiting_loop_resume_keeps_its_scheduled_next_at() {
    let temp = TempDir::new();
    let arm = Arc::new(AtomicBool::new(false));
    let authorizer = Arc::new(ResumeGate {
        arm: arm.clone(),
        calls: AtomicUsize::new(0),
        timer_started: Notify::new(),
        release_timer: Semaphore::new(0),
    });
    let channel = define_loop_channel(
        json!({"name":"ticker","version":"1","intervalMs":500,"configurations":{}}),
        Arc::new(LoopFinish {}),
    )
    .unwrap();
    let server = create_server(&temp.0, vec![channel], authorizer.clone()).await;
    let session = create_session(&server, "ticker").await;
    let receipt = within(
        session.submit(
            "start",
            json!("fixed"),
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
    arm.store(true, Ordering::SeqCst);
    within(authorizer.timer_started.notified()).await;

    let before = within(session.view()).await.unwrap()["loop"]["nextAt"].clone();
    assert_eq!(
        within(session.view()).await.unwrap()["loop"]["status"],
        "waiting"
    );
    within(session.resume()).await.unwrap();
    let after = within(session.view()).await.unwrap()["loop"]["nextAt"].clone();
    authorizer.release_timer.add_permits(1);
    assert_eq!(after, before);
    within(server.close()).await.unwrap();
}

struct UnknownAfterStart {
    mode: Arc<AtomicU8>,
    started: Notify,
    finish: Notify,
    advances: AtomicUsize,
}

#[async_trait]
impl Handler for UnknownAfterStart {
    fn initial(&self, value: Value) -> Result<Value> {
        Ok(value)
    }

    async fn advance(&self, _checkpoint: Value, context: WorkflowContext) -> Result<()> {
        self.advances.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        self.finish.notified().await;
        self.mode.store(2, Ordering::SeqCst);
        context.finish("must not finish").await
    }

    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        Ok(json!({"text":text}))
    }
}

struct ModeAuthorizer(Arc<AtomicU8>);

#[async_trait]
impl Authorizer for ModeAuthorizer {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] != "execute" {
            return Authorization::Allowed;
        }
        match self.0.load(Ordering::SeqCst) {
            0 => Authorization::Allowed,
            1 => Authorization::Denied,
            _ => Authorization::Unknown,
        }
    }
}

#[tokio::test]
async fn unknown_execution_auth_preserves_loop_block_after_original_deadline_cleanup() {
    let temp = TempDir::new();
    let mode = Arc::new(AtomicU8::new(0));
    let handler = Arc::new(UnknownAfterStart {
        mode: mode.clone(),
        started: Notify::new(),
        finish: Notify::new(),
        advances: AtomicUsize::new(0),
    });
    let channel = define_loop_channel(
        json!({"name":"ticker","version":"1","intervalMs":60000,"configurations":{},"limits":{"timeoutMs":220}}),
        handler.clone(),
    ).unwrap();
    let server = create_server(&temp.0, vec![channel], Arc::new(ModeAuthorizer(mode))).await;
    let session = create_session(&server, "ticker").await;
    let receipt = within(
        session.submit(
            "start",
            json!("fixed"),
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
    within(handler.started.notified()).await;
    let deadline = u64::from(
        session.find_input("start").await.unwrap().unwrap()["deadlineAt"]
            .as_u64()
            .unwrap(),
    );
    handler.finish.notify_one();

    let mut blocked = false;
    for _ in 0..100 {
        let input = within(session.find_input("start")).await.unwrap().unwrap();
        if input["status"] == "blocked" {
            blocked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(blocked);
    let remaining = deadline.saturating_sub(now_ms());
    tokio::time::sleep(Duration::from_millis(remaining + 10)).await;
    within(session.resume()).await.unwrap();

    let terminal = within(session.find_input("start")).await.unwrap().unwrap();
    assert_eq!(terminal["status"], "cancelled");
    assert_eq!(terminal["error"]["code"], "deadline");
    let loop_state = within(session.view()).await.unwrap()["loop"].clone();
    assert_eq!(loop_state["status"], "blocked");
    assert_eq!(loop_state["reason"], "authorization-unavailable");
    assert_eq!(handler.advances.load(Ordering::SeqCst), 1);
    assert_eq!(within(receipt.wait()).await.unwrap()["code"], "deadline");
    within(server.close()).await.unwrap();
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

struct RecordingAuthorizer(Mutex<Vec<Value>>);

#[async_trait]
impl Authorizer for RecordingAuthorizer {
    async fn authorize(&self, access: Value) -> Authorization {
        self.0.lock().unwrap().push(access);
        Authorization::Allowed
    }
}

struct GenerationHandler;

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
        Ok(json!({"text":text}))
    }
}

#[tokio::test]
async fn generation_create_read_and_execute_authorization_include_the_model() {
    let temp = TempDir::new();
    let authorizer = Arc::new(RecordingAuthorizer(Mutex::new(vec![])));
    let model = role()["model"].clone();
    let channel = define_generation_channel(
        json!({"name":"generate","version":"1","generate":{"model":model,"instructions":"Generate.","sampling":{"maxOutputTokens":128}}}),
        Arc::new(GenerationHandler),
    ).unwrap();
    let server = create_server(&temp.0, vec![channel], authorizer.clone()).await;
    let session = create_session(&server, "generate").await;
    within(session.view()).await.unwrap();
    let receipt = within(
        session.submit(
            "q",
            json!({"prompt":"hello"}),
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
    within(receipt.wait()).await.unwrap();

    let accesses = authorizer.0.lock().unwrap();
    let actions = ["create", "read", "execute"];
    let missing: Vec<_> = actions
        .iter()
        .filter(|action| {
            let matching: Vec<_> = accesses
                .iter()
                .filter(|access| access["action"] == **action)
                .collect();
            matching.is_empty()
                || !matching
                    .iter()
                    .any(|access| access.get("model") == Some(&model))
        })
        .copied()
        .collect();
    assert!(
        missing.is_empty(),
        "missing default model for actions: {missing:?}; accesses={accesses:?}"
    );
    drop(accesses);
    within(server.close()).await.unwrap();
}

struct WorkflowRaceAuthorizer {
    calls: AtomicUsize,
    both_ready: Notify,
    release: Semaphore,
}

#[async_trait]
impl Authorizer for WorkflowRaceAuthorizer {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "execute" && access.get("model") == Some(&json!("model/text")) {
            if self.calls.fetch_add(1, Ordering::SeqCst) + 1 == 2 {
                self.both_ready.notify_one();
            }
            let _permit = self.release.acquire().await.unwrap();
        }
        Authorization::Allowed
    }
}

struct WorkflowRaceHandler {
    outcomes: Arc<Mutex<Option<(String, String)>>>,
    finished: Arc<Notify>,
}

#[async_trait]
impl Handler for WorkflowRaceHandler {
    fn parse_input(&self, value: Value) -> Result<Value> {
        Ok(value)
    }
    fn initial(&self, _input: Value) -> Result<Value> {
        Ok(json!({}))
    }
    async fn advance(&self, _checkpoint: Value, context: WorkflowContext) -> Result<()> {
        let (left, right) = join!(
            context.request("a", "writer", "first"),
            context.request("b", "writer", "second"),
        );
        let code = |result: Result<Value>| match result {
            Ok(value) => value["status"].as_str().unwrap_or("invalid").to_owned(),
            Err(error) => error.code,
        };
        *self.outcomes.lock().unwrap() = Some((code(left), code(right)));
        self.finished.notify_one();
        std::future::pending::<()>().await;
        Ok(())
    }
    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        Ok(json!({"text":text}))
    }
}

#[tokio::test]
async fn simultaneous_workflow_requests_create_only_one_active_call() {
    let temp = TempDir::new();
    let authorizer = Arc::new(WorkflowRaceAuthorizer {
        calls: AtomicUsize::new(0),
        both_ready: Notify::new(),
        release: Semaphore::new(0),
    });
    let outcomes = Arc::new(Mutex::new(None));
    let finished = Arc::new(Notify::new());
    let channel = define_workflow_channel(
        json!({"name":"workflow","version":"1","configurations":{"writer":role()}}),
        Arc::new(WorkflowRaceHandler {
            outcomes: outcomes.clone(),
            finished: finished.clone(),
        }),
    )
    .unwrap();
    let server = create_server(&temp.0, vec![channel], authorizer.clone()).await;
    let session = create_session(&server, "workflow").await;
    within(
        session.submit(
            "run",
            json!({"prompt":"work"}),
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
    within(authorizer.both_ready.notified()).await;
    authorizer.release.add_permits(2);
    within(finished.notified()).await;

    let outcomes = outcomes.lock().unwrap().clone().unwrap();
    let values = [outcomes.0.as_str(), outcomes.1.as_str()];
    assert_eq!(
        values.iter().filter(|value| **value == "working").count(),
        1,
        "{outcomes:?}"
    );
    assert_eq!(
        values
            .iter()
            .filter(|value| **value == "workflow-active-call")
            .count(),
        1,
        "{outcomes:?}"
    );

    let path = temp
        .0
        .join("workflow")
        .join("sessions")
        .join(session.session_id())
        .join("main.jsonl");
    let rows = std::fs::read_to_string(path).unwrap();
    let ids: Vec<String> = rows
        .lines()
        .flat_map(|line| {
            serde_json::from_str::<Value>(line).unwrap()["changes"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|change| change["id"].as_str().map(str::to_owned))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        ids.iter().filter(|id| id.starts_with("request:w:")).count(),
        1,
        "{ids:?}"
    );
    within(server.close()).await.unwrap();
}

struct StalledProtocol {
    started: Arc<Notify>,
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl Protocol for StalledProtocol {
    async fn stream(&self, _request: Value) -> Result<solaris_agent::ModelStream> {
        let started = self.started.clone();
        let calls = self.calls.clone();
        Ok(Box::pin(stream! {
            calls.fetch_add(1, Ordering::SeqCst);
            started.notify_one();
            std::future::pending::<()>().await;
            yield Ok(json!({"type":"result","text":"late","stop":"stop"}));
        }))
    }
}

struct LoopRecoveryHandler;

#[async_trait]
impl Handler for LoopRecoveryHandler {
    fn initial(&self, value: Value) -> Result<Value> {
        Ok(value)
    }
    async fn advance(&self, _checkpoint: Value, context: WorkflowContext) -> Result<()> {
        context.request("first", "writer", "fixed material").await?;
        Ok(())
    }
    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        Ok(json!({"text":text}))
    }
}

fn wait_for_deadline(deadline: u64) -> impl Future<Output = ()> {
    async move {
        tokio::time::sleep(Duration::from_millis(
            deadline.saturating_sub(now_ms()) + 20,
        ))
        .await;
    }
}

#[tokio::test]
async fn expired_loop_input_finishes_once_and_restores_future_schedule() {
    let temp = TempDir::new();
    let started = Arc::new(Notify::new());
    let original_calls = Arc::new(AtomicUsize::new(0));
    let loop_channel = define_loop_channel(
        json!({"name":"ticker","version":"1","intervalMs":60000,"configurations":{"writer":role()},"limits":{"timeoutMs":250}}),
        Arc::new(LoopRecoveryHandler),
    ).unwrap();
    let server = create_server_with_protocol(
        &temp.0,
        vec![loop_channel.clone()],
        Arc::new(Allow),
        Arc::new(StalledProtocol {
            started: started.clone(),
            calls: original_calls.clone(),
        }),
    )
    .await;
    let session = create_session(&server, "ticker").await;
    within(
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
    within(started.notified()).await;
    let deadline = within(session.find_input("start")).await.unwrap().unwrap()["deadlineAt"]
        .as_u64()
        .unwrap();
    within(server.close()).await.unwrap();
    within(wait_for_deadline(deadline)).await;

    let recovered_calls = Arc::new(AtomicUsize::new(0));
    let recovered = create_server_with_protocol(
        &temp.0,
        vec![loop_channel],
        Arc::new(Allow),
        Arc::new(RecoveryProtocol {
            calls: recovered_calls.clone(),
        }),
    )
    .await;
    within(recovered.recover()).await.unwrap();
    let handle = within(recovered.open_session("ticker", &session.session_id(), principal()))
        .await
        .unwrap();
    let terminal = within(handle.find_input("start")).await.unwrap().unwrap();
    let state = within(handle.view()).await.unwrap()["loop"].clone();
    assert_eq!(terminal["status"], "cancelled");
    assert_eq!(terminal["error"]["code"], "deadline");
    assert_eq!(state["status"], "waiting");
    assert!(state["nextAt"].as_u64().unwrap() > now_ms());
    assert_eq!(original_calls.load(Ordering::SeqCst), 1);
    assert_eq!(recovered_calls.load(Ordering::SeqCst), 0);
    within(recovered.close()).await.unwrap();
}

#[tokio::test]
async fn expired_interactive_turn_recovers_ready_for_the_next_input() {
    let temp = TempDir::new();
    let started = Arc::new(Notify::new());
    let original_calls = Arc::new(AtomicUsize::new(0));
    let channel = solaris_agent::define_interactive_channel(
        json!({"name":"chat","version":"1","limits":{"timeoutMs":250},"conversation":role()}),
        Arc::new(GenerationHandler),
    )
    .unwrap();
    let server = create_server_with_protocol(
        &temp.0,
        vec![channel.clone()],
        Arc::new(Allow),
        Arc::new(StalledProtocol {
            started: started.clone(),
            calls: original_calls.clone(),
        }),
    )
    .await;
    let session = create_session(&server, "chat").await;
    within(
        session.submit(
            "first",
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
    within(started.notified()).await;
    let deadline = within(session.find_input("first")).await.unwrap().unwrap()["deadlineAt"]
        .as_u64()
        .unwrap();
    within(server.close()).await.unwrap();
    within(wait_for_deadline(deadline)).await;

    let recovered_calls = Arc::new(AtomicUsize::new(0));
    let recovered = create_server_with_protocol(
        &temp.0,
        vec![channel],
        Arc::new(Allow),
        Arc::new(RecoveryProtocol {
            calls: recovered_calls.clone(),
        }),
    )
    .await;
    within(recovered.recover()).await.unwrap();
    let handle = within(recovered.open_session("chat", &session.session_id(), principal()))
        .await
        .unwrap();
    let terminal = within(handle.find_input("first")).await.unwrap().unwrap();
    assert_eq!(terminal["status"], "cancelled");
    assert_eq!(terminal["error"]["code"], "deadline");

    let next = within(
        handle.submit(
            "next",
            json!("next question"),
            solaris_agent::InputOptions {
                branch_id: handle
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
    assert_eq!(within(next.wait()).await.unwrap()["status"], "completed");
    assert_eq!(original_calls.load(Ordering::SeqCst), 1);
    assert_eq!(recovered_calls.load(Ordering::SeqCst), 1);
    within(recovered.close()).await.unwrap();
}

struct RecoveryProtocol {
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl Protocol for RecoveryProtocol {
    async fn stream(&self, _request: Value) -> Result<solaris_agent::ModelStream> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Box::pin(futures_util::stream::iter(vec![Ok(json!({
            "type":"result","text":"answer","stop":"stop"
        }))])))
    }
}

struct DropNotice {
    count: Arc<AtomicUsize>,
    dropped: Arc<Notify>,
}

impl Drop for DropNotice {
    fn drop(&mut self) {
        self.count.fetch_add(1, Ordering::SeqCst);
        self.dropped.notify_one();
    }
}

#[tokio::test]
async fn cancelling_a_completed_old_turn_does_not_drop_the_current_stream() {
    let temp = TempDir::new();
    let second_started = Arc::new(Notify::new());
    let second_dropped = Arc::new(Notify::new());
    let drops = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let protocol = ScriptProtocol {
        respond: Arc::new({
            let second_started = second_started.clone();
            let second_dropped = second_dropped.clone();
            let drops = drops.clone();
            let calls = calls.clone();
            move |_request| {
                let call = calls.fetch_add(1, Ordering::SeqCst);
                if call == 0 {
                    Box::pin(futures_util::stream::iter(vec![Ok(json!({
                        "type":"result","text":"first answer","stop":"stop"
                    }))])) as solaris_agent::ModelStream
                } else {
                    let second_started = second_started.clone();
                    let second_dropped = second_dropped.clone();
                    let drops = drops.clone();
                    Box::pin(stream! {
                        let _drop_notice = DropNotice { count: drops, dropped: second_dropped };
                        second_started.notify_one();
                        std::future::pending::<()>().await;
                        yield Ok(json!({"type":"result","text":"unreachable","stop":"stop"}));
                    }) as solaris_agent::ModelStream
                }
            }
        }),
    };
    let server = create_server_with_protocol(
        &temp.0,
        vec![solaris_agent::define_interactive_channel(
            json!({"name":"chat","version":"1","limits":{"maxQueuedInputs":2},"conversation":role()}),
            Arc::new(GenerationHandler),
        ).unwrap()],
        Arc::new(Allow),
        Arc::new(protocol),
    ).await;
    let session = create_session(&server, "chat").await;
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
    assert_eq!(within(first.wait()).await.unwrap()["status"], "completed");
    let old_turn = first.input["turnId"].as_str().unwrap().to_owned();

    within(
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
    within(second_started.notified()).await;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(drops.load(Ordering::SeqCst), 0);

    let cancelled_old = within(
        session.cancel(solaris_agent::CancelOptions {
            branch_id: session
                .view()
                .await
                .ok()
                .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
            turn_id: Some(old_turn.to_owned()),
        }),
    )
    .await
    .unwrap();
    assert_eq!(cancelled_old["status"], "completed");
    assert_eq!(cancelled_old["cancelRequested"], false);
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        drops.load(Ordering::SeqCst),
        0,
        "old turn cancellation dropped current stream"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "current model request was replayed"
    );
    assert_eq!(
        within(session.find_input("two")).await.unwrap().unwrap()["status"],
        "working"
    );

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
    within(second_dropped.notified()).await;
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    within(server.close()).await.unwrap();
}

#[tokio::test]
async fn maximum_safe_loop_interval_rejects_first_input_without_a_schedule() {
    let temp = TempDir::new();
    let channel = define_loop_channel(
        json!({"name":"ticker","version":"1","intervalMs":9_007_199_254_740_991_u64,"configurations":{}}),
        Arc::new(LoopFinish {}),
    )
    .unwrap();
    let server = create_server(&temp.0, vec![channel], Arc::new(Allow)).await;
    let session = create_session(&server, "ticker").await;

    let error = match within(
        session.submit(
            "too-late",
            json!("fixed"),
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
    {
        Ok(_) => panic!("submission unexpectedly accepted"),
        Err(error) => error,
    };
    assert_eq!(error.code, "loop-time-overflow");
    assert!(
        within(session.list_inputs(50, None)).await.unwrap()["items"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        within(session.view()).await.unwrap()["loop"]["status"],
        "idle"
    );
    within(server.close()).await.unwrap();
}
