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
use futures_util::stream as futures_stream;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, Channel, CredentialResolver, Handler, ModelStream,
    Protocol, Result, ServerOptions, WorkflowContext, define_generation_channel,
    define_interactive_channel, define_loop_channel,
};
use tokio::{sync::Notify, time::timeout};
use uuid::Uuid;

const OWNER: &str = r#"{"namespace":"lifecycle-audit","id":"owner","scope":"team"}"#;
const TEST_TIMEOUT: Duration = Duration::from_secs(4);

async fn within<T>(future: impl Future<Output = T>) -> T {
    timeout(TEST_TIMEOUT, future)
        .await
        .expect("lifecycle test timed out")
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-lifecycle-{}", Uuid::new_v4()));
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
    serde_json::from_str(OWNER).unwrap()
}

fn provider() -> Value {
    json!({
        "id":"model", "type":"chat-completions", "baseUrl":"https://example.invalid/v1",
        "auth":{"scheme":"bearer","credentialRef":"test-key"},
        "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":1024}]
    })
}

fn generation() -> Channel {
    define_generation_channel(json!({
        "name":"generate","version":"1",
        "generate":{"model":"model/text","instructions":"Generate.","sampling":{"maxOutputTokens":128}}
    }), Arc::new(EmptyHandler)).unwrap()
}

fn interactive() -> Channel {
    define_interactive_channel(json!({
        "name":"interactive","version":"1","limits":{"maxQueuedInputs":2},
        "conversation":{"model":"model/text","instructions":"Answer.","sampling":{"maxOutputTokens":128}}
    }), Arc::new(EmptyHandler)).unwrap()
}

struct EmptyHandler;

#[async_trait]
impl Handler for EmptyHandler {}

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
        Ok("secret".into())
    }
}

struct ResumeGate {
    armed: AtomicBool,
    calls: AtomicUsize,
    first_entered: Notify,
    second_entered: Notify,
    first_release: Notify,
    second_release: Notify,
}

impl ResumeGate {
    fn new() -> Self {
        Self {
            armed: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
            first_entered: Notify::new(),
            second_entered: Notify::new(),
            first_release: Notify::new(),
            second_release: Notify::new(),
        }
    }
}

#[async_trait]
impl Authorizer for ResumeGate {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "execute" && self.armed.load(Ordering::SeqCst) {
            match self.calls.fetch_add(1, Ordering::SeqCst) + 1 {
                1 => {
                    self.first_entered.notify_one();
                    self.first_release.notified().await;
                }
                2 => {
                    self.second_entered.notify_one();
                    self.second_release.notified().await;
                }
                _ => {}
            }
        }
        Authorization::Allowed
    }
}

struct LoopGate {
    armed: AtomicBool,
    entered: Notify,
    release: Notify,
}

struct LoopConfigurationGate {
    gate_old: AtomicBool,
    deny_new: AtomicBool,
    entered: Notify,
    release: Notify,
}

#[async_trait]
impl Authorizer for LoopConfigurationGate {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "execute"
            && access["model"] == "model/text"
            && self.gate_old.swap(false, Ordering::SeqCst)
        {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if access["action"] == "execute"
            && access["model"] == "model/other"
            && self.deny_new.load(Ordering::SeqCst)
        {
            Authorization::Denied
        } else {
            Authorization::Allowed
        }
    }
}

#[async_trait]
impl Authorizer for LoopGate {
    async fn authorize(&self, access: Value) -> Authorization {
        if self.armed.load(Ordering::SeqCst) && access["action"] == "execute" {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Authorization::Allowed
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_resume_rechecks_after_close_invalidates_an_inflight_resume() {
    let temp = TempDir::new();
    let gate = Arc::new(ResumeGate::new());
    let mut options = ServerOptions::new(
        temp.0.clone(),
        vec![generation()],
        vec![provider()],
        std::collections::HashMap::from([(
            generation().config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        gate.clone(),
        Arc::new(Allow),
    );
    options.protocol = Arc::new(MockProtocol::new(|_| {
        Box::pin(futures_stream::iter(vec![Ok(
            json!({"type":"result","text":"unused","stop":"stop"}),
        )]))
    }));
    let server = within(AgentServer::create(options)).await.unwrap();
    let session_id = Uuid::new_v4().to_string();
    let session = within(server.create_session("generate", &session_id, principal(), None))
        .await
        .unwrap();
    within(session.close()).await;
    gate.armed.store(true, Ordering::SeqCst);

    let old = {
        let session = session.clone();
        tokio::spawn(async move { session.resume().await })
    };
    within(gate.first_entered.notified()).await;
    within(session.close()).await;

    let fresh = {
        let session = session.clone();
        tokio::spawn(async move { session.resume().await })
    };
    assert_eq!(
        gate.calls.load(Ordering::SeqCst),
        1,
        "resume is serialized behind the stale authorization"
    );
    gate.first_release.notify_one();
    within(gate.second_entered.notified()).await;
    assert!(!fresh.is_finished());
    let blocked = match within(
        session.submit(
            "must-wait",
            json!("not yet ready"),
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
        Err(error) => error,
        Ok(_) => panic!("stale resume must not make the closed session ready"),
    };
    assert_eq!(blocked.code, "session-blocked");
    gate.second_release.notify_one();
    within(old).await.unwrap().unwrap();
    within(fresh).await.unwrap().unwrap();
    assert_eq!(gate.calls.load(Ordering::SeqCst), 3);

    let receipt = within(
        session.submit(
            "after-resume",
            json!("fresh execution"),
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
    .await;
    assert!(receipt.is_ok());
    within(server.close()).await.unwrap();
}

struct LoopHandler {
    rounds: Arc<AtomicUsize>,
}

#[async_trait]
impl Handler for LoopHandler {
    fn initial(&self, input: Value) -> Result<Value> {
        Ok(input)
    }

    async fn advance(&self, _checkpoint: Value, context: WorkflowContext) -> Result<()> {
        self.rounds.fetch_add(1, Ordering::SeqCst);
        context.finish("done").await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_loop_timer_authorization_after_abort_cannot_admit_or_reschedule() {
    let temp = TempDir::new();
    let gate = Arc::new(LoopGate {
        armed: AtomicBool::new(false),
        entered: Notify::new(),
        release: Notify::new(),
    });
    let rounds = Arc::new(AtomicUsize::new(0));
    let channel = define_loop_channel(
        json!({"name":"ticker","version":"1","intervalMs":25,"configurations":{}}),
        Arc::new(LoopHandler {
            rounds: rounds.clone(),
        }),
    )
    .unwrap();
    let protocol =
        MockProtocol::new(|_| Box::pin(futures_stream::iter(Vec::<Result<Value>>::new())));
    let mut options = ServerOptions::new(
        temp.0.clone(),
        vec![channel.clone()],
        vec![provider()],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        gate.clone(),
        Arc::new(Allow),
    );
    options.protocol = Arc::new(protocol);
    let server = within(AgentServer::create(options)).await.unwrap();
    let session_id = Uuid::new_v4().to_string();
    let session = within(server.create_session("ticker", &session_id, principal(), None))
        .await
        .unwrap();
    let first = within(
        session.submit(
            "first",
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

    gate.armed.store(true, Ordering::SeqCst);
    within(gate.entered.notified()).await;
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
    gate.release.notify_one();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let page = within(session.list_inputs(10, None)).await.unwrap();
    assert_eq!(page["items"].as_array().unwrap().len(), 1);
    assert_eq!(rounds.load(Ordering::SeqCst), 1);
    assert_eq!(
        within(session.view()).await.unwrap()["loop"]["status"],
        "stopped"
    );
    within(server.close()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn loop_round_reauthorizes_the_latest_configuration_before_admission() {
    let temp = TempDir::new();
    let gate = Arc::new(LoopConfigurationGate {
        gate_old: AtomicBool::new(false),
        deny_new: AtomicBool::new(false),
        entered: Notify::new(),
        release: Notify::new(),
    });
    let rounds = Arc::new(AtomicUsize::new(0));
    let channel = define_loop_channel(
        json!({
            "name":"ticker","version":"1","intervalMs":250,
            "configurations":{"main":{"model":"model/text","instructions":"tick","sampling":{"maxOutputTokens":128}}},
            "configuration":{"conversations":{"main":{"model":["model/text","model/other"]}}}
        }),
        Arc::new(LoopHandler {
            rounds: rounds.clone(),
        }),
    )
    .unwrap();
    let protocol = MockProtocol::new(|_| {
        Box::pin(futures_stream::iter(vec![Ok(
            json!({"type":"result","text":"unused","stop":"stop"}),
        )]))
    });
    let mut options = ServerOptions::new(
        temp.0.clone(),
        vec![channel.clone()],
        vec![
            json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"test-key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":1024},{"id":"other","contextTokens":8192,"maxOutputTokens":1024}]}),
        ],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        gate.clone(),
        Arc::new(Allow),
    );
    options.protocol = Arc::new(protocol);
    let server = within(AgentServer::create(options)).await.unwrap();
    let session =
        within(server.create_session("ticker", &Uuid::new_v4().to_string(), principal(), None))
            .await
            .unwrap();
    within(session.resume()).await.unwrap();
    let branch_id = session.configuration().await.unwrap()["branchId"]
        .as_str()
        .map(str::to_owned);
    let first = within(session.submit(
        "first",
        json!("start"),
        solaris_agent::InputOptions {
            branch_id,
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    assert_eq!(within(first.wait()).await.unwrap()["status"], "completed");

    gate.gate_old.store(true, Ordering::SeqCst);
    within(gate.entered.notified()).await;
    let current = session.configuration().await.unwrap();
    within(session.configure(
        json!({"conversations":{"main":{"model":"model/other"}}}),
        current["branchId"].as_str().map(str::to_owned),
    ))
    .await
    .unwrap();
    gate.deny_new.store(true, Ordering::SeqCst);
    gate.release.notify_one();

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let state = session.view().await.unwrap()["loop"].clone();
            if state["status"] == "blocked" {
                assert_eq!(state["reason"], "authorization-revoked");
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("round should block after selected-model authorization is denied");
    let inputs = session.list_inputs(10, None).await.unwrap();
    assert_eq!(inputs["items"].as_array().unwrap().len(), 1);
    assert_eq!(rounds.load(Ordering::SeqCst), 1);
    within(server.close()).await.unwrap();
}

struct QueueResumeGate {
    armed: AtomicBool,
    entered: Notify,
    release: Notify,
}

#[async_trait]
impl Authorizer for QueueResumeGate {
    async fn authorize(&self, access: Value) -> Authorization {
        if self.armed.load(Ordering::SeqCst) && access["action"] == "execute" {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Authorization::Allowed
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queued_input_cancelled_during_recovery_stays_discarded_in_jsonl_commits() {
    let temp = TempDir::new();
    let gate = Arc::new(QueueResumeGate {
        armed: AtomicBool::new(false),
        entered: Notify::new(),
        release: Notify::new(),
    });
    let first_started = Arc::new(Notify::new());
    let first_protocol = Arc::new(MockProtocol::new({
        let first_started = first_started.clone();
        move |_| {
            let first_started = first_started.clone();
            Box::pin(stream! {
                first_started.notify_one();
                futures_util::future::pending::<()>().await;
                yield Ok(json!({"type":"result","text":"unreachable","stop":"stop"}));
            }) as ModelStream
        }
    }));
    let mut options = ServerOptions::new(
        temp.0.clone(),
        vec![interactive()],
        vec![provider()],
        std::collections::HashMap::from([(
            interactive().config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        gate.clone(),
        Arc::new(Allow),
    );
    options.protocol = first_protocol;
    let server = within(AgentServer::create(options)).await.unwrap();
    let session_id = Uuid::new_v4().to_string();
    let session = within(server.create_session("interactive", &session_id, principal(), None))
        .await
        .unwrap();
    within(
        session.submit(
            "active",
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
    let queued = within(
        session.submit(
            "queued",
            json!("must not be revived"),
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
    let accepted_deadline = queued.input["deadlineAt"].clone();
    within(server.close()).await.unwrap();

    gate.armed.store(true, Ordering::SeqCst);
    let mut reopened_options = ServerOptions::new(
        temp.0.clone(),
        vec![interactive()],
        vec![provider()],
        std::collections::HashMap::from([(
            interactive().config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        gate.clone(),
        Arc::new(Allow),
    );
    let model_calls = Arc::new(AtomicUsize::new(0));
    reopened_options.protocol = Arc::new(MockProtocol::new({
        let model_calls = model_calls.clone();
        move |_| {
            model_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(futures_stream::iter(vec![Ok(
                json!({"type":"result","text":"must not run","stop":"stop"}),
            )]))
        }
    }));
    let reopened = within(AgentServer::create(reopened_options)).await.unwrap();
    let handle = within(reopened.open_session("interactive", &session_id, principal()))
        .await
        .unwrap();
    let resume = {
        let handle = handle.clone();
        tokio::spawn(async move { handle.resume().await })
    };
    within(gate.entered.notified()).await;

    assert_eq!(
        within(
            handle.cancel(solaris_agent::CancelOptions {
                branch_id: handle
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
    assert_eq!(
        within(handle.submission("queued").wait()).await.unwrap(),
        json!({"status":"discarded","code":"cancelled"})
    );
    gate.release.notify_one();
    within(resume).await.unwrap().unwrap();

    let log_path = temp
        .0
        .join("interactive")
        .join("sessions")
        .join(&session_id)
        .join("main.jsonl");
    let rows = std::fs::read_to_string(log_path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    let queued_commits = rows
        .iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
        .filter(|change| change["id"] == "input:queued")
        .collect::<Vec<_>>();
    assert_eq!(
        queued_commits.len(),
        2,
        "queued input is accepted, then discarded, never included"
    );
    let terminal = &queued_commits[1]["value"];
    assert_eq!(terminal["requestId"], "queued");
    assert_eq!(terminal["deadlineAt"], accepted_deadline);
    assert_eq!(terminal["delivery"], "discarded");
    assert_eq!(
        terminal["terminal"],
        json!({"status":"discarded","code":"cancelled"})
    );
    assert_eq!(model_calls.load(Ordering::SeqCst), 0);
    within(reopened.close()).await.unwrap();
}
