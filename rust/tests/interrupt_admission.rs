//! `interrupt_and_send` admission refusal at the real Journal size boundary.
//!
//! The rejected combined batch must leave both durable facts and the active turn
//! untouched, and its request ID must remain available for a later valid retry.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, CancelOptions, Channel, Decision, Error, InteractiveChannel,
    ModelStream, Protocol, ResolveCredential, ServerOptions, Session, Submission,
    define_interactive_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT_LIMIT: Duration = Duration::from_secs(5);
const ONE_MIB: usize = 1024 * 1024;

#[derive(Default)]
struct Latch {
    open: AtomicBool,
    notify: Notify,
}

impl Latch {
    fn release(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.notify.notify_one();
    }

    async fn wait(&self, label: &str) {
        tokio::time::timeout(WAIT_LIMIT, async {
            while !self.open.load(Ordering::SeqCst) {
                self.notify.notified().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{label} did not settle within {WAIT_LIMIT:?}"));
    }
}

fn text_result(text: &'static str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

enum Step {
    Hold(Arc<Hold>),
    Answer(&'static str),
}

struct Hold {
    started: Latch,
    release: Latch,
}

impl Hold {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            started: Latch::default(),
            release: Latch::default(),
        })
    }
}

struct ScriptProtocol {
    calls: AtomicUsize,
    steps: Mutex<VecDeque<Step>>,
}

impl ScriptProtocol {
    fn new(held: Arc<Hold>, retry_answer: &'static str) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            steps: Mutex::new(VecDeque::from([
                Step::Hold(held),
                Step::Answer(retry_answer),
            ])),
        })
    }
}

#[async_trait]
impl Protocol for ScriptProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model call");
        match step {
            Step::Hold(hold) => Ok(Box::pin(futures_util::stream::once(async move {
                hold.started.release();
                hold.release.wait("release of the first model call").await;
                Ok(text_result("echo:question-1"))
            }))),
            Step::Answer(text) => Ok(Box::pin(futures_util::stream::once(async move {
                Ok(text_result(text))
            }))),
        }
    }
}

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn assemble(data_dir: &Path, protocol: Arc<ScriptProtocol>) -> AgentServer {
    let authorize: Authorize = Arc::new(|_access: &Value| Decision::Allow);
    let resolve_credential: ResolveCredential =
        Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()));
    let channel: Channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        ..Default::default()
    })
    .unwrap()
    .into();
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize,
        resolve_credential,
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

async fn open(server: &AgentServer) -> Arc<Session> {
    server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

fn journal_path(data_dir: &Path, session: &Session) -> std::path::PathBuf {
    data_dir
        .join("chat")
        .join(format!("{}.jsonl", session.session_id()))
}

fn changes(data_dir: &Path, session: &Session) -> Vec<Value> {
    std::fs::read_to_string(journal_path(data_dir, session))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .flat_map(|batch| batch["changes"].as_array().cloned().unwrap_or_default())
        .collect()
}

fn record(data_dir: &Path, session: &Session, id: &str) -> Option<Value> {
    changes(data_dir, session)
        .into_iter()
        .filter(|change| change["id"] == id)
        .map(|change| change["value"].clone())
        .last()
}

async fn wait_submission(submission: &Arc<Submission>, label: &str) -> Value {
    tokio::time::timeout(WAIT_LIMIT, submission.wait())
        .await
        .unwrap_or_else(|_| panic!("{label} did not settle within {WAIT_LIMIT:?}"))
}

#[tokio::test]
async fn oversized_interrupt_and_send_is_rejected_without_stopping_or_registering() {
    let data_dir = tempfile::tempdir().unwrap();
    let held = Hold::new();
    let protocol = ScriptProtocol::new(Arc::clone(&held), "echo:retry-body");
    let server = assemble(data_dir.path(), Arc::clone(&protocol));
    let session = tokio::time::timeout(WAIT_LIMIT, open(&server))
        .await
        .expect("session creation did not settle");

    let active = session.submit("r1", "question-1").unwrap();
    held.started.wait("start of the first model call").await;

    let path = journal_path(data_dir.path(), &session);
    let before = std::fs::read(&path).unwrap();
    let oversized = "x".repeat(ONE_MIB + 1);
    let attempt = tokio::time::timeout(
        WAIT_LIMIT,
        session.interrupt_and_send("oversized", &oversized, CancelOptions::default(), None),
    )
    .await
    .expect("oversized interrupt admission did not settle");
    let error = match attempt {
        Ok(_) => panic!("an oversized combined admission must be rejected"),
        Err(error) => error,
    };
    assert_eq!(error.code, "record-too-large");
    assert_eq!(error.status, 413);
    assert_eq!(
        protocol.calls.load(Ordering::SeqCst),
        1,
        "rejection must not dispatch another model call"
    );
    assert_eq!(
        std::fs::read(&path).unwrap(),
        before,
        "refusal must leave the journal byte-identical"
    );

    let committed = changes(data_dir.path(), &session);
    assert!(
        committed
            .iter()
            .all(|change| change["id"] != "input:oversized"),
        "the refused input must have no durable fact"
    );
    assert!(
        committed.iter().all(|change| change["id"] != "stop"),
        "the refused combined call must not persist a stop decision"
    );
    let turn_id = record(data_dir.path(), &session, "input:r1")
        .and_then(|input| input["turnId"].as_str().map(str::to_owned))
        .expect("the running input must be bound to a turn");
    assert_eq!(
        record(data_dir.path(), &session, &format!("turn:{turn_id}")).unwrap()["status"],
        "running",
        "the rejected batch must leave the original turn running"
    );

    held.release.release();
    assert_eq!(
        wait_submission(&active, "completion of the original turn").await,
        json!({"status": "completed", "output": "echo:question-1"})
    );

    let retry = tokio::time::timeout(
        WAIT_LIMIT,
        session.interrupt_and_send("oversized", "retry-body", CancelOptions::default(), None),
    )
    .await
    .expect("valid retry admission did not settle")
    .expect("the rejected request ID must remain available for a valid retry");
    assert_eq!(
        wait_submission(&retry, "completion of the retried request").await,
        json!({"status": "completed", "output": "echo:retry-body"})
    );
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        record(data_dir.path(), &session, "input:oversized").unwrap()["content"],
        "retry-body"
    );

    tokio::time::timeout(WAIT_LIMIT, server.close())
        .await
        .expect("server close did not settle");
}
