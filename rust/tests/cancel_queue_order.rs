use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, CancelOptions, Decision, Error, InteractiveChannel, ModelStream, Protocol,
    QueueChoice, ResolveCredential, ServerOptions, Session, Submission, define_interactive_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT_LIMIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Latch {
    open: AtomicBool,
    notify: Notify,
}

impl Latch {
    fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.notify.notify_one();
    }

    async fn wait(&self, description: &str) {
        let waiting = async {
            while !self.open.load(Ordering::SeqCst) {
                self.notify.notified().await;
            }
        };
        tokio::time::timeout(WAIT_LIMIT, waiting)
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {description}"));
    }
}

struct CallGate {
    started: Latch,
    release: Latch,
    answer: &'static str,
}

impl CallGate {
    fn new(answer: &'static str) -> Arc<Self> {
        Arc::new(Self {
            started: Latch::default(),
            release: Latch::default(),
            answer,
        })
    }

    async fn wait_started(&self, description: &str) {
        self.started.wait(description).await;
    }

    fn release(&self) {
        self.release.open();
    }
}

struct GatedProtocol {
    calls: Mutex<VecDeque<Arc<CallGate>>>,
}

impl GatedProtocol {
    fn new(calls: Vec<Arc<CallGate>>) -> Arc<Self> {
        Arc::new(Self {
            calls: Mutex::new(calls.into()),
        })
    }
}

#[async_trait]
impl Protocol for GatedProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        let call = self
            .calls
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model dispatch");
        Ok(Box::pin(futures_util::stream::once(async move {
            call.started.open();
            call.release.wait("model-call release").await;
            Ok(json!({"type": "result", "text": call.answer, "stop": "stop"}))
        })))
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

fn assemble(data_dir: &Path, protocol: Arc<dyn Protocol>) -> AgentServer {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        timeout_ms: Some(60_000),
        ..Default::default()
    })
    .unwrap()
    .into();
    let resolve_credential: ResolveCredential = Arc::new(|_, _| Ok("secret".into()));
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential,
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

fn batches(data_dir: &Path, session: &Session) -> Vec<Vec<Value>> {
    let path = data_dir
        .join("chat")
        .join(format!("{}.jsonl", session.session_id()));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| {
            let batch: Value = serde_json::from_str(line).unwrap();
            batch["changes"].as_array().unwrap().clone()
        })
        .collect()
}

fn values(data_dir: &Path, session: &Session, id: &str) -> Vec<Value> {
    batches(data_dir, session)
        .into_iter()
        .flatten()
        .filter(|change| change["id"].as_str() == Some(id))
        .map(|change| change["value"].clone())
        .collect()
}

fn record(data_dir: &Path, session: &Session, id: &str) -> Value {
    values(data_dir, session, id)
        .pop()
        .unwrap_or_else(|| panic!("missing persisted record {id}"))
}

async fn wait_submission(submission: &Submission, description: &str) -> Value {
    tokio::time::timeout(WAIT_LIMIT, submission.wait())
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {description}"))
}

fn assert_admission_times(current: &Value, original: &Value, request_id: &str) {
    assert_eq!(
        current["acceptedAt"], original["acceptedAt"],
        "{request_id} keeps its original acceptedAt"
    );
    assert_eq!(
        current["deadlineAt"], original["deadlineAt"],
        "{request_id} keeps its original deadlineAt"
    );
}

#[tokio::test]
async fn cancel_turn_preserves_queued_fifo_and_original_deadlines() {
    let data_dir = tempfile::tempdir().unwrap();
    let cancelled_call = CallGate::new("cancelled attempt");
    let first_queued_call = CallGate::new("first queued answer");
    let second_queued_call = CallGate::new("second queued answer");
    let protocol = GatedProtocol::new(vec![
        Arc::clone(&cancelled_call),
        Arc::clone(&first_queued_call),
        Arc::clone(&second_queued_call),
    ]);
    let server = assemble(data_dir.path(), protocol);
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session(
            "chat",
            &session_id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();

    let r1 = session.submit("r1", "question-1").unwrap();
    cancelled_call.wait_started("r1 model dispatch").await;
    let first_queued = session.submit("z-first", "question-z").unwrap();
    let second_queued = session.submit("a-second", "question-a").unwrap();
    let first_original = record(data_dir.path(), &session, "input:z-first");
    let second_original = record(data_dir.path(), &session, "input:a-second");
    assert_eq!(first_original["status"], "queued");
    assert_eq!(second_original["status"], "queued");
    assert!(first_original["acceptedAt"].is_string());
    assert!(first_original["deadlineAt"].is_string());
    assert!(second_original["acceptedAt"].is_string());
    assert!(second_original["deadlineAt"].is_string());

    let turn_id = session.messages(Default::default()).unwrap()["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "user" && message["content"] == "question-1")
        .and_then(|message| message["turnId"].as_str())
        .expect("r1's persisted user message identifies its turn")
        .to_owned();
    let stopped = tokio::time::timeout(
        WAIT_LIMIT,
        session.cancel_turn(
            &turn_id,
            CancelOptions {
                queue: Some(QueueChoice::Preserve),
                ..Default::default()
            },
        ),
    )
    .await
    .expect("cancel_turn did not finish")
    .unwrap();
    assert_eq!(stopped["status"], "cancelled");
    assert_eq!(
        wait_submission(&r1, "cancelled r1 completion").await["status"],
        "cancelled"
    );

    first_queued_call
        .wait_started("first accepted queue entry dispatch")
        .await;
    let first_started = record(data_dir.path(), &session, "input:z-first");
    let second_waiting = record(data_dir.path(), &session, "input:a-second");
    assert_eq!(first_started["status"], "accepted");
    assert!(first_started["turnId"].is_string());
    assert_eq!(second_waiting["status"], "queued");
    assert!(second_waiting["turnId"].is_null());
    assert_admission_times(&first_started, &first_original, "z-first");
    assert_admission_times(&second_waiting, &second_original, "a-second");

    let stop = record(data_dir.path(), &session, "stop");
    assert_eq!(stop["requestId"], "r1");
    assert_eq!(stop["queue"], "preserve");
    let stop_batch = batches(data_dir.path(), &session)
        .into_iter()
        .find(|batch| batch.iter().any(|change| change["id"] == "stop"))
        .expect("cancel_turn writes a stop batch");
    assert!(
        stop_batch.iter().all(|change| {
            !matches!(
                change["id"].as_str(),
                Some("input:z-first" | "input:a-second")
            ) || change["value"]["status"] != "discarded"
        }),
        "preserve stop batch does not discard either queued input"
    );

    first_queued_call.release();
    assert_eq!(
        wait_submission(&first_queued, "z-first completion").await,
        json!({"status": "completed", "output": "first queued answer"})
    );
    second_queued_call
        .wait_started("second accepted queue entry dispatch")
        .await;
    second_queued_call.release();
    assert_eq!(
        wait_submission(&second_queued, "a-second completion").await,
        json!({"status": "completed", "output": "second queued answer"})
    );

    let first_final = record(data_dir.path(), &session, "input:z-first");
    let second_final = record(data_dir.path(), &session, "input:a-second");
    assert_admission_times(&first_final, &first_original, "z-first");
    assert_admission_times(&second_final, &second_original, "a-second");
    for (request_id, input) in [("z-first", &first_final), ("a-second", &second_final)] {
        assert!(
            values(data_dir.path(), &session, &format!("input:{request_id}"))
                .iter()
                .all(|record| record["status"] != "discarded"),
            "{request_id} was never discarded"
        );
        let turn_id = input["turnId"].as_str().unwrap();
        assert_eq!(
            record(data_dir.path(), &session, &format!("turn:{turn_id}"))["status"],
            "completed",
            "{request_id} completed in its own turn"
        );
    }

    tokio::time::timeout(WAIT_LIMIT, server.close())
        .await
        .expect("server close did not finish");
}
