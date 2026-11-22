//! Request-level model binding compatibility through the public cold recovery path.

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, CancelOptions, Clock, Decision, Delegation, Error, GenerationChannel,
    InteractiveChannel, MessageQuery, ModelStream, Protocol, ServerOptions, Session, Submission,
    WorkflowConfiguration, define_generation_channel, define_interactive_channel, use_clock,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);
const REQUEST_ID: &str = "question";
const CONTENT: &str = "What is the answer?";
const TIMEOUT_MS: u64 = 60_000;
static CLOCK_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

struct RestoreClock(Arc<Clock>);

impl Drop for RestoreClock {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.0));
    }
}

#[derive(Default)]
struct Calls {
    credentials: Mutex<Vec<String>>,
    sends: Mutex<Vec<Value>>,
    interrupt_summary: AtomicBool,
    interrupt_child: AtomicBool,
    interrupted_send: Notify,
}

#[async_trait]
impl Protocol for Calls {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let number = {
            let mut sends = self.sends.lock().unwrap();
            sends.push(request.clone());
            sends.len()
        };
        let result = if self.interrupt_child.load(Ordering::SeqCst) {
            if request["payload"]["model"] == "worker" {
                self.interrupted_send.notify_one();
                return std::future::pending().await;
            }
            let already_created = request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|message| message["name"] == "conversation_create");
            if already_created {
                tool_result("conversation_observe", json!({"wait": true}))
            } else {
                tool_result(
                    "conversation_create",
                    json!({"key": "worker", "target": "worker", "material": "Work."}),
                )
            }
        } else if self.interrupt_summary.load(Ordering::SeqCst) {
            if number == 2 {
                self.interrupted_send.notify_one();
                return std::future::pending().await;
            }
            json!({"type": "result", "text": "a".repeat(12_000), "stop": "stop"})
        } else {
            json!({"type": "result", "text": "answer", "stop": "stop"})
        };
        Ok(Box::pin(futures_util::stream::iter([Ok(result)])))
    }
}

impl Calls {
    fn assert_quiet(&self) {
        assert!(self.credentials.lock().unwrap().is_empty());
        assert!(self.sends.lock().unwrap().is_empty());
    }
}

fn tool_result(name: &str, arguments: Value) -> Value {
    json!({
        "type": "result", "text": "", "stop": "tools",
        "toolCalls": [{"id": "call-1", "name": name, "arguments": arguments.to_string()}],
    })
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn provider() -> Value {
    json!({
        "id": "legacy",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "original-ref"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

fn server(
    path: &Path,
    provider: Value,
    secret: &'static str,
    block_after_credential: bool,
) -> (AgentServer, Arc<Calls>) {
    server_with_alternate(path, provider, None, secret, block_after_credential)
}

fn server_with_alternate(
    path: &Path,
    provider: Value,
    alternate: Option<Value>,
    secret: &'static str,
    block_after_credential: bool,
) -> (AgentServer, Arc<Calls>) {
    let has_alternate = alternate.is_some();
    let calls = Arc::new(Calls::default());
    let credentials = Arc::clone(&calls);
    let blocked = Arc::new(AtomicBool::new(false));
    let authorize = Arc::clone(&blocked);
    let generation = define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "legacy/text".into(),
        instructions: "Answer.".into(),
        timeout_ms: Some(TIMEOUT_MS),
        ..Default::default()
    })
    .unwrap();
    let worker = provider["models"]
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry["id"] == "worker")
        .then_some("legacy/worker");
    let alternate_model = has_alternate.then_some("alternate/text");
    let delegation = worker.or(alternate_model).map(|model| Delegation {
        max_generation: 1,
        max_children: 1,
        targets: vec![WorkflowConfiguration {
            name: "worker".into(),
            model: model.into(),
            instructions: "Work.".into(),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }],
    });
    let interactive = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "legacy/text".into(),
        instructions: "Answer.".into(),
        delegation,
        configuration: alternate_model
            .map(|model| json!({"conversations": {"main": {"model": ["legacy/text", model]}}})),
        ..Default::default()
    })
    .unwrap();
    let server = AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(),
        channels: vec![generation.into(), interactive.into()],
        providers: std::iter::once(provider).chain(alternate).collect(),
        authorize: Arc::new(move |access| {
            if access["action"] == "execute" && authorize.load(Ordering::SeqCst) {
                Decision::Unknown
            } else {
                Decision::Allow
            }
        }),
        resolve_credential: Arc::new(move |owner, reference| {
            assert_eq!(owner, &principal());
            credentials
                .credentials
                .lock()
                .unwrap()
                .push(reference.into());
            // Block at the post-freeze send boundary, leaving a genuine resume checkpoint.
            if has_alternate && block_after_credential {
                return Err(Error::new("authorization-unavailable", 503));
            }
            blocked.store(block_after_credential, Ordering::SeqCst);
            Ok(secret.into())
        }),
        protocol: Some(calls.clone()),
        registered_tools: Vec::new(),
        mcp_sources: Vec::new(),
    })
    .unwrap();
    (server, calls)
}

async fn settled(submission: Arc<Submission>) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}

async fn create(server: &AgentServer, channel: &str) -> Arc<Session> {
    server
        .create_session(channel, &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

async fn open(server: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    server.open_session(channel, id, principal()).await.unwrap()
}

fn assert_compatible(session: &Session, implementation: &Value) {
    assert_eq!(implementation["compatible"], true);
    assert_eq!(implementation["boundHash"], implementation["availableHash"]);
    assert_eq!(&session.view().unwrap()["implementation"], implementation);
}

#[tokio::test]
async fn cold_recover_distinguishes_frozen_route_drift_from_credential_rotation() {
    let _clock_lock = CLOCK_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let original = provider();
    let (first, calls) = server(dir.path(), original.clone(), "old-secret", true);
    let session = create(&first, "gen").await;
    let id = session.session_id();
    let implementation = session.view().unwrap()["implementation"].clone();
    let blocked = json!({"status": "blocked", "code": "authorization-unavailable"});
    assert_eq!(
        settled(session.submit(REQUEST_ID, CONTENT).unwrap()).await,
        blocked
    );
    assert_eq!(*calls.credentials.lock().unwrap(), ["original-ref"]);
    assert!(calls.sends.lock().unwrap().is_empty());
    first.close().await;

    for (field, drift) in [
        ("/baseUrl", "https://example.invalid/v2"),
        ("/auth/credentialRef", "different-ref"),
    ] {
        let mut changed = original.clone();
        *changed.pointer_mut(field).unwrap() = json!(drift);
        let (restarted, calls) = server(dir.path(), changed, "new-secret", false);
        let cold = open(&restarted, "gen", id).await;
        assert_compatible(&cold, &implementation);
        assert!(cold.find_input(REQUEST_ID).unwrap().is_some());
        calls.assert_quiet();

        let error = cold.recover().unwrap_err();
        assert_eq!(
            (error.code.as_str(), error.status),
            ("implementation-incompatible", 409),
            "{field}"
        );
        assert_eq!(
            settled(cold.submit(REQUEST_ID, CONTENT).unwrap()).await,
            blocked
        );
        restarted.close().await;
        calls.assert_quiet();
    }

    let (rotated, calls) = server(dir.path(), original, "new-secret", false);
    let cold = open(&rotated, "gen", id).await;
    assert_compatible(&cold, &implementation);
    calls.assert_quiet();
    assert!(cold.recover().unwrap());
    assert_eq!(
        settled(cold.submit(REQUEST_ID, CONTENT).unwrap()).await,
        json!({"status": "completed", "output": "answer"})
    );
    rotated.close().await;
    assert_eq!(*calls.credentials.lock().unwrap(), ["original-ref"]);
    let sends = calls.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0]["secret"], "new-secret");
    assert_eq!(sends[0]["payload"]["model"], "text");
}

#[tokio::test]
async fn blocked_legacy_main_requires_the_original_carrier_before_repreparing() {
    let _clock_lock = CLOCK_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let mut original = provider();
    original["models"][0]["wireModelId"] = json!("known-wire");
    let mut alternate = original.clone();
    alternate["id"] = json!("alternate");
    alternate["auth"]["credentialRef"] = json!("alternate-ref");
    let blocked = json!({"status": "blocked", "code": "authorization-unavailable"});

    for (model, reference) in [
        ("legacy/text", "original-ref"),
        ("alternate/text", "alternate-ref"),
    ] {
        let (first, calls) = server_with_alternate(
            dir.path(),
            original.clone(),
            Some(alternate.clone()),
            "old-secret",
            true,
        );
        let session = create(&first, "chat").await;
        let id = session.session_id();
        let view = session.view().unwrap();
        let implementation = &view["implementation"];
        session
            .configure(
                &json!({"conversations": {"main": {"model": model}}}),
                view["branch"]["branchId"].as_str(),
            )
            .unwrap();
        assert_eq!(
            settled(session.submit(REQUEST_ID, CONTENT).unwrap()).await,
            blocked
        );
        assert_eq!(*calls.credentials.lock().unwrap(), [reference]);
        assert!(calls.sends.lock().unwrap().is_empty());
        first.close().await;

        // Downgrade only the frozen binding field. The admitted selection and wire stay intact.
        let journal = dir.path().join("chat").join(format!("{id}.jsonl"));
        let mut removed = 0;
        let mut legacy = String::new();
        for line in std::fs::read_to_string(&journal).unwrap().lines() {
            let mut batch: Value = serde_json::from_str(line).unwrap();
            for change in batch["changes"].as_array_mut().unwrap() {
                if change["id"].as_str().unwrap().starts_with("request:") {
                    let request = &mut change["value"];
                    assert_eq!(request["owner"]["conversationKey"], "conversation:main");
                    assert_eq!(request["owner"]["submissionId"], REQUEST_ID);
                    assert_eq!(request["model"], model);
                    assert_eq!(request["wireModel"], "known-wire");
                    assert!(
                        request
                            .as_object_mut()
                            .unwrap()
                            .remove("modelBindingHash")
                            .unwrap()
                            .is_string()
                    );
                    removed += 1;
                }
            }
            legacy.push_str(&batch.to_string());
            legacy.push('\n');
        }
        assert_eq!(removed, 1);
        std::fs::write(journal, legacy).unwrap();

        let (restarted, calls) = server_with_alternate(
            dir.path(),
            original.clone(),
            Some(alternate.clone()),
            "new-secret",
            false,
        );
        let cold = open(&restarted, "chat", id).await;
        assert_compatible(&cold, implementation);
        assert!(cold.find_input(REQUEST_ID).unwrap().is_some());
        calls.assert_quiet();
        if model == "legacy/text" {
            assert!(cold.recover().unwrap());
            assert_eq!(
                settled(cold.submit(REQUEST_ID, CONTENT).unwrap()).await,
                json!({"status": "completed", "output": "answer"})
            );
            restarted.close().await;
            assert_eq!(*calls.credentials.lock().unwrap(), [reference]);
            let sends = calls.sends.lock().unwrap();
            assert_eq!(sends.len(), 1);
            assert_eq!(sends[0]["provider"]["id"], "legacy");
            assert_eq!(sends[0]["payload"]["model"], "known-wire");
        } else {
            let error = cold.recover().unwrap_err();
            assert_eq!(
                (error.code.as_str(), error.status),
                ("implementation-incompatible", 409)
            );
            assert_eq!(
                settled(cold.submit(REQUEST_ID, CONTENT).unwrap()).await,
                blocked
            );
            restarted.close().await;
            calls.assert_quiet();
        }
    }
}

#[tokio::test]
async fn cold_recover_rejects_route_drift_before_retrying_an_interrupted_summary() {
    let _clock_lock = CLOCK_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let mut original = provider();
    original["models"][0]["contextTokens"] = json!(6000);
    original["models"][0]["maxOutputTokens"] = json!(200);
    let (first, calls) = server(dir.path(), original.clone(), "old-secret", false);
    calls.interrupt_summary.store(true, Ordering::SeqCst);
    let session = create(&first, "chat").await;
    let implementation = session.view().unwrap()["implementation"].clone();
    let initial = session.submit("history", "Build some history.").unwrap();
    assert_eq!(settled(initial).await["status"], "completed");
    session.submit(REQUEST_ID, &"u".repeat(6000)).unwrap();
    tokio::time::timeout(WAIT, calls.interrupted_send.notified())
        .await
        .unwrap();
    assert!(
        calls.sends.lock().unwrap()[1]["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("Summarize only the supplied historical material")
    );
    first.close().await;

    original["baseUrl"] = json!("https://example.invalid/v2");
    let (restarted, calls) = server(dir.path(), original, "new-secret", false);
    let cold = open(&restarted, "chat", session.session_id()).await;
    assert_compatible(&cold, &implementation);
    calls.assert_quiet();
    let error = cold.recover().unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("implementation-incompatible", 409)
    );
    restarted.close().await;
    calls.assert_quiet();
}

#[tokio::test]
async fn wait_recovery_closes_an_interrupted_child_without_using_its_old_route() {
    let _clock_lock = CLOCK_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let mut original = provider();
    original["models"].as_array_mut().unwrap().push(json!({
        "id": "worker", "contextTokens": 8192, "maxOutputTokens": 512,
    }));
    let (first, calls) = server(dir.path(), original.clone(), "old-secret", false);
    calls.interrupt_child.store(true, Ordering::SeqCst);
    let session = create(&first, "chat").await;
    let id = session.session_id();
    let implementation = session.view().unwrap()["implementation"].clone();
    session.submit(REQUEST_ID, CONTENT).unwrap();
    tokio::time::timeout(WAIT, calls.interrupted_send.notified())
        .await
        .unwrap();
    let journal = dir.path().join("chat").join(format!("{id}.jsonl"));
    let changes = || {
        std::fs::read_to_string(&journal)
            .unwrap()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .flat_map(|batch| batch["changes"].as_array().cloned().unwrap_or_default())
            .collect::<Vec<_>>()
    };
    tokio::time::timeout(WAIT, async {
        while !changes().iter().any(|change| {
            let call = &change["value"];
            call["name"] == "conversation_observe"
                && call["status"] == "running"
                && call["dispatchStarted"].as_bool() != Some(false)
        }) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the parent admitted its wait while the child was still sampling");
    first.close().await;
    let frozen = changes();
    let child_request = frozen
        .iter()
        .rev()
        .find(|change| change["value"]["model"] == "legacy/worker")
        .unwrap();
    assert!(child_request["value"]["modelBindingHash"].is_string());
    let reference = child_request["id"]
        .as_str()
        .unwrap()
        .strip_prefix("request:")
        .unwrap();
    let attempt = frozen
        .iter()
        .rev()
        .find(|change| change["id"] == format!("attempt:{reference}:1"))
        .unwrap();
    assert!(
        attempt["value"]["status"] == "pending"
            || attempt["value"]["error"]["code"] == "stop-unknown"
    );

    original["baseUrl"] = json!("https://example.invalid/v2");
    let (restarted, calls) = server(dir.path(), original, "new-secret", false);
    let cold = open(&restarted, "chat", id).await;
    assert_compatible(&cold, &implementation);
    calls.assert_quiet();
    assert!(cold.recover().unwrap());
    assert_eq!(
        settled(cold.submit(REQUEST_ID, CONTENT).unwrap()).await,
        json!({"status": "completed", "output": "answer"})
    );
    restarted.close().await;
    assert_eq!(*calls.credentials.lock().unwrap(), ["original-ref"]);
    let sends = calls.sends.lock().unwrap();
    assert_eq!(sends.len(), 1);
    assert_eq!(sends[0]["payload"]["model"], "text");
    let history = changes();
    let child = history
        .iter()
        .rev()
        .find(|change| {
            change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("conversation:child:"))
        })
        .unwrap();
    assert_eq!(child["value"]["status"], "failed");
    assert_eq!(child["value"]["code"], "result-unknown");
}

#[tokio::test]
async fn cold_recover_ignores_a_completed_turn_with_route_drift() {
    let _clock_lock = CLOCK_LOCK.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let mut original = provider();
    let (first, _) = server(dir.path(), original.clone(), "old-secret", false);
    let session = create(&first, "chat").await;
    let implementation = session.view().unwrap()["implementation"].clone();
    assert_eq!(
        settled(session.submit(REQUEST_ID, CONTENT).unwrap()).await,
        json!({"status": "completed", "output": "answer"})
    );
    first.close().await;

    original["baseUrl"] = json!("https://example.invalid/v2");
    let (restarted, calls) = server(dir.path(), original, "new-secret", false);
    let cold = open(&restarted, "chat", session.session_id()).await;
    assert_compatible(&cold, &implementation);
    let history = cold.messages(MessageQuery::default()).unwrap();
    assert!(
        history["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| { message["role"] == "assistant" && message["content"] == "answer" })
    );
    assert!(!cold.recover().unwrap());
    restarted.close().await;
    calls.assert_quiet();
}

#[tokio::test]
async fn cold_recover_settles_a_deadline_and_preserves_a_stop_before_route_comparison() {
    let _clock_lock = CLOCK_LOCK.lock().await;
    let time = Arc::new(AtomicI64::new(1_800_000_000_000));
    let clock = Arc::clone(&time);
    let _restore_clock = RestoreClock(use_clock(Arc::new(Clock::new(
        move || clock.load(Ordering::SeqCst),
        |_, _| Box::new(|| {}),
    ))));
    let dir = tempfile::tempdir().unwrap();
    let mut original = provider();
    let (first, _) = server(dir.path(), original.clone(), "old-secret", true);
    let stopped = create(&first, "gen").await;
    assert_eq!(
        settled(stopped.submit(REQUEST_ID, CONTENT).unwrap()).await["status"],
        "blocked"
    );
    stopped.cancel(CancelOptions::default()).await.unwrap();
    first.close().await;
    let (first, _) = server(dir.path(), original.clone(), "old-secret", true);
    let expired = create(&first, "gen").await;
    assert_eq!(
        settled(expired.submit(REQUEST_ID, CONTENT).unwrap()).await["status"],
        "blocked"
    );
    first.close().await;

    time.fetch_add(TIMEOUT_MS as i64 + 1, Ordering::SeqCst);
    original["auth"]["credentialRef"] = json!("different-ref");
    let (restarted, calls) = server(dir.path(), original, "new-secret", false);
    for (id, expected) in [
        (stopped.session_id(), json!({"status": "cancelled"})),
        (
            expired.session_id(),
            json!({"status": "failed", "code": "deadline"}),
        ),
    ] {
        let cold = open(&restarted, "gen", id).await;
        assert!(!cold.recover().unwrap());
        assert_eq!(
            settled(cold.submit(REQUEST_ID, CONTENT).unwrap()).await,
            expected
        );
    }
    restarted.close().await;
    calls.assert_quiet();
}
