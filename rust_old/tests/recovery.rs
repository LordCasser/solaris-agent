use std::{
    future::Future,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_stream::stream;
use async_trait::async_trait;
use futures_util::stream as futures_stream;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Error, Handler, ModelStream,
    Protocol, Result, ServerOptions, Tool, ToolContext, ToolHandler, WorkflowContext,
    define_generation_channel, define_interactive_channel, define_workflow_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const HASH: &str = "c";
const OWNER: &str = r#"{"namespace":"recovery-test","id":"owner","scope":"team"}"#;
const SUMMARY: &str = "任务与约束\n保留原范围。\n事实与证据\n历史事实。\n已完成动作\n已完成查询。\n未决问题\n无记录\n当时的工作位置\n历史建议，不构成授权。";
const LONG_ANSWER: &str = "historical answer ";
const LIMIT: Duration = Duration::from_secs(3);

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("test operation timed out")
}

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-recovery-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn owner() -> Value {
    serde_json::from_str(OWNER).unwrap()
}
fn provider() -> Value {
    json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"test-key"},"models":[{"id":"text","contextTokens":5000,"maxOutputTokens":1024}]})
}
fn role() -> Value {
    json!({"model":"model/text","instructions":"Use the supplied record.","sampling":{"maxOutputTokens":256},"context":{"headroomTokens":0,"keepRecentTokens":500}})
}
fn long_answer() -> String {
    format!("{}{}", LONG_ANSWER, "x".repeat(3500))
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
    async fn resolve(&self, _owner: Value, _reference: &str) -> Result<String> {
        Ok("test-secret".into())
    }
}

struct GateAuthorizer {
    gate: Arc<AtomicBool>,
    reached: Arc<Notify>,
}
#[async_trait]
impl Authorizer for GateAuthorizer {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "execute" && self.gate.load(Ordering::SeqCst) {
            self.reached.notify_one();
            std::future::pending().await
        } else {
            Authorization::Allowed
        }
    }
}

struct RecoveryGate {
    enabled: Arc<AtomicBool>,
    reached: Arc<Notify>,
    release: Arc<Notify>,
}
#[async_trait]
impl Authorizer for RecoveryGate {
    async fn authorize(&self, access: Value) -> Authorization {
        if self.enabled.load(Ordering::SeqCst)
            && access["action"] == "execute"
            && access["principal"]["id"] == "owner"
        {
            self.reached.notify_one();
            self.release.notified().await;
        }
        Authorization::Allowed
    }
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

fn options(
    dir: PathBuf,
    protocol: Arc<dyn Protocol>,
    authorizer: Arc<dyn Authorizer>,
    channels: Vec<solaris_agent::Channel>,
) -> ServerOptions {
    let mut opts = ServerOptions::new(
        dir,
        channels.clone(),
        vec![provider()],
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
        Arc::new(Allow),
    );
    opts.protocol = protocol;
    opts
}
fn compact_channel() -> solaris_agent::Channel {
    define_interactive_channel(
        json!({"name":"chat","version":"1","conversation":role(),"limits":{"timeoutMs":15000}}),
        Arc::new(HandlerImpl),
    )
    .unwrap()
}
struct HandlerImpl;
#[async_trait]
impl Handler for HandlerImpl {}

async fn open_server(
    dir: &TempDir,
    protocol: Arc<dyn Protocol>,
    authorizer: Arc<dyn Authorizer>,
) -> AgentServer {
    within(AgentServer::create(options(
        dir.0.clone(),
        protocol,
        authorizer,
        vec![compact_channel()],
    )))
    .await
    .unwrap()
}

#[tokio::test]
async fn recovery_snapshot_skips_deleted_session_without_recreating_its_journal() {
    let dir = TempDir::new();
    let started = Arc::new(Notify::new());
    let first_protocol = MockProtocol::new({
        let started = started.clone();
        move |_| {
            let started = started.clone();
            Box::pin(stream! {
                started.notify_one();
                std::future::pending::<()>().await;
                yield Ok(json!({"type":"result","text":"done","stop":"stop"}));
            }) as ModelStream
        }
    });
    let enabled = Arc::new(AtomicBool::new(false));
    let reached = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let auth: Arc<dyn Authorizer> = Arc::new(RecoveryGate {
        enabled: enabled.clone(),
        reached: reached.clone(),
        release: release.clone(),
    });
    let server = open_server(&dir, Arc::new(first_protocol), auth.clone()).await;
    let id_a = "11111111-1111-4111-8111-111111111111";
    let id_b = "22222222-2222-4222-8222-222222222222";
    let id_c = "33333333-3333-4333-8333-333333333333";
    let session_a = within(server.create_session("chat", id_a, owner(), None))
        .await
        .unwrap();
    server
        .create_session("chat", id_b, owner(), None)
        .await
        .unwrap();
    server
        .create_session("chat", id_c, owner(), None)
        .await
        .unwrap();
    let branch_id = session_a.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    within(session_a.submit(
        "pending",
        json!("continue"),
        solaris_agent::InputOptions {
            branch_id,
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    within(started.notified()).await;
    within(server.close()).await.unwrap();

    let orphan = dir
        .0
        .join("chat")
        .join("sessions")
        .join("44444444-4444-4444-8444-444444444444");
    std::fs::create_dir_all(&orphan).unwrap();
    enabled.store(true, Ordering::SeqCst);
    let recovered = open_server(
        &dir,
        Arc::new(MockProtocol::new(|_| {
            Box::pin(futures_stream::iter(vec![Ok(
                json!({"type":"result","text":"done","stop":"stop"}),
            )]))
        })),
        auth,
    )
    .await;
    let recovering = {
        let recovered = recovered.clone();
        tokio::spawn(async move { recovered.recover().await })
    };
    within(reached.notified()).await;
    within(recovered.delete_session("chat", id_b, owner()))
        .await
        .unwrap();
    enabled.store(false, Ordering::SeqCst);
    let recreated =
        within(recovered.create_session("chat", id_b, owner(), Some(json!({"version":"new"}))))
            .await
            .unwrap();
    let recreated_journal = dir
        .0
        .join("chat")
        .join("sessions")
        .join(id_b)
        .join("main.jsonl");
    let recreated_before = std::fs::read(&recreated_journal).unwrap();
    within(recovered.delete_session("chat", id_c, owner()))
        .await
        .unwrap();
    enabled.store(true, Ordering::SeqCst);
    release.notify_one();
    within(recovering).await.unwrap().unwrap();
    assert_eq!(
        recreated.view().await.unwrap()["metadata"]["version"],
        "new"
    );
    assert_eq!(std::fs::read(&recreated_journal).unwrap(), recreated_before);
    let deleted_journal = dir.0.join("chat").join("sessions").join(id_c);
    assert!(!deleted_journal.exists());
    assert!(!orphan.join("main.jsonl").exists());
    within(recovered.close()).await.unwrap();

    enabled.store(false, Ordering::SeqCst);
    let cold = open_server(
        &dir,
        Arc::new(MockProtocol::new(|_| {
            Box::pin(futures_stream::iter(Vec::<Result<Value>>::new()))
        })),
        Arc::new(Allow),
    )
    .await;
    within(cold.recover()).await.unwrap();
    assert!(!deleted_journal.exists());
    assert!(!orphan.join("main.jsonl").exists());
    within(cold.close()).await.unwrap();
}

async fn create_session(server: &AgentServer) -> solaris_agent::Session {
    within(server.create_session("chat", &Uuid::new_v4().to_string(), owner(), None))
        .await
        .unwrap()
}
async fn seed(session: &solaris_agent::Session, count: usize) {
    for i in 0..count {
        let receipt = within(
            session.submit(
                &format!("q{i}"),
                json!(format!("question {i}; keep this exact constraint")),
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
}
fn journal(dir: &TempDir, channel: &str, session_id: &str) -> Vec<Value> {
    let path = dir
        .0
        .join(channel)
        .join("sessions")
        .join(session_id)
        .join("main.jsonl");
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn records(rows: &[Value]) -> std::collections::BTreeMap<String, Value> {
    let mut records = std::collections::BTreeMap::new();
    for row in rows {
        for change in row["changes"].as_array().unwrap() {
            records.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    records
}
fn response_text(dir: &TempDir, channel: &str, sid: &str, request: &Value) -> String {
    let body = &request["resultBody"];
    let path = dir
        .0
        .join(channel)
        .join("sessions")
        .join(sid)
        .join("artifacts")
        .join(format!("{}.json", body["ref"].as_str().unwrap()));
    let value: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    value["blocks"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|block| block["type"] == "text")
        .map(|block| block["text"].as_str().unwrap())
        .collect()
}
fn summary_text(payload: &Value) -> bool {
    payload["messages"][0]["content"]
        .as_str()
        .is_some_and(|s| s.starts_with("Summarize only"))
}

#[tokio::test]
async fn valid_summary_replaces_history_without_rewriting_messages_or_losing_inputs() {
    let dir = TempDir::new();
    let payloads = Arc::new(Mutex::new(Vec::<Value>::new()));
    let protocol = MockProtocol::new({
        let payloads = payloads.clone();
        move |request| {
            let payload = request["payload"].clone();
            payloads.lock().unwrap().push(payload.clone());
            let text = if summary_text(&payload) {
                SUMMARY.to_owned()
            } else {
                long_answer()
            };
            Box::pin(futures_stream::iter(vec![Ok(
                json!({"type":"result","text":text,"stop":"stop"}),
            )])) as ModelStream
        }
    });
    let server = open_server(&dir, Arc::new(protocol), Arc::new(Allow)).await;
    let session = create_session(&server).await;
    let sid = session.view().await.unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    seed(&session, 4).await;
    let receipt = within(
        session.submit(
            "q4",
            json!("question 4; keep this exact constraint"),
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
    let payloads = payloads.lock().unwrap();
    let summary_calls = payloads.iter().filter(|p| summary_text(p)).count();
    assert_eq!(summary_calls, 1);
    let latest = payloads.iter().rev().find(|p| !summary_text(p)).unwrap();
    let joined = latest["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["content"].as_str())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(joined.contains("Historical summary"));
    for i in 0..5 {
        assert!(
            joined.contains(&format!("question {i}; keep this exact constraint")),
            "missing q{i} in compacted request"
        );
    }
    let mut pending_calls = std::collections::BTreeSet::new();
    for message in latest["messages"].as_array().unwrap() {
        if message["role"] == "assistant" {
            for call in message["toolCalls"].as_array().into_iter().flatten() {
                assert!(pending_calls.insert(call["id"].as_str().unwrap().to_owned()));
            }
        } else if message["role"] == "tool" {
            assert!(pending_calls.remove(message["callId"].as_str().unwrap()));
        }
    }
    assert!(pending_calls.is_empty());
    let rows = journal(&dir, "chat", &sid);
    let records = records(&rows);
    let mut message_occurrences = std::collections::BTreeMap::<String, usize>::new();
    for change in rows
        .iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
    {
        if let Some(id) = change["id"]
            .as_str()
            .filter(|id| id.starts_with("message:"))
        {
            *message_occurrences.entry(id.to_owned()).or_default() += 1;
        }
    }
    assert!(message_occurrences.values().all(|count| *count == 1));
    let messages_before = records
        .iter()
        .filter(|(k, _)| k.starts_with("message:"))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert!(
        messages_before
            .values()
            .any(|m| m["content"] == "question 0; keep this exact constraint")
    );
    assert!(
        records
            .iter()
            .any(|(k, v)| k.starts_with("compaction:") && !v["replacement"].is_null())
    );
    for call in records.values().filter(|v| !v["providerCallId"].is_null()) {
        assert!(!call["outcome"].is_null());
    }
    within(server.close()).await.unwrap();
}

#[tokio::test]
async fn inflight_summary_retries_with_the_same_payload_deadline_and_remaining_attempt() {
    let dir = TempDir::new();
    let started = Arc::new(Notify::new());
    let summary_calls = Arc::new(AtomicUsize::new(0));
    let payloads = Arc::new(Mutex::new(Vec::<Value>::new()));
    let protocol = MockProtocol::new({
        let started = started.clone();
        let summary_calls = summary_calls.clone();
        let payloads = payloads.clone();
        move |request| {
            let payload = request["payload"].clone();
            let text = if summary_text(&payload) {
                payloads.lock().unwrap().push(payload.clone());
                if summary_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    started.notify_one();
                    return Box::pin(
                        stream! { std::future::pending::<()>().await; yield Ok(json!({"type":"result","text":SUMMARY,"stop":"stop"})); },
                    ) as ModelStream;
                }
                SUMMARY.to_owned()
            } else {
                long_answer()
            };
            Box::pin(futures_stream::iter(vec![Ok(
                json!({"type":"result","text":text,"stop":"stop"}),
            )])) as ModelStream
        }
    });
    let server = open_server(&dir, Arc::new(protocol), Arc::new(Allow)).await;
    let session = create_session(&server).await;
    let sid = session.view().await.unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    seed(&session, 4).await;
    within(
        session.submit(
            "q4",
            json!("question 4; keep this exact constraint"),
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
    let before = records(&journal(&dir, "chat", &sid));
    let span = before
        .iter()
        .find(|(k, _)| k.starts_with("compaction:"))
        .unwrap()
        .1
        .clone();
    let source = before[&format!("request:{}", span["source"].as_str().unwrap())].clone();
    let summary = before[&format!("request:{}", span["summary"].as_str().unwrap())].clone();
    let deadline = source["owner"]["deadlineAt"].clone();
    within(server.close()).await.unwrap();
    let recovered_protocol = MockProtocol::new({
        let calls = summary_calls.clone();
        let payloads = payloads.clone();
        move |request| {
            let payload = request["payload"].clone();
            let text = if summary_text(&payload) {
                payloads.lock().unwrap().push(payload);
                calls.fetch_add(1, Ordering::SeqCst);
                SUMMARY.to_owned()
            } else {
                long_answer()
            };
            Box::pin(futures_stream::iter(vec![Ok(
                json!({"type":"result","text":text,"stop":"stop"}),
            )])) as ModelStream
        }
    });
    let recovered = open_server(&dir, Arc::new(recovered_protocol), Arc::new(Allow)).await;
    let handle = within(recovered.open_session("chat", &sid, owner()))
        .await
        .unwrap();
    within(handle.resume()).await.unwrap();
    assert_eq!(
        within(handle.submission("q4").wait()).await.unwrap()["status"],
        "completed"
    );
    let after = records(&journal(&dir, "chat", &sid));
    let attempts = after
        .iter()
        .filter(|(k, v)| k.starts_with("attempt:") && v["requestRef"] == summary["requestRef"])
        .count();
    assert_eq!(attempts, 2);
    assert_eq!(
        after[&format!("request:{}", span["source"].as_str().unwrap())]["owner"]["deadlineAt"],
        deadline
    );
    assert_eq!(
        after[&format!("request:{}", span["summary"].as_str().unwrap())]["owner"]["deadlineAt"],
        deadline
    );
    let payloads = payloads.lock().unwrap();
    assert_eq!(payloads.len(), 2);
    assert_eq!(payloads[0], payloads[1]);
    within(recovered.close()).await.unwrap();
}

fn result_then_gate(
    summary_done: Arc<AtomicBool>,
    summary_calls: Arc<AtomicUsize>,
) -> Arc<dyn Protocol> {
    Arc::new(MockProtocol::new(move |request| {
        let payload = request["payload"].clone();
        let is_summary = summary_text(&payload);
        let text = if is_summary {
            summary_calls.fetch_add(1, Ordering::SeqCst);
            SUMMARY.to_owned()
        } else {
            long_answer()
        };
        let done = summary_done.clone();
        Box::pin(stream! {
            yield Ok(json!({"type":"result","text":text,"stop":"stop"}));
            if is_summary { done.store(true, Ordering::SeqCst); }
        }) as ModelStream
    }))
}

#[tokio::test]
async fn saved_summary_result_is_adopted_after_recovery_without_a_second_sample() {
    let dir = TempDir::new();
    let summary_done = Arc::new(AtomicBool::new(false));
    let summary_calls = Arc::new(AtomicUsize::new(0));
    let reached = Arc::new(Notify::new());
    let server = open_server(
        &dir,
        result_then_gate(summary_done.clone(), summary_calls.clone()),
        Arc::new(GateAuthorizer {
            gate: summary_done.clone(),
            reached: reached.clone(),
        }),
    )
    .await;
    let session = create_session(&server).await;
    let sid = session.view().await.unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    seed(&session, 4).await;
    within(
        session.submit(
            "q4",
            json!("question 4; keep this exact constraint"),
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
    within(reached.notified()).await;
    let before = records(&journal(&dir, "chat", &sid));
    let span = before
        .iter()
        .find(|(k, _)| k.starts_with("compaction:"))
        .unwrap()
        .1
        .clone();
    let summary = before[&format!("request:{}", span["summary"].as_str().unwrap())].clone();
    assert!(summary["result"]["text"].is_null());
    assert_eq!(response_text(&dir, "chat", &sid, &summary), SUMMARY);
    assert!(span["replacement"].is_null());
    within(server.close()).await.unwrap();

    let recovered_protocol = MockProtocol::new({
        let summary_calls = summary_calls.clone();
        move |request| {
            let payload = request["payload"].clone();
            let text = if summary_text(&payload) {
                summary_calls.fetch_add(1, Ordering::SeqCst);
                SUMMARY.to_owned()
            } else {
                long_answer()
            };
            Box::pin(futures_stream::iter(vec![Ok(
                json!({"type":"result","text":text,"stop":"stop"}),
            )])) as ModelStream
        }
    });
    let recovered = open_server(&dir, Arc::new(recovered_protocol), Arc::new(Allow)).await;
    let handle = within(recovered.open_session("chat", &sid, owner()))
        .await
        .unwrap();
    within(handle.resume()).await.unwrap();
    assert_eq!(
        within(handle.submission("q4").wait()).await.unwrap()["status"],
        "completed"
    );
    let after = records(&journal(&dir, "chat", &sid));
    assert_eq!(summary_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        after[&format!("compaction:{}", span["source"].as_str().unwrap())]["replacement"]
            .is_string(),
        true
    );
    assert_eq!(
        after
            .iter()
            .filter(|(k, v)| k.starts_with("attempt:") && v["requestRef"] == summary["requestRef"])
            .count(),
        1
    );
    within(recovered.close()).await.unwrap();
}

#[tokio::test]
async fn cancellation_after_a_saved_summary_result_does_not_adopt_it() {
    let dir = TempDir::new();
    let summary_done = Arc::new(AtomicBool::new(false));
    let summary_calls = Arc::new(AtomicUsize::new(0));
    let reached = Arc::new(Notify::new());
    let server = open_server(
        &dir,
        result_then_gate(summary_done.clone(), summary_calls.clone()),
        Arc::new(GateAuthorizer {
            gate: summary_done,
            reached: reached.clone(),
        }),
    )
    .await;
    let session = create_session(&server).await;
    let sid = session.view().await.unwrap()["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    seed(&session, 4).await;
    within(
        session.submit(
            "q4",
            json!("question 4; keep this exact constraint"),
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
    within(reached.notified()).await;
    let before = records(&journal(&dir, "chat", &sid));
    let span = before
        .iter()
        .find(|(k, _)| k.starts_with("compaction:"))
        .unwrap()
        .1
        .clone();
    let summary = &before[&format!("request:{}", span["summary"].as_str().unwrap())];
    assert!(summary["result"]["text"].is_null());
    assert_eq!(response_text(&dir, "chat", &sid, summary), SUMMARY);
    let aborted = within(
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
    assert_eq!(aborted["status"], "cancelled");
    let after = records(&journal(&dir, "chat", &sid));
    assert!(
        after[&format!("compaction:{}", span["source"].as_str().unwrap())]["replacement"].is_null()
    );
    assert!(
        after[&format!("request:{}", span["source"].as_str().unwrap())]["replacedBy"].is_null()
    );
    assert_eq!(summary_calls.load(Ordering::SeqCst), 1);
    within(server.close()).await.unwrap();
}

struct ReadOutputHandler {
    calls: Arc<AtomicUsize>,
}
#[async_trait]
impl Handler for ReadOutputHandler {
    fn parse_input(&self, value: Value) -> Result<Value> {
        Ok(value)
    }
    fn render_input(&self, value: Value) -> Result<String> {
        Ok(value["prompt"].as_str().unwrap().to_owned())
    }
    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"text":text}))
    }
}

fn generation_channel(reads: Arc<AtomicUsize>) -> solaris_agent::Channel {
    define_generation_channel(json!({"name":"generate","version":"1","generate":{"model":"model/text","instructions":"Generate.","sampling":{"maxOutputTokens":128}}}), Arc::new(ReadOutputHandler { calls: reads })).unwrap()
}

async fn generation_server(
    dir: &TempDir,
    protocol: Arc<dyn Protocol>,
    authorizer: Arc<dyn Authorizer>,
    reads: Arc<AtomicUsize>,
) -> AgentServer {
    within(AgentServer::create(options(
        dir.0.clone(),
        protocol,
        authorizer,
        vec![generation_channel(reads)],
    )))
    .await
    .unwrap()
}

#[tokio::test]
async fn saved_generation_result_recovers_without_resampling_before_read_output() {
    let dir = TempDir::new();
    let result_saved = Arc::new(AtomicBool::new(false));
    let model_calls = Arc::new(AtomicUsize::new(0));
    let reads = Arc::new(AtomicUsize::new(0));
    let reached = Arc::new(Notify::new());
    let protocol = MockProtocol::new({
        let result_saved = result_saved.clone();
        let model_calls = model_calls.clone();
        move |_request| {
            model_calls.fetch_add(1, Ordering::SeqCst);
            let saved = result_saved.clone();
            Box::pin(
                stream! {yield Ok(json!({"type":"result","text":"generated","stop":"stop"}));saved.store(true,Ordering::SeqCst);},
            ) as ModelStream
        }
    });
    let server = generation_server(
        &dir,
        Arc::new(protocol),
        Arc::new(GateAuthorizer {
            gate: result_saved.clone(),
            reached: reached.clone(),
        }),
        reads.clone(),
    )
    .await;
    let sid = Uuid::new_v4().to_string();
    let session = within(server.create_session("generate", &sid, owner(), None))
        .await
        .unwrap();
    let receipt = within(
        session.submit(
            "request",
            json!({"prompt":"generate once"}),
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
    within(reached.notified()).await;
    let before = records(&journal(&dir, "generate", &sid));
    assert!(
        before
            .values()
            .any(|v| v.get("purpose").is_some_and(|p| p == "answer") && !v["result"].is_null())
    );
    within(server.close()).await.unwrap();
    let recovered_protocol = MockProtocol::new({
        let model_calls = model_calls.clone();
        move |_request| {
            model_calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(futures_stream::iter(vec![Ok(
                json!({"type":"result","text":"unexpected resample","stop":"stop"}),
            )])) as ModelStream
        }
    });
    let recovered = generation_server(
        &dir,
        Arc::new(recovered_protocol),
        Arc::new(Allow),
        reads.clone(),
    )
    .await;
    let handle = within(recovered.open_session("generate", &sid, owner()))
        .await
        .unwrap();
    within(handle.resume()).await.unwrap();
    assert_eq!(
        within(handle.submission("request").wait()).await.unwrap(),
        json!({"status":"completed","output":{"text":"generated"}})
    );
    assert_eq!(model_calls.load(Ordering::SeqCst), 1);
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    within(recovered.close()).await.unwrap();
    drop(receipt);
}

struct NeverTool {
    calls: Arc<AtomicUsize>,
    started: Arc<Notify>,
}
#[async_trait]
impl ToolHandler for NeverTool {
    async fn execute(&self, _args: Value, _context: ToolContext) -> Result<Value> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.notify_one();
        std::future::pending().await
    }
}

struct NeverWorkflow;
#[async_trait]
impl Handler for NeverWorkflow {
    fn parse_input(&self, value: Value) -> Result<Value> {
        if value.get("prompt").and_then(Value::as_str).is_some() {
            Ok(value)
        } else {
            Err(Error::new("invalid-input", 400))
        }
    }
    fn initial(&self, _input: Value) -> Result<Value> {
        Ok(json!({}))
    }
    async fn advance(&self, _checkpoint: Value, context: WorkflowContext) -> Result<()> {
        let result = context
            .investigate("evidence", "analyst", "Find evidence", None)
            .await?;
        if result["status"] == "completed" {
            context
                .finish(result["candidate"]["value"]["text"].as_str().unwrap())
                .await?;
        }
        Ok(())
    }
    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        Ok(json!({"report":text}))
    }
}

fn never_workflow_channel() -> solaris_agent::Channel {
    let mut analyst = role();
    analyst["tools"] = json!(["lookup"]);
    analyst["end"] =
        json!({"type":"object","properties":{"text":{"type":"string"}},"required":["text"]});
    define_workflow_channel(
        json!({"name":"workflow","version":"1","tools":["lookup"],"configurations":{"analyst":analyst}}),
        Arc::new(NeverWorkflow),
    )
    .unwrap()
}

#[tokio::test]
async fn interrupted_never_tool_is_not_reexecuted_after_recovery() {
    let dir = TempDir::new();
    let executions = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let tool=Tool::new(json!({"name":"lookup","description":"Fetch evidence","parameters":{"type":"object","properties":{"key":{"type":"string"}},"required":["key"]},"replay":"never","sources":[]}),Arc::new(NeverTool{calls:executions.clone(),started:started.clone()})).unwrap();
    let protocol = MockProtocol::new(|request| {
        let messages = request["payload"]["messages"].as_array().unwrap();
        let has_tool = messages.iter().any(|m| m["role"] == "tool");
        let result = if has_tool {
            json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"end","name":"end","arguments":"{\"text\":\"report\"}"}]})
        } else {
            json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"call-1","name":"lookup","arguments":"{\"key\":\"x\"}"}]})
        };
        Box::pin(futures_stream::iter(vec![Ok(result)])) as ModelStream
    });
    let mut opts = ServerOptions::new(
        dir.0.clone(),
        vec![never_workflow_channel()],
        vec![provider()],
        std::collections::HashMap::from([(
            never_workflow_channel().config["name"]
                .as_str()
                .unwrap()
                .to_owned(),
            HASH.repeat(64),
        )]),
        Arc::new(Allow),
        Arc::new(Allow),
    );
    opts.registered_tools = vec![tool.clone()];
    opts.protocol = Arc::new(protocol);
    let server = within(AgentServer::create(opts)).await.unwrap();
    let sid = Uuid::new_v4().to_string();
    let session = within(server.create_session("workflow", &sid, owner(), None))
        .await
        .unwrap();
    within(
        session.submit(
            "run",
            json!({"prompt":"investigate"}),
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
    let before = records(&journal(&dir, "workflow", &sid));
    let call_key = before
        .keys()
        .find(|k| k.starts_with("call:"))
        .unwrap()
        .clone();
    assert_eq!(before[&call_key]["attempts"], 1);
    within(server.close()).await.unwrap();

    let recovered_protocol = MockProtocol::new(|request| {
        let has_tool = request["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["role"] == "tool");
        let result = if has_tool {
            json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"end","name":"end","arguments":"{\"text\":\"report\"}"}]})
        } else {
            json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"call-1","name":"lookup","arguments":"{\"key\":\"x\"}"}]})
        };
        Box::pin(futures_stream::iter(vec![Ok(result)])) as ModelStream
    });
    let mut opts = ServerOptions::new(
        dir.0.clone(),
        vec![never_workflow_channel()],
        vec![provider()],
        std::collections::HashMap::from([(
            never_workflow_channel().config["name"]
                .as_str()
                .unwrap()
                .to_owned(),
            HASH.repeat(64),
        )]),
        Arc::new(Allow),
        Arc::new(Allow),
    );
    opts.registered_tools = vec![tool];
    opts.protocol = Arc::new(recovered_protocol);
    let recovered = within(AgentServer::create(opts)).await.unwrap();
    let handle = within(recovered.open_session("workflow", &sid, owner()))
        .await
        .unwrap();
    within(handle.resume()).await.unwrap();
    assert_eq!(
        within(handle.submission("run").wait()).await.unwrap(),
        json!({"status":"completed","output":{"report":"report"}})
    );
    let after = records(&journal(&dir, "workflow", &sid));
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    assert_eq!(after[&call_key]["attempts"], 1);
    assert_eq!(after[&call_key]["outcome"], "failed");
    assert!(
        after[&call_key]["message"]
            .as_str()
            .unwrap()
            .contains("external-outcome-unknown")
    );
    within(recovered.close()).await.unwrap();
}
