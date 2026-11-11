//! 停止优先、期限与 blocked 授权端到端测试:对齐 `python/tests/test_cancel.py`。
//!
//! 八个场景自带替身与临时目录,与其他集成测试二进制互不共享代码。

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, CancelOptions, Decision, GenerationChannel, ModelStream, Protocol,
    ReadOutput, ServerOptions, Session, Submission, define_generation_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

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

/// 立即完成并计数的协议替身(等同 Python FakeProtocol)。
struct FakeProtocol {
    calls: AtomicUsize,
}

impl FakeProtocol {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for FakeProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, solaris_agent::Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let result = json!({"type": "result", "text": "answer", "stop": "stop"});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 挂起直到测试释放或取消的协议替身(等同 Python PendingProtocol)。
///
/// Rust 的取消在等待点丢弃流:悬挂的流被丢弃时置 `cancelled`,等同
/// provider 观察到协作取消;迟到的结果无从送达,收尾由已收尾守卫约束。
struct PendingProtocol {
    calls: AtomicUsize,
    started: Arc<Notify>,
    cancelled: Arc<AtomicBool>,
}

impl PendingProtocol {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            started: Arc::new(Notify::new()),
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    async fn wait_started(&self) {
        tokio::time::timeout(Duration::from_secs(1), self.started.notified())
            .await
            .unwrap();
    }
}

#[async_trait]
impl Protocol for PendingProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, solaris_agent::Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let started = Arc::clone(&self.started);
        let cancelled = Arc::clone(&self.cancelled);
        Ok(Box::pin(futures_util::stream::once(async move {
            /// 流被丢弃(取消/期限/关闭)时,provider 即观察到断开。
            struct Disconnected(Arc<AtomicBool>);
            impl Drop for Disconnected {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let _disconnected = Disconnected(cancelled);
            started.notify_one();
            std::future::pending::<()>().await;
            Ok(json!({"type": "result", "text": "late", "stop": "stop"}))
        })))
    }
}

/// 把正文转大写的输出校验,等同 Python 用例的 read_output。
fn uppercase() -> ReadOutput {
    Arc::new(|text: &str, _content: &Value| Ok(json!({"text": text.to_uppercase()})))
}

fn channel(timeout_ms: Option<u64>) -> GenerationChannel {
    GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        timeout_ms,
        read_output: Some(uppercase()),
        ..Default::default()
    }
}

fn options(data_dir: &Path, protocol: Arc<dyn Protocol>, authorize: Authorize) -> ServerOptions {
    ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![define_generation_channel(channel(None)).unwrap().into()],
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    }
}

fn server(data_dir: &Path, protocol: Arc<dyn Protocol>, authorize: Authorize) -> AgentServer {
    AgentServer::create(options(data_dir, protocol, authorize)).unwrap()
}

fn allow_all() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

/// 授权除 execute 外全部放行,execute 按给定裁决(等同 Python `_execute`)。
fn execute_access(decision: Decision) -> Authorize {
    Arc::new(move |access: &Value| {
        if access["action"] == "execute" {
            decision
        } else {
            Decision::Allow
        }
    })
}

async fn create(server: &AgentServer) -> Arc<Session> {
    server
        .create_session("gen", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

fn submit(session: &Arc<Session>, request_id: &str, content: &str) -> Arc<Submission> {
    session.submit(request_id, content).unwrap()
}

/// 日志里所有批次的变更,按写入顺序。
fn changes(data_dir: &Path, session: &Session) -> Vec<Value> {
    let path = data_dir
        .join("gen")
        .join(format!("{}.jsonl", session.session_id()));
    assert!(path.exists(), "journal missing at {}", path.display());
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .flat_map(|record| record["changes"].as_array().cloned().unwrap_or_default())
        .collect()
}

fn with_id<'a>(changes: &'a [Value], id: &str) -> Vec<&'a Value> {
    changes
        .iter()
        .filter(|change| change["id"].as_str() == Some(id))
        .collect()
}

fn with_prefix<'a>(changes: &'a [Value], prefix: &str) -> Vec<&'a Value> {
    changes
        .iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with(prefix)
        })
        .collect()
}

fn statuses(records: &[&Value]) -> Vec<String> {
    records
        .iter()
        .map(|record| {
            record["value"]["status"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect()
}

#[tokio::test]
async fn cancel_in_flight_keeps_cancelled_against_late_result() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(PendingProtocol::new());
    let server = server(data_dir.path(), protocol.clone(), allow_all());
    let session = create(&server).await;

    let submission = submit(&session, "r1", "hello");
    protocol.wait_started().await;
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(submission.wait().await, json!({"status": "cancelled"}));
    assert_eq!(session.view().unwrap()["status"], "cancelled");

    let changes = changes(data_dir.path(), &session);
    assert_eq!(statuses(&with_id(&changes, "stop")), vec!["cancelled"]);
    assert_eq!(
        statuses(&with_id(&changes, "input:r1")),
        vec!["accepted", "cancelled"]
    );
    let attempts = with_prefix(&changes, "attempt:");
    // 派发前已登记 pending;取消后结果记为 stop-unknown,输入保持 cancelled。
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0]["value"]["status"], "pending");
    assert_eq!(attempts[1]["value"]["error"]["code"], "stop-unknown");
    assert!(protocol.cancelled());
    assert_eq!(protocol.calls(), 1);
}

#[tokio::test]
async fn cancel_after_completion_returns_completed() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(FakeProtocol::new());
    let server = server(data_dir.path(), protocol.clone(), allow_all());
    let session = create(&server).await;

    let submission = submit(&session, "r1", "hello");
    assert_eq!(submission.wait().await["status"], "completed");
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "completed", "output": {"text": "ANSWER"}})
    );
    assert_eq!(session.view().unwrap()["status"], "completed");
    assert!(with_id(&changes(data_dir.path(), &session), "stop").is_empty());
    assert_eq!(protocol.calls(), 1);
}

#[tokio::test]
async fn deadline_expiry_during_wait_fails_with_deadline() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(PendingProtocol::new());
    // 期限预算远大于派发前的落盘开销:到期必须发生在等待期内而不是派发前。
    let mut assembled = options(data_dir.path(), protocol.clone(), allow_all());
    assembled.channels = vec![
        define_generation_channel(channel(Some(500)))
            .unwrap()
            .into(),
    ];
    let server = AgentServer::create(assembled).unwrap();
    let session = create(&server).await;

    let submission = submit(&session, "r1", "hello");
    protocol.wait_started().await;
    assert_eq!(
        submission.wait().await,
        json!({"status": "failed", "code": "deadline"})
    );
    assert!(protocol.cancelled());
    assert_eq!(session.view().unwrap()["status"], "failed");

    let changes = changes(data_dir.path(), &session);
    let attempts = with_prefix(&changes, "attempt:");
    // pending 先于派发登记,到期终态在同一日志 id 下补全。
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0]["value"]["status"], "pending");
    assert_eq!(attempts[1]["value"]["error"]["code"], "deadline");
    let terminal = with_id(&changes, "input:r1").pop().unwrap()["value"].clone();
    assert_eq!(terminal["status"], "failed");
    assert_eq!(terminal["code"], "deadline");
    assert!(
        terminal.get("deadlineAt").is_some(),
        "the deadline stays on the terminal record"
    );
}

#[tokio::test]
async fn expired_deadline_before_dispatch_skips_the_model_call() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(FakeProtocol::new());
    let slow_authorize = Arc::new(|access: &Value| {
        if access["action"] == "execute" {
            std::thread::sleep(Duration::from_millis(20));
        }
        Decision::Allow
    });
    let mut assembled = options(data_dir.path(), protocol.clone(), slow_authorize);
    assembled.channels = vec![define_generation_channel(channel(Some(10))).unwrap().into()];
    let server = AgentServer::create(assembled).unwrap();
    let session = create(&server).await;

    let submission = submit(&session, "r1", "hello");
    assert_eq!(
        submission.wait().await,
        json!({"status": "failed", "code": "deadline"})
    );
    assert_eq!(protocol.calls(), 0);

    let changes = changes(data_dir.path(), &session);
    assert!(with_prefix(&changes, "attempt:").is_empty());
    let terminal = with_id(&changes, "input:r1").pop().unwrap()["value"].clone();
    assert_eq!(terminal["code"], "deadline");
}

#[tokio::test]
async fn unknown_execute_authorization_blocks_instead_of_failing() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(FakeProtocol::new());
    let server = server(
        data_dir.path(),
        protocol.clone(),
        execute_access(Decision::Unknown),
    );
    let session = create(&server).await;

    let submission = submit(&session, "r1", "hello");
    assert_eq!(
        submission.wait().await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    assert_eq!(session.view().unwrap()["status"], "blocked");
    assert_eq!(protocol.calls(), 0);
    let terminal = with_id(&changes(data_dir.path(), &session), "input:r1")
        .pop()
        .unwrap()["value"]
        .clone();
    assert_eq!(terminal["status"], "blocked");
    assert_eq!(terminal["code"], "authorization-unavailable");
}

#[tokio::test]
async fn denied_execute_authorization_fails_with_forbidden() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(FakeProtocol::new());
    let server = server(
        data_dir.path(),
        protocol.clone(),
        execute_access(Decision::Deny),
    );
    let session = create(&server).await;

    let submission = submit(&session, "r1", "hello");
    assert_eq!(
        submission.wait().await,
        json!({"status": "failed", "code": "forbidden"})
    );
    assert_eq!(session.view().unwrap()["status"], "failed");
    assert_eq!(protocol.calls(), 0);
}

#[tokio::test]
async fn cancel_after_blocked_saves_stop_decision() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(FakeProtocol::new());
    let server = server(
        data_dir.path(),
        protocol.clone(),
        execute_access(Decision::Unknown),
    );
    let session = create(&server).await;

    let submission = submit(&session, "r1", "hello");
    assert_eq!(submission.wait().await["status"], "blocked");
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(submission.wait().await, json!({"status": "cancelled"}));
    assert_eq!(session.view().unwrap()["status"], "cancelled");
}

#[tokio::test]
async fn close_settles_in_flight_attempt_and_keeps_checkpoint() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(PendingProtocol::new());
    let server = server(data_dir.path(), protocol.clone(), allow_all());
    let session = create(&server).await;

    submit(&session, "r1", "hello");
    protocol.wait_started().await;
    server.close().await;
    assert!(protocol.cancelled());

    let changes = changes(data_dir.path(), &session);
    assert_eq!(statuses(&with_id(&changes, "input:r1")), vec!["accepted"]);
    assert!(with_id(&changes, "stop").is_empty());
    // 被关闭放弃的 pending attempt 结果记为 stop-unknown,输入保持可恢复检查点。
    let attempts = with_prefix(&changes, "attempt:");
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0]["value"]["status"], "pending");
    assert_eq!(attempts[1]["value"]["error"]["code"], "stop-unknown");
}
