//! 公开 `Session::close`：关掉一个 session，服务与其他 session 继续运行。
//!
//! `close` 不写停止决定，也不删除日志。同一进程的 registry 仍持有已关闭句柄，
//! 所以可恢复性是释放卷之后重新 `open_session` 同一 id。与 `AgentServer::close`
//! 的竞争用一条挂起的模型调用把两次关闭都留在 `join` 上。

use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use futures_util::StreamExt;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Error, GenerationChannel, ModelStream, Protocol, ReadOutput,
    ServerOptions, Session, WatchQuery, define_generation_channel,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(5);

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

fn uppercase() -> ReadOutput {
    Arc::new(|text: &str, _content: &Value| Ok(json!({"text": text.to_uppercase()})))
}

fn channel() -> GenerationChannel {
    GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        read_output: Some(uppercase()),
        ..Default::default()
    }
}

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
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let result = json!({"type": "result", "text": "answer", "stop": "stop"});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 挂起直到关闭或取消丢弃流。两次 `close` 都会停在驱动任务的 `join` 上。
struct PendingProtocol {
    started: Arc<Notify>,
    cancelled: Arc<AtomicBool>,
}

impl PendingProtocol {
    fn new() -> Self {
        Self {
            started: Arc::new(Notify::new()),
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }

    fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    async fn wait_started(&self) {
        tokio::time::timeout(WAIT, self.started.notified())
            .await
            .expect("model call did not start");
    }
}

#[async_trait]
impl Protocol for PendingProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        let started = Arc::clone(&self.started);
        let cancelled = Arc::clone(&self.cancelled);
        Ok(Box::pin(futures_util::stream::once(async move {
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

fn allow_all() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

fn assemble(data_dir: &Path, protocol: Arc<dyn Protocol>) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![define_generation_channel(channel()).unwrap().into()],
        providers: vec![provider()],
        authorize: allow_all(),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

async fn create(server: &AgentServer) -> Arc<Session> {
    server
        .create_session("gen", &uuid::Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

async fn completed(session: &Arc<Session>, request_id: &str) {
    let submission = session.submit(request_id, "hello").unwrap();
    let view = tokio::time::timeout(WAIT, submission.wait())
        .await
        .expect("submission did not finish");
    assert_eq!(view["status"], "completed");
    assert_eq!(view["output"]["text"], "ANSWER");
}

fn journal(data_dir: &Path, session_id: &str) -> std::path::PathBuf {
    data_dir.join("gen").join(format!("{session_id}.jsonl"))
}

fn closed(error: &Error) {
    assert_eq!((error.code.as_str(), error.status), ("session-closed", 503));
}

#[tokio::test]
async fn closing_one_session_leaves_the_server_able_to_finish_another() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(FakeProtocol::new());
    let server = assemble(data_dir.path(), protocol.clone());
    let first = create(&server).await;
    let second = create(&server).await;
    let first_id = first.session_id().to_owned();

    completed(&first, "r1").await;
    first.close().await;

    closed(&first.find_input("r1").unwrap_err());
    assert!(journal(data_dir.path(), &first_id).is_file());
    completed(&second, "r1").await;
    assert_eq!(protocol.calls(), 2);
    server.close().await;
}

#[tokio::test]
async fn close_keeps_the_committed_result_for_a_later_open() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(FakeProtocol::new());
    let server = assemble(data_dir.path(), protocol.clone());
    let session = create(&server).await;
    let session_id = session.session_id().to_owned();

    completed(&session, "r1").await;
    let saved = session.find_input("r1").unwrap().unwrap();
    assert_eq!(saved["output"]["text"], "ANSWER");
    assert_eq!(saved["status"], "completed");
    assert_eq!(saved["cancelRequested"], false);

    session.close().await;
    closed(&session.find_input("r1").unwrap_err());
    // 同一服务仍持有已关闭句柄：open 交回它，读不到检查点。
    let still_closed = server
        .open_session("gen", &session_id, principal())
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&session, &still_closed));
    closed(&still_closed.find_input("r1").unwrap_err());
    assert!(journal(data_dir.path(), &session_id).is_file());

    server.close().await;
    let restored = assemble(data_dir.path(), Arc::new(FakeProtocol::new()));
    let reopened = restored
        .open_session("gen", &session_id, principal())
        .await
        .unwrap();
    assert!(!Arc::ptr_eq(&session, &reopened));
    assert_eq!(reopened.find_input("r1").unwrap().unwrap(), saved);
    restored.close().await;
}

#[tokio::test]
async fn session_close_races_server_close_without_panic() {
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = Arc::new(PendingProtocol::new());
    let server = assemble(data_dir.path(), protocol.clone());
    let session = create(&server).await;
    let session_id = session.session_id().to_owned();
    session.submit("r1", "hello").unwrap();
    protocol.wait_started().await;

    // `join!` 先把 session.close 轮询到驱动 join（此时取消已经发出，驱动任务
    // 还要等下一次调度才结算），再轮询 AgentServer::close。后者对同一个
    // session 再进一次 close，于是两次关闭叠在同一次 join 上。
    let raced = AssertUnwindSafe(async move {
        tokio::join!(session.close(), server.close());
    })
    .catch_unwind()
    .await;
    assert!(raced.is_ok(), "session.close raced with AgentServer::close");
    assert!(protocol.cancelled());
    assert!(journal(data_dir.path(), &session_id).is_file());

    let restored = assemble(data_dir.path(), Arc::new(FakeProtocol::new()));
    let reopened = restored
        .open_session("gen", &session_id, principal())
        .await
        .unwrap();
    let view = reopened.find_input("r1").unwrap().unwrap();
    assert_eq!(view["requestId"], "r1");
    assert_eq!(view["cancelRequested"], false);
    restored.close().await;
}

#[tokio::test]
async fn an_active_watch_ends_with_session_closed() {
    let data_dir = tempfile::tempdir().unwrap();
    let server = assemble(data_dir.path(), Arc::new(FakeProtocol::new()));
    let session = create(&server).await;
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let initial = tokio::time::timeout(WAIT, watch.next())
        .await
        .expect("watch did not deliver its snapshot")
        .expect("watch ended before close");
    assert!(initial.is_ok(), "the watch was live before close");

    session.close().await;
    let ending = tokio::time::timeout(WAIT, watch.next())
        .await
        .expect("watch stayed open after session.close")
        .expect("watch ended without session-closed");
    closed(&ending.unwrap_err());
    let done = tokio::time::timeout(WAIT, watch.next())
        .await
        .expect("watch did not finish after session-closed");
    assert!(done.is_none());
    match session.watch(WatchQuery::default()) {
        Err(error) => closed(&error),
        Ok(_) => panic!("a new watch must not hang on a closed session"),
    }
    server.close().await;
}
