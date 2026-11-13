//! 公开 `Session::close`：关掉一个 session，服务与其他 session 继续运行。
//!
//! `close` 不写停止决定，也不删除日志。同一进程的 registry 仍持有已关闭句柄，
//! 所以可恢复性是释放卷之后重新 `open_session` 同一 id。与 `AgentServer::close`
//! 的竞争用一条挂起的模型调用把两次关闭都留在 `join` 上。

use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use futures_util::StreamExt;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Channel, Decision, Delegation, Error, GenerationChannel,
    InteractiveChannel, ModelStream, Protocol, ReadOutput, ServerOptions, Session, UsageQuery,
    WatchQuery, WorkflowConfiguration, define_delegation, define_generation_channel,
    define_interactive_channel,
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

/// 第二个关闭者必须等第一次已经开始的 child 清理结束，不能看到空句柄就返回。
///
/// 顺序只看 child 同步回调自己记下的点：清理窗口内两个关闭都不得先于它返回。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_second_closer_waits_for_the_same_child_cleanup() {
    let data_dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(HeldChild::default());
    let finished = Arc::new(Mutex::new(Vec::new()));
    let _release = ReleaseOnDrop(probe.clone());
    let server = child_server_with(data_dir.path(), probe.clone(), finished.clone());
    let session = create_child(&server).await;
    session.submit("r1", "hello").unwrap();
    probe.entered.wait().await;

    let first = tokio::spawn({
        let session = Arc::clone(&session);
        let finished = finished.clone();
        async move { record_close(finished, "session", session.close()).await }
    });
    wait_closing(&session).await;
    let server_close = tokio::spawn(record_close(finished.clone(), "server", server.close()));
    let second = tokio::spawn({
        let session = Arc::clone(&session);
        let finished = finished.clone();
        async move { record_close(finished, "session-again", session.close()).await }
    });

    // One window inside the 100ms child budget. Waiting on each close in
    // turn would let that budget expire and detach the callback.
    let still_held = tokio::time::timeout(Duration::from_millis(30), async {
        loop {
            if first.is_finished() || server_close.is_finished() || second.is_finished() {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    let early = finished.lock().unwrap().clone();
    assert!(
        still_held.is_err(),
        "a closer returned while the child callback was still held: {early:?}"
    );
    assert!(
        early.is_empty(),
        "a closer returned before the child callback: {early:?}"
    );
    assert!(
        !probe.released.load(Ordering::SeqCst),
        "the child callback released itself"
    );

    probe.release();
    tokio::time::timeout(WAIT, async {
        loop {
            if first.is_finished() && server_close.is_finished() && second.is_finished() {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both session closes and AgentServer::close must finish");
    first.await.expect("first close panicked");
    server_close.await.expect("server close panicked");
    second.await.expect("second close panicked");
    assert!(
        probe.released.load(Ordering::SeqCst),
        "closes finished before the child callback recorded its return"
    );
    let order = finished.lock().unwrap().clone();
    assert!(
        order.iter().any(|event| event == "child-returned"),
        "missing child return: {order:?}"
    );
    let child_at = order
        .iter()
        .position(|event| event == "child-returned")
        .unwrap();
    for name in ["session", "server", "session-again"] {
        let at = order
            .iter()
            .position(|event| event == name)
            .unwrap_or_else(|| panic!("{name} did not finish: {order:?}"));
        assert!(
            child_at < at,
            "{name} finished before the child callback returned: {order:?}"
        );
    }
    closed(&session.find_input("r1").unwrap_err());
}

/// 丢掉第一个关闭 future 不能把 child 清理留成「已经没有人等」：后来的 close 仍等到它结束。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_the_first_close_does_not_let_the_next_close_return_early() {
    let data_dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(HeldChild::default());
    let finished = Arc::new(Mutex::new(Vec::new()));
    let _release = ReleaseOnDrop(probe.clone());
    let server = child_server_with(data_dir.path(), probe.clone(), finished.clone());
    let session = create_child(&server).await;
    session.submit("r1", "hello").unwrap();
    probe.entered.wait().await;

    {
        let closing = session.close();
        tokio::pin!(closing);
        tokio::time::timeout(WAIT, async {
            loop {
                if std::future::poll_fn(|cx| Poll::Ready(closing.as_mut().poll(cx))).await
                    == Poll::Pending
                    && session.usage(UsageQuery::default()).unwrap_err().code == "session-closed"
                {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the dropped close must reach the closing gate");
        // Parent cancellation is async; the child join starts only after it.
        // Staying pending here means this future now owns that join.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(
            std::future::poll_fn(|cx| Poll::Ready(closing.as_mut().poll(cx))).await,
            Poll::Pending,
            "the first close finished before it could be dropped"
        );
    }

    let next = tokio::spawn({
        let session = Arc::clone(&session);
        let finished = finished.clone();
        async move { record_close(finished, "later", session.close()).await }
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(20), watch_finish(next))
            .await
            .is_err(),
        "the later close returned before the abandoned cleanup finished"
    );
    let early = finished.lock().unwrap().clone();
    assert!(early.is_empty(), "later close finished early: {early:?}");
    assert!(!probe.released.load(Ordering::SeqCst));
    probe.release();
    tokio::time::timeout(WAIT, async {
        loop {
            if finished
                .lock()
                .unwrap()
                .iter()
                .any(|event| event == "later")
            {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the later close must return after the child callback");
    let order = finished.lock().unwrap().clone();
    let child_at = order
        .iter()
        .position(|event| event == "child-returned")
        .expect("child callback did not record its return");
    let later_at = order.iter().position(|event| event == "later").unwrap();
    assert!(
        child_at < later_at,
        "the later close finished before the child callback: {order:?}"
    );
    server.close().await;
}

const CHILD_MARK: &str = "SESSION_CLOSE_CHILD";

struct HeldChild {
    entered: Flag,
    released: AtomicBool,
    gate: (Mutex<bool>, Condvar),
    parents: AtomicU64,
}

impl Default for HeldChild {
    fn default() -> Self {
        Self {
            entered: Flag::default(),
            released: AtomicBool::new(false),
            gate: (Mutex::new(false), Condvar::new()),
            parents: AtomicU64::new(0),
        }
    }
}

impl HeldChild {
    fn release(&self) {
        *self.gate.0.lock().unwrap() = true;
        self.gate.1.notify_all();
    }

    fn note(&self, finished: &Mutex<Vec<String>>) {
        self.released.store(true, Ordering::SeqCst);
        finished.lock().unwrap().push("child-returned".into());
    }
}

struct ReleaseOnDrop(Arc<HeldChild>);

impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        self.0.release();
    }
}

struct Flag {
    set: AtomicBool,
    notify: Notify,
}

impl Default for Flag {
    fn default() -> Self {
        Self {
            set: AtomicBool::new(false),
            notify: Notify::new(),
        }
    }
}

impl Flag {
    fn set(&self) {
        self.set.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    fn get(&self) -> bool {
        self.set.load(Ordering::SeqCst)
    }

    async fn wait(&self) {
        tokio::time::timeout(WAIT, async {
            loop {
                let notified = self.notify.notified();
                if self.get() {
                    return;
                }
                notified.await;
            }
        })
        .await
        .expect("child callback did not start")
    }
}

struct HeldStream {
    probe: Arc<HeldChild>,
    finished: Arc<Mutex<Vec<String>>>,
    sent: bool,
}

impl futures_util::Stream for HeldStream {
    type Item = Result<Value, Error>;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.probe.entered.set();
        if self.sent {
            return Poll::Ready(None);
        }
        let held = self.probe.gate.0.lock().unwrap();
        let (held, _) = self
            .probe
            .gate
            .1
            .wait_timeout_while(held, WAIT, |released| !*released)
            .unwrap();
        drop(held);
        self.probe.note(&self.finished);
        self.sent = true;
        Poll::Ready(Some(Ok(json!({
            "type": "result",
            "text": "",
            "stop": "tools",
            "toolCalls": [{
                "id": "end-1",
                "name": "end",
                "arguments": "{\"answer\":\"held\"}",
            }],
        }))))
    }
}

struct ChildProtocol {
    probe: Arc<HeldChild>,
    finished: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl Protocol for ChildProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let content = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        if content.contains(CHILD_MARK) {
            return Ok(Box::pin(HeldStream {
                probe: Arc::clone(&self.probe),
                finished: Arc::clone(&self.finished),
                sent: false,
            }));
        }
        if self.probe.parents.fetch_add(1, Ordering::SeqCst) == 0 {
            return Ok(Box::pin(stream::once(async {
                Ok(json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{
                        "id": "create-1",
                        "name": "conversation_create",
                        "arguments": "{\"key\":\"child\",\"target\":\"probe\",\"material\":\"held\"}",
                    }],
                }))
            })));
        }
        Ok(Box::pin(stream::pending()))
    }
}

fn child_channel() -> Channel {
    let delegation = Some(
        define_delegation(Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![WorkflowConfiguration {
                name: "probe".into(),
                instructions: CHILD_MARK.into(),
                model: "prov/text".into(),
                end: Some(json!({"type": "object"})),
                ..Default::default()
            }],
        })
        .unwrap(),
    );
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Create one child.".into(),
        delegation,
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn child_server_with(
    data_dir: &Path,
    probe: Arc<HeldChild>,
    finished: Arc<Mutex<Vec<String>>>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![child_channel()],
        providers: vec![provider()],
        authorize: allow_all(),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(Arc::new(ChildProtocol { probe, finished })),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

async fn record_close(
    finished: Arc<Mutex<Vec<String>>>,
    name: &'static str,
    close: impl std::future::Future<Output = ()>,
) {
    close.await;
    finished.lock().unwrap().push(name.into());
}

async fn create_child(server: &AgentServer) -> Arc<Session> {
    server
        .create_session("chat", &uuid::Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

async fn wait_closing(session: &Session) {
    tokio::time::timeout(WAIT, async {
        loop {
            match session.usage(UsageQuery::default()) {
                Err(error) if error.code == "session-closed" => return,
                Ok(_) => tokio::task::yield_now().await,
                Err(error) => panic!("unexpected usage failure: {error:?}"),
            }
        }
    })
    .await
    .expect("close did not reach the closing gate");
}

async fn watch_finish(task: tokio::task::JoinHandle<()>) {
    task.await.expect("close task panicked");
}
