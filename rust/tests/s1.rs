//! S1:turn 级取消目标与停稳等待入口。
//!
//! 两个入口都是接线,不是新的停止语义:点名一条 turn 只改变 `cancel` 的目标
//! 解析,`when_idle` 读的是 rewind 与 safePoints 已经在用的同一份忙时判据。
//! 因此用例断言**已提交事实**——停止批本身、终态原样返回、日志不动的重试、
//! 以及"返回而不是空转"的等待——而不重演会话级取消已覆盖的停止规则。
//!
//! 六场景对齐 `python/tests/test_s1.py`。语言差异:`cancel_turn`/`when_idle`
//! 都是 `Arc<Session>` 上的 async 方法,`when_idle` 的等待形态与 `cancel`/
//! `close` 同族(直接 join 驱动任务,不加超时上界),`Submission::wait()` 返回
//! 最新已发布投影而不是队列项。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, CancelOptions, Decision, Delegation, InteractiveChannel, ModelStream,
    Protocol, ServerOptions, Session, Submission, WorkflowConfiguration, define_delegation,
    define_interactive_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const PARENT_MARKER: &str = "Chat briefly.";
const CHILD_MARKER: &str = "Probe deeply.";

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

fn secret() -> solaris_agent::ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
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

fn text_result(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

/// 一次性闩锁:释放后保持释放,唤醒不丢。
#[derive(Default)]
struct Latch {
    open: AtomicBool,
    notify: Notify,
}

impl Latch {
    fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    async fn wait(&self) {
        while !self.open.load(Ordering::SeqCst) {
            self.notify.notified().await;
        }
    }
}

/// 立即按次序出文的协议替身;`texts` 用尽后重复最后一句。
struct ScriptProtocol {
    calls: AtomicUsize,
    texts: Mutex<VecDeque<Value>>,
}

impl ScriptProtocol {
    fn new(results: Vec<Value>) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            texts: Mutex::new(results.into()),
        }
    }

    fn texts(texts: &[&str]) -> Self {
        Self::new(texts.iter().map(|text| text_result(text)).collect())
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for ScriptProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, solaris_agent::Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let result = self
            .texts
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| text_result("exhausted"));
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 挂起每次调用直到流被丢弃的协议替身:用来让驱动任务真在跑。
///
/// Rust 的取消在等待点丢弃流,悬挂的流被丢弃时置 `cancelled`,等同 provider
/// 观察到协作取消;迟到的结果无从送达,收尾由已收尾守卫约束。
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
            Ok(text_result("late"))
        })))
    }
}

/// lane 的一项:先宣告开工、再过一道门,然后给出结果。
struct Item {
    gate: Option<Arc<Latch>>,
    started: Option<Arc<Latch>>,
    result: Value,
}

fn plain(result: Value) -> Item {
    Item {
        gate: None,
        started: None,
        result,
    }
}

fn gated(gate: Arc<Latch>, started: Option<Arc<Latch>>, result: Value) -> Item {
    Item {
        gate: Some(gate),
        started,
        result,
    }
}

/// 一个对话的脚本案 lane。
struct Lane {
    items: Mutex<VecDeque<Item>>,
}

impl Lane {
    fn new(items: Vec<Item>) -> Arc<Self> {
        Arc::new(Self {
            items: Mutex::new(items.into()),
        })
    }
}

/// 按系统前缀把每次流路由到标记匹配的对话 lane。
struct Router {
    lanes: Vec<(&'static str, Arc<Lane>)>,
}

impl Router {
    fn new(lanes: Vec<(&'static str, Arc<Lane>)>) -> Arc<Self> {
        Arc::new(Self { lanes })
    }
}

#[async_trait]
impl Protocol for Router {
    async fn stream(&self, request: Value) -> Result<ModelStream, solaris_agent::Error> {
        let marker = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        for (key, lane) in &self.lanes {
            if !marker.contains(key) {
                continue;
            }
            let item = lane
                .items
                .lock()
                .unwrap()
                .pop_front()
                .expect("scripted lane exhausted");
            return Ok(Box::pin(futures_util::stream::once(async move {
                if let Some(started) = &item.started {
                    started.open();
                }
                if let Some(gate) = &item.gate {
                    gate.wait().await;
                }
                Ok(item.result)
            })));
        }
        Err(solaris_agent::Error::new("unknown-lane", 500))
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-s1-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn assemble(
    data_dir: &Path,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
    delegation: Option<Delegation>,
) -> AgentServer {
    let channel = InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_MARKER.into(),
        delegation,
        ..Default::default()
    };
    let options = ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![define_interactive_channel(channel).unwrap().into()],
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    };
    AgentServer::create(options).unwrap()
}

/// 一个委派目标:child 的正文取自己的系统前缀标记,便于 lane 路由。
fn delegation() -> Option<Delegation> {
    Some(
        define_delegation(Delegation {
            max_generation: 2,
            max_children: 4,
            targets: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: CHILD_MARKER.into(),
                end: Some(json!({
                    "type": "object",
                    "properties": {"answer": {"type": "string"}},
                    "required": ["answer"]
                })),
                ..Default::default()
            }],
        })
        .unwrap(),
    )
}

async fn create(server: &AgentServer) -> Arc<Session> {
    server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

fn submit(session: &Arc<Session>, request_id: &str, content: &str) -> Arc<Submission> {
    session.submit(request_id, content).unwrap()
}

/// 日志里全部批次,每批一个变更列表(写入顺序)。
fn batches(data_dir: &Path, session: &Session) -> Vec<Vec<Value>> {
    let path = data_dir
        .join("chat")
        .join(format!("{}.jsonl", session.session_id()));
    assert!(path.exists(), "journal missing at {}", path.display());
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            row["changes"].as_array().cloned().unwrap_or_default()
        })
        .collect()
}

/// 记录的最新提交值(按键取最后一次写入)。
fn record(data_dir: &Path, session: &Session, id: &str) -> Option<Value> {
    let mut latest = None;
    for batch in batches(data_dir, session) {
        for change in batch {
            if change["id"].as_str() == Some(id) {
                latest = Some(change["value"].clone());
            }
        }
    }
    latest
}

/// 一条已纳入输入绑定的 turn id。
fn turn_of(data_dir: &Path, session: &Session, request_id: &str) -> String {
    record(data_dir, session, &format!("input:{request_id}"))
        .and_then(|record| record["turnId"].as_str().map(str::to_owned))
        .expect("an included input is bound to a turn")
}

/// 日志里出现过的全部 turn id(按首次提交顺序)。
fn turn_ids(data_dir: &Path, session: &Session) -> Vec<String> {
    let mut ids: Vec<String> = Vec::new();
    for batch in batches(data_dir, session) {
        for change in batch {
            let id = change["id"].as_str().unwrap_or_default();
            if let Some(turn) = id.strip_prefix("turn:")
                && !ids.iter().any(|known| known == turn)
            {
                ids.push(turn.to_owned());
            }
        }
    }
    ids
}

/// 休眠固定时长后仍没完成,即证明目标 future 没有结束。
///
/// `tokio::time::timeout` 包住的 future 在超时之前并不会被轮询:一个从不返回的
/// future 会让超时分支永远等不到机会,表现是整条测试挂死而不是断言失败。这里
/// 改成"先生成任务、再休眠,然后查任务是否已结束",于是任何不返回的等待都会被
/// 断言抓住,测试二进制也就不依赖外部 `timeout` 才能收尾。
async fn assert_still_pending<T>(handle: &mut tokio::task::JoinHandle<T>, what: &str) {
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(!handle.is_finished(), "{what}");
}

/// ① 点名的 turn 就是目标,它背后的停止批不变。
///
/// 同一批携带点名该 turn 输入的停止决定、该 turn 的 cancelled 终态与排队输入
/// 的丢弃:与会话级取消写下的是同一组事实,只是经由另一个目标解析到达。
#[tokio::test]
async fn a_named_turn_cancel_commits_the_shared_stop_batch() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(PendingProtocol::new());
    let server = assemble(data_dir.path(), protocol.clone(), allow_all(), None);
    let session = create(&server).await;

    let first = submit(&session, "r1", "question-1");
    protocol.wait_started().await;
    let second = submit(&session, "r2", "question-2");
    let turn = turn_of(data_dir.path(), &session, "r1");

    assert_eq!(
        session
            .cancel_turn(&turn, CancelOptions::default())
            .await
            .unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(first.wait().await, json!({"status": "cancelled"}));
    assert_eq!(
        second.wait().await,
        json!({"status": "discarded", "code": "cancelled"})
    );
    assert_eq!(protocol.calls(), 1, "停止后不再派发模型");

    let stop_batch = batches(data_dir.path(), &session)
        .into_iter()
        .find(|batch| batch.iter().any(|change| change["id"] == "stop"))
        .expect("a stop batch");
    let ids: Vec<&str> = stop_batch
        .iter()
        .map(|change| change["id"].as_str().unwrap_or_default())
        .collect();
    assert!(
        ids.contains(&format!("turn:{turn}").as_str()),
        "cancelled 终态与停止决定同批: {ids:?}"
    );
    assert!(ids.contains(&"input:r2"), "排队输入丢弃同批: {ids:?}");
    let stop = stop_batch
        .iter()
        .find(|change| change["id"] == "stop")
        .unwrap();
    assert_eq!(
        stop["value"]["requestId"], "r1",
        "停止决定点名被停 turn 的输入"
    );
    assert_eq!(
        record(data_dir.path(), &session, &format!("turn:{turn}")).unwrap()["status"],
        "cancelled"
    );
    assert_eq!(
        record(data_dir.path(), &session, "input:r2").unwrap()["status"],
        "discarded"
    );
    assert!(protocol.cancelled());
    server.close().await;
}

/// ② 丢失回执后的重试幂等:已收尾的 turn 回答它自己的原结果。
///
/// 重试点名的是第一条 turn,而第二条 turn 已经跑完:若解析退回"最近的输入",
/// 就会停掉新 turn——日志批次数不动与第二条 turn 的终态都排除了这种实现。
#[tokio::test]
async fn a_named_terminal_turn_retry_returns_the_original_outcome() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(ScriptProtocol::texts(&["answer-1", "answer-2"]));
    let server = assemble(data_dir.path(), protocol.clone(), allow_all(), None);
    let session = create(&server).await;

    submit(&session, "r1", "question-1").wait().await;
    let first_turn = turn_of(data_dir.path(), &session, "r1");
    assert_eq!(
        submit(&session, "r2", "question-2").wait().await,
        json!({"status": "completed", "output": "answer-2"})
    );
    let committed = batches(data_dir.path(), &session).len();

    assert_eq!(
        session
            .cancel_turn(&first_turn, CancelOptions::default())
            .await
            .unwrap(),
        json!({"status": "completed", "output": "answer-1"})
    );
    assert_eq!(
        batches(data_dir.path(), &session).len(),
        committed,
        "重试不写记录"
    );
    assert_eq!(
        record(
            data_dir.path(),
            &session,
            &format!("turn:{}", turn_of(data_dir.path(), &session, "r2"))
        )
        .unwrap()["status"],
        "completed",
        "不波及之后的 turn"
    );
    assert_eq!(protocol.calls(), 2);
    server.close().await;
}

/// ③ 主 conversation 不拥有的 turn 不是取消目标:未知 id 与 child turn 同码。
///
/// 委派 child 的 turn 与主 turn 记在同一张 turn 表里、且它的 `requestId` 就是
/// 父输入的 requestId,所以只按 turn 表解析会把父输入当成目标。binding 才是
/// 归属判据:child、调查与未知 id 一样解析不出输入,都是既有的 409。
#[tokio::test]
async fn a_turn_the_main_conversation_does_not_own_is_not_a_target() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(PendingProtocol::new());
    let server = assemble(data_dir.path(), protocol.clone(), allow_all(), None);
    let session = create(&server).await;

    submit(&session, "r1", "question-1");
    protocol.wait_started().await;
    let main_turn = turn_of(data_dir.path(), &session, "r1");
    let committed = batches(data_dir.path(), &session).len();

    let unknown = session
        .cancel_turn(&Uuid::new_v4().to_string(), CancelOptions::default())
        .await;
    assert_eq!(
        (unknown.unwrap_err().code.as_str(), 409),
        ("nothing-to-cancel", 409)
    );
    assert_eq!(
        batches(data_dir.path(), &session).len(),
        committed,
        "失败不写任何记录"
    );
    assert_eq!(
        record(data_dir.path(), &session, &format!("turn:{main_turn}")).unwrap()["status"],
        "running",
        "目标仍开放"
    );
    server.close().await;

    // 真实委派 child turn:父 turn 与 child turn 的 requestId 都是 "r1"。
    let parent_gate = Arc::new(Latch::default());
    let child_gate = Arc::new(Latch::default());
    let child_started = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(json!({
                    "type": "result",
                    "text": "",
                    "stop": "tools",
                    "toolCalls": [{
                        "id": "call_0",
                        "name": "conversation_create",
                        "arguments": json!({"key": "a", "target": "probe", "material": "find it"}).to_string(),
                    }],
                })),
                gated(Arc::clone(&parent_gate), None, text_result("done")),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![gated(
                Arc::clone(&child_gate),
                Some(Arc::clone(&child_started)),
                text_result("never"),
            )]),
        ),
    ]);
    let delegated = assemble(data_dir.path(), router, allow_all(), delegation());
    let session = create(&delegated).await;
    submit(&session, "r1", "go");
    child_started.wait().await;

    let main_turn = turn_of(data_dir.path(), &session, "r1");
    let child_turn = {
        let ids = turn_ids(data_dir.path(), &session);
        ids.iter()
            .find(|turn| **turn != main_turn)
            .cloned()
            .expect("the child turn exists")
    };
    assert!(
        turn_ids(data_dir.path(), &session).contains(&child_turn),
        "child turn 也在 turn 表里"
    );
    // child 与主 turn 共享 requestId:按 turn 表解析就把父输入当目标。
    assert_eq!(
        record(data_dir.path(), &session, &format!("turn:{child_turn}")).unwrap()["requestId"],
        "r1"
    );
    let refused = session
        .cancel_turn(&child_turn, CancelOptions::default())
        .await;
    assert_eq!(refused.unwrap_err().code, "nothing-to-cancel");
    assert_eq!(
        record(data_dir.path(), &session, &format!("turn:{main_turn}")).unwrap()["status"],
        "running",
        "主 turn 不受影响"
    );
    assert!(
        record(data_dir.path(), &session, "stop").is_none(),
        "被拒绝的目标不落停止决定"
    );
    child_gate.open();
    parent_gate.open();
    delegated.close().await;
}

/// ④ 空闲 session 立即返回,且日志零新增。
#[tokio::test]
async fn an_idle_session_returns_at_once_and_writes_nothing() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(ScriptProtocol::texts(&["answer"]));
    let server = assemble(data_dir.path(), protocol.clone(), allow_all(), None);
    let session = create(&server).await;

    tokio::time::timeout(Duration::from_secs(2), session.when_idle())
        .await
        .expect("空闲立即返回")
        .unwrap();
    assert_eq!(
        batches(data_dir.path(), &session).len(),
        1,
        "空闲立即返回,日志零新增"
    );

    submit(&session, "r1", "question-1").wait().await;
    let committed = batches(data_dir.path(), &session).len();
    tokio::time::timeout(Duration::from_secs(2), session.when_idle())
        .await
        .expect("已收尾的会话也不挂起")
        .unwrap();
    assert_eq!(
        batches(data_dir.path(), &session).len(),
        committed,
        "已收尾的会话也不写记录"
    );
    server.close().await;
}

/// ⑤ 等待跟随在途取消走到它的结算,而不是停在决定落盘那一刻。
///
/// 停止批提交时驱动任务还在跑:provider 悬挂在流上,任务比停止批活得更久。
/// 等待因此必须等那次结算——若它只看到"停止决定已提交"就返回,或者在没有
/// 任务可等时反复重数,这里的超时都会暴露。
#[tokio::test]
async fn the_wait_follows_an_in_flight_cancel_to_its_settle() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(PendingProtocol::new());
    let server = assemble(data_dir.path(), protocol.clone(), allow_all(), None);
    let session = create(&server).await;

    submit(&session, "r1", "question-1");
    protocol.wait_started().await;
    let mut idle = tokio::spawn({
        let session = Arc::clone(&session);
        async move { session.when_idle().await }
    });
    assert_still_pending(&mut idle, "在途工作未结算前不返回").await;
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    tokio::time::timeout(Duration::from_secs(2), idle)
        .await
        .expect("取消收尾后不挂起")
        .unwrap()
        .unwrap();
    assert!(protocol.cancelled());
    let turn = turn_of(data_dir.path(), &session, "r1");
    assert_eq!(
        record(data_dir.path(), &session, &format!("turn:{turn}")).unwrap()["status"],
        "cancelled",
        "迟到结果没有改写停止决定"
    );
    server.close().await;
}

/// ⑥ 剩余事实背后没有任务时返回:blocked 检查点就是这种事实。
///
/// 驱动任务已经返回,而唤醒这条检查点是 `recover` 的职责;一个持续重数的等待
/// 会永远空转,这正是这里的超时要排除的形态。
#[tokio::test]
async fn the_wait_returns_when_remaining_facts_have_no_task() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(ScriptProtocol::texts(&["unused"]));
    let server = assemble(
        data_dir.path(),
        protocol.clone(),
        execute_access(Decision::Unknown),
        None,
    );
    let session = create(&server).await;

    assert_eq!(
        submit(&session, "r1", "question-1").wait().await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    let turn = turn_of(data_dir.path(), &session, "r1");
    assert_eq!(
        record(data_dir.path(), &session, &format!("turn:{turn}")).unwrap()["status"],
        "blocked",
        "blocked 仍是未收尾事实"
    );
    assert_eq!(protocol.calls(), 0);
    tokio::time::timeout(Duration::from_secs(2), session.when_idle())
        .await
        .expect("没有活动任务可等即返回,不重数到死循环")
        .unwrap();
    server.close().await;
}
