//! interactive 队列的期限回归:过期队首不建 turn,直接 discarded/`deadline`。
//!
//! 场景从真实接纳的持久前缀出发(`submit` 写入的 input 记录带 `acceptedAt` 与
//! `deadlineAt`),用可注入时钟把停机时间拨过队首期限,再经 `recover()` 走真实
//! 恢复路径。三个场景:
//!
//! 1. 过期前缀之后仍有有效项:前缀按原接纳顺序 discarded/`deadline`,有效项按
//!    原 `acceptedAt`/`deadlineAt` 晋升(提升不重算期限)。
//! 2. 队列全部过期:只提交丢弃批,不启动任何 turn,两条等待方都拿到 discarded。
//! 3. 更早的 blocked turn 仍挡住队列:挡住期间过期项不被处置;阻塞解除后队列
//!    才逐条判定,过期项丢弃、有效项按序启动。
//!
//! 过期项没有任何 turn、用户消息或模型调用。时钟是进程级单点,三个场景串行
//! 安装;所有等待都有界,卡死会表现为断言失败而不是测试挂起。

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, CancelOptions, Channel, Clock, Decision, Error, InteractiveChannel,
    ModelStream, Protocol, QueueChoice, ServerOptions, Session, Submission,
    define_interactive_channel, use_clock,
};
use tokio::sync::Notify;
use uuid::Uuid;

const START: &str = "2026-01-01T10:00:00.000Z";
const AT_10S: &str = "2026-01-01T10:00:10.000Z";
const AT_20S: &str = "2026-01-01T10:00:20.000Z";
const AT_65S: &str = "2026-01-01T10:01:05.000Z";
const AT_70S: &str = "2026-01-01T10:01:10.000Z";
const AT_2M: &str = "2026-01-01T10:02:00.000Z";
const TIMEOUT_MS: u64 = 60_000;

/// 时间来源必须串行换装,否则并发场景互相读到对方的时刻。
static CLOCK_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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

/// 除 execute 外一律放行:首条 turn 在派发前落 blocked 检查点。
fn unknown_execute() -> Authorize {
    Arc::new(|access: &Value| {
        if access["action"] == "execute" {
            Decision::Unknown
        } else {
            Decision::Allow
        }
    })
}

fn millis(instant: &str) -> i64 {
    DateTime::parse_from_rfc3339(instant)
        .unwrap()
        .with_timezone(&Utc)
        .timestamp_millis()
}

/// 可拨动的假时钟;interactive 不装唤醒,arm 只保留接口。
struct FakeClock {
    current: AtomicI64,
}

impl FakeClock {
    fn install() -> Arc<Self> {
        let fake = Arc::new(Self {
            current: AtomicI64::new(millis(START)),
        });
        let reads = Arc::clone(&fake);
        use_clock(Arc::new(Clock::new(
            move || reads.current.load(Ordering::SeqCst),
            |_delay, _wake| Box::new(|| {}) as Box<dyn Fn() + Send + Sync>,
        )));
        fake
    }

    fn at(&self, instant: &str) {
        self.current.store(millis(instant), Ordering::SeqCst);
    }
}

/// 挂起每次调用直到进程关闭的协议替身:让打头 turn 保持 running。
struct HeldProtocol {
    calls: AtomicUsize,
    requests: Mutex<Vec<Value>>,
    started: Notify,
    opened: std::sync::atomic::AtomicBool,
}

impl HeldProtocol {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            started: Notify::new(),
            opened: std::sync::atomic::AtomicBool::new(false),
        }
    }

    async fn wait_started(&self) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !self.opened.load(Ordering::SeqCst) {
                self.started.notified().await;
            }
        })
        .await
        .expect("首条调用没有开始");
    }
}

#[async_trait]
impl Protocol for HeldProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        self.opened.store(true, Ordering::SeqCst);
        self.started.notify_waiters();
        Ok(Box::pin(futures_util::stream::once(async move {
            std::future::pending::<Result<Value, Error>>().await
        })))
    }
}

/// 立即完成的协议替身,记录调用次数与请求正文。
struct AnswerProtocol {
    calls: AtomicUsize,
    requests: Mutex<Vec<Value>>,
    text: String,
}

impl AnswerProtocol {
    fn new(text: &str) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            text: text.to_owned(),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn payload(&self, index: usize) -> Vec<Value> {
        self.requests.lock().unwrap()[index]["payload"]["messages"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }
}

#[async_trait]
impl Protocol for AnswerProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        let text = self.text.clone();
        Ok(Box::pin(futures_util::stream::once(async move {
            Ok(json!({"type": "result", "text": text, "stop": "stop"}))
        })))
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-queue-expiry-{}", Uuid::new_v4()));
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

fn chat_channel() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        timeout_ms: Some(TIMEOUT_MS),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn interactive_server(
    data_dir: &Path,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
) -> AgentServer {
    let options = ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![chat_channel()],
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(), registered_tools: Vec::new(),
    };
    AgentServer::create(options).unwrap()
}

async fn create(server: &AgentServer) -> Arc<Session> {
    server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

async fn reopen(server: &AgentServer, session_id: &str) -> Arc<Session> {
    server
        .create_session("chat", session_id, principal(), None)
        .await
        .unwrap()
}

async fn submit(session: &Arc<Session>, request_id: &str, content: &str) -> Arc<Submission> {
    session.submit(request_id, content).unwrap()
}

/// 所有终态等待都有界:实现若漏掉丢弃/提升,失败是断言而不是挂死。
async fn bounded(wait: impl Future<Output = Value>) -> Value {
    tokio::time::timeout(Duration::from_secs(2), wait)
        .await
        .expect("终态没有在界限内发布")
}

/// 停稳也加界:关闭要等驱动任务结算,漏掉协作取消时同样以断言失败。
async fn close(server: AgentServer) {
    tokio::time::timeout(Duration::from_secs(2), server.close())
        .await
        .expect("关闭没有在界限内停稳");
}

/// 读回 JSONL 日志里的全部变更,按写入顺序。
fn changes(data_dir: &Path, session: &Session) -> Vec<Value> {
    let path = data_dir
        .join("chat")
        .join(format!("{}.jsonl", session.session_id()));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .flat_map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            row["changes"].as_array().cloned().unwrap_or_default()
        })
        .collect()
}

fn values(changes: &[Value], id: &str) -> Vec<Value> {
    changes
        .iter()
        .filter(|change| change["id"] == id)
        .map(|change| change["value"].clone())
        .collect()
}

fn statuses(changes: &[Value], id: &str) -> Vec<String> {
    values(changes, id)
        .iter()
        .map(|value| value["status"].as_str().unwrap_or_default().to_owned())
        .collect()
}

fn turns(changes: &[Value], request_id: &str) -> Vec<Value> {
    changes
        .iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("turn:")
        })
        .map(|change| change["value"].clone())
        .filter(|value| value["requestId"] == request_id)
        .collect()
}

fn messages(changes: &[Value]) -> Vec<Value> {
    changes
        .iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("message:")
        })
        .map(|change| change["value"].clone())
        .collect()
}

fn texts(payload: &[Value]) -> Vec<String> {
    payload
        .iter()
        .filter_map(|message| message["content"].as_str().map(str::to_owned))
        .collect()
}

/// 过期项只留投递记录:没有 turn、没有用户消息,原因写在记录上。
fn assert_discarded_without_turn(log: &[Value], request_id: &str, content: &str) {
    assert_eq!(
        statuses(log, &format!("input:{request_id}")),
        ["queued", "discarded"],
        "{request_id} 应只经历 queued → discarded"
    );
    let record = values(log, &format!("input:{request_id}")).pop().unwrap();
    assert_eq!(record["code"], "deadline");
    assert!(
        record.get("turnId").is_none(),
        "过期项没有 turn 绑定: {record}"
    );
    assert!(turns(log, request_id).is_empty(), "过期项不创建 turn");
    assert!(
        !messages(log)
            .iter()
            .any(|message| message["content"] == content),
        "过期项不追加用户消息"
    );
}

// ---- ① 过期前缀之后的有效项按原期限启动 -------------------------------

#[tokio::test]
async fn an_expired_head_is_discarded_and_the_next_input_keeps_its_original_deadline() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let held = Arc::new(HeldProtocol::new());
    let server = interactive_server(data_dir.path(), held.clone(), allow_all());
    let session = create(&server).await;
    let session_id = session.session_id().to_owned();

    let first = submit(&session, "r1", "q1").await;
    held.wait_started().await;
    let _second = submit(&session, "r2", "q2").await;
    clock.at(AT_10S);
    let _third = submit(&session, "r3", "q3").await;
    clock.at(AT_20S);
    let _fourth = submit(&session, "r4", "q4").await;
    assert_eq!(
        session
            .cancel(CancelOptions {
                queue: Some(QueueChoice::Preserve),
                ..Default::default()
            })
            .await
            .unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(bounded(first.wait()).await, json!({"status": "cancelled"}));
    // 停止后的提升把 r2 变成 running turn;停机发生在它派发之后。
    close(server).await;

    // 停机跨过 r3 的期限(10:01:10)但不跨过 r4 的(10:01:20)。
    clock.at(AT_70S);
    let answer = Arc::new(AnswerProtocol::new("reply-4"));
    let reopened = interactive_server(data_dir.path(), answer.clone(), allow_all());
    let restored = reopen(&reopened, &session_id).await;
    assert_eq!(
        restored.view().unwrap()["status"],
        "running",
        "崩溃前提升的 r2 仍持有开放 turn"
    );
    assert!(restored.recover().unwrap());

    let interrupted = submit(&restored, "r2", "q2").await;
    assert_eq!(
        bounded(interrupted.wait()).await,
        json!({"status": "failed", "code": "deadline"}),
        "收尾段先判原期限:r2 的期限(10:01:00)在恢复前已到,沿期限路径收尾"
    );
    let dropped = submit(&restored, "r3", "q3").await;
    assert_eq!(
        bounded(dropped.wait()).await,
        json!({"status": "discarded", "code": "deadline"})
    );
    let kept = submit(&restored, "r4", "q4").await;
    assert_eq!(
        bounded(kept.wait()).await,
        json!({"status": "completed", "output": "reply-4"})
    );

    let log = changes(data_dir.path(), &restored);
    assert_discarded_without_turn(&log, "r3", "q3");
    let admitted = values(&log, "input:r4").pop().unwrap();
    assert_eq!(admitted["status"], "accepted");
    assert_eq!(admitted["acceptedAt"], AT_20S, "提升不重写接纳时刻");
    assert_eq!(
        admitted["deadlineAt"], "2026-01-01T10:01:20.000Z",
        "提升不重算期限"
    );
    assert_eq!(
        turns(&log, "r4").last().unwrap()["status"],
        "completed",
        "有效后项按 FIFO 跑完自己的 turn"
    );
    assert_eq!(answer.calls(), 1, "恢复后只有 r4 发起模型调用");
    let payload = answer.payload(0);
    assert!(texts(&payload).iter().any(|text| text == "q4"));
    assert!(
        !texts(&payload).iter().any(|text| text == "q3"),
        "过期项不进入模型上下文"
    );
    close(reopened).await;
}

// ---- ② 队列全部过期:只提交丢弃批,不启动任何 turn --------------------

#[tokio::test]
async fn a_queue_of_only_expired_inputs_finishes_every_waiter_without_a_turn() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let held = Arc::new(HeldProtocol::new());
    let server = interactive_server(data_dir.path(), held.clone(), allow_all());
    let session = create(&server).await;
    let session_id = session.session_id().to_owned();

    let first = submit(&session, "r1", "q1").await;
    held.wait_started().await;
    let _second = submit(&session, "r2", "q2").await;
    assert_eq!(
        session
            .cancel(CancelOptions {
                queue: Some(QueueChoice::Preserve),
                ..Default::default()
            })
            .await
            .unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(bounded(first.wait()).await, json!({"status": "cancelled"}));
    let _third = submit(&session, "r3", "q3").await;
    let _fourth = submit(&session, "r4", "q4").await;
    close(server).await;

    // 停机跨过整个队列的期限。
    clock.at(AT_2M);
    let answer = Arc::new(AnswerProtocol::new("never"));
    let reopened = interactive_server(data_dir.path(), answer.clone(), allow_all());
    let restored = reopen(&reopened, &session_id).await;
    assert!(restored.recover().unwrap());

    let interrupted = submit(&restored, "r2", "q2").await;
    assert_eq!(
        bounded(interrupted.wait()).await,
        json!({"status": "failed", "code": "deadline"}),
        "收尾段先判原期限:r2 的期限在恢复前已到,沿期限路径收尾"
    );
    for (request_id, content) in [("r3", "q3"), ("r4", "q4")] {
        let dropped = submit(&restored, request_id, content).await;
        assert_eq!(
            bounded(dropped.wait()).await,
            json!({"status": "discarded", "code": "deadline"}),
            "{request_id} 的等待方拿到 discarded"
        );
    }

    let log = changes(data_dir.path(), &restored);
    assert_discarded_without_turn(&log, "r3", "q3");
    assert_discarded_without_turn(&log, "r4", "q4");
    assert_eq!(answer.calls(), 0, "全过期时没有任何新 turn 被启动");
    assert_eq!(
        restored.view().unwrap()["status"],
        "failed",
        "队列清空后回到最近 turn 的终态"
    );
    close(reopened).await;
}

// ---- ③ 更早的 blocked turn 仍挡住队列,不越位处置 ---------------------

#[tokio::test]
async fn a_blocked_head_holds_the_queue_before_the_expired_prefix_is_settled() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let answer = Arc::new(AnswerProtocol::new("reply-3"));
    let server = interactive_server(data_dir.path(), answer.clone(), unknown_execute());
    let session = create(&server).await;
    let session_id = session.session_id().to_owned();

    let blocked = submit(&session, "r1", "q1").await;
    assert_eq!(
        bounded(blocked.wait()).await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    let _second = submit(&session, "r2", "q2").await;
    clock.at(AT_10S);
    let _third = submit(&session, "r3", "q3").await;
    close(server).await;

    // 停机跨过 r2 的期限(10:01:00)但不跨过 r3 的(10:01:10)。
    clock.at(AT_65S);
    let reopened = interactive_server(data_dir.path(), answer.clone(), allow_all());
    let restored = reopen(&reopened, &session_id).await;
    assert_eq!(
        restored.recover().unwrap(),
        false,
        "更早的 blocked turn 挡住队列时,提升不越过它"
    );
    let log = changes(data_dir.path(), &restored);
    assert_eq!(
        statuses(&log, "input:r2"),
        ["queued"],
        "被挡住期间过期项不被提前处置"
    );
    assert!(turns(&log, "r2").is_empty());
    assert!(turns(&log, "r3").is_empty());
    assert_eq!(answer.calls(), 0, "挡住期间不启动任何 turn");

    // 解除阻塞之后,队列才逐条判定:过期前缀丢弃,有效项按原时刻启动。
    assert_eq!(
        restored
            .cancel(CancelOptions {
                queue: Some(QueueChoice::Preserve),
                ..Default::default()
            })
            .await
            .unwrap(),
        json!({"status": "cancelled"})
    );
    let dropped = submit(&restored, "r2", "q2").await;
    assert_eq!(
        bounded(dropped.wait()).await,
        json!({"status": "discarded", "code": "deadline"})
    );
    let kept = submit(&restored, "r3", "q3").await;
    assert_eq!(
        bounded(kept.wait()).await,
        json!({"status": "completed", "output": "reply-3"})
    );

    let log = changes(data_dir.path(), &restored);
    assert_discarded_without_turn(&log, "r2", "q2");
    let admitted = values(&log, "input:r3").pop().unwrap();
    assert_eq!(admitted["acceptedAt"], AT_10S);
    assert_eq!(admitted["deadlineAt"], "2026-01-01T10:01:10.000Z");
    assert_eq!(answer.calls(), 1);
    close(reopened).await;
}
