//! S2-a:取消的两个正交参数与"保留队列"这一可恢复的持久意图。
//!
//! 停止批被**参数化**而不是被替换:`scope` 决定未来触发是否随当前轮结束,
//! `queue` 决定排队输入的去向。用例断言的是**已提交事实**——停止记录里写着
//! 的选择、活过这次停止的队列、自己启动起来的队首,以及崩溃后读到同一个选择
//! 的恢复——因为重启与收尾路径真正看到的就是这些。
//!
//! 六场景对齐 `python/tests/test_s2.py` 的同名用例。语言差异:①Rust 的取消
//! 参数是 `CancelOptions` 结构体(两个 `Option` 枚举字段 + `Default`),未知取值
//! 在类型上不可表达,因此没有 Python 那两向 `invalid-input` 场景;②Rust 的取消
//! 在等待点**丢弃流**(`core/execution.rs::dispatch` 的 `tokio::select!`),所以
//! "provider 吞掉取消并交出迟到结果"这条 Python 路径在这里不可达——被停的那次
//! attempt 只留 `pending`,由 `record_stop_unknown` 写账,场景②断言的就是它;
//! ③时间来源经 crate 根 `use_clock` 注入,loop 场景串行安装假时钟。

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, CancelScope, Channel, Clock, Decision, Error,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, QueueChoice, ResolveCredential,
    ServerOptions, Session, Submission, WorkflowConfiguration, WorkflowContext,
    define_interactive_channel, define_loop_channel, use_clock,
};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use uuid::Uuid;

const START: &str = "2026-01-01T10:00:00.000Z";
const START_MS: i64 = 1_767_261_600_000;
const HOUR_MS: i64 = 3_600_000;
const AT_11: &str = "2026-01-01T11:00:00.000Z";
const AT_13: &str = "2026-01-01T13:00:00.000Z";

/// 时间来源必须串行换装,否则并发用例互相读到对方的时刻。
static CLOCK_LOCK: AsyncMutex<()> = AsyncMutex::const_new(());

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

fn secret() -> ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
}

fn allow_all() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

/// 可切换的授权回调:标志置位后拒绝给定动作,其余一律放行。
///
/// 先放行再拒绝,是为了让"键已存在"与"当前无权"同时成立——那才是幂等短路与
/// 授权顺序唯一可分辨的状态。拒绝一个动作比只放行一个动作更贴切:创建 session、
/// 执行轮次这些前置路径仍按原样放行,被拒的只有控制面。
fn switchable_deny(action_to_deny: &'static str, deny: Arc<AtomicBool>) -> Authorize {
    Arc::new(move |access: &Value| {
        if access["action"] == action_to_deny && deny.load(Ordering::SeqCst) {
            Decision::Deny
        } else {
            Decision::Allow
        }
    })
}

fn text_result(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

fn millis(instant: &str) -> i64 {
    DateTime::parse_from_rfc3339(instant)
        .unwrap()
        .with_timezone(&Utc)
        .timestamp_millis()
}

fn stamp(milliseconds: i64) -> String {
    DateTime::from_timestamp_millis(milliseconds)
        .unwrap()
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

// ---- 协议替身 -----------------------------------------------------------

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

    async fn wait_started(&self) {
        tokio::time::timeout(Duration::from_secs(2), self.wait())
            .await
            .expect("调用未在期限内开始");
    }
}

/// 一次被闩住的调用交出什么结果。
#[derive(Clone, Copy)]
enum Outcome {
    Text(&'static str),
    /// 协议层失败:输入按该 code 失败,不是停止。
    Fail(&'static str),
}

/// 一次被闩住的调用:开工宣告、放行闩与结果。
struct Hold {
    started: Latch,
    release: Latch,
    outcome: Outcome,
}

impl Hold {
    fn text(text: &'static str) -> Arc<Self> {
        Arc::new(Self {
            started: Latch::default(),
            release: Latch::default(),
            outcome: Outcome::Text(text),
        })
    }

    fn failing(code: &'static str) -> Arc<Self> {
        Arc::new(Self {
            started: Latch::default(),
            release: Latch::default(),
            outcome: Outcome::Fail(code),
        })
    }

    async fn wait_started(&self) {
        self.started.wait_started().await;
    }
}

/// 按步骤作答的协议替身:每步要么立即出结果,要么等闩锁放行。
struct ScriptProtocol {
    calls: AtomicUsize,
    steps: Mutex<VecDeque<Step>>,
}

enum Step {
    Answer(&'static str),
    Hold(Arc<Hold>),
}

impl ScriptProtocol {
    fn new(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            steps: Mutex::new(steps.into()),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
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
            .unwrap_or(Step::Answer("exhausted"));
        match step {
            Step::Answer(text) => Ok(Box::pin(futures_util::stream::once(async move {
                Ok(text_result(text))
            }))),
            Step::Hold(hold) => Ok(Box::pin(futures_util::stream::once(async move {
                hold.started.open();
                hold.release.wait().await;
                match hold.outcome {
                    Outcome::Text(text) => Ok(text_result(text)),
                    Outcome::Fail(code) => Err(Error::new(code, 500)),
                }
            }))),
        }
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-s2-{}", Uuid::new_v4()));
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

// ---- 装配与日志读取 -----------------------------------------------------

fn interactive_channel() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn assemble(data_dir: &Path, channel: Channel, protocol: Arc<dyn Protocol>) -> AgentServer {
    assemble_with(data_dir, channel, protocol, allow_all())
}

/// 同一装配,换成指定的授权回调。
fn assemble_with(
    data_dir: &Path,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

async fn open(server: &AgentServer, channel: &str, session_id: &str) -> Arc<Session> {
    server
        .create_session(channel, session_id, principal(), None)
        .await
        .unwrap()
}

fn submit(session: &Arc<Session>, request_id: &str, content: &str) -> Arc<Submission> {
    session.submit(request_id, content).unwrap()
}

/// 全部批次,每批一个变更列表(写入顺序)。
fn batches(data_dir: &Path, channel: &str, session: &Session) -> Vec<Vec<Value>> {
    let path = data_dir
        .join(channel)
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

/// 全部变更(跨批次,按写入顺序)。
fn changes(data_dir: &Path, channel: &str, session: &Session) -> Vec<Value> {
    batches(data_dir, channel, session)
        .into_iter()
        .flatten()
        .collect()
}

/// 一个变更 id 的全部已提交取值(按写入顺序)。
fn values(data_dir: &Path, channel: &str, session: &Session, id: &str) -> Vec<Value> {
    changes(data_dir, channel, session)
        .into_iter()
        .filter(|change| change["id"].as_str() == Some(id))
        .map(|change| change["value"].clone())
        .collect()
}

/// 一个变更 id 的最新提交值。
fn record(data_dir: &Path, channel: &str, session: &Session, id: &str) -> Option<Value> {
    values(data_dir, channel, session, id).pop()
}

/// 携带停止决定的那唯一一批。
fn stop_batch(data_dir: &Path, channel: &str, session: &Session) -> Vec<Value> {
    let mut batches: Vec<Vec<Value>> = batches(data_dir, channel, session)
        .into_iter()
        .filter(|batch| batch.iter().any(|change| change["id"] == "stop"))
        .collect();
    assert_eq!(batches.len(), 1, "一次取消只有一批停止批");
    batches.remove(0)
}

/// 一条已纳入输入绑定的 turn id。
fn turn_of(data_dir: &Path, channel: &str, session: &Session, request_id: &str) -> String {
    record(data_dir, channel, session, &format!("input:{request_id}"))
        .and_then(|record| record["turnId"].as_str().map(str::to_owned))
        .expect("an included input is bound to a turn")
}

/// 每条 attempt 键上写过哪些状态(按提交顺序);终态的 code 优先于 status。
fn attempt_history(
    data_dir: &Path,
    channel: &str,
    session: &Session,
) -> BTreeMap<String, Vec<String>> {
    let mut history: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for change in changes(data_dir, channel, session) {
        let id = change["id"].as_str().unwrap_or_default();
        if !id.starts_with("attempt:") {
            continue;
        }
        let value = &change["value"];
        let written = value["error"]["code"]
            .as_str()
            .or_else(|| value["status"].as_str())
            .unwrap_or_default()
            .to_owned();
        history.entry(id.to_owned()).or_default().push(written);
    }
    history
}

// ---- ① 保留队列:意图持久,保留的输入不被任何收尾路径丢弃 ------------

/// `queue=preserve` 立刻生效,并写在停止决定里。
///
/// 停止批的断言落在**写下的批次**上而不只是结果:一个"先丢弃再重新接纳"的
/// 实现在 `wait()` 上看起来可能一样,只有日志分得开。随后被放弃的 attempt 由
/// `record_stop_unknown` 写账,而排队输入既没有被停止批丢弃、也没有被那次收尾
/// 丢弃,并且被自己启动起来跑完整个 turn。
#[tokio::test]
async fn preserve_keeps_queued_inputs_and_a_late_result_cannot_win() {
    let data_dir = TempDir::new();
    let held = Hold::text("answer");
    let protocol = ScriptProtocol::new(vec![Step::Hold(Arc::clone(&held)), Step::Answer("answer")]);
    let server = assemble(
        data_dir.path(),
        interactive_channel(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
    );
    let session = open(&server, "chat", &Uuid::new_v4().to_string()).await;

    let first = submit(&session, "r1", "question-1");
    held.wait_started().await;
    let second = submit(&session, "r2", "question-2");

    let options = CancelOptions {
        scope: Some(CancelScope::CurrentTurn),
        queue: Some(QueueChoice::Preserve),
        ..Default::default()
    };
    assert_eq!(
        session.cancel(options).await.unwrap(),
        json!({"status": "cancelled"})
    );

    let batch = stop_batch(data_dir.path(), "chat", &session);
    let ids: Vec<&str> = batch
        .iter()
        .map(|change| change["id"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(
        batch.iter().find(|change| change["id"] == "stop").unwrap()["value"]["queue"],
        "preserve",
        "选择随停止决定一同持久化"
    );
    assert!(
        !ids.contains(&"input:r2"),
        "保留的排队输入不进停止批: {ids:?}"
    );

    assert_eq!(first.wait().await, json!({"status": "cancelled"}));
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), second.wait())
            .await
            .expect("保留的队首没有在停止收尾之后启动"),
        json!({"status": "completed", "output": "answer"}),
        "保留的队首由停止收尾之后的提升启动"
    );
    let turn = turn_of(data_dir.path(), "chat", &session, "r1");
    assert_eq!(
        record(data_dir.path(), "chat", &session, &format!("turn:{turn}")).unwrap()["status"],
        "cancelled",
        "被丢弃的流不会送来迟到结果,停止决定保持原样"
    );
    let dropped: Vec<Value> = values(data_dir.path(), "chat", &session, "input:r2")
        .into_iter()
        .filter(|value| value["status"] == "discarded")
        .collect();
    assert!(dropped.is_empty(), "任何收尾路径都不得丢弃已要求保留的输入");
    assert_eq!(protocol.calls(), 2, "保留的输入经第二次模型调用跑完");
    server.close().await;
}

// ---- ② 保留的队首在停止返回后自己启动,被放弃的 attempt 被写账 --------

/// 提升由停止收尾自己完成,而写账只可能落在被放弃的那一条上。
///
/// provider 在闩锁上等不到放行:取消一到,流被丢弃,这次 attempt 只留 `pending`。
/// 停止返回前必须有人把它记为 `stop-unknown`,而 `queue=preserve` 留下的队首
/// 必须在同一次返回内已经启动——断言落在 attempt 的状态历史上,而不只是"最终
/// 有结果"。
#[tokio::test]
async fn the_preserved_head_starts_after_the_stop_returns() {
    let data_dir = TempDir::new();
    let held = Hold::text("never");
    let protocol = ScriptProtocol::new(vec![Step::Hold(Arc::clone(&held)), Step::Answer("answer")]);
    let server = assemble(
        data_dir.path(),
        interactive_channel(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
    );
    let session = open(&server, "chat", &Uuid::new_v4().to_string()).await;

    let first = submit(&session, "r1", "question-1");
    held.wait_started().await;
    let second = submit(&session, "r2", "question-2");

    let options = CancelOptions {
        queue: Some(QueueChoice::Preserve),
        ..Default::default()
    };
    assert_eq!(
        session.cancel(options).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), second.wait())
            .await
            .expect("保留下来的队首没有启动"),
        json!({"status": "completed", "output": "answer"})
    );
    assert_eq!(first.wait().await, json!({"status": "cancelled"}));

    let history = attempt_history(data_dir.path(), "chat", &session);
    let written_off: Vec<&String> = history
        .iter()
        .filter(|(_, statuses)| statuses.iter().any(|status| status == "stop-unknown"))
        .map(|(key, _)| key)
        .collect();
    assert_eq!(
        written_off.len(),
        1,
        "被放弃的那次调用必须写为 stop-unknown: {history:?}"
    );
    assert_eq!(
        history[written_off[0]],
        vec!["pending".to_owned(), "stop-unknown".to_owned()],
        "写账的是它自己的 pending 前身"
    );
    assert_eq!(protocol.calls(), 2, "保留的输入经第二次模型调用跑完");
    assert!(
        record(data_dir.path(), "chat", &session, "input:r2")
            .unwrap()
            .get("turnId")
            .is_some(),
        "保留的输入真的被纳入了自己的 turn"
    );
    server.close().await;
}

// ---- ③ 恢复按持久化的选择处置队列,不重新按缺省丢弃 --------------------

/// 两条崩溃形态按决定自己的选择收尾,而纯业务失败仍按缺省丢弃。
///
/// 停止决定与仍 `running` 的 turn 一起落盘(崩溃在驱动任务收尾之前):这个 turn
/// 之后经 `close_turn` 以 cancelled 结束,而它必须读决定里的 `queue` 而不是
/// 缺省。另一种形态是停止决定与 cancelled 终态同批落盘、只剩队列(崩溃在提升
/// 之前):`recover` 之后由提升接手。两种形态里被保留的输入都不得被丢弃。
///
/// 反方向是同一个判据的另一半:豁免以"这次终态**确实**由停止决定引起"为前提,
/// 所以日志里留着一条 `preserve` 决定、而收尾来自一次与它无关的业务失败时,队列
/// 必须照旧丢弃——否则一条早已用过的决定会永久豁免之后的所有失败。
#[tokio::test]
async fn recovery_disposes_the_queue_by_the_persisted_choice() {
    // 形态一:停止已落盘但 turn 仍 running,收尾走 close_turn。
    let data_dir = TempDir::new();
    let running = Uuid::new_v4().to_string();
    write_prefix(data_dir.path(), &running, "running");
    let server = assemble(
        data_dir.path(),
        interactive_channel(),
        ScriptProtocol::new(vec![Step::Answer("fresh")]) as Arc<dyn Protocol>,
    );
    let session = open(&server, "chat", &running).await;
    assert!(session.recover().unwrap());
    let queued = submit(&session, "r2", "question-2");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), queued.wait())
            .await
            .expect("恢复没有推进保留下来的队首"),
        json!({"status": "completed", "output": "fresh"}),
        "保留下来的排队输入在恢复后启动"
    );
    let dropped: Vec<Value> = values(data_dir.path(), "chat", &session, "input:r2")
        .into_iter()
        .filter(|value| value["status"] == "discarded")
        .collect();
    assert!(dropped.is_empty(), "收尾不得按缺省丢弃已要求保留的输入");
    server.close().await;

    // 形态二:停止决定与 cancelled 终态同批,只剩队列;恢复即提升队首。
    let data_dir = TempDir::new();
    let cancelled = Uuid::new_v4().to_string();
    write_prefix(data_dir.path(), &cancelled, "cancelled");
    let server = assemble(
        data_dir.path(),
        interactive_channel(),
        ScriptProtocol::new(vec![Step::Answer("resumed")]) as Arc<dyn Protocol>,
    );
    let session = open(&server, "chat", &cancelled).await;
    assert!(session.recover().unwrap(), "崩溃在提升之前:恢复推进队首");
    let queued = submit(&session, "r2", "question-2");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), queued.wait())
            .await
            .expect("恢复没有推进保留下来的队首"),
        json!({"status": "completed", "output": "resumed"})
    );
    server.close().await;

    // 反方向:一条 `preserve` 决定点名 r1,随后的失败与它无关。
    let data_dir = TempDir::new();
    let stopped_call = Hold::text("unused");
    let failing_call = Hold::failing("model-error");
    let protocol = ScriptProtocol::new(vec![
        Step::Hold(Arc::clone(&stopped_call)),
        Step::Hold(Arc::clone(&failing_call)),
    ]);
    let server = assemble(
        data_dir.path(),
        interactive_channel(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
    );
    let session = open(&server, "chat", &Uuid::new_v4().to_string()).await;
    let first = submit(&session, "r1", "question-1");
    stopped_call.wait_started().await;
    let options = CancelOptions {
        queue: Some(QueueChoice::Preserve),
        ..Default::default()
    };
    assert_eq!(
        session.cancel(options).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(first.wait().await, json!({"status": "cancelled"}));
    let failing = submit(&session, "r2", "question-2");
    failing_call.wait_started().await;
    let waiting = submit(&session, "r3", "question-3");
    failing_call.release.open();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), failing.wait())
            .await
            .expect("失败没有收尾"),
        json!({"status": "failed", "code": "model-error", "retryable": false})
    );
    assert_eq!(
        waiting.wait().await,
        json!({"status": "discarded", "code": "model-error"}),
        "业务失败仍按缺省丢弃队列,不读旧的 preserve 决定"
    );
    assert_eq!(
        record(data_dir.path(), "chat", &session, "stop").unwrap()["queue"],
        "preserve",
        "决定本身没有被改写——被改写的是它的适用范围"
    );
    server.close().await;
}

/// 崩溃在一次停止批之后留下的日志前缀。
///
/// 停止决定要求保留队列;排队输入没有 turn,第一条输入保持把它纳入的投递态,
/// 与真实的停止批写下的形态一致。`turn_status` 区分两种崩溃点:turn 仍
/// `running`(驱动任务的收尾还没落盘)或已 cancelled。
fn write_prefix(data_dir: &Path, session_id: &str, turn_status: &str) {
    let at = "2026-01-01T00:00:00.000Z";
    let batches = [
        vec![json!({"id": "session", "value": {
            "sessionId": session_id, "channel": "chat", "kind": "interactive",
            "owner": principal(), "createdAt": at}})],
        vec![
            json!({"id": "conversation:main", "value": {"conversationId": "c1", "messageCount": 1}}),
            json!({"id": "message:c1:0", "value": {"index": 0, "role": "system",
                   "content": "Chat briefly."}}),
        ],
        vec![
            json!({"id": "input:r1", "value": {"requestId": "r1", "content": "q1",
               "status": "accepted", "admittedSeq": 1, "turnId": "t1"}}),
        ],
        vec![
            json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1",
               "status": turn_status, "startedAt": at}}),
        ],
        vec![
            json!({"id": "input:r2", "value": {"requestId": "r2", "content": "q2",
               "status": "queued", "admittedSeq": 2}}),
        ],
        vec![
            json!({"id": "stop", "value": {"status": "cancelled", "requestId": "r1",
               "requestedAt": at, "queue": "preserve"}}),
        ],
    ];
    write_batches(data_dir, session_id, &batches);
}

/// 崩溃在"队首已被提升成新 turn、但尚未派发"那一刻留下的日志前缀。
///
/// 停止决定点名 `r1` 并要求保留队列;它之后的批次把 `r2` 提升成自己的
/// `running` turn(输入绑定 + 用户消息 + 计数递增),而崩溃发生在那个 turn 被
/// 派发之前——所以没有 attempt 记录,`r3` 仍排在它后面。恢复要收尾的正是这条
/// 从没派发过的 turn,而点名 `r1` 的决定仍在生效。
fn write_crash_after_promotion(data_dir: &Path, session_id: &str) {
    let at = "2026-01-01T00:00:00.000Z";
    let conversation = json!({"conversationId": "c1", "messageCount": 1});
    let batches = [
        vec![json!({"id": "session", "value": {
            "sessionId": session_id, "channel": "chat", "kind": "interactive",
            "owner": principal(), "createdAt": at}})],
        vec![
            json!({"id": "conversation:main", "value": conversation.clone()}),
            json!({"id": "message:c1:0", "value": {"index": 0, "role": "system",
                   "content": "Chat briefly."}}),
        ],
        vec![
            json!({"id": "input:r1", "value": {"requestId": "r1", "content": "q1",
               "status": "accepted", "admittedSeq": 1, "turnId": "t1"}}),
            json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1",
               "status": "running", "startedAt": at}}),
            json!({"id": "message:c1:1", "value": {"index": 1, "role": "user",
                   "content": "q1", "turnId": "t1"}}),
            json!({"id": "conversation:main", "value": {"conversationId": "c1", "messageCount": 2}}),
        ],
        vec![
            json!({"id": "input:r2", "value": {"requestId": "r2", "content": "q2",
               "status": "queued", "admittedSeq": 2}}),
            json!({"id": "input:r3", "value": {"requestId": "r3", "content": "q3",
               "status": "queued", "admittedSeq": 3}}),
        ],
        vec![
            json!({"id": "stop", "value": {"status": "cancelled", "requestId": "r1",
               "requestedAt": at, "queue": "preserve"}}),
            json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1",
               "status": "cancelled", "startedAt": at, "endedAt": at}}),
        ],
        vec![
            json!({"id": "input:r2", "value": {"requestId": "r2", "content": "q2",
               "status": "accepted", "admittedSeq": 2, "turnId": "t2"}}),
            json!({"id": "turn:t2", "value": {"turnId": "t2", "requestId": "r2",
               "status": "running", "startedAt": at}}),
            json!({"id": "message:c1:2", "value": {"index": 2, "role": "user",
                   "content": "q2", "turnId": "t2"}}),
            json!({"id": "conversation:main", "value": {"conversationId": "c1", "messageCount": 3}}),
        ],
    ];
    write_batches(data_dir, session_id, &batches);
}

/// 写入当前 S3 形状的崩溃前缀:创建时 session/前缀/root 同批,以后每业务批带 node/head。
fn write_batches(data_dir: &Path, session_id: &str, batches: &[Vec<Value>]) {
    let path = data_dir.join("chat").join(format!("{session_id}.jsonl"));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut creation = batches[0].clone();
    creation.extend_from_slice(&batches[1]);
    let text: String = std::iter::once(&creation)
        .chain(batches[2..].iter())
        .enumerate()
        .map(|(index, business)| {
            let seq = index + 1;
            let node = format!("n{seq}");
            let parent = (index > 0).then(|| format!("n{index}"));
            let mut changes = business.clone();
            for change in &mut changes {
                if change["id"].as_str().is_some_and(|id| id.starts_with("input:")) {
                    change["value"]["branchId"] = json!("b1");
                }
            }
            changes.extend([
                json!({"id": format!("node:{node}"), "value": {"nodeId": node, "parent": parent, "seq": seq, "depth": seq}}),
                json!({"id": "branch:b1", "value": {"branchId": "b1", "head": node, "baseHead": "n1", "createdSeq": 1}}),
                json!({"id": "current", "value": {"branchId": "b1", "head": node}}),
            ]);
            if index == 0 {
                changes.push(json!({"id": "point:p1", "value": {"pointId": "p1", "nodeId": node, "kind": "interactive-start"}}));
            }
            serde_json::to_string(&json!({
                "version": 1, "seq": seq, "changes": changes,
            }))
            .unwrap()
                + "\n"
        })
        .collect();
    std::fs::write(path, text).unwrap();
}

/// 崩溃落在"提升之后、派发之前":恢复收尾的 turn 不是决定点名的那条。
///
/// 停止决定点名 `r1` 并要求保留队列,随后 `r2` 被提升成自己的 `running` turn
/// 但从未派发,`r3` 仍排队。恢复必须在**同一批**里以 `result-unknown` 收尾这条
/// 被提升的 turn(既有分类,不改),同时让 `r3` 留在队列里随后的提升跑完:
/// 结局是崩溃丢掉的、没人判过这个 turn,所以仍有效的 `preserve` 决定继续管辖
/// 它——即使决定点名的是崩溃前已经收尾的另一条输入。按缺省丢弃 `r3` 会让一份
/// 已持久化的保留意图在重启路径上失效。
#[tokio::test]
async fn a_crash_before_dispatch_keeps_the_preserved_queue() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    write_crash_after_promotion(data_dir.path(), &session_id);
    let server = assemble(
        data_dir.path(),
        interactive_channel(),
        ScriptProtocol::new(vec![Step::Answer("resumed")]) as Arc<dyn Protocol>,
    );
    let session = open(&server, "chat", &session_id).await;
    assert!(session.recover().unwrap(), "崩溃在派发之前:恢复收尾该 turn");
    let interrupted = submit(&session, "r2", "q2");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), interrupted.wait())
            .await
            .expect("崩溃收尾没有发布结果"),
        json!({"status": "failed", "code": "result-unknown"}),
        "从未派发的晋升 turn 仍按既有分类收尾"
    );
    // 先读日志再等句柄:按缺省丢弃的实现在这里少了 r3 的接纳记录,读起来是
    // "哪条事实没写上",而不是一个等待超时。
    let kept = submit(&session, "r3", "q3");
    assert!(
        values(data_dir.path(), "chat", &session, "input:r3")
            .iter()
            .all(|value| value["status"] != "discarded"),
        "崩溃收尾不得按缺省丢弃已要求保留的输入"
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), kept.wait())
            .await
            .expect("恢复没有推进被保留的排队输入"),
        json!({"status": "completed", "output": "resumed"}),
        "被保留的 r3 随后跑完自己的 turn"
    );
    server.close().await;
}

// ---- ④ `scope` 只对调度有差别 -------------------------------------------

/// `scope=current-turn` 停掉这一轮,但留下未来的固定时点。
///
/// 只停当前轮的取消不能顺手结束调用方没有要求结束的调度:本轮 cancelled、调度
/// 仍 waiting 且唤醒还在,下一个固定点照常接纳出新一轮。而等待中的 loop 根本
/// 没有"当前轮",所以第二次取消按 interactive 没有开放 turn 时的同一个码拒绝,
/// 而不是悄悄停掉定时器。
#[tokio::test]
async fn current_turn_stops_the_round_and_keeps_the_schedule() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let held = Hold::text("unused");
    let protocol = ScriptProtocol::new(vec![Step::Hold(Arc::clone(&held))]);
    let server = assemble(
        data_dir.path(),
        loop_channel(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
    );
    let session = open(&server, "tick", &Uuid::new_v4().to_string()).await;

    let round = submit(&session, "r1", "daily");
    held.wait_started().await;
    let options = CancelOptions {
        scope: Some(CancelScope::CurrentTurn),
        ..Default::default()
    };
    assert_eq!(
        session.cancel(options).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(round.wait().await, json!({"status": "cancelled"}));

    let view = session.view().unwrap();
    assert_eq!(view["loop"]["status"], "waiting", "调度保留");
    assert!(view["loop"]["stoppedAt"].is_null());
    assert_eq!(clock.alive(), vec![AT_11.to_owned()], "仍有未来触发");

    // 跨过下一时点:调度照常接纳新一轮(第二次 advance 直接收尾)。
    clock.at(AT_13);
    assert_eq!(clock.fire_due(), 1);
    let next = session.submit(&round_id(3), "daily").unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), next.wait())
            .await
            .expect("下一固定点没有接纳出新轮"),
        json!({"status": "completed", "output": {"round": 2}}),
        "下一固定点照常接纳"
    );

    // 等待中的 loop 没有当前轮:`current-turn` 无从下手。
    let refused = session.cancel(options).await.unwrap_err();
    assert_eq!(
        (refused.code.as_str(), refused.status),
        ("nothing-to-cancel", 409)
    );
    assert_eq!(
        session.view().unwrap()["loop"]["status"],
        "waiting",
        "被拒绝的取消不落调度停止"
    );
    server.close().await;
}

/// `scope=session` 与缺省是同一批:未来触发随决定一起结束。
#[tokio::test]
async fn session_scope_ends_the_future_triggers() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let held = Hold::text("unused");
    let protocol = ScriptProtocol::new(vec![Step::Hold(Arc::clone(&held))]);
    let server = assemble(
        data_dir.path(),
        loop_channel(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
    );
    let session = open(&server, "tick", &Uuid::new_v4().to_string()).await;

    let round = submit(&session, "r1", "daily");
    held.wait_started().await;
    let options = CancelOptions {
        scope: Some(CancelScope::Session),
        ..Default::default()
    };
    assert_eq!(
        session.cancel(options).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(round.wait().await, json!({"status": "cancelled"}));

    let view = session.view().unwrap();
    assert_eq!(view["loop"]["status"], "stopped");
    assert!(view["loop"]["stoppedAt"].is_string());
    assert!(clock.alive().is_empty(), "缺省语义:未来触发全停");
    clock.at(AT_13);
    assert_eq!(clock.fire_due(), 0);
    let rounds: Vec<String> = changes(data_dir.path(), "tick", &session)
        .into_iter()
        .filter_map(|change| change["id"].as_str().map(str::to_owned))
        .filter(|id| id.starts_with("input:loop-"))
        .collect();
    assert!(rounds.is_empty(), "停止之后不再接纳新的轮: {rounds:?}");
    server.close().await;
}

// ---- ⑤ 显式 discard 与缺省同形 ------------------------------------------

/// `queue=discard` 就是缺省,因此不写自己的字段。
///
/// 停止记录的形状是持久契约:写 `"discard"` 会让两条记录表达同一件事,而旧记录
/// 已经以省略字段表达了它——省略是唯一编码。丢弃之后队列为空,提升找不到队首,
/// 所以只有一次模型调用。
#[tokio::test]
async fn explicit_discard_matches_the_default() {
    let data_dir = TempDir::new();
    let held = Hold::text("unused");
    let protocol = ScriptProtocol::new(vec![Step::Hold(Arc::clone(&held))]);
    let server = assemble(
        data_dir.path(),
        interactive_channel(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
    );
    let session = open(&server, "chat", &Uuid::new_v4().to_string()).await;

    let first = submit(&session, "r1", "question-1");
    held.wait_started().await;
    let second = submit(&session, "r2", "question-2");

    let options = CancelOptions {
        queue: Some(QueueChoice::Discard),
        ..Default::default()
    };
    assert_eq!(
        session.cancel(options).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(first.wait().await, json!({"status": "cancelled"}));
    assert_eq!(
        second.wait().await,
        json!({"status": "discarded", "code": "cancelled"})
    );
    let mut stop = values(data_dir.path(), "chat", &session, "stop");
    assert_eq!(stop.remove(0).get("queue"), None, "缺省值不写字段");
    assert_eq!(protocol.calls(), 1, "丢弃后不推进队列");
    server.close().await;
}

// ---- S2-b:事务化打断并发送 = 一个批次,不是两个提交 ---------------------
//
// 四条用例对齐 `python/tests/test_s2.py` 的 `InterruptAndSendTests`。语言差异与
// 上文同源:取消在等待点丢弃流,所以"被停的 attempt 只留 pending 并由
// `record_stop_unknown` 写账"是这里可观察的形态;没有 Python 那两向
// `invalid-input` 的未知取值场景。

/// 带队列容量声明的 interactive channel:容量是接纳期的判据,与取消参数一起
/// 决定"本批留下的队列"还装不装得下新输入。
fn chat_channel(max_queued_inputs: Option<u64>) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_queued_inputs,
        ..Default::default()
    })
    .unwrap()
    .into()
}

/// 一次打断并发送:停止批与新输入的接纳同批,旧 turn 收敛,新输入成为下一轮。
///
/// 断言落在**写下的批次**上而不只是结果:先丢弃 `x` 再重新接纳它在 `wait()` 上
/// 看起来可能一样,只有日志分得开。级联仍须丢掉决定之前排队的同类输入,所以
/// "排除"不是"什么也不丢"——先排队的 `r2` 被同批丢弃,而本批才接纳的 `x` 不是。
#[tokio::test]
async fn the_new_input_and_the_stop_decision_share_one_batch() {
    let data_dir = TempDir::new();
    let held = Hold::text("unused");
    let protocol = ScriptProtocol::new(vec![Step::Hold(Arc::clone(&held)), Step::Answer("answer")]);
    let server = assemble(
        data_dir.path(),
        interactive_channel(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
    );
    let session = open(&server, "chat", &Uuid::new_v4().to_string()).await;

    let old = submit(&session, "r1", "question-1");
    held.wait_started().await;
    let waiting = submit(&session, "r2", "question-2");
    let sending = session
        .interrupt_and_send(
            "x",
            "do this",
            CancelOptions {
                queue: Some(QueueChoice::Discard),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();

    assert_eq!(old.wait().await, json!({"status": "cancelled"}));
    assert_eq!(
        waiting.wait().await,
        json!({"status": "discarded", "code": "cancelled"})
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), sending.wait())
            .await
            .expect("新输入没有成为下一轮"),
        json!({"status": "completed", "output": "answer"})
    );

    let batch = stop_batch(data_dir.path(), "chat", &session);
    let ids: Vec<&str> = batch
        .iter()
        .map(|change| change["id"].as_str().unwrap_or_default())
        .collect();
    assert!(
        ids.contains(&"input:x"),
        "新输入的接纳与停止决定同批: {ids:?}"
    );
    assert_eq!(
        batch
            .iter()
            .find(|change| change["id"] == "input:x")
            .unwrap()["value"]["status"],
        "queued",
        "被打断时新输入按 next-turn 目标排队"
    );
    assert_eq!(
        batch
            .iter()
            .find(|change| change["id"] == "input:r2")
            .unwrap()["value"]["status"],
        "discarded",
        "先于决定排队的输入仍被本批丢弃"
    );
    let old_turn = turn_of(data_dir.path(), "chat", &session, "r1");
    assert_eq!(
        batch
            .iter()
            .find(|change| change["id"] == format!("turn:{old_turn}"))
            .unwrap()["value"]["status"],
        "cancelled",
        "旧 turn 的终态与停止决定同批"
    );
    assert_eq!(
        batch.iter().find(|change| change["id"] == "stop").unwrap()["value"]["requestId"],
        "r1"
    );
    let dropped: Vec<Value> = values(data_dir.path(), "chat", &session, "input:x")
        .into_iter()
        .filter(|value| value["status"] == "discarded")
        .collect();
    assert!(dropped.is_empty(), "丢弃级联必须排除本次新接纳的输入");
    assert_eq!(
        record(data_dir.path(), "chat", &session, "input:x").unwrap()["content"],
        "do this"
    );
    server.close().await;
}

/// 验证、容量与授权都在提交之前跑,所以一次被拒的接纳什么也不停。
///
/// 证明是否定的、精确的:日志不增行、旧 turn 仍 running、没有停止记录。分两次
/// 提交的实现只能靠撤销第一次写入来通过同一条断言。三种拒绝各有一个前置判据:
/// 输入验证、容量(按本批**留下**的队列判——所以同一条满队列上 `preserve` 报
/// `queue-full` 而 `discard` 通过:整队本批丢弃,新输入是唯一占位者)、以及
/// 控制面授权。授权那一段做两次调用,因为短路排在授权之前时第二次会因键已存在
/// 而不报错——一次被拒绝的停止就此被静默吞掉。
#[tokio::test]
async fn a_rejected_admission_saves_nothing_at_all() {
    let data_dir = TempDir::new();
    let held = Hold::text("answer");
    let protocol = ScriptProtocol::new(vec![Step::Hold(Arc::clone(&held)), Step::Answer("answer")]);
    let server = assemble(
        data_dir.path(),
        interactive_channel(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
    );
    let session = open(&server, "chat", &Uuid::new_v4().to_string()).await;

    let old = submit(&session, "r1", "question-1");
    held.wait_started().await;
    let old_turn = turn_of(data_dir.path(), "chat", &session, "r1");
    let before = batches(data_dir.path(), "chat", &session).len();
    let refused = session
        .interrupt_and_send("temp", "", CancelOptions::default(), None)
        .await
        .unwrap_err();
    assert_eq!(
        (refused.code.as_str(), refused.status),
        ("invalid-input", 400)
    );
    assert_eq!(
        batches(data_dir.path(), "chat", &session).len(),
        before,
        "零新增批次"
    );
    assert_eq!(
        record(
            data_dir.path(),
            "chat",
            &session,
            &format!("turn:{old_turn}")
        )
        .unwrap()["status"],
        "running",
        "旧 turn 保持原执行状态"
    );
    assert!(
        values(data_dir.path(), "chat", &session, "stop").is_empty(),
        "被拒绝的接纳不写停止决定"
    );
    held.release.open();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), old.wait())
            .await
            .expect("被拒绝的打断不该影响原执行"),
        json!({"status": "completed", "output": "answer"})
    );
    server.close().await;

    // 容量拒绝:队列已声明容量为 1 且已满,`preserve` 装不下新输入。
    let data_dir = TempDir::new();
    let held = Hold::text("unused");
    let protocol = ScriptProtocol::new(vec![Step::Hold(Arc::clone(&held)), Step::Answer("answer")]);
    let server = assemble(
        data_dir.path(),
        chat_channel(Some(1)),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
    );
    let session = open(&server, "chat", &Uuid::new_v4().to_string()).await;

    submit(&session, "r1", "question-1");
    held.wait_started().await;
    submit(&session, "r2", "question-2");
    let before = batches(data_dir.path(), "chat", &session).len();
    let refused = session
        .interrupt_and_send(
            "x",
            "do this",
            CancelOptions {
                queue: Some(QueueChoice::Preserve),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap_err();
    assert_eq!((refused.code.as_str(), refused.status), ("queue-full", 429));
    assert_eq!(
        batches(data_dir.path(), "chat", &session).len(),
        before,
        "容量拒绝同样不留任何记录"
    );
    assert!(
        values(data_dir.path(), "chat", &session, "stop").is_empty(),
        "容量拒绝不写停止决定"
    );

    let sending = session
        .interrupt_and_send(
            "x",
            "do this",
            CancelOptions {
                queue: Some(QueueChoice::Discard),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), sending.wait())
            .await
            .expect("本批清空队列之后容量不足不再成立"),
        json!({"status": "completed", "output": "answer"})
    );
    server.close().await;

    // 授权拒绝:一个已被接纳的键在失去权限之后重放,仍然必须是 `forbidden`。
    // "键已存在"与"当前无权"同时成立时,短路排在授权之前会让这次调用静默成功
    // 返回原句柄——一次被拒绝的停止就此被吞掉。这也正是验证与容量的同一条顺序
    // 规则:先建立有权操作,再谈结果复用。
    let data_dir = TempDir::new();
    let held = Hold::text("unused");
    let protocol = ScriptProtocol::new(vec![Step::Hold(Arc::clone(&held)), Step::Answer("answer")]);
    let revoked = Arc::new(AtomicBool::new(false));
    let server = assemble_with(
        data_dir.path(),
        interactive_channel(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
        switchable_deny("cancel", Arc::clone(&revoked)),
    );
    let session = open(&server, "chat", &Uuid::new_v4().to_string()).await;

    let old = submit(&session, "r1", "question-1");
    held.wait_started().await;
    let first = session
        .interrupt_and_send("x", "do this", CancelOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), first.wait())
            .await
            .expect("新输入没有在自己的 turn 里跑完"),
        json!({"status": "completed", "output": "answer"})
    );
    assert_eq!(old.wait().await, json!({"status": "cancelled"}));

    revoked.store(true, Ordering::SeqCst);
    let before = batches(data_dir.path(), "chat", &session).len();
    let refused = session
        .interrupt_and_send("x", "do this", CancelOptions::default(), None)
        .await
        .unwrap_err();
    assert_eq!(
        (refused.code.as_str(), refused.status),
        ("forbidden", 403),
        "已存在的键在失去权限后重放仍被拒绝"
    );
    assert_eq!(
        batches(data_dir.path(), "chat", &session).len(),
        before,
        "被拒绝的重放不提交任何记录"
    );
    assert_eq!(
        values(data_dir.path(), "chat", &session, "stop").len(),
        1,
        "被拒绝的重放不再写一条停止决定"
    );
    server.close().await;
}

/// 重放返回原句柄,并且不再停别的 turn。
///
/// 重放在另一个 turn 正开放时做,因为那是"什么也不多停"唯一可观察的状态:第二个
/// 决定会有目标,并且会取消它。只返回空闲会话结果的重放会因为错误的原因通过。
#[tokio::test]
async fn replaying_the_idempotency_key_stops_nothing_else() {
    let data_dir = TempDir::new();
    let first_call = Hold::text("answer");
    let later_call = Hold::text("later");
    let protocol = ScriptProtocol::new(vec![
        Step::Hold(Arc::clone(&first_call)),
        Step::Answer("answer"),
        Step::Hold(Arc::clone(&later_call)),
    ]);
    let server = assemble(
        data_dir.path(),
        interactive_channel(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
    );
    let session = open(&server, "chat", &Uuid::new_v4().to_string()).await;

    submit(&session, "r1", "question-1");
    first_call.wait_started().await;
    let first = session
        .interrupt_and_send("x", "do this", CancelOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), first.wait())
            .await
            .expect("新输入没有在自己的 turn 里跑完"),
        json!({"status": "completed", "output": "answer"}),
        "新输入在自己的 turn 里跑完"
    );

    // 第二次打断之前先关掉旧 turn 的迟到结果:闩锁放行之后它的收尾是空操作。
    first_call.release.open();
    let later = submit(&session, "r2", "question-2");
    later_call.wait_started().await;
    let before = batches(data_dir.path(), "chat", &session).len();
    let again = session
        .interrupt_and_send("x", "do this", CancelOptions::default(), None)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&again, &first), "同幂等键返回原 Submission");
    assert_eq!(
        batches(data_dir.path(), "chat", &session).len(),
        before,
        "重放不产生批次"
    );
    assert_eq!(
        values(data_dir.path(), "chat", &session, "stop").len(),
        1,
        "不得产生第二个停止决定"
    );
    let kept = turn_of(data_dir.path(), "chat", &session, "r2");
    assert_eq!(
        record(data_dir.path(), "chat", &session, &format!("turn:{kept}")).unwrap()["status"],
        "running",
        "重放不得停掉后来那个 turn"
    );
    later_call.release.open();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), later.wait())
            .await
            .expect("后来那个 turn 应自己跑完"),
        json!({"status": "completed", "output": "later"})
    );
    server.close().await;
}

/// 没有开放 turn 就没有可打断的东西,于是不写停止记录,只做一次纯接纳。
///
/// 没有目标的决定会声称一次从未发生的停止,并让迟到结果守卫反过来拒掉新输入
/// 自己的结果,所以空闲形态必须是接纳本身。判据是目标 turn 自己的已提交状态,
/// 于是两种空闲都要照样通过:还没有任何输入的会话(解析不出目标),以及上一轮
/// 已经收尾的会话(解析出的目标绑着一条已闭合的 turn)。后者是这条闸门的真正
/// 分辨点——只判"有没有目标"会把它当成可打断,然后以 `nothing-to-cancel` 失败。
#[tokio::test]
async fn an_idle_conversation_degrades_to_a_plain_admission() {
    let data_dir = TempDir::new();
    let protocol = ScriptProtocol::new(vec![Step::Answer("answer"), Step::Answer("again")]);
    let server = assemble(
        data_dir.path(),
        interactive_channel(),
        Arc::clone(&protocol) as Arc<dyn Protocol>,
    );
    let session = open(&server, "chat", &Uuid::new_v4().to_string()).await;

    // 形态一:还没有任何输入,解析不出取消目标。
    let before = batches(data_dir.path(), "chat", &session).len();
    let sending = session
        .interrupt_and_send("x", "do this", CancelOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), sending.wait())
            .await
            .expect("空闲形态应直接开 turn 并完成"),
        json!({"status": "completed", "output": "answer"})
    );
    assert!(
        values(data_dir.path(), "chat", &session, "stop").is_empty(),
        "没有开放 turn 时不写停止决定"
    );
    let turn = turn_of(data_dir.path(), "chat", &session, "x");
    assert_eq!(
        record(data_dir.path(), "chat", &session, "input:x").unwrap()["status"],
        "accepted",
        "空闲形态直接开 turn,不经过队列"
    );
    assert_eq!(
        record(data_dir.path(), "chat", &session, &format!("turn:{turn}")).unwrap()["status"],
        "completed"
    );
    // 首开批次即接纳批:同批开 turn、写输入与用户消息。
    let admission = &batches(data_dir.path(), "chat", &session)[before];
    let ids: Vec<&str> = admission
        .iter()
        .map(|change| change["id"].as_str().unwrap_or_default())
        .collect();
    assert!(ids.contains(&"input:x"), "{ids:?}");
    assert!(ids.contains(&format!("turn:{turn}").as_str()), "{ids:?}");
    assert!(
        ids.iter().any(|id| id.starts_with("message:")),
        "用户消息与接纳同批: {ids:?}"
    );

    // 形态二:上一轮已收尾,解析出的目标绑着一条已闭合的 turn——同样没有可
    // 打断的东西,所以退化而不提交停止决定。
    let sending = session
        .interrupt_and_send("y", "do this again", CancelOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), sending.wait())
            .await
            .expect("已收尾的会话同样退化为纯接纳"),
        json!({"status": "completed", "output": "again"})
    );
    assert!(
        values(data_dir.path(), "chat", &session, "stop").is_empty(),
        "已闭合的 turn 不是可打断的目标"
    );
    assert_eq!(
        record(data_dir.path(), "chat", &session, "input:y").unwrap()["status"],
        "accepted",
        "退化形态直接开 turn,不经过队列"
    );
    server.close().await;
}

// ---- loop 夹具 ----------------------------------------------------------

/// 一个 loop channel:间隔一小时,`advance` 首次调查(模型调用可被取消打断),
/// 之后直接收尾本轮。
fn loop_channel() -> Channel {
    let rounds = Arc::new(AtomicUsize::new(0));
    let advance: Advance = Arc::new(move |checkpoint: Value, ctx: WorkflowContext| {
        let rounds = Arc::clone(&rounds);
        Box::pin(async move {
            let round = checkpoint["round"].clone();
            if rounds.fetch_add(1, Ordering::SeqCst) == 0 {
                let candidate = ctx.investigate("k", "probe", Some("material")).await?;
                return ctx.finish(candidate);
            }
            ctx.finish(json!({"round": round}))
        })
    });
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: HOUR_MS as u64,
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Probe.".into(),
            end: Some(json!({
                "type": "object",
                "properties": {"answer": {"type": "string"}},
                "required": ["answer"]
            })),
            ..Default::default()
        }],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|content: &str| Ok(json!({"question": content}))),
        advance,
        read_output: None,
        delegation: None,
    })
    .unwrap()
    .into()
}

/// 一个固定时点的服务生成 requestId。
fn round_id(offset_hours: i64) -> String {
    format!("loop-{}", START_MS + offset_hours * HOUR_MS)
}

// ---- 假时钟 -------------------------------------------------------------

/// 一次已装上的唤醒:目标时点、撤销标志与尚未触发的回调。
struct Armed {
    at: i64,
    cancelled: Arc<AtomicBool>,
    wake: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// 假时钟:时刻由测试拨动,唤醒由测试触发(与 loop 测试的同名替身同形)。
struct FakeClock {
    current: AtomicI64,
    armed: Mutex<Vec<Armed>>,
}

impl FakeClock {
    fn install() -> Arc<Self> {
        let fake = Arc::new(Self {
            current: AtomicI64::new(millis(START)),
            armed: Mutex::new(Vec::new()),
        });
        let (reads, slots) = (Arc::clone(&fake), Arc::clone(&fake));
        use_clock(Arc::new(Clock::new(
            move || reads.current.load(Ordering::SeqCst),
            move |delay, wake| {
                let cancelled = Arc::new(AtomicBool::new(false));
                let at = slots.current.load(Ordering::SeqCst) + delay.as_millis() as i64;
                slots.armed.lock().unwrap().push(Armed {
                    at,
                    cancelled: Arc::clone(&cancelled),
                    wake: Mutex::new(Some(wake)),
                });
                Box::new(move || cancelled.store(true, Ordering::SeqCst))
            },
        )));
        fake
    }

    fn at(&self, instant: &str) {
        self.current.store(millis(instant), Ordering::SeqCst);
    }

    /// 仍未撤销的唤醒时点;已撤销的永不触发。
    fn alive(&self) -> Vec<String> {
        self.armed
            .lock()
            .unwrap()
            .iter()
            .filter(|timer| !timer.cancelled.load(Ordering::SeqCst))
            .map(|timer| stamp(timer.at))
            .collect()
    }

    /// 触发所有已到点的唤醒,返回触发个数。
    fn fire_due(&self) -> usize {
        let now = self.current.load(Ordering::SeqCst);
        let (fired, kept): (Vec<Armed>, Vec<Armed>) =
            std::mem::take(&mut *self.armed.lock().unwrap())
                .into_iter()
                .partition(|timer| !timer.cancelled.load(Ordering::SeqCst) && timer.at <= now);
        let count = fired.len();
        *self.armed.lock().unwrap() = kept;
        for timer in fired {
            timer.cancelled.store(true, Ordering::SeqCst);
            if let Some(wake) = timer.wake.lock().unwrap().take() {
                wake();
            }
        }
        count
    }
}
