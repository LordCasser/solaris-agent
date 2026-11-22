//! loop channel 端到端测试(F8):固定节拍、每轮独立、停止与恢复。
//!
//! 十四场景逐条对齐 `python/tests/test_loop.py`:时间来源经 crate 根的 `use_clock`
//! 注入,因此每个时点、期限与唤醒都由测试拨动,不等真实时间流过;唤醒由测试
//! 显式触发(与 Python 的 `fireDue` 同形),提前到达与跨过多个时点都有断言。
//! 自带替身与临时目录,与其他集成测试二进制互不共享代码。
//!
//! 语言差异:①持久时间戳是 `Z` 结尾的毫秒 ISO 文本(Python 是 `+00:00`),断言
//! 按本语言形状书写;②宿主回调以返回 `Err` 表达失败,没有异常→code 的映射,
//! `readOutput` 传非可调用对象这类形状错误在 Rust 里不可表达;③重启用
//! `server.close()` 模拟,被打断的轮保留检查点,续行后重入 `advance`;
//! ④`Submission::wait()` 是 async,定时轮的句柄经同 requestId 的幂等 `submit`
//! 取回(外部提交不得声称 `loop-` 前缀,查询已存在 ID 只返回原记录)。
//!
//! 时钟是进程级唯一时间来源,因此本文件所有用例按 `SERIAL` 串行安装,互不串时。

use std::collections::{BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, CancelOptions, Channel, Clock, Decision, Delegation, Error, Execute,
    Initial, LoopChannel, ModelStream, Protocol, Replay, ResolveCredential, ServerOptions, Session,
    Submission, ToolDefinition, ValidateOutput, WorkflowChannel, WorkflowConfiguration,
    WorkflowContext, define_loop_channel, define_tool, define_workflow_channel, use_clock,
};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use uuid::Uuid;

const START: &str = "2026-01-01T10:00:00.000Z";
const START_MS: i64 = 1_767_261_600_000;
const HOUR_MS: i64 = 3_600_000;
/// 固定时点(锚点 + 整数倍间隔)的持久文本形态。
const AT_11: &str = "2026-01-01T11:00:00.000Z";
const AT_12: &str = "2026-01-01T12:00:00.000Z";
const AT_13: &str = "2026-01-01T13:00:00.000Z";

/// 时间来源必须串行换装,否则并发用例互相读到对方的时刻。
///
/// 凡创建 loop session 的用例都要持这把锁,即使自己不装假时钟:一轮结束后
/// 调度按"当前装着的那个时钟"派生唤醒,并发的假时钟用例于是会看到别人的
/// 唤醒,自己的唤醒也会被对方的 `fire_due` 提前触发。
static CLOCK_LOCK: AsyncMutex<()> = AsyncMutex::const_new(());

fn end_schema() -> Value {
    json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})
}

fn fetch_schema() -> Value {
    json!({"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]})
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

fn secret() -> ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
}

fn text_result(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

/// 一次工具调用结果事件;每项是 (名字, 原始参数字符串)。
fn tool_result(calls: &[(&str, &str)]) -> Value {
    json!({
        "type": "result",
        "text": "",
        "stop": "tools",
        "toolCalls": calls.iter().enumerate().map(|(index, (name, arguments))| json!({
            "id": format!("call_{index}"),
            "name": name,
            "arguments": arguments,
        })).collect::<Vec<_>>(),
    })
}

/// 一个固定时点的服务生成 requestId(保留前缀 + 该时点的 epoch 毫秒)。
fn round_id(offset_hours: i64) -> String {
    format!("loop-{}", START_MS + offset_hours * HOUR_MS)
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

// ---- 时间来源替身 -------------------------------------------------------

/// 一次已装上的唤醒:目标时点、撤销标志与尚未触发的回调。
struct Armed {
    at: i64,
    cancelled: Arc<AtomicBool>,
    wake: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

/// 假时钟:时刻由测试拨动,唤醒由测试触发或撤销(对齐 Python 的 FakeClock)。
struct FakeClock {
    current: AtomicI64,
    armed: Mutex<Vec<Armed>>,
}

impl FakeClock {
    /// 装上假时钟并返回它,以便断言在装的唤醒与触发它们。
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

    /// 拨动时刻。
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

    /// 强行触发最近装上的那个唤醒,即使它的时点还没到(模拟时钟被向后调整
    /// 之后运行时仍交回一次唤醒)。返回是否真的触发。
    fn fire_early(&self) -> bool {
        let Some(timer) = self.armed.lock().unwrap().pop() else {
            return false;
        };
        timer.cancelled.store(true, Ordering::SeqCst);
        if let Some(wake) = timer.wake.lock().unwrap().take() {
            wake();
        }
        true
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

// ---- 协议与门控替身 -----------------------------------------------------

/// 按脚本次序产出完整 result 事件的协议替身。
struct ScriptProtocol {
    requests: Mutex<Vec<Value>>,
    results: Mutex<VecDeque<Value>>,
}

impl ScriptProtocol {
    fn new(results: &[Value]) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            results: Mutex::new(results.iter().cloned().collect()),
        })
    }

    fn payload(&self, index: usize) -> Value {
        self.requests.lock().unwrap()[index]["payload"].clone()
    }
}

#[async_trait]
impl Protocol for ScriptProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        let result = self
            .results
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| text_result("answer"));
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 一次性闩锁:释放后一直保持释放。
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
            .expect("轮未在期限内开始");
    }
}

/// 阻塞执行的工具替身:开始即通知,释放后才返回。
#[derive(Default)]
struct Gate {
    started: Latch,
    release: Latch,
}

impl Gate {
    fn execute(self: &Arc<Self>) -> Execute {
        let gate = Arc::clone(self);
        Arc::new(move |_context: Value| {
            let gate = Arc::clone(&gate);
            Box::pin(async move {
                gate.started.open();
                gate.release.wait().await;
                Ok(json!({"data": "D"}))
            })
        })
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-loop-{}", Uuid::new_v4()));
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

// ---- 装配 ---------------------------------------------------------------

fn configuration(name: &str, end: Option<Value>, tools: Vec<String>) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: "Probe.".into(),
        end,
        tools: Some(tools),
        ..Default::default()
    }
}

fn configurations() -> Vec<WorkflowConfiguration> {
    vec![
        configuration("probe", Some(end_schema()), vec!["fetch".into()]),
        configuration("ask", None, Vec::new()),
    ]
}

/// 一个 loop channel:间隔一小时,`initial` 把正文包成状态。
fn loop_channel(advance: Advance, initial: Option<Initial>, timeout_ms: Option<u64>) -> Channel {
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: HOUR_MS as u64,
        configurations: configurations(),
        timeout_ms,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: initial
            .unwrap_or_else(|| Arc::new(|content: &str| Ok(json!({"question": content})))),
        advance,
        read_output: None,
        delegation: None,
    })
    .unwrap()
    .into()
}

fn fetch_tool(execute: Execute) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: fetch_schema(),
        parse: None,
        execute,
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap()
}

fn plain_fetch() -> ToolDefinition {
    fetch_tool(Arc::new(|_context: Value| {
        Box::pin(async { Ok(json!({"data": "D"})) })
    }))
}

fn assemble(
    data_dir: &Path,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    tools: Vec<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: tools,
    })
    .unwrap()
}

async fn open(server: &AgentServer, session_id: &str) -> Arc<Session> {
    server
        .create_session("tick", session_id, principal(), None)
        .await
        .unwrap()
}

// ---- 日志读取 -----------------------------------------------------------

fn journal_changes(data_dir: &Path, session: &Session) -> Vec<Value> {
    let path = data_dir
        .join("tick")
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

fn records(data_dir: &Path, session: &Session, prefix: &str) -> Vec<Value> {
    journal_changes(data_dir, session)
        .into_iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with(prefix)
        })
        .map(|change| change["value"].clone())
        .collect()
}

/// 一行 JSONL 就是一个提交批次:批次边界是"同批保存"的可证伪证据。
fn batches(data_dir: &Path, session: &Session) -> Vec<Vec<Value>> {
    let path = data_dir
        .join("tick")
        .join(format!("{}.jsonl", session.session_id()));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            row["changes"].as_array().cloned().unwrap_or_default()
        })
        .collect()
}

/// 含给定变更 id 前缀的那些批次。
fn batches_with(data_dir: &Path, session: &Session, prefix: &str) -> Vec<Vec<String>> {
    batches(data_dir, session)
        .into_iter()
        .map(|batch| {
            batch
                .into_iter()
                .map(|change| change["id"].as_str().unwrap_or_default().to_owned())
                .collect::<Vec<_>>()
        })
        .filter(|ids| ids.iter().any(|id| id.starts_with(prefix)))
        .collect()
}

/// 一个前缀下的不同记录 id(同一 id 的多次 revision 折叠成一个)。
fn ids(data_dir: &Path, session: &Session, prefix: &str) -> BTreeSet<String> {
    journal_changes(data_dir, session)
        .into_iter()
        .map(|change| change["id"].as_str().unwrap_or_default().to_owned())
        .filter(|id| id.starts_with(prefix))
        .collect()
}

/// 取回一个定时轮的句柄:同一 requestId 的幂等查询只返回原记录。
async fn round_handle(session: &Arc<Session>, request_id: &str) -> Arc<Submission> {
    session.submit(request_id, "daily").unwrap()
}

/// 每轮都立即完成并交出本轮轮序与可信时点。
fn finish_with_round() -> Advance {
    Arc::new(|checkpoint: Value, ctx: WorkflowContext| {
        let round = checkpoint["round"].clone();
        let scheduled = checkpoint["schedule"]["scheduledAt"].clone();
        Box::pin(async move { ctx.finish(json!({"round": round, "scheduledAt": scheduled})) })
    })
}

// ---- a) 首轮立即执行 ----------------------------------------------------

#[tokio::test]
async fn first_external_submit_runs_the_first_round_at_once() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let advance: Advance = {
        let seen = Arc::clone(&seen);
        Arc::new(move |checkpoint: Value, ctx: WorkflowContext| {
            let seen = Arc::clone(&seen);
            let round = checkpoint["round"].clone();
            Box::pin(async move {
                seen.lock().unwrap().push(round);
                ctx.finish(json!({"done": true}))
            })
        })
    };
    let server = assemble(
        data_dir.path(),
        loop_channel(advance, None, None),
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    let submission = session.submit("r1", "daily").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"done": true}})
    );
    // 首轮不经定时器:锚点与首轮 scheduledAt 都是首次接纳时刻。
    assert_eq!(*seen.lock().unwrap(), vec![json!(1)]);
    let view = session.view().unwrap();
    assert_eq!(view["kind"], "loop");
    assert_eq!(
        (
            view["loop"]["status"].as_str(),
            view["loop"]["rounds"].as_i64()
        ),
        (Some("waiting"), Some(1))
    );
    assert_eq!(
        (
            view["loop"]["anchorAt"].as_str(),
            view["loop"]["nextAt"].as_str()
        ),
        (Some(START), Some(AT_11))
    );
    assert!(view["loop"]["active"].is_null());
    let first = records(data_dir.path(), &session, "input:").remove(0);
    assert_eq!(
        (
            first["source"].as_str(),
            first["round"].as_i64(),
            first["scheduledAt"].as_str()
        ),
        (Some("external"), Some(1), Some(START))
    );
    assert_eq!(clock.alive(), vec![AT_11.to_owned()]);
    // 关闭撤销持久定时器派生的唤醒:关掉的 session 不会再被按时点叫醒。
    server.close().await;
    assert!(clock.alive().is_empty(), "close 撤销已装的唤醒");
}

// ---- b) 两轮彼此独立 ----------------------------------------------------

#[tokio::test]
async fn rounds_start_from_empty_progress_and_new_conversations() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let seen: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let advance: Advance = {
        let seen = Arc::clone(&seen);
        Arc::new(move |checkpoint: Value, ctx: WorkflowContext| {
            let seen = Arc::clone(&seen);
            let round = checkpoint["round"].as_i64().unwrap_or_default();
            let snapshot = json!({
                "round": checkpoint["round"],
                "saved": checkpoint["saved"],
                "requests": checkpoint["requests"],
                "investigations": checkpoint["investigations"],
            });
            Box::pin(async move {
                seen.lock().unwrap().push(snapshot);
                let candidate = ctx
                    .investigate("k", "probe", Some(&format!("material {round}")))
                    .await?;
                ctx.finish(candidate)
            })
        })
    };
    let protocol = ScriptProtocol::new(&[
        tool_result(&[("end", r#"{"answer": "first round"}"#)]),
        tool_result(&[("end", r#"{"answer": "second round"}"#)]),
    ]);
    let server = assemble(
        data_dir.path(),
        loop_channel(advance, None, None),
        protocol.clone(),
        vec![plain_fetch()],
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    let first = session.submit("r1", "daily").unwrap();
    assert_eq!(
        first.wait().await,
        json!({"status": "completed", "output": {"answer": "first round"}})
    );
    clock.at(AT_11);
    assert_eq!(clock.fire_due(), 1);
    assert_eq!(
        round_handle(&session, &round_id(1)).await.wait().await,
        json!({"status": "completed", "output": {"answer": "second round"}})
    );
    // 第二轮从空检查点开始:没有上一轮的 saved/requests/investigations。
    assert_eq!(
        seen.lock().unwrap()[1],
        json!({"round": 2, "saved": {}, "requests": {}, "investigations": {}})
    );
    // 每轮自己的 conversation:同 key 不覆盖上一轮。
    assert_eq!(
        ids(data_dir.path(), &session, "conversation:investigation:"),
        BTreeSet::from([
            "conversation:investigation:r1:k".to_owned(),
            "conversation:investigation:r2:k".to_owned()
        ])
    );
    let second = protocol.payload(1);
    let roles: Vec<&str> = second["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| message["role"].as_str().unwrap())
        .collect();
    assert_eq!(roles, ["system", "user"]);
    assert_eq!(second["messages"][1]["content"], "material 2");
    assert!(
        !second.to_string().contains("first round"),
        "旧历史不进入本轮请求"
    );
    let view = session.view().unwrap();
    assert_eq!(
        (
            view["loop"]["rounds"].as_i64(),
            view["loop"]["nextAt"].as_str()
        ),
        (Some(2), Some(AT_12))
    );
    server.close().await;
}

// ---- c) 严格晚于收尾时间的下一个固定时点 --------------------------------

#[tokio::test]
async fn next_point_is_the_first_one_after_the_round_ended() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let started = Arc::new(Latch::default());
    let blocked = Arc::new(Latch::default());
    let advance: Advance = {
        let (started, blocked) = (Arc::clone(&started), Arc::clone(&blocked));
        Arc::new(move |_checkpoint: Value, ctx: WorkflowContext| {
            let (started, blocked) = (Arc::clone(&started), Arc::clone(&blocked));
            Box::pin(async move {
                ctx.save(json!({"phase": 1}))?;
                started.open();
                blocked.wait().await;
                ctx.finish(json!({"done": true}))
            })
        })
    };
    let server = assemble(
        data_dir.path(),
        loop_channel(advance, None, None),
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    let submission = session.submit("r1", "daily").unwrap();
    started.wait_started().await;
    // 本轮在 11:20 才收尾:11:00 不创建输入,下一轮等 12:00 而不是 11:30。
    clock.at("2026-01-01T11:20:00.000Z");
    blocked.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"done": true}})
    );
    let view = session.view().unwrap();
    assert_eq!(
        (
            view["loop"]["status"].as_str(),
            view["loop"]["nextAt"].as_str()
        ),
        (Some("waiting"), Some(AT_12))
    );
    assert_eq!(clock.alive(), vec![AT_12.to_owned()]);
    clock.at("2026-01-01T11:30:00.000Z");
    assert_eq!(clock.fire_due(), 0, "不在 11:20/11:30 立即补跑");
    server.close().await;
}

// ---- c2) 迟到的唤醒与时钟调整 ------------------------------------------

#[tokio::test]
async fn a_late_wake_takes_only_the_most_recent_point() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let advance: Advance = {
        let seen = Arc::clone(&seen);
        Arc::new(move |checkpoint: Value, ctx: WorkflowContext| {
            let seen = Arc::clone(&seen);
            let scheduled = checkpoint["schedule"]["scheduledAt"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let round = checkpoint["round"].clone();
            Box::pin(async move {
                seen.lock().unwrap().push(scheduled);
                ctx.finish(json!({"round": round}))
            })
        })
    };
    let server = assemble(
        data_dir.path(),
        loop_channel(advance, None, None),
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    session.submit("r1", "daily").unwrap().wait().await;
    // 时钟向后调整:唤醒不得提前接纳,只重装原 nextAt。
    clock.at("2026-01-01T09:00:00.000Z");
    assert_eq!(clock.fire_due(), 0);
    assert_eq!(clock.alive(), vec![AT_11.to_owned()]);
    // 运行时仍交回一次提前到达的唤醒:不提前接纳,重新等原来那个时点。
    assert!(clock.fire_early());
    assert_eq!(
        ids(data_dir.path(), &session, "input:"),
        BTreeSet::from(["input:r1".to_owned()]),
        "提前唤醒不创建轮次"
    );
    assert_eq!(
        clock.alive(),
        vec![AT_11.to_owned()],
        "不退回已提交的调度位置"
    );
    // 时钟向前跨过 11:00 与 12:00:只取最近已到点,被跳过的点不补跑。
    clock.at("2026-01-01T12:30:00.000Z");
    assert_eq!(clock.fire_due(), 1);
    assert_eq!(
        round_handle(&session, &round_id(2)).await.wait().await,
        json!({"status": "completed", "output": {"round": 2}})
    );
    assert_eq!(
        *seen.lock().unwrap(),
        vec![START.to_owned(), AT_12.to_owned()]
    );
    let view = session.view().unwrap();
    assert_eq!(
        (
            view["loop"]["rounds"].as_i64(),
            view["loop"]["nextAt"].as_str()
        ),
        (Some(2), Some(AT_13))
    );
    server.close().await;
}

// ---- d) 取消:停未来触发并收尾当前轮 ------------------------------------

#[tokio::test]
async fn cancel_stops_future_rounds_and_closes_the_running_one() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let gate = Arc::new(Gate::default());
    let tool = fetch_tool(gate.execute());
    let advance: Advance = Arc::new(|_checkpoint: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            let candidate = ctx.investigate("k", "probe", Some("material")).await?;
            ctx.finish(candidate)
        })
    });
    let protocol = ScriptProtocol::new(&[tool_result(&[("fetch", r#"{"q": "x"}"#)])]);
    let server = assemble(
        data_dir.path(),
        loop_channel(advance, None, None),
        protocol,
        vec![tool],
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    let submission = session.submit("r1", "daily").unwrap();
    gate.started.wait_started().await;
    let running = session.view().unwrap();
    assert_eq!(
        (
            running["loop"]["status"].as_str(),
            running["loop"]["active"].as_str()
        ),
        (Some("running"), Some("r1"))
    );
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(submission.wait().await, json!({"status": "cancelled"}));
    // 调查与在途调用随本轮同批收束。
    let final_checkpoint = records(data_dir.path(), &session, "workflow")
        .pop()
        .unwrap();
    let entry = &final_checkpoint["investigations"]["k"];
    assert_eq!(
        (entry["status"].as_str(), entry["code"].as_str()),
        (Some("failed"), Some("cancelled"))
    );
    let calls: Vec<Value> = records(data_dir.path(), &session, "call:")
        .into_iter()
        .filter(|call| call["name"] == "fetch")
        .collect();
    let last = calls.last().unwrap();
    assert_eq!(
        (last["status"].as_str(), last["error"]["code"].as_str()),
        (Some("failed"), Some("cancelled"))
    );
    // 调度停未来触发:不再有定时器,跨过下一时点也不产生新一轮。
    let view = session.view().unwrap();
    assert_eq!(view["loop"]["status"], "stopped");
    assert_eq!(view["loop"]["rounds"], 1, "停止不再推进调度轮次");
    assert!(view["loop"]["active"].is_null());
    assert!(view["loop"]["stoppedAt"].is_string());
    assert!(clock.alive().is_empty());
    clock.at(AT_12);
    assert_eq!(clock.fire_due(), 0);
    assert_eq!(
        ids(data_dir.path(), &session, "input:"),
        BTreeSet::from(["input:r1".to_owned()])
    );
    server.close().await;
}

#[tokio::test]
async fn cancel_while_waiting_only_saves_the_stop() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let server = assemble(
        data_dir.path(),
        loop_channel(finish_with_round(), None, None),
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    let submission = session.submit("r1", "daily").unwrap();
    let done = json!({"status": "completed", "output": {"round": 1, "scheduledAt": START}});
    assert_eq!(submission.wait().await, done);
    // 只是等待时没有轮要收尾:取消返回原输入的结果,并保存调度结束事实。
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        done
    );
    let view = session.view().unwrap();
    assert_eq!(
        (
            view["loop"]["status"].as_str(),
            view["loop"]["rounds"].as_i64()
        ),
        (Some("stopped"), Some(1))
    );
    assert!(clock.alive().is_empty());
    server.close().await;
}

// ---- e) 重启按调度状态与当前时间重算 ------------------------------------

#[tokio::test]
async fn restart_recomputes_the_next_point_from_the_schedule() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let seen: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));
    let advance: Advance = {
        let seen = Arc::clone(&seen);
        Arc::new(move |checkpoint: Value, ctx: WorkflowContext| {
            let seen = Arc::clone(&seen);
            let round = checkpoint["round"].as_i64().unwrap_or_default();
            Box::pin(async move {
                seen.lock().unwrap().push(round);
                ctx.finish(json!({"round": round}))
            })
        })
    };
    let channel = loop_channel(advance, None, None);
    let session_id = Uuid::new_v4().to_string();
    let server = assemble(
        data_dir.path(),
        channel.clone(),
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let session = open(&server, &session_id).await;
    session.submit("r1", "daily").unwrap().wait().await;
    clock.at("2026-01-01T10:10:00.000Z");
    server.close().await;
    // 恢复时点仍早于下一时间点:保留 11:00 并重新装上唤醒。
    let early = assemble(
        data_dir.path(),
        channel.clone(),
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let restored = open(&early, &session_id).await;
    assert!(!restored.recover().unwrap());
    assert_eq!(restored.view().unwrap()["loop"]["nextAt"], AT_11);
    assert_eq!(clock.alive(), vec![AT_11.to_owned()]);
    early.close().await;
    // 离线跨过 11:00 与 12:00:不补跑任何已到点,只留 13:00。
    clock.at("2026-01-01T12:10:00.000Z");
    let late = assemble(
        data_dir.path(),
        channel,
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let restored = open(&late, &session_id).await;
    assert!(restored.recover().unwrap());
    assert_eq!(
        ids(data_dir.path(), &restored, "input:"),
        BTreeSet::from(["input:r1".to_owned()])
    );
    assert_eq!(restored.view().unwrap()["loop"]["nextAt"], AT_13);
    assert_eq!(clock.alive(), vec![AT_13.to_owned()]);
    // 重复 resume 不改变正常等待,也不重复注册唤醒。
    assert!(!restored.recover().unwrap());
    assert_eq!(restored.view().unwrap()["loop"]["nextAt"], AT_13);
    assert_eq!(clock.alive(), vec![AT_13.to_owned()]);
    assert_eq!(*seen.lock().unwrap(), vec![1]);
    late.close().await;
}

#[tokio::test]
async fn restart_resumes_the_interrupted_round() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let seen: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));
    let gate = Arc::new(Gate::default());
    let tool = fetch_tool(gate.execute());
    let advance: Advance = {
        let seen = Arc::clone(&seen);
        Arc::new(move |checkpoint: Value, ctx: WorkflowContext| {
            let seen = Arc::clone(&seen);
            let round = checkpoint["round"].as_i64().unwrap_or_default();
            let resumed = checkpoint["saved"]
                .as_object()
                .is_some_and(|saved| !saved.is_empty());
            Box::pin(async move {
                seen.lock().unwrap().push(round);
                if resumed || round != 1 {
                    return ctx.finish(json!({"round": round}));
                }
                ctx.save(json!({"phase": 1}))?;
                let candidate = ctx.investigate("k", "probe", Some("material")).await?;
                ctx.finish(candidate)
            })
        })
    };
    let channel = loop_channel(advance, None, None);
    let session_id = Uuid::new_v4().to_string();
    let server = assemble(
        data_dir.path(),
        channel.clone(),
        ScriptProtocol::new(&[tool_result(&[("fetch", r#"{"q": "x"}"#)])]),
        vec![tool],
    );
    let session = open(&server, &session_id).await;
    let _first = session.submit("r1", "daily").unwrap();
    gate.started.wait_started().await;
    server.close().await;
    clock.at("2026-01-01T10:10:00.000Z");
    let reopened = assemble(
        data_dir.path(),
        channel,
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let restored = open(&reopened, &session_id).await;
    assert!(restored.recover().unwrap());
    // 恢复的是原轮:不重新接纳同一时间点,也不重跑 initial。
    assert_eq!(
        session_handle(&restored, "r1").await.wait().await,
        json!({"status": "completed", "output": {"round": 1}})
    );
    assert_eq!(*seen.lock().unwrap(), vec![1, 1]);
    assert_eq!(
        ids(data_dir.path(), &restored, "input:"),
        BTreeSet::from(["input:r1".to_owned()])
    );
    let view = restored.view().unwrap();
    assert_eq!(
        (
            view["loop"]["rounds"].as_i64(),
            view["loop"]["nextAt"].as_str()
        ),
        (Some(1), Some(AT_11))
    );
    reopened.close().await;
}

/// 取回一条已接纳输入的句柄(同 requestId 幂等,含首轮的外部 ID)。
async fn session_handle(session: &Arc<Session>, request_id: &str) -> Arc<Submission> {
    session.submit(request_id, "daily").unwrap()
}

// ---- f) 单轮失败不阻断下一轮 --------------------------------------------

#[tokio::test]
async fn a_failed_round_waits_for_the_next_point() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let seen: Arc<Mutex<Vec<i64>>> = Arc::new(Mutex::new(Vec::new()));
    let advance: Advance = {
        let seen = Arc::clone(&seen);
        Arc::new(move |checkpoint: Value, ctx: WorkflowContext| {
            let seen = Arc::clone(&seen);
            let round = checkpoint["round"].as_i64().unwrap_or_default();
            Box::pin(async move {
                seen.lock().unwrap().push(round);
                if round == 1 {
                    return Err(Error::new("internal-error", 500));
                }
                ctx.finish(json!({"round": round}))
            })
        })
    };
    let server = assemble(
        data_dir.path(),
        loop_channel(advance, None, None),
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    let first = session.submit("r1", "daily").unwrap();
    assert_eq!(
        first.wait().await,
        json!({"status": "failed", "code": "internal-error"})
    );
    let view = session.view().unwrap();
    assert_eq!(
        (
            view["loop"]["status"].as_str(),
            view["loop"]["nextAt"].as_str()
        ),
        (Some("waiting"), Some(AT_11))
    );
    clock.at(AT_11);
    assert_eq!(clock.fire_due(), 1);
    assert_eq!(
        round_handle(&session, &round_id(1)).await.wait().await,
        json!({"status": "completed", "output": {"round": 2}})
    );
    // 失败的一轮不在原地重试:下一轮就是下一个固定时点。
    assert_eq!(*seen.lock().unwrap(), vec![1, 2]);
    let view = session.view().unwrap();
    assert_eq!(
        (
            view["loop"]["status"].as_str(),
            view["loop"]["rounds"].as_i64()
        ),
        (Some("waiting"), Some(2))
    );
    assert_eq!(view["status"], "completed");
    server.close().await;
}

#[tokio::test]
async fn a_round_that_outlives_its_deadline_waits_for_the_next_point() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let started = Arc::new(Latch::default());
    let blocked = Arc::new(Latch::default());
    let advance: Advance = {
        let (started, blocked) = (Arc::clone(&started), Arc::clone(&blocked));
        Arc::new(move |_checkpoint: Value, ctx: WorkflowContext| {
            let (started, blocked) = (Arc::clone(&started), Arc::clone(&blocked));
            Box::pin(async move {
                ctx.save(json!({"phase": 1}))?;
                started.open();
                blocked.wait().await;
                ctx.finish(json!({"done": true}))
            })
        })
    };
    // 单轮期限 2 分钟,从该轮接纳起算。
    let channel = loop_channel(advance, None, Some(120_000));
    let server = assemble(
        data_dir.path(),
        channel,
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    let submission = session.submit("r1", "daily").unwrap();
    started.wait_started().await;
    // 期限从该轮接纳起算:10:00 + 120000ms。
    let admitted = records(data_dir.path(), &session, "input:").remove(0);
    assert_eq!(
        admitted["deadlineAt"].as_str(),
        Some("2026-01-01T10:02:00.000Z")
    );
    clock.at("2026-01-01T10:05:00.000Z");
    blocked.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "failed", "code": "deadline"})
    );
    // 到期收尾后不立即重试整个流程,只等下一个固定时点。
    let view = session.view().unwrap();
    assert_eq!(
        (
            view["loop"]["status"].as_str(),
            view["loop"]["nextAt"].as_str()
        ),
        (Some("waiting"), Some(AT_11))
    );
    server.close().await;
}

// ---- 接纳边界与失败 -----------------------------------------------------

#[tokio::test]
async fn a_session_created_but_never_submitted_reopens() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let channel = loop_channel(finish_with_round(), None, None);
    let session_id = Uuid::new_v4().to_string();
    let server = assemble(
        data_dir.path(),
        channel.clone(),
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let session = open(&server, &session_id).await;
    // 创建只保存锁定配置:没有调度记录,也没有检查点。
    assert!(records(data_dir.path(), &session, "loop").is_empty());
    assert!(records(data_dir.path(), &session, "workflow").is_empty());
    server.close().await;
    let reopened = assemble(
        data_dir.path(),
        channel,
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let restored = open(&reopened, &session_id).await;
    let view = restored.view().unwrap();
    assert_eq!(view["status"], "open");
    assert!(view["loop"].is_null());
    assert_eq!(
        restored.submit("r1", "daily").unwrap().wait().await,
        json!({"status": "completed", "output": {"round": 1, "scheduledAt": START}})
    );
    assert_eq!(restored.view().unwrap()["loop"]["anchorAt"], START);
    assert_eq!(clock.alive(), vec![AT_11.to_owned()]);
    reopened.close().await;
}

#[tokio::test]
async fn reserved_prefix_and_second_external_inputs_are_rejected() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let server = assemble(
        data_dir.path(),
        loop_channel(finish_with_round(), None, None),
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    // 外部提交不得声称保留前缀,也不以其身份创建定时输入。
    assert_eq!(
        session.submit(&round_id(1), "daily").err().unwrap().code,
        "invalid-request-id"
    );
    assert!(records(data_dir.path(), &session, "loop").is_empty());
    session.submit("r1", "daily").unwrap().wait().await;
    assert_eq!(
        session.submit("r2", "other").err().unwrap().code,
        "input-limit"
    );
    // 已存在 ID 的幂等路径只返回原记录,不重启调度、不改固定输入。
    assert_eq!(
        session.submit("r1", "changed").unwrap().wait().await,
        json!({"status": "completed", "output": {"round": 1, "scheduledAt": START}})
    );
    assert_eq!(
        ids(data_dir.path(), &session, "input:"),
        BTreeSet::from(["input:r1".to_owned()])
    );
    let fixed: Vec<Value> = records(data_dir.path(), &session, "input:");
    assert_eq!(fixed.last().unwrap()["content"], "daily");
    assert_eq!(
        records(data_dir.path(), &session, "loop").len(),
        2,
        "接纳与收尾各一次调度 revision"
    );
    assert_eq!(clock.alive(), vec![AT_11.to_owned()]);
    server.close().await;
}

#[tokio::test]
async fn schedule_is_blocked_when_a_round_cannot_be_initialized() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let parses = Arc::new(Mutex::new(0usize));
    let initial: Initial = {
        let parses = Arc::clone(&parses);
        Arc::new(move |content: &str| {
            let mut count = parses.lock().unwrap();
            *count += 1;
            if *count > 1 {
                return Err(Error::new("invalid-input", 400));
            }
            Ok(json!({"question": content}))
        })
    };
    let server = assemble(
        data_dir.path(),
        loop_channel(finish_with_round(), Some(initial), None),
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    session.submit("r1", "daily").unwrap().wait().await;
    // 第二轮 initial 失败:不产生半初始化轮次,只保存调度阻塞原因。
    clock.at(AT_11);
    assert_eq!(clock.fire_due(), 1);
    assert_eq!(
        ids(data_dir.path(), &session, "input:"),
        BTreeSet::from(["input:r1".to_owned()])
    );
    let view = session.view().unwrap();
    assert_eq!(
        (
            view["loop"]["status"].as_str(),
            view["loop"]["blocked"].as_str()
        ),
        (Some("blocked"), Some("invalid-input"))
    );
    assert!(clock.alive().is_empty(), "受阻的调度不装定时器");
    // 受阻不因重启自动清除:定时器不自行重试,权限/实现仍有效才由宿主恢复。
    let session_id = session.session_id().to_owned();
    server.close().await;
    clock.at(AT_12);
    let reopened = assemble(
        data_dir.path(),
        loop_channel(finish_with_round(), None, None),
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let restored = open(&reopened, &session_id).await;
    restored.recover().unwrap();
    assert_eq!(restored.view().unwrap()["loop"]["status"], "blocked");
    assert!(clock.alive().is_empty());
    assert_eq!(
        ids(data_dir.path(), &restored, "input:"),
        BTreeSet::from(["input:r1".to_owned()])
    );
    // 受阻仍可查询与取消。
    assert_eq!(
        restored.cancel(CancelOptions::default()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(restored.view().unwrap()["loop"]["status"], "stopped");
    reopened.close().await;
}

// ---- 同批持久性与受阻授权 ----------------------------------------------

/// 一轮的终态与它留下的调度 revision 必须在同一批:重放不能出现"轮已收尾而
/// 调度仍指向它"。
#[tokio::test]
async fn a_round_terminal_and_its_schedule_advance_commit_in_one_batch() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let server = assemble(
        data_dir.path(),
        loop_channel(finish_with_round(), None, None),
        ScriptProtocol::new(&[]),
        vec![plain_fetch()],
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    session.submit("r1", "daily").unwrap().wait().await;
    clock.at(AT_11);
    assert_eq!(clock.fire_due(), 1);
    assert_eq!(
        round_handle(&session, &round_id(1)).await.wait().await,
        json!({"status": "completed", "output": {"round": 2, "scheduledAt": AT_11}})
    );
    let settled = batches_with(data_dir.path(), &session, "input:")
        .into_iter()
        .filter(|ids| ids.iter().any(|id| id == "input:loop-1767265200000"))
        .last()
        .unwrap();
    assert!(
        settled.contains(&"loop".to_owned()),
        "收尾批必须带上调度 revision: {settled:?}"
    );
    // 该批之后不再有把 `active` 指向这一轮的调度。
    let last = records(data_dir.path(), &session, "loop").pop().unwrap();
    assert_eq!(
        (
            last["active"].as_str(),
            last["rounds"].as_i64(),
            last["nextAt"].as_str()
        ),
        (None, Some(2), Some(AT_12))
    );
    server.close().await;
}

/// 定时唤醒前授权已不可确认:不产生半初始化轮次,只保存受阻原因。
#[tokio::test]
async fn an_uncertain_authorization_at_the_point_blocks_the_schedule() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let allowed = Arc::new(AtomicBool::new(true));
    let decides = Arc::clone(&allowed);
    let channel = loop_channel(finish_with_round(), None, None);
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize: Arc::new(move |access: &Value| {
            // create/read/cancel 仍可:只有执行授权变为不可确认。
            if access["action"] == "execute" && !decides.load(Ordering::SeqCst) {
                return Decision::Unknown;
            }
            Decision::Allow
        }),
        resolve_credential: secret(),
        protocol: Some(ScriptProtocol::new(&[])),
        mcp_sources: Vec::new(),
        registered_tools: vec![plain_fetch()],
    })
    .unwrap();
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    session.submit("r1", "daily").unwrap().wait().await;
    allowed.store(false, Ordering::SeqCst);
    clock.at(AT_11);
    assert_eq!(clock.fire_due(), 1);
    let view = session.view().unwrap();
    assert_eq!(
        (
            view["loop"]["status"].as_str(),
            view["loop"]["blocked"].as_str()
        ),
        (Some("blocked"), Some("authorization-unavailable"))
    );
    assert_eq!(
        ids(data_dir.path(), &session, "input:"),
        BTreeSet::from(["input:r1".to_owned()]),
        "受阻时不产生半初始化轮次"
    );
    assert!(clock.alive().is_empty(), "受阻的调度不装定时器");
    // 授权恢复后也不由定时器自动重试:查询与取消仍可用。
    clock.at(AT_12);
    assert_eq!(clock.fire_due(), 0);
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(session.view().unwrap()["loop"]["status"], "stopped");
    server.close().await;
}

/// 已接纳的一轮在执行中遇到授权不明:该轮落 blocked 检查点,调度保持受阻,
/// 不因到期或定时器自动重试清除(根 spec「授权不明期间本轮到期」)。
#[tokio::test]
async fn a_round_blocked_during_execution_keeps_the_schedule_blocked() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let gate = Arc::new(Gate::default());
    let tool = fetch_tool(gate.execute());
    let started = Arc::new(Latch::default());
    let advance: Advance = {
        let started = Arc::clone(&started);
        Arc::new(move |_checkpoint: Value, ctx: WorkflowContext| {
            let started = Arc::clone(&started);
            Box::pin(async move {
                ctx.save(json!({"phase": 1}))?;
                started.open();
                let candidate = ctx.investigate("k", "probe", Some("material")).await?;
                ctx.finish(candidate)
            })
        })
    };
    let executing = Arc::new(AtomicBool::new(true));
    let decides = Arc::clone(&executing);
    let channel = loop_channel(advance, None, Some(300_000));
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize: Arc::new(move |access: &Value| {
            if access["action"] == "execute" && !decides.load(Ordering::SeqCst) {
                return Decision::Unknown;
            }
            Decision::Allow
        }),
        resolve_credential: secret(),
        protocol: Some(ScriptProtocol::new(&[tool_result(&[(
            "fetch",
            r#"{"q": "x"}"#,
        )])])),
        mcp_sources: Vec::new(),
        registered_tools: vec![tool],
    })
    .unwrap();
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    let submission = session.submit("r1", "daily").unwrap();
    gate.started.wait_started().await;
    // 撤权发生在该轮执行途中:释放门控后它的下一次提交按授权不明收束。
    executing.store(false, Ordering::SeqCst);
    started.wait_started().await;
    gate.release.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    let view = session.view().unwrap();
    assert_eq!(
        (
            view["loop"]["status"].as_str(),
            view["loop"]["blocked"].as_str()
        ),
        (Some("blocked"), Some("authorization-unavailable"))
    );
    assert_eq!(view["loop"]["nextAt"], AT_11, "受阻不清除也不推进调度");
    assert!(clock.alive().is_empty(), "受阻的调度不装定时器");
    // 权限不自动恢复:跨过下一时点也不派发新的轮;该轮自己的检查点保留。
    clock.at(AT_12);
    assert_eq!(clock.fire_due(), 0);
    assert_eq!(
        ids(data_dir.path(), &session, "input:"),
        BTreeSet::from(["input:r1".to_owned()])
    );
    assert_eq!(session.view().unwrap()["loop"]["status"], "blocked");
    // 该轮 blocked 终态与调度受阻 revision 落在同一批(不是两条各自落盘)。
    let blocked_batch = batches(data_dir.path(), &session)
        .into_iter()
        .find(|batch| {
            batch
                .iter()
                .any(|change| change["id"] == "input:r1" && change["value"]["status"] == "blocked")
        })
        .expect("该轮应有 blocked 终态批");
    assert!(
        blocked_batch.iter().any(|change| change["id"] == "loop"),
        "受阻批必须带上调度 revision: {blocked_batch:?}"
    );
    // 受阻仍可显式取消:该轮按 cancelled 收尾,调度同时结束未来触发。
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap()["status"],
        "cancelled"
    );
    assert_eq!(session.view().unwrap()["loop"]["status"], "stopped");
    server.close().await;
}

// ---- j) 声明校验 --------------------------------------------------------

#[tokio::test]
async fn loop_channel_declaration_validation() {
    let _serial = CLOCK_LOCK.lock().await;
    let idle: Advance =
        Arc::new(|_checkpoint: Value, _ctx: WorkflowContext| Box::pin(async { Ok(()) }));
    let initial: Initial = Arc::new(|content: &str| Ok(json!(content)));
    let read_output: ValidateOutput = Arc::new(|output: &Value, _state: &Value| Ok(output.clone()));
    let declare = |name: &str,
                   version: &str,
                   interval_ms: u64,
                   configurations: Vec<WorkflowConfiguration>,
                   timeout_ms: Option<u64>| {
        define_loop_channel(LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: name.into(),
            version: version.into(),
            interval_ms,
            configurations,
            timeout_ms,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial: initial.clone(),
            advance: idle.clone(),
            read_output: None,
            delegation: None,
        })
    };
    let code = |declared: Result<LoopChannel, Error>| declared.err().unwrap().code;
    // intervalMs 必须是正的安全整数。
    assert_eq!(
        code(declare("tick", "1", 0, configurations(), None)),
        "invalid-channel"
    );
    assert_eq!(
        code(declare("tick", "1", u64::MAX, configurations(), None)),
        "invalid-channel"
    );
    assert_eq!(
        code(declare(
            "-tick",
            "1",
            HOUR_MS as u64,
            configurations(),
            None
        )),
        "invalid-channel-id"
    );
    assert_eq!(
        code(declare("tick", "", HOUR_MS as u64, configurations(), None)),
        "invalid-channel"
    );
    // 至少一个命名配置,且沿用 workflow 的配置冻结规则。
    assert_eq!(
        code(declare("tick", "1", HOUR_MS as u64, Vec::new(), None)),
        "invalid-channel"
    );
    assert_eq!(
        code(declare(
            "tick",
            "1",
            HOUR_MS as u64,
            vec![configuration("bad name", None, Vec::new())],
            None
        )),
        "invalid-channel"
    );
    assert_eq!(
        code(declare(
            "tick",
            "1",
            HOUR_MS as u64,
            vec![configuration(
                "probe",
                Some(json!({"type": "string"})),
                Vec::new()
            )],
            None
        )),
        "invalid-channel"
    );
    // 轮限额只接受正的安全整数;排队/打断这类别的 channel 的声明在 Rust 里不可表达。
    assert_eq!(
        code(declare(
            "tick",
            "1",
            HOUR_MS as u64,
            configurations(),
            Some(0)
        )),
        "invalid-limits"
    );
    let defined = declare("tick", "1", HOUR_MS as u64, configurations(), Some(120_000)).unwrap();
    assert_eq!(
        (defined.kind(), defined.interval_ms, defined.timeout_ms),
        ("loop", HOUR_MS as u64, Some(120_000))
    );
    assert_eq!(
        defined.configuration("probe").unwrap().tools,
        Some(vec!["fetch".to_owned()])
    );
    assert!(defined.configuration("ask").unwrap().end.is_none());
    assert!(defined.configuration("nope").is_none());
    // loop 与 workflow 共用同一套命名配置声明。
    assert!(
        define_workflow_channel(WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "flow".into(),
            version: "1".into(),
            configurations: configurations(),
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial,
            advance: idle,
            read_output: Some(read_output),
            delegation: None,
            timeout_ms: None,
        })
        .is_ok()
    );
}

// ---- k) loop 轮的委派接线:每轮调查是委派树第 0 代父级 --------------------

const ROUND_MARKER: &str = "Round probe.";
const SCOUT_MARKER: &str = "Scout material.";

/// 一项的结果来源:固定事件,或按当前请求(含它的前缀与历史)动态构造。
enum Builder {
    Fixed(Value),
    Built(Arc<dyn Fn(&Value) -> Value + Send + Sync>),
}

impl Builder {
    fn build(&self, request: &Value) -> Value {
        match self {
            Self::Fixed(result) => result.clone(),
            Self::Built(build) => build(request),
        }
    }
}

/// lane 的一项:结果可直接给出,或先过一道门(建模"在途"采样)。
struct LaneItem {
    gate: Option<Arc<Latch>>,
    result: Builder,
}

fn plain(result: Value) -> LaneItem {
    LaneItem {
        gate: None,
        result: Builder::Fixed(result),
    }
}

fn gated(gate: Arc<Latch>, result: Value) -> LaneItem {
    LaneItem {
        gate: Some(gate),
        result: Builder::Fixed(result),
    }
}

/// 按当前请求构造结果的一项:child 先读自己的前缀再调用时用它。
fn dynamic(build: impl Fn(&Value) -> Value + Send + Sync + 'static) -> LaneItem {
    LaneItem {
        gate: None,
        result: Builder::Built(Arc::new(build)),
    }
}

/// 一个对话的脚本案 lane;同时记录它的每次请求(工具面断言用)。
struct Lane {
    items: Mutex<VecDeque<LaneItem>>,
    requests: Mutex<Vec<Value>>,
}

impl Lane {
    fn new(items: Vec<LaneItem>) -> Arc<Self> {
        Arc::new(Self {
            items: Mutex::new(items.into_iter().collect()),
            requests: Mutex::new(Vec::new()),
        })
    }

    /// 这一 lane 收到的第一个请求里模型可见的工具名。
    fn tool_names(&self) -> Vec<String> {
        let requests = self.requests.lock().unwrap();
        requests
            .first()
            .and_then(|request| request["payload"]["tools"].as_array())
            .into_iter()
            .flatten()
            .filter_map(|spec| spec["name"].as_str().map(str::to_owned))
            .collect()
    }
}

/// 按系统前缀把每次流路由到标记匹配的对话 lane;空 lane 即报错,不静默续行。
struct LaneRouter {
    lanes: Vec<(&'static str, Arc<Lane>)>,
}

impl LaneRouter {
    fn new(lanes: Vec<(&'static str, Arc<Lane>)>) -> Arc<Self> {
        Arc::new(Self { lanes })
    }
}

#[async_trait]
impl Protocol for LaneRouter {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let marker = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        for (key, lane) in &self.lanes {
            if !marker.contains(key) {
                continue;
            }
            lane.requests.lock().unwrap().push(request.clone());
            let item = lane
                .items
                .lock()
                .unwrap()
                .pop_front()
                .expect("scripted lane exhausted");
            return Ok(Box::pin(futures_util::stream::once(async move {
                if let Some(gate) = &item.gate {
                    gate.wait().await;
                }
                Ok(item.result.build(&request))
            })));
        }
        Err(Error::new("unknown-lane", 500))
    }
}

fn create_call(key: &str, target: &str, material: &str) -> Value {
    tool_result(&[(
        "conversation_create",
        &json!({"key": key, "target": target, "material": material}).to_string(),
    )])
}

fn end_call(answer: &str) -> Value {
    tool_result(&[("end", &json!({"answer": answer}).to_string())])
}

fn observe_wait() -> Value {
    tool_result(&[("conversation_observe", r#"{"wait": true}"#)])
}

/// 轮询一个已提交事实;超时即失败,不挂起。
async fn until(check: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !check() {
        assert!(
            std::time::Instant::now() < deadline,
            "condition not reached in time"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// 一个声明了委派能力的 loop channel:`probe` 配置跑轮调查,`scout` 是 child 目标。
fn loop_round_channel(delegation: Option<Delegation>, advance: Advance) -> Channel {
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
            instructions: ROUND_MARKER.into(),
            end: Some(end_schema()),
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
        delegation,
    })
    .unwrap()
    .into()
}

/// 场景共用的委派声明:第 0 代是轮调查,maxGeneration 1 让 child 不再看到 create。
fn scout_delegation() -> Option<Delegation> {
    Some(Delegation {
        max_generation: 1,
        max_children: 2,
        targets: vec![WorkflowConfiguration {
            name: "scout".into(),
            model: "prov/text".into(),
            instructions: SCOUT_MARKER.into(),
            end: Some(end_schema()),
            ..Default::default()
        }],
    })
}

/// 调查到 `end` 再收尾的 advance:各场景共用,证明接线不改变轮的推进。
fn investigate_and_finish() -> Advance {
    Arc::new(|_checkpoint: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            let candidate = ctx.investigate("k", "probe", Some("material")).await?;
            ctx.finish(candidate)
        })
    })
}

/// child 前缀里声明的父 conversationId(调查与 child 靠它互寻)。
fn parent_id_of(request: &Value) -> String {
    let prefix = request["payload"]["messages"][0]["content"]
        .as_str()
        .unwrap_or_default();
    let at = prefix
        .find("parent conversation ID is ")
        .expect("identity line")
        + "parent conversation ID is ".len();
    prefix[at..]
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '-')
        .next()
        .unwrap_or_default()
        .to_owned()
}

/// 一个前缀下的最新记录值(同一 id 取最后一次 revision)。
fn latest(data_dir: &Path, session: &Session, prefix: &str) -> Vec<(String, Value)> {
    let mut latest: Vec<(String, Value)> = Vec::new();
    for change in journal_changes(data_dir, session) {
        let id = change["id"].as_str().unwrap_or_default().to_owned();
        if id.starts_with(prefix) {
            latest.retain(|(existing, _)| *existing != id);
            latest.push((id, change["value"].clone()));
        }
    }
    latest.sort_by(|left, right| left.0.cmp(&right.0));
    latest
}

/// 1) 轮内调查监督一个委派 child:create、child send 材料、observe(wait) 等
///    收尾、parent 的 end 候选在 child 收尾后才提交。
#[tokio::test]
async fn a_round_investigation_supervises_a_delegated_child() {
    let _serial = CLOCK_LOCK.lock().await;
    let data_dir = TempDir::new();
    let round = Lane::new(vec![
        plain(create_call("c", "scout", "find it")),
        plain(observe_wait()),
        plain(end_call("done")),
        plain(end_call("done")),
    ]);
    let scout = Lane::new(vec![
        dynamic(|request: &Value| {
            let parent = parent_id_of(request);
            tool_result(&[(
                "conversation_message",
                &json!({"mode": "send", "conversationId": parent, "content": "deep fact"})
                    .to_string(),
            )])
        }),
        plain(end_call("dug")),
    ]);
    let router = LaneRouter::new(vec![
        (ROUND_MARKER, Arc::clone(&round)),
        (SCOUT_MARKER, scout.clone()),
    ]);
    let server = assemble(
        data_dir.path(),
        loop_round_channel(scout_delegation(), investigate_and_finish()),
        router,
        Vec::new(),
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    assert_eq!(
        session.submit("r1", "daily").unwrap().wait().await,
        json!({"status": "completed", "output": {"answer": "done"}})
    );

    // 工具面:第 0 代轮调查看到四个协调工具 + read_artifact + end。
    assert_eq!(
        round.tool_names(),
        vec![
            "conversation_create".to_owned(),
            "conversation_observe".to_owned(),
            "conversation_cancel".to_owned(),
            "conversation_message".to_owned(),
            "read_artifact".to_owned(),
            "end".to_owned(),
        ]
    );
    // 第 1 代 child 不再看到 create。
    assert_eq!(
        scout.tool_names(),
        vec![
            "conversation_observe".to_owned(),
            "conversation_cancel".to_owned(),
            "conversation_message".to_owned(),
            "read_artifact".to_owned(),
            "end".to_owned(),
        ]
    );

    // child 记录:归属本轮调查(轮命名空间下的记录 id),第 1 代,候选来自它的 end。
    let children = latest(data_dir.path(), &session, "conversation:child:");
    assert_eq!(children.len(), 1);
    let child = &children[0].1;
    assert_eq!(child["generation"], 1);
    assert_eq!(child["status"], "completed");
    assert_eq!(child["candidate"], json!({"answer": "dug"}));
    assert_eq!(
        child["parent"]["conversationKey"],
        "conversation:investigation:r1:k"
    );

    // child 投递的材料在调查的边界被消费,收件箱条目同批转 consumed。
    let consumed = journal_changes(data_dir.path(), &session)
        .into_iter()
        .any(|change| {
            change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("message:"))
                && change["value"]["role"] == "user"
                && change["value"]["content"]
                    .as_str()
                    .is_some_and(|text| text.contains("deep fact"))
        });
    assert!(consumed, "轮调查消费了 child 投递的材料");
    let inbox: Vec<Value> = latest(data_dir.path(), &session, "inbox:")
        .into_iter()
        .map(|(_, value)| value)
        .collect();
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0]["delivery"], "consumed");

    // 轮交付后调度回到等待,下一时点照常。
    assert_eq!(session.view().unwrap()["loop"]["status"], "waiting");
    server.close().await;
}

/// 2) 停止级联收束轮内 child 子树:同一批携带停止决定、轮终态、child 与调查闭合。
#[tokio::test]
async fn a_loop_stop_cascades_the_round_child_subtree() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let gate = Arc::new(Latch::default());
    let round = Lane::new(vec![
        plain(create_call("c", "scout", "find it")),
        gated(Arc::clone(&gate), end_call("never")),
    ]);
    let scout = Lane::new(vec![gated(Arc::clone(&gate), end_call("never"))]);
    let router = LaneRouter::new(vec![(ROUND_MARKER, round), (SCOUT_MARKER, scout)]);
    let server = assemble(
        data_dir.path(),
        loop_round_channel(scout_delegation(), investigate_and_finish()),
        router,
        Vec::new(),
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    let submission = session.submit("r1", "daily").unwrap();
    until(|| !latest(data_dir.path(), &session, "conversation:child:").is_empty()).await;

    let cancelling = Arc::clone(&session);
    let cancel_task =
        tokio::spawn(async move { cancelling.cancel(CancelOptions::default()).await });
    assert_eq!(submission.wait().await, json!({"status": "cancelled"}));
    tokio::time::timeout(Duration::from_secs(10), cancel_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    gate.open();

    let (child_key, child) = latest(data_dir.path(), &session, "conversation:child:")
        .pop()
        .unwrap();
    assert_eq!(
        (child["status"].as_str(), child["code"].as_str()),
        (Some("cancelled"), Some("cancelled"))
    );
    // 取消批原子携带停止决定、轮终态、child 子树与调查收尾检查点及调度结束。
    let cancel_batch = batches(data_dir.path(), &session)
        .into_iter()
        .find(|batch| batch.iter().any(|change| change["id"] == "stop"))
        .expect("the stop decision batch");
    let ids_in_batch: Vec<&str> = cancel_batch
        .iter()
        .filter_map(|change| change["id"].as_str())
        .collect();
    for expected in ["stop", "input:r1", child_key.as_str(), "workflow", "loop"] {
        assert!(
            ids_in_batch.contains(&expected),
            "取消批缺 {expected}: {ids_in_batch:?}"
        );
    }
    // 停止优先于到期:不再有定时器,跨过下一时点也不产生新一轮。
    let view = session.view().unwrap();
    assert_eq!(view["loop"]["status"], "stopped");
    assert!(clock.alive().is_empty());
    clock.at(AT_12);
    assert_eq!(clock.fire_due(), 0);
    assert_eq!(
        ids(data_dir.path(), &session, "input:"),
        BTreeSet::from(["input:r1".to_owned()])
    );
    server.close().await;
}

/// 3) 冷恢复收养轮内 child 子树:重开收养 working child,recover 以
///    result-unknown 级联收束,轮从检查点续行并完成,下一时点照常装表。
#[tokio::test]
async fn a_cold_reopen_adopts_the_round_child_subtree() {
    let _serial = CLOCK_LOCK.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let gate = Arc::new(Latch::default());
    let round = Lane::new(vec![
        plain(create_call("c", "scout", "find it")),
        gated(Arc::clone(&gate), end_call("never")),
    ]);
    let scout = Lane::new(vec![gated(Arc::clone(&gate), end_call("never"))]);
    let router = LaneRouter::new(vec![(ROUND_MARKER, round), (SCOUT_MARKER, scout)]);
    let channel = loop_round_channel(scout_delegation(), investigate_and_finish());
    let first = assemble(data_dir.path(), channel.clone(), router, Vec::new());
    let session = open(&first, &session_id).await;
    session.submit("r1", "daily").unwrap();
    until(|| !latest(data_dir.path(), &session, "conversation:child:").is_empty()).await;
    // 打断:child 与轮调查都在途;关闭不是业务取消,检查点保持 active。
    first.close().await;
    let child = latest(data_dir.path(), &session, "conversation:child:")
        .pop()
        .unwrap()
        .1;
    assert_eq!(child["status"], "working");
    let checkpoint = latest(data_dir.path(), &session, "workflow")
        .pop()
        .unwrap()
        .1;
    assert_eq!(checkpoint["investigations"]["k"]["status"], "active");

    // 重开:收养把 working child 随恢复收束;续行不复用旧 child。
    let resumed = Lane::new(vec![plain(end_call("late"))]);
    let reopened = assemble(
        data_dir.path(),
        channel,
        LaneRouter::new(vec![(ROUND_MARKER, resumed)]),
        Vec::new(),
    );
    let restored = open(&reopened, &session_id).await;
    assert!(restored.recover().unwrap());
    assert_eq!(
        session_handle(&restored, "r1").await.wait().await,
        json!({"status": "completed", "output": {"answer": "late"}})
    );

    let (old_child_key, old_child) = latest(data_dir.path(), &session, "conversation:child:")
        .pop()
        .unwrap();
    assert_eq!(
        (old_child["status"].as_str(), old_child["code"].as_str()),
        (Some("cancelled"), Some("result-unknown"))
    );
    let settled = latest(data_dir.path(), &session, "workflow")
        .pop()
        .unwrap()
        .1;
    assert_eq!(
        settled["investigations"]["k"],
        json!({
            "conversationKey": "conversation:investigation:r1:k",
            "status": "completed",
            "candidate": {"answer": "late"}
        })
    );
    // 旧 child 的级联收束先于本轮完成提交。
    let batch_index_of = |record_id: &str, status: &str| -> usize {
        batches(data_dir.path(), &session)
            .into_iter()
            .position(|batch| {
                batch
                    .iter()
                    .any(|change| change["id"] == record_id && change["value"]["status"] == status)
            })
            .unwrap_or_else(|| panic!("no {status} batch for {record_id}"))
    };
    assert!(
        batch_index_of(&old_child_key, "cancelled") < batch_index_of("input:r1", "completed"),
        "旧 child 的级联收束先于本轮完成提交"
    );
    // 续行完成后调度照常装上下一时点。
    assert_eq!(clock.alive(), vec![AT_11.to_owned()]);
    reopened.close().await;
}

/// 4) 未声明委派的轮调查仍拒绝委派调用:conversation_create 按 tool-not-allowed
///    拒绝,不产生 child,轮本身照常完成(F6 行为不变的 loop 回归)。
#[tokio::test]
async fn an_undeclared_loop_round_rejects_delegation_calls() {
    let _serial = CLOCK_LOCK.lock().await;
    let data_dir = TempDir::new();
    let round = Lane::new(vec![
        plain(create_call("c", "scout", "find it")),
        plain(end_call("done")),
    ]);
    let router = LaneRouter::new(vec![(ROUND_MARKER, round.clone())]);
    let server = assemble(
        data_dir.path(),
        loop_round_channel(None, investigate_and_finish()),
        router,
        Vec::new(),
    );
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    assert_eq!(
        session.submit("r1", "daily").unwrap().wait().await,
        json!({"status": "completed", "output": {"answer": "done"}})
    );
    // 工具面不含协调工具;伪造的 create 调用被拒。
    assert_eq!(
        round.tool_names(),
        vec!["read_artifact".to_owned(), "end".to_owned()]
    );
    let calls: Vec<Value> = latest(data_dir.path(), &session, "call:")
        .into_iter()
        .map(|(_, value)| value)
        .filter(|call| call["name"] == "conversation_create")
        .collect();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["error"]["code"], "tool-not-allowed");
    assert!(latest(data_dir.path(), &session, "conversation:child:").is_empty());
    server.close().await;
}
