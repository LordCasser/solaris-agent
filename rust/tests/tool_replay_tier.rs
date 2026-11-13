//! replay 档位决定派发前登记时机(§ 派发前登记时机由 replay 声明决定)。
//!
//! 崩溃窗口用 session 自己的关闭语义复现:`close` 取消在途执行、等待结算,
//! 但不写停止裁决也不写终态,盘上留下的正是被杀进程留下的形状。冷服务器从
//! 同一卷重开,只读公开工具事实;协议与执行计数证明恢复既没有重采样也没有
//! 重派发。停止窗口走真实 `cancel`:决定落盘后由停止批闭合未配对调用,
//! 收尾只能读已经写下的派发事实。
//!
//! 两档的区别只在**进入 `execute` 之前**是否已有记录:声明 `unsafe` 的调用在
//! 派发前就登记为 running,声明 `safe` 的调用执行前什么都没写下。一旦 `execute`
//! 已经进入,两档在崩溃、取消、停止与期限下留下同一个形状——已派发、结果未知、
//! 材料保留;`not-executed` 只属于确实没有进入 `execute` 的调用。两档都不被恢复
//! 自动重做。
//!
//! 自带替身与临时目录,不与其他集成测试二进制共享代码。

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    ActivityQuery, AgentServer, CancelOptions, Channel, Decision, Error, Execute,
    InteractiveChannel, ModelStream, Protocol, Replay, ServerOptions, Session, ToolDefinition,
    ToolFactsQuery, define_interactive_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);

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

fn channel() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["fetch".into()]),
        ..Default::default()
    })
    .unwrap()
    .into()
}

/// 一次采样一个事件;计数用于证明恢复路径零重采样。
struct Script {
    events: Mutex<VecDeque<Value>>,
    calls: AtomicUsize,
}

impl Script {
    fn new(events: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(events.into()),
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let event = self
            .events
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| json!({"type": "result", "text": "done", "stop": "stop"}));
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(event) },
        )))
    }
}

/// 模型的一批取数工具调用:串行批次,`count` 项按声明序逐项派发。
fn fetch_calls(count: usize) -> Value {
    let calls: Vec<Value> = (0..count)
        .map(|index| {
            json!({"id": format!("call_{index}"), "name": "fetch",
                "arguments": "{\"resource\":\"rates\"}"})
        })
        .collect();
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": calls})
}

/// 取数工具:进入 execute 就挂起,直到进程终止把它丢掉。
struct Probe {
    replay: Replay,
    entered: Notify,
    /// 从不放行:挂住的执行体只由进程终止丢弃。
    hold: Notify,
    executed: Arc<AtomicUsize>,
}

impl Probe {
    fn new(replay: Replay, executed: Arc<AtomicUsize>) -> Arc<Self> {
        Arc::new(Self {
            replay,
            entered: Notify::new(),
            hold: Notify::new(),
            executed,
        })
    }

    fn definition(self: &Arc<Self>) -> ToolDefinition {
        ToolDefinition {
            name: "fetch".into(),
            description: "Fetch one resource.".into(),
            parameters: json!({
                "type": "object",
                "properties": {"resource": {"type": "string"}},
                "required": ["resource"],
            }),
            parse: None,
            execute: self.execute(),
            to_model: None,
            sources: vec!["rates".into()],
            replay: self.replay,
        }
    }

    fn execute(self: &Arc<Self>) -> Execute {
        let probe = Arc::clone(self);
        Arc::new(move |context| {
            probe.executed.fetch_add(1, Ordering::SeqCst);
            let probe = Arc::clone(&probe);
            Box::pin(async move {
                // 外部动作已经开始;进程在此终止时只剩盘上已经写下的事实。
                probe.entered.notify_one();
                probe.hold.notified().await;
                Ok(context["arguments"].clone())
            })
        })
    }

    /// 等这次执行真的进入 `execute`。
    async fn entered(&self) {
        tokio::time::timeout(WAIT, self.entered.notified())
            .await
            .expect("the tool must reach execute");
    }
}

fn server(directory: &Path, protocol: Arc<Script>, tool: ToolDefinition) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: directory.to_path_buf(),
        channels: vec![channel()],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: vec![tool],
    })
    .unwrap()
}

async fn session(server: &AgentServer, id: &str) -> Arc<Session> {
    server
        .create_session("chat", id, principal(), None)
        .await
        .unwrap()
}

/// 主 conversation 的 id:持久记录里没有 parent 的那一条。
fn conversation(session: &Session) -> String {
    session.activity(ActivityQuery::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .into()
}

/// 输入 `request` 的公开工具事实。
fn facts(session: &Session, request: &str, conversation: &str) -> Vec<Value> {
    session
        .tool_facts(ToolFactsQuery {
            request_id: request,
            conversation_id: Some(conversation),
            ..Default::default()
        })
        .unwrap()["items"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

/// 卷上每个调用一条记录:取它最后一次写下的终值,按首次出现的顺序。
fn call_records(directory: &Path, id: &str) -> Vec<Value> {
    let mut order: Vec<String> = Vec::new();
    let mut latest: std::collections::BTreeMap<String, Value> = std::collections::BTreeMap::new();
    for row in std::fs::read_to_string(directory.join("chat").join(format!("{id}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
    {
        for change in row["changes"].as_array().cloned().unwrap_or_default() {
            let key = change["id"].as_str().unwrap_or_default().to_owned();
            if !key.starts_with("call:") {
                continue;
            }
            let reference = change["value"]["callRef"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            if latest
                .insert(reference.clone(), change["value"].clone())
                .is_none()
            {
                order.push(reference);
            }
        }
    }
    order
        .into_iter()
        .map(|reference| latest.remove(&reference).unwrap())
        .collect()
}

/// 一次崩溃窗口:派发后崩溃 → 冷开读到的事实 → 显式恢复后的事实。
struct Crash {
    /// 崩溃窗口里盘上已有的 call 记录。
    written: Vec<Value>,
    /// 冷开、恢复之前读到的公开工具事实。
    cold: Vec<Value>,
    /// 显式恢复之后读到的公开工具事实。
    recovered: Vec<Value>,
    /// 显式恢复之后卷上的终值记录。
    settled: Vec<Value>,
    /// 取数工具的真实执行次数。
    executed: usize,
    /// 冷服务器上的模型调用次数。
    sampling: usize,
}

/// 一批 `count` 项串行派发的崩溃窗口:第一项进入 `execute` 后进程终止,
/// 它之后的项停在派发之前。
async fn crash_window(replay: Replay, count: usize) -> Crash {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let executed = Arc::new(AtomicUsize::new(0));
    let probe = Probe::new(replay, Arc::clone(&executed));
    let first = server(
        directory.path(),
        Script::new(vec![fetch_calls(count)]),
        probe.definition(),
    );
    let started = session(&first, &id).await;
    let main = conversation(&started);
    started.submit("r1", "question").unwrap();
    // 第一项已经进入 execute:外部动作发生在这里,回执还没提交。
    probe.entered().await;
    let written = call_records(directory.path(), &id);
    // 关闭:取消在途执行、等待结算,不写停止裁决也不写终态。
    tokio::time::timeout(WAIT, first.close())
        .await
        .expect("close drops the in-flight dispatch");

    let cold_protocol = Script::new(Vec::new());
    let cold_probe = Probe::new(replay, Arc::clone(&executed));
    let second = server(
        directory.path(),
        Arc::clone(&cold_protocol),
        cold_probe.definition(),
    );
    let reopened = session(&second, &id).await;
    let cold = facts(&reopened, "r1", &main);
    assert!(reopened.recover().unwrap());
    let recovered = facts(&reopened, "r1", &main);
    let settled = call_records(directory.path(), &id);
    // 崩溃窗口之外没有多出一次派发:收尾后每个调用只有一条终值记录。
    assert_eq!(
        settled.len(),
        count,
        "recovery closes the crash window instead of dispatching again"
    );
    let crash = Crash {
        written,
        cold,
        recovered,
        settled,
        executed: executed.load(Ordering::SeqCst),
        sampling: cold_protocol.calls(),
    };
    second.close().await;
    crash
}

/// 一次停止窗口:第一项进入 `execute` 后取消 → 卷上记录与公开事实。
struct Stop {
    /// 停止批之后盘上的终值记录。
    written: Vec<Value>,
    /// 停止批之后读到的公开工具事实。
    facts: Vec<Value>,
    /// 取数工具的真实执行次数。
    executed: usize,
}

async fn stop_window(replay: Replay, count: usize) -> Stop {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let executed = Arc::new(AtomicUsize::new(0));
    let probe = Probe::new(replay, Arc::clone(&executed));
    let first = server(
        directory.path(),
        Script::new(vec![fetch_calls(count)]),
        probe.definition(),
    );
    let started = session(&first, &id).await;
    let main = conversation(&started);
    started.submit("r1", "question").unwrap();
    // 第一项已经进入 execute:停止只能收尾,不能让这次派发"没有发生"。
    probe.entered().await;
    let stopped = tokio::time::timeout(WAIT, started.cancel(CancelOptions::default()))
        .await
        .expect("the stop decision settles the in-flight dispatch")
        .unwrap();
    assert_eq!(stopped["status"], "cancelled");
    let window = Stop {
        written: call_records(directory.path(), &id),
        facts: facts(&started, "r1", &main),
        executed: executed.load(Ordering::SeqCst),
    };
    first.close().await;
    window
}

/// status 之外,公开事实里点名这次调用的是它的错误码。
fn error_code(item: &Value) -> Option<&str> {
    item["code"].as_str()
}

/// 一次停止在已派发调用上留下的形状:终态 `failed`、收束原因、材料保留。
///
/// 两档在进入 `execute` 之后必须给出同一份形状,所以期望值只写一次。
fn stopped_shape(record: &Value) -> Value {
    json!({
        "status": record["status"],
        "code": record["error"]["code"],
        "prepared": record["prepared"],
        "sources": record["sources"],
    })
}

fn dispatched_shape() -> Value {
    json!({"status": "failed", "code": "cancelled",
        "prepared": {"resource": "rates"}, "sources": ["rates"]})
}

/// 按 callRef 找一条公开事实或卷上记录。
fn of<'a>(items: &'a [Value], call_ref: &str) -> &'a Value {
    items
        .iter()
        .find(|item| item["callRef"] == call_ref)
        .expect("the call must have a fact")
}

fn call_ref(record: &Value) -> &str {
    record["callRef"].as_str().unwrap()
}

/// 另一条记录:用来在两项批次里认出停在派发之前的那一项。
fn sibling<'a>(records: &'a [Value], entered: &str) -> &'a Value {
    records
        .iter()
        .find(|record| call_ref(record) != entered)
        .expect("the batch has a second call")
}

#[tokio::test]
async fn unsafe_registers_running_ahead_of_execute_and_the_crash_reads_result_unknown() {
    let crash = crash_window(Replay::Unsafe, 1).await;
    // 崩溃窗口:调用已登记,结果未知;回执与证据都不在盘上。
    assert_eq!(crash.written.len(), 1);
    assert_eq!(crash.written[0]["status"], "running");
    assert_eq!(crash.written[0]["prepared"], json!({"resource": "rates"}));
    // 冷开:已派发、无人确认 → "结果未知",不是"没有发生"。
    assert_eq!(crash.cold.len(), 1);
    assert_eq!(crash.cold[0]["status"], "unknown");
    assert_eq!(crash.cold[0]["name"], "fetch");
    // 恢复按既有边界收尾:失败原因仍是结果未知。
    assert_eq!(crash.recovered.len(), 1);
    assert_eq!(crash.recovered[0]["status"], "unknown");
    assert_eq!(error_code(&crash.recovered[0]), Some("result-unknown"));
    // 两档都不自动重做:一次真实执行,零次重采样。
    assert_eq!(crash.executed, 1);
    assert_eq!(crash.sampling, 0);
}

#[tokio::test]
async fn safe_entering_execute_leaves_the_crash_with_the_same_shape_as_unsafe() {
    let crash = crash_window(Replay::Safe, 1).await;
    // 派发前没有记录,但进入 execute 的那一刻写下了这一笔:材料随调用冻结。
    assert_eq!(crash.written.len(), 1);
    assert_eq!(crash.written[0]["status"], "running");
    assert_eq!(crash.written[0]["prepared"], json!({"resource": "rates"}));
    assert_eq!(crash.written[0]["sources"], json!(["rates"]));
    // 冷开:已进入 execute → 已派发、无人确认,不是"没有发生"。
    assert_eq!(crash.cold.len(), 1);
    assert_eq!(crash.cold[0]["status"], "unknown");
    assert_eq!(crash.cold[0]["name"], "fetch");
    // 与 unsafe 同形:收尾原因是结果未知。
    assert_eq!(crash.recovered.len(), 1);
    assert_eq!(crash.recovered[0]["status"], "unknown");
    assert_eq!(error_code(&crash.recovered[0]), Some("result-unknown"));
    assert_eq!(crash.settled[0]["status"], "failed");
    // 两档都不自动重做:一次真实执行,零次重采样。
    assert_eq!(crash.executed, 1);
    assert_eq!(crash.sampling, 0);
}

#[tokio::test]
async fn safe_before_execute_reads_not_executed_and_recovery_keeps_it() {
    let crash = crash_window(Replay::Safe, 2).await;
    // 只有真正进入 execute 的那一项写下了 call 记录;兄弟项停在派发之前。
    assert_eq!(crash.written.len(), 1);
    let entered = call_ref(&crash.written[0]).to_owned();
    let pending = call_ref(sibling(&crash.settled, &entered)).to_owned();
    // 冷开:没有记录不是缺席。兄弟项按声明投影为 not-executed,不带材料。
    assert_eq!(crash.cold.len(), 2);
    assert_eq!(of(&crash.cold, &pending)["status"], "not-executed");
    assert!(of(&crash.cold, &pending).get("prepared").is_none());
    assert!(of(&crash.cold, &pending).get("evidence").is_none());
    assert!(of(&crash.cold, &pending).get("code").is_none());
    assert_eq!(of(&crash.cold, &entered)["status"], "unknown");
    // 恢复:没有记录的那项仍是 not-executed,且没有可保留的材料。
    assert_eq!(of(&crash.recovered, &pending)["status"], "not-executed");
    assert_eq!(of(&crash.settled, &pending)["status"], "not-executed");
    assert_eq!(of(&crash.settled, &pending)["prepared"], Value::Null);
    assert!(of(&crash.settled, &pending).get("sources").is_none());
    // 同一批里进入 execute 的那项仍按已派发收尾。
    assert_eq!(of(&crash.recovered, &entered)["status"], "unknown");
    // 两档都不自动重做:只有第一项真实执行,零次重采样。
    assert_eq!(crash.executed, 1);
    assert_eq!(crash.sampling, 0);
}

#[tokio::test]
async fn stopping_a_safe_call_inside_execute_keeps_its_dispatch_fact() {
    let stop = stop_window(Replay::Safe, 1).await;
    // 已进入 execute:停止收尾留下派发事实,材料随调用冻结——不是 not-executed。
    assert_eq!(stop.written.len(), 1);
    let entered = call_ref(&stop.written[0]);
    assert_eq!(stopped_shape(&stop.written[0]), dispatched_shape());
    assert_eq!(of(&stop.facts, entered)["status"], "cancelled");
    // 公开事实保留这次派发的材料归属(证据值按 `{value}` 内联)。
    assert_eq!(
        of(&stop.facts, entered)["prepared"],
        json!({"value": {"resource": "rates"}})
    );
    assert_eq!(stop.executed, 1);
}

#[tokio::test]
async fn stopping_a_safe_call_before_execute_keeps_it_not_executed() {
    let stop = stop_window(Replay::Safe, 2).await;
    // 同一批、同一次停止:进入 execute 的那项已派发,未进入的那项仍是没有发生。
    assert_eq!(stop.written.len(), 2);
    let entered = call_ref(&stop.written[0]).to_owned();
    let pending = call_ref(sibling(&stop.written, &entered)).to_owned();
    assert_eq!(stopped_shape(&stop.written[0]), dispatched_shape());
    assert_eq!(of(&stop.written, &pending)["status"], "not-executed");
    assert_eq!(of(&stop.written, &pending)["error"]["code"], "cancelled");
    assert_eq!(of(&stop.written, &pending)["prepared"], Value::Null);
    assert!(of(&stop.written, &pending).get("sources").is_none());
    assert_eq!(of(&stop.facts, &pending)["status"], "not-executed");
    assert!(of(&stop.facts, &pending).get("prepared").is_none());
    assert_eq!(of(&stop.facts, &entered)["status"], "cancelled");
    assert_eq!(stop.executed, 1);
}

/// `safe` 的 `open_running` 与 `commit_stop` 争同一把会话锁。
///
/// 派发已经通过停止复查,登记却堵在锁上;停止批先把「还没有 call 记录」收成
/// `not-executed` 并配对回执。登记醒来后若仍进入宿主 `execute`,就是在终态
/// 已经落盘之后发生外部动作,而盘上仍写着「没有发生」。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stopping_during_safe_open_running_does_not_execute_a_not_executed_call() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let executed = Arc::new(AtomicUsize::new(0));
    let probe = Probe::new(Replay::Safe, Arc::clone(&executed));
    let first = server(
        directory.path(),
        Script::new(vec![fetch_calls(1)]),
        probe.definition(),
    );
    let started = session(&first, &id).await;

    let (parked_tx, parked_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let release_rx = Mutex::new(release_rx);
    Session::arm_open_running_gate(
        started.session_id(),
        Some(Arc::new(move || {
            let _ = parked_tx.send(());
            let _ = release_rx.lock().unwrap().recv_timeout(WAIT);
        })),
    );
    struct Disarm;
    impl Drop for Disarm {
        fn drop(&mut self) {
            Session::arm_open_running_gate("", None);
        }
    }
    let _disarm = Disarm;

    started.submit("r1", "question").unwrap();
    tokio::task::spawn_blocking(move || parked_rx.recv_timeout(WAIT))
        .await
        .expect("waiting for open_running must not fail")
        .expect("safe dispatch must park inside open_running before the session lock");

    let (done_tx, done_rx) = mpsc::sync_channel(1);
    let cancel = {
        let started = Arc::clone(&started);
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            let result = runtime.block_on(started.cancel(CancelOptions::default()));
            let _ = done_tx.send(result);
        })
    };
    let deadline = Instant::now() + WAIT;
    loop {
        if try_call_records(directory.path(), &id)
            .iter()
            .any(|record| record["status"] == "not-executed")
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the stop batch must close the still-unregistered call as not-executed"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    release_tx.send(()).unwrap();
    let stopped = tokio::task::spawn_blocking(move || done_rx.recv_timeout(WAIT))
        .await
        .expect("waiting for cancel must not fail")
        .expect("cancel must settle the parked dispatch")
        .expect("cancel");
    cancel.join().unwrap();
    assert_eq!(stopped["status"], "cancelled");

    let records = call_records(directory.path(), &id);
    let executions = executed.load(Ordering::SeqCst);
    // 不变量是二选一:没进入 execute,或者进入了就绝不能再叫 not-executed。
    assert!(
        executions == 0
            || records
                .iter()
                .all(|record| record["status"] != "not-executed"),
        "execute ran {executions} time(s) while the stop batch left not-executed: {records:?}"
    );
    // 这次会合让停止批先写下 not-executed。修复后的一边是零次执行且不覆盖终态。
    assert_eq!(
        executions, 0,
        "the host must not run after not-executed is durable"
    );
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["status"], "not-executed");
    assert_eq!(records[0]["error"]["code"], "cancelled");
    first.close().await;
}

/// 读卷上的 call 终值;最后一行还没写完时返回空,调用方再试。
fn try_call_records(directory: &Path, id: &str) -> Vec<Value> {
    let Ok(text) = std::fs::read_to_string(directory.join("chat").join(format!("{id}.jsonl")))
    else {
        return Vec::new();
    };
    let mut order = Vec::new();
    let mut latest = std::collections::BTreeMap::<String, Value>::new();
    for line in text.lines() {
        let Ok(row) = serde_json::from_str::<Value>(line) else {
            return Vec::new();
        };
        for change in row["changes"].as_array().cloned().unwrap_or_default() {
            let key = change["id"].as_str().unwrap_or_default();
            if !key.starts_with("call:") {
                continue;
            }
            let reference = change["value"]["callRef"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            if latest
                .insert(reference.clone(), change["value"].clone())
                .is_none()
            {
                order.push(reference);
            }
        }
    }
    order
        .into_iter()
        .filter_map(|reference| latest.remove(&reference))
        .collect()
}

#[tokio::test]
async fn stopping_an_unsafe_call_keeps_the_shape_it_already_had() {
    let stop = stop_window(Replay::Unsafe, 1).await;
    // 回归锁:unsafe 本来就先登记 running,停止形状不因 replay 的收尾改动而变。
    assert_eq!(stop.written.len(), 1);
    assert_eq!(stopped_shape(&stop.written[0]), dispatched_shape());
    assert_eq!(
        of(&stop.facts, call_ref(&stop.written[0]))["status"],
        "cancelled"
    );
    assert_eq!(stop.executed, 1);
}
