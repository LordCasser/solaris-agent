//! 局部取消的迟到工具、推迟完成的回执重排与完成门回调后的复核。
//!
//! 三条语义各自对一条已提交事实负责:
//!
//! ① **局部取消的迟到工具。** `conversation_cancel` 只把被点名 child 自己的记录
//!    写成 cancelled,接纳它的输入仍在运行,所以 input-settled 复查看不见它。本
//!    文件把宿主 `execute` 授权窗口当作"这一批已经声明、尚未派发"的位置:取消批
//!    在这个窗口里提交,声明已入史、调用尚未派发,于是"零外部动作、恰一条回执、
//!    终态与候选都不被迟到结果改写"都能确定断言。迟到结果的门是 carrier **自己**
//!    的终态:drive 在 [`child.rs`](../src/core/conversation/delegation/child.rs) 的
//!    `own_close_code` 之后只做有限收尾(`discard_late`),不派发也不发布候选。
//!    用例 ①② 锁定它,负控是取消批的 `stage_open_closures`:去掉那一批,声明会留
//!    成悬空 running 且回执缺席。
//!
//! ② **推迟完成的消息重排。** 完成门因一条可投递的内部消息推迟时,`end` 回执必须
//!    落在刚被消费的消息之后:物理 index 不冲突、计数单调、消息恰一条。Rust 的计数
//!    只有一个所有者(`append_messages` 在提交时按当前 `messageCount` 编号),所以
//!    ③④ 是对"推迟回执按消费后的当前计数重排"的回归锁,而不是事后修补。
//!
//! ③ **完成门回调之后复核。** 来源检查、终态时钟与 join 都会重入宿主,回调期间保存
//!    的停止/期限与回调后新接纳的消息都不被旧候选越过。用例 ⑤⑥ 在完成路径的宿主
//!    回调里推过期限/保存停止:候选必须按 `deadline`/`cancelled` 收尾。⑤ 在改动前
//!    的实现上是红的(见文件末)。
//!
//! 语言差异:Python 的传输层可以"吞掉"协作取消(`Gate(swallow=True)`),那边的迟到
//! 结果会真的落进已取消的 carrier;Rust 的驱动任务被 `abort`,结果无从送达,同一保证
//! 由"声明先入史 + 取消批闭合 + drive 的 carrier 终态门"三处共同成立。本文件按本语言
//! 的事实断言,不照搬 Python 的 abort 竞争。
//!
//! 时钟是进程级单点,凡安装假时钟的用例持 `CLOCK_LOCK` 串行,与 `loop.rs` 同形。

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Clock, Decision, Delegation, Error,
    Execute, InteractiveChannel, ModelStream, Protocol, Replay, ServerOptions, Session,
    ToolDefinition, WorkflowChannel, WorkflowConfiguration, WorkflowContext, define_delegation,
    define_interactive_channel, define_tool, define_workflow_channel, use_clock,
};
use tokio::sync::Notify;
use uuid::Uuid;

const PARENT_MARKER: &str = "Chat briefly.";
const PROBE_MARKER: &str = "Probe deeply.";
const AUDIT_MARKER: &str = "Audit the second path.";
const SCOUT_MARKER: &str = "Scout one path.";
const INTERNAL: &str = "Internal message from conversation";
const START_MS: i64 = 1_767_261_600_000;

/// 假时钟与真实时钟共享进程级单点:安装必须串行。
static CLOCK_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn end_schema() -> Value {
    json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})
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

fn end_call(answer: &str) -> Value {
    tool_result(&[("end", &json!({"answer": answer}).to_string())])
}

/// 同批创建 probe(a)与 audit(b)两个 child。
fn create_pair() -> Value {
    tool_result(&[
        (
            "conversation_create",
            r#"{"key": "a", "target": "probe", "material": "probe"}"#,
        ),
        (
            "conversation_create",
            r#"{"key": "b", "target": "audit", "material": "audit"}"#,
        ),
    ])
}

// ---- 协议替身 ---------------------------------------------------------------

/// 一次性闩锁:打开后保持打开,等待方不丢唤醒。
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

/// 一项结果:固定事件,或按当前请求历史动态构造。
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

/// lane 的一项:结果可直接给出,或先过一道门(建模在途采样)。
struct Item {
    gate: Option<Arc<Latch>>,
    result: Builder,
}

fn plain(result: Value) -> Item {
    Item {
        gate: None,
        result: Builder::Fixed(result),
    }
}

fn dynamic(build: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Item {
    Item {
        gate: None,
        result: Builder::Built(Arc::new(build)),
    }
}

fn gated(gate: Arc<Latch>, result: Value) -> Item {
    Item {
        gate: Some(gate),
        result: Builder::Fixed(result),
    }
}

fn gated_dynamic(
    gate: Arc<Latch>,
    build: impl Fn(&Value) -> Value + Send + Sync + 'static,
) -> Item {
    Item {
        gate: Some(gate),
        result: Builder::Built(Arc::new(build)),
    }
}

/// 一个对话的脚本次序 lane。
struct Lane {
    items: Mutex<VecDeque<Item>>,
}

impl Lane {
    fn new(items: Vec<Item>) -> Arc<Self> {
        Arc::new(Self {
            items: Mutex::new(items.into_iter().collect()),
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
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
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
                if let Some(gate) = &item.gate {
                    gate.wait().await;
                }
                Ok(item.result.build(&request))
            })));
        }
        Err(Error::new("unknown-lane", 500))
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-cancel-deferred-{}", Uuid::new_v4()));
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

// ---- 工具与通道声明 ---------------------------------------------------------

/// 计数每一次真正到达宿主的 `write` 派发。
fn write_tool(executions: Arc<AtomicUsize>) -> ToolDefinition {
    let execute: Execute = Arc::new(move |_context| {
        let counter = Arc::clone(&executions);
        Box::pin(async move {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"written": true}))
        })
    });
    define_tool(ToolDefinition {
        name: "write".into(),
        description: "Write one value.".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute,
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Safe,
    })
    .unwrap()
}

/// 带材料来源的读取工具:send 因此冻结非空来源,完成门会真的问宿主。
fn query_tool() -> ToolDefinition {
    let execute: Execute = Arc::new(|_context| Box::pin(async move { Ok(json!({"found": true})) }));
    define_tool(ToolDefinition {
        name: "query".into(),
        description: "Look one record up.".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute,
        to_model: None,
        sources: vec!["doc:private".into()],
        replay: Replay::Safe,
    })
    .unwrap()
}

fn target_configuration(name: &str, instructions: &str) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: instructions.into(),
        tools: Some(vec!["write".into(), "query".into()]),
        end: Some(end_schema()),
        ..Default::default()
    }
}

fn delegation() -> Option<Delegation> {
    Some(
        define_delegation(Delegation {
            max_generation: 2,
            max_children: 4,
            targets: vec![
                target_configuration("probe", PROBE_MARKER),
                target_configuration("audit", AUDIT_MARKER),
            ],
        })
        .unwrap(),
    )
}

fn interactive_channel(timeout_ms: Option<u64>) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_MARKER.into(),
        timeout_ms,
        tools: Some(vec!["write".into(), "query".into()]),
        delegation: delegation(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

/// 调查跑到底再 finish 的 advance。
fn scout_advance() -> Advance {
    Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            let candidate = ctx
                .investigate("k", "scout", Some("scout material"))
                .await?;
            ctx.finish(candidate)?;
            Ok(())
        })
    })
}

fn scout_channel() -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "scout".into(),
            model: "prov/text".into(),
            instructions: SCOUT_MARKER.into(),
            tools: Some(vec!["query".into()]),
            end: Some(end_schema()),
            ..Default::default()
        }],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        initial: Arc::new(|content: &str| Ok(serde_json::from_str(content).unwrap_or(Value::Null))),
        progress: None,
        advance: scout_advance(),
        read_output: None,
        delegation: delegation(),
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        timeout_ms: None,
    })
    .unwrap()
    .into()
}

fn open(
    data_dir: &Path,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
    tools: Vec<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: tools,
    })
    .unwrap()
}

/// 本文件默认的注册面:计数的 `write` 与带来源的 `query`。
fn default_tools() -> Vec<ToolDefinition> {
    vec![write_tool(Arc::new(AtomicUsize::new(0))), query_tool()]
}

fn allow_all() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

// ---- 日志读取 ---------------------------------------------------------------

/// 一个 session 的 JSONL:按记录 id 折叠出已提交事实。
#[derive(Clone)]
struct Log {
    path: PathBuf,
}

impl Log {
    fn new(data_dir: &Path, channel: &str, session_id: &str) -> Self {
        Self {
            path: data_dir.join(channel).join(format!("{session_id}.jsonl")),
        }
    }

    fn changes(&self) -> Vec<Value> {
        std::fs::read_to_string(&self.path)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .flat_map(|row| row["changes"].as_array().cloned().unwrap_or_default())
            .collect()
    }

    /// 前缀匹配记录的最新值(按键有序)。
    fn latest(&self, prefix: &str) -> Vec<(String, Value)> {
        let mut latest: BTreeMap<String, Value> = BTreeMap::new();
        for change in self.changes() {
            let id = change["id"].as_str().unwrap_or_default();
            if id.starts_with(prefix) {
                latest.insert(id.to_owned(), change["value"].clone());
            }
        }
        latest.into_iter().collect()
    }

    /// 一个记录 id 的每一次提交,按顺序。
    fn versions(&self, id: &str) -> Vec<Value> {
        self.changes()
            .into_iter()
            .filter(|change| change["id"].as_str() == Some(id))
            .map(|change| change["value"].clone())
            .collect()
    }

    /// 一个 turn 里按名字索引的调用终态。
    fn calls_named(&self, turn: &str, name: &str) -> Vec<Value> {
        self.latest("call:")
            .into_iter()
            .map(|(_, value)| value)
            .filter(|record| record["turnId"] == turn && record["name"] == name)
            .collect()
    }

    /// 一条 callRef 的全部配对回执:它的配对次数。
    fn receipts(&self, call_ref: &str) -> Vec<Value> {
        self.changes()
            .into_iter()
            .filter(|change| {
                change["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("message:"))
                    && change["value"]["role"] == "tool"
                    && change["value"]["callRef"] == call_ref
            })
            .map(|change| change["value"].clone())
            .collect()
    }

    /// 一条对话的物理消息,按 index 升序。
    fn messages(&self, conversation_id: &str) -> Vec<Value> {
        let prefix = format!("message:{conversation_id}:");
        let mut messages: Vec<Value> = self
            .latest(&prefix)
            .into_iter()
            .map(|(_, value)| value)
            .collect();
        messages.sort_by_key(|message| message["index"].as_u64().unwrap_or_default());
        messages
    }

    /// 一个 child 当前的终态(还没创建时是 None)。
    fn child_status(&self, key: &str) -> Option<String> {
        self.latest("conversation:child:")
            .into_iter()
            .find(|(id, _)| id.rsplit(':').next() == Some(key))
            .and_then(|(_, value)| value["status"].as_str().map(str::to_owned))
    }

    /// 一个 child 的最新记录与它的记录 id。
    fn child(&self, key: &str) -> (String, Value) {
        self.latest("conversation:child:")
            .into_iter()
            .find(|(id, _)| id.rsplit(':').next() == Some(key))
            .expect("the scripted child exists")
    }

    /// 一条对话记录在日志里出现过终态的提交。
    fn receipt_named(&self, name: &str) -> bool {
        self.changes()
            .into_iter()
            .any(|change| change["value"]["role"] == "tool" && change["value"]["name"] == name)
    }

    fn inbox_committed(&self) -> bool {
        self.changes().into_iter().any(|change| {
            change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("inbox:"))
        })
    }

    fn stop_committed(&self) -> bool {
        self.changes()
            .into_iter()
            .any(|change| change["id"].as_str() == Some("stop"))
    }
}

fn wait_for(what: &str, check: impl Fn() -> bool) {
    let started = Instant::now();
    while !check() {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "timeout waiting for {what}"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

// ---- 宿主回调窗口 -----------------------------------------------------------

/// 一次"已声明、尚未派发"的宿主授权窗口。
struct AuthorizeWindow {
    entered: Arc<AtomicBool>,
    armed: AtomicBool,
}

impl AuthorizeWindow {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: Arc::new(AtomicBool::new(false)),
            armed: AtomicBool::new(true),
        })
    }

    fn wait_entered(self: &Arc<Self>) {
        let window = Arc::clone(self);
        wait_for("the authorization window", move || {
            window.entered.load(Ordering::SeqCst)
        });
    }
}

/// 命中一次真正派发的 `execute` 授权窗口:先做 `inside`,再执行 `release`。
///
/// 只认真正派发的那一次:创建 child 时的出生面检查用的是空参数
/// (`birth_face` 的形状),派发携带的是已 prepared 的参数。
fn window_authorize(
    matches: impl Fn(&Value) -> bool + Send + Sync + 'static,
    window: Arc<AuthorizeWindow>,
    inside: impl Fn() + Send + Sync + 'static,
    release: impl Fn() + Send + Sync + 'static,
) -> Authorize {
    let inside = Arc::new(inside);
    let release = Arc::new(release);
    Arc::new(move |access: &Value| {
        if matches(access) && window.armed.swap(false, Ordering::SeqCst) {
            window.entered.store(true, Ordering::SeqCst);
            inside();
            release();
        }
        Decision::Allow
    })
}

fn dispatched(access: &Value) -> bool {
    access["action"] == "execute"
        && access["tool"]["arguments"]
            .as_object()
            .is_some_and(|fields| !fields.is_empty())
}

fn execute_window(
    tool: &'static str,
    window: Arc<AuthorizeWindow>,
    inside: impl Fn() + Send + Sync + 'static,
    release: impl Fn() + Send + Sync + 'static,
) -> Authorize {
    window_authorize(
        move |access| dispatched(access) && access["tool"]["name"].as_str() == Some(tool),
        window,
        inside,
        release,
    )
}

/// 只在这个答案的 `end` 派发窗口里触发:兄弟对话的 `end` 不打扰它。
fn end_window(
    answer: &'static str,
    window: Arc<AuthorizeWindow>,
    inside: impl Fn() + Send + Sync + 'static,
    release: impl Fn() + Send + Sync + 'static,
) -> Authorize {
    window_authorize(
        move |access| {
            dispatched(access)
                && access["tool"]["name"] == "end"
                && access["tool"]["arguments"]["answer"] == answer
        },
        window,
        inside,
        release,
    )
}

/// 完成门的来源 `read`:条件成立时先做一次 `inside`,再回答允许。
///
/// 完成门的材料检查只点名材料集合,不点名产出工具;派发期的材料复核都带
/// `tool`,因此这里只命中前者,不会把子对话的派发检查算进这次完成。
fn gate_read_hook(
    fire: impl Fn() -> bool + Send + Sync + 'static,
    inside: impl Fn() + Send + Sync + 'static,
) -> Authorize {
    let fired = AtomicBool::new(false);
    let inside = Arc::new(inside);
    Arc::new(move |access: &Value| {
        let gate_read = access["action"] == "read"
            && access.get("tool").is_none()
            && access["sources"]
                .as_array()
                .is_some_and(|sources| !sources.is_empty());
        if gate_read && fire() && !fired.swap(true, Ordering::SeqCst) {
            inside();
        }
        Decision::Allow
    })
}

/// 按当前请求历史里已提交的创建回执定位第 n 个 child。
fn created_ids(request: &Value) -> Vec<String> {
    request["payload"]["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|message| message["role"] == "tool")
        .filter_map(|message| {
            serde_json::from_str::<Value>(message["content"].as_str().unwrap_or_default())
                .ok()
                .and_then(|content| content["conversationId"].as_str().map(str::to_owned))
        })
        .collect()
}

fn cancel_created(index: usize) -> impl Fn(&Value) -> Value + Send + Sync {
    move |request: &Value| {
        let target = created_ids(request)
            .get(index)
            .cloned()
            .expect("the caller created that child");
        tool_result(&[(
            "conversation_cancel",
            &json!({"conversationId": target}).to_string(),
        )])
    }
}

fn send_created(index: usize, content: &str) -> impl Fn(&Value) -> Value + Send + Sync {
    let content = content.to_owned();
    move |request: &Value| {
        let target = created_ids(request)
            .get(index)
            .cloned()
            .expect("the caller created that child");
        tool_result(&[(
            "conversation_message",
            &json!({"mode": "send", "conversationId": target, "content": content}).to_string(),
        )])
    }
}

/// 把一条内部消息 send 给"父 conversation"(child 自己的系统前缀里有它的 id)。
fn send_to_parent(content: &str) -> impl Fn(&Value) -> Value + Send + Sync {
    let marker = "parent conversation ID is ";
    let content = content.to_owned();
    move |request: &Value| {
        let prefix = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        let at = prefix.find(marker).expect("the identity line") + marker.len();
        let parent = prefix[at..at + 36].to_owned();
        tool_result(&[(
            "conversation_message",
            &json!({"mode": "send", "conversationId": parent, "content": content}).to_string(),
        )])
    }
}

/// 可拨动的时钟:宿主回调里推过期限。
struct FakeClock {
    current: AtomicI64,
}

impl FakeClock {
    fn install() -> Arc<Self> {
        let fake = Arc::new(Self {
            current: AtomicI64::new(START_MS),
        });
        let reads = Arc::clone(&fake);
        use_clock(Arc::new(Clock::new(
            move || reads.current.load(Ordering::SeqCst),
            |_delay, _wake| Box::new(|| {}) as Box<dyn Fn() + Send + Sync>,
        )));
        fake
    }

    fn advance(&self, milliseconds: i64) {
        self.current.fetch_add(milliseconds, Ordering::SeqCst);
    }
}

// ---- ① 局部取消的迟到普通工具 ----------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_locally_cancelled_child_never_executes_its_late_tool_call() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let log = Log::new(directory.path(), "chat", &session_id);
    let executions = Arc::new(AtomicUsize::new(0));
    let cancel_gate = Arc::new(Latch::default());
    let window = AuthorizeWindow::new();
    let armed = Log::new(directory.path(), "chat", &session_id);
    let authorize = execute_window(
        "write",
        Arc::clone(&window),
        || {},
        move || {
            // 取消批提交之后才放行:迟到的结果因此落在已写的终态之后。
            wait_for("the cancel receipt", || {
                armed.receipt_named("conversation_cancel")
            });
        },
    );
    let parent = Lane::new(vec![
        plain(create_pair()),
        gated_dynamic(Arc::clone(&cancel_gate), cancel_created(0)),
        plain(text_result("done")),
    ]);
    let probe = Lane::new(vec![plain(tool_result(&[("write", r#"{"mark":"a"}"#)]))]);
    let audit = Lane::new(vec![plain(end_call("b"))]);
    let router = Router::new(vec![
        (PARENT_MARKER, parent),
        (PROBE_MARKER, probe),
        (AUDIT_MARKER, audit),
    ]);
    let server = open(
        directory.path(),
        interactive_channel(None),
        router,
        authorize,
        vec![write_tool(Arc::clone(&executions)), query_tool()],
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();

    // child A 的 write 已声明、尚未派发:此时提交取消。
    window.wait_entered();
    cancel_gate.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );

    // 零外部动作:迟到的 write 从未到达宿主。
    assert_eq!(executions.load(Ordering::SeqCst), 0);
    let (record_id, cancelled) = log.child("a");
    let turn = cancelled["turnId"].as_str().unwrap().to_owned();
    let calls = log.calls_named(&turn, "write");
    assert_eq!(calls.len(), 1, "迟到的调用只留一条记录");
    let call = &calls[0];
    assert_ne!(call["status"], "succeeded", "迟到的调用不得以成功落盘");
    assert_eq!(call["error"]["code"], "cancelled");
    let receipts = log.receipts(call["callRef"].as_str().unwrap());
    assert_eq!(receipts.len(), 1, "恰一条回执");
    assert_eq!(receipts[0]["content"], "Tool error: cancelled.");
    // 终态不变:A 仍是取消批写下的那一份,没有第二版、没有候选。
    assert_eq!(cancelled["status"], "cancelled");
    assert!(cancelled.get("candidate").is_none());
    let versions = log.versions(&record_id);
    let statuses: std::collections::BTreeSet<&str> = versions
        .iter()
        .map(|record| record["status"].as_str().unwrap_or_default())
        .collect();
    assert_eq!(
        statuses,
        ["cancelled", "working"].into_iter().collect(),
        "只出现过工作态与取消批写下的终态"
    );
    assert_eq!(
        versions
            .iter()
            .filter(|record| record["status"] != "working")
            .count(),
        1,
        "终态只有一版,迟到的结果没有改写它"
    );
    // 兄弟照常推进。
    let audit = log.child("b").1;
    assert_eq!(audit["status"], "completed");
    assert_eq!(audit["candidate"], json!({"answer": "b"}));
    server.close().await;
}

// ---- ② 局部取消的迟到 end --------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_locally_cancelled_child_publishes_no_candidate_from_its_late_end() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let log = Log::new(directory.path(), "chat", &session_id);
    let cancel_gate = Arc::new(Latch::default());
    let window = AuthorizeWindow::new();
    let armed = log.clone();
    let authorize = execute_window(
        "end",
        Arc::clone(&window),
        || {},
        move || {
            wait_for("the cancel receipt", || {
                armed.receipt_named("conversation_cancel")
            });
        },
    );
    let parent = Lane::new(vec![
        plain(create_pair()),
        gated_dynamic(Arc::clone(&cancel_gate), cancel_created(0)),
        plain(text_result("done")),
    ]);
    let probe = Lane::new(vec![plain(end_call("late"))]);
    let audit = Lane::new(vec![plain(end_call("b"))]);
    let router = Router::new(vec![
        (PARENT_MARKER, parent),
        (PROBE_MARKER, probe),
        (AUDIT_MARKER, audit),
    ]);
    let server = open(
        directory.path(),
        interactive_channel(None),
        router,
        authorize,
        default_tools(),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();

    window.wait_entered();
    cancel_gate.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );

    let cancelled = log.child("a").1;
    assert_eq!(cancelled["status"], "cancelled");
    assert!(
        cancelled.get("candidate").is_none(),
        "迟到的 end 不发布候选"
    );
    let turn = cancelled["turnId"].as_str().unwrap().to_owned();
    let calls = log.calls_named(&turn, "end");
    assert_eq!(calls.len(), 1, "迟到的 end 只留一条记录");
    // 串行声明没有 `dispatchStarted` 标记(`open_running` 已把它登记成一次派发),
    // 所以收束批按 `failed` + 原因闭合;`not-executed` 的形态留给闭批之后才入史的
    // 声明([`discard_late`])。两种都不是成功终态。
    assert_ne!(
        calls[0]["status"], "succeeded",
        "迟到的 end 不得执行完成动作"
    );
    assert_eq!(calls[0]["error"]["code"], "cancelled");
    let receipts = log.receipts(calls[0]["callRef"].as_str().unwrap());
    assert_eq!(receipts.len(), 1, "恰一条回执");
    assert_eq!(receipts[0]["content"], "Tool error: cancelled.");
    assert_eq!(log.child("b").1["candidate"], json!({"answer": "b"}));
    server.close().await;
}

// ---- ③ child 的推迟 end 回执重排 -------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_keeps_its_deferred_end_receipt_after_the_consumed_message() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let log = Log::new(directory.path(), "chat", &session_id);
    let first_round = Arc::new(Latch::default());
    let parent = Lane::new(vec![
        plain(create_pair()),
        dynamic(send_created(0, "relay me")),
        plain(text_result("done")),
    ]);
    let probe = Lane::new(vec![
        gated(Arc::clone(&first_round), end_call("ok")),
        plain(end_call("ok")),
    ]);
    let audit = Lane::new(vec![plain(end_call("b"))]);
    let router = Router::new(vec![
        (PARENT_MARKER, parent),
        (PROBE_MARKER, probe),
        (AUDIT_MARKER, audit),
    ]);
    let server = open(
        directory.path(),
        interactive_channel(None),
        router,
        allow_all(),
        default_tools(),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();

    // 消息先被接纳,child 的首轮 end 才落地:完成门因此必须推迟。
    wait_for("the pending send", || log.inbox_committed());
    first_round.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );

    let child = log.child("a").1;
    assert_eq!(child["status"], "completed");
    assert_eq!(child["candidate"], json!({"answer": "ok"}));
    let conversation_id = child["conversationId"].as_str().unwrap();
    let messages = log.messages(conversation_id);
    // 物理下标连续、计数单调:每条消息恰一个位置。
    for (position, message) in messages.iter().enumerate() {
        assert_eq!(message["index"].as_u64(), Some(position as u64));
    }
    assert_eq!(
        child["messageCount"].as_u64(),
        Some(messages.len() as u64),
        "计数与物理消息一致"
    );
    let internal = messages
        .iter()
        .position(|message| {
            message["role"] == "user"
                && message["content"]
                    .as_str()
                    .is_some_and(|text| text.contains(INTERNAL))
        })
        .expect("the consumed internal message");
    let deferred = &messages[internal + 1];
    assert_eq!(deferred["role"], "tool");
    assert_eq!(
        deferred["name"], "end",
        "推迟的 end 回执落在被消费的消息之后"
    );
    assert!(
        !deferred["content"]
            .as_str()
            .unwrap_or_default()
            .contains(INTERNAL),
        "回执没有覆盖刚写入的内部消息"
    );
    // 每次 end 各一条回执,没有重复配对。
    let turn = child["turnId"].as_str().unwrap();
    let ends = log.calls_named(turn, "end");
    assert_eq!(ends.len(), 2, "首轮推迟,次轮收尾");
    for call in &ends {
        assert_eq!(
            log.receipts(call["callRef"].as_str().unwrap()).len(),
            1,
            "每个 end 恰一条回执"
        );
    }
    server.close().await;
}

// ---- ④ 调查的推迟 end 回执重排 ---------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_investigation_keeps_its_deferred_end_receipt_after_the_consumed_message() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let log = Log::new(directory.path(), "flow", &session_id);
    let first_round = Arc::new(Latch::default());
    let scout = Lane::new(vec![
        plain(tool_result(&[(
            "conversation_create",
            r#"{"key": "d", "target": "probe", "material": "dig"}"#,
        )])),
        gated(Arc::clone(&first_round), end_call("ok")),
        plain(end_call("ok")),
    ]);
    let child = Lane::new(vec![
        dynamic(send_to_parent("relay me")),
        plain(end_call("d")),
    ]);
    let router = Router::new(vec![(SCOUT_MARKER, scout), (PROBE_MARKER, child)]);
    let server = open(
        directory.path(),
        scout_channel(),
        router,
        allow_all(),
        default_tools(),
    );
    let session = server
        .create_session("flow", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();

    wait_for("the pending send", || log.inbox_committed());
    first_round.open();
    assert_eq!(submission.wait().await["status"], "completed");

    // 检查点条目与调查对话记录互为身份:条目里的 conversationKey 就是记录 id。
    let workflow = log
        .latest("workflow")
        .pop()
        .map(|(_, value)| value)
        .expect("a workflow checkpoint");
    let entry = workflow["investigations"]["k"].clone();
    assert_eq!(entry["status"], "completed");
    assert_eq!(entry["candidate"], json!({"answer": "ok"}));
    let (record_id, conversation) = log
        .latest("conversation:investigation:")
        .pop()
        .expect("the investigation conversation");
    assert_eq!(entry["conversationKey"], json!(record_id));
    let conversation_id = conversation["conversationId"].as_str().unwrap();
    let messages = log.messages(conversation_id);
    for (position, message) in messages.iter().enumerate() {
        assert_eq!(message["index"].as_u64(), Some(position as u64));
    }
    assert_eq!(
        conversation["messageCount"].as_u64(),
        Some(messages.len() as u64)
    );
    let internal = messages
        .iter()
        .position(|message| {
            message["role"] == "user"
                && message["content"]
                    .as_str()
                    .is_some_and(|text| text.contains(INTERNAL))
        })
        .expect("the consumed internal message");
    let deferred = &messages[internal + 1];
    assert_eq!(deferred["role"], "tool");
    assert_eq!(deferred["name"], "end");
    let turn = conversation["turnId"].as_str().unwrap();
    let ends = log.calls_named(turn, "end");
    assert_eq!(ends.len(), 2, "首轮推迟,次轮收尾");
    for call in &ends {
        assert_eq!(
            log.receipts(call["callRef"].as_str().unwrap()).len(),
            1,
            "每个 end 恰一条回执"
        );
    }
    server.close().await;
}

// ---- ⑤ 完成门回调之后的复核:期限 -------------------------------------------

/// 完成门的来源检查把时钟推过期限:候选必须按 `deadline` 收尾。
///
/// 那条已接纳的 send 让完成门真的问宿主一次 `read`;回调把时钟推过这条输入的
/// 期限。期限必须赢在那次推迟之前:消息不得进入已失败 turn 的历史,候选的 `end`
/// 也不得落成成功回执。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_reached_in_the_completion_gate_wins() {
    let _serial = CLOCK_LOCK.lock().await;
    let previous = use_clock(Arc::new(Clock::system()));
    let clock = FakeClock::install();
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let log = Log::new(directory.path(), "chat", &session_id);
    let complete_gate = Arc::new(Latch::default());
    let armed = Arc::new(AtomicBool::new(false));
    let advancing = Arc::clone(&clock);
    let armed_for_hook = Arc::clone(&armed);
    let authorize = gate_read_hook(
        move || armed_for_hook.load(Ordering::SeqCst),
        move || advancing.advance(2_000),
    );
    let parent = Lane::new(vec![
        plain(create_pair()),
        gated(Arc::clone(&complete_gate), text_result("unused")),
    ]);
    let probe = Lane::new(vec![
        plain(tool_result(&[("query", "{}")])),
        dynamic(send_to_parent("relay me")),
        plain(end_call("a")),
    ]);
    let audit = Lane::new(vec![plain(end_call("b"))]);
    let router = Router::new(vec![
        (PARENT_MARKER, parent),
        (PROBE_MARKER, probe),
        (AUDIT_MARKER, audit),
    ]);
    let server = open(
        directory.path(),
        interactive_channel(Some(1_000)),
        router,
        authorize,
        default_tools(),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();

    // 消息先被接纳、child 全部收尾,本 turn 的 end 才落地:门的来源检查是
    // 这次完成路径上最后一次宿主回调。
    wait_for("the pending send", || log.inbox_committed());
    wait_for("the children", || {
        log.child_status("a").as_deref() == Some("completed")
            && log.child_status("b").as_deref() == Some("completed")
    });
    armed.store(true, Ordering::SeqCst);
    complete_gate.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "failed", "code": "deadline"})
    );
    let input = log
        .latest("input:r1")
        .pop()
        .map(|(_, value)| value)
        .unwrap();
    let turn_id = input["turnId"].as_str().unwrap().to_owned();
    let turn = log
        .latest(&format!("turn:{turn_id}"))
        .pop()
        .map(|(_, value)| value)
        .unwrap();
    assert_eq!(turn["status"], "failed");
    assert_eq!(turn["code"], "deadline");
    assert!(turn.get("output").is_none(), "到期的候选不成为 turn 结果");
    assert!(input.get("output").is_none(), "到期的正文不成为公开输出");
    // 主历史里没有内部消息:期限先于那次推迟,旧候选没有越过它。
    let main_id = log
        .latest("conversation:main")
        .pop()
        .map(|(_, value)| value)
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        !log.messages(&main_id)
            .iter()
            .any(|message| message["content"]
                .as_str()
                .is_some_and(|text| text.contains(INTERNAL))),
        "期限先于推迟:可投递消息不进入已失败 turn 的历史"
    );
    server.close().await;
    use_clock(previous);
}

/// 完成路径的宿主回调推过期限:候选不成为 turn 结果,即使没有待投递消息。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expired_turn_never_completes() {
    let _serial = CLOCK_LOCK.lock().await;
    let previous = use_clock(Arc::new(Clock::system()));
    let clock = FakeClock::install();
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let log = Log::new(directory.path(), "chat", &session_id);
    let advancing = Arc::clone(&clock);
    let parent = Lane::new(vec![dynamic(move |_| {
        advancing.advance(2_000);
        text_result("done")
    })]);
    let router = Router::new(vec![(PARENT_MARKER, parent)]);
    let server = open(
        directory.path(),
        interactive_channel(Some(1_000)),
        router,
        allow_all(),
        default_tools(),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "failed", "code": "deadline"})
    );
    let input = log
        .latest("input:r1")
        .pop()
        .map(|(_, value)| value)
        .unwrap();
    let turn = log
        .latest(&format!("turn:{}", input["turnId"].as_str().unwrap()))
        .pop()
        .map(|(_, value)| value)
        .unwrap();
    assert_eq!(
        (turn["status"].clone(), turn["code"].clone()),
        (json!("failed"), json!("deadline"))
    );
    server.close().await;
    use_clock(previous);
}

// ---- ⑥ 完成门回调之后的复核:停止 -------------------------------------------

/// 完成路径的宿主回调保存停止:停止批先赢,候选不得成为 completed。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_saved_in_the_completion_gate_wins() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let log = Log::new(directory.path(), "chat", &session_id);
    let complete_gate = Arc::new(Latch::default());
    let armed = Arc::new(AtomicBool::new(false));
    let armed_for_hook = Arc::clone(&armed);
    let handle = tokio::runtime::Handle::current();
    let session_slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let current = Arc::clone(&session_slot);
    let watched = log.clone();
    let authorize = gate_read_hook(
        move || armed_for_hook.load(Ordering::SeqCst),
        move || {
            let session = current
                .lock()
                .unwrap()
                .clone()
                .expect("the session is open");
            let handle = handle.clone();
            std::thread::spawn(move || {
                let _ =
                    handle.block_on(async move { session.cancel(CancelOptions::default()).await });
            });
            wait_for("the stop decision", || watched.stop_committed());
        },
    );
    let parent = Lane::new(vec![
        plain(create_pair()),
        gated(Arc::clone(&complete_gate), text_result("unused")),
    ]);
    let probe = Lane::new(vec![
        plain(tool_result(&[("query", "{}")])),
        dynamic(send_to_parent("relay me")),
        plain(end_call("a")),
    ]);
    let audit = Lane::new(vec![plain(end_call("b"))]);
    let router = Router::new(vec![
        (PARENT_MARKER, parent),
        (PROBE_MARKER, probe),
        (AUDIT_MARKER, audit),
    ]);
    let server = open(
        directory.path(),
        interactive_channel(None),
        router,
        authorize,
        default_tools(),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    *session_slot.lock().unwrap() = Some(Arc::clone(&session));
    let submission = session.submit("r1", "go").unwrap();
    wait_for("the pending send", || log.inbox_committed());
    wait_for("the children", || {
        log.child_status("a").as_deref() == Some("completed")
            && log.child_status("b").as_deref() == Some("completed")
    });
    armed.store(true, Ordering::SeqCst);
    complete_gate.open();
    assert_eq!(submission.wait().await, json!({"status": "cancelled"}));
    let input = log
        .latest("input:r1")
        .pop()
        .map(|(_, value)| value)
        .unwrap();
    let turn = log
        .latest(&format!("turn:{}", input["turnId"].as_str().unwrap()))
        .pop()
        .map(|(_, value)| value)
        .unwrap();
    assert_eq!(turn["status"], "cancelled", "停止先于这次成功候选");
    assert!(turn.get("output").is_none());
    server.close().await;
}

// ---- ⑦ 同轮打断续采与子调查共享同一棵输入树模型调用额度 ---------------------

fn quota_channel(max_model_calls: u64) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_MARKER.into(),
        max_model_calls: Some(max_model_calls),
        tools: Some(vec!["write".into(), "query".into()]),
        delegation: delegation(),
        configuration: Some(json!({
            "limits": {"maxModelCalls": {"min": 1, "max": max_model_calls}}
        })),
        ..Default::default()
    })
    .unwrap()
    .into()
}

/// 存活 child 与已认领的父轮续采争用同一棵输入树最后一个逻辑模型名额:至多冻结一个,已认领输入共享限额终态。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_and_a_claimed_parent_continuation_spend_the_same_final_logical_model_slot() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let log = Log::new(directory.path(), "chat", &session_id);
    let parent_gate = Arc::new(Latch::default());
    let child_gate = Arc::new(Latch::default());
    let parent = Lane::new(vec![
        plain(tool_result(&[(
            "conversation_create",
            r#"{"key":"probe","target":"probe","material":"investigate"}"#,
        )])),
        gated(Arc::clone(&parent_gate), text_result("stale")),
        plain(text_result("wait for child")),
    ]);
    let probe = Lane::new(vec![gated(
        Arc::clone(&child_gate),
        tool_result(&[("query", "{}")]),
    )]);
    let router = Router::new(vec![
        (PARENT_MARKER, Arc::clone(&parent)),
        (PROBE_MARKER, Arc::clone(&probe)),
    ]);
    let server = open(
        directory.path(),
        quota_channel(4),
        router,
        allow_all(),
        default_tools(),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let original = session.submit("root", "investigate").unwrap();
    // 等待父轮第 2 次采样与 child 第 1 次采样均已启动(共冻结 3 个请求:父 r1、child r1、父 r2)。
    wait_for("parent stream 2 and child stream 1", || {
        parent.items.lock().unwrap().len() == 1 && probe.items.lock().unwrap().is_empty()
    });
    let turn_id = session.find_input("root").unwrap().unwrap()["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    let fix = session.interrupt_turn("fix", "correct", &turn_id).unwrap();
    // 等待父轮续采消耗第 4 个(最后一个)逻辑模型名额。
    wait_for("parent continuation stream 3", || {
        parent.items.lock().unwrap().is_empty()
    });
    assert_eq!(
        session.find_input("fix").unwrap().unwrap()["delivery"],
        "included"
    );
    assert_eq!(log.child_status("probe").as_deref(), Some("working"));

    // 放行 child 完成工具调用并尝试第 2 轮冻结:此时共享树额度 4 已满,触发 model-call-limit!
    child_gate.open();
    let outcome = original.wait().await;
    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "model-call-limit"})
    );
    assert_eq!(fix.wait().await, outcome);
    assert_eq!(log.latest("request:").len(), 4);
    assert_eq!(
        session.find_input("fix").unwrap().unwrap()["delivery"],
        "included"
    );
    server.close().await;
}

/// 根输入收紧 selection 耗尽共享树额度时,认领前同批关闭原轮并将 pending 记为 discarded/model-call-limit。
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tighter_root_selection_exhausts_the_shared_quota_before_interrupt_claim() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let log = Log::new(directory.path(), "chat", &session_id);
    let gate = Arc::new(Latch::default());
    let parent = Lane::new(vec![gated(Arc::clone(&gate), text_result("stale"))]);
    let router = Router::new(vec![(PARENT_MARKER, Arc::clone(&parent))]);
    let server = open(
        directory.path(),
        quota_channel(2),
        router,
        allow_all(),
        default_tools(),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let branch_id = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    session
        .configure(&json!({"limits": {"maxModelCalls": 1}}), Some(&branch_id))
        .unwrap();
    let original = session.submit("root", "question").unwrap();
    wait_for("first stream started", || {
        parent.items.lock().unwrap().is_empty()
    });
    let turn_id = session.find_input("root").unwrap().unwrap()["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    let fix = session.interrupt_turn("fix", "correct", &turn_id).unwrap();
    assert_eq!(
        fix.wait().await,
        json!({"status": "discarded", "code": "model-call-limit"})
    );
    assert_eq!(
        original.wait().await,
        json!({"status": "failed", "code": "model-call-limit"})
    );
    assert_eq!(log.latest("request:").len(), 1);
    server.close().await;
}
