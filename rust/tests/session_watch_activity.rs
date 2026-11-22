//! F11 已提交活动观察：公开 `Session::watch` 的注册、固定边界、通知与退出。
//!
//! 全部用例都走真实 `AgentServer`/`Session` 链路：协议按脚本回应、授权与凭证是
//! 真实宿主回调、timeline 与 Journal 是真实记录。只有额度边界的精确形状（32 条
//! 含初始项与在途当前项）放在 `src/session/watch.rs` 的内部受控测试里。

use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use futures_util::StreamExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use solaris_agent::{
    ActivityQuery, Advance, AgentServer, Authorize, Channel, Clock, Decision, Error,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay, ServerOptions, Session,
    ToolDefinition, WatchQuery, WatchStream, WorkflowConfiguration, WorkflowContext,
    define_interactive_channel, define_loop_channel, define_tool, use_clock,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(5);
/// 一个"没有通知"的观察窗口：足够让一次真实提交跑完并被判定为未入队。
const QUIET: Duration = Duration::from_millis(80);
const HOUR_MS: i64 = 3_600_000;
const START_MS: i64 = 1_700_000_000_000;

/// 注入时钟是全局的，因此这些用例逐个串行执行。
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}

struct Step {
    event: Result<Value, Error>,
    gate: Option<Arc<Gate>>,
}

fn step(event: Value) -> Step {
    Step {
        event: Ok(event),
        gate: None,
    }
}

fn held(event: Value, gate: &Arc<Gate>) -> Step {
    Step {
        event: Ok(event),
        gate: Some(Arc::clone(gate)),
    }
}

fn text() -> Value {
    json!({"type":"result","text":"answer","stop":"stop"})
}

fn call(name: &str) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":[
        {"id":"provider-call","name":name,"arguments":"{}"}]})
}

fn call_args(name: &str, arguments: &str) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":[
        {"id":"provider-call","name":name,"arguments":arguments}]})
}

fn sha256_hex(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

/// 一个不做门的 echo 工具：证据/回执配对与 digest 断言共用。
///
/// 声明 `unsafe`：本文件的工具驱动状态与"声明批/回执批各交付一次"都从已提交
/// 的调用事实派生，而派发前先登记 `running` 只属于这一档。`safe` 的调用在执行
/// 前没有任何记录，活动只能读到没有工具在跑。
fn echo_tool() -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "echo".into(),
        description: "Echo".into(),
        parameters: json!({"type":"object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!({"echoed": true})) })),
        to_model: None,
        sources: vec![],
        replay: Replay::Unsafe,
    })
    .unwrap()
}

struct Script {
    lanes: Mutex<Vec<(&'static str, VecDeque<Step>)>>,
    calls: AtomicUsize,
}

impl Script {
    fn new(lanes: Vec<(&'static str, Vec<Step>)>) -> Arc<Self> {
        Arc::new(Self {
            lanes: Mutex::new(
                lanes
                    .into_iter()
                    .map(|(name, steps)| (name, steps.into()))
                    .collect(),
            ),
            calls: AtomicUsize::new(0),
        })
    }

    fn idle() -> Arc<Self> {
        Self::new(Vec::new())
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let prefix = request["payload"]["messages"][0]["content"]
            .as_str()
            .expect("frozen prefix");
        let next = self
            .lanes
            .lock()
            .unwrap()
            .iter_mut()
            .find(|(marker, _)| prefix.contains(*marker))
            .expect("unexpected lane")
            .1
            .pop_front()
            .expect("unexpected model call");
        Ok(Box::pin(async_stream::stream! {
            if let Some(gate) = next.gate {
                gate.entered.notify_one();
                tokio::time::timeout(WAIT, gate.release.notified())
                    .await
                    .expect("model gate timeout");
            }
            yield next.event;
        }))
    }
}

/// 宿主授权/凭证的计数与可切换裁决。
#[derive(Default)]
struct Policy {
    actions: Mutex<Vec<String>>,
    reads: Mutex<Vec<Value>>,
    deny: Mutex<Option<&'static str>>,
    unknown: Mutex<Option<&'static str>>,
}

impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = Arc::clone(self);
        Arc::new(move |access| {
            let action = access["action"].as_str().unwrap_or_default().to_owned();
            policy.actions.lock().unwrap().push(action.clone());
            if action == "read" {
                policy.reads.lock().unwrap().push(access.clone());
            }
            if policy.deny.lock().unwrap().as_deref() == Some(action.as_str()) {
                return Decision::Deny;
            }
            if policy.unknown.lock().unwrap().as_deref() == Some(action.as_str()) {
                return Decision::Unknown;
            }
            Decision::Allow
        })
    }

    fn deny(&self, action: &'static str) {
        *self.deny.lock().unwrap() = Some(action);
    }

    fn unknown(&self, action: &'static str) {
        *self.unknown.lock().unwrap() = Some(action);
    }

    fn reads(&self) -> usize {
        self.reads.lock().unwrap().len()
    }

    fn actions(&self) -> Vec<String> {
        self.actions.lock().unwrap().clone()
    }
}

fn provider() -> Value {
    json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
        "auth":{"scheme":"bearer","credentialRef":"key"},
        "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]})
}

fn chat() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn chat_with_tool() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main".into(),
        tools: Some(vec!["echo".into()]),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn configuration() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "ask".into(),
        model: "prov/text".into(),
        instructions: "Ask".into(),
        ..Default::default()
    }
}

fn tick(initial: solaris_agent::Initial, advance: Advance) -> Channel {
    tick_with(initial, advance, configuration())
}

fn tick_with(
    initial: solaris_agent::Initial,
    advance: Advance,
    configuration: WorkflowConfiguration,
) -> Channel {
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: HOUR_MS as u64,
        configurations: vec![configuration],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial,
        advance,
        read_output: None,
        delegation: None,
    })
    .unwrap()
    .into()
}

/// 带 echo 工具与 end schema 的 loop 配置：调查轮里执行真实工具并按 end 完成。
fn asking_with_tool() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "ask".into(),
        model: "prov/text".into(),
        instructions: "Ask".into(),
        tools: Some(vec!["echo".into()]),
        end: Some(json!({"type":"object"})),
        ..Default::default()
    }
}

/// 调查的 end 完成调用：缺 plain text 不结束调查，必须显式 end。
fn end_call() -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":[
        {"id":"the-end","name":"end","arguments":"{}"}]})
}

fn server_with(
    path: &Path,
    channel: Channel,
    script: &Arc<Script>,
    policy: &Arc<Policy>,
    credentials: &Arc<AtomicUsize>,
    tools: Vec<ToolDefinition>,
) -> AgentServer {
    let credentials = Arc::clone(credentials);
    AgentServer::create(ServerOptions {
        data_dir: path.into(),
        channels: vec![channel],
        mcp_sources: Vec::new(),
        registered_tools: tools,
        providers: vec![provider()],
        authorize: policy.authorize(),
        resolve_credential: Arc::new(move |_, _| {
            credentials.fetch_add(1, Ordering::SeqCst);
            Ok("secret".into())
        }),
        protocol: Some(Arc::clone(script) as Arc<dyn Protocol>),
    })
    .unwrap()
}

fn server(
    path: &Path,
    channel: Channel,
    script: &Arc<Script>,
    policy: &Arc<Policy>,
    tools: Vec<ToolDefinition>,
) -> AgentServer {
    server_with(
        path,
        channel,
        script,
        policy,
        &Arc::new(AtomicUsize::new(0)),
        tools,
    )
}

async fn open(server: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    server
        .create_session(channel, id, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap()
}

fn identity() -> String {
    uuid::Uuid::new_v4().to_string()
}

async fn completed(session: &Arc<Session>, request: &str, content: &str) {
    let submission = session.submit(request, content).unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
}

fn activity(session: &Session) -> Value {
    session.activity(ActivityQuery::default()).unwrap()
}

fn seq(session: &Session) -> u64 {
    activity(session)["commitSeq"].as_u64().unwrap()
}

fn rows(view: &Value) -> &[Value] {
    view["conversations"].as_array().unwrap()
}

fn requests(view: &Value) -> &[Value] {
    view["requests"].as_array().unwrap()
}

fn files(path: &Path, channel: &str, session: &Session) -> Vec<u8> {
    std::fs::read(
        path.join(channel)
            .join(format!("{}.jsonl", session.session_id())),
    )
    .unwrap()
}

fn journal(path: &Path, channel: &str, session_id: &str) -> Vec<Value> {
    let text =
        std::fs::read_to_string(path.join(channel).join(format!("{}.jsonl", session_id))).unwrap();
    text.lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// 冷改写一个已提交记录：读侧对保存标量的解释以真实落盘值为准。
fn mutate(path: &Path, channel: &str, session_id: &str, key: &str, edit: impl Fn(&mut Value)) {
    let mut rows = journal(path, channel, session_id);
    for row in &mut rows {
        for change in row["changes"].as_array_mut().unwrap() {
            if change["id"] == key {
                edit(&mut change["value"]);
            }
        }
    }
    let data = rows
        .into_iter()
        .map(|row| format!("{}\n", row))
        .collect::<String>();
    std::fs::write(
        path.join(channel).join(format!("{}.jsonl", session_id)),
        data,
    )
    .unwrap();
}

fn first_call_key(path: &Path, channel: &str, session_id: &str) -> String {
    for row in journal(path, channel, session_id) {
        for change in row["changes"].as_array().unwrap() {
            let id = change["id"].as_str().unwrap_or_default().to_owned();
            if id.starts_with("call:") {
                return id;
            }
        }
    }
    panic!("no committed call record");
}

async fn next_event(stream: &mut WatchStream) -> Value {
    let item = tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("watch delivery timed out")
        .expect("watch ended");
    item.unwrap()
}

async fn next_error(stream: &mut WatchStream) -> Error {
    let item = tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("watch delivery timed out")
        .expect("watch ended");
    item.unwrap_err()
}

/// 没有通知：观察保持未完成，不报错也不结束。
async fn quiet(stream: &mut WatchStream) {
    assert!(
        tokio::time::timeout(QUIET, stream.next()).await.is_err(),
        "unexpected watch notice"
    );
}

async fn ended(stream: &mut WatchStream) {
    assert!(
        tokio::time::timeout(WAIT, stream.next())
            .await
            .expect("watch end timed out")
            .is_none(),
        "expected the observation to be over"
    );
}

fn scope(conversation_id: Option<&str>) -> WatchQuery<'_> {
    WatchQuery {
        conversation_id,
        ..Default::default()
    }
}

/// 注入的确定性时钟：记录读次数、保留可手动触发的唤醒。
struct Time {
    now: Arc<AtomicI64>,
    reads: Arc<AtomicUsize>,
    armed: Arc<Mutex<Vec<(Arc<AtomicBool>, Box<dyn FnOnce() + Send>)>>>,
    previous: Arc<Clock>,
}

impl Time {
    fn install() -> Self {
        let now = Arc::new(AtomicI64::new(START_MS));
        let reads = Arc::new(AtomicUsize::new(0));
        let armed: Arc<Mutex<Vec<(Arc<AtomicBool>, Box<dyn FnOnce() + Send>)>>> =
            Arc::new(Mutex::new(Vec::new()));
        let (clock_now, counted, slots) =
            (Arc::clone(&now), Arc::clone(&reads), Arc::clone(&armed));
        let previous = use_clock(Arc::new(Clock::new(
            move || {
                counted.fetch_add(1, Ordering::SeqCst);
                clock_now.load(Ordering::SeqCst)
            },
            move |_delay, wake| {
                let cancelled = Arc::new(AtomicBool::new(false));
                slots.lock().unwrap().push((Arc::clone(&cancelled), wake));
                Box::new(move || cancelled.store(true, Ordering::SeqCst))
            },
        )));
        Self {
            now,
            reads,
            armed,
            previous,
        }
    }

    fn at(&self, milliseconds: i64) {
        self.now.store(milliseconds, Ordering::SeqCst);
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    /// 触发最近一次仍有效的唤醒（调度侧仍须自己复核是否到点）。
    fn fire(&self) {
        let wake = {
            let mut armed = self.armed.lock().unwrap();
            let index = armed
                .iter()
                .rposition(|(cancelled, _)| !cancelled.load(Ordering::SeqCst))
                .expect("a waiting wake");
            armed.remove(index)
        };
        if !wake.0.load(Ordering::SeqCst) {
            (wake.1)();
        }
    }
}

impl Drop for Time {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.previous));
    }
}

#[tokio::test]
async fn the_initial_snapshot_precedes_commits_reentered_through_the_read_callback() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let gate = Arc::new(Gate::default());
    let script = Script::new(vec![("Main", vec![held(text(), &gate)])]);
    // 首次投递的 read 回调里重入接纳：这批提交必须排在初始快照之后。
    let slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let reentered = Arc::new(AtomicBool::new(false));
    let armed = Arc::new(AtomicBool::new(false));
    let reenter: Authorize = {
        let slot = Arc::clone(&slot);
        let reentered = Arc::clone(&reentered);
        let armed = Arc::clone(&armed);
        Arc::new(move |access| {
            if armed.load(Ordering::SeqCst)
                && access["action"] == "read"
                && !reentered.swap(true, Ordering::SeqCst)
            {
                let session = slot.lock().unwrap().clone().unwrap();
                session.submit("r1", "go").unwrap();
                session.submit("r2", "go").unwrap();
            }
            Decision::Allow
        })
    };
    let owner = AgentServer::create(ServerOptions {
        data_dir: directory.path().into(),
        channels: vec![chat()],
        mcp_sources: Vec::new(),
        registered_tools: vec![],
        providers: vec![provider()],
        authorize: reenter,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::clone(&script) as Arc<dyn Protocol>),
    })
    .unwrap();
    let session = open(&owner, "chat", &identity()).await;
    *slot.lock().unwrap() = Some(Arc::clone(&session));
    let registered = seq(&session);
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    // 登记之后再武装重入：初始边界就是登记那一刻，重入的提交必须排在其后。
    armed.store(true, Ordering::SeqCst);
    let initial = next_event(&mut watch).await;
    assert_eq!(initial["type"], "snapshot");
    assert_eq!(initial["commitSeq"].as_u64().unwrap(), registered);
    assert_eq!(initial["partials"], json!([]));
    assert!(
        requests(&initial).is_empty(),
        "initial precedes the reentrant commits"
    );
    assert_eq!(rows(&initial)[0]["status"], "idle");
    // 回调里两次接纳的提交成为后续通知，且都不能越过初始快照。
    let mut seen = 0;
    let mut working = false;
    for _ in 0..8 {
        let event = next_event(&mut watch).await;
        assert_eq!(event["type"], "activity");
        assert!(event["commitSeq"].as_u64().unwrap() > registered);
        assert!(event["partials"].as_array().unwrap().is_empty());
        assert_eq!(rows(&event).len(), 1);
        seen += 1;
        if rows(&event)[0]["status"] == "working" {
            working = true;
            break;
        }
    }
    assert!(
        seen > 0 && working,
        "the reentrant commits are delivered after the initial snapshot"
    );
    drop(watch);
    gate.release.notify_one();
    owner.close().await;
}

#[tokio::test]
async fn a_real_conversation_scope_narrows_the_stream_and_invalid_scopes_are_reported() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", vec![step(text())])]);
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(), &script, &policy, vec![]);
    let session = open(&owner, "chat", &identity()).await;
    let conversation = rows(&activity(&session))[0]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    // 空 scope 与注册边界同一次短锁内拒绝，不登记已失效观察。
    let error = match session.watch(scope(Some(""))) {
        Err(error) => error,
        Ok(_) => panic!("an empty conversation scope is rejected at registration"),
    };
    assert_eq!(
        (error.code.as_str(), error.status),
        ("invalid-activity-scope", 400)
    );
    let mut watch = session.watch(scope(Some(&conversation))).unwrap();
    let initial = next_event(&mut watch).await;
    assert_eq!(initial["type"], "snapshot");
    assert_eq!(rows(&initial).len(), 1);
    assert_eq!(rows(&initial)[0]["conversationId"], json!(conversation));
    assert!(requests(&initial).is_empty());
    completed(&session, "r1", "go").await;
    // 一轮提交分多次落盘：接纳、attempt 与终态各自是原提交边界，所以终态要
    // 继续消费到它自己的那一批，而不是停在最早出现 request 的接纳批。
    let mut last = next_event(&mut watch).await;
    assert_eq!(last["type"], "activity");
    for _ in 0..8 {
        assert_eq!(rows(&last).len(), 1);
        assert_eq!(rows(&last)[0]["conversationId"], json!(conversation));
        if requests(&last)
            .first()
            .is_some_and(|request| request["status"] == "completed")
        {
            break;
        }
        last = next_event(&mut watch).await;
    }
    assert_eq!(requests(&last).len(), 1);
    assert_eq!(requests(&last)[0]["status"], "completed");
    // 未知真实对话：基础 read 之后才是 conversation-not-found。
    let mut unknown = session.watch(scope(Some("absent"))).unwrap();
    let before = policy.reads();
    let error = next_error(&mut unknown).await;
    assert_eq!(
        (error.code.as_str(), error.status),
        ("conversation-not-found", 404)
    );
    assert!(
        policy.reads() > before,
        "the failed scope is reported after the base read"
    );
    ended(&mut unknown).await;
    owner.close().await;
}

#[tokio::test]
async fn a_cold_session_observes_without_dispatch_credentials_clock_or_writes() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", vec![step(text())])]);
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(), &script, &policy, vec![]);
    let session = open(&owner, "chat", &identity()).await;
    completed(&session, "r1", "go").await;
    let before = files(directory.path(), "chat", &session);
    owner.close().await;

    // 冷开：新服务收养同一卷，观察只读已提交事实。
    let time = Time::install();
    let cold_script = Script::idle();
    let credentials = Arc::new(AtomicUsize::new(0));
    let cold = Arc::new(Policy::default());
    let owner = server_with(
        directory.path(),
        chat(),
        &cold_script,
        &cold,
        &credentials,
        vec![],
    );
    let session = open(&owner, "chat", &session.session_id().to_owned()).await;
    let registered = seq(&session);
    cold.actions.lock().unwrap().clear();
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let initial = next_event(&mut watch).await;
    assert_eq!(initial["type"], "snapshot");
    assert_eq!(initial["commitSeq"].as_u64().unwrap(), registered);
    assert_eq!(requests(&initial).len(), 1);
    assert_eq!(rows(&initial)[0]["status"], "completed");
    assert_eq!(rows(&initial)[0]["activity"], "idle");
    quiet(&mut watch).await;
    assert_eq!(cold_script.calls.load(Ordering::SeqCst), 0, "no dispatch");
    assert_eq!(credentials.load(Ordering::SeqCst), 0, "no credential");
    assert_eq!(time.reads(), 0, "no clock read");
    assert!(!cold.actions().iter().any(|action| action == "execute"));
    assert_eq!(
        files(directory.path(), "chat", &session),
        before,
        "reads never write"
    );
    drop(watch);
    owner.close().await;
}

#[tokio::test]
async fn a_rejected_append_publishes_no_notice() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", vec![step(text())])]);
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(), &script, &policy, vec![]);
    let session = open(&owner, "chat", &identity()).await;
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    next_event(&mut watch).await;
    let before = seq(&session);
    // 真实单行上限拒绝：不是 mock 的 append 失败。
    let error = session
        .submit("big", &"x".repeat(1024 * 1024 + 16))
        .unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("record-too-large", 413)
    );
    assert_eq!(seq(&session), before);
    quiet(&mut watch).await;
    completed(&session, "r1", "go").await;
    let event = next_event(&mut watch).await;
    // 拒写没有占 seq：下一批提交紧接原上界。
    assert_eq!(event["commitSeq"].as_u64().unwrap(), before + 1);
    assert_eq!(rows(&event).len(), 1);
    drop(watch);
    owner.close().await;
}

#[tokio::test]
async fn loop_schedule_generation_revisions_are_published() {
    let _serial = SERIAL.lock().await;
    let time = Time::install();
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![(
        "Ask",
        vec![step(text()), step(text()), step(text())],
    )]);
    let policy = Arc::new(Policy::default());
    let initial: solaris_agent::Initial = Arc::new(|content: &str| Ok(json!({"content": content})));
    let advance: Advance = Arc::new(|checkpoint: Value, context: WorkflowContext| {
        Box::pin(async move { context.finish(json!({"round": checkpoint["round"]})) })
    });
    let owner = server(
        directory.path(),
        tick(initial, advance),
        &script,
        &policy,
        vec![],
    );
    let session = open(&owner, "tick", &identity()).await;
    completed(&session, "first", "go").await;
    assert_eq!(session.view().unwrap()["loop"]["status"], "waiting");
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let initial = next_event(&mut watch).await;
    assert_eq!(initial["type"], "snapshot");

    // 显式恢复：已到点但未触发的时点被跳过，写下一版调度（raw 追加）。
    time.at(START_MS + HOUR_MS);
    let before = seq(&session);
    assert!(session.recover().unwrap());
    let skipped = next_event(&mut watch).await;
    assert_eq!(skipped["type"], "activity");
    assert_eq!(skipped["commitSeq"].as_u64().unwrap(), before + 1);

    // 定时接纳：唤醒到点后由调度自己接纳一轮（raw 追加 + 该轮原提交）。
    let before = seq(&session);
    time.at(START_MS + 2 * HOUR_MS);
    time.fire();
    let admitted = next_event(&mut watch).await;
    assert_eq!(admitted["type"], "activity");
    assert!(admitted["commitSeq"].as_u64().unwrap() > before);
    // 这一轮仍持有调度时不装定时器；等它收尾、调度回到 waiting 并重新装好
    // 唤醒，才有下一个可触发的时点。
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();

    // 接纳失败保存受阻原因：同一原 waiting schedule 的 raw 追加。
    policy.deny("execute");
    time.at(START_MS + 3 * HOUR_MS);
    time.fire();
    let blocked = next_event(&mut watch).await;
    assert_eq!(blocked["type"], "activity");
    assert_eq!(session.view().unwrap()["loop"]["status"], "blocked");
    drop(watch);
    owner.close().await;
}

#[tokio::test]
async fn a_rewind_control_batch_is_published_along_the_frozen_path() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", vec![step(text()), step(text())])]);
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(), &script, &policy, vec![]);
    let session = open(&owner, "chat", &identity()).await;
    completed(&session, "r1", "go").await;
    let view = session.view().unwrap();
    let branch = view["branch"]["branchId"].as_str().unwrap().to_owned();
    let head = view["branch"]["head"].as_str().unwrap().to_owned();
    let points = session.safe_points(Some(&branch), None, None).unwrap();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let initial = next_event(&mut watch).await;
    assert_eq!(initial["type"], "snapshot");
    assert_eq!(requests(&initial).len(), 1);

    // rewind 的控制批同样经成功通知边界（raw 追加）。
    let before = seq(&session);
    let receipt = session.rewind("op-1", &point, &branch, &head).unwrap();
    assert_eq!(receipt["created"], json!(true));
    let control = next_event(&mut watch).await;
    assert_eq!(control["type"], "activity");
    assert_eq!(control["commitSeq"].as_u64().unwrap(), before + 1);

    // 之后绑定仍是原来的分支：新分支上的提交不进入这条观察的事实。
    completed(&session, "r2", "go").await;
    let after = next_event(&mut watch).await;
    assert_eq!(after["type"], "activity");
    assert_eq!(
        requests(&after).len(),
        1,
        "the observation keeps its own branch"
    );
    assert_eq!(
        rows(&after)[0]["turnId"],
        rows(&initial)[0]["turnId"],
        "the frozen path keeps its own turn"
    );
    // 当前分支确实已经换到 rewind 的新分支。
    assert_ne!(session.view().unwrap()["branch"]["branchId"], json!(branch));
    drop(watch);
    owner.close().await;
}

#[tokio::test]
async fn the_runtime_shows_the_real_model_and_tool_driver_and_the_terminal_batch_does_not_relock() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let model = Arc::new(Gate::default());
    let tool = Arc::new(Gate::default());
    let script = Script::new(vec![(
        "Main",
        vec![step(call("echo")), held(text(), &model)],
    )]);
    let gate = Arc::clone(&tool);
    let echo = define_tool(ToolDefinition {
        name: "echo".into(),
        description: "Echo".into(),
        parameters: json!({"type":"object"}),
        parse: None,
        execute: Arc::new(move |_| {
            let gate = Arc::clone(&gate);
            Box::pin(async move {
                gate.entered.notify_one();
                tokio::time::timeout(WAIT, gate.release.notified())
                    .await
                    .expect("tool gate timeout");
                Ok(json!({"echoed": true}))
            })
        }),
        to_model: None,
        sources: vec![],
        // 与 echo_tool 同理：活的工具驱动状态需要派发事实。
        replay: Replay::Unsafe,
    })
    .unwrap();
    let policy = Arc::new(Policy::default());
    let owner = server(
        directory.path(),
        chat_with_tool(),
        &script,
        &policy,
        vec![echo],
    );
    let session = open(&owner, "chat", &identity()).await;
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    next_event(&mut watch).await;
    let submission = session.submit("r1", "go").unwrap();
    // 工具登记/释放本身不是提交边界，活动观察只在成功 append 之后发布，
    // 所以"真的在执行工具"用同一 runtime 的活读核对（与 Python 参考一致）。
    tokio::time::timeout(WAIT, tool.entered.notified())
        .await
        .unwrap();
    let live = rows(&activity(&session))[0].clone();
    assert_eq!(
        (live["status"].as_str(), live["activity"].as_str()),
        (Some("working"), Some("tool")),
        "the real tool dispatch drives the live activity runtime"
    );
    // 观察侧只断言提交批能发布的事实：工具声明与 running 回执都已落盘。
    // 工具 metadata 事件沿同一通知交付，这里只认活动项。
    let mut seen_call = false;
    for _ in 0..12 {
        let event = next_event(&mut watch).await;
        if event["type"] == "tool" {
            continue;
        }
        assert_eq!(rows(&event).len(), 1);
        if !requests(&event).is_empty() {
            seen_call = true;
            break;
        }
    }
    assert!(
        seen_call,
        "the committed tool declaration batch is published"
    );
    tool.release.notify_one();
    model.release.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    // 终态批（持原观测 guard 提交）之后仍能交付：通知消费没有重复取得那把锁。
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let mut event = next_event(&mut watch).await;
    for _ in 0..16 {
        // 终态行是 `completed` + `idle`：状态保留终态词，活动回到 idle。
        if event["type"] == "activity"
            && rows(&event)[0]["status"] == "completed"
            && rows(&event)[0]["activity"] == "idle"
            && requests(&event)
                .first()
                .is_some_and(|request| request["status"] == "completed")
        {
            break;
        }
        event = next_event(&mut watch).await;
    }
    assert_eq!(rows(&event)[0]["status"], "completed");
    assert_eq!(rows(&event)[0]["activity"], "idle");
    assert_eq!(requests(&event)[0]["status"], "completed");
    drop(watch);
    owner.close().await;
}

#[tokio::test]
async fn held_notices_end_a_slow_observer_without_blocking_the_commit() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", (0..16).map(|_| step(text())).collect())]);
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(), &script, &policy, vec![]);
    let session = open(&owner, "chat", &identity()).await;
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let initial = next_event(&mut watch).await;
    assert_eq!(initial["type"], "snapshot");
    // 不消费地推进远超额度：提交照常成功，观察以 slow-observer 结束。
    for index in 0..12 {
        completed(&session, &format!("r{index}"), "go").await;
    }
    let error = next_error(&mut watch).await;
    assert_eq!((error.code.as_str(), error.status), ("slow-observer", 503));
    ended(&mut watch).await;
    // 业务侧不受影响：新提交仍能完成。
    completed(&session, "after", "go").await;
    assert_eq!(requests(&activity(&session)).len(), 13);
    owner.close().await;
}

#[tokio::test]
async fn a_pending_poll_wakes_on_the_next_commit_and_drop_releases_only_the_observation() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", (0..4).map(|_| step(text())).collect())]);
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(), &script, &policy, vec![]);
    let session = open(&owner, "chat", &identity()).await;
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    next_event(&mut watch).await;
    // 先挂起一次 poll，再由真实提交把它唤醒。
    let commit = async {
        tokio::task::yield_now().await;
        completed(&session, "r1", "go").await;
    };
    let (event, ()) = tokio::join!(watch.next(), commit);
    let event = event.expect("watch ended").unwrap();
    assert_eq!(event["type"], "activity");
    // drop 只释放这一条观察：业务继续可用，且不再有投递。
    drop(watch);
    completed(&session, "r2", "go").await;
    assert_eq!(requests(&activity(&session)).len(), 2);
    owner.close().await;
}

#[tokio::test]
async fn idle_close_ends_every_observation_before_the_business_join() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", vec![step(text())])]);
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(), &script, &policy, vec![]);
    let session = open(&owner, "chat", &identity()).await;
    let mut watching = session.watch(WatchQuery::default()).unwrap();
    let mut idle = session.watch(WatchQuery::default()).unwrap();
    next_event(&mut watching).await;
    let (closed, ()) = tokio::join!(
        async {
            tokio::time::timeout(WAIT, watching.next())
                .await
                .expect("close did not wake the pending poll")
                .expect("watch ended")
                .unwrap_err()
        },
        async {
            tokio::task::yield_now().await;
            owner.close().await;
        }
    );
    assert_eq!(
        (closed.code.as_str(), closed.status),
        ("session-closed", 503)
    );
    // 已经结束的观察不会再泄露排队项，第二次就是普通结束。
    ended(&mut watching).await;
    // 从未投递过的观察也直接以关闭结束，而不是先交付排队的终态。
    let error = next_error(&mut idle).await;
    assert_eq!((error.code.as_str(), error.status), ("session-closed", 503));
    ended(&mut idle).await;
}

#[tokio::test]
async fn denied_and_unknown_authority_end_the_observation_once() {
    let _serial = SERIAL.lock().await;
    for (deny, unknown, code, status) in [
        (true, false, "forbidden", 403),
        (false, true, "authorization-unavailable", 503),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let script = Script::new(vec![("Main", vec![step(text())])]);
        let policy = Arc::new(Policy::default());
        let owner = server(directory.path(), chat(), &script, &policy, vec![]);
        let session = open(&owner, "chat", &identity()).await;
        if deny {
            policy.deny("read");
        } else if unknown {
            policy.unknown("read");
        }
        let mut watch = session.watch(WatchQuery::default()).unwrap();
        let error = next_error(&mut watch).await;
        assert_eq!((error.code.as_str(), error.status), (code, status));
        // 失败只交付一次，之后是普通结束。
        ended(&mut watch).await;
        owner.close().await;
    }
}

#[tokio::test]
async fn a_panicking_read_callback_ends_the_observation_once() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let panics = Arc::new(AtomicBool::new(true));
    let throwing: Authorize = {
        let panics = Arc::clone(&panics);
        // 只有观察交付的那次读取回调会 panic：create 不属于本次交付边界，
        // 也不能让会话根本建不起来。
        Arc::new(move |access| {
            if access["action"] == "read" && panics.swap(false, Ordering::SeqCst) {
                panic!("host callback failed");
            }
            Decision::Allow
        })
    };
    let owner = AgentServer::create(ServerOptions {
        data_dir: directory.path().into(),
        channels: vec![chat()],
        mcp_sources: Vec::new(),
        registered_tools: vec![],
        providers: vec![provider()],
        authorize: throwing,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Script::idle() as Arc<dyn Protocol>),
    })
    .unwrap();
    let session = open(&owner, "chat", &identity()).await;
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let failure = AssertUnwindSafe(watch.next()).catch_unwind().await;
    assert!(
        failure.is_err(),
        "the host panic is not swallowed by the observation"
    );
    let error = next_error(&mut watch).await;
    assert_eq!(
        (error.code.as_str(), error.status),
        ("observation-failed", 503)
    );
    ended(&mut watch).await;
    drop(watch);
    owner.close().await;
}

#[tokio::test]
async fn initial_tools_follow_insertion_order_with_saved_fields_only() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", vec![step(call("echo")), step(text())])]);
    let policy = Arc::new(Policy::default());
    let owner = server(
        directory.path(),
        chat_with_tool(),
        &script,
        &policy,
        vec![echo_tool()],
    );
    let session = open(&owner, "chat", &identity()).await;
    completed(&session, "r1", "go").await;

    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let initial = next_event(&mut watch).await;
    assert_eq!(initial["type"], "snapshot");
    // 初始项之后按原 call 首插顺序交付当时可见的全部工具；同组共用同一 seq。
    let tool = next_event(&mut watch).await;
    assert_eq!(tool["type"], "tool");
    assert_eq!(tool["sessionId"], session.session_id());
    assert_eq!(tool["commitSeq"], initial["commitSeq"]);
    assert_eq!(tool["conversationId"], rows(&initial)[0]["conversationId"]);
    let call_ref = tool["callRef"].clone();
    assert_eq!(tool["name"], "echo");
    assert_eq!(
        tool["status"], "completed",
        "paired declaration and receipt is completed"
    );
    assert_eq!(tool["startedAt"], Value::Null, "missing times stay null");
    assert_eq!(tool["finishedAt"], Value::Null);
    // 小参数内联保存原 UTF-8：digest 是对原串的 SHA-256。
    assert_eq!(tool["argsDigest"], json!(sha256_hex("{}")));
    quiet(&mut watch).await;

    // conversation scope 沿既有过滤：同一批工具仍然可见。
    let conversation = rows(&initial)[0]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut scoped = session.watch(scope(Some(&conversation))).unwrap();
    let scoped_snapshot = next_event(&mut scoped).await;
    assert_eq!(scoped_snapshot["type"], "snapshot");
    let scoped_tool = next_event(&mut scoped).await;
    assert_eq!(scoped_tool["type"], "tool");
    assert_eq!(scoped_tool["callRef"], call_ref);
    assert_eq!(scoped_tool["commitSeq"], scoped_snapshot["commitSeq"]);
    quiet(&mut scoped).await;
    drop(watch);
    drop(scoped);
    owner.close().await;
}

#[tokio::test]
async fn changed_notices_deliver_their_tools_and_release_at_the_last_item() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![(
        "Main",
        vec![step(call("echo")), step(call("echo")), step(text())],
    )]);
    let policy = Arc::new(Policy::default());
    let owner = server(
        directory.path(),
        chat_with_tool(),
        &script,
        &policy,
        vec![echo_tool()],
    );
    let session = open(&owner, "chat", &identity()).await;
    let submission = session.submit("r1", "go").unwrap();
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let initial = next_event(&mut watch).await;
    assert_eq!(initial["type"], "snapshot");

    // 收集到终态活动项为止；工具事件紧跟其通知的活动项并共用同一 seq。
    let mut tools: Vec<(u64, String)> = Vec::new();
    let mut last_activity = 0u64;
    loop {
        let event = next_event(&mut watch).await;
        if event["type"] == "tool" {
            let seq = event["commitSeq"].as_u64().unwrap();
            assert_eq!(
                seq, last_activity,
                "the group's tool items share the notice's committed seq"
            );
            tools.push((seq, event["callRef"].as_str().unwrap().to_owned()));
            continue;
        }
        last_activity = event["commitSeq"].as_u64().unwrap();
        if rows(&event)[0]["status"] == "completed"
            && requests(&event)
                .first()
                .is_some_and(|request| request["status"] == "completed")
        {
            break;
        }
    }
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    // 每次触及 call 的提交各交付一次：声明与回执两批各一次，两次工具按批序。
    assert_eq!(
        tools.len(),
        4,
        "declaration and receipt notices each deliver"
    );
    assert_eq!(
        tools[0].1, tools[1].1,
        "one call delivered by both its batches"
    );
    assert_eq!(tools[2].1, tools[3].1);
    assert_ne!(tools[0].1, tools[2].1, "different calls keep notice order");
    // 组内末项交付之后额度释放：下一通知照常到达（收集循环已证明），此处无残留。
    quiet(&mut watch).await;
    drop(watch);
    owner.close().await;
}

#[tokio::test]
async fn a_denied_read_between_tool_items_ends_the_observation_once() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("Main", vec![step(call("echo")), step(text())])]);
    let policy = Arc::new(Policy::default());
    let owner = server(
        directory.path(),
        chat_with_tool(),
        &script,
        &policy,
        vec![echo_tool()],
    );
    let session = open(&owner, "chat", &identity()).await;
    let submission = session.submit("r1", "go").unwrap();
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    next_event(&mut watch).await;
    // 找到带工具的活动项：它的下一项就是该组的工具项。
    loop {
        let event = next_event(&mut watch).await;
        if event["type"] == "activity" && rows(&event)[0]["toolCalls"].as_u64().unwrap_or(0) >= 1 {
            break;
        }
    }
    // 逐项撤权：工具项交付前的当前 read 被拒，观察以一次失败结束。
    policy.deny("read");
    let error = next_error(&mut watch).await;
    assert_eq!((error.code.as_str(), error.status), ("forbidden", 403));
    ended(&mut watch).await;
    // 已提交业务不受观察失败影响。
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    owner.close().await;
}

#[tokio::test]
async fn args_digest_states_cover_saved_raw_and_referenced_shapes() {
    let _serial = SERIAL.lock().await;
    // (a) 70KiB 参数超过内联上限：rawArguments 只剩引用标记，digest 为 null。
    {
        let directory = tempfile::tempdir().unwrap();
        let large = format!("{{\"blob\":\"{}\"}}", "x".repeat(70_000));
        let script = Script::new(vec![(
            "Main",
            vec![step(call_args("echo", &large)), step(text())],
        )]);
        let policy = Arc::new(Policy::default());
        let owner = server(
            directory.path(),
            chat_with_tool(),
            &script,
            &policy,
            vec![echo_tool()],
        );
        let session = open(&owner, "chat", &identity()).await;
        completed(&session, "r1", "go").await;
        let mut watch = session.watch(WatchQuery::default()).unwrap();
        next_event(&mut watch).await;
        let tool = next_event(&mut watch).await;
        assert_eq!(tool["type"], "tool");
        assert_eq!(
            tool["argsDigest"],
            Value::Null,
            "the marker is an address, never a digest of it or of the arguments"
        );
        quiet(&mut watch).await;
        drop(watch);
        owner.close().await;
    }
    // (b) 保存的 argsDigest 只在严格存储形态下原样复用（冷改写 Journal）。
    {
        let directory = tempfile::tempdir().unwrap();
        let script = Script::new(vec![("Main", vec![step(call("echo")), step(text())])]);
        let policy = Arc::new(Policy::default());
        let owner = server(
            directory.path(),
            chat_with_tool(),
            &script,
            &policy,
            vec![echo_tool()],
        );
        let session = open(&owner, "chat", &identity()).await;
        completed(&session, "r1", "go").await;
        let session_id = session.session_id().to_owned();
        let key = first_call_key(directory.path(), "chat", &session_id);
        owner.close().await;
        mutate(directory.path(), "chat", &session_id, &key, |call| {
            call["argsDigest"] = json!("bb".repeat(32));
        });
        let cold_script = Script::idle();
        let cold_policy = Arc::new(Policy::default());
        let owner = server(
            directory.path(),
            chat_with_tool(),
            &cold_script,
            &cold_policy,
            vec![echo_tool()],
        );
        let session = open(&owner, "chat", &session_id).await;
        let mut watch = session.watch(WatchQuery::default()).unwrap();
        next_event(&mut watch).await;
        let tool = next_event(&mut watch).await;
        assert_eq!(tool["type"], "tool");
        assert_eq!(tool["argsDigest"], json!("bb".repeat(32)));
        assert_eq!(tool["status"], "completed");
        quiet(&mut watch).await;
        drop(watch);
        owner.close().await;
    }
}

#[tokio::test]
async fn loop_scope_delivers_only_the_current_rounds_tools() {
    let _serial = SERIAL.lock().await;
    let time = Time::install();
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![(
        "Ask",
        vec![
            step(text()),
            step(call("echo")),
            step(end_call()),
            step(text()),
            step(call("echo")),
            step(end_call()),
        ],
    )]);
    let policy = Arc::new(Policy::default());
    let initial: solaris_agent::Initial = Arc::new(|content: &str| Ok(json!({"content": content})));
    let advance: Advance = Arc::new(|checkpoint: Value, context: WorkflowContext| {
        Box::pin(async move {
            context
                .investigate("probe", "ask", Some("material"))
                .await?;
            context.finish(json!({"round": checkpoint["round"]}))
        })
    });
    let owner = server(
        directory.path(),
        tick_with(initial, advance, asking_with_tool()),
        &script,
        &policy,
        vec![echo_tool()],
    );
    let session = open(&owner, "tick", &identity()).await;
    completed(&session, "first", "go").await;
    // 触发第二轮并等它收尾；两轮各含一次真实调查工具调用。
    time.at(START_MS + HOUR_MS);
    assert!(session.recover().unwrap());
    time.at(START_MS + 2 * HOUR_MS);
    time.fire();
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();

    // 观察初始项只交付当前轮可见的工具。全部插入序为 [echo1, end1, echo2, end2]，
    // 交付的必须恰好是当前轮的后两个：第一轮的调查调用不再出现。
    let mut call_refs: Vec<String> = Vec::new();
    for row in journal(directory.path(), "tick", session.session_id()) {
        for change in row["changes"].as_array().unwrap() {
            let Some(id) = change["id"].as_str().filter(|id| id.starts_with("call:")) else {
                continue;
            };
            let reference = id["call:".len()..].to_owned();
            if !call_refs.contains(&reference) {
                call_refs.push(reference);
            }
        }
    }
    assert_eq!(
        call_refs.len(),
        4,
        "two rounds, each an echo and an end call"
    );

    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let snapshot = next_event(&mut watch).await;
    assert_eq!(snapshot["type"], "snapshot");
    let echo = next_event(&mut watch).await;
    assert_eq!(echo["type"], "tool");
    assert_eq!(echo["name"], "echo");
    assert_eq!(echo["status"], "completed");
    let end = next_event(&mut watch).await;
    assert_eq!(end["type"], "tool");
    assert_eq!(end["name"], "end");
    assert_eq!(end["commitSeq"], echo["commitSeq"]);
    assert_eq!(echo["callRef"], json!(call_refs[2]));
    assert_eq!(end["callRef"], json!(call_refs[3]));
    quiet(&mut watch).await;
    drop(watch);
    owner.close().await;
}
