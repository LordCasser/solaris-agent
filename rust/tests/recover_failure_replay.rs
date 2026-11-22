//! 恢复重放已判定失败(Tier 2/3 定向验收)。
//!
//! 一次发送在派发**之前**登记 attempt,又在同一个日志 id 下用终态记录补全它。
//! 进程死在这两次写之间时,失败已经落成 `failed` + `code`(以及记录允许保留的
//! 那一份 `{"upstream":{"type":"…"}}`),输入的终态却没有提交:盘上留下的是一个
//! **判定**,不是丢失的结局。冷开后的 `recover()` 因此重放它——`code` 与诊断都
//! 读自记录,既不重新派发也不重新推导原因——而不是把输入改写成 `result-unknown`。
//!
//! 每个用例都先让失败真实发生,再从日志里删掉提交终态的那一批,把这一卷冻结成
//! 独立目录:冷服务器看到的正是被杀进程留下的那份字节。冷服务器的协议记录任何
//! 派发,所以「没有第二次调用」是断言而不是描述。直接请求(workflow/loop)两条
//! 路径按冻结请求自身的语义找回同一份请求,同样零派发。
//!
//! 停止决定与原期限保持既有优先序:它们以自己的终态收尾,不带重放的诊断。
//! `stop-unknown` 不是判定——那次发送的结局是丢了而不是判过——照旧可重发。
//! 委派 child 的终态只写 `code`(那条对话没有诊断字段),失败 attempt 允许保留的
//! 诊断仍留在 `attempt:<requestRef>:<n>.error.details`,重放不得把它降级成
//! `result-unknown`。
//!
//! 自带替身与临时目录,不与其他集成测试二进制共享代码。

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Delegation, Error, GenerationChannel,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, ServerOptions, Session,
    WorkflowChannel, WorkflowConfiguration, define_delegation, define_generation_channel,
    define_interactive_channel, define_loop_channel, define_workflow_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(20);
const PROVIDER: &str = "prov/text";
const UPSTREAM: &str = "api_error";
const PARENT_MARKER: &str = "Chat briefly.";
const PROBE_MARKER: &str = "Probe deeply.";
/// 任何一次不该发生的派发都立刻失败,而不是把等待拖到超时。
const RESEND: &str = "resend";

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id":"text","contextTokens":1000000,"maxOutputTokens":512}],
    })
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn upstream(tag: &str) -> Value {
    json!({"upstream": {"type": tag}})
}

fn model_failure(code: &str, details: Option<Value>) -> Error {
    let error = Error::model(code, matches!(code, "transport" | "rate-limit"));
    match details {
        Some(details) => error.with_details(details),
        None => error,
    }
}

/// 一次派发的结果:一个协议事件、发送前就失败,或挂在闩锁上。
enum Step {
    Event(Value),
    Fail(Error),
    /// 先打开 `started`,再一直等 `hold`:这次发送保持登记为 `pending`。
    Hang {
        started: Arc<Latch>,
        hold: Arc<Latch>,
    },
}

/// 一段脚本:一个对话(或整条单 lane 会话)按顺序消费的派发。
struct Lane {
    steps: Mutex<VecDeque<Step>>,
    calls: AtomicUsize,
}

impl Lane {
    fn new(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

/// 一次性闩锁:释放后保持释放。
#[derive(Default)]
struct Latch {
    open: std::sync::atomic::AtomicBool,
    notify: Notify,
}

impl Latch {
    fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// 先登记再查标志:登记之前的释放也由标志收下。
    async fn wait(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.open.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

/// 按冻结 system 指令里的标记把一次派发路由到它那条 lane。
///
/// 空标记匹配一切,单 lane 用例因此不需要伪造历史;没有脚本时按 [`RESEND`] 失败,
/// 于是「恢复又发了一次」会以终态而不是超时暴露。
struct Router {
    lanes: Vec<(&'static str, Arc<Lane>)>,
}

impl Router {
    fn new(lanes: Vec<(&'static str, Arc<Lane>)>) -> Arc<Self> {
        Arc::new(Self { lanes })
    }

    fn lane(&self, marker: &str) -> &Arc<Lane> {
        self.lanes
            .iter()
            .find(|(key, _)| marker.contains(key))
            .map(|(_, lane)| lane)
            .expect("one lane answers every dispatch")
    }

    fn calls(&self, marker: &str) -> usize {
        self.lane(marker).calls()
    }
}

#[async_trait]
impl Protocol for Router {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let marker = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        let lane = self.lane(marker);
        lane.calls.fetch_add(1, Ordering::SeqCst);
        let step = lane.steps.lock().unwrap().pop_front();
        match step {
            Some(Step::Event(event)) => {
                Ok(Box::pin(futures_util::stream::once(
                    async move { Ok(event) },
                )))
            }
            Some(Step::Fail(error)) => Err(error),
            Some(Step::Hang { started, hold }) => {
                started.open();
                hold.wait().await;
                Err(Error::new(RESEND, 500))
            }
            None => Err(Error::new(RESEND, 500)),
        }
    }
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

fn create_call(key: &str, target: &str) -> Value {
    tool_result(&[(
        "conversation_create",
        &json!({"key": key, "target": target, "material": "find it"}).to_string(),
    )])
}

fn observe_children() -> Value {
    tool_result(&[("conversation_observe", r#"{"wait": true}"#)])
}

/// 一个带 `end` 完成候选的命名配置:直接请求与委派目标共用这个形状。
fn configuration(name: &str, instructions: &str) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: PROVIDER.into(),
        instructions: instructions.into(),
        tools: Some(vec![]),
        end: Some(
            json!({"type": "object", "properties": {"answer": {"type": "string"}},
                         "required": ["answer"]}),
        ),
        ..Default::default()
    }
}

fn delegation() -> Option<Delegation> {
    Some(
        define_delegation(Delegation {
            max_generation: 2,
            max_children: 4,
            targets: vec![configuration("probe", PROBE_MARKER)],
        })
        .unwrap(),
    )
}

fn generation() -> Channel {
    generation_with(None)
}

fn generation_with(timeout_ms: Option<u64>) -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: PROVIDER.into(),
        instructions: "Answer briefly.".into(),
        timeout_ms,
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn chat() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: PROVIDER.into(),
        instructions: PARENT_MARKER.into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn delegating() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: PROVIDER.into(),
        instructions: PARENT_MARKER.into(),
        delegation: delegation(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

/// 一条直接请求的流程:稳定 key 上采样,再把正文当作最终输出。
fn direct_advance() -> Advance {
    Arc::new(|_checkpoint: Value, ctx: solaris_agent::WorkflowContext| {
        Box::pin(async move {
            let answer = ctx.request("one", "ask", Some("material")).await?;
            ctx.finish(json!(answer))
        })
    })
}

fn flow() -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![configuration("ask", "Ask once.")],
        progress: None,
        initial: Arc::new(|content: &str| Ok(json!(content))),
        advance: direct_advance(),
        read_output: None,
        delegation: None,
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}

fn tick() -> Channel {
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 3_600_000,
        configurations: vec![configuration("ask", "Ask once.")],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|content: &str| Ok(json!({"question": content}))),
        advance: direct_advance(),
        read_output: None,
        delegation: None,
    })
    .unwrap()
    .into()
}

fn assemble(directory: &Path, channel: Channel, router: &Arc<Router>) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: directory.into(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(Arc::clone(router) as Arc<dyn Protocol>),
        registered_tools: vec![],
        mcp_sources: vec![],
    })
    .unwrap()
}

async fn open(server: &AgentServer, channel: &str) -> (String, Arc<Session>) {
    let id = Uuid::new_v4().to_string();
    (id.clone(), reopen(server, channel, &id).await)
}

async fn reopen(server: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    server
        .create_session(channel, id, principal(), None)
        .await
        .unwrap()
}

/// 提交一条输入并等到它的终态;失败就是终态,不是超时。
async fn settled(session: &Arc<Session>, request_id: &str, content: &str) -> Value {
    let submission = session.submit(request_id, content).unwrap();
    bounded(submission.wait()).await
}

async fn bounded(future: impl std::future::Future<Output = Value>) -> Value {
    tokio::time::timeout(WAIT, future).await.expect("settles")
}

fn journal(directory: &Path, channel: &str, id: &str) -> PathBuf {
    directory.join(channel).join(format!("{id}.jsonl"))
}

fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_else(|error| panic!("{path:?}: {error}"))
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn write(path: &Path, journal: Vec<Value>) {
    std::fs::write(
        path,
        journal
            .into_iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
}

/// 每个记录 id 的最新提交值,按已提交日志行读回。
fn records(directory: &Path, channel: &str, id: &str) -> BTreeMap<String, Value> {
    let mut latest = BTreeMap::new();
    for row in rows(&journal(directory, channel, id)) {
        for change in row["changes"].as_array().unwrap() {
            latest.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    latest
}

/// 已提交的失败 attempt(带 `number` 的终态),与输入终态分开读。
fn failed_attempt(committed: &BTreeMap<String, Value>) -> Value {
    let attempts: Vec<&Value> = committed
        .iter()
        .filter(|(id, value)| id.starts_with("attempt:") && value["status"] == "failed")
        .map(|(_, value)| value)
        .collect();
    assert_eq!(attempts.len(), 1, "{attempts:?}");
    attempts[0].clone()
}

fn attempts(committed: &BTreeMap<String, Value>) -> Vec<String> {
    committed
        .iter()
        .filter(|(id, _)| id.starts_with("attempt:"))
        .map(|(id, _)| id.clone())
        .collect()
}

/// 把这一卷的日志原样冻结到独立目录:冷重开看到的正是被杀进程留下的字节。
fn freeze(directory: &Path, channel: &str, id: &str) -> tempfile::TempDir {
    let frozen = tempfile::tempdir().unwrap();
    let target = journal(frozen.path(), channel, id);
    std::fs::create_dir_all(target.parent().unwrap()).unwrap();
    std::fs::copy(journal(directory, channel, id), &target).unwrap();
    frozen
}

/// 倒回崩溃那一刻:删掉提交 `terminal` 的那一批,留下已落盘的失败 attempt。
///
/// 崩在「失败 attempt 已写、终态未写」之间,进程留下的日志正是一个没有这批
/// 终态的日志;同一批里的其它变更(loop 的调度修订、调查闭合)也一并回到之前,
/// 因为那次提交本来就没有发生。
fn truncate_terminal(directory: &Path, channel: &str, id: &str, terminal: &str) -> Vec<Value> {
    let path = journal(directory, channel, id);
    let mut journal = rows(&path);
    let index = journal
        .iter()
        .rposition(|row| {
            row["changes"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|change| change["id"] == terminal && change["value"]["status"] == "failed")
        })
        .unwrap_or_else(|| panic!("no terminal batch for {terminal}"));
    let dropped = journal.split_off(index);
    write(&path, journal);
    dropped
}

/// 追加一条已保存的停止决定(`session` 的停止批同形),并保持输入未终态。
fn commit_stop(directory: &Path, channel: &str, id: &str, request_id: &str) {
    let path = journal(directory, channel, id);
    let mut journal = rows(&path);
    let seq = journal.last().unwrap()["seq"].as_u64().unwrap() + 1;
    journal.push(json!({
        "version": 1,
        "seq": seq,
        "changes": [{"id": "stop", "value": {
            "status": "cancelled",
            "requestId": request_id,
            "requestedAt": "2026-01-01T00:00:03Z",
        }}],
    }));
    write(&path, journal);
}

/// 把崩溃前仍 `pending` 的那条 attempt 改写成已落盘的失败判定。
///
/// 真实实现先登记 `pending` 再派发,失败在同一个日志 id 下补全;死在两次写之间
/// 留下的就是这里写出的形状。判据是**最新提交值**而不是出现过的那一行:日志是
/// 事件流,早先登记为 `pending` 的 attempt 之后可能已被成功记录补全。
fn commit_pending_failure(
    directory: &Path,
    channel: &str,
    id: &str,
    code: &str,
    details: Option<Value>,
) {
    let pending = |committed: &BTreeMap<String, Value>| {
        committed
            .iter()
            .filter(|(id, value)| id.starts_with("attempt:") && value["status"] == "pending")
            .map(|(id, value)| (id.clone(), value.clone()))
            .collect::<BTreeMap<_, _>>()
    };
    let open = pending(&records(directory, channel, id));
    assert_eq!(
        open.len(),
        1,
        "exactly one send was still in flight: {open:?}"
    );
    let (key, value) = open.into_iter().next().unwrap();
    let path = journal(directory, channel, id);
    let mut journal = rows(&path);
    for row in &mut journal {
        for change in row["changes"].as_array_mut().unwrap() {
            if change["id"] != key.as_str() {
                continue;
            }
            let mut judged = value.clone();
            judged["status"] = json!("failed");
            judged["finishedAt"] = json!("2026-01-01T00:00:02Z");
            judged["error"] = match &details {
                Some(details) => json!({"code": code, "details": details}),
                None => json!({"code": code}),
            };
            change["value"] = judged;
        }
    }
    write(&path, journal);
}

/// 把唯一一条已判定的失败改写成另一个 code(用于 `stop-unknown` 场景)。
fn rewrite_verdict(directory: &Path, channel: &str, id: &str, code: &str) {
    let judged = failed_attempt(&records(directory, channel, id));
    let path = journal(directory, channel, id);
    let mut journal = rows(&path);
    let mut rewritten = 0;
    for row in &mut journal {
        for change in row["changes"].as_array_mut().unwrap() {
            let key = change["id"].as_str().unwrap();
            if key.starts_with("attempt:") && change["value"]["status"] == "failed" {
                rewritten += 1;
                let mut value = judged.clone();
                value["error"] = json!({"code": code});
                change["value"] = value;
            }
        }
    }
    assert_eq!(rewritten, 1, "one judged attempt");
    write(&path, journal);
}

fn turn_of(committed: &BTreeMap<String, Value>, request_id: &str) -> String {
    committed[&format!("input:{request_id}")]["turnId"]
        .as_str()
        .expect("the input is bound to its main turn")
        .to_owned()
}

/// ① generation:崩溃丢掉的终态从失败 attempt 重放,code 与诊断深相等。
#[tokio::test]
async fn a_generation_failure_is_replayed_instead_of_result_unknown() {
    let directory = tempfile::tempdir().unwrap();
    let hot = Router::new(vec![(
        "",
        Lane::new(vec![Step::Fail(model_failure(
            "model-error",
            Some(upstream(UPSTREAM)),
        ))]),
    )]);
    let server = assemble(directory.path(), generation(), &hot);
    let (id, session) = open(&server, "gen").await;
    let outcome = settled(&session, "r1", "hello").await;
    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "model-error",
               "details": {"upstream": {"type": UPSTREAM}}, "retryable": false})
    );
    assert_eq!(hot.calls(""), 1);
    server.close().await;

    let judged = failed_attempt(&records(directory.path(), "gen", &id));
    assert_eq!(
        judged["error"],
        json!({"code": "model-error", "details": {"upstream": {"type": UPSTREAM}}})
    );
    let dropped = truncate_terminal(directory.path(), "gen", &id, "input:r1");
    assert_eq!(dropped.len(), 1, "只回退那次终态提交");
    let frozen = freeze(directory.path(), "gen", &id);
    assert_eq!(
        records(frozen.path(), "gen", &id)["input:r1"]["status"],
        "accepted",
        "崩溃窗口:输入仍未终态"
    );

    let cold = Router::new(vec![("", Lane::new(vec![]))]);
    let restored_server = assemble(frozen.path(), generation(), &cold);
    let restored = reopen(&restored_server, "gen", &id).await;
    let submission = restored.submit("r1", "ignored on replay").unwrap();
    restored_server.recover().unwrap();
    assert_eq!(bounded(submission.wait()).await, outcome);
    assert_eq!(cold.calls(""), 0, "重放不重发模型");

    let terminal = records(frozen.path(), "gen", &id);
    assert_eq!(
        (
            terminal["input:r1"]["status"].as_str(),
            terminal["input:r1"]["code"].as_str()
        ),
        (Some("failed"), Some("model-error"))
    );
    // 终态与 attempt 持有同一份诊断:恢复没有重新推导,也没有丢掉它。
    assert_eq!(terminal["input:r1"]["details"], judged["error"]["details"]);
    assert_eq!(
        terminal["input:r1"]["details"],
        json!({"upstream": {"type": UPSTREAM}})
    );
    // 零新增 attempt:判定的失败不是一条待重发的请求。
    assert_eq!(attempts(&terminal).len(), 1);
    let view = restored.find_input("r1").unwrap().unwrap();
    assert_eq!(
        view["error"],
        json!({"code": "model-error", "message": "model-error",
               "details": {"upstream": {"type": UPSTREAM}}})
    );
    restored_server.close().await;
}

/// ② interactive:同一形状落在自己的 turn 上(终态唯一在 turn)。
#[tokio::test]
async fn an_interactive_turn_replays_the_failure_it_judged() {
    let directory = tempfile::tempdir().unwrap();
    let hot = Router::new(vec![(
        "",
        Lane::new(vec![Step::Fail(model_failure(
            "model-error",
            Some(upstream(UPSTREAM)),
        ))]),
    )]);
    let server = assemble(directory.path(), chat(), &hot);
    let (id, session) = open(&server, "chat").await;
    let outcome = settled(&session, "r1", "hello").await;
    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "model-error",
               "details": {"upstream": {"type": UPSTREAM}}, "retryable": false})
    );
    server.close().await;

    let turn = turn_of(&records(directory.path(), "chat", &id), "r1");
    let judged = failed_attempt(&records(directory.path(), "chat", &id));
    truncate_terminal(directory.path(), "chat", &id, &format!("turn:{turn}"));
    let frozen = freeze(directory.path(), "chat", &id);
    assert_eq!(
        records(frozen.path(), "chat", &id)[&format!("turn:{turn}")]["status"],
        "running",
        "崩溃窗口:turn 仍开放"
    );

    let cold = Router::new(vec![("", Lane::new(vec![]))]);
    let restored_server = assemble(frozen.path(), chat(), &cold);
    let restored = reopen(&restored_server, "chat", &id).await;
    let submission = restored.submit("r1", "ignored on replay").unwrap();
    restored_server.recover().unwrap();
    assert_eq!(bounded(submission.wait()).await, outcome);
    assert_eq!(cold.calls(""), 0, "重放不重发模型");

    let terminal = records(frozen.path(), "chat", &id);
    assert_eq!(
        (
            terminal[&format!("turn:{turn}")]["status"].as_str(),
            terminal[&format!("turn:{turn}")]["code"].as_str()
        ),
        (Some("failed"), Some("model-error"))
    );
    assert_eq!(
        terminal[&format!("turn:{turn}")]["details"],
        judged["error"]["details"]
    );
    assert_eq!(attempts(&terminal).len(), 1);
    restored_server.close().await;
}

/// ③ 委派 child:重放的不是 `result-unknown`,而是它自己那一轮判定的 code。
#[tokio::test]
async fn a_child_closed_by_restart_keeps_the_code_its_own_round_judged() {
    let directory = tempfile::tempdir().unwrap();
    let started = Arc::new(Latch::default());
    let hold = Arc::new(Latch::default());
    let parent = Lane::new(vec![
        Step::Event(create_call("a", "probe")),
        Step::Event(observe_children()),
    ]);
    // child 的第一次采样停在闩锁上:此刻它的 attempt 已登记为 pending。
    let probe = Lane::new(vec![Step::Hang {
        started: Arc::clone(&started),
        hold: Arc::clone(&hold),
    }]);
    let hot = Router::new(vec![(PARENT_MARKER, parent), (PROBE_MARKER, probe)]);
    let server = assemble(directory.path(), delegating(), &hot);
    let (id, session) = open(&server, "chat").await;
    let _submission = session.submit("r1", "go").unwrap();
    started.wait().await;
    eventually(|| {
        let committed = records(directory.path(), "chat", &id);
        let waiting = committed.iter().any(|(key, value)| {
            key.starts_with("call:")
                && value["name"] == "conversation_observe"
                && value["status"] == "running"
        });
        let child = committed.iter().any(|(key, value)| {
            key.starts_with("conversation:child:") && value["status"] == "working"
        });
        let pending = committed
            .iter()
            .any(|(key, value)| key.starts_with("attempt:") && value["status"] == "pending");
        waiting && child && pending
    })
    .await;
    // 先冻结再关闭:关闭会把仍在飞的发送收成 stop-unknown,而崩溃留下的那一卷
    // 停在它还是 pending 的地方。
    let frozen = freeze(directory.path(), "chat", &id);
    server.close().await;

    // 崩溃窗口:child 那一轮已判定失败,child 终态没有提交。
    commit_pending_failure(
        frozen.path(),
        "chat",
        &id,
        "model-error",
        Some(upstream(UPSTREAM)),
    );
    let before = records(frozen.path(), "chat", &id);
    let child_key = before
        .keys()
        .find(|key| key.starts_with("conversation:child:"))
        .expect("one child conversation")
        .clone();
    assert_eq!(before[&child_key]["status"], "working");

    let parent = Lane::new(vec![Step::Event(text_result("parent done"))]);
    let probe = Lane::new(vec![Step::Event(text_result("never"))]);
    let cold = Router::new(vec![(PARENT_MARKER, parent), (PROBE_MARKER, probe)]);
    let restored_server = assemble(frozen.path(), delegating(), &cold);
    let restored = reopen(&restored_server, "chat", &id).await;
    let submission = restored.submit("r1", "ignored on replay").unwrap();
    restored_server.recover().unwrap();
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "completed", "output": "parent done"})
    );
    assert_eq!(cold.calls(PROBE_MARKER), 0, "child 的判定不重发");

    let after = records(frozen.path(), "chat", &id);
    let child = &after[&child_key];
    assert_eq!(
        (child["status"].as_str(), child["code"].as_str()),
        (Some("failed"), Some("model-error")),
        "不是 result-unknown"
    );
    // child 终态只写 code:这条对话没有诊断字段,诊断留在 attempt 上。
    assert!(child.get("details").is_none());
    let judged = failed_attempt(&after);
    assert_eq!(
        judged["error"],
        json!({"code": "model-error", "details": {"upstream": {"type": UPSTREAM}}})
    );
    restored_server.close().await;
}

/// ④ workflow 直接请求:重放同一份冻结请求,调用数保持 1。
#[tokio::test]
async fn a_workflow_direct_request_replays_its_judged_failure() {
    let directory = tempfile::tempdir().unwrap();
    let hot = Router::new(vec![(
        "",
        Lane::new(vec![Step::Fail(model_failure(
            "model-error",
            Some(upstream(UPSTREAM)),
        ))]),
    )]);
    let server = assemble(directory.path(), flow(), &hot);
    let (id, session) = open(&server, "flow").await;
    let outcome = settled(&session, "r1", "hello").await;
    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "model-error",
               "details": {"upstream": {"type": UPSTREAM}}, "retryable": false})
    );
    assert_eq!(hot.calls(""), 1);
    server.close().await;

    let before = records(directory.path(), "flow", &id);
    let judged = failed_attempt(&before);
    assert!(
        before["workflow"]["requests"].get("one").is_none(),
        "失败没有缓存"
    );
    truncate_terminal(directory.path(), "flow", &id, "input:r1");
    let frozen = freeze(directory.path(), "flow", &id);

    let cold = Router::new(vec![("", Lane::new(vec![]))]);
    let restored_server = assemble(frozen.path(), flow(), &cold);
    let restored = reopen(&restored_server, "flow", &id).await;
    let submission = restored.submit("r1", "ignored on replay").unwrap();
    restored_server.recover().unwrap();
    assert_eq!(bounded(submission.wait()).await, outcome);
    assert_eq!(cold.calls(""), 0, "重放不重发模型");

    let terminal = records(frozen.path(), "flow", &id);
    assert_eq!(
        (
            terminal["input:r1"]["status"].as_str(),
            terminal["input:r1"]["code"].as_str()
        ),
        (Some("failed"), Some("model-error"))
    );
    assert_eq!(terminal["input:r1"]["details"], judged["error"]["details"]);
    // 零第二次派发:冻结请求与 attempt 都没有增加。
    assert_eq!(
        terminal
            .keys()
            .filter(|key| key.starts_with("request:"))
            .count(),
        1
    );
    assert_eq!(attempts(&terminal).len(), 1);
    restored_server.close().await;
}

/// ⑤ loop:同一轮的直接请求同形,失败后仍按既有结算离开活动位。
#[tokio::test]
async fn a_loop_round_replays_the_same_direct_request() {
    let directory = tempfile::tempdir().unwrap();
    let hot = Router::new(vec![(
        "",
        Lane::new(vec![Step::Fail(model_failure(
            "model-error",
            Some(upstream(UPSTREAM)),
        ))]),
    )]);
    let server = assemble(directory.path(), tick(), &hot);
    let (id, session) = open(&server, "tick").await;
    let outcome = settled(&session, "r1", "daily").await;
    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "model-error",
               "details": {"upstream": {"type": UPSTREAM}}, "retryable": false})
    );
    assert_eq!(hot.calls(""), 1);
    server.close().await;

    let judged = failed_attempt(&records(directory.path(), "tick", &id));
    truncate_terminal(directory.path(), "tick", &id, "input:r1");
    let frozen = freeze(directory.path(), "tick", &id);

    let cold = Router::new(vec![("", Lane::new(vec![]))]);
    let restored_server = assemble(frozen.path(), tick(), &cold);
    let restored = reopen(&restored_server, "tick", &id).await;
    let submission = restored.submit("r1", "ignored on replay").unwrap();
    restored_server.recover().unwrap();
    assert_eq!(bounded(submission.wait()).await, outcome);
    assert_eq!(cold.calls(""), 0, "重放不重发模型");

    let terminal = records(frozen.path(), "tick", &id);
    assert_eq!(terminal["input:r1"]["code"], "model-error");
    assert_eq!(terminal["input:r1"]["details"], judged["error"]["details"]);
    assert_eq!(attempts(&terminal).len(), 1);
    // 这一轮失败后仍按既有结算离开活动位,只等下一个固定时点。
    let view = restored.view().unwrap();
    assert_eq!(
        (
            view["loop"]["active"].is_null(),
            view["loop"]["status"].as_str()
        ),
        (true, Some("waiting"))
    );
    restored_server.close().await;
}

/// ⑥ `stop-unknown` 不是判定:那一次发送的结局是丢了,照旧重发。
#[tokio::test]
async fn a_stop_unknown_attempt_is_still_resent() {
    let directory = tempfile::tempdir().unwrap();
    let hot = Router::new(vec![(
        "",
        Lane::new(vec![Step::Fail(model_failure(
            "model-error",
            Some(upstream(UPSTREAM)),
        ))]),
    )]);
    let server = assemble(directory.path(), flow(), &hot);
    let (id, session) = open(&server, "flow").await;
    settled(&session, "r1", "hello").await;
    server.close().await;

    truncate_terminal(directory.path(), "flow", &id, "input:r1");
    rewrite_verdict(directory.path(), "flow", &id, "stop-unknown");
    let frozen = freeze(directory.path(), "flow", &id);
    assert_eq!(
        failed_attempt(&records(frozen.path(), "flow", &id))["error"],
        json!({"code": "stop-unknown"})
    );

    let cold = Router::new(vec![(
        "",
        Lane::new(vec![Step::Event(text_result("replayed"))]),
    )]);
    let restored_server = assemble(frozen.path(), flow(), &cold);
    let restored = reopen(&restored_server, "flow", &id).await;
    let submission = restored.submit("r1", "ignored on replay").unwrap();
    restored_server.recover().unwrap();
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "completed", "output": "replayed"})
    );
    assert_eq!(cold.calls(""), 1, "未判定的发送仍可重发");
    let terminal = records(frozen.path(), "flow", &id);
    assert_eq!(
        terminal
            .keys()
            .filter(|key| key.starts_with("request:"))
            .count(),
        2,
        "重发冻结了一份新请求"
    );
    restored_server.close().await;
}

/// ⑦ 已保存的停止决定仍以自己的终态收尾:不带 code,也不带重放的诊断。
#[tokio::test]
async fn a_saved_stop_decision_still_wins_over_the_judged_failure() {
    let directory = tempfile::tempdir().unwrap();
    let hot = Router::new(vec![(
        "",
        Lane::new(vec![Step::Fail(model_failure(
            "model-error",
            Some(upstream(UPSTREAM)),
        ))]),
    )]);
    let server = assemble(directory.path(), generation(), &hot);
    let (id, session) = open(&server, "gen").await;
    settled(&session, "r1", "hello").await;
    server.close().await;

    truncate_terminal(directory.path(), "gen", &id, "input:r1");
    commit_stop(directory.path(), "gen", &id, "r1");
    let frozen = freeze(directory.path(), "gen", &id);

    let cold = Router::new(vec![("", Lane::new(vec![]))]);
    let restored_server = assemble(frozen.path(), generation(), &cold);
    let restored = reopen(&restored_server, "gen", &id).await;
    let submission = restored.submit("r1", "ignored on replay").unwrap();
    restored_server.recover().unwrap();
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "cancelled"})
    );
    assert_eq!(cold.calls(""), 0);
    let terminal = records(frozen.path(), "gen", &id);
    assert_eq!(terminal["input:r1"]["status"], "cancelled");
    assert!(terminal["input:r1"].get("code").is_none());
    assert!(
        terminal["input:r1"].get("details").is_none(),
        "取消终态不经营上一次原因"
    );
    // 失败 attempt 仍在盘上,只是不被重放成终态的原因。
    assert_eq!(
        failed_attempt(&terminal)["error"],
        json!({"code": "model-error", "details": {"upstream": {"type": UPSTREAM}}})
    );
    restored_server.close().await;
}

/// ⑧ 已到期的原期限同样先于重放:它判的是这条输入的期限,不是那一轮的结果。
#[tokio::test]
async fn an_already_reached_deadline_still_wins_over_the_judged_failure() {
    const TIMEOUT_MS: u64 = 500;
    let directory = tempfile::tempdir().unwrap();
    let hot = Router::new(vec![(
        "",
        Lane::new(vec![Step::Fail(model_failure(
            "model-error",
            Some(upstream(UPSTREAM)),
        ))]),
    )]);
    let server = assemble(directory.path(), generation_with(Some(TIMEOUT_MS)), &hot);
    let (id, session) = open(&server, "gen").await;
    settled(&session, "r1", "hello").await;
    server.close().await;

    let judged = failed_attempt(&records(directory.path(), "gen", &id));
    let deadline = records(directory.path(), "gen", &id)["input:r1"]["deadlineAt"].clone();
    assert!(deadline.is_string(), "接纳时已写入原期限");
    truncate_terminal(directory.path(), "gen", &id, "input:r1");
    let frozen = freeze(directory.path(), "gen", &id);
    // 崩溃后进程不再运行:期限在这段时间里到达。
    tokio::time::sleep(Duration::from_millis(TIMEOUT_MS + 100)).await;

    let cold = Router::new(vec![("", Lane::new(vec![]))]);
    let restored_server = assemble(frozen.path(), generation_with(Some(TIMEOUT_MS)), &cold);
    let restored = reopen(&restored_server, "gen", &id).await;
    let submission = restored.submit("r1", "ignored on replay").unwrap();
    restored_server.recover().unwrap();
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "failed", "code": "deadline"})
    );
    assert_eq!(cold.calls(""), 0);
    let terminal = records(frozen.path(), "gen", &id);
    assert_eq!(
        (
            terminal["input:r1"]["status"].as_str(),
            terminal["input:r1"]["code"].as_str()
        ),
        (Some("failed"), Some("deadline"))
    );
    assert_eq!(terminal["input:r1"]["deadlineAt"], deadline);
    assert!(
        terminal["input:r1"].get("details").is_none(),
        "期限终态不带上一轮的诊断"
    );
    // 失败 attempt 仍在盘上,只是期限比它更早成立。
    assert_eq!(judged["error"]["code"], "model-error");
    restored_server.close().await;
}

/// 等到日志出现预期的事实;轮询只推进时间,不代做任何提交。
async fn eventually(mut reached: impl FnMut() -> bool) {
    tokio::time::timeout(WAIT, async {
        while !reached() {
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the journal reached the position");
}
