//! F12 授权动作面端到端测试:submit/when_idle/recover 三态与派发前窗口。
//!
//! 对齐 `python/tests/test_auth_surface.py` 十项;另补 steer 的 replay read
//! 与新 ID 三态(Rust steer 与普通 submit 共用接纳边界,design-f12 D1),以及
//! D4 派发前窗口四用例。全部走真实公开入口:新 ID 的 deny/unknown 恰好花费
//! 一次 `submit` 询问、零追加、零宿主 staging 回调;replay 保持 `read`;
//! `when_idle` 由入口 `read` 裁决且等待零写入;`recover` 的收尾(优先序 1-3)
//! 在任何裁决下执行,门只拒续行;派发前窗口在最后一次宿主回调之后、attempt
//! 登记之前对同一冻结 History 复核一次,拒绝沿既有 failed 路径、不明映射
//! blocked,provider 零调用,压缩轮恰一次拒绝。动作词汇表固化为
//! {create, submit, read, execute, cancel, rewind}。B3 收尾段拆分三用例与
//! B4 摘要发送前窗口用例补在文件尾:deny 的 recover 收尾段只落纯持久事实
//! (零晋升、零派发、过期 active 沿期限路径收尾、过期队首纯丢弃),存活
//! 队首等获准续行;摘要 attempt 在发送前对同一冻结 History 复核,拒绝时
//! provider 零调用。B3 复审第三轮补两个残余:期限判定先于挂起 observe
//! 等待的复活(已到期沿 deadline 收尾,deny 也照常落盘;未到期 deny 保持、
//! allow 复活),以及无中断工作的早退同样先丢弃过期队首。F12 复核第四轮
//! 补 loop 恢复收尾的定时器边界:deny 的收尾批落终态与调度修订但不重装
//! 定时器(走过下一时点零派发),allow 的首次 recover 即经
//! ScheduleWait/resume_wait 重装(第五轮裁定:收尾与装表一次完成)、下一
//! 时点恰派发一次;对照普通轮转的终态批照旧自动调度。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Clock, Decision, Delegation, Error,
    Initial, InteractiveChannel, LoopChannel, ModelStream, Protocol, ReadOutput, ServerOptions,
    Session, Submission, WorkflowChannel, WorkflowConfiguration, define_delegation,
    define_generation_channel, define_interactive_channel, define_loop_channel,
    define_workflow_channel, use_clock,
};
use tokio::sync::{Notify, Semaphore};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);
/// 只防死锁的入口屏障:信号可以提前到达,时限不证明产品速度。
const WAIT_ENTRY: Duration = Duration::from_secs(30);
/// 每个入口可发出的完整动作词汇表(design-f12 D1)。
const ACTIONS: [&str; 6] = ["create", "submit", "read", "execute", "cancel", "rewind"];

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

/// 小窗口 provider:让第二轮历史超过预算,触发派发前的压缩路径。
fn provider_small_window() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 6000, "maxOutputTokens": 200}],
    })
}

/// 一次挂起的模型流:started 通知已进入,release 放行。
struct Hold {
    started: Semaphore,
    release: Notify,
}

impl Hold {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            started: Semaphore::new(0),
            release: Notify::new(),
        })
    }

    async fn wait_started(&self) {
        tokio::time::timeout(WAIT_ENTRY, self.started.acquire())
            .await
            .expect("held work never started")
            .unwrap()
            .forget();
    }

    fn release(&self) {
        self.release.notify_one();
    }
}

/// 一步协议脚本:直接回执,或先挂起等待 release。
struct Step {
    result: Value,
    hold: Option<Arc<Hold>>,
}

impl Step {
    fn reply(result: Value) -> Self {
        Self { result, hold: None }
    }

    fn held(result: Value, hold: Arc<Hold>) -> Self {
        Self {
            result,
            hold: Some(hold),
        }
    }
}

fn answer(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

fn tools(names: &[&str]) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": names
        .iter()
        .enumerate()
        .map(|(index, name)| json!({
            "id": format!("call-{index}"),
            "name": name,
            "arguments": json!({"q": "original"}).to_string(),
        }))
        .collect::<Vec<_>>()})
}

/// 可编排协议替身:按步骤回执;`on_call` 在每次派发前收到调用序号,
/// 供压缩用例把撤权插在摘要派发(压缩采用)之前。
///
/// 委派 child 的请求按其 system 前缀里的目标指令识别,走 `child_steps`
/// 队列;队列为空时退回主队列(非委派用例不受影响)。
struct Script {
    steps: std::sync::Mutex<VecDeque<Step>>,
    child_steps: std::sync::Mutex<VecDeque<Step>>,
    calls: AtomicUsize,
    on_call: std::sync::Mutex<Option<Box<dyn Fn(usize) + Send + Sync>>>,
}

use std::collections::VecDeque;

impl Script {
    fn with_steps(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            steps: std::sync::Mutex::new(steps.into()),
            child_steps: std::sync::Mutex::new(VecDeque::new()),
            calls: AtomicUsize::new(0),
            on_call: std::sync::Mutex::new(None),
        })
    }

    fn with_child_steps(steps: Vec<Step>, child_steps: Vec<Step>) -> Arc<Self> {
        let script = Self::with_steps(steps);
        *script.child_steps.lock().unwrap() = child_steps.into();
        script
    }

    fn with_steps_and_on_call(
        steps: Vec<Step>,
        on_call: impl Fn(usize) + Send + Sync + 'static,
    ) -> Arc<Self> {
        let script = Self::with_steps(steps);
        *script.on_call.lock().unwrap() = Some(Box::new(on_call));
        script
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let number = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(on_call) = self.on_call.lock().unwrap().as_ref() {
            on_call(number);
        }
        let child = request["payload"]["messages"][0]["content"]
            .as_str()
            .is_some_and(|content| content.contains("Child probe."));
        let step = if child {
            self.child_steps
                .lock()
                .unwrap()
                .pop_front()
                .or_else(|| self.steps.lock().unwrap().pop_front())
        } else {
            self.steps.lock().unwrap().pop_front()
        }
        .expect("unexpected model call");
        if let Some(hold) = &step.hold {
            hold.started.add_permits(1);
            tokio::time::timeout(WAIT, hold.release.notified())
                .await
                .expect("held model was neither released nor closed");
        }
        let result = step.result;
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 按 action 注入裁决并记录每次询问顺序。
///
/// `flip_after_execute` 在第 N 次**无 tool** 的 execute 询问(请求冻结里的
/// 派发授权;工具派发的 execute 带 tool 字段,不计数)之后翻转 `read` 裁决,
/// 用于在「最后一次宿主回调」处制造一次当前授权变化。
struct Policy {
    actions: std::sync::Mutex<Vec<String>>,
    rules: std::sync::Mutex<BTreeMap<String, Decision>>,
    flip: std::sync::Mutex<Option<(usize, Decision)>>,
    plain_executes: AtomicUsize,
}

impl Policy {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            actions: std::sync::Mutex::new(Vec::new()),
            rules: std::sync::Mutex::new(BTreeMap::new()),
            flip: std::sync::Mutex::new(None),
            plain_executes: AtomicUsize::new(0),
        })
    }

    fn rule(&self, action: &str, decision: Decision) {
        self.rules
            .lock()
            .unwrap()
            .insert(action.to_owned(), decision);
    }

    fn clear(&self, action: &str) {
        self.rules.lock().unwrap().remove(action);
    }

    fn flip_after_execute(&self, nth: usize, decision: Decision) {
        *self.flip.lock().unwrap() = Some((nth, decision));
    }

    fn recorded(&self) -> Vec<String> {
        self.actions.lock().unwrap().clone()
    }

    fn clear_recorded(&self) {
        self.actions.lock().unwrap().clear();
    }

    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = Arc::clone(self);
        Arc::new(move |access: &Value| {
            let action = access["action"].as_str().unwrap_or_default().to_owned();
            policy.actions.lock().unwrap().push(action.clone());
            if action == "execute" && access["tool"].is_null() {
                let count = policy.plain_executes.fetch_add(1, Ordering::SeqCst) + 1;
                if let Some((nth, decision)) = policy.flip.lock().unwrap().as_ref() {
                    if count >= *nth {
                        policy.rule("read", *decision);
                    }
                }
            }
            policy
                .rules
                .lock()
                .unwrap()
                .get(&action)
                .copied()
                .unwrap_or(Decision::Allow)
        })
    }
}

fn uppercase() -> ReadOutput {
    Arc::new(|text: &str, _content: &Value| Ok(json!({"text": text.to_uppercase()})))
}

fn generation_channel() -> Channel {
    define_generation_channel(solaris_agent::GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer.".into(),
        read_output: Some(uppercase()),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn chat_channel(tools: Option<Vec<String>>) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools,
        timeout_ms: Some(60_000),
        ..Default::default()
    })
    .unwrap()
    .into()
}

/// 带委派的 interactive channel:child 停在 `fetch` 闩锁上时,主轮的
/// observe(wait) 是唯一可挂起的中断点。
fn chat_delegated_channel(timeout_ms: u64) -> Channel {
    let delegation = define_delegation(Delegation {
        max_generation: 1,
        max_children: 4,
        targets: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Child probe.".into(),
            tools: Some(vec!["fetch".into()]),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }],
    })
    .unwrap();
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        // 目标声明的 fetch 必须落在 channel 面内。
        tools: Some(vec!["fetch".into()]),
        delegation: Some(delegation),
        timeout_ms: Some(timeout_ms),
        ..Default::default()
    })
    .unwrap()
    .into()
}

/// 自带参数的工具批次回执(`tools()` 只会生成 `{"q":"original"}`)。
fn tool_calls(calls: &[(&str, Value)]) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": calls
        .iter()
        .enumerate()
        .map(|(index, (name, arguments))| json!({
            "id": format!("call-{index}"),
            "name": name,
            "arguments": arguments.to_string(),
        }))
        .collect::<Vec<_>>()})
}

fn flow_channel(
    name: &str,
    interval_ms: Option<u64>,
    initial: Initial,
    advance: Advance,
) -> Channel {
    let configuration = WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Idle.".into(),
        ..Default::default()
    };
    if let Some(interval_ms) = interval_ms {
        define_loop_channel(LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: name.into(),
            version: "1".into(),
            interval_ms,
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
    } else {
        define_workflow_channel(WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: name.into(),
            version: "1".into(),
            configurations: vec![configuration],
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial,
            advance,
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
        .unwrap()
        .into()
    }
}

fn options(
    dir: &Path,
    channels: Vec<Channel>,
    protocol: Arc<Script>,
    authorize: Authorize,
    providers: Vec<Value>,
    registered_tools: Vec<solaris_agent::ToolDefinition>,
) -> ServerOptions {
    ServerOptions {
        data_dir: dir.to_path_buf(),
        channels,
        mcp_sources: Vec::new(),
        registered_tools,
        providers,
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    }
}

fn server(
    dir: &Path,
    channels: Vec<Channel>,
    script: Arc<Script>,
    policy: &Arc<Policy>,
) -> AgentServer {
    AgentServer::create(options(
        dir,
        channels,
        script,
        policy.authorize(),
        vec![provider()],
        Vec::new(),
    ))
    .unwrap()
}

async fn open(owner: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    tokio::time::timeout(
        WAIT_ENTRY,
        owner.create_session(
            channel,
            id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        ),
    )
    .await
    .expect("session creation did not settle")
    .unwrap()
}

async fn close(owner: AgentServer) {
    tokio::time::timeout(WAIT_ENTRY, owner.close())
        .await
        .expect("server close did not settle");
}

async fn settled(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait())
        .await
        .expect("submission did not settle")
}

fn journal(dir: &Path, channel: &str, id: &str) -> PathBuf {
    dir.join(channel).join(format!("{id}.jsonl"))
}

fn bytes_of(journal: &Path) -> Vec<u8> {
    std::fs::read(journal).unwrap()
}

/// journal 里全部 change 合并后的记录(id → 最新值)。
fn records(journal: &Path) -> BTreeMap<String, Value> {
    std::fs::read_to_string(journal)
        .unwrap()
        .lines()
        .flat_map(|row| {
            row.parse::<Value>().unwrap()["changes"]
                .as_array()
                .unwrap()
                .clone()
        })
        .map(|change| {
            (
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            )
        })
        .collect()
}

fn record(journal: &Path, id: &str) -> Value {
    records(journal)
        .get(id)
        .cloned()
        .unwrap_or_else(|| panic!("{id} missing"))
}

/// interactive 输入的终态归 turn:找到该输入绑定的唯一 turn 记录。
fn turn_record(journal: &Path) -> Value {
    records(journal)
        .into_iter()
        .find(|(id, _)| id.starts_with("turn:"))
        .expect("the admitted input opened a turn")
        .1
}

/// 一次被拒的异步入口:恰好一次对应动作询问、零追加。
async fn refused<T, F>(
    policy: &Arc<Policy>,
    journal_path: &Path,
    action: &str,
    decision: Decision,
    code: &str,
    status: u16,
    call: impl FnOnce() -> F,
) where
    F: std::future::Future<Output = Result<T, Error>>,
{
    let before = bytes_of(journal_path);
    policy.rule(action, decision);
    policy.clear_recorded();
    let result = call().await;
    policy.clear(action);
    let error = match result {
        Ok(_) => panic!("a refused entry must not deliver"),
        Err(error) => error,
    };
    assert_eq!(
        (error.code.as_str(), error.status),
        (code, status),
        "{error:?}"
    );
    assert_eq!(
        policy.recorded(),
        vec![action.to_owned()],
        "a refusal must cost exactly one {action} ask"
    );
    assert_eq!(
        bytes_of(journal_path),
        before,
        "a refusal must cost zero appends"
    );
}

/// [`refused`] 的同步入口变体。
fn refused_sync<T>(
    policy: &Arc<Policy>,
    journal_path: &Path,
    action: &str,
    decision: Decision,
    code: &str,
    status: u16,
    call: impl FnOnce() -> Result<T, Error>,
) {
    let before = bytes_of(journal_path);
    policy.rule(action, decision);
    policy.clear_recorded();
    let result = call();
    policy.clear(action);
    let error = match result {
        Ok(_) => panic!("a refused entry must not deliver"),
        Err(error) => error,
    };
    assert_eq!(
        (error.code.as_str(), error.status),
        (code, status),
        "{error:?}"
    );
    assert_eq!(
        policy.recorded(),
        vec![action.to_owned()],
        "a refusal must cost exactly one {action} ask"
    );
    assert_eq!(
        bytes_of(journal_path),
        before,
        "a refusal must cost zero appends"
    );
}

fn assert_tail(actions: &[String], tail: &[&str]) {
    let start = actions
        .len()
        .checked_sub(tail.len())
        .expect("actions shorter than tail");
    let observed: Vec<&str> = actions[start..].iter().map(String::as_str).collect();
    assert_eq!(observed, tail, "unexpected final authorization sequence");
}

async fn still_pending(submission: &Submission) {
    assert!(
        tokio::time::timeout(Duration::from_millis(50), submission.wait())
            .await
            .is_err(),
        "the held submission must stay pending"
    );
}

// ---------------------------------------------------------------------------
// D1:新 ID submit 门,四入口
// ---------------------------------------------------------------------------

/// 镜像 python test_submit_new_id_three_states:generation 的新 ID 三态。
#[tokio::test]
async fn submit_new_id_three_states() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Script::with_steps(vec![Step::reply(answer("answer"))]);
    let policy = Policy::new();
    let owner = server(
        dir.path(),
        vec![generation_channel()],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "gen", &id).await;
    assert_eq!(policy.recorded(), ["create"]);
    let journal = journal(dir.path(), "gen", &id);

    refused_sync(
        &policy,
        &journal,
        "submit",
        Decision::Deny,
        "forbidden",
        403,
        || session.submit("r1", "hello"),
    );
    refused_sync(
        &policy,
        &journal,
        "submit",
        Decision::Unknown,
        "authorization-unavailable",
        503,
        || session.submit("r1", "hello"),
    );

    policy.clear_recorded();
    let submission = session.submit("r1", "hello").unwrap();
    assert_eq!(policy.recorded()[0], "submit");
    assert_eq!(
        settled(&submission).await,
        json!({"status": "completed", "output": {"text": "ANSWER"}})
    );
    let actions = policy.recorded();
    assert_eq!(actions[0], "submit");
    assert!(actions.contains(&"execute".to_owned()));
    assert!(
        actions
            .iter()
            .all(|action| ACTIONS.contains(&action.as_str()))
    );
    close(owner).await;
}

/// 镜像 python test_workflow_submit_new_id_three_states:拒绝零宿主 staging 回调。
#[tokio::test]
async fn workflow_submit_new_id_three_states() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let initial_calls: Arc<std::sync::Mutex<Vec<Value>>> = Arc::default();
    let initial: Initial = {
        let calls = Arc::clone(&initial_calls);
        Arc::new(move |content: &str| {
            calls.lock().unwrap().push(json!(content));
            Ok(json!({"job": content}))
        })
    };
    let advance: Advance = Arc::new(|state: Value, context: solaris_agent::WorkflowContext| {
        Box::pin(async move {
            context.finish(json!({"done": state["state"]["job"].clone()}))?;
            Ok(())
        })
    });
    let script = Script::with_steps(vec![Step::reply(answer("unused"))]);
    let policy = Policy::new();
    let owner = server(
        dir.path(),
        vec![flow_channel(
            "flow",
            None,
            Arc::clone(&initial),
            Arc::clone(&advance),
        )],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "flow", &id).await;
    let journal = journal(dir.path(), "flow", &id);

    refused_sync(
        &policy,
        &journal,
        "submit",
        Decision::Deny,
        "forbidden",
        403,
        || session.submit("w1", "job"),
    );
    assert!(initial_calls.lock().unwrap().is_empty());
    refused_sync(
        &policy,
        &journal,
        "submit",
        Decision::Unknown,
        "authorization-unavailable",
        503,
        || session.submit("w1", "job"),
    );
    assert!(initial_calls.lock().unwrap().is_empty());

    policy.clear_recorded();
    let submission = session.submit("w1", "job").unwrap();
    assert_eq!(policy.recorded()[0], "submit");
    assert_eq!(*initial_calls.lock().unwrap(), [json!("job")]);
    assert_eq!(
        settled(&submission).await,
        json!({"status": "completed", "output": {"done": "job"}})
    );
    assert!(policy.recorded().contains(&"execute".to_owned()));
    close(owner).await;
}

/// 镜像 python test_loop_first_round_three_states:首轮接纳同门。
#[tokio::test]
async fn loop_first_round_three_states() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let initial_calls: Arc<std::sync::Mutex<Vec<Value>>> = Arc::default();
    let initial: Initial = {
        let calls = Arc::clone(&initial_calls);
        Arc::new(move |content: &str| {
            calls.lock().unwrap().push(json!(content));
            Ok(json!({"job": content}))
        })
    };
    let advance: Advance = Arc::new(|_state: Value, context: solaris_agent::WorkflowContext| {
        Box::pin(async move {
            context.finish(json!({"done": true}))?;
            Ok(())
        })
    });
    let script = Script::with_steps(vec![Step::reply(answer("unused"))]);
    let policy = Policy::new();
    let owner = server(
        dir.path(),
        vec![flow_channel(
            "tick",
            Some(3_600_000),
            Arc::clone(&initial),
            advance,
        )],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "tick", &id).await;
    let journal = journal(dir.path(), "tick", &id);

    refused_sync(
        &policy,
        &journal,
        "submit",
        Decision::Deny,
        "forbidden",
        403,
        || session.submit("r1", "job"),
    );
    assert!(initial_calls.lock().unwrap().is_empty());
    refused_sync(
        &policy,
        &journal,
        "submit",
        Decision::Unknown,
        "authorization-unavailable",
        503,
        || session.submit("r1", "job"),
    );
    assert!(initial_calls.lock().unwrap().is_empty());

    policy.clear_recorded();
    let submission = session.submit("r1", "job").unwrap();
    assert_eq!(policy.recorded()[0], "submit");
    assert_eq!(*initial_calls.lock().unwrap(), [json!("job")]);
    assert_eq!(settled(&submission).await["status"], "completed");
    assert!(policy.recorded().contains(&"execute".to_owned()));
    close(owner).await;
}

/// 镜像 python test_continuation_new_id_three_states:门先于一切 staging,
/// replay 在被拒的 submit 下保持 read。
#[tokio::test]
async fn continuation_new_id_three_states() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let initial: Initial = Arc::new(|content: &str| Ok(json!({"job": content})));
    let advance: Advance = Arc::new(|state: Value, context: solaris_agent::WorkflowContext| {
        Box::pin(async move {
            context.finish(json!({"done": state["state"]["job"].clone()}))?;
            Ok(())
        })
    });
    let script = Script::with_steps(vec![Step::reply(answer("unused"))]);
    let policy = Policy::new();
    let owner = server(
        dir.path(),
        vec![flow_channel("flow", None, initial, advance)],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "flow", &id).await;
    let submission = session.submit("A", "job").unwrap();
    assert_eq!(
        settled(&submission).await,
        json!({"status": "completed", "output": {"done": "job"}})
    );
    let page = session.safe_points(None, None, None).unwrap();
    let start = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["kind"] == "workflow-start")
        .expect("a workflow session records a workflow-start point")["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let branch_a = page["branch"]["branchId"].as_str().unwrap().to_owned();
    let head = page["branch"]["head"].as_str().unwrap().to_owned();
    let receipt = session.rewind("restart", &start, &branch_a, &head).unwrap();
    let branch = receipt["branch"]["branchId"].as_str().unwrap().to_owned();
    let journal = journal(dir.path(), "flow", &id);

    refused_sync(
        &policy,
        &journal,
        "submit",
        Decision::Deny,
        "forbidden",
        403,
        || session.continue_workflow("C1", &branch),
    );
    refused_sync(
        &policy,
        &journal,
        "submit",
        Decision::Unknown,
        "authorization-unavailable",
        503,
        || session.continue_workflow("C1", &branch),
    );

    // 门先于一切 staging:放行路径先 submit,再是 staging 段采纳事实的 read。
    policy.clear_recorded();
    let continuation = session.continue_workflow("C1", &branch).unwrap();
    assert_eq!(policy.recorded(), ["submit", "read"]);
    assert_eq!(
        settled(&continuation).await,
        json!({"status": "completed", "output": {"done": "job"}})
    );
    // 被拒的 submit 下 replay 保持 read,返回原句柄。
    let before = bytes_of(&journal);
    policy.rule("submit", Decision::Deny);
    policy.clear_recorded();
    let replay = session.continue_workflow("C1", &branch).unwrap();
    policy.clear("submit");
    assert!(Arc::ptr_eq(&continuation, &replay));
    assert_eq!(policy.recorded(), ["read"]);
    assert_eq!(bytes_of(&journal), before);
    close(owner).await;
}

/// 镜像 python test_interrupt_and_send_new_input_three_states:submit 门先于
/// 它携带的打断,拒绝零接纳零停止;放行走一次合并批。
#[tokio::test]
async fn interrupt_and_send_new_input_three_states() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let hold = Hold::new();
    let script = Script::with_steps(vec![
        Step::held(answer("original"), Arc::clone(&hold)),
        Step::reply(answer("replacement")),
    ]);
    let policy = Policy::new();
    let owner = server(
        dir.path(),
        vec![chat_channel(None)],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "chat", &id).await;
    let owner_submission = session.submit("owner", "question").unwrap();
    hold.wait_started().await;
    let journal = journal(dir.path(), "chat", &id);

    refused(
        &policy,
        &journal,
        "submit",
        Decision::Deny,
        "forbidden",
        403,
        || session.interrupt_and_send("next", "hint", CancelOptions::default(), None),
    )
    .await;
    refused(
        &policy,
        &journal,
        "submit",
        Decision::Unknown,
        "authorization-unavailable",
        503,
        || session.interrupt_and_send("next", "hint", CancelOptions::default(), None),
    )
    .await;
    // 零接纳零停止:原 turn 未被打断,宿主没有看到 cancel 询问。
    assert_eq!(record(&journal, "input:owner")["status"], "accepted");
    still_pending(&owner_submission).await;
    assert_eq!(script.calls(), 1);

    // 放行:既有打断+接纳行为,一次合并批;submit 门先于它携带的 cancel。
    policy.clear_recorded();
    let interrupt = session
        .interrupt_and_send("next", "hint", CancelOptions::default(), None)
        .await
        .unwrap();
    let actions = policy.recorded();
    assert_eq!(
        &actions[..2],
        &["submit".to_owned(), "cancel".to_owned()],
        "the submit gate precedes the interrupt it carries"
    );
    let rows = std::fs::read_to_string(&journal).unwrap();
    let combined = rows
        .lines()
        .map(|line| line.parse::<Value>().unwrap())
        .find(|row| {
            let ids: Vec<&str> = row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|change| change["id"].as_str().unwrap())
                .collect();
            ids.contains(&"stop") && ids.contains(&"input:next")
        })
        .expect("the stop decision and the admitted input share one batch");
    let admitted = combined["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["id"] == "input:next")
        .unwrap()["value"]
        .clone();
    assert_eq!(admitted["status"], "queued");
    assert_eq!(
        settled(&owner_submission).await["status"],
        "cancelled",
        "the interrupted turn settles as cancelled"
    );
    assert_eq!(
        record(&journal, "input:next")["status"],
        "accepted",
        "the bounded settle promotes the admitted input before returning"
    );
    hold.release();
    assert_eq!(settled(&interrupt).await["status"], "completed");
    close(owner).await;
}

/// 镜像 python test_steer_new_id_three_states,补齐 Rust steer 的新 ID 门:
/// 三态拒绝零写入,放行登记 queued/next-step 且不派发。
#[tokio::test]
async fn steer_new_id_three_states() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let hold = Hold::new();
    let script = Script::with_steps(vec![Step::held(answer("original"), Arc::clone(&hold))]);
    let policy = Policy::new();
    let owner = server(
        dir.path(),
        vec![chat_channel(None)],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "chat", &id).await;
    session.submit("owner", "question").unwrap();
    hold.wait_started().await;
    let journal = journal(dir.path(), "chat", &id);

    refused_sync(
        &policy,
        &journal,
        "submit",
        Decision::Deny,
        "forbidden",
        403,
        || session.steer("steer", "hint"),
    );
    refused_sync(
        &policy,
        &journal,
        "submit",
        Decision::Unknown,
        "authorization-unavailable",
        503,
        || session.steer("steer", "hint"),
    );

    policy.clear_recorded();
    session.steer("steer", "hint").unwrap();
    assert_eq!(policy.recorded(), ["submit"]);
    let admitted = record(&journal, "input:steer");
    assert_eq!(admitted["status"], "queued");
    assert_eq!(admitted["delivery"], "next-step");
    assert_eq!(script.calls(), 1, "steering an open turn never dispatches");
    close(owner).await;
}

/// steer 补齐:被拒的 submit 下,已接纳 steer 的 replay 保持 read 并返回原句柄。
#[tokio::test]
async fn steer_replay_stays_read_under_denied_submit() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let hold = Hold::new();
    let script = Script::with_steps(vec![Step::held(answer("original"), Arc::clone(&hold))]);
    let policy = Policy::new();
    let owner = server(
        dir.path(),
        vec![chat_channel(None)],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "chat", &id).await;
    session.submit("owner", "question").unwrap();
    hold.wait_started().await;
    let original = session.steer("steer", "hint").unwrap();
    let journal = journal(dir.path(), "chat", &id);
    let before = bytes_of(&journal);

    policy.rule("submit", Decision::Deny);
    policy.clear_recorded();
    let replay = session.steer("steer", "hint").unwrap();
    policy.clear("submit");
    assert!(Arc::ptr_eq(&original, &replay));
    assert_eq!(policy.recorded(), ["read"]);
    assert_eq!(bytes_of(&journal), before);
    assert_eq!(script.calls(), 1);
    close(owner).await;
}

/// 镜像 python test_when_idle_three_states:入口一次 read,等待零写入。
#[tokio::test]
async fn when_idle_three_states() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Script::with_steps(vec![Step::reply(answer("answer"))]);
    let policy = Policy::new();
    let owner = server(
        dir.path(),
        vec![generation_channel()],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "gen", &id).await;
    let submission = session.submit("r1", "hello").unwrap();
    assert_eq!(settled(&submission).await["status"], "completed");
    let journal = journal(dir.path(), "gen", &id);

    policy.clear_recorded();
    session.when_idle().await.unwrap();
    assert_eq!(policy.recorded(), ["read"]);
    refused(
        &policy,
        &journal,
        "read",
        Decision::Deny,
        "forbidden",
        403,
        || session.when_idle(),
    )
    .await;
    refused(
        &policy,
        &journal,
        "read",
        Decision::Unknown,
        "authorization-unavailable",
        503,
        || session.when_idle(),
    )
    .await;
    close(owner).await;
}

/// 镜像 python test_recover_three_states:门裁决续行,已保存决定的收尾在任何
/// 裁决下执行;workflow 场景被拒时零写入、原输入保持中断,获准后恢复同一输入。
#[tokio::test]
async fn recover_three_states() {
    // (a) generation:手写一份崩溃留下的 accepted 输入。拒绝时**收尾照常
    // 落盘**(优先序 1-3 是已保存决定的后延,不是新执行;design-f12 D3),
    // 但零重驱动:恰好一次 execute 询问、协议零调用、终态 result-unknown。
    for (decision, code) in [
        (Decision::Deny, "forbidden"),
        (Decision::Unknown, "authorization-unavailable"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let session_id = Uuid::new_v4().to_string();
        let accepted = json!({
            "requestId": "r1",
            "content": "hello",
            "status": "accepted",
            "acceptedAt": "2026-01-01T00:00:01Z",
        });
        let path = dir.path().join("gen").join(format!("{session_id}.jsonl"));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let first = json!({
            "version": 1, "seq": 1,
            "changes": [{"id": "session", "value": {
                "sessionId": session_id, "channel": "gen", "kind": "generation",
                "createdAt": "2026-01-01T00:00:00Z"}}]
        });
        let second = json!({
            "version": 1, "seq": 2,
            "changes": [{"id": "input:r1", "value": accepted}]
        });
        std::fs::write(&path, format!("{first}\n{second}\n")).unwrap();

        let script = Script::with_steps(vec![Step::reply(answer("must-not-run"))]);
        let policy = Policy::new();
        let owner = AgentServer::create(options(
            dir.path(),
            vec![generation_channel()],
            Arc::clone(&script),
            policy.authorize(),
            vec![provider()],
            Vec::new(),
        ))
        .unwrap();
        let session = open(&owner, "gen", &session_id).await;
        let handle = session.submit("r1", "hello").unwrap();
        let status = match decision {
            Decision::Deny => 403,
            _ => 503,
        };
        policy.rule("execute", decision);
        policy.clear_recorded();
        let error = session.recover().unwrap_err();
        policy.clear("execute");
        assert_eq!(
            (error.code.as_str(), error.status),
            (code, status),
            "{error:?}"
        );
        assert_eq!(policy.recorded(), ["execute"]);
        assert_eq!(
            tokio::time::timeout(WAIT, handle.wait()).await.unwrap(),
            json!({"status": "failed", "code": "result-unknown"}),
            "the saved interruption settles under every decision"
        );
        assert_eq!(script.calls(), 0, "a refused resume never dispatches");
        assert_eq!(session.view().unwrap()["status"], "failed");
        assert_eq!(std::fs::read_to_string(&path).unwrap().lines().count(), 3);
        close(owner).await;
    }

    // (b) allow:同一夹具完整恢复,且重复恢复只有一次入口询问。
    {
        let dir = tempfile::tempdir().unwrap();
        let session_id = Uuid::new_v4().to_string();
        let path = dir.path().join("gen").join(format!("{session_id}.jsonl"));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let first = json!({
            "version": 1, "seq": 1,
            "changes": [{"id": "session", "value": {
                "sessionId": session_id, "channel": "gen", "kind": "generation",
                "createdAt": "2026-01-01T00:00:00Z"}}]
        });
        let second = json!({
            "version": 1, "seq": 2,
            "changes": [{"id": "input:r1", "value": json!({
                "requestId": "r1", "content": "hello", "status": "accepted",
                "acceptedAt": "2026-01-01T00:00:01Z"})}]
        });
        std::fs::write(&path, format!("{first}\n{second}\n")).unwrap();
        let script = Script::with_steps(vec![Step::reply(answer("unused"))]);
        let policy = Policy::new();
        let owner = AgentServer::create(options(
            dir.path(),
            vec![generation_channel()],
            Arc::clone(&script),
            policy.authorize(),
            vec![provider()],
            Vec::new(),
        ))
        .unwrap();
        let session = open(&owner, "gen", &session_id).await;
        let handle = session.submit("r1", "hello").unwrap();
        policy.clear_recorded();
        assert!(session.recover().unwrap());
        assert_eq!(policy.recorded(), ["execute"]);
        assert_eq!(
            tokio::time::timeout(WAIT, handle.wait()).await.unwrap(),
            json!({"status": "failed", "code": "result-unknown"})
        );
        assert_eq!(std::fs::read_to_string(&path).unwrap().lines().count(), 3);
        policy.clear_recorded();
        assert!(!session.recover().unwrap());
        assert_eq!(policy.recorded(), ["execute"]);
        close(owner).await;
    }

    // (c) workflow:拒绝只拒续行——无可收尾的中断零写入、输入保持中断,
    // 下一次获准的 recover 恢复同一输入直到完成。
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let gate = Arc::new(Notify::new());
    let advance: Advance = {
        let gate = Arc::clone(&gate);
        Arc::new(
            move |state: Value, context: solaris_agent::WorkflowContext| {
                let gate = Arc::clone(&gate);
                Box::pin(async move {
                    if state["saved"]
                        .as_object()
                        .is_none_or(|saved| saved.is_empty())
                    {
                        context.save(json!({"started": true}))?;
                        gate.notified().await;
                    }
                    context.finish(json!({"done": true}))?;
                    Ok(())
                })
            },
        )
    };
    let initial: Initial = Arc::new(|content: &str| Ok(json!({"job": content})));
    let script = Script::with_steps(vec![Step::reply(answer("unused"))]);
    let policy = Policy::new();
    let first = server(
        dir.path(),
        vec![flow_channel(
            "flow",
            None,
            Arc::clone(&initial),
            Arc::clone(&advance),
        )],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&first, "flow", &id).await;
    session.submit("w1", "job").unwrap();
    let journal = journal(dir.path(), "flow", &id);
    // 初始检查点从出生就带 `"saved":{}`;等的是 advance 的第一次 save——
    // saved 成为非空对象(对齐 python 用例的真值轮询)。
    tokio::time::timeout(WAIT, async {
        loop {
            let committed = records(&journal)["workflow"]["saved"]
                .as_object()
                .is_some_and(|saved| !saved.is_empty());
            if committed {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the first checkpoint save never committed");
    close(first).await;
    let second = server(
        dir.path(),
        vec![flow_channel(
            "flow",
            None,
            Arc::clone(&initial),
            Arc::clone(&advance),
        )],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&second, "flow", &id).await;
    let handle = session.submit("w1", "job").unwrap();
    let before = bytes_of(&journal);
    refused_sync(
        &policy,
        &journal,
        "execute",
        Decision::Deny,
        "forbidden",
        403,
        || session.recover(),
    );
    assert_eq!(
        bytes_of(&journal),
        before,
        "a refused resume writes nothing"
    );
    assert_eq!(
        record(&journal, "input:w1")["status"],
        "accepted",
        "the interruption stays pending"
    );
    policy.clear_recorded();
    assert!(session.recover().unwrap());
    assert_eq!(
        settled(&handle).await,
        json!({"status": "completed", "output": {"done": true}})
    );
    // 续行门与重驱动后的 finish 各授权一次 execute。
    assert_eq!(policy.recorded(), ["execute", "execute"]);
    close(second).await;
}

/// 镜像 python test_action_vocabulary:每个入口只发它自己的动作。
#[tokio::test]
async fn action_vocabulary() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let hold = Hold::new();
    let script = Script::with_steps(vec![
        Step::held(answer("first"), Arc::clone(&hold)),
        Step::held(answer("second"), Arc::clone(&hold)),
        Step::held(answer("third"), Arc::clone(&hold)),
    ]);
    let policy = Policy::new();
    let owner = server(
        dir.path(),
        vec![chat_channel(None)],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "chat", &id).await;
    assert_eq!(policy.recorded(), ["create"]);
    let journal = journal(dir.path(), "chat", &id);

    // submit 在接纳边界;execute 稍后来自模型派发。
    policy.clear_recorded();
    let first = session.submit("r1", "hello").unwrap();
    assert_eq!(policy.recorded()[0], "submit");
    hold.wait_started().await;
    hold.release();
    assert_eq!(settled(&first).await["status"], "completed");
    let actions = policy.recorded();
    assert!(actions.contains(&"execute".to_owned()));
    assert!(
        actions
            .iter()
            .all(|action| ACTIONS.contains(&action.as_str()))
    );

    // replay 与各只读入口:只有 read。
    policy.clear_recorded();
    let again = session.submit("r1", "hello").unwrap();
    assert_eq!(policy.recorded(), ["read"]);
    assert_eq!(settled(&again).await["status"], "completed");
    policy.clear_recorded();
    session.when_idle().await.unwrap();
    assert_eq!(policy.recorded(), ["read"]);
    policy.clear_recorded();
    session.view().unwrap();
    assert_eq!(policy.recorded(), ["read"]);
    policy.clear_recorded();
    session.safe_points(None, None, None).unwrap();
    assert_eq!(policy.recorded(), ["read"]);

    // 无中断的 recover:入口门照常运行。
    policy.clear_recorded();
    assert!(!session.recover().unwrap());
    assert_eq!(policy.recorded(), ["execute"]);

    // rewind:一次 rewind 询问。
    policy.clear_recorded();
    let page = session.safe_points(None, None, None).unwrap();
    let point = page["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let branch = page["branch"]["branchId"].as_str().unwrap().to_owned();
    let head = page["branch"]["head"].as_str().unwrap().to_owned();
    session.rewind("fork", &point, &branch, &head).unwrap();
    assert!(policy.recorded().contains(&"rewind".to_owned()));
    assert!(
        policy
            .recorded()
            .iter()
            .all(|action| ACTIONS.contains(&action.as_str()))
    );

    // cancel:开放 turn 上一次 cancel 询问。
    policy.clear_recorded();
    let second = session.submit("r2", "again").unwrap();
    hold.wait_started().await;
    policy.clear_recorded();
    session.cancel(CancelOptions::default()).await.unwrap();
    assert_eq!(policy.recorded(), ["cancel"]);
    assert_eq!(settled(&second).await["status"], "cancelled");

    // B2:被拒的 submit 先于它携带的 cancel——一次 submit、零 cancel、零写入。
    let third = session.submit("r3", "third").unwrap();
    hold.wait_started().await;
    refused(
        &policy,
        &journal,
        "submit",
        Decision::Deny,
        "forbidden",
        403,
        || session.interrupt_and_send("r4", "hint", CancelOptions::default(), None),
    )
    .await;
    assert_eq!(script.calls(), 3);
    hold.release();
    assert_eq!(settled(&third).await["status"], "completed");
    let actions = policy.recorded();
    assert!(
        actions
            .iter()
            .all(|action| ACTIONS.contains(&action.as_str()))
    );
    close(owner).await;
}

// ---------------------------------------------------------------------------
// D4:派发前窗口
// ---------------------------------------------------------------------------

/// 挂起原 turn 的窗口用例夹具:第一轮工具批、第二轮 answer;echo 是无来源
/// 回执工具,provider 窗口足够大,不触发压缩。
async fn window_fixture(
    dir: &tempfile::TempDir,
    id: &str,
    flip: Decision,
) -> (
    AgentServer,
    Arc<Session>,
    Arc<Policy>,
    Arc<Script>,
    Arc<Hold>,
    PathBuf,
) {
    let hold = Hold::new();
    let script = Script::with_steps(vec![
        Step::reply(tools(&["echo"])),
        Step::held(answer("second answer"), Arc::clone(&hold)),
    ]);
    let policy = Policy::new();
    policy.flip_after_execute(2, flip);
    let channel = chat_channel(Some(vec!["echo".into()]));
    let echo = solaris_agent::ToolDefinition {
        name: "echo".into(),
        description: "Echo".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!("ok")) })),
        to_model: None,
        sources: vec![],
        replay: solaris_agent::Replay::Safe,
    };
    let owner = AgentServer::create(options(
        dir.path(),
        vec![channel],
        Arc::clone(&script),
        policy.authorize(),
        vec![provider()],
        vec![echo],
    ))
    .unwrap();
    let session = open(&owner, "chat", id).await;
    let journal = journal(dir.path(), "chat", id);
    (owner, session, policy, script, hold, journal)
}

/// D4-1:最后一轮 execute 授权之后撤销 read——窗口拒绝走既有 failed 路径,
/// 第二轮 provider 零调用,窗口前的轮历史授权仍放行(恰一次拒绝)。
#[tokio::test]
async fn dispatch_window_deny_fails_without_provider_call() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let (owner, session, policy, script, hold, journal) =
        window_fixture(&dir, &id, Decision::Deny).await;
    let submission = session.submit("r1", "question").unwrap();
    assert_eq!(
        settled(&submission).await,
        json!({"status": "failed", "code": "forbidden"})
    );
    assert_eq!(
        script.calls(),
        1,
        "the revoked round never reaches the provider"
    );
    // 最后三个询问:轮历史授权 read → 最后一次宿主回调 execute(翻转点) →
    // 同一冻结 History 的窗口 read(拒绝)。
    let actions = policy.recorded();
    assert_tail(&actions, &["read", "execute", "read"]);
    // interactive 的终态归 turn:撤权沿既有 failed 路径收尾。
    let turn = turn_record(&journal);
    assert_eq!(turn["status"], "failed");
    assert_eq!(turn["code"], "forbidden");
    hold.release();
    close(owner).await;
}

/// D4-2:授权不明时窗口拒绝映射 blocked 检查点,provider 零调用。
#[tokio::test]
async fn dispatch_window_unknown_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let (owner, session, _policy, script, hold, journal) =
        window_fixture(&dir, &id, Decision::Unknown).await;
    let submission = session.submit("r1", "question").unwrap();
    assert_eq!(
        settled(&submission).await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    assert_eq!(script.calls(), 1);
    assert_eq!(
        turn_record(&journal)["status"],
        "blocked",
        "blocked stays a recoverable checkpoint on the turn"
    );
    hold.release();
    close(owner).await;
}

/// D4-3:压缩轮恰一次拒绝——第一条 turn 留下超预算历史(大工具回执与大
/// assistant 回答),第二条输入的派发触发压缩;撤权插在摘要派发(压缩采用)
/// 之前,拒绝发生在压缩内,窗口不再运行:该轮恰一次 failed,replacement
/// 派发为零,第一条 turn 不受影响。
#[tokio::test]
async fn compaction_round_rejects_exactly_once() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let policy = Policy::new();
    // 第三次派发是第二条输入首轮的压缩摘要:进入时撤销 read。
    let script = Script::with_steps_and_on_call(
        vec![
            Step::reply(tools(&["fetch"])),
            Step::reply(json!({
                "type": "result",
                "text": "a".repeat(6000),
                "blocks": json!([
                    {"type": "reasoning", "text": "r".repeat(12000)},
                    {"type": "text", "text": "a".repeat(3000)},
                    {"type": "text", "text": "a".repeat(3000)},
                ]),
                "stop": "stop",
            })),
            Step::reply(answer("summary")),
        ],
        {
            let policy = Arc::clone(&policy);
            move |number| {
                if number == 3 {
                    policy.rule("read", Decision::Deny);
                }
            }
        },
    );
    let channel = chat_channel(Some(vec!["fetch".into()]));
    let fetch = solaris_agent::ToolDefinition {
        name: "fetch".into(),
        description: "Read material".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!("x".repeat(6000))) })),
        to_model: Some(Arc::new(|value: &Value| {
            Ok(value.as_str().unwrap().to_owned())
        })),
        sources: vec![],
        replay: solaris_agent::Replay::Safe,
    };
    let owner = AgentServer::create(options(
        dir.path(),
        vec![channel],
        Arc::clone(&script),
        policy.authorize(),
        vec![provider_small_window()],
        vec![fetch],
    ))
    .unwrap();
    let session = open(&owner, "chat", &id).await;
    let first = session.submit("r1", "first constraint").unwrap();
    assert_eq!(settled(&first).await["status"], "completed");
    let journal = journal(dir.path(), "chat", &id);
    assert_eq!(
        records(&journal)
            .keys()
            .filter(|key| key.starts_with("request:"))
            .count(),
        2
    );

    let second = session.submit("r2", "second constraint").unwrap();
    assert_eq!(
        settled(&second).await,
        json!({"status": "failed", "code": "forbidden"})
    );
    assert_eq!(
        script.calls(),
        3,
        "the summary dispatch runs, the replacement answer never does"
    );
    let all = records(&journal);
    let requests = all.keys().filter(|key| key.starts_with("request:")).count();
    assert_eq!(
        requests, 4,
        "r1's two rounds plus r2's frozen request and the summary"
    );
    // interactive 的终态归 turn:第一条 turn 完成,压缩轮(第二条)沿既有
    // failed 路径收尾。同一 turn 的创建与终态是两条 change,按 id 取最后值、
    // 保物理首现序,序即接纳序。
    let mut order: Vec<String> = Vec::new();
    let mut latest: BTreeMap<String, Value> = BTreeMap::new();
    for change in std::fs::read_to_string(&journal)
        .unwrap()
        .lines()
        .map(|line| line.parse::<Value>().unwrap())
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
    {
        if let Some(id) = change["id"].as_str().filter(|id| id.starts_with("turn:")) {
            if !order.iter().any(|seen| seen == id) {
                order.push(id.to_owned());
            }
            latest.insert(id.to_owned(), change["value"].clone());
        }
    }
    let turns: Vec<Value> = order.iter().map(|id| latest[id].clone()).collect();
    assert_eq!(turns.len(), 2);
    assert_eq!(
        turns[0]["status"], "completed",
        "the settled turn is untouched"
    );
    assert_eq!(turns[1]["status"], "failed");
    assert_eq!(turns[1]["code"], "forbidden");
    close(owner).await;
}

/// D4-4:调查轮同窗口——workflow 调查第二轮撤权时输入沿既有 failed 路径收尾,
/// 第二轮 provider 零调用。
#[tokio::test]
async fn investigation_round_window_refusal_fails_workflow_input() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let policy = Policy::new();
    policy.flip_after_execute(2, Decision::Deny);
    let advance: Advance = Arc::new(|_state: Value, context: solaris_agent::WorkflowContext| {
        Box::pin(async move {
            let candidate = context
                .investigate("lookup", "probe", Some("material"))
                .await?;
            context.finish(candidate)?;
            Ok(())
        })
    });
    let initial: Initial = Arc::new(|content: &str| Ok(json!({"job": content})));
    // 调查配置需要 end schema;advance 只调查,所有派发都来自调查轮。
    let channel = {
        let configuration = WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Investigate.".into(),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        };
        define_workflow_channel(WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "flow".into(),
            version: "1".into(),
            configurations: vec![configuration],
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial,
            advance,
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
        .unwrap()
        .into()
    };
    let script = Script::with_steps(vec![Step::reply(answer("probe pause"))]);
    let owner = server(dir.path(), vec![channel], Arc::clone(&script), &policy);
    let session = open(&owner, "flow", &id).await;
    let submission = session.submit("w1", "job").unwrap();
    assert_eq!(
        settled(&submission).await,
        json!({"status": "failed", "code": "forbidden"})
    );
    assert_eq!(
        script.calls(),
        1,
        "the revoked investigation round never dispatches"
    );
    let actions = policy.recorded();
    assert_tail(&actions, &["read", "execute", "read"]);
    close(owner).await;
}

// ---------------------------------------------------------------------------
// B3:recover 收尾段拆分(settle 只落纯持久事实,晋升属获准续行)
// ---------------------------------------------------------------------------

/// 给一个手写批补上 timeline 装饰:node n{seq} 严格承接前一批 head,与真实
/// 写侧同形(f5 P0-3③ 夹具同款)。
fn timeline_batch(seq: u64, mut changes: Vec<Value>) -> Vec<Value> {
    let parent = if seq == 1 {
        Value::Null
    } else {
        json!(format!("n{}", seq - 1))
    };
    let node_id = format!("n{seq}");
    changes.extend([
        json!({"id": format!("node:{node_id}"), "value": {"nodeId": node_id, "parent": parent, "seq": seq, "depth": seq}}),
        json!({"id": "branch:b1", "value": {"branchId": "b1", "head": node_id, "baseHead": "n1", "createdSeq": 1}}),
        json!({"id": "current", "value": {"branchId": "b1", "head": node_id}}),
    ]);
    changes
}

/// 手写 interactive 冷开前缀:初始化批(会话、主对话前缀与 root)之后逐批
/// 追加 `batches`,每批自动带 node/head/current 装饰。
fn cold_interactive_journal(dir: &Path, session_id: &str, batches: &[Vec<Value>]) -> PathBuf {
    let path = journal(dir, "chat", session_id);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut lines = vec![timeline_batch(
        1,
        vec![
            json!({"id": "session", "value": {"sessionId": session_id, "channel": "chat", "kind": "interactive",
            "createdAt": "2026-01-01T00:00:00Z"}}),
            json!({"id": "conversation:main", "value": {"conversationId": "c1", "messageCount": 1}}),
            json!({"id": "message:c1:0", "value": {"index": 0, "role": "system", "content": "prefix"}}),
            json!({"id": "point:p1", "value": {"pointId": "p1", "nodeId": "n1", "kind": "interactive-start"}}),
        ],
    )];
    for (index, batch) in batches.iter().enumerate() {
        lines.push(timeline_batch(index as u64 + 2, batch.clone()));
    }
    let text = lines
        .into_iter()
        .enumerate()
        .map(|(index, changes)| {
            json!({"version": 1, "seq": index as u64 + 1, "changes": changes}).to_string()
        })
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(&path, format!("{text}\n")).unwrap();
    path
}

/// 一条绑定 running turn 的已接纳输入;`deadline` 为 None 时不写期限。
fn interrupted_input(request_id: &str, deadline: Option<&str>) -> Value {
    let mut input = json!({
        "requestId": request_id,
        "content": "interrupted",
        "status": "accepted",
        "acceptedAt": "2026-01-01T00:00:01Z",
        "turnId": "t1",
        "branchId": "b1",
        "admittedSeq": 1,
    });
    if let Some(deadline) = deadline {
        input["deadlineAt"] = json!(deadline);
    }
    input
}

/// B3-①:冷开的已接纳 steer 在 deny recover 下零晋升零派发,保持 queued;
/// 获准的重调完成它。修复前收尾段内的 pump 会先 accepted 并派发它。
#[tokio::test]
async fn recover_deny_leaves_cold_steers_queued_until_allow() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let hold = Hold::new();
    let script = Script::with_steps(vec![
        Step::held(answer("held"), Arc::clone(&hold)),
        Step::reply(answer("resumed")),
    ]);
    let policy = Policy::new();
    let first = server(
        dir.path(),
        vec![chat_channel(None)],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&first, "chat", &id).await;
    session.submit("r1", "question").unwrap();
    hold.wait_started().await;
    session.steer("s1", "steer text").unwrap();
    let journal = journal(dir.path(), "chat", &id);
    // 挂起即模拟崩溃:close 不写停止裁决或终态,turn 保持 running,steer 保持
    // queued;重开即恢复三分流的冷开形态。
    close(first).await;

    let second = server(
        dir.path(),
        vec![chat_channel(None)],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&second, "chat", &id).await;
    let interrupted = session.submit("r1", "question").unwrap();
    let steer = session.submit("s1", "steer text").unwrap();
    // deny 的收尾段照常落盘(turn 终态与 steer 退化),门只拒晋升与派发。
    let before = bytes_of(&journal);
    policy.rule("execute", Decision::Deny);
    policy.clear_recorded();
    let error = session.recover().unwrap_err();
    policy.clear("execute");
    assert_eq!(
        (error.code.as_str(), error.status),
        ("forbidden", 403),
        "{error:?}"
    );
    assert_eq!(
        policy.recorded(),
        ["execute"],
        "a denied recover costs exactly one execute ask"
    );
    assert_ne!(
        bytes_of(&journal),
        before,
        "the settle facts persist under deny"
    );
    assert_eq!(
        script.calls(),
        1,
        "a denied recover never dispatches the steer"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, interrupted.wait())
            .await
            .unwrap(),
        json!({"status": "failed", "code": "result-unknown"})
    );
    let all = records(&journal);
    let turn = all
        .iter()
        .find(|(key, _)| key.starts_with("turn:"))
        .unwrap()
        .1;
    assert_eq!(turn["status"], "failed");
    assert_eq!(turn["code"], "result-unknown");
    assert_eq!(
        all.keys().filter(|key| key.starts_with("turn:")).count(),
        1,
        "a denied recover promotes no queue head"
    );
    let cold_steer = record(&journal, "input:s1");
    assert_eq!(
        cold_steer["status"], "queued",
        "the steer keeps its queue place"
    );
    assert_eq!(
        cold_steer["delivery"], "next-turn",
        "only the terminal batch degrades it"
    );
    assert!(
        cold_steer["turnId"].is_null(),
        "no turn was created for the steer"
    );

    // 获准的重调完成保留的 steer:晋升、派发、收尾都发生在门后。
    policy.clear_recorded();
    assert!(session.recover().unwrap());
    assert_eq!(policy.recorded(), ["execute"]);
    assert_eq!(
        settled(&steer).await,
        json!({"status": "completed", "output": "resumed"})
    );
    assert_eq!(script.calls(), 2);
    assert_eq!(record(&journal, "input:s1")["status"], "accepted");
    assert_eq!(
        records(&journal)
            .keys()
            .filter(|key| key.starts_with("turn:"))
            .count(),
        2
    );
    close(second).await;
}

/// B3-②:过期 active 的 deny recover 沿既有期限路径以 `deadline` 收尾,
/// 不再谎报没人判过的 result-unknown。
#[tokio::test]
async fn recover_deny_finalizes_expired_active_input_as_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let journal = cold_interactive_journal(
        dir.path(),
        &id,
        &[vec![
            json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1", "status": "running",
                "startedAt": "2026-01-01T00:00:01Z"}}),
            json!({"id": "input:r1", "value": interrupted_input("r1", Some("2020-01-01T00:00:00Z"))}),
            json!({"id": "message:c1:1", "value": {"index": 1, "role": "user", "content": "interrupted", "turnId": "t1"}}),
            json!({"id": "conversation:main", "value": {"conversationId": "c1", "messageCount": 2}}),
        ]],
    );
    let script = Script::with_steps(vec![]);
    let policy = Policy::new();
    let owner = server(
        dir.path(),
        vec![chat_channel(None)],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "chat", &id).await;
    let interrupted = session.submit("r1", "interrupted").unwrap();
    let before = bytes_of(&journal);
    policy.rule("execute", Decision::Deny);
    policy.clear_recorded();
    let error = session.recover().unwrap_err();
    policy.clear("execute");
    assert_eq!(
        (error.code.as_str(), error.status),
        ("forbidden", 403),
        "{error:?}"
    );
    assert_eq!(
        policy.recorded(),
        ["execute"],
        "a denied recover costs exactly one execute ask"
    );
    assert_ne!(
        bytes_of(&journal),
        before,
        "the deadline settle persists under deny"
    );
    assert_eq!(script.calls(), 0, "a denied recover never dispatches");
    assert_eq!(
        tokio::time::timeout(WAIT, interrupted.wait())
            .await
            .unwrap(),
        json!({"status": "failed", "code": "deadline"}),
        "the expired active input closes on the deadline path, not result-unknown"
    );
    let turn = record(&journal, "turn:t1");
    assert_eq!(turn["status"], "failed");
    assert_eq!(turn["code"], "deadline");
    assert_eq!(
        record(&journal, "input:r1")["status"],
        "accepted",
        "the terminal stays on the turn"
    );
    close(owner).await;
}

/// 一次停在闩锁上的 fetch:started 通知已进入,release 放行。工具执行不是
/// 协作取消点,close/drop 即进程崩溃模拟,轮与调查保持中断原状。
fn parked_fetch(hold: Arc<Hold>) -> solaris_agent::ToolDefinition {
    solaris_agent::ToolDefinition {
        name: "fetch".into(),
        description: "Park the round.".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(move |_| {
            let hold = Arc::clone(&hold);
            Box::pin(async move {
                hold.started.add_permits(1);
                tokio::time::timeout(WAIT_ENTRY, hold.release.notified())
                    .await
                    .expect("parked tool was neither released nor closed");
                Ok(json!({"data": "D"}))
            })
        }),
        to_model: None,
        sources: vec![],
        replay: solaris_agent::Replay::Unsafe,
    }
}

/// F12 follow-up:被打断的流程输入与 interactive/generation 同判据,先判
/// 自己的原期限——已到期时 deny recover 也沿既有 deadline 终态收尾输入,
/// 被打断调查保持没人判过的 result-unknown 同批闭合;对照期限未到的同一
/// 中断形态只闭合调查、输入原状保留,获准的续行从检查点重驱动直到完成。
#[tokio::test]
async fn recover_flow_input_judges_its_own_deadline() {
    let initial: Initial = Arc::new(|content: &str| Ok(json!({"job": content})));
    let advance: Advance = Arc::new(|_state: Value, context: solaris_agent::WorkflowContext| {
        Box::pin(async move {
            let candidate = context.investigate("k", "probe", Some("material")).await?;
            context.finish(candidate)?;
            Ok(())
        })
    });
    // 单轮期限的 loop:首轮就是一条带 deadlineAt 的流程输入;轮的到期判定
    // 只在进程活着时由驱动器把守,离线期间走过的期限由恢复收尾段判。
    let tick = |timeout_ms: u64| -> Channel {
        let configuration = WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Tick.".into(),
            tools: Some(vec!["fetch".into()]),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        };
        define_loop_channel(LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "tick".into(),
            version: "1".into(),
            interval_ms: 3_600_000,
            configurations: vec![configuration],
            timeout_ms: Some(timeout_ms),
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial: Arc::clone(&initial),
            advance: Arc::clone(&advance),
            read_output: None,
            delegation: None,
        })
        .unwrap()
        .into()
    };

    // (a) 期限已到:进程在期限前崩溃,期限在离线期间走到。deny recover
    // 不再保留可续行的假象:输入沿 deadline 终态收尾,调查闭合同批落盘。
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let hold = Hold::new();
    let script = Script::with_steps(vec![Step::reply(tools(&["fetch"]))]);
    let policy = Policy::new();
    let first = AgentServer::create(options(
        dir.path(),
        vec![tick(500)],
        Arc::clone(&script),
        policy.authorize(),
        vec![provider()],
        vec![parked_fetch(Arc::clone(&hold))],
    ))
    .unwrap();
    let session = open(&first, "tick", &id).await;
    let _submission = session.submit("r1", "job").unwrap();
    let crashed = journal(dir.path(), "tick", &id);
    hold.wait_started().await;
    close(first).await;
    assert_eq!(record(&crashed, "input:r1")["status"], "accepted");
    tokio::time::sleep(Duration::from_millis(800)).await;

    let script = Script::with_steps(vec![]);
    let policy = Policy::new();
    policy.rule("execute", Decision::Deny);
    // 重开进程同样要能解析配置声明的工具面;收尾段不派发,fetch 不会被调用。
    let second = AgentServer::create(options(
        dir.path(),
        vec![tick(500)],
        Arc::clone(&script),
        policy.authorize(),
        vec![provider()],
        vec![parked_fetch(Hold::new())],
    ))
    .unwrap();
    let session = open(&second, "tick", &id).await;
    let interrupted = session.submit("r1", "job").unwrap();
    let before = bytes_of(&crashed);
    policy.clear_recorded();
    let error = session.recover().unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("forbidden", 403),
        "{error:?}"
    );
    assert_eq!(
        policy.recorded(),
        ["execute"],
        "a denied recover costs exactly one execute ask"
    );
    assert_ne!(
        bytes_of(&crashed),
        before,
        "the deadline settle persists under deny"
    );
    assert_eq!(script.calls(), 0, "a denied recover never dispatches");
    assert_eq!(
        tokio::time::timeout(WAIT, interrupted.wait())
            .await
            .unwrap(),
        json!({"status": "failed", "code": "deadline"}),
        "the expired input closes on the deadline path, not result-unknown"
    );
    let input = record(&crashed, "input:r1");
    assert_eq!(input["status"], "failed");
    assert_eq!(input["code"], "deadline");
    // 收尾同批:输入终态、被打断调查的 result-unknown 闭合(检查点条目与
    // 调查 turn)与失败轮的调度回交一次落盘。
    let batch = std::fs::read_to_string(&crashed)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|row| {
            row["changes"].as_array().is_some_and(|changes| {
                changes.iter().any(|change| {
                    change["id"] == "input:r1" && change["value"]["code"] == "deadline"
                })
            })
        })
        .expect("the deadline terminal batch");
    let changes = batch["changes"].as_array().unwrap();
    let checkpoint = changes
        .iter()
        .find(|change| change["id"] == "workflow")
        .expect("the interrupted investigation closes in the same batch");
    assert_eq!(
        checkpoint["value"]["investigations"]["k"]["status"],
        "failed"
    );
    assert_eq!(
        checkpoint["value"]["investigations"]["k"]["code"],
        "result-unknown"
    );
    assert!(
        changes.iter().any(|change| {
            change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("turn:"))
                && change["value"]["status"] == "failed"
        }),
        "the investigation turn closes in the same batch"
    );
    assert!(
        changes.iter().any(|change| change["id"] == "loop"),
        "the failed round hands the schedule back in the same batch"
    );
    close(second).await;

    // (b) 对照:期限未到的同一中断形态,deny recover 只闭合被打断调查,
    // 输入原状保留;获准的续行从检查点重驱动直到完成。
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let hold = Hold::new();
    let script = Script::with_steps(vec![Step::reply(tools(&["fetch"]))]);
    let policy = Policy::new();
    let first = AgentServer::create(options(
        dir.path(),
        vec![tick(3_600_000)],
        Arc::clone(&script),
        policy.authorize(),
        vec![provider()],
        vec![parked_fetch(Arc::clone(&hold))],
    ))
    .unwrap();
    let session = open(&first, "tick", &id).await;
    let _submission = session.submit("r1", "job").unwrap();
    let replayed = journal(dir.path(), "tick", &id);
    hold.wait_started().await;
    close(first).await;

    let script = Script::with_steps(vec![Step::reply(tools(&["end"]))]);
    let policy = Policy::new();
    policy.rule("execute", Decision::Deny);
    let second = AgentServer::create(options(
        dir.path(),
        vec![tick(3_600_000)],
        Arc::clone(&script),
        policy.authorize(),
        vec![provider()],
        vec![parked_fetch(Hold::new())],
    ))
    .unwrap();
    let session = open(&second, "tick", &id).await;
    let handle = session.submit("r1", "job").unwrap();
    let before = bytes_of(&replayed);
    policy.clear_recorded();
    let error = session.recover().unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("forbidden", 403),
        "{error:?}"
    );
    assert_eq!(policy.recorded(), ["execute"]);
    assert_eq!(script.calls(), 0, "a denied recover never dispatches");
    assert_ne!(
        bytes_of(&replayed),
        before,
        "only the investigation closure persists"
    );
    let input = record(&replayed, "input:r1");
    assert_eq!(
        input["status"], "accepted",
        "the interruption stays pending"
    );
    let checkpoint = record(&replayed, "workflow");
    assert_eq!(checkpoint["investigations"]["k"]["status"], "failed");
    assert_eq!(checkpoint["investigations"]["k"]["code"], "result-unknown");

    policy.clear("execute");
    assert!(session.recover().unwrap());
    assert_eq!(
        tokio::time::timeout(WAIT, handle.wait()).await.unwrap(),
        json!({"status": "completed", "output": {"q": "original"}}),
    );
    let checkpoint = record(&replayed, "workflow");
    assert_eq!(checkpoint["investigations"]["k"]["status"], "completed");
    close(second).await;
}

/// B3-③:preserve 停止决定下,deny recover 只丢弃过期队首(持久修订),
/// 存活队首不晋升;获准的重调才启动它。
#[tokio::test]
async fn recover_deny_discards_expired_head_and_keeps_live_head_queued() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let journal = cold_interactive_journal(
        dir.path(),
        &id,
        &[vec![
            json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1", "status": "running",
                "startedAt": "2026-01-01T00:00:01Z"}}),
            json!({"id": "input:r1", "value": interrupted_input("r1", None)}),
            json!({"id": "message:c1:1", "value": {"index": 1, "role": "user", "content": "interrupted", "turnId": "t1"}}),
            json!({"id": "conversation:main", "value": {"conversationId": "c1", "messageCount": 2}}),
            json!({"id": "input:s1", "value": {"requestId": "s1", "content": "expired head", "status": "queued",
                "acceptedAt": "2026-01-01T00:00:02Z", "branchId": "b1", "admittedSeq": 2,
                "deadlineAt": "2020-01-01T00:00:00Z"}}),
            json!({"id": "input:s2", "value": {"requestId": "s2", "content": "live head", "status": "queued",
                "acceptedAt": "2026-01-01T00:00:03Z", "branchId": "b1", "admittedSeq": 3}}),
            json!({"id": "stop", "value": {"status": "cancelled", "requestId": "r1",
                "requestedAt": "2026-01-01T00:00:04Z", "queue": "preserve"}}),
        ]],
    );
    let script = Script::with_steps(vec![Step::reply(answer("queue done"))]);
    let policy = Policy::new();
    let owner = server(
        dir.path(),
        vec![chat_channel(None)],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "chat", &id).await;
    let interrupted = session.submit("r1", "interrupted").unwrap();
    let expired = session.submit("s1", "expired head").unwrap();
    let live = session.submit("s2", "live head").unwrap();
    let before = bytes_of(&journal);
    policy.rule("execute", Decision::Deny);
    policy.clear_recorded();
    let error = session.recover().unwrap_err();
    policy.clear("execute");
    assert_eq!(
        (error.code.as_str(), error.status),
        ("forbidden", 403),
        "{error:?}"
    );
    assert_eq!(
        policy.recorded(),
        ["execute"],
        "a denied recover costs exactly one execute ask"
    );
    assert_ne!(
        bytes_of(&journal),
        before,
        "the settle facts persist under deny"
    );
    assert_eq!(
        script.calls(),
        0,
        "a denied recover never dispatches the live head"
    );
    // 已保存停止决定收尾:r1 按 cancelled 结束,preserve 决定保住队列。
    assert_eq!(
        tokio::time::timeout(WAIT, interrupted.wait())
            .await
            .unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(
        tokio::time::timeout(WAIT, expired.wait()).await.unwrap(),
        json!({"status": "discarded", "code": "deadline"}),
        "the expired head is dropped as a durable revision"
    );
    assert_eq!(record(&journal, "input:s1")["status"], "discarded");
    assert_eq!(
        record(&journal, "input:s2")["status"],
        "queued",
        "the live head stays queued behind the gate"
    );
    assert_eq!(
        records(&journal)
            .keys()
            .filter(|key| key.starts_with("turn:"))
            .count(),
        1,
        "the live head was not promoted"
    );

    // 获准的重调提升存活队首并完成它。
    policy.clear_recorded();
    assert!(session.recover().unwrap());
    assert_eq!(policy.recorded(), ["execute"]);
    assert_eq!(
        settled(&live).await,
        json!({"status": "completed", "output": "queue done"})
    );
    assert_eq!(script.calls(), 1);
    assert_eq!(record(&journal, "input:s2")["status"], "accepted");
    close(owner).await;
}

/// 崩溃前形态:主轮 create 出一个停在闩锁上的 child,再以 observe(wait)
/// 挂起,close 即崩溃。返回 journal 路径;挂起的 observe 是 prepared
/// wait=true 的 running 调用,child 停在 `fetch` 里永不收尾。
async fn crash_while_suspended(dir: &Path, id: &str, timeout_ms: u64) -> PathBuf {
    let hold = Hold::new();
    let script = Script::with_child_steps(
        vec![
            Step::reply(tool_calls(&[(
                "conversation_create",
                json!({"key": "child", "target": "probe", "material": "inspect"}),
            )])),
            Step::reply(tool_calls(&[(
                "conversation_observe",
                json!({"wait": true}),
            )])),
        ],
        vec![Step::reply(tool_calls(&[(
            "fetch",
            json!({"q": "original"}),
        )]))],
    );
    let policy = Policy::new();
    let first = AgentServer::create(options(
        dir,
        vec![chat_delegated_channel(timeout_ms)],
        script,
        policy.authorize(),
        vec![provider()],
        vec![parked_fetch(Arc::clone(&hold))],
    ))
    .unwrap();
    let session = open(&first, "chat", id).await;
    let _submission = session.submit("r1", "question").unwrap();
    let journal = journal(dir, "chat", id);
    hold.wait_started().await;
    // observe 已接纳为挂起等待:prepared wait=true 的调用仍 running(与
    // suspended_wait 同一识别判据;串行批次不带 dispatchStarted)。
    tokio::time::timeout(WAIT_ENTRY, async {
        loop {
            let admitted = std::fs::read_to_string(&journal)
                .unwrap()
                .lines()
                .any(|line| {
                    line.parse::<Value>().is_ok_and(|row| {
                        row["changes"].as_array().is_some_and(|changes| {
                            changes.iter().any(|change| {
                                change["id"]
                                    .as_str()
                                    .is_some_and(|id| id.starts_with("call:"))
                                    && change["value"]["name"] == "conversation_observe"
                                    && change["value"]["status"] == "running"
                                    && change["value"]["dispatchStarted"] != json!(false)
                                    && change["value"]["prepared"]["wait"] == json!(true)
                            })
                        })
                    })
                });
            if admitted {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the observe wait was never admitted");
    close(first).await;
    journal
}

/// B3 复审残余:挂起在 observe(wait) 的中断输入同样先判自己的原期限——
/// 已到期时挂起等待不可复活,deny recover 也沿既有 deadline 路径收尾
/// (先红:修复前收尾段先返回 ResumeWait,期限判定被跳过);对照期限未到
/// 的同一形态,deny 零追加保持挂起原状,allow 复活等待续跑到完成。
#[tokio::test]
async fn recover_judges_deadline_before_suspended_observe_wait() {
    // (a) 期限已到:崩溃发生在期限前,期限在离线期间走到。
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let journal = crash_while_suspended(dir.path(), &id, 500).await;
    tokio::time::sleep(Duration::from_millis(800)).await;

    let script = Script::with_steps(vec![]);
    let policy = Policy::new();
    policy.rule("execute", Decision::Deny);
    let second = AgentServer::create(options(
        dir.path(),
        vec![chat_delegated_channel(500)],
        Arc::clone(&script),
        policy.authorize(),
        vec![provider()],
        vec![parked_fetch(Hold::new())],
    ))
    .unwrap();
    let session = open(&second, "chat", &id).await;
    let interrupted = session.submit("r1", "question").unwrap();
    let before = bytes_of(&journal);
    policy.clear_recorded();
    let error = session.recover().unwrap_err();
    policy.clear("execute");
    assert_eq!(
        (error.code.as_str(), error.status),
        ("forbidden", 403),
        "{error:?}"
    );
    assert_eq!(
        policy.recorded(),
        ["execute"],
        "a denied recover costs exactly one execute ask"
    );
    assert_ne!(
        bytes_of(&journal),
        before,
        "the deadline settle persists under deny"
    );
    assert_eq!(script.calls(), 0, "a denied recover never dispatches");
    assert_eq!(
        tokio::time::timeout(WAIT, interrupted.wait())
            .await
            .unwrap(),
        json!({"status": "failed", "code": "deadline"}),
        "the expired suspended wait closes on the deadline path, not result-unknown"
    );
    let main_turn_id = record(&journal, "input:r1")["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    let main_turn = record(&journal, &format!("turn:{main_turn_id}"));
    assert_eq!(main_turn["status"], "failed");
    assert_eq!(main_turn["code"], "deadline");
    let observe = records(&journal)
        .values()
        .find(|value| value["prepared"] == json!({"wait": true}))
        .unwrap()
        .clone();
    assert_eq!(
        observe["status"], "failed",
        "the suspended observe call closes with the turn"
    );
    let child = record(
        &journal,
        &format!("conversation:child:{main_turn_id}:child"),
    );
    assert_eq!(
        child["status"], "cancelled",
        "the child subtree closes in the same cascade"
    );
    close(second).await;

    // (b) 对照:期限未到的同一形态,deny 零追加保持挂起原状;allow 复活
    // 等待(child 以没人判过的 result-unknown 闭合唤醒它)续跑到完成。
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let journal = crash_while_suspended(dir.path(), &id, 3_600_000).await;

    let script = Script::with_steps(vec![Step::reply(answer("after wait"))]);
    let policy = Policy::new();
    policy.rule("execute", Decision::Deny);
    let second = AgentServer::create(options(
        dir.path(),
        vec![chat_delegated_channel(3_600_000)],
        Arc::clone(&script),
        policy.authorize(),
        vec![provider()],
        vec![parked_fetch(Hold::new())],
    ))
    .unwrap();
    let session = open(&second, "chat", &id).await;
    let interrupted = session.submit("r1", "question").unwrap();
    let before = bytes_of(&journal);
    policy.clear_recorded();
    let error = session.recover().unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("forbidden", 403),
        "{error:?}"
    );
    assert_eq!(policy.recorded(), ["execute"]);
    assert_eq!(
        bytes_of(&journal),
        before,
        "an unexpired suspended wait keeps its cold state under deny"
    );
    still_pending(&interrupted).await;
    let observe = records(&journal)
        .values()
        .find(|value| value["prepared"] == json!({"wait": true}))
        .unwrap()
        .clone();
    assert_eq!(
        observe["status"], "running",
        "the wait keeps its admitted place"
    );

    policy.clear("execute");
    policy.clear_recorded();
    assert!(session.recover().unwrap());
    assert_eq!(policy.recorded(), ["execute"]);
    assert_eq!(
        settled(&interrupted).await,
        json!({"status": "completed", "output": "after wait"}),
        "the allowed recover revives the wait and finishes the input"
    );
    assert_eq!(
        script.calls(),
        1,
        "the revived wait continues to its next round only"
    );
    close(second).await;
}

/// B3 复审残余:无中断工作的早退(停止终态已存、晋升前崩溃)同样先执行
/// 收尾段的无条件纯事实处置——deny recover 也丢弃过期队首(先红:修复前
/// 早退直接返回,过期队首原地留着),不晋升、门语义不变。
#[tokio::test]
async fn recover_without_interrupted_work_still_discards_expired_heads() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let journal = cold_interactive_journal(
        dir.path(),
        &id,
        &[vec![
            // 停止终态已存:turn 已 cancelled,重开时没有待收尾的中断工作。
            json!({"id": "turn:t1", "value": {"turnId": "t1", "requestId": "r1", "status": "cancelled",
                "startedAt": "2026-01-01T00:00:01Z"}}),
            json!({"id": "input:r1", "value": interrupted_input("r1", None)}),
            json!({"id": "message:c1:1", "value": {"index": 1, "role": "user", "content": "interrupted", "turnId": "t1"}}),
            json!({"id": "conversation:main", "value": {"conversationId": "c1", "messageCount": 2}}),
            json!({"id": "input:s1", "value": {"requestId": "s1", "content": "expired head", "status": "queued",
                "acceptedAt": "2026-01-01T00:00:02Z", "branchId": "b1", "admittedSeq": 2,
                "deadlineAt": "2020-01-01T00:00:00Z"}}),
            json!({"id": "input:s2", "value": {"requestId": "s2", "content": "live head", "status": "queued",
                "acceptedAt": "2026-01-01T00:00:03Z", "branchId": "b1", "admittedSeq": 3}}),
            json!({"id": "stop", "value": {"status": "cancelled", "requestId": "r1",
                "requestedAt": "2026-01-01T00:00:04Z", "queue": "preserve"}}),
        ]],
    );
    let script = Script::with_steps(vec![Step::reply(answer("queue done"))]);
    let policy = Policy::new();
    let owner = server(
        dir.path(),
        vec![chat_channel(None)],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "chat", &id).await;
    let expired = session.submit("s1", "expired head").unwrap();
    let live = session.submit("s2", "live head").unwrap();
    let before = bytes_of(&journal);
    policy.rule("execute", Decision::Deny);
    policy.clear_recorded();
    let error = session.recover().unwrap_err();
    policy.clear("execute");
    assert_eq!(
        (error.code.as_str(), error.status),
        ("forbidden", 403),
        "{error:?}"
    );
    assert_eq!(
        policy.recorded(),
        ["execute"],
        "a denied recover costs exactly one execute ask"
    );
    assert_ne!(
        bytes_of(&journal),
        before,
        "the expired-head discard persists under deny"
    );
    assert_eq!(script.calls(), 0, "a denied recover never dispatches");
    assert_eq!(
        tokio::time::timeout(WAIT, expired.wait()).await.unwrap(),
        json!({"status": "discarded", "code": "deadline"}),
        "the early exit still drops the expired head as a pure settle fact"
    );
    assert_eq!(record(&journal, "input:s1")["status"], "discarded");
    assert_eq!(
        record(&journal, "input:s2")["status"],
        "queued",
        "the live head stays queued behind the gate"
    );
    assert_eq!(
        records(&journal)
            .keys()
            .filter(|key| key.starts_with("turn:"))
            .count(),
        1,
        "a denied recover promotes no queue head"
    );

    // 获准的重调提升存活队首并完成它。
    policy.clear_recorded();
    assert!(session.recover().unwrap());
    assert_eq!(policy.recorded(), ["execute"]);
    assert_eq!(
        settled(&live).await,
        json!({"status": "completed", "output": "queue done"})
    );
    assert_eq!(script.calls(), 1);
    assert_eq!(record(&journal, "input:s2")["status"], "accepted");
    close(owner).await;
}

// ---------------------------------------------------------------------------
// B4:摘要 attempt 发送前窗口(provider 零调用)
// ---------------------------------------------------------------------------

/// B4-④:压缩轮在 execute 授权之后撤销 read——每个摘要 attempt 发送前对
/// 同一冻结 History 复核,拒绝沿既有 failed 路径收束,摘要 provider 零调用;
/// 采用前复查保持不再运行(窗口已拒绝)。
#[tokio::test]
async fn summary_attempt_window_refuses_before_provider_call() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let policy = Policy::new();
    // r2 冻结请求的 prepare 是第 3 次无 tool 的 execute:翻转 read 裁决,
    // 撤权先于摘要 attempt 的发送前窗口。
    policy.flip_after_execute(3, Decision::Deny);
    let script = Script::with_steps(vec![
        Step::reply(tools(&["fetch"])),
        Step::reply(json!({
            "type": "result",
            "text": "a".repeat(6000),
            "blocks": json!([
                {"type": "reasoning", "text": "r".repeat(12000)},
                {"type": "text", "text": "a".repeat(3000)},
                {"type": "text", "text": "a".repeat(3000)},
            ]),
            "stop": "stop",
        })),
    ]);
    let channel = chat_channel(Some(vec!["fetch".into()]));
    let fetch = solaris_agent::ToolDefinition {
        name: "fetch".into(),
        description: "Read material".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!("x".repeat(6000))) })),
        to_model: Some(Arc::new(|value: &Value| {
            Ok(value.as_str().unwrap().to_owned())
        })),
        sources: vec![],
        replay: solaris_agent::Replay::Safe,
    };
    let owner = AgentServer::create(options(
        dir.path(),
        vec![channel],
        Arc::clone(&script),
        policy.authorize(),
        vec![provider_small_window()],
        vec![fetch],
    ))
    .unwrap();
    let session = open(&owner, "chat", &id).await;
    let first = session.submit("r1", "first constraint").unwrap();
    assert_eq!(settled(&first).await["status"], "completed");
    let journal = journal(dir.path(), "chat", &id);
    assert_eq!(
        records(&journal)
            .keys()
            .filter(|key| key.starts_with("request:"))
            .count(),
        2
    );

    let second = session.submit("r2", "second constraint").unwrap();
    assert_eq!(
        settled(&second).await,
        json!({"status": "failed", "code": "forbidden"})
    );
    assert_eq!(
        script.calls(),
        2,
        "the summary attempt never reaches the provider"
    );
    // 最后四个询问:r2 轮历史 read → 冻结 execute(翻转点) → 摘要 attempt 的
    // can_execute execute → 同一冻结 History 的发送前窗口 read(拒绝)。
    let actions = policy.recorded();
    assert_tail(&actions, &["read", "execute", "execute", "read"]);
    let all = records(&journal);
    assert_eq!(
        all.keys().filter(|key| key.starts_with("request:")).count(),
        4,
        "r1's two rounds plus r2's frozen request and the staged summary"
    );
    // 摘要 attempt 只有一份失败记录:窗口在 pending 登记与 provider 之前拒绝。
    let summary_ref = all
        .iter()
        .find_map(|(key, value)| {
            let reference = key.strip_prefix("request:")?;
            (value["purpose"] == "summary").then(|| reference.to_owned())
        })
        .expect("the summary request was staged before the window");
    let attempt = record(&journal, &format!("attempt:{summary_ref}:1"));
    assert_eq!(attempt["status"], "failed");
    assert_eq!(attempt["error"]["code"], "forbidden");
    let mut order: Vec<String> = Vec::new();
    let mut latest: BTreeMap<String, Value> = BTreeMap::new();
    for change in std::fs::read_to_string(&journal)
        .unwrap()
        .lines()
        .map(|line| line.parse::<Value>().unwrap())
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
    {
        if let Some(turn) = change["id"].as_str().filter(|id| id.starts_with("turn:")) {
            if !order.iter().any(|seen| seen == turn) {
                order.push(turn.to_owned());
            }
            latest.insert(turn.to_owned(), change["value"].clone());
        }
    }
    assert_eq!(order.len(), 2);
    let turns: Vec<Value> = order.iter().map(|id| latest[id].clone()).collect();
    assert_eq!(
        turns[0]["status"], "completed",
        "the settled turn is untouched"
    );
    assert_eq!(turns[1]["status"], "failed");
    assert_eq!(turns[1]["code"], "forbidden");
    close(owner).await;
}

// ---------------------------------------------------------------------------
// F12 复核第四轮:loop 恢复收尾段落调度修订但不重装定时器
// ---------------------------------------------------------------------------

/// 短间隔固定节拍:恢复用例与对照轮转用它确定地走过时点,长于本用例断言
/// 窗口的装载不进记录时钟的计数。
const ROUND_INTERVAL: u64 = 250;

/// 单轮 loop channel:首轮就是一条(可选期限的)流程输入,轮内按声明的工具
/// 开展一次调查后收尾;无工具声明时直接收尾。
fn tick_channel(
    interval_ms: u64,
    timeout_ms: Option<u64>,
    tools: &[&str],
    advance: Advance,
) -> Channel {
    let configuration = WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Tick.".into(),
        tools: Some(tools.iter().map(|name| (*name).into()).collect()),
        end: Some(json!({"type": "object"})),
        ..Default::default()
    };
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms,
        configurations: vec![configuration],
        timeout_ms,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|content: &str| Ok(json!({"job": content}))),
        advance,
        read_output: None,
        delegation: None,
    })
    .unwrap()
    .into()
}

/// 一轮停在 `fetch` 闩锁上的调查:started 通知已进入,close 即进程崩溃模拟。
fn investigating_round() -> Advance {
    Arc::new(|_state: Value, context: solaris_agent::WorkflowContext| {
        Box::pin(async move {
            let candidate = context.investigate("k", "probe", Some("material")).await?;
            context.finish(candidate)?;
            Ok(())
        })
    })
}

/// 崩溃一个停在 `fetch` 上的 loop 轮:journal 落盘 accepted 输入与运行中
/// 调度,期限在离线期间走到。返回 journal 路径。
async fn crash_expired_round(dir: &Path, id: &str, timeout_ms: u64) -> PathBuf {
    let hold = Hold::new();
    let script = Script::with_steps(vec![Step::reply(tools(&["fetch"]))]);
    let policy = Policy::new();
    let first = AgentServer::create(options(
        dir,
        vec![tick_channel(
            ROUND_INTERVAL,
            Some(timeout_ms),
            &["fetch"],
            investigating_round(),
        )],
        script,
        policy.authorize(),
        vec![provider()],
        vec![parked_fetch(hold.clone())],
    ))
    .unwrap();
    let session = open(&first, "tick", id).await;
    let _submission = session.submit("r1", "job").unwrap();
    let journal_path = journal(dir, "tick", id);
    hold.wait_started().await;
    close(first).await;
    // 期限在离线期间走到,恢复收尾段据此沿 deadline 终态路径判收尾。
    tokio::time::sleep(Duration::from_millis(timeout_ms + 300)).await;
    journal_path
}

/// 透明记录时钟:时刻与真实墙钟同形,装载的唤醒照常在真实定时器上触发,
/// 只把每次 `call_later` 记下来供断言。换装因此对并行用例的行为零影响,
/// 无需串行;计数只收短间隔装载,既有用例的 1 小时节拍不进计数。
struct RecordingClock {
    previous: Arc<Clock>,
}

impl RecordingClock {
    /// 换上记录时钟,返回守卫与已装载唤醒的计数。
    fn install() -> (Self, Arc<AtomicUsize>) {
        let armed = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&armed);
        let previous = use_clock(Arc::new(Clock::new(
            || {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as i64
            },
            move |delay, wake| {
                if delay <= Duration::from_millis(500) {
                    count.fetch_add(1, Ordering::SeqCst);
                }
                let handle = tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    wake();
                });
                Box::new(move || handle.abort()) as Box<dyn Fn() + Send + Sync>
            },
        )));
        (Self { previous }, armed)
    }
}

impl Drop for RecordingClock {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.previous));
    }
}

/// 中断 loop 轮 deny recover 的收尾只落纯持久事实,获准恢复一次完成重启用。
///
/// (a) deny:到期轮的终态、被打断调查的闭合与调度修订同批落盘,但收尾段
/// 不得重装定时器(design-f12 D3)——被拒的 recover 不得经收尾重启用度,
/// 注入时钟走过下一时点后零派发、零 execute 询问。第四轮修复前收尾经
/// `apply` 重装定时器,走过时点仍派发一次。
/// (b) allow:settle 已收尾、仅剩等待调度——收尾分支返回的门后续行把它交
/// 给 `ScheduleWait`/`resume_wait`,**一次** recover 即装表(F12 复审第五
/// 轮修复前需二次 recover 才派发,先红);下一时点恰派发一次,派发的新
/// 一轮停在闩锁上,调度转为运行中,不再有后续派发。
#[tokio::test]
async fn recover_settlement_keeps_the_schedule_disarmed_until_allowed() {
    let dir = tempfile::tempdir().unwrap();
    let (_clock, armed) = RecordingClock::install();

    // (a) deny:收尾落盘,定时器未装。
    let id_a = Uuid::new_v4().to_string();
    let journal_a = crash_expired_round(dir.path(), &id_a, 500).await;
    assert_eq!(record(&journal_a, "input:r1")["status"], "accepted");
    let script = Script::with_steps(vec![]);
    let policy = Policy::new();
    policy.rule("execute", Decision::Deny);
    // 收尾段不派发:重开进程同样解析声明的工具面,fetch 不会被调用。
    let second = AgentServer::create(options(
        dir.path(),
        vec![tick_channel(
            ROUND_INTERVAL,
            Some(500),
            &["fetch"],
            investigating_round(),
        )],
        script,
        policy.authorize(),
        vec![provider()],
        vec![parked_fetch(Hold::new())],
    ))
    .unwrap();
    let session = open(&second, "tick", &id_a).await;
    let interrupted = session.submit("r1", "job").unwrap();
    let before = bytes_of(&journal_a);
    policy.clear_recorded();
    let error = session.recover().unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("forbidden", 403),
        "{error:?}"
    );
    assert_eq!(
        policy.recorded(),
        ["execute"],
        "a denied recover costs exactly one execute ask"
    );
    assert_ne!(
        bytes_of(&journal_a),
        before,
        "the deadline settle persists under deny"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, interrupted.wait())
            .await
            .unwrap(),
        json!({"status": "failed", "code": "deadline"}),
    );
    // 终态、调查闭合与调度修订同批落盘;调度回落等待而非停止。
    let batch = std::fs::read_to_string(&journal_a)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .find(|row| {
            row["changes"].as_array().is_some_and(|changes| {
                changes.iter().any(|change| {
                    change["id"] == "input:r1" && change["value"]["code"] == "deadline"
                })
            })
        })
        .expect("the deadline terminal batch");
    let changes = batch["changes"].as_array().unwrap();
    assert!(
        changes.iter().any(|change| change["id"] == "workflow"),
        "the interrupted investigation closes in the same batch"
    );
    let schedule = changes
        .iter()
        .find(|change| change["id"] == "loop")
        .expect("the failed round hands the schedule back in the same batch")["value"]
        .clone();
    assert!(schedule["active"].is_null(), "the settled schedule waits");
    assert!(
        schedule.get("stoppedAt").is_none(),
        "the schedule waits instead of stopping"
    );
    // 收尾段不重装定时器:走过下一时点后零派发、零 execute 询问。
    assert_eq!(
        armed.load(Ordering::SeqCst),
        0,
        "the denied settle leaves the schedule unarmed"
    );
    policy.clear("execute");
    let asks = policy.recorded().len();
    tokio::time::sleep(Duration::from_millis(4 * ROUND_INTERVAL)).await;
    assert_eq!(
        armed.load(Ordering::SeqCst),
        0,
        "walking past the next point arms nothing"
    );
    assert_eq!(
        policy.recorded().len(),
        asks,
        "no dispatch asks behind the unarmed schedule"
    );
    assert!(
        !records(&journal_a)
            .keys()
            .any(|key| key.starts_with("input:loop-")),
        "no round is admitted past the tick"
    );
    close(second).await;

    // (b) allow:获准恢复=重新启用调度——收尾分支把仍等待的调度交给门后的
    // ScheduleWait/resume_wait,一次 recover 即装表。
    let id_b = Uuid::new_v4().to_string();
    let journal_b = crash_expired_round(dir.path(), &id_b, 500).await;
    let hold = Hold::new();
    let script = Script::with_steps(vec![Step::reply(tools(&["fetch"]))]);
    let policy = Policy::new();
    // 派发的新一轮停在 fetch 闩锁上:不收尾,也就不触发再下一时点。重开声明
    // 不带单轮期限——期限只约束它自己接纳的轮,崩溃轮的期限已随输入持久。
    let second = AgentServer::create(options(
        dir.path(),
        vec![tick_channel(
            ROUND_INTERVAL,
            None,
            &["fetch"],
            investigating_round(),
        )],
        script,
        policy.authorize(),
        vec![provider()],
        vec![parked_fetch(Arc::clone(&hold))],
    ))
    .unwrap();
    let session = open(&second, "tick", &id_b).await;
    let interrupted = session.submit("r1", "job").unwrap();
    // 一次 allow recover:到期收尾在任何裁决下落盘,门放行后经
    // ScheduleWait/resume_wait 装上等待的调度——首个询问即该次 execute。
    policy.clear_recorded();
    session.recover().unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, interrupted.wait())
            .await
            .unwrap(),
        json!({"status": "failed", "code": "deadline"}),
    );
    assert_eq!(
        policy.recorded().first().map(String::as_str),
        Some("execute"),
        "the single allowed recover opens with its execute ask"
    );
    assert_eq!(
        armed.load(Ordering::SeqCst),
        1,
        "the first allowed recovery arms the waiting schedule"
    );
    let round = tokio::time::timeout(WAIT, async {
        loop {
            let admitted = records(&journal_b)
                .into_iter()
                .find(|(key, _)| key.starts_with("input:loop-"));
            if let Some((_, round)) = admitted {
                break round;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the armed schedule admits the next round");
    assert_eq!(round["source"], "schedule");
    assert_eq!(round["round"].as_i64(), Some(2));
    tokio::time::sleep(Duration::from_millis(4 * ROUND_INTERVAL)).await;
    assert_eq!(
        armed.load(Ordering::SeqCst),
        1,
        "the parked round rearms nothing"
    );
    assert_eq!(
        records(&journal_b)
            .keys()
            .filter(|key| key.starts_with("input:loop-"))
            .count(),
        1,
        "the next point dispatches exactly once"
    );
    close(second).await;
}

/// 对照:非恢复路径的普通轮转仍自动调度——单轮终态批照旧重装定时器,
/// 下一时点由调度自己接纳并收尾,收尾段的 rearm 跳过不得外溢到它。
#[tokio::test]
async fn normal_rotation_still_schedules_its_next_round() {
    let dir = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let advance: Advance = Arc::new(|_state: Value, context: solaris_agent::WorkflowContext| {
        Box::pin(async move {
            context.finish(json!({"done": true}))?;
            Ok(())
        })
    });
    let script = Script::with_steps(vec![]);
    let policy = Policy::new();
    let owner = server(
        dir.path(),
        vec![tick_channel(1_500, None, &[], advance)],
        script,
        &policy,
    );
    let session = open(&owner, "tick", &id).await;
    let journal_path = journal(dir.path(), "tick", &id);
    let submission = session.submit("r1", "job").unwrap();
    assert_eq!(settled(&submission).await["status"], "completed");
    tokio::time::timeout(WAIT, async {
        loop {
            let journal = records(&journal_path);
            if journal.iter().any(|(key, round)| {
                key.starts_with("input:loop-") && round["status"] == "completed"
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the finished round's terminal batch keeps scheduling the next point");
    let round = records(&journal_path)
        .into_iter()
        .find(|(key, _)| key.starts_with("input:loop-"))
        .expect("the scheduled round")
        .1;
    assert_eq!(round["source"], "schedule");
    assert_eq!(round["round"].as_i64(), Some(2));
    close(owner).await;
}
