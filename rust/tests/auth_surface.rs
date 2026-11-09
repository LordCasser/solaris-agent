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
//! {create, submit, read, execute, cancel, rewind}。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Decision, Error, Initial,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, ReadOutput, ServerOptions, Session,
    Submission, WorkflowChannel, WorkflowConfiguration, define_generation_channel,
    define_interactive_channel, define_loop_channel, define_workflow_channel,
};
use tokio::sync::{Notify, Semaphore};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);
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
        tokio::time::timeout(WAIT, self.started.acquire())
            .await
            .unwrap()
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
        Self {
            result,
            hold: None,
        }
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
struct Script {
    steps: std::sync::Mutex<VecDeque<Step>>,
    calls: AtomicUsize,
    on_call: std::sync::Mutex<Option<Box<dyn Fn(usize) + Send + Sync>>>,
}

use std::collections::VecDeque;

impl Script {
    fn with_steps(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            steps: std::sync::Mutex::new(steps.into()),
            calls: AtomicUsize::new(0),
            on_call: std::sync::Mutex::new(None),
        })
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
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        let number = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(on_call) = self.on_call.lock().unwrap().as_ref() {
            on_call(number);
        }
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model call");
        if let Some(hold) = &step.hold {
            hold.started.add_permits(1);
            tokio::time::timeout(WAIT, hold.release.notified())
                .await
                .expect("held model was neither released nor closed");
        }
        let result = step.result;
        Ok(Box::pin(futures_util::stream::once(async move {
            Ok(result)
        })))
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
        })
        .unwrap()
        .into()
    } else {
        define_workflow_channel(WorkflowChannel {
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
        registered_tools,
        providers,
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    }
}

fn server(dir: &Path, channels: Vec<Channel>, script: Arc<Script>, policy: &Arc<Policy>) -> AgentServer {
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
        WAIT,
        owner.create_session(channel, id, json!({"namespace": "test", "id": "alice"})),
    )
    .await
    .expect("session creation did not settle")
    .unwrap()
}

async fn close(owner: AgentServer) {
    tokio::time::timeout(WAIT, owner.close())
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
        .flat_map(|row| row.parse::<Value>().unwrap()["changes"].as_array().unwrap().clone())
        .map(|change| (change["id"].as_str().unwrap().to_owned(), change["value"].clone()))
        .collect()
}

fn record(journal: &Path, id: &str) -> Value {
    records(journal).get(id).cloned().unwrap_or_else(|| panic!("{id} missing"))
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
    assert_eq!((error.code.as_str(), error.status), (code, status), "{error:?}");
    assert_eq!(
        policy.recorded(),
        vec![action.to_owned()],
        "a refusal must cost exactly one {action} ask"
    );
    assert_eq!(bytes_of(journal_path), before, "a refusal must cost zero appends");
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
    assert_eq!((error.code.as_str(), error.status), (code, status), "{error:?}");
    assert_eq!(
        policy.recorded(),
        vec![action.to_owned()],
        "a refusal must cost exactly one {action} ask"
    );
    assert_eq!(bytes_of(journal_path), before, "a refusal must cost zero appends");
}

fn assert_tail(actions: &[String], tail: &[&str]) {
    let start = actions.len().checked_sub(tail.len()).expect("actions shorter than tail");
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
    let owner = server(dir.path(), vec![generation_channel()], Arc::clone(&script), &policy);
    let session = open(&owner, "gen", &id).await;
    assert_eq!(policy.recorded(), ["create"]);
    let journal = journal(dir.path(), "gen", &id);

    refused_sync(&policy, &journal, "submit", Decision::Deny, "forbidden", 403, || {
        session.submit("r1", "hello")
    });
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
    assert!(actions.iter().all(|action| ACTIONS.contains(&action.as_str())));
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
        vec![flow_channel("flow", None, Arc::clone(&initial), Arc::clone(&advance))],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "flow", &id).await;
    let journal = journal(dir.path(), "flow", &id);

    refused_sync(&policy, &journal, "submit", Decision::Deny, "forbidden", 403, || {
        session.submit("w1", "job")
    });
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
        vec![flow_channel("tick", Some(3_600_000), Arc::clone(&initial), advance)],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&owner, "tick", &id).await;
    let journal = journal(dir.path(), "tick", &id);

    refused_sync(&policy, &journal, "submit", Decision::Deny, "forbidden", 403, || {
        session.submit("r1", "job")
    });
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
        .expect("a workflow session records a workflow-start point")
        ["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let branch_a = page["branch"]["branchId"].as_str().unwrap().to_owned();
    let head = page["branch"]["head"].as_str().unwrap().to_owned();
    let receipt = session.rewind("restart", &start, &branch_a, &head).unwrap();
    let branch = receipt["branch"]["branchId"].as_str().unwrap().to_owned();
    let journal = journal(dir.path(), "flow", &id);

    refused_sync(&policy, &journal, "submit", Decision::Deny, "forbidden", 403, || {
        session.continue_workflow("C1", &branch)
    });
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

    refused_sync(&policy, &journal, "submit", Decision::Deny, "forbidden", 403, || {
        session.steer("steer", "hint")
    });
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
    let owner = server(dir.path(), vec![generation_channel()], Arc::clone(&script), &policy);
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
    for (decision, code) in [(Decision::Deny, "forbidden"), (Decision::Unknown, "authorization-unavailable")] {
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
        assert_eq!((error.code.as_str(), error.status), (code, status), "{error:?}");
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
        Arc::new(move |state: Value, context: solaris_agent::WorkflowContext| {
            let gate = Arc::clone(&gate);
            Box::pin(async move {
                if state["saved"].as_object().is_none_or(|saved| saved.is_empty()) {
                    context.save(json!({"started": true}))?;
                    gate.notified().await;
                }
                context.finish(json!({"done": true}))?;
                Ok(())
            })
        })
    };
    let initial: Initial = Arc::new(|content: &str| Ok(json!({"job": content})));
    let script = Script::with_steps(vec![Step::reply(answer("unused"))]);
    let policy = Policy::new();
    let first = server(
        dir.path(),
        vec![flow_channel("flow", None, Arc::clone(&initial), Arc::clone(&advance))],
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
        vec![flow_channel("flow", None, Arc::clone(&initial), Arc::clone(&advance))],
        Arc::clone(&script),
        &policy,
    );
    let session = open(&second, "flow", &id).await;
    let handle = session.submit("w1", "job").unwrap();
    let before = bytes_of(&journal);
    refused_sync(&policy, &journal, "execute", Decision::Deny, "forbidden", 403, || {
        session.recover()
    });
    assert_eq!(bytes_of(&journal), before, "a refused resume writes nothing");
    assert_eq!(record(&journal, "input:w1")["status"], "accepted", "the interruption stays pending");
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
    assert!(actions.iter().all(|action| ACTIONS.contains(&action.as_str())));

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
    let point = page["items"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let branch = page["branch"]["branchId"].as_str().unwrap().to_owned();
    let head = page["branch"]["head"].as_str().unwrap().to_owned();
    session.rewind("fork", &point, &branch, &head).unwrap();
    assert!(policy.recorded().contains(&"rewind".to_owned()));
    assert!(policy.recorded().iter().all(|action| ACTIONS.contains(&action.as_str())));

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
    assert!(actions.iter().all(|action| ACTIONS.contains(&action.as_str())));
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
) -> (AgentServer, Arc<Session>, Arc<Policy>, Arc<Script>, Arc<Hold>, PathBuf) {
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
    assert_eq!(script.calls(), 1, "the revoked round never reaches the provider");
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
        to_model: Some(Arc::new(|value: &Value| Ok(value.as_str().unwrap().to_owned()))),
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
    assert_eq!(records(&journal).keys().filter(|key| key.starts_with("request:")).count(), 2);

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
    assert_eq!(requests, 4, "r1's two rounds plus r2's frozen request and the summary");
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
    assert_eq!(turns[0]["status"], "completed", "the settled turn is untouched");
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
            let candidate = context.investigate("lookup", "probe", Some("material")).await?;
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
    assert_eq!(script.calls(), 1, "the revoked investigation round never dispatches");
    let actions = policy.recorded();
    assert_tail(&actions, &["read", "execute", "read"]);
    close(owner).await;
}
