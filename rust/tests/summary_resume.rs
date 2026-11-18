//! D9 后半:中断摘要恢复续做。
//!
//! 每个场景都在一次派发仍打开时把日志冻结成字节副本,再在副本上打开第二个
//! server——这正是被杀掉的进程留下的状态:副本带着已提交的压缩、冻结的摘要
//! 请求与结局没有回来的 attempt。

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Channel, Clock, Decision, Error, GenerationChannel, InteractiveChannel,
    ModelStream, Protocol, Replay, ServerOptions, Session, Submission, ToolDefinition,
    WorkflowChannel, WorkflowConfiguration, define_generation_channel, define_interactive_channel,
    define_tool, define_workflow_channel, use_clock,
};
use tokio::sync::{Notify, RwLock};

const WAIT: Duration = Duration::from_secs(5);
const WINDOW: u64 = 6000;
const NOTE: &str = "此摘要仅描述被替换历史";
const MATERIAL: &str = "Keep this original investigation constraint verbatim.";

/// 时钟是进程级接缝:只有到期场景装假时钟,其余场景在读锁下并行。
static CLOCK_USE: RwLock<()> = RwLock::const_new(());

struct RestoreClock(Arc<Clock>);

impl Drop for RestoreClock {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.0));
    }
}

/// 第一轮的回答承载历史主体,下一输入是保留尾部。
fn reply() -> String {
    "a".repeat(12000)
}

fn question() -> String {
    "u".repeat(6000)
}

fn summary() -> String {
    [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|heading| format!("{heading}\n无记录"))
    .join("\n")
}

fn text(value: &str) -> Value {
    json!({"type": "result", "text": value, "stop": "stop"})
}

fn call(name: &str, arguments: &str) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
        {"id": "call_0", "name": name, "arguments": arguments}]})
}

#[derive(Default)]
struct Latch {
    open: AtomicBool,
    changed: Notify,
}

impl Latch {
    fn release(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.changed.notify_waiters();
    }

    async fn wait(&self) {
        loop {
            let notified = self.changed.notified();
            if self.open.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

/// 把一次派发扣在仍打开的发送上:先报开始,再等放行。
#[derive(Default)]
struct Hold {
    started: Latch,
    release: Latch,
}

type Observe = Arc<dyn Fn(usize, &Value) + Send + Sync>;

/// 按脚本逐次产出;`hold` 把指定序号的派发扣在一次仍打开的发送上。
#[derive(Default)]
struct Script {
    requests: Mutex<Vec<Value>>,
    outcomes: Mutex<VecDeque<Result<Value, Error>>>,
    observe: Option<Observe>,
    hold: Option<(usize, Arc<Hold>)>,
}

impl Script {
    fn new(outcomes: Vec<Result<Value, Error>>) -> Self {
        Self {
            outcomes: Mutex::new(outcomes.into()),
            ..Default::default()
        }
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let index = {
            let mut requests = self.requests.lock().unwrap();
            let index = requests.len();
            requests.push(request.clone());
            index
        };
        if let Some(observe) = &self.observe {
            observe(index, &request);
        }
        let outcome = self
            .outcomes
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model dispatch after the scripted outcome");
        if let Some((held, hold)) = &self.hold
            && *held == index
        {
            let hold = Arc::clone(hold);
            let (sender, receiver) = tokio::sync::oneshot::channel();
            tokio::spawn(async move {
                hold.started.release();
                hold.release.wait().await;
                let _ = sender.send(outcome);
            });
            return Ok(Box::pin(futures_util::stream::once(async move {
                receiver.await.unwrap()
            })));
        }
        Ok(Box::pin(futures_util::stream::once(async move { outcome })))
    }
}

fn provider() -> Value {
    json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": WINDOW, "maxOutputTokens": 200}]})
}

fn chat(timeout_ms: Option<u64>) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        timeout_ms,
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn generation() -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn server(
    path: &Path,
    channels: Vec<Channel>,
    protocol: Arc<Script>,
    authorize: Authorize,
) -> AgentServer {
    build(path, channels, protocol, authorize, Vec::new())
}

fn build(
    path: &Path,
    channels: Vec<Channel>,
    protocol: Arc<Script>,
    authorize: Authorize,
    tools: Vec<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(),
        channels,
        providers: vec![provider()],
        mcp_sources: Vec::new(),
        registered_tools: tools,
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap()
}

/// 一条隔离调查:三轮工具调用之后压缩,再由 `end` 完成。
fn flow() -> Channel {
    define_workflow_channel(WorkflowChannel {
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Probe briefly.".into(),
            tools: Some(vec!["fetch".into()]),
            end: Some(
                json!({"type": "object", "properties": {"answer": {"type": "string"}},
                    "required": ["answer"]}),
            ),
            ..Default::default()
        }],
        progress: None,
        initial: Arc::new(|content| Ok(json!({"content": content}))),
        advance: Arc::new(|_, context| {
            Box::pin(async move {
                let candidate = context
                    .investigate("lookup", "probe", Some(MATERIAL))
                    .await?;
                context.finish(candidate)?;
                Ok(())
            })
        }),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        read_output: None,
        delegation: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}

fn fetch() -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: json!({"type": "object", "properties": {"q": {"type": "string"}},
            "required": ["q"]}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!("x".repeat(6000))) })),
        to_model: Some(Arc::new(|value| Ok(value.as_str().unwrap().to_owned()))),
        sources: vec!["notes".into()],
        replay: Replay::Safe,
    })
    .unwrap()
}

fn investigation_script() -> Vec<Result<Value, Error>> {
    (0..3)
        .map(|index| Ok(call("fetch", &json!({"q": index.to_string()}).to_string())))
        .chain([
            Ok(text(&summary())),
            Ok(call("end", "{\"answer\":\"resumed\"}")),
        ])
        .collect()
}

fn allow() -> Authorize {
    Arc::new(|_| Decision::Allow)
}

async fn open(server: &AgentServer, kind: &str, id: &str) -> Arc<Session> {
    server
        .create_session(kind, id, json!({"namespace": "test", "id": "alice"}), None)
        .await
        .unwrap()
}

async fn wait(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}

fn journal(directory: &Path, kind: &str, id: &str) -> PathBuf {
    directory.join(kind).join(format!("{id}.jsonl"))
}

fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect()
}

fn records(path: &Path) -> BTreeMap<String, Value> {
    rows(path)
        .into_iter()
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
        .map(|change| {
            (
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            )
        })
        .collect()
}

/// 把一份日志(连同它旁边的正文产物)冻结到独立卷里。
fn freeze(source: &Path, kind: &str, id: &str, target: &Path) {
    let from = journal(source, kind, id);
    let to = journal(target, kind, id);
    std::fs::create_dir_all(to.parent().unwrap()).unwrap();
    std::fs::write(&to, std::fs::read(&from).unwrap()).unwrap();
    let artifacts = from.with_file_name(format!("{id}.artifacts"));
    if artifacts.is_dir() {
        std::fs::create_dir_all(to.with_file_name(format!("{id}.artifacts"))).unwrap();
        for entry in std::fs::read_dir(&artifacts).unwrap() {
            let entry = entry.unwrap();
            std::fs::copy(
                entry.path(),
                to.with_file_name(format!("{id}.artifacts"))
                    .join(entry.file_name()),
            )
            .unwrap();
        }
    }
}

fn spans(records: &BTreeMap<String, Value>) -> Vec<Value> {
    records
        .iter()
        .filter(|(id, _)| id.starts_with("compaction:"))
        .map(|(_, value)| value.clone())
        .collect()
}

fn summaries(records: &BTreeMap<String, Value>) -> Vec<String> {
    records
        .iter()
        .filter(|(id, value)| id.starts_with("request:") && value["purpose"] == "summary")
        .map(|(id, _)| id.clone())
        .collect()
}

fn logical_model_calls(records: &BTreeMap<String, Value>, request_id: &str) -> usize {
    records
        .iter()
        .filter(|(id, value)| {
            id.starts_with("request:")
                && value.get("replaces").is_none()
                && value["owner"]["submissionId"] == request_id
        })
        .count()
}

/// 关掉第一轮并让下一输入超出预算:摘要请求已提交,派发仍打开。
async fn heavy_history(session: &Arc<Session>, protocol: &Arc<Script>) {
    let first = session.submit("r1", "q1").unwrap();
    assert_eq!(
        wait(&first).await,
        json!({"status": "completed", "output": reply()})
    );
    assert_eq!(protocol.requests().len(), 1);
    session.submit("r2", &question()).unwrap();
}

#[tokio::test]
async fn inflight_summary_resumes_its_own_request_and_adopts() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let file = journal(directory.path(), "chat", &id);
    let latch = Arc::new(Hold::default());
    let protocol = Arc::new(Script {
        hold: Some((1, Arc::clone(&latch))),
        ..Script::new(vec![
            Ok(text(&reply())),
            Ok(text(&summary())),
            Ok(text("done")),
        ])
    });
    let owner = server(
        directory.path(),
        vec![chat(None)],
        protocol.clone(),
        allow(),
    );
    let session = open(&owner, "chat", &id).await;
    heavy_history(&session, &protocol).await;
    tokio::time::timeout(WAIT, latch.started.wait())
        .await
        .unwrap();
    let frozen = records(&file);
    let span = spans(&frozen).pop().unwrap();
    let source = span["source"].as_str().unwrap().to_owned();
    let summary_ref = span["summary"].as_str().unwrap().to_owned();
    let first_attempt = format!("attempt:{summary_ref}:1");
    assert_eq!(frozen[&first_attempt]["status"], "pending");
    freeze(directory.path(), "chat", &id, cold_dir.path());

    let restored_protocol = Arc::new(Script::new(vec![Ok(text(&summary()))]));
    let cold = server(
        cold_dir.path(),
        vec![chat(None)],
        restored_protocol.clone(),
        allow(),
    );
    let restored = open(&cold, "chat", &id).await;
    assert_eq!(
        records(&journal(cold_dir.path(), "chat", &id))[&first_attempt]["status"],
        "pending"
    );
    let submission = restored.submit("r2", "ignored on replay").unwrap();
    assert!(restored.recover().unwrap());
    let terminal = wait(&submission).await;
    let saved = records(&journal(cold_dir.path(), "chat", &id));
    assert_eq!(
        terminal,
        json!({"status": "failed", "code": "result-unknown"})
    );
    // 同一次续做不会被重复启动:第二次调用既不采样也不改写输入。
    assert!(!restored.recover().unwrap());

    // 同一条 summary 请求的第 2 次 attempt,provider 只被调用一次。
    let requests = restored_protocol.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0]["payload"]["messages"][1]["content"],
        saved[&format!("request:{summary_ref}")]["messages"][1]["content"]
    );
    assert_eq!(saved[&first_attempt]["status"], "failed");
    assert_eq!(saved[&first_attempt]["error"]["code"], "stop-unknown");
    let second = &saved[&format!("attempt:{summary_ref}:2")];
    assert_eq!(
        (second["number"].as_u64(), second["status"].as_str()),
        (Some(2), Some("succeeded"))
    );
    assert_eq!(summaries(&saved), [format!("request:{summary_ref}")]);
    assert_eq!(spans(&saved).len(), 1);
    let replacement = &saved[&format!(
        "request:{}",
        spans(&saved)[0]["replacement"].as_str().unwrap()
    )];
    assert_eq!(replacement["replaces"], source);
    assert_eq!(replacement["compactionAttempted"], true);
    assert!(
        replacement["messages"][1]["content"]
            .as_str()
            .unwrap()
            .starts_with(NOTE)
    );
    owner.close().await;
    cold.close().await;
}

#[tokio::test]
async fn saved_candidate_is_adopted_without_sampling() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let produced = Arc::new(AtomicBool::new(false));
    let at_summary = Arc::clone(&produced);
    let protocol = Arc::new(Script {
        observe: Some(Arc::new(move |index, _| {
            if index == 1 {
                at_summary.store(true, Ordering::SeqCst);
            }
        })),
        ..Script::new(vec![
            Ok(text(&reply())),
            Ok(text(&summary())),
            Ok(text("done")),
        ])
    });
    // 候选保存与采用之间没有别的宿主回调:采用前的 read 复核就是冻结日志的
    // 时点——此刻 attempt 已成功,替换还没有提交。
    let source_dir = directory.path().to_path_buf();
    let target_dir = cold_dir.path().to_path_buf();
    let copy = Arc::new(Mutex::new(None::<PathBuf>));
    let slot = Arc::clone(&copy);
    let id_copy = id.clone();
    let at_recheck = Arc::clone(&produced);
    let authorize: Authorize = Arc::new(move |access| {
        if access["action"] == "read" && at_recheck.load(Ordering::SeqCst) {
            let mut slot = slot.lock().unwrap();
            if slot.is_none() {
                freeze(&source_dir, "chat", &id_copy, &target_dir);
                *slot = Some(target_dir.clone());
            }
        }
        Decision::Allow
    });
    let owner = server(
        directory.path(),
        vec![chat(None)],
        protocol.clone(),
        authorize,
    );
    let session = open(&owner, "chat", &id).await;
    heavy_history(&session, &protocol).await;
    tokio::time::timeout(WAIT, async {
        loop {
            if copy.lock().unwrap().is_some() {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let frozen = records(&journal(cold_dir.path(), "chat", &id));
    let span = spans(&frozen).pop().unwrap();
    let source = span["source"].as_str().unwrap().to_owned();
    let summary_ref = span["summary"].as_str().unwrap().to_owned();
    assert_eq!(
        frozen[&format!("attempt:{summary_ref}:1")]["status"],
        "succeeded"
    );
    assert!(span.get("replacement").is_none());
    assert!(
        !frozen
            .iter()
            .any(|(id, value)| id.starts_with("request:") && value.get("replaces").is_some())
    );
    owner.close().await;

    let restored_protocol = Arc::new(Script::new(Vec::new()));
    let cold = server(
        cold_dir.path(),
        vec![chat(None)],
        restored_protocol.clone(),
        allow(),
    );
    let restored = open(&cold, "chat", &id).await;
    let submission = restored.submit("r2", "ignored on replay").unwrap();
    assert!(restored.recover().unwrap());
    assert_eq!(
        wait(&submission).await,
        json!({"status": "failed", "code": "result-unknown"})
    );

    // 已保存正文:校验后直接采用,零重采样、零新 attempt。
    assert!(restored_protocol.requests().is_empty());
    let saved = records(&journal(cold_dir.path(), "chat", &id));
    assert_eq!(
        saved[&format!("attempt:{summary_ref}:1")]["status"],
        "succeeded"
    );
    assert!(!saved.contains_key(&format!("attempt:{summary_ref}:2")));
    let adopted = &saved[&format!("compaction:{source}")];
    assert!(adopted.get("replacement").is_some());
    assert_eq!(summaries(&saved), [format!("request:{summary_ref}")]);
    let replacement = &saved[&format!("request:{}", adopted["replacement"].as_str().unwrap())];
    assert_eq!(replacement["replaces"], source);
    cold.close().await;
}

#[tokio::test]
async fn adopted_position_is_not_summarized_again() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let file = journal(directory.path(), "chat", &id);
    let latch = Arc::new(Hold::default());
    let protocol = Arc::new(Script {
        hold: Some((2, Arc::clone(&latch))),
        ..Script::new(vec![
            Ok(text(&reply())),
            Ok(text(&summary())),
            Ok(text("done")),
        ])
    });
    let owner = server(
        directory.path(),
        vec![chat(None)],
        protocol.clone(),
        allow(),
    );
    let session = open(&owner, "chat", &id).await;
    heavy_history(&session, &protocol).await;
    tokio::time::timeout(WAIT, latch.started.wait())
        .await
        .unwrap();
    let frozen = records(&file);
    let span = spans(&frozen).pop().unwrap();
    let source = span["source"].as_str().unwrap().to_owned();
    let summary_ref = span["summary"].as_str().unwrap().to_owned();
    assert!(span.get("replacement").is_some());
    freeze(directory.path(), "chat", &id, cold_dir.path());

    let restored_protocol = Arc::new(Script::new(Vec::new()));
    let cold = server(
        cold_dir.path(),
        vec![chat(None)],
        restored_protocol.clone(),
        allow(),
    );
    let restored = open(&cold, "chat", &id).await;
    let submission = restored.submit("r2", "ignored on replay").unwrap();
    assert!(restored.recover().unwrap());
    assert_eq!(
        wait(&submission).await,
        json!({"status": "failed", "code": "result-unknown"})
    );

    // 已采用:不再压缩,也不再调用摘要模型。
    assert!(restored_protocol.requests().is_empty());
    let saved = records(&journal(cold_dir.path(), "chat", &id));
    assert_eq!(spans(&saved).len(), 1);
    assert_eq!(summaries(&saved), [format!("request:{summary_ref}")]);
    assert_eq!(
        saved[&format!("attempt:{summary_ref}:1")]["status"],
        "succeeded"
    );
    assert_eq!(
        saved[&format!("compaction:{source}")]["replacement"],
        span["replacement"]
    );
    owner.close().await;
    cold.close().await;
}

#[tokio::test]
async fn spent_summary_attempts_settle_the_input_as_budget() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let file = journal(directory.path(), "chat", &id);
    let latch = Arc::new(Hold::default());
    let protocol = Arc::new(Script {
        hold: Some((1, Arc::clone(&latch))),
        ..Script::new(vec![
            Ok(text(&reply())),
            Ok(text(&summary())),
            Ok(text("done")),
        ])
    });
    let owner = server(
        directory.path(),
        vec![chat(None)],
        protocol.clone(),
        allow(),
    );
    let session = open(&owner, "chat", &id).await;
    heavy_history(&session, &protocol).await;
    tokio::time::timeout(WAIT, latch.started.wait())
        .await
        .unwrap();
    let frozen = records(&file);
    let span = spans(&frozen).pop().unwrap();
    let source = span["source"].as_str().unwrap().to_owned();
    let summary_ref = span["summary"].as_str().unwrap().to_owned();
    freeze(directory.path(), "chat", &id, cold_dir.path());

    let restored_protocol = Arc::new(Script::new(vec![Err(Error::model("transport", true))]));
    let cold = server(
        cold_dir.path(),
        vec![chat(None)],
        restored_protocol.clone(),
        allow(),
    );
    let restored = open(&cold, "chat", &id).await;
    let submission = restored.submit("r2", "ignored on replay").unwrap();
    assert!(restored.recover().unwrap());
    assert_eq!(
        wait(&submission).await,
        json!({"status": "failed", "code": "context-budget", "retryable": false})
    );

    // 两次 attempt 用尽:不再发起第 3 次,也不采用任何候选。
    assert_eq!(restored_protocol.requests().len(), 1);
    let saved = records(&journal(cold_dir.path(), "chat", &id));
    assert_eq!(
        saved[&format!("attempt:{summary_ref}:1")]["error"]["code"],
        "stop-unknown"
    );
    assert_eq!(
        saved[&format!("attempt:{summary_ref}:2")]["error"]["code"],
        "transport"
    );
    assert!(!saved.contains_key(&format!("attempt:{summary_ref}:3")));
    assert!(
        saved[&format!("compaction:{source}")]
            .get("replacement")
            .is_none()
    );
    assert_eq!(summaries(&saved), [format!("request:{summary_ref}")]);
    owner.close().await;
    cold.close().await;
}

#[tokio::test]
async fn reached_deadline_keeps_its_settlement_without_sampling() {
    let _clock = CLOCK_USE.write().await;
    const START_MS: i64 = 1_767_261_600_000;
    let current = Arc::new(AtomicI64::new(START_MS));
    let reads = Arc::clone(&current);
    let _restore = RestoreClock(use_clock(Arc::new(Clock::new(
        move || reads.load(Ordering::SeqCst),
        |_, _| Box::new(|| {}),
    ))));
    let directory = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let file = journal(directory.path(), "chat", &id);
    let latch = Arc::new(Hold::default());
    let protocol = Arc::new(Script {
        hold: Some((1, Arc::clone(&latch))),
        ..Script::new(vec![
            Ok(text(&reply())),
            Ok(text(&summary())),
            Ok(text("done")),
        ])
    });
    let owner = server(
        directory.path(),
        vec![chat(Some(60_000))],
        protocol.clone(),
        allow(),
    );
    let session = open(&owner, "chat", &id).await;
    heavy_history(&session, &protocol).await;
    tokio::time::timeout(WAIT, latch.started.wait())
        .await
        .unwrap();
    let frozen = records(&file);
    let span = spans(&frozen).pop().unwrap();
    let summary_ref = span["summary"].as_str().unwrap().to_owned();
    assert_eq!(frozen["input:r2"]["deadlineAt"], "2026-01-01T10:01:00.000Z");
    freeze(directory.path(), "chat", &id, cold_dir.path());
    current.store(START_MS + 60_000, Ordering::SeqCst);

    let restored_protocol = Arc::new(Script::new(Vec::new()));
    let cold = server(
        cold_dir.path(),
        vec![chat(Some(60_000))],
        restored_protocol.clone(),
        allow(),
    );
    let restored = open(&cold, "chat", &id).await;
    assert!(restored.recover().unwrap());
    let saved = records(&journal(cold_dir.path(), "chat", &id));
    let turn = &saved[&format!("turn:{}", saved["input:r2"]["turnId"].as_str().unwrap())];
    assert_eq!(
        (turn["status"].as_str(), turn["code"].as_str()),
        (Some("failed"), Some("deadline"))
    );
    assert!(restored_protocol.requests().is_empty());
    // 已提交事实不被改写:第 1 次 attempt 保持 pending,没有第 2 次。
    assert_eq!(
        saved[&format!("attempt:{summary_ref}:1")]["status"],
        "pending"
    );
    assert!(!saved.contains_key(&format!("attempt:{summary_ref}:2")));
    assert!(
        saved[&format!("compaction:{}", span["source"].as_str().unwrap())]
            .get("replacement")
            .is_none()
    );
    owner.close().await;
    cold.close().await;
}

#[tokio::test]
async fn generation_recovery_keeps_its_synchronous_finalize() {
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let file = journal(directory.path(), "gen", &id);
    std::fs::create_dir_all(file.parent().unwrap()).unwrap();
    let session_record = json!({"sessionId": id, "channel": "gen", "kind": "generation",
        "createdAt": "2026-01-01T00:00:00Z"});
    let input = json!({"requestId": "r1", "content": "hello", "status": "accepted",
        "acceptedAt": "2026-01-01T00:00:01Z"});
    let journal_rows = [
        json!({"version": 1, "seq": 1, "changes": [{"id": "session", "value": session_record}]}),
        json!({"version": 1, "seq": 2, "changes": [{"id": "input:r1", "value": input}]}),
    ];
    std::fs::write(
        &file,
        journal_rows
            .iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();

    let protocol = Arc::new(Script::new(Vec::new()));
    let server = server(
        directory.path(),
        vec![generation()],
        protocol.clone(),
        allow(),
    );
    let restored = open(&server, "gen", &id).await;
    let submission = restored.submit("r1", "hello").unwrap();
    restored.recover().unwrap();
    // 无 conversation 的直接请求不进摘要续做:recover 同步收尾。
    assert_eq!(restored.view().unwrap()["status"], "failed");
    assert_eq!(
        wait(&submission).await,
        json!({"status": "failed", "code": "result-unknown"})
    );
    assert!(protocol.requests().is_empty());
    server.close().await;
}

#[tokio::test]
async fn recovery_spends_no_second_logical_model_call() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let file = journal(directory.path(), "chat", &id);
    let latch = Arc::new(Hold::default());
    let protocol = Arc::new(Script {
        hold: Some((1, Arc::clone(&latch))),
        ..Script::new(vec![
            Ok(text(&reply())),
            Ok(text(&summary())),
            Ok(text("done")),
        ])
    });
    let owner = server(
        directory.path(),
        vec![chat(None)],
        protocol.clone(),
        allow(),
    );
    let session = open(&owner, "chat", &id).await;
    heavy_history(&session, &protocol).await;
    tokio::time::timeout(WAIT, latch.started.wait())
        .await
        .unwrap();
    let frozen = records(&file);
    let span = spans(&frozen).pop().unwrap();
    let source = span["source"].as_str().unwrap().to_owned();
    let summary_ref = span["summary"].as_str().unwrap().to_owned();
    freeze(directory.path(), "chat", &id, cold_dir.path());

    let restored_protocol = Arc::new(Script::new(vec![Ok(text(&summary()))]));
    let cold = server(
        cold_dir.path(),
        vec![chat(None)],
        restored_protocol.clone(),
        allow(),
    );
    let restored = open(&cold, "chat", &id).await;
    let before = logical_model_calls(&records(&journal(cold_dir.path(), "chat", &id)), "r2");
    assert_eq!(before, 2);
    let submission = restored.submit("r2", "ignored on replay").unwrap();
    assert!(restored.recover().unwrap());
    assert_eq!(
        wait(&submission).await,
        json!({"status": "failed", "code": "result-unknown"})
    );

    // 摘要重发沿用原请求、替换请求带 replaces:都不是新的逻辑模型调用。
    assert_eq!(restored_protocol.requests().len(), 1);
    let saved = records(&journal(cold_dir.path(), "chat", &id));
    assert!(
        saved[&format!("compaction:{source}")]
            .get("replacement")
            .is_some()
    );
    assert_eq!(logical_model_calls(&saved, "r2"), before);
    // 恢复没有冻结新的 answer 请求:同一个源请求加一个 replaces 替换。
    let answers: Vec<&String> = saved
        .iter()
        .filter(|(id, value)| {
            id.starts_with("request:")
                && value["purpose"] == "answer"
                && value.get("replaces").is_none()
                && value["owner"]["submissionId"] == "r2"
        })
        .map(|(id, _)| id)
        .collect();
    assert_eq!(answers, [&format!("request:{source}")]);
    let replacement = &saved[&format!(
        "request:{}",
        saved[&format!("compaction:{source}")]["replacement"]
            .as_str()
            .unwrap()
    )];
    assert_eq!(replacement["replaces"], source);
    assert_eq!(summaries(&saved), [format!("request:{summary_ref}")]);
    owner.close().await;
    cold.close().await;
}

#[tokio::test]
async fn investigation_summary_resumes_before_the_checkpoint_drives() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let file = journal(directory.path(), "flow", &id);
    let latch = Arc::new(Hold::default());
    let protocol = Arc::new(Script {
        hold: Some((3, Arc::clone(&latch))),
        ..Script::new(investigation_script())
    });
    let owner = build(
        directory.path(),
        vec![flow()],
        protocol.clone(),
        allow(),
        vec![fetch()],
    );
    let session = open(&owner, "flow", &id).await;
    session.submit("r1", "question").unwrap();
    tokio::time::timeout(WAIT, latch.started.wait())
        .await
        .unwrap();
    let frozen = records(&file);
    let span = spans(&frozen).pop().unwrap();
    let source = span["source"].as_str().unwrap().to_owned();
    let summary_ref = span["summary"].as_str().unwrap().to_owned();
    assert!(span.get("replacement").is_none());
    assert_eq!(
        frozen[&format!("attempt:{summary_ref}:1")]["status"],
        "pending"
    );
    freeze(directory.path(), "flow", &id, cold_dir.path());
    owner.close().await;

    let restored_protocol = Arc::new(Script::new(vec![
        Ok(text(&summary())),
        Ok(call("end", "{\"answer\":\"resumed\"}")),
    ]));
    let cold = build(
        cold_dir.path(),
        vec![flow()],
        restored_protocol.clone(),
        allow(),
        vec![fetch()],
    );
    let restored = open(&cold, "flow", &id).await;
    let submission = restored.submit("r1", "ignored on replay").unwrap();
    assert!(restored.recover().unwrap());
    assert_eq!(
        wait(&submission).await,
        json!({"status": "completed", "output": {"answer": "resumed"}})
    );
    // 续做先发同一 summary 请求的第 2 次 attempt,再让检查点重驱动。
    assert_eq!(restored_protocol.requests().len(), 2);
    let saved = records(&journal(cold_dir.path(), "flow", &id));
    assert_eq!(
        saved[&format!("attempt:{summary_ref}:1")]["status"],
        "failed"
    );
    assert_eq!(
        saved[&format!("attempt:{summary_ref}:2")]["status"],
        "succeeded"
    );
    assert_eq!(summaries(&saved), [format!("request:{summary_ref}")]);
    let adopted = &saved[&format!("compaction:{source}")];
    assert!(adopted.get("replacement").is_some());
    cold.close().await;
}

#[tokio::test]
async fn refused_resume_writes_nothing_and_keeps_the_interruption() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let cold_dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let file = journal(directory.path(), "chat", &id);
    let latch = Arc::new(Hold::default());
    let protocol = Arc::new(Script {
        hold: Some((1, Arc::clone(&latch))),
        ..Script::new(vec![
            Ok(text(&reply())),
            Ok(text(&summary())),
            Ok(text("done")),
        ])
    });
    let owner = server(
        directory.path(),
        vec![chat(None)],
        protocol.clone(),
        allow(),
    );
    let session = open(&owner, "chat", &id).await;
    heavy_history(&session, &protocol).await;
    tokio::time::timeout(WAIT, latch.started.wait())
        .await
        .unwrap();
    let frozen = records(&file);
    let span = spans(&frozen).pop().unwrap();
    let summary_ref = span["summary"].as_str().unwrap().to_owned();
    freeze(directory.path(), "chat", &id, cold_dir.path());

    let allowed = Arc::new(AtomicBool::new(false));
    let gate = Arc::clone(&allowed);
    let authorize: Authorize = Arc::new(move |access| {
        if access["action"] == "execute" && !gate.load(Ordering::SeqCst) {
            Decision::Deny
        } else {
            Decision::Allow
        }
    });
    let restored_protocol = Arc::new(Script::new(vec![Ok(text(&summary()))]));
    let cold = server(
        cold_dir.path(),
        vec![chat(None)],
        restored_protocol.clone(),
        authorize,
    );
    let restored = open(&cold, "chat", &id).await;
    let submission = restored.submit("r2", "ignored on replay").unwrap();
    let cold_file = journal(cold_dir.path(), "chat", &id);
    let before = std::fs::read(&cold_file).unwrap();
    let error = restored.recover().unwrap_err();
    // 拒绝:除既有收尾外零写入,输入保持中断等待下一次获准恢复。
    assert_eq!((error.code.as_str(), error.status), ("forbidden", 403));
    assert_eq!(std::fs::read(&cold_file).unwrap(), before);
    assert!(restored_protocol.requests().is_empty());
    assert_eq!(
        records(&cold_file)[&format!("attempt:{summary_ref}:1")]["status"],
        "pending"
    );

    allowed.store(true, Ordering::SeqCst);
    assert!(restored.recover().unwrap());
    assert_eq!(
        wait(&submission).await,
        json!({"status": "failed", "code": "result-unknown"})
    );
    assert_eq!(restored_protocol.requests().len(), 1);
    assert_eq!(
        records(&cold_file)[&format!("attempt:{summary_ref}:2")]["status"],
        "succeeded"
    );
    owner.close().await;
    cold.close().await;
}
