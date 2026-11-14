//! 已收尾记录不被迟到成功改写。
//!
//! generation 与 child 的窗口在守卫之前,并且生产路径会重入宿主:
//! `read_output`,以及 child `commit_completed` 里 `closed_turn` 读时钟的那一次。
//! 取消写完终态后才放行迟到成功。断言读日志版本,不读 `wait()`:停止批已经
//! 发布过终态,后一次投影不会覆盖它。
//!
//! 调查 `commit_candidate` 闭包里的 `!active || turn 已变化` 没有这样的窗口。
//! 停止批把输入收尾和调查条目写在同一批;闭包拿到锁之前,`check_live` 已经因
//! 输入不再是 `accepted` 拒绝。删掉闭包里的那一处条件,本文件的调查用例仍然通过。
//! 它只锁定公开可观察的结果:条目保持 failed/cancelled,没有候选,也没有 completed 版本。
//!
//! 时钟是进程级的,本文件用例持 `CLOCK_LOCK` 串行。在 worker 上等待使用
//! `block_in_place`,避免终态时钟堵住同一个 worker 上的取消。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Clock, Decision, Delegation, Error,
    GenerationChannel, Initial, InteractiveChannel, ModelStream, Protocol, ReadOutput,
    ServerOptions, Session, WorkflowChannel, WorkflowConfiguration, WorkflowContext,
    define_delegation, define_generation_channel, define_interactive_channel,
    define_workflow_channel, use_clock,
};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use uuid::Uuid;

static CLOCK_LOCK: AsyncMutex<()> = AsyncMutex::const_new(());

const FIXED_MS: i64 = 1_767_225_600_000;
const PARENT_MARKER: &str = "Chat briefly.";
const CHILD_MARKER: &str = "Probe deeply.";
const IDLE: usize = 0;
const ARMED: usize = 1;
const HELD: usize = 2;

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

fn allow() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

fn text_result(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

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

fn end_schema() -> Value {
    json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let path = std::env::temp_dir().join(format!("solaris-{label}-{}", Uuid::new_v4()));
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

fn journal_path(data_dir: &Path, channel: &str, session_id: &str) -> PathBuf {
    data_dir.join(channel).join(format!("{session_id}.jsonl"))
}

fn journal_values(path: &Path, id: &str) -> Vec<Value> {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let mut values = Vec::new();
    for line in text.lines() {
        let Ok(row) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        for change in row["changes"].as_array().into_iter().flatten() {
            if change["id"] == id {
                values.push(change["value"].clone());
            }
        }
    }
    values
}

fn journal_has(path: &Path, pred: impl Fn(&Value, &Value) -> bool) -> bool {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    for line in text.lines() {
        let Ok(row) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        for change in row["changes"].as_array().into_iter().flatten() {
            let id = change["id"].as_str().unwrap_or_default();
            if pred(&Value::String(id.to_owned()), &change["value"]) {
                return true;
            }
        }
    }
    false
}

struct RestoreClock(Arc<Clock>);

impl Drop for RestoreClock {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.0));
    }
}

/// 第一次 `end` 执行授权之后的下一次 `now` 停住,直到 `ready` 或超时。
struct HoldClock {
    phase: Arc<AtomicUsize>,
    saw_fact: Arc<AtomicBool>,
    _restore: RestoreClock,
}

impl HoldClock {
    fn install(ready: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        let phase = Arc::new(AtomicUsize::new(IDLE));
        let saw_fact = Arc::new(AtomicBool::new(false));
        let (phase_now, saw_now, ready) =
            (Arc::clone(&phase), Arc::clone(&saw_fact), Arc::new(ready));
        let previous = use_clock(Arc::new(Clock::new(
            move || {
                if phase_now
                    .compare_exchange(ARMED, HELD, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    block_until(|| {
                        if ready() {
                            saw_now.store(true, Ordering::SeqCst);
                            true
                        } else {
                            false
                        }
                    });
                    phase_now.store(IDLE, Ordering::SeqCst);
                }
                FIXED_MS
            },
            |_delay, _wake| Box::new(|| {}),
        )));
        Self {
            phase,
            saw_fact,
            _restore: RestoreClock(previous),
        }
    }

    fn arm_on_end(&self) -> Authorize {
        let phase = Arc::clone(&self.phase);
        Arc::new(move |access: &Value| {
            if access["action"] == "execute" && access["tool"]["name"] == "end" {
                let _ = phase.compare_exchange(IDLE, ARMED, Ordering::SeqCst, Ordering::SeqCst);
            }
            Decision::Allow
        })
    }
}

/// 在 tokio worker 上等待时让出该 worker,否则终态时钟会卡住同一个 worker 上的取消。
fn block_until(mut done: impl FnMut() -> bool) {
    let mut wait = move || {
        let start = Instant::now();
        while !done() {
            if start.elapsed() > Duration::from_secs(5) {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    };
    if tokio::runtime::Handle::try_current().is_ok() {
        tokio::task::block_in_place(wait);
    } else {
        wait();
    }
}

async fn wait_until(label: &str, ready: impl Fn() -> bool + Send + 'static) {
    let ok = tokio::task::block_in_place(|| {
        let start = Instant::now();
        while !ready() {
            if start.elapsed() > Duration::from_secs(5) {
                return false;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        true
    });
    assert!(ok, "{label} 超时");
}

fn server(
    data_dir: &Path,
    channel: impl Into<solaris_agent::Channel>,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

struct Script {
    results: Mutex<Vec<Value>>,
}

impl Script {
    fn new(results: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            results: Mutex::new(results),
        })
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        let result = self
            .results
            .lock()
            .unwrap()
            .pop()
            .unwrap_or_else(|| text_result("answer"));
        // pop 从尾部取,构造时把唯一结果放在末尾即可;多结果按倒序放入。
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_success_after_cancel_does_not_rewrite_the_generation_input() {
    let _serial = CLOCK_LOCK.lock().await;
    let data_dir = TempDir::new("gen-guard");
    let session_id = Uuid::new_v4().to_string();
    let entered = Arc::new(AtomicBool::new(false));
    let slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let read_output: ReadOutput = {
        let entered = Arc::clone(&entered);
        let slot = Arc::clone(&slot);
        Arc::new(move |_text: &str, _content: &Value| {
            entered.store(true, Ordering::SeqCst);
            let session = slot.lock().unwrap().clone().expect("session installed");
            block_until(|| {
                session
                    .view()
                    .ok()
                    .and_then(|view| view["status"].as_str().map(str::to_owned))
                    .as_deref()
                    == Some("cancelled")
            });
            let cancelled = session
                .view()
                .ok()
                .and_then(|view| view["status"].as_str().map(str::to_owned))
                .as_deref()
                == Some("cancelled");
            assert!(cancelled, "generation cancel did not land");
            Ok(json!({"text": "LATE"}))
        })
    };
    let channel = define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        read_output: Some(read_output),
        ..Default::default()
    })
    .unwrap();
    let server = server(
        data_dir.path(),
        channel,
        Script::new(vec![text_result("answer")]),
        allow(),
    );
    let session = server
        .create_session("gen", &session_id, principal(), None)
        .await
        .unwrap();
    *slot.lock().unwrap() = Some(Arc::clone(&session));
    let submission = session.submit("r1", "go").unwrap();
    wait_until("read_output", move || entered.load(Ordering::SeqCst)).await;
    let cancelling = Arc::clone(&session);
    let cancel_task =
        tokio::spawn(async move { cancelling.cancel(CancelOptions::default()).await });
    let view = tokio::time::timeout(Duration::from_secs(8), submission.wait())
        .await
        .expect("generation wait");
    let cancelled = tokio::time::timeout(Duration::from_secs(8), cancel_task)
        .await
        .expect("generation cancel join")
        .unwrap()
        .unwrap();

    assert_eq!(view["status"], "cancelled");
    assert!(view.get("output").is_none());
    assert_eq!(cancelled["status"], "cancelled");
    let inputs = journal_values(
        &journal_path(data_dir.path(), "gen", &session_id),
        "input:r1",
    );
    let cancelled_versions: Vec<_> = inputs
        .iter()
        .filter(|record| record["status"] == "cancelled")
        .collect();
    assert_eq!(cancelled_versions.len(), 1, "迟到成功不得再写一版 input");
    assert!(cancelled_versions[0].get("output").is_none());
    assert!(cancelled_versions[0]["cancelledAt"].is_string());
    assert!(inputs.iter().all(|record| record["status"] != "completed"));
    server.close().await;
}

fn workflow_channel(advance: Advance) -> WorkflowChannel {
    define_workflow_channel(WorkflowChannel {
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Probe.".into(),
            tools: Some(Vec::new()),
            end: Some(end_schema()),
            ..Default::default()
        }],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|content: &str| Ok(serde_json::from_str(content).unwrap_or(Value::Null)))
            as Initial,
        advance,
        read_output: None,
        delegation: None,
    })
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_candidate_after_stop_does_not_rewrite_the_investigation() {
    let _serial = CLOCK_LOCK.lock().await;
    let data_dir = TempDir::new("flow-guard");
    let session_id = Uuid::new_v4().to_string();
    let path = journal_path(data_dir.path(), "flow", &session_id);
    let clock = HoldClock::install({
        let path = path.clone();
        move || {
            journal_has(&path, |_id, value| {
                value["investigations"]["k"]["status"] == "failed"
            })
        }
    });
    let advance: Advance = Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            ctx.investigate("k", "probe", Some("material")).await?;
            Ok(())
        })
    });
    let server = server(
        data_dir.path(),
        workflow_channel(advance),
        Script::new(vec![tool_result(&[("end", r#"{"answer":"late"}"#)])]),
        clock.arm_on_end(),
    );
    let session = server
        .create_session("flow", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "{}").unwrap();
    let phase = Arc::clone(&clock.phase);
    let cancelling = Arc::clone(&session);
    let cancel_task = tokio::spawn(async move {
        wait_until("investigation commit clock", move || {
            phase.load(Ordering::SeqCst) == HELD
        })
        .await;
        cancelling.cancel(CancelOptions::default()).await
    });
    let view = tokio::time::timeout(Duration::from_secs(8), submission.wait())
        .await
        .expect("workflow wait");
    let cancelled = tokio::time::timeout(Duration::from_secs(8), cancel_task)
        .await
        .expect("workflow cancel join")
        .unwrap()
        .unwrap();

    assert!(
        clock.saw_fact.load(Ordering::SeqCst),
        "停止批没有在候选提交前落盘"
    );
    assert_eq!(view["status"], "cancelled");
    assert_eq!(cancelled["status"], "cancelled");
    let workflows = journal_values(&path, "workflow");
    let entry = &workflows.last().expect("workflow checkpoint")["investigations"]["k"];
    assert_eq!(entry["status"], "failed");
    assert_eq!(entry["code"], "cancelled");
    assert!(
        entry.get("candidate").is_none(),
        "迟到候选不得写进已收尾的调查"
    );
    assert!(
        workflows
            .iter()
            .all(|workflow| workflow["investigations"]["k"]["status"] != "completed"),
        "不得出现 completed 调查版本"
    );
    server.close().await;
}

fn probe_delegation() -> Delegation {
    define_delegation(Delegation {
        max_generation: 1,
        max_children: 4,
        targets: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: CHILD_MARKER.into(),
            tools: Some(Vec::new()),
            end: Some(end_schema()),
            ..Default::default()
        }],
    })
    .unwrap()
}

fn last_created_id(request: &Value) -> String {
    let mut found = None;
    for message in request["payload"]["messages"].as_array().unwrap() {
        if message["role"] != "tool" {
            continue;
        }
        let content: Value =
            serde_json::from_str(message["content"].as_str().unwrap_or("")).unwrap_or(Value::Null);
        if content["conversationId"].is_string() {
            found = content["conversationId"].as_str().map(str::to_owned);
        }
    }
    found.expect("create receipt")
}

struct ChildScript {
    phase: Arc<AtomicUsize>,
    parent_parked: AtomicBool,
    parked: Notify,
    calls: AtomicUsize,
}

#[async_trait]
impl Protocol for ChildScript {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let marker = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        if marker.contains(PARENT_MARKER) {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            let result = if call == 0 {
                tool_result(&[(
                    "conversation_create",
                    &json!({"key": "c", "target": "probe", "material": "find it"}).to_string(),
                )])
            } else if call == 1 {
                self.parent_parked.store(true, Ordering::SeqCst);
                self.parked.notify_waiters();
                let phase = Arc::clone(&self.phase);
                block_until(|| phase.load(Ordering::SeqCst) == HELD);
                if phase.load(Ordering::SeqCst) != HELD {
                    return Err(Error::new("test-timeout", 500));
                }
                let id = last_created_id(&request);
                tool_result(&[(
                    "conversation_cancel",
                    &json!({"conversationId": id}).to_string(),
                )])
            } else {
                text_result("done")
            };
            return Ok(Box::pin(futures_util::stream::once(
                async move { Ok(result) },
            )));
        }
        if marker.contains(CHILD_MARKER) {
            // 原子旗标本身就是完成条件。Notify 只加速,不能单独依赖:
            // 旗标先置位时 notified 会丢掉这次唤醒。
            loop {
                if self.parent_parked.load(Ordering::SeqCst) {
                    break;
                }
                tokio::select! {
                    _ = self.parked.notified() => {}
                    _ = tokio::task::yield_now() => {}
                }
            }
            let result = tool_result(&[("end", r#"{"answer":"late"}"#)]);
            return Ok(Box::pin(futures_util::stream::once(
                async move { Ok(result) },
            )));
        }
        Err(Error::new("unknown-lane", 500))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_end_after_cancel_does_not_revive_the_child() {
    let _serial = CLOCK_LOCK.lock().await;
    let data_dir = TempDir::new("child-guard");
    let session_id = Uuid::new_v4().to_string();
    let path = journal_path(data_dir.path(), "chat", &session_id);
    let clock = HoldClock::install({
        let path = path.clone();
        move || {
            journal_has(&path, |id, value| {
                id.as_str()
                    .is_some_and(|id| id.starts_with("conversation:child:"))
                    && value["status"] == "cancelled"
            })
        }
    });
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_MARKER.into(),
        delegation: Some(probe_delegation()),
        ..Default::default()
    })
    .unwrap();
    let protocol = Arc::new(ChildScript {
        phase: Arc::clone(&clock.phase),
        parent_parked: AtomicBool::new(false),
        parked: Notify::new(),
        calls: AtomicUsize::new(0),
    });
    let server = server(data_dir.path(), channel, protocol, clock.arm_on_end());
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    let view = tokio::time::timeout(Duration::from_secs(8), submission.wait())
        .await
        .expect("parent wait");

    assert!(
        clock.saw_fact.load(Ordering::SeqCst),
        "child 取消没有在完成提交前落盘"
    );
    assert_eq!(view["status"], "completed");
    assert_eq!(view["output"], "done");
    let children = journal_values_with_prefix(&path, "conversation:child:");
    assert_eq!(children.len(), 1, "只创建了一个 child");
    let (_id, versions) = &children[0];
    let closed: Vec<_> = versions
        .iter()
        .filter(|record| record["status"] != "working")
        .collect();
    assert_eq!(closed.len(), 1, "迟到 end 不得再写一版 child");
    assert_eq!(closed[0]["status"], "cancelled");
    assert!(closed[0].get("candidate").is_none());
    assert!(
        versions
            .iter()
            .all(|record| record["status"] != "completed")
    );
    server.close().await;
}

fn journal_values_with_prefix(path: &Path, prefix: &str) -> Vec<(String, Vec<Value>)> {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    let mut order = Vec::new();
    let mut grouped: std::collections::BTreeMap<String, Vec<Value>> =
        std::collections::BTreeMap::new();
    for line in text.lines() {
        let Ok(row) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        for change in row["changes"].as_array().into_iter().flatten() {
            let Some(id) = change["id"].as_str() else {
                continue;
            };
            if !id.starts_with(prefix) {
                continue;
            }
            if !grouped.contains_key(id) {
                order.push(id.to_owned());
            }
            grouped
                .entry(id.to_owned())
                .or_default()
                .push(change["value"].clone());
        }
    }
    order
        .into_iter()
        .filter_map(|id| grouped.remove(&id).map(|values| (id, values)))
        .collect()
}
