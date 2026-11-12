//! replay 档位决定派发前登记时机(§ 派发前登记时机由 replay 声明决定)。
//!
//! 崩溃窗口用 session 自己的关闭语义复现:`close` 取消在途执行、等待结算,
//! 但不写停止裁决也不写终态,盘上留下的正是被杀进程留下的形状。冷服务器从
//! 同一卷重开,只读公开工具事实;协议与执行计数证明恢复既没有重采样也没有
//! 重派发。
//!
//! 两档在同一个形状下必须读出不同的事实:声明 `unsafe` 的调用离开本进程前
//! 已登记为 running,崩溃后是"结果未知";声明 `safe` 的调用执行前什么都没
//! 写下,崩溃后是 `not-executed`。区别只在崩溃留下的公开事实,两档都不被恢复
//! 自动重做。
//!
//! 自带替身与临时目录,不与其他集成测试二进制共享代码。

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    ActivityQuery, AgentServer, Channel, Decision, Error, Execute, InteractiveChannel, ModelStream,
    Protocol, Replay, ServerOptions, Session, ToolDefinition, ToolFactsQuery,
    define_interactive_channel,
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

/// 模型的一次取数工具调用。
fn fetch_calls() -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
        {"id": "call_0", "name": "fetch", "arguments": "{\"resource\":\"rates\"}"},
    ]})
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
    /// 取数工具的真实执行次数。
    executed: usize,
    /// 冷服务器上的模型调用次数。
    sampling: usize,
}

async fn crash_window(replay: Replay) -> Crash {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let executed = Arc::new(AtomicUsize::new(0));
    let probe = Probe::new(replay, Arc::clone(&executed));
    let first = server(
        directory.path(),
        Script::new(vec![fetch_calls()]),
        probe.definition(),
    );
    let started = session(&first, &id).await;
    let main = conversation(&started);
    started.submit("r1", "question").unwrap();
    // 工具已经进入 execute:外部动作发生在这里,回执还没提交。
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
    // 崩溃窗口之外没有多出一次派发:两档收尾后都只剩同一条调用。
    assert_eq!(
        call_records(directory.path(), &id).len(),
        1,
        "recovery closes the crash window instead of dispatching again"
    );
    let crash = Crash {
        written,
        cold,
        recovered,
        executed: executed.load(Ordering::SeqCst),
        sampling: cold_protocol.calls(),
    };
    second.close().await;
    crash
}

/// status 之外,公开事实里点名这次调用的是它的错误码。
fn error_code(item: &Value) -> Option<&str> {
    item["code"].as_str()
}

#[tokio::test]
async fn unsafe_registers_running_ahead_of_execute_and_the_crash_reads_result_unknown() {
    let crash = crash_window(Replay::Unsafe).await;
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
async fn safe_registers_nothing_ahead_of_execute_and_the_crash_reads_not_executed() {
    let crash = crash_window(Replay::Safe).await;
    // 崩溃窗口:执行前没有任何调用记录,声明之外什么都不在盘上。
    assert!(crash.written.is_empty());
    // 冷开:没有记录就是没有发生。
    assert!(crash.cold.is_empty());
    // 恢复按既有边界收尾:该调用保持 not-executed。
    assert_eq!(crash.recovered.len(), 1);
    assert_eq!(crash.recovered[0]["status"], "not-executed");
    assert_eq!(crash.recovered[0]["name"], "fetch");
    // 两档都不自动重做:一次真实执行,零次重采样。
    assert_eq!(crash.executed, 1);
    assert_eq!(crash.sampling, 0);
}
