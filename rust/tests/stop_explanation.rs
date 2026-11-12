//! 取消收尾后,下一 turn 的冻结消息在间隙投影一条停止说明。
//!
//! 说明不是已提交消息:公开历史不含它,discarded 输入和候选回答也不进入正文。
//! 计数看已提交 call 记录的 `error.code`,不看回执正文。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, CancelOptions, Channel, Decision, Error, Execute, InteractiveChannel,
    ModelStream, Protocol, Replay, ServerOptions, Session, ToolDefinition,
    define_interactive_channel, define_tool,
};
use tokio::sync::Notify;
use uuid::Uuid;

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

fn allow_all() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

fn secret() -> solaris_agent::ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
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

    fn payload(&self, index: usize) -> Vec<Value> {
        self.requests.lock().unwrap()[index]["payload"]["messages"]
            .as_array()
            .cloned()
            .unwrap_or_default()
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

/// 第一次采样失败,其后返回正文。用来观察失败 turn 的下一轮。
struct FailThenText {
    requests: Mutex<Vec<Value>>,
    failed: AtomicBool,
}

impl FailThenText {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            failed: AtomicBool::new(false),
        })
    }

    fn payload(&self, index: usize) -> Vec<Value> {
        self.requests.lock().unwrap()[index]["payload"]["messages"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }
}

#[async_trait]
impl Protocol for FailThenText {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        if !self.failed.swap(true, Ordering::SeqCst) {
            return Err(Error::model("model-auth", false));
        }
        Ok(Box::pin(futures_util::stream::once(async {
            Ok(text_result("fresh"))
        })))
    }
}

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

struct Gate {
    started: Latch,
    release: Latch,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            started: Latch::default(),
            release: Latch::default(),
        })
    }

    async fn wait_started(&self) {
        tokio::time::timeout(Duration::from_secs(1), self.started.wait())
            .await
            .unwrap();
    }
}

/// 挂起每次采样,释放后按序返回正文。释放保持打开,后续调用不再阻塞。
struct GatedProtocol {
    requests: Mutex<Vec<Value>>,
    texts: Arc<Mutex<VecDeque<String>>>,
    gate: Arc<Gate>,
}

impl GatedProtocol {
    fn new(texts: &[&str]) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            texts: Arc::new(Mutex::new(
                texts.iter().map(|text| (*text).to_owned()).collect(),
            )),
            gate: Gate::new(),
        })
    }

    fn payload(&self, index: usize) -> Vec<Value> {
        self.requests.lock().unwrap()[index]["payload"]["messages"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }
}

#[async_trait]
impl Protocol for GatedProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        let gate = Arc::clone(&self.gate);
        let texts = Arc::clone(&self.texts);
        Ok(Box::pin(futures_util::stream::once(async move {
            gate.started.open();
            gate.release.wait().await;
            let text = texts
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| "gate".into());
            Ok(text_result(&text))
        })))
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-stop-note-{}", Uuid::new_v4()));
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

fn channel(with_echo: bool) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: with_echo.then(|| vec!["echo".into()]),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn server(
    data_dir: &Path,
    protocol: Arc<dyn Protocol>,
    tool: Option<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel(tool.is_some())],
        providers: vec![provider()],
        authorize: allow_all(),
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: tool.into_iter().collect(),
    })
    .unwrap()
}

/// 声明 `unsafe`：停止后被取消的调用仍要按它派发前写下的 prepared 复核材料，
/// 这份记录只存在于这一档。
fn echo(execute: Execute) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "echo".into(),
        description: "Echo one word.".into(),
        parameters: json!({
            "type": "object",
            "properties": {"word": {"type": "string"}},
            "required": ["word"]
        }),
        parse: None,
        execute,
        to_model: None,
        sources: vec!["notes".into()],
        replay: Replay::Unsafe,
    })
    .unwrap()
}

/// 第一个调用立即返回正文 `cancelled`;名为 held 的调用一直等到释放。
fn holding_execute(gate: Arc<Gate>) -> Execute {
    Arc::new(move |context: Value| {
        let gate = Arc::clone(&gate);
        Box::pin(async move {
            if context["arguments"]["word"] == "held" {
                gate.started.open();
                gate.release.wait().await;
            }
            Ok(json!("cancelled"))
        })
    })
}

async fn create(server: &AgentServer, session_id: &str) -> Arc<Session> {
    server
        .create_session("chat", session_id, principal(), None)
        .await
        .unwrap()
}

fn changes(data_dir: &Path, session: &Session) -> Vec<Value> {
    let path = data_dir
        .join("chat")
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

fn turn_id(changes: &[Value], request_id: &str) -> String {
    changes
        .iter()
        .rev()
        .find(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("turn:")
                && change["value"]["requestId"] == request_id
        })
        .unwrap()["value"]["turnId"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn roles(payload: &[Value]) -> Vec<&str> {
    payload
        .iter()
        .map(|message| message["role"].as_str().unwrap())
        .collect()
}

fn notes(payload: &[Value]) -> Vec<&Value> {
    payload
        .iter()
        .skip(1)
        .filter(|message| message["role"] == "system")
        .collect()
}

#[tokio::test]
async fn cold_reopen_projects_the_stop_note_without_writing_history() {
    let data_dir = TempDir::new();
    let gate = Gate::new();
    let protocol = ScriptProtocol::new(&[
        tool_result(&[
            ("echo", "{\"word\":\"shown\"}"),
            ("echo", "{\"word\":\"held\"}"),
        ]),
        text_result("CANDIDATE-ANSWER"),
    ]);
    let opened = server(
        data_dir.path(),
        protocol.clone(),
        Some(echo(holding_execute(Arc::clone(&gate)))),
    );
    let session_id = Uuid::new_v4().to_string();
    let session = create(&opened, &session_id).await;
    let first = session.submit("r1", "question-1").unwrap();
    gate.wait_started().await;
    let queued = session.submit("r2", "DISCARDED-INPUT").unwrap();
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    gate.release.open();
    assert_eq!(first.wait().await, json!({"status": "cancelled"}));
    assert_eq!(
        queued.wait().await,
        json!({"status": "discarded", "code": "cancelled"})
    );
    opened.close().await;

    let fresh = ScriptProtocol::new(&[text_result("fresh")]);
    let reopened = server(
        data_dir.path(),
        fresh.clone(),
        Some(echo(holding_execute(Gate::new()))),
    );
    let restored = create(&reopened, &session_id).await;
    let done = restored.submit("r3", "question-3").unwrap();
    assert_eq!(
        done.wait().await,
        json!({"status": "completed", "output": "fresh"})
    );
    let payload = fresh.payload(0);
    let found = notes(&payload);
    assert_eq!(found.len(), 1);
    let turn = turn_id(&changes(data_dir.path(), &restored), "r1");
    assert_eq!(
        found[0],
        &json!({"role": "system", "content": format!("停止说明 turnId={turn} code=cancelled stopReceipts=1")})
    );
    let body = serde_json::to_string(&payload).unwrap();
    assert!(payload.iter().any(|message| {
        message["role"] == "tool"
            && message["content"] == "cancelled"
            && message["isError"] == false
    }));
    assert!(payload.iter().any(|message| {
        message["role"] == "tool"
            && message["content"] == "Tool error: cancelled."
            && message["isError"] == true
    }));
    assert!(!body.contains("DISCARDED-INPUT"));
    assert!(!body.contains("CANDIDATE-ANSWER"));
    assert!(!found[0]["content"].as_str().unwrap().contains("question-1"));
    let public = restored.messages(Default::default()).unwrap();
    let public_text = public["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| message["content"].as_str().unwrap_or_default())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(!public_text.contains(&turn));
    assert!(!public_text.contains("停止说明"));
    assert!(!public_text.contains("DISCARDED-INPUT"));
    let frozen = changes(data_dir.path(), &restored)
        .into_iter()
        .rev()
        .find(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("request:")
                && change["value"]["purpose"] == "answer"
                && change["value"]["owner"]["submissionId"] == "r3"
        })
        .unwrap();
    let frozen_messages = frozen["value"]["messages"].as_array().cloned().unwrap();
    assert_eq!(notes(&frozen_messages), found);
    reopened.close().await;
}

#[tokio::test]
async fn completed_and_failed_turns_do_not_insert_a_stop_note() {
    let data_dir = TempDir::new();
    let protocol = ScriptProtocol::new(&[text_result("reply-1"), text_result("reply-2")]);
    let opened = server(data_dir.path(), protocol.clone(), None);
    let session = create(&opened, &Uuid::new_v4().to_string()).await;
    assert_eq!(
        session.submit("r1", "question-1").unwrap().wait().await,
        json!({"status": "completed", "output": "reply-1"})
    );
    assert_eq!(
        session.submit("r2", "question-2").unwrap().wait().await,
        json!({"status": "completed", "output": "reply-2"})
    );
    assert!(notes(&protocol.payload(1)).is_empty());
    assert_eq!(
        roles(&protocol.payload(1)),
        ["system", "user", "assistant", "user"]
    );
    opened.close().await;

    let failing = FailThenText::new();
    let failed = server(data_dir.path(), failing.clone(), None);
    let session = create(&failed, &Uuid::new_v4().to_string()).await;
    assert_eq!(
        session.submit("r1", "question-1").unwrap().wait().await,
        json!({"status": "failed", "code": "model-auth", "retryable": false})
    );
    // 失败已经收尾后再接纳的输入是新 turn,不是被丢弃的排队项。
    assert_eq!(
        session.submit("r2", "question-2").unwrap().wait().await,
        json!({"status": "completed", "output": "fresh"})
    );
    assert!(notes(&failing.payload(1)).is_empty());
    failed.close().await;
}

#[tokio::test]
async fn only_the_adjacent_cancelled_turn_is_explained() {
    let data_dir = TempDir::new();
    let protocol = GatedProtocol::new(&["wasted", "middle", "last"]);
    let opened = server(data_dir.path(), protocol.clone(), None);
    let session = create(&opened, &Uuid::new_v4().to_string()).await;
    let first = session.submit("r1", "question-1").unwrap();
    protocol.gate.wait_started().await;
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(first.wait().await, json!({"status": "cancelled"}));
    protocol.gate.release.open();
    let turn = turn_id(&changes(data_dir.path(), &session), "r1");

    // 被取消的流在释放前已经丢弃,不会消费脚本;r2 取到第一段正文。
    assert_eq!(
        session.submit("r2", "question-2").unwrap().wait().await,
        json!({"status": "completed", "output": "wasted"})
    );
    let explained_payload = protocol.payload(1);
    let explained = notes(&explained_payload);
    assert_eq!(explained.len(), 1);
    assert_eq!(
        explained[0]["content"],
        format!("停止说明 turnId={turn} code=cancelled stopReceipts=0")
    );

    assert_eq!(
        session.submit("r3", "question-3").unwrap().wait().await,
        json!({"status": "completed", "output": "middle"})
    );
    assert!(notes(&protocol.payload(2)).is_empty());
    opened.close().await;
}

#[tokio::test]
async fn reading_the_next_answer_keeps_sources_past_the_stop_note() {
    let data_dir = TempDir::new();
    let reads = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&reads);
    let authorize: Authorize = Arc::new(move |access: &Value| {
        if access["action"] == "read" && access.get("tool").is_some() {
            seen.lock().unwrap().push(access.clone());
        }
        Decision::Allow
    });
    let gate = Gate::new();
    let protocol = ScriptProtocol::new(&[
        tool_result(&[("echo", "{\"word\":\"held\"}")]),
        tool_result(&[("echo", "{\"word\":\"after-note\"}")]),
        text_result("fresh"),
    ]);
    let opened = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel(true)],
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol: Some(protocol.clone()),
        mcp_sources: Vec::new(),
        registered_tools: vec![echo(holding_execute(Arc::clone(&gate)))],
    })
    .unwrap();
    let session = create(&opened, &Uuid::new_v4().to_string()).await;
    let first = session.submit("r1", "question-1").unwrap();
    gate.wait_started().await;
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    gate.release.open();
    assert_eq!(first.wait().await, json!({"status": "cancelled"}));
    assert_eq!(
        session.submit("r2", "question-2").unwrap().wait().await,
        json!({"status": "completed", "output": "fresh"})
    );

    let saved = changes(data_dir.path(), &session)
        .into_iter()
        .rev()
        .find(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("request:")
                && change["value"]["purpose"] == "answer"
                && change["value"]["owner"]["submissionId"] == "r2"
                && change["value"]["result"]["stop"] == "stop"
        })
        .unwrap();
    let frozen = saved["value"]["messages"].as_array().unwrap();
    assert_eq!(notes(frozen).len(), 1);
    let reference = saved["id"]
        .as_str()
        .unwrap()
        .strip_prefix("request:")
        .unwrap();
    let response = session.response(reference).unwrap();
    assert_eq!(response["text"], "fresh");
    let words: Vec<String> = reads
        .lock()
        .unwrap()
        .iter()
        .filter_map(|access| {
            access["tool"]["arguments"]["word"]
                .as_str()
                .map(str::to_owned)
        })
        .collect();
    assert!(
        words.iter().any(|word| word == "held"),
        "说明前的原调用仍要授权: {words:?}"
    );
    assert!(
        words.iter().any(|word| word == "after-note"),
        "说明后的原调用不能被下标挤掉: {words:?}"
    );
    assert!(
        words
            .iter()
            .all(|word| word == "held" || word == "after-note")
    );
    opened.close().await;
}
