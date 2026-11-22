//! 工具层端到端测试(F5):定义、批次、证据与回执配对。
//!
//! 十六场景对齐 `python/tests/test_tools.py`。自带替身与临时目录,与其他集成
//! 测试二进制互不共享代码。语言差异:`define_tool` 以结构体字面量声明,
//! `execute` 回调返回装箱 future(同步宿主直接返回即同等),`cancel`/`close`
//! 为 async,`recover` 需要 `Arc<Session>`。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use solaris_agent::{
    AgentServer, Authorize, CancelOptions, Channel, Decision, Error, Execute, InteractiveChannel,
    ModelStream, Protocol, Replay, ServerOptions, Session, ToModel, ToolDefinition,
    define_interactive_channel, define_tool,
};
use tokio::sync::Notify;
use uuid::Uuid;

fn echo_schema() -> Value {
    json!({"type": "object", "properties": {"word": {"type": "string"}}, "required": ["word"]})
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

fn secret() -> solaris_agent::ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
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

/// 按脚本次序产出完整 result 事件的协议替身。
struct ScriptProtocol {
    requests: Mutex<Vec<Value>>,
    results: Mutex<VecDeque<Value>>,
}

impl ScriptProtocol {
    fn new(results: &[Value]) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::<Value>::new()),
            results: Mutex::new(results.iter().cloned().collect()),
        })
    }

    fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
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

/// 一次性闩锁:释放后一直保持释放。
#[derive(Default)]
struct Latch {
    open: std::sync::atomic::AtomicBool,
    notify: Notify,
}

impl Latch {
    fn open(&self) {
        self.open.store(true, std::sync::atomic::Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    async fn wait(&self) {
        while !self.open.load(std::sync::atomic::Ordering::SeqCst) {
            self.notify.notified().await;
        }
    }
}

/// 阻塞执行替身:开始即通知,释放后才返回。
#[derive(Default)]
struct Gate {
    started: Latch,
    release: Latch,
}

impl Gate {
    fn execute(self: &Arc<Self>) -> Execute {
        Arc::new({
            let gate = Arc::clone(self);
            move |_context| {
                let gate = Arc::clone(&gate);
                Box::pin(async move {
                    gate.started.open();
                    gate.release.wait().await;
                    Ok(json!({"echo": "late"}))
                })
            }
        })
    }

    async fn wait_started(&self) {
        tokio::time::timeout(Duration::from_secs(1), self.started.wait())
            .await
            .unwrap();
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-tools-{}", Uuid::new_v4()));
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

/// 一次测试装配:持有服务器供测试结束时关闭。
struct Fixture {
    server: AgentServer,
}

fn echo_tool(execute: Execute, to_model: Option<ToModel>) -> ToolDefinition {
    ToolDefinition {
        name: "echo".into(),
        description: "Echo one word.".into(),
        parameters: echo_schema(),
        parse: None,
        execute,
        to_model,
        sources: vec!["notes".into()],
        replay: Replay::Safe,
    }
}

fn plain_execute() -> Execute {
    Arc::new(|context: Value| {
        Box::pin(async move { Ok(json!({"echo": context["arguments"]["word"].clone()})) })
    })
}

fn tool_authorize(accesses: Arc<Mutex<Vec<Value>>>, decision: Decision) -> Authorize {
    Arc::new(move |access: &Value| {
        accesses.lock().unwrap().push(access.clone());
        if access["action"]
            .as_str()
            .is_some_and(|action| matches!(action, "execute" | "read"))
            && access.get("tool").is_some()
        {
            return decision;
        }
        Decision::Allow
    })
}

fn assemble(
    data_dir: &Path,
    results: &[Value],
    tool: Option<ToolDefinition>,
    decision: Decision,
    max_tool_calls: Option<u64>,
    accesses: Arc<Mutex<Vec<Value>>>,
    executed: Arc<Mutex<Vec<Value>>>,
) -> Fixture {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_tool_calls,
        tools: tool.as_ref().map(|_| vec!["echo".to_owned()]),
        ..Default::default()
    })
    .unwrap();
    let options = ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize: tool_authorize(accesses.clone(), decision),
        resolve_credential: secret(),
        protocol: Some(ScriptProtocol::new(results)),
        mcp_sources: Vec::new(),
        registered_tools: tool.into_iter().collect(),
    };
    let _ = (accesses, executed);
    Fixture {
        server: AgentServer::create(options).unwrap(),
    }
}

fn journal_changes(data_dir: &Path, session: &Session) -> Vec<Value> {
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

fn call_records(data_dir: &Path, session: &Session, name: &str) -> Vec<Value> {
    journal_changes(data_dir, session)
        .into_iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("call:")
        })
        .map(|change| change["value"].clone())
        .filter(|value| value["name"] == name)
        .collect()
}

fn tool_messages(session: &Session) -> Vec<Value> {
    session.messages(Default::default()).unwrap()["messages"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|message| message["role"] == "tool")
        .collect()
}

fn payload_messages(messages: &[Value]) -> Vec<&str> {
    messages
        .iter()
        .map(|message| message["role"].as_str().unwrap_or_default())
        .collect()
}

#[tokio::test]
async fn request_carries_the_frozen_tool_schema() {
    let data_dir = TempDir::new();
    let protocol = ScriptProtocol::new(&[text_result("done")]);
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["echo".into()]),
        ..Default::default()
    })
    .unwrap();
    let options = ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![Channel::Interactive(channel)],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: secret(),
        protocol: Some(protocol.clone()),
        mcp_sources: Vec::new(),
        registered_tools: vec![echo_tool(plain_execute(), None)],
    };
    let server = AgentServer::create(options).unwrap();
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    session.submit("r1", "q").unwrap().wait().await;

    let specs = protocol.requests.lock().unwrap()[0]["payload"]["tools"].clone();
    let names: Vec<&str> = specs
        .as_array()
        .unwrap()
        .iter()
        .map(|spec| spec["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["echo", "read_artifact"]);
    assert_eq!(specs[0]["parameters"], echo_schema());
    assert_eq!(specs[0]["description"], "Echo one word.");
    server.close().await;
}

#[tokio::test]
async fn success_chain_from_call_record_to_next_payload() {
    let executed = Arc::new(Mutex::new(Vec::<Value>::new()));
    let records = executed.clone();
    let execute: Execute = Arc::new(move |context: Value| {
        records.lock().unwrap().push(context.clone());
        Box::pin(async move { Ok(json!({"echo": context["arguments"]["word"].clone()})) })
    });
    let data_dir = TempDir::new();
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let protocol = ScriptProtocol::new(&[
        tool_result(&[("echo", r#"{"word": "hi"}"#)]),
        text_result("done"),
    ]);
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["echo".into()]),
        ..Default::default()
    })
    .unwrap();
    let options = ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize: tool_authorize(accesses, Decision::Allow),
        resolve_credential: secret(),
        protocol: Some(protocol.clone()),
        mcp_sources: Vec::new(),
        registered_tools: vec![echo_tool(execute, None)],
    };
    let server = AgentServer::create(options).unwrap();
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "question").unwrap().wait().await;
    assert_eq!(view, json!({"status": "completed", "output": "done"}));

    let records = call_records(data_dir.path(), &session, "echo");
    // echo 声明 replay: safe —— 派发前不登记,进入 execute 的那一刻写下这次派发的
    // 事实,终态与回执再在同一批里覆盖同一个调用。
    assert_eq!(
        records
            .iter()
            .map(|record| record["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["running", "succeeded"]
    );
    assert_eq!(records[0]["prepared"], json!({"word": "hi"}));
    let terminal = records.last().unwrap();
    assert_eq!(terminal["rawArguments"], json!(r#"{"word": "hi"}"#));
    assert_eq!(terminal["prepared"], json!({"word": "hi"}));
    assert_eq!(terminal["evidence"], json!({"value": {"echo": "hi"}}));

    let contexts = executed.lock().unwrap().clone();
    assert_eq!(contexts[0]["name"], "echo");
    assert_eq!(contexts[0]["arguments"], json!({"word": "hi"}));
    assert_eq!(contexts[0]["channel"], "chat");
    assert!(
        contexts[0]["callRef"]
            .as_str()
            .is_some_and(|reference| reference.len() == 36)
    );

    let receipt = &tool_messages(&session)[0];
    assert_eq!(receipt["isError"], false);
    assert_eq!(receipt["callId"], "call_0");
    assert_eq!(receipt["name"], "echo");
    assert!(receipt["content"].as_str().unwrap().contains("\"echo\""));

    let messages = protocol.payload(1);
    let roles: Vec<&str> = messages
        .iter()
        .map(|message| message["role"].as_str().unwrap())
        .collect();
    assert_eq!(roles, ["system", "user", "assistant", "tool"]);
    let wire_call = &messages[2]["toolCalls"][0];
    assert_eq!(wire_call["id"], "call_0");
    assert_eq!(wire_call["name"], "echo");
    assert_eq!(wire_call["arguments"], r#"{"word": "hi"}"#);
    assert_eq!(messages[3]["callId"], "call_0");
    assert_eq!(messages[3]["content"], receipt["content"]);
    let session_id = session.session_id().to_owned();

    // 跨进程重开:call 记录与消息回放通过校验,历史不变。
    server.close().await;
    let reopened_options = ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![
            define_interactive_channel(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Chat briefly.".into(),
                tools: Some(vec!["echo".into()]),
                ..Default::default()
            })
            .unwrap()
            .into(),
        ],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: secret(),
        protocol: Some(ScriptProtocol::new(&[])),
        mcp_sources: Vec::new(),
        registered_tools: vec![echo_tool(plain_execute(), None)],
    };
    let reopened = AgentServer::create(reopened_options).unwrap();
    let restored = reopened
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(restored.view().unwrap()["status"], "completed");
    assert_eq!(
        restored.messages(Default::default()).unwrap(),
        session.messages(Default::default()).unwrap()
    );
    reopened.close().await;
}

#[tokio::test]
async fn denied_tool_stays_not_executed_with_zero_external_calls() {
    let data_dir = TempDir::new();
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let executed = Arc::new(Mutex::new(Vec::<Value>::new()));
    let fixture = assemble(
        data_dir.path(),
        &[
            tool_result(&[("echo", r#"{"word": "hi"}"#)]),
            text_result("done"),
        ],
        Some(echo_tool(plain_execute(), None)),
        Decision::Deny,
        None,
        accesses.clone(),
        executed.clone(),
    );
    let session = fixture
        .server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "question").unwrap().wait().await;
    assert_eq!(view, json!({"status": "completed", "output": "done"}));
    assert!(executed.lock().unwrap().is_empty(), "拒绝的工具零外部调用");

    let terminal = call_records(data_dir.path(), &session, "echo")
        .pop()
        .unwrap();
    assert_eq!(
        (
            terminal["status"].as_str(),
            terminal["error"]["code"].as_str()
        ),
        (Some("not-executed"), Some("forbidden"))
    );
    let receipt = &tool_messages(&session)[0];
    assert_eq!(receipt["isError"], true);
    assert_eq!(receipt["content"], "Tool error: forbidden.");
    let tool_accesses: Vec<Value> = accesses
        .lock()
        .unwrap()
        .iter()
        .filter(|access| access.get("tool").is_some())
        .cloned()
        .collect();
    // 授权看到的是 parse/schema 后的 prepared 值:授权的就是执行的。
    assert_eq!(
        tool_accesses[0]["tool"],
        json!({"name": "echo", "arguments": {"word": "hi"}})
    );
    assert_eq!(tool_accesses[0]["sources"], json!(["notes"]));
    fixture.server.close().await;
}

#[tokio::test]
async fn unknown_authorization_blocks_the_whole_turn() {
    let data_dir = TempDir::new();
    let protocol = ScriptProtocol::new(&[tool_result(&[("echo", r#"{"word": "hi"}"#)])]);
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["echo".into()]),
        ..Default::default()
    })
    .unwrap();
    let options = ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize: tool_authorize(Arc::new(Mutex::new(Vec::<Value>::new())), Decision::Unknown),
        resolve_credential: secret(),
        protocol: Some(protocol.clone()),
        mcp_sources: Vec::new(),
        registered_tools: vec![echo_tool(plain_execute(), None)],
    };
    let server = AgentServer::create(options).unwrap();
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "q").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    assert_eq!(protocol.calls(), 1);
    // 授权不明与拒绝同形:调用以 not-executed 闭合,回执同批配对。
    let terminal = call_records(data_dir.path(), &session, "echo")
        .pop()
        .unwrap();
    assert_eq!(
        (
            terminal["status"].as_str(),
            terminal["error"]["code"].as_str()
        ),
        (Some("not-executed"), Some("authorization-unavailable"))
    );

    // 模型的 toolCalls 事实已入史;回执已在阻塞批配对,取消不重复改写。
    let page = session.messages(Default::default()).unwrap();
    assert_eq!(
        payload_messages(&page["messages"].as_array().cloned().unwrap_or_default()),
        ["user", "assistant", "tool"]
    );
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    let terminal = call_records(data_dir.path(), &session, "echo")
        .pop()
        .unwrap();
    assert_eq!(
        (
            terminal["status"].as_str(),
            terminal["error"]["code"].as_str()
        ),
        (Some("not-executed"), Some("authorization-unavailable"))
    );
    let page = session.messages(Default::default()).unwrap();
    assert_eq!(
        payload_messages(&page["messages"].as_array().cloned().unwrap_or_default()),
        ["user", "assistant", "tool"]
    );
    server.close().await;
}

#[tokio::test]
async fn end_mixed_with_other_calls_rejects_the_whole_batch() {
    let data_dir = TempDir::new();
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let executed = Arc::new(Mutex::new(Vec::<Value>::new()));
    let fixture = assemble(
        data_dir.path(),
        &[
            tool_result(&[
                ("echo", r#"{"word": "hi"}"#),
                ("end", r#"{"answer": "final"}"#),
            ]),
            text_result("done"),
        ],
        Some(echo_tool(plain_execute(), None)),
        Decision::Allow,
        None,
        accesses,
        executed.clone(),
    );
    let session = fixture
        .server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "question").unwrap().wait().await;
    assert_eq!(view, json!({"status": "completed", "output": "done"}));
    let end = call_records(data_dir.path(), &session, "end")
        .pop()
        .unwrap();
    assert_eq!(
        (end["status"].as_str(), end["error"]["code"].as_str()),
        (Some("not-executed"), Some("tool-not-allowed"))
    );
    let echo = call_records(data_dir.path(), &session, "echo")
        .pop()
        .unwrap();
    assert_eq!(echo["status"], "succeeded");
    let receipts = tool_messages(&session);
    assert!(receipts.iter().any(|receipt| {
        receipt["name"] == "end"
            && receipt["isError"] == true
            && receipt["content"]
                .as_str()
                .is_some_and(|content| content.contains("tool-not-allowed"))
    }));
    fixture.server.close().await;
}

#[tokio::test]
async fn standalone_end_is_rejected_and_plain_text_completes() {
    let data_dir = TempDir::new();
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let executed = Arc::new(Mutex::new(Vec::<Value>::new()));
    let fixture = assemble(
        data_dir.path(),
        &[
            tool_result(&[("end", r#"{"answer": "final"}"#)]),
            text_result("done"),
        ],
        Some(echo_tool(plain_execute(), None)),
        Decision::Allow,
        None,
        accesses,
        executed,
    );
    let session = fixture
        .server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "question").unwrap().wait().await;
    assert_eq!(view, json!({"status": "completed", "output": "done"}));
    let terminal = call_records(data_dir.path(), &session, "end")
        .pop()
        .unwrap();
    assert_eq!(terminal["status"], "not-executed");
    assert_eq!(terminal["error"]["code"], "tool-not-allowed");
    assert_ne!(terminal.get("prepared"), Some(&json!({"answer": "final"})));
    let receipt = &tool_messages(&session)[0];
    assert_eq!(receipt["isError"], true);
    assert_eq!(receipt["name"], "end");
    let page = session.messages(Default::default()).unwrap();
    assert_eq!(
        payload_messages(&page["messages"].as_array().cloned().unwrap_or_default()),
        ["user", "assistant", "tool", "assistant"]
    );
    fixture.server.close().await;
}

#[tokio::test]
async fn oversized_evidence_becomes_a_readable_artifact() {
    let blob = "x".repeat(9000);
    let value = json!({"blob": blob});
    let serialized = serde_json::to_vec(&value).unwrap();
    let reference = format!("{:x}", Sha256::digest(&serialized));
    let read_arguments = json!({"artifactRef": reference, "offset": 0, "limit": 4}).to_string();

    let data_dir = TempDir::new();
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let executed = Arc::new(Mutex::new(Vec::<Value>::new()));
    let blob_execute: Execute = Arc::new(move |_context| {
        let value = value.clone();
        Box::pin(async move { Ok(value.clone()) })
    });
    let fixture = assemble(
        data_dir.path(),
        &[
            tool_result(&[("echo", r#"{"word": "hi"}"#)]),
            tool_result(&[("read_artifact", &read_arguments)]),
            text_result("done"),
        ],
        Some(echo_tool(blob_execute, None)),
        Decision::Allow,
        None,
        accesses.clone(),
        executed,
    );
    let session = fixture
        .server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "question").unwrap().wait().await;
    assert_eq!(view, json!({"status": "completed", "output": "done"}));

    let terminal = call_records(data_dir.path(), &session, "echo")
        .pop()
        .unwrap();
    assert_eq!(
        terminal["evidence"],
        json!({"artifactRef": reference, "bytes": serialized.len()})
    );
    let artifact = data_dir
        .path()
        .join("chat")
        .join(format!("{}.artifacts", session.session_id()))
        .join(format!("{reference}.json"));
    assert_eq!(std::fs::read(&artifact).unwrap(), serialized);

    let receipt = &tool_messages(&session)[0];
    let content = receipt["content"].as_str().unwrap();
    assert!(content.len() <= 8192);
    assert!(content.contains("\n[truncated model text; source=evidence]\n"));
    assert!(!content.contains("[truncated; artifactRef="));
    assert_eq!(terminal["continuation"]["kind"], "evidence");
    assert_eq!(terminal["continuation"]["digest"], reference);

    let read_terminal = call_records(data_dir.path(), &session, "read_artifact")
        .pop()
        .unwrap();
    assert_eq!(read_terminal["status"], "succeeded");
    assert_eq!(read_terminal["producerCallRef"], terminal["callRef"]);
    assert!(read_terminal.get("continuation").is_none());
    assert_eq!(
        read_terminal["evidence"]["value"],
        json!({"artifactRef": reference, "text": "{\"bl", "nextOffset": 4, "done": false})
    );
    let read_receipt = &tool_messages(&session)[1];
    let read_content = read_receipt["content"].as_str().unwrap();
    assert!(read_content.len() <= 8192);
    assert_eq!(
        serde_json::from_str::<Value>(read_content).unwrap(),
        read_terminal["evidence"]["value"]
    );
    let accesses = accesses.lock().unwrap().clone();
    let index = accesses
        .iter()
        .position(|access| access["action"] == "read" && access["tool"]["name"] == "read_artifact")
        .expect("read_artifact 操作问询");
    let read_accesses: Vec<Value> = accesses
        .iter()
        .filter(|access| access["action"] == "read" && access["tool"]["name"] == "read_artifact")
        .cloned()
        .collect();
    assert!(!read_accesses.is_empty());
    assert_eq!(read_accesses[0]["tool"]["name"], "read_artifact");
    let producer = &accesses[index + 1];
    assert_eq!(producer["tool"]["name"], "echo");
    assert_eq!(producer["tool"]["arguments"], json!({"word": "hi"}));
    assert_eq!(producer["sources"], json!(["notes"]));
    fixture.server.close().await;
}

#[tokio::test]
async fn tool_budget_exceeded_fails_the_turn() {
    let data_dir = TempDir::new();
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let executed = Arc::new(Mutex::new(Vec::<Value>::new()));
    let fixture = assemble(
        data_dir.path(),
        &[
            tool_result(&[("echo", r#"{"word": "a"}"#)]),
            tool_result(&[("echo", r#"{"word": "b"}"#)]),
        ],
        Some(echo_tool(plain_execute(), None)),
        Decision::Allow,
        Some(1),
        accesses,
        executed,
    );
    let session = fixture
        .server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "question").unwrap().wait().await;
    assert_eq!(view, json!({"status": "failed", "code": "tool-limit"}));
    // 超额批在写入任何调用记录之前就被拒绝:盘上只剩第一批的派发事实与终态。
    let records = call_records(data_dir.path(), &session, "echo");
    assert_eq!(
        records
            .iter()
            .map(|record| record["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["running", "succeeded"]
    );
    fixture.server.close().await;
}

#[tokio::test]
async fn invalid_arguments_fail_the_call_without_dispatch() {
    let data_dir = TempDir::new();
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let executed = Arc::new(Mutex::new(Vec::<Value>::new()));
    let fixture = assemble(
        data_dir.path(),
        &[
            tool_result(&[("echo", r#"{"word": 5}"#)]),
            text_result("done"),
        ],
        Some(echo_tool(plain_execute(), None)),
        Decision::Allow,
        None,
        accesses,
        executed.clone(),
    );
    let session = fixture
        .server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "question").unwrap().wait().await;
    assert_eq!(view, json!({"status": "completed", "output": "done"}));
    assert!(executed.lock().unwrap().is_empty(), "参数校验失败不派发");
    let terminal = call_records(data_dir.path(), &session, "echo")
        .pop()
        .unwrap();
    assert_eq!(
        (
            terminal["status"].as_str(),
            terminal["error"]["code"].as_str()
        ),
        (Some("failed"), Some("invalid-arguments"))
    );
    assert_eq!(tool_messages(&session)[0]["isError"], true);
    fixture.server.close().await;
}

#[tokio::test]
async fn to_model_projection_shapes_the_model_view_only() {
    let to_model: ToModel = Arc::new(|value: &Value| {
        Ok(format!(
            "seen:{}",
            value["echo"].as_str().unwrap_or_default()
        ))
    });
    let data_dir = TempDir::new();
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let executed = Arc::new(Mutex::new(Vec::<Value>::new()));
    let fixture = assemble(
        data_dir.path(),
        &[
            tool_result(&[("echo", r#"{"word": "hi"}"#)]),
            text_result("done"),
        ],
        Some(echo_tool(plain_execute(), Some(to_model))),
        Decision::Allow,
        None,
        accesses,
        executed,
    );
    let session = fixture
        .server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "question").unwrap().wait().await;
    assert_eq!(view, json!({"status": "completed", "output": "done"}));
    let receipt = &tool_messages(&session)[0];
    assert_eq!(receipt["content"], "seen:hi");
    let terminal = call_records(data_dir.path(), &session, "echo")
        .pop()
        .unwrap();
    assert_eq!(
        terminal["evidence"],
        json!({"value": {"echo": "hi"}}),
        "投影不改证据"
    );
    fixture.server.close().await;
}

#[tokio::test]
async fn cancel_mid_batch_closes_the_call_and_keeps_pairing() {
    let data_dir = TempDir::new();
    let gate = Arc::new(Gate::default());
    let tool = ToolDefinition {
        name: "echo".into(),
        description: "Echo one word.".into(),
        parameters: echo_schema(),
        parse: None,
        execute: gate.execute(),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    };
    let protocol = ScriptProtocol::new(&[
        tool_result(&[("echo", r#"{"word": "hi"}"#)]),
        text_result("later"),
    ]);
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["echo".into()]),
        ..Default::default()
    })
    .unwrap();
    let options = ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: secret(),
        protocol: Some(protocol.clone()),
        mcp_sources: Vec::new(),
        registered_tools: vec![tool],
    };
    let server = AgentServer::create(options).unwrap();
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let first = session.submit("r1", "q").unwrap();
    gate.wait_started().await;
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(first.wait().await, json!({"status": "cancelled"}));

    let terminal = call_records(data_dir.path(), &session, "echo")
        .pop()
        .unwrap();
    assert_eq!(
        (
            terminal["status"].as_str(),
            terminal["error"]["code"].as_str()
        ),
        (Some("failed"), Some("cancelled"))
    );
    let receipts = tool_messages(&session);
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0]["isError"], true);
    assert_eq!(receipts[0]["callId"], "call_0");

    let second = session.submit("r2", "again").unwrap();
    assert_eq!(
        second.wait().await,
        json!({"status": "completed", "output": "later"})
    );
    let messages = protocol.payload(1);
    let roles: Vec<&str> = messages
        .iter()
        .map(|message| message["role"].as_str().unwrap())
        .collect();
    assert_eq!(
        roles,
        ["system", "user", "assistant", "tool", "system", "user"]
    );
    assert!(
        messages[4]["content"]
            .as_str()
            .unwrap()
            .contains("停止说明")
    );
    assert_eq!(messages[3]["callId"], "call_0");
    server.close().await;
}

#[tokio::test]
async fn restart_mid_batch_recovers_with_paired_receipts() {
    let data_dir = TempDir::new();
    let gate = Arc::new(Gate::default());
    let tool = ToolDefinition {
        name: "echo".into(),
        description: "Echo one word.".into(),
        parameters: echo_schema(),
        parse: None,
        execute: gate.execute(),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    };
    let server = {
        let protocol = ScriptProtocol::new(&[tool_result(&[("echo", r#"{"word": "hi"}"#)])]);
        let channel = define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Chat briefly.".into(),
            tools: Some(vec!["echo".into()]),
            ..Default::default()
        })
        .unwrap();
        let options = ServerOptions {
            data_dir: data_dir.path().to_path_buf(),
            channels: vec![channel.into()],
            providers: vec![provider()],
            authorize: Arc::new(|_access: &Value| Decision::Allow),
            resolve_credential: secret(),
            protocol: Some(protocol),
            mcp_sources: Vec::new(),
            registered_tools: vec![tool.clone()],
        };
        AgentServer::create(options).unwrap()
    };
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let session_id = session.session_id().to_owned();
    let _first = session.submit("r1", "q").unwrap();
    gate.wait_started().await;
    server.close().await;

    let reopened = {
        let protocol = ScriptProtocol::new(&[text_result("fresh")]);
        let channel = define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Chat briefly.".into(),
            tools: Some(vec!["echo".into()]),
            ..Default::default()
        })
        .unwrap();
        let options = ServerOptions {
            data_dir: data_dir.path().to_path_buf(),
            channels: vec![channel.into()],
            providers: vec![provider()],
            authorize: Arc::new(|_access: &Value| Decision::Allow),
            resolve_credential: secret(),
            protocol: Some(protocol),
            mcp_sources: Vec::new(),
            registered_tools: vec![tool],
        };
        AgentServer::create(options).unwrap()
    };
    let restored = reopened
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert!(restored.recover().unwrap());

    let replayed = restored.submit("r1", "q").unwrap();
    assert_eq!(
        replayed.wait().await,
        json!({"status": "failed", "code": "result-unknown"})
    );
    let terminal = call_records(data_dir.path(), &restored, "echo")
        .pop()
        .unwrap();
    assert_eq!(
        (
            terminal["status"].as_str(),
            terminal["error"]["code"].as_str()
        ),
        (Some("failed"), Some("result-unknown"))
    );

    let second = restored.submit("r2", "again").unwrap();
    assert_eq!(
        second.wait().await,
        json!({"status": "completed", "output": "fresh"})
    );
    let page = restored.messages(Default::default()).unwrap();
    assert_eq!(
        payload_messages(&page["messages"].as_array().cloned().unwrap_or_default()),
        ["user", "assistant", "tool", "user", "assistant"]
    );
    reopened.close().await;
}

#[tokio::test]
async fn unregistered_tool_name_is_rejected_without_dispatch() {
    let data_dir = TempDir::new();
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let executed = Arc::new(Mutex::new(Vec::<Value>::new()));
    let fixture = assemble(
        data_dir.path(),
        &[tool_result(&[("nope", "{}")]), text_result("done")],
        Some(echo_tool(plain_execute(), None)),
        Decision::Allow,
        None,
        accesses,
        executed.clone(),
    );
    let session = fixture
        .server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "question").unwrap().wait().await;
    assert_eq!(view, json!({"status": "completed", "output": "done"}));
    assert!(executed.lock().unwrap().is_empty());
    let records: Vec<Value> = journal_changes(data_dir.path(), &session)
        .into_iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("call:")
        })
        .map(|change| change["value"].clone())
        .collect();
    let terminal = records.last().unwrap();
    assert_eq!(
        (
            terminal["status"].as_str(),
            terminal["error"]["code"].as_str()
        ),
        (Some("not-executed"), Some("tool-not-allowed"))
    );
    assert_eq!(terminal["rawArguments"], "{}");
    fixture.server.close().await;
}

#[tokio::test]
async fn channel_without_tools_rejects_model_tool_calls() {
    let data_dir = TempDir::new();
    let protocol = ScriptProtocol::new(&[tool_result(&[("echo", "{}")])]);
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        ..Default::default()
    })
    .unwrap();
    let options = ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: secret(),
        protocol: Some(protocol.clone()),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    };
    let server = AgentServer::create(options).unwrap();
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "q").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "failed", "code": "unexpected-tool-call"})
    );
    assert!(
        protocol.requests.lock().unwrap()[0]["payload"]
            .get("tools")
            .is_none()
    );
    server.close().await;
}

#[test]
fn tool_declaration_validation() {
    let tool = |name: &str, parameters: Value| echo_tool_with(name, parameters);
    assert_eq!(
        define_tool(tool("end", json!({"type": "object"})))
            .unwrap_err()
            .code,
        "reserved-tool-name"
    );
    assert_eq!(
        define_tool(tool("read_artifact", json!({"type": "object"})))
            .unwrap_err()
            .code,
        "reserved-tool-name"
    );
    assert_eq!(
        define_tool(tool("bad tool", json!({"type": "object"})))
            .unwrap_err()
            .code,
        "invalid-tool"
    );
    assert_eq!(
        define_tool(tool("ok", json!({"type": "string"})))
            .unwrap_err()
            .code,
        "invalid-tool"
    );
}

fn echo_tool_with(name: &str, parameters: Value) -> ToolDefinition {
    ToolDefinition {
        name: name.into(),
        description: "Echo.".into(),
        parameters,
        parse: None,
        execute: plain_execute(),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    }
}

#[test]
fn channel_and_server_tool_assembly_validation() {
    let tool = echo_tool(plain_execute(), None);
    let channel = |tools: Option<Vec<String>>| {
        define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Chat briefly.".into(),
            tools,
            ..Default::default()
        })
        .unwrap()
    };
    let options = |registered: Vec<ToolDefinition>, tools: Option<Vec<String>>| ServerOptions {
        data_dir: std::env::temp_dir().join(format!("solaris-tools-{}", Uuid::new_v4())),
        channels: vec![channel(tools).into()],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: secret(),
        protocol: None,
        mcp_sources: Vec::new(),
        registered_tools: registered,
    };
    let declared = options(vec![tool.clone()], Some(vec!["echo".into()]));
    assert!(AgentServer::create(declared).is_ok(), "已注册名可装配");

    let unknown = options(Vec::new(), Some(vec!["echo".into()]));
    assert_eq!(
        AgentServer::create(unknown).err().unwrap().code,
        "invalid-channel"
    );

    let duplicated = options(vec![tool.clone(), tool], Some(vec!["echo".into()]));
    assert_eq!(
        AgentServer::create(duplicated).err().unwrap().code,
        "invalid-tool"
    );
}
