//! 工具失败的结构化 details 沿原 call、回执与 tool_facts 保存。
//!
//! 对齐 `python/tests/test_tool_error_details.py`。details 只含约束词汇，
//! 不回显参数、结果正文或凭证。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use solaris_agent::{
    ActivityQuery, AgentServer, Authorize, Decision, Delegation, Error, Execute,
    InteractiveChannel, ModelStream, Protocol, ServerOptions, Session, ToolDefinition,
    ToolFactsQuery, WorkflowConfiguration, define_delegation, define_interactive_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const SECRET: &str = "sekret-value";
const MATERIAL: &str = "private-material-body";
const PARENT_MARKER: &str = "Chat briefly.";
const CHILD_MARKER: &str = "Probe deeply.";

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

fn last_created_id(request: &Value) -> String {
    let mut found = None;
    for message in request["payload"]["messages"].as_array().unwrap() {
        if message["role"] == "tool" {
            let content: Value =
                serde_json::from_str(message["content"].as_str().unwrap_or_default())
                    .unwrap_or(Value::Null);
            if content["conversationId"].is_string() {
                found = content["conversationId"].as_str().map(str::to_owned);
            }
        }
    }
    found.expect("create receipt")
}

fn create_call(key: &str, target: &str, material: &str) -> Value {
    tool_result(&[(
        "conversation_create",
        &json!({"key": key, "target": target, "material": material}).to_string(),
    )])
}

struct ScriptProtocol {
    requests: Mutex<Vec<Value>>,
    results: Mutex<VecDeque<Value>>,
}

impl ScriptProtocol {
    fn new(results: &[Value]) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            results: Mutex::new(results.to_vec().into()),
        })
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

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-tool-details-{}", Uuid::new_v4()));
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

fn echo_tool(execute: Execute) -> ToolDefinition {
    ToolDefinition {
        name: "echo".into(),
        description: "Echo one word.".into(),
        parameters: echo_schema(),
        parse: None,
        execute,
        to_model: None,
        sources: vec!["notes".into()],
        replay: solaris_agent::Replay::Safe,
    }
}

fn plain_execute() -> Execute {
    Arc::new(|context: Value| {
        Box::pin(async move { Ok(json!({"echo": context["arguments"]["word"].clone()})) })
    })
}

fn open_server(
    data_dir: &Path,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
    tool: Option<ToolDefinition>,
    max_concurrent_tools: Option<u64>,
    delegation: Option<Delegation>,
) -> AgentServer {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_MARKER.into(),
        tools: tool.as_ref().map(|_| vec!["echo".to_owned()]),
        max_concurrent_tools,
        delegation,
        ..Default::default()
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: tool.into_iter().collect(),
    })
    .unwrap()
}

fn allow() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

fn delegation(max_generation: u64, max_children: u64) -> Delegation {
    define_delegation(Delegation {
        max_generation,
        max_children,
        targets: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: CHILD_MARKER.into(),
            end: Some(json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})),
            ..Default::default()
        }],
    })
    .unwrap()
}

fn journal_changes(data_dir: &Path, session_id: &str) -> Vec<Value> {
    let path = data_dir.join("chat").join(format!("{session_id}.jsonl"));
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .flat_map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            row["changes"].as_array().cloned().unwrap_or_default()
        })
        .collect()
}

fn calls(data_dir: &Path, session_id: &str, name: &str) -> Vec<Value> {
    let mut latest: Vec<(String, Value)> = Vec::new();
    for change in journal_changes(data_dir, session_id) {
        let id = change["id"].as_str().unwrap_or_default();
        if !id.starts_with("call:") {
            continue;
        }
        latest.retain(|(existing, _)| existing != id);
        latest.push((id.to_owned(), change["value"].clone()));
    }
    latest
        .into_iter()
        .map(|(_, value)| value)
        .filter(|value| value["name"] == name)
        .collect()
}

fn failed_code(data_dir: &Path, session_id: &str, code: &str) -> Value {
    journal_changes(data_dir, session_id)
        .into_iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("call:")
        })
        .map(|change| change["value"].clone())
        .filter(|value| value["error"]["code"] == code)
        .next_back()
        .unwrap_or_else(|| panic!("missing call {code}"))
}

fn journal_receipt(data_dir: &Path, session_id: &str, call_ref: &str) -> Value {
    journal_changes(data_dir, session_id)
        .into_iter()
        .map(|change| change["value"].clone())
        .filter(|value| value["role"] == "tool" && value["callRef"] == call_ref)
        .next_back()
        .unwrap_or_else(|| panic!("missing receipt {call_ref}"))
}

fn receipt(session: &Session, call_ref: &str) -> Value {
    session.messages(Default::default()).unwrap()["messages"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .find(|message| message["role"] == "tool" && message["callRef"] == call_ref)
        .unwrap_or_else(|| panic!("missing receipt {call_ref}"))
}

fn parsed_error(content: &str) -> Value {
    serde_json::from_str::<Value>(content).unwrap()["error"].clone()
}

fn conversation_id(session: &Session, generation: u64) -> String {
    session.activity(ActivityQuery::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["generation"].as_u64() == Some(generation))
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn facts(session: &Session) -> Vec<Value> {
    let cid = conversation_id(session, 0);
    session
        .tool_facts(ToolFactsQuery {
            request_id: "r1",
            conversation_id: Some(&cid),
            ..Default::default()
        })
        .unwrap()["items"]
        .as_array()
        .cloned()
        .unwrap_or_default()
}

fn ref_for(value: &Value) -> String {
    format!("{:x}", Sha256::digest(serde_json::to_vec(value).unwrap()))
}

fn running_read_artifact(data_dir: &Path, session_id: &str) -> bool {
    let mut running = false;
    for change in journal_changes(data_dir, session_id) {
        if !change["id"]
            .as_str()
            .unwrap_or_default()
            .starts_with("call:")
        {
            continue;
        }
        let value = &change["value"];
        if value["name"] == "read_artifact" {
            running = value["status"] == "running";
        }
    }
    running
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

enum Builder {
    Fixed(Value),
    Built(Arc<dyn Fn(&Value) -> Value + Send + Sync>),
}

fn plain(result: Value) -> Item {
    Item {
        gate: None,
        result: Builder::Fixed(result),
    }
}

fn built(build: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Item {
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

struct Item {
    gate: Option<Arc<Latch>>,
    result: Builder,
}

struct Lane {
    items: Mutex<VecDeque<Item>>,
    requests: Mutex<Vec<Value>>,
}

impl Lane {
    fn new(items: Vec<Item>) -> Arc<Self> {
        Arc::new(Self {
            items: Mutex::new(items.into()),
            requests: Mutex::new(Vec::new()),
        })
    }
}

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
            .unwrap_or_default()
            .to_owned();
        for (key, lane) in &self.lanes {
            if !marker.contains(key) {
                continue;
            }
            lane.requests.lock().unwrap().push(request.clone());
            let item = lane
                .items
                .lock()
                .unwrap()
                .pop_front()
                .expect("lane exhausted");
            return Ok(Box::pin(futures_util::stream::once(async move {
                if let Some(gate) = &item.gate {
                    gate.wait().await;
                }
                let result = match &item.result {
                    Builder::Fixed(result) => result.clone(),
                    Builder::Built(build) => build(&request),
                };
                Ok(result)
            })));
        }
        Err(Error::new("unknown-lane", 500))
    }
}

#[tokio::test]
async fn argument_failures_name_the_field_and_use_a_json_receipt() {
    let directory = TempDir::new();
    let protocol = ScriptProtocol::new(&[
        tool_result(&[("echo", &json!({"word": 1, "token": SECRET}).to_string())]),
        tool_result(&[("echo", "{}")]),
        text_result("done"),
    ]);
    let server = open_server(
        directory.path(),
        protocol.clone(),
        allow(),
        Some(echo_tool(plain_execute())),
        None,
        None,
    );
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "q").unwrap().wait().await,
        json!({"status": "completed", "output": "done"})
    );
    let calls = calls(directory.path(), session.session_id(), "echo");
    assert_eq!(calls.len(), 2);
    for call in &calls {
        assert_eq!(call["status"], "failed");
        assert_eq!(
            call["error"]["details"],
            json!({"constraint": "arguments", "field": "$.word", "expected": "string"})
        );
        assert_eq!(call["error"]["message"], "Tool error: invalid-arguments.");
        let body = &receipt(&session, call["callRef"].as_str().unwrap())["content"];
        assert_eq!(parsed_error(body.as_str().unwrap()), call["error"]);
        assert!(!body.as_str().unwrap().contains(SECRET));
    }
    let echoed = &protocol.requests.lock().unwrap()[1]["payload"]["messages"];
    let echoed = echoed.as_array().unwrap().last().unwrap();
    assert_eq!(
        echoed["content"],
        receipt(&session, calls[0]["callRef"].as_str().unwrap())["content"]
    );
    assert_eq!(
        facts(&session)
            .iter()
            .map(|item| item["details"].clone())
            .collect::<Vec<_>>(),
        calls
            .iter()
            .map(|call| call["error"]["details"].clone())
            .collect::<Vec<_>>()
    );
    server.close().await;
}

#[tokio::test]
async fn source_read_denial_records_material_read_without_the_body() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let reference = ref_for(&json!({"echo": SECRET}));
    let data_dir = directory.path().to_path_buf();
    let session_for_auth = session_id.clone();
    let authorize: Authorize = Arc::new(move |access: &Value| {
        if running_read_artifact(&data_dir, &session_for_auth)
            && access["action"] == "read"
            && access["tool"]["name"] == "echo"
        {
            return Decision::Deny;
        }
        Decision::Allow
    });
    let server = open_server(
        directory.path(),
        ScriptProtocol::new(&[
            tool_result(&[("echo", &json!({"word": SECRET}).to_string())]),
            tool_result(&[(
                "read_artifact",
                &json!({"artifactRef": reference, "offset": 0, "limit": 8}).to_string(),
            )]),
            text_result("done"),
        ]),
        authorize,
        Some(echo_tool(plain_execute())),
        None,
        None,
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "q").unwrap().wait().await,
        json!({"status": "completed", "output": "done"})
    );
    let producer = calls(directory.path(), &session_id, "echo").pop().unwrap();
    let denied = calls(directory.path(), &session_id, "read_artifact")
        .pop()
        .unwrap();
    assert_eq!(denied["status"], "not-executed");
    assert_eq!(denied["error"]["code"], "forbidden");
    assert_eq!(
        denied["error"]["details"],
        json!({
            "constraint": "material-read",
            "sourceTool": "echo",
            "sourceCallRef": producer["callRef"],
            "conversationId": conversation_id(&session, 0),
        })
    );
    let rendered = denied["error"]["details"].to_string();
    assert!(!rendered.contains(SECRET));
    assert!(!rendered.contains(&reference));
    let body = receipt(&session, denied["callRef"].as_str().unwrap())["content"].clone();
    assert_eq!(
        parsed_error(body.as_str().unwrap())["details"],
        denied["error"]["details"]
    );
    let fact = facts(&session)
        .into_iter()
        .find(|item| item["callRef"] == denied["callRef"])
        .unwrap();
    assert_eq!(fact["details"], denied["error"]["details"]);
    server.close().await;
}

#[tokio::test]
async fn failure_without_details_keeps_the_legacy_receipt() {
    let directory = TempDir::new();
    let execute: Execute =
        Arc::new(|_context| Box::pin(async { Err(Error::new("tool-failed", 500)) }));
    let server = open_server(
        directory.path(),
        ScriptProtocol::new(&[
            tool_result(&[("echo", r#"{"word": "hi"}"#)]),
            text_result("done"),
        ]),
        allow(),
        Some(echo_tool(execute)),
        None,
        None,
    );
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "q").unwrap().wait().await,
        json!({"status": "completed", "output": "done"})
    );
    let call = calls(directory.path(), session.session_id(), "echo")
        .pop()
        .unwrap();
    assert_eq!(
        call["error"],
        json!({"code": "tool-failed", "message": "Tool error: tool-failed."})
    );
    assert!(call["error"].get("details").is_none());
    assert_eq!(
        receipt(&session, call["callRef"].as_str().unwrap())["content"],
        "Tool error: tool-failed."
    );
    let fact = &facts(&session)[0];
    assert_eq!(fact["code"], "tool-failed");
    assert!(fact.get("details").is_none());
    assert!(!fact.to_string().contains(SECRET));
    server.close().await;
}

#[tokio::test]
async fn details_remain_readable_from_facts_after_a_cold_reopen() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let server = open_server(
        directory.path(),
        ScriptProtocol::new(&[
            tool_result(&[("echo", r#"{"word": false}"#)]),
            text_result("done"),
        ]),
        allow(),
        Some(echo_tool(plain_execute())),
        None,
        None,
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    session.submit("r1", "q").unwrap().wait().await;
    let original = facts(&session)[0]["details"].clone();
    server.close().await;
    let server = open_server(
        directory.path(),
        ScriptProtocol::new(&[]),
        allow(),
        Some(echo_tool(plain_execute())),
        None,
        None,
    );
    let restored = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(facts(&restored)[0]["details"], original);
    assert_eq!(
        original,
        json!({"constraint": "arguments", "field": "$.word", "expected": "string"})
    );
    server.close().await;
}

#[tokio::test]
async fn unknown_tool_uses_conversation_tools_without_arguments() {
    let directory = TempDir::new();
    let server = open_server(
        directory.path(),
        ScriptProtocol::new(&[
            tool_result(&[("nope", &json!({"password": SECRET}).to_string())]),
            text_result("done"),
        ]),
        allow(),
        Some(echo_tool(plain_execute())),
        None,
        None,
    );
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    session.submit("r1", "q").unwrap().wait().await;
    let call = calls(directory.path(), session.session_id(), "nope")
        .pop()
        .unwrap();
    assert_eq!(
        call["error"]["details"],
        json!({
            "constraint": "conversation-tools",
            "tool": "nope",
            "conversationId": conversation_id(&session, 0),
            "callRef": call["callRef"],
        })
    );
    assert!(!call["error"].to_string().contains(SECRET));
    let body = receipt(&session, call["callRef"].as_str().unwrap())["content"].clone();
    assert_eq!(
        parsed_error(body.as_str().unwrap())["details"]["constraint"],
        "conversation-tools"
    );
    server.close().await;
}

#[tokio::test]
async fn parallel_argument_failure_keeps_the_same_details() {
    let directory = TempDir::new();
    let server = open_server(
        directory.path(),
        ScriptProtocol::new(&[
            tool_result(&[
                ("echo", r#"{"missing": true}"#),
                ("echo", r#"{"word": "ok"}"#),
            ]),
            text_result("done"),
        ]),
        allow(),
        Some(echo_tool(plain_execute())),
        Some(2),
        None,
    );
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "q").unwrap().wait().await["status"],
        "completed"
    );
    let failed = calls(directory.path(), session.session_id(), "echo")
        .into_iter()
        .find(|call| call["status"] == "failed")
        .unwrap();
    assert_eq!(failed["error"]["details"]["constraint"], "arguments");
    assert_eq!(failed["error"]["details"]["field"], "$.word");
    let body = receipt(&session, failed["callRef"].as_str().unwrap())["content"].clone();
    assert_eq!(parsed_error(body.as_str().unwrap()), failed["error"]);
    server.close().await;
}

#[tokio::test]
async fn target_generation_and_capacity_use_the_spec_vocabulary() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "missing", MATERIAL)),
                plain(text_result("done")),
            ]),
        ),
        (CHILD_MARKER, Lane::new(vec![])),
    ]);
    let server = open_server(
        directory.path(),
        router,
        allow(),
        None,
        None,
        Some(delegation(2, 4)),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "go").unwrap().wait().await["status"],
        "completed"
    );
    let denied = failed_code(
        directory.path(),
        &session_id,
        "delegation-target-not-allowed",
    );
    assert_eq!(
        denied["error"]["details"],
        json!({
            "constraint": "target",
            "target": "missing",
            "conversationId": conversation_id(&session, 0),
        })
    );
    assert!(!denied["error"]["details"].to_string().contains(MATERIAL));
    let body = receipt(&session, denied["callRef"].as_str().unwrap())["content"].clone();
    assert_eq!(parsed_error(body.as_str().unwrap()), denied["error"]);
    server.close().await;
}

#[tokio::test]
async fn capacity_names_the_working_child_count() {
    let directory = TempDir::new();
    let release = Arc::new(Latch::default());
    let parent_release = Arc::clone(&release);
    let child_release = Arc::clone(&release);
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe", MATERIAL)),
                plain(create_call("b", "probe", MATERIAL)),
                built(move |_| {
                    parent_release.open();
                    text_result("done")
                }),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![gated(
                child_release,
                tool_result(&[("end", r#"{"answer": "ok"}"#)]),
            )]),
        ),
    ]);
    let server = open_server(
        directory.path(),
        router,
        allow(),
        None,
        None,
        Some(delegation(2, 1)),
    );
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "go").unwrap().wait().await["status"],
        "completed"
    );
    let capacity = failed_code(
        directory.path(),
        session.session_id(),
        "delegation-capacity",
    );
    assert_eq!(
        capacity["error"]["details"],
        json!({
            "constraint": "capacity",
            "limit": 1,
            "actual": 1,
            "conversationId": conversation_id(&session, 0),
        })
    );
    assert!(!capacity["error"].to_string().contains(MATERIAL));
    server.close().await;
}

#[tokio::test]
async fn generation_names_the_caller_conversation() {
    let directory = TempDir::new();
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe", MATERIAL)),
                plain(tool_result(&[(
                    "conversation_observe",
                    r#"{"wait": true}"#,
                )])),
                plain(text_result("done")),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                plain(tool_result(&[(
                    "conversation_create",
                    &json!({"key": "grand", "target": "probe", "material": MATERIAL}).to_string(),
                )])),
                plain(tool_result(&[("end", r#"{"answer": "ok"}"#)])),
            ]),
        ),
    ]);
    let server = open_server(
        directory.path(),
        router,
        allow(),
        None,
        None,
        Some(delegation(1, 4)),
    );
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "go").unwrap().wait().await["status"],
        "completed"
    );
    let generation = failed_code(
        directory.path(),
        session.session_id(),
        "delegation-generation-limit",
    );
    assert_eq!(
        generation["error"]["details"],
        json!({
            "constraint": "generation",
            "limit": 1,
            "actual": 2,
            "conversationId": conversation_id(&session, 1),
        })
    );
    assert!(!generation["error"].to_string().contains(MATERIAL));
    let body = journal_receipt(
        directory.path(),
        session.session_id(),
        generation["callRef"].as_str().unwrap(),
    )["content"]
        .clone();
    assert_eq!(
        parsed_error(body.as_str().unwrap())["details"],
        generation["error"]["details"]
    );
    server.close().await;
}

#[tokio::test]
async fn decided_delivery_denial_names_material_read_without_a_source() {
    let directory = TempDir::new();
    let release = Arc::new(Latch::default());
    let parent_release = Arc::clone(&release);
    let child_release = Arc::clone(&release);
    let armed = Arc::new(AtomicBool::new(false));
    let denied_read = Arc::new(AtomicBool::new(false));
    let arm = Arc::clone(&armed);
    let denied_flag = Arc::clone(&denied_read);
    let authorize: Authorize = Arc::new(move |access: &Value| {
        if access["action"] == "execute" && access["tool"]["name"] == "conversation_message" {
            arm.store(true, Ordering::SeqCst);
            return Decision::Allow;
        }
        if arm.swap(false, Ordering::SeqCst)
            && access["action"] == "read"
            && access.get("tool").is_none()
        {
            denied_flag.store(true, Ordering::SeqCst);
            return Decision::Deny;
        }
        Decision::Allow
    });
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe", "find it")),
                built(|request| {
                    let id = last_created_id(request);
                    tool_result(&[(
                        "conversation_message",
                        &json!({"mode": "send", "conversationId": id, "content": MATERIAL})
                            .to_string(),
                    )])
                }),
                built(move |_| {
                    parent_release.open();
                    text_result("done")
                }),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![gated(
                child_release,
                tool_result(&[("end", r#"{"answer": "ok"}"#)]),
            )]),
        ),
    ]);
    let server = open_server(
        directory.path(),
        router,
        authorize,
        None,
        None,
        Some(delegation(2, 4)),
    );
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.submit("r1", "go").unwrap().wait().await["status"],
        "completed"
    );
    let denied = failed_code(
        directory.path(),
        session.session_id(),
        "conversation-forbidden",
    );
    assert_eq!(
        denied["error"]["details"],
        json!({
            "constraint": "material-read",
            "conversationId": conversation_id(&session, 0),
        })
    );
    let rendered = denied["error"]["details"].to_string();
    assert!(!rendered.contains(MATERIAL));
    assert!(!rendered.contains("sourceTool"));
    assert!(denied_read.load(Ordering::SeqCst));
    server.close().await;
}
