//! 输入树共享额度（D7）：selection 上的 maxModelCalls / maxToolCalls
//! 按整棵外部 submission 累计。未写入 selection 时仍是 conversation 限额。

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Decision, Delegation, Error, ModelStream, Protocol, Replay,
    ServerOptions, Session, Submission, ToolDefinition, WorkflowChannel, WorkflowConfiguration,
    WorkflowContext, define_delegation, define_tool, define_workflow_channel,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(8);
const HOST: u64 = 8;
const PARENT: &str = "Chat briefly.";
const CHILD: &str = "Probe deeply.";
const MATERIAL: &str = "Keep this original investigation constraint verbatim.";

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

fn create_call(key: &str) -> Value {
    tool_result(&[(
        "conversation_create",
        &json!({"key": key, "target": "probe", "material": "find it"}).to_string(),
    )])
}

fn end_call(answer: &str) -> Value {
    tool_result(&[("end", &json!({"answer": answer}).to_string())])
}

fn fetch_call(query: &str) -> Value {
    tool_result(&[("fetch", &json!({"q": query}).to_string())])
}

fn last_created_id(request: &Value) -> String {
    let mut found = None;
    for message in request["payload"]["messages"]
        .as_array()
        .into_iter()
        .flatten()
    {
        if message["role"] != "tool" {
            continue;
        }
        let content = message["content"].as_str().unwrap_or_default();
        for key in ["\"conversationId\": \"", "\"conversationId\":\""] {
            if let Some(start) = content.rfind(key) {
                let rest = &content[start + key.len()..];
                if let Some(end) = rest.find('"') {
                    found = Some(rest[..end].to_owned());
                }
            }
        }
    }
    found.expect("create receipt")
}

fn provider(window: u64) -> Value {
    json!({
        "id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": window, "maxOutputTokens": 200}]
    })
}

fn end_schema() -> Value {
    json!({
        "type": "object",
        "properties": {"answer": {"type": "string"}},
        "required": ["answer"]
    })
}

struct Script {
    requests: Mutex<Vec<Value>>,
    outcomes: Mutex<VecDeque<Result<Value, Error>>>,
}

impl Script {
    fn new(outcomes: Vec<Result<Value, Error>>) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            outcomes: Mutex::new(outcomes.into()),
        })
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        let outcome = self
            .outcomes
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model dispatch");
        Ok(Box::pin(stream::once(async move { outcome })))
    }
}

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

impl Builder {
    fn build(&self, request: &Value) -> Value {
        match self {
            Self::Fixed(result) => result.clone(),
            Self::Built(build) => build(request),
        }
    }
}

struct Item {
    entered: Option<Arc<Latch>>,
    gate: Option<Arc<Latch>>,
    result: Builder,
}

fn fixed(result: Value) -> Item {
    Item {
        entered: None,
        gate: None,
        result: Builder::Fixed(result),
    }
}

fn after(gate: Arc<Latch>, result: Value) -> Item {
    Item {
        entered: None,
        gate: Some(gate),
        result: Builder::Fixed(result),
    }
}

fn dynamic(build: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Item {
    Item {
        entered: None,
        gate: None,
        result: Builder::Built(Arc::new(build)),
    }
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

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}

struct Router {
    parent: Arc<Lane>,
    child: Arc<Lane>,
}

#[async_trait]
impl Protocol for Router {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let marker = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let lane = if marker.contains(CHILD) {
            &self.child
        } else if marker.contains(PARENT) {
            &self.parent
        } else {
            panic!("unknown conversation lane");
        };
        lane.requests.lock().unwrap().push(request.clone());
        let item = lane
            .items
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted lane exhausted");
        Ok(Box::pin(stream::once(async move {
            if let Some(entered) = &item.entered {
                entered.open();
            }
            if let Some(gate) = &item.gate {
                gate.wait().await;
            }
            Ok(item.result.build(&request))
        })))
    }
}

struct HoldFirst {
    calls: AtomicUsize,
    entered: std::sync::atomic::AtomicBool,
    entered_notify: Notify,
    release: std::sync::atomic::AtomicBool,
    release_notify: Notify,
}

#[async_trait]
impl Protocol for HoldFirst {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let _ = request;
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.store(true, Ordering::SeqCst);
        self.entered_notify.notify_waiters();
        while !self.release.load(Ordering::SeqCst) {
            self.release_notify.notified().await;
        }
        Ok(Box::pin(stream::once(async { Ok(end_call("late")) })))
    }
}

fn fetch(executed: Arc<Mutex<Vec<String>>>, body: String) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: json!({"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]}),
        parse: None,
        execute: Arc::new(move |context| {
            executed
                .lock()
                .unwrap()
                .push(context["callRef"].as_str().unwrap_or_default().to_owned());
            let body = body.clone();
            Box::pin(async move { Ok(json!(body)) })
        }),
        to_model: Some(Arc::new(|value| Ok(value.as_str().unwrap_or_default().to_owned()))),
        sources: vec!["notes".into()],
        replay: Replay::Safe,
    })
    .unwrap()
}

fn probe(instructions: &str, tools: bool) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: instructions.into(),
        tools: Some(if tools {
            vec!["fetch".into()]
        } else {
            Vec::new()
        }),
        end: Some(end_schema()),
        ..Default::default()
    }
}

fn plain_config() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "plain".into(),
        model: "prov/text".into(),
        instructions: "Answer.".into(),
        ..Default::default()
    }
}

fn child_target(tools: bool) -> Delegation {
    define_delegation(Delegation {
        max_generation: 2,
        max_children: 4,
        targets: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: CHILD.into(),
            tools: Some(if tools {
                vec!["fetch".into()]
            } else {
                Vec::new()
            }),
            end: Some(end_schema()),
            ..Default::default()
        }],
    })
    .unwrap()
}

fn surface(model: bool, tool: bool) -> Option<Value> {
    let mut limits = serde_json::Map::new();
    if model {
        limits.insert("maxModelCalls".into(), json!({"min": 1, "max": HOST}));
    }
    if tool {
        limits.insert("maxToolCalls".into(), json!({"min": 1, "max": HOST}));
    }
    if limits.is_empty() {
        None
    } else {
        Some(json!({"limits": limits}))
    }
}

struct Open {
    directory: tempfile::TempDir,
    server: AgentServer,
    session: Arc<Session>,
}

async fn open(
    protocol: Arc<dyn Protocol>,
    advance: Advance,
    configurations: Vec<WorkflowConfiguration>,
    delegation: Option<Delegation>,
    tools: Vec<ToolDefinition>,
    host_model: Option<u64>,
    host_tool: Option<u64>,
    configuration: Option<Value>,
    window: u64,
) -> Open {
    let directory = tempfile::tempdir().unwrap();
    let channel = define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration,
        name: "flow".into(),
        version: "1".into(),
        configurations,
        progress: None,
        initial: Arc::new(|content| Ok(json!({"question": content}))),
        advance,
        max_model_calls: host_model,
        max_tool_calls: host_tool,
        max_concurrent_tools: None,
        read_output: None,
        delegation,
        timeout_ms: None,
    })
    .unwrap();
    let server = AgentServer::create(ServerOptions {
        data_dir: directory.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider(window)],
        mcp_sources: Vec::new(),
        registered_tools: tools,
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap();
    let session = server
        .create_session(
            "flow",
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    Open {
        directory,
        server,
        session,
    }
}

fn pin(session: &Session, limits: Value) {
    let branch = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    session
        .configure(&json!({"limits": limits}), Some(&branch))
        .unwrap();
}

async fn wait(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait())
        .await
        .expect("submission timed out")
}

fn journal(directory: &Path, id: &str) -> PathBuf {
    directory.join("flow").join(format!("{id}.jsonl"))
}

fn records(path: &Path) -> BTreeMap<String, Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|row| serde_json::from_str::<Value>(row).unwrap())
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
        .map(|change| {
            (
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            )
        })
        .collect()
}

fn logical_requests(saved: &BTreeMap<String, Value>) -> Vec<Value> {
    saved
        .iter()
        .filter(|(key, value)| {
            key.starts_with("request:")
                && value.get("replaces").is_none()
                && value["owner"]["submissionId"] == "r1"
        })
        .map(|(_, value)| value.clone())
        .collect()
}

fn calls(saved: &BTreeMap<String, Value>) -> Vec<Value> {
    saved
        .iter()
        .filter(|(key, _)| key.starts_with("call:"))
        .map(|(_, value)| value.clone())
        .collect()
}

fn finish_investigation() -> Advance {
    Arc::new(|_, context: WorkflowContext| {
        Box::pin(async move {
            let candidate = context
                .investigate("lookup", "probe", Some("material"))
                .await?;
            context.finish(candidate)?;
            Ok(())
        })
    })
}

#[tokio::test]
async fn root_investigation_and_child_share_one_model_quota() {
    let protocol = Script::new(vec![
        Ok(text("rooted")),
        Ok(create_call("a")),
        Ok(text("child must not run")),
    ]);
    let advance: Advance = Arc::new(|_, context: WorkflowContext| {
        Box::pin(async move {
            context.request("root", "plain", Some("question")).await?;
            let candidate = context
                .investigate("lookup", "probe", Some("material"))
                .await?;
            context.finish(candidate)?;
            Ok(())
        })
    });
    let opened = open(
        protocol.clone(),
        advance,
        vec![plain_config(), probe(PARENT, false)],
        Some(child_target(false)),
        Vec::new(),
        Some(HOST),
        Some(HOST),
        surface(true, true),
        8192,
    )
    .await;
    pin(&opened.session, json!({"maxModelCalls": 2}));
    let result = wait(&opened.session.submit("r1", "go").unwrap()).await;
    assert_eq!(
        result,
        json!({"status": "failed", "code": "model-call-limit"})
    );
    assert_eq!(protocol.requests().len(), 2);
    let saved = records(&journal(
        opened.directory.path(),
        opened.session.session_id(),
    ));
    let origins: Vec<_> = saved
        .iter()
        .filter(|(key, _)| key.starts_with("request:"))
        .map(|(_, value)| value["origin"].as_str().unwrap_or_default().to_owned())
        .collect();
    assert!(!origins.iter().any(|origin| origin == "child-workflow"));
    assert_eq!(logical_requests(&saved).len(), 2);
    opened.server.close().await;
}

#[tokio::test]
async fn tool_batch_over_the_shared_quota_does_not_execute() {
    let executed = Arc::new(Mutex::new(Vec::new()));
    let protocol = Script::new(vec![Ok(tool_result(&[
        ("fetch", r#"{"q":"a"}"#),
        ("fetch", r#"{"q":"b"}"#),
    ]))]);
    let opened = open(
        protocol.clone(),
        finish_investigation(),
        vec![probe("Probe.", true)],
        None,
        vec![fetch(executed.clone(), "D".into())],
        Some(HOST),
        Some(HOST),
        surface(true, true),
        8192,
    )
    .await;
    pin(&opened.session, json!({"maxToolCalls": 1}));
    let result = wait(&opened.session.submit("r1", "go").unwrap()).await;
    assert_eq!(
        result,
        json!({"status": "failed", "code": "tool-call-limit"})
    );
    assert!(executed.lock().unwrap().is_empty());
    assert_eq!(protocol.requests().len(), 1);
    let saved = records(&journal(
        opened.directory.path(),
        opened.session.session_id(),
    ));
    let saved_calls = calls(&saved);
    assert_eq!(saved_calls.len(), 2);
    assert!(saved_calls.iter().all(|call| {
        call["status"] == "not-executed" && call["error"]["code"] == "tool-call-limit"
    }));
    opened.server.close().await;
}

#[tokio::test]
async fn child_tool_spend_counts_toward_the_same_input() {
    let executed = Arc::new(Mutex::new(Vec::new()));
    let hold = Arc::new(Latch::default());
    let parent = Lane::new(vec![
        fixed(create_call("a")),
        after(hold.clone(), end_call("parent")),
    ]);
    let child = Lane::new(vec![fixed(fetch_call("child"))]);
    let protocol = Arc::new(Router { parent, child });
    let opened = open(
        protocol,
        finish_investigation(),
        vec![probe(PARENT, false)],
        Some(child_target(true)),
        vec![fetch(executed.clone(), "D".into())],
        Some(HOST),
        Some(HOST),
        surface(true, true),
        8192,
    )
    .await;
    pin(&opened.session, json!({"maxToolCalls": 1}));
    let result = wait(&opened.session.submit("r1", "go").unwrap()).await;
    hold.open();
    assert_eq!(
        result,
        json!({"status": "failed", "code": "tool-call-limit"})
    );
    assert!(executed.lock().unwrap().is_empty());
    let saved = records(&journal(
        opened.directory.path(),
        opened.session.session_id(),
    ));
    let saved_calls = calls(&saved);
    assert!(
        saved_calls
            .iter()
            .any(|call| call["name"] == "conversation_create")
    );
    let fetch = saved_calls
        .iter()
        .find(|call| call["name"] == "fetch")
        .expect("fetch call");
    assert_eq!(fetch["status"], "not-executed");
    assert_eq!(fetch["error"]["code"], "tool-call-limit");
    opened.server.close().await;
}

#[tokio::test]
async fn ask_consumes_the_shared_model_quota() {
    let child_frozen = Arc::new(Latch::default());
    let hold = Arc::new(Latch::default());
    let parent = Lane::new(vec![
        fixed(create_call("a")),
        after(child_frozen.clone(), Value::Null),
    ]);
    parent.items.lock().unwrap()[1].result = Builder::Built(Arc::new(|request| {
        let id = last_created_id(request);
        tool_result(&[(
            "conversation_message",
            &json!({"mode": "ask", "conversationId": id, "content": "ping"}).to_string(),
        )])
    }));
    let mut child_item = after(hold.clone(), end_call("held"));
    child_item.entered = Some(child_frozen);
    let child = Lane::new(vec![child_item]);
    let protocol = Arc::new(Router { parent, child });
    let opened = open(
        protocol.clone(),
        finish_investigation(),
        vec![probe(PARENT, false)],
        Some(child_target(false)),
        Vec::new(),
        Some(HOST),
        None,
        surface(true, false),
        8192,
    )
    .await;
    pin(&opened.session, json!({"maxModelCalls": 3}));
    let result = wait(&opened.session.submit("r1", "go").unwrap()).await;
    hold.open();
    assert_eq!(
        result,
        json!({"status": "failed", "code": "model-call-limit"})
    );
    let saved = records(&journal(
        opened.directory.path(),
        opened.session.session_id(),
    ));
    let logical = logical_requests(&saved);
    let purposes: Vec<_> = logical
        .iter()
        .map(|request| request["purpose"].as_str().unwrap_or_default())
        .collect();
    assert!(!purposes.contains(&"ask"));
    assert_eq!(purposes.len(), 3);
    assert_eq!(
        protocol.parent.requests().len() + protocol.child.requests().len(),
        3
    );
    opened.server.close().await;
}

#[tokio::test]
async fn a_revised_call_does_not_spend_a_second_tool_slot() {
    let executed = Arc::new(Mutex::new(Vec::new()));
    let protocol = Script::new(vec![Ok(fetch_call("one")), Ok(fetch_call("two"))]);
    let opened = open(
        protocol.clone(),
        finish_investigation(),
        vec![probe("Probe.", true)],
        None,
        vec![fetch(executed.clone(), "D".into())],
        Some(HOST),
        Some(HOST),
        surface(true, true),
        8192,
    )
    .await;
    pin(&opened.session, json!({"maxToolCalls": 1}));
    let result = wait(&opened.session.submit("r1", "go").unwrap()).await;
    assert_eq!(
        result,
        json!({"status": "failed", "code": "tool-call-limit"})
    );
    assert_eq!(executed.lock().unwrap().len(), 1);
    let saved = records(&journal(
        opened.directory.path(),
        opened.session.session_id(),
    ));
    let saved_calls = calls(&saved);
    assert_eq!(saved_calls.len(), 2);
    assert_eq!(
        saved_calls
            .iter()
            .filter(|call| call["status"] == "not-executed")
            .count(),
        1
    );
    opened.server.close().await;
}

#[tokio::test]
async fn undeclared_limits_stay_per_conversation() {
    let parent = Lane::new(vec![
        fixed(create_call("a")),
        dynamic(|request| {
            let id = last_created_id(request);
            tool_result(&[(
                "conversation_observe",
                &json!({"conversationIds": [id], "wait": true}).to_string(),
            )])
        }),
        fixed(end_call("parent")),
    ]);
    let child = Lane::new(vec![fixed(end_call("child"))]);
    let protocol = Arc::new(Router { parent, child });
    let opened = open(
        protocol.clone(),
        finish_investigation(),
        vec![probe(PARENT, false)],
        Some(child_target(false)),
        Vec::new(),
        Some(2),
        None,
        None,
        8192,
    )
    .await;
    let result = wait(&opened.session.submit("r1", "go").unwrap()).await;
    assert_eq!(result, json!({"status": "failed", "code": "model-limit"}));
    let saved = records(&journal(
        opened.directory.path(),
        opened.session.session_id(),
    ));
    let origins: Vec<_> = saved
        .iter()
        .filter(|(key, _)| key.starts_with("request:"))
        .map(|(_, value)| value["origin"].as_str().unwrap_or_default().to_owned())
        .collect();
    assert!(origins.iter().any(|origin| origin == "child-workflow"));
    assert!(protocol.parent.requests().len() + protocol.child.requests().len() >= 3);
    assert_ne!(saved["input:r1"]["code"], "model-call-limit");
    opened.server.close().await;
}

#[tokio::test]
async fn cancelled_child_does_not_refund_model_spend() {
    let child_started = Arc::new(Latch::default());
    let parent = Lane::new(vec![
        fixed(create_call("a")),
        after(child_started.clone(), Value::Null),
        fixed(create_call("b")),
        fixed(end_call("parent")),
    ]);
    parent.items.lock().unwrap()[1].result = Builder::Built(Arc::new(|request| {
        let id = last_created_id(request);
        tool_result(&[(
            "conversation_cancel",
            &json!({"conversationId": id}).to_string(),
        )])
    }));
    let mut child_item = fixed(end_call("spent"));
    child_item.entered = Some(child_started);
    let child = Lane::new(vec![child_item]);
    let protocol = Arc::new(Router { parent, child });
    let opened = open(
        protocol.clone(),
        finish_investigation(),
        vec![probe(PARENT, false)],
        Some(child_target(false)),
        Vec::new(),
        Some(HOST),
        Some(HOST),
        surface(true, false),
        8192,
    )
    .await;
    pin(&opened.session, json!({"maxModelCalls": 3}));
    let result = wait(&opened.session.submit("r1", "go").unwrap()).await;
    assert_eq!(
        result,
        json!({"status": "failed", "code": "model-call-limit"})
    );
    let saved = records(&journal(
        opened.directory.path(),
        opened.session.session_id(),
    ));
    let child_requests = saved
        .iter()
        .filter(|(key, value)| key.starts_with("request:") && value["origin"] == "child-workflow");
    assert_eq!(child_requests.count(), 1);
    assert_eq!(logical_requests(&saved).len(), 3);
    assert!(protocol.parent.requests().len() + protocol.child.requests().len() < 5);
    opened.server.close().await;
}

#[tokio::test]
async fn summary_consumes_the_shared_quota_and_stops_before_freeze() {
    let executed = Arc::new(Mutex::new(Vec::new()));
    let protocol = Script::new(vec![
        Ok(fetch_call("0")),
        Ok(fetch_call("1")),
        Ok(fetch_call("2")),
        Ok(text(&summary())),
        Ok(end_call("found")),
    ]);
    let advance: Advance = Arc::new(|_, context: WorkflowContext| {
        Box::pin(async move {
            let candidate = context
                .investigate("lookup", "probe", Some(MATERIAL))
                .await?;
            context.finish(candidate)?;
            Ok(())
        })
    });
    let opened = open(
        protocol.clone(),
        advance,
        vec![probe("Probe.", true)],
        None,
        vec![fetch(executed.clone(), "x".repeat(6000))],
        Some(HOST),
        Some(HOST),
        surface(true, true),
        6000,
    )
    .await;
    pin(&opened.session, json!({"maxModelCalls": 4}));
    let result = wait(&opened.session.submit("r1", "question").unwrap()).await;
    assert_eq!(
        result,
        json!({"status": "failed", "code": "model-call-limit"})
    );
    assert_eq!(protocol.requests().len(), 3);
    assert_eq!(executed.lock().unwrap().len(), 3);
    let saved = records(&journal(
        opened.directory.path(),
        opened.session.session_id(),
    ));
    let purposes: Vec<_> = saved
        .iter()
        .filter(|(key, _)| key.starts_with("request:"))
        .map(|(_, value)| value["purpose"].as_str().unwrap_or_default())
        .collect();
    assert!(!purposes.contains(&"summary"));
    assert_eq!(logical_requests(&saved).len(), 4);
    opened.server.close().await;
}

#[tokio::test]
async fn summary_retry_and_replacement_are_not_a_second_logical_call() {
    let protocol = Script::new(vec![
        Ok(fetch_call("0")),
        Ok(fetch_call("1")),
        Ok(fetch_call("2")),
        Err(Error::model("transport", true)),
        Ok(text(&summary())),
        Ok(end_call("found")),
    ]);
    let advance: Advance = Arc::new(|_, context: WorkflowContext| {
        Box::pin(async move {
            let candidate = context
                .investigate("lookup", "probe", Some(MATERIAL))
                .await?;
            context.finish(candidate)?;
            Ok(())
        })
    });
    let opened = open(
        protocol.clone(),
        advance,
        vec![probe("Probe.", true)],
        None,
        vec![fetch(Arc::new(Mutex::new(Vec::new())), "x".repeat(6000))],
        Some(HOST),
        Some(HOST),
        surface(true, true),
        6000,
    )
    .await;
    pin(&opened.session, json!({"maxModelCalls": 5}));
    let result = wait(&opened.session.submit("r1", "question").unwrap()).await;
    assert_eq!(
        result,
        json!({"status": "completed", "output": {"answer": "found"}})
    );
    let saved = records(&journal(
        opened.directory.path(),
        opened.session.session_id(),
    ));
    let logical = logical_requests(&saved);
    assert_eq!(logical.len(), 5);
    assert_eq!(
        logical
            .iter()
            .filter(|request| request["purpose"] == "summary")
            .count(),
        1
    );
    assert_eq!(
        saved
            .values()
            .filter(|value| value.get("replaces").is_some() && value.get("model").is_some())
            .count(),
        1
    );
    let summary_ref = saved
        .iter()
        .find(|(key, value)| key.starts_with("request:") && value["purpose"] == "summary")
        .map(|(key, _)| key.trim_start_matches("request:"))
        .unwrap();
    let attempts = saved
        .keys()
        .filter(|key| key.starts_with(&format!("attempt:{summary_ref}")))
        .count();
    assert_eq!(attempts, 2);
    assert_eq!(protocol.requests().len(), 6);
    opened.server.close().await;
}

#[tokio::test]
async fn parallel_children_cannot_both_take_the_last_model_call() {
    let protocol = Arc::new(HoldFirst {
        calls: AtomicUsize::new(0),
        entered: std::sync::atomic::AtomicBool::new(false),
        entered_notify: Notify::new(),
        release: std::sync::atomic::AtomicBool::new(false),
        release_notify: Notify::new(),
    });
    let advance: Advance = Arc::new(|_, context: WorkflowContext| {
        Box::pin(async move {
            let left = context.clone();
            let right = context.clone();
            let (one, two) = tokio::join!(
                left.investigate("K1", "probe", Some("one")),
                right.investigate("K2", "probe", Some("two")),
            );
            let _ = one?;
            let _ = two?;
            Ok(())
        })
    });
    let opened = open(
        protocol.clone(),
        advance,
        vec![probe("Probe.", false)],
        None,
        Vec::new(),
        Some(HOST),
        None,
        surface(true, false),
        8192,
    )
    .await;
    pin(&opened.session, json!({"maxModelCalls": 1}));
    let submission = opened.session.submit("r1", "go").unwrap();
    tokio::time::timeout(WAIT, async {
        while !protocol.entered.load(Ordering::SeqCst) {
            protocol.entered_notify.notified().await;
        }
    })
    .await
    .expect("first model call");
    let settled = tokio::time::timeout(WAIT, async {
        loop {
            let saved = records(&journal(
                opened.directory.path(),
                opened.session.session_id(),
            ));
            if saved
                .get("input:r1")
                .is_some_and(|input| input["status"] != "accepted")
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        settled.is_ok(),
        "input did not settle while the first call was held"
    );
    let saved = records(&journal(
        opened.directory.path(),
        opened.session.session_id(),
    ));
    assert_eq!(saved["input:r1"]["code"], "model-call-limit");
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
    assert_eq!(logical_requests(&saved).len(), 1);
    protocol.release.store(true, Ordering::SeqCst);
    protocol.release_notify.notify_waiters();
    let result = wait(&submission).await;
    assert_eq!(
        result,
        json!({"status": "failed", "code": "model-call-limit"})
    );
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
    let saved = records(&journal(
        opened.directory.path(),
        opened.session.session_id(),
    ));
    assert_eq!(logical_requests(&saved).len(), 1);
    opened.server.close().await;
}
