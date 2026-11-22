//! 预算与 endpoint `context-overflow` 共用一次压缩机会。
//!
//! 调查与委派 child 走同一入口。摘要计入调查既有 `maxModelCalls`。
//! 输入 selection 固定了 `maxModelCalls` 时，摘要还占整棵外部 submission 的共享额度。

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Decision, Delegation, Error, InteractiveChannel, ModelStream,
    Protocol, Replay, ServerOptions, Session, Submission, ToolDefinition, WorkflowChannel,
    WorkflowConfiguration, define_delegation, define_interactive_channel, define_tool,
    define_workflow_channel,
};

const WAIT: Duration = Duration::from_secs(8);
const PARENT: &str = "Chat briefly.";
const CHILD: &str = "Probe deeply.";
const MATERIAL: &str = "Keep this original investigation constraint verbatim.";
const NOTE: &str = "此摘要仅描述被替换历史";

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
        {"id": "call_0", "name": name, "arguments": arguments}
    ]})
}

fn overflow() -> Error {
    Error::model("context-overflow", false)
}

fn provider(window: u64) -> Value {
    json!({
        "id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": window, "maxOutputTokens": 200}]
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

struct Lane {
    requests: Mutex<Vec<Value>>,
    outcomes: Mutex<VecDeque<Result<Value, Error>>>,
}

impl Lane {
    fn new(outcomes: Vec<Result<Value, Error>>) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            outcomes: Mutex::new(outcomes.into()),
        })
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }

    fn take(&self, request: Value) -> Result<Value, Error> {
        self.requests.lock().unwrap().push(request);
        self.outcomes
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted lane exhausted")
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
        let lane = if marker.starts_with("<summary_task>") || marker.contains(CHILD) {
            &self.child
        } else if marker.contains(PARENT) {
            &self.parent
        } else {
            panic!("unknown conversation lane");
        };
        let outcome = lane.take(request);
        Ok(Box::pin(stream::once(async move { outcome })))
    }
}

fn interactive(window: u64, protocol: Arc<dyn Protocol>, directory: &Path) -> AgentServer {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT.into(),
        ..Default::default()
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: directory.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider(window)],
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap()
}

fn allow() -> Authorize {
    Arc::new(|_| Decision::Allow)
}

fn fetch(bodies: Arc<Mutex<VecDeque<String>>>) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: json!({"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]}),
        parse: None,
        execute: Arc::new(move |_| {
            let body = bodies
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| "x".repeat(6000));
            Box::pin(async move { Ok(json!(body)) })
        }),
        to_model: Some(Arc::new(|value| Ok(value.as_str().unwrap().to_owned()))),
        sources: vec!["notes".into()],
        replay: Replay::Safe,
    })
    .unwrap()
}

fn investigation(
    directory: &Path,
    protocol: Arc<Script>,
    bodies: Vec<String>,
    max_model_calls: Option<u64>,
) -> AgentServer {
    let advance: Advance = Arc::new(|_, context| {
        Box::pin(async move {
            let candidate = context
                .investigate("lookup", "probe", Some(MATERIAL))
                .await?;
            context.finish(candidate)?;
            Ok(())
        })
    });
    let channel = define_workflow_channel(WorkflowChannel {
        recall: None,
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
            end: Some(json!({
                "type": "object",
                "properties": {"answer": {"type": "string"}},
                "required": ["answer"]
            })),
            ..Default::default()
        }],
        progress: None,
        initial: Arc::new(|content| Ok(json!({"question": content}))),
        advance,
        max_model_calls,
        max_tool_calls: None,
        max_concurrent_tools: None,
        read_output: None,
        delegation: None,
        timeout_ms: None,
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: directory.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider(6000)],
        mcp_sources: Vec::new(),
        registered_tools: vec![fetch(Arc::new(Mutex::new(bodies.into())))],
        authorize: allow(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap()
}

fn delegation() -> Option<Delegation> {
    Some(
        define_delegation(Delegation {
            max_generation: 2,
            max_children: 4,
            targets: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: CHILD.into(),
                end: Some(json!({
                    "type": "object",
                    "properties": {"answer": {"type": "string"}},
                    "required": ["answer"]
                })),
                ..Default::default()
            }],
        })
        .unwrap(),
    )
}

fn child_server(directory: &Path, protocol: Arc<Router>) -> AgentServer {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT.into(),
        delegation: delegation(),
        ..Default::default()
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: directory.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider(6000)],
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
        authorize: allow(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap()
}

async fn open(server: &AgentServer, kind: &str) -> (String, Arc<Session>) {
    let id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session(kind, &id, json!({"namespace": "test", "id": "alice"}), None)
        .await
        .unwrap();
    (id, session)
}

async fn wait(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait())
        .await
        .expect("submission timed out")
}

fn journal(directory: &Path, kind: &str, id: &str) -> PathBuf {
    directory.join(kind).join(format!("{id}.jsonl"))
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

fn summaries(saved: &BTreeMap<String, Value>, origin: Option<&str>) -> Vec<Value> {
    saved
        .values()
        .filter(|value| {
            value["purpose"] == "summary" && origin.is_none_or(|origin| value["origin"] == origin)
        })
        .cloned()
        .collect()
}

fn compactions(saved: &BTreeMap<String, Value>) -> Vec<Value> {
    saved
        .iter()
        .filter(|(id, _)| id.starts_with("compaction:"))
        .map(|(_, value)| value.clone())
        .collect()
}

#[tokio::test]
async fn endpoint_overflow_compacts_once_then_succeeds() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Script::new(vec![
        Ok(text("ok")),
        Err(overflow()),
        Ok(text(&summary())),
        Ok(text("done")),
    ]);
    let server = interactive(6000, protocol.clone(), directory.path());
    let (id, session) = open(&server, "chat").await;
    assert_eq!(
        wait(&session.submit("r1", "q1").unwrap()).await["status"],
        "completed"
    );
    assert_eq!(
        wait(&session.submit("r2", &"u".repeat(6000)).unwrap()).await,
        json!({"status": "completed", "output": "done"})
    );
    let saved = records(&journal(directory.path(), "chat", &id));
    assert_eq!(protocol.requests().len(), 4);
    assert_eq!(summaries(&saved, None).len(), 1);
    assert_eq!(compactions(&saved).len(), 1);
    let last = protocol.requests().pop().unwrap();
    assert!(
        last["payload"]["messages"][1]["content"]
            .as_str()
            .unwrap()
            .starts_with(NOTE)
    );
    server.close().await;
}

#[tokio::test]
async fn second_overflow_is_context_budget_without_another_summary() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Script::new(vec![
        Ok(text("ok")),
        Err(overflow()),
        Ok(text(&summary())),
        Err(overflow()),
    ]);
    let server = interactive(6000, protocol.clone(), directory.path());
    let (id, session) = open(&server, "chat").await;
    wait(&session.submit("r1", "q1").unwrap()).await;
    assert_eq!(
        wait(&session.submit("r2", &"u".repeat(6000)).unwrap()).await,
        json!({"status": "failed", "code": "context-budget", "retryable": false})
    );
    let saved = records(&journal(directory.path(), "chat", &id));
    assert_eq!(protocol.requests().len(), 4);
    assert_eq!(summaries(&saved, None).len(), 1);
    let adopted: Vec<_> = compactions(&saved)
        .into_iter()
        .filter(|value| value.get("replacement").is_some())
        .collect();
    assert_eq!(adopted.len(), 1);
    let replacement = &saved[&format!("request:{}", adopted[0]["replacement"].as_str().unwrap())];
    assert_eq!(replacement["compactionAttempted"], true);
    let failed: Vec<_> = saved
        .iter()
        .filter(|(key, value)| {
            key.starts_with(&format!(
                "attempt:{}",
                adopted[0]["replacement"].as_str().unwrap()
            )) && value["status"] == "failed"
        })
        .map(|(_, value)| value["error"]["code"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(failed, ["context-overflow"]);
    server.close().await;
}

#[tokio::test]
async fn budget_and_overflow_share_one_summary() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Script::new(vec![
        Ok(text(&"a".repeat(12000))),
        Ok(text(&summary())),
        Err(overflow()),
    ]);
    let server = interactive(6000, protocol.clone(), directory.path());
    let (id, session) = open(&server, "chat").await;
    wait(&session.submit("r1", "q1").unwrap()).await;
    assert_eq!(
        wait(&session.submit("r2", &"u".repeat(6000)).unwrap()).await,
        json!({"status": "failed", "code": "context-budget", "retryable": false})
    );
    let saved = records(&journal(directory.path(), "chat", &id));
    assert_eq!(protocol.requests().len(), 3);
    assert_eq!(summaries(&saved, None).len(), 1);
    assert_eq!(compactions(&saved).len(), 1);
    server.close().await;
}

#[tokio::test]
async fn investigation_overflow_uses_the_same_compaction() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Script::new(vec![
        Ok(call("fetch", r#"{"q":"0"}"#)),
        Ok(call("fetch", r#"{"q":"1"}"#)),
        Err(overflow()),
        Ok(text(&summary())),
        Ok(call("end", r#"{"answer":"found"}"#)),
    ]);
    let server = investigation(
        directory.path(),
        protocol.clone(),
        vec!["note".into(), "z".repeat(7000)],
        None,
    );
    let (id, session) = open(&server, "flow").await;
    assert_eq!(
        wait(&session.submit("r1", "question").unwrap()).await,
        json!({"status": "completed", "output": {"answer": "found"}})
    );
    let saved = records(&journal(directory.path(), "flow", &id));
    assert_eq!(summaries(&saved, Some("investigation")).len(), 1);
    assert_eq!(compactions(&saved).len(), 1);
    assert_eq!(
        protocol
            .requests()
            .iter()
            .filter(|request| request["payload"].get("tools").is_none())
            .count(),
        1
    );
    server.close().await;
}

#[tokio::test]
async fn child_overflow_uses_the_same_compaction() {
    let directory = tempfile::tempdir().unwrap();
    let parent = Lane::new(vec![
        Ok(call(
            "conversation_create",
            &json!({"key": "a", "target": "probe", "material": "find it"}).to_string(),
        )),
        Ok(call("conversation_observe", r#"{"wait": true}"#)),
        Ok(text("done")),
    ]);
    let child = Lane::new(vec![
        Ok(text("ok")),
        Ok(text(&"z".repeat(7000))),
        Err(overflow()),
        Ok(text(&summary())),
        Ok(call("end", r#"{"answer":"found"}"#)),
    ]);
    let protocol = Arc::new(Router {
        parent: parent.clone(),
        child: child.clone(),
    });
    let server = child_server(directory.path(), protocol);
    let (id, session) = open(&server, "chat").await;
    assert_eq!(
        wait(&session.submit("r1", "go").unwrap()).await,
        json!({"status": "completed", "output": "done"})
    );
    let saved = records(&journal(directory.path(), "chat", &id));
    assert_eq!(summaries(&saved, Some("child-interactive")).len(), 1);
    assert_eq!(compactions(&saved).len(), 1);
    assert_eq!(child.requests().len(), 5);
    server.close().await;
}

#[tokio::test]
async fn summary_attempt_spends_the_investigation_ceiling() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Script::new(
        (0..3)
            .map(|index| Ok(call("fetch", &json!({"q": index.to_string()}).to_string())))
            .chain([
                Ok(text(&summary())),
                Ok(call("fetch", r#"{"q":"tail"}"#)),
                Ok(call("end", r#"{"answer":"late"}"#)),
            ])
            .collect(),
    );
    let server = investigation(directory.path(), protocol.clone(), Vec::new(), Some(5));
    let (id, session) = open(&server, "flow").await;
    assert_eq!(
        wait(&session.submit("r1", "question").unwrap()).await,
        json!({"status": "failed", "code": "model-limit"})
    );
    let saved = records(&journal(directory.path(), "flow", &id));
    assert_eq!(summaries(&saved, Some("investigation")).len(), 1);
    assert_eq!(protocol.requests().len(), 5);
    server.close().await;
}
