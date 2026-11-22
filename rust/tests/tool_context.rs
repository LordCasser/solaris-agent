//! 工具执行上下文：configurationKey、generation、parentConversationId。
//!
//! 三个事实从真正拥有这次调用的对话记录读取，不进入授权 access，
//! 原有标识保持不变。对齐 `python/tests/test_tool_context.py` 与
//! `typescript/test/tool-context.test.ts`。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Decision, Delegation, Error, Execute,
    InteractiveChannel, ModelStream, Protocol, Replay, ServerOptions, Session, ToolDefinition,
    WorkflowChannel, WorkflowConfiguration, WorkflowContext, define_delegation,
    define_interactive_channel, define_tool, define_workflow_channel,
};
use uuid::Uuid;

const ROOT_PROBE: &str = "Root probe.";
const CHILD_WORKER: &str = "Child worker.";
const PARENT_MARKER: &str = "Chat briefly.";
const CHILD_MARKER: &str = "Probe deeply.";
const KEYS: &[&str] = &[
    "arguments",
    "callRef",
    "channel",
    "configurationKey",
    "conversationId",
    "generation",
    "name",
    "parentConversationId",
    "principal",
    "requestId",
    "sessionId",
    "turnId",
];

fn echo_schema() -> Value {
    json!({"type": "object", "properties": {"word": {"type": "string"}}, "required": ["word"]})
}

fn fetch_schema() -> Value {
    json!({"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]})
}

fn end_schema() -> Value {
    json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})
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

fn create_call(key: &str, target: &str, material: &str) -> Value {
    tool_result(&[(
        "conversation_create",
        &json!({"key": key, "target": target, "material": material}).to_string(),
    )])
}

fn observe_child() -> Value {
    tool_result(&[("conversation_observe", r#"{"wait": true}"#)])
}

fn end_call(answer: &str) -> Value {
    tool_result(&[("end", &json!({"answer": answer}).to_string())])
}

struct ScriptProtocol {
    results: Mutex<VecDeque<Value>>,
}

impl ScriptProtocol {
    fn new(results: &[Value]) -> Arc<Self> {
        Arc::new(Self {
            results: Mutex::new(results.iter().cloned().collect()),
        })
    }
}

#[async_trait]
impl Protocol for ScriptProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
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

struct Lane {
    items: Mutex<VecDeque<Value>>,
}

impl Lane {
    fn new(items: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            items: Mutex::new(items.into_iter().collect()),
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
            .unwrap_or_default();
        for (key, lane) in &self.lanes {
            if !marker.contains(key) {
                continue;
            }
            let result = lane
                .items
                .lock()
                .unwrap()
                .pop_front()
                .expect("scripted lane exhausted");
            return Ok(Box::pin(futures_util::stream::once(
                async move { Ok(result) },
            )));
        }
        Err(Error::new("unknown-lane", 500))
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-tool-context-{}", Uuid::new_v4()));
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

fn recording_tool(
    name: &str,
    description: &str,
    parameters: Value,
    contexts: Arc<Mutex<Vec<Value>>>,
) -> ToolDefinition {
    let execute: Execute = Arc::new(move |context: Value| {
        contexts.lock().unwrap().push(context);
        Box::pin(async { Ok(json!({"ok": true})) })
    });
    define_tool(ToolDefinition {
        name: name.into(),
        description: description.into(),
        parameters,
        parse: None,
        execute,
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap()
}

fn authorize(accesses: Arc<Mutex<Vec<Value>>>) -> Authorize {
    Arc::new(move |access: &Value| {
        accesses.lock().unwrap().push(access.clone());
        Decision::Allow
    })
}

fn server(
    data_dir: &Path,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    tools: Vec<ToolDefinition>,
    accesses: Arc<Mutex<Vec<Value>>>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize: authorize(accesses),
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: tools,
    })
    .unwrap()
}

fn latest(data_dir: &Path, channel: &str, session_id: &str, prefix: &str) -> Vec<(String, Value)> {
    let path = data_dir.join(channel).join(format!("{session_id}.jsonl"));
    let mut found: Vec<(String, Value)> = Vec::new();
    for line in std::fs::read_to_string(path).unwrap().lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        for change in row["changes"].as_array().into_iter().flatten() {
            let id = change["id"].as_str().unwrap_or_default();
            if id.starts_with(prefix) {
                found.retain(|(existing, _)| existing != id);
                found.push((id.to_owned(), change["value"].clone()));
            }
        }
    }
    found.sort_by(|left, right| left.0.cmp(&right.0));
    found
}

fn succeeded_call(data_dir: &Path, channel: &str, session: &Session, call_ref: &str) -> Value {
    latest(data_dir, channel, session.session_id(), "call:")
        .into_iter()
        .map(|(_, value)| value)
        .find(|value| value["callRef"] == call_ref && value["status"] == "succeeded")
        .expect("succeeded call")
}

fn assert_identity(
    context: &Value,
    session: &Session,
    conversation: &Value,
    name: &str,
    channel: &str,
    data_dir: &Path,
) {
    let call_ref = context["callRef"].as_str().expect("callRef");
    let call = succeeded_call(data_dir, channel, session, call_ref);
    let mut keys: Vec<&str> = context
        .as_object()
        .expect("context object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, KEYS);
    assert_eq!(context["name"], name);
    assert_eq!(context["callRef"], call["callRef"]);
    assert_eq!(context["arguments"].is_object(), true);
    assert_eq!(context["sessionId"], session.session_id());
    assert_eq!(context["channel"], channel);
    assert_eq!(context["conversationId"], conversation["conversationId"]);
    assert_eq!(context["turnId"], call["turnId"]);
    assert_eq!(context["requestId"], call["requestId"]);
    assert_eq!(context["principal"], principal());
}

fn assert_authorization_unchanged(accesses: &[Value]) {
    assert!(!accesses.is_empty());
    for access in accesses {
        for key in ["configurationKey", "generation", "parentConversationId"] {
            assert!(
                access.get(key).is_none(),
                "{key} must stay out of authorization"
            );
        }
    }
}

fn configuration(name: &str, instructions: &str, tools: &[&str]) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: instructions.into(),
        tools: Some(tools.iter().map(|tool| (*tool).to_owned()).collect()),
        end: Some(end_schema()),
        ..Default::default()
    }
}

fn delegation(max_generation: u64, targets: Vec<WorkflowConfiguration>) -> Delegation {
    define_delegation(Delegation {
        max_generation,
        max_children: 4,
        targets,
    })
    .unwrap()
}

fn workflow(configurations: Vec<WorkflowConfiguration>, delegation: Option<Delegation>) -> Channel {
    let advance: Advance = Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            ctx.finish(ctx.investigate("lookup", "probe", Some("find")).await?)?;
            Ok(())
        })
    });
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|content: &str| Ok(serde_json::from_str(content).unwrap_or(Value::Null))),
        advance,
        read_output: None,
        delegation,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}

#[tokio::test]
async fn interactive_root_has_no_configuration_or_parent() {
    let contexts = Arc::new(Mutex::new(Vec::<Value>::new()));
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let data_dir = TempDir::new();
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_MARKER.into(),
        tools: Some(vec!["echo".into()]),
        ..Default::default()
    })
    .unwrap()
    .into();
    let protocol = ScriptProtocol::new(&[
        tool_result(&[("echo", r#"{"word": "hi"}"#)]),
        text_result("done"),
    ]);
    let server = server(
        data_dir.path(),
        channel,
        protocol,
        vec![recording_tool(
            "echo",
            "Echo one word.",
            echo_schema(),
            Arc::clone(&contexts),
        )],
        Arc::clone(&accesses),
    );
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "q").unwrap().wait().await;
    assert_eq!(view, json!({"status": "completed", "output": "done"}));
    let context = contexts.lock().unwrap()[0].clone();
    let conversation = &latest(
        data_dir.path(),
        "chat",
        session.session_id(),
        "conversation:main",
    )[0]
    .1;
    assert_identity(
        &context,
        &session,
        conversation,
        "echo",
        "chat",
        data_dir.path(),
    );
    assert_eq!(context["arguments"], json!({"word": "hi"}));
    assert_eq!(context["generation"], 0);
    assert!(context["parentConversationId"].is_null());
    assert!(context["configurationKey"].is_null());
    assert!(conversation.get("parent").is_none());
    assert!(conversation.get("configuration").is_none());
    assert_authorization_unchanged(&accesses.lock().unwrap());
    server.close().await;
}

#[tokio::test]
async fn workflow_investigation_reports_its_configuration() {
    let contexts = Arc::new(Mutex::new(Vec::<Value>::new()));
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let data_dir = TempDir::new();
    let protocol = ScriptProtocol::new(&[
        tool_result(&[("fetch", r#"{"q": "x"}"#)]),
        end_call("found"),
    ]);
    let server = server(
        data_dir.path(),
        workflow(vec![configuration("probe", ROOT_PROBE, &["fetch"])], None),
        protocol,
        vec![recording_tool(
            "fetch",
            "Fetch material.",
            fetch_schema(),
            Arc::clone(&contexts),
        )],
        Arc::clone(&accesses),
    );
    let session = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "{}").unwrap().wait().await;
    assert_eq!(view["status"], "completed");
    let context = contexts.lock().unwrap()[0].clone();
    let conversation = &latest(
        data_dir.path(),
        "flow",
        session.session_id(),
        "conversation:investigation:lookup",
    )[0]
    .1;
    assert_identity(
        &context,
        &session,
        conversation,
        "fetch",
        "flow",
        data_dir.path(),
    );
    assert_eq!(context["arguments"], json!({"q": "x"}));
    assert_eq!(conversation["configuration"], "probe");
    assert_eq!(context["configurationKey"], "probe");
    assert_eq!(context["generation"], 0);
    assert!(context["parentConversationId"].is_null());
    assert_authorization_unchanged(&accesses.lock().unwrap());
    server.close().await;
}

#[tokio::test]
async fn workflow_investigation_child_reports_target_generation_and_parent() {
    let contexts = Arc::new(Mutex::new(Vec::<Value>::new()));
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let data_dir = TempDir::new();
    let protocol = Router::new(vec![
        (
            ROOT_PROBE,
            Lane::new(vec![
                create_call("kid", "worker", "find"),
                observe_child(),
                end_call("done"),
            ]),
        ),
        (
            CHILD_WORKER,
            Lane::new(vec![
                tool_result(&[("fetch", r#"{"q": "x"}"#)]),
                end_call("ok"),
            ]),
        ),
    ]);
    let server = server(
        data_dir.path(),
        workflow(
            vec![configuration("probe", ROOT_PROBE, &[])],
            Some(delegation(
                2,
                vec![configuration("worker", CHILD_WORKER, &["fetch"])],
            )),
        ),
        protocol,
        vec![recording_tool(
            "fetch",
            "Fetch material.",
            fetch_schema(),
            Arc::clone(&contexts),
        )],
        Arc::clone(&accesses),
    );
    let session = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "{}").unwrap().wait().await;
    assert_eq!(view["status"], "completed");
    let parent = &latest(
        data_dir.path(),
        "flow",
        session.session_id(),
        "conversation:investigation:lookup",
    )[0]
    .1;
    let child = &latest(
        data_dir.path(),
        "flow",
        session.session_id(),
        "conversation:child:",
    )[0]
    .1;
    let context = contexts.lock().unwrap()[0].clone();
    assert_identity(&context, &session, child, "fetch", "flow", data_dir.path());
    assert!(
        child["generation"]
            .as_u64()
            .is_some_and(|generation| generation >= 1)
    );
    assert_eq!(context["generation"], child["generation"]);
    assert_eq!(context["parentConversationId"], parent["conversationId"]);
    assert_eq!(
        context["parentConversationId"],
        child["parent"]["conversationId"]
    );
    assert!(child.get("configuration").is_none());
    assert_eq!(context["configurationKey"], child["target"]);
    assert_eq!(context["configurationKey"], "worker");
    assert_authorization_unchanged(&accesses.lock().unwrap());
    server.close().await;
}

#[tokio::test]
async fn delegated_child_reports_its_target_as_configuration_key() {
    let contexts = Arc::new(Mutex::new(Vec::<Value>::new()));
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let data_dir = TempDir::new();
    let protocol = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                create_call("kid", "probe", "find"),
                observe_child(),
                text_result("done"),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                tool_result(&[("echo", r#"{"word": "hi"}"#)]),
                end_call("found"),
            ]),
        ),
    ]);
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_MARKER.into(),
        // 委派目标的显式名单与 channel 上限求交;省略 channel 面就没有可执行的 child 工具。
        tools: Some(vec!["echo".into()]),
        delegation: Some(delegation(
            2,
            vec![configuration("probe", CHILD_MARKER, &["echo"])],
        )),
        ..Default::default()
    })
    .unwrap()
    .into();
    let server = server(
        data_dir.path(),
        channel,
        protocol,
        vec![recording_tool(
            "echo",
            "Echo one word.",
            echo_schema(),
            Arc::clone(&contexts),
        )],
        Arc::clone(&accesses),
    );
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "go").unwrap().wait().await;
    assert_eq!(view, json!({"status": "completed", "output": "done"}));
    let parent = &latest(
        data_dir.path(),
        "chat",
        session.session_id(),
        "conversation:main",
    )[0]
    .1;
    let child = &latest(
        data_dir.path(),
        "chat",
        session.session_id(),
        "conversation:child:",
    )[0]
    .1;
    let context = contexts.lock().unwrap()[0].clone();
    assert_identity(&context, &session, child, "echo", "chat", data_dir.path());
    assert_eq!(context["arguments"], json!({"word": "hi"}));
    assert!(
        context["generation"]
            .as_u64()
            .is_some_and(|generation| generation >= 1)
    );
    assert_eq!(context["generation"], child["generation"]);
    assert_eq!(context["parentConversationId"], parent["conversationId"]);
    assert_eq!(
        context["parentConversationId"],
        child["parent"]["conversationId"]
    );
    assert_eq!(context["configurationKey"], child["target"]);
    assert_eq!(context["configurationKey"], "probe");
    assert_authorization_unchanged(&accesses.lock().unwrap());
    server.close().await;
}
