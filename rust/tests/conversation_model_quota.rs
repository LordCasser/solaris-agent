//! 一个 conversation 自己的 channel `maxModelCalls` 覆盖它的 answer、ask 与 summary。
//!
//! 委派 child 也是独立 conversation:它跑的每个 answer、它发出的 ask 与为它采样
//! 的 summary 花同一份 channel 上限,与调查或 loop 轮花自己那份同形。检查发生在
//! 轮冻结之前与摘要派发之前,额度耗尽的 conversation 零 provider 调用;child 以
//! `failed/model-limit` 收尾并让接纳它的输入继续,调查没有独立终态则整输入 failed。
//! 输入 selection 上固定的额度仍是另一本树级 `model-call-limit`。

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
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

fn overflow() -> Error {
    Error::model("context-overflow", false)
}

fn transport() -> Error {
    Error::model("transport", false)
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

/// 一条对话的脚本化模型结果:固定值,或按本次请求构造。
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

fn fixed(result: Value) -> Builder {
    Builder::Fixed(result)
}

fn dynamic(build: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Builder {
    Builder::Built(Arc::new(build))
}

struct Lane {
    items: Mutex<VecDeque<Builder>>,
    requests: Mutex<Vec<Value>>,
}

impl Lane {
    fn new(items: Vec<Builder>) -> Arc<Self> {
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
        let result = lane
            .items
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted lane exhausted")
            .build(&request);
        Ok(Box::pin(stream::once(async move { Ok(result) })))
    }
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

fn fetch(body: String) -> ToolDefinition {
    let body = Arc::new(body);
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: json!({"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]}),
        parse: None,
        execute: Arc::new(move |_| {
            let body = Arc::clone(&body);
            Box::pin(async move { Ok(json!(body.as_str())) })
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

fn surface() -> Value {
    json!({"limits": {"maxModelCalls": {"min": 1, "max": HOST}}})
}

struct Open {
    directory: tempfile::TempDir,
    server: AgentServer,
    session: Arc<Session>,
}

#[allow(clippy::too_many_arguments)]
async fn open(
    protocol: Arc<dyn Protocol>,
    configurations: Vec<WorkflowConfiguration>,
    delegation: Option<Delegation>,
    tools: Vec<ToolDefinition>,
    host_model: Option<u64>,
    configuration: Option<Value>,
    window: u64,
) -> Open {
    let directory = tempfile::tempdir().unwrap();
    let advance: Advance = Arc::new(|_, context: WorkflowContext| {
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
        configuration,
        name: "flow".into(),
        version: "1".into(),
        configurations,
        progress: None,
        initial: Arc::new(|content| Ok(json!({"question": content}))),
        advance,
        max_model_calls: host_model,
        max_tool_calls: None,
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

fn saved_records(opened: &Open) -> BTreeMap<String, Value> {
    records(&journal(
        opened.directory.path(),
        opened.session.session_id(),
    ))
}

fn child_of(saved: &BTreeMap<String, Value>) -> Value {
    saved
        .iter()
        .find(|(key, _)| key.starts_with("conversation:child:"))
        .map(|(_, value)| value.clone())
        .expect("child conversation")
}

fn investigation_key(saved: &BTreeMap<String, Value>) -> String {
    saved
        .keys()
        .find(|key| key.starts_with("conversation:investigation:"))
        .cloned()
        .expect("investigation conversation")
}

fn requests_of(saved: &BTreeMap<String, Value>, purpose: &str) -> Vec<Value> {
    saved
        .iter()
        .filter(|(key, value)| key.starts_with("request:") && value["purpose"] == purpose)
        .map(|(_, value)| value.clone())
        .collect()
}

/// 一条 conversation 自己 answer/summary/ask 请求上的 attempt 数。
fn charged_attempts(saved: &BTreeMap<String, Value>, conversation_key: &str) -> usize {
    let owned: HashSet<&str> = saved
        .iter()
        .filter(|(key, value)| {
            key.starts_with("request:") && value["owner"]["conversationKey"] == conversation_key
        })
        .map(|(key, _)| key.strip_prefix("request:").unwrap())
        .collect();
    saved
        .iter()
        .filter(|(key, _)| {
            let Some(rest) = key.strip_prefix("attempt:") else {
                return false;
            };
            let reference = match rest.rsplit_once(':') {
                Some((reference, suffix)) if suffix.parse::<u64>().is_ok() => reference,
                _ => rest,
            };
            owned.contains(reference)
        })
        .count()
}

fn attempt_numbers(saved: &BTreeMap<String, Value>, reference: &str) -> Vec<u64> {
    let prefix = format!("attempt:{reference}:");
    let mut numbers: Vec<u64> = saved
        .iter()
        .filter(|(key, _)| key.starts_with(&prefix))
        .filter_map(|(_, value)| value["number"].as_u64())
        .collect();
    numbers.sort_unstable();
    numbers
}

fn parent_id(request: &Value) -> String {
    let system = request["payload"]["messages"][0]["content"]
        .as_str()
        .unwrap_or_default();
    let marker = "your parent conversation ID is ";
    let start = system.find(marker).expect("parent conversation ID") + marker.len();
    let rest = &system[start..];
    let end = rest.find('.').expect("parent sentence end");
    rest[..end].to_owned()
}

fn ask_parent(request: &Value) -> Value {
    tool_result(&[(
        "conversation_message",
        &json!({"mode": "ask", "conversationId": parent_id(request), "content": "status?"})
            .to_string(),
    )])
}

#[tokio::test]
async fn a_child_stops_at_its_own_ceiling_without_failing_the_input() {
    let parent = Lane::new(vec![fixed(create_call("a")), fixed(end_call("parent"))]);
    let child = Lane::new(vec![
        fixed(fetch_call("a")),
        fixed(fetch_call("b")),
        fixed(end_call("child")),
    ]);
    let protocol = Arc::new(Router {
        parent: parent.clone(),
        child: child.clone(),
    });
    let opened = open(
        protocol,
        vec![probe(PARENT, false)],
        Some(child_target(true)),
        vec![fetch("note".into())],
        Some(2),
        None,
        8192,
    )
    .await;
    assert_eq!(
        wait(&opened.session.submit("r1", "go").unwrap()).await,
        json!({"status": "completed", "output": {"answer": "parent"}})
    );
    let saved = saved_records(&opened);
    let child_record = child_of(&saved);
    assert_eq!(child_record["status"], "failed");
    assert_eq!(child_record["code"], "model-limit");
    let key = child_record["key"].as_str().unwrap();
    let parent_key = investigation_key(&saved);
    assert_eq!(charged_attempts(&saved, &parent_key), 2);
    assert_eq!(charged_attempts(&saved, key), 2);
    assert_eq!(parent.requests().len(), 2);
    assert_eq!(child.requests().len(), 2);
    opened.server.close().await;
}

#[tokio::test]
async fn a_child_ask_spends_the_same_ceiling() {
    let parent = Lane::new(vec![fixed(create_call("a")), fixed(end_call("parent"))]);
    let child = Lane::new(vec![fixed(fetch_call("a")), dynamic(ask_parent)]);
    let protocol = Arc::new(Router {
        parent: parent.clone(),
        child: child.clone(),
    });
    let opened = open(
        protocol,
        vec![probe(PARENT, false)],
        Some(child_target(true)),
        vec![fetch("note".into())],
        Some(2),
        None,
        8192,
    )
    .await;
    assert_eq!(
        wait(&opened.session.submit("r1", "go").unwrap()).await,
        json!({"status": "completed", "output": {"answer": "parent"}})
    );
    let saved = saved_records(&opened);
    let child_record = child_of(&saved);
    assert_eq!(child_record["status"], "failed");
    assert_eq!(child_record["code"], "model-limit");
    let key = child_record["key"].as_str().unwrap();
    assert!(requests_of(&saved, "ask").is_empty());
    assert_eq!(charged_attempts(&saved, key), 2);
    let ask = saved
        .iter()
        .find(|(key, value)| key.starts_with("call:") && value["name"] == "conversation_message")
        .map(|(_, value)| value.clone())
        .expect("conversation_message call");
    assert_eq!(ask["status"], "not-executed");
    assert_eq!(ask["error"]["code"], "model-limit");
    assert_eq!(parent.requests().len(), 2);
    assert_eq!(child.requests().len(), 2);
    opened.server.close().await;
}

#[tokio::test]
async fn a_summary_cannot_buy_a_fifth_call_from_the_investigation() {
    let protocol = Script::new(vec![
        Ok(fetch_call("0")),
        Ok(fetch_call("1")),
        Ok(fetch_call("2")),
        Err(overflow()),
    ]);
    let opened = open(
        protocol.clone(),
        vec![probe(PARENT, true)],
        None,
        vec![fetch("x".repeat(6000))],
        Some(4),
        None,
        16000,
    )
    .await;
    assert_eq!(
        wait(&opened.session.submit("r1", "question").unwrap()).await,
        json!({"status": "failed", "code": "model-limit"})
    );
    let saved = saved_records(&opened);
    assert_eq!(protocol.requests().len(), 4);
    assert!(requests_of(&saved, "summary").is_empty());
    let key = investigation_key(&saved);
    assert_eq!(charged_attempts(&saved, &key), 4);
    assert_eq!(
        saved["workflow"]["investigations"]["lookup"]["status"],
        "failed"
    );
    assert_eq!(
        saved["workflow"]["investigations"]["lookup"]["code"],
        "model-limit"
    );
    opened.server.close().await;
}

#[tokio::test]
async fn a_summary_retry_charges_one_attempt_and_no_more() {
    let protocol = Script::new(vec![
        Ok(fetch_call("0")),
        Ok(fetch_call("1")),
        Ok(fetch_call("2")),
        Err(transport()),
        Ok(text(&summary())),
        Ok(end_call("found")),
    ]);
    let opened = open(
        protocol.clone(),
        vec![probe(PARENT, true)],
        None,
        vec![fetch("x".repeat(6000))],
        Some(6),
        None,
        6000,
    )
    .await;
    assert_eq!(
        wait(&opened.session.submit("r1", "question").unwrap()).await,
        json!({"status": "completed", "output": {"answer": "found"}})
    );
    let saved = saved_records(&opened);
    assert_eq!(protocol.requests().len(), 6);
    let summaries = requests_of(&saved, "summary");
    assert_eq!(summaries.len(), 1);
    let reference = saved
        .iter()
        .find(|(key, value)| key.starts_with("request:") && value["purpose"] == "summary")
        .map(|(key, _)| key.strip_prefix("request:").unwrap().to_owned())
        .expect("summary reference");
    assert_eq!(attempt_numbers(&saved, &reference), vec![1, 2]);
    let key = investigation_key(&saved);
    assert_eq!(charged_attempts(&saved, &key), 6);
    opened.server.close().await;
}

#[tokio::test]
async fn a_selection_quota_stays_the_tree_wide_failure() {
    let parent = Lane::new(vec![fixed(create_call("a")), fixed(end_call("parent"))]);
    let child = Lane::new(vec![
        fixed(fetch_call("a")),
        fixed(fetch_call("b")),
        fixed(end_call("child")),
    ]);
    let protocol = Arc::new(Router {
        parent: parent.clone(),
        child: child.clone(),
    });
    let opened = open(
        protocol,
        vec![probe(PARENT, false)],
        Some(child_target(true)),
        vec![fetch("note".into())],
        Some(HOST),
        Some(surface()),
        8192,
    )
    .await;
    pin(&opened.session, json!({"maxModelCalls": 2}));
    assert_eq!(
        wait(&opened.session.submit("r1", "go").unwrap()).await,
        json!({"status": "failed", "code": "model-call-limit"})
    );
    let saved = saved_records(&opened);
    let child_record = child_of(&saved);
    assert_eq!(child_record["status"], "cancelled");
    assert_eq!(child_record["code"], "model-call-limit");
    assert_eq!(saved["input:r1"]["code"], "model-call-limit");
    // 共享额度先于 conversation 上限:第二个逻辑请求(froze 的父级 end 或 child
    // 首个 answer)之后即耗尽,第三种被拒的派发不发生。
    assert_eq!(parent.requests().len() + child.requests().len(), 2);
    assert!(child.requests().len() <= 1);
    opened.server.close().await;
}

#[tokio::test]
async fn an_undeclared_ceiling_leaves_the_conversation_alone() {
    let parent = Lane::new(vec![fixed(create_call("a")), fixed(end_call("parent"))]);
    let child = Lane::new(vec![
        fixed(fetch_call("a")),
        fixed(fetch_call("b")),
        fixed(fetch_call("c")),
        fixed(end_call("child")),
    ]);
    let protocol = Arc::new(Router {
        parent: parent.clone(),
        child: child.clone(),
    });
    let opened = open(
        protocol,
        vec![probe(PARENT, false)],
        Some(child_target(true)),
        vec![fetch("note".into())],
        None,
        None,
        8192,
    )
    .await;
    assert_eq!(
        wait(&opened.session.submit("r1", "go").unwrap()).await,
        json!({"status": "completed", "output": {"answer": "parent"}})
    );
    let saved = saved_records(&opened);
    let child_record = child_of(&saved);
    assert_eq!(child_record["status"], "completed");
    assert_eq!(parent.requests().len(), 2);
    assert_eq!(child.requests().len(), 4);
    opened.server.close().await;
}
