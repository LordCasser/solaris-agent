//! 请求来源的登记前检查与最后派发窗口。
//!
//! 对齐 `python/tests/test_source_window_final.py` 与
//! `python/tests/test_dispatch_source_accounting.py` 的共同语义:每个真实发送点
//! 在登记 pending attempt 之前,按当前 `read` 复核冻结请求的整份 `sources`
//! (不只是 `skill:`);generation 在登记后的最后一次 execute 回调之后、实际
//! stream 之前再复核一次;ask 在同一窗口复检冻结目标 History;workflow/loop
//! direct request 在登记之后、发送之前的停止/期限/拒权先按原 attempt 身份写
//! 终态再传播。任何被拒的派发都不留下 pending attempt,provider 零调用。
//!
//! 全部走真实公开入口与真实 Journal;协议替身按系统前缀把请求路由到各对话
//! lane,失败用例只检查宿主可见的终态、请求、attempt 与协议调用次数。

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Clock, Decision, Delegation, Error,
    GenerationChannel, Initial, InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay,
    ServerOptions, Session, Submission, ToolDefinition, WorkflowConfiguration, define_delegation,
    define_generation_channel, define_interactive_channel, define_loop_channel, use_clock,
};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const SKILL: &str = "doc";
const SKILL_BODY: &str = "SKILLBODY_SOURCE_WINDOW_final_7f3a";
const PARENT_MARKER: &str = "Chat briefly.";
const CHILD_MARKER: &str = "Probe deeply.";

/// 进程级时钟安装是全局的:注入时钟的用例与其余用例按 `SERIAL` 串行,互不串时。
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

/// 小窗口 provider:让第二条输入的历史超过预算,触发派发前的压缩。
fn provider_small_window() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 6000, "maxOutputTokens": 200}],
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

fn usage() -> Value {
    json!({"type": "usage", "usage": {"input": 13, "output": 5}})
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

fn create_call(key: &str, target: &str) -> Value {
    tool_result(&[(
        "conversation_create",
        &json!({"key": key, "target": target, "material": "find it"}).to_string(),
    )])
}

fn observe_newest() -> Value {
    tool_result(&[(
        "conversation_observe",
        &json!({"conversationIds": [created_ids_marker()], "wait": true}).to_string(),
    )])
}

/// observe/ask 的对话 id 在派发时从请求历史里的建对话回执取出。
///
/// 脚本步骤先留一个占位,协议替身在每次流开始前用 [`build`] 换成最新 child。
fn created_ids_marker() -> &'static str {
    "__newest__"
}

fn ask_newest(content: &str) -> Value {
    tool_result(&[(
        "conversation_message",
        &json!({"mode": "ask", "conversationId": created_ids_marker(), "content": content})
            .to_string(),
    )])
}

fn build(step: &Value, request: &Value) -> Value {
    let text = step.to_string();
    if !text.contains(created_ids_marker()) {
        return step.clone();
    }
    let Some(id) = request["payload"]["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|message| message["role"] == "tool")
        .filter_map(|message| message["content"].as_str())
        .filter_map(|content| serde_json::from_str::<Value>(content).ok())
        .filter_map(|content| content["conversationId"].as_str().map(str::to_owned))
        .next_back()
    else {
        return step.clone();
    };
    match serde_json::from_str::<Value>(&text.replace(created_ids_marker(), &id)) {
        Ok(step) => step,
        Err(_) => step.clone(),
    }
}

/// 一个对话的脚本队列。
struct Lane {
    steps: Mutex<VecDeque<Value>>,
}

impl Lane {
    fn new(steps: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
        })
    }
}

/// 按系统前缀把每次模型流路由到一个对话 lane,并在每个结果前报一次 usage。
struct Router {
    lanes: Vec<(&'static str, Arc<Lane>)>,
    calls: AtomicUsize,
    requests: Mutex<Vec<Value>>,
}

impl Router {
    fn new(lanes: Vec<(&'static str, Arc<Lane>)>) -> Arc<Self> {
        Arc::new(Self {
            lanes,
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl Protocol for Router {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request.clone());
        let marker = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        for (key, lane) in &self.lanes {
            if !marker.contains(key) {
                continue;
            }
            let Some(step) = lane.steps.lock().unwrap().pop_front() else {
                return Err(Error::new("unexpected-model-call", 500));
            };
            let result = build(&step, &request);
            return Ok(Box::pin(futures_util::stream::iter(vec![
                Ok(usage()),
                Ok(result),
            ])));
        }
        Err(Error::new("unknown-lane", 500))
    }
}

/// 只记录、从不成功的协议:用于验证零调用的拒绝路径。
struct Silent {
    calls: AtomicUsize,
}

impl Silent {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for Silent {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Err(Error::new("unexpected-model-call", 500))
    }
}

fn write_skill(root: &Path) {
    let directory = root.join(SKILL);
    std::fs::create_dir_all(&directory).unwrap();
    std::fs::write(directory.join("SKILL.md"), SKILL_BODY).unwrap();
}

fn knowledge(root: &Path) -> Value {
    json!({"knowledge": {"directory": root.to_str().unwrap()}})
}

/// 一次普通的来源检查:点名了来源、不带工具。
fn plain_source_read(access: &Value) -> bool {
    access["action"] == "read"
        && access.get("tool").is_none()
        && access["sources"]
            .as_array()
            .is_some_and(|sources| !sources.is_empty())
}

fn rows(path: &Path) -> Vec<Value> {
    let Ok(text) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    text.lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect()
}

fn records(path: &Path) -> BTreeMap<String, Value> {
    let mut found = BTreeMap::new();
    for row in rows(path) {
        for change in row["changes"].as_array().into_iter().flatten() {
            found.insert(
                change["id"].as_str().unwrap_or_default().to_owned(),
                change["value"].clone(),
            );
        }
    }
    found
}

fn requests(path: &Path) -> Vec<(String, Value)> {
    records(path)
        .into_iter()
        .filter(|(id, _)| id.starts_with("request:"))
        .collect()
}

fn journal_has_purpose(path: &Path, purpose: &str) -> bool {
    records(path)
        .values()
        .any(|value| value["purpose"] == purpose)
}

fn journal_has_pending(path: &Path) -> bool {
    records(path)
        .into_iter()
        .any(|(id, value)| id.starts_with("attempt:") && value["status"] == "pending")
}

fn attempts(path: &Path) -> Vec<(String, Value)> {
    let mut found = Vec::new();
    for row in rows(path) {
        for change in row["changes"].as_array().into_iter().flatten() {
            let id = change["id"].as_str().unwrap_or_default();
            if id.starts_with("attempt:") {
                found.push((id.to_owned(), change["value"].clone()));
            }
        }
    }
    found
}

fn latest_attempts(path: &Path) -> BTreeMap<String, Value> {
    let mut found = BTreeMap::new();
    for (id, value) in attempts(path) {
        found.insert(id, value);
    }
    found
}

fn pending(path: &Path) -> Vec<Value> {
    latest_attempts(path)
        .into_values()
        .filter(|value| value["status"] == "pending")
        .collect()
}

fn statuses(path: &Path) -> Vec<Value> {
    attempts(path)
        .into_iter()
        .map(|(_, value)| value["status"].clone())
        .collect()
}

async fn settled(submission: &Arc<Submission>) -> Value {
    tokio::time::timeout(WAIT, submission.wait())
        .await
        .expect("terminal published")
}

fn server(
    data_dir: &Path,
    channels: Vec<Channel>,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
    providers: Vec<Value>,
    registered_tools: Vec<ToolDefinition>,
) -> AgentServer {
    server_with_credential(
        data_dir,
        channels,
        protocol,
        authorize,
        secret(),
        providers,
        registered_tools,
    )
}

fn server_with_credential(
    data_dir: &Path,
    channels: Vec<Channel>,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
    resolve_credential: solaris_agent::ResolveCredential,
    providers: Vec<Value>,
    registered_tools: Vec<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels,
        providers,
        authorize,
        resolve_credential,
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools,
    })
    .unwrap()
}

fn echo_tool(executed: Arc<AtomicUsize>) -> ToolDefinition {
    ToolDefinition {
        name: "echo".into(),
        description: "Echo one word".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(move |_| {
            executed.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(json!({"echo": "hi"})) })
        }),
        to_model: None,
        sources: vec![],
        replay: Replay::Safe,
    }
}

fn query_tool() -> ToolDefinition {
    ToolDefinition {
        name: "query".into(),
        description: "Look one record up".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!({"found": "the record"})) })),
        to_model: None,
        sources: vec!["doc:private".into()],
        replay: Replay::Safe,
    }
}

fn fetch_tool() -> ToolDefinition {
    ToolDefinition {
        name: "fetch".into(),
        description: "Read material".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!("x".repeat(6000))) })),
        to_model: Some(Arc::new(|value: &Value| {
            Ok(value.as_str().unwrap_or_default().to_owned())
        })),
        sources: vec![],
        replay: Replay::Safe,
    }
}

fn select_skill(session: &Arc<Session>) {
    let branch = session.configuration().unwrap()["branchId"]
        .as_str()
        .map(str::to_owned);
    session
        .configure(&json!({"knowledge": [SKILL]}), branch.as_deref())
        .unwrap();
}

fn generation_channel(root: &Path) -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer.".into(),
        configuration: Some(knowledge(root)),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn chat_channel(root: &Path, tools: Vec<&str>, delegation: Option<Delegation>) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_MARKER.into(),
        tools: Some(tools.into_iter().map(str::to_owned).collect()),
        delegation,
        configuration: Some(knowledge(root)),
        timeout_ms: Some(60_000),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn delegation() -> Option<Delegation> {
    Some(
        define_delegation(Delegation {
            max_generation: 2,
            max_children: 4,
            targets: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: CHILD_MARKER.into(),
                end: Some(
                    json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}),
                ),
                ..Default::default()
            }],
        })
        .unwrap(),
    )
}

fn loop_channel(advance: Advance) -> Channel {
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 3_600_000,
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Probe.".into(),
            ..Default::default()
        }],
        timeout_ms: Some(60_000),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|_: &str| Ok(json!({}))) as Initial,
        advance,
        read_output: None,
        delegation: None,
    })
    .unwrap()
    .into()
}

/// ① answer:第二轮派发前撤掉输入选中的 skill 读取权。
#[tokio::test]
async fn an_answer_source_refusal_leaves_no_pending_attempt() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let skills = directory.path().join("skills");
    write_skill(&skills);
    let executed = Arc::new(AtomicUsize::new(0));
    let router = Router::new(vec![(
        PARENT_MARKER,
        Lane::new(vec![
            tool_result(&[("echo", r#"{"word":"hi"}"#)]),
            text_result("never"),
        ]),
    )]);
    let checks = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&checks);
    let authorize = Arc::new(move |access: &Value| {
        if !plain_source_read(access) {
            return Decision::Allow;
        }
        let number = counted.fetch_add(1, Ordering::SeqCst) + 1;
        // 第 1 次是接纳,第 2 次是第一轮派发;第二轮派发(第 3 次)被拒。
        if number >= 3 {
            Decision::Deny
        } else {
            Decision::Allow
        }
    });
    let owner = server(
        directory.path(),
        vec![chat_channel(&skills, vec!["echo"], None)],
        router.clone(),
        authorize,
        vec![provider()],
        vec![echo_tool(Arc::clone(&executed))],
    );
    let id = Uuid::new_v4().to_string();
    let session = owner
        .create_session("chat", &id, principal(), None)
        .await
        .unwrap();
    select_skill(&session);
    let journal = directory.path().join("chat").join(format!("{id}.jsonl"));

    let result = settled(&session.submit("r1", "go").unwrap()).await;
    assert_eq!(result, json!({"status": "failed", "code": "forbidden"}));
    assert_eq!(
        router.calls(),
        1,
        "the refused round never reaches provider"
    );
    assert_eq!(executed.load(Ordering::SeqCst), 1);
    // 被拒派发没有 pending:第一轮 succeeded,第二轮只有失败终态。
    assert!(
        pending(&journal).is_empty(),
        "{:?}",
        latest_attempts(&journal)
    );
    assert_eq!(
        statuses(&journal),
        vec![json!("pending"), json!("succeeded"), json!("failed")]
    );
    let refused = latest_attempts(&journal)
        .into_values()
        .find(|attempt| attempt["status"] == "failed")
        .expect("refused terminal");
    assert_eq!(refused["error"], json!({"code": "forbidden"}));
    assert!(refused.get("usage").is_none());
    assert_eq!(checks.load(Ordering::SeqCst), 3);
    owner.close().await;
}

/// ② ask:发送方已选来源在 ask 冻结之后被撤,ask 在登记前拒绝。
#[tokio::test]
async fn an_ask_source_refusal_leaves_no_attempt() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let skills = directory.path().join("skills");
    write_skill(&skills);
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                create_call("reader", "probe"),
                observe_newest(),
                ask_newest("status?"),
                text_result("done"),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                tool_result(&[("query", "{}")]),
                tool_result(&[("end", r#"{"answer": "ok"}"#)]),
            ]),
        ),
    ]);
    let journal_slot: Arc<Mutex<Option<PathBuf>>> = Arc::new(Mutex::new(None));
    let armed = Arc::new(AtomicBool::new(false));
    let fired = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&journal_slot);
    let deny = Arc::clone(&armed);
    let once = Arc::clone(&fired);
    let authorize = Arc::new(move |access: &Value| {
        if !plain_source_read(access) {
            return Decision::Allow;
        }
        if let Some(path) = observed.lock().unwrap().as_ref() {
            // ask 请求一旦冻结,下一次来源检查就是它的登记前窗口。
            if journal_has_purpose(path, "ask") && !once.swap(true, Ordering::SeqCst) {
                deny.store(true, Ordering::SeqCst);
                return Decision::Deny;
            }
        }
        Decision::Allow
    });
    let owner = server(
        directory.path(),
        vec![chat_channel(&skills, vec!["query"], delegation())],
        router.clone(),
        authorize,
        vec![provider()],
        vec![query_tool()],
    );
    let id = Uuid::new_v4().to_string();
    let session = owner
        .create_session("chat", &id, principal(), None)
        .await
        .unwrap();
    *journal_slot.lock().unwrap() = Some(directory.path().join("chat").join(format!("{id}.jsonl")));
    select_skill(&session);
    let journal = directory.path().join("chat").join(format!("{id}.jsonl"));

    let result = settled(&session.submit("r1", "go").unwrap()).await;
    assert_eq!(result, json!({"status": "completed", "output": "done"}));
    assert!(armed.load(Ordering::SeqCst));
    assert!(
        !router
            .requests()
            .iter()
            .any(|request| request["payload"]["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|message| message["content"]
                    .as_str()
                    .is_some_and(|content| content.contains("frozen conversation evidence")))),
        "the refused ask never reaches provider"
    );
    let ask = requests(&journal)
        .into_iter()
        .find(|(_, value)| value["purpose"] == "ask")
        .expect("the ask request was frozen before its window");
    assert_eq!(ask.1["sources"], json!(["skill:doc"]));
    let refused = records(&journal)
        .into_values()
        .find(|value| value["name"] == "conversation_message" && value.get("error").is_some())
        .expect("ask call error");
    assert_eq!(refused["error"]["code"], "forbidden");
    // ask 在登记 attempt 之前被拒:这条请求没有任何 attempt。
    let prefix = format!("attempt:{}:", ask.0.trim_start_matches("request:"));
    assert!(
        latest_attempts(&journal)
            .keys()
            .all(|id| !id.starts_with(&prefix)),
        "{:?}",
        latest_attempts(&journal)
    );
    assert!(pending(&journal).is_empty());
    owner.close().await;
}

/// ③ summary:压缩摘要自己的来源在登记前被拒,provider 零摘要调用。
#[tokio::test]
async fn a_summary_source_refusal_leaves_no_pending_attempt() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let skills = directory.path().join("skills");
    write_skill(&skills);
    let router = Router::new(vec![(
        PARENT_MARKER,
        Lane::new(vec![
            tool_result(&[("fetch", "{}")]),
            json!({
                "type": "result",
                "text": "a".repeat(6000),
                "blocks": json!([
                    {"type": "reasoning", "text": "r".repeat(12000)},
                    {"type": "text", "text": "a".repeat(3000)},
                    {"type": "text", "text": "a".repeat(3000)},
                ]),
                "stop": "stop",
            }),
        ]),
    )]);
    let checks = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&checks);
    let authorize = Arc::new(move |access: &Value| {
        if !plain_source_read(access) {
            return Decision::Allow;
        }
        let number = counted.fetch_add(1, Ordering::SeqCst) + 1;
        // 第 1 次是第二个输入的接纳;第 2 次是摘要请求自己的来源窗口。
        if number >= 2 {
            Decision::Deny
        } else {
            Decision::Allow
        }
    });
    let owner = server(
        directory.path(),
        vec![chat_channel(&skills, vec!["fetch"], None)],
        router.clone(),
        authorize,
        vec![provider_small_window()],
        vec![fetch_tool()],
    );
    let id = Uuid::new_v4().to_string();
    let session = owner
        .create_session("chat", &id, principal(), None)
        .await
        .unwrap();
    let journal = directory.path().join("chat").join(format!("{id}.jsonl"));
    assert_eq!(
        settled(&session.submit("r1", "first").unwrap()).await["status"],
        "completed"
    );
    select_skill(&session);

    let result = settled(&session.submit("r2", "second constraint").unwrap()).await;
    assert_eq!(result, json!({"status": "failed", "code": "forbidden"}));
    assert_eq!(router.calls(), 2, "the summary never reaches provider");
    assert!(
        pending(&journal).is_empty(),
        "{:?}",
        latest_attempts(&journal)
    );
    let summary = requests(&journal)
        .into_iter()
        .find(|(_, value)| value["purpose"] == "summary")
        .expect("summary request was frozen");
    assert_eq!(summary.1["sources"], json!(["skill:doc"]));
    let attempt = latest_attempts(&journal)
        .into_iter()
        .find(|(id, _)| {
            id.starts_with(&format!(
                "attempt:{}:",
                summary.0.trim_start_matches("request:")
            ))
        })
        .map(|(_, value)| value)
        .expect("the refused summary terminal");
    assert_eq!(attempt["status"], "failed");
    assert_eq!(attempt["error"], json!({"code": "forbidden"}));
    assert!(attempt.get("usage").is_none());
    let failed = records(&journal)
        .into_iter()
        .filter(|(id, _)| id.starts_with("compaction:"))
        .any(|(_, value)| value.get("replacement").is_some());
    assert!(!failed, "a refused summary adopts no replacement");
    owner.close().await;
}

/// ④ generation:登记后的最后 execute 回调撤权,provider 零调用。
#[tokio::test]
async fn a_generation_source_revocation_after_the_execute_callback_never_sends() {
    let _serial = SERIAL.lock().await;
    for (verdict, expected) in [
        (
            Decision::Deny,
            json!({"status": "failed", "code": "forbidden"}),
        ),
        (
            Decision::Unknown,
            json!({"status": "blocked", "code": "authorization-unavailable"}),
        ),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let skills = directory.path().join("skills");
        write_skill(&skills);
        let router = Router::new(vec![("Answer.", Lane::new(vec![text_result("never")]))]);
        let journal_slot: Arc<Mutex<Option<PathBuf>>> = Arc::new(Mutex::new(None));
        let armed = Arc::new(AtomicBool::new(false));
        let fired = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&journal_slot);
        let arm = Arc::clone(&armed);
        let once = Arc::clone(&fired);
        let authorize = Arc::new(move |access: &Value| {
            if access["action"] == "execute" && access.get("tool").is_none() {
                if let Some(path) = observed.lock().unwrap().as_ref() {
                    // 登记后的最后 execute 回调:撤权但仍允许执行。
                    if journal_has_pending(path) {
                        arm.store(true, Ordering::SeqCst);
                    }
                }
                return Decision::Allow;
            }
            if plain_source_read(access) && arm.load(Ordering::SeqCst) {
                if !once.swap(true, Ordering::SeqCst) {
                    return verdict;
                }
            }
            Decision::Allow
        });
        let owner = server(
            directory.path(),
            vec![generation_channel(&skills)],
            router.clone(),
            authorize,
            vec![provider()],
            Vec::new(),
        );
        let id = Uuid::new_v4().to_string();
        let session = owner
            .create_session("gen", &id, principal(), None)
            .await
            .unwrap();
        let journal = directory.path().join("gen").join(format!("{id}.jsonl"));
        *journal_slot.lock().unwrap() = Some(journal.clone());
        select_skill(&session);

        assert_eq!(settled(&session.submit("r1", "q").unwrap()).await, expected);
        assert_eq!(router.calls(), 0, "provider is never called");
        assert_eq!(statuses(&journal), vec![json!("pending"), json!("failed")]);
        assert!(pending(&journal).is_empty());
        let (pending_change, failed_change) = {
            let all = attempts(&journal);
            (all[0].clone(), all[1].clone())
        };
        assert_eq!(pending_change.0, failed_change.0);
        assert_eq!(failed_change.1["number"], pending_change.1["number"]);
        assert_eq!(failed_change.1["startedAt"], pending_change.1["startedAt"]);
        assert_eq!(failed_change.1["error"], json!({"code": expected["code"]}));
        assert!(failed_change.1.get("usage").is_none());
        owner.close().await;
    }
}

/// ④b generation:凭证回调撤权发生在登记之前,连 pending 都不出现;获准的
/// 恢复重发同一冻结请求,从第 1 次 attempt 正常开始。
#[tokio::test]
async fn a_generation_source_refusal_before_registration_writes_no_attempt() {
    let _serial = SERIAL.lock().await;
    for (verdict, expected) in [
        (
            Decision::Deny,
            json!({"status": "failed", "code": "forbidden"}),
        ),
        (
            Decision::Unknown,
            json!({"status": "blocked", "code": "authorization-unavailable"}),
        ),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let skills = directory.path().join("skills");
        write_skill(&skills);
        let router = Router::new(vec![("Answer.", Lane::new(vec![text_result("answer")]))]);
        let armed = Arc::new(AtomicBool::new(false));
        let fired = Arc::new(AtomicBool::new(false));
        let arm = Arc::clone(&armed);
        let once = Arc::clone(&fired);
        let authorize = Arc::new(move |access: &Value| {
            if plain_source_read(access)
                && arm.load(Ordering::SeqCst)
                && !once.swap(true, Ordering::SeqCst)
            {
                return verdict;
            }
            Decision::Allow
        });
        let credentials = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&credentials);
        let deny = Arc::clone(&armed);
        let resolve_credential: solaris_agent::ResolveCredential =
            Arc::new(move |_principal: &Value, _reference: &str| {
                // 只有首次派发的凭证回调撤权;恢复重发保持放行。
                if count.fetch_add(1, Ordering::SeqCst) == 0 {
                    deny.store(true, Ordering::SeqCst);
                }
                Ok("secret".into())
            });
        let owner = server_with_credential(
            directory.path(),
            vec![generation_channel(&skills)],
            router.clone(),
            authorize,
            resolve_credential,
            vec![provider()],
            Vec::new(),
        );
        let id = Uuid::new_v4().to_string();
        let session = owner
            .create_session("gen", &id, principal(), None)
            .await
            .unwrap();
        let journal = directory.path().join("gen").join(format!("{id}.jsonl"));
        select_skill(&session);

        let submission = session.submit("r1", "q").unwrap();
        assert_eq!(settled(&submission).await, expected);
        assert_eq!(router.calls(), 0, "provider is never called");
        assert!(
            latest_attempts(&journal).is_empty(),
            "a pre-registration refusal leaves no attempt: {:?}",
            latest_attempts(&journal)
        );
        if verdict == Decision::Unknown {
            // 获准后重发同一冻结请求:没有占号,仍从第 1 次开始。
            armed.store(false, Ordering::SeqCst);
            fired.store(false, Ordering::SeqCst);
            assert!(session.recover().unwrap());
            assert_eq!(
                settled(&submission).await,
                json!({"status": "completed", "output": "answer"})
            );
            assert_eq!(router.calls(), 1);
            let all = latest_attempts(&journal);
            let values: Vec<&Value> = all.values().collect();
            let [attempt] = values.as_slice() else {
                panic!("one recovered attempt expected: {all:?}");
            };
            assert_eq!(attempt["number"], json!(1));
            assert_eq!(attempt["status"], "succeeded");
            assert_eq!(attempt["usage"], json!({"input": 13, "output": 5}));
        }
        owner.close().await;
    }
}

#[tokio::test]
async fn a_loop_direct_deadline_settles_the_registered_attempt() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let journal = directory.path().join("tick").join(format!("{id}.jsonl"));
    let clock = Arc::new(JumpClock {
        base: 1_767_261_600_000,
        jump: 60_001,
        journal: journal.clone(),
        expired: AtomicBool::new(false),
    });
    let observed = Arc::clone(&clock);
    let _restore = RestoreClock(use_clock(Arc::new(Clock::new(
        move || observed.now(),
        |_, _| Box::new(|| {}),
    ))));
    let advance: Advance = Arc::new(|_state: Value, context: solaris_agent::WorkflowContext| {
        Box::pin(async move {
            let text = context.request("phase", "probe", Some("material")).await?;
            context.finish(json!(text))
        })
    });
    let protocol = Silent::new();
    let owner = server(
        directory.path(),
        vec![loop_channel(advance)],
        protocol.clone(),
        Arc::new(|_| Decision::Allow),
        vec![provider()],
        Vec::new(),
    );
    let session = owner
        .create_session("tick", &id, principal(), None)
        .await
        .unwrap();
    let result = settled(&session.submit("r1", "q").unwrap()).await;
    assert_eq!(result, json!({"status": "failed", "code": "deadline"}));
    assert_eq!(protocol.calls(), 0, "the deadline rejects before provider");
    assert_eq!(statuses(&journal), vec![json!("pending"), json!("failed")]);
    assert!(
        pending(&journal).is_empty(),
        "{:?}",
        latest_attempts(&journal)
    );
    let all = attempts(&journal);
    assert_eq!(all[0].0, all[1].0);
    assert_eq!(all[1].1["number"], all[0].1["number"]);
    assert_eq!(all[1].1["error"], json!({"code": "deadline"}));
    assert!(all[1].1.get("usage").is_none());
    owner.close().await;
}

/// ⑥ 未撤权:两次真实发送各自登记同号 succeeded attempt 并保留 usage。
#[tokio::test]
async fn an_allowed_answer_keeps_each_attempt_and_usage() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let skills = directory.path().join("skills");
    write_skill(&skills);
    let executed = Arc::new(AtomicUsize::new(0));
    let router = Router::new(vec![(
        PARENT_MARKER,
        Lane::new(vec![
            tool_result(&[("echo", r#"{"word":"hi"}"#)]),
            text_result("done"),
        ]),
    )]);
    let owner = server(
        directory.path(),
        vec![chat_channel(&skills, vec!["echo"], None)],
        router.clone(),
        Arc::new(|_| Decision::Allow),
        vec![provider()],
        vec![echo_tool(Arc::clone(&executed))],
    );
    let id = Uuid::new_v4().to_string();
    let session = owner
        .create_session("chat", &id, principal(), None)
        .await
        .unwrap();
    let journal = directory.path().join("chat").join(format!("{id}.jsonl"));
    select_skill(&session);

    assert_eq!(
        settled(&session.submit("r1", "go").unwrap()).await,
        json!({"status": "completed", "output": "done"})
    );
    assert_eq!(router.calls(), 2);
    assert_eq!(executed.load(Ordering::SeqCst), 1);
    assert!(pending(&journal).is_empty());
    let latest = latest_attempts(&journal);
    let values: Vec<Value> = latest.into_values().collect();
    assert_eq!(
        values
            .iter()
            .map(|value| (value["number"].clone(), value["status"].clone()))
            .collect::<Vec<_>>(),
        vec![
            (json!(1), json!("succeeded")),
            (json!(1), json!("succeeded"))
        ]
    );
    for attempt in values {
        assert_eq!(attempt["usage"], json!({"input": 13, "output": 5}));
    }
    owner.close().await;
}

/// 一个在日志出现 pending attempt 后一直停在到期之后的时钟。
///
/// 期限在登记后、发送前到期;旧实现用 invocation 资格复核写失败终态,会被
/// 同一份已过期资格再次拒绝而留下 pending,因此本用例能区分两种收尾路径。
struct JumpClock {
    base: i64,
    jump: i64,
    journal: PathBuf,
    expired: AtomicBool,
}

impl JumpClock {
    fn now(&self) -> i64 {
        if journal_has_pending(&self.journal) {
            self.expired.store(true, Ordering::SeqCst);
        }
        if self.expired.load(Ordering::SeqCst) {
            self.base + self.jump
        } else {
            self.base
        }
    }
}

struct RestoreClock(Arc<Clock>);

impl Drop for RestoreClock {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.0));
    }
}
