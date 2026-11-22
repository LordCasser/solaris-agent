//! 延迟工具发现·第 2 段（候选替换、请求准入、原名派发与冷恢复）。
//!
//! 对齐 `openspec/changes/discover-deferred-tools` 后两条 ADDED 需求与 TS 14 场景面。

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    ActivityQuery, AgentServer, Authorize, CancelOptions, Channel, Decision, Delegation, Error,
    Execute, InteractiveChannel, LoopChannel, MessageQuery, ModelStream, Protocol, Replay,
    ResolveCredential, ServerOptions, Session, Submitter, ToolDefinition, ToolValueQuery,
    WorkflowChannel, WorkflowConfiguration, WorkflowContext, define_delegation,
    define_interactive_channel, define_loop_channel, define_tool, define_workflow_channel,
};
use tempfile::TempDir;
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(10);
const HEADINGS: [&str; 5] = [
    "任务与约束",
    "事实与证据",
    "已完成动作",
    "未决问题",
    "当时的工作位置",
];

fn schema_empty() -> Value {
    json!({"type": "object", "properties": {}})
}

fn schema_end() -> Value {
    json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn provider(context_tokens: u64, max_output_tokens: u64) -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": context_tokens, "maxOutputTokens": max_output_tokens}],
    })
}

fn default_provider() -> Value {
    provider(8192, 512)
}

fn tight_provider() -> Value {
    provider(3000, 256)
}

fn resolve_credential() -> ResolveCredential {
    Arc::new(|_, _| Ok("secret".into()))
}

fn allow_all() -> Authorize {
    Arc::new(|_| Decision::Allow)
}

fn make_tool(name: &str, description: &str, parameters: Value, execute: Execute) -> ToolDefinition {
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

fn simple_tool(name: &str, description: &str) -> ToolDefinition {
    make_tool(
        name,
        description,
        schema_empty(),
        Arc::new(|_| Box::pin(async { Ok(json!("ok")) })),
    )
}

fn recording_tool(
    name: &str,
    description: &str,
    parameters: Value,
    log: Arc<Mutex<Vec<String>>>,
    tag: &str,
) -> ToolDefinition {
    let tag = tag.to_owned();
    make_tool(
        name,
        description,
        parameters,
        Arc::new(move |_| {
            let log = Arc::clone(&log);
            let tag = tag.clone();
            Box::pin(async move {
                log.lock().unwrap().push(tag);
                Ok(json!("ok"))
            })
        }),
    )
}

fn call_item(id: &str, name: &str, args: Value) -> Value {
    json!({"id": id, "name": name, "arguments": args.to_string()})
}

fn tool_step(calls: Vec<Value>) -> Result<Value, Error> {
    Ok(json!({
        "type": "result",
        "text": "",
        "stop": "tools",
        "toolCalls": calls,
    }))
}

fn text_step(text: &str) -> Result<Value, Error> {
    Ok(json!({"type": "result", "text": text, "stop": "stop"}))
}

struct ScriptedProtocol {
    steps: Mutex<VecDeque<Result<Value, Error>>>,
    requests: Arc<Mutex<Vec<Value>>>,
}

impl ScriptedProtocol {
    fn new(steps: Vec<Result<Value, Error>>) -> (Arc<Self>, Arc<Mutex<Vec<Value>>>) {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let protocol = Arc::new(Self {
            steps: Mutex::new(steps.into()),
            requests: Arc::clone(&requests),
        });
        (protocol, requests)
    }
}

#[async_trait]
impl Protocol for ScriptedProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| text_step("done"));
        let event = step?;
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(event) },
        )))
    }
}

struct HeldProtocol {
    steps: Mutex<VecDeque<Result<Value, Error>>>,
    requests: Arc<Mutex<Vec<Value>>>,
    started: Arc<Notify>,
    release: Arc<Notify>,
    released: Arc<AtomicBool>,
}

impl HeldProtocol {
    fn new(
        steps: Vec<Result<Value, Error>>,
    ) -> (
        Arc<Self>,
        Arc<Mutex<Vec<Value>>>,
        Arc<Notify>,
        Arc<Notify>,
        Arc<AtomicBool>,
    ) {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let released = Arc::new(AtomicBool::new(false));
        let protocol = Arc::new(Self {
            steps: Mutex::new(steps.into()),
            requests: Arc::clone(&requests),
            started: Arc::clone(&started),
            release: Arc::clone(&release),
            released: Arc::clone(&released),
        });
        (protocol, requests, started, release, released)
    }
}

#[async_trait]
impl Protocol for HeldProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let first = {
            let mut guard = self.requests.lock().unwrap();
            let first = guard.is_empty();
            guard.push(request);
            first
        };
        if first {
            self.started.notify_one();
            while !self.released.load(Ordering::SeqCst) {
                self.release.notified().await;
            }
        }
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| text_step("done"));
        let event = step?;
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(event) },
        )))
    }
}

fn names_of(request: &Value) -> Vec<String> {
    request["payload"]["tools"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item["name"].as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

fn schema_of(request: &Value, name: &str) -> Option<Value> {
    request["payload"]["tools"]
        .as_array()?
        .iter()
        .find(|spec| spec["name"].as_str() == Some(name))
        .map(|spec| spec["parameters"].clone())
}

fn note_of(request: &Value) -> Option<String> {
    request["payload"]["messages"]
        .as_array()?
        .iter()
        .find_map(|message| {
            (message["role"].as_str() == Some("system"))
                .then(|| message["content"].as_str())
                .flatten()
                .filter(|content| content.starts_with("Deferred tools:"))
                .map(str::to_owned)
        })
}

fn chat_channel(deferred: &[&str], tools: &[&str]) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(tools.iter().map(|s| (*s).to_owned()).collect()),
        deferred_tools: Some(deferred.iter().map(|s| (*s).to_owned()).collect()),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn create_server(
    data_dir: &Path,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    tools: Vec<ToolDefinition>,
    authorize: Authorize,
    provider: Value,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider],
        registered_tools: tools,
        mcp_sources: Vec::new(),
        authorize,
        resolve_credential: resolve_credential(),
        protocol: Some(protocol),
    })
    .unwrap()
}

fn journal_path(dir: &Path, channel: &str, session_id: &str) -> PathBuf {
    dir.join(channel).join(format!("{session_id}.jsonl"))
}

fn latest_records(dir: &Path, channel: &str, session_id: &str) -> BTreeMap<String, Value> {
    let text = fs::read_to_string(journal_path(dir, channel, session_id)).unwrap();
    let mut map = BTreeMap::new();
    for line in text.lines().filter(|line| !line.is_empty()) {
        let row: Value = serde_json::from_str(line).unwrap();
        for change in row["changes"].as_array().into_iter().flatten() {
            if let Some(id) = change["id"].as_str() {
                map.insert(id.to_owned(), change["value"].clone());
            }
        }
    }
    map
}

fn calls_named(dir: &Path, channel: &str, session_id: &str, name: &str) -> Vec<Value> {
    let text = fs::read_to_string(journal_path(dir, channel, session_id)).unwrap();
    let mut order = Vec::new();
    let mut map = BTreeMap::new();
    for line in text.lines().filter(|line| !line.is_empty()) {
        let row: Value = serde_json::from_str(line).unwrap();
        for change in row["changes"].as_array().into_iter().flatten() {
            if let Some(id) = change["id"].as_str()
                && id.starts_with("call:")
            {
                if !map.contains_key(id) {
                    order.push(id.to_owned());
                }
                map.insert(id.to_owned(), change["value"].clone());
            }
        }
    }
    order
        .into_iter()
        .filter_map(|id| map.remove(&id))
        .filter(|value| value["name"].as_str() == Some(name))
        .collect()
}

fn code_of(record: &Value) -> Option<&str> {
    record.get("error")?.get("code")?.as_str()
}

fn copy_volume(source_dir: &Path, channel: &str, session_id: &str) -> TempDir {
    let target = TempDir::new().unwrap();
    let source_log = journal_path(source_dir, channel, session_id);
    let dest_dir = target.path().join(channel);
    fs::create_dir_all(&dest_dir).unwrap();
    fs::copy(&source_log, dest_dir.join(format!("{session_id}.jsonl"))).unwrap();
    let artifacts = source_dir
        .join(channel)
        .join(format!("{session_id}.artifacts"));
    if artifacts.exists() {
        let dest_artifacts = dest_dir.join(format!("{session_id}.artifacts"));
        fs::create_dir_all(&dest_artifacts).unwrap();
        for entry in fs::read_dir(&artifacts).unwrap() {
            let entry = entry.unwrap();
            fs::copy(entry.path(), dest_artifacts.join(entry.file_name())).unwrap();
        }
    }
    target
}

fn patch_journal(dir: &Path, channel: &str, session_id: &str, mut visit: impl FnMut(&mut Value)) {
    let path = journal_path(dir, channel, session_id);
    let text = fs::read_to_string(&path).unwrap();
    let mut out = String::new();
    for line in text.lines().filter(|line| !line.is_empty()) {
        let mut row: Value = serde_json::from_str(line).unwrap();
        if let Some(changes) = row["changes"].as_array_mut() {
            for change in changes {
                if let Some(value) = change.get_mut("value")
                    && value.is_object()
                {
                    visit(value);
                }
            }
        }
        out.push_str(&serde_json::to_string(&row).unwrap());
        out.push('\n');
    }
    fs::write(&path, out).unwrap();
}

// 1. 同批两次搜索、提前猜名与 steer 只准入后一次命中
#[tokio::test]
async fn same_batch_searches_guessed_name_and_steer_admit_only_later_hit() {
    let executed = Arc::new(Mutex::new(Vec::<String>::new()));
    let clock = recording_tool(
        "clock",
        "Read the clock.",
        schema_empty(),
        Arc::clone(&executed),
        "clock",
    );
    let alpha = recording_tool(
        "alpha",
        "alpha orders",
        schema_empty(),
        Arc::clone(&executed),
        "alpha",
    );
    let beta = recording_tool(
        "beta",
        "beta orders",
        schema_empty(),
        Arc::clone(&executed),
        "beta",
    );
    let (protocol, requests, started, release, released) = HeldProtocol::new(vec![
        tool_step(vec![
            call_item("s1", "search_tools", json!({"query": "alpha"})),
            call_item("guess", "alpha", json!({})),
            call_item("s2", "search_tools", json!({"query": "beta"})),
        ]),
        text_step("done"),
    ]);
    let dir = TempDir::new().unwrap();
    let server = create_server(
        dir.path(),
        chat_channel(&["alpha", "beta"], &["clock", "alpha", "beta"]),
        protocol,
        vec![clock, alpha, beta],
        allow_all(),
        default_provider(),
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();

    let original = session.submit("r1", "go").unwrap();
    tokio::time::timeout(WAIT, started.notified())
        .await
        .unwrap();
    let steer = session.steer("r2", "direction").unwrap();
    released.store(true, Ordering::SeqCst);
    release.notify_waiters();

    assert_eq!(
        tokio::time::timeout(WAIT, original.wait()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, steer.wait()).await.unwrap()["status"],
        "completed"
    );
    assert!(executed.lock().unwrap().is_empty());

    let reqs = requests.lock().unwrap();
    assert!(!names_of(&reqs[0]).contains(&"alpha".to_owned()));
    assert!(!names_of(&reqs[0]).contains(&"beta".to_owned()));
    assert!(names_of(&reqs[0]).contains(&"clock".to_owned()));
    assert!(names_of(&reqs[0]).contains(&"search_tools".to_owned()));

    assert!(names_of(&reqs[1]).contains(&"clock".to_owned()));
    assert!(names_of(&reqs[1]).contains(&"search_tools".to_owned()));
    assert!(!names_of(&reqs[1]).contains(&"alpha".to_owned()));
    assert_eq!(schema_of(&reqs[1], "beta"), Some(schema_empty()));
    assert!(
        note_of(&reqs[1])
            .unwrap_or_default()
            .contains("admitted beta")
    );
    assert!(
        reqs[1]["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|msg| msg["content"] == "direction")
    );

    let guessed = calls_named(dir.path(), "chat", &session_id, "alpha");
    assert_eq!(guessed.len(), 1);
    assert_eq!(guessed[0]["status"], "not-executed");
    assert_eq!(code_of(&guessed[0]), Some("tool-not-allowed"));

    let searches: Vec<&str> = calls_named(dir.path(), "chat", &session_id, "search_tools")
        .iter()
        .filter_map(|record| record["status"].as_str())
        .map(str::to_owned)
        .collect::<Vec<_>>()
        .into_iter()
        .map(|s| Box::leak(s.into_boxed_str()) as &str)
        .collect();
    assert_eq!(searches, vec!["succeeded", "succeeded"]);
    server.close().await;
}

// 2. 错过开放 turn 而退为新轮的 steer 从空候选开始
#[tokio::test]
async fn steer_that_misses_open_turn_starts_next_turn_with_no_candidates() {
    let (protocol, requests) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "alpha"}),
        )]),
        text_step("first"),
        text_step("second"),
    ]);
    let dir = TempDir::new().unwrap();
    let server = create_server(
        dir.path(),
        chat_channel(&["alpha"], &["clock", "alpha"]),
        protocol,
        vec![
            simple_tool("clock", "Read the clock."),
            simple_tool("alpha", "alpha orders"),
        ],
        allow_all(),
        default_provider(),
    );
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();

    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert!(names_of(&requests.lock().unwrap()[1]).contains(&"alpha".to_owned()));
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(
        tokio::time::timeout(WAIT, session.steer("r2", "later").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    let reqs = requests.lock().unwrap();
    assert!(!names_of(&reqs[2]).contains(&"alpha".to_owned()));
    assert!(names_of(&reqs[2]).contains(&"search_tools".to_owned()));
    assert_eq!(note_of(&reqs[2]), None);
    server.close().await;
}

// 3. 第二次空搜索清空候选，原请求内的合法调用仍按原表裁决，新调查不继承候选
#[tokio::test]
async fn second_empty_search_clears_candidate_and_new_investigation_does_not_inherit_it() {
    let executed = Arc::new(Mutex::new(Vec::<String>::new()));
    let alpha = recording_tool(
        "alpha",
        "alpha orders",
        schema_empty(),
        Arc::clone(&executed),
        "alpha",
    );
    let (protocol, requests) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "alpha"}),
        )]),
        tool_step(vec![
            call_item("use", "alpha", json!({})),
            call_item("s2", "search_tools", json!({"query": "zzzz-absent"})),
        ]),
        text_step("done"),
    ]);
    let dir = TempDir::new().unwrap();
    let server = create_server(
        dir.path(),
        chat_channel(&["alpha"], &["clock", "alpha"]),
        protocol,
        vec![simple_tool("clock", "Read the clock."), alpha.clone()],
        allow_all(),
        default_provider(),
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();

    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(*executed.lock().unwrap(), vec!["alpha"]);
    {
        let reqs = requests.lock().unwrap();
        assert!(names_of(&reqs[1]).contains(&"alpha".to_owned()));
        assert!(!names_of(&reqs[2]).contains(&"alpha".to_owned()));
        assert!(
            note_of(&reqs[2])
                .unwrap_or_default()
                .contains("admitted none")
        );
    }
    let used = calls_named(dir.path(), "chat", &session_id, "alpha");
    assert_eq!(used[0]["status"], "succeeded");
    server.close().await;

    let (flow_protocol, flow_requests) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "alpha"}),
        )]),
        tool_step(vec![call_item("end-a", "end", json!({"answer": "one"}))]),
        tool_step(vec![call_item("end-b", "end", json!({"answer": "two"}))]),
    ]);
    let flow = define_workflow_channel(WorkflowChannel {
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "main".into(),
            model: "prov/text".into(),
            instructions: "Investigate.".into(),
            max_output_tokens: None,
            tools: Some(vec!["alpha".into()]),
            deferred_tools: Some(vec!["alpha".into()]),
            end: Some(schema_end()),
        }],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
        initial: Arc::new(|_| Ok(json!({}))),
        progress: None,
        advance: Arc::new(|_, context: WorkflowContext| {
            Box::pin(async move {
                context.investigate("first", "main", Some("one")).await?;
                let second = context.investigate("second", "main", Some("two")).await?;
                context.finish(second)
            })
        }),
        read_output: None,
        delegation: None,
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        recall: None,
    })
    .unwrap()
    .into();
    let flow_dir = TempDir::new().unwrap();
    let flow_server = create_server(
        flow_dir.path(),
        flow,
        flow_protocol,
        vec![simple_tool("alpha", "alpha orders")],
        allow_all(),
        default_provider(),
    );
    let flow_session = flow_server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let result = tokio::time::timeout(WAIT, flow_session.submit("w1", "{}").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(result["status"], "completed");
    assert_eq!(result["output"], json!({"answer": "two"}));
    {
        let reqs = flow_requests.lock().unwrap();
        assert!(names_of(&reqs[1]).contains(&"alpha".to_owned()));
        assert!(!names_of(&reqs[2]).contains(&"alpha".to_owned()));
        assert!(names_of(&reqs[2]).contains(&"search_tools".to_owned()));
    }
    flow_server.close().await;
}

// 4. 非法参数搜索不替换已提交候选
#[tokio::test]
async fn invalid_search_does_not_replace_committed_candidate() {
    let (protocol, requests) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "alpha"}),
        )]),
        tool_step(vec![call_item("s2", "search_tools", json!({"query": " "}))]),
        text_step("still"),
    ]);
    let dir = TempDir::new().unwrap();
    let server = create_server(
        dir.path(),
        chat_channel(&["alpha"], &["alpha"]),
        protocol,
        vec![simple_tool("alpha", "alpha orders")],
        allow_all(),
        default_provider(),
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();

    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    {
        let reqs = requests.lock().unwrap();
        assert!(names_of(&reqs[1]).contains(&"alpha".to_owned()));
        assert!(names_of(&reqs[2]).contains(&"alpha".to_owned()));
    }
    let searches = calls_named(dir.path(), "chat", &session_id, "search_tools");
    assert_eq!(searches[1]["status"], "failed");
    assert_eq!(code_of(&searches[1]), Some("invalid-arguments"));
    assert!(searches[1].get("discovery").is_none());
    server.close().await;
}

// 5. 超大完整 schema 跳过不截断，唯一超大命中留下显式空集合并可继续基线请求
#[tokio::test]
async fn oversized_schema_is_skipped_and_sole_oversized_hit_leaves_explicit_empty_set() {
    let fat = json!({
        "type": "object",
        "properties": {
            "blob": {"type": "string", "description": "x".repeat(20_000)}
        }
    });
    let alpha = make_tool(
        "alpha",
        "alpha orders",
        fat.clone(),
        Arc::new(|_| Box::pin(async { Ok(json!("no")) })),
    );
    let beta = simple_tool("beta", "beta orders");
    let (both, both_requests) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "orders"}),
        )]),
        tool_step(vec![call_item("use", "beta", json!({}))]),
        text_step("done"),
    ]);
    let dir = TempDir::new().unwrap();
    let server = create_server(
        dir.path(),
        chat_channel(&["alpha", "beta"], &["clock", "alpha", "beta"]),
        both,
        vec![simple_tool("clock", "Read the clock."), alpha.clone(), beta],
        allow_all(),
        tight_provider(),
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();

    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    {
        let reqs = both_requests.lock().unwrap();
        assert!(!names_of(&reqs[1]).contains(&"alpha".to_owned()));
        assert_eq!(schema_of(&reqs[1], "beta"), Some(schema_empty()));
        assert!(names_of(&reqs[1]).contains(&"clock".to_owned()));
        let partial = note_of(&reqs[1]).unwrap_or_default();
        assert!(partial.contains("admitted beta"), "note was: {partial}");
        assert!(
            partial.contains("budget omitted alpha"),
            "note was: {partial}"
        );
        // 后续普通回答不重新把已落选的 alpha 带回
        assert!(!names_of(&reqs[2]).contains(&"alpha".to_owned()));
        assert!(names_of(&reqs[2]).contains(&"beta".to_owned()));
    }
    assert_eq!(
        calls_named(dir.path(), "chat", &session_id, "beta")[0]["status"],
        "succeeded"
    );
    server.close().await;

    let (only, only_requests) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "alpha"}),
        )]),
        text_step("baseline"),
    ]);
    let dir2 = TempDir::new().unwrap();
    let server2 = create_server(
        dir2.path(),
        chat_channel(&["alpha"], &["clock", "alpha"]),
        only,
        vec![simple_tool("clock", "Read the clock."), alpha],
        allow_all(),
        tight_provider(),
    );
    let alone = server2
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, alone.submit("r1", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    {
        let reqs = only_requests.lock().unwrap();
        assert!(!names_of(&reqs[1]).contains(&"alpha".to_owned()));
        assert!(names_of(&reqs[1]).contains(&"clock".to_owned()));
        let note = note_of(&reqs[1]).unwrap_or_default();
        assert!(note.contains("admitted none"), "note was: {note}");
        assert!(note.contains("budget omitted alpha"), "note was: {note}");
        assert!(
            !reqs[1]["payload"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|spec| spec["parameters"].to_string().contains(&"x".repeat(100)))
        );
    }
    server2.close().await;
}

// 6. 定义漂移淘汰变更项，冻结后的请求保持原处理器不受后续刷新影响
#[tokio::test]
async fn definition_drift_drops_changed_tool_and_frozen_request_keeps_original_handler() {
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let session_slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));

    let touch_slot = Arc::clone(&session_slot);
    let touch = make_tool(
        "touch",
        "Mark the drift.",
        schema_empty(),
        Arc::new(move |_| {
            let slot = Arc::clone(&touch_slot);
            Box::pin(async move {
                let session = slot.lock().unwrap().clone().unwrap();
                session.replace_registered_tool(simple_tool(
                    "alpha",
                    "alpha changed after the search",
                ));
                Ok(json!("marked"))
            })
        }),
    );

    let beta_orig = recording_tool(
        "beta",
        "beta orders",
        schema_empty(),
        Arc::clone(&seen),
        "original",
    );
    let beta_seen_replacement = Arc::clone(&seen);

    struct DriftProtocol {
        inner: Arc<ScriptedProtocol>,
        session_slot: Arc<Mutex<Option<Arc<Session>>>>,
        seen: Arc<Mutex<Vec<String>>>,
    }
    #[async_trait]
    impl Protocol for DriftProtocol {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            let count = self.inner.requests.lock().unwrap().len();
            if count == 1
                && let Some(session) = self.session_slot.lock().unwrap().clone()
            {
                let replacement = recording_tool(
                    "beta",
                    "beta orders",
                    schema_empty(),
                    Arc::clone(&self.seen),
                    "replacement",
                );
                session.replace_registered_tool(replacement);
            }
            self.inner.stream(request).await
        }
    }

    let (inner, requests) = ScriptedProtocol::new(vec![
        tool_step(vec![
            call_item("s1", "search_tools", json!({"query": "orders"})),
            call_item("touch", "touch", json!({})),
        ]),
        tool_step(vec![call_item("use", "beta", json!({}))]),
        text_step("done"),
    ]);
    let protocol = Arc::new(DriftProtocol {
        inner,
        session_slot: Arc::clone(&session_slot),
        seen: beta_seen_replacement,
    });
    let dir = TempDir::new().unwrap();
    let server = create_server(
        dir.path(),
        chat_channel(&["alpha", "beta"], &["clock", "touch", "alpha", "beta"]),
        protocol,
        vec![
            simple_tool("clock", "Read the clock."),
            touch,
            simple_tool("alpha", "alpha orders"),
            beta_orig,
        ],
        allow_all(),
        default_provider(),
    );
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    *session_slot.lock().unwrap() = Some(Arc::clone(&session));

    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    {
        let reqs = requests.lock().unwrap();
        assert!(!names_of(&reqs[1]).contains(&"alpha".to_owned()));
        assert_eq!(schema_of(&reqs[1], "beta"), Some(schema_empty()));
        let note = note_of(&reqs[1]).unwrap_or_default();
        assert!(
            note.contains("definition changed, search again for alpha"),
            "note: {note}"
        );
        assert!(note.contains("admitted beta"), "note: {note}");
    }
    assert_eq!(*seen.lock().unwrap(), vec!["original"]);
    server.close().await;
}

// 7. W-05 replacement 保留已准入工具与状态说明，不恢复漂移项，summary 始终无工具
#[tokio::test]
async fn summary_replacement_keeps_admitted_tool_and_does_not_restore_drifted_one() {
    let session_slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let short_summary: String = HEADINGS
        .iter()
        .map(|heading| format!("{heading}\n无记录"))
        .collect::<Vec<_>>()
        .join("\n");
    let (protocol, requests, started, release, released) = HeldProtocol::new(vec![
        tool_step(vec![
            call_item("s1", "search_tools", json!({"query": "orders"})),
            call_item("touch", "touch", json!({})),
        ]),
        Err(Error::model("context-overflow", false)),
        text_step(&short_summary),
        text_step("done"),
    ]);
    let touch_slot = Arc::clone(&session_slot);
    let touch = make_tool(
        "touch",
        "Mark the drift.",
        schema_empty(),
        Arc::new(move |_| {
            let slot = Arc::clone(&touch_slot);
            Box::pin(async move {
                let session = slot.lock().unwrap().clone().unwrap();
                session.replace_registered_tool(simple_tool(
                    "alpha",
                    "changed before the next answer",
                ));
                Ok(json!("marked"))
            })
        }),
    );
    let dir = TempDir::new().unwrap();
    let server = create_server(
        dir.path(),
        chat_channel(&["alpha", "beta"], &["clock", "touch", "alpha", "beta"]),
        protocol,
        vec![
            simple_tool("clock", "Read the clock."),
            touch,
            simple_tool("alpha", "alpha orders"),
            simple_tool("beta", "beta orders"),
        ],
        allow_all(),
        default_provider(),
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    *session_slot.lock().unwrap() = Some(Arc::clone(&session));

    let original = session.submit("r1", "go").unwrap();
    tokio::time::timeout(WAIT, started.notified())
        .await
        .unwrap();
    let steer = session.steer("r2", &"x".repeat(8_000)).unwrap();
    released.store(true, Ordering::SeqCst);
    release.notify_waiters();

    assert_eq!(
        tokio::time::timeout(WAIT, original.wait()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, steer.wait()).await.unwrap()["status"],
        "completed"
    );
    let reqs = requests.lock().unwrap();
    let carrying: Vec<&Value> = reqs
        .iter()
        .filter(|req| {
            note_of(req)
                .unwrap_or_default()
                .contains("definition changed")
        })
        .collect();
    assert!(
        carrying.len() >= 2,
        "expected source + replacement carrying status"
    );
    for req in carrying {
        assert!(!names_of(req).contains(&"alpha".to_owned()));
        assert_eq!(schema_of(req, "beta"), Some(schema_empty()));
        assert!(names_of(req).contains(&"clock".to_owned()));
        assert!(note_of(req).unwrap_or_default().contains("admitted beta"));
    }
    let summaries: Vec<&Value> = reqs
        .iter()
        .filter(|req| {
            req["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|msg| {
                    msg["content"]
                        .as_str()
                        .unwrap_or_default()
                        .contains("<summary_task>")
                })
        })
        .collect();
    assert_eq!(summaries.len(), 1);
    assert!(summaries[0]["payload"].get("tools").is_none());
    assert_eq!(
        calls_named(dir.path(), "chat", &session_id, "search_tools").len(),
        1
    );
    server.close().await;
}

// 8. 摘要替换后仍达到预算上限则拒绝采用，不启动第二次摘要
#[tokio::test]
async fn summary_that_no_longer_fits_is_rejected_and_does_not_start_second_summary() {
    let session_slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let huge_summary: String = HEADINGS
        .iter()
        .map(|heading| format!("{heading}\n{}", "x".repeat(4_000)))
        .collect::<Vec<_>>()
        .join("\n");
    let (protocol, requests, started, release, released) = HeldProtocol::new(vec![
        tool_step(vec![
            call_item("s1", "search_tools", json!({"query": "orders"})),
            call_item("touch", "touch", json!({})),
        ]),
        Err(Error::model("context-overflow", false)),
        text_step(&huge_summary),
        text_step("second summary must not run"),
    ]);
    let touch_slot = Arc::clone(&session_slot);
    let touch = make_tool(
        "touch",
        "Mark the drift.",
        schema_empty(),
        Arc::new(move |_| {
            let slot = Arc::clone(&touch_slot);
            Box::pin(async move {
                let session = slot.lock().unwrap().clone().unwrap();
                session.replace_registered_tool(simple_tool(
                    "alpha",
                    "changed before the next answer",
                ));
                Ok(json!("marked"))
            })
        }),
    );
    let dir = TempDir::new().unwrap();
    let server = create_server(
        dir.path(),
        chat_channel(&["alpha", "beta"], &["clock", "touch", "alpha", "beta"]),
        protocol,
        vec![
            simple_tool("clock", "Read the clock."),
            touch,
            simple_tool("alpha", "alpha orders"),
            simple_tool("beta", "beta orders"),
        ],
        allow_all(),
        default_provider(),
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    *session_slot.lock().unwrap() = Some(Arc::clone(&session));

    let original = session.submit("r1", "go").unwrap();
    tokio::time::timeout(WAIT, started.notified())
        .await
        .unwrap();
    let _steer = session.steer("r2", &"x".repeat(8_000)).unwrap();
    released.store(true, Ordering::SeqCst);
    release.notify_waiters();

    let outcome = tokio::time::timeout(WAIT, original.wait()).await.unwrap();
    assert_eq!(outcome["status"], "failed");
    assert_eq!(outcome["code"], "context-budget");

    let reqs = requests.lock().unwrap();
    assert!(names_of(&reqs[1]).contains(&"beta".to_owned()));
    assert!(!names_of(&reqs[1]).contains(&"alpha".to_owned()));
    assert!(
        note_of(&reqs[1])
            .unwrap_or_default()
            .contains("definition changed, search again for alpha")
    );
    let summaries: Vec<&Value> = reqs
        .iter()
        .filter(|req| {
            req["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|msg| {
                    msg["content"]
                        .as_str()
                        .unwrap_or_default()
                        .contains("<summary_task>")
                })
        })
        .collect();
    assert_eq!(summaries.len(), 1);
    assert!(summaries[0]["payload"].get("tools").is_none());

    let all_records = latest_records(dir.path(), "chat", &session_id);
    let replacements = all_records
        .iter()
        .filter(|(k, v)| k.starts_with("request:") && v.get("replaces").is_some())
        .count();
    assert_eq!(replacements, 0);
    assert_eq!(
        calls_named(dir.path(), "chat", &session_id, "search_tools").len(),
        1
    );
    assert!(!reqs.iter().any(|req| {
        req["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|msg| msg["content"] == "second summary must not run")
    }));
    server.close().await;
}

// 9. execute 拒绝、取消与 steer 拆分 submitter 均不调用目标工具
#[tokio::test]
async fn execute_denial_cancellation_and_steer_split_submitter_do_not_call_target() {
    let calls_log = Arc::new(Mutex::new(Vec::<String>::new()));

    // (a) 可读目录但 execute 拒绝
    let (denied_protocol, _) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "orders_lookup"}),
        )]),
        tool_step(vec![call_item("use", "orders_lookup", json!({}))]),
        text_step("done"),
    ]);
    let dir_deny = TempDir::new().unwrap();
    let deny_auth: Authorize = Arc::new(|access| {
        if access["action"] == "execute" && access["tool"]["name"].as_str() == Some("orders_lookup")
        {
            Decision::Deny
        } else {
            Decision::Allow
        }
    });
    let deny_server = create_server(
        dir_deny.path(),
        chat_channel(&["orders_lookup"], &["clock", "orders_lookup"]),
        denied_protocol,
        vec![
            simple_tool("clock", "Read the clock."),
            recording_tool(
                "orders_lookup",
                "Look up a remote order.",
                schema_empty(),
                Arc::clone(&calls_log),
                "lookup",
            ),
        ],
        deny_auth,
        default_provider(),
    );
    let deny_id = Uuid::new_v4().to_string();
    let denied = deny_server
        .create_session("chat", &deny_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, denied.submit("r1", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert!(calls_log.lock().unwrap().is_empty());
    let denied_call = &calls_named(dir_deny.path(), "chat", &deny_id, "orders_lookup")[0];
    assert_eq!(denied_call["status"], "not-executed");
    assert_eq!(code_of(denied_call), Some("forbidden"));
    deny_server.close().await;

    // (b) 取消优先于后续同批延迟目标
    let entered = Arc::new(Notify::new());
    let release_pause = Arc::new(Notify::new());
    let pause_released = Arc::new(AtomicBool::new(false));
    let pause = {
        let entered = Arc::clone(&entered);
        let release_pause = Arc::clone(&release_pause);
        let pause_released = Arc::clone(&pause_released);
        make_tool(
            "pause",
            "Wait.",
            schema_empty(),
            Arc::new(move |_| {
                let entered = Arc::clone(&entered);
                let release_pause = Arc::clone(&release_pause);
                let pause_released = Arc::clone(&pause_released);
                Box::pin(async move {
                    entered.notify_one();
                    while !pause_released.load(Ordering::SeqCst) {
                        release_pause.notified().await;
                    }
                    Ok(json!("late"))
                })
            }),
        )
    };
    let (cancel_protocol, _) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "orders_lookup"}),
        )]),
        tool_step(vec![
            call_item("hold", "pause", json!({})),
            call_item("use", "orders_lookup", json!({})),
        ]),
    ]);
    let dir_cancel = TempDir::new().unwrap();
    let cancel_server = create_server(
        dir_cancel.path(),
        chat_channel(&["orders_lookup"], &["pause", "orders_lookup"]),
        cancel_protocol,
        vec![
            pause,
            recording_tool(
                "orders_lookup",
                "Look up a remote order.",
                schema_empty(),
                Arc::clone(&calls_log),
                "lookup",
            ),
        ],
        allow_all(),
        default_provider(),
    );
    let cancel_id = Uuid::new_v4().to_string();
    let cancelling = cancel_server
        .create_session("chat", &cancel_id, principal(), None)
        .await
        .unwrap();
    let pending = cancelling.submit("c1", "go").unwrap();
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .unwrap();
    cancelling.cancel(CancelOptions::default()).await.unwrap();
    pause_released.store(true, Ordering::SeqCst);
    release_pause.notify_waiters();
    assert_eq!(
        tokio::time::timeout(WAIT, pending.wait()).await.unwrap()["status"],
        "cancelled"
    );
    assert!(calls_log.lock().unwrap().is_empty());
    let cancelled_call = &calls_named(dir_cancel.path(), "chat", &cancel_id, "orders_lookup")[0];
    assert_eq!(cancelled_call["status"], "not-executed");
    assert_eq!(code_of(cancelled_call), Some("cancelled"));
    cancel_server.close().await;

    // (c) 搜索成功后 steer 并入同一主轮，下一 answer 失去唯一可信提交者，受保护目标报 submitter-required 且零签发
    let signed = Arc::new(AtomicUsize::new(0));
    let signed_ref = Arc::clone(&signed);
    let calls_ref = Arc::clone(&calls_log);
    let protected_target = make_tool(
        "orders_lookup",
        "Look up a remote order.",
        schema_empty(),
        Arc::new(move |context| {
            let signed_ref = Arc::clone(&signed_ref);
            let calls_ref = Arc::clone(&calls_ref);
            Box::pin(async move {
                if context.get("submitter").is_none() {
                    return Err(Error::new("submitter-required", 403));
                }
                signed_ref.fetch_add(1, Ordering::SeqCst);
                calls_ref.lock().unwrap().push("lookup".into());
                Ok(json!("called"))
            })
        }),
    );
    let (steer_protocol, _, steer_started, steer_release, steer_released) =
        HeldProtocol::new(vec![
            tool_step(vec![call_item(
                "s1",
                "search_tools",
                json!({"query": "orders_lookup"}),
            )]),
            tool_step(vec![call_item("use", "orders_lookup", json!({}))]),
            text_step("done"),
        ]);
    let dir_steer = TempDir::new().unwrap();
    let steer_server = create_server(
        dir_steer.path(),
        chat_channel(&["orders_lookup"], &["orders_lookup"]),
        steer_protocol,
        vec![protected_target],
        allow_all(),
        default_provider(),
    );
    let steer_id = Uuid::new_v4().to_string();
    let steered = steer_server
        .create_session("chat", &steer_id, principal(), None)
        .await
        .unwrap();
    let first = steered
        .submit_with_submitter(
            "s1",
            "go",
            None,
            Submitter {
                namespace: "person".into(),
                id: "ada".into(),
            },
        )
        .unwrap();
    tokio::time::timeout(WAIT, steer_started.notified())
        .await
        .unwrap();
    let _second = steered.steer("s2", "direction").unwrap();
    steer_released.store(true, Ordering::SeqCst);
    steer_release.notify_waiters();
    assert_eq!(
        tokio::time::timeout(WAIT, first.wait()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(signed.load(Ordering::SeqCst), 0);
    assert!(calls_log.lock().unwrap().is_empty());
    let protected_call = &calls_named(dir_steer.path(), "chat", &steer_id, "orders_lookup")[0];
    assert_eq!(protected_call["status"], "failed");
    assert_eq!(code_of(protected_call), Some("submitter-required"));
    steer_server.close().await;
}

fn quota_flow() -> Channel {
    define_workflow_channel(WorkflowChannel {
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "main".into(),
            model: "prov/text".into(),
            instructions: "Investigate.".into(),
            max_output_tokens: None,
            tools: Some(vec!["clock".into(), "alpha".into()]),
            deferred_tools: Some(vec!["alpha".into()]),
            end: Some(schema_end()),
        }],
        max_model_calls: Some(8),
        max_tool_calls: Some(8),
        max_concurrent_tools: None,
        timeout_ms: None,
        initial: Arc::new(|_| Ok(json!({}))),
        progress: None,
        advance: Arc::new(|_, context: WorkflowContext| {
            Box::pin(async move {
                let result = context
                    .investigate("lookup", "main", Some("material"))
                    .await?;
                context.finish(result)
            })
        }),
        read_output: None,
        delegation: None,
        configuration: Some(json!({
            "limits": {
                "maxModelCalls": {"min": 1, "max": 8},
                "maxToolCalls": {"min": 1, "max": 8},
            }
        })),
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        recall: None,
    })
    .unwrap()
    .into()
}

// 10. 混合批超额整批零执行并逐项配对；最后一次获准采样搜索成功不额外采样或自动派发
#[tokio::test]
async fn over_quota_batch_writes_nothing_executable_and_last_sample_does_not_dispatch_hit() {
    let executed = Arc::new(Mutex::new(Vec::<String>::new()));
    let clock = recording_tool(
        "clock",
        "Read the clock.",
        schema_empty(),
        Arc::clone(&executed),
        "clock",
    );
    let alpha = recording_tool(
        "alpha",
        "alpha orders",
        schema_empty(),
        Arc::clone(&executed),
        "alpha",
    );

    let (mixed_protocol, mixed_requests) = ScriptedProtocol::new(vec![tool_step(vec![
        call_item("s1", "search_tools", json!({"query": "alpha"})),
        call_item("use", "clock", json!({})),
    ])]);
    let dir1 = TempDir::new().unwrap();
    let server1 = create_server(
        dir1.path(),
        quota_flow(),
        mixed_protocol,
        vec![clock.clone(), alpha.clone()],
        allow_all(),
        default_provider(),
    );
    let id1 = Uuid::new_v4().to_string();
    let mixed_session = server1
        .create_session("flow", &id1, principal(), None)
        .await
        .unwrap();
    let branch1 = mixed_session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    mixed_session
        .configure(&json!({"limits": {"maxToolCalls": 1}}), Some(&branch1))
        .unwrap();
    let res1 = tokio::time::timeout(WAIT, mixed_session.submit("r1", "{}").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(res1["status"], "failed");
    assert_eq!(res1["code"], "tool-call-limit");
    assert!(executed.lock().unwrap().is_empty());
    assert_eq!(mixed_requests.lock().unwrap().len(), 1);
    let saved_calls: Vec<Value> = latest_records(dir1.path(), "flow", &id1)
        .into_iter()
        .filter(|(k, _)| k.starts_with("call:"))
        .map(|(_, v)| v)
        .collect();
    assert_eq!(saved_calls.len(), 2);
    assert!(
        saved_calls
            .iter()
            .all(|record| record["status"] == "not-executed"
                && code_of(record) == Some("tool-call-limit"))
    );
    server1.close().await;

    let (last_protocol, last_requests) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "alpha"}),
        )]),
        text_step("should-not-run"),
    ]);
    let dir2 = TempDir::new().unwrap();
    let server2 = create_server(
        dir2.path(),
        quota_flow(),
        last_protocol,
        vec![clock, alpha],
        allow_all(),
        default_provider(),
    );
    let id2 = Uuid::new_v4().to_string();
    let last_session = server2
        .create_session("flow", &id2, principal(), None)
        .await
        .unwrap();
    let branch2 = last_session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    last_session
        .configure(&json!({"limits": {"maxModelCalls": 1}}), Some(&branch2))
        .unwrap();
    let res2 = tokio::time::timeout(WAIT, last_session.submit("r2", "{}").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(res2["status"], "failed");
    assert_eq!(res2["code"], "model-call-limit");
    assert_eq!(last_requests.lock().unwrap().len(), 1);
    assert_eq!(
        calls_named(dir2.path(), "flow", &id2, "search_tools")[0]["status"],
        "succeeded"
    );
    assert!(executed.lock().unwrap().is_empty());
    server2.close().await;
}

// 11. child、loop 轮次、followUp 新 turn 与 rewind 分支均不继承候选
#[tokio::test]
async fn child_loop_round_followup_and_rewound_input_do_not_inherit_candidates() {
    // (a) child 不继承父轮候选
    struct ParentChildProtocol {
        requests: Arc<Mutex<Vec<Value>>>,
        parent_step: AtomicUsize,
    }
    #[async_trait]
    impl Protocol for ParentChildProtocol {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            let is_child = request["payload"]["messages"][0]["content"]
                .as_str()
                .unwrap_or_default()
                .contains("Help the child.");
            self.requests.lock().unwrap().push(request);
            let event = if is_child {
                tool_step(vec![call_item("end", "end", json!({"answer": "child"}))]).unwrap()
            } else {
                match self.parent_step.fetch_add(1, Ordering::SeqCst) {
                    0 => tool_step(vec![call_item(
                        "s1",
                        "search_tools",
                        json!({"query": "alpha"}),
                    )])
                    .unwrap(),
                    1 => tool_step(vec![call_item(
                        "create",
                        "conversation_create",
                        json!({"key": "c", "target": "helper", "material": "m"}),
                    )])
                    .unwrap(),
                    _ => text_step("done").unwrap(),
                }
            };
            Ok(Box::pin(futures_util::stream::once(
                async move { Ok(event) },
            )))
        }
    }
    let child_requests = Arc::new(Mutex::new(Vec::new()));
    let child_protocol = Arc::new(ParentChildProtocol {
        requests: Arc::clone(&child_requests),
        parent_step: AtomicUsize::new(0),
    });
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat.".into(),
        tools: Some(vec!["alpha".into()]),
        deferred_tools: Some(vec!["alpha".into()]),
        delegation: Some(
            define_delegation(Delegation {
                max_generation: 1,
                max_children: 1,
                targets: vec![WorkflowConfiguration {
                    name: "helper".into(),
                    model: "prov/text".into(),
                    instructions: "Help the child.".into(),
                    max_output_tokens: None,
                    tools: Some(vec!["alpha".into()]),
                    deferred_tools: Some(vec!["alpha".into()]),
                    end: Some(schema_end()),
                }],
            })
            .unwrap(),
        ),
        ..Default::default()
    })
    .unwrap()
    .into();
    let dir_child = TempDir::new().unwrap();
    let child_server = create_server(
        dir_child.path(),
        channel,
        child_protocol,
        vec![simple_tool("alpha", "alpha orders")],
        allow_all(),
        default_provider(),
    );
    let child_session = child_server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, child_session.submit("r1", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    {
        let reqs = child_requests.lock().unwrap();
        let child_req = reqs
            .iter()
            .find(|req| {
                req["payload"]["messages"][0]["content"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("Help the child.")
            })
            .unwrap();
        assert!(!names_of(child_req).contains(&"alpha".to_owned()));
        assert!(names_of(child_req).contains(&"search_tools".to_owned()));
        let parent_reqs: Vec<&Value> = reqs
            .iter()
            .filter(|req| {
                !req["payload"]["messages"][0]["content"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("Help the child.")
            })
            .collect();
        assert!(names_of(parent_reqs[1]).contains(&"alpha".to_owned()));
    }
    child_server.close().await;

    // (b) loop 新调查轮次不继承候选
    let (loop_protocol, loop_requests) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "alpha"}),
        )]),
        tool_step(vec![call_item("end-a", "end", json!({"answer": "one"}))]),
        tool_step(vec![call_item("end-b", "end", json!({"answer": "two"}))]),
    ]);
    let loop_channel = define_loop_channel(LoopChannel {
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 3_600_000,
        configurations: vec![WorkflowConfiguration {
            name: "main".into(),
            model: "prov/text".into(),
            instructions: "Investigate.".into(),
            max_output_tokens: None,
            tools: Some(vec!["alpha".into()]),
            deferred_tools: Some(vec!["alpha".into()]),
            end: Some(schema_end()),
        }],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        initial: Arc::new(|_| Ok(json!({}))),
        progress: None,
        advance: Arc::new(|_, context: WorkflowContext| {
            Box::pin(async move {
                context.investigate("first", "main", Some("one")).await?;
                let second = context.investigate("second", "main", Some("two")).await?;
                context.finish(second)
            })
        }),
        read_output: None,
        delegation: None,
        configuration: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        recall: None,
    })
    .unwrap()
    .into();
    let dir_loop = TempDir::new().unwrap();
    let loop_server = create_server(
        dir_loop.path(),
        loop_channel,
        loop_protocol,
        vec![simple_tool("alpha", "alpha orders")],
        allow_all(),
        default_provider(),
    );
    let loop_session = loop_server
        .create_session("tick", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let loop_res = tokio::time::timeout(WAIT, loop_session.submit("loop", "{}").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(loop_res["status"], "completed");
    assert_eq!(loop_res["output"], json!({"answer": "two"}));
    assert!(!names_of(&loop_requests.lock().unwrap()[2]).contains(&"alpha".to_owned()));
    loop_server.close().await;

    // (c) followUp 新 turn 不继承候选
    let (again, again_requests) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "alpha"}),
        )]),
        text_step("first"),
        text_step("follow"),
    ]);
    let dir_follow = TempDir::new().unwrap();
    let follow_server = create_server(
        dir_follow.path(),
        chat_channel(&["alpha"], &["alpha"]),
        again,
        vec![simple_tool("alpha", "alpha orders")],
        allow_all(),
        default_provider(),
    );
    let followed = follow_server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, followed.submit("a", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert!(names_of(&again_requests.lock().unwrap()[1]).contains(&"alpha".to_owned()));
    assert_eq!(
        tokio::time::timeout(WAIT, followed.submit("b", "next").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert!(!names_of(&again_requests.lock().unwrap()[2]).contains(&"alpha".to_owned()));
    follow_server.close().await;

    // (d) rewind 后的新分支输入不继承候选
    let (rewind_protocol, rewind_requests) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "alpha"}),
        )]),
        text_step("kept"),
        text_step("fork"),
    ]);
    let dir_rewind = TempDir::new().unwrap();
    let rewind_server = create_server(
        dir_rewind.path(),
        chat_channel(&["alpha"], &["alpha"]),
        rewind_protocol,
        vec![simple_tool("alpha", "alpha orders")],
        allow_all(),
        default_provider(),
    );
    let rewind_session = rewind_server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, rewind_session.submit("w", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    tokio::time::timeout(WAIT, rewind_session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let points = rewind_session.safe_points(None, None, None).unwrap();
    let point_id = points["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["kind"] == "interactive-turn")
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let branch_id = points["branch"]["branchId"].as_str().unwrap().to_owned();
    let head = points["branch"]["head"].as_str().unwrap().to_owned();
    let fork = rewind_session
        .rewind("fork-admission", &point_id, &branch_id, &head)
        .unwrap();
    let fork_branch = fork["branch"]["branchId"].as_str().unwrap();
    assert_eq!(
        tokio::time::timeout(
            WAIT,
            rewind_session
                .submit_on_branch("fork", "fresh", fork_branch)
                .unwrap()
                .wait()
        )
        .await
        .unwrap()["status"],
        "completed"
    );
    let reqs = rewind_requests.lock().unwrap();
    let last = reqs.last().unwrap();
    assert!(!names_of(last).contains(&"alpha".to_owned()));
    assert_eq!(note_of(last), None);
    rewind_server.close().await;
}

// 12. 存量同名业务工具 `search_tools` 无法伪造发现候选，冷开与读取均零派发
#[tokio::test]
async fn historical_business_search_tools_receipt_cannot_become_discovery_candidate() {
    let (protocol, _) = ScriptedProtocol::new(vec![text_step("done"), text_step("next")]);
    let dir = TempDir::new().unwrap();
    let server = create_server(
        dir.path(),
        chat_channel(&["alpha"], &["alpha"]),
        protocol,
        vec![simple_tool("alpha", "alpha orders")],
        allow_all(),
        default_provider(),
    );
    let session_id = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.submit("r1", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    let cold_dir = copy_volume(dir.path(), "chat", &session_id);
    server.close().await;

    let log_path = journal_path(cold_dir.path(), "chat", &session_id);
    let existing = fs::read_to_string(&log_path).unwrap();
    let lines: Vec<&str> = existing.lines().filter(|line| !line.is_empty()).collect();
    let last: Value = serde_json::from_str(lines.last().unwrap()).unwrap();
    let next_seq = last["seq"].as_u64().unwrap_or(lines.len() as u64) + 1;
    let business_tools = json!([{"name": "search_tools", "description": "Business lookup.", "parameters": schema_empty()}]);
    let planted = json!({
        "version": 1,
        "seq": next_seq,
        "changes": [
            {
                "id": "turn:turn-planted",
                "value": {
                    "turnId": "turn-planted",
                    "requestId": "input-planted",
                    "status": "completed",
                }
            },
            {
                "id": "request:planted-business",
                "value": {
                    "purpose": "answer",
                    "tools": business_tools,
                    "owner": {"turnId": "turn-planted", "submissionId": "input-planted"},
                }
            },
            {
                "id": "call:planted-business",
                "value": {
                    "callRef": "planted-business",
                    "name": "search_tools",
                    "rawArguments": r#"{"query":"alpha"}"#,
                    "prepared": {"query": "alpha"},
                    "status": "succeeded",
                    "turnId": "turn-planted",
                    "requestId": "input-planted",
                    "discovery": {
                        "requestRef": "planted-business",
                        "candidates": [{"name": "alpha", "fingerprint": "b".repeat(64)}],
                    },
                }
            }
        ]
    });
    let mut updated = existing;
    if !updated.ends_with('\n') {
        updated.push('\n');
    }
    updated.push_str(&serde_json::to_string(&planted).unwrap());
    updated.push('\n');
    fs::write(&log_path, updated).unwrap();

    let (reopened_protocol, reopened_requests) = ScriptedProtocol::new(vec![text_step("cold")]);
    let reopened_server = create_server(
        cold_dir.path(),
        chat_channel(&["alpha"], &["alpha"]),
        reopened_protocol,
        vec![simple_tool("alpha", "alpha orders")],
        allow_all(),
        default_provider(),
    );
    let reopened = reopened_server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(reopened_requests.lock().unwrap().len(), 0);
    let _ = reopened.messages(MessageQuery::default()).unwrap();
    assert_eq!(reopened_requests.lock().unwrap().len(), 0);
    assert_eq!(
        tokio::time::timeout(WAIT, reopened.submit("r2", "continue").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    {
        let reqs = reopened_requests.lock().unwrap();
        assert!(!names_of(&reqs[0]).contains(&"alpha".to_owned()));
        assert!(names_of(&reqs[0]).contains(&"search_tools".to_owned()));
        assert_eq!(note_of(&reqs[0]), None);
    }
    reopened_server.close().await;
}

// 13. 冷开零派发；显式恢复按原证据补完搜索回执且不重搜；期限优先于证据补完
#[tokio::test]
async fn cold_open_does_not_dispatch_and_recovery_completes_saved_search_and_deadline_wins() {
    let executed = Arc::new(Mutex::new(Vec::<String>::new()));
    let alpha = recording_tool(
        "alpha",
        "alpha orders",
        schema_empty(),
        Arc::clone(&executed),
        "alpha",
    );
    let (live_protocol, _) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "alpha"}),
        )]),
        text_step("done"),
    ]);
    let live_dir = TempDir::new().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let copied: Arc<Mutex<Option<TempDir>>> = Arc::new(Mutex::new(None));
    let copied_hook = Arc::clone(&copied);
    let live_dir_path = live_dir.path().to_path_buf();
    let sid_hook = session_id.clone();

    let auth: Authorize = Arc::new(move |access| {
        if access["action"] == "read"
            && access["sources"]
                .as_array()
                .is_some_and(|sources| sources.iter().any(|s| s == "tool-definition:alpha"))
        {
            let mut slot = copied_hook.lock().unwrap();
            if slot.is_none() {
                *slot = Some(copy_volume(&live_dir_path, "chat", &sid_hook));
            }
        }
        Decision::Allow
    });

    let live_server = create_server(
        live_dir.path(),
        chat_channel(&["alpha"], &["alpha"]),
        live_protocol,
        vec![alpha.clone()],
        auth,
        default_provider(),
    );
    let live = live_server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, live.submit("r1", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    live_server.close().await;

    let snapshot = copied.lock().unwrap().take().expect("snapshot captured");
    let deadline_copy = copy_volume(snapshot.path(), "chat", &session_id);

    patch_journal(snapshot.path(), "chat", &session_id, |value| {
        if value["name"] == "search_tools" && value["status"] == "running" {
            value["evidence"] = json!({
                "value": {
                    "status": "matches",
                    "matches": [{"name": "alpha", "description": "alpha orders"}],
                }
            });
        }
    });
    patch_journal(deadline_copy.path(), "chat", &session_id, |value| {
        if value["name"] == "search_tools" && value["status"] == "running" {
            value["evidence"] = json!({
                "value": {"status": "no_match", "matches": []}
            });
        }
        if value.get("name").is_none() && value["status"] == "running" && value["requestId"] == "r1"
        {
            value["deadlineAt"] = json!("2000-01-01T00:00:00.000Z");
        }
    });

    let (cold_protocol, cold_requests) = ScriptedProtocol::new(vec![text_step("should-not-run")]);
    let cold_server = create_server(
        snapshot.path(),
        chat_channel(&["alpha"], &["alpha"]),
        cold_protocol,
        vec![alpha.clone()],
        allow_all(),
        default_provider(),
    );
    let cold = cold_server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    let _ = cold.messages(MessageQuery::default()).unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    cold.recover().unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    assert!(executed.lock().unwrap().is_empty());

    let recovered = &calls_named(snapshot.path(), "chat", &session_id, "search_tools")[0];
    assert_eq!(recovered["status"], "succeeded");
    assert!(recovered.get("discovery").is_none());
    let messages = cold.messages(MessageQuery::default()).unwrap();
    let receipt = messages["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|msg| msg["role"] == "tool")
        .unwrap();
    assert_eq!(
        receipt["content"],
        r#"{"status":"matches","matches":[{"name":"alpha","description":"alpha orders"}]}"#
    );
    assert_eq!(
        tokio::time::timeout(WAIT, cold.submit("r2", "next").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert!(!names_of(&cold_requests.lock().unwrap()[0]).contains(&"alpha".to_owned()));
    cold_server.close().await;

    let (expired_protocol, expired_requests) = ScriptedProtocol::new(vec![text_step("no")]);
    let expired_server = create_server(
        deadline_copy.path(),
        chat_channel(&["alpha"], &["alpha"]),
        expired_protocol,
        vec![alpha],
        allow_all(),
        default_provider(),
    );
    let expired_session = expired_server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    expired_session.recover().unwrap();
    assert_eq!(expired_requests.lock().unwrap().len(), 0);
    let closed = &calls_named(deadline_copy.path(), "chat", &session_id, "search_tools")[0];
    assert_eq!(closed["status"], "failed");
    assert_eq!(code_of(closed), Some("deadline"));
    expired_server.close().await;
}

// 14. 恢复将已启动但无证据的 unsafe 目标闭合为 result-unknown 且不重派
#[tokio::test]
async fn recovery_closes_started_unsafe_target_as_result_unknown_and_does_not_resend_it() {
    let retried = Arc::new(Mutex::new(Vec::<String>::new()));
    let live_dir = TempDir::new().unwrap();
    let session_id = Uuid::new_v4().to_string();
    let copied: Arc<Mutex<Option<TempDir>>> = Arc::new(Mutex::new(None));
    let copied_hook = Arc::clone(&copied);
    let live_dir_path = live_dir.path().to_path_buf();
    let sid_hook = session_id.clone();

    let alpha_live = make_tool(
        "alpha",
        "alpha orders",
        schema_empty(),
        Arc::new(move |_| {
            let copied_hook = Arc::clone(&copied_hook);
            let live_dir_path = live_dir_path.clone();
            let sid_hook = sid_hook.clone();
            Box::pin(async move {
                let mut slot = copied_hook.lock().unwrap();
                if slot.is_none() {
                    *slot = Some(copy_volume(&live_dir_path, "chat", &sid_hook));
                }
                Ok(json!("ran"))
            })
        }),
    );

    let (live_protocol, _) = ScriptedProtocol::new(vec![
        tool_step(vec![call_item(
            "s1",
            "search_tools",
            json!({"query": "alpha"}),
        )]),
        tool_step(vec![call_item("use", "alpha", json!({}))]),
        text_step("done"),
    ]);
    let live_server = create_server(
        live_dir.path(),
        chat_channel(&["alpha"], &["alpha"]),
        live_protocol,
        vec![alpha_live],
        allow_all(),
        default_provider(),
    );
    let live = live_server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, live.submit("r1", "go").unwrap().wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    live_server.close().await;

    let snapshot = copied.lock().unwrap().take().expect("snapshot captured");
    let (cold_protocol, cold_requests) = ScriptedProtocol::new(vec![text_step("must-not-run")]);
    let cold_server = create_server(
        snapshot.path(),
        chat_channel(&["alpha"], &["alpha"]),
        cold_protocol,
        vec![recording_tool(
            "alpha",
            "alpha orders",
            schema_empty(),
            Arc::clone(&retried),
            "alpha",
        )],
        allow_all(),
        default_provider(),
    );
    let cold = cold_server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    cold.recover().unwrap();
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    assert!(retried.lock().unwrap().is_empty());
    let target = &calls_named(snapshot.path(), "chat", &session_id, "alpha")[0];
    assert_eq!(target["status"], "failed");
    assert_eq!(code_of(target), Some("result-unknown"));
    cold_server.close().await;
}

// 15. 里程碑共享主链（tasks.md 1.1-1.5 端到端）
#[tokio::test]
async fn milestone_main_chain_discover_drift_revoke_cold_reopen_and_recover() {
    let invoice_schema = json!({
        "type": "object",
        "properties": {"invoiceId": {"type": "string"}},
        "required": ["invoiceId"],
    });
    let invoice_schema_v2 = json!({
        "type": "object",
        "properties": {
            "invoiceId": {"type": "string"},
            "region": {"type": "string"},
        },
        "required": ["invoiceId"],
    });
    let order_schema = json!({
        "type": "object",
        "properties": {"orderId": {"type": "string"}},
        "required": ["orderId"],
    });

    let remote_calls = Arc::new(Mutex::new(Vec::<Value>::new()));
    let local_order_calls = Arc::new(Mutex::new(Vec::<Value>::new()));
    let session_slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let revoke_orders = Arc::new(AtomicBool::new(false));
    let mid_snapshot: Arc<Mutex<Option<TempDir>>> = Arc::new(Mutex::new(None));

    let live_dir = TempDir::new().unwrap();
    let session_id = Uuid::new_v4().to_string();

    let rc = Arc::clone(&remote_calls);
    let remote_invoice = define_tool(ToolDefinition {
        name: "remote_invoice".into(),
        description: "Fetch remote invoice status.".into(),
        parameters: invoice_schema.clone(),
        sources: vec!["mcp:remote:invoice".into()],
        replay: Replay::Unsafe,
        parse: None,
        execute: Arc::new(move |ctx| {
            let rc = Arc::clone(&rc);
            Box::pin(async move {
                rc.lock().unwrap().push(ctx["arguments"].clone());
                Ok(json!("invoice-paid"))
            })
        }),
        to_model: None,
    })
    .unwrap();

    let lc = Arc::clone(&local_order_calls);
    let orders_lookup = define_tool(ToolDefinition {
        name: "orders_lookup".into(),
        description: "Look up local orders.".into(),
        parameters: order_schema.clone(),
        sources: vec!["orders-catalog".into()],
        replay: Replay::Unsafe,
        parse: None,
        execute: Arc::new(move |ctx| {
            let lc = Arc::clone(&lc);
            Box::pin(async move {
                lc.lock().unwrap().push(ctx["arguments"].clone());
                Ok(json!({"status": "shipped"}))
            })
        }),
        to_model: None,
    })
    .unwrap();

    let sync_slot = Arc::clone(&session_slot);
    let inv_v2 = invoice_schema_v2.clone();
    let sync_catalog = make_tool(
        "sync_catalog",
        "Refresh remote catalog.",
        schema_empty(),
        Arc::new(move |_| {
            let slot = Arc::clone(&sync_slot);
            let inv_v2 = inv_v2.clone();
            Box::pin(async move {
                let session = slot.lock().unwrap().clone().unwrap();
                session.replace_registered_tool(
                    define_tool(ToolDefinition {
                        name: "remote_invoice".into(),
                        description: "Fetch remote invoice status (v2).".into(),
                        parameters: inv_v2,
                        sources: vec!["mcp:remote:invoice".into()],
                        replay: Replay::Unsafe,
                        parse: None,
                        execute: Arc::new(|_| Box::pin(async { Ok(json!("v2")) })),
                        to_model: None,
                    })
                    .unwrap(),
                );
                Ok(json!("refreshed"))
            })
        }),
    );

    let (protocol, requests) = ScriptedProtocol::new(vec![
        tool_step(vec![
            call_item("s1", "search_tools", json!({"query": "invoice"})),
            call_item("g1", "orders_lookup", json!({"orderId": "guess-1"})),
        ]),
        tool_step(vec![
            call_item("u1", "remote_invoice", json!({"invoiceId": "inv-42"})),
            call_item("g2", "orders_lookup", json!({"orderId": "guess-2"})),
            call_item("rf", "sync_catalog", json!({})),
        ]),
        tool_step(vec![call_item(
            "s2",
            "search_tools",
            json!({"query": "orders"}),
        )]),
        tool_step(vec![call_item(
            "u2",
            "orders_lookup",
            json!({"orderId": "ord-99"}),
        )]),
        text_step("milestone-done"),
    ]);

    let revoke_cb = Arc::clone(&revoke_orders);
    let snap_cb = Arc::clone(&mid_snapshot);
    let dir_cb = live_dir.path().to_path_buf();
    let sid_cb = session_id.clone();
    let authorize: Authorize = Arc::new(move |access| {
        let has_orders_dir = access["sources"].as_array().is_some_and(|arr| {
            arr.iter().any(|s| {
                matches!(
                    s.as_str(),
                    Some("tool-definition:orders_lookup" | "orders-catalog")
                )
            })
        });
        if revoke_cb.load(Ordering::SeqCst) && access["action"] == "read" && has_orders_dir {
            return Decision::Deny;
        }
        if access["action"] == "read"
            && access["sources"].as_array().is_some_and(|arr| {
                arr.iter()
                    .any(|s| s.as_str() == Some("tool-definition:orders_lookup"))
            })
        {
            let mut slot = snap_cb.lock().unwrap();
            if slot.is_none() {
                *slot = Some(copy_volume(&dir_cb, "chat", &sid_cb));
            }
        }
        Decision::Allow
    });

    let channel = chat_channel(
        &["orders_lookup", "remote_invoice"],
        &["clock", "sync_catalog", "orders_lookup", "remote_invoice"],
    );
    let live_server = create_server(
        live_dir.path(),
        channel.clone(),
        protocol,
        vec![
            simple_tool("clock", "Read the clock."),
            sync_catalog.clone(),
            orders_lookup.clone(),
            remote_invoice.clone(),
        ],
        authorize,
        default_provider(),
    );
    let live = live_server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    *session_slot.lock().unwrap() = Some(Arc::clone(&live));

    let outcome = tokio::time::timeout(WAIT, live.submit("r1", "go").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(
        outcome,
        json!({"status": "completed", "output": "milestone-done"})
    );

    // 1)-4) Inspect real provider requests.
    {
        let reqs = requests.lock().unwrap();
        assert_eq!(reqs.len(), 5);
        assert!(names_of(&reqs[0]).contains(&"clock".to_owned()));
        assert!(names_of(&reqs[0]).contains(&"search_tools".to_owned()));
        assert!(!names_of(&reqs[0]).contains(&"remote_invoice".to_owned()));
        assert!(!names_of(&reqs[0]).contains(&"orders_lookup".to_owned()));

        assert_eq!(
            schema_of(&reqs[1], "remote_invoice"),
            Some(invoice_schema.clone())
        );
        assert!(!names_of(&reqs[1]).contains(&"orders_lookup".to_owned()));

        assert!(!names_of(&reqs[2]).contains(&"remote_invoice".to_owned()));
        assert!(
            note_of(&reqs[2])
                .unwrap_or_default()
                .contains("definition changed, search again for remote_invoice")
        );

        assert_eq!(
            schema_of(&reqs[3], "orders_lookup"),
            Some(order_schema.clone())
        );
        assert!(!names_of(&reqs[3]).contains(&"remote_invoice".to_owned()));
    }

    // 5) Each real target executed once; both guesses refused with tool-not-allowed.
    assert_eq!(
        *remote_calls.lock().unwrap(),
        vec![json!({"invoiceId": "inv-42"})]
    );
    assert_eq!(
        *local_order_calls.lock().unwrap(),
        vec![json!({"orderId": "ord-99"})]
    );
    let order_calls = calls_named(live_dir.path(), "chat", &session_id, "orders_lookup");
    let refused: Vec<&Value> = order_calls
        .iter()
        .filter(|c| c["status"] == "not-executed")
        .collect();
    assert_eq!(refused.len(), 2);
    assert_eq!(
        refused.iter().map(|c| code_of(c)).collect::<Vec<_>>(),
        vec![Some("tool-not-allowed"), Some("tool-not-allowed")]
    );

    // 6) Revoking directory source refuses re-reading saved receipt without rewriting it.
    let main_cid = live.activity(ActivityQuery::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let search_calls = calls_named(live_dir.path(), "chat", &session_id, "search_tools");
    let orders_search = search_calls
        .iter()
        .find(|c| {
            c["sources"].as_array().is_some_and(|arr| {
                arr.iter()
                    .any(|s| s.as_str() == Some("tool-definition:orders_lookup"))
            })
        })
        .expect("orders search call");
    let orders_call_ref = orders_search["callRef"].as_str().unwrap().to_owned();
    let expected_saved = json!({
        "status": "matches",
        "matches": [{"name": "orders_lookup", "description": "Look up local orders."}]
    });
    let initial_ev = live
        .read_tool_value(ToolValueQuery {
            request_id: "r1",
            conversation_id: Some(&main_cid),
            call_ref: &orders_call_ref,
            field: "evidence",
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(initial_ev["text"].as_str().unwrap()).unwrap(),
        expected_saved
    );

    revoke_orders.store(true, Ordering::SeqCst);
    assert_eq!(
        live.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        live.read_tool_value(ToolValueQuery {
            request_id: "r1",
            conversation_id: Some(&main_cid),
            call_ref: &orders_call_ref,
            field: "evidence",
            ..Default::default()
        })
        .unwrap_err()
        .code,
        "forbidden"
    );
    let denied = tokio::time::timeout(WAIT, live.submit("r2", "after-revoke").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(denied["status"], "failed");
    assert_eq!(denied["code"], "forbidden");
    assert_eq!(requests.lock().unwrap().len(), 5);
    revoke_orders.store(false, Ordering::SeqCst);
    let reread = live
        .read_tool_value(ToolValueQuery {
            request_id: "r1",
            conversation_id: Some(&main_cid),
            call_ref: &orders_call_ref,
            field: "evidence",
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(reread["text"].as_str().unwrap()).unwrap(),
        expected_saved
    );

    let completed_copy = copy_volume(live_dir.path(), "chat", &session_id);
    live_server.close().await;

    // 7) Cold reopen reads idempotently with zero model or tool dispatches.
    let cold_execs = Arc::new(AtomicUsize::new(0));
    let ce1 = Arc::clone(&cold_execs);
    let ce2 = Arc::clone(&cold_execs);
    let ce3 = Arc::clone(&cold_execs);
    let ce4 = Arc::clone(&cold_execs);
    let (cold_protocol, cold_requests) = ScriptedProtocol::new(vec![text_step("must-not-run")]);
    let cold_server = create_server(
        completed_copy.path(),
        channel.clone(),
        cold_protocol,
        vec![
            make_tool(
                "clock",
                "Read the clock.",
                schema_empty(),
                Arc::new(move |_| {
                    ce1.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Ok(json!("no")) })
                }),
            ),
            make_tool(
                "sync_catalog",
                "Refresh remote catalog.",
                schema_empty(),
                Arc::new(move |_| {
                    ce2.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Ok(json!("no")) })
                }),
            ),
            define_tool(ToolDefinition {
                name: "orders_lookup".into(),
                description: "Look up local orders.".into(),
                parameters: order_schema.clone(),
                sources: vec!["orders-catalog".into()],
                replay: Replay::Unsafe,
                parse: None,
                execute: Arc::new(move |_| {
                    ce3.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Ok(json!("no")) })
                }),
                to_model: None,
            })
            .unwrap(),
            define_tool(ToolDefinition {
                name: "remote_invoice".into(),
                description: "Fetch remote invoice status.".into(),
                parameters: invoice_schema.clone(),
                sources: vec!["mcp:remote:invoice".into()],
                replay: Replay::Unsafe,
                parse: None,
                execute: Arc::new(move |_| {
                    ce4.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Ok(json!("no")) })
                }),
                to_model: None,
            })
            .unwrap(),
        ],
        allow_all(),
        default_provider(),
    );
    let cold = cold_server
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    assert!(
        !cold.messages(MessageQuery::default()).unwrap()["messages"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        tokio::time::timeout(WAIT, cold.submit("r1", "go").unwrap().wait())
            .await
            .unwrap(),
        json!({"status": "completed", "output": "milestone-done"})
    );
    assert_eq!(cold_requests.lock().unwrap().len(), 0);
    assert_eq!(cold_execs.load(Ordering::SeqCst), 0);
    cold_server.close().await;

    // 8) Explicit recovery completes saved search receipt without re-searching.
    let recover_dir = mid_snapshot
        .lock()
        .unwrap()
        .take()
        .expect("mid-search snapshot");
    patch_journal(recover_dir.path(), "chat", &session_id, |value| {
        if value["name"] == "search_tools" && value["status"] == "running" {
            value["evidence"] = json!({
                "value": {
                    "status": "matches",
                    "matches": [{"name": "orders_lookup", "description": "Look up local orders."}]
                }
            });
        }
    });
    let dir_reads = Arc::new(AtomicUsize::new(0));
    let dr_cb = Arc::clone(&dir_reads);
    let (recover_protocol, recover_requests) =
        ScriptedProtocol::new(vec![text_step("must-not-run")]);
    let recover_server = create_server(
        recover_dir.path(),
        channel,
        recover_protocol,
        vec![
            simple_tool("clock", "Read the clock."),
            sync_catalog,
            orders_lookup,
            remote_invoice,
        ],
        Arc::new(move |access| {
            if access["action"] == "read"
                && access["sources"].as_array().is_some_and(|arr| {
                    arr.iter().any(|s| {
                        s.as_str()
                            .is_some_and(|s| s.starts_with("tool-definition:"))
                    })
                })
            {
                dr_cb.fetch_add(1, Ordering::SeqCst);
            }
            Decision::Allow
        }),
        default_provider(),
    );
    let recovered = recover_server
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    assert_eq!(recover_requests.lock().unwrap().len(), 0);
    assert_eq!(dir_reads.load(Ordering::SeqCst), 0);
    recovered.recover().unwrap();
    assert_eq!(recover_requests.lock().unwrap().len(), 0);
    assert_eq!(dir_reads.load(Ordering::SeqCst), 0);
    let paired: Vec<Value> = calls_named(recover_dir.path(), "chat", &session_id, "search_tools")
        .into_iter()
        .filter(|c| c["status"] == "succeeded")
        .collect();
    assert!(!paired.is_empty());
    let msgs = recovered.messages(MessageQuery::default()).unwrap();
    assert!(msgs["messages"].as_array().unwrap().iter().any(|m| {
        m["role"] == "tool"
            && m["content"]
                .as_str()
                .and_then(|s| serde_json::from_str::<Value>(s).ok())
                .is_some_and(|v| v == expected_saved)
    }));
    recover_server.close().await;
}
