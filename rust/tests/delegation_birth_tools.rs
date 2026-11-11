//! 委派 child 的出生工具上限(D8):创建当时把工具面钉死。
//!
//! 出生上限 = channel 声明的用户工具上限 ∩ 目标配置工具 ∩ 原输入冻结选择
//! ∩ 创建时当前授权。写入 child 记录 `birthTools`,之后只读记录;放宽三者
//! 都不扩张已在的 child。冷重开按记录恢复,缺失或非法是 `corrupt-session`。
//! 创建、派发仍复查当前 read/execute 授权,出生上限不代替这次检查。
//!
//! 对齐 `python/tests/test_delegation_birth_tools.py`。语言差异:channel 声明
//! 随实现指纹冻结,不能在活 session 里改写 `channel.tools`(那会变成另一次
//! 部署);活体放宽因此只翻当前授权,冷重开保持同一份声明、只放宽授权,这样
//! `recover` 不会先被 `implementation-incompatible` 挡住。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Delegation, InteractiveChannel, ModelStream, Protocol,
    Replay, ServerOptions, Session, ToolDefinition, WorkflowConfiguration, define_delegation,
    define_interactive_channel, define_tool,
};
use tokio::sync::Notify;
use uuid::Uuid;

const PARENT_MARKER: &str = "Chat briefly.";
const CHILD_MARKER: &str = "Probe deeply.";
const DEEP_MARKER: &str = "Deeper still.";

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

fn create_call(key: &str) -> Value {
    tool_result(&[(
        "conversation_create",
        &json!({"key": key, "target": "probe", "material": "find it"}).to_string(),
    )])
}

fn create_deep() -> Value {
    tool_result(&[(
        "conversation_create",
        &json!({"key": "g", "target": "deep", "material": "deeper"}).to_string(),
    )])
}

fn end_call(answer: &str) -> Value {
    tool_result(&[("end", &json!({"answer": answer}).to_string())])
}

fn tool_schema() -> Value {
    json!({"type": "object", "properties": {"note": {"type": "string"}}})
}

fn user_tool(name: &str, executed: &Arc<Mutex<Vec<String>>>) -> ToolDefinition {
    let executed = Arc::clone(executed);
    let label = name.to_owned();
    define_tool(ToolDefinition {
        name: name.into(),
        description: format!("Tool {name}."),
        parameters: tool_schema(),
        parse: None,
        execute: Arc::new(move |_context: Value| {
            let executed = Arc::clone(&executed);
            let label = label.clone();
            Box::pin(async move {
                executed.lock().unwrap().push(label.clone());
                Ok(json!({"note": label}))
            })
        }),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap()
}

/// 只拒绝一个点名的 execute;其余授权,包括 read 与系统工具,一律放行。
fn deny_execute(name: &'static str, denied: Arc<AtomicBool>) -> Authorize {
    Arc::new(move |access: &Value| {
        if access["action"] != "execute" {
            return Decision::Allow;
        }
        if access["tool"]["name"].as_str() == Some(name) && denied.load(Ordering::SeqCst) {
            return Decision::Deny;
        }
        Decision::Allow
    })
}

fn target(name: &str, instructions: &str, tools: &[&str]) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: instructions.into(),
        tools: Some(tools.iter().map(|tool| (*tool).to_owned()).collect()),
        end: Some(
            json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}),
        ),
        ..Default::default()
    }
}

fn delegation(targets: Vec<WorkflowConfiguration>) -> Option<Delegation> {
    Some(
        define_delegation(Delegation {
            max_generation: 2,
            max_children: 4,
            targets,
        })
        .unwrap(),
    )
}

#[derive(Default)]
struct Latch {
    open: AtomicBool,
    notify: Notify,
}

impl Latch {
    fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.notify.notify_one();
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
    gate: Option<Arc<Latch>>,
    started: Option<Arc<Latch>>,
    result: Builder,
}

fn plain(result: Value) -> Item {
    Item {
        gate: None,
        started: None,
        result: Builder::Fixed(result),
    }
}

fn dynamic(build: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Item {
    Item {
        gate: None,
        started: None,
        result: Builder::Built(Arc::new(build)),
    }
}

fn gated(gate: Arc<Latch>, started: Option<Arc<Latch>>, result: Value) -> Item {
    Item {
        gate: Some(gate),
        started,
        result: Builder::Fixed(result),
    }
}

struct Lane {
    items: Mutex<VecDeque<Item>>,
    requests: Mutex<Vec<Value>>,
}

impl Lane {
    fn new(items: Vec<Item>) -> Arc<Self> {
        Arc::new(Self {
            items: Mutex::new(items.into_iter().collect()),
            requests: Mutex::new(Vec::new()),
        })
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}

struct Router {
    lanes: Vec<(&'static str, Arc<Lane>)>,
}

impl Router {
    fn new(lanes: Vec<(&'static str, Arc<Lane>)>) -> Arc<Self> {
        Arc::new(Self { lanes })
    }

    fn lane(&self, marker: &str) -> Arc<Lane> {
        self.lanes
            .iter()
            .find(|(key, _)| *key == marker)
            .map(|(_, lane)| Arc::clone(lane))
            .expect("known lane")
    }
}

#[async_trait]
impl Protocol for Router {
    async fn stream(&self, request: Value) -> Result<ModelStream, solaris_agent::Error> {
        let marker = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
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
                .expect("scripted lane exhausted");
            return Ok(Box::pin(futures_util::stream::once(async move {
                if let (Some(gate), started) = (&item.gate, &item.started) {
                    if let Some(started) = started {
                        started.open();
                    }
                    gate.wait().await;
                }
                Ok(item.result.build(&request))
            })));
        }
        Err(solaris_agent::Error::new("unknown-lane", 500))
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-birth-tools-{}", Uuid::new_v4()));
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

struct Opened {
    server: AgentServer,
    session: Arc<Session>,
}

fn assemble(
    data_dir: &Path,
    protocol: Arc<dyn Protocol>,
    channel_tools: Option<Vec<String>>,
    targets: Vec<WorkflowConfiguration>,
    authorize: Authorize,
    registered: Vec<ToolDefinition>,
    configuration: Option<Value>,
) -> AgentServer {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_MARKER.into(),
        tools: channel_tools,
        delegation: delegation(targets),
        configuration,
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
        registered_tools: registered,
    })
    .unwrap()
}

async fn open(
    data_dir: &Path,
    session_id: &str,
    protocol: Arc<dyn Protocol>,
    channel_tools: Option<Vec<String>>,
    targets: Vec<WorkflowConfiguration>,
    authorize: Authorize,
    registered: Vec<ToolDefinition>,
    configuration: Option<Value>,
) -> Opened {
    let server = assemble(
        data_dir,
        protocol,
        channel_tools,
        targets,
        authorize,
        registered,
        configuration,
    );
    let session = server
        .create_session("chat", session_id, principal(), None)
        .await
        .unwrap();
    Opened { server, session }
}

fn names(tools: &[&str]) -> Option<Vec<String>> {
    Some(tools.iter().map(|tool| (*tool).to_owned()).collect())
}

fn registered(executed: &Arc<Mutex<Vec<String>>>) -> Vec<ToolDefinition> {
    ["a", "b", "c", "d"]
        .into_iter()
        .map(|name| user_tool(name, executed))
        .collect()
}

fn journal_rows(data_dir: &Path, session_id: &str) -> Vec<(u64, Vec<Value>)> {
    std::fs::read_to_string(data_dir.join("chat").join(format!("{session_id}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            (
                row["seq"].as_u64().unwrap(),
                row["changes"].as_array().cloned().unwrap_or_default(),
            )
        })
        .collect()
}

fn latest_records(data_dir: &Path, session_id: &str, prefix: &str) -> Vec<(String, Value)> {
    let mut latest: Vec<(String, Value)> = Vec::new();
    for (_, changes) in journal_rows(data_dir, session_id) {
        for change in changes {
            let id = change["id"].as_str().unwrap_or_default().to_owned();
            if id.starts_with(prefix) {
                latest.retain(|(existing, _)| *existing != id);
                latest.push((id, change["value"].clone()));
            }
        }
    }
    latest
}

fn user_tools(request: &Value) -> Vec<String> {
    request["payload"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|spec| {
            let name = spec["name"].as_str()?;
            if name.starts_with("conversation_") || name == "read_artifact" || name == "end" {
                None
            } else {
                Some(name.to_owned())
            }
        })
        .collect()
}

fn tool_names(request: &Value) -> Vec<String> {
    request["payload"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|spec| spec["name"].as_str().unwrap().to_owned())
        .collect()
}

fn last_created_id(request: &Value) -> String {
    let mut found = None;
    for message in request["payload"]["messages"].as_array().unwrap() {
        if message["role"] == "tool" {
            let content: Value =
                serde_json::from_str(message["content"].as_str().unwrap()).unwrap_or(Value::Null);
            if content["conversationId"].is_string() {
                found = content["conversationId"].as_str().map(str::to_owned);
            }
        }
    }
    found.expect("a create receipt in the caller history")
}

fn observe_newest() -> impl Fn(&Value) -> Value + Send + Sync {
    |request: &Value| {
        let id = last_created_id(request);
        tool_result(&[(
            "conversation_observe",
            &json!({"conversationIds": [id], "wait": true}).to_string(),
        )])
    }
}

fn pin_selection(session: &Session, tools: &[&str]) {
    let branch = session.configuration().unwrap()["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    session
        .configure(
            &json!({"conversations": {"delegate:probe": {"tools": tools}}}),
            Some(&branch),
        )
        .unwrap();
}

fn probe_configuration(tools: &[&str]) -> Value {
    json!({"conversations": {"delegate:probe": {"tools": tools}}})
}

/// 改写日志里每一版 child 记录的 `birthTools`;`None` 表示删掉该字段。
fn rewrite_birth(data_dir: &Path, session_id: &str, birth: Option<Value>) {
    let path = data_dir.join("chat").join(format!("{session_id}.jsonl"));
    let lines: Vec<Value> = std::fs::read_to_string(&path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let mut changed = false;
    let lines: Vec<Value> = lines
        .into_iter()
        .map(|mut row| {
            let Some(changes) = row["changes"].as_array_mut() else {
                return row;
            };
            for change in changes {
                let id = change["id"].as_str().unwrap_or_default();
                if !id.starts_with("conversation:child:") {
                    continue;
                }
                let record = change["value"].as_object_mut().unwrap();
                match &birth {
                    Some(birth) => {
                        record.insert("birthTools".into(), birth.clone());
                    }
                    None => {
                        record.remove("birthTools");
                    }
                }
                changed = true;
            }
            row
        })
        .collect();
    assert!(changed, "the journal has no child record to corrupt");
    let text = lines
        .iter()
        .map(|row| serde_json::to_string(row).unwrap())
        .collect::<Vec<_>>()
        .join("\n");
    std::fs::write(path, text + "\n").unwrap();
}

#[tokio::test]
async fn birth_face_is_the_declared_intersection() {
    // 父 channel [a,b] ∩ 目标配置 [b,c] ∩ 输入冻结选择 [b] → 出生面 [b]
    let directory = TempDir::new();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("child")),
                plain(text_result("done")),
            ]),
        ),
        (CHILD_MARKER, Lane::new(vec![plain(end_call("found"))])),
    ]);
    let opened = open(
        directory.path(),
        &Uuid::new_v4().to_string(),
        router.clone(),
        names(&["a", "b"]),
        vec![target("probe", CHILD_MARKER, &["b", "c"])],
        Arc::new(|_access: &Value| Decision::Allow),
        registered(&executed),
        Some(probe_configuration(&["b", "c"])),
    )
    .await;
    pin_selection(&opened.session, &["b"]);
    let submission = opened.session.submit("r1", "go").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );
    assert_eq!(
        user_tools(&router.lane(CHILD_MARKER).requests()[0]),
        vec!["b".to_owned()]
    );
    let records = latest_records(
        directory.path(),
        opened.session.session_id(),
        "conversation:child:",
    );
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].1["birthTools"], json!(["b"]));
    let birth_batch = journal_rows(directory.path(), opened.session.session_id())
        .into_iter()
        .find(|(_, changes)| {
            changes.iter().any(|change| {
                change["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("conversation:child:"))
                    && change["value"]["birthTools"] == json!(["b"])
            })
        })
        .expect("birth record committed");
    assert!(
        birth_batch.1.iter().any(|change| {
            change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("turn:"))
        }),
        "birth tools share the turn batch"
    );
    assert!(
        birth_batch
            .1
            .iter()
            .any(|change| change["value"]["role"] == "system")
    );
    assert!(
        birth_batch
            .1
            .iter()
            .any(|change| change["value"]["role"] == "user")
    );
    opened.server.close().await;
}

#[tokio::test]
async fn frozen_selection_narrows_a_wider_intersection() {
    // channel 与目标都是 [a,b,c] 时,冻结选择仍是决定性的一侧。
    let directory = TempDir::new();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("child")),
                plain(text_result("done")),
            ]),
        ),
        (CHILD_MARKER, Lane::new(vec![plain(end_call("found"))])),
    ]);
    let opened = open(
        directory.path(),
        &Uuid::new_v4().to_string(),
        router.clone(),
        names(&["a", "b", "c"]),
        vec![target("probe", CHILD_MARKER, &["a", "b", "c"])],
        Arc::new(|_access: &Value| Decision::Allow),
        registered(&executed),
        Some(probe_configuration(&["a", "b", "c"])),
    )
    .await;
    pin_selection(&opened.session, &["b"]);
    assert_eq!(
        opened.session.submit("r1", "go").unwrap().wait().await,
        json!({"status": "completed", "output": "done"})
    );
    assert_eq!(
        user_tools(&router.lane(CHILD_MARKER).requests()[0]),
        vec!["b".to_owned()]
    );
    opened.server.close().await;
}

#[tokio::test]
async fn channel_cap_drops_tools_outside_the_declaration() {
    // 未选冻结工具时,channel [a,b] 仍把目标里的 c 排除,顺序沿目标声明。
    let directory = TempDir::new();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("child")),
                plain(text_result("done")),
            ]),
        ),
        (CHILD_MARKER, Lane::new(vec![plain(end_call("found"))])),
    ]);
    let opened = open(
        directory.path(),
        &Uuid::new_v4().to_string(),
        router.clone(),
        names(&["a", "b"]),
        vec![target("probe", CHILD_MARKER, &["c", "b"])],
        Arc::new(|_access: &Value| Decision::Allow),
        registered(&executed),
        None,
    )
    .await;
    assert_eq!(
        opened.session.submit("r1", "go").unwrap().wait().await,
        json!({"status": "completed", "output": "done"})
    );
    assert_eq!(
        user_tools(&router.lane(CHILD_MARKER).requests()[0]),
        vec!["b".to_owned()]
    );
    let records = latest_records(
        directory.path(),
        opened.session.session_id(),
        "conversation:child:",
    );
    assert_eq!(records[0].1["birthTools"], json!(["b"]));
    opened.server.close().await;
}

#[tokio::test]
async fn widening_authorization_does_not_reach_an_existing_child() {
    // 创建时 c 被拒绝 → 出生面 [b]。之后放行,已在的 child 仍是 [b],新 child 才带上 c。
    let directory = TempDir::new();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let denied = Arc::new(AtomicBool::new(true));
    let gate = Arc::new(Latch::default());
    let started = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("child")),
                dynamic(observe_newest()),
                plain(create_call("later")),
                dynamic(observe_newest()),
                plain(text_result("done")),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                gated(
                    Arc::clone(&gate),
                    Some(Arc::clone(&started)),
                    text_result("thinking"),
                ),
                plain(end_call("first")),
                plain(end_call("later")),
            ]),
        ),
    ]);
    let opened = open(
        directory.path(),
        &Uuid::new_v4().to_string(),
        router.clone(),
        names(&["a", "b", "c"]),
        vec![target("probe", CHILD_MARKER, &["b", "c"])],
        deny_execute("c", Arc::clone(&denied)),
        registered(&executed),
        None,
    )
    .await;
    let submission = opened.session.submit("r1", "go").unwrap();
    tokio::time::timeout(Duration::from_secs(3), started.wait())
        .await
        .expect("the first child issued its request");
    denied.store(false, Ordering::SeqCst);
    gate.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );
    let requests = router.lane(CHILD_MARKER).requests();
    assert_eq!(user_tools(&requests[0]), vec!["b".to_owned()]);
    assert_eq!(user_tools(&requests[1]), vec!["b".to_owned()]);
    assert_eq!(
        user_tools(&requests[2]),
        vec!["b".to_owned(), "c".to_owned()]
    );
    let records = latest_records(
        directory.path(),
        opened.session.session_id(),
        "conversation:child:",
    );
    let birth = |key: &str| {
        records
            .iter()
            .find(|(_, record)| record["delegationKey"] == key)
            .unwrap()
            .1["birthTools"]
            .clone()
    };
    assert_eq!(birth("child"), json!(["b"]));
    assert_eq!(birth("later"), json!(["b", "c"]));
    opened.server.close().await;
}

#[tokio::test]
async fn cold_reopen_restores_the_recorded_face() {
    // 中断后续等:子项按记录恢复 [b],当前授权放行 c 也不把它加回来。
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let denied = Arc::new(AtomicBool::new(true));
    let gate = Arc::new(Latch::default());
    let started = Arc::new(Latch::default());
    let targets = vec![
        target("probe", CHILD_MARKER, &["b", "c"]),
        target("deep", DEEP_MARKER, &["b"]),
    ];
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![plain(create_call("child")), dynamic(observe_newest())]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                plain(create_deep()),
                dynamic(observe_newest()),
                gated(Arc::clone(&gate), None, text_result("never")),
            ]),
        ),
        (
            DEEP_MARKER,
            Lane::new(vec![gated(
                Arc::new(Latch::default()),
                Some(Arc::clone(&started)),
                text_result("never"),
            )]),
        ),
    ]);
    let opened = open(
        directory.path(),
        &session_id,
        router,
        names(&["a", "b", "c"]),
        targets.clone(),
        deny_execute("c", denied),
        registered(&executed),
        None,
    )
    .await;
    let _submission = opened.session.submit("r1", "go").unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        started.wait().await;
        loop {
            let running = latest_records(directory.path(), &session_id, "call:")
                .iter()
                .filter(|(_, call)| {
                    call["name"] == "conversation_observe" && call["status"] == "running"
                })
                .count();
            if running >= 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("parent and child both admitted their waits");
    let before = latest_records(directory.path(), &session_id, "conversation:child:");
    assert_eq!(before.len(), 2);
    assert!(
        before
            .iter()
            .all(|(_, record)| record["birthTools"] == json!(["b"]))
    );
    opened.server.close().await;

    let resumed = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![plain(text_result("resumed"))]),
        ),
        (CHILD_MARKER, Lane::new(vec![plain(end_call("late"))])),
        (DEEP_MARKER, Lane::new(Vec::new())),
    ]);
    let reopened = open(
        directory.path(),
        &session_id,
        resumed.clone(),
        names(&["a", "b", "c"]),
        targets,
        Arc::new(|_access: &Value| Decision::Allow),
        registered(&executed),
        None,
    )
    .await;
    assert!(
        resumed.lane(CHILD_MARKER).requests().is_empty(),
        "cold open does not drive the child"
    );
    assert!(reopened.session.recover().unwrap());
    assert_eq!(
        reopened.session.submit("r1", "go").unwrap().wait().await,
        json!({"status": "completed", "output": "resumed"})
    );
    let requests = resumed.lane(CHILD_MARKER).requests();
    assert_eq!(
        user_tools(requests.last().expect("the restored child sampled")),
        vec!["b".to_owned()]
    );
    reopened.server.close().await;
}

#[tokio::test]
async fn empty_birth_face_keeps_system_tools() {
    // channel [a] ∩ 目标 [c] = ∅ → 没有用户工具,系统工具照常,child 仍可完成。
    let directory = TempDir::new();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("child")),
                plain(text_result("done")),
            ]),
        ),
        (CHILD_MARKER, Lane::new(vec![plain(end_call("found"))])),
    ]);
    let opened = open(
        directory.path(),
        &Uuid::new_v4().to_string(),
        router.clone(),
        names(&["a"]),
        vec![target("probe", CHILD_MARKER, &["c"])],
        Arc::new(|_access: &Value| Decision::Allow),
        registered(&executed),
        None,
    )
    .await;
    assert_eq!(
        opened.session.submit("r1", "go").unwrap().wait().await,
        json!({"status": "completed", "output": "done"})
    );
    let request = &router.lane(CHILD_MARKER).requests()[0];
    assert_eq!(user_tools(request), Vec::<String>::new());
    assert_eq!(
        tool_names(request),
        vec![
            "conversation_create".to_owned(),
            "conversation_observe".to_owned(),
            "conversation_cancel".to_owned(),
            "conversation_message".to_owned(),
            "read_artifact".to_owned(),
            "end".to_owned(),
        ]
    );
    let records = latest_records(
        directory.path(),
        opened.session.session_id(),
        "conversation:child:",
    );
    assert_eq!(records[0].1["birthTools"], json!([]));
    assert_eq!(records[0].1["status"], "completed");
    opened.server.close().await;
}

#[tokio::test]
async fn birth_ceiling_does_not_replace_current_authorization() {
    // 出生面含 b 不等于获得许可:创建后撤销 execute,b 不执行,child 照常推进。
    let directory = TempDir::new();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let revoked = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(Latch::default());
    let started = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("child")),
                dynamic(observe_newest()),
                plain(text_result("done")),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                gated(
                    Arc::clone(&gate),
                    Some(Arc::clone(&started)),
                    tool_result(&[("b", r#"{"note": "x"}"#)]),
                ),
                plain(end_call("ok")),
            ]),
        ),
    ]);
    let opened = open(
        directory.path(),
        &Uuid::new_v4().to_string(),
        router.clone(),
        names(&["a", "b"]),
        vec![target("probe", CHILD_MARKER, &["b"])],
        deny_execute("b", Arc::clone(&revoked)),
        registered(&executed),
        None,
    )
    .await;
    let submission = opened.session.submit("r1", "go").unwrap();
    tokio::time::timeout(Duration::from_secs(3), started.wait())
        .await
        .expect("the child issued the request that will call b");
    revoked.store(true, Ordering::SeqCst);
    gate.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );
    assert!(executed.lock().unwrap().is_empty());
    let rejected = latest_records(directory.path(), opened.session.session_id(), "call:")
        .into_iter()
        .find(|(_, call)| call["name"] == "b")
        .expect("b was declared");
    assert_eq!(
        (
            rejected.1["status"].as_str(),
            rejected.1["error"]["code"].as_str()
        ),
        (Some("not-executed"), Some("forbidden"))
    );
    opened.server.close().await;
}

#[tokio::test]
async fn cold_reopen_rejects_a_missing_or_duplicate_birth_face() {
    for birth in [None, Some(json!(["b", "b"]))] {
        let directory = TempDir::new();
        let session_id = Uuid::new_v4().to_string();
        let executed = Arc::new(Mutex::new(Vec::new()));
        let router = Router::new(vec![
            (
                PARENT_MARKER,
                Lane::new(vec![
                    plain(create_call("child")),
                    plain(text_result("done")),
                ]),
            ),
            (CHILD_MARKER, Lane::new(vec![plain(end_call("found"))])),
        ]);
        let opened = open(
            directory.path(),
            &session_id,
            router,
            names(&["a", "b"]),
            vec![target("probe", CHILD_MARKER, &["b"])],
            Arc::new(|_access: &Value| Decision::Allow),
            registered(&executed),
            None,
        )
        .await;
        assert_eq!(
            opened.session.submit("r1", "go").unwrap().wait().await,
            json!({"status": "completed", "output": "done"})
        );
        opened.server.close().await;
        rewrite_birth(directory.path(), &session_id, birth);
        let server = assemble(
            directory.path(),
            Router::new(vec![
                (PARENT_MARKER, Lane::new(Vec::new())),
                (CHILD_MARKER, Lane::new(Vec::new())),
            ]),
            names(&["a", "b"]),
            vec![target("probe", CHILD_MARKER, &["b"])],
            Arc::new(|_access: &Value| Decision::Allow),
            registered(&executed),
            None,
        );
        let error = match server
            .create_session("chat", &session_id, principal(), None)
            .await
        {
            Ok(_) => panic!("an illegal birth face is corrupt"),
            Err(error) => error.code,
        };
        assert_eq!(error, "corrupt-session");
        server.close().await;
    }
}
