//! 委派端到端测试(F7):创建/观察等待、等待环、ask/send、代数与容量上限、
//! 父级 join、取消级联、恢复续等、稳定 key 幂等与声明校验。
//!
//! 十一场景对齐 `python/tests/test_delegation.py`。自带替身与临时目录,与其他
//! 集成测试二进制互不共享代码。语言差异:①协议替身按系统前缀标记把每次流
//! 路由到各对话 lane,多级子树用带独立指令的第二个委派目标区分路由,避免
//! 共享 lane 的脚本错位;②互等场景中"哪一方先接纳等待"取决于调度,断言按
//! "恰一方失败且细节自洽"书写,不依赖具体次序;③恢复/取消场景的孙级用
//! 开工闩锁与门控采样建模"中断时在途",不靠 sleep 与异常退出驱动任务;
//! ④声明校验场景只覆盖 Rust 类型可表达的形状错误(maxChildren=0、target
//! 缺 end、保留工具名),maxGeneration 类型错误不可表达。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Delegation, InteractiveChannel, ModelStream, Protocol,
    Replay, ServerOptions, Session, Submission, ToolDefinition, WorkflowConfiguration,
    define_delegation, define_interactive_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const PARENT_MARKER: &str = "Chat briefly.";
const CHILD_MARKER: &str = "Probe deeply.";
const DEEP_MARKER: &str = "Probe the deep tree.";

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

fn create_call(key: &str, target: &str, material: &str) -> Value {
    tool_result(&[(
        "conversation_create",
        &json!({"key": key, "target": target, "material": material}).to_string(),
    )])
}

fn delegation(max_generation: u64, max_children: u64) -> Option<Delegation> {
    Some(
        define_delegation(Delegation {
            max_generation,
            max_children,
            targets: vec![
                WorkflowConfiguration {
                    name: "probe".into(),
                    model: "prov/text".into(),
                    instructions: CHILD_MARKER.into(),
                    end: Some(json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})),
                    ..Default::default()
                },
                WorkflowConfiguration {
                    name: "probe_deep".into(),
                    model: "prov/text".into(),
                    instructions: DEEP_MARKER.into(),
                    end: Some(json!({"type": "object"})),
                    ..Default::default()
                },
            ],
        })
        .unwrap(),
    )
}

/// 一次性闩锁:释放后保持释放;notify_one 语义不丢唤醒。
#[derive(Default)]
struct Latch {
    open: std::sync::atomic::AtomicBool,
    notify: Notify,
}

impl Latch {
    fn open(&self) {
        self.open.store(true, std::sync::atomic::Ordering::SeqCst);
        self.notify.notify_one();
    }

    async fn wait(&self) {
        while !self.open.load(std::sync::atomic::Ordering::SeqCst) {
            self.notify.notified().await;
        }
    }
}

/// 一次结果:固定事件,或按当前请求历史动态构造。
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

fn built(build: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Builder {
    Builder::Built(Arc::new(build))
}

/// lane 的一项:结果可直接给出,或先过一道门并宣告已开工。
struct Item {
    gate: Option<Arc<Latch>>,
    started: Option<Arc<Latch>>,
    result: Builder,
}

fn plain(result: Value) -> Item {
    Item {
        gate: None,
        started: None,
        result: fixed(result),
    }
}

fn dynamic(build: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Item {
    Item {
        gate: None,
        started: None,
        result: built(build),
    }
}

fn gated(gate: Arc<Latch>, started: Option<Arc<Latch>>, result: Value) -> Item {
    Item {
        gate: Some(gate),
        started,
        result: fixed(result),
    }
}

/// 一个对话的脚本案 lane。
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

/// 按系统前缀把每次流路由到标记匹配的对话 lane。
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

    fn requests(&self) -> Vec<Value> {
        let mut all = Vec::new();
        for (_, lane) in &self.lanes {
            all.extend(lane.requests());
        }
        all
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

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-delegation-{}", Uuid::new_v4()));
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

fn assemble(
    data_dir: &Path,
    protocol: Arc<dyn Protocol>,
    delegation: Option<Delegation>,
) -> AgentServer {
    assemble_with(
        data_dir,
        protocol,
        delegation,
        Arc::new(|_access: &Value| Decision::Allow) as Authorize,
        None,
    )
}

/// 同 [`assemble`],但可注入授权与一个带来源的 `query` 读取工具。
fn assemble_with(
    data_dir: &Path,
    protocol: Arc<dyn Protocol>,
    delegation: Option<Delegation>,
    authorize: Authorize,
    query: Option<&str>,
) -> AgentServer {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_MARKER.into(),
        tools: query.map(|_| vec!["query".into()]),
        delegation,
        ..Default::default()
    })
    .unwrap();
    let options = ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: query.map(query_tool).into_iter().collect(),
    };
    AgentServer::create(options).unwrap()
}

/// 一个读取 `doc:private` 的用户工具:send 冻结它的来源。
fn query_tool(blob: &str) -> ToolDefinition {
    let value = json!({"found": blob});
    ToolDefinition {
        name: "query".into(),
        description: "Look one record up".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(move |_| {
            let value = value.clone();
            Box::pin(async move { Ok(value) })
        }),
        to_model: None,
        sources: vec!["doc:private".into()],
        replay: Replay::Safe,
    }
}

/// 日志行:seq 加整批变更。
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

/// 前缀匹配记录的最新值(按键有序)。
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
    latest.sort_by(|a, b| a.0.cmp(&b.0));
    latest
}

/// 记录达到某状态的日志 seq。
fn seq_of(data_dir: &Path, session_id: &str, record_id: &str, status: &str) -> u64 {
    for (seq, changes) in journal_rows(data_dir, session_id) {
        if changes
            .iter()
            .any(|change| change["id"] == record_id && change["value"]["status"] == status)
        {
            return seq;
        }
    }
    panic!("no {status} commit for {record_id}");
}

/// 主对话某系统工具的首个回执。
fn receipt(session: &Session, name: &str) -> Value {
    let page = session
        .messages(solaris_agent::MessageQuery {
            limit: Some(200),
            ..Default::default()
        })
        .unwrap();
    let found = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "tool" && message["name"] == name)
        .expect("receipt exists");
    serde_json::from_str(found["content"].as_str().unwrap()).unwrap()
}

/// 调用方历史里最新的已创建 child conversationId。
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

/// 按当前请求历史动态构造的 observe 调用:等最新创建的 child。
fn observe_newest() -> impl Fn(&Value) -> Value + Send + Sync {
    move |request: &Value| {
        let id = last_created_id(request);
        tool_result(&[(
            "conversation_observe",
            &json!({"conversationIds": [id], "wait": true}).to_string(),
        )])
    }
}

/// 按当前请求历史动态构造的 observe 调用:等调用方自己的父对话。
fn observe_parent() -> impl Fn(&Value) -> Value + Send + Sync {
    move |request: &Value| {
        let prefix = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        let at = prefix
            .find("parent conversation ID is ")
            .expect("identity line")
            + "parent conversation ID is ".len();
        let parent = prefix[at..at + 36].to_owned();
        tool_result(&[(
            "conversation_observe",
            &json!({"conversationIds": [parent], "wait": true}).to_string(),
        )])
    }
}

/// 按当前请求历史动态构造的 message 调用:作用于最新创建的 child。
fn message_call(mode: &str, content: &str) -> impl Fn(&Value) -> Value + Send + Sync {
    let mode = mode.to_owned();
    let content = content.to_owned();
    move |request: &Value| {
        let id = last_created_id(request);
        tool_result(&[(
            "conversation_message",
            &json!({"mode": mode, "conversationId": id, "content": content}).to_string(),
        )])
    }
}

/// 按当前请求历史动态构造的 cancel 调用:作用于最新创建的 child。
fn cancel_newest() -> impl Fn(&Value) -> Value + Send + Sync {
    move |request: &Value| {
        let id = last_created_id(request);
        tool_result(&[(
            "conversation_cancel",
            &json!({"conversationId": id}).to_string(),
        )])
    }
}

#[tokio::test]
async fn observe_wait_returns_when_the_child_completes() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe", "find it")),
                plain(tool_result(&[(
                    "conversation_observe",
                    r#"{"wait": true}"#,
                )])),
                plain(text_result("done")),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![plain(tool_result(&[(
                "end",
                r#"{"answer": "found"}"#,
            )]))]),
        ),
    ]);
    let server = assemble(directory.path(), router.clone(), delegation(2, 4));
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );

    // 创建回执:身份、代数与等待参数;观察回执:有界摘要与 completed 原因。
    let created = receipt(&session, "conversation_create");
    let child_id = created["conversationId"].as_str().unwrap().to_owned();
    assert_eq!(created["generation"], 1);
    assert_eq!(created["status"], "working");
    assert_eq!(
        created["wait"],
        json!({"conversationIds": [child_id.clone()], "wait": true})
    );
    let observed = receipt(&session, "conversation_observe");
    assert_eq!(observed["reason"], "completed");
    assert_eq!(observed["items"][0]["conversationId"], child_id.clone());
    assert_eq!(observed["items"][0]["status"], "completed");
    assert_eq!(observed["items"][0]["generation"], 1);

    // 子对话完成于 end 候选,记录与创建批同 journal 行原子提交。
    // 主 turn 是接纳批写入的第一条 r1 turn 记录(子对话 turn 同属 r1 且也在
    // 之后落为 completed);按 journal 顺序取第一条,与 Python 的插入序语义一致。
    let parent_turn = journal_rows(directory.path(), &session_id)
        .into_iter()
        .flat_map(|(_, changes)| changes)
        .find(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("turn:")
                && change["value"]["requestId"] == "r1"
        })
        .map(|change| change["value"]["turnId"].as_str().unwrap().to_owned())
        .unwrap();
    let child_key = format!("conversation:child:{parent_turn}:a");
    let children = latest_records(directory.path(), &session_id, &child_key);
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].1["status"], "completed");
    assert_eq!(children[0].1["candidate"], json!({"answer": "found"}));
    let create_row = journal_rows(directory.path(), &session_id)
        .into_iter()
        .find(|(_, changes)| changes.iter().any(|change| change["id"] == child_key))
        .unwrap()
        .1;
    let ids: Vec<&str> = create_row
        .iter()
        .map(|change| change["id"].as_str().unwrap())
        .collect();
    assert!(ids.iter().any(|id| id.starts_with("turn:")));
    assert!(ids.iter().any(|id| id.starts_with("call:")));
    assert!(ids.iter().any(|id| id.starts_with("message:")));

    // 主对话请求注入四个委派系统工具,排序为系统工具、read_artifact、end。
    let parent_requests = router.lane(PARENT_MARKER).requests();
    let names: Vec<&str> = parent_requests[0]["payload"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|spec| spec["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "conversation_create",
            "conversation_observe",
            "conversation_cancel",
            "conversation_message",
            "read_artifact",
            "end"
        ]
    );
    server.close().await;
}

#[tokio::test]
async fn mutual_wait_reports_wait_deadlock_without_crashing() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe", "find it")),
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
                dynamic(observe_parent()),
                plain(tool_result(&[("end", r#"{"answer": "ok"}"#)])),
            ]),
        ),
    ]);
    let server = assemble(directory.path(), router, delegation(2, 4));
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );

    let failed: Vec<Value> = latest_records(directory.path(), &session_id, "call:")
        .into_iter()
        .map(|(_, value)| value)
        .filter(|call| {
            call["name"] == "conversation_observe"
                && call["status"] == "failed"
                && call["error"]["code"] == "wait-deadlock"
        })
        .collect();
    assert_eq!(failed.len(), 1, "互等恰好拒绝一方");
    let blocked = &failed[0];
    let details = &blocked["error"]["details"];
    assert_eq!(details["constraint"], "wait-cycle");
    let caller = details["conversationId"].as_str().unwrap();
    let target = details["targetConversationId"].as_str().unwrap();
    assert_ne!(caller, target);
    // 失败调用的原始参数点名 targetConversationId,细节与调用自洽。
    let arguments: Value = serde_json::from_str(blocked["rawArguments"].as_str().unwrap()).unwrap();
    assert_eq!(arguments["conversationIds"][0].as_str(), Some(target));
    // 被拒绝的一方不停止:双方对话照常推进,不永久挂起。
    let statuses: Vec<String> =
        latest_records(directory.path(), &session_id, "conversation:child:")
            .into_iter()
            .map(|(_, value)| value["status"].as_str().unwrap().to_owned())
            .collect();
    assert_eq!(statuses, vec!["completed".to_owned()]);
    server.close().await;
}

#[tokio::test]
async fn ask_answers_from_the_target_closed_snapshot() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe", "source material")),
                plain(tool_result(&[(
                    "conversation_observe",
                    r#"{"wait": true}"#,
                )])),
                dynamic(message_call("ask", "what did you find")),
                plain(text_result("done")),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                plain(tool_result(&[("end", r#"{"answer": "nested"}"#)])),
                plain(text_result("the answer is nested")),
            ]),
        ),
    ]);
    let server = assemble(directory.path(), router.clone(), delegation(2, 4));
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );
    assert_eq!(
        receipt(&session, "conversation_message"),
        json!({"answer": "the answer is nested"})
    );

    // ask 请求:目标闭合快照 + 固定指令 + 问题,无工具定义。
    let requests = router.requests();
    let ask_request = requests
        .iter()
        .find(|request| {
            request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|message| {
                    message["content"]
                        .as_str()
                        .is_some_and(|content| content.contains("Answer this inquiry"))
                })
        })
        .unwrap();
    let payload = &ask_request["payload"];
    assert!(payload.get("tools").is_none(), "ask 请求不冻结工具");
    let roles: Vec<&str> = payload["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["role"].as_str().unwrap())
        .collect();
    assert_eq!(
        roles,
        ["system", "user", "assistant", "tool", "system", "user"]
    );
    assert_eq!(payload["messages"][1]["content"], "source material");
    let last = payload["messages"].as_array().unwrap().len() - 1;
    assert_eq!(payload["messages"][last]["content"], "what did you find");
    server.close().await;
}

#[tokio::test]
async fn send_material_is_consumed_at_the_next_boundary() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe", "find it")),
                dynamic(message_call("send", "focus on the second host")),
                plain(text_result("done")),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![plain(tool_result(&[("end", r#"{"answer": "ok"}"#)]))]),
        ),
    ]);
    let server = assemble(directory.path(), router.clone(), delegation(2, 4));
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );
    let sent = receipt(&session, "conversation_message");
    assert_eq!(sent["accepted"], true, "send 回执接纳确认: {sent}");

    let inbox: Vec<Value> = latest_records(directory.path(), &session_id, "inbox:")
        .into_iter()
        .map(|(_, value)| value)
        .collect();
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0]["delivery"], "consumed");

    // 子对话下一请求按接纳顺序携带内部消息;父级完成前先等待子项收尾。
    let child_requests = router.lane(CHILD_MARKER).requests();
    let content = child_requests[0]["payload"]["messages"][2]["content"]
        .as_str()
        .unwrap();
    assert!(
        content.contains("Internal message from conversation"),
        "{content}"
    );
    assert!(content.contains("focus on the second host"), "{content}");
    server.close().await;
}

#[tokio::test]
async fn a_pending_send_is_consumed_once_after_cold_reopen() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let send_gate = Arc::new(Latch::default());
    let sent = Arc::new(Latch::default());
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let revoke = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let material = "material accepted before cold reopen";
    // 接纳检查放行后立刻撤权:send 已提交,但唤醒后的观察复查不可投递,
    // 因此取消前的观察仍保持挂起,收件事实留在 pending。
    let authorize = {
        let (reads, revoke) = (Arc::clone(&reads), Arc::clone(&revoke));
        Arc::new(move |access: &Value| {
            let material_read = access["action"] == "read"
                && access.get("tool").is_none()
                && access["sources"]
                    .as_array()
                    .is_some_and(|sources| !sources.is_empty());
            if material_read
                && revoke.load(std::sync::atomic::Ordering::SeqCst)
                && reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0
            {
                return Decision::Deny;
            }
            Decision::Allow
        }) as Authorize
    };
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("c", "probe", "find it")),
                plain(tool_result(&[(
                    "conversation_observe",
                    r#"{"wait": true}"#,
                )])),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                plain(tool_result(&[("query", "{}")])),
                Item {
                    gate: Some(Arc::clone(&send_gate)),
                    started: None,
                    result: built(move |request| {
                        let prefix = request["payload"]["messages"][0]["content"]
                            .as_str()
                            .unwrap();
                        let at = prefix.find("parent conversation ID is ").unwrap()
                            + "parent conversation ID is ".len();
                        tool_result(&[(
                            "conversation_message",
                            &json!({
                                "mode": "send",
                                "conversationId": &prefix[at..at + 36],
                                "content": material,
                            })
                            .to_string(),
                        )])
                    }),
                },
                gated(
                    Arc::new(Latch::default()),
                    Some(Arc::clone(&sent)),
                    tool_result(&[("end", r#"{"answer": "never"}"#)]),
                ),
            ]),
        ),
    ]);
    let server = assemble_with(
        directory.path(),
        router,
        delegation(2, 4),
        authorize,
        Some("the record"),
    );
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let _submission = session.submit("r1", "go").unwrap();
    tokio::time::timeout(Duration::from_secs(3), async {
        while !latest_records(directory.path(), &session_id, "call:")
            .iter()
            .any(|(_, call)| call["name"] == "conversation_observe" && call["status"] == "running")
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("parent admitted its wait before the send");
    send_gate.open();
    tokio::time::timeout(Duration::from_secs(3), sent.wait())
        .await
        .expect("send receipt committed before the next child sample");
    // 唤醒已送达并复查为拒绝:观察仍在挂起,收件保持 pending。
    tokio::time::timeout(Duration::from_secs(3), async {
        while reads.load(std::sync::atomic::Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the wake recheck happened");
    let inbox = latest_records(directory.path(), &session_id, "inbox:");
    assert_eq!(inbox.len(), 1);
    let (inbox_id, message) = &inbox[0];
    assert_eq!(message["delivery"], "pending");
    let call_ref = message["messageId"].as_str().unwrap();
    let rows = journal_rows(directory.path(), &session_id);
    let accepted = &rows
        .iter()
        .find(|(_, changes)| changes.iter().any(|change| change["id"] == *inbox_id))
        .unwrap()
        .1;
    assert!(accepted.iter().any(|change| {
        change["id"] == format!("call:{call_ref}") && change["value"]["status"] == "succeeded"
    }));
    assert!(accepted.iter().any(|change| {
        change["value"]["role"] == "tool" && change["value"]["callRef"] == call_ref
    }));
    assert!(
        latest_records(directory.path(), &session_id, "call:")
            .iter()
            .all(|(_, call)| !(call["name"] == "conversation_observe"
                && call["status"] == "succeeded")),
        "the refused wake does not complete the wait"
    );
    server.close().await;
    assert_eq!(
        latest_records(directory.path(), &session_id, "inbox:")[0].1["delivery"],
        "pending"
    );

    let resumed = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![plain(text_result("resumed"))]),
        ),
        (CHILD_MARKER, Lane::new(Vec::new())),
    ]);
    // 恢复后的当前读取允许这份材料:原等待先看这条可投递消息,再消费一次。
    let server = assemble_with(
        directory.path(),
        resumed.clone(),
        delegation(2, 4),
        Arc::new(|_access: &Value| Decision::Allow) as Authorize,
        Some("the record"),
    );
    let reopened = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert!(
        resumed.requests().is_empty(),
        "cold open does not drive work"
    );
    assert!(reopened.recover().unwrap());
    assert_eq!(
        reopened.submit("r1", "go").unwrap().wait().await,
        json!({"status": "completed", "output": "resumed"})
    );
    let requests = resumed.lane(PARENT_MARKER).requests();
    let delivered: Vec<&Value> = requests[0]["payload"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| {
            message["role"] == "user"
                && message["content"]
                    .as_str()
                    .is_some_and(|text| text.contains(material))
        })
        .collect();
    assert_eq!(
        delivered.len(),
        1,
        "resumed requests: {requests:?}; inbox: {:?}",
        latest_records(directory.path(), &session_id, "inbox:")
    );
    assert!(
        delivered[0]["content"]
            .as_str()
            .unwrap()
            .contains("not authorization")
    );
    let rows = journal_rows(directory.path(), &session_id);
    let claimed: Vec<&Vec<Value>> = rows
        .iter()
        .filter(|(_, changes)| {
            changes.iter().any(|change| {
                change["id"] == *inbox_id && change["value"]["delivery"] == "consumed"
            })
        })
        .map(|(_, changes)| changes)
        .collect();
    assert_eq!(claimed.len(), 1, "the pending set is consumed once");
    assert!(
        claimed[0].iter().any(|change| {
            change["value"]["role"] == "user"
                && change["value"]["content"]
                    .as_str()
                    .is_some_and(|text| text.contains(material))
        }),
        "the entry and consumed mark share the original append"
    );
    assert_eq!(
        latest_records(directory.path(), &session_id, "inbox:")[0].1["delivery"],
        "consumed"
    );
    server.close().await;
}

#[tokio::test]
async fn generation_limit_hides_and_rejects_deep_creation() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe", "find it")),
                plain(text_result("done")),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                plain(tool_result(&[(
                    "conversation_create",
                    r#"{"key": "g", "target": "probe_deep"}"#,
                )])),
                plain(tool_result(&[("end", r#"{"answer": "deep"}"#)])),
            ]),
        ),
    ]);
    let server = assemble(directory.path(), router.clone(), delegation(1, 4));
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );

    // 第 1 代请求的工具面不暴露 create;伪造调用得到拒绝回执而非子对话。
    let child_requests = router.lane(CHILD_MARKER).requests();
    let child_request = &child_requests[0];
    let names: Vec<&str> = child_request["payload"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|spec| spec["name"].as_str().unwrap())
        .collect();
    assert!(!names.contains(&"conversation_create"), "{names:?}");

    let deep: Vec<Value> = latest_records(directory.path(), &session_id, "call:")
        .into_iter()
        .map(|(_, value)| value)
        .filter(|call| {
            call["name"] == "conversation_create"
                && call["error"]["code"] == "delegation-generation-limit"
        })
        .collect();
    assert_eq!(deep.len(), 1);
    assert_eq!(deep[0]["status"], "failed");
    assert_eq!(
        latest_records(directory.path(), &session_id, "conversation:child:").len(),
        1
    );
    server.close().await;
}

#[tokio::test]
async fn capacity_limit_rejects_beyond_max_children() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(tool_result(&[
                    (
                        "conversation_create",
                        r#"{"key": "a", "target": "probe", "material": "one"}"#,
                    ),
                    (
                        "conversation_create",
                        r#"{"key": "b", "target": "probe", "material": "two"}"#,
                    ),
                ])),
                plain(text_result("done")),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![plain(tool_result(&[("end", r#"{"answer": "ok"}"#)]))]),
        ),
    ]);
    let server = assemble(directory.path(), router, delegation(2, 1));
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );

    let rejected: Vec<Value> = latest_records(directory.path(), &session_id, "call:")
        .into_iter()
        .map(|(_, value)| value)
        .filter(|call| call["error"]["code"] == "delegation-capacity")
        .collect();
    assert_eq!(rejected.len(), 1);
    assert_eq!(rejected[0]["status"], "failed");
    assert_eq!(
        latest_records(directory.path(), &session_id, "conversation:child:").len(),
        1
    );
    server.close().await;
}

#[tokio::test]
async fn parent_completion_waits_for_the_children() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let gate = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe", "find it")),
                plain(text_result("done")),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![gated(
                Arc::clone(&gate),
                None,
                tool_result(&[("end", r#"{"answer": "slow"}"#)]),
            )]),
        ),
    ]);
    let server = assemble(directory.path(), router, delegation(2, 4));
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission: Arc<Submission> = session.submit("r1", "go").unwrap();

    // 子项被门控时,完成候选不得提前提交。
    assert!(
        tokio::time::timeout(Duration::from_millis(200), submission.wait())
            .await
            .is_err(),
        "join 前不得完成"
    );
    gate.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );

    let children = latest_records(directory.path(), &session_id, "conversation:child:");
    assert_eq!(children.len(), 1);
    let child_key = children[0].0.clone();
    // 主输入的完成即它 turn 的完成:终态唯一在 turn(D2),join 先于收尾。
    let parent_turn = latest_records(directory.path(), &session_id, "input:r1")
        .pop()
        .unwrap()
        .1["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        seq_of(directory.path(), &session_id, &child_key, "completed")
            < seq_of(
                directory.path(),
                &session_id,
                &format!("turn:{parent_turn}"),
                "completed"
            )
    );
    server.close().await;
}

#[tokio::test]
async fn cancel_stops_the_child_subtree() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let parent_gate = Arc::new(Latch::default());
    let deep_gate = Arc::new(Latch::default());
    let deep_started = Arc::new(Latch::default());
    // 父级第二轮(取消)等孙级开工后放行;子级与孙级各自被门控在采样中。
    let cancel_item = Item {
        gate: Some(Arc::clone(&parent_gate)),
        started: None,
        result: built(cancel_newest()),
    };
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("c", "probe", "find it")),
                cancel_item,
                plain(text_result("done")),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                plain(tool_result(&[(
                    "conversation_create",
                    r#"{"key": "g", "target": "probe_deep"}"#,
                )])),
                gated(Arc::new(Latch::default()), None, text_result("never")),
            ]),
        ),
        (
            DEEP_MARKER,
            Lane::new(vec![gated(
                Arc::clone(&deep_gate),
                Some(Arc::clone(&deep_started)),
                text_result("never"),
            )]),
        ),
    ]);
    let server = assemble(directory.path(), router, delegation(2, 4));
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    // 孙级已开工后放行父级取消:级联必须覆盖未收尾的孙级。
    deep_started.wait().await;
    parent_gate.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );

    assert_eq!(
        receipt(&session, "conversation_cancel"),
        json!({"conversationId": last_created_child(directory.path(), &session_id), "status": "cancelled"})
    );
    let mut statuses: Vec<String> =
        latest_records(directory.path(), &session_id, "conversation:child:")
            .into_iter()
            .map(|(_, value)| value["status"].as_str().unwrap().to_owned())
            .collect();
    statuses.sort_unstable();
    assert_eq!(statuses, ["cancelled", "cancelled"]);
    let mut turns: Vec<String> = latest_records(directory.path(), &session_id, "turn:")
        .into_iter()
        .map(|(_, value)| value["status"].as_str().unwrap().to_owned())
        .collect();
    turns.sort_unstable();
    assert_eq!(turns, ["cancelled", "cancelled", "completed"]);
    server.close().await;
}

/// 主对话最新创建的 child 的 conversationId(按创建回执顺序)。
fn last_created_child(directory: &Path, session_id: &str) -> String {
    let mut found = None;
    for (_, changes) in journal_rows(directory, session_id) {
        for change in changes {
            if change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("conversation:child:")
                && found.is_none()
                && change["value"]["status"] == "working"
            {
                found = change["value"]["conversationId"]
                    .as_str()
                    .map(str::to_owned);
            }
        }
    }
    // 取第一个被取消的 child:直接 child 先创建。
    let cancelled: Vec<Value> = latest_records(directory, session_id, "conversation:child:")
        .into_iter()
        .map(|(_, value)| value)
        .filter(|record| record["status"] == "cancelled")
        .collect();
    cancelled
        .iter()
        .find(|record| record["generation"] == 1)
        .and_then(|record| record["conversationId"].as_str())
        .map(str::to_owned)
        .or(found)
        .expect("a cancelled direct child")
}

#[tokio::test]
async fn recovery_resumes_the_admitted_wait() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let deep_started = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("c", "probe", "find it")),
                plain(tool_result(&[(
                    "conversation_observe",
                    r#"{"wait": true}"#,
                )])),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                plain(tool_result(&[(
                    "conversation_create",
                    r#"{"key": "g", "target": "probe_deep"}"#,
                )])),
                dynamic(observe_newest()),
            ]),
        ),
        (
            DEEP_MARKER,
            Lane::new(vec![gated(
                Arc::new(Latch::default()),
                Some(Arc::clone(&deep_started)),
                tool_result(&[("end", r#"{"answer": "never"}"#)]),
            )]),
        ),
    ]);
    let server = assemble(directory.path(), router, delegation(2, 4));
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let _submission = session.submit("r1", "go").unwrap();
    // 中断:父级与子级都挂在已接纳的 observe 等待上,孙级在采样中。
    deep_started.wait().await;
    server.close().await;
    let before: Vec<String> = latest_records(directory.path(), &session_id, "conversation:child:")
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    assert_eq!(before.len(), 2);

    // 重开:同一批子对话被续用,孙级以 result-unknown 收尾,子级完成。
    let resumed = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![plain(text_result("resumed"))]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![plain(tool_result(&[(
                "end",
                r#"{"answer": "late"}"#,
            )]))]),
        ),
        (DEEP_MARKER, Lane::new(Vec::new())),
    ]);
    let server = assemble(directory.path(), resumed.clone(), delegation(2, 4));
    let reopened = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    assert!(reopened.recover().unwrap());
    let replayed = reopened.submit("r1", "go").unwrap();
    assert_eq!(
        replayed.wait().await,
        json!({"status": "completed", "output": "resumed"})
    );

    let after = latest_records(directory.path(), &session_id, "conversation:child:");
    assert_eq!(
        after.iter().map(|(id, _)| id.clone()).collect::<Vec<_>>(),
        before,
        "稳定身份:同一批子对话被续用"
    );
    let mut terminals: Vec<(String, String)> = after
        .iter()
        .map(|(_, record)| {
            (
                record["status"].as_str().unwrap().to_owned(),
                record["code"].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect();
    terminals.sort();
    assert_eq!(
        terminals,
        vec![
            ("completed".to_owned(), String::new()),
            ("failed".to_owned(), "result-unknown".to_owned())
        ]
    );
    let candidate: Vec<&Value> = after
        .iter()
        .filter(|(_, record)| record["status"] == "completed")
        .map(|(_, record)| &record["candidate"])
        .collect();
    assert_eq!(candidate, vec![&json!({"answer": "late"})]);

    let waits: Vec<String> = latest_records(directory.path(), &session_id, "call:")
        .into_iter()
        .map(|(_, value)| value)
        .filter(|call| call["name"] == "conversation_observe")
        .map(|call| call["status"].as_str().unwrap().to_owned())
        .collect();
    assert!(
        waits.iter().all(|status| status == "succeeded"),
        "{waits:?}"
    );

    let observed: Vec<Value> = [reopened]
        .iter()
        .flat_map(|session| {
            session
                .messages(solaris_agent::MessageQuery {
                    limit: Some(200),
                    ..Default::default()
                })
                .unwrap()["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|message| {
                    message["role"] == "tool" && message["name"] == "conversation_observe"
                })
                .map(|message| {
                    serde_json::from_str::<Value>(message["content"].as_str().unwrap()).unwrap()
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        observed
            .iter()
            .any(|value| value["reason"] == "completed"
                && value["items"][0]["status"] == "completed")
    );
    server.close().await;
}

#[tokio::test]
async fn same_key_create_finds_the_same_child_or_reports_conflict() {
    let directory = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe", "find it")),
                plain(create_call("a", "probe", "different")),
                plain(create_call("a", "probe", "find it")),
                plain(text_result("done")),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![plain(tool_result(&[("end", r#"{"answer": "ok"}"#)]))]),
        ),
    ]);
    let server = assemble(directory.path(), router, delegation(2, 4));
    let session = server
        .create_session("chat", &session_id, principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );

    // 同 turn 同 key:重试找回同一子项,更换材料报冲突,不重复创建。
    // 失败回执的正文不是 JSON(错误文案),按 Python 同样跳过非对象内容。
    let creates: Vec<Value> = session
        .messages(solaris_agent::MessageQuery {
            limit: Some(200),
            ..Default::default()
        })
        .unwrap()["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| {
            message["role"] == "tool"
                && message["name"] == "conversation_create"
                && message["content"]
                    .as_str()
                    .is_some_and(|content| content.starts_with('{'))
        })
        .map(|message| serde_json::from_str::<Value>(message["content"].as_str().unwrap()).unwrap())
        .collect();
    let identities: std::collections::HashSet<&str> = creates
        .iter()
        .filter_map(|value| value["conversationId"].as_str())
        .collect();
    assert_eq!(identities.len(), 1, "同 key 找回同一子项: {creates:?}");

    let conflict: Vec<Value> = latest_records(directory.path(), &session_id, "call:")
        .into_iter()
        .map(|(_, value)| value)
        .filter(|call| call["error"]["code"] == "delegation-key-conflict")
        .collect();
    assert_eq!(conflict.len(), 1);
    assert_eq!(conflict[0]["status"], "failed");
    assert_eq!(
        latest_records(directory.path(), &session_id, "conversation:child:").len(),
        1
    );
    server.close().await;
}

#[test]
fn declaration_validation_and_reserved_tool_names() {
    use solaris_agent::{Execute, ToolDefinition};

    let execute: Execute =
        Arc::new(|_call: Value| Box::pin(futures_util::future::ready(Ok(json!({})))));
    let tool = |name: &str| ToolDefinition {
        name: name.to_owned(),
        description: "x".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::clone(&execute),
        to_model: None,
        sources: Vec::new(),
        replay: Default::default(),
    };
    // 四个 conversation_* 系统工具名与 end/read_artifact 同为保留名。
    for name in [
        "conversation_create",
        "conversation_observe",
        "conversation_cancel",
        "conversation_message",
    ] {
        assert_eq!(
            solaris_agent::define_tool(tool(name)).unwrap_err().code,
            "reserved-tool-name",
            "{name}"
        );
    }
    // 形状/边界错误报 invalid-delegation;Rust 的类型化声明使"maxGeneration
    // 非整数/缺 maxChildren"不可表达,等价以 Default 的 max_children=0 覆盖。
    let invalid = |delegation: Delegation| define_delegation(delegation).unwrap_err().code;
    assert_eq!(
        invalid(Delegation {
            max_generation: 1,
            ..Default::default()
        }),
        "invalid-delegation"
    );
    assert_eq!(
        invalid(Delegation {
            max_generation: 1,
            max_children: 0,
            targets: Vec::new(),
        }),
        "invalid-delegation"
    );
    assert_eq!(
        invalid(Delegation {
            max_generation: 1,
            max_children: 1,
            targets: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: "x".into(),
                end: None,
                ..Default::default()
            }],
        }),
        "invalid-delegation",
        "target 缺 end schema"
    );
}
