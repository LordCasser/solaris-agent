//! workflow 调查作为委派父级(F7b 执行接线):创建/观察等待、join 闸门、child
//! 观察父调查、取消级联与恢复收束。
//!
//! 六场景对齐 `typescript/test/workflow.test.ts` 的 `F7` 组(调查内 create +
//! observe(wait) 等 child 收尾、end 候选不得先于 child 提交、child 以显式 id
//! 观察父调查、workflow 取消级联 child 子树、恢复收束被打断的调查子树),另加
//! 一条本语言补强:无委派声明时调查的工具面不含 `conversation_*`。
//!
//! 语言差异:①协议替身按系统前缀标记把每次流路由到各对话 lane,并用闩锁把
//! child 的采样停在"在途"位置,因此 join 与取消竞争可确定验证;②委派目标的
//! 系统前缀与调查前缀用不同指令标记区分;③取消用 `Arc<Session>` 上的异步
//! `cancel()`(await 到驱动任务结算为止)。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, CancelOptions, Channel, Decision, Delegation, Error, ModelStream,
    Protocol, ServerOptions, Session, Submission, WorkflowChannel, WorkflowConfiguration,
    WorkflowContext, define_delegation, define_workflow_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const SCOUT_MARKER: &str = "Scout broadly.";
const DIG_MARKER: &str = "Dig narrowly.";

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

fn end_call(answer: &str) -> Value {
    tool_result(&[("end", &json!({"answer": answer}).to_string())])
}

fn observe_wait() -> Value {
    tool_result(&[("conversation_observe", r#"{"wait": true}"#)])
}

/// 一次性闩锁:打开后保持打开;`notify_waiters` 不丢已到达的等待方。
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

/// 一项的结果来源:固定事件,或按当前请求(含它的前缀与历史)动态构造。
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

/// lane 的一项:结果可直接给出,或先过一道门(建模"在途"采样)。
struct Item {
    gate: Option<Arc<Latch>>,
    result: Builder,
}

fn plain(result: Value) -> Item {
    Item {
        gate: None,
        result: Builder::Fixed(result),
    }
}

fn gated(gate: Arc<Latch>, result: Value) -> Item {
    Item {
        gate: Some(gate),
        result: Builder::Fixed(result),
    }
}

/// 按当前请求构造结果的一项:用于"先读自己的前缀再调用"的场景。
fn dynamic(build: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Item {
    Item {
        gate: None,
        result: Builder::Built(Arc::new(build)),
    }
}

/// 一个对话的脚本案 lane;同时记录它的每次请求(工具面断言用)。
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

    /// 这一 lane 收到的第一个请求里模型可见的工具名。
    fn tool_names(&self) -> Vec<String> {
        let requests = self.requests();
        requests
            .first()
            .and_then(|request| request["payload"]["tools"].as_array())
            .into_iter()
            .flatten()
            .filter_map(|spec| spec["name"].as_str().map(str::to_owned))
            .collect()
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
            lane.requests.lock().unwrap().push(request.clone());
            let item = lane
                .items
                .lock()
                .unwrap()
                .pop_front()
                .expect("scripted lane exhausted");
            return Ok(Box::pin(futures_util::stream::once(async move {
                if let Some(gate) = &item.gate {
                    gate.wait().await;
                }
                Ok(item.result.build(&request))
            })));
        }
        Err(Error::new("unknown-lane", 500))
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("solaris-workflow-delegation-{}", Uuid::new_v4()));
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

fn scout_configuration() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "scout".into(),
        model: "prov/text".into(),
        instructions: SCOUT_MARKER.into(),
        end: Some(end_schema()),
        ..Default::default()
    }
}

fn dig_target() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "dig".into(),
        model: "prov/text".into(),
        instructions: DIG_MARKER.into(),
        end: Some(end_schema()),
        ..Default::default()
    }
}

/// 委派声明:第 0 代是调查,maxGeneration 1 让第 1 代 child 不再看到 create。
fn f7_delegation() -> Delegation {
    define_delegation(Delegation {
        max_generation: 1,
        max_children: 2,
        targets: vec![dig_target()],
    })
    .unwrap()
}

/// 调查跑到底再 finish 的 advance。
fn scout_advance() -> Advance {
    Arc::new(|_state: Value, ctx: WorkflowContext| {
        Box::pin(async move {
            let candidate = ctx
                .investigate("k", "scout", Some("scout material"))
                .await?;
            ctx.finish(candidate)?;
            Ok(())
        })
    })
}

fn declared_channel(delegation: Option<Delegation>) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![scout_configuration()],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|content: &str| Ok(serde_json::from_str(content).unwrap_or(Value::Null))),
        advance: scout_advance(),
        read_output: None,
        delegation,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}

fn server(data_dir: &Path, channel: Channel, protocol: Arc<dyn Protocol>) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

async fn open(server: &AgentServer, channel: &str, session_id: &str) -> Arc<Session> {
    server
        .create_session(channel, session_id, principal(), None)
        .await
        .unwrap()
}

/// 日志行:seq 加整批变更。
fn journal_rows(data_dir: &Path, session_id: &str) -> Vec<(u64, Vec<Value>)> {
    let path = data_dir.join("flow").join(format!("{session_id}.jsonl"));
    std::fs::read_to_string(path)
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
    latest.sort_by(|left, right| left.0.cmp(&right.0));
    latest
}

/// 记录达到某状态的日志 seq。
fn seq_of(data_dir: &Path, session_id: &str, record_id: &str, status: &str) -> u64 {
    journal_rows(data_dir, session_id)
        .into_iter()
        .find(|(_, changes)| {
            changes
                .iter()
                .any(|change| change["id"] == record_id && change["value"]["status"] == status)
        })
        .map(|(seq, _)| seq)
        .unwrap_or_else(|| panic!("no {status} commit for {record_id}"))
}

/// 一条对话自己记录里的已提交消息(调查与 child 都用各自的 conversationId 定位)。
fn conversation_messages(data_dir: &Path, session_id: &str, conversation_id: &str) -> Vec<Value> {
    journal_rows(data_dir, session_id)
        .into_iter()
        .flat_map(|(_, changes)| changes)
        .filter(|change| {
            change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with(&format!("message:{conversation_id}:")))
        })
        .map(|change| change["value"].clone())
        .collect()
}

/// 某对话里某个系统工具的最新回执正文。
fn latest_receipt(data_dir: &Path, session_id: &str, conversation_id: &str, name: &str) -> Value {
    let messages = conversation_messages(data_dir, session_id, conversation_id);
    let message = messages
        .iter()
        .rfind(|message| message["role"] == "tool" && message["name"] == name)
        .unwrap_or_else(|| panic!("no {name} receipt"));
    serde_json::from_str(message["content"].as_str().unwrap_or_default()).unwrap_or(Value::Null)
}

/// 轮询一个已提交事实;超时即失败,不挂起。
async fn until(check: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !check() {
        assert!(
            std::time::Instant::now() < deadline,
            "condition not reached in time"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// 调查对话记录在日志里的 id。
const INVESTIGATION: &str = "conversation:investigation:k";

/// 一个 child 前缀里声明的父 conversationId。
fn parent_id_of(request: &Value) -> String {
    let prefix = request["payload"]["messages"][0]["content"]
        .as_str()
        .unwrap_or_default();
    let at = prefix
        .find("parent conversation ID is ")
        .expect("identity line")
        + "parent conversation ID is ".len();
    prefix[at..]
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '-')
        .next()
        .unwrap_or_default()
        .to_owned()
}

/// 1) 调查是第 0 代父级:工具面注入四个协调工具,child 记录归属调查且为第 1 代。
#[tokio::test]
async fn an_investigation_creates_a_child_and_waits_on_it() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let gate = Arc::new(Latch::default());
    let scout = Lane::new(vec![
        plain(create_call("c", "dig", "find it")),
        plain(observe_wait()),
        plain(end_call("found")),
    ]);
    let dig = Lane::new(vec![gated(Arc::clone(&gate), end_call("dug"))]);
    let router = Router::new(vec![
        (SCOUT_MARKER, Arc::clone(&scout)),
        (DIG_MARKER, Arc::clone(&dig)),
    ]);
    let server = server(
        data_dir.path(),
        declared_channel(Some(f7_delegation())),
        router,
    );
    let session = open(&server, "flow", &session_id).await;
    let submission = session.submit("r1", "{}").unwrap();
    // child 在途期间调查的 observe 已接纳为 running;放行后 child 收尾并唤醒等待。
    until(|| {
        latest_records(data_dir.path(), &session_id, "call:")
            .into_iter()
            .any(|(_, call)| call["name"] == "conversation_observe" && call["status"] == "running")
    })
    .await;
    gate.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"answer": "found"}})
    );

    // 调查的工具面:第 0 代看得到 create,顺序是协调工具 → read_artifact → end。
    assert_eq!(
        scout.tool_names(),
        vec![
            "conversation_create".to_owned(),
            "conversation_observe".to_owned(),
            "conversation_cancel".to_owned(),
            "conversation_message".to_owned(),
            "read_artifact".to_owned(),
            "end".to_owned(),
        ]
    );
    // 第 1 代 child 不再看到 create,但保留其余协调工具。
    assert_eq!(
        dig.tool_names(),
        vec![
            "conversation_observe".to_owned(),
            "conversation_cancel".to_owned(),
            "conversation_message".to_owned(),
            "read_artifact".to_owned(),
            "end".to_owned(),
        ]
    );

    // child 记录:归属调查(而非 interactive 主对话),第 1 代,候选来自它的 end。
    let children = latest_records(data_dir.path(), &session_id, "conversation:child:");
    assert_eq!(children.len(), 1);
    let (child_key, child) = &children[0];
    assert_eq!(child["generation"], 1);
    assert_eq!(child["status"], "completed");
    assert_eq!(child["candidate"], json!({"answer": "dug"}));
    assert_eq!(child["parent"]["conversationKey"], INVESTIGATION);
    let investigation = latest_records(data_dir.path(), &session_id, INVESTIGATION)
        .pop()
        .unwrap()
        .1;
    assert_eq!(
        child["parent"]["conversationId"],
        investigation["conversationId"]
    );
    assert!(
        child_key.starts_with(&format!(
            "conversation:child:{}:c",
            child["parent"]["turnId"].as_str().unwrap()
        )),
        "child 稳定 key 锚在调查自己的 turn 上"
    );

    // 挂起的 observe 回执是 child 收尾后的有界摘要。
    let observed = latest_receipt(
        data_dir.path(),
        &session_id,
        investigation["conversationId"].as_str().unwrap(),
        "conversation_observe",
    );
    assert_eq!(observed["reason"], "completed");
    assert_eq!(
        observed["items"][0],
        json!({
            "conversationId": child["conversationId"],
            "generation": 1,
            "status": "completed",
            "activity": "completed",
            "modelCalls": 1,
            "toolCalls": 1,
        })
    );
    server.close().await;
}

/// 2) join 闸门:end 候选不得先于 child 收尾提交。
#[tokio::test]
async fn an_investigation_completion_waits_for_its_children() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let gate = Arc::new(Latch::default());
    let scout = Lane::new(vec![
        plain(create_call("c", "dig", "find it")),
        plain(end_call("found")),
    ]);
    let dig = Lane::new(vec![gated(Arc::clone(&gate), end_call("dug"))]);
    let router = Router::new(vec![
        (SCOUT_MARKER, Arc::clone(&scout)),
        (DIG_MARKER, Arc::clone(&dig)),
    ]);
    let server = server(
        data_dir.path(),
        declared_channel(Some(f7_delegation())),
        router,
    );
    let session = open(&server, "flow", &session_id).await;
    let submission: Arc<Submission> = session.submit("r1", "{}").unwrap();
    until(|| latest_records(data_dir.path(), &session_id, "conversation:child:").len() == 1).await;
    // child 仍 working:候选已校验但完成被 join 挂起,输入不发布终态。
    assert_eq!(session.view().unwrap()["status"], "accepted");
    gate.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"answer": "found"}})
    );
    let (child_key, _) = latest_records(data_dir.path(), &session_id, "conversation:child:")
        .pop()
        .unwrap();
    assert!(
        seq_of(data_dir.path(), &session_id, &child_key, "completed")
            < seq_of(data_dir.path(), &session_id, "input:r1", "completed"),
        "child 收尾先于 workflow 输入的完成提交"
    );
    server.close().await;
}

/// 3) child 以显式 id 观察它的父调查:同树、第 0 代、仍在推进。
#[tokio::test]
async fn a_child_observes_its_parent_investigation() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let scout = Lane::new(vec![
        plain(create_call("c", "dig", "find it")),
        plain(end_call("found")),
    ]);
    // child 的第一步按它自己的前缀取父 conversationId,再观察父调查。
    let dig = Lane::new(vec![
        dynamic(|request: &Value| {
            let parent = parent_id_of(request);
            tool_result(&[(
                "conversation_observe",
                &json!({"conversationIds": [parent]}).to_string(),
            )])
        }),
        plain(end_call("dug")),
    ]);
    let router = Router::new(vec![
        (SCOUT_MARKER, Arc::clone(&scout)),
        (DIG_MARKER, Arc::clone(&dig)),
    ]);
    let server = server(
        data_dir.path(),
        declared_channel(Some(f7_delegation())),
        router,
    );
    let session = open(&server, "flow", &session_id).await;
    assert_eq!(
        session.submit("r1", "{}").unwrap().wait().await,
        json!({"status": "completed", "output": {"answer": "found"}})
    );

    let investigation = latest_records(data_dir.path(), &session_id, INVESTIGATION)
        .pop()
        .unwrap()
        .1;
    let (_, child) = latest_records(data_dir.path(), &session_id, "conversation:child:")
        .pop()
        .unwrap();
    assert_eq!(
        child["parent"]["conversationId"],
        investigation["conversationId"]
    );
    // 观察回执:父调查在第 0 代、仍 working 的有界摘要(snapshot 语义)。
    let observed = latest_receipt(
        data_dir.path(),
        &session_id,
        child["conversationId"].as_str().unwrap(),
        "conversation_observe",
    );
    assert_eq!(observed["reason"], "snapshot");
    assert_eq!(
        observed["items"][0]["conversationId"],
        investigation["conversationId"]
    );
    assert_eq!(observed["items"][0]["generation"], 0);
    assert_eq!(observed["items"][0]["status"], "working");
    server.close().await;
}

/// 4) workflow 取消级联覆盖调查子树:同一批切换止、终态、child 与调查条目。
#[tokio::test]
async fn a_workflow_cancel_cascades_over_the_investigation_subtree() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let gate = Arc::new(Latch::default());
    let scout = Lane::new(vec![
        plain(create_call("c", "dig", "find it")),
        gated(Arc::clone(&gate), end_call("never")),
    ]);
    let dig = Lane::new(vec![gated(Arc::clone(&gate), end_call("never"))]);
    let router = Router::new(vec![
        (SCOUT_MARKER, Arc::clone(&scout)),
        (DIG_MARKER, Arc::clone(&dig)),
    ]);
    let server = server(
        data_dir.path(),
        declared_channel(Some(f7_delegation())),
        router,
    );
    let session = open(&server, "flow", &session_id).await;
    let submission = session.submit("r1", "{}").unwrap();
    until(|| latest_records(data_dir.path(), &session_id, "conversation:child:").len() == 1).await;

    let cancelling = Arc::clone(&session);
    let cancel_task =
        tokio::spawn(async move { cancelling.cancel(CancelOptions::default()).await });
    assert_eq!(submission.wait().await, json!({"status": "cancelled"}));
    tokio::time::timeout(Duration::from_secs(10), cancel_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    gate.open();

    let (child_key, child) = latest_records(data_dir.path(), &session_id, "conversation:child:")
        .pop()
        .unwrap();
    assert_eq!(
        (child["status"].as_str(), child["code"].as_str()),
        (Some("cancelled"), Some("cancelled"))
    );
    // 取消批原子携带停止决定、输入终态、child 子树与调查收尾检查点。
    let cancel_batch = journal_rows(data_dir.path(), &session_id)
        .into_iter()
        .find(|(_, changes)| changes.iter().any(|change| change["id"] == "stop"))
        .expect("the stop decision batch")
        .1;
    let ids: Vec<&str> = cancel_batch
        .iter()
        .filter_map(|change| change["id"].as_str())
        .collect();
    for expected in ["stop", "input:r1", child_key.as_str(), "workflow"] {
        assert!(ids.contains(&expected), "取消批缺 {expected}: {ids:?}");
    }
    let settled = latest_records(data_dir.path(), &session_id, "workflow")
        .pop()
        .unwrap()
        .1;
    assert_eq!(
        settled["investigations"]["k"],
        json!({"conversationKey": INVESTIGATION, "status": "failed", "code": "cancelled"}),
        "被取消的调查不发布候选"
    );
    server.close().await;
}

/// 5) 恢复:被打断的调查以 result-unknown 收束其子树,advance 重建调查并完成。
#[tokio::test]
async fn recovery_closes_the_interrupted_investigation_subtree() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let gate = Arc::new(Latch::default());
    let scout = Lane::new(vec![
        plain(create_call("c", "dig", "find it")),
        plain(end_call("never")),
    ]);
    let dig = Lane::new(vec![gated(Arc::clone(&gate), end_call("never"))]);
    let router = Router::new(vec![
        (SCOUT_MARKER, Arc::clone(&scout)),
        (DIG_MARKER, Arc::clone(&dig)),
    ]);
    let first = server(
        data_dir.path(),
        declared_channel(Some(f7_delegation())),
        router,
    );
    let session = open(&first, "flow", &session_id).await;
    session.submit("r1", "{}").unwrap();
    until(|| latest_records(data_dir.path(), &session_id, "conversation:child:").len() == 1).await;
    // 打断:调查与 child 都在途。
    first.close().await;
    // 关闭不是业务取消:检查点保持 active,输入没有终态,"父已收尾而 child 仍
    // working"的重放形态因此不会出现(否则冷重开会判 corrupt-session)。
    let after_close = latest_records(data_dir.path(), &session_id, "workflow")
        .pop()
        .unwrap()
        .1;
    assert_eq!(after_close["investigations"]["k"]["status"], "active");
    let input = latest_records(data_dir.path(), &session_id, "input:")
        .pop()
        .unwrap()
        .1;
    assert_eq!(input["status"], "accepted");
    let (child_key, child) = latest_records(data_dir.path(), &session_id, "conversation:child:")
        .pop()
        .unwrap();
    assert_eq!(
        (
            child["status"].as_str(),
            child_key.starts_with("conversation:child:")
        ),
        (Some("working"), true)
    );

    // 重开:修复后的调查是第 0 代父级,不复用旧 child,完成不再被 join 阻塞。
    let resumed = Lane::new(vec![plain(end_call("late"))]);
    let reopened = server(
        data_dir.path(),
        declared_channel(Some(f7_delegation())),
        Router::new(vec![(SCOUT_MARKER, Arc::clone(&resumed))]),
    );
    let restored = open(&reopened, "flow", &session_id).await;
    assert!(restored.recover().unwrap());
    assert_eq!(
        restored.submit("r1", "{}").unwrap().wait().await,
        json!({"status": "completed", "output": {"answer": "late"}})
    );

    // 被打断的调查以 result-unknown 收尾,它的 child 子树随同一批级联 cancelled。
    let (old_child_key, old_child) =
        latest_records(data_dir.path(), &session_id, "conversation:child:")
            .pop()
            .unwrap();
    assert_eq!(
        (old_child["status"].as_str(), old_child["code"].as_str()),
        (Some("cancelled"), Some("result-unknown"))
    );
    let interrupted = journal_rows(data_dir.path(), &session_id)
        .into_iter()
        .flat_map(|(_, changes)| changes)
        .filter(|change| change["id"] == "workflow")
        .map(|change| change["value"].clone())
        .find(|revision| revision["investigations"]["k"]["code"] == "result-unknown")
        .expect("the interruption closure revision");
    assert_eq!(interrupted["investigations"]["k"]["status"], "failed");
    assert_eq!(
        interrupted["investigations"]["k"]["conversationKey"],
        INVESTIGATION
    );
    let settled = latest_records(data_dir.path(), &session_id, "workflow")
        .pop()
        .unwrap()
        .1;
    assert_eq!(
        settled["investigations"]["k"],
        json!({"conversationKey": INVESTIGATION, "status": "completed", "candidate": {"answer": "late"}})
    );
    assert!(
        seq_of(data_dir.path(), &session_id, &old_child_key, "cancelled")
            < seq_of(data_dir.path(), &session_id, "input:r1", "completed"),
        "旧 child 的级联收束先于输入完成"
    );
    reopened.close().await;
}

/// 6) 无委派声明的 workflow:调查的工具面不含 conversation_*(F6 行为不变)。
#[tokio::test]
async fn a_workflow_without_delegation_offers_no_coordination_tools() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let scout = Lane::new(vec![plain(end_call("found"))]);
    let router = Router::new(vec![(SCOUT_MARKER, Arc::clone(&scout))]);
    let server = server(data_dir.path(), declared_channel(None), router);
    let session = open(&server, "flow", &session_id).await;
    assert_eq!(
        session.submit("r1", "{}").unwrap().wait().await,
        json!({"status": "completed", "output": {"answer": "found"}})
    );
    assert_eq!(
        scout.tool_names(),
        vec!["read_artifact".to_owned(), "end".to_owned()]
    );
    assert!(latest_records(data_dir.path(), &session_id, "conversation:child:").is_empty());
    server.close().await;
}

/// 7) child 投递的材料在调查的下一个安全边界被消费:调查的轮前钩子真的在跑。
#[tokio::test]
async fn a_child_send_reaches_the_investigation_at_its_next_boundary() {
    let data_dir = TempDir::new();
    let session_id = Uuid::new_v4().to_string();
    let gate = Arc::new(Latch::default());
    let scout = Lane::new(vec![
        plain(create_call("c", "dig", "find it")),
        plain(observe_wait()),
        plain(end_call("found")),
    ]);
    // child 先给父调查投递材料,再自己收尾。
    let dig = Lane::new(vec![
        dynamic(|request: &Value| {
            let parent = parent_id_of(request);
            tool_result(&[(
                "conversation_message",
                &json!({"mode": "send", "conversationId": parent, "content": "deep fact"})
                    .to_string(),
            )])
        }),
        gated(Arc::clone(&gate), end_call("dug")),
    ]);
    let router = Router::new(vec![
        (SCOUT_MARKER, Arc::clone(&scout)),
        (DIG_MARKER, Arc::clone(&dig)),
    ]);
    let server = server(
        data_dir.path(),
        declared_channel(Some(f7_delegation())),
        router,
    );
    let session = open(&server, "flow", &session_id).await;
    let submission = session.submit("r1", "{}").unwrap();
    // send 唤醒使 pending 成为通知与下一轮之间的瞬时态,不能当同步点;同步点因此
    // 落在持久记录上:先等 child 的 send 回执落盘,再用回执里的 messageId 精确定位
    // 那一条 inbox 记录(消费只改 delivery,记录本身不会消失)。
    until(|| !latest_records(data_dir.path(), &session_id, "conversation:child:").is_empty()).await;
    let (_, child) = latest_records(data_dir.path(), &session_id, "conversation:child:")
        .pop()
        .unwrap();
    let child_conversation_id = child["conversationId"].as_str().unwrap();
    until(|| {
        conversation_messages(data_dir.path(), &session_id, child_conversation_id)
            .iter()
            .any(|message| message["role"] == "tool" && message["name"] == "conversation_message")
    })
    .await;
    let receipt = latest_receipt(
        data_dir.path(),
        &session_id,
        child_conversation_id,
        "conversation_message",
    );
    assert_eq!(receipt["accepted"], true);
    let inbox_key = format!("inbox:{}", receipt["messageId"].as_str().unwrap());
    until(|| !latest_records(data_dir.path(), &session_id, &inbox_key).is_empty()).await;
    gate.open();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"answer": "found"}})
    );

    // 材料在调查自己的历史里以"内部消息"条目出现,收件箱条目同批转 consumed。
    let investigation = latest_records(data_dir.path(), &session_id, INVESTIGATION)
        .pop()
        .unwrap()
        .1;
    let conversation_id = investigation["conversationId"].as_str().unwrap();
    let consumed: Vec<Value> = conversation_messages(data_dir.path(), &session_id, conversation_id)
        .into_iter()
        .filter(|message| {
            message["role"] == "user"
                && message["content"].as_str().is_some_and(|text| {
                    text.contains("deep fact") && text.contains("not authorization")
                })
        })
        .collect();
    assert_eq!(
        consumed.len(),
        1,
        "调查在自己的边界消费了 child 投递的材料,且只一条"
    );
    let inbox = latest_records(data_dir.path(), &session_id, "inbox:");
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].0, inbox_key);
    assert_eq!(inbox[0].1["messageId"], receipt["messageId"]);
    assert_eq!(inbox[0].1["delivery"], "consumed");
    // 内部消息正文对上同一条收件记录的内容与发送方。
    assert!(consumed[0]["content"].as_str().is_some_and(|text| {
        text.contains(inbox[0].1["content"].as_str().unwrap())
            && text.contains(inbox[0].1["senderConversationId"].as_str().unwrap())
    }));
    server.close().await;
}
