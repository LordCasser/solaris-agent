//! send 接纳唤醒 observe(wait):消息是等待的第三种事实。
//!
//! 一条 send 不推进接收方:它只在下一步边界登记 pending 收件事实。挂起在
//! `conversation_observe(wait:true)` 的调用仍必须因这条事实醒来,因为消息是调用方
//! 下一边界需要的材料——回执仍是有界活动摘要,消息本身由下一模型轮次恰消费一次。
//! 只有接收方当前仍可投递的消息才构成唤醒:来源集合被当前 `read` 拒绝或无法确认时,
//! 等待保持原目标条件。两个事实都属于**等待所在对话自己的 turn**:重启后恢复的 child
//! 只读绑定到它自己 turn 的消息,不读外部输入记录点名的主/父 turn。
//!
//! 这些用例走真实入口——channel 的协调工具、Session 的等待唤醒、批次边界的消息消费
//! 与目标终态——并读回持久日志。协议替身与脚本 lane 沿用 `delegation.rs` /
//! `send_source_closure.rs` 的形状,本文件自带副本,不与其他集成测试二进制共享代码。

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Delegation, Error, InteractiveChannel, ModelStream, Protocol,
    Replay, ServerOptions, Session, ToolDefinition, WorkflowConfiguration, define_delegation,
    define_interactive_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const PARENT_MARKER: &str = "Chat briefly.";
const PROBE_MARKER: &str = "Probe deeply.";
const AUDIT_MARKER: &str = "Audit the second path.";
const DEEP_MARKER: &str = "Dig deeper.";
const WAIT: Duration = Duration::from_secs(10);
const INTERNAL: &str = "Internal message from conversation";
const SOURCE: &str = "doc:private";

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 20000, "maxOutputTokens": 512}],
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

fn end_call() -> Value {
    tool_result(&[("end", r#"{"answer": "ok"}"#)])
}

fn query_call() -> Value {
    tool_result(&[("query", "{}")])
}

fn create_call(key: &str, target: &str) -> Value {
    tool_result(&[(
        "conversation_create",
        &json!({"key": key, "target": target, "material": "find it"}).to_string(),
    )])
}

/// 同一批创建 A(probe)与 B(audit);回执顺序让最新 id 指向 B。
fn create_pair() -> Value {
    tool_result(&[
        (
            "conversation_create",
            &json!({"key": "a", "target": "probe", "material": "probe"}).to_string(),
        ),
        (
            "conversation_create",
            &json!({"key": "b", "target": "audit", "material": "audit"}).to_string(),
        ),
    ])
}

/// 一个读取工具:它的材料只属于能读这个名字的接收方。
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
        sources: vec![SOURCE.into()],
        replay: Replay::Safe,
    }
}

fn delegation() -> Option<Delegation> {
    let target = |name: &str, instructions: &str| WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: instructions.into(),
        end: Some(
            json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}),
        ),
        ..Default::default()
    };
    Some(
        define_delegation(Delegation {
            max_generation: 3,
            max_children: 8,
            targets: vec![
                target("probe", PROBE_MARKER),
                target("audit", AUDIT_MARKER),
                target("deep", DEEP_MARKER),
            ],
        })
        .unwrap(),
    )
}

/// 一次性闩锁:释放后保持释放;唤醒全部等待方并由标志收下登记前的释放。
#[derive(Default)]
struct Latch {
    open: std::sync::atomic::AtomicBool,
    notify: Notify,
}

impl Latch {
    fn open(&self) {
        self.open.store(true, std::sync::atomic::Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    async fn wait(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.open.load(std::sync::atomic::Ordering::SeqCst) {
                return;
            }
            notified.await;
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

/// 先等一道门再按当前请求历史构造结果。
fn gated_dynamic(
    build: impl Fn(&Value) -> Value + Send + Sync + 'static,
    gate: Arc<Latch>,
) -> Item {
    Item {
        gate: Some(gate),
        started: None,
        result: built(build),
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
            let Some(item) = lane.items.lock().unwrap().pop_front() else {
                return Err(Error::new("lane-exhausted", 500));
            };
            return Ok(Box::pin(futures_util::stream::once(async move {
                if let Some(started) = &item.started {
                    started.open();
                }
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
        let path = std::env::temp_dir().join(format!("solaris-observe-wake-{}", Uuid::new_v4()));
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

/// 宿主当前授权:记录每次访问,只裁决不带工具的显式来源 read。
#[derive(Default)]
struct Authority {
    seen: Mutex<Vec<Value>>,
    denied: Mutex<BTreeSet<String>>,
    revoke_after_first: Mutex<bool>,
}

impl Authority {
    fn deny(&self, source: &str) {
        self.denied.lock().unwrap().insert(source.into());
    }

    /// 第一次材料 read 放行后立刻撤权:接纳已提交,唤醒尚未送达。
    fn revoke_after_first_read(&self) {
        *self.revoke_after_first.lock().unwrap() = true;
    }

    /// 不带工具、点名了来源的读取:一次材料检查一次。
    fn source_reads(&self) -> Vec<Value> {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|access| {
                access["action"] == "read"
                    && access.get("tool").is_none()
                    && access["sources"]
                        .as_array()
                        .is_some_and(|set| !set.is_empty())
            })
            .cloned()
            .collect()
    }

    fn authorize(self: &Arc<Self>) -> Authorize {
        let authority = Arc::clone(self);
        Arc::new(move |access: &Value| {
            authority.seen.lock().unwrap().push(access.clone());
            if access["action"] != "read" || access.get("tool").is_some() {
                return Decision::Allow;
            }
            let names: Vec<&str> = access["sources"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            if names.is_empty() {
                return Decision::Allow;
            }
            if *authority.revoke_after_first.lock().unwrap() {
                *authority.revoke_after_first.lock().unwrap() = false;
                for name in names {
                    authority.denied.lock().unwrap().insert(name.to_owned());
                }
                return Decision::Allow;
            }
            if names
                .iter()
                .any(|name| authority.denied.lock().unwrap().contains(*name))
            {
                return Decision::Deny;
            }
            Decision::Allow
        })
    }
}

struct Fixture {
    dir: TempDir,
    id: String,
}

impl Fixture {
    fn new() -> Self {
        Self {
            dir: TempDir::new(),
            id: Uuid::new_v4().to_string(),
        }
    }

    fn file(&self) -> PathBuf {
        self.dir
            .path()
            .join("chat")
            .join(format!("{}.jsonl", self.id))
    }

    /// 一个部署面;`query` 为 `None` 表示当前注册面没有这个读取工具。
    fn server(
        &self,
        protocol: Arc<dyn Protocol>,
        query: Option<&str>,
        authorize: Authorize,
    ) -> AgentServer {
        let channel = define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: PARENT_MARKER.into(),
            tools: query.map(|_| vec!["query".into()]),
            delegation: delegation(),
            ..Default::default()
        })
        .unwrap();
        AgentServer::create(ServerOptions {
            data_dir: self.dir.path().to_path_buf(),
            channels: vec![channel.into()],
            providers: vec![provider()],
            authorize,
            resolve_credential: secret(),
            protocol: Some(protocol),
            mcp_sources: Vec::new(),
            registered_tools: query.map(query_tool).into_iter().collect(),
        })
        .unwrap()
    }

    async fn open(&self, server: &AgentServer) -> Arc<Session> {
        server
            .create_session("chat", &self.id, principal(), None)
            .await
            .unwrap()
    }

    fn rows(&self) -> Vec<Value> {
        std::fs::read_to_string(self.file())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    /// 重放出的当前记录。
    fn records(&self) -> BTreeMap<String, Value> {
        let mut records = BTreeMap::new();
        for row in self.rows() {
            for change in row["changes"].as_array().unwrap() {
                records.insert(
                    change["id"].as_str().unwrap().to_owned(),
                    change["value"].clone(),
                );
            }
        }
        records
    }

    fn inbox(&self) -> Vec<Value> {
        self.records()
            .into_iter()
            .filter(|(id, _)| id.starts_with("inbox:"))
            .map(|(_, value)| value)
            .collect()
    }

    fn calls(&self, name: &str) -> Vec<Value> {
        self.records()
            .into_iter()
            .filter(|(id, value)| id.starts_with("call:") && value["name"] == name)
            .map(|(_, value)| value)
            .collect()
    }

    /// 本输入在主 conversation 上创建的 turn。
    fn main_turn(&self) -> String {
        self.records()["input:r1"]["turnId"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn main_id(&self) -> String {
        self.records()["conversation:main"]["conversationId"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn child_key(&self, key: &str) -> String {
        self.records()
            .into_iter()
            .find(|(id, value)| {
                id.starts_with("conversation:child:") && value["delegationKey"] == key
            })
            .map(|(id, _)| id)
            .unwrap_or_else(|| panic!("child {key}"))
    }

    fn child(&self, key: &str) -> Value {
        self.records()[&self.child_key(key)].clone()
    }

    fn child_turn(&self, key: &str) -> String {
        self.child(key)["turnId"].as_str().unwrap().to_owned()
    }

    /// 一段对话自己的已提交消息(物理投影)。
    fn messages_of(&self, conversation_id: &str) -> Vec<Value> {
        let records = self.records();
        let conversation = records
            .iter()
            .find(|(_, value)| value["conversationId"] == conversation_id)
            .map(|(_, value)| value.clone())
            .expect("conversation record");
        let count = conversation["messageCount"].as_u64().unwrap();
        (0..count)
            .map(|index| records[&format!("message:{conversation_id}:{index}")].clone())
            .collect()
    }
}

/// 请求里已经出现的建对话回执 id,按提交顺序。
fn created_ids(request: &Value) -> Vec<String> {
    let mut found = Vec::new();
    for message in request["payload"]["messages"]
        .as_array()
        .into_iter()
        .flatten()
    {
        if message["role"] != "tool" {
            continue;
        }
        let Ok(content) =
            serde_json::from_str::<Value>(message["content"].as_str().unwrap_or_default())
        else {
            continue;
        };
        if let Some(id) = content["conversationId"].as_str() {
            found.push(id.to_owned());
        }
    }
    found
}

/// 观察最新建出的 child 并等待它收尾。
fn observe_newest() -> impl Fn(&Value) -> Value + Send + Sync + 'static {
    move |request| {
        let identifiers = created_ids(request);
        let arguments = json!({
            "conversationIds": [identifiers.last().expect("created child")],
            "wait": true,
        })
        .to_string();
        tool_result(&[("conversation_observe", &arguments)])
    }
}

/// child 向自己的父对话投递一条 send(父 id 来自固定前缀)。
fn send_to_parent(content: &'static str) -> impl Fn(&Value) -> Value + Send + Sync + 'static {
    move |request| {
        let prefix = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default();
        let marker = "parent conversation ID is ";
        let at = prefix.find(marker).expect("parent conversation id") + marker.len();
        let arguments = json!({
            "mode": "send",
            "conversationId": &prefix[at..at + 36],
            "content": content,
        })
        .to_string();
        tool_result(&[("conversation_message", &arguments)])
    }
}

async fn eventually(mut reached: impl FnMut() -> bool) {
    tokio::time::timeout(WAIT, async {
        while !reached() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("condition not reached");
}

async fn finished(submission: Arc<solaris_agent::Submission>) -> Value {
    tokio::time::timeout(WAIT, submission.wait())
        .await
        .expect("terminal published")
}

/// 一段对话最新一条成功工具回执的模型可见值。
fn receipt_of(messages: &[Value], name: &str) -> Option<Value> {
    messages.iter().rev().find_map(|message| {
        if message["role"] != "tool" || message["name"] != name {
            return None;
        }
        serde_json::from_str(message["content"].as_str().unwrap_or_default()).ok()
    })
}

fn observe_receipt(fixture: &Fixture, conversation_id: &str) -> Option<Value> {
    receipt_of(
        &fixture.messages_of(conversation_id),
        "conversation_observe",
    )
}

/// 一个 turn 上某个协调调用最新记录的状态。
fn call_status(fixture: &Fixture, turn: &str, name: &str) -> Option<String> {
    fixture
        .calls(name)
        .into_iter()
        .find(|call| call["turnId"] == turn)
        .and_then(|call| call["status"].as_str().map(str::to_owned))
}

fn internal(messages: &[Value]) -> Vec<Value> {
    messages
        .iter()
        .filter(|message| {
            message["content"]
                .as_str()
                .is_some_and(|content| content.contains(INTERNAL))
        })
        .cloned()
        .collect()
}

#[tokio::test]
async fn a_send_wakes_the_wait_before_the_target_ends() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    let send_go = Arc::new(Latch::default());
    let park_sender = Arc::new(Latch::default());
    let target_started = Arc::new(Latch::default());
    let release_target = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_pair()),
                dynamic(observe_newest()),
                plain(text_result("done")),
            ]),
        ),
        (
            PROBE_MARKER,
            Lane::new(vec![
                gated_dynamic(send_to_parent("keep going"), Arc::clone(&send_go)),
                gated(Arc::clone(&park_sender), None, end_call()),
            ]),
        ),
        (
            AUDIT_MARKER,
            Lane::new(vec![gated(
                Arc::clone(&release_target),
                Some(Arc::clone(&target_started)),
                end_call(),
            )]),
        ),
    ]);
    let server = fixture.server(router.clone(), None, authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    // 观察者已登记唤醒;此刻才让 A 接纳消息,唤醒只能来自这条事实。
    let main_turn = fixture.main_turn();
    eventually(|| {
        call_status(&fixture, &main_turn, "conversation_observe").as_deref() == Some("running")
    })
    .await;
    target_started.wait().await;
    send_go.open();
    // 目标仍未终结:返回的是消息,不是终态。
    eventually(|| observe_receipt(&fixture, &fixture.main_id()).is_some()).await;
    let observed = observe_receipt(&fixture, &fixture.main_id()).expect("observe receipt");
    assert_eq!(observed["reason"], "message");
    assert_eq!(observed["items"][0]["status"], "working");
    let target_id = observed["items"][0]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let target = fixture
        .records()
        .into_iter()
        .find(|(_, value)| value["conversationId"] == target_id)
        .map(|(_, value)| value)
        .expect("target record");
    assert_eq!(target["status"], "working");

    // 消息在下一轮被恰一次消费:历史一条、inbox consumed、后续请求只带一次。
    eventually(|| internal(&fixture.messages_of(&fixture.main_id())).len() == 1).await;
    assert_eq!(internal(&fixture.messages_of(&fixture.main_id())).len(), 1);
    let inbox = fixture.inbox();
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0]["delivery"], "consumed");
    let carried = router
        .lane(PARENT_MARKER)
        .requests()
        .into_iter()
        .filter(|request| request["payload"].to_string().contains("keep going"))
        .count();
    assert_eq!(carried, 1, "the message enters exactly one model request");

    // 发送方停在采样中,保证唤醒只能来自已提交的收件事实;消费之后才允许收尾。
    park_sender.open();
    release_target.open();
    assert_eq!(
        finished(submission).await,
        json!({"status": "completed", "output": "done"})
    );
    server.close().await;
}

#[tokio::test]
async fn a_revoked_source_before_the_wake_keeps_the_wait() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    authority.revoke_after_first_read();
    let send_go = Arc::new(Latch::default());
    let release_target = Arc::new(Latch::default());
    let target_started = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_pair()),
                dynamic(observe_newest()),
                plain(text_result("done")),
            ]),
        ),
        (
            PROBE_MARKER,
            Lane::new(vec![
                plain(query_call()),
                gated_dynamic(send_to_parent("relay me"), Arc::clone(&send_go)),
                gated(Arc::new(Latch::default()), None, end_call()),
            ]),
        ),
        (
            AUDIT_MARKER,
            Lane::new(vec![gated(
                Arc::clone(&release_target),
                Some(Arc::clone(&target_started)),
                end_call(),
            )]),
        ),
    ]);
    let server = fixture.server(router, Some("the record"), authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    let main_turn = fixture.main_turn();
    eventually(|| {
        call_status(&fixture, &main_turn, "conversation_observe").as_deref() == Some("running")
    })
    .await;
    // 发送方先提交来源回执,再在观察者挂起后接纳消息。
    eventually(|| {
        fixture
            .calls("query")
            .iter()
            .any(|call| call["status"] == "succeeded")
    })
    .await;
    target_started.wait().await;
    send_go.open();
    eventually(|| fixture.inbox().len() == 1).await;
    assert_eq!(fixture.inbox()[0]["delivery"], "pending");
    // 接纳检查放行后撤权:唤醒已送达,观察者复查为拒绝并重新登记等待。
    eventually(|| authority.source_reads().len() >= 2).await;
    assert!(authority.denied.lock().unwrap().contains(SOURCE));
    assert!(observe_receipt(&fixture, &fixture.main_id()).is_none());
    assert_eq!(
        call_status(&fixture, &main_turn, "conversation_observe").as_deref(),
        Some("running")
    );

    // 不可投递不是终态:继续等到目标终结,以 completed 完成原等待。
    release_target.open();
    let outcome = finished(submission).await;
    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "conversation-forbidden"})
    );
    let observed = observe_receipt(&fixture, &fixture.main_id()).expect("observe receipt");
    assert_eq!(observed["reason"], "completed");
    assert_eq!(observed["items"][0]["status"], "completed");
    assert_ne!(fixture.inbox()[0]["delivery"], "consumed");
    assert!(
        internal(&fixture.messages_of(&fixture.main_id())).is_empty(),
        "a refused message never enters history"
    );
    server.close().await;
}

#[tokio::test]
async fn a_cold_reopen_delivers_the_pending_message_first() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    authority.revoke_after_first_read();
    let send_go = Arc::new(Latch::default());
    let target_started = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![plain(create_pair()), dynamic(observe_newest())]),
        ),
        (
            PROBE_MARKER,
            Lane::new(vec![
                plain(query_call()),
                gated_dynamic(send_to_parent("hold this"), Arc::clone(&send_go)),
                gated(Arc::new(Latch::default()), None, end_call()),
            ]),
        ),
        (
            AUDIT_MARKER,
            Lane::new(vec![gated(
                Arc::new(Latch::default()),
                Some(Arc::clone(&target_started)),
                end_call(),
            )]),
        ),
    ]);
    let server = fixture.server(router, Some("the record"), authority.authorize());
    let session = fixture.open(&server).await;
    let _submission = session.submit("r1", "go").unwrap();
    let main_turn = fixture.main_turn();
    eventually(|| {
        call_status(&fixture, &main_turn, "conversation_observe").as_deref() == Some("running")
    })
    .await;
    eventually(|| {
        fixture
            .calls("query")
            .iter()
            .any(|call| call["status"] == "succeeded")
    })
    .await;
    target_started.wait().await;
    send_go.open();
    eventually(|| fixture.inbox().len() == 1).await;
    // 崩溃点:接纳已提交,唤醒已送达但复查为拒绝,观察仍在挂起。
    eventually(|| authority.source_reads().len() >= 2).await;
    assert!(observe_receipt(&fixture, &fixture.main_id()).is_none());
    server.close().await;
    assert_eq!(fixture.inbox()[0]["delivery"], "pending");
    assert_eq!(
        call_status(&fixture, &main_turn, "conversation_observe").as_deref(),
        Some("running")
    );

    // 重开:目标随恢复收束,但当前可投递的消息排在终态之前,原等待直接以
    // message 完成,不重新挂起。
    let reopened_authority = Arc::new(Authority::default());
    let resumed = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![plain(text_result("resumed"))]),
        ),
        (PROBE_MARKER, Lane::new(Vec::new())),
        (AUDIT_MARKER, Lane::new(Vec::new())),
    ]);
    let server = fixture.server(
        resumed.clone(),
        Some("the record"),
        reopened_authority.authorize(),
    );
    let reopened = fixture.open(&server).await;
    assert!(reopened.recover().unwrap());
    let replayed = reopened.submit("r1", "go").unwrap();
    assert_eq!(
        finished(replayed).await,
        json!({"status": "completed", "output": "resumed"})
    );
    let observed = observe_receipt(&fixture, &fixture.main_id()).expect("resumed observe");
    assert_eq!(observed["reason"], "message");
    assert_eq!(observed["items"][0]["status"], "failed");
    assert_eq!(fixture.inbox()[0]["delivery"], "consumed");
    assert_eq!(internal(&fixture.messages_of(&fixture.main_id())).len(), 1);
    let carried = resumed
        .lane(PARENT_MARKER)
        .requests()
        .into_iter()
        .filter(|request| request["payload"].to_string().contains("hold this"))
        .count();
    assert_eq!(carried, 1);
    // 恢复续等仍归原等待的 turn,不写外部 input 的父/主 turn。
    let resumed_call = fixture
        .calls("conversation_observe")
        .into_iter()
        .find(|call| call["status"] == "succeeded")
        .expect("resumed observe call");
    assert_eq!(resumed_call["turnId"], json!(main_turn));
    server.close().await;
}

#[tokio::test]
async fn a_child_wait_ignores_a_message_for_the_parent_turn() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    // 父级接纳后立刻撤权:父 turn 的消息留在 pending,观察在崩溃前保持挂起。
    authority.revoke_after_first_read();
    let send_go = Arc::new(Latch::default());
    let grandchild_started = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![plain(create_pair()), dynamic(observe_newest())]),
        ),
        (
            PROBE_MARKER,
            Lane::new(vec![
                plain(query_call()),
                gated_dynamic(send_to_parent("from a"), Arc::clone(&send_go)),
                gated(Arc::new(Latch::default()), None, end_call()),
            ]),
        ),
        (
            AUDIT_MARKER,
            Lane::new(vec![
                plain(create_call("g", "deep")),
                dynamic(observe_newest()),
                plain(end_call()),
            ]),
        ),
        (
            DEEP_MARKER,
            Lane::new(vec![gated(
                Arc::new(Latch::default()),
                Some(Arc::clone(&grandchild_started)),
                end_call(),
            )]),
        ),
    ]);
    let server = fixture.server(router, Some("the record"), authority.authorize());
    let session = fixture.open(&server).await;
    let _submission = session.submit("r1", "go").unwrap();
    let main_turn = fixture.main_turn();
    eventually(|| {
        call_status(&fixture, &main_turn, "conversation_observe").as_deref() == Some("running")
    })
    .await;
    let child_turn = fixture.child_turn("b");
    let child_id = fixture.child("b")["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    eventually(|| {
        call_status(&fixture, &child_turn, "conversation_observe").as_deref() == Some("running")
    })
    .await;
    eventually(|| {
        fixture
            .calls("query")
            .iter()
            .any(|call| call["status"] == "succeeded")
    })
    .await;
    grandchild_started.wait().await;
    // 这条消息只属于父 turn:父级等待醒来后复查为拒绝,子级等待也没有可投递事实。
    send_go.open();
    eventually(|| fixture.inbox().len() == 1).await;
    eventually(|| authority.source_reads().len() >= 2).await;
    assert_eq!(
        call_status(&fixture, &child_turn, "conversation_observe").as_deref(),
        Some("running")
    );
    assert!(observe_receipt(&fixture, &child_id).is_none());
    assert_eq!(fixture.inbox()[0]["targetTurn"], json!(main_turn));
    assert!(internal(&fixture.messages_of(&child_id)).is_empty());
    server.close().await;
    assert_eq!(
        call_status(&fixture, &child_turn, "conversation_observe").as_deref(),
        Some("running")
    );

    // 重开:父级与子级的挂起等待都恢复;子级仍只读绑定到自己 turn 的 pending。
    let reopened_authority = Arc::new(Authority::default());
    let resumed = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![plain(text_result("parent done"))]),
        ),
        (PROBE_MARKER, Lane::new(Vec::new())),
        (AUDIT_MARKER, Lane::new(vec![plain(end_call())])),
        (DEEP_MARKER, Lane::new(Vec::new())),
    ]);
    let server = fixture.server(resumed, Some("the record"), reopened_authority.authorize());
    let reopened = fixture.open(&server).await;
    assert!(reopened.recover().unwrap());
    let replayed = reopened.submit("r1", "go").unwrap();
    assert_eq!(
        finished(replayed).await,
        json!({"status": "completed", "output": "parent done"})
    );
    // 子级等待按目标终态完成:父 turn 的消息不解除它。
    let child_observed = observe_receipt(&fixture, &child_id).expect("child observe");
    assert_eq!(child_observed["reason"], "completed");
    assert_eq!(child_observed["items"][0]["status"], "failed");
    assert!(
        internal(&fixture.messages_of(&child_id)).is_empty(),
        "the child never consumes the parent turn's message"
    );
    // 父级等待以 message 完成,并恰消费一次自己的消息。
    let parent_observed = observe_receipt(&fixture, &fixture.main_id()).expect("parent observe");
    assert_eq!(parent_observed["reason"], "message");
    assert_eq!(internal(&fixture.messages_of(&fixture.main_id())).len(), 1);
    assert_eq!(fixture.inbox()[0]["delivery"], "consumed");
    // 恢复续等仍归原等待的 turn:子级的回执写在它自己的 turn 上。
    let child_call = fixture
        .calls("conversation_observe")
        .into_iter()
        .find(|call| call["turnId"] == json!(child_turn) && call["status"] == "succeeded")
        .expect("child observe call");
    assert_eq!(child_call["turnId"], json!(child_turn));
    server.close().await;
}

#[tokio::test]
async fn without_a_message_the_target_terminal_still_completes() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    let target_started = Arc::new(Latch::default());
    let release_target = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_pair()),
                dynamic(observe_newest()),
                plain(text_result("done")),
            ]),
        ),
        (PROBE_MARKER, Lane::new(vec![plain(end_call())])),
        (
            AUDIT_MARKER,
            Lane::new(vec![gated(
                Arc::clone(&release_target),
                Some(Arc::clone(&target_started)),
                end_call(),
            )]),
        ),
    ]);
    let server = fixture.server(router, None, authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    let main_turn = fixture.main_turn();
    eventually(|| {
        call_status(&fixture, &main_turn, "conversation_observe").as_deref() == Some("running")
    })
    .await;
    target_started.wait().await;
    assert!(observe_receipt(&fixture, &fixture.main_id()).is_none());
    release_target.open();
    assert_eq!(
        finished(submission).await,
        json!({"status": "completed", "output": "done"})
    );
    let observed = observe_receipt(&fixture, &fixture.main_id()).expect("observe receipt");
    assert_eq!(observed["reason"], "completed");
    assert_eq!(observed["items"][0]["status"], "completed");
    assert!(fixture.inbox().is_empty());
    assert!(internal(&fixture.messages_of(&fixture.main_id())).is_empty());
    server.close().await;
}

#[tokio::test]
async fn a_rejected_send_wakes_nobody_and_writes_no_entry() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    authority.deny(SOURCE);
    let target_started = Arc::new(Latch::default());
    let release_target = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_pair()),
                dynamic(observe_newest()),
                plain(text_result("done")),
            ]),
        ),
        (
            PROBE_MARKER,
            Lane::new(vec![
                plain(query_call()),
                dynamic(send_to_parent("relay me")),
                plain(end_call()),
            ]),
        ),
        (
            AUDIT_MARKER,
            Lane::new(vec![gated(
                Arc::clone(&release_target),
                Some(Arc::clone(&target_started)),
                end_call(),
            )]),
        ),
    ]);
    let server = fixture.server(router, Some("the record"), authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    let main_turn = fixture.main_turn();
    eventually(|| {
        call_status(&fixture, &main_turn, "conversation_observe").as_deref() == Some("running")
    })
    .await;
    target_started.wait().await;
    // 接收方当前无 read:拒绝沿原回执落地,零收件事实,观察者不醒来。
    eventually(|| {
        fixture
            .calls("conversation_message")
            .iter()
            .any(|call| call["error"]["code"] == "conversation-forbidden")
    })
    .await;
    let refused = fixture
        .calls("conversation_message")
        .into_iter()
        .find(|call| call["error"]["code"] == "conversation-forbidden")
        .expect("refused send");
    assert_eq!(
        refused["error"]["details"],
        json!({"constraint": "material-read", "conversationId": fixture.main_id()})
    );
    assert!(fixture.inbox().is_empty());
    assert!(observe_receipt(&fixture, &fixture.main_id()).is_none());

    release_target.open();
    assert_eq!(
        finished(submission).await,
        json!({"status": "completed", "output": "done"})
    );
    assert_eq!(
        observe_receipt(&fixture, &fixture.main_id()).expect("observe receipt")["reason"],
        "completed"
    );
    assert!(internal(&fixture.messages_of(&fixture.main_id())).is_empty());
    server.close().await;
}

#[tokio::test]
async fn wait_false_keeps_returning_the_snapshot() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    let probe_started = Arc::new(Latch::default());
    let release_probe = Arc::new(Latch::default());
    let audit_started = Arc::new(Latch::default());
    let release_audit = Arc::new(Latch::default());
    let observe_children = tool_result(&[("conversation_observe", r#"{"wait": false}"#)]);
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_pair()),
                plain(observe_children),
                plain(text_result("done")),
            ]),
        ),
        (
            PROBE_MARKER,
            Lane::new(vec![gated(
                Arc::clone(&release_probe),
                Some(Arc::clone(&probe_started)),
                end_call(),
            )]),
        ),
        (
            AUDIT_MARKER,
            Lane::new(vec![gated(
                Arc::clone(&release_audit),
                Some(Arc::clone(&audit_started)),
                end_call(),
            )]),
        ),
    ]);
    let server = fixture.server(router, None, authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    eventually(|| observe_receipt(&fixture, &fixture.main_id()).is_some()).await;
    let observed = observe_receipt(&fixture, &fixture.main_id()).expect("snapshot");
    assert_eq!(observed["reason"], "snapshot");
    let mut statuses: Vec<&str> = observed["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["status"].as_str().unwrap())
        .collect();
    statuses.sort();
    assert_eq!(statuses, ["working", "working"]);
    assert!(
        fixture
            .calls("conversation_observe")
            .iter()
            .all(|call| call["status"] == "succeeded" && call["prepared"]["wait"] == false),
        "snapshot never admits a resumable wait"
    );
    probe_started.wait().await;
    audit_started.wait().await;
    release_probe.open();
    release_audit.open();
    assert_eq!(
        finished(submission).await,
        json!({"status": "completed", "output": "done"})
    );
    assert!(internal(&fixture.messages_of(&fixture.main_id())).is_empty());
    server.close().await;
}
