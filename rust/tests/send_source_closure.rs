//! send 材料来源闭包:call 记录冻结、toolSources 回退、接收方 read 与完成门三态。
//!
//! 一次 send 冻结发送方已接触的材料:它自己**已提交的全部工具回执**(ask 回答带
//! 着目标材料、`read_artifact` 带着产出工具的材料)、已消费内部消息的转述来源与
//! 输入选定的 `skill:` 来源。接纳时按同一份来源检查接收方的当前 read;消费与完成门
//! 再逐条复查:允许则推迟完成,明确拒绝让完成失败,不可确认停住且消息保留。
//!
//! 旧记录缺 `sources` 时按日志 `session` 记录的 `toolSources` 回退,不读当前注册表;
//! 旧 ask 缺自己闭包时从 `historySource`/`historyUntilCommit` 还原目标材料。
//!
//! 自带替身与临时目录,不与其他集成测试二进制共享代码;协议替身按系统前缀把每次
//! 流路由到各对话 lane,`deep` 目标用独立指令区分接收方。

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
const CHILD_MARKER: &str = "Probe deeply.";
const DEEP_MARKER: &str = "Probe the deep tree.";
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
            max_generation: 2,
            max_children: 8,
            targets: vec![target("probe", CHILD_MARKER), target("deep", DEEP_MARKER)],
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
    /// 多个等待方可能共用一个闩锁(接收方与发送方同批放手),所以唤醒全部。
    fn open(&self) {
        self.open.store(true, std::sync::atomic::Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// 先登记再查标志:登记之前的释放也由标志收下,不会丢唤醒。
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
        let path = std::env::temp_dir().join(format!("solaris-send-closure-{}", Uuid::new_v4()));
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

/// 宿主当前授权:记录每次访问,只裁决**不带工具**的显式来源 read。
///
/// 历史读取逐调用带 `tool`,它们的材料授权不在本用例判定范围;这里只模拟"接收方
/// 对这份材料还能不能读"。
#[derive(Default)]
struct Authority {
    seen: Mutex<Vec<Value>>,
    denied: Mutex<BTreeSet<String>>,
    unavailable: Mutex<BTreeSet<String>>,
}

impl Authority {
    fn deny(&self, source: &str) {
        self.denied.lock().unwrap().insert(source.into());
    }

    fn lose(&self, source: &str) {
        self.unavailable.lock().unwrap().insert(source.into());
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
            if names
                .iter()
                .any(|name| authority.unavailable.lock().unwrap().contains(*name))
            {
                return Decision::Unknown;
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

    /// 一个部署面;`query` 为 `None` 表示当前注册面已经没有这个工具定义。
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
            // 声明三态:省略继承当前注册面,显式空集合不是合法声明。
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

    fn main_id(&self) -> String {
        self.records()["conversation:main"]["conversationId"]
            .as_str()
            .unwrap()
            .to_owned()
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

    /// 把历史里指定工具名的 call 记录改成 `sources` 字段出现之前的形状。
    ///
    /// 这是用真实日志构造"旧记录"的用例输入:编辑原行,使按提交上界重放出的历史
    /// 版本同样缺该字段。
    fn strip_call_sources(&self, names: &[&str]) {
        let mut rows = self.rows();
        for row in &mut rows {
            for change in row["changes"].as_array_mut().unwrap() {
                let id = change["id"].as_str().unwrap_or_default().to_owned();
                if !id.starts_with("call:") {
                    continue;
                }
                let name = change["value"]["name"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                if names.contains(&name.as_str()) {
                    change["value"].as_object_mut().unwrap().remove("sources");
                }
            }
        }
        let text: String = rows.iter().map(|row| format!("{row}\n")).collect();
        std::fs::write(self.file(), text).unwrap();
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

/// 向调用方第 `index` 个建出的 child 投递一条 send。
fn send_to(
    index: usize,
    content: &'static str,
) -> impl Fn(&Value) -> Value + Send + Sync + 'static {
    move |request| {
        let identifiers = created_ids(request);
        let arguments = json!({
            "mode": "send",
            "conversationId": identifiers[index],
            "content": content,
        })
        .to_string();
        tool_result(&[("conversation_message", &arguments)])
    }
}

/// 向最新建出的 child 投递一条 send。
fn send_to_newest(content: &'static str) -> impl Fn(&Value) -> Value + Send + Sync + 'static {
    move |request| {
        let identifiers = created_ids(request);
        let arguments = json!({
            "mode": "send",
            "conversationId": identifiers.last().expect("created child"),
            "content": content,
        })
        .to_string();
        tool_result(&[("conversation_message", &arguments)])
    }
}

/// child 向自己的父对话投递一条 send(父 id 来自 child 的固定前缀)。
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

/// 对最新建出的 child 发一次 ask。
fn ask_newest(content: &'static str) -> impl Fn(&Value) -> Value + Send + Sync + 'static {
    move |request| {
        let identifiers = created_ids(request);
        let arguments = json!({
            "mode": "ask",
            "conversationId": identifiers.last().expect("created child"),
            "content": content,
        })
        .to_string();
        tool_result(&[("conversation_message", &arguments)])
    }
}

/// 用上一轮 query 回执投影里的 artifactRef 读回同一份材料。
fn read_produced_artifact(request: &Value) -> Value {
    let marker = "artifactRef=";
    let content = request["payload"]["messages"]
        .as_array()
        .expect("payload messages")
        .iter()
        .rev()
        .find(|message| message["role"] == "tool" && message["name"] == "query")
        .and_then(|message| message["content"].as_str())
        .expect("query receipt");
    let at = content.find(marker).expect("artifact reference") + marker.len();
    let reference: String = content[at..]
        .chars()
        .take_while(|character| character.is_ascii_hexdigit())
        .collect();
    let arguments = json!({"artifactRef": reference, "offset": 0, "limit": 32}).to_string();
    tool_result(&[("read_artifact", &arguments)])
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
async fn a_receiver_without_read_loses_the_send() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    authority.deny(SOURCE);
    let release = Arc::new(Latch::default());
    let post_send = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("reader", "deep")),
                plain(create_call("material", "probe")),
                dynamic(observe_newest()),
                dynamic(ask_newest("what did you find?")),
                dynamic(send_to(0, "relay it on")),
                gated(
                    Arc::clone(&release),
                    Some(Arc::clone(&post_send)),
                    text_result("done"),
                ),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                plain(query_call()),
                plain(end_call()),
                plain(text_result("the child found the record")),
            ]),
        ),
        (
            DEEP_MARKER,
            Lane::new(vec![gated(Arc::clone(&release), None, end_call())]),
        ),
    ]);
    let server = fixture.server(router, Some("the record"), authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    tokio::time::timeout(WAIT, post_send.wait())
        .await
        .expect("post-send round started");

    // 父级已经把 child 的 doc:private 材料读进自己的回答:send 必须按同一来源检查
    // 接收方,无读权即拒绝且零收件。
    let refused = fixture
        .calls("conversation_message")
        .into_iter()
        .find(|call| call.get("error").is_some())
        .expect("refused send receipt");
    assert_eq!(refused["status"], "failed");
    assert_eq!(refused["error"]["code"], "conversation-forbidden");
    assert_eq!(
        refused["error"]["details"],
        json!({"constraint": "material-read", "conversationId": fixture.child("reader")["conversationId"]})
    );
    assert!(fixture.inbox().is_empty(), "refused send writes no entry");
    // ask 的 call 记录在派发时保存了这次读取的材料来源。
    let answered = fixture
        .calls("conversation_message")
        .into_iter()
        .find(|call| call["status"] == "succeeded")
        .expect("ask receipt");
    assert_eq!(answered["sources"], json!([SOURCE]));

    release.open();
    let outcome = finished(submission).await;
    assert_eq!(outcome["status"], "completed", "{outcome}");
    assert_eq!(outcome["output"], "done");
    server.close().await;
}

#[tokio::test]
async fn an_allowed_receiver_freezes_the_sources_on_the_entry() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    let release = Arc::new(Latch::default());
    let post_send = Arc::new(Latch::default());
    let child_round = Arc::new(Latch::default());
    let send_go = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("reader", "probe")),
                plain(query_call()),
                gated_dynamic(send_to(0, "focus on the second host"), Arc::clone(&send_go)),
                gated(
                    Arc::clone(&release),
                    Some(Arc::clone(&post_send)),
                    text_result("done"),
                ),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                Item {
                    gate: Some(Arc::clone(&release)),
                    started: Some(Arc::clone(&child_round)),
                    result: fixed(end_call()),
                },
                plain(end_call()),
            ]),
        ),
    ]);
    let server = fixture.server(router, Some("the record"), authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    // 接收方先进入自己的第一轮,证明这条消息是在它工作期间被接纳的。
    tokio::time::timeout(WAIT, child_round.wait())
        .await
        .expect("receiver round started");
    send_go.open();
    tokio::time::timeout(WAIT, post_send.wait())
        .await
        .expect("post-send round started");

    let entry = fixture.inbox().remove(0);
    // entry 冻结来源与发送方身份;接收方当前可读,所以接纳成本次投递。
    assert_eq!(entry["sources"], json!([SOURCE]));
    assert_eq!(entry["senderConversationId"], json!(fixture.main_id()));
    assert_eq!(entry["delivery"], "pending");
    assert_eq!(entry["targetKey"], json!(fixture.child_key("reader")));
    // 接纳时按来源问一次 read;不要求来源工具属于接收方可执行工具集合,access 里
    // 也没有 tool。
    let reads = authority.source_reads();
    assert_eq!(reads.len(), 1, "{reads:?}");
    assert_eq!(reads[0]["sources"], json!([SOURCE]));

    release.open();
    let outcome = finished(submission).await;
    assert_eq!(outcome["status"], "completed", "{outcome}");

    let consumed = fixture.inbox().remove(0);
    assert_eq!(consumed["delivery"], "consumed");
    assert_eq!(consumed["sources"], json!([SOURCE]));
    // 消费后仍是同一份来源,且内部条目连同来源进入接收方历史。
    let child = fixture.child("reader");
    let messages = fixture.messages_of(child["conversationId"].as_str().unwrap());
    let relayed = internal(&messages);
    assert_eq!(relayed.len(), 1, "{messages:?}");
    assert_eq!(relayed[0]["sources"], json!([SOURCE]));
    let reads = authority.source_reads();
    assert!(reads.len() >= 2, "consumption rechecks the frozen sources");
    assert!(
        reads.iter().all(|read| read["sources"] == json!([SOURCE])),
        "{reads:?}"
    );
    server.close().await;
}

#[tokio::test]
async fn a_read_artifact_send_keeps_the_producer_sources() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    authority.deny(SOURCE);
    let blob = "x".repeat(9000);
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("material", "probe")),
                dynamic(observe_newest()),
                plain(text_result("done")),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                plain(query_call()),
                dynamic(read_produced_artifact),
                dynamic(send_to_parent("relay the artifact")),
                plain(end_call()),
            ]),
        ),
    ]);
    let server = fixture.server(router, Some(&blob), authority.authorize());
    let session = fixture.open(&server).await;
    let outcome = finished(session.submit("r1", "go").unwrap()).await;
    assert_eq!(outcome["status"], "completed", "{outcome}");

    // read_artifact 读到的是产出工具的材料:回执按产出来源冻结。
    let reader = fixture
        .calls("read_artifact")
        .into_iter()
        .find(|call| call["status"] == "succeeded")
        .expect("artifact read");
    assert_eq!(reader["sources"], json!([SOURCE]));
    // 转述给接收方(父级)时仍按 doc:private 检查。
    let refused = fixture
        .calls("conversation_message")
        .into_iter()
        .find(|call| call.get("error").is_some())
        .expect("refused send receipt");
    assert_eq!(refused["error"]["code"], "conversation-forbidden");
    assert_eq!(
        refused["error"]["details"]["conversationId"],
        json!(fixture.main_id())
    );
    assert!(fixture.inbox().is_empty());
    server.close().await;
}

#[tokio::test]
async fn a_legacy_receipt_falls_back_to_the_frozen_tool_sources() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    let release = Arc::new(Latch::default());
    let post_send = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("material", "probe")),
                plain(query_call()),
                dynamic(send_to_newest("keep it")),
                gated(
                    Arc::clone(&release),
                    Some(Arc::clone(&post_send)),
                    text_result("done"),
                ),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                gated(Arc::clone(&release), None, end_call()),
                plain(end_call()),
            ]),
        ),
    ]);
    let server = fixture.server(router, Some("the record"), authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    tokio::time::timeout(WAIT, post_send.wait())
        .await
        .expect("post-send round started");
    assert_eq!(fixture.inbox().remove(0)["sources"], json!([SOURCE]));
    release.open();
    assert_eq!(finished(submission).await["status"], "completed");
    server.close().await;

    // 旧记录形状:call 记录没有 sources,而派发之后当前注册面已经没有这个定义。
    fixture.strip_call_sources(&["query"]);
    let reader_release = Arc::new(Latch::default());
    let after = Arc::new(Latch::default());
    let legacy = Arc::new(Authority::default());
    legacy.deny(SOURCE);
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("second", "probe")),
                dynamic(send_to_newest("relay it again")),
                gated(
                    Arc::clone(&reader_release),
                    Some(Arc::clone(&after)),
                    text_result("done"),
                ),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![gated(Arc::clone(&reader_release), None, end_call())]),
        ),
    ]);
    let server = fixture.server(router, None, legacy.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r2", "go").unwrap();
    tokio::time::timeout(WAIT, after.wait())
        .await
        .expect("post-send round started");

    // 回退读 session 记录里冻结的 toolSources:当前定义已不存在,也不缩减为空集。
    let refused = fixture
        .calls("conversation_message")
        .into_iter()
        .find(|call| call.get("error").is_some())
        .expect("refused send receipt");
    assert_eq!(refused["error"]["code"], "conversation-forbidden");
    assert_eq!(
        refused["error"]["details"],
        json!({"constraint": "material-read", "conversationId": fixture.child("second")["conversationId"]})
    );
    let inbox = fixture.inbox();
    assert_eq!(inbox.len(), 1, "only the earlier accepted entry remains");
    assert_eq!(inbox[0]["delivery"], "consumed");

    reader_release.open();
    assert_eq!(finished(submission).await["status"], "completed");
    server.close().await;
}

#[tokio::test]
async fn an_old_ask_still_carries_the_target_closure() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    authority.deny(SOURCE);
    let release = Arc::new(Latch::default());
    let post_send = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("reader", "deep")),
                plain(create_call("material", "probe")),
                dynamic(observe_newest()),
                dynamic(ask_newest("what did you find?")),
                dynamic(send_to(0, "relay it on")),
                gated(
                    Arc::clone(&release),
                    Some(Arc::clone(&post_send)),
                    text_result("done"),
                ),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                plain(query_call()),
                plain(end_call()),
                plain(text_result("the child found the record")),
            ]),
        ),
        (
            DEEP_MARKER,
            Lane::new(vec![gated(Arc::clone(&release), None, end_call())]),
        ),
    ]);
    let server = fixture.server(router, Some("the record"), authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    tokio::time::timeout(WAIT, post_send.wait())
        .await
        .expect("post-send round started");
    let answered = fixture
        .calls("conversation_message")
        .into_iter()
        .find(|call| call["status"] == "succeeded")
        .expect("ask receipt");
    assert_eq!(answered["sources"], json!([SOURCE]));
    release.open();
    assert_eq!(finished(submission).await["status"], "completed");
    assert!(
        fixture.inbox().is_empty(),
        "the refused send wrote no entry"
    );
    server.close().await;

    // 旧 ask 没有自己的闭包:目标材料只能靠 historySource/historyUntilCommit 还原。
    fixture.strip_call_sources(&["conversation_message", "query"]);
    let reader_release = Arc::new(Latch::default());
    let after = Arc::new(Latch::default());
    let legacy = Arc::new(Authority::default());
    legacy.deny(SOURCE);
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("second", "probe")),
                dynamic(send_to_newest("relay it again")),
                gated(
                    Arc::clone(&reader_release),
                    Some(Arc::clone(&after)),
                    text_result("done"),
                ),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![gated(Arc::clone(&reader_release), None, end_call())]),
        ),
    ]);
    let server = fixture.server(router, None, legacy.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r2", "go").unwrap();
    tokio::time::timeout(WAIT, after.wait())
        .await
        .expect("post-send round started");
    // 上一轮已经有一条拒绝回执;本例必须再出现一条点名新接收方的拒绝。
    let refused = fixture
        .calls("conversation_message")
        .into_iter()
        .filter(|call| call.get("error").is_some())
        .find(|call| {
            call["error"]["details"]
                == json!({"constraint": "material-read", "conversationId": fixture.child("second")["conversationId"]})
        })
        .expect("refused send receipt");
    assert_eq!(refused["error"]["code"], "conversation-forbidden");
    assert!(
        fixture.inbox().is_empty(),
        "the target closure survived the ask"
    );

    reader_release.open();
    assert_eq!(finished(submission).await["status"], "completed");
    server.close().await;
}

#[tokio::test]
async fn an_empty_source_set_never_asks_the_host() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    let release = Arc::new(Latch::default());
    let post_send = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("reader", "probe")),
                dynamic(send_to_newest("focus")),
                gated(
                    Arc::clone(&release),
                    Some(Arc::clone(&post_send)),
                    text_result("done"),
                ),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                gated(Arc::clone(&release), None, end_call()),
                plain(end_call()),
            ]),
        ),
    ]);
    let server = fixture.server(router, Some("the record"), authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    tokio::time::timeout(WAIT, post_send.wait())
        .await
        .expect("post-send round started");

    // 发送方只提交过没有材料来源的回执:冻结集合为空,接纳与消费都不回调宿主。
    let entry = fixture.inbox().remove(0);
    assert_eq!(entry["sources"], json!([]));
    let sent = fixture
        .calls("conversation_message")
        .into_iter()
        .find(|call| call["status"] == "succeeded")
        .expect("send receipt");
    assert!(sent.get("error").is_none());
    assert!(
        authority.source_reads().is_empty(),
        "an empty source set costs no host callback"
    );

    release.open();
    assert_eq!(finished(submission).await["status"], "completed");
    assert_eq!(fixture.inbox().remove(0)["delivery"], "consumed");
    assert!(authority.source_reads().is_empty());
    server.close().await;
}

#[tokio::test]
async fn a_readable_message_still_defers_the_receiving_turn() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    let release = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("material", "probe")),
                gated(Arc::clone(&release), None, end_call()),
                plain(end_call()),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                plain(query_call()),
                dynamic(send_to_parent("focus")),
                plain(end_call()),
            ]),
        ),
    ]);
    let server = fixture.server(router.clone(), Some("the record"), authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    let fixture_probe = &fixture;
    eventually(|| !fixture_probe.inbox().is_empty()).await;
    assert_eq!(fixture.inbox()[0]["delivery"], "pending");

    release.open();
    let outcome = finished(submission).await;
    assert_eq!(outcome["status"], "completed", "{outcome}");
    assert_eq!(outcome["output"], json!({"answer": "ok"}));

    // 可消费的消息仍推迟完成:它进入接收方历史后才收尾。
    let consumed = fixture.inbox().remove(0);
    assert_eq!(consumed["delivery"], "consumed");
    let messages = fixture.messages_of(&fixture.main_id());
    let relayed = internal(&messages);
    assert_eq!(relayed.len(), 1, "{messages:?}");
    assert_eq!(relayed[0]["sources"], json!([SOURCE]));
    // 首个 end 只推迟了完成:接收方多走了一轮模型请求。
    assert!(
        router.lane(PARENT_MARKER).requests().len() >= 3,
        "a deliverable message defers the completion"
    );
    server.close().await;
}

#[tokio::test]
async fn a_refused_message_fails_the_receiving_child() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    let release = Arc::new(Latch::default());
    let post_send = Arc::new(Latch::default());
    let child_round = Arc::new(Latch::default());
    let send_go = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("reader", "probe")),
                plain(query_call()),
                gated_dynamic(send_to_newest("focus"), Arc::clone(&send_go)),
                gated(
                    Arc::clone(&release),
                    Some(Arc::clone(&post_send)),
                    text_result("done"),
                ),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                Item {
                    gate: Some(Arc::clone(&release)),
                    started: Some(Arc::clone(&child_round)),
                    result: fixed(end_call()),
                },
                plain(end_call()),
            ]),
        ),
    ]);
    let server = fixture.server(router, Some("the record"), authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    tokio::time::timeout(WAIT, child_round.wait())
        .await
        .expect("receiver round started");
    send_go.open();
    tokio::time::timeout(WAIT, post_send.wait())
        .await
        .expect("post-send round started");
    let entry = fixture.inbox().remove(0);
    assert_eq!(entry["sources"], json!([SOURCE]));
    assert_eq!(entry["delivery"], "pending");

    // 接纳后撤权:接收方的成功候选被明确拒绝,而不是静默丢弃已接纳消息。
    authority.deny(SOURCE);
    release.open();
    let outcome = finished(submission).await;
    assert_eq!(outcome["status"], "completed", "{outcome}");
    assert_eq!(outcome["output"], "done");

    let child = fixture.child("reader");
    assert_eq!(child["status"], "failed", "{child}");
    assert_eq!(child["code"], "conversation-forbidden", "{child}");
    assert_eq!(fixture.inbox().remove(0)["delivery"], "discarded");
    let child_id = child["conversationId"].as_str().unwrap();
    assert!(
        internal(&fixture.messages_of(child_id)).is_empty(),
        "a refused message never enters the receiver history"
    );
    server.close().await;
}

#[tokio::test]
async fn an_unavailable_read_blocks_the_receiving_turn() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    let release = Arc::new(Latch::default());
    let router = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("material", "probe")),
                gated(Arc::clone(&release), None, end_call()),
                plain(end_call()),
            ]),
        ),
        (
            CHILD_MARKER,
            Lane::new(vec![
                plain(query_call()),
                dynamic(send_to_parent("focus")),
                plain(end_call()),
            ]),
        ),
    ]);
    let server = fixture.server(router, Some("the record"), authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    let fixture_probe = &fixture;
    eventually(|| !fixture_probe.inbox().is_empty()).await;
    assert_eq!(fixture.inbox()[0]["delivery"], "pending");

    // 授权不明不是拒绝:不消费、不谎报成功,消息留待获准恢复。
    authority.lose(SOURCE);
    release.open();
    let outcome = finished(submission).await;
    assert_eq!(
        outcome,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    assert_eq!(fixture.inbox()[0]["delivery"], "pending");
    let messages = fixture.messages_of(&fixture.main_id());
    assert!(
        internal(&messages).is_empty(),
        "an unavailable decision consumes nothing"
    );
    server.close().await;
}
