//! child 恢复边界:完成门不可确认交给所属输入,摘要续行前先处置子树。
//!
//! 两条委派 child 会留下的位置:
//!
//! - child 自己的完成门复查一条已接纳消息的来源时得到**不可确认**。这不是该
//!   child 的终态:end 回执照常配对、消息保持 pending、child 保持 working,检查点
//!   落在**接纳它的输入**上。获准的 `recover()` 只重开那个位置并重新驱动同一个
//!   child conversation/turn,消息在下一边界恰好消费一次后正常完成。明确拒绝仍是
//!   child 自己的 `failed`/`conversation-forbidden`,消息按失败路径处置。
//! - 摘要仍在途时崩溃的 child 可能还带着 working 后代。续行前先对它的子树跑同一
//!   条重启规则:有已接纳等待的后代重建驱动,其余以 `result-unknown` 收束,于是
//!   child 结束时的 join 不再等一个无人驱动的后代。child 保持原 conversation/
//!   turn/replacement,已保存候选零重采样、不新增逻辑 answer,父 observe 随既有
//!   通知以 completed 唤醒。
//!
//! 自带替身与临时目录,不与其他集成测试二进制共享代码;脚本 lane、来源替身与
//! 工具形状取自 delegation、send 来源闭包与压缩夹具,不在此改动它们。

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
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
const DEEP_MARKER: &str = "Deep child path.";
const DEEPER_MARKER: &str = "Deepest child path.";
/// 摘要请求的固定 system 指令里必然出现的章节标题。
const SUMMARY_MARKER: &str = "任务与约束";
const INTERNAL: &str = "Internal message from conversation";
const SOURCE: &str = "doc:private";
const WAIT: Duration = Duration::from_secs(10);

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        // 窗口刚好让 child 的第五轮进入它自己的一次压缩。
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

fn end_call(answer: &str) -> Value {
    tool_result(&[("end", &json!({"answer": answer}).to_string())])
}

fn query_call() -> Value {
    tool_result(&[("query", "{}")])
}

fn fetch_call() -> Value {
    tool_result(&[("fetch", "{}")])
}

fn create_call(key: &str, target: &str) -> Value {
    tool_result(&[(
        "conversation_create",
        &json!({"key": key, "target": target, "material": "find it"}).to_string(),
    )])
}

/// 五节齐备的摘要候选:引用为空,所以不会指向被替换区间之外。
fn summary_text() -> String {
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

/// 一个读取工具:它的材料只属于能读这个名字的接收方。
fn query_tool() -> ToolDefinition {
    ToolDefinition {
        name: "query".into(),
        description: "Look one record up".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!({"found": "the record"})) })),
        to_model: None,
        sources: vec![SOURCE.into()],
        replay: Replay::Safe,
    }
}

/// 一个只把历史撑大的工具:它的回执没有材料来源。
fn fetch_tool() -> ToolDefinition {
    ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!("x".repeat(6000))) })),
        to_model: Some(Arc::new(|value| {
            Ok(value.as_str().unwrap_or_default().to_owned())
        })),
        sources: Vec::new(),
        replay: Replay::Safe,
    }
}

fn delegation() -> Option<Delegation> {
    let target = |name: &str, instructions: &str, tools: Vec<String>| WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: instructions.into(),
        tools: Some(tools),
        end: Some(
            json!({"type": "object", "properties": {"answer": {"type": "string"}},
                         "required": ["answer"]}),
        ),
        ..Default::default()
    };
    Some(
        define_delegation(Delegation {
            max_generation: 3,
            max_children: 8,
            targets: vec![
                target("probe", PROBE_MARKER, vec!["fetch".into()]),
                target("deep", DEEP_MARKER, vec!["query".into()]),
                target("deeper", DEEPER_MARKER, vec!["query".into()]),
            ],
        })
        .unwrap(),
    )
}

/// 一次性闩锁:释放后保持释放。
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

    /// 先登记再查标志:登记之前的释放也由标志收下。
    async fn wait(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.open.load(Ordering::SeqCst) {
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

/// lane 的一项:结果可直接给出,或先过一道门。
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

fn dynamic(build: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Item {
    Item {
        gate: None,
        result: Builder::Built(Arc::new(build)),
    }
}

fn gated(gate: Arc<Latch>, result: Value) -> Item {
    Item {
        gate: Some(gate),
        result: Builder::Fixed(result),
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

    fn streams(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

/// 按固定 system 指令把每次流路由到标记匹配的 lane;摘要请求单独一路。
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
            let Some(item) = lane.items.lock().unwrap().pop_front() else {
                return Err(Error::new("lane-exhausted", 500));
            };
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

/// 宿主当前授权:只裁决**不带工具**的显式来源 read。
///
/// 历史读取逐调用带 `tool`,它们的材料授权不在本用例判定范围;这里只模拟"接收方
/// 对这份材料还能不能读"。
#[derive(Default)]
struct Authority {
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

    fn clear(&self) {
        self.unavailable.lock().unwrap().clear();
        self.denied.lock().unwrap().clear();
    }

    fn authorize(self: &Arc<Self>) -> Authorize {
        let authority = Arc::clone(self);
        Arc::new(move |access: &Value| {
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

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-child-edges-{}", Uuid::new_v4()));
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

    fn server(&self, protocol: Arc<dyn Protocol>, authorize: Authorize) -> AgentServer {
        server_at(self.dir.path(), protocol, authorize)
    }

    async fn open(&self, server: &AgentServer) -> Arc<Session> {
        server
            .create_session("chat", &self.id, principal(), None)
            .await
            .unwrap()
    }

    fn file(&self) -> PathBuf {
        journal(self.dir.path(), &self.id)
    }

    fn records(&self) -> BTreeMap<String, Value> {
        records(&self.file())
    }

    fn inbox(&self) -> Vec<Value> {
        self.records()
            .into_iter()
            .filter(|(id, _)| id.starts_with("inbox:"))
            .map(|(_, value)| value)
            .collect()
    }

    /// 把当前日志(连同正文产物)冻结到独立卷里。
    fn freeze(&self) -> TempDir {
        let volume = TempDir::new();
        let target = journal(volume.path(), &self.id);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::copy(self.file(), &target).unwrap();
        let artifacts = self.file().with_file_name(format!("{}.artifacts", self.id));
        if artifacts.is_dir() {
            let destination = target.with_file_name(format!("{}.artifacts", self.id));
            std::fs::create_dir_all(&destination).unwrap();
            for entry in std::fs::read_dir(&artifacts).unwrap() {
                let entry = entry.unwrap();
                std::fs::copy(entry.path(), destination.join(entry.file_name())).unwrap();
            }
        }
        volume
    }
}

fn server_at(data_dir: &Path, protocol: Arc<dyn Protocol>, authorize: Authorize) -> AgentServer {
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_MARKER.into(),
        tools: Some(vec!["query".into(), "fetch".into()]),
        delegation: delegation(),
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
        registered_tools: vec![query_tool(), fetch_tool()],
    })
    .unwrap()
}

fn journal(data_dir: &Path, id: &str) -> PathBuf {
    data_dir.join("chat").join(format!("{id}.jsonl"))
}

fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect()
}

fn records(path: &Path) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for row in rows(path) {
        for change in row["changes"].as_array().into_iter().flatten() {
            records.insert(
                change["id"].as_str().unwrap_or_default().to_owned(),
                change["value"].clone(),
            );
        }
    }
    records
}

/// 一段对话自己的已提交消息(物理投影)。
fn messages_of(records: &BTreeMap<String, Value>, conversation_id: &str) -> Vec<Value> {
    let conversation = records
        .values()
        .find(|value| value["conversationId"] == conversation_id)
        .cloned()
        .unwrap_or_default();
    let count = conversation["messageCount"].as_u64().unwrap_or_default();
    (0..count)
        .filter_map(|index| {
            records
                .get(&format!("message:{conversation_id}:{index}"))
                .cloned()
        })
        .collect()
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

/// 一条 child conversation 的记录键与最新记录。
fn committed(records: &BTreeMap<String, Value>, delegation_key: &str) -> (String, Value) {
    records
        .iter()
        .find(|(id, value)| {
            id.starts_with("conversation:child:") && value["delegationKey"] == delegation_key
        })
        .map(|(id, value)| (id.clone(), value.clone()))
        .unwrap_or_else(|| panic!("child not created: {delegation_key}"))
}

/// 这条 child 自己的逻辑 answer 请求:replacement 不计。
fn child_answers(records: &BTreeMap<String, Value>, child_key: &str) -> BTreeSet<String> {
    records
        .iter()
        .filter(|(id, value)| {
            id.starts_with("request:")
                && value["purpose"] == "answer"
                && value["owner"]["conversationKey"].as_str() == Some(child_key)
                && value.get("replaces").is_none()
        })
        .map(|(id, _)| id.clone())
        .collect()
}

/// 本输入的逻辑模型调用:带 `replaces` 的 replacement 不是新的逻辑调用。
fn logical_calls(records: &BTreeMap<String, Value>, request_id: &str) -> usize {
    records
        .iter()
        .filter(|(id, value)| {
            id.starts_with("request:")
                && value.get("replaces").is_none()
                && value["owner"]["submissionId"].as_str() == Some(request_id)
        })
        .count()
}

fn spans(records: &BTreeMap<String, Value>) -> Vec<(String, Value)> {
    records
        .iter()
        .filter(|(id, _)| id.starts_with("compaction:"))
        .map(|(id, value)| (id.clone(), value.clone()))
        .collect()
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

/// 观察调用方第 `index` 个建出的 child。
fn observe_target(index: usize, wait: bool) -> impl Fn(&Value) -> Value + Send + Sync + 'static {
    move |request| {
        let identifiers = created_ids(request);
        let arguments = json!({
            "conversationIds": [identifiers[index]],
            "wait": wait,
        })
        .to_string();
        tool_result(&[("conversation_observe", &arguments)])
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

async fn eventually(mut reached: impl FnMut() -> bool) {
    tokio::time::timeout(WAIT, async {
        while !reached() {
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("condition not reached");
}

async fn bounded(wait: impl std::future::Future<Output = Value>) -> Value {
    tokio::time::timeout(WAIT, wait)
        .await
        .expect("等待终态超时")
}

/// 一个 child 是否已离开 working;缺失记录也算离开。
fn settled_child(records: &BTreeMap<String, Value>, delegation_key: &str) -> bool {
    records
        .iter()
        .rfind(|(id, value)| {
            id.starts_with("conversation:child:") && value["delegationKey"] == delegation_key
        })
        .is_some_and(|(_, value)| value["status"] != "working")
}

/// 崩溃位置:压缩已提交、摘要 attempt 仍 pending。
fn compacting(records: &BTreeMap<String, Value>) -> bool {
    if spans(records).is_empty() {
        return false;
    }
    records
        .iter()
        .any(|(id, value)| id.starts_with("attempt:") && value["status"] == "pending")
}

/// 一个 child 完成门收到消息的公共布置:a 由父 turn 建出,g 向 a 发一条消息后收尾。
fn receiver_lanes(child_tail: Vec<Item>) -> Vec<(&'static str, Arc<Lane>)> {
    let mut probing = vec![plain(create_call("g", "deep"))];
    probing.extend(child_tail);
    vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe")),
                dynamic(observe_target(0, true)),
                plain(text_result("done")),
            ]),
        ),
        (PROBE_MARKER, Lane::new(probing)),
        (
            DEEP_MARKER,
            Lane::new(vec![
                plain(query_call()),
                dynamic(send_to_parent("relay me")),
                plain(end_call("ok")),
            ]),
        ),
    ]
}

#[tokio::test]
async fn an_unconfirmed_child_gate_blocks_the_owning_input() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    let gate = Arc::new(Latch::default());
    let router = Router::new(receiver_lanes(vec![
        // 被门的 end 轮:消息在它的流在途时被接纳。
        gated(Arc::clone(&gate), end_call("ok")),
        // 获准恢复后的 end 轮。
        plain(end_call("resumed")),
    ]));
    let server = fixture.server(router.clone(), authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    eventually(|| !fixture.inbox().is_empty()).await;
    eventually(|| settled_child(&fixture.records(), "g")).await;
    let before = fixture.records();
    let (_, receiver) = committed(&before, "a");
    let conversation_id = receiver["conversationId"].as_str().unwrap().to_owned();

    authority.lose(SOURCE);
    gate.open();
    // 不终结也不丢弃:所属输入落检查点,child 仍 working,消息仍 pending。
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    let blocked = fixture.records();
    assert_eq!(committed(&blocked, "a").1["status"], "working");
    let entries = fixture.inbox();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["delivery"], "pending");
    assert!(internal(&messages_of(&blocked, &conversation_id)).is_empty());
    // end 回执照常配对:那次被推迟的完成不是未配对调用。
    let receiver_turn = receiver["turnId"].as_str().unwrap().to_owned();
    let ends: Vec<Value> = blocked
        .iter()
        .filter(|(id, value)| {
            id.starts_with("call:")
                && value["name"] == "end"
                && value["status"] == "succeeded"
                && value["turnId"].as_str() == Some(receiver_turn.as_str())
        })
        .map(|(_, value)| value.clone())
        .collect();
    assert_eq!(ends.len(), 1, "{ends:?}");

    // 获准恢复:只重开该位置并重新驱动同一 child conversation/turn。
    authority.clear();
    assert!(session.recover().unwrap());
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "completed", "output": "done"})
    );
    let resumed = fixture.records();
    let (_, receiver) = committed(&resumed, "a");
    assert_eq!(receiver["status"], "completed");
    assert_eq!(receiver["candidate"], json!({"answer": "resumed"}));
    assert_eq!(
        resumed[&format!("turn:{}", receiver["turnId"].as_str().unwrap())]["status"],
        "completed"
    );
    let entries = fixture.inbox();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["delivery"], "consumed");
    // 消息恰一次进入历史,来源随条目冻结。
    let delivered = internal(&messages_of(&resumed, &conversation_id));
    assert_eq!(delivered.len(), 1);
    assert_eq!(delivered[0]["sources"], json!([SOURCE]));
    server.close().await;
}

#[tokio::test]
async fn a_refused_child_gate_still_fails_the_child() {
    let fixture = Fixture::new();
    let authority = Arc::new(Authority::default());
    let gate = Arc::new(Latch::default());
    let router = Router::new(receiver_lanes(vec![gated(
        Arc::clone(&gate),
        end_call("ok"),
    )]));
    let server = fixture.server(router, authority.authorize());
    let session = fixture.open(&server).await;
    let submission = session.submit("r1", "go").unwrap();
    eventually(|| !fixture.inbox().is_empty()).await;
    eventually(|| settled_child(&fixture.records(), "g")).await;
    let before = fixture.records();
    let (_, receiver) = committed(&before, "a");
    let conversation_id = receiver["conversationId"].as_str().unwrap().to_owned();

    authority.deny(SOURCE);
    gate.open();
    // 明确拒绝仍是 child 自己的失败:消息按失败路径明确未处理。
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "completed", "output": "done"})
    );
    let refused = fixture.records();
    let (_, receiver) = committed(&refused, "a");
    assert_eq!(
        (receiver["status"].as_str(), receiver["code"].as_str()),
        (Some("failed"), Some("conversation-forbidden"))
    );
    let entries = fixture.inbox();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0]["delivery"], "discarded");
    assert!(internal(&messages_of(&refused, &conversation_id)).is_empty());
    server.close().await;
}

/// 一次冷开的布置:先跑到崩溃位置并冻结日志,再在独立卷里重开。
struct Cold {
    fixture: Fixture,
    volume: TempDir,
}

impl Cold {
    async fn crash(
        crash: Arc<dyn Protocol>,
        authorized: Authorize,
        position: impl Fn(&BTreeMap<String, Value>) -> bool,
    ) -> Self {
        let fixture = Fixture::new();
        let server = fixture.server(crash, authorized);
        let session = fixture.open(&server).await;
        let _submission = session.submit("r1", "go").unwrap();
        eventually(|| position(&fixture.records())).await;
        let volume = fixture.freeze();
        server.close().await;
        Self { fixture, volume }
    }

    fn frozen(&self) -> BTreeMap<String, Value> {
        records(&journal(self.volume.path(), &self.fixture.id))
    }

    /// 把崩溃遗留的摘要 attempt 改写成"候选已保存":崩溃点落在采用之前。
    fn save_summary_candidate(&self) {
        let path = journal(self.volume.path(), &self.fixture.id);
        let summary = spans(&self.frozen()).pop().expect("compaction span").1["summary"]
            .as_str()
            .unwrap()
            .to_owned();
        let target = format!("attempt:{summary}:1");
        let mut rows = rows(&path);
        for row in &mut rows {
            for change in row["changes"].as_array_mut().into_iter().flatten() {
                if change["id"] == target {
                    change["value"] = json!({
                        "number": 1,
                        "status": "succeeded",
                        "stop": "stop",
                        "text": summary_text(),
                    });
                }
            }
        }
        let text: String = rows.iter().map(|row| format!("{row}\n")).collect();
        std::fs::write(&path, text).unwrap();
    }

    async fn restore(
        &self,
        protocol: Arc<dyn Protocol>,
        authorized: Authorize,
    ) -> (AgentServer, Arc<Session>) {
        let server = server_at(self.volume.path(), protocol, authorized);
        let session = server
            .create_session("chat", &self.fixture.id, principal(), None)
            .await
            .unwrap();
        (server, session)
    }
}

/// 父 observe 在恢复后写下的 completed 回执。
fn observe_reason(records: &BTreeMap<String, Value>, identifier: &str) -> Vec<String> {
    let main = records["conversation:main"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    messages_of(records, &main)
        .into_iter()
        .filter(|message| {
            message["name"] == "conversation_observe"
                && message["content"]
                    .as_str()
                    .is_some_and(|content| content.contains(identifier))
        })
        .filter_map(|message| {
            serde_json::from_str::<Value>(message["content"].as_str().unwrap_or_default())
                .ok()
                .and_then(|value| value["reason"].as_str().map(str::to_owned))
        })
        .collect()
}

fn working_children(records: &BTreeMap<String, Value>) -> Vec<String> {
    records
        .iter()
        .filter(|(id, value)| id.starts_with("conversation:child:") && value["status"] == "working")
        .map(|(_, value)| {
            value["delegationKey"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect()
}

#[tokio::test]
async fn an_unfinished_subtree_is_settled_before_the_child_runs() {
    let hold_summary = Arc::new(Latch::default());
    let hold_grandchild = Arc::new(Latch::default());
    let crash = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe")),
                dynamic(observe_target(0, true)),
            ]),
        ),
        (
            PROBE_MARKER,
            Lane::new(vec![
                plain(create_call("g", "deep")),
                plain(fetch_call()),
                plain(fetch_call()),
                plain(fetch_call()),
            ]),
        ),
        (
            DEEP_MARKER,
            Lane::new(vec![gated(Arc::clone(&hold_grandchild), end_call("ok"))]),
        ),
        (
            SUMMARY_MARKER,
            Lane::new(vec![gated(
                Arc::clone(&hold_summary),
                text_result(&summary_text()),
            )]),
        ),
    ]);
    let cold = Cold::crash(
        crash,
        Arc::new(|_access: &Value| Decision::Allow),
        compacting,
    )
    .await;
    let frozen = cold.frozen();
    let span = spans(&frozen).pop().expect("compaction span").1;
    let (child_key, child) = committed(&frozen, "a");
    let (_, grandchild) = committed(&frozen, "g");
    let before_calls = logical_calls(&frozen, "r1");
    let before_answers = child_answers(&frozen, &child_key);

    let probe = Lane::new(vec![plain(end_call("resumed"))]);
    let summary = Lane::new(vec![plain(text_result(&summary_text()))]);
    let restored = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![plain(text_result("parent done"))]),
        ),
        (PROBE_MARKER, Arc::clone(&probe)),
        (DEEP_MARKER, Lane::new(Vec::new())),
        (SUMMARY_MARKER, Arc::clone(&summary)),
    ]);
    let (server, session) = cold
        .restore(restored, Arc::new(|_access: &Value| Decision::Allow))
        .await;
    assert!(session.recover().unwrap());
    let submission = session.submit("r1", "ignored on replay").unwrap();
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "completed", "output": "parent done"})
    );

    let resumed = cold.frozen();
    let (_, resumed_child) = committed(&resumed, "a");
    let (_, settled_grandchild) = committed(&resumed, "g");
    // 同一个 conversation/turn:child 以 replacement 的 end 候选完成。
    assert_eq!(
        (
            resumed_child["conversationId"].as_str(),
            resumed_child["turnId"].as_str(),
            resumed_child["status"].as_str()
        ),
        (
            child["conversationId"].as_str(),
            child["turnId"].as_str(),
            Some("completed")
        )
    );
    assert_eq!(resumed_child["candidate"], json!({"answer": "resumed"}));
    // 孙级没有已接纳等待:按既有规则以 result-unknown 明确收束。
    assert_eq!(
        (
            settled_grandchild["conversationId"].as_str(),
            settled_grandchild["status"].as_str(),
            settled_grandchild["code"].as_str()
        ),
        (
            grandchild["conversationId"].as_str(),
            Some("failed"),
            Some("result-unknown")
        )
    );
    assert!(working_children(&resumed).is_empty());
    assert_eq!(
        observe_reason(&resumed, child["conversationId"].as_str().unwrap()),
        ["completed"]
    );
    // 摘要只沿原请求续做一次:第 1 次 stop-unknown,第 2 次 succeeded。
    let source = span["source"].as_str().unwrap();
    let summary_ref = span["summary"].as_str().unwrap();
    assert_eq!(
        resumed[&format!("attempt:{summary_ref}:1")]["status"],
        "failed"
    );
    assert_eq!(
        resumed[&format!("attempt:{summary_ref}:1")]["error"]["code"],
        "stop-unknown"
    );
    assert_eq!(
        resumed[&format!("attempt:{summary_ref}:2")]["status"],
        "succeeded"
    );
    assert!(!resumed.contains_key(&format!("attempt:{summary_ref}:3")));
    let replacement = resumed[&format!(
        "request:{}",
        resumed[&format!("compaction:{source}")]["replacement"]
            .as_str()
            .unwrap()
    )]
        .clone();
    assert_eq!(replacement["replaces"], source);
    assert_eq!(
        replacement["owner"]["conversationKey"].as_str(),
        Some(child_key.as_str())
    );
    // 恢复后只派发摘要重发与 replacement 本身,零摘要重采样、零新增逻辑 answer。
    assert_eq!((summary.streams(), probe.streams()), (1, 1));
    assert_eq!(child_answers(&resumed, &child_key), before_answers);
    assert_eq!(logical_calls(&resumed, "r1"), before_calls + 1);
    server.close().await;
}

#[tokio::test]
async fn a_suspended_grandchild_is_rebuilt_before_the_child_runs() {
    let hold_summary = Arc::new(Latch::default());
    let hold_great = Arc::new(Latch::default());
    let crash = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe")),
                dynamic(observe_target(0, true)),
            ]),
        ),
        (
            PROBE_MARKER,
            Lane::new(vec![
                plain(create_call("g", "deep")),
                plain(fetch_call()),
                plain(fetch_call()),
                plain(fetch_call()),
            ]),
        ),
        (
            DEEP_MARKER,
            Lane::new(vec![
                plain(create_call("h", "deeper")),
                dynamic(observe_target(0, true)),
            ]),
        ),
        (
            DEEPER_MARKER,
            Lane::new(vec![gated(Arc::clone(&hold_great), end_call("ok"))]),
        ),
        (
            SUMMARY_MARKER,
            Lane::new(vec![gated(
                Arc::clone(&hold_summary),
                text_result(&summary_text()),
            )]),
        ),
    ]);
    let cold = Cold::crash(
        crash,
        Arc::new(|_access: &Value| Decision::Allow),
        compacting,
    )
    .await;
    let frozen = cold.frozen();
    let (child_key, child) = committed(&frozen, "a");
    let (_, grandchild) = committed(&frozen, "g");
    let (_, great) = committed(&frozen, "h");
    let before_answers = child_answers(&frozen, &child_key);

    let deep = Lane::new(vec![plain(end_call("ok"))]);
    let restored = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![plain(text_result("parent done"))]),
        ),
        (PROBE_MARKER, Lane::new(vec![plain(end_call("resumed"))])),
        (DEEP_MARKER, Arc::clone(&deep)),
        (DEEPER_MARKER, Lane::new(Vec::new())),
        (
            SUMMARY_MARKER,
            Lane::new(vec![plain(text_result(&summary_text()))]),
        ),
    ]);
    let (server, session) = cold
        .restore(restored, Arc::new(|_access: &Value| Decision::Allow))
        .await;
    assert!(session.recover().unwrap());
    let submission = session.submit("r1", "ignored on replay").unwrap();
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "completed", "output": "parent done"})
    );

    let resumed = cold.frozen();
    let (_, resumed_child) = committed(&resumed, "a");
    let (_, rebuilt_grandchild) = committed(&resumed, "g");
    let (_, settled_great) = committed(&resumed, "h");
    assert_eq!(resumed_child["status"], "completed");
    assert_eq!(resumed_child["candidate"], json!({"answer": "resumed"}));
    // 孙级有已接纳等待:重建驱动,原等待在下一边界配对后正常完成。
    assert_eq!(
        (
            rebuilt_grandchild["conversationId"].as_str(),
            rebuilt_grandchild["status"].as_str(),
            rebuilt_grandchild["candidate"].clone()
        ),
        (
            grandchild["conversationId"].as_str(),
            Some("completed"),
            json!({"answer": "ok"})
        )
    );
    // 曾孙没有等待:result-unknown 收束释放孙级的等待。
    assert_eq!(
        (
            settled_great["conversationId"].as_str(),
            settled_great["status"].as_str(),
            settled_great["code"].as_str()
        ),
        (
            great["conversationId"].as_str(),
            Some("failed"),
            Some("result-unknown")
        )
    );
    assert!(working_children(&resumed).is_empty());
    assert_eq!(
        observe_reason(&resumed, child["conversationId"].as_str().unwrap()),
        ["completed"]
    );
    assert_eq!(deep.streams(), 1);
    assert_eq!(child_answers(&resumed, &child_key), before_answers);
    server.close().await;
}

#[tokio::test]
async fn a_saved_child_candidate_is_adopted_without_sampling() {
    let hold_summary = Arc::new(Latch::default());
    let hold_grandchild = Arc::new(Latch::default());
    let crash = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![
                plain(create_call("a", "probe")),
                dynamic(observe_target(0, true)),
            ]),
        ),
        (
            PROBE_MARKER,
            Lane::new(vec![
                plain(create_call("g", "deep")),
                plain(fetch_call()),
                plain(fetch_call()),
                plain(fetch_call()),
            ]),
        ),
        (
            DEEP_MARKER,
            Lane::new(vec![gated(Arc::clone(&hold_grandchild), end_call("ok"))]),
        ),
        (
            SUMMARY_MARKER,
            Lane::new(vec![gated(
                Arc::clone(&hold_summary),
                text_result(&summary_text()),
            )]),
        ),
    ]);
    let cold = Cold::crash(
        crash,
        Arc::new(|_access: &Value| Decision::Allow),
        compacting,
    )
    .await;
    cold.save_summary_candidate();
    let frozen = cold.frozen();
    let span = spans(&frozen).pop().expect("compaction span").1;
    let source = span["source"].as_str().unwrap().to_owned();
    let summary_ref = span["summary"].as_str().unwrap().to_owned();
    assert!(
        frozen[&format!("compaction:{source}")]
            .get("replacement")
            .is_none()
    );
    assert_eq!(
        frozen[&format!("attempt:{summary_ref}:1")]["status"],
        "succeeded"
    );

    let probe = Lane::new(vec![plain(end_call("resumed"))]);
    let summary = Lane::new(Vec::new());
    let restored = Router::new(vec![
        (
            PARENT_MARKER,
            Lane::new(vec![plain(text_result("parent done"))]),
        ),
        (PROBE_MARKER, Arc::clone(&probe)),
        (DEEP_MARKER, Lane::new(Vec::new())),
        (SUMMARY_MARKER, Arc::clone(&summary)),
    ]);
    let (server, session) = cold
        .restore(restored, Arc::new(|_access: &Value| Decision::Allow))
        .await;
    assert!(session.recover().unwrap());
    let submission = session.submit("r1", "ignored on replay").unwrap();
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "completed", "output": "parent done"})
    );

    let resumed = cold.frozen();
    let (_, resumed_child) = committed(&resumed, "a");
    assert_eq!(resumed_child["status"], "completed");
    assert_eq!(resumed_child["candidate"], json!({"answer": "resumed"}));
    // 已保存候选直接采用:零摘要重采样,唯一一次 child 派发是 replacement。
    assert_eq!(summary.streams(), 0);
    assert_eq!(probe.streams(), 1);
    assert_eq!(
        resumed[&format!("attempt:{summary_ref}:1")]["status"],
        "succeeded"
    );
    assert_eq!(
        resumed[&format!("attempt:{summary_ref}:1")]["text"],
        summary_text()
    );
    assert!(!resumed.contains_key(&format!("attempt:{summary_ref}:2")));
    let replacement = resumed[&format!("compaction:{source}")]["replacement"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        resumed[&format!("request:{replacement}")]["replaces"],
        source
    );
    server.close().await;
}
