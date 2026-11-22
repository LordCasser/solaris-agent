//! 委派 child 缺 `end` 的普通文本纠正:原两消息批消费本轮实际采用的 blocks 与本地引用。
//!
//! 真实公开入口:server → interactive 主对话或 workflow 调查 → `conversation_create`
//! → child 两轮普通文本 → `end`。正文与 blocks 只在 canonical result 里存一份,
//! 物理 assistant 消息只留身份与引用;运行时反馈仍是纯文本。真实端点 wire 的字段
//! 白名单已由既有公开证据覆盖([`tool_response_message.rs`](tool_response_message.rs)
//! 的 child 声明与 [`correction_response_workflow.rs`](correction_response_workflow.rs)
//! 的默认 adapter 用例),本文件因此只走公开协议边界,不重复适配器矩阵。
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Decision, Delegation, Error,
    InteractiveChannel, ModelStream, Protocol, ServerOptions, Session, WorkflowChannel,
    WorkflowConfiguration,
};
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;

const WAIT: Duration = Duration::from_secs(10);
const WINDOW: u64 = 2_000_000;
const PARENT_MARKER: &str = "PARENT_MARKER";
const CHILD_MARKER: &str = "CHILD_MARKER";

/// 有序 blocks:空文本与空 reasoning 项也要原样保留次序。
fn ordered(text: &str) -> Value {
    json!([{"type":"reasoning","text":"先🙂"},{"type":"text","text":""},
        {"type":"reasoning","text":""},{"type":"text","text":text},
        {"type":"reasoning","text":"后\\\""},{"type":"reasoning","text":"邻"}])
}

/// 普通文本停顿;`responseRef` 是 provider 自报的同名字段,不构成来源。
fn plain(text: &str) -> Value {
    json!({"type":"result","text":text,"blocks":ordered(text),"stop":"stop",
        "responseRef":"provider-forgery"})
}

fn end_call() -> Value {
    json!({"type":"result","text":"end narration","stop":"tools",
        "toolCalls":[{"id":"provider-end","name":"end","arguments":"{\"answer\":\"done\"}"}]})
}

fn create_call() -> Value {
    json!({"type":"result","text":"","stop":"tools",
        "toolCalls":[{"id":"provider-create","name":"conversation_create",
            "arguments":"{\"key\":\"c\",\"target\":\"child\",\"material\":\"child material\"}"}]})
}

/// 协议挂起闸门:答复已经在途中、尚未交给采用方。
struct Held {
    entered: Semaphore,
    release: Semaphore,
}

impl Default for Held {
    fn default() -> Self {
        Self {
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }
}

impl Held {
    async fn entered(&self) {
        tokio::time::timeout(WAIT, self.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }

    fn release(&self) {
        self.release.add_permits(16);
    }
}

/// lane 的一项:固定结果,可选先挂起。
struct Item {
    result: Value,
    hold: Option<Arc<Held>>,
}

fn item(result: Value) -> Item {
    Item { result, hold: None }
}

fn held(hold: Arc<Held>, result: Value) -> Item {
    Item {
        result,
        hold: Some(hold),
    }
}

#[derive(Default)]
struct Script {
    lanes: Mutex<BTreeMap<String, VecDeque<Item>>>,
    requests: Mutex<Vec<Value>>,
    calls: AtomicUsize,
}

impl Script {
    fn lane(&self, name: &str, items: Vec<Item>) {
        self.lanes.lock().unwrap().insert(name.into(), items.into());
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let prefix = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        self.requests.lock().unwrap().push(request);
        let lane = if prefix.contains(CHILD_MARKER) {
            "child"
        } else {
            "parent"
        };
        let item = self
            .lanes
            .lock()
            .unwrap()
            .get_mut(lane)
            .expect("scripted lane")
            .pop_front()
            .expect("unexpected model call");
        let Item { result, hold } = item;
        if let Some(hold) = &hold {
            hold.entered.add_permits(1);
            hold.release.acquire().await.unwrap().forget();
        }
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

struct Fixture {
    dir: tempfile::TempDir,
    id: String,
    script: Arc<Script>,
}

impl Fixture {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            id: uuid::Uuid::new_v4().to_string(),
            script: Arc::new(Script::default()),
        }
    }

    fn file(&self, kind: &str) -> PathBuf {
        self.dir
            .path()
            .join(kind)
            .join(format!("{}.jsonl", self.id))
    }

    fn rows(&self, kind: &str) -> Vec<Value> {
        std::fs::read_to_string(self.file(kind))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    /// JSONL 中各键最后一次物理修订；引用消息的正文仍只存于 canonical result。
    fn records(&self, kind: &str) -> BTreeMap<String, Value> {
        self.rows(kind)
            .into_iter()
            .flat_map(|row| row["changes"].as_array().unwrap().clone())
            .map(|change| {
                (
                    change["id"].as_str().unwrap().to_owned(),
                    change["value"].clone(),
                )
            })
            .collect()
    }

    fn channel(&self, kind: &str) -> Channel {
        let advance: Advance = Arc::new(|_, context| {
            Box::pin(async move {
                let candidate = context.investigate("k", "probe", Some("material")).await?;
                context.finish(candidate)?;
                Ok(())
            })
        });
        let delegation = Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![WorkflowConfiguration {
                name: "child".into(),
                model: "prov/text".into(),
                instructions: CHILD_MARKER.into(),
                end: Some(json!({"type":"object"})),
                ..Default::default()
            }],
        };
        let configuration = WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: PARENT_MARKER.into(),
            end: Some(json!({"type":"object"})),
            ..Default::default()
        };
        match kind {
            "chat" => InteractiveChannel {
                name: kind.into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: PARENT_MARKER.into(),
                tools: None,
                delegation: Some(delegation),
                ..Default::default()
            }
            .into(),
            "flow" => WorkflowChannel {
                recall: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                configuration: None,
                name: kind.into(),
                version: "1".into(),
                configurations: vec![configuration],
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                progress: None,
                initial: Arc::new(|_| Ok(json!({}))),
                advance,
                read_output: None,
                delegation: Some(delegation),
                timeout_ms: None,
            }
            .into(),
            _ => unreachable!(),
        }
    }

    /// `revoke` 让 workflow 调查的 `end` 得到 Unknown:原 invocation 据此撤销。
    fn server(&self, kind: &str, revoke: bool) -> AgentServer {
        let script = self.script.clone();
        let authorize: Authorize = Arc::new(move |access| {
            if revoke && access["tool"]["name"] == json!("end") {
                return Decision::Unknown;
            }
            Decision::Allow
        });
        AgentServer::create(ServerOptions {
            data_dir: self.dir.path().into(),
            channels: vec![self.channel(kind)],
            providers: vec![json!({
                "id":"prov","type":"chat-completions",
                "baseUrl":"https://example.invalid/v1",
                "auth":{"scheme":"bearer","credentialRef":"key"},
                "models":[{"id":"text","contextTokens":WINDOW,"maxOutputTokens":500_000}]})],
            mcp_sources: Vec::new(),
            registered_tools: vec![],
            authorize,
            resolve_credential: Arc::new(|_, _| Ok("local-test-secret".into())),
            protocol: Some(script),
        })
        .unwrap()
    }

    async fn open(&self, server: &AgentServer, kind: &str) -> Arc<Session> {
        server
            .create_session(
                kind,
                &self.id,
                json!({"namespace":"test","id":"owner"}),
                None,
            )
            .await
            .unwrap()
    }
}

async fn done(session: &Arc<Session>) {
    let value = tokio::time::timeout(WAIT, session.submit("r1", "material").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(value["status"], "completed", "{value}");
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
}

/// child 对话的 conversationId;本文件每个夹具只有一个 child。
fn child_cid(records: &BTreeMap<String, Value>) -> String {
    records
        .iter()
        .find(|(key, _)| key.starts_with("conversation:child:"))
        .map(|(_, value)| value["conversationId"].as_str().unwrap().to_owned())
        .expect("one child conversation")
}

/// child 对话里没有工具声明的 assistant 消息,按交付顺序排列。
fn correction_messages(records: &BTreeMap<String, Value>) -> Vec<(String, Value)> {
    let prefix = format!("message:{}:", child_cid(records));
    let mut found: Vec<(String, Value)> = records
        .iter()
        .filter(|(key, value)| {
            key.starts_with(&prefix)
                && value["role"] == "assistant"
                && value.get("toolCalls").is_none()
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    found.sort_by_key(|(_, value)| value["index"].as_u64().unwrap());
    found
}

fn row_of(rows: &[Value], id: &str) -> Value {
    rows.iter()
        .find(|row| {
            row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|change| change["id"] == json!(id))
        })
        .cloned()
        .expect("row carrying the change")
}

/// 第 `ordinal` 条 child 纠正消息:物理只留身份与引用,正文与 blocks 在 canonical result。
fn assert_correction(
    f: &Fixture,
    session: &Session,
    kind: &str,
    ordinal: usize,
    text: &str,
    expected: &Value,
) -> (String, Value) {
    let records = f.records(kind);
    let messages = correction_messages(&records);
    assert!(
        ordinal < messages.len(),
        "{kind}: correction {ordinal} exists"
    );
    let (key, message) = messages[ordinal].clone();
    assert_eq!(message["role"], "assistant");
    assert!(
        message.get("content").is_none() && message.get("blocks").is_none(),
        "{kind}: physical correction carries no duplicated body"
    );
    let reference = message["responseRef"].as_str().unwrap().to_owned();
    assert_ne!(reference, "provider-forgery");
    assert!(!records.contains_key("request:provider-forgery"));
    let source = records[&format!("request:{reference}")].clone();
    assert_eq!(source["purpose"], "answer");
    assert_eq!(source["result"]["stop"], "stop");
    let origin = if kind == "chat" {
        "child-interactive"
    } else {
        "child-workflow"
    };
    assert_eq!(source["origin"], json!(origin));
    // 可信 owner:child 自己的记录与 turn,不是父级或 latest 请求。
    assert!(
        source["owner"]["conversationKey"]
            .as_str()
            .unwrap()
            .starts_with("conversation:child:")
    );
    assert_eq!(
        source["owner"]["conversationKey"],
        source["historySource"]["conversationKey"]
    );
    assert_eq!(message["turnId"], source["owner"]["turnId"]);
    let conversation = source["historySource"]["conversationId"].as_str().unwrap();
    assert_eq!(
        key,
        format!(
            "message:{conversation}:{}",
            message["index"].as_u64().unwrap()
        )
    );
    assert!(
        message.get("requestId").is_none(),
        "{kind}: no input identity"
    );
    // 同一次 append 只有这两条消息:assistant 纠正与原运行时反馈。
    let rows = f.rows(kind);
    let batch = row_of(&rows, &key);
    let changes = batch["changes"].as_array().unwrap();
    let appended: Vec<&Value> = changes
        .iter()
        .filter(|change| change["id"].as_str().unwrap().starts_with("message:"))
        .collect();
    assert_eq!(appended.len(), 2, "{kind}: one correction pair per batch");
    let reply = &records[&format!(
        "message:{conversation}:{}",
        message["index"].as_u64().unwrap() + 1
    )];
    assert_eq!(reply["role"], "user");
    let content = reply["content"].as_str().unwrap();
    assert!(content.starts_with("Runtime feedback:") && content.contains("end was not called"));
    assert!(reply.get("blocks").is_none() && reply.get("responseRef").is_none());
    // 被引用的 canonical result 先于这次消息批提交,不合并成同一批。
    let adopted = rows
        .iter()
        .find(|row| {
            row["changes"].as_array().unwrap().iter().any(|change| {
                change["id"] == json!(format!("request:{reference}"))
                    && change["value"].get("result").is_some()
            })
        })
        .expect("adopted attempt row")["seq"]
        .as_u64()
        .unwrap();
    assert!(adopted < batch["seq"].as_u64().unwrap(), "{kind}");
    // 逻辑正文与有序 blocks 从同一 canonical result 恢复。
    let response = session.response(&reference).unwrap();
    assert_eq!(response["text"], json!(text));
    assert_eq!(response["blocks"], expected["blocks"]);
    assert_eq!(response["stop"], "stop");
    // 下一冻结 payload 的逻辑项保留完整正文、有序 blocks 与原消息身份。
    let sent = f.script.requests();
    let nested = sent
        .iter()
        .filter_map(|request| request["payload"]["messages"].as_array())
        .flatten()
        .find(|item| item["responseRef"] == json!(reference))
        .expect("next frozen payload")
        .clone();
    assert_eq!(nested["role"], "assistant");
    assert_eq!(nested["content"], json!(text));
    assert_eq!(nested["blocks"], expected["blocks"]);
    assert_eq!(nested["index"], message["index"]);
    assert_eq!(nested["turnId"], message["turnId"]);
    assert!(nested.get("requestId").is_none());
    // 物理嵌套项就是这条物理消息:身份保留,正文只留在原请求。
    let nested_rows: Vec<Value> = rows
        .iter()
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
        .filter(|change| change["id"].as_str().unwrap().starts_with("request:"))
        .filter_map(|change| change["value"]["messages"].as_array().cloned())
        .flatten()
        .filter(|item| item["responseRef"] == json!(reference))
        .collect();
    assert!(
        !nested_rows.is_empty(),
        "{kind}: correction enters the next frozen payload"
    );
    for hidden in &nested_rows {
        assert_eq!(
            hidden, &message,
            "{kind}: nested physical item is the message"
        );
        assert!(
            hidden.get("content").is_none() && hidden.get("blocks").is_none(),
            "{kind}: nested physical item keeps only identity"
        );
    }
    (reference, response)
}

/// 冷开只读:同一份 canonical result 不重新采样,也不改写日志。
async fn assert_cold_response(f: &Fixture, session: &Session, server: AgentServer, kind: &str) {
    let warm: Vec<(String, Value)> = f
        .records(kind)
        .keys()
        .filter(|key| key.starts_with("request:"))
        .map(|key| key.strip_prefix("request:").unwrap().to_owned())
        .filter_map(|reference| {
            session
                .response(&reference)
                .ok()
                .map(|view| (reference, view))
        })
        .collect();
    assert!(!warm.is_empty(), "{kind}: at least one adopted response");
    let before = std::fs::read(f.file(kind)).unwrap();
    let calls = f.script.calls();
    server.close().await;
    let cold_server = f.server(kind, false);
    let cold = f.open(&cold_server, kind).await;
    for (reference, response) in warm {
        assert_eq!(cold.response(&reference).unwrap(), response);
    }
    assert_eq!(f.script.calls(), calls, "{kind}: cold read never samples");
    assert_eq!(std::fs::read(f.file(kind)).unwrap(), before);
    cold_server.close().await;
}

#[tokio::test]
async fn interactive_child_correction_keeps_adopted_blocks_and_local_ref_for_each_round() {
    let f = Fixture::new();
    let first = plain("第一段纠正正文🙂\\\"");
    let second = plain("第二段纠正正文");
    f.script.lane(
        "parent",
        vec![item(create_call()), item(plain("parent done"))],
    );
    f.script.lane(
        "child",
        vec![item(first.clone()), item(second.clone()), item(end_call())],
    );
    let server = f.server("chat", false);
    let session = f.open(&server, "chat").await;
    done(&session).await;
    let (first_reference, _) =
        assert_correction(&f, &session, "chat", 0, "第一段纠正正文🙂\\\"", &first);
    let (second_reference, _) =
        assert_correction(&f, &session, "chat", 1, "第二段纠正正文", &second);
    assert_ne!(first_reference, second_reference);
    let records = f.records("chat");
    let child_key = records[&format!("request:{second_reference}")]["owner"]["conversationKey"]
        .as_str()
        .unwrap()
        .to_owned();
    // 同一 child turn 的两轮各自引用自己的请求。
    assert_eq!(
        records[&format!("request:{first_reference}")]["owner"]["turnId"],
        records[&format!("request:{second_reference}")]["owner"]["turnId"]
    );
    // 原 messages index:开口材料占 1 号,两轮纠正是 2..5。
    let indices: Vec<u64> = correction_messages(&records)
        .iter()
        .map(|(_, message)| message["index"].as_u64().unwrap())
        .collect();
    assert_eq!(indices, [2, 4]);
    assert_eq!(records[&child_key]["status"], "completed");
    assert_eq!(
        records[&child_key]["parent"]["conversationKey"],
        "conversation:main"
    );
    // child 的请求来源就是 child 自己的对话,不是父历史。
    assert_eq!(
        records[&format!("request:{first_reference}")]["historySource"]["conversationId"],
        records[&child_key]["conversationId"]
    );
    // 父对话的普通完成照旧带自己的引用,与 child 纠正互不认领。
    assert_ne!(
        records[&child_key]["conversationId"],
        records["conversation:main"]["conversationId"]
    );
    assert_cold_response(&f, &session, server, "chat").await;
}

#[tokio::test]
async fn workflow_investigation_child_correction_owns_the_child_identity() {
    let f = Fixture::new();
    let text = "调查子纠正正文🙂";
    let first = plain(text);
    f.script
        .lane("parent", vec![item(create_call()), item(end_call())]);
    f.script
        .lane("child", vec![item(first.clone()), item(end_call())]);
    let server = f.server("flow", false);
    let session = f.open(&server, "flow").await;
    done(&session).await;
    let (reference, _) = assert_correction(&f, &session, "flow", 0, text, &first);
    let records = f.records("flow");
    let source = &records[&format!("request:{reference}")];
    let child_key = source["owner"]["conversationKey"].as_str().unwrap();
    assert_ne!(records[child_key]["status"], "working");
    assert_eq!(records[child_key]["status"], "completed");
    assert_eq!(records[child_key]["candidate"], json!({"answer":"done"}));
    // 第 0 代是调查:child 的父链指向调查记录,自身 CID/turn 独立。
    let parent_key = records[child_key]["parent"]["conversationKey"]
        .as_str()
        .unwrap();
    assert!(
        parent_key.starts_with("conversation:investigation:"),
        "{parent_key}"
    );
    assert_ne!(
        records[child_key]["conversationId"],
        records[parent_key]["conversationId"]
    );
    assert_ne!(records[child_key]["turnId"], records[parent_key]["turnId"]);
    assert_eq!(
        records["workflow"]["investigations"]["k"]["status"],
        "completed"
    );
    assert_cold_response(&f, &session, server, "flow").await;
}

#[tokio::test]
async fn large_child_correction_is_one_canonical_artifact_within_the_row_cap() {
    let f = Fixture::new();
    let text = "引🙂\"\\\n".repeat(35_000);
    assert_eq!(text.len(), 350_000);
    let first = plain(&text);
    f.script.lane(
        "parent",
        vec![item(create_call()), item(plain("parent done"))],
    );
    f.script
        .lane("child", vec![item(first.clone()), item(end_call())]);
    let server = f.server("chat", false);
    let session = f.open(&server, "chat").await;
    done(&session).await;
    let (reference, body) = assert_correction(&f, &session, "chat", 0, &text, &first);
    let records = f.records("chat");
    let canonical = records[&format!("request:{reference}")].clone();
    assert_eq!(canonical["result"], json!({"stop":"stop"}));
    assert!(canonical["resultBody"]["artifactRef"].is_string());
    assert!(canonical["resultBody"]["bytes"].as_u64().unwrap() as usize > text.len());
    let serialized = std::fs::read_to_string(f.file("chat")).unwrap();
    let max_row_bytes = serialized.lines().map(str::len).max().unwrap();
    assert!(
        max_row_bytes < 1024 * 1024,
        "one canonical artifact, no inline body"
    );
    let artifacts: Vec<_> = std::fs::read_dir(f.file("chat").with_extension("artifacts"))
        .unwrap()
        .collect();
    assert_eq!(artifacts.len(), 1, "canonical blocks stored once");
    eprintln!(
        "child correction large-body evidence: text_bytes={}, artifact_bytes={}, rows={}, \
         max_row_bytes={}",
        text.len(),
        canonical["resultBody"]["bytes"],
        serialized.lines().count(),
        max_row_bytes
    );
    let calls = f.script.calls();
    server.close().await;
    let cold_server = f.server("chat", false);
    let cold = f.open(&cold_server, "chat").await;
    assert_eq!(cold.response(&reference).unwrap(), body);
    assert_eq!(cold.response(&reference).unwrap()["text"], json!(text));
    assert_eq!(std::fs::read_to_string(f.file("chat")).unwrap(), serialized);
    assert_eq!(f.script.calls(), calls, "cold reads never sample");
    cold_server.close().await;
}

/// 采用之前的事实:child 的答复还在协议里,取消/关闭/撤权先落地。
fn assert_no_late_pair(f: &Fixture, kind: &str) {
    let records = f.records(kind);
    assert!(
        correction_messages(&records).is_empty(),
        "{kind}: no late correction message"
    );
    let prefix = format!("message:{}:", child_cid(&records));
    assert!(
        !records.iter().any(|(key, value)| key.starts_with(&prefix)
            && value["content"]
                .as_str()
                .is_some_and(|content| content.starts_with("Runtime feedback:"))),
        "{kind}: no late runtime feedback"
    );
    // 未采用:child 的冻结请求没有 canonical result,原 pending attempt 收束为 stop-unknown。
    let child_refs: Vec<String> = records
        .iter()
        .filter(|(key, value)| {
            key.starts_with("request:")
                && value["owner"]["conversationKey"]
                    .as_str()
                    .unwrap_or_default()
                    .starts_with("conversation:child:")
        })
        .map(|(key, _)| key.strip_prefix("request:").unwrap().to_owned())
        .collect();
    assert_eq!(child_refs.len(), 1, "{kind}: one frozen child request");
    let reference = &child_refs[0];
    assert!(
        records[&format!("request:{reference}")]["result"].is_null(),
        "{kind}: nothing was adopted"
    );
    let attempt = &records[&format!("attempt:{reference}:1")];
    assert_ne!(
        attempt["status"], "pending",
        "{kind}: abandoned attempt settled"
    );
    assert_ne!(attempt["status"], "succeeded", "{kind}: no adopted attempt");
    assert_eq!(attempt["error"]["code"], "stop-unknown");
    assert!(attempt.get("responseRef").is_none());
}

#[tokio::test]
async fn cancelled_child_before_adoption_writes_no_late_correction_pair() {
    let f = Fixture::new();
    let hold = Arc::new(Held::default());
    f.script.lane(
        "parent",
        vec![item(create_call()), item(plain("parent done"))],
    );
    f.script.lane(
        "child",
        vec![
            held(hold.clone(), plain("late child correction")),
            item(end_call()),
        ],
    );
    let server = f.server("chat", false);
    let session = f.open(&server, "chat").await;
    let submission = session.submit("r1", "material").unwrap();
    let driving = tokio::spawn({
        let submission = submission.clone();
        async move { submission.wait().await }
    });
    // child 的第一条答复还在协议里:取消先于采用生效。
    tokio::time::timeout(WAIT, hold.entered()).await.unwrap();
    tokio::time::timeout(WAIT, session.cancel(CancelOptions::default()))
        .await
        .unwrap()
        .unwrap();
    hold.release();
    let value = tokio::time::timeout(WAIT, driving).await.unwrap().unwrap();
    assert_eq!(value["status"], "cancelled", "{value}");
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    assert_no_late_pair(&f, "chat");
    let records = f.records("chat");
    let child_key = records
        .keys()
        .find(|key| key.starts_with("conversation:child:"))
        .unwrap()
        .clone();
    assert_eq!(records[&child_key]["status"], "cancelled");
    assert!(records[&child_key].get("candidate").is_none());
    server.close().await;
}

#[tokio::test]
async fn close_before_adoption_writes_no_late_correction_pair() {
    let f = Fixture::new();
    let hold = Arc::new(Held::default());
    f.script.lane(
        "parent",
        vec![item(create_call()), item(plain("parent done"))],
    );
    f.script.lane(
        "child",
        vec![
            held(hold.clone(), plain("closed child correction")),
            item(end_call()),
        ],
    );
    let server = f.server("chat", false);
    let session = f.open(&server, "chat").await;
    let submission = session.submit("r1", "material").unwrap();
    let driving = tokio::spawn({
        let submission = submission.clone();
        async move { submission.wait().await }
    });
    tokio::time::timeout(WAIT, hold.entered()).await.unwrap();
    // response 的基础读取与 close 共用 closing 闸门:读到 session-closed 即关闸已立。
    let closing = tokio::spawn(async move { server.close().await });
    tokio::time::timeout(WAIT, async {
        loop {
            match session.response("none") {
                Err(error) if error.code == "session-closed" => break,
                _ => tokio::time::sleep(Duration::from_millis(2)).await,
            }
        }
    })
    .await
    .expect("close must set its gate while the child reply is in flight");
    hold.release();
    let _ = tokio::time::timeout(WAIT, closing).await;
    let _ = tokio::time::timeout(WAIT, driving).await;
    assert_no_late_pair(&f, "chat");
    // 关闭不是业务取消:child 保持 working,可恢复。
    let records = f.records("chat");
    let child_key = records
        .keys()
        .find(|key| key.starts_with("conversation:child:"))
        .unwrap()
        .clone();
    assert_eq!(records[&child_key]["status"], "working");
    assert_eq!(records["input:r1"]["status"], "accepted");
}

#[tokio::test]
async fn revoked_investigation_qualification_writes_no_late_correction_pair() {
    let f = Fixture::new();
    let hold = Arc::new(Held::default());
    let gate = Arc::new(Held::default());
    // 调查第二轮就是 `end`:授权 Unknown 撤销原 invocation。它先挂住,等 child
    // 的第一次答复真的在途再放行,避免撤权跑在 child 派发之前。
    f.script.lane(
        "parent",
        vec![item(create_call()), held(gate.clone(), end_call())],
    );
    f.script.lane(
        "child",
        vec![
            held(hold.clone(), plain("revoked child correction")),
            item(end_call()),
        ],
    );
    let server = f.server("flow", true);
    let session = f.open(&server, "flow").await;
    let value = tokio::time::timeout(WAIT, async {
        let submission = session.submit("r1", "material")?;
        let waiting = submission.wait();
        tokio::time::timeout(WAIT, hold.entered()).await.unwrap();
        gate.release();
        Ok::<_, Error>(waiting.await)
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(value["status"], "blocked", "{value}");
    hold.release();
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    assert_no_late_pair(&f, "flow");
    let records = f.records("flow");
    let child_key = records
        .keys()
        .find(|key| key.starts_with("conversation:child:"))
        .unwrap()
        .clone();
    // Unknown 保留可恢复事实:child 仍 working,不给迟到的正文补候选。
    assert_eq!(records[&child_key]["status"], "working");
    assert!(records[&child_key].get("candidate").is_none());
    let before = records;
    server.close().await;
    assert_eq!(f.records("flow"), before);
}
