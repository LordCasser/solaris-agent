//! D3 接纳冻结选择:输入记录在自己的接纳批里保存当时已解析的 `selection`。
//!
//! 逐项对齐 `python/tests/test_admission_configuration.py`:新输入按自己的选择
//! 派发(模型、输出额度、普通工具、`main` 预设前缀与 `skill:<id>` 来源)、后续
//! 轮次不因中途 configure 改写、冷开与 `recover` 沿用原记录、rewind 新分支继承
//! 截点 head 的层而旧输入保留各自选择、`{}` 只影响其后接纳的输入,以及选择与
//! 输入同批提交。语言差异:①Rust 的 `submit` 立即返回句柄、`configure` 为同步
//! 调用;②宿主无法替换 session 的工具表,中途 configure 由工具执行回调触发;
//! ③workflow continuation 是新输入,单独用一次 rewind + `continue_workflow`
//! 验证同一条接纳边界;④无法注入写入失败,故"同批"直接读日志断言而不是断言
//! 拒写后零变化。

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Clock, Decision, GenerationChannel,
    Initial, InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay, ServerOptions,
    Session, ToolDefinition, WorkflowChannel, WorkflowConfiguration, WorkflowContext,
    define_generation_channel, define_loop_channel, define_tool, define_workflow_channel,
    use_clock,
};
use tokio::sync::{Notify, watch};
use uuid::Uuid;

/// 时间来源是进程级的:注入冻结时钟的用例与其余用例串行执行。
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {"id": "text", "contextTokens": 8192, "maxOutputTokens": 512},
            {"id": "other", "contextTokens": 8192, "maxOutputTokens": 64},
        ],
    })
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

/// 一份完整显式层:`prov/other` 只有在输出下调后才能放得下。
fn selection() -> Value {
    json!({
        "conversations": {"main": {
            "instructions": "review",
            "model": "prov/other",
            "maxOutputTokens": 32,
            "tools": ["read"],
        }},
        "limits": {"timeoutMs": 2000},
        "knowledge": ["software-engineer/archtecture"],
    })
}

fn skill_root() -> &'static str {
    static ROOT: OnceLock<String> = OnceLock::new();
    ROOT.get_or_init(|| {
        let root = tempfile::tempdir().unwrap().keep();
        let skill = root.join("software-engineer").join("archtecture");
        std::fs::create_dir_all(&skill).unwrap();
        std::fs::write(skill.join("SKILL.md"), "ARCH_SKILL_PRIVATE").unwrap();
        root.into_os_string().into_string().unwrap()
    })
}

/// 一份开放四节的 interactive 声明;私有预设正文与目录不进公开快照。
fn declared_configuration() -> Value {
    json!({
        "conversations": {
            "main": {
                "instructions": {
                    "review": {"label": "代码审查", "value": "PRIVATE_REVIEW"},
                    "plain": {"value": "PRIVATE_PLAIN"},
                },
                "model": ["prov/text", "prov/other"],
                "maxOutputTokens": {"min": 1, "max": 128},
                "tools": ["read"],
            },
            "delegate:research": {"model": ["prov/text"]},
        },
        "limits": {"timeoutMs": {"min": 1000, "max": 30000}},
        "delegation": {
            "maxGeneration": {"min": 0, "max": 2},
            "maxChildren": {"min": 1, "max": 4},
            "targets": ["research"],
        },
        "knowledge": {
            "directory": skill_root(),
            "ids": ["software-engineer/archtecture"],
        },
    })
}

fn target(name: &str, instructions: &str) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: instructions.into(),
        end: Some(json!({"type": "object"})),
        ..Default::default()
    }
}

fn chat(configuration: Option<Value>) -> InteractiveChannel {
    InteractiveChannel {
        configuration,
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_output_tokens: Some(128),
        timeout_ms: Some(30_000),
        tools: Some(vec!["read".into(), "search".into()]),
        delegation: Some(solaris_agent::Delegation {
            max_generation: 2,
            max_children: 4,
            targets: vec![target("research", "Look."), target("writer", "Write.")],
        }),
        ..Default::default()
    }
}

fn declared_chat() -> InteractiveChannel {
    chat(Some(declared_configuration()))
}

fn plain_tool(name: &str) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: name.into(),
        description: name.into(),
        parameters: json!({"type": "object", "properties": {}}),
        parse: None,
        execute: Arc::new(|_context: Value| {
            Box::pin(async { Ok(json!({"ok": true})) })
                as BoxFuture<'static, Result<Value, solaris_agent::Error>>
        }),
        to_model: None,
        sources: vec!["probe".into()],
        replay: Replay::Unsafe,
    })
    .unwrap()
}

/// 一次工具执行里重配 session 的钩子:验证中途 configure 不改本 turn 的选择。
#[derive(Clone, Default)]
struct Reconfigure(Arc<Mutex<Option<(Arc<Session>, String)>>>);

impl Reconfigure {
    fn arm(&self, session: &Arc<Session>, branch: &str) {
        *self.0.lock().unwrap() = Some((Arc::clone(session), branch.to_owned()));
    }
}

/// `read` 在执行时重配 session,`search` 只成功返回。
fn reconfiguring_tool(name: &str, reconfigure: Reconfigure) -> ToolDefinition {
    let tool = name.to_owned();
    define_tool(ToolDefinition {
        name: name.into(),
        description: name.into(),
        parameters: json!({"type": "object", "properties": {}}),
        parse: None,
        execute: Arc::new(move |_context: Value| {
            let tool = tool.clone();
            let reconfigure = reconfigure.clone();
            Box::pin(async move {
                if tool == "read" {
                    let armed = reconfigure.0.lock().unwrap().clone();
                    if let Some((session, branch)) = armed {
                        session.configure(&selection(), Some(&branch)).unwrap();
                    }
                }
                Ok(json!({"ok": true}))
            }) as BoxFuture<'static, Result<Value, solaris_agent::Error>>
        }),
        to_model: None,
        sources: vec!["probe".into()],
        replay: Replay::Unsafe,
    })
    .unwrap()
}

fn make_server(
    data_dir: &Path,
    channels: Vec<Channel>,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
    registered: Vec<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels,
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: registered,
    })
    .unwrap()
}

fn allow_all() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

/// 记录每次实际派发的 payload,并按脚本出结果(脚本耗尽后重复最后一条)。
struct RecordingProtocol {
    requests: Mutex<Vec<Value>>,
    results: Mutex<VecDeque<Value>>,
}

impl RecordingProtocol {
    fn text(text: &str) -> Arc<Self> {
        Self::scripted(vec![
            json!({"type": "result", "text": text, "stop": "stop"}),
        ])
    }

    fn scripted(results: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            results: Mutex::new(results.into()),
        })
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }

    fn payload(&self, index: usize) -> Value {
        self.requests()[index]["payload"].clone()
    }

    fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

#[async_trait]
impl Protocol for RecordingProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, solaris_agent::Error> {
        self.requests.lock().unwrap().push(request);
        let mut results = self.results.lock().unwrap();
        let result = if results.len() > 1 {
            results.pop_front().unwrap()
        } else {
            results.front().cloned().unwrap()
        };
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

/// 第一次调用挂起,之后的调用立即出文;挂起流被取消时随之丢弃。
#[derive(Clone)]
struct HoldThenAnswer {
    started: Arc<Notify>,
    cancelled: Arc<AtomicBool>,
    /// 只用来保持 watch 通道存活:挂起的流在被丢弃前一直等待。
    _release: watch::Sender<bool>,
    release: watch::Receiver<bool>,
    text: &'static str,
    calls: Arc<AtomicUsize>,
    requests: Arc<Mutex<Vec<Value>>>,
}

impl HoldThenAnswer {
    fn new(text: &'static str) -> Self {
        let (release, receiver) = watch::channel(false);
        Self {
            started: Arc::new(Notify::new()),
            cancelled: Arc::new(AtomicBool::new(false)),
            _release: release,
            release: receiver,
            text,
            calls: Arc::new(AtomicUsize::new(0)),
            requests: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    fn payload(&self, index: usize) -> Value {
        self.requests.lock().unwrap()[index]["payload"].clone()
    }

    async fn wait_started(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.started.notified())
            .await
            .unwrap();
    }
}

#[async_trait]
impl Protocol for HoldThenAnswer {
    async fn stream(&self, request: Value) -> Result<ModelStream, solaris_agent::Error> {
        let nth = self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        if nth > 0 {
            let text = self.text;
            return Ok(Box::pin(futures_util::stream::once(async move {
                Ok(json!({"type": "result", "text": text, "stop": "stop"}))
            })));
        }
        let started = Arc::clone(&self.started);
        let cancelled = Arc::clone(&self.cancelled);
        let mut release = self.release.clone();
        Ok(Box::pin(futures_util::stream::once(async move {
            struct Dropped(Arc<AtomicBool>);
            impl Drop for Dropped {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let _dropped = Dropped(cancelled);
            started.notify_one();
            while !*release.borrow_and_update() {
                if release.changed().await.is_err() {
                    break;
                }
            }
            Ok(json!({"type": "result", "text": "late", "stop": "stop"}))
        })))
    }
}

async fn create(server: &AgentServer, channel: &str) -> Arc<Session> {
    server
        .create_session(channel, &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

fn journal_path(data_dir: &Path, session_id: &str, channel: &str) -> PathBuf {
    data_dir.join(channel).join(format!("{session_id}.jsonl"))
}

fn journal_lines(data_dir: &Path, session_id: &str, channel: &str) -> Vec<Value> {
    std::fs::read_to_string(journal_path(data_dir, session_id, channel))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// 从日志重建当前记录集(后者覆盖前者)。
fn stored_records(data_dir: &Path, session_id: &str, channel: &str) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for line in journal_lines(data_dir, session_id, channel) {
        for change in line["changes"].as_array().cloned().unwrap_or_default() {
            if let Some(id) = change["id"].as_str() {
                records.insert(id.to_owned(), change["value"].clone());
            }
        }
    }
    records
}

fn input(records: &BTreeMap<String, Value>, request_id: &str) -> Value {
    records
        .get(&format!("input:{request_id}"))
        .cloned()
        .unwrap_or_else(|| panic!("input:{request_id}"))
}

fn request_for(records: &BTreeMap<String, Value>, model: &str) -> Value {
    records
        .values()
        .find(|record| record["model"] == model && record["purpose"] == "answer")
        .cloned()
        .unwrap_or_else(|| panic!("no answer request for {model}"))
}

fn branch_of(session: &Session) -> String {
    session.configuration().unwrap()["branchId"]
        .as_str()
        .expect("branched session")
        .to_owned()
}

fn tool_names(payload: &Value) -> Vec<String> {
    payload["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| tool["name"].as_str().map(str::to_owned))
        .collect()
}

fn millis_span(from: &Value, to: &Value) -> i64 {
    let parse = |value: &Value| {
        chrono::DateTime::parse_from_rfc3339(value.as_str().unwrap())
            .unwrap()
            .timestamp_millis()
    };
    parse(to) - parse(from)
}

/// 新输入按自己的选择派发:模型、额度、普通工具、预设前缀与 `skill:` 来源。
#[tokio::test]
async fn a_new_input_dispatches_its_selection() {
    let _serial = SERIAL.lock().await;
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = RecordingProtocol::text("ok");
    let server = make_server(
        data_dir.path(),
        vec![declared_chat().into()],
        protocol.clone(),
        allow_all(),
        vec![plain_tool("read"), plain_tool("search")],
    );
    let session = create(&server, "chat").await;
    let branch = branch_of(&session);
    let mut chosen = session.configure(&selection(), Some(&branch)).unwrap()["values"].clone();
    let submission = session.submit("new", "question").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "ok"})
    );

    let payload = protocol.payload(0);
    assert_eq!(payload["model"], "other");
    assert_eq!(payload["maxOutputTokens"], 32);
    let names = tool_names(&payload);
    assert!(names.contains(&"read".to_owned()));
    assert!(!names.contains(&"search".to_owned()));
    assert!(!names.contains(&"end".to_owned()));
    let system = payload["messages"][0]["content"].as_str().unwrap();
    assert!(system.contains("PRIVATE_REVIEW"));
    assert!(!system.contains("Chat briefly."));

    let records = stored_records(data_dir.path(), session.session_id(), "chat");
    let admitted = input(&records, "new");
    assert_eq!(admitted["selection"], chosen, "选择与视图同形");
    let span = millis_span(&admitted["acceptedAt"], &admitted["deadlineAt"]);
    assert!(
        (2000..=2100).contains(&span),
        "选中 timeoutMs 覆盖本批期限,实际 {span}ms"
    );
    let frozen = request_for(&records, "prov/other");
    assert_eq!(frozen["maxOutputTokens"], 32);
    assert_eq!(
        frozen["sources"],
        json!(["skill:software-engineer/archtecture"])
    );

    // 副本不是指针:改写视图中的选择不改变已接纳记录。
    chosen["conversations"]["main"]["model"] = json!("prov/text");
    let again = stored_records(data_dir.path(), session.session_id(), "chat");
    assert_eq!(
        input(&again, "new")["selection"]["conversations"]["main"]["model"],
        "prov/other"
    );
    server.close().await;
}

/// 未声明 configuration 的 channel 解析出空对象:接纳记录不写 `selection`,
/// 沿用旧日志形状;声明了的对照见 `a_cold_reopen_keeps_the_admitted_selection`。
#[tokio::test]
async fn an_undeclared_configuration_writes_no_selection() {
    let _serial = SERIAL.lock().await;
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = RecordingProtocol::text("ok");
    let server = make_server(
        data_dir.path(),
        vec![chat(None).into()],
        protocol.clone(),
        allow_all(),
        vec![plain_tool("read"), plain_tool("search")],
    );
    let session = create(&server, "chat").await;
    assert_eq!(
        session.configuration().unwrap()["values"],
        json!({}),
        "无声明即空视图"
    );
    assert_eq!(
        session.submit("plain", "question").unwrap().wait().await,
        json!({"status": "completed", "output": "ok"})
    );

    let records = stored_records(data_dir.path(), session.session_id(), "chat");
    let admitted = input(&records, "plain");
    assert!(
        admitted.get("selection").is_none(),
        "空解析结果不写 selection: {admitted}"
    );
    assert_eq!(admitted["status"], "accepted");
    assert_eq!(admitted["requestId"], "plain");
    // 未写选择仍按 channel 绑定派发。
    assert_eq!(protocol.payload(0)["model"], "text");
    server.close().await;
}

/// 后续轮次沿用本输入接纳时的选择:工具执行里的 configure 只影响之后的新输入。
#[tokio::test]
async fn a_later_round_keeps_the_admitted_selection() {
    let _serial = SERIAL.lock().await;
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = RecordingProtocol::scripted(vec![
        json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
            {"id": "c1", "name": "read", "arguments": "{}"}
        ]}),
        json!({"type": "result", "text": "done", "stop": "stop"}),
    ]);
    let reconfigure = Reconfigure::default();
    let server = make_server(
        data_dir.path(),
        vec![declared_chat().into()],
        protocol.clone(),
        allow_all(),
        vec![
            reconfiguring_tool("read", reconfigure.clone()),
            reconfiguring_tool("search", reconfigure.clone()),
        ],
    );
    let session = create(&server, "chat").await;
    let branch = branch_of(&session);
    let defaults = session.configuration().unwrap()["values"].clone();
    reconfigure.arm(&session, &branch);

    let first = session.submit("old", "question").unwrap();
    assert_eq!(
        first.wait().await,
        json!({"status": "completed", "output": "done"})
    );
    let requests = protocol.requests();
    assert_eq!(requests.len(), 2, "工具批之后的第二轮仍是本输入");
    for request in &requests {
        let payload = &request["payload"];
        assert_eq!(payload["model"], "text");
        assert_eq!(payload["maxOutputTokens"], 128);
        let names = tool_names(payload);
        assert!(names.contains(&"search".to_owned()));
        assert!(
            !payload["messages"][0]["content"]
                .as_str()
                .unwrap()
                .contains("PRIVATE_REVIEW")
        );
    }
    let records = stored_records(data_dir.path(), session.session_id(), "chat");
    let kept = input(&records, "old")["selection"].clone();
    assert_eq!(kept, defaults);
    assert!(request_for(&records, "prov/text").get("sources").is_none());

    let second = session.submit("after", "next").unwrap();
    assert_eq!(
        second.wait().await,
        json!({"status": "completed", "output": "done"})
    );
    let payload = protocol.payload(2);
    assert_eq!(payload["model"], "other");
    assert_eq!(payload["maxOutputTokens"], 32);
    let again = stored_records(data_dir.path(), session.session_id(), "chat");
    assert_eq!(input(&again, "old")["selection"], kept);
    assert_eq!(
        input(&again, "after")["selection"]["conversations"]["main"]["model"],
        "prov/other"
    );
    server.close().await;
}

/// 冷开按输入自己的选择恢复;恢复后新输入才用新层。
#[tokio::test]
async fn a_cold_reopen_keeps_the_admitted_selection() {
    let _serial = SERIAL.lock().await;
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = HoldThenAnswer::new("fresh");
    let server = make_server(
        data_dir.path(),
        vec![declared_chat().into()],
        Arc::new(protocol.clone()),
        allow_all(),
        vec![plain_tool("read"), plain_tool("search")],
    );
    let session = create(&server, "chat").await;
    let session_id = session.session_id().to_owned();
    let branch = branch_of(&session);
    let defaults = session.configuration().unwrap()["values"].clone();
    session.submit("running", "first").unwrap();
    protocol.wait_started().await;
    session.submit("queued", "second").unwrap();
    {
        let records = stored_records(data_dir.path(), &session_id, "chat");
        assert_eq!(input(&records, "queued")["status"], "queued");
        assert_eq!(input(&records, "running")["selection"], defaults);
        assert_eq!(input(&records, "queued")["selection"], defaults);
    }
    let deadline = input(
        &stored_records(data_dir.path(), &session_id, "chat"),
        "queued",
    )["deadlineAt"]
        .clone();
    session.configure(&selection(), Some(&branch)).unwrap();
    server.close().await;
    assert!(protocol.cancelled(), "关闭丢弃挂起的模型流");

    let reopened = RecordingProtocol::text("fresh");
    let server = make_server(
        data_dir.path(),
        vec![declared_chat().into()],
        reopened.clone(),
        allow_all(),
        vec![plain_tool("read"), plain_tool("search")],
    );
    let restored = server
        .open_session("chat", &session_id, principal())
        .await
        .unwrap();
    let records = stored_records(data_dir.path(), &session_id, "chat");
    assert_eq!(input(&records, "running")["selection"], defaults);
    assert_eq!(input(&records, "queued")["selection"], defaults);
    assert_eq!(input(&records, "queued")["deadlineAt"], deadline);
    assert_eq!(
        restored.configuration().unwrap()["values"]["conversations"]["main"]["model"],
        "prov/other"
    );
    assert_eq!(reopened.calls(), 0, "恢复不派发");
    assert!(restored.recover().unwrap());
    assert_eq!(
        restored.submit("running", "first").unwrap().wait().await,
        json!({"status": "failed", "code": "result-unknown"})
    );
    assert_eq!(
        restored.submit("queued", "second").unwrap().wait().await,
        json!({"status": "discarded", "code": "result-unknown"})
    );
    assert_eq!(reopened.calls(), 0, "恢复与幂等回执都不派发");
    let after = restored.submit("after", "third").unwrap();
    assert_eq!(
        after.wait().await,
        json!({"status": "completed", "output": "fresh"})
    );
    assert_eq!(reopened.payload(0)["model"], "other");
    assert_eq!(reopened.payload(0)["maxOutputTokens"], 32);
    let records = stored_records(data_dir.path(), &session_id, "chat");
    assert_eq!(input(&records, "running")["selection"], defaults);
    assert_eq!(
        input(&records, "after")["selection"]["conversations"]["main"]["model"],
        "prov/other"
    );
    server.close().await;
}

/// rewind 新分支继承截点 head 的层;旧输入保留各自选择。
#[tokio::test]
async fn a_rewind_inherits_the_cut_point_layer() {
    let _serial = SERIAL.lock().await;
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = RecordingProtocol::text("ok");
    let server = make_server(
        data_dir.path(),
        vec![declared_chat().into()],
        protocol.clone(),
        allow_all(),
        vec![plain_tool("read"), plain_tool("search")],
    );
    let session = create(&server, "chat").await;
    let branch = branch_of(&session);
    session.configure(&selection(), Some(&branch)).unwrap();
    let old = session.submit("old", "question").unwrap();
    assert_eq!(
        old.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    let point = session.safe_points(None, None, None).unwrap()["items"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .clone();
    let kept = input(
        &stored_records(data_dir.path(), session.session_id(), "chat"),
        "old",
    )["selection"]
        .clone();
    assert_eq!(kept["conversations"]["main"]["model"], "prov/other");

    session
        .configure(&json!({"limits": {"timeoutMs": 1500}}), Some(&branch))
        .unwrap();
    assert_eq!(
        session.configuration().unwrap()["values"]["conversations"]["main"]["model"],
        "prov/text"
    );
    let current = session.view().unwrap()["branch"].clone();
    let receipt = session
        .rewind(
            "fork-cut",
            point["pointId"].as_str().unwrap(),
            current["branchId"].as_str().unwrap(),
            current["head"].as_str().unwrap(),
        )
        .unwrap();
    let view = session.configuration().unwrap();
    assert_eq!(view["branchId"], receipt["branch"]["branchId"]);
    assert_ne!(view["branchId"], json!(branch));
    assert_eq!(
        view["values"]["conversations"]["main"]["model"],
        "prov/other"
    );
    assert_eq!(
        view["values"]["conversations"]["main"]["maxOutputTokens"],
        32
    );
    assert_eq!(
        view["values"]["knowledge"],
        json!(["software-engineer/archtecture"])
    );
    let next = session
        .submit_on_branch("next", "again", view["branchId"].as_str().unwrap())
        .unwrap();
    assert_eq!(
        next.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    assert_eq!(protocol.payload(1)["model"], "other");
    assert_eq!(protocol.payload(1)["maxOutputTokens"], 32);
    assert!(!tool_names(&protocol.payload(1)).contains(&"search".to_owned()));
    let records = stored_records(data_dir.path(), session.session_id(), "chat");
    assert_eq!(input(&records, "old")["selection"], kept);
    assert_eq!(
        input(&records, "next")["selection"]["conversations"]["main"]["model"],
        "prov/other"
    );
    server.close().await;
}

/// `{}` 清空显式层只影响其后接纳的输入。
#[tokio::test]
async fn clearing_the_layer_affects_only_later_inputs() {
    let _serial = SERIAL.lock().await;
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = RecordingProtocol::text("ok");
    let server = make_server(
        data_dir.path(),
        vec![declared_chat().into()],
        protocol.clone(),
        allow_all(),
        vec![plain_tool("read"), plain_tool("search")],
    );
    let session = create(&server, "chat").await;
    let branch = branch_of(&session);
    let defaults = session.configuration().unwrap()["values"].clone();
    session.configure(&selection(), Some(&branch)).unwrap();
    let chosen = session.submit("chosen", "question").unwrap();
    assert_eq!(
        chosen.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    let kept = input(
        &stored_records(data_dir.path(), session.session_id(), "chat"),
        "chosen",
    )["selection"]
        .clone();
    session.configure(&json!({}), Some(&branch)).unwrap();
    let cleared = session.submit("cleared", "next").unwrap();
    assert_eq!(
        cleared.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    let records = stored_records(data_dir.path(), session.session_id(), "chat");
    assert_eq!(input(&records, "chosen")["selection"], kept);
    assert_eq!(input(&records, "cleared")["selection"], defaults);
    assert_eq!(protocol.payload(1)["model"], "text");
    assert_eq!(protocol.payload(1)["maxOutputTokens"], 128);
    assert!(tool_names(&protocol.payload(1)).contains(&"search".to_owned()));
    server.close().await;
}

/// 选择与输入、turn 同批提交:同一 JSONL 行里就能看到这份副本。
#[tokio::test]
async fn the_selection_is_committed_with_the_admission_batch() {
    let _serial = SERIAL.lock().await;
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = RecordingProtocol::text("ok");
    let server = make_server(
        data_dir.path(),
        vec![declared_chat().into()],
        protocol.clone(),
        allow_all(),
        vec![plain_tool("read"), plain_tool("search")],
    );
    let session = create(&server, "chat").await;
    let branch = branch_of(&session);
    let chosen = session.configure(&selection(), Some(&branch)).unwrap()["values"].clone();
    let committed = journal_lines(data_dir.path(), session.session_id(), "chat").len();
    let submission = session.submit("new", "question").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    let lines = journal_lines(data_dir.path(), session.session_id(), "chat");
    let admission = lines[committed]["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["id"] == "input:new")
        .expect("接纳批包含输入");
    assert_eq!(admission["value"]["selection"], chosen);
    assert_eq!(
        admission["value"]["selection"]["knowledge"],
        json!(["software-engineer/archtecture"])
    );
    assert!(
        lines[committed]["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|change| change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("turn:"))),
        "接纳批同时创建 turn"
    );
    assert_eq!(protocol.calls(), 1);
    server.close().await;
}

/// `interrupt_and_send` 的新输入同样在自己的位置取选择。
#[tokio::test]
async fn an_interrupt_admits_its_selection_in_the_same_batch() {
    let _serial = SERIAL.lock().await;
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = HoldThenAnswer::new("replacement");
    let server = make_server(
        data_dir.path(),
        vec![declared_chat().into()],
        Arc::new(protocol.clone()),
        allow_all(),
        vec![plain_tool("read"), plain_tool("search")],
    );
    let session = create(&server, "chat").await;
    let branch = branch_of(&session);
    session.submit("running", "first").unwrap();
    protocol.wait_started().await;
    let chosen = session.configure(&selection(), Some(&branch)).unwrap()["values"].clone();
    let next = session
        .interrupt_and_send("replacement", "second", CancelOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(
        next.wait().await,
        json!({"status": "completed", "output": "replacement"})
    );
    let records = stored_records(data_dir.path(), session.session_id(), "chat");
    assert_eq!(input(&records, "replacement")["selection"], chosen);
    assert_eq!(protocol.calls(), 2, "被停的轮不重跑,新输入各一次");
    let payload = protocol.payload(1);
    assert_eq!(payload["model"], "other");
    assert_eq!(payload["maxOutputTokens"], 32);
    server.close().await;
}

// ---- workflow:continuation 是新输入,按自己的选择派发 ----

fn workflow_configuration() -> Value {
    json!({
        "conversations": {"probe": {
            "model": ["prov/text", "prov/other"],
            "maxOutputTokens": {"min": 1, "max": 128},
        }},
        "knowledge": {
            "directory": skill_root(),
            "ids": ["software-engineer/archtecture"],
        },
    })
}

fn probe_advance() -> Advance {
    Arc::new(move |workflow: Value, context: WorkflowContext| {
        Box::pin(async move {
            // 每个输入自己的稳定 key:continuation 的 scope 让它不命中截点缓存。
            let key = match workflow["scope"].as_str() {
                Some(scope) => format!("answer-{scope}"),
                None => "answer-seed".to_owned(),
            };
            let text = context.request(&key, "probe", None).await?;
            context.finish(json!(text))
        })
    })
}

fn probe_configuration() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe.".into(),
        max_output_tokens: Some(128),
        tools: Some(Vec::new()),
        deferred_tools: None,
        end: Some(json!({"type": "object"})),
    }
}

fn workflow_channel() -> WorkflowChannel {
    let initial: Initial = Arc::new(|content: &str| Ok(json!({"content": content})));
    WorkflowChannel {
        recall: None,
        knowledge: Default::default(),
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![probe_configuration()],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        initial,
        progress: None,
        advance: probe_advance(),
        read_output: None,
        delegation: None,
        configuration: Some(workflow_configuration()),
        configuration_declaration: Default::default(),
        timeout_ms: None,
    }
}

fn loop_channel() -> LoopChannel {
    let initial: Initial = Arc::new(|_| Ok(json!({})));
    LoopChannel {
        recall: None,
        knowledge: Default::default(),
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 60_000,
        configurations: vec![probe_configuration()],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        initial,
        progress: None,
        advance: probe_advance(),
        read_output: None,
        delegation: None,
        configuration: Some(workflow_configuration()),
        configuration_declaration: Default::default(),
    }
}

#[tokio::test]
async fn a_continuation_dispatches_its_own_selection() {
    let _serial = SERIAL.lock().await;
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = RecordingProtocol::text("ok");
    let channel = define_workflow_channel(workflow_channel()).unwrap();
    let server = make_server(
        data_dir.path(),
        vec![channel.into()],
        protocol.clone(),
        allow_all(),
        Vec::new(),
    );
    let session = create(&server, "flow").await;
    let branch = branch_of(&session);
    let defaults = session.configuration().unwrap()["values"].clone();
    let chosen = session
        .configure(
            &json!({
                "conversations": {"probe": {"model": "prov/other", "maxOutputTokens": 32}},
                "knowledge": ["software-engineer/archtecture"],
            }),
            Some(&branch),
        )
        .unwrap()["values"]
        .clone();
    let first = session.submit("seed", "seed-content").unwrap();
    assert_eq!(
        first.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    let point = session.safe_points(None, None, None).unwrap()["items"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .clone();
    // 截点之后换一层:rewind 新分支继承的是截点 head 的那一层。
    session
        .configure(
            &json!({"conversations": {"probe": {"model": "prov/text"}}}),
            Some(&branch),
        )
        .unwrap();
    assert_eq!(
        session.configuration().unwrap()["values"]["conversations"]["probe"]["model"],
        "prov/text"
    );
    let current = session.view().unwrap()["branch"].clone();
    let receipt = session
        .rewind(
            "fork",
            point["pointId"].as_str().unwrap(),
            current["branchId"].as_str().unwrap(),
            current["head"].as_str().unwrap(),
        )
        .unwrap();
    let fork = receipt["branch"]["branchId"].as_str().unwrap().to_owned();
    assert_eq!(session.configuration().unwrap()["values"], chosen);
    let continuation = session.continue_workflow("cont", &fork).unwrap();
    assert_eq!(
        continuation.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    let payload = protocol.payload(1);
    assert_eq!(payload["model"], "other");
    assert_eq!(payload["maxOutputTokens"], 32);
    // 命名配置的选择器不重建系统前缀:它仍取该配置的声明指令。
    let system = payload["messages"][0]["content"].as_str().unwrap();
    assert!(system.contains("Probe."));
    assert!(!system.contains("PRIVATE_REVIEW"));
    let records = stored_records(data_dir.path(), session.session_id(), "flow");
    assert_eq!(input(&records, "cont")["selection"], chosen);
    assert_eq!(input(&records, "seed")["selection"], chosen);
    assert_ne!(input(&records, "cont")["selection"], defaults);
    let frozen = records
        .values()
        .filter(|record| record["purpose"] == "answer")
        .find(|record| record["model"] == "prov/other")
        .cloned()
        .expect("continuation 请求已冻结");
    assert_eq!(
        frozen["sources"],
        json!(["skill:software-engineer/archtecture"])
    );
    server.close().await;
}

/// `generate` 选择器同样按输入副本取模型、额度、预设前缀与来源。
#[tokio::test]
async fn a_generation_input_dispatches_its_selection() {
    let _serial = SERIAL.lock().await;
    let data_dir = tempfile::tempdir().unwrap();
    let protocol = RecordingProtocol::text("ok");
    let channel = define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer.".into(),
        max_output_tokens: Some(128),
        timeout_ms: Some(30_000),
        read_output: None,
        configuration: Some(json!({
            "conversations": {"generate": {
                "instructions": {"review": {"value": "PRIVATE_GEN"}},
                "model": ["prov/text", "prov/other"],
                "maxOutputTokens": {"min": 1, "max": 128},
            }},
            "limits": {"timeoutMs": {"min": 1000, "max": 30000}},
            "knowledge": {
                "directory": skill_root(),
                "ids": ["software-engineer/archtecture"],
            },
        })),
        ..Default::default()
    })
    .unwrap();
    let server = make_server(
        data_dir.path(),
        vec![channel.into()],
        protocol.clone(),
        allow_all(),
        Vec::new(),
    );
    let session = create(&server, "gen").await;
    let chosen = session
        .configure(
            &json!({
                "conversations": {"generate": {
                    "instructions": "review",
                    "model": "prov/other",
                    "maxOutputTokens": 32,
                }},
                "limits": {"timeoutMs": 2000},
                "knowledge": ["software-engineer/archtecture"],
            }),
            None,
        )
        .unwrap()["values"]
        .clone();
    let submission = session.submit("once", "question").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    let payload = protocol.payload(0);
    assert_eq!(payload["model"], "other");
    assert_eq!(payload["maxOutputTokens"], 32);
    let system = payload["messages"][0]["content"].as_str().unwrap();
    assert!(system.contains("PRIVATE_GEN"));
    assert!(!system.contains("Answer."));
    let records = stored_records(data_dir.path(), session.session_id(), "gen");
    let admitted = input(&records, "once");
    assert_eq!(admitted["selection"], chosen);
    let span = millis_span(&admitted["acceptedAt"], &admitted["deadlineAt"]);
    assert!(
        (2000..=2100).contains(&span),
        "选中 timeoutMs 覆盖本批期限,实际 {span}ms"
    );
    let frozen = request_for(&records, "prov/other");
    assert_eq!(
        frozen["sources"],
        json!(["skill:software-engineer/archtecture"])
    );
    server.close().await;
}

/// loop 的后续定时轮是新输入:取它自己的接纳时刻选择,不回到首轮。
#[tokio::test]
async fn a_scheduled_round_takes_the_selection_of_its_own_admission() {
    let _serial = SERIAL.lock().await;
    const START_MS: i64 = 1_767_261_600_000;
    type Wake = Box<dyn FnOnce() + Send>;
    struct Restore;
    impl Drop for Restore {
        fn drop(&mut self) {
            use_clock(Arc::new(Clock::system()));
        }
    }
    let instant = Arc::new(AtomicI64::new(START_MS));
    let wakes: Arc<Mutex<Vec<Wake>>> = Arc::new(Mutex::new(Vec::new()));
    let now = Arc::clone(&instant);
    let timers = Arc::clone(&wakes);
    use_clock(Arc::new(Clock::new(
        move || now.load(Ordering::SeqCst),
        move |_delay, wake| {
            timers.lock().unwrap().push(wake);
            Box::new(|| {}) as Box<dyn Fn() + Send + Sync>
        },
    )));
    let _restore = Restore;

    let data_dir = tempfile::tempdir().unwrap();
    let protocol = RecordingProtocol::text("ok");
    let channel = define_loop_channel(loop_channel()).unwrap();
    let server = make_server(
        data_dir.path(),
        vec![channel.into()],
        protocol.clone(),
        allow_all(),
        Vec::new(),
    );
    let session = create(&server, "tick").await;
    let defaults = session.configuration().unwrap()["values"].clone();
    let first = session.submit("seed", "seed-content").unwrap();
    assert_eq!(
        first.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    session.when_idle().await.unwrap();
    let chosen = session
        .configure(
            &json!({
                "conversations": {"probe": {"model": "prov/other", "maxOutputTokens": 32}},
                "knowledge": ["software-engineer/archtecture"],
            }),
            None,
        )
        .unwrap()["values"]
        .clone();
    instant.fetch_add(60_000, Ordering::SeqCst);
    wakes.lock().unwrap().pop().unwrap()();
    let round_id = format!("loop-{}", instant.load(Ordering::SeqCst));
    let round = session.submit(&round_id, "ignored").unwrap();
    assert_eq!(
        round.wait().await,
        json!({"status": "completed", "output": "ok"})
    );
    session.when_idle().await.unwrap();
    assert_eq!(protocol.payload(1)["model"], "other");
    assert_eq!(protocol.payload(1)["maxOutputTokens"], 32);
    let records = stored_records(data_dir.path(), session.session_id(), "tick");
    assert_eq!(input(&records, "seed")["selection"], defaults);
    assert_eq!(input(&records, &round_id)["selection"], chosen);
    let frozen = records
        .values()
        .filter(|record| record["purpose"] == "answer")
        .find(|record| record["model"] == "prov/other")
        .cloned()
        .expect("该轮请求已冻结");
    assert_eq!(
        frozen["sources"],
        json!(["skill:software-engineer/archtecture"])
    );
    server.close().await;
}
