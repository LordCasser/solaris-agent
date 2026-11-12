//! interactive channel 端到端测试:历史、followUp 队列、消息分页与停止级联。
//!
//! 十二场景:十一场景对齐 `python/tests/test_interactive.py`,另加一个
//! "重启后已提交轮次不重跑、下一轮沿用历史"场景(对齐
//! `typescript/test/interactive.test.ts`)。本文件自带替身与临时目录,与其他
//! 集成测试二进制互不共享代码。语言差异:`submit` 立即返回句柄,`cancel`/
//! `close` 为 async,`recover` 需要 `Arc<Session>`。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, CancelOptions, Channel, Decision, Error, InteractiveChannel,
    ModelStream, Protocol, ServerOptions, Session, Submission, define_generation_channel,
    define_interactive_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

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

fn allow_all() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

fn secret() -> solaris_agent::ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
}

/// 立即产出结果并计数的协议替身;`texts` 按调用次序出文。
struct FakeProtocol {
    calls: AtomicUsize,
    requests: Mutex<Vec<Value>>,
    texts: Mutex<Vec<String>>,
    text: String,
    error: Option<Error>,
}

impl FakeProtocol {
    fn new(text: &str) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            texts: Mutex::new(Vec::new()),
            text: text.into(),
            error: None,
        }
    }

    fn scripted(texts: &[&str]) -> Self {
        let protocol = Self::new("answer");
        *protocol.texts.lock().unwrap() = texts.iter().map(|text| (*text).to_owned()).collect();
        protocol
    }

    fn failing(code: &str) -> Self {
        Self {
            error: Some(Error::model(code, false)),
            ..Self::new("answer")
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }

    fn payload(&self, index: usize) -> Vec<Value> {
        self.requests()[index]["payload"]["messages"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }
}

#[async_trait]
impl Protocol for FakeProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        if let Some(error) = self.error.clone() {
            return Err(error);
        }
        let text = {
            let mut texts = self.texts.lock().unwrap();
            if texts.is_empty() {
                self.text.clone()
            } else {
                texts.remove(0)
            }
        };
        Ok(Box::pin(futures_util::stream::once(async move {
            Ok(json!({"type": "result", "text": text, "stop": "stop"}))
        })))
    }
}

/// 一次性闩锁:释放后一直保持释放,与 Python 的 `asyncio.Event` 一致。
#[derive(Default)]
struct Latch {
    open: std::sync::atomic::AtomicBool,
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

/// 两个闩锁的共享句柄:开始通知与释放许可。
struct Gate {
    started: Latch,
    release: Latch,
}

/// 挂起每次调用直到测试释放的协议替身:用来观察 queued 与取消级联。
///
/// 正文在释放之后才按次序取出,所以被取消的调用不消耗后续的正文。
struct GatedProtocol {
    calls: AtomicUsize,
    requests: Mutex<Vec<Value>>,
    texts: Arc<Mutex<Vec<String>>>,
    gate: Arc<Gate>,
}

impl GatedProtocol {
    fn new(texts: &[&str]) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            texts: Arc::new(Mutex::new(
                texts.iter().map(|text| (*text).to_owned()).collect(),
            )),
            gate: Arc::new(Gate {
                started: Latch::default(),
                release: Latch::default(),
            }),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }

    fn release(&self) {
        self.gate.release.open();
    }

    async fn wait_started(&self) {
        tokio::time::timeout(Duration::from_secs(1), self.gate.started.wait())
            .await
            .unwrap();
    }

    /// 释放之后才取正文:被取消的调用不消耗后续的正文。
    fn next_text(texts: &Mutex<Vec<String>>) -> String {
        let mut texts = texts.lock().unwrap();
        if texts.is_empty() {
            "gate".to_owned()
        } else {
            texts.remove(0)
        }
    }
}

#[async_trait]
impl Protocol for GatedProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        let gate = Arc::clone(&self.gate);
        let texts = Arc::clone(&self.texts);
        Ok(Box::pin(futures_util::stream::once(async move {
            gate.started.open();
            gate.release.wait().await;
            let text = GatedProtocol::next_text(&texts);
            Ok(json!({"type": "result", "text": text, "stop": "stop"}))
        })))
    }
}

/// 一次性数据目录,drop 时删除。
struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-interactive-{}", Uuid::new_v4()));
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

fn chat_channel(max_queued_inputs: Option<u64>) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        max_queued_inputs,
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn generation_channel() -> Channel {
    define_generation_channel(solaris_agent::GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn server_with(
    data_dir: &Path,
    protocol: Arc<dyn Protocol>,
    channels: Vec<Channel>,
    authorize: Authorize,
) -> AgentServer {
    let options = ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels,
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    };
    AgentServer::create(options).unwrap()
}

fn interactive_server(data_dir: &Path, protocol: Arc<dyn Protocol>) -> AgentServer {
    server_with(data_dir, protocol, vec![chat_channel(None)], allow_all())
}

fn interactive_server_with(
    data_dir: &Path,
    protocol: Arc<dyn Protocol>,
    max_queued_inputs: u64,
    authorize: Authorize,
) -> AgentServer {
    server_with(
        data_dir,
        protocol,
        vec![chat_channel(Some(max_queued_inputs))],
        authorize,
    )
}

async fn create(server: &AgentServer) -> Arc<Session> {
    server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

async fn reopen(server: &AgentServer, session_id: &str) -> Arc<Session> {
    server
        .create_session("chat", session_id, principal(), None)
        .await
        .unwrap()
}

async fn submit(session: &Arc<Session>, request_id: &str, content: &str) -> Arc<Submission> {
    session.submit(request_id, content).unwrap()
}

/// 读回 JSONL 日志里的全部变更,按写入顺序。
fn changes(data_dir: &Path, session: &Session) -> Vec<Value> {
    let path = data_dir
        .join("chat")
        .join(format!("{}.jsonl", session.session_id()));
    assert!(path.exists(), "journal missing at {}", path.display());
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .flat_map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            row["changes"].as_array().cloned().unwrap_or_default()
        })
        .collect()
}

fn values(changes: &[Value], id: &str) -> Vec<Value> {
    changes
        .iter()
        .filter(|change| change["id"] == id)
        .map(|change| change["value"].clone())
        .collect()
}

fn statuses(changes: &[Value], id: &str) -> Vec<String> {
    values(changes, id)
        .iter()
        .map(|value| value["status"].as_str().unwrap_or_default().to_owned())
        .collect()
}

/// 读回 JSONL 日志的每个提交批次(每行的变更列表,按写入顺序)。
fn batches(data_dir: &Path, session: &Session) -> Vec<Vec<Value>> {
    let path = data_dir
        .join("chat")
        .join(format!("{}.jsonl", session.session_id()));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            row["changes"].as_array().cloned().unwrap_or_default()
        })
        .collect()
}

fn turns(changes: &[Value], request_id: &str) -> Vec<Value> {
    changes
        .iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("turn:")
        })
        .map(|change| change["value"].clone())
        .filter(|value| value["requestId"] == request_id)
        .collect()
}

fn contents(page: &Value) -> Vec<String> {
    page["messages"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|message| message["content"].as_str().unwrap_or_default().to_owned())
        .collect()
}

fn indices(page: &Value) -> Vec<u64> {
    page["messages"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(|message| message["index"].as_u64().unwrap())
        .collect()
}

fn roles(payload: &[Value]) -> Vec<String> {
    payload
        .iter()
        .map(|message| message["role"].as_str().unwrap_or_default().to_owned())
        .collect()
}

fn texts(payload: &[Value]) -> Vec<String> {
    payload
        .iter()
        .map(|message| message["content"].as_str().unwrap_or_default().to_owned())
        .collect()
}

#[tokio::test]
async fn two_rounds_keep_history_in_the_request_payload() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(FakeProtocol::scripted(&["reply-1", "reply-2"]));
    let server = interactive_server(data_dir.path(), protocol.clone());
    let session = create(&server).await;

    let first = submit(&session, "r1", "question-1").await;
    assert_eq!(
        first.wait().await,
        json!({"status": "completed", "output": "reply-1"})
    );
    let second = submit(&session, "r2", "question-2").await;
    assert_eq!(
        second.wait().await,
        json!({"status": "completed", "output": "reply-2"})
    );
    assert_eq!(protocol.calls(), 2);

    let payload = protocol.payload(1);
    assert_eq!(roles(&payload), ["system", "user", "assistant", "user"]);
    assert_eq!(
        &texts(&payload)[1..],
        ["question-1", "reply-1", "question-2"]
    );
    assert_eq!(
        payload
            .iter()
            .filter(|message| message["content"]
                .as_str()
                .unwrap()
                .contains("Chat briefly."))
            .count(),
        1
    );

    let view = session.view().unwrap();
    assert_eq!(
        (view["kind"].as_str(), view["status"].as_str()),
        (Some("interactive"), Some("completed"))
    );
    server.close().await;
}

#[tokio::test]
async fn creation_writes_the_conversation_prefix_in_the_first_batch() {
    let data_dir = TempDir::new();
    let server = interactive_server(data_dir.path(), Arc::new(FakeProtocol::new("answer")));
    let session = create(&server).await;

    let path = data_dir
        .path()
        .join("chat")
        .join(format!("{}.jsonl", session.session_id()));
    let rows: Vec<Value> = std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(rows.len(), 1, "首建只有一个批次");
    assert_eq!(rows[0]["seq"], 1);
    let ids: Vec<&str> = rows[0]["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|change| change["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids[0], "session");
    assert_eq!(
        ids.iter().filter(|id| id.starts_with("message:")).count(),
        1
    );
    let prefix = &rows[0]["changes"][2]["value"];
    assert_eq!(
        (prefix["index"].as_u64(), prefix["role"].as_str()),
        (Some(0), Some("system"))
    );
    assert!(
        prefix["content"]
            .as_str()
            .unwrap()
            .contains("<baseline_conduct>")
    );
    server.close().await;
}

#[tokio::test]
async fn followup_queues_and_runs_in_fifo_order() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(GatedProtocol::new(&["reply-1", "reply-2"]));
    let server = interactive_server(data_dir.path(), protocol.clone());
    let session = create(&server).await;

    let first = submit(&session, "r1", "question-1").await;
    protocol.wait_started().await;
    let second = submit(&session, "r2", "question-2").await;

    assert_eq!(
        statuses(&changes(data_dir.path(), &session), "input:r2"),
        ["queued"]
    );
    assert_eq!(protocol.calls(), 1, "忙时不启动第二条");

    protocol.release();
    assert_eq!(
        first.wait().await,
        json!({"status": "completed", "output": "reply-1"})
    );
    assert_eq!(
        second.wait().await,
        json!({"status": "completed", "output": "reply-2"})
    );

    let changes = changes(data_dir.path(), &session);
    // 终态唯一在 turn:输入只留投递态,queued→accepted。
    assert_eq!(statuses(&changes, "input:r2"), ["queued", "accepted"]);
    let ended = turns(&changes, "r1").last().unwrap()["endedAt"]
        .as_str()
        .unwrap()
        .to_owned();
    let started = turns(&changes, "r2").last().unwrap()["startedAt"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(ended <= started, "前一 turn 收尾后才开始队首");

    let page = session.messages(Default::default()).unwrap();
    assert_eq!(
        contents(&page),
        ["question-1", "reply-1", "question-2", "reply-2"]
    );
    assert_eq!(
        roles(
            &protocol.requests()[1]["payload"]["messages"]
                .as_array()
                .unwrap()
        ),
        ["system", "user", "assistant", "user"]
    );
    server.close().await;
}

/// D2-1:排队是投递状态,只有纳入才开 turn;丢弃未纳入的输入不产生 turn。
#[tokio::test]
async fn a_queued_input_has_no_turn_and_discarding_it_creates_none() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(GatedProtocol::new(&["hold"]));
    let server = interactive_server(data_dir.path(), protocol.clone());
    let session = create(&server).await;

    let first = submit(&session, "r1", "question-1").await;
    protocol.wait_started().await;
    let second = submit(&session, "r2", "question-2").await;
    let queued = values(&changes(data_dir.path(), &session), "input:r2")
        .pop()
        .unwrap();
    assert_eq!(queued["status"], "queued");
    assert!(queued.get("turnId").is_none(), "排队投递没有 turnId");
    assert!(turns(&changes(data_dir.path(), &session), "r2").is_empty());
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(first.wait().await, json!({"status": "cancelled"}));
    assert_eq!(
        second.wait().await,
        json!({"status": "discarded", "code": "cancelled"})
    );
    let changes = changes(data_dir.path(), &session);
    assert_eq!(
        values(&changes, "input:r2").last().unwrap()["status"],
        "discarded"
    );
    assert!(
        turns(&changes, "r2").is_empty(),
        "丢弃未纳入的输入不产生 turn"
    );
    server.close().await;
}

/// D2-2:turn、输入绑定与它的用户消息在同一批纳入时创建。
#[tokio::test]
async fn the_start_batch_creates_the_turn_and_binds_its_input() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(GatedProtocol::new(&["reply-1", "reply-2"]));
    let server = interactive_server(data_dir.path(), protocol.clone());
    let session = create(&server).await;

    let first = submit(&session, "r1", "question-1").await;
    protocol.wait_started().await;
    let second = submit(&session, "r2", "question-2").await;
    protocol.release();
    assert_eq!(
        first.wait().await,
        json!({"status": "completed", "output": "reply-1"})
    );
    assert_eq!(
        second.wait().await,
        json!({"status": "completed", "output": "reply-2"})
    );

    let start = batches(data_dir.path(), &session)
        .into_iter()
        .find(|batch| {
            batch
                .iter()
                .any(|change| change["id"] == "input:r2" && change["value"]["status"] == "accepted")
        })
        .expect("input:r2 的启动批应存在");
    let turn = start
        .iter()
        .find(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("turn:")
        })
        .unwrap()["value"]
        .clone();
    let bound = start
        .iter()
        .find(|change| change["id"] == "input:r2")
        .unwrap()["value"]
        .clone();
    let message = start
        .iter()
        .find(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("message:")
        })
        .unwrap()["value"]
        .clone();
    assert_eq!(turn["status"], "running");
    assert_eq!(bound["turnId"], turn["turnId"], "启动批同批绑定输入");
    assert_eq!(
        (
            message["role"].clone(),
            message["turnId"].clone(),
            message["content"].clone()
        ),
        (json!("user"), turn["turnId"].clone(), json!("question-2"))
    );
    server.close().await;
}

/// D2-3:终态唯一在 turn——input 不写终态状态,也不写 output/code。
#[tokio::test]
async fn the_turn_owns_the_terminal_and_the_input_only_delivers() {
    let data_dir = TempDir::new();
    let server = interactive_server(data_dir.path(), Arc::new(FakeProtocol::new("answer-1")));
    let session = create(&server).await;
    assert_eq!(
        submit(&session, "r1", "question-1").await.wait().await,
        json!({"status": "completed", "output": "answer-1"})
    );
    let completed_changes = changes(data_dir.path(), &session);
    assert_eq!(statuses(&completed_changes, "input:r1"), ["accepted"]);
    let delivered = values(&completed_changes, "input:r1").pop().unwrap();
    assert!(
        delivered.get("output").is_none() && delivered.get("code").is_none(),
        "结果不复制到输入"
    );
    // 物理 turn 只省可复原的 output;同批 assistant 与它共享本次实际引用。
    let completion = batches(data_dir.path(), &session)
        .into_iter()
        .find(|batch| {
            batch.iter().any(|change| {
                change["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("turn:"))
                    && change["value"]["status"] == "completed"
                    && change["value"].get("responseRef").is_some()
            })
        })
        .expect("完成批应携带私有引用");
    let turn = completion
        .iter()
        .find(|change| {
            change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("turn:"))
        })
        .unwrap();
    let reference = turn["value"]["responseRef"].as_str().unwrap().to_owned();
    assert_eq!(turn["value"]["status"].as_str(), Some("completed"));
    assert!(
        turn["value"].get("output").is_none(),
        "物理 turn 只省略可复原的 output"
    );
    let assistant = completion
        .iter()
        .find(|change| change["value"]["role"] == "assistant")
        .expect("assistant 消息与原终态同批");
    assert_eq!(assistant["value"]["responseRef"], json!(reference));
    assert_eq!(assistant["value"]["turnId"], turn["value"]["turnId"]);
    assert!(
        assistant["value"].get("content").is_none() && assistant["value"].get("blocks").is_none(),
        "物理消息只省略可复原的正文"
    );

    // 引用精确指向本次实际派发的 request 与其 succeeded attempt。
    let request = completed_changes
        .iter()
        .filter(|change| change["id"] == json!(format!("request:{reference}")))
        .next_back()
        .expect("turn 引用实际 request");
    assert_eq!(request["value"]["result"]["stop"].as_str(), Some("stop"));
    assert_eq!(
        request["value"]["result"]["blocks"],
        json!([{"type": "text", "text": "answer-1"}])
    );
    assert!(
        request["value"]["result"].get("text").is_none(),
        "物理 result 只保存可由 blocks 复原的正文"
    );
    let attempt = completed_changes
        .iter()
        .find(|change| {
            change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("attempt:"))
                && change["value"]["responseRef"] == json!(reference)
        })
        .expect("succeeded attempt 携带同一引用");
    assert_eq!(attempt["value"]["status"].as_str(), Some("succeeded"));
    assert!(
        attempt["value"].get("text").is_none() && attempt["value"].get("blocks").is_none(),
        "物理 attempt 省略可复原的正文"
    );

    // 完整原终态仍以逻辑正文归属原 request;公开交付是上面 wait 读回的同一 output。
    let response = session.response(&reference).unwrap();
    assert_eq!(response["text"].as_str(), Some("answer-1"));
    assert_eq!(response["requestRef"].as_str(), Some(reference.as_str()));
    server.close().await;

    let failed_dir = TempDir::new();
    let failed_server = interactive_server(
        failed_dir.path(),
        Arc::new(FakeProtocol::failing("model-auth")),
    );
    let failed_session = create(&failed_server).await;
    assert_eq!(
        submit(&failed_session, "r1", "question-1")
            .await
            .wait()
            .await,
        json!({"status": "failed", "code": "model-auth", "retryable": false})
    );
    let failure_changes = changes(failed_dir.path(), &failed_session);
    assert_eq!(statuses(&failure_changes, "input:r1"), ["accepted"]);
    assert!(
        values(&failure_changes, "input:r1")
            .last()
            .unwrap()
            .get("code")
            .is_none(),
        "失败原因只写进 turn"
    );
    let turn = turns(&failure_changes, "r1").pop().unwrap();
    assert_eq!(turn["status"].as_str(), Some("failed"));
    assert_eq!(turn["code"].as_str(), Some("model-auth"));
    failed_server.close().await;
}

/// D2-4:cancelled 结果活在 turn 上,实时与重开之后读到的是同一个结论。
#[tokio::test]
async fn wait_after_cancel_reads_the_turn_even_after_reopen() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(GatedProtocol::new(&["ignored"]));
    let server = interactive_server(data_dir.path(), protocol.clone());
    let session = create(&server).await;
    let session_id = session.session_id().to_owned();

    let first = submit(&session, "r1", "question-1").await;
    protocol.wait_started().await;
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(first.wait().await, json!({"status": "cancelled"}));
    let changes = changes(data_dir.path(), &session);
    assert_eq!(statuses(&changes, "input:r1"), ["accepted"]);
    assert_eq!(turns(&changes, "r1").last().unwrap()["status"], "cancelled");
    server.close().await;

    let reopened = interactive_server(data_dir.path(), Arc::new(FakeProtocol::new("other")));
    let restored = reopen(&reopened, &session_id).await;
    assert_eq!(restored.view().unwrap()["status"], "cancelled");
    // 同 requestId 幂等:重开后的已收尾输入返回原结果,终态从 turn 读出。
    let again = submit(&restored, "r1", "question-1").await;
    assert_eq!(again.wait().await, json!({"status": "cancelled"}));
    assert_eq!(restored.recover().unwrap(), false, "没有待恢复的工作");
    reopened.close().await;
}

/// D2-5:重放的队列没有 turn;取消持有槽位的 turn 后队列仍按接纳顺序推进。
#[tokio::test]
async fn a_reopened_open_turn_can_still_be_cancelled_in_order() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(GatedProtocol::new(&["hold"]));
    let server = interactive_server(data_dir.path(), protocol.clone());
    let session = create(&server).await;
    let session_id = session.session_id().to_owned();

    let _first = submit(&session, "r1", "question-1").await;
    protocol.wait_started().await;
    let _second = submit(&session, "r2", "question-2").await;
    server.close().await;

    let reopened = interactive_server(data_dir.path(), Arc::new(FakeProtocol::new("fresh")));
    let restored = reopen(&reopened, &session_id).await;
    assert_eq!(restored.view().unwrap()["status"], "running");
    let changes = changes(data_dir.path(), &restored);
    assert_eq!(statuses(&changes, "input:r2"), ["queued"]);
    assert!(
        values(&changes, "input:r2")
            .last()
            .unwrap()
            .get("turnId")
            .is_none(),
        "重放的排队输入同样没有 turn"
    );
    assert_eq!(
        restored.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    let second = submit(&restored, "r2", "question-2").await;
    assert_eq!(
        second.wait().await,
        json!({"status": "discarded", "code": "cancelled"})
    );
    let third = submit(&restored, "r3", "question-3").await;
    assert_eq!(
        third.wait().await,
        json!({"status": "completed", "output": "fresh"})
    );
    reopened.close().await;
}

#[tokio::test]
async fn messages_pagination_and_physical_identity() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(FakeProtocol::scripted(&["reply-1", "reply-2"]));
    let server = interactive_server(data_dir.path(), protocol);
    let session = create(&server).await;

    submit(&session, "r1", "question-1").await.wait().await;
    submit(&session, "r2", "question-2").await.wait().await;

    let first_page = session
        .messages(solaris_agent::MessageQuery {
            limit: Some(2),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(indices(&first_page), [1, 2]);
    assert!(first_page["nextCursor"].is_string());
    assert!(
        first_page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .all(|message| matches!(message["role"].as_str(), Some("user" | "assistant")))
    );

    let second_page = session
        .messages(solaris_agent::MessageQuery {
            cursor: first_page["nextCursor"].as_str().map(str::to_owned),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(indices(&second_page), [3, 4]);
    assert_eq!(second_page["nextCursor"], Value::Null);
    let first_turn = first_page["messages"][0]["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    let second_turns: Vec<&str> = second_page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| message["turnId"].as_str().unwrap())
        .collect();
    assert_eq!(second_turns[0], second_turns[1]);
    assert_ne!(second_turns[0], first_turn.as_str());

    assert_eq!(second_page["branchId"], first_page["branchId"]);
    assert_eq!(second_page["head"], first_page["head"]);
    assert_eq!(second_page["untilCommit"], first_page["untilCommit"]);
    assert_eq!(
        session
            .messages(solaris_agent::MessageQuery {
                limit: Some(0),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "invalid-input"
    );
    server.close().await;
}

#[tokio::test]
async fn cancel_closes_the_turn_and_discards_queued_inputs() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(GatedProtocol::new(&["after-cancel"]));
    let server = interactive_server(data_dir.path(), protocol.clone());
    let session = create(&server).await;

    let first = submit(&session, "r1", "question-1").await;
    protocol.wait_started().await;
    let second = submit(&session, "r2", "question-2").await;

    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(first.wait().await, json!({"status": "cancelled"}));
    assert_eq!(
        second.wait().await,
        json!({"status": "discarded", "code": "cancelled"})
    );
    assert_eq!(protocol.calls(), 1);

    let changes = changes(data_dir.path(), &session);
    assert_eq!(statuses(&changes, "stop"), ["cancelled"]);
    assert_eq!(statuses(&changes, "input:r2"), ["queued", "discarded"]);
    // 未纳入的排队输入没有 turn:丢弃只写投递态,不产生 turn 记录。
    assert!(turns(&changes, "r2").is_empty(), "丢弃排队输入不产生 turn");
    let page = session.messages(Default::default()).unwrap();
    assert_eq!(
        roles(&page["messages"].as_array().cloned().unwrap_or_default()),
        ["user"]
    );
    assert_eq!(session.view().unwrap()["status"], "cancelled");

    protocol.release();
    let third = submit(&session, "r3", "question-3").await;
    assert_eq!(
        third.wait().await,
        json!({"status": "completed", "output": "after-cancel"})
    );
    let payload = protocol.requests()[1]["payload"]["messages"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let saved_turns = turns(&changes, "r1");
    let turn_id = saved_turns.last().unwrap()["turnId"].as_str().unwrap();
    let note = format!("停止说明 turnId={turn_id} code=cancelled stopReceipts=0");
    assert_eq!(roles(&payload), ["system", "user", "system", "user"]);
    assert_eq!(
        &texts(&payload)[1..],
        ["question-1", note.as_str(), "question-3"]
    );
    assert_eq!(payload[2].as_object().unwrap().len(), 2);
    assert!(
        !serde_json::to_string(&payload)
            .unwrap()
            .contains("question-2")
    );
    let public = session.messages(Default::default()).unwrap();
    assert!(!serde_json::to_string(&public).unwrap().contains("停止说明"));
    server.close().await;
}

#[tokio::test]
async fn turn_failure_discards_queued_inputs_with_the_same_cause() {
    let data_dir = TempDir::new();
    let failing = Arc::new(FakeProtocol::failing("model-auth"));
    let server = interactive_server(data_dir.path(), failing.clone());
    let session = create(&server).await;

    let first = submit(&session, "r1", "question-1").await;
    let second = submit(&session, "r2", "question-2").await;
    assert_eq!(
        first.wait().await,
        json!({"status": "failed", "code": "model-auth", "retryable": false})
    );
    assert_eq!(
        second.wait().await,
        json!({"status": "discarded", "code": "model-auth"})
    );
    assert_eq!(failing.calls(), 1);
    assert_eq!(session.view().unwrap()["status"], "failed");

    let changes = changes(data_dir.path(), &session);
    assert_eq!(statuses(&changes, "input:r2"), ["queued", "discarded"]);
    let attempts: Vec<Value> = changes
        .iter()
        .filter(|change| change["id"].as_str().unwrap().starts_with("attempt:"))
        .cloned()
        .collect();
    // pending 先于派发登记,终态在同一日志 id 下补全。
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0]["value"]["status"], "pending");
    assert_eq!(attempts[1]["value"]["error"]["code"], "model-auth");
    server.close().await;
}

#[tokio::test]
async fn blocked_head_keeps_the_queue_and_cancel_cascades() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(FakeProtocol::new("answer"));
    let unknown_execute: Authorize = Arc::new(|access: &Value| {
        if access["action"] == "execute" {
            Decision::Unknown
        } else {
            Decision::Allow
        }
    });
    let server = interactive_server_with(data_dir.path(), protocol.clone(), 5, unknown_execute);
    let session = create(&server).await;

    let first = submit(&session, "r1", "question-1").await;
    assert_eq!(
        first.wait().await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    let second = submit(&session, "r2", "question-2").await;
    assert_eq!(session.view().unwrap()["status"], "blocked");
    assert_eq!(
        statuses(&changes(data_dir.path(), &session), "input:r2"),
        ["queued"],
        "blocked 头保留队列"
    );
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(
        second.wait().await,
        json!({"status": "discarded", "code": "cancelled"})
    );
    assert_eq!(protocol.calls(), 0);
    server.close().await;
}

#[tokio::test]
async fn queue_capacity_is_bounded_when_declared() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(GatedProtocol::new(&["reply-1"]));
    let server = interactive_server_with(data_dir.path(), protocol.clone(), 1, allow_all());
    let session = create(&server).await;

    let first = submit(&session, "r1", "question-1").await;
    protocol.wait_started().await;
    let _second = submit(&session, "r2", "question-2").await;
    let error = session.submit("r3", "question-3").unwrap_err();
    assert_eq!((error.code.as_str(), error.status), ("queue-full", 429));

    protocol.release();
    first.wait().await;
    server.close().await;
}

#[tokio::test]
async fn restart_keeps_the_committed_history_for_the_next_turn() {
    let data_dir = TempDir::new();
    let first = Arc::new(FakeProtocol::scripted(&["reply-1"]));
    let server = interactive_server(data_dir.path(), first.clone());
    let session = create(&server).await;
    let session_id = session.session_id().to_owned();
    let submission = submit(&session, "r1", "hello").await;
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "reply-1"})
    );
    server.close().await;

    let second = Arc::new(FakeProtocol::scripted(&["reply-2"]));
    let reopened = interactive_server(data_dir.path(), second.clone());
    let restored = reopen(&reopened, &session_id).await;
    assert_eq!(restored.view().unwrap()["status"], "completed");
    assert_eq!(
        contents(&restored.messages(Default::default()).unwrap()),
        ["hello", "reply-1"]
    );
    assert_eq!(first.calls(), 1, "已提交的轮次不重跑");

    let next = submit(&restored, "r2", "again").await;
    assert_eq!(
        next.wait().await,
        json!({"status": "completed", "output": "reply-2"})
    );
    let payload = second.payload(0);
    assert_eq!(roles(&payload), ["system", "user", "assistant", "user"]);
    assert_eq!(&texts(&payload)[1..], ["hello", "reply-1", "again"]);
    reopened.close().await;
}

#[tokio::test]
async fn restart_discards_the_queue_with_the_interrupted_turn() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(GatedProtocol::new(&["hold"]));
    let server = interactive_server(data_dir.path(), protocol.clone());
    let session = create(&server).await;
    let session_id = session.session_id().to_owned();

    let _first = submit(&session, "r1", "question-1").await;
    protocol.wait_started().await;
    let _second = submit(&session, "r2", "question-2").await;
    server.close().await;

    let fresh = Arc::new(FakeProtocol::new("fresh"));
    let reopened = interactive_server(data_dir.path(), fresh.clone());
    let restored = reopen(&reopened, &session_id).await;
    // 未收尾 turn 以 running 报告:视图状态由开放 turn 推导。
    assert_eq!(restored.view().unwrap()["status"], "running");
    assert_eq!(restored.recover().unwrap(), true);

    let second = submit(&restored, "r2", "question-2").await;
    assert_eq!(
        second.wait().await,
        json!({"status": "discarded", "code": "result-unknown"})
    );
    let changes = changes(data_dir.path(), &restored);
    // 终态唯一在 turn:失败的 result-unknown 写在 r1 的 turn 上。
    let terminal = turns(&changes, "r1").last().unwrap().clone();
    assert_eq!(
        (terminal["status"].as_str(), terminal["code"].as_str()),
        (Some("failed"), Some("result-unknown"))
    );
    assert_eq!(
        roles(
            &restored.messages(Default::default()).unwrap()["messages"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        ),
        ["user"]
    );

    let third = submit(&restored, "r3", "question-3").await;
    assert_eq!(
        third.wait().await,
        json!({"status": "completed", "output": "fresh"})
    );
    let payload = fresh.payload(0);
    assert_eq!(&texts(&payload)[1..], ["question-1", "question-3"]);
    reopened.close().await;
}

/// A13-P1:attempt 键 = `attempt:<reference>:<number>`,序号取记录自身字段。
#[tokio::test]
async fn attempt_records_are_keyed_by_reference_and_number() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(FakeProtocol::new("answer"));
    let server = interactive_server(data_dir.path(), protocol.clone());
    let session = create(&server).await;

    assert_eq!(
        submit(&session, "r1", "question-1").await.wait().await,
        json!({"status": "completed", "output": "answer"})
    );

    let changes = changes(data_dir.path(), &session);
    let reference = changes
        .iter()
        .find_map(|change| {
            change["id"]
                .as_str()
                .and_then(|id| id.strip_prefix("request:"))
        })
        .expect("attempt 所属请求已登记")
        .to_owned();
    let attempts: Vec<Value> = changes
        .iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("attempt:")
        })
        .cloned()
        .collect();

    // pending 登记与终态补全是同一身份:键尾序号就是记录自身的字段值,两笔
    // 写入落在同一个 `attempt:<reference>:<number>` 下,不裂成两条键。
    assert_eq!(attempts.len(), 2);
    assert!(
        attempts
            .iter()
            .all(|change| change["id"] == format!("attempt:{reference}:1")),
        "attempt 键应为 attempt:<reference>:<number>"
    );
    assert_eq!(attempts[0]["value"]["status"], "pending");
    assert_eq!(attempts[1]["value"]["status"], "succeeded");
    for attempt in &attempts {
        assert_eq!(attempt["value"]["number"], 1);
    }
    assert!(
        !values(&changes, &format!("request:{reference}")).is_empty(),
        "attempt 与它对应的请求记录共享同一 reference"
    );
    server.close().await;
}

/// 重开路径:重启恢复后 attempt 仍是同一条身份记录,重启后的新尝试各自成键。
#[tokio::test]
async fn reopened_session_keeps_the_attempt_identity() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(FakeProtocol::new("answer"));
    let server = interactive_server(data_dir.path(), protocol.clone());
    let session = create(&server).await;
    let session_id = session.session_id().to_owned();

    assert_eq!(
        submit(&session, "r1", "question-1").await.wait().await,
        json!({"status": "completed", "output": "answer"})
    );
    server.close().await;

    let reopened = interactive_server(data_dir.path(), Arc::new(FakeProtocol::new("other")));
    let restored = reopen(&reopened, &session_id).await;
    restored.recover().unwrap();
    assert_eq!(
        submit(&restored, "r2", "question-2").await.wait().await,
        json!({"status": "completed", "output": "other"})
    );

    let changes = changes(data_dir.path(), &restored);
    let attempts: Vec<Value> = changes
        .iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("attempt:")
        })
        .cloned()
        .collect();
    let ids: Vec<&str> = attempts
        .iter()
        .map(|change| change["id"].as_str().unwrap())
        .collect();
    // journal 重放把两次尝试各组装成一条身份:pending 与终态在同一键下持久,
    // 不同 reference 各自成键,键尾都带序号。
    assert_eq!(attempts.len(), 4);
    assert_eq!(ids[0], ids[1], "第一次尝试的 pending 与终态共键");
    assert_eq!(ids[2], ids[3], "重启后尝试的 pending 与终态共键");
    assert_ne!(ids[0], ids[2], "不同 reference 各自成键");
    assert!(ids.iter().all(|id| id.ends_with(":1")));
    assert_eq!(
        attempts
            .iter()
            .map(|change| change["value"]["status"].as_str().unwrap_or_default())
            .collect::<Vec<_>>(),
        ["pending", "succeeded", "pending", "succeeded"]
    );
    reopened.close().await;
}

#[tokio::test]
async fn generation_sessions_reject_message_reads() {
    let data_dir = TempDir::new();
    let server = server_with(
        data_dir.path(),
        Arc::new(FakeProtocol::new("answer")),
        vec![generation_channel()],
        allow_all(),
    );
    let session = server
        .create_session("gen", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        session.messages(Default::default()).unwrap_err().code,
        "unsupported-capability"
    );
    server.close().await;
}

#[tokio::test]
async fn interactive_channel_declaration_validation() {
    let mut bad_name = InteractiveChannel {
        name: "bad name".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "x".into(),
        ..Default::default()
    };
    assert_eq!(
        define_interactive_channel(bad_name.clone())
            .unwrap_err()
            .code,
        "invalid-channel-id"
    );
    bad_name.name = "chat".into();
    bad_name.max_queued_inputs = Some(0);
    assert_eq!(
        define_interactive_channel(bad_name).unwrap_err().code,
        "invalid-limits"
    );
    let declared = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "x".into(),
        timeout_ms: Some(5),
        max_queued_inputs: Some(2),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(
        (
            declared.kind(),
            declared.timeout_ms,
            declared.max_queued_inputs
        ),
        ("interactive", Some(5), Some(2))
    );
}
