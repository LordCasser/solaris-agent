//! 调查缺 `end` 的普通文本纠正:原两消息批保存本次实际采用 result 的完整 blocks 与本地引用。
//!
//! 协议夹具控制模型结果,唯一大正文用例走默认本地 HTTP adapter 的真实 wire。
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, CancelOptions, Channel, Clock, Decision, Error, LoopChannel, ModelStream,
    Protocol, ServerOptions, Session, WorkflowChannel, WorkflowConfiguration, use_clock,
};
use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::Poll;
use std::time::Duration;
use tokio::sync::Semaphore;

/// Hang watchdog only: every wrapped wait is a signal or an async settle, and
/// none asserts product latency. A busy `yield_now` spin can be starved well
/// past 10s on a loaded machine, so this stays generous like `WAIT_ENTRY`.
const WAIT: Duration = Duration::from_secs(30);
const WINDOW: u64 = 2_000_000;
/// 全局时钟只在关闭用例里安装;同文件用例串行,避免互相观测到闸门。
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn ordered(text: &str) -> Value {
    json!([{"type":"reasoning","text":"先🙂"},{"type":"text","text":""},
        {"type":"reasoning","text":""},{"type":"text","text":text},
        {"type":"reasoning","text":"后\\\""},{"type":"reasoning","text":"邻"}])
}
fn plain(text: &str) -> Value {
    json!({"type":"result","text":text,"blocks":ordered(text),"stop":"stop","responseRef":"provider-forgery"})
}
fn end_call() -> Value {
    json!({"type":"result","text":"end narration","stop":"tools",
        "toolCalls":[{"id":"provider-end","name":"end","arguments":"{\"answer\":\"done\"}"}]})
}

/// 只有 close 用例武装:答复交出后,驱动的下一次宿主时钟读取被闸住。
struct Gate {
    armed: AtomicBool,
    entered: Semaphore,
    released: Mutex<bool>,
    wake: Condvar,
}
impl Default for Gate {
    fn default() -> Self {
        Self {
            armed: AtomicBool::new(false),
            entered: Semaphore::new(0),
            released: Mutex::new(false),
            wake: Condvar::new(),
        }
    }
}
impl Gate {
    fn now(&self) -> i64 {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.entered.add_permits(1);
            let released = self.released.lock().unwrap();
            let _ = self
                .wake
                .wait_timeout_while(released, WAIT, |released| !*released)
                .unwrap();
        }
        1_767_261_600_000
    }
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.wake.notify_all();
    }
}

/// 取消用例:协议先报到,再由调用方放行;取消发生在放行之前。
struct Hold {
    entered: Semaphore,
    release: Semaphore,
}
impl Default for Hold {
    fn default() -> Self {
        Self {
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }
}

#[derive(Default)]
struct Script {
    replies: Mutex<VecDeque<Value>>,
    requests: Mutex<Vec<Value>>,
    /// 取消用例:第一条答复等到调用方取消后才交出。
    hold: Option<Arc<Hold>>,
    held: AtomicBool,
    /// 关闭用例:交出答复后武装宿主时钟闸门。
    gate: Option<Arc<Gate>>,
}
impl Script {
    fn lane(&self, replies: Vec<Value>) {
        *self.replies.lock().unwrap() = replies.into();
    }
    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        if let Some(hold) = &self.hold {
            if !self.held.swap(true, Ordering::SeqCst) {
                hold.entered.add_permits(1);
                hold.release.acquire().await.unwrap().forget();
            }
        }
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model call");
        let gate = self.gate.clone();
        let mut reply = Some(reply);
        Ok(Box::pin(futures_util::stream::poll_fn(move |_| {
            match reply.take() {
                Some(value) => Poll::Ready(Some(Ok(value))),
                None => {
                    // 答复已被消费、结果尚未构造:这正是采用之前的宿主时钟点。
                    if let Some(gate) = &gate {
                        gate.armed.store(true, Ordering::SeqCst);
                    }
                    Poll::Ready(None)
                }
            }
        })))
    }
}

struct Fixture {
    dir: tempfile::TempDir,
    id: String,
    script: Arc<Script>,
}
impl Fixture {
    fn new() -> Self {
        Self::with(None, None)
    }
    fn with(hold: Option<Arc<Hold>>, gate: Option<Arc<Gate>>) -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            id: uuid::Uuid::new_v4().to_string(),
            script: Arc::new(Script {
                hold,
                gate,
                ..Default::default()
            }),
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
        let configuration = WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "PROBE_MARKER".into(),
            end: Some(json!({"type":"object"})),
            ..Default::default()
        };
        match kind {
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
                initial: Arc::new(|_| Ok(json!({}))),
                progress: None,
                advance,
                read_output: None,
                delegation: None,
                timeout_ms: None,
            }
            .into(),
            "loop" => LoopChannel {
                recall: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                configuration: None,
                name: kind.into(),
                version: "1".into(),
                interval_ms: 3_600_000,
                configurations: vec![configuration],
                timeout_ms: None,
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: None,
                initial: Arc::new(|_| Ok(json!({}))),
                progress: None,
                advance,
                read_output: None,
                delegation: None,
            }
            .into(),
            _ => unreachable!(),
        }
    }
    fn server(&self, kind: &str, endpoint: Option<&str>) -> AgentServer {
        let script = self.script.clone();
        AgentServer::create(ServerOptions {
            data_dir: self.dir.path().into(),
            channels: vec![self.channel(kind)],
            providers: vec![json!({"id":"prov","type":"chat-completions",
                "baseUrl":endpoint.unwrap_or("https://example.invalid/v1"),
                "auth":{"scheme":"bearer","credentialRef":"key"},
                "models":[{"id":"text","contextTokens":WINDOW,
                    "maxOutputTokens":if endpoint.is_some() { 500_000 } else { 2_000 }}]})],
            mcp_sources: Vec::new(),
            registered_tools: vec![],
            authorize: Arc::new(|_| Decision::Allow),
            resolve_credential: Arc::new(|_, _| Ok("local-test-secret".into())),
            protocol: if endpoint.is_some() {
                None
            } else {
                Some(script)
            },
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

/// 物理 assistant 纠正消息:没有工具声明,按交付顺序排列。
fn correction_messages(records: &BTreeMap<String, Value>) -> Vec<(String, Value)> {
    let mut found: Vec<(String, Value)> = records
        .iter()
        .filter(|(key, value)| {
            key.starts_with("message:")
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
        .unwrap()
}

/// 第 `ordinal` 条纠正消息:物理只留引用与身份,正文与 blocks 在 canonical result。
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
        "{kind}: physical message carries no duplicated body"
    );
    let reference = message["responseRef"].as_str().unwrap().to_owned();
    assert_ne!(reference, "provider-forgery");
    assert!(!records.contains_key("request:provider-forgery"));
    let source = records[&format!("request:{reference}")].clone();
    assert_eq!(source["purpose"], "answer");
    assert_eq!(source["result"]["stop"], "stop");
    assert_eq!(
        source["origin"],
        json!(if kind == "loop" {
            "loop-round"
        } else {
            "investigation"
        })
    );
    assert!(
        source["owner"]["conversationKey"]
            .as_str()
            .unwrap()
            .starts_with("conversation:investigation:")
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
    // 被引用的 canonical result 先于这次消息批提交。
    let adopted = rows
        .iter()
        .find(|row| {
            row["changes"].as_array().unwrap().iter().any(|change| {
                change["id"] == json!(format!("request:{reference}"))
                    && change["value"].get("result").is_some()
            })
        })
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    assert!(adopted < batch["seq"].as_u64().unwrap(), "{kind}");
    // 逻辑正文与有序 blocks 从同一 canonical result 恢复。
    let response = session.response(&reference).unwrap();
    assert_eq!(response["text"], json!(text));
    assert_eq!(response["blocks"], expected["blocks"]);
    assert_eq!(response["stop"], "stop");
    // 下一冻结 payload 的嵌套项就是这个物理消息:身份保留,正文仍只在原请求。
    let nested = records
        .values()
        .filter_map(|value| value["messages"].as_array())
        .flatten()
        .find(|item| item["responseRef"] == json!(reference))
        .expect("next frozen payload");
    assert_eq!(nested, &message);
    (reference, response)
}

/// 冻结 payload 的逻辑项保留正文、完整 blocks 与原消息身份。
fn assert_payload_item(requests: &[Value], reference: &str, text: &str, blocks: &Value) {
    let item = requests
        .iter()
        .filter_map(|request| request["payload"]["messages"].as_array())
        .flatten()
        .find(|message| message["responseRef"] == json!(reference))
        .expect("frozen payload keeps the correction item");
    assert_eq!(item["role"], "assistant");
    assert_eq!(item["content"], json!(text));
    assert_eq!(&item["blocks"], blocks);
    assert!(item["turnId"].is_string() && item["index"].is_u64());
    assert!(item.get("requestId").is_none());
}

#[tokio::test]
async fn workflow_correction_keeps_adopted_blocks_and_the_local_ref_for_each_round() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new();
    let first = plain("第一段纠正正文🙂\\\"");
    let second = plain("第二段纠正正文");
    f.script
        .lane(vec![first.clone(), second.clone(), end_call()]);
    let server = f.server("flow", None);
    let session = f.open(&server, "flow").await;
    done(&session).await;
    let (first_reference, _) =
        assert_correction(&f, &session, "flow", 0, "第一段纠正正文🙂\\\"", &first);
    let (second_reference, _) =
        assert_correction(&f, &session, "flow", 1, "第二段纠正正文", &second);
    assert_ne!(first_reference, second_reference);
    let records = f.records("flow");
    // 同一调查 turn 的两轮各自引用自己的请求,第二轮的纠正不认领第一轮的来源。
    assert_eq!(
        records[&format!("request:{first_reference}")]["owner"]["turnId"],
        records[&format!("request:{second_reference}")]["owner"]["turnId"]
    );
    let requests = f.script.requests();
    assert_payload_item(
        &requests,
        &first_reference,
        "第一段纠正正文🙂\\\"",
        &first["blocks"],
    );
    assert_payload_item(
        &requests,
        &second_reference,
        "第二段纠正正文",
        &second["blocks"],
    );
    server.close().await;
}

#[tokio::test]
async fn loop_correction_uses_the_same_round_path_in_its_own_round_namespace() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new();
    let text = "loop 纠正正文🙂";
    let first = plain(text);
    f.script.lane(vec![first.clone(), end_call()]);
    let server = f.server("loop", None);
    let session = f.open(&server, "loop").await;
    done(&session).await;
    let (reference, _) = assert_correction(&f, &session, "loop", 0, text, &first);
    let records = f.records("loop");
    let source = &records[&format!("request:{reference}")];
    let conversation = source["owner"]["conversationKey"].as_str().unwrap();
    assert!(conversation.ends_with(":r1:k"), "{conversation}");
    assert!(records[conversation]["messageCount"].as_u64().unwrap() > 2);
    assert_eq!(
        records["workflow"]["investigations"]["k"]["status"],
        "completed"
    );
    assert_eq!(
        records["workflow"]["investigations"]["k"]["candidate"],
        json!({"answer":"done"})
    );
    assert!(source["historySource"]["branchId"].is_null());
    assert!(source["historySource"]["head"].is_null());
    assert_payload_item(&f.script.requests(), &reference, text, &first["blocks"]);
    server.close().await;
}

// 默认 adapter 的真实 wire:纠正正文按原 content/reasoning 进入下一请求,身份字段不出现。
fn endpoint(responses: Vec<String>) -> (String, std::thread::JoinHandle<Vec<Value>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let worker = std::thread::spawn(move || {
        let mut requests = Vec::new();
        for response in responses {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(WAIT)).unwrap();
            socket.set_write_timeout(Some(WAIT)).unwrap();
            let mut bytes = Vec::new();
            let (header_end, length) = loop {
                let mut buffer = [0; 8192];
                let count = socket.read(&mut buffer).unwrap();
                assert_ne!(count, 0, "incomplete HTTP header");
                bytes.extend_from_slice(&buffer[..count]);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = std::str::from_utf8(&bytes[..end]).unwrap();
                    assert!(headers.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"));
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap();
                    break (end + 4, length);
                }
            };
            while bytes.len() < header_end + length {
                let mut buffer = [0; 8192];
                let count = socket.read(&mut buffer).unwrap();
                assert_ne!(count, 0, "incomplete HTTP body");
                bytes.extend_from_slice(&buffer[..count]);
            }
            requests.push(serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap());
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
        }
        requests
    });
    (base, worker)
}
fn sse(delta: Value, finish: Option<&str>) -> String {
    format!(
        "data: {}\n\n",
        json!({"choices":[{"index":0,"delta":delta,"finish_reason":finish}]})
    )
}

#[tokio::test]
async fn default_adapter_wire_carries_the_correction_body_and_the_estimate_stays_single_source() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new();
    let text = "wire 纠正正文🙂";
    let mut first = sse(json!({"reasoning_content":"先🙂"}), None);
    first.push_str(&sse(json!({"content":text}), None));
    first.push_str(&sse(json!({}), Some("stop")));
    first.push_str("data: [DONE]\n\n");
    let mut terminal = sse(
        json!({"tool_calls":[{"index":0,"id":"end-provider","type":"function",
        "function":{"name":"end","arguments":"{\"answer\":\"done\"}"}}]}),
        Some("tool_calls"),
    );
    terminal.push_str("data: [DONE]\n\n");
    let (base, worker) = endpoint(vec![first, terminal]);
    let server = f.server("flow", Some(&base));
    let session = f.open(&server, "flow").await;
    done(&session).await;
    let wires = worker.join().unwrap();
    assert_eq!(wires.len(), 2);
    let actual = wires[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "assistant")
        .unwrap();
    assert_eq!(
        actual,
        &json!({"role":"assistant","content":text,"reasoning_content":"先🙂"})
    );
    for field in ["index", "turnId", "requestId", "responseRef", "blocks"] {
        assert!(actual.get(field).is_none(), "private field {field}");
    }
    // 唯一 estimator 仍消费同一实际 wire 投影。
    let mut input = wires[1].clone();
    for field in ["model", "stream", "stream_options", "max_completion_tokens"] {
        input.as_object_mut().unwrap().remove(field);
    }
    let estimate = serde_json::to_vec(&input).unwrap().len().div_ceil(3) as u64;
    let records = f.records("flow");
    let next = records
        .values()
        .find(|value| value["result"]["stop"] == "tools" && value.get("contextBudget").is_some())
        .unwrap();
    assert_eq!(next["contextBudget"]["estimatedInputTokens"], estimate);
    server.close().await;
}

#[tokio::test]
async fn large_correction_is_one_canonical_artifact_with_a_cold_zero_sample_read() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new();
    let text = "引🙂\"\\\n".repeat(35_000);
    assert_eq!(text.len(), 350_000);
    let first = plain(&text);
    f.script.lane(vec![first.clone(), end_call()]);
    let server = f.server("flow", None);
    let session = f.open(&server, "flow").await;
    done(&session).await;
    let (reference, body) = assert_correction(&f, &session, "flow", 0, &text, &first);
    let records = f.records("flow");
    let canonical = records[&format!("request:{reference}")].clone();
    assert_eq!(canonical["result"], json!({"stop":"stop"}));
    assert!(canonical["resultBody"]["artifactRef"].is_string());
    assert!(canonical["resultBody"]["bytes"].as_u64().unwrap() as usize > text.len());
    let serialized = std::fs::read_to_string(f.file("flow")).unwrap();
    let max_row_bytes = serialized.lines().map(str::len).max().unwrap();
    assert!(max_row_bytes < 1024 * 1024);
    let artifacts: Vec<_> = std::fs::read_dir(f.file("flow").with_extension("artifacts"))
        .unwrap()
        .collect();
    assert_eq!(artifacts.len(), 1, "canonical blocks stored once");
    eprintln!(
        "correction large-body evidence: text_bytes={}, artifact_bytes={}, rows={}, max_row_bytes={}",
        text.len(),
        canonical["resultBody"]["bytes"],
        serialized.lines().count(),
        max_row_bytes
    );
    let sampled = f.script.requests().len();
    server.close().await;
    let cold_server = f.server("flow", None);
    let cold = f.open(&cold_server, "flow").await;
    assert_eq!(cold.response(&reference).unwrap(), body);
    assert_eq!(cold.response(&reference).unwrap()["text"], json!(text));
    assert_eq!(std::fs::read_to_string(f.file("flow")).unwrap(), serialized);
    assert_eq!(
        f.script.requests().len(),
        sampled,
        "cold reads never sample"
    );
    cold_server.close().await;
}

#[tokio::test]
async fn cancelled_before_adoption_writes_no_late_correction_pair() {
    let _serial = SERIAL.lock().await;
    let hold = Arc::new(Hold::default());
    let f = Fixture::with(Some(hold.clone()), None);
    f.script
        .lane(vec![plain("late correction body"), end_call()]);
    let server = f.server("flow", None);
    let session = f.open(&server, "flow").await;
    let submission = session.submit("r1", "material").unwrap();
    let driving = tokio::spawn({
        let submission = submission.clone();
        async move { submission.wait().await }
    });
    // 第一条答复还挂在协议里:取消先落地,迟到正文不得形成纠正对。
    tokio::time::timeout(WAIT, async {
        hold.entered.acquire().await.unwrap().forget();
    })
    .await
    .unwrap();
    tokio::time::timeout(WAIT, session.cancel(CancelOptions::default()))
        .await
        .unwrap()
        .unwrap();
    hold.release.add_permits(1);
    let value = tokio::time::timeout(WAIT, driving).await.unwrap().unwrap();
    assert_eq!(value["status"], "cancelled", "{value}");
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let records = f.records("flow");
    assert!(correction_messages(&records).is_empty());
    assert!(!records.values().any(|value| {
        value["content"]
            .as_str()
            .is_some_and(|content| content.starts_with("Runtime feedback:"))
    }));
    assert!(
        !records
            .values()
            .any(|value| value.get("responseRef").is_some())
    );
    server.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_before_adoption_keeps_a_recoverable_checkpoint_and_writes_no_late_pair() {
    let _serial = SERIAL.lock().await;
    let gate = Arc::new(Gate::default());
    let source = gate.clone();
    let previous = use_clock(Arc::new(Clock::new(
        move || source.now(),
        |_, _| Box::new(|| {}),
    )));
    let f = Fixture::with(None, Some(gate.clone()));
    let text = "未被采用的迟到正文🙂";
    f.script.lane(vec![plain(text), end_call()]);
    let server = f.server("flow", None);
    let session = f.open(&server, "flow").await;
    let submission = session.submit("r1", "material").unwrap();
    let driving = tokio::spawn({
        let submission = submission.clone();
        async move { submission.wait().await }
    });
    // 答复已交出、驱动的下一次宿主时钟读取被闸住:这正是采用之前的位置。
    tokio::time::timeout(WAIT, async {
        while !gate.armed.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let closing = tokio::spawn(async move { server.close().await });
    // response 的基础读取与 close 共用 closing 闸门:读到 session-closed 即关闸已立。
    tokio::time::timeout(WAIT, async {
        loop {
            match session.response("none") {
                Err(error) if error.code == "session-closed" => break,
                _ => tokio::time::sleep(Duration::from_millis(2)).await,
            }
        }
    })
    .await
    .expect("close must set its gate while the result waits in the clock");
    gate.release();
    use_clock(previous);
    tokio::time::timeout(WAIT, closing).await.unwrap().unwrap();
    let _ = tokio::time::timeout(WAIT, driving).await;
    let records = f.records("flow");
    // 关闭先立起资格闸门:迟到正文既不采用,也不形成任何纠正对。
    assert!(
        correction_messages(&records).is_empty(),
        "close wins before any correction write"
    );
    assert!(!records.values().any(|value| {
        value["content"]
            .as_str()
            .is_some_and(|content| content.starts_with("Runtime feedback:"))
    }));
    assert!(
        !records
            .values()
            .any(|value| value.get("responseRef").is_some())
    );
    assert!(
        records.values().all(|value| value.get("result").is_none()),
        "no result was adopted after close"
    );
    assert!(
        records
            .iter()
            .any(|(key, value)| key.starts_with("attempt:")
                && value["error"]["code"] == "stop-unknown"),
        "the original pending attempt is settled as unknown"
    );
    // 关闭不是业务取消:检查点仍 active,输入未收尾,恢复后可重做这次纠正。
    assert_eq!(
        records["workflow"]["investigations"]["k"]["status"],
        "active"
    );
    assert_eq!(records["input:r1"]["status"], "accepted");
    let turn = records["conversation:investigation:k"]["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(records[&format!("turn:{turn}")]["status"], "running");
}
