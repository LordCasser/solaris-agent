//! F11 真实预览:delta 观察、partials、保留窗口与逐项授权(镜像
//! python/tests/test_watch_preview.py 的 11 项验收点)。
//!
//! 全部用例走真实 `AgentServer`/`Session` 链路:协议按脚本回应、授权与凭证是
//! 真实宿主回调、timeline 与 Journal 是真实记录。第 3 项的前半(句柄折叠规则
//! 与迟到流的不可复活性,Python 直接构造 `AttemptObservation`)由
//! `src/core/model/observation.rs` 的受控测试覆盖;这里镜像其后半——非法已知
//! 字段沿原 invalid-stream 失败语义结束 attempt。Python 经内部状态断言的
//! 注册表清空,这里以"完成后读取与冷开 partials 为空"这一可观察等价物覆盖。

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::{Value, json};
use solaris_agent::{
    ActivityQuery, Advance, AgentServer, Authorize, CancelOptions, Channel, Decision, Delegation,
    Error, GenerationChannel, InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay,
    ServerOptions, Session, ToolDefinition, WatchQuery, WatchStream, WorkflowConfiguration,
    define_delegation, define_generation_channel, define_interactive_channel, define_loop_channel,
    define_tool,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(5);
const HOUR_MS: u64 = 3_600_000;

/// generation/loop 无委派用例的指令标记。
const CHAT: &str = "Answer briefly.";
/// interactive 用例的父 lane 与委派 child lane 标记(取 messages[0] 正文)。
const PARENT: &str = "Chat briefly.";
const CHILD: &str = "Probe deeply.";
/// 并行调查用例的两个 child lane 标记。
const LANE_A: &str = "Probe alpha.";
const LANE_B: &str = "Probe beta.";

/// 一次性闩锁:释放后保持释放;notify_one 语义不丢唤醒。
#[derive(Default)]
struct Latch {
    open: AtomicBool,
    notify: Notify,
}

impl Latch {
    fn latch() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn release(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    async fn wait(&self) {
        let notified = self.notify.notified();
        if self.open.load(Ordering::SeqCst) {
            return;
        }
        notified.await;
    }
}

type Builder = Arc<dyn Fn(&Value) -> Value + Send + Sync>;

/// 一次派发的结局:结果事件、按请求动态构造的结果,或模型错误。
enum Ending {
    Value(Value),
    Build(Builder),
    Fail(&'static str),
}

/// 一次派发的播放项:delta chunks → 可选 gate → 结局。
struct Play {
    chunks: Vec<Value>,
    gate: Option<Arc<Latch>>,
    ending: Ending,
}

impl Play {
    fn event(event: Value) -> Self {
        Self {
            chunks: Vec::new(),
            gate: None,
            ending: Ending::Value(event),
        }
    }

    fn text(text: &'static str) -> Self {
        Self::event(text_event(text))
    }

    fn dynamic(build: impl Fn(&Value) -> Value + Send + Sync + 'static) -> Self {
        Self {
            chunks: Vec::new(),
            gate: None,
            ending: Ending::Build(Arc::new(build)),
        }
    }

    fn streamed(chunks: Vec<Value>, ending: Ending) -> Self {
        Self {
            chunks,
            gate: None,
            ending,
        }
    }

    fn streamed_with_gate(chunks: Vec<Value>, gate: &Arc<Latch>, ending: Ending) -> Self {
        Self {
            chunks,
            gate: Some(Arc::clone(gate)),
            ending,
        }
    }
}

fn text_event(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

/// 一条协议 chunk;blockIndex 缺省时不携带该字段。
fn delta(kind: &str, text: &str, index: Option<u64>) -> Value {
    let mut event = json!({"type": "delta", "kind": kind, "text": text});
    if let Some(index) = index {
        event["blockIndex"] = json!(index);
    }
    event
}

/// 一次工具调用结果事件;每项是 (名字, 原始参数字符串)。
fn tool_call(calls: &[(&str, String)]) -> Value {
    json!({
        "type": "result",
        "text": "",
        "stop": "tools",
        "toolCalls": calls
            .iter()
            .enumerate()
            .map(|(index, (name, arguments))| {
                json!({"id": format!("call_{index}"), "name": name, "arguments": arguments})
            })
            .collect::<Vec<_>>(),
    })
}

/// 一条 lane 的脚本案;按 messages[0] 正文中的标记路由,空标记为兜底 lane。
struct Lane {
    plays: Mutex<VecDeque<Play>>,
}

impl Lane {
    fn new(plays: Vec<Play>) -> Arc<Self> {
        Arc::new(Self {
            plays: Mutex::new(plays.into()),
        })
    }
}

struct Script {
    lanes: Vec<(&'static str, Arc<Lane>)>,
}

impl Script {
    fn new(lanes: Vec<(&'static str, Arc<Lane>)>) -> Arc<Self> {
        Arc::new(Self { lanes })
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        // 只按首条消息路由:child/调查的 instructions 在 messages[0],摘要
        // 请求的首条消息是摘要指令,因此不会误入业务 lane。
        let head = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let lane = self
            .lanes
            .iter()
            .filter(|(marker, lane)| {
                (marker.is_empty() || head.contains(marker))
                    && !lane.plays.lock().unwrap().is_empty()
            })
            .map(|(_, lane)| lane)
            .next()
            .ok_or_else(|| Error::new("script-lane-exhausted", 500))?;
        let play = lane
            .plays
            .lock()
            .unwrap()
            .pop_front()
            .expect("checked non-empty");
        Ok(Box::pin(async_stream::stream! {
            for chunk in play.chunks {
                // 逐 chunk 让出执行权:并行派发的 chunk 因此交错到达。
                tokio::time::sleep(Duration::from_millis(2)).await;
                yield Ok(chunk);
            }
            if let Some(gate) = play.gate {
                tokio::time::timeout(WAIT, gate.wait())
                    .await
                    .expect("script gate timeout");
            }
            match play.ending {
                Ending::Value(event) => yield Ok(event),
                Ending::Build(build) => yield Ok(build(&request)),
                Ending::Fail(code) => yield Err(Error::new(code, 500)),
            }
        }))
    }
}

/// 宿主授权回调:记录读取,可切换 model/sources 读取的裁决与 end 工具的拒绝。
#[derive(Default)]
struct Policy {
    reads: Mutex<Vec<Value>>,
    model_sources: Mutex<Option<Decision>>,
    deny_end: Mutex<bool>,
}

impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = Arc::clone(self);
        Arc::new(move |access: &Value| {
            if access["action"] == "read" {
                policy.reads.lock().unwrap().push(access.clone());
            }
            if *policy.deny_end.lock().unwrap() && access["tool"]["name"].as_str() == Some("end") {
                return Decision::Deny;
            }
            if access["action"] == "read"
                && let Some(decision) = *policy.model_sources.lock().unwrap()
            {
                let targeted = access.get("model").is_some()
                    || access["sources"]
                        .as_array()
                        .is_some_and(|sources| !sources.is_empty());
                if targeted {
                    return decision;
                }
            }
            Decision::Allow
        })
    }
}

fn provider(window: u64) -> Value {
    json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": window, "maxOutputTokens": 200}]})
}

fn server_with(
    path: &std::path::Path,
    channel: Channel,
    script: &Arc<Script>,
    policy: &Arc<Policy>,
    tools: Vec<ToolDefinition>,
    window: u64,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(),
        channels: vec![channel],
        mcp_sources: Vec::new(),
        registered_tools: tools,
        providers: vec![provider(window)],
        authorize: policy.authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::clone(script) as Arc<dyn Protocol>),
    })
    .unwrap()
}

fn generation_channel() -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: CHAT.into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn chat_channel(delegation: Option<Delegation>, tools: bool) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT.into(),
        delegation,
        tools: tools.then(|| vec!["fetch".into()]),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn probe(name: &'static str, marker: &'static str) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: marker.into(),
        end: Some(json!(
            {"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]}
        )),
        ..Default::default()
    }
}

fn delegation_targets() -> Option<Delegation> {
    Some(
        define_delegation(Delegation {
            max_generation: 2,
            max_children: 4,
            targets: vec![probe("probe", CHILD)],
        })
        .unwrap(),
    )
}

fn flow_channel(advance: Advance) -> Channel {
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        interval_ms: HOUR_MS,
        configurations: vec![probe("probe_a", LANE_A), probe("probe_b", LANE_B)],
        progress: None,
        initial: Arc::new(|_| Ok(json!({}))),
        advance,
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        read_output: None,
        delegation: None,
    })
    .unwrap()
    .into()
}

/// 委派测试的委派目标 probe 配置用到 end schema;fetch 返回大段材料。
fn fetch_tool() -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: json!({
            "type": "object",
            "properties": {"q": {"type": "string"}},
            "required": ["q"]
        }),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!("x".repeat(6000))) })),
        to_model: Some(Arc::new(|value| Ok(value.as_str().unwrap().to_owned()))),
        sources: vec!["notes".into()],
        replay: Replay::Safe,
    })
    .unwrap()
}

async fn open(server: &AgentServer, channel: &str) -> Arc<Session> {
    server
        .create_session(
            channel,
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap()
}

async fn next_value(watch: &mut WatchStream) -> Value {
    tokio::time::timeout(WAIT, watch.next())
        .await
        .expect("watch timeout")
        .expect("watch ended unexpectedly")
        .expect("watch error")
}

async fn next_error(watch: &mut WatchStream) -> Error {
    match tokio::time::timeout(WAIT, watch.next())
        .await
        .expect("watch timeout")
    {
        Some(Err(error)) => error,
        Some(Ok(item)) => panic!("expected stream error, got {item}"),
        None => panic!("expected stream error, stream ended"),
    }
}

async fn exhausted(watch: &mut WatchStream) {
    assert!(
        tokio::time::timeout(WAIT, watch.next())
            .await
            .expect("timeout")
            .is_none(),
        "stream must end after its delivered error"
    );
}

async fn collect(watch: &mut WatchStream, predicate: impl Fn(&Value) -> bool) -> Vec<Value> {
    let mut items = Vec::new();
    for _ in 0..300 {
        let item = next_value(watch).await;
        let matched = predicate(&item);
        items.push(item);
        if matched {
            return items;
        }
    }
    panic!("collection predicate never matched");
}

fn keys(value: &Value) -> Vec<String> {
    let mut keys: Vec<String> = value.as_object().expect("object").keys().cloned().collect();
    keys.sort();
    keys
}

fn delta_events(events: &[Value]) -> Vec<Value> {
    events
        .iter()
        .filter(|item| item["type"] == "delta")
        .cloned()
        .collect()
}

fn completed_all(item: &Value) -> bool {
    item["type"] == "activity"
        && item["requests"].as_array().is_some_and(|rows| {
            !rows.is_empty() && rows.iter().all(|row| row["status"] == "completed")
        })
}

fn completed_main_turn(item: &Value) -> bool {
    item["type"] == "activity"
        && item["conversations"]
            .as_array()
            .is_some_and(|rows| rows.first().is_some_and(|row| row["status"] == "completed"))
}

/// 按请求历史里最近的 create 回执找最新 child 对话 id。
fn last_child_id(request: &Value) -> String {
    let mut id = String::new();
    for message in request["payload"]["messages"]
        .as_array()
        .cloned()
        .unwrap_or_default()
    {
        if message["role"] != "tool" {
            continue;
        }
        let content = message["content"].as_str().unwrap_or_default().to_owned();
        let needle = "\"conversationId\":\"";
        if let Some(at) = content.rfind(needle) {
            let rest = &content[at + needle.len()..];
            if let Some(end) = rest.find('"') {
                id = rest[..end].to_owned();
            }
        }
    }
    id
}

#[tokio::test]
async fn generation_delta_identity_reasoning_order_and_clearing() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![(
        CHAT,
        Lane::new(vec![Play::streamed(
            vec![
                delta("reasoning", "plan ", Some(0)),
                delta("reasoning", "hard", Some(0)),
                delta("text", "Hel", Some(1)),
                delta("text", "lo", Some(1)),
            ],
            Ending::Value(text_event("Hello")),
        )]),
    )]);
    let policy = Arc::new(Policy::default());
    let server = server_with(
        directory.path(),
        generation_channel(),
        &script,
        &policy,
        vec![],
        8192,
    );
    let session = open(&server, "gen").await;
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let initial = next_value(&mut watch).await;
    assert_eq!(initial["type"], "snapshot");
    assert_eq!(initial["partials"], json!([]));
    let submission = session.submit("r1", "go").unwrap();

    let events = collect(&mut watch, completed_all).await;
    assert_eq!(submission.wait().await["status"], "completed");

    let deltas = delta_events(&events);
    assert_eq!(
        deltas
            .iter()
            .map(|item| item["delta"]["sequence"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [1, 2, 3, 4]
    );
    assert_eq!(
        deltas
            .iter()
            .map(|item| (
                item["delta"]["kind"].as_str().unwrap().to_owned(),
                item["delta"]["blockIndex"].as_u64().unwrap()
            ))
            .collect::<Vec<_>>(),
        [
            ("reasoning".to_owned(), 0),
            ("reasoning".to_owned(), 0),
            ("text".to_owned(), 1),
            ("text".to_owned(), 1),
        ]
    );
    assert_eq!(
        deltas
            .iter()
            .map(|item| item["delta"]["text"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>(),
        ["plan ", "hard", "Hel", "lo"]
    );
    let reference = deltas[0]["delta"]["requestRef"].clone();
    for item in &deltas {
        assert_eq!(
            keys(item),
            [
                "commitSeq",
                "conversationId",
                "delta",
                "sessionId",
                "turnId",
                "type"
            ]
        );
        assert_eq!(
            keys(&item["delta"]),
            [
                "attempt",
                "blockIndex",
                "kind",
                "requestRef",
                "sequence",
                "text"
            ]
        );
        // 无 conversation 的直接请求显式 null,不创建占位会话。
        assert_eq!(item["conversationId"], Value::Null);
        assert_eq!(item["turnId"], Value::Null);
        assert_eq!(item["sessionId"], json!(session.session_id()));
        assert_eq!(item["delta"]["requestRef"], reference);
        assert_eq!(item["delta"]["attempt"], 1);
        assert!(item["commitSeq"].as_u64().unwrap() > 0);
    }
    // 每个成功批显式携 partials;终态批的草稿已在通知前丢弃。
    let activities: Vec<&Value> = events
        .iter()
        .filter(|item| item["type"] == "activity")
        .collect();
    assert!(activities.iter().all(|item| item.get("partials").is_some()));
    assert_eq!(activities.last().unwrap()["partials"], json!([]));
    // 完成后读取与冷开 partials 为空。
    assert!(
        session
            .activity(ActivityQuery::default())
            .unwrap()
            .get("partials")
            .is_none()
    );
    let mut cold = session.watch(WatchQuery::default()).unwrap();
    assert_eq!(next_value(&mut cold).await["partials"], json!([]));
}

#[tokio::test]
async fn input_delta_partial_clears_after_its_message() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![(
        PARENT,
        Lane::new(vec![Play::streamed(
            vec![delta("text", "do", None), delta("text", "ne", None)],
            Ending::Value(text_event("done")),
        )]),
    )]);
    let policy = Arc::new(Policy::default());
    let server = server_with(
        directory.path(),
        chat_channel(None, false),
        &script,
        &policy,
        vec![],
        8192,
    );
    let session = open(&server, "chat").await;
    let mut watched = session.watch(WatchQuery::default()).unwrap();
    let _ = next_value(&mut watched).await;
    let submission = session.submit("r1", "go").unwrap();
    let mut inputs = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    // 同步接纳批先于注册提交:首个事件是注册边界的 snapshot,不补发历史。
    let initial = next_value(&mut inputs).await;
    assert_eq!(initial["type"], "snapshot");
    assert_eq!(initial["partial"], Value::Null);
    let turn_id = initial["input"]["turnId"].clone();

    let input_items = collect(&mut inputs, |item| item["type"] == "result").await;
    let session_items = collect(&mut watched, completed_main_turn).await;
    submission.wait().await;

    let deltas = delta_events(&input_items);
    assert_eq!(deltas.len(), 2);
    let reference = deltas[0]["delta"]["requestRef"].clone();
    for (index, item) in deltas.iter().enumerate() {
        assert_eq!(keys(item), ["delta", "input", "type"]);
        assert_eq!(item["input"]["requestId"], "r1");
        assert_eq!(item["input"]["turnId"], turn_id);
        let expected_text = ["do", "ne"][index];
        assert_eq!(
            item["delta"],
            json!({"requestRef": reference, "attempt": 1, "kind": "text",
                   "blockIndex": 0,
                   "text": expected_text,
                   "sequence": index + 1})
        );
    }
    // 消息沿公开历史投影携完整 blocks 与 responseRef。
    let message = input_items
        .iter()
        .filter(|item| item["type"] == "message")
        .last()
        .unwrap();
    assert_eq!(message["message"]["role"], "assistant");
    assert_eq!(
        message["message"]["blocks"],
        json!([{"type": "text", "text": "done"}])
    );
    assert_eq!(message["message"]["responseRef"], reference);
    // 消息批先交原 message,再交清除草稿的 snapshot,最后才是 result。
    let message_at = input_items
        .iter()
        .rposition(|item| item["type"] == "message")
        .unwrap();
    let cleared_at = input_items
        .iter()
        .rposition(|item| item["type"] == "snapshot")
        .unwrap();
    assert!(message_at < cleared_at);
    let cleared = &input_items[cleared_at];
    assert_eq!(cleared["partial"], Value::Null);

    let session_deltas = delta_events(&session_items);
    assert_eq!(
        session_deltas
            .iter()
            .map(|item| item["delta"]["sequence"].as_u64().unwrap())
            .collect::<Vec<_>>(),
        [1, 2]
    );
    let cid = session_items.last().unwrap()["conversations"][0]["conversationId"].clone();
    for item in &session_deltas {
        assert_eq!(item["conversationId"], cid);
        assert_eq!(item["turnId"], turn_id);
    }
    assert_eq!(session_items.last().unwrap()["partials"], json!([]));
}

#[tokio::test]
async fn invalid_known_fields_fail_the_attempt_along_invalid_stream() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![(
        CHAT,
        Lane::new(vec![Play::streamed(
            vec![delta("text", "a", None), delta("bogus", "x", None)],
            Ending::Value(text_event("never")),
        )]),
    )]);
    let policy = Arc::new(Policy::default());
    let server = server_with(
        directory.path(),
        generation_channel(),
        &script,
        &policy,
        vec![],
        8192,
    );
    let session = open(&server, "gen").await;
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let _ = next_value(&mut watch).await;
    let submission = session.submit("r1", "go").unwrap();
    // 非法已知字段沿原 invalid-stream 失败语义结束 attempt。
    assert_eq!(
        submission.wait().await,
        json!({"status": "failed", "code": "invalid-stream", "retryable": false})
    );
    let events = collect(&mut watch, |item| {
        item["type"] == "activity"
            && item["requests"]
                .as_array()
                .is_some_and(|rows| rows.first().is_some_and(|row| row["status"] == "failed"))
    })
    .await;
    assert_eq!(delta_events(&events)[0]["delta"]["text"], "a");
    assert_eq!(events.last().unwrap()["partials"], json!([]));
    assert!(
        session
            .activity(ActivityQuery::default())
            .unwrap()
            .get("partials")
            .is_none()
    );
}

#[tokio::test]
async fn partials_flow_through_activity_and_steer_invalidation() {
    let directory = tempfile::tempdir().unwrap();
    let gate = Latch::latch();
    let script = Script::new(vec![(
        PARENT,
        Lane::new(vec![
            Play::streamed_with_gate(
                vec![delta("text", "first", None)],
                &gate,
                Ending::Value(text_event("first")),
            ),
            Play::streamed(
                vec![delta("text", "second", None)],
                Ending::Value(text_event("second")),
            ),
        ]),
    )]);
    let policy = Arc::new(Policy::default());
    let server = server_with(
        directory.path(),
        chat_channel(None, false),
        &script,
        &policy,
        vec![],
        8192,
    );
    let session = open(&server, "chat").await;
    let mut watched = session.watch(WatchQuery::default()).unwrap();
    let _ = next_value(&mut watched).await;
    let submission = session.submit("r1", "go").unwrap();
    let first = collect(&mut watched, |item| item["type"] == "delta").await;
    assert_eq!(first.last().unwrap()["delta"]["text"], "first");
    // 提交一个无关批(steer 接纳):活动事件携带当前进程真实持有的草稿。
    let steer = session.steer("s1", "new").unwrap();
    let mut queued = session
        .watch(WatchQuery {
            request_id: Some("s1"),
            ..Default::default()
        })
        .unwrap();
    let queued_initial = next_value(&mut queued).await;
    assert_eq!(queued_initial["input"]["progress"]["phase"], "queued");
    assert_eq!(queued_initial["partial"], Value::Null);

    let marker = collect(&mut watched, |item| {
        item["type"] == "activity"
            && item["partials"]
                .as_array()
                .is_some_and(|partials| !partials.is_empty())
    })
    .await;
    let partial = marker.last().unwrap()["partials"][0].clone();
    assert_eq!(
        partial["blocks"],
        json!([{"type": "text", "text": "first"}])
    );
    assert_eq!(partial["attempt"], 1);
    assert_eq!(partial["turnId"], first.last().unwrap()["turnId"]);
    // 有效 steer 使原完成候选失效:claim 同批丢弃其草稿,第二轮新块新序号。
    gate.release();
    let queued_items = collect(&mut queued, |item| item["type"] == "result").await;
    // 排队未纳入的输入不获运行中主 turn 预览;claim 后才纳入并收到 delta。
    let included = delta_events(&queued_items);
    assert_eq!(
        included
            .iter()
            .map(|item| (
                item["delta"]["sequence"].as_u64().unwrap(),
                item["delta"]["text"].as_str().unwrap().to_owned()
            ))
            .collect::<Vec<_>>(),
        [(1, "second".to_owned())]
    );
    assert_ne!(
        included[0]["delta"]["requestRef"],
        first.last().unwrap()["delta"]["requestRef"]
    );
    let claim = queued_items
        .iter()
        .find(|item| {
            item["type"] == "snapshot" && item["input"]["progress"]["phase"] == "conversation"
        })
        .unwrap();
    assert_eq!(claim["partial"], Value::Null);
    // claim 批的活动事件 partials 为空(候选已失效);新轮请求的尝试从 1 重新计序。
    let second = collect(&mut watched, |item| {
        item["type"] == "delta" && item["delta"]["text"] == "second"
    })
    .await;
    assert_eq!(second.last().unwrap()["delta"]["sequence"], 1);
    let final_items = collect(&mut watched, completed_main_turn).await;
    assert_eq!(final_items.last().unwrap()["partials"], json!([]));
    // 完成后注册表清空:冷开 partials 为空。
    let mut cold = session.watch(WatchQuery::default()).unwrap();
    assert_eq!(next_value(&mut cold).await["partials"], json!([]));
    assert_eq!(steer.wait().await["status"], "completed");
    let _ = submission;
}

#[tokio::test]
async fn parallel_child_interleaving_keeps_block_identity() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![
        (
            LANE_A,
            Lane::new(vec![Play::streamed(
                vec![
                    delta("reasoning", "r1", Some(0)),
                    delta("text", "a1", Some(1)),
                    delta("text", "a2", Some(1)),
                ],
                Ending::Value(tool_call(&[("end", r#"{"answer":"one"}"#.to_owned())])),
            )]),
        ),
        (
            LANE_B,
            Lane::new(vec![Play::streamed(
                vec![
                    delta("reasoning", "r2", Some(0)),
                    delta("text", "b1", Some(1)),
                    delta("text", "b2", Some(1)),
                ],
                Ending::Value(tool_call(&[("end", r#"{"answer":"two"}"#.to_owned())])),
            )]),
        ),
    ]);
    let policy = Arc::new(Policy::default());
    let advance: Advance = Arc::new(|_, context| {
        Box::pin(async move {
            let run = |key: &'static str, config: &'static str| {
                let context = context.clone();
                async move { context.investigate(key, config, Some(key)).await }
            };
            let (a, b) = tokio::join!(run("a", "probe_a"), run("b", "probe_b"));
            context.finish(json!([a?, b?]))
        })
    });
    let server = server_with(
        directory.path(),
        flow_channel(advance),
        &script,
        &policy,
        vec![],
        8192,
    );
    let session = open(&server, "flow").await;
    let mut watched = session.watch(WatchQuery::default()).unwrap();
    let _ = next_value(&mut watched).await;
    let submission = session.submit("r1", "go").unwrap();
    let mut inputs = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    let input_items = collect(&mut inputs, |item| item["type"] == "result").await;

    let events = collect(&mut watched, completed_all).await;
    assert_eq!(submission.wait().await["status"], "completed");
    let deltas = delta_events(&events);
    assert_eq!(deltas.len(), 6);
    let refs: Vec<Value> = deltas
        .iter()
        .map(|item| item["delta"]["requestRef"].clone())
        .collect();
    let mut unique: Vec<Value> = Vec::new();
    for reference in &refs {
        if !unique.contains(reference) {
            unique.push(reference.clone());
        }
    }
    assert_eq!(unique.len(), 2);
    // 每个 ref 自己的块身份与序号:交错到达也不串流、不跨 ref 合并。
    let expected = [
        [("reasoning", "r1"), ("text", "a1"), ("text", "a2")],
        [("reasoning", "r2"), ("text", "b1"), ("text", "b2")],
    ];
    for (index, reference) in unique.iter().enumerate() {
        let mine: Vec<&Value> = deltas
            .iter()
            .filter(|item| &item["delta"]["requestRef"] == reference)
            .collect();
        assert_eq!(
            mine.iter()
                .map(|item| item["delta"]["sequence"].as_u64().unwrap())
                .collect::<Vec<_>>(),
            [1, 2, 3]
        );
        assert_eq!(
            mine.iter()
                .map(|item| {
                    (
                        item["delta"]["kind"].as_str().unwrap().to_owned(),
                        item["delta"]["text"].as_str().unwrap().to_owned(),
                    )
                })
                .collect::<Vec<_>>(),
            expected[index]
                .iter()
                .map(|(kind, text)| ((*kind).to_owned(), (*text).to_owned()))
                .collect::<Vec<_>>(),
        );
    }
    // 交错到达:两个请求的内容不拼接成一条流。
    let switches = refs.windows(2).filter(|pair| pair[0] != pair[1]).count();
    assert!(switches >= 2, "chunks must interleave across the two refs");
    // 每个 child delta 携自己的真实 conversationId/turnId。
    let rows: std::collections::HashMap<String, String> = events.last().unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["conversationId"].as_str().unwrap().to_owned(),
                row["turnId"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let mut identities: std::collections::HashMap<Value, (Value, Value)> =
        std::collections::HashMap::new();
    for item in &deltas {
        identities.insert(
            item["delta"]["requestRef"].clone(),
            (item["conversationId"].clone(), item["turnId"].clone()),
        );
    }
    assert_eq!(identities.len(), 2);
    for (cid, turn) in identities.values() {
        assert_eq!(
            rows.get(cid.as_str().unwrap()).map(String::as_str),
            turn.as_str()
        );
    }
    // child 正文不进入 input watch。
    assert_eq!(delta_events(&input_items).len(), 0);
    assert!(
        session
            .activity(ActivityQuery::default())
            .unwrap()
            .get("partials")
            .is_none()
    );
}

#[tokio::test]
async fn summary_retry_clears_failed_attempt_and_restarts_sequence() {
    let directory = tempfile::tempdir().unwrap();
    // 摘要请求走兜底 lane(其首条消息是摘要指令,不含业务标记)。
    let script = Script::new(vec![
        (
            PARENT,
            Lane::new(vec![
                Play::event(tool_call(&[("fetch", r#"{"q":"first"}"#.to_owned())])),
                Play::event(text_event(&"a".repeat(6000))),
                Play::text("done"),
            ]),
        ),
        (
            "",
            Lane::new(vec![
                Play::streamed(
                    vec![delta("text", "draft", None)],
                    Ending::Fail("transport"),
                ),
                Play::streamed(
                    vec![delta("text", "fine ", None)],
                    // 摘要采纳要求恰好五个标题(见 summary 指令),逐个接 无记录。
                    Ending::Value(text_event(
                        "任务与约束\n无记录\n事实与证据\n无记录\n已完成动作\n无记录\n未决问题\n无记录\n当时的工作位置\n无记录",
                    )),
                ),
            ]),
        ),
    ]);
    let policy = Arc::new(Policy::default());
    let server = server_with(
        directory.path(),
        chat_channel(None, true),
        &script,
        &policy,
        vec![fetch_tool()],
        6000,
    );
    let session = open(&server, "chat").await;
    let mut watched = session.watch(WatchQuery::default()).unwrap();
    let _ = next_value(&mut watched).await;
    // 首轮短输入使摘要范围只携带首轮材料;第二轮超预算触发摘要。
    let first = session.submit("r1", "q1").unwrap();
    assert_eq!(first.wait().await["status"], "completed");
    let submission = session.submit("r2", &"u".repeat(6000)).unwrap();
    let mut inputs = session
        .watch(WatchQuery {
            request_id: Some("r2"),
            ..Default::default()
        })
        .unwrap();
    let input_items = collect(&mut inputs, |item| item["type"] == "result").await;
    let outcome = submission.wait().await;
    assert_eq!(outcome["status"], "completed", "r2 outcome: {outcome}");

    // 先收齐 summary 的两个 chunk,再排干到 r2 完成(首轮完成不算)。
    let mut events: Vec<Value> = Vec::new();
    loop {
        let item = next_value(&mut watched).await;
        let count = events
            .iter()
            .filter(|event| event["type"] == "delta")
            .count();
        let done = count >= 2 && item["type"] == "activity" && {
            item["requests"]
                .as_array()
                .is_some_and(|rows| rows.iter().any(|row| row["status"] == "completed"))
        };
        events.push(item);
        if done {
            break;
        }
    }
    let deltas: Vec<&Value> = events
        .iter()
        .filter(|event| event["type"] == "delta")
        .take(2)
        .collect();
    // summary 尝试失败即丢草稿;重试的第二次尝试从 1 重新计序。
    assert_eq!(
        deltas
            .iter()
            .map(|delta| (
                delta["delta"]["attempt"].as_u64().unwrap(),
                delta["delta"]["sequence"].as_u64().unwrap()
            ))
            .collect::<Vec<_>>(),
        [(1, 1), (2, 1)]
    );
    assert_eq!(
        deltas
            .iter()
            .map(|delta| delta["delta"]["text"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>(),
        ["draft", "fine "]
    );
    let summary_ref = deltas[0]["delta"]["requestRef"].clone();
    for event in events.iter().filter(|event| event["type"] == "activity") {
        if let Some(partials) = event["partials"].as_array() {
            assert!(
                partials
                    .iter()
                    .all(|partial| partial["requestRef"] != summary_ref),
                "a failed summary draft must be dropped before notify"
            );
        }
    }
    // summary 无对应 assistant 消息:采用后即清除,input watch 无 delta。
    assert_eq!(delta_events(&input_items).len(), 0);
    assert!(
        session
            .activity(ActivityQuery::default())
            .unwrap()
            .get("partials")
            .is_none()
    );
    let mut cold = session.watch(WatchQuery::default()).unwrap();
    assert_eq!(next_value(&mut cold).await["partials"], json!([]));
}

#[tokio::test]
async fn cancel_clears_draft_and_retained_window_before_settlement() {
    let directory = tempfile::tempdir().unwrap();
    let gate = Latch::latch();
    let script = Script::new(vec![(
        PARENT,
        Lane::new(vec![Play::streamed_with_gate(
            vec![delta("text", "kept", None)],
            &gate,
            Ending::Value(text_event("late")),
        )]),
    )]);
    let policy = Arc::new(Policy::default());
    let server = server_with(
        directory.path(),
        chat_channel(None, false),
        &script,
        &policy,
        vec![],
        8192,
    );
    let session = open(&server, "chat").await;
    let mut watched = session.watch(WatchQuery::default()).unwrap();
    let _ = next_value(&mut watched).await;
    let submission = session.submit("r1", "go").unwrap();
    let mut inputs = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    let _claim = next_value(&mut inputs).await;
    let kept = collect(&mut inputs, |item| item["type"] == "delta").await;
    assert_eq!(kept.last().unwrap()["delta"]["text"], "kept");
    // 结算前重连仍读到合法草稿(窗口一的"结算前可读"合同)。Rust 的 abandon
    // 在驱动退出与 stop-unknown 结算之间没有让出点(tokio LIFO 让 driver 先行),
    // Python 可复现的"已退出未结算"瞬间在此不可交错;重连观测点因此取在
    // 停止决定之前,窗口二(message 提交前)的保留可读由 retained_window 用例
    // 确定性覆盖。注册在 spawn 之后同步完成,草稿必然仍由本进程持有。
    let mut reconnect = session.watch(WatchQuery::default()).unwrap();
    let snapshot = next_value(&mut reconnect).await;
    assert_eq!(snapshot["partials"].as_array().unwrap().len(), 1);
    assert_eq!(
        snapshot["partials"][0]["blocks"],
        json!([{"type": "text", "text": "kept"}])
    );
    let stopping = {
        let session = Arc::clone(&session);
        tokio::spawn(async move { session.cancel(CancelOptions::default()).await })
    };
    gate.release();
    // 停止结算 pending attempt 后草稿移除;迟到流不能复活已失效 handle。
    collect(&mut reconnect, |item| {
        item["type"] == "activity" && item["partials"] == json!([])
    })
    .await;
    stopping.await.unwrap().unwrap();
    let input_items = collect(&mut inputs, |item| item["type"] == "result").await;
    assert_eq!(submission.wait().await["status"], "cancelled");
    let cleared_at = input_items
        .iter()
        .rposition(|item| item["type"] == "snapshot")
        .unwrap();
    assert_eq!(input_items[cleared_at]["partial"], Value::Null);
}

#[tokio::test]
async fn retained_window_reconnect_before_message_commit() {
    let directory = tempfile::tempdir().unwrap();
    let parent_gate = Latch::latch();
    let child_gate = Latch::latch();
    let script = Script::new(vec![
        (
            PARENT,
            Lane::new(vec![
                Play::event(tool_call(&[(
                    "conversation_create",
                    json!({"key": "a", "target": "probe", "material": "find it"}).to_string(),
                )])),
                Play::streamed_with_gate(
                    vec![delta("text", "done-draft", None)],
                    &parent_gate,
                    Ending::Value(text_event("done")),
                ),
            ]),
        ),
        (
            CHILD,
            Lane::new(vec![Play::streamed_with_gate(
                vec![delta("text", "child-draft", None)],
                &child_gate,
                Ending::Value(tool_call(&[("end", r#"{"answer":"found"}"#.to_owned())])),
            )]),
        ),
    ]);
    let policy = Arc::new(Policy::default());
    let server = server_with(
        directory.path(),
        chat_channel(delegation_targets(), false),
        &script,
        &policy,
        vec![],
        8192,
    );
    let session = open(&server, "chat").await;
    let mut watched = session.watch(WatchQuery::default()).unwrap();
    let _ = next_value(&mut watched).await;
    let submission = session.submit("r1", "go").unwrap();
    let drafted = collect(&mut watched, |item| {
        item["type"] == "delta" && item["delta"]["text"] == "done-draft"
    })
    .await;
    let parent_ref = drafted.last().unwrap()["delta"]["requestRef"].clone();
    // 两个会话的草稿都由本进程实际持有(child 的 chunk 可能稍后一拍折入)。
    for _ in 0..300 {
        if session.activity(ActivityQuery::default()).unwrap()["partials"]
            .as_array()
            .is_some_and(|partials| partials.len() == 2)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        session.activity(ActivityQuery::default()).unwrap()["partials"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    // 释放 parent:plain 回答已采用但 child 未收束,消息未写(保留窗口二)。
    parent_gate.release();
    for _ in 0..300 {
        let view = session.activity(ActivityQuery::default()).unwrap();
        let completed = view["requests"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|row| row["status"] == "completed"));
        let retained = view["partials"].as_array().is_some_and(|partials| {
            partials
                .iter()
                .any(|partial| partial["requestRef"] == parent_ref)
        });
        if completed && retained {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let view = session.activity(ActivityQuery::default()).unwrap();
    assert!(
        view["requests"]
            .as_array()
            .unwrap()
            .iter()
            .any(|row| row["status"] == "completed")
    );
    let retained = view["partials"]
        .as_array()
        .unwrap()
        .iter()
        .find(|partial| partial["requestRef"] == parent_ref)
        .expect("the adopted plain answer keeps its draft until its message commits");
    assert_eq!(
        retained["blocks"],
        json!([{"type": "text", "text": "done-draft"}])
    );
    let mut reconnected = session.watch(WatchQuery::default()).unwrap();
    let snapshot = next_value(&mut reconnected).await;
    let retained: Vec<&Value> = snapshot["partials"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|partial| partial["requestRef"] == parent_ref)
        .collect();
    assert_eq!(retained.len(), 1);
    assert_eq!(
        retained[0]["blocks"],
        json!([{"type": "text", "text": "done-draft"}])
    );
    let mut inputs = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    let input_snapshot = next_value(&mut inputs).await;
    // 主 conversation 正文不混入 child 草稿。
    assert_eq!(
        input_snapshot["partial"],
        json!([{"type": "text", "text": "done-draft"}])
    );
    // child 收束后消息提交:先 message,再清除 partial 的 snapshot,后 result。
    child_gate.release();
    let input_items = collect(&mut inputs, |item| item["type"] == "result").await;
    let cleared_at = input_items
        .iter()
        .rposition(|item| item["type"] == "snapshot")
        .unwrap();
    assert_eq!(input_items[cleared_at]["partial"], Value::Null);
    let message = input_items
        .iter()
        .find(|item| item["type"] == "message")
        .unwrap();
    assert_eq!(message["message"]["responseRef"], parent_ref);
    let message_at = input_items
        .iter()
        .position(|item| item["type"] == "message")
        .unwrap();
    assert!(message_at < cleared_at);
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": "done"})
    );
    assert!(
        session
            .activity(ActivityQuery::default())
            .unwrap()
            .get("partials")
            .is_none()
    );
}

/// pending ask 的委派脚本:父 create → observe(wait) → message(ask) → plain
/// 完成;child 先 end 收束,再流式回答 ask。第二个 chunk 给本地唤醒第二次
/// 机会:ask 等待期的 state 锁竞争可能丢掉单次非阻塞唤醒(设计允许,序列号
/// 暴露丢失的 chunk),交付断言由其中一次成立。
fn ask_script() -> Arc<Script> {
    Script::new(vec![
        (
            PARENT,
            Lane::new(vec![
                Play::event(tool_call(&[(
                    "conversation_create",
                    json!({"key": "a", "target": "probe", "material": "find it"}).to_string(),
                )])),
                Play::event(tool_call(&[(
                    "conversation_observe",
                    r#"{"wait": true}"#.to_owned(),
                )])),
                Play::dynamic(|request| {
                    let id = last_child_id(request);
                    tool_call(&[(
                        "conversation_message",
                        json!({"mode": "ask", "conversationId": id, "content": "what?"})
                            .to_string(),
                    )])
                }),
                Play::text("done"),
            ]),
        ),
        (
            CHILD,
            Lane::new(vec![
                Play::event(tool_call(&[("end", r#"{"answer":"found"}"#.to_owned())])),
                Play::streamed(
                    vec![
                        delta("text", "ask-draft", None),
                        delta("text", "ask-draft", None),
                    ],
                    Ending::Value(text_event("from evidence")),
                ),
            ]),
        ),
    ])
}

#[tokio::test]
async fn pending_ask_authorizes_its_original_material() {
    // 场景一:pending ask 的草稿按其原模型与原材料闭包逐项授权,不等未来回执。
    let directory = tempfile::tempdir().unwrap();
    let policy = Arc::new(Policy::default());
    let server = server_with(
        directory.path(),
        chat_channel(delegation_targets(), false),
        &ask_script(),
        &policy,
        vec![],
        8192,
    );
    let session = open(&server, "chat").await;
    let mut watched = session.watch(WatchQuery::default()).unwrap();
    let _ = next_value(&mut watched).await;
    let submission = session.submit("r1", "go").unwrap();
    // 该 chunk 的交付即逐项授权发生点;内容本身在下方经 reads 断言。
    let _ask = collect(&mut watched, |item| {
        item["type"] == "delta" && item["delta"]["text"] == "ask-draft"
    })
    .await;
    let reads = policy.reads.lock().unwrap();
    assert!(reads.iter().any(|access| access.get("model").is_some()));
    assert!(reads.iter().any(|access| access.get("tool").is_some()));
    drop(reads);
    let mut inputs = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    let input_items = collect(&mut inputs, |item| item["type"] == "result").await;
    assert_eq!(submission.wait().await["status"], "completed");
    // ask 无对应 assistant 消息:采用后清除,input watch 不获 ask 预览。
    assert_eq!(delta_events(&input_items).len(), 0);
    assert!(
        session
            .activity(ActivityQuery::default())
            .unwrap()
            .get("partials")
            .is_none()
    );

    // 场景二(全新 session,镜像 Python 的第二个自建会话):业务照常完成后
    // 撤销 end 调用的材料读取权;排队中的 ask 预览在交付时按原 producer 闭包
    // 拒绝,已提交业务不变。
    let directory = tempfile::tempdir().unwrap();
    let policy = Arc::new(Policy::default());
    let server = server_with(
        directory.path(),
        chat_channel(delegation_targets(), false),
        &ask_script(),
        &policy,
        vec![],
        8192,
    );
    let session = open(&server, "chat").await;
    let mut watched = session.watch(WatchQuery::default()).unwrap();
    let _ = next_value(&mut watched).await;
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(submission.wait().await["status"], "completed");
    *policy.deny_end.lock().unwrap() = true;
    loop {
        match tokio::time::timeout(WAIT, watched.next())
            .await
            .expect("timeout")
        {
            None => panic!("stream ended before the revoked preview was refused"),
            Some(Ok(item)) => assert_ne!(item["type"], "delta"),
            Some(Err(error)) => {
                assert_eq!((error.code.as_str(), error.status), ("forbidden", 403));
                break;
            }
        }
    }
    exhausted(&mut watched).await;
}

#[tokio::test]
async fn delta_delivery_revocation_and_unknown_end_the_observation() {
    // 主体改变子项没有公开入口:Session 主体在装配时固定,Rust 侧由既有的
    // 固定 owner 核对测试(session::activity)覆盖同一 forbidden 代码路径。
    for (decision, code, status) in [
        (Decision::Deny, "forbidden", 403),
        (Decision::Unknown, "authorization-unavailable", 503),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let gate = Latch::latch();
        let script = Script::new(vec![(
            CHAT,
            Lane::new(vec![Play::streamed_with_gate(
                vec![delta("text", "secret", None)],
                &gate,
                Ending::Value(text_event("done")),
            )]),
        )]);
        let policy = Arc::new(Policy::default());
        let server = server_with(
            directory.path(),
            generation_channel(),
            &script,
            &policy,
            vec![],
            8192,
        );
        let session = open(&server, "gen").await;
        let mut watch = session.watch(WatchQuery::default()).unwrap();
        let _ = next_value(&mut watch).await;
        let submission = session.submit("r1", "go").unwrap();
        // 撤权只针对原 model 与原材料读取;基础 read 照常放行。
        *policy.model_sources.lock().unwrap() = Some(decision);
        loop {
            match tokio::time::timeout(WAIT, watch.next())
                .await
                .expect("timeout")
            {
                None => panic!("stream ended before refusal"),
                Some(Ok(item)) => assert_ne!(item["type"], "delta"),
                Some(Err(error)) => {
                    assert_eq!((error.code.as_str(), error.status), (code, status));
                    break;
                }
            }
        }
        gate.release();
        assert_eq!(submission.wait().await["status"], "completed");
        exhausted(&mut watch).await;
    }
}

#[tokio::test]
async fn thirty_two_notice_budget_counts_deltas_without_blocking() {
    // 额度:初始项加 40 个 chunk 超出 32 条;业务照常完成,观察以 slow-observer 结束。
    let directory = tempfile::tempdir().unwrap();
    let chunks: Vec<Value> = (0..40)
        .map(|index| delta("text", &format!("c{index:02}"), None))
        .collect();
    let script = Script::new(vec![(
        CHAT,
        Lane::new(vec![Play::streamed(
            chunks,
            Ending::Value(text_event("done")),
        )]),
    )]);
    let policy = Arc::new(Policy::default());
    let server = server_with(
        directory.path(),
        generation_channel(),
        &script,
        &policy,
        vec![],
        8192,
    );
    let session = open(&server, "gen").await;
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let _ = next_value(&mut watch).await;
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(submission.wait().await["status"], "completed");
    let error = next_error(&mut watch).await;
    assert_eq!((error.code.as_str(), error.status), ("slow-observer", 503));
    exhausted(&mut watch).await;

    // 正文预算同样一次结束:1MiB 草稿后再来一小块即溢出,业务不阻塞。
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![(
        CHAT,
        Lane::new(vec![Play::streamed(
            vec![
                delta("text", &"x".repeat(1024 * 1024), None),
                delta("text", "y", None),
            ],
            Ending::Fail("transport"),
        )]),
    )]);
    let policy = Arc::new(Policy::default());
    let server = server_with(
        directory.path(),
        generation_channel(),
        &script,
        &policy,
        vec![],
        8192,
    );
    let session = open(&server, "gen").await;
    let mut watch = session.watch(WatchQuery::default()).unwrap();
    let _ = next_value(&mut watch).await;
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(submission.wait().await["status"], "failed");
    let error = next_error(&mut watch).await;
    assert_eq!((error.code.as_str(), error.status), ("slow-observer", 503));
    exhausted(&mut watch).await;
}
