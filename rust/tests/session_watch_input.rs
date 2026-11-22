//! F11 input-state watch contract, exercised through the public Session API.
//! Each test names the design clauses it covers; messages, tool metadata and preview are out of scope.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Decision, Error, GenerationChannel,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay, ServerOptions, Session,
    ToolDefinition, WatchQuery, WatchStream, WorkflowChannel, WorkflowConfiguration,
    WorkflowContext, define_generation_channel, define_interactive_channel, define_loop_channel,
    define_tool, define_workflow_channel,
};
use tokio::sync::{Notify, Semaphore, mpsc};

const WAIT: Duration = Duration::from_secs(5);
const QUIET: Duration = Duration::from_millis(70);

struct Gate {
    started: Notify,
    release: Semaphore,
}
impl Default for Gate {
    fn default() -> Self {
        Self {
            started: Notify::new(),
            release: Semaphore::new(0),
        }
    }
}
impl Gate {
    async fn wait(&self) {
        tokio::time::timeout(WAIT, self.release.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    fn open(&self) {
        self.release.add_permits(1);
    }
}
struct ProtocolStep {
    value: Value,
    gate: Option<Arc<Gate>>,
}
#[derive(Default)]
struct Script {
    steps: Mutex<VecDeque<ProtocolStep>>,
    calls: AtomicUsize,
}
impl Script {
    fn push(&self, value: Value) {
        self.steps
            .lock()
            .unwrap()
            .push_back(ProtocolStep { value, gate: None });
    }
    fn held(&self, value: Value) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        self.steps.lock().unwrap().push_back(ProtocolStep {
            value,
            gate: Some(gate.clone()),
        });
        gate
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("scripted model call");
        Ok(Box::pin(futures_util::stream::once(async move {
            if let Some(gate) = step.gate {
                gate.started.notify_one();
                gate.wait().await;
            }
            Ok(step.value)
        })))
    }
}

#[derive(Default)]
struct Policy {
    mode: AtomicUsize, // 0 allow, 1 deny read, 2 unknown read, 3 unknown execute
    accesses: Mutex<Vec<Value>>,
    deny_tool: Mutex<Option<String>>,
}
impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = self.clone();
        Arc::new(move |access| {
            policy.accesses.lock().unwrap().push(access.clone());
            if access["action"] == "read"
                && policy
                    .deny_tool
                    .lock()
                    .unwrap()
                    .as_deref()
                    .is_some_and(|name| access["tool"]["name"] == json!(name))
            {
                return Decision::Deny;
            }
            match (
                policy.mode.load(Ordering::SeqCst),
                access["action"].as_str(),
            ) {
                (1, Some("read")) => Decision::Deny,
                (2, Some("read")) => Decision::Unknown,
                (3, Some("execute")) => Decision::Unknown,
                _ => Decision::Allow,
            }
        })
    }
    fn mode(&self, value: usize) {
        self.mode.store(value, Ordering::SeqCst);
    }
    /// 只拒某一工具的材料 read（消息前缀闭包的逐项撤权用）。
    fn deny_tool(&self, name: &str) {
        *self.deny_tool.lock().unwrap() = Some(name.to_owned());
    }
    fn actions(&self) -> Vec<Value> {
        self.accesses.lock().unwrap().clone()
    }
}

fn provider() -> Value {
    json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
        "auth":{"scheme":"bearer","credentialRef":"key"},
        "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]})
}
fn config() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe".into(),
        end: Some(
            json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]}),
        ),
        ..Default::default()
    }
}
fn chat() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main".into(),
        max_queued_inputs: Some(1),
        ..Default::default()
    })
    .unwrap()
    .into()
}
/// 同 chat 但可排队更多 next-step 输入：同一 claim 批多条消息的用例用。
fn chat_capacity(max_queued: u64) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main".into(),
        max_queued_inputs: Some(max_queued),
        ..Default::default()
    })
    .unwrap()
    .into()
}
fn chat_with_fetch() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main".into(),
        max_queued_inputs: Some(1),
        tools: Some(vec!["fetch".into()]),
        ..Default::default()
    })
    .unwrap()
    .into()
}
/// A tool whose committed `prepared` snapshot is inflated past the 64 KiB inline
/// limit, so it is persisted as a `preparedRef` artifact. The model wire stays
/// small (arguments carry only a size), which keeps the material read — not the
/// context budget — responsible for the artifact bytes.
fn fetch_tool() -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Read source".into(),
        parameters: json!({"type":"object","properties":{"size":{"type":"integer"}}}),
        parse: Some(Arc::new(|arguments| {
            let size = arguments["size"].as_u64().unwrap_or(0) as usize;
            Ok(json!({"blob": "x".repeat(size)}))
        })),
        execute: Arc::new(|_| Box::pin(async { Ok(json!({"stored": true})) })),
        to_model: None,
        sources: vec!["original-source".into()],
        replay: Replay::Safe,
    })
    .unwrap()
}
fn generation() -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Generate".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}
fn flow(
    advance: Advance,
    progress: Option<Arc<dyn Fn(&Value) -> Result<Value, Error> + Send + Sync>>,
) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![config()],
        initial: Arc::new(|_| Ok(json!({"seed": true}))),
        progress,
        advance,
        read_output: None,
        delegation: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}
fn loop_channel(advance: Advance) -> Channel {
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "loop".into(),
        version: "1".into(),
        interval_ms: 3_600_000,
        configurations: vec![config()],
        progress: None,
        initial: Arc::new(|_| Ok(json!({"seed": true}))),
        advance,
        read_output: None,
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        delegation: None,
    })
    .unwrap()
    .into()
}
fn server(
    path: &Path,
    channels: Vec<Channel>,
    script: &Arc<Script>,
    policy: &Arc<Policy>,
) -> AgentServer {
    server_with_tools(path, channels, vec![], script, policy)
}
fn server_with_tools(
    path: &Path,
    channels: Vec<Channel>,
    tools: Vec<ToolDefinition>,
    script: &Arc<Script>,
    policy: &Arc<Policy>,
) -> AgentServer {
    let authorize = policy.authorize();
    AgentServer::create(ServerOptions {
        data_dir: path.into(),
        channels,
        mcp_sources: Vec::new(),
        registered_tools: tools,
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(script.clone()),
    })
    .unwrap()
}
async fn open(owner: &AgentServer, channel: &str) -> Arc<Session> {
    owner
        .create_session(
            channel,
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace":"test","id":"alice"}),
            None,
        )
        .await
        .unwrap()
}
async fn open_named(owner: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    owner
        .create_session(channel, id, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap()
}
fn journal_records(
    dir: &Path,
    channel: &str,
    id: &str,
) -> std::collections::BTreeMap<String, Value> {
    let text = std::fs::read_to_string(dir.join(channel).join(format!("{id}.jsonl"))).unwrap();
    text.lines()
        .flat_map(|line| {
            serde_json::from_str::<Value>(line).unwrap()["changes"]
                .as_array()
                .unwrap()
                .clone()
        })
        .map(|change| {
            (
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            )
        })
        .collect()
}
/// One observed input's full event list, up to its own end.
async fn drain(stream: &mut WatchStream) -> Vec<Value> {
    let mut events = Vec::new();
    loop {
        match tokio::time::timeout(WAIT, stream.next()).await {
            Ok(Some(Ok(value))) => events.push(value),
            Ok(Some(Err(error))) => panic!("watch failed: {} {}", error.code, error.status),
            Ok(None) => return events,
            Err(_) => panic!("watch did not end"),
        }
    }
}
async fn event(stream: &mut WatchStream) -> Value {
    tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("watch event timeout")
        .expect("stream ended")
        .expect("watch failed")
}
async fn error(stream: &mut WatchStream) -> Error {
    tokio::time::timeout(WAIT, stream.next())
        .await
        .expect("watch error timeout")
        .expect("stream ended without its one error")
        .unwrap_err()
}
async fn ended(stream: &mut WatchStream) {
    assert!(
        tokio::time::timeout(WAIT, stream.next())
            .await
            .unwrap()
            .is_none()
    );
}
async fn quiet(stream: &mut WatchStream) {
    assert!(
        tokio::time::timeout(QUIET, stream.next()).await.is_err(),
        "unexpected input event"
    );
}
/// 读取到下一条 message 事件（跳过工具批前后的 head 推进 snapshot——开放
/// interactive 输入的 historyHead 随每次提交推进，是合法的公开 view 变化）。
async fn next_message(stream: &mut WatchStream) -> Value {
    loop {
        let event = event(stream).await;
        if event["type"] == "message" {
            return event;
        }
        assert_eq!(event["type"], "snapshot", "unexpected non-snapshot filler");
    }
}
async fn settled(session: &Arc<Session>, request: &str) -> Value {
    tokio::time::timeout(WAIT, session.submit(request, "input").unwrap().wait())
        .await
        .unwrap()
}
fn finish_advance() -> Advance {
    Arc::new(|_, context: WorkflowContext| {
        Box::pin(async move {
            context.finish(json!({"done": true}))?;
            Ok(())
        })
    })
}

// F11 watch §入口：互斥 scope、requestId 原格式校验；未知 input 先做基础 read 再 404。
#[tokio::test]
async fn validates_scope_and_reports_unknown_input_after_read() {
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(dir.path(), vec![chat()], &script, &policy);
    let session = open(&owner, "chat").await;
    let conflict = match session.watch(WatchQuery {
        conversation_id: Some("conversation:main"),
        request_id: Some("r1"),
    }) {
        Err(error) => error,
        Ok(_) => panic!("conflicting scopes must be rejected"),
    };
    assert_eq!(
        (conflict.code.as_str(), conflict.status),
        ("invalid-activity-scope", 400)
    );
    let invalid = match session.watch(WatchQuery {
        request_id: Some(""),
        ..Default::default()
    }) {
        Err(error) => error,
        Ok(_) => panic!("empty requestId must be rejected"),
    };
    assert_eq!(
        (invalid.code.as_str(), invalid.status),
        ("invalid-request-id", 400)
    );
    let mut unknown = session
        .watch(WatchQuery {
            request_id: Some("missing"),
            ..Default::default()
        })
        .unwrap();
    let before = policy
        .actions()
        .iter()
        .filter(|access| access["action"] == "read")
        .count();
    let failure = error(&mut unknown).await;
    assert_eq!(
        (failure.code.as_str(), failure.status),
        ("input-not-found", 404)
    );
    assert!(
        policy
            .actions()
            .iter()
            .filter(|access| access["action"] == "read")
            .count()
            > before
    );
    ended(&mut unknown).await;
    owner.close().await;
}

// F11 watch §事件：InputView 身份忽略 commitSeq，1 == 1.0、bool 与 number 不同；
// workflow cache 和调查候选的新 seq 不造进度；完成先 progress 再 result 并关闭。
#[tokio::test]
async fn workflow_progress_uses_public_json_identity_and_terminal_result_order() {
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    script.push(json!({"type":"result","text":"cached","stop":"stop"}));
    script.push(
        json!({"type":"result","text":"candidate","stop":"tools","toolCalls":[
            {"id":"candidate-end","name":"end","arguments":"{\"answer\":\"candidate\"}"}
        ]}),
    );
    let policy = Arc::new(Policy::default());
    let gate = Arc::new(Gate::default());
    let (stages_tx, mut stages_rx) = mpsc::unbounded_channel();
    let advance: Advance = {
        let gate = gate.clone();
        let stages_tx = stages_tx.clone();
        Arc::new(move |_, context: WorkflowContext| {
            let gate = gate.clone();
            let stages_tx = stages_tx.clone();
            Box::pin(async move {
                gate.started.notify_one();
                for (stage, value) in [(1, json!(1)), (2, json!(1.0))] {
                    gate.wait().await;
                    context.save(value)?;
                    stages_tx.send(stage).unwrap();
                }
                gate.wait().await;
                context.request("cached", "probe", Some("cache")).await?;
                stages_tx.send(3).unwrap();
                gate.wait().await;
                context
                    .investigate("candidate", "probe", Some("candidate"))
                    .await?;
                stages_tx.send(4).unwrap();
                gate.wait().await;
                context.save(json!(true))?;
                stages_tx.send(5).unwrap();
                gate.wait().await;
                context.finish(json!({"done": true}))?;
                stages_tx.send(6).unwrap();
                Ok(())
            })
        })
    };
    let progress: Arc<dyn Fn(&Value) -> Result<Value, Error> + Send + Sync> =
        Arc::new(|checkpoint| {
            let count = checkpoint["saved"]
                .as_object()
                .map_or(0, serde_json::Map::len);
            Ok(if count == 0 {
                Value::Null
            } else {
                checkpoint["saved"][count.to_string()].clone()
            })
        });
    let owner = server(
        dir.path(),
        vec![flow(advance, Some(progress))],
        &script,
        &policy,
    );
    let session = open(&owner, "flow").await;
    let submission = session.submit("r1", "hello").unwrap();
    tokio::time::timeout(WAIT, gate.started.notified())
        .await
        .unwrap();
    let mut watch = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    let initial = event(&mut watch).await;
    assert_eq!(initial["type"], "snapshot");
    assert_eq!(initial["input"]["requestId"], "r1");

    gate.open();
    assert_eq!(
        tokio::time::timeout(WAIT, stages_rx.recv()).await.unwrap(),
        Some(1)
    );
    let one = event(&mut watch).await;
    assert_eq!(one["type"], "progress");
    assert_ne!(one["type"], "message", "非 interactive 没有 message 事件");
    assert_eq!(one["input"]["progress"]["details"], 1);
    gate.open();
    assert_eq!(
        tokio::time::timeout(WAIT, stages_rx.recv()).await.unwrap(),
        Some(2)
    );
    quiet(&mut watch).await; // 1.0 equals 1; commitSeq alone is not observable progress.
    gate.open();
    assert_eq!(
        tokio::time::timeout(WAIT, stages_rx.recv()).await.unwrap(),
        Some(3)
    );
    quiet(&mut watch).await; // request cache commit is not an InputView change.
    gate.open();
    assert_eq!(
        tokio::time::timeout(WAIT, stages_rx.recv()).await.unwrap(),
        Some(4)
    );
    quiet(&mut watch).await; // investigation candidate commit is not an InputView change.
    gate.open();
    assert_eq!(
        tokio::time::timeout(WAIT, stages_rx.recv()).await.unwrap(),
        Some(5)
    );
    let changed = event(&mut watch).await;
    assert_eq!(changed["type"], "progress");
    assert_eq!(changed["input"]["progress"]["details"], true);
    gate.open();
    assert_eq!(
        tokio::time::timeout(WAIT, stages_rx.recv()).await.unwrap(),
        Some(6)
    );
    let terminal = event(&mut watch).await;
    assert_eq!(terminal["type"], "progress");
    assert_ne!(terminal["type"], "message");
    assert_eq!(terminal["input"]["status"], "completed");
    let result = event(&mut watch).await;
    assert_eq!(result["type"], "result");
    assert_ne!(result["type"], "message");
    assert_eq!(result["input"]["commitSeq"], terminal["input"]["commitSeq"]);
    ended(&mut watch).await;
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    owner.close().await;
}

// F11 watch §事件/范围：interactive 状态变化用 snapshot；queued 输入保持 requestId，
// claim/inclusion 不改绑到 current 或其他输入；完成结果按同 seq 关闭。
#[tokio::test]
async fn interactive_queued_input_keeps_identity_through_inclusion_and_terminal() {
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let first_gate = script.held(json!({"type":"result","text":"one","stop":"stop"}));
    let second_gate = script.held(json!({"type":"result","text":"two","stop":"stop"}));
    let policy = Arc::new(Policy::default());
    let owner = server(dir.path(), vec![chat()], &script, &policy);
    let session = open(&owner, "chat").await;
    let first = session.submit("r1", "first").unwrap();
    tokio::time::timeout(WAIT, first_gate.started.notified())
        .await
        .unwrap();
    let second = session.submit("r2", "second").unwrap();
    let mut watch = session
        .watch(WatchQuery {
            request_id: Some("r2"),
            ..Default::default()
        })
        .unwrap();
    let queued = event(&mut watch).await;
    assert_eq!(queued["type"], "snapshot");
    assert_eq!(queued["input"]["delivery"], "queued");
    // interactive 的状态事件显式带 partial: 本增量无真实预览，因此为 null，
    // 与 Python/TS 一致：已清除旧预览的消费者拿到值而不是缺字段。
    assert_eq!(queued["partial"], Value::Null);
    first_gate.open();
    assert_eq!(
        tokio::time::timeout(WAIT, first.wait()).await.unwrap()["status"],
        "completed"
    );
    tokio::time::timeout(WAIT, second_gate.started.notified())
        .await
        .unwrap();
    // promotion 批先交付 r2 自己的用户消息，再交同 seq 的 included snapshot。
    let included = loop {
        let update = event(&mut watch).await;
        if update["type"] == "message" {
            assert_eq!(update["input"]["requestId"], "r2");
            continue;
        }
        assert_eq!(update["type"], "snapshot");
        break update;
    };
    assert_eq!(included["input"]["requestId"], "r2");
    assert_eq!(included["input"]["delivery"], "included");
    assert_eq!(included["partial"], Value::Null);
    second_gate.open();
    assert_eq!(
        tokio::time::timeout(WAIT, second.wait()).await.unwrap()["status"],
        "completed"
    );
    let terminal = loop {
        let update = event(&mut watch).await;
        // 该批消息事件先于状态事件到达；状态循环只认 snapshot。
        if update["type"] == "message" {
            assert_eq!(update["input"]["requestId"], "r2");
            continue;
        }
        assert_eq!(update["type"], "snapshot");
        if update["input"]["status"] == "completed" {
            break update;
        }
    };
    assert_eq!(terminal["input"]["status"], "completed");
    assert_eq!(event(&mut watch).await["type"], "result");
    ended(&mut watch).await;

    // A's completed input remains addressable after current has moved to rewind branch B.
    let branch_a = session.view().unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let head = session.view().unwrap()["branch"]["head"]
        .as_str()
        .unwrap()
        .to_owned();
    let points = session.safe_points(Some(&branch_a), None, None).unwrap();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap();
    session
        .rewind("watch-old-a", point, &branch_a, &head)
        .unwrap();
    let branch_b = session.view().unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(branch_a, branch_b);
    let mut old = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    let old_snapshot = event(&mut old).await;
    assert_eq!(old_snapshot["type"], "snapshot");
    assert_eq!(old_snapshot["input"]["branchId"], branch_a);
    assert_eq!(event(&mut old).await["type"], "result");
    ended(&mut old).await;
    owner.close().await;
}

// F11 watch §逐项授权/退出：Deny、Unknown、close 均丢弃缓冲并终止；principal
// 在每次回调中保持注册主体，Rust Session 没有可变 principal/rebind API。
#[tokio::test]
async fn input_delivery_rechecks_read_and_close_invalidates_the_stream() {
    for (mode, expected) in [(1, "forbidden"), (2, "authorization-unavailable")] {
        let dir = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let gate = Arc::new(Gate::default());
        let (stage_tx, mut stage_rx) = mpsc::unbounded_channel();
        let advance: Advance = {
            let gate = gate.clone();
            Arc::new(move |_, context: WorkflowContext| {
                let gate = gate.clone();
                let stage_tx = stage_tx.clone();
                Box::pin(async move {
                    gate.started.notify_one();
                    gate.wait().await;
                    context.save(json!({"phase": 1}))?;
                    stage_tx.send(()).unwrap();
                    gate.wait().await;
                    context.finish(json!({"done": true}))?;
                    Ok(())
                })
            })
        };
        let owner = server(dir.path(), vec![flow(advance, None)], &script, &policy);
        let session = open(&owner, "flow").await;
        let _submission = session.submit("r1", "hello").unwrap();
        tokio::time::timeout(WAIT, gate.started.notified())
            .await
            .unwrap();
        let mut watch = session
            .watch(WatchQuery {
                request_id: Some("r1"),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(event(&mut watch).await["type"], "snapshot");
        policy.mode(mode);
        gate.open();
        stage_rx.recv().await.unwrap();
        let denied = error(&mut watch).await;
        assert_eq!(
            (denied.code.as_str(), denied.status),
            (expected, if mode == 1 { 403 } else { 503 })
        );
        ended(&mut watch).await;
        assert!(
            policy
                .actions()
                .iter()
                .filter(|a| a["action"] == "read")
                .all(|a| a["principal"] == json!({"namespace":"test","id":"alice"})),
            "authorization always uses the original current principal"
        );
        drop(watch);
        owner.close().await;
    }

    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(dir.path(), vec![chat()], &script, &policy);
    let session = open(&owner, "chat").await;
    let _watching_input = session.submit("r1", "held").unwrap();
    let mut watch = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    event(&mut watch).await;
    owner.close().await;
    let closed = error(&mut watch).await;
    assert_eq!(
        (closed.code.as_str(), closed.status),
        ("session-closed", 503)
    );
    ended(&mut watch).await;
}

// F11 watch §队列/drop：每次成功提交都占通知额度；第 33 条以 slow-observer 结束，
// drop 注销只释放观察，不影响后续提交。
#[tokio::test]
async fn slow_observer_is_bounded_and_drop_unregisters() {
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let gate = Arc::new(Gate::default());
    let (stage_tx, _stage_rx) = mpsc::unbounded_channel::<()>();
    let advance: Advance = {
        let gate = gate.clone();
        Arc::new(move |_, context: WorkflowContext| {
            let gate = gate.clone();
            let stage_tx = stage_tx.clone();
            Box::pin(async move {
                gate.started.notify_one();
                gate.wait().await;
                for index in 0..40 {
                    context.save(json!(index))?;
                    stage_tx.send(()).unwrap();
                }
                context.finish(json!({"done": true}))?;
                Ok(())
            })
        })
    };
    let progress: Arc<dyn Fn(&Value) -> Result<Value, Error> + Send + Sync> =
        Arc::new(|checkpoint| Ok(checkpoint["saved"].clone()));
    let owner = server(
        dir.path(),
        vec![flow(advance, Some(progress))],
        &script,
        &policy,
    );
    let session = open(&owner, "flow").await;
    let submission = session.submit("r1", "hello").unwrap();
    tokio::time::timeout(WAIT, gate.started.notified())
        .await
        .unwrap();
    let mut watch = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    event(&mut watch).await;
    gate.open();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    let slow = error(&mut watch).await;
    assert_eq!((slow.code.as_str(), slow.status), ("slow-observer", 503));
    ended(&mut watch).await;

    // A dropped observer is removed; no read callback is run from later commits.
    let another_gate = Arc::new(Gate::default());
    let (done_tx, mut done_rx) = mpsc::unbounded_channel::<()>();
    let advance: Advance = {
        let gate = another_gate.clone();
        Arc::new(move |_, context: WorkflowContext| {
            let gate = gate.clone();
            let done_tx = done_tx.clone();
            Box::pin(async move {
                gate.started.notify_one();
                gate.wait().await;
                context.save(json!(1))?;
                context.finish(json!({"done":true}))?;
                done_tx.send(()).unwrap();
                Ok(())
            })
        })
    };
    // A new service avoids reusing the first input-limit owner, while the same public watch implementation is exercised.
    let dir2 = tempfile::tempdir().unwrap();
    let owner2 = server(dir2.path(), vec![flow(advance, None)], &script, &policy);
    let second_session = owner2
        .create_session(
            "flow",
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace":"test","id":"alice"}),
            None,
        )
        .await
        .unwrap();
    let second_submission = second_session.submit("r1", "hello").unwrap();
    tokio::time::timeout(WAIT, another_gate.started.notified())
        .await
        .unwrap();
    let mut dropped = second_session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    event(&mut dropped).await;
    let before = policy
        .actions()
        .iter()
        .filter(|a| a["action"] == "read")
        .count();
    drop(dropped);
    another_gate.open();
    done_rx.recv().await.unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, second_submission.wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(
        policy
            .actions()
            .iter()
            .filter(|a| a["action"] == "read")
            .count(),
        before
    );
    owner2.close().await;
    owner.close().await;
}

// F11 watch §冷开与 kind：generation/loop 的 InputView 仍走原 requestId，冷开只读，
// 不重新派发或取得凭证；终态输入先 snapshot 再 result。
#[tokio::test]
async fn generation_loop_and_cold_input_watches_are_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    script.push(json!({"type":"result","text":"generated","stop":"stop"}));
    let policy = Arc::new(Policy::default());
    let owner = server(
        dir.path(),
        vec![generation(), loop_channel(finish_advance())],
        &script,
        &policy,
    );
    let generation_id = uuid::Uuid::new_v4().to_string();
    let generation_session = owner
        .create_session(
            "gen",
            &generation_id,
            json!({"namespace":"test","id":"alice"}),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        settled(&generation_session, "g1").await["status"],
        "completed"
    );
    let mut gen_watch = generation_session
        .watch(WatchQuery {
            request_id: Some("g1"),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(event(&mut gen_watch).await["type"], "snapshot");
    assert_eq!(event(&mut gen_watch).await["type"], "result");
    ended(&mut gen_watch).await;

    let loop_session = open(&owner, "loop").await;
    assert_eq!(settled(&loop_session, "l1").await["status"], "completed");
    let mut loop_watch = loop_session
        .watch(WatchQuery {
            request_id: Some("l1"),
            ..Default::default()
        })
        .unwrap();
    let first = event(&mut loop_watch).await;
    assert_eq!(first["type"], "snapshot");
    assert_eq!(first["input"]["requestId"], "l1");
    assert_eq!(event(&mut loop_watch).await["type"], "result");
    ended(&mut loop_watch).await;

    let journal = dir
        .path()
        .join("gen")
        .join(format!("{generation_id}.jsonl"));
    let persisted = std::fs::read(&journal).unwrap();
    drop(gen_watch);
    drop(loop_watch);
    drop(generation_session);
    drop(loop_session);
    owner.close().await;

    // Reopening the same durable input and watching it remains read-only.
    let cold_script = Arc::new(Script::default());
    let execute_before = policy
        .actions()
        .iter()
        .filter(|access| access["action"] == "execute")
        .count();
    let cold_owner = server(
        dir.path(),
        vec![generation(), loop_channel(finish_advance())],
        &cold_script,
        &policy,
    );
    let cold_session = cold_owner
        .create_session(
            "gen",
            &generation_id,
            json!({"namespace":"test","id":"alice"}),
            None,
        )
        .await
        .unwrap();
    let mut cold_watch = cold_session
        .watch(WatchQuery {
            request_id: Some("g1"),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(event(&mut cold_watch).await["type"], "snapshot");
    assert_eq!(event(&mut cold_watch).await["type"], "result");
    ended(&mut cold_watch).await;
    assert_eq!(cold_script.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        policy
            .actions()
            .iter()
            .filter(|access| access["action"] == "execute")
            .count(),
        execute_before
    );
    assert_eq!(std::fs::read(&journal).unwrap(), persisted);
    drop(cold_watch);
    cold_owner.close().await;
}

// F11 watch §1 MiB：预算口径与 Python/TS 一致——只计本次交付物化的临时正文副本
// （InputView 正文副本 + 材料读取保留的唯一 raw+decoded artifact 字节），不再叠加
// 已交付的身份基线。边界取自真实 artifact：prepared 快照超过 64 KiB 内联上限后
// 以 preparedRef 落盘，一份唯一 artifact 的 raw+decoded 约等于其两倍字节。
#[tokio::test]
async fn artifact_material_is_charged_at_the_real_one_mibibyte_boundary() {
    // 500 KiB 的 prepared ≈ 1000 KiB 保留，加上公开正文副本仍在 1 MiB 内；
    // 530 KiB ≈ 1061 KiB 已越界，因此同一路径必须立即以 slow-observer 结束。
    for (label, size, ends_slow) in [
        ("under", 500 * 1024usize, false),
        ("over", 530 * 1024usize, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let script = Arc::new(Script::default());
        script.push(
            json!({"type":"result","text":"","stop":"tools","toolCalls":[
                {"id":"c1","name":"fetch","arguments":json!({"size":size}).to_string()}
            ]}),
        );
        script.push(json!({"type":"result","text":"done","stop":"stop"}));
        let policy = Arc::new(Policy::default());
        let owner = server_with_tools(
            dir.path(),
            vec![chat_with_fetch()],
            vec![fetch_tool()],
            &script,
            &policy,
        );
        let session = open_named(&owner, "chat", &id).await;
        assert_eq!(settled(&session, "r1").await["status"], "completed");

        // The committed prepared snapshot really is artifact-backed.
        let saved = journal_records(dir.path(), "chat", &id);
        let call = saved.values().find(|call| call["name"] == "fetch").unwrap();
        let sha = call["prepared"]["preparedRef"].as_str().unwrap();
        let file = dir
            .path()
            .join("chat")
            .join(format!("{id}.artifacts"))
            .join(format!("{sha}.json"));
        let stored = std::fs::read(&file).unwrap().len();
        assert!(
            stored > 64 * 1024,
            "{label}: prepared must be a real artifact, got {stored}"
        );

        let mut watch = session
            .watch(WatchQuery {
                request_id: Some("r1"),
                ..Default::default()
            })
            .unwrap();
        if ends_slow {
            assert!(
                2 * stored > 1024 * 1024,
                "{label}: raw+decoded must exceed the bound"
            );
            let slow = error(&mut watch).await;
            assert_eq!((slow.code.as_str(), slow.status), ("slow-observer", 503));
            ended(&mut watch).await;
        } else {
            assert!(
                2 * stored <= 1024 * 1024,
                "{label}: raw+decoded must fit the bound"
            );
            let events = drain(&mut watch).await;
            let states: Vec<_> = events.iter().filter(|e| e["type"] != "message").collect();
            assert_eq!(
                states
                    .iter()
                    .map(|e| e["type"].as_str().unwrap())
                    .collect::<Vec<_>>(),
                vec!["snapshot", "result"]
            );
            assert_eq!(states[0]["input"]["status"], "completed");
            assert_eq!(states[0]["partial"], Value::Null);
            assert!(
                states[1].get("partial").is_none(),
                "the terminal result carries no preview field"
            );
        }
        owner.close().await;
    }
}

// F11 watch §逐项授权/预算：交付输入正文材料时真的读回原 artifact（而非内联值），
// 因此 retained_bytes>0 的物质路径被执行；删掉该 artifact 后同一读取必然失败。
#[tokio::test]
async fn input_material_reads_the_original_artifact_and_delivers_it() {
    let dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    script.push(
        json!({"type":"result","text":"","stop":"tools","toolCalls":[
            {"id":"c1","name":"fetch","arguments":json!({"size":200 * 1024}).to_string()}
        ]}),
    );
    script.push(json!({"type":"result","text":"done","stop":"stop"}));
    let policy = Arc::new(Policy::default());
    let owner = server_with_tools(
        dir.path(),
        vec![chat_with_fetch()],
        vec![fetch_tool()],
        &script,
        &policy,
    );
    let session = open_named(&owner, "chat", &id).await;
    assert_eq!(settled(&session, "r1").await["status"], "completed");
    let saved = journal_records(dir.path(), "chat", &id);
    let call = saved.values().find(|call| call["name"] == "fetch").unwrap();
    let sha = call["prepared"]["preparedRef"].as_str().unwrap();
    let file = dir
        .path()
        .join("chat")
        .join(format!("{id}.artifacts"))
        .join(format!("{sha}.json"));

    // The material is artifact-backed and the delivery authorizes it.
    let before = policy
        .actions()
        .iter()
        .filter(|a| a["action"] == "read")
        .count();
    let mut watch = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    let events = drain(&mut watch).await;
    let states: Vec<_> = events.iter().filter(|e| e["type"] != "message").collect();
    assert_eq!(states.len(), 2);
    assert_eq!(states[0]["input"]["status"], "completed");
    let reads = policy.actions();
    assert!(reads.len() > before);
    assert!(
        reads.iter().any(|a| a["action"] == "read"
            && a["sources"] == json!(["original-source"])
            && a["tool"]["name"] == "fetch"),
        "the prepared artifact's original sources are authorized"
    );

    // Removing the original artifact proves the material read is real: the same
    // delivery can no longer be prepared from an inline copy.
    std::fs::remove_file(&file).unwrap();
    let mut broken = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    let failure = error(&mut broken).await;
    assert_eq!(
        (failure.code.as_str(), failure.status),
        ("corrupt-session", 503)
    );
    ended(&mut broken).await;
    owner.close().await;
}

// F11 watch §事件：共享 steer 的每个已纳入输入得到自己的 InputView 与同一 turn
// 的结果；queued→included 不改绑 requestId。
#[tokio::test]
async fn shared_steer_inputs_keep_their_own_view_and_the_shared_turn_result() {
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let first_gate = script.held(json!({"type":"result","text":"one","stop":"stop"}));
    script.push(json!({"type":"result","text":"final","stop":"stop"}));
    let policy = Arc::new(Policy::default());
    let owner = server(dir.path(), vec![chat()], &script, &policy);
    let session = open(&owner, "chat").await;
    let main = session.submit("main", "one").unwrap();
    tokio::time::timeout(WAIT, first_gate.started.notified())
        .await
        .unwrap();
    let steer = session.steer("steer", "two").unwrap();
    let mut watch = session
        .watch(WatchQuery {
            request_id: Some("steer"),
            ..Default::default()
        })
        .unwrap();
    let queued = event(&mut watch).await;
    assert_eq!(queued["type"], "snapshot");
    assert_eq!(queued["input"]["requestId"], "steer");
    assert_eq!(queued["input"]["delivery"], "queued");
    assert_eq!(queued["partial"], Value::Null);

    first_gate.open();
    assert_eq!(
        tokio::time::timeout(WAIT, main.wait()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, steer.wait()).await.unwrap()["status"],
        "completed"
    );
    let events = drain(&mut watch).await;
    // An open input's public historyHead advances with each committed head, so
    // every real InputView change is its own snapshot; the terminal result ends it.
    assert!(events.len() >= 2);
    let (terminal, result) = events.split_at(events.len() - 1);
    assert_eq!(result[0]["type"], "result");
    let states: Vec<_> = terminal.iter().filter(|e| e["type"] != "message").collect();
    assert!(states.iter().all(|e| e["type"] == "snapshot"));
    // 共享 steer 收到同一 turn 的消息；每条消息事件都带着 steer 自己的 InputView。
    assert!(
        events.iter().any(|e| e["type"] == "message"),
        "the steer receives the shared turn's messages"
    );
    // Every event keeps this steer's own identity, never the canonical input's.
    assert!(events.iter().all(|e| e["input"]["requestId"] == "steer"));
    // The first state after queued is the inclusion into the shared turn.
    assert_eq!(states[0]["input"]["delivery"], "included");
    let completed = states.last().unwrap();
    assert_eq!(completed["input"]["status"], "completed");
    assert_eq!(
        completed["input"]["commitSeq"],
        result[0]["input"]["commitSeq"]
    );

    // Both inputs share the same turn and the same committed result.
    let main_view = session.find_input("main").unwrap().unwrap();
    let steer_view = session.find_input("steer").unwrap().unwrap();
    assert_eq!(steer_view["turnId"], main_view["turnId"]);
    assert_eq!(steer_view["output"], main_view["output"]);
    assert_eq!(completed["input"]["turnId"], main_view["turnId"]);
    assert_eq!(completed["input"]["output"], main_view["output"]);
    assert_eq!(result[0]["input"], completed["input"]);
    owner.close().await;
}

// F11 watch §状态优先级：被丢弃的输入先交 snapshot 再交同 seq result 并关流。
#[tokio::test]
async fn discarded_input_reports_its_terminal_state_and_ends() {
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let live_gate = script.held(json!({"type":"result","text":"live","stop":"stop"}));
    let policy = Arc::new(Policy::default());
    let owner = server(dir.path(), vec![chat()], &script, &policy);
    let session = open(&owner, "chat").await;
    let live = session.submit("live", "one").unwrap();
    tokio::time::timeout(WAIT, live_gate.started.notified())
        .await
        .unwrap();
    let queued = session.submit("queued", "two").unwrap();
    let mut watch = session
        .watch(WatchQuery {
            request_id: Some("queued"),
            ..Default::default()
        })
        .unwrap();
    let waiting = event(&mut watch).await;
    assert_eq!(waiting["type"], "snapshot");
    assert_eq!(waiting["input"]["delivery"], "queued");
    assert_eq!(waiting["partial"], Value::Null);

    // A cancel discards the still-queued next-turn input.
    session.cancel(Default::default()).await.unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, live.wait()).await.unwrap()["status"],
        "cancelled"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, queued.wait()).await.unwrap()["status"],
        "discarded"
    );
    let events = drain(&mut watch).await;
    let kinds: Vec<_> = events.iter().map(|e| e["type"].as_str().unwrap()).collect();
    assert_eq!(kinds, vec!["snapshot", "result"]);
    assert_eq!(events[0]["input"]["status"], "discarded");
    assert_eq!(events[0]["input"]["delivery"], "discarded");
    assert_eq!(events[0]["input"]["progress"]["phase"], "discarded");
    assert_eq!(events[1]["type"], "result");
    assert_eq!(events[1]["input"], events[0]["input"]);
    owner.close().await;
}

// F11 watch §状态优先级：blocked 是可恢复状态；快照后观察保持打开，不伪造 result。
#[tokio::test]
async fn blocked_input_snapshot_does_not_end_the_watch() {
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    policy.mode(3);
    let owner = server(
        dir.path(),
        vec![flow(finish_advance(), None)],
        &script,
        &policy,
    );
    let session = open(&owner, "flow").await;
    assert_eq!(settled(&session, "blocked").await["status"], "blocked");
    let mut watch = session
        .watch(WatchQuery {
            request_id: Some("blocked"),
            ..Default::default()
        })
        .unwrap();
    let snapshot = event(&mut watch).await;
    assert_eq!(snapshot["type"], "snapshot");
    assert_eq!(snapshot["input"]["status"], "blocked");
    quiet(&mut watch).await;
    drop(watch);
    owner.close().await;
}

// F11 watch §消息：同一 claim 批的多条消息按物理 index 升序一次交付，随后的
// 同 seq snapshot 清除 partial；终态 answer 批先消息后 snapshot+result 关流。
// 共享 steer 的每个输入用自己的 InputView 收同一 turn 消息。
#[tokio::test]
async fn claim_batch_messages_arrive_in_order_then_snapshot_then_result() {
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let gate = script.held(json!({"type":"result","text":"one","stop":"stop"}));
    script.push(json!({"type":"result","text":"final","stop":"stop"}));
    let policy = Arc::new(Policy::default());
    let owner = server(dir.path(), vec![chat_capacity(2)], &script, &policy);
    let session = open(&owner, "chat").await;
    let main = session.submit("r1", "hello").unwrap();
    tokio::time::timeout(WAIT, gate.started.notified())
        .await
        .unwrap();
    let s1 = session.steer("s1", "first").unwrap();
    let s2 = session.steer("s2", "second").unwrap();
    let mut watch = session
        .watch(WatchQuery {
            request_id: Some("s1"),
            ..Default::default()
        })
        .unwrap();
    let initial = event(&mut watch).await;
    assert_eq!(initial["type"], "snapshot");
    assert_eq!(initial["input"]["delivery"], "queued");

    gate.open();
    assert_eq!(
        tokio::time::timeout(WAIT, main.wait()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, s1.wait()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, s2.wait()).await.unwrap()["status"],
        "completed"
    );
    let events = drain(&mut watch).await;
    // 同一 claim 批的两条用户消息：同 commitSeq、物理 index 升序、各自内容；
    // 随后的同 seq snapshot 清除 partial 并已进入共享 turn。之后的提交只推进
    // 开放输入的 historyHead（合法的公开 view 变化，各自 snapshot），直到终态
    // answer 批先消息后同 seq snapshot+result 关流。
    assert_eq!(events[0]["type"], "message");
    assert_eq!(events[1]["type"], "message");
    let (a, b) = (&events[0], &events[1]);
    assert_eq!(a["input"]["commitSeq"], b["input"]["commitSeq"]);
    assert_eq!(a["message"]["role"], "user");
    assert_eq!(b["message"]["role"], "user");
    assert_eq!(a["message"]["content"], "first");
    assert_eq!(b["message"]["content"], "second");
    assert!(a["message"]["index"].as_u64().unwrap() < b["message"]["index"].as_u64().unwrap());
    let included = &events[2];
    assert_eq!(included["type"], "snapshot");
    assert_eq!(included["input"]["commitSeq"], a["input"]["commitSeq"]);
    assert_eq!(included["partial"], Value::Null);
    assert_eq!(included["input"]["delivery"], "included");
    // 终态组：answer 消息 → 同 seq completed snapshot → result（最后，无 partial）。
    let n = events.len();
    assert_eq!(events[n - 3]["type"], "message");
    let answer = &events[n - 3];
    assert_eq!(answer["message"]["role"], "assistant");
    assert_eq!(answer["message"]["content"], "final");
    let completed = &events[n - 2];
    assert_eq!(completed["type"], "snapshot");
    assert_eq!(completed["input"]["status"], "completed");
    assert_eq!(completed["partial"], Value::Null);
    assert_eq!(
        completed["input"]["commitSeq"],
        answer["input"]["commitSeq"]
    );
    let result = &events[n - 1];
    assert_eq!(result["type"], "result");
    assert!(result.get("partial").is_none());
    assert_eq!(result["input"], completed["input"]);
    // 每条事件都带着 s1 自己的 InputView；消息归属共享 turn；seq 单调不减。
    let turn = included["input"]["turnId"].clone();
    let mut previous_seq = 0u64;
    for event in &events {
        assert_eq!(event["input"]["requestId"], "s1");
        if event["type"] == "message" {
            assert_eq!(event["message"]["turnId"], turn);
        }
        let seq = event["input"]["commitSeq"].as_u64().unwrap();
        assert!(seq >= previous_seq);
        previous_seq = seq;
    }
    owner.close().await;
}

// F11 watch §消息：注册前历史不重放；claim 前该输入没有 turn，同对话其他
// turn 的消息不交付；claim 批只收自己的新消息，终态按同 seq 关流。
#[tokio::test]
async fn watch_replays_no_history_and_excludes_other_turn_messages() {
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let gate = script.held(json!({"type":"result","text":"one","stop":"stop"}));
    script.push(json!({"type":"result","text":"final","stop":"stop"}));
    let policy = Arc::new(Policy::default());
    let owner = server(dir.path(), vec![chat()], &script, &policy);
    let session = open(&owner, "chat").await;
    let main = session.submit("r1", "hello").unwrap();
    tokio::time::timeout(WAIT, gate.started.notified())
        .await
        .unwrap();
    let steer = session.steer("s1", "follow").unwrap();
    let mut watch = session
        .watch(WatchQuery {
            request_id: Some("s1"),
            ..Default::default()
        })
        .unwrap();
    let initial = event(&mut watch).await;
    assert_eq!(initial["type"], "snapshot");
    assert_eq!(initial["input"]["delivery"], "queued");

    gate.open();
    assert_eq!(
        tokio::time::timeout(WAIT, main.wait()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, steer.wait()).await.unwrap()["status"],
        "completed"
    );
    let events = drain(&mut watch).await;
    // 只有 claim 之后的批产生事件：round-1 的 assistant 消息（s1 那时还没有
    // turn）从未交付，注册前的接纳消息也不重放。第一条交付的就是 s1 自己的
    // claim 用户消息，随后的同 seq snapshot 清除 partial；中间的提交只推进
    // 开放输入的 historyHead（各自 snapshot）；终态批先消息后 snapshot+result。
    assert_eq!(events[0]["type"], "message");
    let claimed = &events[0];
    assert_eq!(claimed["message"]["role"], "user");
    assert_eq!(
        claimed["message"]["content"], "follow",
        "只有 s1 自己的 claim 消息被交付"
    );
    let included = &events[1];
    assert_eq!(included["type"], "snapshot");
    assert_eq!(
        included["input"]["commitSeq"],
        claimed["input"]["commitSeq"]
    );
    assert_eq!(included["input"]["delivery"], "included");
    assert_eq!(included["partial"], Value::Null);
    let n = events.len();
    let answer = &events[n - 3];
    assert_eq!(answer["type"], "message");
    assert_eq!(answer["message"]["role"], "assistant");
    assert_eq!(answer["message"]["turnId"], claimed["message"]["turnId"]);
    assert!(
        answer["message"]["index"].as_u64().unwrap()
            > claimed["message"]["index"].as_u64().unwrap()
    );
    let completed = &events[n - 2];
    assert_eq!(completed["type"], "snapshot");
    assert_eq!(completed["input"]["status"], "completed");
    assert_eq!(
        completed["input"]["commitSeq"],
        answer["input"]["commitSeq"]
    );
    assert_eq!(completed["partial"], Value::Null);
    assert_eq!(events[n - 1]["type"], "result");
    assert_eq!(events[n - 1]["input"], completed["input"]);
    // 恰好两条消息（claim + answer）；全部事件带 s1 身份。
    assert_eq!(events.iter().filter(|e| e["type"] == "message").count(), 2);
    for event in &events {
        assert_eq!(event["input"]["requestId"], "s1");
    }
    owner.close().await;
}

// F11 watch §逐项授权：每条消息交付都重新构造"不晚于该消息"的前缀闭包并重新
// 授权（同一 call 每条消息各问一次来源，不缓存）；中途逐项撤权只让该观察
// forbidden 一次，已提交业务不受影响。
#[tokio::test]
async fn each_message_reauthorizes_its_prefix_and_revocation_ends_once() {
    // (a) 全程放行：声明、回执、answer 三条消息各做一次 fetch 前缀 source read。
    {
        let dir = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let fetch_gate = script.held(
            json!({"type":"result","text":"","stop":"tools","toolCalls":[
            {"id":"c1","name":"fetch","arguments":"{\"size\":1024}"}]}),
        );
        let answer_gate = script.held(json!({"type":"result","text":"done","stop":"stop"}));
        let policy = Arc::new(Policy::default());
        let owner = server_with_tools(
            dir.path(),
            vec![chat_with_fetch()],
            vec![fetch_tool()],
            &script,
            &policy,
        );
        let session = open(&owner, "chat").await;
        session.submit("r1", "hello").unwrap();
        tokio::time::timeout(WAIT, fetch_gate.started.notified())
            .await
            .unwrap();
        let mut watch = session
            .watch(WatchQuery {
                request_id: Some("r1"),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(event(&mut watch).await["type"], "snapshot");
        let source_reads = |policy: &Policy| {
            policy
                .actions()
                .iter()
                .filter(|a| a["action"] == "read" && a["sources"] == json!(["original-source"]))
                .count()
        };
        fetch_gate.open();
        // call record 批先产生一个 head 推进 snapshot；声明消息随后交付。
        let before = source_reads(&policy);
        let declared = next_message(&mut watch).await;
        assert_eq!(declared["message"]["role"], "assistant");
        let after_declared = source_reads(&policy);
        assert!(
            after_declared > before,
            "the declaration message authorizes its prefix"
        );
        let cleared = event(&mut watch).await;
        assert_eq!(cleared["type"], "snapshot");
        assert_eq!(cleared["partial"], Value::Null);
        let receipt = next_message(&mut watch).await;
        assert_eq!(receipt["message"]["role"], "tool");
        let after_receipt = source_reads(&policy);
        assert!(
            after_receipt > after_declared,
            "the receipt message re-authorizes the closure"
        );
        answer_gate.open();
        let answered = next_message(&mut watch).await;
        assert_eq!(answered["message"]["role"], "assistant");
        let completed = event(&mut watch).await;
        assert_eq!(completed["type"], "snapshot");
        assert_eq!(completed["input"]["status"], "completed");
        assert_eq!(completed["partial"], Value::Null);
        assert_eq!(
            completed["input"]["commitSeq"],
            answered["input"]["commitSeq"]
        );
        let result = event(&mut watch).await;
        assert_eq!(result["type"], "result");
        ended(&mut watch).await;
        // answer 消息再次重新授权前缀闭包：逐条授权，不缓存 grants。
        assert!(
            source_reads(&policy) > after_receipt,
            "the answer message re-authorizes the closure"
        );
        owner.close().await;
    }
    // (b) 从一开始就撤 fetch 的材料 read：第一条消息交付 forbidden 一次。
    {
        let dir = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let fetch_gate = script.held(
            json!({"type":"result","text":"","stop":"tools","toolCalls":[
            {"id":"c1","name":"fetch","arguments":"{\"size\":1024}"}]}),
        );
        script.push(json!({"type":"result","text":"done","stop":"stop"}));
        let policy = Arc::new(Policy::default());
        let owner = server_with_tools(
            dir.path(),
            vec![chat_with_fetch()],
            vec![fetch_tool()],
            &script,
            &policy,
        );
        let session = open(&owner, "chat").await;
        let submission = session.submit("r1", "hello").unwrap();
        tokio::time::timeout(WAIT, fetch_gate.started.notified())
            .await
            .unwrap();
        let mut watch = session
            .watch(WatchQuery {
                request_id: Some("r1"),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(event(&mut watch).await["type"], "snapshot");
        fetch_gate.open();
        // 先放行声明消息交付（其前缀 read 成功）；随后只撤观察侧的来源 read——
        // 回执消息交付的前缀闭包在 poll 时被拒 → forbidden 一次后结束。执行
        // 已完成，不受观察撤权影响。
        let declared = next_message(&mut watch).await;
        assert_eq!(declared["message"]["role"], "assistant");
        policy.deny_tool("fetch");
        let failure = loop {
            match tokio::time::timeout(WAIT, watch.next()).await {
                Ok(Some(Err(error))) => break error,
                Ok(Some(Ok(_))) => continue,
                Ok(None) => panic!("the denial must end the stream"),
                Err(_) => panic!("watch delivery timed out"),
            }
        };
        assert_eq!((failure.code.as_str(), failure.status), ("forbidden", 403));
        ended(&mut watch).await;
        assert_eq!(
            tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
            "completed"
        );
        owner.close().await;
    }
}

// F11 watch §1 MiB：消息交付的前缀闭包物化副本计入预算——携带超大 preparedRef
// artifact 的消息第一条即 slow-observer，一次结束，业务终态不受影响。
#[tokio::test]
async fn message_material_budget_counts_prefix_closures() {
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let gate = script.held(
        json!({"type":"result","text":"","stop":"tools","toolCalls":[
        {"id":"c1","name":"fetch","arguments":json!({"size":530 * 1024}).to_string()}]}),
    );
    script.push(json!({"type":"result","text":"done","stop":"stop"}));
    let policy = Arc::new(Policy::default());
    let owner = server_with_tools(
        dir.path(),
        vec![chat_with_fetch()],
        vec![fetch_tool()],
        &script,
        &policy,
    );
    let session = open(&owner, "chat").await;
    let submission = session.submit("r1", "hello").unwrap();
    tokio::time::timeout(WAIT, gate.started.notified())
        .await
        .unwrap();
    let mut watch = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(event(&mut watch).await["type"], "snapshot");
    gate.open();
    // call record 批先产生 head 推进 snapshot；携带该 call 的第一条消息交付时
    // raw+decoded artifact 计入预算并越界，以一次 slow-observer 结束。
    let slow = loop {
        match tokio::time::timeout(WAIT, watch.next()).await {
            Ok(Some(Err(error))) => break error,
            Ok(Some(Ok(_))) => continue,
            Ok(None) => panic!("the observation must end with slow-observer"),
            Err(_) => panic!("watch delivery timed out"),
        }
    };
    assert_eq!((slow.code.as_str(), slow.status), ("slow-observer", 503));
    ended(&mut watch).await;
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    owner.close().await;
}

// F11 watch §组语义：消息交付的授权回调里重入接纳——本组（消息 + 同 seq
// snapshot）必须先完整交付，重入提交只进后续队列；业务不被观察阻塞。
#[tokio::test]
async fn a_reentrant_append_during_a_message_group_keeps_the_group_intact() {
    let dir = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let fetch_gate = script.held(
        json!({"type":"result","text":"","stop":"tools","toolCalls":[
        {"id":"c1","name":"fetch","arguments":"{\"size\":1024}"}]}),
    );
    // r2 的派发与 r1 的收尾都会消费脚本：两条同形文本让消费顺序无关紧要。
    script.push(json!({"type":"result","text":"done","stop":"stop"}));
    script.push(json!({"type":"result","text":"done","stop":"stop"}));
    let policy = Arc::new(Policy::default());
    let slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let reentered = Arc::new(AtomicUsize::new(0));
    let authorize: Authorize = {
        let slot = slot.clone();
        let reentered = reentered.clone();
        let policy = policy.clone();
        Arc::new(move |access| {
            policy.accesses.lock().unwrap().push(access.clone());
            if access["action"] == "read"
                && access["sources"] == json!(["original-source"])
                && reentered.fetch_add(1, Ordering::SeqCst) == 0
            {
                let session = slot.lock().unwrap().clone().unwrap();
                session.submit("r2", "go").unwrap();
            }
            Decision::Allow
        })
    };
    let owner = AgentServer::create(ServerOptions {
        data_dir: dir.path().into(),
        channels: vec![chat_with_fetch()],
        mcp_sources: Vec::new(),
        registered_tools: vec![fetch_tool()],
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(script.clone()),
    })
    .unwrap();
    let session = open_named(&owner, "chat", &id).await;
    let submission = session.submit("r1", "hello").unwrap();
    tokio::time::timeout(WAIT, fetch_gate.started.notified())
        .await
        .unwrap();
    *slot.lock().unwrap() = Some(Arc::clone(&session));
    let mut watch = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(event(&mut watch).await["type"], "snapshot");
    fetch_gate.open();
    // call record 批先产生 head 推进 snapshot；声明消息的 source read 里重入接纳。
    let declared = next_message(&mut watch).await;
    assert_eq!(declared["message"]["role"], "assistant");
    let cleared = event(&mut watch).await;
    assert_eq!(cleared["type"], "snapshot");
    assert_eq!(cleared["partial"], Value::Null);
    // 重入发生在该消息的 source read 里：同组 snapshot 仍以同一 seq 交付。
    assert!(
        reentered.load(Ordering::SeqCst) >= 1,
        "the append reentered the prefix read"
    );
    assert_eq!(
        cleared["input"]["commitSeq"],
        declared["input"]["commitSeq"]
    );
    // r2 的接纳批不进入 r1 的观察流；回执与终态组照常交付并关流。
    let receipt = next_message(&mut watch).await;
    assert_eq!(receipt["message"]["role"], "tool");
    let answer = next_message(&mut watch).await;
    assert_eq!(answer["message"]["role"], "assistant");
    let completed = event(&mut watch).await;
    assert_eq!(completed["type"], "snapshot");
    assert_eq!(completed["input"]["status"], "completed");
    assert_eq!(
        completed["input"]["commitSeq"],
        answer["input"]["commitSeq"]
    );
    let result = event(&mut watch).await;
    assert_eq!(result["type"], "result");
    ended(&mut watch).await;
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    // 重入接纳的 r2 照常完成：观察交付不阻塞业务。
    assert_eq!(
        session.find_input("r2").unwrap().unwrap()["status"],
        "completed"
    );
    owner.close().await;
}

// F11 watch §退出：close 从一组消息交付中途就使观察失效——已交付的组内事件
// 保留，剩余项与排队项全部丢弃，流以一次 session-closed 结束且不泄露终态。
#[tokio::test]
async fn close_during_a_message_group_ends_once_with_session_closed() {
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let fetch_gate = script.held(
        json!({"type":"result","text":"","stop":"tools","toolCalls":[
        {"id":"c1","name":"fetch","arguments":"{\"size\":1024}"}]}),
    );
    script.push(json!({"type":"result","text":"done","stop":"stop"}));
    let policy = Arc::new(Policy::default());
    let notify = Arc::new(Notify::new());
    let armed = Arc::new(AtomicUsize::new(0));
    let authorize: Authorize = {
        let notify = notify.clone();
        let armed = armed.clone();
        let policy = policy.clone();
        Arc::new(move |access| {
            policy.accesses.lock().unwrap().push(access.clone());
            if access["action"] == "read"
                && access["sources"] == json!(["original-source"])
                && armed.swap(1, Ordering::SeqCst) == 0
            {
                notify.notify_one();
            }
            Decision::Allow
        })
    };
    let owner = AgentServer::create(ServerOptions {
        data_dir: dir.path().into(),
        channels: vec![chat_with_fetch()],
        mcp_sources: Vec::new(),
        registered_tools: vec![fetch_tool()],
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(script.clone()),
    })
    .unwrap();
    let session = open_named(&owner, "chat", &uuid::Uuid::new_v4().to_string()).await;
    let submission = session.submit("r1", "hello").unwrap();
    tokio::time::timeout(WAIT, fetch_gate.started.notified())
        .await
        .unwrap();
    let mut watch = session
        .watch(WatchQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(event(&mut watch).await["type"], "snapshot");
    // close 按值取 server：closer 任务持有它的所有权，交付中的观察由 close 失效。
    let closer = tokio::spawn({
        let notify = notify.clone();
        async move {
            notify.notified().await;
            owner.close().await;
        }
    });
    fetch_gate.open();
    // 消息交付的 source read 触发 close；无论 close 落在交付前还是交付后，
    // 流都以一次 session-closed 结束，排队终态不泄露。
    let mut delivered = 0usize;
    loop {
        match tokio::time::timeout(WAIT, watch.next()).await {
            Ok(Some(Ok(value))) => {
                assert_ne!(
                    value["type"], "result",
                    "close must not leak the queued terminal"
                );
                delivered += 1;
            }
            Ok(Some(Err(error))) => {
                assert_eq!((error.code.as_str(), error.status), ("session-closed", 503));
                break;
            }
            Ok(None) => panic!("close must end the stream with its one error"),
            Err(_) => panic!("watch delivery timed out"),
        }
    }
    ended(&mut watch).await;
    assert!(
        delivered <= 2,
        "only the in-flight group's already-built events may remain"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    let _ = closer.await;
}
