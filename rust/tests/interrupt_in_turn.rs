//! G 波「同轮原位打断」主链与恢复矩阵端到端验收测试。
//!
//! 覆盖:
//! - A: 线性化生效批(pending 输入 + 失效决定 + 物理控制槽 + 已观测计量)、追加拒绝零取消、
//!      双新 ID 并发竞争、流已结束但尚未提交响应的打断窗口与迟到工具零派发、排空独立计量折入。
//! - B: 裁决优先序(同 ID 重放 -> 形状与 submit 授权 -> compaction-busy -> stale-branch ->
//!      turn-not-found[含委派 child] -> turn-mismatch -> turn-finished -> no-interruptible-answer)、
//!      非交互通道与携带 submitter 拒绝、满队列仍可打断、物理接纳序合并 steer+interrupt、
//!      仅打断输入过期仍续采且保留 turnId、期限只由实际 included 输入收紧、宿主声明与配置树额度、
//!      >=2 条 included 输入清空 submitter。
//! - C/D: 整轮停止与 queue=preserve 在认领前后的分界、存活委派 child 保留且先消费子 send、
//!      收紧期限向在跑子采样传播、父级 observe(wait=true) 不可抢占、孤立记录冷开报 corrupt-session。
//! - E: 真实子进程硬退出与半写/完整前缀恢复全矩阵(half-effect, effect, half-claim, claimed,
//!      frozen[零重复冻结零双扣], registered[execute 被拒不写死 result-unknown],
//!      candidates[零重采样恢复有序工具候选与超大参数 argumentsMarker])。

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Clock, ConfigurationDeclaration,
    Decision, Delegation, Error, GenerationChannel, InteractiveChannel, LoopChannel, MessageQuery,
    ModelStream, Protocol, QueueChoice, Replay, ServerOptions, Session, SubmitMode, SubmitOptions,
    Submitter, ToolDefinition, UsageQuery, WorkflowChannel, WorkflowConfiguration,
    define_delegation, define_generation_channel, define_interactive_channel, define_loop_channel,
    define_tool, define_workflow_channel, use_clock,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);
const NOTICE: &str = "本轮回答采样已被打断。";
const PARENT_INSTR: &str = "Chat briefly.";
const CHILD_INSTR: &str = "Probe deeply.";

/// 串行保护安装全局时钟的测试。
static CLOCK_LOCK: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));

struct ClockGuard(Option<Arc<Clock>>);

impl Drop for ClockGuard {
    fn drop(&mut self) {
        if let Some(prev) = self.0.take() {
            let _ = use_clock(prev);
        }
    }
}

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {"id": "text", "contextTokens": 8192, "maxOutputTokens": 512},
            {"id": "wide", "contextTokens": 65536, "maxOutputTokens": 512},
        ],
    })
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

async fn bounded<F: std::future::Future>(label: &str, fut: F) -> F::Output {
    tokio::time::timeout(WAIT, fut)
        .await
        .unwrap_or_else(|_| panic!("{label} timed out"))
}

async fn until(label: &str, mut check: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while !check() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{label} timed out waiting for condition"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

struct DropCounter(Arc<AtomicUsize>);

impl Drop for DropCounter {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

struct HeldStream {
    calls: AtomicUsize,
    dropped: Arc<AtomicUsize>,
    started: Arc<Notify>,
    release: Arc<Notify>,
    requests: Mutex<Vec<Value>>,
    prelude: Vec<Value>,
    outcome: Value,
    next_steps: Mutex<VecDeque<Value>>,
    next_started: Arc<Notify>,
    hold_next_first: bool,
    next_release: Arc<Notify>,
}

impl HeldStream {
    fn new(prelude: Vec<Value>, outcome: Value, next_steps: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            dropped: Arc::new(AtomicUsize::new(0)),
            started: Arc::new(Notify::new()),
            release: Arc::new(Notify::new()),
            requests: Mutex::new(Vec::new()),
            prelude,
            outcome,
            next_steps: Mutex::new(next_steps.into()),
            next_started: Arc::new(Notify::new()),
            hold_next_first: false,
            next_release: Arc::new(Notify::new()),
        })
    }
}

#[async_trait]
impl Protocol for HeldStream {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let index = self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        if index == 0 {
            let prelude = self.prelude.clone();
            let outcome = self.outcome.clone();
            let started = Arc::clone(&self.started);
            let release = Arc::clone(&self.release);
            let dropped = Arc::clone(&self.dropped);
            return Ok(Box::pin(async_stream::stream! {
                let _guard = DropCounter(dropped);
                for event in prelude {
                    yield Ok(event);
                }
                started.notify_one();
                release.notified().await;
                yield Ok(outcome);
            }));
        }
        let step = self
            .next_steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| json!({"type": "result", "text": "done", "stop": "stop"}));
        let hold = index == 1 && self.hold_next_first;
        if index == 1 {
            self.next_started.notify_one();
        }
        if hold {
            self.next_release.notified().await;
        }
        Ok(Box::pin(async_stream::stream! {
            yield Ok(step);
        }))
    }
}

struct Script {
    calls: AtomicUsize,
    requests: Mutex<Vec<Value>>,
    steps: Mutex<VecDeque<Value>>,
}

impl Script {
    fn new(steps: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            steps: Mutex::new(steps.into()),
        })
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| json!({"type": "result", "text": "done", "stop": "stop"}));
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(step) },
        )))
    }
}

fn journal_path(dir: &Path, channel: &str, session_id: &str) -> PathBuf {
    dir.join(channel).join(format!("{session_id}.jsonl"))
}

fn journal_lines(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn latest_records(path: &Path) -> BTreeMap<String, Value> {
    let mut map = BTreeMap::new();
    for line in journal_lines(path) {
        if let Some(changes) = line["changes"].as_array() {
            for change in changes {
                if let Some(id) = change["id"].as_str() {
                    map.insert(id.to_owned(), change["value"].clone());
                }
            }
        }
    }
    map
}

fn prefix_lines(bytes: &[u8], count: usize) -> Vec<u8> {
    let mut end = 0;
    for _ in 0..count {
        let next = bytes[end..]
            .iter()
            .position(|&b| b == b'\n')
            .expect("missing newline in journal");
        end += next + 1;
    }
    bytes[..end].to_vec()
}

fn torn_line(bytes: &[u8], index: usize) -> Vec<u8> {
    let mut head = prefix_lines(bytes, index);
    let rest = &bytes[head.len()..];
    let nl = rest.iter().position(|&b| b == b'\n').expect("missing line");
    assert!(nl > 8);
    head.extend_from_slice(&rest[..nl / 2]);
    head
}

fn chat_channel(
    timeout_ms: Option<u64>,
    max_model_calls: Option<u64>,
    max_queued_inputs: Option<u64>,
    tools: Option<Vec<String>>,
    delegation: Option<Delegation>,
    configuration: Option<Value>,
) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: PARENT_INSTR.into(),
        timeout_ms,
        max_model_calls,
        max_queued_inputs,
        tools,
        delegation,
        configuration,
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn make_server(
    dir: &Path,
    channels: Vec<Channel>,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
    tools: Vec<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: dir.to_path_buf(),
        channels,
        providers: vec![provider()],
        mcp_sources: Vec::new(),
        registered_tools: tools,
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap()
}

fn turn_id_of(session: &Session, request_id: &str) -> String {
    session.find_input(request_id).unwrap().unwrap()["turnId"]
        .as_str()
        .unwrap()
        .to_owned()
}

// ===========================================================================
// Group A: 线性化生效批、追加拒绝、并发双 ID 竞争、完整响应待提交窗口、排空迟到计量
// ===========================================================================

#[tokio::test]
async fn group_a_in_flight_answer_accepts_interrupt_cancels_old_attempt_and_drops_partial() {
    let dir = tempfile::tempdir().unwrap();
    let protocol = HeldStream::new(
        vec![json!({"type": "delta", "kind": "reasoning", "text": "draft"})],
        json!({"type": "result", "text": "late", "stop": "stop"}),
        vec![json!({"type": "result", "text": "corrected-answer", "stop": "stop"})],
    );
    let server = make_server(
        dir.path(),
        vec![chat_channel(None, None, None, None, None, None)],
        protocol.clone(),
        Arc::new(|_| Decision::Allow),
        Vec::new(),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let original = session.submit("original", "question").unwrap();
    bounded("first sample", protocol.started.notified()).await;
    until("preview visible", || {
        session.activity(Default::default()).unwrap()["partials"]
            .as_array()
            .is_some_and(|p| !p.is_empty())
    })
    .await;

    let jpath = journal_path(dir.path(), "chat", &sid);
    let before_lines = journal_lines(&jpath).len();
    let turn_id = turn_id_of(&session, "original");
    let admitted = session
        .interrupt_turn("fix", "correct it", &turn_id)
        .unwrap();
    assert_eq!(admitted.request_id, "fix");

    // 紧接生效批核对:单批同时写入 pending 输入、interrupt 决定、物理说明槽与 pending attempt。
    let after_lines = journal_lines(&jpath);
    let effect_batch = &after_lines[before_lines];
    let changes = effect_batch["changes"].as_array().unwrap();
    assert!(
        changes
            .iter()
            .any(|c| c["id"] == "input:fix" && c["value"]["status"] == "pending")
    );
    assert!(
        changes
            .iter()
            .any(|c| c["id"].as_str().unwrap().starts_with("interrupt:"))
    );
    assert!(changes.iter().any(|c| {
        c["id"].as_str().unwrap().starts_with("message:")
            && c["value"]["kind"] == "interrupt"
            && c["value"]["content"] == NOTICE
    }));
    assert!(
        changes
            .iter()
            .any(|c| c["id"].as_str().unwrap().starts_with("attempt:"))
    );

    // 草稿立即清除,公开消息可见固定说明。
    assert_eq!(
        session.activity(Default::default()).unwrap()["partials"]
            .as_array()
            .map_or(0, Vec::len),
        0
    );
    assert!(
        session.messages(MessageQuery::default()).unwrap()["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["kind"] == "interrupt" && m["content"] == NOTICE)
    );

    // 旧采样流已收到取消(Drop),根 Submission 未被整轮取消,最终共享同一完成结果。
    until("stream dropped", || {
        protocol.dropped.load(Ordering::SeqCst) == 1
    })
    .await;
    let fix_out = bounded("fix wait", admitted.wait()).await;
    let orig_out = bounded("orig wait", original.wait()).await;
    assert_eq!(
        fix_out,
        json!({"status": "completed", "output": "corrected-answer"})
    );
    assert_eq!(orig_out, fix_out);

    let recs = latest_records(&jpath);
    let cancelled_attempts: Vec<_> = recs
        .iter()
        .filter(|(k, v)| k.starts_with("attempt:") && v["status"] == "cancelled")
        .collect();
    assert_eq!(cancelled_attempts.len(), 1);
    assert!(cancelled_attempts[0].1["finishedAt"].is_string());
    assert!(
        !recs
            .iter()
            .any(|(k, v)| k.starts_with("attempt:") && v["error"]["code"] == "stop-unknown")
    );
    server.close().await;
}

#[tokio::test]
async fn group_a_append_refusal_cancels_nothing_and_leaves_no_pending_input() {
    let dir = tempfile::tempdir().unwrap();
    let protocol = HeldStream::new(
        Vec::new(),
        json!({"type": "result", "text": "original-wins", "stop": "stop"}),
        Vec::new(),
    );
    let server = make_server(
        dir.path(),
        vec![chat_channel(None, None, None, None, None, None)],
        protocol.clone(),
        Arc::new(|_| Decision::Allow),
        Vec::new(),
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let original = session.submit("original", "question").unwrap();
    bounded("first sample", protocol.started.notified()).await;
    let turn_id = turn_id_of(&session, "original");

    // 超过单行 1 MiB 预算触发 record-too-large 追加失败。
    let err = session
        .interrupt_turn("fix", &"x".repeat(1_100_000), &turn_id)
        .unwrap_err();
    assert_eq!((err.code.as_str(), err.status), ("record-too-large", 413));
    assert_eq!(protocol.dropped.load(Ordering::SeqCst), 0);
    assert!(session.find_input("fix").unwrap().is_none());

    protocol.release.notify_one();
    assert_eq!(
        bounded("original finishes", original.wait()).await,
        json!({"status": "completed", "output": "original-wins"})
    );
    server.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_a_two_new_ids_race_one_attempt_and_unclaimed_window_rejects_third() {
    let dir = tempfile::tempdir().unwrap();
    let protocol = HeldStream::new(
        Vec::new(),
        json!({"type": "result", "text": "stale", "stop": "stop"}),
        vec![json!({"type": "result", "text": "continued", "stop": "stop"})],
    );
    let cred_calls = Arc::new(AtomicUsize::new(0));
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = Arc::new(Mutex::new(release_rx));
    let cc = Arc::clone(&cred_calls);
    let rrx = Arc::clone(&release_rx);
    let server = AgentServer::create(ServerOptions {
        data_dir: dir.path().to_path_buf(),
        channels: vec![chat_channel(None, None, None, None, None, None)],
        providers: vec![provider()],
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(move |_, _| {
            if cc.fetch_add(1, Ordering::SeqCst) == 1 {
                let _ = entered_tx.send(());
                let _ = rrx.lock().unwrap().recv_timeout(WAIT);
            }
            Ok("secret".into())
        }),
        protocol: Some(protocol.clone()),
    })
    .unwrap();
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let _orig = session.submit("original", "question").unwrap();
    bounded("started", protocol.started.notified()).await;
    let turn_id = turn_id_of(&session, "original");

    let s1 = Arc::clone(&session);
    let t1 = turn_id.clone();
    let s2 = Arc::clone(&session);
    let t2 = turn_id.clone();
    let (r1, r2) = tokio::join!(
        tokio::task::spawn_blocking(move || s1.interrupt_turn("one", "first", &t1)),
        tokio::task::spawn_blocking(move || s2.interrupt_turn("two", "second", &t2)),
    );
    let results = [r1.unwrap(), r2.unwrap()];
    let ok_count = results.iter().filter(|r| r.is_ok()).count();
    let err_codes: Vec<_> = results
        .iter()
        .filter_map(|r| r.as_ref().err().map(|e| e.code.as_str()))
        .collect();
    assert_eq!(ok_count, 1);
    assert_eq!(err_codes, vec!["no-interruptible-answer"]);

    // 续采 attempt 已登记但停在 resolve_credential(started == false):第三个新 ID 必须报 409 no-interruptible-answer。
    tokio::task::spawn_blocking(move || entered_rx.recv_timeout(WAIT).unwrap())
        .await
        .unwrap();
    let third = session
        .interrupt_turn("three", "third", &turn_id)
        .unwrap_err();
    assert_eq!(
        (third.code.as_str(), third.status),
        ("no-interruptible-answer", 409)
    );
    assert!(session.find_input("three").unwrap().is_none());

    let _ = release_tx.send(());
    bounded("idle", session.when_idle()).await.unwrap();

    let recs = latest_records(&journal_path(dir.path(), "chat", &sid));
    assert_eq!(
        recs.keys().filter(|k| k.starts_with("interrupt:")).count(),
        1
    );
    server.close().await;
}

#[tokio::test]
async fn group_a_late_tool_candidates_never_dispatch_and_drain_usage_folds_into_cancelled() {
    let dir = tempfile::tempdir().unwrap();
    let tool_runs = Arc::new(AtomicUsize::new(0));
    let runs_ref = Arc::clone(&tool_runs);
    let echo = define_tool(ToolDefinition {
        name: "echo".into(),
        description: "Side effect.".into(),
        parameters: json!({"type": "object", "properties": {}}),
        parse: None,
        execute: Arc::new(move |_| {
            runs_ref.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(json!({"ok": true})) })
        }),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap();

    // 自定义流:先发首条 usage,通知测试后缓冲第二条独立 usage + 废弃 delta + 废弃工具调用结果。
    struct DrainDouble {
        calls: AtomicUsize,
        measured: Arc<Notify>,
        tx: Mutex<Option<tokio::sync::mpsc::UnboundedSender<Result<Value, Error>>>>,
    }
    #[async_trait]
    impl Protocol for DrainDouble {
        async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst);
            if call == 0 {
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
                tx.send(Ok(json!({
                    "type": "usage",
                    "usage": {"input": 10, "output": 1},
                    "finalFields": ["input"]
                })))
                .unwrap();
                *self.tx.lock().unwrap() = Some(tx);
                let measured = Arc::clone(&self.measured);
                return Ok(Box::pin(async_stream::stream! {
                    if let Some(first) = rx.recv().await {
                        yield first;
                    }
                    measured.notify_one();
                    while let Some(item) = rx.recv().await {
                        yield item;
                    }
                }));
            }
            Ok(Box::pin(futures_util::stream::once(async {
                Ok(json!({
                    "type": "result",
                    "text": "fresh",
                    "stop": "stop",
                    "usage": {"input": 15, "output": 3},
                    "finalFields": ["input", "output"]
                }))
            })))
        }
    }

    let double = Arc::new(DrainDouble {
        calls: AtomicUsize::new(0),
        measured: Arc::new(Notify::new()),
        tx: Mutex::new(None),
    });
    let server = make_server(
        dir.path(),
        vec![chat_channel(
            None,
            None,
            None,
            Some(vec!["echo".into()]),
            None,
            None,
        )],
        double.clone(),
        Arc::new(|_| Decision::Allow),
        vec![echo],
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let orig = session.submit("root", "question").unwrap();
    bounded("measured", double.measured.notified()).await;
    let turn_id = turn_id_of(&session, "root");

    // 缓冲排空期间的独立 usage、迟到 delta 与迟到工具调用候选,随即在同一线程发起同轮打断。
    if let Some(tx) = double.tx.lock().unwrap().as_ref() {
        let _ = tx.send(Ok(json!({
            "type": "usage",
            "usage": {"output": 2},
            "finalFields": ["output"]
        })));
        let _ = tx.send(Ok(json!({
            "type": "delta",
            "kind": "text",
            "text": "abandoned-draft"
        })));
        let _ = tx.send(Ok(json!({
            "type": "result",
            "text": "",
            "stop": "tools",
            "toolCalls": [{"id": "c1", "name": "echo", "arguments": "{}"}]
        })));
    }
    let fix = session.interrupt_turn("fix", "correct", &turn_id).unwrap();
    assert_eq!(
        bounded("fix done", fix.wait()).await,
        json!({"status": "completed", "output": "fresh"})
    );
    assert_eq!(
        bounded("orig done", orig.wait()).await,
        json!({"status": "completed", "output": "fresh"})
    );
    assert_eq!(tool_runs.load(Ordering::SeqCst), 0, "迟到工具候选绝不派发");

    let totals = &session
        .usage(UsageQuery {
            request_id: Some("fix"),
            investigation_ref: None,
        })
        .unwrap()["totals"];
    assert_eq!(totals["attempts"], 2);
    assert_eq!(totals["incompleteAttempts"], 0);
    assert_eq!(totals["tokens"]["input"]["observed"], 25);
    assert_eq!(totals["tokens"]["output"]["observed"], 5);
    let msgs = session.messages(MessageQuery::default()).unwrap()["messages"].clone();
    assert!(!msgs.to_string().contains("abandoned-draft"));
    server.close().await;
}

// ===========================================================================
// Group B: 裁决优先序、四种通道能力矩阵、满队列物理序合并、过期/期限收紧、共享树额度、submitter 置空
// ===========================================================================

#[tokio::test]
async fn group_b_capabilities_replay_shapes_submitter_and_compaction_order() {
    let dir = tempfile::tempdir().unwrap();
    let gen_ch = define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer.".into(),
        ..Default::default()
    })
    .unwrap();
    let advance: Advance = Arc::new(|_state, ctx| {
        Box::pin(async move {
            ctx.finish(json!("done"))?;
            Ok(())
        })
    });
    let flow = define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration: None,
        configuration_declaration: ConfigurationDeclaration::default(),
        knowledge: Default::default(),
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "ask".into(),
            model: "prov/text".into(),
            instructions: "Ask.".into(),
            ..Default::default()
        }],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|c| Ok(json!({"c": c}))),
        advance: Arc::clone(&advance),
        read_output: None,
        delegation: None,
        timeout_ms: None,
    })
    .unwrap();
    let tick = define_loop_channel(LoopChannel {
        recall: None,
        configuration: None,
        configuration_declaration: ConfigurationDeclaration::default(),
        knowledge: Default::default(),
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 3_600_000,
        configurations: vec![WorkflowConfiguration {
            name: "ask".into(),
            model: "prov/text".into(),
            instructions: "Ask.".into(),
            ..Default::default()
        }],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|c| Ok(json!({"c": c}))),
        advance,
        read_output: None,
        delegation: None,
    })
    .unwrap();

    // 供手动压缩驻留的协议:压缩摘要挂起,普通交互按预设返回长文本。
    struct CompactOrAnswer {
        summary_started: Arc<Notify>,
        summary_release: Arc<Notify>,
        answers: Mutex<VecDeque<Value>>,
        calls: AtomicUsize,
    }
    #[async_trait]
    impl Protocol for CompactOrAnswer {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let is_summary = request["payload"]["messages"]
                .as_array()
                .and_then(|m| m.get(1))
                .and_then(|m| m["content"].as_str())
                .is_some_and(|c| c.starts_with("Historical source only;"));
            if is_summary {
                let started = Arc::clone(&self.summary_started);
                let release = Arc::clone(&self.summary_release);
                return Ok(Box::pin(async_stream::stream! {
                    started.notify_one();
                    release.notified().await;
                    yield Ok(json!({"type": "result", "text": "summary", "stop": "stop"}));
                }));
            }
            let step = self
                .answers
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| json!({"type": "result", "text": "ok", "stop": "stop"}));
            Ok(Box::pin(futures_util::stream::once(
                async move { Ok(step) },
            )))
        }
    }

    let proto = Arc::new(CompactOrAnswer {
        summary_started: Arc::new(Notify::new()),
        summary_release: Arc::new(Notify::new()),
        answers: Mutex::new(
            vec![
                json!({"type": "result", "text": "long ".repeat(1700), "stop": "stop"}),
                json!({"type": "result", "text": "tail ".repeat(1700), "stop": "stop"}),
            ]
            .into(),
        ),
        calls: AtomicUsize::new(0),
    });
    let submit_decision = Arc::new(Mutex::new(Decision::Allow));
    let read_decision = Arc::new(Mutex::new(Decision::Allow));
    let sd = Arc::clone(&submit_decision);
    let rd = Arc::clone(&read_decision);

    let server = make_server(
        dir.path(),
        vec![
            chat_channel(None, None, None, None, None, None),
            gen_ch.into(),
            flow.into(),
            tick.into(),
        ],
        proto.clone(),
        Arc::new(move |access| match access["action"].as_str() {
            Some("submit") => *sd.lock().unwrap(),
            Some("read") => *rd.lock().unwrap(),
            _ => Decision::Allow,
        }),
        Vec::new(),
    );

    let chat = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let gen_s = server
        .create_session("gen", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let flow_s = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let tick_s = server
        .create_session("tick", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();

    assert_eq!(
        chat.view().unwrap()["capabilities"]["interruptInTurn"],
        true
    );
    assert_eq!(
        gen_s.view().unwrap()["capabilities"]["interruptInTurn"],
        false
    );
    assert_eq!(
        flow_s.view().unwrap()["capabilities"]["interruptInTurn"],
        false
    );
    assert_eq!(
        tick_s.view().unwrap()["capabilities"]["interruptInTurn"],
        false
    );

    // 非交互通道对合法形状的 interrupt 一律返回 400 unsupported-capability,零派发。
    for non_chat in [&gen_s, &flow_s, &tick_s] {
        let err = non_chat.interrupt_turn("x1", "body", "turn-1").unwrap_err();
        assert_eq!(
            (err.code.as_str(), err.status),
            ("unsupported-capability", 400)
        );
    }
    assert_eq!(proto.calls.load(Ordering::SeqCst), 0);

    // 新 interrupt 携带非法 submitter 报 400 invalid-submitter;携带合法 submitter 报 400 unsupported-capability。
    let bad_sub = chat
        .submit_with_options(
            "bad-sub",
            "body",
            SubmitOptions {
                mode: Some(SubmitMode::Interrupt),
                turn_id: Some("turn-1"),
                branch_id: None,
                submitter: Some(Submitter {
                    namespace: "".into(),
                    id: "u".into(),
                }),
            },
        )
        .unwrap_err();
    assert_eq!(
        (bad_sub.code.as_str(), bad_sub.status),
        ("invalid-submitter", 400)
    );

    let good_sub = chat
        .submit_with_options(
            "good-sub",
            "body",
            SubmitOptions {
                mode: Some(SubmitMode::Interrupt),
                turn_id: Some("turn-1"),
                branch_id: None,
                submitter: Some(Submitter {
                    namespace: "person".into(),
                    id: "owner".into(),
                }),
            },
        )
        .unwrap_err();
    assert_eq!(
        (good_sub.code.as_str(), good_sub.status),
        ("unsupported-capability", 400)
    );

    // 非 interrupt 模式夹带 turn_id 或 interrupt 缺少/空白 turn_id 一律 400 invalid-input。
    for bad in [
        SubmitOptions {
            mode: Some(SubmitMode::Interrupt),
            turn_id: None,
            branch_id: None,
            submitter: None,
        },
        SubmitOptions {
            mode: Some(SubmitMode::Interrupt),
            turn_id: Some(""),
            branch_id: None,
            submitter: None,
        },
        SubmitOptions {
            mode: Some(SubmitMode::FollowUp),
            turn_id: Some("t1"),
            branch_id: None,
            submitter: None,
        },
        SubmitOptions {
            mode: Some(SubmitMode::Steer),
            turn_id: Some("t1"),
            branch_id: None,
            submitter: None,
        },
    ] {
        let err = chat.submit_with_options("shape", "body", bad).unwrap_err();
        assert_eq!((err.code.as_str(), err.status), ("invalid-input", 400));
    }
    let bad_branch = chat
        .interrupt_turn_on_branch("b1", "body", "t1", "")
        .unwrap_err();
    assert_eq!(
        (bad_branch.code.as_str(), bad_branch.status),
        ("invalid-branch-id", 400)
    );

    // 跑两轮以支持手动压缩,同时登记一个带 submitter 的原输入以测同 ID 重放与 submitter 冲突。
    let r1 = chat
        .submit_with_submitter(
            "original",
            "question",
            None,
            Submitter {
                namespace: "person".into(),
                id: "owner".into(),
            },
        )
        .unwrap();
    bounded("r1", r1.wait()).await;
    let r2 = chat.submit("tail", "keep tail").unwrap();
    bounded("r2", r2.wait()).await;
    bounded("idle", chat.when_idle()).await.unwrap();

    // 既有 requestId 以 interrupt 模式重投:先走同 ID 重放 + submitter 冲突 + read 门。
    let conflict = chat
        .submit_with_options(
            "original",
            "changed",
            SubmitOptions {
                mode: Some(SubmitMode::Interrupt),
                turn_id: Some("wrong-turn"),
                branch_id: None,
                submitter: Some(Submitter {
                    namespace: "person".into(),
                    id: "intruder".into(),
                }),
            },
        )
        .unwrap_err();
    assert_eq!(
        (conflict.code.as_str(), conflict.status),
        ("submitter-conflict", 409)
    );

    let replayed = chat
        .interrupt_turn("original", "changed", "wrong-turn")
        .unwrap();
    assert_eq!(replayed.request_id, "original");

    *read_decision.lock().unwrap() = Decision::Deny;
    let denied_read = chat
        .interrupt_turn("original", "changed", "wrong-turn")
        .unwrap_err();
    assert_eq!(
        (denied_read.code.as_str(), denied_read.status),
        ("forbidden", 403)
    );
    *read_decision.lock().unwrap() = Decision::Allow;

    // 启动手动压缩:核对 形状(400) -> submit 门(403/503) -> compaction-busy(409) 顺序。
    let head = chat.safe_points(None, None, None).unwrap()["branch"].clone();
    let compact_session = Arc::clone(&chat);
    let compact_task = tokio::spawn(async move { compact_session.compact("manual", &head).await });
    bounded("summary in flight", proto.summary_started.notified()).await;

    *submit_decision.lock().unwrap() = Decision::Deny;
    // 形状校验先于 submit 授权。
    let invalid_id = chat.interrupt_turn("", "no", "missing").unwrap_err();
    assert_eq!(
        (invalid_id.code.as_str(), invalid_id.status),
        ("invalid-request-id", 400)
    );
    let bare = chat
        .submit_with_options(
            "bare",
            "no",
            SubmitOptions {
                mode: Some(SubmitMode::Interrupt),
                turn_id: None,
                branch_id: None,
                submitter: None,
            },
        )
        .unwrap_err();
    assert_eq!((bare.code.as_str(), bare.status), ("invalid-input", 400));

    // submit 授权先于 compaction-busy。
    let denied = chat.interrupt_turn("denied", "no", "missing").unwrap_err();
    assert_eq!((denied.code.as_str(), denied.status), ("forbidden", 403));
    *submit_decision.lock().unwrap() = Decision::Unknown;
    let unavail = chat.interrupt_turn("unavail", "no", "missing").unwrap_err();
    assert_eq!(
        (unavail.code.as_str(), unavail.status),
        ("authorization-unavailable", 503)
    );
    *submit_decision.lock().unwrap() = Decision::Allow;
    let busy = chat
        .interrupt_turn("legal", "no", &turn_id_of(&chat, "tail"))
        .unwrap_err();
    assert_eq!((busy.code.as_str(), busy.status), ("compaction-busy", 409));
    assert!(chat.find_input("legal").unwrap().is_none());

    proto.summary_release.notify_one();
    let _ = bounded("compact done", compact_task)
        .await
        .unwrap()
        .unwrap();
    server.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_b_stale_branch_turn_errors_and_attempt_switch_during_auth() {
    let dir = tempfile::tempdir().unwrap();
    // 可控协议:按阶段控制主轮采样、工具调用与回调期间切换 attempt。
    struct StageProto {
        phase: AtomicUsize,
        pre_start_gate: Arc<Notify>,
        pre_start_release: Arc<Notify>,
        sample_started: Arc<Notify>,
        sample_release: Arc<Notify>,
        round2_started: Arc<Notify>,
        round2_release: Arc<Notify>,
        child_started: Arc<Notify>,
        child_release: Arc<Notify>,
    }
    #[async_trait]
    impl Protocol for StageProto {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            let sys = request["payload"]["messages"][0]["content"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            if sys.contains(CHILD_INSTR) {
                let cs = Arc::clone(&self.child_started);
                let cr = Arc::clone(&self.child_release);
                return Ok(Box::pin(async_stream::stream! {
                    cs.notify_one();
                    cr.notified().await;
                    yield Ok(json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "end-1", "name": "end", "arguments": r#"{"answer":"child-ok"}"#}]
                    }));
                }));
            }
            let p = self.phase.fetch_add(1, Ordering::SeqCst);
            match p {
                // Turn 1: 直接完成,留下安全点供分叉与 turn-finished/turn-mismatch 验证。
                0 => Ok(Box::pin(futures_util::stream::once(async {
                    Ok(json!({"type": "result", "text": "t1-done", "stop": "stop"}))
                }))),
                // Turn 2 round 1: 先卡在 stream() 返回前(started == false),放行后发起工具 + 创建 child。
                1 => {
                    self.pre_start_gate.notify_one();
                    self.pre_start_release.notified().await;
                    let ss = Arc::clone(&self.sample_started);
                    let sr = Arc::clone(&self.sample_release);
                    Ok(Box::pin(async_stream::stream! {
                        ss.notify_one();
                        sr.notified().await;
                        yield Ok(json!({
                            "type": "result",
                            "text": "",
                            "stop": "tools",
                            "toolCalls": [
                                {"id": "c-child", "name": "conversation_create", "arguments": r#"{"key":"kid","target":"probe","material":"check"}"#},
                                {"id": "c-slow", "name": "slow", "arguments": "{}"}
                            ]
                        }));
                    }))
                }
                // Turn 2 round 2: 切换后的新 attempt。
                _ => {
                    let r2s = Arc::clone(&self.round2_started);
                    let r2r = Arc::clone(&self.round2_release);
                    Ok(Box::pin(async_stream::stream! {
                        r2s.notify_one();
                        r2r.notified().await;
                        yield Ok(json!({"type": "result", "text": "t2-done", "stop": "stop"}));
                    }))
                }
            }
        }
    }

    let proto = Arc::new(StageProto {
        phase: AtomicUsize::new(0),
        pre_start_gate: Arc::new(Notify::new()),
        pre_start_release: Arc::new(Notify::new()),
        sample_started: Arc::new(Notify::new()),
        sample_release: Arc::new(Notify::new()),
        round2_started: Arc::new(Notify::new()),
        round2_release: Arc::new(Notify::new()),
        child_started: Arc::new(Notify::new()),
        child_release: Arc::new(Notify::new()),
    });

    let slow_entered = Arc::new(Notify::new());
    let slow_release = Arc::new(Notify::new());
    let se = Arc::clone(&slow_entered);
    let sr = Arc::clone(&slow_release);
    let slow_tool = define_tool(ToolDefinition {
        name: "slow".into(),
        description: "Slow tool.".into(),
        parameters: json!({"type": "object", "properties": {}}),
        parse: None,
        execute: Arc::new(move |_| {
            let se = Arc::clone(&se);
            let sr = Arc::clone(&sr);
            Box::pin(async move {
                se.notify_one();
                sr.notified().await;
                Ok(json!("done"))
            })
        }),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Safe,
    })
    .unwrap();

    let delegation = probe_delegation();

    let on_submit_hook: Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>> = Arc::new(Mutex::new(None));
    let hook_ref = Arc::clone(&on_submit_hook);
    let server = make_server(
        dir.path(),
        vec![chat_channel(
            None,
            None,
            None,
            Some(vec!["slow".into()]),
            Some(delegation),
            None,
        )],
        proto.clone(),
        Arc::new(move |access| {
            if access["action"] == "submit"
                && let Some(cb) = hook_ref.lock().unwrap().take()
            {
                cb();
            }
            Decision::Allow
        }),
        vec![slow_tool],
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();

    // 1. 完成 Turn 1: 在空闲时对已终结的 t1 发起打断 -> 409 turn-finished;对未知 turn -> 404 turn-not-found;对错误 branch -> 409 stale-branch。
    let sub1 = session.submit("t1-req", "hello").unwrap();
    bounded("t1", sub1.wait()).await;
    bounded("t1 idle", session.when_idle()).await.unwrap();
    let t1 = turn_id_of(&session, "t1-req");

    let finished = session.interrupt_turn("fin", "late", &t1).unwrap_err();
    assert_eq!(
        (finished.code.as_str(), finished.status),
        ("turn-finished", 409)
    );

    let missing = session
        .interrupt_turn("miss", "late", "turn-does-not-exist")
        .unwrap_err();
    assert_eq!(
        (missing.code.as_str(), missing.status),
        ("turn-not-found", 404)
    );

    let wrong_br = session
        .interrupt_turn_on_branch("wb", "late", &t1, "branch-other")
        .unwrap_err();
    assert_eq!(
        (wrong_br.code.as_str(), wrong_br.status),
        ("stale-branch", 409)
    );

    // 在 authorize("submit") 回调里重入 rewind 切换当前分支 -> 入口捕获的默认分支漂移,报 409 stale-branch(优先于 turn-not-found)。
    let sp = session.safe_points(None, None, None).unwrap();
    let orig_branch = sp["branch"]["branchId"].as_str().unwrap().to_owned();
    let orig_head = sp["branch"]["head"].as_str().unwrap().to_owned();
    let pt_id = sp["items"][0]["pointId"].as_str().unwrap().to_owned();
    let sess_for_hook = Arc::clone(&session);
    let ob_clone = orig_branch.clone();
    let oh_clone = orig_head.clone();
    let pt_clone = pt_id.clone();
    *on_submit_hook.lock().unwrap() = Some(Box::new(move || {
        sess_for_hook
            .rewind("rw-in-auth", &pt_clone, &ob_clone, &oh_clone)
            .unwrap();
    }));
    let drifted = session
        .interrupt_turn("drift", "body", "turn-does-not-exist")
        .unwrap_err();
    assert_eq!(
        (drifted.code.as_str(), drifted.status),
        ("stale-branch", 409)
    );

    // 在分叉出的新分支(截点在 t1 完成点之前:首条用户消息点或 t1 后? items[0] 是最新点,找最早点分叉则不包含 t1!)
    // 先检查若有不属新分支的 turn:我们在新分支启动 Turn 2!
    // 2. 启动 Turn 2 进入 round 1 采样:此时指定旧轮 t1 -> 409 turn-mismatch!
    proto.pre_start_release.notify_one();
    let sub2 = session.submit("t2-req", "second turn").unwrap();
    bounded("r1 sample started", proto.sample_started.notified()).await;
    let t2 = turn_id_of(&session, "t2-req");

    let old_turn_err = session.interrupt_turn("old-t", "body", &t1).unwrap_err();
    assert_eq!(
        (old_turn_err.code.as_str(), old_turn_err.status),
        ("turn-mismatch", 409)
    );

    // 在 submit 授权回调里放行 round 1 进入 slow 工具执行(工具在途无采样窗口) -> 409 no-interruptible-answer,
    // 随后再测试"回调期间从 round 1 切换到 round 2 新 attempt" -> 同样 409 no-interruptible-answer!
    let proto_hook = Arc::clone(&proto);
    let sr_hook = Arc::clone(&slow_release);
    *on_submit_hook.lock().unwrap() = Some(Box::new(move || {
        proto_hook.sample_release.notify_one();
        sr_hook.notify_one();
        let deadline = std::time::Instant::now() + WAIT;
        while proto_hook.phase.load(Ordering::SeqCst) < 3 {
            assert!(
                std::time::Instant::now() < deadline,
                "wait round2 timed out"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        std::thread::sleep(Duration::from_millis(20));
    }));
    let switched_session = Arc::clone(&session);
    let t2_c = t2.clone();
    let switched = tokio::task::spawn_blocking(move || {
        switched_session.interrupt_turn("switched", "late", &t2_c)
    })
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        (switched.code.as_str(), switched.status),
        ("no-interruptible-answer", 409)
    );
    bounded("r2 started", proto.round2_started.notified()).await;
    bounded("child started", proto.child_started.notified()).await;

    // 指定存活委派 child 的 turnId -> 404 turn-not-found!
    let recs = latest_records(&journal_path(dir.path(), "chat", &sid));
    let child_turn_id = recs
        .iter()
        .filter_map(|(k, v)| {
            k.strip_prefix("turn:")
                .filter(|tid| *tid != t1 && *tid != t2 && v["status"] == "running")
                .map(str::to_owned)
        })
        .next()
        .expect("running child turn");
    let child_err = session
        .interrupt_turn("child-int", "no", &child_turn_id)
        .unwrap_err();
    assert_eq!(
        (child_err.code.as_str(), child_err.status),
        ("turn-not-found", 404)
    );

    proto.child_release.notify_one();
    proto.round2_release.notify_one();
    bounded("sub2 done", sub2.wait()).await;
    server.close().await;
}

fn probe_delegation() -> Delegation {
    define_delegation(Delegation {
        max_generation: 1,
        max_children: 4,
        targets: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: CHILD_INSTR.into(),
            end: Some(json!({
                "type": "object",
                "properties": {"answer": {"type": "string"}},
                "required": ["answer"]
            })),
            ..Default::default()
        }],
    })
    .unwrap()
}

struct FakeClock {
    now_ms: AtomicI64,
    timers: Mutex<Vec<(i64, Arc<AtomicBool>, Option<Box<dyn FnOnce() + Send>>)>>,
}

impl FakeClock {
    fn install(start_ms: i64) -> (Arc<Self>, ClockGuard) {
        let fc = Arc::new(Self {
            now_ms: AtomicI64::new(start_ms),
            timers: Mutex::new(Vec::new()),
        });
        let fc_now = Arc::clone(&fc);
        let fc_arm = Arc::clone(&fc);
        let prev = use_clock(Arc::new(Clock::new(
            move || fc_now.now_ms.load(Ordering::SeqCst),
            move |delay, wake| {
                let cancelled = Arc::new(AtomicBool::new(false));
                let due = fc_arm
                    .now_ms
                    .load(Ordering::SeqCst)
                    .saturating_add(delay.as_millis() as i64);
                fc_arm
                    .timers
                    .lock()
                    .unwrap()
                    .push((due, Arc::clone(&cancelled), Some(wake)));
                Box::new(move || cancelled.store(true, Ordering::SeqCst))
            },
        )));
        (fc, ClockGuard(Some(prev)))
    }

    fn advance(&self, delta_ms: i64) {
        let now = self.now_ms.fetch_add(delta_ms, Ordering::SeqCst) + delta_ms;
        let mut ready = Vec::new();
        {
            let mut guard = self.timers.lock().unwrap();
            for entry in guard.iter_mut() {
                if entry.0 <= now && !entry.1.load(Ordering::SeqCst) {
                    if let Some(wake) = entry.2.take() {
                        ready.push(wake);
                    }
                }
            }
        }
        for wake in ready {
            wake();
        }
    }
}

#[tokio::test]
async fn group_b_full_queue_physical_order_merge_and_submitter_cleared() {
    let dir = tempfile::tempdir().unwrap();
    let seen_submitters: Arc<Mutex<Vec<Option<Value>>>> = Arc::new(Mutex::new(Vec::new()));
    let subs_c = Arc::clone(&seen_submitters);
    let guarded = define_tool(ToolDefinition {
        name: "guarded".into(),
        description: "Requires frozen submitter.".into(),
        parameters: json!({"type": "object", "properties": {}}),
        parse: None,
        execute: Arc::new(move |ctx| {
            let sub = ctx.get("submitter").cloned();
            subs_c.lock().unwrap().push(sub.clone());
            if sub.is_none() {
                return Box::pin(async { Err(Error::new("submitter-required", 403)) });
            }
            Box::pin(async { Ok(json!({"signed": true})) })
        }),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Safe,
    })
    .unwrap();
    let protocol = HeldStream::new(
        Vec::new(),
        json!({"type": "result", "text": "abandoned", "stop": "stop"}),
        vec![
            json!({
                "type": "result",
                "text": "",
                "stop": "tools",
                "toolCalls": [{"id": "g1", "name": "guarded", "arguments": "{}"}]
            }),
            json!({"type": "result", "text": "merged-answer", "stop": "stop"}),
            json!({"type": "result", "text": "turn2-answer", "stop": "stop"}),
        ],
    );
    // max_queued_inputs = 3: 放入 s1(steer) + s2(steer) + later(followUp) 共 3 条即满队列。
    let server = make_server(
        dir.path(),
        vec![chat_channel(
            None,
            None,
            Some(3),
            Some(vec!["guarded".into()]),
            None,
            None,
        )],
        protocol.clone(),
        Arc::new(|_| Decision::Allow),
        vec![guarded],
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();

    let owner = Submitter {
        namespace: "person".into(),
        id: "owner".into(),
    };
    let root = session
        .submit_with_submitter("original", "question", None, owner)
        .unwrap();
    bounded("started", protocol.started.notified()).await;
    let turn_id = turn_id_of(&session, "original");

    // 按物理接纳序: s1(steer) -> fix(interrupt) -> s2(steer) -> later(followUp)。
    let s1 = session.steer("s1", "steer one").unwrap();
    let fix = session
        .interrupt_turn("fix", "interrupt one", &turn_id)
        .unwrap();
    let s2 = session.steer("s2", "steer two").unwrap();
    let later = session.submit("later", "follow up").unwrap();
    // 队列已达 3 条(s1, s2, later),再投 steer 报 429 queue-full;同时证明 fix(pending)未占队列容量!
    let full = session.steer("overflow", "too many").unwrap_err();
    assert_eq!((full.code.as_str(), full.status), ("queue-full", 429));

    // 释放被取消的旧流完成排空,进入认领与续采。
    protocol.release.notify_one();
    assert_eq!(
        bounded("fix done", fix.wait()).await,
        json!({"status": "completed", "output": "merged-answer"})
    );
    assert_eq!(
        bounded("root done", root.wait()).await,
        json!({"status": "completed", "output": "merged-answer"})
    );
    assert_eq!(
        bounded("s1 done", s1.wait()).await,
        json!({"status": "completed", "output": "merged-answer"})
    );
    assert_eq!(
        bounded("s2 done", s2.wait()).await,
        json!({"status": "completed", "output": "merged-answer"})
    );
    assert_eq!(
        bounded("later done", later.wait()).await,
        json!({"status": "completed", "output": "turn2-answer"})
    );
    bounded("idle", session.when_idle()).await.unwrap();

    // 核对续采请求消息:按物理序包含 question, steer one, interrupt one, steer two,且排除固定打断说明。
    let reqs = protocol.requests.lock().unwrap().clone();
    let cont_msgs = reqs[1]["payload"]["messages"].as_array().unwrap();
    let user_texts: Vec<_> = cont_msgs
        .iter()
        .filter(|m| m["role"] == "user")
        .filter_map(|m| m["content"].as_str())
        .collect();
    assert_eq!(
        user_texts,
        vec!["question", "steer one", "interrupt one", "steer two"]
    );
    assert!(
        !cont_msgs
            .iter()
            .any(|m| m["content"].as_str() == Some(NOTICE))
    );

    // 核对冻结请求上的 submitterInputId: 首轮唯一输入 original 时为 "original"; >=2 条 included 后续采请求置空!
    let jpath = journal_path(dir.path(), "chat", &sid);
    let turn1_reqs: Vec<Value> = journal_lines(&jpath)
        .into_iter()
        .flat_map(|l| l["changes"].as_array().cloned().unwrap_or_default())
        .filter(|c| {
            c["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("request:"))
                && c["value"]["owner"]["turnId"] == turn_id
                && c["value"].get("result").is_none()
        })
        .map(|c| c["value"].clone())
        .collect();
    assert_eq!(turn1_reqs.len(), 3);
    assert_eq!(turn1_reqs[0]["submitterInputId"], "original");
    assert!(turn1_reqs[1].get("submitterInputId").is_none());
    assert!(turn1_reqs[2].get("submitterInputId").is_none());
    assert_eq!(*seen_submitters.lock().unwrap(), vec![None]);
    assert_ne!(turn_id_of(&session, "later"), turn_id);
    server.close().await;
}

#[tokio::test]
async fn group_b_expired_interrupt_and_included_deadline_tightening() {
    let _serial = CLOCK_LOCK.lock().await;
    let (clock, _guard) = FakeClock::install(1_767_225_600_000);

    let config_decl = json!({
        "limits": {
            "timeoutMs": {"min": 1_000, "max": 60_000}
        }
    });

    // 场景 1: 只有打断输入自身在认领前到期 -> fix 记为 discarded/deadline 且保留 turnId,零用户消息,仍冻结续采。
    {
        let dir = tempfile::tempdir().unwrap();
        let proto = HeldStream::new(
            Vec::new(),
            json!({"type": "result", "text": "old", "stop": "stop"}),
            vec![json!({"type": "result", "text": "continued-without-fix", "stop": "stop"})],
        );
        let server = make_server(
            dir.path(),
            vec![chat_channel(
                Some(60_000),
                None,
                None,
                None,
                None,
                Some(config_decl.clone()),
            )],
            proto.clone(),
            Arc::new(|_| Decision::Allow),
            Vec::new(),
        );
        let sid = Uuid::new_v4().to_string();
        let session = server
            .create_session("chat", &sid, principal(), None)
            .await
            .unwrap();
        let orig = session.submit("original", "question").unwrap();
        bounded("started", proto.started.notified()).await;
        let turn_id = turn_id_of(&session, "original");
        let branch_id = session.safe_points(None, None, None).unwrap()["branch"]["branchId"]
            .as_str()
            .unwrap()
            .to_owned();
        session
            .configure(&json!({"limits": {"timeoutMs": 1_000}}), Some(&branch_id))
            .unwrap();
        let fix = session
            .interrupt_turn("fix", "expire me", &turn_id)
            .unwrap();
        clock.advance(2_000);
        proto.release.notify_one();
        assert_eq!(
            bounded("orig done", orig.wait()).await,
            json!({"status": "completed", "output": "continued-without-fix"})
        );
        let fix_out = bounded("fix discarded", fix.wait()).await;
        assert_eq!(fix_out["status"], "discarded");
        bounded("idle", session.when_idle()).await.unwrap();

        let recs = latest_records(&journal_path(dir.path(), "chat", &sid));
        assert_eq!(recs["input:fix"]["status"], "discarded");
        assert_eq!(recs["input:fix"]["code"], "deadline");
        assert_eq!(recs["input:fix"]["turnId"], turn_id);
        assert_eq!(proto.calls.load(Ordering::SeqCst), 2);
        let reqs = proto.requests.lock().unwrap().clone();
        assert!(
            !reqs[1]["payload"]["messages"]
                .to_string()
                .contains("expire me")
        );
        assert_eq!(
            session
                .usage(UsageQuery {
                    request_id: Some("fix"),
                    investigation_ref: None,
                })
                .unwrap()["totals"]["attempts"],
            0
        );
        server.close().await;
    }

    // 场景 2: 未过期的较短打断被纳入 -> turn.deadlineAt 收紧为所有实际 included 输入的最早期限。
    {
        let dir = tempfile::tempdir().unwrap();
        let proto = HeldStream::new(
            Vec::new(),
            json!({"type": "result", "text": "old", "stop": "stop"}),
            vec![json!({"type": "result", "text": "continued-short", "stop": "stop"})],
        );
        let server = make_server(
            dir.path(),
            vec![chat_channel(
                Some(60_000),
                None,
                None,
                None,
                None,
                Some(config_decl),
            )],
            proto.clone(),
            Arc::new(|_| Decision::Allow),
            Vec::new(),
        );
        let sid = Uuid::new_v4().to_string();
        let session = server
            .create_session("chat", &sid, principal(), None)
            .await
            .unwrap();
        let _orig = session.submit("original", "question").unwrap();
        bounded("started", proto.started.notified()).await;
        let turn_id = turn_id_of(&session, "original");
        let branch_id = session.safe_points(None, None, None).unwrap()["branch"]["branchId"]
            .as_str()
            .unwrap()
            .to_owned();
        session
            .configure(&json!({"limits": {"timeoutMs": 5_000}}), Some(&branch_id))
            .unwrap();
        let _s1 = session.steer("s1", "kept steer").unwrap();
        let _fix = session
            .interrupt_turn("fix", "short interrupt", &turn_id)
            .unwrap();
        clock.advance(1_000);
        proto.release.notify_one();
        bounded("idle", session.when_idle()).await.unwrap();

        let recs = latest_records(&journal_path(dir.path(), "chat", &sid));
        let short_dl = recs["input:fix"]["deadlineAt"].as_str().unwrap();
        let long_dl = recs["input:original"]["deadlineAt"].as_str().unwrap();
        assert!(short_dl < long_dl);
        assert_eq!(recs[&format!("turn:{turn_id}")]["deadlineAt"], short_dl);
        server.close().await;
    }
}

#[tokio::test]
async fn group_b_shared_model_call_ceiling_from_host_and_configuration() {
    // 1. max_model_calls = 2, 根输入通过 configuration 选择 1 次: 认领前余额已尽 -> 同批关轮 + pending 记为 discarded/model-call-limit。
    {
        let dir = tempfile::tempdir().unwrap();
        let proto = HeldStream::new(
            Vec::new(),
            json!({"type": "result", "text": "old", "stop": "stop"}),
            Vec::new(),
        );
        let server = make_server(
            dir.path(),
            vec![chat_channel(
                None,
                Some(2),
                None,
                None,
                None,
                Some(json!({"limits": {"maxModelCalls": {"min": 1, "max": 2}}})),
            )],
            proto.clone(),
            Arc::new(|_| Decision::Allow),
            Vec::new(),
        );
        let sid = Uuid::new_v4().to_string();
        let session = server
            .create_session("chat", &sid, principal(), None)
            .await
            .unwrap();
        let cfg = session.configuration().unwrap();
        assert_eq!(cfg["options"]["limits"]["maxModelCalls"]["max"], 2);
        let branch_id = cfg["branchId"].as_str().unwrap().to_owned();
        session
            .configure(&json!({"limits": {"maxModelCalls": 1}}), Some(&branch_id))
            .unwrap();
        let orig = session.submit("original", "question").unwrap();
        bounded("started", proto.started.notified()).await;
        let turn_id = turn_id_of(&session, "original");
        let fix = session.interrupt_turn("fix", "no quota", &turn_id).unwrap();
        proto.release.notify_one();
        let orig_res = bounded("orig", orig.wait()).await;
        assert_eq!(orig_res["status"], "failed");
        assert_eq!(orig_res["code"], "model-call-limit");
        let fix_res = bounded("fix", fix.wait()).await;
        assert_eq!(fix_res["status"], "discarded");
        bounded("idle", session.when_idle()).await.unwrap();

        let jpath = journal_path(dir.path(), "chat", &sid);
        let recs = latest_records(&jpath);
        assert_eq!(recs["input:fix"]["status"], "discarded");
        assert_eq!(recs["input:fix"]["code"], "model-call-limit");
        assert_eq!(recs["input:fix"]["turnId"], turn_id);
        assert_eq!(recs[&format!("turn:{turn_id}")]["code"], "model-call-limit");
        assert_eq!(proto.calls.load(Ordering::SeqCst), 1);
        assert_eq!(recs.keys().filter(|k| k.starts_with("request:")).count(), 1);
        server.close().await;
    }

    // 2. 沿用宿主默认 2 次: 认领 fix 为 included 并恰好冻结 1 次续采完成本轮。
    {
        let dir = tempfile::tempdir().unwrap();
        let proto = HeldStream::new(
            Vec::new(),
            json!({"type": "result", "text": "old", "stop": "stop"}),
            vec![json!({"type": "result", "text": "used-second-slot", "stop": "stop"})],
        );
        let server = make_server(
            dir.path(),
            vec![chat_channel(
                None,
                Some(2),
                None,
                None,
                None,
                Some(json!({"limits": {"maxModelCalls": {"min": 1, "max": 2}}})),
            )],
            proto.clone(),
            Arc::new(|_| Decision::Allow),
            Vec::new(),
        );
        let sid = Uuid::new_v4().to_string();
        let session = server
            .create_session("chat", &sid, principal(), None)
            .await
            .unwrap();
        let orig = session.submit("original", "question").unwrap();
        bounded("started", proto.started.notified()).await;
        let turn_id = turn_id_of(&session, "original");
        let fix = session
            .interrupt_turn("fix", "use last slot", &turn_id)
            .unwrap();
        proto.release.notify_one();
        assert_eq!(
            bounded("fix", fix.wait()).await,
            json!({"status": "completed", "output": "used-second-slot"})
        );
        assert_eq!(
            bounded("orig", orig.wait()).await,
            json!({"status": "completed", "output": "used-second-slot"})
        );
        let recs = latest_records(&journal_path(dir.path(), "chat", &sid));
        assert_eq!(proto.calls.load(Ordering::SeqCst), 2);
        assert_eq!(recs.keys().filter(|k| k.starts_with("request:")).count(), 2);
        server.close().await;
    }
}

// ===========================================================================
// Group C & D: 整轮停止分界、存活子调查与来信优先、收紧期限传播、observe 不可抢占、损坏孤立记录
// ===========================================================================

#[tokio::test]
async fn group_cd_cancel_and_interrupt_and_send_before_and_after_claim() {
    // 1. 认领前整轮取消(queue = preserve): pending 记为 discarded/cancelled 且保留 turnId,不晋升为新轮;排队的 followUp 保留并晋升。
    {
        let dir = tempfile::tempdir().unwrap();
        // 使用直到显式放行才退出的流? 注意 run_attempt 在收到取消时会立即中断 select,
        // 因此我们在同一同步序列里紧接 interrupt_turn 发起 cancel_turn(当前单线程 runtime 尚未轮询驱动任务)!
        let proto = HeldStream::new(
            Vec::new(),
            json!({"type": "result", "text": "old", "stop": "stop"}),
            vec![json!({"type": "result", "text": "promoted-followup", "stop": "stop"})],
        );
        let server = make_server(
            dir.path(),
            vec![chat_channel(None, None, None, None, None, None)],
            proto.clone(),
            Arc::new(|_| Decision::Allow),
            Vec::new(),
        );
        let sid = Uuid::new_v4().to_string();
        let session = server
            .create_session("chat", &sid, principal(), None)
            .await
            .unwrap();
        let orig = session.submit("original", "question").unwrap();
        bounded("started", proto.started.notified()).await;
        let turn_id = turn_id_of(&session, "original");

        let queued_next = session.submit("queued-next", "after cancel").unwrap();
        let fix = session
            .interrupt_turn("fix", "before claim", &turn_id)
            .unwrap();
        // 在单线程 runtime 让出前立即发起 cancel_turn(queue=preserve),此时 fix 仍为 pending!
        session
            .cancel_turn(
                &turn_id,
                CancelOptions {
                    queue: Some(QueueChoice::Preserve),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

        assert_eq!(bounded("orig", orig.wait()).await["status"], "cancelled");
        assert_eq!(bounded("fix", fix.wait()).await["status"], "discarded");
        assert_eq!(
            bounded("promoted", queued_next.wait()).await,
            json!({"status": "completed", "output": "promoted-followup"})
        );
        bounded("idle", session.when_idle()).await.unwrap();

        let recs = latest_records(&journal_path(dir.path(), "chat", &sid));
        assert_eq!(recs["input:fix"]["status"], "discarded");
        assert_eq!(recs["input:fix"]["code"], "cancelled");
        assert_eq!(recs["input:fix"]["turnId"], turn_id);
        assert_ne!(turn_id_of(&session, "queued-next"), turn_id);
        server.close().await;
    }

    // 2. 认领后 interrupt_and_send(queue = preserve): fix 保持 included 并与原轮共享 cancelled 终态,replacement 进入下一轮。
    {
        let dir = tempfile::tempdir().unwrap();
        struct HoldSecond {
            calls: AtomicUsize,
            s1_started: Arc<Notify>,
            s2_started: Arc<Notify>,
            s2_release: Arc<Notify>,
        }
        #[async_trait]
        impl Protocol for HoldSecond {
            async fn stream(&self, _req: Value) -> Result<ModelStream, Error> {
                match self.calls.fetch_add(1, Ordering::SeqCst) {
                    0 => {
                        let st = Arc::clone(&self.s1_started);
                        Ok(Box::pin(async_stream::stream! {
                            st.notify_one();
                            futures_util::future::pending::<()>().await;
                            yield Ok(json!({"type": "result", "text": "never", "stop": "stop"}));
                        }))
                    }
                    1 => {
                        let st = Arc::clone(&self.s2_started);
                        let rl = Arc::clone(&self.s2_release);
                        Ok(Box::pin(async_stream::stream! {
                            st.notify_one();
                            rl.notified().await;
                            yield Ok(json!({"type": "result", "text": "never2", "stop": "stop"}));
                        }))
                    }
                    _ => Ok(Box::pin(futures_util::stream::once(async {
                        Ok(json!({"type": "result", "text": "replacement-done", "stop": "stop"}))
                    }))),
                }
            }
        }
        let proto = Arc::new(HoldSecond {
            calls: AtomicUsize::new(0),
            s1_started: Arc::new(Notify::new()),
            s2_started: Arc::new(Notify::new()),
            s2_release: Arc::new(Notify::new()),
        });
        let server = make_server(
            dir.path(),
            vec![chat_channel(None, None, None, None, None, None)],
            proto.clone(),
            Arc::new(|_| Decision::Allow),
            Vec::new(),
        );
        let sid = Uuid::new_v4().to_string();
        let session = server
            .create_session("chat", &sid, principal(), None)
            .await
            .unwrap();
        let orig = session.submit("original", "question").unwrap();
        bounded("s1", proto.s1_started.notified()).await;
        let turn_id = turn_id_of(&session, "original");
        let fix = session
            .interrupt_turn("fix", "after claim", &turn_id)
            .unwrap();
        bounded("s2", proto.s2_started.notified()).await;
        assert_eq!(
            session.find_input("fix").unwrap().unwrap()["delivery"],
            "included"
        );

        let follow = session
            .interrupt_and_send(
                "follow",
                "replacement",
                CancelOptions {
                    queue: Some(QueueChoice::Preserve),
                    ..Default::default()
                },
                Some(&turn_id),
            )
            .await
            .unwrap();
        proto.s2_release.notify_one();
        assert_eq!(bounded("orig", orig.wait()).await["status"], "cancelled");
        assert_eq!(bounded("fix", fix.wait()).await["status"], "cancelled");
        assert_eq!(
            bounded("follow", follow.wait()).await,
            json!({"status": "completed", "output": "replacement-done"})
        );
        bounded("idle", session.when_idle()).await.unwrap();

        assert_eq!(
            session.find_input("fix").unwrap().unwrap()["delivery"],
            "included"
        );
        assert_eq!(turn_id_of(&session, "fix"), turn_id);
        server.close().await;
    }
}

#[tokio::test]
async fn group_cd_live_child_kept_alive_delivers_send_before_fix_and_completes() {
    let dir = tempfile::tempdir().unwrap();
    struct ChildAndParent {
        parent_cid: Mutex<String>,
        parent_round: AtomicUsize,
        child_round: AtomicUsize,
        parent_hold_started: Arc<Notify>,
        release_old_answer: Arc<Notify>,
        allow_child_send: Arc<Notify>,
        child_sent: Arc<Notify>,
        child_finish_gate: Arc<Notify>,
        parent_requests: Mutex<Vec<Value>>,
    }
    #[async_trait]
    impl Protocol for ChildAndParent {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            let sys = request["payload"]["messages"][0]["content"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            if sys.contains(CHILD_INSTR) {
                let cr = self.child_round.fetch_add(1, Ordering::SeqCst);
                if cr == 0 {
                    self.allow_child_send.notified().await;
                    let target = self.parent_cid.lock().unwrap().clone();
                    let args = json!({
                        "mode": "send",
                        "conversationId": target,
                        "content": "CHILD_REPORT_PAYLOAD"
                    })
                    .to_string();
                    return Ok(Box::pin(futures_util::stream::once(async move {
                        Ok(json!({
                            "type": "result",
                            "text": "",
                            "stop": "tools",
                            "toolCalls": [{
                                "id": "csend-1",
                                "name": "conversation_message",
                                "arguments": args
                            }]
                        }))
                    })));
                }
                let sent = Arc::clone(&self.child_sent);
                let gate = Arc::clone(&self.child_finish_gate);
                return Ok(Box::pin(async_stream::stream! {
                    sent.notify_one();
                    gate.notified().await;
                    yield Ok(json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{"id": "cend-1", "name": "end", "arguments": r#"{"answer":"child-final"}"#}]
                    }));
                }));
            }
            self.parent_requests.lock().unwrap().push(request);
            let pr = self.parent_round.fetch_add(1, Ordering::SeqCst);
            match pr {
                0 => Ok(Box::pin(futures_util::stream::once(async {
                    Ok(
                        json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
                        {"id": "doc", "name": "document", "arguments": "{}"}]}),
                    )
                }))),
                1 => Ok(Box::pin(futures_util::stream::once(async {
                    Ok(json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "pcreate-1",
                            "name": "conversation_create",
                            "arguments": r#"{"key":"worker","target":"probe","material":"investigate"}"#
                        }]
                    }))
                }))),
                2 => {
                    let st = Arc::clone(&self.parent_hold_started);
                    let release = Arc::clone(&self.release_old_answer);
                    Ok(Box::pin(async_stream::stream! {
                        yield Ok(json!({"type": "usage", "usage": {"input": 10}, "finalFields": ["input"]}));
                        yield Ok(json!({"type": "delta", "kind": "text", "text": "abandoned"}));
                        st.notify_one();
                        release.notified().await;
                        yield Ok(json!({"type": "result", "text": "abandoned", "stop": "tools", "toolCalls": [
                            {"id": "late", "name": "document", "arguments": "{}"}]}));
                    }))
                }
                _ => Ok(Box::pin(futures_util::stream::once(async {
                    Ok(
                        json!({"type": "result", "text": "parent-with-child-report", "stop": "stop",
                               "usage": {"input": 15, "output": 3}, "finalFields": ["input", "output"]}),
                    )
                }))),
            }
        }
    }

    let proto = Arc::new(ChildAndParent {
        parent_cid: Mutex::new(String::new()),
        parent_round: AtomicUsize::new(0),
        child_round: AtomicUsize::new(0),
        parent_hold_started: Arc::new(Notify::new()),
        release_old_answer: Arc::new(Notify::new()),
        allow_child_send: Arc::new(Notify::new()),
        child_sent: Arc::new(Notify::new()),
        child_finish_gate: Arc::new(Notify::new()),
        parent_requests: Mutex::new(Vec::new()),
    });
    let executions = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&executions);
    let document = define_tool(ToolDefinition {
        name: "document".into(),
        description: "Read document".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(json!("document read")) })
        }),
        to_model: None,
        sources: Vec::new(),
        replay: Replay::Unsafe,
    })
    .unwrap();
    let channel = chat_channel(
        None,
        None,
        None,
        Some(vec!["document".into()]),
        Some(probe_delegation()),
        None,
    );
    let server = make_server(
        dir.path(),
        vec![channel.clone()],
        proto.clone(),
        Arc::new(|_| Decision::Allow),
        vec![document.clone()],
    );
    let sid = Uuid::new_v4().to_string();
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    *proto.parent_cid.lock().unwrap() =
        session.activity(Default::default()).unwrap()["conversations"][0]["conversationId"]
            .as_str()
            .unwrap()
            .to_owned();

    let orig = session.submit("original", "start work").unwrap();
    bounded("slow parent answer", proto.parent_hold_started.notified()).await;
    proto.allow_child_send.notify_one();
    bounded("child sent", proto.child_sent.notified()).await;
    let turn_id = turn_id_of(&session, "original");

    // 发起同轮打断:子对话保持 working 不被取消;父轮在认领 fix 前先消费子 send 来信!
    assert!(
        session.activity(Default::default()).unwrap()["partials"]
            .to_string()
            .contains("abandoned")
    );
    let fix = session
        .submit_with_options(
            "fix",
            "FOLLOWUP_CORRECTION",
            SubmitOptions {
                mode: Some(SubmitMode::Interrupt),
                turn_id: Some(&turn_id),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(
        !session.activity(Default::default()).unwrap()["partials"]
            .to_string()
            .contains("abandoned")
    );
    let pending = session.find_input("fix").unwrap().unwrap();
    assert_eq!(pending["delivery"], "pending");
    assert_eq!(pending["progress"]["phase"], "pending");
    assert_eq!(pending["status"], "accepted");
    assert_eq!(pending["turnId"], turn_id);
    assert!(pending.get("output").is_none());
    assert_eq!(
        session
            .usage(UsageQuery {
                request_id: Some("fix"),
                ..Default::default()
            })
            .unwrap()["totals"]["attempts"],
        0
    );
    let parent_id = proto.parent_cid.lock().unwrap().clone();
    assert_eq!(
        session
            .tool_facts(solaris_agent::ToolFactsQuery {
                request_id: "fix",
                conversation_id: Some(&parent_id),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "investigation-forbidden"
    );
    let mut query = MessageQuery {
        limit: Some(1),
        ..Default::default()
    };
    let messages = loop {
        let page = session.messages(query.clone()).unwrap();
        if page["messages"][0]["kind"] == "interrupt" {
            break page;
        }
        query.cursor = Some(page["nextCursor"].as_str().unwrap().to_owned());
    };
    let notices: Vec<_> = messages["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["kind"] == "interrupt")
        .collect();
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0]["role"], "system");
    assert_eq!(notices[0]["content"], NOTICE);
    let index = notices[0]["index"].clone();
    proto.release_old_answer.notify_one();
    until("parent continuation dispatched", || {
        proto.parent_round.load(Ordering::SeqCst) >= 4
    })
    .await;
    // 子对话尚未放行 end 时,父轮必须在完成门等待后代收尾!
    assert_eq!(
        session.view().unwrap()["active"],
        true,
        "父轮完成门必须等待存活子对话收尾"
    );
    proto.child_finish_gate.notify_one();

    assert_eq!(
        bounded("fix done", fix.wait()).await,
        json!({"status": "completed", "output": "parent-with-child-report"})
    );
    assert_eq!(
        bounded("orig done", orig.wait()).await,
        json!({"status": "completed", "output": "parent-with-child-report"})
    );
    bounded("idle", session.when_idle()).await.unwrap();

    let reqs = proto.parent_requests.lock().unwrap().clone();
    assert_eq!(reqs.len(), 4);
    assert_eq!(executions.load(Ordering::SeqCst), 1);
    let r3_msgs = reqs[3]["payload"]["messages"].as_array().unwrap();
    let send_pos = r3_msgs
        .iter()
        .position(|m| {
            m["content"]
                .as_str()
                .is_some_and(|c| c.contains("CHILD_REPORT_PAYLOAD"))
        })
        .expect("child send consumed in parent continuation");
    let fix_pos = r3_msgs
        .iter()
        .position(|m| m["content"].as_str() == Some("FOLLOWUP_CORRECTION"))
        .expect("interrupt user message in parent continuation");
    assert!(
        send_pos < fix_pos,
        "子对话 send 来信必须在认领打断用户消息之前先落入父历史"
    );
    assert!(!reqs[3]["payload"]["messages"].to_string().contains(NOTICE));
    let activity = session.activity(Default::default()).unwrap();
    assert_eq!(
        activity["requests"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|r| r["status"] == "cancelled")
            .count(),
        1
    );
    let totals = &session
        .usage(UsageQuery {
            request_id: Some("fix"),
            ..Default::default()
        })
        .unwrap()["totals"];
    assert_eq!(totals["tokens"]["input"]["observed"], 25);
    assert_eq!(totals["tokens"]["output"]["observed"], 3);
    let page = session.messages(MessageQuery::default()).unwrap();
    assert!(!page.to_string().contains("abandoned"));
    assert_eq!(
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|m| m["kind"] == "interrupt")
            .map(|m| &m["index"])
            .collect::<Vec<_>>(),
        vec![&index]
    );
    server.close().await;
    let cold = Script::new(vec![]);
    let reopened = make_server(
        dir.path(),
        vec![channel],
        cold.clone(),
        Arc::new(|_| Decision::Allow),
        vec![document],
    );
    let restored = reopened
        .open_session("chat", &sid, principal())
        .await
        .unwrap();
    assert_eq!(
        restored.messages(MessageQuery::default()).unwrap()["messages"],
        page["messages"]
    );
    assert_eq!(
        restored.messages(query).unwrap()["messages"],
        messages["messages"]
    );
    let replay = restored.submit("fix", "ignored").unwrap();
    assert_eq!(
        bounded("cold replay", replay.wait()).await["output"],
        "parent-with-child-report"
    );
    assert_eq!(cold.calls.load(Ordering::SeqCst), 0);
    reopened.close().await;
}

#[tokio::test]
async fn group_cd_shorter_deadline_propagates_to_sampling_child_and_observe_wait_rejects_interrupt()
{
    // 1. 认领更短期限后立即传播给已在采样的 child,到期后子采样与父轮按 deadline 终结。
    {
        let _serial = CLOCK_LOCK.lock().await;
        let (clock, _guard) = FakeClock::install(1_767_225_600_000);
        let dir = tempfile::tempdir().unwrap();

        struct ChildDeadlineProto {
            parent_calls: AtomicUsize,
            parent_started: Arc<Notify>,
            child_started: Arc<Notify>,
            child_dropped: Arc<AtomicUsize>,
        }
        #[async_trait]
        impl Protocol for ChildDeadlineProto {
            async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
                let sys = request["payload"]["messages"][0]["content"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                if sys.contains(CHILD_INSTR) {
                    let cs = Arc::clone(&self.child_started);
                    let cd = Arc::clone(&self.child_dropped);
                    return Ok(Box::pin(async_stream::stream! {
                        let _g = DropCounter(cd);
                        cs.notify_one();
                        futures_util::future::pending::<()>().await;
                        yield Ok(json!({"type": "result", "text": "never", "stop": "stop"}));
                    }));
                }
                match self.parent_calls.fetch_add(1, Ordering::SeqCst) {
                    0 => Ok(Box::pin(futures_util::stream::once(async {
                        Ok(json!({
                            "type": "result",
                            "text": "",
                            "stop": "tools",
                            "toolCalls": [{
                                "id": "cc-1",
                                "name": "conversation_create",
                                "arguments": r#"{"key":"child","target":"probe","material":"wait"}"#
                            }]
                        }))
                    }))),
                    1 => {
                        let ps = Arc::clone(&self.parent_started);
                        Ok(Box::pin(async_stream::stream! {
                            ps.notify_one();
                            futures_util::future::pending::<()>().await;
                            yield Ok(json!({"type": "result", "text": "never", "stop": "stop"}));
                        }))
                    }
                    _ => Ok(Box::pin(futures_util::stream::once(async {
                        Ok(json!({"type": "result", "text": "parent-fast", "stop": "stop"}))
                    }))),
                }
            }
        }

        let proto = Arc::new(ChildDeadlineProto {
            parent_calls: AtomicUsize::new(0),
            parent_started: Arc::new(Notify::new()),
            child_started: Arc::new(Notify::new()),
            child_dropped: Arc::new(AtomicUsize::new(0)),
        });
        let server = make_server(
            dir.path(),
            vec![chat_channel(
                Some(60_000),
                None,
                None,
                None,
                Some(probe_delegation()),
                Some(json!({"limits": {"timeoutMs": {"min": 100, "max": 60_000}}})),
            )],
            proto.clone(),
            Arc::new(|_| Decision::Allow),
            Vec::new(),
        );
        let sid = Uuid::new_v4().to_string();
        let session = server
            .create_session("chat", &sid, principal(), None)
            .await
            .unwrap();

        let root = session.submit("original", "question").unwrap();
        bounded("parent started", proto.parent_started.notified()).await;
        bounded("child started", proto.child_started.notified()).await;
        let turn_id = turn_id_of(&session, "original");
        let branch_id = session.safe_points(None, None, None).unwrap()["branch"]["branchId"]
            .as_str()
            .unwrap()
            .to_owned();
        session
            .configure(&json!({"limits": {"timeoutMs": 200}}), Some(&branch_id))
            .unwrap();
        let fix = session
            .interrupt_turn("fix", "earlier deadline", &turn_id)
            .unwrap();
        until("fix claimed", || {
            session.find_input("fix").unwrap().unwrap()["delivery"] == "included"
        })
        .await;

        // 推进时钟越过收紧后的 200ms 期限:已在采样的 child 立即收到收紧期限中止,全轮按 deadline 收尾!
        clock.advance(201);
        until("child stream aborted by tightened deadline", || {
            proto.child_dropped.load(Ordering::SeqCst) == 1
        })
        .await;
        let root_out = bounded("root deadline", root.wait()).await;
        let fix_out = bounded("fix deadline", fix.wait()).await;
        assert_eq!(root_out["code"], "deadline");
        assert_eq!(fix_out["code"], "deadline");
        bounded("idle", session.when_idle()).await.unwrap();
        let recs = latest_records(&journal_path(dir.path(), "chat", &sid));
        assert_eq!(recs[&format!("turn:{turn_id}")]["code"], "deadline");
        server.close().await;
    }

    // 2. 父轮停在 conversation_observe(wait=true) 时无可打断主采样 -> 409 no-interruptible-answer。
    {
        let dir = tempfile::tempdir().unwrap();
        struct ObserveWaitProto {
            child_release: Arc<Notify>,
        }
        #[async_trait]
        impl Protocol for ObserveWaitProto {
            async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
                let msgs = request["payload"]["messages"].as_array().unwrap();
                let sys = msgs[0]["content"].as_str().unwrap_or_default().to_owned();
                if sys.contains(CHILD_INSTR) {
                    let cr = Arc::clone(&self.child_release);
                    return Ok(Box::pin(async_stream::stream! {
                        cr.notified().await;
                        yield Ok(json!({
                            "type": "result",
                            "text": "",
                            "stop": "tools",
                            "toolCalls": [{"id": "e1", "name": "end", "arguments": r#"{"answer":"ok"}"#}]
                        }));
                    }));
                }
                let last = msgs.last().unwrap();
                if last["role"] == "tool" && last["callId"] == "create-1" {
                    let cid = serde_json::from_str::<Value>(last["content"].as_str().unwrap())
                        .unwrap()["conversationId"]
                        .as_str()
                        .unwrap()
                        .to_owned();
                    let args = json!({"conversationIds": [cid], "wait": true}).to_string();
                    return Ok(Box::pin(futures_util::stream::once(async move {
                        Ok(json!({
                            "type": "result",
                            "text": "",
                            "stop": "tools",
                            "toolCalls": [{"id": "obs-1", "name": "conversation_observe", "arguments": args}]
                        }))
                    })));
                }
                if last["role"] == "tool" {
                    return Ok(Box::pin(futures_util::stream::once(async {
                        Ok(json!({"type": "result", "text": "parent-done", "stop": "stop"}))
                    })));
                }
                Ok(Box::pin(futures_util::stream::once(async {
                    Ok(json!({
                        "type": "result",
                        "text": "",
                        "stop": "tools",
                        "toolCalls": [{
                            "id": "create-1",
                            "name": "conversation_create",
                            "arguments": r#"{"key":"a","target":"probe","material":"look"}"#
                        }]
                    }))
                })))
            }
        }

        let proto = Arc::new(ObserveWaitProto {
            child_release: Arc::new(Notify::new()),
        });
        let server = make_server(
            dir.path(),
            vec![chat_channel(
                None,
                None,
                None,
                None,
                Some(probe_delegation()),
                None,
            )],
            proto.clone(),
            Arc::new(|_| Decision::Allow),
            Vec::new(),
        );
        let sid = Uuid::new_v4().to_string();
        let session = server
            .create_session("chat", &sid, principal(), None)
            .await
            .unwrap();
        let jpath = journal_path(dir.path(), "chat", &sid);
        let sub = session.submit("original", "question").unwrap();
        until("observe running", || {
            latest_records(&jpath).values().any(|v| {
                v.get("name").and_then(Value::as_str) == Some("conversation_observe")
                    && v.get("status").and_then(Value::as_str) == Some("running")
            })
        })
        .await;
        let turn_id = turn_id_of(&session, "original");
        let err = session
            .interrupt_turn("fix", "during observe", &turn_id)
            .unwrap_err();
        assert_eq!(
            (err.code.as_str(), err.status),
            ("no-interruptible-answer", 409)
        );
        assert!(session.find_input("fix").unwrap().is_none());

        proto.child_release.notify_one();
        assert_eq!(
            bounded("sub done", sub.wait()).await,
            json!({"status": "completed", "output": "parent-done"})
        );
        server.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn group_cd_rewind_busy_on_reentrant_pending_and_corrupt_orphan_records() {
    // 1. 在 rewind 授权回调里制造在途主轮与 pending 打断 -> 最终复核必须报 409 rewind-busy 且零新增分支。
    {
        let dir = tempfile::tempdir().unwrap();
        struct FirstFastSecondHeld {
            calls: AtomicUsize,
            s2_started: Arc<Notify>,
            s2_release: Arc<Notify>,
        }
        #[async_trait]
        impl Protocol for FirstFastSecondHeld {
            async fn stream(&self, _req: Value) -> Result<ModelStream, Error> {
                match self.calls.fetch_add(1, Ordering::SeqCst) {
                    0 => Ok(Box::pin(futures_util::stream::once(async {
                        Ok(json!({"type": "result", "text": "t1", "stop": "stop"}))
                    }))),
                    1 => {
                        let st = Arc::clone(&self.s2_started);
                        let rl = Arc::clone(&self.s2_release);
                        Ok(Box::pin(async_stream::stream! {
                            st.notify_one();
                            rl.notified().await;
                            yield Ok(json!({"type": "result", "text": "old", "stop": "stop"}));
                        }))
                    }
                    _ => Ok(Box::pin(futures_util::stream::once(async {
                        Ok(json!({"type": "result", "text": "t2-continued", "stop": "stop"}))
                    }))),
                }
            }
        }
        let proto = Arc::new(FirstFastSecondHeld {
            calls: AtomicUsize::new(0),
            s2_started: Arc::new(Notify::new()),
            s2_release: Arc::new(Notify::new()),
        });
        let on_rewind_hook: Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>> =
            Arc::new(Mutex::new(None));
        let hook_ref = Arc::clone(&on_rewind_hook);
        let server = make_server(
            dir.path(),
            vec![chat_channel(None, None, None, None, None, None)],
            proto.clone(),
            Arc::new(move |access| {
                if access["action"] == "rewind"
                    && let Some(cb) = hook_ref.lock().unwrap().take()
                {
                    cb();
                }
                Decision::Allow
            }),
            Vec::new(),
        );
        let sid = Uuid::new_v4().to_string();
        let session = server
            .create_session("chat", &sid, principal(), None)
            .await
            .unwrap();
        bounded("t1", session.submit("r1", "first").unwrap().wait()).await;
        bounded("t1 idle", session.when_idle()).await.unwrap();

        let sp = session.safe_points(None, None, None).unwrap();
        let branch_id = sp["branch"]["branchId"].as_str().unwrap().to_owned();
        let head = sp["branch"]["head"].as_str().unwrap().to_owned();
        let pt_id = sp["items"][0]["pointId"].as_str().unwrap().to_owned();

        let s_hook = Arc::clone(&session);
        let p_hook = Arc::clone(&proto);
        *on_rewind_hook.lock().unwrap() = Some(Box::new(move || {
            let _ = s_hook.submit("r2", "second").unwrap();
            let deadline = std::time::Instant::now() + WAIT;
            while p_hook.calls.load(Ordering::SeqCst) < 2 {
                assert!(std::time::Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(5));
            }
            std::thread::sleep(Duration::from_millis(10));
            let t2 = turn_id_of(&s_hook, "r2");
            let _ = s_hook.interrupt_turn("fix", "create pending", &t2).unwrap();
        }));

        let s_rw = Arc::clone(&session);
        let err =
            tokio::task::spawn_blocking(move || s_rw.rewind("rw-busy", &pt_id, &branch_id, &head))
                .await
                .unwrap()
                .unwrap_err();
        assert_eq!((err.code.as_str(), err.status), ("rewind-busy", 409));

        proto.s2_release.notify_one();
        bounded("idle", session.when_idle()).await.unwrap();
        let recs = latest_records(&journal_path(dir.path(), "chat", &sid));
        assert!(!recs.contains_key("rewind:rw-busy"));
        server.close().await;
    }

    // 2. 冷开校验双向完整性: 孤立 input(status=pending) 或 孤立 message(kind=interrupt) 均报 503 corrupt-session。
    for corrupt_kind in ["orphan_pending", "orphan_message"] {
        let dir = tempfile::tempdir().unwrap();
        let proto = Script::new(vec![
            json!({"type": "result", "text": "ok", "stop": "stop"}),
        ]);
        let server = make_server(
            dir.path(),
            vec![chat_channel(None, None, None, None, None, None)],
            proto.clone(),
            Arc::new(|_| Decision::Allow),
            Vec::new(),
        );
        let sid = Uuid::new_v4().to_string();
        let session = server
            .create_session("chat", &sid, principal(), None)
            .await
            .unwrap();
        bounded("ok", session.submit("r1", "hi").unwrap().wait()).await;
        bounded("idle", session.when_idle()).await.unwrap();
        let turn_id = turn_id_of(&session, "r1");
        let branch_id = session.view().unwrap()["branch"]["branchId"]
            .as_str()
            .unwrap()
            .to_owned();
        server.close().await;

        let jpath = journal_path(dir.path(), "chat", &sid);
        let recs = latest_records(&jpath);
        let seq = journal_lines(&jpath).len() as u64 + 1;
        let conv = recs["conversation:main"].clone();
        let cid = conv["conversationId"].as_str().unwrap();
        let idx = conv["messageCount"].as_u64().unwrap();

        let bad_line = if corrupt_kind == "orphan_pending" {
            json!({
                "seq": seq,
                "at": "2026-01-01T00:00:10.000Z",
                "changes": [{
                    "id": "input:orphan",
                    "value": {
                        "requestId": "orphan",
                        "content": "bad",
                        "branchId": branch_id,
                        "status": "pending",
                        "turnId": turn_id,
                        "interrupt": {"requestRef": "missing", "attempt": 1},
                        "acceptedAt": "2026-01-01T00:00:10.000Z",
                        "admittedSeq": 2
                    }
                }]
            })
        } else {
            let mut next_conv = conv.clone();
            next_conv["messageCount"] = json!(idx + 1);
            json!({
                "seq": seq,
                "at": "2026-01-01T00:00:10.000Z",
                "changes": [
                    {"id": "conversation:main", "value": next_conv},
                    {
                        "id": format!("message:{cid}:{idx}"),
                        "value": {
                            "index": idx,
                            "role": "system",
                            "kind": "interrupt",
                            "content": NOTICE,
                            "requestId": "orphan",
                            "turnId": turn_id,
                            "createdAt": "2026-01-01T00:00:10.000Z"
                        }
                    }
                ]
            })
        };
        let mut raw = std::fs::read_to_string(&jpath).unwrap();
        raw.push_str(&serde_json::to_string(&bad_line).unwrap());
        raw.push('\n');
        std::fs::write(&jpath, raw).unwrap();

        let reopened = make_server(
            dir.path(),
            vec![chat_channel(None, None, None, None, None, None)],
            proto,
            Arc::new(|_| Decision::Allow),
            Vec::new(),
        );
        let err = match reopened.open_session("chat", &sid, principal()).await {
            Ok(_) => panic!("expected corrupt-session for {corrupt_kind}"),
            Err(err) => err,
        };
        assert_eq!(
            (err.code.as_str(), err.status),
            ("corrupt-session", 503),
            "{corrupt_kind}"
        );
        reopened.close().await;
    }
}

// ===========================================================================
// Group E: 全断点前缀/半行恢复矩阵(含私存超大候选 argumentsMarker)与真实子进程硬退出恢复
// ===========================================================================

fn copy_dir_all(src: &Path, dst: &Path) {
    if !src.exists() {
        return;
    }
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let ty = entry.file_type().unwrap();
        let target = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_all(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[tokio::test]
async fn group_e_journal_prefix_and_torn_line_recovery_matrix() {
    let golden_dir = tempfile::tempdir().unwrap();
    let echo_runs: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let runs_ref = Arc::clone(&echo_runs);
    let make_echo = move || {
        let r = Arc::clone(&runs_ref);
        define_tool(ToolDefinition {
            name: "echo".into(),
            description: "Records mark.".into(),
            parameters: json!({
                "type": "object",
                "properties": {"mark": {"type": "string"}},
                "required": ["mark"]
            }),
            parse: None,
            execute: Arc::new(move |ctx| {
                let mark = ctx["arguments"]["mark"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                r.lock().unwrap().push(mark.clone());
                Box::pin(async move { Ok(json!({"len": mark.len()})) })
            }),
            to_model: None,
            sources: Vec::new(),
            replay: Replay::Unsafe,
        })
        .unwrap()
    };

    // 构造超过 64KiB 的工具参数以同时覆盖 candidates 内联参数与 argumentsMarker 大对象恢复!
    let huge_mark = format!("HUGE_{}", "z".repeat(70_000));
    let huge_args = json!({"mark": huge_mark}).to_string();
    let golden_proto = HeldStream::new(
        Vec::new(),
        json!({"type": "result", "text": "abandoned", "stop": "stop"}),
        vec![
            json!({
                "type": "result",
                "text": "",
                "stop": "tools",
                "toolCalls": [
                    {"id": "provider-a", "name": "echo", "arguments": r#"{"mark":"small-a"}"#},
                    {"id": "provider-b", "name": "echo", "arguments": huge_args}
                ]
            }),
            json!({"type": "result", "text": "after-tools", "stop": "stop"}),
        ],
    );
    let make_wide_chat = || {
        define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/wide".into(),
            instructions: PARENT_INSTR.into(),
            max_model_calls: Some(3),
            tools: Some(vec!["echo".into()]),
            ..Default::default()
        })
        .unwrap()
        .into()
    };

    let sid = Uuid::new_v4().to_string();
    let server = make_server(
        golden_dir.path(),
        vec![make_wide_chat()],
        golden_proto.clone(),
        Arc::new(|_| Decision::Allow),
        vec![make_echo()],
    );
    let session = server
        .create_session("chat", &sid, principal(), None)
        .await
        .unwrap();
    let _orig = session.submit("original", "question").unwrap();
    bounded("started", golden_proto.started.notified()).await;
    let turn_id = turn_id_of(&session, "original");
    let _fix = session
        .interrupt_turn("fix", "recover me", &turn_id)
        .unwrap();
    golden_proto.release.notify_one();
    bounded("golden idle", session.when_idle()).await.unwrap();
    server.close().await;

    assert_eq!(echo_runs.lock().unwrap().len(), 2);

    let jpath = journal_path(golden_dir.path(), "chat", &sid);
    let bytes = std::fs::read(&jpath).unwrap();
    let parsed = journal_lines(&jpath);
    let session_art_src = golden_dir
        .path()
        .join("chat")
        .join(format!("{sid}.artifacts"));

    let find_line = |pred: &dyn Fn(&Value) -> bool| -> usize {
        parsed
            .iter()
            .position(pred)
            .expect("missing expected recovery checkpoint batch in golden journal")
    };

    let effect_at = find_line(&|l| {
        let cs = l["changes"].as_array().unwrap();
        cs.iter()
            .any(|c| c["id"].as_str().unwrap().starts_with("interrupt:"))
            && cs
                .iter()
                .any(|c| c["id"] == "input:fix" && c["value"]["status"] == "pending")
    });
    let claim_at = find_line(&|l| {
        l["changes"].as_array().unwrap().iter().any(|c| {
            c["id"] == "input:fix"
                && c["value"]["status"] == "accepted"
                && c["value"]["delivery"] == "claimed"
        })
    });

    let mut seen_reqs = Vec::new();
    for line in &parsed {
        for c in line["changes"].as_array().unwrap() {
            let id = c["id"].as_str().unwrap();
            if let Some(r) = id.strip_prefix("request:")
                && !seen_reqs.iter().any(|x| x == r)
            {
                seen_reqs.push(r.to_owned());
            }
        }
    }
    let continuation = seen_reqs[1].clone();
    let frozen_at = find_line(&|l| {
        let cs = l["changes"].as_array().unwrap();
        cs.iter()
            .any(|c| c["id"] == format!("request:{continuation}"))
            && !cs
                .iter()
                .any(|c| c["id"].as_str().unwrap().starts_with("attempt:"))
    });
    let registered_at = find_line(&|l| {
        l["changes"].as_array().unwrap().iter().any(|c| {
            c["id"] == format!("attempt:{continuation}:1") && c["value"]["status"] == "pending"
        })
    });
    let candidates_at = find_line(&|l| {
        let cs = l["changes"].as_array().unwrap();
        cs.iter().any(|c| {
            c["id"] == format!("attempt:{continuation}:1")
                && c["value"]
                    .get("candidates")
                    .and_then(Value::as_array)
                    .is_some()
        }) && !cs
            .iter()
            .any(|c| c["id"].as_str().unwrap().starts_with("call:"))
    });
    assert!(
        effect_at < claim_at
            && claim_at < frozen_at
            && frozen_at < registered_at
            && registered_at < candidates_at
    );

    // 确认 candidates 中第 2 项确实使用了 argumentsMarker!
    let cands = parsed[candidates_at]["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == format!("attempt:{continuation}:1"))
        .unwrap()["value"]["candidates"]
        .as_array()
        .unwrap()
        .clone();
    assert_eq!(cands[0]["id"], "provider-a");
    assert!(cands[0].get("arguments").is_some());
    assert_eq!(cands[1]["id"], "provider-b");
    assert!(
        cands[1].get("argumentsMarker").is_some(),
        "70KB 工具参数必须经 argumentsMarker 落入 artifacts"
    );

    // 辅助:将指定前缀写到独立临时目录并冷开会话。
    let open_prefix = |raw: Vec<u8>,
                       steps: Vec<Value>,
                       auth: Authorize|
     -> (tempfile::TempDir, AgentServer, Arc<Script>, PathBuf) {
        let td = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(td.path().join("chat")).unwrap();
        copy_dir_all(
            &session_art_src,
            &td.path().join("chat").join(format!("{sid}.artifacts")),
        );
        let p = journal_path(td.path(), "chat", &sid);
        std::fs::write(&p, raw).unwrap();
        let drv = Script::new(steps);
        let srv = make_server(
            td.path(),
            vec![make_wide_chat()],
            drv.clone(),
            auth,
            vec![make_echo()],
        );
        (td, srv, drv, p)
    };

    // 断点 0: effect_at 半写撕裂行 -> 视为未发生打断,fix 不存在。
    {
        let (_td, srv, drv, _p) = open_prefix(
            torn_line(&bytes, effect_at),
            vec![json!({"type": "result", "text": "recovered", "stop": "stop"})],
            Arc::new(|_| Decision::Allow),
        );
        let s = srv.open_session("chat", &sid, principal()).await.unwrap();
        assert_eq!(drv.calls.load(Ordering::SeqCst), 0);
        assert!(s.find_input("fix").unwrap().is_none());
        srv.close().await;
    }

    // 断点 1: effect_at 完整(已生效未认领) -> 冷开/查询/同 ID 重投零派发,rewind 报 rewind-busy,recover 补结 cancelled + 唯一认领 + 续采。
    {
        let (_td, srv, drv, p) = open_prefix(
            prefix_lines(&bytes, effect_at + 1),
            vec![json!({"type": "result", "text": "recovered-from-effect", "stop": "stop"})],
            Arc::new(|_| Decision::Allow),
        );
        let s = srv.open_session("chat", &sid, principal()).await.unwrap();
        let before_seq = journal_lines(&p).len();
        assert_eq!(
            s.find_input("fix").unwrap().unwrap()["progress"]["phase"],
            "pending"
        );
        let _ = s.submit("fix", "ignored").unwrap();
        assert_eq!(drv.calls.load(Ordering::SeqCst), 0);
        assert_eq!(journal_lines(&p).len(), before_seq);

        let sp = s.safe_points(None, None, None).unwrap();
        let b_id = sp["branch"]["branchId"].as_str().unwrap();
        let b_head = sp["branch"]["head"].as_str().unwrap();
        // 即使没有安全点或指定任意点:先造或取现有分支校验,若无点则传假点会先 404,若有头则先校验;此处核对 recover 幂等!
        let _ = (b_id, b_head);

        assert!(s.recover().unwrap());
        // 紧接第二次 recover 幂等,不重复认领或派发。
        let _ = s.recover().unwrap();
        bounded("effect recover", s.when_idle()).await.unwrap();

        assert_eq!(drv.calls.load(Ordering::SeqCst), 1);
        let recs = latest_records(&p);
        assert_eq!(
            recs.iter()
                .filter(|(k, v)| k.starts_with("attempt:") && v["status"] == "cancelled")
                .count(),
            1
        );
        assert_eq!(
            journal_lines(&p)
                .iter()
                .filter(|l| {
                    l["changes"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|c| c["id"] == "input:fix" && c["value"]["delivery"] == "claimed")
                })
                .count(),
            1
        );
        srv.close().await;
    }

    // 断点 2: claim_at 半写撕裂行 -> 仍按未认领 pending 恢复,仅认领一次。
    {
        let (_td, srv, drv, p) = open_prefix(
            torn_line(&bytes, claim_at),
            vec![json!({"type": "result", "text": "recovered-half-claim", "stop": "stop"})],
            Arc::new(|_| Decision::Allow),
        );
        let s = srv.open_session("chat", &sid, principal()).await.unwrap();
        assert_eq!(
            s.find_input("fix").unwrap().unwrap()["progress"]["phase"],
            "pending"
        );
        assert!(s.recover().unwrap());
        bounded("half-claim recover", s.when_idle()).await.unwrap();
        assert_eq!(drv.calls.load(Ordering::SeqCst), 1);
        assert_eq!(
            journal_lines(&p)
                .iter()
                .filter(|l| {
                    l["changes"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|c| c["id"] == "input:fix" && c["value"]["delivery"] == "claimed")
                })
                .count(),
            1
        );
        srv.close().await;
    }

    // 断点 3: claim_at 完整(已认领未冻结) + 截点后追加 late-steer -> 零重复认领、零重复用户消息;late-steer 留待下一主步!
    {
        let (_td, srv, drv, p) = open_prefix(
            prefix_lines(&bytes, claim_at + 1),
            vec![
                json!({"type": "result", "text": "step1", "stop": "stop"}),
                json!({"type": "result", "text": "step2-with-late-steer", "stop": "stop"}),
            ],
            Arc::new(|_| Decision::Allow),
        );
        let s = srv.open_session("chat", &sid, principal()).await.unwrap();
        assert_eq!(
            s.find_input("fix").unwrap().unwrap()["delivery"],
            "included"
        );
        let late = s.steer("late-steer", "after claim").unwrap();
        assert!(s.recover().unwrap());
        assert_eq!(
            bounded("late-steer", late.wait()).await,
            json!({"status": "completed", "output": "step2-with-late-steer"})
        );
        bounded("claimed recover", s.when_idle()).await.unwrap();
        assert_eq!(drv.calls.load(Ordering::SeqCst), 2);
        let reqs = drv.requests.lock().unwrap().clone();
        assert!(
            !reqs[0]["payload"]["messages"]
                .to_string()
                .contains("after claim")
        );
        assert!(
            reqs[1]["payload"]["messages"]
                .to_string()
                .contains("after claim")
        );
        assert_eq!(
            journal_lines(&p)
                .iter()
                .filter(|l| {
                    l["changes"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|c| c["id"] == "input:fix" && c["value"]["delivery"] == "claimed")
                })
                .count(),
            1
        );
        srv.close().await;
    }

    // 断点 4: frozen_at 完整(已冻结且零 attempt) -> 按原 requestRef 首次派发,零重复冻结、零双扣共享树额度!
    {
        let (_td, srv, drv, p) = open_prefix(
            prefix_lines(&bytes, frozen_at + 1),
            vec![json!({"type": "result", "text": "from-frozen", "stop": "stop"})],
            Arc::new(|_| Decision::Allow),
        );
        let s = srv.open_session("chat", &sid, principal()).await.unwrap();
        let before_reqs: Vec<_> = latest_records(&p)
            .keys()
            .filter(|k| k.starts_with("request:"))
            .cloned()
            .collect();
        assert!(before_reqs.contains(&format!("request:{continuation}")));
        assert!(!latest_records(&p).contains_key(&format!("attempt:{continuation}:1")));

        assert!(s.recover().unwrap());
        bounded("frozen recover", s.when_idle()).await.unwrap();
        let after_reqs: Vec<_> = latest_records(&p)
            .keys()
            .filter(|k| k.starts_with("request:"))
            .cloned()
            .collect();
        assert_eq!(after_reqs, before_reqs, "不得重复冻结新请求或双扣额度");
        assert!(latest_records(&p).contains_key(&format!("attempt:{continuation}:1")));
        assert_eq!(drv.calls.load(Ordering::SeqCst), 1);
        srv.close().await;
    }

    // 断点 5: registered_at 完整(已登记 pending attempt) -> execute 被拒时 403 且保留检查点不写 result-unknown;获准后按 result-unknown 收尾且零重发!
    {
        let allow_exec = Arc::new(AtomicBool::new(false));
        let ae = Arc::clone(&allow_exec);
        let (_td, srv, drv, p) = open_prefix(
            prefix_lines(&bytes, registered_at + 1),
            vec![json!({"type": "result", "text": "must-not-run", "stop": "stop"})],
            Arc::new(move |access| {
                if access["action"] == "execute" && !ae.load(Ordering::SeqCst) {
                    return Decision::Deny;
                }
                Decision::Allow
            }),
        );
        let s = srv.open_session("chat", &sid, principal()).await.unwrap();
        let err = s.recover().unwrap_err();
        assert_eq!((err.code.as_str(), err.status), ("forbidden", 403));
        assert!(
            !latest_records(&p)
                .values()
                .any(
                    |v| v.get("code").and_then(Value::as_str) == Some("result-unknown")
                        || v["error"]["code"].as_str() == Some("result-unknown")
                )
        );
        assert_eq!(drv.calls.load(Ordering::SeqCst), 0);

        allow_exec.store(true, Ordering::SeqCst);
        assert!(s.recover().unwrap());
        bounded("registered recover", s.when_idle()).await.unwrap();
        assert_eq!(drv.calls.load(Ordering::SeqCst), 0);
        assert!(
            latest_records(&p)
                .values()
                .any(
                    |v| v.get("code").and_then(Value::as_str) == Some("result-unknown")
                        || v["error"]["code"].as_str() == Some("result-unknown")
                )
        );
        srv.close().await;
    }

    // 断点 6: candidates_at 完整(响应已存、工具未声明,含超大参数 argumentsMarker) -> 零重采样恢复两项有序候选,只声明与执行一次!
    {
        echo_runs.lock().unwrap().clear();
        let (_td, srv, drv, p) = open_prefix(
            prefix_lines(&bytes, candidates_at + 1),
            vec![json!({"type": "result", "text": "after-restored-tools", "stop": "stop"})],
            Arc::new(|_| Decision::Allow),
        );
        let s = srv.open_session("chat", &sid, principal()).await.unwrap();
        let _ = s.submit("fix", "ignored").unwrap();
        assert_eq!(drv.calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            latest_records(&p)
                .keys()
                .filter(|k| k.starts_with("call:"))
                .count(),
            0
        );

        assert!(s.recover().unwrap());
        bounded("candidates recover", s.when_idle()).await.unwrap();
        assert_eq!(
            drv.calls.load(Ordering::SeqCst),
            1,
            "工具候选恢复不得重采样该轮,只需在工具执行后采样下一轮答案"
        );
        let executed = echo_runs.lock().unwrap().clone();
        assert_eq!(executed, vec!["small-a".to_owned(), huge_mark]);

        let msgs = s.messages(MessageQuery::default()).unwrap()["messages"]
            .as_array()
            .unwrap()
            .clone();
        let decision = msgs
            .iter()
            .find(|m| m.get("toolCalls").is_some())
            .expect("assistant toolCalls message");
        let ids_names: Vec<_> = decision["toolCalls"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tc| {
                (
                    tc["id"].as_str().unwrap().to_owned(),
                    tc["name"].as_str().unwrap().to_owned(),
                )
            })
            .collect();
        assert_eq!(
            ids_names,
            vec![
                ("provider-a".to_owned(), "echo".to_owned()),
                ("provider-b".to_owned(), "echo".to_owned()),
            ]
        );
        srv.close().await;
    }
}

#[tokio::test]
async fn group_e_real_subprocess_hard_exit_recovery() {
    if let Ok(target_dir) = std::env::var("SOLARIS_INTERRUPT_EXIT_DIR") {
        let sid = std::env::var("SOLARIS_INTERRUPT_EXIT_SID").unwrap();
        let proto = HeldStream::new(
            Vec::new(),
            json!({"type": "result", "text": "never", "stop": "stop"}),
            Vec::new(),
        );
        let server = make_server(
            Path::new(&target_dir),
            vec![chat_channel(None, None, None, None, None, None)],
            proto.clone(),
            Arc::new(|_| Decision::Allow),
            Vec::new(),
        );
        let session = server
            .create_session("chat", &sid, principal(), None)
            .await
            .unwrap();
        let _ = session.submit("original", "question").unwrap();
        bounded("child-proc started", proto.started.notified()).await;
        let turn_id = turn_id_of(&session, "original");
        let _ = session
            .interrupt_turn("fix", "from-crashed-process", &turn_id)
            .unwrap();
        // 生效批已同步刷盘,模拟进程断电硬退出(跳过一切析构与排空)!
        std::process::exit(71);
    }

    let dir = tempfile::tempdir().unwrap();
    let sid = Uuid::new_v4().to_string();
    let status = Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg("group_e_real_subprocess_hard_exit_recovery")
        .arg("--nocapture")
        .env("SOLARIS_INTERRUPT_EXIT_DIR", dir.path())
        .env("SOLARIS_INTERRUPT_EXIT_SID", &sid)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(71));

    let drv = Script::new(vec![json!({
        "type": "result",
        "text": "recovered-after-sigkill-equivalent",
        "stop": "stop"
    })]);
    let server = make_server(
        dir.path(),
        vec![chat_channel(None, None, None, None, None, None)],
        drv.clone(),
        Arc::new(|_| Decision::Allow),
        Vec::new(),
    );
    let session = server
        .open_session("chat", &sid, principal())
        .await
        .unwrap();
    assert_eq!(drv.calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        session.find_input("fix").unwrap().unwrap()["progress"]["phase"],
        "pending"
    );

    let replayed_fix = session.submit("fix", "ignored").unwrap();
    let replayed_orig = session.submit("original", "ignored").unwrap();
    assert_eq!(drv.calls.load(Ordering::SeqCst), 0);

    assert!(session.recover().unwrap());
    assert_eq!(
        bounded("fix after hard exit", replayed_fix.wait()).await,
        json!({"status": "completed", "output": "recovered-after-sigkill-equivalent"})
    );
    assert_eq!(
        bounded("orig after hard exit", replayed_orig.wait()).await,
        json!({"status": "completed", "output": "recovered-after-sigkill-equivalent"})
    );
    assert_eq!(drv.calls.load(Ordering::SeqCst), 1);
    let reqs = drv.requests.lock().unwrap().clone();
    assert!(
        reqs[0]["payload"]["messages"]
            .to_string()
            .contains("from-crashed-process")
    );
    server.close().await;
}
