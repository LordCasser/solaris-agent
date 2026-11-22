//! D5:显式 recover 续行 blocked 检查点,而不是把它收成失败。
//!
//! 对齐 `python/tests/test_blocked_resume.py`。blocked 不是失败:拒绝或无法确认时
//! 除到期收尾外零写入;放行后 generation 重发同一冻结请求并只递增 attempt,
//! interactive 续原 turn 且不越过它泵队列,workflow 从原检查点续,loop 只续活动轮。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Clock, Decision, Error, GenerationChannel, Initial,
    LoopChannel, ModelStream, Protocol, ReadOutput, ServerOptions, Session, UsageQuery,
    WorkflowChannel, WorkflowConfiguration, WorkflowContext, define_generation_channel,
    define_interactive_channel, define_loop_channel, define_workflow_channel, use_clock,
};
use tokio::sync::Notify;
use uuid::Uuid;

const START: &str = "2026-01-01T10:00:00.000Z";
const HOUR_MS: i64 = 3_600_000;

static LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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

fn secret() -> solaris_agent::ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
}

fn allow_all() -> Authorize {
    Arc::new(|_access: &Value| Decision::Allow)
}

/// 第一次 execute 放行,第二次无法确认,其后跟随 `allow`。
///
/// generation 在冻结请求和 attempt 1 落盘之后的复查上受阻。
struct ExecuteGate {
    calls: AtomicUsize,
    allow: Mutex<Option<bool>>,
}

impl ExecuteGate {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            allow: Mutex::new(None),
        }
    }

    fn set_allow(&self, allow: bool) {
        *self.allow.lock().unwrap() = Some(allow);
    }
}

fn gate_authorize(gate: Arc<ExecuteGate>) -> Authorize {
    Arc::new(move |access: &Value| {
        if access["action"] != "execute" {
            return Decision::Allow;
        }
        let call = gate.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call == 1 {
            return Decision::Allow;
        }
        if call == 2 {
            return Decision::Unknown;
        }
        match *gate.allow.lock().unwrap() {
            Some(true) => Decision::Allow,
            Some(false) => Decision::Deny,
            None => Decision::Unknown,
        }
    })
}

/// 单一 execute 裁决,其余放行。
struct Switch {
    execute: Mutex<Option<bool>>,
}

impl Switch {
    fn new(execute: Option<bool>) -> Self {
        Self {
            execute: Mutex::new(execute),
        }
    }

    fn set(&self, execute: Option<bool>) {
        *self.execute.lock().unwrap() = execute;
    }
}

fn switch_authorize(switch: Arc<Switch>) -> Authorize {
    Arc::new(move |access: &Value| {
        if access["action"] != "execute" {
            return Decision::Allow;
        }
        match *switch.execute.lock().unwrap() {
            Some(true) => Decision::Allow,
            Some(false) => Decision::Deny,
            None => Decision::Unknown,
        }
    })
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-blocked-{}", Uuid::new_v4()));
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

struct AnswerProtocol {
    calls: AtomicUsize,
    requests: Mutex<Vec<Value>>,
    text: String,
}

impl AnswerProtocol {
    fn new(text: &str) -> Self {
        Self {
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
            text: text.into(),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for AnswerProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        let text = self.text.clone();
        Ok(Box::pin(futures_util::stream::once(async move {
            Ok(json!({"type": "result", "text": text, "stop": "stop"}))
        })))
    }
}

/// 记下请求并停在释放之前,用来观察续行还没泵队列的窗口。
struct HoldingProtocol {
    calls: AtomicUsize,
    started: Notify,
    opened: AtomicBool,
    release: Notify,
    released: AtomicBool,
}

impl HoldingProtocol {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
            started: Notify::new(),
            opened: AtomicBool::new(false),
            release: Notify::new(),
            released: AtomicBool::new(false),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    async fn wait_started(&self) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !self.opened.load(Ordering::SeqCst) {
                self.started.notified().await;
            }
        })
        .await
        .expect("续行没有发出模型调用");
    }

    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.release.notify_waiters();
    }
}

#[async_trait]
impl Protocol for HoldingProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.opened.store(true, Ordering::SeqCst);
        self.started.notify_waiters();
        while !self.released.load(Ordering::SeqCst) {
            self.release.notified().await;
        }
        Ok(Box::pin(futures_util::stream::once(async move {
            Ok(json!({"type": "result", "text": "answer", "stop": "stop"}))
        })))
    }
}

fn uppercase() -> ReadOutput {
    Arc::new(|text: &str, _content: &Value| Ok(json!({"text": text.to_uppercase()})))
}

fn generation_channel(timeout_ms: Option<u64>) -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        timeout_ms,
        read_output: Some(uppercase()),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn chat_channel() -> Channel {
    define_interactive_channel(solaris_agent::InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn ask_configuration() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "ask".into(),
        model: "prov/text".into(),
        instructions: "Probe.".into(),
        ..Default::default()
    }
}

fn assemble(
    data_dir: &Path,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize,
        resolve_credential: secret(),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

fn journal_path(data_dir: &Path, channel: &str, session: &Session) -> PathBuf {
    data_dir
        .join(channel)
        .join(format!("{}.jsonl", session.session_id()))
}

fn changes(data_dir: &Path, channel: &str, session: &Session) -> Vec<Value> {
    let text = std::fs::read_to_string(journal_path(data_dir, channel, session)).unwrap();
    text.lines()
        .flat_map(|line| {
            serde_json::from_str::<Value>(line).unwrap()["changes"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        })
        .collect()
}

fn latest(changes: &[Value], id: &str) -> Value {
    changes
        .iter()
        .filter(|change| change["id"] == id)
        .next_back()
        .unwrap()["value"]
        .clone()
}

fn request_ref(changes: &[Value]) -> String {
    let mut refs: Vec<&str> = changes
        .iter()
        .filter_map(|change| change["id"].as_str())
        .filter_map(|id| id.strip_prefix("request:"))
        .collect();
    refs.sort_unstable();
    refs.dedup();
    assert_eq!(refs.len(), 1, "generation 只冻结一条请求, got {refs:?}");
    refs[0].to_owned()
}

fn writes(changes: &[Value], id: &str) -> usize {
    changes.iter().filter(|change| change["id"] == id).count()
}

async fn bounded(wait: impl std::future::Future<Output = Value>) -> Value {
    tokio::time::timeout(Duration::from_secs(2), wait)
        .await
        .expect("等待终态超时")
}

struct RestoreClock(Arc<Clock>);

impl Drop for RestoreClock {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.0));
    }
}

struct Armed {
    at: i64,
    cancelled: Arc<AtomicBool>,
    wake: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

struct FakeClock {
    current: AtomicI64,
    armed: Mutex<Vec<Armed>>,
}

impl FakeClock {
    fn install() -> (Arc<Self>, RestoreClock) {
        let fake = Arc::new(Self {
            current: AtomicI64::new(millis(START)),
            armed: Mutex::new(Vec::new()),
        });
        let (reads, slots) = (Arc::clone(&fake), Arc::clone(&fake));
        let previous = use_clock(Arc::new(Clock::new(
            move || reads.current.load(Ordering::SeqCst),
            move |delay, wake| {
                let cancelled = Arc::new(AtomicBool::new(false));
                let at = slots.current.load(Ordering::SeqCst) + delay.as_millis() as i64;
                slots.armed.lock().unwrap().push(Armed {
                    at,
                    cancelled: Arc::clone(&cancelled),
                    wake: Mutex::new(Some(wake)),
                });
                Box::new(move || cancelled.store(true, Ordering::SeqCst))
            },
        )));
        (fake, RestoreClock(previous))
    }

    fn at(&self, instant: &str) {
        self.current.store(millis(instant), Ordering::SeqCst);
    }

    fn fire_due(&self) -> usize {
        let now = self.current.load(Ordering::SeqCst);
        let (fired, kept): (Vec<Armed>, Vec<Armed>) =
            std::mem::take(&mut *self.armed.lock().unwrap())
                .into_iter()
                .partition(|timer| !timer.cancelled.load(Ordering::SeqCst) && timer.at <= now);
        let count = fired.len();
        *self.armed.lock().unwrap() = kept;
        for timer in fired {
            timer.cancelled.store(true, Ordering::SeqCst);
            if let Some(wake) = timer.wake.lock().unwrap().take() {
                wake();
            }
        }
        count
    }
}

fn millis(instant: &str) -> i64 {
    DateTime::parse_from_rfc3339(instant)
        .unwrap()
        .with_timezone(&Utc)
        .timestamp_millis()
}

async fn block_generation(
    data_dir: &Path,
    timeout_ms: Option<u64>,
) -> (
    AgentServer,
    Arc<Session>,
    Arc<AnswerProtocol>,
    Arc<ExecuteGate>,
) {
    let protocol = Arc::new(AnswerProtocol::new("answer"));
    let gate = Arc::new(ExecuteGate::new());
    let server = assemble(
        data_dir,
        generation_channel(timeout_ms),
        protocol.clone(),
        gate_authorize(Arc::clone(&gate)),
    );
    let session = server
        .create_session("gen", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "hello").unwrap();
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    assert_eq!(protocol.calls(), 0);
    (server, session, protocol, gate)
}

#[tokio::test]
async fn generation_blocked_resumes_same_request_and_increments_attempt() {
    let _lock = LOCK.lock().await;
    let data_dir = TempDir::new();
    let (server, session, protocol, gate) = block_generation(data_dir.path(), Some(60_000)).await;
    let log = changes(data_dir.path(), "gen", &session);
    let reference = request_ref(&log);
    let deadline = latest(&log, "input:r1")["deadlineAt"].clone();
    gate.set_allow(true);
    assert!(session.recover().unwrap());
    assert_eq!(
        bounded(session.submit("r1", "hello").unwrap().wait()).await,
        json!({"status": "completed", "output": {"text": "ANSWER"}})
    );
    assert_eq!(protocol.calls(), 1);
    let log = changes(data_dir.path(), "gen", &session);
    assert_eq!(request_ref(&log), reference);
    assert!(
        log.iter().all(|change| !change["id"]
            .as_str()
            .unwrap_or_default()
            .starts_with("conversation:")),
        "generation 续行不开 conversation"
    );
    let failed = latest(&log, &format!("attempt:{reference}:1"));
    let succeeded = latest(&log, &format!("attempt:{reference}:2"));
    assert_eq!(failed["status"], "failed");
    assert_eq!(succeeded["status"], "succeeded");
    assert_eq!(succeeded["number"], 2);
    assert_eq!(latest(&log, "input:r1")["deadlineAt"], deadline);
    server.close().await;
}

#[tokio::test]
async fn interactive_blocked_resumes_the_original_turn_without_pumping() {
    let _lock = LOCK.lock().await;
    let data_dir = TempDir::new();
    let protocol = Arc::new(HoldingProtocol::new());
    let switch = Arc::new(Switch::new(None));
    let server = assemble(
        data_dir.path(),
        chat_channel(),
        protocol.clone(),
        switch_authorize(Arc::clone(&switch)),
    );
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let first = session.submit("r1", "question-1").unwrap();
    assert_eq!(
        bounded(first.wait()).await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    let second = session.submit("r2", "question-2").unwrap();
    let turn_id = latest(&changes(data_dir.path(), "chat", &session), "input:r1")["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    switch.set(Some(true));
    assert!(session.recover().unwrap());
    protocol.wait_started().await;
    assert_eq!(protocol.calls(), 1);
    let log = changes(data_dir.path(), "chat", &session);
    assert_eq!(latest(&log, "input:r1")["turnId"], turn_id);
    assert_eq!(
        latest(&log, &format!("turn:{turn_id}"))["status"],
        "running"
    );
    let queued = latest(&log, "input:r2");
    assert_eq!(queued["status"], "queued");
    assert!(queued.get("turnId").is_none(), "不越过 blocked 去泵队列");
    protocol.release();
    assert_eq!(
        bounded(first.wait()).await,
        json!({"status": "completed", "output": "answer"})
    );
    assert_eq!(
        bounded(second.wait()).await,
        json!({"status": "completed", "output": "answer"})
    );
    assert_eq!(protocol.calls(), 2);
    server.close().await;
}

#[tokio::test]
async fn workflow_blocked_resumes_the_original_checkpoint() {
    let _lock = LOCK.lock().await;
    let data_dir = TempDir::new();
    let seen = Arc::new(Mutex::new(Value::Null));
    let advance: Advance = {
        let seen = Arc::clone(&seen);
        Arc::new(move |checkpoint, ctx: WorkflowContext| {
            let seen = Arc::clone(&seen);
            Box::pin(async move {
                let saved = checkpoint["saved"].clone();
                *seen.lock().unwrap() = saved.clone();
                if saved.get("1").is_none() {
                    ctx.save(json!({"phase": 1}))?;
                    return Err(Error::new("authorization-unavailable", 503));
                }
                ctx.finish(json!({"ok": true}))
            })
        })
    };
    let initial: Initial = Arc::new(|_content: &str| Ok(json!({"n": 1})));
    let channel = define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![ask_configuration()],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        initial,
        progress: None,
        advance,
        read_output: None,
        delegation: None,
        timeout_ms: None,
    })
    .unwrap()
    .into();
    let server = assemble(
        data_dir.path(),
        channel,
        Arc::new(AnswerProtocol::new("unused")),
        allow_all(),
    );
    let session = server
        .create_session("flow", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    let log = changes(data_dir.path(), "flow", &session);
    assert_eq!(
        latest(&log, "workflow")["saved"],
        json!({"1": {"phase": 1}})
    );
    let revisions = writes(&log, "workflow");
    assert!(session.recover().unwrap());
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "completed", "output": {"ok": true}})
    );
    assert_eq!(*seen.lock().unwrap(), json!({"1": {"phase": 1}}));
    let log = changes(data_dir.path(), "flow", &session);
    assert_eq!(latest(&log, "workflow")["saved"]["1"], json!({"phase": 1}));
    assert_eq!(writes(&log, "workflow"), revisions, "续行不重写检查点");
    assert_eq!(record_ids(&log, "input:"), ["input:r1"]);
    server.close().await;
}

#[tokio::test]
async fn loop_blocked_resumes_the_active_round_or_stays_blocked() {
    let _lock = LOCK.lock().await;
    let data_dir = TempDir::new();
    let (clock, _restore) = FakeClock::install();
    let phase = Arc::new(AtomicUsize::new(0));
    let advance: Advance = {
        let phase = Arc::clone(&phase);
        Arc::new(move |_checkpoint, ctx: WorkflowContext| {
            let n = phase.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if n == 0 {
                    ctx.save(json!({"phase": 1}))?;
                    return Err(Error::new("authorization-unavailable", 503));
                }
                ctx.finish(json!({"ok": true}))
            })
        })
    };
    let channel = loop_channel(
        advance,
        Arc::new(|content: &str| Ok(json!({"question": content}))),
    );
    let opened = assemble(
        data_dir.path(),
        channel,
        Arc::new(AnswerProtocol::new("unused")),
        allow_all(),
    );
    let session = opened
        .create_session("tick", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let submission = session.submit("r1", "daily").unwrap();
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    let view = session.view().unwrap();
    assert_eq!(view["loop"]["active"], "r1");
    assert_eq!(view["loop"]["blocked"], "authorization-unavailable");
    assert!(session.recover().unwrap());
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "completed", "output": {"ok": true}})
    );
    let view = session.view().unwrap();
    assert!(
        view["loop"].get("blocked").is_none(),
        "轮级受阻随轮收尾清除"
    );
    assert!(view["loop"]["active"].is_null());
    let log = changes(data_dir.path(), "tick", &session);
    assert_eq!(record_ids(&log, "input:"), ["input:r1"]);
    opened.close().await;

    let (_clock, _restore_again) = FakeClock::install();
    let parses = Arc::new(AtomicUsize::new(0));
    let initial: Initial = {
        let parses = Arc::clone(&parses);
        Arc::new(move |content: &str| {
            if parses.fetch_add(1, Ordering::SeqCst) > 0 {
                return Err(Error::new("bad", 400));
            }
            Ok(json!({"question": content}))
        })
    };
    let held = loop_channel(
        Arc::new(|_checkpoint, ctx: WorkflowContext| {
            Box::pin(async move { ctx.finish(json!({"ok": true})) })
        }),
        initial,
    );
    let schedule_dir = data_dir.path().join("schedule");
    std::fs::create_dir_all(&schedule_dir).unwrap();
    let server = assemble(
        &schedule_dir,
        held,
        Arc::new(AnswerProtocol::new("unused")),
        allow_all(),
    );
    let schedule = server
        .create_session("tick", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    assert_eq!(
        bounded(schedule.submit("r1", "daily").unwrap().wait()).await["status"],
        "completed"
    );
    let next_at = schedule.view().unwrap()["loop"]["nextAt"]
        .as_str()
        .unwrap()
        .to_owned();
    _clock.at(&next_at);
    assert_eq!(_clock.fire_due(), 1);
    assert_eq!(schedule.view().unwrap()["loop"]["blocked"], "invalid-input");
    let before = std::fs::read(journal_path(&schedule_dir, "tick", &schedule)).unwrap();
    assert!(!schedule.recover().unwrap());
    assert_eq!(
        std::fs::read(journal_path(&schedule_dir, "tick", &schedule)).unwrap(),
        before,
        "没有活动轮的调度级受阻零写入"
    );
    assert_eq!(schedule.view().unwrap()["loop"]["blocked"], "invalid-input");
    let log = changes(&schedule_dir, "tick", &schedule);
    assert_eq!(record_ids(&log, "input:"), ["input:r1"]);
    server.close().await;
    let _ = clock;
}

fn record_ids(changes: &[Value], prefix: &str) -> Vec<String> {
    let mut ids: Vec<String> = changes
        .iter()
        .filter_map(|change| change["id"].as_str())
        .filter(|id| id.starts_with(prefix))
        .map(str::to_owned)
        .collect();
    ids.sort();
    ids.dedup();
    ids
}

fn loop_channel(advance: Advance, initial: Initial) -> Channel {
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: HOUR_MS as u64,
        configurations: vec![ask_configuration()],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        initial,
        progress: None,
        advance,
        read_output: None,
        delegation: None,
    })
    .unwrap()
    .into()
}

#[tokio::test]
async fn refused_recover_keeps_blocked_without_writes() {
    let _lock = LOCK.lock().await;
    let data_dir = TempDir::new();
    let (server, session, protocol, _gate) = block_generation(data_dir.path(), Some(60_000)).await;
    let log = changes(data_dir.path(), "gen", &session);
    let reference = request_ref(&log);
    let deadline = latest(&log, "input:r1")["deadlineAt"].clone();
    let before_usage = session
        .usage(UsageQuery {
            request_id: Some("r1"),
            ..Default::default()
        })
        .unwrap();
    let before = std::fs::read(journal_path(data_dir.path(), "gen", &session)).unwrap();
    let error = session.recover().unwrap_err();
    assert_eq!(error.code, "authorization-unavailable");
    assert_eq!(
        std::fs::read(journal_path(data_dir.path(), "gen", &session)).unwrap(),
        before
    );
    let record = latest(&changes(data_dir.path(), "gen", &session), "input:r1");
    assert_eq!(record["status"], "blocked");
    assert_eq!(record["code"], "authorization-unavailable");
    assert_eq!(record["deadlineAt"], deadline);
    assert_eq!(
        session
            .usage(UsageQuery {
                request_id: Some("r1"),
                ..Default::default()
            })
            .unwrap(),
        before_usage
    );
    let log = changes(data_dir.path(), "gen", &session);
    assert_eq!(
        latest(&log, &format!("attempt:{reference}:1"))["status"],
        "failed"
    );
    assert!(
        log.iter()
            .all(|change| change["id"] != format!("attempt:{reference}:2"))
    );
    assert_eq!(protocol.calls(), 0);
    assert_eq!(
        bounded(session.submit("r1", "hello").unwrap().wait()).await["status"],
        "blocked"
    );
    server.close().await;
}

#[tokio::test]
async fn expired_blocked_checkpoint_settles_as_deadline() {
    let _lock = LOCK.lock().await;
    let data_dir = TempDir::new();
    let (_clock, _restore) = FakeClock::install();
    let (server, session, protocol, _gate) = block_generation(data_dir.path(), Some(1_000)).await;
    let deadline =
        latest(&changes(data_dir.path(), "gen", &session), "input:r1")["deadlineAt"].clone();
    _clock.at("2026-01-01T10:00:02.000Z");
    let error = session.recover().unwrap_err();
    assert_eq!(error.code, "authorization-unavailable");
    let record = latest(&changes(data_dir.path(), "gen", &session), "input:r1");
    assert_eq!(record["status"], "failed");
    assert_eq!(record["code"], "deadline");
    assert_eq!(record["deadlineAt"], deadline);
    assert_eq!(protocol.calls(), 0);
    assert_eq!(session.view().unwrap()["status"], "failed");
    server.close().await;
}

#[tokio::test]
async fn cold_reopen_resumes_the_same_generation_request() {
    let _lock = LOCK.lock().await;
    let data_dir = TempDir::new();
    let (server, session, first_protocol, gate) = block_generation(data_dir.path(), None).await;
    let reference = request_ref(&changes(data_dir.path(), "gen", &session));
    let session_id = session.session_id().to_owned();
    server.close().await;
    gate.set_allow(true);
    let protocol = Arc::new(AnswerProtocol::new("answer"));
    let reopened = assemble(
        data_dir.path(),
        generation_channel(None),
        protocol.clone(),
        gate_authorize(Arc::clone(&gate)),
    );
    let restored = reopened
        .create_session("gen", &session_id, principal(), None)
        .await
        .unwrap();
    assert_eq!(restored.view().unwrap()["status"], "blocked");
    let submission = restored.submit("r1", "hello").unwrap();
    assert_eq!(bounded(submission.wait()).await["status"], "blocked");
    assert!(restored.recover().unwrap());
    assert_eq!(
        bounded(submission.wait()).await,
        json!({"status": "completed", "output": {"text": "ANSWER"}})
    );
    assert_eq!(protocol.calls(), 1);
    assert_eq!(first_protocol.calls(), 0);
    let log = changes(data_dir.path(), "gen", &restored);
    assert_eq!(request_ref(&log), reference);
    assert_eq!(
        latest(&log, &format!("attempt:{reference}:2"))["status"],
        "succeeded"
    );
    assert!(log.iter().all(|change| {
        !change["id"]
            .as_str()
            .unwrap_or_default()
            .starts_with("conversation:")
    }));
    reopened.close().await;
}
