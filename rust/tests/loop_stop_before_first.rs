//! 首次接纳前的 loop 会话停止（D6）。对齐 `python/tests/test_loop_stop_before_first.py`。
//!
//! 时钟是进程级时间来源，本文件用例经 `SERIAL` 串行安装。持久时间戳是 `Z`
//! 结尾的毫秒 ISO 文本。`cancel` 在没有在途轮时不挂起，宿主 `initial` 里用
//! `now_or_never` 同步跑完那一次停止。

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use futures_util::FutureExt;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, CancelOptions, CancelScope, Channel, Clock, Decision, Error, Initial,
    LoopChannel, ModelStream, Protocol, ResolveCredential, ServerOptions, Session,
    WorkflowConfiguration, WorkflowContext, define_loop_channel, use_clock,
};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

const START: &str = "2026-01-01T10:00:00.000Z";
const START_MS: i64 = 1_767_261_600_000;
const HOUR_MS: i64 = 3_600_000;

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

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

fn secret() -> ResolveCredential {
    Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into()))
}

fn session_scope() -> CancelOptions<'static> {
    CancelOptions {
        scope: Some(CancelScope::Session),
        ..CancelOptions::default()
    }
}

fn current_turn() -> CancelOptions<'static> {
    CancelOptions {
        scope: Some(CancelScope::CurrentTurn),
        ..CancelOptions::default()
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
    fn install() -> Arc<Self> {
        let fake = Arc::new(Self {
            current: AtomicI64::new(START_MS),
            armed: Mutex::new(Vec::new()),
        });
        let (reads, slots) = (Arc::clone(&fake), Arc::clone(&fake));
        use_clock(Arc::new(Clock::new(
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
        fake
    }

    fn at(&self, instant: &str) {
        self.current.store(millis(instant), Ordering::SeqCst);
    }

    fn alive(&self) -> Vec<String> {
        self.armed
            .lock()
            .unwrap()
            .iter()
            .filter(|timer| !timer.cancelled.load(Ordering::SeqCst))
            .map(|timer| stamp(timer.at))
            .collect()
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

fn stamp(milliseconds: i64) -> String {
    DateTime::from_timestamp_millis(milliseconds)
        .unwrap()
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

struct ScriptProtocol;

#[async_trait]
impl Protocol for ScriptProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        Ok(Box::pin(futures_util::stream::once(async {
            Ok(json!({"type": "result", "text": "answer", "stop": "stop"}))
        })))
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-loop-stop-{}", Uuid::new_v4()));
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

fn finish() -> Advance {
    Arc::new(|_checkpoint: Value, ctx: WorkflowContext| {
        Box::pin(async move { ctx.finish(json!({"done": true})) })
    })
}

fn channel(initial_calls: &Arc<AtomicUsize>, initial: Option<Initial>) -> Channel {
    let calls = Arc::clone(initial_calls);
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: HOUR_MS as u64,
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
        initial: initial.unwrap_or_else(|| {
            Arc::new(move |content: &str| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"question": content}))
            })
        }),
        advance: finish(),
        read_output: None,
        delegation: None,
    })
    .unwrap()
    .into()
}

fn assemble(data_dir: &Path, channel: Channel) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow),
        resolve_credential: secret(),
        protocol: Some(Arc::new(ScriptProtocol)),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

async fn open(server: &AgentServer, session_id: &str) -> Arc<Session> {
    server
        .create_session("tick", session_id, principal(), None)
        .await
        .unwrap()
}

fn journal_path(data_dir: &Path, session: &Session) -> PathBuf {
    data_dir
        .join("tick")
        .join(format!("{}.jsonl", session.session_id()))
}

fn journal_bytes(data_dir: &Path, session: &Session) -> Vec<u8> {
    std::fs::read(journal_path(data_dir, session)).unwrap()
}

fn changes(data_dir: &Path, session: &Session) -> Vec<Value> {
    String::from_utf8(journal_bytes(data_dir, session))
        .unwrap()
        .lines()
        .flat_map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            row["changes"].as_array().cloned().unwrap_or_default()
        })
        .collect()
}

fn loop_records(data_dir: &Path, session: &Session) -> Vec<Value> {
    changes(data_dir, session)
        .into_iter()
        .filter(|change| change["id"] == "loop")
        .map(|change| change["value"].clone())
        .collect()
}

#[tokio::test]
async fn session_stop_before_first_admission_persists() {
    let _serial = SERIAL.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let server = assemble(data_dir.path(), channel(&calls, None));
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    let receipt = session.cancel(session_scope()).await.unwrap();
    assert_eq!(
        receipt,
        json!({
            "sessionId": session.session_id(),
            "status": "stopped",
            "cancelRequested": true,
        })
    );
    let loops = loop_records(data_dir.path(), &session);
    assert_eq!(loops.len(), 1);
    assert_eq!(loops[0]["rounds"], 0);
    assert!(loops[0]["stoppedAt"].is_string());
    assert!(loops[0].get("anchorAt").is_none());
    assert!(loops[0].get("first").is_none());
    assert!(!changes(data_dir.path(), &session).iter().any(|change| {
        change["id"]
            .as_str()
            .unwrap_or_default()
            .starts_with("input:")
    }));
    assert!(
        !changes(data_dir.path(), &session)
            .iter()
            .any(|change| change["id"] == "workflow")
    );
    assert_eq!(
        session.view().unwrap()["loop"],
        json!({
            "status": "stopped",
            "active": null,
            "rounds": 0,
            "stoppedAt": loops[0]["stoppedAt"],
        })
    );
    assert!(clock.alive().is_empty());
    assert!(session.find_input("r1").unwrap().is_none());
    let before = journal_bytes(data_dir.path(), &session);
    assert_eq!(session.cancel(session_scope()).await.unwrap(), receipt);
    assert_eq!(journal_bytes(data_dir.path(), &session), before);
    server.close().await;
}

#[tokio::test]
async fn submit_after_stop_is_loop_stopped_and_admits_nothing() {
    let _serial = SERIAL.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let server = assemble(data_dir.path(), channel(&calls, None));
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    session.cancel(session_scope()).await.unwrap();
    let before = journal_bytes(data_dir.path(), &session);
    let error = session.submit("r1", "daily").unwrap_err();
    assert_eq!((error.code.as_str(), error.status), ("loop-stopped", 409));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(session.find_input("r1").unwrap().is_none());
    assert_eq!(session.view().unwrap()["loop"]["rounds"], 0);
    assert!(clock.alive().is_empty());
    assert_eq!(journal_bytes(data_dir.path(), &session), before);
    server.close().await;
}

#[tokio::test]
async fn recover_after_stop_does_not_revive() {
    let _serial = SERIAL.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let flow = channel(&calls, None);
    let session_id = Uuid::new_v4().to_string();
    let server = assemble(data_dir.path(), flow.clone());
    let session = open(&server, &session_id).await;
    session.cancel(session_scope()).await.unwrap();
    let stopped_at = session.view().unwrap()["loop"]["stoppedAt"].clone();
    server.close().await;
    let restored_server = assemble(data_dir.path(), flow);
    let restored = open(&restored_server, &session_id).await;
    let before = journal_bytes(data_dir.path(), &restored);
    assert!(!restored.recover().unwrap());
    assert!(restored.find_input("r1").unwrap().is_none());
    assert_eq!(
        restored.view().unwrap()["loop"],
        json!({
            "status": "stopped",
            "active": null,
            "rounds": 0,
            "stoppedAt": stopped_at,
        })
    );
    assert!(clock.alive().is_empty());
    assert_eq!(journal_bytes(data_dir.path(), &restored), before);
    clock.at("2026-01-01T12:00:00.000Z");
    assert!(!restored.recover().unwrap());
    assert_eq!(clock.fire_due(), 0);
    assert!(clock.alive().is_empty());
    assert!(restored.find_input("r1").unwrap().is_none());
    let error = restored.submit("r1", "daily").unwrap_err();
    assert_eq!((error.code.as_str(), error.status), ("loop-stopped", 409));
    assert_eq!(journal_bytes(data_dir.path(), &restored), before);
    restored_server.close().await;
}

#[tokio::test]
async fn current_turn_without_a_round_writes_nothing() {
    let _serial = SERIAL.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let server = assemble(data_dir.path(), channel(&calls, None));
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    let before = journal_bytes(data_dir.path(), &session);
    let error = session.cancel(current_turn()).await.unwrap_err();
    assert_eq!(
        (error.code.as_str(), error.status),
        ("nothing-to-cancel", 409)
    );
    assert_eq!(journal_bytes(data_dir.path(), &session), before);
    assert!(session.view().unwrap().get("loop").is_none());
    assert!(session.find_input("r1").unwrap().is_none());
    assert!(clock.alive().is_empty());
    server.close().await;
}

#[tokio::test]
async fn stop_during_first_initial_does_not_create_a_round() {
    let _serial = SERIAL.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let slot: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let hooked = Arc::clone(&slot);
    let seen = Arc::clone(&calls);
    let initial: Initial = Arc::new(move |content: &str| {
        seen.fetch_add(1, Ordering::SeqCst);
        let session = hooked.lock().unwrap().clone().expect("session");
        session
            .cancel(session_scope())
            .now_or_never()
            .expect("首次接纳前的停止不该挂起")
            .unwrap();
        Ok(json!({"question": content}))
    });
    let server = assemble(data_dir.path(), channel(&calls, Some(initial)));
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    *slot.lock().unwrap() = Some(Arc::clone(&session));
    let error = session.submit("r1", "daily").unwrap_err();
    assert_eq!((error.code.as_str(), error.status), ("loop-stopped", 409));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(session.find_input("r1").unwrap().is_none());
    let loops = loop_records(data_dir.path(), &session);
    assert_eq!(loops.len(), 1);
    assert_eq!(loops[0]["rounds"], 0);
    assert!(loops[0].get("anchorAt").is_none());
    assert!(clock.alive().is_empty());
    assert!(!changes(data_dir.path(), &session).iter().any(|change| {
        change["id"]
            .as_str()
            .unwrap_or_default()
            .starts_with("input:")
    }));
    server.close().await;
}

#[tokio::test]
async fn cancel_after_a_round_keeps_the_round_receipt() {
    let _serial = SERIAL.lock().await;
    let clock = FakeClock::install();
    let data_dir = TempDir::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let server = assemble(data_dir.path(), channel(&calls, None));
    let session = open(&server, &Uuid::new_v4().to_string()).await;
    let submission = session.submit("r1", "daily").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "completed", "output": {"done": true}})
    );
    assert_eq!(
        session.cancel(session_scope()).await.unwrap(),
        json!({"status": "completed", "output": {"done": true}})
    );
    let view = session.view().unwrap();
    assert_eq!(view["loop"]["rounds"], 1);
    assert_eq!(view["loop"]["anchorAt"], START);
    assert_eq!(view["loop"]["status"], "stopped");
    assert!(view["loop"]["stoppedAt"].is_string());
    assert!(clock.alive().is_empty());
    server.close().await;
}
