//! workflow 期限声明:接纳与续行写入 `deadlineAt`,缺省与旧卷不发明该字段。
//!
//! 时钟是进程级的,本文件的用例串行安装并在结束时复原。

use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Clock, Decision, Error, Initial,
    ModelStream, Protocol, ServerOptions, Session, WorkflowChannel, WorkflowConfiguration,
    define_workflow_channel, use_clock,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(5);
const START: &str = "2026-01-01T00:00:00.000Z";
const START_MS: i64 = 1_767_225_600_000;
const TIMEOUT_MS: u64 = 60_000;
const CHANNEL_DEADLINE: &str = "2026-01-01T00:01:00.000Z";
const TIGHT_DEADLINE: &str = "2026-01-01T00:00:01.000Z";
const LATER: &str = "2026-01-01T00:02:00.000Z";
const LATER_MS: i64 = START_MS + 120_000;
const CONTINUED_DEADLINE: &str = "2026-01-01T00:03:00.000Z";

static LOCK: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));

struct FakeClock {
    current: AtomicI64,
}

struct Restore(Arc<Clock>);

impl Drop for Restore {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.0));
    }
}

impl FakeClock {
    fn install() -> (Arc<Self>, Restore) {
        let clock = Arc::new(Self {
            current: AtomicI64::new(START_MS),
        });
        let read = Arc::clone(&clock);
        let previous = use_clock(Arc::new(Clock::new(
            move || read.current.load(Ordering::SeqCst),
            |_delay, _wake| Box::new(|| {}),
        )));
        (clock, Restore(previous))
    }

    fn at(&self, milliseconds: i64) {
        self.current.store(milliseconds, Ordering::SeqCst);
    }
}

struct Counting {
    calls: AtomicUsize,
}

impl Counting {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
        })
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for Counting {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let event = json!({"type": "result", "text": "ANSWER", "stop": "stop"});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(event) },
        )))
    }
}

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

fn initial() -> Initial {
    Arc::new(|content: &str| Ok(json!({"body": content})))
}

fn flow(
    timeout_ms: Option<u64>,
    configuration: Option<Value>,
    advance: Advance,
) -> WorkflowChannel {
    WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Probe.".into(),
            ..Default::default()
        }],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: initial(),
        advance,
        read_output: None,
        delegation: None,
        timeout_ms,
    }
}

fn defined(timeout_ms: Option<u64>, configuration: Option<Value>, advance: Advance) -> Channel {
    define_workflow_channel(flow(timeout_ms, configuration, advance))
        .unwrap()
        .into()
}

fn server(path: &Path, channel: Channel, protocol: Arc<Counting>) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize: Arc::new(|_access: &Value| Decision::Allow) as Authorize,
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

async fn open(owner: &AgentServer) -> Arc<Session> {
    owner
        .create_session("flow", &uuid::Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

async fn settled(submission: &solaris_agent::Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}

fn records(path: &Path, session: &Session) -> serde_json::Map<String, Value> {
    let text = std::fs::read_to_string(
        path.join("flow")
            .join(format!("{}.jsonl", session.session_id())),
    )
    .unwrap();
    let mut records = serde_json::Map::new();
    for line in text.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        for change in row["changes"].as_array().unwrap() {
            records.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    records
}

fn attempts(saved: &serde_json::Map<String, Value>) -> usize {
    saved
        .keys()
        .filter(|key| key.starts_with("attempt:"))
        .count()
}

fn finish_advance() -> Advance {
    Arc::new(|_workflow, context| {
        Box::pin(async move {
            context.finish(json!({"ok": true}))?;
            Ok(())
        })
    })
}

fn park_after(entered: Arc<Notify>, release: Arc<Notify>, body: Advance) -> Advance {
    Arc::new(move |workflow, context| {
        let entered = Arc::clone(&entered);
        let release = Arc::clone(&release);
        let body = Arc::clone(&body);
        let workflow = workflow.clone();
        Box::pin(async move {
            entered.notify_one();
            release.notified().await;
            body(workflow, context).await
        })
    })
}

/// 声明后接纳写下 `deadlineAt`;跨过该时刻后 save/finish/采样都按 deadline 拒绝。
#[tokio::test]
async fn declared_deadline_is_written_and_live_expiry_rejects_progress() {
    let _lock = LOCK.lock().await;
    let (_clock, _restore) = FakeClock::install();
    for kind in ["save", "finish", "sample"] {
        let directory = tempfile::tempdir().unwrap();
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let kind = kind.to_owned();
        let action: Advance = Arc::new(move |_workflow, context| {
            let kind = kind.clone();
            Box::pin(async move {
                let error = match kind.as_str() {
                    "save" => context.save(json!({"phase": 1})).unwrap_err(),
                    "finish" => context.finish(json!({"ok": true})).unwrap_err(),
                    _ => context.request("k", "probe", None).await.unwrap_err(),
                };
                assert_eq!(error.code, "deadline");
                Err(error)
            })
        });
        let protocol = Counting::new();
        let owner = server(
            directory.path(),
            defined(
                Some(TIMEOUT_MS),
                None,
                park_after(Arc::clone(&entered), Arc::clone(&release), action),
            ),
            Arc::clone(&protocol),
        );
        let session = open(&owner).await;
        let submission = session.submit("r1", "go").unwrap();
        tokio::time::timeout(WAIT, entered.notified())
            .await
            .unwrap();
        let admitted = records(directory.path(), &session);
        assert_eq!(admitted["input:r1"]["status"], "accepted");
        assert_eq!(admitted["input:r1"]["acceptedAt"], START);
        assert_eq!(admitted["input:r1"]["deadlineAt"], CHANNEL_DEADLINE);
        _clock.at(START_MS + TIMEOUT_MS as i64);
        release.notify_one();
        assert_eq!(
            settled(&submission).await,
            json!({"status": "failed", "code": "deadline"})
        );
        let terminal = records(directory.path(), &session);
        assert_eq!(terminal["input:r1"]["deadlineAt"], CHANNEL_DEADLINE);
        assert_eq!(terminal["input:r1"]["code"], "deadline");
        assert_eq!(protocol.calls(), 0);
        assert_eq!(attempts(&terminal), 0);
        owner.close().await;
        _clock.at(START_MS);
    }
}

/// 未声明期限时记录没有 `deadlineAt`,完成路径与现在一致。
#[tokio::test]
async fn undeclared_workflow_omits_deadline_and_completes() {
    let _lock = LOCK.lock().await;
    let (_clock, _restore) = FakeClock::install();
    let directory = tempfile::tempdir().unwrap();
    let protocol = Counting::new();
    let owner = server(
        directory.path(),
        defined(None, None, finish_advance()),
        Arc::clone(&protocol),
    );
    let session = open(&owner).await;
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(
        settled(&submission).await,
        json!({"status": "completed", "output": {"ok": true}})
    );
    let saved = records(directory.path(), &session);
    assert!(saved["input:r1"].get("deadlineAt").is_none());
    assert_eq!(saved["input:r1"]["acceptedAt"], START);
    assert_eq!(protocol.calls(), 0);
    owner.close().await;
}

/// 中断输入在原期限之后恢复:failed/deadline,期限不刷新,零派发。
#[tokio::test]
async fn recovery_after_the_deadline_fails_without_refresh_or_dispatch() {
    let _lock = LOCK.lock().await;
    let (clock, _restore) = FakeClock::install();
    let directory = tempfile::tempdir().unwrap();
    let entered = Arc::new(Notify::new());
    let advance: Advance = {
        let entered = Arc::clone(&entered);
        Arc::new(move |_workflow, _context| {
            let entered = Arc::clone(&entered);
            Box::pin(async move {
                entered.notify_one();
                std::future::pending::<()>().await;
                Ok(())
            })
        })
    };
    let channel = defined(Some(TIMEOUT_MS), None, advance);
    let owner = server(directory.path(), channel.clone(), Counting::new());
    let session = open(&owner).await;
    let session_id = session.session_id().to_owned();
    let _submission = session.submit("r1", "go").unwrap();
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .unwrap();
    let admitted = records(directory.path(), &session);
    assert_eq!(admitted["input:r1"]["deadlineAt"], CHANNEL_DEADLINE);
    owner.close().await;
    clock.at(LATER_MS);
    let protocol = Counting::new();
    let owner = server(directory.path(), channel, Arc::clone(&protocol));
    let session = owner
        .open_session("flow", &session_id, principal())
        .await
        .unwrap();
    assert!(session.recover().unwrap());
    let terminal = records(directory.path(), &session);
    assert_eq!(terminal["input:r1"]["status"], "failed");
    assert_eq!(terminal["input:r1"]["code"], "deadline");
    assert_eq!(terminal["input:r1"]["deadlineAt"], CHANNEL_DEADLINE);
    assert_eq!(terminal["input:r1"]["acceptedAt"], START);
    assert_eq!(protocol.calls(), 0);
    assert_eq!(attempts(&terminal), 0);
    owner.close().await;
}

/// 到期的 blocked 检查点按 deadline 收尾,不续行。
#[tokio::test]
async fn expired_blocked_workflow_settles_as_deadline() {
    let _lock = LOCK.lock().await;
    let (clock, _restore) = FakeClock::install();
    let directory = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let advance: Advance = {
        let calls = Arc::clone(&calls);
        Arc::new(move |_workflow, _context| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Err(Error::new("authorization-unavailable", 503)) })
        })
    };
    let protocol = Counting::new();
    let owner = server(
        directory.path(),
        defined(Some(TIMEOUT_MS), None, advance),
        Arc::clone(&protocol),
    );
    let session = open(&owner).await;
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(
        settled(&submission).await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    let deadline = records(directory.path(), &session)["input:r1"]["deadlineAt"].clone();
    assert_eq!(deadline, CHANNEL_DEADLINE);
    clock.at(LATER_MS);
    assert!(!session.recover().unwrap());
    assert_eq!(
        settled(&submission).await,
        json!({"status": "failed", "code": "deadline"})
    );
    let terminal = records(directory.path(), &session);
    assert_eq!(terminal["input:r1"]["deadlineAt"], deadline);
    assert!(terminal["input:r1"].get("blockedAt").is_none());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(protocol.calls(), 0);
    owner.close().await;
}

/// 未到期的 blocked 检查点获准后续行,原期限不动。
#[tokio::test]
async fn unexpired_blocked_workflow_may_continue() {
    let _lock = LOCK.lock().await;
    let (_clock, _restore) = FakeClock::install();
    let directory = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let advance: Advance = {
        let calls = Arc::clone(&calls);
        Arc::new(move |_workflow, context| {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if n == 0 {
                    return Err(Error::new("authorization-unavailable", 503));
                }
                context.finish(json!({"ok": true}))?;
                Ok(())
            })
        })
    };
    let owner = server(
        directory.path(),
        defined(Some(TIMEOUT_MS), None, advance),
        Counting::new(),
    );
    let session = open(&owner).await;
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(
        settled(&submission).await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    let deadline = records(directory.path(), &session)["input:r1"]["deadlineAt"].clone();
    assert!(session.recover().unwrap());
    assert_eq!(
        settled(&submission).await,
        json!({"status": "completed", "output": {"ok": true}})
    );
    let terminal = records(directory.path(), &session);
    assert_eq!(terminal["input:r1"]["deadlineAt"], deadline);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    owner.close().await;
}

/// 从已过期父流程的安全点续行:新记录按自己的接纳时刻重算,原终态不变。
#[tokio::test]
async fn continuation_from_an_expired_parent_opens_a_new_window() {
    let _lock = LOCK.lock().await;
    let (clock, _restore) = FakeClock::install();
    let directory = tempfile::tempdir().unwrap();
    let advance: Advance = Arc::new(|workflow, context| {
        Box::pin(async move {
            if workflow["saved"].as_object().unwrap().is_empty() {
                context.save(json!({"phase": 1}))?;
            } else {
                context.finish(json!({"ok": true}))?;
            }
            Ok(())
        })
    });
    let owner = server(
        directory.path(),
        defined(Some(TIMEOUT_MS), None, advance),
        Counting::new(),
    );
    let session = open(&owner).await;
    let original = session.submit("parent", "go").unwrap();
    assert_eq!(settled(&original).await["status"], "completed");
    session.when_idle().await.unwrap();
    let before = records(directory.path(), &session);
    assert_eq!(before["input:parent"]["deadlineAt"], CHANNEL_DEADLINE);
    clock.at(LATER_MS);
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|point| point["kind"] == "workflow-checkpoint")
        .unwrap();
    let branch = session
        .rewind(
            "rewind-deadline",
            point["pointId"].as_str().unwrap(),
            points["branch"]["branchId"].as_str().unwrap(),
            points["branch"]["head"].as_str().unwrap(),
        )
        .unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let continued = session.continue_workflow("child", &branch).unwrap();
    assert_eq!(
        settled(&continued).await,
        json!({"status": "completed", "output": {"ok": true}})
    );
    let saved = records(directory.path(), &session);
    assert_eq!(saved["input:parent"], before["input:parent"]);
    assert_eq!(saved["input:child"]["acceptedAt"], LATER);
    assert_eq!(saved["input:child"]["deadlineAt"], CONTINUED_DEADLINE);
    assert!(saved["input:child"]["deadlineAt"] != saved["input:parent"]["deadlineAt"]);
    assert_eq!(settled(&original).await["status"], "completed");
    owner.close().await;
}

/// 配置面只能把已声明的 timeoutMs 收到不晚于 channel 期限;未声明则拒绝该键。
#[tokio::test]
async fn configured_timeout_only_tightens_a_declared_channel_deadline() {
    let _lock = LOCK.lock().await;
    let (_clock, _restore) = FakeClock::install();
    let undeclared = flow(
        None,
        Some(json!({"limits": {"timeoutMs": {"min": 1000, "max": 60000}}})),
        finish_advance(),
    );
    let rejected = define_workflow_channel(undeclared).unwrap_err();
    assert_eq!(rejected.code, "invalid-configuration");

    let directory = tempfile::tempdir().unwrap();
    let owner = server(
        directory.path(),
        defined(
            Some(TIMEOUT_MS),
            Some(json!({"limits": {"timeoutMs": {"min": 1000, "max": 60000}}})),
            finish_advance(),
        ),
        Counting::new(),
    );
    let session = open(&owner).await;
    let view = session.configuration().unwrap();
    assert_eq!(view["options"]["limits"]["timeoutMs"]["max"], 60_000);
    assert_eq!(view["values"]["limits"]["timeoutMs"], 60_000);
    let branch = view["branchId"].as_str().unwrap().to_owned();
    let error = session
        .configure(&json!({"limits": {"timeoutMs": 60_001}}), Some(&branch))
        .unwrap_err();
    assert_eq!(error.code, "invalid-configuration");
    session
        .configure(&json!({"limits": {"timeoutMs": 1000}}), Some(&branch))
        .unwrap();
    let submission = session.submit("r1", "go").unwrap();
    assert_eq!(settled(&submission).await["status"], "completed");
    let saved = records(directory.path(), &session);
    assert_eq!(saved["input:r1"]["acceptedAt"], START);
    assert_eq!(saved["input:r1"]["deadlineAt"], TIGHT_DEADLINE);
    assert!(TIGHT_DEADLINE < CHANNEL_DEADLINE);
    assert_eq!(saved["input:r1"]["selection"]["limits"]["timeoutMs"], 1000);
    owner.close().await;
}

/// 停止决定与已到期限同时成立时,停止胜出。
#[tokio::test]
async fn stop_wins_when_the_deadline_is_already_due() {
    let _lock = LOCK.lock().await;
    let (clock, _restore) = FakeClock::install();
    let directory = tempfile::tempdir().unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let advance: Advance = {
        let calls = Arc::clone(&calls);
        Arc::new(move |_workflow, _context| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(std::future::pending())
        })
    };
    let protocol = Counting::new();
    let owner = server(
        directory.path(),
        defined(Some(TIMEOUT_MS), None, advance),
        Arc::clone(&protocol),
    );
    let session = open(&owner).await;
    let submission = session.submit("r1", "go").unwrap();
    clock.at(LATER_MS);
    let view = session.cancel(CancelOptions::default()).await.unwrap();
    assert_eq!(view["status"], "cancelled");
    assert_eq!(settled(&submission).await["status"], "cancelled");
    let terminal = records(directory.path(), &session);
    assert_eq!(terminal["input:r1"]["status"], "cancelled");
    assert_ne!(terminal["input:r1"]["code"], json!("deadline"));
    assert_eq!(terminal["input:r1"]["deadlineAt"], CHANNEL_DEADLINE);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(protocol.calls(), 0);
    owner.close().await;
}

/// 没有 `deadlineAt` 的旧卷冷开后仍按原检查点续行,不补写期限。
#[tokio::test]
async fn an_old_volume_without_deadline_cold_opens_unchanged() {
    let _lock = LOCK.lock().await;
    let (_clock, _restore) = FakeClock::install();
    let directory = tempfile::tempdir().unwrap();
    let entered = Arc::new(Notify::new());
    let advance: Advance = {
        let entered = Arc::clone(&entered);
        Arc::new(move |workflow, context| {
            let entered = Arc::clone(&entered);
            Box::pin(async move {
                if workflow["saved"].as_object().unwrap().is_empty() {
                    context.save(json!({"phase": 1}))?;
                    entered.notify_one();
                    std::future::pending::<()>().await;
                } else {
                    context.finish(json!({"ok": true}))?;
                }
                Ok(())
            })
        })
    };
    let owner = server(
        directory.path(),
        defined(None, None, Arc::clone(&advance)),
        Counting::new(),
    );
    let session = open(&owner).await;
    let session_id = session.session_id().to_owned();
    let _submission = session.submit("r1", "go").unwrap();
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .unwrap();
    let admitted = records(directory.path(), &session);
    assert_eq!(admitted["input:r1"]["status"], "accepted");
    assert!(admitted["input:r1"].get("deadlineAt").is_none());
    owner.close().await;

    let protocol = Counting::new();
    let owner = server(
        directory.path(),
        defined(Some(TIMEOUT_MS), None, advance),
        Arc::clone(&protocol),
    );
    let session = owner
        .open_session("flow", &session_id, principal())
        .await
        .unwrap();
    assert!(session.recover().unwrap());
    session.when_idle().await.unwrap();
    let terminal = records(directory.path(), &session);
    assert_eq!(terminal["input:r1"]["status"], "completed");
    assert!(terminal["input:r1"].get("deadlineAt").is_none());
    assert_eq!(
        terminal["input:r1"]["acceptedAt"],
        admitted["input:r1"]["acceptedAt"]
    );
    assert_eq!(protocol.calls(), 0);
    owner.close().await;
}
