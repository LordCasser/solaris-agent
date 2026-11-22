//! loop 定时接纳与停止的提交锁回归。真实 API、独立线程和有界宿主屏障，
//! 不依赖 Mutex 公平性或单线程 yield 来宣称锁间隙已经发生。

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Clock, Decision, Error, Initial, LoopChannel,
    ModelStream, Protocol, ServerOptions, Session, WorkflowConfiguration, WorkflowContext,
    define_loop_channel, use_clock,
};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};

const START_MS: i64 = 1_767_261_600_000;
const HOUR_MS: i64 = 3_600_000;
const LIMIT: Duration = Duration::from_secs(5);
static SERIAL: AsyncMutex<()> = AsyncMutex::const_new(());
type Wake = Box<dyn FnOnce() + Send>;

/// 同步宿主回调可停在锁外的授权或 initial staging 边界。
struct Gate {
    entered: Semaphore,
    released: Mutex<bool>,
    changed: Condvar,
}

impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: Semaphore::new(0),
            released: Mutex::new(false),
            changed: Condvar::new(),
        })
    }

    fn pause(&self) {
        self.entered.add_permits(1);
        let (released, _) = self
            .changed
            .wait_timeout_while(self.released.lock().unwrap(), LIMIT, |open| !*open)
            .unwrap();
        assert!(*released, "宿主屏障未在期限内释放");
    }

    async fn entered(&self) {
        tokio::time::timeout(LIMIT, self.entered.acquire())
            .await
            .expect("未到达宿主屏障")
            .unwrap()
            .forget();
    }

    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

struct Armed {
    cancelled: Arc<AtomicBool>,
    wake: Wake,
}

struct Time {
    now: Arc<AtomicI64>,
    armed: Arc<Mutex<Vec<Armed>>>,
    read_gate: Arc<Mutex<Option<Arc<Gate>>>>,
    previous: Arc<Clock>,
}

impl Time {
    fn install() -> Self {
        let now = Arc::new(AtomicI64::new(START_MS));
        let armed = Arc::new(Mutex::new(Vec::new()));
        let read_gate: Arc<Mutex<Option<Arc<Gate>>>> = Arc::new(Mutex::new(None));
        let (reads, slots, trap) = (Arc::clone(&now), Arc::clone(&armed), Arc::clone(&read_gate));
        let previous = use_clock(Arc::new(Clock::new(
            move || {
                let gate = trap.lock().unwrap().take();
                if let Some(gate) = gate {
                    gate.pause();
                }
                reads.load(Ordering::SeqCst)
            },
            move |_delay, wake| {
                let cancelled = Arc::new(AtomicBool::new(false));
                slots.lock().unwrap().push(Armed {
                    cancelled: Arc::clone(&cancelled),
                    wake,
                });
                Box::new(move || cancelled.store(true, Ordering::SeqCst))
            },
        )));
        Self {
            now,
            armed,
            read_gate,
            previous,
        }
    }

    fn pause_next_read(&self, gate: Arc<Gate>) {
        *self.read_gate.lock().unwrap() = Some(gate);
    }

    /// 从 runtime 取走已交付的回调；之后取消句柄不能撤回正在执行的回调。
    fn take(&self) -> Wake {
        let mut armed = self.armed.lock().unwrap();
        let index = armed
            .iter()
            .rposition(|slot| !slot.cancelled.load(Ordering::SeqCst))
            .expect("应存在等待中的定时器");
        armed.remove(index).wake
    }

    fn due(&self) {
        self.now.store(START_MS + HOUR_MS, Ordering::SeqCst);
    }

    fn alive(&self) -> usize {
        self.armed
            .lock()
            .unwrap()
            .iter()
            .filter(|slot| !slot.cancelled.load(Ordering::SeqCst))
            .count()
    }
}

impl Drop for Time {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.previous));
    }
}

#[derive(Default)]
struct PendingProtocol(AtomicUsize);

#[async_trait]
impl Protocol for PendingProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(Box::pin(futures_util::stream::pending()))
    }
}

struct Counts {
    initial: AtomicUsize,
    advance: AtomicUsize,
}

impl Counts {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            initial: AtomicUsize::new(0),
            advance: AtomicUsize::new(0),
        })
    }

    fn initial(self: &Arc<Self>, gate: Option<Arc<Gate>>) -> Initial {
        let counts = Arc::clone(self);
        Arc::new(move |content: &str| {
            let number = counts.initial.fetch_add(1, Ordering::SeqCst);
            if number == 1 {
                if let Some(gate) = &gate {
                    gate.pause();
                }
            }
            Ok(json!({"content": content}))
        })
    }

    fn advance(self: &Arc<Self>, hold: bool) -> Advance {
        let counts = Arc::clone(self);
        Arc::new(move |checkpoint: Value, context: WorkflowContext| {
            counts.advance.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if hold && checkpoint["round"] != 1 {
                    context.request("sample", "ask", None).await?;
                }
                context.finish(json!({"round": checkpoint["round"]}))
            })
        })
    }
}

fn server(
    path: &Path,
    counts: &Arc<Counts>,
    protocol: Arc<PendingProtocol>,
    authorize: Authorize,
    initial_gate: Option<Arc<Gate>>,
    hold: bool,
) -> AgentServer {
    let channel = define_loop_channel(LoopChannel {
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
            instructions: "Answer.".into(),
            ..Default::default()
        }],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: counts.initial(initial_gate),
        advance: counts.advance(hold),
        read_output: None,
        delegation: None,
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![json!({
            "id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
        })],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

async fn waiting(server: &AgentServer) -> Arc<Session> {
    let session = server
        .create_session(
            "tick",
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    let first = session.submit("first", "fixed").unwrap();
    assert_eq!(
        tokio::time::timeout(LIMIT, first.wait()).await.unwrap(),
        json!({"status": "completed", "output": {"round": 1}})
    );
    // finish 发布结果后才在同一 state 锁内 rearm。读到 waiting 也等待该锁释放,
    // 确保取 fake timer 前完整终态提交(包括 rearm)已经退出。
    assert_eq!(session.view().unwrap()["loop"]["status"], "waiting");
    session
}

fn batches(path: &Path, session: &Session) -> Vec<Value> {
    std::fs::read_to_string(
        path.join("tick")
            .join(format!("{}.jsonl", session.session_id())),
    )
    .unwrap()
    .lines()
    .map(|line| serde_json::from_str(line).unwrap())
    .collect()
}

fn round_id() -> String {
    format!("loop-{}", START_MS + HOUR_MS)
}

async fn fired(wake: Wake) {
    tokio::time::timeout(LIMIT, tokio::task::spawn_blocking(wake))
        .await
        .expect("定时回调未结束")
        .unwrap();
}

/// fire 已读 waiting，execute 授权尚未返回；cancel 必须能先提交且保持停止。
/// Allow 覆盖迟到接纳，Unknown 覆盖迟到失败的 block；close 覆盖已关闭的资格，
/// 包括读取时钟时关闭、之后提前唤醒走 rearm 的分支。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_committed_during_admission_authorization_prevents_a_new_round() {
    let _serial = tokio::time::timeout(LIMIT, SERIAL.lock()).await.unwrap();
    for (decision, close, early) in [
        (Decision::Allow, false, false),
        (Decision::Unknown, false, false),
        (Decision::Allow, true, false),
        (Decision::Allow, true, true),
    ] {
        let clock = Time::install();
        let directory = tempfile::tempdir().unwrap();
        let counts = Counts::new();
        let protocol = Arc::new(PendingProtocol::default());
        let gate = Gate::new();
        let pause = Arc::new(AtomicBool::new(false));
        let authorize: Authorize = {
            let (gate, pause) = (Arc::clone(&gate), Arc::clone(&pause));
            Arc::new(move |access| {
                if access["action"] == "execute" && pause.swap(false, Ordering::SeqCst) {
                    gate.pause();
                    decision
                } else {
                    Decision::Allow
                }
            })
        };
        let server = server(
            directory.path(),
            &counts,
            Arc::clone(&protocol),
            authorize,
            None,
            true,
        );
        let session = waiting(&server).await;
        let mut server = Some(server);
        if early {
            clock.pause_next_read(Arc::clone(&gate));
        } else {
            clock.due();
            pause.store(true, Ordering::SeqCst);
        }
        let callback = tokio::spawn(fired(clock.take()));
        gate.entered().await;
        if close {
            tokio::time::timeout(LIMIT, server.take().unwrap().close())
                .await
                .unwrap();
        } else {
            assert_eq!(
                tokio::time::timeout(LIMIT, session.cancel(CancelOptions::default()))
                    .await
                    .unwrap()
                    .unwrap(),
                json!({"status": "completed", "output": {"round": 1}})
            );
        }
        let before = batches(directory.path(), &session);
        gate.release();
        tokio::time::timeout(LIMIT, callback)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            batches(directory.path(), &session),
            before,
            "停止/关闭后的回调零写入"
        );
        assert_eq!(
            counts.initial.load(Ordering::SeqCst),
            1,
            "停止后不得重新 initial"
        );
        assert_eq!(counts.advance.load(Ordering::SeqCst), 1);
        assert_eq!(protocol.0.load(Ordering::SeqCst), 0);
        assert_eq!(clock.alive(), 0);
        if !close {
            assert_eq!(session.view().unwrap()["loop"]["status"], "stopped");
            assert!(!session.recover().unwrap(), "停止后 resume 不复活");
        }
        if let Some(server) = server {
            tokio::time::timeout(LIMIT, server.close()).await.unwrap();
        }
    }
}

/// initial 在锁外等待时,取消可以先提交停止;迟到轮不能再被接纳。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancellation_during_initial_prevents_the_uncommitted_round() {
    let _serial = tokio::time::timeout(LIMIT, SERIAL.lock()).await.unwrap();
    let clock = Time::install();
    let directory = tempfile::tempdir().unwrap();
    let counts = Counts::new();
    let protocol = Arc::new(PendingProtocol::default());
    let initial = Gate::new();
    let server = server(
        directory.path(),
        &counts,
        Arc::clone(&protocol),
        Arc::new(|_| Decision::Allow),
        Some(Arc::clone(&initial)),
        true,
    );
    let session = waiting(&server).await;
    clock.due();
    let callback = tokio::spawn(fired(clock.take()));
    initial.entered().await;
    // 取消必须先完成,然后才允许 initial 返回,不依赖 Mutex 排队先后。
    assert_eq!(
        tokio::time::timeout(LIMIT, session.cancel(CancelOptions::default()))
            .await
            .unwrap()
            .unwrap(),
        json!({"status": "completed", "output": {"round": 1}})
    );
    let stopped = batches(directory.path(), &session);
    initial.release();
    tokio::time::timeout(LIMIT, callback)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(batches(directory.path(), &session), stopped);
    assert!(session.find_input(&round_id()).unwrap().is_none());
    assert_eq!(session.view().unwrap()["loop"]["status"], "stopped");
    assert_eq!(counts.initial.load(Ordering::SeqCst), 2);
    assert_eq!(counts.advance.load(Ordering::SeqCst), 1);
    assert_eq!(protocol.0.load(Ordering::SeqCst), 0);
    assert_eq!(clock.alive(), 0);
    tokio::time::timeout(LIMIT, server.close()).await.unwrap();
}

/// 已完成接纳的 active 轮仍由取消在原批闭合,与锁外 staging 的情况区分。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancellation_after_admission_stops_the_committed_round_in_one_batch() {
    let _serial = tokio::time::timeout(LIMIT, SERIAL.lock()).await.unwrap();
    let clock = Time::install();
    let directory = tempfile::tempdir().unwrap();
    let counts = Counts::new();
    let protocol = Arc::new(PendingProtocol::default());
    let server = server(
        directory.path(),
        &counts,
        Arc::clone(&protocol),
        Arc::new(|_| Decision::Allow),
        None,
        true,
    );
    let session = waiting(&server).await;
    clock.due();
    fired(clock.take()).await;
    let round = session.submit(&round_id(), "fixed").unwrap();
    assert_eq!(
        tokio::time::timeout(LIMIT, session.cancel(CancelOptions::default()))
            .await
            .unwrap()
            .unwrap(),
        json!({"status": "cancelled"})
    );
    assert_eq!(
        tokio::time::timeout(LIMIT, round.wait()).await.unwrap(),
        json!({"status": "cancelled"})
    );
    let rows = batches(directory.path(), &session);
    let stop = rows
        .iter()
        .find(|row| {
            row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|item| item["id"] == "stop")
        })
        .unwrap();
    let changes = stop["changes"].as_array().unwrap();
    assert!(
        changes
            .iter()
            .any(|item| item["id"] == format!("input:{}", round_id())
                && item["value"]["status"] == "cancelled")
    );
    assert!(
        changes
            .iter()
            .any(|item| item["id"] == "loop" && item["value"]["stoppedAt"].is_string())
    );
    assert_eq!(session.view().unwrap()["loop"]["status"], "stopped");
    assert_eq!(clock.alive(), 0);
    tokio::time::timeout(LIMIT, server.close()).await.unwrap();
}

/// 一个已交给 runtime 的旧唤醒在授权处等待，重装的唤醒先提交并完成同一时点。
/// 旧回调只能退出，不能重跑 initial、替换 Submission 或倒退调度。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_wake_cannot_readmit_the_same_fixed_point() {
    let _serial = tokio::time::timeout(LIMIT, SERIAL.lock()).await.unwrap();
    let clock = Time::install();
    let directory = tempfile::tempdir().unwrap();
    let counts = Counts::new();
    let gate = Gate::new();
    let pause = Arc::new(AtomicBool::new(false));
    let authorize: Authorize = {
        let (gate, pause) = (Arc::clone(&gate), Arc::clone(&pause));
        Arc::new(move |access| {
            if access["action"] == "execute" && pause.swap(false, Ordering::SeqCst) {
                gate.pause();
            }
            Decision::Allow
        })
    };
    let server = server(
        directory.path(),
        &counts,
        Arc::new(PendingProtocol::default()),
        authorize,
        None,
        false,
    );
    let session = waiting(&server).await;
    let old_wake = clock.take();
    assert!(!session.recover().unwrap(), "到点之前恢复只重装原时点");
    let new_wake = clock.take();
    clock.due();
    pause.store(true, Ordering::SeqCst);
    let old_callback = tokio::spawn(fired(old_wake));
    gate.entered().await;
    fired(new_wake).await;
    let round = session.submit(&round_id(), "fixed").unwrap();
    assert_eq!(
        tokio::time::timeout(LIMIT, round.wait()).await.unwrap(),
        json!({"status": "completed", "output": {"round": 2}})
    );
    gate.release();
    tokio::time::timeout(LIMIT, old_callback)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        counts.initial.load(Ordering::SeqCst),
        2,
        "同一时点最多 initial 一次"
    );
    assert!(Arc::ptr_eq(
        &round,
        &session.submit(&round_id(), "fixed").unwrap()
    ));
    assert_eq!(session.view().unwrap()["loop"]["rounds"], 2);
    tokio::time::timeout(LIMIT, server.close()).await.unwrap();
}
