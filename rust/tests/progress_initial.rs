//! Initial progress is staged outside Session locks and committed in the admission batch.
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Clock, Decision, Error, Initial, LoopChannel,
    ModelStream, Progress, Protocol, ServerOptions, Session, Submission, WorkflowChannel,
    WorkflowConfiguration, use_clock,
};
use tokio::sync::Mutex as AsyncMutex;

const LIMIT: Duration = Duration::from_secs(5);
const START: i64 = 1_767_261_600_000;
const INTERVAL: i64 = 3_600_000;
static SERIAL: AsyncMutex<()> = AsyncMutex::const_new(());
type Hook = Box<dyn FnOnce(Arc<Session>) + Send>;
type Wake = Box<dyn FnOnce() + Send>;
type ClockHook = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Probe {
    initial: AtomicUsize,
    progress: AtomicUsize,
    advance: AtomicUsize,
    protocol: AtomicUsize,
    views: Mutex<Vec<Value>>,
    session: Mutex<Weak<Session>>,
    hook: Mutex<Option<Hook>>,
    in_initial: AtomicBool,
    result: Mutex<Value>,
    failure: AtomicUsize,
}

impl Probe {
    fn hook(&self) {
        let hook = self.hook.lock().unwrap().take();
        if let Some(hook) = hook {
            let session = self.session.lock().unwrap().upgrade().unwrap();
            // A timeout makes lock regressions fail instead of hanging the test process.
            let runtime = tokio::runtime::Handle::current();
            let (sent, received) = std::sync::mpsc::sync_channel(1);
            std::thread::spawn(move || {
                let _entered = runtime.enter();
                hook(session);
                let _ = sent.send(());
            });
            received
                .recv_timeout(LIMIT)
                .expect("callback reentry held the Session lock");
        }
    }

    fn initial(self: &Arc<Self>) -> Initial {
        let probe = self.clone();
        Arc::new(move |content| {
            probe.initial.fetch_add(1, Ordering::SeqCst);
            if probe.in_initial.load(Ordering::SeqCst) {
                probe.hook();
            }
            Ok(json!({"body": content}))
        })
    }

    fn progress(self: &Arc<Self>) -> Progress {
        let probe = self.clone();
        Arc::new(move |checkpoint| {
            probe.progress.fetch_add(1, Ordering::SeqCst);
            assert!(checkpoint.get("progress").is_none());
            if checkpoint["saved"].as_object().unwrap().is_empty() {
                assert_eq!(checkpoint["saved"], json!({}));
                assert_eq!(checkpoint["requests"], json!({}));
                assert_eq!(checkpoint["investigations"], json!({}));
            } else {
                // The explicit save writer now also evaluates this prospective checkpoint.
                assert_eq!(checkpoint["saved"], json!({"1":{"next":true}}));
                assert_eq!(checkpoint["requests"]["k"]["text"], "answer");
                assert_eq!(
                    checkpoint["investigations"]["i"]["candidate"],
                    json!({"candidate":true})
                );
            }
            probe.views.lock().unwrap().push(checkpoint.clone());
            // Mutating a derived value cannot alter the staged checkpoint.
            let mut private = checkpoint.clone();
            private["state"] = json!("tampered");
            if !probe.in_initial.load(Ordering::SeqCst) {
                probe.hook();
            }
            match probe.failure.load(Ordering::SeqCst) {
                1 => Err(Error::new("host-progress-error", 422)),
                2 => panic!("progress failed"),
                3 => Ok(json!("x".repeat(1024 * 1024))),
                _ => Ok(probe.result.lock().unwrap().clone()),
            }
        })
    }

    fn finish(self: &Arc<Self>) -> Advance {
        let probe = self.clone();
        Arc::new(move |checkpoint, context| {
            probe.advance.fetch_add(1, Ordering::SeqCst);
            assert!(
                checkpoint.get("progress").is_none(),
                "private progress leaked to advance"
            );
            assert_eq!(checkpoint["state"]["body"], "body");
            Box::pin(async move { context.finish(checkpoint["state"].clone()) })
        })
    }
}

#[async_trait::async_trait]
impl Protocol for Probe {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.protocol.fetch_add(1, Ordering::SeqCst);
        let investigation = request["payload"]["tools"]
            .as_array()
            .is_some_and(|tools| tools.iter().any(|tool| tool["name"] == "end"));
        let result = if investigation {
            json!({"type":"result", "text":"", "stop":"tools", "toolCalls":[
                {"id":"end-call", "name":"end", "arguments":"{\"candidate\":true}"}
            ]})
        } else {
            json!({"type":"result", "text":"answer", "stop":"stop"})
        };
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

fn channel(probe: &Arc<Probe>, looped: bool, declared: bool, advance: Advance) -> Channel {
    let flow = WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            end: Some(json!({"type":"object"})),
            ..Default::default()
        }],
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        initial: probe.initial(),
        progress: declared.then(|| probe.progress()),
        advance,
        read_output: None,
        delegation: None,
        timeout_ms: None,
    };
    if looped {
        LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: flow.name,
            version: flow.version,
            interval_ms: INTERVAL as u64,
            configurations: flow.configurations,
            timeout_ms: Some(60_000),
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            initial: flow.initial,
            progress: flow.progress,
            advance: flow.advance,
            read_output: None,
            delegation: None,
        }
        .into()
    } else {
        flow.into()
    }
}

fn server(path: &Path, channel: Channel, probe: Arc<Probe>, authorize: Authorize) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(),
        channels: vec![channel],
        mcp_sources: Vec::new(),
        registered_tools: vec![],
        providers: vec![
            json!({"id":"prov", "type":"chat-completions", "baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},
            "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]}),
        ],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("key".into())),
        protocol: Some(probe),
    })
    .unwrap()
}

async fn open(owner: &AgentServer, probe: &Arc<Probe>, id: &str) -> Arc<Session> {
    let session = owner
        .create_session("flow", id, json!({"namespace":"test","id":"owner"}), None)
        .await
        .unwrap();
    *probe.session.lock().unwrap() = Arc::downgrade(&session);
    session
}

async fn wait(submission: &Submission) -> Value {
    tokio::time::timeout(LIMIT, submission.wait())
        .await
        .unwrap()
}

fn rows(path: &Path, id: &str) -> Vec<Value> {
    std::fs::read_to_string(path.join("flow").join(format!("{id}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn birth(rows: &[Value], id: &str) -> Value {
    rows.iter()
        .find(|row| {
            row["changes"].as_array().unwrap().iter().any(|item| {
                item["id"] == format!("input:{id}") && item["value"]["status"] == "accepted"
            })
        })
        .unwrap()
        .clone()
}

fn value(row: &Value, id: &str) -> Value {
    row["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["id"] == id)
        .unwrap()["value"]
        .clone()
}

#[tokio::test]
async fn initial_checkpoint_and_progress_commit_together_and_keep_json_scalars() {
    let _serial = SERIAL.lock().await;
    for looped in [false, true] {
        for projected in [None, Some(Value::Null), Some(json!(false)), Some(json!(0))] {
            let dir = tempfile::tempdir().unwrap();
            let probe = Arc::new(Probe::default());
            *probe.result.lock().unwrap() = projected.clone().unwrap_or_default();
            let owner = server(
                dir.path(),
                channel(&probe, looped, projected.is_some(), probe.finish()),
                probe.clone(),
                Arc::new(|_| Decision::Allow),
            );
            let id = uuid::Uuid::new_v4().to_string();
            let session = open(&owner, &probe, &id).await;
            let submission = session.submit("first", "body").unwrap();
            assert_eq!(wait(&submission).await["status"], "completed");
            let batch = birth(&rows(dir.path(), &id), "first");
            let checkpoint = value(&batch, "workflow");
            assert_eq!(checkpoint.get("progress"), projected.as_ref());
            assert_eq!(checkpoint["state"], json!({"body":"body"}));
            assert_eq!(value(&batch, "input:first")["status"], "accepted");
            if looped {
                assert_eq!(checkpoint["round"], 1);
                assert_eq!(checkpoint["schedule"]["source"], "external");
                assert!(checkpoint["schedule"]["deadlineAt"].is_string());
                assert_eq!(value(&batch, "loop")["rounds"], 1);
            }
            if projected.is_some() {
                let expected = probe.views.lock().unwrap()[0].clone();
                let mut ordinary = checkpoint.clone();
                ordinary.as_object_mut().unwrap().remove("progress");
                assert_eq!(ordinary, expected);
            }
            let view = session.find_input("first").unwrap().unwrap();
            assert_eq!(view["progress"].get("details"), projected.as_ref());
            assert_eq!(
                probe.progress.load(Ordering::SeqCst),
                usize::from(projected.is_some())
            );
            owner.close().await;
        }
    }
}

#[tokio::test]
async fn progress_error_panic_and_real_journal_rejection_adopt_nothing_and_allow_retry() {
    let _serial = SERIAL.lock().await;
    for looped in [false, true] {
        for (failure, code, status) in [
            (1, "host-progress-error", 422),
            (2, "invalid-progress", 400),
            (3, "record-too-large", 413),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let probe = Arc::new(Probe::default());
            probe.failure.store(failure, Ordering::SeqCst);
            let owner = server(
                dir.path(),
                channel(&probe, looped, true, probe.finish()),
                probe.clone(),
                Arc::new(|_| Decision::Allow),
            );
            let id = uuid::Uuid::new_v4().to_string();
            let session = open(&owner, &probe, &id).await;
            let before = rows(dir.path(), &id);
            let error = session.submit("first", "body").err().unwrap();
            assert_eq!((error.code.as_str(), error.status), (code, status));
            assert_eq!(rows(dir.path(), &id), before);
            assert!(session.find_input("first").unwrap().is_none());
            assert_eq!(probe.advance.load(Ordering::SeqCst), 0);
            assert_eq!(probe.protocol.load(Ordering::SeqCst), 0);
            probe.failure.store(0, Ordering::SeqCst);
            let accepted = session.submit("first", "body").unwrap();
            assert_eq!(wait(&accepted).await["status"], "completed");
            assert_eq!(probe.advance.load(Ordering::SeqCst), 1);
            owner.close().await;
        }
    }
}

#[tokio::test]
async fn initial_and_progress_can_reenter_same_id_or_compete_for_the_external_slot() {
    let _serial = SERIAL.lock().await;
    for looped in [false, true] {
        for in_initial in [false, true] {
            for same_id in [false, true] {
                for denied in [0, 1, 2] {
                    if !same_id && denied != 0 {
                        continue;
                    }
                    let dir = tempfile::tempdir().unwrap();
                    let probe = Arc::new(Probe::default());
                    probe.in_initial.store(in_initial, Ordering::SeqCst);
                    let read = Arc::new(AtomicUsize::new(0));
                    let current = read.clone();
                    let authorize: Authorize = Arc::new(move |access| {
                        if access["action"] != "read" {
                            return Decision::Allow;
                        }
                        match current.load(Ordering::SeqCst) {
                            1 => Decision::Deny,
                            2 => Decision::Unknown,
                            _ => Decision::Allow,
                        }
                    });
                    let owner = server(
                        dir.path(),
                        channel(&probe, looped, true, probe.finish()),
                        probe.clone(),
                        authorize,
                    );
                    let id = uuid::Uuid::new_v4().to_string();
                    let session = open(&owner, &probe, &id).await;
                    let winner: Arc<Mutex<Option<Arc<Submission>>>> = Arc::new(Mutex::new(None));
                    let saved = winner.clone();
                    *probe.hook.lock().unwrap() = Some(Box::new(move |session| {
                        assert!(session.find_input("first").unwrap().is_none());
                        session.view().unwrap();
                        *saved.lock().unwrap() = Some(
                            session
                                .submit(if same_id { "first" } else { "inner" }, "body")
                                .unwrap(),
                        );
                        read.store(denied, Ordering::SeqCst);
                    }));
                    let outcome = session.submit("first", "body");
                    if same_id && denied == 0 {
                        assert!(Arc::ptr_eq(
                            &outcome.unwrap(),
                            winner.lock().unwrap().as_ref().unwrap()
                        ));
                    } else {
                        assert_eq!(
                            outcome.err().unwrap().code,
                            if !same_id {
                                "input-limit"
                            } else if denied == 1 {
                                "forbidden"
                            } else {
                                "authorization-unavailable"
                            }
                        );
                    }
                    assert_eq!(
                        wait(winner.lock().unwrap().as_ref().unwrap()).await["status"],
                        "completed"
                    );
                    let births = rows(dir.path(), &id)
                        .iter()
                        .flat_map(|r| r["changes"].as_array().unwrap().clone())
                        .filter(|c| {
                            c["id"].as_str().unwrap_or_default().starts_with("input:")
                                && c["value"]["status"] == "accepted"
                        })
                        .count();
                    assert_eq!(births, 1);
                    owner.close().await;
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reentrant_branch_change_and_close_win_before_initial_adoption() {
    let _serial = SERIAL.lock().await;
    for close in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let probe = Arc::new(Probe::default());
        let owner = Arc::new(Mutex::new(Some(server(
            dir.path(),
            channel(&probe, false, true, probe.finish()),
            probe.clone(),
            Arc::new(|_| Decision::Allow),
        ))));
        let id = uuid::Uuid::new_v4().to_string();
        let session = open(owner.lock().unwrap().as_ref().unwrap(), &probe, &id).await;
        let shared = owner.clone();
        *probe.hook.lock().unwrap() = Some(Box::new(move |session| {
            if close {
                tokio::runtime::Handle::current()
                    .block_on(shared.lock().unwrap().take().unwrap().close());
            } else {
                let inner = session.submit("inner", "body").unwrap();
                assert_eq!(
                    tokio::runtime::Handle::current().block_on(wait(&inner))["status"],
                    "completed"
                );
                let points = session.safe_points(None, None, None).unwrap();
                session
                    .rewind(
                        "fork",
                        points["items"][0]["pointId"].as_str().unwrap(),
                        points["branch"]["branchId"].as_str().unwrap(),
                        points["branch"]["head"].as_str().unwrap(),
                    )
                    .unwrap();
            }
        }));
        assert_eq!(
            session.submit("first", "body").err().unwrap().code,
            if close {
                "session-closed"
            } else {
                "stale-branch"
            }
        );
        assert_eq!(probe.advance.load(Ordering::SeqCst), usize::from(!close));
        assert!(
            !rows(dir.path(), &id)
                .iter()
                .flat_map(|r| r["changes"].as_array().unwrap())
                .any(|c| c["id"] == "input:first")
        );
        let owner = owner.lock().unwrap().take();
        if let Some(owner) = owner {
            owner.close().await;
        }
    }
}

struct Time {
    millis: Arc<AtomicI64>,
    wakes: Arc<Mutex<Vec<(Arc<AtomicBool>, Wake)>>>,
    previous: Arc<Clock>,
    trap: Arc<Mutex<Option<(usize, ClockHook)>>>,
}
impl Time {
    fn install() -> Self {
        let millis = Arc::new(AtomicI64::new(START));
        let wakes: Arc<Mutex<Vec<(Arc<AtomicBool>, Wake)>>> = Arc::default();
        let (read, timers) = (millis.clone(), wakes.clone());
        let trap: Arc<Mutex<Option<(usize, ClockHook)>>> = Arc::default();
        let trapped = trap.clone();
        let previous = use_clock(Arc::new(Clock::new(
            move || {
                let callback = {
                    let mut pending = trapped.lock().unwrap();
                    match pending.as_mut() {
                        Some((0, _)) => pending.take().map(|(_, hook)| hook),
                        Some((skip, _)) => {
                            *skip -= 1;
                            None
                        }
                        None => None,
                    }
                };
                if let Some(callback) = callback {
                    callback();
                }
                read.load(Ordering::SeqCst)
            },
            move |_, wake| {
                let cancelled = Arc::new(AtomicBool::new(false));
                timers.lock().unwrap().push((cancelled.clone(), wake));
                Box::new(move || cancelled.store(true, Ordering::SeqCst))
            },
        )));
        Self {
            millis,
            wakes,
            previous,
            trap,
        }
    }
    fn take(&self) -> Wake {
        let mut wakes = self.wakes.lock().unwrap();
        let index = wakes
            .iter()
            .rposition(|(cancelled, _)| !cancelled.load(Ordering::SeqCst))
            .unwrap();
        wakes.remove(index).1
    }
    fn due(&self) {
        self.millis.store(START + INTERVAL, Ordering::SeqCst);
    }
}
impl Drop for Time {
    fn drop(&mut self) {
        use_clock(self.previous.clone());
    }
}

#[tokio::test]
async fn admission_clock_and_deadline_callbacks_reenter_before_the_final_slot_check() {
    let _serial = SERIAL.lock().await;
    for (looped, skip) in [(false, 0), (true, 0), (true, 1), (true, 2)] {
        let clock = Time::install();
        let dir = tempfile::tempdir().unwrap();
        let probe = Arc::new(Probe::default());
        let owner = server(
            dir.path(),
            channel(&probe, looped, true, probe.finish()),
            probe.clone(),
            Arc::new(|_| Decision::Allow),
        );
        let id = uuid::Uuid::new_v4().to_string();
        let session = open(&owner, &probe, &id).await;
        let winner: Arc<Mutex<Option<Arc<Submission>>>> = Arc::default();
        let saved = winner.clone();
        *probe.hook.lock().unwrap() = Some(Box::new(move |session| {
            session.view().unwrap();
            *saved.lock().unwrap() = Some(session.submit("inner", "body").unwrap());
        }));
        let p = probe.clone();
        *clock.trap.lock().unwrap() = Some((skip, Box::new(move || p.hook())));
        assert_eq!(
            session.submit("outer", "body").err().unwrap().code,
            "input-limit"
        );
        assert_eq!(
            wait(winner.lock().unwrap().as_ref().unwrap()).await["status"],
            "completed"
        );
        assert!(session.find_input("outer").unwrap().is_none());
        assert_eq!(probe.advance.load(Ordering::SeqCst), 1);
        owner.close().await;
    }
}

#[tokio::test]
async fn loop_rounds_reset_projection_and_old_reads_and_cold_open_do_not_recompute() {
    let _serial = SERIAL.lock().await;
    let clock = Time::install();
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    *probe.result.lock().unwrap() = json!({"round":1});
    let owner = server(
        dir.path(),
        channel(&probe, true, true, probe.finish()),
        probe.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, &probe, &id).await;
    assert_eq!(
        wait(&session.submit("first", "body").unwrap()).await["status"],
        "completed"
    );
    *probe.result.lock().unwrap() = json!({"round":2});
    clock.due();
    clock.take()();
    let second_id = format!("loop-{}", START + INTERVAL);
    assert_eq!(
        wait(&session.submit(&second_id, "body").unwrap()).await["status"],
        "completed"
    );
    let batch = birth(&rows(dir.path(), &id), &second_id);
    assert_eq!(value(&batch, "workflow")["progress"], json!({"round":2}));
    assert_eq!(value(&batch, "workflow")["round"], 2);
    assert_eq!(value(&batch, "loop")["rounds"], 2);
    assert_eq!(
        session.find_input("first").unwrap().unwrap()["progress"]["details"],
        json!({"round":1})
    );
    assert_eq!(
        session.find_input(&second_id).unwrap().unwrap()["progress"]["details"],
        json!({"round":2})
    );
    assert_eq!(probe.progress.load(Ordering::SeqCst), 2);
    owner.close().await;
    let owner = server(
        dir.path(),
        channel(&probe, true, true, probe.finish()),
        probe.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner, &probe, &id).await;
    assert_eq!(
        session.find_input("first").unwrap().unwrap()["progress"]["details"],
        json!({"round":1})
    );
    assert!(!session.recover().unwrap());
    assert_eq!(probe.progress.load(Ordering::SeqCst), 2);
    assert_eq!(probe.initial.load(Ordering::SeqCst), 2);
    owner.close().await;
}

#[tokio::test]
async fn timed_progress_reentry_cannot_overwrite_cancel_recover_or_another_wake_even_on_error() {
    let _serial = SERIAL.lock().await;
    for action in ["cancel", "close", "recover", "wake"] {
        for fails in [false, true] {
            let clock = Time::install();
            let dir = tempfile::tempdir().unwrap();
            let probe = Arc::new(Probe::default());
            let owner = Arc::new(Mutex::new(Some(server(
                dir.path(),
                channel(&probe, true, true, probe.finish()),
                probe.clone(),
                Arc::new(|_| Decision::Allow),
            ))));
            let id = uuid::Uuid::new_v4().to_string();
            let session = open(owner.lock().unwrap().as_ref().unwrap(), &probe, &id).await;
            assert_eq!(
                wait(&session.submit("first", "body").unwrap()).await["status"],
                "completed"
            );
            let old = clock.take();
            let new = if action == "wake" {
                assert!(!session.recover().unwrap());
                Some(clock.take())
            } else {
                None
            };
            let p = probe.clone();
            let shared = owner.clone();
            let captured = Arc::new(Mutex::new(Vec::new()));
            let after = captured.clone();
            let path = dir.path().to_owned();
            let saved_id = id.clone();
            *probe.hook.lock().unwrap() = Some(Box::new(move |session| {
                match action {
                    "cancel" => {
                        tokio::runtime::Handle::current()
                            .block_on(session.cancel(Default::default()))
                            .unwrap();
                    }
                    "close" => {
                        tokio::runtime::Handle::current()
                            .block_on(shared.lock().unwrap().take().unwrap().close());
                    }
                    "recover" => {
                        assert!(session.recover().unwrap());
                    }
                    "wake" => {
                        new.unwrap()();
                    }
                    _ => unreachable!(),
                }
                if fails {
                    p.failure.store(1, Ordering::SeqCst);
                }
                *after.lock().unwrap() = rows(&path, &saved_id);
            }));
            clock.due();
            old();
            assert_eq!(
                rows(dir.path(), &id),
                *captured.lock().unwrap(),
                "stale staging must not append or block"
            );
            assert_eq!(
                probe.initial.load(Ordering::SeqCst),
                if action == "wake" { 3 } else { 2 }
            );
            if action != "close" {
                assert_eq!(
                    session.view().unwrap()["loop"]["status"],
                    match action {
                        "cancel" => "stopped",
                        "recover" => "waiting",
                        _ => "running",
                    }
                );
            }
            let owner = owner.lock().unwrap().take();
            if let Some(owner) = owner {
                owner.close().await;
            }
        }
    }
}

#[tokio::test]
async fn timed_progress_failures_block_only_the_original_schedule_without_admitting_a_round() {
    let _serial = SERIAL.lock().await;
    for (failure, code) in [
        (1, "host-progress-error"),
        (2, "invalid-progress"),
        (3, "record-too-large"),
    ] {
        let clock = Time::install();
        let dir = tempfile::tempdir().unwrap();
        let probe = Arc::new(Probe::default());
        let owner = server(
            dir.path(),
            channel(&probe, true, true, probe.finish()),
            probe.clone(),
            Arc::new(|_| Decision::Allow),
        );
        let id = uuid::Uuid::new_v4().to_string();
        let session = open(&owner, &probe, &id).await;
        assert_eq!(
            wait(&session.submit("first", "body").unwrap()).await["status"],
            "completed"
        );
        let before = rows(dir.path(), &id);
        probe.failure.store(failure, Ordering::SeqCst);
        clock.due();
        clock.take()();
        let after = rows(dir.path(), &id);
        assert_eq!(after.len(), before.len() + 1);
        let changes = after.last().unwrap()["changes"].as_array().unwrap();
        assert_eq!(
            changes.len(),
            1,
            "failure only blocks its original schedule"
        );
        assert_eq!(changes[0]["id"], "loop");
        assert_eq!(changes[0]["value"]["blocked"], code);
        assert_eq!(changes[0]["value"]["rounds"], 1);
        assert!(
            session
                .find_input(&format!("loop-{}", START + INTERVAL))
                .unwrap()
                .is_none()
        );
        assert_eq!(probe.advance.load(Ordering::SeqCst), 1);
        assert_eq!(probe.protocol.load(Ordering::SeqCst), 0);
        assert_eq!(
            session.find_input("first").unwrap().unwrap()["status"],
            "completed"
        );
        owner.close().await;
    }
}

#[tokio::test]
async fn cold_pending_workflow_and_loop_recover_without_recomputing_initial_progress() {
    let _serial = SERIAL.lock().await;
    for looped in [false, true] {
        let _clock = Time::install();
        let dir = tempfile::tempdir().unwrap();
        let probe = Arc::new(Probe::default());
        *probe.result.lock().unwrap() = json!({"phase":"original"});
        let held: Advance = Arc::new(|_, _| Box::pin(std::future::pending()));
        let owner = server(
            dir.path(),
            channel(&probe, looped, true, held),
            probe.clone(),
            Arc::new(|_| Decision::Allow),
        );
        let id = uuid::Uuid::new_v4().to_string();
        let session = open(&owner, &probe, &id).await;
        session.submit("first", "body").unwrap();
        owner.close().await;
        *probe.result.lock().unwrap() = json!({"phase":"must not replace"});
        let owner = server(
            dir.path(),
            channel(&probe, looped, true, probe.finish()),
            probe.clone(),
            Arc::new(|_| Decision::Allow),
        );
        let session = open(&owner, &probe, &id).await;
        assert_eq!(
            session.find_input("first").unwrap().unwrap()["progress"]["details"],
            json!({"phase":"original"})
        );
        assert_eq!(probe.progress.load(Ordering::SeqCst), 1);
        assert!(session.recover().unwrap());
        let submission = session.submit("first", "body").unwrap();
        assert_eq!(wait(&submission).await["status"], "completed");
        assert_eq!(
            session.find_input("first").unwrap().unwrap()["progress"]["details"],
            json!({"phase":"original"})
        );
        assert_eq!(probe.initial.load(Ordering::SeqCst), 1);
        assert_eq!(probe.progress.load(Ordering::SeqCst), 1);
        owner.close().await;
    }
}

#[tokio::test]
async fn request_save_finish_continuation_and_cold_reads_keep_the_initial_projection() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(Probe::default());
    *probe.result.lock().unwrap() = json!({"phase":"initial"});
    let advance: Advance = Arc::new(|checkpoint, context| {
        assert!(checkpoint.get("progress").is_none());
        Box::pin(async move {
            if checkpoint["saved"].as_object().unwrap().is_empty() {
                assert_eq!(context.request("k", "probe", Some("ask")).await?, "answer");
                assert_eq!(
                    context
                        .investigate("i", "probe", Some("investigate"))
                        .await?,
                    json!({"candidate":true})
                );
                context.save(json!({"next":true}))
            } else {
                context.finish(json!("done"))
            }
        })
    });
    let owner = server(
        dir.path(),
        channel(&probe, false, true, advance.clone()),
        probe.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, &probe, &id).await;
    let outcome = wait(&session.submit("first", "body").unwrap()).await;
    assert_eq!(outcome["status"], "completed", "{outcome}");
    assert_eq!(probe.progress.load(Ordering::SeqCst), 2);
    assert_eq!(probe.protocol.load(Ordering::SeqCst), 2);
    for row in rows(dir.path(), &id) {
        for change in row["changes"].as_array().unwrap() {
            if change["id"] == "workflow" {
                assert_eq!(change["value"]["progress"], json!({"phase":"initial"}));
            }
        }
    }
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["kind"] == "workflow-checkpoint")
        .unwrap();
    let receipt = session
        .rewind(
            "fork",
            point["pointId"].as_str().unwrap(),
            points["branch"]["branchId"].as_str().unwrap(),
            points["branch"]["head"].as_str().unwrap(),
        )
        .unwrap();
    let continued = session
        .continue_workflow("continued", receipt["branch"]["branchId"].as_str().unwrap())
        .unwrap();
    assert_eq!(wait(&continued).await["status"], "completed");
    assert_eq!(
        session.find_input("continued").unwrap().unwrap()["progress"]["details"],
        json!({"phase":"initial"})
    );
    assert_eq!(probe.progress.load(Ordering::SeqCst), 2);
    owner.close().await;
    let owner = server(
        dir.path(),
        channel(&probe, false, true, advance),
        probe.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner, &probe, &id).await;
    assert_eq!(
        session.find_input("first").unwrap().unwrap()["progress"]["details"],
        json!({"phase":"initial"})
    );
    assert_eq!(
        session.find_input("continued").unwrap().unwrap()["progress"]["details"],
        json!({"phase":"initial"})
    );
    assert!(!session.recover().unwrap());
    assert_eq!(probe.initial.load(Ordering::SeqCst), 1);
    assert_eq!(probe.progress.load(Ordering::SeqCst), 2);
    owner.close().await;
}
