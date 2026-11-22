//! S7 phase admission: public workflow/loop commits compete with invocation investigations.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Clock, Decision, Error, LoopChannel, ModelStream,
    Protocol, ServerOptions, Session, ValidateOutput, WorkflowChannel, WorkflowConfiguration,
    WorkflowContext, define_loop_channel, define_workflow_channel, use_clock,
};
use tokio::sync::Semaphore;

const WAIT: Duration = Duration::from_secs(5);
const ID: &str = "00000000-0000-4000-8000-000000000008";
// Clock injection is process-wide; every test in this binary holds this lock.
static SERIAL: Mutex<()> = Mutex::new(());

struct Lane {
    started: Semaphore,
    release: Semaphore,
}
impl Default for Lane {
    fn default() -> Self {
        Self {
            started: Semaphore::new(0),
            release: Semaphore::new(0),
        }
    }
}
#[derive(Default)]
struct Held {
    lanes: Mutex<BTreeMap<String, Arc<Lane>>>,
    calls: AtomicUsize,
    observed: Mutex<Option<std::sync::mpsc::Sender<std::thread::ThreadId>>>,
}
impl Held {
    fn lane(&self, key: &str) -> Arc<Lane> {
        Arc::clone(self.lanes.lock().unwrap().entry(key.into()).or_default())
    }
    async fn started(&self, key: &str) {
        let lane = self.lane(key);
        tokio::time::timeout(WAIT, lane.started.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    fn release(&self, key: &str) {
        self.lane(key).release.add_permits(1);
    }
}
#[async_trait]
impl Protocol for Held {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let key = request["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .rev()
            .find(|message| message["role"] == "user")
            .unwrap()["content"]
            .as_str()
            .unwrap()
            .to_owned();
        self.calls.fetch_add(1, Ordering::SeqCst);
        let lane = self.lane(&key);
        lane.started.add_permits(1);
        if let Some(observed) = self.observed.lock().unwrap().take() {
            observed.send(std::thread::current().id()).unwrap();
        }
        lane.release.acquire().await.unwrap().forget();
        let result = if key == "direct" {
            json!({"type": "result", "text": "answer", "stop": "stop"})
        } else {
            json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
                {"id": "end", "name": "end", "arguments": json!({"answer": key}).to_string()}
            ]})
        };
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}
fn channel(advance: Advance, looping: bool, read_output: Option<ValidateOutput>) -> Channel {
    let configurations = vec![WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe".into(),
        end: Some(
            json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}),
        ),
        ..Default::default()
    }];
    if looping {
        define_loop_channel(LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "flow".into(),
            version: "1".into(),
            interval_ms: 3_600_000,
            configurations,
            progress: None,
            initial: Arc::new(|_| Ok(json!({}))),
            advance,
            timeout_ms: Some(60_000),
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            read_output,
            delegation: None,
        })
        .unwrap()
        .into()
    } else {
        define_workflow_channel(WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "flow".into(),
            version: "1".into(),
            configurations,
            progress: None,
            initial: Arc::new(|_| Ok(json!({}))),
            advance,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            read_output,
            delegation: None,
            timeout_ms: None,
        })
        .unwrap()
        .into()
    }
}
fn server(path: &Path, channel: Channel, protocol: Arc<Held>, authorize: Authorize) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(), channels: vec![channel], mcp_sources: Vec::new(), registered_tools: vec![],
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]})],
        authorize, resolve_credential: Arc::new(|_, _| Ok("secret".into())), protocol: Some(protocol),
    }).unwrap()
}
async fn open(owner: &AgentServer) -> Arc<Session> {
    owner
        .create_session(
            "flow",
            ID,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap()
}
fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path.join("flow").join(format!("{ID}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn records(path: &Path) -> BTreeMap<String, Value> {
    let mut held = BTreeMap::new();
    for row in rows(path) {
        for change in row["changes"].as_array().unwrap() {
            held.insert(
                change["id"].as_str().unwrap().into(),
                change["value"].clone(),
            );
        }
    }
    held
}
async fn settled(submission: &solaris_agent::Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}
fn rejected(result: Result<(), Error>) {
    assert_eq!(result.unwrap_err().code, "invalid-workflow-call");
}

async fn pending_gate(looping: bool) {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let reads = Arc::new(AtomicUsize::new(0));
    let authorizations = Arc::new(AtomicUsize::new(0));
    let advance: Advance = {
        let protocol = Arc::clone(&protocol);
        let reads = Arc::clone(&reads);
        let authorizations = Arc::clone(&authorizations);
        let path = directory.path().to_owned();
        Arc::new(move |workflow, context| {
            let protocol = Arc::clone(&protocol);
            let reads = Arc::clone(&reads);
            let authorizations = Arc::clone(&authorizations);
            let path = path.clone();
            Box::pin(async move {
                if !workflow["saved"].as_object().unwrap().is_empty() {
                    return context.finish(json!({"done": true}));
                }
                let completed_a = Arc::new(Semaphore::new(0));
                let a = {
                    let completed_a = Arc::clone(&completed_a);
                    let context = context.clone();
                    async move {
                        let candidate = context.investigate("a", "probe", Some("a")).await?;
                        completed_a.add_permits(1);
                        Ok::<_, Error>(candidate)
                    }
                };
                let observer = async {
                    protocol.started("a").await;
                    protocol.started("b").await;
                    for remaining in [2, 1] {
                        let before = rows(&path);
                        let before_auth = authorizations.load(Ordering::SeqCst);
                        rejected(context.save(json!({"premature": remaining})));
                        rejected(context.finish(json!({"premature": remaining})));
                        assert_eq!(
                            authorizations.load(Ordering::SeqCst),
                            before_auth,
                            "active initial gate must precede authorization"
                        );
                        assert_eq!(reads.load(Ordering::SeqCst), 0);
                        assert_eq!(rows(&path), before, "rejected phase is zero-write");
                        if remaining == 2 {
                            protocol.release("a");
                            completed_a.acquire().await.unwrap().forget();
                        }
                    }
                    protocol.release("b");
                };
                let (a, b, ()) =
                    tokio::join!(a, context.investigate("b", "probe", Some("b")), observer);
                a?;
                b?;
                context.save(json!({"phase": 1}))?;
                let held = records(&path);
                assert_eq!(
                    held["workflow"]["investigations"]["a"]["candidate"],
                    json!({"answer": "a"})
                );
                assert_eq!(
                    held["workflow"]["investigations"]["b"]["candidate"],
                    json!({"answer": "b"})
                );
                Ok(())
            })
        })
    };
    let read_output: ValidateOutput = {
        let reads = Arc::clone(&reads);
        Arc::new(move |output, _| {
            reads.fetch_add(1, Ordering::SeqCst);
            Ok(output.clone())
        })
    };
    let authorize: Authorize = {
        let count = Arc::clone(&authorizations);
        Arc::new(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            Decision::Allow
        })
    };
    let owner = server(
        directory.path(),
        channel(advance, looping, Some(read_output)),
        Arc::clone(&protocol),
        authorize,
    );
    let session = open(&owner).await;
    let result = settled(&session.submit("r1", "question").unwrap()).await;
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(reads.load(Ordering::SeqCst), 1);
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 2);
    let held = records(directory.path());
    assert_eq!(held["workflow"]["saved"], json!({"1": {"phase": 1}}));
    if looping {
        assert!(rows(directory.path()).iter().any(|row| {
            let changes = row["changes"].as_array().unwrap();
            changes
                .iter()
                .any(|c| c["id"] == "input:r1" && c["value"]["status"] == "completed")
                && changes
                    .iter()
                    .any(|c| c["id"] == "loop" && c["value"]["active"].is_null())
        }));
    } else {
        assert!(
            held.values()
                .any(|value| value["kind"] == "workflow-checkpoint")
        );
    }
    owner.close().await;
}
#[tokio::test]
async fn workflow_rejects_until_all_investigations_return() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    pending_gate(false).await;
}
#[tokio::test]
async fn loop_rejects_until_all_investigations_return() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    pending_gate(true).await;
}

/// 宿主在 workflow 上下文里、调查仍在途时调用 `save`，公开错误是
/// `invalid-workflow-call` / 400。code、details 保持原样，只核对 status。
#[tokio::test]
async fn save_while_an_investigation_is_in_flight_is_status_400() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let captured = Arc::new(Mutex::new(None::<Error>));
    let advance: Advance = {
        let protocol = Arc::clone(&protocol);
        let captured = Arc::clone(&captured);
        Arc::new(move |_workflow, context| {
            let protocol = Arc::clone(&protocol);
            let captured = Arc::clone(&captured);
            Box::pin(async move {
                let pending = {
                    let context = context.clone();
                    tokio::spawn(async move { context.investigate("a", "probe", Some("a")).await })
                };
                protocol.started("a").await;
                *captured.lock().unwrap() =
                    Some(context.save(json!({"premature": true})).unwrap_err());
                protocol.release("a");
                pending.await.unwrap()?;
                context.finish(json!({"done": true}))
            })
        })
    };
    let owner = server(
        directory.path(),
        channel(advance, false, None),
        protocol,
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner).await;
    let result = settled(&session.submit("r1", "question").unwrap()).await;
    assert_eq!(result["status"], "completed", "{result}");
    let error = captured.lock().unwrap().take().unwrap();
    assert_eq!(error.code, "invalid-workflow-call");
    assert!(error.details.is_none());
    assert_eq!(error.status, 400);
    owner.close().await;
}

#[derive(Default)]
struct Reentry {
    armed: AtomicUsize,
    context: Mutex<Option<WorkflowContext>>,
    task: Mutex<Option<std::thread::JoinHandle<Result<Value, Error>>>>,
}
impl Reentry {
    fn start(&self, protocol: &Arc<Held>) {
        let remaining = self.armed.load(Ordering::SeqCst);
        if remaining == 0 || self.armed.fetch_sub(1, Ordering::SeqCst) != 1 {
            return;
        }
        let context = self.context.lock().unwrap().as_ref().unwrap().clone();
        let (send, receive) = std::sync::mpsc::channel();
        *protocol.observed.lock().unwrap() = Some(send);
        let task = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(context.investigate("callback", "probe", Some("callback")))
        });
        *self.task.lock().unwrap() = Some(task);
        let worker = receive
            .recv_timeout(WAIT)
            .expect("host callback must allow another worker to register and dispatch");
        assert_ne!(worker, std::thread::current().id());
    }
    async fn finish(&self, protocol: &Held) {
        protocol.release("callback");
        let task = self.task.lock().unwrap().take().unwrap();
        let joined = tokio::task::spawn_blocking(move || task.join());
        assert_eq!(
            tokio::time::timeout(WAIT, joined)
                .await
                .unwrap()
                .unwrap()
                .unwrap()
                .unwrap(),
            json!({"answer": "callback"})
        );
    }
}

struct RestoreClock(Arc<Clock>);
impl Drop for RestoreClock {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.0));
    }
}

#[derive(Clone, Copy)]
enum Callback {
    Authorize,
    Output,
    Clock,
}

async fn callback_gate(callback: Callback, finishing: bool, looping: bool) {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let hook = Arc::new(Reentry::default());
    let auths = Arc::new(AtomicUsize::new(0));
    let armed_clock = matches!(callback, Callback::Clock).then(|| {
        let hook = Arc::clone(&hook);
        let protocol = Arc::clone(&protocol);
        RestoreClock(use_clock(Arc::new(Clock::new(
            move || {
                hook.start(&protocol);
                1_767_261_600_000
            },
            |_, _| Box::new(|| {}),
        ))))
    });
    let authorize: Authorize = {
        let hook = Arc::clone(&hook);
        let protocol = Arc::clone(&protocol);
        let auths = Arc::clone(&auths);
        Arc::new(move |access| {
            if access["action"] == "execute" {
                auths.fetch_add(1, Ordering::SeqCst);
                if matches!(callback, Callback::Authorize) {
                    hook.start(&protocol);
                }
            }
            Decision::Allow
        })
    };
    let read_output: ValidateOutput = {
        let hook = Arc::clone(&hook);
        let protocol = Arc::clone(&protocol);
        Arc::new(move |output, _| {
            if matches!(callback, Callback::Output) {
                hook.start(&protocol);
            }
            Ok(output.clone())
        })
    };
    let advance: Advance = {
        let hook = Arc::clone(&hook);
        let protocol = Arc::clone(&protocol);
        let auths = Arc::clone(&auths);
        let path = directory.path().to_owned();
        Arc::new(move |_, context| {
            let hook = Arc::clone(&hook);
            let protocol = Arc::clone(&protocol);
            let auths = Arc::clone(&auths);
            let path = path.clone();
            Box::pin(async move {
                *hook.context.lock().unwrap() = Some(context.clone());
                // A loop's initial deadline check reads Clock once; trigger at the final read.
                hook.armed.store(
                    if looping && matches!(callback, Callback::Clock) {
                        2
                    } else {
                        1
                    },
                    Ordering::SeqCst,
                );
                let before = records(&path);
                let before_auth = auths.load(Ordering::SeqCst);
                rejected(if finishing {
                    context.finish(json!({"old": true}))
                } else {
                    context.save(json!({"old": true}))
                });
                let after = records(&path);
                assert_eq!(after["workflow"]["saved"], before["workflow"]["saved"]);
                assert_eq!(after["input:r1"], before["input:r1"]);
                // Investigation itself performs execute authorization; the phase's final gate adds none.
                assert_eq!(auths.load(Ordering::SeqCst) - before_auth, 2);
                hook.finish(&protocol).await;
                if !finishing {
                    context.save(json!({"new": true}))?;
                }
                context.finish(json!({"new": true}))
            })
        })
    };
    let owner = server(
        directory.path(),
        channel(advance, looping, Some(read_output)),
        Arc::clone(&protocol),
        authorize,
    );
    let session = open(&owner).await;
    let result = settled(&session.submit("r1", "question").unwrap()).await;
    assert_eq!(result["status"], "completed", "{result}");
    assert_eq!(result["output"], json!({"new": true}));
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
    owner.close().await;
    drop(armed_clock);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authorization_reentry_is_rechecked_for_save_and_finish() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    callback_gate(Callback::Authorize, false, false).await;
    callback_gate(Callback::Authorize, true, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn output_validation_reentry_is_rechecked_for_finish() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    callback_gate(Callback::Output, true, false).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn final_clock_reentry_is_unlocked_and_rechecked() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    callback_gate(Callback::Clock, false, false).await;
    callback_gate(Callback::Clock, true, false).await;
    callback_gate(Callback::Clock, true, true).await;
}

async fn journal_gate(looping: bool) {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let advances = Arc::new(AtomicUsize::new(0));
    let advances_seen = Arc::clone(&advances);
    let path = directory.path().to_owned();
    let advance: Advance = Arc::new(move |_, context| {
        advances_seen.fetch_add(1, Ordering::SeqCst);
        let path = path.clone();
        Box::pin(async move {
            let before = rows(&path);
            let big = json!({"answer": "x".repeat(1_048_576)});
            assert_eq!(
                context.save(big.clone()).unwrap_err().code,
                "record-too-large"
            );
            assert_eq!(rows(&path), before);
            assert_eq!(context.finish(big).unwrap_err().code, "record-too-large");
            assert_eq!(rows(&path), before);
            assert_eq!(records(&path)["input:r1"]["status"], "accepted");
            Ok(())
        })
    });
    let owner = server(
        directory.path(),
        channel(advance, looping, None),
        protocol,
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner).await;
    let result = settled(&session.submit("r1", "question").unwrap()).await;
    assert_eq!(
        result["code"], "workflow-no-progress",
        "rejected append must not set changed: {result}"
    );
    assert_eq!(advances.load(Ordering::SeqCst), 1);
    assert_eq!(records(directory.path())["workflow"]["saved"], json!({}));
    owner.close().await;
}
#[tokio::test]
async fn final_deadline_uses_the_time_after_host_callbacks() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    for finishing in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let late = Arc::new(AtomicBool::new(false));
        let armed = Arc::new(AtomicBool::new(false));
        let observed = Arc::clone(&late);
        let _clock = RestoreClock(use_clock(Arc::new(Clock::new(
            move || {
                1_767_261_600_000
                    + if observed.load(Ordering::SeqCst) {
                        60_000
                    } else {
                        0
                    }
            },
            |_, _| Box::new(|| {}),
        ))));
        let authorize: Authorize = {
            let late = Arc::clone(&late);
            let armed = Arc::clone(&armed);
            Arc::new(move |access| {
                if !finishing
                    && access["action"] == "execute"
                    && armed.swap(false, Ordering::SeqCst)
                {
                    late.store(true, Ordering::SeqCst);
                }
                Decision::Allow
            })
        };
        let read_output: ValidateOutput = {
            let late = Arc::clone(&late);
            Arc::new(move |output, _| {
                late.store(true, Ordering::SeqCst);
                Ok(output.clone())
            })
        };
        let path = directory.path().to_owned();
        let advance: Advance = Arc::new(move |_, context| {
            let armed = Arc::clone(&armed);
            let path = path.clone();
            Box::pin(async move {
                armed.store(true, Ordering::SeqCst);
                let before = rows(&path);
                let error = if finishing {
                    context.finish(json!({}))
                } else {
                    context.save(json!({}))
                }
                .unwrap_err();
                assert_eq!(error.code, "deadline");
                assert_eq!(rows(&path), before);
                Err(error)
            })
        });
        let owner = server(
            directory.path(),
            channel(advance, true, Some(read_output)),
            Arc::new(Held::default()),
            authorize,
        );
        let session = open(&owner).await;
        let result = settled(&session.submit("r1", "question").unwrap()).await;
        assert_eq!(result["code"], "deadline", "{result}");
        assert_eq!(records(directory.path())["workflow"]["saved"], json!({}));
        owner.close().await;
    }
}

#[tokio::test]
async fn loop_rearm_observes_released_gate_and_committed_progress_even_if_arm_panics() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let directory = tempfile::tempdir().unwrap();
    let context_slot: Arc<Mutex<Option<WorkflowContext>>> = Arc::new(Mutex::new(None));
    let rearmed = Arc::new(AtomicBool::new(false));
    let path = directory.path().to_owned();
    let observed_context = Arc::clone(&context_slot);
    let observed_rearm = Arc::clone(&rearmed);
    let _clock = RestoreClock(use_clock(Arc::new(Clock::new(
        || 1_767_261_600_000,
        move |_, _| {
            let context = observed_context.lock().unwrap().as_ref().unwrap().clone();
            // Debug takes only invocation gate; the old rearm still owns SessionState.
            assert!(format!("{context:?}").contains("changed: true"));
            let held = records(&path);
            assert_eq!(held["input:r1"]["status"], "completed");
            assert!(held["loop"]["active"].is_null());
            observed_rearm.store(true, Ordering::SeqCst);
            panic!("post-commit timer failure cannot replace business success");
        },
    ))));
    let advance: Advance = Arc::new(move |_, context| {
        *context_slot.lock().unwrap() = Some(context.clone());
        Box::pin(async move { context.finish(json!({"done": true})) })
    });
    let owner = server(
        directory.path(),
        channel(advance, true, None),
        Arc::new(Held::default()),
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner).await;
    let result = settled(&session.submit("r1", "question").unwrap()).await;
    assert_eq!(
        result,
        json!({"status": "completed", "output": {"done": true}})
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    assert!(rearmed.load(Ordering::SeqCst));
    owner.close().await;
}

#[tokio::test]
async fn cached_investigation_stays_inflight_through_its_read_callback() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let context_slot: Arc<Mutex<Option<WorkflowContext>>> = Arc::new(Mutex::new(None));
    let armed = Arc::new(AtomicBool::new(false));
    let checked = Arc::new(AtomicBool::new(false));
    let authorize: Authorize = {
        let context_slot = Arc::clone(&context_slot);
        let armed = Arc::clone(&armed);
        let checked = Arc::clone(&checked);
        let path = directory.path().to_owned();
        Arc::new(move |access| {
            if access["action"] == "read" && armed.swap(false, Ordering::SeqCst) {
                let context = context_slot.lock().unwrap().as_ref().unwrap().clone();
                let before = rows(&path);
                rejected(context.save(json!({"cached": true})));
                rejected(context.finish(json!({"cached": true})));
                assert_eq!(rows(&path), before);
                checked.store(true, Ordering::SeqCst);
            }
            Decision::Allow
        })
    };
    let advance: Advance = {
        let protocol = Arc::clone(&protocol);
        Arc::new(move |_, context| {
            let protocol = Arc::clone(&protocol);
            let context_slot = Arc::clone(&context_slot);
            let armed = Arc::clone(&armed);
            Box::pin(async move {
                protocol.release("cached");
                let first = context
                    .investigate("cached", "probe", Some("cached"))
                    .await?;
                *context_slot.lock().unwrap() = Some(context.clone());
                armed.store(true, Ordering::SeqCst);
                assert_eq!(
                    context
                        .investigate("cached", "probe", Some("cached"))
                        .await?,
                    first
                );
                context.finish(first)
            })
        })
    };
    let owner = server(
        directory.path(),
        channel(advance, false, None),
        Arc::clone(&protocol),
        authorize,
    );
    let session = open(&owner).await;
    assert_eq!(
        settled(&session.submit("r1", "question").unwrap()).await["status"],
        "completed"
    );
    assert!(checked.load(Ordering::SeqCst));
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
    owner.close().await;
}

#[tokio::test]
async fn direct_request_wait_does_not_become_an_investigation_phase_barrier() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let advance: Advance = {
        let protocol = Arc::clone(&protocol);
        Arc::new(move |_, context| {
            let protocol = Arc::clone(&protocol);
            Box::pin(async move {
                let save = async {
                    protocol.started("direct").await;
                    context.save(json!({"during_request": true})).unwrap();
                    protocol.release("direct");
                };
                let (answer, ()) =
                    tokio::join!(context.request("direct", "probe", Some("direct")), save);
                context.finish(json!({"answer": answer?}))
            })
        })
    };
    let owner = server(
        directory.path(),
        channel(advance, false, None),
        protocol,
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner).await;
    assert_eq!(
        settled(&session.submit("r1", "question").unwrap()).await["status"],
        "completed"
    );
    let held = records(directory.path());
    assert_eq!(
        held["workflow"]["saved"],
        json!({"1": {"during_request": true}})
    );
    // Physical row omits the text behind the explicit reference; the logical value keeps it.
    assert!(held["workflow"]["requests"]["direct"].get("text").is_none());
    let reference = held["workflow"]["requests"]["direct"]["responseRef"]
        .as_str()
        .expect("actual producer ref");
    assert_eq!(
        held["workflow"]["requests"]["direct"]["status"],
        "completed"
    );
    assert_eq!(
        held[&format!("request:{reference}")]["result"]["blocks"][0]["text"],
        "answer"
    );
    owner.close().await;
}

#[tokio::test]
async fn journal_rejection_preserves_checkpoint_terminal_and_changed() {
    let _serial = SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    journal_gate(false).await;
    journal_gate(true).await;
}
