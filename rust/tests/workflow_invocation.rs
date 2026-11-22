//! S7 invocation lifetime: detached work never inherits a later advance's qualification.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Decision, Error, LoopChannel,
    ModelStream, Protocol, ServerOptions, Session, ToolDefinition, WorkflowChannel,
    WorkflowConfiguration, WorkflowContext, define_loop_channel, define_workflow_channel,
};
use tokio::sync::Semaphore;

const WAIT: Duration = Duration::from_secs(5);
const ID: &str = "00000000-0000-4000-8000-000000000009";
static SERIAL: Mutex<()> = Mutex::new(());
struct Held {
    started: Semaphore,
    release: Semaphore,
    calls: AtomicUsize,
}
impl Default for Held {
    fn default() -> Self {
        Self {
            started: Semaphore::new(0),
            release: Semaphore::new(0),
            calls: AtomicUsize::new(0),
        }
    }
}
impl Held {
    async fn started(&self) {
        tokio::time::timeout(WAIT, self.started.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    fn release(&self) {
        self.release.add_permits(10);
    }
}
#[async_trait]
impl Protocol for Held {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.started.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        let result = json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
            {"id": "end", "name": "end", "arguments": "{\"answer\":\"late\"}"}
        ]});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}
fn channel(advance: Advance) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Probe".into(),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }],
        progress: None,
        initial: Arc::new(|_| Ok(json!({}))),
        advance,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        read_output: None,
        delegation: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}
fn server(path: &Path, channel: Channel, protocol: Arc<dyn Protocol>) -> AgentServer {
    server_with(
        path,
        channel,
        protocol,
        Arc::new(|_| Decision::Allow),
        vec![],
    )
}
fn server_with(
    path: &Path,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    authorize: Authorize,
    tools: Vec<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(), channels: vec![channel], mcp_sources: Vec::new(), registered_tools: tools,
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
fn records(path: &Path) -> BTreeMap<String, Value> {
    let mut held = BTreeMap::new();
    for line in std::fs::read_to_string(path.join("flow").join(format!("{ID}.jsonl")))
        .unwrap()
        .lines()
    {
        let row: Value = serde_json::from_str(line).unwrap();
        for change in row["changes"].as_array().unwrap() {
            held.insert(
                change["id"].as_str().unwrap().into(),
                change["value"].clone(),
            );
        }
    }
    held
}
#[tokio::test]
async fn saved_progress_cannot_hide_detached_investigation_on_return() {
    let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Held::default());
    let advances = Arc::new(AtomicUsize::new(0));
    let tasks = Arc::new(Mutex::new(Vec::new()));
    let stale: Arc<Mutex<Option<WorkflowContext>>> = Arc::new(Mutex::new(None));
    let advance: Advance = {
        let protocol = Arc::clone(&protocol);
        let advances = Arc::clone(&advances);
        let tasks = Arc::clone(&tasks);
        let stale = Arc::clone(&stale);
        Arc::new(move |_, context| {
            let protocol = Arc::clone(&protocol);
            let advances = Arc::clone(&advances);
            let tasks = Arc::clone(&tasks);
            let stale = Arc::clone(&stale);
            Box::pin(async move {
                if advances.fetch_add(1, Ordering::SeqCst) != 0 {
                    return Err(Error::new("unexpected-phase", 500));
                }
                context.save(json!({"saved": true}))?;
                *stale.lock().unwrap() = Some(context.clone());
                tasks.lock().unwrap().push(tokio::spawn(async move {
                    context.investigate("same", "probe", Some("same")).await
                }));
                protocol.started().await;
                Ok(())
            })
        })
    };
    let owner = server(directory.path(), channel(advance), protocol.clone());
    let session = open(&owner).await;
    let result = tokio::time::timeout(WAIT, session.submit("r1", "question").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(result["code"], "invalid-workflow-call");
    assert_eq!(advances.load(Ordering::SeqCst), 1);
    protocol.release();
    for task in std::mem::take(&mut *tasks.lock().unwrap()) {
        assert!(
            tokio::time::timeout(WAIT, task)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
    }
    let context = stale.lock().unwrap().take().unwrap();
    assert_eq!(
        context
            .investigate("same", "probe", None)
            .await
            .unwrap_err()
            .code,
        "invalid-workflow-call"
    );
    let held = records(directory.path());
    assert!(
        held["workflow"]["investigations"]["same"]
            .get("candidate")
            .is_none()
    );
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
    owner.close().await;
}

fn looping(advance: Advance) -> Channel {
    let Channel::Workflow(flow) = channel(advance) else {
        unreachable!()
    };
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: flow.name,
        version: flow.version,
        interval_ms: 3_600_000,
        configurations: flow.configurations,
        progress: None,
        initial: flow.initial,
        advance: flow.advance,
        timeout_ms: Some(250),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        read_output: None,
        delegation: None,
    })
    .unwrap()
    .into()
}
async fn result(submission: &solaris_agent::Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}

#[tokio::test]
async fn host_advance_own_pending_is_bounded_by_cancel_close_and_deadline() {
    for stop in ["cancel", "close", "deadline"] {
        let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let directory = tempfile::tempdir().unwrap();
        let entered = Arc::new(Semaphore::new(0));
        let stale: Arc<Mutex<Option<WorkflowContext>>> = Arc::new(Mutex::new(None));
        let advance: Advance = {
            let entered = Arc::clone(&entered);
            let stale = Arc::clone(&stale);
            Arc::new(move |_, context| {
                *stale.lock().unwrap() = Some(context);
                entered.add_permits(1);
                Box::pin(std::future::pending())
            })
        };
        let protocol = Arc::new(Held::default());
        let selected = if stop == "deadline" {
            looping(advance)
        } else {
            channel(advance)
        };
        let mut owner = Some(server(directory.path(), selected, protocol.clone()));
        let session = open(owner.as_ref().unwrap()).await;
        let submission = session.submit("r1", "question").unwrap();
        tokio::time::timeout(WAIT, entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        if stop == "cancel" {
            tokio::time::timeout(WAIT, session.cancel(CancelOptions::default()))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(result(&submission).await["status"], "cancelled");
        } else if stop == "close" {
            tokio::time::timeout(WAIT, owner.take().unwrap().close())
                .await
                .unwrap();
            assert_eq!(records(directory.path())["input:r1"]["status"], "accepted");
        } else {
            assert_eq!(result(&submission).await["code"], "deadline");
        }
        let old = stale.lock().unwrap().take().unwrap();
        assert_eq!(
            old.save(json!({})).unwrap_err().code,
            "invalid-workflow-call"
        );
        assert_eq!(
            old.investigate("late", "probe", None)
                .await
                .unwrap_err()
                .code,
            "invalid-workflow-call"
        );
        assert_eq!(protocol.calls.load(Ordering::SeqCst), 0);
        if let Some(owner) = owner {
            owner.close().await;
        }
    }
}

struct FailureProtocol {
    held: Semaphore,
    unknown: bool,
}
#[async_trait]
impl Protocol for FailureProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let material = request["payload"]["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["content"]
            .as_str()
            .unwrap();
        if material == "held" {
            self.held.add_permits(1);
            return std::future::pending().await;
        }
        self.held.acquire().await.unwrap().forget();
        if !self.unknown {
            return Err(Error::new("provider-failure", 503));
        }
        let end = json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
            {"id": "end", "name": "end", "arguments": "{}"}
        ]});
        Ok(Box::pin(futures_util::stream::once(async move { Ok(end) })))
    }
}
#[tokio::test]
async fn try_join_failure_and_unknown_revoke_held_sibling_and_settle_its_original_attempt() {
    for unknown in [false, true] {
        let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let directory = tempfile::tempdir().unwrap();
        let advance: Advance = Arc::new(|_, context| {
            Box::pin(async move {
                tokio::try_join!(
                    context.investigate("fail", "probe", Some("fail")),
                    context.investigate("held", "probe", Some("held"))
                )?;
                context.finish(json!({}))
            })
        });
        let authorize: Authorize = Arc::new(move |access| {
            if unknown && access["tool"]["name"] == "end" {
                Decision::Unknown
            } else {
                Decision::Allow
            }
        });
        let owner = server_with(
            directory.path(),
            channel(advance),
            Arc::new(FailureProtocol {
                held: Semaphore::new(0),
                unknown,
            }),
            authorize,
            vec![],
        );
        let session = open(&owner).await;
        let submission = session.submit("r1", "question").unwrap();
        let end = result(&submission).await;
        assert_eq!(
            end["code"],
            if unknown {
                "authorization-unavailable"
            } else {
                "provider-failure"
            }
        );
        let held = records(directory.path());
        let requests: Vec<_> = held
            .iter()
            .filter(|(key, value)| {
                key.starts_with("request:")
                    && value["owner"]["conversationKey"] == "conversation:investigation:held"
            })
            .collect();
        assert_eq!(requests.len(), 1);
        let attempt = format!(
            "attempt:{}:1",
            requests[0].0.strip_prefix("request:").unwrap()
        );
        assert_eq!(held[&attempt]["status"], "failed");
        assert_eq!(held[&attempt]["error"]["code"], "stop-unknown");
        assert!(
            held["workflow"]["investigations"]["held"]
                .get("candidate")
                .is_none()
        );
        owner.close().await;
    }
}

#[tokio::test]
async fn synchronous_and_await_panics_close_every_stale_clone() {
    for synchronous in [false, true] {
        let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
        let directory = tempfile::tempdir().unwrap();
        let stale: Arc<Mutex<Option<WorkflowContext>>> = Arc::new(Mutex::new(None));
        let advance: Advance = {
            let stale = Arc::clone(&stale);
            Arc::new(move |_, context| {
                *stale.lock().unwrap() = Some(context);
                assert!(!synchronous, "synchronous advance panic");
                Box::pin(async {
                    panic!("awaited advance panic");
                })
            })
        };
        let protocol = Arc::new(Held::default());
        let owner = server(directory.path(), channel(advance), protocol.clone());
        let session = open(&owner).await;
        assert_eq!(
            result(&session.submit("r1", "question").unwrap()).await["code"],
            "internal-error"
        );
        let context = stale.lock().unwrap().take().unwrap();
        assert_eq!(
            context
                .investigate("late", "probe", None)
                .await
                .unwrap_err()
                .code,
            "invalid-workflow-call"
        );
        assert_eq!(protocol.calls.load(Ordering::SeqCst), 0);
        owner.close().await;
    }
}

struct TextHeld(Arc<Held>);
#[async_trait]
impl Protocol for TextHeld {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.0.calls.fetch_add(1, Ordering::SeqCst);
        self.0.started.add_permits(1);
        self.0.release.acquire().await.unwrap().forget();
        Ok(Box::pin(futures_util::stream::once(async {
            Ok(json!({"type": "result", "text": "old", "stop": "stop"}))
        })))
    }
}
#[tokio::test]
async fn detached_direct_sample_cannot_overwrite_the_new_phase_checkpoint() {
    let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    let directory = tempfile::tempdir().unwrap();
    let held = Arc::new(Held::default());
    let task = Arc::new(Mutex::new(None));
    let advance: Advance = {
        let held = Arc::clone(&held);
        let task = Arc::clone(&task);
        Arc::new(move |workflow, context| {
            let held = Arc::clone(&held);
            let task = Arc::clone(&task);
            Box::pin(async move {
                if !workflow["saved"].as_object().unwrap().is_empty() {
                    return context.finish(json!({"new": true}));
                }
                let sample = context.clone();
                *task.lock().unwrap() = Some(tokio::spawn(async move {
                    sample.request("old", "probe", Some("old")).await
                }));
                held.started().await;
                context.save(json!({"new": true}))
            })
        })
    };
    let owner = server(
        directory.path(),
        channel(advance),
        Arc::new(TextHeld(Arc::clone(&held))),
    );
    let session = open(&owner).await;
    assert_eq!(
        result(&session.submit("r1", "question").unwrap()).await["status"],
        "completed"
    );
    let before = records(directory.path());
    held.release();
    let task = task.lock().unwrap().take().unwrap();
    assert!(
        tokio::time::timeout(WAIT, task)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert_eq!(records(directory.path()), before);
    assert_eq!(before["workflow"]["saved"], json!({"1": {"new": true}}));
    assert!(
        before["workflow"]["requests"]
            .as_object()
            .unwrap()
            .is_empty()
    );
    owner.close().await;
}

struct Blocker {
    armed: AtomicBool,
    entered: Semaphore,
    released: Mutex<bool>,
    wake: Condvar,
}
impl Default for Blocker {
    fn default() -> Self {
        Self {
            armed: AtomicBool::new(false),
            entered: Semaphore::new(0),
            released: Mutex::new(false),
            wake: Condvar::new(),
        }
    }
}
impl Blocker {
    fn block_once(&self) {
        if !self.armed.swap(false, Ordering::SeqCst) {
            return;
        }
        self.entered.add_permits(1);
        let (released, timeout) = self
            .wake
            .wait_timeout_while(self.released.lock().unwrap(), WAIT, |r| !*r)
            .unwrap();
        assert!(
            !timeout.timed_out() || *released,
            "callback release timed out"
        );
    }
    async fn entered(&self) {
        tokio::time::timeout(WAIT, self.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.wake.notify_all();
    }
}
#[derive(Clone, Copy, Debug)]
enum Boundary {
    ModelAuthorize,
    Clock,
    ToolParse,
    ToolAuthorize,
    ToolExecute,
    ToolProjection,
    EndAuthorize,
}
struct Immediate {
    user_tool: bool,
    calls: AtomicUsize,
}
#[async_trait]
impl Protocol for Immediate {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let name = if self.user_tool { "fetch" } else { "end" };
        let event = json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": "one", "name": name, "arguments": "{}"}]});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(event) },
        )))
    }
}
struct RestoreClock(Arc<solaris_agent::Clock>);
impl Drop for RestoreClock {
    fn drop(&mut self) {
        solaris_agent::use_clock(Arc::clone(&self.0));
    }
}

async fn blocked_callback(boundary: Boundary, close: bool) {
    let directory = tempfile::tempdir().unwrap();
    let blocker = Arc::new(Blocker::default());
    let ready = Arc::new(Semaphore::new(0));
    let task = Arc::new(Mutex::new(None));
    let execute_count = Arc::new(AtomicUsize::new(0));
    let protocol = Arc::new(Immediate {
        user_tool: matches!(
            boundary,
            Boundary::ToolParse
                | Boundary::ToolAuthorize
                | Boundary::ToolExecute
                | Boundary::ToolProjection
        ),
        calls: AtomicUsize::new(0),
    });
    let mut tools = vec![];
    if protocol.user_tool {
        let count = Arc::clone(&execute_count);
        let parse = Arc::clone(&blocker);
        let execute = Arc::clone(&blocker);
        let projection = Arc::clone(&blocker);
        tools.push(
            solaris_agent::define_tool(ToolDefinition {
                name: "fetch".into(),
                description: "fetch".into(),
                parameters: json!({"type": "object"}),
                parse: Some(Arc::new(move |value| {
                    if matches!(boundary, Boundary::ToolParse) {
                        parse.block_once();
                    }
                    Ok(value.clone())
                })),
                execute: Arc::new(move |_| {
                    count.fetch_add(1, Ordering::SeqCst);
                    if matches!(boundary, Boundary::ToolExecute) {
                        execute.block_once();
                    }
                    Box::pin(async { Ok(json!({"data": "value"})) })
                }),
                to_model: Some(Arc::new(move |_| {
                    if matches!(boundary, Boundary::ToolProjection) {
                        projection.block_once();
                    }
                    Ok("x".repeat(9000))
                })),
                sources: vec![],
                replay: solaris_agent::Replay::Unsafe,
            })
            .unwrap(),
        );
    }
    let _clock = if matches!(boundary, Boundary::Clock) {
        let blocker = Arc::clone(&blocker);
        blocker.armed.store(false, Ordering::SeqCst);
        Some(RestoreClock(solaris_agent::use_clock(Arc::new(
            solaris_agent::Clock::new(
                move || {
                    blocker.block_once();
                    1_767_261_600_000
                },
                |_, _| Box::new(|| {}),
            ),
        ))))
    } else {
        None
    };
    let authorize: Authorize = {
        let blocker = Arc::clone(&blocker);
        Arc::new(move |access| {
            let tool = access["tool"]["name"].as_str();
            if access["action"] == "execute"
                && match boundary {
                    Boundary::ModelAuthorize => tool.is_none(),
                    Boundary::ToolAuthorize => tool == Some("fetch"),
                    Boundary::EndAuthorize => tool == Some("end"),
                    _ => false,
                }
            {
                blocker.block_once();
            }
            Decision::Allow
        })
    };
    let advance: Advance = {
        let blocker = Arc::clone(&blocker);
        let ready = Arc::clone(&ready);
        let task = Arc::clone(&task);
        Arc::new(move |_, context| {
            let blocker = Arc::clone(&blocker);
            let ready = Arc::clone(&ready);
            let task = Arc::clone(&task);
            Box::pin(async move {
                context.save(json!({"phase": 1}))?;
                blocker.armed.store(true, Ordering::SeqCst);
                *task.lock().unwrap() = Some(std::thread::spawn(move || {
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .unwrap()
                        .block_on(context.investigate("old", "probe", Some("old")))
                }));
                blocker.entered().await;
                ready.add_permits(1);
                if close {
                    std::future::pending().await
                } else {
                    Ok(())
                }
            })
        })
    };
    let mut selected = channel(advance);
    if let Channel::Workflow(flow) = &mut selected {
        flow.configurations[0].tools = Some(tools.iter().map(|tool| tool.name.clone()).collect());
    }
    let mut owner = Some(server_with(
        directory.path(),
        selected,
        protocol.clone(),
        authorize,
        tools,
    ));
    let session = open(owner.as_ref().unwrap()).await;
    let submission = session.submit("r1", "question").unwrap();
    tokio::time::timeout(WAIT, ready.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    if close {
        tokio::time::timeout(WAIT, owner.take().unwrap().close())
            .await
            .unwrap();
    } else {
        assert_eq!(
            result(&submission).await["code"],
            "invalid-workflow-call",
            "{boundary:?}"
        );
    }
    let before = records(directory.path());
    blocker.release();
    let thread = task.lock().unwrap().take().unwrap();
    assert!(
        tokio::time::timeout(WAIT, tokio::task::spawn_blocking(move || thread.join()))
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .is_err(),
        "{boundary:?}"
    );
    assert_eq!(
        records(directory.path()),
        before,
        "late {boundary:?} must not append"
    );
    assert!(
        before["workflow"]["investigations"]["old"]
            .get("candidate")
            .is_none()
    );
    assert_eq!(
        protocol.calls.load(Ordering::SeqCst),
        usize::from(!matches!(
            boundary,
            Boundary::ModelAuthorize | Boundary::Clock
        ))
    );
    assert_eq!(
        execute_count.load(Ordering::SeqCst),
        usize::from(matches!(
            boundary,
            Boundary::ToolExecute | Boundary::ToolProjection
        ))
    );
    if let Some(owner) = owner {
        owner.close().await;
    }
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoked_callbacks_cannot_dispatch_or_adopt_late_success() {
    let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    for boundary in [
        Boundary::ModelAuthorize,
        Boundary::Clock,
        Boundary::ToolParse,
        Boundary::ToolAuthorize,
        Boundary::ToolExecute,
        Boundary::ToolProjection,
        Boundary::EndAuthorize,
    ] {
        blocked_callback(boundary, false).await;
    }
    for boundary in [
        Boundary::ModelAuthorize,
        Boundary::Clock,
        Boundary::ToolExecute,
    ] {
        blocked_callback(boundary, true).await;
    }
}

#[tokio::test]
async fn registration_precedes_reentrant_clock_and_same_key_is_already_owned() {
    use futures_util::FutureExt;
    let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Immediate {
        user_tool: false,
        calls: AtomicUsize::new(0),
    });
    let checked = Arc::new(AtomicBool::new(false));
    let observed = Arc::clone(&checked);
    let advance: Advance = Arc::new(move |_, context| {
        let checked = Arc::clone(&observed);
        Box::pin(async move {
            let reentrant = context.clone();
            let armed = AtomicBool::new(true);
            let _clock = RestoreClock(solaris_agent::use_clock(Arc::new(
                solaris_agent::Clock::new(
                    move || {
                        if armed.swap(false, Ordering::SeqCst) {
                            let duplicate = reentrant
                                .investigate("same", "probe", None)
                                .now_or_never()
                                .unwrap()
                                .unwrap_err();
                            assert_eq!(duplicate.code, "invalid-workflow-call");
                            checked.store(true, Ordering::SeqCst);
                        }
                        1_767_261_600_000
                    },
                    |_, _| Box::new(|| {}),
                ),
            )));
            let candidate = context.investigate("same", "probe", Some("same")).await?;
            context.finish(candidate)
        })
    });
    let owner = server(directory.path(), channel(advance), protocol.clone());
    let session = open(&owner).await;
    assert_eq!(
        result(&session.submit("r1", "question").unwrap()).await["status"],
        "completed"
    );
    assert!(checked.load(Ordering::SeqCst));
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
    owner.close().await;
}

struct DropChecksClosed {
    context: WorkflowContext,
    observed: Arc<AtomicBool>,
}
impl std::future::Future for DropChecksClosed {
    type Output = Result<(), Error>;
    fn poll(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        std::task::Poll::Pending
    }
}
impl Drop for DropChecksClosed {
    fn drop(&mut self) {
        assert_eq!(
            self.context.save(json!({"drop": true})).unwrap_err().code,
            "invalid-workflow-call"
        );
        self.observed.store(true, Ordering::SeqCst);
    }
}
#[tokio::test]
async fn advance_future_destructor_observes_revocation_before_cleanup() {
    let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    let directory = tempfile::tempdir().unwrap();
    let entered = Arc::new(Semaphore::new(0));
    let observed = Arc::new(AtomicBool::new(false));
    let advance: Advance = {
        let entered = Arc::clone(&entered);
        let observed = Arc::clone(&observed);
        Arc::new(move |_, context| {
            entered.add_permits(1);
            Box::pin(DropChecksClosed {
                context,
                observed: Arc::clone(&observed),
            })
        })
    };
    let owner = server(
        directory.path(),
        channel(advance),
        Arc::new(Held::default()),
    );
    let session = open(&owner).await;
    session.submit("r1", "question").unwrap();
    tokio::time::timeout(WAIT, entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    tokio::time::timeout(WAIT, session.cancel(CancelOptions::default()))
        .await
        .unwrap()
        .unwrap();
    assert!(observed.load(Ordering::SeqCst));
    owner.close().await;
}

struct DetachedProducer {
    started: Semaphore,
    release: Arc<Semaphore>,
    produced: Arc<Semaphore>,
    accepted: Arc<AtomicBool>,
    receiver_dropped: Arc<AtomicUsize>,
}
#[async_trait]
impl Protocol for DetachedProducer {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        let (send, receive) = tokio::sync::oneshot::channel();
        let release = Arc::clone(&self.release);
        let produced = Arc::clone(&self.produced);
        let accepted = Arc::clone(&self.accepted);
        tokio::spawn(async move {
            release.acquire().await.unwrap().forget();
            accepted.store(send.send(json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": "end", "name": "end", "arguments": "{}"}]})).is_ok(), Ordering::SeqCst);
            produced.add_permits(1);
        });
        self.started.add_permits(1);
        let receiver_drop = CountDrop(Arc::clone(&self.receiver_dropped));
        Ok(Box::pin(futures_util::stream::once(async move {
            let _drop = receiver_drop;
            Ok(receive.await.unwrap())
        })))
    }
}
#[tokio::test]
async fn detached_provider_ignoring_cancellation_can_only_produce_an_unconsumed_local_result() {
    let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(DetachedProducer {
        started: Semaphore::new(0),
        release: Arc::new(Semaphore::new(0)),
        produced: Arc::new(Semaphore::new(0)),
        accepted: Arc::new(AtomicBool::new(false)),
        receiver_dropped: Arc::new(AtomicUsize::new(0)),
    });
    let task = Arc::new(Mutex::new(None));
    let advance: Advance = {
        let protocol = Arc::clone(&protocol);
        let task = Arc::clone(&task);
        Arc::new(move |_, context| {
            let protocol = Arc::clone(&protocol);
            let task = Arc::clone(&task);
            Box::pin(async move {
                *task.lock().unwrap() = Some(tokio::spawn(async move {
                    context.investigate("late", "probe", Some("late")).await
                }));
                tokio::time::timeout(WAIT, protocol.started.acquire())
                    .await
                    .unwrap()
                    .unwrap()
                    .forget();
                Ok(())
            })
        })
    };
    let owner = server(directory.path(), channel(advance), protocol.clone());
    let session = open(&owner).await;
    assert_eq!(
        result(&session.submit("r1", "question").unwrap()).await["code"],
        "invalid-workflow-call"
    );
    let task = task.lock().unwrap().take().unwrap();
    assert!(
        tokio::time::timeout(WAIT, task)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert_eq!(protocol.receiver_dropped.load(Ordering::SeqCst), 1);
    let before = records(directory.path());
    protocol.release.add_permits(1);
    tokio::time::timeout(WAIT, protocol.produced.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert!(!protocol.accepted.load(Ordering::SeqCst));
    assert_eq!(records(directory.path()), before);
    assert_eq!(
        before
            .values()
            .filter(|value| value["error"]["code"] == "stop-unknown")
            .count(),
        1
    );
    owner.close().await;
}

struct CountDrop(Arc<AtomicUsize>);
impl Drop for CountDrop {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}
struct ChildUnknown {
    parent_calls: AtomicUsize,
    child_calls: AtomicUsize,
    held: Semaphore,
    dropped: Arc<AtomicUsize>,
}
#[async_trait]
impl Protocol for ChildUnknown {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let prefix = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap();
        let make = |name: &str, arguments: Value| json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [{"id": "call", "name": name, "arguments": arguments.to_string()}]});
        let event = if prefix.contains("Worker marker") {
            if prefix.contains("generation 1;")
                && self.child_calls.fetch_add(1, Ordering::SeqCst) == 0
            {
                make(
                    "conversation_create",
                    json!({"key": "grand", "target": "worker", "material": "grand"}),
                )
            } else {
                let _drop = CountDrop(Arc::clone(&self.dropped));
                self.held.add_permits(1);
                return std::future::pending().await;
            }
        } else if self.parent_calls.fetch_add(1, Ordering::SeqCst) == 0 {
            make(
                "conversation_create",
                json!({"key": "child", "target": "worker", "material": "child"}),
            )
        } else {
            self.held.acquire_many(2).await.unwrap().forget();
            make("end", json!({"answer": "must block"}))
        };
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(event) },
        )))
    }
}
fn child_unknown_channel() -> Channel {
    let advance: Advance = Arc::new(|_, context| {
        Box::pin(async move {
            let candidate = context
                .investigate("parent", "probe", Some("parent"))
                .await?;
            context.finish(candidate)
        })
    });
    let mut selected = channel(advance);
    let Channel::Workflow(flow) = &mut selected else {
        unreachable!()
    };
    flow.delegation = Some(
        solaris_agent::define_delegation(solaris_agent::Delegation {
            max_generation: 2,
            max_children: 4,
            targets: vec![WorkflowConfiguration {
                name: "worker".into(),
                model: "prov/text".into(),
                instructions: "Worker marker".into(),
                end: Some(json!({"type": "object"})),
                ..Default::default()
            }],
        })
        .unwrap(),
    );
    selected
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_revokes_child_and_grandchild_waits_without_fabricating_durable_failure() {
    let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    let directory = tempfile::tempdir().unwrap();
    let dropped = Arc::new(AtomicUsize::new(0));
    let protocol = Arc::new(ChildUnknown {
        parent_calls: AtomicUsize::new(0),
        child_calls: AtomicUsize::new(0),
        held: Semaphore::new(0),
        dropped: Arc::clone(&dropped),
    });
    let authorize: Authorize = Arc::new(|access| {
        if access["tool"]["name"] == "end" {
            Decision::Unknown
        } else {
            Decision::Allow
        }
    });
    let owner = server_with(
        directory.path(),
        child_unknown_channel(),
        protocol,
        authorize,
        vec![],
    );
    let session = open(&owner).await;
    assert_eq!(
        result(&session.submit("r1", "question").unwrap()).await["status"],
        "blocked"
    );
    assert_eq!(
        dropped.load(Ordering::SeqCst),
        2,
        "both descendants lost their local wait"
    );
    let before = records(directory.path());
    let children = before
        .iter()
        .filter(|(key, _)| key.starts_with("conversation:child:"))
        .map(|(_, value)| value)
        .collect::<Vec<_>>();
    assert_eq!(children.len(), 2);
    assert!(
        children
            .iter()
            .all(|child| child["status"] == "working" && child.get("candidate").is_none()),
        "blocked keeps recoverable child facts"
    );
    assert_eq!(
        before
            .values()
            .filter(|value| value["error"]["code"] == "stop-unknown")
            .count(),
        2
    );
    owner.close().await;
    assert_eq!(records(directory.path()), before);
    let idle_protocol = Arc::new(Immediate {
        user_tool: false,
        calls: AtomicUsize::new(0),
    });
    let reopened = server(
        directory.path(),
        child_unknown_channel(),
        idle_protocol.clone(),
    );
    open(&reopened).await;
    assert_eq!(
        idle_protocol.calls.load(Ordering::SeqCst),
        0,
        "cold open is read-only"
    );
    assert_eq!(records(directory.path()), before);
    reopened.close().await;
}
