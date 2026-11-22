//! F11 activity through the public Session API: fixed facts, real drivers and current read access.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    ActivityQuery, Advance, AgentServer, Authorize, CancelOptions, Channel, Clock, Decision,
    Delegation, Error, GenerationChannel, InteractiveChannel, LoopChannel, ModelStream, Protocol,
    Replay, ServerOptions, Session, ToolDefinition, UsageQuery, WorkflowChannel,
    WorkflowConfiguration, WorkflowContext, define_generation_channel, define_interactive_channel,
    define_loop_channel, define_tool, define_workflow_channel, use_clock,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(5);
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}
struct Step {
    event: Result<Value, Error>,
    gate: Option<Arc<Gate>>,
}
fn step(event: Value) -> Step {
    Step {
        event: Ok(event),
        gate: None,
    }
}
fn held(event: Value, gate: &Arc<Gate>) -> Step {
    Step {
        event: Ok(event),
        gate: Some(Arc::clone(gate)),
    }
}
fn text() -> Value {
    json!({"type":"result","text":"answer","stop":"stop"})
}
fn tool(name: &str, arguments: Value) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":[
        {"id":"provider-call","name":name,"arguments":arguments.to_string()}]})
}
fn end() -> Value {
    tool("end", json!({"answer":"found"}))
}
struct Script {
    lanes: Mutex<Vec<(&'static str, VecDeque<Step>)>>,
    calls: AtomicUsize,
}
impl Script {
    fn new(lanes: Vec<(&'static str, Vec<Step>)>) -> Arc<Self> {
        Arc::new(Self {
            lanes: Mutex::new(
                lanes
                    .into_iter()
                    .map(|(name, steps)| (name, steps.into()))
                    .collect(),
            ),
            calls: AtomicUsize::new(0),
        })
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let prefix = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap();
        let next = self
            .lanes
            .lock()
            .unwrap()
            .iter_mut()
            .find(|(marker, _)| prefix.contains(*marker))
            .expect("unexpected lane")
            .1
            .pop_front()
            .expect("unexpected model call");
        Ok(Box::pin(async_stream::stream! {
            if let Some(gate) = next.gate {
                gate.entered.notify_one();
                tokio::time::timeout(WAIT, gate.release.notified()).await.expect("gate timeout");
            }
            yield next.event;
        }))
    }
}
fn config(name: &str, marker: &str) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: marker.into(),
        end: Some(
            json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]}),
        ),
        ..Default::default()
    }
}
fn generation() -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Generation".into(),
        read_output: Some(Arc::new(|text, _| Ok(json!(text)))),
        ..Default::default()
    })
    .unwrap()
    .into()
}
fn chat() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}
fn flow(advance: Advance) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![config("left", "Left"), config("right", "Right")],
        progress: None,
        initial: Arc::new(|content| Ok(json!(content))),
        advance,
        read_output: None,
        delegation: Some(Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![config("worker", "Child")],
        }),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}
fn server(
    path: &Path,
    channel: Channel,
    script: &Arc<Script>,
    authorize: Authorize,
) -> AgentServer {
    server_with_tools(path, channel, script, authorize, vec![])
}
fn server_with_tools(
    path: &Path,
    channel: Channel,
    script: &Arc<Script>,
    authorize: Authorize,
    tools: Vec<ToolDefinition>,
) -> AgentServer {
    AgentServer::create(ServerOptions { data_dir:path.into(), channels:vec![channel], mcp_sources: Vec::new(), registered_tools:tools,
        providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]})],
        authorize, resolve_credential:Arc::new(|_, _| Ok("secret".into())),
        protocol:Some(Arc::clone(script) as Arc<dyn Protocol>) }).unwrap()
}
fn allow() -> Authorize {
    Arc::new(|_| Decision::Allow)
}
async fn open(server: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    server
        .create_session(channel, id, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap()
}
fn id() -> String {
    uuid::Uuid::new_v4().to_string()
}
async fn completed(session: &Arc<Session>, request: &str) {
    let submission = session.submit(request, "go").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
}
async fn entered(gate: &Gate) {
    tokio::time::timeout(WAIT, gate.entered.notified())
        .await
        .unwrap();
}
fn activity(session: &Session) -> Value {
    session.activity(ActivityQuery::default()).unwrap()
}
fn rows(view: &Value) -> &[Value] {
    view["conversations"].as_array().unwrap()
}
fn requests(view: &Value) -> &[Value] {
    view["requests"].as_array().unwrap()
}
fn bytes(path: &Path, channel: &str, session: &Session) -> Vec<u8> {
    std::fs::read(
        path.join(channel)
            .join(format!("{}.jsonl", session.session_id())),
    )
    .unwrap()
}
fn error(session: &Session, query: ActivityQuery<'_>, code: &str, status: u16) {
    let error = session.activity(query).unwrap_err();
    assert_eq!((error.code.as_str(), error.status), (code, status));
}
fn private_free(view: &Value) {
    for row in rows(view).iter().chain(requests(view)) {
        for field in [
            "role",
            "owner",
            "content",
            "payload",
            "messages",
            "arguments",
            "result",
        ] {
            assert!(row.get(field).is_none(), "leaked {field}");
        }
    }
    assert!(view.get("inputs").is_none());
    assert!(view.get("partials").is_none());
}

#[tokio::test]
async fn direct_generation_is_conversationless_and_reads_never_dispatch() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let gate = Arc::new(Gate::default());
    let script = Script::new(vec![("", vec![held(text(), &gate)])]);
    let reads = Arc::new(Mutex::new(Vec::new()));
    let policy: Authorize = {
        let reads = Arc::clone(&reads);
        Arc::new(move |access| {
            if access["action"] == "read" {
                reads.lock().unwrap().push(access.clone());
            }
            Decision::Allow
        })
    };
    let owner = server(directory.path(), generation(), &script, policy);
    let session = open(&owner, "gen", &id()).await;
    let empty = activity(&session);
    assert!(rows(&empty).is_empty() && requests(&empty).is_empty());
    for query in [
        ActivityQuery {
            branch_id: Some("b"),
            ..Default::default()
        },
        ActivityQuery {
            head: Some("h"),
            ..Default::default()
        },
    ] {
        error(&session, query, "unsupported-capability", 400);
    }
    error(
        &session,
        ActivityQuery {
            conversation_id: Some(""),
            ..Default::default()
        },
        "invalid-activity-scope",
        400,
    );
    error(
        &session,
        ActivityQuery {
            conversation_id: Some("absent"),
            ..Default::default()
        },
        "conversation-not-found",
        404,
    );
    assert_eq!(script.calls.load(Ordering::SeqCst), 0);
    let submission = session.submit("r1", "go").unwrap();
    entered(&gate).await;
    reads.lock().unwrap().clear();
    let before = bytes(directory.path(), "gen", &session);
    let live = activity(&session);
    assert!(rows(&live).is_empty());
    assert_eq!(requests(&live).len(), 1);
    assert_eq!(requests(&live)[0]["conversationId"], Value::Null);
    assert_eq!(requests(&live)[0]["status"], "running");
    assert_eq!(requests(&live)[0]["origin"], "generation");
    assert_eq!(requests(&live)[0]["purpose"], "answer");
    assert_eq!(bytes(directory.path(), "gen", &session), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), 1);
    for access in reads.lock().unwrap().iter() {
        assert_eq!(access["sources"], json!([]));
        assert!(access.get("model").is_none() && access.get("tool").is_none());
    }
    assert_eq!(reads.lock().unwrap().len(), 2);
    private_free(&live);
    gate.release.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(requests(&activity(&session))[0]["status"], "completed");
    owner.close().await;
}

#[tokio::test]
async fn main_driver_is_real_and_cold_pending_is_unknown_blocked_without_resume() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let gate = Arc::new(Gate::default());
    let script = Script::new(vec![("", vec![held(text(), &gate)])]);
    let declaration = chat();
    let owner = server(directory.path(), declaration.clone(), &script, allow());
    let identity = id();
    let session = open(&owner, "chat", &identity).await;
    let empty = activity(&session);
    assert_eq!(rows(&empty).len(), 1);
    assert_eq!(rows(&empty)[0]["turnId"], Value::Null);
    assert_eq!(rows(&empty)[0]["status"], "idle");
    assert_eq!(rows(&empty)[0]["activity"], "idle");
    for (query, code) in [
        (
            ActivityQuery {
                branch_id: Some(""),
                ..Default::default()
            },
            "invalid-branch-id",
        ),
        (
            ActivityQuery {
                head: Some(""),
                ..Default::default()
            },
            "invalid-head",
        ),
        (
            ActivityQuery {
                branch_id: Some("absent"),
                ..Default::default()
            },
            "invalid-branch-id",
        ),
        (
            ActivityQuery {
                head: Some("absent"),
                ..Default::default()
            },
            "invalid-head",
        ),
    ] {
        error(&session, query, code, 400);
    }
    session.submit("r1", "go").unwrap();
    entered(&gate).await;
    let live = activity(&session);
    assert_eq!(rows(&live)[0]["status"], "working");
    assert_eq!(rows(&live)[0]["activity"], "model");
    assert_eq!(rows(&live)[0]["modelCalls"], 1);
    assert_eq!(rows(&live)[0]["toolCalls"], 0);
    assert_eq!(requests(&live)[0]["status"], "running");
    let conversation = rows(&live)[0]["conversationId"].as_str().unwrap();
    let scoped = session
        .activity(ActivityQuery {
            conversation_id: Some(conversation),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(scoped, live);
    // Preserve the committed image while the provider is held, equivalent to a
    // crash before the graceful close path settles pending attempts as failed.
    let crashed = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(crashed.path().join("chat")).unwrap();
    std::fs::write(
        crashed
            .path()
            .join("chat")
            .join(format!("{identity}.jsonl")),
        bytes(directory.path(), "chat", &session),
    )
    .unwrap();
    owner.close().await;
    error(&session, ActivityQuery::default(), "session-closed", 503);
    let never = Script::new(vec![]);
    let cold = server(crashed.path(), declaration, &never, allow());
    let restored = open(&cold, "chat", &identity).await;
    let before = bytes(crashed.path(), "chat", &restored);
    let snapshot = activity(&restored);
    assert_eq!(rows(&snapshot)[0]["status"], "blocked");
    assert_eq!(rows(&snapshot)[0]["activity"], "waiting");
    assert_eq!(requests(&snapshot)[0]["status"], "unknown");
    assert_eq!(never.calls.load(Ordering::SeqCst), 0);
    assert_eq!(bytes(crashed.path(), "chat", &restored), before);
    cold.close().await;
}

#[tokio::test]
async fn normal_failure_keeps_failed_status_and_cancel_is_terminal_idle() {
    let _serial = SERIAL.lock().await;
    for cancelled in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let gate = Arc::new(Gate::default());
        let next = if cancelled {
            held(text(), &gate)
        } else {
            Step {
                event: Err(Error::model("transport", false)),
                gate: None,
            }
        };
        let script = Script::new(vec![("", vec![next])]);
        let owner = server(directory.path(), chat(), &script, allow());
        let session = open(&owner, "chat", &id()).await;
        let submission = session.submit("r1", "go").unwrap();
        if cancelled {
            entered(&gate).await;
            session.cancel(CancelOptions::default()).await.unwrap();
        }
        let expected = if cancelled { "cancelled" } else { "failed" };
        assert_eq!(
            tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
            expected
        );
        let snapshot = activity(&session);
        assert_eq!(rows(&snapshot)[0]["status"], expected);
        assert_eq!(rows(&snapshot)[0]["activity"], "idle");
        assert_eq!(requests(&snapshot)[0]["status"], expected);
        owner.close().await;
    }
}

#[tokio::test]
async fn roots_children_and_ask_expose_real_counts_and_public_usage_references() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![
        (
            "Left",
            vec![
                step(tool(
                    "conversation_create",
                    json!({"key":"child","target":"worker","material":"find"}),
                )),
                step(tool("conversation_observe", json!({"wait":true}))),
                step(tool(
                    "conversation_message",
                    json!({"conversationId":"placeholder","mode":"ask","content":"explain"}),
                )),
                step(end()),
            ],
        ),
        ("Right", vec![step(end())]),
        ("Child", vec![step(end()), step(text())]),
    ]);
    // The child identity is opaque. Obtain it through the public activity API
    // while the root is held before its ask, then supply the actual model tool call.
    let gate = Arc::new(Gate::default());
    script.lanes.lock().unwrap()[0].1[1] =
        held(tool("conversation_observe", json!({"wait":true})), &gate);
    let advance: Advance = Arc::new(|state, ctx: WorkflowContext| {
        Box::pin(async move {
            if state["saved"]
                .as_object()
                .is_some_and(|saved| !saved.is_empty())
            {
                return ctx.finish(json!({"ok":true}));
            }
            let left = ctx.investigate("a", "left", Some("find")).await?;
            let right = ctx.investigate("b", "right", Some("find")).await?;
            ctx.save(json!({"left":left,"right":right}))
        })
    });
    let owner = server(directory.path(), flow(advance), &script, allow());
    let session = open(&owner, "flow", &id()).await;
    let submission = session.submit("r1", "go").unwrap();
    entered(&gate).await;
    let live = activity(&session);
    let child_id = rows(&live)
        .iter()
        .find(|row| row["generation"] == 1)
        .unwrap()["conversationId"]
        .clone();
    let mut lanes = script.lanes.lock().unwrap();
    lanes[0].1[0] = step(tool(
        "conversation_message",
        json!({"conversationId":child_id,"mode":"ask","content":"explain"}),
    ));
    drop(lanes);
    gate.release.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    let before = bytes(directory.path(), "flow", &session);
    let view = activity(&session);
    assert_eq!(rows(&view).len(), 3);
    let roots: Vec<_> = rows(&view)
        .iter()
        .filter(|row| row["generation"] == 0)
        .collect();
    assert_eq!(roots.len(), 2);
    let left = roots.iter().find(|row| row["modelCalls"] == 5).unwrap();
    let right = roots.iter().find(|row| row["modelCalls"] == 1).unwrap();
    let child = rows(&view)
        .iter()
        .find(|row| row["generation"] == 1)
        .unwrap();
    assert_eq!(child["modelCalls"], 1);
    assert_eq!(left["toolCalls"], 4);
    assert_eq!(right["toolCalls"], 1);
    assert_eq!(child["toolCalls"], 1);
    assert_eq!(child["parentConversationId"], left["conversationId"]);
    assert!(child.get("investigationRef").is_none());
    assert_eq!(requests(&view).len(), 7);
    for (root, attempts) in [(left, 6), (right, 1)] {
        let reference = root["investigationRef"].as_str().unwrap();
        let usage = session
            .usage(UsageQuery {
                request_id: Some("r1"),
                investigation_ref: Some(reference),
            })
            .unwrap();
        assert_eq!(usage["totals"]["attempts"], attempts);
        assert_eq!(usage["scope"]["investigationRef"], reference);
    }
    let scoped = session
        .activity(ActivityQuery {
            conversation_id: child["conversationId"].as_str(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(rows(&scoped), &[child.clone()]);
    assert_eq!(requests(&scoped).len(), 1);
    assert_eq!(bytes(directory.path(), "flow", &session), before);
    private_free(&view);
    owner.close().await;
}

#[tokio::test]
async fn fixed_branch_and_head_exclude_siblings_after_rewind() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![("", vec![step(text()), step(text()), step(text())])]);
    let owner = server(directory.path(), chat(), &script, allow());
    let session = open(&owner, "chat", &id()).await;
    completed(&session, "r1").await;
    let prefix = activity(&session);
    let prefix_head = session.view().unwrap()["branch"]["head"]
        .as_str()
        .unwrap()
        .to_owned();
    let points = session.safe_points(None, None, Some(200)).unwrap();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap();
    completed(&session, "r2").await;
    let branch_a = session.view().unwrap()["branch"].clone();
    let a = activity(&session);
    let receipt = session
        .rewind(
            "fork",
            point,
            branch_a["branchId"].as_str().unwrap(),
            branch_a["head"].as_str().unwrap(),
        )
        .unwrap();
    assert_eq!(receipt["created"], true);
    completed(&session, "r3").await;
    let b = activity(&session);
    let before = bytes(directory.path(), "chat", &session);
    let frozen = session
        .activity(ActivityQuery {
            branch_id: branch_a["branchId"].as_str(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(frozen["conversations"], a["conversations"]);
    assert_eq!(frozen["requests"], a["requests"]);
    assert_eq!(requests(&b).len(), 2);
    assert_eq!(requests(&frozen).len(), 2);
    assert_ne!(
        requests(&b)[1]["requestRef"],
        requests(&frozen)[1]["requestRef"]
    );
    let through = session
        .activity(ActivityQuery {
            branch_id: branch_a["branchId"].as_str(),
            head: Some(&prefix_head),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(through["requests"], prefix["requests"]);
    assert_eq!(through["conversations"], prefix["conversations"]);
    assert_eq!(bytes(directory.path(), "chat", &session), before);
    owner.close().await;
}

#[tokio::test]
async fn callbacks_reenter_view_and_submit_or_rewind_without_moving_the_snapshot() {
    let _serial = SERIAL.lock().await;
    for rewind in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let armed = Arc::new(AtomicBool::new(false));
        let target = Arc::new(Mutex::new(Weak::<Session>::new()));
        let point = Arc::new(Mutex::new(String::new()));
        let authorize: Authorize = {
            let armed = Arc::clone(&armed);
            let target = Arc::clone(&target);
            let point = Arc::clone(&point);
            Arc::new(move |access| {
                if access["action"] == "read" && armed.swap(false, Ordering::SeqCst) {
                    let session = target.lock().unwrap().upgrade().unwrap();
                    let view = session.view().unwrap();
                    if rewind {
                        session
                            .rewind(
                                "callback-fork",
                                &point.lock().unwrap(),
                                view["branch"]["branchId"].as_str().unwrap(),
                                view["branch"]["head"].as_str().unwrap(),
                            )
                            .unwrap();
                    } else {
                        session.submit("r2", "callback").unwrap();
                    }
                }
                Decision::Allow
            })
        };
        let script = Script::new(vec![("", vec![step(text()), step(text())])]);
        let owner = server(directory.path(), chat(), &script, authorize);
        let session = open(&owner, "chat", &id()).await;
        *target.lock().unwrap() = Arc::downgrade(&session);
        completed(&session, "r1").await;
        let points = session.safe_points(None, None, Some(200)).unwrap();
        *point.lock().unwrap() = points["items"].as_array().unwrap().last().unwrap()["pointId"]
            .as_str()
            .unwrap()
            .to_owned();
        let fixed = activity(&session);
        armed.store(true, Ordering::SeqCst);
        let snapshot = activity(&session);
        assert_eq!(snapshot, fixed);
        assert!(
            activity(&session)["commitSeq"].as_u64().unwrap()
                > fixed["commitSeq"].as_u64().unwrap()
        );
        owner.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn either_read_can_deny_be_unknown_or_close_without_delivering_or_writing() {
    let _serial = SERIAL.lock().await;
    for at in [1, 2] {
        for mode in ["deny", "unknown", "close"] {
            let directory = tempfile::tempdir().unwrap();
            let reads = Arc::new(AtomicUsize::new(0));
            let readers_server = Arc::new(Mutex::new(None::<AgentServer>));
            let authorize: Authorize = {
                let reads = Arc::clone(&reads);
                let readers_server = Arc::clone(&readers_server);
                Arc::new(move |access| {
                    if access["action"] != "read" || reads.fetch_add(1, Ordering::SeqCst) + 1 != at
                    {
                        return Decision::Allow;
                    }
                    match mode {
                        "deny" => Decision::Deny,
                        "unknown" => Decision::Unknown,
                        _ => {
                            let server = readers_server.lock().unwrap().take().unwrap();
                            tokio::task::block_in_place(|| {
                                tokio::runtime::Handle::current().block_on(server.close())
                            });
                            Decision::Allow
                        }
                    }
                })
            };
            let script = Script::new(vec![]);
            let owner = server(directory.path(), generation(), &script, authorize);
            let session = open(&owner, "gen", &id()).await;
            *readers_server.lock().unwrap() = Some(owner);
            let before = bytes(directory.path(), "gen", &session);
            let (code, status) = match mode {
                "deny" => ("forbidden", 403),
                "unknown" => ("authorization-unavailable", 503),
                _ => ("session-closed", 503),
            };
            error(&session, ActivityQuery::default(), code, status);
            assert_eq!(reads.load(Ordering::SeqCst), at);
            assert_eq!(bytes(directory.path(), "gen", &session), before);
            assert_eq!(script.calls.load(Ordering::SeqCst), 0);
            let remaining = readers_server.lock().unwrap().take();
            if let Some(owner) = remaining {
                owner.close().await;
            }
        }
    }
}

#[tokio::test]
async fn held_ordinary_tool_is_tool_and_release_cancel_close_cold_use_actual_lifetimes() {
    let _serial = SERIAL.lock().await;
    for mode in ["release", "cancel", "close"] {
        let directory = tempfile::tempdir().unwrap();
        let gate = Arc::new(Gate::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let target = Arc::new(Mutex::new(Weak::<Session>::new()));
        let execute = {
            let gate = Arc::clone(&gate);
            let calls = Arc::clone(&calls);
            let target = Arc::clone(&target);
            Arc::new(move |_: Value| {
                calls.fetch_add(1, Ordering::SeqCst);
                // The guard must already be present when the synchronous host
                // callback reenters the public metadata reader.
                let session = target.lock().unwrap().upgrade().unwrap();
                let synchronous = activity(&session);
                assert_eq!(rows(&synchronous)[0]["activity"], "tool");
                let gate = Arc::clone(&gate);
                Box::pin(async move {
                    gate.entered.notify_one();
                    tokio::time::timeout(WAIT, gate.release.notified())
                        .await
                        .unwrap();
                    Ok(json!({"secret":"tool result"}))
                }) as futures_util::future::BoxFuture<'static, Result<Value, Error>>
            })
        };
        let declared = define_tool(ToolDefinition {
            name: "held".into(),
            description: "Held activity probe".into(),
            parameters: json!({"type":"object"}),
            parse: None,
            execute,
            to_model: None,
            sources: vec!["documents".into()],
            replay: Replay::Unsafe,
        })
        .unwrap();
        let declaration: Channel = define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Main".into(),
            tools: Some(vec!["held".into()]),
            ..Default::default()
        })
        .unwrap()
        .into();
        let script = Script::new(vec![(
            "",
            vec![
                step(tool("held", json!({"secret":"arguments"}))),
                step(text()),
            ],
        )]);
        let owner = server_with_tools(
            directory.path(),
            declaration.clone(),
            &script,
            allow(),
            vec![declared.clone()],
        );
        let identity = id();
        let session = open(&owner, "chat", &identity).await;
        *target.lock().unwrap() = Arc::downgrade(&session);
        let submission = session.submit("r1", "go").unwrap();
        entered(&gate).await;
        let before = bytes(directory.path(), "chat", &session);
        let live = activity(&session);
        assert_eq!(rows(&live)[0]["status"], "working");
        assert_eq!(rows(&live)[0]["activity"], "tool");
        assert_eq!(rows(&live)[0]["modelCalls"], 1);
        assert_eq!(rows(&live)[0]["toolCalls"], 1);
        assert_eq!(requests(&live)[0]["status"], "completed");
        assert_eq!(bytes(directory.path(), "chat", &session), before);
        private_free(&live);
        if mode == "close" {
            owner.close().await;
            error(&session, ActivityQuery::default(), "session-closed", 503);
            let never = Script::new(vec![]);
            let cold = server_with_tools(
                directory.path(),
                declaration,
                &never,
                allow(),
                vec![declared],
            );
            let restored = open(&cold, "chat", &identity).await;
            let before = bytes(directory.path(), "chat", &restored);
            let snapshot = activity(&restored);
            assert_eq!(rows(&snapshot)[0]["status"], "blocked");
            assert_eq!(rows(&snapshot)[0]["activity"], "waiting");
            assert_eq!(rows(&snapshot)[0]["toolCalls"], 1);
            assert_eq!(bytes(directory.path(), "chat", &restored), before);
            assert_eq!(never.calls.load(Ordering::SeqCst), 0);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            cold.close().await;
        } else {
            let expected = if mode == "cancel" {
                session.cancel(CancelOptions::default()).await.unwrap();
                "cancelled"
            } else {
                gate.release.notify_one();
                "completed"
            };
            assert_eq!(
                tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
                expected
            );
            let settled = activity(&session);
            assert_eq!(rows(&settled)[0]["status"], expected);
            assert_eq!(rows(&settled)[0]["activity"], "idle");
            assert_eq!(rows(&settled)[0]["toolCalls"], 1);
            owner.close().await;
        }
    }
}

#[tokio::test]
async fn held_child_model_and_real_coordinator_wait_are_separate_activities() {
    let _serial = SERIAL.lock().await;
    for close in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let gate = Arc::new(Gate::default());
        let script = Script::new(vec![
            (
                "Left",
                vec![
                    step(tool(
                        "conversation_create",
                        json!({"key":"child","target":"worker","material":"find"}),
                    )),
                    step(tool("conversation_observe", json!({"wait":true}))),
                    step(end()),
                ],
            ),
            ("Child", vec![held(end(), &gate)]),
        ]);
        let advance: Advance = Arc::new(|state, ctx: WorkflowContext| {
            Box::pin(async move {
                if state["saved"]
                    .as_object()
                    .is_some_and(|saved| !saved.is_empty())
                {
                    return ctx.finish(json!({"ok":true}));
                }
                let found = ctx.investigate("scan", "left", Some("find")).await?;
                ctx.save(json!({"scan":found}))
            })
        });
        let declaration = flow(advance);
        let owner = server(directory.path(), declaration.clone(), &script, allow());
        let identity = id();
        let session = open(&owner, "flow", &identity).await;
        session.submit("r1", "go").unwrap();
        entered(&gate).await;
        let live = tokio::time::timeout(WAIT, async {
            loop {
                let snapshot = activity(&session);
                if rows(&snapshot).iter().any(|row| {
                    row["generation"] == 0 && row["toolCalls"] == 2 && row["activity"] == "waiting"
                }) {
                    break snapshot;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let root = rows(&live)
            .iter()
            .find(|row| row["generation"] == 0)
            .unwrap();
        let child = rows(&live)
            .iter()
            .find(|row| row["generation"] == 1)
            .unwrap();
        assert_eq!(root["status"], "working");
        assert_eq!(root["activity"], "waiting");
        assert_eq!(root["modelCalls"], 2);
        assert_eq!(root["toolCalls"], 2);
        assert_eq!(child["status"], "working");
        assert_eq!(child["activity"], "model");
        assert_eq!(child["modelCalls"], 1);
        assert_eq!(child["parentConversationId"], root["conversationId"]);
        if close {
            owner.close().await;
            let never = Script::new(vec![]);
            let cold = server(directory.path(), declaration, &never, allow());
            let restored = open(&cold, "flow", &identity).await;
            let before = bytes(directory.path(), "flow", &restored);
            let snapshot = activity(&restored);
            assert_eq!(rows(&snapshot).len(), 2);
            for row in rows(&snapshot) {
                assert_eq!(row["status"], "blocked");
                assert_eq!(row["activity"], "waiting");
            }
            assert_eq!(never.calls.load(Ordering::SeqCst), 0);
            assert_eq!(bytes(directory.path(), "flow", &restored), before);
            cold.close().await;
        } else {
            session.cancel(CancelOptions::default()).await.unwrap();
            for row in rows(&activity(&session)) {
                // The original workflow stop writer closes the root as failed
                // and cascades child cancellation. Activity preserves each turn's
                // committed terminal instead of rewriting it from input status.
                let expected = if row["generation"] == 0 {
                    "failed"
                } else {
                    "cancelled"
                };
                assert_eq!(row["status"], expected);
                assert_eq!(row["activity"], "idle");
            }
            owner.close().await;
        }
    }
}

#[tokio::test]
async fn loop_only_shows_the_active_or_most_recent_admitted_round() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(1_767_261_600_000));
    type Wake = Box<dyn FnOnce() + Send>;
    let wakes = Arc::new(Mutex::new(Vec::<Wake>::new()));
    let timer_now = Arc::clone(&now);
    let timers = Arc::clone(&wakes);
    use_clock(Arc::new(Clock::new(
        move || timer_now.load(Ordering::SeqCst),
        move |_, wake| {
            timers.lock().unwrap().push(wake);
            Box::new(|| {})
        },
    )));
    struct RestoreClock;
    impl Drop for RestoreClock {
        fn drop(&mut self) {
            use_clock(Arc::new(Clock::system()));
        }
    }
    let _restore = RestoreClock;
    let gate = Arc::new(Gate::default());
    let script = Script::new(vec![("", vec![step(end()), held(end(), &gate)])]);
    let advance: Advance = Arc::new(|state, ctx: WorkflowContext| {
        Box::pin(async move {
            if state["saved"]
                .as_object()
                .is_some_and(|saved| !saved.is_empty())
            {
                return ctx.finish(json!({"ok":true}));
            }
            let found = ctx.investigate("scan", "probe", Some("find")).await?;
            ctx.save(json!({"scan":found}))
        })
    });
    let channel = define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 60_000,
        configurations: vec![config("probe", "Root")],
        progress: None,
        initial: Arc::new(|content| Ok(json!(content))),
        advance,
        read_output: None,
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        delegation: None,
    })
    .unwrap()
    .into();
    let owner = server(directory.path(), channel, &script, allow());
    let session = open(&owner, "tick", &id()).await;
    completed(&session, "r1").await;
    let first = activity(&session);
    assert_eq!(rows(&first).len(), 1);
    now.fetch_add(60_000, Ordering::SeqCst);
    let wake = wakes.lock().unwrap().pop().expect("loop timer");
    wake();
    entered(&gate).await;
    let active = activity(&session);
    assert_eq!(rows(&active).len(), 1);
    assert_eq!(requests(&active).len(), 1);
    assert_ne!(
        rows(&active)[0]["investigationRef"],
        rows(&first)[0]["investigationRef"]
    );
    assert_eq!(rows(&active)[0]["status"], "working");
    assert_eq!(rows(&active)[0]["activity"], "model");
    assert_eq!(requests(&active)[0]["status"], "running");
    let next = format!("loop-{}", now.load(Ordering::SeqCst));
    let submission = session.submit(&next, "ignored").unwrap();
    gate.release.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    let recent = activity(&session);
    assert_eq!(rows(&recent).len(), 1);
    assert_eq!(
        rows(&recent)[0]["conversationId"],
        rows(&active)[0]["conversationId"]
    );
    assert_eq!(rows(&recent)[0]["activity"], "idle");
    assert_eq!(
        session.usage(UsageQuery::default()).unwrap()["totals"]["attempts"],
        2
    );
    owner.close().await;
}
