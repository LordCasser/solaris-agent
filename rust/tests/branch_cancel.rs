//! S3 cancellation binds the branch before host authorization and at final commit.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, Weak, mpsc};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Decision, Delegation, Error,
    GenerationChannel, InteractiveChannel, LoopChannel, ModelStream, Protocol, ServerOptions,
    Session, Submission, WorkflowChannel, WorkflowConfiguration, define_delegation,
    define_generation_channel, define_interactive_channel, define_loop_channel,
    define_workflow_channel,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(5);

struct Script {
    responses: Mutex<VecDeque<Option<Value>>>,
    started: Notify,
}

impl Script {
    fn new(responses: Vec<Option<Value>>) -> Arc<Self> {
        Arc::new(Self {
            responses: Mutex::new(responses.into()),
            started: Notify::new(),
        })
    }

    async fn wait_started(&self) {
        tokio::time::timeout(WAIT, self.started.notified())
            .await
            .unwrap();
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let child = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap_or_default()
            .contains("Probe child");
        let response = if child {
            tool_result("end", json!({"answer": "child result"}))
        } else {
            self.responses
                .lock()
                .unwrap()
                .pop_front()
                .expect("script exhausted")
        };
        if let Some(response) = response {
            return Ok(Box::pin(futures_util::stream::once(
                async move { Ok(response) },
            )));
        }
        self.started.notify_one();
        Ok(Box::pin(futures_util::stream::pending()))
    }
}

fn answer(text: &str) -> Option<Value> {
    Some(json!({"type": "result", "text": text, "stop": "stop"}))
}

fn tool_result(name: &str, arguments: Value) -> Option<Value> {
    Some(
        json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
            {"id": "provider-call", "name": name, "arguments": arguments.to_string()}
        ]}),
    )
}

fn chat() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn server(
    path: &Path,
    channels: Vec<Channel>,
    script: Arc<Script>,
    authorize: Authorize,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(), channels, mcp_sources: Vec::new(), registered_tools: vec![],
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]})],
        authorize, resolve_credential: Arc::new(|_, _| Ok("secret".into())), protocol: Some(script),
    }).unwrap()
}

async fn open(owner: &AgentServer, channel: &str) -> Arc<Session> {
    owner
        .create_session(
            channel,
            &uuid::Uuid::new_v4().to_string(),
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap()
}

async fn settled(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}

fn rows(path: &Path, channel: &str, session: &Session) -> Vec<Value> {
    std::fs::read_to_string(
        path.join(channel)
            .join(format!("{}.jsonl", session.session_id())),
    )
    .unwrap()
    .lines()
    .map(|line| serde_json::from_str(line).unwrap())
    .collect()
}

fn records(rows: &[Value]) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for change in rows
        .iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
    {
        records.insert(
            change["id"].as_str().unwrap().to_owned(),
            change["value"].clone(),
        );
    }
    records
}

fn fork(session: &Session) -> (String, String) {
    let page = session.safe_points(None, None, None).unwrap();
    let branch_a = page["branch"]["branchId"].as_str().unwrap().to_owned();
    let point = page["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap();
    let receipt = session
        .rewind(
            "fork-b",
            point,
            &branch_a,
            page["branch"]["head"].as_str().unwrap(),
        )
        .unwrap();
    (
        branch_a,
        receipt["branch"]["branchId"].as_str().unwrap().to_owned(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancellation_keeps_its_branch_while_authorization_allows_a_concurrent_switch() {
    let directory = tempfile::tempdir().unwrap();
    let armed = Arc::new(AtomicBool::new(false));
    let session_slot = Arc::new(Mutex::new(Weak::<Session>::new()));
    let rendezvous = Arc::new(Barrier::new(2));
    let (ready_send, ready_receive) = mpsc::sync_channel(1);
    let (release_send, release_receive) = mpsc::sync_channel(1);
    let authorize: Authorize = {
        let armed = Arc::clone(&armed);
        let session_slot = Arc::clone(&session_slot);
        let rendezvous = Arc::clone(&rendezvous);
        let release_receive = Mutex::new(release_receive);
        Arc::new(move |access| {
            if access["action"] == "cancel" && armed.swap(false, Ordering::SeqCst) {
                let session = session_slot.lock().unwrap().upgrade().unwrap();
                session.view().unwrap(); // Reentrant read must finish before the ready signal.
                ready_send.send(std::thread::current().id()).unwrap();
                rendezvous.wait();
                release_receive.lock().unwrap().recv_timeout(WAIT).unwrap();
            }
            Decision::Allow
        })
    };
    let script = Script::new(vec![None, None]);
    let owner = server(
        directory.path(),
        vec![chat()],
        Arc::clone(&script),
        authorize,
    );
    let session = open(&owner, "chat").await;
    *session_slot.lock().unwrap() = Arc::downgrade(&session);
    let a = session.submit("a1", "A question").unwrap();
    script.wait_started().await;
    let before = rows(directory.path(), "chat", &session);
    let branch_a = records(&before)["current"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let turn_a = records(&before)["input:a1"]["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(
        session
            .cancel(CancelOptions {
                branch_id: Some("wrong-branch"),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        "stale-branch"
    );
    assert_eq!(
        session
            .cancel(CancelOptions {
                branch_id: Some(""),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        "invalid-branch-id"
    );
    assert_eq!(rows(directory.path(), "chat", &session), before);
    assert_eq!(
        session
            .cancel_turn(
                &turn_a,
                CancelOptions {
                    branch_id: Some(&branch_a),
                    ..Default::default()
                }
            )
            .await
            .unwrap()["status"],
        "cancelled"
    );
    assert_eq!(settled(&a).await["status"], "cancelled");
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();

    armed.store(true, Ordering::SeqCst);
    let (done_send, done_receive) = mpsc::sync_channel(1);
    let pending = {
        let session = Arc::clone(&session);
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            let result = runtime.block_on(session.cancel(CancelOptions::default()));
            done_send.send(result).unwrap();
        })
    };
    // The timed ready receive proves the callback reached the immediately following Barrier.
    assert_ne!(
        ready_receive.recv_timeout(WAIT).unwrap(),
        std::thread::current().id()
    );
    rendezvous.wait();
    let (_, branch_b) = fork(&session);
    let b = session
        .submit_on_branch("b1", "B question", &branch_b)
        .unwrap();
    script.wait_started().await;
    let unchanged = rows(directory.path(), "chat", &session);
    release_send.send(()).unwrap();
    assert_eq!(
        done_receive.recv_timeout(WAIT).unwrap().unwrap_err().code,
        "stale-branch"
    );
    pending.join().unwrap();
    assert_eq!(rows(directory.path(), "chat", &session), unchanged);
    let current = records(&unchanged);
    let turn_b = current["input:b1"]["turnId"].as_str().unwrap();
    assert_eq!(current[&format!("turn:{turn_b}")]["status"], "running");
    assert_eq!(current["stop"]["requestId"], "a1");
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap()["status"],
        "cancelled"
    );
    assert_eq!(settled(&b).await["status"], "cancelled");
    owner.close().await;
}

#[tokio::test]
async fn exact_terminal_turn_on_frozen_branch_returns_only_its_original_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let mut channel = chat();
    let Channel::Interactive(ref mut interactive) = channel else {
        unreachable!()
    };
    interactive.delegation = Some(define_delegation(Delegation {
        max_generation: 1, max_children: 1,
        targets: vec![WorkflowConfiguration {
            name: "probe".into(), model: "prov/text".into(), instructions: "Probe child".into(),
            end: Some(json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]})),
            ..Default::default()
        }],
    }).unwrap());
    let authority = Arc::new(AtomicUsize::new(0));
    let authorize: Authorize = {
        let authority = Arc::clone(&authority);
        Arc::new(move |access| {
            if access["action"] != "cancel" {
                return Decision::Allow;
            }
            match authority.load(Ordering::SeqCst) {
                1 => Decision::Deny,
                2 => Decision::Unknown,
                _ => Decision::Allow,
            }
        })
    };
    let owner = server(
        directory.path(),
        vec![channel],
        Script::new(vec![
            tool_result(
                "conversation_create",
                json!({"key": "child", "target": "probe", "material": "find it"}),
            ),
            answer("A answer"),
        ]),
        authorize,
    );
    let session = open(&owner, "chat").await;
    let original = session.submit("a1", "question").unwrap();
    let receipt = settled(&original).await;
    assert_eq!(
        receipt,
        json!({"status": "completed", "output": "A answer"})
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let before = records(&rows(directory.path(), "chat", &session));
    let turn_a = before["input:a1"]["turnId"].as_str().unwrap();
    let child_turn = before
        .iter()
        .find(|(id, record)| {
            id.starts_with("turn:") && record["turnId"] != turn_a && record["requestId"] == "a1"
        })
        .unwrap()
        .1["turnId"]
        .as_str()
        .unwrap();
    assert_eq!(before[&format!("turn:{child_turn}")]["status"], "completed");
    let (branch_a, branch_b) = fork(&session);
    let unchanged = rows(directory.path(), "chat", &session);

    assert_eq!(
        session
            .cancel_turn(
                turn_a,
                CancelOptions {
                    branch_id: Some(&branch_a),
                    ..Default::default()
                }
            )
            .await
            .unwrap(),
        receipt
    );
    assert_eq!(
        session
            .cancel_turn(
                turn_a,
                CancelOptions {
                    branch_id: Some(&branch_b),
                    ..Default::default()
                }
            )
            .await
            .unwrap_err()
            .code,
        "nothing-to-cancel"
    );
    assert_eq!(
        session
            .cancel_turn(turn_a, CancelOptions::default())
            .await
            .unwrap_err()
            .code,
        "nothing-to-cancel"
    );
    assert_eq!(
        session
            .cancel(CancelOptions::default())
            .await
            .unwrap_err()
            .code,
        "nothing-to-cancel"
    );
    assert_eq!(
        session
            .cancel(CancelOptions {
                branch_id: Some(&branch_a),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        "stale-branch"
    );
    for turn in [child_turn, "unknown-turn"] {
        assert_eq!(
            session
                .cancel_turn(
                    turn,
                    CancelOptions {
                        branch_id: Some(&branch_a),
                        ..Default::default()
                    }
                )
                .await
                .unwrap_err()
                .code,
            "nothing-to-cancel"
        );
    }
    for (decision, code) in [(1, "forbidden"), (2, "authorization-unavailable")] {
        authority.store(decision, Ordering::SeqCst);
        assert_eq!(
            session
                .cancel_turn(
                    turn_a,
                    CancelOptions {
                        branch_id: Some(&branch_a),
                        ..Default::default()
                    }
                )
                .await
                .unwrap_err()
                .code,
            code
        );
    }
    authority.store(0, Ordering::SeqCst);
    assert_eq!(rows(directory.path(), "chat", &session), unchanged);
    owner.close().await;
}

#[tokio::test]
async fn workflow_cancellation_uses_own_inputs_and_nonbranch_kinds_keep_default_stops() {
    let directory = tempfile::tempdir().unwrap();
    let advance: Advance = Arc::new(|workflow, context| {
        Box::pin(async move {
            if workflow.get("scope").is_some() {
                context
                    .request("pending", "probe", Some("B request"))
                    .await?;
            } else if workflow["saved"].as_object().unwrap().is_empty() {
                context.save(json!({"checkpoint": "A"}))?;
            } else {
                context.finish(json!({"done": "A"}))?;
            }
            Ok(())
        })
    });
    let configuration = WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe".into(),
        ..Default::default()
    };
    let flow = define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![configuration.clone()],
        progress: None,
        initial: Arc::new(|content| Ok(json!({"body": content}))),
        advance,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        read_output: None,
        delegation: None,
        timeout_ms: None,
    })
    .unwrap();
    let generation = define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Generate".into(),
        ..Default::default()
    })
    .unwrap();
    let loop_channel = define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "loop".into(),
        version: "1".into(),
        interval_ms: 60_000,
        configurations: vec![configuration],
        progress: None,
        initial: Arc::new(|content| Ok(json!({"body": content}))),
        advance: Arc::new(|_, context| {
            Box::pin(async move {
                context.request("pending", "probe", None).await?;
                Ok(())
            })
        }),
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        read_output: None,
        delegation: None,
    })
    .unwrap();
    let script = Script::new(vec![None, None, None]);
    let owner = server(
        directory.path(),
        vec![flow.into(), generation.into(), loop_channel.into()],
        Arc::clone(&script),
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner, "flow").await;
    let a = session.submit("a1", "initial").unwrap();
    let original = settled(&a).await;
    assert_eq!(original["status"], "completed");
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let (branch_a, branch_b) = fork(&session);
    let unchanged = rows(directory.path(), "flow", &session);
    assert_eq!(
        session
            .cancel(CancelOptions::default())
            .await
            .unwrap_err()
            .code,
        "nothing-to-cancel"
    );
    assert_eq!(
        session
            .cancel(CancelOptions {
                branch_id: Some(&branch_a),
                ..Default::default()
            })
            .await
            .unwrap_err()
            .code,
        "stale-branch"
    );
    assert_eq!(rows(directory.path(), "flow", &session), unchanged);
    let b = session.continue_workflow("b1", &branch_b).unwrap();
    script.wait_started().await;
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap()["status"],
        "cancelled"
    );
    assert_eq!(settled(&b).await["status"], "cancelled");
    assert_eq!(settled(&a).await, original);
    let committed = records(&rows(directory.path(), "flow", &session));
    assert_eq!(committed["stop"]["requestId"], "b1");
    assert_eq!(committed["input:a1"]["status"], "completed");
    assert_eq!(committed["input:b1"]["branchId"], branch_b);

    for channel in ["gen", "loop"] {
        let session = open(&owner, channel).await;
        let input = session.submit("r1", "work").unwrap();
        script.wait_started().await;
        let unchanged = rows(directory.path(), channel, &session);
        let explicit = CancelOptions {
            branch_id: Some("branch"),
            ..Default::default()
        };
        assert_eq!(
            session.cancel(explicit).await.unwrap_err().code,
            "unsupported-capability"
        );
        assert_eq!(
            session
                .cancel_turn("turn", explicit)
                .await
                .unwrap_err()
                .code,
            "unsupported-capability"
        );
        assert_eq!(rows(directory.path(), channel, &session), unchanged);
        assert_eq!(
            session.cancel(CancelOptions::default()).await.unwrap()["status"],
            "cancelled"
        );
        assert_eq!(settled(&input).await["status"], "cancelled");
        if channel == "loop" {
            assert!(
                records(&rows(directory.path(), channel, &session))["loop"]["stoppedAt"]
                    .is_string()
            );
            assert_eq!(session.view().unwrap()["loop"]["status"], "stopped");
        }
    }
    owner.close().await;
}
