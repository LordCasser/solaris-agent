//! S3 interrupt-and-send freezes its branch while preserving one admission/stop batch.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex, Weak, mpsc};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, CancelOptions, Channel, Decision, Error, GenerationChannel,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, QueueChoice, ServerOptions, Session,
    Submission, WorkflowChannel, WorkflowConfiguration, define_generation_channel,
    define_interactive_channel, define_loop_channel, define_workflow_channel,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(5);

struct Script {
    responses: Mutex<VecDeque<Option<Value>>>,
    started: Notify,
    calls: AtomicUsize,
}

impl Script {
    fn new(responses: Vec<Option<Value>>) -> Arc<Self> {
        Arc::new(Self {
            responses: Mutex::new(responses.into()),
            started: Notify::new(),
            calls: AtomicUsize::new(0),
        })
    }

    async fn wait_started(&self) {
        tokio::time::timeout(WAIT, self.started.notified())
            .await
            .expect("pending model did not start");
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let response = self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .expect("script exhausted");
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

fn chat() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat".into(),
        max_queued_inputs: Some(1),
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

async fn idle(session: &Arc<Session>) {
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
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

#[derive(Default)]
struct Policy {
    read: AtomicUsize,
    cancel: AtomicUsize,
    reads: AtomicUsize,
    cancels: AtomicUsize,
    reenter_read: AtomicBool,
    reenter_cancel: AtomicBool,
    session: Mutex<Weak<Session>>,
    admitted: Mutex<Option<Arc<Submission>>>,
}

fn decision(value: usize) -> Decision {
    match value {
        1 => Decision::Deny,
        2 => Decision::Unknown,
        _ => Decision::Allow,
    }
}

impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = Arc::clone(self);
        Arc::new(move |access| {
            if access["action"] == "cancel" {
                policy.cancels.fetch_add(1, Ordering::SeqCst);
                if policy.reenter_cancel.swap(false, Ordering::SeqCst) {
                    let session = policy.session.lock().unwrap().upgrade().unwrap();
                    *policy.admitted.lock().unwrap() =
                        Some(session.submit("raced", "host accepted").unwrap());
                }
                return decision(policy.cancel.load(Ordering::SeqCst));
            }
            if access["action"] == "read" {
                policy.reads.fetch_add(1, Ordering::SeqCst);
                if policy.reenter_read.swap(false, Ordering::SeqCst) {
                    policy
                        .session
                        .lock()
                        .unwrap()
                        .upgrade()
                        .unwrap()
                        .view()
                        .unwrap();
                }
                return decision(policy.read.load(Ordering::SeqCst));
            }
            Decision::Allow
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_id_requires_cancel_and_read_without_validating_new_parameters_or_stopping_b() {
    let directory = tempfile::tempdir().unwrap();
    let policy = Arc::new(Policy::default());
    let script = Script::new(vec![answer("A answer"), None]);
    let owner = server(
        directory.path(),
        vec![chat()],
        Arc::clone(&script),
        policy.authorize(),
    );
    let session = open(&owner, "chat").await;
    *policy.session.lock().unwrap() = Arc::downgrade(&session);
    // Idle interrupt is pure admission, with no stop record.
    let original = session
        .interrupt_and_send("a1", "A question", CancelOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(settled(&original).await["output"], "A answer");
    idle(&session).await;
    let (branch_a, branch_b) = fork(&session);
    let b = session
        .submit_on_branch("b1", "B question", &branch_b)
        .unwrap();
    script.wait_started().await;
    let before = rows(directory.path(), "chat", &session);
    let calls = script.calls.load(Ordering::SeqCst);
    for branch in ["", "unknown-branch", &branch_a, &branch_b] {
        let reads = policy.reads.load(Ordering::SeqCst);
        let cancels = policy.cancels.load(Ordering::SeqCst);
        let replay = session
            .interrupt_and_send(
                "a1",
                "",
                CancelOptions {
                    branch_id: Some(branch),
                    ..Default::default()
                },
                Some("unknown-turn"),
            )
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&original, &replay));
        assert_eq!(policy.reads.load(Ordering::SeqCst), reads + 1);
        assert_eq!(policy.cancels.load(Ordering::SeqCst), cancels + 1);
    }
    for (value, expected) in [(1, "forbidden"), (2, "authorization-unavailable")] {
        policy.read.store(value, Ordering::SeqCst);
        assert_eq!(
            session
                .interrupt_and_send(
                    "a1",
                    "",
                    CancelOptions {
                        branch_id: Some(""),
                        ..Default::default()
                    },
                    Some("unknown-turn")
                )
                .await
                .err()
                .unwrap()
                .code,
            expected
        );
        assert_eq!(rows(directory.path(), "chat", &session), before);
    }
    policy.read.store(0, Ordering::SeqCst);
    for (value, expected) in [(1, "forbidden"), (2, "authorization-unavailable")] {
        policy.cancel.store(value, Ordering::SeqCst);
        let reads = policy.reads.load(Ordering::SeqCst);
        assert_eq!(
            session
                .interrupt_and_send(
                    "a1",
                    "",
                    CancelOptions {
                        branch_id: Some(""),
                        ..Default::default()
                    },
                    None
                )
                .await
                .err()
                .unwrap()
                .code,
            expected
        );
        assert_eq!(policy.reads.load(Ordering::SeqCst), reads);
    }
    policy.cancel.store(0, Ordering::SeqCst);
    policy.reenter_read.store(true, Ordering::SeqCst);
    let (done_send, done_receive) = mpsc::sync_channel(1);
    let probing = {
        let session = Arc::clone(&session);
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            let result = runtime.block_on(session.interrupt_and_send(
                "a1",
                "",
                CancelOptions {
                    branch_id: Some(""),
                    ..Default::default()
                },
                Some("unknown-turn"),
            ));
            let _ = done_send.send(result);
        })
    };
    let replay = done_receive
        .recv_timeout(WAIT)
        .expect("read callback held SessionState lock")
        .unwrap();
    probing.join().unwrap();
    assert!(Arc::ptr_eq(&original, &replay));
    assert_eq!(rows(directory.path(), "chat", &session), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls);
    let current = records(&before);
    let turn_b = current["input:b1"]["turnId"].as_str().unwrap();
    assert_eq!(current[&format!("turn:{turn_b}")]["status"], "running");
    assert!(!current.contains_key("stop"));

    // A cancel callback may admit this exact new ID: the outer call must recheck it.
    policy.reenter_cancel.store(true, Ordering::SeqCst);
    let raced = session
        .interrupt_and_send("raced", "", CancelOptions::default(), Some("bad-turn"))
        .await
        .unwrap();
    assert!(Arc::ptr_eq(
        &raced,
        policy.admitted.lock().unwrap().as_ref().unwrap()
    ));
    let after = rows(directory.path(), "chat", &session);
    assert_eq!(after.len(), before.len() + 1);
    assert!(!records(&after).contains_key("stop"));
    assert_eq!(records(&after)["input:raced"]["content"], "host accepted");
    assert_eq!(
        session.cancel(CancelOptions::default()).await.unwrap()["status"],
        "cancelled"
    );
    assert_eq!(settled(&b).await["status"], "cancelled");
    assert_eq!(settled(&raced).await["status"], "discarded");
    idle(&session).await;
    let id = session.session_id().to_owned();
    owner.close().await;

    let cold_script = Script::new(vec![]);
    let owner = server(
        directory.path(),
        vec![chat()],
        Arc::clone(&cold_script),
        policy.authorize(),
    );
    let cold = owner
        .create_session(
            "chat",
            &id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    *policy.session.lock().unwrap() = Arc::downgrade(&cold);
    let original = cold.submit("a1", "").unwrap();
    let unchanged = rows(directory.path(), "chat", &cold);
    let replay = cold
        .interrupt_and_send(
            "a1",
            "",
            CancelOptions {
                branch_id: Some(""),
                ..Default::default()
            },
            Some("bad-turn"),
        )
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&original, &replay));
    assert_eq!(settled(&replay).await["output"], "A answer");
    assert_eq!(rows(directory.path(), "chat", &cold), unchanged);
    assert_eq!(cold_script.calls.load(Ordering::SeqCst), 0);
    owner.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn authorization_switch_cannot_retarget_an_interrupt_and_idle_paths_keep_admission_rules() {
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
                session_slot
                    .lock()
                    .unwrap()
                    .upgrade()
                    .unwrap()
                    .view()
                    .unwrap();
                ready_send.send(std::thread::current().id()).unwrap();
                rendezvous.wait();
                release_receive.lock().unwrap().recv_timeout(WAIT).unwrap();
            }
            Decision::Allow
        })
    };
    let initial_calls = Arc::new(AtomicUsize::new(0));
    let configurations = vec![WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe".into(),
        ..Default::default()
    }];
    let flow = define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: configurations.clone(),
        progress: None,
        initial: {
            let calls = Arc::clone(&initial_calls);
            Arc::new(move |content| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(json!({"body": content}))
            })
        },
        advance: Arc::new(|_, context| {
            Box::pin(async move {
                context.finish(json!({"done": true}))?;
                Ok(())
            })
        }),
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
        configurations,
        progress: None,
        initial: Arc::new(|content| Ok(json!({"body": content}))),
        advance: Arc::new(|_, context| {
            Box::pin(async move {
                context.finish(json!({"done": true}))?;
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
    let script = Script::new(vec![answer("A1"), answer("A2"), None, answer("generation")]);
    let owner = server(
        directory.path(),
        vec![chat(), flow.into(), generation.into(), loop_channel.into()],
        Arc::clone(&script),
        authorize,
    );
    let session = open(&owner, "chat").await;
    *session_slot.lock().unwrap() = Arc::downgrade(&session);
    let a1 = session
        .interrupt_and_send("a1", "first", CancelOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(settled(&a1).await["output"], "A1");
    idle(&session).await;
    let prior = records(&rows(directory.path(), "chat", &session));
    let turn_a = prior["input:a1"]["turnId"].as_str().unwrap();
    let a2 = session
        .interrupt_and_send("a2", "second", CancelOptions::default(), Some(turn_a))
        .await
        .unwrap();
    assert!(!Arc::ptr_eq(&a1, &a2));
    assert_eq!(settled(&a2).await["output"], "A2");
    idle(&session).await;
    assert!(!records(&rows(directory.path(), "chat", &session)).contains_key("stop"));

    armed.store(true, Ordering::SeqCst);
    let (done_send, done_receive) = mpsc::sync_channel(1);
    let pending = {
        let session = Arc::clone(&session);
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            let result = runtime.block_on(session.interrupt_and_send(
                "late",
                "captured A",
                CancelOptions::default(),
                None,
            ));
            let _ = done_send.send(result);
        })
    };
    // The timed signal follows reentrant view and immediately precedes Barrier::wait.
    assert_ne!(
        ready_receive.recv_timeout(WAIT).unwrap(),
        std::thread::current().id()
    );
    rendezvous.wait();
    let (branch_a, branch_b) = fork(&session);
    let b = session
        .submit_on_branch("b1", "B question", &branch_b)
        .unwrap();
    script.wait_started().await;
    let before = rows(directory.path(), "chat", &session);
    release_send.send(()).unwrap();
    assert_eq!(
        done_receive.recv_timeout(WAIT).unwrap().err().unwrap().code,
        "stale-branch"
    );
    pending.join().unwrap();
    assert_eq!(rows(directory.path(), "chat", &session), before);
    assert!(!records(&before).contains_key("input:late"));
    for (branch, turn, expected) in [
        (Some(branch_b.as_str()), Some(turn_a), "nothing-to-cancel"),
        (None, Some("unknown-turn"), "nothing-to-cancel"),
        (Some(branch_a.as_str()), Some(turn_a), "stale-branch"),
        (Some(""), None, "invalid-branch-id"),
    ] {
        assert_eq!(
            session
                .interrupt_and_send(
                    "rejected",
                    "new",
                    CancelOptions {
                        branch_id: branch,
                        ..Default::default()
                    },
                    turn
                )
                .await
                .err()
                .unwrap()
                .code,
            expected
        );
    }
    assert_eq!(rows(directory.path(), "chat", &session), before);
    let current = records(&before);
    let turn_b = current["input:b1"]["turnId"].as_str().unwrap();
    assert_eq!(current[&format!("turn:{turn_b}")]["status"], "running");
    assert!(!current.contains_key("stop"));
    session.cancel(CancelOptions::default()).await.unwrap();
    assert_eq!(settled(&b).await["status"], "cancelled");
    idle(&session).await;

    let flow = open(&owner, "flow").await;
    let first = flow
        .interrupt_and_send("first", "initial", CancelOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(settled(&first).await["status"], "completed");
    idle(&flow).await;
    assert_eq!(
        flow.interrupt_and_send("second", "new", CancelOptions::default(), None)
            .await
            .err()
            .unwrap()
            .code,
        "input-limit"
    );
    let (_, branch) = fork(&flow);
    let before = rows(directory.path(), "flow", &flow);
    assert_eq!(
        flow.interrupt_and_send(
            "new-body",
            "must not continue",
            CancelOptions {
                branch_id: Some(&branch),
                ..Default::default()
            },
            None
        )
        .await
        .err()
        .unwrap()
        .code,
        "invalid-input"
    );
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    assert_eq!(rows(directory.path(), "flow", &flow), before);

    for channel in ["gen", "loop"] {
        let session = open(&owner, channel).await;
        let before = rows(directory.path(), channel, &session);
        assert_eq!(
            session
                .interrupt_and_send(
                    "first",
                    "work",
                    CancelOptions {
                        branch_id: Some("branch"),
                        ..Default::default()
                    },
                    None
                )
                .await
                .err()
                .unwrap()
                .code,
            "unsupported-capability"
        );
        assert_eq!(rows(directory.path(), channel, &session), before);
        let first = session
            .interrupt_and_send(
                "first",
                "work",
                CancelOptions::default(),
                Some("ignored-noninteractive-turn"),
            )
            .await
            .unwrap();
        assert_eq!(settled(&first).await["status"], "completed");
        let before = rows(directory.path(), channel, &session);
        let replay = session
            .interrupt_and_send(
                "first",
                "",
                CancelOptions {
                    branch_id: Some(""),
                    ..Default::default()
                },
                Some("bad-turn"),
            )
            .await
            .unwrap();
        assert!(Arc::ptr_eq(&first, &replay));
        assert_eq!(
            session
                .interrupt_and_send("second", "work", CancelOptions::default(), None)
                .await
                .err()
                .unwrap()
                .code,
            "input-limit"
        );
        assert_eq!(rows(directory.path(), channel, &session), before);
        assert!(!records(&before).contains_key("stop"));
        if channel == "loop" {
            session.cancel(CancelOptions::default()).await.unwrap();
        }
    }
    owner.close().await;
}

#[tokio::test]
async fn interrupt_admits_on_the_captured_branch_and_stops_in_one_batch() {
    for queue in [QueueChoice::Discard, QueueChoice::Preserve] {
        let directory = tempfile::tempdir().unwrap();
        let script = Script::new(match queue {
            QueueChoice::Discard => vec![None, answer("new answer")],
            QueueChoice::Preserve => vec![None, answer("queued answer"), answer("new answer")],
        });
        let mut channel = chat();
        if queue == QueueChoice::Preserve {
            let Channel::Interactive(ref mut chat) = channel else {
                unreachable!()
            };
            chat.max_queued_inputs = Some(2);
        }
        let owner = server(
            directory.path(),
            vec![channel],
            Arc::clone(&script),
            Arc::new(|_| Decision::Allow),
        );
        let session = open(&owner, "chat").await;
        let original = session.submit("a1", "old work").unwrap();
        script.wait_started().await;
        let queued = session.submit("q1", "queued work").unwrap();
        let before = rows(directory.path(), "chat", &session);
        let prior = records(&before);
        let branch_a = prior["current"]["branchId"].as_str().unwrap();
        let turn_a = prior["input:a1"]["turnId"].as_str().unwrap();
        let next = tokio::time::timeout(
            WAIT,
            session.interrupt_and_send(
                "x",
                "new work",
                CancelOptions {
                    branch_id: Some(branch_a),
                    queue: Some(queue),
                    ..Default::default()
                },
                Some(turn_a),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(settled(&original).await["status"], "cancelled");
        assert_eq!(
            settled(&queued).await["status"],
            match queue {
                QueueChoice::Discard => "discarded",
                QueueChoice::Preserve => "completed",
            }
        );
        assert_eq!(
            settled(&next).await,
            json!({"status": "completed", "output": "new answer"})
        );
        idle(&session).await;

        let after = rows(directory.path(), "chat", &session);
        let stops: Vec<_> = after
            .iter()
            .filter(|row| {
                row["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|change| change["id"] == "stop")
            })
            .cloned()
            .collect();
        assert_eq!(stops.len(), 1);
        let batch = records(&stops);
        assert_eq!(batch["input:x"]["status"], "queued");
        assert_eq!(batch["input:x"]["branchId"], branch_a);
        assert_eq!(batch["stop"]["requestId"], "a1");
        assert_eq!(batch[&format!("turn:{turn_a}")]["status"], "cancelled");
        match queue {
            QueueChoice::Discard => assert_eq!(batch["input:q1"]["status"], "discarded"),
            QueueChoice::Preserve => {
                assert!(!batch.contains_key("input:q1"));
                assert_eq!(batch["stop"]["queue"], "preserve");
                let q = after
                    .iter()
                    .find(|row| {
                        row["changes"].as_array().unwrap().iter().any(|change| {
                            change["id"] == "input:q1" && change["value"]["status"] == "accepted"
                        })
                    })
                    .unwrap();
                let x = after
                    .iter()
                    .find(|row| {
                        row["changes"].as_array().unwrap().iter().any(|change| {
                            change["id"] == "input:x" && change["value"]["status"] == "accepted"
                        })
                    })
                    .unwrap();
                assert!(q["seq"].as_u64().unwrap() < x["seq"].as_u64().unwrap());
            }
        }
        assert!(after.iter().flat_map(|row| row["changes"].as_array().unwrap()).all(|change|
            change["id"] != "input:x" || change["value"]["status"] != "discarded"));
        assert_eq!(records(&after)["input:x"]["branchId"], branch_a);
        owner.close().await;
    }
}
