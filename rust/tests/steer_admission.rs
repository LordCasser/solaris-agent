//! S5 durable steer admission only, through the public Session API.
//!
//! Held calls keep the claim/terminal boundary out of this module's acceptance.
//! Every durable fact comes from a real AgentServer and Journal; refusal uses
//! the existing 1 MiB journal limit, with no storage error injection.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak, mpsc};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Decision, Error, GenerationChannel,
    InteractiveChannel, LoopChannel, MessageQuery, ModelStream, Protocol, ServerOptions, Session,
    Submission, WorkflowChannel, WorkflowConfiguration, define_generation_channel,
    define_interactive_channel, define_loop_channel, define_workflow_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);
const ONE_MIB: usize = 1024 * 1024;

#[derive(Default)]
struct Hold {
    started: Notify,
    release: Notify,
    dropped: AtomicBool,
}

struct StreamGuard(Arc<Hold>);

impl Drop for StreamGuard {
    fn drop(&mut self) {
        self.0.dropped.store(true, Ordering::SeqCst);
    }
}

impl Hold {
    async fn started(&self) {
        tokio::time::timeout(WAIT, self.started.notified())
            .await
            .expect("held model did not start");
    }
}

struct Step {
    hold: Option<Arc<Hold>>,
    result: Value,
}

impl Step {
    fn answer(text: &str) -> Self {
        Self {
            hold: None,
            result: json!({"type": "result", "text": text, "stop": "stop"}),
        }
    }

    fn held(hold: &Arc<Hold>) -> Self {
        Self {
            hold: Some(Arc::clone(hold)),
            ..Self::answer("original answer")
        }
    }
}

#[derive(Default)]
struct Script {
    steps: Mutex<VecDeque<Step>>,
    requests: Mutex<Vec<Value>>,
}

impl Script {
    fn new(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            ..Self::default()
        })
    }

    fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model call");
        Ok(Box::pin(futures_util::stream::once(async move {
            if let Some(hold) = step.hold {
                let _guard = StreamGuard(Arc::clone(&hold));
                hold.started.notify_one();
                tokio::time::timeout(WAIT, hold.release.notified())
                    .await
                    .expect("held model was neither released nor closed");
            }
            Ok(step.result)
        })))
    }
}

#[derive(Default)]
struct Policy {
    read: AtomicUsize,
    execute: AtomicUsize,
    reads: AtomicUsize,
    reenter: AtomicBool,
    session: Mutex<Weak<Session>>,
    reentry: Mutex<Option<Value>>,
}

fn decision(value: usize) -> Decision {
    match value {
        0 => Decision::Allow,
        1 => Decision::Deny,
        2 => Decision::Unknown,
        _ => panic!("invalid test decision"),
    }
}

impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = Arc::clone(self);
        Arc::new(move |access| match access["action"].as_str() {
            Some("read") => {
                policy.reads.fetch_add(1, Ordering::SeqCst);
                if policy.reenter.swap(false, Ordering::SeqCst) {
                    let session = policy.session.lock().unwrap().upgrade().unwrap();
                    *policy.reentry.lock().unwrap() = Some(session.view().unwrap());
                }
                decision(policy.read.load(Ordering::SeqCst))
            }
            Some("execute") => decision(policy.execute.load(Ordering::SeqCst)),
            _ => Decision::Allow,
        })
    }
}

fn chat(capacity: Option<u64>) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "chat".into(),
        max_queued_inputs: capacity,
        timeout_ms: Some(60_000),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn server(
    path: &Path,
    channels: Vec<Channel>,
    script: &Arc<Script>,
    policy: &Arc<Policy>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(),
        channels,
        mcp_sources: Vec::new(), registered_tools: Vec::new(),
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]})],
        authorize: policy.authorize(),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::clone(script) as Arc<dyn Protocol>),
    })
    .unwrap()
}

async fn open(owner: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    tokio::time::timeout(
        WAIT,
        owner.create_session(
            channel,
            id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        ),
    )
    .await
    .expect("session creation did not settle")
    .unwrap()
}

async fn close(owner: AgentServer) {
    tokio::time::timeout(WAIT, owner.close())
        .await
        .expect("server close did not settle");
}

async fn settled(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait())
        .await
        .expect("submission did not settle")
}

fn path(directory: &Path, channel: &str, id: &str) -> PathBuf {
    directory.join(channel).join(format!("{id}.jsonl"))
}

fn bytes(directory: &Path, channel: &str, id: &str) -> Vec<u8> {
    std::fs::read(path(directory, channel, id)).unwrap()
}

fn rows(directory: &Path, channel: &str, id: &str) -> Vec<Value> {
    std::fs::read_to_string(path(directory, channel, id))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn records(rows: &[Value]) -> BTreeMap<String, Value> {
    rows.iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
        .map(|change| {
            (
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            )
        })
        .collect()
}

fn current_branch(session: &Session) -> String {
    session.view().unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn pending(record: &Value, branch: &str, content: &str) {
    assert_eq!(record["status"], "queued");
    assert_eq!(record["delivery"], "next-step");
    assert_eq!(record["content"], content);
    assert_eq!(record["branchId"], branch);
    assert!(record["acceptedAt"].is_string());
    assert!(record["deadlineAt"].is_string());
    assert!(record["admittedSeq"].is_u64());
    assert!(record.get("turnId").is_none());
    assert!(record.get("targetTurnId").is_none());
}

fn error(result: Result<Arc<Submission>, Error>, code: &str, status: u16) {
    let error = result.expect_err("admission must be rejected");
    assert_eq!((error.code.as_str(), error.status), (code, status));
}

#[tokio::test]
async fn a_busy_steer_is_durable_unbound_and_does_not_abort_or_drive() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let hold = Arc::new(Hold::default());
    let script = Script::new(vec![Step::held(&hold)]);
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), vec![chat(None)], &script, &policy);
    let session = open(&owner, "chat", &id).await;
    let active = session.submit("owner", "original question").unwrap();
    hold.started().await;
    let branch = current_branch(&session);
    let before_rows = rows(directory.path(), "chat", &id);
    let before = records(&before_rows);
    let messages = session.messages(MessageQuery::default()).unwrap()["messages"].clone();
    let long_id = "z".repeat(128);
    let first = session.steer(&long_id, "first steer").unwrap();
    let second = session
        .steer_on_branch("a-steer", "second steer", &branch)
        .unwrap();
    assert!(Arc::ptr_eq(
        &first,
        &session.submit_on_branch(&long_id, "", "").unwrap()
    ));
    let after_rows = rows(directory.path(), "chat", &id);
    assert_eq!(
        after_rows.len(),
        before_rows.len() + 2,
        "one append per new identity"
    );
    let after = records(&after_rows);
    pending(&after[&format!("input:{long_id}")], &branch, "first steer");
    pending(&after["input:a-steer"], &branch, "second steer");
    assert_eq!(after[&format!("input:{long_id}")]["admittedSeq"], 2);
    assert_eq!(after["input:a-steer"]["admittedSeq"], 3);
    for (key, value) in &before {
        if key.starts_with("turn:")
            || key.starts_with("message:")
            || key.starts_with("request:")
            || key == "conversation:main"
        {
            assert_eq!(&after[key], value, "steer must not change {key}");
        }
    }
    for row in &after_rows[before_rows.len()..] {
        let business: Vec<_> = row["changes"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|change| {
                let key = change["id"].as_str().unwrap();
                !key.starts_with("node:") && !key.starts_with("branch:") && key != "current"
            })
            .collect();
        assert_eq!(business.len(), 1);
        assert!(business[0]["id"].as_str().unwrap().starts_with("input:"));
    }
    assert_eq!(
        session.messages(MessageQuery::default()).unwrap()["messages"],
        messages
    );
    assert!(!after.contains_key("stop"));
    assert!(!after.keys().any(|key| key.starts_with("inbox:")));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), first.wait())
            .await
            .is_err()
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), active.wait())
            .await
            .is_err()
    );
    assert_eq!(script.calls(), 1);
    assert!(
        !hold.dropped.load(Ordering::SeqCst),
        "steer must not drop the original model stream"
    );
    close(owner).await;
    assert!(hold.dropped.load(Ordering::SeqCst));

    let cold = server(directory.path(), vec![chat(None)], &script, &policy);
    let reopened = open(&cold, "chat", &id).await;
    let before_cold = bytes(directory.path(), "chat", &id);
    let original = reopened.steer_on_branch(&long_id, "", "").unwrap();
    assert!(Arc::ptr_eq(
        &original,
        &reopened.steer(&long_id, "different").unwrap()
    ));
    assert_eq!(bytes(directory.path(), "chat", &id), before_cold);
    let third = reopened.steer("cold-steer", "still pending").unwrap();
    let cold_records = records(&rows(directory.path(), "chat", &id));
    pending(&cold_records["input:cold-steer"], &branch, "still pending");
    assert_eq!(
        cold_records[&format!("input:{long_id}")],
        after[&format!("input:{long_id}")]
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(20), third.wait())
            .await
            .is_err()
    );
    assert_eq!(
        script.calls(),
        1,
        "cold admission must not restart the open turn"
    );
    close(cold).await;
    let _ = second;
}

#[tokio::test]
async fn an_idle_steer_uses_the_ordinary_next_turn_admission() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Script::new(vec![
        Step::answer("first answer"),
        Step::answer("second answer"),
    ]);
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), vec![chat(None)], &script, &policy);
    let session = open(&owner, "chat", &id).await;
    let first = session.steer("first", "first question").unwrap();
    assert_eq!(
        settled(&first).await,
        json!({"status": "completed", "output": "first answer"})
    );
    let branch = current_branch(&session);
    let second = session
        .steer_on_branch("second", "second question", &branch)
        .unwrap();
    assert_eq!(
        settled(&second).await,
        json!({"status": "completed", "output": "second answer"})
    );
    let committed_rows = rows(directory.path(), "chat", &id);
    let committed = records(&committed_rows);
    for request_id in ["first", "second"] {
        let key = format!("input:{request_id}");
        let input = &committed[&key];
        assert_eq!(input["status"], "accepted");
        assert!(input["turnId"].is_string());
        assert!(
            input.get("delivery").is_none(),
            "ordinary next-turn uses the existing default"
        );
        assert_eq!(input["branchId"], branch);
        let admission = committed_rows
            .iter()
            .find(|row| {
                row["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|change| change["id"] == key)
            })
            .unwrap();
        assert!(
            admission["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|change| change["value"]["role"] == "user"
                    && change["value"]["content"] == input["content"])
        );
        assert!(admission["changes"].as_array().unwrap().iter().any(|change| change["id"] == format!("turn:{}", input["turnId"].as_str().unwrap())));
    }
    assert_ne!(
        committed["input:first"]["turnId"],
        committed["input:second"]["turnId"]
    );
    assert!(!committed.contains_key("stop"));
    let requests = script.requests.lock().unwrap();
    let last_messages = requests[1]["payload"]["messages"].as_array().unwrap();
    let texts: Vec<_> = last_messages
        .iter()
        .filter_map(|message| message["content"].as_str())
        .collect();
    assert!(texts.contains(&"first question"));
    assert!(texts.contains(&"first answer"));
    assert!(texts.contains(&"second question"));
    drop(requests);
    assert_eq!(script.calls(), 2);
    close(owner).await;
}

#[tokio::test]
async fn a_blocked_main_turn_keeps_hot_and_cold_steers_unbound() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Script::new(vec![]);
    let policy = Arc::new(Policy::default());
    policy.execute.store(2, Ordering::SeqCst);
    let owner = server(directory.path(), vec![chat(None)], &script, &policy);
    let session = open(&owner, "chat", &id).await;
    let active = session.submit("owner", "blocked question").unwrap();
    assert_eq!(settled(&active).await["status"], "blocked");
    let branch = current_branch(&session);
    session
        .steer_on_branch("hot", "hot steer", &branch)
        .unwrap();
    let hot = records(&rows(directory.path(), "chat", &id));
    pending(&hot["input:hot"], &branch, "hot steer");
    assert_eq!(script.calls(), 0);
    close(owner).await;

    policy.execute.store(0, Ordering::SeqCst);
    let owner = server(directory.path(), vec![chat(None)], &script, &policy);
    let session = open(&owner, "chat", &id).await;
    session.steer("cold", "cold steer").unwrap();
    let cold = records(&rows(directory.path(), "chat", &id));
    pending(&cold["input:cold"], &branch, "cold steer");
    assert_eq!(cold["input:hot"], hot["input:hot"]);
    assert_eq!(session.view().unwrap()["status"], "blocked");
    assert_eq!(script.calls(), 0, "steer must not resume blocked work");
    assert_eq!(
        cold.keys().filter(|key| key.starts_with("turn:")).count(),
        1
    );
    close(owner).await;
}

#[tokio::test]
async fn old_ids_bypass_new_parameters_but_require_current_reentrant_read_authority() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let hold = Arc::new(Hold::default());
    let script = Script::new(vec![Step::answer("A answer"), Step::held(&hold)]);
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), vec![chat(None)], &script, &policy);
    let session = open(&owner, "chat", &id).await;
    *policy.session.lock().unwrap() = Arc::downgrade(&session);
    let original = session.submit("a", "A question").unwrap();
    settled(&original).await;
    let points = session.safe_points(None, None, None).unwrap();
    let branch_a = points["branch"]["branchId"].as_str().unwrap();
    let receipt = session
        .rewind(
            "fork",
            points["items"].as_array().unwrap().last().unwrap()["pointId"]
                .as_str()
                .unwrap(),
            branch_a,
            points["branch"]["head"].as_str().unwrap(),
        )
        .unwrap();
    let branch_b = receipt["branch"]["branchId"].as_str().unwrap();
    session
        .submit_on_branch("b", "B question", branch_b)
        .unwrap();
    hold.started().await;
    let before = bytes(directory.path(), "chat", &id);
    let reads = policy.reads.load(Ordering::SeqCst);
    assert!(Arc::ptr_eq(
        &original,
        &session.steer_on_branch("a", "", "").unwrap()
    ));
    assert!(Arc::ptr_eq(&original, &session.steer("a", "").unwrap()));
    assert_eq!(policy.reads.load(Ordering::SeqCst), reads + 2);
    for (read, code, status) in [(1, "forbidden", 403), (2, "authorization-unavailable", 503)] {
        policy.read.store(read, Ordering::SeqCst);
        let reads = policy.reads.load(Ordering::SeqCst);
        error(session.steer_on_branch("a", "", ""), code, status);
        error(session.steer("a", ""), code, status);
        assert_eq!(policy.reads.load(Ordering::SeqCst), reads + 2);
        assert_eq!(bytes(directory.path(), "chat", &id), before);
    }
    policy.read.store(0, Ordering::SeqCst);
    policy.reenter.store(true, Ordering::SeqCst);
    let probing = Arc::clone(&session);
    let (sender, receiver) = mpsc::channel();
    let thread =
        std::thread::spawn(move || sender.send(probing.steer_on_branch("a", "", "")).unwrap());
    let replay = receiver
        .recv_timeout(WAIT)
        .expect("read authorization held the state lock")
        .unwrap();
    thread.join().unwrap();
    assert!(Arc::ptr_eq(&original, &replay));
    assert_eq!(
        policy.reentry.lock().unwrap().take().unwrap()["branch"]["branchId"],
        branch_b
    );
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    assert_eq!(script.calls(), 2);
    assert!(!hold.dropped.load(Ordering::SeqCst));
    for (content, branch, code) in [
        ("valid", "", "invalid-branch-id"),
        ("valid", branch_a, "stale-branch"),
        ("", branch_b, "invalid-input"),
    ] {
        error(
            session.steer_on_branch("retry", content, branch),
            code,
            if code == "stale-branch" { 409 } else { 400 },
        );
        assert_eq!(bytes(directory.path(), "chat", &id), before);
    }
    error(session.steer("bad/id", "valid"), "invalid-request-id", 400);
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    session
        .steer_on_branch("retry", "valid retry", branch_b)
        .unwrap();
    pending(
        &records(&rows(directory.path(), "chat", &id))["input:retry"],
        branch_b,
        "valid retry",
    );
    close(owner).await;
}

#[tokio::test]
async fn capacity_counts_pending_steer_and_followup_in_both_acceptance_orders() {
    for steer_first in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let hold = Arc::new(Hold::default());
        let script = Script::new(vec![Step::held(&hold)]);
        let policy = Arc::new(Policy::default());
        let owner = server(directory.path(), vec![chat(Some(2))], &script, &policy);
        let session = open(&owner, "chat", &id).await;
        session.submit("owner", "original").unwrap();
        hold.started().await;
        let first = if steer_first {
            session.steer("z-first", "first")
        } else {
            session.submit("z-first", "first")
        }
        .unwrap();
        let second = if steer_first {
            session.submit("a-second", "second")
        } else {
            session.steer("a-second", "second")
        }
        .unwrap();
        let before = bytes(directory.path(), "chat", &id);
        error(session.steer("overflow", "overflow"), "queue-full", 429);
        error(session.submit("overflow", "overflow"), "queue-full", 429);
        assert_eq!(bytes(directory.path(), "chat", &id), before);
        assert!(Arc::ptr_eq(
            &first,
            &session.steer_on_branch("z-first", "", "").unwrap()
        ));
        assert!(Arc::ptr_eq(
            &second,
            &session.submit_on_branch("a-second", "", "").unwrap()
        ));
        assert_eq!(bytes(directory.path(), "chat", &id), before);
        let committed = records(&rows(directory.path(), "chat", &id));
        assert_eq!(committed["input:z-first"]["status"], "queued");
        assert_eq!(committed["input:a-second"]["status"], "queued");
        assert_eq!(committed["input:z-first"]["admittedSeq"], 2);
        assert_eq!(committed["input:a-second"]["admittedSeq"], 3);
        let (steer, followup) = if steer_first {
            ("input:z-first", "input:a-second")
        } else {
            ("input:a-second", "input:z-first")
        };
        assert_eq!(committed[steer]["delivery"], "next-step");
        assert!(committed[followup].get("delivery").is_none());
        assert!(!committed.contains_key("input:overflow"));
        assert!(!committed.contains_key("stop"));
        assert_eq!(script.calls(), 1);
        assert!(!hold.dropped.load(Ordering::SeqCst));
        close(owner).await;
    }
}

fn other_channels() -> Vec<Channel> {
    let configuration = WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "probe".into(),
        ..Default::default()
    };
    let advance: Advance = Arc::new(|_, context| {
        Box::pin(async move {
            context.finish(json!({"done": true}))?;
            Ok(())
        })
    });
    vec![
        define_generation_channel(GenerationChannel {
            name: "gen".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "generate".into(),
            ..Default::default()
        })
        .unwrap()
        .into(),
        define_workflow_channel(WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "flow".into(),
            version: "1".into(),
            configurations: vec![configuration.clone()],
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial: Arc::new(|content| Ok(json!(content))),
            advance: Arc::clone(&advance),
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
        .unwrap()
        .into(),
        define_loop_channel(LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "loop".into(),
            version: "1".into(),
            interval_ms: 3_600_000,
            configurations: vec![configuration],
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial: Arc::new(|content| Ok(json!(content))),
            advance,
            read_output: None,
            delegation: None,
        })
        .unwrap()
        .into(),
    ]
}

#[tokio::test]
async fn new_steer_rejects_other_kinds_while_old_identity_precedes_kind_and_parameters() {
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![Step::answer("generation answer")]);
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), other_channels(), &script, &policy);
    for channel in ["gen", "flow", "loop"] {
        let id = Uuid::new_v4().to_string();
        let session = open(&owner, channel, &id).await;
        let before = bytes(directory.path(), channel, &id);
        error(session.steer("new", "valid"), "unsupported-capability", 400);
        error(
            session.steer_on_branch("new", "", ""),
            "unsupported-capability",
            400,
        );
        assert_eq!(bytes(directory.path(), channel, &id), before);
        let original = session.submit("ordinary", "ordinary").unwrap();
        assert_eq!(settled(&original).await["status"], "completed");
        let before = bytes(directory.path(), channel, &id);
        let calls = script.calls();
        for (read, expected) in [
            (0, None),
            (1, Some(("forbidden", 403))),
            (2, Some(("authorization-unavailable", 503))),
        ] {
            policy.read.store(read, Ordering::SeqCst);
            let replay = session.steer_on_branch("ordinary", "", "");
            match expected {
                Some((code, status)) => error(replay, code, status),
                None => assert!(Arc::ptr_eq(&original, &replay.unwrap())),
            }
            assert_eq!(bytes(directory.path(), channel, &id), before);
            assert_eq!(script.calls(), calls);
        }
        policy.read.store(0, Ordering::SeqCst);
    }
    assert_eq!(script.calls(), 1);
    close(owner).await;
}

#[tokio::test]
async fn real_journal_append_refusal_leaves_no_identity_handle_or_partial_admission() {
    for busy in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let hold = Arc::new(Hold::default());
        let script = Script::new(if busy {
            vec![Step::held(&hold)]
        } else {
            vec![Step::answer("retry answer")]
        });
        let policy = Arc::new(Policy::default());
        let owner = server(directory.path(), vec![chat(Some(1))], &script, &policy);
        let session = open(&owner, "chat", &id).await;
        if busy {
            session.submit("owner", "original").unwrap();
            hold.started().await;
        }
        let branch = current_branch(&session);
        let before = bytes(directory.path(), "chat", &id);
        let before_view = session.view().unwrap();
        let oversized = "x".repeat(ONE_MIB + 1);
        let rejected = if busy {
            session.steer_on_branch("refused", &oversized, &branch)
        } else {
            session.steer("refused", &oversized)
        };
        error(rejected, "record-too-large", 413);
        assert_eq!(bytes(directory.path(), "chat", &id), before);
        assert_eq!(session.view().unwrap(), before_view);
        assert!(!records(&rows(directory.path(), "chat", &id)).contains_key("input:refused"));
        assert_eq!(script.calls(), usize::from(busy));
        assert!(!hold.dropped.load(Ordering::SeqCst));
        let retry = session
            .steer_on_branch("refused", "small retry", &branch)
            .unwrap();
        let committed = records(&rows(directory.path(), "chat", &id));
        assert_eq!(
            committed["input:refused"]["content"], "small retry",
            "refused ID must have no registered dead handle"
        );
        assert!(Arc::ptr_eq(
            &retry,
            &session.steer_on_branch("refused", "", "").unwrap()
        ));
        assert!(!committed.contains_key("stop"));
        if busy {
            pending(&committed["input:refused"], &branch, "small retry");
            assert_eq!(committed["input:refused"]["admittedSeq"], 2);
            assert_eq!(script.calls(), 1);
        } else {
            assert_eq!(committed["input:refused"]["admittedSeq"], 1);
            assert_eq!(
                settled(&retry).await,
                json!({"status": "completed", "output": "retry answer"})
            );
            assert_eq!(script.calls(), 1);
        }
        close(owner).await;
    }
}
