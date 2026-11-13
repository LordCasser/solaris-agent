//! S5 unclaimed steer terminal fallback and FIFO through public Session APIs.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, CancelOptions, Clock, Decision, Error, InteractiveChannel,
    MessageQuery, ModelStream, Protocol, QueueChoice, ServerOptions, Session, Submission,
    define_interactive_channel, use_clock,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}
impl Gate {
    async fn entered(&self) {
        tokio::time::timeout(WAIT, self.entered.notified())
            .await
            .expect("model did not start");
    }
}
struct Step {
    gate: Option<Arc<Gate>>,
    result: Result<Value, Error>,
}
fn answer(text: &str) -> Step {
    Step {
        gate: None,
        result: Ok(json!({"type":"result","text":text,"stop":"stop"})),
    }
}
fn held(gate: &Arc<Gate>) -> Step {
    Step {
        gate: Some(Arc::clone(gate)),
        ..answer("old")
    }
}
struct Script {
    steps: Mutex<VecDeque<Step>>,
    calls: AtomicUsize,
}
impl Script {
    fn new(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            calls: AtomicUsize::new(0),
        })
    }
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model");
        Ok(Box::pin(futures_util::stream::once(async move {
            if let Some(gate) = step.gate {
                gate.entered.notify_one();
                tokio::time::timeout(WAIT, gate.release.notified())
                    .await
                    .expect("model held too long");
            }
            step.result
        })))
    }
}
fn chat() -> InteractiveChannel {
    InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "chat".into(),
        ..Default::default()
    }
}
fn server(
    path: &Path,
    script: &Arc<Script>,
    channel: InteractiveChannel,
    authorize: Authorize,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(), channels:vec![define_interactive_channel(channel).unwrap().into()],
        providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":4_000_000,"maxOutputTokens":512}]})],
        mcp_sources: Vec::new(), registered_tools:vec![], authorize, resolve_credential:Arc::new(|_,_| Ok("secret".into())), protocol:Some(Arc::clone(script) as Arc<dyn Protocol>),
    }).unwrap()
}
async fn open(owner: &AgentServer, id: &str) -> Arc<Session> {
    owner
        .create_session("chat", id, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap()
}
async fn close(owner: AgentServer) {
    tokio::time::timeout(WAIT, owner.close())
        .await
        .expect("close timed out");
}
async fn settled(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait())
        .await
        .expect("submission did not settle")
}
fn rows(path: &Path, id: &str) -> Vec<Value> {
    std::fs::read_to_string(path.join("chat").join(format!("{id}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn records(rows: &[Value]) -> BTreeMap<String, Value> {
    rows.iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
        .map(|c| (c["id"].as_str().unwrap().to_owned(), c["value"].clone()))
        .collect()
}
fn messages(session: &Session) -> Vec<Value> {
    session.messages(MessageQuery::default()).unwrap()["messages"]
        .as_array()
        .unwrap()
        .clone()
}

#[tokio::test]
async fn cancel_falls_back_steer_in_the_stop_batch_and_preserves_mixed_fifo() {
    let _serial = SERIAL.lock().await;
    for queue in [QueueChoice::Discard, QueueChoice::Preserve] {
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let gate = Arc::new(Gate::default());
        let script = Script::new(vec![
            held(&gate),
            answer("first"),
            answer("second"),
            answer("third"),
        ]);
        let owner = server(
            directory.path(),
            &script,
            chat(),
            Arc::new(|_| Decision::Allow),
        );
        let session = open(&owner, &id).await;
        let original = session.submit("owner", "question").unwrap();
        gate.entered().await;
        let first = session.steer("z-first", "first steer").unwrap();
        let follow = session.submit("follow", "follow up").unwrap();
        let second = session.steer("a-second", "second steer").unwrap();
        let admitted = records(&rows(directory.path(), &id));
        session
            .cancel(CancelOptions {
                queue: Some(queue),
                ..Default::default()
            })
            .await
            .unwrap();
        let batches = rows(directory.path(), &id);
        let stop = batches
            .iter()
            .find(|row| {
                row["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["id"] == "stop")
            })
            .unwrap();
        for name in ["z-first", "a-second"] {
            let fallback = stop["changes"]
                .as_array()
                .unwrap()
                .iter()
                .find(|c| c["id"] == format!("input:{name}"))
                .expect("fallback belongs in the stop batch");
            let mut expected = admitted[&format!("input:{name}")].clone();
            expected["delivery"] = json!("next-turn");
            assert_eq!(fallback["value"], expected);
            assert!(
                !stop["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["value"]["role"] == "user")
            );
        }
        assert_eq!(settled(&original).await["status"], "cancelled");
        assert_eq!(
            settled(&first).await,
            json!({"status":"completed","output":"first"})
        );
        if queue == QueueChoice::Preserve {
            assert_eq!(settled(&follow).await["output"], "second");
            assert_eq!(settled(&second).await["output"], "third");
        } else {
            assert_eq!(
                settled(&follow).await,
                json!({"status":"discarded","code":"cancelled"})
            );
            assert_eq!(settled(&second).await["output"], "second");
        }
        let users: Vec<_> = messages(&session)
            .into_iter()
            .filter(|m| m["role"] == "user")
            .map(|m| m["content"].clone())
            .collect();
        let expected = if queue == QueueChoice::Preserve {
            json!(["question", "first steer", "follow up", "second steer"])
        } else {
            json!(["question", "first steer", "second steer"])
        };
        assert_eq!(json!(users), expected);
        close(owner).await;
    }
}

#[tokio::test]
async fn business_failure_falls_back_steer_and_an_allowed_recover_continues_the_blocked_turn() {
    let _serial = SERIAL.lock().await;
    for blocked in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let gate = Arc::new(Gate::default());
        // blocked 变体由宿主 execute 门抬起检查点:门挡住时不派发模型,放行后同一
        // turn 续行,steer 在那一轮的开头被 claim。
        let script = if blocked {
            Script::new(vec![answer("fallback answer"), answer("follow answer")])
        } else {
            Script::new(vec![
                Step {
                    gate: Some(Arc::clone(&gate)),
                    result: Err(Error::new("model-auth", 503)),
                },
                answer("fallback answer"),
            ])
        };
        let execute_allowed = Arc::new(AtomicBool::new(!blocked));
        let authorize: Authorize = {
            let execute_allowed = Arc::clone(&execute_allowed);
            Arc::new(move |access: &Value| {
                if access["action"] == "execute" && !execute_allowed.load(Ordering::SeqCst) {
                    return Decision::Unknown;
                }
                Decision::Allow
            })
        };
        let owner = server(directory.path(), &script, chat(), authorize);
        let session = open(&owner, &id).await;
        let original = session.submit("owner", "question").unwrap();
        if blocked {
            assert_eq!(
                settled(&original).await,
                json!({"status":"blocked","code":"authorization-unavailable"})
            );
            assert_eq!(script.calls(), 0, "the entry gate blocks before dispatch");
        } else {
            gate.entered().await;
        }
        let steer = session.steer("steer", "new question").unwrap();
        let follow = session.submit("follow", "follow up").unwrap();
        let admitted = records(&rows(directory.path(), &id));
        if blocked {
            // blocked 是可续行位置:放行后的显式恢复继续原 turn,不另起 turn、
            // 也不越过它去 pump 队列;steer 进同一个 step。
            let turn_id = admitted["input:owner"]["turnId"]
                .as_str()
                .unwrap()
                .to_owned();
            execute_allowed.store(true, Ordering::SeqCst);
            assert!(
                session.recover().unwrap(),
                "the grant resumes the checkpoint"
            );
            assert_eq!(
                settled(&original).await,
                json!({"status":"completed","output":"fallback answer"})
            );
            assert_eq!(
                settled(&steer).await,
                json!({"status":"completed","output":"fallback answer"})
            );
            assert_eq!(
                settled(&follow).await,
                json!({"status":"completed","output":"follow answer"})
            );
            let current = records(&rows(directory.path(), &id));
            assert_eq!(current["input:owner"]["turnId"], turn_id);
            assert_eq!(current["input:steer"]["turnId"], turn_id);
            assert_eq!(current["input:steer"]["delivery"], "claimed");
            assert_eq!(current["input:steer"]["status"], "accepted");
            let follow_turn = current["input:follow"]["turnId"]
                .as_str()
                .unwrap_or_default();
            assert!(
                !follow_turn.is_empty(),
                "the queued follow up gets its own turn"
            );
            assert_ne!(follow_turn, turn_id);
            assert_eq!(script.calls(), 2);
            close(owner).await;
            continue;
        }
        gate.release.notify_one();
        assert_eq!(settled(&original).await["status"], "failed");
        assert_eq!(
            settled(&steer).await,
            json!({"status":"completed","output":"fallback answer"})
        );
        assert_eq!(settled(&follow).await["status"], "discarded");
        let committed = rows(directory.path(), &id);
        let fallback = committed
            .iter()
            .find(|r| {
                r["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["id"] == "input:steer" && c["value"]["delivery"] == "next-turn")
            })
            .unwrap();
        assert!(
            fallback["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["id"]
                    == format!(
                        "turn:{}",
                        admitted["input:owner"]["turnId"].as_str().unwrap()
                    )
                    && c["value"]["status"] == "failed")
        );
        let current = records(&committed);
        assert_ne!(
            current["input:steer"]["turnId"],
            current["input:owner"]["turnId"]
        );
        assert_eq!(script.calls(), 2);
        close(owner).await;
    }
}

struct InstalledClock {
    now: Arc<AtomicI64>,
    original: Arc<Clock>,
}
impl InstalledClock {
    fn new(at: i64) -> Self {
        let now = Arc::new(AtomicI64::new(at));
        let source = Arc::clone(&now);
        let original = use_clock(Arc::new(Clock::new(
            move || source.load(Ordering::SeqCst),
            |_, _| Box::new(|| {}),
        )));
        Self { now, original }
    }
    fn set(&self, at: i64) {
        self.now.store(at, Ordering::SeqCst);
    }
}
impl Drop for InstalledClock {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.original));
    }
}

#[tokio::test]
async fn close_and_cold_open_leave_pending_until_explicit_recover_and_keep_original_expiry() {
    let _serial = SERIAL.lock().await;
    const NOW: i64 = 1_700_000_000_000;
    for expire_first in [false, true] {
        let clock = InstalledClock::new(NOW);
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let gate = Arc::new(Gate::default());
        let script = Script::new(vec![held(&gate), answer("first"), answer("second")]);
        let mut channel = chat();
        channel.timeout_ms = Some(60_000);
        let owner = server(
            directory.path(),
            &script,
            channel.clone(),
            Arc::new(|_| Decision::Allow),
        );
        let session = open(&owner, &id).await;
        session.submit("owner", "question").unwrap();
        gate.entered().await;
        clock.set(NOW - 30_000);
        session.steer("z-first", "first steer").unwrap();
        clock.set(NOW);
        session.steer("a-second", "second steer").unwrap();
        session.submit("follow", "follow up").unwrap();
        let admitted = records(&rows(directory.path(), &id));
        close(owner).await;
        let after_close = rows(directory.path(), &id);
        assert_eq!(
            records(&after_close)["input:z-first"],
            admitted["input:z-first"]
        );
        if expire_first {
            clock.set(NOW + 40_000);
        }
        let owner = server(
            directory.path(),
            &script,
            channel.clone(),
            Arc::new(|_| Decision::Allow),
        );
        let session = open(&owner, &id).await;
        let first = session.steer("z-first", "").unwrap();
        let second = session.steer("a-second", "").unwrap();
        assert_eq!(
            rows(directory.path(), &id),
            after_close,
            "cold open is read-only"
        );
        assert_eq!(script.calls(), 1);
        assert!(session.recover().unwrap());
        assert!(!session.recover().unwrap());
        if expire_first {
            assert_eq!(
                settled(&first).await,
                json!({"status":"discarded","code":"deadline"})
            );
            assert_eq!(settled(&second).await["output"], "first");
        } else {
            assert_eq!(settled(&first).await["output"], "first");
            assert_eq!(settled(&second).await["output"], "second");
        }
        let committed = rows(directory.path(), &id);
        let final_records = records(&committed);
        for name in ["z-first", "a-second"] {
            assert_eq!(
                final_records[&format!("input:{name}")]["acceptedAt"],
                admitted[&format!("input:{name}")]["acceptedAt"]
            );
            assert_eq!(
                final_records[&format!("input:{name}")]["deadlineAt"],
                admitted[&format!("input:{name}")]["deadlineAt"]
            );
            assert_eq!(
                committed
                    .iter()
                    .flat_map(|r| r["changes"].as_array().unwrap())
                    .filter(|c| c["id"] == format!("input:{name}")
                        && c["value"]["delivery"] == "next-turn"
                        && c["value"]["status"] == "queued")
                    .count(),
                1
            );
        }
        let fallback =
            committed
                .iter()
                .find(|r| {
                    r["changes"].as_array().unwrap().iter().any(|c| {
                        c["id"] == "input:z-first" && c["value"]["delivery"] == "next-turn"
                    })
                })
                .unwrap();
        assert!(
            fallback["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["value"]["code"] == "result-unknown"
                    && c["id"].as_str().unwrap().starts_with("turn:"))
        );
        assert!(
            !fallback["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["value"]["role"] == "user")
        );
        assert_eq!(
            messages(&session)
                .iter()
                .filter(|m| m["content"] == "first steer")
                .count(),
            usize::from(!expire_first)
        );
        assert_eq!(
            messages(&session)
                .iter()
                .filter(|m| m["content"] == "second steer")
                .count(),
            1
        );
        let calls = script.calls();
        close(owner).await;
        let owner = server(
            directory.path(),
            &script,
            channel,
            Arc::new(|_| Decision::Allow),
        );
        let session = open(&owner, &id).await;
        assert!(!session.recover().unwrap());
        assert_eq!(script.calls(), calls);
        assert_eq!(rows(directory.path(), &id), committed);
        close(owner).await;
    }
}

#[tokio::test]
async fn real_journal_refuses_terminal_and_interrupt_batches_without_partial_fallback() {
    let _serial = SERIAL.lock().await;
    for interrupt in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let gate = Arc::new(Gate::default());
        let script = Script::new(vec![held(&gate)]);
        let owner = server(
            directory.path(),
            &script,
            chat(),
            Arc::new(|_| Decision::Allow),
        );
        let session = open(&owner, &id).await;
        session.submit("owner", "question").unwrap();
        gate.entered().await;
        session.steer("large-a", &"a".repeat(600_000)).unwrap();
        if !interrupt {
            session.steer("large-b", &"b".repeat(600_000)).unwrap();
        }
        let before = rows(directory.path(), &id);
        let branch = session.view().unwrap()["branch"].clone();
        let error = if interrupt {
            session
                .interrupt_and_send("new", &"n".repeat(600_000), CancelOptions::default(), None)
                .await
                .err()
                .expect("combined batch must exceed Journal limit")
        } else {
            session.cancel(CancelOptions::default()).await.unwrap_err()
        };
        assert_eq!(error.code, "record-too-large");
        assert_eq!(rows(directory.path(), &id), before);
        assert_eq!(session.view().unwrap()["branch"], branch);
        assert_eq!(messages(&session).len(), 1);
        assert_eq!(script.calls(), 1);
        let current = records(&before);
        assert_eq!(current["input:large-a"]["delivery"], "next-step");
        assert_eq!(
            current[&format!(
                "turn:{}",
                current["input:owner"]["turnId"].as_str().unwrap()
            )]["status"],
            "running"
        );
        assert!(!current.contains_key("stop"));
        assert!(!current.contains_key("input:new"));
        close(owner).await;
    }
}

#[tokio::test]
async fn interrupt_counts_surviving_steer_and_new_input_before_any_stop_or_admission() {
    let _serial = SERIAL.lock().await;
    for queue in [QueueChoice::Discard, QueueChoice::Preserve] {
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let first_gate = Arc::new(Gate::default());
        let next_gate = Arc::new(Gate::default());
        let script = Script::new(vec![
            held(&first_gate),
            held(&next_gate),
            answer("new answer"),
        ]);
        let mut channel = chat();
        channel.max_queued_inputs = Some(1);
        let owner = server(
            directory.path(),
            &script,
            channel,
            Arc::new(|_| Decision::Allow),
        );
        let session = open(&owner, &id).await;
        let original = session.submit("owner", "question").unwrap();
        first_gate.entered().await;
        let steer = session.steer("steer", "steer question").unwrap();
        let before = rows(directory.path(), &id);
        let options = CancelOptions {
            queue: Some(queue),
            ..Default::default()
        };
        let error = session
            .interrupt_and_send("new", "new question", options, None)
            .await
            .err()
            .expect("surviving steer plus new input exceeds capacity");
        assert_eq!(error.code, "queue-full");
        assert_eq!(rows(directory.path(), &id), before);
        assert_eq!(script.calls(), 1);
        // Claim frees the queue slot; retrying the refused ID proves no handle was registered.
        first_gate.release.notify_one();
        next_gate.entered().await;
        let new = session
            .interrupt_and_send("new", "new question", options, None)
            .await
            .unwrap();
        assert_eq!(settled(&original).await["status"], "cancelled");
        assert_eq!(settled(&steer).await["status"], "cancelled");
        assert_eq!(settled(&new).await["output"], "new answer");
        close(owner).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn steer_admitted_during_cancel_authority_is_included_in_the_final_stop_or_capacity_check() {
    let _serial = SERIAL.lock().await;
    for interrupt in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let gate = Arc::new(Gate::default());
        let script = Script::new(vec![held(&gate), answer("steer answer")]);
        let entered = Arc::new(Notify::new());
        let signalled = Arc::clone(&entered);
        let (release, receiver) = std::sync::mpsc::channel();
        let receiver = Mutex::new(receiver);
        let authorize: Authorize = Arc::new(move |access| {
            if access["action"] == "cancel" {
                signalled.notify_one();
                receiver
                    .lock()
                    .unwrap()
                    .recv_timeout(WAIT)
                    .expect("cancel authority was not released");
            }
            Decision::Allow
        });
        let mut channel = chat();
        channel.max_queued_inputs = Some(1);
        let owner = server(directory.path(), &script, channel, authorize);
        let session = open(&owner, &id).await;
        let original = session.submit("owner", "question").unwrap();
        gate.entered().await;
        let stopping = Arc::clone(&session);
        let task = tokio::spawn(async move {
            if interrupt {
                stopping
                    .interrupt_and_send("new", "new question", CancelOptions::default(), None)
                    .await
                    .map(|_| ())
            } else {
                stopping.cancel(CancelOptions::default()).await.map(|_| ())
            }
        });
        tokio::time::timeout(WAIT, entered.notified())
            .await
            .expect("cancel authority did not start");
        let steer = session.steer("racing", "racing steer").unwrap();
        let admitted = rows(directory.path(), &id);
        release.send(()).unwrap();
        let result = tokio::time::timeout(WAIT, task).await.unwrap().unwrap();
        if interrupt {
            assert_eq!(result.unwrap_err().code, "queue-full");
            assert_eq!(rows(directory.path(), &id), admitted);
            assert_eq!(script.calls(), 1);
            gate.release.notify_one();
            assert_eq!(settled(&original).await["output"], "steer answer");
        } else {
            result.unwrap();
            assert_eq!(settled(&original).await["status"], "cancelled");
            let batches = rows(directory.path(), &id);
            let stop = batches
                .iter()
                .find(|r| {
                    r["changes"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|c| c["id"] == "stop")
                })
                .unwrap();
            assert!(
                stop["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["id"] == "input:racing" && c["value"]["delivery"] == "next-turn")
            );
        }
        assert_eq!(settled(&steer).await["output"], "steer answer");
        assert_eq!(
            messages(&session)
                .iter()
                .filter(|m| m["content"] == "racing steer")
                .count(),
            1
        );
        close(owner).await;
    }
}

#[tokio::test]
async fn interrupt_discard_keeps_steer_before_the_new_input_at_the_candidate_capacity() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let gate = Arc::new(Gate::default());
    let script = Script::new(vec![
        held(&gate),
        answer("steer answer"),
        answer("new answer"),
    ]);
    let mut channel = chat();
    channel.max_queued_inputs = Some(2);
    let owner = server(
        directory.path(),
        &script,
        channel,
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner, &id).await;
    session.submit("owner", "question").unwrap();
    gate.entered().await;
    let follow = session.submit("follow", "discard me").unwrap();
    let steer = session.steer("steer", "keep me").unwrap();
    let new = session
        .interrupt_and_send("new", "new question", CancelOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(settled(&follow).await["status"], "discarded");
    assert_eq!(settled(&steer).await["output"], "steer answer");
    assert_eq!(settled(&new).await["output"], "new answer");
    let batches = rows(directory.path(), &id);
    let stop = batches
        .iter()
        .find(|r| {
            r["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["id"] == "stop")
        })
        .unwrap();
    assert!(
        stop["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["id"] == "input:new" && c["value"]["status"] == "queued")
    );
    assert!(
        stop["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["id"] == "input:steer" && c["value"]["delivery"] == "next-turn")
    );
    assert_eq!(
        messages(&session)
            .into_iter()
            .filter(|m| m["role"] == "user")
            .map(|m| m["content"].clone())
            .collect::<Vec<_>>(),
        vec![json!("question"), json!("keep me"), json!("new question")]
    );
    close(owner).await;
}
