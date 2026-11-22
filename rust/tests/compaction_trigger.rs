//! S4 阻塞压缩的真实 server 回归:running step、同批采用、停止与固定来源授权。

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Clock, Decision, Error,
    GenerationChannel, InteractiveChannel, LoopChannel, MessageQuery, ModelStream, Protocol,
    Replay, ServerOptions, Session, Submission, ToolDefinition, WorkflowChannel,
    WorkflowConfiguration, define_generation_channel, define_interactive_channel,
    define_loop_channel, define_tool, define_workflow_channel, use_clock,
};
use tokio::sync::{Notify, RwLock};

const WAIT: Duration = Duration::from_secs(5);
const MATERIAL: &str = "Keep this original investigation constraint verbatim.";
const NOTE: &str = "此摘要仅描述被替换历史";

// The Clock seam is process-wide. Other cases retain parallel execution under a
// read guard; only the deadline case installs a clock under the exclusive guard.
static CLOCK_USE: RwLock<()> = RwLock::const_new(());

struct RestoreClock(Arc<Clock>);

impl Drop for RestoreClock {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.0));
    }
}

fn summary() -> String {
    [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|heading| format!("{heading}\n无记录"))
    .join("\n")
}

fn text(value: &str) -> Value {
    json!({"type": "result", "text": value, "stop": "stop"})
}

fn call(name: &str, arguments: &str) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
        {"id": "call_0", "name": name, "arguments": arguments}]})
}

fn script() -> Vec<Result<Value, Error>> {
    (0..3)
        .map(|index| Ok(call("fetch", &json!({"q": index.to_string()}).to_string())))
        .chain([
            Ok(text(&summary())),
            Ok(call("end", "{\"answer\":\"found\"}")),
        ])
        .collect()
}

#[derive(Default)]
struct Latch {
    open: AtomicBool,
    changed: Notify,
}

impl Latch {
    fn release(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.changed.notify_waiters();
    }

    async fn wait(&self) {
        loop {
            let notified = self.changed.notified();
            if self.open.load(Ordering::SeqCst) {
                return;
            }
            notified.await;
        }
    }
}

#[derive(Default)]
struct LateSummary {
    started: Latch,
    release: Latch,
    produced: Latch,
    received: AtomicBool,
}

type Observe = Arc<dyn Fn(usize, &Value) + Send + Sync>;

#[derive(Default)]
struct Script {
    requests: Mutex<Vec<Value>>,
    outcomes: Mutex<VecDeque<Result<Value, Error>>>,
    observe: Option<Observe>,
    held: Option<Arc<LateSummary>>,
}

impl Script {
    fn new(outcomes: Vec<Result<Value, Error>>) -> Self {
        Self {
            outcomes: Mutex::new(outcomes.into()),
            ..Default::default()
        }
    }

    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let index = {
            let mut requests = self.requests.lock().unwrap();
            let index = requests.len();
            requests.push(request.clone());
            index
        };
        if let Some(observe) = &self.observe {
            observe(index, &request);
        }
        let outcome = self
            .outcomes
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model dispatch after the scripted outcome");
        if index == 3 {
            if let Some(held) = &self.held {
                let held = Arc::clone(held);
                let (sender, receiver) = tokio::sync::oneshot::channel();
                tokio::spawn(async move {
                    held.started.release();
                    held.release.wait().await;
                    held.received
                        .store(sender.send(outcome).is_ok(), Ordering::SeqCst);
                    held.produced.release();
                });
                return Ok(Box::pin(futures_util::stream::once(async move {
                    receiver.await.unwrap()
                })));
            }
        }
        Ok(Box::pin(futures_util::stream::once(async move { outcome })))
    }
}

fn provider(window: u64) -> Value {
    json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": window, "maxOutputTokens": 200}]})
}

fn configuration() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe briefly.".into(),
        tools: Some(vec!["fetch".into()]),
        end: Some(
            json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}),
        ),
        ..Default::default()
    }
}

fn investigation_advance() -> Advance {
    Arc::new(|_, context| {
        Box::pin(async move {
            let candidate = context
                .investigate("lookup", "probe", Some(MATERIAL))
                .await?;
            context.finish(candidate)?;
            Ok(())
        })
    })
}

fn channel(kind: &str, tools: bool) -> Channel {
    // 这些场景验证压缩本身;conversation 的模型上限另由
    // tests/conversation_model_quota.rs 与 tests/compaction_triggers.rs 覆盖。
    match kind {
        "chat" => define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Chat briefly.".into(),
            tools: tools.then(|| vec!["fetch".into()]),
            ..Default::default()
        })
        .unwrap()
        .into(),
        "flow" => workflow(investigation_advance()),
        "loop" => define_loop_channel(LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "loop".into(),
            version: "1".into(),
            interval_ms: 3_600_000,
            configurations: vec![configuration()],
            progress: None,
            initial: Arc::new(|content| Ok(json!({"content": content}))),
            advance: investigation_advance(),
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            read_output: None,
            delegation: None,
        })
        .unwrap()
        .into(),
        _ => panic!("unknown fixture kind"),
    }
}

fn workflow(advance: Advance) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![configuration()],
        progress: None,
        initial: Arc::new(|content| Ok(json!({"content": content}))),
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

fn tool(executed: Arc<Mutex<Vec<String>>>) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "fetch".into(), description: "Fetch material.".into(),
        parameters: json!({"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]}),
        parse: None,
        execute: Arc::new(move |context| {
            executed.lock().unwrap().push(context["callRef"].as_str().unwrap().to_owned());
            Box::pin(async { Ok(json!("x".repeat(6000))) })
        }),
        to_model: Some(Arc::new(|value| Ok(value.as_str().unwrap().to_owned()))),
        sources: vec!["notes".into()], replay: Replay::Safe,
    }).unwrap()
}

fn server(
    path: &Path,
    channel: Channel,
    protocol: Arc<Script>,
    window: u64,
    authorize: Authorize,
    executed: Arc<Mutex<Vec<String>>>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider(window)],
        mcp_sources: Vec::new(),
        registered_tools: vec![tool(executed)],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap()
}

async fn open(server: &AgentServer, kind: &str, id: &str) -> Arc<Session> {
    server
        .create_session(kind, id, json!({"namespace": "test", "id": "alice"}), None)
        .await
        .unwrap()
}

async fn wait(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}

fn path(directory: &Path, kind: &str, id: &str) -> PathBuf {
    directory.join(kind).join(format!("{id}.jsonl"))
}

fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect()
}

fn records(path: &Path) -> BTreeMap<String, Value> {
    rows(path)
        .into_iter()
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
        .map(|change| {
            (
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            )
        })
        .collect()
}

fn spans(records: &BTreeMap<String, Value>) -> Vec<Value> {
    records
        .iter()
        .filter(|(id, _)| id.starts_with("compaction:"))
        .map(|(_, value)| value.clone())
        .collect()
}

fn business(row: &Value) -> BTreeSet<&str> {
    row["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|change| change["id"].as_str().unwrap())
        .filter(|id| *id != "current" && !id.starts_with("node:") && !id.starts_with("branch:"))
        .collect()
}

fn assert_atomic_rows(path: &Path, span: &Value) {
    let source = format!("request:{}", span["source"].as_str().unwrap());
    let fact = format!("compaction:{}", span["source"].as_str().unwrap());
    let summary = format!("request:{}", span["summary"].as_str().unwrap());
    let replacement = format!("request:{}", span["replacement"].as_str().unwrap());
    let rows = rows(path);
    let start =
        rows.iter()
            .find(|row| {
                row["changes"].as_array().unwrap().iter().any(|change| {
                    change["id"] == fact && change["value"].get("replacement").is_none()
                })
            })
            .unwrap();
    assert_eq!(
        business(start),
        BTreeSet::from([source.as_str(), fact.as_str(), summary.as_str()])
    );
    let adoption =
        rows.iter()
            .find(|row| {
                row["changes"].as_array().unwrap().iter().any(|change| {
                    change["id"] == fact && change["value"].get("replacement").is_some()
                })
            })
            .unwrap();
    assert_eq!(
        business(adoption),
        BTreeSet::from([fact.as_str(), replacement.as_str()])
    );
    let summary_pending = rows
        .iter()
        .position(|row| {
            row["changes"].as_array().unwrap().iter().any(|change| {
                change["id"] == format!("attempt:{}:1", span["summary"].as_str().unwrap())
                    && change["value"]["status"] == "pending"
            })
        })
        .unwrap();
    let answer_pending = rows
        .iter()
        .position(|row| {
            row["changes"].as_array().unwrap().iter().any(|change| {
                change["id"] == format!("attempt:{}:1", span["replacement"].as_str().unwrap())
                    && change["value"]["status"] == "pending"
            })
        })
        .unwrap();
    assert!(summary_pending < answer_pending);
}

#[tokio::test]
async fn interactive_compacts_across_turns_and_cold_replay_keeps_public_raw_history() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let file = path(directory.path(), "chat", &id);
    let executed = Arc::new(Mutex::new(Vec::new()));
    let protocol = Arc::new(Script::new(vec![
        Ok(call("fetch", "{\"q\":\"first\"}")),
        Ok(text(&"a".repeat(6000))),
        Ok(text(&summary())),
        Ok(text("done")),
    ]));
    let owner = server(
        directory.path(),
        channel("chat", true),
        protocol.clone(),
        6000,
        Arc::new(|_| Decision::Allow),
        executed.clone(),
    );
    let session = open(&owner, "chat", &id).await;
    assert_eq!(
        wait(&session.submit("r1", "first constraint").unwrap()).await["status"],
        "completed"
    );
    let before = records(&file);
    assert_eq!(
        wait(&session.submit("r2", &"u".repeat(6000)).unwrap()).await,
        json!({"status": "completed", "output": "done"})
    );
    let saved = records(&file);
    let span = spans(&saved).pop().unwrap();
    assert_atomic_rows(&file, &span);
    assert_eq!(
        saved[&format!("request:{}", span["summary"].as_str().unwrap())]["purpose"],
        "summary"
    );
    for (key, value) in &before {
        if key.starts_with("message:") || key.starts_with("request:") {
            assert_eq!(&saved[key], value);
        }
    }
    let requests = protocol.requests();
    assert_eq!(requests.len(), 4);
    assert!(requests[2]["payload"].get("tools").is_none());
    assert_eq!(
        requests[3]["payload"]["messages"][1]["content"]
            .as_str()
            .unwrap()
            .matches("first constraint")
            .count(),
        1
    );
    let public = session
        .messages(MessageQuery {
            limit: Some(200),
            ..Default::default()
        })
        .unwrap();
    assert!(
        public["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["role"] == "tool")
    );
    assert!(!public.to_string().contains(NOTE));
    owner.close().await;
    let cold_protocol = Arc::new(Script::default());
    let cold = server(
        directory.path(),
        channel("chat", true),
        cold_protocol.clone(),
        6000,
        Arc::new(|_| Decision::Allow),
        executed.clone(),
    );
    let restored = open(&cold, "chat", &id).await;
    assert_eq!(
        restored
            .messages(MessageQuery {
                limit: Some(200),
                ..Default::default()
            })
            .unwrap(),
        public
    );
    let bytes = std::fs::read(&file).unwrap();
    assert_eq!(
        wait(&restored.submit("r2", "ignored").unwrap()).await,
        json!({"status": "completed", "output": "done"})
    );
    assert_eq!(std::fs::read(&file).unwrap(), bytes);
    assert!(cold_protocol.requests().is_empty());
    assert_eq!(executed.lock().unwrap().len(), 1);
    assert_eq!(records(&file), saved);
    cold.close().await;
}

async fn running_steps(kind: &str, origin: &str) {
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let file = path(directory.path(), kind, &id);
    let observed = Arc::new(Mutex::new(None));
    let held = observed.clone();
    let during = file.clone();
    let protocol = Arc::new(Script {
        observe: Some(Arc::new(move |index, _| {
            if index == 3 {
                *held.lock().unwrap() = Some(records(&during));
            }
        })),
        ..Script::new(script())
    });
    let executed = Arc::new(Mutex::new(Vec::new()));
    let owner = server(
        directory.path(),
        channel(kind, true),
        protocol.clone(),
        6000,
        Arc::new(|_| Decision::Allow),
        executed.clone(),
    );
    let session = open(&owner, kind, &id).await;
    assert_eq!(
        wait(&session.submit("r1", "question").unwrap()).await,
        json!({"status": "completed", "output": {"answer": "found"}})
    );
    let requests = protocol.requests();
    assert_eq!(
        requests
            .iter()
            .map(|request| request["payload"].get("tools").is_some())
            .collect::<Vec<_>>(),
        [true, true, true, false, true]
    );
    let saved = records(&file);
    let span = spans(&saved).pop().unwrap();
    let source = &saved[&format!("request:{}", span["source"].as_str().unwrap())];
    let summary_request = &saved[&format!("request:{}", span["summary"].as_str().unwrap())];
    let replacement = &saved[&format!("request:{}", span["replacement"].as_str().unwrap())];
    let observed = observed.lock().unwrap().take().unwrap();
    let turn = source["owner"]["turnId"].as_str().unwrap();
    assert_eq!(observed[&format!("turn:{turn}")]["status"], "running");
    assert_eq!(summary_request["purpose"], "summary");
    assert_eq!(summary_request["summaryFor"], span["source"]);
    assert_eq!(summary_request["owner"], source["owner"]);
    assert_eq!(summary_request["origin"], origin);
    assert_eq!(replacement["origin"], origin);
    assert_eq!(replacement["purpose"], "answer");
    assert_eq!(replacement["owner"], source["owner"]);
    assert_eq!(replacement["replaces"], span["source"]);
    assert!(replacement["compactionAttempted"].as_bool().unwrap());
    assert!(summary_request.get("tools").is_none());
    assert_eq!(summary_request["model"], source["model"]);
    assert_eq!(
        summary_request["maxOutputTokens"],
        source["maxOutputTokens"]
    );
    assert_eq!(
        (span["from"].as_u64(), span["to"].as_u64()),
        (Some(1), Some(6))
    );
    let executed = executed.lock().unwrap().clone();
    assert_eq!(executed.len(), 3);
    assert_eq!(executed.iter().collect::<BTreeSet<_>>().len(), 3);
    let body: Value = serde_json::from_str(
        requests[3]["payload"]["messages"][1]["content"]
            .as_str()
            .unwrap()
            .split_once('\n')
            .unwrap()
            .1,
    )
    .unwrap();
    assert_eq!(body["messages"].as_array().unwrap().len(), 5);
    for reference in &executed[..2] {
        assert!(
            body["references"]
                .as_array()
                .unwrap()
                .contains(&json!(reference))
        );
    }
    assert!(
        !body["references"]
            .as_array()
            .unwrap()
            .contains(&json!(executed[2]))
    );
    assert_eq!(
        replacement["messages"][1]["content"]
            .as_str()
            .unwrap()
            .matches(MATERIAL)
            .count(),
        1
    );
    assert!(
        replacement["messages"][1]["content"]
            .as_str()
            .unwrap()
            .starts_with(NOTE)
    );
    let receipts = source["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|message| message["role"] == "tool")
        .collect::<Vec<_>>();
    assert_eq!(receipts.len(), 3);
    assert!(
        receipts
            .iter()
            .all(|message| message["callId"] == "call_0" && message["content"] == "x".repeat(6000))
    );
    for (key, value) in observed {
        if key.starts_with("request:") || key.starts_with("message:") {
            let mut frozen = saved[&key].clone();
            let mut original = value;
            if key.starts_with("request:") {
                for field in ["result", "resultBody"] {
                    if let Some(previous) = original.get(field) {
                        assert_eq!(
                            frozen.get(field),
                            Some(previous),
                            "previously adopted {key}"
                        );
                    }
                    frozen.as_object_mut().unwrap().remove(field);
                    original.as_object_mut().unwrap().remove(field);
                }
            }
            assert_eq!(frozen, original, "frozen metadata {key}");
        }
    }
    let summary_id = format!("request:{}", span["summary"].as_str().unwrap());
    let attempt_id = format!("attempt:{}:1", span["summary"].as_str().unwrap());
    let adopted = rows(&file)
        .into_iter()
        .find(|row| {
            row["changes"].as_array().unwrap().iter().any(|change| {
                change["id"] == attempt_id && change["value"]["status"] == "succeeded"
            })
        })
        .unwrap();
    assert_eq!(
        business(&adopted),
        BTreeSet::from([summary_id.as_str(), attempt_id.as_str()])
    );
    let changes = adopted["changes"].as_array().unwrap();
    let request = &changes
        .iter()
        .find(|change| change["id"] == summary_id)
        .unwrap()["value"];
    let attempt = &changes
        .iter()
        .find(|change| change["id"] == attempt_id)
        .unwrap()["value"];
    assert_eq!(attempt["responseRef"], span["summary"]);
    assert_eq!(attempt["stop"], "stop");
    assert_eq!(
        request["result"],
        json!({"blocks":[{"type":"text","text":summary()}],"stop":attempt["stop"]})
    );
    assert!(attempt.get("text").is_none());
    assert!(attempt.get("blocks").is_none());
    // Physical rows carry only the canonical request body. Its exact text block
    // restores both the logical result and the referenced attempt on cold open.
    assert_eq!(request["result"]["blocks"][0]["text"], summary());
    assert_atomic_rows(&file, &span);
    owner.close().await;
}

#[tokio::test]
async fn running_workflow_steps_compact_before_the_fourth_answer() {
    let _clock = CLOCK_USE.read().await;
    running_steps("flow", "investigation").await;
}

#[tokio::test]
async fn running_loop_steps_compact_before_the_fourth_answer() {
    let _clock = CLOCK_USE.read().await;
    running_steps("loop", "loop-round").await;
}

#[tokio::test]
async fn cancelling_the_inflight_summary_prevents_late_adoption_and_answer() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let held = Arc::new(LateSummary::default());
    let protocol = Arc::new(Script {
        held: Some(held.clone()),
        ..Script::new(script())
    });
    let executed = Arc::new(Mutex::new(Vec::new()));
    let owner = server(
        directory.path(),
        channel("flow", true),
        protocol.clone(),
        6000,
        Arc::new(|_| Decision::Allow),
        executed.clone(),
    );
    let session = open(&owner, "flow", &id).await;
    let submission = session.submit("r1", "question").unwrap();
    tokio::time::timeout(WAIT, held.started.wait())
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, session.cancel(CancelOptions::default()))
            .await
            .unwrap()
            .unwrap(),
        json!({"status": "cancelled"})
    );
    held.release.release();
    tokio::time::timeout(WAIT, held.produced.wait())
        .await
        .unwrap();
    assert!(
        !held.received.load(Ordering::SeqCst),
        "Rust drops the receiver on cancellation"
    );
    assert_eq!(wait(&submission).await, json!({"status": "cancelled"}));
    session.when_idle().await.unwrap();
    let saved = records(&path(directory.path(), "flow", &id));
    let span = spans(&saved).pop().unwrap();
    assert!(span.get("replacement").is_none());
    assert!(
        !saved
            .iter()
            .any(|(key, value)| key.starts_with("request:") && value.get("replaces").is_some())
    );
    assert_eq!(protocol.requests().len(), 4);
    assert_eq!(executed.lock().unwrap().len(), 3);
    assert_eq!(
        saved[&format!("attempt:{}:1", span["summary"].as_str().unwrap())]["error"]["code"],
        "stop-unknown"
    );
    owner.close().await;
}

#[tokio::test]
async fn read_and_execute_revocation_after_summary_block_adoption() {
    let _clock = CLOCK_USE.read().await;
    for (decision, action) in [
        (Decision::Deny, "read"),
        (Decision::Unknown, "read"),
        (Decision::Deny, "execute"),
        (Decision::Unknown, "execute"),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let revoked = Arc::new(AtomicBool::new(false));
        let at_summary = revoked.clone();
        let protocol = Arc::new(Script {
            observe: Some(Arc::new(move |index, _| {
                if index == 3 {
                    at_summary.store(true, Ordering::SeqCst);
                }
            })),
            ..Script::new(script())
        });
        let held = revoked.clone();
        let authorize: Authorize = Arc::new(move |access| {
            if access["action"] == action
                && (action == "execute" || access["tool"]["name"] == "fetch")
                && held.load(Ordering::SeqCst)
            {
                decision
            } else {
                Decision::Allow
            }
        });
        let owner = server(
            directory.path(),
            channel("flow", true),
            protocol.clone(),
            6000,
            authorize,
            Arc::new(Mutex::new(Vec::new())),
        );
        let session = open(&owner, "flow", &id).await;
        let result = wait(&session.submit("r1", "question").unwrap()).await;
        let expected = if decision == Decision::Deny {
            "forbidden"
        } else {
            "authorization-unavailable"
        };
        assert_eq!(result["code"], expected);
        let saved = records(&path(directory.path(), "flow", &id));
        assert!(spans(&saved)[0].get("replacement").is_none());
        assert_eq!(protocol.requests().len(), 4);
        owner.close().await;
    }
}

#[tokio::test]
async fn the_original_loop_deadline_wins_during_a_summary_wait() {
    let _clock = CLOCK_USE.write().await;
    const START_MS: i64 = 1_767_261_600_000;
    const LIMIT_MS: u64 = 60_000;
    let current = Arc::new(AtomicI64::new(START_MS));
    let reads = Arc::clone(&current);
    let _restore = RestoreClock(use_clock(Arc::new(Clock::new(
        move || reads.load(Ordering::SeqCst),
        // Loop's next hourly tick lies outside this test's one-minute timeline.
        // No scheduled tick fires; only the explicit clock changes advance it.
        |_, _| Box::new(|| {}),
    ))));
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let file = path(directory.path(), "loop", &id);
    let held = Arc::new(LateSummary::default());
    let before_summary = Arc::clone(&current);
    let protocol = Arc::new(Script {
        held: Some(held.clone()),
        observe: Some(Arc::new(move |index, _| {
            if index == 2 {
                // The source and summary are prepared halfway through the original
                // limit. Refreshing that limit here would incorrectly expire at +90s.
                before_summary.store(START_MS + 30_000, Ordering::SeqCst);
            }
        })),
        ..Script::new(script())
    });
    let mut configured = channel("loop", true);
    if let Channel::Loop(loop_channel) = &mut configured {
        loop_channel.timeout_ms = Some(LIMIT_MS);
    }
    let owner = server(
        directory.path(),
        configured,
        protocol.clone(),
        6000,
        Arc::new(|_| Decision::Allow),
        Arc::new(Mutex::new(Vec::new())),
    );
    let session = open(&owner, "loop", &id).await;
    let submission = session.submit("r1", "question").unwrap();
    tokio::time::timeout(WAIT, async {
        tokio::select! {
            () = held.started.wait() => {},
            result = submission.wait() => panic!(
                "input settled before summary started: {result}; {} protocol dispatches",
                protocol.requests().len(),
            ),
        }
    })
    .await
    .unwrap();
    let before = records(&file);
    let span = spans(&before).pop().unwrap();
    let summary_key = format!("request:{}", span["summary"].as_str().unwrap());
    let summary_attempt = format!("attempt:{}:1", span["summary"].as_str().unwrap());
    assert_eq!(before["input:r1"]["acceptedAt"], "2026-01-01T10:00:00.000Z");
    assert_eq!(before["input:r1"]["deadlineAt"], "2026-01-01T10:01:00.000Z");
    assert_eq!(before[&summary_key]["frozenAt"], "2026-01-01T10:00:30.000Z");
    assert_eq!(before[&summary_attempt]["status"], "pending");
    let turn = before[&summary_key]["owner"]["turnId"].as_str().unwrap();
    assert_eq!(before[&format!("turn:{turn}")]["status"], "running");
    assert_eq!(protocol.requests().len(), 4);
    assert_eq!(current.load(Ordering::SeqCst), START_MS + 30_000);

    // Release a valid candidate exactly when the original absolute limit expires,
    // still 30 seconds before any limit refreshed at summary preparation.
    current.store(START_MS + LIMIT_MS as i64, Ordering::SeqCst);
    held.release.release();
    tokio::time::timeout(WAIT, held.produced.wait())
        .await
        .unwrap();
    assert!(
        held.received.load(Ordering::SeqCst),
        "the candidate reaches the waiting stream"
    );
    assert_eq!(
        wait(&submission).await,
        json!({"status": "failed", "code": "deadline"})
    );
    let saved = records(&file);
    assert_eq!(
        saved["input:r1"]["deadlineAt"],
        before["input:r1"]["deadlineAt"]
    );
    // Qualification rejects this result at the original deadline before its success
    // attempt can be committed. run then revokes the invocation and Session settles
    // the original pending identity; a previously committed success would remain.
    assert_eq!(saved[&summary_attempt]["status"], "failed");
    assert_eq!(saved[&summary_attempt]["error"]["code"], "stop-unknown");
    assert_eq!(
        saved[&summary_attempt]["number"],
        before[&summary_attempt]["number"]
    );
    assert_eq!(
        saved[&summary_attempt]["startedAt"],
        before[&summary_attempt]["startedAt"]
    );
    assert!(spans(&saved)[0].get("replacement").is_none());
    assert!(
        !saved
            .iter()
            .any(|(key, request)| key.starts_with("request:") && request.get("replaces").is_some())
    );
    assert_eq!(
        protocol.requests().len(),
        4,
        "no answer dispatch after the expired summary"
    );
    owner.close().await;
}

#[tokio::test]
async fn no_closed_range_keeps_context_budget_failure_without_dispatch() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let protocol = Arc::new(Script::default());
    let owner = server(
        directory.path(),
        channel("chat", false),
        protocol.clone(),
        6000,
        Arc::new(|_| Decision::Allow),
        Arc::new(Mutex::new(Vec::new())),
    );
    let session = open(&owner, "chat", &id).await;
    assert_eq!(
        wait(&session.submit("r1", &"x".repeat(18000)).unwrap()).await,
        json!({"status": "failed", "code": "context-budget", "retryable": false})
    );
    assert!(protocol.requests().is_empty());
    assert!(spans(&records(&path(directory.path(), "chat", &id))).is_empty());
    owner.close().await;
}

#[tokio::test]
async fn invalid_summary_is_discarded_without_a_model_repair() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let mut outcomes = script();
    outcomes[3] = Ok(text("任务与约束\nonly one section"));
    let protocol = Arc::new(Script::new(outcomes));
    let owner = server(
        directory.path(),
        channel("flow", true),
        protocol.clone(),
        6000,
        Arc::new(|_| Decision::Allow),
        Arc::new(Mutex::new(Vec::new())),
    );
    let session = open(&owner, "flow", &id).await;
    assert_eq!(
        wait(&session.submit("r1", "question").unwrap()).await,
        json!({"status": "failed", "code": "context-budget", "retryable": false})
    );
    let saved = records(&path(directory.path(), "flow", &id));
    assert!(spans(&saved)[0].get("replacement").is_none());
    assert_eq!(protocol.requests().len(), 4);
    owner.close().await;
}

#[tokio::test]
async fn failed_summary_has_two_real_numbered_attempts_and_keeps_the_original_budget_error() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let mut outcomes = script();
    outcomes.truncate(3);
    outcomes.extend([
        Err(Error::model("transport", true)),
        Err(Error::model("transport", true)),
    ]);
    let protocol = Arc::new(Script::new(outcomes));
    let owner = server(
        directory.path(),
        channel("flow", true),
        protocol.clone(),
        6000,
        Arc::new(|_| Decision::Allow),
        Arc::new(Mutex::new(Vec::new())),
    );
    let session = open(&owner, "flow", &id).await;
    assert_eq!(
        wait(&session.submit("r1", "question").unwrap()).await,
        json!({"status": "failed", "code": "context-budget", "retryable": false})
    );
    let file = path(directory.path(), "flow", &id);
    let saved = records(&file);
    let span = spans(&saved).pop().unwrap();
    assert!(span.get("replacement").is_none());
    for number in [1, 2] {
        let key = format!("attempt:{}:{number}", span["summary"].as_str().unwrap());
        assert_eq!(saved[&key]["number"], number);
        assert_eq!(saved[&key]["error"]["code"], "transport");
        assert!(rows(&file).iter().any(|row| {
            row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|change| change["id"] == key && change["value"]["status"] == "pending")
        }));
    }
    assert_eq!(protocol.requests().len(), 5);
    owner.close().await;
}

#[tokio::test]
async fn generation_and_direct_workflow_over_budget_do_not_dispatch_or_compact() {
    let _clock = CLOCK_USE.read().await;
    for direct in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let protocol = Arc::new(Script::default());
        let (kind, channel) = if direct {
            let advance: Advance = Arc::new(|_, context| {
                Box::pin(async move {
                    let answer = context
                        .request("direct", "probe", Some(&"x".repeat(18000)))
                        .await?;
                    context.finish(json!(answer))?;
                    Ok(())
                })
            });
            ("flow", workflow(advance))
        } else {
            (
                "gen",
                define_generation_channel(GenerationChannel {
                    name: "gen".into(),
                    version: "1".into(),
                    model: "prov/text".into(),
                    ..Default::default()
                })
                .unwrap()
                .into(),
            )
        };
        let owner = server(
            directory.path(),
            channel,
            protocol.clone(),
            6000,
            Arc::new(|_| Decision::Allow),
            Arc::new(Mutex::new(Vec::new())),
        );
        let id = uuid::Uuid::new_v4().to_string();
        let session = open(&owner, kind, &id).await;
        assert_eq!(
            wait(&session.submit("r1", &"x".repeat(18000)).unwrap()).await,
            json!({"status": "failed", "code": "context-budget", "retryable": false})
        );
        assert!(protocol.requests().is_empty());
        assert!(spans(&records(&path(directory.path(), kind, &id))).is_empty());
        owner.close().await;
    }
}

#[tokio::test]
async fn rolling_summary_uses_the_adopted_block_and_only_newly_covered_raw_messages() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let mut outcomes = script();
    outcomes.pop();
    outcomes.extend([
        Ok(call("fetch", "{\"q\":\"fourth\"}")),
        Ok(call("fetch", "{\"q\":\"fifth\"}")),
        Ok(text(&summary())),
        Ok(call("fetch", "{\"q\":\"sixth\"}")),
        Ok(call("end", "{\"answer\":\"found\"}")),
    ]);
    let protocol = Arc::new(Script::new(outcomes));
    let mut configured = channel("flow", true);
    if let Channel::Workflow(flow) = &mut configured {
        // 七次 answer 加两次 summary 都计入既有额度,进最后一轮前已用 8。
        flow.max_model_calls = Some(9);
    }
    let executed = Arc::new(Mutex::new(Vec::new()));
    let owner = server(
        directory.path(),
        configured,
        protocol.clone(),
        6000,
        Arc::new(|_| Decision::Allow),
        executed.clone(),
    );
    let session = open(&owner, "flow", &id).await;
    assert_eq!(
        wait(&session.submit("r1", "question").unwrap()).await,
        json!({"status": "completed", "output": {"answer": "found"}})
    );
    let saved = records(&path(directory.path(), "flow", &id));
    let mut spans = spans(&saved);
    spans.sort_by_key(|span| span["to"].as_u64().unwrap());
    assert_eq!(spans.len(), 2);
    assert_eq!(spans[1]["previous"], spans[0]["source"]);
    assert_eq!(spans[0]["to"], 6);
    assert_eq!(spans[1]["to"], 10);
    let second = &saved[&format!("request:{}", spans[1]["summary"].as_str().unwrap())];
    let body: Value = serde_json::from_str(
        second["messages"][1]["content"]
            .as_str()
            .unwrap()
            .split_once('\n')
            .unwrap()
            .1,
    )
    .unwrap();
    let messages = body["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 5);
    assert!(messages[0]["content"].as_str().unwrap().starts_with(NOTE));
    assert!(
        messages[1..]
            .iter()
            .all(|message| message["index"].as_u64().unwrap() >= 6)
    );
    let refs = executed.lock().unwrap().clone();
    assert_eq!(refs.len(), 6);
    for reference in &refs[..4] {
        assert!(
            body["references"]
                .as_array()
                .unwrap()
                .contains(&json!(reference))
        );
    }
    assert!(
        !body["references"]
            .as_array()
            .unwrap()
            .contains(&json!(refs[4]))
    );
    for span in spans {
        assert_atomic_rows(&path(directory.path(), "flow", &id), &span);
    }
    owner.close().await;
}

#[tokio::test]
async fn a_real_journal_batch_rejection_leaves_no_partial_compaction_start() {
    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let file = path(directory.path(), "chat", &id);
    // The accepted codec already drops message bodies from the next freeze, so this
    // start batch keeps exactly two physical bodies: the marker re-freezes the r2 input
    // verbatim, and the summary repeats the adopted answer blocks verbatim. The r2 input
    // stays at 480_000 because its own admission row already carries it twice (input
    // record plus user message); the answer carries the cap instead. Each source request
    // fits a Journal row, the two bodies together exceed its real 1 MiB line, so the
    // rejection lands before any summary dispatch.
    let answer = "a".repeat(650_000);
    let input = "u".repeat(480_000);
    let protocol = Arc::new(Script::new(vec![Ok(text(&answer))]));
    let owner = server(
        directory.path(),
        channel("chat", false),
        protocol.clone(),
        250_000,
        Arc::new(|_| Decision::Allow),
        Arc::new(Mutex::new(Vec::new())),
    );
    let session = open(&owner, "chat", &id).await;
    assert_eq!(
        wait(&session.submit("r1", "first").unwrap()).await["status"],
        "completed"
    );
    let before = records(&file);
    assert_eq!(
        wait(&session.submit("r2", &input).unwrap()).await,
        json!({"status": "failed", "code": "record-too-large"})
    );
    let saved = records(&file);
    assert!(spans(&saved).is_empty());
    assert!(
        !saved
            .iter()
            .any(|(key, request)| key.starts_with("request:")
                && (request["compactionAttempted"] == true
                    || request["purpose"] == "summary"
                    || request.get("replaces").is_some()))
    );
    // Measured on this journal: the r2 freeze on its own still fits one row, and the
    // answer blocks the summary repeats push the start line over the real cap.
    let mut frozen = None;
    for (key, value) in &saved {
        let repeated = value["messages"].as_array().is_some_and(|messages| {
            messages
                .iter()
                .any(|message| message["content"].as_str() == Some(input.as_str()))
        });
        if key.starts_with("request:") && value["purpose"] == "answer" && repeated {
            frozen = Some(value);
        }
    }
    let marker = serde_json::to_vec(frozen.expect("the r2 freeze is on disk"))
        .unwrap()
        .len();
    assert!(
        marker < 1024 * 1024,
        "the source freeze still fits one Journal row"
    );
    assert!(
        marker + answer.len() > 1024 * 1024,
        "the start batch repeats the answer blocks, so it exceeds the row cap"
    );
    for (key, value) in before {
        if key.starts_with("message:") || key.starts_with("request:") {
            assert_eq!(saved[&key], value);
        }
    }
    assert_eq!(protocol.requests().len(), 1);
    owner.close().await;
    let cold_protocol = Arc::new(Script::default());
    let cold = server(
        directory.path(),
        channel("chat", false),
        cold_protocol.clone(),
        250_000,
        Arc::new(|_| Decision::Allow),
        Arc::new(Mutex::new(Vec::new())),
    );
    let restored = open(&cold, "chat", &id).await;
    let bytes = std::fs::read(&file).unwrap();
    assert_eq!(
        wait(&restored.submit("r2", "retry").unwrap()).await["code"],
        "record-too-large"
    );
    assert_eq!(std::fs::read(&file).unwrap(), bytes);
    assert!(cold_protocol.requests().is_empty());
    cold.close().await;
}

#[tokio::test]
async fn estimate_equal_to_budget_and_a_window_without_input_room_are_rejected() {
    let _clock = CLOCK_USE.read().await;
    let channel = || {
        define_generation_channel(GenerationChannel {
            name: "gen".into(),
            version: "1".into(),
            model: "prov/text".into(),
            ..Default::default()
        })
        .unwrap()
        .into()
    };
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Script::new(vec![Ok(text("done"))]));
    let owner = server(
        directory.path(),
        channel(),
        protocol.clone(),
        6000,
        Arc::new(|_| Decision::Allow),
        Arc::new(Mutex::new(Vec::new())),
    );
    let session = open(&owner, "gen", &uuid::Uuid::new_v4().to_string()).await;
    assert_eq!(
        wait(&session.submit("r1", "question").unwrap()).await["status"],
        "completed"
    );
    let payload = &protocol.requests()[0]["payload"];
    let wire = json!({"messages": payload["messages"]});
    let estimate = serde_json::to_vec(&wire).unwrap().len().div_ceil(3) as u64;
    owner.close().await;
    for window in [estimate + 200, 200, 199] {
        let directory = tempfile::tempdir().unwrap();
        let protocol = Arc::new(Script::default());
        let owner = server(
            directory.path(),
            channel(),
            protocol.clone(),
            window,
            Arc::new(|_| Decision::Allow),
            Arc::new(Mutex::new(Vec::new())),
        );
        let session = open(&owner, "gen", &uuid::Uuid::new_v4().to_string()).await;
        assert_eq!(
            wait(&session.submit("r1", "question").unwrap()).await,
            json!({"status": "failed", "code": "context-budget", "retryable": false})
        );
        assert!(protocol.requests().is_empty());
        owner.close().await;
    }
}

#[tokio::test]
async fn compacted_p1_page_and_mixed_batch_reauthorize_and_continue_after_cold_reopen() {
    use std::sync::atomic::AtomicUsize;

    let _clock = CLOCK_USE.read().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();

    let full_report = format!("REPORT_HEAD_{}_REPORT_TAIL", "R".repeat(9200));
    let report_for_model = full_report.clone();
    let executions = Arc::new(AtomicUsize::new(0));
    let format_calls = Arc::new(AtomicUsize::new(0));
    let other_calls = Arc::new(AtomicUsize::new(0));

    let make_tools =
        |exec_c: Arc<AtomicUsize>, fmt_c: Arc<AtomicUsize>, other_c: Arc<AtomicUsize>| {
            let rep = report_for_model.clone();
            let fetch = define_tool(ToolDefinition {
                name: "fetch".into(),
                description: "Produce a long formatted report.".into(),
                parameters: json!({"type": "object"}),
                parse: Some(Arc::new(|args| {
                    let mut prepared = args.clone();
                    prepared["normalized"] = json!(true);
                    Ok(prepared)
                })),
                execute: Arc::new(move |_| {
                    let c = Arc::clone(&exec_c);
                    Box::pin(async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        Ok(json!({"code": 42}))
                    })
                }),
                to_model: Some(Arc::new(move |_| {
                    fmt_c.fetch_add(1, Ordering::SeqCst);
                    Ok(rep.clone())
                })),
                sources: vec!["documents".into()],
                replay: Replay::Safe,
            })
            .unwrap();
            let other = define_tool(ToolDefinition {
                name: "other".into(),
                description: "Ordinary tool mixed with read_artifact.".into(),
                parameters: json!({"type": "object"}),
                parse: None,
                execute: Arc::new(move |_| {
                    let c = Arc::clone(&other_c);
                    Box::pin(async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        Ok(json!({"ok": true}))
                    })
                }),
                to_model: None,
                sources: vec!["aux".into()],
                replay: Replay::Safe,
            })
            .unwrap();
            vec![fetch, other]
        };

    #[derive(Default)]
    struct AuthState {
        deny_read_op: AtomicBool,
        deny_resource: AtomicBool,
        unknown_resource: AtomicBool,
    }
    let auth_state = Arc::new(AuthState::default());
    let make_authorize = |st: Arc<AuthState>| -> Authorize {
        Arc::new(move |access: &Value| {
            if access["action"] != "read" {
                return Decision::Allow;
            }
            let name = access["tool"]["name"].as_str().unwrap_or_default();
            if name == "read_artifact"
                && st.deny_read_op.load(Ordering::SeqCst)
                && access["sources"] == json!(["documents"])
            {
                return Decision::Deny;
            }
            if name == "fetch" && access["tool"]["arguments"]["resource"] == "compacted-secret" {
                if st.unknown_resource.load(Ordering::SeqCst) {
                    return Decision::Unknown;
                }
                if st.deny_resource.load(Ordering::SeqCst) {
                    return Decision::Deny;
                }
            }
            Decision::Allow
        })
    };

    let make_channel = || {
        define_interactive_channel(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Compact p1 test.".into(),
            tools: Some(vec!["fetch".into(), "other".into()]),
            ..Default::default()
        })
        .unwrap()
        .into()
    };

    // 阶段 1：首轮调用 fetch 产 p1，第二轮用混合批 [other, read_artifact(首成功页)]，
    // 第三轮用大用户消息触发真实 W-05 压缩并采用替换请求。
    #[derive(Default)]
    struct DynState {
        step: usize,
        p1: String,
        prefix: String,
        collected: String,
        next_offset: usize,
        requests: Vec<Value>,
    }
    let dyn_state = Arc::new(Mutex::new(DynState::default()));

    struct DynProtocol(Arc<Mutex<DynState>>, String);
    #[async_trait]
    impl Protocol for DynProtocol {
        async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
            let mut st = self.0.lock().unwrap();
            st.requests.push(request.clone());
            let msgs = request["payload"]["messages"].as_array().unwrap();
            let is_summary = msgs
                .get(1)
                .and_then(|m| m["content"].as_str())
                .is_some_and(|s| s.starts_with("Historical source only;"));
            let outcome = if is_summary {
                text(&summary())
            } else if self.1 == "phase1" {
                st.step += 1;
                match st.step {
                    1 => call("fetch", r#"{"resource":"compacted-secret"}"#),
                    2 => {
                        let receipt = msgs
                            .iter()
                            .rev()
                            .find(|m| m["role"] == "tool" && m["name"] == "fetch")
                            .unwrap()["content"]
                            .as_str()
                            .unwrap();
                        let marker = "\n[truncated model text; source=projection]\n";
                        let cut = receipt.find(marker).unwrap();
                        st.prefix = receipt[..cut].to_owned();
                        let tail = &receipt[cut + marker.len()..];
                        let args: Value = serde_json::from_str(
                            tail.strip_prefix("read_artifact(")
                                .unwrap()
                                .strip_suffix(')')
                                .unwrap(),
                        )
                        .unwrap();
                        st.p1 = args["artifactRef"].as_str().unwrap().to_owned();
                        st.next_offset = args["offset"].as_u64().unwrap() as usize;
                        // 混合批：普通工具 + read_artifact 首成功页。
                        json!({
                            "type": "result",
                            "text": "",
                            "stop": "tools",
                            "toolCalls": [
                                {"id": "mix_0", "name": "other", "arguments": r#"{"k":1}"#},
                                {"id": "mix_1", "name": "read_artifact", "arguments": json!({"artifactRef": st.p1, "offset": st.next_offset, "limit": 256}).to_string()},
                            ],
                        })
                    }
                    3 => {
                        let page_msg = msgs
                            .iter()
                            .rev()
                            .find(|m| m["role"] == "tool" && m["name"] == "read_artifact")
                            .unwrap();
                        let page: Value =
                            serde_json::from_str(page_msg["content"].as_str().unwrap()).unwrap();
                        assert_eq!(page["artifactRef"], st.p1);
                        assert_eq!(page["done"], false);
                        st.collected.push_str(page["text"].as_str().unwrap());
                        st.next_offset = page["nextOffset"].as_u64().unwrap() as usize;
                        text("turn1-complete")
                    }
                    _ => text("turn2-after-compaction"),
                }
            } else {
                // phase2：冷开重开后，沿原 p1 从 next_offset 续读到 done=true。
                let last = msgs.last().unwrap();
                if last["role"] == "tool" && last["name"] == "read_artifact" {
                    let page: Value =
                        serde_json::from_str(last["content"].as_str().unwrap()).unwrap();
                    assert_eq!(page["artifactRef"], st.p1);
                    st.collected.push_str(page["text"].as_str().unwrap());
                    st.next_offset = page["nextOffset"].as_u64().unwrap() as usize;
                    if page["done"] == true {
                        text("cold-continued-done")
                    } else {
                        call(
                            "read_artifact",
                            &json!({"artifactRef": st.p1, "offset": st.next_offset, "limit": 8192})
                                .to_string(),
                        )
                    }
                } else {
                    call(
                        "read_artifact",
                        &json!({"artifactRef": st.p1, "offset": st.next_offset, "limit": 8192})
                            .to_string(),
                    )
                }
            };
            Ok(Box::pin(futures_util::stream::once(
                async move { Ok(outcome) },
            )))
        }
    }

    // 窗口 4200 (input budget 4000)：turn1 已含 ~8KB fetch 回执 + 混合批回执，turn2 触发真实 W-05 压缩。
    let owner1 = AgentServer::create(ServerOptions {
        data_dir: directory.path().into(),
        channels: vec![make_channel()],
        providers: vec![provider(4200)],
        authorize: make_authorize(Arc::clone(&auth_state)),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::new(DynProtocol(
            Arc::clone(&dyn_state),
            "phase1".into(),
        ))),
        mcp_sources: Vec::new(),
        registered_tools: make_tools(
            Arc::clone(&executions),
            Arc::clone(&format_calls),
            Arc::clone(&other_calls),
        ),
    })
    .unwrap();
    let session1 = open(&owner1, "chat", &id).await;
    assert_eq!(
        wait(&session1.submit("r1", "start").unwrap()).await["status"],
        "completed"
    );
    let pad_input = format!("trigger compaction {}", "w".repeat(4500));
    assert_eq!(
        wait(&session1.submit("r2", &pad_input).unwrap()).await["status"],
        "completed"
    );

    let file = path(directory.path(), "chat", &id);
    let saved = records(&file);
    let adopted_spans = spans(&saved);
    assert!(
        !adopted_spans.is_empty(),
        "real W-05 compaction span must be adopted"
    );
    assert!(
        adopted_spans
            .iter()
            .any(|span| span["replacement"].is_string()),
        "compaction must adopt replacement request: {adopted_spans:?}"
    );
    // 验证公开历史中混合批配对完整保留（assistant toolCalls 与 tool 回执逐一配对）。
    let pub_msgs = session1
        .messages(MessageQuery {
            limit: Some(200),
            ..Default::default()
        })
        .unwrap()["messages"]
        .as_array()
        .unwrap()
        .clone();
    let mut open_calls: BTreeMap<String, String> = BTreeMap::new();
    for msg in &pub_msgs {
        if msg["role"] == "assistant" {
            assert!(open_calls.is_empty(), "pairing broken before assistant");
            for tc in msg["toolCalls"].as_array().into_iter().flatten() {
                open_calls.insert(
                    tc["callRef"].as_str().unwrap().to_owned(),
                    tc["name"].as_str().unwrap().to_owned(),
                );
            }
        } else if msg["role"] == "tool" {
            let removed = open_calls
                .remove(msg["callRef"].as_str().unwrap())
                .expect("tool receipt must pair with prior assistant call");
            assert_eq!(removed, msg["name"].as_str().unwrap());
        }
    }
    assert!(
        open_calls.is_empty(),
        "all mixed batch calls must be paired"
    );
    let main_cid = saved["conversation:main"]["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    owner1.close().await;

    // 丢弃可能存在的派生索引目录并冷开重开（phase2）。
    let index_dir = directory.path().join("chat").join(format!("{id}.index"));
    if index_dir.exists() {
        let _ = std::fs::remove_dir_all(&index_dir);
    }
    let owner2 = AgentServer::create(ServerOptions {
        data_dir: directory.path().into(),
        channels: vec![make_channel()],
        providers: vec![provider(12_000)],
        authorize: make_authorize(Arc::clone(&auth_state)),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(Arc::new(DynProtocol(
            Arc::clone(&dyn_state),
            "phase2".into(),
        ))),
        mcp_sources: Vec::new(),
        registered_tools: make_tools(
            Arc::clone(&executions),
            Arc::clone(&format_calls),
            Arc::clone(&other_calls),
        ),
    })
    .unwrap();
    let cold = owner2
        .open_session("chat", &id, json!({"namespace": "test", "id": "alice"}))
        .await
        .unwrap();

    // 冷开重开后沿原 p1 续读到末尾，原业务工具与 formatter 零重跑！
    assert_eq!(
        wait(&cold.submit("r3", "continue reading").unwrap()).await,
        json!({"status": "completed", "output": "cold-continued-done"})
    );
    assert_eq!(executions.load(Ordering::SeqCst), 1, "业务工具零重跑");
    assert_eq!(format_calls.load(Ordering::SeqCst), 1, "formatter 零重跑");
    assert_eq!(
        other_calls.load(Ordering::SeqCst),
        1,
        "混合批普通工具零重跑"
    );
    {
        let st = dyn_state.lock().unwrap();
        assert_eq!(
            format!("{}{}", st.prefix, st.collected),
            full_report,
            "压缩并冷开续读后完整展示正文必须逐字节还原"
        );
    }

    // 压缩 + 冷开后：仅撤 read_artifact 操作权 -> 历史、事实读取与新提交均 403，零 provider 发送。
    let reqs_before = dyn_state.lock().unwrap().requests.len();
    auth_state.deny_read_op.store(true, Ordering::SeqCst);
    assert_eq!(
        cold.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        cold.tool_facts(solaris_agent::ToolFactsQuery {
            request_id: "r1",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap_err()
        .code,
        "forbidden"
    );
    let op_denied = wait(&cold.submit("r4-op", "after op deny").unwrap()).await;
    assert_eq!(op_denied["status"], "failed");
    assert_eq!(op_denied["code"], "forbidden");
    assert_eq!(
        dyn_state.lock().unwrap().requests.len(),
        reqs_before,
        "失权零 provider 发送"
    );
    auth_state.deny_read_op.store(false, Ordering::SeqCst);

    // 仅撤原生产者特定资源 -> 历史、事实读取与新提交均 403，零 provider 发送。
    auth_state.deny_resource.store(true, Ordering::SeqCst);
    assert_eq!(
        cold.messages(MessageQuery::default()).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(
        cold.tool_facts(solaris_agent::ToolFactsQuery {
            request_id: "r1",
            conversation_id: Some(&main_cid),
            ..Default::default()
        })
        .unwrap_err()
        .code,
        "forbidden"
    );
    let res_denied = wait(&cold.submit("r4-res", "after res deny").unwrap()).await;
    assert_eq!(res_denied["status"], "failed");
    assert_eq!(res_denied["code"], "forbidden");
    assert_eq!(
        dyn_state.lock().unwrap().requests.len(),
        reqs_before,
        "失权零 provider 发送"
    );

    // 原资源授权不明 -> 503 / blocked，零 provider 发送。
    auth_state.unknown_resource.store(true, Ordering::SeqCst);
    assert_eq!(
        cold.messages(MessageQuery::default()).unwrap_err().code,
        "authorization-unavailable"
    );
    let res_unknown = wait(&cold.submit("r4-unk", "after unknown").unwrap()).await;
    assert_eq!(res_unknown["status"], "blocked");
    assert_eq!(
        dyn_state.lock().unwrap().requests.len(),
        reqs_before,
        "授权不明零 provider 发送"
    );
    owner2.close().await;
}
