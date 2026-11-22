//! S6: real AgentServer fixed tool groups, ordered receipts, and dispatch/stop boundaries.

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Clock, Decision, Delegation, Error,
    Execute, InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay, ServerOptions,
    Session, Submission, ToolDefinition, WorkflowChannel, WorkflowConfiguration, define_delegation,
    define_interactive_channel, define_loop_channel, define_workflow_channel, use_clock,
};
use tokio::sync::{Semaphore, watch};
use uuid::Uuid;

static SERIAL: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));
const WAIT: Duration = Duration::from_secs(5);

type SessionSlot = Arc<Mutex<Weak<Session>>>;

fn text(value: &str) -> Value {
    json!({"type": "result", "text": value, "stop": "stop"})
}

fn tools(calls: Vec<(&str, Value)>) -> Value {
    raw_tools(
        calls
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value.to_string()))
            .collect(),
    )
}

fn raw_tools(calls: Vec<(String, String)>) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls":
        calls.into_iter().enumerate().map(|(index, (name, arguments))| json!({
            "id": format!("call_{index}"), "name": name, "arguments": arguments,
        })).collect::<Vec<_>>()})
}

fn echo_calls(count: usize) -> Value {
    tools((0..count).map(|n| ("echo", json!({"n": n}))).collect())
}

fn child_end() -> Value {
    tools(vec![("end", json!({"answer": "child done"}))])
}

struct Script {
    events: Mutex<VecDeque<Value>>,
    requests: Mutex<Vec<Value>>,
    child_events: Mutex<VecDeque<Value>>,
    before_main: Mutex<Option<Arc<dyn Fn(&Value) + Send + Sync>>>,
}

impl Script {
    fn new(events: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            events: Mutex::new(events.into()),
            requests: Mutex::new(Vec::new()),
            child_events: Mutex::new(VecDeque::new()),
            before_main: Mutex::new(None),
        })
    }

    fn main_calls(&self) -> usize {
        self.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| !is_child(request))
            .count()
    }
}

fn is_child(request: &Value) -> bool {
    request["payload"]["messages"][0]["content"]
        .as_str()
        .unwrap_or_default()
        .contains("Child probe.")
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let child = is_child(&request);
        if !child {
            let before = self.before_main.lock().unwrap().clone();
            if let Some(before) = before {
                before(&request);
            }
        }
        self.requests.lock().unwrap().push(request);
        let event = if child {
            self.child_events
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(child_end)
        } else {
            self.events
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| text("done"))
        };
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(event) },
        )))
    }
}

fn provider() -> Value {
    json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 1_000_000, "maxOutputTokens": 512}]})
}

fn allow() -> Authorize {
    Arc::new(|_| Decision::Allow)
}

fn tool(execute: Execute) -> ToolDefinition {
    ToolDefinition {
        name: "echo".into(),
        description: "Echo a number.".into(),
        parameters: json!({"type": "object", "properties": {"n": {"type": "integer"}}, "required": ["n"]}),
        parse: None,
        execute,
        to_model: None,
        sources: vec!["notes".into()],
        replay: Replay::Unsafe,
    }
}

fn ordinary(executed: Arc<Mutex<Vec<Value>>>) -> Execute {
    Arc::new(move |context| {
        executed.lock().unwrap().push(context.clone());
        Box::pin(async move { Ok(context["arguments"].clone()) })
    })
}

fn channel(limit: Option<u64>, delegated: bool) -> Channel {
    let delegation = delegated.then(|| {
        define_delegation(Delegation {
            max_generation: 1,
            max_children: 4,
            targets: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: "Child probe.".into(),
                tools: Some(vec!["echo".into()]),
                end: Some(json!({"type": "object"})),
                ..Default::default()
            }],
        })
        .unwrap()
    });
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["echo".into()]),
        max_concurrent_tools: limit,
        delegation,
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn server(
    directory: &Path,
    channel: Channel,
    protocol: Arc<Script>,
    tool: ToolDefinition,
    authorize: Authorize,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: directory.to_path_buf(),
        channels: vec![channel],
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: vec![tool],
    })
    .unwrap()
}

async fn session(server: &AgentServer, id: &str) -> Arc<Session> {
    server
        .create_session(
            "chat",
            id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap()
}

async fn finished(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait())
        .await
        .expect("input must settle")
}

fn messages(session: &Session) -> Vec<Value> {
    session.messages(Default::default()).unwrap()["messages"]
        .as_array()
        .unwrap()
        .clone()
}

fn receipts(session: &Session) -> Vec<Value> {
    messages(session)
        .into_iter()
        .filter(|message| message["role"] == "tool")
        .collect()
}

fn rows(directory: &Path, id: &str) -> Vec<Value> {
    std::fs::read_to_string(directory.join("chat").join(format!("{id}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn calls(directory: &Path, session: &Session) -> Vec<Value> {
    let mut records = HashMap::new();
    for row in rows(directory, session.session_id()) {
        for change in row["changes"].as_array().unwrap() {
            if change["id"].as_str().unwrap().starts_with("call:") {
                records.insert(
                    change["value"]["callRef"].as_str().unwrap().to_owned(),
                    change["value"].clone(),
                );
            }
        }
    }
    messages(session)
        .iter()
        .filter(|message| message["role"] == "assistant")
        .flat_map(|message| message["toolCalls"].as_array().into_iter().flatten())
        .map(|call| records[call["callRef"].as_str().unwrap()].clone())
        .collect()
}

fn assert_pairing(session: &Session, count: usize) {
    let messages = messages(session);
    let declared = messages
        .iter()
        .flat_map(|message| message["toolCalls"].as_array().into_iter().flatten())
        .map(|call| call["callRef"].clone())
        .collect::<Vec<_>>();
    let actual = receipts(session)
        .iter()
        .map(|message| message["callRef"].clone())
        .collect::<Vec<_>>();
    assert_eq!(declared.len(), count);
    assert_eq!(actual, declared);
    for pair in messages.windows(2) {
        assert_eq!(
            pair[0]["index"].as_u64().unwrap() + 1,
            pair[1]["index"].as_u64().unwrap()
        );
    }
}

struct Gate {
    started: watch::Sender<bool>,
    returned: watch::Sender<bool>,
    release: Semaphore,
}

impl Gate {
    fn new() -> Self {
        Self {
            started: watch::channel(false).0,
            returned: watch::channel(false).0,
            release: Semaphore::new(0),
        }
    }
    async fn wait(flag: &watch::Sender<bool>) {
        let mut rx = flag.subscribe();
        tokio::time::timeout(WAIT, async {
            while !*rx.borrow_and_update() {
                rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();
    }
    async fn started(&self) {
        Self::wait(&self.started).await;
    }
    async fn returned(&self) {
        Self::wait(&self.returned).await;
    }
    fn open(&self) {
        self.release.add_permits(1);
    }
}

struct Probe {
    gates: Vec<Gate>,
    contexts: Mutex<Vec<Value>>,
    receipts_at_start: Mutex<Vec<usize>>,
    active: AtomicUsize,
    peak: AtomicUsize,
    dropped: AtomicUsize,
    session: SessionSlot,
}

struct Active(Arc<Probe>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
        self.0.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

impl Probe {
    fn new(count: usize) -> Arc<Self> {
        Arc::new(Self {
            gates: (0..count).map(|_| Gate::new()).collect(),
            contexts: Mutex::new(Vec::new()),
            receipts_at_start: Mutex::new(Vec::new()),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            dropped: AtomicUsize::new(0),
            session: Arc::new(Mutex::new(Weak::new())),
        })
    }
    fn bind(&self, session: &Arc<Session>) {
        *self.session.lock().unwrap() = Arc::downgrade(session);
    }
    fn started(&self) -> usize {
        self.contexts.lock().unwrap().len()
    }
    fn execute(self: &Arc<Self>) -> Execute {
        let probe = Arc::clone(self);
        Arc::new(move |context| {
            let n = context["arguments"]["n"].as_u64().unwrap() as usize;
            probe.contexts.lock().unwrap().push(context);
            let count = probe
                .session
                .lock()
                .unwrap()
                .upgrade()
                .and_then(|session| session.messages(Default::default()).ok())
                .and_then(|view| {
                    view["messages"].as_array().map(|messages| {
                        messages
                            .iter()
                            .filter(|message| message["role"] == "tool")
                            .count()
                    })
                })
                .unwrap_or(0);
            probe.receipts_at_start.lock().unwrap().push(count);
            let probe = Arc::clone(&probe);
            Box::pin(async move {
                let active = probe.active.fetch_add(1, Ordering::SeqCst) + 1;
                probe.peak.fetch_max(active, Ordering::SeqCst);
                let _active = Active(Arc::clone(&probe));
                probe.gates[n].started.send_replace(true);
                probe.gates[n].release.acquire().await.unwrap().forget();
                probe.gates[n].returned.send_replace(true);
                Ok(json!({"n": n}))
            })
        })
    }
}

#[tokio::test]
async fn five_calls_overlap_only_inside_fixed_pairs_and_receipts_keep_model_order() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(5);
    let protocol = Script::new(vec![echo_calls(5), text("done")]);
    let server = server(
        directory.path(),
        channel(Some(2), false),
        protocol.clone(),
        tool(probe.execute()),
        allow(),
    );
    let session = session(&server, &Uuid::new_v4().to_string()).await;
    probe.bind(&session);
    let submission = session.submit("r1", "question").unwrap();
    probe.gates[0].started().await;
    probe.gates[1].started().await;
    assert_eq!(probe.started(), 2);
    probe.gates[1].open();
    probe.gates[1].returned().await;
    assert!(receipts(&session).is_empty());
    assert_eq!(probe.started(), 2, "no refill from the next group");
    probe.gates[0].open();
    probe.gates[2].started().await;
    probe.gates[3].started().await;
    assert_eq!(receipts(&session).len(), 2);
    probe.gates[3].open();
    probe.gates[3].returned().await;
    assert_eq!(probe.started(), 4);
    assert_eq!(receipts(&session).len(), 2);
    probe.gates[2].open();
    probe.gates[4].started().await;
    probe.gates[4].open();
    assert_eq!(finished(&submission).await["status"], "completed");
    assert_eq!(probe.peak.load(Ordering::SeqCst), 2);
    assert_eq!(*probe.receipts_at_start.lock().unwrap(), [0, 0, 2, 2, 4]);
    assert_eq!(protocol.main_calls(), 2);
    assert_pairing(&session, 5);
    let records = calls(directory.path(), &session);
    assert!(
        records
            .iter()
            .all(|call| call["status"] == "succeeded" && call["dispatchStarted"] == true)
    );
    let dispatch_sizes = rows(directory.path(), session.session_id())
        .iter()
        .map(|row| {
            row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|change| {
                    change["value"]["status"] == "running"
                        && change["value"]["dispatchStarted"] == true
                })
                .count()
        })
        .filter(|count| *count > 0)
        .collect::<Vec<_>>();
    assert_eq!(
        dispatch_sizes,
        [2, 2, 1],
        "one real dispatch append per fixed group"
    );
    server.close().await;
}

#[tokio::test]
async fn omitted_and_explicit_one_keep_the_original_serial_path() {
    let _serial = SERIAL.lock().await;
    for limit in [None, Some(1)] {
        let directory = tempfile::tempdir().unwrap();
        let probe = Probe::new(2);
        let server = server(
            directory.path(),
            channel(limit, false),
            Script::new(vec![echo_calls(2)]),
            tool(probe.execute()),
            allow(),
        );
        let session = session(&server, &Uuid::new_v4().to_string()).await;
        probe.bind(&session);
        let submission = session.submit("r1", "question").unwrap();
        probe.gates[0].started().await;
        assert_eq!(probe.started(), 1);
        probe.gates[0].open();
        probe.gates[1].started().await;
        assert_eq!(*probe.receipts_at_start.lock().unwrap(), [0, 1]);
        probe.gates[1].open();
        assert_eq!(finished(&submission).await["status"], "completed");
        assert_eq!(probe.peak.load(Ordering::SeqCst), 1);
        assert!(
            calls(directory.path(), &session)
                .iter()
                .all(|call| call.get("dispatchStarted").is_none())
        );
        assert_pairing(&session, 2);
        server.close().await;
    }
}

#[tokio::test]
async fn authorization_unknown_preserves_prior_results_and_closes_the_rest_without_dispatch() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let accesses = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&accesses);
    let authorize: Authorize = Arc::new(move |access| {
        if access["action"] == "execute" && access["tool"]["name"] == "echo" {
            observed.lock().unwrap().push(access.clone());
            match access["tool"]["arguments"]["n"].as_u64().unwrap() {
                3 => Decision::Deny,
                4 => Decision::Unknown,
                _ => Decision::Allow,
            }
        } else {
            Decision::Allow
        }
    });
    let mut definition = tool(ordinary(Arc::clone(&executed)));
    definition.parse = Some(Arc::new(|value| {
        let n = value["n"].as_u64().ok_or_else(|| Error::new("bad", 400))?;
        Ok(json!({"n": n, "resource": format!("prepared/{n}")}))
    }));
    let protocol = Script::new(vec![
        echo_calls(1),
        raw_tools(vec![
            ("echo".into(), r#"{"n":2}"#.into()),
            ("echo".into(), "invalid json".into()),
            ("echo".into(), r#"{"n":3}"#.into()),
            ("missing".into(), "{}".into()),
            ("echo".into(), r#"{"n":4}"#.into()),
            ("echo".into(), r#"{"n":5}"#.into()),
        ]),
    ]);
    let server = server(
        directory.path(),
        channel(Some(5), false),
        protocol.clone(),
        definition,
        authorize,
    );
    let session = session(&server, &Uuid::new_v4().to_string()).await;
    let view = finished(&session.submit("r1", "question").unwrap()).await;
    assert_eq!(view["status"], "blocked");
    assert_eq!(view["code"], "authorization-unavailable");
    assert_eq!(executed.lock().unwrap().len(), 1);
    assert_eq!(
        executed.lock().unwrap()[0]["arguments"],
        json!({"n": 0, "resource": "prepared/0"})
    );
    let records = calls(directory.path(), &session);
    let actual = records
        .iter()
        .map(|call| {
            (
                call["status"].as_str().unwrap(),
                call["error"]["code"].as_str().unwrap_or(""),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        [
            ("succeeded", ""),
            ("not-executed", "authorization-unavailable"),
            ("failed", "invalid-arguments"),
            ("not-executed", "forbidden"),
            ("not-executed", "tool-not-allowed"),
            ("not-executed", "authorization-unavailable"),
            ("not-executed", "authorization-unavailable"),
        ]
    );
    for (index, n) in [(1, 2), (3, 3), (5, 4)] {
        assert_eq!(
            records[index]["prepared"],
            json!({"n": n, "resource": format!("prepared/{n}")})
        );
    }
    assert!(records[2]["prepared"].is_null());
    assert!(records[6]["prepared"].is_null());
    let accesses = accesses.lock().unwrap().clone();
    assert_eq!(accesses.len(), 4);
    for access in accesses {
        assert_eq!(access["sources"], json!(["notes"]));
        let n = access["tool"]["arguments"]["n"].as_u64().unwrap();
        assert_eq!(
            access["tool"]["arguments"]["resource"],
            format!("prepared/{n}")
        );
    }
    assert_eq!(protocol.main_calls(), 2);
    assert_pairing(&session, 7);
    server.close().await;
}

#[tokio::test]
async fn a_tool_error_does_not_discard_its_sibling_or_let_rejections_overtake_results() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(2);
    let execute = probe.execute();
    let wrapped: Execute = Arc::new(move |context| {
        let n = context["arguments"]["n"].as_u64().unwrap();
        let result = execute(context);
        Box::pin(async move {
            let value = result.await?;
            if n == 0 {
                Err(Error::new("ordinary-failed", 500))
            } else {
                Ok(value)
            }
        })
    });
    let authorize: Authorize = Arc::new(|access| {
        if access["action"] == "execute" && access["tool"]["arguments"]["n"] == 2 {
            Decision::Deny
        } else {
            Decision::Allow
        }
    });
    let protocol = Script::new(vec![raw_tools(vec![
        ("echo".into(), r#"{"n":0}"#.into()),
        ("echo".into(), r#"{"n":1}"#.into()),
        ("echo".into(), r#"{"n":2}"#.into()),
        ("echo".into(), "invalid".into()),
    ])]);
    let server = server(
        directory.path(),
        channel(Some(4), false),
        protocol,
        tool(wrapped),
        authorize,
    );
    let session = session(&server, &Uuid::new_v4().to_string()).await;
    probe.bind(&session);
    let submission = session.submit("r1", "question").unwrap();
    probe.gates[0].started().await;
    probe.gates[1].started().await;
    assert!(
        receipts(&session).is_empty(),
        "prepared deny/invalid remain in memory until group settles"
    );
    probe.gates[1].open();
    probe.gates[1].returned().await;
    assert!(receipts(&session).is_empty());
    probe.gates[0].open();
    assert_eq!(finished(&submission).await["status"], "completed");
    let records = calls(directory.path(), &session);
    assert_eq!(records[0]["error"]["code"], "ordinary-failed");
    assert_eq!(records[1]["status"], "succeeded");
    assert_eq!(records[2]["error"]["code"], "forbidden");
    assert_eq!(records[2]["prepared"], json!({"n": 2}));
    assert_eq!(records[3]["error"]["code"], "invalid-arguments");
    assert_pairing(&session, 4);
    server.close().await;
}

/// Polling the real public cancel once commits the stop and reaches its driver join.
/// The callback cannot await its own driver; dropping only the local join is deliberate.
fn cancel_from_callback(slot: &SessionSlot) {
    let session = slot.lock().unwrap().upgrade().unwrap();
    let outcome = session.cancel(CancelOptions::default()).now_or_never();
    assert!(
        outcome.is_none(),
        "cancel has committed and is waiting for this driver"
    );
}

#[tokio::test]
async fn synchronous_authorization_cancel_takes_priority_over_allow_deny_and_unknown() {
    let _serial = SERIAL.lock().await;
    for decision in [Decision::Allow, Decision::Deny, Decision::Unknown] {
        let directory = tempfile::tempdir().unwrap();
        let slot: SessionSlot = Arc::new(Mutex::new(Weak::new()));
        let captured = Arc::clone(&slot);
        let executed = Arc::new(Mutex::new(Vec::new()));
        let authorize: Authorize = Arc::new(move |access| {
            if access["action"] == "execute" && access["tool"]["name"] == "echo" {
                cancel_from_callback(&captured);
                decision
            } else {
                Decision::Allow
            }
        });
        let server = server(
            directory.path(),
            channel(Some(2), false),
            Script::new(vec![echo_calls(5)]),
            tool(ordinary(Arc::clone(&executed))),
            authorize,
        );
        let session = session(&server, &Uuid::new_v4().to_string()).await;
        *slot.lock().unwrap() = Arc::downgrade(&session);
        let view = finished(&session.submit("r1", "question").unwrap()).await;
        session.when_idle().await.unwrap();
        assert_eq!(view["status"], "cancelled");
        assert!(executed.lock().unwrap().is_empty());
        assert!(
            calls(directory.path(), &session).iter().all(
                |call| call["status"] == "not-executed" && call["error"]["code"] == "cancelled"
            )
        );
        assert_pairing(&session, 5);
        server.close().await;
    }
}

#[tokio::test]
async fn synchronous_first_execute_cancel_prevents_the_remaining_handlers_from_starting() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let slot: SessionSlot = Arc::new(Mutex::new(Weak::new()));
    let captured = Arc::clone(&slot);
    let executed = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&executed);
    let execute: Execute = Arc::new(move |_context| {
        count.fetch_add(1, Ordering::SeqCst);
        cancel_from_callback(&captured);
        Box::pin(async { Ok(json!({"late": true})) })
    });
    let protocol = Script::new(vec![echo_calls(5)]);
    let server = server(
        directory.path(),
        channel(Some(2), false),
        protocol.clone(),
        tool(execute),
        allow(),
    );
    let session = session(&server, &Uuid::new_v4().to_string()).await;
    *slot.lock().unwrap() = Arc::downgrade(&session);
    assert_eq!(
        finished(&session.submit("r1", "question").unwrap()).await["status"],
        "cancelled"
    );
    session.when_idle().await.unwrap();
    assert_eq!(executed.load(Ordering::SeqCst), 1);
    let records = calls(directory.path(), &session);
    assert!(
        records[..2]
            .iter()
            .all(|call| call["status"] == "failed" && call["error"]["code"] == "cancelled")
    );
    assert!(
        records[2..]
            .iter()
            .all(|call| call["status"] == "not-executed")
    );
    assert_eq!(protocol.main_calls(), 1);
    assert_pairing(&session, 5);
    server.close().await;
}

#[tokio::test]
async fn read_artifact_is_a_serial_barrier_between_ordinary_groups() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(4);
    let large = json!({"blob": "r".repeat(10_000)});
    let reference = format!("{:x}", Sha256::digest(serde_json::to_vec(&large).unwrap()));
    let execute = probe.execute();
    let wrapped: Execute = Arc::new(move |context| {
        let n = context["arguments"]["n"].as_u64().unwrap();
        let result = execute(context);
        let large = large.clone();
        Box::pin(async move {
            let value = result.await?;
            Ok(if n == 0 { large } else { value })
        })
    });
    let protocol = Script::new(vec![tools(vec![
        ("echo", json!({"n": 0})),
        ("echo", json!({"n": 1})),
        (
            "read_artifact",
            json!({"artifactRef": reference, "offset": 0, "limit": 20}),
        ),
        ("echo", json!({"n": 2})),
        ("echo", json!({"n": 3})),
    ])]);
    let server = server(
        directory.path(),
        channel(Some(2), false),
        protocol.clone(),
        tool(wrapped),
        allow(),
    );
    let session = session(&server, &Uuid::new_v4().to_string()).await;
    probe.bind(&session);
    let submission = session.submit("r1", "question").unwrap();
    probe.gates[0].started().await;
    probe.gates[1].started().await;
    assert_eq!(probe.started(), 2);
    assert!(receipts(&session).is_empty());
    probe.gates[1].open();
    probe.gates[0].open();
    probe.gates[2].started().await;
    probe.gates[3].started().await;
    assert_eq!(*probe.receipts_at_start.lock().unwrap(), [0, 0, 3, 3]);
    let current = calls(directory.path(), &session);
    assert_eq!(current[2]["name"], "read_artifact");
    assert_eq!(current[2]["status"], "succeeded");
    assert_eq!(current[2]["dispatchStarted"], true);
    probe.gates[2].open();
    probe.gates[3].open();
    assert_eq!(finished(&submission).await["status"], "completed");
    assert_eq!(probe.peak.load(Ordering::SeqCst), 2);
    assert_eq!(protocol.main_calls(), 2);
    assert_pairing(&session, 5);
    server.close().await;
}

#[tokio::test]
async fn conversation_create_is_a_single_barrier_and_marks_only_its_current_call_started() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(2);
    let protocol = Script::new(vec![tools(vec![
        ("echo", json!({"n": 0})),
        (
            "conversation_create",
            json!({"key": "child", "target": "probe", "material": "inspect"}),
        ),
        ("echo", json!({"n": 1})),
    ])]);
    let server = server(
        directory.path(),
        channel(Some(2), true),
        protocol.clone(),
        tool(probe.execute()),
        allow(),
    );
    let session = session(&server, &Uuid::new_v4().to_string()).await;
    probe.bind(&session);
    let submission = session.submit("r1", "question").unwrap();
    probe.gates[0].started().await;
    let current = calls(directory.path(), &session);
    assert_eq!(current[0]["dispatchStarted"], true);
    assert_eq!(current[1]["dispatchStarted"], false);
    assert_eq!(current[2]["dispatchStarted"], false);
    probe.gates[0].open();
    probe.gates[1].started().await;
    let current = calls(directory.path(), &session);
    assert_eq!(current[1]["dispatchStarted"], true);
    assert_eq!(current[1]["status"], "succeeded");
    assert_eq!(*probe.receipts_at_start.lock().unwrap(), [0, 2]);
    probe.gates[1].open();
    assert_eq!(finished(&submission).await["status"], "completed");
    assert_eq!(probe.peak.load(Ordering::SeqCst), 1);
    assert_pairing(&session, 3);
    assert_eq!(protocol.main_calls(), 2);
    server.close().await;
}

#[tokio::test]
async fn cancel_in_system_authorization_after_an_ordinary_group_never_creates_or_starts_later_calls()
 {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let slot: SessionSlot = Arc::new(Mutex::new(Weak::new()));
    let captured = Arc::clone(&slot);
    let authorize: Authorize = Arc::new(move |access| {
        if access["action"] == "execute" && access["tool"]["name"] == "conversation_create" {
            assert!(
                access["tool"]["arguments"].is_string(),
                "retain original system raw auth contract"
            );
            cancel_from_callback(&captured);
        }
        Decision::Allow
    });
    let executed = Arc::new(Mutex::new(Vec::new()));
    let protocol = Script::new(vec![tools(vec![
        ("echo", json!({"n": 0})),
        (
            "conversation_create",
            json!({"key": "child", "target": "probe", "material": "inspect"}),
        ),
        ("echo", json!({"n": 1})),
    ])]);
    let server = server(
        directory.path(),
        channel(Some(2), true),
        protocol.clone(),
        tool(ordinary(Arc::clone(&executed))),
        authorize,
    );
    let session = session(&server, &Uuid::new_v4().to_string()).await;
    *slot.lock().unwrap() = Arc::downgrade(&session);
    assert_eq!(
        finished(&session.submit("r1", "question").unwrap()).await["status"],
        "cancelled"
    );
    session.when_idle().await.unwrap();
    assert_eq!(executed.lock().unwrap().len(), 1);
    let current = calls(directory.path(), &session);
    assert_eq!(current[0]["status"], "succeeded");
    assert!(
        current[1..]
            .iter()
            .all(|call| call["status"] == "not-executed" && call["error"]["code"] == "cancelled")
    );
    assert!(
        rows(directory.path(), session.session_id())
            .iter()
            .all(|row| row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .all(|change| !change["id"]
                    .as_str()
                    .unwrap()
                    .starts_with("conversation:child:")))
    );
    assert_eq!(protocol.main_calls(), 1);
    assert_pairing(&session, 3);
    server.close().await;
}

#[tokio::test]
async fn end_mixed_batches_and_complete_batch_quota_reject_before_any_external_call() {
    let _serial = SERIAL.lock().await;
    for quota in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let executed = Arc::new(Mutex::new(Vec::new()));
        let mut channel = channel(Some(2), false);
        if let Channel::Interactive(channel) = &mut channel {
            if quota {
                channel.max_tool_calls = Some(2);
            }
        }
        let steps = if quota {
            vec![echo_calls(3)]
        } else {
            vec![
                tools(vec![("echo", json!({"n": 0})), ("end", json!({}))]),
                text("done"),
            ]
        };
        let protocol = Script::new(steps);
        let server = server(
            directory.path(),
            channel,
            protocol.clone(),
            tool(ordinary(Arc::clone(&executed))),
            allow(),
        );
        let session = session(&server, &Uuid::new_v4().to_string()).await;
        let view = finished(&session.submit("r1", "question").unwrap()).await;
        if quota {
            assert!(executed.lock().unwrap().is_empty());
            assert_eq!(view["code"], "tool-limit");
            assert!(calls(directory.path(), &session).is_empty());
            assert!(
                messages(&session)
                    .iter()
                    .all(|message| message["toolCalls"].is_null())
            );
            assert_eq!(protocol.main_calls(), 1);
        } else {
            assert_eq!(executed.lock().unwrap().len(), 1);
            assert_eq!(view["status"], "completed");
            assert_eq!(view["output"], "done");
            let saved = calls(directory.path(), &session);
            assert!(
                saved
                    .iter()
                    .any(|call| call["name"] == "echo" && call["status"] == "succeeded")
            );
            assert!(saved.iter().any(|call| {
                call["name"] == "end"
                    && call["status"] == "not-executed"
                    && call["error"]["code"] == "tool-not-allowed"
            }));
            assert_pairing(&session, 2);
        }
        server.close().await;
    }
}

#[tokio::test]
async fn real_journal_rejects_the_dispatch_group_without_new_external_effects() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let mut definition = tool(ordinary(Arc::clone(&executed)));
    definition.parse = Some(Arc::new(|value| {
        let n = value["n"].as_u64().unwrap();
        Ok(if n == 0 {
            value.clone()
        } else {
            json!({"n": n, "blob": "p".repeat(60_000)})
        })
    }));
    let second = tools((1..=20).map(|n| ("echo", json!({"n": n}))).collect());
    let protocol = Script::new(vec![echo_calls(1), second]);
    let server = server(
        directory.path(),
        channel(Some(20), false),
        protocol.clone(),
        definition,
        allow(),
    );
    let session = session(&server, &Uuid::new_v4().to_string()).await;
    let view = finished(&session.submit("r1", "question").unwrap()).await;
    assert_eq!(view["status"], "failed");
    assert_eq!(
        view["code"], "record-too-large",
        "real Journal whole-line budget rejects the dispatch append"
    );
    assert_eq!(
        executed.lock().unwrap().len(),
        1,
        "earlier batch remains the only external action"
    );
    let current = calls(directory.path(), &session);
    assert_eq!(current[0]["status"], "succeeded");
    assert!(
        current[1..]
            .iter()
            .all(|call| call["status"] == "not-executed"
                && call["dispatchStarted"] == false
                && call["prepared"].is_null())
    );
    assert_eq!(protocol.main_calls(), 2);
    assert_pairing(&session, 21);
    server.close().await;
}

#[tokio::test]
async fn cancel_drops_all_group_futures_and_late_readiness_cannot_change_terminal_receipts() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(5);
    let protocol = Script::new(vec![echo_calls(5)]);
    let server = server(
        directory.path(),
        channel(Some(2), false),
        protocol.clone(),
        tool(probe.execute()),
        allow(),
    );
    let session = session(&server, &Uuid::new_v4().to_string()).await;
    probe.bind(&session);
    let submission = session.submit("r1", "question").unwrap();
    probe.gates[0].started().await;
    probe.gates[1].started().await;
    let view = tokio::time::timeout(WAIT, session.cancel(CancelOptions::default()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view["status"], "cancelled");
    assert_eq!(finished(&submission).await, view);
    assert_eq!(probe.active.load(Ordering::SeqCst), 0);
    assert_eq!(probe.dropped.load(Ordering::SeqCst), 2);
    let before = rows(directory.path(), session.session_id());
    let current = calls(directory.path(), &session);
    assert!(
        current[..2]
            .iter()
            .all(|call| call["status"] == "failed" && call["error"]["code"] == "cancelled")
    );
    assert!(
        current[2..]
            .iter()
            .all(|call| call["status"] == "not-executed" && call["error"]["code"] == "cancelled")
    );
    for gate in &probe.gates {
        gate.open();
    }
    session.when_idle().await.unwrap();
    assert_eq!(rows(directory.path(), session.session_id()), before);
    assert_eq!(probe.started(), 2);
    assert_eq!(protocol.main_calls(), 1);
    assert_pairing(&session, 5);
    server.close().await;
}

#[tokio::test]
async fn close_and_cold_recovery_distinguish_dispatched_calls_from_unstarted_groups_and_observe() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(5);
    let protocol = Script::new(vec![tools(vec![
        ("echo", json!({"n": 0})),
        ("echo", json!({"n": 1})),
        ("conversation_observe", json!({"wait": true})),
        ("echo", json!({"n": 2})),
        ("echo", json!({"n": 3})),
        ("echo", json!({"n": 4})),
    ])]);
    let first = server(
        directory.path(),
        channel(Some(2), true),
        protocol.clone(),
        tool(probe.execute()),
        allow(),
    );
    let id = Uuid::new_v4().to_string();
    let original = session(&first, &id).await;
    probe.bind(&original);
    let _submission = original.submit("r1", "question").unwrap();
    probe.gates[0].started().await;
    probe.gates[1].started().await;
    tokio::time::timeout(WAIT, first.close())
        .await
        .expect("close drops the entire owned group");
    assert_eq!(probe.active.load(Ordering::SeqCst), 0);
    assert_eq!(probe.dropped.load(Ordering::SeqCst), 2);
    let before = rows(directory.path(), &id);
    for gate in &probe.gates {
        gate.open();
    }
    let reopened_protocol = Script::new(Vec::new());
    let second = server(
        directory.path(),
        channel(Some(9), true),
        reopened_protocol.clone(),
        tool(probe.execute()),
        allow(),
    );
    let reopened = session(&second, &id).await;
    assert_eq!(probe.started(), 2, "cold open never replays unsafe actions");
    assert_eq!(reopened_protocol.main_calls(), 0);
    assert_eq!(rows(directory.path(), &id), before);
    let current = calls(directory.path(), &reopened);
    assert!(
        current[..2]
            .iter()
            .all(|call| call["dispatchStarted"] == true && call["status"] == "running")
    );
    assert!(
        current[2..]
            .iter()
            .all(|call| call["dispatchStarted"] == false && call["status"] == "running")
    );
    assert!(reopened.recover().unwrap());
    let view = finished(&reopened.submit("r1", "question").unwrap()).await;
    assert_eq!(view, json!({"status": "failed", "code": "result-unknown"}));
    assert_eq!(
        reopened_protocol.main_calls(),
        0,
        "unstarted observe is not an admitted wait"
    );
    assert_eq!(probe.started(), 2);
    let current = calls(directory.path(), &reopened);
    assert!(
        current[..2]
            .iter()
            .all(|call| call["status"] == "failed" && call["error"]["code"] == "result-unknown")
    );
    assert!(
        current[2..]
            .iter()
            .all(|call| call["status"] == "not-executed"
                && call["error"]["code"] == "result-unknown")
    );
    assert_pairing(&reopened, 6);
    second.close().await;
}

#[tokio::test]
async fn an_admitted_parallel_observe_keeps_its_original_identity_across_explicit_recovery() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(1);
    let protocol = Script::new(vec![raw_tools(vec![
        (
            "conversation_create".into(),
            json!({"key": "child", "target": "probe", "material": "inspect"}).to_string(),
        ),
        (
            "conversation_observe".into(),
            format!("{}{{\"wait\":true}}", " ".repeat(70_000)),
        ),
        ("echo".into(), json!({"n": 1}).to_string()),
    ])]);
    protocol
        .child_events
        .lock()
        .unwrap()
        .push_back(echo_calls(1));
    let first = server(
        directory.path(),
        channel(Some(2), true),
        protocol.clone(),
        tool(probe.execute()),
        allow(),
    );
    let id = Uuid::new_v4().to_string();
    let original = session(&first, &id).await;
    probe.bind(&original);
    let _submission = original.submit("r1", "question").unwrap();
    probe.gates[0].started().await;
    tokio::time::timeout(WAIT, async {
        loop {
            let current = calls(directory.path(), &original);
            if current[1]["status"] == "running" && current[1]["dispatchStarted"] == true {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let admission = calls(directory.path(), &original)[1].clone();
    assert_eq!(admission["prepared"], json!({"wait": true}));
    let raw_marker: Value =
        serde_json::from_str(admission["rawArguments"].as_str().unwrap()).unwrap();
    assert!(raw_marker["argumentsRef"].is_string());
    let call_ref = admission["callRef"].clone();
    tokio::time::timeout(WAIT, first.close()).await.unwrap();
    let second_protocol = Script::new(vec![text("resumed")]);
    let second = server(
        directory.path(),
        channel(Some(2), true),
        second_protocol.clone(),
        tool(probe.execute()),
        allow(),
    );
    let reopened = session(&second, &id).await;
    let checked = Arc::new(AtomicUsize::new(0));
    let checked_at_dispatch = Arc::clone(&checked);
    let resumed = Arc::downgrade(&reopened);
    let directory_at_dispatch = directory.path().to_path_buf();
    *second_protocol.before_main.lock().unwrap() = Some(Arc::new(move |_| {
        let session = resumed.upgrade().unwrap();
        assert_pairing(&session, 3);
        let current = calls(&directory_at_dispatch, &session);
        assert_eq!(
            current[2]["status"], "not-executed",
            "pair every original sibling before next model"
        );
        checked_at_dispatch.fetch_add(1, Ordering::SeqCst);
    }));
    assert_eq!(second_protocol.main_calls(), 0);
    assert_eq!(probe.started(), 1);
    assert!(reopened.recover().unwrap());
    let view = finished(&reopened.submit("r1", "question").unwrap()).await;
    assert_eq!(view, json!({"status": "completed", "output": "resumed"}));
    let current = calls(directory.path(), &reopened);
    assert_eq!(current[1]["callRef"], call_ref);
    assert_eq!(current[1]["status"], "succeeded");
    assert_eq!(current[1]["dispatchStarted"], true);
    assert_eq!(current[2]["status"], "not-executed");
    assert_eq!(current[2]["error"]["code"], "result-unknown");
    assert_eq!(probe.started(), 1, "unsafe child action is not retried");
    assert_eq!(second_protocol.main_calls(), 1);
    assert_eq!(checked.load(Ordering::SeqCst), 1);
    assert_pairing(&reopened, 3);
    second.close().await;
}

#[tokio::test]
async fn snapshot_observe_real_commit_prefixes_recover_without_admitting_an_empty_wait() {
    let _serial = SERIAL.lock().await;
    for arguments in [json!({"wait": false}), json!({}), json!({"wait": true})] {
        let original_dir = tempfile::tempdir().unwrap();
        let executed = Arc::new(Mutex::new(Vec::new()));
        let protocol = Script::new(vec![tools(vec![(
            "conversation_observe",
            arguments.clone(),
        )])]);
        let original_server = server(
            original_dir.path(),
            channel(Some(2), true),
            protocol.clone(),
            tool(ordinary(Arc::clone(&executed))),
            allow(),
        );
        let id = Uuid::new_v4().to_string();
        let original = session(&original_server, &id).await;
        assert_eq!(
            finished(&original.submit("r1", "snapshot").unwrap()).await["status"],
            "completed"
        );
        let completed = calls(original_dir.path(), &original);
        let call_ref = completed[0]["callRef"].clone();
        let value: Value =
            serde_json::from_str(receipts(&original)[0]["content"].as_str().unwrap()).unwrap();
        assert_eq!(
            value["reason"],
            if arguments["wait"] == true {
                "completed"
            } else {
                "snapshot"
            }
        );
        assert_eq!(value["items"], json!([]));
        original_server.close().await;

        // Copy only genuine public commits, stopping immediately before the observe receipt.
        // The old implementation leaves an extra running/true commit at this exact boundary.
        let log =
            std::fs::read_to_string(original_dir.path().join("chat").join(format!("{id}.jsonl")))
                .unwrap();
        let terminal_index = rows(original_dir.path(), &id)
            .iter()
            .position(|row| {
                row["changes"].as_array().unwrap().iter().any(|change| {
                    change["value"]["callRef"] == call_ref
                        && change["value"]["status"] == "succeeded"
                })
            })
            .unwrap();
        let prefix = log
            .split_inclusive('\n')
            .take(terminal_index)
            .collect::<String>();
        let crash_dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(crash_dir.path().join("chat")).unwrap();
        let crash_log = crash_dir.path().join("chat").join(format!("{id}.jsonl"));
        std::fs::write(&crash_log, &prefix).unwrap();
        let resumed_protocol = Script::new(Vec::new());
        let resumed_server = server(
            crash_dir.path(),
            channel(Some(2), true),
            resumed_protocol.clone(),
            tool(ordinary(Arc::clone(&executed))),
            allow(),
        );
        let reopened = session(&resumed_server, &id).await;
        assert_eq!(resumed_protocol.main_calls(), 0);
        assert_eq!(std::fs::read_to_string(&crash_log).unwrap(), prefix);
        let submission = reopened.submit("r1", "snapshot").unwrap();
        assert!(reopened.recover().unwrap());
        let outcome = tokio::time::timeout(Duration::from_millis(300), submission.wait()).await;
        // Always stop the driver, including the old implementation's indefinitely empty wait.
        tokio::time::timeout(WAIT, resumed_server.close())
            .await
            .unwrap();
        assert_eq!(
            outcome.expect("snapshot/empty observe must not be resumed as an admitted wait"),
            json!({"status": "failed", "code": "result-unknown"}),
            "{arguments}"
        );
        assert_eq!(resumed_protocol.main_calls(), 0);
        assert!(executed.lock().unwrap().is_empty());
        let records = calls(crash_dir.path(), &reopened);
        assert_eq!(records[0]["callRef"], call_ref);
        assert_eq!(records[0]["status"], "not-executed");
        assert_eq!(records[0]["error"]["code"], "result-unknown");
        assert_pairing(&reopened, 1);
    }
}

#[tokio::test]
async fn legacy_serial_admitted_observe_without_prepared_keeps_its_original_wait() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(1);
    let protocol = Script::new(vec![tools(vec![
        (
            "conversation_create",
            json!({"key": "child", "target": "probe", "material": "inspect"}),
        ),
        ("conversation_observe", json!({"wait": true})),
    ])]);
    protocol
        .child_events
        .lock()
        .unwrap()
        .push_back(echo_calls(1));
    let first = server(
        directory.path(),
        channel(None, true),
        protocol,
        tool(probe.execute()),
        allow(),
    );
    let id = Uuid::new_v4().to_string();
    let original = session(&first, &id).await;
    probe.bind(&original);
    let _submission = original.submit("r1", "question").unwrap();
    probe.gates[0].started().await;
    tokio::time::timeout(WAIT, async {
        loop {
            if calls(directory.path(), &original)
                .get(1)
                .is_some_and(|call| call["status"] == "running" && call["prepared"]["wait"] == true)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let admission = calls(directory.path(), &original)[1].clone();
    assert!(admission.get("dispatchStarted").is_none());
    first.close().await;

    // Only the historical encoding differs: the old serial admission wrote null prepared.
    // Keep the public execution's identities, raw wait:true, target tree, and commit order.
    let legacy = tempfile::tempdir().unwrap();
    std::fs::create_dir(legacy.path().join("chat")).unwrap();
    let mut prefix = String::new();
    for mut row in rows(directory.path(), &id) {
        for change in row["changes"].as_array_mut().unwrap() {
            if change["value"]["callRef"] == admission["callRef"]
                && change["value"]["status"] == "running"
            {
                change["value"]["prepared"] = Value::Null;
            }
        }
        prefix.push_str(&row.to_string());
        prefix.push('\n');
    }
    let path = legacy.path().join("chat").join(format!("{id}.jsonl"));
    std::fs::write(&path, &prefix).unwrap();
    let protocol = Script::new(vec![text("resumed legacy")]);
    let second = server(
        legacy.path(),
        channel(None, true),
        protocol.clone(),
        tool(probe.execute()),
        allow(),
    );
    let reopened = session(&second, &id).await;
    assert_eq!(std::fs::read_to_string(&path).unwrap(), prefix);
    assert_eq!(protocol.main_calls(), 0);
    assert!(reopened.recover().unwrap());
    assert_eq!(
        finished(&reopened.submit("r1", "question").unwrap()).await,
        json!({"status": "completed", "output": "resumed legacy"})
    );
    assert_eq!(protocol.main_calls(), 1);
    assert_eq!(probe.started(), 1);
    let restored = calls(legacy.path(), &reopened);
    assert_eq!(restored[1]["callRef"], admission["callRef"]);
    assert_eq!(restored[1]["status"], "succeeded");
    assert!(restored[1].get("dispatchStarted").is_none());
    assert_pairing(&reopened, 2);
    second.close().await;
}

struct RestoreClock(Arc<Clock>);
impl Drop for RestoreClock {
    fn drop(&mut self) {
        use_clock(Arc::clone(&self.0));
    }
}

#[tokio::test]
async fn the_original_deadline_blocks_preparation_launch_waiting_and_later_groups() {
    let _serial = SERIAL.lock().await;
    for boundary in ["prepare", "launch", "waiting", "between"] {
        let time = Arc::new(AtomicI64::new(1_767_261_600_000));
        let sampled = Arc::clone(&time);
        let _clock = RestoreClock(use_clock(Arc::new(Clock::new(
            move || sampled.load(Ordering::SeqCst),
            |_, _| Box::new(|| {}),
        ))));
        let end = time.load(Ordering::SeqCst) + 50;
        let directory = tempfile::tempdir().unwrap();
        let probe = Probe::new(5);
        let executed = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&executed);
        let advanced = Arc::clone(&time);
        let direct: Execute = Arc::new(move |context| {
            count.fetch_add(1, Ordering::SeqCst);
            if boundary == "launch" {
                advanced.store(end, Ordering::SeqCst);
            }
            Box::pin(async move { Ok(context["arguments"].clone()) })
        });
        let mut definition = tool(if boundary == "waiting" {
            probe.execute()
        } else {
            direct
        });
        let advanced = Arc::clone(&time);
        definition.to_model = Some(Arc::new(move |value| {
            if boundary == "between" && value["n"] == 1 {
                advanced.store(end, Ordering::SeqCst);
            }
            Ok(value.to_string())
        }));
        let advanced = Arc::clone(&time);
        let authorize: Authorize = Arc::new(move |access| {
            if boundary == "prepare"
                && access["action"] == "execute"
                && access["tool"]["arguments"]["n"] == 1
            {
                advanced.store(end, Ordering::SeqCst);
            }
            Decision::Allow
        });
        let mut channel = channel(Some(2), false);
        if let Channel::Interactive(channel) = &mut channel {
            channel.timeout_ms = Some(50);
        }
        let protocol = Script::new(vec![echo_calls(5)]);
        let server = server(
            directory.path(),
            channel,
            protocol.clone(),
            definition,
            authorize,
        );
        let session = session(&server, &Uuid::new_v4().to_string()).await;
        probe.bind(&session);
        let submission = session.submit("r1", "question").unwrap();
        if boundary == "waiting" {
            probe.gates[0].started().await;
            probe.gates[1].started().await;
            time.store(end, Ordering::SeqCst);
        }
        let view = finished(&submission).await;
        assert_eq!(view["status"], "failed", "{boundary}");
        assert_eq!(view["code"], "deadline", "{boundary}");
        let current = calls(directory.path(), &session);
        let starts = match boundary {
            "prepare" => 0,
            "launch" => 1,
            _ => 2,
        };
        assert_eq!(
            if boundary == "waiting" {
                probe.started()
            } else {
                executed.load(Ordering::SeqCst)
            },
            starts,
            "{boundary}"
        );
        assert!(current[2..]
            .iter()
            .all(|call| call["status"] == "not-executed" && call["error"]["code"] == "deadline"));
        if boundary == "between" {
            assert!(
                current[..2]
                    .iter()
                    .all(|call| call["status"] == "succeeded")
            );
        } else if boundary == "prepare" {
            assert!(
                current[..2]
                    .iter()
                    .all(|call| call["status"] == "not-executed")
            );
        } else {
            assert!(
                current[..2]
                    .iter()
                    .all(|call| call["status"] == "failed" && call["error"]["code"] == "deadline")
            );
        }
        assert_eq!(probe.active.load(Ordering::SeqCst), 0);
        assert_eq!(protocol.main_calls(), 1);
        assert_pairing(&session, 5);
        server.close().await;
    }
}

fn flow_channel(looped: bool) -> Channel {
    let advance: Advance = Arc::new(|_state, context| {
        Box::pin(async move {
            let candidate = context
                .investigate("lookup", "probe", Some("inspect"))
                .await?;
            context.finish(candidate)?;
            Ok(())
        })
    });
    let configurations = vec![WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Flow probe.".into(),
        tools: Some(vec!["echo".into()]),
        end: Some(json!({"type": "object"})),
        ..Default::default()
    }];
    if looped {
        define_loop_channel(LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "chat".into(),
            version: "1".into(),
            interval_ms: 60_000,
            configurations,
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: Some(2),
            progress: None,
            initial: Arc::new(|_| Ok(json!({}))),
            advance,
            read_output: None,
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
            name: "chat".into(),
            version: "1".into(),
            configurations,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: Some(2),
            progress: None,
            initial: Arc::new(|_| Ok(json!({}))),
            advance,
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
        .unwrap()
        .into()
    }
}

#[tokio::test]
async fn workflow_and_loop_investigations_use_the_same_bounded_batch_consumer() {
    let _serial = SERIAL.lock().await;
    for looped in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let probe = Probe::new(2);
        let protocol = Script::new(vec![echo_calls(2), child_end()]);
        let server = server(
            directory.path(),
            flow_channel(looped),
            protocol.clone(),
            tool(probe.execute()),
            allow(),
        );
        let session = session(&server, &Uuid::new_v4().to_string()).await;
        probe.bind(&session);
        let submission = session.submit("r1", "question").unwrap();
        probe.gates[0].started().await;
        probe.gates[1].started().await;
        assert_eq!(probe.started(), 2);
        assert_eq!(probe.peak.load(Ordering::SeqCst), 2);
        let contexts = probe.contexts.lock().unwrap().clone();
        assert_eq!(contexts[0]["conversationId"], contexts[1]["conversationId"]);
        assert_eq!(contexts[0]["turnId"], contexts[1]["turnId"]);
        probe.gates[1].open();
        probe.gates[0].open();
        assert_eq!(finished(&submission).await["status"], "completed");
        assert_eq!(protocol.main_calls(), 2);
        let dispatched = rows(directory.path(), session.session_id())
            .iter()
            .flat_map(|row| row["changes"].as_array().unwrap())
            .filter(|change| {
                change["value"]["name"] == "echo"
                    && change["value"]["status"] == "running"
                    && change["value"]["dispatchStarted"] == true
            })
            .count();
        assert_eq!(dispatched, 2);
        let requests = protocol.requests.lock().unwrap();
        let receipts = requests[1]["payload"]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|message| message["role"] == "tool")
            .map(|message| message["callId"].clone())
            .collect::<Vec<_>>();
        assert_eq!(receipts, [json!("call_0"), json!("call_1")]);
        drop(requests);
        server.close().await;
    }
}

#[tokio::test]
async fn delegated_child_inherits_the_frozen_limit_and_runs_ordinary_tools_in_a_group() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let probe = Probe::new(2);
    let protocol = Script::new(vec![
        tools(vec![(
            "conversation_create",
            json!({"key": "child", "target": "probe", "material": "inspect"}),
        )]),
        text("parent done"),
    ]);
    protocol
        .child_events
        .lock()
        .unwrap()
        .extend([echo_calls(2), child_end()]);
    let server = server(
        directory.path(),
        channel(Some(2), true),
        protocol.clone(),
        tool(probe.execute()),
        allow(),
    );
    let session = session(&server, &Uuid::new_v4().to_string()).await;
    probe.bind(&session);
    let submission = session.submit("r1", "question").unwrap();
    probe.gates[0].started().await;
    probe.gates[1].started().await;
    assert_eq!(probe.peak.load(Ordering::SeqCst), 2);
    let contexts = probe.contexts.lock().unwrap().clone();
    assert_eq!(contexts[0]["conversationId"], contexts[1]["conversationId"]);
    assert_eq!(contexts[0]["turnId"], contexts[1]["turnId"]);
    assert_eq!(contexts[0]["requestId"], "r1");
    let parent_turn = messages(&session)
        .iter()
        .find(|message| message["role"] == "assistant")
        .unwrap()["turnId"]
        .clone();
    assert_ne!(contexts[0]["turnId"], parent_turn);
    probe.gates[1].open();
    probe.gates[0].open();
    assert_eq!(finished(&submission).await["status"], "completed");
    assert_eq!(protocol.main_calls(), 2);
    assert_eq!(
        protocol
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|request| is_child(request))
            .count(),
        2
    );
    server.close().await;
}

#[tokio::test]
async fn large_raw_and_prepared_values_keep_artifact_boundaries_and_authorized_snapshots() {
    let _serial = SERIAL.lock().await;
    for mode in ["referenced", "raw-too-large", "prepared-too-large"] {
        let directory = tempfile::tempdir().unwrap();
        let executed = Arc::new(Mutex::new(Vec::<Value>::new()));
        let recorded = Arc::clone(&executed);
        let execute: Execute = Arc::new(move |context| {
            recorded.lock().unwrap().push(context.clone());
            Box::pin(async move { Ok(json!({"n": context["arguments"]["n"]})) })
        });
        let mut definition = tool(execute);
        definition.parse = Some(Arc::new(move |value| {
            let n = value["n"].as_u64().unwrap();
            if mode == "prepared-too-large" && n == 0 {
                return Ok(json!({"n": n, "resource": "x".repeat(1024 * 1024)}));
            }
            let mut prepared = value.clone();
            if let Some(resource) = value["resource"].as_str() {
                prepared["resource"] = json!(resource.to_uppercase());
            }
            Ok(prepared)
        }));
        let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
        let authorized = Arc::clone(&accesses);
        let authorize: Authorize = Arc::new(move |access| {
            if access["action"] == "execute" && access["tool"]["name"] == "echo" {
                authorized.lock().unwrap().push(access.clone());
            }
            Decision::Allow
        });
        let input = if mode == "referenced" {
            tools(
                (0..2)
                    .map(|n| ("echo", json!({"n": n, "resource": "x".repeat(70_000)})))
                    .collect(),
            )
        } else if mode == "raw-too-large" {
            tools(vec![
                ("echo", json!({"n": 0, "resource": "x".repeat(1024 * 1024)})),
                ("echo", json!({"n": 1})),
            ])
        } else {
            echo_calls(2)
        };
        let server = server(
            directory.path(),
            channel(Some(2), false),
            Script::new(vec![input]),
            definition,
            authorize,
        );
        let session = session(&server, &Uuid::new_v4().to_string()).await;
        assert_eq!(
            finished(&session.submit("r1", "question").unwrap()).await["status"],
            "completed"
        );
        let actual = executed.lock().unwrap().clone();
        let accesses = accesses.lock().unwrap().clone();
        assert_eq!(actual.len(), accesses.len());
        for (context, access) in actual.iter().zip(accesses) {
            assert_eq!(context["arguments"], access["tool"]["arguments"]);
            assert_eq!(access["sources"], json!(["notes"]));
        }
        let current = calls(directory.path(), &session);
        if mode == "referenced" {
            assert_eq!(actual.len(), 2);
            for (call, context) in current.iter().zip(&actual) {
                let prepared_ref = call["prepared"]["preparedRef"].as_str().unwrap();
                let artifact = directory
                    .path()
                    .join("chat")
                    .join(format!("{}.artifacts", session.session_id()))
                    .join(format!("{prepared_ref}.json"));
                let prepared: Value =
                    serde_json::from_slice(&std::fs::read(artifact).unwrap()).unwrap();
                assert_eq!(prepared, context["arguments"]);
                assert_eq!(prepared["resource"], "X".repeat(70_000));
                let raw_marker: Value =
                    serde_json::from_str(call["rawArguments"].as_str().unwrap()).unwrap();
                assert!(raw_marker["argumentsRef"].is_string());
            }
        } else {
            assert_eq!(actual.len(), 1);
            assert_eq!(actual[0]["arguments"]["n"], 1);
            assert_eq!(current[0]["status"], "not-executed");
            assert_eq!(current[0]["error"]["code"], "tool-arguments-too-large");
            assert_eq!(current[1]["status"], "succeeded");
        }
        assert_pairing(&session, 2);
        server.close().await;
    }
}

#[tokio::test]
async fn cancellation_after_all_results_but_before_pairing_keeps_stop_receipts_and_blocks_next_group()
 {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let executed = Arc::new(Mutex::new(Vec::new()));
    let slot: SessionSlot = Arc::new(Mutex::new(Weak::new()));
    let captured = Arc::clone(&slot);
    let mut definition = tool(ordinary(Arc::clone(&executed)));
    definition.to_model = Some(Arc::new(move |value| {
        cancel_from_callback(&captured);
        Ok(value.to_string())
    }));
    let protocol = Script::new(vec![echo_calls(5)]);
    let server = server(
        directory.path(),
        channel(Some(2), false),
        protocol.clone(),
        definition,
        allow(),
    );
    let session = session(&server, &Uuid::new_v4().to_string()).await;
    *slot.lock().unwrap() = Arc::downgrade(&session);
    assert_eq!(
        finished(&session.submit("r1", "question").unwrap()).await["status"],
        "cancelled"
    );
    session.when_idle().await.unwrap();
    assert_eq!(executed.lock().unwrap().len(), 2);
    let current = calls(directory.path(), &session);
    assert!(current[..2].iter().all(|call| call["status"] == "failed"
        && call["error"]["code"] == "cancelled"
        && call["evidence"].is_null()));
    assert!(
        current[2..]
            .iter()
            .all(|call| call["status"] == "not-executed" && call["error"]["code"] == "cancelled")
    );
    assert_eq!(protocol.main_calls(), 1);
    assert_pairing(&session, 5);
    server.close().await;
}
