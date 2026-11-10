//! Close wins while a returned protocol result waits in the host's finishedAt clock.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::FutureExt;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Channel, Clock, Decision, Delegation, Error, GenerationChannel,
    InteractiveChannel, ModelStream, Protocol, Replay, ServerOptions, ToolDefinition, UsageQuery,
    WorkflowConfiguration, define_delegation, define_generation_channel,
    define_interactive_channel, define_tool, use_clock,
};
use tokio::sync::Semaphore;

const ID: &str = "00000000-0000-4000-8000-000000000025";
const WAIT: Duration = Duration::from_secs(5);
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Carrier {
    Generation,
    GenerationTerminalClock,
    GenerationOutputCallback,
    GenerationOutputError,
    Main,
    MainTools,
    Ask,
}

struct ClockGate {
    armed: AtomicBool,
    entered: Semaphore,
    released: Mutex<bool>,
    wake: Condvar,
    timed_out: AtomicBool,
}
impl Default for ClockGate {
    fn default() -> Self {
        Self {
            armed: AtomicBool::new(false),
            entered: Semaphore::new(0),
            released: Mutex::new(false),
            wake: Condvar::new(),
            timed_out: AtomicBool::new(false),
        }
    }
}
impl ClockGate {
    fn now(&self) -> i64 {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.entered.add_permits(1);
            let released = self.released.lock().unwrap();
            let (_released, timeout) = self
                .wake
                .wait_timeout_while(released, WAIT, |released| !*released)
                .unwrap();
            self.timed_out.store(timeout.timed_out(), Ordering::SeqCst);
        }
        1_767_261_600_000
    }
    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.wake.notify_all();
    }
}
struct InstalledClock {
    previous: Arc<Clock>,
    gate: Arc<ClockGate>,
}
impl InstalledClock {
    fn new(gate: Arc<ClockGate>) -> Self {
        let source = gate.clone();
        let previous = use_clock(Arc::new(Clock::new(
            move || source.now(),
            |_, _| Box::new(|| {}),
        )));
        Self { previous, gate }
    }
}
impl Drop for InstalledClock {
    fn drop(&mut self) {
        // Release even when a handshake/assertion fails, before restoring the global clock.
        self.gate.release();
        use_clock(self.previous.clone());
    }
}

fn result(text: &str) -> Value {
    json!({"type":"result","text":text,"stop":"stop","blocks":[
        {"type":"reasoning","text":"private"},{"type":"text","text":text}
    ]})
}
fn call(name: &str, arguments: Value) -> Value {
    let mut event = result("preface");
    event["stop"] = json!("tools");
    event["toolCalls"] = json!([{"id":"one","name":name,"arguments":arguments.to_string()}]);
    event
}

struct Script {
    carrier: Carrier,
    gate: Arc<ClockGate>,
    calls: AtomicUsize,
    parent_calls: AtomicUsize,
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let messages = request["payload"]["messages"].as_array().unwrap();
        let ask = messages.iter().any(|message| {
            message["content"]
                .as_str()
                .unwrap_or_default()
                .contains("Answer this inquiry only")
        });
        let child = messages[0]["content"]
            .as_str()
            .unwrap()
            .contains("Child lane");
        let (event, hold) = if ask {
            (result("late ask answer"), true)
        } else if child {
            (call("end", json!({"answer":"done"})), false)
        } else {
            let index = self.parent_calls.fetch_add(1, Ordering::SeqCst);
            match self.carrier {
                Carrier::GenerationTerminalClock
                | Carrier::GenerationOutputCallback
                | Carrier::GenerationOutputError => (result("adopted answer"), false),
                Carrier::Generation | Carrier::Main => (result("late answer"), true),
                Carrier::MainTools => (call("fetch", json!({})), true),
                Carrier::Ask if index == 0 => (
                    call(
                        "conversation_create",
                        json!({
                            "key":"child","target":"child","material":"investigate"
                        }),
                    ),
                    false,
                ),
                Carrier::Ask if index == 1 => {
                    (call("conversation_observe", json!({"wait":true})), false)
                }
                Carrier::Ask => {
                    assert_eq!(index, 2, "ask must not start another parent round");
                    let receipt = messages
                        .iter()
                        .find(|message| {
                            message["role"] == "tool" && message["name"] == "conversation_create"
                        })
                        .unwrap();
                    let receipt: Value =
                        serde_json::from_str(receipt["content"].as_str().unwrap()).unwrap();
                    (
                        call(
                            "conversation_message",
                            json!({
                                "mode":"ask","conversationId":receipt["conversationId"],"content":"What is known?"
                            }),
                        ),
                        false,
                    )
                }
            }
        };
        let gate = self.gate.clone();
        Ok(Box::pin(async_stream::stream! {
            yield Ok(json!({"type":"usage","usage":{"input":13,"output":0},"finalFields":["input","output"]}));
            yield Ok(event);
            // run_attempt observes the result then drains the stream. No host now()
            // occurs until the caller constructs the succeeded attempt's finishedAt.
            if hold { gate.armed.store(true, Ordering::SeqCst); }
        }))
    }
}

fn channel(carrier: Carrier, validators: Arc<AtomicUsize>, gate: Arc<ClockGate>) -> Channel {
    if matches!(
        carrier,
        Carrier::Generation
            | Carrier::GenerationTerminalClock
            | Carrier::GenerationOutputCallback
            | Carrier::GenerationOutputError
    ) {
        return define_generation_channel(GenerationChannel {
            name: "close-adopt".into(),
            version: "1".into(),
            model: "prov/text".into(),
            read_output: Some(Arc::new(move |_, _| {
                validators.fetch_add(1, Ordering::SeqCst);
                if carrier != Carrier::Generation {
                    // record_attempt has already committed before read_output is invoked.
                    gate.armed.store(true, Ordering::SeqCst);
                    if carrier != Carrier::GenerationTerminalClock {
                        gate.now();
                    }
                }
                if carrier == Carrier::GenerationOutputError {
                    return Err(Error::new("business-rejected", 400));
                }
                Ok(json!("business output"))
            })),
            ..Default::default()
        })
        .unwrap()
        .into();
    }
    define_interactive_channel(InteractiveChannel {
        name: "close-adopt".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main lane".into(),
        tools: Some(vec!["fetch".into()]),
        delegation: (carrier == Carrier::Ask).then(|| {
            define_delegation(Delegation {
                max_generation: 1,
                max_children: 1,
                targets: vec![WorkflowConfiguration {
                    name: "child".into(),
                    model: "prov/text".into(),
                    instructions: "Child lane".into(),
                    end: Some(json!({"type":"object"})),
                    ..Default::default()
                }],
            })
            .unwrap()
        }),
        ..Default::default()
    })
    .unwrap()
    .into()
}
fn server(
    path: &Path,
    carrier: Carrier,
    script: Arc<Script>,
    validators: Arc<AtomicUsize>,
    tools: Arc<AtomicUsize>,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(), channels: vec![channel(carrier, validators, script.gate.clone())],
        providers: vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":200}]})],
        mcp_sources: Vec::new(), registered_tools: vec![define_tool(ToolDefinition {
            name: "fetch".into(), description: "Fetch".into(), parameters: json!({"type":"object"}), parse: None,
            execute: Arc::new(move |_| {
                tools.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(json!("fetched")) })
            }), to_model: None, sources: vec![], replay: Replay::Safe,
        }).unwrap()],
        authorize: Arc::new(|_| Decision::Allow), resolve_credential: Arc::new(|_, _| Ok("secret".into())), protocol: Some(script),
    }).unwrap()
}
fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path.join("close-adopt").join(format!("{ID}.jsonl")))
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

async fn close_during_finished_at(carrier: Carrier) {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let gate = Arc::new(ClockGate::default());
    let _clock = InstalledClock::new(gate.clone());
    let script = Arc::new(Script {
        carrier,
        gate: gate.clone(),
        calls: AtomicUsize::new(0),
        parent_calls: AtomicUsize::new(0),
    });
    let validators = Arc::new(AtomicUsize::new(0));
    let tools = Arc::new(AtomicUsize::new(0));
    let owner = server(
        directory.path(),
        carrier,
        script.clone(),
        validators.clone(),
        tools.clone(),
    );
    let session = owner
        .create_session(
            "close-adopt",
            ID,
            json!({"namespace":"test","id":"owner"}),
            None,
        )
        .await
        .unwrap();
    let _submission = session.submit("input", "question").unwrap();
    tokio::time::timeout(WAIT, gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let before = rows(directory.path());
    let held = records(&before);
    let pending: Vec<_> = held
        .iter()
        .filter(|(id, value)| id.starts_with("attempt:") && value["status"] == "pending")
        .collect();
    assert_eq!(pending.len(), 1);
    let calls = script.calls.load(Ordering::SeqCst);
    let close = tokio::spawn(owner.close());
    tokio::time::timeout(WAIT, async {
        loop {
            match session.usage(UsageQuery::default()) {
                Err(error) if error.code == "session-closed" => break,
                Ok(_) => tokio::task::yield_now().await,
                Err(error) => panic!("unexpected usage failure: {error:?}"),
            }
        }
    })
    .await
    .expect("real Session::close must set closing while finishedAt is parked");
    assert!(
        !close.is_finished(),
        "close must still wait for the blocked driver"
    );
    gate.release();
    tokio::time::timeout(WAIT, close)
        .await
        .expect("close must finish after releasing finishedAt")
        .unwrap();
    assert!(
        !gate.timed_out.load(Ordering::SeqCst),
        "clock handshake exceeded five seconds"
    );
    assert_eq!(
        validators.load(Ordering::SeqCst),
        0,
        "rejected success must not run read_output"
    );
    assert_eq!(tools.load(Ordering::SeqCst), 0);
    assert_eq!(
        script.calls.load(Ordering::SeqCst),
        calls,
        "rejected success must not resample"
    );

    // Cold physical reads: close only settles the original pending facts, preserving
    // their identity and observations. Earlier create/observe successes remain valid.
    let after = rows(directory.path());
    assert_eq!(&after[..before.len()], before.as_slice());
    let cold = records(&after);
    for (id, original) in pending {
        let settled = &cold[id];
        assert_eq!(settled["status"], "failed", "{carrier:?}: {settled}");
        assert_eq!(settled["error"]["code"], "stop-unknown");
        assert_eq!(settled["number"], original["number"]);
        assert_eq!(settled["startedAt"], original["startedAt"]);
        assert_eq!(settled["usage"], json!({"input":13,"output":0}));
        assert_eq!(settled["finalFields"], json!(["input", "output"]));
        for field in ["responseRef", "text", "blocks", "stop"] {
            assert!(settled.get(field).is_none(), "late {field}: {settled}");
        }
        let reference = id
            .strip_prefix("attempt:")
            .unwrap()
            .strip_suffix(":1")
            .unwrap();
        assert!(
            cold[&format!("request:{reference}")]
                .get("result")
                .is_none()
        );
    }
    for change in after[before.len()..]
        .iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
    {
        let id = change["id"].as_str().unwrap();
        assert!(
            id.starts_with("attempt:")
                || id.starts_with("node:")
                || id.starts_with("branch:")
                || id == "current",
            "late business fact: {change}"
        );
    }
}

async fn generation_terminal_window(carrier: Carrier, close_first: bool) {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let gate = Arc::new(ClockGate::default());
    let _clock = InstalledClock::new(gate.clone());
    let script = Arc::new(Script {
        carrier,
        gate: gate.clone(),
        calls: AtomicUsize::new(0),
        parent_calls: AtomicUsize::new(0),
    });
    let validators = Arc::new(AtomicUsize::new(0));
    let tools = Arc::new(AtomicUsize::new(0));
    let owner = server(
        directory.path(),
        carrier,
        script.clone(),
        validators.clone(),
        tools.clone(),
    );
    let session = owner
        .create_session(
            "close-adopt",
            ID,
            json!({"namespace":"test","id":"owner"}),
            None,
        )
        .await
        .unwrap();
    let submission = session.submit("input", "question").unwrap();
    tokio::time::timeout(WAIT, gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let before = rows(directory.path());
    let adopted = records(&before);
    let attempts: Vec<_> = adopted
        .iter()
        .filter(|(id, _)| id.starts_with("attempt:"))
        .collect();
    assert_eq!(attempts.len(), 1);
    let (id, attempt) = attempts[0];
    assert_eq!(attempt["status"], "succeeded");
    assert_eq!(attempt["number"], 1);
    assert!(attempt["startedAt"].is_string());
    assert_eq!(attempt["usage"], json!({"input":13,"output":0}));
    assert_eq!(attempt["finalFields"], json!(["input", "output"]));
    let reference = attempt["responseRef"].as_str().unwrap();
    let request = &adopted[&format!("request:{reference}")];
    assert_eq!(request["result"]["stop"], "stop");
    assert_eq!(
        request["result"]["blocks"],
        result("adopted answer")["blocks"]
    );
    assert_eq!(adopted["input:input"]["status"], "accepted");
    assert_eq!(validators.load(Ordering::SeqCst), 1);
    if close_first {
        let close = tokio::spawn(owner.close());
        tokio::time::timeout(WAIT, async {
            loop {
                match session.usage(UsageQuery::default()) {
                    Err(error) if error.code == "session-closed" => break,
                    Ok(_) => tokio::task::yield_now().await,
                    Err(error) => panic!("unexpected usage failure: {error:?}"),
                }
            }
        })
        .await
        .unwrap();
        assert!(!close.is_finished(), "close waits for the original driver");
        gate.release();
        tokio::time::timeout(WAIT, close).await.unwrap().unwrap();
        // This includes every physical version: no terminal append, node, metric
        // rewrite or stop-unknown may be added after the legal response adoption.
        assert_eq!(
            rows(directory.path()),
            before,
            "{carrier:?}: late terminal append"
        );
        assert!(
            submission.wait().now_or_never().is_none(),
            "close must not publish business completion"
        );
    } else {
        gate.release();
        let outcome = tokio::time::timeout(WAIT, submission.wait()).await.unwrap();
        if carrier == Carrier::GenerationOutputError {
            assert_eq!(
                outcome,
                json!({"status":"failed","code":"business-rejected"})
            );
        } else {
            assert_eq!(
                outcome,
                json!({"status":"completed","output":"business output"})
            );
        }
        owner.close().await;
        let cold = records(&rows(directory.path()));
        assert_eq!(
            &cold[id], attempt,
            "business validation preserves adopted metrics"
        );
        assert_eq!(&cold[&format!("request:{reference}")], request);
    }
    assert!(!gate.timed_out.load(Ordering::SeqCst));
    assert_eq!(script.calls.load(Ordering::SeqCst), 1);
    assert_eq!(validators.load(Ordering::SeqCst), 1);
    assert_eq!(tools.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adopted_generation_close_during_terminal_clock_keeps_checkpoint() {
    generation_terminal_window(Carrier::GenerationTerminalClock, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adopted_generation_close_during_output_callback_keeps_checkpoint() {
    generation_terminal_window(Carrier::GenerationOutputCallback, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adopted_generation_close_during_output_error_keeps_checkpoint() {
    generation_terminal_window(Carrier::GenerationOutputError, true).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adopted_generation_without_close_preserves_output_and_business_error() {
    for carrier in [
        Carrier::GenerationTerminalClock,
        Carrier::GenerationOutputCallback,
        Carrier::GenerationOutputError,
    ] {
        generation_terminal_window(carrier, false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generation_close_rejects_returned_success_before_validation() {
    close_during_finished_at(Carrier::Generation).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn main_close_rejects_returned_success_before_messages() {
    close_during_finished_at(Carrier::Main).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn main_close_rejects_returned_success_before_tools() {
    close_during_finished_at(Carrier::MainTools).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_ask_close_rejects_returned_success_before_answer_receipt() {
    close_during_finished_at(Carrier::Ask).await;
}
