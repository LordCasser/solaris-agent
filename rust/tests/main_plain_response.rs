//! Real public interactive main plain answers: the adopted reference rides the
//! original terminal batch, the next freeze and cold reads, and never appears on
//! a non-completed terminal, a deferred candidate or a promoted queue head.

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, CancelOptions, Channel, Decision, Error, InteractiveChannel,
    MessageQuery, ModelStream, Protocol, Replay, ServerOptions, Session, Submission,
    ToolDefinition, define_interactive_channel, define_tool,
};
use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(10);
const WINDOW: u64 = 2_000_000;
const ID: &str = "00000000-0000-4000-8000-0000000000f1";

/// Ordered text/reasoning blocks; `text` is exactly the concatenated text blocks.
fn ordered(text: &str) -> Value {
    json!([
        {"type":"reasoning","text":"先🙂"},
        {"type":"text","text":""},
        {"type":"reasoning","text":""},
        {"type":"text","text":text},
        {"type":"reasoning","text":"后\\\""}
    ])
}
fn plain(text: &str) -> Value {
    json!({"type":"result","text":text,"blocks":ordered(text),"stop":"stop"})
}
fn bare(text: &str) -> Value {
    json!({"type":"result","text":text,"stop":"stop"})
}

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
    result: Value,
}
fn run(result: Value) -> Step {
    Step { gate: None, result }
}
fn held(gate: &Arc<Gate>, result: Value) -> Step {
    Step {
        gate: Some(Arc::clone(gate)),
        result,
    }
}

struct Script {
    steps: Mutex<VecDeque<Step>>,
    requests: Mutex<Vec<Value>>,
    calls: AtomicUsize,
}
impl Script {
    fn new(steps: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            requests: Mutex::new(Vec::new()),
            calls: AtomicUsize::new(0),
        })
    }
    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.requests.lock().unwrap().push(request);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model call");
        Ok(Box::pin(futures_util::stream::once(async move {
            if let Some(gate) = step.gate {
                gate.entered.notify_one();
                tokio::time::timeout(WAIT, gate.release.notified())
                    .await
                    .expect("model release timed out");
            }
            Ok(step.result)
        })))
    }
}

struct Fixture {
    dir: tempfile::TempDir,
    id: String,
    script: Arc<Script>,
    credentials: Arc<AtomicUsize>,
}
impl Fixture {
    fn new(steps: Vec<Step>) -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            id: ID.into(),
            script: Script::new(steps),
            credentials: Arc::new(AtomicUsize::new(0)),
        }
    }
    fn file(&self) -> PathBuf {
        self.dir
            .path()
            .join("chat")
            .join(format!("{}.jsonl", self.id))
    }
    fn rows(&self) -> Vec<Value> {
        std::fs::read_to_string(self.file())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
    /// Physical records: response bodies are already externalised from these.
    fn records(&self) -> BTreeMap<String, Value> {
        self.rows()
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
    fn server(
        &self,
        channel: InteractiveChannel,
        tools: Vec<ToolDefinition>,
        endpoint: Option<&str>,
        window: u64,
    ) -> AgentServer {
        let script = Arc::clone(&self.script);
        let credentials = Arc::clone(&self.credentials);
        let channel: Channel = define_interactive_channel(channel).unwrap().into();
        AgentServer::create(ServerOptions {
            data_dir: self.dir.path().into(),
            channels: vec![channel],
            providers: vec![json!({"id":"prov","type":"chat-completions",
                "baseUrl":endpoint.unwrap_or("https://example.invalid/v1"),
                "auth":{"scheme":"bearer","credentialRef":"key"},
                "models":[{"id":"text","contextTokens":window,"maxOutputTokens":200}]})],
            mcp_sources: Vec::new(),
            registered_tools: tools,
            authorize: Arc::new(|_: &Value| Decision::Allow) as Authorize,
            resolve_credential: Arc::new(move |_, _| {
                credentials.fetch_add(1, Ordering::SeqCst);
                Ok("secret".into())
            }),
            protocol: if endpoint.is_some() {
                None
            } else {
                Some(script as Arc<dyn Protocol>)
            },
        })
        .unwrap()
    }
    async fn open(&self, server: &AgentServer) -> Arc<Session> {
        server
            .create_session(
                "chat",
                &self.id,
                json!({"namespace":"test","id":"owner"}),
                None,
            )
            .await
            .unwrap()
    }
}

fn chat(tools: Option<Vec<&str>>) -> InteractiveChannel {
    InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "chat".into(),
        tools: tools.map(|names| names.into_iter().map(str::to_owned).collect()),
        ..Default::default()
    }
}

async fn settle(submission: &Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait())
        .await
        .expect("submission did not settle")
}
async fn ask(session: &Arc<Session>, request_id: &str, content: &str) -> Value {
    let submission = session.submit(request_id, content).unwrap();
    let value = settle(&submission).await;
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .expect("session did not become idle")
        .unwrap();
    value
}
fn page(session: &Session) -> Vec<Value> {
    session
        .messages(MessageQuery {
            limit: Some(200),
            ..Default::default()
        })
        .unwrap()["messages"]
        .as_array()
        .unwrap()
        .clone()
}
fn answers(messages: &[Value]) -> Vec<&Value> {
    messages
        .iter()
        .filter(|message| message["role"] == "assistant" && message.get("toolCalls").is_none())
        .collect()
}
fn artifacts(file: &Path) -> PathBuf {
    file.with_extension("artifacts")
}
fn turn_keys(records: &BTreeMap<String, Value>) -> Vec<String> {
    records
        .keys()
        .filter(|key| key.starts_with("turn:"))
        .cloned()
        .collect()
}
/// The completion batch itself carries the turn reference and the assistant body.
#[tokio::test]
async fn plain_answer_adopts_turn_and_assistant_message_in_one_original_batch() {
    let mut first = plain("第一个答案🙂\\\"");
    // A provider field with the same name is never the source of the reference.
    first["responseRef"] = json!("provider-forgery");
    let f = Fixture::new(vec![run(first.clone()), run(plain("第二个答案"))]);
    let server = f.server(chat(None), vec![], None, WINDOW);
    let session = f.open(&server).await;
    assert_eq!(
        ask(&session, "r1", "第一个问题").await,
        json!({"status":"completed","output":first["text"]})
    );
    assert_eq!(
        ask(&session, "r2", "第二个问题").await["status"],
        "completed"
    );

    let rows = f.rows();
    let row = rows
        .iter()
        .find(|row| {
            row["changes"].as_array().unwrap().iter().any(|change| {
                change["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("turn:"))
                    && change["value"]["status"] == "completed"
                    && change["value"].get("responseRef").is_some()
            })
        })
        .expect("a completed turn with a private reference");
    let changes = row["changes"].as_array().unwrap();
    let turn = changes
        .iter()
        .find(|change| change["id"].as_str().unwrap().starts_with("turn:"))
        .unwrap();
    let reference = turn["value"]["responseRef"].as_str().unwrap().to_owned();
    assert_ne!(reference, "provider-forgery");
    assert!(
        turn["value"].get("output").is_none(),
        "the physical turn only omits the recoverable output"
    );
    let physical = changes
        .iter()
        .find(|change| change["value"]["role"] == "assistant")
        .expect("the assistant message rides the same batch");
    assert_eq!(physical["value"]["responseRef"], json!(reference));
    assert_eq!(physical["value"]["turnId"], turn["value"]["turnId"]);
    assert!(
        physical["value"].get("content").is_none() && physical["value"].get("blocks").is_none(),
        "physical messages only omit the canonical body"
    );

    let messages = page(&session);
    let logical = messages
        .iter()
        .find(|message| message["responseRef"] == reference)
        .unwrap();
    assert_eq!(logical["content"], first["text"]);
    assert_eq!(logical["blocks"], first["blocks"]);
    assert_eq!(logical["turnId"], turn["value"]["turnId"]);
    let body = session.response(&reference).unwrap();
    assert_eq!(body["text"], first["text"]);
    assert_eq!(body["blocks"], first["blocks"]);
    assert_eq!(body["stop"], "stop");
    assert_eq!(
        body["requestRef"], reference,
        "the reference names the actually dispatched request"
    );

    // The next freeze reuses the complete original identity of that message.
    let sent = f.script.requests();
    let next = sent[1]["payload"]["messages"].as_array().unwrap();
    let carried = next
        .iter()
        .find(|message| message["role"] == "assistant")
        .expect("the earlier answer enters the next request");
    assert_eq!(carried["content"], first["text"]);
    assert_eq!(carried["blocks"], first["blocks"]);
    assert_eq!(carried["responseRef"], json!(reference));
    assert_eq!(carried["turnId"], turn["value"]["turnId"]);
    assert_ne!(carried["responseRef"], "provider-forgery");

    // Cold open reads the same body and page with zero sampling and no credentials.
    let bytes = std::fs::read(f.file()).unwrap();
    let calls = f.script.calls.load(Ordering::SeqCst);
    let credentials = f.credentials.load(Ordering::SeqCst);
    server.close().await;
    let cold_server = f.server(chat(None), vec![], None, WINDOW);
    let cold = f.open(&cold_server).await;
    assert_eq!(cold.response(&reference).unwrap(), body);
    assert_eq!(page(&cold), messages);
    assert_eq!(f.script.calls.load(Ordering::SeqCst), calls);
    assert_eq!(f.credentials.load(Ordering::SeqCst), credentials);
    assert_eq!(std::fs::read(f.file()).unwrap(), bytes);
    cold_server.close().await;
}

/// An empty body keeps one adopted shape instead of inventing blocks.
#[tokio::test]
async fn empty_plain_body_keeps_the_same_original_shape() {
    let f = Fixture::new(vec![run(bare("")), run(plain("next"))]);
    let server = f.server(chat(None), vec![], None, WINDOW);
    let session = f.open(&server).await;
    assert_eq!(
        ask(&session, "r1", "问题").await,
        json!({"status":"completed","output":""})
    );
    assert_eq!(ask(&session, "r2", "下一个").await["status"], "completed");
    let records = f.records();
    let messages = page(&session);
    // The empty answer is the only adopted body without text.
    let message = messages
        .iter()
        .find(|message| message["role"] == "assistant" && message["content"] == "")
        .expect("the empty answer is appended with its reference");
    let reference = message["responseRef"].as_str().unwrap();
    let turn = records
        .iter()
        .find(|(key, value)| key.starts_with("turn:") && value["responseRef"] == json!(reference))
        .map(|(_, value)| value.clone())
        .expect("a completed turn owns the same reference");
    assert_eq!(turn["status"], "completed");
    assert_eq!(message["blocks"], json!([]));
    let body = session.response(reference).unwrap();
    assert_eq!(body["text"], "");
    assert_eq!(body["blocks"], json!([]));
    let nested = records
        .values()
        .filter_map(|value| value["messages"].as_array())
        .flatten()
        .find(|message| message["responseRef"] == json!(reference))
        .expect("the next freeze carries the empty answer");
    assert!(
        nested.get("blocks").is_none() && nested.get("content").is_none(),
        "the physical nested form keeps only the reference"
    );
    server.close().await;
}

/// Completion and promotion stay the two original physical batches.
#[tokio::test]
async fn queued_input_starts_after_the_completion_batch_in_its_own_batch() {
    let gate = Arc::new(Gate::default());
    let f = Fixture::new(vec![
        held(&gate, plain("第一轮答案")),
        run(plain("第二轮答案")),
    ]);
    let server = f.server(chat(None), vec![], None, WINDOW);
    let session = f.open(&server).await;
    let original = session.submit("r1", "问题一").unwrap();
    gate.entered().await;
    let queued = session.submit("r2", "问题二").unwrap();
    assert!(
        f.records()["input:r2"].get("turnId").is_none(),
        "a queued input has no turn before promotion"
    );
    gate.release.notify_one();
    assert_eq!(settle(&original).await["status"], "completed");
    assert_eq!(settle(&queued).await["status"], "completed");
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();

    let rows = f.rows();
    let completion = rows
        .iter()
        .find(|row| {
            row["changes"].as_array().unwrap().iter().any(|change| {
                change["id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("turn:"))
                    && change["value"]["status"] == "completed"
                    && change["value"].get("responseRef").is_some()
            })
        })
        .unwrap();
    let promotion =
        rows.iter()
            .find(|row| {
                row["changes"].as_array().unwrap().iter().any(|change| {
                    change["id"] == "input:r2" && change["value"]["status"] == "accepted"
                })
            })
            .unwrap();
    assert_eq!(
        promotion["seq"].as_u64().unwrap(),
        completion["seq"].as_u64().unwrap() + 1,
        "promotion is its own following batch, not merged into the terminal batch"
    );
    let promoted = promotion["changes"].as_array().unwrap();
    assert!(
        !promoted.iter().any(
            |change| change["id"] == "input:r2" && change["value"].get("responseRef").is_some()
        ),
        "promotion never borrows the terminal reference"
    );
    let promoted_turn = promoted
        .iter()
        .find(|change| change["id"].as_str().unwrap().starts_with("turn:"))
        .unwrap();
    assert_eq!(promoted_turn["value"]["status"], "running");
    assert!(promoted_turn["value"].get("responseRef").is_none());
    assert!(promoted.iter().any(|change| {
        change["value"]["role"] == "user" && change["value"]["content"] == "问题二"
    }));
    assert!(
        !completion["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|change| { change["id"].as_str().is_some_and(|id| id == "input:r2") })
    );

    let records = f.records();
    let turns = turn_keys(&records);
    assert_eq!(turns.len(), 2);
    let references: Vec<&str> = turns
        .iter()
        .filter_map(|key| records[key]["responseRef"].as_str())
        .collect();
    assert_eq!(
        references.len(),
        2,
        "each completed turn owns its own reference"
    );
    assert_ne!(references[0], references[1]);
    assert_eq!(
        answers(&page(&session))
            .iter()
            .map(|message| message["content"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["第一轮答案", "第二轮答案"]
    );
    server.close().await;
}

/// One canonical body per large answer; later freezes stay under the physical cap.
#[tokio::test]
async fn large_plain_answer_keeps_one_artifact_across_three_turns() {
    let text = "界\"\\\n".repeat(75_000);
    assert_eq!(text.chars().count(), 300_000);
    let f = Fixture::new(vec![
        run(plain(&text)),
        run(plain("second")),
        run(plain("third")),
    ]);
    let server = f.server(chat(None), vec![], None, WINDOW);
    let session = f.open(&server).await;
    for (request_id, question) in [("r1", "q1"), ("r2", "q2"), ("r3", "q3")] {
        assert_eq!(
            ask(&session, request_id, question).await["status"],
            "completed"
        );
    }
    let records = f.records();
    let turns = turn_keys(&records);
    assert_eq!(turns.len(), 3);
    let references: Vec<String> = turns
        .iter()
        .map(|key| records[key]["responseRef"].as_str().unwrap().to_owned())
        .collect();
    let large = references
        .iter()
        .find(|reference| {
            records[&format!("request:{reference}")]
                .get("resultBody")
                .is_some()
        })
        .expect("the large answer is externalised once on its canonical request");
    let canonical = &records[&format!("request:{large}")];
    assert_eq!(canonical["result"], json!({"stop":"stop"}));
    let artifact_dir = artifacts(&f.file());
    assert_eq!(
        std::fs::read_dir(&artifact_dir).unwrap().count(),
        1,
        "one canonical body, no duplicate nested body"
    );
    let message_key = records
        .iter()
        .find(|(key, value)| key.starts_with("message:") && value["responseRef"] == json!(large))
        .map(|(key, _)| key.clone())
        .unwrap();
    let physical = &records[&message_key];
    assert!(physical.get("content").is_none() && physical.get("blocks").is_none());
    let nested = records
        .values()
        .filter_map(|value| value["messages"].as_array())
        .flatten()
        .find(|message| message["responseRef"] == json!(large))
        .expect("the next freeze carries the same reference, not a second body");
    assert_eq!(nested, physical);
    assert_eq!(session.response(large).unwrap()["text"], text);
    assert_eq!(session.response(large).unwrap()["blocks"], ordered(&text));
    for row in f.rows() {
        assert!(
            serde_json::to_vec(&row).unwrap().len() + 1 < 1024 * 1024,
            "physical rows stay under the original line cap"
        );
    }
    let messages = page(&session);
    let body = session.response(large).unwrap();
    server.close().await;
    let cold_server = f.server(chat(None), vec![], None, WINDOW);
    let cold = f.open(&cold_server).await;
    assert_eq!(cold.response(large).unwrap(), body);
    assert_eq!(page(&cold), messages);
    assert!(f.script.requests().len() == 3, "cold reads never sample");
    cold_server.close().await;
}

/// Truncated and undeclared-tool candidates are adopted on their request, but the
/// failed turn and the history never claim a reference.
#[tokio::test]
async fn non_completed_plain_terminals_never_carry_a_turn_reference() {
    for (result, code) in [
        (
            json!({"type":"result","text":"cut","stop":"length"}),
            "truncated-output",
        ),
        (
            json!({"type":"result","text":"","stop":"tools","toolCalls":[
                {"id":"c","name":"fetch","arguments":"{}"}]}),
            "unexpected-tool-call",
        ),
    ] {
        let f = Fixture::new(vec![run(result.clone())]);
        let server = f.server(chat(None), vec![], None, WINDOW);
        let session = f.open(&server).await;
        assert_eq!(
            ask(&session, "r1", "question").await,
            json!({"status":"failed","code":code})
        );
        let records = f.records();
        let turns = turn_keys(&records);
        assert_eq!(turns.len(), 1);
        assert_eq!(records[&turns[0]]["status"], "failed");
        assert!(records[&turns[0]].get("responseRef").is_none());
        let messages = page(&session);
        assert!(
            answers(&messages).is_empty(),
            "{code}: no assistant message is appended for a failed turn"
        );
        let request = records
            .iter()
            .find(|(key, value)| key.starts_with("request:") && value.get("result").is_some())
            .map(|(key, value)| (key.clone(), value.clone()))
            .expect("the protocol result is still adopted on its own request");
        assert_eq!(request.1["result"]["stop"], result["stop"]);
        let reference = request.0.strip_prefix("request:").unwrap();
        assert_eq!(session.response(reference).unwrap()["text"], result["text"]);
        server.close().await;
    }
}

/// 主轮自发 end 不成为输出；随后的无工具正文才完成，并带原回复引用。
#[tokio::test]
async fn rejected_end_does_not_replace_the_plain_reply() {
    let end = json!({"type":"result","text":"结束语","stop":"tools","toolCalls":[
        {"id":"end-1","name":"end","arguments":"{\"answer\":\"done\"}"}]});
    let fetch = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch".into(),
        parameters: json!({"type":"object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!("material")) })),
        to_model: None,
        sources: vec![],
        replay: Replay::Safe,
    })
    .unwrap();
    let f = Fixture::new(vec![run(end.clone()), run(plain("最终回复"))]);
    let server = f.server(chat(Some(vec!["fetch"])), vec![fetch], None, WINDOW);
    let session = f.open(&server).await;
    assert_eq!(
        ask(&session, "r1", "question").await,
        json!({"status":"completed","output":"最终回复"})
    );
    let records = f.records();
    let turns = turn_keys(&records);
    assert_eq!(turns.len(), 1);
    assert_eq!(records[&turns[0]]["status"], "completed");
    assert!(records[&turns[0]].get("output").is_none());
    let reference = records[&turns[0]]["responseRef"].as_str().unwrap();
    assert_eq!(session.response(reference).unwrap()["text"], "最终回复");
    let requests = f.script.requests();
    let names: Vec<_> = requests[0]["payload"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|spec| spec["name"].as_str().unwrap())
        .collect();
    assert!(!names.contains(&"end"));
    let messages = page(&session);
    assert!(messages.iter().any(|message| {
        message["role"] == "tool" && message["name"] == "end" && message["isError"] == true
    }));
    let assistant = messages
        .iter()
        .rev()
        .find(|message| message["role"] == "assistant" && message["content"] == "最终回复")
        .unwrap();
    assert_eq!(assistant["responseRef"], reference);
    server.close().await;
}

/// A steer claimed at the completion gate defers the old plain candidate.
#[tokio::test]
async fn steer_claim_defers_the_old_plain_candidate_and_keeps_one_turn() {
    let gate = Arc::new(Gate::default());
    let f = Fixture::new(vec![held(&gate, plain("旧候选")), run(plain("共享答案"))]);
    let server = f.server(chat(None), vec![], None, WINDOW);
    let session = f.open(&server).await;
    let original = session.submit("r1", "问题").unwrap();
    gate.entered().await;
    let steer = session.steer("s1", "新指令").unwrap();
    gate.release.notify_one();
    assert_eq!(
        settle(&original).await,
        json!({"status":"completed","output":"共享答案"})
    );
    assert_eq!(settle(&steer).await["status"], "completed");
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();

    let records = f.records();
    let turns = turn_keys(&records);
    assert_eq!(turns.len(), 1, "the steer keeps the original turn");
    let reference = records[&turns[0]]["responseRef"].as_str().unwrap();
    // Physical request results keep only `stop` and the inline blocks.
    let final_request = records
        .iter()
        .find(|(_, value)| value["result"]["blocks"] == ordered("共享答案"))
        .map(|(key, _)| key.clone())
        .expect("the finally dispatched answer keeps its adopted blocks");
    assert_eq!(
        final_request,
        format!("request:{reference}"),
        "the turn references the finally dispatched answer"
    );
    assert_eq!(session.response(reference).unwrap()["text"], "共享答案");
    let deferred = records
        .iter()
        .find(|(_, value)| value["result"]["blocks"] == ordered("旧候选"))
        .map(|(key, _)| key.clone())
        .expect("the deferred candidate was still adopted on its own request");
    assert_ne!(deferred, final_request);
    let claim = f
        .rows()
        .into_iter()
        .find(|row| {
            row["changes"].as_array().unwrap().iter().any(|change| {
                change["id"] == "input:s1" && change["value"]["delivery"] == "claimed"
            })
        })
        .expect("the completion gate claimed the steer");
    let claimed = claim["changes"].as_array().unwrap();
    assert!(
        !claimed
            .iter()
            .any(|change| change["value"]["role"] == "assistant"),
        "a deferred candidate writes no assistant message in the claim batch"
    );
    assert!(!claimed.iter().any(|change| {
        change["id"]
            .as_str()
            .is_some_and(|id| id.starts_with("turn:"))
            && change["value"].get("responseRef").is_some()
    }));
    let messages = page(&session);
    let assistant = answers(&messages);
    assert_eq!(assistant.len(), 1);
    assert_eq!(assistant[0]["content"], "共享答案");
    assert_eq!(assistant[0]["responseRef"], json!(reference));
    assert_eq!(messages.iter().filter(|m| m["role"] == "user").count(), 2);
    server.close().await;
}

/// Cancel and close never publish a ghost reference for a discarded answer.
#[tokio::test]
async fn cancel_and_close_leave_no_ghost_plain_reference() {
    let gate = Arc::new(Gate::default());
    let f = Fixture::new(vec![held(&gate, plain("迟到答案"))]);
    let server = f.server(chat(None), vec![], None, WINDOW);
    let session = f.open(&server).await;
    let original = session.submit("r1", "问题").unwrap();
    gate.entered().await;
    let turn = f.records()["input:r1"]["turnId"]
        .as_str()
        .unwrap()
        .to_owned();
    session
        .cancel_turn(&turn, CancelOptions::default())
        .await
        .unwrap();
    assert_eq!(settle(&original).await["status"], "cancelled");
    gate.release.notify_one();
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let records = f.records();
    assert_eq!(records[&format!("turn:{turn}")]["status"], "cancelled");
    assert!(
        records[&format!("turn:{turn}")]
            .get("responseRef")
            .is_none()
    );
    assert!(answers(&page(&session)).is_empty());
    server.close().await;

    let gate = Arc::new(Gate::default());
    let f = Fixture::new(vec![held(&gate, plain("关闭中的答案"))]);
    let server = f.server(chat(None), vec![], None, WINDOW);
    let session = f.open(&server).await;
    let pending = session.submit("r1", "问题").unwrap();
    gate.entered().await;
    server.close().await;
    let _ = tokio::time::timeout(WAIT, pending.wait()).await;
    let records = f.records();
    let turns = turn_keys(&records);
    assert_eq!(turns.len(), 1);
    assert_ne!(records[&turns[0]]["status"], "completed");
    assert!(records[&turns[0]].get("responseRef").is_none());
    assert!(
        !records.values().any(|value| value["role"] == "assistant"),
        "closing never appends the discarded answer"
    );
}

/// A compacted plain answer consumes the replacement reference, not its source.
#[tokio::test]
async fn compacted_plain_answer_consumes_the_replacement_reference() {
    let fetch = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch".into(),
        parameters: json!({"type":"object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!("x".repeat(6000))) })),
        to_model: Some(Arc::new(|value| Ok(value.as_str().unwrap().into()))),
        sources: vec![],
        replay: Replay::Safe,
    })
    .unwrap();
    let summary = [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|heading| format!("{heading}\n无记录"))
    .join("\n");
    let mut steps: Vec<Step> = (0..3)
        .map(|index| {
            run(
                json!({"type":"result","text":"","stop":"tools","toolCalls":[
                {"id":format!("call-{index}"),"name":"fetch","arguments":"{}"}]}),
            )
        })
        .collect();
    steps.push(run(plain(&summary)));
    steps.push(run(plain("替换后的答案")));
    let f = Fixture::new(steps);
    let server = f.server(chat(Some(vec!["fetch"])), vec![fetch], None, 6000);
    let session = f.open(&server).await;
    assert_eq!(
        ask(&session, "r1", "问题").await,
        json!({"status":"completed","output":"替换后的答案"})
    );
    let records = f.records();
    let turns = turn_keys(&records);
    assert_eq!(turns.len(), 1);
    let reference = records[&turns[0]]["responseRef"].as_str().unwrap();
    let replacement = &records[&format!("request:{reference}")];
    let source_ref = replacement["replaces"]
        .as_str()
        .expect("the dispatched request is a compaction replacement");
    assert_eq!(
        records[&format!("request:{source_ref}")].get("result"),
        None
    );
    assert_eq!(
        replacement["historySource"],
        records[&format!("request:{source_ref}")]["historySource"]
    );
    let body = session.response(reference).unwrap();
    assert_eq!(body["text"], "替换后的答案");
    let messages = page(&session);
    let assistant = answers(&messages);
    assert_eq!(assistant.len(), 1);
    assert_eq!(assistant[0]["responseRef"], json!(reference));
    assert_ne!(assistant[0]["responseRef"], json!(source_ref));
    let nested = records
        .values()
        .filter_map(|value| value["messages"].as_array())
        .flatten()
        .find(|message| message["responseRef"] == json!(reference));
    assert!(nested.is_none(), "the replacement answer is the last turn");
    server.close().await;
}

// The actual default adapter wire and the sole estimator, not a reproduced mapper.
fn endpoint(responses: Vec<String>) -> (String, std::thread::JoinHandle<Vec<Value>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let worker = std::thread::spawn(move || {
        let mut requests = Vec::new();
        for response in responses {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(WAIT)).unwrap();
            socket.set_write_timeout(Some(WAIT)).unwrap();
            let mut bytes = Vec::new();
            let (header_end, length) = loop {
                let mut buffer = [0; 8192];
                let count = socket.read(&mut buffer).unwrap();
                assert_ne!(count, 0, "incomplete HTTP header");
                bytes.extend_from_slice(&buffer[..count]);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = std::str::from_utf8(&bytes[..end]).unwrap();
                    assert!(headers.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"));
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap();
                    break (end + 4, length);
                }
            };
            while bytes.len() < header_end + length {
                let mut buffer = [0; 8192];
                let count = socket.read(&mut buffer).unwrap();
                assert_ne!(count, 0, "incomplete HTTP body");
                bytes.extend_from_slice(&buffer[..count]);
            }
            requests.push(serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap());
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
        }
        requests
    });
    (base, worker)
}
fn sse(delta: Value, finish: Option<&str>) -> String {
    format!(
        "data: {}\n\n",
        json!({"choices":[{"index":0,"delta":delta,"finish_reason":finish}]})
    )
}

/// The plain answer reaches the endpoint with its body and reasoning only, and the
/// frozen estimate matches that captured wire.
#[tokio::test]
async fn plain_answer_on_the_actual_adapter_wire_keeps_identity_out_and_matches_the_estimate() {
    let first = plain("第一轮正文");
    let mut response = sse(json!({"reasoning_content":"先🙂"}), None);
    response.push_str(&sse(json!({"content":"第一轮正文"}), None));
    response.push_str(&sse(json!({}), Some("stop")));
    response.push_str("data: [DONE]\n\n");
    let mut second = sse(json!({"content":"第二轮正文"}), None);
    second.push_str(&sse(json!({}), Some("stop")));
    second.push_str("data: [DONE]\n\n");
    let (base, worker) = endpoint(vec![response, second]);
    let f = Fixture::new(vec![]);
    let server = f.server(chat(None), vec![], Some(&base), WINDOW);
    let session = f.open(&server).await;
    assert_eq!(
        ask(&session, "r1", "第一问").await,
        json!({"status":"completed","output":first["text"]})
    );
    assert_eq!(ask(&session, "r2", "第二问").await["status"], "completed");
    let wires = worker.join().unwrap();
    assert_eq!(wires.len(), 2);
    let sent = wires[1]["messages"].as_array().unwrap();
    let actual = sent
        .iter()
        .find(|message| message["role"] == "assistant")
        .expect("the earlier plain answer is on the wire");
    assert_eq!(
        actual,
        &json!({"role":"assistant","content":"第一轮正文","reasoning_content":"先🙂"})
    );
    for field in [
        "index",
        "turnId",
        "requestId",
        "responseRef",
        "callRef",
        "blocks",
    ] {
        assert!(
            actual.get(field).is_none(),
            "private field {field} is absent from the actual wire"
        );
    }
    let records = f.records();
    let next = records
        .values()
        .find(|value| {
            value["messages"]
                .as_array()
                .is_some_and(|messages| messages.iter().any(|m| m.get("responseRef").is_some()))
        })
        .expect("the second frozen request carries the reference");
    let mut input = wires[1].clone();
    for field in ["model", "stream", "stream_options", "max_completion_tokens"] {
        input.as_object_mut().unwrap().remove(field);
    }
    let estimate = (serde_json::to_vec(&input).unwrap().len() + 2) / 3;
    assert_eq!(
        next["contextBudget"]["estimatedInputTokens"],
        json!(estimate)
    );
    server.close().await;
}
