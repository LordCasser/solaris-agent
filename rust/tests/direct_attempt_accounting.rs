//! Direct workflow protocol success and business acceptance are independent.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Error, ModelStream, Protocol, ServerOptions, Session,
    ToolDefinition, UsageQuery, WorkflowChannel, WorkflowConfiguration, define_tool,
    define_workflow_channel,
};
use tokio::sync::Semaphore;

const WAIT: Duration = Duration::from_secs(5);
const ID: &str = "00000000-0000-4000-8000-000000000019";

struct Metered {
    result: Value,
    calls: AtomicUsize,
    gate: Option<Arc<Gate>>,
}
struct Gate {
    entered: Semaphore,
    release: Semaphore,
}
impl Gate {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        })
    }
    async fn entered(&self) {
        tokio::time::timeout(WAIT, self.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
}
impl Metered {
    fn new(stop: &str, text: &str, gate: Option<Arc<Gate>>) -> Arc<Self> {
        let mut result = json!({"type":"result", "stop":stop, "text":text});
        if stop == "tools" {
            result["toolCalls"] = json!([{"id":"fetch-one", "name":"fetch", "arguments":"{}"}]);
        }
        Arc::new(Self {
            result,
            calls: AtomicUsize::new(0),
            gate,
        })
    }
}
#[async_trait]
impl Protocol for Metered {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert!(request["payload"].get("tools").is_none());
        let result = self.result.clone();
        let gate = self.gate.clone();
        Ok(Box::pin(async_stream::stream! {
            yield Ok(json!({"type":"usage", "usage":{"input":7,"output":2}, "finalFields":["input","output"]}));
            if let Some(gate) = gate {
                gate.entered.add_permits(1);
                gate.release.acquire().await.unwrap().forget();
            }
            yield Ok(result);
        }))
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
            instructions: "Answer".into(),
            tools: Some(vec!["fetch".into()]),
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
fn server(
    path: &Path,
    channel: Channel,
    protocol: Arc<Metered>,
    executed: Arc<AtomicUsize>,
) -> AgentServer {
    let tool = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch".into(),
        parameters: json!({"type":"object"}),
        execute: Arc::new(move |_| {
            executed.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(json!({})) })
        }),
        parse: None,
        to_model: None,
        sources: vec![],
        replay: solaris_agent::Replay::Unsafe,
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: path.into(), channels: vec![channel], mcp_sources: Vec::new(), registered_tools: vec![tool],
        providers: vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]})],
        authorize: Arc::new(|_| Decision::Allow), resolve_credential: Arc::new(|_,_| Ok("secret".into())),
        protocol: Some(protocol),
    }).unwrap()
}
async fn open(owner: &AgentServer) -> Arc<Session> {
    owner
        .create_session("flow", ID, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap()
}
fn bytes(path: &Path) -> Vec<u8> {
    std::fs::read(path.join("flow").join(format!("{ID}.jsonl"))).unwrap()
}
fn rows(path: &Path) -> Vec<Value> {
    std::str::from_utf8(&bytes(path))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn records(path: &Path) -> BTreeMap<String, Value> {
    let mut held: BTreeMap<String, Value> = rows(path)
        .into_iter()
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
        .map(|change| {
            (
                change["id"].as_str().unwrap().into(),
                change["value"].clone(),
            )
        })
        .collect();
    let requests = held.clone();
    for (id, value) in &mut held {
        if id.starts_with("attempt:") {
            if let Some(reference) = value["responseRef"].as_str() {
                let result = &requests[&format!("request:{reference}")]["result"];
                let text: String = result["blocks"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|block| block["type"] == "text")
                    .map(|block| block["text"].as_str().unwrap())
                    .collect();
                value["text"] = json!(text);
                value["blocks"] = result["blocks"].clone();
            }
        }
    }
    held
}
fn attempts(held: &BTreeMap<String, Value>) -> Vec<&Value> {
    held.iter()
        .filter(|(id, _)| id.starts_with("attempt:"))
        .map(|(_, value)| value)
        .collect()
}
fn advance() -> Advance {
    Arc::new(|_, ctx| {
        Box::pin(async move {
            let text = ctx.request("direct", "probe", Some("material")).await?;
            assert_eq!(ctx.request("direct", "probe", None).await?, text);
            ctx.finish(json!(text))
        })
    })
}
async fn submit(session: &Arc<Session>) -> Value {
    tokio::time::timeout(WAIT, session.submit("r1", "input").unwrap().wait())
        .await
        .unwrap()
}
fn usage(session: &Session) -> Value {
    session
        .usage(UsageQuery {
            request_id: Some("r1"),
            investigation_ref: None,
        })
        .unwrap()
}

#[tokio::test]
async fn rejected_business_text_keeps_protocol_success_usage_and_cold_replay() {
    for (stop, code) in [
        ("length", "truncated-output"),
        ("tools", "unexpected-tool-call"),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let protocol = Metered::new(stop, "incomplete", None);
        let executed = Arc::new(AtomicUsize::new(0));
        let declaration = channel(advance());
        let owner = server(
            directory.path(),
            declaration.clone(),
            protocol.clone(),
            executed.clone(),
        );
        let session = open(&owner).await;
        let result = submit(&session).await;
        assert_eq!(result, json!({"status":"failed", "code":code}));
        let held = records(directory.path());
        let attempts = attempts(&held);
        assert_eq!(attempts.len(), 1);
        let attempt = attempts[0];
        assert_eq!(attempt["status"], "succeeded");
        assert_eq!(attempt["usage"], json!({"input":7,"output":2}));
        assert_eq!(attempt["finalFields"], json!(["input", "output"]));
        assert_eq!(attempt["text"], "incomplete");
        assert_eq!(attempt["stop"], stop);
        assert!(held["workflow"]["requests"].get("direct").is_none());
        let original_usage = usage(&session);
        assert_eq!(original_usage["totals"]["attempts"], 1);
        assert_eq!(original_usage["totals"]["tokens"]["total"], 9);
        assert_eq!(executed.load(Ordering::SeqCst), 0);
        assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
        owner.close().await;
        let before = bytes(directory.path());
        let cold_protocol = Metered::new("stop", "must not run", None);
        let cold = server(
            directory.path(),
            declaration,
            cold_protocol.clone(),
            executed,
        );
        let reopened = open(&cold).await;
        assert_eq!(usage(&reopened)["totals"], original_usage["totals"]);
        assert_eq!(submit(&reopened).await, result);
        assert_eq!(cold_protocol.calls.load(Ordering::SeqCst), 0);
        assert_eq!(bytes(directory.path()), before);
        cold.close().await;
    }
}

#[tokio::test]
async fn valid_text_keeps_attempt_and_stable_cache_in_one_batch() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Metered::new("stop", "accepted", None);
    let owner = server(
        directory.path(),
        channel(advance()),
        protocol.clone(),
        Arc::new(AtomicUsize::new(0)),
    );
    let session = open(&owner).await;
    assert_eq!(
        submit(&session).await,
        json!({"status":"completed","output":"accepted"})
    );
    let successes: Vec<_> = rows(directory.path())
        .into_iter()
        .filter(|row| {
            row["changes"].as_array().unwrap().iter().any(|change| {
                change["id"].as_str().unwrap().starts_with("attempt:")
                    && change["value"]["status"] == "succeeded"
            })
        })
        .collect();
    assert_eq!(successes.len(), 1);
    let adopted = successes[0]["changes"].as_array().unwrap();
    let attempt = adopted
        .iter()
        .find(|change| change["id"].as_str().unwrap().starts_with("attempt:"))
        .unwrap();
    let reference = attempt["value"]["responseRef"].as_str().unwrap();
    let request = adopted
        .iter()
        .find(|change| change["id"] == format!("request:{reference}"))
        .unwrap();
    assert_eq!(request["value"]["owner"]["submissionId"], "r1");
    assert_eq!(
        request["value"]["result"],
        json!({"blocks":[{"type":"text","text":"accepted"}],"stop":"stop"})
    );
    assert!(attempt["value"].get("text").is_none());
    let workflow = successes[0]["changes"]
        .as_array()
        .unwrap()
        .iter()
        .find(|change| change["id"] == "workflow")
        .unwrap();
    assert_eq!(
        workflow["value"]["requests"]["direct"],
        json!({"status":"completed","responseRef":reference})
    );
    assert!(
        !workflow["value"]["requests"]["direct"]
            .as_object()
            .unwrap()
            .contains_key("text")
    );
    assert_eq!(session.response(reference).unwrap()["text"], "accepted");
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
    assert_eq!(usage(&session)["totals"]["tokens"]["total"], 9);
    owner.close().await;
}

#[tokio::test]
async fn real_journal_limit_propagates_without_success_or_cache() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Metered::new("stop", &"x".repeat(1_048_576), None);
    let saved = "s".repeat(1_040_000);
    let material = "m".repeat(10_000);
    let observed = Arc::new(Mutex::new(None));
    let seen = observed.clone();
    let advance: Advance = Arc::new(move |_, ctx| {
        let seen = seen.clone();
        let saved = saved.clone();
        let material = material.clone();
        Box::pin(async move {
            ctx.save(json!(saved))?;
            let error = ctx
                .request("direct", "probe", Some(&material))
                .await
                .unwrap_err();
            *seen.lock().unwrap() = Some(error.code.clone());
            Err(error)
        })
    });
    let owner = server(
        directory.path(),
        channel(advance),
        protocol.clone(),
        Arc::new(AtomicUsize::new(0)),
    );
    let session = open(&owner).await;
    assert_eq!(submit(&session).await["code"], "record-too-large");
    assert_eq!(
        observed.lock().unwrap().as_deref(),
        Some("record-too-large")
    );
    let held = records(directory.path());
    assert!(held["workflow"]["requests"].get("direct").is_none());
    let request_records: Vec<_> = held
        .iter()
        .filter(|(id, _)| id.starts_with("request:"))
        .collect();
    assert!(!request_records.is_empty());
    assert!(
        request_records
            .iter()
            .all(|(_, request)| request.get("result").is_none())
    );
    assert_eq!(
        held["workflow"]["saved"]["1"].as_str().unwrap().len(),
        1_040_000
    );
    assert!(
        !attempts(&held)
            .iter()
            .any(|attempt| attempt["status"] == "succeeded")
    );
    assert!(!rows(directory.path()).iter().any(|row| {
        row["changes"].as_array().unwrap().iter().any(|change| {
            change["id"].as_str().unwrap().starts_with("attempt:")
                && change["value"]["status"] == "succeeded"
        })
    }));
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
    owner.close().await;
}

#[tokio::test]
async fn revoked_phase_rejects_late_invalid_result_without_writes() {
    let directory = tempfile::tempdir().unwrap();
    let gate = Gate::new();
    let protocol = Metered::new("length", "late invalid", Some(gate.clone()));
    let task = Arc::new(Mutex::new(None));
    let tasks = task.clone();
    let advance: Advance = Arc::new(move |workflow, ctx| {
        let gate = gate.clone();
        let tasks = tasks.clone();
        Box::pin(async move {
            if !workflow["saved"].as_object().unwrap().is_empty() {
                return ctx.finish(json!({"new":true}));
            }
            let old = ctx.clone();
            *tasks.lock().unwrap() = Some(tokio::spawn(async move {
                old.request("direct", "probe", None).await
            }));
            gate.entered().await;
            ctx.save(json!({"new":true}))
        })
    });
    let owner = server(
        directory.path(),
        channel(advance),
        protocol.clone(),
        Arc::new(AtomicUsize::new(0)),
    );
    let session = open(&owner).await;
    assert_eq!(submit(&session).await["status"], "completed");
    let before = bytes(directory.path());
    protocol.gate.as_ref().unwrap().release.add_permits(1);
    let old = task.lock().unwrap().take().unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, old)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .code,
        "invalid-workflow-call"
    );
    assert_eq!(bytes(directory.path()), before);
    let held = records(directory.path());
    assert!(held["workflow"]["requests"].get("direct").is_none());
    assert!(
        !attempts(&held)
            .iter()
            .any(|attempt| attempt["status"] == "succeeded")
    );
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
    owner.close().await;
}
