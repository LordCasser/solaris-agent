//! F11: actual Protocol observations survive the original attempt's terminal commit.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Error, GenerationChannel, InteractiveChannel,
    ModelStream, Protocol, Replay, ServerOptions, Session, ToolDefinition, WorkflowChannel,
    WorkflowConfiguration, define_generation_channel, define_interactive_channel, define_tool,
    define_workflow_channel,
};
use tokio::sync::Semaphore;

const WAIT: Duration = Duration::from_secs(5);
const ID: &str = "00000000-0000-4000-8000-000000000011";

#[derive(Clone, Copy)]
enum Ending {
    Success,
    Error,
    Park,
    ResultThenError,
}

struct Script {
    ending: Ending,
    calls: AtomicUsize,
    observed: Arc<Semaphore>,
    usage: bool,
}
impl Script {
    fn new(ending: Ending) -> Self {
        Self {
            ending,
            calls: AtomicUsize::new(0),
            observed: Arc::new(Semaphore::new(0)),
            usage: true,
        }
    }
    async fn observed(&self) {
        tokio::time::timeout(WAIT, self.observed.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let ending = self.ending;
        let observed = self.observed.clone();
        let usage = self.usage;
        Ok(Box::pin(async_stream::stream! {
            if usage {
                yield Ok(json!({"type":"usage", "usage":{"input":100,"cacheRead":60}, "finalFields":["cacheRead","cacheRead"]}));
                yield Ok(json!({"type":"usage", "usage":{"input":90}, "finalFields":["input"]}));
                yield Ok(json!({"type":"usage", "usage":{}}));
            }
            if matches!(ending, Ending::ResultThenError) {
                yield Ok(json!({"type":"result", "text":"observed", "stop":"stop", "usage":{"output":7}, "finalFields":["output"]}));
            }
            // This point is reached only after the consumer processed all observations.
            observed.add_permits(1);
            match ending {
                Ending::Success => yield Ok(json!({"type":"result", "text":"answer", "stop":"stop", "usage":{"output":0}, "finalFields":["output"]})),
                Ending::Error | Ending::ResultThenError => yield Err(Error::model("transport", true)),
                Ending::Park => std::future::pending::<()>().await,
            }
        }))
    }
}
fn generation(timeout_ms: Option<u64>) -> Channel {
    define_generation_channel(GenerationChannel {
        name: "obs".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer".into(),
        timeout_ms,
        ..Default::default()
    })
    .unwrap()
    .into()
}
fn workflow(advance: Advance) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "obs".into(),
        version: "1".into(),
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Probe".into(),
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
fn server(path: &Path, channel: Channel, protocol: Arc<dyn Protocol>) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir:path.into(), channels:vec![channel], mcp_sources: Vec::new(), registered_tools:vec![],
        providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]})],
        authorize:Arc::new(|_| Decision::Allow), resolve_credential:Arc::new(|_,_| Ok("secret".into())), protocol:Some(protocol),
    }).unwrap()
}
async fn open(owner: &AgentServer) -> Arc<Session> {
    owner
        .create_session("obs", ID, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap()
}
fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path.join("obs").join(format!("{ID}.jsonl")))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn records(path: &Path) -> BTreeMap<String, Value> {
    rows(path)
        .iter()
        .flat_map(|row| {
            row["changes"].as_array().unwrap().iter().map(|change| {
                (
                    change["id"].as_str().unwrap().to_owned(),
                    change["value"].clone(),
                )
            })
        })
        .collect()
}
/// Fold a physically deduplicated direct-cache entry back to its logical value.
///
/// A `responseRef` entry stores no `text`: the canonical `request.result` already
/// carries it (design「物理 workflow.requests 的显式引用项只省 text」).
fn cached_text(candidate: &BTreeMap<String, Value>, entry: &Value) -> Value {
    let Some(reference) = entry.get("responseRef").and_then(Value::as_str) else {
        return entry.get("text").cloned().unwrap_or(Value::Null);
    };
    let result = &candidate[&format!("request:{reference}")]["result"];
    match result.get("text").and_then(Value::as_str) {
        Some(text) => json!(text),
        None => json!(
            result["blocks"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|block| block["type"] == "text")
                .filter_map(|block| block["text"].as_str())
                .collect::<String>()
        ),
    }
}
fn attempts(path: &Path) -> Vec<(String, Value)> {
    records(path)
        .into_iter()
        .filter(|(id, _)| id.starts_with("attempt:"))
        .collect()
}
fn observed_input(attempt: &Value) {
    assert_eq!(attempt["usage"]["input"], 90);
    assert_eq!(attempt["usage"]["cacheRead"], 60);
    assert_eq!(attempt["startedAt"].is_string(), true);
}
async fn outcome(submission: &solaris_agent::Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}

#[tokio::test]
async fn success_folds_corrections_final_union_and_zero_into_the_original_terminal_batch() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Script::new(Ending::Success));
    let owner = server(directory.path(), generation(None), protocol.clone());
    let session = open(&owner).await;
    assert_eq!(
        outcome(&session.submit("input", "question").unwrap()).await["status"],
        "completed"
    );
    let attempts = attempts(directory.path());
    assert_eq!(attempts.len(), 1);
    let (id, attempt) = &attempts[0];
    observed_input(attempt);
    assert_eq!(attempt["usage"]["output"], 0);
    assert_eq!(
        attempt["finalFields"],
        json!(["cacheRead", "input", "output"])
    );
    let revisions: Vec<_> = rows(directory.path())
        .into_iter()
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
        .filter(|change| change["id"] == *id)
        .collect();
    assert_eq!(revisions.len(), 2, "usage events add no Journal batches");
    assert_eq!(attempt["startedAt"], revisions[0]["value"]["startedAt"]);
    owner.close().await;
}

#[tokio::test]
async fn errors_keep_usage_and_result_observations_without_replacing_the_original_error_code() {
    for ending in [Ending::Error, Ending::ResultThenError] {
        let directory = tempfile::tempdir().unwrap();
        let protocol = Arc::new(Script::new(ending));
        let owner = server(directory.path(), generation(None), protocol);
        let session = open(&owner).await;
        assert_eq!(
            outcome(&session.submit("input", "question").unwrap()).await["code"],
            "transport"
        );
        let (_, attempt) = &attempts(directory.path())[0];
        observed_input(attempt);
        assert_eq!(attempt["error"]["code"], "transport");
        if matches!(ending, Ending::ResultThenError) {
            assert_eq!(attempt["usage"]["output"], 7);
            assert_eq!(
                attempt["finalFields"],
                json!(["cacheRead", "input", "output"])
            );
        } else {
            assert!(attempt["usage"].get("output").is_none());
        }
        owner.close().await;
    }
}

#[tokio::test]
async fn no_metrics_failure_does_not_add_usage_or_final_fields() {
    let directory = tempfile::tempdir().unwrap();
    let mut protocol = Script::new(Ending::Error);
    protocol.usage = false;
    let owner = server(directory.path(), generation(None), Arc::new(protocol));
    let session = open(&owner).await;
    outcome(&session.submit("input", "question").unwrap()).await;
    let (_, attempt) = &attempts(directory.path())[0];
    assert!(attempt.get("usage").is_none());
    assert!(attempt.get("finalFields").is_none());
    owner.close().await;
}

#[tokio::test]
async fn cancel_and_close_keep_parked_observations_and_cold_open_never_dispatches() {
    for cancel in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let protocol = Arc::new(Script::new(Ending::Park));
        let owner = server(directory.path(), generation(None), protocol.clone());
        let session = open(&owner).await;
        let submission = session.submit("input", "question").unwrap();
        protocol.observed().await;
        if cancel {
            session.cancel(Default::default()).await.unwrap();
            assert_eq!(outcome(&submission).await["status"], "cancelled");
        }
        owner.close().await;
        let before = records(directory.path());
        let (_, attempt) = &attempts(directory.path())[0];
        observed_input(attempt);
        assert_eq!(attempt["error"]["code"], "stop-unknown");
        assert_eq!(attempt["finalFields"], json!(["cacheRead", "input"]));
        let calls = protocol.calls.load(Ordering::SeqCst);
        let reopened_owner = server(directory.path(), generation(None), protocol.clone());
        let reopened = open(&reopened_owner).await;
        reopened.view().unwrap();
        assert_eq!(records(directory.path()), before);
        assert_eq!(protocol.calls.load(Ordering::SeqCst), calls);
        reopened_owner.close().await;
    }
}

#[tokio::test]
async fn deadline_keeps_observations_on_the_deadline_attempt() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Script::new(Ending::Park));
    let owner = server(directory.path(), generation(Some(1000)), protocol.clone());
    let session = open(&owner).await;
    let submission = session.submit("input", "question").unwrap();
    protocol.observed().await;
    assert_eq!(outcome(&submission).await["code"], "deadline");
    let (_, attempt) = &attempts(directory.path())[0];
    observed_input(attempt);
    assert_eq!(attempt["error"]["code"], "deadline");
    owner.close().await;
}

#[tokio::test]
async fn direct_request_observations_and_cached_answer_commit_together() {
    let directory = tempfile::tempdir().unwrap();
    let advance: Advance = Arc::new(|_, context| {
        Box::pin(async move {
            let text = context.request("sample", "probe", Some("question")).await?;
            context.finish(json!(text))
        })
    });
    let protocol = Arc::new(Script::new(Ending::Success));
    let owner = server(
        directory.path(),
        workflow(advance.clone()),
        protocol.clone(),
    );
    let session = open(&owner).await;
    assert_eq!(
        outcome(&session.submit("input", "question").unwrap()).await["status"],
        "completed"
    );
    let (id, attempt) = &attempts(directory.path())[0];
    observed_input(attempt);
    let batches = rows(directory.path());
    let terminal = batches
        .iter()
        .find(|row| {
            row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|change| change["id"] == *id && change["value"]["status"] == "succeeded")
        })
        .unwrap();
    let changes = terminal["changes"].as_array().unwrap();
    let cached = changes
        .iter()
        .find(|change| change["id"] == "workflow")
        .expect("cache commit shares the terminal batch");
    // Physical row omits the text behind the explicit reference; the logical value keeps it.
    assert!(cached["value"]["requests"]["sample"].get("text").is_none());
    let reference = cached["value"]["requests"]["sample"]["responseRef"]
        .as_str()
        .expect("actual producer ref");
    assert_eq!(
        cached_text(
            &records(directory.path()),
            &cached["value"]["requests"]["sample"]
        ),
        "answer"
    );
    assert!(
        changes
            .iter()
            .any(|change| change["id"] == format!("request:{reference}")),
        "the referenced request result commits in the same batch as the cached answer"
    );
    owner.close().await;
    let before = records(directory.path());
    let reopened_owner = server(directory.path(), workflow(advance), protocol.clone());
    let reopened = open(&reopened_owner).await;
    outcome(&reopened.submit("input", "question").unwrap()).await;
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
    assert_eq!(records(directory.path()), before);
    reopened_owner.close().await;
}

struct SummaryScript {
    calls: AtomicUsize,
}
#[async_trait]
impl Protocol for SummaryScript {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        let index = self.calls.fetch_add(1, Ordering::SeqCst);
        let text = match index {
            0 => String::new(),
            1 => "a".repeat(6000),
            2 => String::new(),
            3 => [
                "任务与约束",
                "事实与证据",
                "已完成动作",
                "未决问题",
                "当时的工作位置",
            ]
            .map(|heading| format!("{heading}\n无记录"))
            .join("\n"),
            4 => "done".to_owned(),
            _ => panic!("unexpected dispatch {index}"),
        };
        Ok(Box::pin(async_stream::stream! {
            yield Ok(json!({"type":"usage","usage":{"input":10*(index+1)},"finalFields":["input"]}));
            if index == 2 {
                yield Err(Error::model("transport",true));
            } else if index == 0 {
                yield Ok(json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"fetch","name":"fetch","arguments":"{}"}]}));
            } else {
                yield Ok(json!({"type":"result","text":text,"stop":"stop","usage":{"output":20},"finalFields":["output"]}));
            }
        }))
    }
}

#[tokio::test]
async fn actual_summary_retry_uses_the_exact_second_attempt_identity() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(SummaryScript {
        calls: AtomicUsize::new(0),
    });
    let channel = define_interactive_channel(InteractiveChannel {
        name: "obs".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["fetch".into()]),
        ..Default::default()
    })
    .unwrap();
    let tool = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch material.".into(),
        parameters: json!({"type":"object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!("x".repeat(6000))) })),
        to_model: Some(Arc::new(|value| Ok(value.as_str().unwrap().to_owned()))),
        sources: vec![],
        replay: Replay::Safe,
    })
    .unwrap();
    let owner = AgentServer::create(ServerOptions {
        data_dir:directory.path().into(),channels:vec![channel.into()],mcp_sources: Vec::new(), registered_tools:vec![tool],
        providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":6000,"maxOutputTokens":512}]})],
        authorize:Arc::new(|_|Decision::Allow),resolve_credential:Arc::new(|_,_|Ok("secret".into())),protocol:Some(protocol.clone()),
    }).unwrap();
    let session = open(&owner).await;
    assert_eq!(
        outcome(&session.submit("first", "first constraint").unwrap()).await["status"],
        "completed"
    );
    assert_eq!(
        outcome(&session.submit("second", &"u".repeat(6000)).unwrap()).await["status"],
        "completed"
    );
    let records = records(directory.path());
    let (id, request) = records
        .iter()
        .find(|(id, value)| id.starts_with("request:") && value["purpose"] == "summary")
        .unwrap();
    assert_eq!(request["owner"]["submissionId"], "second");
    let reference = id.strip_prefix("request:").unwrap();
    let first = &records[&format!("attempt:{reference}:1")];
    let second = &records[&format!("attempt:{reference}:2")];
    assert_eq!(first["error"]["code"], "transport");
    assert_eq!(first["usage"], json!({"input":30}));
    assert_eq!(first["finalFields"], json!(["input"]));
    assert_eq!(second["status"], "succeeded");
    assert_eq!(second["usage"], json!({"input":40,"output":20}));
    assert_eq!(second["finalFields"], json!(["input", "output"]));
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 5);
    owner.close().await;
}

struct Siblings {
    observed: Arc<Semaphore>,
}
#[async_trait]
impl Protocol for Siblings {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let first = request["payload"]["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["content"]
            == "first";
        let input = if first { 11 } else { 22 };
        let observed = self.observed.clone();
        Ok(Box::pin(async_stream::stream! {
            yield Ok(json!({"type":"usage","usage":{"input":input},"finalFields":["input"]}));
            observed.add_permits(1);
            std::future::pending::<()>().await;
        }))
    }
}

#[tokio::test]
async fn concurrent_siblings_keep_their_own_protocol_observations_on_cancel() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Siblings {
        observed: Arc::new(Semaphore::new(0)),
    });
    let advance: Advance = Arc::new(|_, context| {
        Box::pin(async move {
            let (first, second) = tokio::join!(
                context.request("first", "probe", Some("first")),
                context.request("second", "probe", Some("second")),
            );
            context.finish(json!([first?, second?]))
        })
    });
    let owner = server(directory.path(), workflow(advance), protocol.clone());
    let session = open(&owner).await;
    session.submit("input", "question").unwrap();
    tokio::time::timeout(WAIT, protocol.observed.acquire_many(2))
        .await
        .unwrap()
        .unwrap()
        .forget();
    session.cancel(Default::default()).await.unwrap();
    let records = records(directory.path());
    let attempts = attempts(directory.path());
    assert_eq!(attempts.len(), 2);
    for (id, attempt) in attempts {
        let reference = id
            .strip_prefix("attempt:")
            .unwrap()
            .strip_suffix(":1")
            .unwrap();
        let request = &records[&format!("request:{reference}")];
        let first = request["messages"].as_array().unwrap().last().unwrap()["content"] == "first";
        assert_eq!(attempt["usage"]["input"], if first { 11 } else { 22 });
        assert_eq!(attempt["finalFields"], json!(["input"]));
        assert_eq!(attempt["error"]["code"], "stop-unknown");
    }
    owner.close().await;
}

#[tokio::test]
async fn dropping_an_outer_request_future_preserves_the_observed_attempt_for_original_cleanup() {
    let directory = tempfile::tempdir().unwrap();
    let protocol = Arc::new(Script::new(Ending::Park));
    let advance: Advance = {
        let protocol = protocol.clone();
        Arc::new(move |_, context| {
            let protocol = protocol.clone();
            Box::pin(async move {
                let mut request = Box::pin(context.request("sample", "probe", Some("question")));
                tokio::select! {
                    result = &mut request => panic!("request unexpectedly returned: {result:?}"),
                    () = protocol.observed() => {},
                }
                drop(request);
                Err(Error::new("caller-failed", 500))
            })
        })
    };
    let owner = server(directory.path(), workflow(advance), protocol.clone());
    let session = open(&owner).await;
    outcome(&session.submit("input", "question").unwrap()).await;
    // Original invocation cleanup owns the stop-unknown commit after the future drop.
    session.when_idle().await.unwrap();
    let (_, attempt) = &attempts(directory.path())[0];
    observed_input(attempt);
    assert_eq!(attempt["error"]["code"], "stop-unknown");
    assert_eq!(protocol.calls.load(Ordering::SeqCst), 1);
    owner.close().await;
}
