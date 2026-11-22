//! S7 root/loop investigation budgets survive actual close, cold open, and recover.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Decision, Error, LoopChannel, ModelStream, Protocol, Replay,
    ServerOptions, Session, ToolDefinition, WorkflowChannel, WorkflowConfiguration,
    define_loop_channel, define_tool, define_workflow_channel,
};
use tokio::sync::Semaphore;

const WAIT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, PartialEq)]
enum Boundary {
    Model,
    Tool,
    InvalidTool,
}

fn tool_result(name: &str, arguments: Value) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
        {"id": "provider-call", "name": name, "arguments": arguments.to_string()}
    ]})
}

struct Interrupted {
    boundary: Boundary,
    started: Semaphore,
    requests: Mutex<Vec<Value>>,
}

#[async_trait]
impl Protocol for Interrupted {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let material = request["payload"]["messages"][1]["content"]
            .as_str()
            .unwrap()
            .to_owned();
        let number = {
            let mut requests = self.requests.lock().unwrap();
            requests.push(request);
            requests
                .iter()
                .filter(|request| request["payload"]["messages"][1]["content"] == material)
                .count()
        };
        let response = if material == "cached" {
            tool_result("end", json!({"answer": "cached"}))
        } else if self.boundary == Boundary::Model
            || self.boundary == Boundary::InvalidTool && number > 1
        {
            self.started.add_permits(1);
            return Ok(Box::pin(futures_util::stream::pending()));
        } else {
            tool_result(
                "fetch",
                if self.boundary == Boundary::InvalidTool {
                    json!({"q": 3})
                } else {
                    json!({"q": "unfinished"})
                },
            )
        };
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(response) },
        )))
    }
}

#[derive(Default)]
struct Resumed {
    calls: AtomicUsize,
}

#[async_trait]
impl Protocol for Resumed {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Box::pin(futures_util::stream::once(async {
            Ok(tool_result("end", json!({"answer": "extra"})))
        })))
    }
}

async fn signalled(signal: &Semaphore) {
    tokio::time::timeout(WAIT, signal.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
}

fn channel(looping: bool, boundary: Boundary, model_allowance: u64, advance: Advance) -> Channel {
    let configurations = vec![WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe".into(),
        tools: Some(vec!["fetch".into()]),
        end: Some(
            json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}),
        ),
        ..Default::default()
    }];
    let model = (boundary == Boundary::Model).then_some(model_allowance);
    let tool = (boundary != Boundary::Model).then_some(1);
    if looping {
        define_loop_channel(LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "flow".into(),
            version: "1".into(),
            interval_ms: 3_600_000,
            configurations,
            progress: None,
            initial: Arc::new(|_| Ok(json!({}))),
            advance,
            timeout_ms: None,
            max_model_calls: model,
            max_tool_calls: tool,
            max_concurrent_tools: None,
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
            name: "flow".into(),
            version: "1".into(),
            configurations,
            progress: None,
            initial: Arc::new(|_| Ok(json!({}))),
            advance,
            max_model_calls: model,
            max_tool_calls: tool,
            max_concurrent_tools: None,
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
        .unwrap()
        .into()
    }
}

fn server(
    path: &Path,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    tool: ToolDefinition,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(), channels: vec![channel], mcp_sources: Vec::new(), registered_tools: vec![tool],
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]})],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())), protocol: Some(protocol),
    }).unwrap()
}

async fn open(owner: &AgentServer, id: &str) -> Arc<Session> {
    owner
        .create_session(
            "flow",
            id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap()
}

fn journal_path(path: &Path, id: &str) -> PathBuf {
    path.join("flow").join(format!("{id}.jsonl"))
}

fn records(path: &Path) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for line in std::fs::read_to_string(path).unwrap().lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        for change in row["changes"].as_array().unwrap() {
            records.insert(
                change["id"].as_str().unwrap().into(),
                change["value"].clone(),
            );
        }
    }
    records
}

async fn recovery(looping: bool, boundary: Boundary, model_allowance: u64) {
    let directory = tempfile::tempdir().unwrap();
    let interrupted = Arc::new(Interrupted {
        boundary,
        started: Semaphore::new(0),
        requests: Mutex::new(vec![]),
    });
    let tool_started = Arc::new(Semaphore::new(0));
    let cached = Arc::new(Semaphore::new(0));
    let adopted = Arc::new(Mutex::new(vec![]));
    let executions = Arc::new(AtomicUsize::new(0));
    let tool = define_tool(ToolDefinition {
        name: "fetch".into(), description: "Fetch".into(),
        parameters: json!({"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]}),
        parse: None,
        execute: Arc::new({
            let executions = Arc::clone(&executions);
            let tool_started = Arc::clone(&tool_started);
            move |_| {
                executions.fetch_add(1, Ordering::SeqCst);
                tool_started.add_permits(1);
                Box::pin(futures_util::future::pending())
            }
        }),
        to_model: None, sources: vec!["research".into()], replay: Replay::Unsafe,
    }).unwrap();
    let advance: Advance = {
        let cached = Arc::clone(&cached);
        let adopted = Arc::clone(&adopted);
        Arc::new(move |_, context| {
            let cached = Arc::clone(&cached);
            let adopted = Arc::clone(&adopted);
            Box::pin(async move {
                let first = async {
                    let candidate = context
                        .investigate("cached", "probe", Some("cached"))
                        .await?;
                    adopted.lock().unwrap().push(candidate.clone());
                    cached.add_permits(1);
                    Ok::<_, Error>(candidate)
                };
                let second = context.investigate("unfinished", "probe", Some("unfinished"));
                let (first, second) = tokio::try_join!(first, second)?;
                context.finish(json!([first, second]))?;
                Ok(())
            })
        })
    };
    let declaration = channel(looping, boundary, model_allowance, advance);
    let owner = server(
        directory.path(),
        declaration.clone(),
        interrupted.clone(),
        tool.clone(),
    );
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, &id).await;
    session.submit("original", "input").unwrap();
    signalled(&cached).await;
    signalled(if boundary == Boundary::Tool {
        &tool_started
    } else {
        &interrupted.started
    })
    .await;
    let path = journal_path(directory.path(), &id);
    let original = records(&path);
    let entries = &original["workflow"]["investigations"];
    assert_eq!(entries["cached"]["status"], "completed");
    assert_eq!(entries["unfinished"]["status"], "active");
    let key = entries["unfinished"]["conversationKey"]
        .as_str()
        .unwrap()
        .to_owned();
    let turn = original[&key]["turnId"].clone();
    let answer_requests: Vec<_> = original
        .iter()
        .filter(|(id, request)| {
            id.starts_with("request:") && request["owner"]["conversationKey"] == key
        })
        .collect();
    assert_eq!(
        answer_requests.len(),
        if boundary == Boundary::InvalidTool {
            2
        } else {
            1
        }
    );
    for (_, request) in &answer_requests {
        assert_eq!(
            request["owner"],
            json!({"submissionId": "original", "conversationKey": key, "turnId": turn})
        );
        assert_eq!(request["purpose"], "answer");
        assert_eq!(
            request["origin"],
            if looping {
                "loop-round"
            } else {
                "investigation"
            }
        );
    }
    let reference = answer_requests[0].0.strip_prefix("request:").unwrap();
    let attempt_id = format!("attempt:{reference}:1");
    if boundary == Boundary::Model {
        assert_eq!(original[&attempt_id]["status"], "pending");
    }
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
    let closed = records(&path);
    if boundary == Boundary::Model {
        assert_eq!(closed[&attempt_id]["status"], "failed");
        assert_eq!(closed[&attempt_id]["error"]["code"], "stop-unknown");
        for field in ["number", "startedAt", "usage"] {
            assert_eq!(closed[&attempt_id][field], original[&attempt_id][field]);
        }
    }

    let resumed = Arc::new(Resumed::default());
    let owner = server(directory.path(), declaration, resumed.clone(), tool);
    let session = open(&owner, &id).await;
    let before = std::fs::read(&path).unwrap();
    session.view().unwrap();
    let submission = session.submit("original", "ignored").unwrap();
    assert_eq!(resumed.calls.load(Ordering::SeqCst), 0);
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert!(session.recover().unwrap());
    let result = tokio::time::timeout(WAIT, submission.wait()).await.unwrap();
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let remaining = boundary == Boundary::Model && model_allowance > 1;
    assert_eq!(
        result,
        if remaining {
            json!({"status": "completed", "output": [{"answer": "cached"}, {"answer": "extra"}]})
        } else {
            json!({"status": "failed", "code": if boundary == Boundary::Model { "model-limit" } else { "tool-limit" }})
        }
    );
    assert_eq!(
        resumed.calls.load(Ordering::SeqCst),
        usize::from(boundary != Boundary::Model || remaining)
    );
    assert_eq!(
        executions.load(Ordering::SeqCst),
        usize::from(boundary == Boundary::Tool)
    );
    assert_eq!(
        *adopted.lock().unwrap(),
        vec![json!({"answer": "cached"}); 2]
    );
    let restored = records(&path);
    assert_eq!(
        restored["workflow"]["investigations"]["cached"],
        entries["cached"]
    );
    assert_eq!(
        restored["workflow"]["investigations"]["unfinished"]["conversationKey"],
        key
    );
    assert_ne!(restored[&key]["turnId"], turn);
    for field in ["acceptedAt", "branchId", "admittedSeq", "deadlineAt"] {
        assert_eq!(
            restored["input:original"][field],
            original["input:original"][field]
        );
    }
    assert_eq!(restored["workflow"]["round"], original["workflow"]["round"]);
    assert_eq!(restored["workflow"]["scope"], original["workflow"]["scope"]);
    for (id, value) in closed
        .iter()
        .filter(|(id, _)| id.starts_with("attempt:") || id.starts_with("call:"))
    {
        if id.starts_with("call:") && value["status"] == "running" {
            assert_eq!(restored[id]["status"], "failed");
            assert_eq!(restored[id]["error"]["code"], "result-unknown");
            for field in [
                "callRef",
                "turnId",
                "requestId",
                "name",
                "rawArguments",
                "prepared",
            ] {
                assert_eq!(restored[id][field], value[field]);
            }
        } else {
            assert_eq!(&restored[id], value, "original fact changed: {id}");
        }
    }
    let calls_for = |all: &BTreeMap<String, Value>, target: &Value| {
        all.iter()
            .filter(|(id, call)| id.starts_with("call:") && call["turnId"] == *target)
            .count()
    };
    if !remaining {
        assert_eq!(calls_for(&restored, &restored[&key]["turnId"]), 0);
    }
    if boundary != Boundary::Model {
        assert_eq!(calls_for(&restored, &turn), 1);
        if boundary == Boundary::InvalidTool {
            let call = restored
                .iter()
                .find(|(id, value)| id.starts_with("call:") && value["turnId"] == turn)
                .unwrap()
                .1;
            assert_eq!(call["status"], "failed");
            assert_eq!(call["error"]["code"], "invalid-arguments");
        }
    }
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
}

#[tokio::test]
async fn root_and_loop_charge_pending_models_after_cold_recovery() {
    for looping in [false, true] {
        recovery(looping, Boundary::Model, 1).await;
    }
}

#[tokio::test]
async fn root_and_loop_charge_old_tool_turns_after_cold_recovery() {
    for looping in [false, true] {
        recovery(looping, Boundary::Tool, 1).await;
    }
}

#[tokio::test]
async fn failed_undispatched_tools_also_consume_original_allowance() {
    for looping in [false, true] {
        recovery(looping, Boundary::InvalidTool, 1).await;
    }
}

#[tokio::test]
async fn original_model_attempt_leaves_exactly_one_remaining() {
    for looping in [false, true] {
        recovery(looping, Boundary::Model, 2).await;
    }
}
