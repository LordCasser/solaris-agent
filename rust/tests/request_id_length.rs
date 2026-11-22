//! Public requestId boundaries remain independent of Journal record namespaces.

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Decision, Error, GenerationChannel,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, ServerOptions, Session, Submission,
    WorkflowChannel, WorkflowConfiguration, define_generation_channel, define_interactive_channel,
    define_loop_channel, define_workflow_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Gate {
    started: Notify,
    release: Notify,
}

enum Step {
    Result(Value),
    Hold(Arc<Gate>),
}

#[derive(Default)]
struct Script {
    calls: AtomicUsize,
    steps: Mutex<VecDeque<Step>>,
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let step = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model call");
        Ok(Box::pin(futures_util::stream::once(async move {
            match step {
                Step::Result(result) => Ok(result),
                Step::Hold(gate) => {
                    gate.started.notify_one();
                    tokio::time::timeout(WAIT, gate.release.notified())
                        .await
                        .unwrap();
                    Ok(text("original"))
                }
            }
        })))
    }
}

fn text(value: &str) -> Value {
    json!({"type": "result", "text": value, "stop": "stop"})
}

fn end(value: &str) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
        {"id": "provider-call", "name": "end", "arguments": json!({"answer": value}).to_string()}
    ]})
}

fn configuration() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe".into(),
        end: Some(
            json!({"type": "object", "properties": {"answer": {"type": "string"}}, "required": ["answer"]}),
        ),
        ..Default::default()
    }
}

fn finish() -> Advance {
    Arc::new(|_, context| {
        Box::pin(async move {
            context.finish(json!("original"))?;
            Ok(())
        })
    })
}

fn channel(kind: &str, initial_calls: Arc<AtomicUsize>) -> Channel {
    let initial = Arc::new(move |content: &str| {
        initial_calls.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"body": content}))
    });
    match kind {
        "generation" => define_generation_channel(GenerationChannel {
            name: kind.into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Generate".into(),
            ..Default::default()
        })
        .unwrap()
        .into(),
        "interactive" => define_interactive_channel(InteractiveChannel {
            name: kind.into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Chat".into(),
            ..Default::default()
        })
        .unwrap()
        .into(),
        "workflow" => define_workflow_channel(WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: kind.into(),
            version: "1".into(),
            configurations: vec![configuration()],
            progress: None,
            initial,
            advance: finish(),
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
        .unwrap()
        .into(),
        "loop" => define_loop_channel(LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: kind.into(),
            version: "1".into(),
            interval_ms: 60_000,
            configurations: vec![configuration()],
            progress: None,
            initial,
            advance: finish(),
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            read_output: None,
            delegation: None,
        })
        .unwrap()
        .into(),
        _ => unreachable!(),
    }
}

fn server(path: &Path, channel: Channel, script: Arc<Script>, authorize: Authorize) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(), channels: vec![channel], mcp_sources: Vec::new(), registered_tools: vec![],
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]})],
        authorize, resolve_credential: Arc::new(|_, _| Ok("secret".into())), protocol: Some(script),
    }).unwrap()
}

async fn open(owner: &AgentServer, kind: &str, id: &str) -> Arc<Session> {
    tokio::time::timeout(
        WAIT,
        owner.create_session(kind, id, json!({"namespace": "test", "id": "alice"}), None),
    )
    .await
    .unwrap()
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

fn path(directory: &Path, kind: &str, id: &str) -> PathBuf {
    directory.join(kind).join(format!("{id}.jsonl"))
}

fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn records(path: &Path) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for row in rows(path) {
        for change in row["changes"].as_array().unwrap() {
            records.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    records
}

#[tokio::test]
async fn ordinary_submit_accepts_full_public_range_for_all_channel_kinds() {
    for kind in ["generation", "interactive", "workflow", "loop"] {
        for length in [122, 123, 128, 129] {
            let directory = tempfile::tempdir().unwrap();
            let id = Uuid::new_v4().to_string();
            let calls = Arc::new(AtomicUsize::new(0));
            let script = Arc::new(Script::default());
            script
                .steps
                .lock()
                .unwrap()
                .push_back(Step::Result(text("original")));
            let owner = server(
                directory.path(),
                channel(kind, Arc::clone(&calls)),
                script.clone(),
                Arc::new(|_| Decision::Allow),
            );
            let session = open(&owner, kind, &id).await;
            let file = path(directory.path(), kind, &id);
            let before = std::fs::read(&file).unwrap();
            let request_id = "r".repeat(length);
            let attempt = session.submit(&request_id, "original body");
            if length == 129 {
                assert_eq!(
                    attempt.err().unwrap().code,
                    "invalid-request-id",
                    "{kind}/{length}"
                );
                assert_eq!(std::fs::read(&file).unwrap(), before);
                assert_eq!(script.calls.load(Ordering::SeqCst), 0);
                assert_eq!(calls.load(Ordering::SeqCst), 0);
            } else {
                let submission = attempt.unwrap_or_else(|error| panic!("{kind}/{length}: {error}"));
                assert_eq!(
                    settled(&submission).await,
                    json!({"status": "completed", "output": "original"})
                );
                idle(&session).await;
                let stored = records(&file);
                assert_eq!(
                    stored[&format!("input:{request_id}")]["requestId"],
                    request_id
                );
                assert_eq!(
                    stored[&format!("input:{request_id}")]["content"],
                    "original body"
                );
                assert_eq!(
                    script.calls.load(Ordering::SeqCst),
                    usize::from(matches!(kind, "generation" | "interactive"))
                );
                assert_eq!(
                    calls.load(Ordering::SeqCst),
                    usize::from(matches!(kind, "workflow" | "loop"))
                );
            }
            tokio::time::timeout(WAIT, owner.close()).await.unwrap();
        }
    }
}

#[tokio::test]
async fn longest_id_cold_replay_checks_current_read_without_parsing_or_dispatch() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let request_id = "r".repeat(128);
    let initial_calls = Arc::new(AtomicUsize::new(0));
    let mut declaration = channel("workflow", Arc::clone(&initial_calls));
    let Channel::Workflow(ref mut flow) = declaration else {
        unreachable!()
    };
    flow.advance = Arc::new(|_, context| {
        Box::pin(async move {
            let answer = context
                .request("once", "probe", Some("original prompt"))
                .await?;
            context.finish(json!(answer))?;
            Ok(())
        })
    });
    let script = Arc::new(Script::default());
    script
        .steps
        .lock()
        .unwrap()
        .push_back(Step::Result(text("original")));
    let owner = server(
        directory.path(),
        declaration.clone(),
        script.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner, "workflow", &id).await;
    let original = settled(&session.submit(&request_id, "original body").unwrap()).await;
    assert_eq!(
        original,
        json!({"status": "completed", "output": "original"})
    );
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();

    let read = Arc::new(AtomicUsize::new(0));
    let read_calls = Arc::new(AtomicUsize::new(0));
    let authorize: Authorize = {
        let read = Arc::clone(&read);
        let read_calls = Arc::clone(&read_calls);
        Arc::new(move |access| {
            if access["action"] == "read" {
                read_calls.fetch_add(1, Ordering::SeqCst);
                return match read.load(Ordering::SeqCst) {
                    1 => Decision::Deny,
                    2 => Decision::Unknown,
                    _ => Decision::Allow,
                };
            }
            Decision::Allow
        })
    };
    let owner = server(directory.path(), declaration, script.clone(), authorize);
    let session = open(&owner, "workflow", &id).await;
    let file = path(directory.path(), "workflow", &id);
    let before = std::fs::read(&file).unwrap();
    for (decision, code, status) in [(1, "forbidden", 403), (2, "authorization-unavailable", 503)] {
        read.store(decision, Ordering::SeqCst);
        let error = session.submit(&request_id, "").err().unwrap();
        assert_eq!((error.code.as_str(), error.status), (code, status));
        assert_eq!(std::fs::read(&file).unwrap(), before);
    }
    read.store(0, Ordering::SeqCst);
    let replay = session.submit(&request_id, "different retry body").unwrap();
    assert_eq!(settled(&replay).await, original);
    assert!(Arc::ptr_eq(
        &replay,
        &session.submit(&request_id, "").unwrap()
    ));
    assert_eq!(read_calls.load(Ordering::SeqCst), 4);
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    assert_eq!(script.calls.load(Ordering::SeqCst), 1);
    assert_eq!(std::fs::read(&file).unwrap(), before);
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
}

#[tokio::test]
async fn busy_interrupt_accepts_longest_id_with_stop_in_one_batch_and_rejects_129() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let gate = Arc::new(Gate::default());
    let script = Arc::new(Script::default());
    *script.steps.lock().unwrap() =
        VecDeque::from([Step::Hold(gate.clone()), Step::Result(text("replacement"))]);
    let owner = server(
        directory.path(),
        channel("interactive", Arc::new(AtomicUsize::new(0))),
        script.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner, "interactive", &id).await;
    let active = session.submit("active", "original body").unwrap();
    tokio::time::timeout(WAIT, gate.started.notified())
        .await
        .unwrap();
    let file = path(directory.path(), "interactive", &id);
    let before = std::fs::read(&file).unwrap();
    let error = tokio::time::timeout(
        WAIT,
        session.interrupt_and_send(
            &"r".repeat(129),
            "replacement",
            CancelOptions::default(),
            None,
        ),
    )
    .await
    .unwrap()
    .err()
    .unwrap();
    assert_eq!(error.code, "invalid-request-id");
    assert_eq!(std::fs::read(&file).unwrap(), before);
    assert!(!records(&file).contains_key("stop"));
    assert_eq!(script.calls.load(Ordering::SeqCst), 1);

    let request_id = "r".repeat(128);
    let next = tokio::time::timeout(
        WAIT,
        session.interrupt_and_send(&request_id, "replacement", CancelOptions::default(), None),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(settled(&active).await["status"], "cancelled");
    assert_eq!(
        settled(&next).await,
        json!({"status": "completed", "output": "replacement"})
    );
    idle(&session).await;
    let input_key = format!("input:{request_id}");
    let batches = rows(&file);
    let admission = batches
        .iter()
        .find(|row| {
            row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|change| change["id"] == input_key)
        })
        .unwrap();
    assert!(
        admission["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|change| change["id"] == "stop")
    );
    let after = std::fs::read(&file).unwrap();
    let replay = session
        .interrupt_and_send(&request_id, "", CancelOptions::default(), None)
        .await
        .unwrap();
    assert!(Arc::ptr_eq(&next, &replay));
    assert_eq!(std::fs::read(&file).unwrap(), after);
    assert_eq!(script.calls.load(Ordering::SeqCst), 2);
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
}

#[tokio::test]
async fn longest_continuation_id_runs_new_scoped_investigation_and_cold_replays() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let initial_calls = Arc::new(AtomicUsize::new(0));
    let mut declaration = channel("workflow", Arc::clone(&initial_calls));
    let Channel::Workflow(ref mut flow) = declaration else {
        unreachable!()
    };
    flow.advance = Arc::new(|workflow, context| {
        Box::pin(async move {
            if workflow["saved"].as_object().unwrap().is_empty() {
                context.save(json!("checkpoint"))?;
            } else if workflow.get("scope").is_some() {
                context.finish(
                    context
                        .investigate(&"k".repeat(64), "probe", Some("continued"))
                        .await?,
                )?;
            } else {
                context.finish(json!("original"))?;
            }
            Ok(())
        })
    });
    let script = Arc::new(Script::default());
    script
        .steps
        .lock()
        .unwrap()
        .push_back(Step::Result(end("continued")));
    let owner = server(
        directory.path(),
        declaration.clone(),
        script.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner, "workflow", &id).await;
    let original = settled(&session.submit("source", "original body").unwrap()).await;
    idle(&session).await;
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|point| point["kind"] == "workflow-checkpoint")
        .unwrap();
    let receipt = session
        .rewind(
            &"w".repeat(128),
            point["pointId"].as_str().unwrap(),
            points["branch"]["branchId"].as_str().unwrap(),
            points["branch"]["head"].as_str().unwrap(),
        )
        .unwrap();
    let branch = receipt["branch"]["branchId"].as_str().unwrap();
    let file = path(directory.path(), "workflow", &id);
    let before = std::fs::read(&file).unwrap();
    assert_eq!(
        session
            .continue_workflow(&"c".repeat(129), branch)
            .err()
            .unwrap()
            .code,
        "invalid-request-id"
    );
    assert_eq!(std::fs::read(&file).unwrap(), before);
    let request_id = "c".repeat(128);
    let continued = session.continue_workflow(&request_id, branch).unwrap();
    let result = settled(&continued).await;
    assert_eq!(
        result,
        json!({"status": "completed", "output": {"answer": "continued"}})
    );
    idle(&session).await;
    let stored = records(&file);
    let scope = stored["workflow"]["scope"].as_str().unwrap();
    assert_eq!(scope.len(), 36);
    assert!(stored.contains_key(&format!(
        "conversation:investigation:{scope}:{}",
        "k".repeat(64)
    )));
    assert_eq!(
        stored[&format!("input:{request_id}")]["continuation"]["requestId"],
        "source"
    );
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
    let owner = server(
        directory.path(),
        declaration,
        script.clone(),
        Arc::new(|_| Decision::Allow),
    );
    let session = open(&owner, "workflow", &id).await;
    let before = std::fs::read(&file).unwrap();
    assert_eq!(
        settled(&session.continue_workflow(&request_id, "bad").unwrap()).await,
        result
    );
    assert_eq!(
        settled(&session.continue_workflow("source", "").unwrap()).await,
        original
    );
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    assert_eq!(script.calls.load(Ordering::SeqCst), 1);
    assert_eq!(std::fs::read(&file).unwrap(), before);
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();
}
