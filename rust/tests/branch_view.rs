//! S3 branch-aware session view through the public Session API.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, CancelOptions, Channel, Decision, Error, GenerationChannel, Initial,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, ServerOptions, Session,
    WorkflowChannel, WorkflowConfiguration, define_generation_channel, define_interactive_channel,
    define_loop_channel, define_workflow_channel,
};
use tokio::sync::{Notify, watch};

const WAIT: Duration = Duration::from_secs(5);

enum Step {
    Result(Value),
    Hold(Arc<Gate>),
}

struct Gate {
    started: Notify,
    released: watch::Sender<bool>,
}

impl Gate {
    fn new() -> Arc<Self> {
        let (released, _) = watch::channel(false);
        Arc::new(Self {
            started: Notify::new(),
            released,
        })
    }

    async fn wait_started(&self) {
        tokio::time::timeout(WAIT, self.started.notified())
            .await
            .unwrap();
    }

    fn open(&self) {
        self.released.send(true).unwrap();
    }

    async fn hold(&self) {
        self.started.notify_one();
        let mut released = self.released.subscribe();
        while !*released.borrow() {
            released.changed().await.unwrap();
        }
    }
}

struct Script {
    calls: AtomicUsize,
    responses: Mutex<VecDeque<Step>>,
}

impl Script {
    fn new(responses: Vec<Step>) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            responses: Mutex::new(responses.into()),
        })
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self
            .responses
            .lock()
            .unwrap()
            .pop_front()
            .expect("script exhausted")
        {
            Step::Result(response) => {
                Ok(Box::pin(futures_util::stream::once(
                    async move { Ok(response) },
                )))
            }
            Step::Hold(gate) => Ok(Box::pin(futures_util::stream::once(async move {
                gate.hold().await;
                Ok(response("B model result"))
            }))),
        }
    }
}

fn response(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

fn channel() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn generation_channel() -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Generate".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}

fn idle_advance() -> Advance {
    Arc::new(|_workflow, _context| Box::pin(async { Ok(()) }))
}

fn loop_channel() -> Channel {
    define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 3_600_000,
        configurations: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Probe".into(),
            ..Default::default()
        }],
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        progress: None,
        initial: Arc::new(|content| Ok(json!({"body": content}))),
        advance: idle_advance(),
        read_output: None,
        delegation: None,
    })
    .unwrap()
    .into()
}

fn workflow_channel(initial_calls: Arc<AtomicUsize>, advance: Advance) -> Channel {
    let initial: Initial = Arc::new(move |content| {
        initial_calls.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"body": content}))
    });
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
            instructions: "Probe".into(),
            ..Default::default()
        }],
        progress: None,
        initial,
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

fn server(path: &Path, channels: Vec<Channel>, protocol: Arc<Script>) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.to_path_buf(),
        channels,
        mcp_sources: Vec::new(), registered_tools: vec![],
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"}, "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}]})],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(protocol),
    })
    .unwrap()
}

async fn open(owner: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    owner
        .create_session(
            channel,
            id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap()
}

async fn settled(submission: &solaris_agent::Submission) -> Value {
    tokio::time::timeout(WAIT, submission.wait()).await.unwrap()
}

fn bytes(path: &Path, channel: &str, id: &str) -> Vec<u8> {
    std::fs::read(path.join(channel).join(format!("{id}.jsonl"))).unwrap()
}

fn records(path: &Path, channel: &str, id: &str) -> BTreeMap<String, Value> {
    let mut records = BTreeMap::new();
    for row in String::from_utf8(bytes(path, channel, id))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
    {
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
async fn interactive_view_tracks_only_the_current_branch_and_business_activity() {
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let gate = Gate::new();
    let script = Script::new(vec![
        Step::Result(response("A result")),
        Step::Hold(Arc::clone(&gate)),
    ]);
    let owner = server(directory.path(), vec![channel()], Arc::clone(&script));
    let session = open(&owner, "chat", &id).await;

    let original = session.submit("a1", "A question").unwrap();
    let original_result = settled(&original).await;
    assert_eq!(
        original_result,
        json!({"status": "completed", "output": "A result"})
    );
    assert_eq!(session.view().unwrap()["status"], "completed");

    let points = session.safe_points(None, None, None).unwrap();
    let branch_a = points["branch"]["branchId"].as_str().unwrap().to_owned();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap();
    let head = points["branch"]["head"].as_str().unwrap();
    let receipt = session.rewind("rewind-b", point, &branch_a, head).unwrap();
    let branch_b = receipt["branch"]["branchId"].as_str().unwrap();

    let before_view = bytes(directory.path(), "chat", &id);
    let view = session.view().unwrap();
    assert_eq!(view["status"], "open");
    assert_eq!(view["active"], false);
    assert_eq!(view["branch"], json!({"branchId": branch_b, "head": head}));
    assert_eq!(bytes(directory.path(), "chat", &id), before_view);
    assert_eq!(
        records(directory.path(), "chat", &id)["current"],
        json!({"branchId": branch_b, "head": head})
    );
    assert_eq!(settled(&original).await, original_result);

    let b = session
        .submit_on_branch("b1", "B question", branch_b)
        .unwrap();
    gate.wait_started().await;
    let before_active_view = bytes(directory.path(), "chat", &id);
    let active = session.view().unwrap();
    assert_eq!(active["status"], "running");
    assert_eq!(active["active"], true);
    assert_eq!(active["branch"]["branchId"], branch_b);
    assert_eq!(
        active["branch"]["head"],
        records(directory.path(), "chat", &id)["current"]["head"]
    );
    assert_eq!(bytes(directory.path(), "chat", &id), before_active_view);

    session.cancel(CancelOptions::default()).await.unwrap();
    let stopped = session.view().unwrap();
    assert_eq!(stopped["status"], "cancelled");
    assert_eq!(stopped["active"], false);
    assert_eq!(settled(&b).await, json!({"status": "cancelled"}));
    assert_eq!(settled(&original).await, original_result);

    owner.close().await;
}

#[tokio::test]
async fn workflow_view_stays_empty_after_cold_reopen_then_tracks_continuation() {
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let gate = Gate::new();
    let script = Script::new(vec![Step::Hold(Arc::clone(&gate))]);
    let initial_calls = Arc::new(AtomicUsize::new(0));
    let advance: Advance = Arc::new(|workflow, context| {
        Box::pin(async move {
            if workflow.get("scope").is_some() {
                let answer = context.request("b-request", "probe", None).await?;
                context.finish(json!({"answer": answer}))?;
            } else if workflow["saved"].as_object().unwrap().is_empty() {
                context.save(json!({"checkpoint": 1}))?;
            } else {
                context.finish(json!({"saved": workflow["saved"]}))?;
            }
            Ok(())
        })
    });
    let workflow = workflow_channel(Arc::clone(&initial_calls), Arc::clone(&advance));
    let owner = server(
        directory.path(),
        vec![workflow.clone(), generation_channel()],
        Arc::clone(&script),
    );
    let session = open(&owner, "flow", &id).await;
    let generation_id = uuid::Uuid::new_v4().to_string();
    let generation = open(&owner, "gen", &generation_id).await;
    let generation_view = generation.view().unwrap();
    assert_eq!(generation_view["kind"], "generation");
    assert_eq!(generation_view["status"], "open");
    assert_eq!(
        generation_view
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        // close-contract-gaps C 起,创建即绑定的 session 恒附 implementation 三元组。
        // capabilities.rewind 对每种 kind 都在,generation 为 false。
        [
            "capabilities",
            "channel",
            "createdAt",
            "implementation",
            "kind",
            "sessionId",
            "status",
        ]
    );
    let initial_view = session.view().unwrap();
    assert_eq!(initial_view["status"], "open");
    assert_eq!(initial_view["active"], false);
    assert_eq!(
        initial_view["branch"],
        records(directory.path(), "flow", &id)["current"]
    );

    let original = session.submit("a1", "A input").unwrap();
    let original_result = settled(&original).await;
    assert_eq!(original_result["status"], "completed");
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    let points = session.safe_points(None, None, None).unwrap();
    let branch_a = points["branch"]["branchId"].as_str().unwrap();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap();
    let head = points["branch"]["head"].as_str().unwrap();
    let receipt = session.rewind("rewind-b", point, branch_a, head).unwrap();
    let branch_b = receipt["branch"]["branchId"].as_str().unwrap().to_owned();
    let branch_b_head = receipt["branch"]["head"].as_str().unwrap().to_owned();
    owner.close().await;

    let reopened_owner = server(directory.path(), vec![workflow], Arc::clone(&script));
    let reopened = open(&reopened_owner, "flow", &id).await;
    let before_recovery = bytes(directory.path(), "flow", &id);
    assert!(!reopened.recover().unwrap());
    let empty = reopened.view().unwrap();
    assert_eq!(empty["status"], "open");
    assert_eq!(empty["active"], false);
    assert_eq!(empty["branch"]["branchId"], branch_b);
    assert_eq!(empty["branch"]["head"], branch_b_head);
    assert_eq!(bytes(directory.path(), "flow", &id), before_recovery);
    assert_eq!(script.calls.load(Ordering::SeqCst), 0);

    let continued = reopened.continue_workflow("b1", &branch_b).unwrap();
    gate.wait_started().await;
    let before_active_view = bytes(directory.path(), "flow", &id);
    let active = reopened.view().unwrap();
    assert_eq!(active["status"], "accepted");
    assert_eq!(active["active"], true);
    assert_eq!(active["branch"]["branchId"], branch_b);
    assert_eq!(
        active["branch"]["head"],
        records(directory.path(), "flow", &id)["current"]["head"]
    );
    assert_eq!(bytes(directory.path(), "flow", &id), before_active_view);
    assert_eq!(script.calls.load(Ordering::SeqCst), 1);

    gate.open();
    let terminal = settled(&continued).await;
    assert_eq!(
        terminal,
        json!({"status": "completed", "output": {"answer": "B model result"}})
    );
    let completed = reopened.view().unwrap();
    assert_eq!(completed["status"], "completed");
    assert_eq!(completed["active"], false);
    assert_eq!(completed["branch"]["branchId"], branch_b);
    assert_eq!(
        completed["branch"]["head"],
        records(directory.path(), "flow", &id)["current"]["head"]
    );
    assert_eq!(initial_calls.load(Ordering::SeqCst), 1);
    assert_eq!(settled(&original).await, original_result);

    reopened_owner.close().await;
}

/// `capabilities.rewind` 只由 kind 决定:尚未分叉的空 session 也声明同一布尔值。
#[tokio::test]
async fn view_declares_rewind_by_kind_before_any_branch_exists() {
    let directory = tempfile::tempdir().unwrap();
    let owner = server(
        directory.path(),
        vec![
            channel(),
            generation_channel(),
            workflow_channel(Arc::new(AtomicUsize::new(0)), idle_advance()),
            loop_channel(),
        ],
        Script::new(vec![]),
    );
    let cases = [
        ("chat", "interactive", true),
        ("flow", "workflow", true),
        ("gen", "generation", false),
        ("tick", "loop", false),
    ];
    for (name, kind, rewind) in cases {
        let session = open(&owner, name, &uuid::Uuid::new_v4().to_string()).await;
        let view = session.view().unwrap();
        assert_eq!(view["kind"], kind, "{name}");
        let capabilities = view
            .get("capabilities")
            .unwrap_or_else(|| panic!("{name}: capabilities missing"));
        assert_eq!(
            capabilities
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["interruptInTurn", "manualCompact", "rewind"],
            "{name}: capabilities keys"
        );
        assert_eq!(capabilities["rewind"].as_bool(), Some(rewind), "{name}");
        assert_eq!(
            capabilities["manualCompact"].as_bool(),
            Some(kind == "interactive"),
            "{name}"
        );
        assert_eq!(
            capabilities["interruptInTurn"].as_bool(),
            Some(kind == "interactive"),
            "{name}"
        );
    }
    owner.close().await;
}
