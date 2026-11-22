//! F11 public usage reads: real dispatch, physical branch history and scoped attribution.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Channel, Clock, Decision, Delegation, Error, GenerationChannel,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, ServerOptions, Session, UsageQuery,
    WorkflowChannel, WorkflowConfiguration, WorkflowContext, define_generation_channel,
    define_interactive_channel, define_loop_channel, define_workflow_channel, use_clock,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(5);
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}
struct Step {
    events: Vec<Result<Value, Error>>,
    gate: Option<Arc<Gate>>,
}
fn step(event: Value) -> Step {
    Step {
        events: vec![Ok(event)],
        gate: None,
    }
}
fn measured(mut event: Value, input: u64, output: u64) -> Value {
    event["usage"] = json!({"input":input,"output":output});
    event["finalFields"] = json!(["input", "output"]);
    event
}
fn text() -> Value {
    json!({"type":"result","text":"answer","stop":"stop"})
}
fn tool(name: &str, arguments: Value) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":[
        {"id":"provider-call","name":name,"arguments":arguments.to_string()}]})
}
fn end() -> Value {
    tool("end", json!({"answer":"found"}))
}

struct Script {
    lanes: Mutex<Vec<(&'static str, VecDeque<Step>)>>,
    calls: AtomicUsize,
}
impl Script {
    fn new(lanes: Vec<(&'static str, Vec<Step>)>) -> Arc<Self> {
        Arc::new(Self {
            lanes: Mutex::new(
                lanes
                    .into_iter()
                    .map(|(name, steps)| (name, steps.into()))
                    .collect(),
            ),
            calls: AtomicUsize::new(0),
        })
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let prefix = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap();
        let next = self
            .lanes
            .lock()
            .unwrap()
            .iter_mut()
            .find(|(marker, _)| prefix.contains(*marker))
            .expect("unexpected conversation")
            .1
            .pop_front()
            .expect("unexpected model call");
        Ok(Box::pin(async_stream::stream! {
            if let Some(gate)=next.gate {
                gate.entered.notify_one();
                tokio::time::timeout(WAIT,gate.release.notified()).await.expect("gate timeout");
            }
            for event in next.events { yield event; }
        }))
    }
}
fn configuration(name: &str, marker: &str) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: marker.into(),
        end: Some(
            json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"]}),
        ),
        ..Default::default()
    }
}
fn generation() -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Generation".into(),
        read_output: Some(Arc::new(|text, _| Ok(json!(text)))),
        ..Default::default()
    })
    .unwrap()
    .into()
}
fn chat() -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main".into(),
        ..Default::default()
    })
    .unwrap()
    .into()
}
fn flow(advance: Advance, delegation: bool) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![configuration("probe", "Root")],
        progress: None,
        initial: Arc::new(|content| Ok(json!(content))),
        advance,
        read_output: None,
        delegation: delegation.then(|| Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![configuration("worker", "Child")],
        }),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}
fn investigations() -> Advance {
    Arc::new(|state, ctx: WorkflowContext| {
        Box::pin(async move {
            if state["saved"]
                .as_object()
                .is_some_and(|saved| !saved.is_empty())
            {
                return ctx.finish(json!({"ok":true}));
            }
            let found = ctx.investigate("scan", "probe", Some("find it")).await?;
            ctx.save(json!({"scan":found}))
        })
    })
}
fn server(path: &Path, channel: Channel, script: &Arc<Script>) -> AgentServer {
    AgentServer::create(ServerOptions { data_dir:path.into(),channels:vec![channel],mcp_sources: Vec::new(), registered_tools:vec![],
        providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]})],
        authorize:Arc::new(|_|Decision::Allow),resolve_credential:Arc::new(|_,_|Ok("secret".into())),protocol:Some(Arc::clone(script) as Arc<dyn Protocol>) }).unwrap()
}
async fn open(server: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    server
        .create_session(channel, id, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap()
}
async fn completed(session: &Arc<Session>, id: &str) {
    let submission = session.submit(id, "go").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
}
fn query<'a>(request: &'a str, investigation: Option<&'a str>) -> UsageQuery<'a> {
    UsageQuery {
        request_id: Some(request),
        investigation_ref: investigation,
    }
}
fn journal(path: &Path, channel: &str, session: &Session) -> Vec<u8> {
    std::fs::read(
        path.join(channel)
            .join(format!("{}.jsonl", session.session_id())),
    )
    .unwrap()
}
fn records(path: &Path, channel: &str, session: &Session) -> BTreeMap<String, Value> {
    std::str::from_utf8(&journal(path, channel, session))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
        .map(|change| {
            (
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            )
        })
        .collect()
}
fn scope_error(session: &Session, query: UsageQuery<'_>, code: &str, status: u16) {
    let error = session.usage(query).unwrap_err();
    assert_eq!((error.code.as_str(), error.status), (code, status));
}

#[tokio::test]
async fn generation_reports_empty_unknown_final_zero_and_failure_observations() {
    let _serial = SERIAL.lock().await;
    for (events, expected_status, input, total) in [
        (vec![Ok(text())], "completed", Value::Null, Value::Null),
        (
            vec![Ok(measured(text(), 0, 0))],
            "completed",
            json!(0),
            json!(0),
        ),
        (
            vec![Ok(measured(text(), 12, 3))],
            "completed",
            json!(12),
            json!(15),
        ),
        (
            vec![
                Ok(json!({"type":"usage","usage":{"input":7},"finalFields":["input"]})),
                Err(Error::model("transport", true)),
            ],
            "failed",
            json!(7),
            Value::Null,
        ),
    ] {
        let directory = tempfile::tempdir().unwrap();
        let script = Script::new(vec![("", vec![Step { events, gate: None }])]);
        let owner = server(directory.path(), generation(), &script);
        let id = uuid::Uuid::new_v4().to_string();
        let session = open(&owner, "gen", &id).await;
        let empty = session.usage(UsageQuery::default()).unwrap();
        assert_eq!(empty["totals"]["attempts"], 0);
        assert_eq!(empty["totals"]["tokens"]["total"], 0);
        let input_handle = session.submit("r1", "go").unwrap();
        assert_eq!(
            tokio::time::timeout(WAIT, input_handle.wait())
                .await
                .unwrap()["status"],
            expected_status
        );
        let before = journal(directory.path(), "gen", &session);
        let usage = session.usage(query("r1", None)).unwrap();
        assert_eq!(usage["totals"]["attempts"], 1);
        assert_eq!(usage["totals"]["tokens"]["input"]["observed"], input);
        assert_eq!(
            usage["totals"]["tokens"]["input"]["finalAttempts"],
            if input.is_null() { 0 } else { 1 }
        );
        assert_eq!(usage["totals"]["tokens"]["total"], total);
        assert_eq!(usage["byModel"][0]["model"], "prov/text");
        assert_eq!(usage["byOrigin"][0]["origin"], "generation");
        assert_eq!(usage["byPurpose"][0]["purpose"], "answer");
        scope_error(&session, query("", None), "invalid-usage-scope", 400);
        scope_error(
            &session,
            UsageQuery {
                request_id: None,
                investigation_ref: Some("scan"),
            },
            "invalid-usage-scope",
            400,
        );
        scope_error(&session, query("r1", Some("")), "invalid-usage-scope", 400);
        scope_error(
            &session,
            query("missing", None),
            "usage-scope-not-found",
            404,
        );
        assert_eq!(journal(directory.path(), "gen", &session), before);
        assert_eq!(script.calls.load(Ordering::SeqCst), 1);
        owner.close().await;
        // Public cold-open and usage must not recover or issue another dispatch.
        let cold = server(directory.path(), generation(), &script);
        let reopened = open(&cold, "gen", &id).await;
        assert_eq!(reopened.usage(query("r1", None)).unwrap(), usage);
        assert_eq!(script.calls.load(Ordering::SeqCst), 1);
        assert_eq!(journal(directory.path(), "gen", &reopened), before);
        cold.close().await;
    }
}

#[tokio::test]
async fn queued_steer_is_empty_then_shares_the_original_turn_usage() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let gate = Arc::new(Gate::default());
    let script = Script::new(vec![(
        "",
        vec![
            Step {
                gate: Some(Arc::clone(&gate)),
                events: vec![Ok(measured(text(), 4, 1))],
            },
            step(measured(text(), 6, 2)),
        ],
    )]);
    let owner = server(directory.path(), chat(), &script);
    let session = open(&owner, "chat", &uuid::Uuid::new_v4().to_string()).await;
    let original = session.submit("owner", "question").unwrap();
    tokio::time::timeout(WAIT, gate.entered.notified())
        .await
        .unwrap();
    let steer = session.steer("steer", "new instruction").unwrap();
    assert_eq!(
        session.usage(query("steer", None)).unwrap()["totals"]["attempts"],
        0
    );
    gate.release.notify_one();
    for submission in [original, steer] {
        assert_eq!(
            tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
            "completed"
        );
    }
    let first = session.usage(query("owner", None)).unwrap();
    let second = session.usage(query("steer", None)).unwrap();
    assert_eq!(first["totals"], second["totals"]);
    assert_eq!(first["totals"]["attempts"], 2);
    assert_eq!(first["totals"]["tokens"]["total"], 13);
    assert_eq!(
        session.usage(UsageQuery::default()).unwrap()["totals"],
        first["totals"]
    );
    scope_error(
        &session,
        query("owner", Some("conversation:main")),
        "usage-scope-not-found",
        404,
    );
    owner.close().await;
}

#[tokio::test]
async fn interactive_child_usage_stays_with_the_original_input_after_a_later_turn() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![
        (
            "Main",
            vec![
                step(measured(
                    tool(
                        "conversation_create",
                        json!({"key":"child","target":"worker","material":"find"}),
                    ),
                    2,
                    1,
                )),
                step(measured(
                    tool("conversation_observe", json!({"wait":true})),
                    2,
                    1,
                )),
                step(measured(text(), 2, 1)),
                step(measured(text(), 8, 1)),
            ],
        ),
        ("Child", vec![step(measured(end(), 5, 1))]),
    ]);
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main".into(),
        delegation: Some(Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![configuration("worker", "Child")],
        }),
        ..Default::default()
    })
    .unwrap()
    .into();
    let owner = server(directory.path(), channel, &script);
    let session = open(&owner, "chat", &uuid::Uuid::new_v4().to_string()).await;
    completed(&session, "r1").await;
    let original = session.usage(query("r1", None)).unwrap();
    assert_eq!(original["totals"]["attempts"], 4);
    assert_eq!(original["totals"]["tokens"]["total"], 15);
    assert_eq!(original["byOrigin"].as_array().unwrap().len(), 2);
    completed(&session, "r2").await;
    assert_eq!(
        session.usage(query("r1", None)).unwrap()["totals"],
        original["totals"]
    );
    assert_eq!(
        session.usage(query("r2", None)).unwrap()["totals"]["tokens"]["total"],
        9
    );
    assert_eq!(
        session.usage(UsageQuery::default()).unwrap()["totals"]["tokens"]["total"],
        24
    );
    owner.close().await;
}

#[tokio::test]
async fn workflow_root_scope_includes_the_real_supervised_child_and_rejects_aliases() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![
        (
            "Root",
            vec![
                step(measured(
                    tool(
                        "conversation_create",
                        json!({"key":"child","target":"worker","material":"find"}),
                    ),
                    2,
                    1,
                )),
                step(measured(
                    tool("conversation_observe", json!({"wait":true})),
                    2,
                    1,
                )),
                step(measured(end(), 2, 1)),
            ],
        ),
        ("Child", vec![step(measured(end(), 5, 1))]),
    ]);
    let owner = server(directory.path(), flow(investigations(), true), &script);
    let session = open(&owner, "flow", &uuid::Uuid::new_v4().to_string()).await;
    completed(&session, "r1").await;
    // investigate currently returns only its candidate. Identify its actual
    // persisted root here; public delivery of that reference remains a parent
    // integration item, separate from the usage entry's scope behavior.
    let records = records(directory.path(), "flow", &session);
    let root = records
        .keys()
        .find(|key| key.starts_with("conversation:investigation:"))
        .unwrap();
    let child = records
        .keys()
        .find(|key| key.starts_with("conversation:child:"))
        .unwrap();
    let usage = session.usage(query("r1", Some(root))).unwrap();
    assert_eq!(usage["scope"]["investigationRef"], *root);
    assert_eq!(usage["totals"]["attempts"], 4);
    assert_eq!(usage["totals"]["tokens"]["total"], 15);
    assert_eq!(
        usage["totals"],
        session.usage(query("r1", None)).unwrap()["totals"]
    );
    assert_eq!(
        usage["totals"],
        session.usage(UsageQuery::default()).unwrap()["totals"]
    );
    for alias in [
        "scan",
        child.as_str(),
        records[root]["conversationId"].as_str().unwrap(),
    ] {
        scope_error(
            &session,
            query("r1", Some(alias)),
            "usage-scope-not-found",
            404,
        );
    }
    owner.close().await;
}

#[tokio::test]
async fn recovered_root_usage_keeps_old_child_and_old_turn_consumption() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let interrupted = Arc::new(Gate::default());
    let first = Script::new(vec![
        (
            "Root",
            vec![
                step(measured(
                    tool(
                        "conversation_create",
                        json!({"key":"child","target":"worker","material":"find"}),
                    ),
                    2,
                    1,
                )),
                step(measured(
                    tool("conversation_observe", json!({"wait":true})),
                    2,
                    1,
                )),
                Step {
                    gate: Some(Arc::clone(&interrupted)),
                    events: vec![Ok(end())],
                },
            ],
        ),
        ("Child", vec![step(measured(end(), 5, 1))]),
    ]);
    let declaration = flow(investigations(), true);
    let owner = server(directory.path(), declaration.clone(), &first);
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, "flow", &id).await;
    session.submit("r1", "go").unwrap();
    tokio::time::timeout(WAIT, interrupted.entered.notified())
        .await
        .unwrap();
    let before = records(directory.path(), "flow", &session);
    let root = before
        .keys()
        .find(|key| key.starts_with("conversation:investigation:"))
        .unwrap()
        .clone();
    let child = before
        .keys()
        .find(|key| key.starts_with("conversation:child:"))
        .unwrap()
        .clone();
    let old_identity = before[&root]["conversationId"].clone();
    let old_turn = before[&root]["turnId"].clone();
    tokio::time::timeout(WAIT, owner.close()).await.unwrap();

    let resumed = Script::new(vec![("Root", vec![step(measured(end(), 7, 1))])]);
    let cold = server(directory.path(), declaration, &resumed);
    let session = open(&cold, "flow", &id).await;
    let bytes = journal(directory.path(), "flow", &session);
    let pending = session.usage(query("r1", Some(&root))).unwrap();
    assert_eq!(pending["totals"]["attempts"], 4);
    assert_eq!(pending["totals"]["tokens"]["input"]["observed"], 9);
    assert_eq!(resumed.calls.load(Ordering::SeqCst), 0);
    assert_eq!(journal(directory.path(), "flow", &session), bytes);
    let submission = session.submit("r1", "ignored").unwrap();
    assert!(session.recover().unwrap());
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    let after = records(directory.path(), "flow", &session);
    assert_ne!(after[&root]["conversationId"], old_identity);
    assert_ne!(after[&root]["turnId"], old_turn);
    assert_eq!(after[&child]["parent"]["conversationKey"], root);
    assert_eq!(after[&child]["parent"]["conversationId"], old_identity);
    let usage = session.usage(query("r1", Some(&root))).unwrap();
    assert_eq!(usage["totals"]["attempts"], 5);
    assert_eq!(usage["totals"]["tokens"]["input"]["observed"], 16);
    assert_eq!(usage["totals"]["tokens"]["output"]["observed"], 4);
    assert_eq!(
        usage["totals"],
        session.usage(UsageQuery::default()).unwrap()["totals"]
    );
    assert_eq!(
        usage["totals"],
        session.usage(query("r1", None)).unwrap()["totals"]
    );
    assert_eq!(resumed.calls.load(Ordering::SeqCst), 1);
    cold.close().await;
}

#[tokio::test]
async fn rewind_never_subtracts_the_old_physical_branch_consumption() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Script::new(vec![(
        "",
        vec![
            step(measured(text(), 3, 1)),
            step(measured(text(), 7, 2)),
            step(measured(text(), 11, 3)),
        ],
    )]);
    let owner = server(directory.path(), chat(), &script);
    let session = open(&owner, "chat", &uuid::Uuid::new_v4().to_string()).await;
    completed(&session, "r1").await;
    let points = session.safe_points(None, None, Some(200)).unwrap();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap();
    completed(&session, "r2").await;
    let before = session.usage(UsageQuery::default()).unwrap();
    let current = records(directory.path(), "chat", &session)["current"].clone();
    session
        .rewind(
            "rewind",
            point,
            current["branchId"].as_str().unwrap(),
            current["head"].as_str().unwrap(),
        )
        .unwrap();
    assert_eq!(
        session.usage(UsageQuery::default()).unwrap()["totals"],
        before["totals"]
    );
    completed(&session, "r3").await;
    let after = session.usage(UsageQuery::default()).unwrap();
    assert_eq!(after["totals"]["attempts"], 3);
    assert_eq!(after["totals"]["tokens"]["total"], 27);
    assert_eq!(
        session.usage(query("r2", None)).unwrap()["totals"]["tokens"]["total"],
        9
    );
    owner.close().await;
}

#[tokio::test]
async fn loop_rounds_with_the_same_local_investigation_name_remain_separate() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let now = Arc::new(AtomicI64::new(1_767_261_600_000));
    type Wake = Box<dyn FnOnce() + Send>;
    let wakes = Arc::new(Mutex::new(Vec::<Wake>::new()));
    let timer_now = Arc::clone(&now);
    let timers = Arc::clone(&wakes);
    use_clock(Arc::new(Clock::new(
        move || timer_now.load(Ordering::SeqCst),
        move |_, wake| {
            timers.lock().unwrap().push(wake);
            Box::new(|| {})
        },
    )));
    struct RestoreClock;
    impl Drop for RestoreClock {
        fn drop(&mut self) {
            use_clock(Arc::new(Clock::system()));
        }
    }
    let _restore = RestoreClock;
    let script = Script::new(vec![(
        "",
        vec![step(measured(end(), 2, 1)), step(measured(end(), 5, 1))],
    )]);
    let channel = define_loop_channel(LoopChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "tick".into(),
        version: "1".into(),
        interval_ms: 60_000,
        configurations: vec![configuration("probe", "Root")],
        progress: None,
        initial: Arc::new(|content| Ok(json!(content))),
        advance: investigations(),
        read_output: None,
        timeout_ms: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        delegation: None,
    })
    .unwrap()
    .into();
    let owner = server(directory.path(), channel, &script);
    let session = open(&owner, "tick", &uuid::Uuid::new_v4().to_string()).await;
    completed(&session, "r1").await;
    let first_records = records(directory.path(), "tick", &session);
    let first = first_records
        .keys()
        .find(|key| key.starts_with("conversation:investigation:"))
        .unwrap()
        .clone();
    now.fetch_add(60_000, Ordering::SeqCst);
    let wake = wakes
        .lock()
        .unwrap()
        .pop()
        .expect("loop timer must be armed");
    wake();
    let next_id = format!("loop-{}", now.load(Ordering::SeqCst));
    // Timer wake admits the round synchronously; the original id returns its
    // existing public Submission rather than admitting the reserved prefix.
    let second = session.submit(&next_id, "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, second.wait()).await.unwrap()["status"],
        "completed"
    );
    let all = records(directory.path(), "tick", &session);
    let next = all
        .keys()
        .find(|key| key.starts_with("conversation:investigation:") && *key != &first)
        .unwrap();
    assert_eq!(
        session.usage(query("r1", Some(&first))).unwrap()["totals"]["tokens"]["total"],
        3
    );
    assert_eq!(
        session.usage(query(&next_id, Some(next))).unwrap()["totals"]["tokens"]["total"],
        6
    );
    assert_eq!(
        session.usage(UsageQuery::default()).unwrap()["totals"]["tokens"]["total"],
        9
    );
    scope_error(
        &session,
        query("r1", Some(next)),
        "usage-scope-not-found",
        404,
    );
    scope_error(
        &session,
        query(&next_id, Some("scan")),
        "usage-scope-not-found",
        404,
    );
    owner.close().await;
}
