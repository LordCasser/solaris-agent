//! Public fixed input pages: real admissions, explicit reader-only corruption fixtures.
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Clock, Decision, Error, InputQuery,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay, ServerOptions, Session,
    ToolDefinition, WorkflowChannel, WorkflowConfiguration, define_interactive_channel,
    define_loop_channel, define_tool, define_workflow_channel, use_clock,
};
use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
const WAIT: Duration = Duration::from_secs(10);
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
type Action = Box<dyn FnOnce() + Send>;
#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}
#[derive(Default)]
struct Script {
    steps: Mutex<VecDeque<(Value, Option<Arc<Gate>>)>>,
    calls: AtomicUsize,
}
impl Script {
    fn push(&self, value: Value) {
        self.steps.lock().unwrap().push_back((value, None));
    }
    fn held(&self, value: Value) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        self.steps
            .lock()
            .unwrap()
            .push_back((value, Some(gate.clone())));
        gate
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let (value, gate) = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model");
        Ok(Box::pin(async_stream::stream! {
            if let Some(gate)=gate{gate.entered.notify_one();tokio::time::timeout(WAIT,gate.release.notified()).await.unwrap();}yield Ok(value);
        }))
    }
}
#[derive(Default)]
struct Policy {
    mode: AtomicU8,
    reads: Mutex<Vec<Value>>,
    action: Mutex<Option<Action>>,
    denied: Mutex<Option<String>>,
    producer_reads: AtomicUsize,
    executions: AtomicUsize,
    credentials: AtomicUsize,
}
impl Policy {
    fn auth(self: &Arc<Self>) -> Authorize {
        let policy = self.clone();
        Arc::new(move |access| {
            if access["action"] != "read" {
                return Decision::Allow;
            }
            policy.reads.lock().unwrap().push(access.clone());
            let action = policy.action.lock().unwrap().take();
            if let Some(action) = action {
                action();
            }
            match policy.mode.load(Ordering::SeqCst) {
                1 => return Decision::Deny,
                2 => return Decision::Unknown,
                5 if access.get("tool").is_none() && access["sources"] != json!([]) => {
                    return Decision::Deny;
                }
                _ => {}
            }
            if access["tool"]["name"] == "fetch" {
                let n = policy.producer_reads.fetch_add(1, Ordering::SeqCst);
                match policy.mode.load(Ordering::SeqCst) {
                    3 => return Decision::Deny,
                    4 => return Decision::Unknown,
                    6 if n > 0 => return Decision::Deny,
                    _ => {}
                }
                if policy
                    .denied
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(|resource| {
                        access["tool"]["arguments"]["resource"] == resource.as_str()
                    })
                {
                    return Decision::Deny;
                }
            }
            Decision::Allow
        })
    }
    fn clear(&self) {
        self.reads.lock().unwrap().clear();
        self.producer_reads.store(0, Ordering::SeqCst);
    }
}
fn answer() -> Value {
    json!({"type":"result","text":"answer","stop":"stop"})
}
fn tool(name: &str, args: Value) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"p0","name":name,"arguments":args.to_string()}]})
}
fn chat(executable: bool) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "birth-v1".into(),
        model: "prov/text".into(),
        instructions: "Chat".into(),
        tools: executable.then(|| vec!["fetch".into()]),
        ..Default::default()
    })
    .unwrap()
    .into()
}
fn config() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Probe".into(),
        tools: Some(vec!["fetch".into()]),
        end: Some(json!({"type":"object"})),
        ..Default::default()
    }
}
fn flow(advance: Advance) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "birth-v1".into(),
        configurations: vec![config()],
        initial: Arc::new(|_| Ok(json!({}))),
        progress: None,
        advance,
        read_output: None,
        delegation: None,
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}
fn server(
    dir: &Path,
    channel: Channel,
    script: &Arc<Script>,
    policy: &Arc<Policy>,
    executable: bool,
) -> AgentServer {
    let tracked = policy.clone();
    let credentials = policy.clone();
    let fetch = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Read".into(),
        parameters: json!({"type":"object"}),
        parse: Some(Arc::new(|args| Ok(args.clone()))),
        execute: Arc::new(move |_| {
            tracked.executions.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(json!(false)) })
        }),
        to_model: None,
        sources: vec!["original-source".into()],
        replay: Replay::Safe,
    })
    .unwrap();
    AgentServer::create(ServerOptions{data_dir:dir.into(),channels:vec![channel],mcp_sources: Vec::new(), registered_tools:if executable{vec![fetch]}else{vec![]},providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":1000000,"maxOutputTokens":512}]})],authorize:policy.auth(),resolve_credential:Arc::new(move|_,_|{credentials.credentials.fetch_add(1,Ordering::SeqCst);Ok("key".into())}),protocol:Some(script.clone())}).unwrap()
}
async fn open(owner: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    owner
        .create_session(channel, id, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap()
}
async fn done(session: &Arc<Session>, id: &str) {
    let submission = session.submit(id, "private").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
}
async fn entered(gate: &Gate) {
    tokio::time::timeout(WAIT, gate.entered.notified())
        .await
        .unwrap();
}
fn page(session: &Session, cursor: Option<&str>, limit: Option<u64>) -> Value {
    session.list_inputs(InputQuery { cursor, limit }).unwrap()
}
fn ids(page: &Value) -> Vec<String> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["requestId"].as_str().unwrap().into())
        .collect()
}
fn error(session: &Session, query: InputQuery<'_>, code: &str, status: u16) {
    let error = session.list_inputs(query).unwrap_err();
    assert_eq!((error.code.as_str(), error.status), (code, status));
}
fn path(dir: &Path, kind: &str, id: &str) -> std::path::PathBuf {
    dir.join(kind).join(format!("{id}.jsonl"))
}
fn bytes(dir: &Path, kind: &str, id: &str) -> Vec<u8> {
    std::fs::read(path(dir, kind, id)).unwrap()
}
fn rows(dir: &Path, kind: &str, id: &str) -> Vec<Value> {
    std::str::from_utf8(&bytes(dir, kind, id))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}
fn save(dir: &Path, kind: &str, id: &str, rows: Vec<Value>) {
    std::fs::write(
        path(dir, kind, id),
        rows.into_iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
}
fn mutate(dir: &Path, kind: &str, id: &str, key: &str, mut edit: impl FnMut(&mut Value)) {
    let mut data = rows(dir, kind, id);
    for row in &mut data {
        for change in row["changes"].as_array_mut().unwrap() {
            if change["id"] == key {
                edit(&mut change["value"]);
            }
        }
    }
    save(dir, kind, id, data);
}
fn rewind(session: &Session, operation: &str, point: &str) -> String {
    let points = session.safe_points(None, None, Some(200)).unwrap();
    session
        .rewind(
            operation,
            point,
            points["branch"]["branchId"].as_str().unwrap(),
            points["branch"]["head"].as_str().unwrap(),
        )
        .unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .into()
}
fn encode(value: &Value) -> String {
    serde_json::to_vec(value)
        .unwrap()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
fn decode(token: &str) -> Value {
    let bytes = (0..token.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&token[i..i + 2], 16).unwrap())
        .collect::<Vec<_>>();
    serde_json::from_slice(&bytes).unwrap()
}
fn probe(script: &Script, resource: &str) {
    script.push(tool("fetch", json!({"resource":resource})));
    script.push(tool("end", json!({"ok":true})));
}

#[tokio::test]
async fn same_batch_fixture_keeps_change_order_and_metadata_does_not_require_sources() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(dir.path(), chat(false), &script, &policy, false);
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, "chat", &id).await;
    let held = script.held(answer());
    session.submit("driver", "private").unwrap();
    entered(&held).await;
    session.submit("z", "z").unwrap();
    session.submit("a", "a").unwrap();
    owner.close().await;
    // Reader-only fixture: move the two queued admissions into one physical
    // change array in reverse lexical order, preserving valid timeline batches.
    let mut data = rows(dir.path(), "chat", &id);
    let mut moved = None;
    for row in &mut data {
        let changes = row["changes"].as_array_mut().unwrap();
        if let Some(n) = changes.iter().position(|change| change["id"] == "input:a") {
            moved = Some(changes.remove(n));
        }
    }
    for row in &mut data {
        let changes = row["changes"].as_array_mut().unwrap();
        if let Some(n) = changes.iter().position(|change| change["id"] == "input:z") {
            changes.insert(n + 1, moved.take().unwrap());
        }
    }
    save(dir.path(), "chat", &id, data);
    mutate(dir.path(), "chat", &id, "session", |session| {
        session.as_object_mut().unwrap().remove("toolSources");
    });
    let owner = server(dir.path(), chat(false), &script, &policy, false);
    let cold = open(&owner, "chat", &id).await;
    let before = bytes(dir.path(), "chat", &id);
    let got = page(&cold, None, None);
    assert_eq!(ids(&got), ["driver", "z", "a"]);
    assert_eq!(got["items"][1]["progress"]["phase"], "queued");
    assert_eq!(got["items"][2]["progress"]["phase"], "queued");
    assert_eq!(bytes(dir.path(), "chat", &id), before);
    owner.close().await;
}

#[tokio::test]
async fn queued_shared_steer_terminal_heads_and_current_runtime_change_on_fixed_pages() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(dir.path(), chat(false), &script, &policy, false);
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, "chat", &id).await;
    let held = script.held(answer());
    let second = script.held(answer());
    let main = session.submit("main", "first").unwrap();
    entered(&held).await;
    session.steer("steer", "second").unwrap();
    let queued = page(&session, None, Some(1));
    let queued_token = queued["nextCursor"].as_str().unwrap();
    assert_eq!(
        page(&session, Some(queued_token), None)["items"][0]["delivery"],
        "queued"
    );
    held.release.notify_one();
    entered(&second).await;
    let working = page(&session, None, Some(1));
    let token = working["nextCursor"].as_str().unwrap();
    let shared = page(&session, Some(token), None);
    assert_eq!(shared["items"][0]["turnId"], working["items"][0]["turnId"]);
    assert_eq!(shared["items"][0]["progress"]["phase"], "conversation");
    second.release.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, main.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    // Frozen facts stay open while the real driver has settled: runtime is
    // captured anew on every page and must not be serialized in the token.
    assert_eq!(
        page(&session, Some(token), None)["items"][0]["status"],
        "blocked"
    );
    let completed = page(&session, None, None);
    assert_eq!(
        completed["items"][0]["historyHead"],
        completed["items"][1]["historyHead"]
    );
    let held = script.held(answer());
    session.submit("live", "third").unwrap();
    entered(&held).await;
    session.submit("discard", "fourth").unwrap();
    session.cancel(Default::default()).await.unwrap();
    session.when_idle().await.unwrap();
    let terminal = page(&session, None, None);
    assert_eq!(ids(&terminal), ["main", "steer", "live", "discard"]);
    assert_eq!(terminal["items"][2]["status"], "cancelled");
    assert_eq!(terminal["items"][3]["delivery"], "discarded");
    assert_eq!(
        terminal["items"][0]["historyHead"],
        completed["items"][0]["historyHead"]
    );
    owner.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn page_preparation_precedes_callback_and_final_close_or_revoke_releases_no_buffered_page() {
    let _serial = SERIAL.lock().await;
    for mode in ["capture", "initial-close", "final-close", "final-deny"] {
        let dir = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let owner = server(dir.path(), chat(true), &script, &policy, true);
        let id = uuid::Uuid::new_v4().to_string();
        let session = open(&owner, "chat", &id).await;
        script.push(answer());
        done(&session, "before").await;
        let gate = script.held(answer());
        session.submit("open", "private").unwrap();
        entered(&gate).await;
        session.submit("queued", "private").unwrap();
        let fixed = page(&session, None, None);
        assert_eq!(fixed["items"][2]["delivery"], "queued");
        if mode == "capture" {
            let weak = Arc::downgrade(&session);
            *policy.action.lock().unwrap() = Some(Box::new(move || {
                let session = weak.upgrade().unwrap();
                session.submit("new", "private").unwrap();
            }));
            let result = page(&session, None, None);
            assert_eq!(result, fixed);
            owner.close().await;
        } else if mode == "final-deny" {
            let weak = policy.clone();
            let later = policy.clone();
            *policy.action.lock().unwrap() = Some(Box::new(move || {
                *weak.action.lock().unwrap() = Some(Box::new(move || {
                    later.mode.store(1, Ordering::SeqCst);
                }));
            }));
            error(&session, InputQuery::default(), "forbidden", 403);
            policy.mode.store(0, Ordering::SeqCst);
            owner.close().await;
        } else {
            let runtime = tokio::runtime::Handle::current();
            let close: Action = Box::new(move || {
                let (send, recv) = std::sync::mpsc::channel();
                std::thread::spawn(move || {
                    runtime.block_on(owner.close());
                    send.send(()).unwrap();
                });
                recv.recv_timeout(WAIT).unwrap();
            });
            if mode == "final-close" {
                let inner = policy.clone();
                *policy.action.lock().unwrap() = Some(Box::new(move || {
                    *inner.action.lock().unwrap() = Some(close);
                }));
            } else {
                *policy.action.lock().unwrap() = Some(close);
            }
            error(&session, InputQuery::default(), "session-closed", 503);
        }
    }
}

#[tokio::test]
async fn source_only_denial_precedes_missing_file_and_missing_sources_reject_material() {
    let _serial = SERIAL.lock().await;
    for fault in ["missing", "source-only"] {
        let dir = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let owner = server(dir.path(), chat(true), &script, &policy, true);
        let id = uuid::Uuid::new_v4().to_string();
        let session = open(&owner, "chat", &id).await;
        script.push(tool(
            "fetch",
            json!({"resource":"large","blob":"x".repeat(70000)}),
        ));
        script.push(answer());
        done(&session, "owned").await;
        owner.close().await;
        if fault == "missing" {
            mutate(dir.path(), "chat", &id, "session", |session| {
                session.as_object_mut().unwrap().remove("toolSources");
            });
        } else {
            let journal = rows(dir.path(), "chat", &id);
            let sha = journal
                .iter()
                .flat_map(|row| row["changes"].as_array().unwrap())
                .find_map(|change| change["value"]["prepared"]["preparedRef"].as_str())
                .unwrap();
            std::fs::remove_file(
                dir.path()
                    .join("chat")
                    .join(format!("{id}.artifacts"))
                    .join(format!("{sha}.json")),
            )
            .unwrap();
            policy.mode.store(5, Ordering::SeqCst);
        }
        let owner = server(dir.path(), chat(false), &script, &policy, false);
        let cold = open(&owner, "chat", &id).await;
        let before = bytes(dir.path(), "chat", &id);
        policy.clear();
        error(
            &cold,
            InputQuery::default(),
            if fault == "missing" {
                "authorization-unavailable"
            } else {
                "forbidden"
            },
            if fault == "missing" { 503 } else { 403 },
        );
        assert!(
            policy
                .reads
                .lock()
                .unwrap()
                .iter()
                .all(|read| read.get("tool").is_none())
        );
        assert_eq!(bytes(dir.path(), "chat", &id), before);
        owner.close().await;
    }
}

#[tokio::test]
async fn old_cursor_material_survives_real_same_key_recovery_lifecycle_replacement() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let advance: Advance = Arc::new(|workflow, ctx| {
        Box::pin(async move {
            if workflow["saved"].as_object().unwrap().is_empty() {
                let value = ctx.investigate("kept", "probe", Some("kept")).await?;
                ctx.save(value)
            } else {
                let value = ctx.investigate("suffix", "probe", Some("suffix")).await?;
                ctx.finish(value)
            }
        })
    });
    let owner = server(dir.path(), flow(advance.clone()), &script, &policy, true);
    let session = open(&owner, "flow", &id).await;
    probe(&script, "a-kept");
    probe(&script, "a-suffix");
    done(&session, "a").await;
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|point| point["kind"] == "workflow-checkpoint")
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let branch = rewind(&session, "b", &point);
    script.push(tool("fetch", json!({"resource":"b-old"})));
    let gate = script.held(tool("end", json!({"done":true})));
    session.continue_workflow("b", &branch).unwrap();
    entered(&gate).await;
    owner.close().await;
    // A previously committed projection is a reader fixture; writer behavior
    // remains outside this task. Recovery below uses the actual public path.
    mutate(dir.path(), "flow", &id, "workflow", |workflow| {
        workflow["progress"] = json!(false)
    });
    let owner = server(dir.path(), flow(advance), &script, &policy, true);
    let cold = open(&owner, "flow", &id).await;
    let first = page(&cold, None, Some(1));
    let token = first["nextCursor"].as_str().unwrap();
    let old = page(&cold, Some(token), None);
    let before_rows = rows(dir.path(), "flow", &id);
    let root = before_rows
        .iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
        .filter(|change| {
            change["id"]
                .as_str()
                .is_some_and(|id| id.starts_with("conversation:investigation:"))
                && change["value"]["turnId"].is_string()
        })
        .last()
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let old_turn = before_rows
        .iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
        .filter(|change| change["id"] == root)
        .last()
        .unwrap()["value"]["turnId"]
        .clone();
    probe(&script, "b-new");
    owner.recover().unwrap();
    let submission = cold.submit("b", "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    cold.when_idle().await.unwrap();
    let after_rows = rows(dir.path(), "flow", &id);
    let new_turn = &after_rows
        .iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
        .filter(|change| change["id"] == root)
        .last()
        .unwrap()["value"]["turnId"];
    assert_ne!(new_turn, &old_turn);
    *policy.denied.lock().unwrap() = Some("b-new".into());
    policy.clear();
    let result = page(&cold, Some(token), None);
    assert_eq!(result, old);
    let reads = policy.reads.lock().unwrap().clone();
    assert!(
        reads
            .iter()
            .any(|read| read["tool"]["arguments"]["resource"] == "b-old")
    );
    assert!(
        !reads
            .iter()
            .any(|read| read["tool"]["arguments"]["resource"] == "b-new")
    );
    *policy.denied.lock().unwrap() = Some("b-old".into());
    error(
        &cold,
        InputQuery {
            cursor: Some(token),
            limit: None,
        },
        "forbidden",
        403,
    );
    *policy.denied.lock().unwrap() = None;
    owner.close().await;
}

#[tokio::test]
async fn loop_cursor_keeps_old_round_checkpoint_and_material_when_later_round_is_committed() {
    let _serial = SERIAL.lock().await;
    let instant = Arc::new(AtomicI64::new(1_767_261_600_000));
    type Wake = Box<dyn FnOnce() + Send>;
    let wakes = Arc::new(Mutex::new(Vec::<Wake>::new()));
    let now = instant.clone();
    let timers = wakes.clone();
    use_clock(Arc::new(Clock::new(
        move || now.load(Ordering::SeqCst),
        move |_, wake| {
            timers.lock().unwrap().push(wake);
            Box::new(|| {})
        },
    )));
    struct Restore;
    impl Drop for Restore {
        fn drop(&mut self) {
            use_clock(Arc::new(Clock::system()));
        }
    }
    let _restore = Restore;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let advance: Advance = Arc::new(|_, ctx| {
        Box::pin(async move {
            let value = ctx.investigate("scan", "probe", Some("scan")).await?;
            ctx.finish(value)
        })
    });
    let channel = || {
        define_loop_channel(LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "tick".into(),
            version: "v1".into(),
            interval_ms: 60000,
            configurations: vec![config()],
            initial: Arc::new(|_| Ok(json!({}))),
            progress: None,
            advance: advance.clone(),
            read_output: None,
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            delegation: None,
        })
        .unwrap()
        .into()
    };
    let owner = server(dir.path(), channel(), &script, &policy, true);
    let session = open(&owner, "tick", &id).await;
    probe(&script, "one");
    done(&session, "first").await;
    let mut names = vec!["first".to_owned()];
    for resource in ["two", "three"] {
        probe(&script, resource);
        instant.fetch_add(60000, Ordering::SeqCst);
        wakes.lock().unwrap().pop().unwrap()();
        let rid = format!("loop-{}", instant.load(Ordering::SeqCst));
        let submission = session.submit(&rid, "ignored").unwrap();
        assert_eq!(
            tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
            "completed"
        );
        session.when_idle().await.unwrap();
        names.push(rid);
    }
    let full = page(&session, None, None);
    assert_eq!(ids(&full), names);
    let first = page(&session, None, Some(1));
    let token = first["nextCursor"].as_str().unwrap();
    probe(&script, "four");
    instant.fetch_add(60000, Ordering::SeqCst);
    wakes.lock().unwrap().pop().unwrap()();
    let rid = format!("loop-{}", instant.load(Ordering::SeqCst));
    let submission = session.submit(&rid, "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    *policy.denied.lock().unwrap() = Some("four".into());
    let rest = page(&session, Some(token), None);
    assert_eq!(rest["items"], json!([full["items"][1], full["items"][2]]));
    owner.close().await;
    let owner = server(dir.path(), channel(), &script, &policy, true);
    let cold = open(&owner, "tick", &id).await;
    let before = bytes(dir.path(), "tick", &id);
    assert_eq!(page(&cold, Some(token), None), rest);
    assert_eq!(bytes(dir.path(), "tick", &id), before);
    owner.close().await;
}

#[tokio::test]
async fn real_205_reverse_ids_page_by_first_admission_with_one_fifty_and_two_hundred_limits() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(dir.path(), chat(false), &script, &policy, false);
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, "chat", &id).await;
    assert_eq!(page(&session, None, None)["items"], json!([]));
    assert_eq!(page(&session, None, None)["nextCursor"], Value::Null);
    let expected = (0..205)
        .rev()
        .map(|n| format!("r{n:03}"))
        .collect::<Vec<_>>();
    for rid in &expected {
        script.push(answer());
        done(&session, rid).await;
    }
    let before = bytes(dir.path(), "chat", &id);
    let calls = script.calls.load(Ordering::SeqCst);
    let creds = policy.credentials.load(Ordering::SeqCst);
    for limit in [1, 50, 200] {
        let mut cursor = None;
        let mut actual = Vec::new();
        let mut upper = None;
        loop {
            let got = page(&session, cursor.as_deref(), Some(limit));
            let bound = got["untilCommit"].as_u64().unwrap();
            if let Some(upper) = upper {
                assert_eq!(upper, bound);
            } else {
                upper = Some(bound);
            }
            assert!(got["items"].as_array().unwrap().len() <= limit as usize);
            assert!(
                got["items"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|item| item["commitSeq"] == bound)
            );
            actual.extend(ids(&got));
            cursor = got["nextCursor"].as_str().map(str::to_owned);
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(actual, expected);
    }
    assert_eq!(
        page(&session, None, None)["items"]
            .as_array()
            .unwrap()
            .len(),
        50
    );
    assert_eq!(bytes(dir.path(), "chat", &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls);
    assert_eq!(policy.credentials.load(Ordering::SeqCst), creds);
    owner.close().await;
}

#[tokio::test]
async fn tokens_are_canonical_bound_to_session_upper_and_actual_next_item() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(dir.path(), chat(false), &script, &policy, false);
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, "chat", &id).await;
    for rid in ["z", "a", "m"] {
        script.push(answer());
        done(&session, rid).await;
    }
    let first = page(&session, None, Some(1));
    let token = first["nextCursor"].as_str().unwrap();
    let value = decode(token);
    let mut invalid = vec!["".into(), "junk".into(), token.to_uppercase()];
    for (key, bad) in [
        ("kind", json!("other")),
        ("channel", json!("other")),
        ("sessionId", json!("other")),
        ("untilCommit", json!(0)),
        ("untilCommit", json!(u64::MAX)),
        ("untilCommit", json!(1.5)),
        ("nextPosition", json!(0)),
        ("nextPosition", json!(3)),
        ("nextPosition", json!(u64::MAX)),
        ("nextPosition", json!("1")),
    ] {
        let mut changed = value.clone();
        changed[key] = bad;
        invalid.push(encode(&changed));
    }
    let mut extra = value.clone();
    extra["extra"] = json!(false);
    invalid.push(encode(&extra));
    invalid.push(format!("{}20", token));
    for token in &invalid {
        error(
            &session,
            InputQuery {
                cursor: Some(token),
                limit: None,
            },
            "invalid-cursor",
            400,
        );
    }
    for limit in [0, 201, u64::MAX] {
        error(
            &session,
            InputQuery {
                cursor: None,
                limit: Some(limit),
            },
            "invalid-input",
            400,
        );
    }
    let other = open(&owner, "chat", &uuid::Uuid::new_v4().to_string()).await;
    error(
        &other,
        InputQuery {
            cursor: Some(token),
            limit: None,
        },
        "invalid-cursor",
        400,
    );
    policy.mode.store(1, Ordering::SeqCst);
    error(
        &session,
        InputQuery {
            cursor: Some("bad"),
            limit: Some(0),
        },
        "forbidden",
        403,
    );
    policy.mode.store(2, Ordering::SeqCst);
    error(
        &session,
        InputQuery {
            cursor: Some("bad"),
            limit: None,
        },
        "authorization-unavailable",
        503,
    );
    policy.mode.store(0, Ordering::SeqCst);
    owner.close().await;
}

#[tokio::test]
async fn callback_append_rewind_and_cold_open_preserve_frozen_all_branch_page() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(dir.path(), chat(false), &script, &policy, false);
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, "chat", &id).await;
    script.push(answer());
    done(&session, "z").await;
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    script.push(answer());
    done(&session, "a").await;
    let fixed = page(&session, None, None);
    let first = page(&session, None, Some(1));
    let token = first["nextCursor"].as_str().unwrap();
    let weak = Arc::downgrade(&session);
    script.push(answer());
    *policy.action.lock().unwrap() = Some(Box::new(move || {
        let session = weak.upgrade().unwrap();
        session.view().unwrap();
        rewind(&session, "callback-b", &point);
        session.submit("b", "private").unwrap();
    }));
    let second = page(&session, Some(token), Some(200));
    assert_eq!(ids(&second), ["a"]);
    assert_eq!(second["items"][0], fixed["items"][1]);
    let b = session.submit("b", "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, b.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let current = page(&session, None, None);
    assert_eq!(ids(&current), ["z", "a", "b"]);
    assert_ne!(
        current["items"][0]["branchId"],
        current["items"][2]["branchId"]
    );
    owner.close().await;
    let owner = server(dir.path(), chat(false), &script, &policy, false);
    let cold = open(&owner, "chat", &id).await;
    let before = bytes(dir.path(), "chat", &id);
    assert_eq!(page(&cold, Some(token), Some(200)), second);
    assert_eq!(bytes(dir.path(), "chat", &id), before);
    owner.close().await;
}

#[tokio::test]
async fn selected_page_material_isolated_from_later_sources_and_whole_page_rejected_on_any_failure()
{
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(dir.path(), chat(true), &script, &policy, true);
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, "chat", &id).await;
    for rid in ["first", "later"] {
        script.push(tool("fetch", json!({"resource":rid})));
        script.push(answer());
        done(&session, rid).await;
    }
    *policy.denied.lock().unwrap() = Some("later".into());
    policy.clear();
    let first = page(&session, None, Some(1));
    assert_eq!(ids(&first), ["first"]);
    assert!(
        !policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|read| read["tool"]["arguments"]["resource"] == "later")
    );
    let token = first["nextCursor"].as_str().unwrap();
    error(
        &session,
        InputQuery {
            cursor: Some(token),
            limit: None,
        },
        "forbidden",
        403,
    );
    error(&session, InputQuery::default(), "forbidden", 403);
    *policy.denied.lock().unwrap() = None;
    for (mode, code, status) in [(4, "authorization-unavailable", 503), (6, "forbidden", 403)] {
        policy.mode.store(mode, Ordering::SeqCst);
        policy.clear();
        error(&session, InputQuery::default(), code, status);
    }
    policy.mode.store(0, Ordering::SeqCst);
    let before = bytes(dir.path(), "chat", &id);
    owner.close().await;
    let owner = server(dir.path(), chat(false), &script, &policy, false);
    let cold = open(&owner, "chat", &id).await;
    let calls = script.calls.load(Ordering::SeqCst);
    let creds = policy.credentials.load(Ordering::SeqCst);
    page(&cold, None, None);
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|read| read["tool"]["name"] == "fetch")
            .all(|read| read["sources"] == json!(["original-source"]))
    );
    assert_eq!(bytes(dir.path(), "chat", &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls);
    assert_eq!(policy.credentials.load(Ordering::SeqCst), creds);
    owner.close().await;
}
