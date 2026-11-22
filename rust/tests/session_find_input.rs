//! Fixed public InputView reads from real API commits; cold mutation is explicit fault injection.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Clock, Decision, Error, GenerationChannel,
    InteractiveChannel, LoopChannel, MessageQuery, ModelStream, Protocol, ReadOutput, Replay,
    ServerOptions, Session, ToolDefinition, WorkflowChannel, WorkflowConfiguration,
    define_generation_channel, define_interactive_channel, define_loop_channel, define_tool,
    define_workflow_channel, use_clock,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(8);
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
type Action = Box<dyn FnOnce() + Send>;
#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}
struct Step {
    result: Value,
    gate: Option<Arc<Gate>>,
}
#[derive(Default)]
struct Script {
    steps: Mutex<VecDeque<Step>>,
    calls: AtomicUsize,
}
impl Script {
    fn push(&self, result: Value) {
        self.steps
            .lock()
            .unwrap()
            .push_back(Step { result, gate: None });
    }
    fn held(&self, result: Value) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        self.steps.lock().unwrap().push_back(Step {
            result,
            gate: Some(gate.clone()),
        });
        gate
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let next = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected sampling");
        Ok(Box::pin(async_stream::stream! {
            if let Some(gate)=next.gate {gate.entered.notify_one();tokio::time::timeout(WAIT,gate.release.notified()).await.unwrap();}
            yield Ok(next.result);
        }))
    }
}
#[derive(Default)]
struct Policy {
    mode: AtomicU8,
    reads: Mutex<Vec<Value>>,
    action: Mutex<Option<Action>>,
    execute_action: Mutex<Option<Action>>,
    producers: AtomicUsize,
    executions: AtomicUsize,
    credentials: AtomicUsize,
    denied: Mutex<Option<String>>,
}
impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = self.clone();
        Arc::new(move |access| {
            if access["action"] == "execute" {
                let action = policy.execute_action.lock().unwrap().take();
                if let Some(action) = action {
                    action();
                }
            }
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
                let n = policy.producers.fetch_add(1, Ordering::SeqCst);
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
        self.producers.store(0, Ordering::SeqCst);
    }
}
fn answer() -> Value {
    json!({"type":"result","text":"answer","stop":"stop"})
}
fn tool(name: &str, args: Value) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"p0","name":name,"arguments":args.to_string()}]})
}
fn config() -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Root".into(),
        tools: Some(vec!["fetch".into()]),
        end: Some(json!({"type":"object"})),
        ..Default::default()
    }
}
fn generation(read_output: Option<ReadOutput>, version: &str) -> Channel {
    define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: version.into(),
        model: "prov/text".into(),
        instructions: "Generate".into(),
        read_output,
        ..Default::default()
    })
    .unwrap()
    .into()
}
fn chat(executable: bool) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "original-v1".into(),
        model: "prov/text".into(),
        instructions: "Chat".into(),
        tools: executable.then(|| vec!["fetch".into()]),
        ..Default::default()
    })
    .unwrap()
    .into()
}
fn flow(advance: Advance) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "original-v1".into(),
        configurations: vec![config()],
        progress: None,
        initial: Arc::new(|_| Ok(json!({}))),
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
    path: &Path,
    channel: Channel,
    script: &Arc<Script>,
    policy: &Arc<Policy>,
    executable: bool,
) -> AgentServer {
    let tracked = policy.clone();
    let credentials = policy.clone();
    let fetch = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Read source".into(),
        parameters: json!({"type":"object"}),
        parse: Some(Arc::new(|args| {
            let mut args = args.clone();
            args["normalized"] = json!(true);
            Ok(args)
        })),
        execute: Arc::new(move |_| {
            tracked.executions.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(json!({"evidence":"stored"})) })
        }),
        to_model: None,
        sources: vec!["original-source".into()],
        replay: Replay::Safe,
    })
    .unwrap();
    AgentServer::create(ServerOptions{data_dir:path.into(),channels:vec![channel],mcp_sources: Vec::new(), registered_tools:if executable{vec![fetch]}else{vec![]},
        providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":1000000,"maxOutputTokens":512}]})],
        authorize:policy.authorize(),resolve_credential:Arc::new(move|_,_|{credentials.credentials.fetch_add(1,Ordering::SeqCst);Ok("secret".into())}),protocol:Some(script.clone())}).unwrap()
}
async fn open(owner: &AgentServer, kind: &str, id: &str) -> Arc<Session> {
    owner
        .create_session(kind, id, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap()
}
async fn done(session: &Arc<Session>, id: &str) {
    let submission = session.submit(id, "private content").unwrap();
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
fn find(session: &Session, id: &str) -> Value {
    session.find_input(id).unwrap().unwrap()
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
fn records(dir: &Path, kind: &str, id: &str) -> BTreeMap<String, Value> {
    rows(dir, kind, id)
        .into_iter()
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
        .map(|change| {
            (
                change["id"].as_str().unwrap().into(),
                change["value"].clone(),
            )
        })
        .collect()
}
fn mutate(dir: &Path, kind: &str, id: &str, key: &str, mut edit: impl FnMut(&mut Value)) {
    let mut rows = rows(dir, kind, id);
    for row in &mut rows {
        for change in row["changes"].as_array_mut().unwrap() {
            if change["id"] == key {
                edit(&mut change["value"]);
            }
        }
    }
    let data = rows
        .into_iter()
        .map(|row| format!("{}\n", row))
        .collect::<String>();
    std::fs::write(path(dir, kind, id), data).unwrap();
}
fn error(session: &Session, id: &str, code: &str, status: u16) {
    let error = session.find_input(id).unwrap_err();
    assert_eq!((error.code.as_str(), error.status), (code, status));
}
fn head_messages(session: &Session, input: &Value) -> Value {
    session
        .messages(MessageQuery {
            branch_id: input["branchId"].as_str().map(str::to_owned),
            head: input["historyHead"].as_str().map(str::to_owned),
            limit: Some(200),
            ..Default::default()
        })
        .unwrap()["messages"]
        .clone()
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
fn probe(script: &Script, resource: &str) {
    script.push(tool("fetch", json!({"resource":resource})));
    script.push(tool("end", json!({"ok":true})));
}

#[tokio::test]
async fn known_unknown_and_version_corruption_are_hidden_by_basic_read_without_backfill() {
    let _serial = SERIAL.lock().await;
    for version in [Value::Null, json!(42), json!("")] {
        let dir = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let id = uuid::Uuid::new_v4().to_string();
        let owner = server(
            dir.path(),
            generation(None, "original"),
            &script,
            &policy,
            false,
        );
        let session = open(&owner, "gen", &id).await;
        script.push(answer());
        done(&session, "r1").await;
        owner.close().await;
        mutate(dir.path(), "gen", &id, "session", |session| {
            if version.is_null() {
                session.as_object_mut().unwrap().remove("contentVersion");
            } else {
                session["contentVersion"] = version.clone();
            }
        });
        let owner = server(
            dir.path(),
            generation(None, "replacement"),
            &script,
            &policy,
            false,
        );
        let cold = open(&owner, "gen", &id).await;
        let before = bytes(dir.path(), "gen", &id);
        for (mode, code, status) in [(1, "forbidden", 403), (2, "authorization-unavailable", 503)] {
            policy.mode.store(mode, Ordering::SeqCst);
            for rid in ["r1", "unknown"] {
                error(&cold, rid, code, status);
            }
        }
        policy.mode.store(0, Ordering::SeqCst);
        assert_eq!(cold.find_input("unknown").unwrap(), None);
        error(&cold, "r1", "corrupt-session", 503);
        for bad in ["", "/bad", "-bad", "汉"] {
            error(&cold, bad, "invalid-request-id", 400);
        }
        assert_eq!(bytes(dir.path(), "gen", &id), before);
        owner.close().await;
        error(&cold, "r1", "session-closed", 503);
    }
}

#[tokio::test]
async fn material_read_uses_saved_sources_rechecks_grants_and_source_only_precedes_artifact_io() {
    let _serial = SERIAL.lock().await;
    for shape in ["valid", "missing-map", "bad-map", "source-only"] {
        let dir = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let id = uuid::Uuid::new_v4().to_string();
        let owner = server(dir.path(), chat(true), &script, &policy, true);
        let session = open(&owner, "chat", &id).await;
        script.push(tool(
            "fetch",
            json!({"resource":"original","blob":"x".repeat(if shape=="source-only"{70000}else{1})}),
        ));
        script.push(answer());
        done(&session, "r1").await;
        owner.close().await;
        match shape {
            "missing-map" => mutate(dir.path(), "chat", &id, "session", |session| {
                session.as_object_mut().unwrap().remove("toolSources");
            }),
            "bad-map" => mutate(dir.path(), "chat", &id, "session", |session| {
                session["toolSources"]["fetch"] = json!(["duplicate", "duplicate"])
            }),
            "source-only" => {
                let saved = records(dir.path(), "chat", &id);
                let call = saved
                    .values()
                    .find(|call| call["name"] == "fetch" && call.get("prepared").is_some())
                    .unwrap();
                let sha = call["prepared"]["preparedRef"].as_str().unwrap();
                std::fs::remove_file(
                    dir.path()
                        .join("chat")
                        .join(format!("{id}.artifacts"))
                        .join(format!("{sha}.json")),
                )
                .unwrap();
            }
            _ => {}
        }
        let owner = server(dir.path(), chat(false), &script, &policy, false);
        let cold = open(&owner, "chat", &id).await;
        let before = bytes(dir.path(), "chat", &id);
        let calls = script.calls.load(Ordering::SeqCst);
        let executes = policy.executions.load(Ordering::SeqCst);
        let creds = policy.credentials.load(Ordering::SeqCst);
        policy.clear();
        match shape {
            "missing-map" => error(&cold, "r1", "authorization-unavailable", 503),
            "bad-map" => error(&cold, "r1", "corrupt-session", 503),
            "source-only" => {
                policy.mode.store(5, Ordering::SeqCst);
                error(&cold, "r1", "forbidden", 403);
                let reads = policy.reads.lock().unwrap();
                assert_eq!(reads.len(), 2);
                assert!(reads.iter().all(|read| read.get("tool").is_none()));
            }
            _ => {
                find(&cold, "r1");
                assert!(
                    policy
                        .reads
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|read| read["sources"] == json!(["original-source"])
                            && read["tool"]["arguments"]["normalized"] == true)
                );
                for (mode, code, status) in [
                    (3, "forbidden", 403),
                    (4, "authorization-unavailable", 503),
                    (6, "forbidden", 403),
                ] {
                    policy.mode.store(mode, Ordering::SeqCst);
                    policy.clear();
                    error(&cold, "r1", code, status);
                }
            }
        }
        assert_eq!(bytes(dir.path(), "chat", &id), before);
        assert_eq!(script.calls.load(Ordering::SeqCst), calls);
        assert_eq!(policy.executions.load(Ordering::SeqCst), executes);
        assert_eq!(policy.credentials.load(Ordering::SeqCst), creds);
        owner.close().await;
    }
}

#[tokio::test]
async fn falsey_output_progress_and_error_details_trigger_material_reads_by_key_presence() {
    let _serial = SERIAL.lock().await;
    for field in ["output", "progress", "error"] {
        for details in [Value::Null, json!(false)] {
            let dir = tempfile::tempdir().unwrap();
            let script = Arc::new(Script::default());
            let policy = Arc::new(Policy::default());
            let id = uuid::Uuid::new_v4().to_string();
            let advance: Advance = Arc::new(|_, ctx| {
                Box::pin(async move {
                    let value = ctx.investigate("one", "probe", Some("one")).await?;
                    ctx.finish(value)
                })
            });
            let owner = server(dir.path(), flow(advance.clone()), &script, &policy, true);
            let session = open(&owner, "flow", &id).await;
            probe(&script, "owned");
            done(&session, "r1").await;
            owner.close().await;
            // Reader-only fixture: native progress writer is a separate increment.
            mutate(dir.path(), "flow", &id, "input:r1", |input| {
                if field == "output" {
                    input["output"] = details.clone();
                } else if field == "error" && input["status"] == "completed" {
                    input["status"] = json!("failed");
                    input["code"] = json!("business-failure");
                    input["details"] = details.clone();
                    input.as_object_mut().unwrap().remove("output");
                } else if field == "progress" {
                    input["status"] = json!("blocked");
                    input.as_object_mut().unwrap().remove("output");
                }
            });
            if field == "progress" {
                mutate(dir.path(), "flow", &id, "workflow", |workflow| {
                    workflow["progress"] = details.clone()
                });
            }
            let owner = server(dir.path(), flow(advance), &script, &policy, true);
            let cold = open(&owner, "flow", &id).await;
            let value = find(&cold, "r1");
            let actual = if field == "progress" {
                &value["progress"]["details"]
            } else if field == "error" {
                &value["error"]["details"]
            } else {
                &value["output"]
            };
            assert_eq!(actual, &details);
            policy.clear();
            policy.mode.store(3, Ordering::SeqCst);
            error(&cold, "r1", "forbidden", 403);
            assert!(policy.producers.load(Ordering::SeqCst) > 0);
            owner.close().await;
        }
    }
}

#[tokio::test]
async fn reentrant_close_before_and_after_material_preparation_never_delivers_buffered_input() {
    let _serial = SERIAL.lock().await;
    for final_read in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let id = uuid::Uuid::new_v4().to_string();
        let owner = server(dir.path(), chat(true), &script, &policy, true);
        let session = open(&owner, "chat", &id).await;
        script.push(tool("fetch", json!({"resource":"owned"})));
        script.push(answer());
        done(&session, "r1").await;
        let before = bytes(dir.path(), "chat", &id);
        let runtime = tokio::runtime::Handle::current();
        let close: Action = Box::new(move || {
            let (send, recv) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                runtime.block_on(owner.close());
                send.send(()).unwrap();
            });
            recv.recv_timeout(WAIT).unwrap();
        });
        if final_read {
            let inner = policy.clone();
            let nested: Action = Box::new(move || {
                *inner.action.lock().unwrap() = Some(close);
            });
            let inner = policy.clone();
            *policy.action.lock().unwrap() = Some(Box::new(move || {
                *inner.action.lock().unwrap() = Some(nested);
            }));
        } else {
            *policy.action.lock().unwrap() = Some(close);
        }
        error(&session, "r1", "session-closed", 503);
        assert_eq!(bytes(dir.path(), "chat", &id), before);
    }
}

#[tokio::test]
async fn continuation_selects_own_checkpoint_interval_and_fixed_inherited_material_without_siblings()
 {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let advance: Advance = Arc::new(|workflow, ctx| {
        Box::pin(async move {
            match workflow["saved"].as_object().unwrap().len() {
                0 => {
                    let value = ctx.investigate("kept", "probe", Some("kept")).await?;
                    ctx.save(value)
                }
                1 => {
                    let value = ctx.investigate("suffix", "probe", Some("suffix")).await?;
                    ctx.save(value)
                }
                _ => ctx.finish(json!({"done":true})),
            }
        })
    });
    let owner = server(dir.path(), flow(advance.clone()), &script, &policy, true);
    let session = open(&owner, "flow", &id).await;
    probe(&script, "a-kept");
    probe(&script, "a-suffix");
    done(&session, "a").await;
    let original = find(&session, "a");
    let points = session.safe_points(None, None, None).unwrap();
    let checkpoint = points["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|point| point["kind"] == "workflow-checkpoint")
        .unwrap();
    let point = checkpoint["pointId"].as_str().unwrap().to_owned();
    let branch = rewind(&session, "branch-b", &point);
    probe(&script, "b-suffix");
    let b = session.continue_workflow("b", &branch).unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, b.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    policy.clear();
    *policy.denied.lock().unwrap() = Some("a-suffix".into());
    let continued = find(&session, "b");
    assert_eq!(continued["branchId"], branch);
    let reads = policy.reads.lock().unwrap().clone();
    assert!(
        reads
            .iter()
            .any(|read| read["tool"]["arguments"]["resource"] == "a-kept")
    );
    assert!(
        reads
            .iter()
            .any(|read| read["tool"]["arguments"]["resource"] == "b-suffix")
    );
    assert!(
        !reads
            .iter()
            .any(|read| read["tool"]["arguments"]["resource"] == "a-suffix")
    );
    *policy.denied.lock().unwrap() = Some("a-kept".into());
    error(&session, "b", "forbidden", 403);
    *policy.denied.lock().unwrap() = None;
    assert_eq!(find(&session, "a")["branchId"], original["branchId"]);
    owner.close().await;
    // Explicit legal checkpoint fixture: progress write/evaluation is not part
    // of this reader increment. Distinct original intervals must remain distinct.
    let b_birth = rows(dir.path(), "flow", &id)
        .iter()
        .find(|row| {
            row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|change| change["id"] == "input:b")
        })
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    let mut journal = rows(dir.path(), "flow", &id);
    for row in &mut journal {
        let details = if row["seq"].as_u64().unwrap() < b_birth {
            json!("original-A")
        } else {
            json!(false)
        };
        for change in row["changes"].as_array_mut().unwrap() {
            if change["id"] == "workflow" {
                change["value"]["progress"] = details.clone();
            }
        }
    }
    std::fs::write(
        path(dir.path(), "flow", &id),
        journal
            .into_iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let owner = server(
        dir.path(),
        flow(Arc::new(|_, _| panic!("cold advance"))),
        &script,
        &policy,
        true,
    );
    let cold = open(&owner, "flow", &id).await;
    let before = bytes(dir.path(), "flow", &id);
    let count = script.calls.load(Ordering::SeqCst);
    assert_eq!(find(&cold, "a")["progress"]["details"], "original-A");
    assert_eq!(find(&cold, "b")["progress"]["details"], false);
    assert_eq!(bytes(dir.path(), "flow", &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), count);
    owner.close().await;
}

#[tokio::test]
async fn loop_old_round_uses_last_original_checkpoint_and_excludes_next_round_material() {
    let _serial = SERIAL.lock().await;
    let instant = Arc::new(AtomicI64::new(1_767_261_600_000));
    type Wake = Box<dyn FnOnce() + Send>;
    let wakes = Arc::new(Mutex::new(Vec::<Wake>::new()));
    let clock_now = instant.clone();
    let timers = wakes.clone();
    use_clock(Arc::new(Clock::new(
        move || clock_now.load(Ordering::SeqCst),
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
            version: "original-v1".into(),
            interval_ms: 60000,
            configurations: vec![config()],
            progress: None,
            initial: Arc::new(|_| Ok(json!({}))),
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
    probe(&script, "round-one");
    done(&session, "first").await;
    let first = find(&session, "first");
    assert_eq!(first["source"], "external");
    probe(&script, "round-two");
    instant.fetch_add(60000, Ordering::SeqCst);
    wakes.lock().unwrap().pop().unwrap()();
    let next_id = format!("loop-{}", instant.load(Ordering::SeqCst));
    let next = session.submit(&next_id, "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, next.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    *policy.denied.lock().unwrap() = Some("round-two".into());
    assert_eq!(find(&session, "first")["output"], first["output"]);
    error(&session, &next_id, "forbidden", 403);
    *policy.denied.lock().unwrap() = None;
    owner.close().await;
    mutate(dir.path(), "tick", &id, "workflow", |checkpoint| {
        checkpoint["progress"] = if checkpoint["round"] == 1 {
            Value::Null
        } else {
            json!(false)
        }
    });
    let owner = server(dir.path(), channel(), &script, &policy, true);
    let cold = open(&owner, "tick", &id).await;
    let before = bytes(dir.path(), "tick", &id);
    let calls = script.calls.load(Ordering::SeqCst);
    let old = find(&cold, "first");
    let new = find(&cold, &next_id);
    assert_eq!(old["progress"]["details"], Value::Null);
    assert_eq!(new["progress"]["details"], false);
    assert_eq!(new["source"], "schedule");
    assert_ne!(old["scheduledAt"], new["scheduledAt"]);
    assert!(old.get("historyHead").is_none());
    assert_eq!(bytes(dir.path(), "tick", &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls);
    owner.close().await;
}

#[tokio::test]
async fn generation_real_driver_distinguishes_accepted_generating_validating_and_business_result() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let target = Arc::new(Mutex::new(Weak::<Session>::new()));
    let validated = Arc::new(Mutex::new(Vec::new()));
    let read_output: ReadOutput = {
        let target = target.clone();
        let validated = validated.clone();
        Arc::new(move |_, _| {
            validated
                .lock()
                .unwrap()
                .push(find(&target.lock().unwrap().upgrade().unwrap(), "r1"));
            Ok(json!(false))
        })
    };
    let owner = server(
        dir.path(),
        generation(Some(read_output), "birth-v1"),
        &script,
        &policy,
        false,
    );
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, "gen", &id).await;
    *target.lock().unwrap() = Arc::downgrade(&session);
    let accepted = Arc::new(Mutex::new(None));
    let slot = accepted.clone();
    let weak = Arc::downgrade(&session);
    *policy.execute_action.lock().unwrap() = Some(Box::new(move || {
        *slot.lock().unwrap() = Some(find(&weak.upgrade().unwrap(), "r1"));
    }));
    let gate = script.held(answer());
    let submission = session.submit("r1", "private").unwrap();
    entered(&gate).await;
    assert_eq!(
        accepted.lock().unwrap().as_ref().unwrap()["progress"]["phase"],
        "accepted"
    );
    let pending = find(&session, "r1");
    assert_eq!(pending["status"], "working");
    assert_eq!(pending["progress"]["phase"], "generating");
    gate.release.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    assert_eq!(
        validated.lock().unwrap()[0]["progress"]["phase"],
        "validating"
    );
    let completed = find(&session, "r1");
    assert_eq!(completed["output"], false);
    assert_eq!(completed["contentVersion"], "birth-v1");
    assert!(completed.get("content").is_none());
    let before = bytes(dir.path(), "gen", &id);
    let calls = script.calls.load(Ordering::SeqCst);
    let creds = policy.credentials.load(Ordering::SeqCst);
    owner.close().await;
    let owner = server(
        dir.path(),
        generation(
            Some(Arc::new(|_, _| panic!("cold readOutput"))),
            "changed-v2",
        ),
        &script,
        &policy,
        false,
    );
    let cold = open(&owner, "gen", &id).await;
    assert_eq!(find(&cold, "r1"), completed);
    assert_eq!(bytes(dir.path(), "gen", &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls);
    assert_eq!(policy.credentials.load(Ordering::SeqCst), creds);
    owner.close().await;
}

#[tokio::test]
async fn cold_pending_and_business_validation_failure_do_not_claim_protocol_success() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(dir.path(), generation(None, "v1"), &script, &policy, false);
    let session = open(&owner, "gen", &id).await;
    let held = script.held(answer());
    session.submit("r1", "private").unwrap();
    entered(&held).await;
    owner.close().await;
    let owner = server(dir.path(), generation(None, "v2"), &script, &policy, false);
    let cold = open(&owner, "gen", &id).await;
    let before = bytes(dir.path(), "gen", &id);
    let calls = script.calls.load(Ordering::SeqCst);
    let view = find(&cold, "r1");
    assert_eq!(view["status"], "blocked");
    assert_eq!(view["progress"]["phase"], "blocked");
    assert!(!view["cancelRequested"].as_bool().unwrap());
    assert_eq!(bytes(dir.path(), "gen", &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls);
    owner.close().await;
    let id = uuid::Uuid::new_v4().to_string();
    let output: ReadOutput = Arc::new(|_, _| Err(Error::new("business-invalid", 400)));
    let owner = server(
        dir.path(),
        generation(Some(output), "v1"),
        &script,
        &policy,
        false,
    );
    let session = open(&owner, "gen", &id).await;
    script.push(answer());
    let submission = session.submit("bad", "private").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "failed"
    );
    let view = find(&session, "bad");
    assert_eq!(view["error"]["code"], "business-invalid");
    assert_eq!(view["progress"]["phase"], "failed");
    assert!(view.get("output").is_none());
    owner.close().await;
}

#[tokio::test]
async fn shared_steer_queue_claim_cancel_and_discard_keep_original_delivery_and_terminal_head() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(dir.path(), chat(true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    let first = script.held(answer());
    let second = script.held(answer());
    let primary = session.submit("main", "one").unwrap();
    entered(&first).await;
    let steer = session.steer("steer", "two").unwrap();
    let queued = find(&session, "steer");
    assert_eq!(queued["delivery"], "queued");
    assert_eq!(queued["progress"]["phase"], "queued");
    assert!(queued.get("turnId").is_none());
    first.release.notify_one();
    entered(&second).await;
    let main = find(&session, "main");
    let included = find(&session, "steer");
    assert_eq!(included["delivery"], "included");
    assert_eq!(included["turnId"], main["turnId"]);
    assert_eq!(included["progress"]["phase"], "conversation");
    second.release.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, primary.wait()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, steer.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let original = find(&session, "main");
    let shared = find(&session, "steer");
    assert_eq!(original["historyHead"], shared["historyHead"]);
    assert_eq!(original["output"], shared["output"]);
    let messages = head_messages(&session, &original);
    let held = script.held(answer());
    let live = session.submit("live", "three").unwrap();
    entered(&held).await;
    let discarded = session.submit("queued", "four").unwrap();
    assert_eq!(find(&session, "queued")["delivery"], "queued");
    session.cancel(Default::default()).await.unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, live.wait()).await.unwrap()["status"],
        "cancelled"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, discarded.wait()).await.unwrap()["status"],
        "discarded"
    );
    session.when_idle().await.unwrap();
    assert_eq!(find(&session, "live")["cancelRequested"], true);
    let dropped = find(&session, "queued");
    assert_eq!(dropped["delivery"], "discarded");
    assert_eq!(dropped["progress"]["phase"], "discarded");
    head_messages(&session, &dropped);
    assert_eq!(
        find(&session, "main")["historyHead"],
        original["historyHead"]
    );
    assert_eq!(find(&session, "main")["cancelRequested"], false);
    assert_eq!(head_messages(&session, &original), messages);
    owner.close().await;
}

#[tokio::test]
async fn terminal_head_stays_with_original_a_across_later_turn_rewind_and_callback_admission() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(dir.path(), chat(true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push(tool("fetch", json!({"resource":"a-first"})));
    script.push(answer());
    done(&session, "a1").await;
    let original = find(&session, "a1");
    let messages = head_messages(&session, &original);
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    script.push(tool("fetch", json!({"resource":"a-later"})));
    script.push(answer());
    done(&session, "a2").await;
    *policy.denied.lock().unwrap() = Some("a-later".into());
    script.push(answer());
    let weak = Arc::downgrade(&session);
    *policy.action.lock().unwrap() = Some(Box::new(move || {
        let session = weak.upgrade().unwrap();
        session.view().unwrap();
        rewind(&session, "reentrant-b", &point);
        session.submit("b", "private").unwrap();
    }));
    let captured = find(&session, "a1");
    let mut expected = original.clone();
    expected["commitSeq"] = captured["commitSeq"].clone();
    assert_eq!(captured, expected);
    let b = session.submit("b", "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, b.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let after = find(&session, "a1");
    assert_eq!(after["historyHead"], original["historyHead"]);
    assert_eq!(after["branchId"], original["branchId"]);
    assert_eq!(head_messages(&session, &after), messages);
    let before = bytes(dir.path(), "chat", &id);
    owner.close().await;
    let owner = server(dir.path(), chat(false), &script, &policy, false);
    let cold = open(&owner, "chat", &id).await;
    assert_eq!(find(&cold, "a1"), after);
    assert_eq!(bytes(dir.path(), "chat", &id), before);
    owner.close().await;
}
