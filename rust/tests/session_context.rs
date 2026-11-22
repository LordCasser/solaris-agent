//! Public original request numeric metadata; explicit temp Journal corruption fixtures.
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Clock, Decision, Delegation, Error,
    GenerationChannel, InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay,
    ServerOptions, Session, ToolDefinition, WorkflowChannel, WorkflowConfiguration, use_clock,
};
use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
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
    reply: Box<dyn FnOnce(&Value) -> Value + Send>,
    gate: Option<Arc<Gate>>,
}
#[derive(Default)]
struct Script {
    steps: Mutex<VecDeque<Step>>,
    lanes: Mutex<BTreeMap<String, VecDeque<Step>>>,
    calls: AtomicUsize,
}
impl Script {
    fn lane(&self, lane: &str, reply: Box<dyn FnOnce(&Value) -> Value + Send>) {
        self.lanes
            .lock()
            .unwrap()
            .entry(lane.into())
            .or_default()
            .push_back(Step { reply, gate: None });
    }
    fn push(&self, value: Value) {
        self.dynamic(Box::new(move |_| value));
    }
    fn dynamic(&self, reply: Box<dyn FnOnce(&Value) -> Value + Send>) {
        self.steps
            .lock()
            .unwrap()
            .push_back(Step { reply, gate: None });
    }
    fn held(&self, value: Value) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        self.steps.lock().unwrap().push_back(Step {
            reply: Box::new(move |_| value),
            gate: Some(gate.clone()),
        });
        gate
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let next = {
            let mut lanes = self.lanes.lock().unwrap();
            if lanes.is_empty() {
                self.steps
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("unexpected model")
            } else {
                let prefix = request["payload"]["messages"][0]["content"]
                    .as_str()
                    .unwrap();
                let key = lanes
                    .keys()
                    .find(|key| prefix.contains(key.as_str()))
                    .cloned()
                    .expect("unexpected lane");
                lanes
                    .get_mut(&key)
                    .unwrap()
                    .pop_front()
                    .expect("unexpected lane sampling")
            }
        };
        let value = (next.reply)(&request);
        Ok(Box::pin(
            async_stream::stream! {if let Some(gate)=next.gate{gate.entered.notify_one();tokio::time::timeout(WAIT,gate.release.notified()).await.unwrap();}yield Ok(value);},
        ))
    }
}
#[derive(Default)]
struct Policy {
    mode: AtomicU8,
    reads: Mutex<Vec<Value>>,
    action: Mutex<Option<Action>>,
    credentials: AtomicUsize,
    executions: AtomicUsize,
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
                1 => Decision::Deny,
                2 => Decision::Unknown,
                _ => Decision::Allow,
            }
        })
    }
    fn clear(&self) {
        self.reads.lock().unwrap().clear();
    }
}
fn answer() -> Value {
    json!({"type":"result","text":"answer","stop":"stop","usage":{"input":999,"output":2}})
}
fn call(name: &str, args: Value) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"p0","name":name,"arguments":args.to_string()}]})
}
fn config(executable: bool) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        instructions: "Child lane".into(),
        tools: Some(if executable {
            vec!["fetch".into()]
        } else {
            vec![]
        }),
        end: Some(json!({"type":"object"})),
        ..Default::default()
    }
}
fn advance(direct: bool) -> Advance {
    Arc::new(move |_, ctx| {
        Box::pin(async move {
            if direct {
                let value = ctx.request("one", "probe", Some("direct")).await?;
                ctx.finish(json!(value))
            } else {
                let value = ctx.investigate("one", "probe", Some("investigate")).await?;
                ctx.finish(value)
            }
        })
    })
}
fn channel(kind: &str, executable: bool) -> Channel {
    match kind {
        "gen" => GenerationChannel {
            name: "gen".into(),
            version: "1".into(),
            model: "prov/text".into(),
            ..Default::default()
        }
        .into(),
        "chat" | "child" => InteractiveChannel {
            name: kind.into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Main lane".into(),
            tools: executable.then(|| vec!["fetch".into()]),
            delegation: (kind == "child").then(|| Delegation {
                max_generation: 1,
                max_children: 2,
                targets: vec![config(executable)],
            }),
            ..Default::default()
        }
        .into(),
        "loop" => LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "loop".into(),
            version: "1".into(),
            interval_ms: 60000,
            configurations: vec![config(executable)],
            initial: Arc::new(|_| Ok(json!({}))),
            progress: None,
            advance: advance(false),
            read_output: None,
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            delegation: None,
        }
        .into(),
        _ => WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: kind.into(),
            version: "1".into(),
            configurations: vec![config(executable)],
            initial: Arc::new(|_| Ok(json!({}))),
            progress: None,
            advance: advance(kind == "direct"),
            read_output: None,
            delegation: None,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            timeout_ms: None,
        }
        .into(),
    }
}
fn server(
    dir: &Path,
    kind: &str,
    window: u64,
    script: &Arc<Script>,
    policy: &Arc<Policy>,
    executable: bool,
) -> AgentServer {
    let calls = policy.clone();
    let credentials = policy.clone();
    let material_len = if window == 30000 { 9000 } else { 6000 };
    AgentServer::create(ServerOptions{data_dir:dir.into(),channels:vec![channel(kind,executable)],providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":window,"maxOutputTokens":200}]})],
        mcp_sources: Vec::new(), registered_tools:if executable{vec![ToolDefinition{name:"fetch".into(),description:"Read".into(),parameters:json!({"type":"object"}),parse:None,execute:Arc::new(move |_|{calls.executions.fetch_add(1,Ordering::SeqCst);Box::pin(async move{Ok(json!("x".repeat(material_len)))})}),to_model:Some(Arc::new(|value|Ok(value.as_str().unwrap().into()))),sources:vec!["source".into()],replay:Replay::Safe}]}else{vec![]},
        authorize:policy.auth(),resolve_credential:Arc::new(move|_,_|{credentials.credentials.fetch_add(1,Ordering::SeqCst);Ok("secret".into())}),protocol:Some(script.clone())}).unwrap()
}
async fn open(owner: &AgentServer, kind: &str, id: &str) -> Arc<Session> {
    owner
        .create_session(kind, id, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap()
}
async fn done(session: &Arc<Session>, id: &str, content: &str) {
    let submission = session.submit(id, content).unwrap();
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
fn refs(session: &Session) -> Vec<String> {
    session.activity(Default::default()).unwrap()["requests"]
        .as_array()
        .unwrap()
        .iter()
        .map(|request| request["requestRef"].as_str().unwrap().into())
        .collect()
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
        .map(|row| serde_json::from_str(row).unwrap())
        .collect()
}
fn records(dir: &Path, kind: &str, id: &str) -> BTreeMap<String, Value> {
    rows(dir, kind, id)
        .iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
        .map(|change| {
            (
                change["id"].as_str().unwrap().into(),
                change["value"].clone(),
            )
        })
        .collect()
}
fn write_rows(dir: &Path, kind: &str, id: &str, rows: Vec<Value>) {
    std::fs::write(
        path(dir, kind, id),
        rows.into_iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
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
    write_rows(dir, kind, id, rows);
}
fn error(session: &Session, reference: &str, code: &str, status: u16) {
    let error = session.context(reference).unwrap_err();
    assert_eq!((error.code.as_str(), error.status), (code, status));
}
fn metadata(policy: &Policy) {
    let reads = policy.reads.lock().unwrap();
    assert_eq!(reads.len(), 2);
    for read in reads.iter() {
        assert_eq!(read["sources"], json!([]));
        assert!(read.get("model").is_none() && read.get("tool").is_none());
    }
}
fn expected(session: &Session, reference: &str, saved: &Value, seq: Value) -> Value {
    let basis = &saved["contextBudget"];
    let remaining = basis["contextTokens"].as_u64().unwrap().saturating_sub(
        basis["estimatedInputTokens"].as_u64().unwrap()
            + basis["reservedOutputTokens"].as_u64().unwrap()
            + basis["headroomTokens"].as_u64().unwrap(),
    );
    json!({"sessionId":session.session_id(),"requestRef":reference,"commitSeq":seq,"model":saved["model"],"contextTokens":basis["contextTokens"],"estimatedInputTokens":basis["estimatedInputTokens"],"reservedOutputTokens":basis["reservedOutputTokens"],"headroomTokens":basis["headroomTokens"],"remainingInputTokens":remaining})
}

#[tokio::test]
async fn activity_refs_from_actual_four_kinds_and_direct_requests_read_only_frozen_numbers() {
    let _serial = SERIAL.lock().await;
    for kind in ["gen", "chat", "direct", "flow", "loop"] {
        let dir = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let id = uuid::Uuid::new_v4().to_string();
        let owner = server(dir.path(), kind, 20000, &script, &policy, true);
        let session = open(&owner, kind, &id).await;
        script.push(if matches!(kind, "flow" | "loop") {
            call("end", json!({"done":true}))
        } else {
            answer()
        });
        done(&session, "r1", "private🙂").await;
        let references = refs(&session);
        assert_eq!(references.len(), 1);
        let reference = &references[0];
        let saved = records(dir.path(), kind, &id);
        let request = &saved[&format!("request:{reference}")];
        let seq = rows(dir.path(), kind, &id).last().unwrap()["seq"].clone();
        let before = bytes(dir.path(), kind, &id);
        let calls = script.calls.load(Ordering::SeqCst);
        let credentials = policy.credentials.load(Ordering::SeqCst);
        let executions = policy.executions.load(Ordering::SeqCst);
        policy.clear();
        let value = session.context(reference).unwrap();
        assert_eq!(value, expected(&session, reference, request, seq));
        assert_ne!(value["estimatedInputTokens"], 999);
        metadata(&policy);
        assert_eq!(bytes(dir.path(), kind, &id), before);
        assert_eq!(script.calls.load(Ordering::SeqCst), calls);
        assert_eq!(policy.credentials.load(Ordering::SeqCst), credentials);
        assert_eq!(policy.executions.load(Ordering::SeqCst), executions);
        owner.close().await;
        // Redeployed tools can disappear from the executable surface. Context
        // metadata has no source or artifact dependency and no catalog rebind.
        let owner = server(dir.path(), kind, 90000, &script, &policy, false);
        let cold = open(&owner, kind, &id).await;
        assert_eq!(cold.context(reference).unwrap(), value);
        assert_eq!(bytes(dir.path(), kind, &id), before);
        owner.close().await;
    }
}

#[tokio::test]
async fn basic_denial_hides_known_and_unknown_final_revoke_unknown_and_close_never_deliver() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(dir.path(), "gen", 20000, &script, &policy, false);
    let session = open(&owner, "gen", &id).await;
    script.push(answer());
    done(&session, "r1", "private").await;
    let reference = refs(&session).pop().unwrap();
    for (mode, code, status) in [(1, "forbidden", 403), (2, "authorization-unavailable", 503)] {
        policy.mode.store(mode, Ordering::SeqCst);
        error(&session, &reference, code, status);
        error(&session, "unknown opaque ref", code, status);
    }
    policy.clear();
    error(&session, "", "invalid-context-scope", 400);
    assert!(policy.reads.lock().unwrap().is_empty());
    policy.mode.store(0, Ordering::SeqCst);
    error(&session, "unknown opaque ref", "request-not-found", 404);
    for (mode, code, status) in [(1, "forbidden", 403), (2, "authorization-unavailable", 503)] {
        let inner = policy.clone();
        let later = policy.clone();
        *policy.action.lock().unwrap() = Some(Box::new(move || {
            *inner.action.lock().unwrap() = Some(Box::new(move || {
                later.mode.store(mode, Ordering::SeqCst);
            }));
        }));
        error(&session, &reference, code, status);
        policy.mode.store(0, Ordering::SeqCst);
    }
    let before = bytes(dir.path(), "gen", &id);
    let runtime = tokio::runtime::Handle::current();
    let inner = policy.clone();
    *policy.action.lock().unwrap() = Some(Box::new(move || {
        *inner.action.lock().unwrap() = Some(Box::new(move || {
            let (send, recv) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                runtime.block_on(owner.close());
                send.send(()).unwrap();
            });
            recv.recv_timeout(WAIT).unwrap();
        }));
    }));
    error(&session, &reference, "session-closed", 503);
    assert_eq!(bytes(dir.path(), "gen", &id), before);
}

#[tokio::test]
async fn reentrant_append_rewind_keeps_original_physical_request_and_commit_seq() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(dir.path(), "chat", 20000, &script, &policy, false);
    let session = open(&owner, "chat", &id).await;
    script.push(answer());
    done(&session, "z", "private").await;
    let reference = refs(&session).pop().unwrap();
    let old = session.context(&reference).unwrap();
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let branch = points["branch"]["branchId"].as_str().unwrap().to_owned();
    let head = points["branch"]["head"].as_str().unwrap().to_owned();
    let weak = Arc::downgrade(&session);
    script.push(answer());
    *policy.action.lock().unwrap() = Some(Box::new(move || {
        let session = weak.upgrade().unwrap();
        session.view().unwrap();
        session.rewind("context-b", &point, &branch, &head).unwrap();
        session.submit("a", "new private").unwrap();
    }));
    assert_eq!(session.context(&reference).unwrap(), old);
    let submission = session.submit("a", "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let newer = session.context(&reference).unwrap();
    assert!(newer["commitSeq"].as_u64() > old["commitSeq"].as_u64());
    let mut expected = old;
    expected["commitSeq"] = newer["commitSeq"].clone();
    assert_eq!(newer, expected);
    owner.close().await;
    let owner = server(dir.path(), "chat", 90000, &script, &policy, false);
    let cold = open(&owner, "chat", &id).await;
    assert_eq!(cold.context(&reference).unwrap(), newer);
    owner.close().await;
}

#[tokio::test]
async fn cold_legacy_partial_budget_no_attempt_and_numeric_corruption_are_distinct() {
    let _serial = SERIAL.lock().await;
    for (basis, output, expected_values, corrupt) in [
        (
            Value::Null,
            json!(200),
            json!([null, null, 200, null, null]),
            false,
        ),
        (
            json!({}),
            json!(200),
            json!([null, null, 200, null, null]),
            false,
        ),
        (
            json!({"contextTokens":1000.0,"estimatedInputTokens":1e0,"reservedOutputTokens":null,"headroomTokens":0.0}),
            json!(200.0),
            json!([1000, 1, 200, 0, 799]),
            false,
        ),
        (
            json!({"contextTokens":1,"estimatedInputTokens":(1_u64 << 53) - 1,"reservedOutputTokens":200,"headroomTokens":(1_u64 << 53) - 1}),
            json!(200),
            json!([1, (1_u64 << 53) - 1, 200, (1_u64 << 53) - 1, 0]),
            false,
        ),
        (
            json!({"reservedOutputTokens":201}),
            json!(200),
            Value::Null,
            true,
        ),
        (
            json!({"reservedOutputTokens":200}),
            json!(-1),
            Value::Null,
            true,
        ),
        (
            json!({"estimatedInputTokens":1.5}),
            json!(200),
            Value::Null,
            true,
        ),
        (
            json!({"headroomTokens":true}),
            json!(200),
            Value::Null,
            true,
        ),
        (json!({"contextTokens":0}), json!(200), Value::Null, true),
        (json!([]), json!(200), Value::Null, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let id = uuid::Uuid::new_v4().to_string();
        let owner = server(dir.path(), "gen", 20000, &script, &policy, false);
        let session = open(&owner, "gen", &id).await;
        script.push(answer());
        done(&session, "r1", "private").await;
        let reference = refs(&session).pop().unwrap();
        owner.close().await;
        mutate(
            dir.path(),
            "gen",
            &id,
            &format!("request:{reference}"),
            |request| {
                request["contextBudget"] = basis.clone();
                request["maxOutputTokens"] = output.clone();
                request.as_object_mut().unwrap().remove("messages");
            },
        );
        let mut data = rows(dir.path(), "gen", &id);
        for row in &mut data {
            row["changes"]
                .as_array_mut()
                .unwrap()
                .retain(|change| !change["id"].as_str().unwrap().starts_with("attempt:"));
        }
        write_rows(dir.path(), "gen", &id, data);
        let owner = server(dir.path(), "gen", 90000, &script, &policy, false);
        let cold = open(&owner, "gen", &id).await;
        let before = bytes(dir.path(), "gen", &id);
        if corrupt {
            error(&cold, &reference, "corrupt-session", 503);
        } else {
            let view = cold.context(&reference).unwrap();
            assert_eq!(
                json!([
                    view["contextTokens"],
                    view["estimatedInputTokens"],
                    view["reservedOutputTokens"],
                    view["headroomTokens"],
                    view["remainingInputTokens"]
                ]),
                expected_values
            );
        }
        assert_eq!(bytes(dir.path(), "gen", &id), before);
        owner.close().await;
    }
}

#[tokio::test]
async fn corrupt_request_full_owner_and_summary_axes_are_checked_without_attempt_aggregation() {
    let _serial = SERIAL.lock().await;
    for fault in ["ref", "input", "turn", "conversation", "summary"] {
        let dir = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let id = uuid::Uuid::new_v4().to_string();
        let owner = server(dir.path(), "gen", 20000, &script, &policy, false);
        let session = open(&owner, "gen", &id).await;
        script.push(answer());
        done(&session, "r1", "private").await;
        let reference = refs(&session).pop().unwrap();
        let response = session.response(&reference).unwrap();
        owner.close().await;
        mutate(
            dir.path(),
            "gen",
            &id,
            &format!("request:{reference}"),
            |request| match fault {
                "ref" => request["requestRef"] = json!("other"),
                "input" => request["owner"]["submissionId"] = json!("other"),
                "turn" => request["owner"]["turnId"] = json!("missing"),
                "conversation" => {
                    request["owner"]["conversationKey"] = json!("conversation:missing")
                }
                _ => request["summaryFor"] = json!(reference),
            },
        );
        let before = bytes(dir.path(), "gen", &id);
        let owner = server(dir.path(), "gen", 20000, &script, &policy, false);
        let opened = owner
            .create_session("gen", &id, json!({"namespace":"test","id":"alice"}), None)
            .await;
        let (owner, cold) = if fault == "ref" {
            let failure = opened
                .err()
                .expect("canonical requestRef mismatch must reject open");
            assert_eq!(
                (failure.code.as_str(), failure.status),
                ("corrupt-session", 503)
            );
            assert_eq!(
                bytes(dir.path(), "gen", &id),
                before,
                "no truncation for {fault}"
            );
            owner.close().await;
            assert_eq!(bytes(dir.path(), "gen", &id), before);

            // A complete old logical value has neither canonical result nor
            // attempt reference. Restore its body from this actual response,
            // preserving the corrupt request metadata for the context reader.
            mutate(
                dir.path(),
                "gen",
                &id,
                &format!("request:{reference}"),
                |request| {
                    assert!(request.get("resultBody").is_none());
                    request.as_object_mut().unwrap().remove("result");
                },
            );
            let mut restored = 0;
            let mut data = rows(dir.path(), "gen", &id);
            for row in &mut data {
                for change in row["changes"].as_array_mut().unwrap() {
                    if change["id"] == format!("attempt:{reference}:1") {
                        let attempt = &mut change["value"];
                        if attempt["status"] != "succeeded" {
                            continue;
                        }
                        assert_eq!(attempt["responseRef"], reference);
                        attempt.as_object_mut().unwrap().remove("responseRef");
                        for field in ["text", "blocks", "stop"] {
                            attempt[field] = response[field].clone();
                        }
                        restored += 1;
                    }
                }
            }
            assert_eq!(restored, 1);
            write_rows(dir.path(), "gen", &id, data);
            let owner = server(dir.path(), "gen", 20000, &script, &policy, false);
            let before = bytes(dir.path(), "gen", &id);
            let cold = open(&owner, "gen", &id).await;
            assert_eq!(bytes(dir.path(), "gen", &id), before);
            (owner, cold)
        } else {
            (
                owner,
                opened.unwrap_or_else(|failure| panic!("{fault} open: {failure:?}")),
            )
        };
        let before = bytes(dir.path(), "gen", &id);
        let seq = rows(dir.path(), "gen", &id).last().unwrap()["seq"].clone();
        policy.clear();
        policy.mode.store(1, Ordering::SeqCst);
        error(&cold, &reference, "forbidden", 403);
        policy.mode.store(0, Ordering::SeqCst);
        error(&cold, &reference, "corrupt-session", 503);
        metadata(&policy);
        assert_eq!(
            bytes(dir.path(), "gen", &id),
            before,
            "query writes for {fault}"
        );
        assert_eq!(rows(dir.path(), "gen", &id).last().unwrap()["seq"], seq);
        owner.close().await;
    }
}

#[tokio::test]
async fn child_ask_and_shared_turn_requests_keep_original_complete_owner() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(dir.path(), "child", 20000, &script, &policy, true);
    let session = open(&owner, "child", &id).await;
    script.lane(
        "Main lane",
        Box::new(|_| {
            call(
                "conversation_create",
                json!({"key":"worker","target":"probe"}),
            )
        }),
    );
    script.lane(
        "Main lane",
        Box::new(|_| call("conversation_observe", json!({"wait":true}))),
    );
    script.lane("Main lane",Box::new(|request|{let message=request["payload"]["messages"].as_array().unwrap().iter().find(|message|message["role"]=="tool"&&message["name"]=="conversation_create").unwrap();let receipt:Value=serde_json::from_str(message["content"].as_str().unwrap()).unwrap();call("conversation_message",json!({"mode":"ask","conversationId":receipt["conversationId"],"content":"explain"}))}));
    script.lane("Main lane", Box::new(|_| answer()));
    script.lane(
        "Child lane",
        Box::new(|_| call("end", json!({"done":true}))),
    );
    script.lane("Child lane", Box::new(|_| answer()));
    done(&session, "original", "private").await;
    let saved = records(dir.path(), "child", &id);
    let references = refs(&session);
    assert!(
        saved
            .values()
            .any(|value| value["origin"] == "child-interactive")
    );
    assert!(saved.values().any(|value| value["purpose"] == "ask"));
    for reference in &references {
        session.context(reference).unwrap();
    }
    owner.close().await;
    let owner = server(dir.path(), "child", 90000, &script, &policy, false);
    let cold = open(&owner, "child", &id).await;
    for reference in &references {
        cold.context(reference).unwrap();
    }
    owner.close().await;
    let id = uuid::Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let owner = server(dir.path(), "chat", 20000, &script, &policy, false);
    let session = open(&owner, "chat", &id).await;
    let first = script.held(answer());
    let second = script.held(answer());
    let main = session.submit("canonical", "one").unwrap();
    entered(&first).await;
    let steer = session.steer("shared", "two").unwrap();
    first.release.notify_one();
    entered(&second).await;
    let active = refs(&session);
    for reference in &active {
        session.context(reference).unwrap();
    }
    second.release.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, main.wait()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, steer.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let saved = records(dir.path(), "chat", &id);
    assert!(
        saved
            .iter()
            .filter(|(key, _)| key.starts_with("request:"))
            .all(|(_, value)| value["owner"]["submissionId"] == "canonical")
    );
    for reference in active {
        session.context(&reference).unwrap();
    }
    owner.close().await;
}

#[tokio::test]
async fn recovery_replaces_investigation_root_but_old_request_budget_keeps_original_owner() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(dir.path(), "flow", 20000, &script, &policy, true);
    let session = open(&owner, "flow", &id).await;
    script.push(call("fetch", json!({})));
    let held = script.held(call("end", json!({"done":true})));
    session.submit("r1", "private").unwrap();
    entered(&held).await;
    let references = refs(&session);
    let old = references
        .iter()
        .map(|reference| (reference.clone(), session.context(reference).unwrap()))
        .collect::<Vec<_>>();
    let before = records(dir.path(), "flow", &id);
    let root = before
        .iter()
        .find(|(key, _)| key.starts_with("conversation:investigation:"))
        .unwrap();
    let root_key = root.0.clone();
    let old_turn = root.1["turnId"].clone();
    owner.close().await;
    let owner = server(dir.path(), "flow", 20000, &script, &policy, true);
    let cold = open(&owner, "flow", &id).await;
    script.push(call("end", json!({"done":true})));
    owner.recover().unwrap();
    let done = cold.submit("r1", "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, done.wait()).await.unwrap()["status"],
        "completed"
    );
    cold.when_idle().await.unwrap();
    let saved = records(dir.path(), "flow", &id);
    assert_ne!(saved[&root_key]["turnId"], old_turn);
    for (reference, mut expected) in old {
        let actual = cold.context(&reference).unwrap();
        expected["commitSeq"] = actual["commitSeq"].clone();
        assert_eq!(actual, expected);
    }
    owner.close().await;
}

#[tokio::test]
async fn old_loop_round_metadata_is_physical_and_context_never_reads_the_clock() {
    let _serial = SERIAL.lock().await;
    let instant = Arc::new(AtomicI64::new(1_767_261_600_000));
    let ticks = Arc::new(AtomicUsize::new(0));
    type Wake = Box<dyn FnOnce() + Send>;
    let wakes = Arc::new(Mutex::new(Vec::<Wake>::new()));
    let time = instant.clone();
    let clock_reads = ticks.clone();
    let timers = wakes.clone();
    use_clock(Arc::new(Clock::new(
        move || {
            clock_reads.fetch_add(1, Ordering::SeqCst);
            time.load(Ordering::SeqCst)
        },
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
    let owner = server(dir.path(), "loop", 20000, &script, &policy, true);
    let session = open(&owner, "loop", &id).await;
    script.push(call("end", json!({"round":1})));
    done(&session, "first", "private").await;
    let reference = refs(&session).pop().unwrap();
    let old = session.context(&reference).unwrap();
    script.push(call("end", json!({"round":2})));
    instant.fetch_add(60000, Ordering::SeqCst);
    wakes.lock().unwrap().pop().unwrap()();
    let rid = format!("loop-{}", instant.load(Ordering::SeqCst));
    let next = session.submit(&rid, "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, next.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let count = ticks.load(Ordering::SeqCst);
    let actual = session.context(&reference).unwrap();
    assert_eq!(ticks.load(Ordering::SeqCst), count);
    let mut expected = old;
    expected["commitSeq"] = actual["commitSeq"].clone();
    assert_eq!(actual, expected);
    let before = bytes(dir.path(), "loop", &id);
    owner.close().await;
    let owner = server(dir.path(), "loop", 90000, &script, &policy, false);
    let cold = open(&owner, "loop", &id).await;
    assert_eq!(cold.context(&reference).unwrap(), actual);
    assert_eq!(bytes(dir.path(), "loop", &id), before);
    owner.close().await;
}

#[tokio::test]
async fn context_has_no_artifact_source_or_attempt_dependency_after_cold_redeployment() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(dir.path(), "chat", 30000, &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push(call("fetch", json!({})));
    script.push(answer());
    done(&session, "r1", "private").await;
    let references = refs(&session);
    let saved = records(dir.path(), "chat", &id);
    let artifact = saved
        .values()
        .find_map(|value| value["evidence"]["artifactRef"].as_str())
        .expect("real large evidence artifact")
        .to_owned();
    let original = references
        .iter()
        .map(|reference| (reference.clone(), session.context(reference).unwrap()))
        .collect::<Vec<_>>();
    owner.close().await;
    // Disposable test-owned artifact only; metadata must never open this file.
    std::fs::remove_file(
        dir.path()
            .join("chat")
            .join(format!("{id}.artifacts"))
            .join(format!("{artifact}.json")),
    )
    .unwrap();
    mutate(dir.path(), "chat", &id, "session", |session| {
        session.as_object_mut().unwrap().remove("toolSources");
    });
    let owner = server(dir.path(), "chat", 90000, &script, &policy, false);
    let cold = open(&owner, "chat", &id).await;
    let before = bytes(dir.path(), "chat", &id);
    let calls = script.calls.load(Ordering::SeqCst);
    let credentials = policy.credentials.load(Ordering::SeqCst);
    let executions = policy.executions.load(Ordering::SeqCst);
    for (reference, expected) in original {
        policy.clear();
        assert_eq!(cold.context(&reference).unwrap(), expected);
        metadata(&policy);
    }
    assert_eq!(bytes(dir.path(), "chat", &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls);
    assert_eq!(policy.credentials.load(Ordering::SeqCst), credentials);
    assert_eq!(policy.executions.load(Ordering::SeqCst), executions);
    owner.close().await;
}

#[tokio::test]
async fn real_summary_and_replacement_keep_independent_numbers_and_original_summary_owner() {
    let _serial = SERIAL.lock().await;
    let dir = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(dir.path(), "chat", 6000, &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push(call("fetch", json!({})));
    script.push(json!({"type":"result","text":"a".repeat(6000),"stop":"stop"}));
    done(&session, "first", "constraint").await;
    let summary = [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|heading| format!("{heading}\n无记录"))
    .join("\n");
    script.push(json!({"type":"result","text":summary,"stop":"stop"}));
    script.push(answer());
    done(&session, "second", &"u".repeat(6000)).await;
    let saved = records(dir.path(), "chat", &id);
    let compaction = saved
        .iter()
        .find(|(key, _)| key.starts_with("compaction:"))
        .unwrap()
        .1;
    let mut estimates = Vec::new();
    for key in ["source", "summary", "replacement"] {
        let reference = compaction[key].as_str().unwrap();
        let request = &saved[&format!("request:{reference}")];
        let value = session.context(reference).unwrap();
        assert_eq!(
            value["estimatedInputTokens"],
            request["contextBudget"]["estimatedInputTokens"]
        );
        estimates.push(value["estimatedInputTokens"].clone());
    }
    assert_ne!(estimates[0], estimates[1]);
    assert_ne!(estimates[0], estimates[2]);
    let before = bytes(dir.path(), "chat", &id);
    owner.close().await;
    let owner = server(dir.path(), "chat", 90000, &script, &policy, false);
    let cold = open(&owner, "chat", &id).await;
    for key in ["source", "summary", "replacement"] {
        cold.context(compaction[key].as_str().unwrap()).unwrap();
    }
    assert_eq!(bytes(dir.path(), "chat", &id), before);
    owner.close().await;
}
