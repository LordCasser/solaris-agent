//! Public response delivery: real execution, immutable history and current reads.
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Clock, Decision, Delegation, Error,
    GenerationChannel, InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay,
    ServerOptions, Session, ToolDefinition, WorkflowChannel, WorkflowConfiguration, use_clock,
};
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(8);
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
type Action = Box<dyn FnOnce() + Send>;
type Reply = Box<dyn FnOnce(&Value) -> Value + Send>;
#[derive(Default)]
struct Gate {
    entered: Notify,
    release: Notify,
}
struct Step {
    reply: Reply,
    gate: Option<Arc<Gate>>,
}
#[derive(Default)]
struct Script {
    steps: Mutex<VecDeque<Step>>,
    lanes: Mutex<BTreeMap<String, VecDeque<Step>>>,
    calls: AtomicUsize,
    wait_for_observe: Mutex<Option<PathBuf>>,
}
impl Script {
    fn push(&self, result: Value) {
        self.dynamic(Box::new(move |_| result));
    }
    fn dynamic(&self, reply: Reply) {
        self.steps
            .lock()
            .unwrap()
            .push_back(Step { reply, gate: None });
    }
    fn lane(&self, name: &str, reply: Reply) {
        self.lanes
            .lock()
            .unwrap()
            .entry(name.into())
            .or_default()
            .push_back(Step { reply, gate: None });
    }
    fn held(&self, result: Value) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        self.steps.lock().unwrap().push_back(Step {
            reply: Box::new(move |_| result),
            gate: Some(gate.clone()),
        });
        gate
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let wait_for_observe = self.wait_for_observe.lock().unwrap().clone();
        if request["payload"]["messages"][0]["content"]
            .as_str()
            .is_some_and(|s| s.contains("Child lane"))
        {
            if let Some(file) = wait_for_observe {
                tokio::time::timeout(WAIT, async {
                    loop {
                        if records(&rows(&file)).values().any(|v| {
                            v["name"] == "conversation_observe" && v["status"] == "running"
                        }) {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                *self.wait_for_observe.lock().unwrap() = None;
            }
        }
        let step = {
            let mut lanes = self.lanes.lock().unwrap();
            if lanes.is_empty() {
                self.steps
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("unexpected sampling")
            } else {
                let prefix = request["payload"]["messages"][0]["content"]
                    .as_str()
                    .unwrap();
                let lane = lanes
                    .keys()
                    .find(|key| prefix.contains(key.as_str()))
                    .cloned()
                    .expect("unexpected lane");
                lanes
                    .get_mut(&lane)
                    .unwrap()
                    .pop_front()
                    .expect("unexpected lane sampling")
            }
        };
        let result = (step.reply)(&request);
        Ok(Box::pin(async_stream::stream! {
            if let Some(gate) = step.gate {
                gate.entered.notify_one();
                tokio::time::timeout(WAIT, gate.release.notified()).await.unwrap();
            }
            yield Ok(result);
        }))
    }
}
#[derive(Default)]
struct Policy {
    mode: AtomicU8,
    reads: Mutex<Vec<Value>>,
    action: Mutex<Option<Action>>,
    models: AtomicUsize,
    producers: AtomicUsize,
    credentials: AtomicUsize,
    executions: AtomicUsize,
    business: AtomicUsize,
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
            let mode = policy.mode.load(Ordering::SeqCst);
            if mode == 1 {
                return Decision::Deny;
            }
            if mode == 2 {
                return Decision::Unknown;
            }
            if access.get("model").is_some() {
                let count = policy.models.fetch_add(1, Ordering::SeqCst);
                if mode == 3 || mode == 5 && count > 0 {
                    return Decision::Deny;
                }
                if mode == 4 {
                    return Decision::Unknown;
                }
            }
            if access["tool"]["name"] == "fetch" {
                let count = policy.producers.fetch_add(1, Ordering::SeqCst);
                if mode == 6 || mode == 8 && count > 0 {
                    return Decision::Deny;
                }
                if mode == 7 {
                    return Decision::Unknown;
                }
            }
            if mode == 9 && access["sources"] != json!([]) && access.get("tool").is_none() {
                return Decision::Deny;
            }
            Decision::Allow
        })
    }
    fn clear(&self) {
        self.reads.lock().unwrap().clear();
        self.models.store(0, Ordering::SeqCst);
        self.producers.store(0, Ordering::SeqCst);
    }
}
fn answer() -> Value {
    json!({"type":"result","text":"答🙂","blocks":[{"type":"reasoning","text":"original reasoning"},{"type":"text","text":"答"},{"type":"reasoning","text":"next"},{"type":"text","text":"🙂"}],"stop":"stop"})
}
fn call(name: &str, args: Value) -> Value {
    json!({"type":"result","text":"declared","stop":"tools","toolCalls":[{"id":"p0","name":name,"arguments":args.to_string()}]})
}
fn summary() -> Value {
    let content = [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|h| format!("{h}\n无记录"))
    .join("\n");
    json!({"type":"result","text":content,"stop":"stop"})
}
fn configuration(executable: bool) -> WorkflowConfiguration {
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
fn channel(kind: &str, executable: bool, policy: &Arc<Policy>) -> Channel {
    let business = policy.clone();
    let direct = kind == "direct";
    let advance: Advance = Arc::new(move |_, ctx| {
        business.business.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if direct {
                let text = ctx.request("one", "probe", Some("host material")).await?;
                ctx.finish(json!(text))
            } else {
                let result = ctx
                    .investigate("one", "probe", Some("original investigation"))
                    .await?;
                ctx.finish(result)
            }
        })
    });
    match kind {
        "gen" => GenerationChannel {
            name: kind.into(),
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
                targets: vec![configuration(executable)],
            }),
            ..Default::default()
        }
        .into(),
        "loop" => LoopChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: kind.into(),
            version: "1".into(),
            interval_ms: 3_600_000,
            configurations: vec![configuration(executable)],
            initial: Arc::new(|_| Ok(json!({}))),
            progress: None,
            advance,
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
            configurations: vec![{
                let mut root = configuration(executable);
                root.instructions = "Main lane".into();
                root
            }],
            initial: Arc::new(|_| Ok(json!({}))),
            progress: None,
            advance,
            read_output: None,
            delegation: (kind == "flow-child").then(|| Delegation {
                max_generation: 1,
                max_children: 2,
                targets: vec![configuration(executable)],
            }),
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            timeout_ms: None,
        }
        .into(),
    }
}
struct Fixture {
    dir: tempfile::TempDir,
    id: String,
    kind: &'static str,
    script: Arc<Script>,
    policy: Arc<Policy>,
}
impl Fixture {
    fn new(kind: &'static str) -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            id: uuid::Uuid::new_v4().to_string(),
            kind,
            script: Arc::new(Script::default()),
            policy: Arc::new(Policy::default()),
        }
    }
    fn file(&self) -> PathBuf {
        self.dir
            .path()
            .join(self.kind)
            .join(format!("{}.jsonl", self.id))
    }
    fn server(&self, executable: bool, window: u64) -> AgentServer {
        let executions = self.policy.clone();
        let credentials = self.policy.clone();
        AgentServer::create(ServerOptions { data_dir:self.dir.path().into(),channels:vec![channel(self.kind,executable,&self.policy)],
            providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":window,"maxOutputTokens":200}]})],
            mcp_sources: Vec::new(), registered_tools:if executable {vec![ToolDefinition {name:"fetch".into(),description:"Read".into(),parameters:json!({"type":"object"}),parse:Some(Arc::new(|args|{let mut args=args.clone();args["normalized"]=json!(true);Ok(args)})),execute:Arc::new(move |_|{executions.executions.fetch_add(1,Ordering::SeqCst);Box::pin(async{Ok(json!("x".repeat(6000)))})}),to_model:Some(Arc::new(|v|Ok(v.as_str().unwrap().into()))),sources:vec!["original-notes".into()],replay:Replay::Safe}]} else {vec![]},
            authorize:self.policy.auth(),resolve_credential:Arc::new(move|_,_|{credentials.credentials.fetch_add(1,Ordering::SeqCst);Ok("secret".into())}),protocol:Some(self.script.clone()) }).unwrap()
    }
    async fn open(&self, server: &AgentServer) -> Arc<Session> {
        server
            .create_session(
                self.kind,
                &self.id,
                json!({"namespace":"test","id":"owner"}),
                None,
            )
            .await
            .unwrap()
    }
    fn rows(&self) -> Vec<Value> {
        rows(&self.file())
    }
    fn records(&self) -> BTreeMap<String, Value> {
        records(&self.rows())
    }
    fn bytes(&self) -> Vec<u8> {
        std::fs::read(self.file()).unwrap()
    }
    fn counters(&self) -> (usize, usize, usize, usize) {
        (
            self.script.calls.load(Ordering::SeqCst),
            self.policy.credentials.load(Ordering::SeqCst),
            self.policy.executions.load(Ordering::SeqCst),
            self.policy.business.load(Ordering::SeqCst),
        )
    }
    fn mutate(&self, key: &str, mut edit: impl FnMut(&mut Value)) {
        let mut rows = self.rows();
        for row in &mut rows {
            for change in row["changes"].as_array_mut().unwrap() {
                if change["id"] == key {
                    edit(&mut change["value"]);
                }
            }
        }
        std::fs::write(
            self.file(),
            rows.into_iter()
                .map(|r| format!("{r}\n"))
                .collect::<String>(),
        )
        .unwrap();
    }
}
fn rows(file: &Path) -> Vec<Value> {
    std::fs::read_to_string(file)
        .unwrap()
        .lines()
        .map(|r| serde_json::from_str(r).unwrap())
        .collect()
}
fn records(rows: &[Value]) -> BTreeMap<String, Value> {
    rows.iter()
        .flat_map(|r| r["changes"].as_array().unwrap())
        .map(|c| (c["id"].as_str().unwrap().into(), c["value"].clone()))
        .collect()
}
fn refs(session: &Session) -> Vec<String> {
    session.activity(Default::default()).unwrap()["requests"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["requestRef"].as_str().unwrap().into())
        .collect()
}
async fn done(session: &Arc<Session>, id: &str) {
    let result = tokio::time::timeout(WAIT, session.submit(id, "original input").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(result["status"], "completed", "{result}");
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
}
async fn entered(gate: &Gate) {
    tokio::time::timeout(WAIT, gate.entered.notified())
        .await
        .unwrap();
}
fn error(session: &Session, reference: &str, code: &str, status: u16) {
    let error = session.response(reference).unwrap_err();
    assert_eq!((error.code.as_str(), error.status), (code, status));
}
fn assert_original(session: &Session, reference: &str, expected: &Value) -> Value {
    let value = session.response(reference).unwrap();
    assert_eq!(value.as_object().unwrap().len(), 7);
    assert_eq!(value["sessionId"], session.session_id());
    assert_eq!(value["requestRef"], reference);
    assert_eq!(value["model"], "prov/text");
    assert_eq!(value["text"], expected["text"]);
    assert_eq!(value["stop"], expected["stop"]);
    let blocks = expected.get("blocks").cloned().unwrap_or_else(|| {
        if expected["text"] == "" {
            json!([])
        } else {
            json!([{"type":"text","text":expected["text"]}])
        }
    });
    assert_eq!(value["blocks"], blocks);
    value
}

#[tokio::test]
async fn activity_refs_from_four_kinds_and_direct_deliver_original_blocks_without_side_effects() {
    let _serial = SERIAL.lock().await;
    for kind in ["gen", "chat", "direct", "flow", "loop"] {
        let f = Fixture::new(kind);
        let server = f.server(true, 20000);
        let session = f.open(&server).await;
        let expected = if matches!(kind, "flow" | "loop") {
            call("end", json!({"done":true}))
        } else {
            answer()
        };
        f.script.push(expected.clone());
        done(&session, "r1").await;
        let reference = refs(&session).pop().unwrap();
        let before = f.bytes();
        let counters = f.counters();
        f.policy.clear();
        let value = assert_original(&session, &reference, &expected);
        assert_eq!(value["commitSeq"], f.rows().last().unwrap()["seq"]);
        let reads = f.policy.reads.lock().unwrap();
        assert_eq!(reads.len(), 4);
        assert!(reads[0].get("model").is_none() && reads[2].get("model").is_none());
        for index in [1, 3] {
            assert_eq!(reads[index]["model"], "prov/text");
            assert_eq!(reads[index]["sources"], json!([]));
            assert!(reads[index].get("tool").is_none());
        }
        drop(reads);
        assert_eq!(before, f.bytes());
        assert_eq!(counters, f.counters());
        server.close().await;
    }
}
#[tokio::test]
async fn original_model_denial_unknown_and_second_pass_withdrawal_stop_delivery() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new("gen");
    let server = f.server(false, 20000);
    let session = f.open(&server).await;
    f.script.push(answer());
    done(&session, "r1").await;
    let reference = refs(&session).pop().unwrap();
    let before = f.bytes();
    let counters = f.counters();
    for (mode, code, status, count) in [
        (3, "forbidden", 403, 2),
        (4, "authorization-unavailable", 503, 2),
        (5, "forbidden", 403, 4),
    ] {
        f.policy.clear();
        f.policy.mode.store(mode, Ordering::SeqCst);
        error(&session, &reference, code, status);
        assert_eq!(f.policy.reads.lock().unwrap().len(), count);
    }
    assert_eq!(before, f.bytes());
    assert_eq!(counters, f.counters());
    server.close().await;
}
#[tokio::test]
async fn basic_read_precedes_unknown_and_empty_ref_precedes_life_without_authorization() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new("gen");
    let server = f.server(false, 20000);
    let session = f.open(&server).await;
    for (mode, code, status) in [
        (1, "forbidden", 403),
        (2, "authorization-unavailable", 503),
        (0, "response-not-found", 404),
    ] {
        f.policy.clear();
        f.policy.mode.store(mode, Ordering::SeqCst);
        error(&session, "unknown opaque ref", code, status);
        assert_eq!(f.policy.reads.lock().unwrap().len(), 1);
    }
    f.policy.clear();
    error(&session, "", "response-not-found", 404);
    assert!(f.policy.reads.lock().unwrap().is_empty());
    server.close().await;
    error(&session, "", "response-not-found", 404);
    error(&session, "unknown", "session-closed", 503);
    assert!(f.policy.reads.lock().unwrap().is_empty());
}
#[tokio::test]
async fn absent_and_null_result_never_fall_back_to_pending_attempts() {
    let _serial = SERIAL.lock().await;
    for null in [false, true] {
        let f = Fixture::new("gen");
        let server = f.server(false, 20000);
        let session = f.open(&server).await;
        let gate = f.script.held(answer());
        session.submit("r1", "input").unwrap();
        entered(&gate).await;
        let reference = refs(&session).pop().unwrap();
        error(&session, &reference, "response-not-found", 404);
        server.close().await;
        if null {
            f.mutate(&format!("request:{reference}"), |r| {
                r["result"] = Value::Null
            });
        }
        let server = f.server(false, 20000);
        let cold = f.open(&server).await;
        let before = f.bytes();
        error(&cold, &reference, "response-not-found", 404);
        assert_eq!(before, f.bytes());
        server.close().await;
    }
}
#[tokio::test]
async fn producer_reads_use_saved_sources_prepared_and_recheck_current_grants() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new("chat");
    let server = f.server(true, 20000);
    let session = f.open(&server).await;
    f.script.push(call("fetch", json!({"resource":"old"})));
    f.script.push(answer());
    done(&session, "r1").await;
    let reference = refs(&session).pop().unwrap();
    let before = f.bytes();
    let counters = f.counters();
    for (mode, code, status) in [
        (6, "forbidden", 403),
        (7, "authorization-unavailable", 503),
        (8, "forbidden", 403),
    ] {
        f.policy.clear();
        f.policy.mode.store(mode, Ordering::SeqCst);
        error(&session, &reference, code, status);
        let reads = f.policy.reads.lock().unwrap();
        let actual = reads
            .iter()
            .filter(|r| r["tool"]["name"] == "fetch")
            .collect::<Vec<_>>();
        assert_eq!(actual.len(), if mode == 8 { 2 } else { 1 });
        for read in actual {
            assert_eq!(read["sources"], json!(["original-notes"]));
            assert_eq!(
                read["tool"]["arguments"],
                json!({"resource":"old","normalized":true})
            );
        }
    }
    assert_eq!(before, f.bytes());
    assert_eq!(counters, f.counters());
    server.close().await;
}
#[tokio::test]
async fn prepared_reference_sources_only_denial_precedes_missing_artifact() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new("chat");
    let server = f.server(true, 100000);
    let session = f.open(&server).await;
    f.script
        .push(call("fetch", json!({"large":"a".repeat(70000)})));
    f.script.push(answer());
    done(&session, "r1").await;
    let reference = refs(&session).pop().unwrap();
    let saved = f.records();
    let prepared = &saved
        .values()
        .find(|v| v["name"] == "fetch" && v["prepared"].is_object())
        .unwrap()["prepared"];
    let artifact = f
        .dir
        .path()
        .join("chat")
        .join(format!("{}.artifacts", f.id))
        .join(format!(
            "{}.json",
            prepared["preparedRef"].as_str().unwrap()
        ));
    // A disposable tool artifact is deliberately absent. Body attachment codec does not own it.
    std::fs::remove_file(&artifact).unwrap();
    f.policy.clear();
    f.policy.mode.store(9, Ordering::SeqCst);
    error(&session, &reference, "forbidden", 403);
    assert!(
        f.policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .all(|r| r["tool"]["name"] != "fetch")
    );
    f.policy.mode.store(0, Ordering::SeqCst);
    error(&session, &reference, "corrupt-session", 503);
    server.close().await;
}
#[tokio::test]
async fn cold_read_survives_removal_of_original_tools_and_model_catalog_entry() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new("chat");
    let server = f.server(true, 20000);
    let session = f.open(&server).await;
    f.script.push(call("fetch", json!({})));
    f.script.push(answer());
    done(&session, "r1").await;
    let reference = refs(&session).pop().unwrap();
    let expected = assert_original(&session, &reference, &answer());
    server.close().await;
    // Rebind the channel declaration to an entirely different current model;
    // the server still opens the historical request with its original full key.
    let credentials = f.policy.clone();
    let mut current = channel("chat", false, &f.policy);
    if let Channel::Interactive(config) = &mut current {
        config.model = "new/current".into();
    }
    let server=AgentServer::create(ServerOptions {data_dir:f.dir.path().into(),channels:vec![current],providers:vec![json!({"id":"new","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"current","contextTokens":20000,"maxOutputTokens":200}]})],mcp_sources: Vec::new(), registered_tools:vec![],authorize:f.policy.auth(),resolve_credential:Arc::new(move|_,_|{credentials.credentials.fetch_add(1,Ordering::SeqCst);panic!("cold read credentials")}),protocol:Some(f.script.clone())}).unwrap();
    let cold = f.open(&server).await;
    let before = f.bytes();
    let counts = f.counters();
    f.policy.clear();
    assert_eq!(cold.response(&reference).unwrap(), expected);
    assert_eq!(before, f.bytes());
    assert_eq!(counts, f.counters());
    assert_eq!(f.policy.producers.load(Ordering::SeqCst), 2);
    server.close().await;
}
/// Physical text of a canonical result: the disk row stores only blocks and stop.
fn result_text(result: &Value) -> String {
    match result.get("text").and_then(Value::as_str) {
        Some(text) => text.to_owned(),
        None => result["blocks"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|block| block["type"] == "text")
            .filter_map(|block| block["text"].as_str())
            .collect(),
    }
}
/// One real pre-F11 revision: no private source and no nested response references.
///
/// Both arrived with the same increment, so the older shape kept complete bodies and pairing
/// but no reference for the codec to resolve. A target whose basis is absent or whose identity
/// no longer matches cannot carry an explicit reference at all, so model that state the way the
/// writer would have: restore every body from the canonical result and drop the reference.
/// Leaving the reference on a source-less target would instead fabricate a record the writer
/// always rejects, which never reaches the read-path distinction this test is about.
fn legacy_revision(
    saved: &BTreeMap<String, Value>,
    key: &str,
    reference: &str,
    damaged: &Value,
) -> Vec<Value> {
    let result = &saved[&format!("request:{reference}")]["result"];
    let text = result_text(result);
    let mut request = damaged.clone();
    for message in request["messages"].as_array_mut().into_iter().flatten() {
        if message.get("responseRef").is_some() {
            message["content"] = json!(text);
            message["blocks"] = result["blocks"].clone();
            message.as_object_mut().unwrap().remove("responseRef");
        }
    }
    let mut changes = vec![json!({"id":key,"value":request})];
    for (id, value) in saved {
        if value.get("responseRef").and_then(Value::as_str) != Some(reference) {
            continue;
        }
        let mut revised = value.clone();
        let object = revised.as_object_mut().unwrap();
        object.remove("responseRef");
        if id.starts_with("turn:") {
            object.insert("output".into(), json!(text));
        } else if id.starts_with("attempt:") {
            object.insert("text".into(), json!(text));
            object.insert("blocks".into(), result["blocks"].clone());
        } else {
            object.insert("content".into(), json!(text));
            object.insert("blocks".into(), result["blocks"].clone());
        }
        changes.push(json!({"id":id,"value":revised}));
    }
    changes
}
#[tokio::test]
async fn missing_and_corrupt_history_basis_remain_distinct_behind_base_and_model_reads() {
    let _serial = SERIAL.lock().await;
    for fault in [
        "missing",
        "null",
        "shape",
        "upper",
        "future",
        "branch",
        "head",
        "cid",
        "key",
        "payload",
        "summary-range",
    ] {
        let f = Fixture::new("chat");
        let server = f.server(false, 20000);
        let session = f.open(&server).await;
        f.script.push(answer());
        done(&session, "r1").await;
        let reference = refs(&session).pop().unwrap();
        server.close().await;
        let key = format!("request:{reference}");
        let pristine = f.rows();
        let original = records(&pristine)[&key].clone();
        f.mutate(&key, |r| match fault {
            "missing" => {
                r.as_object_mut().unwrap().remove("historySource");
            }
            "null" => r["historySource"] = Value::Null,
            "shape" => r["historySource"]["extra"] = json!(true),
            "upper" => r["historySource"]["untilCommit"] = json!(0),
            "future" => r["historySource"]["untilCommit"] = json!(999999),
            "branch" => r["historySource"]["branchId"] = json!("missing"),
            "head" => r["historySource"]["head"] = json!("missing"),
            "cid" => r["historySource"]["conversationId"] = json!("other"),
            "key" => r["historySource"]["conversationKey"] = json!("conversation:missing"),
            "payload" => r["messages"][1]["content"] = json!("different"),
            _ => r["historySource"]["range"] = json!({"from":0,"to":1}),
        });
        let saved = f.records();
        let damaged = saved[&key].clone();
        // The private source is the revision's identity. An absent, null or re-identified basis
        // cannot carry an explicit reference at all, so the writer refuses that shape outright.
        let writer_rejects = damaged["historySource"].as_object().is_none_or(|basis| {
            basis.get("conversationKey") != original["historySource"].get("conversationKey")
                || basis.get("conversationId") != original["historySource"].get("conversationId")
        });
        if writer_rejects {
            // Prove the writer really refuses it before modelling the older revision.
            let probed = f.server(false, 20000);
            let refusal = match probed
                .create_session(
                    f.kind,
                    &f.id,
                    json!({"namespace":"test","id":"owner"}),
                    None,
                )
                .await
            {
                Ok(_) => panic!("{fault}: a reference on a source-less basis must be rejected"),
                Err(refusal) => refusal,
            };
            assert_eq!(
                refusal.code, "corrupt-session",
                "{fault}: a reference on a source-less basis is rejected"
            );
            probed.close().await;
            // Commit the shape the writer would have produced: complete bodies, no reference.
            // The rejected in-place edit is discarded, so the file only ever holds a state the
            // writer accepts.
            let mut data = pristine.clone();
            let seq = data.last().unwrap()["seq"].as_u64().unwrap() + 1;
            data.push(json!({"version":1,"seq":seq,
                "changes":legacy_revision(&records(&pristine), &key, &reference, &damaged)}));
            std::fs::write(
                f.file(),
                data.iter()
                    .map(|row| format!("{row}\n"))
                    .collect::<String>(),
            )
            .unwrap();
        }
        let server = f.server(false, 20000);
        let cold = f.open(&server).await;
        f.policy.mode.store(1, Ordering::SeqCst);
        error(&cold, &reference, "forbidden", 403);
        f.policy.mode.store(3, Ordering::SeqCst);
        error(&cold, &reference, "forbidden", 403);
        f.policy.clear();
        f.policy.mode.store(0, Ordering::SeqCst);
        error(
            &cold,
            &reference,
            if fault == "missing" {
                "authorization-unavailable"
            } else {
                "corrupt-session"
            },
            503,
        );
        assert_eq!(f.policy.reads.lock().unwrap().len(), 2);
        server.close().await;
    }
}
#[tokio::test]
async fn malformed_budget_and_attempts_do_not_change_complete_original_response() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new("gen");
    let server = f.server(false, 20000);
    let session = f.open(&server).await;
    f.script.push(answer());
    done(&session, "r1").await;
    let reference = refs(&session).pop().unwrap();
    let expected = assert_original(&session, &reference, &answer());
    server.close().await;
    f.mutate(&format!("request:{reference}"), |r| {
        r["contextBudget"] = json!({"contextTokens":false});
        r["maxOutputTokens"] = json!(-1);
        r["messages"] = json!({"invalid":true});
    });
    let mut data = f.rows();
    for row in &mut data {
        for change in row["changes"].as_array_mut().unwrap() {
            if change["id"].as_str().unwrap().starts_with("attempt:") {
                change["value"]["usage"] = json!(false);
            }
        }
    }
    std::fs::write(
        f.file(),
        data.into_iter()
            .map(|r| format!("{r}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let server = f.server(false, 90000);
    let cold = f.open(&server).await;
    let before = f.bytes();
    assert_eq!(cold.response(&reference).unwrap(), expected);
    assert_eq!(f.bytes(), before);
    server.close().await;
}
#[tokio::test]
async fn callback_append_and_rewind_keep_original_physical_snapshot() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new("chat");
    let server = f.server(false, 20000);
    let session = f.open(&server).await;
    f.script.push(answer());
    done(&session, "A1").await;
    let reference = refs(&session).pop().unwrap();
    let old = session.response(&reference).unwrap();
    let points = session.safe_points(None, None, Some(200)).unwrap();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let branch = points["branch"]["branchId"].as_str().unwrap().to_owned();
    let head = points["branch"]["head"].as_str().unwrap().to_owned();
    let weak = Arc::downgrade(&session);
    f.script.push(answer());
    *f.policy.action.lock().unwrap() = Some(Box::new(move || {
        let session = weak.upgrade().unwrap();
        let runtime = tokio::runtime::Handle::current();
        let (send, recv) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _entered = runtime.enter();
            session.view().unwrap();
            session
                .rewind("during-response", &point, &branch, &head)
                .unwrap();
            session.submit("B1", "later private").unwrap();
            send.send(()).unwrap();
        });
        recv.recv_timeout(WAIT)
            .expect("callback must not hold SessionState lock");
    }));
    assert_eq!(session.response(&reference).unwrap(), old);
    let submission = session.submit("B1", "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let newer = session.response(&reference).unwrap();
    let mut expected = old;
    expected["commitSeq"] = newer["commitSeq"].clone();
    assert_eq!(newer, expected);
    server.close().await;
}
#[tokio::test]
async fn synchronous_callback_close_at_every_delivery_check_never_delivers_or_deadlocks() {
    let _serial = SERIAL.lock().await;
    for at in 1..=4 {
        let f = Fixture::new("gen");
        let server = f.server(false, 20000);
        let session = f.open(&server).await;
        f.script.push(answer());
        done(&session, "r1").await;
        let reference = refs(&session).pop().unwrap();
        let before = f.bytes();
        let calls = Arc::new(AtomicUsize::new(0));
        fn close_at(
            policy: &Arc<Policy>,
            calls: Arc<AtomicUsize>,
            at: usize,
            server: AgentServer,
            runtime: tokio::runtime::Handle,
        ) {
            let next = policy.clone();
            *policy.action.lock().unwrap() = Some(Box::new(move || {
                if calls.fetch_add(1, Ordering::SeqCst) + 1 == at {
                    let (send, recv) = std::sync::mpsc::channel();
                    std::thread::spawn(move || {
                        runtime.block_on(server.close());
                        send.send(()).unwrap();
                    });
                    recv.recv_timeout(WAIT)
                        .expect("authorization callback held state lock");
                } else {
                    close_at(&next, calls, at, server, runtime);
                }
            }));
        }
        close_at(
            &f.policy,
            calls.clone(),
            at,
            server,
            tokio::runtime::Handle::current(),
        );
        error(&session, &reference, "session-closed", 503);
        assert_eq!(calls.load(Ordering::SeqCst), at);
        assert_eq!(before, f.bytes());
    }
}
#[tokio::test]
async fn summary_replacement_and_second_rolling_summary_read_only_original_ranges() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new("flow");
    let server = f.server(true, 6000);
    let session = f.open(&server).await;
    for _ in 0..3 {
        f.script.push(call("fetch", json!({"part":"first"})));
    }
    f.script.push(summary());
    for _ in 0..2 {
        f.script.push(call("fetch", json!({"part":"second"})));
    }
    f.script.push(summary());
    f.script.push(call("end", json!({"done":true})));
    done(&session, "A1").await;
    let saved = f.records();
    let summaries = saved
        .iter()
        .filter(|(key, value)| key.starts_with("request:") && value["purpose"] == "summary")
        .collect::<Vec<_>>();
    assert_eq!(summaries.len(), 2);
    let before = f.bytes();
    let counts = f.counters();
    for (key, request) in &summaries {
        let reference = key.strip_prefix("request:").unwrap();
        assert_original(&session, reference, &summary());
        assert!(request["historySource"]["range"].is_object());
    }
    for (key, request) in saved
        .iter()
        .filter(|(key, value)| key.starts_with("request:") && value.get("replaces").is_some())
    {
        let reference = key.strip_prefix("request:").unwrap();
        let result = session.response(reference).unwrap();
        assert_eq!(result["model"], request["model"]);
    }
    assert_eq!(before, f.bytes());
    assert_eq!(counts, f.counters());
    server.close().await;
    let server = f.server(false, 90000);
    let cold = f.open(&server).await;
    for (key, _) in summaries {
        assert_original(&cold, key.strip_prefix("request:").unwrap(), &summary());
    }
    assert_eq!(before, f.bytes());
    server.close().await;
}
#[tokio::test]
async fn old_request_uses_original_conversation_after_recovery_replaces_same_root_key() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new("flow");
    let server = f.server(true, 20000);
    let session = f.open(&server).await;
    f.script.push(call("fetch", json!({})));
    let gate = f.script.held(call("end", json!({"done":true})));
    session.submit("r1", "original").unwrap();
    entered(&gate).await;
    let saved = f.records();
    let reference = saved
        .iter()
        .find(|(k, v)| k.starts_with("request:") && v["result"].is_object())
        .unwrap()
        .0
        .strip_prefix("request:")
        .unwrap()
        .to_owned();
    let old = session.response(&reference).unwrap();
    let root = saved
        .iter()
        .find(|(k, _)| k.starts_with("conversation:investigation:"))
        .unwrap();
    let key = root.0.clone();
    let cid = root.1["conversationId"].clone();
    server.close().await;
    let server = f.server(true, 20000);
    let cold = f.open(&server).await;
    f.script.push(call("end", json!({"done":true})));
    server.recover().unwrap();
    let result = cold.submit("r1", "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, result.wait()).await.unwrap()["status"],
        "completed"
    );
    cold.when_idle().await.unwrap();
    assert_ne!(f.records()[&key]["conversationId"], cid);
    let value = cold.response(&reference).unwrap();
    let mut expected = old;
    expected["commitSeq"] = value["commitSeq"].clone();
    assert_eq!(value, expected);
    server.close().await;
}
#[tokio::test]
async fn child_and_ask_results_keep_sender_owner_and_are_readable_before_own_receipt() {
    let _serial = SERIAL.lock().await;
    for kind in ["child", "flow-child"] {
        let f = Fixture::new(kind);
        let server = f.server(true, 20000);
        let session = f.open(&server).await;
        f.script.lane(
            "Main lane",
            Box::new(|_| {
                call(
                    "conversation_create",
                    json!({"key":"one","target":"probe","material":"target material"}),
                )
            }),
        );
        f.script.lane(
            "Main lane",
            Box::new(|_| call("conversation_observe", json!({"wait":true}))),
        );
        f.script.lane("Main lane",Box::new(|request|{
            let receipt=request["payload"]["messages"].as_array().unwrap().iter().find(|m|m["role"]=="tool"&&m["name"]=="conversation_create").unwrap();
            let receipt:Value=serde_json::from_str(receipt["content"].as_str().unwrap()).unwrap();
            call("conversation_message",json!({"mode":"ask","conversationId":receipt["conversationId"],"content":"explain target"}))
        }));
        f.script.lane(
            "Main lane",
            Box::new(move |_| {
                if kind == "child" {
                    answer()
                } else {
                    call("end", json!({"done":true}))
                }
            }),
        );
        f.script.lane(
            "Child lane",
            Box::new(|_| call("fetch", json!({"resource":"target"}))),
        );
        f.script.lane(
            "Child lane",
            Box::new(|_| call("end", json!({"done":true}))),
        );
        f.script.lane("Child lane", Box::new(|_| answer()));
        done(&session, "r1").await;
        let saved = f.records();
        let (key, ask) = saved
            .iter()
            .find(|(k, v)| k.starts_with("request:") && v["purpose"] == "ask")
            .unwrap();
        let reference = key.strip_prefix("request:").unwrap().to_owned();
        assert_ne!(
            ask["owner"]["conversationKey"],
            ask["historySource"]["conversationKey"]
        );
        for child in saved.iter().filter(|(k, v)| {
            k.starts_with("request:")
                && v["origin"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("child-"))
        }) {
            session
                .response(child.0.strip_prefix("request:").unwrap())
                .unwrap();
        }
        f.policy.clear();
        assert_original(&session, &reference, &answer());
        assert_eq!(f.policy.producers.load(Ordering::SeqCst), 2);
        f.policy.clear();
        f.policy.mode.store(6, Ordering::SeqCst);
        error(&session, &reference, "forbidden", 403);
        f.policy.mode.store(0, Ordering::SeqCst);
        server.close().await;
        let data = f.rows();
        let adopted = data
            .iter()
            .find(|row| {
                row["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["id"] == key.as_str() && c["value"]["result"].is_object())
            })
            .unwrap()["seq"]
            .as_u64()
            .unwrap();
        // An exact real committed prefix at adoption, before the tool receives
        // its answer. No synthetic call/evidence is inserted into this history.
        let prefix = data
            .into_iter()
            .filter(|r| r["seq"].as_u64().unwrap() <= adopted)
            .collect::<Vec<_>>();
        assert!(
            records(&prefix)
                .values()
                .all(|v| v["name"] != "conversation_message" || v["status"] != "succeeded")
        );
        std::fs::write(
            f.file(),
            prefix
                .into_iter()
                .map(|r| format!("{r}\n"))
                .collect::<String>(),
        )
        .unwrap();
        let server = f.server(false, 90000);
        let cold = f.open(&server).await;
        let before = f.bytes();
        let counts = f.counters();
        f.policy.clear();
        assert_original(&cold, &reference, &answer());
        assert_eq!(f.policy.producers.load(Ordering::SeqCst), 2);
        assert_eq!(before, f.bytes());
        assert_eq!(counts, f.counters());
        server.close().await;
    }
}

#[tokio::test]
async fn reverse_child_ask_reads_parent_closed_prefix_without_open_observe_tail() {
    let _serial = SERIAL.lock().await;
    for kind in ["child", "flow-child"] {
        let f = Fixture::new(kind);
        let server = f.server(true, 20000);
        let session = f.open(&server).await;
        *f.script.wait_for_observe.lock().unwrap() = Some(f.file());
        f.script.lane(
            "Main lane",
            Box::new(|_| call("conversation_create", json!({"key":"one","target":"probe"}))),
        );
        f.script.lane(
            "Main lane",
            Box::new(|_| call("conversation_observe", json!({"wait":true}))),
        );
        f.script.lane("Main lane", Box::new(|_| answer()));
        f.script.lane(
            "Main lane",
            Box::new(move |_| {
                if kind == "child" {
                    answer()
                } else {
                    call("end", json!({"done":true}))
                }
            }),
        );
        let file = f.file();
        f.script.lane("Child lane",Box::new(move |_|{
            let data=records(&rows(&file));let parent=data.iter().find(|(k,_)|if kind=="child" {k.as_str()=="conversation:main"}else{k.starts_with("conversation:investigation:")}).unwrap().1;
            call("conversation_message",json!({"mode":"ask","conversationId":parent["conversationId"],"content":"explain parent"}))
        }));
        f.script.lane(
            "Child lane",
            Box::new(|_| call("end", json!({"done":true}))),
        );
        done(&session, "r1").await;
        let saved = f.records();
        let (key, ask) = saved
            .iter()
            .find(|(k, v)| k.starts_with("request:") && v["purpose"] == "ask")
            .unwrap();
        assert!(
            ask["owner"]["conversationKey"]
                .as_str()
                .unwrap()
                .starts_with("conversation:child:")
        );
        assert!(!ask["messages"].to_string().contains("conversation_observe"));
        let before = f.bytes();
        let counters = f.counters();
        f.policy.clear();
        assert_original(&session, key.strip_prefix("request:").unwrap(), &answer());
        assert!(
            f.policy
                .reads
                .lock()
                .unwrap()
                .iter()
                .all(|r| r["tool"]["name"] != "conversation_observe")
        );
        assert_eq!(before, f.bytes());
        assert_eq!(counters, f.counters());
        server.close().await;
    }
}

#[tokio::test]
async fn original_tool_source_snapshot_is_required_even_after_tool_removal() {
    let _serial = SERIAL.lock().await;
    for fault in ["missing", "undeclared", "malformed"] {
        let f = Fixture::new("chat");
        let server = f.server(true, 20000);
        let session = f.open(&server).await;
        f.script.push(call("fetch", json!({})));
        f.script.push(answer());
        done(&session, "r1").await;
        let reference = refs(&session).pop().unwrap();
        server.close().await;
        f.mutate("session", |saved| match fault {
            "missing" => {
                saved.as_object_mut().unwrap().remove("toolSources");
            }
            "undeclared" => {
                saved["toolSources"]
                    .as_object_mut()
                    .unwrap()
                    .remove("fetch");
            }
            _ => saved["toolSources"]["fetch"] = json!(false),
        });
        let server = f.server(false, 90000);
        let cold = f.open(&server).await;
        let before = f.bytes();
        let counts = f.counters();
        f.policy.clear();
        error(
            &cold,
            &reference,
            if fault == "malformed" {
                "corrupt-session"
            } else {
                "authorization-unavailable"
            },
            503,
        );
        assert_eq!(f.policy.reads.lock().unwrap().len(), 2);
        assert_eq!(before, f.bytes());
        assert_eq!(counts, f.counters());
        server.close().await;
    }
}

#[tokio::test]
async fn large_response_uses_journal_logical_snapshot_without_reopening_body_attachment() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new("gen");
    let server = f.server(false, 90000);
    let session = f.open(&server).await;
    let expected = json!({"type":"result","text":"大🙂".repeat(6000),"blocks":[{"type":"reasoning","text":"思考".repeat(4000)},{"type":"text","text":"大🙂".repeat(6000)}],"stop":"stop"});
    f.script.push(expected.clone());
    done(&session, "r1").await;
    let reference = refs(&session).pop().unwrap();
    let saved = f.records();
    let artifact = saved[&format!("request:{reference}")]["resultBody"]["artifactRef"]
        .as_str()
        .unwrap();
    let file = f
        .dir
        .path()
        .join("gen")
        .join(format!("{}.artifacts", f.id))
        .join(format!("{artifact}.json"));
    let before = f.bytes();
    let counts = f.counters();
    std::fs::remove_file(file).unwrap();
    assert_original(&session, &reference, &expected);
    assert_eq!(before, f.bytes());
    assert_eq!(counts, f.counters());
    server.close().await;
}

#[tokio::test]
async fn response_reads_never_consult_host_clock() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new("gen");
    let server = f.server(false, 20000);
    let session = f.open(&server).await;
    f.script.push(answer());
    done(&session, "r1").await;
    let reference = refs(&session).pop().unwrap();
    use_clock(Arc::new(Clock::new(
        || panic!("response read clock"),
        |_, _| panic!("response read timer"),
    )));
    struct Restore;
    impl Drop for Restore {
        fn drop(&mut self) {
            use_clock(Arc::new(Clock::system()));
        }
    }
    let restore = Restore;
    assert_original(&session, &reference, &answer());
    drop(restore);
    server.close().await;
}
