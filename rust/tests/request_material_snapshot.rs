//! Freeze the actual conversation history basis in the original request batch.
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Decision, Error, GenerationChannel,
    InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay, ServerOptions, Session,
    ToolDefinition, WorkflowChannel, WorkflowConfiguration,
};
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;

const WAIT: Duration = Duration::from_secs(8);
type Action = Box<dyn FnOnce() + Send>;
#[derive(Default)]
struct Policy(Mutex<Option<Action>>);
impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = self.clone();
        Arc::new(move |access| {
            if access["action"] == "read" {
                let action = policy.0.lock().unwrap().take();
                if let Some(action) = action {
                    action();
                }
            }
            Decision::Allow
        })
    }
}
struct Script {
    outcomes: Mutex<VecDeque<Result<Value, Error>>>,
    wire: Mutex<Vec<Value>>,
    started: Semaphore,
}
impl Default for Script {
    fn default() -> Self {
        Self {
            outcomes: Mutex::new(VecDeque::new()),
            wire: Mutex::new(Vec::new()),
            started: Semaphore::new(0),
        }
    }
}
impl Script {
    fn push(&self, value: Value) {
        self.outcomes.lock().unwrap().push_back(Ok(value));
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.wire.lock().unwrap().push(request);
        self.started.add_permits(1);
        match self.outcomes.lock().unwrap().pop_front() {
            Some(outcome) => Ok(Box::pin(futures_util::stream::once(async move { outcome }))),
            None => Ok(Box::pin(futures_util::stream::pending())),
        }
    }
}
fn text(content: &str) -> Value {
    json!({"type":"result","text":content,"stop":"stop"})
}
fn call(name: &str) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"p0","name":name,"arguments":"{}"}]})
}
fn summary() -> String {
    [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|heading| format!("{heading}\n无记录"))
    .join("\n")
}
fn channel(kind: &str) -> Channel {
    let advance: Advance = if kind == "direct" {
        Arc::new(|_, ctx| {
            Box::pin(async move {
                let result = ctx.request("one", "probe", Some("host material")).await?;
                ctx.finish(json!(result))
            })
        })
    } else {
        Arc::new(|_, ctx| {
            Box::pin(async move {
                let result = ctx
                    .investigate("one", "probe", Some("original investigation constraint"))
                    .await?;
                ctx.finish(result)
            })
        })
    };
    let configurations = vec![WorkflowConfiguration {
        name: "probe".into(),
        model: "prov/text".into(),
        max_output_tokens: Some(150),
        tools: Some(vec!["fetch".into()]),
        end: Some(json!({"type":"object"})),
        ..Default::default()
    }];
    match kind {
        "gen" => GenerationChannel {
            name: kind.into(),
            version: "1".into(),
            model: "prov/text".into(),
            max_output_tokens: Some(150),
            ..Default::default()
        }
        .into(),
        "chat" => InteractiveChannel {
            name: kind.into(),
            version: "1".into(),
            model: "prov/text".into(),
            max_output_tokens: Some(150),
            tools: Some(vec!["fetch".into()]),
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
            configurations,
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
            configurations,
            initial: Arc::new(|_| Ok(json!({}))),
            progress: None,
            advance,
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
    credentials: &Arc<AtomicUsize>,
) -> AgentServer {
    let credentials = credentials.clone();
    AgentServer::create(ServerOptions {
        data_dir:dir.into(), channels:vec![channel(kind)],
        providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},
            "models":[{"id":"text","wireModelId":"wire-text","contextTokens":window,"maxOutputTokens":200}]})],
        mcp_sources: Vec::new(), registered_tools:vec![ToolDefinition { name:"fetch".into(), description:"Read material".into(),
            parameters:json!({"type":"object"}), parse:None,
            execute:Arc::new(|_|Box::pin(async { Ok(json!("x".repeat(6000))) })),
            to_model:Some(Arc::new(|value|Ok(value.as_str().unwrap().into()))), sources:vec!["notes".into()], replay:Replay::Safe }],
        authorize:policy.authorize(), resolve_credential:Arc::new(move|_,_| {
            credentials.fetch_add(1,Ordering::SeqCst); Ok("secret".into())
        }), protocol:Some(script.clone()),
    }).unwrap()
}
struct Fixture {
    dir: tempfile::TempDir,
    script: Arc<Script>,
    policy: Arc<Policy>,
    credentials: Arc<AtomicUsize>,
    id: String,
}
impl Fixture {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            script: Arc::new(Script::default()),
            policy: Arc::new(Policy::default()),
            credentials: Arc::new(AtomicUsize::new(0)),
            id: uuid::Uuid::new_v4().to_string(),
        }
    }
    fn server(&self, kind: &str, window: u64) -> AgentServer {
        server(
            self.dir.path(),
            kind,
            window,
            &self.script,
            &self.policy,
            &self.credentials,
        )
    }
    fn file(&self, kind: &str) -> PathBuf {
        self.dir
            .path()
            .join(kind)
            .join(format!("{}.jsonl", self.id))
    }
    async fn open(&self, owner: &AgentServer, kind: &str) -> Arc<Session> {
        owner
            .create_session(
                kind,
                &self.id,
                json!({"namespace":"test","id":"owner"}),
                None,
            )
            .await
            .unwrap()
    }
}
async fn done(session: &Arc<Session>, id: &str, content: &str) -> Value {
    let input = session.submit(id, content).unwrap();
    let result = tokio::time::timeout(WAIT, input.wait()).await.unwrap();
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    result
}
fn rows(path: &Path) -> Vec<Value> {
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect()
}
fn records(rows: &[Value]) -> BTreeMap<String, Value> {
    rows.iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
        .map(|change| {
            (
                change["id"].as_str().unwrap().into(),
                change["value"].clone(),
            )
        })
        .collect()
}
/// One real pre-F11 revision: no private source and no nested response references.
///
/// Both arrived with the same increment, so the older shape has complete bodies and pairing but
/// no reference to resolve. A record committed before this revision still resolves against the
/// source saved at its own physical commit, so model that shape as one later revision instead of
/// rewriting the earlier rows into a state that never existed (references whose target has no
/// saved source).
fn legacy(candidate: &BTreeMap<String, Value>, id: &str, value: &Value) -> Option<Value> {
    let text = |reference: &str| {
        let result = &candidate[&format!("request:{reference}")]["result"];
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
    };
    let mut revised = value.clone();
    if id.starts_with("request:") {
        revised.as_object_mut()?.remove("historySource");
        for message in revised["messages"].as_array_mut().into_iter().flatten() {
            let Some(reference) = message
                .get("responseRef")
                .and_then(Value::as_str)
                .map(|reference| reference.to_owned())
            else {
                continue;
            };
            message["content"] = json!(text(&reference));
            message["blocks"] =
                candidate[&format!("request:{reference}")]["result"]["blocks"].clone();
            message.as_object_mut().unwrap().remove("responseRef");
        }
        return Some(revised);
    }
    let reference = revised
        .get("responseRef")
        .and_then(Value::as_str)
        .map(|reference| reference.to_owned())?;
    match id {
        _ if id.starts_with("message:") => {
            revised["content"] = json!(text(&reference));
            revised["blocks"] =
                candidate[&format!("request:{reference}")]["result"]["blocks"].clone();
        }
        _ if id.starts_with("attempt:") => {
            revised["text"] = json!(text(&reference));
            revised["blocks"] =
                candidate[&format!("request:{reference}")]["result"]["blocks"].clone();
        }
        _ if id.starts_with("turn:") => revised["output"] = json!(text(&reference)),
        _ => return None,
    }
    revised.as_object_mut().unwrap().remove("responseRef");
    Some(revised)
}
fn first_requests(rows: &[Value]) -> BTreeMap<String, (u64, Value)> {
    let mut result = BTreeMap::new();
    for row in rows {
        for change in row["changes"].as_array().unwrap() {
            let key = change["id"].as_str().unwrap();
            if key.starts_with("request:") {
                result
                    .entry(key.into())
                    .or_insert((row["seq"].as_u64().unwrap(), change["value"].clone()));
            }
        }
    }
    result
}
fn basis(rows: &[Value], upper: u64, key: &str) -> Value {
    let prefix = rows
        .iter()
        .filter(|row| row["seq"].as_u64().unwrap() <= upper)
        .cloned()
        .collect::<Vec<_>>();
    let saved = records(&prefix);
    let current = saved.get("current");
    json!({"branchId":current.map(|value|&value["branchId"]),"head":current.map(|value|&value["head"]),
        "untilCommit":upper,"conversationKey":key,"conversationId":saved[key]["conversationId"]})
}
fn assert_basis(rows: &[Value], born: u64, request: &Value) {
    let source = &request["historySource"];
    let upper = source["untilCommit"]
        .as_u64()
        .expect("historySource must be frozen in its first batch");
    assert!(upper < born);
    let key = request["owner"]["conversationKey"].as_str().unwrap();
    assert_eq!(*source, basis(rows, upper, key));
    assert_eq!(source.as_object().unwrap().len(), 5);
}
fn assert_wire(script: &Script) {
    for request in script.wire.lock().unwrap().iter() {
        assert!(request.get("historySource").is_none());
        assert!(request["payload"].get("historySource").is_none());
        assert!(request["payload"].get("contextBudget").is_none());
        assert_eq!(request["payload"]["model"], "wire-text");
    }
}

#[tokio::test]
async fn actual_main_workflow_and_loop_answers_freeze_their_first_history_snapshot() {
    for kind in ["chat", "flow", "loop"] {
        let f = Fixture::new();
        let owner = f.server(kind, 20000);
        let session = f.open(&owner, kind).await;
        f.script.push(if kind == "chat" {
            text("answer")
        } else {
            call("end")
        });
        assert_eq!(
            done(&session, "r1", "original input").await["status"],
            "completed"
        );
        let data = rows(&f.file(kind));
        let first = first_requests(&data);
        assert_eq!(first.len(), 1);
        let (born, request) = first.values().next().unwrap();
        assert_basis(&data, *born, request);
        let preceding = data
            .iter()
            .filter(|row| row["seq"].as_u64().unwrap() < *born)
            .last()
            .unwrap()["seq"]
            .clone();
        assert_eq!(request["historySource"]["untilCommit"], preceding);
        if kind == "loop" {
            assert!(request["historySource"]["branchId"].is_null());
            assert!(request["historySource"]["head"].is_null());
        }
        assert_eq!(f.credentials.load(Ordering::SeqCst), 1);
        assert_wire(&f.script);
        let saved = records(&data);
        assert_eq!(
            saved
                .keys()
                .filter(|key| key.starts_with("request:"))
                .count(),
            1
        );
        owner.close().await;
    }
}

#[tokio::test]
async fn generation_and_direct_workflow_keep_source_absent() {
    for kind in ["gen", "direct"] {
        let f = Fixture::new();
        let owner = f.server(kind, 20000);
        let session = f.open(&owner, kind).await;
        f.script.push(text("answer"));
        assert_eq!(
            done(&session, "r1", "host material").await["status"],
            "completed"
        );
        for (_, request) in first_requests(&rows(&f.file(kind))).values() {
            assert!(request.get("historySource").is_none());
        }
        assert_wire(&f.script);
        assert_eq!(f.credentials.load(Ordering::SeqCst), 1);
        owner.close().await;
    }
}

#[tokio::test]
async fn authorization_reentry_appends_after_snapshot_without_moving_source_or_payload() {
    let f = Fixture::new();
    let owner = f.server("chat", 20000);
    let session = f.open(&owner, "chat").await;
    f.script.push(text("first"));
    assert_eq!(
        done(&session, "r1", "original").await["status"],
        "completed"
    );
    let capture = Arc::new(Mutex::new(None));
    let observed = capture.clone();
    let file = f.file("chat");
    let weak = Arc::downgrade(&session);
    *f.policy.0.lock().unwrap() = Some(Box::new(move || {
        let before = rows(&file);
        let upper = before.last().unwrap()["seq"].as_u64().unwrap();
        *observed.lock().unwrap() = Some(basis(&before, upper, "conversation:main"));
        let (send, receive) = std::sync::mpsc::sync_channel(1);
        let worker = std::thread::spawn(move || {
            weak.upgrade()
                .unwrap()
                .steer("during-read", "later-only-material")
                .unwrap();
            send.send(()).unwrap();
        });
        receive
            .recv_timeout(WAIT)
            .expect("read authorization must not hold state lock");
        worker.join().unwrap();
    }));
    f.script.push(text("candidate before steer"));
    f.script.push(text("final"));
    assert_eq!(
        done(&session, "r2", "before callback").await["status"],
        "completed"
    );
    let data = rows(&f.file("chat"));
    let first = first_requests(&data);
    let mut requests = first
        .values()
        .filter(|(_, request)| request["owner"]["submissionId"] == "r2")
        .collect::<Vec<_>>();
    requests.sort_by_key(|(born, _)| born);
    assert_eq!(requests.len(), 2);
    let (born, request) = requests[0];
    assert_basis(&data, *born, request);
    assert_eq!(
        request["historySource"],
        capture.lock().unwrap().take().unwrap()
    );
    assert!(request["historySource"]["untilCommit"].as_u64().unwrap() + 1 < *born);
    assert!(
        !request["messages"]
            .to_string()
            .contains("later-only-material")
    );
    assert!(
        requests[1].1["messages"]
            .to_string()
            .contains("later-only-material")
    );
    assert_wire(&f.script);
    owner.close().await;
}

#[tokio::test]
async fn rewind_selected_old_head_excludes_sibling_history_from_new_answer() {
    let f = Fixture::new();
    let owner = f.server("chat", 20000);
    let session = f.open(&owner, "chat").await;
    f.script.push(text("A1 answer"));
    done(&session, "A1", "A1 material").await;
    let points = session.safe_points(None, None, Some(200)).unwrap();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    f.script.push(text("A2 sibling answer"));
    done(&session, "A2", "A2 sibling material").await;
    let current = records(&rows(&f.file("chat")))["current"].clone();
    let fork = session
        .rewind(
            "fork",
            &point,
            current["branchId"].as_str().unwrap(),
            current["head"].as_str().unwrap(),
        )
        .unwrap();
    f.script.push(text("B answer"));
    assert_eq!(
        done(&session, "B", "B material").await["status"],
        "completed"
    );
    let data = rows(&f.file("chat"));
    let first = first_requests(&data);
    let (born, request) = first
        .values()
        .find(|(_, request)| request["owner"]["submissionId"] == "B")
        .unwrap();
    assert_basis(&data, *born, request);
    assert_eq!(
        request["historySource"]["branchId"],
        fork["branch"]["branchId"]
    );
    assert!(request["messages"].to_string().contains("A1 material"));
    assert!(!request["messages"].to_string().contains("A2 sibling"));
    owner.close().await;
}

fn business(row: &Value) -> Vec<&str> {
    row["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|change| change["id"].as_str().unwrap())
        .filter(|id| *id != "current" && !id.starts_with("node:") && !id.starts_with("branch:"))
        .collect()
}
fn assert_compaction(data: &[Value], script: &Script, retries: usize) {
    let saved = records(data);
    let first = first_requests(data);
    let (fact_key, fact) = saved
        .iter()
        .find(|(key, _)| key.starts_with("compaction:"))
        .unwrap();
    let source_key = format!("request:{}", fact["source"].as_str().unwrap());
    let summary_key = format!("request:{}", fact["summary"].as_str().unwrap());
    let replacement_key = format!("request:{}", fact["replacement"].as_str().unwrap());
    let (born, source) = &first[&source_key];
    assert_basis(data, *born, source);
    let (_, summary) = &first[&summary_key];
    let (_, replacement) = &first[&replacement_key];
    let mut expected = source["historySource"].clone();
    expected["range"] = json!({"from":fact["from"],"to":fact["to"]});
    assert_eq!(summary["historySource"], expected);
    assert_eq!(summary["historySource"].as_object().unwrap().len(), 6);
    assert_eq!(summary["summaryFor"], fact["source"]);
    assert_eq!(summary["purpose"], "summary");
    assert_eq!(source["historySource"]["conversationId"], fact["historyId"]);
    assert_eq!(replacement["historySource"], source["historySource"]);
    assert!(replacement["historySource"].get("range").is_none());
    assert_eq!(replacement["replaces"], fact["source"]);
    assert_eq!(replacement["owner"], source["owner"]);
    for key in ["origin", "model", "maxOutputTokens"] {
        assert_eq!(summary[key], source[key]);
        assert_eq!(replacement[key], source[key]);
    }
    assert!(summary.get("tools").is_none());
    for key in ["contextTokens", "reservedOutputTokens", "headroomTokens"] {
        assert_eq!(
            replacement["contextBudget"][key],
            source["contextBudget"][key]
        );
    }
    assert_ne!(
        replacement["contextBudget"]["estimatedInputTokens"],
        source["contextBudget"]["estimatedInputTokens"]
    );
    let versions = data
        .iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
        .filter(|change| change["id"] == source_key)
        .collect::<Vec<_>>();
    assert_eq!(versions.len(), 2);
    let mut marker = source.clone();
    marker["compactionAttempted"] = json!(true);
    assert_eq!(versions[1]["value"], marker);
    let start = data
        .iter()
        .find(|row| business(row).contains(&summary_key.as_str()))
        .unwrap();
    assert_eq!(
        business(start),
        vec![source_key.as_str(), fact_key.as_str(), summary_key.as_str()]
    );
    let adoption = data
        .iter()
        .find(|row| business(row).contains(&replacement_key.as_str()))
        .unwrap();
    assert_eq!(
        business(adoption),
        vec![fact_key.as_str(), replacement_key.as_str()]
    );
    let summary_versions = data
        .iter()
        .flat_map(|row| row["changes"].as_array().unwrap())
        .filter(|change| change["id"] == summary_key)
        .collect::<Vec<_>>();
    assert!(!summary_versions.is_empty());
    for version in summary_versions {
        assert_eq!(version["value"]["historySource"], expected);
    }
    let attempts = saved
        .keys()
        .filter(|key| key.starts_with(&format!("attempt:{}:", fact["summary"].as_str().unwrap())))
        .collect::<Vec<_>>();
    assert_eq!(attempts.len(), retries);
    assert_wire(script);
    let wire = script.wire.lock().unwrap();
    let summaries = wire
        .iter()
        .filter(|request| request["payload"].get("tools").is_none())
        .collect::<Vec<_>>();
    assert_eq!(summaries.len(), retries);
    if retries == 2 {
        assert_eq!(summaries[0], summaries[1]);
    }
    let payload: Value = serde_json::from_str(
        summaries[0]["payload"]["messages"][1]["content"]
            .as_str()
            .unwrap()
            .split_once('\n')
            .unwrap()
            .1,
    )
    .unwrap();
    assert_eq!(
        payload["messages"].as_array().unwrap().len() as u64,
        fact["to"].as_u64().unwrap() - fact["from"].as_u64().unwrap()
    );
}

#[tokio::test]
async fn interactive_summary_retries_share_range_and_replacement_keeps_original_basis() {
    for retry in [false, true] {
        let f = Fixture::new();
        let owner = f.server("chat", 6000);
        let session = f.open(&owner, "chat").await;
        f.script.push(call("fetch"));
        f.script.push(text(&"a".repeat(6000)));
        assert_eq!(
            done(&session, "r1", "original constraint").await["status"],
            "completed"
        );
        if retry {
            f.script
                .outcomes
                .lock()
                .unwrap()
                .push_back(Err(Error::model("model-network", true)));
        }
        f.script.push(text(&summary()));
        f.script.push(text("done"));
        assert_eq!(
            done(&session, "r2", &"u".repeat(6000)).await["status"],
            "completed"
        );
        assert_compaction(&rows(&f.file("chat")), &f.script, 1 + usize::from(retry));
        owner.close().await;
    }
}

#[tokio::test]
async fn running_workflow_and_loop_summaries_use_actual_half_open_span() {
    for kind in ["flow", "loop"] {
        let f = Fixture::new();
        let owner = f.server(kind, 6000);
        let session = f.open(&owner, kind).await;
        for _ in 0..3 {
            f.script.push(call("fetch"));
        }
        f.script.push(text(&summary()));
        f.script.push(call("end"));
        assert_eq!(
            done(&session, "r1", "question").await["status"],
            "completed"
        );
        let data = rows(&f.file(kind));
        assert_compaction(&data, &f.script, 1);
        let saved = records(&data);
        let fact = saved
            .iter()
            .find(|(key, _)| key.starts_with("compaction:"))
            .unwrap()
            .1;
        assert_eq!(
            (fact["from"].as_u64(), fact["to"].as_u64()),
            (Some(1), Some(6))
        );
        owner.close().await;
    }
}

#[tokio::test]
async fn same_key_cold_recovery_keeps_old_request_cid_after_investigation_is_recreated() {
    let f = Fixture::new();
    let owner = f.server("flow", 20000);
    let session = f.open(&owner, "flow").await;
    session.submit("r1", "question").unwrap();
    tokio::time::timeout(WAIT, f.script.started.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let initial = first_requests(&rows(&f.file("flow")));
    let (old_key, (born, old)) = initial.iter().next().unwrap();
    assert_basis(&rows(&f.file("flow")), *born, old);
    owner.close().await;
    let before = std::fs::read(f.file("flow")).unwrap();
    let credentials = f.credentials.load(Ordering::SeqCst);
    let owner = f.server("flow", 99999);
    let session = f.open(&owner, "flow").await;
    let input = session.submit("r1", "ignored").unwrap();
    assert_eq!(std::fs::read(f.file("flow")).unwrap(), before);
    assert_eq!(f.credentials.load(Ordering::SeqCst), credentials);
    f.script.push(call("end"));
    assert!(session.recover().unwrap());
    assert_eq!(
        tokio::time::timeout(WAIT, input.wait()).await.unwrap()["status"],
        "completed"
    );
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    let data = rows(&f.file("flow"));
    let first = first_requests(&data);
    assert_eq!(first.len(), 2);
    let (born, new) = first.iter().find(|(key, _)| *key != old_key).unwrap().1;
    assert_basis(&data, *born, new);
    assert_eq!(
        new["historySource"]["conversationKey"],
        old["historySource"]["conversationKey"]
    );
    assert_ne!(
        new["historySource"]["conversationId"],
        old["historySource"]["conversationId"]
    );
    assert_eq!(
        records(&data)[old_key]["historySource"],
        old["historySource"]
    );
    owner.close().await;
}

#[tokio::test]
async fn source_absent_legacy_requests_cold_open_without_execution_or_backfill() {
    let f = Fixture::new();
    let owner = f.server("chat", 20000);
    let session = f.open(&owner, "chat").await;
    f.script.push(text("old answer"));
    assert_eq!(
        done(&session, "r1", "old input").await["status"],
        "completed"
    );
    owner.close().await;
    let mut data = rows(&f.file("chat"));
    let saved = records(&data);
    let mut changes = Vec::new();
    for (id, value) in &saved {
        if let Some(revised) = legacy(&saved, id, value) {
            changes.push(json!({"id":id,"value":revised}));
        }
    }
    assert!(
        !changes.is_empty(),
        "the fixture really starts from records the current codec references"
    );
    let seq = data.last().unwrap()["seq"].as_u64().unwrap() + 1;
    data.push(json!({"version":1,"seq":seq,"changes":changes}));
    std::fs::write(
        f.file("chat"),
        data.iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let before = std::fs::read(f.file("chat")).unwrap();
    let credentials = f.credentials.load(Ordering::SeqCst);
    let calls = f.script.wire.lock().unwrap().len();
    let owner = f.server("chat", 99999);
    let session = f.open(&owner, "chat").await;
    assert_eq!(
        done(&session, "r1", "ignored").await["output"],
        "old answer"
    );
    assert_eq!(std::fs::read(f.file("chat")).unwrap(), before);
    assert_eq!(f.credentials.load(Ordering::SeqCst), credentials);
    assert_eq!(f.script.wire.lock().unwrap().len(), calls);
    owner.close().await;
}
