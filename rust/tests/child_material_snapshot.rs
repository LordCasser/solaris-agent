//! Child answers freeze the same history that supplies their model messages.
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, CancelOptions, Channel, Decision, Delegation, Error,
    InteractiveChannel, ModelStream, Protocol, Replay, ServerOptions, Session, ToolDefinition,
    WorkflowChannel, WorkflowConfiguration,
};
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(8);
type Hook = Box<dyn FnOnce() + Send>;
#[derive(Default)]
struct Script {
    parent: Mutex<VecDeque<Value>>,
    child: Mutex<VecDeque<Value>>,
    wire: Mutex<Vec<Value>>,
}
fn call(name: &str, arguments: Value) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":[{
        "id":"call-0","name":name,"arguments":arguments.to_string()}]})
}
fn end() -> Value {
    call("end", json!({"answer":"done"}))
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let child = request["payload"]["model"] == "child-wire";
        let has_end = request["payload"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|spec| spec["name"] == "end");
        self.wire.lock().unwrap().push(request);
        let mut event = if child { &self.child } else { &self.parent }
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model call");
        if !child && event["toolCalls"][0]["name"] == "end" && !has_end {
            event = json!({"type":"result","text":"parent done","stop":"stop"});
        }
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(event) },
        )))
    }
}
struct Fixture {
    dir: tempfile::TempDir,
    id: String,
    script: Arc<Script>,
    hook: Arc<Mutex<Option<Hook>>>,
    credentials: Arc<AtomicUsize>,
}
impl Fixture {
    fn new(child: Vec<Value>) -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            id: uuid::Uuid::new_v4().to_string(),
            script: Arc::new(Script {
                parent: Mutex::new(
                    vec![
                        call(
                            "conversation_create",
                            json!({
                                "key":"one","target":"child","material":"child original material"
                            }),
                        ),
                        end(),
                    ]
                    .into(),
                ),
                child: Mutex::new(child.into()),
                wire: Mutex::new(Vec::new()),
            }),
            hook: Arc::new(Mutex::new(None)),
            credentials: Arc::new(AtomicUsize::new(0)),
        }
    }
    fn file(&self) -> PathBuf {
        self.dir
            .path()
            .join("probe")
            .join(format!("{}.jsonl", self.id))
    }
    fn server(&self, kind: &str, revoke: bool) -> AgentServer {
        let hook = self.hook.clone();
        let file = self.file();
        let authorize: Authorize = Arc::new(move |access| {
            // Only the child's second history contains fetch's actual producer.
            if access["action"] == "read" && access["tool"]["name"] == "fetch" {
                let action = hook.lock().unwrap().take();
                if let Some(action) = action {
                    action();
                }
            }
            if revoke
                && access["action"] == "execute"
                && file.exists()
                && !child_requests(&rows(&file)).is_empty()
            {
                Decision::Deny
            } else {
                Decision::Allow
            }
        });
        let credentials = self.credentials.clone();
        AgentServer::create(ServerOptions {
            data_dir:self.dir.path().into(), channels:vec![channel(kind)],
            providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
                "auth":{"scheme":"bearer","credentialRef":"key"},"models":[
                    {"id":"parent","wireModelId":"parent-wire","contextTokens":20000,"maxOutputTokens":200},
                    {"id":"child","wireModelId":"child-wire","contextTokens":20000,"maxOutputTokens":200}]})],
            mcp_sources: Vec::new(), registered_tools:vec![ToolDefinition {
                name:"fetch".into(), description:"Read child material".into(), parameters:json!({"type":"object"}),
                parse:None, execute:Arc::new(|_|Box::pin(async { Ok(json!("fetched child material")) })),
                to_model:None, sources:vec!["notes".into()], replay:Replay::Safe,
            }], authorize,
            resolve_credential:Arc::new(move|_,_| { credentials.fetch_add(1,Ordering::SeqCst); Ok("secret".into()) }),
            protocol:Some(self.script.clone()),
        }).unwrap()
    }
    async fn open(&self, server: &AgentServer) -> Arc<Session> {
        server
            .create_session(
                "probe",
                &self.id,
                json!({"namespace":"test","id":"owner"}),
                None,
            )
            .await
            .unwrap()
    }
}
fn channel(kind: &str) -> Channel {
    let delegation = Some(Delegation {
        max_generation: 1,
        max_children: 2,
        targets: vec![WorkflowConfiguration {
            name: "child".into(),
            model: "prov/child".into(),
            instructions: "Child lane".into(),
            max_output_tokens: Some(150),
            tools: Some(vec!["fetch".into()]),
            deferred_tools: None,
            end: Some(json!({"type":"object"})),
        }],
    });
    if kind == "main" {
        InteractiveChannel {
            name: "probe".into(),
            version: "1".into(),
            model: "prov/parent".into(),
            // 目标声明的 fetch 必须落在 channel 面内。
            tools: Some(vec!["fetch".into()]),
            delegation,
            ..Default::default()
        }
        .into()
    } else {
        let advance: Advance = Arc::new(|_, context| {
            Box::pin(async move {
                let answer = context
                    .investigate("lookup", "parent", Some("parent material"))
                    .await?;
                context.finish(answer)
            })
        });
        WorkflowChannel {
            recall: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            configuration: None,
            name: "probe".into(),
            version: "1".into(),
            configurations: vec![WorkflowConfiguration {
                name: "parent".into(),
                model: "prov/parent".into(),
                end: Some(json!({"type":"object"})),
                ..Default::default()
            }],
            initial: Arc::new(|_| Ok(json!({}))),
            progress: None,
            advance,
            read_output: None,
            delegation,
            max_model_calls: None,
            max_tool_calls: None,
            max_concurrent_tools: None,
            timeout_ms: None,
        }
        .into()
    }
}
async fn done(session: &Arc<Session>) -> Value {
    let result = tokio::time::timeout(
        WAIT,
        session.submit("input", "parent question").unwrap().wait(),
    )
    .await
    .unwrap();
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    result
}
fn rows(file: &Path) -> Vec<Value> {
    std::fs::read_to_string(file)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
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
/// Both arrived with the same increment, so the older shape has complete bodies and pairing
/// but no reference to resolve. A message committed before this revision still resolves
/// against the source saved at its own physical commit, so model that shape as one later
/// revision instead of rewriting the earlier rows into a state that never existed
/// (references whose target has no saved source).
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
fn child_requests(rows: &[Value]) -> Vec<(u64, Value)> {
    let mut first = BTreeMap::new();
    for row in rows {
        for change in row["changes"].as_array().unwrap() {
            let key = change["id"].as_str().unwrap();
            if key.starts_with("request:")
                && change["value"]["origin"]
                    .as_str()
                    .is_some_and(|s| s.starts_with("child-"))
            {
                first
                    .entry(key.to_owned())
                    .or_insert((row["seq"].as_u64().unwrap(), change["value"].clone()));
            }
        }
    }
    let mut result: Vec<_> = first.into_values().collect();
    result.sort_by_key(|(seq, _)| *seq);
    result
}
fn basis(rows: &[Value], upper: u64, key: &str) -> Value {
    let saved = records(
        &rows
            .iter()
            .filter(|row| row["seq"].as_u64().unwrap() <= upper)
            .cloned()
            .collect::<Vec<_>>(),
    );
    json!({"branchId":saved.get("current").map(|v|&v["branchId"]),"head":saved.get("current").map(|v|&v["head"]),
        "untilCommit":upper,"conversationKey":key,"conversationId":saved[key]["conversationId"]})
}
fn assert_source(rows: &[Value], born: u64, request: &Value) {
    let source = &request["historySource"];
    let upper = source["untilCommit"]
        .as_u64()
        .expect("child source in original request batch");
    assert!(upper < born);
    let key = request["owner"]["conversationKey"].as_str().unwrap();
    assert!(key.starts_with("conversation:child:"));
    assert_eq!(*source, basis(rows, upper, key));
    assert_eq!(source.as_object().unwrap().len(), 5);
    assert_eq!(request["purpose"], "answer");
    assert_eq!(request["model"], "prov/child");
    assert_eq!(request["maxOutputTokens"], 150);
    assert!(
        request["messages"]
            .to_string()
            .contains("child original material")
    );
    let child = &records(rows)[key];
    assert_ne!(source["conversationId"], child["parent"]["conversationId"]);
    let budget = &request["contextBudget"];
    assert!(budget.is_object());
    assert!(!budget.to_string().contains("historySource"));
}
fn assert_wire(script: &Script) {
    for request in script.wire.lock().unwrap().iter() {
        assert!(request.get("historySource").is_none());
        assert!(request["payload"].get("historySource").is_none());
        assert!(request["payload"].get("contextBudget").is_none());
    }
}

#[tokio::test]
async fn main_and_workflow_children_freeze_own_first_source_and_cold_open_is_inert() {
    for kind in ["main", "workflow"] {
        let f = Fixture::new(vec![end()]);
        let owner = f.server(kind, false);
        let session = f.open(&owner).await;
        assert_eq!(done(&session).await["status"], "completed");
        let data = rows(&f.file());
        let requests = child_requests(&data);
        assert_eq!(requests.len(), 1);
        assert_source(&data, requests[0].0, &requests[0].1);
        assert_wire(&f.script);
        assert_eq!(f.script.wire.lock().unwrap().len(), 3);
        assert_eq!(f.credentials.load(Ordering::SeqCst), 3);
        owner.close().await;
        let before = std::fs::read(f.file()).unwrap();
        let cold = f.server(kind, false);
        let reopened = f.open(&cold).await;
        assert_eq!(done(&reopened).await["status"], "completed");
        assert_eq!(std::fs::read(f.file()).unwrap(), before);
        assert_eq!(child_requests(&rows(&f.file())), requests);
        assert_eq!(f.script.wire.lock().unwrap().len(), 3);
        assert_eq!(f.credentials.load(Ordering::SeqCst), 3);
        cold.close().await;
    }
}

#[tokio::test]
async fn child_history_read_reentry_keeps_pre_callback_source_and_payload() {
    let f = Fixture::new(vec![call("fetch", json!({})), end()]);
    // Keep the parent in observe until the child closes, so only child history reads fetch.
    f.script
        .parent
        .lock()
        .unwrap()
        .insert(1, call("conversation_observe", json!({"wait":true})));
    // A main steer needs a fresh final candidate after its own late material is claimed.
    f.script.parent.lock().unwrap().push_back(end());
    let owner = f.server("main", false);
    let session = f.open(&owner).await;
    let capture = Arc::new(Mutex::new(None));
    let observed = capture.clone();
    let file = f.file();
    let weak = Arc::downgrade(&session);
    *f.hook.lock().unwrap() = Some(Box::new(move || {
        let before = rows(&file);
        let upper = before.last().unwrap()["seq"].as_u64().unwrap();
        let key = records(&before)
            .keys()
            .find(|key| key.starts_with("conversation:child:"))
            .unwrap()
            .clone();
        *observed.lock().unwrap() = Some(basis(&before, upper, &key));
        let worker = std::thread::spawn(move || {
            weak.upgrade()
                .unwrap()
                .steer("during-read", "late parent material")
                .unwrap()
        });
        worker.join().unwrap();
    }));
    assert_eq!(done(&session).await["status"], "completed");
    let data = rows(&f.file());
    let requests = child_requests(&data);
    assert_eq!(requests.len(), 2);
    for (born, request) in &requests {
        assert_source(&data, *born, request);
    }
    let (born, request) = &requests[1];
    assert_eq!(
        request["historySource"],
        capture
            .lock()
            .unwrap()
            .take()
            .expect("child read callback ran")
    );
    assert!(request["historySource"]["untilCommit"].as_u64().unwrap() + 1 < *born);
    assert!(
        request["messages"]
            .to_string()
            .contains("fetched child material")
    );
    assert!(
        !request["messages"]
            .to_string()
            .contains("late parent material")
    );
    assert_wire(&f.script);
    owner.close().await;
}

#[tokio::test]
async fn revoked_child_execute_keeps_source_but_never_resolves_secret_or_dispatches() {
    let f = Fixture::new(vec![end()]);
    let owner = f.server("workflow", true);
    let session = f.open(&owner).await;
    done(&session).await;
    let data = rows(&f.file());
    let requests = child_requests(&data);
    assert_eq!(requests.len(), 1);
    assert_source(&data, requests[0].0, &requests[0].1);
    assert!(
        f.script
            .wire
            .lock()
            .unwrap()
            .iter()
            .all(|r| r["payload"]["model"] != "child-wire")
    );
    assert_eq!(f.credentials.load(Ordering::SeqCst), 2);
    owner.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_during_child_history_authorization_never_prepares_or_dispatches_another_round() {
    let f = Fixture::new(vec![call("fetch", json!({})), end()]);
    f.script
        .parent
        .lock()
        .unwrap()
        .insert(1, call("conversation_observe", json!({"wait":true})));
    let owner = f.server("workflow", false);
    let session = f.open(&owner).await;
    let weak = Arc::downgrade(&session);
    let runtime = tokio::runtime::Handle::current();
    let stopped = Arc::new(AtomicUsize::new(0));
    let observed = stopped.clone();
    *f.hook.lock().unwrap() = Some(Box::new(move || {
        let worker = std::thread::spawn(move || {
            runtime.block_on(async {
                tokio::time::timeout(
                    WAIT,
                    weak.upgrade().unwrap().cancel(CancelOptions::default()),
                )
                .await
                .unwrap()
                .unwrap();
            })
        });
        worker.join().unwrap();
        observed.fetch_add(1, Ordering::SeqCst);
    }));
    assert_eq!(done(&session).await["status"], "cancelled");
    // The synchronous read callback may outlive cancellation's bounded join.
    tokio::time::timeout(WAIT, async {
        while stopped.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let data = rows(&f.file());
    let requests = child_requests(&data);
    assert_eq!(requests.len(), 1);
    assert_source(&data, requests[0].0, &requests[0].1);
    assert_eq!(
        f.script
            .wire
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r["payload"]["model"] == "child-wire")
            .count(),
        1
    );
    owner.close().await;
}

#[tokio::test]
async fn source_absent_old_child_records_cold_open_without_backfill() {
    let f = Fixture::new(vec![end()]);
    let owner = f.server("main", false);
    let session = f.open(&owner).await;
    assert_eq!(done(&session).await["status"], "completed");
    owner.close().await;
    let mut data = rows(&f.file());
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
        f.file(),
        data.iter()
            .map(|row| format!("{row}\n"))
            .collect::<String>(),
    )
    .unwrap();
    let before = std::fs::read(f.file()).unwrap();
    let cold = f.server("main", false);
    let reopened = f.open(&cold).await;
    assert_eq!(done(&reopened).await["status"], "completed");
    assert_eq!(std::fs::read(f.file()).unwrap(), before);
    // The replayed state keeps the legacy shape: no backfilled source on the child requests.
    let replayed = records(&rows(&f.file()));
    let children: Vec<_> = replayed
        .iter()
        .filter(|(id, value)| {
            id.starts_with("request:")
                && value["origin"]
                    .as_str()
                    .is_some_and(|origin| origin.starts_with("child-"))
        })
        .collect();
    assert!(!children.is_empty(), "child requests really replayed");
    for (_, request) in children {
        assert!(request.get("historySource").is_none());
    }
    assert_eq!(f.script.wire.lock().unwrap().len(), 3);
    assert_eq!(f.credentials.load(Ordering::SeqCst), 3);
    cold.close().await;
}
