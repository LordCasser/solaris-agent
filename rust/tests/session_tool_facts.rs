//! F11 Session facts via the actual public API and committed Journal history.

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use solaris_agent::{
    ActivityQuery, Advance, AgentServer, Authorize, Channel, Clock, Decision, Delegation, Error,
    GenerationChannel, InteractiveChannel, LoopChannel, ModelStream, Protocol, Replay,
    ServerOptions, Session, ToolDefinition, ToolFactsQuery, WorkflowChannel, WorkflowConfiguration,
    define_generation_channel, define_interactive_channel, define_loop_channel, define_tool,
    define_workflow_channel,
};
use tokio::sync::Notify;

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
const WAIT: Duration = Duration::from_secs(8);
type Reply = Box<dyn FnOnce(&Value) -> Value + Send>;
type ReadAction = Box<dyn FnOnce() + Send>;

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
    lanes: Mutex<BTreeMap<String, VecDeque<Step>>>,
    calls: AtomicUsize,
}
impl Script {
    fn push(&self, lane: &str, result: Value) {
        self.dynamic(lane, Box::new(move |_| result.clone()));
    }
    fn dynamic(&self, lane: &str, reply: Reply) {
        self.lanes
            .lock()
            .unwrap()
            .entry(lane.into())
            .or_default()
            .push_back(Step { reply, gate: None });
    }
    fn held(&self, lane: &str, result: Value) -> Arc<Gate> {
        self.held_dynamic(lane, Box::new(move |_| result.clone()))
    }
    fn held_dynamic(&self, lane: &str, reply: Reply) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        self.lanes
            .lock()
            .unwrap()
            .entry(lane.into())
            .or_default()
            .push_back(Step {
                reply,
                gate: Some(gate.clone()),
            });
        gate
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let prefix = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap();
        let next = {
            let mut lanes = self.lanes.lock().unwrap();
            let lane = lanes
                .keys()
                .find(|marker| prefix.contains(marker.as_str()))
                .cloned()
                .expect("unexpected conversation lane");
            lanes
                .get_mut(&lane)
                .unwrap()
                .pop_front()
                .expect("unexpected sampling")
        };
        let result = (next.reply)(&request);
        Ok(Box::pin(async_stream::stream! {
            if let Some(gate) = next.gate {
                gate.entered.notify_one();
                tokio::time::timeout(WAIT, gate.release.notified()).await.expect("gate timeout");
            }
            yield Ok(result);
        }))
    }
}

#[derive(Default)]
struct Policy {
    // 1/2: deny/unknown all reads; 3/4: deny/unknown user producers;
    // 5: sources-only denial; 6: final producer recheck denial.
    mode: AtomicU8,
    reads: Mutex<Vec<Value>>,
    action: Mutex<Option<ReadAction>>,
    producer_reads: AtomicUsize,
    denied_resource: Mutex<Option<String>>,
}
impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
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
            if mode == 5 && access.get("tool").is_none() && access["sources"] != json!([]) {
                return Decision::Deny;
            }
            if access["tool"]["name"] == "fetch" {
                let number = policy.producer_reads.fetch_add(1, Ordering::SeqCst);
                if mode == 3 || mode == 6 && number > 0 {
                    return Decision::Deny;
                }
                if mode == 4 {
                    return Decision::Unknown;
                }
                if policy
                    .denied_resource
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

fn text() -> Value {
    json!({"type":"result","text":"answer","stop":"stop"})
}
fn tool(name: &str, arguments: Value) -> Value {
    tools(vec![(name, arguments)])
}
fn tools(calls: Vec<(&str, Value)>) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":calls.into_iter().enumerate()
        .map(|(index,(name,args))| json!({"id":format!("p{index}"),"name":name,"arguments":args.to_string()})).collect::<Vec<_>>()})
}
fn configuration(name: &str, lane: &str) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: lane.into(),
        tools: Some(vec!["fetch".into()]),
        end: Some(json!({"type":"object"})),
        ..Default::default()
    }
}
fn chat(delegation: bool, executable: bool) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main lane".into(),
        tools: executable.then(|| vec!["fetch".into()]),
        delegation: delegation.then(|| Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![configuration("worker", "Child lane")],
        }),
        ..Default::default()
    })
    .unwrap()
    .into()
}
fn flow(advance: Advance, child: bool) -> Channel {
    define_workflow_channel(WorkflowChannel {
        recall: None,
        configuration_declaration: Default::default(),
        knowledge: Default::default(),
        configuration: None,
        name: "flow".into(),
        version: "1".into(),
        configurations: vec![configuration("probe", "Root lane")],
        progress: None,
        initial: Arc::new(|content| Ok(json!(content))),
        advance,
        read_output: None,
        delegation: child.then(|| Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![configuration("worker", "Child lane")],
        }),
        max_model_calls: None,
        max_tool_calls: None,
        max_concurrent_tools: None,
        timeout_ms: None,
    })
    .unwrap()
    .into()
}
fn fetch() -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Read original source".into(),
        parameters: json!({"type":"object"}),
        parse: Some(Arc::new(|arguments| {
            let mut value = arguments.clone();
            value["normalized"] = json!(true);
            Ok(value)
        })),
        execute: Arc::new(|_| Box::pin(async { Ok(json!({"blob":"证据".repeat(4000)})) })),
        to_model: None,
        sources: vec!["original-documents".into()],
        replay: Replay::Safe,
    })
    .unwrap()
}
fn server(
    path: &Path,
    channel: Channel,
    script: &Arc<Script>,
    policy: &Arc<Policy>,
    executable: bool,
) -> AgentServer {
    AgentServer::create(ServerOptions { data_dir:path.into(),channels:vec![channel],
        mcp_sources: Vec::new(), registered_tools:if executable { vec![fetch()] } else { vec![] },
        providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":1000000,"maxOutputTokens":512}]})],
        authorize:policy.authorize(),resolve_credential:Arc::new(|_,_|Ok("secret".into())),protocol:Some(script.clone()),
    }).unwrap()
}
async fn open(owner: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    owner
        .create_session(channel, id, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap()
}
async fn completed(session: &Arc<Session>, request: &str) {
    let submission = session.submit(request, "go").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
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
fn cid(session: &Session) -> String {
    session.activity(ActivityQuery::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .into()
}
fn query<'a>(request: &'a str, cid: &'a str) -> ToolFactsQuery<'a> {
    ToolFactsQuery {
        request_id: request,
        conversation_id: Some(cid),
        ..Default::default()
    }
}
fn program<'a>(request: &'a str, reference: &'a str) -> ToolFactsQuery<'a> {
    ToolFactsQuery {
        request_id: request,
        investigation_ref: Some(reference),
        ..Default::default()
    }
}
fn bytes(path: &Path, channel: &str, id: &str) -> Vec<u8> {
    std::fs::read(path.join(channel).join(format!("{id}.jsonl"))).unwrap()
}
fn records(path: &Path, channel: &str, id: &str) -> BTreeMap<String, Value> {
    std::str::from_utf8(&bytes(path, channel, id))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
        .map(|change| {
            (
                change["id"].as_str().unwrap().into(),
                change["value"].clone(),
            )
        })
        .collect()
}
fn error(session: &Session, query: ToolFactsQuery<'_>, code: &str, status: u16) {
    let error = session.tool_facts(query).unwrap_err();
    assert_eq!((error.code.as_str(), error.status), (code, status));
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
fn cursor_value(token: &str) -> Value {
    let bytes: Vec<u8> = token
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    serde_json::from_slice(&bytes).unwrap()
}
fn cursor_token(value: &Value) -> String {
    serde_json::to_vec(value)
        .unwrap()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[tokio::test]
async fn original_main_turn_shared_steer_and_child_keep_their_real_identity() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(true, true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push("Main lane", tool("fetch", json!({"resource":"first"})));
    let gate = script.held("Main lane", text());
    script.push("Main lane", text()); // steered input needs one later answer
    let first = session.submit("first", "go").unwrap();
    entered(&gate).await;
    let steer = session.steer("steered", "more").unwrap();
    gate.release.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, first.wait()).await.unwrap()["status"],
        "completed"
    );
    assert_eq!(
        tokio::time::timeout(WAIT, steer.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let main = cid(&session);
    let old = session.tool_facts(query("first", &main)).unwrap();
    assert_eq!(
        old["items"],
        session.tool_facts(query("steered", &main)).unwrap()["items"]
    );
    assert_eq!(
        old["items"][0]["prepared"]["value"],
        json!({"resource":"first","normalized":true})
    );
    script.push("Child lane", tool("fetch", json!({"resource":"child"})));
    script.push("Child lane", tool("end", json!({"ok":true})));
    script.push(
        "Main lane",
        tool(
            "conversation_create",
            json!({"key":"worker","target":"worker","material":"work"}),
        ),
    );
    script.push("Main lane", text());
    completed(&session, "second").await;
    let activity = session.activity(Default::default()).unwrap();
    let child = activity["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| !entry["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap();
    let page = session.tool_facts(query("second", child)).unwrap();
    assert_eq!(page["items"].as_array().unwrap().len(), 2);
    assert!(
        page["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["conversationId"] == child && item.get("investigationRef").is_none())
    );
    assert_ne!(page["items"][0]["turnId"], old["items"][0]["turnId"]);
    assert_eq!(
        session.tool_facts(query("first", &main)).unwrap()["items"],
        old["items"]
    );
    let before = bytes(directory.path(), "chat", &id);
    policy.clear();
    error(
        &session,
        query("first", child),
        "investigation-forbidden",
        403,
    );
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .all(|read| read.get("tool").is_none())
    );
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    owner.close().await;
}

#[tokio::test]
async fn cursor_keeps_original_branch_and_commit_across_append_rewind_and_cold_open() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(false, true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push(
        "Main lane",
        tools(
            (0..4)
                .map(|n| ("fetch", json!({"resource":format!("original-{n}")})))
                .collect(),
        ),
    );
    script.push("Main lane", text());
    completed(&session, "original").await;
    let main = cid(&session);
    let first = session
        .tool_facts(ToolFactsQuery {
            limit: Some(1),
            ..query("original", &main)
        })
        .unwrap();
    let token = first["nextCursor"].as_str().unwrap().to_owned();
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    script.push(
        "Main lane",
        tool("fetch", json!({"resource":"excluded-sibling"})),
    );
    script.push("Main lane", text());
    completed(&session, "sibling").await;
    rewind(&session, "switch", &point);
    script.push("Main lane", tool("fetch", json!({"resource":"branch-b"})));
    script.push("Main lane", text());
    completed(&session, "branch-b").await;
    *policy.denied_resource.lock().unwrap() = Some("excluded-sibling".into());
    let resumed = ToolFactsQuery {
        cursor: Some(&token),
        limit: Some(1),
        ..query("original", &main)
    };
    let next = session.tool_facts(resumed).unwrap();
    assert_eq!(next["untilCommit"], first["untilCommit"]);
    let before = bytes(directory.path(), "chat", &id);
    let calls = script.calls.load(Ordering::SeqCst);
    assert_eq!(session.tool_facts(resumed).unwrap(), next);
    for key in [
        "sessionId",
        "requestId",
        "conversationId",
        "branchId",
        "head",
        "kind",
    ] {
        let mut value = cursor_value(&token);
        value[key] = json!("other");
        let forged = cursor_token(&value);
        error(
            &session,
            ToolFactsQuery {
                cursor: Some(&forged),
                ..query("original", &main)
            },
            "invalid-cursor",
            400,
        );
    }
    for position in [0, 4, 500] {
        let mut value = cursor_value(&token);
        value["nextPosition"] = json!(position);
        let forged = cursor_token(&value);
        error(
            &session,
            ToolFactsQuery {
                cursor: Some(&forged),
                ..query("original", &main)
            },
            "invalid-cursor",
            400,
        );
    }
    error(
        &session,
        ToolFactsQuery {
            cursor: Some(&token.to_uppercase()),
            ..query("original", &main)
        },
        "invalid-cursor",
        400,
    );
    error(
        &session,
        ToolFactsQuery {
            cursor: Some(&token),
            until_commit: Some(first["untilCommit"].as_u64().unwrap() - 1),
            ..query("original", &main)
        },
        "invalid-cursor",
        400,
    );
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls);
    owner.close().await;
    let owner = server(
        directory.path(),
        chat(false, false),
        &script,
        &policy,
        false,
    );
    let cold = open(&owner, "chat", &id).await;
    let cold_before = bytes(directory.path(), "chat", &id);
    assert_eq!(cold.tool_facts(resumed).unwrap(), next);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls);
    assert_eq!(bytes(directory.path(), "chat", &id), cold_before);
    policy.clear();
    cold.tool_facts(resumed).unwrap();
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|read| read.get("tool").is_some())
            .all(|read| read["sources"] == json!(["original-documents"]))
    );
    owner.close().await;
}

#[tokio::test]
async fn full_page_budget_counts_actual_cursor_and_utf8_and_authorizes_only_retained_items() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(false, true), &script, &policy, true);
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, "chat", &id).await;
    script.push(
        "Main lane",
        tools(
            (0..5)
                .map(|n| {
                    (
                        "fetch",
                        json!({"resource":format!("item-{n}"),"blob":"汉字🙂".repeat(250)}),
                    )
                })
                .collect(),
        ),
    );
    script.push("Main lane", text());
    completed(&session, "request").await;
    let main = cid(&session);
    let before = bytes(directory.path(), "chat", &id);
    let full = session.tool_facts(query("request", &main)).unwrap();
    assert!(serde_json::to_vec(&full).unwrap().len() > 6553);
    let forced = session
        .tool_facts(ToolFactsQuery {
            max_bytes: Some(2200),
            ..query("request", &main)
        })
        .unwrap();
    assert!(serde_json::to_vec(&forced).unwrap().len() <= 2200);
    assert!(forced["items"][0]["prepared"].get("ref").is_some());
    assert!(forced["nextCursor"].is_string());
    let retained: Vec<_> = forced["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["callRef"].clone())
        .collect();
    let all = records(directory.path(), "chat", &id);
    let omitted = full["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| !retained.contains(&item["callRef"]))
        .unwrap();
    let omitted_call = &all[&format!("call:{}", omitted["callRef"].as_str().unwrap())];
    *policy.denied_resource.lock().unwrap() = Some(
        omitted_call["prepared"]["resource"]
            .as_str()
            .unwrap()
            .into(),
    );
    assert_eq!(
        session
            .tool_facts(ToolFactsQuery {
                max_bytes: Some(2200),
                ..query("request", &main)
            })
            .unwrap(),
        forced
    );
    error(
        &session,
        ToolFactsQuery {
            max_bytes: Some(256),
            ..query("request", &main)
        },
        "fact-page-too-small",
        400,
    );
    for max in [0, 255, 65537] {
        error(
            &session,
            ToolFactsQuery {
                max_bytes: Some(max),
                ..query("request", &main)
            },
            "invalid-fact-range",
            400,
        );
    }
    for limit in [0, 101] {
        error(
            &session,
            ToolFactsQuery {
                limit: Some(limit),
                ..query("request", &main)
            },
            "invalid-fact-range",
            400,
        );
    }
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    owner.close().await;
}

#[tokio::test]
async fn read_denial_precedes_location_and_reentrant_callbacks_never_hold_state_or_deliver_after_close()
 {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(false, true), &script, &policy, true);
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, "chat", &id).await;
    script.push("Main lane", tool("fetch", json!({"resource":"original"})));
    script.push("Main lane", text());
    completed(&session, "r1").await;
    let main = cid(&session);
    let before = bytes(directory.path(), "chat", &id);
    for (mode, code, status) in [(1, "forbidden", 403), (2, "authorization-unavailable", 503)] {
        policy.mode.store(mode, Ordering::SeqCst);
        for request in ["r1", "missing"] {
            error(&session, query(request, &main), code, status);
        }
    }
    policy.mode.store(0, Ordering::SeqCst);
    let weak = Arc::downgrade(&session);
    *policy.action.lock().unwrap() = Some(Box::new(move || {
        weak.upgrade().unwrap().view().unwrap();
    }));
    session.tool_facts(query("r1", &main)).unwrap();
    policy.mode.store(6, Ordering::SeqCst);
    policy.clear();
    error(&session, query("r1", &main), "forbidden", 403);
    policy.mode.store(4, Ordering::SeqCst);
    error(
        &session,
        query("r1", &main),
        "authorization-unavailable",
        503,
    );
    policy.mode.store(0, Ordering::SeqCst);
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    // Drive public server.close on another bounded thread while this synchronous
    // read callback is active; no local state lock may cross the callback.
    let runtime = tokio::runtime::Handle::current();
    *policy.action.lock().unwrap() = Some(Box::new(move || {
        let (send, recv) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            runtime.block_on(owner.close());
            send.send(()).unwrap();
        });
        recv.recv_timeout(WAIT).unwrap();
    }));
    error(&session, query("r1", &main), "session-closed", 503);
    error(&session, query("missing", &main), "session-closed", 503);
}

#[tokio::test]
async fn prepared_ref_sources_only_read_happens_before_io_then_actual_prepared_is_authorized() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(false, true), &script, &policy, true);
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, "chat", &id).await;
    let original = json!({"resource":"large-original","blob":"z".repeat(70000)});
    script.push("Main lane", tool("fetch", original.clone()));
    script.push("Main lane", text());
    completed(&session, "r1").await;
    let main = cid(&session);
    let all = records(directory.path(), "chat", &id);
    let call = all
        .iter()
        .find(|(key, value)| key.starts_with("call:") && value["name"] == "fetch")
        .unwrap()
        .1;
    let reference = call["prepared"]["preparedRef"].as_str().unwrap();
    let path = directory
        .path()
        .join("chat")
        .join(format!("{id}.artifacts"))
        .join(format!("{reference}.json"));
    let saved = std::fs::read(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    let before = bytes(directory.path(), "chat", &id);
    policy.mode.store(5, Ordering::SeqCst);
    policy.clear();
    error(&session, query("r1", &main), "forbidden", 403);
    assert_eq!(policy.reads.lock().unwrap().len(), 2);
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .all(|access| access.get("tool").is_none())
    );
    policy.mode.store(0, Ordering::SeqCst);
    error(&session, query("r1", &main), "corrupt-session", 503);
    std::fs::write(&path, &saved).unwrap();
    policy.clear();
    let page = session.tool_facts(query("r1", &main)).unwrap();
    assert!(page["items"][0]["prepared"].get("ref").is_some());
    let accesses = policy.reads.lock().unwrap().clone();
    assert_eq!(accesses[1]["sources"], json!(["original-documents"]));
    assert!(accesses[1].get("tool").is_none());
    assert_eq!(accesses[2]["tool"]["arguments"]["blob"], original["blob"]);
    assert_eq!(accesses[2]["tool"]["arguments"]["normalized"], true);
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    owner.close().await;
}

#[tokio::test]
async fn generation_checks_basic_read_before_unsupported_and_empty_scope_has_real_null_cursor() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let generation = define_generation_channel(GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        ..Default::default()
    })
    .unwrap();
    let owner = server(directory.path(), generation.into(), &script, &policy, false);
    let session = open(&owner, "gen", &uuid::Uuid::new_v4().to_string()).await;
    policy.mode.store(1, Ordering::SeqCst);
    error(&session, ToolFactsQuery::default(), "forbidden", 403);
    policy.mode.store(0, Ordering::SeqCst);
    error(
        &session,
        ToolFactsQuery::default(),
        "unsupported-capability",
        400,
    );
    owner.close().await;
    let owner = server(directory.path(), chat(false, true), &script, &policy, true);
    let id = uuid::Uuid::new_v4().to_string();
    let session = open(&owner, "chat", &id).await;
    script.push("Main lane", text());
    completed(&session, "empty").await;
    let main = cid(&session);
    let page = session.tool_facts(query("empty", &main)).unwrap();
    assert_eq!(page["items"], json!([]));
    assert!(page["nextCursor"].is_null());
    assert!(page.get("nextCursor").is_some());
    for bad in [
        ToolFactsQuery::default(),
        ToolFactsQuery {
            investigation_ref: Some("x"),
            ..query("empty", &main)
        },
        ToolFactsQuery {
            conversation_id: Some(""),
            ..query("empty", &main)
        },
    ] {
        error(&session, bad, "invalid-fact-scope", 400);
    }
    for upper in [0, u64::MAX] {
        error(
            &session,
            ToolFactsQuery {
                until_commit: Some(upper),
                ..query("empty", &main)
            },
            "invalid-commit",
            400,
        );
    }
    owner.close().await;
}

fn investigation_refs(session: &Session) -> Vec<String> {
    session.activity(Default::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|entry| entry["investigationRef"].as_str().map(str::to_owned))
        .collect()
}
fn keep_then_suffix() -> Advance {
    Arc::new(|workflow, ctx| {
        Box::pin(async move {
            let count = workflow["saved"].as_object().unwrap().len();
            if count == 0 {
                let result = ctx.investigate("kept", "probe", Some("keep")).await?;
                ctx.save(result)
            } else if count == 1 {
                let result = ctx.investigate("suffix", "probe", Some("later")).await?;
                ctx.save(result)
            } else {
                ctx.finish(json!({"done":true}))
            }
        })
    })
}
fn workflow_points(session: &Session) -> Vec<Value> {
    session.safe_points(None, None, Some(200)).unwrap()["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|point| point["kind"] == "workflow-checkpoint")
        .cloned()
        .collect()
}
fn run_probe(script: &Script, resource: &str) {
    script.push("Root lane", tool("fetch", json!({"resource":resource})));
    script.push("Root lane", tool("end", json!({"ok":true})));
}

#[tokio::test]
async fn continuation_uses_exact_closed_prefix_with_original_owner_and_nested_boundaries() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(
        directory.path(),
        flow(keep_then_suffix(), false),
        &script,
        &policy,
        true,
    );
    let session = open(&owner, "flow", &id).await;
    run_probe(&script, "kept");
    run_probe(&script, "excluded-a-suffix");
    completed(&session, "a").await;
    let refs = investigation_refs(&session);
    let kept = refs
        .iter()
        .find(|reference| reference.ends_with(":kept"))
        .unwrap();
    let suffix = refs
        .iter()
        .find(|reference| reference.ends_with(":suffix"))
        .unwrap();
    let original = session.tool_facts(program("a", kept)).unwrap();
    let point_a = workflow_points(&session)[0].clone();
    let all = records(directory.path(), "flow", &id);
    let node = point_a["nodeId"].as_str().unwrap();
    let upper = all[&format!("node:{node}")]["seq"].as_u64().unwrap();
    let branch_b = rewind(&session, "b", point_a["pointId"].as_str().unwrap());
    run_probe(&script, "b-new-suffix");
    let b = session.continue_workflow("b", &branch_b).unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, b.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let inherited = session.tool_facts(program("b", kept)).unwrap();
    assert_eq!(inherited["items"], original["items"]);
    assert_eq!(inherited["untilCommit"], upper);
    error(
        &session,
        ToolFactsQuery {
            until_commit: Some(upper + 1),
            ..program("b", kept)
        },
        "invalid-commit",
        400,
    );
    policy.clear();
    error(
        &session,
        program("b", suffix),
        "investigation-forbidden",
        403,
    );
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .all(|read| read.get("tool").is_none())
    );
    let b_refs = investigation_refs(&session);
    let b_suffix = b_refs
        .iter()
        .find(|reference| reference.ends_with(":suffix") && *reference != suffix)
        .unwrap()
        .clone();
    assert!(
        session.tool_facts(program("b", &b_suffix)).unwrap()["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|item| item["investigationRef"] == b_suffix)
    );
    let point_b = workflow_points(&session).last().unwrap().clone();
    let branch_c = rewind(&session, "c", point_b["pointId"].as_str().unwrap());
    let c = session.continue_workflow("c", &branch_c).unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, c.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    assert_eq!(session.tool_facts(program("c", kept)).unwrap(), inherited);
    let first = session
        .tool_facts(ToolFactsQuery {
            limit: Some(1),
            ..program("c", kept)
        })
        .unwrap();
    let token = first["nextCursor"].as_str().unwrap().to_owned();
    let branch_d = rewind(&session, "d", point_a["pointId"].as_str().unwrap());
    run_probe(&script, "d-suffix");
    let d = session.continue_workflow("d", &branch_d).unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, d.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    error(
        &session,
        program("d", &b_suffix),
        "investigation-forbidden",
        403,
    );
    let next = session
        .tool_facts(ToolFactsQuery {
            cursor: Some(&token),
            ..program("c", kept)
        })
        .unwrap();
    assert_eq!(next["untilCommit"], upper);
    let calls = script.calls.load(Ordering::SeqCst);
    let before = bytes(directory.path(), "flow", &id);
    owner.close().await;
    let owner = server(
        directory.path(),
        flow(keep_then_suffix(), false),
        &script,
        &policy,
        true,
    );
    let cold = open(&owner, "flow", &id).await;
    assert_eq!(cold.tool_facts(program("c", kept)).unwrap(), inherited);
    assert_eq!(
        cold.tool_facts(ToolFactsQuery {
            cursor: Some(&token),
            ..program("c", kept)
        })
        .unwrap(),
        next
    );
    assert_eq!(bytes(directory.path(), "flow", &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls);
    owner.close().await;
}

#[tokio::test]
async fn recovery_replaces_root_but_keeps_original_call_conversation_and_child_ownership() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let advance: Advance = Arc::new(|_, ctx| {
        Box::pin(async move {
            let result = ctx.investigate("scan", "probe", Some("scan")).await?;
            ctx.finish(result)
        })
    });
    let owner = server(
        directory.path(),
        flow(advance.clone(), true),
        &script,
        &policy,
        true,
    );
    let session = open(&owner, "flow", &id).await;
    script.push(
        "Root lane",
        tool(
            "conversation_create",
            json!({"key":"worker","target":"worker"}),
        ),
    );
    script.push("Root lane", tool("fetch", json!({"resource":"old-root"})));
    script.push("Child lane", tool("fetch", json!({"resource":"old-child"})));
    script.push("Child lane", tool("end", json!({"child":true})));
    let held = script.held("Root lane", tool("end", json!({"done":true})));
    let submission = session.submit("original", "go").unwrap();
    entered(&held).await;
    let reference = investigation_refs(&session).pop().unwrap();
    let old = session.tool_facts(program("original", &reference)).unwrap();
    let old_fetch = old["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["prepared"]["value"]["resource"] == "old-root")
        .unwrap()
        .clone();
    owner.close().await;
    let owner = server(
        directory.path(),
        flow(advance, true),
        &script,
        &policy,
        true,
    );
    let cold = open(&owner, "flow", &id).await;
    let cold_before = bytes(directory.path(), "flow", &id);
    let calls = script.calls.load(Ordering::SeqCst);
    assert!(
        cold.tool_facts(program("original", &reference)).unwrap()["items"]
            .as_array()
            .unwrap()
            .contains(&old_fetch)
    );
    assert_eq!(script.calls.load(Ordering::SeqCst), calls);
    assert_eq!(bytes(directory.path(), "flow", &id), cold_before);
    run_probe(&script, "new-root");
    owner.recover().unwrap();
    let done = cold.submit("original", "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, done.wait()).await.unwrap()["status"],
        "completed"
    );
    cold.when_idle().await.unwrap();
    let page = cold.tool_facts(program("original", &reference)).unwrap();
    assert!(page["items"].as_array().unwrap().contains(&old_fetch));
    let new_fetch = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["prepared"]["value"]["resource"] == "new-root")
        .unwrap();
    assert_ne!(new_fetch["conversationId"], old_fetch["conversationId"]);
    assert_ne!(new_fetch["turnId"], old_fetch["turnId"]);
    assert!(
        page["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["prepared"]["value"]["resource"] == "old-child")
    );
    drop(submission);
    owner.close().await;
}

#[tokio::test]
async fn loop_rounds_are_independent_and_cold_reads_do_not_resume_scheduler() {
    let _serial = SERIAL.lock().await;
    let instant = Arc::new(AtomicI64::new(1_767_261_600_000));
    type Wake = Box<dyn FnOnce() + Send>;
    let wakes = Arc::new(Mutex::new(Vec::<Wake>::new()));
    let timer_now = instant.clone();
    let timers = wakes.clone();
    solaris_agent::use_clock(Arc::new(Clock::new(
        move || timer_now.load(Ordering::SeqCst),
        move |_, wake| {
            timers.lock().unwrap().push(wake);
            Box::new(|| {})
        },
    )));
    struct RestoreClock;
    impl Drop for RestoreClock {
        fn drop(&mut self) {
            solaris_agent::use_clock(Arc::new(Clock::system()));
        }
    }
    let _restore = RestoreClock;
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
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
            version: "1".into(),
            interval_ms: 100000,
            configurations: vec![configuration("probe", "Root lane")],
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
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(directory.path(), channel(), &script, &policy, true);
    let session = open(&owner, "tick", &id).await;
    run_probe(&script, "round-one");
    completed(&session, "first").await;
    let reference = investigation_refs(&session).pop().unwrap();
    let page = session.tool_facts(program("first", &reference)).unwrap();
    assert_eq!(page["items"].as_array().unwrap().len(), 2);
    error(
        &session,
        program("other", &reference),
        "investigation-forbidden",
        403,
    );
    let first_page = session
        .tool_facts(ToolFactsQuery {
            limit: Some(1),
            ..program("first", &reference)
        })
        .unwrap();
    let token = first_page["nextCursor"].as_str().unwrap().to_owned();
    run_probe(&script, "round-two");
    instant.fetch_add(100000, Ordering::SeqCst);
    let wake = wakes
        .lock()
        .unwrap()
        .pop()
        .expect("loop timer must be armed");
    wake();
    let next_id = format!("loop-{}", instant.load(Ordering::SeqCst));
    let second = session.submit(&next_id, "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, second.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let second_ref = investigation_refs(&session).pop().unwrap();
    assert_ne!(second_ref, reference);
    let second_page = session.tool_facts(program(&next_id, &second_ref)).unwrap();
    assert_eq!(second_page["items"].as_array().unwrap().len(), 2);
    assert_eq!(
        session.tool_facts(program("first", &reference)).unwrap()["items"],
        page["items"]
    );
    error(
        &session,
        program("first", &second_ref),
        "investigation-forbidden",
        403,
    );
    error(
        &session,
        program(&next_id, &reference),
        "investigation-forbidden",
        403,
    );
    let remainder = session
        .tool_facts(ToolFactsQuery {
            cursor: Some(&token),
            ..program("first", &reference)
        })
        .unwrap();
    assert_eq!(remainder["untilCommit"], first_page["untilCommit"]);
    owner.close().await;
    let owner = server(directory.path(), channel(), &script, &policy, true);
    let cold = open(&owner, "tick", &id).await;
    let before = bytes(directory.path(), "tick", &id);
    let calls = script.calls.load(Ordering::SeqCst);
    assert_eq!(
        cold.tool_facts(program("first", &reference)).unwrap()["items"],
        page["items"]
    );
    assert_eq!(
        cold.tool_facts(ToolFactsQuery {
            cursor: Some(&token),
            ..program("first", &reference)
        })
        .unwrap(),
        remainder
    );
    assert_eq!(
        cold.tool_facts(program(&next_id, &second_ref)).unwrap(),
        second_page
    );
    assert_eq!(bytes(directory.path(), "tick", &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls);
    owner.close().await;
}

#[tokio::test]
async fn authorization_reentry_can_append_and_switch_current_without_changing_the_captured_page() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(false, true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push(
        "Main lane",
        tools(vec![
            ("fetch", json!({"resource":"a"})),
            ("fetch", json!({"resource":"b"})),
        ]),
    );
    script.push("Main lane", text());
    completed(&session, "original").await;
    let main = cid(&session);
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let expected = session
        .tool_facts(ToolFactsQuery {
            limit: Some(1),
            ..query("original", &main)
        })
        .unwrap();
    script.push("Main lane", tool("fetch", json!({"resource":"new-branch"})));
    script.push("Main lane", text());
    let weak = Arc::downgrade(&session);
    *policy.action.lock().unwrap() = Some(Box::new(move || {
        let session = weak.upgrade().unwrap();
        rewind(&session, "callback-switch", &point);
        session.submit("new-branch", "go").unwrap();
    }));
    let captured = session
        .tool_facts(ToolFactsQuery {
            limit: Some(1),
            ..query("original", &main)
        })
        .unwrap();
    assert_eq!(captured, expected);
    let b = session.submit("new-branch", "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, b.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let token = captured["nextCursor"].as_str().unwrap();
    assert_eq!(
        session
            .tool_facts(ToolFactsQuery {
                cursor: Some(token),
                ..query("original", &main)
            })
            .unwrap()["untilCommit"],
        captured["untilCommit"]
    );
    owner.close().await;
}

#[tokio::test]
async fn legacy_missing_malformed_and_undeclared_sources_cannot_release_material() {
    for shape in ["missing", "malformed", "undeclared"] {
        let _serial = SERIAL.lock().await;
        let directory = tempfile::tempdir().unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let owner = server(directory.path(), chat(false, true), &script, &policy, true);
        let session = open(&owner, "chat", &id).await;
        script.push(
            "Main lane",
            tools(vec![
                ("unknown_tool", json!({})),
                ("fetch", json!({"resource":"material"})),
            ]),
        );
        script.push("Main lane", text());
        completed(&session, "r1").await;
        let main = cid(&session);
        let metadata_cursor = one_item_cursor(&session, query("r1", &main), "unknown_tool");
        let material_cursor = one_item_cursor(&session, query("r1", &main), "fetch");
        owner.close().await;
        // Fault injection changes only the original initialization metadata in
        // this owned temp Journal; all tool/turn/message facts are real API output.
        let path = directory.path().join("chat").join(format!("{id}.jsonl"));
        let mut rows: Vec<Value> = std::str::from_utf8(&std::fs::read(&path).unwrap())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let record = rows[0]["changes"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|change| change["id"] == "session")
            .unwrap();
        match shape {
            "missing" => {
                record["value"]
                    .as_object_mut()
                    .unwrap()
                    .remove("toolSources");
            }
            "malformed" => {
                record["value"]["toolSources"]["fetch"] = json!(["duplicate", "duplicate"])
            }
            _ => {
                record["value"]["toolSources"]
                    .as_object_mut()
                    .unwrap()
                    .remove("fetch");
            }
        }
        let encoded = rows
            .iter()
            .map(|row| format!("{}\n", serde_json::to_string(row).unwrap()))
            .collect::<String>();
        std::fs::write(&path, encoded).unwrap();
        let owner = server(
            directory.path(),
            chat(false, false),
            &script,
            &policy,
            false,
        );
        let cold = open(&owner, "chat", &id).await;
        let before = std::fs::read(&path).unwrap();
        policy.clear();
        let metadata = cold
            .tool_facts(ToolFactsQuery {
                limit: Some(1),
                cursor: metadata_cursor.as_deref(),
                ..query("r1", &main)
            })
            .unwrap();
        assert_eq!(metadata["items"][0]["name"], "unknown_tool");
        assert_eq!(metadata["items"][0]["status"], "not-executed");
        assert!(metadata["items"][0].get("prepared").is_none());
        error(
            &cold,
            ToolFactsQuery {
                limit: Some(1),
                cursor: material_cursor.as_deref(),
                ..query("r1", &main)
            },
            if shape == "malformed" {
                "corrupt-session"
            } else {
                "authorization-unavailable"
            },
            503,
        );
        assert!(
            !policy
                .reads
                .lock()
                .unwrap()
                .iter()
                .any(|read| read.get("tool").is_some())
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
        owner.close().await;
    }
}

struct CompactScript {
    parent: AtomicUsize,
    child: AtomicUsize,
    summaries: AtomicUsize,
}
#[async_trait]
impl Protocol for CompactScript {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let messages = request["payload"]["messages"].as_array().unwrap();
        let prefix = messages[0]["content"].as_str().unwrap();
        let result = if request["payload"].get("tools").is_none() {
            if messages.last().unwrap()["content"] == "question compressed" {
                text()
            } else {
                self.summaries.fetch_add(1, Ordering::SeqCst);
                let summary = [
                    "任务与约束",
                    "事实与证据",
                    "已完成动作",
                    "未决问题",
                    "当时的工作位置",
                ]
                .map(|heading| format!("{heading}\n无记录"))
                .join("\n");
                json!({"type":"result","text":summary,"stop":"stop"})
            }
        } else if prefix.contains("Child lane") {
            match self.child.fetch_add(1, Ordering::SeqCst) {
                0 => {
                    let parent = prefix
                        .split("parent conversation ID is ")
                        .nth(1)
                        .unwrap()
                        .split('.')
                        .next()
                        .unwrap();
                    tool(
                        "conversation_message",
                        json!({"mode":"ask","conversationId":parent,"content":"question compressed"}),
                    )
                }
                1 => tool("end", json!({"done":true})),
                _ => panic!("unexpected child sample"),
            }
        } else {
            match self.parent.fetch_add(1, Ordering::SeqCst) {
                n @ 0..=3 => tool("fetch", json!({"resource":format!("compressed-{n}")})),
                4 => tool(
                    "conversation_create",
                    json!({"key":"worker","target":"worker"}),
                ),
                5 => text(),
                _ => panic!("unexpected main sample"),
            }
        };
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

#[tokio::test]
async fn ask_of_adopted_summary_rechecks_original_compacted_material_and_cold_snapshot() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let policy = Arc::new(Policy::default());
    let protocol = Arc::new(CompactScript {
        parent: AtomicUsize::new(0),
        child: AtomicUsize::new(0),
        summaries: AtomicUsize::new(0),
    });
    let mut definition = fetch();
    definition.execute = Arc::new(|_| Box::pin(async { Ok(json!("x".repeat(6000))) }));
    definition.to_model = Some(Arc::new(|value| Ok(value.as_str().unwrap().to_owned())));
    let declaration = chat(true, true);
    let make_server = || {
        AgentServer::create(ServerOptions {
        data_dir:directory.path().into(),channels:vec![declaration.clone()],mcp_sources: Vec::new(), registered_tools:vec![definition.clone()],
        providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8000,"maxOutputTokens":512}]})],
        authorize:policy.authorize(),resolve_credential:Arc::new(|_,_|Ok("secret".into())),protocol:Some(protocol.clone()),
    }).unwrap()
    };
    let owner = make_server();
    let session = open(&owner, "chat", &id).await;
    completed(&session, "compressed").await;
    assert!(
        protocol.summaries.load(Ordering::SeqCst) > 0,
        "parent={} child={}",
        protocol.parent.load(Ordering::SeqCst),
        protocol.child.load(Ordering::SeqCst)
    );
    let saved = records(directory.path(), "chat", &id);
    assert!(saved.keys().any(|key| key.starts_with("compaction:")));
    let ask = saved
        .iter()
        .find(|(key, request)| key.starts_with("request:") && request["purpose"] == "ask")
        .unwrap()
        .1;
    assert!(
        !ask["messages"].to_string().contains("compressed-0"),
        "first material should have been replaced by the adopted summary"
    );
    let activity = session.activity(Default::default()).unwrap();
    let child = activity["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| !entry["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap();
    let cursor = one_item_cursor(&session, query("compressed", child), "conversation_message");
    let selected = ToolFactsQuery {
        limit: Some(1),
        cursor: cursor.as_deref(),
        ..query("compressed", child)
    };
    policy.clear();
    let page = session.tool_facts(selected).unwrap();
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|access| access["tool"]["arguments"]["resource"] == "compressed-0")
    );
    *policy.denied_resource.lock().unwrap() = Some("compressed-0".into());
    error(&session, selected, "forbidden", 403);
    *policy.denied_resource.lock().unwrap() = None;
    let before = bytes(directory.path(), "chat", &id);
    owner.close().await;
    let owner = make_server();
    let cold = open(&owner, "chat", &id).await;
    assert_eq!(cold.tool_facts(selected).unwrap(), page);
    *policy.denied_resource.lock().unwrap() = Some("compressed-0".into());
    error(&cold, selected, "forbidden", 403);
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    owner.close().await;
}

/// Obtain public continuation tokens immediately before each item, so closure
/// tests can read a system item independently of its original producer's page.
fn one_item_cursor(session: &Session, scope: ToolFactsQuery<'_>, wanted: &str) -> Option<String> {
    let mut cursor = None;
    loop {
        let page = session
            .tool_facts(ToolFactsQuery {
                limit: Some(1),
                cursor: cursor.as_deref(),
                ..scope
            })
            .unwrap();
        if page["items"][0]["name"] == wanted {
            return cursor;
        }
        cursor = Some(
            page["nextCursor"]
                .as_str()
                .expect("wanted item missing")
                .to_owned(),
        );
    }
}
fn read_last_artifact(request: &Value) -> Value {
    let message = request["payload"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|message| message["role"] == "tool" && message["name"] == "fetch")
        .unwrap();
    // 回执公布的是 p1. 定位符。读取仍用证据文件自己的内容摘要。
    let _ = message;
    let reference = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&json!({"blob": "证据".repeat(4000)})).unwrap())
    );
    tool(
        "read_artifact",
        json!({"artifactRef":reference,"offset":0,"limit":32}),
    )
}

#[tokio::test]
async fn artifact_reader_authorizes_earliest_original_producer_and_failed_lookup_is_self_only() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(false, true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push("Main lane", tool("fetch", json!({"resource":"earliest"})));
    script.dynamic("Main lane", Box::new(read_last_artifact));
    // Identical evidence digest, different later producer: later grants never
    // replace the original earliest producer's current authority.
    script.push("Main lane", tool("fetch", json!({"resource":"later"})));
    script.push("Main lane", text());
    completed(&session, "r1").await;
    let main = cid(&session);
    let cursor = one_item_cursor(&session, query("r1", &main), "read_artifact");
    let selected = ToolFactsQuery {
        limit: Some(1),
        cursor: cursor.as_deref(),
        ..query("r1", &main)
    };
    policy.clear();
    *policy.denied_resource.lock().unwrap() = Some("later".into());
    let page = session.tool_facts(selected).unwrap();
    assert_eq!(page["items"][0]["status"], "completed");
    let read_call_ref = page["items"][0]["callRef"].as_str().unwrap();
    let journal =
        std::fs::read_to_string(directory.path().join("chat").join(format!("{id}.jsonl"))).unwrap();
    let mut call_map = std::collections::BTreeMap::new();
    for line in journal.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        for change in row["changes"].as_array().unwrap() {
            if let Some(call_ref) = change["id"]
                .as_str()
                .and_then(|key| key.strip_prefix("call:"))
            {
                call_map.insert(call_ref.to_owned(), change["value"].clone());
            }
        }
    }
    let earliest_fetch = call_map
        .values()
        .find(|call| call["name"] == "fetch" && call["prepared"]["resource"] == "earliest")
        .unwrap();
    let read_record = call_map.get(read_call_ref).unwrap();
    assert_eq!(read_record["producerCallRef"], earliest_fetch["callRef"]);
    assert!(read_record["evidence"]["value"].is_object());
    assert!(read_record.get("continuation").is_none());
    let accesses = policy.reads.lock().unwrap().clone();
    assert_eq!(accesses[1]["tool"]["name"], "read_artifact");
    assert!(
        accesses
            .iter()
            .any(|access| access["tool"]["arguments"]["resource"] == "earliest")
    );
    assert!(
        !accesses
            .iter()
            .any(|access| access["tool"]["arguments"]["resource"] == "later")
    );
    *policy.denied_resource.lock().unwrap() = Some("earliest".into());
    error(&session, selected, "forbidden", 403);
    policy.mode.store(4, Ordering::SeqCst);
    error(&session, selected, "authorization-unavailable", 503);
    policy.mode.store(0, Ordering::SeqCst);
    *policy.denied_resource.lock().unwrap() = None;
    script.push(
        "Main lane",
        tool(
            "read_artifact",
            json!({"artifactRef":"0".repeat(64),"offset":0,"limit":32}),
        ),
    );
    script.push("Main lane", tool("fetch", json!({"resource":"later-only"})));
    script.push("Main lane", text());
    completed(&session, "failed").await;
    let failed_cursor = one_item_cursor(&session, query("failed", &main), "read_artifact");
    policy.mode.store(3, Ordering::SeqCst);
    policy.clear();
    let failed = session
        .tool_facts(ToolFactsQuery {
            limit: Some(1),
            cursor: failed_cursor.as_deref(),
            ..query("failed", &main)
        })
        .unwrap();
    assert_eq!(failed["items"][0]["status"], "failed");
    assert!(
        !policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|read| read["tool"]["name"] == "fetch")
    );
    policy.mode.store(0, Ordering::SeqCst);
    owner.close().await;
}

#[tokio::test]
async fn observe_uses_original_evidence_counts_and_excludes_later_target_material() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(true, true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push(
        "Child lane",
        tool("fetch", json!({"resource":"observed-prefix"})),
    );
    let child_gate = script.held(
        "Child lane",
        tool("fetch", json!({"resource":"unobserved-later"})),
    );
    script.push("Child lane", tool("end", json!({"done":true})));
    script.push(
        "Main lane",
        tool(
            "conversation_create",
            json!({"key":"worker","target":"worker"}),
        ),
    );
    let observe_gate = script.held(
        "Main lane",
        tool("conversation_observe", json!({"wait":false})),
    );
    let finish_gate = script.held("Main lane", text());
    let submission = session.submit("observed", "go").unwrap();
    entered(&child_gate).await;
    entered(&observe_gate).await;
    observe_gate.release.notify_one();
    entered(&finish_gate).await;
    child_gate.release.notify_one();
    finish_gate.release.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let main = cid(&session);
    let cursor = one_item_cursor(&session, query("observed", &main), "conversation_observe");
    let selected = ToolFactsQuery {
        limit: Some(1),
        cursor: cursor.as_deref(),
        ..query("observed", &main)
    };
    *policy.denied_resource.lock().unwrap() = Some("unobserved-later".into());
    policy.clear();
    let page = session.tool_facts(selected).unwrap();
    assert_eq!(page["items"][0]["name"], "conversation_observe");
    let accesses = policy.reads.lock().unwrap().clone();
    assert_eq!(accesses[1]["tool"]["name"], "conversation_observe");
    assert!(
        accesses
            .iter()
            .any(|read| read["tool"]["arguments"]["resource"] == "observed-prefix")
    );
    assert!(
        !accesses
            .iter()
            .any(|read| read["tool"]["arguments"]["resource"] == "unobserved-later")
    );
    *policy.denied_resource.lock().unwrap() = Some("observed-prefix".into());
    error(&session, selected, "forbidden", 403);
    *policy.denied_resource.lock().unwrap() = None;
    owner.close().await;
    let owner = server(directory.path(), chat(true, true), &script, &policy, true);
    let cold = open(&owner, "chat", &id).await;
    *policy.denied_resource.lock().unwrap() = Some("unobserved-later".into());
    assert_eq!(cold.tool_facts(selected).unwrap(), page);
    owner.close().await;
}

fn ask_created(request: &Value, question: &str) -> Value {
    let receipt = request["payload"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "tool" && message["name"] == "conversation_create")
        .unwrap();
    let created: Value = serde_json::from_str(receipt["content"].as_str().unwrap()).unwrap();
    tool(
        "conversation_message",
        json!({"mode":"ask","conversationId":created["conversationId"],"content":question}),
    )
}

#[tokio::test]
async fn serial_asks_follow_their_own_frozen_windows_and_recursive_artifact_sources() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), chat(true, true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push(
        "Child lane",
        tool(
            "fetch",
            json!({"resource":"ask-original","pad":"p".repeat(70000)}),
        ),
    );
    script.dynamic("Child lane", Box::new(read_last_artifact));
    script.push("Child lane", tool("end", json!({"done":true})));
    script.push("Child lane", text());
    script.push("Child lane", text()); // the two independent inquiries
    script.push(
        "Main lane",
        tool(
            "conversation_create",
            json!({"key":"worker","target":"worker"}),
        ),
    );
    script.push(
        "Main lane",
        tool("conversation_observe", json!({"wait":true})),
    );
    script.dynamic(
        "Main lane",
        Box::new(|request| ask_created(request, "question one")),
    );
    script.dynamic(
        "Main lane",
        Box::new(|request| ask_created(request, "question two")),
    );
    script.push(
        "Main lane",
        tool("fetch", json!({"resource":"unrelated-later"})),
    );
    script.push("Main lane", text());
    completed(&session, "asks").await;
    let main = cid(&session);
    // Discover each actual ask's public page, retaining its preceding token.
    let mut cursor = None;
    let mut asks = Vec::new();
    loop {
        let page = session
            .tool_facts(ToolFactsQuery {
                limit: Some(1),
                cursor: cursor.as_deref(),
                ..query("asks", &main)
            })
            .unwrap();
        if page["items"][0]["name"] == "conversation_message" {
            asks.push((cursor.clone(), page));
        }
        let next = session
            .tool_facts(ToolFactsQuery {
                limit: Some(1),
                cursor: cursor.as_deref(),
                ..query("asks", &main)
            })
            .unwrap()["nextCursor"]
            .clone();
        if next.is_null() {
            break;
        }
        cursor = Some(next.as_str().unwrap().to_owned());
    }
    assert_eq!(asks.len(), 2);
    let before = bytes(directory.path(), "chat", &id);
    *policy.denied_resource.lock().unwrap() = Some("unrelated-later".into());
    for (cursor, original) in &asks {
        let selected = ToolFactsQuery {
            limit: Some(1),
            cursor: cursor.as_deref(),
            ..query("asks", &main)
        };
        policy.clear();
        assert_eq!(session.tool_facts(selected).unwrap(), *original);
        let accesses = policy.reads.lock().unwrap().clone();
        assert_eq!(accesses[1]["tool"]["name"], "conversation_message");
        assert!(
            accesses
                .iter()
                .any(|read| read["tool"]["arguments"]["resource"] == "ask-original")
        );
        assert!(
            !accesses
                .iter()
                .any(|read| read["tool"]["arguments"]["resource"] == "unrelated-later")
        );
        *policy.denied_resource.lock().unwrap() = Some("ask-original".into());
        error(&session, selected, "forbidden", 403);
        *policy.denied_resource.lock().unwrap() = Some("unrelated-later".into());
    }
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    owner.close().await;
    let owner = server(directory.path(), chat(true, true), &script, &policy, true);
    let cold = open(&owner, "chat", &id).await;
    for (cursor, original) in &asks {
        assert_eq!(
            cold.tool_facts(ToolFactsQuery {
                limit: Some(1),
                cursor: cursor.as_deref(),
                ..query("asks", &main)
            })
            .unwrap(),
            *original
        );
    }
    owner.close().await;
}

#[tokio::test]
async fn p1_fact_read_fixes_gate1_sources_enforces_dual_gate_order_and_zero_prepared_io_on_op_denial()
 {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());

    #[derive(Default)]
    struct GatePolicy {
        reads: Mutex<Vec<Value>>,
        deny_read_artifact_op: std::sync::atomic::AtomicBool,
        denied_resource: Mutex<Option<String>>,
    }
    let gate_policy = Arc::new(GatePolicy::default());
    let auth_policy = Arc::clone(&gate_policy);
    let authorize: Authorize = Arc::new(move |access: &Value| {
        if access["action"] != "read" {
            return Decision::Allow;
        }
        auth_policy.reads.lock().unwrap().push(access.clone());
        let name = access["tool"]["name"].as_str().unwrap_or_default();
        if name == "read_artifact" && auth_policy.deny_read_artifact_op.load(Ordering::SeqCst) {
            return Decision::Deny;
        }
        if name == "fetch"
            && auth_policy.denied_resource.lock().unwrap().as_deref()
                == access["tool"]["arguments"]["resource"].as_str()
        {
            return Decision::Deny;
        }
        Decision::Allow
    });

    let owner = AgentServer::create(ServerOptions {
        data_dir: directory.path().into(),
        channels: vec![chat(false, true)],
        mcp_sources: Vec::new(),
        registered_tools: vec![fetch()],
        providers: vec![json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 1000000, "maxOutputTokens": 512}],
        })],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(script.clone()),
    })
    .unwrap();
    let session = open(&owner, "chat", &id).await;

    // 生产者的 prepared 超过 64 KiB，落盘为 preparedRef 附件。
    let original_args = json!({"resource": "secret-p1", "pad": "p".repeat(70_000)});
    script.push("Main lane", tool("fetch", original_args.clone()));
    script.dynamic(
        "Main lane",
        Box::new(|request| {
            let content = request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .rev()
                .find(|m| m["role"] == "tool" && m["name"] == "fetch")
                .unwrap()["content"]
                .as_str()
                .unwrap();
            let call_line = content.lines().last().unwrap();
            let args: Value = serde_json::from_str(
                call_line
                    .strip_prefix("read_artifact(")
                    .unwrap()
                    .strip_suffix(')')
                    .unwrap(),
            )
            .unwrap();
            tool(
                "read_artifact",
                json!({"artifactRef": args["artifactRef"], "offset": args["offset"], "limit": 64}),
            )
        }),
    );
    script.push("Main lane", text());
    completed(&session, "r1").await;

    let main = cid(&session);
    let all = records(directory.path(), "chat", &id);
    let fetch_call = all
        .values()
        .find(|v| v["name"] == "fetch" && v["status"] == "succeeded")
        .unwrap()
        .clone();
    let read_call = all
        .values()
        .find(|v| v["name"] == "read_artifact" && v["status"] == "succeeded")
        .unwrap()
        .clone();
    assert_eq!(read_call["producerCallRef"], fetch_call["callRef"]);
    assert_eq!(read_call["sources"], json!(["original-documents"]));
    let prep_ref = fetch_call["prepared"]["preparedRef"]
        .as_str()
        .expect("large prepared must be stored as preparedRef")
        .to_owned();
    let prep_path = directory
        .path()
        .join("chat")
        .join(format!("{id}.artifacts"))
        .join(format!("{prep_ref}.json"));
    let saved_prep = std::fs::read(&prep_path).unwrap();

    let single_cursor = one_item_cursor(&session, query("r1", &main), "read_artifact");
    let single_query = ToolFactsQuery {
        limit: Some(1),
        cursor: single_cursor.as_deref(),
        ..query("r1", &main)
    };
    let read_call_ref = read_call["callRef"].as_str().unwrap().to_owned();
    let val_query = solaris_agent::ToolValueQuery {
        request_id: "r1",
        call_ref: &read_call_ref,
        field: "evidence",
        conversation_id: Some(&main),
        ..Default::default()
    };

    // 1) 允许路径：两道门顺序必须是 Gate 1 (read_artifact + 原产出冻结 sources) -> Gate 2 (fetch + 原 prepared + 同 sources)。
    gate_policy.reads.lock().unwrap().clear();
    let page = session.tool_facts(single_query).unwrap();
    assert_eq!(page["items"][0]["name"], "read_artifact");
    let reads = gate_policy.reads.lock().unwrap().clone();
    let g1_pos = reads
        .iter()
        .position(|a| a["tool"]["name"] == "read_artifact")
        .expect("Gate 1 read_artifact");
    let g2_pos = reads
        .iter()
        .position(|a| a["tool"]["name"] == "fetch")
        .expect("Gate 2 fetch");
    assert!(g1_pos < g2_pos, "Gate 1 must precede Gate 2: {reads:?}");
    assert_eq!(reads[g1_pos]["sources"], json!(["original-documents"]));
    assert_eq!(reads[g1_pos]["tool"]["arguments"], read_call["prepared"]);
    assert_eq!(reads[g2_pos]["sources"], json!(["original-documents"]));
    assert_eq!(reads[g2_pos]["tool"]["arguments"]["resource"], "secret-p1");
    assert_eq!(reads[g2_pos]["tool"]["arguments"]["normalized"], true);

    // 2) 仅撤原生产者特定 prepared 资源而来源级与 read_artifact 操作仍允许 -> 第二道门拒绝，零交付。
    *gate_policy.denied_resource.lock().unwrap() = Some("secret-p1".into());
    gate_policy.reads.lock().unwrap().clear();
    error(&session, single_query, "forbidden", 403);
    let reads = gate_policy.reads.lock().unwrap().clone();
    let g1_pos = reads
        .iter()
        .position(|a| a["tool"]["name"] == "read_artifact")
        .expect("Gate 1 checked before Gate 2");
    let g2_pos = reads
        .iter()
        .position(|a| a["tool"]["name"] == "fetch")
        .expect("Gate 2 denied resource");
    assert!(g1_pos < g2_pos);
    assert_eq!(reads[g1_pos]["sources"], json!(["original-documents"]));
    assert_eq!(
        session.read_tool_value(val_query).unwrap_err().code,
        "forbidden"
    );
    *gate_policy.denied_resource.lock().unwrap() = None;

    // 3) 仅拒 read_artifact 操作 -> 第一道门拒绝且原 preparedRef 附件 I/O 为零（删掉 preparedRef 文件仍返回 403 而非 corrupt-session）。
    std::fs::remove_file(&prep_path).unwrap();
    gate_policy
        .deny_read_artifact_op
        .store(true, Ordering::SeqCst);
    for q in [single_query, query("r1", &main)] {
        gate_policy.reads.lock().unwrap().clear();
        error(&session, q, "forbidden", 403);
        let reads = gate_policy.reads.lock().unwrap().clone();
        assert!(
            reads.iter().any(|a| a["tool"]["name"] == "read_artifact"
                && a["sources"] == json!(["original-documents"])),
            "Gate 1 must carry frozen producer sources: {reads:?}"
        );
        assert!(
            !reads.iter().any(|a| a["tool"]["name"] == "fetch"),
            "Gate 2 must not run when Gate 1 denies: {reads:?}"
        );
    }
    assert_eq!(
        session.read_tool_value(val_query).unwrap_err().code,
        "forbidden"
    );
    gate_policy
        .deny_read_artifact_op
        .store(false, Ordering::SeqCst);
    std::fs::write(&prep_path, &saved_prep).unwrap();
    assert!(session.tool_facts(single_query).is_ok());
    assert!(session.read_tool_value(val_query).is_ok());
    owner.close().await;
}

#[tokio::test]
async fn p1_fact_read_rejects_missing_or_mismatched_producer_call_ref_without_fallback() {
    let _serial = SERIAL.lock().await;
    for case in [
        "missing_locator",
        "wrong_same_conv_producer",
        "non_succeeded_producer",
    ] {
        let directory = tempfile::tempdir().unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let owner = server(directory.path(), chat(false, true), &script, &policy, true);
        let session = open(&owner, "chat", &id).await;
        script.push("Main lane", tool("fetch", json!({"resource": "first"})));
        script.push("Main lane", tool("fetch", json!({"resource": "second"})));
        script.dynamic(
            "Main lane",
            Box::new(|request| {
                let content = request["payload"]["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .rev()
                    .find(|m| m["role"] == "tool" && m["name"] == "fetch")
                    .unwrap()["content"]
                    .as_str()
                    .unwrap();
                let call_line = content.lines().last().unwrap();
                let args: Value = serde_json::from_str(
                    call_line
                        .strip_prefix("read_artifact(")
                        .unwrap()
                        .strip_suffix(')')
                        .unwrap(),
                )
                .unwrap();
                tool(
                    "read_artifact",
                    json!({"artifactRef": args["artifactRef"], "offset": args["offset"], "limit": 32}),
                )
            }),
        );
        script.push("Main lane", text());
        completed(&session, "r1").await;
        let main = cid(&session);
        let read_cursor = one_item_cursor(&session, query("r1", &main), "read_artifact");
        let all = records(directory.path(), "chat", &id);
        let first_fetch = all
            .values()
            .find(|v| v["name"] == "fetch" && v["prepared"]["resource"] == "first")
            .unwrap()["callRef"]
            .as_str()
            .unwrap()
            .to_owned();
        let second_fetch = all
            .values()
            .find(|v| v["name"] == "fetch" && v["prepared"]["resource"] == "second")
            .unwrap()["callRef"]
            .as_str()
            .unwrap()
            .to_owned();
        let read_ref = all
            .values()
            .find(|v| v["name"] == "read_artifact" && v["status"] == "succeeded")
            .unwrap()["callRef"]
            .as_str()
            .unwrap()
            .to_owned();
        owner.close().await;

        let journal_path = directory.path().join("chat").join(format!("{id}.jsonl"));
        let rewritten: Vec<String> = std::fs::read_to_string(&journal_path)
            .unwrap()
            .lines()
            .map(|line| {
                let mut row: Value = serde_json::from_str(line).unwrap();
                for change in row["changes"].as_array_mut().unwrap() {
                    if case == "missing_locator"
                        && change["id"] == format!("call:{read_ref}")
                        && change["value"]["status"] == "succeeded"
                    {
                        change["value"]
                            .as_object_mut()
                            .unwrap()
                            .remove("producerCallRef");
                    } else if case == "wrong_same_conv_producer"
                        && change["id"] == format!("call:{read_ref}")
                        && change["value"]["status"] == "succeeded"
                    {
                        // 指向同对话另一条相同输出字节但非该 p1 的 fetch 调用，不得回退到 owned_refs。
                        change["value"]["producerCallRef"] = json!(first_fetch);
                    } else if case == "non_succeeded_producer"
                        && change["id"] == format!("call:{second_fetch}")
                        && change["value"]["status"] == "succeeded"
                    {
                        change["value"]["status"] = json!("failed");
                    }
                }
                serde_json::to_string(&row).unwrap()
            })
            .collect();
        std::fs::write(&journal_path, rewritten.join("\n") + "\n").unwrap();

        let owner2 = server(directory.path(), chat(false, true), &script, &policy, true);
        let cold = open(&owner2, "chat", &id).await;
        error(
            &cold,
            ToolFactsQuery {
                limit: Some(1),
                cursor: read_cursor.as_deref(),
                ..query("r1", &main)
            },
            "corrupt-session",
            503,
        );
        let val_err = cold
            .read_tool_value(solaris_agent::ToolValueQuery {
                request_id: "r1",
                call_ref: &read_ref,
                field: "evidence",
                conversation_id: Some(&main),
                ..Default::default()
            })
            .unwrap_err();
        assert_eq!(
            (val_err.code.as_str(), val_err.status),
            ("corrupt-session", 503),
            "{case}"
        );
        let msg_err = cold.messages(Default::default()).unwrap_err();
        assert_eq!(
            (msg_err.code.as_str(), msg_err.status),
            ("corrupt-session", 503),
            "{case}"
        );
        owner2.close().await;
    }
}
