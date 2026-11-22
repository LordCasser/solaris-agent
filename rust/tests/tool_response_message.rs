//! Real tool declaration producers: adopted response identity, original batches, next freeze and cold reads.
//! Protocol fixtures control model results; the large-body case uses the default local HTTP adapter.
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    Advance, AgentServer, Authorize, Channel, Decision, Delegation, Error, InteractiveChannel,
    LoopChannel, MessageQuery, ModelStream, Protocol, Replay, ServerOptions, Session,
    ToolDefinition, WorkflowChannel, WorkflowConfiguration,
};
use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(10);
const WINDOW: u64 = 2_000_000;
fn ordered(text: &str) -> Value {
    json!([{"type":"reasoning","text":"先🙂"},{"type":"text","text":""},
        {"type":"reasoning","text":""},{"type":"text","text":text},
        {"type":"reasoning","text":"后\\\""},{"type":"reasoning","text":"邻"}])
}
fn result(text: &str, calls: &[(&str, &str)]) -> Value {
    json!({"type":"result","text":text,"blocks":ordered(text),"stop":"tools",
        "responseRef":"provider-forgery",
        "toolCalls":calls.iter().enumerate().map(|(i,(name,args))| json!({
            "id":format!("provider-{i}"),"name":name,"arguments":args})).collect::<Vec<_>>()})
}
// Investigation, loop, and child controls still finish through the enabled end tool.
fn end() -> Value {
    result("end narration", &[("end", "{\"answer\":\"done\"}")])
}
// An interactive main turn only accepts this plain final. An unexpected end there
// is an ordinary tool-not-allowed, not a completion and not an invalid batch.
fn plain() -> Value {
    json!({"type":"result","text":"done","stop":"stop"})
}
#[derive(Default)]
struct Script {
    lanes: Mutex<BTreeMap<String, VecDeque<Value>>>,
    requests: Mutex<Vec<Value>>,
}
impl Script {
    fn lane(&self, name: &str, replies: Vec<Value>) {
        self.lanes
            .lock()
            .unwrap()
            .insert(name.into(), replies.into());
    }
    fn requests(&self) -> Vec<Value> {
        self.requests.lock().unwrap().clone()
    }
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let prefix = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap();
        let lane = if prefix.contains("CHILD_MARKER") {
            "child"
        } else {
            "parent"
        };
        self.requests.lock().unwrap().push(request);
        let reply = self
            .lanes
            .lock()
            .unwrap()
            .get_mut(lane)
            .unwrap()
            .pop_front()
            .expect("unexpected model call");
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(reply) },
        )))
    }
}
#[derive(Default)]
struct Policy {
    model: AtomicU8,
    producer: AtomicU8,
    reads: Mutex<Vec<Value>>,
    executions: AtomicUsize,
    execution_rows: Mutex<Vec<Vec<Value>>>,
    tool_text: Mutex<Option<String>>,
    credentials: AtomicUsize,
}
impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = self.clone();
        Arc::new(move |access| {
            if access["action"] == "read" {
                policy.reads.lock().unwrap().push(access.clone());
                let mode = if access.get("model").is_some() {
                    policy.model.load(Ordering::SeqCst)
                } else if access["tool"]["name"] == "fetch" {
                    policy.producer.load(Ordering::SeqCst)
                } else {
                    0
                };
                return match mode {
                    1 => Decision::Deny,
                    2 => Decision::Unknown,
                    _ => Decision::Allow,
                };
            }
            Decision::Allow
        })
    }
}
struct Fixture {
    dir: tempfile::TempDir,
    id: String,
    script: Arc<Script>,
    policy: Arc<Policy>,
}
impl Fixture {
    fn new() -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            id: uuid::Uuid::new_v4().to_string(),
            script: Arc::new(Script::default()),
            policy: Arc::new(Policy::default()),
        }
    }
    fn file(&self, kind: &str) -> PathBuf {
        self.dir
            .path()
            .join(kind)
            .join(format!("{}.jsonl", self.id))
    }
    fn rows(&self, kind: &str) -> Vec<Value> {
        std::fs::read_to_string(self.file(kind))
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
    fn records(&self, kind: &str) -> BTreeMap<String, Value> {
        self.rows(kind)
            .into_iter()
            .flat_map(|row| row["changes"].as_array().unwrap().clone())
            .map(|c| (c["id"].as_str().unwrap().to_owned(), c["value"].clone()))
            .collect()
    }
    fn configuration(&self, child: bool) -> WorkflowConfiguration {
        WorkflowConfiguration {
            name: if child { "child" } else { "probe" }.into(),
            model: "prov/text".into(),
            instructions: if child {
                "CHILD_MARKER"
            } else {
                "PARENT_MARKER"
            }
            .into(),
            tools: Some(vec!["fetch".into()]),
            end: Some(json!({"type":"object"})),
            ..Default::default()
        }
    }
    fn channel(&self, kind: &str, parallel: bool, children: bool) -> Channel {
        let delegation = children.then(|| Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![self.configuration(true)],
        });
        let advance: Advance = Arc::new(|_, context| {
            Box::pin(async move {
                let candidate = context.investigate("k", "probe", Some("material")).await?;
                context.finish(candidate)?;
                Ok(())
            })
        });
        match kind {
            "chat" => InteractiveChannel {
                name: kind.into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "PARENT_MARKER".into(),
                tools: Some(vec!["fetch".into()]),
                max_concurrent_tools: parallel.then_some(2),
                delegation,
                ..Default::default()
            }
            .into(),
            "flow" => WorkflowChannel {
                recall: None,
                configuration_declaration: Default::default(),
                knowledge: Default::default(),
                configuration: None,
                name: kind.into(),
                version: "1".into(),
                configurations: vec![self.configuration(false)],
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: parallel.then_some(2),
                progress: None,
                initial: Arc::new(|_| Ok(json!({}))),
                advance,
                read_output: None,
                delegation,
                timeout_ms: None,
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
                timeout_ms: None,
                configurations: vec![self.configuration(false)],
                max_model_calls: None,
                max_tool_calls: None,
                max_concurrent_tools: parallel.then_some(2),
                progress: None,
                initial: Arc::new(|_| Ok(json!({}))),
                advance,
                read_output: None,
                delegation: None,
            }
            .into(),
            _ => unreachable!(),
        }
    }
    fn server(
        &self,
        kind: &str,
        replay: Replay,
        parallel: bool,
        children: bool,
        endpoint: Option<&str>,
        window: u64,
    ) -> AgentServer {
        let policy = self.policy.clone();
        let credentials = self.policy.clone();
        let file = self.file(kind);
        AgentServer::create(ServerOptions { data_dir: self.dir.path().into(),
            channels: vec![self.channel(kind, parallel, children)],
            providers: vec![json!({"id":"prov","type":"chat-completions",
                "baseUrl":endpoint.unwrap_or("https://example.invalid/v1"),
                "auth":{"scheme":"bearer","credentialRef":"key"},
                "models":[{"id":"text","contextTokens":window,"maxOutputTokens":if endpoint.is_some() { 500_000 } else { 200 }}]})],
            mcp_sources: Vec::new(), registered_tools: vec![ToolDefinition { name: "fetch".into(), description: "Fetch original material".into(),
                parameters: json!({"type":"object"}), parse: None, replay,
                execute: Arc::new(move |_| { policy.executions.fetch_add(1, Ordering::SeqCst);
                    let rows = std::fs::read_to_string(&file).unwrap().lines()
                        .map(|line| serde_json::from_str(line).unwrap()).collect();
                    policy.execution_rows.lock().unwrap().push(rows);
                    let text = policy.tool_text.lock().unwrap().clone().unwrap_or_else(|| "tool receipt".into());
                    Box::pin(async move { Ok(json!(text)) }) }),
                to_model: None, sources: vec!["original-notes".into()] }],
            authorize: self.policy.authorize(),
            resolve_credential: Arc::new(move |_,_| { credentials.credentials.fetch_add(1, Ordering::SeqCst); Ok("local-test-secret".into()) }),
            protocol: if endpoint.is_some() { None } else { Some(self.script.clone()) },
        }).unwrap()
    }
    async fn open(&self, server: &AgentServer, kind: &str) -> Arc<Session> {
        server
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
async fn done(session: &Arc<Session>, _kind: &str) {
    let value = tokio::time::timeout(WAIT, session.submit("r1", "material").unwrap().wait())
        .await
        .unwrap();
    assert_eq!(value["status"], "completed", "{value}");
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
}
fn declarations(records: &BTreeMap<String, Value>) -> Vec<(&String, &Value)> {
    records
        .iter()
        .filter(|(k, v)| {
            k.starts_with("message:") && v["role"] == "assistant" && v.get("toolCalls").is_some()
        })
        .collect()
}
fn assert_message(message: &Value, expected: &Value, reference: &str) {
    assert_eq!(message["content"], expected["text"]);
    assert_eq!(message["blocks"], expected["blocks"]);
    assert_eq!(message["responseRef"], reference);
    assert_ne!(reference, "provider-forgery");
}

#[tokio::test]
async fn main_declaration_enters_the_next_frozen_request_with_the_actual_adopted_response() {
    let f = Fixture::new();
    let first = result("声明正文🙂\\\"", &[("fetch", "{\"q\":1}")]);
    f.script.lane("parent", vec![first.clone(), plain()]);
    let server = f.server("chat", Replay::Safe, false, false, None, WINDOW);
    let session = f.open(&server, "chat").await;
    done(&session, "chat").await;
    let sent = f.script.requests();
    let declaration = sent[1]["payload"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "assistant")
        .unwrap();
    let records = f.records("chat");
    let (key, original) = records
        .iter()
        .find(|(k, v)| {
            k.starts_with("request:")
                && v["result"]["stop"] == "tools"
                && v["resultBody"].is_null()
                && v["result"]["blocks"] == first["blocks"]
        })
        .unwrap();
    let reference = key.strip_prefix("request:").unwrap();
    assert_message(declaration, &first, reference);
    assert_eq!(declaration["turnId"], original["owner"]["turnId"]);
    assert_eq!(
        original["historySource"]["conversationId"],
        records["conversation:main"]["conversationId"]
    );
    assert_eq!(declaration["toolCalls"][0]["id"], "provider-0");
    assert_eq!(declaration["toolCalls"][0]["arguments"], "{\"q\":1}");
    assert_eq!(
        session.response(reference).unwrap()["blocks"],
        first["blocks"]
    );
    server.close().await;
}

#[tokio::test]
async fn safe_unsafe_parallel_end_and_invalid_batches_keep_declaration_first_and_original_pairing()
{
    for mode in ["safe", "unsafe", "parallel", "end", "invalid"] {
        let f = Fixture::new();
        let calls = match mode {
            "parallel" => vec![("fetch", "{}"), ("fetch", "{\"q\":2}")],
            "end" => vec![("end", "{\"answer\":\"done\"}")],
            "invalid" => vec![("end", "{}"), ("fetch", "{}")],
            _ => vec![("fetch", "{}")],
        };
        let first = result("original batch narration", &calls);
        f.script.lane("parent", vec![first.clone(), plain()]);
        let server = f.server(
            "chat",
            if mode == "unsafe" {
                Replay::Unsafe
            } else {
                Replay::Safe
            },
            mode == "parallel",
            false,
            None,
            WINDOW,
        );
        let session = f.open(&server, "chat").await;
        done(&session, "chat").await;
        let rows = f.rows("chat");
        let declaration_row = rows
            .iter()
            .find(|row| {
                row["changes"].as_array().unwrap().iter().any(|c| {
                    c["value"]["role"] == "assistant"
                        && c["value"]["toolCalls"][0]["name"] == calls[0].0
                })
            })
            .unwrap();
        let changes = declaration_row["changes"].as_array().unwrap();
        assert_eq!(
            changes
                .iter()
                .filter(|c| c["id"].as_str().unwrap().starts_with("message:"))
                .count(),
            1,
            "{mode}"
        );
        let message = &changes
            .iter()
            .find(|c| c["value"]["role"] == "assistant")
            .unwrap()["value"];
        assert!(message.get("content").is_none() && message.get("blocks").is_none());
        let placeholders: Vec<_> = changes
            .iter()
            .filter(|c| c["id"].as_str().unwrap().starts_with("call:"))
            .collect();
        assert_eq!(
            placeholders.len(),
            if mode == "parallel" { calls.len() } else { 0 }
        );
        assert!(
            placeholders.iter().all(
                |c| c["value"]["status"] == "running" && c["value"]["dispatchStarted"] == false
            )
        );
        let records = f.records("chat");
        for (i, call) in message["toolCalls"].as_array().unwrap().iter().enumerate() {
            assert_eq!(call["id"], format!("provider-{i}"));
            assert_eq!(call["arguments"], calls[i].1);
            let key = format!("call:{}", call["callRef"].as_str().unwrap());
            // Enabled end rejects a mixed batch as invalid-batch. On this main
            // turn end is not enabled, so the call is an ordinary refusal and a
            // sibling fetch still runs.
            let refused = call["name"] == "end";
            let terminal_row = rows
                .iter()
                .find(|row| {
                    row["changes"].as_array().unwrap().iter().any(|c| {
                        c["id"] == key
                            && c["value"]["status"]
                                == if refused { "not-executed" } else { "succeeded" }
                    })
                })
                .unwrap();
            assert!(
                terminal_row["seq"].as_u64().unwrap() > declaration_row["seq"].as_u64().unwrap()
            );
            assert!(
                terminal_row["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["value"]["role"] == "tool"
                        && c["value"]["callRef"] == call["callRef"]
                        && c["value"]["callId"] == call["id"])
            );
            if refused {
                let receipt = terminal_row["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|c| {
                        c["value"]["role"] == "tool" && c["value"]["callRef"] == call["callRef"]
                    })
                    .unwrap();
                assert_eq!(receipt["value"]["isError"], true);
                assert_eq!(receipt["value"]["name"], "end");
                assert!(
                    receipt["value"]["content"]
                        .as_str()
                        .unwrap()
                        .contains("tool-not-allowed")
                );
                assert_eq!(records[&key]["error"]["code"], "tool-not-allowed");
                assert_ne!(records[&key]["error"]["code"], "invalid-batch");
                assert_eq!(
                    records[&key]["error"]["details"]["constraint"],
                    "conversation-tools"
                );
                assert_eq!(records[&key]["error"]["details"]["tool"], "end");
                assert!(records[&key]["prepared"].is_null());
            }
        }
        let executions = f.policy.execution_rows.lock().unwrap();
        assert_eq!(
            executions.len(),
            match mode {
                "end" => 0,
                "invalid" => 1,
                _ => calls.len(),
            }
        );
        for snapshot in executions.iter() {
            assert!(
                snapshot.iter().any(|r| r == declaration_row),
                "{mode}: declaration precedes actual execute"
            );
        }
        drop(executions);
        let original = &records[&format!("request:{}", message["responseRef"].as_str().unwrap())];
        assert_eq!(original["result"]["blocks"], first["blocks"]);
        assert!(records["input:r1"].get("responseRef").is_none());
        server.close().await;
    }
}

async fn assert_cold_responses(
    f: &Fixture,
    kind: &str,
    parallel: bool,
    children: bool,
    expected: Vec<(String, Value)>,
) {
    let before = std::fs::read(f.file(kind)).unwrap();
    let counts = (
        f.script.requests().len(),
        f.policy.executions.load(Ordering::SeqCst),
        f.policy.credentials.load(Ordering::SeqCst),
    );
    let cold_server = f.server(kind, Replay::Safe, parallel, children, None, WINDOW);
    let cold = f.open(&cold_server, kind).await;
    for (reference, response) in expected {
        assert_eq!(cold.response(&reference).unwrap(), response);
    }
    assert_eq!(std::fs::read(f.file(kind)).unwrap(), before);
    assert_eq!(
        (
            f.script.requests().len(),
            f.policy.executions.load(Ordering::SeqCst),
            f.policy.credentials.load(Ordering::SeqCst)
        ),
        counts
    );
    cold_server.close().await;
}
fn assert_lane(
    f: &Fixture,
    session: &Session,
    kind: &str,
    expected: &Value,
    child: bool,
) -> (String, Value) {
    let sent = f.script.requests();
    let request = sent
        .iter()
        .find(|r| {
            r["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["content"] == expected["text"] && m["role"] == "assistant")
        })
        .unwrap();
    let message = request["payload"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["content"] == expected["text"] && m["role"] == "assistant")
        .unwrap();
    let reference = message["responseRef"].as_str().unwrap();
    assert_message(message, expected, reference);
    let records = f.records(kind);
    let source = &records[&format!("request:{reference}")];
    let key = source["owner"]["conversationKey"].as_str().unwrap();
    if child {
        assert!(key.starts_with("conversation:child:"));
    } else if kind == "chat" {
        assert_eq!(key, "conversation:main");
    } else {
        assert!(key.starts_with("conversation:investigation:"));
    }
    assert_eq!(
        source["owner"]["conversationKey"],
        source["historySource"]["conversationKey"]
    );
    assert_eq!(
        source["historySource"]["conversationId"],
        records[key]["conversationId"]
    );
    assert_eq!(source["owner"]["turnId"], message["turnId"]);
    let physical = &records[&format!(
        "message:{}:{}",
        source["historySource"]["conversationId"].as_str().unwrap(),
        message["index"].as_u64().unwrap()
    )];
    let mut projected = message.clone();
    projected.as_object_mut().unwrap().remove("content");
    projected.as_object_mut().unwrap().remove("blocks");
    assert_eq!(physical, &projected);
    let nested = records
        .values()
        .filter_map(|v| v["messages"].as_array())
        .flatten()
        .find(|m| m["responseRef"] == reference)
        .unwrap();
    assert_eq!(nested, physical);
    let response = session.response(reference).unwrap();
    assert_eq!(response["text"], expected["text"]);
    assert_eq!(response["blocks"], expected["blocks"]);
    (reference.to_owned(), response)
}

#[tokio::test]
async fn workflow_and_loop_investigations_preserve_their_own_cid_and_next_payload() {
    for kind in ["flow", "loop"] {
        let f = Fixture::new();
        let first = result(&format!("{kind} original body"), &[("fetch", "{}")]);
        f.script.lane("parent", vec![first.clone(), end()]);
        let server = f.server(kind, Replay::Safe, true, false, None, WINDOW);
        let session = f.open(&server, kind).await;
        done(&session, kind).await;
        let response = assert_lane(&f, &session, kind, &first, false);
        let records = f.records(kind);
        let source = &records[&format!("request:{}", response.0)];
        if kind == "loop" {
            assert!(
                source["historySource"]["branchId"].is_null()
                    && source["historySource"]["head"].is_null()
            );
            assert!(
                source["owner"]["conversationKey"]
                    .as_str()
                    .unwrap()
                    .ends_with(":r1:k")
            );
            assert!(!records.keys().any(|k| k.starts_with("conversation:child:")));
        }
        server.close().await;
        assert_cold_responses(&f, kind, true, false, vec![response]).await;
    }
}

#[tokio::test]
async fn ordinary_and_workflow_children_pass_their_adopted_body_in_the_child_conversation() {
    for kind in ["chat", "flow"] {
        let f = Fixture::new();
        let parent = result(
            "parent create narration",
            &[(
                "conversation_create",
                "{\"key\":\"c\",\"target\":\"child\",\"material\":\"child material\"}",
            )],
        );
        let child = result("child own narration", &[("fetch", "{}")]);
        f.script.lane(
            "parent",
            vec![parent.clone(), if kind == "chat" { plain() } else { end() }],
        );
        f.script.lane("child", vec![child.clone(), end()]);
        let server = f.server(kind, Replay::Safe, false, true, None, WINDOW);
        let session = f.open(&server, kind).await;
        done(&session, kind).await;
        let parent_response = assert_lane(&f, &session, kind, &parent, false);
        let child_response = assert_lane(&f, &session, kind, &child, true);
        let records = f.records(kind);
        let child_key =
            records[&format!("request:{}", child_response.0)]["owner"]["conversationKey"]
                .as_str()
                .unwrap();
        let parent_key =
            records[&format!("request:{}", parent_response.0)]["owner"]["conversationKey"]
                .as_str()
                .unwrap();
        assert_eq!(records[child_key]["parent"]["conversationKey"], parent_key);
        assert_ne!(
            records[child_key]["conversationId"],
            records[parent_key]["conversationId"]
        );
        assert_ne!(records[child_key]["turnId"], records[parent_key]["turnId"]);
        assert_eq!(records[child_key]["status"], "completed");
        let child_declaration = declarations(&records)
            .into_iter()
            .find(|(_, m)| m["responseRef"] == child_response.0)
            .unwrap();
        let declaration_row = f
            .rows(kind)
            .into_iter()
            .find(|r| {
                r["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["id"] == child_declaration.0.as_str())
            })
            .unwrap();
        assert_eq!(
            declaration_row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|c| c["id"].as_str().unwrap().starts_with("message:"))
                .count(),
            1
        );
        server.close().await;
        assert_cold_responses(&f, kind, false, true, vec![parent_response, child_response]).await;
    }
}

#[tokio::test]
async fn original_model_and_producer_current_read_have_three_states_warm_and_cold() {
    let f = Fixture::new();
    let first = result("sourced narration", &[("fetch", "{\"q\":\"original\"}")]);
    f.script.lane("parent", vec![first.clone(), plain()]);
    let server = f.server("chat", Replay::Safe, false, false, None, WINDOW);
    let session = f.open(&server, "chat").await;
    done(&session, "chat").await;
    let records = f.records("chat");
    let first_ref = declarations(&records)
        .iter()
        .find(|(_, m)| m["toolCalls"][0]["name"] == "fetch")
        .unwrap()
        .1["responseRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let later_ref = records
        .iter()
        .find(|(k, v)| {
            k.starts_with("message:") && v["role"] == "assistant" && v.get("toolCalls").is_none()
        })
        .unwrap()
        .1["responseRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let original = session.response(&first_ref).unwrap();
    let later = session.response(&later_ref).unwrap();
    let bytes = std::fs::read(f.file("chat")).unwrap();
    let counts = (
        f.script.requests().len(),
        f.policy.executions.load(Ordering::SeqCst),
        f.policy.credentials.load(Ordering::SeqCst),
    );
    let mut warm_server = Some(server);
    for cold in [false, true] {
        let cold_server;
        let selected = if cold {
            cold_server = Some(f.server("chat", Replay::Safe, false, false, None, WINDOW));
            f.open(cold_server.as_ref().unwrap(), "chat").await
        } else {
            cold_server = None;
            session.clone()
        };
        f.policy.reads.lock().unwrap().clear();
        assert_eq!(selected.response(&later_ref).unwrap(), later);
        let reads = f.policy.reads.lock().unwrap().clone();
        assert_eq!(
            reads
                .iter()
                .filter(|a| a["model"] == "prov/text" && a["sources"] == json!([]))
                .count(),
            2
        );
        assert_eq!(
            reads
                .iter()
                .filter(|a| a["tool"]["name"] == "fetch"
                    && a["tool"]["arguments"] == json!({"q":"original"})
                    && a["sources"] == json!(["original-notes"]))
                .count(),
            2
        );
        for mode in [1, 2] {
            let expected = if mode == 1 {
                ("forbidden", 403)
            } else {
                ("authorization-unavailable", 503)
            };
            f.policy.model.store(mode, Ordering::SeqCst);
            let error = selected.response(&first_ref).unwrap_err();
            assert_eq!((error.code.as_str(), error.status), expected);
            f.policy.model.store(0, Ordering::SeqCst);
            f.policy.producer.store(mode, Ordering::SeqCst);
            // The first response was produced before fetch and has no producer material.
            assert_eq!(selected.response(&first_ref).unwrap(), original);
            let error = selected.response(&later_ref).unwrap_err();
            assert_eq!((error.code.as_str(), error.status), expected);
            f.policy.producer.store(0, Ordering::SeqCst);
        }
        assert_eq!(std::fs::read(f.file("chat")).unwrap(), bytes);
        assert_eq!(
            (
                f.script.requests().len(),
                f.policy.executions.load(Ordering::SeqCst),
                f.policy.credentials.load(Ordering::SeqCst)
            ),
            counts
        );
        if let Some(server) = cold_server {
            server.close().await;
        } else {
            warm_server.take().unwrap().close().await;
        }
    }
}

// A local SSE endpoint records actual default-adapter wire, rather than reproducing its mapper.
fn endpoint(responses: Vec<String>) -> (String, std::thread::JoinHandle<Vec<Value>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let worker = std::thread::spawn(move || {
        let mut requests = Vec::new();
        for response in responses {
            let (mut socket, _) = listener.accept().unwrap();
            socket.set_read_timeout(Some(WAIT)).unwrap();
            socket.set_write_timeout(Some(WAIT)).unwrap();
            let mut bytes = Vec::new();
            let (header_end, length) = loop {
                let mut buffer = [0; 8192];
                let count = socket.read(&mut buffer).unwrap();
                assert_ne!(count, 0, "incomplete HTTP header");
                bytes.extend_from_slice(&buffer[..count]);
                if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
                    let headers = std::str::from_utf8(&bytes[..end]).unwrap();
                    assert!(headers.starts_with("POST /v1/chat/completions HTTP/1.1\r\n"));
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            let (key, value) = line.split_once(':')?;
                            key.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap();
                    break (end + 4, length);
                }
            };
            while bytes.len() < header_end + length {
                let mut buffer = [0; 8192];
                let count = socket.read(&mut buffer).unwrap();
                assert_ne!(count, 0, "incomplete HTTP body");
                bytes.extend_from_slice(&buffer[..count]);
            }
            requests.push(serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap());
            write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
        }
        requests
    });
    (base, worker)
}
fn sse(delta: Value, finish: Option<&str>) -> String {
    format!(
        "data: {}\n\n",
        json!({"choices":[{"index":0,"delta":delta,"finish_reason":finish}]})
    )
}

#[tokio::test]
async fn large_tool_response_uses_one_canonical_artifact_and_the_real_next_wire_and_estimate() {
    let f = Fixture::new();
    let text = "引🙂\"\\\n".repeat(36_000);
    assert!(text.len() >= 300 * 1024);
    let mut response = sse(json!({"reasoning_content":"先🙂"}), None);
    response.push_str(&sse(json!({"content":text}), None));
    response.push_str(&sse(json!({"reasoning_content":"后", "tool_calls":[{"index":0,"id":"large-provider","type":"function","function":{"name":"fetch","arguments":"{\"q\":\"large\"}"}}]}), Some("tool_calls")));
    response.push_str("data: [DONE]\n\n");
    let mut terminal = sse(json!({"content":"done"}), Some("stop"));
    terminal.push_str("data: [DONE]\n\n");
    let (base, worker) = endpoint(vec![response, terminal]);
    let server = f.server("chat", Replay::Safe, false, false, Some(&base), WINDOW);
    let session = f.open(&server, "chat").await;
    done(&session, "chat").await;
    let wires = worker.join().unwrap();
    assert_eq!(wires.len(), 2);
    let records = f.records("chat");
    let (message_key, physical) = declarations(&records)
        .into_iter()
        .find(|(_, m)| m["toolCalls"][0]["name"] == "fetch")
        .unwrap();
    let reference = physical["responseRef"].as_str().unwrap();
    let canonical = &records[&format!("request:{reference}")];
    let expected_blocks = json!([{"type":"reasoning","text":"先🙂"},{"type":"text","text":text},{"type":"reasoning","text":"后"}]);
    let body = session.response(reference).unwrap();
    assert_eq!(body["text"], text);
    assert_eq!(body["blocks"], expected_blocks);
    assert_eq!(canonical["result"], json!({"stop":"tools"}));
    assert!(canonical["resultBody"]["artifactRef"].is_string());
    assert!(physical.get("content").is_none() && physical.get("blocks").is_none());
    assert!(message_key.starts_with(
        &format!("message:{}:", canonical["historySource"]["conversationId"].as_str().unwrap())
    ));
    let next = records
        .values()
        .find(|v| {
            v["messages"]
                .as_array()
                .is_some_and(|m| m.iter().any(|m| m["responseRef"] == reference))
        })
        .unwrap();
    let nested = next["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["responseRef"] == reference)
        .unwrap();
    assert_eq!(nested, physical);
    let actual = wires[1]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "assistant")
        .unwrap();
    assert_eq!(
        actual,
        &json!({"role":"assistant","content":text,"reasoning_content":"先🙂后",
        "tool_calls":[{"id":"large-provider","type":"function","function":{"name":"fetch","arguments":"{\"q\":\"large\"}"}}]})
    );
    assert!(
        wires[1]["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["role"] == "tool" && m["tool_call_id"] == "large-provider")
    );
    for key in [
        "index",
        "turnId",
        "requestId",
        "responseRef",
        "callRef",
        "blocks",
    ] {
        assert!(
            actual.get(key).is_none(),
            "private field {key} is absent from actual wire"
        );
    }
    // The sole estimator estimates this captured actual adapter input. Only remove
    // transport/output fields, as in the existing history_response_metadata test.
    let mut input = wires[1].clone();
    for field in ["model", "stream", "stream_options", "max_completion_tokens"] {
        input.as_object_mut().unwrap().remove(field);
    }
    let estimate = serde_json::to_vec(&input).unwrap().len().div_ceil(3) as u64;
    assert_eq!(next["contextBudget"]["estimatedInputTokens"], estimate);
    let serialized = std::fs::read_to_string(f.file("chat")).unwrap();
    let max_row_bytes = serialized.lines().map(str::len).max().unwrap();
    assert!(max_row_bytes < 1024 * 1024);
    eprintln!(
        "large response evidence: text_bytes={}, canonical_bytes={}, rows={}, max_row_bytes={}, next_wire_estimate={estimate}",
        text.len(),
        canonical["resultBody"]["bytes"],
        serialized.lines().count(),
        max_row_bytes
    );
    let artifacts: Vec<_> = std::fs::read_dir(f.file("chat").with_extension("artifacts"))
        .unwrap()
        .collect();
    assert_eq!(
        artifacts.len(),
        1,
        "one response body, no duplicate original/nested body"
    );
    let artifact = f.file("chat").with_extension("artifacts").join(format!(
        "{}.json",
        canonical["resultBody"]["artifactRef"].as_str().unwrap()
    ));
    let artifact_body = serde_json::from_slice::<Value>(&std::fs::read(artifact).unwrap()).unwrap();
    assert!(
        artifact_body == json!({"blocks":expected_blocks}),
        "canonical artifact contains the complete ordered blocks once"
    );
    let warm_messages = session
        .messages(MessageQuery {
            limit: Some(200),
            ..Default::default()
        })
        .unwrap();
    let logical = warm_messages["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["role"] == "assistant" && m["toolCalls"][0]["name"] == "fetch")
        .unwrap();
    assert_eq!(logical["content"], text);
    assert_eq!(logical["blocks"], expected_blocks);
    server.close().await;
    let cold_server = f.server("chat", Replay::Safe, false, false, None, WINDOW);
    let cold = f.open(&cold_server, "chat").await;
    assert_eq!(cold.response(reference).unwrap(), body);
    assert_eq!(
        cold.messages(MessageQuery {
            limit: Some(200),
            ..Default::default()
        })
        .unwrap(),
        warm_messages
    );
    assert_eq!(std::fs::read_to_string(f.file("chat")).unwrap(), serialized);
    assert!(f.script.requests().is_empty(), "cold reads never sample");
    cold_server.close().await;
}

#[tokio::test]
async fn compacted_main_workflow_and_loop_declarations_reference_the_dispatched_replacement() {
    for kind in ["chat", "flow", "loop"] {
        let f = Fixture::new();
        *f.policy.tool_text.lock().unwrap() = Some("x".repeat(6000));
        let mut summary = plain();
        summary["text"] = json!(
            [
                "任务与约束",
                "事实与证据",
                "已完成动作",
                "未决问题",
                "当时的工作位置"
            ]
            .map(|heading| format!("{heading}\n无记录"))
            .join("\n")
        );
        let mut replies: Vec<_> = (0..3)
            .map(|i| result(&format!("step {i}"), &[("fetch", "{}")]))
            .collect();
        replies.extend([summary, end()]);
        // The replacement is still that end declaration. Chat does not accept it
        // as completion, so the main turn finishes on the following plain final.
        if kind == "chat" {
            replies.push(plain());
        }
        f.script.lane("parent", replies);
        let server = f.server(kind, Replay::Safe, false, false, None, 6000);
        let session = f.open(&server, kind).await;
        done(&session, kind).await;
        let records = f.records(kind);
        let (replacement_key, replacement) = records
            .iter()
            .find(|(k, v)| k.starts_with("request:") && v["replaces"].is_string())
            .expect("actual compaction replacement");
        let reference = replacement_key.strip_prefix("request:").unwrap();
        assert_eq!(replacement["result"]["stop"], "tools");
        let source = &records[&format!("request:{}", replacement["replaces"].as_str().unwrap())];
        assert!(
            source.get("result").is_none(),
            "un-dispatched initial source has no adopted result"
        );
        assert_eq!(source["historySource"], replacement["historySource"]);
        let (message_key, message) = declarations(&records)
            .into_iter()
            .find(|(_, m)| m["toolCalls"][0]["name"] == "end")
            .unwrap();
        assert_eq!(message["responseRef"], reference);
        assert_ne!(message["responseRef"], replacement["replaces"]);
        assert_eq!(message["turnId"], replacement["owner"]["turnId"]);
        assert!(message_key.starts_with(&format!(
                "message:{}:",
                replacement["historySource"]["conversationId"]
                    .as_str()
                    .unwrap()
            )));
        let original = session.response(reference).unwrap();
        assert_eq!(original["text"], "end narration");
        assert_eq!(original["blocks"], end()["blocks"]);
        let rows = f.rows(kind);
        let declaration_seq = rows
            .iter()
            .find(|r| {
                r["changes"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|c| c["id"] == message_key.as_str())
            })
            .unwrap()["seq"]
            .as_u64()
            .unwrap();
        let adopted_seq = rows
            .iter()
            .find(|r| {
                r["changes"].as_array().unwrap().iter().any(|c| {
                    c["id"] == replacement_key.as_str() && c["value"].get("result").is_some()
                })
            })
            .unwrap()["seq"]
            .as_u64()
            .unwrap();
        assert!(adopted_seq < declaration_seq);
        server.close().await;
        assert_cold_responses(&f, kind, false, false, vec![(reference.into(), original)]).await;
    }
}
