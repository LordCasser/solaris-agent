//! F11 original tool JSON value chunks through public Session APIs.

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
    ServerOptions, Session, ToolDefinition, ToolFactsQuery, ToolValueQuery, WorkflowChannel,
    WorkflowConfiguration, define_generation_channel, define_interactive_channel,
    define_loop_channel, define_tool, define_workflow_channel, use_clock,
};
use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(8);
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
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
    fn push(&self, lane: &str, value: Value) {
        self.dynamic(lane, Box::new(move |_| value.clone()));
    }
    fn dynamic(&self, lane: &str, reply: Reply) {
        self.lanes
            .lock()
            .unwrap()
            .entry(lane.into())
            .or_default()
            .push_back(Step { reply, gate: None });
    }
    fn held(&self, lane: &str, value: Value) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        self.lanes
            .lock()
            .unwrap()
            .entry(lane.into())
            .or_default()
            .push_back(Step {
                reply: Box::new(move |_| value.clone()),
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
            let prefix = request["payload"]["messages"][0]["content"]
                .as_str()
                .unwrap();
            let lane = lanes
                .keys()
                .find(|lane| prefix.contains(lane.as_str()))
                .cloned()
                .expect("unexpected lane");
            lanes
                .get_mut(&lane)
                .unwrap()
                .pop_front()
                .expect("unexpected model")
        };
        let result = (next.reply)(&request);
        Ok(Box::pin(async_stream::stream! {
            if let Some(gate)=next.gate {
                gate.entered.notify_one(); tokio::time::timeout(WAIT,gate.release.notified()).await.unwrap();
            }
            yield Ok(result);
        }))
    }
}
#[derive(Default)]
struct Policy {
    mode: AtomicU8,
    reads: Mutex<Vec<Value>>,
    action: Mutex<Option<ReadAction>>,
    producer_reads: AtomicUsize,
    executions: AtomicUsize,
    credentials: AtomicUsize,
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
                let count = policy.producer_reads.fetch_add(1, Ordering::SeqCst);
                if mode == 3 || mode == 6 && count > 0 {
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
    json!({"type":"result","text":"done","stop":"stop"})
}
fn tools(calls: Vec<(&str, Value)>) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":calls.into_iter().enumerate().map(|(n,(name,args))|
        json!({"id":format!("p{n}"),"name":name,"arguments":args.to_string()})).collect::<Vec<_>>()})
}
fn tool(name: &str, args: Value) -> Value {
    tools(vec![(name, args)])
}
fn config(name: &str, lane: &str) -> WorkflowConfiguration {
    WorkflowConfiguration {
        name: name.into(),
        model: "prov/text".into(),
        instructions: lane.into(),
        tools: Some(vec!["fetch".into()]),
        end: Some(json!({"type":"object"})),
        ..Default::default()
    }
}
fn chat(child: bool, executable: bool) -> Channel {
    define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Main lane".into(),
        tools: executable.then(|| vec!["fetch".into()]),
        delegation: child.then(|| Delegation {
            max_generation: 1,
            max_children: 2,
            targets: vec![config("worker", "Child lane")],
        }),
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
        version: "1".into(),
        configurations: vec![config("probe", "Root lane")],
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
    let credential = policy.clone();
    let fetch = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Read original material".into(),
        parameters: json!({"type":"object"}),
        parse: Some(Arc::new(|value| {
            let mut value = value.clone();
            value["normalized"] = json!(true);
            Ok(value)
        })),
        execute: Arc::new(move |context| {
            tracked.executions.fetch_add(1, Ordering::SeqCst);
            let result = context["arguments"]
                .get("result")
                .cloned()
                .unwrap_or_else(|| json!({"blob":"证据🙂".repeat(4000)}));
            Box::pin(async move { Ok(result) })
        }),
        to_model: None,
        sources: vec!["original-source".into()],
        replay: Replay::Safe,
    })
    .unwrap();
    AgentServer::create(ServerOptions{data_dir:path.into(),channels:vec![channel],mcp_sources: Vec::new(), registered_tools:if executable{vec![fetch]}else{vec![]},
        providers:vec![json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":1000000,"maxOutputTokens":512}]})],
        authorize:policy.authorize(),resolve_credential:Arc::new(move|_,_|{credential.credentials.fetch_add(1,Ordering::SeqCst);Ok("secret".into())}),protocol:Some(script.clone())}).unwrap()
}
async fn open(owner: &AgentServer, channel: &str, id: &str) -> Arc<Session> {
    owner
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
fn main_id(session: &Session) -> String {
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
fn scope<'a>(request: &'a str, cid: &'a str) -> ToolFactsQuery<'a> {
    ToolFactsQuery {
        request_id: request,
        conversation_id: Some(cid),
        ..Default::default()
    }
}
fn program<'a>(request: &'a str, root: &'a str) -> ToolFactsQuery<'a> {
    ToolFactsQuery {
        request_id: request,
        investigation_ref: Some(root),
        ..Default::default()
    }
}
fn value_query<'a>(scope: ToolFactsQuery<'a>, call: &'a str, field: &'a str) -> ToolValueQuery<'a> {
    ToolValueQuery {
        request_id: scope.request_id,
        conversation_id: scope.conversation_id,
        investigation_ref: scope.investigation_ref,
        until_commit: scope.until_commit,
        call_ref: call,
        field,
        ..Default::default()
    }
}
fn items(session: &Session, scope: ToolFactsQuery<'_>) -> Value {
    session.tool_facts(scope).unwrap()["items"].clone()
}
fn call<'a>(items: &'a Value, name: &str) -> &'a str {
    items
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["name"] == name)
        .unwrap()["callRef"]
        .as_str()
        .unwrap()
}
fn error(session: &Session, query: ToolValueQuery<'_>, code: &str, status: u16) {
    let error = session.read_tool_value(query).unwrap_err();
    assert_eq!((error.code.as_str(), error.status), (code, status));
}
fn path(directory: &Path, channel: &str, id: &str) -> std::path::PathBuf {
    directory.join(channel).join(format!("{id}.jsonl"))
}
fn bytes(directory: &Path, channel: &str, id: &str) -> Vec<u8> {
    std::fs::read(path(directory, channel, id)).unwrap()
}
fn records(directory: &Path, channel: &str, id: &str) -> BTreeMap<String, Value> {
    std::str::from_utf8(&bytes(directory, channel, id))
        .unwrap()
        .lines()
        .map(|row| serde_json::from_str::<Value>(row).unwrap())
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
        .map(|change| {
            (
                change["id"].as_str().unwrap().into(),
                change["value"].clone(),
            )
        })
        .collect()
}
fn mutate(directory: &Path, channel: &str, id: &str, key: &str, mut edit: impl FnMut(&mut Value)) {
    let data = bytes(directory, channel, id);
    let mut rows: Vec<Value> = std::str::from_utf8(&data)
        .unwrap()
        .lines()
        .map(|row| serde_json::from_str(row).unwrap())
        .collect();
    for row in &mut rows {
        for change in row["changes"].as_array_mut().unwrap() {
            if change["id"] == key {
                edit(&mut change["value"]);
            }
        }
    }
    let data = rows
        .into_iter()
        .map(|row| format!("{}\n", serde_json::to_string(&row).unwrap()))
        .collect::<String>();
    std::fs::write(path(directory, channel, id), data).unwrap();
}
fn artifact(directory: &Path, channel: &str, id: &str, reference: &str) -> std::path::PathBuf {
    directory
        .join(channel)
        .join(format!("{id}.artifacts"))
        .join(format!("{reference}.json"))
}
fn digest(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}
fn restore(session: &Session, query: ToolValueQuery<'_>, budget: u64) -> (Vec<u8>, Value) {
    let mut offset = 0;
    let mut data = Vec::new();
    let mut identity = None;
    loop {
        let page = session
            .read_tool_value(ToolValueQuery {
                offset: Some(offset),
                max_bytes: Some(budget),
                ..query
            })
            .unwrap();
        assert!(page["text"].as_str().unwrap().len() <= budget as usize);
        let address = json!({"bytes":page["bytes"],"sha256":page["sha256"]});
        if let Some(previous) = &identity {
            assert_eq!(previous, &address);
        } else {
            identity = Some(address);
        }
        data.extend_from_slice(page["text"].as_str().unwrap().as_bytes());
        let next = page["nextOffset"].as_u64().unwrap();
        if page["done"] == true {
            assert_eq!(next as usize, data.len());
            break;
        }
        assert!(next > offset);
        offset = next;
    }
    let identity = identity.unwrap();
    assert_eq!(identity["bytes"], data.len());
    assert_eq!(identity["sha256"], digest(&data));
    (data, identity)
}

#[tokio::test]
async fn inline_primitives_unicode_and_escapes_preserve_json_text_and_fact_addresses() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(directory.path(), chat(false, true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    let values = vec![
        Value::Null,
        json!(false),
        json!({"text":"汉字🙂\n\t\"quoted\"\\slash"}),
        json!("string\u{0000}tail"),
    ];
    script.push(
        "Main lane",
        tools(
            values
                .iter()
                .enumerate()
                .map(|(n, result)| ("fetch", json!({"resource":format!("r{n}"),"result":result})))
                .collect(),
        ),
    );
    script.push("Main lane", text());
    completed(&session, "r1").await;
    let cid = main_id(&session);
    let fact_scope = scope("r1", &cid);
    let page = items(&session, fact_scope);
    let before = bytes(directory.path(), "chat", &id);
    let models = script.calls.load(Ordering::SeqCst);
    let executions = policy.executions.load(Ordering::SeqCst);
    let creds = policy.credentials.load(Ordering::SeqCst);
    for item in page.as_array().unwrap() {
        let reference = item["callRef"].as_str().unwrap();
        let (prepared, _) = restore(&session, value_query(fact_scope, reference, "arguments"), 5);
        let prepared: Value = serde_json::from_slice(&prepared).unwrap();
        assert_eq!(prepared["normalized"], true);
        let (data, address) = restore(&session, value_query(fact_scope, reference, "evidence"), 5);
        assert_eq!(data, serde_json::to_vec(&prepared["result"]).unwrap());
        assert_eq!(address["bytes"], item["evidence"]["ref"]["bytes"]);
        assert_eq!(address["sha256"], item["evidence"]["ref"]["sha256"]);
    }
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), models);
    assert_eq!(policy.executions.load(Ordering::SeqCst), executions);
    assert_eq!(policy.credentials.load(Ordering::SeqCst), creds);
    owner.close().await;
}

#[tokio::test]
async fn large_inline_prepared_and_prepared_ref_and_evidence_artifact_reassemble_to_original_addresses()
 {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(directory.path(), chat(false, true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push(
        "Main lane",
        tools(vec![
            (
                "fetch",
                json!({"resource":"inline","blob":"汉".repeat(4000)}),
            ),
            (
                "fetch",
                json!({"resource":"artifact","blob":"🙂".repeat(18000)}),
            ),
        ]),
    );
    script.push("Main lane", text());
    completed(&session, "r1").await;
    let cid = main_id(&session);
    let fact_scope = scope("r1", &cid);
    let page = items(&session, fact_scope);
    let saved = records(directory.path(), "chat", &id);
    let before = bytes(directory.path(), "chat", &id);
    for item in page.as_array().unwrap() {
        let reference = item["callRef"].as_str().unwrap();
        let saved = &saved[&format!("call:{reference}")];
        for field in ["arguments", "evidence"] {
            let (data, address) =
                restore(&session, value_query(fact_scope, reference, field), 8191);
            let fact_key = if field == "arguments" {
                "prepared"
            } else {
                "evidence"
            };
            assert_eq!(address["bytes"], item[fact_key]["ref"]["bytes"]);
            assert_eq!(address["sha256"], item[fact_key]["ref"]["sha256"]);
            let expected = if field == "arguments" {
                if let Some(sha) = saved["prepared"]["preparedRef"].as_str() {
                    std::fs::read(artifact(directory.path(), "chat", &id, sha)).unwrap()
                } else {
                    serde_json::to_vec(&saved["prepared"]).unwrap()
                }
            } else {
                std::fs::read(artifact(
                    directory.path(),
                    "chat",
                    &id,
                    saved["evidence"]["artifactRef"].as_str().unwrap(),
                ))
                .unwrap()
            };
            assert_eq!(data, expected);
        }
    }
    owner.close().await;
    let owner = server(
        directory.path(),
        chat(false, false),
        &script,
        &policy,
        false,
    );
    let cold = open(&owner, "chat", &id).await;
    let models = script.calls.load(Ordering::SeqCst);
    let creds = policy.credentials.load(Ordering::SeqCst);
    for item in page.as_array().unwrap() {
        restore(
            &cold,
            value_query(fact_scope, item["callRef"].as_str().unwrap(), "evidence"),
            1000,
        );
    }
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), models);
    assert_eq!(policy.credentials.load(Ordering::SeqCst), creds);
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|access| access["tool"]["name"] == "fetch")
            .all(|access| access["sources"] == json!(["original-source"]))
    );
    owner.close().await;
}

#[tokio::test]
async fn character_offsets_eof_and_text_only_budget_have_exact_error_semantics() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(directory.path(), chat(false, true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push("Main lane", tool("fetch", json!({"result":"中🙂\n\"\\"})));
    script.push("Main lane", text());
    completed(&session, "r1").await;
    let cid = main_id(&session);
    let fact_scope = scope("r1", &cid);
    let page = items(&session, fact_scope);
    let query = value_query(fact_scope, call(&page, "fetch"), "evidence");
    let all = serde_json::to_vec(&json!("中🙂\n\"\\")).unwrap();
    let string = std::str::from_utf8(&all).unwrap();
    for offset in 0..=all.len() {
        if string.is_char_boundary(offset) {
            let got = session
                .read_tool_value(ToolValueQuery {
                    offset: Some(offset as u64),
                    max_bytes: Some(4),
                    ..query
                })
                .unwrap();
            assert!(got["text"].as_str().unwrap().len() <= 4);
        } else {
            error(
                &session,
                ToolValueQuery {
                    offset: Some(offset as u64),
                    ..query
                },
                "invalid-fact-range",
                400,
            );
        }
    }
    error(
        &session,
        ToolValueQuery {
            offset: Some(1),
            max_bytes: Some(2),
            ..query
        },
        "fact-page-too-small",
        400,
    );
    let quote = session
        .read_tool_value(ToolValueQuery {
            max_bytes: Some(1),
            ..query
        })
        .unwrap();
    assert_eq!(quote["text"], "\"");
    assert!(quote.to_string().len() > 1);
    let eof = session
        .read_tool_value(ToolValueQuery {
            offset: Some(all.len() as u64),
            max_bytes: Some(1),
            ..query
        })
        .unwrap();
    assert_eq!(eof["text"], "");
    assert_eq!(eof["done"], true);
    assert_eq!(eof["nextOffset"], all.len());
    for offset in [all.len() as u64 + 1, u64::MAX] {
        error(
            &session,
            ToolValueQuery {
                offset: Some(offset),
                ..query
            },
            "invalid-fact-range",
            400,
        );
    }
    for budget in [0, 65537, u64::MAX] {
        error(
            &session,
            ToolValueQuery {
                max_bytes: Some(budget),
                ..query
            },
            "invalid-fact-range",
            400,
        );
    }
    error(
        &session,
        ToolValueQuery {
            field: "rawArguments",
            ..query
        },
        "invalid-fact-range",
        400,
    );
    owner.close().await;
}

#[tokio::test]
async fn missing_values_are_404_in_owned_scope_and_basic_read_hides_unknown_scope_and_call() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(directory.path(), chat(false, true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push(
        "Main lane",
        tools(vec![
            ("not_registered", json!({})),
            ("fetch", json!({"resource":"kept","result":false})),
        ]),
    );
    script.push("Main lane", text());
    completed(&session, "r1").await;
    let cid = main_id(&session);
    let fact_scope = scope("r1", &cid);
    let page = items(&session, fact_scope);
    let known = value_query(fact_scope, call(&page, "fetch"), "evidence");
    let absent = call(&page, "not_registered");
    for field in ["arguments", "evidence"] {
        error(
            &session,
            value_query(fact_scope, absent, field),
            "tool-value-not-found",
            404,
        );
    }
    policy.clear();
    error(
        &session,
        ToolValueQuery {
            call_ref: "missing",
            ..known
        },
        "investigation-forbidden",
        403,
    );
    error(
        &session,
        ToolValueQuery {
            request_id: "other",
            ..known
        },
        "investigation-forbidden",
        403,
    );
    error(
        &session,
        ToolValueQuery {
            conversation_id: Some("another"),
            ..known
        },
        "investigation-forbidden",
        403,
    );
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .all(|access| access.get("tool").is_none())
    );
    for (mode, code, status) in [(1, "forbidden", 403), (2, "authorization-unavailable", 503)] {
        policy.mode.store(mode, Ordering::SeqCst);
        for query in [
            known,
            ToolValueQuery {
                call_ref: "missing",
                ..known
            },
            ToolValueQuery {
                request_id: "other",
                ..known
            },
            value_query(fact_scope, absent, "evidence"),
        ] {
            error(&session, query, code, status);
        }
    }
    policy.mode.store(0, Ordering::SeqCst);
    for query in [
        ToolValueQuery {
            request_id: "",
            ..known
        },
        ToolValueQuery {
            call_ref: "",
            ..known
        },
        ToolValueQuery {
            conversation_id: None,
            ..known
        },
        ToolValueQuery {
            investigation_ref: Some("root"),
            ..known
        },
    ] {
        error(&session, query, "invalid-fact-scope", 400);
    }
    for upper in [0, u64::MAX] {
        error(
            &session,
            ToolValueQuery {
                until_commit: Some(upper),
                ..known
            },
            "invalid-commit",
            400,
        );
    }
    owner.close().await;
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
    error(&session, ToolValueQuery::default(), "forbidden", 403);
    policy.mode.store(0, Ordering::SeqCst);
    error(
        &session,
        ToolValueQuery::default(),
        "unsupported-capability",
        400,
    );
    owner.close().await;
}

#[tokio::test]
async fn failed_and_unknown_values_remain_readable_and_top_level_null_fields_are_missing() {
    let _serial = SERIAL.lock().await;
    for status in ["failed", "succeeded"] {
        let directory = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let id = uuid::Uuid::new_v4().to_string();
        let owner = server(directory.path(), chat(false, true), &script, &policy, true);
        let session = open(&owner, "chat", &id).await;
        script.push(
            "Main lane",
            tool("fetch", json!({"resource":"original","result":null})),
        );
        script.push("Main lane", text());
        completed(&session, "r1").await;
        let cid = main_id(&session);
        let page = items(&session, scope("r1", &cid));
        let reference = call(&page, "fetch").to_owned();
        owner.close().await;
        let key = format!("call:{reference}");
        mutate(directory.path(), "chat", &id, &key, |call| {
            call["status"] = json!(status);
            if status == "failed" {
                call["error"] = json!({"code":"result-unknown"});
            }
        });
        // A successful-looking call with a missing receipt must remain unknown.
        if status == "succeeded" {
            let saved = records(directory.path(), "chat", &id);
            let receipt = saved
                .iter()
                .find(|(key, message)| {
                    key.starts_with("message:")
                        && message["role"] == "tool"
                        && message["callRef"] == reference
                })
                .unwrap()
                .0
                .clone();
            mutate(directory.path(), "chat", &id, &receipt, |message| {
                message["isError"] = json!(true);
            });
        }
        let owner = server(
            directory.path(),
            chat(false, false),
            &script,
            &policy,
            false,
        );
        let cold = open(&owner, "chat", &id).await;
        let query = value_query(scope("r1", &cid), &reference, "evidence");
        let before = bytes(directory.path(), "chat", &id);
        assert_eq!(cold.read_tool_value(query).unwrap()["text"], "null");
        assert_eq!(items(&cold, scope("r1", &cid))[0]["status"], "unknown");
        assert_eq!(bytes(directory.path(), "chat", &id), before);
        owner.close().await;
        mutate(directory.path(), "chat", &id, &key, |call| {
            call["evidence"] = Value::Null;
            call["prepared"] = Value::Null;
        });
        let owner = server(
            directory.path(),
            chat(false, false),
            &script,
            &policy,
            false,
        );
        let cold = open(&owner, "chat", &id).await;
        for field in ["arguments", "evidence"] {
            error(
                &cold,
                ToolValueQuery { field, ..query },
                "tool-value-not-found",
                404,
            );
        }
        owner.close().await;
    }
}

#[tokio::test]
async fn prepared_ref_sources_only_denial_precedes_io_and_real_prepared_and_final_revocation_are_checked()
 {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(directory.path(), chat(false, true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push(
        "Main lane",
        tool(
            "fetch",
            json!({"resource":"original","blob":"x".repeat(70000)}),
        ),
    );
    script.push("Main lane", text());
    completed(&session, "r1").await;
    let cid = main_id(&session);
    let page = items(&session, scope("r1", &cid));
    let reference = call(&page, "fetch");
    let query = value_query(scope("r1", &cid), reference, "arguments");
    let saved = records(directory.path(), "chat", &id);
    let sha = saved[&format!("call:{reference}")]["prepared"]["preparedRef"]
        .as_str()
        .unwrap();
    let file = artifact(directory.path(), "chat", &id, sha);
    let data = std::fs::read(&file).unwrap();
    std::fs::remove_file(&file).unwrap();
    let before = bytes(directory.path(), "chat", &id);
    policy.mode.store(5, Ordering::SeqCst);
    policy.clear();
    error(&session, query, "forbidden", 403);
    assert_eq!(policy.reads.lock().unwrap().len(), 2);
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .all(|read| read.get("tool").is_none())
    );
    policy.mode.store(0, Ordering::SeqCst);
    error(&session, query, "corrupt-session", 503);
    std::fs::write(&file, &data).unwrap();
    policy.clear();
    session.read_tool_value(query).unwrap();
    let reads = policy.reads.lock().unwrap().clone();
    assert!(reads[1].get("tool").is_none());
    assert_eq!(reads[1]["sources"], json!(["original-source"]));
    assert_eq!(reads[2]["tool"]["arguments"]["resource"], "original");
    assert_eq!(
        reads[2]["tool"]["arguments"]["blob"]
            .as_str()
            .unwrap()
            .len(),
        70000
    );
    for (mode, code, status) in [
        (3, "forbidden", 403),
        (4, "authorization-unavailable", 503),
        (6, "forbidden", 403),
    ] {
        policy.mode.store(mode, Ordering::SeqCst);
        policy.clear();
        error(&session, query, code, status);
    }
    policy.mode.store(0, Ordering::SeqCst);
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    owner.close().await;
}

#[tokio::test]
async fn cold_raw_artifacts_preserve_noncanonical_original_bytes_and_reject_bad_digest_length_utf8_or_json()
 {
    let _serial = SERIAL.lock().await;
    for field in ["arguments", "evidence"] {
        for fault in ["valid", "missing", "digest", "length", "utf8", "json"] {
            let directory = tempfile::tempdir().unwrap();
            let script = Arc::new(Script::default());
            let policy = Arc::new(Policy::default());
            let id = uuid::Uuid::new_v4().to_string();
            let owner = server(directory.path(), chat(false, true), &script, &policy, true);
            let session = open(&owner, "chat", &id).await;
            script.push(
                "Main lane",
                tool("fetch", json!({"resource":"original","result":false})),
            );
            script.push("Main lane", text());
            completed(&session, "r1").await;
            let cid = main_id(&session);
            let page = items(&session, scope("r1", &cid));
            let reference = call(&page, "fetch").to_owned();
            owner.close().await;
            let data = match fault {
                "utf8" => vec![b'"', 255, b'"'],
                "json" => b"not json".to_vec(),
                _ => b" { \"z\": false, \"a\": \"\\u4e2d\" } \n".to_vec(),
            };
            let sha = digest(&data);
            let file = artifact(directory.path(), "chat", &id, &sha);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            if fault != "missing" {
                std::fs::write(
                    &file,
                    if fault == "digest" {
                        b"false".as_slice()
                    } else {
                        &data
                    },
                )
                .unwrap();
            }
            let key = if field == "arguments" {
                "prepared"
            } else {
                "evidence"
            };
            let ref_key = if field == "arguments" {
                "preparedRef"
            } else {
                "artifactRef"
            };
            mutate(
                directory.path(),
                "chat",
                &id,
                &format!("call:{reference}"),
                |call| {
                    call[key] =
                        json!({ref_key:sha,"bytes":data.len()+usize::from(fault=="length")});
                },
            );
            let owner = server(
                directory.path(),
                chat(false, false),
                &script,
                &policy,
                false,
            );
            let cold = open(&owner, "chat", &id).await;
            let query = value_query(scope("r1", &cid), &reference, field);
            let before = bytes(directory.path(), "chat", &id);
            let calls = script.calls.load(Ordering::SeqCst);
            let creds = policy.credentials.load(Ordering::SeqCst);
            if fault == "valid" {
                let (actual, address) = restore(&cold, query, 7);
                assert_eq!(actual, data);
                assert_eq!(address["sha256"], sha);
                if field == "arguments" {
                    // The value entry preserves raw JSON bytes; the accepted
                    // facts entry keeps its existing canonical artifact check.
                    assert_eq!(
                        cold.tool_facts(scope("r1", &cid)).unwrap_err().code,
                        "corrupt-session"
                    );
                }
            } else {
                error(&cold, query, "corrupt-session", 503);
            }
            assert_eq!(bytes(directory.path(), "chat", &id), before);
            assert_eq!(script.calls.load(Ordering::SeqCst), calls);
            assert_eq!(policy.credentials.load(Ordering::SeqCst), creds);
            owner.close().await;
        }
    }
}

#[tokio::test]
async fn legacy_missing_or_malformed_sources_never_fall_back_to_current_registry_or_orphan_files() {
    let _serial = SERIAL.lock().await;
    for shape in ["missing", "malformed", "undeclared", "orphan"] {
        let directory = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let id = uuid::Uuid::new_v4().to_string();
        let owner = server(directory.path(), chat(false, true), &script, &policy, true);
        let session = open(&owner, "chat", &id).await;
        script.push(
            "Main lane",
            tool("fetch", json!({"resource":"original","result":false})),
        );
        script.push("Main lane", text());
        completed(&session, "r1").await;
        let cid = main_id(&session);
        let page = items(&session, scope("r1", &cid));
        let reference = call(&page, "fetch").to_owned();
        owner.close().await;
        if shape == "orphan" {
            let raw = b"false";
            let sha = digest(raw);
            let file = artifact(directory.path(), "chat", &id, &sha);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, raw).unwrap();
            mutate(
                directory.path(),
                "chat",
                &id,
                &format!("call:{reference}"),
                |call| {
                    call.as_object_mut().unwrap().remove("evidence");
                },
            );
        } else {
            mutate(
                directory.path(),
                "chat",
                &id,
                "session",
                |session| match shape {
                    "missing" => {
                        session.as_object_mut().unwrap().remove("toolSources");
                    }
                    "malformed" => session["toolSources"]["fetch"] = json!(["x", "x"]),
                    _ => {
                        session["toolSources"]
                            .as_object_mut()
                            .unwrap()
                            .remove("fetch");
                    }
                },
            );
        }
        let owner = server(
            directory.path(),
            chat(false, false),
            &script,
            &policy,
            false,
        );
        let cold = open(&owner, "chat", &id).await;
        let before = bytes(directory.path(), "chat", &id);
        policy.clear();
        error(
            &cold,
            value_query(scope("r1", &cid), &reference, "evidence"),
            if shape == "malformed" {
                "corrupt-session"
            } else if shape == "orphan" {
                "tool-value-not-found"
            } else {
                "authorization-unavailable"
            },
            if shape == "orphan" { 404 } else { 503 },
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
fn roots(session: &Session) -> Vec<String> {
    session.activity(Default::default()).unwrap()["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|entry| entry["investigationRef"].as_str().map(str::to_owned))
        .collect()
}
fn probe(script: &Script, resource: &str) {
    script.push("Root lane", tool("fetch", json!({"resource":resource})));
    script.push("Root lane", tool("end", json!({"ok":true})));
}

#[tokio::test]
async fn old_branch_until_and_reentrant_new_commit_do_not_move_the_selected_value() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(directory.path(), chat(false, true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push(
        "Main lane",
        tool("fetch", json!({"resource":"old-a","result":"旧🙂原值"})),
    );
    script.push("Main lane", text());
    completed(&session, "a").await;
    let cid = main_id(&session);
    let fact_page = session.tool_facts(scope("a", &cid)).unwrap();
    let page = &fact_page["items"];
    let reference = call(page, "fetch");
    let upper = fact_page["untilCommit"].as_u64().unwrap();
    let query = value_query(
        ToolFactsQuery {
            until_commit: Some(upper),
            ..scope("a", &cid)
        },
        reference,
        "evidence",
    );
    let expected = session.read_tool_value(query).unwrap();
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"].as_array().unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let saved = records(directory.path(), "chat", &id);
    let pre_call = saved
        .iter()
        .filter(|(key, _)| key.starts_with("node:"))
        .map(|(_, node)| node["seq"].as_u64().unwrap())
        .min()
        .unwrap();
    error(
        &session,
        ToolValueQuery {
            until_commit: Some(pre_call),
            ..query
        },
        "investigation-forbidden",
        403,
    );
    script.push("Main lane", tool("fetch", json!({"resource":"later-a"})));
    script.push("Main lane", text());
    completed(&session, "later").await;
    script.push("Main lane", tool("fetch", json!({"resource":"b"})));
    script.push("Main lane", text());
    let weak = Arc::downgrade(&session);
    *policy.action.lock().unwrap() = Some(Box::new(move || {
        let session = weak.upgrade().unwrap();
        session.view().unwrap();
        rewind(&session, "during-value", &point);
        session.submit("b", "go").unwrap();
    }));
    assert_eq!(session.read_tool_value(query).unwrap(), expected);
    let b = session.submit("b", "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, b.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    assert_eq!(
        session
            .read_tool_value(ToolValueQuery {
                until_commit: None,
                ..query
            })
            .unwrap(),
        expected
    );
    policy.clear();
    error(
        &session,
        ToolValueQuery {
            request_id: "b",
            until_commit: None,
            ..query
        },
        "investigation-forbidden",
        403,
    );
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .all(|access| access.get("tool").is_none())
    );
    let before = bytes(directory.path(), "chat", &id);
    owner.close().await;
    let owner = server(
        directory.path(),
        chat(false, false),
        &script,
        &policy,
        false,
    );
    let cold = open(&owner, "chat", &id).await;
    assert_eq!(cold.read_tool_value(query).unwrap(), expected);
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    owner.close().await;
}

#[tokio::test]
async fn nested_continuation_reads_original_closed_values_and_rejects_sibling_suffixes() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let advance: Advance = Arc::new(|workflow, ctx| {
        Box::pin(async move {
            match workflow["saved"].as_object().unwrap().len() {
                0 => {
                    let value = ctx.investigate("kept", "probe", Some("keep")).await?;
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
    let owner = server(
        directory.path(),
        flow(advance.clone()),
        &script,
        &policy,
        true,
    );
    let session = open(&owner, "flow", &id).await;
    probe(&script, "a-kept");
    probe(&script, "a-suffix");
    completed(&session, "a").await;
    let original_roots = roots(&session);
    let kept = original_roots
        .iter()
        .find(|root| root.ends_with(":kept"))
        .unwrap();
    let suffix = original_roots
        .iter()
        .find(|root| root.ends_with(":suffix"))
        .unwrap();
    let page = items(&session, program("a", kept));
    let reference = call(&page, "fetch");
    let original = session
        .read_tool_value(value_query(program("a", kept), reference, "evidence"))
        .unwrap();
    let suffix_items = items(&session, program("a", suffix));
    let suffix_call = call(&suffix_items, "fetch");
    let points = session.safe_points(None, None, None).unwrap();
    let point = points["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|point| point["kind"] == "workflow-checkpoint")
        .unwrap()
        .clone();
    let saved = records(directory.path(), "flow", &id);
    let upper = saved[&format!("node:{}", point["nodeId"].as_str().unwrap())]["seq"]
        .as_u64()
        .unwrap();
    let branch = rewind(&session, "branch-b", point["pointId"].as_str().unwrap());
    probe(&script, "b-suffix");
    let b = session.continue_workflow("b", &branch).unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, b.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let inherited = value_query(program("b", kept), reference, "evidence");
    assert_eq!(session.read_tool_value(inherited).unwrap(), original);
    error(
        &session,
        ToolValueQuery {
            until_commit: Some(upper + 1),
            ..inherited
        },
        "invalid-commit",
        400,
    );
    error(
        &session,
        value_query(program("b", suffix), suffix_call, "evidence"),
        "investigation-forbidden",
        403,
    );
    let points = session.safe_points(None, None, None).unwrap();
    let point_b = points["items"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|point| point["kind"] == "workflow-checkpoint")
        .unwrap();
    let branch = rewind(&session, "branch-c", point_b["pointId"].as_str().unwrap());
    let c = session.continue_workflow("c", &branch).unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, c.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    let nested = ToolValueQuery {
        request_id: "c",
        until_commit: Some(upper),
        ..inherited
    };
    assert_eq!(session.read_tool_value(nested).unwrap(), original);
    let before = bytes(directory.path(), "flow", &id);
    owner.close().await;
    let owner = server(directory.path(), flow(advance), &script, &policy, true);
    let cold = open(&owner, "flow", &id).await;
    assert_eq!(cold.read_tool_value(nested).unwrap(), original);
    assert_eq!(bytes(directory.path(), "flow", &id), before);
    owner.close().await;
}

#[tokio::test]
async fn scheduled_loop_old_round_values_keep_their_original_scope() {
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
    let directory = tempfile::tempdir().unwrap();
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
            version: "1".into(),
            interval_ms: 60000,
            configurations: vec![config("probe", "Root lane")],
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
    let owner = server(directory.path(), channel(), &script, &policy, true);
    let session = open(&owner, "tick", &id).await;
    probe(&script, "round-one");
    completed(&session, "first").await;
    let root = roots(&session).pop().unwrap();
    let page = session.tool_facts(program("first", &root)).unwrap();
    let reference = call(&page["items"], "fetch");
    let query = value_query(
        ToolFactsQuery {
            until_commit: page["untilCommit"].as_u64(),
            ..program("first", &root)
        },
        reference,
        "arguments",
    );
    let expected = session.read_tool_value(query).unwrap();
    probe(&script, "round-two");
    instant.fetch_add(60000, Ordering::SeqCst);
    let wake = wakes.lock().unwrap().pop().unwrap();
    wake();
    let next_id = format!("loop-{}", instant.load(Ordering::SeqCst));
    let next = session.submit(&next_id, "ignored").unwrap();
    assert_eq!(
        tokio::time::timeout(WAIT, next.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    assert_eq!(session.read_tool_value(query).unwrap(), expected);
    error(
        &session,
        ToolValueQuery {
            request_id: &next_id,
            until_commit: None,
            ..query
        },
        "investigation-forbidden",
        403,
    );
    let before = bytes(directory.path(), "tick", &id);
    owner.close().await;
    let owner = server(directory.path(), channel(), &script, &policy, true);
    let cold = open(&owner, "tick", &id).await;
    assert_eq!(cold.read_tool_value(query).unwrap(), expected);
    assert_eq!(bytes(directory.path(), "tick", &id), before);
    owner.close().await;
}

#[tokio::test]
async fn reentrant_close_at_initial_or_final_read_never_releases_buffered_values() {
    let _serial = SERIAL.lock().await;
    for final_read in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let id = uuid::Uuid::new_v4().to_string();
        let owner = server(directory.path(), chat(false, true), &script, &policy, true);
        let session = open(&owner, "chat", &id).await;
        script.push(
            "Main lane",
            tool("fetch", json!({"resource":"original","result":"secret"})),
        );
        script.push("Main lane", text());
        completed(&session, "r1").await;
        let cid = main_id(&session);
        let page = items(&session, scope("r1", &cid));
        let query = value_query(scope("r1", &cid), call(&page, "fetch"), "evidence");
        let before = bytes(directory.path(), "chat", &id);
        let runtime = tokio::runtime::Handle::current();
        let close: ReadAction = Box::new(move || {
            let (send, recv) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                runtime.block_on(owner.close());
                send.send(()).unwrap();
            });
            recv.recv_timeout(WAIT).unwrap();
        });
        if final_read {
            // Install the close action during the initial callback, scheduling
            // it for the next callback after the initial source grant.
            let inner = policy.clone();
            let nested: ReadAction = Box::new(move || {
                *inner.action.lock().unwrap() = Some(close);
            });
            let inner = policy.clone();
            *policy.action.lock().unwrap() = Some(Box::new(move || {
                *inner.action.lock().unwrap() = Some(nested);
            }));
        } else {
            *policy.action.lock().unwrap() = Some(close);
        }
        error(&session, query, "session-closed", 503);
        error(&session, query, "session-closed", 503);
        assert_eq!(bytes(directory.path(), "chat", &id), before);
    }
}

fn read_last_artifact(request: &Value) -> Value {
    let messages = request["payload"]["messages"].as_array().unwrap();
    let receipt = messages
        .iter()
        .rev()
        .find(|message| message["role"] == "tool" && message["name"] == "fetch")
        .unwrap();
    // 回执公布的是 p1. 定位符。没有 result 字段时证据是这份默认正文。
    let _ = receipt;
    let reference = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&json!({"blob": "证据🙂".repeat(4000)})).unwrap())
    );
    tool(
        "read_artifact",
        json!({"artifactRef":reference,"offset":0,"limit":32}),
    )
}
fn ask_created(request: &Value) -> Value {
    let message = request["payload"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "tool" && message["name"] == "conversation_create")
        .unwrap();
    let receipt: Value = serde_json::from_str(message["content"].as_str().unwrap()).unwrap();
    tool(
        "conversation_message",
        json!({"mode":"ask","conversationId":receipt["conversationId"],"content":"ask original"}),
    )
}

#[tokio::test]
async fn builtin_value_reads_authorize_original_artifact_observe_and_ask_producer_closures() {
    let _serial = SERIAL.lock().await;
    let directory = tempfile::tempdir().unwrap();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let id = uuid::Uuid::new_v4().to_string();
    let owner = server(directory.path(), chat(true, true), &script, &policy, true);
    let session = open(&owner, "chat", &id).await;
    script.push(
        "Child lane",
        tool(
            "fetch",
            json!({"resource":"private-prefix","blob":"p".repeat(70000)}),
        ),
    );
    script.dynamic("Child lane", Box::new(read_last_artifact));
    script.push("Child lane", tool("end", json!({"done":true})));
    script.push("Child lane", text());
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
    script.dynamic("Main lane", Box::new(ask_created));
    let held = script.held("Main lane", text());
    let submission = session.submit("original", "go").unwrap();
    tokio::time::timeout(WAIT, held.entered.notified())
        .await
        .unwrap();
    let main = main_id(&session);
    let activity = session.activity(Default::default()).unwrap();
    let child = activity["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| !entry["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let main_items = items(&session, scope("original", &main));
    let child_items = items(&session, scope("original", &child));
    let queries = [
        value_query(
            scope("original", &child),
            call(&child_items, "read_artifact"),
            "evidence",
        ),
        value_query(
            scope("original", &main),
            call(&main_items, "conversation_observe"),
            "evidence",
        ),
        value_query(
            scope("original", &main),
            call(&main_items, "conversation_message"),
            "evidence",
        ),
    ];
    let mut expected = Vec::new();
    let before = bytes(directory.path(), "chat", &id);
    for query in queries {
        policy.clear();
        let page = session.read_tool_value(query).unwrap();
        expected.push(page);
        let reads = policy.reads.lock().unwrap().clone();
        let tool_name = reads[1]["tool"]["name"].as_str().unwrap();
        assert!(tool_name.starts_with("conversation_") || tool_name == "read_artifact");
        // read_artifact 第一道门使用原产出的冻结来源，不再按工具名查得空来源。
        let expected_sources = if tool_name == "read_artifact" {
            json!(["original-source"])
        } else {
            json!([])
        };
        assert_eq!(reads[1]["sources"], expected_sources);
        assert!(
            reads.iter().any(
                |access| access["tool"]["arguments"]["resource"] == "private-prefix"
                    && access["sources"] == json!(["original-source"])
            )
        );
        for field in ["arguments", "evidence"] {
            for (mode, code, status) in
                [(3, "forbidden", 403), (4, "authorization-unavailable", 503)]
            {
                policy.mode.store(mode, Ordering::SeqCst);
                policy.clear();
                error(&session, ToolValueQuery { field, ..query }, code, status);
            }
            policy.mode.store(0, Ordering::SeqCst);
        }
    }
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    held.release.notify_one();
    assert_eq!(
        tokio::time::timeout(WAIT, submission.wait()).await.unwrap()["status"],
        "completed"
    );
    session.when_idle().await.unwrap();
    owner.close().await;
    let owner = server(directory.path(), chat(true, true), &script, &policy, true);
    let cold = open(&owner, "chat", &id).await;
    let before = bytes(directory.path(), "chat", &id);
    let calls = script.calls.load(Ordering::SeqCst);
    let executes = policy.executions.load(Ordering::SeqCst);
    let creds = policy.credentials.load(Ordering::SeqCst);
    for (query, page) in queries.into_iter().zip(expected) {
        assert_eq!(cold.read_tool_value(query).unwrap(), page);
    }
    assert_eq!(bytes(directory.path(), "chat", &id), before);
    assert_eq!(script.calls.load(Ordering::SeqCst), calls);
    assert_eq!(policy.executions.load(Ordering::SeqCst), executes);
    assert_eq!(policy.credentials.load(Ordering::SeqCst), creds);
    owner.close().await;
    let reference = call(&child_items, "read_artifact");
    mutate(
        directory.path(),
        "chat",
        &id,
        &format!("call:{reference}"),
        |call| {
            call["prepared"]["artifactRef"] = json!("0".repeat(64));
        },
    );
    let owner = server(directory.path(), chat(true, true), &script, &policy, true);
    let cold = open(&owner, "chat", &id).await;
    error(&cold, queries[0], "corrupt-session", 503);
    owner.close().await;
}
