//! S3 固定历史:真实分叉、物理身份、分页恢复与当前资源权限。所有异步等待有界。

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Delegation, Error, InteractiveChannel, MessageQuery,
    ModelStream, Protocol, Replay, ServerOptions, Session, ToolDefinition, WorkflowConfiguration,
    define_delegation, define_interactive_channel, define_tool,
};
use tokio::sync::Notify;
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);
type Step = Box<dyn Fn(&Value) -> Value + Send>;

#[derive(Default)]
struct Script {
    main: Mutex<VecDeque<Step>>,
    child: Mutex<VecDeque<Step>>,
    requests: Mutex<Vec<Value>>,
}

impl Script {
    fn push(&self, value: Value) {
        self.main
            .lock()
            .unwrap()
            .push_back(Box::new(move |_| value.clone()));
    }
    fn child(&self, value: Value) {
        self.child
            .lock()
            .unwrap()
            .push_back(Box::new(move |_| value.clone()));
    }
    fn dynamic(&self, step: impl Fn(&Value) -> Value + Send + 'static) {
        self.main.lock().unwrap().push_back(Box::new(step));
    }
    fn calls(&self) -> usize {
        self.requests.lock().unwrap().len()
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request.clone());
        let child = request["payload"]["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("Child lane");
        let lane = if child { &self.child } else { &self.main };
        let step = lane
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected model request");
        let result = step(&request);
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

fn text(value: &str) -> Value {
    json!({"type": "result", "text": value, "stop": "stop"})
}
fn tool(name: &str, args: Value) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
        {"id": "call_0", "name": name, "arguments": args.to_string()}
    ]})
}

#[derive(Default)]
struct Gate {
    started: Notify,
    release: Notify,
}
impl Gate {
    async fn hold(&self) {
        self.started.notify_one();
        self.release.notified().await;
    }
    fn open(&self) {
        self.release.notify_one();
    }
}

#[derive(Default)]
struct Gates {
    parent: Gate,
    after: Gate,
    child: Gate,
}
impl Gates {
    fn of(&self, resource: &str) -> Option<&Gate> {
        match resource {
            "parent-gate" => Some(&self.parent),
            "after-observe" => Some(&self.after),
            "future" => Some(&self.child),
            _ => None,
        }
    }
}

#[derive(Default)]
struct Policy {
    denied: Mutex<String>,
    unknown: AtomicBool,
    reads: Mutex<Vec<Value>>,
}
impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = Arc::clone(self);
        Arc::new(move |access| {
            if access["action"] != "read" {
                return Decision::Allow;
            }
            policy.reads.lock().unwrap().push(access.clone());
            if access["tool"]["arguments"]["resource"].as_str()
                == Some(policy.denied.lock().unwrap().as_str())
            {
                if policy.unknown.load(Ordering::SeqCst) {
                    Decision::Unknown
                } else {
                    Decision::Deny
                }
            } else {
                Decision::Allow
            }
        })
    }
}

fn server(path: &Path, script: Arc<Script>, authorize: Authorize, delegation: bool) -> AgentServer {
    server_with_gates(
        path,
        script,
        authorize,
        delegation,
        Arc::new(Gates::default()),
    )
}

fn server_with_gates(
    path: &Path,
    script: Arc<Script>,
    authorize: Authorize,
    delegation: bool,
    gates: Arc<Gates>,
) -> AgentServer {
    let fetch = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch one resource".into(),
        parameters: json!({"type": "object"}),
        parse: Some(Arc::new(|args| {
            let mut prepared = args.clone();
            prepared["normalized"] = json!(true);
            Ok(prepared)
        })),
        execute: Arc::new(move |context| {
            let gates = Arc::clone(&gates);
            Box::pin(async move {
                if let Some(gate) = gates.of(context["arguments"]["resource"]
                    .as_str()
                    .unwrap_or_default())
                {
                    gate.hold().await;
                }
                if context["arguments"]["fail"] == true {
                    Err(Error::new("fetch-failed", 503))
                } else {
                    Ok(json!({"resource": context["arguments"]["resource"], "data": "evidence"}))
                }
            })
        }),
        to_model: None,
        sources: vec!["documents".into()],
        replay: Replay::Safe,
    })
    .unwrap();
    let delegation = delegation.then(|| {
        define_delegation(Delegation {
            max_generation: 1,
            max_children: 10,
            targets: vec![WorkflowConfiguration {
                name: "probe".into(),
                model: "prov/text".into(),
                instructions: "Child lane".into(),
                tools: Some(vec!["fetch".into()]),
                end: Some(json!({"type": "object"})),
                ..Default::default()
            }],
        })
        .unwrap()
    });
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Parent lane".into(),
        tools: Some(vec!["fetch".into()]),
        delegation,
        ..Default::default()
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: path.into(), channels: vec![channel.into()], mcp_sources: Vec::new(), registered_tools: vec![fetch],
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 200000, "maxOutputTokens": 512}]})],
        authorize, resolve_credential: Arc::new(|_, _| Ok("secret".into())), protocol: Some(script),
    }).unwrap()
}

async fn open(owner: &AgentServer, id: &str) -> Arc<Session> {
    tokio::time::timeout(
        WAIT,
        owner.create_session(
            "chat",
            id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        ),
    )
    .await
    .unwrap()
    .unwrap()
}
async fn turn(session: &Arc<Session>, id: &str) -> Value {
    let submission = session.submit(id, id).unwrap();
    let view = tokio::time::timeout(WAIT, submission.wait()).await.unwrap();
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    view
}
fn page(session: &Session) -> Value {
    session
        .messages(MessageQuery {
            limit: Some(200),
            ..Default::default()
        })
        .unwrap()
}
fn branch(value: &Value) -> String {
    value["branchId"].as_str().unwrap().to_owned()
}
fn strings(value: &Value) -> Vec<String> {
    value["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|message| message["content"].as_str().unwrap().to_owned())
        .collect()
}
fn observation(value: &Value, conversation_id: &str) -> Value {
    value["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find_map(|message| {
            if message["name"] != "conversation_observe" {
                return None;
            }
            let value: Value = serde_json::from_str(message["content"].as_str()?).ok()?;
            value["items"]
                .as_array()?
                .iter()
                .find(|item| item["conversationId"] == conversation_id)
                .cloned()
        })
        .unwrap()
}
fn records(path: &Path, id: &str) -> BTreeMap<String, Value> {
    let rows = std::fs::read_to_string(path.join("chat").join(format!("{id}.jsonl"))).unwrap();
    let mut records = BTreeMap::new();
    for row in rows.lines() {
        let row: Value = serde_json::from_str(row).unwrap();
        for change in row["changes"].as_array().unwrap() {
            records.insert(
                change["id"].as_str().unwrap().to_owned(),
                change["value"].clone(),
            );
        }
    }
    records
}
fn point(session: &Session) -> String {
    session.safe_points(None, None, Some(200)).unwrap()["items"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned()
}
fn rewind(session: &Session, at: &str, before: &Value) -> Value {
    session
        .rewind(
            &Uuid::new_v4().to_string(),
            at,
            before["branchId"].as_str().unwrap(),
            before["head"].as_str().unwrap(),
        )
        .unwrap()
}
fn token_value(token: &str) -> Value {
    let bytes: Vec<u8> = token
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect();
    serde_json::from_slice(&bytes).unwrap()
}
fn token(value: &Value) -> String {
    serde_json::to_vec(value)
        .unwrap()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

#[tokio::test]
async fn branch_payload_pages_and_reopened_cursors_keep_their_original_versions() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(
        directory.path(),
        Arc::clone(&script),
        policy.authorize(),
        false,
    );
    let session = open(&owner, &id).await;
    for label in ["A1", "A2", "A3"] {
        script.push(text(&format!("{label}-answer")));
        assert_eq!(turn(&session, label).await["status"], "completed");
    }
    let a3 = page(&session);
    let at = point(&session);
    script.push(text("A4-answer"));
    turn(&session, "A4").await;
    let a4 = page(&session);
    let first = session
        .messages(MessageQuery {
            limit: Some(3),
            ..Default::default()
        })
        .unwrap();
    let cursor = first["nextCursor"].as_str().unwrap().to_owned();
    let frozen_requests: BTreeMap<_, _> = records(directory.path(), &id)
        .into_iter()
        .filter(|(key, _)| key.starts_with("request:"))
        .collect();
    rewind(&session, &at, &a4);
    script.push(text("B4-answer"));
    assert_eq!(turn(&session, "B4").await["status"], "completed");
    let b = page(&session);
    assert_eq!(
        strings(&b),
        [
            "A1",
            "A1-answer",
            "A2",
            "A2-answer",
            "A3",
            "A3-answer",
            "B4",
            "B4-answer"
        ]
    );
    assert!(
        b["messages"][6]["index"].as_u64().unwrap() > a4["messages"][7]["index"].as_u64().unwrap()
    );
    let payload = script.requests.lock().unwrap().last().unwrap()["payload"]["messages"].clone();
    assert!(!payload.to_string().contains("A4"));
    assert!(payload.to_string().contains("B4"));
    let frozen = session
        .messages(MessageQuery {
            branch_id: Some(branch(&a4)),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(strings(&frozen), strings(&a4));
    let old_until = session
        .messages(MessageQuery {
            branch_id: Some(branch(&a4)),
            until_commit: a3["untilCommit"].as_u64(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(old_until["head"], a3["head"]);
    assert_eq!(strings(&old_until), strings(&a3));
    let second = session
        .messages(MessageQuery {
            cursor: Some(cursor.clone()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(second["head"], first["head"]);
    assert_eq!(second["untilCommit"], first["untilCommit"]);
    assert!(strings(&second).contains(&"A4".into()));
    assert!(!strings(&second).contains(&"B4".into()));
    script.push(text("B5-answer"));
    turn(&session, "B5").await;
    assert_eq!(
        session
            .messages(MessageQuery {
                cursor: Some(cursor.clone()),
                ..Default::default()
            })
            .unwrap(),
        second
    );
    let physical = records(directory.path(), &id);
    for (key, value) in frozen_requests {
        assert_eq!(physical[&key], value);
    }
    owner.close().await;
    let owner = server(directory.path(), script, policy.authorize(), false);
    let session = open(&owner, &id).await;
    assert_eq!(
        session
            .messages(MessageQuery {
                cursor: Some(cursor),
                ..Default::default()
            })
            .unwrap(),
        second
    );
    assert_eq!(strings(&page(&session)).last().unwrap(), "B5-answer");
    owner.close().await;
}

#[tokio::test]
async fn query_and_cursor_errors_keep_bindings_and_exhaustion_semantics() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(
        directory.path(),
        Arc::clone(&script),
        policy.authorize(),
        false,
    );
    let session = open(&owner, &id).await;
    script.push(text("A1-answer"));
    turn(&session, "A1").await;
    let prefix = page(&session);
    let at = point(&session);
    script.push(text("A2-answer"));
    turn(&session, "A2").await;
    let before = page(&session);
    let first = session
        .messages(MessageQuery {
            limit: Some(1),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(first.as_object().unwrap().len(), 5);
    let cursor = first["nextCursor"].as_str().unwrap().to_owned();
    let value = token_value(&cursor);
    let other = open(&owner, &Uuid::new_v4().to_string()).await;
    assert_eq!(
        other
            .messages(MessageQuery {
                cursor: Some(cursor.clone()),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "invalid-cursor"
    );
    for (query, code) in [
        (
            MessageQuery {
                branch_id: Some("missing".into()),
                ..Default::default()
            },
            "invalid-branch-id",
        ),
        (
            MessageQuery {
                head: Some("missing".into()),
                ..Default::default()
            },
            "invalid-head",
        ),
        (
            MessageQuery {
                until_commit: Some(0),
                ..Default::default()
            },
            "invalid-input",
        ),
        (
            MessageQuery {
                until_commit: Some(before["untilCommit"].as_u64().unwrap() + 1),
                ..Default::default()
            },
            "invalid-input",
        ),
        (
            MessageQuery {
                head: before["head"].as_str().map(str::to_owned),
                until_commit: prefix["untilCommit"].as_u64(),
                ..Default::default()
            },
            "invalid-input",
        ),
        (
            MessageQuery {
                cursor: Some(cursor.clone()),
                until_commit: Some(0),
                ..Default::default()
            },
            "invalid-input",
        ),
        (
            MessageQuery {
                cursor: Some(cursor.clone()),
                until_commit: Some(before["untilCommit"].as_u64().unwrap() + 1),
                ..Default::default()
            },
            "invalid-input",
        ),
        (
            MessageQuery {
                cursor: Some(cursor.clone()),
                branch_id: Some(String::new()),
                ..Default::default()
            },
            "invalid-branch-id",
        ),
        (
            MessageQuery {
                cursor: Some(cursor.clone()),
                head: Some(String::new()),
                ..Default::default()
            },
            "invalid-head",
        ),
        (
            MessageQuery {
                cursor: Some("garbage".into()),
                until_commit: Some(0),
                ..Default::default()
            },
            "invalid-input",
        ),
        (
            MessageQuery {
                cursor: Some("garbage".into()),
                branch_id: Some(String::new()),
                ..Default::default()
            },
            "invalid-branch-id",
        ),
        (
            MessageQuery {
                cursor: Some("garbage".into()),
                head: Some(String::new()),
                ..Default::default()
            },
            "invalid-head",
        ),
        (
            MessageQuery {
                cursor: Some("garbage".into()),
                limit: Some(0),
                ..Default::default()
            },
            "invalid-input",
        ),
        (
            MessageQuery {
                limit: Some(201),
                ..Default::default()
            },
            "invalid-input",
        ),
        (
            MessageQuery {
                cursor: Some("1".into()),
                ..Default::default()
            },
            "invalid-cursor",
        ),
        (
            MessageQuery {
                cursor: Some(cursor.clone()),
                branch_id: Some("contradictory-unknown".into()),
                ..Default::default()
            },
            "invalid-cursor",
        ),
        (
            MessageQuery {
                cursor: Some(cursor.clone()),
                head: Some("contradictory-unknown".into()),
                ..Default::default()
            },
            "invalid-cursor",
        ),
    ] {
        assert_eq!(session.messages(query).unwrap_err().code, code);
    }
    for (key, bad) in [
        ("channel", json!("other")),
        ("kind", json!("safe-points")),
        ("conversationId", json!("other")),
        ("untilCommit", json!(0)),
        ("untilCommit", json!(99999)),
        ("nextPhysicalIndex", json!(-1)),
        ("branchId", json!("missing")),
        ("head", json!("missing")),
    ] {
        let mut changed = value.clone();
        changed[key] = bad;
        assert_eq!(
            session
                .messages(MessageQuery {
                    cursor: Some(token(&changed)),
                    ..Default::default()
                })
                .unwrap_err()
                .code,
            "invalid-cursor",
            "{key}"
        );
    }
    let mut exhausted = value;
    exhausted["nextPhysicalIndex"] = json!(u64::MAX);
    let empty = session
        .messages(MessageQuery {
            cursor: Some(token(&exhausted)),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(empty["messages"], json!([]));
    assert_eq!(empty["nextCursor"], Value::Null);
    let receipt = rewind(&session, &at, &before);
    assert_eq!(
        session
            .messages(MessageQuery {
                head: before["head"].as_str().map(str::to_owned),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "invalid-head"
    );
    assert_eq!(
        session
            .messages(MessageQuery {
                until_commit: Some(receipt["commitSeq"].as_u64().unwrap() - 1),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "invalid-input"
    );
    let selected = page(&session);
    for query in [
        MessageQuery {
            cursor: Some(cursor.clone()),
            branch_id: Some(branch(&selected)),
            ..Default::default()
        },
        MessageQuery {
            cursor: Some(cursor.clone()),
            head: selected["head"].as_str().map(str::to_owned),
            ..Default::default()
        },
        MessageQuery {
            cursor: Some(cursor),
            until_commit: receipt["commitSeq"].as_u64(),
            ..Default::default()
        },
    ] {
        assert_eq!(session.messages(query).unwrap_err().code, "invalid-cursor");
    }
    owner.close().await;
}

#[tokio::test]
async fn resource_reads_are_scoped_to_the_path_and_rechecked_for_pages_and_model_context() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(
        directory.path(),
        Arc::clone(&script),
        policy.authorize(),
        false,
    );
    let session = open(&owner, &id).await;
    script.push(tool("fetch", json!({"resource": "prefix"})));
    script.push(text("A1-answer"));
    turn(&session, "A1").await;
    for label in ["A2", "A3"] {
        script.push(text(label));
        turn(&session, label).await;
    }
    let at = point(&session);
    script.push(tool("fetch", json!({"resource": "sibling"})));
    script.push(text("A4-answer"));
    turn(&session, "A4").await;
    let before = page(&session);
    rewind(&session, &at, &before);
    *policy.denied.lock().unwrap() = "sibling".into();
    policy.reads.lock().unwrap().clear();
    let first = session
        .messages(MessageQuery {
            limit: Some(1),
            ..Default::default()
        })
        .unwrap();
    script.push(text("B4-answer"));
    assert_eq!(turn(&session, "B4").await["status"], "completed");
    assert!(
        !policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|access| access["tool"]["arguments"]["resource"] == "sibling")
    );
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|access| access["tool"]["arguments"]
                == json!({"resource": "prefix", "normalized": true})
                && access["sources"] == json!(["documents"]))
    );
    assert_eq!(
        session
            .messages(MessageQuery {
                branch_id: Some(branch(&before)),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    *policy.denied.lock().unwrap() = "prefix".into();
    assert_eq!(
        session
            .messages(MessageQuery {
                cursor: first["nextCursor"].as_str().map(str::to_owned),
                ..Default::default()
            })
            .unwrap_err()
            .code,
        "forbidden"
    );
    let count = script.calls();
    assert_eq!(turn(&session, "B5").await["code"], "forbidden");
    assert_eq!(script.calls(), count);
    policy.unknown.store(true, Ordering::SeqCst);
    assert_eq!(turn(&session, "B6").await["status"], "blocked");
    assert_eq!(script.calls(), count);
    owner.close().await;
}

#[tokio::test]
async fn authorization_callbacks_can_switch_current_without_changing_the_captured_page() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let armed = Arc::new(AtomicBool::new(false));
    let action = Arc::new(Mutex::new(None::<(Weak<Session>, String, String, String)>));
    let authorize: Authorize = {
        let armed = Arc::clone(&armed);
        let action = Arc::clone(&action);
        Arc::new(move |access| {
            if access["action"] == "read" && armed.swap(false, Ordering::SeqCst) {
                let (session, point, branch, head) = action.lock().unwrap().clone().unwrap();
                session
                    .upgrade()
                    .unwrap()
                    .rewind("callback-switch", &point, &branch, &head)
                    .unwrap();
            }
            Decision::Allow
        })
    };
    let owner = server(directory.path(), Arc::clone(&script), authorize, false);
    let session = open(&owner, &id).await;
    script.push(text("A1-answer"));
    turn(&session, "A1").await;
    let at = point(&session);
    script.push(text("A2-answer"));
    turn(&session, "A2").await;
    let before = page(&session);
    *action.lock().unwrap() = Some((
        Arc::downgrade(&session),
        at,
        branch(&before),
        before["head"].as_str().unwrap().to_owned(),
    ));
    armed.store(true, Ordering::SeqCst);
    let captured = page(&session);
    assert_eq!(captured, before);
    let selected = page(&session);
    assert_ne!(selected["branchId"], captured["branchId"]);
    assert_eq!(strings(&selected), ["A1", "A1-answer"]);
    owner.close().await;
}

#[tokio::test]
async fn failed_calls_and_prepared_artifacts_keep_their_original_read_authority() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(
        directory.path(),
        Arc::clone(&script),
        policy.authorize(),
        false,
    );
    let session = open(&owner, &id).await;
    script.push(tool(
        "fetch",
        json!({"resource": "failed", "fail": true, "large": "x".repeat(70_000)}),
    ));
    script.push(text("recovered"));
    assert_eq!(turn(&session, "A1").await["status"], "completed");
    let physical = records(directory.path(), &id);
    let call = physical
        .iter()
        .find(|(key, value)| key.starts_with("call:") && value["name"] == "fetch")
        .unwrap()
        .1;
    assert_eq!(call["status"], "failed");
    assert!(call.get("evidence").is_none());
    assert!(call["prepared"]["preparedRef"].is_string());
    policy.reads.lock().unwrap().clear();
    page(&session);
    let reads = policy.reads.lock().unwrap();
    let access = reads
        .iter()
        .find(|access| access["tool"]["name"] == "fetch")
        .unwrap();
    assert_eq!(access["tool"]["arguments"]["resource"], "failed");
    assert_eq!(access["tool"]["arguments"]["normalized"], true);
    assert_eq!(
        access["tool"]["arguments"]["large"].as_str().unwrap().len(),
        70_000
    );
    drop(reads);
    *policy.denied.lock().unwrap() = "failed".into();
    assert_eq!(
        session.messages(Default::default()).unwrap_err().code,
        "forbidden"
    );
    let count = script.calls();
    assert_eq!(turn(&session, "A2").await["code"], "forbidden");
    assert_eq!(script.calls(), count);
    owner.close().await;
}

fn creation_id(request: &Value) -> String {
    request["payload"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find_map(|message| {
            if message["role"] != "tool" || message["name"] != "conversation_create" {
                return None;
            }
            let value: Value = serde_json::from_str(message["content"].as_str()?).ok()?;
            value["conversationId"].as_str().map(str::to_owned)
        })
        .unwrap()
}
fn child_episode(script: &Script, resource: &str, key: &str, identity: Arc<Mutex<String>>) {
    script.child(tool("fetch", json!({"resource": resource})));
    script.child(tool("end", json!({"answer": resource})));
    script.push(tool(
        "conversation_create",
        json!({"key": key, "target": "probe", "material": resource}),
    ));
    script.dynamic(move |request| {
        let id = creation_id(request);
        *identity.lock().unwrap() = id.clone();
        tool(
            "conversation_observe",
            json!({"conversationIds": [id], "wait": true}),
        )
    });
    script.push(text(key));
}

#[tokio::test]
async fn inherited_children_use_snapshot_sources_and_sibling_ids_cannot_select_another_branch() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let gates = Arc::new(Gates::default());
    let owner = server_with_gates(
        directory.path(),
        Arc::clone(&script),
        policy.authorize(),
        true,
        Arc::clone(&gates),
    );
    let session = open(&owner, &id).await;
    let inherited = Arc::new(Mutex::new(String::new()));
    let sibling = Arc::new(Mutex::new(String::new()));
    child_episode(
        &script,
        "child-prefix",
        "prefix-child",
        Arc::clone(&inherited),
    );
    assert_eq!(turn(&session, "A1").await["status"], "completed");
    for label in ["A2", "A3"] {
        script.push(text(label));
        turn(&session, label).await;
    }
    let at = point(&session);
    child_episode(
        &script,
        "child-sibling",
        "sibling-child",
        Arc::clone(&sibling),
    );
    assert_eq!(turn(&session, "A4").await["status"], "completed");
    let before = page(&session);
    rewind(&session, &at, &before);
    *policy.denied.lock().unwrap() = "child-sibling".into();
    policy.reads.lock().unwrap().clear();
    let target = sibling.lock().unwrap().clone();
    script.push(tool(
        "conversation_message",
        json!({"conversationId": target, "mode": "ask", "content": "inspect"}),
    ));
    script.push(text("B4-answer"));
    assert_eq!(turn(&session, "B4").await["status"], "completed");
    let b = page(&session);
    assert!(b["messages"].as_array().unwrap().iter().any(|message| {
        message["name"] == "conversation_message"
            && message["isError"] == true
            && message["content"]
                .as_str()
                .unwrap()
                .contains("conversation-forbidden")
    }));
    assert!(
        !policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|access| access["tool"]["arguments"]["resource"] == "child-sibling")
    );
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|access| access["tool"]["arguments"]["resource"] == "child-prefix")
    );
    assert!(
        !b["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["name"] == "fetch"),
        "child 私有消息不直接混入主历史"
    );
    let count = script.calls();
    *policy.denied.lock().unwrap() = "child-prefix".into();
    assert_eq!(
        session.messages(Default::default()).unwrap_err().code,
        "forbidden"
    );
    assert_eq!(turn(&session, "B5").await["code"], "forbidden");
    assert_eq!(script.calls(), count);
    *policy.denied.lock().unwrap() = String::new();
    // 原 observe 只计当时已消费的前缀:child 已声明但尚未回执的 fetch 不因 later prepared/result 获得来源。
    let future = Arc::new(Mutex::new(String::new()));
    script.child(tool("fetch", json!({"resource": "future"})));
    script.child(tool("end", json!({"answer": "future"})));
    script.push(tool(
        "conversation_create",
        json!({"key": "future-child", "target": "probe", "material": "future"}),
    ));
    script.push(tool("fetch", json!({"resource": "parent-gate"})));
    script.dynamic({
        let future = Arc::clone(&future);
        move |request| {
            let target = creation_id(request);
            *future.lock().unwrap() = target.clone();
            tool(
                "conversation_observe",
                json!({"conversationIds": [target], "wait": false}),
            )
        }
    });
    script.push(tool("fetch", json!({"resource": "after-observe"})));
    script.push(text("A5-answer"));
    let submission = session.submit("A5", "A5").unwrap();
    tokio::time::timeout(WAIT, gates.child.started.notified())
        .await
        .unwrap();
    tokio::time::timeout(WAIT, gates.parent.started.notified())
        .await
        .unwrap();
    gates.parent.open();
    tokio::time::timeout(WAIT, gates.after.started.notified())
        .await
        .unwrap();
    let target = future.lock().unwrap().clone();
    *policy.denied.lock().unwrap() = "future".into();
    let old = page(&session);
    let item = observation(&old, &target);
    assert_eq!(item["modelCalls"], json!(1));
    assert_eq!(item["toolCalls"], json!(0));
    *policy.denied.lock().unwrap() = String::new();
    gates.after.open();
    gates.child.open();
    let view = tokio::time::timeout(WAIT, submission.wait()).await.unwrap();
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view["status"], "completed");
    *policy.denied.lock().unwrap() = "future".into();
    assert_eq!(observation(&page(&session), &target), item);

    policy.reads.lock().unwrap().clear();
    script.push(tool(
        "conversation_message",
        json!({"conversationId": target, "mode": "ask", "content": "inspect"}),
    ));
    script.push(text("B6-answer"));
    assert_eq!(turn(&session, "B6").await["status"], "completed");
    let b6 = page(&session);
    assert!(b6["messages"].as_array().unwrap().iter().any(|message| {
        message["name"] == "conversation_message"
            && message["isError"] == true
            && message["content"]
                .as_str()
                .unwrap()
                .contains("Tool error: forbidden.")
    }));
    assert!(
        policy
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|access| access["tool"]["arguments"]["resource"] == "future")
    );

    let b = page(&session);
    owner.close().await;
    let owner = server(directory.path(), script, policy.authorize(), true);
    let session = open(&owner, &id).await;
    assert_eq!(page(&session), b);
    assert!(!inherited.lock().unwrap().is_empty());
    owner.close().await;
}
