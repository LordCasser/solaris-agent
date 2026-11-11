//! Single-copy summary material through real Session dispatch and cold Journal replay.
//! Explicit history blocks are a controlled fixture until the Rust producer carries them.
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Clock, Decision, Error, InteractiveChannel, ModelStream, Protocol,
    Replay, ServerOptions, Session, ToolDefinition, use_clock,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
const WAIT: Duration = Duration::from_secs(8);

#[derive(Default)]
struct Script {
    replies: Mutex<VecDeque<Value>>,
    requests: Mutex<Vec<Value>>,
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        self.requests.lock().unwrap().push(request);
        let reply = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected sampling");
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(reply) },
        )))
    }
}
#[derive(Default)]
struct Policy {
    mode: AtomicU8,
    reads: Mutex<Vec<Value>>,
    credentials: AtomicUsize,
    tools: AtomicUsize,
}
impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = self.clone();
        Arc::new(move |access| {
            if access["action"] == "read" {
                policy.reads.lock().unwrap().push(access.clone());
                if access["tool"]["name"] == "fetch" {
                    return match policy.mode.load(Ordering::SeqCst) {
                        1 => Decision::Deny,
                        2 => Decision::Unknown,
                        _ => Decision::Allow,
                    };
                }
            }
            Decision::Allow
        })
    }
}
fn blocks() -> Value {
    json!([{"type":"reasoning","text":"r".repeat(2200)},
        {"type":"text","text":"a".repeat(3000)},
        {"type":"text","text":""},
        {"type":"reasoning","text":""},
        {"type":"text","text":"a".repeat(3000)}])
}
fn summary() -> String {
    [
        "任务与约束",
        "事实与证据",
        "已完成动作",
        "未决问题",
        "当时的工作位置",
    ]
    .map(|h| format!("{h}\n无记录"))
    .join("\n")
}
fn text(text: &str) -> Value {
    json!({"type":"result","text":text,"stop":"stop"})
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
    fn file(&self) -> PathBuf {
        self.dir
            .path()
            .join("chat")
            .join(format!("{}.jsonl", self.id))
    }
    fn server(&self) -> AgentServer {
        let credentials = self.policy.clone();
        let tools = self.policy.clone();
        AgentServer::create(ServerOptions {
            data_dir: self.dir.path().into(),
            channels: vec![
                InteractiveChannel {
                    name: "chat".into(),
                    version: "1".into(),
                    model: "prov/text".into(),
                    instructions: "Chat briefly.".into(),
                    tools: Some(vec!["fetch".into()]),
                    ..Default::default()
                }
                .into(),
            ],
            providers: vec![
                json!({"id":"prov","type":"chat-completions","baseUrl":"https://example.invalid/v1",
                "auth":{"scheme":"bearer","credentialRef":"key"},
                "models":[{"id":"text","contextTokens":6000,"maxOutputTokens":200}]}),
            ],
            mcp_sources: Vec::new(),
            registered_tools: vec![ToolDefinition {
                name: "fetch".into(),
                description: "Read material".into(),
                parameters: json!({"type":"object"}),
                parse: None,
                execute: Arc::new(move |_| {
                    tools.tools.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Ok(json!("x".repeat(6000))) })
                }),
                to_model: Some(Arc::new(|v| Ok(v.as_str().unwrap().into()))),
                sources: vec!["notes".into()],
                replay: Replay::Safe,
            }],
            authorize: self.policy.authorize(),
            resolve_credential: Arc::new(move |_, _| {
                credentials.credentials.fetch_add(1, Ordering::SeqCst);
                Ok("secret".into())
            }),
            protocol: Some(self.script.clone()),
        })
        .unwrap()
    }
    async fn open(&self, server: &AgentServer) -> Arc<Session> {
        server
            .create_session(
                "chat",
                &self.id,
                json!({"namespace":"test","id":"owner"}),
                None,
            )
            .await
            .unwrap()
    }
    fn rows(&self) -> Vec<Value> {
        std::fs::read_to_string(self.file())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
    fn records(&self) -> BTreeMap<String, Value> {
        self.rows()
            .into_iter()
            .flat_map(|row| row["changes"].as_array().unwrap().clone())
            .map(|change| {
                (
                    change["id"].as_str().unwrap().to_owned(),
                    change["value"].clone(),
                )
            })
            .collect()
    }
    fn edit(&self, mut edit: impl FnMut(&str, &mut Value)) {
        let mut rows = self.rows();
        for row in &mut rows {
            for change in row["changes"].as_array_mut().unwrap() {
                let id = change["id"].as_str().unwrap().to_owned();
                edit(&id, &mut change["value"]);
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
    async fn compact(&self) -> (AgentServer, Arc<Session>, BTreeMap<String, Value>) {
        let server = self.server();
        let session = self.open(&server).await;
        self.script.replies.lock().unwrap().extend([
            json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"p","name":"fetch","arguments":"{\"q\":\"original\"}"}]}),
            json!({"type":"result","text":"a".repeat(6000),"blocks":blocks(),"stop":"stop"}),
        ]);
        done(&session, "r1", "first constraint").await;
        server.close().await;
        let mut frozen_tool_requests = BTreeSet::new();
        let original_r1_requests = self
            .rows()
            .into_iter()
            .flat_map(|row| row["changes"].as_array().unwrap().clone())
            .filter(|change| {
                change["id"].as_str().unwrap().starts_with("request:")
                    && change["value"]["owner"]["submissionId"] == "r1"
            })
            .map(|change| {
                (
                    change["id"].as_str().unwrap().to_owned(),
                    change["value"].clone(),
                )
            })
            .collect::<Vec<_>>();
        let canonical_results = original_r1_requests
            .iter()
            .filter_map(|(id, request)| {
                request.get("result").map(|result| {
                    (
                        id.strip_prefix("request:").unwrap().to_owned(),
                        result.clone(),
                    )
                })
            })
            .collect::<BTreeMap<_, _>>();
        self.edit(|id, record| {
            if id.starts_with("message:") && record["role"] == "assistant" {
                if let Some(reference) = record["responseRef"].as_str() {
                    let result = canonical_results
                        .get(reference)
                        .expect("referenced canonical r1 result");
                    record["content"] = result["text"].clone();
                    record["blocks"] = result["blocks"].clone();
                    record["future"] = json!({"content":"opaque","blocks":null});
                    let object = record.as_object_mut().unwrap();
                    object.remove("content");
                    object.remove("blocks");
                } else {
                    record["blocks"] = if record["content"] == "" {
                        json!([])
                    } else {
                        blocks()
                    };
                    record["future"] = json!({"content":"opaque","blocks":null});
                }
            }
            if id.starts_with("request:") && record["owner"]["submissionId"] == "r1" {
                if let Some(messages) = record["messages"].as_array_mut() {
                    for message in messages {
                        if message["role"] != "assistant" {
                            continue;
                        }
                        if let Some(reference) = message["responseRef"].as_str().map(str::to_owned)
                        {
                            let result = canonical_results
                                .get(&reference)
                                .expect("nested referenced canonical r1 result");
                            message["content"] = result["text"].clone();
                            message["blocks"] = result["blocks"].clone();
                            message["future"] = json!({"content":"opaque","blocks":null});
                            let object = message.as_object_mut().unwrap();
                            object.remove("content");
                            object.remove("blocks");
                            frozen_tool_requests.insert(id.to_owned());
                        } else if message["toolCalls"]
                            .as_array()
                            .is_some_and(|calls| !calls.is_empty())
                        {
                            message["blocks"] = json!([]);
                            frozen_tool_requests.insert(id.to_owned());
                        }
                    }
                }
            }
        });
        assert_eq!(frozen_tool_requests.len(), 1);
        let after_r1_requests = self
            .rows()
            .into_iter()
            .flat_map(|row| row["changes"].as_array().unwrap().clone())
            .filter(|change| {
                change["id"].as_str().unwrap().starts_with("request:")
                    && change["value"]["owner"]["submissionId"] == "r1"
            })
            .map(|change| {
                (
                    change["id"].as_str().unwrap().to_owned(),
                    change["value"].clone(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(after_r1_requests.len(), original_r1_requests.len());
        for ((before_id, before), (after_id, after)) in
            original_r1_requests.iter().zip(&after_r1_requests)
        {
            assert_eq!(before_id, after_id);
            let mut expected = before.clone();
            if let Some(messages) = expected["messages"].as_array_mut() {
                for message in messages {
                    if message["role"] != "assistant" {
                        continue;
                    }
                    if let Some(reference) = message["responseRef"].as_str().map(str::to_owned) {
                        let result = canonical_results
                            .get(&reference)
                            .expect("nested referenced canonical r1 result");
                        message["content"] = result["text"].clone();
                        message["blocks"] = result["blocks"].clone();
                        message["future"] = json!({"content":"opaque","blocks":null});
                        let object = message.as_object_mut().unwrap();
                        object.remove("content");
                        object.remove("blocks");
                    } else if message["toolCalls"]
                        .as_array()
                        .is_some_and(|calls| !calls.is_empty())
                    {
                        message["blocks"] = json!([]);
                    }
                }
            }
            assert_eq!(
                &expected, after,
                "only referenced metadata and legacy blocks change"
            );
            assert_eq!(before["contextBudget"], after["contextBudget"]);
            assert_eq!(after["contextBudget"]["contextTokens"], 6000);
            assert_eq!(after["contextBudget"]["reservedOutputTokens"], 200);
        }
        let before = self.records();
        let server = self.server();
        let session = self.open(&server).await;
        self.script
            .replies
            .lock()
            .unwrap()
            .extend([text(&summary()), text("done")]);
        done(&session, "r2", &"u".repeat(6000)).await;
        (server, session, before)
    }
}
async fn done(session: &Arc<Session>, id: &str, content: &str) {
    let result = tokio::time::timeout(WAIT, session.submit(id, content).unwrap().wait())
        .await
        .unwrap();
    assert_eq!(result["status"], "completed", "{result}");
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
}
fn body(request: &Value) -> Value {
    serde_json::from_str(
        request["messages"][1]["content"]
            .as_str()
            .unwrap()
            .split_once('\n')
            .unwrap()
            .1,
    )
    .unwrap()
}
fn summary_entry(saved: &BTreeMap<String, Value>) -> (&String, &Value) {
    saved
        .iter()
        .find(|(id, r)| id.starts_with("request:") && r["purpose"] == "summary")
        .unwrap()
}
fn response_error(session: &Session, reference: &str, code: &str, status: u16) {
    let error = session.response(reference).unwrap_err();
    assert_eq!((error.code.as_str(), error.status), (code, status));
}
struct RestoreClock(Arc<Clock>);
impl Drop for RestoreClock {
    fn drop(&mut self) {
        use_clock(self.0.clone());
    }
}

#[tokio::test]
async fn actual_summary_payload_budget_and_original_permissions_survive_cold_replay() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new();
    let (server, session, before) = f.compact().await;
    let saved = f.records();
    let (key, request) = summary_entry(&saved);
    let reference = key.strip_prefix("request:").unwrap();
    for (key, value) in before
        .iter()
        .filter(|(id, _)| id.starts_with("message:") || id.starts_with("request:"))
    {
        assert_eq!(&saved[key], value, "unchanged original {key}");
    }
    assert_eq!(request["historySource"]["range"], json!({"from":1,"to":5}));
    let material = body(request);
    let history = material["messages"].as_array().unwrap();
    assert_eq!(history.len(), 4);
    let assistant = &history[3];
    assert_eq!(assistant["blocks"], blocks());
    assert!(assistant.get("content").is_none());
    assert_eq!(
        assistant["future"],
        json!({"content":"opaque","blocks":null})
    );
    assert_eq!(history[1]["blocks"], json!([]));
    assert!(history[1].get("content").is_none());
    assert_eq!(history[2]["content"], "x".repeat(6000));
    let wires = f.script.requests.lock().unwrap().clone();
    assert_eq!(wires.len(), 4);
    assert_eq!(wires[2]["payload"]["messages"], request["messages"]);
    // Summary has exactly system/user messages: this is the actual provider wire
    // projection, independently of the context helper and estimate implementation.
    let wire = json!({"messages":request["messages"]});
    let estimate = serde_json::to_vec(&wire).unwrap().len().div_ceil(3) as u64;
    assert_eq!(
        request["contextBudget"],
        json!({"contextTokens":6000,"estimatedInputTokens":estimate,
        "reservedOutputTokens":200,"headroomTokens":0})
    );
    assert!(estimate < 5800);
    assert_eq!(
        session.context(reference).unwrap()["estimatedInputTokens"],
        estimate
    );
    let mut duplicated = request["messages"].clone();
    let mut old_body = material.clone();
    old_body["messages"][3]["content"] = json!("a".repeat(6000));
    duplicated[1]["content"] = json!(format!(
        "{}\n{old_body}",
        request["messages"][1]["content"]
            .as_str()
            .unwrap()
            .split_once('\n')
            .unwrap()
            .0
    ));
    assert!(
        serde_json::to_vec(&json!({"messages":duplicated}))
            .unwrap()
            .len()
            .div_ceil(3)
            >= 5800
    );
    let replacement = saved
        .iter()
        .find(|(id, r)| id.starts_with("request:") && r.get("replaces").is_some())
        .unwrap()
        .0
        .strip_prefix("request:")
        .unwrap();
    let original = before
        .iter()
        .find(|(id, r)| id.starts_with("request:") && r.get("resultBody").is_some())
        .unwrap()
        .0
        .strip_prefix("request:")
        .unwrap();
    let references = [original, reference, replacement];
    let bytes = std::fs::read(f.file()).unwrap();
    let counts = (
        f.policy.credentials.load(Ordering::SeqCst),
        f.policy.tools.load(Ordering::SeqCst),
    );
    let mut responses = Vec::new();
    for reference in references {
        for (mode, code, status) in [(1, "forbidden", 403), (2, "authorization-unavailable", 503)] {
            f.policy.mode.store(mode, Ordering::SeqCst);
            response_error(&session, reference, code, status);
        }
        f.policy.mode.store(0, Ordering::SeqCst);
        f.policy.reads.lock().unwrap().clear();
        responses.push(session.response(reference).unwrap());
        let reads = f.policy.reads.lock().unwrap();
        let producers = reads
            .iter()
            .filter(|a| a["tool"]["name"] == "fetch")
            .collect::<Vec<_>>();
        assert_eq!(producers.len(), 2);
        assert!(producers.iter().all(|a| a["sources"] == json!(["notes"])
            && a["tool"]["arguments"] == json!({"q":"original"})));
    }
    assert_eq!(std::fs::read(f.file()).unwrap(), bytes);
    server.close().await;
    let server = f.server();
    let cold = f.open(&server).await;
    // Journal has materialized the canonical response at open. Hide its real
    // attachment afterwards: response delivery must use that immutable value.
    let artifacts = f
        .dir
        .path()
        .join("chat")
        .join(format!("{}.artifacts", f.id));
    let hidden = f.dir.path().join("hidden-artifacts");
    std::fs::rename(&artifacts, &hidden).unwrap();
    let restore = RestoreClock(use_clock(Arc::new(Clock::new(
        || panic!("cold response consulted the clock"),
        |_, _| panic!("cold response scheduled work"),
    ))));
    for (reference, expected) in references.into_iter().zip(responses) {
        assert_eq!(cold.response(reference).unwrap(), expected);
        f.policy.mode.store(1, Ordering::SeqCst);
        response_error(&cold, reference, "forbidden", 403);
        f.policy.mode.store(0, Ordering::SeqCst);
    }
    assert_eq!(std::fs::read(f.file()).unwrap(), bytes);
    assert_eq!(f.script.requests.lock().unwrap().len(), 4);
    assert_eq!(
        (
            f.policy.credentials.load(Ordering::SeqCst),
            f.policy.tools.load(Ordering::SeqCst)
        ),
        counts
    );
    drop(restore);
    std::fs::rename(hidden, artifacts).unwrap();
    server.close().await;
}

#[tokio::test]
async fn frozen_summary_reader_rejects_old_duplicate_content_and_keeps_raw_authorization() {
    let _serial = SERIAL.lock().await;
    let f = Fixture::new();
    let (server, _, _) = f.compact().await;
    let saved = f.records();
    let (key, _) = summary_entry(&saved);
    let reference = key.strip_prefix("request:").unwrap().to_owned();
    server.close().await;
    f.edit(|id, request| {
        if id == key {
            let mut material = body(request);
            material["messages"][3]["content"] = json!("a".repeat(6000));
            let header = request["messages"][1]["content"]
                .as_str()
                .unwrap()
                .split_once('\n')
                .unwrap()
                .0;
            request["messages"][1]["content"] = json!(format!("{header}\n{material}"));
        }
    });
    let server = f.server();
    let cold = f.open(&server).await;
    let bytes = std::fs::read(f.file()).unwrap();
    response_error(&cold, &reference, "corrupt-session", 503);
    assert_eq!(std::fs::read(f.file()).unwrap(), bytes);
    assert_eq!(f.script.requests.lock().unwrap().len(), 4);
    server.close().await;
}
