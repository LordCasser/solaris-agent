//! Controlled historical references through public Session freeze and the real local HTTP adapter.
//! This fixture supplies metadata the message producer does not yet emit; it is not producer coverage.
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Error, InteractiveChannel, ModelStream, Protocol, Replay,
    ServerOptions, Session, ToolDefinition,
};
use std::collections::{BTreeMap, VecDeque};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
            .expect("unexpected model call");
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
fn blocks(tool: bool) -> Value {
    if tool {
        json!([{"type":"reasoning","text":"before"},{"type":"text","text":""},
            {"type":"reasoning","text":""},{"type":"reasoning","text":"after"}])
    } else {
        json!([{"type":"reasoning","text":"one"},{"type":"text","text":"答"},
            {"type":"reasoning","text":""},{"type":"text","text":"🙂"},
            {"type":"reasoning","text":"二"}])
    }
}
fn answer() -> Value {
    json!({"type":"result","text":"later answer","stop":"stop"})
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
    fn server(&self, endpoint: Option<&str>) -> AgentServer {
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
            providers: vec![json!({"id":"prov","type":"chat-completions",
                "baseUrl":endpoint.unwrap_or("https://example.invalid/v1"),
                "auth":{"scheme":"bearer","credentialRef":"key"},
                "models":[{"id":"text","contextTokens":20000,"maxOutputTokens":200}]})],
            mcp_sources: Vec::new(),
            registered_tools: vec![ToolDefinition {
                name: "fetch".into(),
                description: "Read material".into(),
                parameters: json!({"type":"object"}),
                parse: None,
                execute: Arc::new(move |_| {
                    tools.tools.fetch_add(1, Ordering::SeqCst);
                    Box::pin(async { Ok(json!("tool receipt")) })
                }),
                to_model: Some(Arc::new(|v| Ok(v.as_str().unwrap().into()))),
                sources: vec!["original-notes".into()],
                replay: Replay::Safe,
            }],
            authorize: self.policy.authorize(),
            resolve_credential: Arc::new(move |_, _| {
                credentials.credentials.fetch_add(1, Ordering::SeqCst);
                Ok("local-test-secret".into())
            }),
            protocol: if endpoint.is_some() {
                None
            } else {
                Some(self.script.clone())
            },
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
                .map(|row| format!("{row}\n"))
                .collect::<String>(),
        )
        .unwrap();
    }
    async fn seed(&self, extra_metadata: bool) -> BTreeMap<String, Value> {
        let server = self.server(None);
        let session = self.open(&server).await;
        self.script.replies.lock().unwrap().extend([
            json!({"type":"result","text":"","blocks":blocks(true),"stop":"tools",
                "toolCalls":[{"id":"p0","name":"fetch","arguments":"{}"}]}),
            json!({"type":"result","text":"答🙂","blocks":blocks(false),"stop":"stop"}),
        ]);
        done(&session, "r1", "first").await;
        server.close().await;
        let saved = self.records();
        let before_rows = self.rows();
        let mut expected = saved.clone();
        let mut originals = BTreeMap::new();
        // Actual tool producers may already carry refs. Plain messages still use
        // controlled refs here; createdAt/future are fixture metadata in both cases.
        for (id, message) in saved
            .iter()
            .filter(|(id, value)| id.starts_with("message:") && value["role"] == "assistant")
        {
            let tool = message.get("toolCalls").is_some();
            let (key, request) = saved
                .iter()
                .find(|(key, value)| {
                    key.starts_with("request:")
                        && match message.get("responseRef") {
                            Some(reference) => {
                                key.as_str() == format!("request:{}", reference.as_str().unwrap())
                            }
                            None => {
                                value["owner"]["turnId"] == message["turnId"]
                                    && value["result"]["stop"]
                                        == if tool { "tools" } else { "stop" }
                            }
                        }
                })
                .unwrap();
            let mut logical = message.clone();
            let canonical = &request["result"]["blocks"];
            assert!(
                canonical.is_array(),
                "small fixture result has inline canonical blocks"
            );
            logical["content"] = json!(
                canonical
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|block| block["type"] == "text")
                    .map(|block| block["text"].as_str().unwrap())
                    .collect::<String>()
            );
            logical["blocks"] = canonical.clone();
            logical["responseRef"] = json!(key.strip_prefix("request:").unwrap());
            logical["requestId"] = request["owner"]["submissionId"].clone();
            if extra_metadata {
                logical["createdAt"] = json!("original-time");
                logical["future"] = json!({"false":false,"null":null,"list":[0,false,null],
                    "business":{"responseRef":"opaque","blocks":false}});
            }
            expected.insert(id.clone(), logical.clone());
            let mut physical = logical;
            physical.as_object_mut().unwrap().remove("content");
            physical.as_object_mut().unwrap().remove("blocks");
            originals.insert(id.clone(), physical);
        }
        // Collect all originals before editing any request: map order must not
        // decide whether an already frozen same-ref item receives fixture metadata.
        self.edit(|id, value| {
            if let Some(original) = originals.get(id) {
                *value = original.clone();
            } else if id.starts_with("request:") {
                let cid = value["historySource"]["conversationId"]
                    .as_str()
                    .map(str::to_owned);
                for message in value["messages"].as_array_mut().into_iter().flatten() {
                    if message["role"] != "assistant" || message.get("responseRef").is_none() {
                        continue;
                    }
                    let Some(cid) = &cid else {
                        continue;
                    };
                    let key = format!("message:{cid}:{}", message["index"]);
                    if let Some(original) = originals.get(&key) {
                        if message["responseRef"] == original["responseRef"] {
                            *message = original.clone();
                        }
                    }
                }
            }
        });
        let after_rows = self.rows();
        assert_eq!(before_rows.len(), after_rows.len());
        for (before, after) in before_rows.iter().zip(&after_rows) {
            let mut expected_row = before.clone();
            for change in expected_row["changes"].as_array_mut().unwrap() {
                let id = change["id"].as_str().unwrap();
                if let Some(original) = originals.get(id) {
                    change["value"] = original.clone();
                } else if id.starts_with("request:") {
                    let old = &change["value"];
                    let actual = after["changes"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|c| c["id"] == id)
                        .unwrap()["value"]
                        .clone();
                    assert_eq!(actual.get("contextBudget"), old.get("contextBudget"));
                    assert_eq!(actual.get("result"), old.get("result"));
                    assert_eq!(actual.get("resultBody"), old.get("resultBody"));
                    let cid = old["historySource"]["conversationId"]
                        .as_str()
                        .map(str::to_owned);
                    for message in change["value"]["messages"]
                        .as_array_mut()
                        .into_iter()
                        .flatten()
                    {
                        if message["role"] == "assistant" && message.get("responseRef").is_some() {
                            if let Some(cid) = &cid {
                                if let Some(original) =
                                    originals.get(&format!("message:{cid}:{}", message["index"]))
                                {
                                    if message["responseRef"] == original["responseRef"] {
                                        *message = original.clone();
                                        assert!(
                                            message.get("content").is_none()
                                                && message.get("blocks").is_none()
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
            // Every revision preserves all other request fields and every
            // no-ref/unmatched message, not merely the final records mirror.
            assert_eq!(&expected_row, after);
        }
        expected
    }
    fn counters(&self) -> (usize, usize, usize) {
        (
            self.script.requests.lock().unwrap().len(),
            self.policy.credentials.load(Ordering::SeqCst),
            self.policy.tools.load(Ordering::SeqCst),
        )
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
fn later_request(saved: &BTreeMap<String, Value>) -> (&str, &Value) {
    let (key, request) = saved
        .iter()
        .find(|(key, value)| key.starts_with("request:") && value["owner"]["submissionId"] == "r2")
        .unwrap();
    (key.strip_prefix("request:").unwrap(), request)
}
fn response_error(session: &Session, reference: &str, code: &str, status: u16) {
    let error = session.response(reference).unwrap_err();
    assert_eq!((error.code.as_str(), error.status), (code, status));
}
fn assert_reads(f: &Fixture, session: &Session, reference: &str) -> Value {
    f.policy.reads.lock().unwrap().clear();
    let result = session.response(reference).unwrap();
    let reads = f.policy.reads.lock().unwrap();
    let models: Vec<_> = reads.iter().filter(|a| a.get("model").is_some()).collect();
    assert_eq!(models.len(), 2);
    assert!(
        models
            .iter()
            .all(|a| a["model"] == "prov/text" && a["sources"] == json!([]))
    );
    let producers: Vec<_> = reads
        .iter()
        .filter(|a| a["tool"]["name"] == "fetch")
        .collect();
    assert_eq!(producers.len(), 2);
    assert!(
        producers
            .iter()
            .all(|a| a["sources"] == json!(["original-notes"])
                && a["tool"]["arguments"] == json!({}))
    );
    result
}

#[tokio::test]
async fn later_request_first_freeze_keeps_original_identity_and_current_reads_warm_and_cold() {
    let f = Fixture::new();
    let before = f.seed(true).await;
    let server = f.server(None);
    let session = f.open(&server).await;
    f.script.replies.lock().unwrap().push_back(answer());
    done(&session, "r2", "later").await;
    let saved = f.records();
    let (reference, request) = later_request(&saved);
    let first = f
        .rows()
        .into_iter()
        .flat_map(|row| row["changes"].as_array().unwrap().clone())
        .find(|change| change["id"] == format!("request:{reference}"))
        .unwrap()["value"]
        .clone();
    assert_eq!(first["messages"], request["messages"]);
    assert_eq!(first["historySource"], request["historySource"]);
    // Journal is private. The real Protocol receives the logical payload; the
    // JSONL reader above intentionally observes only its physical representation.
    let logical_messages =
        f.script.requests.lock().unwrap().last().unwrap()["payload"]["messages"].clone();
    let mut physical_messages = logical_messages.clone();
    for message in physical_messages.as_array_mut().unwrap() {
        if message.get("responseRef").is_some() {
            message.as_object_mut().unwrap().remove("content");
            message.as_object_mut().unwrap().remove("blocks");
        }
    }
    assert_eq!(request["messages"], physical_messages);
    let source = &request["historySource"];
    assert_eq!(source.as_object().unwrap().len(), 5);
    assert_eq!(source["conversationKey"], "conversation:main");
    assert_eq!(
        source["conversationId"],
        before["conversation:main"]["conversationId"]
    );
    let first_seq = f
        .rows()
        .into_iter()
        .find(|row| {
            row["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["id"] == format!("request:{reference}"))
        })
        .unwrap()["seq"]
        .as_u64()
        .unwrap();
    assert!(source["untilCommit"].as_u64().unwrap() < first_seq);
    assert!(source["branchId"].is_string() && source["head"].is_string());
    for (key, original) in before.iter().filter(|(key, _)| key.starts_with("message:")) {
        let mut physical = original.clone();
        if original.get("responseRef").is_some() {
            physical.as_object_mut().unwrap().remove("content");
            physical.as_object_mut().unwrap().remove("blocks");
        }
        assert_eq!(saved[key], physical, "immutable physical original {key}");
        if original["role"] == "assistant" {
            let frozen = request["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["responseRef"] == original["responseRef"])
                .unwrap();
            assert_eq!(frozen, &physical, "complete physical metadata {key}");
            let logical = logical_messages
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["responseRef"] == original["responseRef"])
                .unwrap();
            assert_eq!(logical, original, "complete logical protocol message {key}");
            assert_ne!(frozen["turnId"], request["owner"]["turnId"]);
            assert_eq!(frozen["requestId"], "r1");
            assert!(key.starts_with(&format!(
                "message:{}:",
                source["conversationId"].as_str().unwrap()
            )));
        }
    }
    let bytes = std::fs::read(f.file()).unwrap();
    let counts = f.counters();
    let expected = assert_reads(&f, &session, reference);
    for (mode, code, status) in [(1, "forbidden", 403), (2, "authorization-unavailable", 503)] {
        f.policy.mode.store(mode, Ordering::SeqCst);
        response_error(&session, reference, code, status);
    }
    f.policy.mode.store(0, Ordering::SeqCst);
    assert_eq!(std::fs::read(f.file()).unwrap(), bytes);
    assert_eq!(f.counters(), counts);
    server.close().await;
    let server = f.server(None);
    let cold = f.open(&server).await;
    assert_eq!(assert_reads(&f, &cold, reference), expected);
    f.policy.mode.store(1, Ordering::SeqCst);
    response_error(&cold, reference, "forbidden", 403);
    assert_eq!(std::fs::read(f.file()).unwrap(), bytes);
    assert_eq!(f.counters(), counts);
    server.close().await;
}

#[tokio::test]
async fn cold_open_rejects_nested_metadata_that_differs_from_the_original_history_source() {
    let f = Fixture::new();
    f.seed(true).await;
    let server = f.server(None);
    let session = f.open(&server).await;
    f.script.replies.lock().unwrap().push_back(answer());
    done(&session, "r2", "later").await;
    let saved = f.records();
    let (reference, _) = later_request(&saved);
    server.close().await;
    f.edit(|key, value| {
        if key == format!("request:{reference}") {
            let original = value["messages"]
                .as_array_mut()
                .unwrap()
                .iter_mut()
                .find(|m| m.get("responseRef").is_some())
                .unwrap();
            original["future"]["false"] = json!(true);
        }
    });
    // Nested identity validation now rejects this during Journal replay, before
    // response delivery. source_messages' later strict comparison remains covered
    // by messages.rs::original_source_matching_uses_full_metadata_on_the_original_cid_path.
    let bytes = std::fs::read(f.file()).unwrap();
    let counts = f.counters();
    let server = f.server(None);
    let error = match server
        .create_session(
            "chat",
            &f.id,
            json!({"namespace":"test","id":"owner"}),
            None,
        )
        .await
    {
        Ok(_) => panic!("cold open accepted changed nested metadata"),
        Err(error) => error,
    };
    assert_eq!(
        (error.code.as_str(), error.status),
        ("corrupt-session", 503)
    );
    assert_eq!(std::fs::read(f.file()).unwrap(), bytes);
    assert_eq!(f.counters(), counts);
    server.close().await;
}

// No shared Rust HTTP test server exists. Keep this single-request endpoint local
// to the integration test; default ChatCompletions performs the actual projection.
fn endpoint() -> (String, std::thread::JoinHandle<Value>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    let worker = std::thread::spawn(move || {
        let (mut socket, _) = listener.accept().unwrap();
        socket.set_read_timeout(Some(WAIT)).unwrap();
        socket.set_write_timeout(Some(WAIT)).unwrap();
        let mut bytes = Vec::new();
        let (header_end, length) = loop {
            let mut buffer = [0; 4096];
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
            let mut buffer = [0; 4096];
            let count = socket.read(&mut buffer).unwrap();
            assert_ne!(count, 0, "incomplete HTTP body");
            bytes.extend_from_slice(&buffer[..count]);
        }
        let body = serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
        let response = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"later answer\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n";
        write!(socket, "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}", response.len()).unwrap();
        body
    });
    (base, worker)
}

#[tokio::test]
async fn actual_adapter_wire_and_estimate_ignore_only_metadata_changes() {
    let mut previous = None;
    for extra_metadata in [false, true] {
        let f = Fixture::new();
        let before = f.seed(extra_metadata).await;
        let (base, worker) = endpoint();
        let server = f.server(Some(&base));
        let session = f.open(&server).await;
        done(&session, "r2", "later").await;
        let wire = worker.join().unwrap();
        let saved = f.records();
        let (_, request) = later_request(&saved);
        let prefix = before.values().find(|v| v["role"] == "system").unwrap()["content"].clone();
        assert_eq!(
            wire["messages"],
            json!([
                {"role":"system","content":prefix},
                {"role":"user","content":"first"},
                {"role":"assistant","content":"","reasoning_content":"beforeafter",
                    "tool_calls":[{"id":"p0","type":"function","function":{"name":"fetch","arguments":"{}"}}]},
                {"role":"tool","content":"tool receipt","tool_call_id":"p0"},
                {"role":"assistant","content":"答🙂","reasoning_content":"one二"},
                {"role":"user","content":"later"}
            ])
        );
        let mut input = wire.clone();
        for field in ["model", "stream", "stream_options", "max_completion_tokens"] {
            input.as_object_mut().unwrap().remove(field);
        }
        let estimate = serde_json::to_vec(&input).unwrap().len().div_ceil(3) as u64;
        assert_eq!(request["contextBudget"]["estimatedInputTokens"], estimate);
        assert_eq!(
            session.context(later_request(&saved).0).unwrap()["estimatedInputTokens"],
            estimate
        );
        let encoded = wire.to_string();
        for key in [
            "index",
            "turnId",
            "requestId",
            "responseRef",
            "createdAt",
            "callRef",
            "future",
            "blocks",
        ] {
            assert!(
                !encoded.contains(&format!("\"{key}\":")),
                "private field {key}: {wire}"
            );
        }
        assert!(
            request["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m.get("responseRef").is_some())
        );
        if let Some((old_wire, old_estimate)) = previous {
            assert_eq!(wire, old_wire);
            assert_eq!(estimate, old_estimate);
        }
        previous = Some((wire, estimate));
        server.close().await;
    }
}
