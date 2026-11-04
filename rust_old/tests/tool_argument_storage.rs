use std::{
    future::Future,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Handler, ModelStream, Protocol,
    Result, ServerOptions, Tool, ToolContext, ToolFactsOptions, ToolHandler, ToolValueField,
    define_interactive_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const OWNER: &str = r#"{"namespace":"tool-argument-test","id":"owner","scope":"test"}"#;
const LIMIT: Duration = Duration::from_secs(10);
const LARGE_PREPARED_BYTES: usize = 1_100_000;

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("operation timed out")
}

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-tool-argument-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Gate {
    enabled: AtomicBool,
    reached: Notify,
    release: Notify,
    pause_read: AtomicBool,
    read_entered: Notify,
    read_release: Notify,
    pause_after_result: AtomicBool,
    result_saved: Notify,
    result_ready: Option<Arc<AtomicBool>>,
}
#[async_trait]
impl Authorizer for Gate {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "read"
            && access["tool"]["name"] == "large"
            && self.pause_read.load(Ordering::SeqCst)
        {
            self.read_entered.notify_one();
            self.read_release.notified().await;
        }
        if self.pause_after_result.load(Ordering::SeqCst)
            && self
                .result_ready
                .as_ref()
                .is_some_and(|ready| ready.load(Ordering::SeqCst))
            && access["action"] == "execute"
            && access["model"] == "model/text"
        {
            self.result_saved.notify_one();
            self.release.notified().await;
        }
        if self.enabled.load(Ordering::SeqCst)
            && access["action"] == "tool"
            && access["tool"]["arguments"]["blob"]
                .as_str()
                .is_some_and(|blob| blob.len() >= LARGE_PREPARED_BYTES)
        {
            self.reached.notify_one();
            self.release.notified().await;
        }
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for Gate {
    async fn resolve(&self, _owner: Value, _reference: &str) -> Result<String> {
        Ok("fixture".into())
    }
}

struct App;
#[async_trait]
impl Handler for App {}

struct ToolApp {
    parse_calls: Arc<AtomicUsize>,
    execute_calls: Arc<AtomicUsize>,
    prepared_bytes: usize,
    artifact_dir: Option<PathBuf>,
    artifact_backup: Option<PathBuf>,
}
#[async_trait]
impl ToolHandler for ToolApp {
    fn parse_arguments(&self, mut args: Value) -> Result<Value> {
        self.parse_calls.fetch_add(1, Ordering::SeqCst);
        if let (Some(dir), Some(backup)) = (&self.artifact_dir, &self.artifact_backup) {
            std::fs::rename(dir, backup)
                .map_err(|_| solaris_agent::Error::new("fixture-io", 500))?;
            std::fs::write(dir, b"block artifact directory")
                .map_err(|_| solaris_agent::Error::new("fixture-io", 500))?;
        }
        args["blob"] = json!("p".repeat(self.prepared_bytes));
        Ok(args)
    }

    async fn execute(&self, args: Value, _context: ToolContext) -> Result<Value> {
        self.execute_calls.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"data":{"bytes":args["blob"].as_str().unwrap().len(),"slot":args["slot"]}}))
    }
}

struct MockProtocol {
    calls: Arc<AtomicUsize>,
    tool_messages: Arc<Mutex<Vec<String>>>,
    result_ready: Option<Arc<AtomicBool>>,
}
#[async_trait]
impl Protocol for MockProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call == 0 {
            if let Some(ready) = &self.result_ready {
                ready.store(true, Ordering::SeqCst);
            }
        }
        let result = if call == 0 {
            json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"provider-large","name":"large","arguments":"{\"blob\":\"raw\",\"slot\":\"fixture\"}"}]})
        } else {
            let messages = request["payload"]["messages"].as_array().unwrap();
            if let Some(message) = messages
                .iter()
                .rev()
                .find(|message| message["role"] == "tool")
            {
                self.tool_messages
                    .lock()
                    .unwrap()
                    .push(message["content"].as_str().unwrap_or_default().to_owned());
            }
            json!({"type":"result","text":"done","stop":"stop"})
        };
        Ok(Box::pin(stream::iter(vec![Ok(result)])))
    }
}

fn owner() -> Value {
    serde_json::from_str(OWNER).unwrap()
}

fn channel() -> solaris_agent::Channel {
    define_interactive_channel(
        json!({"name":"tools","version":"1","instructions":"Prepared tool argument contract.","tools":["large"],"conversation":{"model":"model/text","instructions":"Prepared tool argument contract.","sampling":{"maxOutputTokens":64},"tools":["large"]},"limits":{"timeoutMs":60000}}),
        Arc::new(App),
    )
    .unwrap()
}

fn options(
    dir: PathBuf,
    gate: Arc<Gate>,
    protocol: Arc<dyn Protocol>,
    handler: Arc<ToolApp>,
) -> ServerOptions {
    let mut options = ServerOptions::new(
        dir,
        vec![channel()],
        vec![
            json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"fixture"},"models":[{"id":"text","contextTokens":2000000,"maxOutputTokens":1024}]}),
        ],
        std::collections::HashMap::from([("tools".to_owned(), "a".repeat(64))]),
        gate.clone(),
        gate,
    );
    options.protocol = protocol;
    options.registered_tools = vec![
        Tool::new(
            json!({"name":"large","description":"Accept large arguments.","parameters":{"type":"object","properties":{"blob":{"type":"string"},"slot":{"type":"string"}},"required":["blob"],"additionalProperties":false}}),
            handler,
        )
        .unwrap(),
    ];
    options
}

fn tool() -> Arc<ToolApp> {
    Arc::new(ToolApp {
        parse_calls: Arc::new(AtomicUsize::new(0)),
        execute_calls: Arc::new(AtomicUsize::new(0)),
        prepared_bytes: LARGE_PREPARED_BYTES,
        artifact_dir: None,
        artifact_backup: None,
    })
}

fn gate(enabled: bool) -> Arc<Gate> {
    Arc::new(Gate {
        enabled: AtomicBool::new(enabled),
        reached: Notify::new(),
        release: Notify::new(),
        pause_read: AtomicBool::new(false),
        read_entered: Notify::new(),
        read_release: Notify::new(),
        pause_after_result: AtomicBool::new(false),
        result_saved: Notify::new(),
        result_ready: None,
    })
}

fn protocol(calls: Arc<AtomicUsize>, tool_messages: Arc<Mutex<Vec<String>>>) -> Arc<dyn Protocol> {
    Arc::new(MockProtocol {
        calls,
        tool_messages,
        result_ready: None,
    })
}

fn protocol_with_result_flag(
    calls: Arc<AtomicUsize>,
    tool_messages: Arc<Mutex<Vec<String>>>,
    result_ready: Arc<AtomicBool>,
) -> Arc<dyn Protocol> {
    Arc::new(MockProtocol {
        calls,
        tool_messages,
        result_ready: Some(result_ready),
    })
}

async fn start_input(server: &AgentServer, id: &str) -> solaris_agent::Session {
    let session = within(server.create_session("tools", id, owner(), None))
        .await
        .unwrap();
    let branch_id = session.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    within(session.submit(
        "large-input",
        json!("run large tool"),
        solaris_agent::InputOptions {
            branch_id,
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    session
}

async fn main_conversation_id(session: &solaris_agent::Session) -> String {
    session.view().await.unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[tokio::test]
async fn prepared_artifact_survives_cold_resume_without_reparsing_and_is_read_in_pages() {
    let dir = TempDir::new();
    let first_gate = gate(true);
    let tool = tool();
    let model_calls = Arc::new(AtomicUsize::new(0));
    let tool_messages = Arc::new(Mutex::new(Vec::new()));
    let first = within(AgentServer::create(options(
        dir.0.clone(),
        first_gate.clone(),
        protocol(model_calls.clone(), tool_messages.clone()),
        tool.clone(),
    )))
    .await
    .unwrap();
    let id = "11111111-1111-4111-8111-111111111111";
    let session = start_input(&first, id).await;
    within(first_gate.reached.notified()).await;
    assert_eq!(tool.parse_calls.load(Ordering::SeqCst), 1);
    assert_eq!(tool.execute_calls.load(Ordering::SeqCst), 0);
    session.close().await;
    within(first.close()).await.unwrap();

    let resumed = within(AgentServer::create(options(
        dir.0.clone(),
        gate(false),
        protocol(model_calls.clone(), tool_messages.clone()),
        tool.clone(),
    )))
    .await
    .unwrap();
    within(resumed.recover()).await.unwrap();
    let session = within(resumed.open_session("tools", id, owner()))
        .await
        .unwrap();
    assert_eq!(
        within(session.submission("large-input").wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(tool.parse_calls.load(Ordering::SeqCst), 1);
    assert_eq!(tool.execute_calls.load(Ordering::SeqCst), 1);
    assert_eq!(model_calls.load(Ordering::SeqCst), 2);

    let conversation_id = main_conversation_id(&session).await;
    let facts = session
        .tool_facts(
            "",
            ToolFactsOptions::new("large-input").conversation(&conversation_id),
        )
        .await
        .unwrap();
    let item = &facts["items"][0];
    assert_eq!(item["arguments"]["ref"]["callRef"], item["callRef"]);
    assert_eq!(item["arguments"]["ref"]["field"], "arguments");
    assert!(item["arguments"]["ref"]["bytes"].as_u64().unwrap() > 8192);
    let mut offset = 0;
    let mut serialized = String::new();
    loop {
        let page = session
            .read_conversation_tool_value(
                &conversation_id,
                "large-input",
                item["callRef"].as_str().unwrap(),
                ToolValueField::Arguments,
                offset,
                65536,
                Some(facts["untilCommit"].as_u64().unwrap()),
            )
            .await
            .unwrap();
        serialized.push_str(page["text"].as_str().unwrap());
        offset = page["nextOffset"].as_u64().unwrap() as usize;
        if page["done"] == true {
            break;
        }
    }
    let arguments: Value = serde_json::from_str(&serialized).unwrap();
    assert_eq!(
        arguments["blob"].as_str().unwrap().len(),
        LARGE_PREPARED_BYTES
    );
    assert_eq!(arguments["slot"], "fixture");
    within(resumed.close()).await.unwrap();
}

#[tokio::test]
async fn deleted_handle_cannot_read_tool_facts_or_values_after_read_authorization_wait() {
    let dir = TempDir::new();
    let auth = gate(false);
    let tool = tool();
    let model_calls = Arc::new(AtomicUsize::new(0));
    let tool_messages = Arc::new(Mutex::new(Vec::new()));
    let server = within(AgentServer::create(options(
        dir.0.clone(),
        auth.clone(),
        protocol(model_calls, tool_messages),
        tool,
    )))
    .await
    .unwrap();
    let id = "66666666-6666-4666-8666-666666666666";
    let old = start_input(&server, id).await;
    assert_eq!(
        within(old.submission("large-input").wait()).await.unwrap()["status"],
        "completed"
    );
    let conversation_id = main_conversation_id(&old).await;
    let facts = old
        .tool_facts(
            "",
            ToolFactsOptions::new("large-input").conversation(&conversation_id),
        )
        .await
        .unwrap();
    let call_ref = facts["items"][0]["callRef"].as_str().unwrap().to_owned();

    auth.pause_read.store(true, Ordering::SeqCst);
    let pending = {
        let old = old.clone();
        let conversation_id = conversation_id.clone();
        tokio::spawn(async move {
            old.tool_facts(
                "",
                ToolFactsOptions::new("large-input").conversation(&conversation_id),
            )
            .await
        })
    };
    within(auth.read_entered.notified()).await;
    within(server.delete_session("tools", id, owner()))
        .await
        .unwrap();
    let replacement = within(server.create_session("tools", id, owner(), None))
        .await
        .unwrap();
    auth.pause_read.store(false, Ordering::SeqCst);
    auth.read_release.notify_one();
    assert_eq!(pending.await.unwrap().unwrap_err().code, "session-closed");
    for field in [ToolValueField::Arguments, ToolValueField::Evidence] {
        let error = old
            .read_conversation_tool_value(
                &conversation_id,
                "large-input",
                &call_ref,
                field,
                0,
                1024,
                None,
            )
            .await
            .unwrap_err();
        assert_eq!((error.code.as_str(), error.status), ("session-closed", 503));
    }
    assert_eq!(
        replacement.list_inputs(10, None).await.unwrap()["items"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    within(server.close()).await.unwrap();
}

#[tokio::test]
async fn prepared_artifact_io_failure_is_storage_failed_and_not_executed() {
    let dir = TempDir::new();
    let id = "22222222-2222-4222-8222-222222222222";
    let session_dir = dir.0.join("tools").join("sessions").join(id);
    let artifact_dir = session_dir.join("artifacts");
    let artifact_backup = session_dir.join("artifacts-held");
    let tool = Arc::new(ToolApp {
        parse_calls: Arc::new(AtomicUsize::new(0)),
        execute_calls: Arc::new(AtomicUsize::new(0)),
        prepared_bytes: LARGE_PREPARED_BYTES,
        artifact_dir: Some(artifact_dir.clone()),
        artifact_backup: Some(artifact_backup.clone()),
    });
    let model_calls = Arc::new(AtomicUsize::new(0));
    let messages = Arc::new(Mutex::new(Vec::new()));
    let server = within(AgentServer::create(options(
        dir.0.clone(),
        gate(false),
        protocol(model_calls, messages),
        tool.clone(),
    )))
    .await
    .unwrap();
    let session = start_input(&server, id).await;
    let result = within(session.submission("large-input").wait())
        .await
        .unwrap();
    assert_eq!(result["status"], "failed");
    assert_eq!(result["code"], "storage-failed");
    assert!(artifact_dir.is_file());
    std::fs::remove_file(&artifact_dir).unwrap();
    std::fs::rename(&artifact_backup, &artifact_dir).unwrap();

    let conversation_id = main_conversation_id(&session).await;
    let facts = session
        .tool_facts(
            "",
            ToolFactsOptions::new("large-input").conversation(&conversation_id),
        )
        .await
        .unwrap();
    assert_eq!(facts["items"][0]["outcome"], "not-executed");
    assert_eq!(facts["items"][0]["code"], "storage-failed");
    assert_eq!(tool.execute_calls.load(Ordering::SeqCst), 0);
    within(server.close()).await.unwrap();
}

#[tokio::test]
async fn prepared_arguments_over_artifact_limit_fail_as_not_executed() {
    let dir = TempDir::new();
    let tool = Arc::new(ToolApp {
        parse_calls: Arc::new(AtomicUsize::new(0)),
        execute_calls: Arc::new(AtomicUsize::new(0)),
        prepared_bytes: 8 * 1024 * 1024 + 1,
        artifact_dir: None,
        artifact_backup: None,
    });
    let server = within(AgentServer::create(options(
        dir.0.clone(),
        gate(false),
        protocol(
            Arc::new(AtomicUsize::new(0)),
            Arc::new(Mutex::new(Vec::new())),
        ),
        tool.clone(),
    )))
    .await
    .unwrap();
    let id = "33333333-3333-4333-8333-333333333333";
    let session = start_input(&server, id).await;
    assert_eq!(
        within(session.submission("large-input").wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    let conversation_id = main_conversation_id(&session).await;
    let facts = session
        .tool_facts(
            "",
            ToolFactsOptions::new("large-input").conversation(&conversation_id),
        )
        .await
        .unwrap();
    assert_eq!(facts["items"][0]["outcome"], "not-executed");
    assert_eq!(facts["items"][0]["code"], "tool-arguments-too-large");
    assert_eq!(tool.execute_calls.load(Ordering::SeqCst), 0);
    within(server.close()).await.unwrap();
}

#[tokio::test]
async fn small_prepared_arguments_still_obey_artifact_limit() {
    let dir = TempDir::new();
    let tool = Arc::new(ToolApp {
        parse_calls: Arc::new(AtomicUsize::new(0)),
        execute_calls: Arc::new(AtomicUsize::new(0)),
        prepared_bytes: 4,
        artifact_dir: None,
        artifact_backup: None,
    });
    let mut options = options(
        dir.0.clone(),
        gate(false),
        protocol(
            Arc::new(AtomicUsize::new(0)),
            Arc::new(Mutex::new(Vec::new())),
        ),
        tool.clone(),
    );
    options.max_artifact_bytes = 20;
    let server = within(AgentServer::create(options)).await.unwrap();
    let id = "44444444-4444-4444-8444-444444444444";
    let session = start_input(&server, id).await;
    assert_eq!(
        within(session.submission("large-input").wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    let conversation_id = main_conversation_id(&session).await;
    let facts = session
        .tool_facts(
            "",
            ToolFactsOptions::new("large-input").conversation(&conversation_id),
        )
        .await
        .unwrap();
    assert_eq!(facts["items"][0]["outcome"], "not-executed");
    assert_eq!(facts["items"][0]["code"], "tool-arguments-too-large");
    assert_eq!(tool.execute_calls.load(Ordering::SeqCst), 0);
    within(server.close()).await.unwrap();
}

#[tokio::test]
async fn saved_tool_result_recovers_before_tool_batch_commit_without_resampling() {
    let dir = TempDir::new();
    let result_ready = Arc::new(AtomicBool::new(false));
    let first_gate = Arc::new(Gate {
        enabled: AtomicBool::new(false),
        reached: Notify::new(),
        release: Notify::new(),
        pause_read: AtomicBool::new(false),
        read_entered: Notify::new(),
        read_release: Notify::new(),
        pause_after_result: AtomicBool::new(true),
        result_saved: Notify::new(),
        result_ready: Some(result_ready.clone()),
    });
    let tool = tool();
    let model_calls = Arc::new(AtomicUsize::new(0));
    let tool_messages = Arc::new(Mutex::new(Vec::new()));
    let first = within(AgentServer::create(options(
        dir.0.clone(),
        first_gate.clone(),
        protocol_with_result_flag(model_calls.clone(), tool_messages.clone(), result_ready),
        tool.clone(),
    )))
    .await
    .unwrap();
    let id = "55555555-5555-4555-8555-555555555555";
    let session = start_input(&first, id).await;
    within(first_gate.result_saved.notified()).await;

    let session_dir = dir.0.join("tools").join("sessions").join(id);
    let journal = session_dir.join("main.jsonl");
    let rows = std::fs::read_to_string(&journal)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    let result_row = rows
        .iter()
        .position(|row| {
            row["changes"].as_array().unwrap().iter().any(|change| {
                change["id"]
                    .as_str()
                    .is_some_and(|key| key.starts_with("request:"))
                    && change["value"]["resultBody"]["ref"].is_string()
            })
        })
        .expect("tool result was durably saved before the post-sample authorization gate");
    assert!(rows[result_row..].iter().all(|row| {
        !row["changes"].as_array().unwrap().iter().any(|change| {
            change["id"]
                .as_str()
                .is_some_and(|key| key.starts_with("call:"))
        })
    }));
    session.close().await;
    within(first.close()).await.unwrap();
    std::fs::write(
        &journal,
        rows[..=result_row]
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
            + "\n",
    )
    .unwrap();

    let resumed = within(AgentServer::create(options(
        dir.0.clone(),
        gate(false),
        protocol(model_calls.clone(), tool_messages),
        tool.clone(),
    )))
    .await
    .unwrap();
    within(resumed.recover()).await.unwrap();
    let session = within(resumed.open_session("tools", id, owner()))
        .await
        .unwrap();
    within(session.resume()).await.unwrap();
    assert_eq!(
        within(session.submission("large-input").wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(model_calls.load(Ordering::SeqCst), 2);
    assert_eq!(tool.parse_calls.load(Ordering::SeqCst), 1);
    assert_eq!(tool.execute_calls.load(Ordering::SeqCst), 1);
    within(resumed.close()).await.unwrap();
}
