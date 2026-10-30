use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::*;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::sync::Notify;

const OWNER: &str = "{\"namespace\":\"rebind\",\"id\":\"owner\",\"scope\":\"test\"}";
const HASH_A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const HASH_B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

struct Runtime {
    gate_model: Mutex<Option<String>>,
    deny_model: Mutex<Option<String>>,
    entered: Notify,
    release: Notify,
    calls: AtomicUsize,
    deny_old_source: AtomicBool,
    gate_configure: AtomicBool,
}
impl Runtime {
    fn new() -> Self {
        Self {
            gate_model: Mutex::new(None),
            deny_model: Mutex::new(None),
            entered: Notify::new(),
            release: Notify::new(),
            calls: AtomicUsize::new(0),
            deny_old_source: AtomicBool::new(false),
            gate_configure: AtomicBool::new(false),
        }
    }
}
#[async_trait]
impl Authorizer for Runtime {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "configure" && self.gate_configure.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if access["action"] == "execute" {
            let model = access["model"].as_str().unwrap_or_default();
            if self.deny_old_source.load(Ordering::SeqCst)
                && model == "model/other"
                && access["sources"]
                    .as_array()
                    .is_some_and(|sources| sources.contains(&json!("materials")))
            {
                return Authorization::Denied;
            }
            let should_gate = self.gate_model.lock().unwrap().as_deref() == Some(model);
            if should_gate {
                self.gate_model.lock().unwrap().take();
                self.entered.notify_one();
                self.release.notified().await;
            }
            if self.deny_model.lock().unwrap().as_deref() == Some(model) {
                return Authorization::Denied;
            }
        }
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for Runtime {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("key".into())
    }
}
#[async_trait]
impl Protocol for Runtime {
    async fn stream(&self, _: Value) -> Result<ModelStream> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Box::pin(stream::iter(vec![Ok(
            json!({"type":"result","text":"answer","stop":"stop"}),
        )])))
    }
}
struct RuntimeHandler;
#[async_trait]
impl solaris_agent::Handler for RuntimeHandler {}

fn folder() -> PathBuf {
    std::env::temp_dir().join(format!("solaris-rebind-{}", uuid::Uuid::new_v4()))
}
fn interactive(version: &str) -> Channel {
    let model = if version == "1" {
        "model/text"
    } else {
        "model/other"
    };
    let mut config = json!({
        "name":"chat","version":version,
        "conversation":{"model":model,"instructions":"answer","sampling":{"maxOutputTokens":64}},
        "configuration":{"conversations":{"main":{"model":["model/text","model/other"]}}},
        "limits":{"timeoutMs":60000,"requestTimeoutMs":60000}
    });
    if version == "1" {
        config["knowledge"] = json!([{"source":"materials","text":"historical private material"}]);
    }
    define_interactive_channel(config, Arc::new(RuntimeHandler)).unwrap()
}
async fn server(path: &Path, version: &str, hash: &str, runtime: &Arc<Runtime>) -> AgentServer {
    let channel = interactive(version);
    let mut options = ServerOptions::new(
        path.to_path_buf(),
        vec![channel.clone()],
        vec![json!({
            "id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},
            "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":256},{"id":"other","contextTokens":8192,"maxOutputTokens":256}]
        })],
        HashMap::from([("chat".to_owned(), hash.to_owned())]),
        runtime.clone(),
        runtime.clone(),
    );
    options.protocol = runtime.clone();
    AgentServer::create(options).await.unwrap()
}
fn owner() -> Value {
    serde_json::from_str(OWNER).unwrap()
}

#[tokio::test]
async fn rebind_preserves_old_input_and_applies_new_binding_to_future_input() {
    let path = folder();
    let runtime = Arc::new(Runtime::new());
    let first = server(&path, "1", HASH_A, &runtime).await;
    let session = first
        .create_session(
            "chat",
            "11111111-1111-4111-8111-111111111111",
            owner(),
            None,
        )
        .await
        .unwrap();
    let branch_id = session.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    let first_input = session
        .submit(
            "before",
            json!("before"),
            InputOptions {
                branch_id,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(first_input.wait().await.unwrap()["status"], "completed");
    let old_messages = session.messages(HistoryOptions::default()).await.unwrap()["items"].clone();
    let old_point = session
        .safe_points(SafePointsOptions::default())
        .await
        .unwrap()["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|point| point["kind"] == "interactive-turn")
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let old_branch = session.view().await.unwrap()["branch"].clone();
    first.close().await.unwrap();

    let second = server(&path, "2", HASH_B, &runtime).await;
    let opened = second
        .open_session("chat", "11111111-1111-4111-8111-111111111111", owner())
        .await
        .unwrap();
    let incompatible = opened.view().await.unwrap();
    assert_eq!(incompatible["implementation"]["boundHash"], HASH_A);
    assert_eq!(incompatible["implementation"]["availableHash"], HASH_B);
    assert_eq!(incompatible["implementation"]["compatible"], false);
    let rebound = opened
        .rebind(RebindOptions {
            expected_head: BranchHead {
                branch_id: old_branch["branchId"].as_str().unwrap().to_owned(),
                head: old_branch["head"].as_str().unwrap().to_owned(),
            },
            implementation_hash: HASH_B.to_owned(),
        })
        .await
        .unwrap();
    assert_eq!(rebound["implementation"]["compatible"], true);
    assert_eq!(
        opened.messages(HistoryOptions::default()).await.unwrap()["items"],
        old_messages
    );
    assert_eq!(
        opened.find_input("before").await.unwrap().unwrap()["contentVersion"],
        "1"
    );

    let branch_id = rebound["branch"]["branchId"].as_str().map(str::to_owned);
    let second_input = opened
        .submit(
            "after",
            json!("after"),
            InputOptions {
                branch_id,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(second_input.wait().await.unwrap()["status"], "completed");
    runtime.deny_old_source.store(true, Ordering::SeqCst);
    let branch_id = opened.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    let denied = opened
        .submit(
            "denied-history",
            json!("after"),
            InputOptions {
                branch_id,
                ..Default::default()
            },
        )
        .await;
    assert_eq!(denied.err().unwrap().code, "forbidden");
    assert!(opened.find_input("denied-history").await.unwrap().is_none());
    runtime.deny_old_source.store(false, Ordering::SeqCst);
    let current = opened.view().await.unwrap()["branch"].clone();
    opened
        .rewind(RewindOptions {
            operation_id: uuid::Uuid::new_v4().to_string(),
            point_id: old_point,
            expected_head: BranchHead {
                branch_id: current["branchId"].as_str().unwrap().to_owned(),
                head: current["head"].as_str().unwrap().to_owned(),
            },
        })
        .await
        .unwrap();
    let rewound = opened.view().await.unwrap();
    assert_eq!(rewound["implementation"]["boundHash"], HASH_A);
    assert_eq!(rewound["implementation"]["compatible"], false);
    second.close().await.unwrap();
    let cold = server(&path, "2", HASH_B, &runtime).await;
    let cold_open = cold
        .open_session("chat", "11111111-1111-4111-8111-111111111111", owner())
        .await
        .unwrap();
    assert_eq!(
        cold_open.view().await.unwrap()["implementation"]["boundHash"],
        HASH_A
    );
    assert_eq!(
        cold_open.view().await.unwrap()["implementation"]["compatible"],
        false
    );
    assert_eq!(
        cold_open.find_input("before").await.unwrap().unwrap()["contentVersion"],
        "1"
    );
    cold.close().await.unwrap();
    let _ = std::fs::remove_dir_all(path);
}

#[tokio::test]
async fn submission_rechecks_new_binding_authorization_after_rebind() {
    let path = folder();
    let runtime = Arc::new(Runtime::new());
    let server = server(&path, "1", HASH_A, &runtime).await;
    let session = server
        .create_session(
            "chat",
            "11111111-1111-4111-8111-111111111112",
            owner(),
            None,
        )
        .await
        .unwrap();
    let head = session.view().await.unwrap()["branch"].clone();
    let branch_id = head["branchId"].as_str().map(str::to_owned);
    session
        .configure(
            json!({"conversations":{"main":{"model":"model/other"}}}),
            head["branchId"].as_str().map(str::to_owned),
        )
        .await
        .unwrap();
    *runtime.gate_model.lock().unwrap() = Some("model/other".into());
    let submitting = session.clone();
    let submission_branch = branch_id.clone();
    let task = tokio::spawn(async move {
        submitting
            .submit(
                "race",
                json!("race"),
                InputOptions {
                    branch_id: submission_branch,
                    ..Default::default()
                },
            )
            .await
    });
    runtime.entered.notified().await;
    let head = session.view().await.unwrap()["branch"].clone();
    session
        .rebind(RebindOptions {
            expected_head: BranchHead {
                branch_id: head["branchId"].as_str().unwrap().into(),
                head: head["head"].as_str().unwrap().into(),
            },
            implementation_hash: HASH_A.into(),
        })
        .await
        .unwrap();
    *runtime.deny_model.lock().unwrap() = Some("model/text".into());
    runtime.release.notify_one();
    let error = match task.await.unwrap() {
        Ok(_) => panic!("submission unexpectedly succeeded"),
        Err(error) => error,
    };
    assert_eq!((error.code.as_str(), error.status), ("forbidden", 403));
    assert!(session.find_input("race").await.unwrap().is_none());
    assert_eq!(runtime.calls.load(Ordering::SeqCst), 0);
    server.close().await.unwrap();
    let _ = std::fs::remove_dir_all(path);
}

#[tokio::test]
async fn close_during_rebind_authorization_does_not_commit_a_binding() {
    let path = folder();
    let runtime = Arc::new(Runtime::new());
    let server = server(&path, "1", HASH_A, &runtime).await;
    let session_id = "11111111-1111-4111-8111-111111111113";
    let session = server
        .create_session("chat", session_id, owner(), None)
        .await
        .unwrap();
    let head = session.view().await.unwrap()["branch"].clone();
    runtime.gate_configure.store(true, Ordering::SeqCst);
    let rebinding = session.clone();
    let task = tokio::spawn(async move {
        rebinding
            .rebind(RebindOptions {
                expected_head: BranchHead {
                    branch_id: head["branchId"].as_str().unwrap().to_owned(),
                    head: head["head"].as_str().unwrap().to_owned(),
                },
                implementation_hash: HASH_A.to_owned(),
            })
            .await
    });
    runtime.entered.notified().await;
    session.close().await;
    runtime.release.notify_one();
    let error = task.await.unwrap().unwrap_err();
    assert_eq!(error.code, "session-closed");
    assert_eq!(
        session.view().await.unwrap()["implementation"]["boundHash"],
        HASH_A
    );
    let journal = std::fs::read_to_string(
        path.join("chat")
            .join("sessions")
            .join(session_id)
            .join("main.jsonl"),
    )
    .unwrap();
    assert!(!journal.contains("binding:"));
    server.close().await.unwrap();
    let _ = std::fs::remove_dir_all(path);
}

struct ToolBindingRuntime {
    deny_new_model_old_lookup: AtomicBool,
    model_calls: AtomicUsize,
    executed: Mutex<Vec<String>>,
}
impl ToolBindingRuntime {
    fn new() -> Self {
        Self {
            deny_new_model_old_lookup: AtomicBool::new(false),
            model_calls: AtomicUsize::new(0),
            executed: Mutex::new(Vec::new()),
        }
    }
}
#[async_trait]
impl Authorizer for ToolBindingRuntime {
    async fn authorize(&self, access: Value) -> Authorization {
        if self.deny_new_model_old_lookup.load(Ordering::SeqCst)
            && access["action"] == "read"
            && access["model"] == "model/other"
            && access["tool"]["name"] == "old_lookup"
        {
            Authorization::Denied
        } else {
            Authorization::Allowed
        }
    }
}
#[async_trait]
impl CredentialResolver for ToolBindingRuntime {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("key".into())
    }
}
#[async_trait]
impl Protocol for ToolBindingRuntime {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        self.model_calls.fetch_add(1, Ordering::SeqCst);
        let messages = request["payload"]["messages"].as_array().unwrap();
        if messages
            .last()
            .is_some_and(|message| message["role"] == "tool")
        {
            return Ok(Box::pin(stream::iter(vec![Ok(
                json!({"type":"result","text":"answer","stop":"stop"}),
            )])));
        }
        let name = request["payload"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|tool| {
                ["old_lookup", "new_lookup"]
                    .iter()
                    .find(|name| tool["name"] == **name)
                    .copied()
            })
            .ok_or_else(|| Error::new("missing-test-tool", 500))?;
        let event = json!({
            "type":"result","text":"","stop":"tools",
            "toolCalls":[{"id":"lookup-call","name":name,"arguments":format!("{{\"lookup\":\"{name}\"}}" )}]
        });
        Ok(Box::pin(stream::iter(vec![Ok(event)])))
    }
}
#[async_trait]
impl ToolHandler for ToolBindingRuntime {
    async fn execute(&self, arguments: Value, _: ToolContext) -> Result<Value> {
        let name = arguments["lookup"].as_str().unwrap().to_owned();
        self.executed.lock().unwrap().push(name.clone());
        Ok(json!({"data":{"source":format!("{name}-source")}}))
    }
}

fn lookup_tool(name: &str, source: &str, runtime: Arc<ToolBindingRuntime>) -> Tool {
    Tool::new(
        json!({
            "name":name,"description":name,"sources":[source],
            "parameters":{"type":"object","properties":{"lookup":{"type":"string"}},"required":["lookup"],"additionalProperties":false}
        }),
        runtime,
    )
    .unwrap()
}

async fn tool_binding_server(
    path: &Path,
    version: &str,
    hash: &str,
    runtime: &Arc<ToolBindingRuntime>,
) -> AgentServer {
    let (model, tool_name, source, headroom_tokens) = if version == "1" {
        ("model/text", "old_lookup", "old-source", 37)
    } else {
        ("model/other", "new_lookup", "new-source", 5)
    };
    let channel = define_interactive_channel(
        json!({
            "name":"chat","version":version,"tools":[tool_name],
            "conversation":{"model":model,"instructions":"answer","sampling":{"maxOutputTokens":64},"context":{"headroomTokens":headroom_tokens},"tools":[tool_name]},
            "limits":{"timeoutMs":60000,"requestTimeoutMs":60000}
        }),
        Arc::new(RuntimeHandler),
    )
    .unwrap();
    let mut options = ServerOptions::new(
        path.to_path_buf(),
        vec![channel],
        vec![json!({
            "id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},
            "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":256},{"id":"other","contextTokens":4096,"maxOutputTokens":256}]
        })],
        HashMap::from([("chat".to_owned(), hash.to_owned())]),
        runtime.clone(),
        runtime.clone(),
    );
    options.registered_tools = vec![lookup_tool(tool_name, source, runtime.clone())];
    options.protocol = runtime.clone();
    AgentServer::create(options).await.unwrap()
}

#[tokio::test]
async fn old_and_new_tool_calls_keep_their_binding_across_cold_reopen() {
    let path = folder();
    let runtime = Arc::new(ToolBindingRuntime::new());
    let session_id = "11111111-1111-4111-8111-111111111114";
    let first = tool_binding_server(&path, "1", HASH_A, &runtime).await;
    let session = first
        .create_session("chat", session_id, owner(), None)
        .await
        .unwrap();
    let first_input = session
        .submit(
            "old-call",
            json!("use old lookup"),
            InputOptions {
                branch_id: session.view().await.unwrap()["branch"]["branchId"]
                    .as_str()
                    .map(str::to_owned),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(first_input.wait().await.unwrap()["status"], "completed");
    assert_eq!(runtime.executed.lock().unwrap().as_slice(), ["old_lookup"]);
    let old_request_ref = session.activity(None).await.unwrap()["requests"][0]["requestRef"]
        .as_str()
        .unwrap()
        .to_owned();
    first.close().await.unwrap();

    let second = tool_binding_server(&path, "2", HASH_B, &runtime).await;
    let opened = second
        .open_session("chat", session_id, owner())
        .await
        .unwrap();
    let old_head = opened.view().await.unwrap()["branch"].clone();
    let rebound = opened
        .rebind(RebindOptions {
            expected_head: BranchHead {
                branch_id: old_head["branchId"].as_str().unwrap().to_owned(),
                head: old_head["head"].as_str().unwrap().to_owned(),
            },
            implementation_hash: HASH_B.to_owned(),
        })
        .await
        .unwrap();
    let second_input = opened
        .submit(
            "new-call",
            json!("use new lookup"),
            InputOptions {
                branch_id: rebound["branch"]["branchId"].as_str().map(str::to_owned),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(second_input.wait().await.unwrap()["status"], "completed");
    assert_eq!(
        runtime.executed.lock().unwrap().as_slice(),
        ["old_lookup", "new_lookup"]
    );
    let request_refs = opened.activity(None).await.unwrap()["requests"]
        .as_array()
        .unwrap()
        .iter()
        .map(|request| request["requestRef"].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    let mut new_request_ref = None;
    for request_ref in &request_refs {
        if opened.context(request_ref).await.unwrap()["model"] == "model/other" {
            new_request_ref = Some(request_ref.clone());
            break;
        }
    }
    let new_request_ref = new_request_ref.expect("rebound request should use model/other");
    let old_context = opened.context(&old_request_ref).await.unwrap();
    assert_eq!(old_context["model"], "model/text");
    assert_eq!(old_context["contextTokens"], 8192);
    assert_eq!(old_context["headroomTokens"], 37);
    let new_context = opened.context(&new_request_ref).await.unwrap();
    assert_eq!(new_context["contextTokens"], 4096);
    assert_eq!(new_context["headroomTokens"], 5);
    assert_eq!(new_context["model"], "model/other");

    let calls_before_denial = runtime.model_calls.load(Ordering::SeqCst);
    let branch_id = opened.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    runtime
        .deny_new_model_old_lookup
        .store(true, Ordering::SeqCst);
    let error = opened
        .submit(
            "denied-old-source",
            json!("must not sample"),
            InputOptions {
                branch_id,
                ..Default::default()
            },
        )
        .await
        .err()
        .unwrap();
    assert_eq!(error.code, "forbidden");
    assert_eq!(
        runtime.model_calls.load(Ordering::SeqCst),
        calls_before_denial
    );
    runtime
        .deny_new_model_old_lookup
        .store(false, Ordering::SeqCst);
    assert!(
        opened
            .find_input("denied-old-source")
            .await
            .unwrap()
            .is_none()
    );

    let messages = opened.messages(HistoryOptions::default()).await.unwrap();
    assert!(
        messages["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["content"] == "use old lookup")
    );
    assert!(
        messages["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|message| message["content"] == "use new lookup")
    );
    let usage = opened.usage(UsageOptions::default()).await.unwrap();
    assert_eq!(usage["totals"]["attempts"], 4);
    second.close().await.unwrap();

    let cold = tool_binding_server(&path, "2", HASH_B, &runtime).await;
    let cold_open = cold
        .open_session("chat", session_id, owner())
        .await
        .unwrap();
    let cold_messages = cold_open.messages(HistoryOptions::default()).await.unwrap();
    assert_eq!(cold_messages["items"], messages["items"]);
    assert_eq!(
        cold_open.usage(UsageOptions::default()).await.unwrap(),
        usage
    );
    let old_context = cold_open.context(&old_request_ref).await.unwrap();
    assert_eq!(old_context["contextTokens"], 8192);
    assert_eq!(old_context["headroomTokens"], 37);
    let new_context = cold_open.context(&new_request_ref).await.unwrap();
    assert_eq!(new_context["contextTokens"], 4096);
    assert_eq!(new_context["headroomTokens"], 5);
    assert_eq!(
        runtime.model_calls.load(Ordering::SeqCst),
        calls_before_denial
    );
    cold.close().await.unwrap();
    let _ = std::fs::remove_dir_all(path);
}
