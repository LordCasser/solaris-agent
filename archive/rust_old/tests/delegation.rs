use async_stream::stream;
use async_trait::async_trait;
use futures_util::{StreamExt, future::BoxFuture, stream};
use serde_json::{Value, json};
use solaris_agent::*;
use std::{
    collections::{BTreeMap, HashSet},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("solaris-delegation-test-{}", uuid::Uuid::new_v4())))
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
struct Auth;
#[async_trait]
impl Authorizer for Auth {
    async fn authorize(&self, _: Value) -> Authorization {
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for Auth {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("key".into())
    }
}
struct SlowEndAuth;
#[async_trait]
impl Authorizer for SlowEndAuth {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["tool"]["name"] == "end" {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for SlowEndAuth {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("key".into())
    }
}
struct ParentModelPrivateRead;
#[async_trait]
impl Authorizer for ParentModelPrivateRead {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "read"
            && access["model"] == "e/child"
            && access["sources"]
                .as_array()
                .is_some_and(|sources| sources.contains(&json!("private")))
        {
            Authorization::Denied
        } else {
            Authorization::Allowed
        }
    }
}
struct NarrowModelPrivateRead;
#[async_trait]
impl Authorizer for NarrowModelPrivateRead {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "read"
            && access["model"] == "e/narrow"
            && access["sources"]
                .as_array()
                .is_some_and(|sources| sources.contains(&json!("private")))
        {
            Authorization::Denied
        } else {
            Authorization::Allowed
        }
    }
}
#[async_trait]
impl CredentialResolver for NarrowModelPrivateRead {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("key".into())
    }
}
#[async_trait]
impl CredentialResolver for ParentModelPrivateRead {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("key".into())
    }
}
struct Flow;
#[async_trait]
impl Handler for Flow {
    async fn advance(&self, _: Value, ctx: WorkflowContext) -> Result<()> {
        let result = ctx.investigate("parent", "main", "task", None).await?;
        if result["status"] == "completed" {
            ctx.finish("done").await?;
        }
        Ok(())
    }
}
struct Script(Arc<dyn Fn(Value) -> BoxFuture<'static, Result<Value>> + Send + Sync>);
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        let result = (self.0)(request).await?;
        Ok(Box::pin(stream::iter(vec![Ok(result)])))
    }
}
fn script(
    f: impl Fn(Value) -> BoxFuture<'static, Result<Value>> + Send + Sync + 'static,
) -> Arc<Script> {
    Arc::new(Script(Arc::new(f)))
}
struct InterleavedReasoning {
    started: Arc<AtomicUsize>,
    both_started: Arc<Notify>,
    release: Arc<tokio::sync::Semaphore>,
    parent_calls: AtomicUsize,
}
#[async_trait]
impl Protocol for InterleavedReasoning {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        if !is_child(&request) {
            let event = if self.parent_calls.fetch_add(1, Ordering::SeqCst) == 0 {
                calls(vec![
                    ("conversation_create", create("one")),
                    ("conversation_create", create("two")),
                ])
            } else {
                json!({"type":"result","text":"parent done","stop":"stop"})
            };
            return Ok(Box::pin(stream::iter(vec![Ok(event)])));
        }
        let ordinal = self.started.fetch_add(1, Ordering::SeqCst) + 1;
        let started = self.started.clone();
        let both_started = self.both_started.clone();
        self.both_started.notify_one();
        let release = self.release.clone();
        Ok(Box::pin(stream! {
            yield Ok(json!({"type":"delta","kind":"reasoning","text":format!("child-{ordinal}")}));
            while started.load(Ordering::SeqCst) < 2 {
                both_started.notified().await;
            }
            let permit = release.acquire().await.unwrap();
            permit.forget();
            yield Ok(json!({"type":"delta","kind":"reasoning","text":format!("extra-{ordinal}")}));
            yield Ok(end());
        }))
    }
}
fn end() -> Value {
    calls(vec![("end", json!({"answer":"done"}))])
}
fn calls(items: Vec<(&str, Value)>) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":items.iter().enumerate().map(|(i,(name,args))|json!({"id":format!("p{i}"),"name":name,"arguments":args.to_string()})).collect::<Vec<_>>()})
}
fn create(key: &str) -> Value {
    json!({"key":key,"target":"worker","material":key})
}
fn text() -> Value {
    json!({"type":"result","text":"done","stop":"stop"})
}
struct RetrySafeTool {
    attempts: AtomicUsize,
    first_started: Notify,
}
#[async_trait]
impl ToolHandler for RetrySafeTool {
    async fn execute(&self, _: Value, _: ToolContext) -> Result<Value> {
        if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            self.first_started.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(json!({"data":"safe result"}))
    }
}
fn metered(mut event: Value, input: u64) -> Value {
    event["usage"] = json!({"input":input,"output":1,"cacheRead":input});
    event["finalFields"] = json!(["input", "output", "cacheRead"]);
    event
}
fn is_child(r: &Value) -> bool {
    r["payload"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|m| m["content"].as_str().unwrap_or("").contains("CHILD"))
}
fn receipts(r: &Value) -> Vec<Value> {
    r["payload"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["role"] == "tool")
        .map(|m| {
            serde_json::from_str(m["content"].as_str().unwrap())
                .unwrap_or_else(|_| m["content"].clone())
        })
        .collect()
}
fn owner() -> Value {
    json!({"namespace":"delegation-test","id":"owner","scope":"team"})
}
fn role() -> Value {
    json!({"model":"e/m","instructions":"PARENT","sampling":{"maxOutputTokens":256},"end":{"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false}})
}
fn channel(kind: &str, max_generation: u64, max_children: u64) -> Channel {
    let mut child = role();
    child["instructions"] = json!("CHILD");
    let mut cfg = json!({"name":"test","version":"1","delegation":{"targets":{"worker":child},"maxGeneration":max_generation,"maxChildren":max_children},"limits":{"timeoutMs":60000,"maxModelCalls":20,"maxToolCalls":32}});
    if kind == "workflow" {
        cfg["configurations"] = json!({"main":role()});
        define_workflow_channel(cfg, Arc::new(Flow)).unwrap()
    } else {
        let mut main = role();
        main.as_object_mut().unwrap().remove("end");
        cfg["conversation"] = main;
        define_interactive_channel(cfg, Arc::new(Flow)).unwrap()
    }
}
async fn server(
    dir: &Temp,
    channel: Channel,
    protocol: Arc<dyn Protocol>,
    concurrency: usize,
) -> AgentServer {
    let mut opts = ServerOptions::new(
        dir.0.clone(),
        vec![channel.clone()],
        vec![
            json!({"id":"e","type":"chat-completions","baseUrl":"https://invalid.test/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"m","contextTokens":32768,"maxOutputTokens":1024}]}),
        ],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        Arc::new(Auth),
        Arc::new(Auth),
    );
    opts.protocol = protocol;
    opts.max_concurrent_requests = concurrency;
    opts.max_concurrent_tools = 1;
    AgentServer::create(opts).await.unwrap()
}
async fn submit(server: &AgentServer) -> (Session, Submission) {
    let session = server
        .create_session("test", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    let branch = session.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    let sub = session
        .submit(
            "run",
            json!("task"),
            InputOptions {
                branch_id: branch,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    (session, sub)
}
async fn done(sub: &Submission) -> Value {
    tokio::time::timeout(Duration::from_secs(8), sub.wait())
        .await
        .expect("delegation timeout")
        .unwrap()
}
fn shared_budget_channel(kind: &str) -> Channel {
    let mut channel = channel(kind, 1, 4);
    let mut config = channel.config.clone();
    config["configuration"] =
        json!({"limits":{"maxModelCalls":{"min":1,"max":4},"maxToolCalls":{"min":1,"max":4}}});
    channel.config = config;
    channel
}
async fn configure_budget(session: &Session, values: Value) {
    let state = session.configuration().await.unwrap();
    session
        .configure(values, state["branchId"].as_str().map(str::to_owned))
        .await
        .unwrap();
}
#[tokio::test]
async fn delegated_children_share_input_model_budget_at_request_commit() {
    for kind in ["interactive", "workflow"] {
        let dir = Temp::new();
        let models = Arc::new(AtomicUsize::new(0));
        let children = Arc::new(AtomicUsize::new(0));
        let protocol = script({
            let models = models.clone();
            let children = children.clone();
            move |request| {
                let models = models.clone();
                let children = children.clone();
                Box::pin(async move {
                    models.fetch_add(1, Ordering::SeqCst);
                    if is_child(&request) {
                        children.fetch_add(1, Ordering::SeqCst);
                        Ok(end())
                    } else {
                        Ok(calls(vec![
                            ("conversation_create", create("one")),
                            ("conversation_create", create("two")),
                        ]))
                    }
                })
            }
        });
        let core = server(&dir, shared_budget_channel(kind), protocol, 4).await;
        let session = core
            .create_session("test", &uuid::Uuid::new_v4().to_string(), owner(), None)
            .await
            .unwrap();
        configure_budget(&session, json!({"limits":{"maxModelCalls":2}})).await;
        let branch = session.view().await.unwrap()["branch"]["branchId"]
            .as_str()
            .map(str::to_owned);
        let submission = session
            .submit(
                "budget-run",
                json!("task"),
                InputOptions {
                    branch_id: branch,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let result = done(&submission).await;
        assert_eq!(result["status"], "failed");
        assert_eq!(result["code"], "model-call-limit");
        assert!(models.load(Ordering::SeqCst) <= 2);
        core.close().await.unwrap();
    }
}

#[tokio::test]
async fn concurrent_child_reasoning_previews_keep_request_and_conversation_identity() {
    let dir = Temp::new();
    let started = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let protocol = Arc::new(InterleavedReasoning {
        started: started.clone(),
        both_started: Arc::new(Notify::new()),
        release: release.clone(),
        parent_calls: AtomicUsize::new(0),
    });
    let core = server(&dir, channel("interactive", 1, 4), protocol, 4).await;
    let (session, submission) = submit(&core).await;
    let previews = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let activity = session.activity(None).await.unwrap();
            let previews = activity["partials"].as_array().cloned().unwrap_or_default();
            if previews.len() == 2 {
                break previews;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both child reasoning previews should be observable");
    assert_eq!(started.load(Ordering::SeqCst), 2);
    assert_ne!(previews[0]["requestRef"], previews[1]["requestRef"]);
    assert_ne!(previews[0]["conversationId"], previews[1]["conversationId"]);
    assert!(previews.iter().all(|preview| {
        preview["blocks"]
            .as_array()
            .is_some_and(|blocks| blocks.len() == 1 && blocks[0]["type"] == "reasoning")
    }));
    let visible = &previews[0];
    let hidden = &previews[1];
    let visible_conversation = visible["conversationId"].as_str().unwrap();
    let visible_ref = visible["requestRef"].as_str().unwrap();
    let hidden_text = hidden["blocks"][0]["text"].as_str().unwrap();
    let expected_delta = format!(
        "extra-{}",
        visible["blocks"][0]["text"]
            .as_str()
            .unwrap()
            .trim_start_matches("child-")
    );
    let scoped_activity = session.activity(Some(visible_conversation)).await.unwrap();
    assert_eq!(scoped_activity["partials"].as_array().unwrap().len(), 1);
    assert_eq!(scoped_activity["partials"][0]["requestRef"], visible_ref);
    let mut scoped = session
        .watch_activity(Some(visible_conversation))
        .await
        .unwrap();
    let snapshot = scoped.next().await.unwrap().unwrap();
    assert_eq!(snapshot["type"], "snapshot");
    assert_eq!(snapshot["partials"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["partials"][0]["requestRef"], visible_ref);
    assert!(!snapshot.to_string().contains(hidden_text));
    release.add_permits(2);
    let own_delta = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let event = scoped.next().await.unwrap().unwrap();
            if event["type"] == "delta" {
                break event;
            }
        }
    })
    .await
    .expect("scoped stream should receive its own child's next delta");
    assert_eq!(own_delta["conversationId"], visible_conversation);
    assert_eq!(own_delta["delta"]["text"], expected_delta);
    assert_ne!(
        own_delta["delta"]["text"],
        format!("extra-{}", hidden_text.trim_start_matches("child-"))
    );
    assert_eq!(done(&submission).await["status"], "completed");
    drop(scoped);
    core.close().await.unwrap();
}

#[tokio::test]
async fn over_budget_ask_is_not_frozen_after_parent_and_child_consume_shared_slots() {
    let dir = Temp::new();
    let parent_calls = Arc::new(AtomicUsize::new(0));
    let protocol = script(move |request| {
        let parent_calls = parent_calls.clone();
        Box::pin(async move {
            if is_child(&request) {
                return Ok(end());
            }
            match parent_calls.fetch_add(1, Ordering::SeqCst) {
                0 => Ok(calls(vec![(
                    "conversation_create",
                    create("ask-budget-child"),
                )])),
                1 => Ok(calls(vec![("conversation_observe", json!({"wait":true}))])),
                2 => {
                    let child = receipts(&request)
                        .iter()
                        .find_map(|receipt| receipt["conversationId"].as_str().map(str::to_owned))
                        .expect("create receipt retains child id");
                    Ok(calls(vec![(
                        "conversation_message",
                        json!({"mode":"ask","conversationId":child,"content":"summarize"}),
                    )]))
                }
                _ => Ok(text()),
            }
        })
    });
    let mut configured = channel("interactive", 1, 2);
    configured.config["configuration"] = json!({
        "limits":{"maxModelCalls":{"min":1,"max":8}}
    });
    let server = server(&dir, configured, protocol, 2).await;
    let session = server
        .create_session("test", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    let branch = session.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    session
        .configure(json!({"limits":{"maxModelCalls":4}}), branch.clone())
        .await
        .unwrap();
    let submission = session
        .submit(
            "ask-budget",
            json!("task"),
            InputOptions {
                branch_id: branch,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let result = done(&submission).await;
    assert_eq!(result["status"], "failed");
    assert_eq!(result["code"], "model-call-limit");
    let snapshot = records(&dir);
    assert!(!snapshot.keys().any(|key| key.starts_with("request:ask:")));
    assert_eq!(
        snapshot
            .keys()
            .filter(|key| key.starts_with("request:"))
            .count(),
        4
    );
    server.close().await.unwrap();
}

#[tokio::test]
async fn configured_tree_tool_quota_does_not_replace_host_retry_capacity() {
    let dir = Temp::new();
    let retry = Arc::new(RetrySafeTool {
        attempts: AtomicUsize::new(0),
        first_started: Notify::new(),
    });
    let tool = Tool::new(
        json!({"name":"query","description":"query","parameters":{"type":"object","properties":{},"additionalProperties":false},"replay":"safe"}),
        retry.clone(),
    )
    .unwrap();
    let mut main = role();
    main.as_object_mut().unwrap().remove("end");
    main["tools"] = json!(["query"]);
    let channel = define_interactive_channel(
        json!({
            "name":"retry-quota","version":"1","tools":["query"],"conversation":main,
            "limits":{"timeoutMs":60000,"maxModelCalls":8,"maxToolCalls":8,"maxToolAttempts":2},
            "configuration":{"limits":{"maxToolCalls":{"min":1,"max":8}}}
        }),
        Arc::new(Flow),
    )
    .unwrap();
    let protocol = script(|request| {
        Box::pin(async move {
            let has_receipt = request["payload"]["messages"]
                .as_array()
                .is_some_and(|messages| messages.iter().any(|message| message["role"] == "tool"));
            if has_receipt {
                Ok(text())
            } else {
                Ok(calls(vec![("query", json!({}))]))
            }
        })
    });
    let build = |protocol: Arc<dyn Protocol>| {
        let mut options = ServerOptions::new(
            dir.0.clone(),
            vec![channel.clone()],
            vec![
                json!({"id":"e","type":"chat-completions","baseUrl":"https://invalid.test/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"m","contextTokens":32768,"maxOutputTokens":1024} ]}),
            ],
            std::collections::HashMap::from([(
                channel.clone().config["name"].as_str().unwrap().to_owned(),
                "f".repeat(64),
            )]),
            Arc::new(Auth),
            Arc::new(Auth),
        );
        options.registered_tools = vec![tool.clone()];
        options.protocol = protocol;
        options
    };
    let session_id = uuid::Uuid::new_v4().to_string();
    let core = AgentServer::create(build(protocol.clone())).await.unwrap();
    let session = core
        .create_session("retry-quota", &session_id, owner(), None)
        .await
        .unwrap();
    let mut activity_events = session.watch_activity(None).await.unwrap();
    let initial_activity = activity_events.next().await.unwrap().unwrap();
    assert_eq!(initial_activity["type"], "snapshot");
    let branch = session.configuration().await.unwrap()["branchId"]
        .as_str()
        .map(str::to_owned);
    session
        .configure(json!({"limits":{"maxToolCalls":1}}), branch.clone())
        .await
        .unwrap();
    let _submission = session
        .submit(
            "safe-retry",
            json!("task"),
            InputOptions {
                branch_id: branch,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    retry.first_started.notified().await;
    let tool_event = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let event = activity_events.next().await.unwrap().unwrap();
            if event["type"] == "tool" && event["status"] == "running" {
                break event;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(tool_event["name"], "query");
    assert_eq!(tool_event["status"], "running");
    assert!(tool_event["argsDigest"].is_string());
    assert!(tool_event.get("args").is_none());
    assert!(tool_event.get("results").is_none());
    drop(activity_events);
    let before = records(&dir);
    let initial_call = before
        .iter()
        .find(|(key, _)| key.starts_with("call:"))
        .unwrap()
        .1;
    assert_eq!(initial_call["attempts"], 1);
    assert!(initial_call["startedAt"].as_u64().is_some());
    let started_at = initial_call["startedAt"].clone();
    core.close().await.unwrap();

    let recovered = AgentServer::create(build(protocol)).await.unwrap();
    let cold = recovered
        .open_session("retry-quota", &session_id, owner())
        .await
        .unwrap();
    let cold_activity = cold.activity(None).await.unwrap();
    assert_eq!(cold_activity["requests"][0]["status"], "completed");
    let mut cold_events = cold.watch_activity(None).await.unwrap();
    let _snapshot = cold_events.next().await.unwrap().unwrap();
    let cold_tool = cold_events.next().await.unwrap().unwrap();
    assert_eq!(cold_tool["type"], "tool");
    assert_eq!(cold_tool["status"], "unknown");
    drop(cold_events);
    cold.resume().await.unwrap();
    let result = cold.submission("safe-retry").wait().await.unwrap();
    assert_eq!(result["status"], "completed");
    let activity = cold.activity(None).await.unwrap();
    assert_eq!(activity["conversations"].as_array().unwrap().len(), 1);
    assert!(activity["conversations"][0].get("role").is_none());
    let conversation_id = activity["conversations"][0]["conversationId"]
        .as_str()
        .unwrap();
    let facts = cold
        .tool_facts(
            "",
            ToolFactsOptions {
                conversation_id: Some(conversation_id.to_owned()),
                ..ToolFactsOptions::new("safe-retry")
            },
        )
        .await
        .unwrap();
    let call_ref = facts["items"][0]["callRef"].as_str().unwrap();
    assert_eq!(facts["items"][0]["conversationId"], conversation_id);
    let value = cold
        .read_conversation_tool_value(
            conversation_id,
            "safe-retry",
            call_ref,
            ToolValueField::Arguments,
            0,
            256,
            Some(facts["untilCommit"].as_u64().unwrap()),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(value["text"].as_str().unwrap()).unwrap(),
        json!({})
    );
    let after = records(&dir);
    let calls = after
        .iter()
        .filter(|(key, _)| key.starts_with("call:"))
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].1["attempts"], 2);
    assert_eq!(calls[0].1["startedAt"], started_at);
    assert_eq!(calls[0].1["outcome"], "completed");
    assert_eq!(retry.attempts.load(Ordering::SeqCst), 2);
    recovered.close().await.unwrap();
}
#[tokio::test]
async fn delegated_tool_batch_over_shared_budget_is_persisted_without_dispatch() {
    for kind in ["interactive", "workflow"] {
        let dir = Temp::new();
        let models = Arc::new(AtomicUsize::new(0));
        let children = Arc::new(AtomicUsize::new(0));
        let protocol = script({
            let models = models.clone();
            let children = children.clone();
            move |_| {
                let models = models.clone();
                let children = children.clone();
                Box::pin(async move {
                    models.fetch_add(1, Ordering::SeqCst);
                    children.fetch_add(1, Ordering::SeqCst);
                    Ok(calls(vec![
                        ("conversation_create", create("one")),
                        ("conversation_create", create("two")),
                    ]))
                })
            }
        });
        let core = server(&dir, shared_budget_channel(kind), protocol, 4).await;
        let session = core
            .create_session("test", &uuid::Uuid::new_v4().to_string(), owner(), None)
            .await
            .unwrap();
        configure_budget(&session, json!({"limits":{"maxToolCalls":1}})).await;
        let branch = session.view().await.unwrap()["branch"]["branchId"]
            .as_str()
            .map(str::to_owned);
        let submission = session
            .submit(
                "tool-budget-run",
                json!("task"),
                InputOptions {
                    branch_id: branch,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let result = done(&submission).await;
        assert_eq!(result["status"], "failed");
        assert_eq!(result["code"], "tool-call-limit");
        assert_eq!(models.load(Ordering::SeqCst), 1);
        assert_eq!(children.load(Ordering::SeqCst), 1);
        core.close().await.unwrap();
    }
}

struct ConfiguredTargetScript {
    parent_calls: AtomicUsize,
    child_calls: AtomicUsize,
    asks: AtomicUsize,
    payloads: Mutex<Vec<Value>>,
}
fn configured_target_channel(skills: &PathBuf) -> Channel {
    let end_schema = json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false});
    let main = json!({"model":"p/old","instructions":"PARENT","sampling":{"maxOutputTokens":256}});
    let child = json!({"model":"p/old","instructions":"CHILD","sampling":{"maxOutputTokens":256},"end":end_schema});
    define_interactive_channel(json!({
        "name":"configured","version":"1","conversation":main,
        "delegation":{"targets":{"worker":child},"maxGeneration":1,"maxChildren":2},
        "limits":{"timeoutMs":20000,"maxModelCalls":20,"maxToolCalls":30},
        "configuration":{
            "conversations":{"delegate:worker":{"instructions":{"selected":{"label":"Selected","value":"CHILD_SELECTED"}},"model":["p/old","p/new"],"maxOutputTokens":{"min":1,"max":4000}}},
            "knowledge":{"directory":skills}
        }
    }), Arc::new(Flow)).unwrap()
}
#[async_trait]
impl Protocol for ConfiguredTargetScript {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        let payload = request["payload"].clone();
        self.payloads.lock().unwrap().push(payload.clone());
        let messages = payload["messages"].as_array().unwrap();
        let all_text = messages
            .iter()
            .map(|message| message["content"].as_str().unwrap_or(""))
            .collect::<String>();
        let event = if all_text.contains("following internal question") {
            self.asks.fetch_add(1, Ordering::SeqCst);
            json!({"type":"result","text":"child summary","stop":"stop"})
        } else if all_text.contains("CHILD_SELECTED") {
            self.child_calls.fetch_add(1, Ordering::SeqCst);
            end()
        } else {
            match self.parent_calls.fetch_add(1, Ordering::SeqCst) {
                0 => calls(vec![("conversation_create", create("configured-child"))]),
                1 => {
                    let child = messages
                        .iter()
                        .filter(|message| message["role"] == "tool")
                        .filter_map(|message| message["content"].as_str())
                        .filter_map(|content| serde_json::from_str::<Value>(content).ok())
                        .find_map(|receipt| receipt["conversationId"].as_str().map(str::to_owned))
                        .expect("create receipt has child id");
                    calls(vec![(
                        "conversation_message",
                        json!({"mode":"ask","conversationId":child,"content":"summarize selected context"}),
                    )])
                }
                2 => calls(vec![("conversation_observe", json!({"wait":true}))]),
                _ => text(),
            }
        };
        Ok(Box::pin(stream::iter(vec![Ok(event)])))
    }
}
#[tokio::test]
async fn delegated_target_configuration_freezes_model_skill_for_child_and_ask() {
    let dir = Temp::new();
    let skills = dir.0.join("skills");
    std::fs::create_dir_all(skills.join("guide")).unwrap();
    std::fs::write(skills.join("guide/SKILL.md"), "PRIVATE_SKILL").unwrap();
    let script = Arc::new(ConfiguredTargetScript {
        parent_calls: AtomicUsize::new(0),
        child_calls: AtomicUsize::new(0),
        asks: AtomicUsize::new(0),
        payloads: Mutex::new(vec![]),
    });
    let channel = configured_target_channel(&skills);
    let mut options = ServerOptions::new(
        dir.0.clone(),
        vec![channel.clone()],
        vec![
            json!({"id":"p","type":"chat-completions","baseUrl":"https://invalid.test/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"old","wireModelId":"old-wire","contextTokens":32768,"maxOutputTokens":1024},{"id":"new","wireModelId":"new-wire","contextTokens":32768,"maxOutputTokens":4096}]}),
        ],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "e".repeat(64),
        )]),
        Arc::new(Auth),
        Arc::new(Auth),
    );
    options.protocol = script.clone();
    let core = AgentServer::create(options).await.unwrap();
    let session_id = uuid::Uuid::new_v4().to_string();
    let session = core
        .create_session("configured", &session_id, owner(), None)
        .await
        .unwrap();
    let metadata = session.configuration().await.unwrap();
    session.configure(json!({"conversations":{"delegate:worker":{"instructions":"selected","model":"p/new","maxOutputTokens":2048}},"knowledge":["guide"]}), metadata["branchId"].as_str().map(str::to_owned)).await.unwrap();
    let branch = session.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    let submission = session
        .submit(
            "configured-run",
            json!("task"),
            InputOptions {
                branch_id: branch,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(done(&submission).await["status"], "completed");
    assert_eq!(script.asks.load(Ordering::SeqCst), 1);
    let payloads = script.payloads.lock().unwrap().clone();
    let asked = payloads
        .iter()
        .find(|payload| {
            payload["messages"]
                .to_string()
                .contains("following internal question")
        })
        .unwrap();
    assert_eq!(asked["model"], "new-wire");
    assert_eq!(asked["maxOutputTokens"], 2048);
    assert!(asked["messages"].to_string().contains("PRIVATE_SKILL"));
    let child = payloads
        .iter()
        .find(|payload| payload["messages"].to_string().contains("CHILD_SELECTED"))
        .unwrap();
    assert_eq!(child["model"], "new-wire");
    assert_eq!(child["maxOutputTokens"], 2048);
    assert!(child["messages"].to_string().contains("PRIVATE_SKILL"));
    let activity = session.activity(None).await.unwrap();
    assert_eq!(activity["conversations"].as_array().unwrap().len(), 2);
    assert!(
        activity["conversations"]
            .as_array()
            .unwrap()
            .iter()
            .all(|conversation| conversation.get("role").is_none())
    );
    let child_id = activity["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|conversation| !conversation["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap();
    let child_activity = session.activity(Some(child_id)).await.unwrap();
    assert_eq!(child_activity["conversations"].as_array().unwrap().len(), 1);
    let calls = script.payloads.lock().unwrap().len();
    core.close().await.unwrap();
    let reopened = {
        let mut options = ServerOptions::new(
            dir.0.clone(),
            vec![configured_target_channel(&skills)],
            vec![
                json!({"id":"p","type":"chat-completions","baseUrl":"https://invalid.test/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"old","wireModelId":"old-wire","contextTokens":32768,"maxOutputTokens":1024},{"id":"new","wireModelId":"new-wire","contextTokens":32768,"maxOutputTokens":4096}]}),
            ],
            std::collections::HashMap::from([(
                configured_target_channel(&skills).config["name"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
                "e".repeat(64),
            )]),
            Arc::new(Auth),
            Arc::new(Auth),
        );
        options.protocol = script.clone();
        AgentServer::create(options).await.unwrap()
    };
    let cold = reopened
        .open_session("configured", &session_id, owner())
        .await
        .unwrap();
    assert_eq!(
        cold.configuration().await.unwrap()["values"]["conversations"]["delegate:worker"]["model"],
        "p/new"
    );
    assert_eq!(
        cold.find_input("configured-run").await.unwrap().unwrap()["status"],
        "completed"
    );
    assert_eq!(script.payloads.lock().unwrap().len(), calls);
    reopened.close().await.unwrap();
}
fn records(dir: &Temp) -> BTreeMap<String, Value> {
    let session_root = if dir.0.join("test/sessions").is_dir() {
        dir.0.join("test/sessions")
    } else {
        std::fs::read_dir(&dir.0)
            .unwrap()
            .map(|entry| entry.unwrap().path().join("sessions"))
            .find(|path| path.is_dir())
            .unwrap()
    };
    let file = std::fs::read_dir(session_root)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path()
        .join("main.jsonl");
    std::fs::read_to_string(file)
        .unwrap()
        .lines()
        .flat_map(|line| {
            serde_json::from_str::<Value>(line).unwrap()["changes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| (c["id"].as_str().unwrap().into(), c["value"].clone()))
                .collect::<Vec<_>>()
        })
        .collect()
}

#[path = "../examples/delegation_contract.rs"]
mod contract;
#[tokio::test]
async fn parallel_children_and_tool_free_ask_match_both_channel_kinds() {
    for kind in ["interactive", "workflow"] {
        let result = contract::run(kind).await.unwrap();
        assert_eq!(result["status"], "completed");
        assert_eq!(result["children"], 2);
        assert_eq!(result["childModelCalls"], 2);
        assert_eq!(result["askCalls"], 1);
        assert_eq!(result["askAnswer"], "child summary");
        assert_eq!(result["createVisibleAtLimit"], false);
        assert_eq!(result["parallel"], true);
        assert!(
            result["observeStatuses"]
                .as_array()
                .unwrap()
                .contains(&json!("completed"))
        );
    }
}

#[tokio::test]
async fn idle_observe_holds_no_model_or_tool_permit_and_child_can_ask_and_send_to_parent() {
    let dir = Temp::new();
    let parent = Arc::new(AtomicUsize::new(0));
    let children = Arc::new(AtomicUsize::new(0));
    let asks = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(vec![]));
    let protocol = script({
        let parent = parent.clone();
        let children = children.clone();
        let asks = asks.clone();
        let seen = seen.clone();
        move |r| {
            let parent = parent.clone();
            let children = children.clone();
            let asks = asks.clone();
            let seen = seen.clone();
            Box::pin(async move {
                if r["payload"]["messages"]
                    .to_string()
                    .contains("following internal question")
                {
                    asks.fetch_add(1, Ordering::SeqCst);
                    assert!(
                        r["payload"]["tools"]
                            .as_array()
                            .is_none_or(|t| t.is_empty())
                    );
                    return Ok(metered(
                        json!({"type":"result","text":"parent snapshot","stop":"stop"}),
                        3,
                    ));
                }
                if is_child(&r) {
                    let identity = r["payload"]["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find_map(|m| {
                            m["content"].as_str().and_then(|s| {
                                s.strip_prefix("Conversation coordination identity: ")
                            })
                        })
                        .unwrap();
                    let identity: Value =
                        serde_json::from_str(identity.split(". Internal").next().unwrap()).unwrap();
                    return Ok(metered(
                        match children.fetch_add(1, Ordering::SeqCst) {
                            0 => calls(vec![(
                                "conversation_message",
                                json!({"mode":"ask","conversationId":identity["parentConversationId"],"content":"What should I do?"}),
                            )]),
                            1 => calls(vec![(
                                "conversation_message",
                                json!({"mode":"send","conversationId":identity["parentConversationId"],"content":"child update"}),
                            )]),
                            _ => end(),
                        },
                        20,
                    ));
                }
                seen.lock().unwrap().push(r.clone());
                Ok(metered(
                    match parent.fetch_add(1, Ordering::SeqCst) {
                        0 => calls(vec![("conversation_create", create("a"))]),
                        1 => calls(vec![("conversation_observe", json!({"wait":true}))]),
                        _ => text(),
                    },
                    10,
                ))
            })
        }
    });
    let server = server(&dir, channel("interactive", 1, 2), protocol.clone(), 1).await;
    let (session, sub) = submit(&server).await;
    assert_eq!(done(&sub).await["status"], "completed");
    assert_eq!(asks.load(Ordering::SeqCst), 1);
    let public = session.messages(HistoryOptions::default()).await.unwrap();
    assert!(public["items"].as_array().unwrap().iter().any(|m| {
        m["content"].as_str().unwrap_or("").contains("child update")
            && m["senderConversationId"].is_string()
    }));
    assert!(!public.to_string().contains("CHILD"));
    for request in seen.lock().unwrap().iter() {
        assert!(
            request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .all(|m| m["senderConversationId"].is_null())
        );
    }
    let usage = session.usage(Default::default()).await.unwrap();
    let input_options = UsageOptions {
        request_id: Some("run".into()),
        ..Default::default()
    };
    let input_usage = session.usage(input_options.clone()).await.unwrap();
    assert_eq!(usage["totals"], input_usage["totals"]);
    assert_eq!(
        usage["totals"]["attempts"],
        parent.load(Ordering::SeqCst) + 4
    );
    assert_eq!(
        usage["totals"]["tokens"]["total"],
        parent.load(Ordering::SeqCst) * 11 + 67
    );
    assert_eq!(usage["byPurpose"][1]["purpose"], "ask");
    assert_eq!(usage["byPurpose"][1]["usage"]["tokens"]["total"], 4);
    let all = records(&dir);
    let (child_ref, _) = all
        .iter()
        .find(|(key, c)| key.starts_with("conversation:") && !c["parent"].is_null())
        .unwrap();
    for reference in [child_ref.as_str(), "conversation:main"] {
        assert_eq!(
            session
                .usage(UsageOptions {
                    investigation_ref: Some(reference.into()),
                    ..input_options.clone()
                })
                .await
                .unwrap_err()
                .code,
            "usage-scope-not-found"
        );
    }
    let points = session.safe_points(Default::default()).await.unwrap();
    let start = points["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["kind"] == "interactive-start")
        .unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let rewind = session
        .rewind(RewindOptions {
            operation_id: "before-child".into(),
            point_id: start,
            expected_head: serde_json::from_value(session.view().await.unwrap()["branch"].clone())
                .unwrap(),
        })
        .await
        .unwrap();
    assert_eq!(
        session.usage(Default::default()).await.unwrap()["totals"],
        usage["totals"]
    );
    assert_eq!(
        session.usage(input_options.clone()).await.unwrap()["totals"],
        input_usage["totals"]
    );
    let next = session
        .submit(
            "second",
            json!("second"),
            InputOptions {
                branch_id: rewind["branch"]["branchId"].as_str().map(String::from),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(done(&next).await["status"], "completed");
    let next_usage = session
        .usage(UsageOptions {
            request_id: Some("second".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(next_usage["totals"]["attempts"], 1);
    assert_eq!(next_usage["totals"]["tokens"]["total"], 11);
    assert_eq!(
        session.usage(input_options.clone()).await.unwrap()["totals"],
        input_usage["totals"]
    );
    let final_usage = session.usage(Default::default()).await.unwrap();
    assert_eq!(
        final_usage["totals"]["attempts"],
        usage["totals"]["attempts"].as_u64().unwrap() + 1
    );
    let id = session.session_id();
    server.close().await.unwrap();
    let cold = self::server(&dir, channel("interactive", 1, 2), protocol, 1).await;
    let reopened = cold.open_session("test", &id, owner()).await.unwrap();
    assert_eq!(
        reopened.usage(Default::default()).await.unwrap(),
        final_usage
    );
    assert_eq!(
        reopened.usage(input_options).await.unwrap()["totals"],
        input_usage["totals"]
    );
    cold.close().await.unwrap();
}

#[tokio::test]
async fn forged_create_at_generation_limit_is_paired_and_does_not_stop_parent() {
    let dir = Temp::new();
    let parent = Arc::new(AtomicUsize::new(0));
    let child = Arc::new(AtomicUsize::new(0));
    let protocol = script(move |r| {
        let p = parent.clone();
        let c = child.clone();
        Box::pin(async move {
            if is_child(&r) {
                return Ok(if c.fetch_add(1, Ordering::SeqCst) == 0 {
                    assert!(
                        !r["payload"]["tools"]
                            .to_string()
                            .contains("conversation_create")
                    );
                    calls(vec![("conversation_create", create("forged"))])
                } else {
                    assert!(receipts(&r).iter().any(|r| {
                        r["error"]["code"] == "delegation-generation-limit"
                            && r["error"]["details"]["constraint"] == "generation"
                            && r["error"]["details"]["limit"] == 1
                            && r["error"]["details"]["actual"] == 2
                            && r["error"]["details"]["conversationId"].is_string()
                    }));
                    end()
                });
            }
            Ok(match p.fetch_add(1, Ordering::SeqCst) {
                0 => calls(vec![("conversation_create", create("a"))]),
                1 => calls(vec![("conversation_observe", json!({"wait":true}))]),
                _ => text(),
            })
        })
    });
    let server = server(&dir, channel("interactive", 1, 2), protocol, 2).await;
    let (_, sub) = submit(&server).await;
    assert_eq!(done(&sub).await["status"], "completed");
    assert_eq!(
        records(&dir)
            .iter()
            .filter(|(k, v)| k.starts_with("conversation:") && !v["parent"].is_null())
            .count(),
        1
    );
    server.close().await.unwrap();
}

#[tokio::test]
async fn interactive_configuration_filters_system_tools_by_frozen_generation() {
    let dir = Temp::new();
    let configured_seen = Arc::new(AtomicBool::new(false));
    let configured_check = configured_seen.clone();
    let restored_seen = Arc::new(AtomicBool::new(false));
    let restored_check = restored_seen.clone();
    let protocol = script(move |request| {
        let configured_seen = configured_check.clone();
        let restored_seen = restored_check.clone();
        Box::pin(async move {
            let tools = request["payload"]["tools"].to_string();
            let messages = request["payload"]["messages"].as_array().unwrap();
            let latest_user = messages
                .iter()
                .rev()
                .find(|message| message["role"] == "user")
                .map(|message| message["content"].as_str().unwrap_or(""))
                .unwrap_or("");
            if latest_user.contains("restore-task") {
                assert!(tools.contains("conversation_create"), "tools: {tools}");
                restored_seen.store(true, Ordering::SeqCst);
                Ok(text())
            } else if latest_user.contains("configured-limit") {
                assert!(!tools.contains("conversation_create"), "tools: {tools}");
                if !configured_seen.swap(true, Ordering::SeqCst) {
                    Ok(calls(vec![("conversation_create", create("forged"))]))
                } else {
                    Ok(end())
                }
            } else {
                Ok(end())
            }
        })
    });
    let mut channel = channel("interactive", 1, 2);
    channel.config["configuration"] = json!({
        "delegation":{"maxGeneration":{"min":0,"max":1}}
    });
    let server = server(&dir, channel, protocol, 1).await;
    let session = server
        .create_session("test", &uuid::Uuid::new_v4().to_string(), owner(), None)
        .await
        .unwrap();
    let branch = session.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    session
        .configure(json!({"delegation":{"maxGeneration":0}}), branch.clone())
        .await
        .unwrap();
    assert_eq!(
        session.configuration().await.unwrap()["values"]["delegation"]["maxGeneration"],
        0
    );
    let first = session
        .submit(
            "configured-limit",
            json!("configured-limit"),
            InputOptions {
                branch_id: branch,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        records(&dir)
            .iter()
            .find(|(key, _)| key.as_str() == "input:configured-limit")
            .unwrap()
            .1["configuration"]["delegation"]["maxGeneration"],
        0
    );
    assert_eq!(done(&first).await["status"], "failed");

    let branch = session.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    session.configure(json!({}), branch.clone()).await.unwrap();
    let second = session
        .submit(
            "restored-limit",
            json!("restore-task"),
            InputOptions {
                branch_id: branch,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(done(&second).await["status"], "completed");
    assert!(restored_seen.load(Ordering::SeqCst));
    assert_eq!(
        records(&dir)
            .iter()
            .filter(|(key, _)| {
                key.starts_with("conversation:") && key.as_str() != "conversation:main"
            })
            .count(),
        0
    );
    server.close().await.unwrap();
}

#[tokio::test]
async fn child_cancel_cleans_only_its_subtree_and_capacity_and_key_are_atomic() {
    let dir = Temp::new();
    let parent = Arc::new(AtomicUsize::new(0));
    let children = Arc::new(AtomicUsize::new(0));
    let protocol = script({
        let children = children.clone();
        move |r| {
            let p = parent.clone();
            let children = children.clone();
            Box::pin(async move {
                if is_child(&r) {
                    children.fetch_add(1, Ordering::SeqCst);
                    std::future::pending::<()>().await;
                    unreachable!()
                }
                let receipts = receipts(&r);
                Ok(match p.fetch_add(1, Ordering::SeqCst) {
                    0 => calls(vec![
                        ("conversation_create", create("a")),
                        ("conversation_create", create("a")),
                        (
                            "conversation_create",
                            json!({"key":"invalid-target","target":"missing","material":"task"}),
                        ),
                        ("conversation_create", create("b")),
                    ]),
                    1 => {
                        assert_eq!(receipts[0]["conversationId"], receipts[1]["conversationId"]);
                        assert_eq!(receipts[2], json!("Tool error: invalid-tool-arguments."));
                        assert_eq!(receipts[3]["error"]["code"], "delegation-capacity");
                        assert_eq!(receipts[3]["error"]["details"]["constraint"], "capacity");
                        assert_eq!(receipts[3]["error"]["details"]["limit"], 1);
                        assert_eq!(receipts[3]["error"]["details"]["actual"], 1);
                        assert!(receipts[3]["error"]["details"]["conversationId"].is_string());
                        calls(vec![(
                            "conversation_cancel",
                            json!({"conversationId":receipts[0]["conversationId"]}),
                        )])
                    }
                    2 => {
                        assert_eq!(receipts.last().unwrap()["status"], "cancelled");
                        text()
                    }
                    _ => panic!("unexpected parent request"),
                })
            })
        }
    });
    let server = server(&dir, channel("interactive", 1, 1), protocol, 2).await;
    let (_, sub) = submit(&server).await;
    assert_eq!(done(&sub).await["status"], "completed");
    assert!(children.load(Ordering::SeqCst) <= 1);
    let all = records(&dir);
    let children = all
        .iter()
        .filter(|(k, v)| k.starts_with("conversation:") && !v["parent"].is_null())
        .collect::<Vec<_>>();
    assert_eq!(children.len(), 1);
    assert_eq!(children[0].1["turn"]["terminal"]["status"], "cancelled");
    server.close().await.unwrap();
}

#[tokio::test]
async fn idle_resume_reuses_original_create_and_observe_without_sampling_parent() {
    let dir = Temp::new();
    let parent = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let observed = Arc::new(Notify::new());
    let protocol = script({
        let parent = parent.clone();
        let entered = entered.clone();
        let release = release.clone();
        let observed = observed.clone();
        move |r| {
            let parent = parent.clone();
            let entered = entered.clone();
            let release = release.clone();
            let observed = observed.clone();
            Box::pin(async move {
                if is_child(&r) {
                    entered.notify_one();
                    release.notified().await;
                    return Ok(end());
                }
                Ok(match parent.fetch_add(1, Ordering::SeqCst) {
                    0 => calls(vec![("conversation_create", create("a"))]),
                    1 => {
                        observed.notify_one();
                        calls(vec![("conversation_observe", json!({"wait":true}))])
                    }
                    _ => text(),
                })
            })
        }
    });
    let first = server(&dir, channel("interactive", 1, 2), protocol.clone(), 2).await;
    let (session, _) = submit(&first).await;
    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(3), observed.notified())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(70)).await;
    assert_eq!(parent.load(Ordering::SeqCst), 2);
    let before = records(&dir);
    let create_ref = before
        .iter()
        .find(|(k, c)| k.starts_with("call:") && c["name"] == "conversation_create")
        .unwrap()
        .0
        .clone();
    first.close().await.unwrap();
    let second = server(&dir, channel("interactive", 1, 2), protocol, 2).await;
    let reopened = second
        .open_session("test", &session.session_id(), owner())
        .await
        .unwrap();
    reopened.resume().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), entered.notified())
        .await
        .unwrap();
    assert_eq!(parent.load(Ordering::SeqCst), 2);
    release.notify_one();
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        reopened
            .submit(
                "run",
                json!("task"),
                InputOptions {
                    branch_id: reopened.view().await.unwrap()["branch"]["branchId"]
                        .as_str()
                        .map(str::to_owned),
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .wait(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result["status"], "completed");
    let after = records(&dir);
    assert_eq!(after[&create_ref], before[&create_ref]);
    assert_eq!(
        after
            .iter()
            .filter(|(k, c)| k.starts_with("conversation:") && !c["parent"].is_null())
            .count(),
        1
    );
    assert_eq!(
        after
            .iter()
            .filter(|(k, c)| k.starts_with("call:") && c["name"] == "conversation_observe")
            .count(),
        1
    );
    second.close().await.unwrap();
}

#[tokio::test]
async fn send_during_sampling_is_consumed_once_before_child_can_finish() {
    let dir = Temp::new();
    let p = Arc::new(AtomicUsize::new(0));
    let c = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let protocol = script({
        let c = c.clone();
        move |r| {
            let p = p.clone();
            let c = c.clone();
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                if is_child(&r) {
                    if c.fetch_add(1, Ordering::SeqCst) == 0 {
                        entered.notify_one();
                        release.notified().await;
                    } else {
                        assert_eq!(
                            r["payload"]["messages"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .filter(|m| m["content"]
                                    .as_str()
                                    .unwrap_or("")
                                    .contains("REVISED TASK"))
                                .count(),
                            1
                        );
                        assert!(
                            receipts(&r)
                                .iter()
                                .any(|r| r.to_string().contains("pending-parent-message"))
                        );
                    }
                    return Ok(end());
                }
                let receipts = receipts(&r);
                Ok(match p.fetch_add(1, Ordering::SeqCst) {
                    0 => calls(vec![("conversation_create", create("a"))]),
                    1 => {
                        entered.notified().await;
                        calls(vec![(
                            "conversation_message",
                            json!({"mode":"send","conversationId":receipts[0]["conversationId"],"content":"REVISED TASK"}),
                        )])
                    }
                    2 => {
                        assert_eq!(receipts.last().unwrap()["accepted"], true);
                        release.notify_one();
                        calls(vec![("conversation_observe", json!({"wait":true}))])
                    }
                    _ => text(),
                })
            })
        }
    });
    let server = server(&dir, channel("interactive", 1, 2), protocol, 2).await;
    let (session, sub) = submit(&server).await;
    assert_eq!(done(&sub).await["status"], "completed");
    assert_eq!(c.load(Ordering::SeqCst), 2);
    let all = records(&dir);
    let inbox = all
        .iter()
        .filter(|(k, _)| k.starts_with("coordination:"))
        .collect::<Vec<_>>();
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].1["status"], "consumed");
    assert!(
        !session
            .messages(HistoryOptions::default())
            .await
            .unwrap()
            .to_string()
            .contains("REVISED TASK")
    );
    server.close().await.unwrap();
}

#[tokio::test]
async fn one_failed_child_does_not_cancel_parent_or_sibling() {
    let dir = Temp::new();
    let p = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(Notify::new());
    let protocol = script(move |r| {
        let p = p.clone();
        let release = release.clone();
        Box::pin(async move {
            if is_child(&r) {
                if r["payload"]["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|m| m["content"] == "a")
                {
                    return Err(Error::model("child-failed", false));
                }
                release.notified().await;
                return Ok(end());
            }
            let receipts = receipts(&r);
            Ok(match p.fetch_add(1, Ordering::SeqCst) {
                0 => calls(vec![
                    ("conversation_create", create("a")),
                    ("conversation_create", create("b")),
                ]),
                1 => calls(vec![("conversation_observe", json!({"wait":true}))]),
                2 => {
                    let items = receipts.last().unwrap()["items"].as_array().unwrap();
                    assert!(items.iter().any(|item| item["status"] == "failed"));
                    let remaining = items
                        .iter()
                        .filter(|item| item["status"] == "working")
                        .map(|item| item["conversationId"].clone())
                        .collect::<Vec<_>>();
                    release.notify_one();
                    calls(vec![(
                        "conversation_observe",
                        json!({"wait":true,"conversationIds":remaining}),
                    )])
                }
                _ => text(),
            })
        })
    });
    let server = server(&dir, channel("interactive", 1, 2), protocol, 3).await;
    let (_, sub) = submit(&server).await;
    assert_eq!(done(&sub).await["status"], "completed");
    let all = records(&dir);
    assert!(all.iter().any(|(k, c)| k.starts_with("conversation:")
        && c["material"] == "a"
        && c["turn"]["terminal"]["status"] == "failed"));
    assert!(all.iter().any(|(k, c)| k.starts_with("conversation:")
        && c["material"] == "b"
        && c["turn"]["terminal"]["status"] == "completed"));
    server.close().await.unwrap();
}

struct Secret;
#[async_trait]
impl ToolHandler for Secret {
    async fn execute(&self, _: Value, _: ToolContext) -> Result<Value> {
        Ok(json!({"data":"classified evidence","isError":false}))
    }
}
#[tokio::test]
async fn tool_free_narrow_child_can_ask_using_parent_prior_ask_source() {
    let dir = Temp::new();
    let p = Arc::new(AtomicUsize::new(0));
    let wide = Arc::new(AtomicUsize::new(0));
    let narrow = Arc::new(AtomicUsize::new(0));
    let asks = Arc::new(AtomicUsize::new(0));
    let ask_ready = Arc::new(Notify::new());
    let protocol = script({
        let asks = asks.clone();
        let ask_ready = ask_ready.clone();
        move |r| {
            let p = p.clone();
            let wide = wide.clone();
            let narrow = narrow.clone();
            let asks = asks.clone();
            let ask_ready = ask_ready.clone();
            Box::pin(async move {
                let all = r["payload"]["messages"].to_string();
                if all.contains("following internal question") {
                    asks.fetch_add(1, Ordering::SeqCst);
                    return Ok(json!({"type":"result","text":"classified answer","stop":"stop"}));
                }
                if all.contains("CHILD_WIDE") {
                    return Ok(if wide.fetch_add(1, Ordering::SeqCst) == 0 {
                        calls(vec![("secret", json!({}))])
                    } else {
                        end()
                    });
                }
                if all.contains("CHILD_NARROW") {
                    if narrow.load(Ordering::SeqCst) == 0 {
                        ask_ready.notified().await;
                    }
                    assert!(!r["payload"]["tools"].to_string().contains("secret"));
                    let identity = r["payload"]["messages"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find_map(|m| {
                            m["content"].as_str().and_then(|s| {
                                s.strip_prefix("Conversation coordination identity: ")
                            })
                        })
                        .unwrap();
                    let identity: Value =
                        serde_json::from_str(identity.split(". Internal").next().unwrap()).unwrap();
                    return Ok(match narrow.fetch_add(1, Ordering::SeqCst) {
                        0 => calls(vec![(
                            "conversation_message",
                            json!({"mode":"send","conversationId":identity["parentConversationId"],"content":"SAFE CHILD UPDATE"}),
                        )]),
                        1 => calls(vec![(
                            "conversation_message",
                            json!({"mode":"ask","conversationId":identity["parentConversationId"],"content":"Repeat your classified answer"}),
                        )]),
                        _ => end(),
                    });
                }
                let receipts = receipts(&r);
                Ok(match p.fetch_add(1, Ordering::SeqCst) {
                    0 => calls(vec![(
                        "conversation_create",
                        json!({"key":"wide","target":"wide","material":"wide"}),
                    )]),
                    1 => calls(vec![("conversation_observe", json!({"wait":true}))]),
                    2 => calls(vec![(
                        "conversation_create",
                        json!({"key":"narrow","target":"narrow","material":"narrow"}),
                    )]),
                    3 => calls(vec![(
                        "conversation_message",
                        json!({"mode":"ask","conversationId":receipts[0]["conversationId"],"content":"Summarize"}),
                    )]),
                    4 => {
                        ask_ready.notify_one();
                        let narrow = receipts
                            .iter()
                            .filter(|r| r["conversationId"].is_string() && r["generation"] == 1)
                            .last()
                            .unwrap();
                        calls(vec![(
                            "conversation_observe",
                            json!({"wait":true,"conversationIds":[narrow["conversationId"]]}),
                        )])
                    }
                    _ => text(),
                })
            })
        }
    });
    let mut wide_role = role();
    wide_role["instructions"] = json!("CHILD_WIDE");
    wide_role["tools"] = json!(["secret"]);
    let mut narrow_role = role();
    narrow_role["instructions"] = json!("CHILD_NARROW");
    narrow_role["tools"] = json!([]);
    let mut main = role();
    main.as_object_mut().unwrap().remove("end");
    main["tools"] = json!(["secret"]);
    let channel=define_interactive_channel(json!({"name":"test","version":"1","tools":["secret"],"conversation":main,"delegation":{"targets":{"wide":wide_role,"narrow":narrow_role},"maxGeneration":1,"maxChildren":2}}),Arc::new(Flow)).unwrap();
    let mut options = ServerOptions::new(
        dir.0.clone(),
        vec![channel.clone()],
        vec![
            json!({"id":"e","type":"chat-completions","baseUrl":"https://invalid.test/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"m","contextTokens":32768,"maxOutputTokens":1024}]}),
        ],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        Arc::new(Auth),
        Arc::new(Auth),
    );
    options.protocol = protocol;
    options.registered_tools=vec![Tool::new(json!({"name":"secret","description":"secret data","parameters":{"type":"object","properties":{}},"replay":"safe","sources":["private"]}),Arc::new(Secret)).unwrap()];
    let server = AgentServer::create(options).await.unwrap();
    let (session, sub) = submit(&server).await;
    assert_eq!(done(&sub).await["status"], "completed");
    assert_eq!(asks.load(Ordering::SeqCst), 2);
    let usage = session
        .usage(UsageOptions {
            request_id: Some("run".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(usage.to_string().contains("ask"));
    server.close().await.unwrap();
}

#[tokio::test]
async fn recovery_preserves_send_acceptance_and_frozen_ask_without_recreating_tools() {
    let dir = Temp::new();
    let p = Arc::new(AtomicUsize::new(0));
    let c = Arc::new(AtomicUsize::new(0));
    let child_entered = Arc::new(Notify::new());
    let child_release = Arc::new(Notify::new());
    let sent = Arc::new(Notify::new());
    let ask_entered = Arc::new(Notify::new());
    let ask_release = Arc::new(Notify::new());
    let ask_payloads = Arc::new(Mutex::new(Vec::new()));
    let protocol = script({
        let child_entered = child_entered.clone();
        let child_release = child_release.clone();
        let sent = sent.clone();
        let ask_entered = ask_entered.clone();
        let ask_release = ask_release.clone();
        let ask_payloads = ask_payloads.clone();
        move |r| {
            let p = p.clone();
            let c = c.clone();
            let child_entered = child_entered.clone();
            let child_release = child_release.clone();
            let sent = sent.clone();
            let ask_entered = ask_entered.clone();
            let ask_release = ask_release.clone();
            let ask_payloads = ask_payloads.clone();
            Box::pin(async move {
                if r["payload"]["messages"]
                    .to_string()
                    .contains("following internal question")
                {
                    ask_payloads.lock().unwrap().push(r["payload"].clone());
                    ask_entered.notify_one();
                    ask_release.notified().await;
                    return Ok(json!({"type":"result","text":"frozen answer","stop":"stop"}));
                }
                if is_child(&r) {
                    if c.fetch_add(1, Ordering::SeqCst) < 2 {
                        child_entered.notify_one();
                        child_release.notified().await;
                    } else {
                        assert_eq!(
                            r["payload"]["messages"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .filter(|m| m["content"]
                                    .as_str()
                                    .unwrap_or("")
                                    .contains("RESTART MESSAGE"))
                                .count(),
                            1
                        );
                    }
                    return Ok(end());
                }
                let receipts = receipts(&r);
                Ok(match p.fetch_add(1, Ordering::SeqCst) {
                    0 => calls(vec![("conversation_create", create("a"))]),
                    1 => {
                        child_entered.notified().await;
                        calls(vec![(
                            "conversation_message",
                            json!({"mode":"send","conversationId":receipts[0]["conversationId"],"content":"RESTART MESSAGE"}),
                        )])
                    }
                    2 => {
                        sent.notify_one();
                        calls(vec![("conversation_observe", json!({"wait":true}))])
                    }
                    3 => calls(vec![(
                        "conversation_message",
                        json!({"mode":"ask","conversationId":receipts[0]["conversationId"],"content":"Summarize"}),
                    )]),
                    _ => {
                        assert_eq!(receipts.last().unwrap()["answer"], "frozen answer");
                        text()
                    }
                })
            })
        }
    });
    let first = server(&dir, channel("interactive", 1, 2), protocol.clone(), 2).await;
    let (session, _) = submit(&first).await;
    tokio::time::timeout(Duration::from_secs(3), sent.notified())
        .await
        .unwrap();
    first.close().await.unwrap();
    let before = records(&dir);
    assert_eq!(
        before
            .iter()
            .filter(|(k, m)| k.starts_with("coordination:") && m["status"] == "accepted")
            .count(),
        1
    );
    let second = server(&dir, channel("interactive", 1, 2), protocol.clone(), 2).await;
    let resumed = second
        .open_session("test", &session.session_id(), owner())
        .await
        .unwrap();
    resumed.resume().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), child_entered.notified())
        .await
        .unwrap();
    child_release.notify_one();
    tokio::time::timeout(Duration::from_secs(3), ask_entered.notified())
        .await
        .unwrap();
    second.close().await.unwrap();
    let middle = records(&dir);
    let saved = middle
        .iter()
        .find(|(k, r)| k.starts_with("request:") && r["purpose"] == "ask")
        .unwrap();
    let saved_key = saved.0.clone();
    let saved_payload = saved.1["payload"].clone();
    let saved_source = saved.1["sourceCommit"].clone();
    let third = server(&dir, channel("interactive", 1, 2), protocol, 2).await;
    let resumed = third
        .open_session("test", &session.session_id(), owner())
        .await
        .unwrap();
    resumed.resume().await.unwrap();
    tokio::time::timeout(Duration::from_secs(3), ask_entered.notified())
        .await
        .unwrap();
    ask_release.notify_one();
    let sub = resumed
        .submit(
            "run",
            json!("task"),
            InputOptions {
                branch_id: resumed.view().await.unwrap()["branch"]["branchId"]
                    .as_str()
                    .map(str::to_owned),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(done(&sub).await["status"], "completed");
    let after = records(&dir);
    assert_eq!(after[&saved_key]["payload"], saved_payload);
    assert_eq!(after[&saved_key]["sourceCommit"], saved_source);
    assert_eq!(
        after
            .iter()
            .filter(|(k, m)| k.starts_with("coordination:") && m["status"] == "consumed")
            .count(),
        1
    );
    assert_eq!(
        after
            .iter()
            .filter(|(k, c)| k.starts_with("call:") && c["name"] == "conversation_create")
            .count(),
        1
    );
    assert_eq!(
        after
            .iter()
            .filter(|(k, c)| k.starts_with("call:")
                && c["name"] == "conversation_message"
                && c["prepared"]["mode"] == "send")
            .count(),
        1
    );
    let payloads = ask_payloads.lock().unwrap();
    assert_eq!(payloads.len(), 2);
    assert_eq!(payloads[0], payloads[1]);
    drop(payloads);
    let usage = resumed
        .usage(UsageOptions {
            request_id: Some("run".into()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(usage.to_string().contains("ask"));
    third.close().await.unwrap();
}

#[tokio::test]
async fn parent_cannot_control_grandchild_directly_but_cancel_cleans_entire_subtree() {
    let dir = Temp::new();
    let p = Arc::new(AtomicUsize::new(0));
    let child = Arc::new(AtomicUsize::new(0));
    let grandchild = Arc::new(Mutex::new(Value::Null));
    let entered = Arc::new(Notify::new());
    let protocol = script(move |r| {
        let p = p.clone();
        let child = child.clone();
        let grandchild = grandchild.clone();
        let entered = entered.clone();
        Box::pin(async move {
            if is_child(&r) {
                let identity = r["payload"]["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find_map(|m| {
                        m["content"]
                            .as_str()
                            .and_then(|s| s.strip_prefix("Conversation coordination identity: "))
                    })
                    .unwrap();
                let identity: Value =
                    serde_json::from_str(identity.split(". Internal").next().unwrap()).unwrap();
                if identity["generation"] == 2 {
                    *grandchild.lock().unwrap() = identity["conversationId"].clone();
                    entered.notify_one();
                    std::future::pending::<()>().await;
                    unreachable!()
                }
                return Ok(if child.fetch_add(1, Ordering::SeqCst) == 0 {
                    calls(vec![("conversation_create", create("grandchild"))])
                } else {
                    calls(vec![("conversation_observe", json!({"wait":true}))])
                });
            }
            let receipts = receipts(&r);
            Ok(match p.fetch_add(1, Ordering::SeqCst) {
                0 => calls(vec![("conversation_create", create("child"))]),
                1 => {
                    entered.notified().await;
                    calls(vec![(
                        "conversation_cancel",
                        json!({"conversationId":grandchild.lock().unwrap().clone()}),
                    )])
                }
                2 => {
                    assert!(
                        receipts
                            .last()
                            .unwrap()
                            .to_string()
                            .contains("conversation-forbidden")
                    );
                    calls(vec![(
                        "conversation_cancel",
                        json!({"conversationId":receipts[0]["conversationId"]}),
                    )])
                }
                _ => text(),
            })
        })
    });
    let initial_server = server(&dir, channel("interactive", 2, 3), protocol.clone(), 3).await;
    let (session, sub) = submit(&initial_server).await;
    assert_eq!(done(&sub).await["status"], "completed");
    let all = records(&dir);
    let children = all
        .iter()
        .filter(|(k, c)| k.starts_with("conversation:") && !c["parent"].is_null())
        .collect::<Vec<_>>();
    assert_eq!(children.len(), 2);
    assert!(
        children
            .iter()
            .all(|(_, c)| c["turn"]["terminal"]["status"] == "cancelled")
    );
    let stopped_turns = children
        .iter()
        .map(|(_, child)| child["turn"]["id"].as_str().unwrap())
        .collect::<HashSet<_>>();
    assert!(
        all.iter()
            .filter(|(key, request)| {
                key.starts_with("request:")
                    && stopped_turns.contains(request["owner"]["turnId"].as_str().unwrap_or(""))
            })
            .all(|(_, request)| !request["result"].is_null() || !request["stop"].is_null())
    );
    initial_server.close().await.unwrap();
    let recovered_server = server(&dir, channel("interactive", 2, 3), protocol, 3).await;
    let recovered = recovered_server
        .open_session("test", &session.session_id(), owner())
        .await
        .unwrap();
    recovered.resume().await.unwrap();
    let recovered_records = records(&dir);
    assert!(
        recovered_records
            .iter()
            .filter(|(key, request)| {
                key.starts_with("request:")
                    && stopped_turns.contains(request["owner"]["turnId"].as_str().unwrap_or(""))
            })
            .all(|(_, request)| !request["result"].is_null() || !request["stop"].is_null())
    );
    recovered_server.close().await.unwrap();
}

#[tokio::test]
async fn send_provenance_requires_current_read_authorization_for_narrow_receiver() {
    let dir = Temp::new();
    let p = Arc::new(AtomicUsize::new(0));
    let w = Arc::new(AtomicUsize::new(0));
    let n = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Notify::new());
    let protocol = script(move |r| {
        let p = p.clone();
        let w = w.clone();
        let n = n.clone();
        let gate = gate.clone();
        Box::pin(async move {
            let all = r["payload"]["messages"].to_string();
            if all.contains("CHILD_WIDE") || all.contains("CHILD_NARROW") {
                let identity = r["payload"]["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find_map(|m| {
                        m["content"]
                            .as_str()
                            .and_then(|s| s.strip_prefix("Conversation coordination identity: "))
                    })
                    .unwrap();
                let identity: Value =
                    serde_json::from_str(identity.split(". Internal").next().unwrap()).unwrap();
                if all.contains("CHILD_WIDE") {
                    return Ok(match w.fetch_add(1, Ordering::SeqCst) {
                        0 => calls(vec![("secret", json!({}))]),
                        1 => calls(vec![(
                            "conversation_message",
                            json!({"mode":"send","conversationId":identity["parentConversationId"],"content":"SECRET FROM WIDE"}),
                        )]),
                        _ => end(),
                    });
                }
                return Ok(if n.fetch_add(1, Ordering::SeqCst) == 0 {
                    gate.notified().await;
                    calls(vec![(
                        "conversation_message",
                        json!({"mode":"ask","conversationId":identity["parentConversationId"],"content":"Repeat the secret message"}),
                    )])
                } else {
                    end()
                });
            }
            let receipts = receipts(&r);
            Ok(match p.fetch_add(1, Ordering::SeqCst) {
                0 => calls(vec![(
                    "conversation_create",
                    json!({"key":"wide","target":"wide","material":"wide"}),
                )]),
                1 => calls(vec![(
                    "conversation_create",
                    json!({"key":"narrow","target":"narrow","material":"narrow"}),
                )]),
                2 => calls(vec![("conversation_observe", json!({"wait":true}))]),
                3 => {
                    assert!(all.contains("SECRET FROM WIDE"));
                    let narrow = receipts
                        .iter()
                        .find(|r| {
                            r["generation"] == 1
                                && r["conversationId"] != receipts[0]["conversationId"]
                        })
                        .unwrap();
                    calls(vec![
                        (
                            "conversation_create",
                            json!({"key":"after-private","target":"narrow","material":"late"}),
                        ),
                        (
                            "conversation_message",
                            json!({"mode":"send","conversationId":narrow["conversationId"],"content":"SECRET FROM WIDE"}),
                        ),
                    ])
                }
                4 => {
                    assert!(
                        receipts
                            .iter()
                            .filter(|receipt| receipt
                                .to_string()
                                .contains("conversation-forbidden"))
                            .count()
                            >= 2
                    );
                    gate.notify_one();
                    let narrow = receipts
                        .iter()
                        .filter(|r| r["conversationId"].is_string() && r["generation"] == 1)
                        .last()
                        .unwrap();
                    calls(vec![(
                        "conversation_observe",
                        json!({"wait":true,"conversationIds":[narrow["conversationId"]]}),
                    )])
                }
                _ => text(),
            })
        })
    });
    let mut wide = role();
    wide["instructions"] = json!("CHILD_WIDE");
    wide["tools"] = json!(["secret"]);
    let mut narrow = role();
    narrow["instructions"] = json!("CHILD_NARROW");
    narrow["model"] = json!("e/narrow");
    narrow["tools"] = json!([]);
    let mut main = role();
    main.as_object_mut().unwrap().remove("end");
    main["tools"] = json!(["secret"]);
    let channel=define_interactive_channel(json!({"name":"test","version":"1","tools":["secret"],"conversation":main,"delegation":{"targets":{"wide":wide,"narrow":narrow},"maxGeneration":1,"maxChildren":2}}),Arc::new(Flow)).unwrap();
    let mut opts = ServerOptions::new(
        dir.0.clone(),
        vec![channel.clone()],
        vec![
            json!({"id":"e","type":"chat-completions","baseUrl":"https://invalid.test/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"m","contextTokens":32768,"maxOutputTokens":1024},{"id":"narrow","contextTokens":32768,"maxOutputTokens":1024}]}),
        ],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        Arc::new(NarrowModelPrivateRead),
        Arc::new(NarrowModelPrivateRead),
    );
    opts.protocol = protocol;
    opts.registered_tools=vec![Tool::new(json!({"name":"secret","description":"secret data","parameters":{"type":"object","properties":{}},"replay":"safe","sources":["private"]}),Arc::new(Secret)).unwrap()];
    let server = AgentServer::create(opts).await.unwrap();
    let (_, sub) = submit(&server).await;
    assert_eq!(done(&sub).await["status"], "completed");
    let all = records(&dir);
    let inbox = all
        .iter()
        .filter(|(key, _)| key.starts_with("coordination:"))
        .collect::<Vec<_>>();
    assert_eq!(inbox.len(), 1);
    assert_eq!(inbox[0].1["status"], "consumed");
    assert!(!inbox[0].1["sourceCallRefs"].as_array().unwrap().is_empty());
    let narrow_child = all
        .iter()
        .find(|(key, c)| {
            key.starts_with("conversation:") && c["configurationKey"] == "delegation:narrow"
        })
        .unwrap();
    assert!(narrow_child.1["materialSources"].is_array());
    for reference in narrow_child.1["materialSources"].as_array().unwrap() {
        assert!(all.contains_key(&format!("call:{}", reference.as_str().unwrap())));
    }
    server.close().await.unwrap();
}

#[tokio::test]
async fn interactive_child_tool_facts_and_values_are_readable() {
    let dir = Temp::new();
    let parent_calls = Arc::new(AtomicUsize::new(0));
    let protocol = script({
        let parent_calls = parent_calls.clone();
        move |request| {
            let parent_calls = parent_calls.clone();
            Box::pin(async move {
                if is_child(&request) {
                    return Ok(end());
                }
                Ok(match parent_calls.fetch_add(1, Ordering::SeqCst) {
                    0 => calls(vec![("conversation_create", create("read-child"))]),
                    1 => calls(vec![("conversation_observe", json!({"wait":true}))]),
                    _ => text(),
                })
            })
        }
    });
    let server = server(&dir, channel("interactive", 1, 2), protocol, 2).await;
    let (session, submission) = submit(&server).await;
    assert_eq!(done(&submission).await["status"], "completed");
    let activity = session.activity(None).await.unwrap();
    let child_id = activity["conversations"]
        .as_array()
        .unwrap()
        .iter()
        .find(|conversation| !conversation["parentConversationId"].is_null())
        .unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    let facts = session
        .tool_facts("", ToolFactsOptions::new("run").conversation(&child_id))
        .await
        .unwrap();
    let end_fact = facts["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|fact| fact["name"] == "end")
        .unwrap();
    assert_eq!(end_fact["conversationId"], child_id);
    let arguments = session
        .read_conversation_tool_value(
            &child_id,
            "run",
            end_fact["callRef"].as_str().unwrap(),
            ToolValueField::Arguments,
            0,
            1024,
            facts["untilCommit"].as_u64(),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(arguments["text"].as_str().unwrap()).unwrap(),
        json!({"answer":"done"})
    );
    server.close().await.unwrap();
}

#[tokio::test]
async fn heterogeneous_child_uses_target_tools_and_parent_material_source() {
    let dir = Temp::new();
    let parent = Arc::new(AtomicUsize::new(0));
    let protocol = script(move |request| {
        let parent = parent.clone();
        Box::pin(async move {
            if is_child(&request) {
                let tools = request["payload"]["tools"].to_string();
                assert!(tools.contains("lookup") && tools.contains("end"));
                let called = request["payload"]["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|message| message["role"] == "tool");
                return Ok(if called {
                    end()
                } else {
                    calls(vec![("lookup", json!({}))])
                });
            }
            Ok(match parent.fetch_add(1, Ordering::SeqCst) {
                0 => calls(vec![("secret", json!({}))]),
                1 => calls(vec![("conversation_create", create("a"))]),
                2 => calls(vec![("conversation_observe", json!({"wait":true}))]),
                _ => text(),
            })
        })
    });
    let mut worker = role();
    worker["tools"] = json!(["lookup"]);
    let mut main = role();
    main.as_object_mut().unwrap().remove("end");
    main["tools"] = json!(["secret"]);
    let definition = define_interactive_channel(
        json!({"name":"test","version":"1","tools":["secret","lookup"],"conversation":main,"delegation":{"targets":{"worker":worker},"maxGeneration":1,"maxChildren":2},"limits":{"timeoutMs":60000,"maxModelCalls":20,"maxToolCalls":32}}),
        Arc::new(Flow),
    )
    .unwrap();
    let mut options = ServerOptions::new(
        dir.0.clone(),
        vec![definition.clone()],
        vec![
            json!({"id":"e","type":"chat-completions","baseUrl":"https://invalid.test/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"m","contextTokens":32768,"maxOutputTokens":1024}]}),
        ],
        std::collections::HashMap::from([(
            definition.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        Arc::new(Auth),
        Arc::new(Auth),
    );
    options.protocol = protocol;
    options.registered_tools = vec![
        Tool::new(
            json!({"name":"secret","description":"secret data","parameters":{"type":"object","properties":{}},"replay":"safe","sources":["private"]}),
            Arc::new(Secret),
        )
        .unwrap(),
        Tool::new(
            json!({"name":"lookup","description":"independent child tool","parameters":{"type":"object","properties":{}}}),
            Arc::new(Secret),
        )
        .unwrap(),
    ];
    let server = AgentServer::create(options).await.unwrap();
    let (_, submission) = submit(&server).await;
    assert_eq!(done(&submission).await["status"], "completed");
    let all = records(&dir);
    let child = all
        .iter()
        .find(|(key, c)| key.starts_with("conversation:") && !c["parent"].is_null())
        .unwrap();
    let sources = child.1["materialSources"].as_array().unwrap();
    assert_eq!(sources.len(), 1, "child={:#?}", child.1);
    let source = &all[&format!("call:{}", sources[0].as_str().unwrap())];
    assert_eq!(source["name"], "secret");
    server.close().await.unwrap();
}

#[tokio::test]
async fn private_parent_history_does_not_block_child_send_end_or_parent_observe() {
    let dir = Temp::new();
    let parent = Arc::new(AtomicUsize::new(0));
    let child_steps = Arc::new(AtomicUsize::new(0));
    let child_ready = Arc::new(Notify::new());
    let protocol = script({
        let child_ready = child_ready.clone();
        let child_steps = child_steps.clone();
        move |request| {
            let parent = parent.clone();
            let child_ready = child_ready.clone();
            let child_steps = child_steps.clone();
            Box::pin(async move {
                if is_child(&request) {
                    return Ok(if child_steps.fetch_add(1, Ordering::SeqCst) == 0 {
                        child_ready.notified().await;
                        let identity = request["payload"]["messages"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .find_map(|message| {
                                message["content"].as_str().and_then(|content| {
                                    content.strip_prefix("Conversation coordination identity: ")
                                })
                            })
                            .unwrap();
                        let identity: Value =
                            serde_json::from_str(identity.split(". Internal").next().unwrap())
                                .unwrap();
                        calls(vec![(
                            "conversation_message",
                            json!({"mode":"send","conversationId":identity["parentConversationId"],"content":"SAFE UPDATE"}),
                        )])
                    } else {
                        end()
                    });
                }
                Ok(match parent.fetch_add(1, Ordering::SeqCst) {
                    0 => calls(vec![("conversation_create", create("a"))]),
                    1 => calls(vec![("secret", json!({}))]),
                    2 => {
                        child_ready.notify_one();
                        calls(vec![("conversation_observe", json!({"wait":true}))])
                    }
                    3 => calls(vec![("conversation_observe", json!({"wait":true}))]),
                    _ => text(),
                })
            })
        }
    });
    let mut worker = role();
    worker["instructions"] = json!("CHILD");
    worker["model"] = json!("e/child");
    let mut main = role();
    main.as_object_mut().unwrap().remove("end");
    main["tools"] = json!(["secret"]);
    let definition = define_interactive_channel(
        json!({"name":"test","version":"1","tools":["secret"],"conversation":main,"delegation":{"targets":{"worker":worker},"maxGeneration":1,"maxChildren":2},"limits":{"timeoutMs":60000,"maxModelCalls":20,"maxToolCalls":32}}),
        Arc::new(Flow),
    )
    .unwrap();
    let mut options = ServerOptions::new(
        dir.0.clone(),
        vec![definition.clone()],
        vec![
            json!({"id":"e","type":"chat-completions","baseUrl":"https://invalid.test/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"m","contextTokens":32768,"maxOutputTokens":1024},{"id":"child","contextTokens":32768,"maxOutputTokens":1024}]}),
        ],
        std::collections::HashMap::from([(
            definition.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        Arc::new(ParentModelPrivateRead),
        Arc::new(ParentModelPrivateRead),
    );
    options.protocol = protocol;
    options.registered_tools = vec![
        Tool::new(
            json!({"name":"secret","description":"secret data","parameters":{"type":"object","properties":{}},"replay":"safe","sources":["private"]}),
            Arc::new(Secret),
        )
        .unwrap(),
    ];
    let server = AgentServer::create(options).await.unwrap();
    let (_, submission) = submit(&server).await;
    let result = done(&submission).await;
    let all = records(&dir);
    assert_eq!(
        result["status"],
        "completed",
        "calls={:?}",
        all.iter()
            .filter(|(key, _)| key.starts_with("call:"))
            .map(|(_, call)| (
                &call["name"],
                &call["outcome"],
                &call["reason"],
                &call["conversationKey"]
            ))
            .collect::<Vec<_>>()
    );
    assert!(
        all.iter().any(|(key, call)| {
            key.starts_with("call:")
                && call["name"] == "conversation_message"
                && call["prepared"]["mode"] == "send"
                && call["outcome"] == "completed"
        }),
        "calls={:#?}",
        all.iter()
            .filter(|(key, _)| key.starts_with("call:"))
            .collect::<Vec<_>>()
    );
    assert!(all.iter().any(|(key, conversation)| {
        key.starts_with("conversation:")
            && !conversation["parent"].is_null()
            && conversation["turn"]["terminal"]["status"] == "completed"
    }));
    server.close().await.unwrap();
}

#[tokio::test]
async fn empty_target_catalog_keeps_a_valid_schema_and_rejects_forged_creation() {
    let dir = Temp::new();
    let steps = Arc::new(AtomicUsize::new(0));
    let protocol = script(move |request| {
        let steps = steps.clone();
        Box::pin(async move {
            match steps.fetch_add(1, Ordering::SeqCst) {
                0 => {
                    let spec = request["payload"]["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|tool| tool["name"] == "conversation_create")
                        .unwrap();
                    assert_eq!(
                        spec["parameters"]["properties"]["target"],
                        json!({"type":"string","not":{}})
                    );
                    jsonschema::validator_for(&spec["parameters"]).unwrap();
                    Ok(calls(vec![("conversation_observe", json!({"wait":true}))]))
                }
                1 => {
                    assert_eq!(receipts(&request).last().unwrap()["reason"], "completed");
                    Ok(calls(vec![("conversation_create", create("none"))]))
                }
                _ => {
                    assert!(
                        receipts(&request)
                            .last()
                            .unwrap()
                            .to_string()
                            .contains("invalid-tool-arguments")
                    );
                    Ok(text())
                }
            }
        })
    });
    let mut definition = channel("interactive", 1, 2);
    definition.config["delegation"]["targets"] = json!({});
    let server = server(&dir, definition, protocol, 1).await;
    let (_, sub) = submit(&server).await;
    assert_eq!(done(&sub).await["status"], "completed");
    server.close().await.unwrap();
}

#[tokio::test]
async fn child_end_uses_parent_turn_deadline_instead_of_tool_timeout() {
    let dir = Temp::new();
    let parent = Arc::new(AtomicUsize::new(0));
    let protocol = script(move |request| {
        let parent = parent.clone();
        Box::pin(async move {
            if is_child(&request) {
                return Ok(end());
            }
            Ok(match parent.fetch_add(1, Ordering::SeqCst) {
                0 => calls(vec![("conversation_create", create("a"))]),
                1 => calls(vec![("conversation_observe", json!({"wait":true}))]),
                _ => text(),
            })
        })
    });
    let mut definition = channel("interactive", 1, 2);
    definition.config["limits"]["toolTimeoutMs"] = json!(1);
    let mut options = ServerOptions::new(
        dir.0.clone(),
        vec![definition.clone()],
        vec![
            json!({"id":"e","type":"chat-completions","baseUrl":"https://invalid.test/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"m","contextTokens":32768,"maxOutputTokens":1024}]}),
        ],
        std::collections::HashMap::from([(
            definition.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        Arc::new(SlowEndAuth),
        Arc::new(SlowEndAuth),
    );
    options.protocol = protocol;
    let server = AgentServer::create(options).await.unwrap();
    let (_, submission) = submit(&server).await;
    assert_eq!(done(&submission).await["status"], "completed");
    assert!(records(&dir).iter().any(|(key, call)| {
        key.starts_with("call:") && call["name"] == "end" && call["outcome"] == "completed"
    }));
    server.close().await.unwrap();
}

#[tokio::test]
async fn workflow_usage_counts_the_supervised_tree_but_rejects_child_scope_aliases() {
    struct Probe(Arc<Mutex<String>>);
    #[async_trait]
    impl Handler for Probe {
        async fn advance(&self, _: Value, ctx: WorkflowContext) -> Result<()> {
            let result = ctx.investigate("parent", "main", "task", None).await?;
            if result["status"] == "completed" {
                *self.0.lock().unwrap() = result["ref"].as_str().unwrap().into();
                ctx.finish("done").await?;
            }
            Ok(())
        }
    }
    let dir = Temp::new();
    let parent = Arc::new(AtomicUsize::new(0));
    let reference = Arc::new(Mutex::new(String::new()));
    let protocol = script(move |r| {
        let parent = parent.clone();
        Box::pin(async move {
            if r["payload"]["messages"]
                .to_string()
                .contains("following internal question")
            {
                return Ok(metered(text(), 3));
            }
            if is_child(&r) {
                return Ok(metered(end(), 20));
            }
            let saved = receipts(&r);
            Ok(metered(
                match parent.fetch_add(1, Ordering::SeqCst) {
                    0 => calls(vec![("conversation_create", create("a"))]),
                    1 => calls(vec![("conversation_observe", json!({"wait":true}))]),
                    2 => calls(vec![(
                        "conversation_message",
                        json!({"mode":"ask","conversationId":saved[0]["conversationId"],"content":"question"}),
                    )]),
                    _ => end(),
                },
                10,
            ))
        })
    });
    let mut child = role();
    child["instructions"] = json!("CHILD");
    let cfg = json!({"name":"test","version":"1","configurations":{"main":role()},"delegation":{"targets":{"worker":child},"maxGeneration":1,"maxChildren":1}});
    let channel = define_workflow_channel(cfg, Arc::new(Probe(reference.clone()))).unwrap();
    let server = server(&dir, channel, protocol, 2).await;
    let (session, sub) = submit(&server).await;
    assert_eq!(done(&sub).await["status"], "completed");
    let all = session.usage(Default::default()).await.unwrap();
    assert_eq!(all["totals"]["attempts"], 6);
    assert_eq!(all["totals"]["tokens"]["total"], 69);
    assert_eq!(all["byPurpose"][1]["purpose"], "ask");
    assert_eq!(all["byPurpose"][1]["usage"]["tokens"]["total"], 4);
    let options = UsageOptions {
        request_id: Some("run".into()),
        investigation_ref: Some(reference.lock().unwrap().clone()),
    };
    let tree = session.usage(options.clone()).await.unwrap();
    assert_eq!(tree["totals"], all["totals"]);
    assert_eq!(tree["byPurpose"], all["byPurpose"]);
    let saved = records(&dir);
    let (key, child) = saved
        .iter()
        .find(|(key, c)| key.starts_with("conversation:") && !c["parent"].is_null())
        .unwrap();
    for alias in [
        key.to_string(),
        child["id"].as_str().unwrap().into(),
        format!("conversation:{}", child["id"].as_str().unwrap()),
    ] {
        assert_eq!(
            session
                .usage(UsageOptions {
                    investigation_ref: Some(alias),
                    ..options.clone()
                })
                .await
                .unwrap_err()
                .code,
            "usage-scope-not-found"
        );
    }
    let id = session.session_id();
    server.close().await.unwrap();
    let cold = AgentServer::create(ServerOptions::new(
        dir.0.clone(),
        vec![],
        vec![],
        std::collections::HashMap::new(),
        Arc::new(Auth),
        Arc::new(Auth),
    ))
    .await
    .unwrap();
    let reopened = cold.open_session("test", &id, owner()).await.unwrap();
    assert_eq!(reopened.usage(Default::default()).await.unwrap(), all);
    assert_eq!(reopened.usage(options).await.unwrap(), tree);
    cold.close().await.unwrap();
}
