//! Public SDK delegation contract runner; no journal or private runtime access.
use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Handler, ModelStream, Protocol,
    Result, ServerOptions, WorkflowContext, define_interactive_channel, define_workflow_channel,
};
use std::{
    io::Read,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Barrier;

struct Script {
    kind: String,
    parent: AtomicUsize,
    model_calls: AtomicUsize,
    wire_models: Mutex<std::collections::BTreeSet<String>>,
    children: AtomicUsize,
    asks: AtomicUsize,
    gate: Barrier,
    receipts: Mutex<Vec<Value>>,
    statuses: Mutex<Vec<Value>>,
    answer: Mutex<String>,
    at_limit: AtomicBool,
    authorized_models: Mutex<Vec<String>>,
    root_ref: Mutex<Option<String>>,
}
fn calls(items: Vec<(&str, Value)>) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":items.into_iter().enumerate().map(|(i,(name,args))|json!({"id":format!("p{i}"),"name":name,"arguments":args.to_string()})).collect::<Vec<_>>()})
}
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        self.model_calls.fetch_add(1, Ordering::SeqCst);
        self.wire_models
            .lock()
            .unwrap()
            .insert(request["payload"]["model"].as_str().unwrap().into());
        assert_eq!(request["provider"]["id"], "model");
        assert_eq!(request["payload"]["model"], "same-wire");
        let messages = request["payload"]["messages"].as_array().unwrap();
        let ask = messages.iter().any(|m| {
            m["content"]
                .as_str()
                .unwrap_or("")
                .contains("following internal question")
        });
        let child = messages
            .iter()
            .any(|m| m["content"].as_str().unwrap_or("").contains("CHILD"));
        let event = if ask {
            assert!(
                request["payload"]["tools"]
                    .as_array()
                    .is_none_or(|t| t.is_empty())
            );
            self.asks.fetch_add(1, Ordering::SeqCst);
            json!({"type":"result","text":"child summary","stop":"stop"})
        } else if child {
            self.children.fetch_add(1, Ordering::SeqCst);
            let visible = request["payload"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|t| t["name"] == "conversation_create");
            self.at_limit.fetch_or(visible, Ordering::SeqCst);
            self.gate.wait().await;
            calls(vec![("end", json!({"answer":"child result"}))])
        } else {
            let receipts = messages
                .iter()
                .filter(|m| m["role"] == "tool")
                .filter_map(|m| serde_json::from_str::<Value>(m["content"].as_str()?).ok())
                .collect::<Vec<_>>();
            match self.parent.fetch_add(1, Ordering::SeqCst) {
                0 => calls(vec![
                    (
                        "conversation_create",
                        json!({"key":"a","target":"worker","material":"A"}),
                    ),
                    (
                        "conversation_create",
                        json!({"key":"b","target":"worker","material":"B"}),
                    ),
                ]),
                1 => {
                    *self.receipts.lock().unwrap() = receipts.clone();
                    calls(vec![("conversation_observe", json!({"wait":true}))])
                }
                _ => {
                    let last = receipts.last().unwrap();
                    if let Some(items) = last["items"].as_array() {
                        let mut statuses = self.statuses.lock().unwrap();
                        for item in items {
                            if let Some(old) = statuses
                                .iter_mut()
                                .find(|old| old["conversationId"] == item["conversationId"])
                            {
                                *old = item.clone();
                            } else {
                                statuses.push(item.clone());
                            }
                        }
                        let remaining = statuses
                            .iter()
                            .filter(|item| item["status"] == "working")
                            .map(|item| item["conversationId"].clone())
                            .collect::<Vec<_>>();
                        if !remaining.is_empty() {
                            calls(vec![(
                                "conversation_observe",
                                json!({"conversationIds":remaining,"wait":true}),
                            )])
                        } else {
                            calls(vec![(
                                "conversation_message",
                                json!({"mode":"ask","conversationId":self.receipts.lock().unwrap()[0]["conversationId"],"content":"Summarize"}),
                            )])
                        }
                    } else {
                        *self.answer.lock().unwrap() = last["answer"].as_str().unwrap().into();
                        if self.kind == "interactive" {
                            json!({"type":"result","text":"done","stop":"stop"})
                        } else {
                            calls(vec![("end", json!({"answer":"done"}))])
                        }
                    }
                }
            }
        };
        Ok(Box::pin(stream::iter(vec![
            Ok(
                json!({"type":"usage","usage":{"input":7,"output":3,"cacheRead":2},"finalFields":["input","output","cacheRead"]}),
            ),
            Ok(event),
        ])))
    }
}
#[async_trait]
impl Authorizer for Script {
    async fn authorize(&self, access: Value) -> Authorization {
        if let Some(model) = access["model"].as_str() {
            self.authorized_models.lock().unwrap().push(model.into());
        }
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for Script {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("fixture".into())
    }
}
#[async_trait]
impl Handler for Script {
    async fn advance(&self, _: Value, ctx: WorkflowContext) -> Result<()> {
        let answer = ctx.investigate("main", "main", "PARENT", None).await?;
        if answer["status"] == "completed" {
            *self.root_ref.lock().unwrap() = answer["ref"].as_str().map(String::from);
            ctx.finish("done").await?;
        }
        Ok(())
    }
}
struct NoExecution;
#[async_trait]
impl Protocol for NoExecution {
    async fn stream(&self, _: Value) -> Result<ModelStream> {
        panic!("usage must not sample")
    }
}
#[async_trait]
impl CredentialResolver for NoExecution {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        panic!("usage must not resolve credentials")
    }
}
pub async fn run(kind: &str) -> Result<Value> {
    let script = Arc::new(Script {
        kind: kind.into(),
        parent: AtomicUsize::new(0),
        model_calls: AtomicUsize::new(0),
        wire_models: Mutex::new(Default::default()),
        children: AtomicUsize::new(0),
        asks: AtomicUsize::new(0),
        gate: Barrier::new(2),
        receipts: Mutex::new(vec![]),
        statuses: Mutex::new(vec![]),
        answer: Mutex::new(String::new()),
        at_limit: AtomicBool::new(false),
        authorized_models: Mutex::new(vec![]),
        root_ref: Mutex::new(None),
    });
    let end = json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false});
    let role = json!({"model":"model/parent","instructions":"PARENT","sampling":{"maxOutputTokens":256},"end":end});
    let mut child = role.clone();
    child["instructions"] = json!("CHILD");
    child["model"] = json!("model/worker");
    let mut config = json!({"name":"delegation","version":"1","delegation":{"targets":{"worker":child},"maxGeneration":1,"maxChildren":2}});
    let channel = if kind == "interactive" {
        let mut main = role;
        main.as_object_mut().unwrap().remove("end");
        config["conversation"] = main;
        define_interactive_channel(config, script.clone())?
    } else {
        config["roles"] = json!({"main":role});
        define_workflow_channel(config, script.clone())?
    };
    let dir = std::env::temp_dir().join(format!(
        "solaris-delegation-contract-{}",
        uuid::Uuid::new_v4()
    ));
    let mut opts = ServerOptions::new(
        dir.clone(),
        vec![channel],
        vec![
            json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"parent","wireModelId":"same-wire","contextTokens":32768,"maxOutputTokens":1024},{"id":"worker","wireModelId":"same-wire","contextTokens":32768,"maxOutputTokens":1024}]}),
        ],
        "a".repeat(64),
        script.clone(),
        script.clone(),
    );
    opts.protocol = script.clone();
    opts.max_concurrent_requests = 3;
    let server = AgentServer::create(opts).await?;
    let session_id = uuid::Uuid::new_v4().to_string();
    let owner = json!({"namespace":"contract","id":"owner","scope":"team"});
    let session = server
        .create_session("delegation", &session_id, owner.clone())
        .await?;
    let view = session.view().await?;
    let receipt = session
        .submit(
            "run",
            json!("task"),
            solaris_agent::InputOptions {
                branch_id: view["branch"]["branchId"].as_str().map(str::to_owned),
                ..Default::default()
            },
        )
        .await?;
    let result = tokio::time::timeout(Duration::from_secs(10), receipt.wait())
        .await
        .expect("delegation timed out")?;
    let log = dir
        .join("delegation/sessions")
        .join(&session_id)
        .join("main.jsonl");
    let before = std::fs::read(&log).unwrap();
    let usage = session.usage(Default::default()).await?;
    let input_usage = session
        .usage(solaris_agent::UsageOptions {
            request_id: Some("run".into()),
            ..Default::default()
        })
        .await?;
    let comparable = |a: &Value, b: &Value| {
        a["totals"] == b["totals"]
            && a["byModel"] == b["byModel"]
            && a["byPurpose"] == b["byPurpose"]
            && a["snapshot"] == b["snapshot"]
    };
    let root_options =
        script
            .root_ref
            .lock()
            .unwrap()
            .clone()
            .map(|reference| solaris_agent::UsageOptions {
                request_id: Some("run".into()),
                investigation_ref: Some(reference),
            });
    let tree_usage = if let Some(options) = root_options.clone() {
        Some(session.usage(options).await?)
    } else {
        None
    };
    let models: Vec<_> = usage["byModel"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["model"].clone())
        .collect();
    let worker = usage["byModel"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["model"] == "model/worker")
        .unwrap();
    let ask = usage["byPurpose"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["purpose"] == "ask")
        .unwrap();
    let calls = script.model_calls.load(Ordering::SeqCst);
    let totals = &usage["totals"];
    server.close().await?;
    let mut cold_options = ServerOptions::new(
        dir.clone(),
        vec![],
        vec![],
        "a".repeat(64),
        script.clone(),
        Arc::new(NoExecution),
    );
    cold_options.protocol = Arc::new(NoExecution);
    let cold = AgentServer::create(cold_options).await?;
    let reopened = cold.open_session("delegation", &session_id, owner).await?;
    let mut cold_stable = reopened.usage(Default::default()).await? == usage
        && reopened
            .usage(solaris_agent::UsageOptions {
                request_id: Some("run".into()),
                ..Default::default()
            })
            .await?
            == input_usage;
    if let Some(options) = root_options {
        cold_stable &= Some(reopened.usage(options).await?) == tree_usage;
    }
    cold.close().await?;
    let usage_contract = json!({
        "attemptsMatchCalls":totals["attempts"]==calls,
        "totalMatchesCalls":totals["tokens"]["total"]==calls*10,
        "inputMatchesSession":comparable(&usage,&input_usage),
        "models":models,"workerAttempts":worker["usage"]["attempts"],
        "askAttempts":ask["usage"]["attempts"],"askTokens":ask["usage"]["tokens"]["total"],
        "cacheHitRate":totals["cache"]["hitRate"],"cacheAttemptCoverage":totals["cache"]["attemptCoverage"],"cacheInputCoverage":totals["cache"]["inputCoverage"],
        "investigationMatchesInput":tree_usage.as_ref().map(|tree|comparable(tree,&input_usage)),
        "coldStable":cold_stable,"readOnly":std::fs::read(log).unwrap()==before,
        "wireModels":script.wire_models.lock().unwrap().iter().cloned().collect::<Vec<_>>()
    });
    assert_eq!(
        usage_contract,
        json!({"attemptsMatchCalls":true,"totalMatchesCalls":true,"inputMatchesSession":true,"models":["model/parent","model/worker"],"workerAttempts":3,"askAttempts":1,"askTokens":10,"cacheHitRate":2.0/7.0,"cacheAttemptCoverage":1.0,"cacheInputCoverage":1.0,"investigationMatchesInput":if kind=="workflow" {Some(true)} else {None},"coldStable":true,"readOnly":true,"wireModels":["same-wire"]})
    );
    let _ = std::fs::remove_dir_all(dir);
    Ok(
        json!({"status":result["status"],"children":script.receipts.lock().unwrap().len(),"childModelCalls":script.children.load(Ordering::SeqCst),"askCalls":script.asks.load(Ordering::SeqCst),"observeStatuses":script.statuses.lock().unwrap().iter().map(|item|item["status"].clone()).collect::<Vec<_>>(),"askAnswer":script.answer.lock().unwrap().clone(),"createVisibleAtLimit":script.at_limit.load(Ordering::SeqCst),"parallel":script.children.load(Ordering::SeqCst)==2,"usage":usage_contract}),
    )
}
#[allow(dead_code)]
#[tokio::main]
async fn main() -> Result<()> {
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input).unwrap();
    let value: Value = serde_json::from_str(&input).unwrap();
    println!(
        "{}",
        run(value["kind"].as_str().unwrap_or("workflow")).await?
    );
    Ok(())
}
