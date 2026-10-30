use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Handler, ModelStream, Protocol,
    Result, ServerOptions, define_interactive_channel,
};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::{Notify, watch};
use uuid::Uuid;

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("solaris-conversation-wait-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct App;
#[async_trait]
impl Handler for App {}
#[async_trait]
impl Authorizer for App {
    async fn authorize(&self, _: Value) -> Authorization {
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for App {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("key".into())
    }
}

fn calls(items: Vec<(&str, Value)>) -> Value {
    json!({"type":"result","text":"","stop":"tools","toolCalls":items.iter().enumerate().map(|(i,(name,args))|json!({"id":format!("p{i}"),"name":name,"arguments":args.to_string()})).collect::<Vec<_>>()})
}
fn end() -> Value {
    calls(vec![("end", json!({"answer":"done"}))])
}
fn is_child(request: &Value) -> bool {
    request["payload"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .any(|message| {
            message["content"]
                .as_str()
                .unwrap_or("")
                .contains("WAIT_WORKER")
        })
}
fn tool_receipt(request: &Value, provider_id: &str) -> Option<Value> {
    request["payload"]["messages"]
        .as_array()?
        .iter()
        .rev()
        .filter(|message| message["role"] == "tool" && message["callId"] == provider_id)
        .find_map(|message| serde_json::from_str(message["content"].as_str()?).ok())
}

fn tool_message_contains(request: &Value, provider_id: &str, text: &str) -> bool {
    request["payload"]["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|message| {
            message["role"] == "tool"
                && message["callId"] == provider_id
                && message["content"]
                    .as_str()
                    .is_some_and(|content| content.contains(text))
        })
}

struct CycleProtocol {
    root_calls: AtomicUsize,
    waits: watch::Sender<Option<(Value, Value)>>,
    root_id: watch::Sender<Option<String>>,
    release_b: Notify,
    b_wait_issued: AtomicBool,
    saw_deadlock: AtomicBool,
    deadlock_details: AtomicBool,
    self_snapshot_denied: AtomicBool,
    self_wait_deadlock: AtomicBool,
}
#[async_trait]
impl Protocol for CycleProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        let result = if is_child(&request) {
            let mut waits = self.waits.subscribe();
            while waits.borrow().is_none() {
                waits.changed().await.unwrap();
            }
            let (wait_a, wait_b) = waits.borrow().clone().unwrap();
            let worker_a = request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|message| {
                    message["content"]
                        .as_str()
                        .unwrap_or("")
                        .contains("WORKER=A")
                });
            if worker_a {
                if tool_receipt(&request, "p0").is_some() {
                    end()
                } else {
                    calls(vec![("conversation_observe", wait_b)])
                }
            } else if tool_receipt(&request, "p0")
                .is_some_and(|receipt| receipt["error"]["code"] == "wait-deadlock")
            {
                self.saw_deadlock.store(true, Ordering::SeqCst);
                self.deadlock_details
                    .store(receipt_details(&request), Ordering::SeqCst);
                end()
            } else if !self.b_wait_issued.swap(true, Ordering::SeqCst) {
                self.release_b.notified().await;
                calls(vec![("conversation_observe", wait_a)])
            } else {
                end()
            }
        } else {
            match self.root_calls.fetch_add(1, Ordering::SeqCst) {
                0 => {
                    let mut root_id = self.root_id.subscribe();
                    while root_id.borrow().is_none() {
                        root_id.changed().await.unwrap();
                    }
                    calls(vec![(
                        "conversation_observe",
                        json!({"conversationIds":[root_id.borrow().clone().unwrap()],"wait":false}),
                    )])
                }
                1 => {
                    assert!(tool_message_contains(
                        &request,
                        "p0",
                        "conversation-forbidden"
                    ));
                    self.self_snapshot_denied.store(true, Ordering::SeqCst);
                    calls(vec![(
                        "conversation_observe",
                        json!({"conversationIds":[self.root_id.borrow().clone().unwrap()],"wait":true}),
                    )])
                }
                2 => {
                    let error = tool_receipt(&request, "p0").unwrap_or_else(|| {
                        panic!("missing receipt: {}", request["payload"]["messages"])
                    });
                    assert_eq!(error["error"]["code"], "wait-deadlock");
                    assert_eq!(error["error"]["details"]["constraint"], "wait-cycle");
                    self.self_wait_deadlock.store(true, Ordering::SeqCst);
                    calls(vec![
                        (
                            "conversation_create",
                            json!({"key":"worker-a","target":"worker","material":"WORKER=A"}),
                        ),
                        (
                            "conversation_create",
                            json!({"key":"worker-b","target":"worker","material":"WORKER=B"}),
                        ),
                    ])
                }
                3 => {
                    let receipt_a = tool_receipt(&request, "p0").unwrap();
                    let wait_a = receipt_a["wait"].clone();
                    let wait_b = tool_receipt(&request, "p1").unwrap()["wait"].clone();
                    assert_eq!(wait_a["wait"], true, "receipt_a={receipt_a}");
                    assert_eq!(wait_b["wait"], true);
                    assert_ne!(wait_a["conversationIds"][0], wait_b["conversationIds"][0]);
                    self.waits
                        .send_replace(Some((wait_a.clone(), wait_b.clone())));
                    calls(vec![
                        ("conversation_observe", wait_a),
                        ("conversation_observe", wait_b),
                    ])
                }
                _ => json!({"type":"result","text":"done","stop":"stop"}),
            }
        };
        Ok(Box::pin(stream::iter(vec![Ok(result)])))
    }
}

#[tokio::test]
async fn sibling_wait_cycle_is_rejected_and_original_wait_receipts_are_callable() {
    let dir = Temp::new();
    let protocol = Arc::new(CycleProtocol {
        root_calls: AtomicUsize::new(0),
        waits: watch::channel(None).0,
        root_id: watch::channel(None).0,
        release_b: Notify::new(),
        b_wait_issued: AtomicBool::new(false),
        saw_deadlock: AtomicBool::new(false),
        deadlock_details: AtomicBool::new(false),
        self_snapshot_denied: AtomicBool::new(false),
        self_wait_deadlock: AtomicBool::new(false),
    });
    let main = json!({"model":"e/m","instructions":"WAIT_MAIN","sampling":{"maxOutputTokens":128},"tools":[]});
    let worker = json!({"model":"e/m","instructions":"WAIT_WORKER","sampling":{"maxOutputTokens":128},"tools":[],"end":{"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false}});
    let channel = define_interactive_channel(
        json!({"name":"wait","version":"1","instructions":"Contract wait.","conversation":main,"delegation":{"targets":{"worker":worker},"maxGeneration":1,"maxChildren":4},"limits":{"timeoutMs":60000,"maxModelCalls":20,"maxToolCalls":32}}),
        Arc::new(App),
    )
    .unwrap();
    let mut options = ServerOptions::new(
        dir.0.clone(),
        vec![channel],
        vec![
            json!({"id":"e","type":"chat-completions","baseUrl":"https://invalid.test/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"m","contextTokens":32768,"maxOutputTokens":1024}]}),
        ],
        std::collections::HashMap::from([("wait".to_owned(), "a".repeat(64))]),
        Arc::new(App),
        Arc::new(App),
    );
    options.protocol = protocol.clone();
    options.max_concurrent_requests = 4;
    let server = AgentServer::create(options).await.unwrap();
    let session = server
        .create_session(
            "wait",
            &Uuid::new_v4().to_string(),
            json!({"namespace":"wait-test","id":"owner","scope":"team"}),
            None,
        )
        .await
        .unwrap();
    let branch_id = session.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .unwrap()
        .to_owned();
    let submission = session
        .submit(
            "wait-run",
            json!("WAIT_CASE sibling-cycle"),
            solaris_agent::InputOptions {
                branch_id: Some(branch_id),
                ..Default::default()
            },
        )
        .await
        .unwrap();

    let root_id = session.view().await.unwrap()["conversationId"]
        .as_str()
        .unwrap()
        .to_owned();
    protocol.root_id.send_replace(Some(root_id));
    let mut activity = session.watch_activity(None).await.unwrap();
    let (wait_a, _) = tokio::time::timeout(Duration::from_secs(5), async {
        let mut waits = protocol.waits.subscribe();
        loop {
            if let Some(receipts) = waits.borrow().clone() {
                break receipts;
            }
            waits.changed().await.unwrap();
        }
    })
    .await
    .expect("create receipts should publish original wait objects");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let event = activity.next().await.unwrap().unwrap();
            if event["type"] == "tool"
                && event["conversationId"] == wait_a["conversationIds"][0]
                && event["name"] == "conversation_observe"
                && event["status"] == "running"
                && event["startedAt"].is_u64()
            {
                break;
            }
        }
    })
    .await
    .expect("first sibling wait should expose its dispatch time");
    protocol.release_b.notify_one();
    let result = tokio::time::timeout(Duration::from_secs(8), submission.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result["status"], "completed", "{result}");
    assert!(protocol.self_snapshot_denied.load(Ordering::SeqCst));
    assert!(protocol.self_wait_deadlock.load(Ordering::SeqCst));
    assert!(protocol.saw_deadlock.load(Ordering::SeqCst));
    assert!(protocol.deadlock_details.load(Ordering::SeqCst));
    server.close().await.unwrap();
}

fn receipt_details(request: &Value) -> bool {
    tool_receipt(request, "p0").is_some_and(|receipt| {
        receipt["error"]["details"]["constraint"] == "wait-cycle"
            && receipt["error"]["details"]["conversationId"].is_string()
            && receipt["error"]["details"]["targetConversationId"].is_string()
    })
}
