//! read_artifact 历史材料沿 ask 冻结原消息或 observe 已消费回执复核原来源。
//! 当前运行时导入完整前缀,原 producer 已在同一次 History 授权闭包内。

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use solaris_agent::{
    AgentServer, Authorize, Decision, Delegation, Error, InteractiveChannel, MessageQuery,
    ModelStream, Protocol, Replay, ServerOptions, Session, ToolDefinition, WorkflowConfiguration,
    define_delegation, define_interactive_channel, define_tool,
};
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

#[derive(Default)]
struct Policy {
    denied: AtomicBool,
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
            if access["sources"]
                .as_array()
                .is_some_and(|sources| sources.iter().any(|source| source == "unrelated"))
            {
                return Decision::Deny;
            }
            if access["tool"]["arguments"]["resource"] == "prefix"
                && policy.denied.load(Ordering::SeqCst)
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

fn text(value: &str) -> Value {
    json!({"type": "result", "text": value, "stop": "stop"})
}

fn tool(name: &str, arguments: Value) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
        {"id": "call_0", "name": name, "arguments": arguments.to_string()}
    ]})
}

fn server(path: &Path, script: Arc<Script>, authorize: Authorize) -> AgentServer {
    let fetch = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch one resource".into(),
        parameters: json!({"type": "object"}),
        parse: Some(Arc::new(|arguments| {
            let mut prepared = arguments.clone();
            prepared["normalized"] = json!(true);
            Ok(prepared)
        })),
        execute: Arc::new(|_| Box::pin(async { Ok(json!({"blob": "x".repeat(9000)})) })),
        to_model: None,
        sources: vec!["documents".into()],
        replay: Replay::Safe,
    })
    .unwrap();
    let unused = define_tool(ToolDefinition {
        name: "unused".into(),
        description: "An unused source".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!({})) })),
        to_model: None,
        sources: vec!["unrelated".into()],
        replay: Replay::Safe,
    })
    .unwrap();
    let delegation = define_delegation(Delegation {
        max_generation: 1,
        max_children: 2,
        targets: vec![WorkflowConfiguration {
            name: "probe".into(),
            model: "prov/text".into(),
            instructions: "Child lane".into(),
            tools: Some(vec!["fetch".into(), "unused".into()]),
            end: Some(json!({"type": "object"})),
            ..Default::default()
        }],
    })
    .unwrap();
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Parent lane".into(),
        // 目标配置的工具声明与 channel 面求交:目标要用到的名字须在上限内。
        tools: Some(vec!["fetch".into(), "unused".into()]),
        delegation: Some(delegation),
        ..Default::default()
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: path.into(), channels: vec![channel.into()], mcp_sources: Vec::new(), registered_tools: vec![fetch, unused],
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 200000, "maxOutputTokens": 512}]})],
        authorize, resolve_credential: Arc::new(|_, _| Ok("secret".into())), protocol: Some(script),
    }).unwrap()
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

#[tokio::test]
async fn imported_artifact_readers_keep_the_original_producer_authority() {
    // 两种既有导入入口分别验证,不靠同一次读取内重复问询同一 producer 制造拒绝。
    for mode in ["ask", "observe"] {
        let directory = tempfile::tempdir().unwrap();
        let id = Uuid::new_v4().to_string();
        let script = Arc::new(Script::default());
        let policy = Arc::new(Policy::default());
        let owner = server(directory.path(), Arc::clone(&script), policy.authorize());
        let session = tokio::time::timeout(
            WAIT,
            owner.create_session(
                "chat",
                &id,
                json!({"namespace": "test", "id": "alice"}),
                None,
            ),
        )
        .await
        .unwrap()
        .unwrap();
        script.child(tool(
            "read_artifact",
            json!({"artifactRef": "0".repeat(64), "offset": 0, "limit": 32}),
        ));
        script.child(tool(
            "fetch",
            json!({"resource": "prefix", "pad": "p".repeat(70_000)}),
        ));
        script.child.lock().unwrap().push_back(Box::new(|request| {
            let receipt = request["payload"]["messages"]
                .as_array()
                .unwrap()
                .iter()
                .rev()
                .find(|message| message["role"] == "tool" && message["name"] == "fetch")
                .unwrap();
            // 回执公布的是 p1. 定位符。读取仍用证据文件自己的内容摘要。
            let _ = receipt;
            let reference = format!(
                "{:x}",
                Sha256::digest(serde_json::to_vec(&json!({"blob": "x".repeat(9000)})).unwrap())
            );
            tool(
                "read_artifact",
                json!({"artifactRef": reference, "offset": 100, "limit": 32}),
            )
        }));
        script.child(tool("end", json!({"answer": "done"})));
        script.push(tool(
            "conversation_create",
            json!({"key": "prefix", "target": "probe", "material": "inspect"}),
        ));
        script.push(text("created"));
        assert_eq!(
            turn(&session, "create").await["status"],
            "completed",
            "{mode}"
        );
        let created = page(&session);
        let receipt = created["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|message| message["name"] == "conversation_create")
            .unwrap();
        let receipt: Value = serde_json::from_str(receipt["content"].as_str().unwrap()).unwrap();
        let identity = receipt["conversationId"].as_str().unwrap();
        let physical = records(directory.path(), &id);
        let calls: Vec<_> = physical
            .iter()
            .filter(|(key, _)| key.starts_with("call:"))
            .map(|(_, call)| call)
            .collect();
        let producer = calls.iter().find(|call| call["name"] == "fetch").unwrap();
        assert!(producer["prepared"]["preparedRef"].is_string());
        assert!(producer["evidence"]["artifactRef"].is_string());
        let reader = calls
            .iter()
            .find(|call| call["name"] == "read_artifact" && call["status"] == "succeeded")
            .unwrap();
        assert_eq!(
            reader["prepared"]["artifactRef"],
            producer["evidence"]["artifactRef"]
        );
        assert_eq!(reader["evidence"]["value"]["text"], "x".repeat(32));
        let failed = calls
            .iter()
            .find(|call| call["name"] == "read_artifact" && call["status"] == "failed")
            .unwrap();
        assert_eq!(failed["error"]["code"], "artifact-not-found");
        assert!(failed.get("evidence").is_none());

        // child 已完成而主历史未消费其材料,不因同 snapshot 中的私有调用撤权而拒读。
        policy.denied.store(true, Ordering::SeqCst);
        policy.reads.lock().unwrap().clear();
        page(&session);
        assert!(
            !policy
                .reads
                .lock()
                .unwrap()
                .iter()
                .any(|access| access["tool"]["name"] == "fetch")
        );
        policy.denied.store(false, Ordering::SeqCst);
        if mode == "ask" {
            script.child(text("inspected"));
            script.push(tool(
                "conversation_message",
                json!({"conversationId": identity, "mode": "ask", "content": "inspect"}),
            ));
        } else {
            script.push(tool(
                "conversation_observe",
                json!({"conversationIds": [identity], "wait": true}),
            ));
        }
        script.push(text("imported"));
        assert_eq!(
            turn(&session, "import").await["status"],
            "completed",
            "{mode}"
        );
        policy.reads.lock().unwrap().clear();
        let imported = page(&session);
        assert!(
            !imported["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|message| message["name"] == "fetch" || message["name"] == "read_artifact")
        );
        let reads = policy.reads.lock().unwrap().clone();
        let source = reads
            .iter()
            .find(|access| access["tool"]["name"] == "fetch")
            .unwrap();
        assert_eq!(
            source["tool"]["arguments"],
            json!({"resource": "prefix", "pad": "p".repeat(70_000), "normalized": true})
        );
        assert_eq!(source["sources"], json!(["documents"]));
        assert!(
            reads
                .iter()
                .any(|access| access["tool"]["name"] == "read_artifact"
                    && access["tool"]["arguments"] == reader["prepared"])
        );
        if mode == "ask" {
            let receipt = imported["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|message| {
                    message["role"] == "tool" && message["name"] == "conversation_message"
                })
                .unwrap();
            let imported_records = records(directory.path(), &id);
            let call_key = format!("call:{}", receipt["callRef"].as_str().unwrap());
            let ask = &imported_records[&call_key];
            assert_eq!(ask["status"], "succeeded");
            assert_eq!(ask["requestId"], "import");
            assert_eq!(ask["prepared"]["content"], "inspect");
            let original_owner = json!({
                "submissionId": ask["requestId"],
                "turnId": ask["turnId"],
                "conversationKey": "conversation:main",
            });
            let question = json!({"role": "user", "content": ask["prepared"]["content"]});
            let requests: Vec<_> = imported_records
                .iter()
                .filter(|(key, request)| {
                    key.starts_with("request:")
                        && request["purpose"] == "ask"
                        && request["owner"] == original_owner
                        && request["messages"]
                            .as_array()
                            .and_then(|messages| messages.last())
                            == Some(&question)
                })
                .map(|(_, request)| request)
                .collect();
            assert_eq!(
                requests.len(),
                1,
                "原 owner 与 question 唯一定位持久 ask 请求"
            );
            let frozen = requests[0]["messages"].as_array().unwrap();
            assert!(frozen.iter().any(|message| message["role"] == "tool"
                && message["name"] == "fetch"
                && message["callRef"] == producer["callRef"]));
            assert!(frozen.iter().any(|message| message["role"] == "tool"
                && message["name"] == "read_artifact"
                && message["callRef"] == reader["callRef"]));
        } else {
            let receipt = imported["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|message| message["name"] == "conversation_observe")
                .unwrap();
            let receipt: Value =
                serde_json::from_str(receipt["content"].as_str().unwrap()).unwrap();
            assert_eq!(receipt["items"][0]["toolCalls"], 4);
        }

        policy.denied.store(true, Ordering::SeqCst);
        assert_eq!(
            session.messages(Default::default()).unwrap_err().code,
            "forbidden",
            "{mode}"
        );
        let count = script.requests.lock().unwrap().len();
        assert_eq!(
            turn(&session, "denied").await["code"],
            "forbidden",
            "{mode}"
        );
        assert_eq!(script.requests.lock().unwrap().len(), count);
        policy.unknown.store(true, Ordering::SeqCst);
        assert_eq!(
            session.messages(Default::default()).unwrap_err().code,
            "authorization-unavailable",
            "{mode}"
        );
        assert_eq!(
            turn(&session, "unknown").await["status"],
            "blocked",
            "{mode}"
        );
        assert_eq!(script.requests.lock().unwrap().len(), count);
        owner.close().await;
    }
}
