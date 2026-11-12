//! S3 read_artifact 原产出认领:兄弟引用不授权不读、继承前缀双资格、同批先行产出。
//!
//! 三项都从真实模型工具链进入:协议给出 toolCalls,批次执行后从已提交 call
//! 记录与宿主授权问询观察行为。所有异步等待有界;不注入生产钩子。

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use solaris_agent::{
    AgentServer, Authorize, Decision, Error, InteractiveChannel, MessageQuery, ModelStream,
    Protocol, Replay, ServerOptions, Session, ToolDefinition, define_interactive_channel,
    define_tool,
};
use uuid::Uuid;

const WAIT: Duration = Duration::from_secs(5);

type Step = Box<dyn Fn(&Value) -> Value + Send>;

#[derive(Default)]
struct Script {
    steps: Mutex<VecDeque<Step>>,
}

impl Script {
    fn push(&self, value: Value) {
        self.steps
            .lock()
            .unwrap()
            .push_back(Box::new(move |_| value.clone()));
    }

    fn dynamic(&self, step: impl Fn(&Value) -> Value + Send + 'static) {
        self.steps.lock().unwrap().push_back(Box::new(step));
    }
}

#[async_trait]
impl Protocol for Script {
    async fn stream(&self, request: Value) -> Result<ModelStream, Error> {
        let step = self
            .steps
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

/// 宿主 read 裁决:按操作名与产出资源分别可撤权,并记录每次问询。
#[derive(Default)]
struct Policy {
    reads: Mutex<Vec<Value>>,
    deny_operation: AtomicBool,
    denied_resource: Mutex<Option<String>>,
    unknown_resource: Mutex<Option<String>>,
}

impl Policy {
    fn authorize(self: &Arc<Self>) -> Authorize {
        let policy = Arc::clone(self);
        Arc::new(move |access| {
            if access["action"] != "read" {
                return Decision::Allow;
            }
            policy.reads.lock().unwrap().push(access.clone());
            let name = access["tool"]["name"].as_str().unwrap_or_default();
            if name == "read_artifact" {
                let sourced = access["sources"]
                    .as_array()
                    .is_some_and(|sources| !sources.is_empty());
                if sourced && policy.deny_operation.load(Ordering::SeqCst) {
                    return Decision::Deny;
                }
                return Decision::Allow;
            }
            if let Some(resource) = access["tool"]["arguments"]["resource"].as_str() {
                if policy.denied_resource.lock().unwrap().as_deref() == Some(resource) {
                    return Decision::Deny;
                }
                if policy.unknown_resource.lock().unwrap().as_deref() == Some(resource) {
                    return Decision::Unknown;
                }
            }
            Decision::Allow
        })
    }

    fn clear(&self) {
        self.reads.lock().unwrap().clear();
    }

    fn tool_reads(&self) -> Vec<Value> {
        self.reads
            .lock()
            .unwrap()
            .iter()
            .filter(|access| access["tool"].is_object())
            .cloned()
            .collect()
    }
}

fn tool(name: &str, arguments: Value) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls": [
        {"id": "call_0", "name": name, "arguments": arguments.to_string()}
    ]})
}

fn tools(calls: &[(&str, Value)]) -> Value {
    json!({"type": "result", "text": "", "stop": "tools", "toolCalls":
        calls.iter().enumerate().map(|(index, (name, arguments))| json!({
            "id": format!("call_{index}"),
            "name": name,
            "arguments": arguments.to_string(),
        })).collect::<Vec<_>>()
    })
}

fn text(value: &str) -> Value {
    json!({"type": "result", "text": value, "stop": "stop"})
}

fn server(path: &Path, script: Arc<Script>, authorize: Authorize) -> AgentServer {
    let fetch = define_tool(ToolDefinition {
        name: "fetch".into(),
        description: "Fetch one resource".into(),
        parameters: json!({"type": "object"}),
        parse: Some(Arc::new(|args| {
            let mut prepared = args.clone();
            prepared["normalized"] = json!(true);
            Ok(prepared)
        })),
        execute: Arc::new(|context| {
            Box::pin(async move {
                let resource = context["arguments"]["resource"]
                    .as_str()
                    .unwrap_or_default();
                Ok(json!({"resource": resource, "blob": "x".repeat(9000)}))
            })
        }),
        to_model: None,
        sources: vec!["documents".into()],
        replay: Replay::Safe,
    })
    .unwrap();
    let other = define_tool(ToolDefinition {
        name: "other".into(),
        description: "Fetch an unrelated resource".into(),
        parameters: json!({"type": "object"}),
        parse: None,
        execute: Arc::new(|context| {
            Box::pin(async move { Ok(json!({"resource": context["arguments"]["resource"]})) })
        }),
        to_model: None,
        sources: vec!["unrelated".into()],
        replay: Replay::Safe,
    })
    .unwrap();
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Parent lane".into(),
        tools: Some(vec!["fetch".into(), "other".into()]),
        ..Default::default()
    })
    .unwrap();
    AgentServer::create(ServerOptions {
        data_dir: path.into(),
        channels: vec![channel.into()],
        mcp_sources: Vec::new(), registered_tools: vec![fetch, other],
        providers: vec![json!({"id": "prov", "type": "chat-completions", "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 200000, "maxOutputTokens": 512}]})],
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(script),
    })
    .unwrap()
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

fn calls(path: &Path, id: &str) -> Vec<Value> {
    records(path, id)
        .into_iter()
        .filter(|(key, _)| key.starts_with("call:"))
        .map(|(_, value)| value)
        .collect()
}

fn call_named(calls: &[Value], name: &str, resource: &str) -> Value {
    calls
        .iter()
        .find(|call| call["name"] == name && call["prepared"]["resource"] == resource)
        .unwrap_or_else(|| panic!("missing {name} call for {resource}"))
        .clone()
}

fn read_offset(call: &Value) -> Option<u64> {
    call["prepared"]["offset"].as_u64().or_else(|| {
        let raw = call["rawArguments"].as_str()?;
        serde_json::from_str::<Value>(raw).ok()?["offset"].as_u64()
    })
}

fn read_call(calls: &[Value], offset: u64, status: &str) -> Value {
    calls
        .iter()
        .find(|call| {
            call["name"] == "read_artifact"
                && read_offset(call) == Some(offset)
                && call["status"] == status
        })
        .unwrap_or_else(|| panic!("missing read call offset={offset} status={status}"))
        .clone()
}

/// 找到以原读取参数和产出 sources 发起的 read_artifact 操作授权。
fn operation_read(reads: &[Value], reference: &str, offset: u64) -> usize {
    reads
        .iter()
        .position(|access| {
            access["tool"]["name"] == "read_artifact"
                && access["tool"]["arguments"]["artifactRef"] == reference
                && access["tool"]["arguments"]["offset"].as_u64() == Some(offset)
                && access["sources"] == json!(["documents"])
        })
        .expect("read_artifact 操作授权")
}

fn artifact_path(path: &Path, id: &str, reference: &str) -> std::path::PathBuf {
    path.join("chat")
        .join(format!("{id}.artifacts"))
        .join(format!("{reference}.json"))
}

#[tokio::test]
async fn sibling_artifact_is_not_addressable_without_authorization_or_evidence_io() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), Arc::clone(&script), policy.authorize());
    let session = open(&owner, &id).await;

    for label in ["A1", "A2", "A3"] {
        script.push(text(&format!("{label}-answer")));
        assert_eq!(turn(&session, label).await["status"], "completed");
    }
    let at = point(&session);

    script.push(tool("fetch", json!({"resource": "sibling"})));
    script.push(text("A4-answer"));
    assert_eq!(turn(&session, "A4").await["status"], "completed");
    let a4 = page(&session);
    let a4_max = a4["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["index"].as_u64())
        .max()
        .unwrap();
    let sibling = call_named(&calls(directory.path(), &id), "fetch", "sibling");
    let reference = sibling["evidence"]["artifactRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let artifact = artifact_path(directory.path(), &id, &reference);
    let bytes = std::fs::read(&artifact).unwrap();
    assert!(bytes.len() > 9000);

    rewind(&session, &at, &a4);
    policy.clear();
    // offset 越过末尾:若真的进入证据读取,结果是 invalid-arguments 而不是
    // artifact-not-found。后者因此同时证明认领门在字节读取之前。
    script.push(tool(
        "read_artifact",
        json!({"artifactRef": reference, "offset": 100_000, "limit": 1}),
    ));
    script.push(text("B4-answer"));
    assert_eq!(turn(&session, "B4").await["status"], "completed");

    let read = read_call(&calls(directory.path(), &id), 100_000, "failed");
    assert_eq!(read["error"]["code"], "artifact-not-found");
    let reads = policy.tool_reads();
    assert!(
        !reads
            .iter()
            .any(|access| access["sources"] == json!(["documents"])),
        "兄弟引用不发起执行授权: {reads:?}"
    );
    assert!(
        !reads.iter().any(|access| access["tool"]["name"] == "fetch"),
        "兄弟产出不作为来源问询: {reads:?}"
    );
    assert_eq!(
        std::fs::read(&artifact).unwrap(),
        bytes,
        "未改写共享 artifact 文件"
    );

    let b = page(&session);
    let input = b["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["content"] == "B4")
        .unwrap();
    assert!(
        input["index"].as_u64().unwrap() > a4_max,
        "B 的新消息物理下标只增,不覆盖 A4"
    );
    let frozen = session
        .messages(MessageQuery {
            branch_id: Some(branch(&a4)),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(frozen["messages"], a4["messages"]);
    owner.close().await;
}

#[tokio::test]
async fn inherited_artifacts_require_the_producer_resource_and_keep_operation_policy() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), Arc::clone(&script), policy.authorize());
    let session = open(&owner, &id).await;

    script.push(tools(&[
        ("other", json!({"resource": "other"})),
        ("fetch", json!({"resource": "prefix"})),
    ]));
    script.push(text("A1-answer"));
    assert_eq!(turn(&session, "A1").await["status"], "completed");
    for label in ["A2", "A3"] {
        script.push(text(label));
        assert_eq!(turn(&session, label).await["status"], "completed");
    }
    let at = point(&session);
    let before = page(&session);
    let prefix = call_named(&calls(directory.path(), &id), "fetch", "prefix");
    let reference = prefix["evidence"]["artifactRef"]
        .as_str()
        .unwrap()
        .to_owned();
    rewind(&session, &at, &before);

    // 继承前缀:先以原读取参数授权操作,再以产出工具原 prepared 授权材料。
    policy.clear();
    script.push(tool(
        "read_artifact",
        json!({"artifactRef": reference, "offset": 0, "limit": 8}),
    ));
    script.push(text("B4-answer"));
    assert_eq!(turn(&session, "B4").await["status"], "completed");
    let read = read_call(&calls(directory.path(), &id), 0, "succeeded");
    assert_eq!(read["evidence"]["value"]["text"], "{\"blob\":");
    assert_eq!(read["evidence"]["value"]["done"], false);
    let reads = policy.tool_reads();
    let start = operation_read(&reads, &reference, 0);
    let producer = &reads[start + 1];
    assert_eq!(reads[start]["sources"], json!(["documents"]));
    assert_eq!(producer["tool"]["name"], "fetch");
    assert_eq!(
        producer["tool"]["arguments"],
        json!({"resource": "prefix", "normalized": true})
    );
    assert_eq!(producer["sources"], json!(["documents"]));
    assert!(
        !reads[start..=start + 1]
            .iter()
            .any(|access| access["sources"] == json!(["unrelated"])),
        "来源只该产出工具,不带未使用的另一来源"
    );

    // 产出资源撤权:操作授权通过后,具体材料复核拒绝,证据不交付。
    policy.clear();
    let revoked = Arc::clone(&policy);
    let guessed = reference.clone();
    script.dynamic(move |_| {
        *revoked.denied_resource.lock().unwrap() = Some("prefix".into());
        tool(
            "read_artifact",
            json!({"artifactRef": guessed, "offset": 100_000, "limit": 1}),
        )
    });
    let view = turn(&session, "B5").await;
    assert_eq!(view["status"], "failed");
    assert_eq!(view["code"], "forbidden");
    let read = read_call(&calls(directory.path(), &id), 100_000, "not-executed");
    assert_eq!(read["error"]["code"], "forbidden");
    let reads = policy.tool_reads();
    let start = operation_read(&reads, &reference, 100_000);
    assert_eq!(reads[start + 1]["tool"]["name"], "fetch");
    assert_eq!(reads[start + 1]["sources"], json!(["documents"]));
    *policy.denied_resource.lock().unwrap() = None;

    // 原 read_artifact 已带着冻结来源。执行时撤权后，下一轮上下文不能再以空
    // sources 把这次回执送进模型，所以这一轮不再完成。
    policy.clear();
    let denied = Arc::clone(&policy);
    let guessed = reference.clone();
    script.dynamic(move |_| {
        denied.deny_operation.store(true, Ordering::SeqCst);
        tool(
            "read_artifact",
            json!({"artifactRef": guessed, "offset": 0, "limit": 8}),
        )
    });
    let b6 = turn(&session, "B6").await;
    assert_eq!(b6["status"], "failed", "b6 view {b6}");
    assert_eq!(b6["code"], "forbidden");
    let read = call_read_with_error(directory.path(), &id, 0, "forbidden");
    assert_eq!(read["status"], "not-executed");
    operation_read(&policy.tool_reads(), &reference, 0);
    policy.deny_operation.store(false, Ordering::SeqCst);

    // 产出资源无法确认:该调用闭合为授权不明,整个 turn blocked。
    policy.clear();
    let unknown = Arc::clone(&policy);
    let guessed = reference.clone();
    script.dynamic(move |_| {
        *unknown.unknown_resource.lock().unwrap() = Some("prefix".into());
        tool(
            "read_artifact",
            json!({"artifactRef": guessed, "offset": 0, "limit": 8}),
        )
    });
    let submission = session.submit("B7", "B7").unwrap();
    let view = tokio::time::timeout(WAIT, submission.wait()).await.unwrap();
    assert_eq!(view["status"], "blocked");
    assert_eq!(view["code"], "authorization-unavailable");
    let read = call_read_with_error(directory.path(), &id, 0, "authorization-unavailable");
    assert_eq!(read["status"], "not-executed");
    let reads = policy.tool_reads();
    let start = operation_read(&reads, &reference, 0);
    assert_eq!(reads[start + 1]["tool"]["name"], "fetch");
    owner.close().await;
}

fn call_read_with_error(path: &Path, id: &str, offset: u64, code: &str) -> Value {
    calls(path, id)
        .into_iter()
        .find(|call| {
            call["name"] == "read_artifact"
                && read_offset(call) == Some(offset)
                && call["error"]["code"] == code
        })
        .unwrap_or_else(|| panic!("missing read call offset={offset} error={code}"))
}

#[tokio::test]
async fn same_batch_producer_precedes_reader_and_append_keeps_physical_identity() {
    let directory = tempfile::tempdir().unwrap();
    let id = Uuid::new_v4().to_string();
    let script = Arc::new(Script::default());
    let policy = Arc::new(Policy::default());
    let owner = server(directory.path(), Arc::clone(&script), policy.authorize());
    let session = open(&owner, &id).await;

    script.push(text("A1-answer"));
    assert_eq!(turn(&session, "A1").await["status"], "completed");
    let at = point(&session);

    script.push(tool("fetch", json!({"resource": "sibling"})));
    script.push(text("A4-answer"));
    assert_eq!(turn(&session, "A4").await["status"], "completed");
    let a4 = page(&session);
    let a4_max = a4["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|message| message["index"].as_u64())
        .max()
        .unwrap();
    let sibling = call_named(&calls(directory.path(), &id), "fetch", "sibling");
    let sibling_ref = sibling["evidence"]["artifactRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let sibling_artifact = artifact_path(directory.path(), &id, &sibling_ref);
    let sibling_bytes = std::fs::read(&sibling_artifact).unwrap();

    rewind(&session, &at, &a4);
    let produced = json!({"resource": "batch", "blob": "x".repeat(9000)});
    let reference = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&produced).unwrap())
    );
    policy.clear();
    // 同一 assistant 批:先产出大 artifact,再用已知内容地址读取它。
    script.push(tools(&[
        ("fetch", json!({"resource": "batch"})),
        (
            "read_artifact",
            json!({"artifactRef": reference, "offset": 0, "limit": 4}),
        ),
    ]));
    script.push(text("B2-answer"));
    assert_eq!(turn(&session, "B2").await["status"], "completed");

    let read = read_call(&calls(directory.path(), &id), 0, "succeeded");
    assert_eq!(read["evidence"]["value"]["text"], "{\"bl");
    assert_eq!(read["evidence"]["value"]["done"], false);
    let reads = policy.tool_reads();
    let start = operation_read(&reads, &reference, 0);
    assert_eq!(reads[start + 1]["tool"]["name"], "fetch");
    assert_eq!(
        reads[start + 1]["tool"]["arguments"],
        json!({"resource": "batch", "normalized": true})
    );
    assert_eq!(reads[start + 1]["sources"], json!(["documents"]));

    let b = page(&session);
    let input = b["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["content"] == "B2")
        .unwrap();
    assert!(
        input["index"].as_u64().unwrap() > a4_max,
        "同批追加仍使用全局物理下标,不覆盖 A4"
    );
    assert_eq!(std::fs::read(&sibling_artifact).unwrap(), sibling_bytes);
    let frozen = session
        .messages(MessageQuery {
            branch_id: Some(branch(&a4)),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(frozen["messages"], a4["messages"]);
    owner.close().await;
}
