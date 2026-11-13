//! 公开历史与下一轮模型上下文按冻结来源做当前 read。
//!
//! 工具以 `sources: ["doc:secret"]` 执行后,刷新注册表把它摘掉。日志里的
//! `toolSources` 不变。宿主只拒绝含 `doc:secret` 的 read 时,历史页与下一轮
//! 请求都不得用空 sources 放行撤权回执。工具仍在注册表时,问询仍使用该声明。

use std::collections::VecDeque;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Error, InteractiveChannel, ModelStream, Protocol, Replay,
    ServerOptions, Session, ToolDefinition,
};

const SOURCE: &str = "doc:secret";
const RECEIPT: &str = "secret receipt body";
const WAIT: Duration = Duration::from_secs(8);

struct Script {
    requests: Mutex<Vec<Value>>,
    replies: Mutex<VecDeque<Value>>,
}

impl Script {
    fn new(replies: Vec<Value>) -> Arc<Self> {
        Arc::new(Self {
            requests: Mutex::new(Vec::new()),
            replies: Mutex::new(replies.into()),
        })
    }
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

fn allow_all(reads: Arc<Mutex<Vec<Value>>>) -> Authorize {
    Arc::new(move |access| {
        if access["action"] == "read" {
            reads.lock().unwrap().push(access.clone());
        }
        Decision::Allow
    })
}

/// 只允许空 sources。含 `doc:secret` 的 read 明确拒绝,其他动作放行。
fn deny_secret(reads: Arc<Mutex<Vec<Value>>>) -> Authorize {
    Arc::new(move |access| {
        if access["action"] == "read" {
            reads.lock().unwrap().push(access.clone());
            if access["sources"]
                .as_array()
                .is_some_and(|sources| sources.iter().any(|source| source == SOURCE))
            {
                return Decision::Deny;
            }
        }
        Decision::Allow
    })
}

fn tool(present: bool) -> Vec<ToolDefinition> {
    if !present {
        return Vec::new();
    }
    vec![ToolDefinition {
        name: "fetch".into(),
        description: "Read one secret document".into(),
        parameters: json!({"type": "object", "properties": {"q": {"type": "string"}}}),
        parse: None,
        execute: Arc::new(|_| Box::pin(async { Ok(json!(RECEIPT)) })),
        to_model: Some(Arc::new(|value| {
            Ok(value.as_str().unwrap_or_default().to_owned())
        })),
        sources: vec![SOURCE.into()],
        replay: Replay::Safe,
    }]
}

fn server(path: &Path, script: Arc<Script>, present: bool, authorize: Authorize) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: path.into(),
        channels: vec![
            InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Answer from the tool.".into(),
                tools: if present {
                    Some(vec!["fetch".into()])
                } else {
                    None
                },
                ..Default::default()
            }
            .into(),
        ],
        providers: vec![json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 20000, "maxOutputTokens": 200}]
        })],
        mcp_sources: Vec::new(),
        registered_tools: tool(present),
        authorize,
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: Some(script),
    })
    .unwrap()
}

async fn open(server: &AgentServer, id: &str) -> Arc<Session> {
    server
        .create_session(
            "chat",
            id,
            json!({"namespace": "test", "id": "owner"}),
            None,
        )
        .await
        .unwrap()
}

fn tool_turn() -> Value {
    json!({
        "type": "result",
        "text": "",
        "stop": "tools",
        "toolCalls": [{"id": "call_0", "name": "fetch", "arguments": "{\"q\":\"secret\"}"}]
    })
}

fn answer() -> Value {
    json!({"type": "result", "text": "done", "stop": "stop"})
}

async fn finish(session: &Arc<Session>, script: &Script, id: &str) {
    script.replies.lock().unwrap().push_back(answer());
    let status = tokio::time::timeout(WAIT, session.submit(id, id).unwrap().wait())
        .await
        .unwrap()["status"]
        .clone();
    assert_eq!(status, "completed");
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
}

fn leaked(page: &Value) -> bool {
    page.to_string().contains(RECEIPT)
        || page["messages"].as_array().is_some_and(|messages| {
            messages
                .iter()
                .any(|message| message.get("toolCalls").is_some())
        })
}

fn tool_reads(reads: &[Value]) -> Vec<Value> {
    reads
        .iter()
        .filter(|access| access["tool"]["name"] == "fetch")
        .map(|access| access["sources"].clone())
        .collect()
}

#[tokio::test]
async fn removed_tool_history_is_not_read_with_empty_sources() {
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let granted_reads = Arc::new(Mutex::new(Vec::new()));
    let script = Script::new(vec![tool_turn()]);
    let owner = server(
        directory.path(),
        Arc::clone(&script),
        true,
        allow_all(Arc::clone(&granted_reads)),
    );
    let session = open(&owner, &id).await;
    finish(&session, &script, "first").await;
    granted_reads.lock().unwrap().clear();
    let granted = session.messages(Default::default()).unwrap();
    assert!(
        leaked(&granted),
        "registered tool must still deliver its receipt under declared sources: {granted}"
    );
    assert!(
        tool_reads(&granted_reads.lock().unwrap())
            .iter()
            .any(|sources| sources == &json!([SOURCE])),
        "a registered tool is still asked with its declared sources: {:?}",
        tool_reads(&granted_reads.lock().unwrap())
    );
    owner.close().await;

    let denied_reads = Arc::new(Mutex::new(Vec::new()));
    let closed = Script::new(vec![answer()]);
    let reopened = server(
        directory.path(),
        Arc::clone(&closed),
        false,
        deny_secret(Arc::clone(&denied_reads)),
    );
    let session = open(&reopened, &id).await;
    let error = session.messages(Default::default()).unwrap_err();
    assert_eq!(
        error.code,
        "forbidden",
        "removed tool must not pass a read that only allows empty sources; asked {:?}",
        tool_reads(&denied_reads.lock().unwrap())
    );
    assert!(
        tool_reads(&denied_reads.lock().unwrap())
            .iter()
            .any(|sources| sources == &json!([SOURCE])),
        "the refusal must question the frozen sources, not an empty set: {:?}",
        tool_reads(&denied_reads.lock().unwrap())
    );
    let status = tokio::time::timeout(WAIT, session.submit("second", "again").unwrap().wait())
        .await
        .unwrap()["status"]
        .clone();
    tokio::time::timeout(WAIT, session.when_idle())
        .await
        .unwrap()
        .unwrap();
    assert_ne!(status, "completed");
    assert!(
        closed
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|request| !request.to_string().contains(RECEIPT)),
        "revoked receipt must not enter the next model request: {:?}",
        closed.requests.lock().unwrap()
    );
    reopened.close().await;
}
