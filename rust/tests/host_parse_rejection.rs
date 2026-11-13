//! 宿主 `parse` 自己拒绝时，公开终态原样保留它给出的 code。
//!
//! SDK 自己的判定（非法 JSON、schema 不匹配、parse 之后的再校验）仍是
//! `invalid-arguments`。宿主回调返回的错误不再按 code 改写。

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Error, Execute, InteractiveChannel, ModelStream, Parse,
    Protocol, Replay, ServerOptions, ToolDefinition, define_interactive_channel, define_tool,
};
use uuid::Uuid;

fn schema() -> Value {
    json!({"type": "object", "properties": {"word": {"type": "string"}}, "required": ["word"]})
}

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

fn text_result(text: &str) -> Value {
    json!({"type": "result", "text": text, "stop": "stop"})
}

fn tool_result(arguments: &str) -> Value {
    json!({
        "type": "result",
        "text": "",
        "stop": "tools",
        "toolCalls": [{
            "id": "call_0",
            "name": "echo",
            "arguments": arguments,
        }],
    })
}

struct ScriptProtocol {
    results: Mutex<VecDeque<Value>>,
}

impl ScriptProtocol {
    fn new(results: &[Value]) -> Arc<Self> {
        Arc::new(Self {
            results: Mutex::new(results.to_vec().into()),
        })
    }
}

#[async_trait]
impl Protocol for ScriptProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, Error> {
        let result = self
            .results
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| text_result("answer"));
        Ok(Box::pin(futures_util::stream::once(async move {
            Ok(result)
        })))
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-host-parse-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn calls(data_dir: &Path, session_id: &str) -> Vec<Value> {
    let path = data_dir
        .join("chat")
        .join(format!("{session_id}.jsonl"));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .flat_map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            row["changes"].as_array().cloned().unwrap_or_default()
        })
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("call:")
        })
        .map(|change| change["value"].clone())
        .filter(|value| value["name"] == "echo")
        .collect()
}

fn counting_execute(count: Arc<AtomicUsize>) -> Execute {
    Arc::new(move |_context| {
        count.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(json!({"echo": "ran"})) })
    })
}

fn tool(parse: Parse, executed: Arc<AtomicUsize>) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: "echo".into(),
        description: "Echo one word.".into(),
        parameters: schema(),
        parse: Some(parse),
        execute: counting_execute(executed),
        to_model: None,
        sources: vec!["notes".into()],
        replay: Replay::Safe,
    })
    .unwrap()
}

async fn submit(parse: Parse, scripts: &[Value]) -> (Value, Vec<Value>, usize) {
    let executed = Arc::new(AtomicUsize::new(0));
    let data_dir = TempDir::new();
    let channel = define_interactive_channel(InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Chat briefly.".into(),
        tools: Some(vec!["echo".into()]),
        ..Default::default()
    })
    .unwrap();
    let authorize: Authorize = Arc::new(|_access: &Value| Decision::Allow);
    let server = AgentServer::create(ServerOptions {
        data_dir: data_dir.path().to_path_buf(),
        channels: vec![channel.into()],
        providers: vec![provider()],
        authorize,
        resolve_credential: Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
        protocol: Some(ScriptProtocol::new(scripts)),
        mcp_sources: Vec::new(),
        registered_tools: vec![tool(parse, Arc::clone(&executed))],
    })
    .unwrap();
    let session = server
        .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap();
    let view = session.submit("r1", "question").unwrap().wait().await;
    let records = calls(data_dir.path(), session.session_id());
    let runs = executed.load(Ordering::SeqCst);
    server.close().await;
    (view, records, runs)
}

#[tokio::test]
async fn host_parse_forbidden_is_passed_through() {
    let parse: Parse = Arc::new(|_value| {
        Err(Error::new("forbidden", 403).with_details(json!({
            "constraint": "host",
            "reason": "not-allowed",
        })))
    });
    let (view, records, runs) = submit(
        parse,
        &[
            tool_result(r#"{"word": "hi"}"#),
            text_result("done"),
        ],
    )
    .await;
    assert_eq!(view, json!({"status": "completed", "output": "done"}));
    assert_eq!(runs, 0, "宿主 parse 拒绝后不得进入 execute");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["status"], "failed");
    assert_eq!(records[0]["error"]["code"], "forbidden");
    assert_eq!(
        records[0]["error"]["details"],
        json!({"constraint": "host", "reason": "not-allowed"})
    );
    assert!(records[0]["prepared"].is_null());
}

#[tokio::test]
async fn sdk_argument_failures_stay_invalid_arguments() {
    let executed = Arc::new(AtomicUsize::new(0));
    let parse: Parse = Arc::new({
        let executed = Arc::clone(&executed);
        move |_value| {
            executed.fetch_add(1, Ordering::SeqCst);
            Ok(json!({"word": "kept"}))
        }
    });
    let seen = Arc::clone(&executed);
    let (view, records, runs) = submit(
        parse,
        &[
            tool_result("not json"),
            tool_result(r#"{"word": 5}"#),
            text_result("done"),
        ],
    )
    .await;
    assert_eq!(view, json!({"status": "completed", "output": "done"}));
    assert_eq!(runs, 0);
    assert_eq!(seen.load(Ordering::SeqCst), 0, "schema 失败发生在宿主 parse 之前");
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["status"], "failed");
    assert_eq!(records[0]["error"]["code"], "invalid-arguments");
    assert_eq!(
        records[0]["error"]["details"],
        json!({"constraint": "arguments", "field": "$", "expected": "json"})
    );
    assert_eq!(records[1]["error"]["code"], "invalid-arguments");
    assert_eq!(
        records[1]["error"]["details"],
        json!({"constraint": "arguments", "field": "$.word", "expected": "string"})
    );
}

#[tokio::test]
async fn host_parse_invalid_arguments_stays_as_given() {
    let parse: Parse = Arc::new(|_value| {
        Err(Error::new("invalid-arguments", 400).with_details(json!({
            "constraint": "host",
            "field": "$.word",
            "expected": "lowercase",
        })))
    });
    let (_view, records, runs) = submit(
        parse,
        &[
            tool_result(r#"{"word": "HI"}"#),
            text_result("done"),
        ],
    )
    .await;
    assert_eq!(runs, 0);
    assert_eq!(records.len(), 1);
    assert_eq!(records[0]["status"], "failed");
    assert_eq!(records[0]["error"]["code"], "invalid-arguments");
    assert_eq!(
        records[0]["error"]["details"],
        json!({"constraint": "host", "field": "$.word", "expected": "lowercase"})
    );
}
