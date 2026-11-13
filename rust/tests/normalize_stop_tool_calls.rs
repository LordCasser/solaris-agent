//! `finish_reason: stop` 夹带完整工具调用时，协议层归一化为工具轮次。
//!
//! 经真实 `AgentServer`（默认 Chat Completions，不注入协议替身）驱动本地 SSE。
//! 同帧 `finish_reason: stop` 与完整 `tool_calls` 必须派发：工具 `execute` 计数为 1，
//! 该轮结果的 `stop` 为 `tools`。调用 id 为空或重复仍是不可重试的 `invalid-stream`，
//! 不派发。`tool_calls`、`length` 截断与无调用的普通停止保持原行为。

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Execute, InteractiveChannel, Replay, ServerOptions,
    ToolDefinition, define_interactive_channel,
};

struct Endpoint {
    base: String,
    worker: Option<thread::JoinHandle<()>>,
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn read_request(socket: &mut TcpStream) {
    let mut bytes = Vec::new();
    let (header_end, length) = loop {
        let mut buffer = [0u8; 8192];
        let count = match socket.read(&mut buffer) {
            Ok(0) | Err(_) => return,
            Ok(count) => count,
        };
        bytes.extend_from_slice(&buffer[..count]);
        if let Some(end) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            let headers = std::str::from_utf8(&bytes[..end]).unwrap_or("");
            let length = headers
                .lines()
                .find_map(|line| {
                    let (key, value) = line.split_once(':')?;
                    key.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            break (end + 4, length);
        }
    };
    while bytes.len() < header_end + length {
        let mut buffer = [0u8; 8192];
        match socket.read(&mut buffer) {
            Ok(0) | Err(_) => return,
            Ok(count) => bytes.extend_from_slice(&buffer[..count]),
        }
    }
}

fn serve(bodies: Vec<String>) -> Endpoint {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let worker = thread::spawn(move || {
        for body in bodies {
            let started = Instant::now();
            let mut socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if started.elapsed() > Duration::from_secs(30) {
                            return;
                        }
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => return,
                }
            };
            let _ = socket.set_nonblocking(false);
            let _ = socket.set_read_timeout(Some(Duration::from_secs(10)));
            let _ = socket.set_write_timeout(Some(Duration::from_secs(10)));
            read_request(&mut socket);
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = socket.write_all(head.as_bytes());
            let _ = socket.write_all(body.as_bytes());
        }
    });
    Endpoint {
        base,
        worker: Some(worker),
    }
}

fn sse(delta: Value, finish: &str) -> String {
    format!(
        "data: {}\n\ndata: [DONE]\n\n",
        json!({"choices":[{"index":0,"delta":delta,"finish_reason":finish}]})
    )
}

fn tool_call(arguments: &str) -> Value {
    json!({
        "tool_calls": [{
            "index": 0,
            "id": "call-1",
            "type": "function",
            "function": {"name": "echo", "arguments": arguments}
        }]
    })
}

struct Observed {
    outcome: Value,
    attempts: Vec<Value>,
    calls: Vec<Value>,
    executed: usize,
    tool_queries: Vec<Value>,
}

fn changes(dir: &std::path::Path, session_id: &str) -> Vec<Value> {
    let path = dir.join("chat").join(format!("{session_id}.jsonl"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path:?}: {error}"));
    text.lines()
        .flat_map(|line| {
            let row: Value = serde_json::from_str(line).unwrap();
            row["changes"].as_array().cloned().unwrap_or_default()
        })
        .collect()
}

fn echo(executed: Arc<AtomicUsize>) -> ToolDefinition {
    let execute: Execute = Arc::new(move |_context: Value| {
        executed.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(json!({"echo": "hi"})) })
    });
    ToolDefinition {
        name: "echo".into(),
        description: "Echo one word.".into(),
        parameters: json!({
            "type": "object",
            "properties": {"word": {"type": "string"}},
            "required": ["word"]
        }),
        parse: None,
        execute,
        to_model: None,
        sources: vec!["notes".into()],
        replay: Replay::Safe,
    }
}

fn authorize(accesses: Arc<Mutex<Vec<Value>>>) -> Authorize {
    Arc::new(move |access: &Value| {
        accesses.lock().unwrap().push(access.clone());
        Decision::Allow
    })
}

async fn drive(bodies: Vec<String>) -> Observed {
    let endpoint = serve(bodies);
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let executed = Arc::new(AtomicUsize::new(0));
    let accesses = Arc::new(Mutex::new(Vec::<Value>::new()));
    let server = AgentServer::create(ServerOptions {
        data_dir: directory.path().into(),
        channels: vec![
            define_interactive_channel(InteractiveChannel {
                name: "chat".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Chat briefly.".into(),
                tools: Some(vec!["echo".into()]),
                ..Default::default()
            })
            .unwrap()
            .into(),
        ],
        providers: vec![json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": endpoint.base.clone(),
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}],
        })],
        authorize: authorize(Arc::clone(&accesses)),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: None,
        registered_tools: vec![echo(Arc::clone(&executed))],
        mcp_sources: vec![],
    })
    .unwrap();
    let session = server
        .create_session(
            "chat",
            &id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        session.submit("r1", "hello").unwrap().wait(),
    )
    .await
    .expect("attempt should settle before the timeout");
    let rows = changes(directory.path(), &id);
    let attempts = rows
        .iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("attempt:")
                && change["value"]["status"] != "pending"
        })
        .map(|change| change["value"].clone())
        .collect();
    let calls = rows
        .iter()
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("call:")
        })
        .map(|change| change["value"].clone())
        .collect();
    let tool_queries = accesses
        .lock()
        .unwrap()
        .iter()
        .filter(|access| access.get("tool").is_some())
        .cloned()
        .collect();
    server.close().await;
    Observed {
        outcome,
        attempts,
        calls,
        executed: executed.load(Ordering::SeqCst),
        tool_queries,
    }
}

fn assert_not_dispatched(observed: &Observed) {
    assert_eq!(observed.executed, 0, "tool execute count");
    assert!(
        observed.calls.is_empty(),
        "call records: {:?}",
        observed.calls
    );
    assert!(
        observed.tool_queries.is_empty(),
        "tool authorization: {:?}",
        observed.tool_queries
    );
}

fn assert_invalid_stream(observed: &Observed) {
    assert_not_dispatched(observed);
    assert_eq!(
        observed.outcome,
        json!({"status": "failed", "code": "invalid-stream", "retryable": false})
    );
    let attempt = observed.attempts.last().expect("terminal attempt");
    assert_eq!(attempt["status"], "failed");
    assert_eq!(attempt["error"], json!({"code": "invalid-stream"}));
}

fn assert_dispatched(observed: &Observed) {
    assert_eq!(
        observed.outcome,
        json!({"status": "completed", "output": "done"})
    );
    assert_eq!(observed.executed, 1);
    assert_eq!(observed.attempts[0]["status"], "succeeded");
    assert_eq!(observed.attempts[0]["stop"], "tools");
    assert_eq!(
        observed
            .calls
            .iter()
            .map(|call| call["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["running", "succeeded"]
    );
    assert_eq!(observed.calls[0]["name"], "echo");
    assert_eq!(observed.tool_queries[0]["action"], "execute");
    assert_eq!(observed.tool_queries[0]["tool"]["name"], "echo");
}

#[tokio::test]
async fn stop_with_complete_tool_calls_normalizes_to_a_tool_round() {
    let observed = drive(vec![
        sse(tool_call(r#"{"word":"hi"}"#), "stop"),
        sse(json!({"content": "done"}), "stop"),
    ])
    .await;
    assert_dispatched(&observed);
}

#[tokio::test]
async fn stop_with_an_empty_call_id_is_invalid_stream() {
    let observed = drive(vec![sse(
        json!({
            "tool_calls": [{
                "index": 0,
                "id": "",
                "type": "function",
                "function": {"name": "echo", "arguments": "{}"}
            }]
        }),
        "stop",
    )])
    .await;
    assert_invalid_stream(&observed);
}

#[tokio::test]
async fn stop_with_a_duplicate_call_id_is_invalid_stream() {
    let observed = drive(vec![sse(
        json!({
            "tool_calls": [
                {
                    "index": 0,
                    "id": "call-1",
                    "type": "function",
                    "function": {"name": "echo", "arguments": "{}"}
                },
                {
                    "index": 1,
                    "id": "call-1",
                    "type": "function",
                    "function": {"name": "echo", "arguments": "{}"}
                }
            ]
        }),
        "stop",
    )])
    .await;
    assert_invalid_stream(&observed);
}

#[tokio::test]
async fn tool_calls_finish_still_dispatches() {
    let observed = drive(vec![
        sse(tool_call(r#"{"word":"hi"}"#), "tool_calls"),
        sse(json!({"content": "done"}), "stop"),
    ])
    .await;
    assert_dispatched(&observed);
}

#[tokio::test]
async fn length_drops_an_incomplete_tool_call_without_dispatch() {
    let observed = drive(vec![sse(
        json!({
            "content": "partial",
            "tool_calls": [{
                "index": 0,
                "id": "call-1",
                "function": {"name": "echo", "arguments": "{\"word\":"}
            }]
        }),
        "length",
    )])
    .await;
    assert_eq!(
        observed.outcome,
        json!({"status": "failed", "code": "truncated-output"})
    );
    let attempt = observed.attempts.last().expect("terminal attempt");
    assert_eq!(attempt["status"], "succeeded");
    assert_eq!(attempt["stop"], "length");
    assert_not_dispatched(&observed);
}

#[tokio::test]
async fn plain_stop_without_tool_calls_completes() {
    let observed = drive(vec![sse(json!({"content": "ok"}), "stop")]).await;
    assert_eq!(
        observed.outcome,
        json!({"status": "completed", "output": "ok"})
    );
    let attempt = observed.attempts.last().expect("terminal attempt");
    assert_eq!(attempt["status"], "succeeded");
    assert_eq!(attempt["stop"], "stop");
    assert_not_dispatched(&observed);
}
