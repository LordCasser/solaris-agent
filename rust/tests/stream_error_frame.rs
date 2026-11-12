//! SSE 流内 `error` 帧的公开稳定码与整帧失败。
//!
//! 经真实 `AgentServer`（默认 Chat Completions 协议，不注入替身）驱动本地
//! SSE。协议错误的 `retryable` 与 `details` 不进入服务终态（attempt 只记
//! code），那两项、有界诊断和 512 字节截断由
//! [`../src/llm/chat_completions.rs`](../src/llm/chat_completions.rs) 的
//! `stream_error_frame` 单元测试在协议错误上验；这里验公开可见的稳定码、
//! 正文不泄露，以及同帧 `error`+`choices` 时此前已交出的 usage 保留。

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Decision, GenerationChannel, ServerOptions, define_generation_channel,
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

fn serve(body: String) -> Endpoint {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}/v1", listener.local_addr().unwrap());
    listener.set_nonblocking(true).unwrap();
    let worker = thread::spawn(move || {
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
    });
    Endpoint {
        base,
        worker: Some(worker),
    }
}

fn sse(payload: Value) -> String {
    format!("data: {}\n\n", serde_json::to_string(&payload).unwrap())
}

fn terminal_attempt(dir: &std::path::Path, session_id: &str) -> Value {
    let path = dir.join("gen").join(format!("{session_id}.jsonl"));
    let text = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{path:?}: {error}"));
    let mut found = None;
    for line in text.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        for change in row["changes"].as_array().unwrap() {
            let id = change["id"].as_str().unwrap_or_default();
            if id.starts_with("attempt:") && change["value"]["status"] != "pending" {
                found = Some(change["value"].clone());
            }
        }
    }
    found.expect("terminal attempt")
}

async fn drive(frames: Vec<Value>) -> (Value, Value) {
    let body = frames.into_iter().map(sse).collect::<String>();
    let endpoint = serve(body);
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let model = json!({"id":"text","contextTokens":8192,"maxOutputTokens":128});
    let server = AgentServer::create(ServerOptions {
        data_dir: directory.path().into(),
        channels: vec![
            define_generation_channel(GenerationChannel {
                name: "gen".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Answer".into(),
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
            "models": [model],
        })],
        authorize: Arc::new(|_| Decision::Allow),
        resolve_credential: Arc::new(|_, _| Ok("secret".into())),
        protocol: None,
        registered_tools: vec![],
        mcp_sources: vec![],
    })
    .unwrap();
    let session = server
        .create_session("gen", &id, json!({"namespace":"test","id":"alice"}), None)
        .await
        .unwrap();
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        session.submit("r1", "hello").unwrap().wait(),
    )
    .await
    .expect("error frame should settle before the timeout");
    let attempt = terminal_attempt(directory.path(), &id);
    server.close().await;
    (outcome, attempt)
}

/// 公开失败面上的重试分类按 code 派生(`core::surface::views` 是唯一所有者);
/// 本文件只确认这些协议码都有分类,表本身由那里的枚举测试守住。
fn retryable(code: &str) -> bool {
    matches!(code, "transport" | "rate-limit" | "incomplete-stream")
}

/// 失败终态的公开形状:code、派生的 retryable,以及(仅当帧自报了合法
/// `error.type` 且码落在 `model-error` 时)token-only 的 `details`。
fn assert_failed(outcome: &Value, attempt: &Value, code: &str, upstream: Option<&str>) {
    let mut expected = json!({"status":"failed","code":code,"retryable":retryable(code)});
    let mut error = json!({"code":code});
    if let Some(token) = upstream {
        let details = json!({"upstream": {"type": token}});
        expected["details"] = details.clone();
        error["details"] = details;
    }
    assert_eq!(outcome, &expected);
    assert_eq!(attempt["status"], "failed");
    assert_eq!(attempt["error"], error);
}

#[tokio::test]
async fn the_gateway_frame_is_a_model_error_without_its_prose() {
    let (outcome, attempt) = drive(vec![json!({
        "error": {
            "message": "OpenCode Go: an empty reply, budget spent on reasoning",
            "type": "api_error"
        }
    })])
    .await;
    assert_failed(&outcome, &attempt, "model-error", Some("api_error"));
    assert!(!outcome.to_string().contains("spent on reasoning"));
}

#[tokio::test]
async fn prose_does_not_change_the_stable_code() {
    for message in ["do not retry", "try again shortly"] {
        let (outcome, attempt) = drive(vec![json!({
            "error": {"type":"api_error","message":message}
        })])
        .await;
        assert_failed(&outcome, &attempt, "model-error", Some("api_error"));
        assert!(!outcome.to_string().contains(message));
    }
}

#[tokio::test]
async fn known_tokens_keep_their_buckets() {
    let cases = [
        ("server_error", "transport"),
        ("rate_limit", "rate-limit"),
        ("context_length_exceeded", "context-overflow"),
        ("authentication_error", "model-auth"),
    ];
    for (token, code) in cases {
        let (outcome, attempt) = drive(vec![json!({
            "error": {"type":token,"message":"nope"}
        })])
        .await;
        assert_failed(&outcome, &attempt, code, None);
    }
}

#[tokio::test]
async fn an_unknown_or_illegal_token_is_a_model_error() {
    for (token, kept) in [("weird_error", Some("weird_error")), ("weird error", None)] {
        let (outcome, attempt) = drive(vec![json!({
            "error": {"type":token,"message":"boom"}
        })])
        .await;
        assert_failed(&outcome, &attempt, "model-error", kept);
        assert!(!outcome.to_string().contains("boom"));
    }
}

#[tokio::test]
async fn a_non_object_or_empty_error_is_a_model_error() {
    for error in [json!("text"), json!([]), json!({})] {
        let (outcome, attempt) = drive(vec![json!({"error": &error})]).await;
        assert_failed(&outcome, &attempt, "model-error", None);
    }
}

#[tokio::test]
async fn an_error_frame_with_choices_fails_the_frame_and_keeps_earlier_usage() {
    let usage = json!({"choices":[],"usage":{"prompt_tokens":9,"completion_tokens":4}});
    // 模型语义上限是 min(128, 8192) × 4 = 512 字节。前缀 400 字节合法;
    // 错误帧自己的 400 字节若先计入语义预算,会先报 model-output-too-large。
    let prefix = json!({"choices":[{
        "index": 0,
        "delta": {"content":"a".repeat(400)},
        "finish_reason": null
    }]});
    let failure = json!({
        "error": {"type":"api_error","message":"budget spent"},
        "choices": [{
            "index": 0,
            "delta": {"content":"LEAKED".to_owned() + &"b".repeat(394)},
            "finish_reason": null
        }]
    });
    let (outcome, attempt) = drive(vec![usage, prefix, failure]).await;
    assert_failed(&outcome, &attempt, "model-error", Some("api_error"));
    assert_eq!(attempt["usage"], json!({"input":9,"output":4}));
    assert!(attempt.get("text").is_none());
    assert!(attempt.get("blocks").is_none());
    assert!(!outcome.to_string().contains("LEAKED"));
}
