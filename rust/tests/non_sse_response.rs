//! 2xx 但不是 `text/event-stream` 的响应体按上游错误分类，不再一律 `invalid-stream`。
//!
//! 经真实 `AgentServer`（默认 Chat Completions 协议，不注入替身）驱动本地 HTTP，
//! 基准是 `python/tests/test_non_sse_response.py`。`retryable` 与 `details` 在
//! 服务入口不可见（attempt 只记 code），那两项由
//! [`../src/llm/chat_completions.rs`](../src/llm/chat_completions.rs) 的单元测试在
//! 协议错误上验；这里验公开可见的稳定码。
//!
//! 有界读取用「只写出前 64KiB+1 字节、剩下的不发」的服务器证明：想读完整个响应
//! 的客户端会卡在这里直到超时，只读有界前缀的客户端会先断开连接。

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Decision, GenerationChannel, ServerOptions, define_generation_channel,
};

const LIMIT: usize = 64 * 1024;

struct Reply {
    status: u16,
    content_type: &'static str,
    body: Vec<u8>,
    /// 只写出该前缀后等客户端断开；`None` 时写完整 body。
    pause_after: Option<usize>,
}

struct Endpoint {
    base: String,
    worker: Option<thread::JoinHandle<bool>>,
}

impl Endpoint {
    /// 客户端在响应体写完之前断开连接，即没有越过读上限继续读。
    fn closed_before_the_end(mut self) -> bool {
        self.worker
            .take()
            .is_some_and(|worker| worker.join().unwrap_or(false))
    }
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn serve(reply: Reply) -> Endpoint {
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
                        return false;
                    }
                    thread::sleep(Duration::from_millis(5));
                }
                Err(_) => return false,
            }
        };
        let _ = socket.set_nonblocking(false);
        let _ = socket.set_read_timeout(Some(Duration::from_secs(10)));
        let _ = socket.set_write_timeout(Some(Duration::from_secs(10)));
        read_request(&mut socket);
        let boundary = match reply.pause_after {
            Some(boundary) => boundary.min(reply.body.len()),
            None => reply.body.len(),
        };
        let head = format!(
            "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            reply.status,
            if (200..300).contains(&reply.status) {
                "OK"
            } else {
                "ERR"
            },
            reply.content_type,
            reply.body.len()
        );
        if socket.write_all(head.as_bytes()).is_err()
            || socket.write_all(&reply.body[..boundary]).is_err()
        {
            return false;
        }
        if reply.pause_after.is_none() {
            return false;
        }
        // 剩下的字节不再发送：读整个响应的客户端会等到超时，只读有界前缀的
        // 客户端会先关闭连接。
        let _ = socket.set_read_timeout(Some(Duration::from_millis(100)));
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut scratch = [0u8; 64];
        while Instant::now() < deadline {
            match socket.read(&mut scratch) {
                Ok(0) => return true,
                Ok(_) => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                    ) => {}
                Err(_) => return true,
            }
        }
        false
    });
    Endpoint {
        base,
        worker: Some(worker),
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

fn sse(payload: Value) -> String {
    format!("data: {}\n\n", serde_json::to_string(&payload).unwrap())
}

fn stream_body() -> Vec<u8> {
    let delta = json!({"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":null}]});
    let finish = json!({"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]});
    format!("{}{}data: [DONE]\n\n", sse(delta), sse(finish)).into_bytes()
}

async fn drive(reply: Reply) -> (Value, Value, Endpoint) {
    let endpoint = serve(reply);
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
    .expect("有界读取应当返回,而不是等剩余的响应体");
    let attempt = terminal_attempt(directory.path(), &id);
    server.close().await;
    (outcome, attempt, endpoint)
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

/// 公开失败面上的重试分类按 code 派生(`core::surface::views` 是唯一所有者);
/// 本文件只确认这些协议码都有分类,表本身由那里的枚举测试守住。
fn retryable(code: &str) -> bool {
    matches!(code, "transport" | "rate-limit" | "incomplete-stream")
}

/// 2xx 非 SSE 的诊断(`{status, code?}`)是私有协议状态,不落盘,所以失败
/// attempt 与终态都只有 code 与派生的 retryable。
fn failed(code: &str) -> Value {
    json!({"status":"failed","code":code,"retryable":retryable(code)})
}

fn assert_failed(outcome: &Value, attempt: &Value, code: &str) {
    assert_eq!(outcome, &failed(code));
    assert_eq!(attempt["status"], "failed");
    assert_eq!(attempt["error"], json!({"code":code}));
}

#[tokio::test]
async fn a_rate_limit_code_on_a_200_body_uses_the_retryable_bucket() {
    let (outcome, attempt, _endpoint) = drive(Reply {
        status: 200,
        content_type: "application/json",
        body: br#"{"error":{"code":"rate_limit_exceeded"}}"#.to_vec(),
        pause_after: None,
    })
    .await;
    assert_failed(&outcome, &attempt, "rate-limit");
}

#[tokio::test]
async fn an_invalid_request_type_on_a_200_body_is_a_request_failure() {
    let (outcome, attempt, _endpoint) = drive(Reply {
        status: 200,
        content_type: "application/json",
        body: json!({
            "error": {"type": "invalid_request_error", "message": "sk-LEAK-MESSAGE"}
        })
        .to_string()
        .into_bytes(),
        pause_after: None,
    })
    .await;
    assert_failed(&outcome, &attempt, "invalid-request");
    assert!(!outcome.to_string().contains("sk-LEAK"));
}

#[tokio::test]
async fn an_api_error_on_a_200_body_is_unretryable_model_error() {
    let (outcome, attempt, _endpoint) = drive(Reply {
        status: 200,
        content_type: "application/json",
        body: json!({
            "error": {"type": "api_error", "message": "sk-LEAK-MESSAGE"}
        })
        .to_string()
        .into_bytes(),
        pause_after: None,
    })
    .await;
    // 流内帧与本路径共用词表:`api_error` 不再进入可重试的 transport。
    assert_failed(&outcome, &attempt, "model-error");
    assert!(!outcome.to_string().contains("sk-LEAK"));
}

#[tokio::test]
async fn an_unknown_token_on_a_200_body_stays_invalid_request() {
    let (outcome, attempt, _endpoint) = drive(Reply {
        status: 200,
        content_type: "application/json",
        body: json!({
            "error": {"type": "weird_error", "message": "sk-LEAK-MESSAGE"}
        })
        .to_string()
        .into_bytes(),
        pause_after: None,
    })
    .await;
    // 流内的未命中是 model-error;非 SSE 的未命中落点保持 invalid-request。
    assert_failed(&outcome, &attempt, "invalid-request");
    assert!(!outcome.to_string().contains("sk-LEAK"));
}

#[tokio::test]
async fn a_body_that_is_not_an_error_object_stays_invalid_stream() {
    let bodies: [&[u8]; 4] = [
        b"not-json",
        br#"{"choices":[]}"#,
        br#"{"error":"see sk-LEAK-PROSE"}"#,
        br#"{"code":"concurrency_exceeded","message":"sk-LEAK-FLAT"}"#,
    ];
    for body in bodies {
        let (outcome, attempt, _endpoint) = drive(Reply {
            status: 200,
            content_type: "application/json",
            body: body.to_vec(),
            pause_after: None,
        })
        .await;
        assert_failed(&outcome, &attempt, "invalid-stream");
        let text = outcome.to_string();
        assert!(!text.contains("sk-LEAK"), "{text}");
        assert!(!text.contains("concurrency_exceeded"), "{text}");
    }
}

#[tokio::test]
async fn an_oversized_body_is_read_only_up_to_the_bound() {
    let marker = b"MARKER-SECRET-TAIL";
    let mut body = vec![b'Z'; LIMIT + 1];
    body.extend_from_slice(marker);
    body.resize(LIMIT + 1 + marker.len() + 256 * 1024, b'Z');
    let (outcome, attempt, endpoint) = drive(Reply {
        status: 200,
        content_type: "application/json",
        body,
        pause_after: Some(LIMIT + 1),
    })
    .await;
    assert_failed(&outcome, &attempt, "invalid-stream");
    assert!(!outcome.to_string().contains("MARKER"));
    assert!(
        endpoint.closed_before_the_end(),
        "客户端应当在读上限处停止,不再等剩余响应体"
    );
}

#[tokio::test]
async fn an_error_object_inside_the_bound_is_classified_and_the_tail_dropped() {
    let marker = b"MARKER-SECRET-TAIL";
    let mut body = br#"{"error":{"code":"rate_limit_exceeded"}}"#.to_vec();
    body.extend_from_slice(marker);
    body.resize(LIMIT + 1024, b'Z');
    let (outcome, attempt, endpoint) = drive(Reply {
        status: 200,
        content_type: "application/json",
        body,
        pause_after: Some(LIMIT + 1),
    })
    .await;
    assert_failed(&outcome, &attempt, "rate-limit");
    assert!(!outcome.to_string().contains("MARKER"));
    assert!(endpoint.closed_before_the_end());
}

#[tokio::test]
async fn a_successful_sse_stream_is_unchanged() {
    for content_type in ["text/event-stream", "text/event-stream; charset=utf-8"] {
        let (outcome, attempt, _endpoint) = drive(Reply {
            status: 200,
            content_type,
            body: stream_body(),
            pause_after: None,
        })
        .await;
        assert_eq!(outcome["status"], "completed", "{content_type}");
        assert_eq!(outcome["output"], "ok", "{content_type}");
        assert_eq!(attempt["status"], "succeeded", "{content_type}");
    }
}

#[tokio::test]
async fn non_2xx_classification_is_unchanged() {
    let cases: [(u16, &[u8], &str); 7] = [
        (
            429,
            br#"{"error":{"code":"rate_limit_exceeded"}}"#,
            "rate-limit",
        ),
        (
            429,
            br#"{"error":{"type":"invalid_request_error"}}"#,
            "rate-limit",
        ),
        (
            401,
            br#"{"error":{"code":"rate_limit_exceeded"}}"#,
            "model-auth",
        ),
        (
            429,
            br#"{"error":{"code":"context_length_exceeded"}}"#,
            "context-overflow",
        ),
        (
            400,
            br#"{"error":{"code":"context_length_exceeded"}}"#,
            "context-overflow",
        ),
        (500, b"nope", "transport"),
        (
            400,
            br#"{"error":{"type":"invalid_request_error"}}"#,
            "invalid-request",
        ),
    ];
    for (status, body, code) in cases {
        let (outcome, attempt, _endpoint) = drive(Reply {
            status,
            content_type: "application/json",
            body: body.to_vec(),
            pause_after: None,
        })
        .await;
        assert_failed(&outcome, &attempt, code);
    }
}
