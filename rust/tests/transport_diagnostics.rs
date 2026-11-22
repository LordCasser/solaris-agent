//! 默认 stderr 上的 transport 归因。
//!
//! seam 是 crate 私有的(crate 根导出面不变),替换与 panic 在
//! [`../src/llm/transport_diagnostics.rs`] 的模块测试里。这里走真实
//! `AgentServer` 和默认 Chat Completions,确认进程 stderr 恰好一行,
//! 以及 attempt / 终态分类不被这行改写。

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::LazyLock;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Decision, GenerationChannel, ServerOptions, define_generation_channel,
};

const LEAK: &str = "provider-key-fragment-not-real";
const BODY: &str = "LEAK-upstream-body";
const SOURCES: [&str; 7] = [
    "send-exception",
    "http-response-5xx",
    "sse-error-token",
    "sse-embedded-status",
    "non-sse-error-token",
    "non-sse-embedded-status",
    "stream-read-exception",
];

static STDERR_GATE: LazyLock<tokio::sync::Mutex<()>> =
    LazyLock::new(|| tokio::sync::Mutex::new(()));

struct Reply {
    status: u16,
    content_type: &'static str,
    body: Vec<u8>,
}

struct Endpoint {
    base: String,
    worker: Option<std::thread::JoinHandle<()>>,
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
    let worker = std::thread::spawn(move || {
        let started = Instant::now();
        let mut socket = loop {
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if started.elapsed() > Duration::from_secs(30) {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(_) => return,
            }
        };
        let _ = socket.set_nonblocking(false);
        let _ = socket.set_read_timeout(Some(Duration::from_secs(10)));
        let _ = socket.set_write_timeout(Some(Duration::from_secs(10)));
        let mut bytes = Vec::new();
        loop {
            let mut buffer = [0_u8; 8192];
            match socket.read(&mut buffer) {
                Ok(0) | Err(_) => return,
                Ok(count) => bytes.extend_from_slice(&buffer[..count]),
            }
            if bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                break;
            }
        }
        let head = format!(
            "HTTP/1.1 {} X\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            reply.status,
            reply.content_type,
            reply.body.len()
        );
        let _ = socket.write_all(head.as_bytes());
        let _ = socket.write_all(&reply.body);
    });
    Endpoint {
        base,
        worker: Some(worker),
    }
}

struct StderrPipe {
    saved: i32,
    read: i32,
}

impl StderrPipe {
    fn install() -> Self {
        let mut fds = [0_i32; 2];
        assert_eq!(unsafe { pipe(fds.as_mut_ptr()) }, 0);
        let saved = unsafe { dup(2) };
        assert!(saved >= 0);
        assert_eq!(unsafe { dup2(fds[1], 2) }, 2);
        unsafe { close(fds[1]) };
        Self {
            saved,
            read: fds[0],
        }
    }

    fn lines(&self) -> Vec<String> {
        let mut out = Vec::new();
        let mut buf = [0_u8; 4096];
        loop {
            let mut pollfd = PollFd {
                fd: self.read,
                events: 1,
                revents: 0,
            };
            let ready = unsafe { poll(&mut pollfd, 1, 0) };
            if ready <= 0 || pollfd.revents & 1 == 0 {
                break;
            }
            let count = unsafe { read(self.read, buf.as_mut_ptr().cast(), buf.len()) };
            if count <= 0 {
                break;
            }
            out.extend_from_slice(&buf[..count as usize]);
        }
        String::from_utf8_lossy(&out)
            .lines()
            .filter(|line| line.contains("\"source\""))
            .map(str::to_owned)
            .collect()
    }
}

impl Drop for StderrPipe {
    fn drop(&mut self) {
        unsafe {
            dup2(self.saved, 2);
            close(self.saved);
            close(self.read);
        }
    }
}

#[repr(C)]
struct PollFd {
    fd: i32,
    events: i16,
    revents: i16,
}

unsafe extern "C" {
    unsafe fn pipe(fds: *mut i32) -> i32;
    unsafe fn dup(fd: i32) -> i32;
    unsafe fn dup2(old: i32, new: i32) -> i32;
    unsafe fn close(fd: i32) -> i32;
    unsafe fn read(fd: i32, buf: *mut std::ffi::c_void, count: usize) -> isize;
    unsafe fn poll(fds: *mut PollFd, nfds: u32, timeout: i32) -> i32;
}

fn assert_clean(line: &str, event: &Value) {
    assert!(line.len() <= 256, "{line}");
    assert!(!line.contains('\n'));
    assert!(SOURCES.contains(&event["source"].as_str().unwrap_or("")));
    let elapsed = event["elapsedMs"].as_u64().expect("elapsed");
    assert!(elapsed < 60_000, "{line}");
    if let Some(status) = event.get("status") {
        let status = status.as_u64().expect("status");
        assert!((500..=599).contains(&status), "{line}");
        assert!(matches!(
            event["source"].as_str(),
            Some("http-response-5xx" | "sse-embedded-status" | "non-sse-embedded-status")
        ));
    }
    for item in [
        LEAK,
        BODY,
        "authorization",
        "x-api-key",
        "127.0.0.1",
        "chat/completions",
        "http://",
        "https://",
        "Bearer",
        "server_error",
        "overloaded_error",
        "reqwest",
        "hyper",
    ] {
        assert!(!line.contains(item), "{item} in {line}");
    }
}

async fn drive(
    reply: Option<Reply>,
    base_override: Option<String>,
) -> (Value, String, Vec<String>) {
    let _gate = STDERR_GATE.lock().await;
    let endpoint = reply.map(serve);
    let base = base_override.unwrap_or_else(|| endpoint.as_ref().unwrap().base.clone());
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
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
            "baseUrl": base,
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}],
        })],
        authorize: std::sync::Arc::new(|_| Decision::Allow),
        resolve_credential: std::sync::Arc::new(|_, _| Ok(LEAK.into())),
        protocol: None,
        registered_tools: vec![],
        mcp_sources: vec![],
    })
    .unwrap();
    let session = server
        .create_session(
            "gen",
            &id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    let pipe = StderrPipe::install();
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        session.submit("r1", "hello").unwrap().wait(),
    )
    .await
    .expect("submission settles");
    let lines = pipe.lines();
    drop(pipe);
    server.close().await;
    let journal =
        std::fs::read_to_string(directory.path().join("gen").join(format!("{id}.jsonl"))).unwrap();
    (outcome, journal, lines)
}

fn one_line(lines: &[String]) -> Value {
    assert_eq!(lines.len(), 1, "{lines:?}");
    let event: Value = serde_json::from_str(&lines[0]).expect(&lines[0]);
    assert_clean(&lines[0], &event);
    event
}

fn assert_transport_record(outcome: &Value, journal: &str) {
    assert_eq!(
        outcome,
        &json!({"status": "failed", "code": "transport", "retryable": true})
    );
    assert!(
        journal.contains("\"code\":\"transport\"") || journal.contains("\"code\": \"transport\"")
    );
    assert!(!journal.contains("send-exception"));
    assert!(!journal.contains("http-response-5xx"));
    assert!(!journal.contains("sse-error-token"));
    assert!(!journal.contains("sse-embedded-status"));
    assert!(!journal.contains("non-sse-error-token"));
    assert!(!journal.contains("non-sse-embedded-status"));
    assert!(!journal.contains("stream-read-exception"));
    assert!(
        !journal.contains(LEAK),
        "credential or body leaked into the journal"
    );
    assert!(!journal.contains(BODY));
}

#[tokio::test]
async fn a_refused_send_writes_one_stderr_line() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let refused = format!("http://{}/v1", listener.local_addr().unwrap());
    drop(listener);
    let (outcome, journal, lines) = drive(None, Some(refused)).await;
    assert_transport_record(&outcome, &journal);
    let event = one_line(&lines);
    assert_eq!(event["source"], "send-exception");
    assert!(event.get("bytes").is_none());
    assert!(event.get("status").is_none());
}

#[tokio::test]
async fn http_503_writes_the_real_status_and_ignores_the_body() {
    let body = json!({"error": {"code": "server_error", "message": format!("{BODY} {LEAK}")}})
        .to_string()
        .into_bytes();
    let (outcome, journal, lines) = drive(
        Some(Reply {
            status: 503,
            content_type: "application/json",
            body,
        }),
        None,
    )
    .await;
    assert_transport_record(&outcome, &journal);
    let event = one_line(&lines);
    assert_eq!(event["source"], "http-response-5xx");
    assert_eq!(event["status"], 503);
    assert!(event.get("bytes").is_none());
}

#[tokio::test]
async fn an_sse_transport_token_is_one_line() {
    let frame = format!(
        "data: {}\n\n",
        json!({"error": {"type": "overloaded_error", "message": format!("{BODY} {LEAK}")}})
    );
    let (outcome, journal, lines) = drive(
        Some(Reply {
            status: 200,
            content_type: "text/event-stream",
            body: frame.into_bytes(),
        }),
        None,
    )
    .await;
    assert_transport_record(&outcome, &journal);
    let event = one_line(&lines);
    assert_eq!(event["source"], "sse-error-token");
    assert!(event.get("status").is_none());
    assert!(event["bytes"].as_u64().unwrap() > 0);
}

#[tokio::test]
async fn a_short_read_is_one_stream_read_line() {
    let mut frame = b"data: ".to_vec();
    frame.extend_from_slice(LEAK.as_bytes());
    frame.push(0xff);
    frame.extend_from_slice(b"\n\n");
    let (outcome, journal, lines) = drive(
        Some(Reply {
            status: 200,
            content_type: "text/event-stream",
            body: frame,
        }),
        None,
    )
    .await;
    assert_transport_record(&outcome, &journal);
    let event = one_line(&lines);
    assert_eq!(event["source"], "stream-read-exception");
    assert!(event.get("status").is_none());
    assert!(event["bytes"].as_u64().unwrap() > 0);
}

#[tokio::test]
async fn a_non_sse_server_error_is_one_line() {
    let body = json!({"error": {"type": "server_error", "message": format!("{BODY} {LEAK}")}})
        .to_string()
        .into_bytes();
    let (outcome, journal, lines) = drive(
        Some(Reply {
            status: 200,
            content_type: "application/json",
            body,
        }),
        None,
    )
    .await;
    assert_transport_record(&outcome, &journal);
    let event = one_line(&lines);
    assert_eq!(event["source"], "non-sse-error-token");
    assert!(event.get("status").is_none());
    assert!(event["bytes"].as_u64().unwrap() > 0);
}

#[tokio::test]
async fn embedded_status_is_not_recorded_as_the_http_status() {
    let frame = format!(
        "data: {}\n\n",
        json!({"error": {"code": 503, "message": format!("{BODY} {LEAK}")}})
    );
    let (outcome, journal, lines) = drive(
        Some(Reply {
            status: 200,
            content_type: "text/event-stream",
            body: frame.into_bytes(),
        }),
        None,
    )
    .await;
    assert_transport_record(&outcome, &journal);
    let event = one_line(&lines);
    assert_eq!(event["source"], "sse-embedded-status");
    assert_eq!(event["status"], 503);

    let body = json!({"error": {"code": 503, "message": format!("{BODY} {LEAK}")}})
        .to_string()
        .into_bytes();
    let (outcome, journal, lines) = drive(
        Some(Reply {
            status: 200,
            content_type: "application/json",
            body,
        }),
        None,
    )
    .await;
    assert_transport_record(&outcome, &journal);
    let event = one_line(&lines);
    assert_eq!(event["source"], "non-sse-embedded-status");
    assert_eq!(event["status"], 503);
}

#[tokio::test]
async fn a_context_overflow_5xx_does_not_write_a_transport_line() {
    let _gate = STDERR_GATE.lock().await;
    let body =
        json!({"error": {"code": "context_length_exceeded", "message": format!("{BODY} {LEAK}")}})
            .to_string()
            .into_bytes();
    let endpoint = serve(Reply {
        status: 500,
        content_type: "application/json",
        body,
    });
    let directory = tempfile::tempdir().unwrap();
    let id = uuid::Uuid::new_v4().to_string();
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
            "baseUrl": endpoint.base,
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}],
        })],
        authorize: std::sync::Arc::new(|_| Decision::Allow),
        resolve_credential: std::sync::Arc::new(|_, _| Ok(LEAK.into())),
        protocol: None,
        registered_tools: vec![],
        mcp_sources: vec![],
    })
    .unwrap();
    let session = server
        .create_session(
            "gen",
            &id,
            json!({"namespace": "test", "id": "alice"}),
            None,
        )
        .await
        .unwrap();
    let pipe = StderrPipe::install();
    let outcome = session.submit("r1", "hello").unwrap().wait().await;
    assert_eq!(
        outcome,
        json!({"status": "failed", "code": "context-overflow", "retryable": false})
    );
    assert!(pipe.lines().is_empty(), "{:?}", pipe.lines());
    server.close().await;
}

#[test]
fn the_crate_root_does_not_export_the_seam() {
    let root = include_str!("../src/lib.rs");
    assert!(!root.contains("install_transport_diagnostics"));
    assert!(!root.contains("TransportDiagnostic"));
    assert!(!root.contains("transport_diagnostics"));
    let llm = include_str!("../src/llm.rs");
    assert!(llm.contains("mod transport_diagnostics"));
    assert!(!llm.contains("pub use transport_diagnostics"));
    assert!(!llm.contains("install_transport_diagnostics"));
}
