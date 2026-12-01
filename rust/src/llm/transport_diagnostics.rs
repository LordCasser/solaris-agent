//! `transport` 失败的进程内归因。
//!
//! 协议把多条原因收成同一个 `transport`。每条实际归并写一行有界 JSON,
//! 让宿主事后能分开它们。这不是 attempt、Journal,也不是 [`crate::errors::Error`]
//! 的字段:公开码和 `retryable` 仍是分类器原来的决定。
//!
//! 默认写 stderr(文件描述符 2,绕过测试框架的捕获)。[`install_transport_diagnostics`]
//! 替换这一进程级写入,`None` 恢复 stderr。crate 根不导出这个 seam。写入失败
//! 和 sink 的 panic 被吞掉,不改变正在抛出的失败。

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Instant;

/// 封闭七类。只有 `http-response-5xx` 是传输层真实 HTTP 5xx。
const SOURCES: [&str; 7] = [
    "send-exception",
    "http-response-5xx",
    "sse-error-token",
    "sse-embedded-status",
    "non-sse-error-token",
    "non-sse-embedded-status",
    "stream-read-exception",
];

/// `status` 只属于真实 HTTP 5xx 和两类内嵌数值状态。
const STATUS_SOURCES: [&str; 3] = [
    "http-response-5xx",
    "sse-embedded-status",
    "non-sse-embedded-status",
];

const DAY_MS: u64 = 86_400_000;
/// 协议自己的传输上限。跑飞的计数不能把事件撑大。
const MAX_COUNTED_BYTES: u64 = 64 * 1024 * 1024;
const MAX_LINE_BYTES: usize = 256;

/// 交给 sink 的事件。JSON 键是 `source` / `elapsedMs` / `bytes` / `status`。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TransportDiagnostic {
    pub source: &'static str,
    pub elapsed_ms: u64,
    pub bytes: Option<u64>,
    pub status: Option<u16>,
}

/// 调用方只能交这两个数。负值、越界和错误来源上的 `status` 在这里丢掉。
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct TransportExtra {
    pub bytes: Option<i64>,
    pub status: Option<i64>,
}

pub(crate) type TransportDiagnosticSink = Arc<dyn Fn(&TransportDiagnostic) + Send + Sync>;

static BUILT: AtomicU64 = AtomicU64::new(0);
static GLOBAL: LazyLock<Mutex<Option<TransportDiagnosticSink>>> =
    LazyLock::new(|| Mutex::new(None));

thread_local! {
    static LOCAL: std::cell::RefCell<Option<TransportDiagnosticSink>> =
        const { std::cell::RefCell::new(None) };
}

/// 替换 stderr 那一行,或用 `None` 恢复。不从 crate 根导出。
#[cfg(test)]
pub(crate) fn install_transport_diagnostics(next: Option<TransportDiagnosticSink>) {
    let mut guard = GLOBAL.lock().unwrap_or_else(|poison| poison.into_inner());
    *guard = next;
}

/// 实际交给 sink 的条数。被拒绝的来源不计。
#[cfg(test)]
pub(crate) fn transport_diagnostics_built() -> u64 {
    BUILT.load(Ordering::Relaxed)
}

fn thread_override() -> Option<TransportDiagnosticSink> {
    // 集成测试链接的是非 cfg(test) 构建,这条覆盖只在 crate 内测试里存在,
    // 用来避开并行用例抢同一个进程级 sink。生产路径永远是 None。
    #[cfg(test)]
    {
        LOCAL.with(|slot| slot.borrow().clone())
    }
    #[cfg(not(test))]
    {
        None
    }
}

fn capped_elapsed(delta_ms: u128) -> u64 {
    u64::try_from(delta_ms).unwrap_or(u64::MAX).min(DAY_MS)
}

fn elapsed_ms(started: Instant) -> u64 {
    capped_elapsed(
        Instant::now()
            .saturating_duration_since(started)
            .as_millis(),
    )
}

fn counted_bytes(value: Option<i64>) -> Option<u64> {
    let value = value?;
    if value < 0 {
        return None;
    }
    Some(
        u64::try_from(value)
            .unwrap_or(u64::MAX)
            .min(MAX_COUNTED_BYTES),
    )
}

fn counted_status(source: &str, value: Option<i64>) -> Option<u16> {
    if !STATUS_SOURCES.contains(&source) {
        return None;
    }
    let value = value?;
    u16::try_from(value)
        .ok()
        .filter(|status| (500..=599).contains(status))
}

/// 一条事件只有封闭来源和数字。`extra` 里的其它内容没有入口。
fn bound(source: &str, started: Instant, extra: TransportExtra) -> Option<TransportDiagnostic> {
    let source = SOURCES.into_iter().find(|label| *label == source)?;
    Some(TransportDiagnostic {
        source,
        elapsed_ms: elapsed_ms(started),
        bytes: counted_bytes(extra.bytes),
        status: counted_status(source, extra.status),
    })
}

fn encode(event: &TransportDiagnostic) -> Option<String> {
    let mut line = format!(
        "{{\"source\":\"{}\",\"elapsedMs\":{}",
        event.source, event.elapsed_ms
    );
    if let Some(bytes) = event.bytes {
        line.push_str(&format!(",\"bytes\":{bytes}"));
    }
    if let Some(status) = event.status {
        line.push_str(&format!(",\"status\":{status}"));
    }
    line.push('}');
    if line.len() > MAX_LINE_BYTES || line.bytes().any(|byte| byte == b'\n' || byte == b'\r') {
        return None;
    }
    Some(line)
}

fn write_fd(fd: i32, mut data: &[u8]) {
    while !data.is_empty() {
        let written = unsafe { write(fd, data.as_ptr().cast(), data.len()) };
        if written < 0 {
            let error = std::io::Error::last_os_error();
            if error.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return;
        }
        if written == 0 {
            return;
        }
        data = &data[written as usize..];
    }
}

unsafe extern "C" {
    unsafe fn write(fd: i32, buf: *const std::ffi::c_void, count: usize) -> isize;
}

fn write_stderr_line(line: &str) {
    let mut bytes = Vec::with_capacity(line.len() + 1);
    bytes.extend_from_slice(line.as_bytes());
    bytes.push(b'\n');
    write_fd(2, &bytes);
}

fn invoke(sink: TransportDiagnosticSink, event: &TransportDiagnostic) {
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sink(event)));
}

fn deliver(event: &TransportDiagnostic, line: &str) {
    if let Some(sink) = thread_override() {
        invoke(sink, event);
        return;
    }
    let global = GLOBAL
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .clone();
    if let Some(sink) = global {
        invoke(sink, event);
        return;
    }
    write_stderr_line(line);
}

/// 通知当前 sink。`source` 必须已经是七个标签之一;其它字符串整条丢弃。
pub(crate) fn emit_transport_diagnostic(source: &str, started: Instant, extra: TransportExtra) {
    let Some(event) = bound(source, started, extra) else {
        return;
    };
    let Some(line) = encode(&event) else {
        return;
    };
    BUILT.fetch_add(1, Ordering::Relaxed);
    deliver(&event, &line);
}

#[cfg(test)]
pub(crate) struct CapturedDiagnostics {
    events: Arc<Mutex<Vec<TransportDiagnostic>>>,
}

#[cfg(test)]
impl CapturedDiagnostics {
    pub(crate) fn install() -> Self {
        let events = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&events);
        LOCAL.with(|slot| {
            *slot.borrow_mut() = Some(Arc::new(move |event| {
                captured
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .push(event.clone());
            }));
        });
        Self { events }
    }

    pub(crate) fn events(&self) -> Vec<TransportDiagnostic> {
        self.events
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }
}

#[cfg(test)]
impl Drop for CapturedDiagnostics {
    fn drop(&mut self) {
        LOCAL.with(|slot| *slot.borrow_mut() = None);
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Read, Write};
    use std::net::{Shutdown, TcpListener};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use super::{
        CapturedDiagnostics, DAY_MS, LOCAL, MAX_COUNTED_BYTES, MAX_LINE_BYTES, SOURCES,
        TransportExtra, capped_elapsed, emit_transport_diagnostic, encode,
        install_transport_diagnostics, transport_diagnostics_built, write_fd,
    };

    const LEAK: &str = "provider-key-fragment-not-real";
    const BODY: &str = "LEAK-upstream-body";

    #[test]
    fn elapsed_bytes_and_status_stay_inside_the_closed_record() {
        assert_eq!(capped_elapsed(0), 0);
        assert_eq!(capped_elapsed(u128::from(DAY_MS) + 5), DAY_MS);
        assert_eq!(capped_elapsed(u128::MAX), DAY_MS);

        let capture = CapturedDiagnostics::install();
        let before = transport_diagnostics_built();
        emit_transport_diagnostic(
            &format!("read-exception:{LEAK}"),
            Instant::now(),
            TransportExtra {
                bytes: Some(3),
                status: Some(503),
            },
        );
        emit_transport_diagnostic(
            "not-a-source",
            Instant::now(),
            TransportExtra {
                bytes: Some(3),
                status: Some(503),
            },
        );
        emit_transport_diagnostic(
            "send-exception",
            Instant::now(),
            TransportExtra {
                bytes: Some(-4),
                status: Some(503),
            },
        );
        emit_transport_diagnostic(
            "non-sse-embedded-status",
            Instant::now(),
            TransportExtra {
                bytes: Some(i64::MAX),
                status: Some(599),
            },
        );
        emit_transport_diagnostic(
            "http-response-5xx",
            Instant::now(),
            TransportExtra {
                bytes: Some(8),
                status: Some(499),
            },
        );
        emit_transport_diagnostic(
            "http-response-5xx",
            Instant::now(),
            TransportExtra {
                bytes: Some(8),
                status: Some(600),
            },
        );
        let events = capture.events();
        assert!(transport_diagnostics_built() >= before + 4);
        assert_eq!(events.len(), 4, "{events:?}");
        assert_eq!(events[0].source, "send-exception");
        assert_eq!(events[0].bytes, None);
        assert_eq!(events[0].status, None);
        assert_eq!(events[1].source, "non-sse-embedded-status");
        assert_eq!(events[1].bytes, Some(MAX_COUNTED_BYTES));
        assert_eq!(events[1].status, Some(599));
        assert_eq!(events[2].status, None);
        assert_eq!(events[3].status, None);
        for event in &events {
            let line = encode(event).expect("bounded line");
            assert!(line.len() <= MAX_LINE_BYTES, "{line}");
            assert!(!line.contains(LEAK), "{line}");
            assert!(!line.contains('\n'));
            assert!(SOURCES.contains(&event.source));
        }
    }

    #[test]
    fn a_failing_write_does_not_escape() {
        write_fd(-1, b"{\"source\":\"send-exception\",\"elapsedMs\":0}\n");
        let mut sink = Boom;
        assert!(write!(sink, "line").is_err());
    }

    struct Boom;

    impl Write for Boom {
        fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
            Err(io::Error::other(format!("stderr {LEAK}")))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn install_replaces_stderr_and_null_restores_it() {
        let nonce_quiet = 42_424_242_i64;
        let nonce_loud = 52_525_252_i64;
        let seen = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&seen);
        let capture = StderrPipe::install();
        install_transport_diagnostics(Some(Arc::new(move |event| {
            recorded
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(event.clone());
        })));
        emit_transport_diagnostic(
            "send-exception",
            Instant::now(),
            TransportExtra {
                bytes: Some(nonce_quiet),
                status: None,
            },
        );
        install_transport_diagnostics(None);
        let quiet = capture.drain();
        assert!(
            !quiet.contains(&nonce_quiet.to_string()),
            "replaced sink still wrote stderr: {quiet}"
        );
        let recorded = seen.lock().unwrap_or_else(|poison| poison.into_inner());
        assert!(
            recorded
                .iter()
                .any(|event| event.bytes == Some(nonce_quiet as u64)
                    && event.source == "send-exception"
                    && event.status.is_none()),
            "{recorded:?}"
        );
        drop(recorded);

        emit_transport_diagnostic(
            "http-response-5xx",
            Instant::now(),
            TransportExtra {
                bytes: Some(nonce_loud),
                status: Some(503),
            },
        );
        let loud = capture.drain();
        assert!(loud.contains(&nonce_loud.to_string()), "{loud}");
        assert!(loud.contains("\"source\":\"http-response-5xx\""));
        assert!(loud.contains("\"status\":503"));
        assert!(!loud.contains(LEAK));
    }

    /// 只在本测试里把 fd 2 拐进管道。窗口很短,其它用例的诊断行即使被拐走也不作断言。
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

        fn drain(&self) -> String {
            let mut out = Vec::new();
            let mut buf = [0_u8; 1024];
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
            String::from_utf8_lossy(&out).into_owned()
        }
    }

    impl Drop for StderrPipe {
        fn drop(&mut self) {
            unsafe {
                dup2(self.saved, 2);
                close(self.saved);
                close(self.read);
            }
            install_transport_diagnostics(None);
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

    use futures_util::StreamExt;
    use serde_json::{Value, json};

    use crate::errors::Error;
    use crate::llm::ChatCompletions;
    use crate::llm::Protocol;

    fn assert_clean(event: &super::TransportDiagnostic, extra: &[&str]) {
        let line = encode(event).expect("line");
        assert!(line.len() <= MAX_LINE_BYTES, "{line}");
        assert!(!line.contains('\n') && !line.contains('\r'));
        assert!(event.elapsed_ms < 60_000, "{line}");
        let forbidden = [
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
        ];
        for item in forbidden.iter().copied().chain(extra.iter().copied()) {
            assert!(!line.contains(item), "{item} in {line}");
        }
    }

    struct Reply {
        status: u16,
        content_type: &'static str,
        body: Vec<u8>,
        reset_after: bool,
    }

    fn serve(reply: Reply) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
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
                let mut buffer = [0_u8; 4096];
                match socket.read(&mut buffer) {
                    Ok(0) | Err(_) => break,
                    Ok(count) => bytes.extend_from_slice(&buffer[..count]),
                }
                if bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let length = if reply.reset_after {
                reply.body.len() + 64_000
            } else {
                reply.body.len()
            };
            let header = format!(
                "HTTP/1.1 {status} X\r\nContent-Type: {content_type}\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n",
                status = reply.status,
                content_type = reply.content_type,
            );
            if socket.write_all(header.as_bytes()).is_err()
                || socket.write_all(&reply.body).is_err()
            {
                return;
            }
            let _ = socket.flush();
            if reply.reset_after {
                std::thread::sleep(Duration::from_millis(50));
                let _ = socket.shutdown(Shutdown::Both);
            }
        });
        base
    }

    fn hang() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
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
            let _ = socket.set_read_timeout(Some(Duration::from_secs(2)));
            let mut buffer = [0_u8; 4096];
            let _ = socket.read(&mut buffer);
            std::thread::sleep(Duration::from_secs(2));
        });
        base
    }

    fn request(base: &str) -> Value {
        json!({
            "provider": {"baseUrl": base, "auth": {"scheme": "bearer"}},
            "secret": LEAK,
            "payload": {
                "model": "text",
                "messages": [{"role": "user", "content": "hello"}],
                "maxOutputTokens": 32
            }
        })
    }

    async fn pull(request: Value) -> Result<Error, String> {
        // 发送、HTTP 状态和非 SSE 正文在 `stream()` 返回前失败;SSE 在流里失败。
        let mut stream = match ChatCompletions.stream(request).await {
            Err(error) => return Ok(error),
            Ok(stream) => stream,
        };
        while let Some(event) = stream.next().await {
            if let Err(error) = event {
                return Ok(error);
            }
        }
        Err("the protocol completed without a failure".into())
    }

    async fn exchange(reply: Reply) -> (Error, Vec<super::TransportDiagnostic>) {
        let base = serve(reply);
        let capture = CapturedDiagnostics::install();
        let error = pull(request(&base)).await.expect("protocol failure");
        (error, capture.events())
    }

    fn closed_port() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        format!("http://{address}/v1")
    }

    #[tokio::test(flavor = "current_thread")]
    async fn send_exception_keeps_no_secret() {
        let capture = CapturedDiagnostics::install();
        let error = pull(request(&closed_port())).await.expect("refused");
        assert_eq!(error.code, "transport");
        assert!(error.retryable);
        assert_eq!(error.details, None);
        assert!(!format!("{error:?}").contains(LEAK));
        let events = capture.events();
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(
            events[0].source, "send-exception",
            "status={:?}",
            events[0].status
        );
        assert_eq!(events[0].bytes, None);
        assert_eq!(events[0].status, None);
        assert_clean(&events[0], &[]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn http_503_is_the_only_real_transport_status() {
        let body = json!({"error": {"code": "server_error", "message": format!("{BODY} {LEAK}")}})
            .to_string()
            .into_bytes();
        let (error, events) = exchange(Reply {
            status: 503,
            content_type: "application/json",
            body,
            reset_after: false,
        })
        .await;
        assert_eq!(
            (
                error.code.as_str(),
                error.retryable,
                error.details.is_none()
            ),
            ("transport", true, true)
        );
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "http-response-5xx");
        assert_eq!(events[0].status, Some(503));
        assert_eq!(events[0].bytes, None);
        assert_clean(&events[0], &[]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn context_overflow_on_a_5xx_is_not_transport() {
        let body = json!({"error": {"code": "context_length_exceeded", "message": format!("{BODY} {LEAK}")}})
            .to_string()
            .into_bytes();
        let (error, events) = exchange(Reply {
            status: 500,
            content_type: "application/json",
            body,
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "context-overflow");
        assert!(!error.retryable);
        assert!(events.is_empty(), "{events:?}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn sse_token_and_embedded_status_are_different_sources() {
        let frame = format!(
            "data: {}\n\n",
            json!({"error": {"type": "overloaded_error", "message": format!("{BODY} {LEAK}")}})
        );
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            body: frame.clone().into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "transport");
        assert!(error.retryable);
        assert_eq!(error.details, None);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "sse-error-token");
        assert_eq!(events[0].status, None);
        assert_eq!(events[0].bytes, Some(frame.len() as u64));
        assert_clean(&events[0], &[]);

        let frame = format!(
            "data: {}\n\n",
            json!({"error": {"code": 503, "message": format!("{BODY} {LEAK}")}})
        );
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            body: frame.clone().into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.details, None);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "sse-embedded-status");
        assert_eq!(events[0].status, Some(503));
        assert_eq!(events[0].bytes, Some(frame.len() as u64));
        assert_clean(&events[0], &[]);

        let frame = format!(
            "data: {}\n\n",
            json!({"error": {"code": "server_error", "type": 503}})
        );
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            body: frame.into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "transport");
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "sse-error-token");
        assert_eq!(events[0].status, None);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn non_sse_token_and_embedded_status_are_not_the_http_status() {
        let body = json!({"error": {"type": "server_error", "message": format!("{BODY} {LEAK}")}})
            .to_string();
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "application/json",
            body: body.clone().into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "transport");
        assert!(error.retryable);
        assert_eq!(error.details, None);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "non-sse-error-token");
        assert_eq!(events[0].status, None);
        assert_eq!(events[0].bytes, Some(body.len() as u64));
        assert_clean(&events[0], &[]);

        let body = json!({"error": {"code": 503, "message": format!("{BODY} {LEAK}")}}).to_string();
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "application/json",
            body: body.clone().into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.details, None);
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "non-sse-embedded-status");
        assert_eq!(events[0].status, Some(503));
        assert_eq!(events[0].bytes, Some(body.len() as u64));
        assert_clean(&events[0], &[]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn read_failures_are_stream_read_exception_without_the_cause_text() {
        let mut frame = b"data: ".to_vec();
        frame.extend_from_slice(LEAK.as_bytes());
        frame.extend_from_slice(&[0xff, b'\n', b'\n']);
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            body: frame.clone(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "transport");
        assert!(error.retryable);
        assert!(!format!("{error:?}").contains(LEAK));
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "stream-read-exception");
        assert_eq!(events[0].status, None);
        assert_eq!(events[0].bytes, Some(frame.len() as u64));
        assert_clean(&events[0], &[]);

        let tail = vec![b'x', 0xff];
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            body: tail.clone(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "transport");
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "stream-read-exception");
        assert_eq!(events[0].bytes, Some(tail.len() as u64));

        let partial = b"data: {\"secret\":\"".to_vec();
        let mut partial = partial;
        partial.extend_from_slice(LEAK.as_bytes());
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            body: partial,
            reset_after: true,
        })
        .await;
        assert_eq!(error.code, "transport");
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(events[0].source, "stream-read-exception");
        assert_eq!(events[0].status, None);
        assert_clean(&events[0], &[]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn non_transport_frames_and_a_dropped_send_emit_nothing() {
        let rate = format!(
            "data: {}\n\n",
            json!({"error": {"type": "rate_limit", "message": BODY}})
        );
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            body: rate.into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "rate-limit");
        assert!(error.retryable);
        assert!(events.is_empty(), "{events:?}");

        let missed = format!(
            "data: {}\n\n",
            json!({"error": {"type": "weird_error", "message": format!("{BODY} {LEAK}")}})
        );
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "text/event-stream",
            body: missed.into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "model-error");
        assert!(!error.retryable);
        assert_eq!(
            error.details,
            Some(json!({"upstream": {"type": "weird_error"}}))
        );
        assert!(events.is_empty(), "{events:?}");

        let api = json!({"error": {"type": "api_error", "message": format!("{BODY} {LEAK}")}})
            .to_string();
        let (error, events) = exchange(Reply {
            status: 200,
            content_type: "application/json",
            body: api.into_bytes(),
            reset_after: false,
        })
        .await;
        assert_eq!(error.code, "model-error");
        assert!(events.is_empty(), "{events:?}");

        let base = hang();
        let capture = CapturedDiagnostics::install();
        let hung = tokio::time::timeout(
            Duration::from_millis(200),
            ChatCompletions.stream(request(&base)),
        )
        .await;
        assert!(hung.is_err(), "dropping an in-flight send must not finish");
        assert!(capture.events().is_empty(), "{:?}", capture.events());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_panicking_sink_does_not_replace_the_model_failure() {
        // 与进程级 install 走同一个 `invoke`:panic 被吞掉,终态仍是原来的 transport。
        LOCAL.with(|slot| {
            *slot.borrow_mut() = Some(Arc::new(|_| panic!("sink {LEAK} http://127.0.0.1")));
        });
        struct Clear;
        impl Drop for Clear {
            fn drop(&mut self) {
                LOCAL.with(|slot| *slot.borrow_mut() = None);
            }
        }
        let _clear = Clear;
        let error = pull(request(&closed_port())).await.expect("refused");
        assert_eq!(error.code, "transport");
        assert!(error.retryable);
        assert_eq!(error.details, None);
        assert_eq!(error.to_string(), "transport");
        assert!(!format!("{error:?}").contains(LEAK));
    }
}
