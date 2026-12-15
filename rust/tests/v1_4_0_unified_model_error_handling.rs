//! v1.4.0 unified model error handling integration & adversarial verification suite:
//! - Layer 1a (`model-catalog@1.2.0`): structured SSE `provider_protocol_error` -> retryable
//!   `transport` (`sse-error-token`) with bounded `upstream`, mid-stream recovery, budget
//!   exhaustion, backoff cancellation, and strict exclusions (prose, `api_error`, embedded `401`,
//!   non-SSE, `malformed-json`, EOF).
//! - Layer 1b (`model-catalog@1.2.0`): `UpstreamRawError` (`Error::raw`) bounded zero-barrier
//!   passthrough across OpenRouter SSE metadata, FastAPI `detail` arrays + non-429 `Retry-After`,
//!   HTML 502, malformed SSE `<html>502</html>`, `> 64 KiB` truncation, `x-request-id` precedence,
//!   proxy Basic-auth `cause` credential scrubbing, and HTTP 407 zero-body-read isolation.
//! - Layer 2 (`async-execution-engine@1.2.0`, `session-service@1.4.0`): server-level synchronous
//!   `AgentServerOptions::model_error_policy` covering unstripped custom `Protocol` `details` + `raw`,
//!   custom retry (`Duration` + `delay_ms` clamping) with honest `attempt_retry.code`, retry
//!   suppression (`fail()`), `use_default()` jitter reuse, single-shot `compact_and_retry()` +
//!   non-turn/repeat/unconfigured/noop degradation, all 5 hard ceilings, all 5 sampling purposes
//!   (`Turn`, `Sideband`, `Probe`, `Compaction`, `Recall`), `catch_unwind` panic isolation
//!   (`400 invalid-model-error-policy`, `turns()` omitting `retryable`, graceful `recall` &
//!   `compaction` degradation), multi-threaded `tokio::spawn` `Send` proof, and
//!   `implementationHash` v7 cold-restart invariance.

mod common;

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{default_provider, text_reply, tool_reply};
use futures_util::StreamExt;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CompactOptions, CompactionOptions, ContextOptions, CreateSessionOptions,
    DefaultModelErrorDecision, DefaultProtocol, Error, ModelErrorContext, ModelErrorDecision,
    ModelErrorPolicy, ModelErrorPolicyFn, ModelErrorPurpose, ModelErrorSnapshot, ModelProtocol,
    ModelRetryOptions, ModelStream, ProbeOptions, ProfileOptions, Protocol, ProxyConfig, Result,
    SidebandOptions, UpstreamRawError, create_agent_server, define_profile,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

// ============================================================================
// Static Send + Sync + multi-threaded tokio::spawn compile guards
// ============================================================================

fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn v140_compile_time_send_sync_guards() {
    assert_send_sync::<UpstreamRawError>();
    assert_send_sync::<ModelErrorPurpose>();
    assert_send_sync::<ModelProtocol>();
    assert_send_sync::<DefaultModelErrorDecision>();
    assert_send_sync::<ModelErrorDecision>();
    assert_send_sync::<ModelErrorSnapshot>();
    assert_send_sync::<ModelErrorContext>();
    assert_send_sync::<ModelErrorPolicy>();
    assert_send_sync::<ModelErrorPolicyFn>();
}

// ============================================================================
// Local HTTP / Proxy test server & scripted protocol helpers
// ============================================================================

struct RawHttpResponse {
    status_line: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl RawHttpResponse {
    fn sse(extra_headers: Vec<(&str, &str)>, body: impl Into<Vec<u8>>) -> Self {
        let mut headers = vec![("Content-Type".into(), "text/event-stream".into())];
        for (k, v) in extra_headers {
            headers.push((k.into(), v.into()));
        }
        Self {
            status_line: "HTTP/1.1 200 OK".into(),
            headers,
            body: body.into(),
        }
    }

    fn status(
        code: u16,
        content_type: &str,
        extra_headers: Vec<(&str, &str)>,
        body: impl Into<Vec<u8>>,
    ) -> Self {
        let mut headers = vec![("Content-Type".into(), content_type.into())];
        for (k, v) in extra_headers {
            headers.push((k.into(), v.into()));
        }
        Self {
            status_line: format!("HTTP/1.1 {code} Status"),
            headers,
            body: body.into(),
        }
    }

    fn to_bytes(&self) -> Vec<u8> {
        let mut out = format!(
            "{}\r\nContent-Length: {}\r\nConnection: close\r\n",
            self.status_line,
            self.body.len()
        );
        for (k, v) in &self.headers {
            out.push_str(&format!("{k}: {v}\r\n"));
        }
        out.push_str("\r\n");
        let mut bytes = out.into_bytes();
        bytes.extend_from_slice(&self.body);
        bytes
    }
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> String {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end;
    loop {
        let n = stream.read(&mut tmp).await.unwrap_or(0);
        if n == 0 {
            return String::from_utf8_lossy(&buf).into_owned();
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
    }
    let header_str = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let content_len = header_str
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            if k.eq_ignore_ascii_case("content-length") {
                v.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    while buf.len() < header_end + content_len {
        let n = stream.read(&mut tmp).await.unwrap_or(0);
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    String::from_utf8_lossy(&buf).into_owned()
}

async fn spawn_http_server(
    handler: impl Fn(usize, String) -> RawHttpResponse + Send + Sync + 'static,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);
    let counter = Arc::new(AtomicUsize::new(0));
    let counter_bg = Arc::clone(&counter);
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&handler);
            let idx = counter_bg.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let req = read_http_request(&mut socket).await;
                let resp = h(idx, req);
                let _ = socket.write_all(&resp.to_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    (format!("http://{addr}/v1"), counter, handle)
}

fn live_provider(base_url: &str) -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {"id": "fast", "contextTokens": 32_768, "maxOutputTokens": 4_096}
        ]
    })
}

fn chat_sse_ok(text: &str) -> String {
    format!(
        "data: {}\n\ndata: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        json!({"choices": [{"index": 0, "delta": {"content": text}}]}),
        json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}),
        json!({"choices": [], "usage": {"prompt_tokens": 12, "completion_tokens": 6}})
    )
}

fn fast_retry(max_attempts: u32) -> ModelRetryOptions {
    ModelRetryOptions::new()
        .with_max_attempts(max_attempts)
        .with_initial_delay_ms(5)
        .with_max_delay_ms(50)
        .with_retry_on_mid_stream(true)
}

struct ScriptedStreamProtocol {
    calls: AtomicUsize,
    handler: Arc<dyn Fn(usize, Value) -> Result<ModelStream> + Send + Sync>,
}

impl ScriptedStreamProtocol {
    fn new(handler: impl Fn(usize, Value) -> Result<ModelStream> + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            handler: Arc::new(handler),
        })
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for ScriptedStreamProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        let idx = self.calls.fetch_add(1, Ordering::SeqCst);
        (self.handler)(idx, request)
    }
}

fn ok_result_stream(mut ev: Value) -> Result<ModelStream> {
    ev["type"] = json!("result");
    Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
}

async fn drain_watch_until(
    watch: &mut solaris_agent::WatchStream,
    target_type: &str,
) -> Vec<Value> {
    let mut out = Vec::new();
    while let Ok(Some(Ok(ev))) = tokio::time::timeout(Duration::from_secs(5), watch.next()).await {
        let done = ev["type"].as_str() == Some(target_type);
        out.push(ev);
        if done {
            break;
        }
    }
    out
}

fn read_journal_records(path: &std::path::Path) -> Vec<Value> {
    let raw = std::fs::read_to_string(path).unwrap();
    let mut recs = Vec::new();
    for line in raw.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let row: Value = serde_json::from_str(line).unwrap();
        if let Some(changes) = row["changes"].as_array() {
            for ch in changes {
                recs.push(ch.clone());
            }
        }
    }
    recs
}

// ============================================================================
// Layer 1a: E2E `provider_protocol_error` retry, mid-stream recovery, exhaustion,
//           cancellation preemption, and exclusions over live HTTP
// ============================================================================

#[tokio::test]
async fn v140_layer1a_provider_protocol_error_e2e_recovery_exhaustion_and_exclusions() {
    // 1. Mid-stream `provider_protocol_error` with partial delta + partial usage -> retries & recovers on attempt 2!
    let (base_url, hits, _srv_task) = spawn_http_server(|idx, _| match idx {
        0 => {
            let body = format!(
                "data: {}\n\ndata: {}\n\ndata: {}\n\n",
                json!({"choices": [{"index": 0, "delta": {"content": "partial-draft"}}]}),
                json!({"choices": [], "usage": {"prompt_tokens": 15, "completion_tokens": 3}}),
                json!({"error": {"type": "provider_protocol_error", "message": "upstream stream reset"}})
            );
            RawHttpResponse::sse(vec![("x-request-id", "req_ppe_1")], body)
        }
        _ => RawHttpResponse::sse(vec![], chat_sse_ok("recovered-ok")),
    })
    .await;

    let dir = tempfile::tempdir().unwrap();
    let mut p = ProfileOptions::new("main", "Layer 1a mid-stream test", "prov/fast");
    p.limits.model_retry = Some(fast_retry(3));
    let srv = create_agent_server(AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![live_provider(&base_url)],
    ))
    .unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let mut watch = sess.watch(None).unwrap();
    let _ = watch.next().await.unwrap().unwrap();

    sess.submit("hello", None, None).await.unwrap();
    let evs = drain_watch_until(&mut watch, "turn_completed").await;
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert_eq!(hits.load(Ordering::SeqCst), 2);
    let retry_ev = evs
        .iter()
        .find(|e| e["type"] == "attempt_retry")
        .expect("must emit attempt_retry for provider_protocol_error");
    assert_eq!(retry_ev["code"], json!("transport"));
    assert_eq!(retry_ev["hadDelta"], json!(true));
    assert_eq!(retry_ev["details"]["transport"]["source"], json!("sse-error-token"));
    assert_eq!(retry_ev["details"]["upstream"]["type"], json!("provider_protocol_error"));
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("recovered-ok")
    );
    // Cumulative usage covers attempt 1 (15/3) + attempt 2 (12/6) = 27/9!
    let usage = sess.usage(None, None).unwrap();
    assert_eq!(usage["totals"]["tokens"]["input"]["observed"], json!(27));
    assert_eq!(usage["totals"]["tokens"]["output"]["observed"], json!(9));
    sess.close().await;
    srv.close().await;

    // 2. Exhausted retry budget (`maxAttempts: 2`) -> fails with retryable `transport` (`sse-error-token`).
    let (exhaust_url, exhaust_hits, _t2) = spawn_http_server(|_, _| {
        let body = format!(
            "data: {}\n\n",
            json!({"type": "error", "error_type": "provider_protocol_error", "message": "still broken"})
        );
        RawHttpResponse::sse(vec![], body)
    })
    .await;
    let dir2 = tempfile::tempdir().unwrap();
    let mut p2 = ProfileOptions::new("main", "Layer 1a exhaust", "prov/fast");
    p2.limits.model_retry = Some(fast_retry(2));
    let srv2 = create_agent_server(AgentServerOptions::new(
        dir2.path(),
        vec![define_profile(p2).unwrap()],
        vec![live_provider(&exhaust_url)],
    ))
    .unwrap();
    let sess2 = srv2.create_session(CreateSessionOptions::new("main")).await.unwrap();
    sess2.submit("exhaust", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(exhaust_hits.load(Ordering::SeqCst), 2);
    let last_turn = sess2.turns(Some("main")).unwrap().pop().unwrap();
    assert_eq!(last_turn["status"], json!("failed"));
    assert_eq!(last_turn["error"]["code"], json!("transport"));
    assert_eq!(last_turn["retryable"], json!(true));
    assert_eq!(
        last_turn["error"]["details"]["transport"]["source"],
        json!("sse-error-token")
    );
    sess2.close().await;
    srv2.close().await;

    // 2b. Backoff sleep cancellation preemption after `provider_protocol_error`: 0ms cancel,
    //     zero phantom `attempt:2`.
    let (sleep_url, sleep_hits, _t2b) = spawn_http_server(|_, _| {
        let body = format!(
            "data: {}\n\n",
            json!({"error": {"type": "provider_protocol_error", "message": "sleep cancel"}})
        );
        RawHttpResponse::sse(vec![], body)
    })
    .await;
    let dir2b = tempfile::tempdir().unwrap();
    let mut p2b = ProfileOptions::new("main", "Layer 1a sleep cancel", "prov/fast");
    p2b.limits.model_retry = Some(
        ModelRetryOptions::new()
            .with_max_attempts(4)
            .with_initial_delay_ms(5_000)
            .with_max_delay_ms(5_000),
    );
    let srv2b = create_agent_server(AgentServerOptions::new(
        dir2b.path(),
        vec![define_profile(p2b).unwrap()],
        vec![live_provider(&sleep_url)],
    ))
    .unwrap();
    let sess2b = srv2b.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let mut w2b = sess2b.watch(None).unwrap();
    let _ = w2b.next().await.unwrap().unwrap();
    sess2b.submit("sleep-cancel", None, None).await.unwrap();
    let _ = drain_watch_until(&mut w2b, "attempt_retry").await;
    sess2b.conversation("main").unwrap().cancel(false, None).await.unwrap();
    sess2b.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(sleep_hits.load(Ordering::SeqCst), 1);
    let jpath2b = dir2b
        .path()
        .join(format!("sessions/{}/journal.jsonl", sess2b.session_id()));
    let recs2b = read_journal_records(&jpath2b);
    assert!(
        recs2b
            .iter()
            .all(|c| !c["id"].as_str().is_some_and(|id| id.starts_with("attempt:") && id.ends_with(":2"))),
        "cancel during backoff sleep must never write phantom attempt:2"
    );
    sess2b.close().await;
    srv2b.close().await;

    // 3. Exclusions over live HTTP: prose-only, `api_error` priority, embedded `401`, non-SSE, malformed JSON, EOF.
    let cases: [(&str, RawHttpResponse, &str, bool); 6] = [
        (
            "message-only prose",
            RawHttpResponse::sse(
                vec![],
                format!(
                    "data: {}\n\n",
                    json!({"error": {"message": "provider_protocol_error happened"}})
                ),
            ),
            "model-error",
            false,
        ),
        (
            "api_error beats provider_protocol_error",
            RawHttpResponse::sse(
                vec![],
                format!(
                    "data: {}\n\n",
                    json!({"error": {"type": "api_error", "code": "provider_protocol_error"}})
                ),
            ),
            "model-error",
            false,
        ),
        (
            "embedded 401 beats provider_protocol_error",
            RawHttpResponse::sse(
                vec![],
                format!(
                    "data: {}\n\n",
                    json!({"error": {"code": 401, "type": "provider_protocol_error"}})
                ),
            ),
            "model-auth",
            false,
        ),
        (
            "2xx non-SSE provider_protocol_error",
            RawHttpResponse::status(
                200,
                "application/json",
                vec![],
                json!({"error": {"type": "provider_protocol_error"}}).to_string(),
            ),
            "invalid-request",
            false,
        ),
        (
            "malformed SSE JSON",
            RawHttpResponse::sse(vec![], "data: {not-valid-json\n\n"),
            "invalid-stream",
            false,
        ),
        (
            "abrupt EOF without finish",
            RawHttpResponse::sse(
                vec![],
                format!(
                    "data: {}\n\n",
                    json!({"choices": [{"index": 0, "delta": {"content": "cut"}}]})
                ),
            ),
            "incomplete-stream",
            true,
        ),
    ];

    for (label, resp, expected_code, expected_retryable) in cases {
        let resp_bytes = resp.to_bytes();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let _ = read_http_request(&mut sock).await;
                let _ = sock.write_all(&resp_bytes).await;
                let _ = sock.shutdown().await;
            }
        });
        let proto = DefaultProtocol::new();
        let req = json!({
            "provider": live_provider(&format!("http://{addr}/v1")),
            "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}]},
            "secret": "test-secret",
        });
        let err = match proto.stream(req).await {
            Err(e) => e,
            Ok(mut stream) => {
                let mut found = None;
                while let Some(item) = stream.next().await {
                    if let Err(e) = item {
                        found = Some(e);
                        break;
                    }
                }
                found.expect("expected error")
            }
        };
        assert_eq!(err.code, expected_code, "{label}");
        assert_eq!(err.retryable, expected_retryable, "{label}");
        server_task.abort();
    }
}

// ============================================================================
// Layer 1b: `UpstreamRawError` (`Error::raw`) zero-barrier passthrough over live HTTP
// ============================================================================

#[tokio::test]
async fn v140_layer1b_upstream_raw_error_passthrough_scrubbing_and_http_407_isolation() {
    let proto = DefaultProtocol::new();

    // Helper to issue one raw HTTP response through DefaultProtocol::stream and return the Error.
    async fn run_one_wire_error(proto: &DefaultProtocol, resp: RawHttpResponse) -> Error {
        let bytes = resp.to_bytes();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let _ = read_http_request(&mut sock).await;
                let _ = sock.write_all(&bytes).await;
                let _ = sock.shutdown().await;
            }
        });
        let req = json!({
            "provider": live_provider(&format!("http://{addr}/v1")),
            "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}]},
            "secret": "sk-test",
        });
        let err = match proto.stream(req).await {
            Err(e) => e,
            Ok(mut s) => {
                let mut found = None;
                while let Some(item) = s.next().await {
                    if let Err(e) = item {
                        found = Some(e);
                        break;
                    }
                }
                found.expect("must fail")
            }
        };
        task.abort();
        err
    }

    // 1. OpenRouter SSE error frame with nested vendor metadata + `x-request-id` > `cf-ray` precedence.
    let or_frame = json!({
        "error": {
            "type": "upstream_vendor_err",
            "message": "Provider returned error",
            "metadata": {"provider_name": "Vertex", "raw": "{\"code\":429}"}
        }
    });
    let err_or = run_one_wire_error(
        &proto,
        RawHttpResponse::sse(
            vec![("cf-ray", "cf_fallback"), ("x-request-id", "req_or_123")],
            format!("data: {or_frame}\n\n"),
        ),
    )
    .await;
    assert_eq!(err_or.code, "model-error");
    let raw_or = err_or.raw.as_ref().expect("raw must be attached");
    assert_eq!(raw_or.http_status, Some(200));
    assert_eq!(raw_or.content_type.as_deref(), Some("text/event-stream"));
    assert_eq!(raw_or.request_id.as_deref(), Some("req_or_123"));
    assert!(!raw_or.truncated);
    assert_eq!(
        raw_or.json.as_ref().unwrap()["error"]["metadata"]["provider_name"],
        json!("Vertex")
    );

    // 2. HTTP 400 FastAPI `detail` array + `Retry-After` on non-429 + `cf-ray`.
    let fastapi_body = json!({
        "detail": [{"loc": ["body", "messages"], "msg": "field required", "type": "value_error.missing"}]
    })
    .to_string();
    let err_400 = run_one_wire_error(
        &proto,
        RawHttpResponse::status(
            400,
            "application/json",
            vec![("Retry-After", "7"), ("cf-ray", "ray_777")],
            fastapi_body.clone(),
        ),
    )
    .await;
    assert_eq!(err_400.code, "invalid-request");
    let raw_400 = err_400.raw.as_ref().expect("raw on 400");
    assert_eq!(raw_400.http_status, Some(400));
    assert_eq!(raw_400.retry_after.as_deref(), Some("7"));
    assert_eq!(raw_400.request_id.as_deref(), Some("ray_777"));
    assert_eq!(raw_400.body.as_deref(), Some(fastapi_body.as_str()));
    assert_eq!(
        raw_400.json.as_ref().unwrap()["detail"][0]["msg"],
        json!("field required")
    );

    // 3. HTTP 502 HTML page: `details.upstream` absent, `raw.body` preserves HTML verbatim.
    let html_502 = "<!doctype html><html><body>502 Bad Gateway</body></html>";
    let err_502 = run_one_wire_error(
        &proto,
        RawHttpResponse::status(502, "text/html; charset=utf-8", vec![], html_502),
    )
    .await;
    assert_eq!(err_502.code, "transport");
    assert!(err_502.details.as_ref().unwrap().get("upstream").is_none());
    let raw_502 = err_502.raw.as_ref().expect("raw on 502 HTML");
    assert_eq!(raw_502.http_status, Some(502));
    assert_eq!(raw_502.body.as_deref(), Some(html_502));
    assert!(raw_502.json.is_none());

    // 4. SSE malformed JSON frame `data: <html>502</html>` preserves raw body.
    let err_sse_html = run_one_wire_error(
        &proto,
        RawHttpResponse::sse(
            vec![("openai-request-id", "oai_req_9")],
            "data: <html>502</html>\n\n",
        ),
    )
    .await;
    assert_eq!(err_sse_html.code, "invalid-stream");
    assert_eq!(err_sse_html.details, Some(json!({"reason": "malformed-json"})));
    let raw_sse_html = err_sse_html.raw.as_ref().expect("raw on malformed SSE");
    assert_eq!(raw_sse_html.http_status, Some(200));
    assert_eq!(raw_sse_html.request_id.as_deref(), Some("oai_req_9"));
    assert_eq!(raw_sse_html.body.as_deref(), Some("<html>502</html>"));
    assert!(raw_sse_html.json.is_none());

    // 5. > 64 KiB body sets `truncated: true`, bounds `body <= 65_536 B`, and leaves `json: None`.
    let huge_body = format!(r#"{{"error":{{"message":"{}"}}}}"#, "A".repeat(70_000));
    let err_huge = run_one_wire_error(
        &proto,
        RawHttpResponse::status(500, "application/json", vec![], huge_body),
    )
    .await;
    let raw_huge = err_huge.raw.as_ref().expect("raw on huge 500");
    assert!(raw_huge.truncated);
    assert!(raw_huge.body.as_ref().unwrap().len() <= 65_536);
    assert!(raw_huge.json.is_none());

    // 5b. 70 KiB valid JSON SSE error frame (`DecoderError::StreamError`) bounds `body <= 65_536 B`
    //     and drops `raw.json` (`None`) while preserving `truncated: true` & bounded `upstream`.
    let huge_sse_err_frame = json!({
        "error": {
            "type": "upstream_oversized_err",
            "message": "M".repeat(70 * 1024)
        }
    });
    let err_huge_sse = run_one_wire_error(
        &proto,
        RawHttpResponse::sse(
            vec![("x-request-id", "req_huge_sse_err")],
            format!("data: {huge_sse_err_frame}\n\n"),
        ),
    )
    .await;
    assert_eq!(err_huge_sse.code, "model-error");
    let raw_huge_sse = err_huge_sse.raw.as_ref().expect("raw on 70 KiB SSE error");
    assert_eq!(raw_huge_sse.http_status, Some(200));
    assert_eq!(raw_huge_sse.request_id.as_deref(), Some("req_huge_sse_err"));
    assert!(raw_huge_sse.truncated);
    assert!(raw_huge_sse.body.as_deref().unwrap().len() <= 65_536);
    assert!(raw_huge_sse.json.is_none());

    // 5c. 70 KiB JSON array SSE frame (`non-object-frame`, `DecoderError::Invalid`) bounds
    //     `body <= 65_536 B` and drops `raw.json` (`None`) while preserving `truncated: true`.
    let huge_sse_arr_frame = format!(r#"["{}"]"#, "Z".repeat(70 * 1024));
    let err_huge_sse_arr = run_one_wire_error(
        &proto,
        RawHttpResponse::sse(
            vec![("x-request-id", "req_huge_sse_arr")],
            format!("data: {huge_sse_arr_frame}\n\n"),
        ),
    )
    .await;
    assert_eq!(err_huge_sse_arr.code, "invalid-stream");
    assert_eq!(
        err_huge_sse_arr.details,
        Some(json!({"reason": "non-object-frame"}))
    );
    let raw_huge_sse_arr = err_huge_sse_arr
        .raw
        .as_ref()
        .expect("raw on 70 KiB SSE array");
    assert_eq!(raw_huge_sse_arr.http_status, Some(200));
    assert_eq!(
        raw_huge_sse_arr.request_id.as_deref(),
        Some("req_huge_sse_arr")
    );
    assert!(raw_huge_sse_arr.truncated);
    assert!(raw_huge_sse_arr.body.as_deref().unwrap().len() <= 65_536);
    assert!(raw_huge_sse_arr.json.is_none());

    // 6. Proxy Basic-auth `send-exception` scrubs user:pass from `raw.cause`!
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead_addr = dead_listener.local_addr().unwrap();
    drop(dead_listener);
    let proxy_proto = DefaultProtocol::with_proxy(ProxyConfig::url(format!(
        "http://alice_user:s3cr3t_p@ss@{dead_addr}"
    )))
    .unwrap();
    let send_err = proxy_proto
        .stream(json!({
            "provider": live_provider("http://127.0.0.1:9/v1"),
            "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}]},
            "secret": "sk-test",
        }))
        .await
        .err()
        .expect("must fail with send-exception");
    assert_eq!(send_err.code, "transport");
    let cause = send_err
        .raw
        .as_ref()
        .and_then(|r| r.cause.as_deref())
        .expect("send-exception must attach raw.cause");
    assert!(!cause.is_empty());
    assert!(!cause.contains("alice_user"), "proxy user leaked: {cause}");
    assert!(!cause.contains("s3cr3t_p@ss"), "proxy pass leaked: {cause}");

    // 7. HTTP 407 Proxy Authentication Required: zero body read, `details: None`, `raw` ONLY `http_status: Some(407)`!
    let proxy_407_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_407_addr = proxy_407_listener.local_addr().unwrap();
    let p407_task = tokio::spawn(async move {
        if let Ok((mut sock, _)) = proxy_407_listener.accept().await {
            let _ = read_http_request(&mut sock).await;
            let resp = RawHttpResponse::status(
                407,
                "text/plain",
                vec![
                    ("Proxy-Authenticate", "Basic realm=\"corp\""),
                    ("x-request-id", "must_not_read"),
                    ("Retry-After", "9"),
                ],
                "TOP-SECRET-PROXY-407-BODY",
            );
            let _ = sock.write_all(&resp.to_bytes()).await;
            let _ = sock.shutdown().await;
        }
    });
    let proxy_407_proto =
        DefaultProtocol::with_proxy(ProxyConfig::url(format!("http://{proxy_407_addr}"))).unwrap();
    let err_407 = proxy_407_proto
        .stream(json!({
            "provider": live_provider("http://upstream.example.invalid/v1"),
            "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}]},
            "secret": "sk-test",
        }))
        .await
        .err()
        .expect("407 must error");
    assert_eq!(err_407.code, "invalid-request");
    assert!(!err_407.retryable);
    assert_eq!(err_407.details, None);
    assert_eq!(
        err_407.raw,
        Some(UpstreamRawError {
            http_status: Some(407),
            ..Default::default()
        })
    );
    p407_task.abort();
}

// ============================================================================
// Layer 2: Unstripped custom Protocol details + raw, custom retry with Duration
//          & clamping, honest attempt_retry/turns, fail() suppression, use_default() reuse
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn v140_layer2_custom_retry_unstripped_details_honest_diagnostics_and_send_spawn() {
    let dir = tempfile::tempdir().unwrap();
    let proto = ScriptedStreamProtocol::new(|idx, _| match idx {
        0 => Ok(Box::pin(futures_util::stream::iter(vec![
            Ok(json!({"type": "delta", "kind": "text", "text": "draft-1"})),
            Ok(json!({"type": "usage", "usage": {"input": 11, "output": 2}})),
            Err(Error::model("model-error", false)
                .with_details(json!({
                    "upstream": {"type": "gateway_reset", "message": "gateway dropped stream"},
                    "vendorMeta": {"route": "eu-west-1", "secretDebug": "in-memory-only"}
                }))
                .with_raw(UpstreamRawError {
                    http_status: Some(200),
                    request_id: Some("req_gw_1".into()),
                    body: Some(r#"{"error":{"type":"gateway_reset"}}"#.into()),
                    json: Some(json!({"error": {"type": "gateway_reset", "vendor": "acme"}})),
                    ..Default::default()
                })),
        ]))),
        _ => ok_result_stream(text_reply("custom-retry-recovered")),
    });

    let saw_vendor_meta = Arc::new(AtomicBool::new(false));
    let saw_raw_vendor = Arc::new(AtomicBool::new(false));
    let svm = Arc::clone(&saw_vendor_meta);
    let srv_raw = Arc::clone(&saw_raw_vendor);

    let policy = ModelErrorPolicy::custom(move |ctx| {
        if ctx.error.details.as_ref().and_then(|d| d.pointer("/vendorMeta/route")).and_then(Value::as_str) == Some("eu-west-1") {
            svm.store(true, Ordering::SeqCst);
        }
        if ctx.error.raw.as_ref().and_then(|r| r.json.as_ref()).and_then(|j| j.pointer("/error/vendor")).and_then(Value::as_str) == Some("acme") {
            srv_raw.store(true, Ordering::SeqCst);
        }
        assert_eq!(ctx.error.code, "model-error");
        assert!(!ctx.error.retryable);
        assert_eq!(ctx.error.upstream_type(), Some("gateway_reset"));
        assert_eq!(ctx.error.http_status(), Some(200));
        assert_eq!(ctx.default_decision, DefaultModelErrorDecision::Fail);
        assert!(ctx.had_delta);
        assert_eq!(ctx.purpose, ModelErrorPurpose::Turn);
        assert!(ctx.turn_id.is_some());
        assert_eq!(ctx.provider_id, "prov");
        assert_eq!(ctx.protocol, ModelProtocol::ChatCompletions);
        ModelErrorDecision::retry_after(Duration::from_millis(20))
    });

    let mut p = ProfileOptions::new("main", "custom retry", "prov/fast");
    p.limits.model_retry = Some(fast_retry(4));
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    )
    .with_model_error_policy(policy);
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let mut watch = sess.watch(None).unwrap();
    let _ = watch.next().await.unwrap().unwrap();

    // Multi-thread `tokio::spawn` proves public async futures remain strictly `Send`!
    let sess_spawn = Arc::clone(&sess);
    tokio::spawn(async move {
        sess_spawn.submit("trigger gateway_reset", None, None).await.unwrap();
    })
    .await
    .unwrap();

    let evs = drain_watch_until(&mut watch, "turn_completed").await;
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert!(saw_vendor_meta.load(Ordering::SeqCst));
    assert!(saw_raw_vendor.load(Ordering::SeqCst));
    assert_eq!(proto.call_count(), 2);

    // `attempt_retry` MUST report real `code: "model-error"` (never forged "transport") and sanitize `vendorMeta`!
    let retry_ev = evs
        .iter()
        .find(|e| e["type"] == "attempt_retry")
        .expect("must emit attempt_retry");
    assert_eq!(retry_ev["code"], json!("model-error"));
    assert_eq!(retry_ev["delayMs"], json!(20));
    assert_eq!(retry_ev["hadDelta"], json!(true));
    assert_eq!(retry_ev["details"]["upstream"]["type"], json!("gateway_reset"));
    assert!(
        retry_ev["details"].get("vendorMeta").is_none(),
        "persisted/watch details MUST strip vendorMeta via public_diagnostics: {retry_ev}"
    );

    // Journal MUST NOT contain `vendorMeta` or `secretDebug` or `raw`!
    let jpath = dir.path().join(format!("sessions/{}/journal.jsonl", sess.session_id()));
    let jtext = std::fs::read_to_string(&jpath).unwrap();
    assert!(!jtext.contains("vendorMeta"), "journal leaked unstripped details");
    assert!(!jtext.contains("secretDebug"), "journal leaked unstripped details");

    // Cumulative usage covers attempt 1 (11/2) + attempt 2 (10/5) = 21/7!
    let usage = sess.usage(None, None).unwrap();
    assert_eq!(usage["totals"]["tokens"]["input"]["observed"], json!(21));
    assert_eq!(usage["totals"]["tokens"]["output"]["observed"], json!(7));
    sess.close().await;
    srv.close().await;

    // 2. Clamping `delay_ms: 999_999` -> `max_delay_ms: 30` AND exhausted custom-retried `model-error`
    //    preserves `code: "model-error"` and `turns()` derives `retryable: false`.
    let dir2 = tempfile::tempdir().unwrap();
    let proto2 = ScriptedStreamProtocol::new(|_, _| {
        Err(Error::model("model-error", false)
            .with_details(json!({"upstream": {"type": "gateway_reset"}})))
    });
    let mut p2 = ProfileOptions::new("main", "clamp test", "prov/fast");
    p2.limits.model_retry = Some(
        ModelRetryOptions::new()
            .with_max_attempts(2)
            .with_initial_delay_ms(5)
            .with_max_delay_ms(30),
    );
    let mut opts2 = AgentServerOptions::new(
        dir2.path(),
        vec![define_profile(p2).unwrap()],
        vec![default_provider()],
    )
    .with_model_error_policy(ModelErrorPolicy::custom(|_| {
        ModelErrorDecision::retry_after_ms(999_999)
    }));
    opts2.protocol = Some(Arc::clone(&proto2) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(opts2).unwrap();
    let sess2 = srv2.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let mut w2 = sess2.watch(None).unwrap();
    let _ = w2.next().await.unwrap().unwrap();
    sess2.submit("clamp", None, None).await.unwrap();
    let evs2 = drain_watch_until(&mut w2, "turn_failed").await;
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(proto2.call_count(), 2);
    let r2 = evs2.iter().find(|e| e["type"] == "attempt_retry").unwrap();
    assert_eq!(r2["delayMs"], json!(30), "delay must be clamped to maxDelayMs=30");
    assert_eq!(r2["code"], json!("model-error"));
    let t2 = sess2.turns(Some("main")).unwrap().pop().unwrap();
    assert_eq!(t2["error"]["code"], json!("model-error"));
    assert_eq!(t2["retryable"], json!(false));
    sess2.close().await;
    srv2.close().await;
}

#[tokio::test]
async fn v140_layer2_fail_suppression_and_default_decision_jitter_reuse() {
    // 1. Suppress default retry on `rate-limit` (`insufficient_quota`) -> 1 attempt, 0 `attempt_retry`.
    let dir = tempfile::tempdir().unwrap();
    let proto = ScriptedStreamProtocol::new(|_, _| {
        Err(Error::model("rate-limit", true).with_details(json!({
            "status": 429,
            "upstream": {"type": "insufficient_quota", "message": "quota exceeded"}
        })))
    });
    let saw_default_retry = Arc::new(AtomicBool::new(false));
    let sdr = Arc::clone(&saw_default_retry);
    let mut p = ProfileOptions::new("main", "suppress", "prov/fast");
    p.limits.model_retry = Some(fast_retry(4));
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    )
    .with_model_error_policy(ModelErrorPolicy::custom(move |ctx| {
        if matches!(ctx.default_decision, DefaultModelErrorDecision::Retry { .. }) {
            sdr.store(true, Ordering::SeqCst);
        }
        if ctx.error.code == "rate-limit" && ctx.error.upstream_type() == Some("insufficient_quota")
        {
            ModelErrorDecision::fail()
        } else {
            ModelErrorDecision::use_default()
        }
    }));
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let mut w = sess.watch(None).unwrap();
    let _ = w.next().await.unwrap().unwrap();
    sess.submit("quota", None, None).await.unwrap();
    let evs = drain_watch_until(&mut w, "turn_failed").await;
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert!(saw_default_retry.load(Ordering::SeqCst));
    assert_eq!(proto.call_count(), 1);
    assert!(evs.iter().all(|e| e["type"] != "attempt_retry"));
    let t = sess.turns(Some("main")).unwrap().pop().unwrap();
    assert_eq!(t["error"]["code"], json!("rate-limit"));
    assert_eq!(t["error"]["details"]["upstream"]["type"], json!("insufficient_quota"));
    sess.close().await;
    srv.close().await;

    // 2. Returning `use_default()` reuses exact `default_decision.delay_ms` without re-rolling jitter!
    let dir2 = tempfile::tempdir().unwrap();
    let proto2 = ScriptedStreamProtocol::new(|idx, _| match idx {
        0 => Err(Error::model("transport", true)
            .with_details(json!({"transport": {"source": "send-exception", "elapsedMs": 1}}))),
        _ => ok_result_stream(text_reply("ok")),
    });
    let observed_default_delay = Arc::new(AtomicUsize::new(usize::MAX));
    let odd = Arc::clone(&observed_default_delay);
    let mut p2 = ProfileOptions::new("main", "reuse delay", "prov/fast");
    p2.limits.model_retry = Some(
        ModelRetryOptions::new()
            .with_max_attempts(3)
            .with_initial_delay_ms(40)
            .with_max_delay_ms(100),
    );
    let mut opts2 = AgentServerOptions::new(
        dir2.path(),
        vec![define_profile(p2).unwrap()],
        vec![default_provider()],
    )
    .with_model_error_policy(ModelErrorPolicy::custom(move |ctx| {
        if let DefaultModelErrorDecision::Retry { delay_ms } = ctx.default_decision {
            odd.store(delay_ms as usize, Ordering::SeqCst);
        }
        ModelErrorDecision::use_default()
    }));
    opts2.protocol = Some(Arc::clone(&proto2) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(opts2).unwrap();
    let sess2 = srv2.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let mut w2 = sess2.watch(None).unwrap();
    let _ = w2.next().await.unwrap().unwrap();
    sess2.submit("jitter", None, None).await.unwrap();
    let evs2 = drain_watch_until(&mut w2, "turn_completed").await;
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let retry_ev = evs2.iter().find(|e| e["type"] == "attempt_retry").unwrap();
    assert_eq!(
        retry_ev["delayMs"].as_u64().unwrap(),
        observed_default_delay.load(Ordering::SeqCst) as u64,
        "use_default() must reuse exact precomputed default_decision delay without re-rolling jitter"
    );
    sess2.close().await;
    srv2.close().await;
}

// ============================================================================
// Layer 2: `compact_and_retry()` custom trigger + non-turn/repeat/unconfigured degradation
// ============================================================================

#[tokio::test]
async fn v140_layer2_compact_and_retry_and_safe_degradation() {
    let dir = tempfile::tempdir().unwrap();
    let big_seed = format!("history-unit-1 {}", "verbose-context-block ".repeat(80));
    let big_seed_c = big_seed.clone();
    let proto = ScriptedStreamProtocol::new(move |idx, _| match idx {
        // Turn 1 & Turn 2: seed 2 closed units (with verbose unit 1 so net token reduction holds).
        0 => ok_result_stream(text_reply(&big_seed_c)),
        1 => ok_result_stream(text_reply("history-unit-2")),
        // Turn 3 attempt 1: uncatalogued HTTP 400 `invalid-request` ("gateway token ceiling reached").
        2 => Err(Error::model("invalid-request", false).with_details(json!({
            "status": 400,
            "upstream": {"message": "gateway token ceiling reached"}
        }))),
        // BlockingCompact sideband call returns valid compaction plan covering all 5 closed units (u_1..u_5)!
        3 => {
            let plan = json!({
                "spans": [
                    {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Seed summary", "preservedRefs": null},
                    {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_5", "summary": null, "preservedRefs": null}
                ]
            })
            .to_string();
            ok_result_stream(text_reply(&plan))
        }
        // Turn 3 rebuilt attempt 1 after compaction succeeds!
        4 => ok_result_stream(text_reply("compacted-and-recovered")),
        // Case B: probe failure (purpose=Probe) -> degrades to fail
        5 => Err(Error::model("invalid-request", false).with_details(json!({
            "status": 400,
            "upstream": {"message": "gateway token ceiling reached"}
        }))),
        // Case C: Turn 4 attempt 1 fails -> BlockingCompact runs (idx 7) -> rebuilt attempt STILL fails (idx 8)
        //         -> second `compact_and_retry()` in same step sees `overflow_compacted == true`, degrades to `fail`!
        6 => Err(Error::model("invalid-request", false).with_details(json!({
            "status": 400,
            "upstream": {"message": "gateway token ceiling reached"}
        }))),
        7 => {
            let plan = json!({
                "spans": [
                    {"action": "compact", "startUnitId": "c_1", "endUnitId": "u_5", "summary": "Second summary", "preservedRefs": null},
                    {"action": "keep", "startUnitId": "u_6", "endUnitId": "u_7", "summary": null, "preservedRefs": null}
                ]
            })
            .to_string();
            ok_result_stream(text_reply(&plan))
        }
        _ => Err(Error::model("invalid-request", false).with_details(json!({
            "status": 400,
            "upstream": {"message": "gateway token ceiling reached"}
        }))),
    });

    let policy = ModelErrorPolicy::custom(|ctx| {
        if ctx.error.code == "invalid-request"
            && ctx
                .error
                .upstream_message()
                .is_some_and(|m| m.contains("gateway token ceiling"))
        {
            ModelErrorDecision::compact_and_retry()
        } else {
            ModelErrorDecision::use_default()
        }
    });

    let mut p = ProfileOptions::new("main", "compact_and_retry", "prov/fast");
    p.limits.model_retry = Some(fast_retry(2));
    p.context = Some(ContextOptions {
        headroom_tokens: Some(1024),
        compaction: Some(CompactionOptions::default()),
        ..Default::default()
    });
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    )
    .with_model_error_policy(policy);
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();

    sess.submit("seed 1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.submit("seed 2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Case A: Turn 3 triggers 1x BlockingCompact and succeeds!
    sess.submit("trigger custom compact", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("compacted-and-recovered")
    );
    assert_eq!(proto.call_count(), 5);

    // Case B: Same policy returning `compact_and_retry()` on `probe` degrades cleanly to `fail`!
    let probe_err = sess
        .conversations()
        .foreground()
        .unwrap()
        .probe("check", None, None, None)
        .await
        .unwrap_err();
    assert_eq!(probe_err.code, "invalid-request");
    assert_eq!(proto.call_count(), 6);

    // Case C: Double `compact_and_retry()` in the SAME step degrades to `fail` after 1x compaction!
    sess.submit("trigger double compact", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let t4 = sess.turns(Some("main")).unwrap().pop().unwrap();
    assert_eq!(t4["status"], json!("failed"));
    assert_eq!(t4["error"]["code"], json!("invalid-request"));

    sess.close().await;
    srv.close().await;

    // Case D: Profile WITHOUT compaction configured -> `compact_and_retry()` degrades cleanly to `fail`!
    let dir_nc = tempfile::tempdir().unwrap();
    let proto_nc = ScriptedStreamProtocol::new(|_, _| {
        Err(Error::model("invalid-request", false).with_details(json!({
            "status": 400,
            "upstream": {"message": "gateway token ceiling reached"}
        })))
    });
    let mut p_nc = ProfileOptions::new("main", "no-compaction", "prov/fast");
    p_nc.limits.model_retry = Some(fast_retry(2));
    let mut opts_nc = AgentServerOptions::new(
        dir_nc.path(),
        vec![define_profile(p_nc).unwrap()],
        vec![default_provider()],
    )
    .with_model_error_policy(ModelErrorPolicy::custom(|ctx| {
        assert!(!ctx.compaction_available);
        ModelErrorDecision::compact_and_retry()
    }));
    opts_nc.protocol = Some(Arc::clone(&proto_nc) as Arc<dyn Protocol>);
    let srv_nc = create_agent_server(opts_nc).unwrap();
    let sess_nc = srv_nc.create_session(CreateSessionOptions::new("main")).await.unwrap();
    sess_nc.submit("no comp", None, None).await.unwrap();
    sess_nc.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(proto_nc.call_count(), 1);
    assert_eq!(
        sess_nc.turns(Some("main")).unwrap().last().unwrap()["error"]["code"],
        json!("invalid-request")
    );
    sess_nc.close().await;
    srv_nc.close().await;
}

// ============================================================================
// Layer 2: Hard ceilings (maxAttempts, retryOnMidStream, maxTurnModelCalls,
//          turnDurationMs, cancel preemption) cannot be bypassed!
// ============================================================================

#[tokio::test]
async fn v140_layer2_hard_ceilings_and_preemption_cannot_be_bypassed() {
    let always_retry_10ms = || ModelErrorPolicy::custom(|_| ModelErrorDecision::retry_after_ms(10));

    // 1. `maxAttempts: 1` blocks custom retry.
    {
        let dir = tempfile::tempdir().unwrap();
        let proto = ScriptedStreamProtocol::new(|_, _| Err(Error::model("model-error", false)));
        let mut p = ProfileOptions::new("main", "max1", "prov/fast");
        p.limits.model_retry = Some(fast_retry(1));
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        )
        .with_model_error_policy(always_retry_10ms());
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("hi", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(proto.call_count(), 1);
        assert_eq!(
            sess.turns(Some("main")).unwrap().last().unwrap()["error"]["code"],
            json!("model-error")
        );
        sess.close().await;
        srv.close().await;
    }

    // 2. `retryOnMidStream: false` + `hadDelta: true` blocks custom retry.
    {
        let dir = tempfile::tempdir().unwrap();
        let proto = ScriptedStreamProtocol::new(|_, _| {
            Ok(Box::pin(futures_util::stream::iter(vec![
                Ok(json!({"type": "delta", "kind": "text", "text": "partial"})),
                Err(Error::model("model-error", false)),
            ])))
        });
        let mut p = ProfileOptions::new("main", "nomid", "prov/fast");
        p.limits.model_retry = Some(fast_retry(4).with_retry_on_mid_stream(false));
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        )
        .with_model_error_policy(always_retry_10ms());
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("hi", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(proto.call_count(), 1);
        assert_eq!(
            sess.turns(Some("main")).unwrap().last().unwrap()["error"]["code"],
            json!("model-error")
        );
        sess.close().await;
        srv.close().await;
    }

    // 3. `maxTurnModelCalls: 1` blocks custom retry and surfaces original `model-error` (NEVER `turn-model-limit`).
    {
        let dir = tempfile::tempdir().unwrap();
        let proto = ScriptedStreamProtocol::new(|_, _| Err(Error::model("model-error", false)));
        let mut p = ProfileOptions::new("main", "mcall1", "prov/fast");
        p.limits.max_turn_model_calls = Some(1);
        p.limits.model_retry = Some(fast_retry(4));
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        )
        .with_model_error_policy(always_retry_10ms());
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("hi", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(proto.call_count(), 1);
        assert_eq!(
            sess.turns(Some("main")).unwrap().last().unwrap()["error"]["code"],
            json!("model-error")
        );
        sess.close().await;
        srv.close().await;
    }

    // 4. `turnDurationMs`:
    //    (a) `0 < rem <= delay` -> degrades to original `model-error` (no oversleep);
    //    (b) custom smaller delay `< rem` -> retries and succeeds;
    //    (c) deadline expires during callback (`rem <= 0`) -> `408 turn-duration-exceeded`!
    {
        // (a) 0 < rem (~120ms) <= delay (500ms) -> fails immediately with original `model-error`.
        let dir = tempfile::tempdir().unwrap();
        let proto = ScriptedStreamProtocol::new(|_, _| Err(Error::model("model-error", false)));
        let mut p = ProfileOptions::new("main", "td_a", "prov/fast");
        p.limits.turn_duration_ms = Some(150);
        p.limits.model_retry = Some(
            ModelRetryOptions::new()
                .with_max_attempts(3)
                .with_initial_delay_ms(500)
                .with_max_delay_ms(500),
        );
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        )
        .with_model_error_policy(ModelErrorPolicy::custom(|_| ModelErrorDecision::retry_after_ms(500)));
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("td_a", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(proto.call_count(), 1);
        assert_eq!(
            sess.turns(Some("main")).unwrap().last().unwrap()["error"]["code"],
            json!("model-error")
        );
        sess.close().await;
        srv.close().await;

        // (b) Custom smaller delay (5ms < ~300ms remaining) overrides default Fail and succeeds!
        let dir_b = tempfile::tempdir().unwrap();
        let proto_b = ScriptedStreamProtocol::new(|idx, _| match idx {
            0 => Err(Error::model("transport", true)
                .with_details(json!({"transport": {"source": "send-exception", "elapsedMs": 1}}))),
            _ => ok_result_stream(text_reply("beat-deadline")),
        });
        let saw_default_fail = Arc::new(AtomicBool::new(false));
        let sdf = Arc::clone(&saw_default_fail);
        let mut p_b = ProfileOptions::new("main", "td_b", "prov/fast");
        p_b.limits.turn_duration_ms = Some(400);
        p_b.limits.model_retry = Some(
            ModelRetryOptions::new()
                .with_max_attempts(3)
                .with_initial_delay_ms(2_000)
                .with_max_delay_ms(2_000),
        );
        let mut opts_b = AgentServerOptions::new(
            dir_b.path(),
            vec![define_profile(p_b).unwrap()],
            vec![default_provider()],
        )
        .with_model_error_policy(ModelErrorPolicy::custom(move |ctx| {
            if ctx.default_decision == DefaultModelErrorDecision::Fail {
                sdf.store(true, Ordering::SeqCst);
            }
            ModelErrorDecision::retry_after_ms(5)
        }));
        opts_b.protocol = Some(Arc::clone(&proto_b) as Arc<dyn Protocol>);
        let srv_b = create_agent_server(opts_b).unwrap();
        let sess_b = srv_b.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess_b.submit("td_b", None, None).await.unwrap();
        sess_b.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert!(saw_default_fail.load(Ordering::SeqCst));
        assert_eq!(proto_b.call_count(), 2);
        assert_eq!(
            sess_b.turns(Some("main")).unwrap().last().unwrap()["output"],
            json!("beat-deadline")
        );
        sess_b.close().await;
        srv_b.close().await;

        // (c) Deadline expires while policy callback executes -> `turn-duration-exceeded`!
        let dir_c = tempfile::tempdir().unwrap();
        let proto_c = ScriptedStreamProtocol::new(|_, _| Err(Error::model("model-error", false)));
        let mut p_c = ProfileOptions::new("main", "td_c", "prov/fast");
        p_c.limits.turn_duration_ms = Some(50);
        p_c.limits.model_retry = Some(fast_retry(3));
        let mut opts_c = AgentServerOptions::new(
            dir_c.path(),
            vec![define_profile(p_c).unwrap()],
            vec![default_provider()],
        )
        .with_model_error_policy(ModelErrorPolicy::custom(|_| {
            std::thread::sleep(Duration::from_millis(80));
            ModelErrorDecision::retry_after_ms(5)
        }));
        opts_c.protocol = Some(Arc::clone(&proto_c) as Arc<dyn Protocol>);
        let srv_c = create_agent_server(opts_c).unwrap();
        let sess_c = srv_c.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess_c.submit("td_c", None, None).await.unwrap();
        sess_c.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(proto_c.call_count(), 1);
        assert_eq!(
            sess_c.turns(Some("main")).unwrap().last().unwrap()["error"]["code"],
            json!("turn-duration-exceeded")
        );
        sess_c.close().await;
        srv_c.close().await;
    }

    // 5. Cancel during attempt NEVER invokes `modelErrorPolicy`; cancel during sleep writes no phantom `attempt:2`.
    {
        let dir = tempfile::tempdir().unwrap();
        let entered = Arc::new(Notify::new());
        let entered_cb = Arc::clone(&entered);
        let policy_calls = Arc::new(AtomicUsize::new(0));
        let pc = Arc::clone(&policy_calls);
        let proto = ScriptedStreamProtocol::new(move |_, _| {
            let n = Arc::clone(&entered_cb);
            Ok(Box::pin(futures_util::stream::once(async move {
                n.notify_one();
                tokio::time::sleep(Duration::from_secs(10)).await;
                Err(Error::model("transport", true))
            })))
        });
        let mut p = ProfileOptions::new("main", "cancel_preempt", "prov/fast");
        p.limits.model_retry = Some(fast_retry(4));
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        )
        .with_model_error_policy(ModelErrorPolicy::custom(move |_| {
            pc.fetch_add(1, Ordering::SeqCst);
            ModelErrorDecision::retry_after_ms(5)
        }));
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("wait-then-cancel", None, None).await.unwrap();
        entered.notified().await;
        sess.conversation("main")
            .unwrap()
            .cancel(false, None)
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(
            policy_calls.load(Ordering::SeqCst),
            0,
            "cancel preemption MUST NOT invoke modelErrorPolicy"
        );
        sess.close().await;
        srv.close().await;
    }
}

// ============================================================================
// Layer 2: All 5 purposes (`Turn`, `Sideband`, `Probe`, `Compaction`, `Recall`)
//          + Panic isolation (`catch_unwind`) + `turns()` projection
// ============================================================================

#[tokio::test]
async fn v140_layer2_all_five_purposes_and_panic_isolation_across_paths() {
    // Part A: All 5 purposes (`Turn`, `Sideband`, `Probe`, `Compaction`, `Recall`) receive accurate
    //         `purpose`, `provider_id`, `protocol`, and `turn_id` (`Some` ONLY for `Turn`).
    let dir = tempfile::tempdir().unwrap();
    let seen = Arc::new(Mutex::new(Vec::<(ModelErrorPurpose, bool, String, ModelProtocol)>::new()));
    let seen_cb = Arc::clone(&seen);
    let big_reply = format!("archived-fact-99 {}", "segment ".repeat(2000));
    let big_reply_c = big_reply.clone();

    let proto = ScriptedStreamProtocol::new(move |idx, _| match idx {
        // 0: Turn 1 attempt 1 fails -> custom policy retries -> 1: Turn 1 attempt 2 succeeds with big reply
        0 => Err(Error::model("model-error", false)),
        1 => ok_result_stream(text_reply(&big_reply_c)),
        // 2: Turn 2 succeeds (gives compaction a second unit to keep)
        2 => ok_result_stream(text_reply("kept-unit")),
        // 3: Sideband attempt 1 fails -> policy retries -> 4: Sideband succeeds
        3 => Err(Error::model("model-error", false)),
        4 => ok_result_stream(text_reply("sb-ok")),
        // 5: Probe attempt 1 fails -> policy retries -> 6: Probe succeeds
        5 => Err(Error::model("model-error", false)),
        6 => ok_result_stream(text_reply("probe-ok")),
        // 7: Compaction attempt 1 fails -> policy retries -> 8: Compaction succeeds
        7 => Err(Error::model("model-error", false)),
        8 => {
            let plan = json!({
                "spans": [
                    {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Fact 99", "preservedRefs": null},
                    {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": null, "preservedRefs": null}
                ]
            })
            .to_string();
            ok_result_stream(text_reply(&plan))
        }
        // 9: Turn 3 step 1 invokes `recall_context` with question over `c_1`
        9 => ok_result_stream(tool_reply(vec![json!({
            "id": "rc1",
            "name": "recall_context",
            "arguments": r#"{"startUnitId":"c_1","endUnitId":"c_1","question":"what fact?"}"#
        })])),
        // 10: Recall attempt 1 fails -> policy retries -> 11: Recall succeeds
        10 => Err(Error::model("model-error", false)),
        11 => ok_result_stream(text_reply("synthesized-fact-99")),
        // 12: Turn 3 step 2 completes
        _ => ok_result_stream(text_reply("done-all-5")),
    });

    let multi_proto_provider = json!({
        "id": "prov",
        "type": "openai-responses",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [
            {"id": "fast", "contextTokens": 65_536, "maxOutputTokens": 4_096}
        ]
    });

    let mut p = ProfileOptions::new("main", "all-5", "prov/fast");
    p.limits.model_retry = Some(fast_retry(3));
    p.context = Some(ContextOptions {
        headroom_tokens: Some(1024),
        compaction: Some(CompactionOptions::default()),
        recall_synthesis: Some(true),
        ..Default::default()
    });
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![multi_proto_provider],
    )
    .with_model_error_policy(ModelErrorPolicy::custom(move |ctx| {
        seen_cb.lock().unwrap().push((
            ctx.purpose,
            ctx.turn_id.is_some(),
            ctx.provider_id.clone(),
            ctx.protocol,
        ));
        ModelErrorDecision::retry_after_ms(1)
    }));
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();

    // 1. Turn
    sess.submit("turn 1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.submit("turn 2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    // 2. Sideband
    let sb = sess
        .run_sideband_for("main", SidebandOptions::new("sideband prompt"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sb["text"], json!("sb-ok"));
    // 3. Probe
    let pr = sess
        .conversations()
        .foreground()
        .unwrap()
        .probe_with(ProbeOptions::new("probe prompt"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pr["text"], json!("probe-ok"));
    // 4. Compaction
    sess.compact(None, Some(CompactOptions::with_focus("all")))
        .await
        .unwrap();
    // 5. Recall
    sess.submit("recall now", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess.turns(Some("main")).unwrap().last().unwrap()["output"],
        json!("done-all-5")
    );

    let recorded = seen.lock().unwrap().clone();
    assert_eq!(
        recorded,
        vec![
            (ModelErrorPurpose::Turn, true, "prov".into(), ModelProtocol::OpenaiResponses),
            (ModelErrorPurpose::Sideband, false, "prov".into(), ModelProtocol::OpenaiResponses),
            (ModelErrorPurpose::Probe, false, "prov".into(), ModelProtocol::OpenaiResponses),
            (ModelErrorPurpose::Compaction, false, "prov".into(), ModelProtocol::OpenaiResponses),
            (ModelErrorPurpose::Recall, false, "prov".into(), ModelProtocol::OpenaiResponses),
        ]
    );
    sess.close().await;
    srv.close().await;

    // Part B: Panic isolation (`catch_unwind`) across `turn`, `sideband`, `probe`, `recall`, and `compaction`!
    {
        let dir_p = tempfile::tempdir().unwrap();
        let proto_p = ScriptedStreamProtocol::new(|_, _| {
            Ok(Box::pin(futures_util::stream::iter(vec![
                Ok(json!({"type": "usage", "usage": {"input": 17, "output": 4}})),
                Err(Error::model("transport", true)
                    .with_details(json!({"transport": {"source": "send-exception", "elapsedMs": 2}}))),
            ])))
        });
        let mut p_p = ProfileOptions::new("main", "panic", "prov/fast");
        p_p.limits.model_retry = Some(fast_retry(4));
        let mut opts_p = AgentServerOptions::new(
            dir_p.path(),
            vec![define_profile(p_p).unwrap()],
            vec![default_provider()],
        )
        .with_model_error_policy(ModelErrorPolicy::custom(|_| panic!("intentional test panic")));
        opts_p.protocol = Some(Arc::clone(&proto_p) as Arc<dyn Protocol>);
        let srv_p = create_agent_server(opts_p).unwrap();
        let sess_p = srv_p.create_session(CreateSessionOptions::new("main")).await.unwrap();

        // Turn panic -> `turn_failed` with `invalid-model-error-policy { reason: "callback-threw" }`,
        // `turns()` omits `retryable`, original `attempt:1` preserves `transport` + partial usage!
        sess_p.submit("panic turn", None, None).await.unwrap();
        sess_p.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(proto_p.call_count(), 1);
        let turn_rec = sess_p.turns(Some("main")).unwrap().pop().unwrap();
        assert_eq!(turn_rec["status"], json!("failed"));
        assert_eq!(turn_rec["error"]["code"], json!("invalid-model-error-policy"));
        assert_eq!(turn_rec["error"]["details"], json!({"reason": "callback-threw"}));
        assert!(
            turn_rec.get("retryable").is_none() && turn_rec["error"].get("retryable").is_none(),
            "non-model invalid-model-error-policy MUST omit retryable in turns(): {turn_rec}"
        );
        assert_eq!(turn_rec["details"], json!({"reason": "callback-threw"}));
        // Verify persisted attempt:1 retained original `transport` code + partial usage (17/4)!
        let jpath = dir_p.path().join(format!("sessions/{}/journal.jsonl", sess_p.session_id()));
        let recs = read_journal_records(&jpath);
        let att_failed = recs
            .iter()
            .rev()
            .find(|c| {
                c["id"].as_str().is_some_and(|id| id.starts_with("attempt:") && id.ends_with(":1"))
                    && c["value"]["status"] == json!("failed")
            })
            .expect("attempt:1 failed record must exist");
        assert_eq!(att_failed["value"]["error"]["code"], json!("transport"));
        assert_eq!(att_failed["value"]["usage"]["input"], json!(17));

        // Sideband & Probe panics -> `400 invalid-model-error-policy { reason: "callback-threw" }`!
        let sb_err = sess_p
            .run_sideband_for("main", SidebandOptions::new("sb panic"))
            .await
            .unwrap_err();
        assert_eq!(sb_err.code, "invalid-model-error-policy");
        assert_eq!(sb_err.status, 400);
        assert_eq!(sb_err.details, Some(json!({"reason": "callback-threw"})));

        let pr_err = sess_p
            .conversations()
            .foreground()
            .unwrap()
            .probe("pr panic", None, None, None)
            .await
            .unwrap_err();
        assert_eq!(pr_err.code, "invalid-model-error-policy");
        assert_eq!(pr_err.status, 400);
        assert_eq!(pr_err.details, Some(json!({"reason": "callback-threw"})));

        sess_p.close().await;
        srv_p.close().await;
    }

    // Part C: Panic inside `recall` degrades to `synthesisStatus: "unavailable"` without failing turn;
    //         Panic inside `BlockingCompact` (triggered by `context-overflow`) emits `compaction_settled(failed)`
    //         and preserves upstream `context-overflow`!
    {
        let dir_d = tempfile::tempdir().unwrap();
        let big_body = format!("archived-fact-panic {}", "detail ".repeat(2200));
        let big_body_c = big_body.clone();
        let proto_d = ScriptedStreamProtocol::new(move |idx, _| match idx {
            0 => ok_result_stream(text_reply(&big_body_c)),
            1 => ok_result_stream(text_reply("kept")),
            // Manual compaction succeeds cleanly (no error so policy not triggered)
            2 => {
                let plan = json!({
                    "spans": [
                        {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Summary", "preservedRefs": null},
                        {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": null, "preservedRefs": null}
                    ]
                })
                .to_string();
                ok_result_stream(text_reply(&plan))
            }
            // Turn 3 invokes `recall_context`
            3 => ok_result_stream(tool_reply(vec![json!({
                "id": "rc_panic",
                "name": "recall_context",
                "arguments": r#"{"startUnitId":"c_1","endUnitId":"c_1","question":"what happened?"}"#
            })])),
            // Recall synthesis hits transport error -> policy panics on `Recall`!
            4 => Err(Error::model("transport", true)),
            // Turn 3 completes normally receiving degraded verbatim receipt!
            5 => ok_result_stream(text_reply("survived-recall-panic")),
            // Turn 4 hits `context-overflow` -> triggers BlockingCompact -> compaction hits transport -> policy panics on `Compaction`!
            6 => Err(Error::model("context-overflow", false)),
            _ => Err(Error::model("transport", true)),
        });

        let mut p_d = ProfileOptions::new("main", "degrade", "prov/fast");
        p_d.limits.model_retry = Some(fast_retry(3));
        p_d.context = Some(ContextOptions {
            headroom_tokens: Some(1024),
            compaction: Some(CompactionOptions::default()),
            recall_synthesis: Some(true),
            ..Default::default()
        });
        let mut opts_d = AgentServerOptions::new(
            dir_d.path(),
            vec![define_profile(p_d).unwrap()],
            vec![default_provider()],
        )
        .with_model_error_policy(ModelErrorPolicy::custom(|ctx| match ctx.purpose {
            ModelErrorPurpose::Recall | ModelErrorPurpose::Compaction => {
                panic!("boom in sub-call")
            }
            _ => ModelErrorDecision::use_default(),
        }));
        opts_d.protocol = Some(Arc::clone(&proto_d) as Arc<dyn Protocol>);
        let srv_d = create_agent_server(opts_d).unwrap();
        let sess_d = srv_d.create_session(CreateSessionOptions::new("main")).await.unwrap();

        sess_d.submit("t1", None, None).await.unwrap();
        sess_d.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        sess_d.submit("t2", None, None).await.unwrap();
        sess_d.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        sess_d.compact(None, Some(CompactOptions::with_focus("all"))).await.unwrap();

        // Recall panic degrades gracefully with `synthesisStatus: "unavailable"`, parent turn succeeds!
        sess_d.submit("t3 recall", None, None).await.unwrap();
        sess_d.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(
            sess_d.turns(Some("main")).unwrap().last().unwrap()["output"],
            json!("survived-recall-panic")
        );
        let facts = sess_d.tool_facts(Some("main"), None, None, 0).unwrap();
        let rc_fact = facts.iter().find(|f| f["name"] == "recall_context").unwrap();
        let rc_val = sess_d.tool_value(rc_fact["callRef"].as_str().unwrap()).unwrap().unwrap();
        assert_eq!(rc_val["mode"], json!("verbatim"));
        assert_eq!(rc_val["synthesized"], json!(false));
        assert_eq!(rc_val["synthesisStatus"], json!("unavailable"));

        // Compaction panic emits `compaction_settled(failed)` and NEVER masks upstream `context-overflow`!
        let mut wd = sess_d.watch(None).unwrap();
        let _ = wd.next().await.unwrap().unwrap();
        sess_d.submit("t4 overflow", None, None).await.unwrap();
        let evs_d = drain_watch_until(&mut wd, "turn_failed").await;
        sess_d.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let comp_settled = evs_d
            .iter()
            .find(|e| e["type"] == "compaction_settled")
            .expect("must emit compaction_settled");
        assert_eq!(comp_settled["status"], json!("failed"));
        assert_eq!(comp_settled["compacted"], json!(false));
        assert_eq!(
            sess_d.turns(Some("main")).unwrap().last().unwrap()["error"]["code"],
            json!("context-overflow"),
            "compaction policy panic MUST NOT mask upstream context-overflow"
        );
        sess_d.close().await;
        srv_d.close().await;
    }
}

// ============================================================================
// Layer 2: `implementationHash` v7 invariance across cold restart policy swap
// ============================================================================

#[tokio::test]
async fn v140_layer2_implementation_hash_v7_invariant_across_policy_change() {
    let dir = tempfile::tempdir().unwrap();
    let prof = define_profile(ProfileOptions::new("main", "hash check", "prov/fast")).unwrap();

    let srv1 = create_agent_server(AgentServerOptions::new(
        dir.path(),
        vec![prof.clone()],
        vec![default_provider()],
    ))
    .unwrap();
    let mut create_opts = CreateSessionOptions::new("main");
    create_opts.session_id = Some("hash-s1".into());
    let sess1 = srv1.create_session(create_opts).await.unwrap();
    let hash1 = sess1.view().unwrap()["implementation"]["boundHash"]
        .as_str()
        .unwrap()
        .to_owned();
    sess1.close().await;
    srv1.close().await;

    // Cold reopen with a custom `ModelErrorPolicy` MUST produce the exact same implementationHash v7
    // and report `compatible: true` (zero 409).
    let srv2 = create_agent_server(
        AgentServerOptions::new(dir.path(), vec![prof], vec![default_provider()])
            .with_model_error_policy(ModelErrorPolicy::custom(|_| ModelErrorDecision::fail())),
    )
    .unwrap();
    let sess2 = srv2.open_session("hash-s1").await.unwrap();
    let impl_view = sess2.view().unwrap()["implementation"].clone();
    assert_eq!(impl_view["boundHash"], json!(hash1));
    assert_eq!(impl_view["availableHash"], json!(hash1));
    assert_eq!(impl_view["compatible"], json!(true));
    sess2.close().await;
    srv2.close().await;
}
