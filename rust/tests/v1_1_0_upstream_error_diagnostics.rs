//! v1.1.0 integration & adversarial regression suite (`session-service@1.1.0`, `model-catalog@1.1.0`):
//! - Bounded unredacted upstream error diagnostics (`<= 4096` UTF-8 bytes) across HTTP non-2xx,
//!   2xx non-SSE, and SSE error frames, persisted identically on `attempt.error.details`,
//!   `turn.error.details`, live `WatchStream` (`attempt_retry`, `turn_failed`), active/cold
//!   `Session::turns()`, and lock-free `SessionInspector::turns()`.
//! - Per-code `public_diagnostics` sanitization (unknown keys, out-of-range numbers, `invalid-stream`
//!   mutual exclusion, HTTP 407 zero-body/zero-details invariance, plain-text vs raw HTML skip).
//! - `GENERIC_OVERFLOW_ERROR_TYPES` parity (`invalid_request`, ASCII case-insensitive match,
//!   auto `BlockingCompact` recovery, and rejection of non-400/413 numeric `code` values).

use std::collections::VecDeque;
use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures_util::StreamExt;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CompactionOptions, ContextOptions, CreateSessionOptions, DefaultProtocol,
    Error, ModelRetryOptions, ModelStream, ProfileLimits, ProfileOptions, Protocol,
    create_agent_server, define_profile,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct RawHttpReply {
    status: u16,
    reason: &'static str,
    content_type: &'static str,
    extra_headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
}

impl RawHttpReply {
    fn json_status(status: u16, body: Value) -> Self {
        Self {
            status,
            reason: "Err",
            content_type: "application/json",
            extra_headers: vec![],
            body: body.to_string().into_bytes(),
        }
    }

    fn json_status_headers(status: u16, headers: Vec<(&'static str, &str)>, body: Value) -> Self {
        Self {
            status,
            reason: "Err",
            content_type: "application/json",
            extra_headers: headers
                .into_iter()
                .map(|(k, v)| (k, v.to_owned()))
                .collect(),
            body: body.to_string().into_bytes(),
        }
    }

    fn text_status(status: u16, content_type: &'static str, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            reason: "Err",
            content_type,
            extra_headers: vec![],
            body: body.into(),
        }
    }

    fn sse(body: impl Into<Vec<u8>>) -> Self {
        Self {
            status: 200,
            reason: "OK",
            content_type: "text/event-stream",
            extra_headers: vec![],
            body: body.into(),
        }
    }

    fn sse_text(text: &str) -> Self {
        let f1 = json!({
            "choices": [{"index": 0, "delta": {"content": text}, "finish_reason": null}]
        });
        let f2 = json!({
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": 50, "completion_tokens": 12}
        });
        Self::sse(format!("data: {f1}\n\ndata: {f2}\n\ndata: [DONE]\n\n"))
    }
}

async fn spawn_scripted_http(
    replies: Vec<RawHttpReply>,
) -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let queue = Arc::new(Mutex::new(VecDeque::from(replies)));
    let hits = Arc::new(AtomicUsize::new(0));
    let q_bg = Arc::clone(&queue);
    let hits_bg = Arc::clone(&hits);
    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let reply = q_bg.lock().unwrap().pop_front();
            hits_bg.fetch_add(1, Ordering::SeqCst);
            let Some(reply) = reply else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut content_length: usize = 0;
                let mut header_end: Option<usize> = None;
                loop {
                    match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            buf.extend_from_slice(&tmp[..n]);
                            if header_end.is_none()
                                && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                            {
                                header_end = Some(pos + 4);
                                let hdr_str = String::from_utf8_lossy(&buf[..pos]);
                                for line in hdr_str.lines() {
                                    if let Some((k, v)) = line.split_once(':')
                                        && k.trim().eq_ignore_ascii_case("content-length")
                                    {
                                        content_length = v.trim().parse().unwrap_or(0);
                                    }
                                }
                            }
                            if let Some(end) = header_end
                                && buf.len() >= end + content_length
                            {
                                break;
                            }
                        }
                    }
                }
                let mut head = format!(
                    "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\n",
                    reply.status,
                    reply.reason,
                    reply.content_type,
                    reply.body.len()
                );
                for (k, v) in &reply.extra_headers {
                    head.push_str(&format!("{k}: {v}\r\n"));
                }
                head.push_str("Connection: close\r\n\r\n");
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(&reply.body).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    (format!("http://{addr}/v1"), hits, handle)
}

fn chat_provider(base_url: &str) -> Value {
    json!({
        "id": "live",
        "type": "chat-completions",
        "baseUrl": base_url,
        "auth": {"scheme": "bearer", "credentialRef": "api-key"},
        "models": [{"id": "m1", "contextTokens": 200_000, "maxOutputTokens": 4_096}],
    })
}

async fn drain_watch_until(watch: &mut solaris_agent::WatchStream, target_type: &str) -> Vec<Value> {
    let mut out = Vec::new();
    while let Ok(Some(Ok(ev))) = tokio::time::timeout(Duration::from_secs(5), watch.next()).await {
        let matched = ev["type"].as_str() == Some(target_type);
        out.push(ev);
        if matched {
            break;
        }
    }
    out
}

fn collect_attempt_records(journal_path: &std::path::Path) -> Vec<Value> {
    let raw = fs::read_to_string(journal_path).unwrap();
    let mut attempts = Vec::new();
    for line in raw.lines() {
        let entry: Value = serde_json::from_str(line).unwrap();
        for ch in entry["changes"].as_array().into_iter().flatten() {
            if ch["id"].as_str().is_some_and(|k| k.starts_with("attempt:"))
                && ch["value"].is_object()
            {
                attempts.push(ch["value"].clone());
            }
        }
    }
    attempts
}

#[tokio::test]
async fn v110_http_400_invalid_request_persists_unredacted_upstream_across_all_surfaces() {
    let dir = tempfile::tempdir().unwrap();
    let raw_msg = "Invalid schema for tool foo: Bearer sk-raw-unredacted-123 https://gw.example/v1/schema";
    let (base_url, _hits, srv_h) = spawn_scripted_http(vec![
        RawHttpReply::json_status(
            400,
            json!({
                "error": {
                    "type": "invalid_request_error",
                    "code": "invalid_schema",
                    "message": format!("  {raw_msg}  "),
                }
            }),
        ),
        RawHttpReply::json_status(
            422,
            json!({
                "message": "   ",
                "detail": "  FastAPI validation detail: missing field `x`  ",
            }),
        ),
    ])
    .await;

    let mut prof = ProfileOptions::new("main", "v1.1.0 400 diagnostics", "live/m1");
    prof.limits.model_retry = Some(ModelRetryOptions::disabled());
    let profile = define_profile(prof).unwrap();

    let mut opts = AgentServerOptions::new(dir.path(), vec![profile.clone()], vec![chat_provider(&base_url)]);
    opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-cred".into()) })));
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let sid = sess.session_id().to_owned();

    let mut watch = sess.watch(None).unwrap();
    let _snap = watch.next().await.unwrap().unwrap();

    // Turn 1: HTTP 400 with type + code + raw unredacted message
    sess.submit("trigger 400", None, None).await.unwrap();
    let evs = drain_watch_until(&mut watch, "turn_failed").await;
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let expected_details = json!({
        "status": 400,
        "upstream": {
            "type": "invalid_request_error",
            "code": "invalid_schema",
            "message": raw_msg,
        }
    });

    let tf = evs.iter().find(|e| e["type"] == "turn_failed").unwrap();
    assert_eq!(tf["code"], json!("invalid-request"));
    assert_eq!(tf["details"], expected_details);
    assert_eq!(tf["error"]["details"], expected_details);

    // Live Session::turns(), ConversationHandle::turns(), and lock-free SessionInspector::turns()
    let live_turns = sess.turns(None).unwrap();
    let conv_turns = sess.conversation("main").unwrap().turns().unwrap();
    let insp = srv.inspect_session(&sid).await.unwrap();
    let insp_turns = insp.turns(None, None).unwrap();
    for turns in [&live_turns, &conv_turns, &insp_turns] {
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0]["status"], json!("failed"));
        assert_eq!(turns[0]["retryable"], json!(false));
        assert_eq!(turns[0]["details"], expected_details);
        assert_eq!(turns[0]["error"]["details"], expected_details);
    }
    insp.close();

    // Turn 2: HTTP 422 flat JSON with whitespace `message` falling back to `detail`
    sess.submit("trigger 422 detail fallback", None, None).await.unwrap();
    let evs2 = drain_watch_until(&mut watch, "turn_failed").await;
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let tf2 = evs2.iter().find(|e| e["type"] == "turn_failed").unwrap();
    assert_eq!(
        tf2["details"],
        json!({
            "status": 422,
            "upstream": {
                "message": "FastAPI validation detail: missing field `x`"
            }
        })
    );
    drop(watch);

    // Verify journal persistence on BOTH attempt.error.details and turn.error.details (and NO retryable persisted)
    let jpath = dir.path().join("sessions").join(&sid).join("journal.jsonl");
    let attempts = collect_attempt_records(&jpath);
    assert!(
        attempts
            .iter()
            .any(|a| a["status"] == "failed" && a["error"]["details"] == expected_details),
        "attempt.error.details must persist bounded upstream: {attempts:?}"
    );
    let raw_j = fs::read_to_string(&jpath).unwrap();
    for line in raw_j.lines() {
        let entry: Value = serde_json::from_str(line).unwrap();
        for ch in entry["changes"].as_array().into_iter().flatten() {
            if ch["id"].as_str().is_some_and(|k| k.contains(":turn:")) {
                assert!(ch["value"].get("retryable").is_none());
            }
        }
    }

    sess.close().await;
    srv.close().await;

    // Cold reopen parity
    let mut opts2 = AgentServerOptions::new(dir.path(), vec![profile], vec![chat_provider(&base_url)]);
    opts2.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-cred".into()) })));
    let srv2 = create_agent_server(opts2).unwrap();
    let reopened = srv2.open_session(&sid).await.unwrap();
    let cold_turns = reopened.turns(None).unwrap();
    assert_eq!(cold_turns.len(), 2);
    assert_eq!(cold_turns[0]["retryable"], json!(false));
    assert_eq!(cold_turns[0]["details"], expected_details);
    assert_eq!(cold_turns[0]["error"]["details"], expected_details);
    assert_eq!(cold_turns[1]["details"], tf2["details"]);
    reopened.close().await;
    srv2.close().await;
    srv_h.abort();
}

#[tokio::test]
async fn v110_http_401_403_429_502_407_plaintext_and_html_skip() {
    let dir = tempfile::tempdir().unwrap();
    let (base_url, _hits, srv_h) = spawn_scripted_http(vec![
        // 0. HTTP 401 -> model-auth
        RawHttpReply::json_status(
            401,
            json!({"error": {"type": "authentication_error", "message": "Invalid API key Bearer sk-abc"}}),
        ),
        // 1. HTTP 403 -> model-auth
        RawHttpReply::json_status(
            403,
            json!({"error": {"type": "permission_error", "code": "org_blocked", "message": "Org denied"}}),
        ),
        // 2. HTTP 429 with Retry-After: 0 -> rate-limit (retry attempt 1)
        RawHttpReply::json_status_headers(
            429,
            vec![("Retry-After", "0")],
            json!({"error": {"type": "rate_limit_error", "message": "TPM limit reached"}}),
        ),
        // 3. HTTP 502 JSON -> transport + upstream (retry attempt 2, exhausts max_attempts=2)
        RawHttpReply::json_status(
            502,
            json!({"error": {"type": "bad_gateway", "message": "upstream overloaded"}}),
        ),
        // 4. HTTP 407 -> fast-return invalid-request with ZERO details
        RawHttpReply::json_status_headers(
            407,
            vec![("Retry-After", "9")],
            json!({"error": {"code": "context_length_exceeded", "message": "PROXY_SECRET_407"}}),
        ),
        // 5. HTTP 502 plain text -> transport + upstream.message
        RawHttpReply::text_status(502, "text/plain", "  Bad Gateway: pool exhausted  "),
        // 6. HTTP 502 raw <!DOCTYPE html> -> transport WITHOUT upstream
        RawHttpReply::text_status(
            502,
            "text/html",
            "  <!DOCTYPE html><html><body>502 Bad Gateway</body></html>",
        ),
        // 7. HTTP 400 raw <HTML> -> invalid-request {status: 400} WITHOUT upstream
        RawHttpReply::text_status(400, "text/html", "\n<HTML><body>Bad Request</body></HTML>"),
        // 8. HTTP 400 plain text -> invalid-request {status: 400, upstream: {message}}
        RawHttpReply::text_status(400, "text/plain", "  Malformed JSON payload  "),
    ])
    .await;

    // Direct wire checks for 401, 403, 407, plain-text, and HTML skip via DefaultProtocol
    let proto = DefaultProtocol::new();
    let prov = chat_provider(&base_url);
    let make_req = || {
        json!({
            "provider": prov,
            "payload": {"model": "m1", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
            "secret": "sk-cred",
        })
    };

    // 0: 401
    let e401 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e401.code, "model-auth");
    assert!(!e401.retryable);
    assert_eq!(
        e401.details,
        Some(json!({
            "status": 401,
            "upstream": {"type": "authentication_error", "message": "Invalid API key Bearer sk-abc"}
        }))
    );

    // 1: 403
    let e403 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e403.code, "model-auth");
    assert_eq!(
        e403.details,
        Some(json!({
            "status": 403,
            "upstream": {"type": "permission_error", "code": "org_blocked", "message": "Org denied"}
        }))
    );

    // 2 & 3: End-to-end Session retry (`429` attempt_retry -> `502` turn_failed)
    let mut prof = ProfileOptions::new("main", "retry + upstream", "live/m1");
    prof.limits.model_retry = Some(
        ModelRetryOptions::new()
            .with_max_attempts(2)
            .with_initial_delay_ms(1)
            .with_max_delay_ms(5),
    );
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![prov.clone()],
    );
    opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-cred".into()) })));
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let mut watch = sess.watch(None).unwrap();
    let _snap = watch.next().await.unwrap().unwrap();

    sess.submit("trigger 429 then 502", None, None).await.unwrap();
    let evs = drain_watch_until(&mut watch, "turn_failed").await;
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let retry_ev = evs
        .iter()
        .find(|e| e["type"] == "attempt_retry")
        .expect("attempt_retry emitted after 429");
    assert_eq!(retry_ev["code"], json!("rate-limit"));
    assert_eq!(
        retry_ev["details"],
        json!({
            "status": 429,
            "retryAfterMs": 0,
            "upstream": {"type": "rate_limit_error", "message": "TPM limit reached"}
        })
    );

    let tf = evs.iter().find(|e| e["type"] == "turn_failed").unwrap();
    assert_eq!(tf["code"], json!("transport"));
    assert_eq!(tf["details"]["transport"]["source"], json!("http-response-5xx"));
    assert_eq!(tf["details"]["transport"]["status"], json!(502));
    assert_eq!(
        tf["details"]["upstream"],
        json!({"type": "bad_gateway", "message": "upstream overloaded"})
    );
    let turns = sess.turns(None).unwrap();
    assert_eq!(turns[0]["retryable"], json!(true));
    assert_eq!(turns[0]["details"], tf["details"]);
    drop(watch);
    sess.close().await;
    srv.close().await;

    // 4: 407 fast-return (zero details, zero Retry-After)
    let e407 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e407.code, "invalid-request");
    assert!(!e407.retryable);
    assert_eq!(e407.retry_after_ms, 0);
    assert_eq!(e407.details, None);

    // 5: 502 plain text -> transport + upstream.message
    let e502_plain = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e502_plain.code, "transport");
    let d5 = e502_plain.details.unwrap();
    assert_eq!(d5["transport"]["source"], json!("http-response-5xx"));
    assert_eq!(d5["transport"]["status"], json!(502));
    assert_eq!(
        d5["upstream"],
        json!({"message": "Bad Gateway: pool exhausted"})
    );

    // 6: 502 raw <!DOCTYPE html> -> transport WITHOUT upstream
    let e502_html = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e502_html.code, "transport");
    let d6 = e502_html.details.unwrap();
    assert_eq!(d6["transport"]["status"], json!(502));
    assert!(d6.get("upstream").is_none(), "HTML must be skipped: {d6}");

    // 7: 400 raw <HTML> -> {status: 400} WITHOUT upstream
    let e400_html = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e400_html.code, "invalid-request");
    assert_eq!(e400_html.details, Some(json!({"status": 400})));

    // 8: 400 plain text -> {status: 400, upstream: {message}}
    let e400_plain = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e400_plain.code, "invalid-request");
    assert_eq!(
        e400_plain.details,
        Some(json!({
            "status": 400,
            "upstream": {"message": "Malformed JSON payload"}
        }))
    );

    srv_h.abort();
}

#[tokio::test]
async fn v110_2xx_non_sse_and_sse_error_utf8_truncation_4096_and_mid_length_preservation() {
    let dir = tempfile::tempdir().unwrap();
    // Message strictly between 512 and 4096 bytes: MUST be preserved 100% intact!
    let mid_message = format!(
        "Bearer sk-mid-unredacted {} {}",
        "中".repeat(400),
        "😀".repeat(100)
    );
    assert!(mid_message.len() > 512 && mid_message.len() < 4096);

    // Oversized multi-byte CJK/emoji messages > 4096 UTF-8 bytes
    let long_non_sse_msg = format!(
        "Bearer sk-non-sse {} {}",
        "汉".repeat(1200),
        "🚀".repeat(300)
    );
    assert!(long_non_sse_msg.len() > 4096);

    let long_sse_msg = format!("sk-sse-raw-token {}", "😀".repeat(1200));
    assert!(long_sse_msg.len() > 4096);

    let (base_url, _hits, srv_h) = spawn_scripted_http(vec![
        // 0: 2xx non-SSE error with mid-length (512..4096 B) message -> preserved intact
        RawHttpReply::json_status(
            200,
            json!({
                "error": {
                    "type": "api_error",
                    "code": "mid_len_code",
                    "message": mid_message,
                }
            }),
        ),
        // 1: 2xx non-SSE error with > 4096 B CJK/emoji message -> safe UTF-8 truncation <= 4096 B
        RawHttpReply::json_status(
            200,
            json!({
                "error": {
                    "type": "api_error",
                    "code": "long_non_sse",
                    "message": long_non_sse_msg,
                }
            }),
        ),
        // 2: 2xx non-SSE embedded status 429 -> rate-limit with status: 429 + upstream
        RawHttpReply::json_status(
            200,
            json!({
                "error": {
                    "code": 429,
                    "message": "embedded 429 rate limit",
                }
            }),
        ),
        // 3: SSE error frame with > 4096 B emoji message -> model-error persisted to turns() & turn_failed
        RawHttpReply::sse(format!(
            "data: {}\n\n",
            json!({
                "error": {
                    "type": "api_error",
                    "message": long_sse_msg,
                }
            })
        )),
        // 4: SSE error frame with embedded status 401 -> model-auth with status: 401 + upstream
        RawHttpReply::sse(format!(
            "data: {}\n\n",
            json!({
                "error": {
                    "code": 401,
                    "message": "embedded SSE auth failed",
                }
            })
        )),
    ])
    .await;

    let proto = DefaultProtocol::new();
    let prov = chat_provider(&base_url);
    let make_req = || {
        json!({
            "provider": prov,
            "payload": {"model": "m1", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
            "secret": "sk-cred",
        })
    };

    // 0: 512..4096 bytes preserved intact without truncation
    let e0 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e0.code, "model-error");
    assert_eq!(
        e0.details,
        Some(json!({
            "upstream": {
                "type": "api_error",
                "code": "mid_len_code",
                "message": mid_message,
            }
        }))
    );

    // 1: > 4096 B non-SSE CJK/emoji truncated safely at UTF-8 codepoint boundary
    let e1 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e1.code, "model-error");
    let d1 = e1.details.unwrap();
    assert_eq!(d1["upstream"]["type"], json!("api_error"));
    assert_eq!(d1["upstream"]["code"], json!("long_non_sse"));
    let m1 = d1["upstream"]["message"].as_str().unwrap();
    assert!(m1.len() <= 4096 && m1.len() > 4090);
    assert!(m1.starts_with("Bearer sk-non-sse "));
    assert!(long_non_sse_msg.starts_with(m1));

    // 2: 2xx non-SSE embedded 429
    let e2 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e2.code, "rate-limit");
    assert!(e2.retryable);
    assert_eq!(
        e2.details,
        Some(json!({
            "status": 429,
            "upstream": {"message": "embedded 429 rate limit"}
        }))
    );

    // 3: End-to-end SSE > 4096 B emoji error persisted in WatchStream & turns()
    let mut prof = ProfileOptions::new("main", "sse truncation", "live/m1");
    prof.limits.model_retry = Some(ModelRetryOptions::disabled());
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![prov.clone()],
    );
    opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-cred".into()) })));
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let mut watch = sess.watch(None).unwrap();
    let _snap = watch.next().await.unwrap().unwrap();

    sess.submit("trigger sse long error", None, None).await.unwrap();
    let evs = drain_watch_until(&mut watch, "turn_failed").await;
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let tf = evs.iter().find(|e| e["type"] == "turn_failed").unwrap();
    assert_eq!(tf["code"], json!("model-error"));
    let sse_msg = tf["details"]["upstream"]["message"].as_str().unwrap();
    assert!(sse_msg.len() <= 4096 && sse_msg.len() > 4090);
    assert!(sse_msg.starts_with("sk-sse-raw-token "));
    assert!(long_sse_msg.starts_with(sse_msg));
    let turns = sess.turns(None).unwrap();
    assert_eq!(turns[0]["details"], tf["details"]);
    assert_eq!(turns[0]["retryable"], json!(false));
    drop(watch);
    sess.close().await;
    srv.close().await;

    // 4: SSE embedded 401
    let mut s4 = proto.stream(make_req()).await.unwrap();
    let e4 = s4.next().await.unwrap().unwrap_err();
    assert_eq!(e4.code, "model-auth");
    assert!(!e4.retryable);
    assert_eq!(
        e4.details,
        Some(json!({
            "status": 401,
            "upstream": {"message": "embedded SSE auth failed"}
        }))
    );

    srv_h.abort();
}

#[tokio::test]
async fn v110_invalid_request_overflow_parity_auto_compacts_and_rejects_non_400_413_numeric_codes() {
    let dir = tempfile::tempdir().unwrap();
    let comp_plan = json!({
        "spans": [
            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Compacted turn 1", "preservedRefs": null},
            {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_3", "summary": null, "preservedRefs": null}
        ]
    })
    .to_string();
    let comp_plan_2 = json!({
        "spans": [
            {"action": "keep", "startUnitId": "c_1", "endUnitId": "c_1", "summary": null, "preservedRefs": null},
            {"action": "compact", "startUnitId": "u_3", "endUnitId": "u_4", "summary": "Compacted turn 2", "preservedRefs": null},
            {"action": "keep", "startUnitId": "u_5", "endUnitId": "u_5", "summary": null, "preservedRefs": null}
        ]
    })
    .to_string();

    let (base_url, hits, srv_h) = spawn_scripted_http(vec![
        // 0: Turn 1 succeeds with verbose padding
        RawHttpReply::sse_text(&format!("turn1-ok {}", "PAD ".repeat(200))),
        // 1: Turn 2 attempt 1 -> HTTP 400 with `"type": "invalid_request"` + overflow phrase -> context-overflow!
        RawHttpReply::json_status(
            400,
            json!({
                "error": {
                    "type": "invalid_request",
                    "message": "prompt is too long: 150000 tokens > 128000 maximum"
                }
            }),
        ),
        // 2: Automatic BlockingCompact plan for Turn 2
        RawHttpReply::sse_text(&comp_plan),
        // 3: Turn 2 retry after compaction succeeds!
        RawHttpReply::sse_text(&format!("turn2-recovered {}", "PAD2 ".repeat(200))),
        // 4: Turn 3 attempt 1 -> HTTP 400 with uppercase `"type": "INVALID_REQUEST"` + overflow phrase -> context-overflow!
        RawHttpReply::json_status(
            400,
            json!({
                "error": {
                    "type": "INVALID_REQUEST",
                    "message": "prompt is too long: 180000 tokens > 128000 maximum"
                }
            }),
        ),
        // 5: Automatic BlockingCompact plan for Turn 3
        RawHttpReply::sse_text(&comp_plan_2),
        // 6: Turn 3 retry after compaction succeeds!
        RawHttpReply::sse_text("turn3-recovered-uppercase"),
        // 7: Numeric `code: 404` MUST NOT classify as context-overflow!
        RawHttpReply::json_status(
            400,
            json!({
                "error": {
                    "type": "invalid_request",
                    "code": 404,
                    "message": "prompt is too long: 150000 tokens > 128000 maximum"
                }
            }),
        ),
        // 8: Numeric `code: 422` MUST NOT classify as context-overflow!
        RawHttpReply::json_status(
            400,
            json!({
                "error": {
                    "type": "invalid_request",
                    "code": 422,
                    "message": "prompt is too long: 150000 tokens > 128000 maximum"
                }
            }),
        ),
        // 9: Non-integer numeric `code: 400.5` MUST NOT classify as context-overflow!
        RawHttpReply::json_status(
            400,
            json!({
                "error": {
                    "type": "invalid_request",
                    "code": 400.5,
                    "message": "prompt is too long: 150000 tokens > 128000 maximum"
                }
            }),
        ),
    ])
    .await;

    let mut prof = ProfileOptions::new("main", "overflow parity", "live/m1");
    prof.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        ..Default::default()
    });
    prof.limits = ProfileLimits {
        max_turn_steps: Some(1),
        max_turn_model_calls: Some(4),
        model_retry: Some(ModelRetryOptions::disabled()),
        ..Default::default()
    };

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![chat_provider(&base_url)],
    );
    opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-cred".into()) })));
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let sid = sess.session_id().to_owned();

    // Turn 1
    sess.submit("turn 1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Turn 2: `"invalid_request"` -> context-overflow -> BlockingCompact -> succeeds
    sess.submit("turn 2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let turns = sess.turns(None).unwrap();
    assert_eq!(turns[1]["status"], json!("completed"));
    assert!(
        turns[1]["output"]
            .as_str()
            .unwrap()
            .starts_with("turn2-recovered")
    );

    // Turn 3: uppercase `"INVALID_REQUEST"` -> context-overflow -> BlockingCompact -> succeeds
    sess.submit("turn 3", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let turns = sess.turns(None).unwrap();
    assert_eq!(turns[2]["status"], json!("completed"));
    assert_eq!(turns[2]["output"], json!("turn3-recovered-uppercase"));

    // Verify failed overflow attempts persisted `{status: 400, upstream: {type, message}}`
    let jpath = dir.path().join("sessions").join(&sid).join("journal.jsonl");
    let attempts = collect_attempt_records(&jpath);
    assert!(
        attempts.iter().any(|a| {
            a["error"]["code"] == "context-overflow"
                && a["error"]["details"]
                    == json!({
                        "status": 400,
                        "upstream": {
                            "type": "invalid_request",
                            "message": "prompt is too long: 150000 tokens > 128000 maximum"
                        }
                    })
        }),
        "lowercase invalid_request overflow attempt details missing: {attempts:?}"
    );
    assert!(
        attempts.iter().any(|a| {
            a["error"]["code"] == "context-overflow"
                && a["error"]["details"]
                    == json!({
                        "status": 400,
                        "upstream": {
                            "type": "INVALID_REQUEST",
                            "message": "prompt is too long: 180000 tokens > 128000 maximum"
                        }
                    })
        }),
        "uppercase INVALID_REQUEST overflow attempt details missing: {attempts:?}"
    );

    // Turns 4, 5, 6: numeric `code: 404`, `422`, `400.5` MUST NOT classify as `context-overflow`
    for label in ["numeric-404", "numeric-422", "float-400.5"] {
        let before = hits.load(Ordering::SeqCst);
        sess.submit(label, None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(
            hits.load(Ordering::SeqCst),
            before + 1,
            "{label} MUST NOT trigger BlockingCompact"
        );
        let turns = sess.turns(None).unwrap();
        let last = turns.last().unwrap();
        assert_eq!(last["status"], json!("failed"), "{label}");
        assert_eq!(last["error"]["code"], json!("invalid-request"), "{label}");
        assert_eq!(last["details"]["status"], json!(400), "{label}");
        assert_eq!(
            last["details"]["upstream"]["type"],
            json!("invalid_request"),
            "{label}"
        );
    }

    sess.close().await;
    srv.close().await;
    srv_h.abort();
}

#[tokio::test]
async fn v110_public_diagnostics_sanitizes_end_to_end_and_enforces_invalid_stream_mutual_exclusion() {
    struct PollutedProtocol(Mutex<VecDeque<Error>>);

    #[async_trait]
    impl Protocol for PollutedProtocol {
        async fn stream(&self, _request: Value) -> solaris_agent::Result<ModelStream> {
            let err = self.0.lock().unwrap().pop_front().unwrap();
            Err(err)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let proto = Arc::new(PollutedProtocol(Mutex::new(VecDeque::from([
        // 0: invalid-stream mixing status=200 + reason -> keeps status/code/upstream, strips reason & unknown!
        Error::model("invalid-stream", false).with_details(json!({
            "status": 200,
            "code": "bad_json",
            "reason": "invalid-delta",
            "upstream": {"type": "gw_err", "message": "  trimmed  ", "extra": 1},
            "rogue": "drop-me"
        })),
        // 1: invalid-stream with reason + out-of-range status + upstream -> keeps ONLY {reason}!
        Error::model("invalid-stream", false).with_details(json!({
            "status": 500,
            "code": "bad_json",
            "reason": "invalid-delta",
            "upstream": {"type": "gw_err", "message": "drop-me"}
        })),
        // 2: invalid-request with out-of-range status (302) & unknown keys -> keeps valid upstream only!
        Error::model("invalid-request", false).with_details(json!({
            "status": 302,
            "retryAfterMs": 500,
            "upstream": {"type": "bad token with space", "code": "ok_code", "message": "kept"},
            "unknown": true
        })),
        // 3: model-auth with out-of-range status (404) & empty upstream -> stripped completely (no details)!
        Error::model("model-auth", false).with_details(json!({
            "status": 404,
            "upstream": {"message": "   \t\n  "},
            "extra": "nope"
        })),
    ]))));

    let mut prof = ProfileOptions::new("main", "sanitize e2e", "live/m1");
    prof.limits.model_retry = Some(ModelRetryOptions::disabled());
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(prof).unwrap()],
        vec![chat_provider("https://example.invalid/v1")],
    );
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let mut watch = sess.watch(None).unwrap();
    let _snap = watch.next().await.unwrap().unwrap();

    let expected = [
        Some(json!({
            "status": 200,
            "code": "bad_json",
            "upstream": {"type": "gw_err", "message": "trimmed"}
        })),
        Some(json!({"reason": "invalid-delta"})),
        Some(json!({"upstream": {"code": "ok_code", "message": "kept"}})),
        None,
    ];

    for (idx, exp) in expected.iter().enumerate() {
        sess.submit(&format!("case-{idx}"), None, None).await.unwrap();
        let evs = drain_watch_until(&mut watch, "turn_failed").await;
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let tf = evs.iter().find(|e| e["type"] == "turn_failed").unwrap();
        assert_eq!(tf.get("details"), exp.as_ref(), "watch case {idx}: {tf}");
        assert_eq!(
            tf["error"].get("details"),
            exp.as_ref(),
            "watch error.details case {idx}: {tf}"
        );
    }

    let turns = sess.turns(None).unwrap();
    assert_eq!(turns.len(), 4);
    for (idx, exp) in expected.iter().enumerate() {
        assert_eq!(turns[idx].get("details"), exp.as_ref(), "turns case {idx}");
        assert_eq!(
            turns[idx]["error"].get("details"),
            exp.as_ref(),
            "turns error.details case {idx}"
        );
    }

    drop(watch);
    sess.close().await;
    srv.close().await;
}
