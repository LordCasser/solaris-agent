//! v0.13.0 integration, adversarial, wire-transport, subprocess & proxy verification suite:
//! - Pillar 1 (`conversation-runtime@0.7.0`, `session-service@0.13.0`):
//!   - `Profile.limits.model_retry` (`ModelRetryOptions`) bounds & effective `max_delay_ms >= initial_delay_ms`
//!     validated in BOTH `define_profile` and `create_agent_server`/`update_surface` (`400 invalid-profile`).
//!   - Canonical 4-field normalization in `update_surface`, zero `implementation_hash` v6 drift,
//!     and strict `update_limits` rejecting `modelRetry`/`model_retry`/unknown/duplicate-alias keys (`400 invalid-limits`).
//! - Pillar 2 (`async-execution-engine@0.5.0`):
//!   - Bounded in-step retry across `turn`, `probe`/`sideband`, `compaction`, and `recall`, single frozen
//!     `request:<ref>`, multi-attempt `attempt:<ref>:1..k`, credential re-resolution, partial mid-stream
//!     `usage`/`finalFields` preservation, closed 4-code eligibility, `retry_on_mid_stream`, `maxTurnSteps`,
//!     post-sleep `maxTurnModelCalls`, `turnDurationMs` (immediate stop & sleep expiry), 0ms `cancel`/`interrupt`
//!     preemption, precedence `cancel > interrupt > turnDurationMs > stream-idle-timeout`, `SidebandCancelGuard`
//!     disarm during sleep & live attempt-2 cancel, and recovery of orphaned `attempt:<ref>:2`.
//! - Pillar 3 (`model-catalog@0.5.0`):
//!   - Zero default `stderr` output verified in a safe subprocess (`0` bytes).
//!   - Unified `open_sse_response`, strict `Content-Type` essence before `;`, HTTP 429 & 503 `Retry-After`
//!     (delta-seconds, `"0"`, overflow saturation, IMF-fixdate, invalid omission, 503 `context-overflow` override),
//!     UTF-8 `stream-read-exception` across all 3 protocols, `stream-idle-timeout` `{limit, elapsedMs}`,
//!     L2 empty-stream `incomplete-stream` `{elapsedMs}`, and zero prose/credential leakage.
//! - Pillar 4 (`session-service@0.13.0`):
//!   - 17th Watch event `attempt_retry` ordering/fields/scoping, aligned `delta` (`requestRef`/`attempt`/`kind`/
//!     `blockIndex` fallback/1-based `sequence`/ignore empty text), `turn_failed` top-level `details` +
//!     `TurnRecord.error.details` (preserving non-model `ServiceError.details`), and read-time `turns()` `retryable`
//!     + `details` across `Session`, `ConversationHandle`, and `SessionInspector`.
//! - Pillar 5 (`model-catalog@0.5.0`):
//!   - Optional `DefaultProtocol` proxy support (`ProxyConfig::{None, Env, Custom}`, `CustomProxyConfig`),
//!     `400 invalid-proxy` validation, credential-redacting `Debug`, live forward proxy with UTF-8 and
//!     username-only Basic Auth, unified `no_proxy` bypass (`*` on IP, `:port`, CIDR, `[::1]`), HTTP `407`
//!     zero-details `invalid-request` across all 3 protocols, `302` never followed, `stream_with_entry`
//!     shared-`wireModelId` disambiguation, and safe subprocess `env` mode routing / fail-closed `socks5://`.

mod common;

use std::fs;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use common::{default_provider, text_reply, tool_reply};
use futures_util::StreamExt;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CompactOptions, CompactionOptions, ContextOptions, CreateSessionOptions,
    CustomProxyConfig, DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS, DEFAULT_MODEL_RETRY_MAX_ATTEMPTS,
    DEFAULT_MODEL_RETRY_MAX_DELAY_MS, DEFAULT_MODEL_RETRY_ON_MID_STREAM, DefaultProtocol,
    DirectiveBehavior, DirectiveOptions, Error, ModelRetryOptions, ModelStream, ProbeOptions,
    ProfileOptions, Protocol, ProxyConfig, Result, SettleDecision, ToolOptions, UpdateSurfacePatch,
    create_agent_server, define_profile, define_tool,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

// ============================================================================
// Static Send + Sync guards for new v0.13.0 public types & async methods
// ============================================================================

fn assert_send<T: Send>(_: &T) {}
fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn v0130_compile_time_send_sync_guards() {
    assert_send_sync::<ModelRetryOptions>();
    assert_send_sync::<ProxyConfig>();
    assert_send_sync::<CustomProxyConfig>();
    assert_send_sync::<DefaultProtocol>();

    let proto = DefaultProtocol::new();
    let req = json!({});
    let entry = json!({});
    assert_send(&proto.stream(req.clone()));
    assert_send(&proto.stream_with_entry(req, &entry));
}

// ============================================================================
// Minimal local HTTP / Proxy test servers (zero extra crates)
// ============================================================================

struct RawHttpResponse {
    status_line: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl RawHttpResponse {
    fn sse(body: impl Into<Vec<u8>>) -> Self {
        Self {
            status_line: "HTTP/1.1 200 OK".into(),
            headers: vec![("Content-Type".into(), "text/event-stream".into())],
            body: body.into(),
        }
    }

    fn status(code: u16, content_type: &str, extra_headers: Vec<(&str, &str)>, body: impl Into<Vec<u8>>) -> Self {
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
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handler = Arc::new(handler);
    let counter = Arc::new(AtomicUsize::new(0));
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let h = Arc::clone(&handler);
            let idx = counter.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let req = read_http_request(&mut socket).await;
                let resp = h(idx, req);
                let _ = socket.write_all(&resp.to_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });
    (format!("http://{addr}"), handle)
}

fn chat_sse_ok(text: &str) -> Vec<u8> {
    format!(
        "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"{text}\"}},\"finish_reason\":\"stop\"}}]}}\n\ndata: {{\"choices\":[],\"usage\":{{\"prompt_tokens\":10,\"completion_tokens\":5}}}}\n\ndata: [DONE]\n\n"
    )
    .into_bytes()
}

fn responses_sse_ok(text: &str) -> Vec<u8> {
    format!(
        "event: response.output_text.delta\ndata: {{\"type\":\"response.output_text.delta\",\"delta\":\"{text}\"}}\n\nevent: response.completed\ndata: {{\"type\":\"response.completed\",\"response\":{{\"status\":\"completed\",\"usage\":{{\"input_tokens\":10,\"output_tokens\":5}}}}}}\n\n"
    )
    .into_bytes()
}

fn anthropic_sse_ok(text: &str) -> Vec<u8> {
    format!(
        "event: message_start\ndata: {{\"type\":\"message_start\",\"message\":{{\"usage\":{{\"input_tokens\":10,\"output_tokens\":1}}}}}}\n\nevent: content_block_start\ndata: {{\"type\":\"content_block_start\",\"index\":0,\"content_block\":{{\"type\":\"text\",\"text\":\"\"}}}}\n\nevent: content_block_delta\ndata: {{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{{\"type\":\"text_delta\",\"text\":\"{text}\"}}}}\n\nevent: message_delta\ndata: {{\"type\":\"message_delta\",\"delta\":{{\"stop_reason\":\"end_turn\"}},\"usage\":{{\"output_tokens\":5}}}}\n\nevent: message_stop\ndata: {{\"type\":\"message_stop\"}}\n\n"
    )
    .into_bytes()
}

fn live_provider(kind: &str, base_url: &str) -> Value {
    json!({
        "id": "live",
        "type": kind,
        "baseUrl": format!("{base_url}/v1"),
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_000}],
    })
}

fn fast_retry(max_attempts: u32) -> ModelRetryOptions {
    ModelRetryOptions::new()
        .with_max_attempts(max_attempts)
        .with_initial_delay_ms(5)
        .with_max_delay_ms(20)
        .with_retry_on_mid_stream(true)
}

async fn drain_watch_until_type(
    watch: &mut solaris_agent::WatchStream,
    stop_type: &str,
) -> Vec<Value> {
    let mut out = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            panic!("timed out waiting for watch event {stop_type}; got: {out:?}");
        }
        let item = tokio::time::timeout(rem, watch.next()).await.unwrap();
        let Some(ev) = item else {
            panic!("watch closed before {stop_type}; got: {out:?}");
        };
        let ev = ev.unwrap();
        let matched = ev["type"].as_str() == Some(stop_type);
        out.push(ev);
        if matched {
            break;
        }
    }
    out
}

// ============================================================================
// Pillar 1: ModelRetryOptions validation, canonicalization, hash & update_limits
// ============================================================================

#[tokio::test]
async fn v0130_pillar1_model_retry_config_canonicalization_hash_and_update_limits() {
    // 1. Default constants & effective values
    let def_opts = ModelRetryOptions::default();
    assert_eq!(def_opts.effective_max_attempts(), DEFAULT_MODEL_RETRY_MAX_ATTEMPTS);
    assert_eq!(
        def_opts.effective_initial_delay_ms(),
        DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS
    );
    assert_eq!(def_opts.effective_max_delay_ms(), DEFAULT_MODEL_RETRY_MAX_DELAY_MS);
    assert_eq!(
        def_opts.effective_retry_on_mid_stream(),
        DEFAULT_MODEL_RETRY_ON_MID_STREAM
    );

    // 2. Out-of-range & effective cross-field validation in define_profile
    let invalid_cases = vec![
        ModelRetryOptions::new().with_max_attempts(0),
        ModelRetryOptions::new().with_max_attempts(11),
        ModelRetryOptions::new().with_initial_delay_ms(60_001),
        ModelRetryOptions::new().with_max_delay_ms(300_001),
        // Effective max_delay_ms (100) < effective default initial_delay_ms (500)
        ModelRetryOptions::new().with_max_delay_ms(100),
        // Even when max_attempts == 1, max_delay_ms < initial_delay_ms MUST fail!
        ModelRetryOptions::new()
            .with_max_attempts(1)
            .with_initial_delay_ms(1000)
            .with_max_delay_ms(100),
    ];
    for bad in &invalid_cases {
        let mut p = ProfileOptions::new("main", "test", "prov/fast");
        p.limits.model_retry = Some(*bad);
        let err = define_profile(p).err().unwrap();
        assert_eq!(err.code, "invalid-profile", "case={bad:?}");
        assert_eq!(err.status, 400, "case={bad:?}");
    }

    // Valid edge cases: 0ms delays, max_attempts=1 with valid delays, max_attempts=10
    for good in [
        ModelRetryOptions::disabled(),
        ModelRetryOptions::new()
            .with_max_attempts(1)
            .with_initial_delay_ms(0)
            .with_max_delay_ms(0),
        ModelRetryOptions::new()
            .with_max_attempts(10)
            .with_initial_delay_ms(60_000)
            .with_max_delay_ms(300_000)
            .with_retry_on_mid_stream(false),
    ] {
        let mut p = ProfileOptions::new("main", "test", "prov/fast");
        p.limits.model_retry = Some(good);
        assert!(define_profile(p).is_ok(), "expected ok for {good:?}");
    }

    // 3. build_surface_snapshot ALSO rejects manually mutated ProfileDefinition
    let dir = tempfile::tempdir().unwrap();
    let mut mutated = define_profile(ProfileOptions::new("main", "test", "prov/fast")).unwrap();
    mutated.limits.model_retry = Some(
        ModelRetryOptions::new()
            .with_max_attempts(1)
            .with_initial_delay_ms(2000)
            .with_max_delay_ms(500),
    );
    let err = create_agent_server(AgentServerOptions::new(
        dir.path().join("bad_srv"),
        vec![mutated.clone()],
        vec![default_provider()],
    ))
    .err()
    .unwrap();
    assert_eq!(err.code, "invalid-profile");
    assert_eq!(err.status, 400);

    // 4. Canonical normalization in update_surface (omitted == all-None == explicit full defaults)
    let p_omitted = define_profile(ProfileOptions::new("main", "test", "prov/fast")).unwrap();
    let srv = create_agent_server(AgentServerOptions::new(
        dir.path().join("canon_srv"),
        vec![p_omitted],
        vec![default_provider()],
    ))
    .unwrap();

    // Reject mutated profile via update_surface too
    let upd_err = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![mutated]))
        .await
        .err()
        .unwrap();
    assert_eq!(upd_err.code, "invalid-profile");
    assert_eq!(upd_err.status, 400);

    // All-None ModelRetryOptions == omitted -> changed: false
    let mut p_all_none = ProfileOptions::new("main", "test", "prov/fast");
    p_all_none.limits.model_retry = Some(ModelRetryOptions::default());
    let res1 = srv
        .update_surface(
            UpdateSurfacePatch::new().with_profiles(vec![define_profile(p_all_none).unwrap()]),
        )
        .await
        .unwrap();
    assert!(!res1.changed);
    assert_eq!(res1.generation, 1);

    // Explicit full defaults == omitted -> changed: false
    let mut p_explicit_defaults = ProfileOptions::new("main", "test", "prov/fast");
    p_explicit_defaults.limits.model_retry = Some(
        ModelRetryOptions::new()
            .with_max_attempts(DEFAULT_MODEL_RETRY_MAX_ATTEMPTS)
            .with_initial_delay_ms(DEFAULT_MODEL_RETRY_INITIAL_DELAY_MS)
            .with_max_delay_ms(DEFAULT_MODEL_RETRY_MAX_DELAY_MS)
            .with_retry_on_mid_stream(DEFAULT_MODEL_RETRY_ON_MID_STREAM),
    );
    let res2 = srv
        .update_surface(
            UpdateSurfacePatch::new()
                .with_profiles(vec![define_profile(p_explicit_defaults).unwrap()]),
        )
        .await
        .unwrap();
    assert!(!res2.changed);
    assert_eq!(res2.generation, 1);

    // Non-default change -> changed: true, generation increments
    let mut p_custom = ProfileOptions::new("main", "test", "prov/fast");
    p_custom.limits.model_retry = Some(ModelRetryOptions::new().with_max_attempts(2));
    let res3 = srv
        .update_surface(
            UpdateSurfacePatch::new().with_profiles(vec![define_profile(p_custom).unwrap()]),
        )
        .await
        .unwrap();
    assert!(res3.changed);
    assert_eq!(res3.generation, 2);

    // 5. implementation_hash v6 immunity + strict update_limits rejection
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let sid = sess.session_id().to_owned();

    for bad_patch in [
        json!({"modelRetry": {"maxAttempts": 2}}),
        json!({"model_retry": {"max_attempts": 2}}),
        json!({"unknownLimit": 10}),
        json!({"maxTurnSteps": 5, "max_turn_steps": 5}),
        json!({"turnDurationMs": {"nested": 1}}),
    ] {
        let e = sess.update_limits(bad_patch.clone()).await.unwrap_err();
        assert_eq!(e.code, "invalid-limits", "patch={bad_patch}");
        assert_eq!(e.status, 400, "patch={bad_patch}");
    }
    // Valid scalar limit override succeeds
    sess.update_limits(json!({"maxTurnSteps": 12, "maxTurnModelCalls": 24}))
        .await
        .unwrap();
    sess.close().await;
    srv.close().await;

    // Reopen existing session with completely different model_retry -> compatible == true (zero 409)
    let mut p_diff_retry = ProfileOptions::new("main", "test", "prov/fast");
    p_diff_retry.limits.model_retry = Some(
        ModelRetryOptions::new()
            .with_max_attempts(7)
            .with_initial_delay_ms(10)
            .with_max_delay_ms(50)
            .with_retry_on_mid_stream(false),
    );
    let srv2 = create_agent_server(AgentServerOptions::new(
        dir.path().join("canon_srv"),
        vec![define_profile(p_diff_retry).unwrap()],
        vec![default_provider()],
    ))
    .unwrap();
    let reopened = srv2.open_session(&sid).await.unwrap();
    assert_eq!(reopened.view().unwrap()["implementation"]["compatible"], json!(true));
    reopened.close().await;
    srv2.close().await;
}

// ============================================================================
// Pillar 2 & 4: Main-turn retry, credentials, partial usage, delta/attempt_retry,
// eligibility, retry_on_mid_stream, quotas, turnDurationMs, preemption
// ============================================================================

struct ScriptedStreamProtocol {
    handler: Arc<dyn Fn(usize, Value) -> Result<ModelStream> + Send + Sync>,
    calls: AtomicUsize,
    seen_secrets: Mutex<Vec<String>>,
}

impl ScriptedStreamProtocol {
    fn new(handler: impl Fn(usize, Value) -> Result<ModelStream> + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            handler: Arc::new(handler),
            calls: AtomicUsize::new(0),
            seen_secrets: Mutex::new(Vec::new()),
        })
    }

    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    fn secrets(&self) -> Vec<String> {
        self.seen_secrets.lock().unwrap().clone()
    }
}

#[async_trait]
impl Protocol for ScriptedStreamProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        let idx = self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(s) = request["secret"].as_str() {
            self.seen_secrets.lock().unwrap().push(s.to_owned());
        }
        (self.handler)(idx, request)
    }
}

#[tokio::test]
async fn v0130_pillar2_main_turn_retry_credentials_midstream_watch_and_usage() {
    let dir = tempfile::tempdir().unwrap();
    let proto = ScriptedStreamProtocol::new(|idx, _req| match idx {
        // Attempt 1: emits empty text (ignored), reasoning delta WITHOUT blockIndex (fallback -> 0),
        // text delta WITHOUT blockIndex (fallback -> 1), partial usage + finalFields, then fails with transport!
        0 => Ok(Box::pin(futures_util::stream::iter(vec![
            Ok(json!({"type": "delta", "kind": "text", "text": ""})),
            Ok(json!({"type": "delta", "kind": "reasoning", "text": "think-1"})),
            Ok(json!({"type": "delta", "kind": "text", "text": "half-"})),
            Ok(json!({"type": "usage", "usage": {"input": 100, "output": 7}, "finalFields": ["input"]})),
            Err(Error::model("transport", true).with_details(json!({
                "transport": {"source": "stream-read-exception", "elapsedMs": 12, "bytes": 55}
            }))),
        ]))),
        // Attempt 2: fails BEFORE any delta with rate-limit + retryAfterMs=5
        1 => Err(Error::model("rate-limit", true)
            .with_retry_after_ms(5)
            .with_details(json!({"status": 429, "retryAfterMs": 5}))),
        // Attempt 3: succeeds cleanly with final usage
        _ => Ok(Box::pin(futures_util::stream::iter(vec![
            Ok(json!({"type": "delta", "kind": "text", "text": "ok-", "blockIndex": 0})),
            Ok(json!({"type": "delta", "kind": "text", "text": "done", "blockIndex": 0})),
            Ok(json!({
                "type": "result",
                "text": "ok-done",
                "stop": "stop",
                "blocks": [{"type": "text", "text": "ok-done"}],
                "usage": {"input": 100, "output": 13},
                "finalFields": ["input", "output"]
            })),
        ]))),
    });

    let cred_counter = Arc::new(AtomicUsize::new(0));
    let cc = Arc::clone(&cred_counter);

    let mut p = ProfileOptions::new("main", "retry test", "prov/fast");
    p.limits.model_retry = Some(fast_retry(4));
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    opts.resolve_credential = Some(Arc::new(move |_| {
        let n = cc.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move { Ok(format!("sk-rot-{n}")) })
    }));
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let mut watch = sess.watch(None).unwrap();
    let snap = watch.next().await.unwrap().unwrap();
    assert_eq!(snap["type"], json!("snapshot"));

    sess.submit("hello retry", None, None).await.unwrap();
    let events = drain_watch_until_type(&mut watch, "turn_completed").await;
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Verify 3 attempts & 3 rotated credentials
    assert_eq!(proto.call_count(), 3);
    assert_eq!(proto.secrets(), vec!["sk-rot-1", "sk-rot-2", "sk-rot-3"]);

    // Verify deltas: empty delta ignored, fallback blockIndex 0/1 on attempt 1, 1-based sequence restarting on attempt 3
    let deltas: Vec<&Value> = events.iter().filter(|e| e["type"] == "delta").collect();
    assert_eq!(deltas.len(), 4, "deltas={deltas:?}");
    let req_ref = deltas[0]["requestRef"].as_str().unwrap().to_owned();
    assert_eq!(deltas[0]["attempt"], json!(1));
    assert_eq!(deltas[0]["kind"], json!("reasoning"));
    assert_eq!(deltas[0]["blockIndex"], json!(0));
    assert_eq!(deltas[0]["sequence"], json!(1));
    assert_eq!(deltas[1]["attempt"], json!(1));
    assert_eq!(deltas[1]["kind"], json!("text"));
    assert_eq!(deltas[1]["blockIndex"], json!(1));
    assert_eq!(deltas[1]["sequence"], json!(2));
    assert_eq!(deltas[2]["requestRef"], json!(req_ref));
    assert_eq!(deltas[2]["attempt"], json!(3));
    assert_eq!(deltas[2]["sequence"], json!(1));
    assert_eq!(deltas[3]["attempt"], json!(3));
    assert_eq!(deltas[3]["sequence"], json!(2));

    // Verify ordering: partial usage(attempt=1) BEFORE attempt_retry(failedAttempt=1)
    let pos_u1 = events
        .iter()
        .position(|e| e["type"] == "usage" && e["attempt"] == json!(1))
        .expect("partial usage for failed attempt 1");
    let pos_r1 = events
        .iter()
        .position(|e| e["type"] == "attempt_retry" && e["failedAttempt"] == json!(1))
        .expect("attempt_retry 1");
    let pos_r2 = events
        .iter()
        .position(|e| e["type"] == "attempt_retry" && e["failedAttempt"] == json!(2))
        .expect("attempt_retry 2");
    let pos_u3 = events
        .iter()
        .position(|e| e["type"] == "usage" && e["attempt"] == json!(3))
        .expect("usage for attempt 3");
    let pos_done = events
        .iter()
        .position(|e| e["type"] == "turn_completed")
        .unwrap();
    assert!(pos_u1 < pos_r1 && pos_r1 < pos_r2 && pos_r2 < pos_u3 && pos_u3 < pos_done);

    // Check attempt_retry event schema
    let r1 = &events[pos_r1];
    assert_eq!(r1["purpose"], json!("turn"));
    assert!(r1["turnId"].is_string());
    assert_eq!(r1["requestRef"], json!(req_ref));
    assert_eq!(r1["model"], json!("prov/fast"));
    assert_eq!(r1["failedAttempt"], json!(1));
    assert_eq!(r1["nextAttempt"], json!(2));
    assert_eq!(r1["maxAttempts"], json!(4));
    assert_eq!(r1["code"], json!("transport"));
    assert_eq!(r1["hadDelta"], json!(true));
    assert_eq!(
        r1["details"]["transport"]["source"],
        json!("stream-read-exception")
    );
    assert_eq!(r1["commitSeq"], events[pos_u1]["commitSeq"]);

    let r2 = &events[pos_r2];
    assert_eq!(r2["failedAttempt"], json!(2));
    assert_eq!(r2["nextAttempt"], json!(3));
    assert_eq!(r2["code"], json!("rate-limit"));
    assert_eq!(r2["hadDelta"], json!(false));
    assert_eq!(r2["details"], json!({"status": 429, "retryAfterMs": 5}));

    // Verify aggregated usage includes BOTH attempt 1 partial usage (100/7) AND attempt 3 (100/13)
    let usage = sess.usage(None, None).unwrap();
    assert_eq!(usage["totals"]["tokens"]["input"]["observed"], json!(200));
    assert_eq!(usage["totals"]["tokens"]["output"]["observed"], json!(20));

    // Verify single frozen request:<ref> and 3 distinct attempt:<ref>:{1,2,3} in journal.jsonl
    let sid = sess.session_id().to_owned();
    let jpath = dir.path().join("sessions").join(&sid).join("journal.jsonl");
    let raw_j = fs::read_to_string(&jpath).unwrap();
    let mut req_keys = std::collections::BTreeSet::new();
    let mut attempt_statuses = std::collections::BTreeMap::new();
    for line in raw_j.lines() {
        let entry: Value = serde_json::from_str(line).unwrap();
        for ch in entry["changes"].as_array().into_iter().flatten() {
            let k = ch["id"].as_str().unwrap_or("");
            if k.starts_with("request:") {
                req_keys.insert(k.to_owned());
            } else if k.starts_with("attempt:") {
                attempt_statuses.insert(
                    k.to_owned(),
                    ch["value"]["status"].as_str().unwrap_or("").to_owned(),
                );
            }
        }
    }
    assert_eq!(req_keys.len(), 1, "must freeze only ONE request:<ref>: {req_keys:?}");
    assert_eq!(
        attempt_statuses.get(&format!("attempt:{req_ref}:1")).map(String::as_str),
        Some("failed")
    );
    assert_eq!(
        attempt_statuses.get(&format!("attempt:{req_ref}:2")).map(String::as_str),
        Some("failed")
    );
    assert_eq!(
        attempt_statuses.get(&format!("attempt:{req_ref}:3")).map(String::as_str),
        Some("succeeded")
    );

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn v0130_pillar2_eligibility_midstream_policy_quotas_deadlines_and_preemption() {
    let dir = tempfile::tempdir().unwrap();

    // A. Closed eligibility: `model-error` with `retryable=true` MUST NOT retry!
    {
        let proto = ScriptedStreamProtocol::new(|_, _| Err(Error::model("model-error", true)));
        let mut p = ProfileOptions::new("main", "closed-elig", "prov/fast");
        p.limits.model_retry = Some(fast_retry(4));
        let mut opts = AgentServerOptions::new(
            dir.path().join("a"),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("go", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(proto.call_count(), 1);
        let turns = sess.turns(None).unwrap();
        assert_eq!(turns[0]["error"]["code"], json!("model-error"));
        assert_eq!(turns[0]["retryable"], json!(false));
        sess.close().await;
        srv.close().await;
    }

    // B. `retry_on_mid_stream = false`: stops after delta on attempt 1, does NOT retry
    {
        let proto = ScriptedStreamProtocol::new(|_, _| {
            Ok(Box::pin(futures_util::stream::iter(vec![
                Ok(json!({"type": "delta", "kind": "text", "text": "partial"})),
                Err(Error::model("incomplete-stream", true).with_details(json!({"elapsedMs": 5, "bytes": 12}))),
            ])))
        });
        let mut p = ProfileOptions::new("main", "no-midstream", "prov/fast");
        p.limits.model_retry = Some(fast_retry(4).with_retry_on_mid_stream(false));
        let mut opts = AgentServerOptions::new(
            dir.path().join("b"),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("go", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(proto.call_count(), 1);
        let turns = sess.turns(None).unwrap();
        assert_eq!(turns[0]["error"]["code"], json!("incomplete-stream"));
        assert_eq!(turns[0]["retryable"], json!(true));
        sess.close().await;
        srv.close().await;
    }

    // C. `maxTurnSteps` not double-counted across retries + `maxTurnModelCalls` surfaces actual model error
    {
        let echo = define_tool(ToolOptions::new(
            "echo",
            "echo",
            json!({"type": "object"}),
            Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
        ))
        .unwrap();
        let proto = ScriptedStreamProtocol::new(|idx, _| match idx {
            0 | 1 => Err(Error::model("transport", true)),
            2 => Ok(Box::pin(futures_util::stream::once(async {
                let mut r = tool_reply(vec![json!({"id": "c1", "name": "echo", "arguments": "{}"})]);
                r["type"] = json!("result");
                Ok(r)
            }))),
            _ => Ok(Box::pin(futures_util::stream::once(async {
                let mut r = text_reply("step2-done");
                r["type"] = json!("result");
                Ok(r)
            }))),
        });
        let mut p = ProfileOptions::new("main", "steps", "prov/fast");
        p.tools = vec!["echo".into()];
        p.limits.max_turn_steps = Some(2);
        p.limits.model_retry = Some(fast_retry(4));
        let mut opts = AgentServerOptions::new(
            dir.path().join("c1"),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.registered_tools = vec![echo];
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("two steps", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(proto.call_count(), 4);
        assert_eq!(sess.turns(None).unwrap()[0]["status"], json!("completed"));
        sess.close().await;
        srv.close().await;

        // maxTurnModelCalls = 2, maxAttempts = 4, always fails -> 2 calls, fails with `transport` (NOT turn-model-limit)
        let proto2 = ScriptedStreamProtocol::new(|_, _| Err(Error::model("transport", true)));
        let mut p2 = ProfileOptions::new("main", "calls", "prov/fast");
        p2.limits.max_turn_model_calls = Some(2);
        p2.limits.model_retry = Some(fast_retry(4));
        let mut opts2 = AgentServerOptions::new(
            dir.path().join("c2"),
            vec![define_profile(p2).unwrap()],
            vec![default_provider()],
        );
        opts2.protocol = Some(Arc::clone(&proto2) as Arc<dyn Protocol>);
        let srv2 = create_agent_server(opts2).unwrap();
        let sess2 = srv2.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess2.submit("cap calls", None, None).await.unwrap();
        sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(proto2.call_count(), 2);
        assert_eq!(sess2.turns(None).unwrap()[0]["error"]["code"], json!("transport"));
        sess2.close().await;
        srv2.close().await;
    }

    // D. `turnDurationMs` < delay stops immediately without wasting sleep and surfaces actual error
    {
        let proto = ScriptedStreamProtocol::new(|_, _| Err(Error::model("transport", true)));
        let mut p = ProfileOptions::new("main", "dur-short", "prov/fast");
        p.limits.turn_duration_ms = Some(150);
        p.limits.model_retry = Some(
            ModelRetryOptions::new()
                .with_max_attempts(4)
                .with_initial_delay_ms(5_000)
                .with_max_delay_ms(5_000),
        );
        let mut opts = AgentServerOptions::new(
            dir.path().join("d"),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        let started = std::time::Instant::now();
        sess.submit("short dur", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(1), "should not sleep when delay >= remaining");
        assert_eq!(proto.call_count(), 1);
        assert_eq!(sess.turns(None).unwrap()[0]["error"]["code"], json!("transport"));
        sess.close().await;
        srv.close().await;
    }

    // D2. Explicit `timeout(null)` directive clears Profile `turnDurationMs` across
    //     Sampling retries, Tool Dispatch, AND CompletionGate (zero resurrection of profile 20ms limit)!
    {
        let slow_tool_ran = Arc::new(AtomicBool::new(false));
        let str_c = Arc::clone(&slow_tool_ran);
        let settle_ran = Arc::new(AtomicBool::new(false));
        let sr_c = Arc::clone(&settle_ran);
        let slow_tool = define_tool(ToolOptions::new(
            "slow_work",
            "Sleeps 45ms (> cleared 20ms profile turnDurationMs)",
            json!({"type": "object"}),
            Arc::new(move |_, _| {
                let flag = Arc::clone(&str_c);
                Box::pin(async move {
                    tokio::time::sleep(Duration::from_millis(45)).await;
                    flag.store(true, Ordering::SeqCst);
                    Ok(json!({"slept": true}))
                })
            }),
        ))
        .unwrap();
        let proto = ScriptedStreamProtocol::new(|idx, _| match idx {
            0 => Err(Error::model("transport", true)),
            1 => Ok(Box::pin(futures_util::stream::once(async {
                let mut r = tool_reply(vec![json!({
                    "id": "sw1",
                    "name": "slow_work",
                    "arguments": "{}"
                })]);
                r["type"] = json!("result");
                Ok(r)
            }))),
            _ => Ok(Box::pin(futures_util::stream::once(async {
                let mut r = text_reply("cleared-timeout-ok");
                r["type"] = json!("result");
                Ok(r)
            }))),
        });
        let mut p = ProfileOptions::new("main", "dur-clear", "prov/fast");
        p.tools = vec!["slow_work".into()];
        // Profile has tight 20ms turnDurationMs, smaller than retry delay (60..=120ms),
        // slow_work tool sleep (45ms), and on_before_settle sleep (40ms).
        // Without `timeout(null)` held across ALL phases, any phase would trip 408 turn-duration-exceeded.
        p.limits.turn_duration_ms = Some(20);
        p.limits.model_retry = Some(
            ModelRetryOptions::new()
                .with_max_attempts(3)
                .with_initial_delay_ms(120)
                .with_max_delay_ms(120),
        );
        p.on_before_settle = Some(Arc::new(move |_| {
            let flag = Arc::clone(&sr_c);
            Box::pin(async move {
                tokio::time::sleep(Duration::from_millis(40)).await;
                flag.store(true, Ordering::SeqCst);
                Ok(SettleDecision::Settle {
                    normalized_output: None,
                })
            })
        }));
        let mut opts = AgentServerOptions::new(
            dir.path().join("d2_timeout_null"),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.registered_tools = vec![slow_tool];
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        // Clear activeBinding.turnDurationMs via explicit `timeout(null)` binding-only directive.
        sess.directive(
            "followUp",
            vec![json!({"type": "timeout", "turnDurationMs": null})],
            DirectiveOptions::new(),
        )
        .await
        .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        sess.submit("retry + tool + settle past old 20ms limit", None, None)
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(
            proto.call_count(),
            3,
            "timeout(null) must allow retry + tool step + final step past cleared 20ms profile limit"
        );
        assert!(slow_tool_ran.load(Ordering::SeqCst), "slow_work tool must complete past 20ms");
        assert!(settle_ran.load(Ordering::SeqCst), "on_before_settle must complete past 20ms");
        assert_eq!(sess.turns(None).unwrap()[0]["status"], json!("completed"));
        sess.close().await;
        srv.close().await;
    }

    // D3. `turnDurationMs` expiring DURING backoff sleep -> `turn-duration-exceeded` without phantom `attempt:2`!
    {
        let proto = ScriptedStreamProtocol::new(|_, _| Err(Error::model("transport", true)));
        let mut p = ProfileOptions::new("main", "dur-sleep-expire", "prov/fast");
        p.limits.model_retry = Some(
            ModelRetryOptions::new()
                .with_max_attempts(4)
                .with_initial_delay_ms(160)
                .with_max_delay_ms(160),
        );
        let mut opts = AgentServerOptions::new(
            dir.path().join("d3_sleep_expire"),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        let mut watch = sess.watch(None).unwrap();
        let _ = watch.next().await.unwrap().unwrap();

        sess.submit("expire during sleep", None, None).await.unwrap();
        // Pre-sleep check passes and emits `attempt_retry`, then enters 80..=160ms backoff sleep.
        let evs = drain_watch_until_type(&mut watch, "attempt_retry").await;
        let req_ref = evs
            .iter()
            .find(|e| e["type"] == "attempt_retry")
            .unwrap()["requestRef"]
            .as_str()
            .unwrap()
            .to_owned();
        // Tighten session `turnDurationMs` to 1ms while backoff sleep is in progress so deadline
        // expires during sleep / upon wake!
        sess.update_limits(json!({"turnDurationMs": 1}))
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        assert_eq!(proto.call_count(), 1, "must NOT execute attempt 2 after turnDurationMs expires in sleep");
        let turns = sess.turns(None).unwrap();
        assert_eq!(turns[0]["status"], json!("failed"));
        assert_eq!(turns[0]["error"]["code"], json!("turn-duration-exceeded"));

        let sid = sess.session_id().to_owned();
        let raw_j = fs::read_to_string(
            dir.path()
                .join("d3_sleep_expire")
                .join("sessions")
                .join(&sid)
                .join("journal.jsonl"),
        )
        .unwrap();
        assert!(
            !raw_j.contains(&format!("attempt:{req_ref}:2")),
            "turnDurationMs sleep expiry must NOT write phantom attempt:2!"
        );
        sess.close().await;
        srv.close().await;
    }

    // E. 0ms preemption during backoff sleep on `cancel` AND on `interrupt` (no phantom attempt:2)
    for is_cancel in [true, false] {
        let proto = ScriptedStreamProtocol::new(|idx, _| {
            if idx == 0 {
                Err(Error::model("transport", true))
            } else {
                Ok(Box::pin(futures_util::stream::once(async {
                    let mut r = text_reply("after-interrupt");
                    r["type"] = json!("result");
                    Ok(r)
                })))
            }
        });
        let mut p = ProfileOptions::new("main", "preempt", "prov/fast");
        p.limits.model_retry = Some(
            ModelRetryOptions::new()
                .with_max_attempts(4)
                .with_initial_delay_ms(10_000)
                .with_max_delay_ms(10_000),
        );
        let mut opts = AgentServerOptions::new(
            dir.path().join(if is_cancel { "e_cancel" } else { "e_interrupt" }),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        let mut watch = sess.watch(None).unwrap();
        let _ = watch.next().await.unwrap().unwrap();

        sess.submit("sleepy", None, None).await.unwrap();
        // Wait until `attempt_retry` is emitted (guaranteed we are entering backoff sleep)
        let pre_ev = drain_watch_until_type(&mut watch, "attempt_retry").await;
        let req_ref = pre_ev
            .iter()
            .find(|e| e["type"] == "attempt_retry")
            .unwrap()["requestRef"]
            .as_str()
            .unwrap()
            .to_owned();

        let started = std::time::Instant::now();
        if is_cancel {
            sess.cancel_conversation("main", true, None).await.unwrap();
        } else {
            sess.directive(
                "interrupt",
                vec![DirectiveBehavior::Message("new direction".into()).to_json()],
                DirectiveOptions::new(),
            )
            .await
            .unwrap();
        }
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "preemption must not wait for 10s sleep"
        );

        // Verify NO phantom attempt:<req_ref>:2 was written!
        let sid = sess.session_id().to_owned();
        let jpath = dir
            .path()
            .join(if is_cancel { "e_cancel" } else { "e_interrupt" })
            .join("sessions")
            .join(&sid)
            .join("journal.jsonl");
        let raw_j = fs::read_to_string(&jpath).unwrap();
        assert!(
            !raw_j.contains(&format!("attempt:{req_ref}:2")),
            "phantom attempt:2 written on preemption!"
        );
        if is_cancel {
            assert_eq!(proto.call_count(), 1);
            assert_eq!(sess.turns(None).unwrap()[0]["status"], json!("cancelled"));
        } else {
            // `interrupt` with a new message preempts backoff sleep immediately (0ms),
            // hits BoundaryCommit on the SAME turn without writing phantom attempt:<ref>:2,
            // and completes with the re-sampled response on the 2nd protocol call!
            assert_eq!(proto.call_count(), 2);
            let turns = sess.turns(None).unwrap();
            assert_eq!(turns.len(), 1);
            assert_eq!(turns[0]["status"], json!("completed"));
        }
        sess.close().await;
        srv.close().await;
    }

    // F. Preemption precedence: `cancel` beats `stream-idle-timeout` on stalled stream
    {
        let entered = Arc::new(Notify::new());
        let entered_c = Arc::clone(&entered);
        let proto = ScriptedStreamProtocol::new(move |_, _| {
            entered_c.notify_one();
            let pending = futures_util::stream::pending::<Result<Value>>();
            Ok(Box::pin(pending))
        });
        let mut p = ProfileOptions::new("main", "prec", "prov/fast");
        p.limits.stream_idle_timeout_ms = Some(5_000);
        p.limits.model_retry = Some(fast_retry(4));
        let mut opts = AgentServerOptions::new(
            dir.path().join("f_prec"),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("stall", None, None).await.unwrap();
        entered.notified().await;
        sess.cancel_conversation("main", true, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        assert_eq!(sess.turns(None).unwrap()[0]["status"], json!("cancelled"));
        assert_eq!(proto.call_count(), 1);
        sess.close().await;
        srv.close().await;
    }
}

// ============================================================================
// Pillar 2 (Sideband / Probe / Compaction / Recall) & SidebandCancelGuard
// ============================================================================

#[tokio::test]
async fn v0130_pillar2_sideband_retry_cancel_guard_and_compaction_recall() {
    let dir = tempfile::tempdir().unwrap();

    // A. `probe` retry + `attempt_retry` (no turnId, hadDelta=false, purpose="probe") + partial usage
    {
        let proto = ScriptedStreamProtocol::new(|idx, _| match idx {
            0 => Ok(Box::pin(futures_util::stream::iter(vec![
                Ok(json!({"type": "usage", "usage": {"input": 40, "output": 3}, "finalFields": ["input"]})),
                Err(Error::model("transport", true).with_details(json!({
                    "transport": {"source": "send-exception", "elapsedMs": 4}
                }))),
            ]))),
            _ => Ok(Box::pin(futures_util::stream::once(async {
                Ok(json!({
                    "type": "result",
                    "text": "probe-ok",
                    "stop": "stop",
                    "usage": {"input": 40, "output": 9},
                    "finalFields": ["input", "output"]
                }))
            }))),
        });
        let creds = Arc::new(AtomicUsize::new(0));
        let cc = Arc::clone(&creds);
        let mut p = ProfileOptions::new("main", "probe-retry", "prov/fast");
        p.limits.model_retry = Some(fast_retry(3));
        let mut opts = AgentServerOptions::new(
            dir.path().join("sb_probe"),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        opts.resolve_credential = Some(Arc::new(move |_| {
            let n = cc.fetch_add(1, Ordering::SeqCst) + 1;
            Box::pin(async move { Ok(format!("sk-sb-{n}")) })
        }));
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        let mut watch = sess.watch(None).unwrap();
        let _ = watch.next().await.unwrap().unwrap();

        let reply = sess
            .conversation("main")
            .unwrap()
            .probe_with(ProbeOptions::new("ping?"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reply["text"], json!("probe-ok"));
        assert_eq!(proto.call_count(), 2);
        assert_eq!(proto.secrets(), vec!["sk-sb-1", "sk-sb-2"]);

        let events = drain_watch_until_type(&mut watch, "usage").await;
        // Pull one more usage if first was attempt 1
        let mut all_ev = events;
        if !all_ev.iter().any(|e| e["type"] == "attempt_retry") {
            all_ev.extend(drain_watch_until_type(&mut watch, "attempt_retry").await);
        }
        let ar = all_ev.iter().find(|e| e["type"] == "attempt_retry").unwrap();
        assert_eq!(ar["purpose"], json!("probe"));
        assert!(ar.get("turnId").is_none(), "non-turn attempt_retry MUST omit turnId: {ar}");
        assert_eq!(ar["hadDelta"], json!(false));
        assert_eq!(ar["failedAttempt"], json!(1));
        assert_eq!(ar["nextAttempt"], json!(2));

        let usage = sess.usage(None, None).unwrap();
        assert_eq!(usage["totals"]["tokens"]["input"]["observed"], json!(80));
        assert_eq!(usage["totals"]["tokens"]["output"]["observed"], json!(12));

        sess.close().await;
        srv.close().await;
    }

    // B. SidebandCancelGuard drop DURING backoff sleep (MUST NOT overwrite :1 or write phantom :2)
    {
        let proto = ScriptedStreamProtocol::new(|_, _| Err(Error::model("transport", true)));
        let mut p = ProfileOptions::new("main", "sb-drop-sleep", "prov/fast");
        p.limits.model_retry = Some(
            ModelRetryOptions::new()
                .with_max_attempts(3)
                .with_initial_delay_ms(10_000)
                .with_max_delay_ms(10_000),
        );
        let mut opts = AgentServerOptions::new(
            dir.path().join("sb_drop_sleep"),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        let mut watch = sess.watch(None).unwrap();
        let _ = watch.next().await.unwrap().unwrap();

        let main = sess.conversation("main").unwrap();
        let task = tokio::spawn(async move { main.probe_with(ProbeOptions::new("drop-me")).await });
        let evs = drain_watch_until_type(&mut watch, "attempt_retry").await;
        let req_ref = evs.iter().find(|e| e["type"] == "attempt_retry").unwrap()["requestRef"]
            .as_str()
            .unwrap()
            .to_owned();
        task.abort();
        let _ = task.await;

        let sid = sess.session_id().to_owned();
        let raw_j = fs::read_to_string(
            dir.path()
                .join("sb_drop_sleep")
                .join("sessions")
                .join(&sid)
                .join("journal.jsonl"),
        )
        .unwrap();
        let mut latest = std::collections::BTreeMap::new();
        for line in raw_j.lines() {
            let entry: Value = serde_json::from_str(line).unwrap();
            for ch in entry["changes"].as_array().into_iter().flatten() {
                if let Some(k) = ch["id"].as_str()
                    && k.starts_with("attempt:")
                {
                    latest.insert(k.to_owned(), ch["value"]["status"].as_str().unwrap_or("").to_owned());
                }
            }
        }
        assert_eq!(
            latest.get(&format!("attempt:{req_ref}:1")).map(String::as_str),
            Some("failed"),
            "guard drop during backoff sleep must NOT overwrite attempt:1 to cancelled!"
        );
        assert!(
            !latest.contains_key(&format!("attempt:{req_ref}:2")),
            "guard drop during backoff sleep must NOT write phantom attempt:2!"
        );
        sess.close().await;
        srv.close().await;
    }

    // C. SidebandCancelGuard drop DURING live attempt 2 (cancels :2 with partial usage & preserves :1 failed)
    {
        let attempt2_ready = Arc::new(Notify::new());
        let a2_c = Arc::clone(&attempt2_ready);
        let proto = ScriptedStreamProtocol::new(move |idx, _| match idx {
            0 => Err(Error::model("transport", true)),
            _ => {
                let notify = Arc::clone(&a2_c);
                let s = async_stream::try_stream! {
                    yield json!({"type": "usage", "usage": {"input": 33, "output": 4}, "finalFields": ["input"]});
                    notify.notify_one();
                    std::future::pending::<()>().await;
                };
                Ok(Box::pin(s))
            }
        });
        let mut p = ProfileOptions::new("main", "sb-drop-live2", "prov/fast");
        p.limits.model_retry = Some(fast_retry(3));
        let mut opts = AgentServerOptions::new(
            dir.path().join("sb_drop_live2"),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        let mut watch = sess.watch(None).unwrap();
        let _ = watch.next().await.unwrap().unwrap();

        let main = sess.conversation("main").unwrap();
        let task = tokio::spawn(async move { main.probe_with(ProbeOptions::new("drop-live-2")).await });
        let evs = drain_watch_until_type(&mut watch, "attempt_retry").await;
        let req_ref = evs.iter().find(|e| e["type"] == "attempt_retry").unwrap()["requestRef"]
            .as_str()
            .unwrap()
            .to_owned();
        attempt2_ready.notified().await;
        tokio::time::sleep(Duration::from_millis(20)).await;
        task.abort();
        let _ = task.await;

        let sid = sess.session_id().to_owned();
        let raw_j = fs::read_to_string(
            dir.path()
                .join("sb_drop_live2")
                .join("sessions")
                .join(&sid)
                .join("journal.jsonl"),
        )
        .unwrap();
        let mut latest = std::collections::BTreeMap::new();
        for line in raw_j.lines() {
            let entry: Value = serde_json::from_str(line).unwrap();
            for ch in entry["changes"].as_array().into_iter().flatten() {
                if let Some(k) = ch["id"].as_str()
                    && k.starts_with("attempt:")
                {
                    latest.insert(k.to_owned(), ch["value"].clone());
                }
            }
        }
        assert_eq!(latest[&format!("attempt:{req_ref}:1")]["status"], json!("failed"));
        assert_eq!(latest[&format!("attempt:{req_ref}:2")]["status"], json!("cancelled"));
        assert_eq!(latest[&format!("attempt:{req_ref}:2")]["usage"]["input"], json!(33));
        assert_eq!(latest[&format!("attempt:{req_ref}:2")]["usage"]["output"], json!(4));
        sess.close().await;
        srv.close().await;
    }

    // D. `compact` sideband retries transient `transport` and succeeds
    {
        let proto = ScriptedStreamProtocol::new(|idx, _| match idx {
            0 => Ok(Box::pin(futures_util::stream::once(async {
                let mut r = text_reply("turn-1-answer");
                r["type"] = json!("result");
                Ok(r)
            }))),
            1 => Err(Error::model("transport", true)),
            _ => Ok(Box::pin(futures_util::stream::once(async {
                let mut r = text_reply(r#"{"keep":[],"drop":[],"summary":"compacted-summary"}"#);
                r["type"] = json!("result");
                Ok(r)
            }))),
        });
        let mut p = ProfileOptions::new("main", "compact-retry", "prov/fast");
        p.limits.model_retry = Some(fast_retry(3));
        let mut opts = AgentServerOptions::new(
            dir.path().join("sb_compact"),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        );
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("hello", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let _ = sess.compact(None, Some(CompactOptions::with_focus("all"))).await;
        assert!(proto.call_count() >= 3, "compaction sideband must retry attempt 1 -> attempt 2");
        sess.close().await;
        srv.close().await;
    }
}

// ============================================================================
// Pillar 3 & 4: Wire diagnostics, Retry-After, Content-Type, UTF-8 across 3
// protocols, turns() read-time retryable/details, turn_failed & ZERO STDERR!
// ============================================================================

#[tokio::test]
async fn v0130_pillar3_and_4_wire_diagnostics_retry_after_and_turns_projection() {
    let dir = tempfile::tempdir().unwrap();

    // 1. HTTP 429 Retry-After (delta-seconds, 0, overflow saturation, IMF-fixdate, invalid)
    //    + HTTP 503 Retry-After + HTTP 503 context-overflow override + HTTP 200 non-SSE strict Content-Type
    let (base_url, srv_handle) = spawn_http_server(|idx, _req| match idx {
        // 0: 429 with Retry-After: 2
        0 => RawHttpResponse::status(
            429,
            "application/json",
            vec![("Retry-After", " 2 ")],
            r#"{"error":{"type":"rate_limit_error","message":"SECRET_PROSE_NEVER_LEAK"}}"#,
        ),
        // 1: 429 with Retry-After: 0
        1 => RawHttpResponse::status(429, "application/json", vec![("Retry-After", "0")], "{}"),
        // 2: 429 with huge delta-seconds saturating to 300_000
        2 => RawHttpResponse::status(
            429,
            "application/json",
            vec![("Retry-After", "999999999999999999999")],
            "{}",
        ),
        // 3: 429 with invalid Retry-After -> retryAfterMs omitted
        3 => RawHttpResponse::status(
            429,
            "application/json",
            vec![("Retry-After", "not-a-date")],
            "{}",
        ),
        // 4: 503 with Retry-After: 1 -> transport + http-response-5xx + retry_after_ms=1000
        4 => RawHttpResponse::status(
            503,
            "application/json",
            vec![("Retry-After", "1")],
            r#"{"error":{"message":"SECRET_503_PROSE"}}"#,
        ),
        // 5: 503 overridden to context-overflow (string code) -> non-retryable, retry_after_ms=0, details=None
        5 => RawHttpResponse::status(
            503,
            "application/json",
            vec![("Retry-After", "5")],
            r#"{"error":{"code":"context_length_exceeded","message":"SECRET_CTX_PROSE"}}"#,
        ),
        // 6: 503 overridden to context-overflow when `/error/code` is JSON `null` and `/error/type` is `context_length_exceeded`
        6 => RawHttpResponse::status(
            503,
            "application/json",
            vec![("Retry-After", "5")],
            r#"{"error":{"code":null,"type":"context_length_exceeded","message":"SECRET_CTX_NULL_CODE"}}"#,
        ),
        // 7: 503 overridden to context-overflow when `/error/code` is numeric `503` and `/error/type` is `context_length_exceeded`
        7 => RawHttpResponse::status(
            503,
            "application/json",
            vec![("Retry-After", "5")],
            r#"{"error":{"code":503,"type":"context_length_exceeded","message":"SECRET_CTX_NUM_CODE"}}"#,
        ),
        // 8: 200 with strict Content-Type `application/json; note=text/event-stream` (NOT SSE!)
        //    embedded status=429 / rate_limit_error must NOT emit top-level `status: 429` or prose!
        8 => RawHttpResponse::status(
            200,
            "application/json; note=text/event-stream",
            vec![],
            r#"{"error":{"status":429,"type":"rate_limit_error","message":"SECRET_PROSE_NEVER_LEAK"}}"#,
        ),
        // 9: 200 SSE unknown error token -> model-error with ONLY `{upstream: {type}}` (zero message prose!)
        _ => RawHttpResponse::sse(
            b"data: {\"error\":{\"type\":\"custom_gw_code\",\"message\":\"SECRET_PROSE_NEVER_LEAK\"}}\n\n"
                .to_vec(),
        ),
    })
    .await;

    let proto = DefaultProtocol::new();
    let prov = live_provider("chat-completions", &base_url);
    let make_req = || {
        json!({
            "provider": prov,
            "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
            "secret": "sk-test"
        })
    };

    let e0 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e0.code, "rate-limit");
    assert!(e0.retryable);
    assert_eq!(e0.retry_after_ms, 2_000);
    assert_eq!(
        e0.details,
        Some(json!({
            "status": 429,
            "retryAfterMs": 2_000,
            "upstream": {"type": "rate_limit_error", "message": "SECRET_PROSE_NEVER_LEAK"}
        }))
    );

    let e1 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e1.code, "rate-limit");
    assert_eq!(e1.retry_after_ms, 0);
    assert_eq!(e1.details, Some(json!({"status": 429, "retryAfterMs": 0})));

    let e2 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e2.code, "rate-limit");
    assert_eq!(e2.retry_after_ms, 300_000);
    assert_eq!(e2.details, Some(json!({"status": 429, "retryAfterMs": 300_000})));

    let e3 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e3.code, "rate-limit");
    assert_eq!(e3.retry_after_ms, 0);
    assert_eq!(e3.details, Some(json!({"status": 429})));

    let e4 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e4.code, "transport");
    assert!(e4.retryable);
    assert_eq!(e4.retry_after_ms, 1_000);
    let d4 = e4.details.unwrap();
    assert_eq!(d4["transport"]["source"], json!("http-response-5xx"));
    assert_eq!(d4["transport"]["status"], json!(503));
    assert_eq!(d4["upstream"]["message"], json!("SECRET_503_PROSE"));

    let e5 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e5.code, "context-overflow");
    assert!(!e5.retryable);
    assert_eq!(e5.retry_after_ms, 0);
    assert_eq!(
        e5.details,
        Some(json!({
            "status": 503,
            "upstream": {"code": "context_length_exceeded", "message": "SECRET_CTX_PROSE"}
        }))
    );

    // [P1] 503 with `code: null` or numeric `code: 503` must fall back to `/error/type`!
    for (label, expected_msg) in [
        ("null-code", "SECRET_CTX_NULL_CODE"),
        ("numeric-code", "SECRET_CTX_NUM_CODE"),
    ] {
        let e_ctx = proto.stream(make_req()).await.err().unwrap();
        assert_eq!(e_ctx.code, "context-overflow", "{label}");
        assert!(!e_ctx.retryable, "{label}");
        assert_eq!(e_ctx.retry_after_ms, 0, "{label}");
        assert_eq!(
            e_ctx.details,
            Some(json!({
                "status": 503,
                "upstream": {"type": "context_length_exceeded", "message": expected_msg}
            })),
            "{label}"
        );
    }

    let e6 = proto.stream(make_req()).await.err().unwrap();
    assert_eq!(e6.code, "rate-limit");
    assert!(e6.retryable);
    assert_eq!(
        e6.details,
        Some(json!({
            "upstream": {"type": "rate_limit_error", "message": "SECRET_PROSE_NEVER_LEAK"}
        })),
        "HTTP 200 embedded rate_limit_error must omit status:429 while keeping bounded upstream"
    );

    let mut s7 = proto.stream(make_req()).await.unwrap();
    let e7 = s7.next().await.unwrap().unwrap_err();
    assert_eq!(e7.code, "model-error");
    assert!(!e7.retryable);
    let d7 = e7.details.unwrap();
    assert_eq!(
        d7,
        json!({"upstream": {"type": "custom_gw_code", "message": "SECRET_PROSE_NEVER_LEAK"}})
    );
    srv_handle.abort();

    // 2. Invalid UTF-8 mid-SSE triggers `stream-read-exception` with details.transport across ALL 3 protocols!
    let (utf8_url, utf8_handle) = spawn_http_server(|_, _| {
        RawHttpResponse::sse(b"data: \xff\xfe\xfd\n\n".to_vec())
    })
    .await;
    for kind in ["chat-completions", "openai-responses", "anthropic-messages"] {
        let p = live_provider(kind, &utf8_url);
        let req = json!({
            "provider": p,
            "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
            "secret": "sk-test"
        });
        let mut s = proto.stream(req).await.unwrap();
        let err = s.next().await.unwrap().unwrap_err();
        assert_eq!(err.code, "transport", "kind={kind}");
        let d = err.details.expect("details.transport expected");
        assert_eq!(d["transport"]["source"], json!("stream-read-exception"), "kind={kind}");
        assert!(d["transport"]["bytes"].as_u64().unwrap() > 0, "kind={kind}");
    }
    utf8_handle.abort();

    // 3. `stream-idle-timeout` `{limit, elapsedMs}`, empty-stream `incomplete-stream` `{elapsedMs}`,
    //    `turns()` read-time projection across Session / ConversationHandle / SessionInspector,
    //    and `turn_failed` top-level `details` + zero prose leakage
    let (fail_url, fail_handle) = spawn_http_server(|_, _| {
        RawHttpResponse::status(
            502,
            "application/json",
            vec![],
            r#"{"error":{"message":"UPSTREAM_PROSE_DO_NOT_LEAK"}}"#,
        )
    })
    .await;
    let mut prof = ProfileOptions::new("main", "fail-proj", "live/fast");
    prof.limits.model_retry = Some(ModelRetryOptions::disabled());
    let mut s_opts = AgentServerOptions::new(
        dir.path().join("turns_proj"),
        vec![define_profile(prof).unwrap()],
        vec![live_provider("chat-completions", &fail_url)],
    );
    s_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-test".into()) })));
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let sid = sess.session_id().to_owned();
    let mut watch = sess.watch(None).unwrap();
    let _ = watch.next().await.unwrap().unwrap();

    sess.submit("fail 502", None, None).await.unwrap();
    let evs = drain_watch_until_type(&mut watch, "turn_failed").await;
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let tf = evs.iter().find(|e| e["type"] == "turn_failed").unwrap();
    assert_eq!(tf["details"]["transport"]["source"], json!("http-response-5xx"));
    assert_eq!(tf["details"]["transport"]["status"], json!(502));
    assert_eq!(
        tf["details"]["upstream"]["message"],
        json!("UPSTREAM_PROSE_DO_NOT_LEAK")
    );
    assert_eq!(tf["error"]["details"], tf["details"]);

    // Read-time projection on Session::turns, ConversationHandle::turns, and SessionInspector::turns
    let t_sess = sess.turns(None).unwrap();
    let t_conv = sess.conversation("main").unwrap().turns().unwrap();
    let insp = srv.inspect_session(&sid).await.unwrap();
    let t_insp = insp.turns(None, None).unwrap();
    for turns in [&t_sess, &t_conv, &t_insp] {
        assert_eq!(turns.len(), 1);
        assert_eq!(turns[0]["status"], json!("failed"));
        assert_eq!(turns[0]["retryable"], json!(true));
        assert_eq!(
            turns[0]["details"]["transport"]["source"],
            json!("http-response-5xx")
        );
        assert_eq!(
            turns[0]["details"]["upstream"]["message"],
            json!("UPSTREAM_PROSE_DO_NOT_LEAK")
        );
        assert_eq!(turns[0]["error"]["details"], turns[0]["details"]);
    }
    insp.close();

    // Verify `retryable` is read-time projected, NOT persisted on `turn:*` in journal.jsonl!
    let raw_j = fs::read_to_string(
        dir.path()
            .join("turns_proj")
            .join("sessions")
            .join(&sid)
            .join("journal.jsonl"),
    )
    .unwrap();
    assert!(raw_j.contains("UPSTREAM_PROSE_DO_NOT_LEAK"));
    let mut saw_turn_record = false;
    for line in raw_j.lines() {
        let entry: Value = serde_json::from_str(line).unwrap();
        for ch in entry["changes"].as_array().into_iter().flatten() {
            if ch["id"].as_str().is_some_and(|k| k.contains(":turn:")) {
                saw_turn_record = true;
                assert!(
                    ch["value"].get("retryable").is_none(),
                    "turn record in journal.jsonl must NOT persist retryable: {}",
                    ch["value"]
                );
            }
        }
    }
    assert!(saw_turn_record, "expected at least one :turn: record in journal.jsonl");
    sess.close().await;
    srv.close().await;
    fail_handle.abort();

    // 4. Empty stream -> L2 `incomplete-stream` with `{elapsedMs}`, AND `stream-idle-timeout` with `{limit, elapsedMs}`
    let empty_proto = ScriptedStreamProtocol::new(|idx, _| match idx {
        0 => Ok(Box::pin(futures_util::stream::iter(Vec::<Result<Value>>::new()))),
        _ => Ok(Box::pin(futures_util::stream::pending::<Result<Value>>())),
    });
    let mut p_l2 = ProfileOptions::new("main", "l2-err", "prov/fast");
    p_l2.limits.model_retry = Some(ModelRetryOptions::disabled());
    p_l2.limits.stream_idle_timeout_ms = Some(60);
    let mut opts_l2 = AgentServerOptions::new(
        dir.path().join("l2_err"),
        vec![define_profile(p_l2).unwrap()],
        vec![default_provider()],
    );
    opts_l2.protocol = Some(Arc::clone(&empty_proto) as Arc<dyn Protocol>);
    let srv_l2 = create_agent_server(opts_l2).unwrap();
    let sess_l2 = srv_l2.create_session(CreateSessionOptions::new("main")).await.unwrap();

    sess_l2.submit("empty", None, None).await.unwrap();
    sess_l2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess_l2.submit("stall", None, None).await.unwrap();
    sess_l2.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let turns = sess_l2.turns(None).unwrap();
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[0]["error"]["code"], json!("incomplete-stream"));
    assert_eq!(turns[0]["retryable"], json!(true));
    assert!(turns[0]["details"]["elapsedMs"].is_u64());
    assert_eq!(turns[1]["error"]["code"], json!("stream-idle-timeout"));
    assert_eq!(turns[1]["retryable"], json!(true));
    assert_eq!(turns[1]["details"]["limit"], json!(60));
    assert!(turns[1]["details"]["elapsedMs"].is_u64());
    sess_l2.close().await;
    srv_l2.close().await;
}

// Safe subprocess verification of ZERO `stderr` bytes emitted on transport errors!
#[test]
fn v0130_subprocess_zero_stderr_on_transport_errors() {
    if std::env::var("SOLARIS_V0130_ZERO_STDERR_CHILD").as_deref() == Ok("1") {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let proto = DefaultProtocol::new();

            // 1. Closed port -> send-exception
            let tmp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let closed_addr = tmp_listener.local_addr().unwrap();
            drop(tmp_listener);
            let p_closed = live_provider("chat-completions", &format!("http://{closed_addr}"));
            let e1 = proto
                .stream(json!({
                    "provider": p_closed,
                    "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 32},
                    "secret": "sk-test"
                }))
                .await
                .err()
                .unwrap();
            assert_eq!(e1.code, "transport");

            // 2. HTTP 503 + SSE error + invalid UTF-8
            let (url, h) = spawn_http_server(|idx, _| match idx {
                0 => RawHttpResponse::status(503, "application/json", vec![], "{}"),
                1 => RawHttpResponse::sse(
                    b"data: {\"error\":{\"code\":\"server_error\",\"type\":\"server_error\"}}\n\n"
                        .to_vec(),
                ),
                _ => RawHttpResponse::sse(b"data: \xff\xfe\n\n".to_vec()),
            })
            .await;
            let p = live_provider("chat-completions", &url);
            let mk = || {
                json!({
                    "provider": p,
                    "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 32},
                    "secret": "sk-test"
                })
            };
            assert_eq!(proto.stream(mk()).await.err().unwrap().code, "transport");
            let mut s2 = proto.stream(mk()).await.unwrap();
            assert_eq!(s2.next().await.unwrap().unwrap_err().code, "transport");
            let mut s3 = proto.stream(mk()).await.unwrap();
            assert_eq!(s3.next().await.unwrap().unwrap_err().code, "transport");
            h.abort();
        });
        return;
    }

    let exe = std::env::current_exe().unwrap();
    let out = Command::new(exe)
        .args(["--exact", "v0130_subprocess_zero_stderr_on_transport_errors", "--nocapture"])
        .env("SOLARIS_V0130_ZERO_STDERR_CHILD", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "child failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.stderr.is_empty(),
        "DefaultProtocol MUST emit 0 bytes to stderr; got {} bytes: {:?}",
        out.stderr.len(),
        String::from_utf8_lossy(&out.stderr)
    );
}

// ============================================================================
// Pillar 5: Optional DefaultProtocol Proxy Support
// ============================================================================

fn extract_header(raw_req: &str, name: &str) -> Option<String> {
    raw_req.lines().find_map(|line| {
        let (k, v) = line.split_once(':')?;
        if k.eq_ignore_ascii_case(name) {
            Some(v.trim().to_owned())
        } else {
            None
        }
    })
}

fn expected_basic_auth(credentials: &str) -> String {
    format!(
        "Basic {}",
        solaris_agent::util::base64::encode(credentials.as_bytes())
    )
}

#[tokio::test]
async fn v0130_pillar5_default_protocol_proxy_custom_auth_bypass_407_redirect_and_entry() {
    // 1. Fail-fast `400 invalid-proxy` validation matrix + Debug redaction
    let bad_configs = vec![
        ProxyConfig::Custom(CustomProxyConfig::new()),
        ProxyConfig::Custom(
            CustomProxyConfig::new()
                .with_url("http://127.0.0.1:8080")
                .with_http("http://127.0.0.1:8081"),
        ),
        ProxyConfig::url("socks5://127.0.0.1:1080"),
        ProxyConfig::url("http://127.0.0.1:8080/path"),
        ProxyConfig::url("http://127.0.0.1:8080?q=1"),
        ProxyConfig::url("http://127.0.0.1:8080#frag"),
        ProxyConfig::url("http://user%ZZ:pass@127.0.0.1:8080"),
        ProxyConfig::url("http://127.0.0.1:0"),
        ProxyConfig::url(" http://127.0.0.1:8080 "),
        ProxyConfig::Custom(
            CustomProxyConfig::new()
                .with_url("http://127.0.0.1:8080")
                .with_no_proxy(["*.example.com"]),
        ),
        ProxyConfig::Custom(
            CustomProxyConfig::new()
                .with_url("http://127.0.0.1:8080")
                .with_no_proxy(["10.0.0.0/99"]),
        ),
        ProxyConfig::Custom(
            CustomProxyConfig::new()
                .with_url("http://127.0.0.1:8080")
                .with_no_proxy(["example.com:0"]),
        ),
        ProxyConfig::Custom(
            CustomProxyConfig::new()
                .with_url("http://127.0.0.1:8080")
                .with_no_proxy(["."]),
        ),
    ];
    for cfg in bad_configs {
        let e = DefaultProtocol::with_proxy(cfg).unwrap_err();
        assert_eq!(e.code, "invalid-proxy");
        assert_eq!(e.status, 400);
    }

    // Credential redaction in Debug on DefaultProtocol
    let cred_proto =
        DefaultProtocol::with_proxy(ProxyConfig::url("http://alice_sec:p4ss_sec@127.0.0.1:8080"))
            .unwrap();
    let dbg = format!("{cred_proto:?}");
    assert!(!dbg.contains("alice_sec"), "{dbg}");
    assert!(!dbg.contains("p4ss_sec"), "{dbg}");
    assert!(dbg.contains("http://***@127.0.0.1:8080"), "{dbg}");

    // 2. Live HTTP forward proxy: UTF-8 Basic auth + username-only `user@` Basic auth + zero credential leak
    let seen_proxy_auth = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
    let seen_proxy_lines = Arc::new(Mutex::new(Vec::<String>::new()));
    let spa = Arc::clone(&seen_proxy_auth);
    let spl = Arc::clone(&seen_proxy_lines);
    let (proxy_url, proxy_handle) = spawn_http_server(move |_, req| {
        let first_line = req.lines().next().unwrap_or("").to_owned();
        spl.lock().unwrap().push(first_line);
        spa.lock()
            .unwrap()
            .push(extract_header(&req, "proxy-authorization"));
        RawHttpResponse::sse(chat_sse_ok("via-proxy"))
    })
    .await;
    let proxy_addr = proxy_url.strip_prefix("http://").unwrap().to_owned();

    // Upstream server that should NOT be reached when proxied, and SHOULD be reached when bypassed
    let upstream_hits = Arc::new(AtomicUsize::new(0));
    let uh = Arc::clone(&upstream_hits);
    let (upstream_url, upstream_handle) = spawn_http_server(move |_, _| {
        uh.fetch_add(1, Ordering::SeqCst);
        RawHttpResponse::sse(chat_sse_ok("direct-upstream"))
    })
    .await;

    // 2a. UTF-8 userinfo (`用户:密 码`)
    let utf8_proto = DefaultProtocol::with_proxy(ProxyConfig::url(format!(
        "http://用户:密%20码@{proxy_addr}"
    )))
    .unwrap();
    let mut s = utf8_proto
        .stream(json!({
            "provider": live_provider("chat-completions", &upstream_url),
            "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
            "secret": "sk-test"
        }))
        .await
        .unwrap();
    let mut got_text = String::new();
    while let Some(item) = s.next().await {
        let ev = item.unwrap();
        if ev["type"] == "result" {
            got_text = ev["text"].as_str().unwrap().to_owned();
        }
    }
    assert_eq!(got_text, "via-proxy");
    assert_eq!(upstream_hits.load(Ordering::SeqCst), 0);

    // 2b. Username-only (`solo_user@`)
    let user_only_proto =
        DefaultProtocol::with_proxy(ProxyConfig::url(format!("http://solo_user@{proxy_addr}")))
            .unwrap();
    let mut s2 = user_only_proto
        .stream(json!({
            "provider": live_provider("chat-completions", &upstream_url),
            "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
            "secret": "sk-test"
        }))
        .await
        .unwrap();
    while let Some(item) = s2.next().await {
        item.unwrap();
    }
    let auths = seen_proxy_auth.lock().unwrap().clone();
    assert_eq!(auths.len(), 2);
    assert_eq!(auths[0].as_deref(), Some(expected_basic_auth("用户:密 码").as_str()));
    assert_eq!(auths[1].as_deref(), Some(expected_basic_auth("solo_user:").as_str()));
    assert!(
        seen_proxy_lines.lock().unwrap()[0].starts_with(&format!("POST {upstream_url}/v1/chat/completions")),
        "expected absolute-form HTTP proxy request, got: {:?}",
        seen_proxy_lines.lock().unwrap()
    );

    // 3. `no_proxy` bypass (`*` on IP literal, `:port`, and CIDR) connects directly to upstream!
    let upstream_port = upstream_url.rsplit(':').next().unwrap();
    for rule in ["*", &format!("127.0.0.1:{upstream_port}"), "127.0.0.0/8"] {
        let before = upstream_hits.load(Ordering::SeqCst);
        let bypass_proto = DefaultProtocol::with_proxy(ProxyConfig::custom(
            CustomProxyConfig::new()
                .with_url(&proxy_url)
                .with_no_proxy([rule]),
        ))
        .unwrap();
        let mut s = bypass_proto
            .stream(json!({
                "provider": live_provider("chat-completions", &upstream_url),
                "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
                "secret": "sk-test"
            }))
            .await
            .unwrap();
        let mut t = String::new();
        while let Some(item) = s.next().await {
            let ev = item.unwrap();
            if ev["type"] == "result" {
                t = ev["text"].as_str().unwrap().to_owned();
            }
        }
        assert_eq!(t, "direct-upstream", "rule={rule}");
        assert_eq!(upstream_hits.load(Ordering::SeqCst), before + 1, "rule={rule}");
    }
    proxy_handle.abort();
    upstream_handle.abort();

    // 4. HTTP 407 Proxy Authentication Required -> non-retryable `invalid-request` with `details: None` across ALL 3 protocols!
    let (p407_url, p407_handle) = spawn_http_server(|_, _| {
        RawHttpResponse::status(
            407,
            "application/json",
            vec![("Proxy-Authenticate", "Basic realm=\"corp\"")],
            r#"{"error":{"code":"context_length_exceeded","message":"PROXY_SECRET_407"}}"#,
        )
    })
    .await;
    let p407_proto = DefaultProtocol::with_proxy(ProxyConfig::url(&p407_url)).unwrap();
    for kind in ["chat-completions", "openai-responses", "anthropic-messages"] {
        let err = p407_proto
            .stream(json!({
                "provider": live_provider(kind, "http://127.0.0.1:9"),
                "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
                "secret": "sk-test"
            }))
            .await
            .err()
            .unwrap();
        assert_eq!(err.code, "invalid-request", "kind={kind}");
        assert!(!err.retryable, "kind={kind}");
        assert!(err.details.is_none(), "407 must have details=None for {kind}: {:?}", err.details);
    }
    p407_handle.abort();

    // 5. 302 redirect NEVER followed even through proxy (`Policy::none()`)
    let target_followed = Arc::new(AtomicBool::new(false));
    let tf = Arc::clone(&target_followed);
    let (redir_target_url, redir_target_handle) = spawn_http_server(move |_, _| {
        tf.store(true, Ordering::SeqCst);
        RawHttpResponse::sse(chat_sse_ok("should-not-follow"))
    })
    .await;
    let rt_url = redir_target_url.clone();
    let (p302_url, p302_handle) = spawn_http_server(move |_, _| {
        RawHttpResponse::status(
            302,
            "text/plain",
            vec![("Location", &format!("{rt_url}/v1/chat/completions"))],
            "moved",
        )
    })
    .await;
    let p302_proto = DefaultProtocol::with_proxy(ProxyConfig::url(&p302_url)).unwrap();
    let err302 = p302_proto
        .stream(json!({
            "provider": live_provider("chat-completions", "http://127.0.0.1:9"),
            "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
            "secret": "sk-test"
        }))
        .await
        .err()
        .unwrap();
    assert!(!target_followed.load(Ordering::SeqCst), "302 redirect MUST NOT be followed!");
    assert_eq!(err302.code, "invalid-request");
    p302_handle.abort();
    redir_target_handle.abort();

    // 6. `DefaultProtocol::stream_with_entry` disambiguates two catalog entries sharing `wireModelId`
    let (shared_url, shared_handle) = spawn_http_server(|idx, _| match idx {
        0 => RawHttpResponse::sse(chat_sse_ok("chat-ok")),
        1 => RawHttpResponse::sse(responses_sse_ok("resp-ok")),
        _ => RawHttpResponse::sse(anthropic_sse_ok("anth-ok")),
    })
    .await;
    let shared_prov = json!({
        "id": "shared",
        "type": "chat-completions",
        "baseUrl": format!("{shared_url}/v1"),
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {"id": "alias-a", "wireModelId": "gpt-shared", "contextTokens": 32_000, "maxOutputTokens": 4_000},
            {"id": "alias-b", "wireModelId": "gpt-shared", "contextTokens": 32_000, "maxOutputTokens": 4_000},
        ],
    });
    let dir = tempfile::tempdir().unwrap();
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(ProfileOptions::new("main", "shared", "shared/alias-b")).unwrap()],
        vec![shared_prov],
    );
    s_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-test".into()) })));
    // Passing DefaultProtocol explicitly uses `stream_with_entry` — MUST NOT fail with 400 invalid-model!
    s_opts.protocol = Some(Arc::new(DefaultProtocol::new()));
    let srv = create_agent_server(s_opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    sess.submit("disambiguate", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(sess.turns(None).unwrap()[0]["status"], json!("completed"));
    sess.close().await;
    srv.close().await;
    shared_handle.abort();
}

// Safe subprocess verification of `ProxyConfig::None` ignoring `HTTP_PROXY`,
// `ProxyConfig::Env` honoring `HTTP_PROXY` / `no_proxy`, and FAIL-CLOSED on `ALL_PROXY=socks5://...`!
#[test]
fn v0130_subprocess_env_proxy_modes_and_fail_closed() {
    match std::env::var("SOLARIS_V0130_ENV_PROXY_CHILD").as_deref() {
        Ok("route") => {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let upstream_url = std::env::var("SOLARIS_TEST_UPSTREAM_URL").unwrap();
                let mk_req = || {
                    json!({
                        "provider": live_provider("chat-completions", &upstream_url),
                        "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
                        "secret": "sk-test"
                    })
                };
                // 1. DefaultProtocol::new() MUST ignore HTTP_PROXY and hit upstream directly!
                let direct = DefaultProtocol::new();
                let mut s1 = direct.stream(mk_req()).await.unwrap();
                let mut t1 = String::new();
                while let Some(item) = s1.next().await {
                    let ev = item.unwrap();
                    if ev["type"] == "result" {
                        t1 = ev["text"].as_str().unwrap().to_owned();
                    }
                }
                assert_eq!(t1, "direct-upstream");

                // 2. DefaultProtocol::from_env_proxy() MUST route through HTTP_PROXY!
                let env_proto = DefaultProtocol::from_env_proxy().unwrap();
                let mut s2 = env_proto.stream(mk_req()).await.unwrap();
                let mut t2 = String::new();
                while let Some(item) = s2.next().await {
                    let ev = item.unwrap();
                    if ev["type"] == "result" {
                        t2 = ev["text"].as_str().unwrap().to_owned();
                    }
                }
                assert_eq!(t2, "via-env-proxy");
            });
            return;
        }
        Ok("fail_closed") => {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let upstream_url = std::env::var("SOLARIS_TEST_UPSTREAM_URL").unwrap();
                let env_proto = DefaultProtocol::from_env_proxy().unwrap();
                let err = env_proto
                    .stream(json!({
                        "provider": live_provider("chat-completions", &upstream_url),
                        "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
                        "secret": "sk-test"
                    }))
                    .await
                    .err()
                    .unwrap();
                assert_eq!(err.code, "transport");
                assert!(err.retryable);
                let d = err.details.as_ref().unwrap();
                assert_eq!(d["transport"]["source"], json!("send-exception"));
                let serialized = format!("{err:?} {d}");
                assert!(!serialized.contains("env_secret_user"), "{serialized}");
                assert!(!serialized.contains("env_secret_pass"), "{serialized}");
                assert!(!serialized.contains("socks5"), "{serialized}");
            });
            return;
        }
        Ok("no_proxy") => {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let upstream_url = std::env::var("SOLARIS_TEST_UPSTREAM_URL").unwrap();
                let env_proto = DefaultProtocol::from_env_proxy().unwrap();
                let mut s = env_proto
                    .stream(json!({
                        "provider": live_provider("chat-completions", &upstream_url),
                        "payload": {"model": "fast", "messages": [{"role": "user", "content": "hi"}], "maxOutputTokens": 64},
                        "secret": "sk-test"
                    }))
                    .await
                    .unwrap();
                let mut text = String::new();
                while let Some(item) = s.next().await {
                    let ev = item.unwrap();
                    if ev["type"] == "result" {
                        text = ev["text"].as_str().unwrap().to_owned();
                    }
                }
                assert_eq!(text, "direct-upstream");
            });
            return;
        }
        _ => {}
    }

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let upstream_hits = Arc::new(AtomicUsize::new(0));
        let uh = Arc::clone(&upstream_hits);
        let (upstream_url, upstream_handle) = spawn_http_server(move |_, _| {
            uh.fetch_add(1, Ordering::SeqCst);
            RawHttpResponse::sse(chat_sse_ok("direct-upstream"))
        })
        .await;
        let (proxy_url, proxy_handle) = spawn_http_server(|_, _| {
            RawHttpResponse::sse(chat_sse_ok("via-env-proxy"))
        })
        .await;

        let exe = std::env::current_exe().unwrap();

        // Child 1: HTTP_PROXY set, no_proxy cleared
        let out1 = Command::new(&exe)
            .args(["--exact", "v0130_subprocess_env_proxy_modes_and_fail_closed", "--nocapture"])
            .env("SOLARIS_V0130_ENV_PROXY_CHILD", "route")
            .env("SOLARIS_TEST_UPSTREAM_URL", &upstream_url)
            .env("HTTP_PROXY", &proxy_url)
            .env_remove("http_proxy")
            .env_remove("ALL_PROXY")
            .env_remove("all_proxy")
            .env_remove("NO_PROXY")
            .env_remove("no_proxy")
            .output()
            .unwrap();
        assert!(
            out1.status.success(),
            "route child failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out1.stdout),
            String::from_utf8_lossy(&out1.stderr)
        );
        assert_eq!(upstream_hits.load(Ordering::SeqCst), 1, "only DefaultProtocol::new() should hit upstream");

        // Child 2: ALL_PROXY=socks5://... -> MUST fail closed and NEVER dial upstream!
        let hits_before = upstream_hits.load(Ordering::SeqCst);
        let out2 = Command::new(&exe)
            .args(["--exact", "v0130_subprocess_env_proxy_modes_and_fail_closed", "--nocapture"])
            .env("SOLARIS_V0130_ENV_PROXY_CHILD", "fail_closed")
            .env("SOLARIS_TEST_UPSTREAM_URL", &upstream_url)
            .env("ALL_PROXY", "socks5://env_secret_user:env_secret_pass@127.0.0.1:1080")
            .env_remove("HTTP_PROXY")
            .env_remove("http_proxy")
            .env_remove("all_proxy")
            .env_remove("NO_PROXY")
            .env_remove("no_proxy")
            .output()
            .unwrap();
        assert!(
            out2.status.success(),
            "fail_closed child failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out2.stdout),
            String::from_utf8_lossy(&out2.stderr)
        );
        assert_eq!(
            upstream_hits.load(Ordering::SeqCst),
            hits_before,
            "fail_closed child MUST NOT bypass invalid socks5:// proxy!"
        );

        // Child 3: HTTP_PROXY set + no_proxy=127.0.0.0/8 -> bypasses proxy and hits upstream directly!
        let out3 = Command::new(&exe)
            .args(["--exact", "v0130_subprocess_env_proxy_modes_and_fail_closed", "--nocapture"])
            .env("SOLARIS_V0130_ENV_PROXY_CHILD", "no_proxy")
            .env("SOLARIS_TEST_UPSTREAM_URL", &upstream_url)
            .env("HTTP_PROXY", &proxy_url)
            .env("no_proxy", "127.0.0.0/8")
            .env_remove("http_proxy")
            .env_remove("ALL_PROXY")
            .env_remove("all_proxy")
            .env_remove("NO_PROXY")
            .output()
            .unwrap();
        assert!(
            out3.status.success(),
            "no_proxy child failed: stdout={} stderr={}",
            String::from_utf8_lossy(&out3.stdout),
            String::from_utf8_lossy(&out3.stderr)
        );
        assert_eq!(upstream_hits.load(Ordering::SeqCst), hits_before + 1);

        proxy_handle.abort();
        upstream_handle.abort();
    });
}

// ============================================================================
// Extra adversarial coverage: non-model ServiceError.details preservation,
// recall_context sideband retry, and real SIGKILL recovery of orphan attempt:2
// ============================================================================

#[tokio::test]
async fn v0130_pillar4_non_model_service_error_details_preserved() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Non-model `turn-step-limit` omits read-time `retryable` in `turns()`
    let echo = define_tool(ToolOptions::new(
        "echo",
        "echo",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    ))
    .unwrap();
    let proto = ScriptedStreamProtocol::new(|_, _| {
        Ok(Box::pin(futures_util::stream::once(async {
            let mut r = tool_reply(vec![json!({"id": "c1", "name": "echo", "arguments": "{}"})]);
            r["type"] = json!("result");
            Ok(r)
        })))
    });
    let mut p = ProfileOptions::new("main", "step-lim", "prov/fast");
    p.tools = vec!["echo".into()];
    p.limits.max_turn_steps = Some(1);
    let mut opts = AgentServerOptions::new(
        dir.path().join("step_lim"),
        vec![define_profile(p).unwrap()],
        vec![default_provider()],
    );
    opts.registered_tools = vec![echo];
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    sess.submit("exceed step limit", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let turns = sess.turns(None).unwrap();
    assert_eq!(turns[0]["error"]["code"], json!("turn-step-limit"));
    assert!(
        turns[0].get("retryable").is_none(),
        "non-model turn error MUST omit retryable: {}",
        turns[0]
    );
    sess.close().await;
    srv.close().await;

    // 2. Non-model pre-send `ServiceError("context-overflow")` with `{estimatedInputTokens, availableInputTokens}`
    //    MUST preserve its structured `details` untouched on BOTH `turn_failed` AND `turns()`!
    let tiny_prov = json!({
        "id": "tiny",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "small", "contextTokens": 300, "maxOutputTokens": 100}],
    });
    // Compaction attempt fails (cannot shrink a single huge user prompt), then post-BlockingCompact
    // budget check returns non-model `Error::new("context-overflow", 400).with_details({estimatedInputTokens, availableInputTokens})`.
    let proto2 = ScriptedStreamProtocol::new(|_, _| Err(Error::model("invalid-request", false)));
    let mut p2 = ProfileOptions::new("main", "tiny", "tiny/small");
    p2.context = Some(ContextOptions {
        headroom_tokens: Some(50),
        compaction: Some(CompactionOptions::default()),
        recall_synthesis: None,
        ..Default::default()
    });
    let mut opts2 = AgentServerOptions::new(
        dir.path().join("pre_overflow"),
        vec![define_profile(p2).unwrap()],
        vec![tiny_prov],
    );
    opts2.protocol = Some(Arc::clone(&proto2) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(opts2).unwrap();
    let sess2 = srv2.create_session(CreateSessionOptions::new("main")).await.unwrap();
    let mut watch = sess2.watch(None).unwrap();
    let _ = watch.next().await.unwrap().unwrap();

    sess2.submit(&"word ".repeat(600), None, None).await.unwrap();
    let evs = drain_watch_until_type(&mut watch, "turn_failed").await;
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let tf = evs.iter().find(|e| e["type"] == "turn_failed").unwrap();
    assert_eq!(tf["error"]["code"], json!("context-overflow"));
    assert!(
        tf["details"]["estimatedInputTokens"].is_u64(),
        "non-model ServiceError.details MUST be preserved untouched on turn_failed: {tf}"
    );
    assert!(tf["details"]["availableInputTokens"].is_u64());
    assert_eq!(tf["error"]["details"], tf["details"]);

    let turns2 = sess2.turns(None).unwrap();
    assert_eq!(turns2[0]["error"]["code"], json!("context-overflow"));
    assert_eq!(turns2[0]["retryable"], json!(false));
    assert_eq!(turns2[0]["details"], tf["details"]);
    assert_eq!(turns2[0]["error"]["details"], tf["details"]);
    sess2.close().await;
    srv2.close().await;
}

#[tokio::test]
async fn v0130_pillar2_recall_context_sideband_retry() {
    let dir = tempfile::tempdir().unwrap();
    let big_body = format!("archived-fact-42 {}", "detail-segment ".repeat(1100));
    let big_body_c = big_body.clone();
    let proto = ScriptedStreamProtocol::new(move |idx, _req| match idx {
        // Turn 1: verbose reply (> 12_000 chars) so recalling it with a question triggers synthesis sideband!
        0 => {
            let text = big_body_c.clone();
            Ok(Box::pin(futures_util::stream::once(async move {
                let mut r = text_reply(&text);
                r["type"] = json!("result");
                Ok(r)
            })))
        }
        // Turn 2: kept unit so compaction has something to keep
        1 => Ok(Box::pin(futures_util::stream::once(async {
            let mut r = text_reply("turn-2-kept");
            r["type"] = json!("result");
            Ok(r)
        }))),
        // Compaction sideband plan compacting u_1..u_2 into c_1
        2 => Ok(Box::pin(futures_util::stream::once(async {
            let plan = json!({
                "spans": [
                    {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Archived fact summary.", "preservedRefs": null},
                    {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": null, "preservedRefs": null}
                ]
            })
            .to_string();
            let mut r = text_reply(&plan);
            r["type"] = json!("result");
            Ok(r)
        }))),
        // Turn 3 step 1: invoke recall_context with question over c_1 -> triggers sideband(purpose="recall")
        3 => Ok(Box::pin(futures_util::stream::once(async {
            let mut r = tool_reply(vec![json!({
                "id": "rc1",
                "name": "recall_context",
                "arguments": r#"{"startUnitId":"c_1","endUnitId":"c_1","question":"what fact was archived?"}"#
            })]);
            r["type"] = json!("result");
            Ok(r)
        }))),
        // Recall sideband attempt 1 fails with retryable transport!
        4 => Err(Error::model("transport", true).with_details(json!({
            "transport": {"source": "send-exception", "elapsedMs": 3}
        }))),
        // Recall sideband attempt 2 succeeds!
        5 => Ok(Box::pin(futures_util::stream::once(async {
            let mut r = text_reply("Recalled: archived-fact-42");
            r["type"] = json!("result");
            Ok(r)
        }))),
        // Turn 3 step 2: final answer
        _ => Ok(Box::pin(futures_util::stream::once(async {
            let mut r = text_reply("Final: archived-fact-42");
            r["type"] = json!("result");
            Ok(r)
        }))),
    });

    let mut p = ProfileOptions::new("main", "recall-retry", "prov/fast");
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
        vec![default_provider()],
    );
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();

    sess.submit("remember archived-fact-42", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.submit("second turn", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.compact(None, Some(CompactOptions::with_focus("all")))
        .await
        .unwrap();

    let mut watch = sess.watch(None).unwrap();
    let _ = watch.next().await.unwrap().unwrap();
    sess.submit("recall it", None, None).await.unwrap();
    let evs = drain_watch_until_type(&mut watch, "turn_completed").await;
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let recall_retry = evs
        .iter()
        .find(|e| e["type"] == "attempt_retry" && e["purpose"] == "recall")
        .expect("recall sideband must emit attempt_retry with purpose=recall");
    assert!(
        recall_retry.get("turnId").is_none(),
        "recall attempt_retry MUST omit turnId: {recall_retry}"
    );
    assert_eq!(recall_retry["hadDelta"], json!(false));
    assert_eq!(recall_retry["failedAttempt"], json!(1));
    assert_eq!(recall_retry["nextAttempt"], json!(2));

    sess.close().await;
    srv.close().await;
}

#[test]
fn v0130_subprocess_orphan_attempt2_sigkill_recovery() {
    if let Ok(data_dir) = std::env::var("SOLARIS_V0130_ORPHAN_ATTEMPT2_DIR") {
        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let sid = std::env::var("SOLARIS_V0130_ORPHAN_SID").unwrap();
            let proto = ScriptedStreamProtocol::new(|idx, _| match idx {
                0 => Err(Error::model("transport", true)),
                _ => {
                    // Signal parent that attempt 2 is live & pending in journal, then hang for SIGKILL
                    println!("READY_ATTEMPT_2");
                    Ok(Box::pin(futures_util::stream::pending::<Result<Value>>()))
                }
            });
            let mut p = ProfileOptions::new("main", "orphan-a2", "prov/fast");
            p.limits.model_retry = Some(fast_retry(3));
            let mut opts = AgentServerOptions::new(
                &data_dir,
                vec![define_profile(p).unwrap()],
                vec![default_provider()],
            );
            opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
            let srv = create_agent_server(opts).unwrap();
            let mut cs = CreateSessionOptions::new("main");
            cs.session_id = Some(sid);
            let sess = srv.create_session(cs).await.unwrap();
            sess.submit("crash on attempt 2", None, None).await.unwrap();
            tokio::time::sleep(Duration::from_secs(30)).await;
        });
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let sid = "orphan-attempt2-session";
    let exe = std::env::current_exe().unwrap();
    let mut child = Command::new(exe)
        .args([
            "--exact",
            "v0130_subprocess_orphan_attempt2_sigkill_recovery",
            "--nocapture",
        ])
        .env("SOLARIS_V0130_ORPHAN_ATTEMPT2_DIR", dir.path())
        .env("SOLARIS_V0130_ORPHAN_SID", sid)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    // Wait for child to print READY_ATTEMPT_2 (meaning attempt:1 failed & attempt:2 is pending in journal)
    use std::io::{BufRead, BufReader};
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    loop {
        line.clear();
        let n = reader.read_line(&mut line).unwrap();
        assert!(n > 0, "child exited before READY_ATTEMPT_2");
        if line.contains("READY_ATTEMPT_2") {
            break;
        }
    }
    // Give journal append a moment then SIGKILL!
    std::thread::sleep(Duration::from_millis(30));
    child.kill().unwrap();
    let _ = child.wait();

    // Reopen session in parent and call explicit `recover()`
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let mut p = ProfileOptions::new("main", "orphan-a2", "prov/fast");
        p.limits.model_retry = Some(fast_retry(3));
        let srv = create_agent_server(AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![default_provider()],
        ))
        .unwrap();
        let sess = srv.open_session(sid).await.unwrap();
        sess.recover().await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

        let jpath = dir.path().join("sessions").join(sid).join("journal.jsonl");
        let raw_j = fs::read_to_string(&jpath).unwrap();
        let mut latest = std::collections::BTreeMap::new();
        for l in raw_j.lines() {
            let entry: Value = serde_json::from_str(l).unwrap();
            for ch in entry["changes"].as_array().into_iter().flatten() {
                if let Some(k) = ch["id"].as_str()
                    && k.starts_with("attempt:")
                {
                    latest.insert(k.to_owned(), ch["value"]["status"].as_str().unwrap_or("").to_owned());
                }
            }
        }
        let a1 = latest
            .iter()
            .find(|(k, _)| k.ends_with(":1"))
            .expect("attempt:1 must exist");
        let a2 = latest
            .iter()
            .find(|(k, _)| k.ends_with(":2"))
            .expect("attempt:2 must exist");
        assert_eq!(a1.1, "failed", "attempt:1 must stay failed");
        assert_eq!(a2.1, "failed", "orphaned pending attempt:2 must be recovered as failed");

        sess.close().await;
        srv.close().await;
    });
}
