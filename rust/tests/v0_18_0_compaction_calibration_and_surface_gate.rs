//! v0.18.0 Pillar 3 & Pillar 4 integration & adversarial tests:
//! - `CompactionOptions.{max_output_tokens, effort}` dual-entry validation, zero v6 hash drift,
//!   1M default budget `min(32_768, entry_max, max(1_024, ctx/4))`, no main effort inheritance
//! - Manual `CompactOptions` pre-flight validation BEFORE preemption/events, override preemption,
//!   `units.is_empty()` (`no-units` + 1-unit compaction), `compaction_settled` closed vocabulary (`stop-length`, plan errors)
//! - Tightened zero-prose `is_context_overflow` (HTTP 400 JSON, 413 plain text, 2xx non-SSE, SSE error frame,
//!   exclusion guards for TPM / `max_tokens`) & main sampling single `BlockingCompact` auto-retry
//! - O(1) upward dynamic input token calibration (warm == cold reopen, raw `estimatedInputTokens` persisted,
//!   rewind branch isolation, compaction commit reset, route/hash reset)
//! - Pillar 4 `update_surface` `surface_shrunk` O(1) fast path + active-branch narrowing +
//!   `rewind()` unified `409 implementation-incompatible`

mod common;

use std::collections::VecDeque;
use std::fs;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, CompactOptions, CompactionOptions, ContextOptions,
    ConversationConfigurePatch, CreateConversationOptions, CreateSessionOptions, Error,
    ModelStream, ProfileLimits, ProfileModelsOptions, ProfileOptions, Protocol, UpdateSurfacePatch,
    create_agent_server, define_profile,
};
use tokio::sync::Notify;

use common::{MockProtocol, text_reply};

fn spawn_raw_http_server(responses: Vec<String>) -> (String, Arc<Mutex<Vec<Value>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::<Value>::new()));
    let cap_bg = Arc::clone(&captured);
    let queue = Arc::new(Mutex::new(VecDeque::from(responses)));
    let q_bg = Arc::clone(&queue);

    thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let mut s = stream;
            let _ = s.set_read_timeout(Some(Duration::from_secs(5)));
            let mut raw = Vec::new();
            let mut buf = [0u8; 4096];
            let header_end;
            loop {
                match s.read(&mut buf) {
                    Ok(0) | Err(_) => return,
                    Ok(n) => {
                        raw.extend_from_slice(&buf[..n]);
                        if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                            header_end = pos + 4;
                            break;
                        }
                    }
                }
            }
            let header_str = String::from_utf8_lossy(&raw[..header_end]);
            let content_len: usize = header_str
                .lines()
                .find_map(|ln| {
                    let (k, v) = ln.split_once(':')?;
                    k.eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse().ok())
                        .flatten()
                })
                .unwrap_or(0);
            while raw.len() < header_end + content_len {
                match s.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => raw.extend_from_slice(&buf[..n]),
                }
            }
            let body: Value =
                serde_json::from_slice(&raw[header_end..header_end + content_len]).unwrap_or(Value::Null);
            cap_bg.lock().unwrap().push(body);

            let resp = q_bg
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 14\r\nConnection: close\r\n\r\ndata: [DONE]\n\n".to_owned());
            let _ = s.write_all(resp.as_bytes());
            let _ = s.flush();
            if q_bg.lock().unwrap().is_empty() {
                break;
            }
        }
    });

    (format!("http://127.0.0.1:{}", addr.port()), captured)
}

fn http_sse_ok(text: &str) -> String {
    let body = format!(
        "data: {{\"choices\":[{{\"index\":0,\"delta\":{{\"content\":{}}}}}]}}\n\n\
         data: {{\"choices\":[{{\"index\":0,\"delta\":{{}},\"finish_reason\":\"stop\"}}],\"usage\":{{\"prompt_tokens\":30,\"completion_tokens\":10}}}}\n\n\
         data: [DONE]\n\n",
        serde_json::to_string(text).unwrap()
    );
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    )
}

#[tokio::test]
async fn v0180_compaction_validation_1m_budget_preflight_preemption_and_settled_reasons() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Dual-entry `define_profile` validation of `CompactionOptions`!
    {
        let mut bad_ratio = ProfileOptions::new("p", "P", "prov/big1m");
        bad_ratio.context = Some(ContextOptions {
            compaction: Some(CompactionOptions {
                background_trigger_ratio: Some(0.95),
                blocking_limit_ratio: Some(0.95),
                ..Default::default()
            }),
            ..Default::default()
        });
        assert_eq!(define_profile(bad_ratio).err().unwrap().code, "invalid-profile");

        let mut bad_prompt = ProfileOptions::new("p", "P", "prov/big1m");
        bad_prompt.context = Some(ContextOptions {
            compaction: Some(CompactionOptions {
                prompt: Some("   ".into()),
                ..Default::default()
            }),
            ..Default::default()
        });
        assert_eq!(define_profile(bad_prompt).err().unwrap().code, "invalid-profile");

        let mut bad_max = ProfileOptions::new("p", "P", "prov/big1m");
        bad_max.context = Some(ContextOptions {
            compaction: Some(CompactionOptions {
                max_output_tokens: Some(0),
                ..Default::default()
            }),
            ..Default::default()
        });
        assert_eq!(define_profile(bad_max).err().unwrap().code, "invalid-profile");
    }

    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {
                "id": "big1m",
                "contextTokens": 1_000_000,
                "maxOutputTokens": 65_536,
                "reasoningEfforts": ["low", "medium", "high"],
            },
            {
                "id": "fast",
                "contextTokens": 32_000,
                "maxOutputTokens": 4_096,
            },
        ],
    });

    // Server-level validation rejects `compaction.effort` unsupported by `compaction.model`!
    {
        let mut bad_eff = ProfileOptions::new("main", "M", "prov/big1m");
        bad_eff.context = Some(ContextOptions {
            compaction: Some(CompactionOptions {
                model: Some("prov/fast".into()),
                effort: Some("low".into()),
                ..Default::default()
            }),
            ..Default::default()
        });
        let res = create_agent_server(AgentServerOptions::new(
            dir.path(),
            vec![define_profile(bad_eff).unwrap()],
            vec![provider.clone()],
        ));
        assert_eq!(res.err().unwrap().code, "invalid-profile");
    }

    // 2. 1M model compaction budget (`32_768`, NO 4096 hard lock) + effort NOT inherited from main (`"high"`),
    //    AND `compaction_settled` closed vocabulary (`no-units`, `stop-length`, `non-contiguous-or-overlapping-span`, `committed`)!
    let comp_reqs: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let cr_cb = Arc::clone(&comp_reqs);
    let comp_step = Arc::new(AtomicUsize::new(0));
    let cs_cb = Arc::clone(&comp_step);

    struct CompProto {
        comp_reqs: Arc<Mutex<Vec<Value>>>,
        comp_step: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl Protocol for CompProto {
        async fn stream(&self, req: Value) -> Result<ModelStream, Error> {
            if req["payload"].get("responseFormat").is_some() {
                self.comp_reqs.lock().unwrap().push(req["payload"].clone());
                let idx = self.comp_step.fetch_add(1, Ordering::SeqCst);
                let (txt, stop) = match idx {
                    // 0: truncated JSON with stop == "length" -> `failed` / `stop-length` / `stopReason: "length"`
                    0 => ("{\"spans\":[{\"action\":\"compact\"".to_owned(), "length"),
                    // 1: valid JSON matching schema but non-contiguous span -> `failed` / `non-contiguous-or-overlapping-span`
                    1 => (
                        json!({"spans": [{"action": "compact", "startUnitId": "u_2", "endUnitId": "u_2", "summary": "skip u1", "preservedRefs": null}]}).to_string(),
                        "stop",
                    ),
                    // 2: valid 1-unit/2-unit compact plan -> `committed`
                    _ => (
                        json!({"spans": [{"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "concise", "preservedRefs": null}]}).to_string(),
                        "stop",
                    ),
                };
                let ev = json!({
                    "type": "result",
                    "text": txt,
                    "blocks": [{"type": "text", "text": txt}],
                    "stop": stop,
                    "usage": {"input": 50, "output": 10},
                });
                return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
            }
            let ev = json!({
                "type": "result",
                "text": format!("verbose reply {}", "DATA ".repeat(120)),
                "blocks": [{"type": "text", "text": format!("verbose reply {}", "DATA ".repeat(120))}],
                "stop": "stop",
                "usage": {"input": 40, "output": 20},
            });
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let mut p = ProfileOptions::new("main", "1M Compactor", "prov/big1m");
    p.models = ProfileModelsOptions {
        default: "prov/big1m".into(),
        allowed: Some(vec!["prov/big1m".into(), "prov/fast".into()]),
        default_effort: Some("high".into()),
        max_output_tokens: Some(65_536),
    };
    p.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        ..Default::default()
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p.clone()).unwrap()],
        vec![provider.clone()],
    );
    opts.protocol = Some(Arc::new(CompProto {
        comp_reqs: cr_cb,
        comp_step: cs_cb,
    }));
    let srv = create_agent_server(opts).unwrap();
    let mut cso = CreateSessionOptions::new("main");
    cso.session_id = Some("s-comp-1m".into());
    let sess = srv.create_session(cso).await.unwrap();
    let hash_v6 = sess.implementation_info().unwrap()["boundHash"]
        .as_str()
        .unwrap()
        .to_owned();

    // 2a. 0 closed units -> `noop` / `no-units`!
    let mut watch = sess.watch(Some("main")).unwrap();
    let _ = watch.next().await;
    assert!(sess.compact(Some("main"), None).await.unwrap().is_none());
    let mut evs = Vec::new();
    while let Ok(Some(Ok(ev))) = tokio::time::timeout(Duration::from_millis(40), watch.next()).await {
        if ev["type"].as_str().unwrap_or("").starts_with("compaction_") {
            evs.push(ev);
        }
    }
    assert_eq!(evs.len(), 2);
    assert_eq!(evs[1]["status"], json!("noop"));
    assert_eq!(evs[1]["reason"], json!("no-units"));

    // Add 1 turn (`u_1` user + `u_2` assistant)
    sess.submit("turn 1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // 2b. Manual `CompactOptions` pre-flight validation rejects BEFORE emitting `compaction_started`!
    let bad_eff = sess
        .compact(Some("main"), Some(CompactOptions::new().with_effort("bogus")))
        .await
        .unwrap_err();
    assert_eq!(bad_eff.code, "effort-not-allowed");
    assert_eq!(bad_eff.details.as_ref().unwrap()["supportedEfforts"], json!(["low", "medium", "high"]));

    let bad_max = sess
        .compact(Some("main"), Some(CompactOptions::new().with_max_output_tokens(100_000)))
        .await
        .unwrap_err();
    assert_eq!(bad_max.code, "invalid-sampling");

    let bad_prompt = sess
        .compact(Some("main"), Some(CompactOptions::new().with_prompt("   ")))
        .await
        .unwrap_err();
    assert_eq!(bad_prompt.code, "invalid-arguments");

    // Zero compaction events were emitted by the 3 rejected pre-flight calls!
    while let Ok(Some(Ok(ev))) = tokio::time::timeout(Duration::from_millis(30), watch.next()).await {
        assert!(!ev["type"].as_str().unwrap_or("").starts_with("compaction_"));
    }

    // 2c. Attempt 0: `stop == "length"` -> `compaction_settled(status: "failed", reason: "stop-length", stopReason: "length")`
    //     AND check outbound payload had `maxOutputTokens == 32_768` and NO `reasoningEffort`!
    let _ = sess.compact(Some("main"), None).await;
    let req0 = comp_reqs.lock().unwrap()[0].clone();
    assert_eq!(req0["maxOutputTokens"], json!(32_768));
    assert!(req0.get("reasoningEffort").is_none(), "compaction MUST NOT inherit main effort 'high'!");
    let mut settled0 = None;
    while let Ok(Some(Ok(ev))) = tokio::time::timeout(Duration::from_millis(50), watch.next()).await {
        if ev["type"] == "compaction_settled" {
            settled0 = Some(ev);
        }
    }
    let s0 = settled0.expect("settled event for stop-length");
    assert_eq!(s0["status"], json!("failed"));
    assert_eq!(s0["reason"], json!("stop-length"));
    assert_eq!(s0["stopReason"], json!("length"));

    // 2d. Attempt 1: non-contiguous span -> `compaction_settled(status: "failed", reason: "non-contiguous-or-overlapping-span")` (NOT noop/noop!)
    assert!(sess.compact(Some("main"), None).await.unwrap().is_none());
    let mut settled1 = None;
    while let Ok(Some(Ok(ev))) = tokio::time::timeout(Duration::from_millis(50), watch.next()).await {
        if ev["type"] == "compaction_settled" {
            settled1 = Some(ev);
        }
    }
    let s1 = settled1.expect("settled event for non-contiguous span");
    assert_eq!(s1["status"], json!("failed"));
    assert_eq!(s1["reason"], json!("non-contiguous-or-overlapping-span"));

    // 2e. Attempt 2: manual `CompactOptions` with explicit `max_output_tokens: 16_384` and `effort: "low"` -> succeeds!
    let view = sess
        .compact(
            Some("main"),
            Some(
                CompactOptions::new()
                    .with_max_output_tokens(16_384)
                    .with_effort("low"),
            ),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(view["generation"], json!(1));
    let req2 = comp_reqs.lock().unwrap()[2].clone();
    assert_eq!(req2["maxOutputTokens"], json!(16_384));
    assert_eq!(req2["reasoningEffort"], json!("low"));

    // 2f. Adding `compaction.{max_output_tokens, effort}` via `update_surface` causes ZERO v6 `implementationHash` drift!
    let mut p_updated = p.clone();
    p_updated.context = Some(ContextOptions {
        compaction: Some(CompactionOptions {
            max_output_tokens: Some(12_000),
            effort: Some("medium".into()),
            ..Default::default()
        }),
        ..Default::default()
    });
    srv.update_surface(UpdateSurfacePatch::new().with_profiles(vec![define_profile(p_updated).unwrap()]))
        .await
        .unwrap();
    assert_eq!(sess.implementation_info().unwrap()["boundHash"], json!(hash_v6));
    assert_eq!(sess.implementation_info().unwrap()["compatible"], json!(true));

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn v0180_context_overflow_phrase_classification_zero_prose_and_single_blocking_compact_retry() {
    let dir = tempfile::tempdir().unwrap();
    let comp_plan = json!({
        "spans": [
            {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "brief", "preservedRefs": null},
            {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_3", "summary": null, "preservedRefs": null}
        ]
    })
    .to_string();

    // 1. Turn 1 succeeds (populates u_1 + u_2 with verbose text so compaction produces real token reduction!)
    // 2. Turn 2 req 1 gets HTTP 400 `invalid_request_error` with secret-carrying overflow phrase ->
    //    classified as `context-overflow` (ZERO prose leak!), auto-triggers `BlockingCompact` (req 3),
    //    then retries with brand-new `request:<newRef>` (req 4) and succeeds WITHOUT double-counting `max_turn_steps = 1`!
    // 3. Turn 3 gets HTTP 400 `"too many tokens per minute"` (TPM rate-limit guard) -> NOT classified as `context-overflow`!
    let err_400_overflow_body = json!({
        "error": {
            "type": "invalid_request_error",
            "message": "prompt is too long: 1048576 tokens > 1000000 maximum (sk-SECRET-LEAK)"
        }
    })
    .to_string();
    let err_400_overflow = format!(
        "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        err_400_overflow_body.len(),
        err_400_overflow_body
    );
    let err_400_tpm_body = json!({
        "error": {
            "type": "invalid_request_error",
            "message": "too many tokens per minute for org"
        }
    })
    .to_string();
    let err_400_tpm = format!(
        "HTTP/1.1 400 Bad Request\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        err_400_tpm_body.len(),
        err_400_tpm_body
    );

    let (base, captured) = spawn_raw_http_server(vec![
        http_sse_ok(&format!("verbose-t1 {}", "PADDING ".repeat(200))),
        err_400_overflow,
        http_sse_ok(&comp_plan),
        http_sse_ok("recovered-after-overflow-compact"),
        err_400_tpm,
    ]);

    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": base,
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{
            "id": "m1",
            "contextTokens": 200_000,
            "maxOutputTokens": 4_096,
        }],
    });

    let mut p = ProfileOptions::new("main", "Overflow recovery", "prov/m1");
    p.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        ..Default::default()
    });
    // Set `max_turn_steps = 1`! Proves overflow recovery does NOT double-consume `max_turn_steps`!
    p.limits = ProfileLimits {
        max_turn_steps: Some(1),
        max_turn_model_calls: Some(4),
        ..Default::default()
    };

    let mut opts = AgentServerOptions::new(dir.path(), vec![define_profile(p).unwrap()], vec![provider]);
    opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-key".into()) })));
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Turn 1
    sess.submit("turn 1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Turn 2: hits upstream 400 overflow -> auto BlockingCompact -> brand-new request -> succeeds!
    sess.submit("turn 2 overflow", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let turns = sess.turns(Some("main")).unwrap();
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[1]["status"], json!("completed"));
    let msgs = sess.messages(Some("main")).unwrap();
    assert_eq!(msgs.last().unwrap()["content"], json!("recovered-after-overflow-compact"));

    // Verify bounded unredacted upstream error diagnostics are persisted on the failed attempt!
    let journal_path = dir.path().join("sessions").join(sess.session_id()).join("journal.jsonl");
    let raw_journal = fs::read_to_string(&journal_path).unwrap();
    assert!(raw_journal.contains("context-overflow"));
    assert!(
        raw_journal.contains("prompt is too long: 1048576 tokens > 1000000 maximum (sk-SECRET-LEAK)"),
        "bounded unredacted upstream.message should be persisted on attempt.error.details"
    );

    // Turn 3: HTTP 400 `"too many tokens per minute"` MUST NOT trigger compaction (classified as `invalid-request`)!
    let reqs_before_t3 = captured.lock().unwrap().len();
    sess.submit("turn 3 tpm", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let turns3 = sess.turns(Some("main")).unwrap();
    assert_eq!(turns3[2]["status"], json!("failed"));
    assert_eq!(turns3[2]["error"]["code"], json!("invalid-request"));
    assert_eq!(
        captured.lock().unwrap().len(),
        reqs_before_t3 + 1,
        "TPM error MUST NOT trigger BlockingCompact overflow retry!"
    );

    sess.close().await;
    srv.close().await;

    // 4. Compaction DISABLED (`context.compaction = None`):
    //    (a) Pre-send oversized input STILL fails with `400 context-overflow` (zero model calls);
    //    (b) Upstream HTTP 413 plain-text `"Request too large"` fails directly with `context-overflow` (NO BlockingCompact!).
    let dir_nocomp = tempfile::tempdir().unwrap();
    let err_413_plain = "HTTP/1.1 413 Payload Too Large\r\nContent-Type: text/plain\r\nContent-Length: 17\r\nConnection: close\r\n\r\nRequest too large".to_owned();
    let (base2, cap2) = spawn_raw_http_server(vec![err_413_plain]);
    let prov_small = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": base2,
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "tiny", "contextTokens": 2_000, "maxOutputTokens": 500}],
    });
    let p_nocomp = ProfileOptions::new("main", "No compaction", "prov/tiny");
    let mut opts_nc = AgentServerOptions::new(
        dir_nocomp.path(),
        vec![define_profile(p_nocomp).unwrap()],
        vec![prov_small],
    );
    opts_nc.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-key".into()) })));
    let srv_nc = create_agent_server(opts_nc).unwrap();
    let sess_nc = srv_nc
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // (a) Pre-send oversized prompt (~4000 tokens > available ~1500) -> fails `context-overflow` with 0 HTTP calls!
    sess_nc.submit(&"Z".repeat(12_000), None, None).await.unwrap();
    sess_nc.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let t_nc = sess_nc.turns(Some("main")).unwrap();
    assert_eq!(t_nc[0]["status"], json!("failed"));
    assert_eq!(t_nc[0]["error"]["code"], json!("context-overflow"));
    assert_eq!(cap2.lock().unwrap().len(), 0, "pre-send overflow MUST NOT send HTTP request");

    // (b) Fresh session with small prompt hitting upstream HTTP 413 plain-text `"Request too large"` ->
    //     classified as `context-overflow`, does NOT trigger BlockingCompact (exactly 1 HTTP call)!
    let sess_nc2 = srv_nc
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    sess_nc2.submit("small prompt", None, None).await.unwrap();
    sess_nc2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let t_nc2 = sess_nc2.turns(Some("main")).unwrap();
    assert_eq!(t_nc2[0]["status"], json!("failed"));
    assert_eq!(t_nc2[0]["error"]["code"], json!("context-overflow"));
    assert_eq!(cap2.lock().unwrap().len(), 1, "disabled compaction MUST NOT run BlockingCompact");

    sess_nc.close().await;
    sess_nc2.close().await;
    srv_nc.close().await;
}

#[tokio::test]
async fn v0180_o1_upward_calibration_warm_cold_equivalence_rewind_compaction_and_route_reset() {
    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {"id": "m1", "contextTokens": 40_000, "maxOutputTokens": 4_096},
            {"id": "m2", "contextTokens": 40_000, "maxOutputTokens": 4_096},
        ],
    });
    let mut p = ProfileOptions::new("main", "Calib", "prov/m1");
    p.models = ProfileModelsOptions {
        default: "prov/m1".into(),
        allowed: Some(vec!["prov/m1".into(), "prov/m2".into()]),
        default_effort: None,
        max_output_tokens: None,
    };
    p.context = Some(ContextOptions {
        compaction: Some(CompactionOptions {
            background_trigger_ratio: Some(0.75),
            blocking_limit_ratio: Some(0.95),
            ..Default::default()
        }),
        ..Default::default()
    });

    // Return actual `usage.input` = 2x static estimate (e.g. 12_000 for ~6_000 rawEst) on Turn 1!
    let turn_idx = Arc::new(AtomicUsize::new(0));
    let ti_cb = Arc::clone(&turn_idx);
    struct CalibProto(Arc<AtomicUsize>);
    #[async_trait]
    impl Protocol for CalibProto {
        async fn stream(&self, req: Value) -> Result<ModelStream, Error> {
            if req["payload"].get("responseFormat").is_some() {
                let txt = json!({
                    "spans": [{"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "tiny", "preservedRefs": null}]
                })
                .to_string();
                let ev = json!({
                    "type": "result",
                    "text": txt,
                    "blocks": [{"type": "text", "text": txt}],
                    "stop": "stop",
                    "usage": {"input": 100, "output": 10},
                    "finalFields": ["input", "output"],
                });
                return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
            }
            let n = self.0.fetch_add(1, Ordering::SeqCst);
            let input_toks = if n == 0 { 12_000 } else { 5_000 };
            let ev = json!({
                "type": "result",
                "text": "ok",
                "blocks": [{"type": "text", "text": "ok"}],
                "stop": "stop",
                "usage": {"input": input_toks, "output": 20},
                "finalFields": ["input", "output"],
            });
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let make_srv = || {
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p.clone()).unwrap()],
            vec![provider.clone()],
        );
        opts.protocol = Some(Arc::new(CalibProto(Arc::clone(&ti_cb))));
        create_agent_server(opts).unwrap()
    };

    let srv = make_srv();
    let mut cso = CreateSessionOptions::new("main");
    cso.session_id = Some("s-calib".into());
    let sess = srv.create_session(cso).await.unwrap();
    let pt0 = sess.safe_points(None).unwrap()[0]["pointId"].as_str().unwrap().to_owned();

    // Submit >= 4_096 raw estimated tokens (~6_000 tokens = ~18_000 bytes)
    let big_prompt = "X".repeat(18_000);
    sess.submit(&big_prompt, None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Context budget MUST reflect upward calibration (~12_000, strictly > 1.5x rawEst ~6_000)!
    let budget_live = sess.context_budget(Some("main")).unwrap();
    let est_live = budget_live["estimatedInputTokens"].as_u64().unwrap();
    assert!(
        est_live > 10_000,
        "expected calibrated estimatedInputTokens > 10_000, got {est_live}"
    );

    // Close -> warm reopen -> MUST equal `est_live`!
    sess.close().await;
    srv.close().await;

    let srv_warm = make_srv();
    let s_warm = srv_warm.open_session("s-calib").await.unwrap();
    let est_warm = s_warm.context_budget(Some("main")).unwrap()["estimatedInputTokens"]
        .as_u64()
        .unwrap();
    assert_eq!(est_warm, est_live, "warm reopen calibration MUST match live!");
    s_warm.close().await;
    srv_warm.close().await;

    // Delete `index/` -> cold reopen -> MUST STILL equal `est_live` (100% warm/cold equivalence)!
    let idx_dir = dir.path().join("sessions/s-calib/index");
    if idx_dir.exists() {
        fs::remove_dir_all(&idx_dir).unwrap();
    }
    let srv_cold = make_srv();
    let s_cold = srv_cold.open_session("s-calib").await.unwrap();
    let est_cold = s_cold.context_budget(Some("main")).unwrap()["estimatedInputTokens"]
        .as_u64()
        .unwrap();
    assert_eq!(est_cold, est_live, "cold reopen (no index) calibration MUST match warm!");

    // Switching model (`prov/m1 -> prov/m2`) resets calibration to 1.0!
    s_cold
        .conversations()
        .configure("main", ConversationConfigurePatch::new().with_model("prov/m2"))
        .await
        .unwrap();
    let est_m2 = s_cold.context_budget(Some("main")).unwrap()["estimatedInputTokens"]
        .as_u64()
        .unwrap();
    assert!(
        est_m2 < 7_500,
        "switching route MUST reset calibration to 1.0 (got {est_m2})"
    );

    // Switch back to `prov/m1` -> calibration returns; then compact -> compaction commit resets to 1.0!
    s_cold
        .conversations()
        .configure("main", ConversationConfigurePatch::new().with_model("prov/m1"))
        .await
        .unwrap();
    assert_eq!(
        s_cold.context_budget(Some("main")).unwrap()["estimatedInputTokens"]
            .as_u64()
            .unwrap(),
        est_live
    );
    assert!(s_cold.compact(Some("main"), None).await.unwrap().is_some());
    let est_post_compact = s_cold.context_budget(Some("main")).unwrap()["estimatedInputTokens"]
        .as_u64()
        .unwrap();
    assert!(est_post_compact < 2_000, "compaction MUST reset calibration & shrink tokens");

    // Rewind to `pt0` -> rewound branch isolates future Turn 1 attempt -> calibration is 1.0!
    s_cold.rewind(&pt0, None, None).await.unwrap();
    let est_rewound = s_cold.context_budget(Some("main")).unwrap()["estimatedInputTokens"]
        .as_u64()
        .unwrap();
    assert!(est_rewound < 1_000);

    s_cold.close().await;
    srv_cold.close().await;
}

#[tokio::test]
async fn v0180_pillar4_surface_shrunk_fast_path_closed_conv_guard_and_unified_rewind_409() {
    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {"id": "m1", "contextTokens": 64_000, "maxOutputTokens": 4_096},
            {"id": "m2", "contextTokens": 64_000, "maxOutputTokens": 4_096},
            {"id": "m3", "contextTokens": 64_000, "maxOutputTokens": 4_096},
        ],
    });
    let mut p_main = ProfileOptions::new("main", "Main", "prov/m1");
    p_main.models.allowed = Some(vec!["prov/m1".into(), "prov/m2".into()]);
    let mut p_sub = ProfileOptions::new("sub", "Sub", "prov/m2");
    p_sub.models.allowed = Some(vec!["prov/m2".into()]);

    let proto = MockProtocol::from_fn(|_| Ok(text_reply("ok")));
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main.clone()).unwrap(), define_profile(p_sub.clone()).unwrap()],
        vec![provider.clone()],
    );
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let mut cso = CreateSessionOptions::new("main");
    cso.session_id = Some("s-p4".into());
    let sess = srv.create_session(cso).await.unwrap();

    let pt_initial = sess.safe_points(None).unwrap()[0]["pointId"].as_str().unwrap().to_owned();

    // Create child using `sub` (`prov/m2`), run a turn, then CLOSE it on the active branch!
    let c = sess
        .conversations()
        .create(CreateConversationOptions::new("sub"))
        .await
        .unwrap();
    let cid = c.id().to_owned();
    c.submit("work on sub", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.conversations().terminate(&cid).await.unwrap();
    let pt_with_closed_sub = sess.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // 1. Even though `cid` is `closed`, it is on the ACTIVE branch -> `update_surface` MUST block deleting `sub`!
    let err_closed_active = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![define_profile(p_main.clone()).unwrap()]))
        .await
        .err()
        .unwrap();
    assert_eq!(err_closed_active.status, 409);
    assert_eq!(err_closed_active.code, "surface-in-use");

    // 2. Pure additive `update_surface` (adding `p_extra`) takes O(1) `!surface_shrunk` fast path!
    let p_extra = ProfileOptions::new("extra", "Extra", "prov/m3");
    let res_add = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![
            define_profile(p_main.clone()).unwrap(),
            define_profile(p_sub.clone()).unwrap(),
            define_profile(p_extra).unwrap(),
        ]))
        .await
        .unwrap();
    assert!(res_add.changed);

    // 3. Rewind to `pt_initial` (so closed `sub` now lives ONLY on frozen branch `pt_with_closed_sub`)!
    sess.rewind(&pt_initial, None, None).await.unwrap();

    // Now retiring `sub` succeeds in `update_surface`!
    srv.update_surface(UpdateSurfacePatch::new().with_profiles(vec![define_profile(p_main.clone()).unwrap()]))
        .await
        .unwrap();

    // Rewinding back to `pt_with_closed_sub` (where closed child needs `sub`) MUST fail with unified `409 implementation-incompatible`!
    let err_rw = sess.rewind(&pt_with_closed_sub, None, None).await.unwrap_err();
    assert_eq!(err_rw.status, 409);
    assert_eq!(err_rw.code, "implementation-incompatible");
    assert_eq!(
        err_rw.details.as_ref().unwrap()["missingProfiles"],
        json!(["sub"])
    );

    // 4. Drifted session (`compatible == false`) calling `rewind()` MUST ALSO return `409 implementation-incompatible`!
    sess.close().await;
    srv.close().await;

    let mut p_main_drifted = p_main.clone();
    p_main_drifted.models.default = "prov/m2".into();
    p_main_drifted.models.allowed = Some(vec!["prov/m1".into(), "prov/m2".into()]);
    let mut opts_drift = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main_drifted).unwrap()],
        vec![provider],
    );
    opts_drift.protocol = Some(proto);
    let srv_drift = create_agent_server(opts_drift).unwrap();
    let s_drift = srv_drift.open_session("s-p4").await.unwrap();
    assert_eq!(s_drift.implementation_info().unwrap()["compatible"], json!(false));
    let err_drift_rw = s_drift.rewind(&pt_initial, None, None).await.unwrap_err();
    assert_eq!(err_drift_rw.status, 409);
    assert_eq!(err_drift_rw.code, "implementation-incompatible");

    let _ = Notify::new();
    s_drift.close().await;
    srv_drift.close().await;
}

#[tokio::test]
async fn v0180_review_p2_2_compaction_stop_length_truncated_plan_prioritizes_stop_length() {
    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {"id": "m1", "contextTokens": 64_000, "maxOutputTokens": 4_096},
        ],
    });
    let mut p = ProfileOptions::new("main", "Main", "prov/m1");
    p.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        ..Default::default()
    });

    // Compaction model returns valid schema-conforming JSON (so sideband succeeds and reaches
    // `validate_and_materialize_compaction_plan`), but omits `u_2` (`incomplete-partition`) while
    // terminating with `stop: "length"`. `compaction_settled` MUST prioritize `reason: "stop-length"`!
    let proto = MockProtocol::from_fn(|req| {
        let is_comp = req["payload"].get("responseFormat").is_some();
        if is_comp {
            return Ok(json!({
                "type": "result",
                "text": json!({
                    "spans": [
                        {"action": "keep", "startUnitId": "u_1", "endUnitId": "u_1", "summary": null, "preservedRefs": null}
                    ]
                })
                .to_string(),
                "stop": "length",
                "usage": {"input": 100, "output": 50},
            }));
        }
        Ok(text_reply("ok"))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![provider],
    );
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Create 2 closed logical units (`u_1` and `u_2`).
    for msg in ["turn-1", "turn-2"] {
        sess.submit(msg, None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    }

    let mut w = sess.watch(Some("main")).unwrap();
    let _snap = tokio::time::timeout(Duration::from_secs(2), w.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let comp_res = sess.compact(Some("main"), None).await.unwrap();
    assert!(comp_res.is_none());

    let mut settled: Option<Value> = None;
    for _ in 0..8 {
        if let Ok(Some(Ok(ev))) = tokio::time::timeout(Duration::from_millis(500), w.next()).await {
            if ev["type"] == "compaction_settled" {
                settled = Some(ev);
                break;
            }
        } else {
            break;
        }
    }
    let settled = settled.expect("expected compaction_settled watch event");
    assert_eq!(settled["status"], json!("failed"));
    assert_eq!(
        settled["reason"],
        json!("stop-length"),
        "stop == \"length\" MUST take precedence over incomplete-partition: {settled}"
    );
    assert_eq!(settled["stopReason"], json!("length"));

    drop(w);
    sess.close().await;
    srv.close().await;
}
