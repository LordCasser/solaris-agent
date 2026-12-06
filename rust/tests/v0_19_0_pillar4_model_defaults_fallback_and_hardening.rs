//! Comprehensive integration & adversarial test suite for Solaris Agent Rust SDK `v0.19.0`
//! Pillar 4:
//! - Item 0: Single-field confirmed `input` contribution to `confirmed_session_tokens_lower_bound`
//! - Item 8: `server.model_defaults()` live snapshot & open `AgentServerOptions.binding_fallback`
//!   (3-tier `fallbackEffort`, `Fallback` / `Strict` / `Custom`, `pending_spawn` 409,
//!   closed conversation immutability, `rewind` `reintroduces_entity` guard, all read/aux & write sites)
//! - Compact cancel tombstones, `<= 512 KiB` recoverable chunked close, `recover()` cleanup on
//!   already-`"closed"` conversations, `reparent` full-subtree closing barrier, `ephemeral` root guard
//! - OpenAI `strict: true` `COMPACTION_PLAN_SCHEMA`, prefix budget fitting `[u_1..u_k]` +
//!   `compaction-input-too-large`, strict O(1) monotonic confirmed input calibration (including
//!   in-flight pre-compaction late arrival immunity), omitted `Profile.context.compaction`
//!   disabling all auto-compaction
//! - Tightened `is_context_overflow` exclusion precedence & guarded size phrases, `recall_context`
//!   preflight window budget check, and `sideband` `on_complete` failure isolation.

mod common;

use std::fs;
use std::io::Write;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, BindingFallbackContext, BindingFallbackDecision, BindingFallbackPhase,
    BindingFallbackPolicy, BindingFallbackReason, CompactionOptions, ContextOptions,
    ConversationConfigurePatch, CreateConversationOptions, CreateSessionOptions, DelegationOptions,
    DirectiveBehavior, DirectiveOptions, EffortOverride, Error, HumanInteractionOptions,
    MaxOutputTokensOverride, ModelStream, PostToInboxOptions, ProfileLimits, ProfileModelsOptions,
    ProfileOptions, Protocol, RetentionPolicy, SidebandOptions, SpawnResolution, ToolOptions,
    UpdateSurfacePatch, UsageQuery, create_agent_server, define_profile, define_tool,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Notify;

use common::{MockProtocol, text_reply, tool_reply};

fn rich_provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "secret-cred-ref"},
        "models": [
            {
                "id": "default",
                "contextTokens": 64_000,
                "maxOutputTokens": 4_096,
                "reasoningEfforts": ["medium"],
                "inputModalities": ["text", "image"]
            },
            {
                "id": "multi",
                "contextTokens": 64_000,
                "maxOutputTokens": 16_000,
                "reasoningEfforts": ["low", "medium", "high", "xhigh"]
            },
            {
                "id": "single",
                "contextTokens": 64_000,
                "maxOutputTokens": 8_192,
                "reasoningEfforts": ["low", "xhigh"]
            },
            {
                "id": "two",
                "contextTokens": 64_000,
                "maxOutputTokens": 8_192,
                "reasoningEfforts": ["low", "medium", "xhigh"]
            },
            {
                "id": "retired",
                "contextTokens": 64_000,
                "maxOutputTokens": 16_000,
                "reasoningEfforts": ["medium", "xhigh"]
            }
        ]
    })
}

/// Minimal local HTTP mock server returning custom HTTP status + body/SSE.
struct HttpMockServer {
    base_url: String,
    captured: Arc<Mutex<Vec<Value>>>,
    shutdown: tokio::sync::oneshot::Sender<()>,
}

impl HttpMockServer {
    async fn start(handler: impl Fn(usize, &Value) -> String + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let captured: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let cap_c = Arc::clone(&captured);
        let counter = Arc::new(AtomicUsize::new(0));
        let cnt_c = Arc::clone(&counter);
        let handler = Arc::new(handler);
        let (tx, mut rx) = tokio::sync::oneshot::channel::<()>();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut rx => break,
                    accept = listener.accept() => {
                        let Ok((mut sock, _)) = accept else { break };
                        let cap = Arc::clone(&cap_c);
                        let cnt = Arc::clone(&cnt_c);
                        let h = Arc::clone(&handler);
                        tokio::spawn(async move {
                            let mut buf = Vec::new();
                            let mut tmp = [0u8; 4096];
                            let mut header_end = None;
                            let mut content_len = 0usize;
                            while let Ok(n) = sock.read(&mut tmp).await {
                                if n == 0 { break; }
                                buf.extend_from_slice(&tmp[..n]);
                                if header_end.is_none()
                                    && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                                {
                                    header_end = Some(pos + 4);
                                    let hdr = String::from_utf8_lossy(&buf[..pos]);
                                    for line in hdr.lines() {
                                        if let Some((k, v)) = line.split_once(':')
                                            && k.trim().eq_ignore_ascii_case("content-length")
                                        {
                                            content_len = v.trim().parse().unwrap_or(0);
                                        }
                                    }
                                }
                                if let Some(he) = header_end && buf.len() >= he + content_len {
                                    break;
                                }
                            }
                            let body: Value = header_end
                                .and_then(|he| serde_json::from_slice(&buf[he..]).ok())
                                .unwrap_or(Value::Null);
                            let idx = cnt.fetch_add(1, Ordering::SeqCst);
                            cap.lock().unwrap().push(body.clone());
                            let resp = h(idx, &body);
                            let _ = sock.write_all(resp.as_bytes()).await;
                            let _ = sock.shutdown().await;
                        });
                    }
                }
            }
        });
        Self {
            base_url: format!("http://127.0.0.1:{}/v1", addr.port()),
            captured,
            shutdown: tx,
        }
    }

    fn close(self) {
        let _ = self.shutdown.send(());
    }
}

fn chat_sse_ok(text: &str) -> String {
    let chunk = json!({
        "id": "c1",
        "choices": [{
            "index": 0,
            "delta": {"role": "assistant", "content": text},
            "finish_reason": "stop"
        }],
        "usage": {"prompt_tokens": 50, "completion_tokens": 10}
    });
    let body = format!("data: {chunk}\n\ndata: [DONE]\n\n");
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    )
}

fn http_err_json(status: u16, reason: &str, err_body: Value) -> String {
    let body = err_body.to_string();
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    )
}

fn http_err_plain(status: u16, reason: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    )
}

// ============================================================================
// 1. Item 0: Single-field confirmed `input` contribution to lower bound & quota gate
// ============================================================================

#[tokio::test]
async fn p4_item0_single_field_confirmed_input_lower_bound_and_quota_gate() {
    let dir = tempfile::tempdir().unwrap();
    let call_idx = Arc::new(AtomicUsize::new(0));
    let ci = Arc::clone(&call_idx);

    struct PartialConfirmedProto(Arc<AtomicUsize>);
    #[async_trait]
    impl Protocol for PartialConfirmedProto {
        async fn stream(&self, _req: Value) -> Result<ModelStream, Error> {
            let n = self.0.fetch_add(1, Ordering::SeqCst);
            match n {
                // Attempt 1 (Turn 1): emits ONLY unconfirmed usage (finalFields: []) then succeeds ->
                // MUST NOT trigger quota_paused even though unconfirmed input=999 > limit=500!
                0 => {
                    let ev = json!({
                        "type": "result",
                        "text": "unconfirmed-ok",
                        "blocks": [{"type": "text", "text": "unconfirmed-ok"}],
                        "stop": "stop",
                        "usage": {"input": 999, "output": 100},
                        "finalFields": [],
                    });
                    Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
                }
                // Attempt 2 (Turn 2): confirms ONLY `input: 600` (`finalFields: ["input"]`, NO `output`),
                // then fails mid-stream with non-retryable model-error!
                1 => {
                    let u_ev = json!({
                        "type": "usage",
                        "usage": {"input": 600},
                        "finalFields": ["input"],
                    });
                    let stream = futures_util::stream::iter(vec![
                        Ok(u_ev),
                        Err(Error::model("model-error", false)),
                    ]);
                    Ok(Box::pin(stream))
                }
                // Attempt 3 (after raising limit): normal completion
                _ => {
                    let ev = json!({
                        "type": "result",
                        "text": "after-limit-bump",
                        "blocks": [{"type": "text", "text": "after-limit-bump"}],
                        "stop": "stop",
                        "usage": {"input": 10, "output": 5},
                        "finalFields": ["input", "output"],
                    });
                    Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
                }
            }
        }
    }

    let mut p = ProfileOptions::new("main", "Quota lower bound", "prov/default");
    p.limits = ProfileLimits {
        max_session_tokens: Some(500),
        ..Default::default()
    };
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![rich_provider()],
    );
    opts.protocol = Some(Arc::new(PartialConfirmedProto(ci)));
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let pt0 = sess.safe_points(None).unwrap()[0]["pointId"]
        .as_str()
        .unwrap()
        .to_owned();

    // Turn 1: unconfirmed usage (999) MUST NOT pause or block Turn 2.
    sess.submit("turn-1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let conv1 = sess.conversations().foreground().unwrap().record().unwrap();
    assert_eq!(conv1["lifecycle"], json!("idle"));

    // Turn 2: fails after confirming ONLY `input: 600` (`finalFields: ["input"]`, `output` absent).
    sess.submit("turn-2", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Turn 3: pre-send quota check sees confirmed lower bound = 600 >= 500 -> pauses as `quota_paused`!
    sess.submit("turn-3", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let conv3 = sess.conversations().foreground().unwrap().record().unwrap();
    assert_eq!(conv3["lifecycle"], json!("paused"));
    assert_eq!(conv3["pauseReason"], json!("quota_paused"));

    // Both `resume()` and waking `directive()` MUST return `429 session-token-quota-reached { limit: 500, actual: 600 }`!
    let err_resume = sess.resume(None).await.unwrap_err();
    assert_eq!(err_resume.code, "session-token-quota-reached");
    assert_eq!(err_resume.status, 429);
    assert_eq!(
        err_resume.details,
        Some(json!({"limit": 500, "actual": 600}))
    );

    let err_dir = sess
        .directive(
            "followUp",
            vec![DirectiveBehavior::Message("wake".into()).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(err_dir.code, "session-token-quota-reached");
    assert_eq!(err_dir.status, 429);
    assert_eq!(
        err_dir.details,
        Some(json!({"limit": 500, "actual": 600}))
    );

    // Even after cancelling paused turn and rewinding to `pt0`, the dead branch's failed attempt
    // STILL contributes its confirmed `input: 600` to session-wide lower bound!
    sess.conversations()
        .foreground()
        .unwrap()
        .cancel(false, None)
        .await
        .unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess.rewind(&pt0, None, None).await.unwrap();
    sess.submit("after-rewind", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let conv_rw = sess.conversations().foreground().unwrap().record().unwrap();
    assert_eq!(conv_rw["lifecycle"], json!("paused"));
    assert_eq!(conv_rw["pauseReason"], json!("quota_paused"));

    // Raising `maxSessionTokens` unblocks `resume()` cleanly!
    sess.update_limits(json!({"maxSessionTokens": 2_000}))
        .await
        .unwrap();
    sess.resume(None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let conv_done = sess.conversations().foreground().unwrap().record().unwrap();
    assert_eq!(conv_done["lifecycle"], json!("idle"));

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// 2. Item 8A: `server.model_defaults()` & default `BindingFallbackPolicy::Fallback`
// ============================================================================

#[tokio::test]
async fn p4_item8_model_defaults_snapshot_and_three_tier_fallback_matrix() {
    let dir = tempfile::tempdir().unwrap();

    // 3 profiles covering all 3 tiers of `fallbackEffort`:
    // - `p_cfg`: `default = prov/default`, `default_effort = Some("medium")` -> Tier 1: `"medium"`
    // - `p_single`: `default = prov/default` (`reasoningEfforts: ["medium"]`), `default_effort = None` -> Tier 2: `"medium"`
    // - `p_multi_none`: `default = prov/two` (`reasoningEfforts: ["low", "medium", "xhigh"]`), `default_effort = None` -> Tier 3: `None`
    let mut p_cfg = ProfileOptions::new("p_cfg", "Configured default", "prov/default");
    p_cfg.models = ProfileModelsOptions {
        default: "prov/default".into(),
        allowed: Some(vec![
            "prov/default".into(),
            "prov/multi".into(),
            "prov/single".into(),
            "prov/two".into(),
            "prov/retired".into(),
        ]),
        default_effort: Some("medium".into()),
        max_output_tokens: None,
    };
    p_cfg.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["p_single".into(), "p_multi_none".into()],
        max_open_children: 8,
        ..Default::default()
    });
    p_cfg.tools = vec!["ping".into()];
    p_cfg.context = Some(ContextOptions {
        compaction: Some(CompactionOptions::default()),
        ..Default::default()
    });

    let mut p_single = ProfileOptions::new("p_single", "Single tier", "prov/default");
    p_single.models = ProfileModelsOptions {
        default: "prov/default".into(),
        allowed: Some(vec!["prov/default".into(), "prov/single".into()]),
        default_effort: None,
        max_output_tokens: None,
    };

    let mut p_multi_none = ProfileOptions::new("p_multi_none", "Multi tier none", "prov/two");
    p_multi_none.models = ProfileModelsOptions {
        default: "prov/two".into(),
        allowed: Some(vec!["prov/two".into()]),
        default_effort: None,
        max_output_tokens: None,
    };

    let seen_wire_reqs: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen_wire_reqs);
    let ping_tool = define_tool(ToolOptions::new(
        "ping",
        "Ping tool",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"pong": true})) })),
    ))
    .unwrap();

    let proto = MockProtocol::from_fn(move |req| {
        let payload = req["payload"].clone();
        seen_cb.lock().unwrap().push(payload.clone());
        if payload.get("responseFormat").is_some() {
            return Ok(text_reply(
                &json!({
                    "spans": [{
                        "action": "compact",
                        "startUnitId": "u_1",
                        "endUnitId": "u_2",
                        "summary": "Brief",
                        "preservedRefs": null
                    }]
                })
                .to_string(),
            ));
        }
        let last_u = payload["messages"]
            .as_array()
            .and_then(|a| a.iter().rev().find(|m| m["role"] == "user"))
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_u == "call-ping"
            && !payload["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|m| m["role"] == "tool")
        {
            return Ok(tool_reply(vec![json!({
                "id": "tc1",
                "name": "ping",
                "arguments": "{}"
            })]));
        }
        Ok(text_reply(&format!("reply-{}", "pad ".repeat(20))))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_cfg.clone()).unwrap(),
            define_profile(p_single.clone()).unwrap(),
            define_profile(p_multi_none.clone()).unwrap(),
        ],
        vec![rich_provider()],
    );
    opts.registered_tools = vec![ping_tool];
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    // Default binding_fallback MUST be `BindingFallbackPolicy::Fallback`!
    let srv = create_agent_server(opts).unwrap();

    // 1. Inspect `server.model_defaults()` snapshot (O(1), zero credentials, 3-tier fallbackEffort).
    let snap = srv.model_defaults();
    let snap_json = snap.to_json();
    assert!(!snap_json.to_string().contains("secret-cred-ref"));
    assert_eq!(snap.generation, srv.generation());
    assert_eq!(snap.default_profile_id, "p_cfg");
    assert_eq!(snap.profiles["p_cfg"].default_model, "prov/default");
    assert_eq!(
        snap.profiles["p_cfg"].default_effort.as_deref(),
        Some("medium")
    );
    assert_eq!(
        snap.profiles["p_cfg"].fallback_effort.as_deref(),
        Some("medium"),
        "Tier 1: configured defaultEffort"
    );
    assert_eq!(snap.profiles["p_single"].default_effort, None);
    assert_eq!(
        snap.profiles["p_single"].fallback_effort.as_deref(),
        Some("medium"),
        "Tier 2: single supported reasoningEffort auto-picked for built-in fallback"
    );
    assert_eq!(snap.profiles["p_multi_none"].default_effort, None);
    assert_eq!(
        snap.profiles["p_multi_none"].fallback_effort, None,
        "Tier 3: multi-tier without defaultEffort -> None"
    );
    assert_eq!(
        snap_json["profiles"]["p_single"]["fallbackEffort"],
        json!("medium")
    );
    assert!(snap_json["profiles"]["p_single"].get("effectiveDefaultEffort").is_none());
    assert_eq!(snap.models["prov/default"].provider_id, "prov");
    assert_eq!(snap.models["prov/default"].protocol, "chat-completions");
    assert_eq!(snap.models["prov/default"].max_output_tokens, 4_096);
    assert_eq!(
        snap.models["prov/default"].input_modalities,
        vec!["text".to_owned(), "image".to_owned()]
    );

    // Create session with 3 conversations bound to:
    // - `main` (`p_cfg`): `prov/retired`, `effort: "xhigh"`, `maxOutputTokens: 12_000`
    // - `c_single` (`p_single`): `prov/single`, `effort: "xhigh"`
    // - `c_two` (`p_multi_none`): `prov/two`, `effort: "xhigh"`
    let mut cso = CreateSessionOptions::new("p_cfg");
    cso.session_id = Some("s-fallback".into());
    cso.model = Some("prov/retired".into());
    cso.effort = EffortOverride::Set("xhigh".into());
    cso.max_output_tokens = MaxOutputTokensOverride::Set(12_000);
    let sess = srv.create_session(cso).await.unwrap();

    let mut cs1 = CreateConversationOptions::new("p_single");
    cs1.conversation_id = Some("c_single".into());
    cs1.model = Some("prov/single".into());
    cs1.effort = EffortOverride::Set("xhigh".into());
    let h_single = sess.conversations().create(cs1).await.unwrap();

    let mut cs2 = CreateConversationOptions::new("p_multi_none");
    cs2.conversation_id = Some("c_two".into());
    cs2.model = Some("prov/two".into());
    cs2.effort = EffortOverride::Set("xhigh".into());
    let h_two = sess.conversations().create(cs2).await.unwrap();

    // Seed Turn 1 on `main` (with a tool step) so later model fallback triggers `route_handoff`!
    sess.submit("call-ping", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Hot-update surface:
    // - Remove `prov/retired` completely (triggers `model-unavailable` on `main`)
    // - Narrow `prov/single` reasoningEfforts to `["low"]` (Tier 2 fallback -> `"low"`)
    // - Narrow `prov/two` reasoningEfforts to `["low", "medium"]` (Tier 3 fallback -> `None`)
    let mut prov_v2 = rich_provider();
    prov_v2["models"] = json!([
        {
            "id": "default",
            "contextTokens": 64_000,
            "maxOutputTokens": 4_096,
            "reasoningEfforts": ["medium"],
            "inputModalities": ["text", "image"]
        },
        {
            "id": "multi",
            "contextTokens": 64_000,
            "maxOutputTokens": 16_000,
            "reasoningEfforts": ["low", "medium", "high"]
        },
        {
            "id": "single",
            "contextTokens": 64_000,
            "maxOutputTokens": 8_192,
            "reasoningEfforts": ["low"]
        },
        {
            "id": "two",
            "contextTokens": 64_000,
            "maxOutputTokens": 8_192,
            "reasoningEfforts": ["low", "medium"]
        }
    ]);
    let mut p_cfg_v2 = p_cfg.clone();
    p_cfg_v2.models.allowed = Some(vec![
        "prov/default".into(),
        "prov/multi".into(),
        "prov/single".into(),
        "prov/two".into(),
    ]);
    let upd = srv
        .update_surface(
            UpdateSurfacePatch::new()
                .with_providers(vec![prov_v2.clone()])
                .with_profiles(vec![
                    define_profile(p_cfg_v2.clone()).unwrap(),
                    define_profile(p_single.clone()).unwrap(),
                    define_profile(p_multi_none.clone()).unwrap(),
                ]),
        )
        .await
        .unwrap();
    assert!(upd.changed);
    assert_eq!(srv.model_defaults().generation, upd.generation);
    assert!(!srv.model_defaults().models.contains_key("prov/retired"));

    // Session MUST remain compatible and survive read/aux consumers in-memory with zero disk writes!
    assert_eq!(
        sess.implementation_info().unwrap()["compatible"],
        json!(true)
    );
    let cb = sess.context_budget(Some("main")).unwrap();
    assert_eq!(cb["model"], json!("prov/default"));
    assert_eq!(
        cb["reservedOutputTokens"],
        json!(4_096),
        "inherited maxOutputTokens clamped to 4096"
    );
    let ctx_view = sess.context(Some("main")).unwrap();
    assert_eq!(ctx_view["budget"]["reservedOutputTokens"], json!(4_096));

    seen_wire_reqs.lock().unwrap().clear();
    let probe_res = sess
        .conversations()
        .foreground()
        .unwrap()
        .probe("ping-probe", None, None, None)
        .await
        .unwrap();
    assert!(probe_res.is_some());
    let sb_res = sess
        .conversations()
        .foreground()
        .unwrap()
        .sideband(SidebandOptions::new("ping-sideband"))
        .await
        .unwrap();
    assert!(sb_res.is_some());
    {
        let reqs = seen_wire_reqs.lock().unwrap();
        assert_eq!(reqs.len(), 2);
        for r in reqs.iter() {
            assert_eq!(r["model"], json!("default"));
            assert_eq!(r["maxOutputTokens"], json!(4_096));
            assert_eq!(r["reasoningEffort"], json!("medium"));
        }
    }

    // Explicit bad model/effort MUST still strictly fail 400 (never falls back)!
    let bad_dir = sess
        .directive(
            "followUp",
            vec![DirectiveBehavior::Model("prov/retired".into()).to_json()],
            DirectiveOptions::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(bad_dir.status, 400);

    // Subscribe to watch BEFORE triggering write boundaries so we verify `conversation_binding.fallbackReason`!
    let mut watch = sess.watch(None).unwrap();
    let _snap_ev = watch.next().await.unwrap().unwrap();

    // Trigger write boundary on all 3 conversations:
    // 1. `main`: `prov/retired (xhigh, 12000)` -> `prov/default (medium, 4096)`, `fallbackReason: "model-unavailable"`
    seen_wire_reqs.lock().unwrap().clear();
    sess.submit("after-retire", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let main_rec = sess.conversation("main").unwrap().record().unwrap();
    assert_eq!(main_rec["activeBinding"]["model"], json!("prov/default"));
    assert_eq!(main_rec["activeBinding"]["effort"], json!("medium"));
    assert_eq!(main_rec["activeBinding"]["maxOutputTokens"], json!(4_096));

    // 2. `c_single`: Tier 2 single-effort fallback `xhigh` -> `"low"`, `fallbackReason: "effort-unsupported"`
    h_single.submit("single-turn", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let single_rec = h_single.record().unwrap();
    assert_eq!(single_rec["activeBinding"]["model"], json!("prov/single"));
    assert_eq!(single_rec["activeBinding"]["effort"], json!("low"));

    // 3. `c_two`: Tier 3 multi-effort fallback `xhigh` -> `None` (omitted on wire!), `fallbackReason: "effort-unsupported"`
    seen_wire_reqs.lock().unwrap().clear();
    h_two.submit("two-turn", None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let two_rec = h_two.record().unwrap();
    assert_eq!(two_rec["activeBinding"]["model"], json!("prov/two"));
    assert!(
        two_rec["activeBinding"]
            .get("effort")
            .is_none_or(Value::is_null),
        "Tier 3 fallback must clear effort to None"
    );
    let two_wire = seen_wire_reqs.lock().unwrap().last().unwrap().clone();
    assert!(
        two_wire
            .get("reasoningEffort")
            .is_none_or(Value::is_null),
        "Tier 3 fallback must omit reasoningEffort on wire: {two_wire}"
    );

    // Collect watch events and verify `fallbackReason` on `conversation_binding` events.
    let mut binding_events = Vec::new();
    while let Ok(Some(Ok(ev))) = tokio::time::timeout(Duration::from_millis(80), watch.next()).await
    {
        if ev["type"] == "conversation_binding" {
            binding_events.push(ev);
        }
    }
    assert!(
        binding_events.iter().any(|e| {
            e["conversationId"] == "main" && e["fallbackReason"] == "model-unavailable"
        }),
        "expected model-unavailable fallbackReason on main, got: {binding_events:?}"
    );
    assert!(
        binding_events.iter().any(|e| {
            e["conversationId"] == "c_single" && e["fallbackReason"] == "effort-unsupported"
        }),
        "expected effort-unsupported fallbackReason on c_single, got: {binding_events:?}"
    );
    assert!(
        binding_events.iter().any(|e| {
            e["conversationId"] == "c_two" && e["fallbackReason"] == "effort-unsupported"
        }),
        "expected effort-unsupported fallbackReason on c_two, got: {binding_events:?}"
    );

    // Close & cold-reopen on updated surface -> 100% idempotent (`compatible == true`)!
    sess.close().await;
    srv.close().await;

    let ping_tool2 = define_tool(ToolOptions::new(
        "ping",
        "Ping tool",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"pong": true})) })),
    ))
    .unwrap();
    let mut opts2 = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_cfg_v2).unwrap(),
            define_profile(p_single).unwrap(),
            define_profile(p_multi_none).unwrap(),
        ],
        vec![prov_v2],
    );
    opts2.registered_tools = vec![ping_tool2];
    opts2.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(opts2).unwrap();
    let sess2 = srv2.open_session("s-fallback").await.unwrap();
    assert_eq!(
        sess2.implementation_info().unwrap()["compatible"],
        json!(true)
    );
    sess2.close().await;
    srv2.close().await;
}

// ============================================================================
// 3. Item 8B: Strict, Custom callbacks, pending_spawn 409, closed immutability & rewind guard
// ============================================================================

#[tokio::test]
async fn p4_item8_strict_custom_pending_spawn_closed_immutability_and_rewind_guard() {
    let dir = tempfile::tempdir().unwrap();
    let mut p_main = ProfileOptions::new("main", "Main", "prov/default");
    p_main.models = ProfileModelsOptions {
        default: "prov/default".into(),
        allowed: Some(vec![
            "prov/default".into(),
            "prov/multi".into(),
            "prov/retired".into(),
        ]),
        default_effort: Some("medium".into()),
        max_output_tokens: None,
    };
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into(), "extra".into()],
        max_depth: 3,
        max_open_children: 8,
        ..Default::default()
    });
    let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/multi");
    p_worker.models = ProfileModelsOptions {
        default: "prov/multi".into(),
        allowed: Some(vec!["prov/multi".into(), "prov/retired".into()]),
        default_effort: None,
        max_output_tokens: None,
    };
    let mut p_extra = ProfileOptions::new("extra", "Extra", "prov/default");
    p_extra.models = ProfileModelsOptions {
        default: "prov/default".into(),
        allowed: Some(vec!["prov/default".into()]),
        default_effort: None,
        max_output_tokens: None,
    };

    let proto = MockProtocol::from_fn(|_| Ok(text_reply("ok")));

    // ---- Part A: Strict mode -> `409 effort-in-use` with exact details ----
    let mut strict_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main.clone()).unwrap(),
            define_profile(p_worker.clone()).unwrap(),
            define_profile(p_extra.clone()).unwrap(),
        ],
        vec![rich_provider()],
    )
    .with_binding_fallback(BindingFallbackPolicy::Strict);
    strict_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv_strict = create_agent_server(strict_opts).unwrap();

    let mut cso = CreateSessionOptions::new("main");
    cso.session_id = Some("s-strict".into());
    cso.model = Some("prov/multi".into());
    cso.effort = EffortOverride::Set("xhigh".into());
    let sess_strict = srv_strict.create_session(cso).await.unwrap();

    let mut prov_no_xhigh = rich_provider();
    prov_no_xhigh["models"] = json!([
        {"id": "default", "contextTokens": 64_000, "maxOutputTokens": 4_096, "reasoningEfforts": ["medium"]},
        {"id": "multi", "contextTokens": 64_000, "maxOutputTokens": 16_000, "reasoningEfforts": ["low", "medium", "high"]},
        {"id": "retired", "contextTokens": 64_000, "maxOutputTokens": 16_000, "reasoningEfforts": ["medium"]}
    ]);
    let err_eff = srv_strict
        .update_surface(UpdateSurfacePatch::new().with_providers(vec![prov_no_xhigh.clone()]))
        .await
        .err()
        .unwrap();
    assert_eq!(err_eff.code, "effort-in-use");
    assert_eq!(err_eff.status, 409);
    let det = err_eff.details.unwrap();
    assert_eq!(det["sessionId"], json!("s-strict"));
    assert_eq!(det["conversationId"], json!("main"));
    assert_eq!(det["profileId"], json!("main"));
    assert_eq!(det["model"], json!("prov/multi"));
    assert_eq!(det["effort"], json!("xhigh"));
    assert_eq!(det["supportedEfforts"], json!(["low", "medium", "high"]));

    // Close & open on Strict server without `xhigh` -> `compatible == false`, `rebind` -> 400!
    sess_strict.close().await;
    srv_strict.close().await;

    let mut strict_v2_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main.clone()).unwrap(),
            define_profile(p_worker.clone()).unwrap(),
            define_profile(p_extra.clone()).unwrap(),
        ],
        vec![prov_no_xhigh.clone()],
    )
    .with_binding_fallback(BindingFallbackPolicy::Strict);
    strict_v2_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv_strict2 = create_agent_server(strict_v2_opts).unwrap();
    let sess_strict2 = srv_strict2.open_session("s-strict").await.unwrap();
    assert_eq!(
        sess_strict2.implementation_info().unwrap()["compatible"],
        json!(false)
    );
    let err_rebind = sess_strict2.rebind(None, None).await.unwrap_err();
    assert_eq!(err_rebind.status, 400);
    assert_eq!(err_rebind.code, "effort-not-allowed");
    sess_strict2.close().await;
    srv_strict2.close().await;

    // ---- Part B: Custom callback (downgrade xhigh -> high, candidate `live_defaults`, reject, panic -> 400) ----
    let observed_candidate_efforts: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let oce = Arc::clone(&observed_candidate_efforts);
    let mut custom_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main.clone()).unwrap(),
            define_profile(p_worker.clone()).unwrap(),
            define_profile(p_extra.clone()).unwrap(),
        ],
        vec![rich_provider()],
    )
    .with_binding_fallback(BindingFallbackPolicy::custom(
        move |ctx: &BindingFallbackContext| {
            if let Some(m) = ctx.live_defaults.models.get("prov/multi") {
                oce.lock().unwrap().push(m.reasoning_efforts.clone());
            }
            if ctx.profile_id == "worker" {
                return BindingFallbackDecision::reject();
            }
            if ctx.reason == BindingFallbackReason::EffortUnsupported
                && ctx.current_binding["effort"].as_str() == Some("xhigh")
            {
                return BindingFallbackDecision::fallback()
                    .with_effort("high")
                    .with_max_output_tokens(6_000);
            }
            BindingFallbackDecision::fallback()
        },
    ));
    custom_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv_custom = create_agent_server(custom_opts).unwrap();
    let sess_custom = srv_custom.open_session("s-strict").await.unwrap();
    let upd_c = srv_custom
        .update_surface(UpdateSurfacePatch::new().with_providers(vec![prov_no_xhigh.clone()]))
        .await
        .unwrap();
    assert!(upd_c.changed);
    // Verify `ctx.live_defaults` reflected the CANDIDATE surface (no `"xhigh"`!) during `SurfaceUpdate`.
    assert!(observed_candidate_efforts
        .lock()
        .unwrap()
        .iter()
        .any(|effs| effs == &vec!["low".to_owned(), "medium".to_owned(), "high".to_owned()]));
    // Materialize via submit -> `main` gets custom downgrade `high` + `maxOutputTokens: 6000`!
    sess_custom.submit("custom-turn", None, None).await.unwrap();
    sess_custom
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    let cv_custom = sess_custom.conversation("main").unwrap().record().unwrap();
    assert_eq!(cv_custom["activeBinding"]["effort"], json!("high"));
    assert_eq!(cv_custom["activeBinding"]["maxOutputTokens"], json!(6_000));
    sess_custom.close().await;
    srv_custom.close().await;

    // Panic or invalid custom return -> `compatible == false` on read-only Open, `400 invalid-fallback-binding` on Rebind!
    let mut seed_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main.clone()).unwrap(),
            define_profile(p_worker.clone()).unwrap(),
            define_profile(p_extra.clone()).unwrap(),
        ],
        vec![rich_provider()],
    );
    seed_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv_seed = create_agent_server(seed_opts).unwrap();
    let mut cso_bad = CreateSessionOptions::new("main");
    cso_bad.session_id = Some("s-bad-cb".into());
    cso_bad.model = Some("prov/multi".into());
    cso_bad.effort = EffortOverride::Set("xhigh".into());
    let s_bad_seed = srv_seed.create_session(cso_bad).await.unwrap();
    s_bad_seed.close().await;
    srv_seed.close().await;

    let mut bad_cb_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main.clone()).unwrap(),
            define_profile(p_worker.clone()).unwrap(),
            define_profile(p_extra.clone()).unwrap(),
        ],
        vec![prov_no_xhigh.clone()],
    )
    .with_binding_fallback(BindingFallbackPolicy::custom(|ctx| {
        if ctx.phase == BindingFallbackPhase::Rebind {
            panic!("simulated callback crash");
        }
        BindingFallbackDecision::fallback().with_model("prov/nonexistent")
    }));
    bad_cb_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv_bad_cb = create_agent_server(bad_cb_opts).unwrap();
    let s_bad = srv_bad_cb.open_session("s-bad-cb").await.unwrap();
    assert_eq!(
        s_bad.implementation_info().unwrap()["compatible"],
        json!(false),
        "invalid fallback return on Open MUST degrade to compatible=false, preserving read-only inspection"
    );
    let err_rb_panic = s_bad.rebind(None, None).await.unwrap_err();
    assert_eq!(err_rb_panic.code, "invalid-fallback-binding");
    assert_eq!(err_rb_panic.status, 400);
    s_bad.close().await;
    srv_bad_cb.close().await;

    // ---- Part C: In-flight `pending_spawn` protection (`409 effort-in-use`) even under Fallback ----
    let spawn_entered = Arc::new(Notify::new());
    let spawn_release = Arc::new(Notify::new());
    let se = Arc::clone(&spawn_entered);
    let sr = Arc::clone(&spawn_release);
    let proto_ps = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_u = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_u == "spawn-worker" && !msgs.iter().any(|m| m["role"] == "tool") {
            return Ok(tool_reply(vec![json!({
                "id": "sp1",
                "name": "conversation_spawn",
                "arguments": r#"{"profileId":"worker","prompt":"do xhigh work","model":"prov/multi","effort":"xhigh"}"#
            })]));
        }
        Ok(text_reply("spawn-done"))
    });
    let mut pspawn_opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main.clone()).unwrap(),
            define_profile(p_worker.clone()).unwrap(),
            define_profile(p_extra.clone()).unwrap(),
        ],
        vec![rich_provider()],
    ); // Default `Fallback` policy!
    pspawn_opts.protocol = Some(Arc::clone(&proto_ps) as Arc<dyn Protocol>);
    let hold_first_spawn = Arc::new(AtomicUsize::new(0));
    let hfs = Arc::clone(&hold_first_spawn);
    pspawn_opts.resolve_spawn = Some(Arc::new(move |ctx| {
        let se = Arc::clone(&se);
        let sr = Arc::clone(&sr);
        let hfs = Arc::clone(&hfs);
        Box::pin(async move {
            if ctx.profile_id == "worker" && hfs.fetch_add(1, Ordering::SeqCst) == 0 {
                se.notify_one();
                sr.notified().await;
            }
            Ok(Some(SpawnResolution::new()))
        })
    }));
    let srv_ps = Arc::new(create_agent_server(pspawn_opts).unwrap());
    let sess_ps = srv_ps
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Trigger `conversation_spawn` tool call -> pauses inside `resolve_spawn` holding `pending_spawn_bindings`!
    sess_ps.submit("spawn-worker", None, None).await.unwrap();
    spawn_entered.notified().await;

    // Under default `Fallback` policy, shrinking `xhigh` while in-flight pending_spawn MUST STILL return `409 effort-in-use`!
    let err_ps_eff = srv_ps
        .update_surface(UpdateSurfacePatch::new().with_providers(vec![prov_no_xhigh.clone()]))
        .await
        .err()
        .unwrap();
    assert_eq!(err_ps_eff.code, "effort-in-use");
    assert_eq!(err_ps_eff.status, 409);

    spawn_release.notify_one();
    sess_ps
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    let children = sess_ps.conversations().children_of("main", false).unwrap();
    let w1_id = children[0]["conversationId"].as_str().unwrap().to_owned();
    assert_eq!(
        sess_ps.conversation(&w1_id).unwrap().record().unwrap()["activeBinding"]["effort"],
        json!("xhigh")
    );

    // ---- Part D: Closed conversation immutability & Rewind `reintroduces_entity` guard ----
    // Create child `c_closed` bound to `prov/retired`, close it, then create `c_extra` (`extra` profile)
    // to record safe point `pt_with_extra`, then rewind back before `c_extra` and retire `prov/retired`.
    let mut co_cl = CreateConversationOptions::new("worker");
    co_cl.conversation_id = Some("c_closed".into());
    co_cl.model = Some("prov/retired".into());
    let h_cl = sess_ps.conversations().create(co_cl).await.unwrap();
    h_cl.terminate().await.unwrap();
    assert_eq!(h_cl.record().unwrap()["lifecycle"], json!("closed"));
    assert_eq!(
        h_cl.record().unwrap()["activeBinding"]["model"],
        json!("prov/retired")
    );

    // Commit a turn on `main` to materialize a safe point containing `c_closed` (closed) BEFORE creating `c_extra`.
    sess_ps.submit("checkpoint-before-extra", None, None).await.unwrap();
    sess_ps
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    let pt_before_extra = sess_ps.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut co_ex = CreateConversationOptions::new("extra");
    co_ex.conversation_id = Some("c_extra".into());
    let h_ex = sess_ps.conversations().create(co_ex).await.unwrap();
    h_ex.submit("extra-turn", None).await.unwrap();
    sess_ps
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    let pt_with_extra = sess_ps.safe_points(None).unwrap().last().unwrap()["pointId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(pt_before_extra, pt_with_extra);
    // Rewind to `pt_before_extra` so active branch no longer includes `extra` profile!
    sess_ps.rewind(&pt_before_extra, None, None).await.unwrap();

    // Now retire `prov/retired` and narrow `xhigh` on `prov/multi`:
    let mut prov_no_ret = rich_provider();
    prov_no_ret["models"] = json!([
        {"id": "default", "contextTokens": 64_000, "maxOutputTokens": 4_096, "reasoningEfforts": ["medium"]},
        {"id": "multi", "contextTokens": 64_000, "maxOutputTokens": 16_000, "reasoningEfforts": ["low", "medium", "high"]}
    ]);
    let mut p_main_nr = p_main.clone();
    p_main_nr.models.allowed = Some(vec!["prov/default".into(), "prov/multi".into()]);
    let mut p_worker_nr = p_worker.clone();
    p_worker_nr.models.allowed = Some(vec!["prov/multi".into()]);
    srv_ps
        .update_surface(
            UpdateSurfacePatch::new()
                .with_providers(vec![prov_no_ret])
                .with_profiles(vec![
                    define_profile(p_main_nr).unwrap(),
                    define_profile(p_worker_nr).unwrap(),
                    define_profile(p_extra).unwrap(),
                ]),
        )
        .await
        .unwrap();

    // `rebind()` MUST NOT mutate closed `c_closed`'s `activeBinding`, while non-closed `w1` DOES materialize fallback!
    sess_ps.rebind(None, None).await.unwrap();
    assert_eq!(
        sess_ps
            .conversation("c_closed")
            .unwrap()
            .record()
            .unwrap()["activeBinding"]["model"],
        json!("prov/retired"),
        "closed conversation activeBinding MUST remain immutable across rebind"
    );
    assert!(
        sess_ps
            .conversation(&w1_id)
            .unwrap()
            .record()
            .unwrap()["activeBinding"]
            .get("effort")
            .is_none_or(Value::is_null),
        "non-closed w1 MUST materialize Tier-3 fallback (effort cleared)"
    );

    // Rewinding to `pt_with_extra` (which has `w1` needing effort fallback AND reintroduces uncovered `extra` profile)
    // MUST fail conservatively with `409 implementation-incompatible`!
    let err_rw_reintro = sess_ps
        .rewind(&pt_with_extra, None, None)
        .await
        .unwrap_err();
    assert_eq!(err_rw_reintro.code, "implementation-incompatible");
    assert_eq!(err_rw_reintro.status, 409);

    sess_ps.close().await;
    srv_ps.close().await;
}

// ============================================================================
// 4. Chunked <= 512 KiB Close, Compact Tombstones, Recover Closed Cleanup & Reparent Barrier
// ============================================================================

#[tokio::test]
async fn p4_chunked_bounded_close_compact_tombstones_recover_closed_and_reparent_barrier() {
    let dir = tempfile::tempdir().unwrap();

    let tool_entered = Arc::new(Notify::new());
    let tool_release = Arc::new(Notify::new());
    let te = Arc::clone(&tool_entered);
    let tr = Arc::clone(&tool_release);
    let slow_tool = define_tool(ToolOptions::new(
        "hold_tool",
        "Holds until released",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let te = Arc::clone(&te);
            let tr = Arc::clone(&tr);
            Box::pin(async move {
                te.notify_one();
                tr.notified().await;
                Ok(json!({"done": true}))
            })
        }),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Root", "prov/default");
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 4,
        max_open_children: 8,
        ..Default::default()
    });
    let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/default");
    p_worker.tools = vec!["hold_tool".into()];
    p_worker.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 4,
        max_open_children: 8,
        ..Default::default()
    });
    p_worker.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ..Default::default()
    });

    let proto = MockProtocol::from_fn(|req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_u = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_u == "run-hold" && !msgs.iter().any(|m| m["role"] == "tool") {
            return Ok(tool_reply(vec![json!({
                "id": "tc_hold",
                "name": "hold_tool",
                "arguments": "{}"
            })]));
        }
        Ok(text_reply("done"))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![
            define_profile(p_main.clone()).unwrap(),
            define_profile(p_worker.clone()).unwrap(),
        ],
        vec![rich_provider()],
    );
    opts.registered_tools = vec![slow_tool];
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(opts).unwrap();

    let mut cso = CreateSessionOptions::new("main");
    cso.session_id = Some("s-chunk".into());
    let sess = srv.create_session(cso).await.unwrap();

    // Spawn `parent_c` -> `leaf_c`.
    let mut co_p = CreateConversationOptions::new("worker");
    co_p.conversation_id = Some("parent_c".into());
    let _h_parent = sess.conversations().create(co_p).await.unwrap();

    let mut co_l = CreateConversationOptions::new("worker");
    co_l.conversation_id = Some("leaf_c".into());
    co_l.parent_id = Some("parent_c".into());
    let h_leaf = sess.conversations().create(co_l).await.unwrap();

    // Start active tool call on `leaf_c`.
    h_leaf.submit("run-hold", None).await.unwrap();
    tool_entered.notified().await;

    // Enqueue > 600 KiB of pending-directives and inbox items on `leaf_c` (14 x 48 KiB = ~672 KiB).
    let big_msg = "B".repeat(48 * 1024);
    for i in 0..8 {
        let mut dopts = DirectiveOptions::new();
        dopts.request_id = Some(format!("fu-req-{i}"));
        h_leaf
            .directive(
                "followUp",
                vec![DirectiveBehavior::Message(format!("fu-{i}-{big_msg}")).to_json()],
                dopts,
            )
            .await
            .unwrap();
    }
    for i in 0..6 {
        let mut pe = PostToInboxOptions::new("ext", format!("ev-{i}-{big_msg}"));
        pe.request_id = Some(format!("ev-req-{i}"));
        h_leaf.post_to_inbox(pe).await.unwrap();
    }

    let mut cancel_dopts = DirectiveOptions::new();
    cancel_dopts.reclaim_queued_inputs = Some(true);
    cancel_dopts.request_id = Some("cancel-op-1".into());
    let cancel_res = h_leaf
        .directive("cancel", vec![], cancel_dopts)
        .await
        .unwrap();
    assert!(cancel_res.is_object());
    assert_eq!(h_leaf.record().unwrap()["lifecycle"], json!("idle"));
    sess.rebind(None, None).await.unwrap();

    // Idempotent replay of `"cancel-op-1"` MUST return `replayed: true` (directive receipt preserved in final batch!).
    let mut replay_dopts = DirectiveOptions::new();
    replay_dopts.reclaim_queued_inputs = Some(true);
    replay_dopts.request_id = Some("cancel-op-1".into());
    let replay = h_leaf
        .directive("cancel", vec![], replay_dopts)
        .await
        .unwrap();
    assert_eq!(replay["replayed"], json!(true));

    // Also close `leaf_c` cleanly.
    h_leaf.terminate().await.unwrap();
    assert_eq!(h_leaf.record().unwrap()["lifecycle"], json!("closed"));

    // Inspect raw `journal.jsonl`:
    // 1. Verify compact cancel tombstones stripped `content`/`message`/`behaviors`/`data`!
    // 2. Verify `directive:cancel-op-1` landed in the FINAL cancel batch!
    let journal_path = dir
        .path()
        .join("sessions")
        .join("s-chunk")
        .join("journal.jsonl");
    let raw_lines: Vec<String> = fs::read_to_string(&journal_path)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    let mut saw_compact_pd = false;
    let mut saw_compact_inbox = false;
    let mut directive_receipt_line = None;
    for (idx, line) in raw_lines.iter().enumerate() {
        let parsed: Value = serde_json::from_str(line).unwrap();
        let changes = parsed["changes"].as_array().unwrap();
        for ch in changes {
            let id = ch["id"].as_str().unwrap_or("");
            let val = &ch["value"];
            if id.starts_with("conv:leaf_c:pending-directive:") && val["status"] == "cancelled" {
                saw_compact_pd = true;
                assert!(
                    val.get("behaviors").is_none(),
                    "compact pd tombstone must strip behaviors"
                );
                assert!(
                    val.get("message").is_none(),
                    "compact pd tombstone must strip message"
                );
                assert!(val["requestId"].as_str().is_some());
            }
            if id.starts_with("conv:leaf_c:inbox:") && val["status"] == "cancelled" {
                saw_compact_inbox = true;
                assert!(
                    val.get("content").is_none(),
                    "compact inbox tombstone must strip content"
                );
                assert!(
                    val.get("data").is_none(),
                    "compact inbox tombstone must strip data"
                );
                assert_eq!(val["source"], json!("ext"));
                assert!(val["messageId"].as_str().is_some());
            }
            if id == "directive:leaf_c:cancel-op-1" {
                directive_receipt_line = Some(idx);
            }
        }
    }
    assert!(saw_compact_pd, "expected compact pending-directive tombstones");
    assert!(saw_compact_inbox, "expected compact inbox tombstones");
    assert!(
        directive_receipt_line.is_some(),
        "directive receipt MUST commit in cancel batch"
    );

    // ---- True `> 512 KiB` multi-chunk close test (2_600 compact inbox tombstones > 512 KiB!) ----
    let mut co_big = CreateConversationOptions::new("worker");
    co_big.conversation_id = Some("chunk_c".into());
    let _h_big = sess.conversations().create(co_big).await.unwrap();
    sess.conversations().set_foreground("chunk_c").await.unwrap();
    sess.close().await;

    // Append queued inbox records for `chunk_c` in 2 valid < 512 KiB batches (2_600 queued items total
    // whose compact cancel tombstones exceed 512 KiB -> forces multi-batch `commit_bounded_settlement`!).
    let pre_chunk_lines: Vec<String> = fs::read_to_string(&journal_path)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    let mut next_seq = pre_chunk_lines.len() as u64 + 1;
    let _ = fs::remove_dir_all(dir.path().join("sessions").join("s-chunk").join("index"));
    {
        let mut f = fs::OpenOptions::new()
            .append(true)
            .open(&journal_path)
            .unwrap();
        for chunk_idx in 0..4 {
            let mut chs = Vec::new();
            for j in 0..650 {
                let n = chunk_idx * 650 + j;
                let mid = format!("inb-{n:05}");
                chs.push(json!({
                    "id": format!("conv:chunk_c:inbox:{mid}"),
                    "value": {
                        "messageId": mid,
                        "toConversationId": "chunk_c",
                        "fromConversationId": "main",
                        "requestId": format!("req-chunk-{n:05}-xxxxxxxxxxxxxxxxxxxxxxxxxxxx"),
                        "coalesceKey": format!("coal-{n:05}-yyyyyyyyyyyyyyyyyyyyyyyyyyyy"),
                        "status": "queued",
                        "wake": "never",
                        "content": "small-msg",
                        "createdAt": "2026-12-04T00:00:00.000Z"
                    }
                }));
            }
            writeln!(f, "{}", json!({"version": 1, "seq": next_seq, "changes": chs})).unwrap();
            next_seq += 1;
        }
    }
    let lines_before_close = (next_seq - 1) as usize;
    let sess_big = srv.open_session("s-chunk").await.unwrap();
    sess_big.conversations().terminate("chunk_c").await.unwrap();
    assert_eq!(
        sess_big.conversation("chunk_c").unwrap().record().unwrap()["lifecycle"],
        json!("closed")
    );
    assert_eq!(
        sess_big.view().unwrap()["foregroundConversationId"],
        json!("main")
    );
    // Capture `close_batches` BEFORE calling `rebind()` so we inspect ONLY the close batches!
    let lines_after_close: Vec<String> = fs::read_to_string(&journal_path)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    sess_big.rebind(None, None).await.unwrap();
    sess_big.close().await;

    let close_batches = &lines_after_close[lines_before_close..];
    assert!(
        close_batches.len() >= 2,
        "2600 tombstones (>512 KiB) MUST split into >= 2 bounded close batches, got {}",
        close_batches.len()
    );
    // Invariant 1: Batch 1 seals `conversation:chunk_c` (`lifecycle: "closed"`) + foreground reset to `"main"`.
    let batch1: Value = serde_json::from_str(&close_batches[0]).unwrap();
    let batch1_changes = batch1["changes"].as_array().unwrap();
    assert!(batch1_changes.iter().any(|c| c["id"] == "conversation:chunk_c" && c["value"]["lifecycle"] == "closed"));
    assert!(batch1_changes.iter().any(|c| c["id"] == "session:meta" && c["value"]["foregroundConversationId"] == "main"));
    // Invariant 3: `point:*` safePoint MUST NOT appear in earlier batches, ONLY in the final batch!
    for earlier in &close_batches[..close_batches.len() - 1] {
        assert!(earlier.len() <= 600 * 1024, "each chunk must stay bounded near 512 KiB");
        let v: Value = serde_json::from_str(earlier).unwrap();
        assert!(
            !v["changes"]
                .as_array()
                .unwrap()
                .iter()
                .any(|c| c["id"].as_str().is_some_and(|s| s.starts_with("point:"))),
            "safePoint MUST NOT commit in non-final close batch"
        );
    }
    let last_batch: Value = serde_json::from_str(close_batches.last().unwrap()).unwrap();
    assert!(
        last_batch["changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["id"].as_str().is_some_and(|s| s.starts_with("point:"))),
        "safePoint MUST commit in the FINAL close batch"
    );

    // ---- Simulate mid-close crash on an already-"closed" conversation with residual active work ----
    let last_seq = fs::read_to_string(&journal_path).unwrap().lines().count() as u64;
    let crash_batch = json!({
        "version": 1,
        "seq": last_seq + 1,
        "changes": [
            {
                "id": "conversation:parent_c",
                "value": {
                    "conversationId": "parent_c",
                    "profileKey": "worker",
                    "parentConversationId": "main",
                    "activeBranchId": "b_root",
                    "lifecycle": "closed",
                    "closedAt": "2026-12-04T00:00:00.000Z",
                    "messageCount": 0,
                    "retention": "persistent",
                    "stagedEvents": [{
                        "event": "route_handoff",
                        "content": "stale staged event on closed conv"
                    }],
                    "activeBinding": {
                        "model": "prov/default"
                    },
                    "createdAt": "2026-12-04T00:00:00.000Z",
                    "updatedAt": "2026-12-04T00:00:00.000Z"
                }
            },
            {
                "id": "conv:parent_c:pending-directive:pd-residual",
                "value": {
                    "requestId": "pd-residual",
                    "conversationId": "parent_c",
                    "control": "followUp",
                    "status": "queued",
                    "sequence": 999,
                    "behaviors": [{"kind": "message", "content": "huge residual payload"}],
                    "createdAt": "2026-12-04T00:00:00.000Z"
                }
            },
            {
                "id": "conv:parent_c:inbox:inb-residual",
                "value": {
                    "messageId": "inb-residual",
                    "toConversationId": "parent_c",
                    "status": "queued",
                    "wake": "always",
                    "content": "residual inbox body",
                    "createdAt": "2026-12-04T00:00:00.000Z"
                }
            },
            {
                "id": "interaction:hitl-residual",
                "value": {
                    "interactionId": "hitl-residual",
                    "conversationId": "parent_c",
                    "kind": "ask_user",
                    "status": "pending",
                    "question": "should be cancelled, not resumed",
                    "createdAt": "2026-12-04T00:00:00.000Z"
                }
            }
        ]
    });
    let _ = fs::remove_dir_all(dir.path().join("sessions").join("s-chunk").join("index"));
    let mut f = fs::OpenOptions::new()
        .append(true)
        .open(&journal_path)
        .unwrap();
    writeln!(f, "{crash_batch}").unwrap();
    drop(f);

    let sess_rec = srv.open_session("s-chunk").await.unwrap();
    assert_eq!(
        sess_rec.rebind(None, None).await.unwrap_err().code,
        "session-busy",
        "crashed residuals must make session non-quiescent before recover()"
    );
    let rec_res = sess_rec.recover().await.unwrap();
    assert!(
        rec_res["recoveredConversations"]
            .as_array()
            .unwrap()
            .contains(&json!("parent_c")),
        "recover() must report parent_c in recoveredConversations: {rec_res}"
    );
    assert!(
        rec_res["expiredInteractions"]
            .as_array()
            .unwrap()
            .contains(&json!("hitl-residual")),
        "recover() must cancel pending HITL on closed parent_c: {rec_res}"
    );
    assert!(
        rec_res["resumedInteractions"]
            .as_array()
            .unwrap()
            .is_empty(),
        "recover() must NOT resume HITL on closed parent_c: {rec_res}"
    );
    sess_rec
        .rebind(None, None)
        .await
        .expect("recover() MUST sweep all residual work on already-closed conversation until quiescent");
    let parent_after = sess_rec.conversation("parent_c").unwrap().record().unwrap();
    assert_eq!(parent_after["lifecycle"], json!("closed"));
    assert!(
        parent_after["stagedEvents"]
            .as_array()
            .is_some_and(Vec::is_empty),
        "recover() MUST clear stagedEvents on closed conversation"
    );
    assert!(
        sess_rec
            .interactions()
            .list_pending(Some("parent_c"))
            .unwrap()
            .is_empty(),
        "recover() MUST cancel pending HITL on already-closed conversation, NEVER resume it"
    );

    // Subtree with closed descendant rejects `409 invalid-reparent`; healthy open subtree reparents cleanly:
    let mut co_m1 = CreateConversationOptions::new("worker");
    co_m1.conversation_id = Some("mid1".into());
    co_m1.parent_id = Some("main".into());
    let _h_m1 = sess_rec.conversations().create(co_m1).await.unwrap();
    let mut co_m2 = CreateConversationOptions::new("worker");
    co_m2.conversation_id = Some("mid2".into());
    co_m2.parent_id = Some("main".into());
    let _h_m2 = sess_rec.conversations().create(co_m2).await.unwrap();
    let mut co_l2 = CreateConversationOptions::new("worker");
    co_l2.conversation_id = Some("leaf2".into());
    co_l2.parent_id = Some("mid1".into());
    let h_l2 = sess_rec.conversations().create(co_l2).await.unwrap();
    h_l2.terminate().await.unwrap();
    let closed_desc_err = sess_rec
        .conversations()
        .reparent("mid1", "mid2")
        .await
        .unwrap_err();
    assert_eq!(closed_desc_err.status, 409);
    assert_eq!(closed_desc_err.code, "invalid-reparent");
    assert_eq!(
        closed_desc_err.details,
        Some(json!({
            "conversationId": "mid1",
            "closedDescendantId": "leaf2",
            "reason": "subtree-contains-closed",
        }))
    );

    let mut co_m3 = CreateConversationOptions::new("worker");
    co_m3.conversation_id = Some("mid3".into());
    co_m3.parent_id = Some("main".into());
    let _h_m3 = sess_rec.conversations().create(co_m3).await.unwrap();
    let mut co_l3 = CreateConversationOptions::new("worker");
    co_l3.conversation_id = Some("leaf3".into());
    co_l3.parent_id = Some("mid3".into());
    let _h_l3 = sess_rec.conversations().create(co_l3).await.unwrap();
    sess_rec
        .conversations()
        .reparent("mid3", "mid2")
        .await
        .unwrap();
    assert_eq!(
        sess_rec
            .conversation("mid3")
            .unwrap()
            .record()
            .unwrap()["parentId"],
        json!("mid2")
    );

    sess_rec.close().await;
    srv.close().await;
}

// ============================================================================
// 5. Strict Compaction Schema, Prefix Fitting, O(1) Calibration & Disabled Auto-Compaction
// ============================================================================

#[tokio::test]
async fn p4_compaction_strict_schema_prefix_fitting_o1_calibration_and_no_auto_compaction() {
    let dir = tempfile::tempdir().unwrap();

    let prov = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {"id": "main_m", "contextTokens": 40_000, "maxOutputTokens": 4_096},
            {"id": "tiny_comp", "contextTokens": 2_600, "maxOutputTokens": 256}
        ]
    });

    let captured_comp_reqs: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let ccr = Arc::clone(&captured_comp_reqs);
    let turn_counter = Arc::new(AtomicUsize::new(0));
    let tc = Arc::clone(&turn_counter);

    struct PrefixAndCalibProto {
        comp_reqs: Arc<Mutex<Vec<Value>>>,
        turn_counter: Arc<AtomicUsize>,
    }
    #[async_trait]
    impl Protocol for PrefixAndCalibProto {
        async fn stream(&self, req: Value) -> Result<ModelStream, Error> {
            let payload = &req["payload"];
            if payload.get("responseFormat").is_some() {
                self.comp_reqs.lock().unwrap().push(payload.clone());
                let prompt = payload["messages"]
                    .as_array()
                    .and_then(|a| a.last())
                    .and_then(|m| m["content"].as_str())
                    .unwrap_or("");
                let mut unit_ids: Vec<String> = Vec::new();
                for line in prompt.lines() {
                    if let Some(rest) = line.strip_prefix("- ")
                        && let Some(uid) = rest.split_whitespace().next()
                        && (uid.starts_with("u_") || uid.starts_with("c_"))
                    {
                        unit_ids.push(uid.to_owned());
                    }
                }
                let first = unit_ids.first().cloned().unwrap_or_else(|| "u_1".into());
                let last = unit_ids.last().cloned().unwrap_or_else(|| first.clone());
                let txt = json!({
                    "spans": [{
                        "action": "compact",
                        "startUnitId": first,
                        "endUnitId": last,
                        "summary": "Brief prefix summary.",
                        "preservedRefs": null
                    }]
                })
                .to_string();
                let ev = json!({
                    "type": "result",
                    "text": txt,
                    "blocks": [{"type": "text", "text": txt}],
                    "stop": "stop",
                    "usage": {"input": 200, "output": 20},
                    "finalFields": ["input", "output"],
                });
                return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
            }
            let n = self.turn_counter.fetch_add(1, Ordering::SeqCst);
            let reply_text = format!("R{n}:{}", "A".repeat(1_200));
            let ev = json!({
                "type": "result",
                "text": reply_text,
                "blocks": [{"type": "text", "text": reply_text}],
                "stop": "stop",
                "usage": {"input": 500, "output": 50},
                "finalFields": ["input", "output"],
            });
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    // ---- Part A: Prefix fitting `[u_1..u_k]` & `compaction-input-too-large` ----
    let mut p = ProfileOptions::new("main", "Prefix compact", "prov/main_m");
    p.context = Some(ContextOptions {
        headroom_tokens: Some(128),
        compaction: Some(CompactionOptions {
            model: Some("prov/tiny_comp".into()),
            background_trigger_ratio: Some(0.90),
            blocking_limit_ratio: Some(0.95),
            ..Default::default()
        }),
        ..Default::default()
    });
    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![prov.clone()],
    );
    opts.protocol = Some(Arc::new(PrefixAndCalibProto {
        comp_reqs: ccr,
        turn_counter: tc,
    }));
    let srv = create_agent_server(opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    for i in 1..=4 {
        sess.submit(&format!("T{i}:{}", "U".repeat(600)), None, None)
            .await
            .unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    }

    let view = sess
        .compact(Some("main"), None)
        .await
        .unwrap()
        .expect("prefix compaction MUST commit for fitting prefix [u_1..u_k]");
    let covered_idx = view["coveredThroughMsgIndex"].as_u64().unwrap();
    let total_msgs = sess.messages(Some("main")).unwrap().len() as u64;
    assert!(
        covered_idx + 1 < total_msgs,
        "prefix compaction MUST leave tail uncovered (coveredThroughMsgIndex={covered_idx}, total_msgs={total_msgs})"
    );
    assert!(
        view["coveredThroughSeq"].as_u64().unwrap() < view["snapshotSeq"].as_u64().unwrap(),
        "prefix compaction MUST set coveredThroughSeq = u_k.endSeq < snapshotSeq"
    );

    // Inspect OpenAI `strict: true` COMPACTION_PLAN_SCHEMA on outbound request!
    {
        let creqs = captured_comp_reqs.lock().unwrap();
        assert_eq!(creqs.len(), 1);
        let rf = &creqs[0]["responseFormat"]["json_schema"];
        assert_eq!(rf["strict"], json!(true));
        let schema = &rf["schema"];
        assert_eq!(schema["additionalProperties"], json!(false));
        assert_eq!(schema["required"], json!(["spans"]));
        let item = &schema["properties"]["spans"]["items"];
        assert_eq!(item["additionalProperties"], json!(false));
        assert_eq!(
            item["required"],
            json!(["action", "startUnitId", "endUnitId", "summary", "preservedRefs"])
        );
        assert_eq!(
            item["properties"]["summary"]["type"],
            json!(["string", "null"])
        );
        assert!(item["properties"]["preservedRefs"]["anyOf"].is_array());
    }

    // `compaction-input-too-large`: 0 model calls when even `[u_1]` exceeds `tiny_comp` budget!
    let sess_huge = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();
    let mut w_huge = sess_huge.watch(None).unwrap();
    let _ = w_huge.next().await.unwrap().unwrap();
    sess_huge
        .submit(&format!("HUGE:{}", "Z".repeat(9_000)), None, None)
        .await
        .unwrap();
    sess_huge
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    let comp_calls_before = captured_comp_reqs.lock().unwrap().len();
    let res_huge = sess_huge.compact(Some("main"), None).await.unwrap();
    assert_eq!(res_huge, None);
    assert_eq!(
        captured_comp_reqs.lock().unwrap().len(),
        comp_calls_before,
        "compaction-input-too-large MUST make ZERO model calls!"
    );
    let mut settled_evs = Vec::new();
    while let Ok(Some(Ok(ev))) =
        tokio::time::timeout(Duration::from_millis(80), w_huge.next()).await
    {
        if ev["type"] == "compaction_settled" {
            settled_evs.push(ev);
        }
    }
    assert!(
        settled_evs.iter().any(|e| {
            e["status"] == "failed"
                && e["reason"] == "compaction-input-too-large"
                && e["compacted"] == false
        }),
        "expected compaction_settled(failed, compaction-input-too-large), got: {settled_evs:?}"
    );
    sess_huge.close().await;
    sess.close().await;
    srv.close().await;

    // ---- Part B: Strict O(1) monotonic confirmed calibration (unconfirmed ignored, late pre-compaction blocked, actual<=raw resets to 1.0, warm==cold) ----
    let dir_cal = tempfile::tempdir().unwrap();
    let cal_step = Arc::new(AtomicUsize::new(0));
    let cs_c = Arc::clone(&cal_step);
    let hold_turn4_entered = Arc::new(Notify::new());
    let hold_turn4_release = Arc::new(Notify::new());
    let h4e = Arc::clone(&hold_turn4_entered);
    let h4r = Arc::clone(&hold_turn4_release);

    struct CalibMatrixProto {
        step: Arc<AtomicUsize>,
        h4e: Arc<Notify>,
        h4r: Arc<Notify>,
    }
    #[async_trait]
    impl Protocol for CalibMatrixProto {
        async fn stream(&self, req: Value) -> Result<ModelStream, Error> {
            if req["payload"].get("responseFormat").is_some() {
                let prompt = req["payload"]["messages"]
                    .as_array()
                    .and_then(|a| a.last())
                    .and_then(|m| m["content"].as_str())
                    .unwrap_or("");
                let mut uids = Vec::new();
                for line in prompt.lines() {
                    if let Some(rest) = line.strip_prefix("- ")
                        && let Some(uid) = rest.split_whitespace().next()
                        && (uid.starts_with("u_") || uid.starts_with("c_"))
                    {
                        uids.push(uid.to_owned());
                    }
                }
                let first = uids.first().cloned().unwrap_or_else(|| "u_1".into());
                let last = uids.last().cloned().unwrap_or_else(|| first.clone());
                let txt = json!({
                    "spans": [{
                        "action": "compact",
                        "startUnitId": first,
                        "endUnitId": last,
                        "summary": "Compacted pre-t4 history.",
                        "preservedRefs": null
                    }]
                })
                .to_string();
                let ev = json!({
                    "type": "result",
                    "text": txt,
                    "blocks": [{"type": "text", "text": txt}],
                    "stop": "stop",
                    "usage": {"input": 200, "output": 20},
                    "finalFields": ["input", "output"],
                });
                return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
            }
            let n = self.step.fetch_add(1, Ordering::SeqCst);
            if n == 3 {
                // Turn 4: frozen BEFORE `compact()`, suspends until `compact()` commits, then finishes
                // late with confirmed `input: 24_000` -> MUST NOT pollute post-compaction calibration!
                self.h4e.notify_one();
                self.h4r.notified().await;
                let ev = json!({
                    "type": "result",
                    "text": "t4-late",
                    "blocks": [{"type": "text", "text": "t4-late"}],
                    "stop": "stop",
                    "usage": {"input": 24_000, "output": 20},
                    "finalFields": ["input", "output"],
                });
                return Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })));
            }
            let ev = match n {
                // Turn 1: confirmed `input: 12_000` on rawEst ~6_000 -> ratio ~2.0!
                0 => json!({
                    "type": "result",
                    "text": "t1",
                    "blocks": [{"type": "text", "text": "t1"}],
                    "stop": "stop",
                    "usage": {"input": 12_000, "output": 20},
                    "finalFields": ["input", "output"],
                }),
                // Turn 2: ONLY `output` confirmed (`finalFields: ["output"]`), unconfirmed `input: 99_000` ->
                // MUST be skipped (slot stays at Turn 1's ~2.0 ratio)!
                1 => json!({
                    "type": "result",
                    "text": "t2",
                    "blocks": [{"type": "text", "text": "t2"}],
                    "stop": "stop",
                    "usage": {"input": 99_000, "output": 20},
                    "finalFields": ["output"],
                }),
                // Turn 3: newer confirmed `input: 4_000 <= rawEst (~6_000)` ->
                // slot advances monotonically so ratio naturally falls back to 1.0!
                _ => json!({
                    "type": "result",
                    "text": "t3",
                    "blocks": [{"type": "text", "text": "t3"}],
                    "stop": "stop",
                    "usage": {"input": 4_000, "output": 20},
                    "finalFields": ["input", "output"],
                }),
            };
            Ok(Box::pin(futures_util::stream::once(async move { Ok(ev) })))
        }
    }

    let p_cal = ProfileOptions::new("main", "Calib matrix", "prov/main_m");
    let make_cal_srv = || {
        let mut o = AgentServerOptions::new(
            dir_cal.path(),
            vec![define_profile(p_cal.clone()).unwrap()],
            vec![prov.clone()],
        );
        o.protocol = Some(Arc::new(CalibMatrixProto {
            step: Arc::clone(&cs_c),
            h4e: Arc::clone(&h4e),
            h4r: Arc::clone(&h4r),
        }));
        create_agent_server(o).unwrap()
    };
    let srv_cal = make_cal_srv();
    let mut cso_cal = CreateSessionOptions::new("main");
    cso_cal.session_id = Some("s-cal".into());
    let sess_cal = srv_cal.create_session(cso_cal).await.unwrap();

    // Turn 1 (~6_000 raw tokens -> confirmed 12_000 -> ~2.0x)
    sess_cal
        .submit(&"X".repeat(18_000), None, None)
        .await
        .unwrap();
    sess_cal
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    let est_after_t1 = sess_cal.context_budget(Some("main")).unwrap()["estimatedInputTokens"]
        .as_u64()
        .unwrap();
    assert!(
        est_after_t1 > 10_000,
        "Turn 1 confirmed input must calibrate upward (~12k), got {est_after_t1}"
    );

    // Turn 2 (unconfirmed input=99_000 -> MUST NOT jump to 2.5x or clear Turn 1!)
    sess_cal.submit("short-2", None, None).await.unwrap();
    sess_cal
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    let est_after_t2 = sess_cal.context_budget(Some("main")).unwrap()["estimatedInputTokens"]
        .as_u64()
        .unwrap();
    assert!(
        est_after_t2 > 10_000 && est_after_t2 < 14_000,
        "Turn 2 unconfirmed input MUST be skipped, preserving Turn 1 ratio (~12k), got {est_after_t2}"
    );

    // Warm vs Cold reopen equivalence
    sess_cal.close().await;
    srv_cal.close().await;
    let srv_cal_warm = make_cal_srv();
    let s_warm = srv_cal_warm.open_session("s-cal").await.unwrap();
    let est_warm = s_warm.context_budget(Some("main")).unwrap()["estimatedInputTokens"]
        .as_u64()
        .unwrap();
    assert_eq!(est_warm, est_after_t2, "warm open calibration must equal live");
    s_warm.close().await;
    srv_cal_warm.close().await;

    fs::remove_dir_all(dir_cal.path().join("sessions").join("s-cal").join("index")).unwrap();
    let srv_cal_cold = make_cal_srv();
    let s_cold = srv_cal_cold.open_session("s-cal").await.unwrap();
    let est_cold = s_cold.context_budget(Some("main")).unwrap()["estimatedInputTokens"]
        .as_u64()
        .unwrap();
    assert_eq!(
        est_cold, est_after_t2,
        "cold open calibration must match warm byte-for-byte"
    );

    // Turn 3 (newer confirmed `actual=4_000 <= rawEst ~6_000` -> ratio resets smoothly to 1.0!)
    s_cold.submit("short-3", None, None).await.unwrap();
    s_cold
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    let est_after_t3 = s_cold.context_budget(Some("main")).unwrap()["estimatedInputTokens"]
        .as_u64()
        .unwrap();
    assert!(
        est_after_t3 < 7_500,
        "newer confirmed actual <= rawEst MUST advance slot and reset ratio to 1.0 (~6k), got {est_after_t3}"
    );

    // Turn 4 (late pre-compaction in-flight request):
    // Freeze Turn 4 BEFORE `compact()`, commit `compact()` while Turn 4 is paused mid-flight,
    // then let Turn 4 complete with confirmed `usage.input = 24_000` -> ratio MUST remain 1.0!
    s_cold.submit("short-4", None, None).await.unwrap();
    hold_turn4_entered.notified().await;
    let comp_mid = s_cold.compact(Some("main"), None).await.unwrap();
    assert!(
        comp_mid.is_some(),
        "manual compact during in-flight Turn 4 must commit CompactionView"
    );
    hold_turn4_release.notify_one();
    s_cold
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    let est_after_late_t4 = s_cold.context_budget(Some("main")).unwrap()["estimatedInputTokens"]
        .as_u64()
        .unwrap();
    assert!(
        est_after_late_t4 < 2_000,
        "late pre-compaction Turn 4 (requestCommitSeq <= compactionBarrierSeq) MUST NOT pollute post-compaction ratio (got {est_after_late_t4})"
    );
    s_cold.close().await;
    srv_cal_cold.close().await;

    // ---- Part C: Omitted `Profile.context.compaction` disables soft/hard/overflow auto-compaction ----
    let dir_noauto = tempfile::tempdir().unwrap();
    let auto_comp_calls = Arc::new(AtomicUsize::new(0));
    let acc = Arc::clone(&auto_comp_calls);
    let prov_small = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "m", "contextTokens": 4_000, "maxOutputTokens": 500}]
    });
    let proto_noauto = MockProtocol::from_fn(move |req| {
        if req["payload"].get("responseFormat").is_some() {
            acc.fetch_add(1, Ordering::SeqCst);
            return Ok(text_reply(
                &json!({
                    "spans": [{"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "S", "preservedRefs": null}]
                })
                .to_string(),
            ));
        }
        Err(Error::model("context-overflow", false))
    });
    let p_noauto = ProfileOptions::new("main", "No auto compact", "prov/m");
    let mut opts_na = AgentServerOptions::new(
        dir_noauto.path(),
        vec![define_profile(p_noauto).unwrap()],
        vec![prov_small],
    );
    opts_na.protocol = Some(Arc::clone(&proto_noauto) as Arc<dyn Protocol>);
    let srv_na = create_agent_server(opts_na).unwrap();
    let sess_na = srv_na
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    sess_na.submit(&"Y".repeat(9_000), None, None).await.unwrap();
    sess_na
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    assert_eq!(
        auto_comp_calls.load(Ordering::SeqCst),
        0,
        "omitted Profile.context.compaction MUST trigger ZERO auto compaction calls"
    );
    sess_na.close().await;
    srv_na.close().await;
}

// ============================================================================
// 6. Tightened `is_context_overflow`, `recall_context` Preflight & `sideband` `on_complete`
// ============================================================================

#[tokio::test]
async fn p4_overflow_classification_recall_preflight_and_sideband_on_complete_isolation() {
    // ---- Part A: Live HTTP wire verification of tightened `is_context_overflow` ----
    let cases = [
        (
            "max_tokens exclusion beats high-confidence phrase",
            http_err_json(
                400,
                "Bad Request",
                json!({"error": {"type": "invalid_request_error", "message": "prompt is too long: max_tokens=4096"}}),
            ),
            "invalid-request",
        ),
        (
            "daily quota exclusion beats high-confidence phrase",
            http_err_json(
                400,
                "Bad Request",
                json!({"error": {"type": "invalid_request_error", "message": "input is too long for daily quota"}}),
            ),
            "invalid-request",
        ),
        (
            "HTTP 413 byte limit without token/context/prompt evidence is NOT context-overflow",
            http_err_plain(413, "Payload Too Large", "Request size exceeds 10MB body limit"),
            "invalid-request",
        ),
        (
            "HTTP 413 with token evidence IS context-overflow",
            http_err_plain(413, "Payload Too Large", "Request size exceeds token limit"),
            "context-overflow",
        ),
    ];

    for (label, response_str, expected_code) in cases {
        let dir = tempfile::tempdir().unwrap();
        let resp_c = response_str.clone();
        let http = HttpMockServer::start(move |idx, _body| {
            if idx == 0 {
                resp_c.clone()
            } else {
                chat_sse_ok("fallback")
            }
        })
        .await;
        let prov = json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": http.base_url,
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "m", "contextTokens": 64_000, "maxOutputTokens": 4_096}]
        });
        let p = ProfileOptions::new("main", "Overflow test", "prov/m");
        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![prov],
        );
        opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("sk-test".into()) })));
        let srv = create_agent_server(opts).unwrap();
        let sess = srv
            .create_session(CreateSessionOptions::new("main"))
            .await
            .unwrap();
        sess.submit("hello", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
        let last_turn = sess.turns(Some("main")).unwrap().last().unwrap().clone();
        assert_eq!(last_turn["status"], json!("failed"), "case: {label}");
        assert_eq!(
            last_turn["code"],
            json!(expected_code),
            "case: {label}, turn={last_turn}"
        );
        assert_eq!(http.captured.lock().unwrap().len(), 1, "case: {label}");
        sess.close().await;
        srv.close().await;
        http.close();
    }

    // ---- Part B: `recall_context` preflight window budget -> 0 recall calls, smooth verbatim fallback ----
    let dir_rec = tempfile::tempdir().unwrap();
    let recall_sideband_calls = Arc::new(AtomicUsize::new(0));
    let rsc = Arc::clone(&recall_sideband_calls);
    let captured_receipt: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let cr_cb = Arc::clone(&captured_receipt);

    let prov_rec = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {"id": "big", "contextTokens": 32_000, "maxOutputTokens": 1_024},
            {"id": "tiny_recall", "contextTokens": 5_000, "maxOutputTokens": 512}
        ]
    });
    let big_archived = "ARCHIVE_DETAIL ".repeat(1_200);
    let ba_c = big_archived.clone();
    let proto_rec = MockProtocol::from_fn(move |req| {
        let payload = &req["payload"];
        if payload.get("responseFormat").is_some() {
            return Ok(text_reply(
                &json!({
                    "spans": [
                        {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Archived big blob.", "preservedRefs": null},
                        {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": null, "preservedRefs": null}
                    ]
                })
                .to_string(),
            ));
        }
        let msgs = payload["messages"].as_array().unwrap();
        let last_u = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_u.starts_with("Recall synthesis request") {
            rsc.fetch_add(1, Ordering::SeqCst);
            return Ok(text_reply("should-never-be-called"));
        }
        if last_u == "seed-1" {
            return Ok(text_reply(&ba_c));
        }
        if last_u == "ask-recall" {
            if let Some(tm) = msgs.iter().find(|m| m["role"] == "tool") {
                *cr_cb.lock().unwrap() = tm["content"].as_str().map(str::to_owned);
                return Ok(text_reply("verbatim-received"));
            }
            return Ok(tool_reply(vec![json!({
                "id": "rc1",
                "name": "recall_context",
                "arguments": r#"{"startUnitId":"c_1","endUnitId":"c_1","question":"what was archived?"}"#
            })]));
        }
        Ok(text_reply("ok"))
    });

    let mut p_rec = ProfileOptions::new("main", "Recall preflight", "prov/big");
    p_rec.models.allowed = Some(vec!["prov/big".into(), "prov/tiny_recall".into()]);
    p_rec.context = Some(ContextOptions {
        headroom_tokens: Some(128),
        recall_synthesis: Some(true),
        compaction: Some(CompactionOptions::default()),
        ..Default::default()
    });
    let mut opts_rec = AgentServerOptions::new(
        dir_rec.path(),
        vec![define_profile(p_rec).unwrap()],
        vec![prov_rec],
    );
    opts_rec.protocol = Some(Arc::clone(&proto_rec) as Arc<dyn Protocol>);
    let srv_rec = create_agent_server(opts_rec).unwrap();
    let sess_rec = srv_rec
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    sess_rec.submit("seed-1", None, None).await.unwrap();
    sess_rec
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    sess_rec.submit("seed-2", None, None).await.unwrap();
    sess_rec
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();
    assert!(sess_rec.compact(Some("main"), None).await.unwrap().is_some());

    // Switch to `prov/tiny_recall` (4_000 window < ~6_000 recall synthesis prompt!)
    sess_rec
        .conversation("main")
        .unwrap()
        .configure(
            ConversationConfigurePatch::new()
                .with_model("prov/tiny_recall")
                .clear_effort()
                .clear_max_output_tokens(),
        )
        .await
        .unwrap();
    sess_rec.submit("ask-recall", None, None).await.unwrap();
    sess_rec
        .when_idle(Some(Duration::from_secs(5)))
        .await
        .unwrap();

    assert_eq!(
        recall_sideband_calls.load(Ordering::SeqCst),
        0,
        "oversized recall synthesis preflight MUST make 0 purpose='recall' model calls!"
    );
    let receipt_raw = captured_receipt.lock().unwrap().clone().unwrap_or_else(|| {
        panic!(
            "no recall tool receipt captured; turns={:?}, msgs={:?}",
            sess_rec.turns(Some("main")).unwrap(),
            sess_rec.messages(Some("main")).unwrap()
        )
    });
    let receipt_json: Value = serde_json::from_str(&receipt_raw).unwrap();
    assert_eq!(
        receipt_json["mode"],
        json!("verbatim"),
        "preflight fallback must return verbatim/p1. receipt: {receipt_json}"
    );

    // ---- Part C: `sideband` `on_complete` error preserves `attempt(succeeded)` & `pointReady == true` ----
    let mut sb_opts = SidebandOptions::new("run-sideband-fail-callback");
    sb_opts.on_complete = Some(Arc::new(|_res, _commit| {
        Box::pin(async { Err(Error::new("callback-boom", 500)) })
    }));
    let sb_err = sess_rec
        .conversation("main")
        .unwrap()
        .sideband(sb_opts)
        .await
        .unwrap_err();
    assert_eq!(sb_err.code, "callback-boom");
    sess_rec
        .rebind(None, None)
        .await
        .expect("sideband on_complete failure MUST leave session quiescent (point_ready == true)!");
    let usage_sb = sess_rec
        .usage_query(UsageQuery {
            purpose: Some("sideband".into()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        usage_sb["totals"]["attempts"],
        json!(1),
        "attempt(succeeded) MUST be persisted BEFORE on_complete runs"
    );

    let root_rec = sess_rec.conversation("main").unwrap().record().unwrap();
    assert_eq!(root_rec["lifecycle"], json!("idle"));
    let _ = RetentionPolicy::Ephemeral;

    sess_rec.close().await;
    srv_rec.close().await;
}
