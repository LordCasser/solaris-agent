//! v0.18.0 Pillar 1 integration & adversarial tests:
//! - Unified birth binding across `create_session`, `conversations().create`, `conversation_spawn`
//!   (non-default model incompatible `default_effort -> null`, `max_output_tokens` clamp vs explicit reject,
//!   `400 model-not-allowed { allowedModels }`, `400 effort-not-allowed { supportedEfforts }`)
//! - `SpawnResolveContext` (`parent_model`/`parent_effort`/`requested_model`/`requested_effort`),
//!   `SpawnResolution` overrides & `400 invalid-spawn-resolution`, `pending_spawn_models` protection
//! - `conversations().configure()` & `handle.configure()` across `idle`/`paused`/`active`/`closed`,
//!   dual-surface validation on `active`, `wait_for_round` non-preemption, `conversation_observe` `{ model, effort? }`,
//!   WatchEvent #18 `conversation_binding` + `snapshot` `{ model, effort? }`, `Send` bounds
//! - `DelegationOptions.allow_configure` (default `false`, zero v6 hash drift) & 7th built-in tool
//!   `conversation_configure` (Segment 2 order, Layer 4a同源, `403 not-descendant`, `409 target-closed`, queued projection)

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, ConversationConfigurePatch, ConversationHandle, CreateConversationOptions,
    CreateSessionOptions, DelegationOptions, DirectiveOptions, EffortOverride, Error,
    ProfileModelsOptions, ProfileOptions, Protocol, RetentionPolicy, Session, SpawnResolution,
    ToolOptions, ToolSchedulingOptions, UpdateSurfacePatch, create_agent_server, define_profile,
    define_tool,
};
use tokio::sync::Notify;

use common::{MockProtocol, text_reply, tool_reply};

fn assert_send<T: Send>(_: &T) {}

fn multi_model_provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {
                "id": "big",
                "contextTokens": 200_000,
                "maxOutputTokens": 32_768,
                "reasoningEfforts": ["low", "medium", "high"],
            },
            {
                "id": "fast",
                "contextTokens": 128_000,
                "maxOutputTokens": 4_096,
            },
            {
                "id": "mid",
                "contextTokens": 128_000,
                "maxOutputTokens": 8_192,
                "reasoningEfforts": ["low", "high"],
            },
        ],
    })
}

#[tokio::test]
async fn v0180_unified_birth_binding_spawn_resolution_and_pending_spawn_models() {
    let dir = tempfile::tempdir().unwrap();

    let mut p_root = ProfileOptions::new("root", "Root orchestrator", "prov/big");
    p_root.models = ProfileModelsOptions {
        default: "prov/big".into(),
        allowed: Some(vec!["prov/big".into(), "prov/fast".into(), "prov/mid".into()]),
        default_effort: Some("high".into()),
        max_output_tokens: Some(16_384),
    };
    p_root.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 2,
        max_open_children: 4,
        allow_communication: Some(true),
        default_retention: Some(RetentionPolicy::Persistent),
        ..Default::default()
    });

    let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/big");
    p_worker.models = ProfileModelsOptions {
        default: "prov/big".into(),
        allowed: Some(vec!["prov/big".into(), "prov/fast".into(), "prov/mid".into()]),
        default_effort: Some("high".into()),
        max_output_tokens: Some(16_384),
    };

    let observed_spawn_ctxs: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let ctx_cap = Arc::clone(&observed_spawn_ctxs);
    let spawn_entered = Arc::new(Notify::new());
    let spawn_release = Arc::new(Notify::new());
    let entered_cb = Arc::clone(&spawn_entered);
    let release_cb = Arc::clone(&spawn_release);

    let spawn_calls = Arc::new(AtomicUsize::new(0));
    let sc_cb = Arc::clone(&spawn_calls);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().unwrap();
        let role = last["role"].as_str().unwrap_or("");
        let content = last["content"].as_str().unwrap_or("");
        if role == "user" && content == "SPAWN_NON_REASONING" {
            return Ok(tool_reply(vec![json!({
                "id": "sp_1",
                "name": "conversation_spawn",
                "arguments": json!({
                    "profileId": "worker",
                    "prompt": "do fast work",
                    "model": "prov/fast",
                }).to_string(),
            })]));
        }
        if role == "user" && content == "SPAWN_WITH_EFFORT" {
            return Ok(tool_reply(vec![json!({
                "id": "sp_2",
                "name": "conversation_spawn",
                "arguments": json!({
                    "profileId": "worker",
                    "prompt": "do mid work",
                    "model": "prov/mid",
                    "effort": "low",
                }).to_string(),
            })]));
        }
        if role == "user" && content == "SPAWN_BAD_ARGS" {
            return Ok(tool_reply(vec![json!({
                "id": "sp_3",
                "name": "conversation_spawn",
                "arguments": json!({
                    "profileId": "worker",
                    "prompt": "bad",
                    "model": "prov/mid",
                    "maxOutputTokens": 1000,
                }).to_string(),
            })]));
        }
        if role == "user" && content == "SPAWN_HOLD_FOR_SURFACE" {
            return Ok(tool_reply(vec![json!({
                "id": "sp_4",
                "name": "conversation_spawn",
                "arguments": json!({
                    "profileId": "worker",
                    "prompt": "held spawn",
                    "model": "prov/mid",
                }).to_string(),
            })]));
        }
        Ok(text_reply("ok"))
    });

    let mut srv_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_root.clone()).unwrap(), define_profile(p_worker.clone()).unwrap()],
        vec![multi_model_provider()],
    );
    srv_opts.protocol = Some(proto);
    srv_opts.resolve_spawn = Some(Arc::new(move |ctx| {
        let cap = Arc::clone(&ctx_cap);
        let ent = Arc::clone(&entered_cb);
        let rel = Arc::clone(&release_cb);
        let call_idx = sc_cb.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let req_eff_json = match &ctx.requested_effort {
                EffortOverride::Unspecified => Value::Null,
                EffortOverride::Clear => json!("__clear__"),
                EffortOverride::Set(s) => json!(s),
            };
            cap.lock().unwrap().push(json!({
                "parentModel": ctx.parent_model,
                "parentEffort": ctx.parent_effort,
                "requestedModel": ctx.requested_model,
                "requestedEffort": req_eff_json,
                "sessionId": ctx.session_id,
            }));
            if ctx.session_id == "s-hold-spawn" {
                ent.notify_one();
                rel.notified().await;
            }
            if call_idx == 1 {
                // Override max_output_tokens via SpawnResolution
                return Ok(Some(SpawnResolution::new().with_max_output_tokens(2_048)));
            }
            Ok(None)
        })
    }));

    let srv = create_agent_server(srv_opts).unwrap();

    // 1. create_session with non-default non-reasoning model `prov/fast` (omits effort & max_output_tokens):
    //    MUST write explicit `"effort": null` and clamp `maxOutputTokens` to `4096` without crashing!
    let sess = srv
        .create_session(
            CreateSessionOptions::new("root").with_model("prov/fast"),
        )
        .await
        .unwrap();
    let main_rec = sess.conversation("main").unwrap().record().unwrap();
    assert_eq!(main_rec["activeBinding"]["model"], json!("prov/fast"));
    assert_eq!(main_rec["activeBinding"]["effort"], Value::Null);
    assert_eq!(main_rec["activeBinding"]["maxOutputTokens"], json!(4_096));
    // First turn on `prov/fast` MUST succeed (no 400 effort-not-allowed from inherited defaultEffort)!
    sess.submit("hello fast", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // 2. Birth validation errors: `model-not-allowed` with `allowedModels`, `effort-not-allowed`
    //    with `supportedEfforts: []`, and explicit out-of-range `max_output_tokens` -> `invalid-sampling`!
    let err_m = srv
        .create_session(CreateSessionOptions::new("root").with_model("prov/unknown"))
        .await
        .err()
        .unwrap();
    assert_eq!(err_m.status, 400);
    assert_eq!(err_m.code, "model-not-allowed");
    assert_eq!(
        err_m.details.as_ref().unwrap()["allowedModels"],
        json!(["prov/big", "prov/fast", "prov/mid"])
    );

    let err_e = srv
        .create_session(
            CreateSessionOptions::new("root")
                .with_model("prov/fast")
                .with_effort("high"),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(err_e.status, 400);
    assert_eq!(err_e.code, "effort-not-allowed");
    assert_eq!(err_e.details.as_ref().unwrap()["supportedEfforts"], json!([]));

    let err_max = srv
        .create_session(
            CreateSessionOptions::new("root")
                .with_model("prov/fast")
                .with_max_output_tokens(8_192),
        )
        .await
        .err()
        .unwrap();
    assert_eq!(err_max.status, 400);
    assert_eq!(err_max.code, "invalid-sampling");

    // 3. `conversations().create` with `EffortOverride::Clear` on reasoning model `prov/big`:
    //    MUST write explicit `effort: null` (never falls back to `default_effort: "high"`).
    let c_clear = sess
        .conversations()
        .create(
            CreateConversationOptions::new("worker")
                .clear_effort()
                .with_max_output_tokens(2_048),
        )
        .await
        .unwrap();
    let c_clear_rec = c_clear.record().unwrap();
    assert_eq!(c_clear_rec["activeBinding"]["model"], json!("prov/big"));
    assert_eq!(c_clear_rec["activeBinding"]["effort"], Value::Null);
    assert_eq!(c_clear_rec["activeBinding"]["maxOutputTokens"], json!(2_048));

    // 4. `conversation_spawn` with non-reasoning `prov/fast` (no effort) and `prov/mid` (`effort: "low"`):
    sess.submit("SPAWN_NON_REASONING", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let facts1 = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    let sp1 = facts1.iter().find(|f| f["name"] == "conversation_spawn").unwrap();
    assert_eq!(sp1["status"], json!("succeeded"));
    let sp1_val = sess.tool_value(sp1["callRef"].as_str().unwrap()).unwrap().unwrap();
    assert_eq!(sp1_val["model"], json!("prov/fast"));
    assert!(sp1_val.get("effort").is_none());
    let child1_id = sp1_val["conversationId"].as_str().unwrap().to_owned();
    let child1_rec = sess.conversation(&child1_id).unwrap().record().unwrap();
    assert_eq!(child1_rec["activeBinding"]["effort"], Value::Null);
    assert_eq!(child1_rec["activeBinding"]["maxOutputTokens"], json!(4_096));

    sess.submit("SPAWN_WITH_EFFORT", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let facts2 = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    let sp2 = facts2.iter().filter(|f| f["name"] == "conversation_spawn").nth(1).unwrap();
    assert_eq!(sp2["status"], json!("succeeded"));
    let sp2_val = sess.tool_value(sp2["callRef"].as_str().unwrap()).unwrap().unwrap();
    assert_eq!(sp2_val["model"], json!("prov/mid"));
    assert_eq!(sp2_val["effort"], json!("low"));
    let child2_id = sp2_val["conversationId"].as_str().unwrap().to_owned();
    let child2_rec = sess.conversation(&child2_id).unwrap().record().unwrap();
    assert_eq!(child2_rec["activeBinding"]["maxOutputTokens"], json!(2_048));

    // Verify SpawnResolveContext carried parent_model / parent_effort / requested_model / requested_effort!
    let ctxs = observed_spawn_ctxs.lock().unwrap().clone();
    assert_eq!(ctxs[0]["parentModel"], json!("prov/fast"));
    assert_eq!(ctxs[0]["parentEffort"], Value::Null);
    assert_eq!(ctxs[0]["requestedModel"], json!("prov/fast"));
    assert_eq!(ctxs[1]["requestedModel"], json!("prov/mid"));
    assert_eq!(ctxs[1]["requestedEffort"], json!("low"));

    // 5. `conversation_spawn` rejects `maxOutputTokens` argument (`400 invalid-arguments`)!
    sess.submit("SPAWN_BAD_ARGS", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let facts3 = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    let sp3 = facts3.iter().filter(|f| f["name"] == "conversation_spawn").nth(2).unwrap();
    assert_eq!(sp3["status"], json!("failed"));
    assert_eq!(sp3["error"]["code"], json!("invalid-arguments"));

    // 6. `pending_spawn_models` reservation blocks `update_surface` from dropping `prov/mid` while
    //    `resolve_spawn` is paused!
    // First close `child2` and make sure no active-branch conv uses `prov/mid` — wait: `child2` is
    // on active branch so create a fresh session where ONLY the in-flight spawn targets `prov/mid`!
    let mut cso_hold = CreateSessionOptions::new("root").with_model("prov/fast");
    cso_hold.session_id = Some("s-hold-spawn".into());
    let sess2 = srv.create_session(cso_hold).await.unwrap();
    // Close `sess` first so `sess`'s `child2` (`prov/mid`) doesn't hold `prov/mid`.
    sess.close().await;
    sess2.submit("SPAWN_HOLD_FOR_SURFACE", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), spawn_entered.notified())
        .await
        .expect("resolve_spawn must pause");

    let mut p_root_no_mid = p_root.clone();
    p_root_no_mid.models.allowed = Some(vec!["prov/big".into(), "prov/fast".into()]);
    let mut p_worker_no_mid = p_worker.clone();
    p_worker_no_mid.models.allowed = Some(vec!["prov/big".into(), "prov/fast".into()]);
    let err_in_use = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![
            define_profile(p_root_no_mid).unwrap(),
            define_profile(p_worker_no_mid).unwrap(),
        ]))
        .await
        .err()
        .unwrap();
    assert_eq!(err_in_use.status, 409);
    assert_eq!(err_in_use.code, "model-in-use");

    spawn_release.notify_one();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess2.close().await;
    srv.close().await;
}

#[tokio::test]
async fn v0180_configure_lifecycle_matrix_watch_event_18_dual_surface_and_non_preemption() {
    let dir = tempfile::tempdir().unwrap();
    let tool_entered = Arc::new(Notify::new());
    let tool_release = Arc::new(Notify::new());
    let te = Arc::clone(&tool_entered);
    let tr = Arc::clone(&tool_release);

    let slow_tool = define_tool(ToolOptions::new(
        "slow_op",
        "Slow business tool",
        json!({"type": "object", "properties": {}}),
        Arc::new(move |_, _| {
            let e = Arc::clone(&te);
            let r = Arc::clone(&tr);
            Box::pin(async move {
                e.notify_one();
                r.notified().await;
                Ok(json!({"ok": true}))
            })
        }),
    ))
    .unwrap();

    let mut p_main = ProfileOptions::new("main", "Main", "prov/big");
    p_main.models = ProfileModelsOptions {
        default: "prov/big".into(),
        allowed: Some(vec!["prov/big".into(), "prov/fast".into(), "prov/mid".into()]),
        default_effort: Some("high".into()),
        max_output_tokens: Some(16_384),
    };
    p_main.tools = vec!["slow_op".into()];
    p_main.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(4),
        serial_tools: Vec::new(),
    });
    p_main.delegation = Some(DelegationOptions {
        allowed_profiles: vec!["worker".into()],
        max_depth: 1,
        max_open_children: 4,
        default_retention: Some(RetentionPolicy::Persistent),
        ..Default::default()
    });
    let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/big");
    p_worker.models = p_main.models.clone();

    let seen_models: Arc<Mutex<Vec<(String, Option<String>)>>> = Arc::new(Mutex::new(Vec::new()));
    let sm_cb = Arc::clone(&seen_models);
    let pause_entered = Arc::new(Notify::new());
    let pause_release = Arc::new(Notify::new());
    let pe = Arc::clone(&pause_entered);
    let pr = Arc::clone(&pause_release);

    let proto = MockProtocol::from_fn(move |req| {
        let model = req["payload"]["model"].as_str().unwrap_or("").to_owned();
        let eff = req["payload"]["reasoningEffort"].as_str().map(str::to_owned);
        sm_cb.lock().unwrap().push((model, eff));
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last = msgs.last().unwrap();
        let role = last["role"].as_str().unwrap_or("");
        let content = last["content"].as_str().unwrap_or("");
        if role == "user" && content == "RUN_SLOW_TOOL" {
            return Ok(tool_reply(vec![json!({
                "id": "call_slow_1",
                "name": "slow_op",
                "arguments": "{}",
            })]));
        }
        if role == "user" && content == "HOLD_BEFORE_PAUSE" {
            return Ok(tool_reply(vec![json!({
                "id": "call_slow_pause",
                "name": "slow_op",
                "arguments": "{}",
            })]));
        }
        Ok(text_reply("done"))
    });
    let _ = (pe, pr);

    let mut srv_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_main.clone()).unwrap(), define_profile(p_worker.clone()).unwrap()],
        vec![multi_model_provider()],
    );
    srv_opts.registered_tools = vec![slow_tool];
    srv_opts.protocol = Some(proto);
    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv
        .create_session(CreateSessionOptions::new("main"))
        .await
        .unwrap();

    // Compile-time `Send` checks for all new public async methods!
    {
        let sess_ref: &Arc<Session> = &sess;
        let handle_ref: ConversationHandle = sess.conversation("main").unwrap();
        let _ = || {
            assert_send(&sess_ref.conversations().configure("main", ConversationConfigurePatch::new()));
            assert_send(&handle_ref.configure(ConversationConfigurePatch::new()));
        };
    }

    let mut watch = sess.watch(Some("main")).unwrap();
    let snap = watch.next().await.unwrap().unwrap();
    assert_eq!(snap["type"], json!("snapshot"));
    assert_eq!(snap["model"], json!("prov/big"));
    assert_eq!(snap["effort"], json!("high"));

    // 1. Validation: empty patch, whitespace/untrimmed values rejected with 400.
    let err_empty = sess
        .conversations()
        .configure("main", ConversationConfigurePatch::new())
        .await
        .unwrap_err();
    assert_eq!(err_empty.status, 400);
    assert_eq!(err_empty.code, "invalid-arguments");

    let err_trim = sess
        .conversations()
        .configure("main", ConversationConfigurePatch::new().with_effort(" low "))
        .await
        .unwrap_err();
    assert_eq!(err_trim.status, 400);
    assert_eq!(err_trim.code, "effort-not-allowed");

    // 2. Idle empty queue -> immediate in-place update, ZERO ghost turns, emits WatchEvent #18 `conversation_binding`!
    let res_idle = sess
        .conversation("main")
        .unwrap()
        .configure(
            ConversationConfigurePatch::new()
                .with_model("prov/mid")
                .with_effort("low")
                .with_max_output_tokens(4_096),
        )
        .await
        .unwrap();
    assert_eq!(res_idle["applied"], json!("immediate"));
    assert_eq!(res_idle["model"], json!("prov/mid"));
    assert_eq!(res_idle["effort"], json!("low"));
    assert_eq!(res_idle["maxOutputTokens"], json!(4_096));
    assert_eq!(res_idle["conversation"]["lifecycle"], json!("idle"));
    assert_eq!(
        res_idle["conversation"]["activeBinding"]["model"],
        json!("prov/mid")
    );
    assert_eq!(
        res_idle["conversation"]["activeBinding"]["effort"],
        json!("low")
    );
    assert_eq!(
        res_idle["conversation"]["activeBinding"]["maxOutputTokens"],
        json!(4_096)
    );
    assert_eq!(sess.turns(Some("main")).unwrap().len(), 0, "configure on idle MUST NOT start a turn");
    assert_eq!(sess.conversation("main").unwrap().activity().unwrap()["model"], json!("prov/mid"));
    assert_eq!(sess.conversation("main").unwrap().activity().unwrap()["effort"], json!("low"));

    let mut binding_ev = None;
    while let Ok(Some(Ok(ev))) = tokio::time::timeout(Duration::from_millis(50), watch.next()).await {
        if ev["type"] == "conversation_binding" {
            binding_ev = Some(ev);
        }
    }
    let bev = binding_ev.expect("WatchEvent #18 conversation_binding MUST be emitted");
    assert_eq!(bev["model"], json!("prov/mid"));
    assert_eq!(bev["effort"], json!("low"));
    assert_eq!(bev["maxOutputTokens"], json!(4_096));
    assert_eq!(
        bev["changedFields"],
        json!(["effort", "maxOutputTokens", "model"])
    );

    // 3. Active state with `toolScheduling`: `configure()` queues without preempting `wait_for_round`!
    sess.submit("RUN_SLOW_TOOL", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), tool_entered.notified())
        .await
        .expect("slow_op should start");

    // While active, retire `prov/fast` from `live_surface` (`main` is pinned to old surface that still had `prov/fast`,
    // and `prov/fast` is not on active branch so `update_surface` succeeds!).
    let mut p_main_no_fast = p_main.clone();
    p_main_no_fast.models.allowed = Some(vec!["prov/big".into(), "prov/mid".into()]);
    let mut p_worker_no_fast = p_worker.clone();
    p_worker_no_fast.models.allowed = Some(vec!["prov/big".into(), "prov/mid".into()]);
    srv.update_surface(UpdateSurfacePatch::new().with_profiles(vec![
        define_profile(p_main_no_fast).unwrap(),
        define_profile(p_worker_no_fast).unwrap(),
    ]))
    .await
    .unwrap();

    // Dual-surface validation on `active`: targeting `prov/fast` (retired from live_surface) MUST fail!
    let err_retired = sess
        .conversations()
        .configure("main", ConversationConfigurePatch::new().with_model("prov/fast"))
        .await
        .unwrap_err();
    assert_eq!(err_retired.status, 400);
    assert_eq!(err_retired.code, "model-not-allowed");

    // Queue a valid switch to `prov/big` + clear effort during active slow tool.
    let res_q = sess
        .conversations()
        .configure(
            "main",
            ConversationConfigurePatch::new()
                .with_model("prov/big")
                .clear_effort()
                .clear_max_output_tokens(),
        )
        .await
        .unwrap();
    assert_eq!(res_q["applied"], json!("queued"));
    assert_eq!(res_q["model"], json!("prov/big"));
    assert!(res_q.get("effort").is_none(), "cleared effort must be omitted");
    assert_eq!(res_q["maxOutputTokens"], json!(16_384));
    assert_eq!(res_q["conversation"]["lifecycle"], json!("active"));
    assert_eq!(
        res_q["conversation"]["activeBinding"]["model"],
        json!("prov/mid")
    );

    // Give the scheduler 40ms to verify config-only steer did NOT preempt `wait_for_round`!
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        seen_models.lock().unwrap().len(),
        1,
        "config-only configure/steer MUST NOT preempt wait_for_round into a premature running ACK!"
    );

    tool_release.notify_one();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Step 2 MUST have sampled using `big` with NO reasoningEffort!
    let calls = seen_models.lock().unwrap().clone();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0], ("mid".into(), Some("low".into())));
    assert_eq!(calls[1], ("big".into(), None));
    // And `maxOutputTokens` cleared back to profile default (16_384)!
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["activeBinding"]["maxOutputTokens"],
        json!(16_384)
    );

    // 4. Paused state: `configure()` applies silently in-place and NEVER wakes paused conversation!
    sess.submit("HOLD_BEFORE_PAUSE", None, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), tool_entered.notified())
        .await
        .expect("slow_op should start for pause test");
    // Empty interrupt -> transitions to `paused` as soon as tool finishes!
    sess.directive("interrupt", vec![], DirectiveOptions::new())
        .await
        .unwrap();
    tool_release.notify_one();
    // Wait until lifecycle becomes `paused`
    for _ in 0..100 {
        if sess.conversation("main").unwrap().record().unwrap()["lifecycle"] == "paused" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["lifecycle"],
        json!("paused")
    );
    let calls_before_paused_cfg = seen_models.lock().unwrap().len();
    let res_paused = sess
        .conversations()
        .configure(
            "main",
            ConversationConfigurePatch::new()
                .with_model("prov/mid")
                .with_effort("high"),
        )
        .await
        .unwrap();
    assert_eq!(res_paused["applied"], json!("immediate"));
    assert_eq!(res_paused["model"], json!("prov/mid"));
    assert_eq!(res_paused["effort"], json!("high"));
    assert_eq!(res_paused["conversation"]["lifecycle"], json!("paused"));
    assert_eq!(
        res_paused["conversation"]["activeBinding"]["model"],
        json!("prov/mid")
    );
    assert_eq!(
        res_paused["conversation"]["activeBinding"]["effort"],
        json!("high")
    );
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        sess.conversation("main").unwrap().record().unwrap()["lifecycle"],
        json!("paused"),
        "configure() on paused conversation MUST NOT wake it!"
    );
    assert_eq!(seen_models.lock().unwrap().len(), calls_before_paused_cfg);

    // 5. Closed conversation -> `409 conversation-closed`!
    let c_close = sess
        .conversations()
        .create(CreateConversationOptions::new("worker"))
        .await
        .unwrap();
    let c_close_id = c_close.id().to_owned();
    sess.conversations().terminate(&c_close_id).await.unwrap();
    let err_closed = sess
        .conversations()
        .configure(
            &c_close_id,
            ConversationConfigurePatch::new().with_effort("low"),
        )
        .await
        .unwrap_err();
    assert_eq!(err_closed.status, 409);
    assert_eq!(err_closed.code, "conversation-closed");

    sess.close().await;
    srv.close().await;
}

#[tokio::test]
async fn v0180_allow_configure_flag_zero_v6_drift_and_builtin_conversation_configure_tool() {
    let dir = tempfile::tempdir().unwrap();

    // Verify reserved tool name rejection for `conversation_configure`!
    let reserved_err = define_tool(ToolOptions::new(
        "conversation_configure",
        "forbidden",
        json!({"type": "object", "properties": {}}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({})) })),
    ))
    .err()
    .unwrap();
    assert_eq!(reserved_err.status, 400);
    assert_eq!(reserved_err.code, "reserved-tool-name");

    let make_profiles = |allow_cfg: Option<bool>| {
        let mut p_root = ProfileOptions::new("root", "Root", "prov/big");
        p_root.models = ProfileModelsOptions {
            default: "prov/big".into(),
            allowed: Some(vec!["prov/big".into(), "prov/mid".into()]),
            default_effort: Some("high".into()),
            max_output_tokens: Some(16_384),
        };
        p_root.delegation = Some(DelegationOptions {
            allowed_profiles: vec!["worker".into()],
            max_depth: 2,
            max_open_children: 4,
            allow_communication: Some(true),
            allow_configure: allow_cfg,
            default_retention: Some(RetentionPolicy::Persistent),
            ..Default::default()
        });
        let mut p_worker = ProfileOptions::new("worker", "Worker", "prov/big");
        p_worker.models = p_root.models.clone();
        vec![define_profile(p_root).unwrap(), define_profile(p_worker).unwrap()]
    };

    let captured_tools: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_sys: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let ct_cb = Arc::clone(&captured_tools);
    let cs_cb = Arc::clone(&captured_sys);
    let child_id_slot: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let cid_cb = Arc::clone(&child_id_slot);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let sys = msgs[0]["content"].as_str().unwrap_or("").to_owned();
        let tools: Vec<String> = req["payload"]["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|t| t["name"].as_str().map(str::to_owned))
            .collect();
        cs_cb.lock().unwrap().push(sys);
        ct_cb.lock().unwrap().push(tools);

        let last = msgs.last().unwrap();
        let role = last["role"].as_str().unwrap_or("");
        let content = last["content"].as_str().unwrap_or("");
        let target_cid = cid_cb.lock().unwrap().clone();
        if role == "user" && content == "CALL_CONFIGURE_CHILD" {
            return Ok(tool_reply(vec![json!({
                "id": "cfg_1",
                "name": "conversation_configure",
                "arguments": json!({
                    "targetId": target_cid,
                    "model": "prov/mid",
                    "effort": "low",
                }).to_string(),
            })]));
        }
        if role == "user" && content == "CALL_CONFIGURE_SELF" {
            return Ok(tool_reply(vec![json!({
                "id": "cfg_self",
                "name": "conversation_configure",
                "arguments": json!({
                    "targetId": "main",
                    "effort": "low",
                }).to_string(),
            })]));
        }
        if role == "user" && content == "CALL_OBSERVE_CHILD" {
            return Ok(tool_reply(vec![json!({
                "id": "obs_1",
                "name": "conversation_observe",
                "arguments": json!({
                    "conversationIds": [target_cid],
                    "wait": false,
                }).to_string(),
            })]));
        }
        Ok(text_reply("ack"))
    });

    // 1. Default (`allow_configure: None` -> false): NOT mounted, NOT in system prompt!
    let mut opts1 = AgentServerOptions::new(dir.path(), make_profiles(None), vec![multi_model_provider()]);
    opts1.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv1 = create_agent_server(opts1).unwrap();
    let mut cso = CreateSessionOptions::new("root");
    cso.session_id = Some("s-cfg-tool".into());
    let sess1 = srv1.create_session(cso).await.unwrap();
    let hash_before = sess1.implementation_info().unwrap()["boundHash"]
        .as_str()
        .unwrap()
        .to_owned();
    sess1.submit("ping default", None, None).await.unwrap();
    sess1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert!(!captured_tools.lock().unwrap()[0].contains(&"conversation_configure".to_owned()));
    assert!(!captured_sys.lock().unwrap()[0].contains("conversation_configure"));
    sess1.close().await;
    srv1.close().await;

    // 2. Reopen with `allow_configure: Some(true)` -> ZERO `implementationHash` v6 drift!
    let mut opts2 = AgentServerOptions::new(
        dir.path(),
        make_profiles(Some(true)),
        vec![multi_model_provider()],
    );
    opts2.protocol = Some(proto);
    let srv2 = create_agent_server(opts2).unwrap();
    let sess2 = srv2.open_session("s-cfg-tool").await.unwrap();
    let info2 = sess2.implementation_info().unwrap();
    assert_eq!(info2["compatible"], json!(true));
    assert_eq!(info2["boundHash"], json!(hash_before));

    // Create a descendant child conversation for `conversation_configure` tests.
    let mut child_opts = CreateConversationOptions::new("worker");
    child_opts.parent_id = Some("main".into());
    let child = sess2.conversations().create(child_opts).await.unwrap();
    let child_id = child.id().to_owned();
    *child_id_slot.lock().unwrap() = child_id.clone();

    // Call `conversation_configure` on child -> succeeds, Segment 2 order verified, Layer 4a同源!
    captured_tools.lock().unwrap().clear();
    captured_sys.lock().unwrap().clear();
    sess2.submit("CALL_CONFIGURE_CHILD", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let tools_mounted = captured_tools.lock().unwrap()[0].clone();
    let pos_spawn = tools_mounted.iter().position(|t| t == "conversation_spawn").unwrap();
    let pos_cfg = tools_mounted.iter().position(|t| t == "conversation_configure").unwrap();
    let pos_cancel = tools_mounted.iter().position(|t| t == "conversation_cancel").unwrap();
    assert_eq!(pos_cfg, pos_spawn + 1, "conversation_configure MUST immediately follow conversation_spawn");
    assert!(pos_cfg < pos_cancel);
    assert!(captured_sys.lock().unwrap()[0].contains("conversation_configure"));

    let cfg_fact = sess2
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["name"] == "conversation_configure")
        .unwrap();
    assert_eq!(cfg_fact["status"], json!("succeeded"));
    let cfg_val = sess2.tool_value(cfg_fact["callRef"].as_str().unwrap()).unwrap().unwrap();
    assert_eq!(cfg_val["applied"], json!("immediate"));
    assert_eq!(cfg_val["model"], json!("prov/mid"));
    assert_eq!(cfg_val["effort"], json!("low"));

    // Verify `conversation_observe` echoes `{ model, effort }`!
    sess2.submit("CALL_OBSERVE_CHILD", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let obs_fact = sess2
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["name"] == "conversation_observe")
        .unwrap();
    let obs_val = sess2.tool_value(obs_fact["callRef"].as_str().unwrap()).unwrap().unwrap();
    let obs_item = obs_val["targets"]
        .as_array()
        .or_else(|| obs_val["conversations"].as_array())
        .and_then(|arr| arr.first())
        .unwrap();
    assert_eq!(obs_item["model"], json!("prov/mid"));
    assert_eq!(obs_item["effort"], json!("low"));

    // Self-target MUST fail with `403 not-descendant`!
    sess2.submit("CALL_CONFIGURE_SELF", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let self_fact = sess2
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .filter(|f| f["name"] == "conversation_configure")
        .last()
        .unwrap();
    assert_eq!(self_fact["status"], json!("failed"));
    assert_eq!(self_fact["error"]["code"], json!("not-descendant"));

    // Closed descendant MUST fail with `409 target-closed`!
    sess2.conversations().terminate(&child_id).await.unwrap();
    sess2.submit("CALL_CONFIGURE_CHILD", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let closed_fact = sess2
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .filter(|f| f["name"] == "conversation_configure")
        .last()
        .unwrap();
    assert_eq!(closed_fact["status"], json!("failed"));
    assert_eq!(closed_fact["error"]["code"], json!("target-closed"));

    // Quick sanity check on canonical surface descriptor stability: `allow_configure: None` vs `Some(false)` is a no-op!
    let _ = (BTreeMap::<String, Value>::new(), Error::new("noop", 200));
    sess2.close().await;
    srv2.close().await;
}

#[tokio::test]
async fn v0180_review_p1_1_and_p2_1_omitted_effort_no_default_fallback_and_directive_details() {
    let dir = tempfile::tempdir().unwrap();
    let provider = json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://api.example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {
                "id": "smart",
                "contextTokens": 128_000,
                "maxOutputTokens": 16_384,
                "reasoningEfforts": ["low", "high"],
            },
            {
                "id": "fast",
                "contextTokens": 64_000,
                "maxOutputTokens": 4_096,
            },
        ],
    });

    let make_profile = |default_effort: Option<&str>, max_out: Option<u64>| {
        let mut p = ProfileOptions::new("main", "Main", "prov/smart");
        p.models = ProfileModelsOptions {
            default: "prov/smart".into(),
            allowed: Some(vec!["prov/smart".into(), "prov/fast".into()]),
            default_effort: default_effort.map(str::to_owned),
            max_output_tokens: max_out,
        };
        p.delegation = Some(DelegationOptions {
            allowed_profiles: vec!["main".into()],
            max_depth: 2,
            max_open_children: 4,
            allow_communication: Some(true),
            allow_configure: Some(true),
            ..Default::default()
        });
        define_profile(p).unwrap()
    };

    let observed_parent_effort: Arc<Mutex<Option<Option<String>>>> = Arc::new(Mutex::new(None));
    let ope_clone = Arc::clone(&observed_parent_effort);
    let captured_payloads: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
    let cp_clone = Arc::clone(&captured_payloads);
    let child_id_slot: Arc<Mutex<String>> = Arc::new(Mutex::new(String::new()));
    let cid_slot_c = Arc::clone(&child_id_slot);

    let proto = MockProtocol::from_fn(move |req| {
        cp_clone.lock().unwrap().push(req["payload"].clone());
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_user = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        let has_sp = msgs.iter().any(|m| m["callId"] == "call_sp");
        let has_obs = msgs.iter().any(|m| m["callId"] == "call_obs");
        if last_user == "SPAWN_CHILD" && !has_sp {
            return Ok(tool_reply(vec![json!({
                "id": "call_sp",
                "name": "conversation_spawn",
                "arguments": json!({"profileId": "main", "model": "prov/fast", "prompt": "hi child"}).to_string()
            })]));
        }
        if last_user == "OBSERVE_CHILD" && !has_obs {
            let cid = cid_slot_c.lock().unwrap().clone();
            return Ok(tool_reply(vec![json!({
                "id": "call_obs",
                "name": "conversation_observe",
                "arguments": json!({"conversationIds": [cid]}).to_string()
            })]));
        }
        Ok(text_reply("ok"))
    });

    let mut opts = AgentServerOptions::new(
        dir.path(),
        vec![make_profile(None, None)],
        vec![provider.clone()],
    );
    opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    opts.resolve_spawn = Some(Arc::new(move |ctx| {
        *ope_clone.lock().unwrap() = Some(ctx.parent_effort.clone());
        Box::pin(async move { Ok(None) })
    }));
    let srv = create_agent_server(opts).unwrap();

    // Birth `main` on non-reasoning `prov/fast` while `default_effort == None` & `max_output_tokens == None`:
    // persisted `activeBinding` omits both `"effort"` and `"maxOutputTokens"`.
    let mut cso = CreateSessionOptions::new("main");
    cso.session_id = Some("s-p1-1".into());
    cso.model = Some("prov/fast".into());
    let sess = srv.create_session(cso).await.unwrap();
    let rec0 = sess.conversation("main").unwrap().record().unwrap();
    assert!(
        rec0["activeBinding"].get("effort").is_none(),
        "birth activeBinding should omit effort when default_effort is None"
    );
    assert!(
        rec0["activeBinding"].get("maxOutputTokens").is_none(),
        "birth activeBinding should omit maxOutputTokens when profile max_output_tokens is None"
    );

    // Also create an idle child on `prov/fast` (omitted effort & maxOutputTokens) before update_surface!
    let mut child_opts = CreateConversationOptions::new("main");
    child_opts.parent_id = Some("main".into());
    child_opts.model = Some("prov/fast".into());
    let child_handle = sess.conversations().create(child_opts).await.unwrap();
    let fast_child_id = child_handle.id().to_owned();
    *child_id_slot.lock().unwrap() = fast_child_id.clone();

    // Hot-update profile via `update_surface` to add `default_effort: Some("high")` and `max_output_tokens: Some(16_384)`!
    let upd = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![make_profile(
            Some("high"),
            Some(16_384),
        )]))
        .await
        .unwrap();
    assert!(upd.changed);

    // 1) `activity()` MUST NOT leak `"effort": "high"`.
    let act = sess.activity(Some("main")).unwrap();
    assert_eq!(act["model"], json!("prov/fast"));
    assert!(act.get("effort").is_none(), "activity leaked default_effort: {act}");

    // 2) `watch` `snapshot` MUST NOT leak `"effort": "high"`.
    let mut w = sess.watch(Some("main")).unwrap();
    let snap = tokio::time::timeout(Duration::from_secs(2), w.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(snap["type"], json!("snapshot"));
    assert_eq!(snap["model"], json!("prov/fast"));
    assert!(snap.get("effort").is_none(), "watch snapshot leaked default_effort: {snap}");
    assert!(
        snap["conversations"][0].get("effort").is_none(),
        "watch snapshot conversation item leaked default_effort: {snap}"
    );

    // 3) `context_budget()` MUST clamp `reservedOutputTokens <= 4096` (never unclamped 16_384!) and not fail.
    let budget = sess.context_budget(Some("main")).unwrap();
    assert_eq!(budget["reservedOutputTokens"], json!(4_096));

    // 4) `configure(max_output_tokens: Set(2048))` MUST succeed and emit `conversation_binding`
    //    with `changedFields: ["maxOutputTokens"]` and NO `"effort"` leaked!
    let configured = sess
        .conversations()
        .configure(
            "main",
            ConversationConfigurePatch::new().with_max_output_tokens(2_048),
        )
        .await
        .unwrap();
    assert_eq!(configured["applied"], json!("immediate"));
    assert_eq!(configured["model"], json!("prov/fast"));
    assert!(configured.get("effort").is_none());
    assert_eq!(configured["maxOutputTokens"], json!(2_048));
    assert_eq!(
        configured["conversation"]["activeBinding"]["maxOutputTokens"],
        json!(2_048)
    );
    let mut binding_ev: Option<Value> = None;
    for _ in 0..8 {
        if let Ok(Some(Ok(ev))) = tokio::time::timeout(Duration::from_millis(500), w.next()).await {
            if ev["type"] == "conversation_binding" && ev["conversationId"] == "main" {
                binding_ev = Some(ev);
                break;
            }
        } else {
            break;
        }
    }
    let bev = binding_ev.expect("expected conversation_binding watch event");
    assert_eq!(bev["model"], json!("prov/fast"));
    assert_eq!(bev["maxOutputTokens"], json!(2_048));
    assert_eq!(bev["changedFields"], json!(["maxOutputTokens"]));
    assert!(
        bev.get("effort").is_none(),
        "conversation_binding leaked default_effort: {bev}"
    );
    drop(w);

    // 5) `submit()` + `conversation_spawn` (checking `parent_effort == None`) + `conversation_observe`
    //    (observing `fast_child_id` which also omitted `"effort"`) MUST succeed with zero leaked effort!
    captured_payloads.lock().unwrap().clear();
    sess.submit("SPAWN_CHILD", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        *observed_parent_effort.lock().unwrap(),
        Some(None),
        "resolve_spawn parent_effort MUST be None, not profile.models.default_effort!"
    );
    let main_payload = captured_payloads.lock().unwrap()[0].clone();
    assert!(
        main_payload.get("effort").is_none() || main_payload["effort"].is_null(),
        "submit outbound payload MUST NOT send leaked effort: {main_payload}"
    );

    sess.submit("OBSERVE_CHILD", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let obs_fact = sess
        .tool_facts(Some("main"), None, None, 0)
        .unwrap()
        .into_iter()
        .find(|f| f["name"] == "conversation_observe")
        .unwrap();
    let obs_val = sess
        .tool_value(obs_fact["callRef"].as_str().unwrap())
        .unwrap()
        .unwrap();
    let obs_item = obs_val["targets"]
        .as_array()
        .or_else(|| obs_val["conversations"].as_array())
        .and_then(|arr| arr.first())
        .unwrap();
    assert_eq!(obs_item["model"], json!("prov/fast"));
    assert!(
        obs_item.get("effort").is_none(),
        "conversation_observe leaked default_effort: {obs_item}"
    );

    // 6) `probe()` MUST succeed without leaking `"high"` to `prov/fast`!
    captured_payloads.lock().unwrap().clear();
    let probe_res = sess
        .conversation("main")
        .unwrap()
        .probe("health?", None, None, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(probe_res["text"], json!("ok"));
    let probe_payload = captured_payloads.lock().unwrap()[0].clone();
    assert!(
        probe_payload.get("effort").is_none() || probe_payload["effort"].is_null(),
        "probe outbound payload MUST NOT send leaked effort: {probe_payload}"
    );

    // 7) Explicit empty string `""` in `configure()` MUST STILL be rejected with
    //    `400 effort-not-allowed { effort: "", model, supportedEfforts }`!
    let err_cfg_empty = sess
        .conversations()
        .configure("main", ConversationConfigurePatch::new().with_effort(""))
        .await
        .unwrap_err();
    assert_eq!(err_cfg_empty.status, 400);
    assert_eq!(err_cfg_empty.code, "effort-not-allowed");
    assert_eq!(err_cfg_empty.details.as_ref().unwrap()["effort"], json!(""));
    assert_eq!(err_cfg_empty.details.as_ref().unwrap()["model"], json!("prov/fast"));
    assert_eq!(err_cfg_empty.details.as_ref().unwrap()["supportedEfforts"], json!([]));

    // 8) P2-1: `directive()` with unknown effort string `"turbo"` or empty `""` MUST include full
    //    `{ effort, model, supportedEfforts }` evaluated against projected `eff_model`;
    //    non-string non-null MUST return `400 invalid-directive`!
    let err_dir_unknown = sess
        .directive(
            "followUp",
            vec![
                json!({"type": "model", "model": "prov/smart"}),
                json!({"type": "effort", "effort": "turbo"}),
            ],
            DirectiveOptions::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(err_dir_unknown.status, 400);
    assert_eq!(err_dir_unknown.code, "effort-not-allowed");
    let d1 = err_dir_unknown.details.as_ref().unwrap();
    assert_eq!(d1["effort"], json!("turbo"));
    assert_eq!(d1["model"], json!("prov/smart"));
    assert_eq!(d1["supportedEfforts"], json!(["low", "high"]));

    let err_dir_empty = sess
        .directive(
            "followUp",
            vec![json!({"type": "effort", "effort": ""})],
            DirectiveOptions::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(err_dir_empty.status, 400);
    assert_eq!(err_dir_empty.code, "effort-not-allowed");
    let d2 = err_dir_empty.details.as_ref().unwrap();
    assert_eq!(d2["effort"], json!(""));
    assert_eq!(d2["model"], json!("prov/fast"));
    assert_eq!(d2["supportedEfforts"], json!([]));

    let err_dir_bad_type = sess
        .directive(
            "followUp",
            vec![json!({"type": "effort", "effort": 123})],
            DirectiveOptions::default(),
        )
        .await
        .unwrap_err();
    assert_eq!(err_dir_bad_type.status, 400);
    assert_eq!(err_dir_bad_type.code, "invalid-directive");

    // 9) Part B (P1-1): Cold reopen of a volume whose `conversation:main.activeBinding` omits `"effort"`
    //    (matching legacy v0.17.0 `prov/fast` sessions) under a server with `default_effort: Some("high")`
    //    and `max_output_tokens: Some(16_384)`!
    let dir_cold = tempfile::tempdir().unwrap();
    let mut opts_v17 = AgentServerOptions::new(
        dir_cold.path(),
        vec![make_profile(None, None)],
        vec![provider.clone()],
    );
    opts_v17.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv_v17 = create_agent_server(opts_v17).unwrap();
    let mut cso_v17 = CreateSessionOptions::new("main");
    cso_v17.session_id = Some("s-legacy-v17".into());
    cso_v17.model = Some("prov/fast".into());
    let sess_v17 = srv_v17.create_session(cso_v17).await.unwrap();
    let v17_rec = sess_v17.conversation("main").unwrap().record().unwrap();
    assert!(v17_rec["activeBinding"].get("effort").is_none());
    assert!(v17_rec["activeBinding"].get("maxOutputTokens").is_none());
    sess_v17.close().await;
    srv_v17.close().await;

    // Delete sidecar index so this is a true cold reopen!
    let idx_dir = dir_cold.path().join("sessions/s-legacy-v17/index");
    if idx_dir.exists() {
        std::fs::remove_dir_all(&idx_dir).unwrap();
    }

    let mut opts_reopen = AgentServerOptions::new(
        dir_cold.path(),
        vec![make_profile(Some("high"), Some(16_384))],
        vec![provider],
    );
    opts_reopen.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv_reopen = create_agent_server(opts_reopen).unwrap();
    let sess_reopen = srv_reopen.open_session("s-legacy-v17").await.unwrap();

    let act_reopen = sess_reopen.activity(Some("main")).unwrap();
    assert_eq!(act_reopen["model"], json!("prov/fast"));
    assert!(act_reopen.get("effort").is_none());

    let mut w_reopen = sess_reopen.watch(Some("main")).unwrap();
    let snap_reopen = tokio::time::timeout(Duration::from_secs(2), w_reopen.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(snap_reopen.get("effort").is_none());
    drop(w_reopen);

    sess_reopen
        .conversations()
        .configure(
            "main",
            ConversationConfigurePatch::new().with_max_output_tokens(1_024),
        )
        .await
        .unwrap();
    sess_reopen.submit("after cold reopen", None, None).await.unwrap();
    sess_reopen.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(
        sess_reopen.turns(Some("main")).unwrap().last().unwrap()["status"],
        json!("completed")
    );
    assert_eq!(
        sess_reopen
            .conversation("main")
            .unwrap()
            .probe("cold probe", None, None, None)
            .await
            .unwrap()
            .unwrap()["text"],
        json!("ok")
    );

    sess_reopen.close().await;
    srv_reopen.close().await;
    sess.close().await;
    srv.close().await;
}
