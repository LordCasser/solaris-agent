// 经 include! 共享参考交付层源码(examples/http_server/router.rs):
// `Authenticator`、`create_http_router` 及其依赖类型由此进入本模块作用域。
include!("../examples/http_server/router.rs");

use solaris_agent::*;
use std::{
    path::PathBuf,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::Notify;

#[derive(Default)]
struct Runtime {
    requests: Mutex<Vec<Value>>,
    accesses: Mutex<Vec<Value>>,
    hold: AtomicBool,
    entered: Notify,
    release: Notify,
    deny_dependencies: AtomicBool,
    deny_read: AtomicBool,
    block_read: AtomicBool,
    read_entered: Notify,
    read_release: Notify,
    usage_gate: AtomicBool,
    usage_entered: Arc<Notify>,
    usage_release: Arc<Notify>,
}
#[async_trait]
impl Handler for Runtime {}
#[async_trait]
impl Authorizer for Runtime {
    async fn authorize(&self, access: Value) -> Authorization {
        self.accesses.lock().unwrap().push(access.clone());
        if access["action"] == "read" {
            if self.block_read.swap(false, Ordering::SeqCst) {
                self.read_entered.notify_one();
                self.read_release.notified().await;
            }
            if self.deny_read.load(Ordering::SeqCst)
                || self.deny_dependencies.load(Ordering::SeqCst)
                    && (access["model"].is_string()
                        || access["sources"].as_array().is_some_and(|s| !s.is_empty())
                        || !access["tool"].is_null())
            {
                return Authorization::Denied;
            }
        }
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for Runtime {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("secret".into())
    }
}
#[async_trait]
impl Authenticator for Runtime {
    async fn authenticate(&self, _: axum::http::HeaderMap) -> Result<Option<Value>> {
        Ok(Some(owner()))
    }
}
#[async_trait]
impl Protocol for Runtime {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        self.requests.lock().unwrap().push(request);
        if self.hold.load(Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if self.usage_gate.load(Ordering::SeqCst) {
            let entered = self.usage_entered.clone();
            let release = self.usage_release.clone();
            return Ok(Box::pin(async_stream::stream! {
                yield Ok(json!({"type":"usage","usage":{"input":100,"output":20,"cacheRead":90},"finalFields":["input","output"]}));
                entered.notify_one();release.notified().await;
                yield Ok(json!({"type":"usage","usage":{"cacheRead":95},"finalFields":["cacheRead"]}));
                yield Ok(json!({"type":"result","text":"answer","stop":"stop"}));
            }));
        }
        Ok(Box::pin(futures_util::stream::iter(vec![Ok(
            json!({"type":"result","text":"answer","stop":"stop","usage":{"input":100,"output":20,"cacheRead":90},"finalFields":["input","output","cacheRead"]}),
        )])))
    }
}
fn owner() -> Value {
    json!({"namespace":"test","id":"owner","scope":"test"})
}
fn folder() -> PathBuf {
    std::env::temp_dir().join(format!("solaris-model-key-{}", uuid::Uuid::new_v4()))
}
struct Script(Vec<Result<Value>>);
#[async_trait]
impl Protocol for Script {
    async fn stream(&self, _: Value) -> Result<ModelStream> {
        Ok(Box::pin(futures_util::stream::iter(self.0.clone())))
    }
}
#[derive(Default)]
struct LoopUsage {
    references: Mutex<Vec<String>>,
    second_done: Notify,
}
#[async_trait]
impl Handler for LoopUsage {
    async fn advance(&self, _: Value, ctx: WorkflowContext) -> Result<()> {
        if self.references.lock().unwrap().len() >= 2 {
            let mut signal = ctx.signal.clone();
            let _ = signal.changed().await;
            return Ok(());
        }
        let role = if self.references.lock().unwrap().is_empty() {
            "first"
        } else {
            "second"
        };
        let result = ctx.investigate("scan", role, "work", None).await?;
        if result["status"] == "completed" {
            self.references
                .lock()
                .unwrap()
                .push(result["ref"].as_str().unwrap().to_owned());
            ctx.finish("done").await?;
            if self.references.lock().unwrap().len() == 2 {
                self.second_done.notify_one();
            }
        }
        Ok(())
    }
}
fn options(path: &PathBuf, rt: Arc<Runtime>) -> ServerOptions {
    let channels: Vec<_> = [("a", "a/analysis"), ("alias", "a/alias"), ("b", "b/org/model")].into_iter().map(|(name, model)| {
        define_generation_channel(json!({"name":name,"version":"1","generate":{"model":model,"instructions":"Generate","sampling":{"maxOutputTokens":64}}}), rt.clone()).unwrap()
    }).collect();
    let models = |ids: &[&str]| {
        ids.iter().map(|id| json!({"id":id,"wireModelId":"same-wire","contextTokens":8192,"maxOutputTokens":128})).collect::<Vec<_>>()
    };
    let providers = [("a", models(&["analysis", "alias"])), ("b", models(&["org/model"]))].into_iter().map(|(id, models)| json!({"id":id,"type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":models})).collect();
    let mut options = ServerOptions::new(
        path.clone(),
        channels.clone(),
        providers,
        channels
            .iter()
            .map(|channel| {
                (
                    channel.config["name"].as_str().unwrap().to_owned(),
                    "a".repeat(64),
                )
            })
            .collect(),
        rt.clone(),
        rt.clone(),
    );
    options.protocol = rt;
    options
}

#[tokio::test]
async fn selected_keys_remain_distinct_when_wire_models_match() {
    let path = folder();
    let rt = Arc::new(Runtime::default());
    let server = AgentServer::create(options(&path, rt.clone()))
        .await
        .unwrap();
    for (channel, selected) in [
        ("a", "a/analysis"),
        ("alias", "a/alias"),
        ("b", "b/org/model"),
    ] {
        let id = uuid::Uuid::new_v4().to_string();
        let session = server
            .create_session(channel, &id, owner(), None)
            .await
            .unwrap();
        let submission = session
            .submit("q", json!("input"), InputOptions::default())
            .await
            .unwrap();
        assert_eq!(submission.wait().await.unwrap()["status"], "completed");
        assert_eq!(
            session
                .submit("q", json!("input"), InputOptions::default())
                .await
                .unwrap()
                .wait()
                .await
                .unwrap()["status"],
            "completed"
        );
        let rows = std::fs::read_to_string(
            path.join(channel)
                .join("sessions")
                .join(id)
                .join("main.jsonl"),
        )
        .unwrap();
        let request = rows
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .flat_map(|row| row["changes"].as_array().unwrap().clone())
            .find(|change| {
                change["value"]["requestRef"].is_string()
                    && change["id"].as_str().unwrap().starts_with("request:")
            })
            .unwrap()["value"]
            .clone();
        assert_eq!(request["model"], selected);
        assert_eq!(request["payload"]["model"], "same-wire");
        let usage = session.usage(UsageOptions::default()).await.unwrap();
        assert_eq!(usage["totals"]["tokens"]["total"], 120);
        assert_eq!(usage["byModel"][0]["model"], selected);
    }
    assert_eq!(rt.requests.lock().unwrap().len(), 3);
    assert!(
        rt.requests
            .lock()
            .unwrap()
            .iter()
            .all(|request| request["payload"]["model"] == "same-wire"
                && request.get("endpoint").is_none())
    );
    let models: std::collections::BTreeSet<_> = rt
        .accesses
        .lock()
        .unwrap()
        .iter()
        .filter(|a| a["action"] == "execute")
        .filter_map(|a| a["model"].as_str().map(String::from))
        .collect();
    assert_eq!(
        models,
        ["a/analysis", "a/alias", "b/org/model"]
            .map(String::from)
            .into_iter()
            .collect()
    );
    server.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn catalog_rejects_inexact_keys_duplicates_and_provider_slashes() {
    for model in [
        json!("analysis"),
        json!("/analysis"),
        json!("a/"),
        json!({"endpoint":"a","modelId":"analysis"}),
    ] {
        assert!(define_generation_channel(json!({"name":"bad","version":"1","generate":{"model":model,"instructions":"Generate","sampling":{"maxOutputTokens":64}}}), Arc::new(Runtime::default())).is_err());
    }
    for case in [
        "duplicate-provider",
        "duplicate-model",
        "provider-slash",
        "case",
        "bare-wire",
    ] {
        let path = folder();
        let mut config = options(&path, Arc::new(Runtime::default()));
        match case {
            "duplicate-provider" => config.providers.push(config.providers[0].clone()),
            "duplicate-model" => { let model = config.providers[0]["models"][0].clone(); config.providers[0]["models"].as_array_mut().unwrap().push(model); }
            "provider-slash" => config.providers[0]["id"] = json!("a/extra"),
            _ => config.channels = vec![define_generation_channel(json!({"name":"bad","version":"1","generate":{"model":if case=="case" {"A/analysis"} else {"a/same-wire"},"instructions":"Generate","sampling":{"maxOutputTokens":64}}}), Arc::new(Runtime::default())).unwrap()],
        }
        assert!(AgentServer::create(config).await.is_err(), "{case}");
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[tokio::test]
async fn changing_wire_mapping_blocks_recovery_of_the_frozen_request() {
    let path = folder();
    let rt = Arc::new(Runtime::default());
    rt.hold.store(true, Ordering::SeqCst);
    let server = AgentServer::create(options(&path, rt.clone()))
        .await
        .unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("a", &id, owner(), None)
        .await
        .unwrap();
    session
        .submit("q", json!("input"), InputOptions::default())
        .await
        .unwrap();
    rt.entered.notified().await;
    server.close().await.unwrap();
    let mut config = options(&path, rt.clone());
    config.providers[0]["models"][0]["wireModelId"] = json!("changed-wire");
    let reopened = AgentServer::create(config).await.unwrap();
    let session = reopened.open_session("a", &id, owner()).await.unwrap();
    session.resume().await.unwrap();
    assert_eq!(
        session.find_input("q").await.unwrap().unwrap()["status"],
        "blocked"
    );
    assert_eq!(rt.requests.lock().unwrap().len(), 1);
    reopened.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn base_usage_read_survives_missing_execution_configuration_and_http_scope_errors() {
    let path = folder();
    let rt = Arc::new(Runtime::default());
    let server = AgentServer::create(options(&path, rt.clone()))
        .await
        .unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("a", &id, owner(), None)
        .await
        .unwrap();
    session
        .submit("q", json!("input"), InputOptions::default())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let expected = session.usage(UsageOptions::default()).await.unwrap();
    server.close().await.unwrap();
    let mut config = options(&path, rt.clone());
    config.channels.clear();
    config.providers.clear();
    config.implementation_hashes.clear();
    rt.deny_dependencies.store(true, Ordering::SeqCst);
    let server = AgentServer::create(config).await.unwrap();
    let session = server.open_session("a", &id, owner()).await.unwrap();
    assert_eq!(
        session.usage(UsageOptions::default()).await.unwrap(),
        expected
    );
    assert_eq!(session.view().await.unwrap_err().code, "forbidden");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let http = tokio::spawn(
        axum::serve(listener, create_http_router(server.clone(), rt.clone())).into_future(),
    );
    let url = format!("http://{addr}/channels/a/sessions/{id}/usage");
    let client = reqwest::Client::new();
    assert_eq!(
        client
            .get(&url)
            .send()
            .await
            .unwrap()
            .json::<Value>()
            .await
            .unwrap(),
        expected
    );
    for query in [
        "investigationRef=conversation:scan",
        "from=0",
        "branch=main",
        "groupBy=model",
        "requestId=q&requestId=q",
        "requestId=",
    ] {
        let response = client.get(format!("{url}?{query}")).send().await.unwrap();
        assert_eq!(response.status(), 400);
        assert_eq!(
            response.json::<Value>().await.unwrap()["error"]["code"],
            "invalid-usage-scope"
        );
    }
    let response = client
        .get(format!("{url}?requestId=missing"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 404);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["code"],
        "usage-scope-not-found"
    );
    assert_eq!(rt.requests.lock().unwrap().len(), 1);
    http.abort();
    server.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn usage_snapshot_is_fixed_before_authorization_and_rechecked_before_delivery() {
    let path = folder();
    let rt = Arc::new(Runtime::default());
    rt.usage_gate.store(true, Ordering::SeqCst);
    let server = AgentServer::create(options(&path, rt.clone()))
        .await
        .unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("a", &id, owner(), None)
        .await
        .unwrap();
    let input = session
        .submit("q", json!("input"), InputOptions::default())
        .await
        .unwrap();
    rt.usage_entered.notified().await;
    let before = session.usage(UsageOptions::default()).await.unwrap();
    rt.block_read.store(true, Ordering::SeqCst);
    let pending = tokio::spawn({
        let session = session.clone();
        async move { session.usage(UsageOptions::default()).await }
    });
    rt.read_entered.notified().await;
    rt.usage_release.notify_one();
    input.wait().await.unwrap();
    rt.read_release.notify_one();
    let frozen = pending.await.unwrap().unwrap();
    assert_eq!(frozen, before);
    let current = session.usage(UsageOptions::default()).await.unwrap();
    assert_eq!(current["totals"]["tokens"]["cacheRead"]["observed"], 95);
    assert!(current["snapshot"]["commitSeq"].as_u64() > before["snapshot"]["commitSeq"].as_u64());
    rt.block_read.store(true, Ordering::SeqCst);
    let pending = tokio::spawn({
        let session = session.clone();
        async move { session.usage(UsageOptions::default()).await }
    });
    rt.read_entered.notified().await;
    rt.deny_read.store(true, Ordering::SeqCst);
    rt.read_release.notify_one();
    assert_eq!(pending.await.unwrap().unwrap_err().code, "forbidden");
    rt.deny_read.store(false, Ordering::SeqCst);
    rt.block_read.store(true, Ordering::SeqCst);
    let pending = tokio::spawn({
        let session = session.clone();
        async move { session.usage(UsageOptions::default()).await }
    });
    rt.read_entered.notified().await;
    session.close().await;
    rt.read_release.notify_one();
    assert_eq!(pending.await.unwrap().unwrap_err().status, 503);
    server.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn rejected_usage_events_and_stream_failures_keep_committed_confirmation() {
    for broken in [false, true] {
        let path = folder();
        let rt = Arc::new(Runtime::default());
        let mut config = options(&path, rt);
        let first = if broken {
            json!({"type":"usage","usage":{"input":100,"cacheRead":90},"finalFields":["input","cacheRead"]})
        } else {
            json!({"type":"usage","usage":{"input":100,"output":10},"finalFields":["input","output"]})
        };
        let next = if broken {
            Err(Error::model("transport", false))
        } else {
            Ok(
                json!({"type":"usage","usage":{"output":11,"cacheWrite":5},"finalFields":["output","cacheWrite"]}),
            )
        };
        config.protocol = Arc::new(Script(vec![
            Ok(first),
            next,
            Ok(json!({"type":"result","text":"unreachable","stop":"stop"})),
        ]));
        let server = AgentServer::create(config).await.unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let session = server
            .create_session("a", &id, owner(), None)
            .await
            .unwrap();
        let result = session
            .submit("q", json!("input"), InputOptions::default())
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(result["status"], "failed");
        assert_eq!(
            result["code"],
            if broken { "transport" } else { "invalid-usage" }
        );
        let usage = session.usage(UsageOptions::default()).await.unwrap();
        assert_eq!(usage["totals"]["attempts"], 1);
        assert!(usage["totals"]["tokens"]["cacheWrite"]["observed"].is_null());
        if broken {
            assert!(usage["totals"]["tokens"]["total"].is_null());
            assert_eq!(usage["totals"]["cache"]["hitRate"], 0.9);
        } else {
            assert_eq!(usage["totals"]["tokens"]["total"], 110);
        }
        server.close().await.unwrap();
        let mut config = options(&path, Arc::new(Runtime::default()));
        config.channels.clear();
        config.providers.clear();
        config.implementation_hashes.clear();
        let reopened = AgentServer::create(config).await.unwrap();
        let session = reopened.open_session("a", &id, owner()).await.unwrap();
        assert_eq!(session.usage(UsageOptions::default()).await.unwrap(), usage);
        reopened.close().await.unwrap();
        std::fs::remove_dir_all(path).unwrap();
    }
}

#[tokio::test]
async fn aggregate_overflow_is_an_http_503_without_changing_attempt_facts() {
    let path = folder();
    let rt = Arc::new(Runtime::default());
    let mut config = options(&path, rt.clone());
    config.protocol = Arc::new(Script(vec![Ok(
        json!({"type":"result","text":"ok","stop":"stop","usage":{"input":9007199254740991_u64,"output":1},"finalFields":["input","output"]}),
    )]));
    let server = AgentServer::create(config).await.unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("a", &id, owner(), None)
        .await
        .unwrap();
    assert_eq!(
        session
            .submit("q", json!("input"), InputOptions::default())
            .await
            .unwrap()
            .wait()
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(
        session
            .usage(UsageOptions::default())
            .await
            .unwrap_err()
            .code,
        "usage-overflow"
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let http =
        tokio::spawn(axum::serve(listener, create_http_router(server.clone(), rt)).into_future());
    let response = reqwest::get(format!("http://{addr}/channels/a/sessions/{id}/usage"))
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    assert_eq!(
        response.json::<Value>().await.unwrap()["error"]["code"],
        "usage-overflow"
    );
    http.abort();
    server.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn real_loop_rounds_preserve_all_usage_and_namespace_the_same_scan_reference() {
    let path = folder();
    let rt = Arc::new(Runtime::default());
    let flow = Arc::new(LoopUsage::default());
    let mut config = options(&path, rt);
    let role = |model: &str| json!({"model":model,"instructions":"Investigate","sampling":{"maxOutputTokens":128},"end":{"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false}});
    config.channels=vec![define_loop_channel(json!({"name":"meter-loop","version":"1","intervalMs":20,"configurations":{"first":role("a/analysis"),"second":role("b/org/model")}}),flow.clone()).unwrap()];
    config.implementation_hashes =
        std::collections::HashMap::from([("meter-loop".to_owned(), "a".repeat(64))]);
    config.protocol = Arc::new(Script(vec![Ok(
        json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"end","name":"end","arguments":"{\"answer\":\"done\"}"}],"usage":{"input":100,"output":10,"cacheRead":90},"finalFields":["input","output","cacheRead"]}),
    )]));
    let server = AgentServer::create(config).await.unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let session = server
        .create_session("meter-loop", &id, owner(), None)
        .await
        .unwrap();
    let first = session
        .submit("start", json!("work"), InputOptions::default())
        .await
        .unwrap();
    assert_eq!(first.wait().await.unwrap()["status"], "completed");
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        flow.second_done.notified(),
    )
    .await
    .unwrap();
    session.cancel(CancelOptions::default()).await.unwrap();
    let inputs = session.list_inputs(10, None).await.unwrap();
    let inputs = inputs["items"].as_array().unwrap();
    let scheduled = inputs
        .iter()
        .find(|input| input["source"] == "schedule")
        .unwrap()["requestId"]
        .as_str()
        .unwrap();
    let refs = flow.references.lock().unwrap().clone();
    assert_eq!(refs.len(), 2);
    assert_ne!(refs[0], refs[1]);
    let usage = session.usage(UsageOptions::default()).await.unwrap();
    assert_eq!(usage["totals"]["attempts"], 2);
    assert_eq!(usage["totals"]["tokens"]["total"], 220);
    for (request, reference, model) in [
        ("start", &refs[0], "a/analysis"),
        (scheduled, &refs[1], "b/org/model"),
    ] {
        let input = session
            .usage(UsageOptions {
                request_id: Some(request.into()),
                investigation_ref: None,
            })
            .await
            .unwrap();
        let child = session
            .usage(UsageOptions {
                request_id: Some(request.into()),
                investigation_ref: Some(reference.clone()),
            })
            .await
            .unwrap();
        assert_eq!(input["totals"]["attempts"], 1);
        assert_eq!(child["totals"], input["totals"]);
        assert_eq!(child["byModel"][0]["model"], model);
    }
    assert_eq!(
        session
            .usage(UsageOptions {
                request_id: Some("start".into()),
                investigation_ref: Some(refs[1].clone())
            })
            .await
            .unwrap_err()
            .code,
        "usage-scope-not-found"
    );
    server.close().await.unwrap();
    let mut config = options(&path, Arc::new(Runtime::default()));
    config.channels.clear();
    config.providers.clear();
    config.implementation_hashes.clear();
    let cold = AgentServer::create(config).await.unwrap();
    let session = cold.open_session("meter-loop", &id, owner()).await.unwrap();
    assert_eq!(session.usage(UsageOptions::default()).await.unwrap(), usage);
    cold.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}
