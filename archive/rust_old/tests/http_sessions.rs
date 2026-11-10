// 经 include! 共享参考交付层源码(examples/http_server/router.rs):
// `Authenticator`、`create_http_router` 及其依赖类型由此进入本模块作用域。
include!("../examples/http_server/router.rs");

use std::{
    future::Future,
    path::PathBuf,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};

use async_stream::stream;
use axum::serve;
use solaris_agent::{
    Authorization, Authorizer, CredentialResolver, Handler, ModelStream, Protocol, ServerOptions,
    define_generation_channel,
};
use tokio::{net::TcpListener, sync::Notify};
use uuid::Uuid;

const OWNER: &str = r#"{"namespace":"test","id":"owner","scope":"team"}"#;
const PRIVATE: &str = "private-answer-marker";
const LIMIT: Duration = Duration::from_secs(3);

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("HTTP session test timed out")
}

struct Controls {
    current_id: std::sync::Mutex<String>,
    readable: AtomicBool,
    configure_only: AtomicBool,
    auth_calls: AtomicUsize,
    flip_after_first: AtomicBool,
}
impl Controls {
    fn new() -> Self {
        Self {
            current_id: std::sync::Mutex::new("owner".into()),
            readable: AtomicBool::new(true),
            configure_only: AtomicBool::new(false),
            auth_calls: AtomicUsize::new(0),
            flip_after_first: AtomicBool::new(false),
        }
    }
}

struct Auth(Arc<Controls>);
#[async_trait]
impl Authenticator for Auth {
    async fn authenticate(&self, headers: HeaderMap) -> Result<Option<Value>> {
        if headers.get("authorization").and_then(|v| v.to_str().ok()) != Some("Bearer token") {
            return Ok(None);
        }
        let count = self.0.auth_calls.fetch_add(1, Ordering::SeqCst);
        let id = if self.0.flip_after_first.load(Ordering::SeqCst) && count >= 1 {
            "different".to_owned()
        } else {
            self.0.current_id.lock().unwrap().clone()
        };
        Ok(Some(json!({"namespace":"test","id":id,"scope":"team"})))
    }
}

struct Policy(Arc<Controls>);
#[async_trait]
impl Authorizer for Policy {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "read" && self.0.configure_only.load(Ordering::SeqCst) {
            return Authorization::Denied;
        }
        if access["action"] == "read"
            && access["sources"]
                .as_array()
                .is_some_and(|items| items.contains(&json!("materials")))
            && !self.0.readable.load(Ordering::SeqCst)
        {
            Authorization::Denied
        } else {
            Authorization::Allowed
        }
    }
}
#[async_trait]
impl CredentialResolver for Policy {
    async fn resolve(&self, _principal: Value, _reference: &str) -> Result<String> {
        Ok("test-secret".into())
    }
}

struct HeldProtocol {
    entered: Arc<Notify>,
    release: Arc<Notify>,
    calls: Arc<AtomicUsize>,
}
#[async_trait]
impl Protocol for HeldProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.entered.notify_one();
        let release = self.release.clone();
        Ok(Box::pin(
            stream! {release.notified().await;yield Ok(json!({"type":"result","text":PRIVATE,"stop":"stop"}));},
        ) as ModelStream)
    }
}

struct Harness {
    base: String,
    core: AgentServer,
    data_dir: PathBuf,
    controls: Arc<Controls>,
    task: tokio::task::JoinHandle<()>,
}
impl Harness {
    async fn close(self) {
        self.task.abort();
        let _ = self.task.await;
        within(self.core.close()).await.unwrap();
        let _ = std::fs::remove_dir_all(self.data_dir);
    }
}

fn channel() -> solaris_agent::Channel {
    define_generation_channel(json!({"name":"text","version":"1","knowledge":[{"source":"materials","text":"private knowledge"}],"generate":{"model":"model/text","instructions":"Answer from the supplied material.","sampling":{"maxOutputTokens":50}},"configuration":{"conversations":{"generate":{"instructions":{"short":{"label":"Short","value":"Answer briefly."}}}}}}),Arc::new(OutputHandler)).unwrap()
}
struct OutputHandler;
#[async_trait]
impl Handler for OutputHandler {
    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        Ok(json!({"text":text}))
    }
}

#[tokio::test]
async fn http_session_metadata_is_atomic_and_delete_is_empty_and_reusable() {
    let harness = harness(None).await;
    let client = reqwest::Client::new();
    let path = format!(
        "{}/channels/text/sessions/55555555-5555-4555-8555-555555555555",
        harness.base
    );
    let created = client
        .put(&path)
        .bearer_auth("token")
        .json(&json!({"metadata":{"businessId":"same","label":"first"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    assert_eq!(
        created.json::<Value>().await.unwrap()["metadata"]["label"],
        "first"
    );

    let retried = client
        .put(&path)
        .bearer_auth("token")
        .json(&json!({"metadata":{"businessId":"other","label":"second"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(retried.status(), 200);
    assert_eq!(
        retried.json::<Value>().await.unwrap()["metadata"]["label"],
        "first"
    );

    let invalid = client
        .put(&path)
        .bearer_auth("token")
        .json(&json!({"metadata":null}))
        .send()
        .await
        .unwrap();
    assert_eq!(invalid.status(), 400);
    assert_eq!(
        invalid.json::<Value>().await.unwrap()["error"]["code"],
        "invalid-metadata"
    );

    harness
        .controls
        .configure_only
        .store(true, Ordering::SeqCst);
    let deleted = client
        .delete(&path)
        .bearer_auth("token")
        .send()
        .await
        .unwrap();
    assert_eq!(deleted.status(), 204);
    assert_eq!(
        deleted.headers()[reqwest::header::CACHE_CONTROL],
        "no-store"
    );
    assert!(deleted.bytes().await.unwrap().is_empty());
    harness
        .controls
        .configure_only
        .store(false, Ordering::SeqCst);
    let missing = client.get(&path).bearer_auth("token").send().await.unwrap();
    assert_eq!(missing.status(), 404);
    assert_eq!(
        missing.json::<Value>().await.unwrap()["error"]["code"],
        "session-not-found"
    );

    let recreated = client
        .put(&path)
        .bearer_auth("token")
        .json(&json!({"metadata":{"businessId":"same","label":"new"}}))
        .send()
        .await
        .unwrap();
    assert_eq!(recreated.status(), 201);
    assert_eq!(
        recreated.json::<Value>().await.unwrap()["metadata"]["label"],
        "new"
    );

    let wrong_method = client
        .patch(&path)
        .bearer_auth("token")
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_method.status(), 405);
    assert_eq!(
        wrong_method.headers()[reqwest::header::ALLOW],
        "GET, PUT, DELETE"
    );
    harness.close().await;
}

async fn harness(held: Option<(Arc<Notify>, Arc<Notify>, Arc<AtomicUsize>)>) -> Harness {
    let controls = Arc::new(Controls::new());
    let policy = Arc::new(Policy(controls.clone()));
    let mut options = ServerOptions::new(
        PathBuf::from(std::env::temp_dir())
            .join(format!("solaris-http-session-{}", Uuid::new_v4())),
        vec![channel()],
        vec![
            json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":4096,"maxOutputTokens":100} ]}),
        ],
        std::collections::HashMap::from([(
            channel().config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        policy.clone(),
        policy,
    );
    options.protocol = if let Some((entered, release, calls)) = held {
        Arc::new(HeldProtocol {
            entered,
            release,
            calls,
        })
    } else {
        Arc::new(ImmediateProtocol)
    };
    let data_dir = options.data_dir.clone();
    let core = within(AgentServer::create(options)).await.unwrap();
    let router = create_http_router(core.clone(), Arc::new(Auth(controls.clone())));
    let listener = within(TcpListener::bind("127.0.0.1:0")).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let _ = serve(listener, router).await;
    });
    Harness {
        base: format!("http://{addr}"),
        core,
        data_dir,
        controls,
        task,
    }
}
struct ImmediateProtocol;
#[async_trait]
impl Protocol for ImmediateProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream> {
        Ok(Box::pin(futures_util::stream::iter(vec![Ok(
            json!({"type":"result","text":PRIVATE,"stop":"stop"}),
        )])) as ModelStream)
    }
}

struct DetailedFailure;
#[async_trait]
impl Protocol for DetailedFailure {
    async fn stream(&self, _request: Value) -> Result<ModelStream> {
        Err(solaris_agent::Error::new("fixture-rejected", 502)
            .with_details(json!({"constraint":"fixture","callRef":"call-a"})))
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder().build().unwrap()
}
fn session_route(base: &str, sid: &str) -> String {
    format!("{base}/channels/text/sessions/{sid}")
}
async fn make_session(client: &reqwest::Client, base: &str, sid: &str) -> reqwest::Response {
    client
        .put(session_route(base, sid))
        .bearer_auth("token")
        .json(&json!({}))
        .send()
        .await
        .unwrap()
}
async fn submit(client: &reqwest::Client, path: &str) -> reqwest::Response {
    client
        .post(format!("{path}/inputs"))
        .bearer_auth("token")
        .json(&json!({"requestId":"q","content":"hello"}))
        .send()
        .await
        .unwrap()
}
async fn wait_event(response: &mut reqwest::Response, needle: &str) -> Vec<u8> {
    let mut all = Vec::new();
    loop {
        let chunk = within(response.chunk())
            .await
            .unwrap()
            .expect("SSE ended before expected event");
        all.extend_from_slice(&chunk);
        if all
            .windows(needle.len())
            .any(|window| window == needle.as_bytes())
        {
            return all;
        }
    }
}
async fn read_until_closed(response: &mut reqwest::Response) -> (Vec<u8>, bool) {
    let mut all = Vec::new();
    loop {
        match within(response.chunk()).await {
            Ok(Some(chunk)) => all.extend_from_slice(&chunk),
            Ok(None) | Err(_) => return (all, true),
        }
    }
}

#[tokio::test]
async fn session_routes_return_created_accepted_duplicate_ok_and_location() {
    let h = harness(None).await;
    let c = client();
    let sid = Uuid::new_v4().to_string();
    let path = session_route(&h.base, &sid);
    let created = make_session(&c, &h.base, &sid).await;
    assert_eq!(created.status(), 201);
    let path_only = format!("/channels/text/sessions/{sid}");
    assert_eq!(
        created.headers().get("location").unwrap().to_str().unwrap(),
        path_only
    );
    let repeated = make_session(&c, &h.base, &sid).await;
    assert_eq!(repeated.status(), 200);
    let accepted = submit(&c, &path).await;
    assert_eq!(accepted.status(), 202);
    assert_eq!(
        accepted
            .headers()
            .get("location")
            .unwrap()
            .to_str()
            .unwrap(),
        format!("{path_only}/inputs/q")
    );
    assert_eq!(
        accepted.json::<Value>().await.unwrap()["status"],
        "accepted"
    );
    let duplicate = c
        .post(format!("{path}/inputs"))
        .bearer_auth("token")
        .json(&json!({"requestId":"q","content":"changed"}))
        .send()
        .await
        .unwrap();
    assert_eq!(duplicate.status(), 200);
    assert_eq!(duplicate.json::<Value>().await.unwrap()["requestId"], "q");
    let handle = within(
        h.core
            .open_session("text", &sid, serde_json::from_str(OWNER).unwrap()),
    )
    .await
    .unwrap();
    assert_eq!(
        within(handle.submission("q").wait()).await.unwrap()["status"],
        "completed"
    );
    let request_ref = handle.activity(None).await.unwrap()["requests"][0]["requestRef"]
        .as_str()
        .unwrap()
        .to_owned();
    let context = c
        .get(format!("{path}/context?requestRef={request_ref}"))
        .bearer_auth("token")
        .send()
        .await
        .unwrap();
    assert_eq!(context.status(), 200);
    let context = context.json::<Value>().await.unwrap();
    assert_eq!(context["sessionId"], sid);
    assert_eq!(context["requestRef"], request_ref);
    assert_eq!(context["contextTokens"], 4096);
    assert_eq!(context["reservedOutputTokens"], 50);
    for invalid in [
        format!("{path}/context"),
        format!("{path}/context?requestRef="),
        format!("{path}/context?requestRef={request_ref}&requestRef={request_ref}"),
        format!("{path}/context?requestRef={request_ref}&extra=x"),
    ] {
        let response = c.get(invalid).bearer_auth("token").send().await.unwrap();
        assert_eq!(response.status(), 400);
        assert_eq!(
            response.json::<Value>().await.unwrap()["error"]["code"],
            "invalid-context-scope"
        );
    }
    h.close().await;
}

#[tokio::test]
async fn configuration_put_requires_configure_without_requiring_read() {
    let h = harness(None).await;
    let c = client();
    let sid = Uuid::new_v4().to_string();
    assert_eq!(make_session(&c, &h.base, &sid).await.status(), 201);
    h.controls.configure_only.store(true, Ordering::SeqCst);
    let path = format!("{}/configuration", session_route(&h.base, &sid));
    for response in [
        c.get(format!("{path}?unexpected=value"))
            .bearer_auth("token")
            .send()
            .await
            .unwrap(),
        c.put(format!("{path}?unexpected=value"))
            .bearer_auth("token")
            .json(&json!({"values":{}}))
            .send()
            .await
            .unwrap(),
    ] {
        assert_eq!(response.status(), 400);
        assert_eq!(
            response.json::<Value>().await.unwrap()["error"]["code"],
            "invalid-configuration"
        );
    }
    assert_eq!(
        c.get(&path)
            .bearer_auth("token")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    let updated = c
        .put(&path)
        .bearer_auth("token")
        .json(&json!({"values":{"conversations":{"generate":{"instructions":"short"}}}}))
        .send()
        .await
        .unwrap();
    assert_eq!(updated.status(), 200);
    assert_eq!(
        updated.json::<Value>().await.unwrap()["values"]["conversations"]["generate"]["instructions"],
        "short"
    );
    h.close().await;
}

#[tokio::test]
async fn disconnecting_sse_observer_does_not_cancel_generation() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let h = harness(Some((entered.clone(), release.clone(), calls))).await;
    let c = client();
    let sid = Uuid::new_v4().to_string();
    let path = session_route(&h.base, &sid);
    assert_eq!(make_session(&c, &h.base, &sid).await.status(), 201);
    assert_eq!(submit(&c, &path).await.status(), 202);
    within(entered.notified()).await;
    let mut response = c
        .get(format!("{path}/inputs/q/events"))
        .bearer_auth("token")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert!(
        String::from_utf8_lossy(&wait_event(&mut response, "event: snapshot").await)
            .contains("event: snapshot")
    );
    drop(response);
    release.notify_one();
    let handle = within(
        h.core
            .open_session("text", &sid, serde_json::from_str(OWNER).unwrap()),
    )
    .await
    .unwrap();
    assert_eq!(
        within(handle.submission("q").wait()).await.unwrap(),
        json!({"status":"completed","output":{"text":PRIVATE}})
    );
    h.close().await;
}

async fn assert_revocation_closes_sse(identity: bool) {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let h = harness(Some((
        entered.clone(),
        release.clone(),
        Arc::new(AtomicUsize::new(0)),
    )))
    .await;
    let c = client();
    let sid = Uuid::new_v4().to_string();
    let path = session_route(&h.base, &sid);
    assert_eq!(make_session(&c, &h.base, &sid).await.status(), 201);
    assert_eq!(submit(&c, &path).await.status(), 202);
    within(entered.notified()).await;
    let mut response = c
        .get(format!("{path}/inputs/q/events"))
        .bearer_auth("token")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let first = wait_event(&mut response, "event: snapshot").await;
    assert!(String::from_utf8_lossy(&first).contains("event: snapshot"));
    if identity {
        *h.controls.current_id.lock().unwrap() = "different".into();
    } else {
        h.controls.readable.store(false, Ordering::SeqCst);
    }
    release.notify_one();
    let (tail, closed) = read_until_closed(&mut response).await;
    assert!(
        closed,
        "SSE remained open after read authorization was revoked"
    );
    assert!(!String::from_utf8_lossy(&tail).contains(PRIVATE));
    if identity {
        *h.controls.current_id.lock().unwrap() = "owner".into();
    } else {
        h.controls.readable.store(true, Ordering::SeqCst);
    }
    let handle = within(
        h.core
            .open_session("text", &sid, serde_json::from_str(OWNER).unwrap()),
    )
    .await
    .unwrap();
    assert_eq!(
        within(handle.submission("q").wait()).await.unwrap(),
        json!({"status":"completed","output":{"text":PRIVATE}})
    );
    let result = c
        .get(format!("{path}/inputs/q"))
        .bearer_auth("token")
        .send()
        .await
        .unwrap();
    assert_eq!(result.status(), 200);
    assert_eq!(
        result.json::<Value>().await.unwrap()["output"]["text"],
        PRIVATE
    );
    h.close().await;
}

#[tokio::test]
async fn identity_revocation_closes_sse_and_keeps_saved_result_readable_after_reauthorization() {
    assert_revocation_closes_sse(true).await;
}
#[tokio::test]
async fn material_read_revocation_closes_sse_and_keeps_saved_result_readable_after_reauthorization()
{
    assert_revocation_closes_sse(false).await;
}

#[tokio::test]
async fn identity_change_before_first_sse_event_returns_json_forbidden_without_body() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let h = harness(Some((
        entered.clone(),
        release.clone(),
        Arc::new(AtomicUsize::new(0)),
    )))
    .await;
    let c = client();
    let sid = Uuid::new_v4().to_string();
    let path = session_route(&h.base, &sid);
    assert_eq!(make_session(&c, &h.base, &sid).await.status(), 201);
    assert_eq!(submit(&c, &path).await.status(), 202);
    within(entered.notified()).await;
    h.controls.auth_calls.store(0, Ordering::SeqCst);
    h.controls.flip_after_first.store(true, Ordering::SeqCst);
    let response = c
        .get(format!("{path}/inputs/q/events"))
        .bearer_auth("token")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 403);
    let body = response.bytes().await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&body).unwrap(),
        json!({"error":{"code":"forbidden","message":"forbidden"}})
    );
    assert!(!body.windows(PRIVATE.len()).any(|w| w == PRIVATE.as_bytes()));
    h.controls.flip_after_first.store(false, Ordering::SeqCst);
    h.controls.auth_calls.store(0, Ordering::SeqCst);
    release.notify_one();
    let handle = within(
        h.core
            .open_session("text", &sid, serde_json::from_str(OWNER).unwrap()),
    )
    .await
    .unwrap();
    assert_eq!(
        within(handle.submission("q").wait()).await.unwrap(),
        json!({"status":"completed","output":{"text":PRIVATE}})
    );
    h.close().await;
}

#[tokio::test]
async fn accepted_error_details_match_sdk_sse_http_and_cold_input_read() {
    let controls = Arc::new(Controls::new());
    let policy = Arc::new(Policy(controls.clone()));
    let data_dir = std::env::temp_dir().join(format!("solaris-http-details-{}", Uuid::new_v4()));
    let mut options = ServerOptions::new(
        data_dir.clone(),
        vec![channel()],
        vec![
            json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":4096,"maxOutputTokens":100}]}),
        ],
        std::collections::HashMap::from([(
            channel().config["name"].as_str().unwrap().to_owned(),
            "b".repeat(64),
        )]),
        policy.clone(),
        policy,
    );
    options.protocol = Arc::new(DetailedFailure);
    let core = within(AgentServer::create(options)).await.unwrap();
    let router = create_http_router(core.clone(), Arc::new(Auth(controls)));
    let listener = within(TcpListener::bind("127.0.0.1:0")).await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let _ = serve(listener, router).await;
    });
    let base = format!("http://{addr}");
    let client = client();
    let sid = Uuid::new_v4().to_string();
    let path = session_route(&base, &sid);
    assert_eq!(make_session(&client, &base, &sid).await.status(), 201);
    assert_eq!(submit(&client, &path).await.status(), 202);

    let mut events = client
        .get(format!("{path}/inputs/q/events"))
        .bearer_auth("token")
        .send()
        .await
        .unwrap();
    let event_bytes = wait_event(&mut events, "event: result").await;
    let event_data = event_bytes
        .split(|byte| *byte == b'\n')
        .filter_map(|line| {
            line.strip_prefix(b"data: ")
                .and_then(|line| serde_json::from_slice::<Value>(line).ok())
        })
        .find(|event| event["type"] == "result")
        .unwrap();

    let expected = json!({"code":"fixture-rejected","message":"fixture-rejected","details":{"constraint":"fixture","callRef":"call-a"}});
    assert_eq!(event_data["input"]["error"], expected);

    let http_input = client
        .get(format!("{path}/inputs/q"))
        .bearer_auth("token")
        .send()
        .await
        .unwrap()
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(http_input["error"], expected);
    let session = within(core.open_session("text", &sid, serde_json::from_str(OWNER).unwrap()))
        .await
        .unwrap();
    assert_eq!(
        within(session.submission("q").wait()).await.unwrap(),
        json!({"status":"failed","code":"fixture-rejected","details":{"constraint":"fixture","callRef":"call-a"}})
    );
    within(session.cancel(solaris_agent::CancelOptions::default()))
        .await
        .unwrap();
    assert_eq!(
        within(session.find_input("q")).await.unwrap().unwrap()["error"],
        expected
    );

    task.abort();
    let _ = task.await;
    within(core.close()).await.unwrap();

    let policy = Arc::new(Policy(Arc::new(Controls::new())));
    let mut options = ServerOptions::new(
        data_dir.clone(),
        vec![channel()],
        vec![
            json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":4096,"maxOutputTokens":100}]}),
        ],
        std::collections::HashMap::from([(
            channel().config["name"].as_str().unwrap().to_owned(),
            "b".repeat(64),
        )]),
        policy.clone(),
        policy,
    );
    options.protocol = Arc::new(DetailedFailure);
    let reopened = within(AgentServer::create(options)).await.unwrap();
    let cold = within(reopened.open_session("text", &sid, serde_json::from_str(OWNER).unwrap()))
        .await
        .unwrap();
    assert_eq!(
        within(cold.find_input("q")).await.unwrap().unwrap()["error"],
        expected
    );
    within(reopened.close()).await.unwrap();
    let _ = std::fs::remove_dir_all(data_dir);
}
