use async_trait::async_trait;
use futures_util::{StreamExt, stream};
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CancelOptions, CredentialResolver, Handler,
    InputOptions, ModelStream, Protocol, Result, ServerOptions, WorkflowContext,
    define_generation_channel, define_loop_channel,
};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::Notify;
use uuid::Uuid;

const OWNER: &str = r#"{"namespace":"metadata-test","id":"owner","scope":"team"}"#;
const HASH: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

struct Controls {
    gate_delete: AtomicBool,
    gate_execute: AtomicBool,
    deny_read: AtomicBool,
    delete_entered: Notify,
    delete_release: Notify,
    execute_entered: Notify,
    execute_release: Notify,
}
impl Controls {
    fn new() -> Self {
        Self {
            gate_delete: AtomicBool::new(false),
            gate_execute: AtomicBool::new(false),
            deny_read: AtomicBool::new(false),
            delete_entered: Notify::new(),
            delete_release: Notify::new(),
            execute_entered: Notify::new(),
            execute_release: Notify::new(),
        }
    }
}
struct Policy(Arc<Controls>);
#[async_trait]
impl Authorizer for Policy {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["action"] == "read" && self.0.deny_read.load(Ordering::SeqCst) {
            return Authorization::Denied;
        }
        if access["action"] == "delete" && self.0.gate_delete.swap(false, Ordering::SeqCst) {
            self.0.delete_entered.notify_one();
            self.0.delete_release.notified().await;
        }
        if access["action"] == "execute" && self.0.gate_execute.swap(false, Ordering::SeqCst) {
            self.0.execute_entered.notify_one();
            self.0.execute_release.notified().await;
        }
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for Policy {
    async fn resolve(&self, _principal: Value, _reference: &str) -> Result<String> {
        Ok("key".into())
    }
}
struct Immediate;
#[async_trait]
impl Protocol for Immediate {
    async fn stream(&self, _request: Value) -> Result<ModelStream> {
        Ok(Box::pin(stream::iter(vec![Ok(
            json!({"type":"result","text":"done","stop":"stop"}),
        )])))
    }
}
struct Held {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}
#[async_trait]
impl Protocol for Held {
    async fn stream(&self, _request: Value) -> Result<ModelStream> {
        let entered = self.entered.clone();
        let release = self.release.clone();
        Ok(Box::pin(async_stream::stream! {
            entered.notify_one();
            release.notified().await;
            yield Ok(json!({"type":"result","text":"done","stop":"stop"}));
        }))
    }
}
struct App;
#[async_trait]
impl Handler for App {}

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-metadata-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
struct LoopApp;
#[async_trait]
impl Handler for LoopApp {
    fn initial(&self, input: Value) -> Result<Value> {
        Ok(input)
    }

    async fn advance(&self, _checkpoint: Value, context: WorkflowContext) -> Result<()> {
        context.finish("done").await
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
fn owner() -> Value {
    serde_json::from_str(OWNER).unwrap()
}
fn channel() -> solaris_agent::Channel {
    define_generation_channel(
        json!({
            "name":"text","version":"1",
            "generate":{"model":"model/text","instructions":"Answer","sampling":{"maxOutputTokens":64}}
        }),
        Arc::new(App),
    )
    .unwrap()
}
fn options(path: PathBuf, controls: Arc<Controls>) -> ServerOptions {
    let channel = channel();
    let mut options = ServerOptions::new(
        path,
        vec![channel],
        vec![json!({
            "id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},
            "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]
        })],
        std::collections::HashMap::from([("text".to_owned(), HASH.to_owned())]),
        Arc::new(Policy(controls)),
        Arc::new(Policy(Arc::new(Controls::new()))),
    );
    options.protocol = Arc::new(Immediate);
    options
}
async fn server(path: &PathBuf, controls: Arc<Controls>) -> AgentServer {
    AgentServer::create(options(path.clone(), controls))
        .await
        .unwrap()
}

#[tokio::test]
async fn metadata_is_first_write_only_authorized_and_persisted() {
    let temp = TempDir::new();
    let controls = Arc::new(Controls::new());
    let core = server(&temp.0, controls.clone()).await;
    let first = core
        .create_session(
            "text",
            "11111111-1111-4111-8111-111111111111",
            owner(),
            Some(json!({"businessId":"duplicate","label":"first"})),
        )
        .await
        .unwrap();
    let retry = core
        .create_session(
            "text",
            "11111111-1111-4111-8111-111111111111",
            owner(),
            Some(json!({"businessId":"other","label":"second"})),
        )
        .await
        .unwrap();
    assert!(!retry.created);
    assert_eq!(
        retry.view().await.unwrap()["metadata"],
        json!({"businessId":"duplicate","label":"first"})
    );
    core.create_session(
        "text",
        "11111111-1111-4111-8111-111111111112",
        owner(),
        Some(json!({"businessId":"duplicate"})),
    )
    .await
    .unwrap();
    let listed = core.list_sessions("text", owner(), 10, None).await.unwrap();
    assert_eq!(listed["items"].as_array().unwrap().len(), 2);
    assert_eq!(
        listed["items"][0]["metadata"]["businessId"],
        listed["items"][1]["metadata"]["businessId"]
    );
    let omitted = core
        .create_session(
            "text",
            "11111111-1111-4111-8111-111111111113",
            owner(),
            None,
        )
        .await
        .unwrap();
    assert!(omitted.view().await.unwrap().get("metadata").is_none());
    assert_eq!(
        core.create_session(
            "text",
            "11111111-1111-4111-8111-111111111114",
            owner(),
            Some(json!("not object"))
        )
        .await
        .err()
        .unwrap()
        .code,
        "invalid-metadata"
    );
    core.close().await.unwrap();
    let reopened = server(&temp.0, controls).await;
    assert_eq!(
        reopened
            .open_session("text", "11111111-1111-4111-8111-111111111111", owner())
            .await
            .unwrap()
            .view()
            .await
            .unwrap()["metadata"]["label"],
        "first"
    );
    reopened.close().await.unwrap();
    let _ = first;
}

#[tokio::test]
async fn stale_delete_authorization_cannot_remove_a_recreated_session() {
    let temp = TempDir::new();
    let controls = Arc::new(Controls::new());
    let server = server(&temp.0, controls.clone()).await;
    let id = "22222222-2222-4222-8222-222222222222";
    server
        .create_session("text", id, owner(), Some(json!({"version":"A"})))
        .await
        .unwrap();
    controls.gate_delete.store(true, Ordering::SeqCst);
    let deleting = server.clone();
    let old_delete =
        tokio::spawn(async move { deleting.delete_session("text", id, owner()).await });
    controls.delete_entered.notified().await;
    server.delete_session("text", id, owner()).await.unwrap();
    let recreated = server
        .create_session("text", id, owner(), Some(json!({"version":"B"})))
        .await
        .unwrap();
    controls.delete_release.notify_one();
    assert_eq!(
        old_delete.await.unwrap().unwrap_err().code,
        "session-not-found"
    );
    assert_eq!(recreated.view().await.unwrap()["metadata"]["version"], "B");
    server.close().await.unwrap();
}

#[tokio::test]
async fn authorization_pending_submit_cannot_write_into_recreated_session() {
    let temp = TempDir::new();
    let controls = Arc::new(Controls::new());
    let server = server(&temp.0, controls.clone()).await;
    let id = "33333333-3333-4333-8333-333333333333";
    let old = server
        .create_session("text", id, owner(), Some(json!({"version":"A"})))
        .await
        .unwrap();
    controls.gate_execute.store(true, Ordering::SeqCst);
    let stale = old.clone();
    let pending = tokio::spawn(async move {
        stale
            .submit("pending", json!("late"), InputOptions::default())
            .await
    });
    controls.execute_entered.notified().await;
    server.delete_session("text", id, owner()).await.unwrap();
    let recreated = server
        .create_session("text", id, owner(), Some(json!({"version":"B"})))
        .await
        .unwrap();
    controls.execute_release.notify_one();
    assert_eq!(pending.await.unwrap().err().unwrap().code, "session-closed");
    assert_eq!(
        recreated.list_inputs(10, None).await.unwrap()["items"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(recreated.view().await.unwrap()["metadata"]["version"], "B");
    assert_eq!(old.resume().await.unwrap_err().code, "session-closed");
    server.close().await.unwrap();
}

#[tokio::test]
async fn stopped_closed_session_can_be_deleted_and_old_handle_is_invalid() {
    let temp = TempDir::new();
    let controls = Arc::new(Controls::new());
    let server = server(&temp.0, controls).await;
    let id = "44444444-4444-4444-8444-444444444444";
    let old = server
        .create_session("text", id, owner(), None)
        .await
        .unwrap();
    let mut watcher = old.watch_activity(None).await.unwrap();
    assert_eq!(watcher.next().await.unwrap().unwrap()["type"], "snapshot");
    old.close().await;
    server.delete_session("text", id, owner()).await.unwrap();
    assert_eq!(
        watcher.next().await.unwrap().unwrap_err().code,
        "session-closed"
    );
    assert_eq!(old.view().await.unwrap_err().code, "session-closed");
    assert_eq!(old.resume().await.unwrap_err().code, "session-closed");
    assert_eq!(
        server
            .open_session("text", id, owner())
            .await
            .err()
            .unwrap()
            .code,
        "session-not-found"
    );
    server.close().await.unwrap();
}

#[tokio::test]
async fn metadata_reads_require_read_authority_but_delete_does_not_require_history_read() {
    let temp = TempDir::new();
    let controls = Arc::new(Controls::new());
    let server = server(&temp.0, controls.clone()).await;
    let id = "88888888-8888-4888-8888-888888888888";
    let session = server
        .create_session("text", id, owner(), Some(json!({"secret":"metadata"})))
        .await
        .unwrap();
    controls.deny_read.store(true, Ordering::SeqCst);
    assert_eq!(session.view().await.err().unwrap().code, "forbidden");
    assert_eq!(
        server
            .list_sessions("text", owner(), 10, None)
            .await
            .unwrap()["items"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    server.delete_session("text", id, owner()).await.unwrap();
    server.close().await.unwrap();
}

#[tokio::test]
async fn active_model_call_makes_delete_busy_without_stopping_the_call() {
    let temp = TempDir::new();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut options = options(temp.0.clone(), Arc::new(Controls::new()));
    options.protocol = Arc::new(Held {
        entered: entered.clone(),
        release: release.clone(),
    });
    let server = AgentServer::create(options).await.unwrap();
    let id = "99999999-9999-4999-8999-999999999999";
    let session = server
        .create_session("text", id, owner(), Some(json!({"state":"pending"})))
        .await
        .unwrap();
    let submission = session
        .submit("request", json!("wait"), InputOptions::default())
        .await
        .unwrap();
    entered.notified().await;
    assert_eq!(
        server
            .delete_session("text", id, owner())
            .await
            .err()
            .unwrap()
            .code,
        "session-busy"
    );
    assert!(session.view().await.unwrap()["active"].as_bool().unwrap());
    release.notify_one();
    assert_eq!(submission.wait().await.unwrap()["status"], "completed");
    session.close().await;
    server.delete_session("text", id, owner()).await.unwrap();
    server.close().await.unwrap();
}

#[tokio::test]
async fn unstarted_and_stopped_loops_can_be_deleted_but_waiting_loops_are_busy() {
    let temp = TempDir::new();
    let loop_channel = define_loop_channel(
        json!({"name":"ticker","version":"1","intervalMs":60000,"configurations":{}}),
        Arc::new(LoopApp),
    )
    .unwrap();
    let mut options = ServerOptions::new(
        temp.0.clone(),
        vec![loop_channel],
        vec![
            json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]}),
        ],
        std::collections::HashMap::from([("ticker".to_owned(), HASH.to_owned())]),
        Arc::new(Policy(Arc::new(Controls::new()))),
        Arc::new(Policy(Arc::new(Controls::new()))),
    );
    options.protocol = Arc::new(Immediate);
    let server = AgentServer::create(options).await.unwrap();
    let unstarted_id = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
    server
        .create_session("ticker", unstarted_id, owner(), None)
        .await
        .unwrap();
    server
        .delete_session("ticker", unstarted_id, owner())
        .await
        .unwrap();

    let id = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
    let loop_session = server
        .create_session("ticker", id, owner(), None)
        .await
        .unwrap();
    let receipt = loop_session
        .submit("first", json!("start"), InputOptions::default())
        .await
        .unwrap();
    assert_eq!(receipt.wait().await.unwrap()["status"], "completed");
    assert_eq!(
        loop_session.view().await.unwrap()["loop"]["status"],
        "waiting"
    );
    assert_eq!(
        server
            .delete_session("ticker", id, owner())
            .await
            .err()
            .unwrap()
            .code,
        "session-busy"
    );
    loop_session.cancel(CancelOptions::default()).await.unwrap();
    assert_eq!(
        loop_session.view().await.unwrap()["loop"]["status"],
        "stopped"
    );
    server.delete_session("ticker", id, owner()).await.unwrap();
    server.close().await.unwrap();
}
