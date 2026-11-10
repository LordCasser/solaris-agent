use std::{
    future::Future,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Handler, ModelStream, Protocol,
    Result, ServerOptions, define_interactive_channel,
};
use tokio::sync::Notify;
use uuid::Uuid;

const LIMIT: Duration = Duration::from_secs(5);

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("test operation timed out")
}

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("solaris-recovery-snapshot-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct App;
#[async_trait]
impl Handler for App {}

struct Gate {
    enabled: Arc<AtomicBool>,
    reached: Arc<Notify>,
    release: Arc<Notify>,
    count_window: Arc<AtomicBool>,
    owner_b_execute_checks: Arc<AtomicUsize>,
}
#[async_trait]
impl Authorizer for Gate {
    async fn authorize(&self, access: Value) -> Authorization {
        if self.count_window.load(Ordering::SeqCst)
            && access["action"] == "execute"
            && access["principal"]["id"] == "owner-b"
        {
            self.owner_b_execute_checks.fetch_add(1, Ordering::SeqCst);
        }
        if self.enabled.load(Ordering::SeqCst)
            && access["action"] == "execute"
            && access["principal"]["id"] == "owner-a"
        {
            self.reached.notify_one();
            self.release.notified().await;
        }
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for Gate {
    async fn resolve(&self, _owner: Value, _reference: &str) -> Result<String> {
        Ok("fixture".into())
    }
}

struct MockProtocol {
    respond: Arc<dyn Fn(Value) -> ModelStream + Send + Sync>,
}
impl MockProtocol {
    fn new(respond: impl Fn(Value) -> ModelStream + Send + Sync + 'static) -> Self {
        Self {
            respond: Arc::new(respond),
        }
    }
}
#[async_trait]
impl Protocol for MockProtocol {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        Ok((self.respond)(request))
    }
}

fn channel() -> solaris_agent::Channel {
    define_interactive_channel(
        json!({"name":"chat","version":"1","conversation":{"model":"model/text","instructions":"Keep the supplied input.","sampling":{"maxOutputTokens":64}}}),
        Arc::new(App),
    )
    .unwrap()
}

fn options(dir: PathBuf, protocol: Arc<dyn Protocol>, gate: Arc<Gate>) -> ServerOptions {
    let channel = channel();
    let mut options = ServerOptions::new(
        dir,
        vec![channel],
        vec![
            json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"fixture"},"models":[{"id":"text","contextTokens":4096,"maxOutputTokens":1024}]}),
        ],
        std::collections::HashMap::from([("chat".to_owned(), "a".repeat(64))]),
        gate.clone(),
        gate,
    );
    options.protocol = protocol;
    options
}

async fn open_server(dir: &TempDir, protocol: Arc<dyn Protocol>, gate: Arc<Gate>) -> AgentServer {
    within(AgentServer::create(options(dir.0.clone(), protocol, gate)))
        .await
        .unwrap()
}

#[tokio::test]
async fn old_recover_skips_same_id_recreated_after_its_snapshot() {
    let dir = TempDir::new();
    let a_started = Arc::new(Notify::new());
    let initial_protocol = MockProtocol::new({
        let a_started = a_started.clone();
        move |_| {
            a_started.notify_one();
            Box::pin(stream::pending::<Result<Value>>()) as ModelStream
        }
    });
    let enabled = Arc::new(AtomicBool::new(false));
    let reached = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let count_window = Arc::new(AtomicBool::new(false));
    let owner_b_execute_checks = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Gate {
        enabled: enabled.clone(),
        reached: reached.clone(),
        release: release.clone(),
        count_window: count_window.clone(),
        owner_b_execute_checks: owner_b_execute_checks.clone(),
    });
    let server = open_server(&dir, Arc::new(initial_protocol), gate.clone()).await;
    let id_a = "11111111-1111-4111-8111-111111111111";
    let id_b = "22222222-2222-4222-8222-222222222222";
    let owner_a = json!({"namespace":"recovery-consumer","id":"owner-a","scope":"test"});
    let owner_b = json!({"namespace":"recovery-consumer","id":"owner-b","scope":"test"});
    let session_a = within(server.create_session("chat", id_a, owner_a.clone(), None))
        .await
        .unwrap();
    within(server.create_session("chat", id_b, owner_b.clone(), None))
        .await
        .unwrap();
    let branch_id = session_a.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    within(session_a.submit(
        "a-pending",
        json!("old-a-input"),
        solaris_agent::InputOptions {
            branch_id,
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    within(a_started.notified()).await;
    within(server.close()).await.unwrap();

    enabled.store(true, Ordering::SeqCst);
    let b_started = Arc::new(Notify::new());
    let b_calls = Arc::new(AtomicUsize::new(0));
    let recovering_server = open_server(
        &dir,
        Arc::new(MockProtocol::new({
            let b_started = b_started.clone();
            let b_calls = b_calls.clone();
            move |request| {
                if request.to_string().contains("new-b-input") {
                    b_calls.fetch_add(1, Ordering::SeqCst);
                    b_started.notify_one();
                    return Box::pin(stream::pending::<Result<Value>>()) as ModelStream;
                }
                Box::pin(stream::iter(vec![Ok(
                    json!({"type":"result","text":"continued","stop":"stop"}),
                )])) as ModelStream
            }
        })),
        gate.clone(),
    )
    .await;
    let recovering = {
        let recovering_server = recovering_server.clone();
        tokio::spawn(async move { recovering_server.recover().await })
    };
    within(reached.notified()).await;

    within(recovering_server.delete_session("chat", id_b, owner_b.clone()))
        .await
        .unwrap();
    let recreated = within(recovering_server.create_session("chat", id_b, owner_b.clone(), None))
        .await
        .unwrap();
    let branch_id = recreated.view().await.unwrap()["branch"]["branchId"]
        .as_str()
        .map(str::to_owned);
    within(recreated.submit(
        "new-b-input",
        json!("new-b-input"),
        solaris_agent::InputOptions {
            branch_id,
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    within(b_started.notified()).await;
    assert_eq!(b_calls.load(Ordering::SeqCst), 1);
    recreated.close().await;

    count_window.store(true, Ordering::SeqCst);
    enabled.store(false, Ordering::SeqCst);
    release.notify_one();
    within(recovering).await.unwrap().unwrap();
    assert_eq!(b_calls.load(Ordering::SeqCst), 1);
    assert_eq!(owner_b_execute_checks.load(Ordering::SeqCst), 0);
    count_window.store(false, Ordering::SeqCst);
    within(recovering_server.close()).await.unwrap();

    let cold_gate = Arc::new(Gate {
        enabled: Arc::new(AtomicBool::new(false)),
        reached: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
        count_window: Arc::new(AtomicBool::new(false)),
        owner_b_execute_checks: Arc::new(AtomicUsize::new(0)),
    });
    let cold = open_server(
        &dir,
        Arc::new(MockProtocol::new({
            let b_calls = b_calls.clone();
            move |request| {
                if request.to_string().contains("new-b-input") {
                    b_calls.fetch_add(1, Ordering::SeqCst);
                }
                Box::pin(stream::iter(vec![Ok(
                    json!({"type":"result","text":"continued","stop":"stop"}),
                )])) as ModelStream
            }
        })),
        cold_gate,
    )
    .await;
    let explicit = within(cold.open_session("chat", id_b, owner_b))
        .await
        .unwrap();
    assert_ne!(
        explicit.find_input("new-b-input").await.unwrap().unwrap()["status"],
        "completed"
    );
    within(explicit.resume()).await.unwrap();
    assert_eq!(
        within(explicit.submission("new-b-input").wait())
            .await
            .unwrap()["status"],
        "completed"
    );
    assert_eq!(b_calls.load(Ordering::SeqCst), 2);
    within(cold.close()).await.unwrap();
}
