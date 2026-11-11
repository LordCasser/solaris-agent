//! generation 在 attempt 登记之后、发送之前重查 execute。
//!
//! 登记不是发送许可。凭证阶段撤权不得发出模型请求,也不得把 pending attempt 留在日志里。

use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, CancelOptions, Decision, GenerationChannel, ModelStream, Protocol, ServerOptions,
    Session, define_generation_channel,
};
use uuid::Uuid;

fn provider() -> Value {
    json!({
        "id": "prov",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "key"},
        "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
    })
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "alice"})
}

struct FakeProtocol {
    calls: AtomicUsize,
}

impl FakeProtocol {
    fn new() -> Self {
        Self {
            calls: AtomicUsize::new(0),
        }
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Protocol for FakeProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream, solaris_agent::Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let result = json!({"type": "result", "text": "answer", "stop": "stop"});
        Ok(Box::pin(futures_util::stream::once(
            async move { Ok(result) },
        )))
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-reauthorize-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn channel() -> GenerationChannel {
    GenerationChannel {
        name: "gen".into(),
        version: "1".into(),
        model: "prov/text".into(),
        instructions: "Answer briefly.".into(),
        ..Default::default()
    }
}

fn server(
    data_dir: &Path,
    protocol: Arc<FakeProtocol>,
    authorize: solaris_agent::Authorize,
    resolve_credential: solaris_agent::ResolveCredential,
) -> AgentServer {
    AgentServer::create(ServerOptions {
        data_dir: data_dir.to_path_buf(),
        channels: vec![define_generation_channel(channel()).unwrap().into()],
        providers: vec![provider()],
        authorize,
        resolve_credential,
        protocol: Some(protocol),
        mcp_sources: Vec::new(),
        registered_tools: Vec::new(),
    })
    .unwrap()
}

async fn create(server: &AgentServer) -> Arc<Session> {
    server
        .create_session("gen", &Uuid::new_v4().to_string(), principal(), None)
        .await
        .unwrap()
}

fn attempts(data_dir: &Path, session: &Session) -> Vec<Value> {
    let path = data_dir
        .join("gen")
        .join(format!("{}.jsonl", session.session_id()));
    std::fs::read_to_string(path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .flat_map(|record| record["changes"].as_array().cloned().unwrap_or_default())
        .filter(|change| {
            change["id"]
                .as_str()
                .unwrap_or_default()
                .starts_with("attempt:")
        })
        .collect()
}

/// 只推进到停止批落盘。完整 `cancel` 会 join 当前驱动,在凭证回调里会死锁。
fn commit_stop_without_join(session: &Arc<Session>) {
    let session = Arc::clone(session);
    let mut cancel = Box::pin(session.cancel(CancelOptions::default()));
    let mut context = Context::from_waker(Waker::noop());
    match cancel.as_mut().poll(&mut context) {
        Poll::Pending => {}
        Poll::Ready(result) => panic!("stop settled inside the driver: {result:?}"),
    }
}

#[tokio::test]
async fn revoke_during_credential_resolution_does_not_send() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(FakeProtocol::new());
    let allow = Arc::new(AtomicBool::new(true));
    let checks = Arc::new(AtomicUsize::new(0));
    let allow_auth = Arc::clone(&allow);
    let checks_auth = Arc::clone(&checks);
    let authorize = Arc::new(move |access: &Value| {
        if access["action"] != "execute" {
            return Decision::Allow;
        }
        checks_auth.fetch_add(1, Ordering::SeqCst);
        if allow_auth.load(Ordering::SeqCst) {
            Decision::Allow
        } else {
            Decision::Deny
        }
    });
    let allow_credential = Arc::clone(&allow);
    let resolve_credential = Arc::new(move |_principal: &Value, _reference: &str| {
        allow_credential.store(false, Ordering::SeqCst);
        Ok("secret".into())
    });
    let server = server(
        data_dir.path(),
        protocol.clone(),
        authorize,
        resolve_credential,
    );
    let session = create(&server).await;

    let submission = session.submit("r1", "hello").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "failed", "code": "forbidden"})
    );
    assert_eq!(protocol.calls(), 0);
    assert!(checks.load(Ordering::SeqCst) >= 2);
    let attempts = attempts(data_dir.path(), &session);
    assert_eq!(
        attempts
            .iter()
            .map(|change| change["value"]["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["pending", "failed"]
    );
    let (pending, failed) = (&attempts[0], &attempts[1]);
    assert_eq!(failed["id"], pending["id"]);
    assert_eq!(failed["value"]["number"], pending["value"]["number"]);
    assert_eq!(failed["value"]["startedAt"], pending["value"]["startedAt"]);
    assert_eq!(failed["value"]["error"], json!({"code": "forbidden"}));
    assert!(failed["value"].get("usage").is_none());
}

#[tokio::test]
async fn unconfirmed_execute_after_registration_blocks() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(FakeProtocol::new());
    let decision = Arc::new(Mutex::new(Some(Decision::Allow)));
    let decision_auth = Arc::clone(&decision);
    let authorize = Arc::new(move |access: &Value| {
        if access["action"] != "execute" {
            return Decision::Allow;
        }
        decision_auth.lock().unwrap().unwrap_or(Decision::Unknown)
    });
    let decision_credential = Arc::clone(&decision);
    let resolve_credential = Arc::new(move |_principal: &Value, _reference: &str| {
        *decision_credential.lock().unwrap() = None;
        Ok("secret".into())
    });
    let server = server(
        data_dir.path(),
        protocol.clone(),
        authorize,
        resolve_credential,
    );
    let session = create(&server).await;

    let submission = session.submit("r1", "hello").unwrap();
    assert_eq!(
        submission.wait().await,
        json!({"status": "blocked", "code": "authorization-unavailable"})
    );
    assert_eq!(protocol.calls(), 0);
    let attempts = attempts(data_dir.path(), &session);
    assert_eq!(
        attempts
            .iter()
            .map(|change| change["value"]["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["pending", "failed"]
    );
    assert_eq!(
        attempts.last().unwrap()["value"]["error"],
        json!({"code": "authorization-unavailable"})
    );
    assert!(attempts.last().unwrap()["value"].get("usage").is_none());
    assert_ne!(attempts.last().unwrap()["value"]["status"], "pending");
}

#[tokio::test]
async fn stop_before_recheck_stays_cancelled() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(FakeProtocol::new());
    let checks = Arc::new(AtomicUsize::new(0));
    let checks_auth = Arc::clone(&checks);
    let authorize = Arc::new(move |access: &Value| {
        if access["action"] != "execute" {
            return Decision::Allow;
        }
        checks_auth.fetch_add(1, Ordering::SeqCst);
        if checks_auth.load(Ordering::SeqCst) == 1 {
            Decision::Allow
        } else {
            Decision::Deny
        }
    });
    let installed: Arc<Mutex<Option<Arc<Session>>>> = Arc::new(Mutex::new(None));
    let installed_credential = Arc::clone(&installed);
    let resolve_credential = Arc::new(move |_principal: &Value, _reference: &str| {
        let session = installed_credential
            .lock()
            .unwrap()
            .clone()
            .expect("session");
        commit_stop_without_join(&session);
        Ok("secret".into())
    });
    let server = server(
        data_dir.path(),
        protocol.clone(),
        authorize,
        resolve_credential,
    );
    let session = create(&server).await;
    *installed.lock().unwrap() = Some(Arc::clone(&session));

    let submission = session.submit("r1", "hello").unwrap();
    assert_eq!(submission.wait().await, json!({"status": "cancelled"}));
    session.when_idle().await.unwrap();
    assert_eq!(protocol.calls(), 0);
    assert_eq!(checks.load(Ordering::SeqCst), 1);
    assert_eq!(session.view().unwrap()["status"], "cancelled");
    assert!(
        attempts(data_dir.path(), &session)
            .iter()
            .all(|change| change["value"]["status"] != "pending")
    );
}

#[tokio::test]
async fn allowed_recheck_sends_once() {
    let data_dir = TempDir::new();
    let protocol = Arc::new(FakeProtocol::new());
    let server = server(
        data_dir.path(),
        protocol.clone(),
        Arc::new(|_access: &Value| Decision::Allow),
        Arc::new(|_principal: &Value, _reference: &str| Ok("secret".into())),
    );
    let session = create(&server).await;

    let submission = session.submit("r1", "hello").unwrap();
    assert_eq!(submission.wait().await["status"], "completed");
    assert_eq!(protocol.calls(), 1);
}
