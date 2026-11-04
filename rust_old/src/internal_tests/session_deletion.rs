use crate::core::server::{
    AgentServer, Authorization, Authorizer, CredentialResolver, ServerOptions,
};
use crate::{Handler, Protocol, Result, define_generation_channel, llm::ModelStream, util::uid};
use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use std::{collections::HashMap, path::PathBuf, sync::Arc, time::Duration};
use tokio::sync::Notify;

const OWNER: &str = r#"{"namespace":"delete-test","id":"owner","scope":"team"}"#;
const HASH: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

struct App;
#[async_trait]
impl Handler for App {}
#[async_trait]
impl Authorizer for App {
    async fn authorize(&self, _access: Value) -> Authorization {
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for App {
    async fn resolve(&self, _principal: Value, _reference: &str) -> Result<String> {
        Ok("key".into())
    }
}
#[async_trait]
impl Protocol for App {
    async fn stream(&self, _request: Value) -> Result<ModelStream> {
        Ok(Box::pin(stream::iter(vec![Ok(
            json!({"type":"result","text":"done","stop":"stop"}),
        )])))
    }
}
struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("solaris-delete-{}", uid()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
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
fn options(path: PathBuf) -> ServerOptions {
    let channel = define_generation_channel(
        json!({"name":"text","version":"1","generate":{"model":"model/text","instructions":"Answer","sampling":{"maxOutputTokens":64}}}),
        Arc::new(App),
    )
    .unwrap();
    let mut options = ServerOptions::new(
        path,
        vec![channel],
        vec![
            json!({"id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]}),
        ],
        HashMap::from([("text".to_owned(), HASH.to_owned())]),
        Arc::new(App),
        Arc::new(App),
    );
    options.protocol = Arc::new(App);
    options
}

#[tokio::test]
async fn cancelled_delete_waiter_does_not_release_lifecycle_gate_before_cleanup() {
    let temp = TempDir::new();
    let server = AgentServer::create(options(temp.0.clone())).await.unwrap();
    let id = "66666666-6666-4666-8666-666666666666";
    let old = server
        .create_session("text", id, owner(), Some(json!({"version":"A"})))
        .await
        .unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    *server.0.delete_cleanup_hook.lock().await = Some((entered.clone(), release.clone()));

    let deleting_server = server.clone();
    let caller =
        tokio::spawn(async move { deleting_server.delete_session("text", id, owner()).await });
    entered.notified().await;
    caller.abort();
    let _ = caller.await;
    assert_eq!(old.resume().await.unwrap_err().code, "session-closed");

    let creating_server = server.clone();
    let mut creating = tokio::spawn(async move {
        creating_server
            .create_session("text", id, owner(), Some(json!({"version":"B"})))
            .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut creating)
            .await
            .is_err()
    );
    release.notify_one();
    let recreated = creating.await.unwrap().unwrap();
    assert_eq!(recreated.view().await.unwrap()["metadata"]["version"], "B");
    server.close().await.unwrap();
}

#[tokio::test]
async fn server_close_waits_for_delete_cleanup_before_releasing_volume_owner() {
    let temp = TempDir::new();
    let server = AgentServer::create(options(temp.0.clone())).await.unwrap();
    let id = "77777777-7777-4777-8777-777777777777";
    server
        .create_session("text", id, owner(), None)
        .await
        .unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    *server.0.delete_cleanup_hook.lock().await = Some((entered.clone(), release.clone()));

    let deleting_server = server.clone();
    let deleting =
        tokio::spawn(async move { deleting_server.delete_session("text", id, owner()).await });
    entered.notified().await;
    let closing_server = server.clone();
    let closing = tokio::spawn(async move { closing_server.close().await });
    while !server.closed() {
        tokio::task::yield_now().await;
    }
    assert!(!closing.is_finished());
    release.notify_one();
    deleting.await.unwrap().unwrap();
    closing.await.unwrap().unwrap();

    let reopened = AgentServer::create(options(temp.0.clone())).await.unwrap();
    assert_eq!(
        reopened
            .open_session("text", id, owner())
            .await
            .err()
            .unwrap()
            .code,
        "session-not-found"
    );
    reopened.close().await.unwrap();
}
