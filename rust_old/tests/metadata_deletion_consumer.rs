use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Handler, ModelStream, Protocol,
    Result, ServerOptions, define_generation_channel,
};
use std::{path::PathBuf, sync::Arc};
use uuid::Uuid;

const PRINCIPAL: &str = r#"{"namespace":"consumer-test","id":"user","scope":"local"}"#;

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
        Ok("consumer-test-credential".into())
    }
}
#[async_trait]
impl Protocol for App {
    async fn stream(&self, _request: Value) -> Result<ModelStream> {
        Ok(Box::pin(stream::iter(vec![Ok(
            json!({"type":"result","text":"unused","stop":"stop"}),
        )])))
    }
}

fn principal() -> Value {
    serde_json::from_str(PRINCIPAL).unwrap()
}

fn temp_dir() -> PathBuf {
    let path = std::env::temp_dir().join(format!("solaris-metadata-consumer-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&path).unwrap();
    path
}

#[tokio::test]
async fn published_crate_exposes_metadata_and_session_deletion() {
    let path = temp_dir();
    let channel = define_generation_channel(
        json!({
            "name":"text","version":"1",
            "generate":{"model":"model/text","instructions":"Answer","sampling":{"maxOutputTokens":64}}
        }),
        Arc::new(App),
    )
    .unwrap();
    let mut options = ServerOptions::new(
        path.clone(),
        vec![channel],
        vec![json!({
            "id":"model","type":"chat-completions","baseUrl":"https://example.invalid/v1",
            "auth":{"scheme":"bearer","credentialRef":"key"},
            "models":[{"id":"text","contextTokens":8192,"maxOutputTokens":512}]
        })],
        std::collections::HashMap::from([("text".to_owned(), "a".repeat(64))]),
        Arc::new(App),
        Arc::new(App),
    );
    options.protocol = Arc::new(App);
    let server = AgentServer::create(options).await.unwrap();
    let id = "11111111-1111-4111-8111-111111111111";
    let created = server
        .create_session("text", id, principal(), Some(json!({"businessId":"same"})))
        .await
        .unwrap();
    assert_eq!(
        created.view().await.unwrap()["metadata"]["businessId"],
        "same"
    );
    assert_eq!(
        server
            .list_sessions("text", principal(), 10, None)
            .await
            .unwrap()["items"][0]["metadata"]["businessId"],
        "same"
    );

    server
        .delete_session("text", id, principal())
        .await
        .unwrap();
    let missing = match server.open_session("text", id, principal()).await {
        Ok(_) => panic!("deleted session must not reopen"),
        Err(error) => error,
    };
    assert_eq!(missing.code, "session-not-found");
    let recreated = server
        .create_session("text", id, principal(), Some(json!({"businessId":"same"})))
        .await
        .unwrap();
    assert!(recreated.created);
    assert_eq!(
        recreated.view().await.unwrap()["metadata"]["businessId"],
        "same"
    );
    server.close().await.unwrap();
    std::fs::remove_dir_all(path).unwrap();
}
