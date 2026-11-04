// 经 include! 共享参考交付层源码(examples/http_server/router.rs):
// `Authenticator`、`create_http_router` 及其依赖类型由此进入本模块作用域。
include!("../examples/http_server/router.rs");

use std::path::PathBuf;

use axum::serve;
use solaris_agent::{Authorization, Authorizer, Channel, CredentialResolver, ServerOptions};
use tokio::net::TcpListener;

struct Allow;

#[async_trait]
impl Authorizer for Allow {
    async fn authorize(&self, _access: Value) -> Authorization {
        Authorization::Allowed
    }
}

#[async_trait]
impl CredentialResolver for Allow {
    async fn resolve(&self, _principal: Value, _reference: &str) -> Result<String> {
        Ok(String::new())
    }
}

#[async_trait]
impl Authenticator for Allow {
    async fn authenticate(&self, headers: HeaderMap) -> Result<Option<Value>> {
        Ok(
            (headers.get("x-auth").and_then(|value| value.to_str().ok()) == Some("ok"))
                .then(|| json!({"namespace":"test","id":"user","scope":"default"})),
        )
    }
}

async fn server() -> (String, AgentServer, PathBuf, tokio::task::JoinHandle<()>) {
    let authorizer = Arc::new(Allow);
    let data_dir = PathBuf::from(std::env::temp_dir())
        .join(format!("solaris-http-audit-{}", uuid::Uuid::new_v4()));
    let options = ServerOptions::new(
        data_dir.clone(),
        Vec::<Channel>::new(),
        vec![],
        std::collections::HashMap::new(),
        authorizer.clone(),
        authorizer,
    );
    let core = AgentServer::create(options).await.unwrap();
    let router = create_http_router(core.clone(), Arc::new(Allow));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let _ = serve(listener, router).await;
    });
    (format!("http://{address}"), core, data_dir, task)
}

async fn finish(core: AgentServer, data_dir: PathBuf, task: tokio::task::JoinHandle<()>) {
    task.abort();
    core.close().await.unwrap();
    std::fs::remove_dir_all(data_dir).unwrap();
}

#[tokio::test]
async fn rejects_invalid_json_before_session_creation_and_malformed_path_escapes() {
    let (base, core, data_dir, task) = server().await;
    let client = reqwest::Client::new();
    let route = format!("{base}/channels/test/sessions/00000000-0000-4000-8000-000000000001");

    let invalid_json = client
        .put(&route)
        .header("x-auth", "ok")
        .header("content-type", "application/json")
        .body("{")
        .send()
        .await
        .unwrap();
    assert_eq!(invalid_json.status(), 400);
    assert_eq!(
        invalid_json.json::<Value>().await.unwrap(),
        json!({"error":{"code":"invalid-json","message":"invalid-json"}})
    );

    let malformed_path = client
        .get(format!("{base}/channels/test/sessions/%ZZ"))
        .header("x-auth", "ok")
        .send()
        .await;
    match malformed_path {
        Ok(response) => {
            assert_eq!(response.status(), 400);
            assert_eq!(
                response.json::<Value>().await.unwrap(),
                json!({"error":{"code":"invalid-request","message":"invalid-request"}})
            );
        }
        // hyper/axum 0.8 can also reject a malformed request target at the protocol
        // layer before a response exists (transport error). Either outcome is a
        // rejection; neither may create a session.
        Err(error) => assert!(
            error.is_request() || error.is_connect() || error.is_decode(),
            "unexpected transport error: {error:?}"
        ),
    }

    // No session may exist after either rejection path.
    let listed = core
        .list_sessions(
            "test",
            json!({"namespace":"test","id":"user","scope":"default"}),
            50,
            None,
        )
        .await
        .unwrap();
    assert_eq!(listed["items"].as_array().map(Vec::len), Some(0));

    finish(core, data_dir, task).await;
}

#[tokio::test]
async fn authenticator_output_must_have_a_complete_identity() {
    struct Incomplete;
    #[async_trait]
    impl Authenticator for Incomplete {
        async fn authenticate(&self, _headers: HeaderMap) -> Result<Option<Value>> {
            Ok(Some(json!({"namespace":"test","id":"","scope":"default"})))
        }
    }

    let authorizer = Arc::new(Allow);
    let data_dir = PathBuf::from(std::env::temp_dir())
        .join(format!("solaris-http-audit-{}", uuid::Uuid::new_v4()));
    let core = AgentServer::create(ServerOptions::new(
        data_dir.clone(),
        Vec::<Channel>::new(),
        vec![],
        std::collections::HashMap::new(),
        authorizer.clone(),
        authorizer,
    ))
    .await
    .unwrap();
    let router = create_http_router(core.clone(), Arc::new(Incomplete));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let _ = serve(listener, router).await;
    });
    let response = reqwest::get(format!("http://{address}/not-a-route"))
        .await
        .unwrap();
    assert_eq!(response.status(), 401);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"error":{"code":"unauthenticated","message":"unauthenticated"}})
    );
    finish(core, data_dir, task).await;
}
