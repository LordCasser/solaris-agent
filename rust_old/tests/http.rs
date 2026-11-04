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
            (headers.get("x-auth").and_then(|v| v.to_str().ok()) == Some("ok"))
                .then(|| json!({"namespace":"test","id":"user","scope":"default"})),
        )
    }
}

async fn server() -> (String, AgentServer, PathBuf, tokio::task::JoinHandle<()>) {
    let authorizer = Arc::new(Allow);
    let data_dir =
        PathBuf::from(std::env::temp_dir()).join(format!("solaris-http-{}", uuid::Uuid::new_v4()));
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

#[tokio::test]
async fn returns_safe_json_for_authentication_and_unknown_routes() {
    let (base, core, data_dir, task) = server().await;
    let client = reqwest::Client::new();

    let unauthenticated = client
        .get(format!("{base}/not-a-route"))
        .send()
        .await
        .unwrap();
    assert_eq!(unauthenticated.status(), 401);
    assert_eq!(
        unauthenticated.json::<Value>().await.unwrap(),
        json!({"error":{"code":"unauthenticated","message":"unauthenticated"}})
    );

    let not_found = client
        .get(format!("{base}/not-a-route"))
        .header("x-auth", "ok")
        .send()
        .await
        .unwrap();
    assert_eq!(not_found.status(), 404);
    assert_eq!(
        not_found.json::<Value>().await.unwrap(),
        json!({"error":{"code":"not-found","message":"not-found"}})
    );

    task.abort();
    core.close().await.unwrap();
    std::fs::remove_dir_all(data_dir).unwrap();
}

#[tokio::test]
async fn method_allow_header_and_json_body_limit_follow_the_session_routes() {
    let (base, core, data_dir, task) = server().await;
    let client = reqwest::Client::new();
    let session = "00000000-0000-4000-8000-000000000001";
    let route = format!("{base}/channels/test/sessions/{session}");

    let method = client
        .post(&route)
        .header("x-auth", "ok")
        .send()
        .await
        .unwrap();
    assert_eq!(method.status(), 405);
    assert_eq!(method.headers().get("allow").unwrap(), "GET, PUT, DELETE");
    assert_eq!(
        method.json::<Value>().await.unwrap(),
        json!({"error":{"code":"method-not-allowed","message":"method-not-allowed"}})
    );

    let body = vec![b' '; 128 * 1024 + 1];
    let too_large = client
        .put(format!("{base}/channels/test/sessions/{session}"))
        .header("x-auth", "ok")
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(too_large.status(), 413);
    assert_eq!(
        too_large.json::<Value>().await.unwrap(),
        json!({"error":{"code":"body-too-large","message":"body-too-large"}})
    );

    task.abort();
    core.close().await.unwrap();
    std::fs::remove_dir_all(data_dir).unwrap();
}

// 迁自参考实现原 `adapters/http.rs` 的单元测试;错误响应映射属于参考交付层。
#[tokio::test]
async fn http_error_details_are_optional_structured_fields() {
    let plain = error_response(Error::new("forbidden", 403));
    let plain = to_bytes(plain.into_body(), usize::MAX).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&plain).unwrap(),
        json!({"error":{"code":"forbidden","message":"forbidden"}})
    );

    let details = json!({"constraint":"material-read","conversationId":"conversation-a"});
    let detailed =
        error_response(Error::new("conversation-forbidden", 403).with_details(details.clone()));
    let detailed = to_bytes(detailed.into_body(), usize::MAX).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&detailed).unwrap(),
        json!({"error":{"code":"conversation-forbidden","message":"conversation-forbidden","details":details}})
    );
}
