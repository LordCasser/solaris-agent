//! Public SDK host for the shared model/usage numeric and HTTP fixture.
#[path = "http_server/router.rs"]
mod router;
use router::{Authenticator, create_http_router};

use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::*;
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

struct Host {
    steps: Vec<Value>,
    next: AtomicUsize,
    wires: Mutex<Vec<Value>>,
    models: Mutex<BTreeSet<String>>,
}
struct NoExecution;
#[async_trait]
impl Protocol for NoExecution {
    async fn stream(&self, _: Value) -> Result<ModelStream> {
        Err(Error::new("unexpected-model-call", 503))
    }
}
#[async_trait]
impl CredentialResolver for NoExecution {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Err(Error::new("unexpected-credential-read", 503))
    }
}
fn principal() -> Value {
    json!({"namespace":"contract","id":"owner","scope":"test"})
}
#[async_trait]
impl Authorizer for Host {
    async fn authorize(&self, access: Value) -> Authorization {
        if let Some(model) = access["model"].as_str().filter(|s| !s.is_empty()) {
            self.models.lock().unwrap().insert(model.to_owned());
        }
        Authorization::Allowed
    }
}
#[async_trait]
impl Authenticator for Host {
    async fn authenticate(&self, _: axum::http::HeaderMap) -> Result<Option<Value>> {
        Ok(Some(principal()))
    }
}
#[async_trait]
impl CredentialResolver for Host {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("fixture-key".into())
    }
}
#[async_trait]
impl Protocol for Host {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        self.wires
            .lock()
            .unwrap()
            .push(request["payload"]["model"].clone());
        let step = &self.steps[self.next.fetch_add(1, Ordering::SeqCst)];
        let mut events = step["events"].as_array().unwrap().clone();
        events.push(json!({"type":"result","text":"ok","stop":"stop"}));
        Ok(Box::pin(futures_util::stream::iter(
            events.into_iter().map(Ok),
        )))
    }
}
#[async_trait]
impl Handler for Host {
    fn initial(&self, _: Value) -> Result<Value> {
        Ok(json!(0))
    }
    async fn advance(&self, checkpoint: Value, ctx: WorkflowContext) -> Result<()> {
        let index = checkpoint.as_u64().unwrap() as usize;
        if index == self.steps.len() {
            return ctx.finish("done").await;
        }
        let role = format!("role{index}");
        let result = ctx.request(&format!("step{index}"), &role, "input").await?;
        if result["status"] == "completed" {
            ctx.save(json!(index + 1)).await?;
        }
        Ok(())
    }
}
fn options(path: &PathBuf, host: Arc<Host>, cold: bool) -> ServerOptions {
    let mut roles = serde_json::Map::new();
    let mut catalog: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (index, step) in host.steps.iter().enumerate() {
        let key = step["model"].as_str().unwrap();
        let (provider, model) = key.split_once('/').unwrap();
        catalog
            .entry(provider.into())
            .or_default()
            .insert(model.into());
        roles.insert(
            format!("role{index}"),
            json!({"model":key,"instructions":"Answer","sampling":{"maxOutputTokens":128}}),
        );
    }
    let providers=catalog.into_iter().map(|(id,models)|json!({"id":id,"type":"chat-completions","baseUrl":"https://example.invalid/v1","auth":{"scheme":"bearer","credentialRef":"fixture"},"models":models.into_iter().map(|id|json!({"id":id,"wireModelId":"same-wire","contextTokens":8192,"maxOutputTokens":256})).collect::<Vec<_>>()})).collect();
    let channel = define_workflow_channel(
        json!({"name":"usage","version":"1","configurations":roles,"limits":{"maxTransitions":64}}),
        host.clone(),
    )
    .unwrap();
    let mut options = ServerOptions::new(
        path.clone(),
        if cold { vec![] } else { vec![channel.clone()] },
        if cold { vec![] } else { providers },
        if cold {
            std::collections::HashMap::new()
        } else {
            std::collections::HashMap::from([(
                channel.config["name"].as_str().unwrap().to_owned(),
                "a".repeat(64),
            )])
        },
        host.clone(),
        host.clone(),
    );
    options.protocol = host;
    if cold {
        options.protocol = Arc::new(NoExecution);
        options.resolve_credential = Arc::new(NoExecution);
    }
    options
}
async fn error(client: &reqwest::Client, url: &str) -> Value {
    let response = client.get(url).send().await.unwrap();
    let status = response.status().as_u16();
    let value = response.json::<Value>().await.unwrap();
    json!({"status":status,"code":value["error"]["code"]})
}
#[tokio::main]
async fn main() {
    let mut text = String::new();
    std::io::stdin().read_to_string(&mut text).unwrap();
    let input: Value = serde_json::from_str(&text).unwrap();
    let mut cases = vec![];
    for case in input["cases"].as_array().unwrap() {
        let id = case["id"].as_str().unwrap();
        let path =
            std::env::temp_dir().join(format!("solaris-model-usage-{}", uuid::Uuid::new_v4()));
        let host = Arc::new(Host {
            steps: case["steps"].as_array().unwrap().clone(),
            next: AtomicUsize::new(0),
            wires: Mutex::new(vec![]),
            models: Mutex::new(BTreeSet::new()),
        });
        let server = AgentServer::create(options(&path, host.clone(), false))
            .await
            .unwrap();
        let session = server
            .create_session("usage", id, principal(), None)
            .await
            .unwrap();
        let branch_id = session.view().await.unwrap()["branch"]["branchId"]
            .as_str()
            .map(String::from);
        session
            .submit(
                "input",
                json!("input"),
                InputOptions {
                    branch_id,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        let file = path
            .join("usage")
            .join("sessions")
            .join(id)
            .join("main.jsonl");
        let before = std::fs::read(&file).unwrap();
        let usage = session.usage(UsageOptions::default()).await.unwrap();
        let scope_usage = session
            .usage(UsageOptions {
                request_id: Some("input".into()),
                investigation_ref: None,
            })
            .await
            .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let http = tokio::spawn(
            axum::serve(listener, create_http_router(server.clone(), host.clone())).into_future(),
        );
        let client = reqwest::Client::new();
        let url = format!("http://{addr}/channels/usage/sessions/{id}/usage");
        let unknown = error(&client, &format!("{url}?branch=x")).await;
        let missing = error(&client, &format!("{url}?requestId=missing")).await;
        http.abort();
        server.close().await.unwrap();
        let cold = AgentServer::create(options(&path, host.clone(), true))
            .await
            .unwrap();
        let session = cold.open_session("usage", id, principal()).await.unwrap();
        let cold_usage = session.usage(UsageOptions::default()).await.unwrap();
        let unchanged = std::fs::read(&file).unwrap() == before;
        cold.close().await.unwrap();
        cases.push(json!({"id":id,"usage":usage,"coldUsage":cold_usage,"scopeUsage":scope_usage,"wireModels":*host.wires.lock().unwrap(),"authorizedModels":host.models.lock().unwrap().iter().collect::<Vec<_>>(),"errors":{"unknownQuery":unknown,"missingScope":missing},"unchanged":unchanged}));
        std::fs::remove_dir_all(path).unwrap();
    }
    println!("{}", json!({"cases":cases}));
}
