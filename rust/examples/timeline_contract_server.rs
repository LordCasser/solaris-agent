//! Public-SDK-only host for scripts/check-timeline-contract.py.
use async_trait::async_trait;
use axum::http::HeaderMap;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authenticator, Authorization, Authorizer, CredentialResolver, Error, Handler,
    Result, ServerOptions, Tool, ToolContext, ToolFactsOptions, ToolHandler, WorkflowContext,
    create_http_router, define_interactive_channel, define_workflow_channel,
};
use std::{path::PathBuf, sync::Arc};
struct Host;
fn principal() -> Value {
    json!({"namespace":"fixture","id":"owner","scope":"team"})
}
#[async_trait]
impl Authorizer for Host {
    async fn authorize(&self, _: Value) -> Authorization {
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for Host {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("local-model-key-not-a-real-secret".into())
    }
}
#[async_trait]
impl Authenticator for Host {
    async fn authenticate(&self, headers: HeaderMap) -> Result<Option<Value>> {
        Ok((headers.get("authorization").and_then(|v| v.to_str().ok())
            == Some("Bearer local-contract-token-not-a-real-secret"))
        .then(principal))
    }
}
#[async_trait]
impl ToolHandler for Host {
    async fn execute(&self, _: Value, _: ToolContext) -> Result<Value> {
        Ok(json!({"data":{"evidence":"saved"}}))
    }
}
#[async_trait]
impl Handler for Host {
    fn parse_input(&self, value: Value) -> Result<Value> {
        if !value.is_string() {
            return Err(Error::new("invalid-input", 400));
        }
        Ok(json!({"value":value,"token":uuid::Uuid::new_v4().to_string()}))
    }
    fn initial(&self, _: Value) -> Result<Value> {
        Ok(json!({"stage":0,"initial":uuid::Uuid::new_v4().to_string()}))
    }
    fn progress(&self, c: Value) -> Result<Value> {
        Ok(json!({"stage":c["stage"]}))
    }
    fn read_output(&self, text: &str, _: Value) -> Result<Value> {
        serde_json::from_str(text).map_err(|_| Error::new("invalid-output", 400))
    }
    async fn advance(&self, c: Value, ctx: WorkflowContext) -> Result<()> {
        if c["stage"] == 0 {
            let result = ctx
                .investigate(
                    "probe",
                    "worker",
                    ctx.input["value"].as_str().unwrap(),
                    None,
                )
                .await?;
            if result["status"] == "completed" {
                ctx.tool_facts(result["ref"].as_str().unwrap(), ToolFactsOptions::new(""))
                    .await?;
                ctx.save(
                    json!({"stage":1,"initial":c["initial"],"investigationRef":result["ref"]}),
                )
                .await?;
            }
            return Ok(());
        }
        let facts = ctx
            .tool_facts(
                c["investigationRef"].as_str().unwrap(),
                ToolFactsOptions::new(""),
            )
            .await?;
        let result = ctx
            .request(
                "finish",
                "finish",
                &format!(
                    "phase-final|{}|{}",
                    c["initial"].as_str().unwrap(),
                    ctx.input["token"].as_str().unwrap()
                ),
            )
            .await?;
        if result["status"] == "completed" {
            ctx.finish(&json!({"text":result["text"],"initial":c["initial"],"token":ctx.input["token"],"names":facts["items"].as_array().unwrap().iter().map(|f|f["name"].clone()).collect::<Vec<_>>()} ).to_string()).await?;
        }
        Ok(())
    }
}
struct Chat;
#[async_trait]
impl Handler for Chat {}
#[tokio::main]
async fn main() -> Result<()> {
    let host = Arc::new(Host);
    let role = |instructions: &str| json!({"model":{"endpoint":"fixture","modelId":"contract-model"},"instructions":instructions,"sampling":{"maxOutputTokens":128},"context":{"headroomTokens":0,"keepRecentTokens":256}});
    let chat = define_interactive_channel(
        json!({"name":"chat","version":"1","instructions":"Contract chat.","conversation":role("Contract chat."),"limits":{"timeoutMs":60000,"maxQueuedInputs":8}}),
        Arc::new(Chat),
    )?;
    let mut worker = role("Contract investigation.");
    worker["tools"] = json!(["lookup"]);
    worker["end"] = json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false});
    let flow = define_workflow_channel(
        json!({"name":"flow","version":"1","tools":["lookup"],"roles":{"worker":worker,"finish":role("Contract finish.")},"limits":{"timeoutMs":60000}}),
        host.clone(),
    )?;
    let endpoint = json!({"id":"fixture","type":"chat-completions","baseUrl":std::env::var("SOLARIS_ENDPOINT").unwrap(),"auth":{"scheme":"bearer","credentialRef":"fixture"},"models":[{"id":"contract-model","contextTokens":std::env::var("SOLARIS_CONTEXT_TOKENS").ok().and_then(|v|v.parse::<u64>().ok()).unwrap_or(8192),"maxOutputTokens":128}]});
    let mut options = ServerOptions::new(
        PathBuf::from(std::env::var("SOLARIS_DATA_DIR").unwrap()),
        vec![chat, flow],
        vec![endpoint],
        "a".repeat(64),
        host.clone(),
        host.clone(),
    );
    options.tools = vec![Tool::new(
        json!({"name":"lookup","description":"Lookup","parameters":{"type":"object","properties":{"query":{"type":"string"}},"required":["query"],"additionalProperties":false}}),
        host.clone(),
    )?];
    let core = AgentServer::create(options).await?;
    core.recover().await?;
    let router = create_http_router(core.clone(), host);
    let listener =
        tokio::net::TcpListener::bind(format!("127.0.0.1:{}", std::env::var("PORT").unwrap()))
            .await?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            tokio::select! {_=tokio::signal::ctrl_c()=>{},_=terminate.recv()=>{}}
        })
        .await?;
    core.close().await
}
