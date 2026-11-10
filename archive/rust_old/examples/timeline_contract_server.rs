//! Public-SDK-only host for scripts/check-timeline-contract.py.
#[path = "http_server/router.rs"]
mod router;
use router::{Authenticator, create_http_router};

use async_trait::async_trait;
use axum::http::HeaderMap;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Error, Handler, Result,
    ServerOptions, Tool, ToolContext, ToolFactsOptions, ToolHandler, WorkflowContext,
    define_interactive_channel, define_workflow_channel,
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
    async fn execute(&self, args: Value, _: ToolContext) -> Result<Value> {
        if let Some(blob) = args["blob"].as_str() {
            return Ok(
                json!({"data":{"bytes":blob.len(),"sha256":format!("{:x}",Sha256::digest(blob.as_bytes())),"slot":args["slot"].as_str().unwrap_or("")}}),
            );
        }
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
    let output_tokens = std::env::var("SOLARIS_MAX_OUTPUT_TOKENS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(128);
    let role = |instructions: &str| json!({"model":"fixture/contract-model","instructions":instructions,"sampling":{"maxOutputTokens":output_tokens},"context":{"headroomTokens":0,"keepRecentTokens":256}});
    let chat = define_interactive_channel(
        json!({"name":"chat","version":"1","instructions":"Contract chat.","conversation":role("Contract chat."),"limits":{"timeoutMs":60000,"maxQueuedInputs":8}}),
        Arc::new(Chat),
    )?;
    let tools = define_interactive_channel(
        json!({"name":"tools","version":"1","instructions":"Contract large tools.","tools":["large"],"conversation":{"model":"fixture/contract-model","instructions":"Contract large tools.","sampling":{"maxOutputTokens":output_tokens},"tools":["large"]},"limits":{"timeoutMs":60000}}),
        Arc::new(Chat),
    )?;
    let mut worker = role("Contract investigation.");
    worker["tools"] = json!(["lookup"]);
    worker["end"] = json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false});
    let flow = define_workflow_channel(
        json!({"name":"flow","version":"1","tools":["lookup"],"configurations":{"worker":worker,"finish":role("Contract finish.")},"limits":{"timeoutMs":60000}}),
        host.clone(),
    )?;
    let wait_role = |instructions: &str| json!({"model":"fixture/contract-model","instructions":instructions,"sampling":{"maxOutputTokens":output_tokens},"tools":[]});
    let wait_main = wait_role("WAIT_MAIN");
    let mut wait_worker = wait_role("WAIT_WORKER");
    wait_worker["end"] = json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false});
    let wait = define_interactive_channel(
        json!({"name":"wait","version":"1","instructions":"Contract wait.","conversation":wait_main,"delegation":{"targets":{"worker":wait_worker},"maxGeneration":2,"maxChildren":4},"limits":{"timeoutMs":60000,"headroomTokens":128,"maxModelCalls":40,"maxToolCalls":60}}),
        Arc::new(Chat),
    )?;
    let provider = json!({"id":"fixture","type":"chat-completions","baseUrl":std::env::var("SOLARIS_ENDPOINT").unwrap(),"auth":{"scheme":"bearer","credentialRef":"fixture"},"models":[{"id":"contract-model","contextTokens":std::env::var("SOLARIS_CONTEXT_TOKENS").ok().and_then(|v|v.parse::<u64>().ok()).unwrap_or(8192),"maxOutputTokens":output_tokens}]});
    let chat_hash =
        std::env::var("SOLARIS_CHAT_IMPLEMENTATION_HASH").unwrap_or_else(|_| "a".repeat(64));
    let flow_hash =
        std::env::var("SOLARIS_FLOW_IMPLEMENTATION_HASH").unwrap_or_else(|_| "a".repeat(64));
    let implementation_hashes = std::collections::HashMap::from([
        ("chat".to_owned(), chat_hash),
        ("flow".to_owned(), flow_hash),
        ("tools".to_owned(), "a".repeat(64)),
        ("wait".to_owned(), "a".repeat(64)),
    ]);
    let mut options = ServerOptions::new(
        PathBuf::from(std::env::var("SOLARIS_DATA_DIR").unwrap()),
        vec![chat, flow, tools, wait],
        vec![provider],
        implementation_hashes,
        host.clone(),
        host.clone(),
    );
    options.registered_tools = vec![
        Tool::new(
            json!({"name":"lookup","description":"Lookup","parameters":{"type":"object","properties":{"query":{"type":"string"}},"required":["query"],"additionalProperties":false}}),
            host.clone(),
        )?,
        Tool::new(
            json!({"name":"large","description":"Return a digest for a large argument.","parameters":{"type":"object","properties":{"blob":{"type":"string"},"slot":{"type":"string"}},"required":["blob"],"additionalProperties":false}}),
            host.clone(),
        )?,
    ];
    let core = AgentServer::create(options).await?;
    if std::env::var("SOLARIS_RECOVER").as_deref() != Ok("0") {
        core.recover().await?;
    }
    let router = create_http_router(core.clone(), host);
    let listener =
        tokio::net::TcpListener::bind(format!("127.0.0.1:{}", std::env::var("PORT").unwrap()))
            .await?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let shutdown_core = core.clone();
    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            tokio::select! {_=tokio::signal::ctrl_c()=>{},_=terminate.recv()=>{}}
            let _ = shutdown_core.close().await;
        })
        .await?;
    core.close().await
}
