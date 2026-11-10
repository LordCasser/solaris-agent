//! HTTP 交付参考示例:环境变量装配 BYOK Chat Completions channel,显式
//! `recover` 后监听,收到退出信号时优雅关闭。参考交付层位于 `router.rs`,
//! 非 SDK 合同;使用方可复制修改。

use std::{path::PathBuf, sync::Arc};

use async_trait::async_trait;
use axum::{Router, http::HeaderMap};
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Error, Handler, Result,
    ServerOptions, define_generation_channel, hash_artifacts,
};

mod router;
use router::{Authenticator, create_http_router};

const PRINCIPAL: &str = r#"{"namespace":"local","id":"demo-user","scope":"demo"}"#;

struct TextHandler;

impl Handler for TextHandler {
    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        if text.trim().is_empty() {
            return Err(Error::new("invalid-output", 400));
        }
        Ok(json!({"text": text}))
    }
}

struct DemoAuthorizer;

#[async_trait]
impl Authorizer for DemoAuthorizer {
    async fn authorize(&self, access: Value) -> Authorization {
        if access["principal"]["namespace"] == "local"
            && access["principal"]["id"] == "demo-user"
            && access["principal"]["scope"] == "demo"
            && access["channel"] == "text"
        {
            Authorization::Allowed
        } else {
            Authorization::Denied
        }
    }
}

struct EnvironmentCredentials;

#[async_trait]
impl CredentialResolver for EnvironmentCredentials {
    async fn resolve(&self, _principal: Value, reference: &str) -> Result<String> {
        if reference != "primary-key" {
            return Err(Error::new("unknown-credential", 403));
        }
        required("SOLARIS_LLM_KEY")
    }
}

struct BearerAuthenticator {
    token: String,
    principal: Value,
}

#[async_trait]
impl Authenticator for BearerAuthenticator {
    async fn authenticate(&self, headers: HeaderMap) -> Result<Option<Value>> {
        let Some(value) = headers
            .get("authorization")
            .and_then(|value| value.to_str().ok())
        else {
            return Ok(None);
        };
        let Some(supplied) = value.strip_prefix("Bearer ") else {
            return Ok(None);
        };
        Ok(constant_time_eq(supplied.as_bytes(), self.token.as_bytes())
            .then(|| self.principal.clone()))
    }
}

fn required(name: &str) -> Result<String> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .ok_or_else(|| Error::new("missing-configuration", 500))
}

fn positive_env(name: &str) -> Result<u64> {
    let value = required(name)?
        .parse::<u64>()
        .map_err(|_| Error::new("invalid-configuration", 500))?;
    if value == 0 {
        return Err(Error::new("invalid-configuration", 500));
    }
    Ok(value)
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let mut difference = left.len() ^ right.len();
    for index in 0..left.len().max(right.len()) {
        difference |= usize::from(
            left.get(index).copied().unwrap_or_default()
                ^ right.get(index).copied().unwrap_or_default(),
        );
    }
    difference == 0
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = terminate.recv() => {},
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn run() -> Result<()> {
    let api_token = required("SOLARIS_API_TOKEN")?;
    if api_token.len() < 24 {
        return Err(Error::new("invalid-configuration", 500));
    }
    let model_id = required("SOLARIS_MODEL")?;
    let provider_url = required("SOLARIS_ENDPOINT")?;
    let context_tokens = positive_env("SOLARIS_CONTEXT_TOKENS")?;
    let max_output_tokens = positive_env("SOLARIS_MAX_OUTPUT_TOKENS")?;
    let data_dir =
        PathBuf::from(std::env::var("SOLARIS_DATA_DIR").unwrap_or_else(|_| "data".to_owned()));
    let principal: Value = serde_json::from_str(PRINCIPAL).expect("valid demo principal");
    let channel = define_generation_channel(
        json!({
            "name": "text",
            "version": "1",
            "generate": {
                "model":format!("{}/{}", "primary", model_id),
                "instructions": "只依据提供的材料，用简洁文字回答。",
                "sampling": {"maxOutputTokens": max_output_tokens}
            }
        }),
        Arc::new(TextHandler),
    )?;
    let provider = json!({
        "id": "primary",
        "type": "chat-completions",
        "baseUrl": provider_url,
        "auth": {"scheme": "bearer", "credentialRef": "primary-key"},
        "models": [{"id": model_id, "contextTokens": context_tokens, "maxOutputTokens": max_output_tokens}]
    });
    let hash_paths = [std::env::current_exe()?];
    let core = AgentServer::create(ServerOptions::new(
        data_dir,
        vec![channel.clone()],
        vec![provider],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            hash_artifacts(&hash_paths)?,
        )]),
        Arc::new(DemoAuthorizer),
        Arc::new(EnvironmentCredentials),
    ))
    .await?;
    let serve_result = async {
        core.recover().await?;
        let host = std::env::var("HOST").unwrap_or_else(|_| "0.0.0.0".to_owned());
        let port = std::env::var("PORT")
            .unwrap_or_else(|_| "3000".to_owned())
            .parse::<u16>()
            .map_err(|_| Error::new("invalid-configuration", 500))?;
        let listener = tokio::net::TcpListener::bind((host.as_str(), port)).await?;
        let router: Router = create_http_router(
            core.clone(),
            Arc::new(BearerAuthenticator {
                token: api_token,
                principal,
            }),
        );
        let shutdown_core = core.clone();
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                shutdown_signal().await;
                let _ = shutdown_core.close().await;
            })
            .await
            .map_err(|_| Error::new("http-server-failed", 500))?;
        Ok::<(), Error>(())
    }
    .await;
    let close_result = core.close().await;
    serve_result?;
    close_result
}

#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("Solaris server failed: {}", error.code);
        std::process::exit(1);
    }
}
