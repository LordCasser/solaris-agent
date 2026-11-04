use std::{path::PathBuf, sync::Arc};

use async_stream::stream;
use async_trait::async_trait;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorization, Authorizer, CredentialResolver, Error, Handler, ModelStream,
    Protocol, Result, ServerOptions, define_generation_channel, hash_artifacts,
};
use uuid::Uuid;

struct ControlledProtocol;

#[async_trait]
impl Protocol for ControlledProtocol {
    async fn stream(&self, _request: Value) -> Result<ModelStream> {
        Ok(Box::pin(stream! {
            yield Ok(json!({
                "type": "result",
                "text": "这条结果由受控模型协议生成。",
                "stop": "stop"
            }));
        }))
    }
}

struct TextHandler;

impl Handler for TextHandler {
    fn parse_input(&self, value: Value) -> Result<Value> {
        value
            .get("prompt")
            .and_then(Value::as_str)
            .filter(|prompt| !prompt.trim().is_empty())
            .map(|prompt| Value::String(prompt.to_owned()))
            .ok_or_else(|| Error::new("invalid-input", 400))
    }

    fn render_input(&self, value: Value) -> Result<String> {
        value
            .as_str()
            .map(str::to_owned)
            .ok_or_else(|| Error::new("invalid-input", 400))
    }

    fn read_output(&self, text: &str, _input: Value) -> Result<Value> {
        Ok(json!({"text": text}))
    }
}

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
        Ok("controlled-secret".to_owned())
    }
}

async fn run(data_dir: PathBuf) -> Result<()> {
    let channel = define_generation_channel(
        json!({
            "name": "text",
            "version": "1",
            "generate": {
                "model":"controlled/demo",
                "instructions": "简洁回答用户问题。",
                "sampling": {"maxOutputTokens": 128}
            }
        }),
        Arc::new(TextHandler),
    )?;
    let provider = json!({
        "id": "controlled",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "controlled"},
        "models": [{"id": "demo", "contextTokens": 4096, "maxOutputTokens": 512}]
    });
    let owner = json!({"namespace": "example", "id": "local-user", "scope": "demo"});
    let hash_paths = [
        std::env::current_exe()?,
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("Cargo.lock"),
    ];
    let options = ServerOptions::new(
        data_dir,
        vec![channel.clone()],
        vec![provider],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            hash_artifacts(&hash_paths)?,
        )]),
        Arc::new(Allow),
        Arc::new(Allow),
    );
    let mut options = options;
    options.protocol = Arc::new(ControlledProtocol);
    let server = AgentServer::create(options).await?;
    let run_result = async {
        let session = server
            .create_session("text", &Uuid::new_v4().to_string(), owner, None)
            .await?;
        let submission = session
            .submit(
                "example-request",
                json!({"prompt": "解释持久化生成。"}),
                solaris_agent::InputOptions {
                    branch_id: session
                        .view()
                        .await
                        .ok()
                        .and_then(|v| v["branch"]["branchId"].as_str().map(String::from)),
                    ..Default::default()
                },
            )
            .await?;
        println!("{}", submission.wait().await?);
        Ok::<(), Error>(())
    }
    .await;
    let close_result = server.close().await;
    run_result?;
    close_result
}

#[tokio::main]
async fn main() -> Result<()> {
    let data_dir = std::env::temp_dir().join(format!("solaris-generation-{}", Uuid::new_v4()));
    std::fs::create_dir_all(&data_dir)?;
    let result = run(data_dir.clone()).await;
    let cleanup = std::fs::remove_dir_all(data_dir).map_err(Error::from);
    result?;
    cleanup?;
    Ok(())
}
