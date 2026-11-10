use async_trait::async_trait;
use futures_util::stream;
use serde_json::{Value, json};
use solaris_agent::*;
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
};

struct Runtime {
    requests: Mutex<Vec<Value>>,
}

#[async_trait]
impl Authorizer for Runtime {
    async fn authorize(&self, _: Value) -> Authorization {
        Authorization::Allowed
    }
}
#[async_trait]
impl CredentialResolver for Runtime {
    async fn resolve(&self, _: Value, _: &str) -> Result<String> {
        Ok("key".into())
    }
}
#[async_trait]
impl Protocol for Runtime {
    async fn stream(&self, request: Value) -> Result<ModelStream> {
        self.requests.lock().unwrap().push(request.clone());
        let tools = request["payload"]["tools"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let name = tools.iter().find_map(|tool| {
            ["a", "b", "c"]
                .iter()
                .find(|name| tool["name"] == **name)
                .copied()
        });
        let has_result = request["payload"]["messages"]
            .as_array()
            .is_some_and(|messages| messages.iter().any(|message| message["role"] == "tool"));
        let event = if has_result || name.is_none() {
            json!({"type":"result","text":"done","stop":"tools","toolCalls":[{"id":"end","name":"end","arguments":"{\"answer\":\"done\"}"}]})
        } else {
            let name = name.unwrap();
            json!({"type":"result","text":"","stop":"tools","toolCalls":[{"id":"user-tool","name":name,"arguments":"{}"}]})
        };
        Ok(Box::pin(stream::iter(vec![Ok(event)])))
    }
}
#[async_trait]
impl ToolHandler for Runtime {
    async fn execute(&self, _: Value, _: ToolContext) -> Result<Value> {
        Ok(json!({"data":"ok"}))
    }
}
#[async_trait]
impl Handler for Runtime {
    async fn advance(&self, _: Value, ctx: WorkflowContext) -> Result<()> {
        let key = ctx.input.as_str().unwrap();
        let result = ctx.investigate(key, key, key, None).await?;
        if result["status"] == "completed" {
            ctx.finish("done").await?;
        }
        Ok(())
    }
}
fn tool(name: &str, runtime: Arc<Runtime>) -> Tool {
    Tool::new(json!({"name":name,"description":name,"parameters":{"type":"object","properties":{},"additionalProperties":false}}), runtime).unwrap()
}
fn folder() -> PathBuf {
    std::env::temp_dir().join(format!(
        "solaris-conversation-tools-{}",
        uuid::Uuid::new_v4()
    ))
}

#[tokio::test]
async fn conversation_tools_inherit_empty_and_intersect_channel_ceiling() {
    let runtime = Arc::new(Runtime {
        requests: Mutex::new(vec![]),
    });
    let end = json!({"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false});
    let config = json!({
        "name":"tools","version":"1","tools":["a","b"],"limits":{"timeoutMs":60000},
        "configurations":{
            "inherit":{"model":"e/m","instructions":"inherit","sampling":{"maxOutputTokens":64},"end":end},
            "empty":{"model":"e/m","instructions":"empty","sampling":{"maxOutputTokens":64},"tools":[],"end":end},
            "intersection":{"model":"e/m","instructions":"intersection","sampling":{"maxOutputTokens":64},"tools":["b","c"],"end":end}
        }
    });
    let channel = define_workflow_channel(config, runtime.clone()).unwrap();
    let provider = json!({"id":"e","type":"chat-completions","baseUrl":"https://invalid.test/v1","auth":{"scheme":"bearer","credentialRef":"key"},"models":[{"id":"m","contextTokens":4096,"maxOutputTokens":1024}]});
    let mut options = ServerOptions::new(
        folder(),
        vec![channel.clone()],
        vec![provider],
        std::collections::HashMap::from([(
            channel.config["name"].as_str().unwrap().to_owned(),
            "a".repeat(64),
        )]),
        runtime.clone(),
        runtime.clone(),
    );
    options.registered_tools = vec![
        tool("a", runtime.clone()),
        tool("b", runtime.clone()),
        tool("c", runtime.clone()),
    ];
    options.protocol = runtime.clone();
    let server = AgentServer::create(options).await.unwrap();
    for key in ["inherit", "empty", "intersection"] {
        let session = server
            .create_session(
                "tools",
                &uuid::Uuid::new_v4().to_string(),
                json!({"namespace":"test","id":"owner","scope":"team"}),
                None,
            )
            .await
            .unwrap();
        let branch_id = session.view().await.unwrap()["branch"]["branchId"]
            .as_str()
            .map(str::to_owned);
        let submission = session
            .submit(
                key,
                json!(key),
                InputOptions {
                    branch_id,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(submission.wait().await.unwrap()["status"], "completed");
    }
    let requests = runtime.requests.lock().unwrap();
    let mut actual = requests
        .iter()
        .map(|request| {
            let names = request["payload"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|tool| tool["name"].as_str())
                .filter(|name| ["a", "b", "c"].contains(name))
                .collect::<Vec<_>>();
            names
        })
        .collect::<Vec<_>>();
    actual.dedup();
    assert_eq!(actual, vec![vec!["a", "b"], vec![], vec!["b"]]);
    server.close().await.unwrap();
}
