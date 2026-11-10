use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use reqwest::{Client, redirect::Policy};
use rmcp::{
    ClientHandler, RoleClient, ServiceExt,
    model::{CallToolRequestParams, CallToolResponse, ContentBlock},
    service::{ClientCacheConfig, NotificationContext, RunningService},
    transport::{
        StreamableHttpClientTransport, streamable_http_client::StreamableHttpClientTransportConfig,
    },
};
use serde_json::{Value, json};

use crate::{
    core::server::CredentialResolver,
    definitions::tools::{BoundTool, Tool, ToolContext, ToolHandler},
    error::{Error, Result},
};

fn error(code: &str, status: u16) -> Error {
    Error::new(code, status)
}
fn mcp_error(code: &str) -> Error {
    error(code, 503)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}

fn remaining(deadline_at: u64) -> Result<Duration> {
    let left = deadline_at.saturating_sub(now_ms());
    if left == 0 {
        return Err(mcp_error("timeout"));
    }
    Ok(Duration::from_millis(left))
}

fn check_signal(signal: &tokio::sync::watch::Receiver<bool>) -> Result<()> {
    if *signal.borrow() {
        Err(mcp_error("mcp-aborted"))
    } else {
        Ok(())
    }
}

async fn bounded<T>(
    signal: &mut tokio::sync::watch::Receiver<bool>,
    deadline_at: u64,
    future: impl Future<Output = T>,
) -> Result<T> {
    check_signal(signal)?;
    tokio::pin!(future);
    loop {
        let duration = remaining(deadline_at)?;
        tokio::select! {
            biased;
            changed = signal.changed() => {
                changed.map_err(|_| mcp_error("mcp-aborted"))?;
                check_signal(signal)?;
            }
            _ = tokio::time::sleep(duration) => return Err(mcp_error("timeout")),
            value = &mut future => return Ok(value),
        }
    }
}

fn schema_matches(remote: &[rmcp::model::Tool], remote_name: &str, expected: &Value) -> bool {
    remote.iter().any(|tool| {
        tool.name.as_ref() == remote_name
            && Value::Object((*tool.input_schema).clone()) == *expected
    })
}

struct NotificationFlag(Arc<AtomicBool>);

impl ClientHandler for NotificationFlag {
    fn on_tool_list_changed(
        &self,
        _context: NotificationContext<RoleClient>,
    ) -> impl Future<Output = ()> + Send + '_ {
        self.0.store(true, Ordering::SeqCst);
        std::future::ready(())
    }
}

async fn list_tools(
    client: &RunningService<RoleClient, NotificationFlag>,
    signal: &mut tokio::sync::watch::Receiver<bool>,
    deadline_at: u64,
) -> Result<Vec<rmcp::model::Tool>> {
    let listed = bounded(signal, deadline_at, client.peer().list_all_tools())
        .await?
        .map_err(|_| mcp_error("mcp-failed"))?;
    if client.is_closed() {
        return Err(mcp_error("mcp-connection-changed"));
    }
    Ok(listed)
}

struct McpHandler {
    spec: Value,
    resolver: Option<Arc<dyn CredentialResolver>>,
}

#[async_trait]
impl ToolHandler for McpHandler {
    async fn execute(&self, _args: Value, _ctx: ToolContext) -> Result<Value> {
        Err(mcp_error("mcp-not-bound"))
    }

    async fn bind(&self, ctx: ToolContext) -> Result<Option<Box<dyn BoundTool>>> {
        check_signal(&ctx.signal)?;
        let target = self
            .spec
            .get("mcp")
            .ok_or_else(|| mcp_error("mcp-failed"))?;
        let url = target
            .get("url")
            .and_then(Value::as_str)
            .ok_or_else(|| mcp_error("mcp-failed"))?
            .to_owned();
        let remote_name = target
            .get("tool")
            .and_then(Value::as_str)
            .ok_or_else(|| mcp_error("mcp-failed"))?
            .to_owned();
        let expected_schema = self
            .spec
            .get("parameters")
            .cloned()
            .ok_or_else(|| mcp_error("mcp-failed"))?;
        let mut signal = ctx.signal.clone();
        let secret = if let Some(reference) = target.get("credentialRef").and_then(Value::as_str) {
            let resolver = self
                .resolver
                .as_ref()
                .ok_or_else(|| error("invalid-auth", 400))?
                .clone();
            let result = bounded(
                &mut signal,
                ctx.deadline_at,
                resolver.resolve(ctx.principal.clone(), reference),
            )
            .await?;
            let result = result.map_err(|_| mcp_error("mcp-auth-failed"))?;
            if result.is_empty() {
                return Err(mcp_error("mcp-auth-failed"));
            }
            Some(result)
        } else {
            None
        };

        let http = Client::builder()
            .redirect(Policy::none())
            .build()
            .map_err(|_| mcp_error("mcp-failed"))?;
        let mut transport_config = StreamableHttpClientTransportConfig::with_uri(url.clone())
            .reinit_on_expired_session(false);
        if let Some(secret) = secret {
            transport_config = transport_config.auth_header(secret);
        }
        let transport = StreamableHttpClientTransport::with_client(http, transport_config);
        let changed = Arc::new(AtomicBool::new(false));
        let mut client = bounded(
            &mut signal,
            ctx.deadline_at,
            NotificationFlag(changed.clone()).serve(transport),
        )
        .await?
        .map_err(|_| mcp_error("mcp-failed"))?;
        client
            .peer()
            .set_response_cache_config(ClientCacheConfig::disabled())
            .await;
        let listed = list_tools(&client, &mut signal, ctx.deadline_at).await;
        match listed {
            Ok(tools) if schema_matches(&tools, &remote_name, &expected_schema) => {}
            Ok(_) => {
                let _ = client.close().await;
                return Err(mcp_error("mcp-tool-unavailable"));
            }
            Err(err) => {
                let _ = client.close().await;
                return Err(err);
            }
        }
        if changed.load(Ordering::SeqCst) {
            let _ = client.close().await;
            return Err(mcp_error("mcp-connection-changed"));
        }
        Ok(Some(Box::new(BoundMcpTool {
            client: Some(client),
            changed,
            signal,
            deadline_at: ctx.deadline_at,
            remote_name,
            schema: expected_schema,
            closed: false,
        })))
    }
}

struct BoundMcpTool {
    client: Option<RunningService<RoleClient, NotificationFlag>>,
    changed: Arc<AtomicBool>,
    signal: tokio::sync::watch::Receiver<bool>,
    deadline_at: u64,
    remote_name: String,
    schema: Value,
    closed: bool,
}

#[async_trait]
impl BoundTool for BoundMcpTool {
    async fn execute(&mut self, args: Value) -> Result<Value> {
        if self.closed || self.client.as_ref().is_none_or(RunningService::is_closed) {
            return Err(mcp_error("mcp-connection-changed"));
        }
        if self.changed.load(Ordering::SeqCst) {
            return Err(mcp_error("mcp-connection-changed"));
        }
        check_signal(&self.signal)?;
        let client = self.client.as_ref().unwrap();
        let mut signal = self.signal.clone();
        let before = list_tools(client, &mut signal, self.deadline_at).await?;
        if self.changed.load(Ordering::SeqCst) {
            return Err(mcp_error("mcp-connection-changed"));
        }
        if !schema_matches(&before, &self.remote_name, &self.schema) {
            return Err(mcp_error("mcp-tool-unavailable"));
        }
        let arguments = args
            .as_object()
            .cloned()
            .ok_or_else(|| error("invalid-tool-arguments", 400))?;
        let request =
            CallToolRequestParams::new(self.remote_name.clone()).with_arguments(arguments);
        let response = bounded(
            &mut signal,
            self.deadline_at,
            client.peer().call_tool_once(request),
        )
        .await?
        .map_err(|_| {
            mcp_error(if client.is_closed() {
                "mcp-connection-changed"
            } else {
                "mcp-failed"
            })
        })?;
        if client.is_closed() {
            return Err(mcp_error("mcp-connection-changed"));
        }
        if self.changed.load(Ordering::SeqCst) {
            return Err(mcp_error("mcp-connection-changed"));
        }
        let CallToolResponse::Complete(result) = response else {
            return Err(error("mcp-invalid-result", 502));
        };
        let after = list_tools(client, &mut signal, self.deadline_at)
            .await
            .map_err(|_| mcp_error("mcp-connection-changed"))?;
        if self.changed.load(Ordering::SeqCst) {
            return Err(mcp_error("mcp-connection-changed"));
        }
        if !schema_matches(&after, &self.remote_name, &self.schema) {
            return Err(mcp_error("mcp-connection-changed"));
        }
        let mut content = Vec::with_capacity(result.content.len());
        for item in result.content {
            let ContentBlock::Text(text) = item else {
                return Err(error("mcp-invalid-result", 502));
            };
            content.push(json!({"type":"text","text":text.text}));
        }
        let mut data = json!({"content":content});
        if let Some(structured) = result.structured_content {
            data["structuredContent"] = structured;
        }
        let mut value = json!({"data":data});
        if result.is_error == Some(true) {
            value["isError"] = json!(true);
        }
        if serde_json::to_vec(&value).is_err() {
            return Err(error("mcp-invalid-result", 502));
        }
        Ok(value)
    }

    async fn close(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        if let Some(mut client) = self.client.take() {
            client.close().await.map_err(|_| mcp_error("mcp-failed"))?;
        }
        Ok(())
    }
}

pub fn define_mcp_tool(spec: Value, resolver: Option<Arc<dyn CredentialResolver>>) -> Result<Tool> {
    let target = spec.get("mcp").ok_or_else(|| error("invalid-tool", 400))?;
    let target_map = target
        .as_object()
        .ok_or_else(|| error("invalid-tool", 400))?;
    if target_map
        .keys()
        .any(|key| !["url", "tool", "credentialRef"].contains(&key.as_str()))
    {
        return Err(error("invalid-tool", 400));
    }
    let url = target
        .get("url")
        .and_then(Value::as_str)
        .ok_or_else(|| error("invalid-tool", 400))?;
    let parsed = reqwest::Url::parse(url).map_err(|_| error("invalid-tool", 400))?;
    if !matches!(parsed.scheme(), "http" | "https")
        || parsed.host_str().is_none()
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.fragment().is_some()
    {
        return Err(error("invalid-tool", 400));
    }
    let remote_name = target
        .get("tool")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .ok_or_else(|| error("invalid-tool", 400))?;
    if remote_name.trim() != remote_name {
        return Err(error("invalid-tool", 400));
    }
    if let Some(reference) = target.get("credentialRef") {
        if !reference.as_str().is_some_and(|value| !value.is_empty()) || resolver.is_none() {
            return Err(error("invalid-auth", 400));
        }
    }
    let handler = Arc::new(McpHandler {
        spec: spec.clone(),
        resolver,
    });
    Tool::new(spec, handler)
}
