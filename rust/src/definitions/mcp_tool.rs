//! Optional stdio MCP tool source declaration and pure MCP client/connection contract types
//! (zero business IAM / submitter attestations).

use std::collections::BTreeMap;
#[cfg(feature = "mcp")]
use std::future::Future;
#[cfg(feature = "mcp")]
use std::pin::Pin;
#[cfg(feature = "mcp")]
use std::sync::Arc;

#[cfg(feature = "mcp")]
use serde_json::Value;
use serde_json::json;

#[cfg(feature = "mcp")]
use crate::definitions::tool::{ToolOptions, define_tool};
use crate::definitions::tool::ToolDefinition;
use crate::errors::{Error, Result};

#[cfg(feature = "mcp")]
pub struct McpDeclaredSource {
    pub command: Vec<String>,
    pub env: Option<Vec<(String, String)>>,
    pub name_prefix: String,
}

#[cfg(feature = "mcp")]
pub trait McpClient: Send + Sync {
    fn close(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>>;
    fn list_tools(
        &self,
        cursor: Option<String>,
    ) -> Pin<Box<dyn Future<Output = Result<McpToolPage>> + Send + '_>>;
    fn call_tool(
        &self,
        name: &str,
        arguments: Option<serde_json::Map<String, Value>>,
    ) -> Pin<Box<dyn Future<Output = Result<McpCallResult>> + Send + '_>>;
}

#[cfg(feature = "mcp")]
pub struct McpToolPage {
    pub tools: Vec<McpToolListing>,
    pub next_cursor: Option<String>,
}

#[cfg(feature = "mcp")]
#[derive(Clone)]
pub struct McpToolListing {
    pub name: String,
    pub description: Option<String>,
    pub input_schema: Option<Value>,
}

#[cfg(feature = "mcp")]
pub struct McpCallResult {
    pub is_error: bool,
    pub content: Vec<McpContent>,
}

#[cfg(feature = "mcp")]
pub enum McpContent {
    Text(String),
    Other,
}

#[cfg(feature = "mcp")]
pub struct McpConnection {
    pub source: McpDeclaredSource,
    pub server_id: String,
    pub client: Arc<dyn McpClient>,
    pub tools: Vec<McpToolListing>,
}

#[cfg(feature = "mcp")]
impl McpConnection {
    pub async fn close(&self) {
        self.client.close().await;
    }
}

#[derive(Clone)]
pub struct McpToolSource {
    pub command: Vec<String>,
    pub env: Option<BTreeMap<String, String>>,
    pub name_prefix: String,
    #[cfg(feature = "mcp")]
    pub connection: Option<Arc<McpConnection>>,
}

pub fn define_mcp_tools(
    command: Vec<String>,
    env: Option<BTreeMap<String, String>>,
    name_prefix: impl Into<String>,
) -> Result<McpToolSource> {
    #[cfg(not(feature = "mcp"))]
    {
        let _ = (command, env, name_prefix);
        return Err(Error::new("unsupported-capability", 400)
            .with_details(json!({"capability": "mcp", "feature": "mcp"})));
    }
    #[cfg(feature = "mcp")]
    {
        if command.is_empty() || command.iter().any(|s| s.is_empty()) {
            return Err(Error::new("invalid-tool", 400));
        }
        Ok(McpToolSource {
            command,
            env,
            name_prefix: name_prefix.into(),
            connection: None,
        })
    }
}

#[cfg(not(feature = "mcp"))]
pub(crate) fn convert_face(_source: &McpToolSource) -> Result<Vec<ToolDefinition>> {
    Err(Error::new("unsupported-capability", 400)
        .with_details(json!({"capability": "mcp", "feature": "mcp"})))
}

#[cfg(feature = "mcp")]
pub(crate) fn convert_face(source: &McpToolSource) -> Result<Vec<ToolDefinition>> {
    let Some(ref conn) = source.connection else {
        return Err(Error::new("invalid-tool", 400)
            .with_details(json!({"reason": "mcp-source-not-connected"})));
    };
    let mut out = Vec::with_capacity(conn.tools.len());
    for listing in &conn.tools {
        let full_name = if source.name_prefix.is_empty() {
            listing.name.clone()
        } else {
            format!("{}_{}", source.name_prefix, listing.name)
        };
        let remote_name = listing.name.clone();
        let client = Arc::clone(&conn.client);
        let schema = listing
            .input_schema
            .clone()
            .filter(|v| v.is_object())
            .unwrap_or_else(|| json!({"type": "object"}));
        let desc = listing
            .description
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| format!("MCP tool {}", listing.name));
        let exec = Arc::new(move |args: Value, _ctx| {
            let cli = Arc::clone(&client);
            let rname = remote_name.clone();
            Box::pin(async move {
                let map = args.as_object().cloned();
                let res = cli.call_tool(&rname, map).await?;
                let text: String = res
                    .content
                    .into_iter()
                    .filter_map(|c| match c {
                        McpContent::Text(t) => Some(t),
                        McpContent::Other => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n");
                if res.is_error {
                    let mut err = Error::new("tool-failed", 400);
                    if !text.is_empty() {
                        err = err.with_details(json!({"message": text}));
                    }
                    return Err(err);
                }
                Ok(json!(text))
            }) as crate::definitions::BoxFuture<Result<Value>>
        });
        let mut opts = ToolOptions::new(full_name, desc, schema, exec);
        opts.kind = Some("mcp".to_owned());
        out.push(define_tool(opts)?);
    }
    Ok(out)
}
