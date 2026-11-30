//! Optional stdio MCP client runtime boundary (zero business IAM / submitter attestations).

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};

use serde_json::{Value, json};

use crate::errors::{Error, Result};

pub(crate) const MCP_INSTALL: &str = "cargo feature mcp (depend on rmcp 3.9.0)";

pub struct McpDeclaredSource {
    pub command: Vec<String>,
    pub env: Option<Vec<(String, String)>>,
    pub name_prefix: String,
}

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

pub struct McpToolPage {
    pub tools: Vec<McpToolListing>,
    pub next_cursor: Option<String>,
}

#[derive(Clone)]
pub struct McpToolListing {
    pub name: String,
    pub description: Option<String>,
    pub input_schema: Option<Value>,
}

pub struct McpCallResult {
    pub is_error: bool,
    pub content: Vec<McpContent>,
}

#[allow(dead_code)]
pub enum McpContent {
    Text(String),
    Other,
}

#[allow(dead_code)]
pub struct McpConnection {
    pub source: McpDeclaredSource,
    pub server_id: String,
    pub client: Arc<dyn McpClient>,
    pub tools: Vec<McpToolListing>,
}

impl McpConnection {
    pub async fn close(&self) {
        self.client.close().await;
    }
}

#[cfg(feature = "mcp")]
pub async fn connect_stdio_mcp(
    source: &crate::definitions::McpToolSource,
) -> Result<McpConnection> {
    let decl = McpDeclaredSource {
        command: source.command.clone(),
        env: source
            .env
            .as_ref()
            .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect()),
        name_prefix: source.name_prefix.clone(),
    };
    connect(&decl).await
}

#[cfg(feature = "mcp")]
pub type RequireHook = Arc<dyn Fn() -> Result<()> + Send + Sync>;
#[cfg(not(feature = "mcp"))]
type RequireHook = Arc<dyn Fn() -> Result<()> + Send + Sync>;

fn require_hook() -> &'static Mutex<Option<RequireHook>> {
    static HOOK: OnceLock<Mutex<Option<RequireHook>>> = OnceLock::new();
    HOOK.get_or_init(|| Mutex::new(None))
}

#[allow(dead_code)]
pub(crate) fn require_mcp() -> Result<()> {
    if let Some(hook) = require_hook()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone()
    {
        return hook();
    }
    #[cfg(not(feature = "mcp"))]
    {
        return Err(
            Error::new("unsupported-capability", 400).with_details(json!({
                "capability": "mcp",
                "install": MCP_INSTALL,
            })),
        );
    }
    #[cfg(feature = "mcp")]
    {
        let _ = MCP_INSTALL;
        Ok(())
    }
}

#[cfg(feature = "mcp")]
pub type TransportFactory = Arc<
    dyn Fn(&McpDeclaredSource) -> Pin<Box<dyn Future<Output = Result<Arc<dyn McpClient>>> + Send>>
        + Send
        + Sync,
>;
#[cfg(not(feature = "mcp"))]
type TransportFactory = Arc<
    dyn Fn(&McpDeclaredSource) -> Pin<Box<dyn Future<Output = Result<Arc<dyn McpClient>>> + Send>>
        + Send
        + Sync,
>;

fn transport_slot() -> &'static Mutex<Option<TransportFactory>> {
    static SLOT: OnceLock<Mutex<Option<TransportFactory>>> = OnceLock::new();
    SLOT.get_or_init(|| Mutex::new(None))
}

#[derive(Clone, Copy)]
#[derive(Debug)]
enum Stage {
    Unsupported,
    Connect,
    #[cfg_attr(not(feature = "mcp"), allow(dead_code))]
    Handshake,
    List,
}

impl Stage {
    fn reason(self) -> &'static str {
        match self {
            Stage::Unsupported => "unsupported-capability",
            Stage::Connect => "connect-failed",
            Stage::Handshake => "handshake-failed",
            Stage::List => "list-failed",
        }
    }

    fn code(self) -> &'static str {
        match self {
            Stage::Unsupported => "unsupported-capability",
            Stage::Connect | Stage::Handshake | Stage::List => "invalid-tool",
        }
    }
}

#[allow(dead_code)]
pub(crate) async fn connect(source: &McpDeclaredSource) -> Result<McpConnection> {
    let prefix = source.name_prefix.as_str();
    require_mcp().map_err(|_| assembly_failure(prefix, Stage::Unsupported))?;
    let client = open_client(source)
        .await
        .map_err(|stage| assembly_failure(prefix, stage))?;
    let tools = match list_all(&*client).await {
        Ok(tools) => tools,
        Err(_) => {
            client.close().await;
            return Err(assembly_failure(prefix, Stage::List));
        }
    };
    Ok(McpConnection {
        source: McpDeclaredSource {
            command: source.command.clone(),
            env: source.env.clone(),
            name_prefix: source.name_prefix.clone(),
        },
        server_id: source.command.join(" "),
        client,
        tools,
    })
}

async fn open_client(source: &McpDeclaredSource) -> std::result::Result<Arc<dyn McpClient>, Stage> {
    let factory = transport_slot()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    if let Some(factory) = factory {
        return factory(source).await.map_err(|_| Stage::Connect);
    }
    #[cfg(feature = "mcp")]
    {
        return open_stdio(source).await;
    }
    #[cfg(not(feature = "mcp"))]
    {
        let _ = source;
        Err(Stage::Unsupported)
    }
}

async fn list_all(client: &dyn McpClient) -> Result<Vec<McpToolListing>> {
    let mut tools = Vec::new();
    let mut cursor = None;
    loop {
        let page = client.list_tools(cursor).await?;
        tools.extend(page.tools);
        cursor = page.next_cursor.filter(|next| !next.is_empty());
        if cursor.is_none() {
            return Ok(tools);
        }
    }
}

fn assembly_failure(name_prefix: &str, stage: Stage) -> Error {
    Error::new(stage.code(), 400).with_details(json!({
        "toolSource": name_prefix,
        "reason": stage.reason(),
    }))
}

#[cfg(feature = "mcp")]
fn open_stdio(
    source: &McpDeclaredSource,
) -> Pin<Box<dyn Future<Output = std::result::Result<Arc<dyn McpClient>, Stage>> + Send>> {
    let command = source.command.clone();
    let env = source.env.clone();
    Box::pin(async move { stdio::open(&command, env.as_deref()).await })
}

#[cfg(feature = "mcp")]
mod stdio {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;

    use rmcp::model::{
        CallToolRequestParams, CallToolResponse, ContentBlock, PaginatedRequestParams,
    };
    use rmcp::service::{RoleClient, RunningService, ServiceExt};
    use rmcp::transport::{ConfigureCommandExt, TokioChildProcess};
    use serde_json::{Map, Value};
    use tokio::process::Command;

    use super::{McpCallResult, McpClient, McpContent, McpToolListing, McpToolPage, Stage};
    use crate::errors::{Error, Result};

    struct StdioClient {
        running: tokio::sync::Mutex<Option<Arc<RunningService<RoleClient, ()>>>>,
        inflight: std::sync::atomic::AtomicUsize,
        idle: tokio::sync::Notify,
        closed_tx: tokio::sync::watch::Sender<bool>,
        closed_rx: tokio::sync::watch::Receiver<bool>,
    }

    async fn wait_closed(rx: &mut tokio::sync::watch::Receiver<bool>) {
        while !*rx.borrow() {
            if rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    impl StdioClient {
        fn new(running: RunningService<RoleClient, ()>) -> Self {
            let (closed_tx, closed_rx) = tokio::sync::watch::channel(false);
            Self {
                running: tokio::sync::Mutex::new(Some(Arc::new(running))),
                inflight: std::sync::atomic::AtomicUsize::new(0),
                idle: tokio::sync::Notify::new(),
                closed_tx,
                closed_rx,
            }
        }

        fn begin_call(&self) {
            self.inflight
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }

        fn end_call(&self) {
            if self
                .inflight
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst)
                == 1
            {
                self.idle.notify_waiters();
            }
        }

        async fn wait_idle(&self) {
            loop {
                let notified = self.idle.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.inflight.load(std::sync::atomic::Ordering::SeqCst) == 0 {
                    return;
                }
                notified.await;
            }
        }

        async fn running(&self) -> Result<Arc<RunningService<RoleClient, ()>>> {
            self.running
                .lock()
                .await
                .clone()
                .ok_or_else(|| Error::new("invalid-tool", 400))
        }
    }

    impl McpClient for StdioClient {
        fn close(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async move {
                // R2-P0-1: Bound idle wait so close() never blocks indefinitely on stalled child I/O!
                let _ = tokio::time::timeout(
                    std::time::Duration::from_millis(250),
                    self.wait_idle(),
                )
                .await;
                let _ = self.closed_tx.send(true);
                if let Some(running) = self.running.lock().await.take() {
                    running.cancellation_token().cancel();
                }
            })
        }

        fn list_tools(
            &self,
            cursor: Option<String>,
        ) -> Pin<Box<dyn Future<Output = Result<McpToolPage>> + Send + '_>> {
            Box::pin(async move {
                let running = self.running().await?;
                let mut closed_rx = self.closed_rx.clone();
                let params = Some(PaginatedRequestParams::default().with_cursor(cursor));
                let page = tokio::select! {
                    _ = wait_closed(&mut closed_rx) => return Err(service_error()),
                    res = running.list_tools(params) => res.map_err(|_| service_error())?,
                };
                Ok(McpToolPage {
                    tools: page
                        .tools
                        .into_iter()
                        .map(|tool| McpToolListing {
                            name: tool.name.into_owned(),
                            description: tool.description.map(|text| text.into_owned()),
                            input_schema: Some(Value::Object((*tool.input_schema).clone())),
                        })
                        .collect(),
                    next_cursor: page.next_cursor,
                })
            })
        }

        fn call_tool(
            &self,
            name: &str,
            arguments: Option<Map<String, Value>>,
        ) -> Pin<Box<dyn Future<Output = Result<McpCallResult>> + Send + '_>> {
            let name = name.to_owned();
            Box::pin(async move {
                // R2-P0-1: RAII Drop guard guarantees end_call() runs even when dropped mid-.await!
                struct InflightGuard<'a>(&'a StdioClient);
                impl Drop for InflightGuard<'_> {
                    fn drop(&mut self) {
                        self.0.end_call();
                    }
                }
                self.begin_call();
                let _guard = InflightGuard(self);
                self.call_tool_now(name, arguments).await
            })
        }
    }

    impl StdioClient {
        async fn call_tool_now(
            &self,
            name: String,
            arguments: Option<Map<String, Value>>,
        ) -> Result<McpCallResult> {
            let running = self.running().await?;
            let mut params = CallToolRequestParams::new(name);
            if let Some(arguments) = arguments {
                params = params.with_arguments(arguments);
            }
            let mut closed_rx = self.closed_rx.clone();
            let response = tokio::select! {
                _ = wait_closed(&mut closed_rx) => return Err(service_error()),
                res = running.call_tool_once(params) => res.map_err(|_| service_error())?,
            };
            let CallToolResponse::Complete(result) = response else {
                return Err(Error::new("invalid-tool-result", 400));
            };
            Ok(McpCallResult {
                is_error: result.is_error == Some(true),
                content: result
                    .content
                    .into_iter()
                    .map(|item| match item {
                        ContentBlock::Text(text) => McpContent::Text(text.text),
                        _ => McpContent::Other,
                    })
                    .collect(),
            })
        }
    }

    pub(super) async fn open(
        command: &[String],
        env: Option<&[(String, String)]>,
    ) -> std::result::Result<Arc<dyn McpClient>, Stage> {
        let mut process = Command::new(&command[0]);
        process.args(&command[1..]);
        if let Some(env) = env {
            process.env_clear();
            for (key, value) in env {
                process.env(key, value);
            }
        }
        let transport =
            TokioChildProcess::new(process.configure(|_command| {})).map_err(|_| Stage::Connect)?;
        let running = ().serve(transport).await.map_err(|_| Stage::Handshake)?;
        Ok(Arc::new(StdioClient::new(running)))
    }

    fn service_error() -> Error {
        Error::new("tool-failed", 400)
    }

    #[cfg(test)]
    mod tests {
        use std::time::{Duration, Instant};

        use super::*;

        const HANGING_MCP_PY: &str = r#"
import json, sys, time
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method", "")
    if method == "initialize":
        resp = {
            "jsonrpc": "2.0",
            "id": mid,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "hang-test", "version": "0.1.0"},
            },
        }
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
    elif method == "tools/list":
        resp = {
            "jsonrpc": "2.0",
            "id": mid,
            "result": {
                "tools": [{"name": "hang", "description": "never replies", "inputSchema": {"type": "object"}}]
            },
        }
        sys.stdout.write(json.dumps(resp) + "\n")
        sys.stdout.flush()
    elif method == "tools/call":
        time.sleep(30)
"#;

        #[tokio::test]
        async fn r2_p0_1_stdio_cancelled_and_stalled_call_tool_close_bounded() {
            let cmd = vec![
                "python3".to_owned(),
                "-u".to_owned(),
                "-c".to_owned(),
                HANGING_MCP_PY.to_owned(),
            ];

            // Case A: call_tool future is DROPPED mid-.await -> RAII InflightGuard decrements inflight to 0
            // so close() returns promptly without hanging forever.
            let client_a = open(&cmd, None)
                .await
                .expect("spawn minimal stdio MCP server (Case A)");
            let timed = tokio::time::timeout(
                Duration::from_millis(80),
                client_a.call_tool("hang", None),
            )
            .await;
            assert!(timed.is_err(), "hanging call_tool must time out and drop");

            let start_a = Instant::now();
            tokio::time::timeout(Duration::from_secs(2), client_a.close())
                .await
                .expect("close() MUST NOT hang after dropped call_tool");
            assert!(
                start_a.elapsed() < Duration::from_millis(500),
                "close() after dropped call_tool should finish promptly, took {:?}",
                start_a.elapsed()
            );

            // Case B: call_tool is STILL live/stalled on child I/O -> close()'s bounded wait_idle (250ms)
            // cancels running.cancellation_token() so BOTH close() and the stalled call_tool unblock promptly!
            let client_b = open(&cmd, None)
                .await
                .expect("spawn minimal stdio MCP server (Case B)");
            let client_b_call = Arc::clone(&client_b);
            let call_task = tokio::spawn(async move { client_b_call.call_tool("hang", None).await });
            tokio::time::sleep(Duration::from_millis(60)).await;

            let start_b = Instant::now();
            tokio::time::timeout(Duration::from_secs(2), client_b.close())
                .await
                .expect("close() MUST complete within bounded timeout even with stalled live call_tool");
            assert!(
                start_b.elapsed() < Duration::from_secs(1),
                "close() with stalled call_tool took too long: {:?}",
                start_b.elapsed()
            );
            let call_res = tokio::time::timeout(Duration::from_secs(2), call_task)
                .await
                .expect("stalled call_tool task MUST unblock after close() cancels service")
                .expect("call_task should not panic");
            assert!(call_res.is_err(), "cancelled stalled call_tool must return Err");
        }
    }
}
