//! MCP 客户端运行时:stdio 传输的可选依赖边界。
//!
//! 全部 `rmcp` 引用都在 `feature = "mcp"` 之后。默认构建不编译客户端,
//! `connect` 直接返回带安装提示的 `unsupported-capability`。生产传输始终是
//! stdio;测试替换 [`stdio_transport`] 为内存双工,握手、分页列出与
//! `call_tool` 仍走真实客户端。

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};

use serde_json::{Value, json};

use crate::errors::{Error, Result};

/// 可选依赖的安装提示。本地工具路径不需要它。
pub(crate) const MCP_INSTALL: &str = "cargo feature mcp (depend on rmcp 3.9.0)";

/// 运行时需要的声明字段。源类型在 definitions。
pub struct McpDeclaredSource {
    pub command: Vec<String>,
    pub env: Option<Vec<(String, String)>>,
}

/// 转换与刷新使用的客户端操作。签名不含 rmcp 类型。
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

/// 一页 `tools/list`。
pub struct McpToolPage {
    pub tools: Vec<McpToolListing>,
    pub next_cursor: Option<String>,
}

/// 服务端列出的一个工具;转换只按形状读取。
#[derive(Clone)]
pub struct McpToolListing {
    pub name: String,
    pub description: Option<String>,
    pub input_schema: Option<Value>,
}

/// 一次 `tools/call` 的完成结果。非完成形态在客户端边界已拒绝。
pub struct McpCallResult {
    pub is_error: bool,
    pub content: Vec<McpContent>,
}

/// 一条内容块。非文本在执行时按 `invalid-tool-result` 拒绝。
#[allow(dead_code)]
pub enum McpContent {
    Text(String),
    Other,
}

/// 一次已握手的客户端会话,以及它回答的工具列表。
pub(crate) struct McpConnection {
    #[allow(dead_code)]
    pub source: McpDeclaredSource,
    pub server_id: String,
    pub client: Arc<dyn McpClient>,
    pub tools: Vec<McpToolListing>,
}

impl McpConnection {
    /// 关闭客户端会话。进程或管道已消失时会话仍算关闭。
    pub(crate) async fn close(&self) {
        self.client.close().await;
    }
}

#[cfg(feature = "mcp")]
pub type RequireHook = Arc<dyn Fn() -> Result<()> + Send + Sync>;
#[cfg(not(feature = "mcp"))]
type RequireHook = Arc<dyn Fn() -> Result<()> + Send + Sync>;

fn require_hook() -> &'static Mutex<Option<RequireHook>> {
    static HOOK: OnceLock<Mutex<Option<RequireHook>>> = OnceLock::new();
    HOOK.get_or_init(|| Mutex::new(None))
}

/// 可选依赖缺失时以明确安装提示拒绝。
///
/// feature 关闭时恒拒绝。feature 打开时生产路径恒通过;测试可装上钩子,
/// 模拟"依赖未安装"而不卸载 crate,刷新因此失败闭合。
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

/// 测试替身:下一次 `require_mcp` 走这个钩子。`None` 恢复生产判据。
///
/// 钩子是进程级槽,只服务 crate 内测试;不进 crate 根公开面。
#[cfg(all(test, feature = "mcp"))]
pub(crate) fn set_require_mcp(hook: Option<RequireHook>) {
    *require_hook()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = hook;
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

/// 测试替身:替换 stdio 传输。`None` 恢复生产 stdio。
///
/// 与 [`set_require_mcp`] 同属进程级槽,只服务 crate 内测试。
#[cfg(all(test, feature = "mcp"))]
pub(crate) fn set_stdio_transport(factory: Option<TransportFactory>) {
    *transport_slot()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = factory;
}

/// 测试:两个钩子都是进程级槽,同一测试二进制内的用例必须串行换槽。
///
/// 用例拿到这把锁再装钩子、并在释放钩子后才放开它,隔离范围因此是进程
/// 而不是单个 `tests/*.rs` 文件。
#[cfg(all(test, feature = "mcp"))]
pub(crate) fn seam_guard() -> std::sync::MutexGuard<'static, ()> {
    static SERIAL: Mutex<()> = Mutex::new(());
    SERIAL
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// 连接一个已声明来源:握手并分页列出工具。
///
/// 传输、握手或列表失败属于 `invalid-channel`,并在返回前关闭已打开的
/// 会话,因此调用方什么都不保存。`io::Error` 在此显式转换,不落到
/// `storage-failed`。
pub(crate) async fn connect(source: &McpDeclaredSource) -> Result<McpConnection> {
    require_mcp()?;
    let server_id = source.command.join(" ");
    let client = open_client(source)
        .await
        .map_err(|error| connect_error(&server_id, error))?;
    let tools = match list_all(&*client).await {
        Ok(tools) => tools,
        Err(error) => {
            client.close().await;
            return Err(connect_error(&server_id, error));
        }
    };
    Ok(McpConnection {
        source: McpDeclaredSource {
            command: source.command.clone(),
            env: source.env.clone(),
        },
        server_id,
        client,
        tools,
    })
}

async fn open_client(source: &McpDeclaredSource) -> Result<Arc<dyn McpClient>> {
    let factory = transport_slot()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    if let Some(factory) = factory {
        return factory(source).await;
    }
    #[cfg(feature = "mcp")]
    {
        return open_stdio(source).await;
    }
    #[cfg(not(feature = "mcp"))]
    {
        let _ = source;
        Err(
            Error::new("unsupported-capability", 400).with_details(json!({
                "capability": "mcp",
                "install": MCP_INSTALL,
            })),
        )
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

fn connect_error(server_id: &str, error: Error) -> Error {
    if error.code == "invalid-channel" || error.code == "unsupported-capability" {
        return error;
    }
    Error::new("invalid-channel", 400).with_details(json!({
        "toolSource": server_id,
        "reason": format!("{}: {error}", error.code),
    }))
}

/// 测试:把已握手的 rmcp 会话适配成 [`McpClient`],供内存双工用例装上传输槽。
///
/// 具体第三方类型(`RunningService`)只出现在这个 crate 私有缝的签名里,不进
/// crate 根公开面:宿主的正常路径是先 `connect` 再把来源交给装配。
#[cfg(all(test, feature = "mcp"))]
pub(crate) use stdio::client_from_running;

#[cfg(feature = "mcp")]
fn open_stdio(
    source: &McpDeclaredSource,
) -> Pin<Box<dyn Future<Output = Result<Arc<dyn McpClient>>> + Send>> {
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

    use super::{McpCallResult, McpClient, McpContent, McpToolListing, McpToolPage};
    use crate::errors::{Error, Result};

    struct StdioClient {
        running: tokio::sync::Mutex<Option<Arc<RunningService<RoleClient, ()>>>>,
        inflight: std::sync::atomic::AtomicUsize,
        idle: tokio::sync::Notify,
    }

    impl StdioClient {
        fn new(running: RunningService<RoleClient, ()>) -> Self {
            Self {
                running: tokio::sync::Mutex::new(Some(Arc::new(running))),
                inflight: std::sync::atomic::AtomicUsize::new(0),
                idle: tokio::sync::Notify::new(),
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
            while self.inflight.load(std::sync::atomic::Ordering::SeqCst) > 0 {
                self.idle.notified().await;
            }
        }
    }

    impl StdioClient {
        async fn running(&self) -> Result<Arc<RunningService<RoleClient, ()>>> {
            self.running
                .lock()
                .await
                .clone()
                .ok_or_else(|| Error::new("invalid-channel", 400))
        }
    }

    impl McpClient for StdioClient {
        fn close(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            Box::pin(async move {
                self.wait_idle().await;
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
                let params = Some(PaginatedRequestParams::default().with_cursor(cursor));
                let page = running.list_tools(params).await.map_err(service_error)?;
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
                self.begin_call();
                let outcome = self.call_tool_now(name, arguments).await;
                self.end_call();
                outcome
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
            let response = running
                .call_tool_once(params)
                .await
                .map_err(service_error)?;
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
    ) -> Result<Arc<dyn McpClient>> {
        let mut process = Command::new(&command[0]);
        process.args(&command[1..]);
        if let Some(env) = env {
            process.env_clear();
            for (key, value) in env {
                process.env(key, value);
            }
        }
        let transport =
            TokioChildProcess::new(process.configure(|_command| {})).map_err(|error| {
                Error::new("invalid-channel", 400).with_details(serde_json::json!({
                    "reason": format!("io: {error}"),
                }))
            })?;
        let running = ().serve(transport).await.map_err(service_error)?;
        Ok(Arc::new(StdioClient::new(running)))
    }

    /// 测试:把一个已握手的会话适配成 [`McpClient`]。
    ///
    /// 生产路径只经 [`open`] 用 stdio 建立会话;这里存在的唯一理由是内存双工
    /// 用例要把端到端握手后的客户端装上传输槽。
    #[cfg(all(test, feature = "mcp"))]
    pub(crate) fn client_from_running(
        running: RunningService<RoleClient, ()>,
    ) -> Arc<dyn McpClient> {
        Arc::new(StdioClient::new(running))
    }

    fn service_error(error: impl std::fmt::Display) -> Error {
        Error::new("invalid-channel", 400).with_details(serde_json::json!({
            "reason": format!("ServiceError: {error}"),
        }))
    }
}

/// 钩子与被测入口都留在 crate 内:传输槽和依赖钩子是 crate 私有缝,外部
/// 集成测试看不见它们。
#[cfg(all(test, feature = "mcp"))]
#[path = "mcp_tests.rs"]
mod mcp_tests;
