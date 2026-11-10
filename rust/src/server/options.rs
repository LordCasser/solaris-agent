//! 服务装配选项:数据目录、部署声明、宿主回调与可注入协议。

use std::path::PathBuf;
use std::sync::Arc;

use serde_json::Value;

use crate::definitions::{Channel, McpToolSource, ToolDefinition};
use crate::llm::Protocol;
use crate::session::{Authorize, ResolveCredential};

/// 装配一个 [`super::AgentServer`] 所需的全部输入。
pub struct ServerOptions {
    pub data_dir: PathBuf,
    /// 已冻结的 channel 声明;装配时按其 kind 再校验一次。
    pub channels: Vec<Channel>,
    pub providers: Vec<Value>,
    pub authorize: Authorize,
    pub resolve_credential: ResolveCredential,
    /// 缺省使用 Chat Completions wire 实现;测试注入替身。
    pub protocol: Option<Arc<dyn Protocol>>,
    /// server 级用户工具注册;interactive channel 的 tools 声明与它求交。
    pub registered_tools: Vec<ToolDefinition>,
    /// 宿主已 `connect` 的 MCP 来源。空与未启用 MCP 的装配相同。
    pub mcp_sources: Vec<Arc<McpToolSource>>,
}
