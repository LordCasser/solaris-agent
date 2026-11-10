//! 进程内运行时:装配部署资源并管理跨 session 生命周期。
//!
//! 对外 HTTP、认证与 SSE 归使用方;本模块是进程内 API。

mod agent_server;
mod implementation;
mod logger;
mod options;

pub use agent_server::AgentServer;
pub use options::ServerOptions;
