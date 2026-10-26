//! Durable cloud agent SDK. Configuration follows the shared OpenSpec contracts.
pub mod artifacts;
pub mod error;
pub use artifacts::hash_artifacts;
pub mod journal;
pub mod protocol;
pub use protocol::{ChatCompletions, ModelStream, Protocol};
pub mod config;
pub mod core;
pub mod history;
pub mod http;
#[cfg(feature = "mcp")]
pub mod mcp;
pub use config::{
    Channel, Handler, Kind, Tool, ToolContext, ToolHandler, define_generation_channel,
    define_interactive_channel, define_loop_channel, define_workflow_channel,
};
pub use core::{
    AgentServer, Authorization, Authorizer, CredentialResolver, ServerOptions, Session, Submission,
    WorkflowContext,
};
pub use error::{Error, Result};
pub use http::{Authenticator, create_http_router};
#[cfg(feature = "mcp")]
pub use mcp::define_mcp_tool;
