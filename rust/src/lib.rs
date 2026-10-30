//! Durable cloud agent SDK. Configuration follows the shared OpenSpec contracts.
//!
//! The crate root is the supported public API. Runtime modules such as the journal and
//! history projection remain private implementation details.
//!
//! ```compile_fail
//! use solaris_agent::journal::Journal;
//! ```
//! ```compile_fail
//! use solaris_agent::history::read_payload;
//! ```
//! ```compile_fail
//! use solaris_agent::attempt::Attempt;
//! ```
mod artifacts;
mod attempt;
mod error;
pub use artifacts::hash_artifacts;
mod journal;
mod protocol;
pub use protocol::{ChatCompletions, ModelStream, Protocol};
mod config;
mod core;
mod history;
mod http;
#[cfg(feature = "mcp")]
mod mcp;
mod native_codec;
mod session_configuration;
mod timeline;
mod usage;
mod volume;
pub use config::{
    BoundTool, Channel, Handler, Kind, Tool, ToolContext, ToolHandler, define_generation_channel,
    define_interactive_channel, define_loop_channel, define_workflow_channel,
};
pub use core::{
    AgentServer, Authorization, Authorizer, BranchHead, CancelOptions, CredentialResolver,
    HistoryOptions, InputOptions, RebindOptions, RewindOptions, SafePointsOptions, ServerOptions,
    Session, Submission, ToolFactsOptions, ToolValueField, WorkflowContext,
};
pub use error::{Error, Result};
pub use http::{Authenticator, create_http_router};
#[cfg(feature = "mcp")]
pub use mcp::define_mcp_tool;
pub use usage::UsageOptions;

#[cfg(test)]
mod internal_tests;
