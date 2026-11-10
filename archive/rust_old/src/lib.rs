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
mod adapters;
mod core;
mod definitions;
mod deployment;
mod error;
mod llm;
mod usage;
mod util;
#[cfg(feature = "mcp")]
pub use adapters::mcp::define_mcp_tool;
pub use core::execution::WorkflowContext;
pub use core::server::{AgentServer, Authorization, Authorizer, CredentialResolver, ServerOptions};
pub use core::session::{
    BranchHead, CancelOptions, HistoryOptions, InputOptions, RebindOptions, RewindOptions,
    SafePointsOptions, Session, Submission, ToolFactsOptions, ToolValueField,
};
pub use definitions::channels::{
    Channel, Handler, Kind, define_generation_channel, define_interactive_channel,
    define_loop_channel, define_workflow_channel,
};
pub use definitions::tools::{BoundTool, Tool, ToolContext, ToolHandler};
pub use deployment::artifacts::hash_artifacts;
pub use error::{Error, Result};
pub use llm::{ChatCompletions, ModelStream, Protocol};
pub use usage::UsageOptions;

#[cfg(test)]
mod internal_tests;
