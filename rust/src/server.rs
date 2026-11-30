//! In-process AgentServer assembly and per-session reachable-profile implementation fingerprinting.

pub mod agent_server;
pub(crate) mod implementation;

pub use agent_server::{
    AgentServer, AgentServerOptions, CreateSessionOptions, ForkSessionOptions,
    ResolveSpawnMetadataContext, ResolveSpawnMetadataFn, create_agent_server,
};
