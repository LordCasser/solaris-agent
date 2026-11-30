//! In-process AgentServer assembly and per-session reachable-profile implementation fingerprinting.

pub mod agent_server;
pub(crate) mod implementation;
pub mod surface;

pub use crate::storage::{
    DEFAULT_JOURNAL_FILE, DEFAULT_LOCK_FILE, DEFAULT_SESSIONS_DIR, StorageLayout,
    StorageLockScope, StorageOptions,
};
pub use agent_server::{
    AgentServer, AgentServerOptions, CreateSessionOptions, ForkSessionOptions,
    ResolveSpawnMetadataContext, ResolveSpawnMetadataFn, create_agent_server,
};
pub use surface::{
    EffectiveOverrideScope, OverrideScope, OverridesLayer, ServerToolEntry,
    SessionOverridesPatch, SessionOverridesView, SessionToolEntry, ToolGroupUpdate,
    ToolListFilter, ToolOverrideState, UpdateSurfacePatch, UpdateSurfaceResult,
};
