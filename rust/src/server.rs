//! Layer 5: In-process `AgentServer` facade, session lifecycle management, and `update_surface`
//! orchestration, re-exporting public surface & storage option types.

pub mod agent_server;
mod lifecycle;
mod options;
mod readonly;
mod surface_update;

/// Backwards-compatible public re-export of surface option & view types moved to `crate::surface`.
pub mod surface {
    pub use crate::surface::{
        BindingFallbackContext, BindingFallbackDecision, BindingFallbackFn, BindingFallbackPhase,
        BindingFallbackPolicy, BindingFallbackReason, EffectiveOverrideScope,
        ModelCapabilitySummary, ModelDefaultsSnapshot, OverrideScope, OverridesLayer,
        ProfileModelDefaults, ServerToolEntry, SessionOverridesPatch, SessionOverridesView,
        SessionToolEntry, ToolGroupUpdate, ToolListFilter, ToolOverrideState, UpdateSurfacePatch,
        UpdateSurfaceResult,
    };
}

pub use crate::errors::UpstreamRawError;
pub use crate::observation::indexed::{
    InspectorSessionView, SessionSummary, SessionSummaryStatus,
};
pub use crate::observation::watch::{
    DEFAULT_WATCH_QUEUE_BYTES, DEFAULT_WATCH_QUEUE_ITEMS, MAX_CONFIGURED_WATCH_QUEUE_BYTES,
    MAX_CONFIGURED_WATCH_QUEUE_ITEMS, MAX_WATCH_QUEUE_BYTES, MAX_WATCH_QUEUE_ITEMS,
    MIN_WATCH_QUEUE_BYTES, MIN_WATCH_QUEUE_ITEMS, WATCH_EVENT_TYPES, WatchOptions,
    WatchServerOptions, WatchStream,
};
pub use crate::runtime::model_error_policy::{
    DefaultModelErrorDecision, ModelErrorContext, ModelErrorDecision, ModelErrorPolicy,
    ModelErrorPolicyFn, ModelErrorPurpose, ModelErrorSnapshot, ModelProtocol,
};
pub use crate::session::SessionInspector;
pub use crate::storage::{
    DEFAULT_JOURNAL_FILE, DEFAULT_LOCK_FILE, DEFAULT_SESSIONS_DIR, StorageLayout,
    StorageLockScope, StorageOptions,
};
pub use agent_server::{
    AgentServer, AgentServerOptions, CreateSessionOptions, ForkSessionOptions, MetadataOverride,
    ResolveSpawnFn, SpawnResolution, SpawnResolveContext, create_agent_server,
};
pub use surface::{
    BindingFallbackContext, BindingFallbackDecision, BindingFallbackFn, BindingFallbackPhase,
    BindingFallbackPolicy, BindingFallbackReason, EffectiveOverrideScope, ModelCapabilitySummary,
    ModelDefaultsSnapshot, OverrideScope, OverridesLayer, ProfileModelDefaults, ServerToolEntry,
    SessionOverridesPatch, SessionOverridesView, SessionToolEntry, ToolGroupUpdate, ToolListFilter,
    ToolOverrideState, UpdateSurfacePatch, UpdateSurfaceResult,
};
