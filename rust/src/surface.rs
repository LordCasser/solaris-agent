//! Layer 3: Unified dynamic HostSurface — immutable versioned snapshots, ToolPool & 3-layer
//! override algebra, frozen per-session skill snapshots, and reachable-profile implementation hash.

pub(crate) mod implementation;
pub(crate) mod skills;
pub(crate) mod snapshot;
pub(crate) mod tool_pool;

pub use snapshot::{ToolGroupUpdate, UpdateSurfacePatch, UpdateSurfaceResult};
pub(crate) use snapshot::{
    CommitReentrancyGuard, EffectiveSurface, HostSurfaceSnapshot,
    InFlightToolTracker, build_surface_snapshot, canonical_surface_descriptor, check_not_reentrant,
    collect_retired_tool_targets, surface_handlers_equal, tool_exec_addr,
};
pub use tool_pool::{
    EffectiveOverrideScope, OverrideScope, OverridesLayer, ServerToolEntry,
    SessionOverridesPatch, SessionOverridesView, SessionToolEntry, ToolListFilter,
    ToolOverrideState,
};
pub(crate) use tool_pool::{
    intersect_group_patterns, server_list_tools, validate_overrides_patch,
};
