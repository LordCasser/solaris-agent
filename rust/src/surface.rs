//! Layer 3: Unified dynamic HostSurface — immutable versioned snapshots, ToolPool & 3-layer
//! override algebra, independent `agentskills.io` parser/discovery, unified in-memory
//! `SkillLoader`, and structural `implementationHash` v6.

pub(crate) mod implementation;
pub mod skill_loader;
pub mod skill_parser;
pub(crate) mod skills;
pub(crate) mod snapshot;
pub(crate) mod tool_pool;

pub use skill_loader::{
    MIN_SKILL_WATCH_POLL_INTERVAL_MS, SkillLoader, SkillLoaderOptions, SkillReloadCallbackFn,
    SkillReloadEvent, SkillReloadResult, SkillTransformFn, SkillWatchOptions,
};
pub(crate) use skill_loader::{SkillSurfaceApplyResult, SkillSurfaceSink};
pub use skill_parser::{discover_skills, parse_skill_dir, parse_skill_markdown};
pub use snapshot::{ToolGroupUpdate, UpdateSurfacePatch, UpdateSurfaceResult};
pub(crate) use snapshot::{
    CommitReentrancyGuard, EffectiveSurface, HostSurfaceSnapshot, InFlightToolTracker,
    build_surface_snapshot, canonical_surface_descriptor, check_not_reentrant,
    collect_retired_tool_targets, server_list_skills, surface_handlers_equal, tool_exec_addr,
};
pub use tool_pool::{
    EffectiveOverrideScope, OverrideScope, OverridesLayer, ServerToolEntry,
    SessionOverridesPatch, SessionOverridesView, SessionToolEntry, ToolListFilter,
    ToolOverrideState,
};
pub(crate) use tool_pool::{
    intersect_group_patterns, server_list_tools, validate_overrides_patch,
};
