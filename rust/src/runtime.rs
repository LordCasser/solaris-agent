//! Layer 4: Five-Layer Execution Kernel — prompts, pure tool infrastructure, 5-lane scheduler,
//! TaskBoard runtime, HITL interaction plane, context & discovery, sideband, collaboration,
//! and the 11-phase execution engine.

pub(crate) mod collaboration;
pub(crate) mod context;
pub(crate) mod execution;
pub(crate) mod host;
pub(crate) mod interaction;
pub(crate) mod model_error_policy;
pub(crate) mod prompts;
pub(crate) mod scheduler;
pub(crate) mod sideband;
pub(crate) mod taskboard;
pub(crate) mod tools;
