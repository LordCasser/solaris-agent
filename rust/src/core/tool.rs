//! Tool execution plane: schema, bounds, evidence, 5-lane TurnScheduler, HITL, background, and registry.

pub(crate) mod approval_gate;
pub(crate) mod arguments;
pub(crate) mod ask_user;
pub(crate) mod background;
pub(crate) mod evidence;
pub(crate) mod image_artifact;
#[cfg(feature = "mcp")]
pub(crate) mod mcp;
pub(crate) mod projection;
pub(crate) mod records;
pub(crate) mod registry;
pub(crate) mod scheduling_schema;
pub(crate) mod scheduling_turn;
pub(crate) mod schema;
pub(crate) mod submit_turn_output;
pub(crate) mod task_board;
pub(crate) mod turn_scheduler;
