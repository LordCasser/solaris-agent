//! Layer 4 pure context & discovery plane: message projection & tool-history folding,
//! logical units, selective compaction planning, request & Layer 7 notice assembly,
//! model catalog selection & budget, and schedule projection.

pub(crate) mod compaction_plan;
pub(crate) mod messages;
pub(crate) mod request;
pub(crate) mod schedule_projection;
pub(crate) mod selection;
pub(crate) mod units;
