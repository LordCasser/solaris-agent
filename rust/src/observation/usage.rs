//! Read-only usage aggregation (`totals`, `byConversation`, `byModel`, `byPurpose`, `snapshot`).
//!
//! Pure scan logic lives in L1 [`crate::records::attempt::project_usage`] so L4 execution quota
//! checks can evaluate token budgets without depending upward on L5 observation.

pub(crate) use crate::records::attempt::project_usage;
