//! Layer 2 tool scheduler: 5-lane `TurnScheduler`, `SchedulingTurn` coordination,
//! and foreground/background detached tool lifecycle.

pub(crate) mod background;
pub(crate) mod scheduling_turn;
pub(crate) mod turn_scheduler;
