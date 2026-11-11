//! interactive 的队列与 turn 协调:批次组装见 [batch](interactive/batch.rs),
//! session 方法见 [coord](interactive/coord.rs)。
//!
//! 这里不另建队列副本:顺序来自 [`SessionState::order`](../state.rs),状态来自
//! 已提交的 input/turn 记录。一次接纳、一次终态或一次停止都在同一批里提交,
//! 因此冷重放能重建同样的队列位置与丢弃结果。

mod batch;
mod coord;

pub(crate) use batch::{
    Discarded, admission, admission_on_branch, publish_discards, require_capacity, stage_cancel,
};
pub(crate) use coord::{cancel_target, reopen_turn, turn_target};
