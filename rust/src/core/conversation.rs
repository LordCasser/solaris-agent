//! 主 conversation 的持久形状、turn 记录与共享投递 staging。
pub(crate) mod delegation;
pub(crate) mod inbox;
mod main;

pub(crate) use main::{
    INTERRUPT_NOTE, RECORD_KEY, append_messages, closed_turn, closed_turn_at, init_changes,
    message_change, message_id, new_turn, read_messages,
};
