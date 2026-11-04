//! 主 conversation 的持久形状与 turn 记录;委派关系见 [delegation](delegation.rs)。
pub(crate) mod delegation;
mod main;

pub(crate) use main::{
    RECORD_KEY, append_messages, closed_turn, init_changes, message_change, message_id, new_turn,
    read_messages,
};
