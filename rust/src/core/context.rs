//! 按冻结历史准备模型输入:generation 基线与固定分支 conversation 投影。
//!
//! 不拥有会话事实:session 固定记录版本与当前授权后交付历史,写入与采用归 session。
//! 压缩支持纯规则与固定记录的摘要替换投影;触发、采用提交与 History 接线归消费者。

pub(crate) mod compaction;
mod messages;
mod prompts;

#[cfg(test)]
pub(crate) use compaction::replacement_messages;
pub(crate) use compaction::{project_messages, source_messages};
pub(crate) use messages::{
    answer_source_prefix, build_generation_messages, build_interactive_messages, init_message,
    is_interrupt_note, project_history, project_interactive_messages,
};
