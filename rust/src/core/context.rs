//! 按冻结历史准备模型输入:generation 基线与固定分支 conversation 投影。
//!
//! 不拥有会话事实:session 固定记录版本与当前授权后交付历史,写入与采用归 session。
//! 压缩只有规则层,尚未接线实际触发、采用与替换块运行时。

mod assembly;
mod compaction;
mod messages;
mod prompts;

pub(crate) use messages::{build_generation_messages, build_interactive_messages, init_message, project_history};
