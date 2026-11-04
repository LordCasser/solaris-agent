//! 按冻结历史准备模型输入:generation 基线与 interactive 直线投影。
//!
//! 不拥有会话事实:上下文来自已接纳输入与提交消息,写入与采用归 session。
//! 预算、材料引用、压缩与分支投影未实现。

mod assembly;
mod compaction;
mod messages;
mod prompts;

pub(crate) use messages::{build_generation_messages, build_interactive_messages, init_message};
