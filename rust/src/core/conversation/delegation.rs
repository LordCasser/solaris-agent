//! 委派(F7):受监督父子 conversation 的系统工具、状态索引与等待图。
//!
//! 语义合同是根 `openspec/specs/conversation-delegation/spec.md`
//! (schema `conversation-delegation@0.1.0`)。四个保留名系统工具经原参数
//! 校验、当前授权、持久接纳与证据/配对路径执行;child conversation 复用
//! 隔离调查的工具循环([tool::run_batch](../tool/batch.rs)),完成只能经
//! `end` 候选。子目录各文件:`specs`(工具 schema 与按代数提供的工具面)、
//! `state`(对话索引、有界摘要、同树归属、挂起等待)、`child`(创建、驱动、
//! 闭合与收养)、`observe`(快照与持久阻塞等待)、`message`(ask/send 与
//! 收件箱)、`wait_graph`(等待边、环检测、join 与唤醒)、`receipts`
//! (系统调用回执)、`tools`(派发入口)。

mod child;
pub(crate) mod handoff;
mod message;
mod observe;
mod receipts;
mod specs;
mod state;
mod tools;
mod wait_graph;

pub(crate) use child::{
    adopt_children, cancel_tasks, continue_child, continue_child_plain, has_parked_child,
    join_tasks, quiesce_input, resume_after_restart, resume_parked, stage_turn_closures,
};
pub(crate) use message::{ASK_INSTRUCTION, resumable_handoff};
pub(crate) use observe::before_round;
pub(crate) use receipts::commit_deferred;
pub(crate) use specs::{is_system_tool, specs_for};
pub(crate) use state::suspended_wait;
pub(crate) use tools::run_tool;
pub(crate) use wait_graph::{notify, ready_to_finish};
