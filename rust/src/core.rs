//! 执行组合与单一提交边界:上下文、模型、工具、只读视图与执行策略。
//!
//! F1-F5 已实现 context/model/conversation/surface/execution/tool 的最小闭环;
//! execution/loop、workflow 与 tool/mcp 仍是空占位。

pub(crate) mod context;
pub(crate) mod conversation;
pub(crate) mod execution;
pub(crate) mod model;
pub(crate) mod recall;
pub(crate) mod surface;
pub(crate) mod tool;

pub(crate) use tool::artifacts_dir;
