//! workflow 执行:从检查点推进到终态,以及宿主 `advance` 面对的公开句柄。
//!
//! 职责见 [arch_example](../../../../arch_example/core/execution/workflow/README.md)
//! 与 [本目录 README](README.md);行为合同见根 openspec。阶段进度只经上下文
//! 的 `save`/`finish` 与当前检查点同批提交;[investigation](investigation.rs)
//! 按稳定 key 创建或复用一条独立 conversation 并跑完整工具链;[run](run.rs)
//! 逐阶段调用宿主 `advance`。

mod context;
mod investigation;
mod invocation;
mod run;

pub use context::WorkflowContext;
pub(crate) use run::run_workflow;
