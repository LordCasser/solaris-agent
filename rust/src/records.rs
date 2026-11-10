//! 职责见 arch_example 对应 md;行为合同见根 openspec。
//!
//! checkpoint 已承接 workflow/loop 检查点记录的形状、revision helper 与重放
//! 校验;closure 从固定快照解释闭合 step 前缀;loop 已承接调度记录的固定时点
//! 算术;timeline 已承接分支记录的形状、构造与派生索引;attempt 解释固定
//! 快照中的权威尝试身份;其余文件仍是空占位。

pub(crate) mod attempt;
pub(crate) mod binding;
pub(crate) mod checkpoint;
pub(crate) mod closure;
pub(crate) mod r#loop;
mod queue;
pub(crate) mod read_sources;
mod schedule;
pub(crate) mod timeline;
mod turn;
