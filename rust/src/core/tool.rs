//! 工具层:从模型调用到可审计回执的"证据—投影—配对"单向链。
//!
//! 调用路径:registry 选择(channel/配置声明与 server 注册的交集)→ batch 批次
//! 语义(启用时 end 独占、缺省串行/显式有界固定组、maxToolCalls 预算)→ dispatch 检查当前执行权并
//! 派发 → evidence 保存原值(≤8KB 内联,超限内容寻址 artifact)→
//! projection 按输出预算生成有界视图 → receipt 与原 ToolCall 终态同批配对
//! 提交。投影不是新证据,配对回执不能替代原结果;异常收束时闭合未配对
//! 调用,不猜测未确认的外部副作用。一个批次提交进它的目标对话:交互主
//! conversation、一条 workflow 隔离调查或一条委派 child 对话。

pub(crate) mod arguments;
mod batch;
pub(crate) mod discovery;
pub(crate) mod dispatch;
mod end;
pub(crate) mod evidence;
pub mod mcp;
mod parallel;
pub(crate) mod projection;
mod read_artifact;
pub(crate) mod receipt;
mod registry;
pub(crate) mod skill_tools;

pub(crate) use batch::{
    Batch, End, Flow, adopted_calls, continuation_owners, deferred_dispatch_face,
    resolve_artifact_owner, run_batch,
};
pub(crate) use discovery::present_deferred;
pub(crate) use end::{FEEDBACK, OBLIGATION};
pub(crate) use evidence::artifacts_dir;
pub(crate) use projection::value as evidence_value;
pub(crate) use read_artifact::spec as read_artifact_spec;
pub(crate) use receipt::{close_late_result, close_stranded_closures, stage_open_closures};
pub(crate) use registry::{
    Registry, build_registry, channel_tools, conversation_tools, refreshed_conversation_tools,
    request_specs, resolved_tools,
};
