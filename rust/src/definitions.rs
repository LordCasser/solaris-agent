//! 公开装配声明:channel/工具工厂与 provider/model 目录校验。
//!
//! 纯声明层,不依赖执行器:这里只做构造期校验与冻结,文件 I/O、模型请求
//! 和 session 状态归各自所有者。已实现 generation、interactive、workflow、
//! loop 四种 channel、宿主工具声明,以及 channel 的可选公开配置面(声明
//! 冻结与显式层校验/投影在 [configuration](configuration.rs))。

mod channel;
pub(crate) mod configuration;
mod delegation;
mod generation_channel;
mod interactive_channel;
mod loop_channel;
mod mcp_tool;
pub(crate) mod provider;
mod tool;
mod workflow_channel;

pub(crate) use channel::define_channel;
pub use channel::{Channel, RecallDeclaration};
pub use configuration::{ConfigurationDeclaration, DiscoverableSkillEntry, InstructionPresets};
pub(crate) use configuration::{
    DEFAULT_CATALOG_BUDGET, EXPLICIT_KEY, SNAPSHOT_FIELD, ToolFaces, accept_explicit,
    branch_explicit_id, freeze_surface, project_values,
};
pub use delegation::{Delegation, define_delegation};
pub use generation_channel::{GenerationChannel, ReadOutput, define_generation_channel};
pub use interactive_channel::{InteractiveChannel, define_interactive_channel};
pub use loop_channel::{LoopChannel, define_loop_channel};
pub(crate) use mcp_tool::convert_face;
pub use mcp_tool::{
    McpSubmitterAttestation, McpToolSource, define_mcp_tools,
    define_mcp_tools_with_submitter_attestations,
};
pub(crate) use provider::{split_model, validate_provider};
pub(crate) use tool::RESERVED_TOOL_NAMES;
pub use tool::{Execute, Parse, Replay, ToModel, ToolDefinition, define_tool};
pub use workflow_channel::{
    Advance, Initial, Progress, ValidateOutput, WorkflowChannel, WorkflowConfiguration,
    define_workflow_channel,
};
