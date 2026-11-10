//! 公开装配声明:channel/工具工厂与 provider/model 目录校验。
//!
//! 纯声明层,不依赖执行器:这里只做构造期校验与冻结,文件 I/O、模型请求
//! 和 session 状态归各自所有者。已实现 generation、interactive、workflow、
//! loop 四种 channel 和宿主工具声明。

mod channel;
mod delegation;
mod generation_channel;
mod interactive_channel;
mod loop_channel;
mod mcp_tool;
pub(crate) mod provider;
mod tool;
mod workflow_channel;

pub use channel::Channel;
pub(crate) use channel::define_channel;
pub use delegation::{Delegation, define_delegation};
pub use generation_channel::{GenerationChannel, ReadOutput, define_generation_channel};
pub use interactive_channel::{InteractiveChannel, define_interactive_channel};
pub use loop_channel::{LoopChannel, define_loop_channel};
pub use mcp_tool::{McpToolSource, define_mcp_tools};
pub(crate) use mcp_tool::convert_face;
pub(crate) use provider::{split_model, validate_provider};
pub use tool::{Execute, Parse, Replay, ToModel, ToolDefinition, define_tool};
pub use workflow_channel::{
    Advance, Initial, Progress, ValidateOutput, WorkflowChannel, WorkflowConfiguration,
    define_workflow_channel,
};
