//! Solaris Agent native Rust SDK.
//!
//! 进程内 agent SDK:使用方声明 channel 与 provider,SDK 管理 session、接纳
//! 输入并产出校验后的结果。对外 HTTP/认证/SSE 归使用方。
//! 模块职责见 [src/README.md](README.md) 与各模块目录 README;共同行为合同
//! 见根 `openspec/`。

mod core;
mod definitions;
mod errors;
mod llm;
mod records;
mod server;
mod session;
mod storage;
mod util;

// 公开导出面只有三类:服务入口(及其签名需要的类型)、channel/工具工厂、
// 错误。Protocol/ModelStream 是服务入口的可注入协议参数;Session/Submission
// 是入口的返回类型;Decision 是宿主授权回调的裁决;ReadOutput 是 channel
// 声明的输出校验字段类型;Channel 是四种 channel 声明的统一值;
// Parse/Execute/ToModel/Replay 是 define_tool 签名需要的回调与枚举;
// InstructionPresets/ConfigurationDeclaration 是 channel 声明里宿主侧捕获
// 字段的类型(不提供第二套读取入口)。
// McpToolSource/define_mcp_tools 是可选 MCP 来源的同步声明;feature 关闭时
// 声明返回 unsupported-capability,不编译客户端。
// define_mcp_tools_with_submitter_attestations 与 McpSubmitterAttestation
// 是按远端原名冻结的提交者断言策略,同样在 feature 关闭时直接拒绝。
// Clock/use_clock 是持久时间戳、期限判断与 loop 唤醒共用的时间来源注入点:
// 宿主可换上自己的时钟,测试据此确定地验证固定节拍,而不必等真实时间流过。
// MCP 的进程级测试替身(依赖钩子、stdio 传输槽与 `RunningService` 适配)不在
// 此列:它们只服务 crate 内测试,改写会影响整个进程的全局槽,因此保持
// `pub(crate)`,宿主正常路径仍是"先 connect,再交装配"。
pub use core::execution::WorkflowContext;
pub use definitions::{
    Advance, Channel, ConfigurationDeclaration, Delegation, Execute, GenerationChannel, Initial,
    InstructionPresets, InteractiveChannel, LoopChannel, McpSubmitterAttestation, McpToolSource,
    Parse, Progress, ReadOutput, RecallDeclaration, Replay, ToModel, ToolDefinition,
    ValidateOutput, WorkflowChannel, WorkflowConfiguration, define_delegation,
    define_generation_channel, define_interactive_channel, define_loop_channel, define_mcp_tools,
    define_mcp_tools_with_submitter_attestations, define_tool, define_workflow_channel,
};
pub use errors::Error;
pub use llm::{ModelStream, Protocol};
pub use server::{AgentServer, ServerOptions};
pub use session::{
    ActivityQuery, Authorize, CancelOptions, CancelScope, Decision, InputQuery, MessageQuery,
    QueueChoice, ResolveCredential, Session, Submission, SubmitMode, SubmitOptions, Submitter,
    ToolFactsQuery, ToolValueQuery, UsageQuery, WatchQuery, WatchStream,
};
pub use util::time::{Clock, use_clock};
