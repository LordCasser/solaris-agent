# src

TypeScript SDK 源码根。
- 包入口 `index.ts`(公开值导出面恰为 `createAgentServer`、`defineGenerationChannel`、`defineInteractiveChannel`、`defineLoopChannel`、`defineWorkflowChannel`、`defineTool`、`defineMcpTools`、`McpToolSource`、`ServiceError`、`ModelError`;
- 此外仅以类型导出宿主句柄 `AgentServerHandle`/`SessionHandle`/`SubmissionHandle`、`WorkflowContext`,以及 `SubmitMode`/`SubmitOptions`、`UsageQuery`/`UsageView` 与 `ActivityQuery`/`ActivityView`。
- 宿主拿到的句柄由公开接口声明:[session/public.ts](session/public.ts) 的 `SessionHandle`/`SubmissionHandle`、[server/agentServer.ts](server/agentServer.ts) 的 `AgentServerHandle` 与 [core/execution/workflow](core/execution/workflow/README.md) 的 `WorkflowContext`;
- 实现类(`Session`、`Submission`、`AgentServer`、`WorkflowInvocation`)只给内部层次与深度 import 使用,其 journal、输入/句柄登记表、提交路径、invocation 的 `close`/`drain`/`changed` 都不在公开类型上。
- 其余模块不导出,内部模块之间按文件相对路径直接 import,不设 barrel 文件)。
- 目录结构与职责见 [typescript/README.md](../README.md) 目录总表;
- 模块蓝图见 [arch_example](../../arch_example/README.md)。

## 文件

- `index.ts` — 
  - 包入口,再导出公开值名字(含 `defineMcpTools`/`McpToolSource`)与 submit 接纳选项、usage 与 activity 查询/响应类型。
  - 传输失败的 stderr 归因留在 [llm](llm/README.md),不进包入口。
  - 包入口不导入 MCP SDK。
  - 实现按 [definitions](definitions/README.md) → [server](server/README.md)(含装配期 per-channel 实现标识 [`server/implementation.ts`](server/implementation.ts),close-contract-gaps C)→ [session](session/README.md) → [core](core/README.md) → [storage](storage/README.md)/[llm](llm/README.md) 分层,
  - 共享叶子在 [util](util/README.md),
  - 记录形状在 [records](records/README.md),
  - 错误在 [errors](errors/README.md)。
