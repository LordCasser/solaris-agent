# src

TypeScript SDK 源码根。包入口 `index.ts`(公开值导出面恰为 `createAgentServer`、`defineGenerationChannel`、`defineInteractiveChannel`、`defineLoopChannel`、`defineWorkflowChannel`、`defineTool`、`defineMcpTools`、`McpToolSource`、`WorkflowContext`、`ServiceError`、`ModelError`;另仅以类型导出 `SubmitMode`/`SubmitOptions`、`UsageQuery`/`UsageView` 与 `ActivityQuery`/`ActivityView`。`WorkflowContext` 是使用方 `advance` 回调面对的公开句柄,实现于 [core/execution/workflow](core/execution/workflow/README.md) 但经包根导出。其余模块不导出,内部模块之间按文件相对路径直接 import,不设 barrel 文件)。目录结构与职责见 [typescript/README.md](../README.md) 目录总表;模块蓝图见 [arch_example](../../../arch_example/README.md)。

## 文件

- `index.ts` — 包入口,再导出公开值名字(含 `defineMcpTools`/`McpToolSource`)与 submit 接纳选项、usage 与 activity 查询/响应类型。包入口不导入 MCP SDK。实现按 [definitions](definitions/README.md) → [server](server/README.md)(含装配期 per-channel 实现标识 [`server/implementation.ts`](server/implementation.ts),close-contract-gaps C)→ [session](session/README.md) → [core](core/README.md) → [storage](storage/README.md)/[llm](llm/README.md) 分层,共享叶子在 [util](util/README.md),错误在 [errors](errors/README.md)。
