# `solaris_agent` 源码根目录

`solaris_agent` 按单向依赖分层组织，公开 API 仅经由 `__init__.py` 导出。

## 文件说明

- `__init__.py`：包根公开导出面（`create_agent_server`、`AgentServer`、`DefaultProtocol`、`define_profile`、`define_tool`、`define_mcp_tools`、`ProfileDefinition`、`ToolDefinition`、`McpToolSource`、`RESERVED_TOOL_NAMES`、`DEFAULT_MAX_SETTLE_BOUNCES`、`DEFAULT_TASK_BOARD_VISIBILITY`、`DEFAULT_TASK_BOARD_STALE_STEPS`、`DEFAULT_TASK_BOARD_MAX_ITEMS`、`ServiceError`、`ModelError`、`Session`、`ConversationHandle`、`ConversationRegistry`、`InteractionChannel`、`WatchStream`、`SystemClock`、`clock`、`use_clock`）。

## 子模块

- [definitions/](definitions/README.md)：Profile（含通用 `onBeforeSettle`/`settlePresets` 与 `task_board`）、领域工具（含 `to_model_parts`）、三协议 Provider 目录与可选 MCP 工具源声明与静态校验。
- [errors/](errors/README.md)：`ServiceError` 与 `ModelError` 异常契约。
- [records/](records/README.md)：正交会话记录键空间、每对话 `conv:<cid>:board` 任务板记录、受检多模态图像块与内容寻址 `.bin` 存储、合成工具对、HITL 交互记录、时间线分支索引与闭合边界。
- [storage/](storage/README.md)：`VolumeLock` 独占卷锁、fsync JSONL `Journal`、响应正文去重编码（含推理块签名/密文元数据）与派生索引。
- [llm/](llm/README.md)：`ChatCompletions`、无状态 `OpenAIResponses`、`AnthropicMessages`（含 `task_board_notice` 尾部折叠与 Extended Thinking/Breakpoint #3 保护）流式协议适配器与 `DefaultProtocol` 默认路由。
- [core/](core/README.md)：执行引擎（含五步 `CompletionGate` 与四回调 `conversation_metadata`）、五车道工具调度（含零槽位 `task_board`）、上下文单元与带 `focus` 选择性压缩、旁路采样、跨对话协作、召回与实时预算只读视图。
- [session/](session/README.md)：`Session`、`ConversationRegistry`（含 `resolve_spawn_metadata` 预占防竞态守卫与 `initial_tasks`）、正交 `Directive`（含 `allowAskUser`、`settlePolicy` 与多模态消息）、`InteractionChannel`、时间线 `rewind` 与 13 事件有界 `WatchStream`。
- [server/](server/README.md)：`AgentServer` 装配校验（默认挂载 `DefaultProtocol`、支持存储级 `fork_session`）与每会话可达 Profile `implementationHash`。
- [util/](util/README.md)：零业务状态的横切工具函数（错误码状态表、UUID、深拷贝、可注入 UTC 时钟）。
