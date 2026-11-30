# `solaris_agent` 源码根目录

`solaris_agent` 按单向依赖分层组织，公开 API 仅经由 `__init__.py` 导出。

## 文件说明

- `__init__.py`：包根公开导出面（`create_agent_server`、`AgentServer`、`HostSurfaceSnapshot`、`ToolGroupState`、`StorageOptions`、`DefaultProtocol`、`define_profile`、`define_tool`、`define_mcp_tools`、`ProfileDefinition`、`ToolDefinition`、`ToolGroupUpdate`、`McpToolSource`、`RESERVED_TOOL_NAMES`、`LAYER7_NOTICE_NAMES`、`SESSION_SCHEMA_VERSION`、`DEFAULT_TOOL_GROUP`、`DEFAULT_TOOL_KIND`、`DEFAULT_MAX_SETTLE_BOUNCES`、`DEFAULT_TASK_BOARD_*`、`intersect_group_patterns`、`ServiceError`、`ModelError`、`Session`、`ConversationHandle`、`ConversationRegistry`、`InteractionChannel`、`WatchStream`、`SystemClock`、`clock`、`use_clock`）。

## 子模块

- [definitions/](definitions/README.md)：Profile（含 `tool_pool`、通用 `onBeforeSettle`/`settlePresets`、`context.compaction.toolsMode` 与 `task_board`）、领域工具（含 `kind`/`group`/`delivery`/`to_model_parts`、`ToolGroupUpdate` 与 `tool_fingerprint`）、三协议 Provider 目录与可选 MCP 工具源声明与静态校验。
- [errors/](errors/README.md)：`ServiceError` 与 `ModelError` 异常契约。
- [records/](records/README.md)：Schema v5 正交会话记录键空间（`toolPool`、`session:overrides` 与版本守卫）、每对话 `conv:<cid>:board` 任务板记录、受检多模态图像块与内容寻址 `.bin` 存储、合成工具对、HITL 交互记录、时间线分支索引与闭合边界。
- [storage/](storage/README.md)：声明式 `StorageOptions` 布局与路径解析（默认 `'per-session-dir'` + `.lock` + `skills.json`）、跨平台 `VolumeLock` 卷/会话独占锁、支持 `read_only` 的 fsync JSONL `Journal`、响应正文去重编码与显式 `sessionId` 派生索引。
- [llm/](llm/README.md)：`ChatCompletions`、无状态 `OpenAIResponses`、`AnthropicMessages`（含循环剥离全部 `LAYER7_NOTICE_NAMES` 尾部折叠与 Extended Thinking/Breakpoint #3 保护）流式协议适配器与 `DefaultProtocol` 默认路由。
- [core/](core/README.md)：不可变 `HostSurfaceSnapshot` 与中性 `ToolPool`/三层覆盖/Layer 7 `<tool_changes>` 内核（`host_surface.py`）、执行引擎（含 Turn Start 核心锁定、三处派发前原子复核与五步 `CompletionGate`）、四段稳定工具装配与五车道调度、冻结技能快照两阶段刷新、上下文单元与带 `focus`/`tools_mode` 选择性压缩、双模式旁路采样、跨对话协作、召回与实时预算只读视图。
- [session/](session/README.md)：`Session`（支持动态表面视图、`set_overrides`/`overrides`、`list_tools`、显式 `artifacts_dir`/`skills_path` 与单飞 `close()`）、`ConversationRegistry`（含 `toolPool` 单调收敛、`resolve_spawn_metadata` 预占防竞态守卫与 `initial_tasks`）、正交 `Directive`（含 `tools: list[str] | None` + `403 tool-outside-pool`、`allowAskUser`、`settlePolicy` 与多模态消息）、`InteractionChannel`、时间线 `rewind` 与 14 事件有界 `WatchStream`。
- [server/](server/README.md)：`AgentServer` 装配校验与单一原子热更新 `update_surface`（同步校验 `storage`/表面配置、全分支引用完整性、闭包刷新排空、两阶段技能刷新、`list_tools`、跨进程无锁历史 `fork_session` 与持锁原子清理）与 v5 每会话可达 Profile `implementationHash`。
- [util/](util/README.md)：零业务状态的横切工具函数（错误码状态表、UUID、深拷贝、可注入 UTC 时钟）。
