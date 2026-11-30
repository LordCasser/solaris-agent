# `src/` — TypeScript SDK 源码根

本目录是 `solaris-agent` TypeScript 包的源码根目录。对外公开的唯一入口为 [index.ts](index.ts)（编译后对应 `dist/src/index.js` 与 `dist/src/index.d.ts`）；内部模块之间通过显式相对路径直接导入，不设中间 Barrel 文件。

## 架构位置与分层依赖

源码按单向依赖组织，自上而下依次为：

1. **声明与错误层**：[definitions/](definitions/README.md)（统一 `Profile`、模型目录、工具与配置选项声明）与 [errors/](errors/README.md)（结构化错误契约）。
2. **宿主装配与会话边界层**：[server/](server/README.md)（跨会话服务宿主与卷锁管理）→ [session/](session/README.md)（`Session`、`ConversationRegistry`、正交 `Directive` 引擎、`InteractionChannel`、`probe`、`recover`、`rewind` 与 `watch`）。
3. **核心执行组合层**：[core/](core/README.md)（组织 [execution/](core/execution/README.md)、[sideband/](core/sideband/README.md)、[conversation/](core/conversation/README.md)、[context/](core/context/README.md)、[model/](core/model/README.md)、[tool/](core/tool/README.md)、[recall/](core/recall/README.md)、[surface/](core/surface/README.md) 与 [prompts/](core/prompts/README.md)）。
4. **存储、记录语义与协议层**：[records/](records/README.md)（正交键空间持久记录与重放校验）、[storage/](storage/README.md)（JSONL `Journal`、响应去重与 `VolumeLock`）、[llm/](llm/README.md)（Chat Completions 协议适配）。
5. **共享基础函数层**：[util/](util/README.md)（JSON 深拷贝与规范化、UUID、可注入时钟）。

## 文件与子模块说明

- [index.ts](index.ts)：包根唯一导出入口：
  - **值导出**：`createAgentServer`、`Session`、`defineProfile`、`defineTool`、`defineMcpTools`、`McpToolSource`、`validateProvider`、`modelBindingHash`、`splitModel`、`defaultProtocol`、`chatCompletions`、`openaiResponses`、`anthropicMessages`、`estimateInputTokens`、`ServiceError`、`ModelError`、`useClock`、`clock`、`SESSION_SCHEMA_VERSION` 及默认常量。
  - **类型导出**：`AgentServer`、`AgentServerOptions`、`SurfacePatch`、`SurfaceUpdateResult`、`ToolGroupUpdate`、`ToolListFilter`、`ServerToolEntry`、`SessionToolEntry`、`SessionToolStatus`、`SessionOverrideScope`、`SessionOverrideValue`、`SessionOverridesPatch`、`SessionOverridesLayer`、`SessionOverridesView`、`ConversationToolPool`、`ToolPoolOptions`、`ToolPoolMode`、`ToolDiscoveryMode`、`SidebandToolsMode`、`ToolOwner`、`ToolDelivery`、`CreateSessionOptions`、`ConversationHandle`、`ConversationRegistryHandle`、`InteractionChannel`、`ProfileDefinition`、`ProfileInput`、`CompletionPolicy`、`ToolDefinition`、`ApprovalPolicy`、`DirectiveControl`、`DirectiveBehavior`、`DirectiveOptions`、`DirectiveResult`、`SidebandSpec`、`SidebandCommit`、`SidebandOutcome`、`ProbeOptions`、`ProbeResult`、`RecoveryReport`、`RebindOptions`、`RewindOptions`、`RewindResult`、`SafePointsPage`、`InteractionRecord`、`ConversationRecord`、`SessionView`、`ActivityView`、`UsageView`、`ToolFactView`、`WatchEvent` 等全部公开声明、控制与只读视图类型。
  - 内部实现类（如 `ConversationTurnDriver`、`ConversationRegistry`、`InteractionChannelImpl`、`HostSurfaceSnapshot`、`CommitMutex`、`ToolRetirementTracker`、`Journal`、`VolumeLock`）及其私有状态不对外暴露；包根顶层不静态导入可选 peer `@modelcontextprotocol/sdk`。

| 子目录 | 职责概要 |
|---|---|
| [definitions/](definitions/README.md) | 统一 `Profile`、模型服务商、本机/MCP 工具与配置选项的声明工厂及静态校验 |
| [errors/](errors/README.md) | `ServiceError` 与 `ModelError` 错误类及稳定错误码边界 |
| [server/](server/README.md) | `createAgentServer` 装配、`implementationHash` 计算、会话句柄注册表与数据卷锁生命周期 |
| [session/](session/README.md) | 单会话协调、`ConversationRegistry`、正交 `Directive` 事务、`InteractionChannel`、`probe`、显式恢复、分支 `rewind` 与 `watch` |
| [core/](core/README.md) | 统一 ReActLoop、非侵入 `sideband`、闭合单元压缩、五车道工具调度、跨对话协作与只读表面视图组合层 |
| [records/](records/README.md) | 正交键空间持久记录的结构定义、构造器与冷重放校验 |
| [storage/](storage/README.md) | `node:sqlite` 卷锁、JSONL `Journal` 追加与尾修、响应正文去重与派生读索引 |
| [llm/](llm/README.md) | 单次 Chat Completions 流式请求发送、SSE 解码、合成推理字段兼容、双上限控制与错误分类 |
| [util/](util/README.md) | JSON 可持久化判定与深拷贝、规范化序列化、UUID 与可注入时钟 |
