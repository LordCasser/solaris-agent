# `observation/` — 只读投影视图、零 I/O 产物归属与分片读取、18 事件有界观察流（L5）

`observation/` 集中承载会话与对话的全部零副作用只读视图投影、零磁盘 I/O 产物归属解析与受控验签只读产物切片（`artifacts.ts`）及 `WatchStream` 观察流，替代原 `core/surface/` 与 `session/watch.ts`，彻底消除与宿主表面目录 [surface/](../surface/README.md) 的命名冲突。

## 架构位置与职责边界

本模块位于 **L5**：向下消费 L0–L4 的记录与纯投影辅助函数（零磁盘写入、零宿主鉴权回调、零状态突变），为 [session/](../session/README.md) 提供同步只读 DTO 投影、零磁盘 I/O 产物溯源、受控只读产物分片与有界异步事件流，并由包根 [index.ts](../index.ts) 导出公开视图与事件类型。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [watch.ts](watch.ts) | 实现 L5.0 内部 `WatchHub`（19 槽位观察者引用计数、`activeTypeMask` 位掩码短路、零订阅 `delta` 快路径、按需单次 JSON 字节计量与按作用域 `emitActivity`）、`SessionWatchObserver` 与 `WatchStream` / `WatchEvent` / `WATCH_EVENT_TYPES`（19 规范判别值：`snapshot`、`activity`、`delta`、`turn_*`、`conversation_state`、`conversation_binding`［`ConversationBindingWatchEvent` 含可选 `fallbackReason?: BindingFallbackReason` / `ConversationBindingChangedField`］、`tool`、`tool_progress`、`interaction`、`task_board`、`compaction_*`［含可选 `stopReason`］、`tools_changed`、`skills_changed`、`usage`［`UsageWatchEvent` / `WatchUsageAttemptStatus` 收口为 `'succeeded' \| 'failed' \| 'cancelled'`］与 `attempt_retry`［`AttemptRetryWatchEvent` 的 `code` 放宽为 `string` 以如实发射策略重试的任意 `ModelError.code`］）、两级有界队列配置校验 `resolveWatchServerOptions`/`resolveWatchOptions`（`WatchServerOptions` / `WatchOptions` / `ConversationWatchOptions`；默认 `128` 条 / `1 MiB` / `coalesceDeltas: false`，硬范围 `[1, 16_384]` 条与 `[1 KiB, 64 MiB]` 字节）、互斥 `includeTypes`/`excludeTypes` 过滤（含 `snapshot` 统一过滤）与可选无损按对话流因果屏障 `delta` 合并（`chunks[]` 均摊 O(1) 拼接与增量 UTF-8 JSON 字节计量，溢出锁存 `503 slow-observer` 且不被后续 `close()` 覆写） |
| [artifacts.ts](artifacts.ts) | 实现零磁盘 I/O 产物归属解析 `resolveBranchArtifactSource` / `validateArtifactSourceInput`（`ArtifactSource`［`message_image.role` 纳入 `'event'`］、`ArtifactSourceOptions`）与受控分片读取 `readBranchArtifact` / `validateReadArtifactInput`（`ArtifactKind`、`ReadArtifactOptions`、`ArtifactSlice`［附带 `source: ArtifactSource`］、`DEFAULT_READ_ARTIFACT_LIMIT = 1 MiB`、`MAX_READ_ARTIFACT_LIMIT = 20 MiB`） |
| [observation.ts](observation.ts) | 观察层出口：重导出 [llm/attempt.ts](../llm/attempt.ts) 中的 `AttemptObservation`、`DeltaBody`、`Observation` 与 `ObservationPort` |
| [views.ts](views.ts) | 纯同步投影 `SessionView`、`BranchSummary` / `projectBranches`、`InspectorSessionView`、`SessionSummary`、`ImplementationView`（含可选 `invalidEfforts?`/`invalidFallbackBindings?` 诊断数组）、15 码单源派生 `modelRetryable`、`TurnResultView`、`MessageView`（支持 `role: 'event'` 含 `event?`/`meta?` 且深拷贝 `parts`/`blocks`/`toolCalls` 隔离活态缓存）、`MessagePage`、索引化四模式分页 `projectMessagesPage` 与零正文 `pread` 摘要分页 `projectMessageSummaries`（`VALID_MESSAGE_ROLES` 纳入 `'event'`，移除 `synthetic` 并新增 `event?: string`，`role === 'event'` 携带 ISO `createdAt`） |
| [activity.ts](activity.ts) | 纯同步经 `BranchMetaView` 零历史 `pread` 投影全会话或单对话 `ActivityView`（整合持久分支快照、活跃 `model` 与非空 `effort?`、活跃相位、在途请求、工具计数、待决 HITL 与 TaskBoard 摘要） |
| [usage.ts](usage.ts) | 基于持久 `attempt` 唯一计量事实（经 `BranchMetaView.allPhysicalAttempts()` 聚合全部物理分支且零历史 `pread`，容忍顶层 `usage: null`/`finalFields: null`、拒绝子字段 `null` 报 `503 corrupt-session`、全分组按真 Unicode 标量码点升序排序［`codePointAt`，使 `U+E000 < U+10000`］）投影 `UsageView`，并提供独立的确认下界累加器 `confirmedSessionTokensLowerBound`（仅累加 `finalFields` 确认的 `input`+`output`，溢出报 `503 usage-overflow`）与 `cumulativeSessionTokens` |
| [facts.ts](facts.ts) | 纯同步投影单条、分支可选全对话（`ToolFactsQueryOptions`）及批量引用持久化工具调用事实（`ToolFactView` 常驻零 `artifacts/` I/O 元数据 `callId`/`argumentsBytes`/`argumentsArtifactRef`/`argumentsOversized`/`preparedArtifactRef`/`schedule`［`{ batchRef, ack?, delivered? }`］/`evidenceBytes`/`artifactRef`/`continuation`/`effectUncertain`；`includeArguments?: boolean` 默认 `false`，开启时安全解析 `rawArguments`［超大省略］与 `prepared`［保留 `false`/`0`/`""`/`{}`，外置引用经防符号链接+SHA-256 验签失败报 `503 artifact-unavailable`］；`projectToolFactsByRefs` 上限 256 / 保序去重 / `includeValues` 与 `includeArguments` 独立控制，`projectToolValue`） |
| [response.ts](response.ts) | 优先走 `BranchMetaView.readRequestResponse` 浅读取（`<= 2` 日志行 + `<= 1` 附件）从固定快照投影单次冻结请求的规范响应视图（`ResponseView`） |
| [toolEvents.ts](toolEvents.ts) | 从提交变更集提取面向 `WatchStream` 的标准化工具事件（`ToolEvent`：含 `requestId`、`callId?`、`error?`、`errorCode?`、`effectUncertain?`、`argumentsBytes`、仅严格非内部标记且 UTF-8 `<= 4096` 内联时携带的 `rawArguments`［`MAX_WATCH_TOOL_RAW_ARGUMENTS_BYTES = 4096`］、`argumentsOversized?` 与 `schedule?`） |
| [inputs.ts](inputs.ts) | 经 `BranchMetaView` 零全表 `pread` 投影目标分支轮次进度列表（`TurnListEntry`、`TurnsQueryOptions`；省略 `conversationId` 解析目标分支 `foregroundConversationId`，显式缺失报 `404 conversation-not-found`，按物理接纳序排序） |
| [context.ts](context.ts) | 组合预算快照、深拷贝隔离的当前 `CompactionView` 与派生闭合单元，投影 `ContextView` |
