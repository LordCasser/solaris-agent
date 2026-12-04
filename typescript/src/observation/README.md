# `observation/` — 只读投影视图、零 I/O 产物归属与分片读取、18 事件有界观察流（L5）

`observation/` 集中承载会话与对话的全部零副作用只读视图投影、零磁盘 I/O 产物归属解析与受控验签只读产物切片（`artifacts.ts`）及 `WatchStream` 观察流，替代原 `core/surface/` 与 `session/watch.ts`，彻底消除与宿主表面目录 [surface/](../surface/README.md) 的命名冲突。

## 架构位置与职责边界

本模块位于 **L5**：向下消费 L0–L4 的记录与纯投影辅助函数（零磁盘写入、零宿主鉴权回调、零状态突变），为 [session/](../session/README.md) 提供同步只读 DTO 投影、零磁盘 I/O 产物溯源、受控只读产物分片与有界异步事件流，并由包根 [index.ts](../index.ts) 导出公开视图与事件类型。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [watch.ts](watch.ts) | 实现 `SessionWatchObserver` 与 `WatchStream` / `WatchEvent`（覆盖 `snapshot`、`activity`、`delta`、`turn_*`、`conversation_state`、第 18 类 `conversation_binding`［`ConversationBindingWatchEvent` / `ConversationBindingChangedField`］、`tool`、`tool_progress`、`interaction`、`task_board`、`compaction_*`［含可选 `stopReason`］、`tools_changed`、`skills_changed`、`usage`［`UsageWatchEvent` / `WatchUsageAttemptStatus`］与 `attempt_retry`［`AttemptRetryWatchEvent` / `RetryableModelCode`］共 18 类事件；双上限 `128` 条 / `1 MiB`，溢出抛 `503 slow-observer`） |
| [artifacts.ts](artifacts.ts) | 实现零磁盘 I/O 产物归属解析 `resolveBranchArtifactSource` / `validateArtifactSourceInput`（`ArtifactSource`、`ArtifactSourceOptions`）与受控分片读取 `readBranchArtifact` / `validateReadArtifactInput`（`ArtifactKind`、`ReadArtifactOptions`、`ArtifactSlice`［附带 `source: ArtifactSource`］、`DEFAULT_READ_ARTIFACT_LIMIT = 1 MiB`、`MAX_READ_ARTIFACT_LIMIT = 20 MiB`）：严格按跨语言确定性优先级与破平序解析 `p1.`（`CallMeta.p1` 最早 `(firstCommitSeq, changeIndex)`）与裸 `<64-hex>`（`(a1) evidence` → `(a2) args` → `(a3) prepared`［各自全量扫描最早 `(firstCommitSeq, changeIndex)`］→ `(b) RequestMeta.resultBody`［合并可见时间线与会计请求按 `(commitSeq, requestRef)`］→ `(c) CallMeta.continuationDigest` → `(d1) CallMeta.receiptImageRefs` 优先于 `(d2) MessageMeta.imageArtifactRefs`［`(conversationId, messageIndex)`］）；`readBranchArtifact` 切片前复用 `readVerifiedRegularArtifact` 执行防符号链接与整文件 SHA-256 验签 |
| [observation.ts](observation.ts) | 观察层出口：重导出 [llm/attempt.ts](../llm/attempt.ts) 中的 `AttemptObservation`、`DeltaBody`、`Observation` 与 `ObservationPort` |
| [views.ts](views.ts) | 纯同步投影 `SessionView`（含最新 `metadata` 与派生 `updatedAt`）、`BranchSummary` / `projectBranches`（按 `(createdSeq ASC, branchId ASCII ASC)` 排序、暖索引 0 正文 `pread`）、`InspectorSessionView`（11 字段专用只读检视 DTO）、`SessionSummary`（`ok | unsupported_schema | corrupt`）、`ImplementationView`（含可选活动分支引用完整性诊断字段）、15 码单源派生 `modelRetryable`（`RETRYABLE_FAILURES` 4 码 / `MODEL_FAILURES` 15 码，读期投射 `retryable` 不落盘）、`TurnResultView`、`MessageView`、`MessagePage`、索引化四模式分页 `projectMessagesPage` 与零正文 `pread` 摘要分页 `projectMessageSummaries` |
| [activity.ts](activity.ts) | 纯同步经 `BranchMetaView` 零历史 `pread` 投影全会话或单对话 `ActivityView`（整合持久分支快照、活跃 `model` 与非空 `effort?`、活跃相位、在途请求、工具计数、待决 HITL 与 TaskBoard 摘要） |
| [usage.ts](usage.ts) | 基于持久 `attempt` 唯一计量事实（经 `BranchMetaView.allPhysicalAttempts()` 聚合全部物理分支且零历史 `pread`，覆盖 `turn | sideband | probe | compaction | recall` 五类用途）投影 `UsageView` 并计算会话累计 Token（`cumulativeSessionTokens`） |
| [facts.ts](facts.ts) | 纯同步投影单条、分支可选全对话（`ToolFactsQueryOptions`）及批量引用持久化工具调用事实（`ToolFactView` 常驻零 `artifacts/` I/O 元数据 `callId`/`argumentsBytes`/`argumentsArtifactRef`/`argumentsOversized`/`preparedArtifactRef`/`schedule`［`{ batchRef, ack?, delivered? }`］/`evidenceBytes`/`artifactRef`/`continuation`/`effectUncertain`；`includeArguments?: boolean` 默认 `false`，开启时安全解析 `rawArguments`［超大省略］与 `prepared`［保留 `false`/`0`/`""`/`{}`，外置引用经防符号链接+SHA-256 验签失败报 `503 artifact-unavailable`］；`projectToolFactsByRefs` 上限 256 / 保序去重 / `includeValues` 与 `includeArguments` 独立控制，`projectToolValue`） |
| [response.ts](response.ts) | 优先走 `BranchMetaView.readRequestResponse` 浅读取（`<= 2` 日志行 + `<= 1` 附件）从固定快照投影单次冻结请求的规范响应视图（`ResponseView`） |
| [toolEvents.ts](toolEvents.ts) | 从提交变更集提取面向 `WatchStream` 的标准化工具事件（`ToolEvent`：含 `requestId`、`callId?`、`error?`、`errorCode?`、`effectUncertain?`、`argumentsBytes`、仅严格非内部标记且 UTF-8 `<= 4096` 内联时携带的 `rawArguments`［`MAX_WATCH_TOOL_RAW_ARGUMENTS_BYTES = 4096`］、`argumentsOversized?` 与 `schedule?`） |
| [inputs.ts](inputs.ts) | 经 `BranchMetaView` 零全表 `pread` 投影目标分支轮次进度列表（`TurnListEntry`、`TurnsQueryOptions`；省略 `conversationId` 解析目标分支 `foregroundConversationId`，显式缺失报 `404 conversation-not-found`，按物理接纳序排序） |
| [context.ts](context.ts) | 组合预算快照、当前 `CompactionView` 与派生闭合单元，投影 `ContextView` |
