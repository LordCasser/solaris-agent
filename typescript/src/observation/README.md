# `observation/` — 只读投影视图与 14 事件有界观察流（L5）

`observation/` 集中承载会话与对话的全部零副作用只读视图投影及 `WatchStream` 观察流，替代原 `core/surface/` 与 `session/watch.ts`，彻底消除与宿主表面目录 [surface/](../surface/README.md) 的命名冲突。

## 架构位置与职责边界

本模块位于 **L5**：向下消费 L0–L4 的记录与纯投影辅助函数（零磁盘写入、零宿主鉴权回调、零状态突变），为 [session/](../session/README.md) 提供同步只读 DTO 投影与有界异步事件流，并由包根 [index.ts](../index.ts) 导出公开视图与事件类型。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [watch.ts](watch.ts) | 实现 `SessionWatchObserver` 与 `WatchStream` / `WatchEvent`（覆盖 `snapshot`、`activity`、`delta`、`turn_*`、`conversation_state`、`tool`、`tool_progress`、`interaction`、`task_board`、`compaction_*` 与 `tools_changed` 共 14 类事件；双上限 `128` 条 / `1 MiB`，溢出抛 `503 slow-observer`） |
| [observation.ts](observation.ts) | 观察层出口：重导出 [llm/attempt.ts](../llm/attempt.ts) 中的 `AttemptObservation`、`DeltaBody`、`Observation` 与 `ObservationPort` |
| [views.ts](views.ts) | 纯同步投影 `SessionView`、`InspectorSessionView`（11 字段专用只读检视 DTO）、`SessionSummary`（`ok | unsupported_schema | corrupt`）、`ImplementationView`（含可选活动分支引用完整性诊断字段）、`TurnResultView`、`MessageView`、`MessagePage`、索引化四模式分页 `projectMessagesPage`（`MessagesPage`/`MessagesPageOptions`：紧凑 UTF-8 `maxBytes` 无洞连续扩展、单条保底、饱和 `hasOlder`/`hasNewer`、目标分支前台对话解析）与零正文 `pread` 摘要分页 `projectMessageSummaries`（`MessageSummaryPage`/`MessageSummariesOptions`/`MessageSummary`） |
| [activity.ts](activity.ts) | 纯同步经 `BranchMetaView` 零历史 `pread` 投影全会话或单对话 `ActivityView`（整合持久分支快照、活跃相位、在途请求、工具计数、待决 HITL 与 TaskBoard 摘要） |
| [usage.ts](usage.ts) | 基于持久 `attempt` 唯一计量事实（经 `BranchMetaView.allPhysicalAttempts()` 聚合全部物理分支且零历史 `pread`）投影 `UsageView` 并计算会话累计 Token（`cumulativeSessionTokens`） |
| [facts.ts](facts.ts) | 纯同步投影单条、分页及批量引用持久化工具调用事实（`ToolFactView` 补齐 `evidenceBytes`/`artifactRef`/`continuation`/`effectUncertain`，`projectToolFactsByRefs` 上限 256 / 保序去重 / 默认零 `artifacts/` I/O / `includeValues: true` 缺失或篡改报 `503 artifact-unavailable`，`projectToolValue`） |
| [response.ts](response.ts) | 优先走 `BranchMetaView.readRequestResponse` 浅读取（`<= 2` 日志行 + `<= 1` 附件）从固定快照投影单次冻结请求的规范响应视图（`ResponseView`） |
| [toolEvents.ts](toolEvents.ts) | 从提交变更集提取面向 `WatchStream` 的标准化工具元数据事件（`ToolEvent`） |
| [inputs.ts](inputs.ts) | 经 `BranchMetaView` 零全表 `pread` 投影并按时间排序会话或单对话的轮次进度列表（`TurnListEntry`） |
| [context.ts](context.ts) | 组合预算快照、当前 `CompactionView` 与派生闭合单元，投影 `ContextView` |
