# `observation/` — 只读投影视图与 14 事件有界观察流（L5）

`observation/` 集中承载会话与对话的全部零副作用只读视图投影及 `WatchStream` 观察流，替代原 `core/surface/` 与 `session/watch.ts`，彻底消除与宿主表面目录 [surface/](../surface/README.md) 的命名冲突。

## 架构位置与职责边界

本模块位于 **L5**：向下消费 L0–L4 的记录与纯投影辅助函数（零磁盘写入、零宿主鉴权回调、零状态突变），为 [session/](../session/README.md) 提供同步只读 DTO 投影与有界异步事件流，并由包根 [index.ts](../index.ts) 导出公开视图与事件类型。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [watch.ts](watch.ts) | 实现 `SessionWatchObserver` 与 `WatchStream` / `WatchEvent`（覆盖 `snapshot`、`activity`、`delta`、`turn_*`、`conversation_state`、`tool`、`tool_progress`、`interaction`、`task_board`、`compaction_*` 与 `tools_changed` 共 14 类事件；双上限 `128` 条 / `1 MiB`，溢出抛 `503 slow-observer`） |
| [observation.ts](observation.ts) | 观察层出口：重导出 [llm/attempt.ts](../llm/attempt.ts) 中的 `AttemptObservation`、`DeltaBody`、`Observation` 与 `ObservationPort` |
| [views.ts](views.ts) | 纯同步投影 `SessionView`、`ImplementationView`（含可选活动分支引用完整性诊断字段 `missingProfiles`/`invalidModels`/`missingInstructionPresets`/`missingSettlePresets`）、`TurnResultView`、`MessageView` 与分页 `MessagePage` |
| [activity.ts](activity.ts) | 纯同步投影全会话或单对话 `ActivityView`（整合持久分支快照、活跃相位、在途请求、工具计数、待决 HITL 与 TaskBoard 摘要） |
| [usage.ts](usage.ts) | 基于持久 `attempt` 唯一计量事实投影 `UsageView`（按会话/模型/用途/对话聚合五维 Token 与缓存命中率）并计算会话累计 Token（`cumulativeSessionTokens`） |
| [facts.ts](facts.ts) | 纯同步投影单条与批量持久化工具调用事实与产物值（`ToolFactView`） |
| [response.ts](response.ts) | 从固定快照投影单次冻结请求的完整规范响应视图（`ResponseView`） |
| [toolEvents.ts](toolEvents.ts) | 从提交变更集提取面向 `WatchStream` 的标准化工具元数据事件（`ToolEvent`） |
| [inputs.ts](inputs.ts) | 投影并按时间排序会话或单对话的轮次进度列表（`TurnListEntry`） |
| [context.ts](context.ts) | 组合预算快照、当前 `CompactionView` 与派生闭合单元，投影 `ContextView` |
