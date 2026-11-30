# `core/surface/` — 无 IAM 过滤的纯同步只读视图投影

`core/surface/` 负责从已提交的 JSONL 正交记录快照（及必要的活跃内存预览状态）纯同步计算调用方可见的只读视图：会话与对话摘要、输入状态、已提交响应、冻结上下文预算、实时活动快照、工具事实分页、工具事件游标以及五项 Token/缓存统计。

## 架构位置与职责边界

本模块是零副作用的纯函数投影层，被 [session/](../../session/README.md) 的只读查询与 `watch` 观察流调用：

- **彻底移除业务 IAM 过滤**：不再执行三态 `authorize` 或 `sources` 来源权限裁剪；所有投影同步确定性计算，发现记录损坏立即抛出 `503 corrupt-session`。
- **正交多对话支持**：全部查询原生支持按 `conversationId` 作用域或全会话聚合读取。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [views.ts](views.ts) | 实现 `sessionView`、`conversationView`、`turnView` 与 `messagesView`（支持过滤或保留 `synthetic` 视图与有序 `blocks`） |
| [inputs.ts](inputs.ts) | 实现 `inputView`：从正交记录投影单条指令/输入的受理状态、实时阶段与终态结果 |
| [response.ts](response.ts) | 实现 `responseView`：投影指定 `requestRef` 的已提交完整模型响应与有序 `blocks` |
| [context.ts](context.ts) | 实现 `contextBudgetView`：投影指定 `requestRef` 的冻结上下文窗口预算快照与关联 `compactionViewId` |
| [activity.ts](activity.ts) | 实现 `projectActivityView`：汇总各对话生命周期、当前相位、活跃工具、实时 `activeHeadline` 与可选 `TaskBoardSummary` |
| [toolEvents.ts](toolEvents.ts) | 实现 `toolEventCursor`：按需惰性投影 `ToolEvent` 列表供 `watch` 推送 |
| [facts.ts](facts.ts) | 实现 `toolFacts` 与 `statusOf`：投影指定对话的工具调用事实分页（含状态、证据引用、续读句柄与关联 `interactionId`） |
| [usage.ts](usage.ts) | 实现 `usageView`：按 `totals`、`byModel`、`byConversation`、`byPurpose`（`turn`/`sideband`/`compaction`/`recall`）聚合五项 Token 计数与缓存命中率 |
