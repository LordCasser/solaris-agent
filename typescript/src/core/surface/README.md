# `core/surface/` — 从持久事实派生的只读视图

`core/surface/` 负责从已提交的 JSONL 记录快照（以及必要的内存活跃状态摘要）计算调用方可见的各类只读视图：会话摘要、输入状态与进度、已提交模型响应、冻结请求预算、会话/对话活动快照、工具事实分页、工具事件惰性游标以及五项 Token 与缓存统计。

## 架构位置与职责边界

本模块是纯函数投影层，被 [session/](../../session/README.md) 的只读查询与 `watch` 观察流入口调用：

- **零副作用与零外部调用**：所有视图函数均基于传入的只读记录快照计算返回，不写 `Journal`、不读取磁盘附件正文、不调用宿主授权回调或模型协议（权限核验与快照固定由 `session/` 在外围完成）。
- **严格损坏检测**：在投影计算过程中，若发现持久记录违反结构不变量（如 `attempt` 最终确认分项大于总量、请求缺失归属字段、时间戳或摘要格式非法），立即抛出 `503 corrupt-session`，绝不静默跳过损坏记录而返回失真的统计或视图。

## 核心视图能力

1. **会话、输入与公开消息视图（`views.ts`、`inputs.ts`）**：
   - `sessionView`：生成 `Session.view()` 摘要（含 `status`、`capabilities`、可选 `metadata`、实现绑定三元组 `implementation`、`interactive`/`workflow` 的当前 `branch` 与 `active` 状态，以及 `loop` 的调度状态）。
   - `inputView` 与 `submissionView`：投影单条输入的当前阶段进度（`accepted`/`queued`/`generating`/`validating`/`workflow`/`conversation`）与 `Submission.wait()` 的五态结果（`completed`、`failed`、`cancelled`、`blocked`、`discarded`）。
   - `messagesView`：生成指定分支上的公开用户、助手（含完整有序 `blocks`）、工具回执与打断说明分页视图（剔除下标 `0` 的私有系统前缀与内部子对话消息）。打断说明是 `role: system`、`kind: interrupt` 的固定文案，占据其物理下标且只出现一次。`capabilities.interruptInTurn` 仅 `interactive` 为真。
2. **已提交响应与冻结上下文预算视图（`response.ts`、`context.ts`）**：
   - `responseView`：从指定 `requestRef` 的 `request.result` 提取 `{sessionId, requestRef, commitSeq, model, text, stop, blocks}`。
   - `contextBudgetView`：从指定 `requestRef` 提取冻结时的 `contextTokens`、`estimatedInputTokens`、`reservedOutputTokens`、`headroomTokens` 并计算非负 `remainingInputTokens`。
3. **活动快照与工具事件惰性游标（`activity.ts`、`toolEvents.ts`）**：
   - `sessionActivity`：汇总当前会话或指定 `conversationId` 下的对话运行状态、活跃模型请求（合并内存 `AttemptObservation` 的实时流式预览 `preview` 与累计 `usage`）及活跃工具调用列表。对话的 `activity` 只把“持久为 `running` 且运行时仍持有派发”的调用算作前台 `tool`；已交接（`backgrounded`）的调用即使底层仍在运行也不再是前台工具，轮次未收尾时呈现 `waiting`，收尾后为 `idle`。
   - `toolEventCursor`：提供按需逐条解释的惰性工具元数据游标（产出 11 字段 `ToolEvent`，含 `callRef`、`name`、`status`、起止时间与 SHA-256 `argsDigest`），供 `session.watch` 在 32 条通知预算内按序推送。`status` 与事实页共用 `statusOf`：交接调用交付 `backgrounded`，未保存的起止时间保持 `null`。
4. **工具事实分页（`facts.ts`、`factScope.ts`）**：
   - `factScope` 解析指定外部输入与可选 `investigationRef` 所涵盖的合法对话范围（含同树受监督委派子对话及 `rewind` 续行继承前缀）。
   - `toolFacts` 生成工具调用的事实分页：公开状态为 `not-executed`/`running`/`completed`/`failed`/`cancelled`/`unknown`/`backgrounded`，参数与证据只给内联小值或内容寻址引用，证据值不内联。
   - `statusOf` 是事实页与工具事件共用的状态规则。`completed` 需要已提交成功、证据和原声明配对。调度调用可先配对 ACK，成功工作终态还须保存实际投影；旧截点只呈现当时已有的工作事实。仍待派发的调用在公用事实中显示 `not-executed`。`backgrounded` 的底层工作可能仍在运行，调度服务可附带已提交的启动证据。
5. **五项 Token 用量与缓存覆盖率聚合（`usage.ts`、`usageScope.ts`）**：
   - `usageView` 在选定作用域（整个会话、指定 `requestId` 或指定 `investigationRef`）内遍历权威 `attempt` 集合，按 `totals`、`byModel`（完整 `providerId/modelId`）、`byOrigin` 与 `byPurpose`（`answer`/`summary`/`ask`/`recall`）聚合五项 Token 计数与双最终确认样本下的缓存命中率 `hitRate`、`inputCoverage` 和 `attemptCoverage`。`usageScope` 与 `activity` 同步核验 `purpose: 'recall'` 请求的 `recallFor`（关联原 answer、callRef、owner 及候选定位）。空闲摘要按 `operationId` 核验操作与唯一的 summary 请求，计入会话总量及 `manual-compaction` 分组。单输入查询只匹配业务输入归属。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [views.ts](views.ts) | 按通道类型投影 `manualCompact` 与 `interruptInTurn`，二者仅 `interactive` 为真。实现 `sessionView`、`submissionView`、`turnView` 与 `messagesView`；公开消息页投影打断说明 |
| [inputs.ts](inputs.ts) | 实现 `inputView`：派生单条输入的实时阶段进度（`progress`）与终态输出/错误视图。`pending` 投影为 `accepted` + `phase: pending`，并携带目标 `turnId`；认领前丢弃仍带原 `turnId` |
| [response.ts](response.ts) | 实现 `responseView`：投影指定 `requestRef` 的已提交完整模型响应与有序 `blocks` |
| [context.ts](context.ts) | 实现 `contextBudgetView`：投影指定 `requestRef` 的冻结上下文窗口预算快照 |
| [activity.ts](activity.ts) | 实现 `sessionActivity` 与 `visibleTurnBindings`：投影会话或指定对话的实时活动快照与流式预览 |
| [toolEvents.ts](toolEvents.ts) | 实现 `toolEventCursor`：在固定记录快照上提供惰性求值的 `ToolEvent` 元数据游标 |
| [factScope.ts](factScope.ts)、[facts.ts](facts.ts) | 实现工具事实的归属范围解析（`selectFactCalls`）、有界事实分页（`toolFacts`）及事实页与工具事件共用的状态规则（`statusOf`）。`backgrounded` 表示原工具调用已提交交接。底层工作状态由 Session 持有。公开值按字节分片由 [session/toolValue.ts](../../session/toolValue.ts) 接线 |
| [usageScope.ts](usageScope.ts)、[usage.ts](usage.ts) | 实现用量统计的作用域归属解析（`usageOwner`/`selectUsageAttempts`）与 `usageView` 多维 Token/缓存统计聚合 |
