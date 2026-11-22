# `core/surface/` — 从持久事实派生的只读视图

`core/surface/` 负责从已提交的 JSONL 记录快照（以及必要的内存活跃状态摘要）计算调用方可见的各类只读视图：会话摘要、输入状态与进度、已提交模型响应、冻结请求预算、会话/对话活动快照、已闭合工具事实分页、工具事件惰性游标以及五项 Token 与缓存统计。

## 架构位置与职责边界

本目录的父模块声明位于 [../surface.rs](../surface.rs)。本模块是纯函数投影层，被 [session/](../../session/README.md) 的只读查询与 `watch` 观察流入口调用：

- **零副作用与零外部调用**：所有视图函数均基于传入的只读记录快照计算返回，不写 `Journal`、不读取磁盘附件正文、不调用宿主授权回调或模型协议（权限核验与快照固定由 `session/` 在外围完成）。
- **严格损坏检测**：在投影计算过程中，若发现持久记录违反结构不变量（如 `attempt` 最终确认分项大于总量、请求缺失归属字段、时间戳或摘要格式非法），立即返回 `503 corrupt-session`，绝不静默跳过损坏记录。

## 核心视图能力

1. **会话、输入、公开消息与失败重试分类（`views.rs`、`inputs.rs`、`verdict.rs`）**：
   - `session_view` 与 `loop_view`：生成 `Session::view()` 摘要（含 `status`、`capabilities:{rewind, manualCompact, interruptInTurn}`、可选 `metadata`、实现绑定三元组 `implementation`、`interactive`/`workflow` 的当前 `branch` 与 `active` 状态，以及 `loop` 的调度状态）。`interruptInTurn` 与 `manualCompact` 仅 interactive 为 true。
   - `input_view` 与 `submission_view`：投影单条输入的当前阶段进度与 `Submission::wait()` 的五态结果（`completed`、`failed`、`cancelled`、`blocked`、`discarded`）；`model_retryable` 为模型协议失败码派生统一的 `retryable` 布尔提示。同轮打断的 `pending` 公开目标 `turnId`、`status=accepted`、`progress.phase=pending`，无输出且 `cancelRequested=false`；认领前 `discarded` 保留目标 `turnId` 与原因，不解析成执行范围。
   - `message_page`：生成指定分支上的公开用户、助手（含完整有序 `blocks`）、工具回执，以及物理槽上的打断说明（`role=system`、`kind=interrupt`、固定文案，只流出六个字段）。其它 system（含 `0` 号前缀）不公开。
   - `verdict.rs`：从已提交 `attempt` 记录还原已判定的模型失败码与脱敏诊断，供恢复收尾重放。
2. **已提交响应与冻结上下文预算视图（`response.rs`、`context.rs`、`request.rs`）**：
   - `request.rs` 解析并核对冻结请求的归属链（`owner`、阻塞压缩替换链、调查与子对话归属）。
   - `response_view`：从指定 `requestRef` 的 `request.result` 提取 `{sessionId, requestRef, commitSeq, model, text, stop, blocks}`。
   - `context_budget_view`：从指定 `requestRef` 提取冻结时的 `contextTokens`、`estimatedInputTokens`、`reservedOutputTokens`、`headroomTokens` 并计算非负 `remainingInputTokens`。
3. **活动快照与工具事件惰性游标（`activity.rs`、`tool_events.rs`）**：
   - `activity_view`：汇总当前会话或指定 `conversationId` 下的对话运行状态、活跃模型请求（合并内存 `AttemptObservation` 的实时流式预览与累计 `usage`）及活跃工具调用计数。失效决定或 `cancelled` 的最新 attempt 不再算在途，其预览不进入 `partials`；认领与打断说明不另计 `modelCalls`。
   - `ToolEventCursor`：提供按需逐条解释的惰性工具元数据游标（产出 11 字段 `ToolEvent`，含 `callRef`、`name`、`status`、起止时间与 SHA-256 `argsDigest`），供 `Session::watch` 在 32 条通知预算内按序推送。
4. **已闭合工具事实分页与五项 Token 统计（`facts.rs`、`fact_scope.rs`、`usage.rs`）**：
   - `fact_scope.rs` 与 `facts.rs` 解析指定外部输入与可选 `investigation_ref` 所涵盖的对话范围，生成已闭合工具调用的事实分页及参数/证据引用。工具事实只强制 `pending` 或带 `interrupt` 的输入持有 `turnId`；旧 `queued` / `discarded` 缺省或 `null` 的 `turnId` 仍不进入事实（`investigation-forbidden`），`queued` 的非空 `turnId` 仍是损坏。
   - `usage.rs` 在选定作用域内遍历权威 `attempt` 集合，按 `totals`、`byModel`（完整 `providerId/modelId`）、`byOrigin` 与 `byPurpose`（`answer`/`summary`/`ask`/`recall`，仅在实际登记过该类 attempt 时出现）聚合五项 Token 计数与双最终确认样本下的缓存命中率 `hitRate`、`inputCoverage` 和 `attemptCoverage`。`pending` 与认领前 `discarded` 的执行范围为空；纳入后沿共享 turn 归属。`cancelled` attempt 保留已确认计量，取消本身不另计 incomplete。`request.rs` 与 `activity.rs` 同步核验 `purpose = "recall"` 请求的 `recallFor` 归属链（关联原 `answer`、`callRef`、owner 与全部候选定位），并经 `manual_owner` 校验 `origin = "manual-compaction"` 摘要请求与操作记录/压缩范围的双向绑定（仅计入会话级统计，不落入单输入范围）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../surface.rs](../surface.rs) | 父模块声明与视图函数重导出 |
| [views.rs](views.rs) | 实现 `session_view`、`loop_view`、`submission_view`、`turn_view`、`message_page` 与 `model_retryable` |
| [inputs.rs](inputs.rs) | 实现 `input_view`：派生单条输入的实时阶段进度（`progress`）与终态输出/错误视图 |
| [verdict.rs](verdict.rs) | 实现 `judged_failure`：从已提交 `attempt` 记录提取已判定的失败码与脱敏诊断 |
| [request.rs](request.rs) | 实现冻结请求的键校验、三轴归属解析与阻塞压缩 `summary` 链追溯，供 `usage`、`context` 与 `response` 共用 |
| [response.rs](response.rs) | 实现 `response_view`：投影指定 `requestRef` 的已提交完整模型响应与有序 `blocks` |
| [context.rs](context.rs) | 实现 `context_budget_view`：投影指定 `requestRef` 的冻结上下文窗口预算快照 |
| [activity.rs](activity.rs) | 实现 `activity_view` 与 `visible_bindings`：投影会话或指定对话的实时活动快照与流式预览 |
| [tool_events.rs](tool_events.rs) | 实现 `ToolEventCursor`：在固定记录快照上提供惰性求值的 `ToolEvent` 元数据游标 |
| [fact_scope.rs](fact_scope.rs)、[facts.rs](facts.rs) | 实现工具事实的归属范围解析（`FactScope`）、调用状态归一化（`call_status`）与有界工具事实分页 |
| [usage.rs](usage.rs) | 实现 `usage_view`：多范围（会话、输入、调查）五项 Token 用量与缓存命中/覆盖率统计聚合 |
