# `core/surface/` — 从持久事实派生的只读视图

`core/surface/` 负责从已提交的 JSONL 记录快照（以及必要的内存活跃状态摘要）计算调用方可见的各类只读视图：会话摘要、输入状态与进度、已提交模型响应、冻结请求预算、会话/对话活动快照、已闭合工具事实分页、工具事件惰性游标以及五项 Token 与缓存统计。

## 架构位置与职责边界

本模块是纯函数投影层，被 [session/](../../session/README.md) 的只读查询与 `watch` 观察流入口调用：

- **零副作用与零外部调用**：所有视图函数均基于传入的只读记录快照同步计算返回，不写 `Journal`、不读取磁盘附件正文、不调用宿主授权回调或模型协议（权限核验与快照固定由 `session/` 在外围完成）。
- **严格损坏检测**：在投影计算过程中，若发现持久记录违反结构不变量（如 `attempt` 最终确认分项大于总量、请求缺失归属字段、时间戳或摘要格式非法），立即抛出 `503 corrupt-session`，绝不静默跳过损坏记录。

## 核心视图能力

1. **快照索引与请求归属闭包（`snapshot.py`）**：
   - 按记录键前缀索引 `request:<ref>`、`attempt:<ref>:<number>` 与 `turn:<turnId>`，处理同一 `(requestRef, number)` 的新旧键混存裁决，并沿 `summaryFor` 回溯阻塞压缩摘要链的业务归属（`owner`、`checked_owner`、`checked_conversation`）。
2. **会话、输入、公开消息与失败重试分类（`views.py`、`inputs.py`）**：
   - `session_view`：生成 `Session.view()` 摘要（含 `status`、`capabilities`、可选 `metadata`、实现绑定三元组 `implementation`、`interactive`/`workflow` 的当前 `branch` 与 `active` 状态，以及 `loop` 的调度状态）。`capabilities.interruptInTurn` 仅 `interactive` 为 true。
   - `input_view` 与 `submission_view`：投影单条输入的当前阶段进度与 `Submission.wait()` 的五态结果（`completed`、`failed`、`cancelled`、`blocked`、`discarded`）；`model_retryable` 为模型协议失败码派生统一的 `retryable` 布尔提示。`pending` 打断输入公开 `accepted`、`progress.phase=pending`、`delivery=pending` 和目标 `turnId`，不继承该轮输出，也不显示为本地采样。
   - `message_page` / `history_page`：生成指定分支上的公开用户、助手（含完整有序 `blocks`）与工具回执消息分页视图（剔除 `0` 号私有系统前缀）。同轮打断说明从原物理 index 投影一次 `role=system, kind=interrupt` 与固定文案，不跳号、不在读取时插入。
3. **已提交响应与冻结上下文预算视图（`response.py`、`context.py`）**：
   - `response_view`：从指定 `requestRef` 的 `request.result` 提取 `{sessionId, requestRef, commitSeq, model, text, stop, blocks}`。
   - `context_budget`：从指定 `requestRef` 提取冻结时的 `contextTokens`、`estimatedInputTokens`、`reservedOutputTokens`、`headroomTokens` 并计算非负 `remainingInputTokens`。
4. **活动快照与工具事件惰性游标（`activity.py`、`tool_events.py`）**：
   - `session_activity`：汇总当前会话或指定 `conversationId` 下的对话运行状态、活跃模型请求（合并内存 `AttemptObservation` 的实时流式预览 `partials` 与累计 `usage`）及活跃工具调用计数。被打断 attempt 为 `cancelled` 或已有 `interrupt:<requestRef>:<attempt>` 时，请求阶段是 `cancelled`，旧预览不计入在跑；冷开无 runtime 时不把 pending 显示成采样中。
   - `iter_tool_events`：提供按需逐条解释的惰性工具元数据生成器（产出 11 字段 `ToolEvent`，含 `callRef`、`name`、`status`、起止时间与 SHA-256 `argsDigest`），供 `Session.watch` 在 32 条通知预算内按序推送。
5. **已闭合工具事实分页与五项 Token 统计（`facts.py`、`fact_scope.py`、`usage.py`）**：
   - `fact_scope.py` 与 `facts.py` 解析指定外部输入与可选 `investigation_ref` 所涵盖的对话范围，生成已闭合工具调用的事实分页及参数/证据引用。`pending`、`queued` 和未纳入的 `discarded` 没有主轮范围。
   - `usage_view` 在选定作用域内遍历权威 `attempt` 集合，按 `totals`、`byModel`（完整 `providerId/modelId`）、`byOrigin` 与 `byPurpose`（`answer`/`summary`/`ask`）聚合五项 Token 计数与双最终确认样本下的缓存命中率 `hitRate`、`inputCoverage` 和 `attemptCoverage`。`cancelled` 保留已确认计量，两项总量都已确认时不因此多记未完成。`pending` 与未纳入的 `discarded` 给出空范围。旧记录中普通 queued/discarded 输入的空 `turnId` 仍可读取；带失效决定的输入须有目标 `turnId`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出各视图投影函数 |
| [snapshot.py](snapshot.py) | 实现记录快照分类索引、`attempt` 混键裁决与请求归属闭包校验（`owner`/`checked_owner`/`checked_conversation`） |
| [views.py](views.py) | 实现 `session_view`、`submission_view`、`message_page`、`history_page` 与 `model_retryable` |
| [inputs.py](inputs.py) | 实现 `input_view`：派生单条输入的实时阶段进度（`progress`）与终态输出/错误视图 |
| [response.py](response.py) | 实现 `response_view`：投影指定 `requestRef` 的已提交完整模型响应与有序 `blocks` |
| [context.py](context.py) | 实现 `context_budget`：投影指定 `requestRef` 的冻结上下文窗口预算快照 |
| [activity.py](activity.py) | 实现 `session_activity` 与 `visible_turn_bindings`：投影会话或指定对话的实时活动快照与流式预览 |
| [tool_events.py](tool_events.py) | 实现 `iter_tool_events`：在固定记录快照上提供惰性求值的 `ToolEvent` 元数据生成器 |
| [fact_scope.py](fact_scope.py)、[facts.py](facts.py) | 实现工具事实的归属范围解析、调用状态归一化与有界工具事实分页（`tool_facts`） |
| [usage.py](usage.py) | 实现 `usage_view`：多范围（会话、输入、调查）五项 Token 用量与缓存命中/覆盖率统计聚合 |
