# 13. 用量统计接口与跨会话报表

> **架构状态说明**：本章定义 `v0.20.0`（Schema v7，三语言齐平的 **`usage-statistics@0.4.0`**）单会话多维度只读用量查询契约，以及面向宿主运营平台的跨会话时间窗报表设计边界（底层五维归一化、7 字段 `cache` 覆盖率与 `confirmedSessionTokensLowerBound` 定义见 [第 17 章](../runtime/17-model-identity-and-usage.md)）。

## 13.1 单会话多维度用量查询（`Session.usage` / `SessionInspector.usage`）

原生 SDK（`session.usage(filter?)` 与无锁 `inspector.usage(filter?)`）及参考 HTTP 交付层提供统一的多维度统计视图：

```text
GET /sessions/{sessionId}/usage
GET /sessions/{sessionId}/usage?conversationId=<对话ID>
GET /sessions/{sessionId}/usage?turnId=<轮次ID>
GET /sessions/{sessionId}/usage?purpose=turn|sideband|probe|compaction|recall
```

返回结构在 TypeScript、Python、Rust 三语言中逐字段等价，并严格包含：
- 查询作用域描述 `scope: { conversationId?, turnId?, purpose? }` 与快照物理边界 `snapshot: { commitSeq }`；
- 总体聚合 `totals`，以及按真 ASCII / Unicode 标量码点升序排列的三组完整不重叠划分：**`byModel`**（冻结 `<providerId>/<modelId>`）、**`byConversation`** 与 **`byPurpose`**（全 5 类用途：`turn` / `sideband` / `probe` / `compaction` / `recall`）；
- 每个桶均包含：`attempts`、`incompleteAttempts`（`input` 或 `output` 尚未最终确认的尝试数）、`tokens: { input, output, cacheRead, cacheWrite, reasoning, total }`（五项各为 `UsageMetric = { observed, reportedAttempts, finalAttempts }`，`total` 仅在 `incompleteAttempts === 0` 时返回 `input + output`，否则 `null`）以及 7 字段 `cache: { eligibleAttempts, eligibleInputTokens, hitTokens, hitRate, attemptCoverage, inputCoverage, nonReadInputTokens }`。

## 13.2 基于事件日志与侧车索引的零副作用聚合

1. **严格只读、零正文盘读且暖冷逐字节等价**：查询仅基于已提交 `attempt` 计量事实与侧车 `AttemptMeta` 索引聚合，不写日志、不调用模型、不加载 `artifacts/` 附件正文；删除衍生索引冷开与热索引暖开产出逐字节等价结果。
2. **全尝试纳入与溢出守卫**：全部符合筛选条件的唯一 `(requestRef, number)` 尝试（含无用量的 `failed` / `cancelled` / `pending`）均纳入统计；顶层 `attempt.usage === null` / `finalFields === null` 容忍为无观测，内层字段 `null` 报 `503 corrupt-session`；安全整数求和超 `9007199254740991` 报 **`503 usage-overflow`**。
3. **父子拓扑零重复与全分支实耗保留**：各维度先对分子分母求和再算比率，不重复叠加父子账目；`rewind` 切分支后冻结分支上的真实 `attempt` 消耗继续保留在统计中。

## 13.3 跨会话全局时间窗报表与外置计费（宿主扩展边界）

面向多会话运营的全局 `/report` 聚合与法币账单核算由宿主上层基于 SDK 只读接口（如 `server.listSessionSummaries()` + 无锁 `server.inspectSession(id).usage()`）构建，遵循三项原则：
- **双时间轴归窗**：Token 消耗按 `attempt` 发生时间戳归入 UTC 时间窗；`Turn` 处理耗时按对应轮次接纳时间戳归窗。
- **加权比率重算**：跨会话或跨 `Profile` 的总缓存命中率必须由有效样本的 $\sum \text{hitTokens} / \sum \text{eligibleInputTokens}$ 重新计算，严禁对各会话 `hitRate` 取简单算术平均。
- **外置商业单价核算**：SDK 保持纯粹的五维 Token 与缓存事实输出，不内置供应商价格表；宿主计费层按 `byModel` 中的冻结 `<providerId>/<modelId>` 与自身合同单价计算多模型费用。
