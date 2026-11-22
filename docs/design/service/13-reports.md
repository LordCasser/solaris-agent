# 13. 用量读取与后续 Report

本章说明已交付的会话内多范围用量统计查询接口，以及后续跨会话时间窗与业务平均耗时报表（C-10）的演进设计。

- **当前已实现范围（v0.2.0）**：按会话（`session`）、按单条业务输入（`requestId`）以及按输入下特定调查（`requestId + investigationRef`）的五项 Token 计数、逐字段确认状态与缓存命中/覆盖率只读统计已在三语言交付（规格见 [usage-statistics](../../../openspec/specs/usage-statistics/spec.md)，底层计量模型见 [第 17 章](../runtime/17-model-identity-and-usage.md)）。
- **后续阶段目标设计**：跨会话按 UTC 时间窗和通道聚合的全局 `/report` 接口及输入平均耗时统计仍属后续扩展（§13.3）。

## 13.1 本次确定的读取范围

原生 SDK（`session.usage(query?)`）与参考 HTTP 交付层提供以下三个范围的只读用量查询：

```text
GET /channels/{channel}/sessions/{sessionId}/usage
GET /channels/{channel}/sessions/{sessionId}/usage?requestId=<外部输入ID>
GET /channels/{channel}/sessions/{sessionId}/usage?requestId=<外部输入ID>&investigationRef=<调查引用>
```

四个通道类型共用统一的响应结构与错误语义：

- **返回结构**：包含查询范围 `scope`、固定提交边界 `snapshot: { commitSeq }`、总体汇总 `totals`、按完整 `providerId/modelId` 分组的 `byModel` 以及按采样用途（`answer`、`summary`、`ask`）分组的 `byPurpose`。
- **五项字段与缓存指标**：每组统计均包含 `input`、`output`、`cacheRead`、`cacheWrite`、`reasoning` 的已观测总和、报告尝试数（`reportedAttempts`）、最终确认尝试数（`finalAttempts`）与未知尝试数（`unknownAttempts`），并单独提供基于双最终确认样本计算的缓存命中率 `hitRate`、`inputCoverage` 与 `attemptCoverage`（计算公式见 [第 17.5 节](../runtime/17-model-identity-and-usage.md#175-缓存指标与缺失覆盖)）。

## 13.2 原事实上的只读投影

会话内统计完全从当前会话已提交的 `(requestRef, attempt)` 记录实时派生，遵循以下工程约束：

1. **零副作用与零正文加载**：查询过程不写入日志、不截除未完成尾行、不调用模型或隐式触发 `recover`。由于响应只包含聚合数值与配置标识（不含消息正文、工具参数或证据），查询只需通过当前会话的基础 `read` 权限检查（空 `sources`），无需读取任何 `artifacts/` 附件文件，也不依赖旧业务代码或 BYOK 凭证可用。
2. **父子委派零重复计数**：无论查询整个会话还是某条包含多层委派子对话的 `requestId`，聚合器均直接遍历归属于该范围的底层 `attempt` 记录求和，不会将子对话小计与父对话统计重复叠加；在 `loop` 会话中，会话级查询自动涵盖全部历史轮次的消耗。
3. **观测计量与财务账单的边界**：统计值忠实反映本服务进程已成功落盘的协议报告值。若进程在远端模型已生成但本地尚未提交最终 `usage` 前发生崩溃，对应字段保留为未确认或未知（`null`），系统不会凭空补零或为了凑齐统计数字而重发模型请求。

## 13.3 延期的跨 session Report（后续阶段目标设计）

> **状态说明**：跨多个会话按时间窗口汇总 Token 用量与业务处理耗时的全局 `/report` 接口（对应 [PRD C-10](../../prd/delivery-plan.md)）**当前 v0.2.0 尚未实现**。

未来设计并实施跨会话报表接口时，需在现有单会话统计模型之上遵循以下聚合准则：

- **双时间轴归窗**：Token 消耗按每次 `attempt` 持久化的计量时间戳归入对应的 UTC 时间窗；业务请求的完成数与平均处理耗时（`terminalAt - acceptedAt`）则按外部输入的接纳时间戳（`acceptedAt`）归窗。
- **比率与均值加权计算**：跨会话或跨通道的总缓存命中率必须由有效样本的 `sum(finalCacheRead) / sum(finalCacheReadInput)` 重新计算；总体平均耗时必须按各通道已完成样本数加权计算，禁止对多个通道的平均数做简单算术平均。
- **按需引入可重建索引**：跨会话聚合仍以各会话的 JSONL 事实为唯一权威源；仅当全量扫描目录的查询延迟不可接受时，才引入可随时从 JSONL 全量重建的只读 SQLite 汇总索引。
