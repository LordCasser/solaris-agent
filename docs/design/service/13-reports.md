# 13. 用量统计接口与跨会话报表

> **架构状态说明**：本章定义单会话多维度只读用量查询契约，以及跨会话按时间窗口与角色画像（`Profile`）聚合的全局报表设计约束（底层五项 Token 归一化与缓存覆盖率定义见 [第 17 章](../runtime/17-model-identity-and-usage.md)）。

## 13.1 单会话多维度用量查询

原生 SDK（`session.usage(query?)`）与参考 HTTP 交付层围绕统一的 `/sessions/{sessionId}/usage` 路径提供多粒度统计视图：

```text
GET /sessions/{sessionId}/usage
GET /sessions/{sessionId}/usage?conversationId=<对话ID>&includeSubtree=true
GET /sessions/{sessionId}/usage?requestId=<指令ID>
```

返回结构统一包含：
- 查询作用域描述 `scope` 与快照物理边界 `snapshot: { commitSeq }`；
- 总体聚合 `totals`、按 `<providerId>/<modelId>` 分组的 `byModel`，以及按采样用途（`turn` 主轮采样与各 `sideband` 子类 `ask` / `compact` / `probe`）分组的 `byPurpose`；
- 每组均输出五项计数（`input`、`output`、`cacheRead`、`cacheWrite`、`reasoning`）的确认状态分布及前缀缓存指标（`hitRate`、`inputCoverage`、`attemptCoverage`）。

## 13.2 基于事件日志的零副作用聚合

1. **严格只读与零正文读取**：查询仅遍历已提交的 `attempt` 数值记录，不写日志、不调用模型、不加载 `artifacts/` 大体积证据附件。
2. **多对话拓扑去重**：查询会话全局或含后代子树的统计时，直接对归属集合内的底层 `attempt` 去重求和，不重复叠加父子对话账目。
3. **观测边界诚实性**：崩溃中断前未收到服务商确认的字段保持未确认或 `null`，绝不伪造补零。

## 13.3 跨会话全局时间窗报表（扩展设计边界）

面向多会话运营的全局 `/report` 聚合遵循三项原则：
- **双时间轴归窗**：Token 消耗按 `attempt` 发生时间戳归入 UTC 时间窗；`Turn` 处理耗时按对应 `Directive` 接纳时间戳归窗。
- **加权比率重算**：跨会话或跨 `Profile` 的总缓存命中率必须由有效样本的 $\sum \text{finalCacheRead} / \sum \text{finalCacheReadInput}$ 重新计算，严禁对各会话命中率取简单算术平均。
- **可重建派生汇总索引**：仍以各会话 `main.jsonl` 为唯一事实权威；当目录扫描延迟较高时，可维护随时支持全量重建的只读派生汇总表。
