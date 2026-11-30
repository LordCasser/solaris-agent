# 17. 模型身份、五维 Token 统计与缓存覆盖率

> **架构状态说明**：本章定义 `<providerId>/<modelId>` 唯一模型身份、五项无重叠 Token 用量计数与 `finalFields` 逐字段流式确认机制、主轮推理与 `sideband` 旁路采样的分账规则、缓存命中率与覆盖率计算公式，以及会话内多维度只读统计契约。

## 17.1 计量事实来源

运行时在每次实际网络采样尝试（`attempt:<requestRef>:<n>`）记录中持久化五项可选 Token 计数（`input`、`output`、`cacheRead`、`cacheWrite`、`reasoning`）及已由流终态确认的字段集合 `finalFields`：

- 同一 `attempt` 流式传输期间多次上报的累计 `usage` 原地更新该记录；因瞬态故障触发的重试新建独立 `attempt` 记录。
- 每个冻结请求 `request:<requestRef>` 固定记录所选目录身份 `<providerId>/<modelId>` 及发往远端网关的 `wireModelId`。
- 统计查询直接从当前会话 `main.jsonl` 的已提交 `attempt` 事实只读聚合，不维护需要双写对账的冗余累加器。

## 17.2 唯一模型身份规范

1. **精确 `<providerId>/<modelId>` 格式**：`providerId` 不含 `/`，首个 `/` 之后的完整字符串为 `modelId`（允许内部继续含 `/`）。严格区分大小写，不做空白裁剪或模糊匹配。
2. **目录身份与远端 `wireModelId` 解耦**：不同目录项可映射到同一远端 `wireModelId`（例如区分不同区域网关或不同业务配额池），在冻结请求归属与 `byModel` 统计中始终按各自的 `<providerId>/<modelId>` 独立核算。
3. **历史统计与当前目录解耦**：即使服务升级后从目录移除了某个旧模型，只读统计仍直接按日志锁定的模型身份正常聚合返回。

## 17.3 五项归一化计数与三种确认状态

协议适配层将不同服务商的原始计数字段统一映射为以下五个非负整数（未报告时严格保持 `null`，绝不凭空填 `0`）：

| 字段 | 归一化定义与包含关系 |
|---|---|
| `input` | 本次请求的**完整输入 Token 总数**（已包含 `cacheRead` 与 `cacheWrite` 涉及的输入部分） |
| `output` | 本次请求的**完整输出 Token 总数**（已包含计入输出的内部推理 `reasoning` 部分） |
| `cacheRead` | `input` 中命中远端前缀缓存读取的分项（汇总总输入时不再与 `input` 重复相加） |
| `cacheWrite` | `input` 中新写入远端前缀缓存的分项（汇总总输入时不再与 `input` 重复相加） |
| `reasoning` | `output` 中用于内部思考推理的分项（汇总总输出时不再与 `output` 重复相加） |

每个字段在单次 `attempt` 中依据数值存在性与是否进入 `finalFields` 区分三种状态：**未知（Unknown，`null`）**、**流中途已报告但未终态确认（Reported）**与**流正常结束最终确认（Final）**。

## 17.4 主轮采样、旁路采样与多对话拓扑的分账规则

会话内发生的每一次 `attempt` 均按采样用途（`purpose`）准确归类并在 `byPurpose` 中分别汇总：

| 用途分类 | 涵盖的采样场景 | 归属与入账规则 |
|---|---|---|
| `turn` | 各 `Conversation` 在 `Sampling` 阶段发起的主轮推理与工具规划采样 | 归属于当前 `conversationId` 及其活跃 `turnId`（以及触发或并入该轮的 `Directive`）；瞬态重试或被 `interrupt` 中断前已观测到的消耗如实入账 |
| `sideband`（细分子类：`ask` / `compact` / `probe` / 自定义 `kind`） | 通过 `conversation.sideband`（[第 10 章](10-convenience.md)）发起的一切旁路派生采样 | 压缩（`compact`）与探针（`probe`）归入目标 `conversationId` 自身；跨对话咨询（`conversation_ask`）归入**发起咨询的调用方对话**账下，同时保留 `sidebandKind` 供精细审计 |

两项跨对话与跨分支统计不变量：
- **父子拓扑零重复累加**：按整个 `Session` 聚合时直接遍历会话内全部底层 `attempt` 求和，绝不将子对话小计与父对话消耗重复叠加。
- **树状分支 `rewind` 保留真实历史消耗**：执行 `rewind` 切换至新分支后，原冻结分支上已真实发生过的网络采样消耗继续保留在会话总账（`scope = session`）中，确保统计数据与外部供应商真实计费一致。

## 17.5 缓存命中率与有效样本覆盖率

为防止未返回缓存字段的网关样本稀释真实 Prefix KV Cache 命中率，统计视图同时输出有效分母覆盖率：

- **`finalCacheReadInput`**：在同时具备最终确认 `input` 与最终确认 `cacheRead` 的有效 `attempt` 子集中，`input` 的总和；
- **`finalCacheRead`**：同一有效子集中 `cacheRead` 的总和；
- **`hitRate`**：当 $\text{finalCacheReadInput} > 0$ 时为 $\text{finalCacheRead} / \text{finalCacheReadInput}$，否则为 `null`；
- **`attemptCoverage` / `inputCoverage`**：有效缓存样本占总尝试数及已确认总输入的比例，使调用方能一眼区分“缓存未命中（`hitRate = 0`）”与“网关未上报缓存指标（`attemptCoverage = 0`）”。

## 17.6 多维度只读查询接口

原生 SDK（`session.usage(query?)`）与参考 HTTP 层（`GET /sessions/{sessionId}/usage`）支持按以下范围只读查询：

- **全会话范围**（默认）：汇总会话内所有对话、所有轮次与旁路采样的完整消耗；
- **单对话范围**（`?conversationId=<cid>&includeSubtree=true|false`）：汇总指定对话（或含其后代子树）的消耗；
- **单指令 / 单轮范围**（`?requestId=<directiveId>` 或 `?turnId=<turnId>`）：汇总特定交互轮次的消耗。

统计接口仅输出聚合数值与模型标识，不加载任何 `artifacts/` 附件正文。
