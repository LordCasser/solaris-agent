# 17. 模型身份、token usage 与缓存统计

本章定义 `providerId/modelId` 唯一模型身份、五项 Token 用量计数与 `finalFields` 逐字段确认机制、重发/压缩/问答/委派场景下的入账规则、缓存命中率与覆盖率计算公式，以及会话内多范围只读统计接口。该能力已在三语言完整交付（规格见 [model-catalog](../../../openspec/specs/model-catalog/spec.md) 与 [usage-statistics](../../../openspec/specs/usage-statistics/spec.md)）。

## 17.1 当前已有的事实

运行时在每次模型采样尝试（`attempt`）记录中持久化五项可选 Token 计数（`input`、`output`、`cacheRead`、`cacheWrite`、`reasoning`）以及已由流终态确认的字段集合 `finalFields`：

- 同一 `attempt` 流式过程中的多次累计用量事件原地更新该 `attempt` 记录；因网络瞬态错误发起的重试则创建新的 `attempt` 记录。
- 每个冻结请求（`requestRef`）在顶层 `model` 字段固定所选目录身份 `providerId/modelId`，在协议载荷 `payload.model` 中固定实际发送给远端的 `wireModelId`。
- 会话统计接口直接从当前会话的 JSONL `attempt` 事实只读聚合得出，不维护需要双写对账的第二份累计账本；跨会话时间窗报表（[第 13.3 节](../service/13-reports.md#133-延期的跨-session-report)）则留作后续扩展。

## 17.2 唯一模型身份

```text
providerId/modelId  ──►  唯一模型目录项  ──►  锁定的协议类型、baseUrl、credentialRef、窗口能力与 wireModelId
        │
        └── 授权复核（authorize）、冻结请求归属、usage 按模型分组均使用同一完整 key
```

模型身份在整个 SDK 中遵循以下精确匹配规则：

1. **格式规范**：所有模型引用统一采用精确字符串 `<providerId>/<modelId>`。其中 `providerId` 不含斜杠 `/`，第一个 `/` 之后的全部字符构成 `modelId`（允许 `modelId` 内部继续包含 `/`，如自托管路由 `openrouter/deepseek/deepseek-r1`）。两部分均不能为空，严格区分大小写，不做空白裁剪（trim）、大小写折叠或 URL 解码匹配。
2. **目录身份与 Wire 名称解耦**：模型目录项可显式指定发送给远端 API 的 `wireModelId`（省略时默认等于 `modelId`）。例如 `gateway-cn/auditor` 与 `gateway-us/auditor` 可以配置相同的 `wireModelId: "gpt-4.1"`，但它们在权限核验、冻结请求记录与 `byModel` 用量统计中始终作为两个独立的模型身份分别核算，绝不根据响应体中的 `model` 字段反向猜测或合并。
3. **恢复一致性校验**：会话创建时锁定其所引用的完整 `providerId/modelId` 及其关联的协议、`baseUrl`、`wireModelId` 和窗口参数。恢复检查时若发现同名目录项的协议、地址或 `wireModelId` 已变更，会将未完结执行置为 `blocked`；而只读查询历史统计则直接读取请求记录中锁定的 `providerId/modelId`，即使当前部署目录已移除该模型也能正常返回历史用量。

## 17.3 五个计数与最终确认

协议适配层将服务商返回的原始 Token 字段统一归一为以下五个非负整数（未报告时为 `null`）：

| 字段 | 归一化定义与包含关系 |
|---|---|
| `input` | 本次请求的**完整输入 Token 总数**，已包含缓存读取（`cacheRead`）与缓存写入（`cacheWrite`）所涉及的输入部分 |
| `output` | 本次请求的**完整输出 Token 总数**，已包含计入输出的内部推理（`reasoning`）部分 |
| `cacheRead` | `input` 中命中远端缓存读取的分项（子集，汇总总输入时不再加到 `input` 上） |
| `cacheWrite` | `input` 中新写入远端缓存的分项（子集，汇总总输入时不再加到 `input` 上） |
| `reasoning` | `output` 中用于内部推理的分项（子集，汇总总输出时不再加到 `output` 上） |

展示总 Token 时按 `total = input + output` 派生（仅当两者均已知时计算）。以内置的 Chat Completions 协议为例：`prompt_tokens` 直接映射为 `input`，`completion_tokens` 直接映射为 `output`，`prompt_tokens_details.cached_tokens` 映射为 `cacheRead`，`completion_tokens_details.reasoning_tokens` 映射为 `reasoning`。若服务商响应中未出现某个子字段（如未返回 `cached_tokens`），该字段保持 `null`（未知），严禁根据模型名称猜测填 `0`。

每个字段在单次 `attempt` 中具有三种观测状态，由数值是否存在及字段名是否出现在 `finalFields` 集合中共同决定：

1. **未知（Unknown）**：字段值为 `null`，表示本次 `attempt` 未收到该字段的有效报告（记入 `unknownAttempts`）。
2. **已报告但未最终确认（Reported / Partial）**：字段具有非负整数值，但流在正常终态确认前中断，该字段未进入 `finalFields`（数值计入已观测总和并记入 `reportedAttempts`，但不计入 `finalAttempts`）。
3. **最终确认（Final）**：字段具有非负整数值且已由流结束前的终态用量块确认进入 `finalFields`（同时计入 `reportedAttempts` 与 `finalAttempts`）。

## 17.4 重发、压缩、ask 与委派怎样入账

会话内的所有模型采样均按实际发生的 `(requestRef, attempt)` 忠实入账，按请求用途（`purpose`）分为三类，并在统计视图的 `byPurpose` 中分别汇总：

| 用途（`purpose`） | 涵盖的采样场景 | 入账与归属规则 |
|---|---|---|
| `answer` | `generation` 生成、`workflow` 直接请求、`interactive` 主轮回答、阶段调查与委派子对话的主轮回答 | 归属于发起该请求的外部 `Submission`（及所属调查 `investigationRef`）；因瞬态错误重试产生的多次 `attempt` 全部入账 |
| `summary` | 阻塞上下文压缩（§8.5）发起的摘要采样 | 归属于触发本次压缩的对话及当前外部 `Submission`；即使压缩后因仍超预算而未被采用，已发生的采样消耗依然入账 |
| `ask` | 跨对话 `conversation_message(mode="ask")`（§12.3）发起的无工具快照问答 | 归属于**发起询问的发送方对话**及其所属外部 `Submission`，不计入被询问目标对话的账下 |

此外遵循两项不变量：

- **父子委派不重复累加**：当按整個 `Session` 或按外部输入 `requestId` 聚合时，直接遍历归属于该范围的所有底层 `attempt` 求和，绝不先算子对话小计再把父对话汇总叠加一遍。
- **Rewind 分支保留真实消耗**：执行 `rewind` 切换到新分支后，原冻结分支上已经发生过的模型 `attempt` 仍保留在会话总账（`scope = session`）以及对应旧 `requestId` 的统计中，不会因为逻辑上下文分叉而抹除历史真实消耗。

## 17.5 缓存指标与缺失覆盖

在统计汇总视图中，除了五个字段各自的累加值与计数覆盖外，运行时还针对输入缓存读取提供独立的覆盖率与命中率指标，防止未报告缓存字段的样本稀释真实命中率：

设汇总范围内的总 `attempt` 数为 $N_{\text{total}}$：

- **`finalCacheReadInput`**：在同时拥有**最终确认（Final）**的 `input` 与**最终确认（Final）**的 `cacheRead` 的 `attempt` 子集中，`input` 的总和（作为缓存命中率的有效分母）。
- **`finalCacheRead`**：在同一有效子集中，`cacheRead` 的总和（作为缓存命中率的有效分子）。
- **`hitRate`（缓存命中率）**：当 $\text{finalCacheReadInput} > 0$ 时，定义为：
  $$\text{hitRate} = \frac{\text{finalCacheRead}}{\text{finalCacheReadInput}}$$
  当 $\text{finalCacheReadInput} = 0$ 时，`hitRate` 为 `null`。
- **`attemptCoverage`（尝试覆盖率）**：同时具备最终确认 `input` 和最终确认 `cacheRead` 的 `attempt` 数量占 $N_{\text{total}}$ 的比例。
- **`inputCoverage`（输入 Token 覆盖率）**：`finalCacheReadInput` 占全部已最终确认 `input` 总和的比例。

通过将 `hitRate` 与 `inputCoverage`、`attemptCoverage` 并列返回，调用方可以立即区分“缓存命中率确实为 0%”与“上游网关根本没有返回 `cached_tokens` 字段（覆盖率为 0%）”。

## 17.6 读取接口与恢复边界

原生 SDK（`session.usage(query?)`）与参考 HTTP 交付层提供三个粒度的只读统计查询：

```text
GET /channels/{channel}/sessions/{sessionId}/usage
GET /channels/{channel}/sessions/{sessionId}/usage?requestId=<外部输入ID>
GET /channels/{channel}/sessions/{sessionId}/usage?requestId=<外部输入ID>&investigationRef=<调查引用>
```

查询行为遵循以下边界：

1. **原子快照与结构**：先固定会话当前的已提交快照（记录 `commitSeq`），再按指定范围（整个 `session`、单条外部输入 `requestId`，或该输入下的特定调查子树 `investigationRef`）计算 `totals`、`byModel`（按锁定 `providerId/modelId` 分组）与 `byPurpose`（`answer`/`summary`/`ask`）。
2. **基础读取授权与零附件加载**：统计查询仅返回数字聚合与配置标识，不暴露任何提示词、消息正文、工具参数或证据内容。因此查询只需通过会话基础 `read` 授权（传入空 `sources`），无需加载任何 `artifacts/` 附件文件，也不依赖旧业务代码或 BYOK 密钥可用。
3. **错误语义**：会话不存在返回 `404 session-not-found`；指定的 `requestId` 或 `investigationRef` 不存在或不属于该输入时返回 `404`；传入 `investigationRef` 但未传 `requestId` 时返回 `400`；基础读取权被拒返回 `403 forbidden`，授权未知或日志损坏返回 `503`。

## 17.7 三语言的落点

TypeScript、Python、Rust 三套原生实现共享相同的 `UsageSnapshot` 数据结构、五项字段定义、`finalFields` 确认规则与缓存覆盖率公式，并在各自存储与表面投影层（`core/surface/`、`core/model/`）以纯函数从已提交 `attempt` 集合派生统计视图，由跨语言契约脚本 `scripts/check-model-usage-contract.py` 对拍验证。

## 17.8 参考依据与采用范围

本设计参考了以下外部实现与官方协议规范：

- **Grow（`87e71b4dbef78ffceeabce807c15b02882806e2c`）**：参考其使用 `<provider>/<model>` 作为唯一目录键、将同一 `wireModelId` 的不同目录项分开统计，以及单独追踪已知缓存样本输入分母（`cacheReadKnownInputTokens`）以避免未知样本稀释命中率的做法。
- **OpenAI Chat Completions 规范**：依据官方 Streaming Events 与 Token Counting 说明，将 `prompt_tokens` 作为完整输入、`completion_tokens` 作为完整输出，并将 `cached_tokens` 和 `reasoning_tokens` 作为对应总量的细分项处理。
