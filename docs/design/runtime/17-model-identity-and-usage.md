# 17. 模型身份、五维 Token 统计与 `usage-statistics@0.4.0`

> **架构状态说明**：本章定义 `v0.20.0`（Schema v7，三语言 100% 对齐的 **`usage-statistics@0.4.0`**）的 `<providerId>/<modelId>` 唯一模型身份、五维无重叠 Token 用量与 `finalFields` 逐字段确认机制、7 字段 `cache` 覆盖率公式、全五类 `purpose` 分账、`confirmedSessionTokensLowerBound` 独立确认下界，以及暖冷开逐字节等价的只读查询契约。

## 17.1 计量事实来源与唯一尝试身份

运行时在每次实际网络采样尝试（`attempt:<requestRef>:<n>`）记录中持久化封闭 4 态 `status`（`'pending' | 'succeeded' | 'failed' | 'cancelled'`，绝不写入不兼容的 `'interrupted'`）、五项可选非负安全整数 Token 计数（`input`、`output`、`cacheRead`、`cacheWrite`、`reasoning`）及已由协议流明确确认最终的字段集合 `finalFields`：

- **按 `(requestRef, number)` 唯一统计且零静默丢弃**：全部符合筛选条件的尝试——**包括无任何已报告用量的 `failed`、`cancelled` 与 `pending` 尝试**——均纳入 `attempts` 与 `incompleteAttempts` 计数；形态去重冲突报 `503 corrupt-session`。
- **顶层 `null` 容忍 vs 内层 `null` 严拒**：持久记录顶层可选 `attempt.usage` 或 `attempt.finalFields` 缺失或为 `null` 时视同无观测/无新增确认（绝不误报损坏）；`usage` 对象内某计量字段值为 `null`、负数、小数、布尔值或超安全整数一律报 `503 corrupt-session`。
- **单向累进快照与零双写账本**：同一 `attempt` 流式上报累计用量按字段更新累计快照（省略字段保留、不逐事件相加、不强制 `max`，最终确认不因较晚缺省降级）；统计直接从 `journal.jsonl` 与侧车 `AttemptMeta` 索引（记录真实 5 维可空字段与 `finalFields`）零正文只读聚合，暖开与删除侧车索引冷开产出逐字节等价结果。

## 17.2 唯一模型身份规范

1. **精确 `<providerId>/<modelId>` 格式**：`providerId` 不含 `/`，首个 `/` 之后的完整字符串为 `modelId`（允许内部继续含 `/`）。严格区分大小写，不做空白裁剪或模糊匹配。
2. **目录身份与远端 `wireModelId` 解耦**：不同目录项可映射到同一远端 `wireModelId`（例如区分不同区域网关或业务配额池），在冻结请求归属与 `byModel` 分组中始终按各自的冻结 `<providerId>/<modelId>` 独立核算，绝不用响应回传别名改名。
3. **历史统计与当前目录解耦**：即使 `updateSurface` 移除或更改了旧模型，只读统计仍按日志冻结的模型身份完整聚合返回。

## 17.3 五项归一化计数与 `UsageMetric` 覆盖结构

协议适配层共用宽容安全非负整数原语（子字段缺失或显式 `null` 视同未知，接受 `0..=2^53-1` 整值含 `12.0`），统一映射为五个互不重叠的非负整数：

| 字段 | 归一化定义与包含关系 |
|---|---|
| `input` | 本次请求的**完整输入 Token 总数**（已包含 `cacheRead` 与 `cacheWrite`，例如 Anthropic 归一为 `input_tokens + cache_read_input_tokens + cache_creation_input_tokens`） |
| `output` | 本次请求的**完整输出 Token 总数**（已包含计入输出的内部推理 `reasoning` 分项） |
| `cacheRead` | `input` 中命中远端前缀缓存读取的分项（汇总总量时不与 `input` 重复相加） |
| `cacheWrite` | `input` 中新写入远端前缀缓存的分项（汇总总量时不与 `input` 重复相加） |
| `reasoning` | `output` 中用于内部思考推理的分项（如 `reasoning_tokens` / Anthropic `output_tokens_details.thinking_tokens`；不与 `output` 重复相加） |

每个统计桶（`totals` 以及 `byModel`、`byConversation`、`byPurpose` 各组）均返回严格一致的结构：

```ts
export type UsageMetric = {
  /** 所有已报告值之和（可能含临时值）；空范围为 0，attempts > 0 且从未报告时为 null */
  readonly observed: number | null;
  readonly reportedAttempts: number;
  readonly finalAttempts: number;
};

export type UsageBucket = {
  readonly attempts: number;
  /** input 或 output 尚未最终确认的 attempt 数 */
  readonly incompleteAttempts: number;
  readonly tokens: {
    readonly input: UsageMetric;
    readonly output: UsageMetric;
    readonly cacheRead: UsageMetric;
    readonly cacheWrite: UsageMetric;
    readonly reasoning: UsageMetric;
    /** 仅当 incompleteAttempts === 0 时为 input.observed + output.observed，否则为 null */
    readonly total: number | null;
  };
  readonly cache: {
    readonly eligibleAttempts: number;          // input 与 cacheRead 同时最终确认的样本数
    readonly eligibleInputTokens: number;       // 上述样本的 input 总和
    readonly hitTokens: number;                 // 上述样本的 cacheRead 总和
    readonly hitRate: number | null;            // eligibleInputTokens > 0 时为 hitTokens / eligibleInputTokens，否则 null
    readonly attemptCoverage: number | null;    // attempts > 0 时为 eligibleAttempts / attempts，否则 null
    readonly inputCoverage: number | null;      // 全部 attempt 的 input 均最终确认且总和 > 0 时为 eligibleInputTokens / totalInput，否则 null
    readonly nonReadInputTokens: number | null; // 全部 input 与 cacheRead 均最终确认时为 sum(input - cacheRead)（含写缓存），空范围为 0，否则 null
  };
};
```

- **安全整数溢出守卫（`503 usage-overflow`）**：全部数字求和保持非负安全整数精度，一旦超出 `9007199254740991`（$2^{53} - 1$）三语言统一返回 **`503 usage-overflow`**，绝不舍入、饱和或忽略记录。
- **确定性分组排序**：`byModel`、`byConversation` 与 `byPurpose` 按真 ASCII / Unicode 标量码点升序排列（不依赖宿主系统 `locale`）。

## 17.4 五类采样用途分账与多对话/多分支不变量

| `purpose` 用途分类 | 涵盖的采样场景 | 归属与入账规则 |
|---|---|---|
| `turn` | 各 `Conversation` 主轮推理采样 | 归属发起该轮的 `conversationId` 与 `turnId`；重试或打断前已观测消耗独立入账 |
| `sideband` | 通过 `conversation.sideband` 发起的旁路采样（含 `conversation_ask`） | 保留原请求的模型与归属对话，与主轮独立分账 |
| `probe` | `conv.probe()` 只读进度探针 | 归属目标 `conversationId` |
| `compaction` | 后台异步、步前阻塞、上游溢出及手动 `compact()` 区间压缩 | 归属目标 `conversationId`，不冒充主轮业务输入 |
| `recall` | `recall_context` 辅助历史召回合成 | 归属目标 `conversationId` |

两项跨对话与跨分支统计不变量：
- **父子拓扑零重复累加**：`byModel`、`byConversation` 与 `byPurpose` 各自将同一范围内唯一 `attempt` 完整不重叠划分，各维度先对分子分母求和再算比率，不平均各组比率。
- **树状分支 `rewind` 保留真实历史消耗**：`rewind` 切至新分支后，原冻结分支上已发生的真实 `attempt` 消耗完整保留在会话统计与配额核算中。

## 17.5 `confirmedSessionTokensLowerBound` 与外部计费边界

- **`maxSessionTokens` 确认下界独立核算**：为防止单条不完整尝试将 `totals.tokens.total` 置为 `null` 而破坏水位保护，三语言统一实现独立的 `confirmedSessionTokensLowerBound`，遍历整会话全部物理分支唯一 `attempt`，**仅对已进入 `finalFields` 的 `input` 与 `output` 求和**（未确认临时值按 `0` 计入下界，溢出报 `503 usage-overflow`），驱动 `quota_paused` 与 `429 session-token-quota-reached { limit, actual }` 门控。
- **只读查询接口与定价外置**：`Session.usage(filter?)` 与 `SessionInspector.usage(filter?)` 支持整会话及按 `{ conversationId?, turnId?, purpose? }` 过滤，统一返回 `{ scope, snapshot: { commitSeq }, totals, byModel, byConversation, byPurpose }`，零附件盘读。SDK 核心不内置厂商单价表；宿主计费层直接按 `byModel` 中的五维 Token 事实与自有商业单价表核算多模型账单成本（参见 [待排期特性](../validation/deferred-features.md)）。
