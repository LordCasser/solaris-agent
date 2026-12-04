# 8. ContextManager：闭合上下文单元、协议感知预算与选择性区间压缩

> **架构演进说明**：本章定义 `v0.20.0`（Schema v7，`context-compaction@0.4.0`）每个 `Conversation` 实例内置的上下文管理器（`ContextManager`），涵盖**协议感知动态窗口预算核算与 L2/L4 分离的 O(1) 确认输入校准**、**包含原子 `event` 单元的闭合上下文单元（`ContextUnit`）**、**OpenAI `strict: true` `CompactionPlanSchema` 与最长可容纳前缀拟合 `[u_1..u_k]`**，以及解耦输出预算/推理强度的异步、阻塞与上游溢出恢复同构压缩引擎。

## 8.1 协议感知动态窗口预算与 L2/L4 分离 O(1) 确认输入校准

在每次进入步前汇合阶段（`BoundaryCommit`）准备模型请求时，`ContextManager` 根据当前对话最新生效的 `activeBinding`（若失效则经 `bindingFallback` 内存等效解析）与目标模型有效 `provider.type`，实时计算本次请求的最大可用输入预算 $B$：

$$B = W(\text{model}) - O(\text{reservedOutputTokens}) - H$$

- $W$：目标模型目录声明的总上下文窗口 `contextTokens`；
- $O$：本次请求预留的最大输出上限（含内部推理预算）；
- $H$：窗口安全余量 `headroomTokens`（缺省 $\max(1024, \lceil 0.05 W \rceil)$）；
- **原始静态估值 $E_{\text{raw}}$（协议感知 L2 `llm/estimate`）**：按目标模型实际 `provider.type`（`chat-completions` / `openai-responses` / `anthropic-messages`）经独立 L2 `llm/estimate` 模块（先统一剥离内联活图片 `parts` 防 Base64 灌水，单独核算视觉瓦片）计量出站字节估算，使 `openai-responses` 推理摘要与 `anthropic-messages` 块结构均如实纳入预算。

### L2/L4 分离的严格 O(1) 同路由向上动态输入校准

针对代码、CJK 或高密度 JSON 载荷可能导致静态字节估算偏低的问题，运行时引入保守的向上动态校准系数 $\alpha \in [1.0, 2.5]$，并严格划分 **L2 物理存储索引**与 **L4 业务校准策略**边界（冷开、暖开与 `rewind` 逐字节等价）：

- **L2 `storage/`（零业务策略常数）**：`SecondaryMetaIndex` 按 `(branchId, conversationId)` 维护严格 O(1) 的最新确认 `purpose: "turn"` 尝试样本槽位与活跃压缩屏障 `activeCompactionCommitSeq`（增量追加与 `rewind`/暖开重建均按 `(requestCommitSeq, attemptNumber)` 单调推进，仅筛选 `"input" ∈ finalFields && usage.input > 0 && !malformed && purpose == "turn"`，不硬编码 `4096`/`2.5` 或压缩屏障业务过滤）。
- **L4 `runtime/context/selection`（唯一校准策略所有者）**：读取 L2 最新样本与压缩屏障后，统一执行 5 项判定：
  1. `"input" ∈ attempt.finalFields` 且 `usage.input > 0`（仅确认 `output` 时的临时 `input` 绝不入围）；
  2. `requestCommitSeq > max(compactionView?.coveredThroughSeq ?? 0, compactionViewCommitSeq ?? 0)`（阻断压缩前已冻结的晚到旧请求污染新压缩视图）；
  3. 匹配当前有效路由 `(model, modelBindingHash)`（换模型或同键换网关自动重置为 `1.0`）；
  4. 原始未校准静态估值 `rawEst >= MIN_CALIBRATION_RAW_TOKENS (4_096)`；
  5. 若 `actualInput > rawEst`，取 $\alpha = \text{clamp}(\text{actualInput} / \text{rawEst},\; 1.0,\; 2.5)$（`MAX_CALIBRATION_RATIO = 2.5`），令 $E_{\text{eff}} = \lceil E_{\text{raw}} \cdot \alpha \rceil$ 参与水位、压缩与发前超窗门卫判定；否则回落 $\alpha = 1.0$。落盘至新冻结请求 `request:<requestRef>` 的 `estimatedInputTokens` 始终保存原始未校准 `rawEst`。

> **远端缓存与窗口上限正交原则**：即使本次请求 95% 命中远端 Prefix KV Cache，命中部分仍完整占用单次上下文窗口 $W$；预算判定始终以完整投影输入 $E_{\text{eff}}$ 与 $B$ 比较。

## 8.2 闭合上下文单元模型（`ContextUnit`）

`ContextManager` 在逻辑视图上将当前分支已提交历史划分为连续、严格有序、不可从内部拆散的**闭合上下文单元（`ContextUnit`: `u_1, u_2, ..., u_N`）**，杜绝裸消息下标切碎工具配对：

| 单元类型 | 包含的底层消息结构 | 闭合判定与不可分割约束 |
|---|---|---|
| **`UserInputUnit`** | 单条外部宿主 `role: 'user'` 输入消息（及 `conversation_spawn(prompt)` 子对话首轮任务消息） | 随 `BoundaryCommit` 或原子派生落盘即闭合 |
| **`EventUnit`（`kind: 'event'`，Schema v7 新增）** | 单条持久化原生运行事件 **`role: 'event'`**（9 类持久化白名单：`conversation_consulted`、`conversation_inbox_delivery`、`delegation_assigned`、`delegation_settled`、`route_handoff`、`tool_scheduling_results`、`strict_mode_nudge`、`task_board_settle_reminder`、`completion_settle_feedback`） | **每条持久化 `role: 'event'` 独立构成原子单元**，绝不拼入相邻 `ToolStepUnit`，`closedStepEnds` 视为完整闭合边界 |
| **`ToolStepUnit`** | 一条携带真实 `tool_calls` 的 `assistant` 消息 + **其全部一一配对的原序 `role: 'tool'` 回执消息** | 仅当全部 `tool_call_id` 写齐原序回执后闭合；压缩计划只能整体 `keep` 或整体 `compact`，物理杜绝拆散真实工具配对 |
| **`AssistantReplyUnit`** | 一条无工具调用的纯文本 `assistant` 轮次回复消息 | 随响应提交落盘即闭合 |
| **`CompactedSummaryUnit`** | 前序压缩已采纳的结构化摘要段（出站投影为单条瞬态 `role: 'event'` `compacted_context_anchor`，声明 `scope: "replaced_history_only"`） | 天然作为普通闭合单元参与后续长对话的多轮滚动再压缩 |

正在流式生成中的半截输出、尚未完成 `PairReceipts` 封口的当前工具批次以及瞬态 Layer 7 通知自然排除在压缩输入范围之外。

## 8.3 OpenAI `strict: true` 选择性区间压缩契约（`CompactionPlanSchema`）

上下文压缩被建模为带结构化输出契约的 `conversation.sideband` 调用，不强制永久保留历史 `role: 'user'` 原文，也不局限于一刀切整段前缀替换：

1. **显式启用语义与解耦预算/`effort`**：
   - **省略 `Profile.context.compaction` 禁用全部自动压缩**：三语言统一当 `Profile.context.compaction` 未配置时，禁用软水位后台压缩、硬水位阻塞压缩与上游 `context-overflow` 自动压缩恢复，仅允许宿主显式调用 `conv.compact()`；
   - **移除 `4096` 硬锁，默认预算友好适配 1M 长上下文推理模型**：优先采用 `manualOpts.maxOutputTokens`（须 `<= entry.maxOutputTokens`，越界报 `400 invalid-sampling`）或 `profile.context.compaction.maxOutputTokens`（钳位至模型上限）；均未配置时采用 **`min(32_768, entry.maxOutputTokens, max(1_024, floor(entry.contextTokens / 4)))`**；
   - **解耦压缩 `effort`（绝不盲目继承主对话 `effort`）**：优先采用 `manualOpts.effort`（严格校验，非法报 `400 effort-not-allowed`）或 `profile.context.compaction.effort`（若未单独指定 `compaction.model` 而当前活跃模型不支持则安全省略降级）；均未指定时省略 `effort`；
   - **显式手动压缩 `compact(options?)`**：支持 `{ focus?, prompt?, model?, toolsMode?, maxOutputTokens?, effort? }`，参数严检严格先于中止在途后台任务与发射 `compaction_started`；若传入与在途默认后台压缩不同的任意覆盖参数，先零副作用中止在途任务再按手动选项重发。
2. **严格满足 OpenAI Structured Outputs（`strict: true`）子集的 `COMPACTION_PLAN_SCHEMA`**：根对象与每个 `span` 对象均设 `additionalProperties: false` 且全部属性列入 `required`：

```ts
export interface CompactionPlan {
  readonly spans: readonly CompactionSpan[];
}

export interface CompactionSpan {
  readonly action: 'keep' | 'compact';
  readonly startUnitId: string;                     // 闭区间起点，如 'u_1'
  readonly endUnitId: string;                       // 闭区间终点，如 'u_5'
  /** compact 须为非空非空白高密度摘要；keep 接受 null 或 "" */
  readonly summary: string | null;
  /** 供后续 recall_context / read_artifact 精读的证据引用；keep 与 compact 均接受 null 或 string[] */
  readonly preservedRefs: readonly string[] | null;
}
```

## 8.4 统一压缩引擎：基于 `sideband` 的异步、阻塞与溢出恢复闭环

后台软水位压缩（`backgroundTriggerRatio`，默认 `0.75`）、步前硬水位阻塞压缩（`blockingLimitRatio`，默认 `0.95`，强制 `0 < backgroundTriggerRatio < blockingLimitRatio < 1`）与上游 `context-overflow` 单次阻塞压缩重发共用同一套压缩管线与单飞句柄 `inFlightCompaction`：

```mermaid
flowchart LR
    S1["BoundaryCommit 协议感知估算 E_raw × 校准系数 α = E_eff"] --> CheckHard{"硬水位判定:\nE_eff >= blockingLimitRatio * B\n或 E_eff > B ?"}
    CheckHard -- "否，检查软水位\nE_eff >= backgroundTriggerRatio * B" --> Async["后台单飞触发 sideband(compact)\n前台继续进入 Sampling"]
    CheckHard -- "是 (已启用 compaction)" --> Blocking["进入 BlockingCompact\n复用在途单飞压缩或同步等待前缀拟合压缩"]
    Async --> Fit["按压缩模型 availableInputBudget\n二分/线性拟合最长闭合前缀 [u_1..u_k]"]
    Blocking --> Fit
    Fit -- "[u_1] 自身超窗" --> FailTooLarge["零模型请求直接发射\ncompaction_settled(failed, 'compaction-input-too-large')"]
    Fit -- "可容纳 [u_1..u_k]" --> OnComp["SidebandCommit.commitCompactionView:\n1. 校验 [u_1..u_k] 完备无重叠划分\n2. 校验净 Token 缩减与 snapshotSeq 单调 CAS\n3. 落盘 CompactionView + compaction_settled(committed)"]
    OnComp --> NextS1["下次/本次重算 assemble():\nCompactionView(<= u_k.endSeq) + RawTail(> u_k.endSeq)"]
```

### 1. 最长可容纳前缀拟合 `[u_1..u_k]` 与封闭 `compaction_settled` 诊断

- **最小单元门槛**：三语言统一仅当 `units.length === 0` 时返回 `compaction_settled({ status: 'noop', reason: 'no-units' })`（允许单一大单元触发压缩）。
- **按压缩模型窗口拟合前缀**：发前基于目标压缩模型的 `availableInputBudget` 估算载荷；若全量 `[u_1..u_N]` 超预算，自动选取能装入的最大连续完整闭合前缀 `[u_1..u_k]`（`1 <= k < N`）压缩并落盘 `coveredThroughSeq = u_k.endSeq`（剩余尾部 `[u_{k+1}..u_N]` 自动经无锁尾部拼接保留）；若连首条 `[u_1]` 亦无法装入，**零模型请求**直接失败并发射 `compaction_settled({ status: 'failed', reason: 'compaction-input-too-large' })`。
- **封闭诊断与 `stop-length` 归因**：`compaction_settled` 统一上报封闭 `status`（`'committed' | 'noop' | 'failed' | 'cancelled'`）、统一 `reason`（含 `'stop-length'` 优先归因、`'compaction-input-too-large'`、`'no-units'`、计划校验失败与无净缩减原因）及可选 `stopReason`。

### 2. 发前超窗门卫与主采样上游 `context-overflow` 单次恢复

- **发前超窗门卫**：无论是否启用 `compaction`，最终组装仍超出窗口上限时三语言统一返回 **`400 context-overflow`**。
- **主采样上游溢出单次阻塞压缩重发**：若发前通过但远端网关仍返回严格分类的 `context-overflow`（`isContextOverflow` 排斥词全局优先且对大小短语实施 `token`/`context`/`prompt` 证据守卫），在启用 `compaction`、预算与 `turnDurationMs` 允许时，主轮捕获溢出进入单次 `BlockingCompact`（汇合在途后台压缩并 `0ms` 响应 `cancel > interrupt > turnDurationMs`），压缩成功后以全新冻结 `request:<newRef>` 重发且不重复扣减 `maxTurnSteps`。

### 3. 三重落盘校验与无锁并发尾部拼接（Lock-Free Tail Splicing）

`SidebandCommit.commitCompactionView` 强制执行三项校验：**完备有序划分 `[u_1..u_k]`**、**净体积缩减**与 **`snapshotSeq > currentView.coveredThroughSeq` 单调 CAS 保护**。采纳后，压缩期间前台继续追加的 `seq > coveredThroughSeq` 新消息、新工具步与原生 `role: "event"` 自动无锁拼接至尾部：

$$\text{EffectiveHistory} = \text{Project}(\text{CompactionView}, \; \text{seq} \le \text{coveredThroughSeq}) \; \Vert \; \text{RawUnits}(\text{seq} > \text{coveredThroughSeq})$$

摘要锚点出站投影为单条瞬态 `role: "event"`（`event: "compacted_context_anchor"`），显式声明 `scope: "replaced_history_only"`，提示锚点之后的保留原文与工具回执才是最新权威状态；底层 `journal.jsonl` 原始记录原封不动保留，供历史回查、分支 `rewind`（[第 16 章](16-timeline-branches.md)）及 `recall_context` 精读。
