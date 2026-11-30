# 8. ContextManager：闭合上下文单元、窗口预算与选择性区间压缩

> **架构演进说明**：本章定义每个 `Conversation` 实例内置的上下文管理器（`ContextManager`），涵盖动态模型窗口预算核算、五维 Token 用量口径、**闭合上下文单元（`ContextUnit`）寻址模型**，以及基于 `conversation.sideband` + 结构化输出契约（`CompactionPlanSchema`）+ 可定制压缩提示词实现的**异步与阻塞同构选择性区间压缩机制**。

## 8.1 动态窗口预算核算与五项 Usage 归一化

在每次进入步前汇合阶段（`BoundaryCommit`）准备模型请求时，`ContextManager` 根据当前对话**最新生效的 `activeBinding`**（支持中途通过 `Directive` 热切换不同窗口大小的模型或调整输出预留上限）实时计算本次请求的最大可用输入预算 $B$：

$$B = W(\text{activeBinding.model}) - O(\text{activeBinding.maxOutputTokens}) - H$$

- $W$：目标模型目录声明的总上下文窗口 `contextTokens`；
- $O$：本次请求预留的最大输出上限（含内部推理块预算）；
- $H$：窗口安全余量 `headroomTokens`（缺省 $\max(1024, \lceil 0.05 W \rceil)$），用于吸收静态字节估算 $E = \lceil \text{UTF8Bytes}(\text{payload}) / 3 \rceil$ 与远端真实分词器之间的偏差。

> **远端缓存与窗口上限正交原则**：即使本次请求 95% 命中了远端服务商的 Prefix KV Cache，命中部分依然完整占用模型单次推理的上下文窗口长度 $W$；预算判定始终以完整投影输入 $E$ 与 $B$ 比较，绝不因缓存命中而放宽窗口上限。

协议层回传的每次 `attempt` 用量统一归一为互不重叠的五项指标（详见 [第 17.3 节](17-model-identity-and-usage.md#173-五项归一化计数与三种确认状态)）：`input`（完整输入总 Token，含缓存读写部分）、`output`（完整输出总 Token，含 `reasoning` 分项）、`cacheRead`、`cacheWrite` 与 `reasoning`。每次冻结请求在 `request:<requestRef>` 中持久保存 `{ contextTokens, estimatedInputTokens, reservedOutputTokens, headroomTokens, remainingInputTokens }` 快照供宿主随时只读查询。

## 8.2 闭合上下文单元模型（`ContextUnit`）

传统按裸消息下标（`messageIndex`）切分压缩区间的做法极易让模型选出落在 `assistant(tool_calls)` 与其 `role: 'tool'` 回执之间的非法切点，一旦拆散配对便会导致后续所有模型请求报协议结构损坏。

`ContextManager` 在逻辑视图上将当前分支的有效历史序列划分为严格有序、不可从内部拆散的**闭合上下文单元（`ContextUnit`，编号 `u_1, u_2, ..., u_N`）**：

| 单元类型 | 包含的底层消息结构 | 闭合判定与不可分割约束 |
|---|---|---|
| **`UserInputUnit`** | 单条外部业务输入消息（`role: 'user'`）及同轮绑定的静态锚定通知 | 随 `BoundaryCommit` 落盘即闭合 |
| **`ToolStepUnit`** | 一条携带 `tool_calls` 的 `assistant` 消息 + **其全部一一配对的 `role: 'tool'` 回执消息**（含 `synthetic: true` 的跨对话咨询与收件箱投递对，以及异步工具关联的已交付延迟结果块） | 仅当全部 `tool_call_id` 均已写齐原序回执后才构成闭合单元；压缩决策只能对整个 `ToolStepUnit` 整体保留或整体压缩，**物理上杜绝拆散工具配对** |
| **`AssistantReplyUnit`** | 一条无工具调用的纯文本 `assistant` 轮次回复消息 | 随响应提交落盘即闭合 |
| **`CompactedSummaryUnit`** | 前序某次压缩已生成的单个 `CompactSegment` 结构化摘要块 | 天然作为一个普通闭合单元参与后续长对话的**多轮滚动再压缩** |

正在流式生成中的半截输出或尚未完成 `PairReceipts` 封口的当前工具批次不属于已闭合单元序列，自然排除在压缩输入范围之外。

## 8.3 结构化选择性区间压缩契约（`CompactionPlanSchema`）

早期压缩器采取僵化的“一刀切前缀替换 + 无条件永久保留区间内所有 `role: 'user'` 原文”策略：一方面无法在压缩旧工具噪音的同时精准原样保留中间某段关键代码或核心证据；另一方面在长周期数百轮对话中，永久堆积的历史 `user` 原文最终仍会撑爆整个窗口导致会话被迫重启。

在最终架构中，上下文压缩被精确建模为**带结构化输出契约的 `conversation.sideband` 调用**：

1. **可配置的压缩导向提示词与显式手动压缩**：SDK 内置默认压缩策略提示词，同时在 `Profile.context.compaction.prompt` 及显式 `conversation.compact({ focus?, model? })` 向宿主开放自定义能力（当显式传入 `focus` 触发手动压缩时，运行时自动抢占并替换在途的无焦点后台自动压缩；压缩 `sideband` 默认将 `maxOutputTokens` 夹取为 `min(4096, model.maxOutputTokens)` 以防全窗口超大输出预留反噬输入预算）。
2. **单元锚点目录与结构化决策输出**：发起压缩 `sideband` 时，运行时在当前完整投影上下文尾部附加一份轻量的闭合单元锚点目录（列出 `u_1 .. u_N` 的单元 ID、类型、Token 估算值与简短首尾摘要）及压缩导向提示词，并绑定 `CompactionPlanSchema`：

```ts
export interface CompactionPlan {
  readonly segments: readonly CompactionSegment[];
}

export type CompactionSegment =
  | {
      readonly action: 'keep';
      readonly fromUnitId: string;        // 闭区间起点，如 'u_1'
      readonly toUnitId: string;          // 闭区间终点，如 'u_3'
    }
  | {
      readonly action: 'compact';
      readonly fromUnitId: string;        // 闭区间起点，如 'u_4'
      readonly toUnitId: string;          // 闭区间终点，如 'u_15'
      /** 针对该闭合区间的结构化高密度摘要正文 */
      readonly summary: string;
      /** 显式保留供后续 recall_context / read_artifact 精读的证据与工具调用标识列表 */
      readonly preservedRefs?: readonly string[];
    };
```

通过 `keep` 与 `compact` 的任意有序交替组合，模型既可以原样保留关键的用户约束单元与近期高价值工具步，又可以将早期冗余的长篇中间试错或多轮已过时的历史片段干净地合并为紧凑摘要，彻底解决了长寿对话因强制保留历史原文而最终触顶的顽疾。

## 8.4 统一压缩引擎：基于 `sideband` 的异步与阻塞同构实现

后台提前异步压缩与步前同步阻塞压缩不再是两套异构机制，而是调用同一个 `runCompactionSideband(conversation)` 函数的两种触发时机：

```mermaid
flowchart LR
    S1["BoundaryCommit 估算预算 E"] --> CheckHard{"硬上限判定:\nE > B ?"}
    CheckHard -- "否，检查软水位\nE >= ratio * B" --> Async["后台非阻塞触发\nconversation.sideband(compactRecipe)\n前台立即继续进入 Sampling"]
    CheckHard -- "是 (窗口溢出)" --> Blocking["转入 BlockingCompact 阶段\n若已有单飞异步压缩在途则直接 await 复用\n否则发起并 await sideband(compactRecipe)"]
    Async --> OnComp["SidebandCommit.commitCompactionView:\n1. 校验 [u_1..u_N] 完备无重叠划分\n2. 校验净 Token 缩减与 snapshotSeq 单调性\n3. 落盘 compaction-view"]
    Blocking --> OnComp
    OnComp --> NextS1["下次 / 本次重算 assemble():\n固定前缀 + CompactionView(<= snapshotSeq) + RawTail(> snapshotSeq)"]
```

### 1. `SidebandCommit.commitCompactionView` 的三重确定性校验

模型输出的 `CompactionPlan` 在落盘生效前，必须通过 `ContextManager` 的三项刚性校验（任一不满足则拒绝采用本次压缩视图，原上下文毫发无损）：

- **完备有序划分校验（Exact Partition）**：`segments` 必须按顺序首尾相接、无遗漏、无重叠地恰好覆盖本次 `sideband` 快照中的全部闭合单元 `[u_1 .. u_N]`，且至少包含一个 `action: 'compact'` 段；
- **净体积缩减校验（Net Reduction）**：应用新视图后的投影估算 Token 必须严格小于压缩前（在同步阻塞模式下，拼接当前待发尾部后还必须满足 $E' \le B$，否则若单次输入本身已超窗口上限则直接报 `context-budget-exceeded` 防止死循环）；
- **`snapshotSeq` 单调递增校验（CAS Protection）**：核验 `snapshot.snapshotSeq > currentView.coveredThroughSeq`，防止慢返回的旧快照覆盖较新的压缩视图；同时每个对话维护 `inFlightCompaction` 单飞句柄，避免同一时刻并发启动多份重复压缩采样。每个生成的 `CompactedSummaryUnit` 自动附带带 `"scope": "replaced_history_only"` 明确作用域标记的 `compacted_context_anchor` 系统说明（标明被折叠的区间范围与 `preservedRefs` 引用，防止模型误将旧历史摘要覆盖后续新轮原文指令，并引导模型按需调用 `recall_context` 核实）。

### 2. 无锁并发尾部拼接（Lock-Free Tail Splicing）

在后台异步压缩采样期间（耗时数秒），前台 `ReActLoop` 无需等待，可以继续完成第 $k, k+1$ 步推理与工具执行，持续向日志追加序号 `seq > snapshotSeq` 的新消息单元（如 `u_{N+1}, u_{N+2}`）。

当后台压缩完成并将 `compaction-view:<cid>:<viewId>`（记录 `coveredThroughSeq = snapshotSeq`）落盘后，前台在下一次到达 `BoundaryCommit` 调用 `ContextManager.assemble()` 时，按如下纯函数公式无锁拼装有效上下文：

$$\text{EffectiveHistory} = \text{Project}(\text{CompactionView}, \; \text{seq} \le \text{snapshotSeq}) \; \Vert \; \text{RawUnits}(\text{seq} > \text{snapshotSeq})$$

后台压缩期间前台并发产生的一切新消息、新工具配对与合成回插记录均位于 `seq > snapshotSeq` 尾部，**100% 自动无损衔接，既不需要冻结前台推理，也不存在覆盖丢失竞态**。原始消息依然完整保留在 `main.jsonl` 中，供历史查询、时间线分支回溯（[第 16 章](16-timeline-branches.md)）及模型按需调用 `recall_context` 精读。
