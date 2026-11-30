# 10. Sideband 对话级旁路采样原语

> **架构演进说明**：本章将早期设计中分散实现的“跨对话快照咨询”、“提前异步压缩预计算”与“步前阻塞摘要采样”统一收敛为单一、通用的**对话实例级原语 `conversation.sideband`**。运行时内部及宿主自定义的一切非侵入旁路推理机制，均通过该原语配合可配置的 `onComplete` 结算钩子构建。

## 10.1 设计定位：为什么 `sideband` 严格归属于 `Conversation`

在 Solaris Agent 概念体系中，`sideband` 是绑定在具体 **`Conversation` 实例**上的方法（`conversation.sideband(options)`），而非脱离对话上下文的 `Session` 级裸请求接口。其核心意图是：**在不打断目标对话当前正在进行的推理流与工具执行的前提下，派生（Fork）其已有的完整上下文完成旁路任务，并按需将结构化结果安全回馈给对话**：

1. **完整复用目标对话的认知上下文与远端前缀缓存**：旁路采样直接站在该对话已固定的系统指令、领域知识、锁定工具声明与有效历史投影之上工作，无需搬运或拼接材料。
2. **对前台推理与后台工具零干扰**：不申请前台 `ReActLoop` 的采样互斥权，不掐断正在进行的流式生成（`Sampling`），不阻塞 `ToolScheduler` 正在并发执行的业务工具，也不消耗当前活跃 `Turn` 的单轮步数预算。
3. **受控可配置的结算回调（`onComplete`）**：采样并完成可选 `outputSchema` 结构化校验后，通过可配置的 `onComplete(output, commit)` 决定结果落点——写回成对合成工具记录、提交 `ContextManager` 区间压缩视图、记录扩展元数据，或仅向调用方纯只读返回。

## 10.2 `conversation.sideband` 契约签名与三阶段执行协议

```ts
export interface SidebandOptions<TOut = string, TResult = TOut> {
  /** 旁路任务分类标识（用于事件审计与用量统计分项，如 'ask' | 'compact' | 'probe' | 自定义标识） */
  readonly kind?: string;
  /** 追加在派生上下文尾部的旁路导向提示词（支持读取闭合快照元数据的构造函数） */
  readonly prompt: string | ((snapshot: SidebandSnapshot) => string);
  /** 可选结构化输出 JSON Schema；提供时由运行时完成解析与严格校验后才触发 onComplete */
  readonly outputSchema?: JsonSchema<TOut>;
  /** 可选模型覆盖；省略时默认继承目标对话当前 activeBinding.model 以保证远端前缀缓存命中 */
  readonly model?: string;
  readonly maxOutputTokens?: number;
  readonly signal?: AbortSignal;
  /** 可配置的受控结算回调；缺省为只读透传 (output) => output */
  readonly onComplete?: (
    output: TOut,
    commit: SidebandCommit,
  ) => TResult | Promise<TResult>;
}
```

每次 `conversation.sideband` 调用按以下三个正交阶段顺序推进：

```mermaid
sequenceDiagram
    participant Caller as 调用方 (跨对话 ask / ContextManager / 宿主)
    participant Conv as 目标 Conversation (可处于 Idle..Paused 任意阶段)
    participant Sampler as Sampler & 远端模型服务 (Prefix KV Cache)
    participant Commit as sidebandCommitLock & SessionJournal

    Caller->>Conv: 1. captureSnapshot() (无锁读取最新闭合单元边界 snapshotSeq)
    Note over Conv: 组装 ContextManager 有效投影 (<= snapshotSeq)<br/>+ 叠加已完成待汇合的 stagedBackfills
    Conv-->>Caller: SidebandSnapshot { snapshotSeq, unitIds, lockedTools }
    Caller->>Sampler: 2. isolatedSample(固定前缀 + 投影消息 + prompt,<br/>tools = lockedTools, tool_choice = 'none', outputSchema?)
    Sampler-->>Caller: 通过 Schema 校验的 output: TOut + usage
    Caller->>Commit: 3. 获取对话级串行提交锁执行 onComplete(output, commit)
    Commit->>Conv: 原子落盘 recordSyntheticExchange / commitCompactionView / setConversationMeta
    Commit-->>Caller: 返回 TResult
```

### 第一阶段：无锁闭合上下文快照捕获（`captureSnapshot`）

- 运行时读取目标 `Conversation` 当前分支截止到最新**已闭合上下文单元**（`snapshotSeq`，定义见 [第 8.2 节](08-context-budget.md#82-闭合上下文单元模型contextunit)）的有效投影消息：正在流式输出的半截 `delta` 文本、尚未补齐原序 `role: 'tool'` 回执的在途批次均自然排除在快照边界之外。
- **待汇合回执实时叠加（Staged Backfill Overlay）**：若目标对话正处于活跃步中途（如 `Sampling` 或 `Coalescing`），此前刚结束的另一次旁路 `ask` 已在 `stagedBackfills` 中暂存了合成问答记录但尚未等到步前 `BoundaryCommit` 汇入主消息流，`captureSnapshot` 会按顺序将这些 `stagedBackfills` 叠加至快照尾部，确保连续并发的多次旁路调用上下文连贯无盲区。

### 第二阶段：保留工具前缀的隔离采样（`isolatedSample`）

为确保高频旁路任务（如后台异步压缩与密集跨对话咨询）兼具毫秒级首包响应与最低 Token 计费成本，协议层执行严格的**前缀字节对齐策略**：

1. **原样保留 `lockedTools` 并强制 `tool_choice: 'none'`**：主流大模型服务商均将 `tools` JSON Schema 编码在完整输入序列的最前端（早于全部历史 `messages`）。若旁路请求移除 `tools` 字段（传空列表），会导致整段长对话历史的远端 Prefix KV Cache **100% 失效重算**。因此，只要未显式切换异构模型，旁路请求**原样保留目标对话锁定的 `tools` 声明数组，同时在协议请求体中设置 `tool_choice: 'none'`**（并在流接收侧硬性拦截任何违规工具调用块），从而完整复用主对话已建立的前缀缓存。
2. **结构化输出门控**：若传入了 `outputSchema`，协议层启用结构化输出约束，流正常结束后由运行时完成 JSON 解析与 Schema 校验；若发生网络错误、输出达到 `length` 截断或 Schema 校验不通过，直接向调用方抛出结构化异常，**绝不进入 `onComplete`**。
3. **独立统计与轮次配额豁免**：每次旁路采样先落盘 `sideband:<cid>:<runId>` 与 `request:<requestRef>`，经过统一模型并发信号量发送，其 Token 消耗忠实计入会话与对话的 `usage` 报表（支持按 `sideband` 维度单独聚合），但**不扣减前台活跃 `Turn` 的单轮步数或采样次数配额**。

### 第三阶段：受控串行结算回调（`SidebandCommit`）

为防止自定义 `onComplete` 直接操作内部可变状态破坏工具配对或引发并发写冲突，`onComplete(output, commit)` 在对话级轻量串行锁保护下运行，仅通过受控的 `SidebandCommit` 接口产生持久副作用：

```ts
export interface SidebandCommit {
  readonly snapshot: {
    readonly conversationId: string;
    readonly branchId: string;
    readonly snapshotSeq: number;
    readonly unitIds: readonly string[];
  };
  /** 向所属对话记录成对合成工具交互（运行时自动按当前处于 Idle 还是活跃步中决定立即追加或暂存 stagedBackfills） */
  recordSyntheticExchange(exchange: SyntheticExchangeSpec): void;
  /** 向所属对话的 ContextManager 提交选择性区间压缩视图（内置完备划分校验与 snapshotSeq 单调性 CAS 保护） */
  commitCompactionView(plan: CompactionPlan): boolean;
  /** 在所属对话命名空间下写入可持久恢复的业务扩展元数据 */
  setConversationMeta(namespace: string, key: string, value: JsonValue): void;
}
```

## 10.3 基于 `conversation.sideband` 构建的内置与扩展机制

Solaris Agent 内部的四类核心能力均作为 `conversation.sideband` 的标准配方统一实现，消除了重复快照与采样逻辑：

| 上层机制 | 触发入口 | `prompt` 与 `outputSchema` 配方 | `onComplete(output, commit)` 结算行为 |
|---|---|---|---|
| **1. 跨对话只读咨询（`conversation_ask`）** | [第 12.3 节](12-agent-communication.md#123-conversation_ask基于-sideband-的双端留痕咨询) | 注入咨询方身份与问题；可选结构化问答 Schema | 调用 `commit.recordSyntheticExchange` 在被问对话写入 `conversation_consulted` 配对记录，并将回答返回给提问方工具回执 |
| **2. 后台异步上下文压缩** | [第 8.4 节](08-context-budget.md#84-统一压缩引擎基于-sideband-的异步与阻塞同构实现) `BoundaryCommit` 估算达到 `backgroundTriggerRatio` 软水位时后台启动 | 注入闭合单元锚点目录 `[u_1..u_N]` 与可定制压缩导向提示词；绑定 `CompactionPlanSchema` | 调用 `commit.commitCompactionView(output)` 校验区间完备划分后写入 `compaction-view:<cid>`，下一次 `BoundaryCommit` 自动无锁拼接并发尾部消息生效 |
| **3. 步前阻塞兜底压缩** | `BoundaryCommit` 发现输入预算溢出 $E > B$（或远端返回 Context Overflow）时前台等待执行 | **与后台异步压缩共用完全相同的配方**（若此时已有单飞异步压缩在途，直接等待并复用该在途结果，不重复发起第二次采样） | 调用 `commit.commitCompactionView(output)` 落盘新视图，返回后 `BoundaryCommit` 立即按新视图重算预算并派发主请求 |
| **4. 非侵入进度探针（`probe`）** | 宿主监控面板或上级协调逻辑按需调用 | 注入阶段进展提炼提示词；绑定 `{ currentPhase, verifiedFacts, openQuestions }` Schema | 缺省只读透传（不修改对话历史与压缩视图），零打断获取长耗时对话的结构化实时简报 |

在此基础上，宿主业务代码还可通过自定义 `onComplete` 实现**旁路风险合规审查**（在高敏领域操作前基于完整对话上下文做独立结构化风控评估）或**长周期知识沉淀**（对话进入 `Idle` 后异步提炼可复用调查经验写入外部知识库）。

## 10.4 并发隔离与异常零污染不变量

1. **采样并发执行、提交串行定序与 `snapshotSeq` 单调保护**：同一对话允许多个 `sideband` 同时在飞采样（如一次后台异步压缩与两次跨对话 `ask` 并行）；`onComplete` 阶段按完成先后串行进入提交锁。`recordSyntheticExchange` 顺序追加互不冲突；`commitCompactionView` 则强制执行 `snapshot.snapshotSeq > activeView.coveredThroughSeq` 单调比较，自动丢弃慢返回的过期快照压缩候选。
2. **异常零污染保证**：采样失败、超时、外部取消、`outputSchema` 校验未过或 `onComplete` 抛出异常时，暂存变更全部作废，目标对话的推理状态机、在途工具与已提交历史保持零改动。
3. **生命周期与分支严格从属**：每个 `SidebandRun` 绑定发起时的 `(conversationId, branchId)`。一旦目标对话归档进入 `closed` 或会话执行 `rewind` 切离该分支，运行时立即触发在途 `sideband` 的取消信号并在提交入口拦截迟到写入。
