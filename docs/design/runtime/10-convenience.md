# 10. Sideband 对话级旁路采样原语

> **架构演进说明**：本章定义 `v0.20.0`（Schema v7，`sideband-and-collaboration@0.6.0`）的通用对话实例级旁路采样原语 **`conversation.sideband`**。跨对话只读咨询（`conversation_ask`）、后台异步压缩、步前阻塞与溢出恢复压缩、只读进度探针（`probe`）及宿主自定义旁路任务，均统一构建在该原语与受控写回端口 `SidebandCommit`（`recordEvent` / `commitCompactionView` / `setConversationMeta`）之上。

## 10.1 设计定位：为什么 `sideband` 严格归属于 `Conversation`

在 Solaris Agent 概念体系中，`sideband` 是绑定在具体 **`Conversation` 实例**上的方法（`conv.sideband(spec)`），核心意图是：**在不打断目标对话当前正在进行的推理流与工具执行的前提下，派生其最新闭合上下文完成旁路任务，并按需将结果安全回馈给对话**：

1. **完整复用目标对话的认知上下文与远端前缀缓存**：直接站在该对话已固定的系统指令、领域知识、锁定工具声明与有效历史投影之上工作；支持 `toolsMode: 'inherit'`（默认，复用 Prefix KV Cache）与 `'disabled'`（省去工具 Schema Token）。
2. **对前台推理与后台工具零干扰，且纳入 `whenIdle()` 精确范围**：不申请前台 `ReActLoop` 采样互斥权、不掐断 `Sampling` 流、不扣减前台 `Turn` 单轮步数预算；同时三语言在 `Session` 按 `conversationId` 精确追踪在途 `sideband`/`probe`（TS `Map<runId, cid>`、Python `_in_flight_sidebands_by_conv`、Rust RAII `Drop` 守卫），确保 `conv.whenIdle()` 与 `session.whenIdle()` 零轮询等待目标范围内的在途旁路完整收口且不受无关兄弟对话阻塞。
3. **先提交计量、后锁外执行 `onComplete`**：采样与 `outputSchema` 校验通过后，先原子提交 `request.result` 与 `attempt(succeeded)`（并推送步级 `usage` 事件），再在 `commitMutex` 之外执行 `onComplete(output, commit)`，随后密封句柄（逃逸句柄再调报 **`409 sideband-sealed`**）并原子落盘写回与终态 `sideband:<runId>`。

## 10.2 `conversation.sideband` 契约签名与三阶段执行协议

```ts
export interface SidebandSpec<TOut = string, TResult = TOut> {
  /** 旁路任务分类标识（用于事件审计与用量统计分项，如 'ask' | 'compact' | 'probe' | 自定义标识） */
  readonly kind?: string;
  /** 追加在派生上下文尾部的旁路导向提示词（支持读取闭合快照元数据的构造函数） */
  readonly prompt: string | ((snapshot: SidebandSnapshot) => string);
  /** 可选结构化输出 JSON Schema；校验失败三语言统一报 400 invalid-output，绝不进入 onComplete */
  readonly outputSchema?: JsonSchema<TOut>;
  /** 工具投影模式：默认 'inherit' 保留锁定 tools + tool_choice:'none' 保 KV Cache；'disabled' 省略 tools 并确定性折叠工具历史 */
  readonly toolsMode?: 'inherit' | 'disabled';
  /** 可选模型/推理强度/输出上限覆盖；省略时经 bindingFallback 内存等效解析目标对话绑定并钳位继承 maxOutputTokens */
  readonly model?: string;
  readonly effort?: ReasoningEffort | null;
  readonly maxOutputTokens?: number;
  readonly signal?: AbortSignal;
  /** 受控结算回调（于 commitMutex 外执行）；缺省为只读透传 (output) => output */
  readonly onComplete?: (
    output: TOut,
    commit: SidebandCommit,
  ) => TResult | Promise<TResult>;
}
```

每次 `conversation.sideband` 调用按以下三个正交阶段顺序推进：

```mermaid
sequenceDiagram
    participant Caller as 调用方 (conversation_ask / ContextManager / probe / 宿主)
    participant Conv as 目标 Conversation (可处于 Idle..Paused 任意阶段；只读 ask 亦支持 Closed)
    participant Sampler as Sampler & 远端模型服务 (Prefix KV Cache + modelRetry)
    participant Commit as SessionJournal & 锁外 onComplete(output, commit)

    Caller->>Conv: 1. captureSnapshot() (无锁读取最新闭合单元边界 snapshotSeq)
    Note over Conv: 组装 ContextManager 有效投影 (<= snapshotSeq)<br/>+ 叠加待物化的 stagedEvents (仅活跃/暂停态非空)<br/>+ 经 bindingFallback 内存解析有效模型绑定
    Conv-->>Caller: SidebandSnapshot { snapshotSeq, unitIds, lockedTools }
    Caller->>Sampler: 2. isolatedSample(toolsMode='inherit': lockedTools + tool_choice:'none'<br/>或 toolsMode='disabled': 折叠工具历史, outputSchema?)
    Sampler-->>Caller: 通过 Schema 校验的 output: TOut + usage
    Caller->>Commit: 3a. 先原子提交 request.result + attempt(succeeded) + 推送 usage
    Caller->>Caller: 3b. 在 commitMutex 外调用 onComplete(output, commit)，返回后立即密封 commit
    Caller->>Commit: 3c. 原子提交 recordEvent / commitCompactionView / setConversationMeta + sideband(completed)
    Commit-->>Caller: 递减 per-cid 在途旁路计数触发 whenIdle 通知，返回 TResult
```

### 第一阶段：无锁闭合上下文快照捕获（`captureSnapshot`）

- 运行时读取目标 `Conversation` 当前分支截止到最新**已闭合上下文单元**（`snapshotSeq`，见 [第 8.2 节](08-context-budget.md#82-闭合上下文单元模型contextunit)）的有效投影消息；正在生成的半截流与未封口工具批次自然排除在外。
- **待物化事件实时叠加（`stagedEvents` Overlay）**：若目标对话正处于 `active` 或 `paused`，此前刚完成的旁路已通过 `recordEvent` 暂存于 `ConversationRecord.stagedEvents` 中，`captureSnapshot` 会按顺序将这些 `stagedEvents` 叠加至快照尾部，确保并发多次旁路上下文连贯无盲区。
- **内存等效 `bindingFallback` 解析**：若目标对话持久化 `(model, effort)` 因配置热更新已失效，只读与旁路采样统一经 `bindingFallback` 在内存解析有效绑定并对继承 `maxOutputTokens` 执行钳位 `min(inherited, effectiveEntry.maxOutputTokens)`（零盘写）。

### 第二阶段：双模式隔离采样（`isolatedSample`）

1. **`toolsMode: 'inherit'`（默认）**：原样保留目标对话锁定的 `tools[]` 声明数组并强制设置 `tool_choice: 'none'`（接收流时先于 `length` 强制拒收违规工具调用报 `disallowed-tool-call`），确保固定前缀与闭合历史 **100% 命中远端 Prefix KV Cache**。
2. **`toolsMode: 'disabled'`**：省略出站 `tools` 与 `tool_choice`，并将历史真实工具调用/回执确定性折叠为纯文本块，适用于切换异构小模型或无需缓存复用的轻量分析。
3. **结构化输出门控与步内重试**：遵循 `Profile.limits.modelRetry`（仅对 4 码可重试错误退避重试）；若 `outputSchema` 校验未通过，三语言统一抛出 **`400 invalid-output`**，绝不进入 `onComplete`。

### 第三阶段：先记账后锁外回调与 `SidebandCommit` 受控写回

```ts
export interface SidebandCommit {
  readonly snapshot: {
    readonly conversationId: string;
    readonly branchId: string;
    readonly snapshotSeq: number;
    readonly unitIds: readonly string[];
  };
  /**
   * 写入原生 role:"event" 运行事件：
   * - 严格校验 spec.event 属于 9 类持久化事件白名单（拒绝未知/3类瞬态名/伪造 createdAt/未知键，报 400 invalid-input）；
   * - 目标已 closed 或在 closingConversations 屏障中：静默跳过；
   * - 目标 idle：直接原子物化为持久化 role:"event" 主历史消息（保持 stagedEvents = []）；
   * - 目标 active/paused：原子追加至 stagedEvents（在下次 BoundaryCommit 或迁回 idle 时同批物化清空）。
   */
  recordEvent(spec: RuntimeEventSpec): void;
  /** 提交选择性区间压缩视图（完备划分校验 + snapshotSeq 单调 CAS 保护） */
  commitCompactionView(plan: CompactionPlan): boolean;
  /** 原子更新对话级非历史元数据 */
  setConversationMeta(patch: Readonly<Record<string, JsonValue>>): void;
}
```

**全局静止不变量**：`lifecycle === 'idle' => stagedEvents.length === 0`。任何 `persistent` 对话从 `active` 或 `paused` 迁回 `idle`（`completeTurn` / `failTurn` / `cancel` / `recover`）都在同一原子批次内将非空 `stagedEvents` 物化为持久化 `role: "event"` 主历史消息并清空 `stagedEvents`；`ephemeral` 自动关闭与 `terminate()` 清空 `stagedEvents = []`；`pointReady()` 同步校验 `stagedEvents.length === 0`。

## 10.3 基于 `conversation.sideband` 构建的四大内置机制

| 上层机制 | 触发入口 | `prompt` 与 `outputSchema` 配方 | `onComplete(output, commit)` 结算行为 |
|---|---|---|---|
| **1. 跨对话只读咨询（`conversation_ask`）** | [第 12.3 节](12-agent-communication.md#123-conversation_ask基于-sideband-的双端留痕咨询) | 注入咨询方身份与问题；支持对已 `'closed'` 对话只读查询 | 调用 `commit.recordEvent({ event: 'conversation_consulted', content, meta })` 留痕（目标 `'closed'` 或关闭屏障中自动跳过），将答复返回提问方 |
| **2. 后台异步上下文压缩** | [第 8.4 节](08-context-budget.md#84-统一压缩引擎基于-sideband-的异步阻塞与溢出恢复闭环) 启用 `compaction` 且达软水位 | 拟合最长可容纳闭合前缀 `[u_1..u_k]` + 单元目录 + OpenAI `strict: true` `CompactionPlanSchema` | 调用 `commit.commitCompactionView(output)` 校验区间划分与 CAS 单调性后落盘 `CompactionView`，后续无锁拼接并发尾部 |
| **3. 步前阻塞与上游溢出压缩** | 启用 `compaction` 且达硬水位或主采样遇上游 `context-overflow` | 复用同源配方（已有单飞后台压缩在途时直接汇合等待，支持 `0ms` 取消/抢占） | 落盘新 `CompactionView` 后立即重算预算或以新 `request:<newRef>` 重发主请求 |
| **4. 非侵入进度探针（`probe`）** | `conv.probe(opts)` | 注入阶段进展提炼提示词与可选 Schema | 纯只读透传返回，不修改历史与压缩视图，支持内存 `bindingFallback` 并计入 `conv.whenIdle()` |

## 10.4 并发隔离、异常收口与分支从属不变量

1. **采样并发执行、提交原子定序与异常不毒化 `pointReady`**：同一对话允许多个 `sideband` 并行采样；若 `onComplete` 抛出异常，运行时在 `catch` 路径原子将 `sideband:<runId>` 结算为 `'failed'`（保留已合法提交的 `request.result` 与 `attempt(succeeded)` 计量，抛弃未提交的 `commit` 缓冲），绝不残留 `'running'` 毒化 `pointReady()` / `rewind` / `rebind`。
2. **句柄严格密封**：`onComplete` 返回或抛错后 `SidebandCommit` 立即密封，任何逃逸引用后续调用三语言统一抛出 **`409 sideband-sealed`**。
3. **生命周期与分支从属**：每个 `SidebandRun` 绑定发起时的 `(conversationId, branchId)`；`rewind` 切离分支时拒绝过期提交；目标终结关闭（`terminate()`）不强行误杀并发只读 `sideband`/`probe` 的 `attempt:*`（仅跳过 `recordEvent` 写回）。
