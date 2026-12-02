# 04 · Layer 2：ReAct 循环、五车道调度、正交指令与结算裁决

> 对应共同合同：[async-execution-engine@0.4.0](../../openspec/specs/async-execution-engine/spec.md) · [tool-conversations@0.11.0](../../openspec/specs/tool-conversations/spec.md)

Layer 2 是单对话的执行内核：将模型推理循环、异步多工具并行重叠、外部干预控制与轮次结算门控统一收敛在单一确定性状态机中。

---

## 1. 11 相位 `ReActLoop` 与 `BoundaryCommit` 单一漏斗

每个 `Conversation` 的运行状态由精确的 11 相位枚举（`ReActPhase`）刻画，所有持久状态变更仅在唯一汇合漏斗 **`BoundaryCommit`** 单批原子落盘：

```text
Idle ──(followUp / inbox唤醒)──► BoundaryCommit ──(超0.95硬水位)──► BlockingCompact
  ▲                                 │   ▲                                  │
  │                                 │   └──────────────────────────────────┘
  │                                 ▼
  │                              Sampling ──(无工具调用)──► CompletionGate ──(settle)──► Idle / Closed
  │                                 │                            │    │
  │                            (含toolCalls)           (continue)│    └──(pause)──► Paused(host_pause)
  │                                 ▼                            ▼
  │                            BatchAdmit ──────────────► BoundaryCommit (合成反馈同轮续跑)
  │                                 │
  │              ┌──────────────────┼──────────────────┐
  │              ▼                  ▼                  ▼
  │        SuspendedWait       Coalescing        (全部立即终态)
  │      (ask_user / wait)  (并行重叠与合并窗)          │
  │              │                  │                  │
  │              └──────────────────┴──────────────────▼
  │                                              PairReceipts ──► BoundaryCommit (下一步采样)
  │
  └──(cancel / interrupt([]))──► Paused(user_interrupt) / Idle / Closed
```

### `BoundaryCommit` 单一漏斗铁律
每次进入下一次 `Sampling` 前，`BoundaryCommit` 在单次 `Journal.append` 批次内按确定顺序原子完成：
1. **两档面解析**：轮次启动（Turn Start）时锁定本轮核心面 `pinnedCore`（`providers`、`profiles`、`registeredTools`、`workspaceInstructions`），后续同轮每步保持一致；同时实时结合当前 `HostSurfaceSnapshot.toolGroups` 与会话三层覆盖栈（`memory > session > HostSurface`）解析本步有效工具集，并按与 `announcedToolPool` 的差量决定是否在 Layer 7 尾部附带极简 `<tool_changes>` 通知（推进观测基准）；
2. 认领并应用待决 `steer` 指令（更新 `activeBinding`、合并消息）；
3. 排空跨对话 `stagedBackfills`（`conversation_consulted`）与待交付 `Inbox` 来信（`conversation_inbox_delivery`）；
4. 合并来自 `CompletionGate` 的同轮合成反馈（`completion_settle_feedback` / `completion_gate_reminder`）；
5. 检查后台压缩是否已提交新 `CompactionView` 并执行无锁尾拼接；
6. 检查 Tier 3 `maxSessionTokens` 水位（超限则停入 `Paused(quota_paused)`）与 Tier 1 单轮配额；
7. 若估算上下文超出 `0.95` 硬水位，转入 `BlockingCompact`（先单飞等待在途后台压缩）。

---

## 2. 唯一五车道自动重叠 `ToolScheduler`

当模型单步发出多个 `tool_calls` 时，内核在 `BatchAdmit` 阶段按工具性质自动分流至五条正交车道，**对业务工具零 Schema 污染**（不强迫模型手写调度参数）：

| 车道 | 典型工具 | 并发槽位与调度语义 |
|---|---|---|
| **1. `ImmediateControl`** | `task_board`、`conversation_cancel`、`background_task(status/cancel)`、`search_tools`、`search_skills`、`load_skill`、`read_artifact`、`recall_context` | **零槽位占用**，同批优先同步/瞬时收敛，不阻塞也不消耗 `maxConcurrentTools` |
| **2. `SuspendWait`** | `ask_user`、`conversation_observe(wait=true)`、`background_task(wait)` | **零槽位挂起**，事件驱动等待，绝不阻塞同批兄弟工具，也不占用 `ConcurrentPool` 槽位 |
| **3. `ConcurrentPool`** | 普通本机与 MCP 领域工具 | 受 `Profile.toolScheduling.maxConcurrentTools`（默认 `1`）有界并发池控制；等待 `tool_approval` 期间**立即释放并发槽位**供其他已就绪工具先行 |
| **4. `ExclusiveSerial`** | 列入 `Profile.toolScheduling.serialTools` 的工具（如本地写构建/共享端口工具） | 排空前序后严格串行独占执行，与同批及后续调用不重叠 |
| **5. `ExclusiveTerminal`** | `submit_turn_output` | 轮次终结门控工具，等待同批证据工具完成并触发 `validate` 与 `CompletionGate` |

### 自适应合并窗、3 点原子执行前复检与后台长任务（`background_task`）
- **原序配对（`PairReceipts`）**：无论并行工具实际完成顺序如何，写入历史的 `role: 'tool'` 回执严格按模型声明顺序一一配对。
- **自适应聚拢**：全批在聚拢窗口内快速完成时立即零延迟闭合进入下一步采样；若存在耗时工具，进入自适应合并窗（`quietWin` / `maxWin` / `errorWin`）重叠交付已完成结果。
- **3 点原子执行前复检（防热禁用/Schema 漂移误执行）**：每个冻结请求在采样前记录暴露工具的规范指纹表（`FrozenRequest.toolFingerprints`），并绑定到每条 `CallRecord.toolFingerprint`；调度器在以下 **3 个检查点**基于当前 `HostSurfaceSnapshot`、三层会话覆盖栈与轮次锁定的 `pinnedCore` 原子复检：
  1. **`BatchAdmit` 准入点**：模型输出 `tool_calls` 刚进入调度前；
  2. **审批恢复点**：`tool_approval` 获批准备真正入槽派发前；
  3. **宿主 `execute` 派发前瞬间**（持短锁抓取消耗计数器 `inFlight` 后执行，确保 `updateSurface().retired` 零漏算）。
  - 若目标工具已被会话覆盖禁用、服务禁用或热删 → 零宿主调用，直接生成 `isError: true` 结构化回执 **`tool-disabled`**；
  - 若目标工具仍可用但其当前 `fingerprint` 与 `FrozenRequest` 冻结指纹不一致 → 零宿主调用，直接生成 `isError: true` 结构化回执 **`tool-changed`**（要求模型按最新 Schema 重新调用）；
  - 若仅执行闭包被同 Schema 刷新（`fingerprint` 不变）→ 透明无缝调用新闭包。
- **按需后台化与活跃保持**：工具声明了 `background: { foregroundTimeoutMs, maxLifetimeMs, allowDetach?, kind? }` 且 `Profile.background` 已启用时，内核自动挂载内置 `background_task` 工具；前台执行超期时自动平滑提升至后台任务表并向模型返回句柄。**只要当前对话仍有未结束的后台任务，即便其来源动态工具组已被禁用或移除，内置 `background_task` 控制工具仍保持挂载直至全部后台任务排空**，确保模型可继续查询/等待/取消在途任务。

---

## 3. 正交控制事务：`Directive = Control × BehaviorSet`

宿主对任意对话（根对话或任意子对话）的所有控制与配置变更统一收敛为正交原语 `directive(control, behaviors?, options?)`（及便捷语法糖 `submit` / `followUp` / `steer` / `interrupt` / `cancel`）：

### 3.1 四控制动词（`DirectiveControl`）

| 动词 | 切入时机与核心语义 |
|---|---|
| **`followUp`** | 活跃态或已有排队项时按 FIFO 排队等待当前轮次结束（受 `maxQueuedInputs` 限制，满队报 `429 queue-full`）；**不含 `message` 的纯绑定 `followUp`（空闲态直写或轮后排空）仅按序合并 `activeBinding` 与 `BINDING_KEY` 对账并保持 `idle`（零幽灵轮次，全会话 `pointReady` 时补发安全点），仅遇含 `message` 指令或可唤醒 `wake: 'always'` 收件箱才开启唯一新轮次**；`Paused` 态非空 `followUp` 直接作用于当前绑定解冻续跑 |
| **`steer`** | 在活跃对话的下一个 `BoundaryCommit` 安全边界增量合并生效（共享当前轮次与剩余额度）；空闲态纯绑定 `steer` 仅原位更新绑定保持 `idle`；`Paused` 态发送非空 `steer` 即原位解冻续跑；**纯配置 `steer`（无消息）不会误唤醒 `conversation_observe(wait=true)`** |
| **`interrupt`** | 三阶段原子打断：清理未提交流式草稿、按 `cancelRunningTools` 排空并配对在途工具回执；**若携带新消息则原位注入继续执行；若 `behaviors` 为空（`interrupt([])`）则将对话安全置入 `Paused(user_interrupt)`** |
| **`cancel`** | 确定性终止活跃轮次并按三独立布尔策略收尾（无活跃工作且无关闭/回收目标时返 `409 nothing-to-cancel`） |

### 3.2 11 个无序正交行为槽（`DirectiveBehavior`）

同一条 `Directive` 内各行为槽顺序无关（Stage 1 交换归约），重复声明同一槽报 `400 conflicting-behaviors`；所有槽在 Stage 2 联合预检通过后才落盘：

| `type` | 载荷 | 运行期生效规则 |
|---|---|---|
| `'message'` | `{ content: string \| InputContentPart[] }` | 注入纯文本或图文多模态用户消息（纯文本模型含图报 `400 modality-not-supported`） |
| `'model'` | `{ model: '<provider>/<model>' }` | 必须属于 `Profile.models.allowed`（若声明），否则 `400 model-not-allowed` |
| `'effort'` | `{ effort: ReasoningEffort }` | 必须属于目标模型 `reasoningEfforts`（若声明），否则 `400 effort-not-allowed` |
| `'maxOutputTokens'` | `{ maxOutputTokens: number }` | 正整数，不超过目标模型声明上限 |
| `'instructions'` | `{ preset?: string \| null }` | 切换或清除 `Profile.instructionPresets` 预设 |
| **`'settlePolicy'`** | **`{ preset: string \| null }`** | **运行期热切 `CompletionGate` 命名预设（`string` 须存在于 `Profile.completion.settlePresets`；`null` 显式关闭门控，立即放行结算）** |
| `'tools'` | `{ tools: string[] \| null }` | 可选显式收窄清单：传 `string[]` 基于当前对话 `toolPool` 边界（不含内存覆盖层）校验并收窄为子集，运行时再与三层覆盖栈求交（越界报 **`403 tool-outside-pool`**）；传 **`null`** 解除显式收窄并恢复完整跟随 `toolPool` |
| `'allowAskUser'` | `{ allowAskUser: boolean }` | 单调受限：仅当 `Profile.humanInteraction.allowAskUser === true` 时可设为 `true`（不可越权开启） |
| `'skills'` | `{ skills: string[] }` | 切换当前对话激活的快照技能列表 |
| `'timeout'` | `{ turnDurationMs: number \| null }` | 调整或取消当前对话后续/当轮 `turnDurationMs`（不放宽已冻结上限） |
| `'sessionQuota'` | `{ maxSessionTokens: number \| null }` | 动态调整或解除会话级 Tier 3 Token 水位 |

### 3.3 `DirectiveOptions`：幂等与取消三独立参数

| 字段 | 说明 |
|---|---|
| `requestId` | `1..128` 字符幂等键；同 ID 且归约指纹一致返回原 `DirectiveResult`（`replayed: true`），同 ID 载荷不同报 `409 request-id-conflict` |
| `branchId` | 显式绑定分支头，已 `rewind` 切换分支时拒绝为 `409 stale-branch` |
| `reclaimQueuedInputs` | 取消时是否回收排队未消费的 `followUp` 输入 |
| `cancelRunningTools` | 打断/取消时是否中止在途工具（已排队的工具以 `not-executed` 闭合，在途慢工具在有界排空超时后按重放安全性保守收口） |
| `cascadeChildren` | 取消父对话时是否级联取消活跃子对话（传 `false` 可保留独立 `'persistent'` 子对话继续推进） |
| `closeConversation` | `cancel` 收尾后是否将目标对话归档为 `'closed'` |
| `discardUncommittedDraft` | 丢弃未提交流式草稿 |

---

## 4. 通用 `CompletionGate` 结算裁决器

`CompletionPolicy` 的三种模式（`'open'`、`'strict'`、`'collaborative'`）**统一支持**可选的宿主结算钩子 `onBeforeSettle`、命名预设表 `settlePresets` 与单轮最大打回次数 `maxSettleBounces`（默认 `5`）。宿主可据此在不改动内核的前提下实现任意自定义 Goal 模式、质量评审闭环或审批停顿。

### 4.1 两种候选产出与触发顺序

1. **`strict` / `collaborative` 模式**：模型调用 `submit_turn_output` → 先通过 `outputSchema` JSON Schema 校验 → 再执行可选 `validate(candidate, ctx)` → 通过后构造 `{ kind: 'contract', output }` 进入 `CompletionGate`（`strict` 模式下模型若输出纯文本漏调 `submit_turn_output`，内核以成对 `synthetic: true` `completion_gate_reminder` 留在本轮纠正，零伪造 `role: "user"`）。
2. **`open` / `collaborative`（纯文本回复）模式**：模型完成自然回复（`stop === 'stop'` 且无工具调用）→ 构造 `{ kind: 'reply', text, model, responseRef }` 进入 `CompletionGate`。
3. **生效裁决器选择**：若 `activeBinding.settlePreset` 为字符串 → 执行 `settlePresets[preset]`；若显式为 `null` → 跳过门控直接结算；若为 `undefined` → 执行 `onBeforeSettle`（如有）。
4. **`TaskBoard` 防悬空守卫**：若启用了 `TaskBoard` 且 `requireCleanOnSettle === true`（默认），在进入宿主 `onBeforeSettle` 之前，若看板仍有 `in_progress` 项，内核自动以合成反馈提醒模型先收口看板（每个看板修订号 `rev` 至多提醒一次，防止死循环）。

### 4.2 `TurnSettleContext` 与 `ctx.probe()` 零污染候选检视

宿主在 `onBeforeSettle(ctx)` 中收到只读上下文：
- `candidate`：`{ kind: 'reply', text, model, responseRef }` 或 `{ kind: 'contract', output }`
- `bounceCount` / `maxSettleBounces` / `preset`
- `conversationMetadata`（只读）、`taskBoard`（当前看板快照或 `null`）、`signal`
- **`ctx.probe({ prompt, outputSchema?, model?, effort?, maxOutputTokens?, toolsMode? })`**：复用对话当前已提交历史 + **未落盘的本次文本候选**（默认 `toolsMode: 'inherit'` 携带有效工具与 `toolChoice: 'none'` 100% 命中 Prefix KV Cache，也可设 `toolsMode: 'disabled'` 省略工具并折叠历史工具消息以省 Token 或跨模型裁判），**零历史污染**（仅计入 Session 用量）。

### 4.3 三种结算裁决（`SettleDecision`）

| 返回值 | 运行时精确行为 |
|---|---|
| `{ action: 'settle', normalizedOutput? }` | 放行结项，提交 `turn_completed` 并回 `idle`（`ephemeral` 回 `closed`）；若有 `normalizedOutput` 则作为最终输出落盘 |
| `{ action: 'continue', feedback, source? }` | **绝不提前进入 `idle`、绝不提前唤醒等待父对话 `conversation_observe(wait=true)`**；以成对 `synthetic: true` `completion_settle_feedback` 留在本轮注入 `feedback` 并继续下一步推理。若 `bounceCount >= maxSettleBounces` 则停止继续打回并按失败/上限收敛 |
| `{ action: 'pause', reason? }` | 将对话安全置入 **`Paused(host_pause)`** 并持久化 `pauseNote = reason`，保留待结算候选状态 |

### 4.4 `Paused(host_pause)` 冷恢复无损重入

进入 `Paused(host_pause)` 后即使进程重启冷打开，再调用 `session.resume()`（或发送 `steer` 解冻）：
- 若宿主通过 `steer([{ type: 'settlePolicy', preset: null }])` 关闭门控，原已通过 `submit_turn_output` 校验的候选**无需模型重调工具**即可直接结算完成；
- 若保持门控开启，则以原候选重新进入 `CompletionGate` 复审或按新 `steer` 指示继续修正。

### 4.5 实战用法：用 `CompletionGate` 实现自定义 Goal 收敛循环

```ts
// TypeScript：声明带可热切 Goal 预设的 Profile
const goalProfile = defineProfile({
  id: 'goal-worker',
  instructions: 'Complete the assigned engineering goal thoroughly.',
  models: { default: 'anthropic/sonnet' },
  tools: ['run_tests', 'edit_file'],
  taskBoard: true,
  completion: {
    mode: 'open',
    maxSettleBounces: 6,
    settlePresets: {
      'strict-goal': async ctx => {
        const verdict = await ctx.probe<{ achieved: boolean; gap: string }>({
          prompt: 'Inspect the candidate reply and tool evidence. Is the user goal 100% verified by test output?',
          outputSchema: {
            type: 'object',
            properties: { achieved: { type: 'boolean' }, gap: { type: 'string' } },
            required: ['achieved', 'gap'],
          },
        });
        if (verdict.output.achieved) return { action: 'settle' };
        if (ctx.bounceCount >= 4) return { action: 'pause', reason: `Need human review: ${verdict.output.gap}` };
        return { action: 'continue', feedback: `Goal gap remains: ${verdict.output.gap}`, source: 'goal-judge' };
      },
    },
  },
});

// 运行期按需激活 Goal 模式，或在必要时显式关闭门控：
await conv.followUp([
  { type: 'settlePolicy', preset: 'strict-goal' },
  { type: 'message', content: 'Implement and verify storage migration.' },
]);
// 若进入 Paused(host_pause)，人工确认后关闭门控直接放行：
await conv.steer([{ type: 'settlePolicy', preset: null }]);
```
