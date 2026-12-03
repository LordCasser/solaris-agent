# 06 · Layer 4：上下文装配、选择性压缩与零 LLM 召回

> 对应共同合同：[context-compaction@0.2.0](../../openspec/specs/context-compaction/spec.md) · [tool-conversations@0.10.0](../../openspec/specs/tool-conversations/spec.md)

Layer 4 管理有限模型上下文窗口内的全部信息流动，核心设计目标是：**在维持 100% 远端 Prefix KV Cache 稳定性的前提下，实现动态工具零噪音增量通知、确定性的闭合单元选择性压缩与零模型调用原文召回**。

---

## 1. 上下文 7 层拼装结构、4 段出站工具序与 Layer 7 `<tool_changes>`

每次冻结模型请求时，运行时严格按固定顺序拼装上下文，确保前半段前缀跨步字节不变：

```text
[稳定前缀区 — 供远端 Prompt Caching 命中]
  Layer 1  Foundation & Profile Instructions   基础护栏 + Profile.instructions（或预设）+ workspaceInstructions
  Layer 2  Static Knowledge & Default Skills   Profile.knowledge.staticText + 默认加载的技能正文
  Layer 3  Discoverable Skill Catalog          可发现技能摘要目录（受 catalogBudgetTokens 约束）
  Layer 4a Runtime Tools Guidance              按能力开关同源生成的内置运行时工具说明（委派/黑板/交付/提问）
  Layer 4b Active Domain Tool Usage Prompts    当前已激活业务工具的 usagePrompt（延迟工具准入后才出现）
  Layer 5  Active Tool Declarations            冻结的 tools[] JSON Schema 列表（4 段确定性出站顺序）
  Layer 6  Conversation History                CompactionView（已折叠 c_<N> 摘要 + 保留 u_<N> 原文）+ RawTail 无锁拼接

[瞬态尾区 — 绝不污染 Layer 1–5 稳定前缀]
  Layer 7  Ephemeral Tail Projections          有序 layer7Notices 瞬态尾部通知（task_board_notice / tool_changes_notice）
```

### 关键缓存、出站序与 `<tool_changes>` 规则
1. **绝不在历史中间插入 `role: 'system'`**：`system` 角色仅出现在第 0 条稳定前缀中，历史压缩摘要锚点均以结构化用户/对话边界形式承载。
2. **Layer 5 四段确定性出站 `tools[]` 顺序**：为避免后台热注入动态工具重排静态工具声明导致远端前缀缓存失效，出站 `tools` 严格按四段稳定拼接：① 系统内置工具 → ② 静态核心组（`'default'`）eager 工具 → ③ 动态组 eager 工具 → ④ 经 `search_tools` 发现的 deferred 工具（按发现先后追加）。
3. **动态黑板与工具变动永不写进 `system`**：
   - `TaskBoard` 仅在初始注入、压缩后恢复或 `in_progress` 超过 `staleStepsReminder`（默认 4 步）未更新时，在 **Layer 7 末尾** 附带 `task_board_notice`；
   - **`<tool_changes>` 差量尾部通知（`tool_changes_notice`）**：每次 `BoundaryCommit` 将当前有效工具视图与该对话持久基准 `announcedToolPool`（按单工具及 `groups: { [group]: { kind, tools } }` 追踪）做差，**仅当实际可用工具或组内工具清单发生实质新增/移除时**，才于 Layer 7 末尾附带极简 `<tool_changes>` 标签——**只列出工具名或工具组级别的增减，绝不倾倒描述或参数 Schema**，且仅当 `search_tools` 已挂载时提示模型按需调用 `search_tools` 发现细节；常规步骤与同 Schema 闭包重连零注入。
4. **`anthropic-messages` 四断点与多 Layer 7 通知 Extended Thinking 兼容**：Anthropic 协议最多安放 4 个 `cache_control: { type: "ephemeral" }` 断点；协议层通过 `while` 循环安全剥离末尾全部 `LAYER7_NOTICE_NAMES`（`task_board_notice`、`tool_changes_notice`），待第 3 缓存断点落位后再统一折叠进末尾 `user` 消息，既 100% 保护持久前缀缓存，又避免破坏 Extended Thinking 的 assistant 块边界。

---

## 2. 无副作用实时预算自省：`context()` 与 `contextBudget()`

宿主可随时调用 `session.context(conversationId?)` 或 `conv.context()` / `conv.contextBudget()` 获取纯同步、零 I/O、零采样的实时窗口占用快照：

- `contextTokens`：当前模型声明窗口上限；
- `maxOutputTokens`：当前生效输出预留上限；
- `headroomTokens`：安全余量（来自 `Profile.context.headroomTokens`）；
- `availableInputTokens`：`contextTokens - maxOutputTokens - headroomTokens`；
- `estimatedInputTokens`：当前已组装历史 + 系统前缀 + 工具声明 + 视觉图片瓦片的估算输入 Token；
- `utilizationRatio`：`estimatedInputTokens / availableInputTokens`（用于判定是否接近 `0.75` 软水位或 `0.95` 硬水位）。

---

## 3. 闭合单元（`ContextUnit`）与选择性跨度压缩

### 3.1 不可分割的闭合单元模型

为杜绝传统“按消息条数硬切”破坏 `assistant(tool_calls) ↔ role: 'tool'` 配对或割裂思维链，内核将可见历史切分为严格不可分割的闭合单元序列（双命名空间避免多代压缩后 ID 碰撞）：

- **`u_<N>`（原子原文单元）**：单调递增编号，例如一轮完整的 `[user]` 或 `[assistant(tool_calls), tool_1, ..., tool_k]` 或成对 `synthetic` 交换；**绝不从工具调用与回执中间切开**。
- **`c_<N>`（已压缩摘要锚点）**：先前压缩产出的不可变摘要跨度；多代渐进压缩时保持单调递增编号不复用旧 ID。

### 3.2 `CompactionPlan` 与 `sideband` 驱动

压缩本身完全作为 `conversation.sideband({ kind: 'compact', ... })` 执行（100% 复用 Prefix KV Cache）：
1. 模型仅接收闭合单元边界快照与分区提示词，在紧凑输出上限 **`maxOutputTokens <= 4096`** 下输出结构化 `CompactionPlan`（有序跨度列表，每段声明 `keep` 原文保留或 `compact` 结构化摘要 + `preservedRefs`）。
2. 内核执行纯函数校验 `validateAndMaterializePlan`：核对跨度连续完整覆盖全部待压缩单元且无遗漏无重叠、确实产生净 Token 收益（若历史已被覆盖或无净收益则以 `status: 'noop'` 零提交返回，避免无意义写盘）。
3. 摘要锚点显式标注 **`scope: "replaced_history_only"`**（防止模型误把局部摘要当成当前未压缩尾部状态），并经 `SidebandCommit.commitCompactionView()` 4-part CAS 提交至 `compaction-view:<cid>:<viewId>`。
4. **无锁尾部拼接（`CompactionView + RawTail`）**：后台压缩覆盖截至 `coveredThroughSeq` 的前缀期间，前台对话可继续并发推进新步骤；视图提交后，后续采样直接拼接 `CompactionView(<= coveredThroughSeq) + RawTail(> coveredThroughSeq)`，**零阻塞、零丢失任何并发新消息**。

---

## 4. 双水位单飞协调与聚焦手动压缩 `compact()`

`CompactionCoordinator` 为每个对话维护单飞协调器，保证同一时刻至多一个有效压缩运行并严格成对发出 `compaction_started` / `compaction_settled` 观察事件：

| 触发类型 (`trigger`) | 触发条件 | 并发与容错行为 |
|---|---|---|
| **`background`（软水位）** | `utilizationRatio >= backgroundTriggerRatio`（默认 `0.75`） | 分离式后台异步运行，**完全不中断前台对话**；任何失败/异常内部吸收并报告 `status: 'failed'`，绝不导致前台轮次报错 |
| **`blocking`（硬水位）** | `utilizationRatio >= blockingLimitRatio`（默认 `0.95`）或超出可用预算或上游返回 `context-overflow` | 进入 `BlockingCompact` 相位；**若已有在途 `background` 压缩则先单飞复用等待其结算**，再决定是否仍需补压；若压后仍不足则安全降级 |
| **`manual`（手动聚焦）** | 宿主调用 `session.compact({ conversationId?, focus?, prompt?, model?, signal? })` 或 `conv.compact(...)` | 支持传 `focus` 指定保留重点（如 `"保留全部 SQLite 错误日志与行号"`）及可选覆写 `model`；**当传入非空 `focus` 时，若后台存在无焦点的软水位压缩，会显式抢占取消该后台任务（保证先发出 `status: 'cancelled'` 成对事件）再执行聚焦压缩** |

```ts
// TypeScript：对指定对话触发带保留重点的手动聚焦压缩
const outcome = await conv.compact({
  focus: 'Keep all database schema diffs and failing test assertions verbatim.',
  model: 'anthropic/haiku', // 可选使用轻量模型（须在目录中声明）
});
// outcome: { compacted, commitSeq?, viewId?, coveredThroughSeq?, beforeTokens?, afterTokens?, reason? }
```

---

## 5. 按需发现与大附件续读工具

内核自动提供四组低 token 占用的按需拉取工具（均运行在 `ImmediateControl` 第 1 车道，不占并发槽位）：

| 内置工具 | 启用条件 | 用途与核心约束 |
|---|---|---|
| **`recall_context`** | 存在已压缩历史（`CompactionView`） | 按闭合单元坐标 `[startUnitId, endUnitId]` 或词法检索**零 LLM 调用**精确回读被折叠的原始消息与工具证据；若 `Profile.context.recall.synthesis === true` 支持可选辅助合成（用量记入 `recall` 用途） |
| **`read_artifact`** | 满足 8 条件并集：`hasActiveDomainTools \|\| hasDeferredPool \|\| hasSearchTools \|\| canComm \|\| hasLoadSkill \|\| hasCompactedHistory \|\| hasInboxArtifacts \|\| hasOwnPersistedArtifacts` | 三语言统一参数 `{ artifactRef, offset?, limit? }`（`limit` 默认并安全限幅至当前对话生效模型的动态 `effectiveLimit`［默认 `contextTokens` 的 `10%`，缺省兜底 `64 KiB`、硬上限 `256 KiB`、并行批次共享 `<= 384 KiB`］、`limit = 1..3` 在多字节字符起点强制推进至少 1 个完整 UTF-8 码点）；经二分编码器 `encodeArtifactPage` 返回完整可解析 JSON `{ artifactRef, text, nextOffset, totalBytes, done }` 严格满足 `serializedInnerJsonBytes <= effectiveLimit` 并终态绕过通用截断管线（永不二次截断、永不生成二次产物、证据 `{ value: page }` 直接内联）；按持久字面 `call.continuation.p1` 匹配跨 `forkSession` 无缝续读；自有裸 `<64-hex>` 文件缺失或 SHA-256 篡改报 `503 artifact-unavailable`，未授权或不存在报 `404 artifact-not-found` |
| **`search_tools`** | 有效延迟工具集非空，或 `Profile.toolPool.mode === 'dynamic'` 且 `discovery === 'always'` | 按关键词搜索当前对话工具池内有效的延迟工具（受三层覆盖栈实时过滤），准入后于下一冻结请求自动装入完整参数 Schema 与 Layer 4b `usagePrompt` |
| **`search_skills` / `load_skill`** | `Profile.knowledge.allowedSkills` 与本轮锁定的不可变内存 `HostSurfaceSnapshot.skills` 交集中存在未固定技能（`onDemandEntries` 非空） | **非静默两阶段渐进披露**（默认 `catalogBudgetTokens = 2048` / `null` 不限）：预算内直接内联 `<available_skills>` 并挂载 `load_skill({ id })`；超预算或 `disclosure: 'search_only'` 输出含命名空间计数的 `<available_skills mode="search" total="N">` 摘要并从首轮恒定挂载 `search_skills({ query, prefix?, limit? })` 与 `load_skill({ id })`；**保 KV Cache**：`load_skill({ id })` 严格校验 `id ∈ pinnedSurface.skills ∩ effectiveAllowedSkillIds` 且永不改写 `activeBinding.loadedSkills` 或 Layer 3（内联阈值为 `min(max(32 KiB, effectiveLimit), max(1_024, floor(384 KiB / batchSize)))`，满足 `serializedInnerJsonBytes` 阈值时以 `role: 'tool'` 一次完整内联返回，超出时自动经 `addressDisplay` 落盘为 `p1.<sha256>` 产物并返回 `<= effectiveLimit` 序列化字节预览与 `nextOffset` 供 `read_artifact` 续读；历史回执已持久化于本会话日志与 `artifacts/`，零外部目录依赖、零宿主路径泄漏） |
