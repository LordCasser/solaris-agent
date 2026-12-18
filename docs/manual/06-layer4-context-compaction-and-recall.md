# 06 · Layer 4：上下文装配、协议感知估算、选择性压缩与零 LLM 召回

> 对应共同合同：[context-compaction@2.0.0](../../openspec/specs/context-compaction/spec.md) · [tool-conversations@2.0.0](../../openspec/specs/tool-conversations/spec.md) · [session-configuration@2.0.0](../../openspec/specs/session-configuration/spec.md)

Layer 4 管理有限模型上下文窗口内的全部信息流动，核心设计目标是：**在维持 100% 远端 Prefix KV Cache 稳定性的前提下，实现协议感知输入估算与 O(1) 同路由动态校准、1M 长上下文选择性压缩闭环与零模型调用原文召回**。

---

## 1. 上下文 7 层拼装结构、4 段确定性出站工具序与 Layer 7 尾通知

每次冻结模型请求时，运行时严格按固定顺序拼装上下文，确保前半段前缀跨步字节不变：

```text
[稳定前缀区 — 供远端 Prompt Caching 命中]
  Layer 1  Foundation & Profile Instructions   基础护栏 + workspaceInstructions + Profile.instructions（或预设）
  Layer 2  Static Knowledge & Default Skills   Profile.knowledge.staticText + activeBinding.loadedSkills 正文
  Layer 3  Discoverable Skill Catalog          可发现技能摘要目录（受 catalogBudgetTokens 约束）
  Layer 4a Runtime Tools Guidance              按能力开关精确同源生成的内置运行时工具说明（委派3档/黑板/交付/提问/召回 `<recall_context>`）
  Layer 4b Active Domain Tool Usage Prompts    当前已激活领域工具的 usagePrompt（延迟工具准入后才出现）
  Layer 5  Active Tool Declarations            冻结的 tools[] JSON Schema 列表（4 段确定性出站顺序）
  Layer 6  Conversation History                CompactionView（已折叠 c_<N> 摘要 + 保留 u_<N> 原文）+ RawTail 无锁拼接

[瞬态尾区 — 绝不污染 Layer 1–5 稳定前缀]
  Layer 7  Ephemeral Tail Projections          有序原生 role: "event" 瞬态尾部通知（task_board_notice / tool_changes_notice）
```

### 关键缓存、出站序与 Layer 7 规则
1. **绝不在历史中间插入 `role: 'system'`**：`system` 角色仅出现在第 0 条稳定前缀中；全部历史与瞬态运行事件均由 Schema v8 原生 `role: 'event'` 承载（包括 `tool_scheduling_results` 与 `compacted_context_anchor`）。
2. **Layer 5 四段确定性出站 `tools[]` 顺序（四语言逐项一致）**：
   - **Segment 1**：非延迟静态核心工具（按 `Profile.tools` 声明顺序）；
   - **Segment 2**：内置系统工具（固定常量顺序，其中委派协作段严格为 `conversation_spawn → conversation_configure → conversation_cancel → conversation_terminate → conversation_observe → conversation_ask → conversation_delegate → conversation_send`）；
   - **Segment 3**：eager 动态组工具（按 `(group, name)` ASCII 码点升序）；
   - **Segment 4**：已准入延迟工具（严格按当前分支成功 `search_tools` 的 Journal 物理 `commitSeq` 顺序纯推导）。
3. **动态黑板与工具变动永不写进 `system`**：
   - `TaskBoard` 仅在初始注入、压缩后恢复或 `in_progress` 超过 `staleStepsReminder`（默认 4 步）未更新时，在 **Layer 7 末尾** 附带瞬态 `role: 'event'` `task_board_notice`（四语言统一过期标签 `<task_board_notice reason="stale" ...>`）；
   - **`<tool_changes>` 差量尾部通知（`tool_changes_notice`）**：每次 `BoundaryCommit` 将当前有效工具视图与持久基准 `announcedToolPool` 做差，仅在可用工具或组内清单实质增减时于 Layer 7 末尾附带极简标签（零描述、零 Schema）；常规步骤与同 Schema 闭包重连零注入。
4. **`anthropic-messages` 四断点与 Extended Thinking 保护**：协议层先循环剥离末尾全部 Layer 7 `role: 'event'` 通知，在 BP3 定位与 `lastPureUserIdx` Extended Thinking 校验完成后再按原序折回末尾 `user` 消息；同时严格保证紧随 `role: 'tool'` 合并进含 `tool_result` 消息的 `role: 'event'`（如 `route_handoff`）不刷新 `lastPureUserIdx`，避免无签名旧助手步引发 HTTP 400。

---

## 2. 预算自省、L2 协议感知估算与 L4 同路由 O(1) 动态校准

宿主可随时调用 `session.context(conversationId?)` 或 `conv.context()` / `conv.contextBudget()` 获取纯同步、零 I/O、零采样的实时窗口占用快照（`ContextBudgetSnapshot`）：

- `contextTokens`：当前生效模型声明窗口上限（经内存 `bindingFallback` 等效解析）；
- `reservedOutputTokens`：当前生效输出预留上限；
- `headroomTokens`：安全余量（来自 `Profile.context.headroomTokens`）；
- `availableInputBudget`：`contextTokens - reservedOutputTokens - headroomTokens`；
- `estimatedInputTokens`：经协议感知估算与 L4 动态向上校准后的估算输入 Token；
- `remainingInputTokens` 与 `ratio`（`estimatedInputTokens / availableInputBudget`）。

### 2.1 L2 协议感知静态输入估算（`estimateInputTokens`）
四语言在 L2 独立提供 `llm/estimate`（包根直接导出 `estimateInputTokens(payload, protocol?)`，保持严格单向 L2 内部 DAG `projection → adapters → estimate`）：
- 在调用任一协议纯线层编码器前，先统一剥离有效内联多模态图片 `parts`（每张活图按 512×512 瓦片公式 `clamp(tiles * 170 + 85, 255, 2560)` 独立计费，未知尺寸按 `1600`，避免 Base64 灌入字节估算）；
- 按目标模型有效 `provider.type`（`'chat-completions' | 'openai-responses' | 'anthropic-messages'`，缺省 `'chat-completions'`）派发计量实际出站 JSON UTF-8 字节（`ceil(bytes / 3) + imageTokens`），使 `openai-responses` 推理摘要与 `anthropic-messages` 块结构如实进入上下文预算评估；与三协议共享 `isSameOriginModel`（通过 `activeModelKey` / `activeModelBindingHash`）。

### 2.2 L4 同路由 O(1) 向上动态校准策略与发前超窗门卫
- **策略层与 L2 物理索引边界分离（`v0.20.0`）**：L2 存储索引仅提供 O(1) 原始物理样本查询（`latestConfirmedTurnAttemptSample(cid)`：严格单调 `(requestCommitSeq, attemptNumber)`、`"input" ∈ finalFields`、`actualInput > 0`、`!malformed`、`purpose === 'turn'`）与 `activeCompactionCommitSeq(cid)`；所有业务校准策略常量与过滤均归属 L4 `runtime/context/selection`：
  - 最小原始样本阈值 `MIN_CALIBRATION_RAW_TOKENS = 4_096`；
  - 同路由校验 `(model, modelBindingHash)` 一致；
  - 压缩屏障校验 `requestCommitSeq > compactionBarrierSeq`（防止压缩前晚到的旧尝试污染压缩后新样本）；
  - 向上校准系数钳位至 **`[1.0, 2.5]`**（`MAX_CALIBRATION_RATIO = 2.5`，只向上保安全，暖开、冷开与 `rewind` 逐字节等价）。
- **发前超窗拒绝**：无论 `Profile.context.compaction` 是否启用，每次采样发前均做窗口预算预检，超窗在四语言统一返回 **`400 context-overflow`**。

---

## 3. 闭合单元（`ContextUnit`）与 OpenAI `strict: true` 选择性跨度压缩

### 3.1 五类不可分割闭合单元模型

内核将可见历史切分为 5 类不可分割闭合单元（`ContextUnitKind = 'user_input' | 'tool_step' | 'assistant_reply' | 'event' | 'compacted_summary'`），采用双单调命名空间杜绝多代压缩后 ID 碰撞：

- **`u_<N>`（原子原文单元）**：单调递增编号，例如单条 `'user_input'`、完整的 `[assistant(tool_calls), tool_1, ..., tool_k]`（`'tool_step'`，**绝不从工具调用与回执中间切开**）、纯文本 `'assistant_reply'`，以及**每条持久化 `role: 'event'` 独立构成原子 `'event'` 单元**（绝不拼入普通工具对）。
- **`c_<N>`（已压缩摘要锚点）**：先前压缩产出的不可变摘要跨度；组装出站消息时由共享格式化器投影为单条瞬态 `role: 'event'`（`event: 'compacted_context_anchor'`，`scope: 'replaced_history_only'`，线层原文透传）。在 `v2.0.0` 中，统一 `CompactionViewRecord` 为每条 `compact` 跨度持久化叶子单元映射 `unitRanges`（严格按 `startMsgIndex` 升序，仅含原始 `u_<N>`，多代压缩时另附可选 `summaryRanges`），投影期自动附加受比例上限保护的 `<unit_spine>` 轻量索引（`effectiveSpineBytes = min(spineMaxBytes, floor(max(0, replacedRawBytes - baseAnchorBytes) * 0.30))`，默认 `spineMaxBytes = 2_048`，可配 `0..8_192`，`0` 禁用；`< 160` 字节自动省略；头 40% / 尾 60% 采样，所有动态文本与属性严格全量 XML 转义），同时校验器复用同一格式化器计入净 Token 收益校验（`no-net-token-reduction`）。

### 3.2 `COMPACTION_PLAN_SCHEMA`（`strict: true`）、前缀拟合与解耦预算

压缩完全作为 `conversation.sideband` 执行（默认 `toolsMode: 'inherit'` 复用 Prefix KV Cache，也支持独立小模型与 `toolsMode: 'disabled'`）：
1. **OpenAI Structured Outputs `strict: true` Schema**：根对象与每条 `span` 均声明 `additionalProperties: false` 与全字段 `required: ['action', 'startUnitId', 'endUnitId', 'summary', 'preservedRefs']`（`summary: { type: ['string', 'null'] }`，`preservedRefs: { anyOf: [{ type: 'array', items: { type: 'string' } }, { type: 'null' }] }`）；校验器在 `keep` 与 `compact` 跨度上均接受 `preservedRefs: null` 与 `[]`，`compact` 严格要求非空白 `summary`。
2. **最长可容纳前缀预算拟合 `[u_1..u_k]`**：压缩发前按目标压缩模型的 `availableInputBudget` 估算输入载荷；若全量 `[u_1..u_N]` 超窗，自动定位能装入预算的最长连续完整闭合前缀 `[u_1..u_k]` 执行压缩；若连首单元 `u_1` 也超窗，**零盲发模型请求**直接以 `compaction_settled(status: 'failed', reason: 'compaction-input-too-large')` 结案。
3. **解耦压缩输出上限与推理强度**：已彻底移除历史 `4096` 硬锁与盲目继承主对话 `effort`——
   - 压缩默认**省略 `effort`**，默认输出上限为 **`min(32_768, entry.maxOutputTokens, max(1_024, floor(entry.contextTokens / 4)))`**；
   - `Profile.context.compaction` 与手动 `compact()` 均支持显式配置可选 `maxOutputTokens` 与 `effort`（运行期未显式指定且当前模型不支持时自动省略降级）。
4. **纯函数校验与无锁尾拼接**：`validateAndMaterializePlan` 校验连续完整覆盖且产生净 Token 收益后，经 `SidebandCommit.commitCompactionView()` CAS 提交至 `compaction-view:<cid>:<viewId>`；前台对话并发产生的新消息通过 **`CompactionView(<= coveredThroughSeq) + RawTail(> coveredThroughSeq)`** 无锁拼接，零阻塞、零丢失。

---

## 4. 双水位单飞协调、聚焦手动压缩与上游溢出重发

> **自动压缩显式开关**：四语言统一约定——**省略 `Profile.context.compaction` 时禁用全部自动压缩（`background` 与 `blocking` 均不触发）**；显式配置 `compaction` 时强制满足 `0 < backgroundTriggerRatio < blockingLimitRatio < 1`。

`CompactionCoordinator` 为每个对话维护单飞协调器，并成对发出 `compaction_started` / `compaction_settled` 观察事件（封闭终态 **`CompactionSettledStatus = 'committed' | 'noop' | 'cancelled' | 'failed'`**；统一 `reason` 词表含 `no-units`、`already-covered`、`no-compact-span`、`no-net-token-reduction`、`cas-stale`、`stop-length`、`compaction-input-too-large` 及可选 `stopReason`）：

| 触发类型 (`trigger`) | 触发条件 | 并发与容错行为 |
|---|---|---|
| **`background`（软水位）** | `compaction` 已启用且 `ratio >= backgroundTriggerRatio`（默认 `0.75`） | 分离式后台异步运行，**完全不中断前台对话**；异常内部吸收并发射 `status: 'failed'`，绝不导致前台轮次报错 |
| **`blocking`（硬水位 / 上游溢出）** | `compaction` 已启用且 `ratio >= blockingLimitRatio`（默认 `0.95`）或超出可用预算，或主采样遇上游 `context-overflow` | 进入 `BlockingCompact` 相位；先单飞汇合在途 `background` 压缩（支持 0ms 取消/打断信号抢占），再决定是否补压；主采样上游溢出恢复时校验 `maxTurnModelCalls`/`turnDurationMs` 后新建全新冻结 `request:<newRef>` 重发且不重扣 `maxTurnSteps` |
| **`manual`（手动聚焦）** | 宿主调用 `session.compact({ conversationId?, focus?, prompt?, model?, toolsMode?, maxOutputTokens?, effort?, signal? })` 或 `conv.compact(...)` | **参数严检严格先于抢占与 `compaction_started`**；任意差异覆盖项（非空 `focus`、`prompt`、`model`、`toolsMode`、`maxOutputTokens`、`effort`）抢占在途默认后台压缩（先发出 `status: 'cancelled'` 成对事件）再执行新压缩 |

```ts
// TypeScript：对指定对话触发带保留重点与独立预算/档位的手动聚焦压缩
const outcome = await conv.compact({
  focus: 'Keep all database schema diffs and failing test assertions verbatim.',
  model: 'anthropic/haiku',
  toolsMode: 'disabled',
  maxOutputTokens: 8192,
});
// outcome: { compacted, commitSeq?, viewId?, coveredThroughSeq?, beforeTokens?, afterTokens?, reason?, stopReason? }
```

---

## 5. 按需发现与大附件续读工具

内核自动提供四组低 token 占用的按需拉取工具：

| 内置工具 | 启用条件 | 用途与核心约束 |
|---|---|---|
| **`recall_context`** | 存在已压缩历史（`CompactionView`） | **100% 纯本地、零 LLM 调用、终态直出（绝不二次包装 `p1.` 附件）的三模式确定性历史回读原语**（`v2.0.0` 彻底移除 `question` 参数、`Profile.context.recall.synthesis` 与内部 LLM 合成，保留 `Profile.context.recall.{ maxPageBytes?, spineMaxBytes? }`）：<br>1. **Search 模式**（`{ query, cursor?, limit? }`）：纯 Unicode 码点零正则分词器（含标识符驼峰/下划线拆词与 CJK 2-gram/1-gram）+ 纯 64 位整数确定性 BM25F（`user(30) > sig(22) > assistant(18) > tool(10)`，消息/调用级自回声防卫跳过 `recall_context`/`read_artifact`）+ `rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>` 快照水位游标（并发后台压缩期间锁定语料视图，回退 `rewind` 越过水位报 `400 stale-cursor`）；<br>2. **Range 模式**（`{ startUnitId, endUnitId?, detail?, limit? }`）：按闭合单元坐标或 `c_<N>` 摘要 ID 精确回读（`keep`/活尾部返回轻量 `in_active_context` 桩），完整透传 `callId`/`callRef`/`isError`/`event`/`artifactRef`/`toolCalls[]`（含 `argumentsBytes`），并内置单超大单元四级熔断降级梯（`512 B -> 128 B -> 0 B 骨架 -> Rung 4 unitPartial: true, omittedMessageRange`）；<br>3. **MessageSlice 模式**（`{ messageIndex, callId?, offset?, limit? }`）：在统一原始 UTF-8 字节坐标系下对超长消息正文、带 `call.continuation` 的被截断工具输出或权威工具入参（`rawArguments` / `argumentsArtifactRef`）按字节切片续读。<br>三模式受批次感知动态页预算严格约束（`effectiveRecallBudget = clamp(windowShare, floorBytes, hardCeiling)`，其中 `hardCeiling = min(maxPageBytes, effectiveToolLimit, batchCapPerCall)`，序列化内层 JSON 严格 `<= effectiveRecallBudget`），并在 Layer 4a 稳定前缀中随能力条件同源挂载 `<recall_context>` 使用指引。 |
| **`read_artifact`** | 满足并集：`hasActiveDomainTools \|\| hasDeferredPool \|\| hasSearchTools \|\| canComm \|\| hasLoadSkill \|\| hasCompactedHistory \|\| hasTransferredArtifacts (inbox:* ∪ delegation:*) \|\| hasOwnPersistedArtifacts` | 四语言统一参数 `{ artifactRef, offset?, limit? }`（`limit` 默认并安全限幅至当前生效模型的动态 `effectiveLimit`［默认 `contextTokens` 的 `10%`，缺省兜底 `64 KiB`、硬上限 `256 KiB`、并行批次共享 `<= 384 KiB`］、`limit = 1..3` 在多字节字符起点强制推进至少 1 个完整 UTF-8 码点）；经 `encodeArtifactPage` 返回可解析 JSON `{ artifactRef, text, nextOffset, totalBytes, done }` 严格满足 `serializedInnerJsonBytes <= effectiveLimit` 并终态绕过通用截断管线；支持 `inbox:*` 与 `delegation:*` 多跳交接产物续读；自有裸 `<64-hex>` 缺失或篡改报 `503 artifact-unavailable`，未授权或不存在报 `404 artifact-not-found` |
| **`search_tools`** | 有效延迟工具池非空或 `discovery=always` | `tool-conversations@1.3.0` 中 `query` 可按精确 `group` 限定范围并先全量排序再分页，返回 `{ tools, admitted, totalMatched }`；仅区分大小写精确完整名、唯一 MCP 短名或整批有效的 `names` 才写入 `admitted`，下次请求按物理 `commitSeq` 顺序追加相应 Schema 与 Layer 4b `usagePrompt`。 |
| **`search_skills` / `load_skill`** | `Profile.knowledge.allowedSkills` 与本轮锁定的不可变内存 `HostSurfaceSnapshot.skills` 交集中存在未固定技能（`onDemandEntries` 非空） | **非静默两阶段渐进披露**（默认 `catalogBudgetTokens = 2048` / `null` 不限）：预算内内联 `<available_skills>` 并挂载 `load_skill({ id })`；超预算或 `disclosure: 'search_only'` 输出含命名空间计数的摘要并从首轮恒定挂载 `search_skills({ query, prefix?, limit? })` 与 `load_skill({ id })`；**保 KV Cache**：`load_skill({ id })` 校验 `id ∈ pinnedSurface.skills ∩ effectiveAllowedSkillIds` 且永不改写 Layer 3（内联阈值 `min(max(32 KiB, effectiveLimit), max(1_024, floor(384 KiB / batchSize)))`，超限自动转存 `p1.<sha256>` 供 `read_artifact` 续读） |
