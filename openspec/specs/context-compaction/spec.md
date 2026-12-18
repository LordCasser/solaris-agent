# context-compaction Specification

共同 Schema：`context-compaction@2.0.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.zh-CN.md#版本与兼容性)。

## Purpose

定义不可分割的闭合上下文单元 `ContextUnit` 寻址、基于 `sideband` 与 `CompactionPlanSchema` 的选择性跨度压缩校验器、双水位单飞协同（后台 0.75 + 阻塞 0.95）及无锁尾部拼接契约。

## Requirements

### Requirement: 不可分割的闭合上下文单元 ContextUnit 寻址
`ContextManager` SHALL 将 `Conversation` 分支上的已提交历史按协议完整性归并为连续、不可分割的闭合上下文单元序列（`ContextUnit`: `u_1..u_N`），严禁以可能拆分工具调用配对的裸消息下标作为压缩裁切边界：
- 单条外部宿主 `role: 'user'` 输入构成独立 `ContextUnit`；
- 每条持久化原生运行时事件 `role: 'event'`（如 `conversation_consulted`、`conversation_inbox_delivery`、`delegation_assigned`、`delegation_settled`、`route_handoff`、`tool_scheduling_results`、`strict_mode_nudge`、`task_board_settle_reminder`、`completion_settle_feedback`）各自构成独立原子 `ContextUnit`（`kind: 'event'`），绝不与相邻工具步混编；
- 包含 `tool_calls` 的 `assistant` 消息、其全部原序配对 `role: 'tool'` 回执 MUST 绑定为同一个不可拆分的 `ContextUnit`；
- 不含 `tool_calls` 的最终助手回复及先前已采纳的结构化压缩摘要锚点各自构成独立 `ContextUnit`。

#### Scenario: 多工具批次闭合单元不被压缩边界切碎
- **WHEN** 某轮对话产生包含 3 个 `tool_calls` 的 `assistant` 消息与 3 条配对 `role: 'tool'` 回执，紧随一条原生 `role: 'event'`（`delegation_settled`）消息
- **THEN** `ContextManager` 将该组 4 条工具消息封装为单一闭合单元 `u_k`，将 `delegation_settled` 封装为独立原子单元 `u_{k+1}`，任何压缩计划只能对各自单元整体执行保留或整体折叠

### Requirement: 基于 sideband 与 CompactionPlanSchema 的选择性跨度压缩
上下文压缩 SHALL 作为 `conversation.sideband` 的内置上层机制执行，不再强制永久保留全部历史 `role: 'user'` 原文，也不局限于一刀切整段前缀替换：
1. **按压缩模型预算拟合最大可容纳完整闭合前缀 `[u_1..u_k]`**：压缩请求 MUST 通过 `conversation.sideband` 在闭合边界 `snapshotSeq` 处发起，按配置的 `toolsMode`（默认 `'inherit'` 原样携带 `lockedTools` 与 `tool_choice: 'none'` 以命中远端 Prefix KV Cache；或 `'disabled'` 省略 `tools`/`tool_choice` 并折叠历史工具交互为纯文本）组装载荷；派发前 MUST 依据目标压缩模型的 `availableInputBudget` 估算压缩载荷：若全量闭合单元 `[u_1..u_N]` 超出压缩模型可用输入预算，MUST 自动选出能装入 `availableInputBudget` 的**最长连续闭合前缀 `[u_1..u_k]`（`1 <= k < N`）**执行选择性压缩并提交 `coveredThroughSeq = u_k.endSeq`（剩余尾部 `[u_{k+1}..u_N]` 经无锁尾部拼接自然保留）；若连首条不可分单元 `[u_1]` 亦无法装入压缩模型可用输入预算，MUST 零模型请求直接失败并发射 `compaction_settled({ status: 'failed', reason: 'compaction-input-too-large' })`；
2. **严格满足 OpenAI Structured Outputs（`strict: true`）子集的 `CompactionPlanSchema`**：四语言内置 `COMPACTION_PLAN_SCHEMA` MUST 在根对象与每个 `span` 对象均声明 `additionalProperties: false` 且将全部已声明属性列入 `required`（根 `required: ["spans"]`；`span` `required: ["action", "startUnitId", "endUnitId", "summary", "preservedRefs"]`，其中 `summary` 为 `{ "type": ["string", "null"] }`、`preservedRefs` 为 `{ "anyOf": [{ "type": "array", "items": { "type": "string" } }, { "type": "null" }] }`）；内置 Schema 校验器同步支持 `anyOf`、联合 `type` 数组与 `additionalProperties: false`；`keep` 与 `compact` 两种跨度均 MUST 接受 `preservedRefs: null` 与 `preservedRefs: []`（归一化为无保留引用），`keep` 跨度接受 `summary: null`/`""`，`compact` 跨度仍严格要求非空非空白 `summary` 字符串；提示词 MUST 明确禁止压缩模型将 `<unit_spine>` 行或 `<compacted_context>` XML 标签抄入 `summary`；
3. **四语言统一的 Schema v8 `CompactionViewRecord` 与校验物化**：四语言统一最小可压缩单元门槛为 **`units.length === 0`**（无闭合单元时返回 `noop` / `no-units`，允许单一大单元触发压缩）；`CompactionPlanSchema` 输出的 `spans` 数组 MUST 对本次压缩前缀 `[u_1..u_k]` 形成无遗漏、无重叠、首尾相接的有序划分；校验器 MUST 使用与正常投影同源的带比例封顶 `<unit_spine>` 锚点构造器核算净 Token 缩减（`afterTokens < beforeTokens`），校验通过后通过 `SidebandCommit.commitCompactionView` 原子落盘为四语言字节兼容的统一 Schema v8 `CompactionViewRecord`：每条 `entries[]` 统一使用 `kind: "keep" | "compact"`、`startUnitId` 与 `endUnitId`（严格取所覆盖叶级单元首尾 `unitRanges[0].unitId` / `unitRanges[last].unitId`，多代合并时亦为 `u_<N>` 叶界）、`startMsgIndex`、`endMsgIndex`、按 `startMsgIndex` 严格升序且不重叠的叶级原子单元数组 `unitRanges: Array<{ unitId, startMsgIndex, endMsgIndex }>`，`compact` 条目额外携带 `summaryId`、`summary`、可选 `preservedRefs` 与多代压缩吸收祖先摘要 ID 的可选 `summaryRanges: Array<{ unitId, startMsgIndex, endMsgIndex }>`；底层 `SessionJournal` 中的全部原始消息记录 MUST 原封不动保留；
4. 压缩结果 MUST 通过成对 `compaction_started` / `compaction_settled` 报告封闭 `status`（`committed | noop | failed | cancelled`）、统一 `reason`（含 `stop-length`、`compaction-input-too-large`、计划校验失败原因与无净缩减原因）及可选压缩模型终态停止原因 `stopReason`（严禁将计划校验失败、输入装不下或输出截断吞为 `noop`）。

#### Scenario: 选择性折叠早期过期问答并逐字保留中间关键架构决策单元
- **WHEN** 用例 A：对话包含闭合单元 `u_1..u_12`，压缩 `sideband` 返回符合 OpenAI `strict: true` 形态（含 `summary: null`/`preservedRefs: null`）的 `[{ u_1..u_5: 'compact' }, { u_6..u_7: 'keep' }, { u_8..u_10: 'compact' }, { u_11..u_12: 'keep' }]`；用例 B：压缩模型因输出预算不足以 `stop: "length"` 返回半截无效 JSON；用例 C：配置较小窗口 `compaction.model` 且总闭合历史 `[u_1, u_2]` 合起来超压缩器窗口但 `u_1` 单独放得下（另测单个 `u_1` 自身即超窗）
- **THEN** 用例 A 出站 `Chat`/`Responses` 载荷通过 OpenAI `strict: true` 严格校验并落盘 `CompactionView`；用例 B 发射 `compaction_settled({ status: 'failed', reason: 'stop-length', stopReason: 'length' })`；用例 C 前者自动仅对可容纳前缀 `[u_1]` 压缩成功并保留 `u_2` 于尾部，后者零盲发直接发射 `compaction_settled({ status: 'failed', reason: 'compaction-input-too-large' })`

### Requirement: 双水位异步与阻塞单飞协同及无锁尾部拼接
`ContextManager` SHALL 仅在目标 **`Profile.context.compaction` 已显式配置**时启用自动水位压缩（覆盖软水位后台压缩、硬水位阻塞压缩与上游 `context-overflow` 自动阻塞压缩恢复；当 `Profile.context.compaction` 省略时，三语言统一禁止任何发前或发后自动压缩调用，仅允许宿主显式调用 `conversation.compact()`），支持非阻塞后台压缩水位（`backgroundTriggerRatio`，默认 `0.75`）与同步阻塞兜底水位（`blockingLimitRatio`，默认 `0.95`，三语言统一严格要求 `0 < backgroundTriggerRatio < blockingLimitRatio < 1`），通过单飞去重句柄 `inFlightCompaction` 协同，并在预算估算时纳入**严格 O(1)** 内存同路由向上动态校准：
1. **严格 O(1) 增量维护与查询的同分支/同实际路由/同压缩视图且逐字段确认向上动态输入 Token 校准**：三语言衍生元数据索引 MUST 按 `(branchId, conversationId)` 维护每对话最新一条符合条件的分支可见校准样本槽位——每次日志追加增量更新为严格 O(1)、每次校准查询为严格 O(1) 且零磁盘正文读取（不随历史总尝试数或时间线节点数线性增长），`rewind` 与索引冷加载/重建时一次性恢复目标分支槽位（冷暖开逐字节等价）。候选 `purpose: "turn"` 尝试入围校准槽位 MUST 同时满足全部 5 项条件，并严格按 **`(requestCommitSeq, attemptNumber)` 单调推进**（未确认 `input` 的尝试或 `requestCommitSeq <= compactionBarrierSeq` 的晚到旧视图尝试一律跳过，**绝不覆盖已存入槽位的更新合法样本**；同视图同路由下 `actualInput <= rawEst` 的更新已确认样本则正常推进槽位，使系数自然回落 `1.0`）：
   - ① **逐字段最终确认**：**`"input" ∈ attempt.finalFields`** 且 `usage.input` 为正安全整数（仅确认 `output` 时的临时未确认 `input` 绝不入围，无论该尝试成功或失败；若已确认 `input` 后输出断流失败则仍保留为合法样本）；
   - ② **冻结请求归属当前压缩视图（防在途晚到污染）**：关联冻结请求的提交序号 **`requestCommitSeq > max(compactionView?.coveredThroughSeq ?? 0, compactionViewCommitSeq ?? 0)`**（以请求冻结序号而非晚到的 `attemptCommitSeq` 判定，确保在压缩提交前已冻结的旧大请求晚到返回时绝不污染新压缩视图的校准系数，亦不覆盖新视图已产出的合法样本）；
   - ③ 匹配当前 `(model, modelBindingHash)`（换模型或同键换网关自然重置）；
   - ④ 其关联冻结请求持久保存的原始未校准静态估值 `rawEst >= 4_096`（暖开与删除衍生索引冷开产出逐字节等价结果）；
   - ⑤ `actualInput = usage.input > rawEst`，以向上保守校准系数 `ratio = clamp(actualInput / rawEst, 1.0, 2.5)` 计算 `effectiveEstimatedInputTokens = ceil(rawEst * ratio)` 参与水位与窗口超限判定；否则回退 `ratio = 1.0`；持久化记录到新冻结请求的 `estimatedInputTokens` MUST 始终保持原始未校准静态值 `rawEst`；
2. **异步后台压缩与无锁尾部拼接**：当 `Profile.context.compaction` 已启用且 `BoundaryCommit` 估算上下文占用达到 `backgroundTriggerRatio` 且低于 `blockingLimitRatio` 时，运行时在后台启动单飞压缩 `sideband`，主推理流不等待而继续推进采样与工具执行；当该压缩在 `snapshotSeq = K` 处完成落盘时，后续 `BoundaryCommit` 组装模型请求 SHALL 自动执行无锁拼接：`CompactionView(<= K) + RawTail(> K)`，确保异步采样期间新增的尾部单元零丢失；
3. **阻塞水位单飞升级**：当 `Profile.context.compaction` 已启用且单步新增大载荷导致上下文占用达到 `blockingLimitRatio` 进入 `BlockingCompact` 相位时，若当前已有活跃 `inFlightCompaction`，运行时 MUST 直接等待并复用该在途任务结果，SHALL NOT 并发发起重复压缩请求；仅当复用结果仍未将窗口降至安全阈值内（或当前无在途压缩）时，才针对最新闭合边界同步执行阻塞压缩。

#### Scenario: 后台压缩运行期间前台继续推进两步后无缝拼接尾部
- **WHEN** 在 `u_10` 边界跨过 `0.75` 水位触发后台压缩，期间主流程未停顿并继续生成了 `u_11` 与 `u_12`，随后后台压缩完成提交覆盖 `u_1..u_10` 的 `CompactionView`
- **THEN** 下一次模型采样组装出的消息序列精确由 `CompactionView(u_1..u_10)` 后接原始未压缩的 `u_11, u_12` 组成，前台零阻塞且尾部零丢失

#### Scenario: 高密度载荷下基于上次实际输入用量向上动态校准并提前触发压缩，换路由或压缩后自动重置
- **WHEN** 用例 A：某对话静态估算 `rawEst = 50_000` 而上游最终确认（`finalFields` 含 `'input'`）`usage.input = 80_000`（校准系数 `1.6`），随后下一轮触发压缩；用例 B：另一轮仅报告临时未确认 `input = 14_000`（`finalFields: ['output']`）；用例 C：挂起旧视图在途请求期间调用 `compact()` 提交新视图，随后旧请求返回最终确认 `input = 24_000`；用例 D：完全省略 `Profile.context.compaction` 的对话越过 `0.75` 与 `0.95` 水位
- **THEN** 用例 A 在严格 O(1) 零盘读下按 `1.6` 准确提前触发压缩且新请求持久化未校准 `rawEst`；用例 B 跳过未确认临时 `input` 保持系数 `1.0`；用例 C 因旧请求 `requestCommitSeq <= compactionViewCommitSeq` 绝不污染新视图（保持系数 `1.0`）；用例 D 三语言统一零自动压缩模型调用

#### Scenario: 异步压缩在途时突遇超长输入撞上阻塞水位自动复用单飞实例
- **WHEN** 后台压缩任务已在运行尚未返回，新并入的工具回执使窗口占用跃升至 `0.96`
- **THEN** `BlockingCompact` 相位直接挂起等待该在途单飞压缩完成，整个过程仅产生 1 次压缩模型请求

### Requirement: 带保留重点提示（focus）的显式手动压缩与紧凑输出预算锚定
三语言 SDK 的显式手动压缩入口 `compact(options?)` SHALL 统一支持可选保留重点提示 `focus`、自定义 `prompt`、覆盖模型 `model`、`toolsMode`、覆盖输出上限 `maxOutputTokens` 与覆盖推理强度 `effort`，且所有 `purpose: "compaction"` 上下文压缩请求 MUST 遵守解耦的输出预算、推理档位与历史范围锚定边界：
- 当提供非空 `focus` 时，运行时 MUST 将其作为附加保留重点段落拼接在内置 `CompactionPlanSchema` 选择性压缩提示词之后（严禁覆盖连续无遗漏单元分区与 JSON Schema 约束），指导压缩模型优先保留或高密度摘录与 `focus` 相关的上下文单元；
- 若调用显式手动压缩时，运行时 MUST 先在中止在途后台压缩与发射 `compaction_started` **之前**严格校验全部显式传入参数（`model`/`effort`/`maxOutputTokens`/`toolsMode`/`prompt`/`focus`，非法直接以 `400` 拒绝且零副作用、零伪事件）；通过校验后，若目标对话恰有尚未完成的默认后台软水位单飞压缩在途，且本次手动调用传入了**任意与在途后台任务不同的显式覆盖参数**（`focus`、`prompt`、`model`、`toolsMode`、`maxOutputTokens`、`effort`），三语言运行时 SHALL 先中止该零副作用后台旁路采样并按本次手动选项重新发起压缩，确保宿主显式选项不被静默忽略；
- **`purpose: "compaction"` 推理强度解耦（绝不盲目继承主对话 `effort`）**：`manualOpts.effort` 显式提供时按所选压缩模型 `reasoningEfforts` 严格校验（不支持报 `400 effort-not-allowed`）；否则若 `profile.context?.compaction?.effort` 存在，在所选压缩模型支持时采用，若仅来自 Profile 配置（未指定 `compaction.model`）而当前活跃模型不支持则安全省略降级；均未指定时省略 `effort`；
- **`purpose: "compaction"` 输出预算解耦（移除 `4096` 硬锁）**：若显式传入 `manualOpts.maxOutputTokens`（须 `1 <= m <= entry.maxOutputTokens`，越界报 `400 invalid-sampling`）或配置 `profile.context?.compaction?.maxOutputTokens`（运行时安全钳位 `min(configured, entry.maxOutputTokens)`）则优先采用；均未配置时采用对长上下文推理模型与小窗口模型双友好的默认上限 **`min(32_768, entry.maxOutputTokens, max(1_024, floor(entry.contextTokens / 4)))`**（并钳位 `<= entry.maxOutputTokens`）；
- **统一全 XML 转义 `<compacted_context>` 锚点与投影期确定性 `<unit_spine>`**：每个 `compact` 条目投影为单条瞬态 `role: "event"`（`event: "compacted_context_anchor"`），四语言统一输出严格 XML 转义后的 `<compacted_context unit="..." units="..." messages="..." scope="replaced_history_only">` 块（含 `<summary>`、可选 `<preserved_refs>`、投影期零 LLM 实时计算的 `<unit_spine>` 及统一 `recall_context` 引导行），并在 `meta` 中保留结构化审计字段；`<unit_spine>` 预算严格受 **`effectiveSpineBytes = min(spineMaxBytes, floor(max(0, replacedRawBytes - baseAnchorBytes) * 0.30))`** 双重封顶（`spineMaxBytes === 0` 或 `< 160 B` 时省略 `<unit_spine>`），超限时按头 40% / 尾 60% 在行边界采样并插入省略提示行，既 100% 保护 Prefix KV Cache 与 `no-net-token-reduction`，又防止历史脏文本中的闭合标签逃逸注入。

#### Scenario: 手动压缩传入 focus 保留重点并投影全转义 `<compacted_context>` 与按比例封顶 `<unit_spine>`
- **WHEN** 主对话使用 `effort: 'high'` 的长上下文模型且存在在途默认后台压缩任务，历史中包含含 `</compacted_context>` 文本的用户消息与并行工具步（含失败调用），宿主调用 `conversation.compact({ focus: '保留死锁栈追踪与修复方案', maxOutputTokens: 16_384, effort: 'low' })`；另测小跨度压缩使 `floor((replacedRawBytes - baseAnchorBytes) * 0.30) < 2048`
- **THEN** 手动调用先中止在途默认后台压缩并提交统一 Schema v8 `CompactionViewRecord`；四语言投影出逐字节一致的 `<compacted_context>` XML 锚点（动态内容全量 XML 转义无标签逃逸、`<unit_spine>` 清晰列出各 `u_<N>` 角色/工具签名与 `(err)` 标记且跨轮 Prefix KV Cache 恒定）；小跨度压缩因 `<unit_spine>` 严格不超净节省字节的 30% 而不会误触发 `no-net-token-reduction`
