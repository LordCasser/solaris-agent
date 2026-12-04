# context-compaction Specification

共同 Schema：`context-compaction@0.3.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。

## Purpose

定义不可分割的闭合上下文单元 `ContextUnit` 寻址、基于 `sideband` 与 `CompactionPlanSchema` 的选择性跨度压缩校验器、双水位单飞协同（后台 0.75 + 阻塞 0.95）及无锁尾部拼接契约。

## Requirements

### Requirement: 不可分割的闭合上下文单元 ContextUnit 寻址
`ContextManager` SHALL 将 `Conversation` 分支上的已提交历史按协议完整性归并为连续、不可分割的闭合上下文单元序列（`ContextUnit`: `u_1..u_N`），严禁以可能拆分工具调用配对的裸消息下标作为压缩裁切边界：
- 单条外部宿主 `role: 'user'` 输入构成独立 `ContextUnit`；
- 包含 `tool_calls` 的 `assistant` 消息、其全部原序配对 `role: 'tool'` 回执（含 `synthetic: true` 合成交互对）及紧随该步的后台工具交付块 MUST 绑定为同一个不可拆分的 `ContextUnit`；
- 不含 `tool_calls` 的最终助手回复及先前已采纳的结构化压缩摘要锚点各自构成独立 `ContextUnit`。

#### Scenario: 多工具批次闭合单元不被压缩边界切碎
- **WHEN** 某轮对话产生包含 3 个 `tool_calls` 的 `assistant` 消息与 3 条配对 `role: 'tool'` 回执
- **THEN** `ContextManager` 将该组 4 条底层消息封装为单一闭合单元 `u_k`，任何压缩计划只能对 `u_k` 整体执行保留或整体折叠

### Requirement: 基于 sideband 与 CompactionPlanSchema 的选择性跨度压缩
上下文压缩 SHALL 作为 `conversation.sideband` 的内置上层机制执行，不再强制永久保留全部历史 `role: 'user'` 原文，也不局限于一刀切整段前缀替换：
1. 压缩请求 MUST 通过 `conversation.sideband` 在闭合边界 `snapshotSeq` 处发起，按配置的 `toolsMode`（默认 `'inherit'` 原样携带 `lockedTools` 与 `tool_choice: 'none'` 以命中远端 Prefix KV Cache；或 `'disabled'` 省略 `tools`/`tool_choice` 并折叠历史工具交互为纯文本）组装载荷，尾部注入可配置的压缩导向提示词（优先使用手动 `prompt` 或 `Profile.context.compaction.prompt`，未指定时回退内置默认策略），并强制约束 `outputSchema` 为 `CompactionPlanSchema`；
2. 三语言统一最小可压缩单元门槛为 **`units.length === 0`**（无闭合单元时返回 `noop` / `no-units`，允许单一大单元触发压缩）；`CompactionPlanSchema` 输出的 `spans` 数组 MUST 对快照范围内的全部闭合单元 `[u_1..u_N]` 形成无遗漏、无重叠、首尾相接的有序划分，其中每个跨度显式声明 `action: 'keep'`（逐字保留该单元区间）或 `action: 'compact'`（将该单元区间替换为高信息密度 `summary` 并保留原单元起止坐标 `[startUnitId, endUnitId]`）；
3. 校验通过后通过 `SidebandCommit.commitCompactionView` 原子落盘为模型上下文投影视图 `CompactionView`，底层 `SessionJournal` 中的全部原始消息记录 MUST 原封不动保留；
4. 压缩结果 MUST 通过成对 `compaction_started` / `compaction_settled` 报告封闭 `status`（`committed | noop | failed | cancelled`）、统一 `reason`（含压缩模型输出截断无法生成合法计划时的 `stop-length`、计划校验失败原因与无净缩减原因）及可选压缩模型终态停止原因 `stopReason`（严禁将计划校验失败或输出截断吞为 `noop`）。

#### Scenario: 选择性折叠早期过期问答并逐字保留中间关键架构决策单元
- **WHEN** 用例 A：对话包含闭合单元 `u_1..u_12`，压缩 `sideband` 返回 `[{ u_1..u_5: 'compact' }, { u_6..u_7: 'keep' }, { u_8..u_10: 'compact' }, { u_11..u_12: 'keep' }]`；用例 B：压缩模型因输出预算不足以 `stop: "length"` 返回半截无效 JSON
- **THEN** 用例 A 落盘后的 `CompactionView` 将 `u_1..u_5` 与 `u_8..u_10` 折叠为带坐标索引的摘要块，而 `u_6..u_7` 与 `u_11..u_12` 原样逐字保留在模型上下文中，底层持久日志仍可完整查询 `u_1..u_12` 原文；用例 B 发射 `compaction_settled({ status: 'failed', reason: 'stop-length', stopReason: 'length' })` 而不误报 `noop`

### Requirement: 双水位异步与阻塞单飞协同及无锁尾部拼接
`ContextManager` SHALL 同时支持非阻塞后台压缩水位（`backgroundTriggerRatio`，默认 `0.75`）与同步阻塞兜底水位（`blockingLimitRatio`，默认 `0.95`，三语言统一严格要求 `0 < backgroundTriggerRatio < blockingLimitRatio < 1`），通过单飞去重句柄 `inFlightCompaction` 协同，并在预算估算时纳入 O(1) 内存同路由向上动态校准：
1. **O(1) 同分支/同实际路由/同压缩视图向上动态输入 Token 校准**：每次估算当前对话上下文水位时，在零磁盘正文读取的前提下按分支区间可见性（覆盖无时间线节点会计提交，并严格隔离已 `rewind` 抛弃分支）查询当前分支内本对话最新一条已终结（携带已确认正整数 `usage.input`）的 `purpose: "turn"` 尝试，若同时满足 ① **`attemptCommitSeq > max(compactionView?.coveredThroughSeq ?? 0, compactionViewCommitSeq ?? 0)`**（同步与异步后台压缩提交或 `rewind` 后均立即自然重置）、② 匹配当前 `(model, modelBindingHash)`（换模型或同键换网关自然重置）、③ 其关联冻结请求持久保存的**原始未校准静态估值** `rawEst >= 4_096`（兼容回退旧 v6 冻结请求既有估算字段；无论暖开还是删除衍生索引冷开均产出完全等价校准结果）、④ `actualInput = usage.input > rawEst`，则以向上保守校准系数 `ratio = clamp(actualInput / rawEst, 1.0, 2.5)` 计算 `effectiveEstimatedInputTokens = ceil(rawEst * ratio)` 参与水位与窗口超限判定；否则回退 `ratio = 1.0`；持久化记录到新冻结请求的 `estimatedInputTokens` MUST 始终保持原始未校准静态值 `rawEst`，严禁写入已校准值引发指数级递归放大；
2. **异步后台压缩与无锁尾部拼接**：当 `BoundaryCommit` 估算上下文占用达到 `backgroundTriggerRatio` 且低于 `blockingLimitRatio` 时，运行时在后台启动单飞压缩 `sideband`，主推理流不等待而继续推进采样与工具执行；当该压缩在 `snapshotSeq = K` 处完成落盘时，后续 `BoundaryCommit` 组装模型请求 SHALL 自动执行无锁拼接：`CompactionView(<= K) + RawTail(> K)`，确保异步采样期间新增的尾部单元零丢失；
3. **阻塞水位单飞升级**：当单步新增大载荷导致上下文占用达到 `blockingLimitRatio` 进入 `BlockingCompact` 相位时，若当前已有活跃 `inFlightCompaction`，运行时 MUST 直接等待并复用该在途任务结果，SHALL NOT 并发发起重复压缩请求；仅当复用结果仍未将窗口降至安全阈值内（或当前无在途压缩）时，才针对最新闭合边界同步执行阻塞压缩。

#### Scenario: 后台压缩运行期间前台继续推进两步后无缝拼接尾部
- **WHEN** 在 `u_10` 边界跨过 `0.75` 水位触发后台压缩，期间主流程未停顿并继续生成了 `u_11` 与 `u_12`，随后后台压缩完成提交覆盖 `u_1..u_10` 的 `CompactionView`
- **THEN** 下一次模型采样组装出的消息序列精确由 `CompactionView(u_1..u_10)` 后接原始未压缩的 `u_11, u_12` 组成，前台零阻塞且尾部零丢失

#### Scenario: 高密度载荷下基于上次实际输入用量向上动态校准并提前触发压缩，换路由或压缩后自动重置
- **WHEN** 某对话静态估算 `rawEst = 50_000` 而上游实际回报 `usage.input = 80_000`（校准系数 `1.6`），随后下一轮静态估值仍低于未校准的 `0.75` 线但乘以 `1.6` 后越过 `backgroundTriggerRatio`；之后完成压缩提交或切换至新模型路由
- **THEN** 下一轮在零额外磁盘读取下按校准系数 `1.6` 准确提前触发压缩（且新冻结请求持久化的 `estimatedInputTokens` 仍为未校准 `rawEst` 不发生递归放大）；新压缩落盘或切路由后校准系数自动归 `1.0`

#### Scenario: 异步压缩在途时突遇超长输入撞上阻塞水位自动复用单飞实例
- **WHEN** 后台压缩任务已在运行尚未返回，新并入的工具回执使窗口占用跃升至 `0.96`
- **THEN** `BlockingCompact` 相位直接挂起等待该在途单飞压缩完成，整个过程仅产生 1 次压缩模型请求

### Requirement: 带保留重点提示（focus）的显式手动压缩与紧凑输出预算锚定
三语言 SDK 的显式手动压缩入口 `compact(options?)` SHALL 统一支持可选保留重点提示 `focus`、自定义 `prompt`、覆盖模型 `model`、`toolsMode`、覆盖输出上限 `maxOutputTokens` 与覆盖推理强度 `effort`，且所有 `purpose: "compaction"` 上下文压缩请求 MUST 遵守解耦的输出预算、推理档位与历史范围锚定边界：
- 当提供非空 `focus` 时，运行时 MUST 将其作为附加保留重点段落拼接在内置 `CompactionPlanSchema` 选择性压缩提示词之后（严禁覆盖连续无遗漏单元分区与 JSON Schema 约束），指导压缩模型优先保留或高密度摘录与 `focus` 相关的上下文单元；
- 若调用显式手动压缩时，运行时 MUST 先在中止在途后台压缩与发射 `compaction_started` **之前**严格校验全部显式传入参数（`model`/`effort`/`maxOutputTokens`/`toolsMode`/`prompt`/`focus`，非法直接以 `400` 拒绝且零副作用、零伪事件）；通过校验后，若目标对话恰有尚未完成的默认后台软水位单飞压缩在途，且本次手动调用传入了**任意与在途后台任务不同的显式覆盖参数**（`focus`、`prompt`、`model`、`toolsMode`、`maxOutputTokens`、`effort`），三语言运行时 SHALL 先中止该零副作用后台旁路采样并按本次手动选项重新发起压缩，确保宿主显式选项不被静默忽略；
- **`purpose: "compaction"` 推理强度解耦（绝不盲目继承主对话 `effort`）**：`manualOpts.effort` 显式提供时按所选压缩模型 `reasoningEfforts` 严格校验（不支持报 `400 effort-not-allowed`）；否则若 `profile.context?.compaction?.effort` 存在，在所选压缩模型支持时采用，若仅来自 Profile 配置（未指定 `compaction.model`）而当前活跃模型不支持则安全省略降级；均未指定时省略 `effort`（彻底避免独立压缩模型能力不兼容报错及主对话高 `effort` 在压缩时耗尽输出额度）；
- **`purpose: "compaction"` 输出预算解耦（移除 `4096` 硬锁）**：若显式传入 `manualOpts.maxOutputTokens`（须 `1 <= m <= entry.maxOutputTokens`，越界报 `400 invalid-sampling`）或配置 `profile.context?.compaction?.maxOutputTokens`（运行时安全钳位 `min(configured, entry.maxOutputTokens)`）则优先采用；均未配置时采用对长上下文推理模型与小窗口模型双友好的默认上限 **`min(32_768, entry.maxOutputTokens, max(1_024, floor(entry.contextTokens / 4)))`**（并钳位 `<= entry.maxOutputTokens`）；
- 物化注入上下文的 `compacted_context_anchor` 工具回执 MUST 明确声明摘要仅覆盖被替换的早期历史区间（`scope: "replaced_history_only"`），提示该锚点之后的保留单元与工具回执才是最新权威状态与待续工作。

#### Scenario: 手动压缩传入 focus 保留重点并抢占在途默认后台压缩
- **WHEN** 主对话使用 `effort: 'high'` 的 1M 上下文模型（`maxOutputTokens = 65_536`）且存在一个在途默认后台压缩任务，宿主先后观测默认压缩出站参数并调用 `conversation.compact({ focus: '保留死锁栈追踪与修复方案', maxOutputTokens: 16_384, effort: 'low' })`
- **THEN** 默认压缩未显式配置 `compaction.effort` 时省略 `effort` 并使用 `32_768` 默认输出预算（不再锁死 `4096` 亦不盲目继承主对话 `'high'`）；手动调用先安全中止在途默认后台请求，再按 `focus`、`maxOutputTokens: 16_384` 与 `effort: 'low'` 提交 `CompactionView`，且生成的 `compacted_context_anchor` 回执包含 `scope: "replaced_history_only"`
