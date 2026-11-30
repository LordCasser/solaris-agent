# context-compaction Specification

共同 Schema：`context-compaction@0.2.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。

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
1. 压缩请求 MUST 通过 `conversation.sideband` 在闭合边界 `snapshotSeq` 处发起，原样携带 `lockedTools` 与 `tool_choice: 'none'`（保持远端 Prefix KV Cache 100% 命中），尾部注入可配置的压缩导向提示词（优先使用 `Profile.compaction.prompt`，未指定时回退内置默认策略），并强制约束 `outputSchema` 为 `CompactionPlanSchema`；
2. `CompactionPlanSchema` 输出的 `spans` 数组 MUST 对快照范围内的全部闭合单元 `[u_1..u_N]` 形成无遗漏、无重叠、首尾相接的有序划分，其中每个跨度显式声明 `action: 'keep'`（逐字保留该单元区间）或 `action: 'compact'`（将该单元区间替换为高信息密度 `summary` 并保留原单元起止坐标 `[startUnitId, endUnitId]`）；
3. 校验通过后通过 `SidebandCommit.commitCompactionView` 原子落盘为模型上下文投影视图 `CompactionView`，底层 `SessionJournal` 中的全部原始消息记录 MUST 原封不动保留。

#### Scenario: 选择性折叠早期过期问答并逐字保留中间关键架构决策单元
- **WHEN** 对话包含闭合单元 `u_1..u_12`，压缩 `sideband` 返回 `[{ u_1..u_5: 'compact' }, { u_6..u_7: 'keep' }, { u_8..u_10: 'compact' }, { u_11..u_12: 'keep' }]`
- **THEN** 落盘后的 `CompactionView` 将 `u_1..u_5` 与 `u_8..u_10` 折叠为带坐标索引的摘要块，而 `u_6..u_7` 与 `u_11..u_12` 原样逐字保留在模型上下文中，底层持久日志仍可完整查询 `u_1..u_12` 原文

### Requirement: 双水位异步与阻塞单飞协同及无锁尾部拼接
`ContextManager` SHALL 同时支持非阻塞后台压缩水位（`backgroundTriggerRatio`，默认 `0.75`）与同步阻塞兜底水位（`blockingLimitRatio`，默认 `0.95`），并通过单飞去重句柄 `inFlightCompaction` 协同：
1. **异步后台压缩与无锁尾部拼接**：当 `BoundaryCommit` 估算上下文占用达到 `backgroundTriggerRatio` 且低于 `blockingLimitRatio` 时，运行时在后台启动单飞压缩 `sideband`，主推理流不等待而继续推进采样与工具执行；当该压缩在 `snapshotSeq = K` 处完成落盘时，后续 `BoundaryCommit` 组装模型请求 SHALL 自动执行无锁拼接：`CompactionView(<= K) + RawTail(> K)`，确保异步采样期间新增的尾部单元零丢失；
2. **阻塞水位单飞升级**：当单步新增大载荷导致上下文占用达到 `blockingLimitRatio` 进入 `BlockingCompact` 相位时，若当前已有活跃 `inFlightCompaction`，运行时 MUST 直接等待并复用该在途任务结果，SHALL NOT 并发发起重复压缩请求；仅当复用结果仍未将窗口降至安全阈值内（或当前无在途压缩）时，才针对最新闭合边界同步执行阻塞压缩。

#### Scenario: 后台压缩运行期间前台继续推进两步后无缝拼接尾部
- **WHEN** 在 `u_10` 边界跨过 `0.75` 水位触发后台压缩，期间主流程未停顿并继续生成了 `u_11` 与 `u_12`，随后后台压缩完成提交覆盖 `u_1..u_10` 的 `CompactionView`
- **THEN** 下一次模型采样组装出的消息序列精确由 `CompactionView(u_1..u_10)` 后接原始未压缩的 `u_11, u_12` 组成，前台零阻塞且尾部零丢失

#### Scenario: 异步压缩在途时突遇超长输入撞上阻塞水位自动复用单飞实例
- **WHEN** 后台压缩任务已在运行尚未返回，新并入的工具回执使窗口占用跃升至 `0.96`
- **THEN** `BlockingCompact` 相位直接挂起等待该在途单飞压缩完成，整个过程仅产生 1 次压缩模型请求

### Requirement: 带保留重点提示（focus）的显式手动压缩与紧凑输出预算锚定
三语言 SDK 的显式手动压缩入口 `compact(options?)` SHALL 统一支持可选保留重点提示 `focus` 与可选覆盖模型 `model`，且所有上下文压缩请求 MUST 遵守有界输出预算与历史范围锚定边界：
- 当提供非空 `focus` 时，运行时 MUST 将其作为附加保留重点段落拼接在内置 `CompactionPlanSchema` 选择性压缩提示词之后（严禁覆盖连续无遗漏单元分区与 JSON Schema 约束），指导压缩模型优先保留或高密度摘录与 `focus` 相关的上下文单元；
- 若调用带非空 `focus` 的显式手动压缩时，目标对话恰有尚未完成的无 `focus` 后台软水位单飞压缩在途，运行时 SHALL 先中止该零副作用后台旁路采样并按本次 `focus` 重新发起压缩，确保宿主显式指定的保留重点不被静默忽略；
- `purpose: "compaction"` 的旁路摘要请求在未显式覆盖输出上限时 SHALL 默认夹取紧凑输出预算（`min(4096, model.maxOutputTokens)`），避免继承对话大输出预留值导致高水位压缩自身超窗；
- 物化注入上下文的 `compacted_context_anchor` 工具回执 MUST 明确声明摘要仅覆盖被替换的早期历史区间（`scope: "replaced_history_only"`），提示该锚点之后的保留单元与工具回执才是最新权威状态与待续工作。

#### Scenario: 手动压缩传入 focus 保留重点并抢占在途默认后台压缩
- **WHEN** 对话存在一个在途默认后台软水位压缩任务，宿主调用 `conversation.compact({ focus: '保留死锁栈追踪与修复方案' })`
- **THEN** 在途默认后台旁路请求被安全中止，新的压缩 `sideband` 请求以紧凑输出预算携带该 `focus` 提示提交 `CompactionView`，且生成的 `compacted_context_anchor` 回执包含 `scope: "replaced_history_only"`
