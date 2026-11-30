# 架构演进 Layer 4：ContextManager 闭合单元寻址与 Schema 驱动选择性跨度压缩

## Why

在 [Layer 3](../2026-11-28-layer-3-sideband-and-collaboration/proposal.md) 交付了保持 Prefix KV Cache 100% 命中的 `conversation.sideband` 原语后，现有上下文压缩机制仍存在三处严重制约超长程 Agent 运行的瓶颈：

1. **一刀切整段前缀替换并永久死保全部 `user` 消息**：旧压缩器强制保留历史上所有 `role: 'user'` 原文并把其余前缀压成固定五段式文本，既无法在数百轮对话后真正释放过期用户指令占用的窗口，又无法保留中间某段仍需逐字参考的关键代码补丁或关键工具回执。
2. **仅支持阻塞压缩，缺乏非阻塞后台异步压缩**：每次等到预算打满才同步阻塞主推理流发起漫长的摘要生成，造成明显的前台卡顿。
3. **缺少防切碎工具对的逻辑寻址粒度**：若直接按裸消息序号裁剪，极易将 `assistant(tool_calls)` 与配对的 `role: 'tool'` 切开，破坏模型协议合法性。

遵循 **Gall 定律**，Layer 4 直接将上下文压缩构建为 `conversation.sideband` 的标准内置上层应用：引入不可分割的**闭合上下文单元（`ContextUnit`: `u_1..u_N`）**，通过可配置 `compaction.prompt` 与结构化 `CompactionPlanSchema`（精确输出哪些单元范围保留 `keep`、哪些单元范围折叠为摘要 `compact`），将结果回馈至 `ContextManager` 落盘，在下一次 `BoundaryCommit` 组装消息时无锁拼接，自然完成异步或阻塞窗口压缩。

## What Changes

- **引入不可分割的闭合上下文单元 `ContextUnit`（`u_1..u_N`）**：
  - `ContextManager` 将分支历史按协议闭合边界划分为连续编号的 `ContextUnit`（单条外部用户消息、一组完整的 `assistant(tool_calls) + 全部配对 role: 'tool'` 批次、一组 `synthetic: true` 协作工具对、或单条最终助手回复），从根源杜绝切碎工具调用配对。
- **将上下文压缩重构为基于 `conversation.sideband` 与 `CompactionPlanSchema` 的选择性跨度压缩**：
  - 压缩执行器直接调用 `conversation.sideband`：携带当前完整闭合上下文与 `lockedTools`（`tool_choice: 'none'`，100% 复用主循环 Prefix KV Cache），尾部注入可配置的压缩导向提示词（支持宿主自定义 `Profile.compaction.prompt` 覆盖内置默认策略），并强制约束 `outputSchema: CompactionPlanSchema`。
  - 模型返回结构化压缩计划 `spans`：由若干 `action: 'keep'`（原样保留指定 `[startUnitId, endUnitId]`）与 `action: 'compact'`（将指定 `[startUnitId, endUnitId]` 折叠为高密度 `summary`）组成的对 `[u_1..u_N]` 的无重叠、无遗漏精确有序划分。
  - 经完整性与净收益校验后，在 `onComplete` 中通过 `commit.commitCompactionView`（带 `snapshotSeq > coveredThroughSeq` CAS 保护）持久化分支感知的 `CompactionView`，**绝不篡改或删除底层 `SessionJournal` 中的原始消息记录**。
- **实现双水位异步后台压缩与阻塞兜底的单飞协同**：
  - **异步水位（`backgroundTriggerRatio`，默认 `0.75`）**：在 `BoundaryCommit` 检测到窗口占用跨过异步水位时，在后台非阻塞启动压缩 `sideband`，主循环无需等待继续采样与执行工具；压缩落盘后，下一次请求组装时自动拼接 `CompactionView(<= snapshotSeq) + RawTail(> snapshotSeq)`。
  - **阻塞水位（`blockingLimitRatio`，默认 `0.95`）**：当单轮突增超长载荷逼近物理窗口上限时，进入 `BlockingCompact` 相位：若已有在途异步压缩单飞实例（`inFlightCompaction`）则直接复用等待其落盘，避免重复发起双倍采样；否则同步等待单次压缩完成后再进入 `Sampling`。
- **对齐分支感知继承与精确单元坐标召回（`recall_context`）**：
  - 分支 `rewind` 时，若分叉点覆盖已生效 `CompactionView` 的 `coveredThroughSeq` 则零拷贝继承该视图，若落在压缩区间内部则自动回退至更早祖先视图或原始单元序列；内置 `recall_context` 支持按被折叠 `ContextUnit` 范围或关键词精读底层未删原文。

## Predecessor & Successor Changes

- **前置依赖**：[2026-11-28-layer-1-conversation-core](../2026-11-28-layer-1-conversation-core/proposal.md)、[2026-11-28-layer-2-scheduler-and-directives](../2026-11-28-layer-2-scheduler-and-directives/proposal.md)、[2026-11-28-layer-3-sideband-and-collaboration](../2026-11-28-layer-3-sideband-and-collaboration/proposal.md)。
- **后继演进**：与 [2026-11-28-layer-5-hitl-interaction-channel](../2026-11-28-layer-5-hitl-interaction-channel/proposal.md) 正交解耦。

## Impact

- **行为与兼容性**：取代固定保留全部 `user` 消息的旧五段式摘要模型，支持上百轮长程会话持续有界运行且后台压缩零前台卡顿。
- **架构设计权威参考**：[08. 上下文窗口预算与选择性跨度压缩](../../../docs/design/runtime/08-context-budget.md)、[15. 构建模型上下文](../../../docs/design/runtime/15-context.md)、[16. 时间线分支与回退机制](../../../docs/design/runtime/16-timeline-branches.md)。
