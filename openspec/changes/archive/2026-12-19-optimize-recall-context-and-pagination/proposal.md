## Why

在长程多轮会话中，Solaris Agent `v1.x` 的上下文压缩锚点（`compacted_context_anchor`）与内置召回工具（`recall_context`）同时暴露出四类结构性缺陷与跨语言分裂：

1. **盲区锚点与四语言工具契约分裂**：
   - Rust / Python / Go 仅暴露 `required: ["startUnitId", "endUnitId"]` + 可选 `question`，无关键词检索入口、无消息级切片分页；`compacted_context_anchor` 仅列出裸 `coveredUnits` ID 数组或省略目录，模型缺乏按单元导航线索，只能盲猜或整块拉取 `c_1`。
   - TypeScript 虽有 `{ query, cursor? }`、`{ startUnitId, endUnitId, unitIds }`、`{ ref, offset?, limit? }`，却丢失 `toolCalls`/`callId`/`callRef`/`isError`，以 `4096 B` 硬切 Range 丢消息无游标，且与 Rust / Python / Go 契约完全不一致。
2. **召回体积爆炸、不可读二次截断与盲区**：
   - Rust / Python / Go 复用通用工具输出上限（最高 `256 KiB`），单次 `recall_context("c_1", "c_1")` 易引发「压缩 → 巨型召回 → 再压缩」抖动；超限时把整块序列化 JSON 切成裸字符串写入 `p1.<sha256>`，迫使模型通过 `read_artifact` 翻原始转义 JSON。
   - 缺失 `callId`/`callRef`/`isError` 破坏并行工具配对与失败态可见性；缺乏默认 Observation Masking 与消息级无损字节切片，导致未落盘长消息与大工具参数存在永久可读盲区。
3. **工具内套娃 LLM 合成的架构复杂度与失真**：
   - 在本地只读检索工具内发起 `purpose: "recall"` 网络 LLM 采样，不仅引入头部 64K 截断丢尾、携带主会话前缀误触发 `abort_if_over_budget`、阻塞串行内置车道与二次摘要失真，还在四语言耦合了 `ModelErrorPurpose.Recall`、重试策略、凭据解析、用量漏报与孤儿 `attempt` 恢复等大量非必要状态机。
4. **四语言 `CompactionViewRecord` 与 `Profile.context.recall` 历史分裂**：
   - TypeScript / Go 持久化 `action`/`summaryUnitId`/`fromUnitId`/`toUnitId` + 数组 `unitRanges`，Rust / Python 持久化 `kind`/`summaryId`/`startUnitId`/`endUnitId`/`coveredUnitIds` + 对象映射 `unitRanges`，四语言磁盘卷互不兼容；Rust / Go 配置使用拍平 `recall_synthesis` / `RecallSynthesis`，与 TS / Python 的嵌套 `context.recall` 不一致。

## What Changes

本变更以 **`v2.0.0`** 干净主版本基线（`SESSION_SCHEMA_VERSION = 8`、`implementationHash` v8、Go `/v2` 语义导入版本路径 `github.com/LordCasser/solaris-agent/go/v2` 与 `.../go/mcp/v2`）在 TypeScript、Python、Rust、Go 四语言同步落地干净的确定性召回与压缩锚点架构：

- **BREAKING · 移除 `recall_context` 内部 LLM 合成与 `recall` 采样用途**：
  - 彻底移除 `recall_context` 的 `question` 参数、`Profile.context.recall.synthesis`（及 Rust `recall_synthesis`、Go `RecallSynthesis`）、`call.recallRequestRef` 以及 `ModelErrorPurpose` / `RequestPurpose` 中的 `"recall"`（四语言封闭采样用途收敛为 4 项：`turn | sideband | probe | compaction`）。
  - `recall_context` 成为 **100% 纯本地、确定性、零 LLM 调用、零网络**的终态有界原语；需要独立模型研判大段历史时统一使用正交的 `conversation_ask` / `conversation_spawn` / `sideband`。
- **BREAKING · `SESSION_SCHEMA_VERSION = 8` 统一四语言 `CompactionViewRecord` 与 `implementationHash` v8**：
  - 四语言 `CompactionViewEntry` 统一为唯一规范 JSON 结构：`kind: "keep" | "compact"`、`summaryId?`、`startUnitId`、`endUnitId`、`startMsgIndex`、`endMsgIndex`、`summary?`、`preservedRefs?`、按 `startMsgIndex` 严格升序的叶原子单元数组 `unitRanges: Array<{ unitId, startMsgIndex, endMsgIndex }>`，以及多代压缩吸收祖先摘要 ID 的可选 `summaryRanges`（`< 8` 存量卷统一报 `409 session-schema-unsupported`；四语言衍生侧车索引同步递进 `INDEX_VERSION`）。
  - `implementationHash` 描述符升至 `version: 8` 并将 `delegation` 内部键由遗留 `"maxActiveChildren"` 规范为 `"maxOpenChildren"`。
- **ADDED & CHANGED · 投影期确定性 `<unit_spine>` 与全 XML 转义 `<compacted_context>` 锚点（`context-compaction@2.0.0`）**：
  - 四语言统一将瞬态 `compacted_context_anchor` 投影为紧凑 XML 块 `<compacted_context>`，对 `<summary>`、`<preserved_refs>`、`<unit_spine>` 与全部属性强制 XML 转义。
  - 在投影期从 `SessionJournal` 与 `entry.unitRanges` 零成本实时生成 `<unit_spine>`（0 LLM 调用、头 40% / 尾 60% 行边界采样、Prefix KV Cache 100% 恒定），预算受 `min(spineMaxBytes, floor(max(0, replacedRawBytes - baseAnchorBytes) * 0.30))` 净节省比例双重封顶，数学保证永不击穿 `no-net-token-reduction`。
- **ADDED & CHANGED · 三模态纯本地确定性 `recall_context` 与 Layer 4a 指引（`tool-conversations@2.0.0`）**：
  - 平铺全 Provider 兼容 `additionalProperties: false` Schema，严格互斥三模态（附结构化 `400 invalid-arguments` 自纠错 `details`），彻底移除 TS 旧 `ref`/`unitIds` 与 Rust/Py/Go 旧 `build_recall_overflow_envelope`：
    1. **Search** (`{ query, cursor?, limit? }`)：零正则纯码点表分词（ASCII 小写 + 标识符/camelCase 拆词 + CJK `2-gram + unigram`）、64 位纯整数定点 4 域 BM25F + 时效加权、消息/调用级反回声、`watermarkMsgIndex` 抗后台压缩快照游标、返回 `unitId` + `±1` 邻接提示 + 对齐底层原文坐标系的 `matchedMessages[{ messageIndex, hitOffset }]`。
    2. **Range** (`{ startUnitId, endUnitId?, detail?, limit? }`)：`callId`/`callRef`/`isError`/`toolCalls` 全保真、默认 `detail: "compact"` 头尾折叠与 `resumeOffset`、交错 `keep`/`RawTail` 活单元轻量 `status: "in_active_context"` 占位零重复、4 级阶梯（含超宽单步 Rung 4 窗口保底阀）保证每次调用严格前进 `>= 1` 单元。
    3. **MessageSlice** (`{ messageIndex, callId?, offset?, limit? }`)：与 Search/Range 共享单一未转义原始 UTF-8 字节坐标系，透明切片未落盘原文、`call.continuation` 底层完整产物（跳过双层转义截断信封）或 `callId` 权威 `call.rawArguments`（自动跟进 `argumentsArtifactRef`、兼容 `argumentsOversized`），复用二分 UTF-8 安全页编码器，零派生临时文件。
  - **批次感知终态页预算**：`hardCeiling = min(maxPageBytes, effectiveToolLimit, batchCapPerCall)`，按本批 `recallBatchCount` 均分剩余窗口的 25% 并以 `min(2_048, hardCeiling)` 保底，硬保证完整 JSON 回执 `serializedInnerJsonBytes <= effectiveRecallBudget`。
  - **同源 Layer 4a `<recall_context>` 指引**：随 `recall_context` 工具在首个 `compact` 跨度生效后同步挂载。
- **CHANGED · 极简统一 `Profile.context.recall` 配置面（`session-configuration@2.0.0`）**：
  - 四语言统一嵌套配置 `RecallOptions` / `RecallConfig`，仅保留 `maxPageBytes`（默认 `16_384`，`[2_048, 65_536]`）与 `spineMaxBytes`（默认 `2_048`，`[0, 8_192]`，`0` 禁用 Spine），并导出 5 个对应公共常量。

## Impact

- **受影响的根共同规格（升至 `@2.0.0`）**：
  - [context-compaction@2.0.0](../../specs/context-compaction/spec.md)
  - [tool-conversations@2.0.0](../../specs/tool-conversations/spec.md)
  - [session-configuration@2.0.0](../../specs/session-configuration/spec.md)
  - [timeline-branches@2.0.0](../../specs/timeline-branches/spec.md)
  - [async-execution-engine@2.0.0](../../specs/async-execution-engine/spec.md)
  - [session-service@2.0.0](../../specs/session-service/spec.md)
  - [usage-statistics@2.0.0](../../specs/usage-statistics/spec.md)
  - [conversation-runtime@2.0.0](../../specs/conversation-runtime/spec.md)
  - [model-catalog@2.0.0](../../specs/model-catalog/spec.md)
- **破坏性变更与升级路径（`2.0.0` 主版本边界）**：
  - `SESSION_SCHEMA_VERSION` 由 `7` 升至 `8`，`implementationHash` 升至 `version: 8`；旧 `v7` 数据卷需按新会话启动或由宿主按业务迁移导出重建。
  - 移除 `Profile.context.recall.synthesis`（及 Rust `recall_synthesis`、Go `RecallSynthesis`）、`ModelErrorPurpose` `"recall"` 与 `call.recallRequestRef`；需要辅助模型研判历史时改用 `conversation_ask` / `sideband`。
  - Go 模块路径按官方 Semantic Import Versioning 升级为 `github.com/LordCasser/solaris-agent/go/v2` 与 `github.com/LordCasser/solaris-agent/go/mcp/v2`（目录维持 `go/` 与 `go/mcp/`，发布标签维持 `go/v2.0.0` 与 `go/mcp/v2.0.0`）。
- **四语言同步交付**：TypeScript、Python、Rust、Go（含 `go/mcp`）同步升级至 **`2.0.0`**，附黄金跨语言一致性测试向量、对抗性回归套件、源码外消费校验与三层文档同步。
