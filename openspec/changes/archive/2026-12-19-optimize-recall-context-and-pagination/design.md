## Context

在 `v1.x` 中，四语言 SDK 的 `CompactionViewRecord` 结构、`compacted_context_anchor` 线格式、`recall_context` 参数 Schema 与执行管线存在严重分裂，且 `recall_context` 耦合了网络 LLM 合成调用。在 `v2.0.0` 主版本边界，本设计一次性消除历史包袱，建立**纯本地确定性、零外部依赖、跨四语言按位等价**的压缩锚点导航与三模态渐进无损召回内核。

## Decisions

### 1. 统一 Schema v8 `CompactionViewRecord` 与 `implementationHash` v8

- 四语言持久化 `CompactionViewEntry` 统一为：
  - `kind: "keep" | "compact"`
  - `startUnitId: string`, `endUnitId: string`（严格取本跨度所覆盖的首尾叶级原子单元 ID `unitRanges[0].unitId` / `unitRanges[last].unitId`，多代压缩时亦为 `u_<N>` 叶界，被吸收的祖先 `c_<N>` 统一记录于 `summaryRanges`）
  - `startMsgIndex: number`, `endMsgIndex: number`
  - `summaryId?: string`, `summary?: string`, `preservedRefs?: string[]`（仅 `compact`）
  - `unitRanges: Array<{ unitId: string, startMsgIndex: number, endMsgIndex: number }>`（严格仅含叶级原子 `u_<N>`，按 `startMsgIndex` 严格升序且不重叠）
  - `summaryRanges?: Array<{ unitId: string, startMsgIndex: number, endMsgIndex: number }>`（仅多代压缩合并祖先 `c_<N>` 时存在，省略空数组）
- `SESSION_SCHEMA_VERSION = 8`，`INDEX_VERSION` 同步递进（TS `8` / `journal-dense-v8`，Python/Rust/Go `10`），`implementationHash` 描述符升至 `version: 8` 并以 `"maxOpenChildren"` 取代历史内部键 `"maxActiveChildren"`。

### 2. 投影期确定性 `<compacted_context>` 与净节省封顶 `<unit_spine>`

- 在 `projectEffectiveMessages` 与 `validateAndMaterializeCompactionPlan` 共用同一纯函数渲染 `compacted_context_anchor`（单条瞬态 `role: "event"`）：
  - 全部动态文本（`summary`、`preservedRefs`、每条 spine 行）经 `xmlEscapeText`（`&`/`<`/`>`），属性值经 `xmlEscapeAttr`（含 `"`）。
  - 按叶级 `unitRanges` 从 `SessionJournal` 原消息实时生成每单元单行摘要（`[user]`、`[tools: ...]` 含 `(err)` 标注与连续折叠 `xK`、`[assistant]`、`[event:<kind>]`），单行按 UTF-8 码点边界安全截断。
  - **净节省比例封顶**：设 `replacedRawBytes` 为区间原始消息紧凑 JSON UTF-8 字节长，`baseAnchorBytes` 为不含 `<unit_spine>` 的基础锚点字节长，`effectiveSpineBytes = min(spineMaxBytes, floor(max(0, replacedRawBytes - baseAnchorBytes) * 0.30))`。当 `spineMaxBytes === 0` 或 `effectiveSpineBytes < 160` 时省略 `<unit_spine>`。该上界严格保证 `validateAndMaterializeCompactionPlan` 的 `afterTokens < beforeTokens` 永不被 Spine 击穿。
  - 超出 `effectiveSpineBytes` 时按头 40% / 尾 60%（当 `tailCount * 2 <= headCount * 3` 优先取尾行，否则取头行）在行边界贪心采样，中间插入 `... (K units omitted; use recall_context({ query }) to search) ...`。
  - 在 `selective-plan.md` 显式禁止压缩模型将 `<unit_spine>` 或 XML 锚点标签抄入 `summary`，保持 `toolsMode: "inherit"` Prefix KV Cache 100% 命中同时防止二代双 Spine 膨胀。

### 3. 纯本地确定性三模态 `recall_context` 与统一原始 UTF-8 坐标系

- **彻底移除 LLM 合成**：删除 `question`、`Profile.context.recall.synthesis`（及 Rust `recall_synthesis`、Go `RecallSynthesis`）、`ModelErrorPurpose` `"recall"` 与 `call.recallRequestRef`。封闭采样用途收敛为 `turn | sideband | probe | compaction`。
- **平铺 Schema 与自纠错校验**：单层 `type: "object"` + `additionalProperties: false`（零 `oneOf`/`anyOf`，兼容 OpenAI Responses `"strict": false`），3 个互斥主入口键 `query`（Search）、`startUnitId`（Range）、`messageIndex`（MessageSlice），冲突或错配字段统一报 `400 invalid-arguments` 并附结构化 `details`。
- **批次感知终态页预算**：
  ```text
  hardCeiling = min(configuredMaxPageBytes, effectiveToolLimit, batchCapPerCall)
  floorBytes  = min(2_048, hardCeiling)
  windowShare = floor(max(0, remainingInputTokens) * 3 / (4 * recallBatchCount))
  effectiveRecallBudget = clamp(windowShare, floorBytes, hardCeiling)
  ```
  三种模式均在编码阶段硬保证 `serializedInnerJsonBytes(content) <= effectiveRecallBudget`，彻底移除二次外置整块 JSON 的 `build_recall_overflow_envelope`（`continuation` 恒为 `null`）。
- **单一未转义原始 UTF-8 字节坐标系**：
  - 对携带 `call.continuation` 的 `role: "tool"` 消息，Search 与 Range 在不读磁盘的前提下，从 `msg.content` 截断信封中解出未转义 `preview`（其字节即为底层产物精确前缀），计算与底层产物 100% 同坐标的 `hitOffset` / `resumeOffset`，并报告真实 `totalBytes = continuation.bytes` 与 `artifactRef = continuation.p1`；MessageSlice 直接校验非符号链接 + SHA-256 并切片底层 `continuation` 字节（损坏/缺失报 `503 artifact-unavailable`）。
  - 对 `assistant.toolCalls` 参数，Range 读取内存 `CallMeta` 真实 `argumentsBytes`/`argumentsArtifactRef`/`argumentsOversized`；MessageSlice(`callId`) 从 `call:<callRef>` 权威 `rawArguments`（内联或外置 `<sha256>.json` 验签）切片，对 `argumentsOversized: true` 显式返回 `{ oversized: true, text: "", done: true }`。

### 4. 零正则纯码点表分词、64 位纯整数 BM25F 与水位快照游标

- **零正则、零标准库 Unicode 版本依赖的纯码点表分词**：仅 ASCII `A-Z -> a-z` 大小写折叠；所有标量按显式整数区间严格划分为三类（不调用 `isalnum`/`is_alphanumeric`/`unicode.IsLetter`）：
  - **CJK 标量**（`0x3040..=0x30FF | 0x31F0..=0x31FF | 0x3400..=0x4DBF | 0x4E00..=0x9FFF | 0xAC00..=0xD7AF | 0xF900..=0xFAFF | 0x20000..=0x323AF`）：单字产 `1000` 权重，多字连续段同时产 2-gram `1000` 权重与单字 unigram `350` 权重；
  - **Word 标量**（非 CJK）：ASCII `[A-Za-z0-9_]` 或显式非 ASCII 字母脚本区间（`0x00C0..=0x02AF` 除 `0x00D7`/`0x00F7`、`0x0370..=0x052F`、`0x0590..=0x06FF`、`0x0900..=0x0DFF`、`0x0E00..=0x0FFF`、`0x1E00..=0x1FFF`，将 `"café"` 保持为单连续词、排除 Emoji/符号）；纯下划线串忽略，非纯下划线串发射完整小写词（`1000`），并按 `_` 与 ASCII camelCase/数字边界拆出非空子词（不发射未拆开的中间 `_` 片段、不做跨段去重），仅跳过与完整词相同的子词。
- **消息/调用级反回声与严格四域归属**：索引单元时保留 `assistant` 非空正文（即使其 `toolCalls` 均为回声工具），仅剔除 `name ∈ {"recall_context", "read_artifact"}` 的 `toolCalls` 与配对 `role: "tool"` 消息；若全部非回声内容为空则整单元跳过（不计入 `nDocs`/`df`）。四域归属严格统一：`user`（30）= `user` 消息正文；`sig`（22）= 语义名分词（`event`、`tc.name`）+ 精确字面 ID（不拆词：`leaf.unitId`、`tc.id`、`tc.callRef`）；`assistant`（18）= `assistant` 正文与 `role: "event"` 正文；`tool`（10）= `tc.arguments` 与非回声工具输出（`p1.` 解包 `preview`）。
- **64 位纯整数定点 BM25F**：采用 16 项 `LOG2_FRAC_1E4` 查表线性插值实现纯整数 `lnScaled1e4(num, den)`（零 `libm::log` 1-ULP 跨平台漂移），四域权重 `user(30) > sig(22) > assistant(18) > tool(10)`，`K1_M = 1200`、`B_M = 750`，每词项先整数截断 `tfSat = (pseudoTf * 2200) // (pseudoTf + 1200)` 再算 `termScore = max(1, (idf * tfSat * qWeight) // 1_000_000)`，时效因子 `recency = 1000 + (150 * pos) // max(1, nDocs - 1)`，`finalScore = max(1, (rawScore * recency) // 1000)`；排序键 `(score DESC, endMsgIndex DESC, unitId ASC)`。
- **抗后台压缩且防跨分支重放的水位快照游标**：5 段格式 `rc1.<mac22>.<wmTag11>.<watermarkMsgIndex_b36>.<nextRank_b36>`，其中 `wmTag11 = base64url_nopad(sha256("wm1\0" + msg.role + "\0" + createdAt + "\0" + turnId + "\0" + msg.content)[0..8])`（64 位），`mac22 = base64url_nopad(sha256("rc1\0" + cid + "\0" + wmTag11 + "\0" + query + "\0" + watermark_dec + "\0" + rank_dec)[0..16])`（严格 128 位前 16 字节编码），base36 强制规范小写无前导零；校验先验格式/MAC（失败报 `invalid-cursor`），再校验 `watermarkMsgIndex` 仍位于当前分支活跃 `CompactionView` 的 `compact` 跨度且 `wmTag11` 匹配当前分支水位消息（`rewind` 越过水位或分叉后重新压缩覆盖同下标均确定性报 `400 invalid-arguments { field: "cursor", reason: "stale-cursor" }`）。

### 5. Range 活单元占位与 4 级超宽单步保底阀

- 选择性压缩形成的交错 `keep` 或 `RawTail` 活单元在 Range 区间内输出轻量占位 `{ unitId, kind, status: "in_active_context", startMsgIndex, endMsgIndex }`，零重复灌水、零假 `404`。
- 当单页首个单元自身超出 `effectiveRecallBudget` 时按 4 级阶梯收敛：Rung 1（512B 头尾折叠）→ Rung 2（128B 头尾折叠）→ Rung 3（0B 元数据骨架）→ Rung 4（超宽单步窗口保底阀：截断单单元消息/调用列表并标 `unitPartial: true, omittedMessageRange`），在任意极端历史下 100% 满足页预算且严格前进 `>= 1` 单元。

## Risks / Trade-offs

- **主版本存储与 Go 模块路径升级**：`SESSION_SCHEMA_VERSION = 8` 与 Go `/v2` SIV 属于显式主版本破坏性升级；通过 `v2.0.0` 完整同步四语言锁文件、消费校验脚本（`check-package`）与 `scripts/check-release.py` 确保零半迁移残留。
- **移除 `recall` 采样用途**：所有历史 `v1.4.0` 覆盖 5 用途的测试需同步更新为 4 用途（`turn | sideband | probe | compaction`）并验证 `recall_context` 恒定零模型请求。
