# Recall Context 演进需求背景、现存问题诊断与参考设计（供 Solaris SDK 侧独立规划）

> **职责与边界声明**
> - 本目录当前为**未编写正式 OpenSpec 产物（`proposal.md` / `design.md` / `specs/` / `tasks.md` 留空）的初始立项目录**。
> - `references/` 下的全部文档由下游宿主（Grow）整理提交，汇总了线上真实问题诊断、跨行业/学术原始调研材料、Grow v2（Grok Build）历史实现基线及候选算法思路。
> - **本材料仅供 Solaris SDK 侧参考**：公开契约设计、共同 Schema 版本策略以及 TypeScript / Python / Rust / Go 四语言原生实现方案均由 Solaris SDK 侧独立规划与决策；下游 Grow 侧暂不改动，待 Solaris 完成演进发版后再按实际 SDK 契约适配。

## 1. 下游宿主观察到的核心问题（基于 Solaris `v1.5.0`）

在长会话触发 `CompactionView`（选择性闭合单元压缩）后，模型调用内置 `recall_context` 时暴露出两类突出问题——**召回准确率不足**与**单次召回内容过多且截断后存在阅读死角**：

### 1.1 准确率问题（找不准、配不上、砍尾失明）

1. **缺少词法检索入口与单元级线索，模型被迫“盲猜区间”**：
   - 现行 `compacted_context_anchor`（`rust/src/records/runtime_event.rs:321-338`）仅向模型展示整块 `summary`、`preservedRefs` 与裸 ID 列表 `coveredUnits: ["u_1", "u_2", ..., "u_42"]`，没有任何单单元（`u_k`）级别的主题、工具签名或用户指令线索。
   - 同时 `recall_context`（`rust/src/runtime/tools/builtin_catalog.rs:64-78`）强制要求 `required: ["startUnitId", "endUnitId"]`，不支持按关键词/标识符/`preservedRef`/`callId` 检索（无 `query` 参数）。
   - 结果：模型无法判断某个早期约束或后期修正位于 `u_6` 还是 `u_37`。猜窄了直接漏掉关键更正；为了防止漏掉，模型倾向于直接传 `startUnitId: "c_1", endUnitId: "c_1"` 把整个压缩块全量拉回。
2. **`render_verbatim` 丢失工具因果配对与报错状态位**：
   - `rust/src/runtime/execution/recall.rs:43-83` 在构造原文消息数组时，对 `role: "tool"` 消息仅输出了 `index`、`role`、`content`（及可选 `name`），**遗漏了 `callId`、`callRef` 与 `isError`**。
   - 当同一闭合单元包含多个并行工具调用时，主模型无法将召回的 `tool` 输出与 `assistant.toolCalls` 中的入参 1:1 关联，也无法快速识别失败调用。
3. **`recall_synthesis` 头部 64K 硬截断导致“看头不看尾”幻觉，且携带主上下文负担过重**：
   - `rust/src/runtime/execution/recall.rs:157` 对超出 `12,000` 字符的召回内容执行 `let snippet: String = serialized.chars().take(64_000).collect();`，静默丢弃 `64,000` 字符之后的全部内容。
   - 在编码排障会话中，前段往往是失败的初探与旧参数，**真正的根因修正与最终决定恰恰位于区间尾部**；截尾留头容易误导合成模型输出已被推翻的旧结论。
   - 此外，`run_sideband` 默认携带当前对话的完整活跃上下文（可高达上百 KB），再拼入最多 64K 归档 JSON，极易触发 `abort_if_over_budget = true` 退回全量 `verbatim` 原文倾倒。

### 1.2 体积失控与超长截断死角问题（拉太多、二次爆窗、后半段不可达）

1. **直接复用通用工具最高 `256 KiB` 的 `effective_limit`，导致“压缩 → 巨量召回 → 再压缩”抖动**：
   - `rust/src/runtime/execution/dispatch/builtins.rs:537-545` 将通用工具单次回执上限 `effective_limit`（默认 `contextTokens * 10%`，硬上限 `262,144 B = 256 KiB`）直接用于 `format_recall_receipt`。
   - 在 200K~1M 窗口模型上，一次 `recall_context("c_1", "c_1")` 可将 `80 KiB ~ 256 KiB`（约 `25K ~ 80K` Tokens，其中 80%+ 是旧 `read_file`/`grep`/`bash` 原始输出）直接写进主对话 `RawTail` 并在此后每轮请求中常驻携带，迅速耗尽刚压缩腾出的上下文预算。
2. **缺乏单元数上限与单条大消息默认折叠（Observation Masking）**：
   - `run_recall_context` 未限制单次返回的闭合单元个数，也未对历史单元内部动辄数十 KB 的单条 `tool` 输出或超大 `toolCalls` 参数（如历史 `write_file` 全文）做头尾摘录折叠。
3. **超长截断缺乏语义完整性与全覆盖分页通道（核心诉求）**：
   - 现行 `build_recall_overflow_envelope`（`recall.rs:201-235`）在超出 `effective_limit` 时，将整包 JSON 字符串从中间字节处硬切成半截合法性受损的文本放入 `preview`。
   - 更关键的是：若对单条超长历史消息做折叠或限流，历史上低于 `INLINE_EVIDENCE_BYTES`（`16 KiB`）或未触发当时外置截断的内联消息（包括长 `user` 日志粘贴、长 `assistant` 代码/参数、中等体积 `tool` 输出）在 `artifacts/` 下**并没有现成的 `p1.<sha256>` 文件**，无法通过 `read_artifact` 续读。
   - **下游明确设计诉求**：Recall 的任何超长截断/折叠都**必须配套确定性的分页机制**，让 LLM 在确实需要后续内容时有明确、无损的游标渠道按需一页页取回完整内容，绝不产生“中间或后半段永久读不到”的死角。

## 2. 供 Solaris SDK 侧评估的参考算法与分页架构

以下方案融合了 `transparent-compact`（arXiv:2610.20116v2）、JetBrains Observation Masking（NeurIPS 2025 DL4C）与 Grow v2（Grok Build）`context_recall.rs` 的长处，供 SDK 侧在设计跨语言共同契约时参考取舍：

### 2.1 压缩锚点附带确定性微骨架（Deterministic Unit Spine）
- 在构建 `compacted_context_anchor` 时，零模型调用为该 `c_k` 覆盖的闭合单元生成有界微目录（例如单 `c_k` 封顶 `<= 2 KiB`）：
  - `user` 单元保留前 ~96 字符原文（护住早期口头约束）；
  - `tool_step` 单元提炼单行工具签名、主目标参数、错误标记与字节规模（如 `u_14 [tools, 44KB]: edit(src/auth.rs), bash("cargo test" -> ERR)`）；
  - `assistant` 单元保留前 ~96 字符结论摘录。
- 作用：让模型感知“何处被折叠了何种操作”，从源头减少漏调 Recall 与盲拉整块 `c_1`。

### 2.2 统一工具下的三维无死角渐进分页（Search / Range / MessageSlice）
在保持 `recall_context` 单一工具心智的前提下，覆盖三个粒度的无损分页：

1. **检索定位与命中列表分页（Search Mode，`query` + `cursor`/`limit`）**：
   - 支持按关键词、代码标识符、`preservedRefs`、`callId` 在已压缩闭合单元（排除 `recall_context` 自身历史衍生单元）上执行多字段加权检索：
     - **四字段权重参考（BM25F）**：User 输入域（$3.0\times$）$>$ 工具签名与引用 ID 域（$2.5\times$）$>$ Assistant 散文结论域（$2.0\times$）$>$ Tool Output 原始输出域（$0.6\times$，防止大段 `grep` 刷榜）；
     - **分词参考**：代码标识符同时保留原词与 `snake_case`/`camelCase`/路径切分子词；非 ASCII 中文生成连续词 + 2-gram 双字滑窗；
     - **时间纠偏参考**：引入轻微序号新近度增益（如 $1 + 0.25 \cdot \text{ord}(u_k)/N$），使后期参数更正优先于早期错误尝试；返回列表按时间正序排列并标注最新命中及 `±1` 紧邻单元线索。
   - 当命中单元数超过单页 `limit`（如默认 `5`）时，返回 `totalMatchedUnits`、`hasMore: true` 与下一页游标（如 `cursor: 5`）；若命中点位于某条超长消息深处，可同时提供该消息命中偏移附近的直接切片游标。

2. **闭合单元区间分页（Range Mode，`startUnitId`..`endUnitId`）**：
   - 设立独立于通用工具 `256 KiB` 的 Recall 单页预算（例如默认 **`16 KiB`**，硬上限 `32 KiB`，并随主对话当前 `remainingInputTokens` 动态收窄以预留下一轮生成空间）及单页闭合单元数上限（例如默认 **`5` 个单元**，硬上限 `10` 个）。
   - 补齐 `role: "tool"` 消息的 `callId`、`callRef`、`isError`。
   - **单条超长消息分级头尾折叠（保证任意单个单元折叠态下必能装入单页）**：
     - 对超出单条内联阈值的消息（例如 User/Assistant 正文 `> 4 KiB`、`toolCalls` 参数 `> 2 KiB`、`tool` 输出 `> 1.5 KiB`［头 `1 KiB` + 尾 `512 B`］）进行 UTF-8 安全折叠；
     - **原位附带单消息续读游标**：每条被折叠的消息直接标注 `truncated: true`、`totalBytes`、`headEndOffset` 以及可立即调用的单消息分页指令（从 `headEndOffset` 无缝接续，不重复拉取前段）。
   - **跨单元闭合边界切页**：当请求的区间未读完即触达单元数或单页字节上限时，严格在**完整闭合单元边界**停下，返回 `returnedRange`、`hasMore: true`、`remainingUnits` 与 `nextStartUnitId`（或可直接调用的 `nextPageCall`）。

3. **单条超大消息字节级流式分页（MessageSlice Mode，`messageIndex` + `offset` + `limit`）**：
   - 解决“被折叠的内联历史消息没有 `p1.` artifact、或 `toolCalls` 大参数无法通过 `read_artifact` 分页”的死角：
   - 允许指定当前对话活跃分支上的物理 `messageIndex`（及可选 `section: "content" | "toolCalls"`、`offset`、`limit`［如默认 `12 KiB`，上限 `24 KiB`］、可选消息内 `grep` 跳转定位）。
   - 内核透明解引：若该消息关联的 `call:<callRef>` 存有外置完整 `continuation` CAS 附件则切片该附件，否则直接对 `journal.jsonl` 中的消息记录做内存切片（**零临时派生文件落盘**）。
   - 复用 `encode_artifact_page` 的 UTF-8 码点对齐与 JSON 转义二分查找自封顶算法，返回 `{ offset, nextOffset, totalBytes, done, text }`，保证顺序翻页拼接与原文 100% 逐字节一致。

### 2.3 纯净隔离式、强引文校验的可选 `question` 合成
- 当宿主开启 `recall_synthesis` 且调用携带 `question` 时：
  1. 先用 `question`（结合可选 `query`）经多字段检索选出高分闭合单元及 `±1` 邻项；若折叠后候选总量很小（如 `<= 8 KiB`），**0 次 LLM 调用直接返回原文候选**；
  2. 仅当匹配证据跨度较大时，构造**不携带主会话庞大历史前缀与工具 Schema** 的轻量无工具请求（仅含只读核查指令、`question`、主会话末尾少量需求上下文、以及按相关性+新近度装入预算的完整候选单元，彻底避免 `.take(64_000)` 砍尾失明）；
  3. 强制结构化输出并校验引用的 `unitId` 100% 属于本次候选集，同时在回执中保留对应单元坐标供主模型随时分页核对原文。

### 2.4 宿主侧期望暴露的声明式配置（`ContextOptions` 演进参考）
- 建议在 `Profile.context`（`ContextOptions`）中保持向后兼容地支持可选 Recall 策略参数（未配置时采用合理内置默认值，且评估是否影响 `implementationHash`）：
  - `recall_synthesis`（是否启用带 `question` 的按需辅助合成）；
  - 单页内联字节上限（如默认 `16 KiB`）、单页最大闭合单元数（如默认 `5`）、单条工具输出摘录阈值（如默认 `1.5 KiB`）。

## 3. 本目录下附带的原始研究参考索引

- [01-industry-and-academic-research.md](01-industry-and-academic-research.md)：OpenAI Codex CLI、Anthropic Claude Code、Pi（`pi-default` / `pi-durable` / `pi-vcc` / `transparent-compact`）、OpenCode、DeepSeek Harness 与 NeurIPS 2025 / arXiv 2026 论文的原始机制与定量实验数据汇编。
- [02-grow-v2-grok-build-context-recall-reference.md](02-grow-v2-grok-build-context-recall-reference.md)：Grow v2（Grok Build，`LordCasser/grow@db3c9bb80`）原版 `context_recall.rs`（1,340 行）核心混合检索、中文分词、邻项扩展、双端预算公式与强引文校验源码摘录及得失复盘。
- 仓内既有深度调研交叉引用：
  - [Solaris 按需工具、技能和历史召回对比设计](../../../../docs/comparisons/on-demand-tools-skills-and-recall.md)
  - [Grow v2 上下文全生命周期与异步压缩审计](../../../../docs/research/grow/context-and-compaction.md)
  - [Pi Durable 异步上下文压缩协议审计](../../../../docs/research/pi-durable/context-and-compaction.md)
  - [Pi Coding Agent 输入到完成链路审计](../../../../docs/research/pi-coding-agent/input-to-completion.md)
  - [DeepSeek Harness 上下文计量与压缩边界审计](../../../../docs/research/deepseek-harness/context-and-compaction.md)
