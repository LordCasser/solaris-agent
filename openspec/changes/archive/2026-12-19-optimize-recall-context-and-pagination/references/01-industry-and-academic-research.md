# 业界 Coding Agent 与学术前沿 Context Compaction / Recall 原始调研材料汇编

> 本文档整理自 2025–2026 年主流开源/商业 Coding Agent 源码审计与最新实证论文，作为 Solaris SDK 规划 `recall_context` 演进的原始参考依据。

## 1. OpenAI Codex CLI（`openai/codex` Rust 实现）

### 1.1 原始代码与公开问题索引
- 核心源码位置：`github.com/openai/codex` → `codex-rs/core/src/compact.rs`、`codex-rs/core/src/compact_remote.rs`、`codex-rs/core/templates/compact/prompt.md`、`codex-rs/protocol/src/openai_models.rs`。
- 关键实证 Issue / 讨论：
  - `openai/codex#14589`（2026-03）：*Compaction silently discards all tool outputs and assistant reasoning*
  - `openai/codex#19400`（2026-04）：*Remote compaction fails when using models unsupported by `/responses/compact`*
  - `openai/codex#33493`（2026-07）：*Local compaction v2 retains unbounded `input_image` payloads in `build_compacted_history`*
  - `openai/codex#38298`（2026-08）：*`/responses/compact` assistant item retention behavior across repeated calls (`rust-v0.147.0`)*
  - `openai/codex#60293`（2026-11）：*A manual compaction whose summary comes back empty replaces the whole history with nothing*
  - 源码对比拆解：`justin3go.com/en/posts/2026/04/09-context-compaction-in-codex-claude-code-and-opencode`

### 1.2 核心机制与教训
- **双路径压缩**：
  1. **Local Path（`compact.rs`）**：`build_compacted_history_with_limit()` 从历史中按新近度加权抽取并原样保留 **`<= 20,000` Tokens 的 User 消息**，调用 LLM 生成一条 Handoff Summary（目标、已完成进展、关键决策与约束、剩余 TODO），**物理丢弃全部旧 Assistant 回复、推理与 Tool 调用/输出**；另行维护 Ghost Snapshots 供文件级 `/undo`。若压缩后仍超窗，直接按头部硬裁剪最早消息。
  2. **Remote Path（`compact_remote.rs`）**：向 OpenAI 专有端点 `/v1/responses/compact` 发送请求，返回服务端压缩后的 `encrypted_content` 与保留消息窗口。
- **没有会话内历史 Recall 原语的后果（Issue `#14589` / `#60293`）**：
  - 压缩被设计成不可逆的“单点交接备忘录（Handoff Memo）”。一旦长程多轮压缩中摘要遗漏了某个精确中间状态（例如“之前在日志里只出现过一次的错误码”、“为什么否决了方案 A”、“第 47 行改前的值”），由于代码库当前状态无法反映“对话中达成但未落入代码的否决约定”，模型只能盲猜或重新跑大量重复命令。
  - **可借鉴点**：对 **User 原始消息的高优先级保留** 能有效减少用户意图漂移（与下文 `transparent-compact` 实证结论一致）。

## 2. Anthropic Claude Code（三层渐进式遗忘与缓存优先架构）

### 2.1 原始参考材料
- Anthropic 官方工程指南：*Effective context engineering for AI agents* & `platform.claude.com/cookbook/tool-use-context-engineering-context-engineering-tools`（*Context engineering: memory, compaction, and tool clearing*）
- 机制深度逆向与解析：`decodeclaude.com/compaction-deep-dive/`（*Inside Claude Code's Compaction System*）与 `justin3go.com/en/posts/2026/04/09-context-compaction-in-codex-claude-code-and-opencode`

### 2.2 核心机制与教训
- **三层渐进治理（尽量避免重型 LLM 摘要调用）**：
  1. **Layer 1 — Microcompaction（零 LLM 开销的旧工具结果卸载）**：
     - 每次请求前由本地规则引擎运行：保护最近热尾（Hot Tail）中的工具结果完整内联，将保护窗之外的大体积旧工具结果（`Read`、`Bash`、`Grep`、`Glob`、`WebFetch`、`Edit`、`Write`）落盘，并在上下文中替换为 `[Old tool result content cleared]` 占位符及可检索路径引用。
     - **关键特性**：完整保留 `User -> Assistant -> ToolCall(name, args)` 的对话控制流骨架，仅卸掉占 80%+ 体积的旧工具输出负载。
  2. **Layer 2 — Prompt Cache 友好的尾部手术**：
     - 为最大化 Anthropic Prompt Cache 前缀命中率，清理时避免频繁改写消息序列前半段前缀，优先在缓存断点之后处理。
  3. **Layer 3 — Session Memory Compact / 9 节结构化摘要 + 状态重水合（State Reconstruction）**：
     - 自动触发水线约为 `effective_window - 13,000` Tokens（其中 `effective_window = context_window - min(max_output_tokens, 20,000)`），先预留输出与压缩本身所需的 Headroom；连续失败 3 次暂停自动压缩防死循环。
     - 摘要提示词强制要求 **9 个固定章节**（用户意图、核心技术概念、关键文件与代码、遇到的错误及修复方式、问题解决推理链、全部用户消息汇总、TODO 项、当前进行中工作、对齐最新意图的下一步），并要求**直接引用原文关键短语**而非全部改写，以抑制语义漂移（Context Drift）。
     - **压缩后自动状态重水合**：自动重读最近访问/编辑的最多 **5 个文件**（单文件上限 `5,000` Tokens，总预算 `50,000` Tokens），并重新挂载 Todo 列表、Plan 状态与持久化 `CLAUDE.md` 规则。
- **局限**：进入 Layer 3 摘要替换后，同样没有针对被折叠历史对话与推理记录的分页 Recall 工具。

## 3. Pi 生态（`pi-coding-agent` / `pi-durable` / `pi-vcc` / `transparent-compact`）与 2026-12 实证论文

### 3.1 原始参考材料
- Pi 官方文档：`docs.pi.dev/latest/compaction`（`packages/coding-agent/src/core/compaction/compaction.ts`）
- 仓内源码级审计：`../../../../docs/research/pi-durable/context-and-compaction.md`、`../../../../docs/research/pi-coding-agent/input-to-completion.md`
- 扩展源码：`github.com/felixwoolford/transparent-compact-pi`（v0.13.5 / v0.14.0）与 `@sting8k/pi-vcc`（v0.13.0，基于 View-oriented Conversation Compiler `arXiv:2603.29678`）
- 定量评测论文：**Felix Woolford (Hokkaido University), *"Transparent Context Compaction Improves Commitment Adherence and Reduces Confident Errors in Coding Agents"*, `arXiv:2610.20116v2`（2026-12-16）**，以及姊妹篇 `arXiv:2611.38421v2`（*Wait… what was I doing? How Context Compaction Methods Shape a Coding Agent's Task Continuity*）

### 3.2 Pi 默认机制 vs `pi-vcc` vs `transparent-compact`
- **Pi 默认机制（`pi-default` / `pi-durable`）**：
  - JSONL 账本只追加不删除；压缩写入 `CompactionEntry`（`keepRecentTokens = 20,000`、`reserveTokens = 16,384`、`backgroundTokens = 32,768`），切分点禁止落在孤立 `toolResult` 上；针对超大单用户回合支持 `Split user-message spans` 双段摘要合并；跨多轮压缩维护**累积文件追踪列表（Cumulative File Tracking）**；序列化摘要输入时每条工具结果截前 `2,000` 字符并去除 `thinking`（防止 1M 会话膨胀出 1.38M 摘要请求）。但无内置模型历史召回工具。
- **`transparent-compact` 的架构突破**：
  1. **确定性骨架压缩（`PROSE + SIG` 模式，0 次 LLM 调用）**：
     - 按原时间序保留 User 消息原文（单条默认上限 `maxUserPromptChars = 4,000`）与 Assistant 可见散文（单条默认上限 `maxAssistantProseChars = 8,000`）；
     - 将每次工具调用压缩为**单行签名（工具名 + 缩写参数 + 文件列表）**；
     - 剥离全部 Tool Outputs 与 Reasoning，**并在上下文中显式声明此处剥离了信息及如何恢复**；
     - Checkpoint 总体积默认封顶模型窗口的 `maxSummaryPercent = 25%`（超限时先裁工具桩，再裁助手散文，最后裁超长用户散文）。
  2. **读写分离恢复协议与防死循环限制**：
     - `context_lookup(question)`：由独立只读检索子代理（默认复用当前会话模型，可配置独立 `lookupModel`）在完整原始 JSONL 历史（含工具输出与推理）上搜索，按来源标记返回精炼结论，避免把大段原始页直接塞进主上下文；
     - `context_expand`：按需精确获取单段原文；
     - **硬防死循环配额**：单次检索最大步数 `lookupTurns = 25`，主模型**连续检索调用上限 `lookupMaxCalls = 3`**（论文 §3.6 记录了未触发限制前 Qwen 曾出现过一次无限 lookup loop 超时，印证了连续 Recall 次数保护的必要性）。

### 3.3 `arXiv:2610.20116v2` 四模型盲评定量数据（9,822 次事实探测 + 1,942 次诱饵 + 42 真实会话约束探测）

在 48k 窗口触发点下经历 **3~9 轮连续压缩**，屏蔽文件与 Shell 工具以纯粹隔离测试会话记忆恢复能力：

| 模型 | 指标 | `transparent-compact` | `pi-default`（LLM 摘要） | `pi-vcc`（摘要摘录+搜索工具） |
| :--- | :--- | :--- | :--- | :--- |
| **Qwen4-35B-A3B** (本地 5-bit) | 早期约束遵守率 / 自信违约率 | **55.8%** / **18.1%** | 43.5% / 26.1% | 34.8% / 33.3% |
| **Qwen4-35B-A3B** | 3 轮压缩后植入事实召回率 / 自信错答率 | **94.2%** / **1.2%** | 83.6% / 4.0% | 93.7% / 3.3% |
| **GPT-6 Luna** | 早期约束遵守率 / 自信违约率 | **25.6%** / **28.7%** | 10.9% / 45.0% | 19.4% / 36.4% |
| **GPT-6 Luna** | 3 轮压缩后植入事实召回率 / 自信错答率 | **93.8%** / **2.9%** | 64.2% / 5.9% | 91.9% / 5.9% |
| **GPT-6.1 Terra** | 早期约束遵守率 / 自信违约率 | **47.2%** / **28.5%** | 25.2% / 35.8% | 34.1% / 36.6% |
| **GPT-6.1 Terra** | 3 轮压缩后植入事实召回率 / 自信错答率 | **99.5%** / **0.0%** | 74.6% / 2.3% | 98.5% / 0.2% |
| **GPT-6.2 Sol** | 早期约束遵守率 / 自信违约率 | **49.2%** / **22.7%** | 37.9% / 33.3% | 33.3% / 37.1% |
| **GPT-6.2 Sol** | 3 轮压缩后植入事实召回率 / 自信错答率 | **100.0%** / **0.0%** | 84.1% / 1.3% | 99.8% / 0.0% |

**对 Solaris 的核心理论启示**：
1. **带检索恢复工具的方法在精确事实召回上全面碾压纯摘要（93.8%~100% vs 64.2%~84.1%）**，且经过第 1、2、3 轮连续压缩后召回率几乎不衰减（Qwen 分别为 93.6%、94.5%、94.5%）。
2. **仅有检索工具还不够（`transparent-compact` 在约束遵守率上领先同样带搜索工具的 `pi-vcc` 达 6~20.5 个百分点）**：依据认知心理学**模糊痕迹理论（Fuzzy-Trace Theory）**，纯大意摘要（Gist）抹去了具体交互骨架，使模型“不知道自己丢失了细节”，从而不调用检索工具直接给出**自信错误（Confident Error）**（例如参数从 `30000ms` 改为 `15000ms` 后自信回答旧值 `30000`）。在压缩锚点中保留极简的**单元微骨架（谁在哪个 `u_k` 说了什么、调了什么工具签名、哪里报错了）**是触发模型精准按需 Recall 的关键。

## 4. JetBrains Research（NeurIPS 2025 DL4C）与 OpenCode

- **论文**：Tobias Lindenbauer et al., *"The Complexity Trap: Simple Observation Masking Is as Efficient as LLM Summarization for Agent Context Management"*, NeurIPS 2025 DL4C Workshop (`arXiv:2508.21433`, `github.com/JetBrains-Research/the-complexity-trap`)。
- **关键实测数据**：
  - 在 SWE-bench Verified 上，**工具输出（Observations）平均占每个 Agent 轮次 Token 总量的约 84%**；
  - 仅遮罩窗口外的旧工具输出而保留完整动作与推理骨架（Observation Masking，$M=10$），成本直降 **52.7%**，任务解决率（**54.8%**）甚至略高于纯 LLM 摘要（53.8%，成本降 50.4%）；
  - 将 **Observation Masking 与 LLM Summary 结合**，相比单独使用任一策略可再额外降低 **7%~11%** 的总成本。
- **OpenCode（`anomalyco/opencode` `packages/opencode/src/session/compaction.ts`）**：
  - 采用两步阶梯治理（Stepped Governance）：先非破坏性地为 `40,000` Tokens 安全垫之外的旧工具输出打上 `compacted = Date.now()` 隐藏标记（仅当可释放 `> 20,000` Tokens 时触发，且永不裁剪 `skill` 类工具输出与最近 2 个用户回合）；仍不足时才触发 5 节结构化摘要并在摘要后重放最后一条用户指令。
