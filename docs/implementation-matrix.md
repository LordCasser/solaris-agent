# 跨语言实施与验收矩阵

本文档记录 Solaris Agent 在 TypeScript、Rust、Python、Go 四套原生实现上的功能补齐进度、阶段验收证据与历史审计记录。

阅读说明：

- **当前验收基线（`v2.0.0` 四语言对齐验收就绪，根规格基线 `2.0.0`）**：四语言一致性由各语言原生受控测试套件（`typescript/test/`、`rust/tests/`、`python/tests/`、`go/`）、源码外实际分发包/独立模块消费检查（npm / PyPI / crates.io / Go `/v2` Module Proxy）及独立 `software-architect` 对抗审查共同验证。
- **历史记录时效**：2026-10 阶段条目中引用的其余 15 个 `scripts/check-*-contract.py` 驱动的是 2026-11-02 原生重写前的夹具程序（现已归档至 `archive/`，分类见 [scripts/README.md](../scripts/README.md)）。这些条目保留当时的运行数字与验收事实，不代表在当前代码树上重跑了已退役夹具；其测试语义已全部迁入各语言原生测试套件。

## 2026-12-19 `v2.0.0` 纯本地三模式确定性历史召回、压缩锚点 `<unit_spine>` 索引、Schema v8 统一与 Go `/v2` 主版本升级

归档 [2026-12-19-optimize-recall-context-and-pagination](../openspec/changes/archive/2026-12-19-optimize-recall-context-and-pagination/tasks.md)，将 9 项受影响共同 Schema 同步升至 **`2.0.0`**（`context-compaction`、`tool-conversations`、`session-configuration`、`timeline-branches`、`async-execution-engine`、`session-service`、`usage-statistics`、`conversation-runtime`、`model-catalog`；其余 3 项维持 `1.0.0`），以主版本干净架构重构彻底移除 `recall_context` 内部 LLM 合成（删除 `question`、`Profile.context.recall.synthesis`/`recall_synthesis`/`RecallSynthesis`、`ModelErrorPurpose` `"recall"` 与 `call.recallRequestRef`），升级 `SESSION_SCHEMA_VERSION = 8`（`< 8` 报 `409 session-schema-unsupported`）、侧车派生索引（TS `8` / Python, Rust, Go `10`）、`implementationHash` v8（`maxOpenChildren`）、统一叶级 `unitRanges` + 多代 `summaryRanges` 的 Schema v8 `CompactionViewRecord` 及 Go `/v2` SIV 模块路径（`github.com/LordCasser/solaris-agent/go/v2` 与 `.../go/mcp/v2`）。四语言同步落地全 XML 转义 `<compacted_context>` + 30% 净节省封顶投影期 `<unit_spine>`（同源 `afterTokens` 核算、头 40%/尾 60% 采样）、Layer 4a `<recall_context>` 同源指引及 100% 纯本地零 LLM 终态三模式 `recall_context`（零标准库 Unicode 依赖纯码点分词、64 位纯整数 4 域 BM25F、5 段 128 位 MAC + 64 位水位消息指纹 `rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>` 游标、`query <= 512 B` 序列化预算与硬 `budget-too-small` 守卫、Range `in_active_context` 桩与 4 级超宽单步保底阀、统一原始 UTF-8 字节坐标系透明水合 `p1.` 与外置 `callId` `rawArguments`）。经独立 `software-architect` 三轮零预设跨语言对抗审查清零全部首轮 `4 P0 / 5 P1 / 4 P2` 与次轮 `3 P1 / 3 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**（全四语言锁定同一黄金游标、5 项分词与 6 项 3 文档 BM25F 精确整数得分）；以下均为本地受控测试与源码外消费验证（不含远端真实大模型联调）：

| 语言 | 原生受控测试与静态守卫 | 源码外分发产物消费与跨平台验证 | 独立审查状态 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**578/578 通过**（0 向上/0 SCC；含 `v2-0-0-recall-spine-and-pagination.test.ts` T1–T8 黄金游标/分词/BM25F/暖冷 `<unit_spine>` 齐平与 `rewind` 血统回归）；`npm run build` 参考示例构建通过 | `npm run test:package`：**PASS**（`2.0.0`, 300 entries, 8 prompts, 4 段 README strict TS Quickstart + 5 个 Recall 常量导出校验） | 3 轮独立对抗审查 **APPROVED (`0 P0 / 0 P1 / 0 P2`)** |
| **Python** | `.venv/bin/python -m pytest -q tests`：**512 passed, 249 subtests passed**（0 向上/0 SCC、核心 `dependencies = []`；含 `test_v2_0_0_recall_spine_and_pagination.py` 9 组黄金与对抗回归）；`examples/http_server.py` 导入通过 | `.venv/bin/python scripts/check-package.py` & `--mcp`：**OK**（`solaris_agent-2.0.0-py3-none-any.whl`, 157 entries, 8 prompts + Recall 导出校验；`uv lock --check` 通过） | 3 轮独立对抗审查 **APPROVED (`0 P0 / 0 P1 / 0 P2`)** |
| **Rust** | `RUSTFLAGS="-D warnings"`：`--no-default-features` **551 passed**（267 unit + 284 integration）、`--locked --all-targets` **551 passed**、`--locked --all-features` **553 passed**（269 unit + 284 integration，0 warnings，`llm/` & `recall.rs` 0 `unsafe`；含 `v2_0_0_recall_spine_and_pagination.rs` T1–T7 与 `recall::tests` 6 项黄金单测）；`--all-features --examples` 与 `http_server` 构建通过 | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-2.0.0.crate`, 243 entries, 8 prompts, 2 段 Quickstart + `RecallOptions`/5 常量与 2 项负向冻结编译校验、`default + preserve_order` 消费；已清理 `rust/target`） | 3 轮独立对抗审查 **APPROVED (`0 P0 / 0 P1 / 0 P2`)** |
| **Go** (`>= 1.24.0`, `/v2` SIV) | 全 26 核心包 + `go/mcp/v2` 通过 `GOWORK=off GOTOOLCHAIN=local go vet` 与 `go test -race -count=1`（含 `export_audit_test.go`、6 层 AST DAG、`v2_0_0_recall_spine_and_pagination_test.go` 全部黄金/对抗回归与锁外 `FinalizeRecallSlice` 及 `examples/http_server` 测试/构建） | `GOWORK=off` 下 `linux/amd64` + `windows/amd64` 跨平台编译通过；`python3 go/scripts/check-package.py --mcp`：**OK**（`module=github.com/LordCasser/solaris-agent/go/v2 version=v2.0.0 mode=core+mcp`，7/7 负向冻结拒绝 + 零 MCP 隔离 + 2 段 README Quickstart 校验） | 3 轮独立对抗审查 **APPROVED (`0 P0 / 0 P1 / 0 P2`)** |

## 2026-12-17 `v1.5.0` 已取消活跃流式轮次受限部分输出持久化回放四语言对齐（`async-execution-engine@1.2.0`、`session-service@1.4.0`）

归档 [2026-12-17-clarify-cancelled-turn-partial-output-replay](../openspec/changes/archive/2026-12-17-clarify-cancelled-turn-partial-output-replay/tasks.md)，完全后向兼容升级 **`async-execution-engine@1.2.0`** 与 **`session-service@1.4.0`**（其余 10 项共同 Schema 不变，沿用 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7，现有 `1.0.0`–`1.4.0` 数据卷零迁移）。经架构评估定案 **Option B（`TurnRecord.partialOutput`）**，严守 `conv:<cid>:msg:*` 仅承载模型可见规范历史、拒绝向消息流写入非模型可见取消草稿，并在四语言以原生惯用特性同步落地：L1 零 I/O `PartialOutputBuffer` 与独立双配额常量（`MAX_PARTIAL_OUTPUT_TEXT_BYTES = 65_536`、`MAX_PARTIAL_OUTPUT_REASONING_BYTES = 32_768`、`MAX_PARTIAL_OUTPUT_BLOCKS = 64`，按 `serializedInnerJsonBytes` 严格前缀单调截断、UTF-8 码点与孤立代理安全净化、彻底剥离 `signature`/未闭合工具调用片段、绝不因流式体积触发 `413`）；覆盖显式 `cancel` 与活跃流式子对话 `terminate` 双路径（`Session.Close()`/`Server.Close()` 零落盘）、零 `WatchStream` 订阅者保真与轻量 `WatchEvent(turn_cancelled)`、未配对工具回执与 `stagedEvents` 物化后精确锚定 `afterMessageIndex`（`null` 恒序列化）、四语言统一 `> 512 KiB` 分块取消 `stagedEvents` 单调前缀裁剪与 `turn:cancelled` + 委派严格先于 `conversation:idle` 落盘的崩溃恢复不变量、重试丢弃/退避取消/`interrupt`/纯工具参数流/零增量/旁路/崩溃 `recover()` 全排除、以及暖/冷/`SessionInspector`/`forkSession`/`rewind` 全分支一致性。经两轮独立 `software-architect`（含全新零预设深度对抗审查 3 轮闭环）清零全部机制与结构缺陷（TS `commitMutex`/流尾 `usage`/单对话分块与崩溃恢复、Go `Session.Close()`/`initialSeal`/停机结算去重净减 560 行、Rust 锁序竞态/Commit-1 `terminate()` `usage`/`settle_preempted_attempt` 去重/大 `stagedEvents` 分块、Python 通用异常/锁内 `pending` 守卫/`_handle_preemption` 去重/级联取消与大 `stagedEvents` 崩溃恢复不变量）获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**；以下均为本地受控测试与源码外消费验证（不含远端生产厂商真实联调与远端 registry 发布）：

| 语言 | 原生受控测试与静态守卫 | 源码外分发产物消费与跨平台验证 | 独立审查状态 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**570/570 通过**（0 向上/0 SCC；含 `v1-5-0-cancelled-turn-partial-output.test.ts` 19 项单元/E2E/高压分块与 Chunk-0 崩溃恢复回归） | `npm run test:package`：**PASS**（`1.5.0`, 302 entries, 8 prompts, 4 段 README strict TS Quickstart + `MAX_PARTIAL_OUTPUT_*`/`TurnPartialOutput`/`PartialOutputBlock` 导出校验） | 独立深度对抗复审 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**（清零 P1-1/P1-2/P1-A/P2-2/P2-4 与私有封装） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**503 passed, 249 subtests passed**（137 模块、0 向上/0 SCC、核心 `dependencies = []`；含 `test_v1_5_0_cancelled_turn_partial_output.py` 17 项单元/E2E/高压分块与 Chunk-0 崩溃恢复回归） | `.venv/bin/python scripts/check-package.py` & `--mcp`：**OK**（`solaris_agent-1.5.0-py3-none-any.whl`, 156 entries, 8 prompts + `MAX_PARTIAL_OUTPUT_*` 校验；`uv lock --check` 通过） | 独立深度对抗复审 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**（清零 P1-B/P2-1/P2-3/P2-A/P2-B 与 `_handle_preemption` 收口） |
| **Rust** | `RUSTFLAGS="-D warnings"`：`--no-default-features --locked` **537 passed**（260 unit + 277 integration）、`--locked --all-targets` **537 passed**、`--locked --all-features` **539 passed**（262 unit + 277 integration，0 warnings；含 `v1_5_0_cancelled_turn_partial_output.rs` 17 项与 Commit-1 竞态回归） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-1.5.0.crate`, 242 entries, 8 prompts, 2 段 Quickstart + `TurnPartialOutput`/`PartialOutputBlock` 与 `default + preserve_order` 消费；已清理 `rust/target`） | 独立深度对抗复审 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**（清零 P1-2/锁序竞态/P2-3/P2-B 与 `settle_preempted_attempt` 收口） |
| **Go** (`>= 1.24.0`) | 全 24 核心包 + `go/mcp` 通过 `GOWORK=off GOTOOLCHAIN=local go vet` 与 `go test -race -count=1`（含 `internal/records/partial_output_test.go`、`export_audit_test.go`、6 层 AST DAG、`v1_5_0_cancelled_turn_partial_output_test.go` 9 组 `-race` 与多批崩溃不变量/关闭隔离回归） | `GOWORK=off` 下 `linux/amd64` + `windows/amd64` 跨平台编译通过；`python3 go/scripts/check-package.py --mcp`：**OK**（`v1.5.0` core+mcp + `TurnPartialOutput`/`MaxPartialOutput*` 消费校验） | 独立深度对抗复审 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**（清零 P1-1/P1-2/P2-1 与停机结算去重净减 560 行） |

## 2026-12-15 `v1.4.0` 统一模型错误处理能力四语言对齐（`model-catalog@1.2.0`、`async-execution-engine@1.1.0`、`session-service@1.3.0`）

归档 [2026-12-15-v1-4-0-unified-model-error-handling](../openspec/changes/archive/2026-12-15-v1-4-0-unified-model-error-handling/tasks.md)，合并原 `classify-sse-provider-protocol-errors` 诉求，兼容升级 **`model-catalog@1.2.0`**、**`async-execution-engine@1.1.0`** 与 **`session-service@1.3.0`**（其余 9 项共同 Schema 不变，沿用 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7，现有 `1.0.0`–`1.3.0` 数据卷零迁移；仅含 `provider_protocol_error` 分类准确度修正与 TypeScript `AttemptRetryWatchEvent.code: string` 窄幅放宽说明）。四语言分别以原生惯用特性同步落地：（1）Layer 1a 内置三协议 SSE 错误帧结构化 `provider_protocol_error` 默认识别为 `transport`（`sse-error-token` + 有界 `upstream`，严格位于未知 `model-error` 兜底前、排除散文/非 SSE/畸形帧/EOF 与优先级冲突）；（2）Layer 1b 正交 `ModelError.raw`（`UpstreamRawError`）零屏障直传上游原始 `httpStatus`/`contentType`/`retryAfter`/`requestId`/`body <= 64 KiB`/`truncated`/未截断完整 `json`/线性 authority 扫描脱敏代理凭据的 `cause <= 4096 B`（HTTP 407 零读体、`publicDiagnostics` 与 4/11/7/16 封闭枚举零破坏）；（3）Layer 2 `AgentServerOptions.modelErrorPolicy` 纯运行态可覆盖策略，锁外覆盖 `turn`/`sideband`/`probe`/`compaction`/`recall` 全五类用途，直传未裁剪 `details` + `message` + `raw` + 预计算 `defaultDecision`，支持 `default`/`retry(delayMs?)`/`compact_and_retry`/`fail`，严格守护停止抢占、对话关闭屏障、`maxAttempts`/`retryOnMidStream`/`maxTurnModelCalls`/`turnDurationMs`/四重压缩守卫与 `400 invalid-model-error-policy` fail-closed 隔离。经独立 `software-architect` 两轮对抗审查清零全部 `1 P0 / 4 P1 / 5 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**；以下均为本地受控测试与源码外消费验证（不含远端生产厂商真实联调）：

| 语言 | 原生受控测试与静态守卫 | 源码外分发产物消费与跨平台验证 | 独立审查状态 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**551/551 通过**（0 向上/0 SCC；含 `stream-error-frame.test.ts`、`v1-4-0-unified-model-error-handling.test.ts` T1–T11 与 `openai-responses` `strict:false` + `search_tools` 诊断回归） | `npm run test:package`：**PASS**（`1.4.0`, 300 entries, 8 prompts, 4 段 README strict TS Quickstart + 新公开导出与内部函数零泄漏校验） | 2 轮独立审查 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**（清零 P1-1/P1-4/P2-2） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**486 passed, 249 subtests passed**（`-W error::RuntimeWarning` 0 warnings；含 `test_v1_4_0_unified_model_error_handling.py`、`openai-responses` `strict:False` + `search_tools` 诊断回归与 6 层 AST DAG 守卫） | `.venv/bin/python scripts/check-package.py --mcp`：**OK**（`solaris_agent-1.4.0-py3-none-any.whl`, 155 entries, 8 prompts；`uv lock --check` 通过） | 2 轮独立审查 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**（清零 P1-1/P1-2/P1-4/P2-1/P2-2） |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets`：**510 passed**（250 unit + 260 integration）；`--all-features`：**512 passed**（252 unit + 260 integration，0 warnings；含 `v1_4_0_unified_model_error_handling.rs` 9 项集成、`openai-responses` `strict:false` + `search_tools` E2E 诊断回归与 `tokio::spawn` `Send` 证明） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-1.4.0.crate`, 240 entries, 8 prompts, 2 段 Quickstart + `default + preserve_order` 消费；已清理 `rust/target`） | 2 轮独立审查 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**（清零 P0-1/P1-2/P2-3） |
| **Go** (`>= 1.24.0`) | 全核心包 + `go/mcp` 通过 `GOWORK=off GOTOOLCHAIN=local go vet` 与 `go test -race -count=1`（含 `internal/runtime/errorpolicy`、`export_audit_test.go`、6 层 AST DAG、`v1_4_0_unified_model_error_handling_test.go` 与 `openai-responses` `strict:false` + `search_tools` 诊断回归） | `GOWORK=off` 下 `linux/amd64` + `windows/amd64` 跨平台编译通过；`python3 go/scripts/check-package.py --mcp`：**OK**（`v1.4.0` core+mcp） | 2 轮独立审查 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**（清零 P1-1/P1-2/P1-3/P1-4/P2-1/P2-4） |

## 2026-12-12 `v1.3.0` 工具与技能发现及准入分离四语言对齐（`tool-conversations@1.3.0`）

归档 [2026-12-12-separate-discovery-and-admission](../openspec/changes/archive/2026-12-12-separate-discovery-and-admission/verification.md)，以 1.x 行为收敛例外升级 **`tool-conversations@1.3.0`**（其余 11 项共同 Schema 不变，沿用 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7，现有 `1.0.0`–`1.2.0` 数据卷零迁移），经独立 `software-architect` 跨语言对抗审查与复审清零全部 `2 P1 / 2 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，根规格基线与四语言同步对齐正式发布至 **`1.3.0`**（对齐标签 `v1.3.0` / `go/v1.3.0` / `go/mcp/v1.3.0`）：覆盖 6,144 字节有界目录与单条 256 字节单行描述截断、贪心 `... and M more` 分组计数降级、平铺 LLM Provider 兼容 `search_tools` 参数 Schema、统一工具/技能纯排序与 `*` 通配符保序、精确准入与原子批量 `names` 选择、四语言实时重算有效延迟池、Go/Python `discovery` 卫生与 TypeScript/Python 共享 `extractSearchToolsAdmitted` 提取器（含 `1.0.0`–`1.2.0` 旧卷兼容回退）、Rust/Python `recall` 合成无工具对齐，及四语言统一 `<deferred_tools>`/`<tool_changes>` 指引。实测结果：TypeScript **536/536** + `npm run check` + `npm run test:package`（`1.3.0`, 298 entries）；Python **462 passed + 249 subtests** + `uv lock --check` + `solaris_agent-1.3.0-py3-none-any.whl`（default & `--mcp`, 154 entries）；Rust **493/495**（default / `--features mcp`）+ `solaris-agent-1.3.0.crate`（238 entries, `default + preserve_order`，已清理 `rust/target`）；Go 核心 23 包 + `go/mcp` `-race`/`go vet`/双平台交叉编译 + `check-package.py --mcp`（`v1.3.0`）；`scripts/check-release.py --tag v1.3.0` 与五目录 `openspec validate --all --strict` 全通过。

## 2026-12-09 `v1.2.0` WatchStream 解耦、无损增量合并与两级有界配置四语言对齐

归档 [v1-2-0-watch-stream-decoupling-and-configuration](../openspec/changes/archive/2026-12-09-v1-2-0-watch-stream-decoupling-and-configuration/tasks.md)，兼容升级 **`session-service@1.2.0`**（其余 11 项共同 Schema 维持不变，`SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7 零迁移）：四语言同步落地订阅期 19 类事件过滤（`includeTypes`/`excludeTypes` 与统一 `snapshot` 过滤）、可选无损按对话流因果屏障 `delta` 合并（`coalesceDeltas`）、两级有界队列配置（`AgentServerOptions.watch` + `WatchOptions`，默认 `128` 条/`1 MiB`，硬边界 `[1, 16_384]` 条与 `[1 KiB, 64 MiB]`）、`ConversationHandle.watch` 齐平、TypeScript L5.0 `WatchHub` 抽离、Go 动态增长环与 `lastCommitSeq` 交付对齐及无锁 19 位 `activeTypeMask` 快路径，经独立 `software-architect` 对抗审查与复审清零全部 `3 P1 / 3 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，根规格基线与四语言同步对齐正式发布至 **`1.2.0`**（对齐标签 `v1.2.0` / `go/v1.2.0` / `go/mcp/v1.2.0`）：

| 语言 | 原生测试与静态守卫 | 源码外消费与跨平台验证 | 独立审查与同步状态 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**530/530 通过**（0 向上/0 SCC；含 `v1-2-0-watch-decoupling-and-config.test.ts` 16 项对抗与审查回归） | `npm run test:package`：**PASS**（`1.2.0`, 298 entries, 8 prompts, 4 段 README strict TS Quickstart + 新公开导出与 `WatchHub` 私有隔离校验） | 独立复审 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**（清零 `lastPublishedConvState` 过期缓存、`sequence` 校验/单调、三态 `turnId` 与 `WatchHub.closed`） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**459 passed, 249 subtests passed**（核心 `dependencies = []`，0 向上/0 SCC；含 `test_v1_2_0_watch_decoupling_and_config.py` 14 项对抗测试） | `.venv/bin/python scripts/check-package.py` & `--mcp`：**OK**（`solaris_agent-1.2.0-py3-none-any.whl`, 153 entries, 8 prompts + 新 watch API 消费校验；`uv lock --check` 通过） | 独立复审 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**（清零三态 `turnId` 与 `conversation_id=""` `404` 兼容对齐） |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --no-default-features`：**488 passed**；`--locked --all-targets`：**488 passed**；`--all-features`：**490 passed**（0 warnings、`llm/` & `observation/` 0 `unsafe`；含 `v1_2_0_watch_decoupling_and_config.rs` 14 项集成与 5 项单元测试） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-1.2.0.crate`, 237 entries, 8 prompts, 2 段 README Quickstart + `default + preserve_order` 消费验证；已清理 `rust/target`） | 独立审查首轮 **APPROVED (`0 P0 / 0 P1 / 0 P2`)** |
| **Go** (`>= 1.24.0`) | 全 23 核心包 + `go/mcp` 通过 `go test -race -count=1`、`go vet`、`export_audit_test.go`（零句柄泄漏）、6 层 AST DAG 守卫、`v1_2_0_watch_decoupling_test.go` 全部 14 场景并发 `-race` 与动态增长环单元测试 | `GOWORK=off` 下 `linux/amd64` + `windows/amd64` 跨平台编译通过；`python3 go/scripts/check-package.py --mcp` 通过（`v1.2.0`，含 v1.2.0 公开常量、`WatchServerOptions`、`WatchOptions` 与 `ConversationHandle.Watch` 冒烟） | 独立复审 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**（清零 `json.Number` 字节精确计量、`sequence` 单调、三态 `turnId` / `commitSeq: nil` 与 `check-package.py` 冒烟） |

## 2026-12-07 `v1.1.0` 上游错误诊断持久化透传、原生 Go SDK 齐平与四语言对齐

归档 [v1-1-0-upstream-error-diagnostics-and-overflow-parity](../openspec/changes/archive/2026-12-07-v1-1-0-upstream-error-diagnostics-and-overflow-parity/tasks.md)，兼容升级 **`session-service@1.1.0`** 与 **`model-catalog@1.1.0`**（其余 10 项共同 Schema 维持 `@1.0.0`，沿用 `SESSION_SCHEMA_VERSION = 7`）：四语言统一在 HTTP 非 2xx（除 407）、2xx 非 SSE 与 SSE 错误帧提取 `status?` 与 `upstream.{type?, code?, message?}`（按 UTF-8 码点边界截断至 `<= 4096` 字节、不做 SDK 侧脱敏改写，经 `publicDiagnostics` 一致持久化进 `attempt`/`turn`、`WatchStream`、`turns()` 与 `SessionInspector.turns()`），并在 `GENERIC_OVERFLOW_ERROR_TYPES` 增补 `"invalid_request"`（大小写无关 + 拒绝非 `400`/`413` 数值 `code`）；同期纳入原生 Go 1.24.0 SDK（3 轮独立审查 `APPROVED` + 8 + 83 项专项/深度审计清零）及四语言 `v1.0.0` 审查 12 项清零，根规格基线与四语言同步对齐至 **`1.1.0`**（拟定多模块标签 `v1.1.0` / `go/v1.1.0` / `go/mcp/v1.1.0`）：

| 语言 | 原生测试与静态守卫 | 源码外消费与跨平台验证 | 独立审查与同步状态 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**514/514 通过**（0 向上/0 SCC；含 `v1-0-0-review-regressions.test.ts`、`v1-1-0-upstream-error-diagnostics.test.ts` 与 `v1-1-0-review-fixes.test.ts`） | `npm run test:package`：**PASS**（`1.1.0`, 298 entries, 8 prompts, 4 段包内+根 README strict TS Quickstart 编译 + ESM/TS 消费验证） | 承继 `v1.0.0` **APPROVED**，清零 `v1.0.0` 审查与 `v1.1.0` 发布前独立审查全部适用项 |
| **Python** | `.venv/bin/python -m pytest -q tests`：**445 passed, 249 subtests passed**（核心 `dependencies = []`，0 向上/0 SCC；含 `test_v1_0_0_review_regressions.py`、`test_v1_1_0_upstream_error_diagnostics.py` 与 `test_v1_1_0_review_fixes.py`） | `.venv/bin/python scripts/check-package.py` & `--mcp`：**OK**（`solaris_agent-1.1.0-py3-none-any.whl`, 153 entries, 8 prompts + 中英 README Quickstart 校验；`uv lock --check` 通过） | 承继 `v1.0.0` **APPROVED**，清零 `v1.0.0` 审查与 `v1.1.0` 发布前独立审查全部适用项 |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --no-default-features`：**469 passed**；`--locked --all-targets`：**469 passed**；`--all-features`：**471 passed**（0 warnings、`llm/` 0 `unsafe`、0 向上/0 SCC；含 `v1_0_0_review_regressions.rs`、`v1_1_0_upstream_error_diagnostics.rs` 与 `v1_1_0_review_fixes.rs`） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-1.1.0.crate`, 236 entries, 8 prompts, 2 段中英 README Quickstart `-D warnings` 编译 + `default + preserve_order` 消费验证；已清理 `rust/target`） | 承继 `v1.0.0` **APPROVED**，清零 `v1.0.0` 审查与 `v1.1.0` 发布前独立审查全部适用项（含跨语言补齐 `active` HITL 恢复与技能移除幂等重放） |
| **Go** (`>= 1.24.0`) | 全部核心模块包与 `go/mcp` 通过 `go test -race -count=1`、`go vet`、`staticcheck`（0 findings）、`go/types` 导出审计（11 不透明句柄、零遗留别名）、6 层 AST DAG 守卫、真实子进程 `SIGKILL` 与多进程 `lockScope: "session"`、G1–G3 / P1–P3、三协议 `httptest`、`d5e01f2d` 专项 + 四分区深度审计 83 项回归、`v1.1.0` 上游诊断/溢出全套回归及 `v1.1.0` 发布前独立审查全部 7 项回归（含取消安全 `Close(ctx)`） | `GOWORK=off` 下 `linux/amd64` + `windows/amd64` 跨平台编译通过；`python3 go/scripts/check-package.py --mcp` 通过（`v1.1.0`，核心零 MCP 隔离 + 6 项负向冻结断言 + 2 段中英 README Quickstart `go vet`/`go build` + `go/mcp` stdio 往返） | 3 轮独立 `software-architect` 审查 **APPROVED (`0 P0 / 0 P1 / 0 P2`)** + 深度审计与 `v1.1.0` 发布前独立审查全部清零 |

## 2026-12-05 1.0.0 正式稳定主版本发布准备（GA 候选：12 项共同 Schema 晋升 1.0.0 与全量文档体系重构）

在 `v0.20.0` 三语言全部达成独立架构师 **`APPROVED (0 P0 / 0 P1 / 0 P2)`** 的基础上，按 [multilanguage-sdk](../openspec/specs/multilanguage-sdk/spec.md) 稳定主版本合同将整体版本、TypeScript / Python / Rust 三个语言包及锁文件、以及全部 12 项跨语言共同 Schema 统一晋升至 **`1.0.0`**（零公开 API 破坏、零新增第三方依赖、`SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7 按位兼容 `v0.19.0` / `v0.20.0` 卷），同时围绕「作为通用 Agent 运行时底座，任意模式的 Agent 都可以基于 Solaris 构建」核心理念全面重构根 `README.md`、三语言随包 README 及全套手册/设计/规格文档，并在 `1.0.0` 产物基线上重跑全量发布门禁（`check-release.py --tag v1.0.0`、四目录 `openspec validate --all --strict` 17/17 及三语言测试与源码外打包消费验证）：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 架构与稳定化状态 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**494/494 通过**（140 文件 0 向上/0 SCC） | `npm run test:package`：**PASS**（`1.0.0`, 297 entries, 8 prompts，ESM + 严格 TS 负向与导出零泄漏校验） | 承继 `v0.20.0` 独立审查 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**，零代码语义漂移 |
| **Python** | `.venv/bin/python -m pytest -q tests`：**420 passed, 249 subtests passed**（核心 `dependencies = []`，133 模块 0 向上/0 SCC/L1 零 I/O） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-1.0.0-py3-none-any.whl`, 153 entries, 8 prompts；`uv lock --check` 通过） | 承继 `v0.20.0` 独立审查 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**，零代码语义漂移 |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --no-default-features`：**452 passed**；`--locked --all-targets`：**452 passed, 0 warnings**；`--all-features`：**454 passed, 0 warnings**（`rust/src/llm/` `0` `unsafe`、0 SCC、0 新增 crate） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-1.0.0.crate`, 233 entries, 8 prompts，`default + preserve_order` 双模式 + 全 7 项负向冻结编译校验；已清理 `rust/target`） | 承继 `v0.20.0` 独立审查 **APPROVED (`0 P0 / 0 P1 / 0 P2`)**，零代码语义漂移 |

## 2026-12-05 Pre-1.0 公开 API 冻结、跨语言边界收口、结构重构与全量文档刷新（v0.20.0 三语言齐平归档）

[v0-20-0-pre-1-0-api-freeze-and-structural-refactor](../openspec/changes/archive/2026-12-05-v0-20-0-pre-1-0-api-freeze-and-structural-refactor/tasks.md) 在正式编码前经独立 `software-architect` 2 轮对抗规格审查清零全部 `3 P0 / 5 P1 / 2 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，随后在 TypeScript、Python、Rust 三套原生 SDK 同步落地四大支柱（零新增业务功能、零新增第三方依赖、沿用 `SESSION_SCHEMA_VERSION = 7` 与按位稳定 `implementationHash` v7 兼容 `v0.19.0` 卷）：（1）Pillar 1 五项 Pre-1.0 公开 API 冻结（零旧名别名）：`terminate()` / `conversation_terminate` 四动词生命周期契约（移除 `ConversationHandle.close()` 与 TS `cancel({ closeConversation: true })`）、`postToInbox()` / `post_to_inbox()`、`session.resume(id?)` 前台缺省 + 单锁整批原子 `session.resumeAll()`（修复 TS `meta.maxSessionTokens` 三态语义）、`maxOpenChildren` / `409 max-open-children`（补齐 Python/Rust `reparent` `details.limit`）、统一五动词 `ConversationHandle`（移除 TS `conv.followUp()`、补齐 Rust `steer`/`steer_message`/`interrupt`）与 Rust `EffortOverride::Unspecified` / `MaxOutputTokensOverride::Unspecified`；（2）Pillar 2 跨语言边界收口与 3 项消费端黄金冻结验收（G1/G2/G3）：宿主 `configure()` 结构化回执、`idle` 严格持久化 FIFO 与非活跃态零排队绑定泄漏、零轮询 `whenIdle()` / `conv.whenIdle()` 覆盖按 `cid` 追踪的在途 `sideband`/`probe` + `compactor`（含 Rust RAII `Drop` 守卫、Python `asyncio.shield` 与三语言 unwinding `paused` driver 静默等待及并发 `session.close()` 唤醒）、Python 私有化 `Session._journal` & 保留 callable 深拷贝目录、TS `server.profiles()` `503 server-closed` + 深冻结、Rust `AgentServer::profiles()` / `is_closed()` 与 `REASONING_EFFORTS`；（3）Pillar 3 结构重构：O(本轮委派) 索引查询（TS 侧车 v7 `journal-dense-v7`、Python/Rust 内存 `active_delegations_by_turn`）与全热路径 `loadDelegations` 零历史已结案委派 `pread`、L2/L4 校准策略解耦、协议感知 L2 `llm/estimate`（统一剥离活图 `parts`、0 反向依赖）、Python L1->L4 模块归位（`mcp_client.py`/`mcp_tool.py`/`image_artifact.py`）与三语言全部超大单体文件优雅拆解；（4）Pillar 4 全量刷新 `docs/manual/` 10 篇手册、`docs/design/` 23 篇现行架构文档、`docs/README.md` 与 `openspec/README.md`，并清理临时审查文档 `docs/reviews/v0.17.0-v0.18.0-module-boundaries-and-public-api.md`。三语言实现各经独立架构师 2–3 轮深度对抗审查与跨语言横向排雷全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**494/494 通过**（140 文件 0 向上/0 SCC；含 `v0-20-0-pre-1-0-api-freeze.test.ts` 全套 G1/G2/G3、Pillar 2/3 与 unwinding `paused` driver 回归） | `npm run test:package`：**PASS**（`0.20.0`, 297 entries, 8 prompts，ESM + 严格 TS `@ts-expect-error` 负向与导出零泄漏校验） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，清零 2 P1 / 4 P2 + 3 项横向加固） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**420 passed, 249 subtests passed**（核心 `dependencies = []`、133 模块 0 向上/0 SCC/L1 零 I/O；含 `test_v0_20_0_pre_1_0_api_freeze.py` G1/G2/G3 与 `asyncio.shield` 回归） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.20.0-py3-none-any.whl`, 153 entries, 8 prompts；`uv lock --check` 通过） | 3 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，清零首轮 1 P1 / 3 P2 + 横向加固与二轮 `asyncio.shield` 1 P1 / 1 P2） |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --no-default-features`：**452 passed**；`--locked --all-targets`：**452 passed, 0 warnings**；`--all-features`：**454 passed, 0 warnings**（`rust/src/llm/` `0` `unsafe`、`0` `surface -> storage`、`0` SCC、`0` 新增 crate） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.20.0.crate`, 233 entries, 8 prompts，`default + preserve_order` 双模式消费 + 全 7 项负向冻结编译校验通过；已清理 `rust/target`） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，清零 1 P1 / 3 P2 + 非活跃态 Joint Preflight 横向加固） |

## 2026-12-05 Schema v7 架构收口：原生 `role: "event"`、委派专属轮、跨语言对齐、全局模型默认回落与发布前精修（v0.19.0 三语言齐平归档）

[v0-19-0-schema-v7-native-events-and-delegated-turns](../openspec/changes/archive/2026-12-05-v0-19-0-schema-v7-native-events-and-delegated-turns/tasks.md) 在正式编码前经独立 `software-architect` 多轮对抗规格审查清零全部发现获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，随后在 TypeScript、Python、Rust 三套原生 SDK 同步落地四大支柱与基于两轮独立全局架构/API 审计的发布前精修包：（1）Pillar 1 升级 `SESSION_SCHEMA_VERSION = 7`、`implementationHash` v7、派生索引（TS v6 / Py & Rust v9），以 12 类封闭规范原生 `role: "event"`（9 类持久化白名单 + 3 类瞬态事件）全面取代 `synthetic: true` 合成工具对，落地 `SidebandCommit.recordEvent`（严拒 `createdAt` 与未知键）、`stagedEvents` 全退出物化（`idle => stagedEvents=[]`）、原子 `ContextUnit` `"event"` 单元与精简三协议 `llm/projection`（统一 `mergeEventText` 与 Anthropic `lastPureUserIdx` 独立事件规则）；（2）Pillar 2 分离监督树与委派等待，落地 `delegation:<callRef>` 与第 8 内置工具 `conversation_delegate`（`1 delegation = 1 dedicated Turn`、精确 `targetId` 不 `.trim()`、FIFO 专属轮排队、多跳附件自动挂载 `read_artifact`）、`conversation_spawn(prompt?)` 单批原子落盘、`ObserveItem.lastTurnId` + `observe(wait=true)` 唤醒 + `acceptsSend` 关闭屏障对齐、`CompletionGate` Step ②（4 级唯一优先级、`delegation_settled`、QNX 迟到隔离、POSIX `WUNTRACED` 暂停与选择性委派队列回收、POSIX `SIGTTIN` 路径作用域传递 HITL 冻表、OTP `DOWN`、`interrupt(reclaimQueuedInputs)`）及固定锁序 `commitMutex -> waitGraph` 精确 `activeDelegation` 无环等待图；（3）Pillar 3 三语言全面齐平 `usage-statistics@0.4.0`（含 7 字段 `cache`、`scope`/`purpose`/`incompleteAttempts`、`503 usage-overflow` 与真 Unicode 标量码点排序）、`maxSessionTokens` 确认下界（含 Rust `update_limits({"maxSessionTokens": null})`）+ 5 态 `resume()`/`429` 预检及统一 `effectUncertain` 与 HTTP 状态码矩阵；（4）Pillar 4 与发布前精修：新增 O(1) 缓存防突变隔离只读 `server.modelDefaults()`（`fallbackEffort` 零旧名别名，不改变单档模型无默认时出生省略 `effort` 的规则）与开放式 `bindingFallback`（默认 `'fallback'` / `'strict'` / 自定义同步回调，严格区分在线 `surface_update`/`execution`［含活态 `forkSession`］与真冷开 `open` 相位）、`<= 512 KiB` 可恢复分批关闭与持久化 `subtree-close:<targetId>` 意图屏障（含嵌套遗留意图与 Batch-1 残余全量结算、`whenIdle` 防挂起、`rewind` 分支作用域清理、`recover()` 绝不误伤 `ephemeral` 父节点遗留 `persistent` 子对话）、零正文紧凑取消墓碑、OpenAI `strict: true` `COMPACTION_PLAN_SCHEMA` 与最长前缀预算拟合 `[u_1..u_k]`、严格 O(1) 单调确认输入校准、省略 `Profile.context.compaction` 禁用自动压缩、收紧 `isContextOverflow`、单对话 `ConversationHandle.whenIdle()` 及三语言架构与公开导出卫生收口（消除 Rust `runtime/` 3 模块 SCC 与 `surface -> storage` 边）。三语言核心实现与发布前精修增量均经独立架构师多轮对抗审查及跨语言横向排雷全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**486/486 通过**（127 文件 0 向上/0 SCC；含 `v0-19-0-*.test.ts` 全四支柱 + 精修与跨语言回归） | `npm run test:package`：**PASS**（`0.19.0`, 271 entries, 8 prompts，ESM + 严格 TS `@ts-expect-error` 负向与导出零泄漏校验） | 核心 2 轮 + 发布前精修 2 轮全部 **APPROVED**（`0 P0 / 0 P1 / 0 P2`） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**407 passed, 249 subtests passed**（核心 `dependencies = []`、0 向上/0 SCC；含 `test_v0_19_0_*.py` 54 项全四支柱与审查回归） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.19.0-py3-none-any.whl`, 141 entries, 8 prompts；`uv lock --check` 通过） | 核心 3 轮 + 发布前精修 2 轮全部 **APPROVED**（`0 P0 / 0 P1 / 0 P2`） |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --no-default-features`：**440 passed**；`--locked --all-targets`：**440 passed, 0 warnings**；`--all-features`：**442 passed, 0 warnings**（`rust/src/llm/` `0` `unsafe`、`0` `surface -> storage`、`0` SCC、`0` 新增 crate） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.19.0.crate`, 209 entries, 8 prompts，`default + preserve_order` 双模式消费通过；已清理 `rust/target`） | 核心 3 轮 + 发布前精修 2 轮全部 **APPROVED**（`0 P0 / 0 P1 / 0 P2`） |

## 2026-12-04 子对话模型/推理强度全生命周期控制、跨协议热切上下文加固、1M 长上下文压缩闭环与 `updateSurface` 活跃分支收窄（v0.18.0 三语言齐平归档）

[v0-18-0-model-lifecycle-cross-protocol-and-compaction](../openspec/changes/archive/2026-12-04-v0-18-0-model-lifecycle-cross-protocol-and-compaction/tasks.md) 在正式编码前经独立 `software-architect` 2 轮对抗规格审查清零全部 `4 P0 / 7 P1 / 4 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，随后在 TypeScript、Python、Rust 三套原生 SDK 同步落地五大支柱：（1）Pillar 1 统一出生绑定解析 `resolveInitialBinding` 与三语言运行期/观察层 `resolveEffectiveEffort` 单源真相（修复非默认模型出生 `defaultEffort`/`maxOutputTokens` 潜伏缺陷与 Python `snapshot.py` 误校验 `allowed`/`compaction.model`，统一 `reasoningEfforts` 缺省 `[]` 及错误码/详情 `allowedModels`/`supportedEfforts`/`invalid-sampling`）、扩展 `CreateConversationOptions`/`conversation_spawn`/`resolveSpawn`/`conversation_observe`、`wait_for_round` 收紧为 `hasInterruptiveBoundary() || wakeableInbox`、新增不唤醒 `paused`/零幽灵轮/双表面校验 `conversations.configure()` 与受控可选第 7 内置工具 `conversation_configure`（`Profile.delegation.allowConfigure` 默认 `false`）以及第 18 类 WatchEvent `conversation_binding`（含 `snapshot` 补齐 `model`/`effort?`）；（2）Pillar 2 真实助手持久化可选 `modelBindingHash`、`ModelPayload` 透传 `(activeModelKey, activeModelBindingHash)` 给三协议与 `estimateInputTokens`、全三协议（含 `chat-completions`）统一 `isSameOriginModel` 门控与空助手步跳过、共享 L2 `llm/projection` 四步固定管线序新增确定性 `buildProtocolToolIdMap`（仅扫描真实非合成 ID，快路径零改名）与 `sanitizeWireToolArguments`、以及 `BoundaryCommit` 同轮实际换路由单次非授权 `route_handoff` 边界；（3）Pillar 3 `Profile.context.compaction.{maxOutputTokens, effort}` 与手动 `compact()` 扩展及前置严检抢占、移除 `4096` 硬锁与压缩盲目继承主对话 `effort`、收紧零散文 `isContextOverflow`（含 2xx 非 SSE 与防限流/`max_tokens` 误伤）、统一发送前 `400 context-overflow` 门卫与主采样上游溢出单次 `BlockingCompact` 全新 `request:<newRef>` 重发、封闭 `compaction_settled` 诊断（含 `stop-length` 优先归因与 `no-units`），以及 `request:<ref>` 持久化原始未校准 `estimatedInputTokens`/`modelBindingHash` + 侧车索引递进（TS v5 / Py & Rust v8）实现暖冷等价、分支隔离、压缩重置的 O(1) 同路由向上输入校准；（4）Pillar 4 `updateSurface` 收窄至活跃分支 + 活跃排队 `pending-directive` + `pendingSpawn`（O(1) `surfaceShrunk` 快路径）与三语言统一 `Session.rewind()` `ensureCompatible()` + 目标分支完整性/漂移门禁（统一 `409 implementation-incompatible`）；（5）Pillar 5 根 `session-service`/`timeline-branches` 去实现细节化及滞后规格/文档清零（含禁止异构语言 SDK 共用可写 `dataDir` 警示）。三语言实现各经独立架构师 2–3 轮深度对抗审查与跨语言横向排雷全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**466/466 通过**（含 `v0-18-0-*.test.ts` 全套 13 项对抗与审查回归） | `npm run test:package`：**PASS**（`0.18.0`, 263 entries, 8 prompts，ESM + 严格 TS 源码外校验） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，清零 2 P1 / 2 P2） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**353 passed, 249 subtests passed**（核心 `dependencies = []`；含 `test_v0_18_0.py` 全套 23 项对抗与审查回归） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.18.0-py3-none-any.whl`, 137 entries, 8 prompts；`uv lock --check` 通过） | 3 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，清零 2 P1 / 3 P2 + 跨语言单源 `resolve_effective_effort` 收口） |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --no-default-features`：**403 passed**（含 `--lib` 225）；`--locked --all-targets`：**403 passed, 0 warnings**；`--all-features`：**405 passed, 0 warnings**（`rust/src/llm/` `0` `unsafe`，`0` 新增 crate，含 `v0_18_0_*.rs` 12 项集成与审查回归） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.18.0.crate`, 203 entries, 8 prompts，`default + preserve_order` 双模式消费通过；已清理 `rust/target`） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，清零 1 P1 / 3 P2） |

## 2026-12-04 全三协议合成消息线层投影、内置 `conversation_close`、收敛式子树关闭、根存活不变量与 Rust `reqwest` TLS 特性门控（v0.17.0 三语言齐平归档）

[v0-17-0-wire-projection-and-conversation-close](../openspec/changes/archive/2026-12-04-v0-17-0-wire-projection-and-conversation-close/tasks.md) 在正式编码前经独立 `software-architect` 3 轮对抗规格审查清零全部 `4 P0 / 5 P1 / 2 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，随后在 TypeScript、Python、Rust 三套原生 SDK 同步落地：（1）Pillar 1 共享 L2 `llm/projection` 模块与全三协议合成工具对/Layer 7 线层投影（无条件剥离 Layer 7、单次消费 `synthetic_calls` + 非合成助手清除防 ID 劫持、Chat `pushChatAssistant` 合并相邻无工具助手且绝不对合成消息发 `reasoning_content`、Anthropic `lastPureUserIdx` + `[Conversation context]` 垫片对齐、Responses 双分支孤立 `encrypted_content` 守卫与 `pushUserParts`、统一 `liveImagePart` 与 `estimateInputTokens`）；（2）Pillar 2 新增第 6 个内置委派工具 `conversation_close`（`RESERVED_TOOL_NAMES`/`COLLABORATION_TOOL_NAMES`、严格 `additionalProperties: false` 与不 `.trim()` 返回 `400 invalid-arguments`）、3 档单调粘性挂载（`delegation != None && (canSpawn || hasAnyDescendants)`，纯叶节点零泄露）与同源 Layer 4a 提示词、`acceptsSend`/`closedAt`、纯结构化 `target-closed` 与能力感知有界回执；建立根对话存活不变量（持久化 `session:meta.rootConversationId = "main"` + 兼容旧盘面 `?? "main"`、拒收 `ephemeral` 根返 `400 invalid-input`、`409 cannot-close-root`、全路径前台回归根对话）与三语言统一收敛式子树关闭（引用计数 `closingConversations` 屏障覆盖全写/协调/交互/侧带/恢复/时间线路径、全子树驱动与压缩静默、仅结算 `turn|compaction|recall` 孤儿 `pending` `attempt:*`、取消排队指令与 `inbox:*`、清空 `stagedBackfills`、停止 detached 后台任务、补齐 `ephemeral` 自动关闭终态与 TS `conversations.close()`/`cancel()` 语义）；（3）Pillar 3 修复 Rust `Cargo.toml` 将 `rustls-no-provider` 独立为 opt-in feature，保障 `--no-default-features` 零 panic 同时支持下游自行注入 `ring`。三语言实现各经独立架构师 2–3 轮深度对抗审查全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**453/453 通过**（含 `v0-17-0-wire-projection.test.ts` 与 `v0-17-0-conversation-close-and-mounting.test.ts` 16 项对抗与竞态回归） | `npm run test:package`：**PASS**（`0.17.0`, 261 entries, 8 prompts，ESM + 严格 TS 校验 `conversations.close()`、`409 cannot-close-root` 与 `conversation_close`） | 3 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，Pillar 1 零缺陷，清零 Pillar 2 2 P0 / 4 P1 / 2 P2） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**330 passed, 249 subtests passed**（核心 `dependencies = []`；含 `test_v0_17_0_wire_projection.py` 与 `test_v0_17_0_conversation_close_and_governance.py` 全套对抗回归） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.17.0-py3-none-any.whl`, 136 entries, 8 prompts；`uv lock --check` 通过） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，Pillar 1 零缺陷，清零 Pillar 2 2 P1 / 3 P2，0 向上/0 SCC） |
| **Rust** | `cargo test --no-default-features --lib`：**225 passed** + `--test v0_17_0_*`：**18 passed**（零 panic）；`RUSTFLAGS="-D warnings" cargo test --locked --all-targets`：**391 passed, 0 warnings**；`--all-features`：**393 passed, 0 warnings**（`rust/src/llm/` `0` `unsafe`，`0` 新增 crate） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.17.0.crate`, 200 entries, 8 prompts，`default + preserve_order` 双模式消费通过；已清理 `rust/target`） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，Pillar 1/3 零缺陷，清零 Pillar 2 3 P1 / 3 P2） |

## 2026-12-03 解耦式 L2 流式线协议架构、中转兼容 SSE 解码与封闭枚举 `invalid-stream` 诊断（v0.16.0 三语言齐平归档）

[v0-16-0-decoupled-tolerant-sse-streaming-and-diagnostics](../openspec/changes/archive/2026-12-03-v0-16-0-decoupled-tolerant-sse-streaming-and-diagnostics/tasks.md) 在正式编码前经独立 `software-architect` 2 轮对抗规格审查清零全部 `8 P0 / 6 P1 / 2 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，随后在 TypeScript、Python、Rust 三套原生 SDK 同步落地：（1）清洁解耦 L2 `llm/` 架构：抽出 100% 纯增量 HTML SSE §9.2.6 解析器 `sse`（零时钟/零 sink/零 HTTP/零 JSON，跨分片字节 0 UTF-8 BOM、完整 `\r\n`/`\n`/`\r`、UTF-8 字节级 `1 MiB` 帧上限、独立保活注释复位、裸 `data` 与 EOF 整行冲刷/半行截断精准区分）、宽容统一五维用量归一化 `usage`（可空子字段、`x_groq.usage`、缓存别名、`thinking_tokens`、安全整数上界）与共享线层 `wire`（HTTP `407` 快速拒绝、HTTP `429`/`503`/`529` `Retry-After`、Cloudflare `errors[0]`/`error[0]`/扁平 `type: "error"` 错误信封、幂等工具身份合并 `mergeToolIdentity`、8 KiB 子分片与 EOF 延迟 `result` 统一驱动），三协议彻底消除横向依赖并拆分为请求编码 + 纯同步流式状态机解码器 + 薄异步包装；（2）严格坚守纯 BYOK、零 Gemini 特例、无非流式 2xx JSON 回退边界，在三协议全面放行第三方中转网关合法兼容形态并修复全部三语言漂移与崩溃缺陷（Chat 可空增量/重复身份幂等/省略 `index`/`choice.message`/数组 `delta.content`/`delta.reasoning`/无 `[DONE]` 闭合/`toolChoice: "none"`；Responses 独立 `itemId`/`callId`、双层文本去重与 `matchedToolSlots` 防重复 `function_call` 折叠、延迟 `"\n\n"` 摘要分隔、非空 `arguments.delta` 切换、`.done`/`content_part.added` 回退、`status: "failed"`；Anthropic `data: [DONE]`/`ping`、未知 `content_block.type` 登记忽略、`tool_use` 专属 64 上限、非空 `input_json_delta` 切换、保留 `model_context_window_exceeded -> context-overflow` 与 `message_stop` 升序冲刷未闭合块）；（3）新增无散文封闭 16 枚举 `INVALID_STREAM_REASONS`，扩展 `publicDiagnostics('invalid-stream', details)` 互斥白名单（`{ status: 200..=299, code? }` vs `{ reason }`）并补齐三语言 L2 `attempt` 与 TS `turnDriver.ts` 全路径。三语言实现均经独立架构师 2–3 轮对抗审查及跨语言横向排雷达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**437/437 通过**（含 `v0-16-0-tolerant-sse-streaming-and-diagnostics.test.ts` S1–S7 全套纯解码器、真实 HTTP/SSE、`Session.turns()` 持久 `details.reason` 与 `sse.ts` 零导入/零横向耦合校验） | `npm run test:package`：**PASS**（`0.16.0`, 257 entries, 8 prompts，含 `INVALID_STREAM_REASONS`/`InvalidStreamReason` ESM + 严格 TS 源码外校验） | 3 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，清零 3 P2 + 跨语言 1 P1，0 向上/0 SCC） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**318 passed, 249 subtests passed**（核心 `dependencies = []`；`-W error` 下 `test_v0_16_0_tolerant_sse_streaming_and_diagnostics.py` 22 项 0 warnings） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.16.0-py3-none-any.whl`, 134 entries, 8 prompts；`uv lock --check` 通过） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，清零 5 P1 / 5 P2，0 向上/0 SCC） |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**366 passed（218 unit + 148 integration）, 0 failed（0 warnings）**；`--all-targets`：**364 passed（216 unit + 148 integration）, 0 failed（0 warnings）**（`rust/src/llm/` `0` `unsafe`，`sse.rs` 纯 `std`，`0` 新增 crate） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.16.0.crate`, 197 entries, 8 prompts，`default + preserve_order` 双模式消费通过；已清理 `rust/target`） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，清零 4 P1 / 3 P2，0 向上/0 SCC） |

## 2026-12-03 历史工具参数完整保真、Anthropic 非破坏回放加固与 10% 上下文自适应输出兜底（v0.15.0 三语言齐平归档）

[v0-15-0-tool-arguments-integrity-and-context-aware-output-limits](../openspec/changes/archive/2026-12-03-v0-15-0-tool-arguments-integrity-and-context-aware-output-limits/tasks.md) 在正式编码前经独立 `software-architect` 3 轮对抗规格审查清零全部 `4 P0 / 6 P1 / 3 P2` + `1 P0 / 2 P1 / 1 P2` 获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，随后在 TypeScript、Python、Rust 三套原生 SDK 同步落地：（1）P0 彻底移除 Python/Rust 历史 `toolCalls[].arguments` 4,096 字符硬切片，保留单调用 `<= 256 KiB` 序列化字节完整原样保真（避免模型 `edit`/`write` 自生成内容被截断），修复 Python/Rust `persist_raw_arguments` 按序列化字节 `> 65,536` 外置与 `\ud800` 孤立代理对净化，超限/超批次按实际 Commit 1 物理开销生成严格 `<= 8 KiB` 合法自描述 JSON 摘要（含 Tier-2 极简回退），三语言 `anthropic-messages` 统一采用严格有限 RFC 8259 JSON 解析（拒绝 `NaN`/`Infinity`/`1e999`）并以 `{"_raw": ...}`/`{"_value": ...}` 非破坏回放（无痛修复既有 v0.14.0 损坏会话）；（2）P1 将领域工具输出、`read_artifact`、`load_skill` 与 Python/Rust `recall_context` 升级为基于当前模型 `contextTokens` **10% 占比**（IEEE-754 `f64`，默认上界 `256 KiB`、缺省兜底 `64 KiB`、并行批次共享 `<= 384 KiB`、`toModelParts` 减半文本预算、`errorContent` 独立 `<= 8 KiB`）的自适应安全兜底，并在 `Profile.context` 新增可选 `toolOutputContextRatio`/`maxToolOutputBytes`（双入口校验、规范 `context` 描述符与零 `implementationHash` v6 漂移）；（3）全链路消除 `call.schedule.content` 冗余复制、落实 `PairReceipts`/延迟调度整行 `<= 768 KiB` 物理安全、`recovery` 精确 `schedule.delivered = true` 守卫（覆盖未配对与已临时 ACK 配对两类场景）以及 TS `requestBody` 透明外置（含首尝无 `result` 解码、热索引 `collectCodecRefs` 与 `fork.ts` 复制）。三语言实现均经独立架构师对抗审查达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**429/429 通过**（含 `v0-15-0-tool-args-and-context-output-limits.test.ts` T1–T5 + Review P1-1：实测三协议 16 KiB/200 KiB `write`/`edit` 保真、`requestBody` 10×120 KiB 外置重开分叉、`recovery` Pass 4b 回归与并发批次防 `413`） | `npm run test:package`：**PASS**（`0.15.0`, 253 entries, 8 prompts） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，118 文件 0 向上/0 SCC） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**296 passed, 249 subtests passed**（核心 `dependencies = []`；`-W error` 下 `test_v0_15_0_tool_args_and_context_output_limits.py` 10 项 0 warnings） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.15.0-py3-none-any.whl`, 131 entries, 8 prompts；`uv lock --check` 通过） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，112 模块 0 向上/0 SCC） |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**333 passed（202 unit + 131 integration）, 0 failed（0 warnings）**；`--all-targets`：**331 passed（200 unit + 131 integration）, 0 failed（0 warnings）**（`rust/src/llm/` `0` `unsafe`，`0` 新增 crate） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.15.0.crate`, 193 entries, 8 prompts，`default + preserve_order` 双模式消费通过；已清理 `rust/target`） | 首轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，0 向上/0 SCC） |

## 2026-12-03 单逻辑 Provider 多协议模型级可选接入覆写（v0.14.0 三语言齐平归档）

[v0-14-0-multi-protocol-provider-model-overrides](../openspec/changes/archive/2026-12-03-v0-14-0-multi-protocol-provider-model-overrides/tasks.md) 在正式编码前经独立 `software-architect` 对抗规格审查一次性获 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**，随后在 TypeScript、Python、Rust 三套原生 SDK 同步落地 `model-catalog@0.6.0` 单逻辑 Provider 多协议模型级可选接入覆写：`provider.models[]` 扩展 5 项可选 camelCase 传输覆写键（`type?`、`auth?`、`baseUrl?`、`endpoint?: { url?, query?, headers? }`、`outputLimitField?`，严格拒收显式 `null`/`None` 并按统一 9 步顺序返回精确 `400` 错误码，TS `validateModels` 单次读取免疫 TOCTOU）、幂等解析原语 `resolveEffectiveProvider`（保持逻辑 `provider.id` 不变，从返回副本 `models[]` 剥离 5 项覆写键保障 `validateProvider(eff)` 恒合法与自定义 `Protocol` 装饰器运行时改写保真，跨协议自动重置 `outputLimitField` 避免 `max_completion_tokens` 泄露，`baseUrl`/`endpoint.url` 跨层互换保留继承的 `query`/`headers`，允许 `endpoint: {}` 继承与 `headers: {}`/`query: {}` 显式清空，第 7 步仅检查 14 保留头 + `x-api-key` + 同对象重名、第 9 步对有效 `(effectiveAuth, effectiveHeaders)` 统一校验跨层 `auth.header` 冲突）、`modelBindingHash` 基于有效配置计算保持单协议按位零漂移（既有 v6 会话零 `409`、继承/内联等价、模型 B 修改隔离模型 A）、三语言 `surface/snapshot` 统一归一化顶层与模型级 `endpoint.headers`/`auth.header` 大小写（仅大小写重注册返 `changed: false`），以及 `turn`/`sideband`/`probe`/`compaction`/`recall` 全五类采样入口按有效 `credentialRef` 解析密钥、真实本地多协议路由器联调、轮内 `steer` 跨协议切换（含异源推理剥离与 Anthropic 无签名降级）、`conversation_spawn` 规范 `<providerId>/<modelId>` 路由与同 Provider 共享 `wireModelId` 无歧义派发。三语言实现均经独立架构师审查**首轮一次性达到 `APPROVED (0 P0 / 0 P1 / 0 P2)`**：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**423/423 通过**（含 `v0-14-0-multi-protocol-provider-overrides.test.ts` 5 组校验/哈希/表面/真实多协议路由器/装饰器保真与共享 `wireModelId` 对抗套件） | `npm run test:package`：**PASS**（`0.14.0`, 253 entries, 8 prompts，含多协议 Provider 与 `resolveEffectiveProvider` 源码外消费校验） | 首轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，118 文件 0 向上/0 SCC） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**286 passed, 249 subtests passed**（核心 `dependencies = []`；`-W error` 下 `test_v0_14_0_multi_protocol_provider_overrides.py` 6 组 0 warnings） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.14.0-py3-none-any.whl`, 131 entries, 8 prompts；`uv lock --check` 通过） | 首轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，112 模块 0 向上/0 SCC） |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**331 passed, 0 failed（0 warnings）**；`--all-targets`：**329 passed, 0 failed（0 warnings）**（`rust/src/llm/` `0` `unsafe`，`0` 新增 crate） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.14.0.crate`, 192 entries, 8 prompts，`default + preserve_order` 双模式消费通过；已清理 `rust/target`） | 首轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，0 向上/0 SCC） |

## 2026-12-03 可重试模型退避重试（`modelRetry` + `attempt_retry`）、结构化无散文 `details.transport`（默认零 `stderr`）与 `DefaultProtocol` 原生可选代理（v0.13.0 三语言齐平归档）

[v0-13-0-model-retry-and-transport-diagnostics](../openspec/changes/archive/2026-12-03-v0-13-0-model-retry-and-transport-diagnostics/tasks.md) 在正式编码前经独立 `software-architect` 多轮对抗规格审查（Pillars 1–4 清除 5 P0 / 7 P1 / 5 P2，Pillar 5 清除 3 P0 / 4 P1 / 3 P2，均获 `APPROVED: 0 P0 / 0 P1 / 0 P2`），随后在 TypeScript、Python、Rust 三套原生 SDK 同步落地 `Profile.limits.modelRetry`（默认 4 次尝试/等幅抖动退避、规范描述符归一化、排除 `implementationHash` v6 零 `409`、`updateLimits` 严拒未知/非标量键）、全五用途（`turn`/`sideband`/`probe`/`compaction`/`recall`）封闭 4 码步内退避重试（多尝试递增编号、部分 `usage` 保真、凭据轮换、`cancel > interrupt > turnDurationMs > stream-idle-timeout` 抢占优先级、0ms 睡眠抢占、Python `recovery.py` 孤儿 `pending` attempt 与 `turn-duration-exceeded` 修复、Rust `SidebandCancelGuard` 睡眠期解除武装与 `timeout(null)` 全链路收口）、零依赖 HTTP `Retry-After`（整数秒饱和 + 严格 RFC 7231 IMF-fixdate）、按码白名单 `publicDiagnostics` 净化无散文 `details.transport`/`incomplete-stream`/`stream-idle-timeout`/`rate-limit`/2xx `invalid-stream` 与**默认零 `stderr`**（清零 Rust `llm/` 全部 `unsafe`）、17 事件 `WatchStream`（新增 `attempt_retry`、对齐 `delta` 与 `turn_failed.details`、三语言 15 码读时 `modelRetryable` 投影与协议表一致测试），以及 **`DefaultProtocol` 原生可选代理配置**（默认直连 `none`/`no_proxy`，支持 `none`/`env`［请求期解析 + fail-closed］/`custom` 与三语言统一 `noProxy` 匹配器、UTF-8 Basic 认证脱敏、HTTPS `CONNECT` 零上游头泄露与零新增第三方依赖），沿用 `SESSION_SCHEMA_VERSION = 6` 与既有派生 `INDEX_VERSION` 不变。三语言实现各经独立架构师深度对抗审查及跨语言横向排雷全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**418/418 通过**（含 `v0-13-0-model-retry-and-transport-diagnostics.test.ts` 16 项对抗测试：真实子进程零 `stderr`、真实 HTTP 转发 / HTTPS `CONNECT` / TLS-in-TLS / IPv6 与独立 IP/DNS 证书验证） | `npm run test:package`：**PASS**（`0.13.0`, 253 entries, 8 prompts） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，118 文件 0 向上/0 SCC） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**280 passed, 249 subtests passed**（核心 `dependencies = []`；`-W error` 下 `test_v0_13_0_model_retry_and_transport_diagnostics.py` 22 项 0 warnings） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.13.0-py3-none-any.whl`, 131 entries, 8 prompts；`uv lock --check` 通过） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，112 模块 0 向上/0 SCC） |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**323 passed, 0 failed（0 warnings）**；`--all-targets`：**321 passed, 0 failed（0 warnings）**（`rust/src/llm/` `0` `unsafe`，`0` 新增 crate） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.13.0.crate`, 191 entries, 8 prompts，`default + preserve_order` 双模式消费通过；已清理 `rust/target`） | 3 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，0 向上/0 SCC） |

## 2026-12-03 观测面与 WatchHub 补全、binding-only `followUp` 语义收口与 Rust `Send` 加固（v0.12.0 三语言齐平归档）

[v0-12-0-observation-watch-and-followup-semantics](../openspec/changes/archive/2026-12-03-v0-12-0-observation-watch-and-followup-semantics/tasks.md) 在正式编码前经独立 `software-architect` 2 轮对抗规格审查清零全部 2 P0 / 5 P1 / 3 P2（`APPROVED: 0 P0 / 0 P1 / 0 P2`），随后在 TypeScript、Python、Rust 三套原生 SDK 同步落地 16 事件 `WatchStream`（新增步级实时 `usage` 事件并打通会计提交与 `AttemptObservation` 批次、对齐 TS `probe` 用途与 Py/Rs 协议 `finalFields`、增强 `tool` 事件含 `callId` / `<= 4096 B` 非标记内联 `rawArguments` / `schedule`、修复 Python 差量过滤并补齐 Rust `tool_progress.summary`）、`ToolFact` 默认元数据与按需验签 `includeArguments`（含顶层 `callId`、TS `schedule.delivered: true` 严格门控、三语言 `bytes > 65,536` 严格外置桩校验）、纯内存零盘读 `artifactSource` 与 `ArtifactSlice.source`（8 级跨语言确定性 CAS 决胜序）、binding-only `followUp`/`steer` 零幽灵轮次排空（含 TS 同步 `drainPromise`/`nextBinding` 修复、`paused` 预检隔离、竞态驱动队列清理、Rust 补齐 `wake: "always"` 排空与 `when_idle` 双漂移守卫）以及 Rust `Session::resume` `!Send`/死锁修复与全部 46 个公开 `async fn` 编译期 `Send` 静态守卫，沿用 `SESSION_SCHEMA_VERSION = 6` 与既有派生 `INDEX_VERSION` 不变。三语言实现各经 2 轮独立架构师代码审查及跨语言边界交叉验证全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**402/402 通过**（含 `v0-12-0-observation-watch-and-followup.test.ts` 全套 10 项对抗与审查回归） | `npm run test:package`：**PASS**（`0.12.0`, 247 entries, 8 prompts） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，115 文件 0 向上/0 SCC） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**258 passed, 249 subtests passed**（核心 `dependencies = []`，含 `test_v0_12_0_observation_watch_and_followup.py` 14 项对抗与审查回归） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.12.0-py3-none-any.whl`, 130 entries, 8 prompts；`uv lock --check` 通过） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，109 模块 0 向上/0 SCC） |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**304 passed, 0 failed（0 warnings）**；`--all-targets`：**302 passed, 0 failed（0 warnings）**（含全部 46 个公开 `async fn` 编译期 `Send` 校验与 `v0_12_0_observation_watch_and_followup.rs` 11 项集成测试，`0` 新增 crate） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.12.0.crate`, 189 entries, 8 prompts，`default + preserve_order` 双模式消费通过；已清理 `rust/target`） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，0 向上/0 SCC） |

## 2026-12-02 OpenAI Responses 无损 `reasoning_text` 回放、Layer 7 / `synthetic: true` 线层投影与三语言协议齐平补丁（v0.11.1）

针对 DeepSeek `/v1/responses` 等采用 `content[reasoning_text]` 通道且严格校验同轮次 `function_call` 必须配对 `reasoning` 的兼容网关（经 Grow v3 9 组线上实测探针验证，并经独立 `software-architect` 架构审视），三语言同步以补丁版本 `0.11.1`（沿用 `SESSION_SCHEMA_VERSION = 6`、零新增第三方依赖、12 项共同 Schema 维持 `0.11.0` 版本不变）落地：`reasoning` 块可选 `reasoningFormat`/`reasoningSummary`（严格非空/枚举校验与 L4+L2 同源 `<providerId>/<modelId>` 剥离）、按 `output_index` 的无损 `reasoning_text` 与 `summary_text` 入站/出站编解码（零回归官方 OpenAI `store: false` + `encrypted_content` 路径）、`openai-responses` 线层尾部 Layer 7 剥离折叠与全部 6 类非 Layer 7 `synthetic: true` 工具对的 `role: "user"` 投影（保留多模态 `input_image`，持久化日志不变）、Carbon D1–D8/D10 三语言齐平项（Python `reasoningId`、三语言 `include: ["reasoning.encrypted_content"]` 与 `effort: "none"`、Rust L2 同源检查/多 `output_index`/D6/D7/晚到调度图片保留、TS `tool_choice` 与 `response.completed` 回退、Python/Rust `fold_tool_history_to_text` 剥离 `reasoning`）以及三语言入站 SSE 空 `delta` 防误翻、单调 `nextOutputIndex` 槽位防碰撞与交错纯加密块保序。三语言实现各经 2–3 轮独立架构师代码审查与跨语言边界交叉验证全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**392/392 通过**（含 `v0-11-1-openai-responses-reasoning-and-synthetic.test.ts` 全套真实本地 HTTP SSE 对抗回归） | `npm run test:package`：**PASS**（`0.11.1`, 247 entries, 8 prompts） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，115 文件 0 向上/0 SCC） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**244 passed, 249 subtests passed**（核心 `dependencies = []`，含 `test_v0_11_1_openai_responses_reasoning_and_synthetic.py` 真实 `aiohttp` SSE 全套回归） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.11.1-py3-none-any.whl`, 130 entries, 8 prompts；`uv lock --check` 通过） | 3 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，111 模块 0 向上/0 SCC） |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**291 passed, 0 failed（0 warnings）**；`--all-targets`：**289 passed, 0 failed（0 warnings）**（`0` 新增 crate，含 `v0_11_1_openai_responses_reasoning_and_synthetic.rs` 7 项真实 SSE 集成测试） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.11.1.crate`, 188 entries, 8 prompts，`default + preserve_order` 双模式消费通过；已清理 `rust/target`） | 3 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，0 向上/0 SCC） |

## 2026-12-02 统一内存 `SkillLoader`、`Session.updateMetadata` 与只读轨迹闭环（v0.11.0 三语言齐平归档）

[v0-11-0-live-skill-loader-metadata-and-trajectory-reads](../openspec/changes/archive/2026-12-02-v0-11-0-live-skill-loader-metadata-and-trajectory-reads/tasks.md) 在正式编码前经独立 `software-architect` 3 轮对抗规格审查（全部 5 P0 / 6 P1 / 4 P2 / R2 3 项清零），随后在 TypeScript、Python、Rust 三套原生 SDK 同步落地统一内存 `SkillLoader`（多根加载、`staticSkills` 深拷贝、`transform`、只读枚举与严格 `SKILL_ID` 前缀校验、零依赖防抖目录与附属资源监控、合并单飞 `reload()`、重入快速失败 `409 reentrant-surface-update`、1-to-1 后置原子绑定与 `409 skill-loader-managed` 单一写入源、`503 loader-closed` 与关闭后冻结读，彻底消除 `.skill-blobs/`、`skills.json`、`refreshOpenSessionSkills` 与 `409 skill-in-use`，单会话目录恢复 100% 自包含且保留 `deleteSession` 遗留清理，新增第 15 类 `WatchStream` 事件 `skills_changed`）、`Session.updateMetadata` 原子合并更新（与 `Conversation.metadata` 严格隔离、对齐三语言 `Session.view()` / `rewind()` `forkNode` / `forkSession`）、完整只读轨迹闭环（`branches()`、`SessionInspector.turns()`、`turns`/`toolFacts` 全分支 `branchId` 与受控验签分片 `readArtifact()`，修复三语言内联 `<= 8 KiB` 图片 `sha256` 误索引，补齐 `preparedArtifactRef` 与预水合 `RequestMeta.resultBodyArtifactRef` 及零字段时间线区间会计请求可见性，强制递增派生 `INDEX_VERSION` 至 TS `4` / Py `7` / Rust `7`），沿用 `SESSION_SCHEMA_VERSION = 6` 并清理 Rust 2 条 `dead_code` 告警。三语言实现各经 2–3 轮独立架构师代码审查及跨语言边界交叉验证全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**386/386 通过**（含 `v0-11-0-live-skill-loader-metadata-and-trajectory-reads.test.ts` 全套对抗与审查回归） | `npm run test:package`：**PASS**（`0.11.0`, 247 entries, 8 prompts） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，115 文件 0 向上/0 SCC） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**235 passed, 249 subtests passed**（核心 `dependencies = []`，含 `test_v0_11_0_live_skill_loader_metadata_and_trajectory_reads.py` 10 项对抗套件 5× 零抖动） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.11.0-py3-none-any.whl`, 130 entries, 8 prompts） | 3 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，111 模块 0 向上/0 SCC） |
| **Rust** | `RUSTFLAGS="-D warnings" cargo test --locked --all-targets --all-features`：**276 passed, 0 failed（0 warnings）**；`--all-targets`：**274 passed, 0 failed（0 warnings）**（`0` 新增 crate） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.11.0.crate`, 187 entries, 8 prompts，`default + preserve_order` 双模式消费通过；已清理 `rust/target`） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，0 向上/0 SCC） |

## 2026-12-01 Rust `serde_json/preserve_order` 特性统一兼容补丁（v0.10.1）

针对 Grow v3 下游 Cargo workspace 启用 `serde_json/preserve_order`（使 `serde_json::Map` 变为 `IndexMap`）引发的 `journal_index::value_digest` 摘要漂移，Rust 在 L0 `util/json.rs` 引入递归按键排序 `canonical_json_bytes`/`canonical_json_string` 并统一替换全 crate 摘要、指纹与 CAS 附件序列化入口，同步核查确认 TS 与 Python 无同类问题；整体与三语言包统一递进补丁版 `0.10.1`（12 项共同 Schema 与 `SESSION_SCHEMA_VERSION = 6` 不变）。Rust 通过默认特性（`--all-features` **268/268**、默认 **266/266**，0 warnings）、临时 workspace 统一启用 `serde_json/preserve_order` 全量测试（**266/266**）及 `rust/scripts/check-package.py`（`default + preserve_order` 双模式 out-of-tree `.crate` 消费，185 entries），TS（`378/378` + `test:package`）与 Python（`225 passed + 249 subtests` + `check-package.py`）同步通过。

## 2026-12-01 O(working_set) 惰性前缀冷开、索引化分页与摘要读路径、非阻塞异步冷开与无锁只读检视（v0.10.0 三语言齐平归档）

[v0-10-0-lazy-session-open-and-indexed-reads](../openspec/changes/archive/2026-12-01-v0-10-0-lazy-session-open-and-indexed-reads/tasks.md) 在正式编码前经独立 `software-architect` 2 轮对抗规格审查（全部 5 P0 / 8 P1 / 4 P2 清零），随后在 TypeScript、Python、Rust 三套原生 SDK 同步落地 O(working_set) 惰性前缀冷开与可重算 v6 派生索引（沿用 `SESSION_SCHEMA_VERSION = 6`、零新增第三方依赖、`manifest.summary`、有序 `ids`、四类逻辑二级元数据、保留最近 2 代索引、浅结果水合 `readRequestResult`、钉死复用只读句柄 + `snapshotLimitOffset`、统一 `SecondaryMetaIndex`、Overlay 零全表拷贝提交、`DigestDrift` 自动回退与 `.idx` 自愈，Rust 消除整文件 `fs::read` / `panic!` / `unsafe`）、三处一致索引化读原语（`messagesPage` 四模式字节上限无洞分页、`toolFactsByRefs` 批量元数据与 `includeValues` 严检、`messageSummaries` 零正文 `pread` 摘要，同步对齐 `listSafePoints` 返 `404 branch-not-found`）、全热路径接入 `SecondaryMetaIndex`（开放态 `deleteSession` 跳过冗余索引刷盘）、非阻塞异步 `openSession`/`forkSession`/冷 `deleteSession` 与取消零泄漏、容错无锁 `listSessionSummaries()` 以及 100% 无锁只读 `inspectSession(sessionId)`。三语言实现各经 2–3 轮独立架构师代码审查及跨语言边界交叉验证全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**378/378 通过**（含 `v0-10-0-lazy-open-and-indexed-reads.test.ts` 18 项性能契约、取消竞态、漂移自愈与无锁检视对抗测试） | `npm run test:package`：**PASS**（`0.10.0`, 243 entries, 8 prompts） | 3 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，113 文件 0 向上/0 SCC） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**225 passed, 249 subtests passed**（核心 `dependencies = []`，含 `test_v0_10_0_lazy_open_and_indexed_reads.py` 20 项对抗与取消回归） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.10.0-py3-none-any.whl`, 129 entries, 8 prompts） | 3 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，110 模块 0 向上/0 SCC） |
| **Rust** | `cargo test --locked --all-targets --all-features`：**266 passed, 0 failed**（`0` warnings）；`--all-targets`：**264 passed, 0 failed**（`0` warnings，`0` 新增 crate，`0` `unsafe`/`panic!` 读路径） | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.10.0.crate`, 184 entries, 8 prompts，全量 v0.10.0 公开 API 源码外验证；已清理 `rust/target`） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，0 向上/0 SCC） |

## 2026-12-01 独立 Agent Skills 解析器、卷级 CAS 技能库、统一 `resolveSpawn`、保 KV Cache `load_skill`、统一 `read_artifact` 与结构化实现指纹（v0.9.0 三语言齐平归档）

[v0-9-0-agent-skills-and-spawn-resolution](../openspec/changes/archive/2026-12-01-v0-9-0-agent-skills-and-spawn-resolution/tasks.md) 在正式编码前经独立 `software-architect` 2 轮对抗规格审查（全部 5 P0 / 6 P1 / 4 P2 / R2-P1 清零），随后在 TypeScript、Python、Rust 三套原生 SDK 同步落地零依赖 `agentskills.io` 磁盘发现解析器（`discoverSkills`/`parseSkillDir`/`parseSkillMarkdown`）、服务器级 `HostSurface.skills` + 卷级无锁 CAS `.skill-blobs/<sha256>.md` + 轻量 `skills.json` v2、移除 `resolveSpawnMetadata` 并落地两阶段统一 `resolveSpawn` + `inheritSkills` 与三入口对称 `skills`/`instructionPreset`、Turn-Start `pinnedSkillSnapshot`、保 KV Cache `load_skill({ id })`（32 KiB 内联 + `> 32 KiB` `p1.` 溢出，永不改写 Layer 3）、非静默两阶段披露、三语言统一终态自封顶 `read_artifact({ artifactRef, offset?, limit? })`（`<= 8192` UTF-8 JSON 字节）、结构化 `implementation_hash` v6（软变更零 `409`）与 `SESSION_SCHEMA_VERSION = 6`，并完成全仓 pre-v0.4–v0.8 遗留死代码清理（TS `-1,115L`、Python `-1,033L`、Rust `-2,537L`）与根规格遗留清理。三语言实现各经 2–3 轮独立架构师代码审查全部达到 **`APPROVED (0 P0 / 0 P1 / 0 P2)`**：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**360/360 通过**（含 `v0-9-0` 全套解析、CAS、派生、KV Cache、自限页 `read_artifact` 与 v6 指纹对抗测试）；历史清理净减 `1,115` 行 | `npm run test:package`：**PASS**（`0.9.0`, 233 entries, 8 prompts） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，108 文件 0 向上/0 SCC） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**205 passed, 249 subtests passed**（核心 `dependencies = []`）；历史清理净减 `1,033` 行 | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.9.0-py3-none-any.whl`, 124 entries, 8 prompts） | 3 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，105 文件 0 向上/0 SCC） |
| **Rust** | `cargo test --locked --all-targets --all-features`：**255 passed, 0 failed**（`0` warnings）；`--all-targets`：**253 passed, 0 failed**（`0` warnings，`0` 新增 crate）；历史清理净减 `2,537` 行 | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.9.0.crate`, 181 entries, 8 prompts；已清理 `rust/target`） | 2 轮独立审查 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，0 向上/0 SCC） |

## 2026-11-30 动态 Host Surface、中性工具池、三层会话覆盖栈与双模式 Sideband（v0.8.0 三语言齐平归档）

[v0-8-0-dynamic-host-surface-and-tool-pool](../openspec/changes/archive/2026-11-30-v0-8-0-dynamic-host-surface-and-tool-pool/tasks.md) 在正式编码前经 **Claude Opus 5.5（`claude-opus-5-5-high`）** 与 **Gemini 4 Carbon（`gemini-4-carbon-high`）** 独立双审 2 轮（均 **`APPROVED / 0 P0 / 0 P1`**），随后在 TypeScript、Python、Rust 三套原生 SDK 同步落地单一原子热更新 `server.updateSurface(patch)`、中性 `toolPool`（默认 `'locked'` / 可选 `'dynamic'`，取代 `birthTools`）、统一工具分类（`owner`/`kind`/`group`/`delivery`、`server.listTools`）、三层会话覆盖栈 `session.setOverrides`（`memory > session > HostSurface`）与 6 态 `session.listTools`、KV Cache 零污染 Layer 7 `<tool_changes>` 差量通知与按需 `search_tools`、3 点原子执行前复检（`tool-disabled`/`tool-changed`）、第 14 类 `tools_changed` 事件、双模式 `sideband.toolsMode: 'inherit' | 'disabled'`（含确定性历史工具纯文本折叠与锁外 `onComplete`）以及 `SESSION_SCHEMA_VERSION = 5` 零副作用 `409 session-schema-unsupported` 预检。三语言实现均经独立代码架构审查 2 轮闭环（全部 **`APPROVED / 0 P0 / 0 P1 / 0 P2`**）：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**351/351 通过**（含 `v0-8-0-dynamic-surface-and-tool-pool.test.ts` 16 项对抗测试）；`probe-scheduling-benchmark --self-test` 通过 | `npm run test:package`：**PASS**（`0.8.0`, 229 entries, 8 prompts）；`examples/macro-observatory` **129/129 通过**（+ 1 环境跳过） | 功能 2 轮 + 内部 6 层无环重构 2 轮全部 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，106 文件 774 边 0 向上/0 SCC） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**208 passed, 380 subtests passed**（含 `test_v0_8_0_dynamic_host_surface_and_tool_pool.py` 18 项对抗测试） | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.8.0-py3-none-any.whl`, 122 entries, 8 prompts） | 功能 2 轮 + Pythonic 扁平 6 层重构 2 轮全部 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，AST 全作用域 0 向上/0 SCC） |
| **Rust** | `cargo test --offline --locked --all-features`：**264 passed, 0 failed**（190 unit + 74 integration，含 `v0_8_0_dynamic_host_surface_and_tool_pool.rs` 11 项对抗测试）；`--lib`：**188 passed**；`v070_p0_2` 5× 压测通过 | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.8.0.crate`, 180 entries, 8 prompts；已清理 `rust/target`） | 功能 2 轮 + Edition 2024 6 层无环重构 2 轮全部 **APPROVED**（`0 P0 / 0 P1 / 0 P2`，0 顶层/子模块/存储 SCC） |

## 2026-11-30 声明式存储布局、中性锁文件名、会话级排他锁与跨语言独立审计（v0.7.0 三语言齐平归档）

[v0-7-0-storage-layout-and-session-locks](../openspec/changes/archive/2026-11-30-v0-7-0-storage-layout-and-session-locks/tasks.md) 在 TypeScript、Python、Rust 三套原生 SDK 同步落地声明式 `storage` 布局与双粒度排他锁（默认中性 `.lock` + 内聚 `'per-session-dir'` 布局、`'flat'` 兼容布局、`sessionsDir` 与 `journalFile` 自定义、可选 `lockScope: 'session'` 多进程并发锁与跨进程无锁只读 `forkSession(pointId)`），并经三语言各自多轮独立架构审查（全部 **`0 P0 / 0 P1 / 0 P2 — Approved`**）及 **Claude Opus 5.5（`claude-opus-5-5-high`）** 跨语言独立审计，完整关闭全部 4 项 P1 与跨语言 P2 齐平项（POSIX `(dev, ino)` 过期 inode 防脑裂、未打开崩溃会话 `deleteSession` 只读 `pointReady` 对齐、大小写不敏感文件系统文件身份别名防线、启动期 `409 storage-layout-mismatch` 防护、UTF-8 字节长度口径统一与 TS MCP 建连防泄漏）：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**335/335 通过**（含 `v0-7-0-storage-layout-and-session-locks.test.ts` 全套多进程并发、`SIGKILL` 恢复、stale-inode 重试、未打开崩溃删除、APFS 别名拦截与布局错配回归） | `npm run test:package`：**PASS**（`0.7.0`, 203 entries, 8 prompts）；`examples/macro-observatory` 127/127 通过（+ 1 环境跳过） | **PASS / GO**（3 轮单语言审查 + Opus 5.5 跨语言闭环） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**190 passed, 380 subtests passed**（含 `test_v0_7_0_storage_layout_and_session_locks.py` 全套多进程、POSIX stale-inode、`fork_session` 跨 `await`、APFS 别名与布局错配回归） | `.venv/bin/python scripts/check-package.py`（及 `--mcp`）：**OK**（`solaris_agent-0.7.0-py3-none-any.whl`, 115 entries, 8 prompts） | **PASS / GO**（2 轮单语言审查 + Opus 5.5 跨语言闭环） |
| **Rust** | `cargo test --offline --locked --all-features`：**246 passed, 0 failed**（含 `v0_7_0_storage_layout_and_session_locks.rs` 13 项多线程竞态压测、future 取消防锁泄漏、APFS 别名与布局错配回归） | `python/.venv/bin/python rust/scripts/check-package.py`：**OK**（`solaris-agent-0.7.0.crate`, 154 entries, 8 prompts；已清理 `rust/target`） | **PASS / GO**（2 轮单语言审查 + Opus 5.5 跨语言闭环） |

## 2026-11-30 通用结算裁决器、可选任务黑板、动态子对话隔离与原生跨会话分叉（v0.6.0 三语言齐平与独立 Carbon 审查归档）

[v0-6-0-settle-gate-and-task-board](../openspec/changes/archive/2026-11-30-v0-6-0-settle-gate-and-task-board/tasks.md) 在 TypeScript、Python、Rust 三套原生 SDK 同步落地全模式 `CompletionGate` 结算裁决器（`onBeforeSettle`/`settlePresets`/`Directive` `settlePolicy`/`ctx.probe()`/`Paused(host_pause)`）、可选对话级 `TaskBoard`（默认 `visibility: 'tree'`、零槽位 `task_board` 工具、保 KV Cache 且兼容 Anthropic Extended Thinking 的第 7 层增量投影、`activeHeadline` 与第 13 类 `WatchStream` `task_board` 事件）、两阶段防竞态 `resolveSpawnMetadata` 与四回调 `conversationMetadata` 透传、公开 `DefaultProtocol` 以及原生存储层安全点分叉 `forkSession`，三语言均通过两轮独立 Carbon 审查（**`0 P0 / 0 P1 / 0 P2`**）：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立 Carbon 审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**329/329 通过**（含 `v0-6-0-settle-gate-task-board-and-fork.test.ts` 全套门控、Anthropic Extended Thinking 缓存保真、并发派生预占与回退分支分叉对抗回归） | `npm run test:package`：**PASS**（`0.6.0`, 201 entries, 8 prompts）；`examples/macro-observatory` 126/126 通过 | **PASS / GO**（`0 P0 / 0 P1 / 0 P2`） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**182 passed, 380 subtests passed**（含 `test_v0_6_0_settle_gate_task_board_and_fork.py` 13 项功能与 Carbon 回归验证） | `.venv/bin/python scripts/check-package.py`（及 `--mcp`）：**OK**（`solaris_agent-0.6.0-py3-none-any.whl`, 114 entries, 8 prompts） | **PASS / GO**（`0 P0 / 0 P1 / 0 P2`） |
| **Rust** | `cargo test --offline --locked --all-features`：**231 passed, 0 failed**（含 `v0_6_0_settle_gate_task_board_and_fork.rs` 6 项综合与多代分叉回归） | `python/.venv/bin/python rust/scripts/check-package.py`：**OK**（`solaris-agent-0.6.0.crate`, 152 entries, 8 prompts；已清理 `rust/target`） | **PASS / GO**（`0 P0 / 0 P1 / 0 P2`） |

## 2026-11-30 多协议、多模态视觉块、有界 WatchStream 与宿主异步事件投递（v0.5.0 三语言齐平归档）

[v0-5-0-multimodal-protocols-and-watch](../openspec/changes/archive/2026-11-30-v0-5-0-multimodal-protocols-and-watch/tasks.md) 在 TypeScript、Python、Rust 三套原生 SDK 同步落地内置三协议（`chat-completions`、无状态 `openai-responses`、`anthropic-messages` 四断点前缀缓存与源模型签名隔离）、受检多模态 `image` 块与 `> 8 KiB` `.bin` 附件、12 事件有界 `WatchStream`（含全工具 `reportProgress` 与 `503 slow-observer(lastCommitSeq)`）、`Conversation.metadata`、宿主 `postEvent` 合成收件箱投递、实时 `context()`/`contextBudget()`、聚焦手动压缩抢占及 `VolumeLock` `CLOEXEC` 排空加固：

| 语言 | 原生测试结果 | 源码外分发产物消费验证 |
|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**322/322 通过**（含 `v0-5-0-protocols-multimodal-and-watch.test.ts` 全套协议、多模态、Anthropic 无签名步 thinking 自动降级、Confused Deputy 拦截、慢消费者与 `CLOEXEC` 派生子进程验证） | `npm run test:package`：**PASS**（`0.5.0`, 196 entries, 7 prompts，源码外 tarball ESM + strict TS 消费通过） |
| **Python** | `.venv/bin/python -m pytest -q tests`：**169 passed, 380 subtests passed**（含 `test_v0_5_0_protocols_multimodal_and_watch.py` 全套协议、多模态、Anthropic thinking 三场景自动降级、`post_event` 与 `CLOEXEC` 测试） | `.venv/bin/python scripts/check-package.py`（及 `--mcp`）：**OK**（`solaris_agent-0.5.0-py3-none-any.whl`, 111 entries, 7 prompts，源码外 wheel 消费通过） |
| **Rust** | `cargo test --locked --all-targets` 与 `--all-features`：**全部通过（0 failed）**（含 `v0_5_0_protocols_multimodal_and_watch.rs` 真实本地 SSE 网关协议验证与子进程 `CLOEXEC` 卷锁验证） | `python/.venv/bin/python rust/scripts/check-package.py`：**OK**（`solaris-agent-0.5.0.crate`, 148 entries, 7 prompts，源码外 `.crate` 消费通过；验证后已清理 `rust/target` 并保留 `rust/Cargo.lock`） |

## 2026-11-28 统一运行时架构重构（v0.4.0 · Layers 1–5 三语言齐平与独立 Carbon 审查验收）

TypeScript、Python、Rust 三套原生 SDK 均已完成 Layers 1–5 统一 `Conversation` 架构重构（移除四通道与 SDK 内置 IAM/Principal，落地声明式 `Profile`、5 泳道异步 `ToolScheduler`、11 相位 `ReActLoop`、正交 `Directive`、非侵入 `sideband`/`probe` 与合成协作对、闭合单元选择性压缩以及持久化 HITL `InteractionChannel`），三语言均经过多轮独立 Carbon 架构复审并全部取得 **`PASS`（0 P0 / 0 P1）/ `GO`**，现已合入根 `openspec/specs/`、同步 `0.4.0` 版本映射并归档：

| 层级 Change | TypeScript | Python | Rust |
|---|---|---|---|
| [Layer 1: Conversation 核心与结构守卫](../openspec/changes/archive/2026-11-28-layer-1-conversation-core/tasks.md) | 已验收（Carbon `PASS / GO`） | 已验收（Carbon 3 轮 `PASS / GO`） | 已验收（Carbon 4 轮 `PASS / GO`） |
| [Layer 2: 11 相位 ReActLoop、5 泳道调度与正交 Directive](../openspec/changes/archive/2026-11-28-layer-2-scheduler-and-directives/tasks.md) | 已验收（Carbon `PASS / GO`） | 已验收（Carbon 3 轮 `PASS / GO`） | 已验收（Carbon 4 轮 `PASS / GO`） |
| [Layer 3: Sideband 原语与成对合成协作](../openspec/changes/archive/2026-11-28-layer-3-sideband-and-collaboration/tasks.md) | 已验收（Carbon `PASS / GO`） | 已验收（Carbon 3 轮 `PASS / GO`） | 已验收（Carbon 4 轮 `PASS / GO`） |
| [Layer 4: 闭合单元选择性压缩与召回](../openspec/changes/archive/2026-11-28-layer-4-selective-unit-compaction/tasks.md) | 已验收（Carbon `PASS / GO`） | 已验收（Carbon 3 轮 `PASS / GO`） | 已验收（Carbon 4 轮 `PASS / GO`） |
| [Layer 5: 持久化 HITL InteractionChannel](../openspec/changes/archive/2026-11-28-layer-5-hitl-interaction-channel/tasks.md) | 已验收（Carbon `PASS / GO`） | 已验收（Carbon 3 轮 `PASS / GO`） | 已验收（Carbon 4 轮 `PASS / GO`） |

### 三语言最新全量验证与分发包消费证据

| 语言 | 原生测试结果 | 源码外分发产物消费验证 | 独立 Carbon 审查结论 |
|---|---|---|---|
| **TypeScript** (`Node >= 24`) | `npm run check` + `npm test`：**313/313 通过**（含 9 项真进程 `SIGKILL` + 18 项对抗回归）；`probe-scheduling-benchmark.mjs --self-test` 通过 | `npm run test:package`：**PASS**（`0.4.0`, 188 entries, 7 prompts，源码外 tarball 消费通过） | **PASS**（0 P0, 0 P1）/ **GO** |
| **Python** | `.venv/bin/python -m pytest -q tests`：**159 passed, 380 subtests passed**（含 `SIGKILL` 恢复、对抗回归及 Windows CRT/大响应替身测试）；`examples.http_server` 导入通过 | `.venv/bin/python scripts/check-package.py`：**OK**（`solaris_agent-0.4.0-py3-none-any.whl`, 107 entries, 7 prompts，源码外 wheel 消费通过） | **PASS**（0 P0, 0 P1, 0 P2）/ **GO**（3 轮收敛） |
| **Rust** | `cargo test --all-targets`：**213 passed**（178 单元 + 35 集成，含真进程 `SIGKILL` 与 Carbon R1–R3 回归）；`--features mcp`：**215 passed**（含真实 stdio MCP 子进程取消/有界关闭测试）；`cargo build --example http_server` 通过 | `python3 rust/scripts/check-package.py`：**OK**（`solaris-agent-0.4.0.crate`, 143 entries, 7 prompts，源码外 `.crate` 消费通过；验证后已按约束清理 `rust/target` 并保留 `rust/Cargo.lock`） | **PASS**（0 P0, 0 P1, 0 P2）/ **GO**（4 轮收敛） |

---

## 历史归档：v0.3.0 共同规格与三语言验收总表（2026-11-22，四通道与内置鉴权已由 v0.4.0–v0.10.0 演进取代）

> 注：下表保留 `v0.3.0` 末代四通道基线归档快照；当前最新 12 项共同 Schema 版本映射与能力请以 [根 README](../README.zh-CN.md#版本与兼容性) 及上方 `v0.10.0` 验收表为准。

| 共同规格（v0.3.0 快照） | 当时 Schema 版本 | TypeScript | Rust | Python | 当时覆盖范围 |
|---|---|---|---|---|---|
| [session-service](../openspec/specs/session-service/spec.md) | `0.3.0` | 已验收 | 已验收 | 已验收 | 持久接纳、按 `requestId` 幂等返回、三态授权、停止优先、显式 `recover`、元数据/列表/静止删除、实现绑定与 `rebind`、有界 `watch` 观察流 |
| [session-configuration](../openspec/specs/session-configuration/spec.md) | `0.3.0` | 已验收 | 已验收 | 已验收 | 有限配置选项暴露与修改、`skills` 目录扫描与冻结、输入树共享执行预算、声明期限的 workflow `limits.timeoutMs` |
| `generation-channel`（`0.4.0` 已退役） | `0.1.0` | 已验收 | 已验收 | 已验收 | 单会话单输入、无工具生成、输出结构校验、流式过程不泄露未校验正文 |
| `workflow-channel`（`0.4.0` 已退役） | `0.2.0` | 已验收 | 已验收 | 已验收 | `initial`/`advance` 检查点、稳定 key 缓存、直接请求同 key 在途唯一、同阶段并行子调查、必备 `end` 工具与漏调纠正、通道级 `timeoutMs` |
| `interactive-channel`（`0.4.0` 已退役） | `0.3.0` | 已验收 | 已验收 | 已验收 | 多轮主对话、`followUp` 忙碌队列、`steer` 同轮安全边界补充、`interruptAndSend` 原子打断发送、流式正文与推理块观察 |
| `loop-channel`（`0.4.0` 已退役） | `0.1.0` | 已验收 | 已验收 | 已验收 | 首次输入触发固定间隔调度、轮次不重叠、跳过错过时间点、各轮独立上下文、单轮取消与整个调度停止 |
| [tool-conversations](../openspec/specs/tool-conversations/spec.md) | `0.3.0` | 已验收 | 已验收 | 已验收 | 本机与 MCP 工具、大参数与大结果不可变附件、有界模型投影、回执配对、`maxConcurrentTools` 批次并发、已闭合范围阻塞压缩 |
| [timeline-branches](../openspec/specs/timeline-branches/spec.md) | `0.2.0` | 已验收 | 已验收 | 已验收 | 同文件多分支时间线、安全截点、空闲 `rewind`、固定分支历史游标、workflow 显式续行与分支级接纳/取消控制 |
| [model-catalog](../openspec/specs/model-catalog/spec.md) | `0.2.0` | 已验收 | 已验收 | 已验收 | `providerId/modelId` 唯一身份、wire 映射、请求材料与技能来源冻结、模型响应引用消重、上下文预算只读查询 |
| [usage-statistics](../openspec/specs/usage-statistics/spec.md) | `0.2.0` | 已验收 | 已验收 | 已验收 | 逐字段确认的 token 与缓存用量、累计覆盖更新、未知值不补零、按会话/输入/对话/轮次的只读统计 |
| [conversation-delegation](../openspec/specs/conversation-delegation/spec.md) | `0.2.0` | 已验收 | 已验收 | 已验收 | 受监督父子对话创建、`observe(wait=true)` 无采样等待与死锁检测、`ask` 闭合快照问答、`send` 线索投递、局部取消与代数上限 |

---

## v0.3.0 七项按需能力与核心交互验收

| 根 change 与验收清单 | TypeScript | Rust | Python |
|---|---|---|---|
| [A 大工具结果的分页与展示文本续读](../openspec/changes/archive/2026-11-22-make-artifact-references-readable/tasks.md) | 已实现 | 已实现 | 已实现 |
| [B 已压缩历史精读、检索与可选合成](../openspec/changes/archive/2026-11-22-recall-compacted-history/tasks.md) | 已实现 | 已实现 | 已实现 |
| [C 延迟展示工具的按需发现](../openspec/changes/archive/2026-11-22-discover-deferred-tools/tasks.md) | 已实现 | 已实现 | 已实现 |
| [D 按需发现与加载技能](../openspec/changes/archive/2026-11-22-discover-and-load-skills/tasks.md) | 已实现 | 已实现 | 已实现 |
| [E 同树附件显式交接](../openspec/changes/archive/2026-11-22-hand-off-artifacts-within-tree/tasks.md) | 两跳读页、撤权、冷恢复及 tarball 消费通过 | 两跳读页（含 `.crate` 消费链）、撤权、冷恢复及 20 项交接专项通过 | 两跳读页、撤权、冷恢复及 wheel 消费通过 |
| [F 空闲手动压缩](../openspec/changes/archive/2026-11-22-manual-idle-compaction/tasks.md) | tarball 公开入口通过 | 解包 `.crate` 公开入口通过 | wheel 公开入口通过 |
| [G 同轮原位打断](../openspec/changes/archive/2026-11-22-interrupt-in-turn/tasks.md) | 存活 child、旧采样计量、固定游标、显式冷恢复及 tarball 消费通过 | 同链与真实进程硬退出恢复、解包 `.crate` 消费通过 | 同链与 wheel 消费通过；HTTP 目标轮接线、终态材料读取和旧 queued/discarded 空 turnId 已修复 |

Python 旧版满页回执再次被截断的复现记录提供回归基线。A 项归档记录核对了分页后的完整正文。[旧版对照结果](comparisons/on-demand-tools-skills-and-recall.md)

## 开发分支增量验收

### Chat Completions 网关配置

TypeScript、Python、Rust 均通过声明校验、真实回环 HTTP 发送及显式恢复测试。已在源码目录外用 npm tarball、Python wheel 和解包的 Rust `.crate` 连接同一个受控 SSE 网关，核对精确地址与标准后缀模式。绑定漂移后显式恢复零发送，同凭证引用可以轮换值。网关增量对应 `model-catalog@0.2.0`，纳入 `0.3.0` 包版本。 [变更与各语言测试](../openspec/changes/archive/2026-11-22-configure-chat-gateway/tasks.md)

### 模型请求绑定与上下文预算

三套 SDK 通过双 Provider 路由和授权、请求级冷恢复、同 wire 名流限额及技能预算回归。安装 npm tarball、Python wheel 和解包 Rust `.crate` 后，从源码目录外验证网关派发。技能投影仍使用原会话快照，历史预算保留原估值。本次新增的指纹是私有记录字段，共同 schema 版本沿用现有映射。 [变更与验收记录](../openspec/changes/archive/2026-11-22-bind-model-execution/tasks.md)

### Interactive 主轮的最终助手回复

三套 SDK 的 interactive 主请求省略 `end`，对模型仍返回的调用保存未启用工具回执，同批合规工具继续执行。终态与主历史保留最终助手正文。workflow/loop 调查和委派子对话继续通过锁定的 `end` 提交候选。Python 验证了完成检查期间先写入的取消和实际到期都能阻止成功终态。 [变更与验证记录](../openspec/changes/archive/2026-11-21-interactive-main-reply/tasks.md)

### 工具调用的可信输入提交者

同一 interactive 会话内，每条可信 `followUp` 独立冻结宿主认证的发件人。工具归属按实际冻结的主请求判定。宿主可按 MCP 来源和远端工具原名启用短期断言，接收进程核验断言和实收参数后登记。 [共同变更](../openspec/changes/archive/2026-11-19-tool-submitter/design.md)

| 验收范围 | 可重复验证入口 |
|---|---|
| TypeScript | `SOLARIS_SUBMITTER_STDIO=1 npm test`，Node.js ≥ 24。真实 stdio 在 [submitter-mcp-stdio.test.ts](../typescript/test/submitter-mcp-stdio.test.ts)，同 ID 与冻结归属分别在 [submitter-admission.test.ts](../typescript/test/submitter-admission.test.ts) 和 [tool-submitter.test.ts](../typescript/test/tool-submitter.test.ts) |
| Rust | `SOLARIS_SUBMITTER_STDIO=1 cargo test --locked --features mcp`。真实 stdio 和签发到期在 [submitter_mcp.rs](../rust/tests/submitter_mcp.rs)，接纳与冷重开在 [submitter_admission.rs](../rust/tests/submitter_admission.rs) |
| Python | `.venv/bin/python -m pytest -q tests`，安装可选 MCP extra。真实 stdio 在 [test_submitter_mcp_stdio.py](../python/tests/test_submitter_mcp_stdio.py)，远端已写但丢失回执的冷恢复在 [test_submitter_mcp_recovery.py](../python/tests/test_submitter_mcp_recovery.py) |

TypeScript 全量 2706 项通过，Python 全量 1732 项及 1822 个子测试通过。Rust 默认全量通过，启用 MCP 后全量 1518 项通过。三语言均通过源码外包消费。真实 stdio 验收使用独立的本地 MCP 进程、HMAC 与 SQLite，模型响应由测试脚本生成。该能力纳入本地交付 `0.2.1`，`session-service` 与 `tool-conversations` schema 升至 `0.2.0`。 [验签夹具](../scripts/submitter-mcp-fixture.py) · [版本影响](../openspec/changes/archive/2026-11-19-tool-submitter/proposal.md)

---

## 0.2.0 增量交付（2026-11-18 至 2026-11-19）

### workflow 通道期限声明（2026-11-19，已归档）

- **提案与设计**：[2026-11-19-workflow-deadline-declaration](../openspec/changes/archive/2026-11-19-workflow-deadline-declaration/proposal.md)。
- **解决的问题**：此前四类 channel 中仅 workflow 缺少通道级 `timeoutMs` 声明入口，导致输入记录无 `deadlineAt`，执行期限守卫无法对 workflow 生效。
- **交付语义**：
  - `WorkflowChannel` 支持可选 `timeoutMs`（Rust 为 `timeout_ms`），校验规则与其余三类 channel 一致。
  - 普通输入接纳与分支显式续行各自按接纳时刻计算并持久化 `deadlineAt`；同一输入执行 `recover` 时沿用原 `deadlineAt` 而不刷新。
  - 未声明 `timeoutMs` 时保持无期限语义，旧数据卷冷打开兼容。
  - 会话配置面以通道声明值为上限开放 `limits.timeoutMs`（仅允许收紧）；`timeoutMs` 与 loop 通道一致，不计入 `implementationHash`。
  - `workflow-channel` 与 `session-configuration` 共同 schema 升至 `0.2.0`。
- **验证结果**：三语言覆盖声明写入与到期终止、缺省无期限回归、崩溃跨期限 `recover` 零派发收尾、`blocked` 到期与未到期恢复、过期父流程续行新窗口、配置面只收紧、停止优先序及旧卷冷打开共 8 类场景。TypeScript 全量 **2678/2678** 通过，Python 全量 **1694 passed / 1822 subtests** 通过，Rust 定向 9 项与全量测试全部通过。

### 直接请求同 key 在途唯一（2026-11-18，已归档）

- **提案与设计**：[2026-11-18-unique-direct-request-key](../openspec/changes/archive/2026-11-18-unique-direct-request-key/proposal.md)。
- **解决的问题**：workflow 的稳定 key 缓存仅在采样完成时与成功 attempt 同批写入；在途期间若并发发起同一稳定 key 的第二次 `request()`，会触发重复采样计费并由后完成者覆盖缓存。
- **交付语义**：同一次 `advance` 内，第二条同 key 在途 `request()` 在配置解析、缓存查找与任何外部动作之前以 `invalid-workflow-call` 拒绝，不产生冻结请求或模型调用。在途直接请求集合独立于子调查集合，不阻塞 `save` 或 `finish`，不写入持久日志。
- **验证结果**：三语言覆盖同 key 在途拒绝、在途期间 `save`、不同 key 并发重叠、拒绝路径零持久记录四类场景。TypeScript 全量 **2670/2670** 通过，Python 全量 **1685 passed / 1809 subtests** 通过，Rust 全量 **1476 passed** 通过。

---

## 0.1.0 原生重写与契约闭环（2026-11-02 至 2026-11-17）

2026-11-02 起，三语言按 [rewrite-native-sdks](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/proposal.md) 从核心逐特性重写，随后通过 [close-contract-gaps](../openspec/changes/archive/2026-11-11-close-contract-gaps/proposal.md) 收敛全部合同细节，完成冷开按需物化（T6）与传输错误诊断归因，于 `4a8f68f` 冻结 `0.1.0` 发布基线。

### T6 冷打开按需物化与传输错误诊断（2026-11-16）

- **派生索引发布与按需 hydrate**：Journal 提交与重放发布不可变派生索引。`generation` 与 `loop` 冷打开走 hydrate 路径时，按需物化 `session`、`binding`、`stop`、`loop`、`input:` 与 `inbox:` 记录，`turn:` 与 `call:` 仅保留物理引用，不克隆完整历史正文，消除长周期 loop 会话冷打开时的全量克隆开销。
- **有界 stderr 诊断归因**：MCP 等子进程传输失败时保留有界 stderr 诊断信息，便于定位启动或协议故障。
- **0.1.0 基线全量结果**：TypeScript **2663/2663** 通过，Python **1682 passed / 1803 subtests** 通过，Rust 默认与 `--all-features` 全量通过；三语言源码外 tarball、wheel、`.crate` 独立消费及 `check-http-contract.py` 15 项对照全部通过。

### 共同合同缺口闭环 `close-contract-gaps`（2026-11-11，已归档）

[close-contract-gaps](../openspec/changes/archive/2026-11-11-close-contract-gaps/tasks.md) 对照根 OpenSpec 逐条核验并补齐 17 族合同细节：

| 类别 | 补齐内容 | 三语言状态 |
|---|---|---|
| 会话管理与实现绑定 | `openSession`、`metadata`、`listSessions`、`deleteSession` 静止检查；`implementationHash` 计算输入集对齐与 `interactive` 空闲显式 `rebind`；授权动作集纳入 `delete` 与 `configure` | 全部通过 |
| 配置选项与技能选择 | `getConfiguration` / `updateConfiguration`、`skills` 目录扫描与路径穿越防护、输入接纳时配置快照冻结、输入树共享执行预算 | 全部通过 |
| MCP 动态工具源 | `defineMcpTools` 声明、按需连接、刷新跟随与特性开关隔离 | 全部通过 |
| 恢复与压缩边界 | `blocked` 检查点显式续行、中断的摘要请求在 `recover` 时续做、TypeScript 侧 provider `context-overflow` 触发阻塞压缩、后续轮次停止说明投影 | 全部通过 |
| 委派与循环细节 | 子对话出生授权、材料来源继承、消息唤醒、`ask` 占用发送方模型调用额度、loop 首次接纳前停止与有限轮预算 | 全部通过 |

注：早期讨论过的 `context/assembly` L0–L3 独立分层经架构评审判定不立项，因固定围栏与系统指令已物理保存在持久历史第 0 条消息中，上下文组装統一由各语言 `core/context/messages` 承担。

### 原生重写 F11–F12 与 S4–S7 阶段（2026-11-05 至 2026-11-10，已归档）

[rewrite-native-sdks](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md) 后半程完成只读观察面、全动作面授权与高阶执行特性：

| 阶段 | 核心交付内容 | 验证摘要 |
|---|---|---|
| **F11 只读表面与异步观察** | 交付 `usage`、`activity`、`toolFacts` 分页、`readToolValue` 分片、单项 `findInput` 与 `listInputs`、业务 `progress`、原请求 `context` 预算与 `response`（含推理块与响应引用消重），以及有界 `watch` 流（活动、输入进度、主轮消息、流式正文 delta 与 partials 保留窗口） | Python 1143 项、TypeScript 2081 项、Rust 1036 项通过；源码外三语言包消费 watch 全套通过 |
| **F12 授权动作面完整化** | 固化 `{create, submit, read, execute, cancel, rewind}` 动作词表；所有新输入入口（普通 `submit`/`steer`、分支续行、忙时 `interruptAndSend`）统一经过 `submit` 三态门（校验顺序固定为「格式 → 授权 → 业务」）；`whenIdle` 入口检查 `read`；`recover` 先执行已保存停止/到期/中断收尾，再由 `execute` 门裁决续行；模型派发前对冻结历史复核当前材料读取权 | Python 1159 项、TypeScript 2096 项、Rust 1050 项通过 |
| **S4 闭合步骤阻塞压缩** | 同一运行中调查或主对话在接近窗口预算时对已闭合的旧工具轮次生成摘要，替换模型后续可见范围，公开历史与已冻结请求仍保留原文 | 三语言原生回归、源码外包消费与交叉审查通过 |
| **S5 `steer` 同轮补充** | `interactive` 在回答期间接纳 `mode: 'steer'` 输入，于完整工具批次结束后的安全边界按接纳序纳入当前主轮，共享该轮结果与额度，期限只收紧不放宽；未及纳入的 steer 输入在轮次结束时按终态规则回退处理 | 三语言原生回归与源码外包消费通过 |
| **S6 普通工具批次有界并发** | `interactive`、`workflow`、`loop` 支持声明 `limits.maxConcurrentTools`（默认 1），随会话快照固定；普通工具按固定组并发等待外部 I/O，系统协调工具与 `end` 保持串行批次边界，回执按模型发起顺序保存 | 三语言原生回归与源码外包消费通过 |
| **S7 同阶段并行调查** | workflow 同一次 `advance` 内不同稳定 key 的子调查支持并发重叠执行，最新检查点按 key 合并，同 key 在途唯一；退出时先撤销原调用及后代资格并结算全部 pending attempts | 三语言原生回归与源码外包消费通过 |

### 原生重写 S0–S3 阶段与职责收敛（2026-11-02 至 2026-11-05，已归档）

- **S0–S2 取消与打断事务**：完成 turn 级精确取消、停稳等待、`scope`/`queue` 选择与 `interruptAndSend` 同批事务写入；`preserve` 队列保留决定跨进程重启生效，过期队首输入直接标记为 `discarded/deadline` 而不创建新 turn。
- **S3 分支时间线接线**：将同文件分支节点（node/head）、安全截点（`interactive-start`、`interactive-turn`、`workflow-start`、`workflow-checkpoint`）、固定分支消息游标、workflow 显式续行（`continueWorkflow`）及分支绑定的接纳/取消接入三语言执行主链。
- **接纳身份与队列容量收敛**：统一公开 `requestId` 与 `operationId` 的 1–128 字符校验（内部记录键前缀不占用公开字符额度），补齐 `limits.maxQueuedInputs` 队列容量检查，并将 Python 会话取消事务拆入独立模块 `session/stop.py`。阶段测试达到 Python 480 项、TypeScript 426 项、Rust 445 项通过。

---

## 重写前历史演进与审计记录（2026-10，历史基线）

以下章节保留 2026-10 阶段在初版三语言实现上的交付与审计记录，供追溯规格演进来源与历史问题根因。

## 当前审查状态（2026-10-30）

初审确认的 **R01–R06** 与追审确认的 **F01–F02** 共 8 项缺陷均已在提交 `1f261f3` 中修复并完成回归验证：

| 编号 | 缺陷与修复机制 | 现存回归测试入口 |
|---|---|---|
| R01 · P1 | Rust 恢复与删除竞争：恢复扫描固定原初始化对象，会话删除后不重建空 Journal，也不进入未初始化 resume | [Rust 会话管理](../rust/tests/session_management.rs)、[恢复测试](../rust/tests/recovery.rs) |
| R02 · P1 | 大响应重复存储：canonical 响应由原请求引用保存，消息历史、终态与快照不再重复拷贝大段正文，保持单批 1 MiB 上限 | [TS 响应编码](../typescript/test/response-codec.test.ts)、[Python 响应编码](../python/tests/test_response_codec.py)、[Rust 响应采用](../rust/tests/response_adoption.rs) |
| R03 · P1 | interactive 子对话工具事实：按 child 自身 turn 读取，并核对其原输入与有效监督树归属 | [TS](../typescript/test/ts-fact-delegation-tree.test.ts)、[Python](../python/tests/test_delegation.py)、[Rust](../rust/tests/delegation.rs) |
| R04 · P2 | 已删除会话旧句柄：工具事实与工具值读取在授权前后复核会话生命周期，同 ID 重建不恢复旧句柄访问资格 | [TS](../typescript/test/session-tool-facts.test.ts)、[Python](../python/tests/test_session_tool_facts.py)、[Rust](../rust/tests/session_tool_facts.rs) |
| R05 · P2 | response/context 读取门序：先检查会话生命周期与基础 `read` 权限，再定位 `requestRef`，完全撤权时不泄露引用是否存在 | [TS](../typescript/test/session-response.test.ts)、[Python](../python/tests/test_session_response.py)、[Rust](../rust/tests/session_response.rs) |
| R06 · P2 | workflow 工具事实身份：每条事实同时携带真实 `conversationId` 与 `investigationRef` | [TS](../typescript/test/fact-scope-projection.test.ts)、[Python](../python/tests/test_fact_scope_projection.py)、[Rust](../rust/tests/workflow_fact_access.rs) |
| F01 · P1 | 旧 recover 跨同 ID 重建隔离：原对象恢复快照与同 ID 新建对象的生命周期分离，授权等待期间不持有结构锁 | [TS](../typescript/test/session-management.test.ts)、[Python](../python/tests/test_session_management.py)、[Rust](../rust/tests/session_management.rs) |
| F02 · P1 | 大工具参数单次持久化：原始 `toolCalls/arguments` 作为唯一持久来源，prepared 快照独立冻结，冷恢复不重新执行 `parse` | [TS](../typescript/test/ts-large-arguments.test.ts)、[Python](../python/tests/test_arguments_marker_shape.py)、[Rust](../rust/tests/tools.rs) |

对应归档提案：[repair-sdk-read-lifecycle](../openspec/changes/archive/2026-10-30-repair-sdk-read-lifecycle/proposal.md)、[deduplicate-model-response-storage](../openspec/changes/archive/2026-10-30-deduplicate-model-response-storage/proposal.md)、[bind-recovery-snapshot-identity](../openspec/changes/archive/2026-10-30-bind-recovery-snapshot-identity/proposal.md)、[persist-tool-arguments-once](../openspec/changes/archive/2026-10-30-persist-tool-arguments-once/proposal.md)。原始审计记录见 [初审报告](reviews/sdk-updates/README.md) 与 [追审报告](reviews/sdk-repair-followup/README.md)。

## 同树 conversation 等待（2026-10-29）

[extend-conversation-wait](../openspec/changes/archive/2026-10-29-extend-conversation-wait/proposal.md) 扩展受监督子对话的 `observe(wait=true)`：支持显式指定同一监督树内的目标对话 ID（省略时默认等待直接子对话），而 `cancel` 控制范围仍限于直接子级。运行时从在途 `ToolCall` 与父子收尾依赖派生等待图，挂起前串行检测闭环，发现自等、双边环或多跳祖先环时直接返回 `wait-deadlock` 普通工具回执。目标产生新收件消息或到达终态时唤醒原等待调用，不产生额外模型采样。当时验证为 TypeScript 370 项、Python 473 项、Rust 全特性套件及 9 组共同等待场景通过。

## Session 元数据与静止删除（2026-10-29）

[manage-session-metadata-and-deletion](../openspec/changes/archive/2026-10-29-manage-session-metadata-and-deletion/proposal.md) 交付会话 `metadata` 原子创建、只读列举与静止删除。删除操作与输入接纳串行互斥，会话存在在途执行或待触发 loop 调度时拒绝删除而不隐式取消；删除获准后先将目录重命名移出活动集合再清理文件，旧句柄永久失效，允许随后使用相同 `sessionId` 显式重建。当时验证为 TypeScript 369 项、Python 470 项、Rust 全特性套件及 127 项历史共同脚本通过。

## 冻结请求上下文预算（2026-10-29）

[expose-context-budget](../openspec/changes/archive/2026-10-29-expose-context-budget/proposal.md) 按 `requestRef` 暴露原请求的模型窗口上限、已保存输入 token 估值、冻结输出预留、headroom 与剩余空间。查询与供应商实际报告的 `usage` 分离，不触发模型采样、压缩或日志写入。当时验证为 TypeScript 361 项、Python 457 项、Rust 全特性套件通过。

## Reasoning 内容通道（2026-10-29）

[stream-reasoning-content](../openspec/changes/archive/2026-10-29-stream-reasoning-content/proposal.md) 将 Chat Completions 的 `reasoning_content` 接入有序响应块（`blocks`）、流式 attempt 预览、持久响应记录以及历史与 `response` 读取接口；多跳工具续接时保留真实推理块，未接纳的流式片段不在重连后冒充已提交历史。当时验证为 TypeScript 358 项、Python 455 项、Rust 全特性套件通过。

## Session 活动与工具事件（2026-10-29）

[expose-session-activity](../openspec/changes/archive/2026-10-29-expose-session-activity/proposal.md) 从 Journal 派生会话与对话活动视图、在途模型请求与工具状态，并提供 `interactive` 工具值读取与活动观察流。工具摘要事件仅携带元数据而不泄露敏感参数正文。当时验证为 TypeScript 347 项、Python 449 项、Rust 全特性套件通过。

## 显式会话绑定（2026-10-29）

[add-session-rebind](../openspec/changes/archive/2026-10-29-add-session-rebind/proposal.md) 引入按 channel 计算的 `implementationHash`，明确区分 `create`、`open` 与 `recover`。当会话记录的实现哈希与当前进程不一致时，仍允许只读查询与取消，但拒绝直接用新代码继续旧执行；`interactive` 会话可在空闲边界通过 `configure` 授权显式 `rebind` 追加新绑定快照，仅影响后续新输入。当时验证为 TypeScript 339 项、Python 441 项、Rust 全特性套件通过。

## 存储卷进程独占（2026-10-29）

[enforce-storage-ownership](../openspec/changes/archive/2026-10-29-enforce-storage-ownership/proposal.md) 为数据卷引入跨进程独占锁，阻止多个服务进程同时写入同一 `dataDir`，并在关闭后确定释放锁资源。

## 结构化错误与会话配置边界（2026-10-27 至 2026-10-29）

- [add-structured-service-errors](../openspec/changes/archive/2026-10-29-add-structured-service-errors/proposal.md) 与 [simplify-conversation-tool-authority](../openspec/changes/archive/2026-10-29-simplify-conversation-tool-authority/proposal.md)：统一跨语言结构化错误 `code`/`message`/`retryable`/`details`，简化对话工具权限模型。
- [add-session-configuration](../openspec/changes/archive/2026-10-27-add-session-configuration/proposal.md) 与 [audit-session-configuration-boundaries](../openspec/changes/archive/2026-10-27-audit-session-configuration-boundaries/proposal.md)：交付有限配置选项、`skills` 目录选择与整棵输入树共享的模型/工具调用额度，相关审计记录见 [native-sdk-audit.md](native-sdk-audit.md#会话配置与委派预算提交边界复核2026-10-27)。

## 受监督对话委派与用量整合（2026-10-27）

[add-supervised-delegation](../openspec/changes/archive/2026-10-27-add-supervised-delegation/proposal.md)、[integrate-delegation-usage](../openspec/changes/archive/2026-10-27-integrate-delegation-usage/proposal.md) 与 [harden-conversation-delegation](../openspec/changes/archive/2026-10-27-harden-conversation-delegation/proposal.md) 交付父子 conversation 委派（`create`、`observe`、`cancel`、`ask`、`send`），将子对话纳入父输入与根调查的用量聚合范围，并加固 `ask` 闭合快照来源授权与代数上限控制。

## Provider/model 与 token/cache 统计（2026-10-27）

[use-provider-model-identity](../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md) 与 [add-token-cache-statistics](../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md) 将模型标识统一为完整的 `providerId/modelId`，支持不同目录条目映射到相同远端 wire 名称，并按字段确认原则统计输入、输出、缓存读写与推理 token 用量。审计细节见 [native-sdk-audit.md](native-sdk-audit.md#providermodel-与-tokencache-复核2026-10-27)。

## D-J01 至 D-J04：Journal 候选校验与冻结身份加固（2026-10-27）

- **D-J01**（[optimize-journal-candidate-validation](../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md)）：优化热路径写集派生与增量校验，并与完整冷重放校验对拍，详见 [native-sdk-audit.md](native-sdk-audit.md#d-j01候选与校验优化复核2026-10-27)。
- **D-J02**（`preserve-frozen-node-versions`）：阻止重复写入已提交 timeline 节点导致冻结快照被重绑定，详见 [native-sdk-audit.md](native-sdk-audit.md#d-j02旧节点的冻结身份复核2026-10-27)。
- **D-J03 / D-J04**（`freeze-adopted-compaction-records`、`freeze-head-local-source-lookups`）：冻结已采用摘要记录与按固定版本定位的输入/工具来源，详见 [native-sdk-audit.md](native-sdk-audit.md#d-j03--d-j04摘要与来源冻结复核2026-10-27)。

## Timeline 分支、rewind 与遗漏 end 纠正（2026-10-27）

- [add-timeline-branch-rewind](../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/proposal.md)：交付同文件分支、安全点、`rewind` 与 workflow 显式续行，详见 [native-sdk-audit.md](native-sdk-audit.md#timeline-分支rewind-与上下文索引复核2026-10-27)。
- [correct-missing-workflow-end](../openspec/changes/archive/2026-10-27-correct-missing-workflow-end/proposal.md)：当 workflow 调查正常结束输出普通文本但未调用 `end` 时，在原期限与模型调用额度内追加运行时反馈要求补调 `end`，详见 [native-sdk-audit.md](native-sdk-audit.md#遗漏-end-纠正复核2026-10-27)。

## workflow 工具事实与 end 交付（2026-10-26）

[add-committed-tool-facts](../openspec/changes/archive/2026-10-26-add-committed-tool-facts/proposal.md) 与 [add-workflow-end-tool](../openspec/changes/archive/2026-10-26-add-workflow-end-tool/proposal.md) 为 workflow 引入必备本机 `end` 工具、结构化候选提交与已提交工具事实有界分页读取。对抗性复核记录见 [native-sdk-audit.md](native-sdk-audit.md#workflow-end-与工具事实复核初始-010)。

## 核心 SDK 包边界与分发验收（2026-10-26）

[prepare-consumable-core-sdk](../openspec/changes/archive/2026-10-26-prepare-consumable-core-sdk/proposal.md) 收敛三语言公开包导出入口，确立业务应用仅通过打包产物（npm tarball、Python wheel、Rust `.crate`）在源码目录外安装消费的验证制度。复核记录见 [native-sdk-audit.md](native-sdk-audit.md#核心包边界复核初始-010)。

## 五项架构债务处理（2026-10-26）

完成初版三语言实现后，针对五项语言级架构债务进行了独立评估与落地：

| 语言与提案 | 决策与实现结果 |
|---|---|
| TypeScript `evaluate-official-model-sdk` | 对比官方 `openai` SDK 与内置 `fetch`/SSE 解析，确认 typed stream 丢失部分终止边界证据，决定保留自研协议层，不引入额外生产依赖 |
| TypeScript `separate-core-runtime-concerns` | 将持久记录类型、只读投影与完整性校验从运行时调度器中拆分为独立内部模块 |
| Rust `isolate-blocking-storage` | 将文件 I/O 隔离出异步执行器主线程，同时保持单会话提交顺序与 `close` 接管语义 |
| Rust `type-core-records` | 将模型 attempt 状态与累计 usage 改为强类型结构与互斥枚举终态 |
| Python `move-storage-off-event-loop` | 将磁盘写入与重放移至后台线程执行，资格复核与状态发布仍保持在单 `asyncio` 事件循环内 |

## 语言原生架构调整（2026-10-26）

第一轮语言内部改进完成四个提案：TypeScript 可选 MCP 子路径（`make-mcp-optional`）、Rust 共享不可变记录快照（`share-record-snapshots`），以及 Python 日志进程持久性（`fix-journal-process-durability`）与模型 HTTP 客户端复用（`reuse-model-http-client`）。

## 原生 SDK 首次交付验证（2026-10-26，历史记录）

通过 [add-multilanguage-sdks](../openspec/changes/archive/2026-10-26-add-multilanguage-sdks/proposal.md) 将早期单语言原型（`build-durable-generation`、`add-tool-workflows`、`add-interactive-channel`、`add-loop-channel`、`add-blocking-compaction`）扩展为 TypeScript、Rust、Python 三套原生实现，并通过首轮跨语言对抗性审查（见 [native-sdk-audit.md](native-sdk-audit.md)）。
