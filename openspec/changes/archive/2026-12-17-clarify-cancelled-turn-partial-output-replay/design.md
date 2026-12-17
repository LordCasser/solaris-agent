## Context

在 Solaris 现行架构（`async-execution-engine@1.1.0`、`session-service@1.3.0`）中：
- 流式采样期间产生的 `WatchEvent(type: "delta", kind: "text" | "reasoning")` 是实时转发给在线观察者的内存瞬态流，严格不逐 token 刷写 `journal.jsonl`；
- 历史记录在 `journal.jsonl` 中按职责清晰分离为四类一等实体：
  1. `conv:<cid>:msg:<index>`：模型可见的规范对话历史（`user` / `assistant` / `tool` / `event`），由 `llm/projection` 投影给上游网关并由 `ContextUnit` / `CompactionView` 按连续物理下标分区压缩；
  2. `conv:<cid>:turn:<turnId>`（`TurnRecord`）：轮次生命周期与终态结果实体（`running` / `completed` / `failed` / `cancelled`），按分支随时间线演进，天然受 `rewind`、`forkSession` 与无锁 `inspectSession` 管理，**永不进入 `llm/projection` 或 `CompactionView`**；
  3. `request:<ref>` / `attempt:<ref>:<k>`：冻结请求与单次尝试执行/计量审计记录；
  4. `call:<callRef>` / `delegation:<callRef>` / `interaction:<id>`：工具、委派与人机交互记录。
- 此前当用户在模型已流式吐出可见内容后调用 `directive("cancel", ...)`（或 `conversations.terminate()` 终止活跃流式对话）时，内存中已累积的 `delta` 直接丢弃，`TurnRecord` 仅保存 `status: "cancelled"`，导致在线 TUI 与 `--resume` / `inspectSession` / 导出视图割裂。

## Architectural Decision: Why Option B on `TurnRecord` (`TurnRecord.partialOutput`)

对比立项阶段提出的三种方案与两种落盘载体，最终采用 **Option B（`TurnRecord.partialOutput` 载体）**：

| 方案 | 核心权衡与裁决 |
|---|---|
| **Option A（零半截正文入账）** | **否决**：Solaris 既有 `StoredMessage.turnId` + `turns()` 已能识别已取消轮次，但用户取消前已读到的 80 行草稿在 `--resume` 后仍彻底丢失；若再向 `msg:*` 写入 `role: "event"` 仅标取消，则会违背 `role: "event"` 全量投影不变量。 |
| **Option C（提交为模型可见 `assistant` 消息）** | **否决**：交互式编码 Agent 中按 `Esc` 多数是因为模型答偏或走错方向，默认将未完成残片送入下一轮 LLM 上下文会毒化后续推理、浪费配额，且对仅吐出 `reasoning` 的长思考模型（无 Anthropic `signature` / 无 Responses `encrypted_content`）完全无解。 |
| **Option B（写入 `conv:<cid>:msg:*` 并在 `llm/projection` 跳过）** | **否决**：破坏 `msg:*`“全量为模型可见规范历史”的单一职责；会导致 `CompactionView` 的连续 `[startMsgIndex..endMsgIndex]` 与 `ContextUnit` / `recall_context` 出现空洞或泄漏取消草稿进压缩摘要；且需改动三协议 × 四语言 `llm/projection`、`estimateInputTokens`、`SecondaryMetaIndex` 与封闭 `MessageRole`/`RUNTIME_EVENT_KINDS`。 |
| **Option B（落盘于 `conv:<cid>:turn:<turnId>.partialOutput`）** | **采纳**：① 完美契合 `TurnRecord` 的实体归属（`completed -> output`、`failed -> error`、`cancelled -> partialOutput?`）；② 零改动三协议 `llm/projection`、`CompactionView`、`ContextUnit`、`estimateInputTokens`、`SecondaryMetaIndex`、`SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7；③ 天然支持 `rewind`、`forkSession` 与无锁 `inspectSession`；④ 因严格仅供展示，可安全保留去除了线层签名的纯文本 `reasoning` 块，完整覆盖长思考模型仅思考阶段取消场景；⑤ 携带精确 `afterMessageIndex`，任意 `messagesPage` 分页模式下均可 O(1) 原位还原渲染。 |

## Goals / Non-Goals

**Goals:**
- 在四语言（TypeScript / Python / Rust / Go）的 `TurnRecord` 上定义完全一致的 `partialOutput?: TurnPartialOutput` 持久化与只读投影契约。
- 确保流式采集期内存有界、落盘防 `413`、UTF-8 与孤立代理对安全、`text` 与 `reasoning` 预算独立隔离、前缀严格单调。
- 严格区分主动取消/终止当前在途流与重试旧尝试、`interrupt`、工具参数流、旁路流及崩溃恢复。
- 为下游宿主提供 O(1) 分页定位锚点 `afterMessageIndex`，使 `--resume`、`messagesPage`（含 `before`/`after`/`around`）与 `inspectSession` 无须自建影子存储即可准确还原。

**Non-Goals:**
- **不将** `partialOutput` 注入下一轮 `llm/projection`、`CompactionView`、`recall_context` 或 `delegation_settled`；
- **不改动** `conv:<cid>:msg:*` 结构、`MessageRole`、`RUNTIME_EVENT_KINDS`、`WatchEvent(turn_cancelled)` 负载、`SESSION_SCHEMA_VERSION = 7` 或 `implementationHash` v7；
- **不为** `failed` 轮次或崩溃 `recover()` 合成 `partialOutput`；
- **不引入** 新的外部 artifact 文件类型（严格内联有界于 `TurnRecord`）。

## Exact Contract & Data Shape

### 1. Schema (`TurnPartialOutput`)

```json
{
  "text": "concatenation of all retained type=='text' blocks (empty string if reasoning-only)",
  "blocks": [
    { "type": "reasoning", "text": "..." },
    { "type": "text", "text": "..." }
  ],
  "requestRef": "<frozen request ref>",
  "attempt": 1,
  "afterMessageIndex": 2,
  "truncated": false
}
```

字段不变量：
- `blocks`：非空有序数组（`1 <= blocks.length <= 64`），每项仅含 `{ type: "text" | "reasoning", text: string }` 且 `text.length > 0`；**严禁**携带 `signature`、`redactedData`、`encryptedContent`、`reasoningId`、`reasoningFormat`、`reasoningSummary` 或任何工具调用片段。
- `text`：恒等于 `blocks` 中所有 `type === "text"` 项的 `text` 顺序拼接（若仅保留了 `reasoning` 块，则 `text === ""`）。
- `requestRef` & `attempt`：严格对应产生该流式草稿的当前被取消尝试 `attempt:<requestRef>:<attempt>`（1-based 整数），与 `WatchEvent(type: "delta")` 的 `(requestRef, attempt)` 完全一致。
- `afterMessageIndex`：取消提交完成后该对话最后一条持久化消息的 0-based 物理 `StoredMessage.index`（即取消提交后 `nextConv.messageCount > 0 ? nextConv.messageCount - 1 : null`；涵盖取消提交同批物化的 `stagedEvents`）。任何 `messagesPage` 分页结果中，宿主仅需匹配 `msg.index === turn.partialOutput.afterMessageIndex`（或 `null` 时置于首部）即可 O(1) 确定性安放该取消草稿。
- `truncated`：布尔值；当任一类型的流式增量因超出字节上限或块数上限被截断/丢弃时为 `true`，否则为 `false`。
- 若当前被取消尝试未收到任何非空 `text`/`reasoning` 增量（`blocks.length === 0`），则 `TurnRecord` 与 `turns()` **完全省略 `partialOutput`**。

### 2. Deterministic Streaming-Time Bounding (`PartialOutputBuffer`, Layer 1)

四语言在 L1 `records` 层提供零 I/O 纯缓冲器与规范化常量：
- `MAX_PARTIAL_OUTPUT_TEXT_BYTES = 65_536`（`64 KiB`，按 `serializedInnerJsonBytes` 计量）
- `MAX_PARTIAL_OUTPUT_REASONING_BYTES = 32_768`（`32 KiB`，按 `serializedInnerJsonBytes` 计量）
- `MAX_PARTIAL_OUTPUT_BLOCKS = 64`

预算与截断规则（逐 `delta` 流式执行，确保运行期内存恒有界且单条 `TurnRecord` 绝不触发 `413 record-too-large`）：
1. 每次进入新尝试（`attemptNumber = 1, 2, ...`）时创建全新的 `PartialOutputBuffer(requestRef, attemptNumber)`；前一次重试失败尝试的缓冲随尝试结束自然丢弃。
2. 每收到一条 `delta`（`kind ∈ { "text", "reasoning" }`、规范化 `blockIndex`、非空 `text`）：
   - 先做 UTF-8 / 孤立代理对净化（TS `sanitizeUtf8String`、Python 代理对替换、Rust 原生 UTF-8、Go `strings.ToValidUTF8`）；净化后为空则跳过。
   - 检查该 `kind` 是否已耗尽（`exhausted[kind]`）：若已耗尽则置 `truncated = true` 并直接返回（保证**严格前缀单调性**：一旦某类型因剩余字节放不下某个多字节字符而截断，后续短字符绝不会跳过该字符继续拼入）。
   - 若与尾块 `(type, blockIndex)` 一致则追加至尾块，否则需新开块；若 `blocks.length >= MAX_PARTIAL_OUTPUT_BLOCKS`，置 `truncated = true` 并返回（不设另一类型耗尽，但也不再开新块）。
   - 计算 `chunkBytes = serializedInnerJsonBytes(clean)` 与 `remaining = cap[kind] - used[kind]`：
     - `chunkBytes <= remaining`：整段追加并累加 `used[kind] += chunkBytes`；
     - `chunkBytes > remaining`：置 `truncated = true`、`exhausted[kind] = true`，用 UTF-8 码点安全的 `serializedPrefix(clean, remaining)` 提取前缀；若前缀非空则追加并更新 `used[kind]`。
3. **最坏物理体积保证**：`blocks` 中 `text` 序列化字节 `<= 64 KiB`、`reasoning` `<= 32 KiB`，加上冗余 `text` 字段 `<= 64 KiB` 与 64 块元数据外壳 `<= ~3 KiB`，整块 `partialOutput` 序列化 JSON 最坏体积恒 `<= ~165 KiB`（远低于 `512 KiB` `CLOSE_BATCH_CAP_BYTES` 与 `1 MiB` `MAX_RECORD_BYTES`）。
4. **独立配额保证**：长思考模型（如 `xhigh`）输出 `> 32 KiB` `reasoning` 后再输出 `text` 时，`reasoning` 截断绝不挤占 `text` 的 `64 KiB` 独立预算。

### 3. Complete Lifecycle & Phase Capture Matrix

| 发生取消/终止时的相位或路径 | 行为与 `partialOutput` 预期 |
|---|---|
| `Sampling` 某尝试已收到非空 `text`/`reasoning` `delta`，被 `directive("cancel")` / `cancelConversation()` 中止（含流刚收尾但命中取消竞态分支） | 在提交 `attempt` 终态**之前**从该尝试的 `PartialOutputBuffer` 冻结草稿，由 `cancelTurn` 绑定 `afterMessageIndex` 原子写入 `TurnRecord.partialOutput` |
| `Sampling` 某尝试已收到非空 `delta`，且活跃对话被 `conversations.terminate()` / `conversation_terminate` 终止 | 驱动中止退出前冻结草稿，由 `terminate` Phase 3 结算 `running -> cancelled` 轮次时绑定 `afterMessageIndex` 写入 `TurnRecord.partialOutput` |
| `Sampling` 收到 `0` 条 `text`/`reasoning` `delta`（含尚未首字返回，或仅在流式生成 `tool_call` 参数） | 省略 `partialOutput` |
| `attempt:1` 吐出 `delta` 后失败并触发 `attempt_retry(hadDelta: true)`，在退避休眠期或 `attempt:2` 首字前被 `cancel` | 省略 `partialOutput`（`attempt:1` 草稿已在失败重试时丢弃） |
| `attempt:1` 重试后 `attempt:2` 吐出新 `delta` 并被 `cancel` | 仅持久化 `attempt:2` 的 `partialOutput`（`attempt: 2`） |
| 多步工具循环 Step 1 已落盘 `assistant(toolCalls)` + `tool` 回执，Step 2 流式总结中途被 `cancel` | Step 1 消息与工具事实完全不变；`TurnRecord.partialOutput` 仅保存 Step 2 的取消草稿，且 `afterMessageIndex` 指向 Step 1 末条消息（或取消同批物化的末条 `stagedEvent`） |
| `interrupt([message(...)])` 或 `interrupt([])`（进入 `Paused`）中止流 | 清除当前尝试草稿，**不**持久化 `partialOutput`；后续在 `Paused` 态执行 `cancel` 亦不残留旧草稿 |
| `BoundaryCommit` / `BlockingCompact` / `BatchAdmit` / `Coalescing` / `SuspendedWait` / `PairReceipts` / `CompletionGate` / `Paused` 态被 `cancel` | 无活跃主轮流式草稿，省略 `partialOutput` |
| `sideband` / `probe` / `compaction` / `recall` 旁路采样被中止 | 非主轮输出，不影响任何 `TurnRecord` |
| 进程崩溃（`SIGKILL`）后 `recover()` 结算遗留 `running` 轮次 | 无内存草稿，省略 `partialOutput` |

### 4. Language-Idiomatic Public Exposure

- **TypeScript**：导出 `PartialOutputBlock`、`TurnPartialOutput`、`MAX_PARTIAL_OUTPUT_TEXT_BYTES`、`MAX_PARTIAL_OUTPUT_REASONING_BYTES`、`MAX_PARTIAL_OUTPUT_BLOCKS`；`TurnResultView` 的 `'cancelled'` 分支新增 `readonly partialOutput?: TurnPartialOutput`；`projectTurnView` 返回深克隆副本。
- **Python**：在 `records/partial_output.py` 提供 `PartialOutputBuffer` 与常量，公开模块导出 `MAX_PARTIAL_OUTPUT_TEXT_BYTES` / `MAX_PARTIAL_OUTPUT_REASONING_BYTES` / `MAX_PARTIAL_OUTPUT_BLOCKS`；`turns()` 返回包含 `"partialOutput"` 字典（深拷贝隔离，不存在时省略）。
- **Rust**：在 `records/partial_output.rs` 提供 `PartialOutputBuffer`、`PartialOutputBlock`、`TurnPartialOutput` 与常量，并在 crate 根导出类型与常量；`turns()` 返回的 `Value` 保留 `"partialOutput"` 对象（不存在时省略）。
- **Go**：在 `internal/records/partial_output.go` 提供 `PartialOutputBuffer`、`PartialOutputBlock`、`TurnPartialOutput` 与常量，并在 `internal/records/summary.go` 的 `TurnRecord` 与根包 `solarisagent` 导出 `PartialOutputBlock`、`TurnPartialOutput` 及常量（受 `export_audit_test.go` 守卫）；`Turns()` / `TurnsInBranch()` 返回包含 `"partialOutput"` 的深拷贝映射（不存在时省略）。

## Risks / Trade-offs

- **风险**：TypeScript 中 `attempts.ts` 会在 `attempt` 终态提交回调中调用 `observation.discard()`。
  - **缓解**：四语言统一在 `sampling` 内维护独立于 `AttemptObservation.preview` 的 `PartialOutputBuffer`（TS 通过 `AttemptObservation` 轻量增量钩子直喂 `PartialOutputBuffer`），并在 `attempt` 终态提交前/取消分支即冻结草稿，彻底消除时序竞争。
- **风险**：上游或宿主若把 `partialOutput` 误解为下一轮模型可见历史，可能产生心智偏差。
  - **缓解**：在根规格明确规定 `partialOutput` 为**严格只读展示/回放字段（永不入模型上下文）**，下游 UI 应以视觉样式（如置灰标注“已取消，未纳入模型上下文”）与已提交 `assistant` 消息区分。
