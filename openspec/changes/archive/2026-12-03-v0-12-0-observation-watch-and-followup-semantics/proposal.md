# Change: v0.12.0 — 观测面与 WatchHub 补全（工具入参、Async ReAct 调度、产物溯源、步级用量）、binding-only `followUp` 语义收口与 Rust `Send` Future 加固

## Why

Grow v3 在真实终端长期运行 `solaris-agent v0.11.1`（开启 `ToolSchedulingOptions` 异步 ReAct 与多步 Goal 模式）时，暴露出 **2 个明确的运行时缺陷** 与 **4 处只读观测面 / `WatchHub` 契约空白**：

1. **三语言 binding-only `followUp` 幽灵空轮次缺陷**：当对话活跃（`lifecycle = "active"`）时排队不含 `message` 的 binding-only `followUp`（例如运行中切换 `model`/`effort`/`skills`），轮次结束后的排空路径未检查 `hasMessage`，无条件新建并启动零新增 `user` 消息的空轮次（连续排队 N 条启动 N 个幽灵轮次）；三语言深潜审计进一步发现：TypeScript 在 `idle` 态提交 binding-only `followUp`/`steer`/非空 `interrupt` 同样错起空轮次，且其提交期全量 `nextBinding` 快照会在多条排队指令间互相覆盖；Python/Rust `when_idle` 绕过 `compatible` 漂移守卫、`recover` 的 `elif` 顺序跳过有 `added_receipts` 的队列排空，Rust 排空路径还漏查 `wake: "always"` 收件箱。
2. **Rust `Session::resume` / `ConversationHandle::resume` 返回 `!Send` Future 与持锁死锁风险**：`rust/src/session/directive/control.rs:31-33` 的 `if let Some(...) = self.drivers.lock().unwrap()...` 跨 `.await` 持有 `std::sync::MutexGuard`，在 `tokio::spawn` / `JoinSet::spawn` 下无法编译且存在并发锁死锁风险。
3. **场景 1（排队中与内置系统工具运行期拿不到 `callId` 与入参）**：Serial 泳道排队中工具（`dispatchStarted: false`）与所有 SDK 内置工具（`read_artifact`、`search_skills`、`search_tools`、`recall_context`、`conversation_*`、`task_board`、`background_task`）从未向宿主 `execute()` 回调，而 `WatchHub` `type: "tool"` 与 `toolFacts`/`toolFactsByRefs` 均不暴露 `callId` 与入参（且 TS `call:<callRef>` 缺顶层 `callId`），导致 TUI 无法渲染排队命令与内置工具参数。
4. **场景 2（Async ReAct 跨步调度状态不可观测）**：`WatchHub` `type: "tool"` 与 `toolFacts`/`toolFactsByRefs` 均未暴露 `schedule`（`batchRef`、`ack: "running" | "queued"`、`delivered: boolean`）；同时 TypeScript 未将 `schedule.delivered = true` 持久化回 `call:<callRef>`，Python `watch.py` 差量过滤静默吞掉了 `schedule.ack` 与 `schedule.delivered` 变更事件。
5. **场景 3（`read_artifact` 产物零磁盘 I/O 溯源）**：模型连续分页读 `p1.<sha256>` 时宿主难以展示人类可读来源；三语言 `SecondaryMetaIndex` 内存中实际已持有完整溯源元数据（`callRef`、`toolName`、`conversationId`、`turnId`、`requestRef`、`model`、`purpose`、`messageIndex`、`role`），无需升版 `INDEX_VERSION` 即可提供 O(1) 零盘读 `artifactSource` 与 `ArtifactSlice.source`。
6. **场景 4（单 Turn 长跑期间实时步级 Token / Cache 用量观测）**：单 Turn 连续 30+ 步长跑期间 `WatchHub` 忽略 `attempt:*` 提交，宿主在 `turn_completed` 前全程看不到用量推进；同时审计发现 Python/Rust `commit_accounting_changes` 绕过 `WatchHub`、TypeScript `commitInternal` 向 `WatchHub` 传递未合入 `AttemptObservation` 的原始批次。

## What Changes

本次变更为 **`v0.12.0`**（minor），**继续沿用 `SESSION_SCHEMA_VERSION = 6` 与三语言当前 `INDEX_VERSION` 不变，零新增第三方依赖**，同步升版 3 项共同 Schema（`async-execution-engine@0.4.0`、`session-service@0.12.0`、`tool-conversations@0.11.0`，其余 9 项维持原版）：

- **`async-execution-engine@0.4.0`**：
  - 规范 `followUp` 与 binding-only `Directive` 的空闲直写、FIFO 排队与轮后循环吸收语义（零幽灵空轮次、按 FIFO 顺序合并绑定增量与 `BINDING_KEY` 对账、纯绑定排空后补发安全点并唤醒 `whenIdle`、排空后续接检查 `wake: "always"` 收件箱、尊重 `implementationIncompatible` 漂移守卫与 `recover()` 统一排空）；
  - 消除 TypeScript `nextBinding` 快照互相覆盖缺陷与 `idle` 态 binding-only 幽灵轮次；消除 Rust `Session::resume` 跨 `.await` 持锁并建立全部 46 个 Rust 公开 `async fn` 的编译期 `Send` 守卫。
- **`tool-conversations@0.11.0`**：
  - 统一三语言 `call:<callRef>` 持久记录携带顶层 `callId`（TypeScript 兼容旧 v6 缺省记录并回退 `schedule.callId`）；
  - 扩展 `ToolFact`（`toolFacts` 与 `toolFactsByRefs`）默认元数据：`callId?`、`argumentsBytes?`、`argumentsArtifactRef?`、`argumentsOversized?`、`preparedArtifactRef?`、`schedule?: { batchRef, ack?: "running" | "queued", delivered?: boolean }`（默认仍零 `artifacts/` 磁盘读取）；
  - 为 `toolFacts`（`Session`、`SessionInspector`；Rust 新增非破坏性 `tool_facts_with_options`）与 `toolFactsByRefs`（`Session`、`ConversationHandle`、`SessionInspector`）新增可选 **`includeArguments?: boolean`**（默认 `false`），开启时返回 `rawArguments?`（内联或经 SHA-256 验签加载外置参数产物）与 `prepared?`（非 `null` 时返回，外置经 SHA-256 验签加载；缺失/符号链接/篡改报 `503 artifact-unavailable`）；
  - 统一三语言 Async ReAct `schedule.delivered = true` 落盘与 `call.status` 5 态权威契约（`'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded'`）。
- **`session-service@0.12.0`**：
  - `WatchStream` 扩展至 **16 类事件族**：
    - 增强 **`tool`** 事件：统一携带 `requestId`、`callId?`、`errorCode?`、`error?`、`effectUncertain?`、`argumentsBytes?`、`argumentsOversized?`、`schedule?: { batchRef, ack?: "running" | "queued", delivered?: boolean }`，以及严格有界的 **`rawArguments?`**（仅当参数内联且 UTF-8 `<= 4096` 字节时附带完整 JSON 字符串；超过 4096 字节、外置或超限时省略，严禁半截截断 JSON），修复 Python `watch.py` 差量过滤丢失 `schedule.ack`/`delivered`；同步补齐 Rust `tool_progress` 的 `summary` 字段与三语言对齐；
    - 新增第 16 类事件 **`usage`**：统一三语言 `RequestPurpose` 包含 `'probe'`（对齐 TS `probe()` 由 `'sideband'` 收口为 `'probe'`），Python 与 Rust 将协议确认的 `finalFields` 透传落盘至终态 `attempt:*`；凡任意 `attempt:*`（覆盖 `turn`/`sideband`/`probe`/`compaction`/`recall`，含 `commit_accounting_changes` 路径与 TS 合入 `AttemptObservation` 后的批次）落盘至终态（`succeeded | failed | cancelled | interrupted`）且携带至少一项合法非负安全整数计量字段时，在同批终态 `turn_*` 之前派生 `{ type: "usage", commitSeq, conversationId, turnId?, requestRef, attempt, purpose, model, status, usage, finalFields? }`（计入统一 128 条 / 1 MiB 观察缓冲并遵守 `conversationId` 过滤）；
  - 新增纯内存零磁盘 I/O 产物溯源接口 **`Session.artifactSource(artifactRef, options?)` / `SessionInspector.artifactSource(artifactRef, options?)`**（Python/Rust `artifact_source`），并在 `readArtifact` 返回的 `ArtifactSlice` 上同步附带同一 `source: ArtifactSource` 字段（明确三语言统一的确定性 CAS 决胜序与 Tier (d) `CallMeta.receiptImageRefs` 优先顺序；不改写面向模型的 `read_artifact` 工具回执）。

## Impact

- Affected specs: `openspec/specs/async-execution-engine/spec.md` (`0.3.0 -> 0.4.0`), `openspec/specs/session-service/spec.md` (`0.11.0 -> 0.12.0`), `openspec/specs/tool-conversations/spec.md` (`0.10.0 -> 0.11.0`).
- Affected code: `typescript/`, `python/`, `rust/` 三语言原生实现、测试套件、源码外包消费验证与三层文档；核心零新增第三方依赖；完全兼容既有 `0.9.0`–`0.11.1` `SESSION_SCHEMA_VERSION = 6` 会话数据卷。
