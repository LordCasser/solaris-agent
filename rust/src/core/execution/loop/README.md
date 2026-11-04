# core/execution/loop:loop 的单轮执行

**用途**:F8 loop 执行策略——一轮 loop 的工作就是一次普通 workflow 输入:自己的 submission、自己的检查点、自己的对话树。

**架构位置与职责边界**:本目录是 [core/execution](../README.md) 的第四种策略,由 session 的驱动任务按 `SessionKind::Loop` 调用([`session/driver.rs`](../../session/driver.rs))。轮次执行本身不区分 channel:阶段推进、隔离调查、`end` 候选与工具配对全部由 [workflow](../workflow/README.md) 承担。调度(锚点、固定时间点、下一轮接纳、停止、恢复重算)不在本目录,归 [`session/loop.rs`](../../session/loop.rs) 与 [`records/loop.rs`](../../records/loop.rs);本目录不拥有定时器、输入幂等或停止决定。

因 `loop` 是 Rust 关键字,父模块以 `mod r#loop;` 声明,文件名仍是 `loop.rs`;目录按本语言惯例把"模块声明文件 + 同名目录"分开(与 [workflow](../workflow/README.md) 同形),不像 Python 那样只有包目录。

## 当前功能

- `run_loop(session, submission, record)`:把一轮交给 `run_workflow` 驱动到持久终态。该轮的调度推进与它的终态在**同一批**提交(见 [`session/loop.rs`](../../session/loop.rs) 的 `terminal_changes`),所以执行侧不记任何定时器状态:成功、失败、受阻或取消的轮都已带上它留给调度的下一个时点。单轮失败不就地重试——下一轮就是下一个固定时间点。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`../loop.rs`](../loop.rs) | 父模块声明:连接 `run`,再导出 `run_loop`。 |
| [`run.rs`](run.rs) | 单轮驱动入口:委托 `run_workflow`,写明轮次与调度的提交边界。 |

**已知偏离（跨语言）**：Python/TS 的 loop 声明带 `delegation`，且它们的调查已接好委派父方；Rust 的 `LoopChannel` 暂不支持 `delegation`。根因不是 loop 调度的限制，而是 Rust 侧调查作为委派父方的**执行接线**尚未交付：`WorkflowChannel` 现在已可声明 `delegation`（声明与装配见 [definitions/README.md](../../../definitions/README.md)），但装配出的绑定不进入流程 kind 的 session，`session/workflow.rs` 的闭合不做 child 级联，恢复也不收养调查树；loop 因此仍不声明该字段。补齐归后续 F7b 同构任务，登记在根 `openspec/changes/rewrite-native-sdks/tasks.md`。一轮 loop 的其他执行语义与 Python/TS 一致。

## 共同合同

- [根 openspec](../../../../openspec/) · [loop-channel](../../../../openspec/specs/loop-channel/spec.md) · [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md) · [session-service](../../../../openspec/specs/session-service/spec.md)

[上一级](../README.md)
