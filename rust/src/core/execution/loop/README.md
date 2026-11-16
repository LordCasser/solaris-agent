# core/execution/loop:loop 的单轮执行

## 用途:

F8 loop 执行策略——一轮 loop 的工作就是一次普通 workflow 输入:自己的 submission、自己的检查点、自己的对话树。

## 架构位置与职责边界:

- 本目录是 [core/execution](../README.md) 的第四种策略,由 session 的驱动任务按 `SessionKind::Loop` 调用([`session/driver.rs`](../../../session/driver.rs))。
- 轮次执行本身不区分 channel:阶段推进、隔离调查、`end` 候选与工具配对全部由 [workflow](../workflow/README.md) 承担。
- 调度(锚点、固定时间点、下一轮接纳、停止、恢复重算)不在本目录,归 [`session/loop.rs`](../../../session/loop.rs) 与 [`records/loop.rs`](../../../records/loop.rs);本目录不拥有定时器、输入幂等或停止决定。

因 `loop` 是 Rust 关键字,父模块以 `mod r#loop;` 声明,文件名仍是 `loop.rs`;目录按本语言惯例把"模块声明文件 + 同名目录"分开(与 [workflow](../workflow/README.md) 同形),不像 Python 那样只有包目录。

## 当前功能

- `run_loop(session, submission, record)`:把一轮交给 `run_workflow` 驱动到持久终态。
  - 该轮的调度推进与它的终态在**同一批**提交(见 [`session/loop.rs`](../../../session/loop.rs) 的 `terminal_changes`),所以执行侧不记任何定时器状态:成功、失败、受阻或取消的轮都已带上它留给调度的下一个时点。
  - 单轮失败不就地重试——下一轮就是下一个固定时间点。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`../loop.rs`](../loop.rs) | 父模块声明:连接 `run`,再导出 `run_loop`。 |
| [`run.rs`](run.rs) | 单轮驱动入口:委托 `run_workflow`,写明轮次与调度的提交边界。 |

### 委派接线（F7b）：

- `LoopChannel` 与 workflow 一样可声明 `delegation`（声明与装配见 [definitions/README.md](../../../definitions/README.md)），声明随 `as_workflow()` 投影进入 session 的委派绑定。
- 一轮 loop 就是一条普通 workflow 输入，所以轮内调查作为委派树第 0 代父级走的正是 [workflow](../workflow/README.md) 的既有链路：协调工具注入、create/observe(wait)/ask、join 闸门、调查失败与停止的子树同批级联闭合、恢复收养（`adopt_children` 对流程 kind 一视同仁），loop 侧不新增任何执行路径；轮的调度、期限与停止语义不变。
- 端到端验收见 [`../../../../tests/loop.rs`](../../../../tests/loop.rs) 的委派组。

## 共同合同

- [根 openspec](../../../../../openspec/) ·
  - [loop-channel](../../../../../openspec/specs/loop-channel/spec.md) ·
  - [workflow-channel](../../../../../openspec/specs/workflow-channel/spec.md) ·
  - [session-service](../../../../../openspec/specs/session-service/spec.md)

[上一级](../README.md)
