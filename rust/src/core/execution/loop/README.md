# `core/execution/loop/` — 固定间隔周期执行策略

`loop/` 实现 `loop` 通道的单轮执行入口：将定时调度器在每个触发时间点生成的轮次输入委托给 [workflow/](../workflow/README.md) 引擎驱动至持久终态。

## 架构位置与职责边界

由于 `loop` 是 Rust 语言关键字，本子模块的父模块在 `core/execution.rs` 中以 `mod r#loop;` 声明，对应顶层文件 [../loop.rs](../loop.rs)。`loop` 通道通过三层模块协同完成固定节拍周期执行：

1. **节拍算术与记录结构（[records/loop.rs](../../../records/loop.rs)）**：定义 `loop` 调度记录结构与基于首次接纳锚点（`anchorAt + k × intervalMs`）的时间点计算纯函数。
2. **定时器生命周期与轮次接纳（[session/loop.rs](../../../session/loop.rs)）**：管理首次外部输入接纳、进程内定时器挂载、到点轮次生成（跳过已错过的历史点，绝不重叠或补跑）、双粒度取消（`CancelScope::Session` 永久停止整个调度 vs `CancelScope::CurrentTurn` 仅取消当前轮）以及进程重启后的显式 `recover` 重算。
3. **单轮工作流驱动（本目录 [run.rs](run.rs)）**：每一轮均作为一条拥有独立 `requestId`（`loop-<scheduledAtMs>`）、独立截止时间与独立检查点命名空间（`conversation:investigation:r<round>:<key>`）的 `workflow` 输入运行，完整复用 `run_workflow` 的阶段推进、直接请求、隔离调查、工具批次与受监督委派能力（含轮内调查作为第 0 代委派父级）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../loop.rs](../loop.rs) | 父模块声明，连接 `run` 并重导出 `run_loop` |
| [run.rs](run.rs) | 实现 `run_loop`：将当前激活的 `loop` 轮次交由 `run_workflow` 执行，轮次终态与调度推进由会话层在同一批次原子提交 |
