# `core/execution/loop/` — 固定间隔周期执行策略

`loop/` 实现 `loop` 通道的单轮执行入口：将定时调度器在每个触发时间点生成的轮次输入委托给 [workflow/](../workflow/README.md) 引擎驱动至持久终态。

## 架构位置与职责边界

`loop` 通道通过三层模块协同完成固定节拍周期执行：

1. **节拍算术与记录结构（[records/loop.py](../../../records/loop.py)）**：定义 `loop` 调度记录结构与基于首次接纳锚点（`anchorAt + k × intervalMs`）的时间点计算纯函数。
2. **定时器生命周期与轮次接纳（[session/loop.py](../../../session/loop.py)）**：管理首次外部输入接纳、事件循环定时器挂载、到点轮次生成（跳过已错过的历史点，绝不重叠或补跑）、双粒度取消（`scope="session"` 永久停止整个调度 vs `scope="current-turn"` 仅取消当前轮）以及进程重启后的显式 `recover` 重算。
3. **单轮工作流驱动（本目录 [run.py](run.py)）**：每一轮均作为一条拥有独立 `requestId`（`loop-<scheduledAtMs>`）、独立截止时间与独立检查点命名空间（`conversation:investigation:r<round>:<key>`）的 `workflow` 输入运行，完整复用 `run_workflow` 的阶段推进、直接请求、隔离调查、工具批次与受监督委派能力。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出 `run_loop` |
| [run.py](run.py) | 实现 `run_loop(session, submission, record)`：将当前激活的 `loop` 轮次交由 `run_workflow` 执行，轮次终态与调度推进由会话层在同一批次原子提交 |
