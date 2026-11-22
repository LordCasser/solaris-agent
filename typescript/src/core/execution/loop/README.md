# `core/execution/loop/` — 固定间隔周期执行策略

`loop/` 实现 `loop` 通道的单轮执行入口：将定时调度器在每个触发时间点生成的轮次输入交由 [workflow/](../workflow/README.md) 引擎驱动。

## 架构位置与职责边界

`loop` 通道通过三层模块协同完成固定节拍周期执行：

1. **节拍算术与记录结构（[records/loop.ts](../../../records/loop.ts)）**：定义 `loop` 调度记录结构与基于首次接纳锚点（`anchorAt + k × intervalMs`）的时间点计算纯函数。
2. **定时器生命周期与轮次接纳（[session/loop.ts](../../../session/loop.ts)）**：管理首次外部输入接纳、进程内定时器挂载、到点轮次生成（跳过已错过的历史点，绝不重叠或补跑）、双粒度取消（`scope: "session"` 永久停止整个调度 vs `scope: "current-turn"` 仅取消当前轮）以及进程重启后的显式 `recover` 重算。
3. **单轮工作流驱动（本目录 [run.ts](run.ts)）**：每一轮均作为一条拥有独立 `requestId`（`loop-<scheduledAtMs>`）、独立截止时间与独立检查点命名空间（`conversation:investigation:r<round>:<key>`）的 `workflow` 输入运行，复用 `runWorkflow` 的完整阶段推进、直接请求、隔离调查、工具批次与受监督委派能力。

## 核心特征

- **轮间上下文完全隔离**：每轮启动时均从头执行通道的 `initial(content)` 生成初始检查点，调查对话记录键带有轮次前缀 `r<round>`，因此不同轮次之间的同名稳定 `key` 互不命中缓存，前一轮的对话历史也不会流入下一轮。
- **单轮失败不终止长期调度**：轮内的普通模型错误、输出校验失败、调用配额耗尽或单轮超时仅使当前轮次 `Submission` 以 `failed` 收尾，同时将调度器的 `nextAt` 推进到严格晚于收尾时刻的下一个固定时间点继续等待；仅当接纳前发生 `execute` 授权未知时，调度器才进入 `blocked` 状态等待显式恢复。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [run.ts](run.ts) | 导出 `runLoop`：将当前激活的 `loop` 轮次委托给 `runWorkflow` 执行，轮次终态与调度推进由底层 `WorkflowPort` 在同一批次原子提交 |
