# `runtime/execution/dispatch/` — 分泳道工具准入与域工具执行体（L4）

本目录承载 [../dispatch.rs](../dispatch.rs) 在 Phase 4–6 的各泳道准入及域工具执行实现，使单文件复杂度受控且各泳道语义清晰隔离。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [builtins.rs](builtins.rs) | Lane 2 `ask_user` 准入（挂起写盘保留原 `createdAt` 与 `schedule`）、其余内置工具准入（`read_artifact({ artifactRef })` 终态分页、`recall_context`、`search_tools`、`search_skills`、保 KV Cache `load_skill({ id })` 零 `loadedSkills` 改写与零 `schedule.content` 写入、`task_board`、`background_task`）及内置执行分发 `execute_builtin` |
| [collaboration.rs](collaboration.rs) | 跨对话协作工具准入（`conversation_observe`/`spawn`/`send`/`cancel`/`ask`），在 `BatchAdmit` 同步接入 `DependencyWaitGraph` 死锁检测 |
| [domain_admit.rs](domain_admit.rs) | 域工具（Lane 3 并发 / Lane 4 串行）准入：JSON Schema 与 `parse` 校验、Point 1 审批前 `toolFingerprint` 原子复核、`ApprovalGate` 挂起等待（保留原 `createdAt` 与 `schedule`）与后台分离入队 |
| [domain_exec.rs](domain_exec.rs) | 域工具执行体 `run_domain_body`：Point 2 写 `dispatchStarted` 锁内复核、登记 `InFlightCallGuard`、Tier 2 `ToolWatchdog`、发射含 512 字符 `summary` 与 `progress` 的 `tool_progress` 事件、前台超时转后台分离、证据与多模态投影落盘 |
