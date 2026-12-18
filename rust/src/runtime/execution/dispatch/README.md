# `runtime/execution/dispatch/` — 分泳道工具准入与域工具执行体（L4）

本目录承载 [../dispatch.rs](../dispatch.rs) 在 Phase 4–6 的各泳道准入及域工具执行实现，使单文件复杂度受控且各泳道语义清晰隔离。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [builtins.rs](builtins.rs) | Lane 2 `ask_user` 准入（挂起写盘保留原 `createdAt`、`schedule` 与 `replay: "safe"`）、其余内置工具准入（`read_artifact({ artifactRef })` 动态 `effective_limit` 终态分页、同步纯本地 `recall_context`［结合 `compute_effective_recall_budget` 保障 `serialized_inner_json_bytes <= effective_recall_budget`、`store_evidence` 与 `continuation: None`，零 `p1.` 二次包装、零 LLM 调用］、`search_tools`、`search_skills`、保 KV Cache `load_skill({ id })` `max(32 KiB, effective_limit)` 并发有界回执与零 `loadedSkills`/`schedule.content` 写入、`task_board` 含 `closed || closing` 写盘守卫、`background_task`）及内置执行分发 `execute_builtin`；失败时经 `bounded_error_receipt_and_record` 保留结构化 `details`（对 `ModelError` 经 `public_diagnostics` 脱敏）。`search_tools` 只在状态锁内取有效池，锁外完成排序与选择 |
| [collaboration.rs](collaboration.rs) | 跨对话协作工具准入（`conversation_observe`［含归属当前轮已结案未见委派立即唤醒判据］/`spawn`［回执附 `{model, effort?, turnId?, delegationRef?}`］/`delegate`［第 8 协作工具，`1 delegation = 1 dedicated Turn`］/`configure`/`send`/`cancel`/`close`/`ask`），在 `BatchAdmit` 同步接入统一 `DependencyWaitGraph` 死锁检测（`observe`/`delegate` 在 `explicit ∪ activeDelegation` 检环、`ask` 在 `explicit` 检环），经 `collaboration_error_receipt_and_record` 按调用方 `can_spawn` 能力构造精简 `message`、保留纯结构 `details` 并受 `ERROR_CONTENT_MAX_BYTES` 约束 |
| [domain_admit.rs](domain_admit.rs) | 域工具（Lane 3 并发 / Lane 4 串行）准入：JSON Schema 与 `parse` 校验、Point 1 审批前 `toolFingerprint` 原子复核、`ApprovalGate` 挂起等待（保留原 `createdAt`、`schedule` 与持久化 `replay`，向 `TurnScheduler::track_approval_monitor` 登记分离审批监视任务供关闭中止）与后台分离入队（向 `run_domain_body` 透传 `effective_limit`） |
| [domain_exec.rs](domain_exec.rs) | 域工具执行体 `run_domain_body`：Point 2 写 `dispatchStarted` 与持久化 `replay` 锁内复核（含 `closed || closing` 守卫）、登记 `InFlightCallGuard`、Tier 2 `ToolWatchdog`、发射含 512 字符 `summary` 与 `progress` 的 `tool_progress` 事件、前台超时转后台分离，以及前台/后台 Finished/后台 Ready 三处动态 `effective_limit` 证据与多模态投影落盘 |
