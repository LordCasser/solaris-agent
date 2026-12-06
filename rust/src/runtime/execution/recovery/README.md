# `runtime/execution/recovery/` — 会话显式恢复两阶段编排与未过期 HITL 续接（L4）

本目录从原单体 `recovery.rs` 内聚拆分为 5 个职责清晰的子模块，承接 `recover_session(&Arc<dyn ExecutionHost>)` 完整两阶段恢复、暂停态 HITL 前置结算与驱动侧未过期交互续接。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [mod.rs](mod.rs) | `recover_session(&Arc<dyn ExecutionHost>)` 顶层编排入口与子模块聚合重导出（`prepare_paused_hitl_before_resume_locked`）：在单次 `core.with_state` 锁内依次串联 `phase1::run_recovery_phase1_locked` 与 `phase2::run_recovery_phase2_locked`，释锁后执行过期 HITL 收口（`finalize_settled_records`）、解冻/续接活跃对话驱动启动（`driver_for().start_turn`）、兼容态 `idle_to_drain` 排队排空与 `notify_state_change()` |
| [hitl.rs](hitl.rs) | 共享暂停前置 HITL 清理 `prepare_paused_hitl_before_resume_locked`、`load_interaction_record` 与 `mark_ack_call_delivered_in_changes`：在 `!cancel_all` 时保留未过期 `pending` 与未配对已 `resolved` HITL（`attach_live` 下合入 `RecoveredPendingCall` 供驱动挂载）；在 `cancel_all`（`interrupt(cancel_running_tools=true)`）时保留已 `200 OK` `resolved` `ask_user` 的权威人类回答回执并取消其余未派发 `tool_approval`/调用 |
| [phase1.rs](phase1.rs) | 锁内恢复第一阶段 `run_recovery_phase1_locked`（产出 `Phase1RecoveryState`）：扫描全部未终结持久子树关闭意图 `subtree-close:<root>` 并 BFS 收集待强制封口后代（严格仅由 `subtree-close:<root>` 驱动，绝不误关 `ephemeral` 父节点合法遗留的 `persistent` 子节点）；扫描全部未完结宽子树重挂载屏障 `subtree-reparent:<targetId>`（`status == "reparenting"`）并执行幂等 BFS `depth`/`remainingDepth` 单调收紧（跳过已匹配节点）；将所有挂起 HITL 划分为离线过期/强制取消与未过期存活两类并结算离线过期项；按未派发 `not-executed` / 已派发幂等 `failed(interrupted-by-crash)` / 已派发非幂等 `failed(interrupted-unknown, effectUncertain: true)` 三态分类修复孤儿运行态 `call:*`；将孤儿 `pending` `attempt:<ref>:k` 统一结算为 `failed(interrupted-by-crash)` |
| [phase2.rs](phase2.rs) | 锁内恢复第二阶段 `run_recovery_phase2_locked`：遍历全部非运行态对话（零历史全表 `pread`）合并未完结 `subtree-reparent:*` 拓扑深度更新、配对缺失工具回执、重挂未过期/暂停期已决 HITL 或按 `compatible` 决定解冻/泊停 `paused(implementation-drift)`（保护非漂移暂停对话不自动解冻且不覆写已 `resolved` `call:*`）、强制封口未完成子树关闭节点与清理已落盘 `"closed"` 残留项、完整处理全部 4 类委派恢复、物化 `persistent` `stagedEvents` 与执行 `ephemeral` 自动关闭清理及前景复位、按 BFS 序经 `commit_bounded_settlement` `<= 512 KiB` 分块落盘并在最终批次写入 `subtree-close:*` 完结与 `subtree-reparent:*` `null` 墓碑恢复 `is_point_ready == true` 后同步 `DependencyWaitGraph` 委派镜像边，汇总返回 `resume_launches`/`idle_to_drain` 与恢复回执 |
| [interactions.rs](interactions.rs) | `ConversationTurnDriver::resume_recovered_interactions`、`commit_recovered_call_terminal` 与 `commit_recovered_call_terminal_full`：等待冷重开后仍未过期的 `ask_user` 与 `tool_approval` 交互结算（全写盘点守卫 `closed || closing`，并结合 `resolve_binding_with_fallback(Execution)` 解析有效模型绑定），在审批通过续接域工具前执行 Point 3 `toolFingerprint` 原子复核、发射含 512 字符 `summary` 与 `progress` 的 `tool_progress` 事件，并按活跃模型上下文动态 `effective_limit`（第 4 处域投影点）投影回执，确保零越权或漂移执行 |
