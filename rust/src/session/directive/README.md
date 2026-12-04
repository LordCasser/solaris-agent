# `session/directive/` — 指令提交与对话轮次控制子模块（L5）

本目录承载 [../directive.rs](../directive.rs) 的异步提交与轮次控制实现，在短锁 `Session::with_state` 临界区内完成原子提交，并在锁外触发驱动唤醒与取消信号。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [commit.rs](commit.rs) | `Session::submit`/`submit_parts`/`directive`、`execute_cancel_directive` 与 `execute_directive`：实现单飞幂等去重、锁外图片落盘、`followUp`/`steer`/`interrupt`/`cancel` 顺序预检、`idle` 纯绑定原位提交（含 `pointReady` 安全点与 `BINDING_KEY` 对账）、`paused` 空 `interrupt([])` 零 `turnId` 驻留、两阶段打断信号派发与原子落盘 |
| [control.rs](control.rs) | `Session::resume`（锁外 `.await` 严格满足 `Send` 且 `idle` 态覆盖排队指令与 `wake == "always"` 收件箱排空）、共享停机结算 `settle_conversation_for_stop_locked`、`cancel_conversation`/`cancel_conversation_internal`（递归取消子对话树、结算挂起交互、配对未闭合调用）、收敛式中止再原子落盘关闭 `close_subtree_internal`/`close_conversation_for_tool`（支持原子祖先权限校验、全子树后台任务含 detached 清理与 `foregroundConversationId` 重置）与轮次结束后自动排空 `schedule_post_turn_drain`/`drain_one_follow_up`（`!compatible` 守卫、按 `interrupt -> steer -> followUp` FIFO 顺序连续吸收队首纯绑定指令、提交成功后同步调用 `prune_absorbed_locked` 裁剪驱动内存队列并重置 `interrupt_tx`、零幽灵轮次、`wake == "always"` 收件箱唤醒与 `pointReady` 安全点） |
