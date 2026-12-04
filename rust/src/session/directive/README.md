# `session/directive/` — 指令提交与对话轮次控制子模块（L5）

本目录承载 [../directive.rs](../directive.rs) 的异步提交与轮次控制实现，在短锁 `Session::with_state` 临界区内完成原子提交，并在锁外触发驱动唤醒与取消信号。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [commit.rs](commit.rs) | `Session::submit`/`submit_parts`/`directive`、`execute_cancel_directive` 与 `execute_directive`：实现单飞幂等去重、锁外图片落盘、`closing_conversations` 屏障拦截、`followUp`/`steer`/`interrupt`/`cancel` 顺序预检、`idle` 纯绑定原位提交（含 `pointReady` 安全点与 `BINDING_KEY` 对账）、`paused` 空 `interrupt([])` 零 `turnId` 驻留、两阶段打断信号派发与原子落盘 |
| [control.rs](control.rs) | `Session::resume`（锁外 `.await` 严格满足 `Send`、前置在 `wait_until_stopped` 之前检查 `closed || closing` 且 `idle` 态覆盖排队指令与 `wake == "always"` 收件箱排空）、共享停机结算 `settle_conversation_for_stop_locked`（含 `ephemeral` 自动关闭全量清理与前景复位）、`cancel_conversation`/`cancel_conversation_internal`（支持锁内原子 `required_ancestor` 与 `include_closed = true` BFS 穿透已关闭中间节点、递归取消子对话树且绝不关闭 `persistent` 目标、结算挂起交互、配对未闭合调用与清理 `ephemeral` 后台任务）、收敛式中止再原子落盘关闭 `close_subtree_internal`/`close_conversation_for_tool`（前置 `ensure_compatible()?`、RAII `CloseBarrierGuard` 引用计数屏障、锁内原子祖先校验先于 `409 cannot-close-root`、先停机全子树驱动与在途压缩再处理空目标快速返回、结算 `turn\|compaction\|recall` 孤儿 `pending` 尝试并保留并发只读 `sideband\|probe`、同步完结 HITL、清空队列与取消安全清理全子树含 detached 后台任务、以及统一重置 `foregroundConversationId` 回 `rootConversationId`）与轮次结束后自动排空 `schedule_post_turn_drain`/`drain_one_follow_up`（`!compatible` 与 `closed || closing` 守卫、按 `interrupt -> steer -> followUp` FIFO 顺序连续吸收队首纯绑定指令、提交成功后同步调用 `prune_absorbed_locked` 裁剪驱动内存队列并重置 `interrupt_tx`、零幽灵轮次、`wake == "always"` 收件箱唤醒与 `pointReady` 安全点） |
