# `session/directive/` — 指令提交与对话轮次控制子模块（L5）

本目录承载 [../directive.rs](../directive.rs) 的异步提交与轮次控制实现，在短锁 `Session::with_state` 临界区内完成原子提交，并在锁外触发驱动唤醒与取消信号。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [commit.rs](commit.rs) | `Session::submit`/`submit_parts`/`directive`、`execute_cancel_directive` 与 `execute_directive`：实现单飞幂等去重、锁外图片落盘、`followUp`/`steer`/`interrupt`/`cancel` 预检、两阶段打断信号派发与原子落盘 |
| [control.rs](control.rs) | `Session::resume`、`cancel_conversation`/`cancel_conversation_internal`（递归取消子对话树、结算挂起交互、配对未闭合调用）与轮次结束后自动排空 `schedule_post_turn_drain`/`drain_one_follow_up` |
