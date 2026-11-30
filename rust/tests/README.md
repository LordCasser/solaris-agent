# `tests/` — Solaris Agent Rust 集成、对抗回归与真进程崩溃恢复测试

本目录包含面向 `solaris_agent` 公开 API 的黑盒集成测试、对抗回归测试与真实操作系统 `SIGKILL` 崩溃恢复测试，覆盖 Layers 1–5 全部跨语言行为契约。

## 子目录说明

- [common/](common/README.md)：共享测试工具（`MockProtocol`、默认 Provider 目录与响应构造器）

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [layer_1_conversation_core.rs](layer_1_conversation_core.rs) | Layer 1 核心测试：多对话树、`birthTools` 冻结、父关闭重挂载、保留策略、`strict` 完成校验与批独占、延迟工具/技能发现、`read_artifact` 证据外置与 `rewind` CAS/幂等 |
| [layer_2_scheduler_and_directives.rs](layer_2_scheduler_and_directives.rs) | Layer 2 测试：5 泳道 `TurnScheduler`、自适应合并窗口、迟到结果持久化与完成门、Directive 交换指纹幂等/冲突/`interrupt` 暂停恢复、三层配额/`heartbeat` 与 `background_task` |
| [layer_3_sideband_and_collaboration.rs](layer_3_sideband_and_collaboration.rs) | Layer 3 测试：`sideband()` KV 前缀一致性与 `toolChoice: "none"`、`set_conversation_meta`、已关闭对话只读 `conversation_ask`、`conversation_send` 附件授权与 `autoWake=false`、`observe` 与后代取消 |
| [layer_4_selective_compaction.rs](layer_4_selective_compaction.rs) | Layer 4 测试：选择性压缩计划校验（含独立 `compactionModel`）、`recall_context` 零 LLM 原文召回与反向范围拒绝、回退前代清除压缩视图 |
| [layer_5_hitl_interactions.rs](layer_5_hitl_interactions.rs) | Layer 5 测试：`ask_user` 挂起与幂等/409 冲突结算、`tool_approval` 动态策略与等待期释放并发槽位、fail-closed 超时拒绝与 `ask_user` 超时提示 |
| [adversarial_regressions.rs](adversarial_regressions.rs) | 对抗回归集：多分支 `rewind` 跨分支状态还原与墓碑化、`probe`/过期 `sideband` 不修改 `branch.head`、非委派子对话回退绑定协调、超大参数拒绝、`cancel` 幂等重放、关闭后全句柄 503 守卫、忙碌删除 409 与 `implementationHash` 变更感知 |
| [carbon_r1_regressions.rs](carbon_r1_regressions.rs) | Carbon Round-1 审查回归集：领域工具原始值投影/`to_model`/>16 KiB 续读截断、多线程 `SchedulingTurn` 零丢失唤醒压测、`turnDurationMs` 批中超时配对收口、非合作慢工具/`background_task(wait)` 有界取消与 `Session::close()` 配对落盘、`interrupt([]) -> resume()` 竞态、非后代 `not-descendant`、并发单飞 `directive()`、冷重开 `pending_directive_seq` FIFO、压缩硬上限 `context-overflow` 与 CAS 丢弃返回 `None`、`subscribe(replay_pending)` 无遗漏与 `ask_user` 响应 `steer` |
| [carbon_r2_regressions.rs](carbon_r2_regressions.rs) | Carbon Round-2/3 审查回归集：已派发非幂等工具 `cancel`/`close` 均写入 `result-unknown` 与 `effectUncertain: true`、`reclaim_queued_inputs` 交换指纹 409 冲突/`cancel(reclaim=false)` 自动续跑排队 `followUp` 及 `paused` 态 `interrupt(reclaim=true)` 回收、`Session::close()` 异步收口期间并发拒绝 `503` 与唤醒 `when_idle(None)`、`interrupt([]) -> paused` 瞬间紧接 `steer`/`interrupt` 零搁浅压测、`BlockingCompact` 二次重跑不复用过期单飞条目、`ask_user` 并发 `resolve` 与 `steer` 竞态保留已确认人类回答、`maxConcurrentTools` 排队工具下 `interrupt(cancel_running_tools=true)` 无死锁与未执行记录，以及已打开会话 `delete_session()` 彻底释放 `watch_hub`/`open_sessions` 并允许重建 |
| [crash_recovery_sigkill.rs](crash_recovery_sigkill.rs) | 真实 OS `SIGKILL`（`kill -9`）子进程崩溃恢复测试：工具中途崩溃配对、离线过期 `ask_user` 超时恢复、未过期 `ask_user`/`tool_approval` 续接、双重 `recover()` 幂等、代码漂移 `paused(implementation-drift)` 与排队 `followUp` 续跑 |
| [v0_5_0_protocols_multimodal_and_watch.rs](v0_5_0_protocols_multimodal_and_watch.rs) | v0.5.0 集成与对抗测试：本地 HTTP SSE 真实流式验证无状态 `openai-responses` 与四断点 `anthropic-messages`（含跨模型推理签名自动剥离与总量语义 `Usage`）、`> 8 KiB` 内容寻址多模态图片落盘/`to_model_parts`/视觉预算/`400 modality-not-supported`/纯文本降级、`WatchStream` 全事件族与 `503 slow-observer(lastCommitSeq)` 重连、`Conversation.metadata`、`post_event`（`coalesceKey` + `Paused`/`ask_user` 保护 + `409 target-closed`）、`compact(focus)` + 紧凑预算与 `VolumeLock` `CLOEXEC` 子进程句柄隔离 |
| [v0_6_0_settle_gate_task_board_and_fork.rs](v0_6_0_settle_gate_task_board_and_fork.rs) | v0.6.0 集成与对抗测试：公开 `DefaultProtocol` 装饰器、四回调 `conversation_metadata` 一致透传与两阶段短锁 `resolve_spawn_metadata`（`[P1-1]` 预留与取消清理）、通用 `CompletionGate`（直属活跃子对话排空 Step ②、`Continue` 打回/`Pause` + `pauseNote` 跨冷重开零采样重评估/`Settle(normalized_output)` 省略 `responseRef`/`TurnSettleContext::probe`/`[P1-3]` 超时即时中止/`[P2-R2-1]` 取消清理）、可选 `TaskBoard`（`initial_tasks`/`[P2-2]` 组合通知/拓扑可见性/`require_clean_on_settle`/`rewind`/`[P0-1]` Anthropic Extended Thinking + Breakpoint 3 保持）及存储层 `fork_session`（源存在性优先检查、开闭一致静默检查、死分支剥离、多代连续 `probe` 计费保持、仅复制被引用附件及 `rebind`/`limitOverrides` 继承） |
