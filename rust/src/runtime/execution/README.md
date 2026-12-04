# `runtime/execution/` — 11 相位异步执行引擎（L4 顶层）

本目录位于 L4 执行内核最顶层（父模块 [../execution.rs](../execution.rs)，crate 私有），通过多文件 `impl ConversationTurnDriver` 按执行阶段组织 11 相位状态机，同时承接依赖 `run_sideband` 的单飞选择性压缩与历史召回。依赖方向严格单向：驱动持有 `Arc<SessionCore>`（直接零开销调用 `with_state` 与底层设施）和 `Arc<dyn ExecutionHost>`（由 L5 `Session` 实现的 13 个跨对话协调回调），零导入 `crate::session::*` 或 `crate::observation::*`，严守 `Session.state -> Session.drivers -> Driver.state` 全局锁序。

## 子目录说明

- [dispatch/](dispatch/README.md)：分泳道工具准入与域工具执行体（`builtins.rs`、`collaboration.rs`、`domain_admit.rs`、`domain_exec.rs`）
- [recovery/](recovery/README.md)：驱动侧 Phase 2 未过期 HITL 交互恢复续接（`interactions.rs`）

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../execution.rs](../execution.rs) | 父模块声明 |
| [turn_driver.rs](turn_driver.rs) | `ExecutionHost` trait（含携带 `caller_id` 的原子祖先 `cancel_conversation` 与 `close_conversation_for_tool`）与精简 `ConversationTurnDriver` 编排器：状态守卫、Turn-Start 同步锁定不可变内存 `pinned_core`（`Arc<HostSurfaceSnapshot>`，零磁盘技能读取）、两阶段边界/打断信号、队列裁剪 `prune_absorbed_locked` 与关闭清空 `clear_pending_queues_locked`、`start_turn_locked` 锁内线性化检验 `closed || closing` 防复活、`run_turn_loop`（teardown 对已关闭/关闭中对话同步清理 detached 后台任务并在取消/关闭后守卫 `schedule_post_turn_drain`）、主循环 `run_turn_body`、轮次终态提交（守卫 `turn.status == "running" && !closed_or_closing`、`ephemeral` 自动关闭全量清理并重置前景回 `rootConversationId`、模型错误经 `public_diagnostics` 清洗并持久化至 `TurnRecord.error.details`，非模型 `ServiceError.details` 原样保留）与参数化 `attempt_number` 的 `record_attempt_terminal`（透传协议确认 `finalFields` 与有界 `error.details`）及通道等待辅助 |
| [boundary.rs](boundary.rs) | Phase 1 `BoundaryCommit` 漏斗（守卫 `closed || closing` 防中段幽灵写）与 `apply_binding_behaviors`（支持跨模型切换时自动清除不兼容继承/默认 `effort` 写入显式 `null` 并钳位 `maxOutputTokens`）：集中落地 steer/interrupt（含 `instructionPreset`/`loadedSkills` 与任意 `model` 切换同步对账 `BINDING_KEY`）、收件箱、迟到调度结果、回填、会话级 Token 配额校验（调用 L1 `records::attempt::project_usage`）与动态工具池变更 |
| [sampling.rs](sampling.rs) | Phase 2–3（守卫 `closed || closing`）：Tier 1 配额校验、物化有效 Provider（`resolve_effective_provider` + `strip_model_transport_overrides`）后按有效 `auth.credentialRef` 解析凭证、单次冻结请求与 Layer 7 通知组装、压缩水位（背景/阻塞补压）、单步内有界退避重试循环（每尝试重解析凭证、仅在休眠通过后递增 `maxTurnModelCalls`、保留失败/取消尝试的部分 `usage`/`finalFields`、`retry_on_mid_stream` 控制、`turnDurationMs` 边界与休眠期 0ms `cancel > interrupt > turnDurationMs > stream-idle-timeout` 抢占、落盘后发送 `attempt_retry` 与跨语言对齐的 `delta`［含 `requestRef`/`attempt`/`blockIndex` 回退与 1-based `sequence`］）及 Commit 1 落盘（移除 4096 字符硬截断，按物理落盘壳体计算固定开销并经 `select_message_tool_arguments` 分级保留工具入参保障单行 `< 1 MiB`；透传实际成功尝试编号/开始时间与 `finalFields` 并在超大参数时持久化 `argumentsBytes`） |
| [dispatch.rs](dispatch.rs) | Phase 4–7（全写盘点守卫 `closed || closing`）：`BatchDispatchCtx`（按活跃模型与批大小计算 `effective_limit` 与 `batch_size`）、3 处派发前 `check_tool_dispatch_allowed_locked`、Lane 5 `submit_turn_output` 独占执行、分泳道准入调度（委托 [dispatch/](dispatch/README.md)）、不再写入冗余 `call.schedule.content` 且非 ACK 系统工具终态保留原 `schedule: { batchRef, callId }`、超大入参记录 `argumentsBytes`、Coalescing/Wait 与支持 `<= 768 KiB` ACK 安全分片的 `PairReceipts` |
| [settle.rs](settle.rs) | Phase 8 通用 `CompletionGate`（写盘前守卫 `closed || closing`）：异步工具与子对话排空、`strict`/`task_board` 清理护栏、统一 `settle_presets`/`on_before_settle` + `SettleProbeFn` 评估与 `Paused(host_pause)` 结算 |
| [recovery.rs](recovery.rs) | Phase 1 会话级显式恢复 `recover_session(&Arc<dyn ExecutionHost>)`：结算离线过期 HITL、修复孤儿运行态 Call/Turn/任意编号 `attempt:<ref>:k`、`ephemeral` 自动关闭全量清理与前景复位、配对缺失回执（同步配对携带 `schedule.ack` 的调用时原地置 `schedule.delivered = true` 杜绝重复投递与单批重复 ID 冲突）、重挂未过期定时器、独立排空 `idle` 对话排队指令或无挂起 `ask_user` 的 `wake == "always"` 收件箱（不再因 `added_receipts` 漏排空）并启动驱动恢复（驱动侧续接位于 [recovery/interactions.rs](recovery/interactions.rs)） |
| [quotas.rs](quotas.rs) | 三维配额与看门狗：`TurnQuotaTracker`（步数/模型调用/工具调用/轮次时长）、尊重显式 `timeout(null)` 的 `resolve_turn_duration_ms` 与 Tier 2 `ToolWatchdog` |
| [compaction.rs](compaction.rs) | 单飞 `ConversationCompactor`（按单调 `run_id` 管理后台/阻塞/手动聚焦补压，入口与写盘前均守卫 `closed || closing`，消费 `&Arc<SessionCore>` 与 `run_sideband`）与公开 `CompactOptions` |
| [recall.rs](recall.rs) | 内置 `recall_context` 参数解析、0-LLM-call 原文直返 / 透传调用取消信号的 `run_sideband` 综合召回 `run_recall_context` 及 `format_recall_receipt`（经 `store_evidence` 外置 `> 16 KiB` 证据，超 `effective_limit` 时以 `address_display` 写 `p1.` 返回精确 Schema 二分预览 JSON） |
