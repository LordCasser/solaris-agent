# `runtime/` — 五层无环执行内核（L4）

本目录位于 L4 执行内核层（父模块 [../runtime.rs](../runtime.rs)，crate 私有），仅依赖 L0–L3，绝不导入 L5 `observation/`、`session/` 或 `server/`。采用 Rust Edition 2024 扁平内聚模块风格：将内聚子领域收敛为单文件 `.rs`（`host.rs`、`taskboard.rs`、`interaction.rs`、`sideband.rs`），仅对多关注点领域保留子目录（`prompts/`、`tools/`、`scheduler/`、`context/`、`collaboration/`、`execution/`）。

## 内部严格无环层级（0 SCC）

```text
[0 叶子]  prompts/ · tools/ · scheduler/ · taskboard.rs · model_error_policy.rs
            ↓
[1 宿主]  host.rs (SessionState, SessionCore, WatchEventSink, commit_with_timeline)
            ↓
[2 投影/交互] context/ · interaction.rs (InteractionChannel, ask_user, ApprovalGate)
            ↓
[3 旁路]  sideband.rs (SidebandCommit, SidebandOptions, run_sideband)
            ↓
[4 协作]  collaboration/ (inbox, wait_graph, spawn/delegate/observe/ask/send/cancel/configure/settlement)
            ↓
[5 引擎]  execution/ (ExecutionHost, ConversationTurnDriver, compaction, recall, recovery/)
```

## 子目录导航

| 子目录 | 职责边界 |
|---|---|
| [prompts/](prompts/README.md) | 全部 8 份编译期 `include_str!` 内嵌 Markdown 提示词资产 |
| [tools/](tools/README.md) | 纯工具叶子层：内置系统工具目录（含 `ask_user`/`background_task`/`task_board`/`conversation_terminate` Schema）、4 段注册装配、参数/证据/多模态图像、Schema 校验、`submit_turn_output` 与 `#[cfg(feature = "mcp")]` stdio 客户端 |
| [scheduler/](scheduler/README.md) | 5 泳道 `TurnScheduler`、自适应合并窗口 `SchedulingTurn` 与后台分离任务管理器 `BackgroundTaskManager` |
| [context/](context/README.md) | 纯只读上下文投影与请求装配：消息投影与工具历史折叠、逻辑单元、选择性压缩计划、冻结请求与 Layer 7 通知（调用 L2 协议感知 `llm::estimate`）、模型选择/预算与输入 Token 校准策略（`MIN_CALIBRATION_RAW_TOKENS`/`MAX_CALIBRATION_RATIO`/`resolve_input_token_calibration_ratio`）、异步调度投影 |
| [collaboration/](collaboration/README.md) | 跨对话持久化收件箱、同步 DFS 防死锁统一 `DependencyWaitGraph`（`explicit ∪ activeDelegation`）、多记录委派结算编排（`settlement.rs`）及 8 个 `conversation_{spawn, configure, cancel, terminate, observe, ask, delegate, send}` 协议（`configure.rs` 独立拆出） |
| [execution/](execution/README.md) | 11 相位异步执行引擎：`ExecutionHost` 回调边界、`ConversationTurnDriver`、`BoundaryCommit`、采样、分泳道工具派发、通用 `CompletionGate`（借 O(turn delegations) `load_turn_delegations`）、拆分式两阶段 `recovery/{mod,hitl,phase1,phase2,interactions}`、三维配额、单飞压缩器 `compaction`（完成守卫通知 `when_idle`）与上下文召回 `recall` |

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../runtime.rs](../runtime.rs) | 父模块声明，聚合 L4 全部 11 个内核子模块 |
| [model_error_policy.rs](model_error_policy.rs) | L4 叶子统一同步模型错误策略模块：零开销强类型枚举 `ModelErrorPurpose`（4 值：`Turn`/`Sideband`/`Probe`/`Compaction`，已移除 `Recall`）、`ModelProtocol`（3 值）、`DefaultModelErrorDecision`、`ModelErrorDecision`（`const fn` + `retry_after(Duration)`）、`ModelErrorSnapshot`（保留未裁剪 `details` + 正交 `UpstreamRawError` 与零分配借用访问器 `upstream_type`/`upstream_code`/`upstream_message`/`http_status`/`transport_source`/`invalid_stream_reason`）、`ModelErrorContext`、`ModelErrorPolicyFn`、`ModelErrorPolicy`（`Default` 零开销快路径 / `Custom`）与 `evaluate_model_error_policy`（锁外 `catch_unwind` 隔离 panic 报 `400 invalid-model-error-policy { reason: "callback-threw" }`，强制执行 `max_attempts`/`retry_on_mid_stream`/`max_turn_model_calls`/`turn_duration_ms`/4 条件 `compact_and_retry` 硬上限并复用默认抖动延迟） |
| [host.rs](host.rs) | L4 共享会话宿主边界（直接消费 L1 `records::conversation::load_queued_inbox`，保证 L4 `runtime/` 0 内部 SCC）：同步短锁 `SessionState`（含 `cold_open_drifted: bool` 区分真正冷开 `Open` 与活句柄 `Execution`、`limit_overrides: BTreeMap<String, Option<u64>>` 支持 `maxSessionTokens: null` 清除 Profile 限额、引用计数 `closing_conversations` 关闭屏障（拆分纯内存 `is_in_memory_conversation_closing`/`has_in_memory_closing_conversations` 供 `when_idle` 等待，综合 `is_conversation_closing`/`has_any_closing_conversations` 兼顾持久 `subtree-close:*` 意图供接纳与排空门控）、`pending_spawn_bindings` 在途 `{profile_key, model, effort}` 预留集合与 `is_conv_record_closed_or_closing` 守卫）、`Arc<SessionCore>`（含 `binding_fallback` 策略访问、`root_conversation_id_locked`/`foreground_id_locked`/统一前台重置 `maybe_reset_foreground_on_close_locked`、统一关闭清理 `append_close_cleanup_locked`、`BOUNDED_SETTLEMENT_CHUNK_BYTES = 512 KiB` 可恢复分块关闭 `BoundedSettlementPlan` / `PairedReceiptGroup` / `SessionState::commit_bounded_settlement`［多批关闭在 Batch 1 头部原子写入 `subtree-close:<targetId>`（`closing`）+ 根封口 + 失焦前景复位、仅末批将其置为 `completed` 并于全会话 `pointReady` 发安全点；Phase 2 `PairedReceiptGroup` 在非关闭取消携 `staged_event_offset` 分块落盘时保留原非空闲 `lifecycle`/`activeTurnId` 并按批单调裁剪 `stagedEvents[materialized..]`，严守每批 `idle => stagedEvents == []` 且末批 `dedup_changes_keep_last` 零重键］，以及宽子树重挂载分块提交 `SessionState::commit_bounded_reparent`［无后代叶子对话恒直接单批原子落盘 `&[root_change]` 不写 `subtree-reparent:*`；非叶子且 `<= 512 KiB` 单批原子落盘；超限时在单次会话锁内写 `subtree-reparent:<targetId>`（`reparenting`）+ 目标根更新（二者合计超 `MAX_RECORD_BYTES - 4 KiB` 时拆分为 Batch 0 `[intent]` + Batch 1 `[root_change]`），随后按 BFS 序 `<= 512 KiB` 分块提交后代（单条 `> 512 KiB && < 1 MiB` 合法后代独占一片），末批写入 `null` 墓碑收口］）、`emit_watch_if_open`（守卫 `!closed` 推送 `attempt_retry` 等非提交派生事件）、`commit_with_timeline`、`commit_accounting_changes`（落盘成功后且 `!closed` 时经 `WatchEventSink` 扇出 `usage` 等派生事件，带 `working_set` 回退 `Journal::latest_attempt_status` 终态去重）、`pair_unpaired_calls_locked`（同步配对时对携带 `schedule.ack` 的调用置 `schedule.delivered = true` 并支持 `<= 768 KiB` 安全分片）、纯结构 `implementation_info`（`implementation_info_with_phase_locked` / `implementation_info_for_surface_locked`）与原子 `BINDING_KEY` 对账及 `WatchEventSink` trait（含无锁 `has_subscribers` / `has_subscribers_for` 快路径并在 `derive_commit_events_locked` 零订阅者时短路，仍清空 `pending_binding_fallback_reasons`；供 L5 `WatchHub` 实现） |
| [taskboard.rs](taskboard.rs) | 内聚任务板运行时：Lane 1 `task_board` 参数解析、跨对话拓扑可见性授权 `can_read_conversation_task_board` 与 KV-cache 安全 Layer 7 单条瞬态 `role: "event"`（`task_board_notice`）XML 投影 `compute_task_board_notice` |
| [interaction.rs](interaction.rs) | 内聚 HITL 人机交互平面：持久化 `InteractionChannel`（持有 `Weak<SessionCore>` + `Weak<Self>` 驱动定时过期，零反向依赖；`create_pending`/`resolve`/`expire_interaction` 均守卫 `closed || closing` 且 `create_pending` 向回调暴露只读 `&SessionState` 以保留原调用 `createdAt`/`schedule`）、`InteractionSubscription`、`ask_user` 解析/超时回执与 `ApprovalGate` 审批评估 |
| [sideband.rs](sideband.rs) | 内聚双模式（`Inherit \| Disabled`）非侵入旁路采样 `run_sideband`（按 `resolve_binding_with_fallback(Execution)` 解析有效模型并物化 `resolve_effective_provider` 与剥离覆写键的能力条目，覆盖 `sideband`/`probe`/`compaction`；当存在活跃 `CompactionView` 且 `spine_max_bytes > 0` 时加载完整历史消息以实时投影 `<unit_spine>`，`SidebandToolsMode::Disabled` 时置 `has_recall_context = false` 省略 Layer 4a `<recall_context>` 与工具发现目录；向指令构造回调提供 `SidebandCaptureContext`［含 `staged_events`、`available_input_tokens`、`msg_commit_seq` 与 `estimate_wire_tokens`］及 `SidebandBuiltDirective { prompt, projected_override }`；压缩用途解耦主对话 `effort`、移除 `4096` 硬锁且对 `invalid-output` 附带 `stopReason`；失败后先落盘原始 `attempt:<ref>:<k>` 与部分 `usage`/`finalFields`，在取消与关闭检查后于锁外经 `evaluate_model_error_policy` 统一裁决重试/压制/panic 隔离，每尝试重解析凭证、诚实发射 `attempt_retry` 事件及 `SidebandCancelGuard`）、`SidebandOptions`、`SidebandCompleteFn` 与四重 CAS 原子提交句柄 `SidebandCommit`（`record_event(spec: impl Into<Value>)` 严格按 9 类持久化白名单校验，拒未知/瞬态名报 `400 invalid-input`；对 `idle` 目标直接物化主历史保持 `stagedEvents == []`，对 `active`/`paused` 入 `stagedEvents`，对 `closed || closing` 跳过写回） |
| [prompts.rs](prompts.rs) | 通过 `include_str!` 加载并导出 [prompts/](prompts/README.md) 下全部 8 份提示词文本 |
| [tools.rs](tools.rs) | 工具基础设施父模块声明 |
| [scheduler.rs](scheduler.rs) | 调度器父模块声明 |
| [context.rs](context.rs) | 纯上下文与请求投影父模块声明 |
| [collaboration.rs](collaboration.rs) | 跨对话协作父模块声明 |
| [execution.rs](execution.rs) | 11 相位执行引擎父模块声明 |
