# `runtime/` — 五层无环执行内核（L4）

本目录位于 L4 执行内核层（父模块 [../runtime.rs](../runtime.rs)，crate 私有），仅依赖 L0–L3，绝不导入 L5 `observation/`、`session/` 或 `server/`。采用 Rust Edition 2024 扁平内聚模块风格：将内聚子领域收敛为单文件 `.rs`（`host.rs`、`taskboard.rs`、`interaction.rs`、`sideband.rs`），仅对多关注点领域保留子目录（`prompts/`、`tools/`、`scheduler/`、`context/`、`collaboration/`、`execution/`）。

## 内部严格无环层级（0 SCC）

```text
[0 叶子]  prompts/ · tools/ · scheduler/ · taskboard.rs
            ↓
[1 宿主]  host.rs (SessionState, SessionCore, WatchEventSink, commit_with_timeline)
            ↓
[2 投影/交互] context/ · interaction.rs (InteractionChannel, ask_user, ApprovalGate)
            ↓
[3 旁路]  sideband.rs (SidebandCommit, SidebandOptions, run_sideband)
            ↓
[4 协作]  collaboration/ (inbox, wait_graph, spawn/observe/ask/send/cancel)
            ↓
[5 引擎]  execution/ (ExecutionHost, ConversationTurnDriver, compaction, recall, recovery)
```

## 子目录导航

| 子目录 | 职责边界 |
|---|---|
| [prompts/](prompts/README.md) | 全部 8 份编译期 `include_str!` 内嵌 Markdown 提示词资产 |
| [tools/](tools/README.md) | 纯工具叶子层：内置系统工具目录（含 `ask_user`/`background_task`/`task_board` Schema）、4 段注册装配、参数/证据/多模态图像、Schema 校验、`submit_turn_output` 与 `#[cfg(feature = "mcp")]` stdio 客户端 |
| [scheduler/](scheduler/README.md) | 5 泳道 `TurnScheduler`、自适应合并窗口 `SchedulingTurn` 与后台分离任务管理器 `BackgroundTaskManager` |
| [context/](context/README.md) | 纯只读上下文投影与请求装配：消息投影与工具历史折叠、逻辑单元、选择性压缩计划、冻结请求与 Layer 7 通知、模型选择与预算、异步调度投影 |
| [collaboration/](collaboration/README.md) | 跨对话持久化收件箱、同步 DFS 防死锁 `DependencyWaitGraph` 及 7 个 `conversation_{spawn, configure, observe, ask, send, cancel, close}` 协议 |
| [execution/](execution/README.md) | 11 相位异步执行引擎：`ExecutionHost` 回调边界、`ConversationTurnDriver`、`BoundaryCommit`、采样、分泳道工具派发、通用 `CompletionGate`、两阶段 `recover()`、三维配额、单飞压缩器 `compaction` 与上下文召回 `recall` |

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../runtime.rs](../runtime.rs) | 父模块声明，聚合 L4 全部 10 个内核子模块 |
| [host.rs](host.rs) | L4 共享会话宿主边界：同步短锁 `SessionState`（含引用计数 `closing_conversations` 关闭屏障、`pending_spawn_models` 活跃在途模型预留集合及 `is_conv_record_closed_or_closing` 守卫）、`Arc<SessionCore>`（含 `root_conversation_id_locked`/`foreground_id_locked`/统一前台重置 `maybe_reset_foreground_on_close_locked` 与统一关闭清理 `append_close_cleanup_locked`）、`emit_watch_if_open`（守卫 `!closed` 推送 `attempt_retry` 等非提交派生事件）、`commit_with_timeline`、`commit_accounting_changes`（落盘成功后且 `!closed` 时经 `WatchEventSink` 扇出 `usage` 等派生事件，带 `working_set` 回退 `Journal::latest_attempt_status` 终态去重）、`pair_unpaired_calls_locked`（同步配对时对携带 `schedule.ack` 的调用置 `schedule.delivered = true` 并支持 `<= 768 KiB` 安全分片）、纯结构 `implementation_info` 与原子 `BINDING_KEY` 对账及 `WatchEventSink` trait（供 L5 `WatchHub` 实现） |
| [taskboard.rs](taskboard.rs) | 内聚任务板运行时：Lane 1 `task_board` 参数解析、跨对话拓扑可见性授权 `can_read_conversation_task_board` 与 KV-cache 安全 Layer 7 XML 投影 `compute_task_board_notice` |
| [interaction.rs](interaction.rs) | 内聚 HITL 人机交互平面：持久化 `InteractionChannel`（持有 `Weak<SessionCore>` + `Weak<Self>` 驱动定时过期，零反向依赖；`create_pending`/`resolve`/`expire_interaction` 均守卫 `closed || closing` 且 `create_pending` 向回调暴露只读 `&SessionState` 以保留原调用 `createdAt`/`schedule`）、`InteractionSubscription`、`ask_user` 解析/超时回执与 `ApprovalGate` 审批评估 |
| [sideband.rs](sideband.rs) | 内聚双模式（`Inherit \| Disabled`）非侵入旁路采样 `run_sideband`（解析凭证与派发前先物化 `resolve_effective_provider` 与剥离覆写键的能力条目，统一覆盖 `sideband`/`probe`/`compaction`/`recall`；压缩用途解耦主对话 `effort`、移除 `4096` 硬锁改为 `default_compaction_max_output_tokens = min(32_768, entry_max, max(1_024, ctx/4))` 且对 `invalid-output` 附带 `stopReason`；支持按 Profile `model_retry` 执行有界退避重试、每尝试重解析凭证、保留中途部分 `usage`/`finalFields`、落盘后发送无 `turnId` 且 `hadDelta: false` 的 `attempt_retry` 事件，以及在退避休眠期自动撤防、在途 attempt `:k` 取消时精确保留该尝试 `startedAt` 与部分 `usage` 的 `SidebandCancelGuard`）、`SidebandOptions`、`SidebandCompleteFn` 与四重 CAS 原子提交句柄 `SidebandCommit`（`record_synthetic_exchange` 守卫目标 `closed || closing` 跳过写回） |
| [prompts.rs](prompts.rs) | 通过 `include_str!` 加载并导出 [prompts/](prompts/README.md) 下全部 8 份提示词文本 |
| [tools.rs](tools.rs) | 工具基础设施父模块声明 |
| [scheduler.rs](scheduler.rs) | 调度器父模块声明 |
| [context.rs](context.rs) | 纯上下文与请求投影父模块声明 |
| [collaboration.rs](collaboration.rs) | 跨对话协作父模块声明 |
| [execution.rs](execution.rs) | 11 相位执行引擎父模块声明 |
