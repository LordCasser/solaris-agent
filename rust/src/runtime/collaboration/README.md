# `runtime/collaboration/` — 跨对话协作、收件箱与防死锁等待图（L4）

本目录位于 L4 执行内核（父模块 [../collaboration.rs](../collaboration.rs)，crate 私有），严格位于 [../host.rs](../host.rs) 与 [../sideband.rs](../sideband.rs) 之上、`execution/` 之下，零依赖 L5 `session/`。实现多对话树间持久化消息投递、同步 DFS 防死锁统一 `DependencyWaitGraph`（`explicit ∪ activeDelegation`）及 8 个 `conversation_*` 协作协议。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../collaboration.rs](../collaboration.rs) | 父模块声明 |
| [inbox.rs](inbox.rs) | 持久化收件箱记录构造（按 `autoWake` 持久化 `wake = "if_active" \| "always"`，保留多跳原生产者 `artifactOrigins`；复用 L1 `records::conversation::load_queued_inbox` 保证 L4 零环）、外部事件按键合并 `build_or_coalesce_external_inbox_record`、边界排空转单条原生 `role: "event"` `conversation_inbox_delivery` 变更 `drain_inbox_to_event_changes`、唤醒判据 `has_wakeable_inbox`/`has_always_wake_inbox` 及挂起 `ask_user` 保护检查 `has_pending_ask_user` |
| [wait_graph.rs](wait_graph.rs) | 实时跨对话依赖等待图 `DependencyWaitGraph`（维护 `explicit` 边与持久化委派镜像边 `activeDelegation`）与 RAII `WaitLease`：`acquire_observe`/`try_insert_delegation_edge` 在 `explicit ∪ activeDelegation` 上原子检环并插边（`409 deadlock-detected`），`acquire_ask` 在 `explicit` 上检环（允许受委派子对话只读咨询委派方），支持 `remove_delegation_edge` 与 `sync_delegation_edges`（严格遵循 `commitMutex -> waitGraph` 锁序） |
| [spawn.rs](spawn.rs) | `conversation_spawn` 参数解析与校验（收口为可选非空白 `prompt`，移除 `initialMessage`/`instructions`，`additionalProperties: false`；保留可选 `skills` 上限 64 项、三态 `effort: string \| null`，严禁 `metadata` 与 `maxOutputTokens`） |
| [delegate.rs](delegate.rs) | 第 8 内置协作工具 `conversation_delegate({ targetId, prompt, artifactRefs? })` 参数形态解析与去重（`additionalProperties: false`、拒空/纯空白 `prompt` 与非字符串数组 `artifactRefs` 返 `400 invalid-arguments`；`is_valid_artifact_ref` 交由 `delegate_conversation` Step 5 严格于 `409 target-paused` 之后检验） |
| [observe.rs](observe.rs) | `conversation_observe` 参数解析、即时快照与阻塞等待变化（含归属当前轮已结案未见 `delegation:*` 立即唤醒判据并集成 `WaitLease`） |
| [ask.rs](ask.rs) | `conversation_ask` 参数解析与基于 `&Arc<SessionCore>` + `run_sideband` 的目标对话非侵入只读咨询 `run_conversation_ask`（经 `SidebandCommit::record_event` 写入原生 `conversation_consulted` 事件） |
| [send.rs](send.rs) | `conversation_send({ targetId, content, autoWake?, artifactRefs? })` 参数解析（`additionalProperties: false`，移除 `wakeMode`，拒纯空白 `content`）与短锁收件箱投递预备 `prepare_conversation_send_locked`（校验 `p1.`/`<sha256>`、`autoWake` 写 `wake = "if_active" \| "always"` 并向 `wake_peer_locked` 透传对应模式——`"if_active"` 不唤醒 `idle` 但对活跃且无挂起 `ask_user` 目标触发 `notify_boundary()`、对 `closed`/`closing` 返纯结构 `409 target-closed`） |
| [cancel.rs](cancel.rs) | `conversation_cancel` 与严格 `additionalProperties: false`（禁止 `.trim()`、违规返回 `400 invalid-arguments`）的 `conversation_terminate` 参数解析 |
| [configure.rs](configure.rs) | 严格 `additionalProperties: false` 的 `conversation_configure` 参数解析与校验（从 `cancel.rs` 拆出解耦，违规返回 `400 invalid-arguments`） |
| [settlement.rs](settlement.rs) | 多记录跨对话委派结算与状态转移编排（从 L1 `records/delegation.rs` 上移至 L4）：结案子对话目标轮 `delegation:*`、取消未结案委派并生成紧凑墓碑与更新 `wait_graph` 镜像边 |
