# `runtime/collaboration/` — 跨对话协作、收件箱与防死锁等待图（L4）

本目录位于 L4 执行内核（父模块 [../collaboration.rs](../collaboration.rs)，crate 私有），严格位于 [../host.rs](../host.rs) 与 [../sideband.rs](../sideband.rs) 之上、`execution/` 之下，零依赖 L5 `session/`。实现多对话树间持久化消息投递、同步 DFS 防死锁等待图及 7 个 `conversation_*` 协作协议。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../collaboration.rs](../collaboration.rs) | 父模块声明 |
| [inbox.rs](inbox.rs) | 持久化收件箱记录构造（含多跳原生产者 `artifactOrigins` 保留）、外部事件按键合并 `build_or_coalesce_external_inbox_record`、边界排空转合成配对 `drain_inbox_to_synthetic_changes`、唤醒判据 `has_wakeable_inbox`/`has_always_wake_inbox` 及挂起 `ask_user` 保护检查 `has_pending_ask_user` |
| [wait_graph.rs](wait_graph.rs) | 实时跨对话依赖等待图 `DependencyWaitGraph` 与 RAII `WaitLease`，同步 DFS 环路检测拦截循环等待（`409 deadlock-detected`） |
| [spawn.rs](spawn.rs) | `conversation_spawn` 参数解析与校验（含可选 `skills` 上限 64 项、三态 `effort: string | null`［禁止 `.trim()`］，严禁 `metadata` 与 `maxOutputTokens`） |
| [observe.rs](observe.rs) | `conversation_observe` 参数解析、即时快照与阻塞等待变化（集成 `WaitLease`） |
| [ask.rs](ask.rs) | `conversation_ask` 参数解析与基于 `&Arc<SessionCore>` + `run_sideband` 的目标对话非侵入只读咨询 `run_conversation_ask` |
| [send.rs](send.rs) | `conversation_send` 参数解析与短锁收件箱投递预备 `prepare_conversation_send_locked`（校验 `p1.`/`<sha256>` 拒绝裸 UUID、覆盖 `continuation.p1`/`digest` 与 `backgrounded` 生产者、多跳保留原 `callRef`，对 `closed` 或 `closing` 目标返回纯结构 `409 target-closed` 含 `{ conversationId, retention, canAsk: true, closedAt? }` 且零 `details.hint`） |
| [cancel.rs](cancel.rs) | `conversation_cancel`、严格 `additionalProperties: false`（禁止 `.trim()`、违规返回 `400 invalid-arguments`）的 `conversation_close` 与 `conversation_configure`（`parse_configure_arguments`，至少提供 `model` 或 `effort` 之一且禁止 `.trim()`/`maxOutputTokens`）参数解析 |
