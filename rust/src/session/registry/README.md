# `session/registry/` — `ConversationRegistry` 树拓扑、委派与运行时配置子模块（L5）

本目录从原单体 `registry.rs` 内聚拆分为 4 个职责模块，承接多对话树生命周期管理、子对话创建/派生/委派、跨对话观测唤醒及宿主/工具运行时模型配置。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [mod.rs](mod.rs) | `ConversationRegistry` 公开门面与树管理核心：`create` / `prepare_conversation_locked`（在存在活跃 `subtree-reparent:*` 恢复屏障时统一以 `409 invalid-reparent { conversationId, reason: "reparent-recovery-pending" }` 拒绝 `create` 与 `conversation_spawn`、经统一 `resolve_initial_binding`、校验 `max_open_children` 报 `409 max-open-children { parentId, limit }`、深度超限 `409 max-depth-exceeded`）、`get`/`list`/`children`/`tree`/`set_foreground`/`reparent`（未收敛 `subtree-reparent:*` 报 `409 session-busy`、关闭屏障中含待迁移子树报 `409 conversation-closed`、已关闭目标/新父或子树含任意已关闭后代报 `409 invalid-reparent`［后代含 `{ conversationId, closedDescendantId, reason: "subtree-contains-closed" }` 零状态变更］、超限报 `409 max-open-children { parentId, limit }`、环检测 `409 reparent-cycle`、根不可重挂载，并经 `commit_bounded_reparent` 在单锁内对叶子与 `<= 512 KiB` 子树单批原子落盘、对 `> 512 KiB` 宽开放子树使用可恢复 `subtree-reparent:<targetId>` 分块提交）、`terminate(cid)`（收敛式子树关闭与 `409 cannot-close-root` 保护；零 `close()` 别名）以及 `resolve_observe_targets`/`snapshot_observe_item`/`wake_peer_locked` |
| [spawn.rs](spawn.rs) | `Session::spawn_child` 单批原子子对话派生：校验 `max_open_children`（`409 max-open-children { parentId, limit }`）、Phase 1 预留 `pending_spawn_bindings` `{profile_key, model, effort}`、单调收敛 `toolPool`、`resolve_spawn` 回调解析与带 `prompt` 时原子写入 `delegation:<callRef>` + `wait_graph` 镜像边并回传 `delegationRef` |
| [delegate.rs](delegate.rs) | 第 8 协作工具后端 `Session::delegate_conversation`：严守 `commitMutex -> waitGraph` 锁序，依次校验 `self-target` -> `not-found` -> `target-closed` -> `target-paused` -> `artifactRefs` 合法性/可访问性 -> 原子检环插边，并对空闲目标开启专属 Turn 或向忙碌目标写入 FIFO 专责 `pending-directive` |
| [configure.rs](configure.rs) | 宿主 `ConversationRegistry::configure(cid, patch)` 与内置工具 `Session::configure_conversation_for_tool`：写边界物化 `binding_fallback`、`idle` 态按严格持久化 FIFO 折叠前序排队指令、`BINDING_KEY` 同步对账，并统一返回 `{ conversation, applied: "immediate" | "queued", model, effort?, maxOutputTokens? }` 回执（`effort` 为 `None` 或清除后无有效 `maxOutputTokens` 时精确省略对应键，否则返回按能力条目钳位后的有效整数） |
