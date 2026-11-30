# `core/conversation/delegation/` — 多对话委派与协作原语（Layer 3）

本目录实现多对话树上的全部内置协作工具语义，包括权限与 `allowedProfiles`/`maxDepth`/`maxConversations` 拓扑约束、有向等待边死锁检测、已关闭对话只读咨询、带 `artifactRefs` 显式授权的异步消息投递与子树级联取消。对应模块入口为 [../delegation.rs](../delegation.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [wait_graph.rs](wait_graph.rs) | 维护活跃同步等待有向图（`try_acquire_wait_edge` + RAII 释放），在环路形成前以 `deadlock-detected` 拒绝 |
| [spawn.rs](spawn.rs) | 实现 `conversation_spawn`：校验委派白名单、深度/数量上限与模型/工具子集，创建子对话并在提供初始输入时启动首轮执行 |
| [observe.rs](observe.rs) | 实现 `conversation_observe`：只读观察目标对话的生命周期、轮次摘要、活动状态与待决交互 |
| [ask.rs](ask.rs) | 实现 `conversation_ask`：在已关闭或空闲目标对话上通过共享前缀 `sideband()` 执行只读咨询，严禁向已关闭目标写回，并按需写回咨询记录 |
| [send.rs](send.rs) | 实现 `conversation_send`：校验 `artifactRefs` 生产归属并入队目标收件箱，拒绝已关闭目标（`target-closed`），支持 `autoWake` 并如实返回 `woke` 布尔结果 |
| [cancel.rs](cancel.rs) | 校验后代关系（非后代返回 `403 not-descendant`）以支撑 `conversation_cancel` 仅允许取消后代子树 |
