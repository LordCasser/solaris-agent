# `server/` — 服务装配与数据卷入口层

本目录实现 `AgentServer`：负责校验与冻结 Profile/Tool/Provider 配置、计算确定性 `implementationHash`、持有数据卷排他 `VolumeLock`，以及管理会话的创建、冷开、列举、安全删除与关闭。对应模块入口为 [../server.rs](../server.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [agent_server.rs](agent_server.rs) | 实现 `AgentServerOptions`（含 `resolve_spawn_metadata`）、`CreateSessionOptions`（含 `initial_tasks`）、`ForkSessionOptions`、`AgentServer`（含存储层单分支重写与仅复制被引用附件的 `fork_session`）与 `create_agent_server`：管理已打开会话表、冷开重放与漂移检测、静默检查（`409 session-busy`）以及级联释放卷锁 |
| [implementation.rs](implementation.rs) | 基于规范化 JSON 计算 `implementationHash`（纳入 Profile 模型/工具/限制/完成策略与 `hasSettlePolicy`/`settlePresetNames`/`maxSettleBounces`/`taskBoard`、HITL 配置及每个注册工具属性），用于冷开时检测代码漂移 |
