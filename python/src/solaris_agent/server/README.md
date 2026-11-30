# `server/` 模块

进程内宿主服务层，管理数据卷独占锁、跨 Profile/Tool/Provider 交叉校验、每会话实现指纹及会话打开/创建/删除生命周期。

## 文件说明

- `__init__.py`：导出 `AgentServer`、`create_agent_server`、`compute_session_implementation_hash`。
- `agent_server.py`：`create_agent_server` 装配校验（默认挂载 `DefaultProtocol`，支持 `resolve_spawn_metadata` 钩子）、`VolumeLock` 持有、`create_session`（含 `initial_tasks` 原子建板）、`open_session`、原生存储级 `fork_session`（静默校验、历史安全点切分、废弃回退分支与无关 `<sha256>` 产物过滤、连续序号重写与原子落盘）、`list_sessions`、`delete_session` 与 `close`。
- `implementation.py`：按会话计算可达 Profile（根 Profile + `delegation.allowedProfiles` 闭包 + 会话中已持久化子对话 Profile）、完整工具参数 Schema、`completion` 结算策略声明（`hasSettlePolicy`、`settlePresetNames`、`maxSettleBounces`）与 `taskBoard` 配置的 `implementationHash`。
