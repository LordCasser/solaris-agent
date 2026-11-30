# `server/` 模块

进程内宿主服务层，管理数据卷独占锁、跨 Profile/Tool/Provider 交叉校验、每会话实现指纹及会话打开/创建/删除生命周期。

## 文件说明

- `__init__.py`：导出 `AgentServer`、`create_agent_server`、`compute_session_implementation_hash`。
- `agent_server.py`：`create_agent_server` 装配校验（未显式传入 `protocol` 时默认使用 `DefaultProtocol`）、`VolumeLock` 持有、`create_session`、`open_session`、`list_sessions`、`delete_session` 与 `close`。
- `implementation.py`：按会话计算可达 Profile（根 Profile + `delegation.allowedProfiles` 闭包 + 会话中已持久化子对话 Profile）与完整工具参数 Schema（含 `to_model_parts` 声明标记）的 `implementationHash`。
