# `runtime/collaboration/` 模块

位于 L4（执行内核 / Layer 3 跨对话协作子层），提供持久化对话 `Inbox`、四源唤醒观测与防死锁等待图，以及 `conversation_spawn` / `conversation_observe` / `conversation_ask` / `conversation_send` / `conversation_cancel` 内置协作工具。

## 文件说明

- `__init__.py`：聚合导出协作工具声明、执行入口、`Inbox` 读写与 `DependencyWaitGraph`。
- `inbox.py`：每对话持久化 `conv:<cid>:inbox:<id>` 的读取与原子认领物化（`load_queued_inbox`、`claim_inbox_changes_and_exchanges`）。
- `wait_graph.py`：跨对话等待依赖图 `DependencyWaitGraph`，检测 `ask` / `observe(wait=true)` 环路并立即拒绝死锁。
- `spawn.py`：`conversation_spawn` 声明与参数校验（阻断模型伪造 `metadata`，委派 `Session.spawn_child` 预占并创建子对话）。
- `observe.py`：`conversation_observe` 声明与四源唤醒等待实现（目标终态、状态变化、父收件箱、取消信号，零采样透传受权 `taskBoard` 摘要）。
- `ask.py`：`conversation_ask` 声明与跨对话同步旁路询问（默认 `tools_mode="inherit"`，回写 `conversation_consulted` 合成对）。
- `send.py`：`conversation_send` 声明与跨对话持久化异步投递及目标安全唤醒。
- `cancel.py`：`conversation_cancel` 声明与严格后代子树取消权限校验。
