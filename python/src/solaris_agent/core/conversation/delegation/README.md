# `core/conversation/delegation/` 模块

实现跨对话派生、观察、只读旁路提问、收件箱发送、后代取消及死锁检测。

## 文件说明

- `__init__.py`：模块导出聚合。
- `wait_graph.py`：会话级有向依赖等待图 `DependencyWaitGraph`，支持任意长度环路（2 节点 / N 节点）的同步 BFS 检测。
- `spawn.py`：`conversation_spawn` 参数解析与子对话创建派发。
- `observe.py`：`conversation_observe` 即时快照（`wait=False`）与四源唤醒零槽位挂起（`wait=True`）。
- `ask.py`：`conversation_ask` 基于 `sideband` 的双端留痕（`conversation_consulted`），支持可选 `toolsMode`（默认 `"inherit"`），禁止自问，允许对已关闭对话只读零回写提问。
- `send.py`：`conversation_send` 在提交锁内原子落盘收件箱并触发自动唤醒（禁止自发、拒绝已关闭目标）。
- `cancel.py`：`conversation_cancel` 严格后代校验（非后代返回 `403 not-descendant`）与子树取消。
