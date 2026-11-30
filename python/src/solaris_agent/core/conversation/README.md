# `core/conversation/` 模块

负责跨对话持久化收件箱与子对话协作原语。

## 文件说明

- `__init__.py`：导出收件箱函数与 `delegation` 子模块。
- `inbox.py`：收件箱排队消息与宿主 `post_event` 事件读取、`build_inbox_record` 与在 `BoundaryCommit` 第 1 步原子认领为成对 `synthetic: True` `conversation_inbox_delivery` 交换（携带 `source`、`content`、`data`、`coalesceCount`、`artifactRefs`）。

## 子模块

- [delegation/](delegation/README.md)：`conversation_spawn`、`conversation_observe`、`conversation_ask`、`conversation_send`、`conversation_cancel` 与 `DependencyWaitGraph`。
