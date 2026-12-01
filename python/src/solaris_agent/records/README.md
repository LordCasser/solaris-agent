# `records/` 模块

定义 `SessionJournal` 的持久化记录结构、多模态附件存储、正交键空间编码与冷重放不变量校验。

## 文件说明

- `__init__.py`：子模块聚合导出。
- `conversation.py`：`SESSION_SCHEMA_VERSION = 6` 与打开前前置校验 `check_session_schema_version`（版本不匹配报 `409 session-schema-unsupported`）、正交键空间（`session:meta`、`session:overrides`、`conversation:<cid>` 含中性 `toolPool` 与规范 `activeBinding`［`instructionPreset`/`loadedSkills`］且拒绝旧版 `birthTools`、`conv:<cid>:msg:<index>`、`conv:<cid>:turn:<tid>`、`conv:<cid>:compaction`、`conv:<cid>:inbox:<id>`、`conv:<cid>:pending-directive:<reqId>`、`directive:<cid>:<reqId>`、`post-event:<cid>:<reqId>`）的读写及 `<= 16 KiB` 对话 `metadata` 校验。
- `media.py`：多模态 `image` 块 MIME/严格 Base64/魔数/尺寸与 `20 MiB` 上限校验、`> 8192` 字节会话统一附件目录 `artifacts/<sha256>.bin`（`'flat'` 布局为 `<session>.artifacts/<sha256>.bin`）临时文件 + `fsync` + `os.replace` 原子落盘、纯文本模型 `[Image omitted: ...]` 无损降级投影及视觉瓦片 Token 估值。
- `synthetic.py`：成对 `synthetic: True` 工具交换构造器（`conversation_consulted`、`conversation_inbox_delivery`、带 `scope: "replaced_history_only"` 的 `compacted_context_anchor`、`completion_output_required`、任务板未清提醒与通用结算反馈 `completion_settle_feedback`），确保历史无伪造 `role: "user"` 或中间 `role: "system"`。
- `task_board.py`：每对话结构化任务板正交记录 `conv:<cid>:board`、单调 `rev` 与 `activeHeadline`/状态计数摘要计算、`initialTasks` 与 `task_board(update)` 参数校验，以及保护 Prefix KV Cache 的瞬态 Layer 7 XML 通知计算 `compute_task_board_notice`（支持 `initial`/`compacted` 与 `stale` 合并）。
- `interaction.py`：持久化 HITL `interaction:<id>` 记录结构校验与过滤读取。
- `attempt.py`：`request:<ref>` 与 `attempt:<ref>:<n>` 键及变更构造器。
- `binding.py`：会话 `binding` 实现指纹记录构造（`BINDING_KEY`、`record`）。
- `closure.py`：基于正交消息流推导闭合边界 `closed_boundary_index` 与静默安全点闭合判定 `point_ready`。
- `timeline.py`：时间线节点、分支、安全点（`conversation-start` / `conversation-turn`）与可见历史推导。
