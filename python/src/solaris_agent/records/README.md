# `records/` 模块

定义 `SessionJournal` 的持久化记录结构、多模态附件存储、正交键空间编码与冷重放不变量校验。

## 文件说明

- `__init__.py`：子模块聚合导出。
- `conversation.py`：`SESSION_SCHEMA_VERSION = 6` 与打开前前置校验 `check_session_schema_version`（版本不匹配报 `409 session-schema-unsupported`）、正交键空间读写、根对话标识解析 `resolve_root_conversation_id`（读取 `session:meta.rootConversationId`，遗留 v6 缺省回退 `"main"`）与关闭路径前景自动重置 `maybe_reset_foreground_on_close`（当 `foregroundConversationId` 落入 `closed_ids` 时原子重置至 `rootConversationId`）、基于 `SecondaryMetaIndex` 的工作集窗口加载 `load_active_window_messages`、有限纯 JSON 校验 `validate_json_persistable` 以及 `<= 16 KiB` 元数据校验。
- `summary.py`：跨层共享中性记录前缀常量、零拷贝叠加视图 `OverlayRecords`/`MutableOverlay`、Unicode 标量码点确定性 `preview`/`contentBytes` 提取与截断（纯图片 `contentBytes=0` + `"[image]"` 回退、`0..=512` 码点安全截断、`tool.createdAt=None`）、严格只提取真实外置 `artifactRef`（拒混入内联 `<= 8 KiB` 图片 `sha256`）、每提交行四类逻辑二级元数据提取器（`extract_message_meta`/`extract_attempt_meta`/`extract_call_meta` 含防内联参数污染的 `preparedArtifactRef`/`extract_request_meta` 含 `estimatedInputTokens`［兼容回退 `budget.estimatedInputTokens`］、`modelBindingHash` 与预水合 `resultBodyArtifactRef`/`extract_physical_request_result_body_refs`/`extract_batch_meta`）以及确定性活动分支 `compute_summary_from_parts`（经 `rootConversationId` 回退而非硬编码 `"main"`）。
- `media.py`：多模态 `image` 块 MIME/严格 Base64/魔数/尺寸与 `20 MiB` 上限校验、`> 8192` 字节会话统一附件目录 `artifacts/<sha256>.bin`（`'flat'` 布局为 `<session>.artifacts/<sha256>.bin`）临时文件 + `fsync` + `os.replace` 原子落盘、纯文本模型 `[Image omitted: ...]` 无损降级投影及视觉瓦片 Token 估值。
- `synthetic.py`：成对 `synthetic: True` 工具交换构造器（`conversation_consulted`、`conversation_inbox_delivery`、带 `scope: "replaced_history_only"` 的 `compacted_context_anchor`、非授权路由切换锚点 `route_handoff` / `build_route_handoff_exchange`、`completion_output_required`、任务板未清提醒与通用结算反馈 `completion_settle_feedback`），确保历史无伪造 `role: "user"` 或中间 `role: "system"`。
- `task_board.py`：每对话结构化任务板正交记录 `conv:<cid>:board`、单调 `rev` 与 `activeHeadline`/状态计数摘要计算、`initialTasks` 与 `task_board(update)` 参数校验，以及保护 Prefix KV Cache 的瞬态 Layer 7 XML 通知计算 `compute_task_board_notice`（支持 `initial`/`compacted` 与 `stale` 合并）。
- `interaction.py`：持久化 HITL `interaction:<id>` 记录结构校验与按键前缀/索引过滤读取。
- `attempt.py`：`request:<ref>` 与 `attempt:<ref>:<n>` 键及变更构造器。
- `binding.py`：会话 `binding` 实现指纹记录构造（`BINDING_KEY`、`record`）。
- `closure.py`：基于工作集与 `journal.point_ready_fast` 的闭合边界 `closed_boundary_index` 与零历史扫描静默安全点判定 `point_ready`。
- `timeline.py`：时间线节点（支持可选 `kind="rewind"` 显式 `forkNode`）、分支、安全点、可见历史推导（优先消费 `journal.iter_timeline_items()` 实现 0 `pread` 推导）与下沉至 L1 供 L4/L5 共享的分支区间可见性判定 `is_seq_visible_in_branch`。
