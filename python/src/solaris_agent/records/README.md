# `records/` 模块

定义 `SessionJournal` 的持久化记录结构、多模态附件存储、正交键空间编码与冷重放不变量校验。

## 文件说明

- `__init__.py`：子模块聚合导出（导出 `runtime_event` 与 `delegation`，已移除旧 `synthetic`）。
- `conversation.py`：`SESSION_SCHEMA_VERSION = 7` 与打开前前置校验 `check_session_schema_version`（版本非 `7` 报 `409 session-schema-unsupported({found, supported: 7})`）、正交键空间读写（含 `stagedEvents` 取代 `stagedBackfills`、`createdBy` 溯源）、超宽子树分批关闭持久意图记录 `subtree-close:<targetId>`（`SUBTREE_CLOSE_PREFIX`、`subtree_close_change`、`subtree_close_clear_change`、`find_open_subtree_close_targets`、`is_in_open_subtree_close`）、剥离大体积正文同时保全 `requestId` 幂等/冲突与 `delegationRef` 的紧凑取消墓碑（`build_cancelled_inbox_tombstone`、`build_cancelled_pending_directive_tombstone`）、根对话标识解析 `resolve_root_conversation_id` 与关闭路径前景自动重置 `maybe_reset_foreground_on_close`、基于 `SecondaryMetaIndex` 的工作集窗口加载 `load_active_window_messages`、有限纯 JSON 校验 `validate_json_persistable` 以及 `<= 16 KiB` 元数据校验。
- `runtime_event.py`：Schema v7 封闭 12 类原生 `role: "event"` 运行事件构造与校验（9 持久化：`conversation_consulted`、`conversation_inbox_delivery`、`delegation_assigned`、`delegation_settled`、`route_handoff`、`tool_scheduling_results`、`strict_mode_nudge`、`task_board_settle_reminder`、`completion_settle_feedback`；3 瞬态专属：`compacted_context_anchor`［`scope: "replaced_history_only"`］、`task_board_notice`、`tool_changes_notice`），彻底取代已删除的 `synthetic.py`；严禁写入 `synthetic`/`toolCalls`/`callId`/`callRef`/`name`/`isError`，提供 `validate_persistent_runtime_event(spec, *, allow_created_at=True)`（公共 `record_event` 入口传 `allow_created_at=False` 严格拒绝 `createdAt` 与任意未知键报 `400 invalid-input`）、`build_staged_event` 与 `materialize_runtime_event`。
- `delegation.py`：持久化委派契约 `delegation:<callRef>` 记录构造、查询、结案与有界 `outcome` 投影（普通文本 `summary <= 4096 B` 省略 `output`，`submit_turn_output` 填充 `output <= 8192 B` 与可选短 `summary`；含 `artifactRefs`、`producerCallRefs` 与开放/终态/异常状态集合）。
- `summary.py`：跨层共享中性记录前缀常量、零拷贝叠加视图 `OverlayRecords`/`MutableOverlay`、Unicode 标量码点确定性 `preview`/`contentBytes` 提取与截断、严格只提取真实外置 `artifactRef`、每提交行二级元数据提取器（`extract_message_meta` 移除 `synthetic` 并新增可选 `event`、`extract_attempt_meta` 按 `usage-statistics@0.4.0` 校验可空顶层 `usage`/`finalFields` 与内层非法值 `malformed` 标记及唯一身份 `digest`、`extract_delegation_meta`、`extract_call_meta`、`extract_request_meta`、`extract_batch_meta`）以及确定性活动分支 `compute_summary_from_parts`。
- `media.py`：多模态 `image` 块 MIME/严格 Base64/魔数/尺寸与 `20 MiB` 上限校验、`> 8192` 字节会话统一附件目录 `artifacts/<sha256>.bin`（`'flat'` 布局为 `<session>.artifacts/<sha256>.bin`）临时文件 + `fsync` + `os.replace` 原子落盘、纯文本模型 `[Image omitted: ...]` 无损降级投影及视觉瓦片 Token 估值。
- `task_board.py`：每对话结构化任务板正交记录 `conv:<cid>:board`、单调 `rev` 与 `activeHeadline`/状态计数摘要计算、`initialTasks` 与 `task_board(update)` 参数校验，以及保护 Prefix KV Cache 的瞬态 Layer 7 XML 通知计算 `compute_task_board_notice`（统一 stale 标签 `<task_board_notice reason="stale" ...>`，同步匹配 `task_board_settle_reminder`）。
- `interaction.py`：持久化 HITL `interaction:<id>` 记录结构校验与按键前缀/索引过滤读取。
- `attempt.py`：`request:<ref>` 与 `attempt:<ref>:<n>` 键、变更构造器、`MAX_SAFE_INT` 与形态冲突检测及权威形态选取 `_authoritative_form`。
- `binding.py`：会话 `binding` 实现指纹记录构造（`BINDING_KEY`、`record`）。
- `closure.py`：基于工作集与 `journal.point_ready_fast` 的闭合边界 `closed_boundary_index` 与零历史扫描静默安全点判定 `point_ready`（核验 `stagedEvents` 为空、不存在 `status in ("queued", "running")` 的未结案委派且不存在 `status == "closing"` 的持久 `subtree-close:*` 意图）。
- `timeline.py`：时间线节点（支持可选 `kind="rewind"` 显式 `forkNode`）、分支、安全点、可见历史推导与下沉至 L1 供 L4/L5 共享的分支区间可见性判定 `is_seq_visible_in_branch`。
