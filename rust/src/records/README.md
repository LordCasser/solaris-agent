# `records/` — 持久化记录契约与纯投影层（L1）

本目录位于 L1（父模块 [../records.rs](../records.rs)，crate 私有），仅依赖 L0 `errors`/`util`，定义写入 `Journal` 的逻辑记录键、构造器、Schema 校验与纯无状态记录扫描函数，供 L2–L5 共享且无反向依赖。

## 子目录说明

- [timeline/](timeline/README.md)：分支（`timeline:branch:*`）、节点（`timeline:node:*`）、当前指针（`timeline:current`）与时间线索引校验

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [attempt.rs](attempt.rs) | `request:<ref>` 与 `attempt:<ref>:<num>` 键/变更构造器、`UsageQuery`（可选 `conversation_id`/`branch_id`/`purpose` 过滤）、按物理序冲突/畸形核验 `unique_attempt_forms`（`503 corrupt-session`，顶层 `usage: null`/`finalFields: null` 豁免）、基于 `AttemptMeta` 的 `usage-statistics@0.4.0` 零 `pread` 聚合 `project_usage_from_attempts`（5 维 `UsageMetric`、`incompleteAttempts`、`tokens.total: u64 \| null`、7 字段 `cache` 与 `503 usage-overflow`）及独立逐字段已确认下界 `confirmed_session_tokens_lower_bound`（覆盖全物理分支全部唯一 attempt，逐字段累加 `finalFields` 确认的 `input` 与 `output`） |
| [binding.rs](binding.rs) | `binding` 记录键与构造器（存储会话 `boundHash` 与绑定时间，对应 L3 [../surface/implementation.rs](../surface/implementation.rs)） |
| [conversation.rs](conversation.rs) | `SESSION_SCHEMA_VERSION = 7` 与前置 `validate_session_schema_version`（旧版 `< 7` 及 `> 7` 返 `409 session-schema-unsupported { found, supported: 7 }`）、`session:meta`（含 `root_conversation_id_from_meta`/`foreground_conversation_id_from_meta`）/`session:overrides`/`conversation:<cid>`（含 `stagedEvents`、`ConversationToolPool` 与规范 `ActiveBinding`）/消息/轮次/压缩/待决指令与排队收件箱加载器 `load_queued_inbox`（下沉至 L1 打破 L4 `runtime/` 内部环）、持久子树关闭意图 `SUBTREE_CLOSE_PREFIX`（`subtree-close:<targetId>` 构造/解析与活跃后代拦截判定 `active_subtree_close_roots`/`is_under_active_subtree_close`）、持久宽子树重挂载屏障 `SUBTREE_REPARENT_PREFIX`（`subtree-reparent:<targetId>` 构造/解析/墓碑与 `active_subtree_reparents`）、紧凑取消墓碑 `compact_cancelled_inbox`/`compact_cancelled_pending_directive`（剥离大载荷保留精简审计字段防单批超限），以及纯对话树查询 `children_of_in_records` / `is_descendant_in_records` |
| [delegation.rs](delegation.rs) | 纯 L1 分支作用域 `delegation:<callRef>` 记录键、纯构造器与无状态查询（含 `artifactRefs`、`producerCallRefs`、有界 `outcome`［`summary <= 4096 B`、`output <= 8192 B`］、`is_delegation_unsettled`/`is_delegation_abnormal_or_paused`、`build_delegation_record`/`settle_delegation_record`、`load_all_delegations` 及供 `DependencyWaitGraph` 同步的 `collect_active_delegation_edges`［过滤已死父轮防 QNX 残留边］；按轮索引化的 O(turn delegations) 查询 `load_turn_delegations` 位于 L2 [../storage/journal/queries.rs](../storage/journal/queries.rs)，多记录状态转移与结算编排已上移至 L4 [../runtime/collaboration/settlement.rs](../runtime/collaboration/settlement.rs)） |
| [interaction.rs](interaction.rs) | `interaction:<id>` 持久化 HITL 记录键与过滤加载器 |
| [runtime_event.rs](runtime_event.rs) | 原生 `role: "event"` 运行事件（Schema v7，彻底取代原 `synthetic.rs`）：封闭 12 类事件常量表（9 持久 `PERSISTENT_RUNTIME_EVENT_KINDS` + 3 瞬态专属 `TRANSIENT_RUNTIME_EVENT_KINDS`）、公开 `RuntimeEventSpec`（`impl From<RuntimeEventSpec> for Value`）、9 类持久化白名单校验 `validate_durable_runtime_event_spec`（拒未知/瞬态名报 `400 invalid-input`）、`stagedEvents` 原子物化 `materialize_staged_events_into_changes` 与全部 12 类事件消息构造器（所有模型可见信息均在 `content`/`parts`，`meta` 永不上送 LLM，严禁携带 `synthetic`/`toolCalls`/`callId`/`callRef`/`name`/`isError`） |
| [summary.rs](summary.rs) | 下沉至 L1 的中性记录键前缀常量（含 `DELEGATION_PREFIX`、`SUBTREE_CLOSE_PREFIX` 与 `SUBTREE_REPARENT_PREFIX`）、外置参数存根唯一判别器 `INLINE_ARGUMENT_BYTES`（64 KiB）/`parse_offload_stub`、跨语言确定性 Unicode 标量 `preview`/`contentBytes` 提取器、仅采集外置 `artifactRef` 的图片引用提取器、预水合 `resultBody.artifactRef` 提取器、工作集键分类规则（`subtree-close:*` 仅在 `status == "closing"` 时留存，`completed` 自动剔除；`subtree-reparent:*` 仅在 `status == "reparenting"` 时留存，`null` 墓碑自动剔除）、逻辑 ISO-8601 `updatedAt` 归约与二级元数据结构体（`MessageMeta`［移除 `synthetic` 新增 `event: Option<String>`］/`AttemptMeta`［5 维 `Option<u64>`、`final_fields`、`malformed`、`digest`］/`CallMeta`/`RequestMeta`/`TurnMeta`/`RowMeta`）。延迟工具只从显式 `admitted` 提取，命中页不授予调用资格 |
| [task_board.rs](task_board.rs) | 分支作用域 `conv:<cid>:board` 记录键、校验与汇总构造器（运行时解析、可见性授权与 XML 通知投影位于 L4 [../runtime/taskboard.rs](../runtime/taskboard.rs)） |
| [timeline.rs](timeline.rs) | 聚合导出 [timeline/](timeline/README.md) 子模块接口 |
