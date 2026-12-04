# `records/` — 持久化记录契约与纯投影层（L1）

本目录位于 L1（父模块 [../records.rs](../records.rs)，crate 私有），仅依赖 L0 `errors`/`util`，定义写入 `Journal` 的逻辑记录键、构造器、Schema 校验与纯无状态记录扫描函数，供 L2–L5 共享且无反向依赖。

## 子目录说明

- [timeline/](timeline/README.md)：分支（`timeline:branch:*`）、节点（`timeline:node:*`）、当前指针（`timeline:current`）与时间线索引校验

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [attempt.rs](attempt.rs) | `request:<ref>` 与 `attempt:<ref>:<num>` 键/变更构造器，以及基于 `SecondaryMetaIndex` `AttemptMeta` 的纯零 `pread` 五维用量聚合 `project_usage_from_attempts`（供 L2 `Journal::project_usage`、L4 `boundary` 配额检查与 L5 `Session`/`SessionInspector` 复用） |
| [binding.rs](binding.rs) | `binding` 记录键与构造器（存储会话 `boundHash` 与绑定时间，对应 L3 [../surface/implementation.rs](../surface/implementation.rs)） |
| [conversation.rs](conversation.rs) | `SESSION_SCHEMA_VERSION = 6` 与前置 `validate_session_schema_version`、`session:meta`（含 `root_conversation_id_from_meta`/`foreground_conversation_id_from_meta` 与历史 v6 `"main"` 回退）/`session:overrides`/`conversation:<cid>`（含 `ConversationToolPool` 与规范 `ActiveBinding`）/消息/轮次/压缩/待决指令记录构造与加载器，以及纯对话树查询 `children_of_in_records` / `is_descendant_in_records` |
| [interaction.rs](interaction.rs) | `interaction:<id>` 持久化 HITL 记录键与过滤加载器 |
| [summary.rs](summary.rs) | 下沉至 L1 的中性记录键前缀常量、外置参数存根唯一判别器 `INLINE_ARGUMENT_BYTES`（64 KiB）/`parse_offload_stub`（严控精确双键 `{artifactRef, bytes}`、小写 64-hex 与 `bytes > 65_536`，防内联业务对象误判，供 L1/L4/L5 共享）、跨语言确定性 Unicode 标量 `preview`/`contentBytes` 提取器（`truncate_unicode_scalars`/`extract_message_text_stats`）、仅采集外置 `artifactRef`（排除内联 `<= 8 KiB` `sha256`）的图片引用提取器、预水合 `resultBody.artifactRef` 提取器、工作集键分类规则、逻辑 ISO-8601 `updatedAt` 归约与二级元数据结构体（`MessageMeta`/`AttemptMeta`/`CallMeta` 含 `prepared_artifact_ref`/`RequestMeta` 含 `result_body_artifact_ref`、`estimated_input_tokens` 与 `model_binding_hash`/`TurnMeta`/`RowMeta`） |
| [synthetic.rs](synthetic.rs) | 合规合成工具配对构造器（`assistant(toolCalls)` + `tool`，覆盖压缩锚点、收件箱、咨询写回、完成提醒、任务板清理提醒、结算反馈、`route_handoff` 跨路由交接提示及 Layer 7 尾部瞬态通知） |
| [task_board.rs](task_board.rs) | 分支作用域 `conv:<cid>:board` 记录键、校验与汇总构造器（运行时解析、可见性授权与 XML 通知投影位于 L4 [../runtime/taskboard.rs](../runtime/taskboard.rs)） |
| [timeline.rs](timeline.rs) | 聚合导出 [timeline/](timeline/README.md) 子模块接口 |
