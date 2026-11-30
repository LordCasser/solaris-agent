# `records/` — 持久化记录契约与构造层

本目录定义写入 `Journal` 的逻辑记录结构、键命名规则与反序列化校验，确保各层状态机对持久化事实达成单一真值。对应模块入口为 [../records.rs](../records.rs)。

## 子目录说明

- [timeline/](timeline/README.md)：分支（`timeline:branch:*`）、节点（`timeline:node:*`）、当前指针（`timeline:current`）与索引重建

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [binding.rs](binding.rs) | `binding` 记录构造与读取（记录 `rootProfileId`、`profiles` 映射、各 Profile 摘要与 `implementationHash`） |
| [conversation.rs](conversation.rs) | `SESSION_SCHEMA_VERSION = 5` 与前置 `validate_session_schema_version`（`409 session-schema-unsupported`）、`session:meta`、`session:overrides`（分支作用域持久覆盖）、`conversation:<cid>`（含 `ConversationToolPool` [`Locked` / `Dynamic`]、可选 `activeBinding.tools`、`pauseNote` 与 `activeBinding.settlePreset`）、`conv:<cid>:msg:<idx>`、`conv:<cid>:turn:<tid>`（含 `outputKind`）、`conv:<cid>:compaction`、`conv:<cid>:pending-directive:<reqId>` 记录键与加载器 |
| [interaction.rs](interaction.rs) | `interaction:<id>` 持久化 HITL 记录键、状态校验与过滤查询器 |
| [synthetic.rs](synthetic.rs) | 合规合成工具配对构造器（`assistant(toolCalls)` + `tool` 消息对，含 `compacted_context_anchor`、收件箱投递、咨询写回、严格完成提醒、任务板清理提醒 `completion_gate_reminder`、结算打回反馈 `completion_settle_feedback` 与 Layer 7 尾部瞬态 `task_board_notice`/`tool_changes_notice`，杜绝伪造 `role: user`） |
| [task_board.rs](task_board.rs) | 分支作用域 `conv:<cid>:board` 结构化任务板记录构造与校验、`activeHeadline`/`summary` 聚合、XML 格式化及 KV 缓存安全的尾部 `compute_task_board_notice`（`initial`/`compacted`/`stale` 组合投影） |
| [attempt.rs](attempt.rs) | `request:<ref>` 与 `attempt:<ref>:<num>` 记录键、校验及汇总构造器 |
| [closure.rs](closure.rs) | 闭合检查工具，核验日志内消息、调用、轮次与响应引用的结构一致性 |
| [timeline.rs](timeline.rs) | 汇聚并导出 `timeline/` 子模块的时间线分支、节点与校验接口 |
