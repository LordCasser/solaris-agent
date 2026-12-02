# `session/` — `Session` 协调门面层（L5）

本目录位于 L5 会话层（父模块 [../session.rs](../session.rs)，`pub mod session`），严格位于 L5 `observation/` 之上、`server/` 之下（零 `crate::server::*` 导入）。`Session` 封装 L4 `Arc<SessionCore>`（[../runtime/host.rs](../runtime/host.rs)）、L5 `Arc<WatchHub>`（[../observation/watch.rs](../observation/watch.rs)）与 L4 `Arc<InteractionChannel>`（[../runtime/interaction.rs](../runtime/interaction.rs)），并通过多文件 `impl Session` 与 `impl ExecutionHost for Session` 承载单会话协调与公开 API；同时在 [../session.rs](../session.rs) 保留 `session::interactions` 与 `session::watch` 向后兼容公开重导出路径。

## 子目录说明

- [directive/](directive/README.md)：指令单飞幂等提交（`commit.rs`）与对话轮次控制（`control.rs`）

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../session.rs](../session.rs) | 父模块声明与公开导出聚合，重导出索引化/全分支读路径类型（含 `BranchSummary`/`ReadArtifactOptions`/`ArtifactKind`/`ArtifactSlice`/`UpdateMetadataOptions`）与 `SessionInspector`，并提供向后兼容的 `pub mod interactions` / `pub mod watch` 重导出块 |
| [session.rs](session.rs) | `Session` 主结构、`impl ExecutionHost for Session`、短锁委托（`with_state` 复用 `SessionCore`）、同步只读投影入口（`view`/`branches`/`turns`/`turns_in_branch`/`messages`/`messages_page`/`message_summaries`/`task_board`/`activity`/`tool_facts`/`tool_facts_in_branch`/`tool_facts_by_refs`/`tool_value`/`read_artifact`/`usage`/`context`/`context_budget`）、`recover`/`compact`/`run_sideband_for`/`when_idle`、未注册同步关闭 `close_unregistered_sync`、零发布删除预留 `reserve_for_deletion`（调用 `close_without_publish` 避免持锁写盘）与单飞 `close`（并重导出 `CredentialResolverFn`） |
| [inspector.rs](inspector.rs) | 无锁时间点只读同步句柄 `SessionInspector`（由 `AgentServer::inspect_session` 返回，自持钉死只读 `Journal` 与 `artifacts_dir`），统一暴露 `view()`（11 字段 `InspectorSessionView`）、`conversations()`、`branches()`、`turns()`、`messages_page()`、`message_summaries()`、`tool_facts()`、`tool_facts_in_branch()`、`tool_facts_by_refs()`、`tool_value()`、`read_artifact()`、`usage()`、`list_safe_points()` 及幂等 `close()`（关闭后报 `503 session-closed`） |
| [conversation.rs](conversation.rs) | 单对话句柄 `ConversationHandle`（对称暴露固定作用域的 `messages_page`/`message_summaries`/`tool_facts_by_refs`）与选项结构 `CreateConversationOptions`（对称支持 `skills`/`instruction_preset`/`metadata`/`initial_tasks`）、`ProbeOptions`（支持 `SidebandToolsMode`） |
| [registry.rs](registry.rs) | `ConversationRegistry` 树拓扑管理（创建、`BINDING_KEY` 同步对账、`metadata`/`skills`/`instruction_preset`/`initial_tasks` 播种、`toolPool` 单调收敛代数、单焦点 `foreground`、父关闭安全重挂载）及 `Session` 委派钩子（两阶段短锁 `spawn_child` + 取消竞态 `resolve_spawn` + `inherit_skills: Intersect` + Phase-2 实时内存快照复核、`resolve_observe_targets`、`snapshot_observe_item`、`wake_peer_locked`；纯树查询复用 L1 `records::conversation`） |
| [directive.rs](directive.rs) | `DirectiveBehavior`/`DirectiveOptions` 公开类型、四控制动词与九项单例配置槽校验（含 `instructions` 预设/`null` 清空、`skills` 允许 `[]` 与统一错误码 `invalid-input`/`invalid-skill-id`/`skill-not-registered`/`skill-not-allowed`/`invalid-instruction-preset`/`invalid-settle-preset`）、锁外多模态图片持久化与可交换指令指纹计算（提交与控制实现位于 [directive/](directive/README.md)） |
| [overrides.rs](overrides.rs) | 三层覆盖入口 `set_overrides`（`Memory` / `Session` 双作用域并经 `event_sink` 推送 `tools_changed`）、`overrides`、`list_tools`、会话限额覆盖 `update_limits` 与可变会话元数据顶层合并补丁 `UpdateMetadataOptions`/`Session::update_metadata`（16 KiB 校验、保留嵌套 `null`、规范相等零写短路、零安全点零 `WatchStream` 事件、绝不触碰 `conversation:<cid>.metadata`） |
| [timeline.rs](timeline.rs) | 安全点分页 `list_safe_points`（未知 `branch_id` 统一返回 `404 branch-not-found`）、CAS/幂等分支回退 `rewind_to_safe_point`（于 `next_seq` 原子创建 `forkNode` 不发新安全点，保留实时 `session:meta.{metadata, updatedAt, limitOverrides}`、恢复目标 `foregroundConversationId` 并同步对账 `BINDING_KEY`）及 `Session::{safe_points, list_safe_points, rebind, rewind}`（`rebind` 返回精确引用完整性错误码；`commit_with_timeline` 位于 L4 `runtime/host.rs`） |
| [events.rs](events.rs) | `Session::watch` 订阅入口与外部异步事件投递 `PostEventOptions` / `Session::post_event`（支持合并键、3 态唤醒、经 `SecondaryMetaIndex` 零历史 `pread` 校验 `p1.`/`<sha256>` 附件并拒绝裸 UUID、保护 `Paused`/挂起中 `ask_user`；提交事件派生位于 L5 `observation/watch.rs`） |
