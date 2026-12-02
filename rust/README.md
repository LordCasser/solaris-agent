# `solaris-agent` — Rust 原生云端 Agent SDK

`rust/` 是 Solaris Agent 云端运行时 SDK 的 Rust 原生实现（`0.11.1`，Edition 2024，MSRV `1.89`），完整交付 **Layers 1–5 + v0.5.0–v0.11.1** 统一正交架构：进程内零新增依赖实时 `SkillLoader`（含防抖 `lstat` 监听器、单飞合并 `reload()`、1-to-1 `AgentServer` 绑定与第 15 类 `WatchStream` 事件 `skills_changed`，彻底移除 `.skill-blobs/` 与 `skills.json`）、`Session::update_metadata`（顶层合并保留嵌套 `null`、16 KiB 校验、键序无关零写短路、与 `rewind` 统一 `forkNode` 及 `fork_session` 元数据严格隔离）、`Session`/`SessionInspector` 完整只读轨迹闭环（`branches()`、`turns_in_branch()`/`turns()`、`tool_facts_in_branch()` 与分支归属验签 `read_artifact()`）、O(working_set) 惰性前缀冷开与可丢弃重算 v7 派生读索引（`INDEX_VERSION = 7`，`family = "journal-v7"`，含 `prepared_artifact_ref`、预水合按 `seq` 索引 `RequestMeta.result_body_artifact_ref` 时间线区间分支隔离与最近 2 代保留）、复用只读 `File` 句柄浅水合 `read_request_result`、强类型索引化读路径（`messages_page`、`tool_facts_by_refs`、`message_summaries`）、基于 `tokio::task::spawn_blocking` 的非阻塞异步冷开/分叉/删除/枚举与取消安全 RAII 交接、100% 无锁只读 `AgentServer::list_session_summaries` 与 `AgentServer::inspect_session`、零新增依赖的独立 `agentskills.io` 解析与发现原语、纯声明式 `Profile.knowledge`、统一 `resolve_spawn`、保 KV Cache `load_skill`、终态自封顶 `read_artifact`、`SESSION_SCHEMA_VERSION = 6` 纯结构 `implementation_hash`、动态 `HostSurfaceSnapshot`/`update_surface`、中性 `ToolPool`、三层会话覆盖栈、声明式存储布局与双粒度排他锁、内置三协议流式适配器（含 `openai-responses` 无损 `reasoning_text`/`summary_text` 往返与 Layer 7/`synthetic: true` 合成工具对线级投影）、多模态附件、5 泳道调度、通用 `CompletionGate`、可选 `TaskBoard`、选择性压缩与持久化 HITL 崩溃恢复。

根合同规格见 [../openspec/specs/](../openspec/specs/)，跨语言进展见 [../docs/implementation-matrix.md](../docs/implementation-matrix.md)。

## 公开 API 分组（`solaris_agent::*`）

| 能力分组 | 核心公开导出 | 职责边界 |
|---|---|---|
| 声明、技能解析与加载器 | `define_profile`、`define_tool`、`define_mcp_tools`、`parse_skill_markdown`、`parse_skill_dir`、`discover_skills`、`SkillLoader`、`SkillLoaderOptions`、`SkillWatchOptions`、`SkillReloadEvent`、`SkillReloadResult`、`SkillTransformFn`、`SkillReloadCallbackFn`、`ProfileOptions`、`KnowledgeOptions`、`SkillDefinition`、`SkillSummary`、`SkillDisclosureMode`、`SkillResourceKind`、`SkillResourceEntry`、`ParsedSkill`、`DiscoveredSkill`、`ParseSkillOptions`、`DiscoverSkillsOptions`、`SkillIdStrategy`、`SkillDuplicatePolicy`、`SkillValidationMode`、`SkillDiscoveryDiagnostic`、`SkillDiagnosticSeverity`、`is_valid_skill_id`、`is_valid_skill_pattern`、`match_skill_pattern`、`InheritSkillsMode`、`MetadataOverride`、`SpawnResolveContext`、`SpawnResolution`、`ResolveSpawnFn`、`ToolOptions`、`ToolOwner`、`ToolDelivery`、`ToolStatus`、`ToolPoolMode`、`ToolDiscoveryMode`、`ToolPoolConfig`、`SidebandToolsMode`、`DEFAULT_TOOL_KIND`、`DEFAULT_TOOL_GROUP`、`LAYER7_NOTICE_NAMES`、`SESSION_SCHEMA_VERSION`、`ContentPart`、`ToolToModelPartsFn`、`CompletionPolicy`、`TurnSettleContext`、`SettleCandidate`、`SettleDecision`、`SettlePolicyFn`、`SettleProbeOptions`、`SettleProbeResult`、`TaskBoardConfig`、`TaskBoardVisibility`、`ToolSchedulingOptions`、`BackgroundOptions`、`DelegationOptions`、`ContextOptions`、`CompactionOptions`、`HumanInteractionOptions`、`ApprovalPolicy`、`ApprovalDecision`、`ApprovalEvaluationContext`、`TurnValidationContext` | 独立 `agentskills.io` 解析与有界无符号链接发现、进程内实时 `SkillLoader`（独立/1-to-1 绑定 + 零依赖 `lstat` 监听 + 单飞重载）、声明统一 Profile（含纯语法 `knowledge`、`delegation.inherit_skills`、`tool_pool`、通用 `on_before_settle`/`settle_presets` 与可选 `task_board`）、工具与可选 MCP 源，构建期冻结校验 |
| 服务与会话 | `create_agent_server`、`AgentServer`、`AgentServerOptions`、`ToolGroupUpdate`、`UpdateSurfacePatch`、`UpdateSurfaceResult`、`ToolListFilter`、`ServerToolEntry`、`SessionToolEntry`、`ToolOverrideState`、`OverrideScope`、`EffectiveOverrideScope`、`OverridesLayer`、`SessionOverridesPatch`、`SessionOverridesView`、`UpdateMetadataOptions`、`StorageOptions`、`StorageLockScope`、`StorageLayout`、`DEFAULT_LOCK_FILE`、`DEFAULT_SESSIONS_DIR`、`DEFAULT_JOURNAL_FILE`、`CreateSessionOptions`、`ForkSessionOptions`、`Session`、`SessionInspector`、`InspectorSessionView`、`SessionSummary`、`SessionSummaryStatus`、`BranchSummary`、`ReadArtifactOptions`、`ArtifactKind`、`ArtifactSlice`、`MessagesPageQuery`、`MessagesPageOptions`、`MessagesPage`、`ToolFactsByRefsOptions`、`ToolFactsByRefsResult`、`MessageSummariesOptions`、`MessageSummary`、`MessageSummaryPage`、`DirectiveOptions`、`DirectiveBehavior`、`PostEventOptions`、`CompactOptions`、`WatchStream` | 不可变 `HostSurfaceSnapshot` 与单一原子 `update_surface` 热更新（互斥绑定 `skill_loader` 强制 `409 skill-loader-managed`）、三层会话覆盖与 `list_tools`、可变会话元数据 `update_metadata`、声明式存储布局与 `CLOEXEC` 卷/会话双粒度排他锁、非阻塞取消安全会话创建/打开/分叉/删除、100% 无锁只读 `list_session_summaries`/`inspect_session`、完整只读轨迹与索引化读路径（`branches`/`turns_in_branch`/`tool_facts_in_branch`/`read_artifact`/`messages_page`/`tool_facts_by_refs`/`message_summaries`）及 `submit`/`submit_parts`/`post_event`/`directive`/`resume`/`rewind`/`compact`/`task_board`/`activity`/`watch` |
| 多对话与旁路 | `ConversationRegistry`、`ConversationHandle`、`CreateConversationOptions`、`ProbeOptions`、`SidebandOptions`、`SidebandCommit`、`SidebandCompleteFn` | 对话树管理、对称 `skills`/`instruction_preset`/`metadata`/`initial_tasks` 播种、`toolPool`（`locked`/`dynamic`）单调收敛、对话作用域 `messages_page`/`message_summaries`/`tool_facts_by_refs`、重挂载、双模式 `sideband()`/`probe_with()`（`Inherit` / `Disabled`）与四重 CAS 原子提交 |
| 人机交互 | `InteractionChannel`、`InteractionSubscription`、`InteractionCallbackFn` | 持久化 `ask_user` 与 `tool_approval` 待决队列、可重放事件订阅、`resolve()` 幂等与 409 冲突保护 |
| 协议、错误与基础工具 | `Protocol`、`DefaultProtocol`、`ModelStream`、`Error`、`Result`、`Clock`、`Timer`、`use_clock`、`util::base64`、`McpConnection`（`mcp` feature） | 内置三协议流解码、可包装 `DefaultProtocol` 与可注入 `Protocol` 替身、可控时钟、零依赖 RFC 4648 Base64 编解码及稳定错误码 |

## 模块目录导航

- [src/](src/README.md)：6 层无环核心源码树，包含 L0 [util/](src/util/README.md)、L1 [definitions/](src/definitions/README.md) / [records/](src/records/README.md)、L2 [storage/](src/storage/README.md) / [llm/](src/llm/README.md)、L3 [surface/](src/surface/README.md)、L4 [runtime/](src/runtime/README.md)、L5 [observation/](src/observation/README.md) / [session/](src/session/README.md) / [server/](src/server/README.md)
- [tests/](tests/README.md)：Layers 1–5 + v0.5.0–v0.11.1 集成测试、对抗回归与真实 OS `SIGKILL` 崩溃恢复测试
- [examples/](examples/README.md)：不随 crate 分发的最小 HTTP/SSE 参考交付层
- [scripts/](scripts/README.md)：源码外 `.crate` 打包与独立消费者验证脚本

## 并发、锁与 Crate 分层约束

1. **6 层严格无环 DAG 与 Crate 私有边界**：`lib.rs` 仅公开 `definitions`、`errors`、`llm`、`server`、`session`、`util` 六个模块与根重导出；内部层 `records`、`storage`、`surface`、`runtime`、`observation` 均为 crate 私有（`mod ...;`）。L3 `surface/skill_loader.rs` 通过 L3 `SkillSurfaceSink` trait 与 L5 `AgentServer`（经 `Weak<SurfaceCoordinator>` 实现 `ServerSkillSink`）解耦，L4 `runtime/host.rs` 持有 `SessionCore`/`SessionState`/`WatchEventSink` trait，L4 `runtime/execution/turn_driver.rs` 定义 `ExecutionHost` 回调边界，L5 `observation::watch::WatchHub` 与 `session::Session` 分别实现二者——整 crate（含 `--features mcp`）静态依赖图实现 0 反向导入、0 顶层 SCC、0 `runtime/` 内部 SCC、0 `Arc` 循环引用。
2. **短锁状态转换 + 锁外异步与阻塞 I/O**：`SessionState` 由同步 `std::sync::Mutex` 保护，`Journal` 追加仅在同步临界区内完成且采用零全表克隆 Overlay 校验；`open_session`/`fork_session`/`delete_session`/`inspect_session`/`list_session_summaries` 与 `SkillLoader` 监听扫描均在 `tokio::task::spawn_blocking` 中执行（`PendingOpenGuard` + `ForkReaderGuard` 保证 Future 取消时先关 `Journal` 与 `VolumeLock` 再释 `exclusive_ops`）；`resolve_spawn`、`> 8 KiB` 多模态图片与产物落盘、模型流、工具执行、旁路采样与 HITL 等待均在锁外执行；全局严守 `Session.state -> Session.drivers -> Driver.state` 与 `update_mutex -> lifecycle -> 升序 Session.state -> surface.write()` 无环锁序。
3. **锁文件为 SDK 内部资源（零磁盘技能副本）**：卷锁或会话锁文件（默认 `.lock`）由 `VolumeLock` 托管，宿主进程内代码不得直接读写或删除；访问同一 `data_dir` 的协作进程须使用一致的 `StorageOptions::lock_scope` 与 `lock_file`。技能全部纯内存承载，不再创建 `.skill-blobs/` 或 `skills.json`；`inspect_session` 与 `list_session_summaries` 100% 无锁、零修尾、零 `index/` 修改。
4. **可选依赖按需编译**：MCP 协议契约类型位于 L1 `definitions::mcp_tool`，stdio 客户端与 `rmcp` 依赖隔离在 `runtime/tools/mcp.rs` 并仅在 `--features mcp` 下编译；默认构建零 MCP 运行时依赖。
5. **纯计费提交分离**：`probe()`、失败/取消的旁路及普通请求计费走 `commit_accounting_changes`（仅追加 `request:*`/`attempt:*`），不推进 `timeline:current.head`。

## 从 `0.11.0` 升级到 `0.11.1`

- **保持 `SESSION_SCHEMA_VERSION = 6`（零迁移，零新增依赖）**：`storage/response.rs` 扩展 `type: "reasoning"` 允许字段为 `reasoningFormat`（严格枚举 `"content" | "summary"`）与 `reasoningSummary`，并收紧全部可选推理字符串字段为非空字符串校验；`anthropic-messages` 与 `openai-responses` 在 L2 线编码层统一校验同来源 `<providerId>/<modelId>`，防御跨模型/缺失来源/合成消息回传推理元数据。
- **无损 `openai-responses` 推理往返与跨语言对齐**：`openai_responses.rs` 按 `output_index` 独立聚合 `summary_text` 与 `reasoning_text`（覆盖 `.delta`/`.done`/`output_item.done`/`response.completed` 全事件族），出站无损回传 DeepSeek 思考模式 `reasoning_text`（无 `encrypted_content` 时省略 `id`）同时 100% 保持官方 OpenAI `store: false` `summary_text` + `encrypted_content` 语义不变；启用推理力度时发送 `include: ["reasoning.encrypted_content"]`（`effort == "none"` 仅发 `{"effort": "none"}`），且不再为无正文助手消息输出空 `output_text: ""`。
- **Layer 7 与 `synthetic: true` 合成工具对线级投影 + `sideband(tools_mode = Disabled)`**：`openai_responses::wire_body` 仅在出站线载荷剥离末尾全部 `LAYER7_NOTICE_NAMES` 并折叠至 `user` 输入项，并将 `conversation_inbox_delivery`/`conversation_consulted`/`completion_settle_feedback`/`completion_gate_reminder`/`completion_output_required`/`tool_scheduling_results`（保留多模态 `input_image`）与 `compacted_context_anchor` 投影为 `user` 输入项（绝不改写持久化日志）；`fold_tool_history_to_text` 同步过滤已折叠工具调用助手消息中的 `type: "reasoning"` 块；`materialize_late_scheduling_results` 同步保留迟到工具的 `receiptParts` 图片片段。

## 从 `0.10.x` 升级到 `0.11.0`

- **保持 `SESSION_SCHEMA_VERSION = 6`（零迁移，派生索引自动升至 v7）**：持久化 `journal.jsonl` 与 `artifacts/` 格式兼容；`index/` 升级至 `INDEX_VERSION = 7`（`family = "journal-v7"`，冷开旧 v6 索引自动失效重建），修复内联 `<= 8 KiB` 图片 `sha256` 误入 `image_artifact_refs`、补齐 `CallMeta.prepared_artifact_ref` 与预水合按 `seq` 索引的 `RequestMeta.result_body_artifact_ref`。
- **实时内存 `SkillLoader` 替代磁盘技能快照（破坏性精简）**：移除 `<dataDir>/.skill-blobs/`、`skills.json`、`UpdateSurfacePatch::with_refresh_open_session_skills`、`UpdateSurfaceResult::{skills_refreshed, skill_refresh_failures}` 与错误码 `409 skill-in-use`（旧会话残留的 `skills.json` 在打开时无害忽略并在 `delete_session` 尽力清理）；`Profile.knowledge.{default_skills, allowed_skills}` 改为纯语法选择器；新增进程内 `SkillLoader`（互斥于 `AgentServerOptions.skills`，绑定后直改 `skills` 返 `409 skill-loader-managed`）与第 15 类 `WatchStream` 事件 `skills_changed`；`server.list_skills(prefix)` 返回 `Result<Vec<SkillSummary>>` 并严格校验前缀（`400 invalid-skill-id`）。
- **可变会话元数据与标准 `rewind` `forkNode`**：新增 `Session::update_metadata(patch, UpdateMetadataOptions)`、`Session::view()` 补齐 `metadata` 与 `updatedAt`；`rewind(point_id)` 对齐跨语言在 `next_seq` 写入显式 `forkNode`（无新安全点）并保留实时 `session:meta.{metadata, updatedAt, limitOverrides}`；`fork_session({ metadata })` 仅覆写新会话 `session:meta.metadata`，不再覆写 `conversation:main.metadata`。
- **完整只读轨迹 API**：`Session` 与 `SessionInspector` 对称新增 `branches() -> Result<Vec<BranchSummary>>`、`turns_in_branch()` / `SessionInspector::turns()`、`tool_facts_in_branch()` 及受控验签 `read_artifact(artifact_ref, ReadArtifactOptions) -> Result<ArtifactSlice>`。

## 从 `0.9.0` 升级到 `0.10.0`

- **保持 `SESSION_SCHEMA_VERSION = 6`（零迁移）**：持久化 `journal.jsonl` 与 `artifacts/` 格式不变，`index/` 升级为可丢弃重算的 v6 内部派生格式（首次打开旧索引时静默自愈重建，删除 `index/` 任意读写查询逐字节等价）。
- **新增索引化读路径与无锁只读入口**：`Session`、`ConversationHandle` 与只读 `SessionInspector` 新增 `messages_page(MessagesPageOptions)`、`message_summaries(MessageSummariesOptions)` 与 `tool_facts_by_refs(call_refs, ToolFactsByRefsOptions)`；`AgentServer` 新增异步无锁 `list_session_summaries()` 与 `inspect_session(session_id)`；`list_safe_points` 对未知 `branch_id` 统一返回 `404 branch-not-found`；`tool_facts_by_refs(include_values: true)` 与 `tool_value` 在产物缺失/损坏时统一返回 `503 artifact-unavailable`。
- **O(working_set) 冷开与非阻塞取消安全**：暖打开不再整文件读入 `journal.jsonl` 亦不全量物化历史消息/已结工具，`open_session`/`fork_session`/`delete_session`/`inspect_session`/`list_session_summaries` 全面切入 `tokio::task::spawn_blocking`，取消在途 `open_session`/`fork_session` Future 后紧随重开零 `409 session-already-open`。

## 从 `0.8.0` 升级到 `0.9.0`

- **Schema v6、纯结构 `implementation_hash` 与规范 `ActiveBinding`**：`SESSION_SCHEMA_VERSION` 升级至 `6`（Descriptor `version = 6`），打开/分叉/删除旧版 `schemaVersion != 6` 会话日志以 `409 session-schema-unsupported`（`{ found, supported: 6 }`）显式拒绝。实现指纹收缩为纯结构契约不变量（豁免 `workspaceInstructions`、`profile.instructions`、预设文案、`knowledge`、`skills`、`limits`、`context`、未使用模型/委派列表与工具描述文案）；对话出生不再把 `profile.instructions` 拷贝固化至 `activeBinding.instructions`，改为实时解析 `instructionPreset` / `profile.instructions`，并以 `activeBinding.loadedSkills` 作为 Layer 3 固定技能唯一事实源。
- **服务器级 `skills`、声明式 `Profile.knowledge` 与独立发现原语**：移除 `KnowledgeOptions` 旧字段 `skills_directory`/`on_demand_skills`/`discoverable_skills` 以及 `SkillCatalogEntry`/`DiscoverableSkillsOptions`；改为通过 `discover_skills`/`parse_skill_dir`/`parse_skill_markdown` 加载并注入 `AgentServerOptions.skills` / `UpdateSurfacePatch.skills`，Profile 通过 `default_skills`/`allowed_skills`/`disclosure`/`catalog_budget_tokens` 声明式选择，底层持久化至卷级 `<dataDir>/.skill-blobs/<sha256>.md` 与轻量 `skills.json` v2。
- **彻底移除 `resolve_spawn_metadata` 升级为 `resolve_spawn`**：`AgentServerOptions.resolve_spawn_metadata` / `ResolveSpawnMetadataFn` 替换为 `resolve_spawn` / `ResolveSpawnFn`（返回 `Result<Option<SpawnResolution>>`，通过 `MetadataOverride::{Inherit, Clear, Set}` 精确区分继承与清空）；`Profile.delegation` 新增 `inherit_skills: InheritSkillsMode`（默认 `None`，可选 `Intersect`）；`CreateSessionOptions` 与 `CreateConversationOptions` 对称新增 `skills` 与 `instruction_preset`。
- **保 KV Cache `load_skill({ id })` 与统一终态 `read_artifact({ artifactRef })`**：`load_skill` 参数统一为 `id` 且严禁改写 `activeBinding.loadedSkills`（`<= 32 KiB` 内联尾部回执，`> 32 KiB` 转存 `p1.` 预览）；`read_artifact` 移除 `callRef` 统一接收 `{ artifactRef, offset?, limit? }`（超额 `limit > 8192` 安全限幅、完整 JSON 页硬限 `<= 8192` UTF-8 字节、终态绕过零二次截断）；跨对话附件交接拒绝裸 UUID（`400 invalid-input`），统一接收 `p1.<sha256>` 或 `<sha256>`。

## 从 `0.7.0` 升级到 `0.8.0`

- **Schema v5 显式升级与 `birthTools` 替换为 `toolPool`**：`SESSION_SCHEMA_VERSION` 升级至 `5`（实现指纹 descriptor `version = 5`），`ConversationRecord.birthTools` 替换为中性 `ConversationRecord.toolPool`（`{"mode": "locked", "tools": [...]}` 或 `{"mode": "dynamic", ...}`），`activeBinding.tools` 改为可选显式收窄清单（通过 `DirectiveBehavior::Tools(None)` 清空收窄；越界返回 `403 tool-outside-pool`）。尝试打开/分叉/删除 `schemaVersion != 5` 的旧会话日志（如 `v0.7.0` 的 `schemaVersion = 4`）会立即在解析任何 `conversation:*` 之前以 `409 session-schema-unsupported`（`details: { found, supported: 5 }`）显式拒绝。
- **核心与动态工具组分区 + 原子热更新**：静态核心工具固定归属 `group = "default"`；动态扩展工具（含 MCP）通过 `AgentServerOptions.tool_groups` 与 `AgentServer::update_surface(UpdateSurfacePatch)` 按组管理，豁免 `implementationHash` 漂移锁定。`CompactionOptions` 新增可选 `tools_mode: Option<SidebandToolsMode>` 字段。
- **保留名新增与技能快照隔离**：`RESERVED_TOOL_NAMES` 新增 `"tool_changes_notice"`；技能在会话创建与 `update_surface(refresh_open_session_skills: true)` 时按两阶段原子写入每会话 `skills.json` 快照，冷打开与恢复不再隐式读取原技能目录。

## 从 `0.6.0` 升级到 `0.7.0`

- **默认存储布局与启动期错配防护**：`v0.7.0` 默认将 `StorageLayout` 改为内聚单会话目录 `StorageLayout::PerSessionDir`（`<sessions_root>/<sid>/{journal.jsonl, artifacts/, index/, <lock_file>?}`），并将默认锁文件名改为中性 `.lock`。若继续打开 `0.6.0` 产出的扁平数据卷，请显式配置 `.with_layout(StorageLayout::Flat)`（如需保持旧锁名可同时配置 `.with_lock_file(".solaris-agent.lock")`）。若启动时在 `sessions_root` 探测到与所选布局冲突的既有会话（`PerSessionDir` 下存在非隐藏 `*.jsonl` 文件，或 `Flat` 下存在 `<sid>/journal.jsonl` 子目录），`create_agent_server` 会立即释放已获取的卷锁并以 `409 storage-layout-mismatch`（`details: { constraint: "storage-layout", expectedLayout, detectedLayout }`）拒绝启动，避免静默孤立历史会话。
- **大小写不敏感文件系统别名防线**：在 macOS APFS / Windows NTFS 上保留 `sessionId` 大小写兼容的同时，`AgentServer` 通过底层文件身份与持久化 `session:meta.sessionId` 拦截大小写别名（活会话别名返回 `409 session-already-open`，关闭态别名返回 `404 session-not-found`）。

## 本地验证命令

```sh
cd rust
cargo test --locked --all-targets
cargo test --locked --all-targets --all-features
python3 scripts/check-package.py
```

验证完成后请按仓库规范清理本地构建目录：`cargo clean`（保留 `Cargo.lock`，不清理全局 Cargo 缓存）。
