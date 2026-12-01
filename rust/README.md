# `solaris-agent` — Rust 原生云端 Agent SDK

`rust/` 是 Solaris Agent 云端运行时 SDK 的 Rust 原生实现（`0.9.0`，Edition 2024，MSRV `1.89`），完整交付 **Layers 1–5 + v0.5.0 + v0.6.0 + v0.7.0 + v0.8.0 + v0.9.0** 统一正交架构：零新增依赖的独立 `agentskills.io` 磁盘发现与解析原语（`parse_skill_markdown` / `parse_skill_dir` / `discover_skills`）、服务器级 `HostSurface.skills` 与只读 `AgentServer::list_skills`、纯声明式 `Profile.knowledge` 选择器与数据卷级 CAS Blob 仓库（`<dataDir>/.skill-blobs/<sha256>.md` + 轻量 `skills.json` v2）、统一子对话派生解析钩子 `resolve_spawn`（彻底移除 `resolve_spawn_metadata`）与声明式技能继承 `InheritSkillsMode::Intersect`、三出生入口对称支持 `skills`/`instruction_preset` 与统一规范 `ActiveBinding`（实时解析 Layer 2 指令、`activeBinding.loadedSkills` 单一事实源 + Turn-Start 锁定 `pinned_skill_snapshot`）、保 KV Cache 的 `load_skill({ id })` 与非静默两阶段渐进披露（`search_skills`）、终态自封顶 `read_artifact({ artifactRef, offset?, limit? })`（UTF-8 二分编码硬限 `<= 8192` 字节、跨对话多跳转发保留原 `callRef`、`fork_session` 必填 `continuation.digest` 与字面 `p1.` 匹配），以及收缩至纯结构不变量的 `implementation_hash`（Descriptor v6）与 `SESSION_SCHEMA_VERSION = 6`、动态 `HostSurfaceSnapshot`/`update_surface`、中性 `ToolPool`、三层会话覆盖栈、声明式存储布局与双粒度排他锁、内置三协议流式适配器、多模态附件、5 泳道调度、通用 `CompletionGate`、可选 `TaskBoard`、选择性压缩与持久化 HITL 崩溃恢复。

根合同规格见 [../openspec/specs/](../openspec/specs/)，跨语言进展见 [../docs/implementation-matrix.md](../docs/implementation-matrix.md)。

## 公开 API 分组（`solaris_agent::*`）

| 能力分组 | 核心公开导出 | 职责边界 |
|---|---|---|
| 声明、技能解析与装配 | `define_profile`、`define_tool`、`define_mcp_tools`、`parse_skill_markdown`、`parse_skill_dir`、`discover_skills`、`ProfileOptions`、`KnowledgeOptions`、`SkillDefinition`、`SkillSummary`、`SkillDisclosureMode`、`SkillResourceKind`、`SkillResourceEntry`、`ParsedSkill`、`DiscoveredSkill`、`ParseSkillOptions`、`DiscoverSkillsOptions`、`SkillIdStrategy`、`SkillDuplicatePolicy`、`SkillValidationMode`、`SkillDiscoveryDiagnostic`、`SkillDiagnosticSeverity`、`is_valid_skill_id`、`is_valid_skill_pattern`、`match_skill_pattern`、`InheritSkillsMode`、`MetadataOverride`、`SpawnResolveContext`、`SpawnResolution`、`ResolveSpawnFn`、`ToolOptions`、`ToolOwner`、`ToolDelivery`、`ToolStatus`、`ToolPoolMode`、`ToolDiscoveryMode`、`ToolPoolConfig`、`SidebandToolsMode`、`DEFAULT_TOOL_KIND`、`DEFAULT_TOOL_GROUP`、`LAYER7_NOTICE_NAMES`、`SESSION_SCHEMA_VERSION`、`ContentPart`、`ToolToModelPartsFn`、`CompletionPolicy`、`TurnSettleContext`、`SettleCandidate`、`SettleDecision`、`SettlePolicyFn`、`SettleProbeOptions`、`SettleProbeResult`、`TaskBoardConfig`、`TaskBoardVisibility`、`ToolSchedulingOptions`、`BackgroundOptions`、`DelegationOptions`、`ContextOptions`、`CompactionOptions`、`HumanInteractionOptions`、`ApprovalPolicy`、`ApprovalDecision`、`ApprovalEvaluationContext`、`TurnValidationContext` | 独立 `agentskills.io` 解析与有界无符号链接发现、声明统一 Profile（含声明式 `knowledge`、`delegation.inherit_skills`、`tool_pool`、通用 `on_before_settle`/`settle_presets` 与可选 `task_board`）、工具与可选 MCP 源，构建期冻结校验 |
| 服务与会话 | `create_agent_server`、`AgentServer`、`AgentServerOptions`、`ToolGroupUpdate`、`UpdateSurfacePatch`、`UpdateSurfaceResult`、`ToolListFilter`、`ServerToolEntry`、`SessionToolEntry`、`ToolOverrideState`、`OverrideScope`、`EffectiveOverrideScope`、`OverridesLayer`、`SessionOverridesPatch`、`SessionOverridesView`、`StorageOptions`、`StorageLockScope`、`StorageLayout`、`DEFAULT_LOCK_FILE`、`DEFAULT_SESSIONS_DIR`、`DEFAULT_JOURNAL_FILE`、`CreateSessionOptions`、`ForkSessionOptions`、`Session`、`DirectiveOptions`、`DirectiveBehavior`、`PostEventOptions`、`CompactOptions`、`WatchStream` | 不可变 `HostSurfaceSnapshot`（含 `skills` 与 `list_skills`）与单一原子 `update_surface` 热更新（全分支 `surface-in-use`/`model-in-use`/`skill-in-use` 防线）、三层会话覆盖 `set_overrides`/`overrides` 与 `list_tools`、声明式存储布局与 `CLOEXEC` 卷/会话双粒度排他锁（含 `.skill-blobs` 碰撞拦截）、Schema v6 校验与纯结构 `implementationHash` 漂移检测、会话创建/打开/分叉/删除、`submit`/`submit_parts`/`post_event`/`directive`/`resume`/`rewind`/`compact`/`task_board`/`activity`/`watch` |
| 多对话与旁路 | `ConversationRegistry`、`ConversationHandle`、`CreateConversationOptions`、`ProbeOptions`、`SidebandOptions`、`SidebandCommit`、`SidebandCompleteFn` | 对话树管理、对称 `skills`/`instruction_preset`/`metadata`/`initial_tasks` 播种、`toolPool`（`locked`/`dynamic`）单调收敛、重挂载、双模式 `sideband()`/`probe_with()`（`Inherit` / `Disabled`）与四重 CAS 原子提交 |
| 人机交互 | `InteractionChannel`、`InteractionSubscription`、`InteractionCallbackFn` | 持久化 `ask_user` 与 `tool_approval` 待决队列、可重放事件订阅、`resolve()` 幂等与 409 冲突保护 |
| 协议、错误与基础工具 | `Protocol`、`DefaultProtocol`、`ModelStream`、`Error`、`Result`、`Clock`、`Timer`、`use_clock`、`util::base64`、`McpConnection`（`mcp` feature） | 内置三协议流解码、可包装 `DefaultProtocol` 与可注入 `Protocol` 替身、可控时钟、零依赖 RFC 4648 Base64 编解码及稳定错误码 |

## 模块目录导航

- [src/](src/README.md)：6 层无环核心源码树，包含 L0 [util/](src/util/README.md)、L1 [definitions/](src/definitions/README.md) / [records/](src/records/README.md)、L2 [storage/](src/storage/README.md) / [llm/](src/llm/README.md)、L3 [surface/](src/surface/README.md)、L4 [runtime/](src/runtime/README.md)、L5 [observation/](src/observation/README.md) / [session/](src/session/README.md) / [server/](src/server/README.md)
- [tests/](tests/README.md)：Layers 1–5 + v0.5.0 + v0.6.0 + v0.7.0 + v0.8.0 + v0.9.0 集成测试、对抗回归与真实 OS `SIGKILL` 崩溃恢复测试
- [examples/](examples/README.md)：不随 crate 分发的最小 HTTP/SSE 参考交付层
- [scripts/](scripts/README.md)：源码外 `.crate` 打包与独立消费者验证脚本

## 并发、锁与 Crate 分层约束

1. **6 层严格无环 DAG 与 Crate 私有边界**：`lib.rs` 仅公开 `definitions`、`errors`、`llm`、`server`、`session`、`util` 六个模块与根重导出；内部层 `records`、`storage`、`surface`、`runtime`、`observation` 均为 crate 私有（`mod ...;`）。L4 `runtime/host.rs` 持有 `SessionCore`、`SessionState` 与 `WatchEventSink` trait，L4 `runtime/execution/turn_driver.rs` 定义 `ExecutionHost` 回调边界，L5 `observation::watch::WatchHub` 与 `session::Session` 分别实现二者——整 crate（含 `--features mcp`）静态依赖图实现 0 反向导入、0 顶层 SCC、0 `runtime/` 内部 SCC。
2. **短锁状态转换 + 锁外异步 I/O**：`SessionState` 由同步 `std::sync::Mutex` 保护，`Journal` 追加仅在同步临界区内完成；`resolve_spawn`、`> 8 KiB` 多模态图片与产物落盘、模型流、工具执行、旁路采样与 HITL 等待均在锁外执行，编译期杜绝跨 `.await` 持锁；全局严守 `Session.state -> Session.drivers -> Driver.state` 与 `update_mutex -> lifecycle -> 升序 Session.state -> surface.write()` 无环锁序。
3. **锁文件与技能 Blob 仓为 SDK 内部资源**：卷锁或会话锁文件（默认 `.lock`）由 `VolumeLock` 托管，卷级 CAS 技能库 `<dataDir>/.skill-blobs/` 由存储层托管，宿主进程内代码不得直接读写或删除；访问同一 `data_dir` 的协作进程须使用一致的 `StorageOptions::lock_scope` 与 `lock_file`。
4. **可选依赖按需编译**：MCP 协议契约类型位于 L1 `definitions::mcp_tool`，stdio 客户端与 `rmcp` 依赖隔离在 `runtime/tools/mcp.rs` 并仅在 `--features mcp` 下编译；默认构建零 MCP 运行时依赖。
5. **纯计费提交分离**：`probe()`、失败/取消的旁路及普通请求计费走 `commit_accounting_changes`（仅追加 `request:*`/`attempt:*`），不推进 `timeline:current.head`。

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
