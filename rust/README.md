# `solaris-agent` — Rust 原生云端 Agent SDK

`rust/` 是 Solaris Agent 云端运行时 SDK 的 Rust 原生实现（`0.8.0`，Edition 2024，MSRV `1.89`），完整交付 **Layers 1–5 + v0.5.0 + v0.6.0 + v0.7.0 + v0.8.0** 统一正交架构：不可变版本化 `HostSurfaceSnapshot` 与单一原子热更新入口 `AgentServer::update_surface`（全局严格锁序 + 任务/线程级重入守卫 + 全分支引用完整性校验 + 闭包身份解耦与 `retired` 排空 + 两阶段原子 `skills.json` 刷新）、中性 `ToolPool`（`Locked` / `Dynamic` + 模式代数求交 + `SESSION_SCHEMA_VERSION = 5` 与 `409 session-schema-unsupported` 显式拒绝）、三层会话覆盖栈 `Session::set_overrides`（`Memory` / `Session` 分支持久化 + `rewind`/`fork_session` 精确演进）与统一只读枚举 `list_tools`、Layer 7 尾部合成通知 `<tool_changes>`（与 `<task_board>` 共同在 Anthropic Extended Thinking / Breakpoint 3 前 `while` 剥离并折叠）+ 第 14 类 `WatchStream` 事件 `tools_changed`、派发前 3 处原子 `toolFingerprint` 复核（`tool-disabled` / `tool-changed`）与 `sideband` 双模式 `SidebandToolsMode`（`Inherit` / `Disabled` 跨三协议工具历史折叠），以及单 Session 多 Conversation 树、声明式存储布局与双粒度排他锁、内置三模型流式协议、多模态附件、5 泳道调度、通用 `CompletionGate`、可选 `TaskBoard`、存储层 `fork_session`、选择性压缩与持久化 HITL 崩溃恢复。

根合同规格见 [../openspec/specs/](../openspec/specs/)，跨语言进展见 [../docs/implementation-matrix.md](../docs/implementation-matrix.md)。

## 公开 API 分组（`solaris_agent::*`）

| 能力分组 | 核心公开导出 | 职责边界 |
|---|---|---|
| 声明与装配 | `define_profile`、`define_tool`、`define_mcp_tools`、`ProfileOptions`、`ToolOptions`、`ToolOwner`、`ToolDelivery`、`ToolStatus`、`ToolPoolMode`、`ToolDiscoveryMode`、`ToolPoolConfig`、`SidebandToolsMode`、`DEFAULT_TOOL_KIND`、`DEFAULT_TOOL_GROUP`、`LAYER7_NOTICE_NAMES`、`SESSION_SCHEMA_VERSION`、`ContentPart`、`ToolToModelPartsFn`、`CompletionPolicy`、`TurnSettleContext`、`SettleCandidate`、`SettleDecision`、`SettlePolicyFn`、`SettleProbeOptions`、`SettleProbeResult`、`TaskBoardConfig`、`TaskBoardVisibility`、`ToolSchedulingOptions`、`BackgroundOptions`、`DelegationOptions`、`ContextOptions`、`CompactionOptions`、`HumanInteractionOptions`、`ApprovalPolicy`、`ApprovalDecision`、`ApprovalEvaluationContext`、`TurnValidationContext` | 声明统一 Profile（含 `tool_pool`、通用 `on_before_settle`/`settle_presets` 与可选 `task_board`）、工具（含 `kind`/`group`/`delivery` 与四回调 `conversation_metadata` 一致透传）及可选 MCP 源，构建期冻结校验 |
| 服务与会话 | `create_agent_server`、`AgentServer`、`AgentServerOptions`、`ToolGroupUpdate`、`UpdateSurfacePatch`、`UpdateSurfaceResult`、`ToolListFilter`、`ServerToolEntry`、`SessionToolEntry`、`ToolOverrideState`、`OverrideScope`、`EffectiveOverrideScope`、`OverridesLayer`、`SessionOverridesPatch`、`SessionOverridesView`、`StorageOptions`、`StorageLockScope`、`StorageLayout`、`DEFAULT_LOCK_FILE`、`DEFAULT_SESSIONS_DIR`、`DEFAULT_JOURNAL_FILE`、`ResolveSpawnMetadataContext`、`ResolveSpawnMetadataFn`、`CreateSessionOptions`、`ForkSessionOptions`、`Session`、`DirectiveOptions`、`DirectiveBehavior`、`PostEventOptions`、`CompactOptions`、`WatchStream` | 不可变 `HostSurfaceSnapshot` 与单一原子 `update_surface` 热更新、三层会话覆盖 `set_overrides`/`overrides` 与 `list_tools`、声明式存储布局与 `CLOEXEC` 卷/会话双粒度排他锁、Schema v5 校验与 `implementationHash` 漂移检测、会话创建/打开/分叉/删除、`submit`/`submit_parts`/`post_event`/`directive`/`resume`/`rewind`/`compact`/`task_board`/`activity`/`watch`（含 14 类事件族 `tools_changed`） |
| 多对话与旁路 | `ConversationRegistry`、`ConversationHandle`、`CreateConversationOptions`、`ProbeOptions`、`SidebandOptions`、`SidebandCommit`、`SidebandCompleteFn` | 对话树管理、`metadata` 隔离透传与 `initial_tasks` 播种、`toolPool`（`locked`/`dynamic`）单调收敛、重挂载、双模式 `sideband()`/`probe_with()`（`Inherit` / `Disabled`）与四重 CAS 原子提交 |
| 人机交互 | `InteractionChannel`、`InteractionSubscription`、`InteractionCallbackFn` | 持久化 `ask_user` 与 `tool_approval` 待决队列、可重放事件订阅、`resolve()` 幂等与 409 冲突保护 |
| 协议、错误与基础工具 | `Protocol`、`DefaultProtocol`、`ModelStream`、`Error`、`Result`、`Clock`、`Timer`、`use_clock`、`util::base64`、`McpConnection`（`mcp` feature） | 内置三协议流解码、可包装 `DefaultProtocol` 与可注入 `Protocol` 替身、可控时钟、零依赖 RFC 4648 Base64 编解码及稳定错误码 |

## 模块目录导航

- [src/](src/README.md)：6 层无环核心源码树，包含 L0 [util/](src/util/README.md)、L1 [definitions/](src/definitions/README.md) / [records/](src/records/README.md)、L2 [storage/](src/storage/README.md) / [llm/](src/llm/README.md)、L3 [surface/](src/surface/README.md)、L4 [runtime/](src/runtime/README.md)、L5 [observation/](src/observation/README.md) / [session/](src/session/README.md) / [server/](src/server/README.md)
- [tests/](tests/README.md)：Layers 1–5 + v0.5.0 + v0.6.0 + v0.7.0 + v0.8.0 集成测试、对抗回归与真实 OS `SIGKILL` 崩溃恢复测试
- [examples/](examples/README.md)：不随 crate 分发的最小 HTTP/SSE 参考交付层
- [scripts/](scripts/README.md)：源码外 `.crate` 打包与独立消费者验证脚本

## 并发、锁与 Crate 分层约束

1. **6 层严格无环 DAG 与 Crate 私有边界**：`lib.rs` 仅公开 `definitions`、`errors`、`llm`、`server`、`session`、`util` 六个模块与根重导出；内部层 `records`、`storage`、`surface`、`runtime`、`observation` 均为 crate 私有（`mod ...;`）。L4 `runtime/host.rs` 持有 `SessionCore`、`SessionState` 与 `WatchEventSink` trait，L4 `runtime/execution/turn_driver.rs` 定义 `ExecutionHost` 回调边界，L5 `observation::watch::WatchHub` 与 `session::Session` 分别实现二者——整 crate（含 `--features mcp`）静态依赖图实现 0 反向导入、0 顶层 SCC、0 `runtime/` 内部 SCC。
2. **短锁状态转换 + 锁外异步 I/O**：`SessionState` 由同步 `std::sync::Mutex` 保护，`Journal` 追加仅在同步临界区内完成；`> 8 KiB` 多模态图片附件落盘、模型流、工具执行、旁路采样与 HITL 等待均在锁外执行，编译期杜绝跨 `.await` 持锁；全局严守 `Session.state -> Session.drivers -> Driver.state` 与 `update_mutex -> lifecycle -> 升序 Session.state -> surface.write()` 无环锁序。
3. **锁文件为 SDK 内部资源**：卷锁或会话锁文件（默认 `.lock`）由 `VolumeLock` 托管，宿主进程内代码不得直接打开、读写、删除或关闭锁文件；访问同一 `data_dir` 的协作进程须使用一致的 `StorageOptions::lock_scope` 与 `lock_file`。
4. **可选依赖按需编译**：MCP 协议契约类型位于 L1 `definitions::mcp_tool`，stdio 客户端与 `rmcp` 依赖隔离在 `runtime/tools/mcp.rs` 并仅在 `--features mcp` 下编译；默认构建零 MCP 运行时依赖。
5. **纯计费提交分离**：`probe()`、失败/取消的旁路及普通请求计费走 `commit_accounting_changes`（仅追加 `request:*`/`attempt:*`），不推进 `timeline:current.head`。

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
