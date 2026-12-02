# `src/` — Solaris Agent Rust 核心源码树（Edition 2024 · 6 层无环 DAG）

本目录承载 `solaris-agent` crate 的全部原生 Rust 实现（Edition 2024，MSRV `1.89`）。模块组织遵循严格单向 **L0 → L5 无环依赖图（0 反向导入、0 顶层 SCC、0 `runtime/` 内部 SCC、0 `storage/` 内部 SCC）**，并结合 Rust `pub` / `pub(crate)` 可见性与多文件 `impl Type` 惯例收敛模块边界。

## Crate 可见性与分层导航

| 层级 | 可见性 | 模块 / 文件 | 职责说明 |
|---|---|---|---|
| 入口 | `pub` | [lib.rs](lib.rs) | Crate 根公开导出面：声明 6 个 `pub mod` 与 5 个 crate 私有 `mod`，集中 re-export 稳定公开 API |
| L0 基础 | `pub mod` | [errors.rs](errors.rs) | 统一 `Error`（稳定 `code`、HTTP 中性 `status`、`retryable`、`retry_after_ms`、`details`）与 `Result<T>` |
| L0 基础 | `pub mod` | [util.rs](util.rs) / [util/](util/README.md) | 零状态叶子工具：RFC 4648 Base64、ID 生成、键序无关规范 JSON 序列化（免疫 `serde_json/preserve_order`）与可注入测试时钟 `Clock`/`Timer` |
| L1 声明与记录 | `pub mod` | [definitions.rs](definitions.rs) / [definitions/](definitions/README.md) | 不可变配置声明（`ProfileDefinition`、`ToolDefinition`、Agent Skills 类型与校验原语 `skill.rs`、Provider 目录、`CredentialResolverFn`、`ResolveSpawnFn`、`SpawnResolution`、`MetadataOverride`、`InheritSkillsMode`、纯 MCP 客户端契约类型与 `McpToolSource`） |
| L1 声明与记录 | `mod`（私有） | [records.rs](records.rs) / [records/](records/README.md) | 持久化 JSONL 记录契约与纯投影（Schema v6、对话树查询、任务板、时间线、`attempt` 零 `pread` 用量聚合、下沉 L1 中性 `summary` Unicode 摘要/工作集分类/四类二级元数据结构体、交互与合成配对） |
| L2 存储与协议 | `mod`（私有） | [storage.rs](storage.rs) / [storage/](storage/README.md) | 声明式布局 `layout`（含遗留 `skills.json` 清理与有界首行预检）、排他锁 `lock`（`VolumeLock` 与 `DEFAULT_LOCK_FILE`）、O(working_set) 惰性前缀 `Journal`（`SecondaryMetaIndex` 含按 `seq` 索引的 `RequestMeta` 与时间线区间分支可见性、复用只读 `File` 句柄、`journal/{codec,replay}.rs`）、v7 派生读索引 `journal_index`（`INDEX_VERSION = 7`、`family = "journal-v7"`、`manifest.summary` 与最近 2 代保留）、大响应浅水合 `response` 与存储层单分支 `fork`（`options.metadata` 仅覆写 `session:meta.metadata` 与 `continuation.digest` 必填校验） |
| L2 存储与协议 | `pub mod` | [llm.rs](llm.rs) / [llm/](llm/README.md) | `Protocol` trait、无状态 `DefaultProtocol`、三内置流式协议适配器、传输诊断与单次流式尝试看门狗 `attempt` |
| L3 宿主表面 | `mod`（私有） | [surface.rs](surface.rs) / [surface/](surface/README.md) | 不可变版本化 `HostSurfaceSnapshot`（纯内存 `skills`）、独立 `agentskills.io` 解析与发现 `skill_parser`、带零依赖 `lstat` 防抖监听器的统一内存 `SkillLoader`（`skill_loader`，经 `SkillSurfaceSink` trait 与 L5 解耦）、`CommitReentrancyGuard`、`InFlightToolTracker`、中性 `ToolPool` 与三层覆盖代数、纯内存技能解析/差异对比 `skills` 及纯结构 `implementationHash` v6 |
| L4 执行内核 | `mod`（私有） | [runtime.rs](runtime.rs) / [runtime/](runtime/README.md) | 无环内核：`prompts`、`tools`、`scheduler`、`taskboard.rs` → `host.rs`（`SessionCore`/`SessionState`/`WatchEventSink`）→ `context` / `interaction.rs` → `sideband.rs` → `collaboration` → `execution`（含 `ExecutionHost`、`compaction`、`recall` 与 11 相位驱动） |
| L5 观测与门面 | `mod`（私有） | [observation.rs](observation.rs) / [observation/](observation/README.md) | 只读观测面：基于 `SecondaryMetaIndex` 的分支感知索引化读路径 `indexed`（`messages_page`/`tool_facts_by_refs`/`message_summaries`/`branches`/`turns_in_branch`/`tool_facts_in_branch`/`read_artifact`/`InspectorSessionView`/`SessionSummary`）、同步视图投影 `views`（含 `metadata`/`updatedAt`）及实现 `WatchEventSink` 的有界 `WatchHub`/`WatchStream`（15 类事件族含 `skills_changed`） |
| L5 观测与门面 | `pub mod` | [session.rs](session.rs) / [session/](session/README.md) | `Session` 协调门面与无锁只读句柄 `SessionInspector`（`inspector.rs`）：`Session` 封装 `Arc<SessionCore>` + `Arc<WatchHub>` + `Arc<InteractionChannel>` 并实现 `ExecutionHost`；按领域分文件 `impl Session`（`conversation`、`registry`、`directive`、`overrides` 含 `update_metadata`、`timeline` 含 `forkNode` `rewind`、`events`），并保留 `session::{interactions, watch}` 公开路径 |
| L5 观测与门面 | `pub mod` | [server.rs](server.rs) / [server/](server/README.md) | `AgentServer` 服务门面：启动配置校验、互斥 `skills`/`skill_loader` 1-to-1 绑定与非阻塞会话创建/打开/分叉/列举（`agent_server`）、并发状态机与 `PendingOpenGuard`/`ForkReaderGuard`/锁/删除/有序关闭（`lifecycle`）、无锁只读 `list_session_summaries`/`inspect_session`（`readonly`）及严格锁序热更新编排与 `Weak` `ServerSkillSink`（`surface_update`），保留 `server::surface` 公开路径 |
