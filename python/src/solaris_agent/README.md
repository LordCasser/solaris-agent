# `solaris_agent` 源码根目录

`solaris_agent` 面向 Python 3.12+ `asyncio` 单事件循环模型设计，遵循 **“Flat is better than nested”** 与严格无环的 6 层依赖 DAG（L0 → L5，零跨层逆向导入、零子包/模块 SCC 环路）。1–3 个文件即可高内聚表达的领域直接采用单文件模块（`errors.py`、`runtime/taskboard.py`、`runtime/interaction.py`、`runtime/sideband.py`），仅在存在多个自然职责切面时组织为子包；公开 API 仅经由 `__init__.py` 导出。

```text
L0  errors.py  util/                    结构化异常契约与零状态基础工具
L1  definitions/  records/              冻结声明配置（含 Skills 数据模型与延迟 MCP 客户端）与 Schema v6 纯字典记录
L2  storage/  llm/                      声明式存储/锁/JSONL/分叉 与 三协议异步流式适配器/尝试执行
L3  surface/                            不可变 HostSurfaceSnapshot、中性 ToolPool、agentskills.io 解析器、统一内存 SkillLoader 与结构化实现哈希 v6
L4  runtime/                            五层执行内核（单文件 taskboard/interaction/sideband + 专责子包）
L5  observation/  session/  server/     只读视图与有界 WatchStream、asyncio Session 协调门面、AgentServer 门面
```

## Python 运行时不变量

- **单事件循环无 `await` 临界区**：所有 `Journal` 写入经 `Session.run_with_commit_lock(sync_fn)` 在 `asyncio.Lock` 内同步执行（零 `await` 交错），并发重入通过 `contextvars.ContextVar`（`IN_COMMIT_LOCK_SESSIONS`）即时拦截返回 `409 reentrant-surface-update`。
- **函数式纯逻辑与有状态协调器分离**：记录校验、工具池代数、消息投影与预算估算均为纯函数；仅 `Journal`、`VolumeLock`、`InteractionChannel`、`ConversationTurnDriver`、`Session`、`AgentServer` 持有可变运行时句柄。
- **零必选第三方依赖**：核心包 `dependencies = []`（`agentskills.io` YAML frontmatter 解析器完全基于标准库）；可选 `aiohttp` 与 `mcp` 仅在真实网络流或 stdio MCP 建连函数体内按需延迟导入。

## 文件说明

- `__init__.py`：包根唯一公开导出面（含 `__version__ = "0.18.0"`、`resolve_effective_provider`、`resolve_single_tool_output_limit`、`resolve_tool_output_limit`、全部 10 项工具输出上限常量、`DefaultProtocol`、`ProxyConfig`、服务/会话/无锁检视 `SessionInspector` 入口、声明工厂、统一内存 `SkillLoader` / `create_skill_loader`、`agentskills.io` 独立发现解析器及三态 `SpawnResolution`，直接从各规范模块聚合，不暴露 `storage/` 内部实现）。
- `errors.py`（L0）：结构化异常契约 `ServiceError`（自动经 `util/codes.py` 映射 HTTP-neutral `status`）与 `ModelError`（由 `llm/` 抛出、`runtime/execution/sampling.py` 与 `runtime/sideband.py` 决定步内退避重试或收敛）。

## 子模块

- [util/](util/README.md)（L0）：零状态横切基础工具（错误码表含 `cannot-close-root` [`409`]、`branch-not-found`、`loader-closed`、`skill-loader-managed`、`invalid-proxy`，UUID、JSON 深拷贝与跨层共享的严格有限 RFC 8259 JSON / UTF-8 序列化辅助，可注入 UTC 时钟）。
- [definitions/](definitions/README.md)（L1）：冻结配置数据类（`ProfileDefinition` 含 `limits.modelRetry`、`delegation.allowConfigure`、`context.compaction.{maxOutputTokens,effort}` 与 `context.{toolOutputContextRatio,maxToolOutputBytes}` 校验、规范化及上下文感知输出上限解析、`ToolDefinition`、`ToolGroupUpdate`、`McpToolSource`、含 `conversation_close`/`conversation_configure`/`route_handoff` 的保留工具名表、Agent Skills 类型与三态 `SpawnResolution`）、三协议 Provider 校验与按需延迟加载 `mcp` 的 stdio 客户端（`mcp_client.py`）。
- [records/](records/README.md)（L1）：Schema v6 正交键空间记录构造与校验（含 `resolve_root_conversation_id` 与关闭前景自动重置 `maybe_reset_foreground_on_close`）、Unicode 标量摘要/二级元数据提取（含 `RequestMeta.{estimatedInputTokens,modelBindingHash}`、`preparedArtifactRef` 与预水合 `resultBodyArtifactRef`、无内联图片污染）与零拷贝 `OverlayRecords`/`MutableOverlay`（`summary.py`）、`TaskBoard` 记录、受检多模态图片内容寻址 `.bin` 落盘、合成工具对（含 `route_handoff`）、HITL 记录、时间线索引与分支区间可见性 `is_seq_visible_in_branch`（`timeline.py`）及闭合边界（`point_ready`）。
- [storage/](storage/README.md)（L2）：声明式 100% 自包含 `StorageOptions` 布局（零 `.skill-blobs/` 与 `skills.json`）、跨平台 `VolumeLock`（POSIX `fcntl.flock` + `CLOEXEC` + `(st_dev, st_ino)` 核对 / Windows `msvcrt.locking`）与持锁原子清理（保留对遗留 `skills.json` 尽力清理）、支持 O(working_set) 惰性前缀冷开与浅水合的 fsync JSONL `Journal`、内存统一二级元数据索引 `SecondaryMetaIndex`（`journal_meta.py`，含按 `seq` 索引的请求元数据与含 `commitSeq` 的每对话终态 `turn` 尝试索引）、v8 衍生读索引（`INDEX_VERSION = 8`）、大响应正文浅/全量编解码与原生存储级 `fork_session`。
- [llm/](llm/README.md)（L2）：解耦式 L2 流式线协议架构——正交基础层（纯增量 HTML SSE 9.2.6 `sse.py`、宽容五维用量 `usage.py`、共享三协议线路投影与跨协议同源/工具 ID/参数投影 `projection.py`、封闭 16 枚举 `invalid-stream` 与无散文有界诊断 `transport_diagnostics.py`、零依赖代理 `proxy.py`）、共享 HTTP/SSE 线层与零散文 `is_context_overflow` 分类器 `wire.py`、彼此零横向依赖的三协议纯解码器与异步适配器（`ChatCompletions`、`OpenAIResponses`、`AnthropicMessages`，恒设 `trust_env=False`）、`DefaultProtocol(proxy=None)` 路由与单次尝试驱动 `attempt.py`。
- [surface/](surface/README.md)（L3）：不可变版本化 `HostSurfaceSnapshot`（含服务器级内存 `skills`、规范 `delegation.allowConfigure`/`context.compaction`/`limits.modelRetry` 描述符与主模型上限精准校验）、中性 `ToolPool` 与三层覆盖求值（接入 `SecondaryMetaIndex` 与浅 `announcedToolPool` 读取）、Layer 7 `<tool_changes>`、`tools_changed` 与 `skills_changed` 差分、独立 `agentskills.io` 解析发现器、统一内存 `SkillLoader`（`skill_loader.py` + `SkillSurfaceSink` 零向上依赖防抖监控与合并单飞重载）及 v6 活动分支结构化 `implementationHash`（零漂移）。
- [runtime/](runtime/README.md)（L4）：五层执行内核——扁平模块 `taskboard.py`、`interaction.py`、`sideband.py`（压缩预算/强度解耦、`stopReason` 透出、步内退避重试、睡眠取消守卫与关闭态目标跳过）与 `prompts/`、`tools/`、`scheduler/`、`collaboration/`（含 `close.py` `conversation_close` 与 `configure.py` `conversation_configure`）、`context/`（共享 `resolve_initial_binding`、O(1) 向上输入 Token 校准、单调粘性挂载与 Layer 4a 提示词）、`execution/`（`BoundaryCommit` `route_handoff`、上游 `context-overflow` 单次 `BlockingCompact` 重发、发送前超窗拒绝、封闭 `compaction_settled`、`has_round_interrupt_boundary`、步内模型重试、`attempt_retry`、0ms 抢占、关闭屏障与崩溃恢复）子包，构成严格无环子包 DAG。
- [observation/](observation/README.md)（L5）：索引化读路径（`indexed_reads.py`：`branches`/`turns`［含 15 码读时派生 `retryable` 与顶层净化 `details`］/`messages_page`/`message_summaries`/`tool_facts_by_refs(..., include_arguments=...)`/`artifact_source`/`read_artifact`，统一经 `resolve_root_conversation_id` 解析根回退）、每订阅者独立有界的 18 类事件 `WatchStream` / `WatchHub`（含 `skills_changed`、第 16 类步级 `usage`、第 17 类 `attempt_retry`、第 18 类 `conversation_binding` 与 `snapshot` 活动项 `model`/`effort?`）、纯同步只读视图投影（含 O(1) 校准 `context_budget`、`Session.view()` `metadata`/`updatedAt`、`project_tool_facts(..., include_arguments=...)` 与 11 字段 `project_inspector_session_view`）及零 `pread` 五维 Token 用量聚合。
- [session/](session/README.md)（L5）：精简 `Session` 异步协调门面（`session.py` 含引用计数 `_closing_conversations` 屏障、`root_conversation_id`、`close_subtree`、`configure_descendant`、`update_metadata`/`update_limits`、`branches`/`turns`/`tool_facts`/`tool_facts_by_refs`/`artifact_source`/`read_artifact`、`snapshot_observe_item` 暴露 `model`/`effort?`/`acceptsSend`/`closedAt`、`conversation.py` 含 `configure()` 与全选项 `compact()`、`registry.py` 含 `configure()`/`_pending_spawn_models`/收敛式子树关闭与 `409 cannot-close-root`、`directive.py` 含活跃态双表面校验与共享原子停机结算、`overrides.py`、`timeline.py` 含 `rewind()` 入口 `ensure_compatible()` 与统一 `live_models` 兼容门禁、`events.py`）与 100% 无锁只读时间点检视句柄 `SessionInspector`（`inspector.py`）。
- [server/](server/README.md)（L5）：非阻塞 `AgentServer` 生命周期门面（`agent_server.py`，`create_session` 接入 `resolve_initial_binding`、拒绝 `ephemeral` 根 Profile 并持久化 `session:meta.rootConversationId = "main"`，细粒度 `asyncio.Condition` 门禁 + `asyncio.to_thread` + 取消安全锁释放 + `SkillLoader` 1-to-1 后置绑定与优雅解绑）、容错摘要扫描与无锁检视打开（`summaries.py`）与收窄至活动分支+排队指令+挂起派生的原子热更新编排（`surface_update.py`）。
