# `solaris_agent` 源码根目录

`solaris_agent` 面向 Python 3.12+ `asyncio` 单事件循环模型设计，遵循 **“Flat is better than nested”** 与严格无环的 6 层依赖 DAG（L0 → L5，零跨层逆向导入、零子包/模块 SCC 环路）。1–3 个文件即可高内聚表达的领域直接采用单文件模块（`errors.py`、`runtime/taskboard.py`、`runtime/interaction.py`、`runtime/sideband.py`），仅在存在多个自然职责切面时组织为子包；公开 API 仅经由 `__init__.py` 导出。

```text
L0  errors.py  util/                    结构化异常契约与零状态基础工具
L1  definitions/  records/              冻结声明配置（含 Skills 数据模型与延迟 MCP 客户端）与 Schema v7 纯字典记录（含原生 role="event" 与 delegation:*）
L2  storage/  llm/                      声明式存储/锁/JSONL/INDEX v9/分叉 与 三协议异步流式适配器/原生事件投影/尝试执行
L3  surface/                            不可变 HostSurfaceSnapshot、中性 ToolPool、agentskills.io 解析器、统一内存 SkillLoader 与结构化实现哈希 v7
L4  runtime/                            五层执行内核（单文件 taskboard/interaction/sideband + 专责子包，含委派专属轮与结案内核）
L5  observation/  session/  server/     只读视图、usage-statistics@0.4.0 与有界 WatchStream、asyncio Session 协调门面、AgentServer 门面
```

## Python 运行时不变量

- **单事件循环无 `await` 临界区**：所有 `Journal` 写入经 `Session.run_with_commit_lock(sync_fn)` 在 `asyncio.Lock` 内同步执行（零 `await` 交错），并发重入通过 `contextvars.ContextVar`（`IN_COMMIT_LOCK_SESSIONS`）即时拦截返回 `409 reentrant-surface-update`。
- **函数式纯逻辑与有状态协调器分离**：记录校验、工具池代数、消息投影与预算估算均为纯函数；仅 `Journal`、`VolumeLock`、`InteractionChannel`、`ConversationTurnDriver`、`Session`、`AgentServer` 持有可变运行时句柄。
- **零必选第三方依赖**：核心包 `dependencies = []`（`agentskills.io` YAML frontmatter 解析器完全基于标准库）；可选 `aiohttp` 与 `mcp` 仅在真实网络流或 stdio MCP 建连函数体内按需延迟导入。

## 文件说明

- `__init__.py`：包根唯一公开导出面（含 `__version__ = "0.19.0"`、`SESSION_SCHEMA_VERSION = 7`、`RUNTIME_EVENT_KINDS`、`PERSISTENT_RUNTIME_EVENT_KINDS`、`TRANSIENT_RUNTIME_EVENT_KINDS`、`SidebandCommit`、`DEFAULT_BINDING_FALLBACK` 及全部 `BindingFallback*` 类型、`resolve_effective_provider`、`resolve_single_tool_output_limit`、`resolve_tool_output_limit`、全部 10 项工具输出上限常量、`DefaultProtocol`、`ProxyConfig`、服务/会话/无锁检视 `SessionInspector` 入口、声明工厂、统一内存 `SkillLoader` / `create_skill_loader`、`agentskills.io` 独立发现解析器及三态 `SpawnResolution`，直接从各规范模块聚合，不暴露 `storage/` 或 `surface/` 内部快照/投影实现）。
- `errors.py`（L0）：结构化异常契约 `ServiceError`（自动经 `util/codes.py` 映射 HTTP-neutral `status`）与 `ModelError`（由 `llm/` 抛出、`runtime/execution/sampling.py` 与 `runtime/sideband.py` 决定步内退避重试或收敛）。

## 子模块

- [util/](util/README.md)（L0）：零状态横切基础工具（错误码表含 `v0.19.0` 统一错误码 `self-target-forbidden` [`400`]、`target-paused` [`409`]、`session-token-quota-reached` [`429`]、`profile-not-allowed` [`403`]、`max-depth-exceeded` [`409`]、`invalid-reparent` [`409`]、`reparent-cycle` [`409`]、`background-task-not-found` [`404`]、`usage-overflow` [`503`]，UUID、JSON 深拷贝与严格有限 RFC 8259 JSON / UTF-8 序列化辅助，可注入 UTC 时钟）。
- [definitions/](definitions/README.md)（L1）：冻结配置数据类（`ProfileDefinition`、`ToolDefinition`、`ToolGroupUpdate`、`McpToolSource`、含全量保留名及第 8 协作工具 `conversation_delegate` 的保留工具名表、Agent Skills 类型与三态 `SpawnResolution`）、三协议 Provider 校验与按需延迟加载 `mcp` 的 stdio 客户端（`mcp_client.py`）。
- [records/](records/README.md)（L1）：Schema v7 正交键空间记录构造与校验（`SESSION_SCHEMA_VERSION = 7`、`stagedEvents`、根对话解析与关闭前景自动重置）、原生 12 类 `role: "event"` 运行事件（`runtime_event.py`，彻底取代已删除的 `synthetic.py`）、持久化委派契约 `delegation:<callRef>` 与有界结果投影（`delegation.py`）、Unicode 标量摘要/二级元数据提取（`summary.py` 移除 `synthetic`、新增 `MessageMeta.event`、`DelegationMeta` 与 `usage-statistics@0.4.0` `AttemptMeta`）、`TaskBoard` 记录（统一 `<task_board_notice reason="stale">`）、受检多模态图片内容寻址 `.bin` 落盘、HITL 记录、时间线索引与闭合边界（`point_ready` 核验 `stagedEvents` 为空且无开放委派）。
- [storage/](storage/README.md)（L2）：声明式 100% 自包含 `StorageOptions` 布局、跨平台 `VolumeLock` 与持锁原子清理、支持 Schema v7 O(working_set) 惰性前缀冷开与浅水合的 fsync JSONL `Journal`、内存统一二级元数据索引 `SecondaryMetaIndex`（`journal_meta.py`，含 `active_delegations` 与可空 `AttemptMeta`）、v9 衍生读索引（`INDEX_VERSION = 9`、`VALIDATION_FAMILY = "journal-v7-meta"`）、大响应正文浅/全量编解码与原生存储级 `fork_session`。
- [llm/](llm/README.md)（L2）：解耦式 L2 流式线协议架构——正交基础层（`sse.py`、`usage.py`、精简原生 `role: "event"` 与跨协议同源/工具 ID/参数投影 `projection.py`、`transport_diagnostics.py`、`proxy.py`）、共享 HTTP/SSE 线层 `wire.py`、三协议纯解码器与异步适配器（`ChatCompletions`、`OpenAIResponses`、`AnthropicMessages` 严格落实 `last_pure_user_idx` 规则）、`DefaultProtocol(proxy=None)` 路由与单次尝试驱动 `attempt.py`（规范序合并 `finalFields`）。
- [surface/](surface/README.md)（L3）：不可变版本化 `HostSurfaceSnapshot`、中性 `ToolPool` 与三层覆盖求值、Layer 7 `<tool_changes>`、`tools_changed` 与 `skills_changed` 差分、独立 `agentskills.io` 解析发现器、统一内存 `SkillLoader` 及 v7 活动分支结构化 `implementationHash`（`IMPLEMENTATION_DESCRIPTOR_VERSION = 7`）。
- [runtime/](runtime/README.md)（L4）：五层执行内核——扁平模块 `taskboard.py`、`interaction.py`、`sideband.py`（`SidebandCommit.record_event` 与 `idle` 直写/`active|paused` 暂存不变量）与 `prompts/`、`tools/`（含 `is_call_idempotent` 与 `has_transferred_artifacts`）、`scheduler/`、`collaboration/`（新增 `delegate.py` `conversation_delegate` 与 `settlement.py` 委派原子结案内核，统一 `DependencyWaitGraph`）、`context/`（原生 `role: "event"` `ContextUnit`、Segment 2 第 8 协作工具与 `tool_scheduling_results` 单事件投影）、`execution/`（按委派子 Turn 解耦的 `CompletionGate` Step ②、QNX 隔离、`WUNTRACED`、`SIGTTIN`、`recover()` 4 类委派恢复与统一 `attempt`/`call` 故障收敛）子包，构成严格无环子包 DAG。
- [observation/](observation/README.md)（L5）：索引化读路径（`indexed_reads.py`：`MessageSummary.event`、`artifact_source` 纳入 `message_image.role == "event"`）、18 事件族 `WatchStream` / `WatchHub`、纯同步只读视图投影及 `usage-statistics@0.4.0` + `confirmed_session_tokens_lower_bound`（`usage.py`）。
- [session/](session/README.md)（L5）：精简 `Session` 异步协调门面（`session.py` 含 `update_limits` 允许 `maxSessionTokens: None` 清除与 `ObserveItem.lastTurnId`、`conversation.py`、`registry.py` 含单批原子 `spawn_child_conversation(prompt)` + `createdBy` + OTP `DOWN` 关闭与统一 `reparent` 错误码、`directive.py` 含 FIFO 排队委派排空、`paused(quota_paused)` 429 预检、5 态 `resume_conversation`、`reclaim_queued_inputs` 与活取消非幂等 `effectUncertain`、`overrides.py`、`timeline.py` 含 `rewind` `operationId` 校验与 `expectedHead` 冲突、`events.py`）与 100% 无锁只读检视句柄 `SessionInspector`（`inspector.py`）。
- [server/](server/README.md)（L5）：非阻塞 `AgentServer` 生命周期门面（Schema v7 前置门禁 `409 session-schema-unsupported`、细粒度 `asyncio.Condition` + `asyncio.to_thread` + `SkillLoader` 后置绑定）、容错摘要扫描（含 `unsupported_schema`）与无锁检视打开（`summaries.py`）及收窄至活动分支的原子热更新编排（`surface_update.py`）。
