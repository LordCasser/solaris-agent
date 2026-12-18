# `solaris_agent` 源码根目录

`solaris_agent` 面向 Python 3.12+ `asyncio` 单事件循环模型设计，遵循 **“Flat is better than nested”** 与严格无环的 6 层依赖 DAG（L0 → L5，零跨层逆向导入、零子包/模块 SCC 环路）。1–3 个文件即可高内聚表达的领域直接采用单文件模块（`errors.py`、`runtime/taskboard.py`、`runtime/interaction.py`、`runtime/sideband.py`），仅在存在多个自然职责切面时组织为子包；公开 API 仅经由 `__init__.py` 导出。

```text
L0  errors.py  util/                    结构化异常契约与零状态基础工具
L1  definitions/  records/              纯无盘 I/O 冻结声明配置（含 Skills 与 context.recall 数据模型）与 Schema v8 纯字典记录（含 XML <compacted_context>/<unit_spine>、原生 role="event" 与 delegation:*）
L2  storage/  llm/                      声明式存储/锁/JSONL/INDEX v10/分叉 与 三协议异步流式适配器/原生事件投影/协议感知估值/尝试执行
L3  surface/                            不可变 HostSurfaceSnapshot、中性 ToolPool、agentskills.io 解析器、统一内存 SkillLoader 与结构化实现哈希 v8
L4  runtime/                            五层执行内核（含延迟加载 stdio MCP 客户端、图片附件 I/O、委派专属轮与结案内核）
L5  observation/  session/  server/     只读视图/产物切片、usage-statistics@0.4.0 与 WatchStream、拆分解耦的 Session 协调门面、非阻塞 AgentServer 门面
```

## Python 运行时不变量

- **单事件循环无 `await` 临界区**：所有 `Journal` 写入经 `Session.run_with_commit_lock(sync_fn)` 在 `asyncio.Lock` 内同步执行（零 `await` 交错），并发重入通过 `contextvars.ContextVar`（`IN_COMMIT_LOCK_SESSIONS`）即时拦截返回 `409 reentrant-surface-update`。
- **函数式纯逻辑与有状态协调器分离**：记录校验、工具池代数、消息投影与预算估算均为纯函数；仅 `Journal`、`VolumeLock`、`InteractionChannel`、`ConversationTurnDriver`、`Session`、`AgentServer` 持有可变运行时句柄。
- **零必选第三方依赖**：核心包 `dependencies = []`（`agentskills.io` YAML frontmatter 解析器完全基于标准库）；可选 `aiohttp` 与 `mcp` 仅在真实网络流或 stdio MCP 建连函数体内按需延迟导入。

## 文件说明

- `__init__.py`：包根唯一公开导出面（含 `__version__ = "2.0.0"`、`SESSION_SCHEMA_VERSION = 8`、`MODEL_ERROR_PURPOSES`、`DEFAULT_RECALL_MAX_PAGE_BYTES`/`MIN_RECALL_MAX_PAGE_BYTES`/`MAX_RECALL_MAX_PAGE_BYTES`/`DEFAULT_RECALL_SPINE_MAX_BYTES`/`MAX_RECALL_SPINE_MAX_BYTES`、`MAX_PARTIAL_OUTPUT_TEXT_BYTES`/`MAX_PARTIAL_OUTPUT_REASONING_BYTES`/`MAX_PARTIAL_OUTPUT_BLOCKS`、`REASONING_EFFORTS`、`WATCH_EVENT_TYPES`、`WatchServerOptions`、`WatchOptions`、`DEFAULT_WATCH_QUEUE_*`/`MIN_WATCH_QUEUE_*`/`MAX_CONFIGURED_WATCH_QUEUE_*`、`WatchStream`、`RUNTIME_EVENT_KINDS`、`PERSISTENT_RUNTIME_EVENT_KINDS`、`TRANSIENT_RUNTIME_EVENT_KINDS`、`SidebandCommit`、`McpToolSource`、`define_mcp_tools`、`DEFAULT_BINDING_FALLBACK` 及全部 `BindingFallback*` 类型、`DEFAULT_MODEL_ERROR_POLICY` 及全部 `ModelError*`/`DefaultModelError*`/`ModelProtocol` 类型、`UpstreamRawError`、`resolve_effective_provider`、`resolve_single_tool_output_limit`、`resolve_tool_output_limit`、全部 10 项工具输出上限常量、`DefaultProtocol`、`ProxyConfig`、服务/会话/无锁检视 `SessionInspector` 入口、声明工厂、统一内存 `SkillLoader` / `create_skill_loader`、`agentskills.io` 独立发现解析器及三态 `SpawnResolution`，直接从各规范模块聚合，不暴露 `storage/` 或 `surface/` 内部快照/投影实现）。
- `errors.py`（L0）：结构化异常契约 `ServiceError`（自动经 `util/codes.py` 映射 HTTP-neutral `status`）、只读有界上游原始错误快照 `UpstreamRawError`（冻结 slotted dataclass，构造期经 `freeze_readonly_value` 递归只读冻结 `json`）与 `ModelError`（新增可选关键字参数 `raw: UpstreamRawError | None = None`，由 `llm/` 抛出、`runtime/execution/sampling.py` 与 `runtime/sideband.py` 经 `runtime/model_error_policy.py` 统一决定步内退避重试、压缩重试或收敛）。

## 子模块

- [util/](util/README.md)（L0）：零状态横切基础工具（错误码表含 `v0.20.0` `max-open-children` [`409`] 与全部既有统一错误码，UUID、JSON 深拷贝与严格有限 RFC 8259 JSON / UTF-8 序列化辅助，可注入 UTC 时钟）。
- [definitions/](definitions/README.md)（L1）：纯无 I/O 冻结配置数据类（`ProfileDefinition`［`delegation.maxOpenChildren`］、`ToolDefinition`、`ToolGroupUpdate`、含 `conversation_terminate` 的保留工具名表、`REASONING_EFFORTS`、Agent Skills 类型与三态 `SpawnResolution`）与三协议 Provider 校验。
- [records/](records/README.md)（L1）：Schema v8 正交键空间记录构造与校验（`SESSION_SCHEMA_VERSION = 8`、`stagedEvents`、根对话解析与关闭前景自动重置）、原生 12 类 `role: "event"` 运行事件（`runtime_event.py` 含 `format_compacted_context_anchor` XML `<compacted_context>` + `<unit_spine>` 与 `materialize_staged_events_locked`）、持久化委派契约 `delegation:<callRef>`（基于 `active_delegations_by_turn` O(当轮委派数) 零历史 `pread` 检索）、取消轮次有界流式部分输出缓冲与物化（`partial_output.py`）、Unicode 标量摘要/二级元数据提取（`summary.py`，含 `CallMeta.{continuationBytes,argumentsBytes,argumentsOversized}`）、`TaskBoard` 记录、纯无盘 I/O 多模态校验与瓦片估算（`media.py`）、HITL 记录、时间线索引与闭合边界。
- [storage/](storage/README.md)（L2）：声明式 100% 自包含 `StorageOptions` 布局、跨平台 `VolumeLock` 与持锁原子清理、支持 Schema v8 O(working_set) 惰性前缀冷开与浅水合的 fsync JSONL `Journal`、内存统一二级元数据索引 `SecondaryMetaIndex`（`journal_meta.py`，含 `active_delegations_by_turn` 与无策略校准原始样本槽 `active_calibration_slot`）、v10 衍生读索引（`INDEX_VERSION = 10`）、大响应正文浅/全量编解码与原生存储级 `fork_session`。
- [llm/](llm/README.md)（L2）：解耦式 L2 流式线协议架构——正交基础层（`sse.py`、`usage.py`、`projection.py`、`transport_diagnostics.py`、`proxy.py`）、共享 HTTP/SSE 线层 `wire.py`、三协议纯解码器与异步适配器（`ChatCompletions`、`OpenAIResponses`、`AnthropicMessages`）、协议感知出站输入估值（`estimate.py`）、`DefaultProtocol(proxy=None)` 路由与单次尝试驱动 `attempt.py`。
- [surface/](surface/README.md)（L3）：不可变版本化 `HostSurfaceSnapshot`、深拷贝隔离辅助 `clone_preserving_callables`、中性 `ToolPool` 与三层覆盖求值、Layer 7 `<tool_changes>`、`tools_changed` 与 `skills_changed` 差分、独立 `agentskills.io` 解析发现器、统一内存 `SkillLoader` 及 v8 活动分支结构化 `implementationHash`（使用 `delegation.maxOpenChildren`，排除 `Profile.context`）。
- [runtime/](runtime/README.md)（L4）：五层执行内核——扁平模块 `taskboard.py`、`interaction.py`、`model_error_policy.py`、`sideband.py` 与 `prompts/`、`tools/`（含 `mcp_client.py`、`mcp_tool.py`、`image_artifact.py`）、`scheduler/`、`collaboration/`（`terminate.py` 等 8 个内置协作工具、`settlement.py` 委派结案内核与 `wait_graph.py`）、`context/`、`execution/`（含通用 `commit_batches.py` 与独立 `recovery_hitl.py`）子包，构成严格无环子包 DAG。
- [observation/](observation/README.md)（L5）：索引化读路径（`indexed_reads.py`）、独立产物溯源与有界验签切片（`artifacts.py`）、19 规范判别值过滤 + 可选无损因果屏障 `delta` 合并 + 两级有界配置的 `WatchStream` / `WatchHub`、纯同步只读视图投影及 `usage-statistics@0.4.0` + `confirmed_session_tokens_lower_bound`（`usage.py`）。
- [session/](session/README.md)（L5）：精简解耦的 `Session` 异步协调门面（私有 `_journal`/`_surface`、深拷贝隔离只读目录属性、`post_to_inbox`、前景默认 `resume(conversation_id=None)` 与单锁原子 `resume_all()`、每对话在途 `sideband`/`probe` 与 `compactor` 纳入 `when_idle()`），按高内聚拆分为 `session.py`、`conversation.py`（`terminate()` 与统一 5 动词，无 `close()`）、`registry.py`（`terminate()` 与结构化 `configure()` 回执）、`configure.py`、`spawn.py`、`directive_validate.py`（`idle` 纯持久化 FIFO 预检）、`directive.py`、`drain_resume.py`、`stop_settlement.py`、`overrides.py`、`timeline.py`、`events.py` 与无锁检视句柄 `inspector.py`。
- [server/](server/README.md)（L5）：精简解耦的非阻塞 `AgentServer` 门面（私有 `_surface` 与深拷贝隔离只读目录属性），拆分为 `agent_server.py`、`session_readonly.py`、`session_lifecycle.py`、`summaries.py` 与 `surface_update.py`。
